package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/redis/go-redis/v9"

	"tiny-llm-gateway/internal/config"
	"tiny-llm-gateway/internal/httpapi"
	"tiny-llm-gateway/internal/store"
	"tiny-llm-gateway/internal/upstream"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, os.Getenv("PORT")); err != nil {
		slog.Error("server_failed", "error", err)
		os.Exit(1)
	}
	slog.Info("server_stopped")
}

func run(ctx context.Context, port string) error {
	if port == "" {
		port = "18080"
	}
	n, err := strconv.ParseUint(port, 10, 16)
	if err != nil || n == 0 {
		return errors.New("PORT must be an integer from 1 to 65535")
	}

	cfg, err := config.Load()
	if err != nil {
		return err
	}
	limits, err := config.LoadLimits()
	if err != nil {
		return err
	}
	remote, fallback, mock, err := upstreams(limits)
	if err != nil {
		return err
	}
	if remote != nil {
		defer remote.CloseIdleConnections()
	}
	if fallback != nil {
		defer fallback.CloseIdleConnections()
	}
	pg, err := pgx.ParseConfig(cfg.DatabaseURL)
	if err != nil {
		return errors.New("invalid DATABASE_URL")
	}
	opts, err := redis.ParseURL(cfg.RedisURL)
	if err != nil {
		return errors.New("invalid REDIS_URL")
	}
	opts.ContextTimeoutEnabled = true
	opts.DialTimeout = 2 * time.Second
	opts.MaxRetries = -1
	cache := redis.NewClient(opts)
	defer cache.Close()
	db := stdlib.OpenDB(*pg)
	defer db.Close()
	db.SetMaxOpenConns(12)
	db.SetMaxIdleConns(4)
	s := &store.Store{DB: db}
	startup, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	// A second process must not recover in-flight requests as abandoned.
	owner, err := pgx.ConnectConfig(startup, pg)
	if err != nil {
		return fmt.Errorf("connect database: %w", err)
	}
	defer owner.Close(context.WithoutCancel(ctx))
	var acquired bool
	if err := owner.QueryRow(startup, "SELECT pg_try_advisory_lock(hashtext('tiny-llm-gateway:server'))").Scan(&acquired); err != nil {
		return fmt.Errorf("server lock: %w", err)
	}
	if !acquired {
		return errors.New("another gateway owns this database")
	}
	if err := s.Init(startup, cfg.Seeds); err != nil {
		return fmt.Errorf("initialize database: %w", err)
	}
	if err := s.Recover(startup); err != nil {
		return fmt.Errorf("recover pending requests: %w", err)
	}
	cancel()
	bind := ""
	if remote != nil && mock {
		bind = "127.0.0.1"
	}
	ln, err := net.Listen("tcp", net.JoinHostPort(bind, strconv.FormatUint(n, 10)))
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	slog.Info("server_started", "address", ln.Addr().String())
	maintenance, stop := context.WithCancel(ctx)
	defer stop()
	go purgeReplays(maintenance, s)
	var handler http.Handler
	if remote != nil {
		localConsole := bind == "127.0.0.1" && os.Getenv("MOCK_LOCAL_CONSOLE") == "1"
		handler = httpapi.NewChatWithLimits(s, cache, mock, localConsole, remote, fallback, limits)
	} else {
		handler = httpapi.NewDemoWithLimits(s, cache, limits)
	}
	if obs, ok := handler.(httpapi.ObservedHandler); ok {
		interval, enabled, err := httpapi.ParseMetricsInterval(os.Getenv("METRICS_SUMMARY_INTERVAL"))
		if err != nil {
			slog.Warn("metrics_summary_disabled", "reason", "invalid_interval")
		} else if enabled {
			done := httpapi.StartMetricsSummary(maintenance, db, obs.Metrics, interval)
			defer func() {
				stop()
				<-done
			}()
		}
	}
	return serve(ctx, ln, handler)
}

func upstreams(limits config.Limits) (primary, fallback *upstream.Client, mock bool, err error) {
	const wait = 5 * time.Second
	trCfg := upstream.TransportConfig{
		KeepAlive:        limits.UpstreamKeepAlive,
		MaxIdleConns:     limits.UpstreamMaxIdleConns,
		IdleConnTimeout:  60 * time.Second,
		TLSHandshakeWait: 3 * time.Second,
		DialTimeout:      2 * time.Second,
	}
	switch os.Getenv("UPSTREAM_MODE") {
	case "", "mock":
		mock = true
		if v := os.Getenv("MOCK_UPSTREAM_BASE_URL"); v != "" {
			primary, err = upstream.NewLocalWithTransport(v, wait, trCfg)
		}
		if err != nil {
			return
		}
		if v := os.Getenv("MOCK_FALLBACK_BASE_URL"); v != "" {
			if primary == nil {
				err = errors.New("mock fallback requires a primary")
				return
			}
			fallback, err = upstream.NewLocalWithTransport(v, wait, trCfg)
		}
	case "real":
		primary, err = upstream.NewRealWithTransport(os.Getenv("REAL_UPSTREAM_BASE_URL"), os.Getenv("REAL_UPSTREAM_API_KEY"), wait, trCfg)
		if err != nil {
			return
		}
		if v := os.Getenv("REAL_FALLBACK_BASE_URL"); v != "" {
			fallback, err = upstream.NewRealWithTransport(v, os.Getenv("REAL_FALLBACK_API_KEY"), wait, trCfg)
		}
	default:
		err = errors.New("unsupported UPSTREAM_MODE")
	}
	return
}

func purgeReplays(ctx context.Context, s *store.Store) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			clean, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := s.PurgeExpired(clean)
			if err == nil {
				err = s.PurgeDemo(clean)
			}
			cancel()
			if err != nil && ctx.Err() == nil {
				slog.Error("replay_cleanup_failed")
			}
		}
	}
}

func serve(ctx context.Context, ln net.Listener, handler http.Handler) error {
	server := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	done := make(chan error, 1)
	go func() { done <- server.Serve(ln) }()

	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		// The signal has canceled ctx, but in-flight requests still get time to finish.
		drain, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(drain); err != nil {
			_ = server.Close()
			return fmt.Errorf("shutdown: %w", err)
		}
		if err := <-done; !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	}
}
