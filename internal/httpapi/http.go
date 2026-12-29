package httpapi

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"time"

	"github.com/redis/go-redis/v9"

	"tiny-llm-gateway/internal/moderation"
	"tiny-llm-gateway/internal/ratelimit"
	"tiny-llm-gateway/internal/store"
	"tiny-llm-gateway/internal/upstream"
)

type api struct {
	store   *store.Store
	auth    authenticator
	metrics *Metrics
}

var traceID = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)

func New(s *store.Store, cache *redis.Client) http.Handler {
	return newHandler(s, cache, &Metrics{}, nil)
}

// NewChat wires an operator-configured upstream. Mock and real accounting
// remain disjoint, and secrets are owned by the upstream clients.
func NewChat(s *store.Store, cache *redis.Client, mock, localConsole bool, primary, fallback *upstream.Client) http.Handler {
	m := &Metrics{}
	p := &pipeline{store: s, guard: &ratelimit.Guard{Redis: cache, Store: s, Prefix: "tiny:quota:v1"},
		filter: moderation.FromEnv(), mock: mock, primary: remoteAttempt(primary), fallback: remoteAttempt(fallback), metrics: m}
	if mock && localConsole {
		send := p.primary
		p.primary = func(ctx context.Context, d dispatch, emit func([]byte) error) (store.Outcome, error) {
			if d.Degraded {
				return demoAttempt(ctx, d, emit)
			}
			return send(ctx, d, emit)
		}
		return newHandler(s, cache, m, p.serve, p.demoRoutes)
	}
	return newHandler(s, cache, m, p.serve)
}

func remoteAttempt(client *upstream.Client) attempt {
	if client == nil {
		return nil
	}
	return func(ctx context.Context, d dispatch, emit func([]byte) error) (store.Outcome, error) {
		out := store.Outcome{Status: 200}
		var usage *upstream.Usage
		var err error
		if d.Stream {
			usage, err = client.Stream(ctx, d.Body, emit)
		} else {
			var reply upstream.Reply
			reply, err = client.Complete(ctx, d.Body)
			out.Body, usage = reply.Body, reply.Usage
		}
		if usage != nil {
			out.Usage = &store.Usage{Prompt: usage.Prompt, Completion: usage.Completion}
		}
		return out, err
	}
}

// The chat route is installed only when an upstream has been supplied.
func newHandler(s *store.Store, cache *redis.Client, metrics *Metrics, chat protectedHandler, extra ...func(*http.ServeMux)) http.Handler {
	if metrics == nil {
		metrics = &Metrics{}
	}
	a := &api{store: s, auth: authenticator{redis: cache, lookup: s.LookupKey}, metrics: metrics}
	mux := http.NewServeMux()
	get := func(path string, handle http.HandlerFunc) {
		mux.HandleFunc("GET "+path, handle)
		mux.HandleFunc(path, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Allow", "GET, HEAD")
			failure(w, 405, "method_not_allowed", "该接口不支持此请求方式。")
		})
	}
	get("/healthz", healthy)
	get("/readyz", a.ready)
	get("/v1/requests", a.authorized(listHandler(s.Requests)))
	get("/v1/credits/ledger", a.authorized(listHandler(s.Ledger)))
	get("/v1/usage/summary", a.authorized(a.summary))
	if chat != nil {
		mux.HandleFunc("POST /v1/chat/completions", a.authorized(chat))
	}
	for _, register := range extra {
		register(mux)
	}
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		failure(w, 404, "not_found", "接口不存在。")
	})
	return ObservedHandler{
		Metrics: metrics,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			id := r.Header.Get("X-Request-Id")
			if !traceID.MatchString(id) {
				var buf [16]byte
				if _, err := rand.Read(buf[:]); err != nil {
					unavailable(w)
					return
				}
				id = hex.EncodeToString(buf[:])
			}
			w.Header().Set("X-Request-Id", id)
			w.Header().Set("Cache-Control", "no-store")
			mux.ServeHTTP(w, r)
		}),
	}
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func failure(w http.ResponseWriter, status int, code, message string) {
	failureDetails(w, status, code, message, nil)
}

func failureDetails(w http.ResponseWriter, status int, code, message string, details map[string]string) {
	if details == nil {
		details = map[string]string{}
	}
	writeJSON(w, status, map[string]any{"error": map[string]any{
		"code": code, "message": message, "request_id": w.Header().Get("X-Request-Id"), "details": details,
	}})
}

func unavailable(w http.ResponseWriter) {
	failure(w, 503, "service_unavailable", "依赖服务不可用，请稍后重试。")
}

func healthy(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, 200, map[string]string{"status": "ok"})
}

func (a *api) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if a.store.DB.PingContext(ctx) != nil || a.auth.redis.Ping(ctx).Err() != nil {
		unavailable(w)
		return
	}
	healthy(w, r)
}

type protectedHandler func(http.ResponseWriter, *http.Request, store.Key)

func (a *api) authorized(next protectedHandler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		key, err := a.auth.authenticate(ctx, r.Header)
		if errors.Is(err, sql.ErrNoRows) {
			a.metrics.recordAuthRejected(http.StatusUnauthorized)
			w.Header().Set("WWW-Authenticate", "Bearer")
			failure(w, 401, "unauthorized", "虚拟密钥无效或已停用。")
			return
		}
		if err != nil {
			a.metrics.recordAuthRejected(http.StatusServiceUnavailable)
			unavailable(w)
			return
		}
		next(w, r, key)
	}
}
