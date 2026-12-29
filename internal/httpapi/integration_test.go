package httpapi

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/redis/go-redis/v9"

	"tiny-llm-gateway/internal/config"
	"tiny-llm-gateway/internal/store"
)

func randomID(t *testing.T) string {
	t.Helper()
	var data [16]byte
	if _, err := rand.Read(data[:]); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(data[:])
}

// All test connections use a private search_path. Never truncate application data or flush Redis.
func dependencies(t *testing.T, ctx context.Context) (*store.Store, *redis.Client) {
	t.Helper()
	dsn, addr := os.Getenv("TEST_DATABASE_URL"), os.Getenv("TEST_REDIS_URL")
	if dsn == "" && addr == "" {
		t.Skip("set TEST_DATABASE_URL and TEST_REDIS_URL for PostgreSQL + Redis")
	}
	if dsn == "" || addr == "" {
		t.Fatal("both test URLs are required")
	}
	pg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal("invalid TEST_DATABASE_URL")
	}
	opt, err := redis.ParseURL(addr)
	if err != nil {
		t.Fatal("invalid TEST_REDIS_URL")
	}
	opt.ContextTimeoutEnabled = true
	cache := redis.NewClient(opt)
	t.Cleanup(func() { cache.Close() })
	schema := "test_" + randomID(t)
	admin := stdlib.OpenDB(*pg.Copy())
	t.Cleanup(func() { admin.Close() })
	execSQL(t, ctx, admin, "CREATE SCHEMA "+schema)
	t.Cleanup(func() {
		clean, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		execSQL(t, clean, admin, "DROP SCHEMA "+schema+" CASCADE")
	})
	pg.RuntimeParams["search_path"] = schema
	db := stdlib.OpenDB(*pg)
	t.Cleanup(func() { db.Close() })
	return &store.Store{DB: db}, cache
}

func execSQL(t *testing.T, ctx context.Context, db *sql.DB, query string, args ...any) {
	t.Helper()
	if _, err := db.ExecContext(ctx, query, args...); err != nil {
		t.Fatal(err)
	}
}

func get(t *testing.T, h http.Handler, path, token string, want int) string {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	req.Header.Set("X-Request-Id", "trace:1")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != want || w.Header().Get("X-Request-Id") != "trace:1" || !json.Valid(w.Body.Bytes()) {
		t.Fatalf("%s: got %d %s, want %d with valid JSON and trace", path, w.Code, w.Body.String(), want)
	}
	if want != 200 {
		code := map[int]string{400: "invalid_request", 401: "unauthorized", 503: "service_unavailable"}[want]
		var body struct {
			Error struct {
				Code      string         `json:"code"`
				RequestID string         `json:"request_id"`
				Details   map[string]any `json:"details"`
			} `json:"error"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || body.Error.Code != code ||
			body.Error.Details == nil || body.Error.RequestID != "trace:1" {
			t.Fatalf("invalid error: %s", w.Body.String())
		}
	}
	return w.Body.String()
}

func TestGateway(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	s, cache := dependencies(t, ctx)
	demo, v1, v2 := randomID(t), randomID(t), randomID(t)
	seeds := config.SeedHashes{Demo: config.KeyHash(demo), EvalV1: config.KeyHash(v1), EvalV2: config.KeyHash(v2)}
	defer func() {
		if err := cache.Del(ctx, authPrefix+seeds.Demo, authPrefix+seeds.EvalV1, authPrefix+seeds.EvalV2).Err(); err != nil {
			t.Error(err)
		}
	}()
	if err := s.Init(ctx, seeds); err != nil {
		t.Fatal(err)
	}
	h := newHandler(s, cache, &Metrics{}, config.DefaultLimits(), "test:gw:"+randomID(t), nil)
	db := s.DB
	t.Run("migration_and_seed_restart", func(t *testing.T) {
		var count int
		err := db.QueryRowContext(ctx, `SELECT count(*) FROM api_keys WHERE
            (name='joblens-public-demo' AND key_hash=$1 AND rpm_limit=5 AND daily_quota_limit=20
                AND on_quota_exceeded='fallback_mock' AND credit_balance=100)
            OR (name IN ('joblens-eval-v1','joblens-eval-v2') AND key_hash IN ($2,$3)
                AND rpm_limit=60 AND daily_quota_limit IS NULL AND on_quota_exceeded='reject'
                AND credit_balance=10000)`, seeds.Demo, seeds.EvalV1, seeds.EvalV2).Scan(&count)
		if err != nil || count != 3 {
			t.Fatal("seed defaults", count, err)
		}
		execSQL(t, ctx, db, "UPDATE api_keys SET credit_balance=77 WHERE key_hash=$1", seeds.Demo)
		execSQL(t, ctx, db, "UPDATE api_keys SET enabled=false WHERE key_hash=$1", seeds.EvalV2)
		if err := s.Init(ctx, seeds); err != nil {
			t.Fatal(err)
		}
		var tables, keys, balance, indexes int
		err = db.QueryRowContext(ctx, `SELECT
            (SELECT count(*) FROM pg_tables WHERE schemaname=current_schema()),
            (SELECT count(*) FROM api_keys),
            (SELECT credit_balance FROM api_keys WHERE key_hash=$1),
            (SELECT count(*) FROM pg_indexes WHERE schemaname=current_schema() AND indexname IN
            ('credit_ledger_key_time','credit_ledger_one_terminal','request_logs_key_time',
            'request_logs_time','request_logs_key_idempotency'))`, seeds.Demo).Scan(&tables, &keys, &balance, &indexes)
		if err != nil || tables != 3 || keys != 3 || balance != 77 || indexes != 5 {
			t.Fatal(tables, keys, balance, indexes, err)
		}
		t.Logf("tables=%d keys=%d indexes=%d balance_after_restart=%d", tables, keys, indexes, balance)
		if _, err := s.LookupKey(ctx, seeds.EvalV2); !errors.Is(err, sql.ErrNoRows) {
			t.Fatal("disabled key was re-enabled on startup", err)
		}
		changed := seeds
		changed.Demo = config.KeyHash(randomID(t))
		if err := s.Init(ctx, changed); err == nil {
			t.Fatal("unexpected automatic key rotation")
		}
	})
	t.Run("readiness_and_dependency_outages", func(t *testing.T) {
		get(t, h, "/readyz", "", 200)
		closed := redis.NewClient(cache.Options())
		closed.Close()
		noRedis := New(s, closed)
		offlineDB, err := sql.Open("pgx", "")
		if err != nil {
			t.Fatal(err)
		}
		offlineDB.Close()
		for _, broken := range []http.Handler{noRedis, New(&store.Store{DB: offlineDB}, cache)} {
			get(t, broken, "/healthz", "", 200)
			get(t, broken, "/readyz", "", 503)
			get(t, broken, "/v1/requests", demo, 503)
		}
	})
	t.Run("bearer_and_error_contract", func(t *testing.T) {
		execSQL(t, ctx, db, "UPDATE api_keys SET enabled=false WHERE key_hash=$1", seeds.EvalV2)
		for _, endpoint := range []string{"/v1/requests", "/v1/credits/ledger", "/v1/usage/summary"} {
			for _, token := range []string{"", "not-a-key", v2} {
				get(t, h, endpoint, token, 401)
			}
		}
		req := httptest.NewRequest("GET", "/v1/requests", nil)
		req.Header.Add("Authorization", "Bearer "+demo)
		req.Header.Add("Authorization", "Bearer "+v1)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		id := w.Header().Get("X-Request-Id")
		if w.Code != 401 || id == "" || !strings.Contains(w.Body.String(), id) {
			t.Fatal("ambiguous bearer or missing trace ID")
		}
	})
	t.Run("cold_cache_and_expiry", func(t *testing.T) {
		testCache(t, ctx, s, cache, v1)
	})
	t.Run("invalid_queries", func(t *testing.T) {
		for _, q := range []string{"limit=0", "limit=-1", "limit=101", "limit=x", "limit=1&limit=2", "cursor=", "cursor=bad", "cursor=%ZZ"} {
			get(t, h, "/v1/requests?"+q, demo, 400)
			get(t, h, "/v1/credits/ledger?"+q, demo, 400)
		}
		for _, q := range []string{
			"from=bad", "to=",
			"from=2026-02-01T00:00:00Z&to=2026-01-01T00:00:00Z",
			"from=2026-01-01T00:00:00Z&to=2026-01-01T00:00:00Z",
			"from=2026-01-01T00:00:00Z&to=2026-04-01T00:00:00.001Z",
		} {
			get(t, h, "/v1/usage/summary?"+q, demo, 400)
		}
	})
	t.Run("empty_lists", func(t *testing.T) {
		for _, path := range []string{"/v1/requests", "/v1/credits/ledger"} {
			if strings.TrimSpace(get(t, h, path, demo, 200)) != `{"items":[],"next_cursor":null}` {
				t.Fatal("empty list must be an array with no next cursor")
			}
		}
	})
	insertHistory(t, ctx, db)
	t.Run("constraints", func(t *testing.T) {
		testConstraints(t, ctx, db)
	})
	t.Run("keyset_and_isolation", func(t *testing.T) {
		testPages(t, h, demo, v1)
	})
	t.Run("usage_and_live_balance", func(t *testing.T) {
		get(t, h, "/v1/usage/summary", demo, 200)
		execSQL(t, ctx, db, "UPDATE api_keys SET credit_balance=71 WHERE key_hash=$1", seeds.Demo)
		testUsage(t, h, demo, v1)
	})
}

func testCache(t *testing.T, ctx context.Context, s *store.Store, cache *redis.Client, token string) {
	var calls atomic.Int32
	a := authenticator{redis: cache, lookup: func(ctx context.Context, hash string) (store.Key, error) {
		calls.Add(1)
		return s.LookupKey(ctx, hash)
	}}
	headers := http.Header{"Authorization": {"Bearer " + token}}
	const n = 30
	start, done := make(chan struct{}), make(chan error, n)
	for i := 0; i < n; i++ {
		go func() {
			<-start
			key, err := a.authenticate(ctx, headers)
			if err == nil && (key.ID == 0 || key.RPMLimit != 60 || key.DailyQuotaLimit != nil) {
				err = errors.New("wrong policy")
			}
			done <- err
		}()
	}
	close(start)
	for i := 0; i < n; i++ {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	name := authPrefix + config.KeyHash(token)
	value, err := cache.Get(ctx, name).Result()
	if err != nil || strings.Contains(value, token) || strings.Contains(value, "balance") {
		t.Fatal("unsafe or absent cache", err)
	}
	ttl, err := cache.PTTL(ctx, name).Result()
	if err != nil || ttl < 269*time.Second || ttl > 330*time.Second || calls.Load() != 1 {
		t.Fatal(ttl, calls.Load(), err)
	}
	t.Logf("clients=%d database_lookups=%d remaining_ttl=%s", n, calls.Load(), ttl)
	if err := cache.PExpire(ctx, name, time.Millisecond).Err(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(10 * time.Millisecond)
	if _, err := a.authenticate(ctx, headers); err != nil || calls.Load() != 2 {
		t.Fatal("cache not refreshed", err)
	}
	execSQL(t, ctx, s.DB, "UPDATE api_keys SET enabled=false WHERE key_hash=$1", config.KeyHash(token))
	if err := cache.Del(ctx, name).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := a.authenticate(ctx, headers); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("disabled key accepted", err)
	}
	execSQL(t, ctx, s.DB, "UPDATE api_keys SET enabled=true WHERE key_hash=$1", config.KeyHash(token))
}
