package httpapi

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/redis/go-redis/v9"

	"tiny-llm-gateway/internal/config"
	"tiny-llm-gateway/internal/moderation"
	"tiny-llm-gateway/internal/ratelimit"
	"tiny-llm-gateway/internal/store"
	"tiny-llm-gateway/internal/upstream"
)

const sample = `{"model":"test","messages":[{"role":"user","content":"abc"}]}`

type harness struct {
	ctx   context.Context
	p     *pipeline
	h     http.Handler
	token string
	key   store.Key
	calls atomic.Int32
}

func success() store.Outcome {
	return store.Outcome{Status: 200, Usage: &store.Usage{Prompt: 900, Completion: 101}, Body: []byte(`{"choices":[]}`)}
}

func fixture(t *testing.T, rpm, limit, balance int, mock bool) *harness {
	t.Helper()
	ctx := testContext(t)
	s, cache := dependencies(t, ctx)
	token, prefix := randomID(t), "test:"+randomID(t)
	seeds := testSeeds(t)
	seeds.Demo = config.KeyHash(token)
	must(t, s.Init(ctx, seeds))
	execSQL(t, ctx, s.DB, `UPDATE api_keys SET rpm_limit=$1,daily_quota_limit=$2,credit_balance=$3 WHERE key_hash=$4`,
		rpm, limit, balance, seeds.Demo)
	key, err := s.LookupKey(ctx, seeds.Demo)
	must(t, err)
	t.Cleanup(func() {
		var cursor uint64
		for {
			names, c, err := cache.Scan(ctx, cursor, prefix+"*", 100).Result()
			must(t, err)
			if len(names) > 0 {
				must(t, cache.Del(ctx, names...).Err())
			}
			cursor = c
			if c == 0 {
				break
			}
		}
		must(t, cache.Del(ctx, authPrefix+seeds.Demo).Err())
	})
	m := &Metrics{}
	lim := config.DefaultLimits()
	lim.ChatGlobalMax = 64
	lim.ChatKeyMax = 64
	p := &pipeline{store: s, guard: &ratelimit.Guard{Prefix: prefix, Redis: cache, Store: s}, filter: moderation.New(""), mock: mock, metrics: m, limits: lim, limiter: newLimiter(lim, m)}
	f := &harness{ctx: ctx, p: p, h: newHandler(s, cache, m, lim, prefix, p.serve), token: token, key: key}
	p.send = func(context.Context, dispatch) store.Outcome { f.calls.Add(1); return success() }
	return f
}

func (f *harness) post(ctx context.Context, raw, idem string) *httptest.ResponseRecorder {
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(raw)).WithContext(ctx)
	req.Header.Set("Authorization", "Bearer "+f.token)
	req.Header.Set("X-Request-Id", "same-external-trace")
	if idem != "" {
		req.Header.Set("Idempotency-Key", idem)
	}
	w := httptest.NewRecorder()
	f.h.ServeHTTP(w, req)
	return w
}

func (f *harness) expect(t *testing.T, raw, idem string, code int, substring string) *httptest.ResponseRecorder {
	t.Helper()
	w := f.post(f.ctx, raw, idem)
	if w.Code != code || !strings.Contains(w.Body.String(), substring) {
		t.Fatalf("got %d %s, want %d %s", w.Code, w.Body.String(), code, substring)
	}
	return w
}

func (f *harness) check(t *testing.T, calls int32, remaining, ledger int64) {
	t.Helper()
	b, err := f.p.store.Balance(f.ctx, f.key.ID)
	must(t, err)
	n := scalar(t, f.ctx, f.p.store.DB, "SELECT count(*) FROM credit_ledger")
	if f.calls.Load() != calls || b != remaining || n != ledger {
		t.Fatalf("calls=%d balance=%d ledger=%d, want %d/%d/%d", f.calls.Load(), b, n, calls, remaining, ledger)
	}
}

func TestAdmission(t *testing.T) {
	f := fixture(t, 80, 1, 10, false)
	for _, bad := range []string{
		`{"model":"x","model":"test","messages":[]}`,
		`{"model":"x","messages":[{"role":"user","content":"a","content":"b"}]}`,
		sample + "{}", `{"model":"x","messages":[{"role":"user","content":[{"type":"image"}]}]}`,
		`{"model":"x","messages":[{"role":"user","content":"a"}],"stream":true}`,
	} {
		f.expect(t, bad, "idem", 400, "invalid_request")
	}
	f.expect(t, strings.Repeat("x", maxBody+1), "", 413, "request_too_large")
	for _, bad := range []string{
		strings.Replace(sample, "abc", "fOrBiDdEn_SeCrEt", 1),
		`{"model":"x","messages":[{"role":"system","content":"text"},{"role":"user","content":[{"type":"text","text":"违法测"},{"type":"text","text":"试词"}]}]}`,
	} {
		f.expect(t, bad, "a", 400, "content_blocked")
	}
	f.check(t, 0, 10, 0)
	if scalar(t, f.ctx, f.p.store.DB, `SELECT count(*) FROM request_logs
        WHERE error_code='content_blocked' AND response_body IS NULL AND attempts=0 AND fingerprint IS NULL`) != 2 {
		t.Fatal("bad block logs")
	}
	first := f.expect(t, sample, "a", 200, "choices")
	replay := f.expect(t, `{"messages":[{"content":"abc","role":"user"}], "model":"test"}`, "a", 200, "choices")
	if first.Header().Get("X-Credits-Remaining") != "8" || replay.Header().Get("X-Idempotency-Replayed") != "true" ||
		replay.Header().Get("X-Gateway-Attempts") != "0" {
		t.Fatal("bad replay headers")
	}
	f.expect(t, strings.Replace(sample, "abc", "xyz", 1), "a", 409, "idempotency_conflict")
	f.expect(t, sample, "b", 429, "daily_quota")
	f.check(t, 1, 8, 2)
	// Only remove this test's quota state; the cold probe must rehydrate it.
	f.p.guard.Prefix += ":after-loss"
	f.expect(t, sample, "c", 429, "daily_quota")
	f.check(t, 1, 8, 2)
}

func TestLimitsAndDegradation(t *testing.T) {
	f := fixture(t, 80, 1, 4, true)
	f.expect(t, sample, "a", 402, "insufficient_credits")
	f.check(t, 0, 4, 0)
	execSQL(t, f.ctx, f.p.store.DB, "UPDATE api_keys SET credit_balance=5 WHERE id=$1", f.key.ID)
	f.expect(t, sample, "a", 200, "choices")
	f.check(t, 1, 3, 2)
	degraded := f.expect(t, sample, "b", 200, "choices")
	if degraded.Header().Get("X-Gateway-Degraded") != "quota_fallback_mock" || degraded.Header().Get("X-Gateway-Upstream") != "mock-degraded" {
		t.Fatal("not degraded")
	}
	f.check(t, 2, 3, 2)
	if scalar(t, f.ctx, f.p.store.DB, "SELECT count(*) FROM request_logs WHERE upstream_used='mock-degraded'") != 1 {
		t.Fatal("missing degraded log")
	}
	closed := redis.NewClient(f.p.guard.Redis.Options())
	closed.Close()
	f.p.guard.Redis = closed
	f.expect(t, sample, "c", 503, "service_unavailable")
	f.check(t, 2, 3, 2)
}

func TestParallelIdempotency(t *testing.T) {
	f := fixture(t, 100, 100, 10, false)
	started, release := make(chan struct{}, 1), make(chan struct{})
	f.p.send = func(ctx context.Context, d dispatch) store.Outcome {
		f.calls.Add(1)
		select {
		case started <- struct{}{}:
		default:
		}
		select {
		case <-ctx.Done():
			return store.Outcome{Status: 502}
		case <-release:
			return success()
		}
	}
	first := make(chan *httptest.ResponseRecorder, 1)
	go func() { first <- f.post(f.ctx, sample, "same") }()
	select {
	case <-started:
	case w := <-first:
		t.Fatalf("no dispatch: %d %s", w.Code, w.Body)
	case <-f.ctx.Done():
		t.Fatal("dispatch timeout")
	}
	var conflicts atomic.Int32
	parallel(29, func(i int) {
		w := f.post(f.ctx, sample, "same")
		if w.Code == 409 && strings.Contains(w.Body.String(), "idempotency_in_progress") {
			conflicts.Add(1)
		}
	})
	close(release)
	w := <-first
	if conflicts.Load() != 29 || w.Code != 200 {
		t.Fatal(conflicts.Load(), w.Code)
	}
	f.expect(t, sample, "same", 200, "choices")
	f.check(t, 1, 8, 2)
	if scalar(t, f.ctx, f.p.store.DB, "SELECT count(*) FROM request_logs") != 1 {
		t.Fatal("duplicate statistics")
	}
	t.Logf("clients=30 pending=%d dispatch=%d holds=1 terminal=1", conflicts.Load(), f.calls.Load())
}

func TestParallelFivePointHold(t *testing.T) {
	f := fixture(t, 100, 100, 10, false)
	release := make(chan struct{})
	f.p.send = func(ctx context.Context, _ dispatch) store.Outcome {
		f.calls.Add(1)
		select {
		case <-ctx.Done():
			return store.Outcome{Status: 502}
		case <-release:
			return success()
		}
	}
	results := make(chan int, 20)
	for i := 0; i < 20; i++ {
		go func(i int) { results <- f.post(f.ctx, sample, fmt.Sprint(i)).Code }(i)
	}
	defer func() {
		if release != nil {
			close(release)
		}
	}()
	for i := 0; i < 18; i++ {
		select {
		case code := <-results:
			if code != 402 {
				t.Fatalf("expected insufficient, got %d", code)
			}
		case <-f.ctx.Done():
			t.Fatal("blocked")
		}
	}
	close(release)
	for i := 0; i < 2; i++ {
		if code := <-results; code != 200 {
			t.Error(code)
		}
	}
	release = nil
	f.check(t, 2, 6, 4)
	t.Log("20 requests at 5 credits: admitted=2 denied=18")
}

func TestRefundPaths(t *testing.T) {
	f := fixture(t, 100, 3, 10, false)
	var stop context.CancelFunc
	f.p.send = func(ctx context.Context, d dispatch) store.Outcome {
		switch f.calls.Add(1) {
		case 1:
			return store.Outcome{Status: 502}
		case 2:
			return store.Outcome{Status: 200, Body: []byte(`{"choices":[]}`)}
		default:
			stop()
			return success()
		}
	}
	f.expect(t, sample, "a", 502, "upstream_error")
	f.expect(t, sample, "a", 409, "idempotency_unavailable")
	f.expect(t, sample, "b", 200, "choices")
	f.expect(t, sample, "b", 200, "choices")
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	stop = cancel
	f.post(ctx, strings.Replace(sample, `{"model"`, `{"stream":true,"model"`, 1), "")
	f.expect(t, sample, "c", 429, "daily_quota")
	f.check(t, 3, 10, 6)
	if scalar(t, f.ctx, f.p.store.DB, `SELECT count(*) FROM request_logs WHERE attempts=1 AND status_code IN(200,499,502)
        AND usage_status='unknown' AND prompt_tokens IS NULL AND completion_tokens IS NULL`) != 3 ||
		scalar(t, f.ctx, f.p.store.DB, "SELECT count(*) FROM credit_ledger WHERE entry_type='refund'") != 3 {
		t.Fatal("bad refund")
	}
}

func TestExplicitUpstreamTimeoutReason(t *testing.T) {
	f := fixture(t, 100, 5, 10, false)
	for _, status := range []int{408, 400, 502} {
		f.p.primary = func(context.Context, dispatch, func([]byte) error) (store.Outcome, error) {
			f.calls.Add(1)
			return store.Outcome{}, upstream.StatusError(status)
		}
		w := f.expect(t, sample, fmt.Sprint(status), 502, "upstream_error")
		if strings.Contains(w.Body.String(), "upstream_timeout") != (status == 408) {
			t.Fatalf("status %d: %s", status, w.Body.String())
		}
	}
	f.check(t, 3, 10, 6)
}
