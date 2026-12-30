package httpapi

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"tiny-llm-gateway/internal/config"
	"tiny-llm-gateway/internal/store"
)

func TestDemoIssueIPAndGlobalIsolation(t *testing.T) {
	ctx := testContext(t)
	s, cache := dependencies(t, ctx)
	must(t, s.Init(ctx, testSeeds(t)))
	prefix := "test:issue:" + randomID(t)
	limits := config.DefaultLimits()
	limits.DemoIssueGlobalRPM = 5
	limits.DemoIssueIPRPM = 3
	h := newDemo(s, cache, prefix, limits)

	issue := func(remoteAddr, xff string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, "/v1/demo/session", nil).WithContext(ctx)
		r.RemoteAddr = remoteAddr
		r.Header.Set("X-Demo-Session", "1")
		if xff != "" {
			r.Header.Set("X-Forwarded-For", xff)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}

	// Source A hits IP limit 3/min; 4th & 5th attempts (even forging XFF) get 429 ip
	// and MUST NOT consume global budget (still 2 left for Source B).
	for i := 0; i < 3; i++ {
		if w := issue("198.51.100.10:1234", ""); w.Code != 201 {
			t.Fatalf("source A #%d: got %d (%s)", i+1, w.Code, w.Body)
		}
	}
	for i, xff := range []string{"", "203.0.113.88"} {
		w := issue("198.51.100.10:5678", xff)
		if w.Code != 429 || !strings.Contains(w.Body.String(), `"reason":"ip"`) || w.Header().Get("Retry-After") == "" {
			t.Fatalf("source A blocked #%d: code=%d body=%s ra=%s", i, w.Code, w.Body, w.Header().Get("Retry-After"))
		}
	}
	// Source B can still use the remaining 2 global slots; 3rd hits global limit.
	for i := 0; i < 2; i++ {
		if w := issue("198.51.100.20:1234", ""); w.Code != 201 {
			t.Fatalf("source B #%d: got %d (%s)", i+1, w.Code, w.Body)
		}
	}
	if w := issue("198.51.100.20:1234", ""); w.Code != 429 || !strings.Contains(w.Body.String(), `"reason":"global"`) {
		t.Fatalf("source B global block: code=%d body=%s", w.Code, w.Body)
	}
	// Verify raw IP addresses are not stored in Redis keys.
	keys, err := cache.Keys(ctx, prefix+"*").Result()
	must(t, err)
	for _, k := range keys {
		if strings.Contains(k, "198.51.100.") {
			t.Fatalf("raw IP leaked in Redis key: %s", k)
		}
	}
	t.Cleanup(func() {
		if len(keys) > 0 {
			cache.Del(context.Background(), keys...)
		}
	})
	snap := h.(ObservedHandler).Metrics.Snapshot(nil)
	if snap.DemoIssueIP != 2 || snap.DemoIssueGlobal != 1 {
		t.Fatalf("unexpected demo issue metrics: ip=%d global=%d", snap.DemoIssueIP, snap.DemoIssueGlobal)
	}

	// Redis outage returns 503.
	closed := redis.NewClient(cache.Options())
	closed.Close()
	broken := newDemo(s, closed, prefix+":broken", limits)
	r := httptest.NewRequest(http.MethodPost, "/v1/demo/session", nil).WithContext(ctx)
	r.Header.Set("X-Demo-Session", "1")
	w := httptest.NewRecorder()
	broken.ServeHTTP(w, r)
	if w.Code != 503 {
		t.Fatalf("expected 503 on Redis outage, got %d", w.Code)
	}
}

func TestGlobalChatLimitAppliesToLongLivedKeys(t *testing.T) {
	f := fixture(t, 100, 100, 1000, true)
	f.p.limits = config.DefaultLimits()
	f.p.limits.GlobalChatRPM = 1
	f.h = newHandler(f.p.store, f.p.guard.Redis, f.p.metrics, f.p.limits, f.p.guard.Prefix, f.p.serve)

	f.expect(t, sample, "g-1", 200, "choices")
	w := f.post(f.ctx, sample, "g-2")
	if w.Code != 429 || !strings.Contains(w.Body.String(), `"reason":"global"`) || w.Header().Get("Retry-After") == "" {
		t.Fatalf("expected global 429 on long-lived key, got %d %s", w.Code, w.Body)
	}
	// Early overload rejection must NOT write request_logs or attach X-Credits-Remaining.
	if w.Header().Get("X-Credits-Remaining") != "" {
		t.Fatalf("overload rejection must not query balance, got %q", w.Header().Get("X-Credits-Remaining"))
	}
	var rows int
	must(t, f.p.store.DB.QueryRowContext(f.ctx, "SELECT count(*) FROM request_logs").Scan(&rows))
	if rows != 1 {
		t.Fatalf("overload rejection wrote request_logs: count=%d, want 1", rows)
	}
	if f.p.metrics.Snapshot(nil).RejectGlobal != 1 {
		t.Fatalf("expected reject_global=1")
	}
}

func TestAuthCancelIsolationAndBoundedMisses(t *testing.T) {
	ctx := testContext(t)
	s, cache := dependencies(t, ctx)
	must(t, s.Init(ctx, testSeeds(t)))
	token := "tok-" + randomID(t)
	digest := config.KeyHash(token)
	execSQL(t, ctx, s.DB, `INSERT INTO api_keys(name, key_hash, rpm_limit, on_quota_exceeded, credit_balance, max_attempts)
		VALUES('auth-test', $1, 10, 'reject', 100, 1)`, digest)
	t.Cleanup(func() { cache.Del(context.Background(), authPrefix+digest) })

	entered := make(chan struct{}, 10)
	release := make(chan struct{})
	var lookups atomic.Int32
	a := newAuthenticator(cache, func(lctx context.Context, hash string) (store.Key, error) {
		lookups.Add(1)
		entered <- struct{}{}
		select {
		case <-release:
			return s.LookupKey(lctx, hash)
		case <-lctx.Done():
			return store.Key{}, lctx.Err()
		}
	}, 8, 2)

	// 1. First waiter cancels while lookup is in flight; second waiter MUST succeed.
	h := http.Header{"Authorization": {"Bearer " + token}}
	c1, cancel1 := context.WithCancel(ctx)
	err1 := make(chan error, 1)
	err2 := make(chan error, 1)
	go func() { _, e := a.authenticate(c1, h); err1 <- e }()
	<-entered
	go func() { _, e := a.authenticate(ctx, h); err2 <- e }()
	time.Sleep(30 * time.Millisecond)
	cancel1()
	if !errors.Is(<-err1, context.Canceled) {
		t.Fatal("expected first waiter to see context.Canceled")
	}
	close(release)
	if e := <-err2; e != nil {
		t.Fatalf("second waiter failed after first cancelled: %v", e)
	}
	if lookups.Load() != 1 {
		t.Fatalf("expected 1 coalesced lookup, got %d", lookups.Load())
	}

	// 2. Random invalid-token flood under miss cap=2: concurrent misses never exceed 2.
	var active, peak atomic.Int32
	gate := make(chan struct{})
	a2 := newAuthenticator(cache, func(lctx context.Context, _ string) (store.Key, error) {
		cur := active.Add(1)
		for {
			p := peak.Load()
			if cur <= p || peak.CompareAndSwap(p, cur) {
				break
			}
		}
		defer active.Add(-1)
		<-gate
		return store.Key{}, sql.ErrNoRows
	}, 16, 2)
	var busyCount atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			hdr := http.Header{"Authorization": {"Bearer invalid-" + randomID(t)}}
			_, err := a2.authenticate(ctx, hdr)
			if errors.Is(err, errAuthBusy) {
				busyCount.Add(1)
			}
		}(i)
	}
	time.Sleep(80 * time.Millisecond)
	close(gate)
	wg.Wait()
	if peak.Load() > 2 || busyCount.Load() == 0 {
		t.Fatalf("invalid flood unbounded: peak=%d busy=%d", peak.Load(), busyCount.Load())
	}
}

func TestReadGateProtectsChatAndRefund(t *testing.T) {
	f := fixture(t, 100, 100, 100, true)
	limits := config.DefaultLimits()
	limits.ReadMaxInflight = 4
	limits.SummaryMaxInflight = 1
	limits.GlobalSummaryRPM = 100
	limits.KeySummaryRPM = 100
	limits.GlobalReadRPM = 100
	limits.KeyReadRPM = 100
	f.p.limits = limits
	a := &api{
		store:   f.p.store,
		auth:    newAuthenticator(f.p.guard.Redis, f.p.store.LookupKey, limits.AuthMaxInflight, limits.AuthMaxMissInflight),
		guard:   f.p.guard,
		limits:  limits,
		metrics: f.p.metrics,
		now:     time.Now,
	}
	f.h = newHandlerWithAPI(a, f.p.serve)

	// Hold the single summary slot; concurrent summary must fail fast with 429 concurrency.
	if !a.acquireReadSlot(true) {
		t.Fatal("failed to acquire summary slot")
	}
	r := httptest.NewRequest(http.MethodGet, "/v1/usage/summary", nil).WithContext(f.ctx)
	r.Header.Set("Authorization", "Bearer "+f.token)
	w := httptest.NewRecorder()
	f.h.ServeHTTP(w, r)
	if w.Code != 429 || !strings.Contains(w.Body.String(), `"reason":"concurrency"`) {
		t.Fatalf("expected 429 concurrency on saturated summary, got %d %s", w.Code, w.Body)
	}

	// While summary slot is saturated, balance light read, chat settle, and cancel refund still succeed.
	balBody := get(t, f.h, "/v1/credits/balance", f.token, 200)
	if !strings.Contains(balBody, `"credit_balance":100`) {
		t.Fatalf("unexpected balance response: %s", balBody)
	}
	// List endpoint attaches X-Credits-Remaining header.
	lr := httptest.NewRequest(http.MethodGet, "/v1/credits/ledger", nil).WithContext(f.ctx)
	lr.Header.Set("Authorization", "Bearer "+f.token)
	lw := httptest.NewRecorder()
	f.h.ServeHTTP(lw, lr)
	if lw.Code != 200 || lw.Header().Get("X-Credits-Remaining") != "100" {
		t.Fatalf("ledger missing balance header: code=%d hdr=%q", lw.Code, lw.Header().Get("X-Credits-Remaining"))
	}

	// Chat success (900+101 -> cost 2 -> 98) and cancel refund (+5 net 0).
	f.expect(t, sample, "chat-during-sum-1", 200, "choices")
	cctx, ccancel := context.WithCancel(f.ctx)
	f.p.send = func(context.Context, dispatch) store.Outcome {
		ccancel()
		return success()
	}
	f.post(cctx, `{"model":"test","stream":true,"messages":[{"role":"user","content":"cancel"}]}`, "")
	ccancel()
	a.releaseReadSlot(true)

	var bal int64
	must(t, f.p.store.DB.QueryRowContext(f.ctx, "SELECT credit_balance FROM api_keys WHERE id=$1", f.key.ID).Scan(&bal))
	if bal != 98 {
		t.Fatalf("expected balance 98 after settle + cancel refund, got %d", bal)
	}
	var bad int
	must(t, f.p.store.DB.QueryRowContext(f.ctx, `SELECT count(*) FROM request_logs WHERE status_code IS NULL
		OR (status_code=499 AND (usage_status<>'unknown' OR prompt_tokens IS NOT NULL OR completion_tokens IS NOT NULL))`).Scan(&bad))
	if bad != 0 {
		t.Fatalf("found %d pending or invalid cancel rows", bad)
	}
}

func TestSummaryWindowBoundaries(t *testing.T) {
	f := fixture(t, 100, 100, 100, true)
	fixedNow := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	a := &api{
		store:   f.p.store,
		auth:    newAuthenticator(f.p.guard.Redis, f.p.store.LookupKey, 16, 4),
		guard:   f.p.guard,
		limits:  config.DefaultLimits(),
		metrics: f.p.metrics,
		now:     func() time.Time { return fixedNow },
	}
	f.h = newHandlerWithAPI(a, nil)

	// Seed 4 rows: 100d ago (outside 90d), 90d ago exact (inclusive start), 20d ago (inside 30d), exact now (exclusive end).
	execSQL(t, f.ctx, f.p.store.DB, `
		INSERT INTO request_logs(api_key_id, request_id, model, upstream_used, attempts, status_code, usage_status, prompt_tokens, completion_tokens, latency_ms, created_at)
		VALUES
			($1, 'r-100d', 'm', 'mock-primary', 1, 200, 'known', 10, 20, 10, $2::timestamptz),
			($1, 'r-90d',  'm', 'mock-primary', 1, 200, 'known', 10, 20, 10, $3::timestamptz),
			($1, 'r-20d',  'm', 'mock-primary', 1, 200, 'known', 10, 20, 10, $4::timestamptz),
			($1, 'r-now',  'm', 'mock-primary', 1, 200, 'known', 10, 20, 10, $5::timestamptz)`,
		f.key.ID,
		fixedNow.Add(-100*24*time.Hour),
		fixedNow.Add(-90*24*time.Hour),
		fixedNow.Add(-20*24*time.Hour),
		fixedNow,
	)
	// Mutate live balance to simulate out-of-window balance change.
	execSQL(t, f.ctx, f.p.store.DB, "UPDATE api_keys SET credit_balance=42 WHERE id=$1", f.key.ID)

	read := func(q string) store.UsageSummary {
		var u store.UsageSummary
		must(t, json.Unmarshal([]byte(get(t, f.h, "/v1/usage/summary"+q, f.token, 200)), &u))
		return u
	}
	// No params: [now-30d, now) -> only r-20d; balance stays 42.
	if u := read(""); u.TotalRequests != 1 || u.CreditBalance != 42 {
		t.Fatalf("no params: %+v", u)
	}
	// Only to: [to-30d, to) -> r-100d (inclusive start) and r-90d for to = now-70d.
	if u := read("?to=" + fixedNow.Add(-70*24*time.Hour).Format(time.RFC3339)); u.TotalRequests != 2 || u.CreditBalance != 42 {
		t.Fatalf("only to: %+v", u)
	}
	// Only to exact row timestamp: [now-120d, now-90d) -> only r-100d (exclusive right endpoint).
	if u := read("?to=" + fixedNow.Add(-90*24*time.Hour).Format(time.RFC3339)); u.TotalRequests != 1 || u.CreditBalance != 42 {
		t.Fatalf("only to exclusive end: %+v", u)
	}
	// Only from: [from, now) -> r-90d and r-20d (exact 90d allowed; r-now excluded!).
	if u := read("?from=" + fixedNow.Add(-90*24*time.Hour).Format(time.RFC3339)); u.TotalRequests != 2 || u.CreditBalance != 42 {
		t.Fatalf("only from exact 90d: %+v", u)
	}
	// Exact 90d explicit [from, to) -> r-90d and r-20d.
	if u := read("?from=" + fixedNow.Add(-90*24*time.Hour).Format(time.RFC3339) + "&to=" + fixedNow.Format(time.RFC3339)); u.TotalRequests != 2 {
		t.Fatalf("explicit exact 90d: %+v", u)
	}
	// 90d + 1ms -> 400.
	get(t, f.h, "/v1/usage/summary?from="+fixedNow.Add(-90*24*time.Hour-time.Millisecond).Format(time.RFC3339Nano)+"&to="+fixedNow.Format(time.RFC3339Nano), f.token, 400)
	// Empty and inverted -> 400.
	get(t, f.h, "/v1/usage/summary?from="+fixedNow.Format(time.RFC3339)+"&to="+fixedNow.Format(time.RFC3339), f.token, 400)
	get(t, f.h, "/v1/usage/summary?from="+fixedNow.Format(time.RFC3339)+"&to="+fixedNow.Add(-time.Second).Format(time.RFC3339), f.token, 400)
}

func TestRequestIDRandFailureCountedOnceGAP05(t *testing.T) {
	m := &Metrics{}
	a := &api{
		metrics:  m,
		randRead: func([]byte) (int, error) { return 0, errors.New("entropy failure") },
		now:      time.Now,
	}
	h := newHandlerWithAPI(a, nil)
	r := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 503 || !strings.Contains(w.Body.String(), `"service_unavailable"`) {
		t.Fatalf("expected 503 service_unavailable, got %d %s", w.Code, w.Body)
	}
	s := m.Snapshot(nil)
	if s.RejectServiceUnavailable != 1 || s.SkippedDispatch != 1 || s.RejectUnauthorized != 0 {
		t.Fatalf("GAP-05 metric mismatch: unavail=%d skipped=%d unauth=%d", s.RejectServiceUnavailable, s.SkippedDispatch, s.RejectUnauthorized)
	}
}

func TestAuthWarmKeysBypassMissSemAndColdBounded(t *testing.T) {
	ctx := testContext(t)
	s, cache := dependencies(t, ctx)
	must(t, s.Init(ctx, testSeeds(t)))

	// Create 10 warm keys + 2 cold keys (1 to hold missSem, 1 extra to prove bounded rejection).
	warmTokens := make([]string, 10)
	for i := range warmTokens {
		tok := "warm-f5f05-" + randomID(t)
		warmTokens[i] = tok
		d := config.KeyHash(tok)
		execSQL(t, ctx, s.DB, `INSERT INTO api_keys(name,key_hash,rpm_limit,on_quota_exceeded,credit_balance,max_attempts)
			VALUES($1,$2,10,'reject',100,1)`, "warm-f5f05-"+randomID(t), d)
		t.Cleanup(func() { cache.Del(context.Background(), authPrefix+d) })
	}
	coldHold := "cold-hold-" + randomID(t)
	coldExtra := "cold-extra-" + randomID(t)
	badCacheTok := "bad-cache-" + randomID(t)
	for _, tok := range []string{coldHold, coldExtra, badCacheTok} {
		d := config.KeyHash(tok)
		execSQL(t, ctx, s.DB, `INSERT INTO api_keys(name,key_hash,rpm_limit,on_quota_exceeded,credit_balance,max_attempts)
			VALUES($1,$2,10,'reject',100,1)`, "cold-f5f05-"+randomID(t), d)
		t.Cleanup(func() { cache.Del(context.Background(), authPrefix+d) })
	}

	// Pre-warm the 10 warm tokens and verify invalid cache entry reloads from DB.
	var lookups atomic.Int32
	warmer := newAuthenticator(cache, func(lctx context.Context, h string) (store.Key, error) {
		lookups.Add(1)
		return s.LookupKey(lctx, h)
	}, 32, 4)
	for _, tok := range warmTokens {
		if _, err := warmer.authenticate(ctx, http.Header{"Authorization": {"Bearer " + tok}}); err != nil {
			t.Fatalf("warmup failed: %v", err)
		}
	}
	// Inject corrupted JSON cache entry for badCacheTok -> must reload via lookup and succeed.
	must(t, cache.Set(ctx, authPrefix+config.KeyHash(badCacheTok), `{"id":0}`, time.Minute).Err())
	beforeBad := lookups.Load()
	if _, err := warmer.authenticate(ctx, http.Header{"Authorization": {"Bearer " + badCacheTok}}); err != nil {
		t.Fatalf("bad cache entry must reload from DB, got %v", err)
	}
	if lookups.Load() != beforeBad+1 {
		t.Fatalf("expected bad cache entry to trigger 1 DB lookup, got %d", lookups.Load()-beforeBad)
	}

	// Now enforce gate=32, missSem=1; hold the single missSem slot with coldHold.
	coldEntered := make(chan struct{}, 2)
	releaseCold := make(chan struct{})
	var pgCalls atomic.Int32
	a := newAuthenticator(cache, func(lctx context.Context, h string) (store.Key, error) {
		pgCalls.Add(1)
		if h == config.KeyHash(coldHold) {
			coldEntered <- struct{}{}
			select {
			case <-releaseCold:
				return s.LookupKey(lctx, h)
			case <-lctx.Done():
				return store.Key{}, lctx.Err()
			}
		}
		return s.LookupKey(lctx, h)
	}, 32, 1)

	holdCtx, cancelHold := context.WithCancel(ctx)
	holdErr := make(chan error, 1)
	go func() {
		_, err := a.authenticate(holdCtx, http.Header{"Authorization": {"Bearer " + coldHold}})
		holdErr <- err
	}()
	select {
	case <-coldEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("cold hold did not enter DB lookup")
	}

	// 1. All 10 distinct warm keys hit concurrently while missSem=1 is held by coldHold:
	//    MUST all succeed with 0 errAuthBusy and 0 additional PG calls.
	barrier := make(chan struct{})
	warmErrs := make([]error, len(warmTokens))
	var wg sync.WaitGroup
	for i, tok := range warmTokens {
		wg.Add(1)
		go func(idx int, token string) {
			defer wg.Done()
			<-barrier
			_, warmErrs[idx] = a.authenticate(ctx, http.Header{"Authorization": {"Bearer " + token}})
		}(i, tok)
	}
	close(barrier)
	wg.Wait()
	for i, err := range warmErrs {
		if err != nil {
			t.Fatalf("warm key #%d failed while missSem occupied: %v", i, err)
		}
	}
	if pgCalls.Load() != 1 {
		t.Fatalf("expected 0 PG lookups for warm keys (total 1 for coldHold), got %d", pgCalls.Load())
	}

	// 2. An extra cold key MUST still be boundedly rejected with errAuthBusy.
	if _, err := a.authenticate(ctx, http.Header{"Authorization": {"Bearer " + coldExtra}}); !errors.Is(err, errAuthBusy) {
		t.Fatalf("expected extra cold key to hit errAuthBusy, got %v", err)
	}

	// 3. Waiter cancellation releases waiter without wedging missSem once DB lookup ends.
	cancelHold()
	if !errors.Is(<-holdErr, context.Canceled) {
		t.Fatal("expected cold waiter context.Canceled")
	}
	close(releaseCold)
	// Wait briefly for detached singleflight goroutine to release missSem, then coldExtra succeeds.
	deadline := time.Now().Add(2 * time.Second)
	for {
		_, err := a.authenticate(ctx, http.Header{"Authorization": {"Bearer " + coldExtra}})
		if err == nil {
			break
		}
		if !errors.Is(err, errAuthBusy) || time.Now().After(deadline) {
			t.Fatalf("missSem did not release after cold lookup exited: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

type delayedSet struct {
	key     string
	entered chan struct{}
	release chan struct{}
}

func (h delayedSet) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h delayedSet) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}
func (h delayedSet) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, c redis.Cmder) error {
		if c.Name() == "set" && c.Args()[1] == h.key {
			close(h.entered)
			select {
			case <-h.release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return next(ctx, c)
	}
}

func TestAuthSlowCacheFillDoesNotReserveLookupSlot(t *testing.T) {
	ctx := testContext(t)
	_, cache := dependencies(t, ctx)
	token := randomID(t)
	h := delayedSet{authPrefix + config.KeyHash(token), make(chan struct{}), make(chan struct{})}
	cache.AddHook(h)

	a := newAuthenticator(cache, func(context.Context, string) (store.Key, error) {
		return store.Key{ID: 1, RPMLimit: 10, MaxAttempts: 1, OnQuotaExceeded: "reject"}, nil
	}, 32, 1)
	run := func(tok string) error {
		_, err := a.authenticate(ctx, http.Header{"Authorization": {"Bearer " + tok}})
		return err
	}
	done := make(chan error, 1)
	go func() { done <- run(token) }()
	select {
	case <-h.entered:
	case err := <-done:
		t.Fatalf("first lookup returned early: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("no fill")
	}
	err := run(randomID(t))
	close(h.release)
	if first := <-done; first != nil {
		t.Fatal(first)
	}
	if err != nil {
		t.Fatalf("second cold key blocked by SET: %v", err)
	}
}
