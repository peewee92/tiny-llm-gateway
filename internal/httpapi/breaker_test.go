package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"tiny-llm-gateway/internal/config"
	"tiny-llm-gateway/internal/store"
	"tiny-llm-gateway/internal/upstream"
)

func setupBreakerFixture(t *testing.T, enabled bool, threshold int, cooldown time.Duration, primaryHandler, fallbackHandler http.HandlerFunc) (
	ctx context.Context, s *store.Store, handler http.Handler, keySingle, keyDual string, idSingle, idDual int64, advance func(time.Duration), pBreaker, fBreaker *upstream.Breaker,
) {
	t.Helper()
	ctx = testContext(t)
	var cacheErr error
	s, cache := dependencies(t, ctx)
	_ = cacheErr
	keySingle, keyDual = randomID(t), randomID(t)
	prefix := "test:brk:" + randomID(t)
	seeds := testSeeds(t)
	seeds.EvalV1 = config.KeyHash(keySingle)
	seeds.EvalV2 = config.KeyHash(keyDual)
	must(t, s.Init(ctx, seeds))
	// EvalV1 single-attempt (max_attempts=1), EvalV2 dual-attempt (max_attempts=2).
	execSQL(t, ctx, s.DB, `UPDATE api_keys SET max_attempts=1, rpm_limit=1000, daily_quota_limit=10, credit_balance=100, on_quota_exceeded='reject' WHERE name='joblens-eval-v1'`)
	execSQL(t, ctx, s.DB, `UPDATE api_keys SET max_attempts=2, rpm_limit=1000, daily_quota_limit=10, credit_balance=100, on_quota_exceeded='reject' WHERE name='joblens-eval-v2'`)
	k1, err := s.LookupKey(ctx, seeds.EvalV1)
	must(t, err)
	k2, err := s.LookupKey(ctx, seeds.EvalV2)
	must(t, err)
	idSingle, idDual = k1.ID, k2.ID

	pSrv := httptest.NewServer(primaryHandler)
	t.Cleanup(pSrv.Close)
	pClient, err := upstream.NewLocal(pSrv.URL+"/v1", 2*time.Second)
	must(t, err)
	t.Cleanup(pClient.CloseIdleConnections)

	var fClient *upstream.Client
	if fallbackHandler != nil {
		fSrv := httptest.NewServer(fallbackHandler)
		t.Cleanup(fSrv.Close)
		fClient, err = upstream.NewLocal(fSrv.URL+"/v1", 2*time.Second)
		must(t, err)
		t.Cleanup(fClient.CloseIdleConnections)
	}

	var mu sync.Mutex
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance = func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}

	limits := config.DefaultLimits()
	limits.GlobalChatRPM = 1000
	limits.GlobalReadRPM = 1000
	limits.KeyReadRPM = 1000
	limits.GlobalSummaryRPM = 1000
	limits.KeySummaryRPM = 1000
	limits.ChatGlobalMax = 16
	limits.ChatKeyMax = 16
	limits.CircuitBreakerEnabled = enabled
	limits.CircuitBreakerThreshold = threshold
	limits.CircuitBreakerCooldownMS = int(cooldown.Milliseconds())

	pBreaker = upstream.NewBreaker(upstream.BreakerConfig{Enabled: enabled, FailureThreshold: threshold, Cooldown: cooldown, Now: clock})
	fBreaker = upstream.NewBreaker(upstream.BreakerConfig{Enabled: enabled, FailureThreshold: threshold, Cooldown: cooldown, Now: clock})
	handler = newChatWithBreakers(s, cache, true, false, pClient, fClient, limits, prefix, pBreaker, fBreaker)

	t.Cleanup(func() {
		cache.Del(context.Background(), authPrefix+seeds.EvalV1, authPrefix+seeds.EvalV2)
		if keys, err := cache.Keys(context.Background(), prefix+"*").Result(); err == nil && len(keys) > 0 {
			cache.Del(context.Background(), keys...)
		}
	})
	return ctx, s, handler, keySingle, keyDual, idSingle, idDual, advance, pBreaker, fBreaker
}

func postChat(h http.Handler, token, body string, extra map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	for k, v := range extra {
		req.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w
}

const okBody = `{"choices":[{"message":{"role":"assistant","content":"ok"}}],"usage":{"prompt_tokens":100,"completion_tokens":100}}`

func TestCircuitBreakerDisabledByDefault(t *testing.T) {
	if config.DefaultLimits().CircuitBreakerEnabled {
		t.Fatal("circuit breaker must default to disabled")
	}
	var pHits atomic.Int32
	_, _, h, keySingle, _, _, _, _, pB, _ := setupBreakerFixture(t, false, 1, 15*time.Second, func(w http.ResponseWriter, _ *http.Request) {
		pHits.Add(1)
		w.WriteHeader(503)
	}, nil)
	for i := 0; i < 4; i++ {
		w := postChat(h, keySingle, sample, nil)
		if w.Code != 502 {
			t.Fatalf("call %d expected 502, got %d body=%s", i+1, w.Code, w.Body.String())
		}
	}
	if pHits.Load() != 4 || pB.Snapshot().State != upstream.StateClosed {
		t.Fatalf("disabled breaker blocked or tripped: hits=%d state=%v", pHits.Load(), pB.Snapshot())
	}
}

func TestCircuitBreakerSingleAttemptAndDirectFallback(t *testing.T) {
	var pMode atomic.Int32 // 0=503, 1=200
	var fMode atomic.Int32 // 0=200, 1=503
	var pHits, fHits atomic.Int32

	ctx, s, h, keySingle, keyDual, idSingle, idDual, advance, pB, fB := setupBreakerFixture(
		t, true, 2, 15*time.Second,
		func(w http.ResponseWriter, _ *http.Request) {
			pHits.Add(1)
			if pMode.Load() == 0 {
				w.WriteHeader(503)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, okBody)
		},
		func(w http.ResponseWriter, _ *http.Request) {
			fHits.Add(1)
			if fMode.Load() == 1 {
				w.WriteHeader(503)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, okBody)
		},
	)

	// 1. First dual-attempt call hits normal failover (primary 503 -> fallback 200): attempts=2, 2 day quota units.
	w1 := postChat(h, keyDual, sample, nil)
	if w1.Code != 200 || w1.Header().Get("X-Gateway-Attempts") != "2" || w1.Header().Get("X-Gateway-Upstream") != "mock-fallback" {
		t.Fatalf("normal failover mismatch: code=%d attempts=%s up=%s body=%s",
			w1.Code, w1.Header().Get("X-Gateway-Attempts"), w1.Header().Get("X-Gateway-Upstream"), w1.Body.String())
	}
	if pB.Snapshot().Consecutive != 1 || pB.Snapshot().State != upstream.StateClosed {
		t.Fatalf("expected 1 failure after first 503: %+v", pB.Snapshot())
	}

	// 2. Single-attempt call triggers 2nd primary 503 -> opens primary breaker!
	w2 := postChat(h, keySingle, sample, nil)
	if w2.Code != 502 || pB.Snapshot().State != upstream.StateOpen {
		t.Fatalf("expected 502 opening breaker: code=%d state=%+v", w2.Code, pB.Snapshot())
	}
	rowsBefore := scalar(t, ctx, s.DB, "SELECT count(*) FROM request_logs WHERE api_key_id=$1", idSingle)
	holdsBefore := scalar(t, ctx, s.DB, "SELECT count(*) FROM credit_ledger WHERE api_key_id=$1 AND entry_type='hold'", idSingle)
	pHitsBefore := pHits.Load()

	// 3. Single-attempt call while primary is open -> 503 circuit_open, 0 rows, 0 holds, 0 day quota, 0 dispatch!
	w3 := postChat(h, keySingle, sample, nil)
	if w3.Code != 503 || !strings.Contains(w3.Body.String(), `"reason":"circuit_open"`) ||
		w3.Header().Get("X-Gateway-Attempts") != "0" || w3.Header().Get("X-Gateway-Upstream") != "none" ||
		w3.Header().Get("Retry-After") == "" {
		t.Fatalf("expected 503 circuit_open: code=%d hdr=%v body=%s", w3.Code, w3.Header(), w3.Body.String())
	}
	if scalar(t, ctx, s.DB, "SELECT count(*) FROM request_logs WHERE api_key_id=$1", idSingle) != rowsBefore ||
		scalar(t, ctx, s.DB, "SELECT count(*) FROM credit_ledger WHERE api_key_id=$1 AND entry_type='hold'", idSingle) != holdsBefore ||
		pHits.Load() != pHitsBefore {
		t.Fatal("circuit_open reject touched DB, holds, or upstream")
	}

	// 4. Dual-attempt call while primary is open & fallback is healthy -> direct fallback (attempts=1, 1 day quota)!
	fHitsBefore := fHits.Load()
	w4 := postChat(h, keyDual, sample, nil)
	if w4.Code != 200 || w4.Header().Get("X-Gateway-Attempts") != "1" || w4.Header().Get("X-Gateway-Upstream") != "mock-fallback" {
		t.Fatalf("expected direct fallback: code=%d attempts=%s up=%s body=%s",
			w4.Code, w4.Header().Get("X-Gateway-Attempts"), w4.Header().Get("X-Gateway-Upstream"), w4.Body.String())
	}
	if pHits.Load() != pHitsBefore || fHits.Load() != fHitsBefore+1 {
		t.Fatalf("direct fallback hit wrong upstream: p=%d->%d f=%d->%d", pHitsBefore, pHits.Load(), fHitsBefore, fHits.Load())
	}

	// Summary separates failover_count (1) and direct_fallback_count (1).
	var sum store.UsageSummary
	if err := json.Unmarshal([]byte(get(t, h, "/v1/usage/summary", keyDual, 200)), &sum); err != nil {
		t.Fatal(err)
	}
	if sum.FailoverCount != 1 || sum.DirectFallbackCount != 1 {
		t.Fatalf("summary failover/direct mismatch: %+v", sum)
	}
	dayUsed, err := s.DayUsage(ctx, idDual, time.Now().UTC().Truncate(24*time.Hour), true)
	must(t, err)
	if dayUsed != 3 {
		t.Fatalf("expected 3 daily quota units (2 normal failover + 1 direct fallback), got %d", dayUsed)
	}

	// 5. Fallback fails twice during direct fallback -> trips fallback breaker; zero secondary switch; full refund.
	fMode.Store(1)
	w5 := postChat(h, keyDual, sample, nil)
	if w5.Code != 502 || w5.Header().Get("X-Gateway-Attempts") != "1" {
		t.Fatalf("direct fallback failure must not retry: code=%d attempts=%s", w5.Code, w5.Header().Get("X-Gateway-Attempts"))
	}
	w6 := postChat(h, keyDual, sample, nil)
	if w6.Code != 502 || fB.Snapshot().State != upstream.StateOpen {
		t.Fatalf("expected fallback breaker to open: code=%d state=%+v", w6.Code, fB.Snapshot())
	}
	// Dual-attempt key balance: 100 - 1 (w1) - 1 (w4) - 0 (w5 refunded) - 0 (w6 refunded) = 98.
	if bal := scalar(t, ctx, s.DB, "SELECT credit_balance FROM api_keys WHERE id=$1", idDual); bal != 98 {
		t.Fatalf("expected balance 98 after refunds, got %d", bal)
	}

	// 6. Both primary and fallback open -> dual-attempt also gets 503 circuit_open (zero dispatch).
	rowsDual := scalar(t, ctx, s.DB, "SELECT count(*) FROM request_logs WHERE api_key_id=$1", idDual)
	w7 := postChat(h, keyDual, sample, nil)
	if w7.Code != 503 || !strings.Contains(w7.Body.String(), `"reason":"circuit_open"`) ||
		scalar(t, ctx, s.DB, "SELECT count(*) FROM request_logs WHERE api_key_id=$1", idDual) != rowsDual {
		t.Fatalf("expected both-open 503 circuit_open without DB write: code=%d body=%s", w7.Code, w7.Body.String())
	}

	// 7. Half-open probe release on 402 insufficient_credits, then real funded recovery closes primary breaker.
	advance(15 * time.Second)
	pMode.Store(1)
	execSQL(t, ctx, s.DB, "UPDATE api_keys SET credit_balance=0 WHERE id=$1", idSingle)
	w8 := postChat(h, keySingle, sample, nil)
	if w8.Code != 402 {
		t.Fatalf("expected 402 insufficient_credits, got %d body=%s", w8.Code, w8.Body.String())
	}
	mSnap := h.(ObservedHandler).Metrics.Snapshot(s.DB)
	if mSnap.CircuitProbeReleased < 1 || pB.Snapshot().ProbeInFlight {
		t.Fatalf("expected probe released on 402: released=%d state=%+v", mSnap.CircuitProbeReleased, pB.Snapshot())
	}
	execSQL(t, ctx, s.DB, "UPDATE api_keys SET credit_balance=100 WHERE id=$1", idSingle)
	w9 := postChat(h, keySingle, sample, nil)
	if w9.Code != 200 || pB.Snapshot().State != upstream.StateClosed {
		t.Fatalf("expected recovery to StateClosed: code=%d state=%+v body=%s", w9.Code, pB.Snapshot(), w9.Body.String())
	}
}

func TestCircuitBreakerIgnoresMock429AndMidStreamDisconnect(t *testing.T) {
	var mode atomic.Int32 // 0=429, 1=mid-stream disconnect
	_, _, h, keySingle, keyDual, _, _, _, pB, _ := setupBreakerFixture(
		t, true, 2, 15*time.Second,
		func(w http.ResponseWriter, r *http.Request) {
			if mode.Load() == 0 {
				w.WriteHeader(429)
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(200)
			_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n")
			w.(http.Flusher).Flush()
		},
		func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(503)
		},
	)

	// 1. Mock injection primary_503 (on dual key since single rejects scenario) never trips breaker.
	for i := 0; i < 4; i++ {
		w := postChat(h, keyDual, sample, map[string]string{"X-Mock-Scenario": "primary_503"})
		if w.Code != 502 {
			t.Fatalf("mock scenario call %d code=%d", i+1, w.Code)
		}
	}
	if pB.Snapshot().State != upstream.StateClosed || pB.Snapshot().Consecutive != 0 {
		t.Fatalf("mock injection touched breaker: %+v", pB.Snapshot())
	}

	// 2. Real upstream 429 is observed, never trips breaker.
	for i := 0; i < 4; i++ {
		w := postChat(h, keySingle, sample, nil)
		if w.Code != 502 {
			t.Fatalf("429 call %d code=%d", i+1, w.Code)
		}
	}
	if snap := pB.Snapshot(); snap.State != upstream.StateClosed || snap.Observed429 != 4 || snap.Trips != 0 {
		t.Fatalf("429 tripped breaker or missed count: %+v", snap)
	}

	// 3. Mid-stream disconnect after first SSE chunk never trips breaker.
	mode.Store(1)
	streamBody := `{"model":"mock-primary","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	for i := 0; i < 4; i++ {
		w := postChat(h, keySingle, streamBody, nil)
		if !strings.Contains(w.Body.String(), "data: ") {
			t.Fatalf("expected streamed chunk before EOF, got %s", w.Body.String())
		}
	}
	if snap := pB.Snapshot(); snap.State != upstream.StateClosed || snap.Trips != 0 || snap.Consecutive != 0 {
		t.Fatalf("mid-stream disconnect tripped breaker: %+v", snap)
	}
}
