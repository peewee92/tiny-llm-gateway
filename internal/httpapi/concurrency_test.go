package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"tiny-llm-gateway/internal/config"
	"tiny-llm-gateway/internal/moderation"
	"tiny-llm-gateway/internal/ratelimit"
	"tiny-llm-gateway/internal/store"
)

func TestDualLevelConcurrency50Barrier(t *testing.T) {
	ctx := testContext(t)
	s, cache := dependencies(t, ctx)
	tok1, tok2 := randomID(t), randomID(t)
	prefix := "test:c50:" + randomID(t)
	seeds := testSeeds(t)
	seeds.EvalV1 = config.KeyHash(tok1)
	seeds.EvalV2 = config.KeyHash(tok2)
	must(t, s.Init(ctx, seeds))
	execSQL(t, ctx, s.DB, `UPDATE api_keys SET rpm_limit=1000, daily_quota_limit=1000, credit_balance=10000 WHERE name IN ('joblens-eval-v1','joblens-eval-v2')`)
	k1, err := s.LookupKey(ctx, seeds.EvalV1)
	must(t, err)
	k2, err := s.LookupKey(ctx, seeds.EvalV2)
	must(t, err)
	t.Cleanup(func() {
		cache.Del(context.Background(), authPrefix+seeds.EvalV1, authPrefix+seeds.EvalV2)
		if keys, err := cache.Keys(context.Background(), prefix+"*").Result(); err == nil && len(keys) > 0 {
			cache.Del(context.Background(), keys...)
		}
	})

	runCase := func(t *testing.T, queueCap int, waitMS int, allowed map[int64]bool) (codes map[int]int, reasons map[string]int, peakGlobal, peakK1, peakK2 int32, snap ratelimit.LimiterSnapshot, mSnap MetricsSnapshot, rows int64, holds int64, calls int32) {
		t.Helper()
		execSQL(t, ctx, s.DB, "DELETE FROM credit_ledger; DELETE FROM request_logs;")
		execSQL(t, ctx, s.DB, "UPDATE api_keys SET credit_balance=10000 WHERE id IN ($1,$2)", k1.ID, k2.ID)
		limits := config.DefaultLimits()
		limits.GlobalChatRPM = 1000
		limits.ChatGlobalMax = 8
		limits.ChatKeyMax = 5
		limits.ChatDemoKeyMax = 1
		limits.ChatQueueCapacity = queueCap
		limits.ChatQueueMaxWaitMS = waitMS
		limits.ChatQueueAllowedKeys = allowed
		m := &Metrics{}
		lim := newLimiter(limits, m)
		var actG, act1, act2, pG, p1, p2, callCnt atomic.Int32
		release := make(chan struct{})
		updatePeak := func(p *atomic.Int32, v int32) {
			for {
				cur := p.Load()
				if v <= cur || p.CompareAndSwap(cur, v) {
					return
				}
			}
		}
		p := &pipeline{
			store:   s,
			guard:   &ratelimit.Guard{Prefix: prefix + ":" + randomID(t), Redis: cache, Store: s},
			filter:  moderation.New(""),
			mock:    true,
			metrics: m,
			limits:  limits,
			limiter: lim,
			send: func(rctx context.Context, d dispatch) store.Outcome {
				callCnt.Add(1)
				updatePeak(&pG, actG.Add(1))
				if d.Scenario == "k1" {
					updatePeak(&p1, act1.Add(1))
				}
				select {
				case <-rctx.Done():
				case <-release:
				}
				actG.Add(-1)
				if d.Scenario == "k1" {
					act1.Add(-1)
				}
				return success()
			},
		}
		// Override send to track by key using closures per handler? Track via model name cleanly.
		p.send = func(rctx context.Context, d dispatch) store.Outcome {
			callCnt.Add(1)
			updatePeak(&pG, actG.Add(1))
			isK1 := strings.Contains(string(d.Body), `"model":"k1"`)
			if isK1 {
				updatePeak(&p1, act1.Add(1))
			} else {
				updatePeak(&p2, act2.Add(1))
			}
			select {
			case <-rctx.Done():
			case <-release:
			}
			actG.Add(-1)
			if isK1 {
				act1.Add(-1)
			} else {
				act2.Add(-1)
			}
			return success()
		}
		handler := newHandler(s, cache, m, limits, p.guard.Prefix, p.serve)

		codes = map[int]int{}
		reasons = map[string]int{}
		var mu sync.Mutex
		barrier := make(chan struct{})
		var wg sync.WaitGroup
		for i := 0; i < 50; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				tok, model := tok1, "k1"
				if i%2 == 1 {
					tok, model = tok2, "k2"
				}
				req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
					strings.NewReader(`{"model":"`+model+`","messages":[{"role":"user","content":"hi"}]}`)).WithContext(ctx)
				req.Header.Set("Authorization", "Bearer "+tok)
				w := httptest.NewRecorder()
				<-barrier
				handler.ServeHTTP(w, req)
				mu.Lock()
				codes[w.Code]++
				for _, cand := range []string{"concurrency", "queue_full", "queue_timeout"} {
					if strings.Contains(w.Body.String(), `"reason":"`+cand+`"`) {
						reasons[cand]++
					}
				}
				mu.Unlock()
			}(i)
		}
		close(barrier)
		time.Sleep(120 * time.Millisecond)
		close(release)
		wg.Wait()
		snap = lim.Snapshot()
		mSnap = m.Snapshot(nil)
		rows = scalar(t, ctx, s.DB, "SELECT count(*) FROM request_logs")
		holds = scalar(t, ctx, s.DB, "SELECT count(*) FROM credit_ledger WHERE entry_type='hold'")
		return codes, reasons, pG.Load(), p1.Load(), p2.Load(), snap, mSnap, rows, holds, callCnt.Load()
	}

	t.Run("queue_off_50_concurrent", func(t *testing.T) {
		codes, reasons, pG, p1, p2, snap, _, rows, holds, calls := runCase(t, 0, 800, nil)
		if pG > 8 || p1 > 5 || p2 > 5 {
			t.Fatalf("exceeded caps: global=%d k1=%d k2=%d", pG, p1, p2)
		}
		if snap.GlobalActive != 0 || snap.QueueWaiting != 0 || snap.TrackedKeys != 0 {
			t.Fatalf("leaked limiter state: %+v", snap)
		}
		if reasons["concurrency"] == 0 || codes[200] != int(calls) || rows != int64(codes[200]) || holds != int64(codes[200]) {
			t.Fatalf("rejected requests wrote DB/holds/calls: codes=%v reasons=%v rows=%d holds=%d calls=%d", codes, reasons, rows, holds, calls)
		}
	})

	t.Run("queue_on_cap8_timeout_and_full", func(t *testing.T) {
		codes, reasons, pG, p1, p2, snap, mSnap, rows, holds, calls := runCase(t, 8, 50, map[int64]bool{k1.ID: true, k2.ID: true})
		if pG > 8 || p1 > 5 || p2 > 5 {
			t.Fatalf("exceeded caps with queue: global=%d k1=%d k2=%d", pG, p1, p2)
		}
		if snap.GlobalActive != 0 || snap.QueueWaiting != 0 || snap.TrackedKeys != 0 || mSnap.ChatQueueWaiting != 0 {
			t.Fatalf("leaked limiter/queue state: %+v waiting=%d", snap, mSnap.ChatQueueWaiting)
		}
		if reasons["queue_full"] == 0 || (reasons["queue_timeout"] == 0 && codes[200] <= 8) {
			t.Fatalf("expected queue_full and queue_timeout: codes=%v reasons=%v", codes, reasons)
		}
		if rows != int64(codes[200]) || holds != int64(codes[200]) || calls != int32(codes[200]) {
			t.Fatalf("rejected queued requests touched DB/dispatched: codes=%v rows=%d holds=%d calls=%d", codes, rows, holds, calls)
		}
	})

	t.Run("queue_on_never_queues_streams_or_temp_keys", func(t *testing.T) {
		lim := ratelimit.NewLimiter(ratelimit.ConcurrencyConfig{
			GlobalMax: 1, DemoKeyMax: 1, KeyMax: 1, QueueCapacity: 4, QueueMaxWait: 200 * time.Millisecond,
			QueueAllowedKeys: map[int64]bool{k1.ID: true},
		})
		rel, _, _, r := lim.Acquire(ctx, k1.ID, false, false)
		if r != "" {
			t.Fatal("failed to hold sole slot")
		}
		defer rel()
		// Stream for allowed key -> immediate concurrency reject.
		if _, waited, _, reason := lim.Acquire(ctx, k1.ID, false, true); waited || reason != "concurrency" {
			t.Fatalf("stream must never queue: waited=%v reason=%s", waited, reason)
		}
		// Temporary session for allowed ID -> immediate concurrency reject.
		if _, waited, _, reason := lim.Acquire(ctx, k1.ID, true, false); waited || reason != "concurrency" {
			t.Fatalf("temp key must never queue: waited=%v reason=%s", waited, reason)
		}
		// Non-allowed long-lived key -> immediate concurrency reject.
		if _, waited, _, reason := lim.Acquire(ctx, k2.ID, false, false); waited || reason != "concurrency" {
			t.Fatalf("unlisted key must never queue: waited=%v reason=%s", waited, reason)
		}
	})

	t.Run("waiter_cancel_and_handoff_race_release_cleanly", func(t *testing.T) {
		lim := ratelimit.NewLimiter(ratelimit.ConcurrencyConfig{
			GlobalMax: 1, DemoKeyMax: 1, KeyMax: 1, QueueCapacity: 4, QueueMaxWait: time.Second,
			QueueAllowedKeys: map[int64]bool{k1.ID: true},
		})
		rel, _, _, r := lim.Acquire(ctx, k1.ID, false, false)
		if r != "" {
			t.Fatal(r)
		}
		wctx, wcancel := context.WithCancel(ctx)
		done := make(chan string, 1)
		go func() {
			rr, _, _, reason := lim.Acquire(wctx, k1.ID, false, false)
			if rr != nil {
				rr()
			}
			done <- reason
		}()
		time.Sleep(25 * time.Millisecond)
		wcancel()
		rel() // race cancel and handoff
		<-done
		snap := lim.Snapshot()
		if snap.GlobalActive != 0 || snap.QueueWaiting != 0 || snap.TrackedKeys != 0 {
			t.Fatalf("slot leaked on cancel/handoff race: %+v", snap)
		}
	})
}

func TestTransientCompleteRetryOnce(t *testing.T) {
	f := fixture(t, 100, 10, 100, true)
	execSQL(t, f.ctx, f.p.store.DB, `CREATE SEQUENCE tmp_fail_seq START 1;`)
	execSQL(t, f.ctx, f.p.store.DB, `CREATE OR REPLACE FUNCTION fail_complete_once() RETURNS trigger AS $$
		BEGIN
			IF nextval('tmp_fail_seq') = 1 THEN
				RAISE EXCEPTION 'transient serialization' USING ERRCODE = '40001';
			END IF;
			RETURN NEW;
		END $$ LANGUAGE plpgsql;`)
	execSQL(t, f.ctx, f.p.store.DB, `CREATE TRIGGER trg_fail_once BEFORE UPDATE OF status_code ON request_logs
		FOR EACH ROW WHEN (NEW.status_code IS NOT NULL) EXECUTE FUNCTION fail_complete_once();`)
	f.expect(t, sample, "retry-once-1", 200, "choices")
	f.check(t, 1, 98, 2)
	if f.p.metrics.Snapshot(nil).CompleteRetryTotal != 1 {
		t.Fatalf("expected complete_retry_total=1, got %d", f.p.metrics.Snapshot(nil).CompleteRetryTotal)
	}
}
