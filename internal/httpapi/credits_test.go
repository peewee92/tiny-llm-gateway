package httpapi

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"tiny-llm-gateway/internal/config"
	"tiny-llm-gateway/internal/store"
)

func parallel(n int, work func(int)) {
	var wg sync.WaitGroup
	start := make(chan struct{})
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func(i int) { defer wg.Done(); <-start; work(i) }(i)
	}
	close(start)
	wg.Wait()
}

func TestCredits(t *testing.T) {
	ctx := testContext(t)
	s, _ := dependencies(t, ctx)
	keys := testSeeds(t)
	must(t, s.Init(ctx, keys))
	key, err := s.LookupKey(ctx, keys.Demo)
	must(t, err)
	id := key.ID
	set := func(n int) { execSQL(t, ctx, s.DB, "UPDATE api_keys SET credit_balance=$1 WHERE id=$2", n, id) }
	balance := func() int64 { b, err := s.Balance(ctx, id); must(t, err); return b }
	hold := func(r string) { _, err := s.HoldCredits(ctx, id, r, 5); must(t, err) }

	t.Run("twenty_atomic_holds", func(t *testing.T) {
		set(10)
		var ok, denied atomic.Int32
		parallel(20, func(i int) {
			_, err := s.HoldCredits(ctx, id, fmt.Sprintf("hold%d", i), 1)
			switch {
			case err == nil:
				ok.Add(1)
			case errors.Is(err, store.ErrInsufficientCredits):
				denied.Add(1)
			default:
				t.Error(err)
			}
		})
		count := scalar(t, ctx, s.DB, "SELECT count(*) FROM credit_ledger WHERE api_key_id=$1", id)
		b := balance()
		t.Logf("success=%d insufficient=%d balance=%d ledger=%d", ok.Load(), denied.Load(), b, count)
		if ok.Load() != 10 || denied.Load() != 10 || b != 0 || count != 10 {
			t.Fail()
		}
	})
	t.Run("cost_cap_and_replay", func(t *testing.T) {
		for i, tc := range []struct {
			start              int
			cost, want, unpaid int64
		}{
			{10, 1, 9, 0}, {10, 2, 8, 0}, {10, 5, 5, 0}, {10, 7, 3, 0}, {6, 7, 0, 1},
		} {
			set(tc.start)
			r := fmt.Sprintf("cost%d", i)
			hold(r)
			for j := 0; j < 2; j++ {
				e, err := s.SettleCredits(ctx, id, r, 999, tc.cost)
				must(t, err)
				if balance() != tc.want || e.Uncollected != tc.unpaid || e.Balance != tc.want {
					t.Fatal(tc, e)
				}
			}
		}
		set(4)
		if _, err := s.HoldCredits(ctx, id, "too-poor", 5); !errors.Is(err, store.ErrInsufficientCredits) {
			t.Fatal(err)
		}
		if _, err := s.HoldCredits(ctx, id, "negative", -1); err == nil || balance() != 4 {
			t.Fatal("invalid hold")
		}
	})
	t.Run("duplicate_refund_and_exclusive_terminal", func(t *testing.T) {
		set(10)
		hold("race")
		parallel(30, func(i int) {
			var err error
			if i%2 == 0 {
				_, err = s.SettleCredits(ctx, id, "race", 5, 2)
			} else {
				_, err = s.RefundCredits(ctx, id, "race", 500)
			}
			if err != nil && !errors.Is(err, store.ErrTerminalConflict) {
				t.Error(err)
			}
		})
		if scalar(t, ctx, s.DB, "SELECT count(*) FROM credit_ledger WHERE request_id='race'") != 2 ||
			(balance() != 8 && balance() != 10) {
			t.Fatal("bad terminal race")
		}
		set(10)
		hold("refund")
		parallel(20, func(i int) {
			if _, err := s.RefundCredits(ctx, id, "refund", 500); err != nil {
				t.Error(err)
			}
		})
		if balance() != 10 {
			t.Fatal("duplicate refund")
		}
	})
	t.Run("concurrent_top_up", func(t *testing.T) {
		set(11)
		hold("over0")
		hold("over1")
		parallel(2, func(i int) {
			if _, err := s.SettleCredits(ctx, id, fmt.Sprintf("over%d", i), 5, 7); err != nil {
				t.Error(err)
			}
		})
		if balance() != 0 || scalar(t, ctx, s.DB, "SELECT sum(uncollected) FROM credit_ledger WHERE request_id LIKE 'over%'") != 3 {
			t.Fatal("overspent available credits")
		}
	})
	t.Run("rollback", func(t *testing.T) {
		set(10)
		hold("unique")
		if _, err := s.HoldCredits(ctx, id, "unique", 1); err == nil || balance() != 5 {
			t.Fatal("duplicate ledger insert did not rollback")
		}
	})
}

func TestAtomicFinishAndRecovery(t *testing.T) {
	ctx := testContext(t)
	s, _ := dependencies(t, ctx)
	keys := testSeeds(t)
	must(t, s.Init(ctx, keys))
	key, err := s.LookupKey(ctx, keys.Demo)
	must(t, err)
	k := key.ID
	request := func(id string) store.Request {
		r := store.Request{ID: id, KeyID: k, IdempotencyKey: id, Model: "example", Fingerprint: config.KeyHash(id)}
		_, err := s.Claim(ctx, r)
		must(t, err)
		_, err = s.HoldCredits(ctx, k, id, 5)
		must(t, err)
		return r
	}
	check := func(b int64) {
		actual, err := s.Balance(ctx, k)
		must(t, err)
		if actual != b {
			t.Fatalf("balance %d want %d", actual, b)
		}
	}
	ok := store.Outcome{Status: 200, Usage: &store.Usage{Prompt: 500, Completion: 501}, Body: []byte(`{"ok":true}`)}
	r := request("a")
	bad := ok
	bad.LatencyMS = -1
	if _, err := s.Complete(ctx, k, r.ID, bad); err == nil {
		t.Fatal("expected log constraint failure")
	}
	check(95)
	if scalar(t, ctx, s.DB, "SELECT count(*) FROM credit_ledger") != 1 {
		t.Fatal("partial settlement")
	}
	_, err = s.Complete(ctx, k, r.ID, ok)
	must(t, err)
	_, err = s.Complete(ctx, k, r.ID, ok)
	must(t, err)
	check(98)
	if _, err = s.Complete(ctx, k, r.ID, store.Outcome{Status: 499}); !errors.Is(err, store.ErrTerminalConflict) {
		t.Fatal(err)
	}
	if rep, err := s.LookupReplay(ctx, r); err != nil || len(rep.Body) == 0 {
		t.Fatal("missing replay", err)
	}
	execSQL(t, ctx, s.DB, "UPDATE request_logs SET replay_expires_at=now() WHERE request_id='a'")
	if _, err = s.LookupReplay(ctx, r); !errors.Is(err, store.ErrUnavailable) {
		t.Fatal("expired replay")
	}
	must(t, s.PurgeExpired(ctx))
	if scalar(t, ctx, s.DB, "SELECT count(*) FROM request_logs WHERE response_body IS NOT NULL") != 0 {
		t.Fatal("expired body persisted")
	}

	request("before-dispatch")
	request("maybe-sent")
	execSQL(t, ctx, s.DB, "UPDATE request_logs SET attempts=1,first_sent_at=now(),upstream_used='primary' WHERE request_id='maybe-sent'")
	check(88)
	for i := 0; i < 2; i++ {
		must(t, s.Recover(ctx))
	}
	check(98)
	if scalar(t, ctx, s.DB, "SELECT count(*) FROM request_logs WHERE status_code=503 AND usage_status='unknown' AND prompt_tokens IS NULL AND completion_tokens IS NULL") != 2 ||
		scalar(t, ctx, s.DB, "SELECT count(*) FROM credit_ledger WHERE entry_type='refund'") != 2 {
		t.Fatal("abandoned holds not reconciled")
	}
	if _, err = s.LookupReplay(ctx, r); !errors.Is(err, store.ErrUnavailable) {
		t.Fatal("reused tombstone")
	}
	t.Log("two restarts: 2 interrupted holds refunded once each, committed balance=98")
}
