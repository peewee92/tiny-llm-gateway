package httpapi

import (
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"tiny-llm-gateway/internal/store"
)

func TestParallelQuota(t *testing.T) {
	for _, tc := range []struct {
		name     string
		rpm, day int
		admitted int32
	}{
		{"rpm", 5, 30, 5}, {"daily_quota", 40, 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := fixture(t, tc.rpm, tc.day, 100, false)
			// A fixed logical time gives every caller the same window.
			now := time.Now()
			if now.Second() >= 58 {
				time.Sleep(time.Until(now.Truncate(time.Minute).Add(time.Minute)))
				now = time.Now()
			}
			var ok, denied atomic.Int32
			parallel(30, func(i int) {
				ticket, err := f.p.guard.Reserve(f.ctx, f.key, fmt.Sprint(i), 1, false, now)
				if err != nil {
					t.Error(err)
					return
				}
				switch {
				case tc.name == "rpm" && ticket.RPMFull:
					if ticket.RetryAfter <= 0 || ticket.RetryAfter > 60 {
						t.Error(ticket.RetryAfter)
					}
					denied.Add(1)
				case tc.name == "daily_quota" && ticket.DayFull:
					denied.Add(1)
				case !ticket.DayFull && !ticket.RPMFull:
					ok.Add(1)
				default:
					t.Error("unexpected limit", ticket)
				}
			})
			t.Logf("admitted=%d denied=%d", ok.Load(), denied.Load())
			if ok.Load() != tc.admitted || denied.Load() != 30-tc.admitted {
				t.Fail()
			}
		})
	}
}

func TestDispatchBudget(t *testing.T) {
	f := fixture(t, 40, 1, 100, false)
	key := f.key.ID
	day := time.Now().UTC().Truncate(24 * time.Hour)
	r := store.Request{KeyID: key, ID: "attempt", Model: "test"}
	_, err := f.p.store.Claim(f.ctx, r)
	must(t, err)
	must(t, f.p.store.MarkDispatch(f.ctx, key, r.ID, 1, day.Add(-time.Second), false, false))
	if err := f.p.store.MarkDispatch(f.ctx, key, r.ID, 2, day.Add(-time.Millisecond), false, false); !errors.Is(err, store.ErrDispatchDenied) {
		t.Fatal(err)
	}
	execSQL(t, f.ctx, f.p.store.DB, "UPDATE api_keys SET max_attempts=1 WHERE id=$1", key)
	if err := f.p.store.MarkDispatch(f.ctx, key, r.ID, 2, day, false, false); !errors.Is(err, store.ErrDispatchDenied) {
		t.Fatal(err)
	}
	execSQL(t, f.ctx, f.p.store.DB, "UPDATE api_keys SET max_attempts=2 WHERE id=$1", key)
	must(t, f.p.store.MarkDispatch(f.ctx, key, r.ID, 2, day, false, false))
	for _, d := range []time.Time{day.Add(-24 * time.Hour), day} {
		n, err := f.p.store.DayUsage(f.ctx, key, d, false)
		if err != nil || n != 1 {
			t.Fatal(n, err)
		}
	}
	now := time.Now()
	ticket, err := f.p.guard.Reserve(f.ctx, f.key, "no-budget", 1, false, now)
	must(t, err)
	if !ticket.DayFull {
		t.Fatal("Redis cold start ignored durable usage")
	}
	ticket, err = f.p.guard.Reserve(f.ctx, f.key, "provisional", 1, true, now)
	must(t, err)
	if ticket.DayFull || ticket.RPMFull {
		t.Fatal("wrong bucket")
	}
	if err := ticket.Confirm(f.ctx, day.Add(24*time.Hour)); !errors.Is(err, store.ErrDispatchDenied) {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		must(t, ticket.Release(f.ctx))
	}
	original, err := f.p.guard.Reserve(f.ctx, f.key, "replacement", 1, true, now)
	must(t, err)
	if original.DayFull {
		t.Fatal("releasing original-window reservation was ineffective")
	}
}
