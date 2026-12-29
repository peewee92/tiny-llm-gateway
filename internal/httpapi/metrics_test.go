package httpapi

import (
	"context"
	"testing"
	"time"

	"tiny-llm-gateway/internal/config"
	"tiny-llm-gateway/internal/store"
)

func TestParseMetricsIntervalAndStop(t *testing.T) {
	if d, on, err := ParseMetricsInterval(""); err != nil || !on || d != 30*time.Second {
		t.Fatalf("default: d=%v on=%v err=%v", d, on, err)
	}
	for _, off := range []string{"0", "off", "false", " OFF "} {
		if d, on, err := ParseMetricsInterval(off); err != nil || on || d != 0 {
			t.Fatalf("%q: d=%v on=%v err=%v", off, d, on, err)
		}
	}
	for _, bad := range []string{"-1s", "abc", "0s"} {
		if _, on, err := ParseMetricsInterval(bad); err == nil || on {
			t.Fatalf("expected invalid %q", bad)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	m := &Metrics{}
	done := StartMetricsSummary(ctx, nil, m, 20*time.Millisecond)
	time.Sleep(35 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("metrics collector did not exit on cancel")
	}
	disabled := StartMetricsSummary(ctx, nil, m, 0)
	select {
	case <-disabled:
	default:
		t.Fatal("disabled collector must return closed channel")
	}
}

func TestMetricsReconciliationCounters(t *testing.T) {
	f := fixture(t, 100, 10, 100, true)
	m := &Metrics{}
	f.p.metrics = m
	f.h = newHandler(f.p.store, f.p.guard.Redis, m, config.DefaultLimits(), f.p.guard.Prefix, f.p.serve)

	// 1 success (dispatched=1, settled=1)
	f.expect(t, sample, "ok-1", 200, "choices")
	// 1 replay (0 dispatch, 1 replay)
	f.expect(t, sample, "ok-1", 200, "choices")
	// 1 blocked rejection (0 dispatch, 1 skipped, 1 content_blocked)
	f.expect(t, `{"model":"test","messages":[{"role":"user","content":"forbidden_secret"}]}`, "blk-1", 400, "content_blocked")
	// 1 cancel after dispatch (dispatched=1, cancelled=1, refunded=1)
	ctx, cancel := context.WithCancel(f.ctx)
	f.p.send = func(context.Context, dispatch) store.Outcome {
		f.calls.Add(1)
		cancel()
		return success()
	}
	f.post(ctx, `{"model":"test","stream":true,"messages":[{"role":"user","content":"abc"}]}`, "")
	cancel()
	// 1 unauthorized request (0 dispatch, 1 skipped, 1 unauthorized)
	get(t, f.h, "/v1/requests", "invalid-token", 401)

	s := m.Snapshot(f.p.store.DB)
	if s.ChatInflight != 0 || s.DispatchMockPrimary != 2 || s.Replay != 1 ||
		s.RejectContentBlocked != 1 || s.RejectCancelled != 1 || s.RejectUnauthorized != 1 ||
		s.SkippedDispatch != 2 || s.SettleOK != 1 || s.RefundOK != 1 ||
		s.SettleFailed != 0 || s.RefundFailed != 0 || s.Failover != 0 {
		t.Fatalf("unexpected metrics snapshot: %+v", s)
	}
	if f.calls.Load() != 2 {
		t.Fatalf("upstream calls=%d, want 2", f.calls.Load())
	}
}

func TestMetricsLateCancelPreservesDecidedOutcome(t *testing.T) {
	m := &Metrics{}
	// 200 success followed by late disconnect must not count as cancelled or skipped.
	m.recordChatResult(result{Outcome: store.Outcome{Status: 200}, dispatched: true}, true)
	// Replay followed by late disconnect counts only once as replay.
	m.recordChatResult(result{Outcome: store.Outcome{Status: 200}, replay: true}, true)
	// 429 rpm followed by late disconnect counts only rpm.
	m.recordChatResult(result{Outcome: store.Outcome{Status: 429, Code: "rate_limited"}, reason: "rpm"}, true)
	// 400 content_blocked followed by late disconnect counts only content_blocked.
	m.recordChatResult(result{Outcome: store.Outcome{Status: 400, Code: "content_blocked"}}, true)
	// True 499 counts once as cancelled (dispatched=true -> not skipped).
	m.recordChatResult(result{Outcome: store.Outcome{Status: 499, Code: "cancelled"}, dispatched: true}, true)
	// No decided outcome falls back to ctxCancelled.
	m.recordChatResult(result{}, true)
	// Unknown future reason must stay in fixed low-cardinality buckets.
	m.recordChatResult(result{Outcome: store.Outcome{Status: 429, Code: "rate_limited"}, reason: "future_reason"}, false)

	s := m.Snapshot(nil)
	if s.Replay != 1 || s.RejectRPM != 1 || s.RejectContentBlocked != 1 ||
		s.RejectCancelled != 2 || s.RejectOther != 1 || s.SkippedDispatch != 4 {
		t.Fatalf("ACC-01 mismatch: replay=%d rpm=%d blocked=%d cancelled=%d other=%d skipped=%d",
			s.Replay, s.RejectRPM, s.RejectContentBlocked, s.RejectCancelled, s.RejectOther, s.SkippedDispatch)
	}
}

func TestMetricsCompleteFailureExpectation(t *testing.T) {
	f := fixture(t, 100, 10, 100, true)
	m := &Metrics{}
	f.p.metrics = m
	f.h = newHandler(f.p.store, f.p.guard.Redis, m, config.DefaultLimits(), f.p.guard.Prefix, f.p.serve)

	// Force Complete to fail with a valid 200 but missing usage -> refund was expected (not settle).
	execSQL(t, f.ctx, f.p.store.DB, `CREATE OR REPLACE FUNCTION fail_complete() RETURNS trigger AS $$
		BEGIN RAISE EXCEPTION 'simulated complete failure'; END $$ LANGUAGE plpgsql;`)
	execSQL(t, f.ctx, f.p.store.DB, `CREATE TRIGGER trg_fail_complete BEFORE UPDATE OF status_code ON request_logs
		FOR EACH ROW WHEN (NEW.status_code IS NOT NULL) EXECUTE FUNCTION fail_complete();`)
	f.p.send = func(context.Context, dispatch) store.Outcome {
		return store.Outcome{Status: 200, Body: []byte(`{"choices":[]}`)} // Usage == nil
	}
	f.expect(t, sample, "acc02-missing-usage", 503, "service_unavailable")

	s := m.Snapshot(nil)
	if s.RefundFailed != 1 || s.SettleFailed != 0 || s.CompleteUnknown != 1 {
		t.Fatalf("ACC-02 mismatch: refund_failed=%d settle_failed=%d unknown=%d, want 1/0/1",
			s.RefundFailed, s.SettleFailed, s.CompleteUnknown)
	}

	// Unit checks for remaining expectation branches:
	u := &Metrics{}
	usage := &store.Usage{Prompt: 10, Completion: 20}
	// Held + 2xx + known usage + Complete error -> settle_failed only.
	u.recordComplete(store.Settlement{}, true, false, store.Outcome{Status: 200, Usage: usage}, context.DeadlineExceeded, time.Time{})
	// Held + 499 + Complete error -> refund_failed + cancel_complete_unknown.
	u.recordComplete(store.Settlement{}, true, false, store.Outcome{Status: 499, Code: "cancelled"}, context.DeadlineExceeded, time.Now())
	// Free degraded + Complete error -> neither settle_failed nor refund_failed.
	u.recordComplete(store.Settlement{}, false, true, store.Outcome{Status: 200, Usage: usage}, context.DeadlineExceeded, time.Time{})
	// Hold not succeeded + Complete error -> neither settle_failed nor refund_failed.
	u.recordComplete(store.Settlement{}, false, false, store.Outcome{Status: 402, Code: "insufficient_credits"}, context.DeadlineExceeded, time.Time{})
	// Cancel succeeded with observed start -> cancel_complete_count=1.
	u.recordComplete(store.Settlement{Entry: "refund"}, true, false, store.Outcome{Status: 499, Code: "cancelled"}, nil, time.Now().Add(-3*time.Millisecond))
	// Cancel succeeded without observed start -> cancel_complete_no_start=1.
	u.recordComplete(store.Settlement{Entry: "refund"}, true, false, store.Outcome{Status: 499, Code: "cancelled"}, nil, time.Time{})

	us := u.Snapshot(nil)
	if us.SettleFailed != 1 || us.RefundFailed != 1 || us.CompleteUnknown != 4 ||
		us.CancelCompleteUnknown != 1 || us.CancelCompleteCount != 1 ||
		us.CancelCompleteNoStart != 1 || us.RefundOK != 2 || us.CancelCompleteMaxUS <= 0 {
		t.Fatalf("unexpected complete expectation metrics: %+v", us)
	}
}
