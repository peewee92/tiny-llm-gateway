package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"tiny-llm-gateway/internal/store"
)

// ObservedHandler exposes the handler's low-cardinality atomic counters
// without changing the standard http.Handler signatures.
type ObservedHandler struct {
	http.Handler
	Metrics *Metrics
}

// Metrics tracks fixed, low-cardinality operational counters only.
// Request IDs, client addresses, credentials, prompts, and model names are never stored.
type Metrics struct {
	chatInflight atomic.Int64

	demoIssueGlobal              atomic.Int64
	demoIssueIP                  atomic.Int64
	rejectGlobal                 atomic.Int64
	rejectIP                     atomic.Int64
	rejectRPM                    atomic.Int64
	rejectDailyQuota             atomic.Int64
	rejectConcurrency            atomic.Int64
	rejectQueueFull              atomic.Int64
	rejectQueueTimeout           atomic.Int64
	chatQueueWaiting             atomic.Int64
	chatQueueWaitCount           atomic.Int64
	chatQueueWaitSumUS           atomic.Int64
	chatQueueWaitLE10MS          atomic.Int64
	chatQueueWaitLE100MS         atomic.Int64
	chatQueueWaitGT100MS         atomic.Int64
	completeRetryTotal           atomic.Int64
	readRejectGlobal             atomic.Int64
	readRejectRPM                atomic.Int64
	readRejectConcurrency        atomic.Int64
	rejectContentBlocked         atomic.Int64
	rejectInsufficientCredits    atomic.Int64
	rejectIdempotencyInProgress  atomic.Int64
	rejectIdempotencyConflict    atomic.Int64
	rejectIdempotencyUnavailable atomic.Int64
	rejectInvalidRequest         atomic.Int64
	rejectRequestTooLarge        atomic.Int64
	rejectUnauthorized           atomic.Int64
	rejectServiceUnavailable     atomic.Int64
	rejectUpstreamError          atomic.Int64
	rejectCancelled              atomic.Int64
	rejectOther                  atomic.Int64

	dispatchPrimary        atomic.Int64
	dispatchFallback       atomic.Int64
	dispatchMockPrimary    atomic.Int64
	dispatchMockFallback   atomic.Int64
	dispatchMockDegraded   atomic.Int64
	dispatchDirectFallback atomic.Int64
	failover               atomic.Int64
	rejectCircuitOpen      atomic.Int64
	circuitObserved429     atomic.Int64
	circuitPrimaryTrips    atomic.Int64
	circuitFallbackTrips   atomic.Int64
	circuitProbeReleased   atomic.Int64
	replay                 atomic.Int64
	skippedDispatch        atomic.Int64

	settleOK              atomic.Int64
	refundOK              atomic.Int64
	settleFailed          atomic.Int64
	refundFailed          atomic.Int64
	completeUnknown       atomic.Int64
	quotaReleaseFailed    atomic.Int64
	cancelCompleteCount   atomic.Int64
	cancelCompleteSumUS   atomic.Int64
	cancelCompleteMaxUS   atomic.Int64
	cancelCompleteNoStart atomic.Int64
	cancelCompleteUnknown atomic.Int64
	cancelCompleteLE1MS   atomic.Int64
	cancelCompleteLE5MS   atomic.Int64
	cancelCompleteLE20MS  atomic.Int64
	cancelCompleteLE100MS atomic.Int64
	cancelCompleteGT100MS atomic.Int64

	mu               sync.Mutex
	lastWaitCount    int64
	lastWaitDuration time.Duration
}

type MetricsSnapshot struct {
	ChatInflight int64

	DemoIssueGlobal              int64
	DemoIssueIP                  int64
	RejectGlobal                 int64
	RejectIP                     int64
	RejectRPM                    int64
	RejectDailyQuota             int64
	RejectConcurrency            int64
	RejectQueueFull              int64
	RejectQueueTimeout           int64
	ChatQueueWaiting             int64
	ChatQueueWaitCount           int64
	ChatQueueWaitSumUS           int64
	ChatQueueWaitLE10MS          int64
	ChatQueueWaitLE100MS         int64
	ChatQueueWaitGT100MS         int64
	CompleteRetryTotal           int64
	ReadRejectGlobal             int64
	ReadRejectRPM                int64
	ReadRejectConcurrency        int64
	RejectContentBlocked         int64
	RejectInsufficientCredits    int64
	RejectIdempotencyInProgress  int64
	RejectIdempotencyConflict    int64
	RejectIdempotencyUnavailable int64
	RejectInvalidRequest         int64
	RejectRequestTooLarge        int64
	RejectUnauthorized           int64
	RejectServiceUnavailable     int64
	RejectUpstreamError          int64
	RejectCancelled              int64
	RejectOther                  int64

	DispatchPrimary        int64
	DispatchFallback       int64
	DispatchMockPrimary    int64
	DispatchMockFallback   int64
	DispatchMockDegraded   int64
	DispatchDirectFallback int64
	Failover               int64
	RejectCircuitOpen      int64
	CircuitObserved429     int64
	CircuitPrimaryTrips    int64
	CircuitFallbackTrips   int64
	CircuitProbeReleased   int64
	Replay                 int64
	SkippedDispatch        int64

	SettleOK              int64
	RefundOK              int64
	SettleFailed          int64
	RefundFailed          int64
	CompleteUnknown       int64
	QuotaReleaseFailed    int64
	CancelCompleteCount   int64
	CancelCompleteSumUS   int64
	CancelCompleteMaxUS   int64
	CancelCompleteNoStart int64
	CancelCompleteUnknown int64
	CancelCompleteLE1MS   int64
	CancelCompleteLE5MS   int64
	CancelCompleteLE20MS  int64
	CancelCompleteLE100MS int64
	CancelCompleteGT100MS int64

	DBWaitCountTotal     int64
	DBWaitCountDelta     int64
	DBWaitDurationMSTot  int64
	DBWaitDurationMSDelt int64
}

func (m *Metrics) enterChat() func() {
	if m == nil {
		return func() {}
	}
	m.chatInflight.Add(1)
	return func() { m.chatInflight.Add(-1) }
}

func (m *Metrics) recordDemoIssueGlobal() {
	if m == nil {
		return
	}
	m.demoIssueGlobal.Add(1)
}

func (m *Metrics) recordDemoIssueIP() {
	if m == nil {
		return
	}
	m.demoIssueIP.Add(1)
}

func (m *Metrics) recordRequestIDFailure() {
	if m == nil {
		return
	}
	m.skippedDispatch.Add(1)
	m.rejectServiceUnavailable.Add(1)
}

func (m *Metrics) recordQueueWait(d time.Duration) {
	if m == nil {
		return
	}
	us := max(int64(0), d.Microseconds())
	m.chatQueueWaitCount.Add(1)
	m.chatQueueWaitSumUS.Add(us)
	switch {
	case us <= 10000:
		m.chatQueueWaitLE10MS.Add(1)
	case us <= 100000:
		m.chatQueueWaitLE100MS.Add(1)
	default:
		m.chatQueueWaitGT100MS.Add(1)
	}
}

func (m *Metrics) enterQueue() func() {
	if m == nil {
		return func() {}
	}
	m.chatQueueWaiting.Add(1)
	return func() { m.chatQueueWaiting.Add(-1) }
}

func (m *Metrics) recordCompleteRetry() {
	if m == nil {
		return
	}
	m.completeRetryTotal.Add(1)
}

func (m *Metrics) recordReadRejected(reason string) {
	if m == nil {
		return
	}
	switch reason {
	case "global":
		m.readRejectGlobal.Add(1)
	case "rpm":
		m.readRejectRPM.Add(1)
	case "concurrency":
		m.readRejectConcurrency.Add(1)
	default:
		m.rejectServiceUnavailable.Add(1)
	}
}

func (m *Metrics) recordAuthRejected(status int) {
	if m == nil {
		return
	}
	m.skippedDispatch.Add(1)
	switch status {
	case http.StatusUnauthorized:
		m.rejectUnauthorized.Add(1)
	case http.StatusTooManyRequests:
		m.rejectConcurrency.Add(1)
	case http.StatusServiceUnavailable:
		m.rejectServiceUnavailable.Add(1)
	default:
		m.rejectOther.Add(1)
	}
}

func (m *Metrics) recordDispatch(attempt int, mock, free bool) {
	if m == nil {
		return
	}
	switch {
	case free:
		m.dispatchMockDegraded.Add(1)
	case mock && attempt == 1:
		m.dispatchMockPrimary.Add(1)
	case mock && attempt == 2:
		m.dispatchMockFallback.Add(1)
		m.failover.Add(1)
	case !mock && attempt == 1:
		m.dispatchPrimary.Add(1)
	case !mock && attempt == 2:
		m.dispatchFallback.Add(1)
		m.failover.Add(1)
	}
}

func (m *Metrics) recordDirectFallback(mock bool) {
	if m == nil {
		return
	}
	if mock {
		m.dispatchMockFallback.Add(1)
	} else {
		m.dispatchFallback.Add(1)
	}
	m.dispatchDirectFallback.Add(1)
}

func (m *Metrics) recordCircuitObserved429() {
	if m == nil {
		return
	}
	m.circuitObserved429.Add(1)
}

func (m *Metrics) recordCircuitTrip(primary bool) {
	if m == nil {
		return
	}
	if primary {
		m.circuitPrimaryTrips.Add(1)
	} else {
		m.circuitFallbackTrips.Add(1)
	}
}

func (m *Metrics) recordProbeReleased() {
	if m == nil {
		return
	}
	m.circuitProbeReleased.Add(1)
}

func (m *Metrics) recordComplete(e store.Settlement, held, free bool, out store.Outcome, err error, cancelObservedAt time.Time) {
	if m == nil {
		return
	}
	isCancel := out.Status == 499 || out.Code == "cancelled"
	if err != nil {
		// Commit outcome is unknown, not confirmed balance loss.
		m.completeUnknown.Add(1)
		if isCancel {
			m.cancelCompleteUnknown.Add(1)
		}
		if !free && held {
			if out.Status >= 200 && out.Status < 300 && out.Usage != nil {
				m.settleFailed.Add(1)
			} else {
				m.refundFailed.Add(1)
			}
		}
		return
	}
	switch e.Entry {
	case "settle":
		m.settleOK.Add(1)
	case "refund":
		m.refundOK.Add(1)
	}
	if isCancel {
		if cancelObservedAt.IsZero() {
			m.cancelCompleteNoStart.Add(1)
			return
		}
		us := max(int64(0), time.Since(cancelObservedAt).Microseconds())
		m.cancelCompleteCount.Add(1)
		m.cancelCompleteSumUS.Add(us)
		for {
			cur := m.cancelCompleteMaxUS.Load()
			if us <= cur || m.cancelCompleteMaxUS.CompareAndSwap(cur, us) {
				break
			}
		}
		switch {
		case us <= 1000:
			m.cancelCompleteLE1MS.Add(1)
		case us <= 5000:
			m.cancelCompleteLE5MS.Add(1)
		case us <= 20000:
			m.cancelCompleteLE20MS.Add(1)
		case us <= 100000:
			m.cancelCompleteLE100MS.Add(1)
		default:
			m.cancelCompleteGT100MS.Add(1)
		}
	}
}

func (m *Metrics) recordQuotaReleaseFailed() {
	if m == nil {
		return
	}
	m.quotaReleaseFailed.Add(1)
}

func (m *Metrics) recordChatResult(out result, ctxCancelled bool) {
	if m == nil {
		return
	}
	if out.replay {
		m.replay.Add(1)
		return
	}
	// Decided 2xx/3xx outcome must never be reclassified as cancelled on late disconnect.
	if out.Status >= 200 && out.Status < 400 && out.Code == "" {
		return
	}
	// Only fall back to context cancellation when no status/code was decided.
	if out.Status == 0 && out.Code == "" {
		if ctxCancelled {
			if !out.dispatched {
				m.skippedDispatch.Add(1)
			}
			m.rejectCancelled.Add(1)
		}
		return
	}
	if !out.dispatched {
		m.skippedDispatch.Add(1)
	}
	if out.Status == 499 || out.Code == "cancelled" {
		m.rejectCancelled.Add(1)
		return
	}
	switch out.reason {
	case "global":
		m.rejectGlobal.Add(1)
		return
	case "ip":
		m.rejectIP.Add(1)
		return
	case "rpm":
		m.rejectRPM.Add(1)
		return
	case "daily_quota":
		m.rejectDailyQuota.Add(1)
		return
	case "concurrency":
		m.rejectConcurrency.Add(1)
		return
	case "queue_full":
		m.rejectQueueFull.Add(1)
		return
	case "queue_timeout":
		m.rejectQueueTimeout.Add(1)
		return
	case "circuit_open":
		m.rejectCircuitOpen.Add(1)
		return
	}
	switch out.Code {
	case "content_blocked":
		m.rejectContentBlocked.Add(1)
	case "insufficient_credits":
		m.rejectInsufficientCredits.Add(1)
	case "idempotency_in_progress":
		m.rejectIdempotencyInProgress.Add(1)
	case "idempotency_conflict":
		m.rejectIdempotencyConflict.Add(1)
	case "idempotency_unavailable":
		m.rejectIdempotencyUnavailable.Add(1)
	case "invalid_request":
		m.rejectInvalidRequest.Add(1)
	case "request_too_large":
		m.rejectRequestTooLarge.Add(1)
	case "service_unavailable":
		m.rejectServiceUnavailable.Add(1)
	case "upstream_error":
		m.rejectUpstreamError.Add(1)
	default:
		m.rejectOther.Add(1)
	}
}

func (m *Metrics) Snapshot(db *sql.DB) MetricsSnapshot {
	snap := MetricsSnapshot{
		ChatInflight:                 m.chatInflight.Load(),
		DemoIssueGlobal:              m.demoIssueGlobal.Load(),
		DemoIssueIP:                  m.demoIssueIP.Load(),
		RejectGlobal:                 m.rejectGlobal.Load(),
		RejectIP:                     m.rejectIP.Load(),
		RejectRPM:                    m.rejectRPM.Load(),
		RejectDailyQuota:             m.rejectDailyQuota.Load(),
		RejectConcurrency:            m.rejectConcurrency.Load(),
		RejectQueueFull:              m.rejectQueueFull.Load(),
		RejectQueueTimeout:           m.rejectQueueTimeout.Load(),
		ChatQueueWaiting:             m.chatQueueWaiting.Load(),
		ChatQueueWaitCount:           m.chatQueueWaitCount.Load(),
		ChatQueueWaitSumUS:           m.chatQueueWaitSumUS.Load(),
		ChatQueueWaitLE10MS:          m.chatQueueWaitLE10MS.Load(),
		ChatQueueWaitLE100MS:         m.chatQueueWaitLE100MS.Load(),
		ChatQueueWaitGT100MS:         m.chatQueueWaitGT100MS.Load(),
		CompleteRetryTotal:           m.completeRetryTotal.Load(),
		ReadRejectGlobal:             m.readRejectGlobal.Load(),
		ReadRejectRPM:                m.readRejectRPM.Load(),
		ReadRejectConcurrency:        m.readRejectConcurrency.Load(),
		RejectContentBlocked:         m.rejectContentBlocked.Load(),
		RejectInsufficientCredits:    m.rejectInsufficientCredits.Load(),
		RejectIdempotencyInProgress:  m.rejectIdempotencyInProgress.Load(),
		RejectIdempotencyConflict:    m.rejectIdempotencyConflict.Load(),
		RejectIdempotencyUnavailable: m.rejectIdempotencyUnavailable.Load(),
		RejectInvalidRequest:         m.rejectInvalidRequest.Load(),
		RejectRequestTooLarge:        m.rejectRequestTooLarge.Load(),
		RejectUnauthorized:           m.rejectUnauthorized.Load(),
		RejectServiceUnavailable:     m.rejectServiceUnavailable.Load(),
		RejectUpstreamError:          m.rejectUpstreamError.Load(),
		RejectCancelled:              m.rejectCancelled.Load(),
		RejectOther:                  m.rejectOther.Load(),
		DispatchPrimary:              m.dispatchPrimary.Load(),
		DispatchFallback:             m.dispatchFallback.Load(),
		DispatchMockPrimary:          m.dispatchMockPrimary.Load(),
		DispatchMockFallback:         m.dispatchMockFallback.Load(),
		DispatchMockDegraded:         m.dispatchMockDegraded.Load(),
		DispatchDirectFallback:       m.dispatchDirectFallback.Load(),
		Failover:                     m.failover.Load(),
		RejectCircuitOpen:            m.rejectCircuitOpen.Load(),
		CircuitObserved429:           m.circuitObserved429.Load(),
		CircuitPrimaryTrips:          m.circuitPrimaryTrips.Load(),
		CircuitFallbackTrips:         m.circuitFallbackTrips.Load(),
		CircuitProbeReleased:         m.circuitProbeReleased.Load(),
		Replay:                       m.replay.Load(),
		SkippedDispatch:              m.skippedDispatch.Load(),
		SettleOK:                     m.settleOK.Load(),
		RefundOK:                     m.refundOK.Load(),
		SettleFailed:                 m.settleFailed.Load(),
		RefundFailed:                 m.refundFailed.Load(),
		CompleteUnknown:              m.completeUnknown.Load(),
		QuotaReleaseFailed:           m.quotaReleaseFailed.Load(),
		CancelCompleteCount:          m.cancelCompleteCount.Load(),
		CancelCompleteSumUS:          m.cancelCompleteSumUS.Load(),
		CancelCompleteMaxUS:          m.cancelCompleteMaxUS.Load(),
		CancelCompleteNoStart:        m.cancelCompleteNoStart.Load(),
		CancelCompleteUnknown:        m.cancelCompleteUnknown.Load(),
		CancelCompleteLE1MS:          m.cancelCompleteLE1MS.Load(),
		CancelCompleteLE5MS:          m.cancelCompleteLE5MS.Load(),
		CancelCompleteLE20MS:         m.cancelCompleteLE20MS.Load(),
		CancelCompleteLE100MS:        m.cancelCompleteLE100MS.Load(),
		CancelCompleteGT100MS:        m.cancelCompleteGT100MS.Load(),
	}
	if db != nil {
		stats := db.Stats()
		m.mu.Lock()
		snap.DBWaitCountTotal = stats.WaitCount
		snap.DBWaitCountDelta = stats.WaitCount - m.lastWaitCount
		snap.DBWaitDurationMSTot = stats.WaitDuration.Milliseconds()
		snap.DBWaitDurationMSDelt = (stats.WaitDuration - m.lastWaitDuration).Milliseconds()
		m.lastWaitCount = stats.WaitCount
		m.lastWaitDuration = stats.WaitDuration
		m.mu.Unlock()
	}
	return snap
}

func (m *Metrics) LogSummary(db *sql.DB) {
	if m == nil {
		return
	}
	s := m.Snapshot(db)
	slog.Info("gateway_metrics_summary",
		"chat_inflight", s.ChatInflight,
		"demo_issue_global", s.DemoIssueGlobal,
		"demo_issue_ip", s.DemoIssueIP,
		"reject_global", s.RejectGlobal,
		"reject_ip", s.RejectIP,
		"reject_rpm", s.RejectRPM,
		"reject_daily_quota", s.RejectDailyQuota,
		"reject_concurrency", s.RejectConcurrency,
		"reject_queue_full", s.RejectQueueFull,
		"reject_queue_timeout", s.RejectQueueTimeout,
		"chat_queue_waiting", s.ChatQueueWaiting,
		"chat_queue_wait_count", s.ChatQueueWaitCount,
		"chat_queue_wait_sum_us", s.ChatQueueWaitSumUS,
		"chat_queue_wait_le_10ms", s.ChatQueueWaitLE10MS,
		"chat_queue_wait_le_100ms", s.ChatQueueWaitLE100MS,
		"chat_queue_wait_gt_100ms", s.ChatQueueWaitGT100MS,
		"complete_retry_total", s.CompleteRetryTotal,
		"read_reject_global", s.ReadRejectGlobal,
		"read_reject_rpm", s.ReadRejectRPM,
		"read_reject_concurrency", s.ReadRejectConcurrency,
		"reject_content_blocked", s.RejectContentBlocked,
		"reject_insufficient_credits", s.RejectInsufficientCredits,
		"reject_idempotency_in_progress", s.RejectIdempotencyInProgress,
		"reject_idempotency_conflict", s.RejectIdempotencyConflict,
		"reject_idempotency_unavailable", s.RejectIdempotencyUnavailable,
		"reject_invalid_request", s.RejectInvalidRequest,
		"reject_request_too_large", s.RejectRequestTooLarge,
		"reject_unauthorized", s.RejectUnauthorized,
		"reject_service_unavailable", s.RejectServiceUnavailable,
		"reject_upstream_error", s.RejectUpstreamError,
		"reject_cancelled", s.RejectCancelled,
		"reject_other", s.RejectOther,
		"dispatch_primary", s.DispatchPrimary,
		"dispatch_fallback", s.DispatchFallback,
		"dispatch_mock_primary", s.DispatchMockPrimary,
		"dispatch_mock_fallback", s.DispatchMockFallback,
		"dispatch_mock_degraded", s.DispatchMockDegraded,
		"dispatch_direct_fallback", s.DispatchDirectFallback,
		"failover_total", s.Failover,
		"reject_circuit_open", s.RejectCircuitOpen,
		"circuit_observed_429", s.CircuitObserved429,
		"circuit_primary_trips", s.CircuitPrimaryTrips,
		"circuit_fallback_trips", s.CircuitFallbackTrips,
		"circuit_probe_released", s.CircuitProbeReleased,
		"replay_total", s.Replay,
		"skipped_dispatch_total", s.SkippedDispatch,
		"settle_ok_total", s.SettleOK,
		"refund_ok_total", s.RefundOK,
		"settle_failed_total", s.SettleFailed,
		"refund_failed_total", s.RefundFailed,
		"complete_unknown_total", s.CompleteUnknown,
		"quota_release_failed_total", s.QuotaReleaseFailed,
		"cancel_complete_count", s.CancelCompleteCount,
		"cancel_complete_sum_us", s.CancelCompleteSumUS,
		"cancel_complete_max_us", s.CancelCompleteMaxUS,
		"cancel_complete_no_start", s.CancelCompleteNoStart,
		"cancel_complete_unknown", s.CancelCompleteUnknown,
		"cancel_complete_le_1ms", s.CancelCompleteLE1MS,
		"cancel_complete_le_5ms", s.CancelCompleteLE5MS,
		"cancel_complete_le_20ms", s.CancelCompleteLE20MS,
		"cancel_complete_le_100ms", s.CancelCompleteLE100MS,
		"cancel_complete_gt_100ms", s.CancelCompleteGT100MS,
		"db_wait_count_total", s.DBWaitCountTotal,
		"db_wait_count_delta", s.DBWaitCountDelta,
		"db_wait_ms_total", s.DBWaitDurationMSTot,
		"db_wait_ms_delta", s.DBWaitDurationMSDelt,
	)
}

// ParseMetricsInterval parses METRICS_SUMMARY_INTERVAL. Empty defaults to 30s;
// "0", "off", or "false" disables periodic summaries without affecting requests.
func ParseMetricsInterval(raw string) (time.Duration, bool, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "":
		return 30 * time.Second, true, nil
	case "0", "off", "false":
		return 0, false, nil
	default:
		d, err := time.ParseDuration(strings.TrimSpace(raw))
		if err != nil || d <= 0 {
			return 0, false, errors.New("invalid METRICS_SUMMARY_INTERVAL")
		}
		return d, true, nil
	}
}

// StartMetricsSummary emits periodic low-cardinality snapshots until ctx ends.
// The returned channel closes after the collector goroutine has exited.
func StartMetricsSummary(ctx context.Context, db *sql.DB, m *Metrics, interval time.Duration) <-chan struct{} {
	done := make(chan struct{})
	if m == nil || interval <= 0 {
		close(done)
		return done
	}
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				m.LogSummary(db)
			}
		}
	}()
	return done
}
