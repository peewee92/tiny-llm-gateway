package httpapi

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"tiny-llm-gateway/internal/config"
	"tiny-llm-gateway/internal/moderation"
	"tiny-llm-gateway/internal/ratelimit"
	"tiny-llm-gateway/internal/store"
	"tiny-llm-gateway/internal/upstream"
)

// Only the caller supplies the dispatch implementation. No credentials or
// arbitrary client headers cross this boundary.
type dispatch struct {
	RequestID, Scenario    string
	Body                   []byte
	Mock, Degraded, Stream bool
}

type pipeline struct {
	store             *store.Store
	guard             *ratelimit.Guard
	filter            *moderation.Filter
	mock              bool
	localConsole      bool
	primary, fallback attempt
	primaryBreaker    *upstream.Breaker
	fallbackBreaker   *upstream.Breaker
	send              func(context.Context, dispatch) store.Outcome
	metrics           *Metrics
	limits            config.Limits
	limiter           *ratelimit.Limiter
}

type attempt func(context.Context, dispatch, func([]byte) error) (store.Outcome, error)

type result struct {
	store.Outcome
	reason      string
	replay      bool
	streamed    bool
	dispatched  bool
	skipBalance bool
}

func failed(status int, code string) result {
	return result{Outcome: store.Outcome{Status: status, Code: code}}
}

func unavailableResult() result { return failed(503, "service_unavailable") }

func replayResult(replay *store.Replay, err error) result {
	switch {
	case errors.Is(err, store.ErrInProgress), errors.Is(err, store.ErrConflict), errors.Is(err, store.ErrUnavailable):
		return failed(409, err.Error())
	case err != nil || replay == nil:
		return unavailableResult()
	}
	return result{Outcome: store.Outcome{Status: 200, Body: replay.Body}, replay: true}
}

func (p *pipeline) serve(w http.ResponseWriter, r *http.Request, key store.Key) {
	leave := p.metrics.enterChat()
	defer leave()
	h := w.Header()
	h.Set("X-Gateway-Upstream", "none")
	h.Set("X-Gateway-Attempts", "0")
	h.Set("X-Gateway-Mode", "real")
	if p.mock {
		h.Set("X-Gateway-Mode", "mock")
	}
	out := p.execute(w, r, key)
	p.metrics.recordChatResult(out, r.Context().Err() != nil)
	if out.streamed {
		if out.Status == 200 && r.Context().Err() == nil {
			_ = writeEvent(w, []byte("[DONE]"))
		}
		return
	}
	if r.Context().Err() != nil || out.Status == 499 {
		return
	}
	if !out.skipBalance {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if b, err := p.store.Balance(ctx, key.ID); err == nil {
			h.Set("X-Credits-Remaining", strconv.FormatInt(b, 10))
		}
	}
	if out.replay {
		h.Set("X-Idempotency-Replayed", "true")
	}
	if out.Code != "" {
		details := map[string]string{}
		if out.reason != "" {
			details["reason"] = out.reason
		}
		msg := errorText(out.Code)
		if out.reason == "circuit_open" {
			msg = "指定模型暂不可用（熔断保护已开启），请稍后重试。"
		}
		failureDetails(w, out.Status, out.Code, msg, details)
		return
	}
	h.Set("Content-Type", "application/json")
	w.WriteHeader(out.Status)
	_, _ = w.Write(out.Body)
}

func errorText(code string) string {
	switch code {
	case "content_blocked":
		return "请求内容命中拦截规则。"
	case "insufficient_credits":
		return "可用积分不足 5 分。"
	case "rate_limited":
		return "请求超过分钟或日额度。"
	case "invalid_request":
		return "请求格式或参数无效。"
	case "request_too_large":
		return "请求超过 1 MiB。"
	case "idempotency_in_progress":
		return "同一请求正在处理。"
	case "idempotency_conflict":
		return "幂等键已用于其他请求内容。"
	case "idempotency_unavailable":
		return "历史请求没有可重放的结果。"
	case "upstream_error":
		return "上游请求失败。"
	default:
		return "服务暂不可用。"
	}
}

func (p *pipeline) execute(w http.ResponseWriter, r *http.Request, key store.Key) result {
	start := time.Now()
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	var large *http.MaxBytesError
	if errors.As(err, &large) {
		return failed(413, "request_too_large")
	}
	if err != nil {
		return failed(400, "invalid_request")
	}
	h := w.Header()
	scenario, idem := r.Header.Get("X-Mock-Scenario"), r.Header.Get("Idempotency-Key")
	req, err := parsePayload(raw, h.Get("X-Gateway-Mode"), scenario)
	if err != nil || len(r.Header.Values("Idempotency-Key")) > 1 ||
		(r.Header.Values("Idempotency-Key") != nil && (req.stream || !validIdempotency.MatchString(idem))) ||
		len(r.Header.Values("X-Mock-Scenario")) > 1 ||
		(scenario != "" && (!p.mock || (scenario != "primary_429" && scenario != "primary_503" && scenario != "slow_stream"))) {
		return failed(400, "invalid_request")
	}
	if scenario != "" && key.ExpiresAt != nil && key.OnQuotaExceeded == "reject" {
		return failed(400, "invalid_request")
	}
	if scenario == "slow_stream" && !req.stream {
		return failed(400, "invalid_request")
	}
	var unique [16]byte
	if _, err := rand.Read(unique[:]); err != nil {
		return unavailableResult()
	}
	row := store.Request{KeyID: key.ID, ID: hex.EncodeToString(unique[:]), Model: req.model,
		Stream: req.stream, IdempotencyKey: idem, Fingerprint: req.fingerprint}
	if idem == "" {
		row.Fingerprint = ""
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	globalChatRPM := p.limits.GlobalChatRPM
	if globalChatRPM <= 0 {
		globalChatRPM = config.DefaultLimits().GlobalChatRPM
	}
	ok, retryAfter, err := p.guard.AllowGlobalAt(ctx, "chat", globalChatRPM, time.Now())
	if err != nil {
		out := unavailableResult()
		out.skipBalance = true
		return out
	}
	if !ok {
		h.Set("Retry-After", strconv.FormatInt(retryAfter, 10))
		out := failed(429, "rate_limited")
		out.reason = "global"
		out.skipBalance = true
		return out
	}
	// Step 1: per-key minute RPM budget (replays & blocked still occupy RPM).
	rpmTicket, err := p.guard.ReserveRPM(ctx, key, time.Now())
	if err != nil {
		out := unavailableResult()
		out.skipBalance = true
		return out
	}
	h.Set("X-RateLimit-Limit", strconv.Itoa(key.RPMLimit))
	h.Set("X-RateLimit-Remaining", strconv.FormatInt(rpmTicket.Remaining, 10))
	h.Set("X-RateLimit-Reset", strconv.FormatInt(rpmTicket.Reset, 10))
	reject := func(status int, code, reason string) result {
		if err := p.store.Reject(ctx, row, status, code, time.Since(start).Milliseconds()); err != nil {
			return unavailableResult()
		}
		return result{Outcome: store.Outcome{Status: status, Code: code}, reason: reason}
	}
	if rpmTicket.RPMFull {
		h.Set("Retry-After", strconv.FormatInt(rpmTicket.RetryAfter, 10))
		return reject(429, "rate_limited", "rpm")
	}
	// Step 2: content filter (still logged without charging).
	if p.filter.Blocked(req.messages) {
		return reject(400, "content_blocked", "")
	}
	// Step 3: bounded idempotency replay lookup BEFORE concurrency/queue and day quota.
	if idem != "" {
		replay, err := p.store.LookupReplay(ctx, row)
		if !errors.Is(err, sql.ErrNoRows) {
			return replayResult(replay, err)
		}
	}
	// Step 4: dual-level concurrency limit and optional shallow queue (zero DB/quota/hold while waiting).
	isTemp := key.ExpiresAt != nil
	releaseSlot, waited, waitDur, slotReason := p.limiter.Acquire(r.Context(), key.ID, isTemp, req.stream)
	if waited {
		p.metrics.recordQueueWait(waitDur)
	}
	if slotReason != "" {
		if slotReason == "cancelled" {
			out := failed(499, "cancelled")
			out.skipBalance = true
			return out
		}
		h.Set("Retry-After", "1")
		out := failed(429, "rate_limited")
		out.reason = slotReason
		out.skipBalance = true
		return out
	}
	defer releaseSlot()
	if r.Context().Err() != nil {
		out := failed(499, "cancelled")
		out.skipBalance = true
		return out
	}
	// Step 4.5: per-upstream circuit breaker routing (after replay & slot, before daily quota/claim/hold).
	// Mock fault injection (scenario != "") never enters or feeds breakers.
	directFallback := false
	var routeBreaker *upstream.Breaker
	var routeGen uint64
	var routeIsProbe bool
	var probeSettled bool
	defer func() {
		if routeIsProbe && !probeSettled && routeBreaker != nil {
			routeBreaker.ReleaseProbe(routeGen)
			p.metrics.recordProbeReleased()
		}
	}()
	if p.primary != nil && scenario == "" {
		pGen, pProbe, pRetry, pOK := p.primaryBreaker.Allow()
		if pOK {
			routeBreaker, routeGen, routeIsProbe = p.primaryBreaker, pGen, pProbe
		} else if key.MaxAttempts >= 2 && p.fallback != nil {
			fGen, fProbe, fRetry, fOK := p.fallbackBreaker.Allow()
			if fOK {
				directFallback = true
				routeBreaker, routeGen, routeIsProbe = p.fallbackBreaker, fGen, fProbe
			} else {
				retry := pRetry
				if fRetry > 0 && (retry <= 0 || fRetry < retry) {
					retry = fRetry
				}
				if retry < 1 {
					retry = 1
				}
				h.Set("Retry-After", strconv.FormatInt(retry, 10))
				out := unavailableResult()
				out.reason = "circuit_open"
				out.skipBalance = true
				return out
			}
		} else {
			if pRetry < 1 {
				pRetry = 1
			}
			h.Set("Retry-After", strconv.FormatInt(pRetry, 10))
			out := unavailableResult()
			out.reason = "circuit_open"
			out.skipBalance = true
			return out
		}
	}
	// Step 5: reserve UTC daily quota only after acquiring an execution slot.
	ticket, err := p.guard.ReserveDay(ctx, key, row.ID, 1, p.mock, time.Now())
	if err != nil {
		out := unavailableResult()
		out.skipBalance = true
		return out
	}
	sent := false
	defer func() {
		if sent {
			return
		}
		clean, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer stop()
		if err := ticket.Release(clean); err != nil {
			p.metrics.recordQuotaReleaseFailed()
			slog.Warn("quota_release_failed", "request_id", row.ID)
		}
	}()
	free := ticket.DayFull && p.mock && key.OnQuotaExceeded == "fallback_mock"
	if ticket.DayFull && !free {
		return reject(429, "rate_limited", "daily_quota")
	}
	replay, err := p.store.Claim(ctx, row)
	if err != nil || replay != nil {
		return replayResult(replay, err)
	}

	held := false
	var cancelObservedAt time.Time
	observeCancel := func() {
		if cancelObservedAt.IsZero() {
			cancelObservedAt = time.Now()
		}
	}
	finish := func(out result) result {
		clean, stop := context.WithTimeout(context.WithoutCancel(r.Context()), 3*time.Second)
		defer stop()
		out.LatencyMS = time.Since(start).Milliseconds()
		out.dispatched = sent
		settlement, err := p.store.Complete(clean, key.ID, row.ID, out.Outcome)
		if err != nil && isTransientDBError(err) && clean.Err() == nil {
			p.metrics.recordCompleteRetry()
			settlement, err = p.store.Complete(clean, key.ID, row.ID, out.Outcome)
		}
		p.metrics.recordComplete(settlement, held, free, out.Outcome, err, cancelObservedAt)
		if err != nil {
			slog.Error("request_completion_failed", "request_id", row.ID)
			res := unavailableResult()
			res.dispatched = sent
			return res
		}
		return out
	}
	var snapshot int64
	if !free {
		snapshot, err = p.store.HoldCredits(ctx, key.ID, row.ID, store.DefaultHold)
		if errors.Is(err, store.ErrInsufficientCredits) {
			return finish(failed(402, "insufficient_credits"))
		}
		if err != nil {
			return finish(unavailableResult())
		}
		held = true
	}
	now := time.Now()
	if !free && ticket.Confirm(ctx, now) != nil {
		return finish(unavailableResult())
	}
	if free {
		directFallback = false
	}
	if directFallback {
		if err := p.store.MarkDispatchDirectFallback(ctx, key.ID, row.ID, now, p.mock); err != nil {
			return finish(unavailableResult())
		}
		p.metrics.recordDirectFallback(p.mock)
	} else {
		if err := p.store.MarkDispatch(ctx, key.ID, row.ID, 1, now, p.mock, free); err != nil {
			return finish(unavailableResult())
		}
		p.metrics.recordDispatch(1, p.mock, free)
	}
	sent = true
	cancel() // The admission deadline must never truncate an upstream stream.
	h.Set("X-Gateway-Attempts", "1")
	upstreamLabel := "primary"
	if directFallback {
		upstreamLabel = "fallback"
	}
	if p.mock {
		upstreamLabel = "mock-" + upstreamLabel
	}
	h.Set("X-Gateway-Upstream", upstreamLabel)
	if free {
		h.Set("X-Gateway-Mode", "quota_fallback_mock")
		h.Set("X-Gateway-Degraded", "quota_fallback_mock")
		h.Set("X-Gateway-Upstream", "mock-degraded")
	}
	d := dispatch{RequestID: row.ID, Body: raw, Scenario: scenario, Mock: p.mock, Degraded: free, Stream: req.stream}
	if free {
		snapshot, _ = p.store.Balance(r.Context(), key.ID)
	}
	streamed, disconnected := false, false
	emit := func(data []byte) error {
		if p.mock && scenario == "slow_stream" && streamed {
			wait := time.NewTimer(1500 * time.Millisecond)
			defer wait.Stop()
			select {
			case <-r.Context().Done():
				observeCancel()
				return r.Context().Err()
			case <-wait.C:
			}
		}
		if !streamed {
			h.Set("Content-Type", "text/event-stream")
			h.Set("Cache-Control", "no-cache, no-store")
			h.Set("X-Accel-Buffering", "no")
			h.Set("X-Credits-Remaining", strconv.FormatInt(snapshot, 10))
			streamed = true
		}
		err := writeEvent(w, data)
		if err != nil {
			observeCancel()
			disconnected = true
		}
		return err
	}
	if p.primary != nil {
		var out store.Outcome
		var upstreamErr error
		switch {
		case p.mock && !free && scenario == "primary_429":
			upstreamErr = upstream.StatusError(429)
		case p.mock && !free && scenario == "primary_503":
			upstreamErr = upstream.StatusError(503)
		case directFallback:
			out, upstreamErr = p.fallback(r.Context(), d, emit)
		default:
			out, upstreamErr = p.primary(r.Context(), d, emit)
		}
		if !free && scenario == "" && routeBreaker != nil {
			probeSettled = p.recordBreakerOutcome(routeBreaker, routeGen, routeIsProbe, !directFallback, upstreamErr, streamed, disconnected, r.Context().Err() != nil)
		}
		if upstream.Retryable(upstreamErr) && !streamed && !free && !directFallback && key.MaxAttempts >= 2 &&
			p.fallback != nil && r.Context().Err() == nil {
			var fGen uint64
			var fProbe, fOK bool
			fOK = true
			if scenario == "" {
				fGen, fProbe, _, fOK = p.fallbackBreaker.Allow()
			}
			if fOK {
				fSettled := false
				defer func() {
					if fProbe && !fSettled && p.fallbackBreaker != nil {
						p.fallbackBreaker.ReleaseProbe(fGen)
						p.metrics.recordProbeReleased()
					}
				}()
				quotaCtx, stop := context.WithTimeout(r.Context(), 5*time.Second)
				reserved, err := p.reserveFallback(quotaCtx, key, row.ID)
				stop()
				if err != nil {
					return finish(unavailableResult())
				}
				if !reserved {
					out := failed(429, "rate_limited")
					out.reason = "daily_quota"
					return finish(out)
				}
				h.Set("X-Gateway-Attempts", "2")
				h.Set("X-Gateway-Upstream", "fallback")
				if p.mock {
					h.Set("X-Gateway-Upstream", "mock-fallback")
				}
				out, upstreamErr = p.fallback(r.Context(), d, emit)
				if scenario == "" && p.fallbackBreaker != nil {
					fSettled = p.recordBreakerOutcome(p.fallbackBreaker, fGen, fProbe, false, upstreamErr, streamed, disconnected, r.Context().Err() != nil)
				}
			}
		}
		ans := result{Outcome: out}
		switch {
		case disconnected || r.Context().Err() != nil:
			observeCancel()
			ans = failed(499, "cancelled")
		case upstreamErr != nil:
			ans = failed(502, "upstream_error")
			// Preserve the gateway status while distinguishing an explicit upstream 408.
			var status upstream.StatusError
			if errors.As(upstreamErr, &status) && status == http.StatusRequestTimeout {
				ans.reason = "upstream_timeout"
			}
		}
		ans = finish(ans)
		ans.streamed = streamed
		return ans
	}
	out := p.send(r.Context(), d)
	if r.Context().Err() != nil {
		observeCancel()
		return finish(failed(499, "cancelled"))
	}
	if out.Status != 200 || !json.Valid(out.Body) || (out.Usage != nil && (out.Usage.Prompt < 0 || out.Usage.Completion < 0)) {
		return finish(failed(502, "upstream_error"))
	}
	return finish(result{Outcome: out})
}

// Use a new quota reservation for the second attempt, without consuming a
// second RPM slot or opening a new credit hold.
func (p *pipeline) reserveFallback(ctx context.Context, key store.Key, id string) (bool, error) {
	ticket, err := p.guard.Reserve(ctx, key, id, 2, p.mock, time.Now())
	if err != nil {
		return false, err
	}
	if ticket.DayFull {
		return false, nil
	}
	now := time.Now()
	err = ticket.Confirm(ctx, now)
	if err == nil {
		err = p.store.MarkDispatch(ctx, key.ID, id, 2, now, p.mock, false)
	}
	if err != nil {
		clean, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer stop()
		if e := ticket.Release(clean); e != nil {
			p.metrics.recordQuotaReleaseFailed()
			slog.Warn("quota_release_failed", "request_id", id)
		}
		if errors.Is(err, store.ErrDispatchDenied) {
			return false, nil
		}
		return false, err
	}
	p.metrics.recordDispatch(2, p.mock, false)
	return true, nil
}

// recordBreakerOutcome updates the breaker only for attributable outcomes.
// It returns true when the generation's outcome settled the breaker state
// (success or failure); callers must release unused/unsettled half-open probes.
func (p *pipeline) recordBreakerOutcome(b *upstream.Breaker, gen uint64, isProbe, isPrimary bool, upstreamErr error, streamed, disconnected, ctxCancelled bool) bool {
	if b == nil || !b.Enabled() {
		return false
	}
	if ctxCancelled || disconnected {
		return false
	}
	if upstreamErr == nil {
		b.RecordSuccess(gen)
		return true
	}
	if upstream.IsRateLimit429(upstreamErr) {
		b.RecordRateLimit429()
		p.metrics.recordCircuitObserved429()
		return false
	}
	if upstream.AttributableFailure(upstreamErr) && !streamed {
		if b.RecordFailure(gen) {
			p.metrics.recordCircuitTrip(isPrimary)
		}
		return true
	}
	return false
}

func isTransientDBError(err error) bool {
	if err == nil || errors.Is(err, store.ErrTerminalConflict) || errors.Is(err, store.ErrMissingHold) {
		return false
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "40001", "40P01", "57P03", "53300":
			return true
		}
		if len(pgErr.Code) == 5 && pgErr.Code[:2] == "08" {
			return true
		}
		return false
	}
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func writeEvent(w http.ResponseWriter, data []byte) error {
	controller := http.NewResponseController(w)
	if err := controller.SetWriteDeadline(time.Now().Add(10 * time.Second)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	defer controller.SetWriteDeadline(time.Time{})
	if _, err := w.Write(append(append([]byte("data: "), data...), '\n', '\n')); err != nil {
		return err
	}
	return controller.Flush()
}
