package httpapi

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"tiny-llm-gateway/internal/config"
	"tiny-llm-gateway/internal/moderation"
	"tiny-llm-gateway/internal/ratelimit"
	"tiny-llm-gateway/internal/store"
	"tiny-llm-gateway/internal/upstream"
)

type api struct {
	store      *store.Store
	auth       authenticator
	guard      *ratelimit.Guard
	limits     config.Limits
	metrics    *Metrics
	now        func() time.Time
	randRead   func([]byte) (int, error)
	readMu     sync.Mutex
	readActive int
	sumActive  int
}

var traceID = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)

func New(s *store.Store, cache *redis.Client) http.Handler {
	return NewWithLimits(s, cache, config.DefaultLimits())
}

func NewWithLimits(s *store.Store, cache *redis.Client, limits config.Limits) http.Handler {
	return newHandler(s, cache, &Metrics{}, limits, "tiny:quota:v1", nil)
}

// NewChat wires an operator-configured upstream. Mock and real accounting
// remain disjoint, and secrets are owned by the upstream clients.
func NewChat(s *store.Store, cache *redis.Client, mock, localConsole bool, primary, fallback *upstream.Client) http.Handler {
	return NewChatWithLimits(s, cache, mock, localConsole, primary, fallback, config.DefaultLimits())
}

func NewChatWithLimits(s *store.Store, cache *redis.Client, mock, localConsole bool, primary, fallback *upstream.Client, limits config.Limits) http.Handler {
	return newChatWithPrefix(s, cache, mock, localConsole, primary, fallback, limits, "tiny:quota:v1")
}

func newLimiter(limits config.Limits, m *Metrics) *ratelimit.Limiter {
	lim := ratelimit.NewLimiter(ratelimit.ConcurrencyConfig{
		GlobalMax:        limits.ChatGlobalMax,
		DemoKeyMax:       limits.ChatDemoKeyMax,
		KeyMax:           limits.ChatKeyMax,
		QueueCapacity:    limits.ChatQueueCapacity,
		QueueMaxWait:     time.Duration(limits.ChatQueueMaxWaitMS) * time.Millisecond,
		QueueAllowedKeys: limits.ChatQueueAllowedKeys,
	})
	if m != nil {
		lim.OnWait = func(delta int64) { m.chatQueueWaiting.Add(delta) }
	}
	return lim
}

func newChatWithPrefix(s *store.Store, cache *redis.Client, mock, localConsole bool, primary, fallback *upstream.Client, limits config.Limits, prefix string) http.Handler {
	limits = normalizeLimits(limits)
	makeBreaker := func() *upstream.Breaker {
		return upstream.NewBreaker(upstream.BreakerConfig{
			Enabled:          limits.CircuitBreakerEnabled,
			FailureThreshold: limits.CircuitBreakerThreshold,
			Cooldown:         time.Duration(limits.CircuitBreakerCooldownMS) * time.Millisecond,
		})
	}
	return newChatWithBreakers(s, cache, mock, localConsole, primary, fallback, limits, prefix, makeBreaker(), makeBreaker())
}

func newChatWithBreakers(s *store.Store, cache *redis.Client, mock, localConsole bool, primary, fallback *upstream.Client, limits config.Limits, prefix string, primaryBreaker, fallbackBreaker *upstream.Breaker) http.Handler {
	m := &Metrics{}
	limits = normalizeLimits(limits)
	p := &pipeline{store: s, guard: &ratelimit.Guard{Redis: cache, Store: s, Prefix: prefix},
		filter: moderation.FromEnv(), mock: mock, localConsole: mock && localConsole,
		primary: remoteAttempt(primary), fallback: remoteAttempt(fallback),
		primaryBreaker: primaryBreaker, fallbackBreaker: fallbackBreaker,
		metrics: m, limits: limits, limiter: newLimiter(limits, m)}
	if mock && localConsole {
		send := p.primary
		p.primary = func(ctx context.Context, d dispatch, emit func([]byte) error) (store.Outcome, error) {
			if d.Degraded {
				return demoAttempt(ctx, d, emit)
			}
			return send(ctx, d, emit)
		}
		return newHandler(s, cache, m, limits, prefix, p.serve, p.demoRoutes)
	}
	return newHandler(s, cache, m, limits, prefix, p.serve)
}

func remoteAttempt(client *upstream.Client) attempt {
	if client == nil {
		return nil
	}
	return func(ctx context.Context, d dispatch, emit func([]byte) error) (store.Outcome, error) {
		out := store.Outcome{Status: 200}
		var usage *upstream.Usage
		var err error
		if d.Stream {
			usage, err = client.Stream(ctx, d.Body, emit)
		} else {
			var reply upstream.Reply
			reply, err = client.Complete(ctx, d.Body)
			out.Body, usage = reply.Body, reply.Usage
		}
		if usage != nil {
			out.Usage = &store.Usage{Prompt: usage.Prompt, Completion: usage.Completion}
		}
		return out, err
	}
}

func normalizeLimits(limits config.Limits) config.Limits {
	d := config.DefaultLimits()
	if limits.DemoIssueGlobalRPM <= 0 {
		limits.DemoIssueGlobalRPM = d.DemoIssueGlobalRPM
	}
	if limits.DemoIssueIPRPM <= 0 {
		limits.DemoIssueIPRPM = d.DemoIssueIPRPM
	}
	if limits.GlobalChatRPM <= 0 {
		limits.GlobalChatRPM = d.GlobalChatRPM
	}
	if limits.GlobalReadRPM <= 0 {
		limits.GlobalReadRPM = d.GlobalReadRPM
	}
	if limits.KeyReadRPM <= 0 {
		limits.KeyReadRPM = d.KeyReadRPM
	}
	if limits.GlobalSummaryRPM <= 0 {
		limits.GlobalSummaryRPM = d.GlobalSummaryRPM
	}
	if limits.KeySummaryRPM <= 0 {
		limits.KeySummaryRPM = d.KeySummaryRPM
	}
	if limits.AuthMaxInflight <= 0 {
		limits.AuthMaxInflight = d.AuthMaxInflight
	}
	if limits.AuthMaxMissInflight <= 0 {
		limits.AuthMaxMissInflight = d.AuthMaxMissInflight
	}
	if limits.ReadMaxInflight <= 0 {
		limits.ReadMaxInflight = d.ReadMaxInflight
	}
	if limits.SummaryMaxInflight <= 0 || limits.SummaryMaxInflight > limits.ReadMaxInflight {
		limits.SummaryMaxInflight = min(d.SummaryMaxInflight, limits.ReadMaxInflight)
	}
	if limits.ChatGlobalMax <= 0 {
		limits.ChatGlobalMax = d.ChatGlobalMax
	}
	if limits.ChatDemoKeyMax <= 0 {
		limits.ChatDemoKeyMax = d.ChatDemoKeyMax
	}
	if limits.ChatKeyMax <= 0 {
		limits.ChatKeyMax = d.ChatKeyMax
	}
	if limits.ChatQueueCapacity < 0 {
		limits.ChatQueueCapacity = 0
	}
	if limits.ChatQueueMaxWaitMS <= 0 {
		limits.ChatQueueMaxWaitMS = d.ChatQueueMaxWaitMS
	}
	if limits.UpstreamMaxIdleConns <= 0 {
		limits.UpstreamMaxIdleConns = d.UpstreamMaxIdleConns
	}
	if limits.CircuitBreakerThreshold <= 0 {
		limits.CircuitBreakerThreshold = d.CircuitBreakerThreshold
	}
	if limits.CircuitBreakerCooldownMS <= 0 {
		limits.CircuitBreakerCooldownMS = d.CircuitBreakerCooldownMS
	}
	return limits
}

// The chat route is installed only when an upstream has been supplied.
func newHandler(s *store.Store, cache *redis.Client, metrics *Metrics, limits config.Limits, prefix string, chat protectedHandler, extra ...func(*http.ServeMux)) http.Handler {
	if metrics == nil {
		metrics = &Metrics{}
	}
	if prefix == "" {
		prefix = "tiny:quota:v1"
	}
	limits = normalizeLimits(limits)
	a := &api{
		store:    s,
		auth:     newAuthenticator(cache, s.LookupKey, limits.AuthMaxInflight, limits.AuthMaxMissInflight),
		guard:    &ratelimit.Guard{Redis: cache, Store: s, Prefix: prefix},
		limits:   limits,
		metrics:  metrics,
		now:      time.Now,
		randRead: rand.Read,
	}
	return newHandlerWithAPI(a, chat, extra...)
}

func newHandlerWithAPI(a *api, chat protectedHandler, extra ...func(*http.ServeMux)) http.Handler {
	if a.now == nil {
		a.now = time.Now
	}
	if a.randRead == nil {
		a.randRead = rand.Read
	}
	mux := http.NewServeMux()
	get := func(path string, handle http.HandlerFunc) {
		mux.HandleFunc("GET "+path, handle)
		mux.HandleFunc(path, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Allow", "GET, HEAD")
			failure(w, 405, "method_not_allowed", "该接口不支持此请求方式。")
		})
	}
	get("/healthz", healthy)
	get("/readyz", a.ready)
	get("/v1/requests", a.authorized(a.readGuarded(false, listHandlerFor(a, a.store.Requests))))
	get("/v1/credits/ledger", a.authorized(a.readGuarded(false, listHandlerFor(a, a.store.Ledger))))
	get("/v1/credits/balance", a.authorized(a.readGuarded(false, a.balance)))
	get("/v1/usage/summary", a.authorized(a.readGuarded(true, a.summary)))
	if chat != nil {
		mux.HandleFunc("POST /v1/chat/completions", a.authorized(chat))
	}
	for _, register := range extra {
		register(mux)
	}
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		failure(w, 404, "not_found", "接口不存在。")
	})
	return ObservedHandler{
		Metrics: a.metrics,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			id := r.Header.Get("X-Request-Id")
			if !traceID.MatchString(id) {
				var buf [16]byte
				if _, err := a.randRead(buf[:]); err != nil {
					a.metrics.recordRequestIDFailure()
					unavailable(w)
					return
				}
				id = hex.EncodeToString(buf[:])
			}
			w.Header().Set("X-Request-Id", id)
			w.Header().Set("Cache-Control", "no-store")
			mux.ServeHTTP(w, r)
		}),
	}
}

func (a *api) acquireReadSlot(summary bool) bool {
	a.readMu.Lock()
	defer a.readMu.Unlock()
	if a.readActive >= a.limits.ReadMaxInflight {
		return false
	}
	if summary && a.sumActive >= a.limits.SummaryMaxInflight {
		return false
	}
	a.readActive++
	if summary {
		a.sumActive++
	}
	return true
}

func (a *api) releaseReadSlot(summary bool) {
	a.readMu.Lock()
	a.readActive--
	if summary {
		a.sumActive--
	}
	a.readMu.Unlock()
}

func (a *api) readGuarded(isSummary bool, next protectedHandler) protectedHandler {
	return func(w http.ResponseWriter, r *http.Request, key store.Key) {
		if !a.acquireReadSlot(isSummary) {
			a.metrics.recordReadRejected("concurrency")
			w.Header().Set("Retry-After", "1")
			failureDetails(w, 429, "rate_limited", "查询请求过于繁忙，请稍后重试。", map[string]string{"reason": "concurrency"})
			return
		}
		defer a.releaseReadSlot(isSummary)
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		reason, retryAfter, err := a.guard.AllowRead(
			ctx, key.ID, isSummary,
			a.limits.GlobalReadRPM, a.limits.KeyReadRPM,
			a.limits.GlobalSummaryRPM, a.limits.KeySummaryRPM,
			a.now(),
		)
		cancel()
		if err != nil {
			a.metrics.recordReadRejected("unavailable")
			unavailable(w)
			return
		}
		if reason != "" {
			a.metrics.recordReadRejected(reason)
			w.Header().Set("Retry-After", strconv.FormatInt(retryAfter, 10))
			failureDetails(w, 429, "rate_limited", "查询请求过于频繁，请稍后重试。", map[string]string{"reason": reason})
			return
		}
		next(w, r, key)
	}
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func failure(w http.ResponseWriter, status int, code, message string) {
	failureDetails(w, status, code, message, nil)
}

func failureDetails(w http.ResponseWriter, status int, code, message string, details map[string]string) {
	if details == nil {
		details = map[string]string{}
	}
	writeJSON(w, status, map[string]any{"error": map[string]any{
		"code": code, "message": message, "request_id": w.Header().Get("X-Request-Id"), "details": details,
	}})
}

func unavailable(w http.ResponseWriter) {
	failure(w, 503, "service_unavailable", "依赖服务不可用，请稍后重试。")
}

func healthy(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, 200, map[string]string{"status": "ok"})
}

func (a *api) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if a.store.DB.PingContext(ctx) != nil || a.auth.redis.Ping(ctx).Err() != nil {
		unavailable(w)
		return
	}
	healthy(w, r)
}

type protectedHandler func(http.ResponseWriter, *http.Request, store.Key)

func (a *api) authorized(next protectedHandler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		key, err := a.auth.authenticate(ctx, r.Header)
		if errors.Is(err, errAuthBusy) {
			a.metrics.recordAuthRejected(http.StatusTooManyRequests)
			w.Header().Set("Retry-After", "1")
			failureDetails(w, 429, "rate_limited", "鉴权服务繁忙，请稍后重试。", map[string]string{"reason": "concurrency"})
			return
		}
		if errors.Is(err, sql.ErrNoRows) {
			a.metrics.recordAuthRejected(http.StatusUnauthorized)
			w.Header().Set("WWW-Authenticate", "Bearer")
			failure(w, 401, "unauthorized", "虚拟密钥无效或已停用。")
			return
		}
		if err != nil {
			a.metrics.recordAuthRejected(http.StatusServiceUnavailable)
			unavailable(w)
			return
		}
		next(w, r, key)
	}
}
