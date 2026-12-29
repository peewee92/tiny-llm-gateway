package httpapi

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
	"tiny-llm-gateway/internal/config"
	"tiny-llm-gateway/internal/moderation"
	"tiny-llm-gateway/internal/ratelimit"
	"tiny-llm-gateway/internal/store"
	"tiny-llm-gateway/web"
)

func NewDemo(s *store.Store, cache *redis.Client) http.Handler {
	return newDemo(s, cache, "tiny:demo:v1", config.DefaultLimits())
}

func NewDemoWithLimits(s *store.Store, cache *redis.Client, limits config.Limits) http.Handler {
	return newDemo(s, cache, "tiny:demo:v1", limits)
}

func newDemo(s *store.Store, cache *redis.Client, prefix string, limits config.Limits) http.Handler {
	m := &Metrics{}
	limits = normalizeLimits(limits)
	p := &pipeline{store: s, guard: &ratelimit.Guard{Redis: cache, Store: s, Prefix: prefix},
		filter: moderation.FromEnv(), mock: true, primary: demoAttempt, fallback: demoAttempt,
		metrics: m, limits: limits, limiter: newLimiter(limits, m)}
	return newHandler(s, cache, m, limits, prefix, p.serve, p.demoRoutes)
}

func (p *pipeline) demoRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/demo/session", p.createDemo)
	mux.HandleFunc("GET /{$}", asset("text/html; charset=utf-8", web.Index))
	mux.HandleFunc("GET /demo.js", asset("text/javascript; charset=utf-8", web.Script))
	mux.HandleFunc("GET /demo.css", asset("text/css; charset=utf-8", web.CSS))
}

func asset(media string, body []byte) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		h := w.Header()
		h.Set("Content-Type", media)
		h.Set("Content-Security-Policy", "default-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "no-referrer")
		_, _ = w.Write(body)
	}
}

func (p *pipeline) createDemo(w http.ResponseWriter, r *http.Request) {
	scenario := r.URL.Query().Get("scenario")
	purpose := r.URL.Query().Get("purpose")
	if purpose == "" {
		purpose = "demo"
	}
	if r.Header.Get("X-Demo-Session") != "1" ||
		(scenario != "" && scenario != "quota") ||
		(purpose != "demo" && purpose != "joblens") ||
		(purpose == "joblens" && (!p.localConsole || scenario != "")) {
		failure(w, 400, "invalid_request", "无效的演示会话请求。")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
	defer cancel()
	ipHash := ""
	if p.limits.DemoIssueIPLimitOn {
		ipHash = p.limits.ClientIPHash(r.RemoteAddr, r.Header.Values("X-Forwarded-For"))
	}
	reason, retryAfter, err := p.guard.AllowIssue(ctx, p.limits.DemoIssueGlobalRPM, p.limits.DemoIssueIPRPM, ipHash, time.Now())
	if err != nil {
		unavailable(w)
		return
	}
	if reason != "" {
		if reason == "ip" {
			p.metrics.recordDemoIssueIP()
		} else {
			p.metrics.recordDemoIssueGlobal()
		}
		w.Header().Set("Retry-After", strconv.FormatInt(retryAfter, 10))
		msg := "演示站签发会话过多。"
		if reason == "ip" {
			msg = "当前来源签发会话过于频繁，请稍后再试。"
		}
		failureDetails(w, 429, "rate_limited", msg, map[string]string{"reason": reason})
		return
	}
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		unavailable(w)
		return
	}
	token := hex.EncodeToString(raw[:])
	digest := config.KeyHash(token)
	limit, maxAttempts, onQuota, prefix := 20, 2, "fallback_mock", "visitor-"
	if scenario == "quota" {
		limit = 0
	}
	if purpose == "joblens" {
		limit, maxAttempts, onQuota, prefix = 20, 1, "reject", "joblens-session-"
	}
	expiry, err := p.store.CreateDemoWithPolicy(ctx, prefix+digest[:16], digest, limit, maxAttempts, onQuota)
	if err != nil {
		unavailable(w)
		return
	}
	writeJSON(w, 201, map[string]any{
		"token":             token,
		"expires_at":        expiry,
		"purpose":           purpose,
		"max_attempts":      maxAttempts,
		"on_quota_exceeded": onQuota,
	})
}

// The built-in mock never sends the operator's or visitor's input outside
// this process and does not echo it back into the browser.
func demoAttempt(ctx context.Context, d dispatch, emit func([]byte) error) (store.Outcome, error) {
	out := store.Outcome{Status: 200, Usage: &store.Usage{Prompt: 24, Completion: 32}}
	parts := []string{"这是本地模拟回复。", "你可以查看这次调用的请求记录", "和积分流水。"}
	id := "chatcmpl-" + d.RequestID
	if d.Stream {
		for i, text := range parts {
			if err := ctx.Err(); err != nil {
				return store.Outcome{}, err
			}
			delta := map[string]string{"content": text}
			if i == 0 {
				delta["role"] = "assistant"
			}
			data, _ := json.Marshal(map[string]any{"id": id, "object": "chat.completion.chunk", "model": "mock-model",
				"choices": []any{map[string]any{"index": 0, "delta": delta, "finish_reason": nil}}})
			if err := emit(data); err != nil {
				return store.Outcome{}, err
			}
		}
		data := []byte(`{"object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":null}`)
		if err := emit(data); err != nil {
			return store.Outcome{}, err
		}
		if err := emit([]byte(`{"object":"chat.completion.chunk","choices":[],"usage":{"prompt_tokens":24,"completion_tokens":32,"total_tokens":56}}`)); err != nil {
			return store.Outcome{}, err
		}
		return out, nil
	}
	out.Body, _ = json.Marshal(map[string]any{"id": id, "object": "chat.completion", "model": "mock-model",
		"choices": []any{map[string]any{"index": 0, "finish_reason": "stop", "message": map[string]string{"role": "assistant", "content": parts[0] + parts[1] + parts[2]}}},
		"usage":   map[string]int{"prompt_tokens": 24, "completion_tokens": 32, "total_tokens": 56}})
	return out, nil
}
