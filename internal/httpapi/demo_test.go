package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"tiny-llm-gateway/internal/config"
	"tiny-llm-gateway/internal/store"
	"tiny-llm-gateway/internal/upstream"
)

func TestLoopbackMockConsole(t *testing.T) {
	ctx := testContext(t)
	s, cache := dependencies(t, ctx)
	must(t, s.Init(ctx, testSeeds(t)))
	var calls atomic.Int32
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "" {
			t.Error("unexpected mock request path or leaked credential")
		}
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"mock"}}],"usage":{"prompt_tokens":900,"completion_tokens":101}}`))
	}))
	defer receiver.Close()
	client, err := upstream.NewLocal(receiver.URL+"/v1", time.Second)
	must(t, err)
	request := func(h http.Handler, method, path, token string, want int) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(method, path, strings.NewReader(sample)).WithContext(ctx)
		r.Header.Set("X-Demo-Session", "1")
		if token != "" {
			r.Header.Set("Authorization", "Bearer "+token)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s %s: got %d, want %d (%s)", method, path, w.Code, want, w.Body)
		}
		return w
	}
	for _, h := range []http.Handler{NewChat(s, cache, true, false, client, nil), NewChat(s, cache, false, true, client, nil)} {
		request(h, "GET", "/", "", 404)
		request(h, "POST", "/v1/demo/session", "", 404)
	}
	h := newChatWithPrefix(s, cache, true, true, client, nil, config.DefaultLimits(), "test:console:"+randomID(t))
	request(h, "GET", "/", "", 200)
	session := func(query string) string {
		w := request(h, "POST", "/v1/demo/session"+query, "", 201)
		var reply struct{ Token string }
		must(t, json.Unmarshal(w.Body.Bytes(), &reply))
		if len(reply.Token) != 64 {
			t.Fatal("invalid temporary credential")
		}
		t.Cleanup(func() { cache.Del(context.Background(), authPrefix+config.KeyHash(reply.Token)) })
		return reply.Token
	}
	token := session("")
	w := request(h, "POST", "/v1/chat/completions", token, 200)
	if w.Header().Get("X-Gateway-Upstream") != "mock-primary" || w.Header().Get("X-Credits-Remaining") != "98" {
		t.Fatal("the local mock call must settle at 98")
	}
	ledger := request(h, "GET", "/v1/credits/ledger", token, 200).Body.String()
	if !strings.Contains(ledger, `"delta":-5`) || !strings.Contains(ledger, `"delta":3`) {
		t.Fatal("missing hold or settlement", ledger)
	}
	w = request(h, "POST", "/v1/chat/completions", session("?scenario=quota"), 200)
	if w.Header().Get("X-Gateway-Degraded") != "quota_fallback_mock" || calls.Load() != 1 {
		t.Fatal("quota fallback must not call the configured mock")
	}
}

func TestDemoSessions(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	s, cache := dependencies(t, ctx)
	hash := func() string { return config.KeyHash(randomID(t)) }
	if err := s.Init(ctx, config.SeedHashes{Demo: hash(), EvalV1: hash(), EvalV2: hash()}); err != nil {
		t.Fatal(err)
	}
	h := newDemo(s, cache, "test:"+randomID(t), config.DefaultLimits())
	send := func(handler http.Handler, path, bearer, issue string, want int) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest("POST", path, strings.NewReader(`{"model":"mock-model","messages":[{"role":"user","content":"hello"}]}`))
		r.Header.Set("Content-Type", "application/json")
		if bearer != "" {
			r.Header.Set("Authorization", "Bearer "+bearer)
		}
		if issue != "" {
			r.Header.Set("X-Demo-Session", issue)
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s got %d (%s); want %d", path, w.Code, w.Body, want)
		}
		return w
	}
	issue := func(suffix string) string {
		t.Helper()
		w := send(h, "/v1/demo/session"+suffix, "", "1", 201)
		var reply struct {
			Token   string
			Expires time.Time `json:"expires_at"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &reply); err != nil || len(reply.Token) != 64 ||
			time.Until(reply.Expires) < 29*time.Minute || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatal("invalid session response")
		}
		t.Cleanup(func() { cache.Del(context.Background(), authPrefix+config.KeyHash(reply.Token)) })
		return reply.Token
	}
	send(New(s, cache), "/v1/demo/session", "", "1", 404)
	send(h, "/v1/demo/session", "", "", 400)
	a, b, zero := issue(""), issue(""), issue("?scenario=quota")
	if a == b || b == zero || zero == a {
		t.Fatal("duplicate session credential")
	}
	const chat = "/v1/chat/completions"
	if w := send(h, chat, a, "", 200); w.Header().Get("X-Credits-Remaining") != "99" {
		t.Fatal("ordinary call must settle at 99")
	}
	if w := send(h, chat, zero, "", 200); w.Header().Get("X-Credits-Remaining") != "100" ||
		w.Header().Get("X-Gateway-Degraded") != "quota_fallback_mock" {
		t.Fatal("zero-quota session must use free degradation")
	}
	for _, token := range []string{b, zero} {
		if data := get(t, h, "/v1/credits/ledger", token, 200); !strings.Contains(data, `"items":[]`) {
			t.Fatal("other session must not share credit ledger", data)
		}
	}
	if data := get(t, h, "/v1/requests", b, 200); !strings.Contains(data, `"items":[]`) {
		t.Fatal("other session must not share request logs", data)
	}
	key, err := s.LookupKey(ctx, config.KeyHash(a))
	if err != nil {
		t.Fatal(err)
	}
	expired := time.Now().Add(-6 * time.Minute)
	key.ExpiresAt = &expired
	data, err := json.Marshal(key)
	if err != nil {
		t.Fatal(err)
	}
	if err := cache.Set(ctx, authPrefix+config.KeyHash(a), data, time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	execSQL(t, ctx, s.DB, "UPDATE api_keys SET expires_at=$2 WHERE id=$1", key.ID, expired)
	get(t, h, "/v1/usage/summary", a, 401)
	pendingKey, err := s.LookupKey(ctx, config.KeyHash(b))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Claim(ctx, store.Request{KeyID: pendingKey.ID, ID: randomID(t), Model: "mock-model"}); err != nil {
		t.Fatal(err)
	}
	execSQL(t, ctx, s.DB, "UPDATE api_keys SET expires_at=$2 WHERE id=$1", pendingKey.ID, expired)
	if err := s.PurgeDemo(ctx); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := s.DB.QueryRowContext(ctx, "SELECT count(*) FROM api_keys WHERE id IN ($1,$2)", key.ID, pendingKey.ID).Scan(&count); err != nil || count != 1 {
		t.Fatalf("expected cleanup to retain only the pending visitor: count=%d err=%v", count, err)
	}
}

func TestJobLensSingleAttemptSession(t *testing.T) {
	ctx := testContext(t)
	s, cache := dependencies(t, ctx)
	must(t, s.Init(ctx, testSeeds(t)))

	var primaryCalls, fallbackCalls atomic.Int32
	primaryFail := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		primaryCalls.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer primaryFail.Close()
	fallbackOK := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fallbackCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"fb"}}],"usage":{"prompt_tokens":10,"completion_tokens":20}}`))
	}))
	defer fallbackOK.Close()

	pClient, err := upstream.NewLocal(primaryFail.URL+"/v1", time.Second)
	must(t, err)
	fClient, err := upstream.NewLocal(fallbackOK.URL+"/v1", time.Second)
	must(t, err)

	// Built-in public demo must reject purpose=joblens; real mode has no route (404).
	pub := newDemo(s, cache, "test:pub:"+randomID(t), config.DefaultLimits())
	req := httptest.NewRequest(http.MethodPost, "/v1/demo/session?purpose=joblens", nil).WithContext(ctx)
	req.Header.Set("X-Demo-Session", "1")
	w := httptest.NewRecorder()
	pub.ServeHTTP(w, req)
	if w.Code != 400 {
		t.Fatalf("public demo must reject purpose=joblens, got %d", w.Code)
	}
	real := newChatWithPrefix(s, cache, false, true, pClient, fClient, config.DefaultLimits(), "test:real:"+randomID(t))
	req = httptest.NewRequest(http.MethodPost, "/v1/demo/session?purpose=joblens", nil).WithContext(ctx)
	req.Header.Set("X-Demo-Session", "1")
	w = httptest.NewRecorder()
	real.ServeHTTP(w, req)
	if w.Code != 404 {
		t.Fatalf("real mode must not expose demo session route, got %d", w.Code)
	}

	// Loopback local mock console supports purpose=joblens with max_attempts=1, reject on quota.
	limits := config.DefaultLimits()
	limits.DemoIssueIPRPM = 20
	h := newChatWithPrefix(s, cache, true, true, pClient, fClient, limits, "test:jl:"+randomID(t))
	issue := func(query string, want int) map[string]any {
		r := httptest.NewRequest(http.MethodPost, "/v1/demo/session"+query, nil).WithContext(ctx)
		r.Header.Set("X-Demo-Session", "1")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, r)
		if rec.Code != want {
			t.Fatalf("POST /v1/demo/session%s: got %d (%s), want %d", query, rec.Code, rec.Body, want)
		}
		var out map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &out)
		return out
	}
	issue("?purpose=joblens&scenario=quota", 400)
	issue("?purpose=unknown", 400)
	jl := issue("?purpose=joblens", 201)
	if jl["purpose"] != "joblens" || jl["max_attempts"] != float64(1) || jl["on_quota_exceeded"] != "reject" {
		t.Fatalf("unexpected joblens session policy: %+v", jl)
	}
	jlTok := jl["token"].(string)
	t.Cleanup(func() { cache.Del(context.Background(), authPrefix+config.KeyHash(jlTok)) })

	// Fault injection headers must be blocked on joblens session.
	rInj := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(sample)).WithContext(ctx)
	rInj.Header.Set("Authorization", "Bearer "+jlTok)
	rInj.Header.Set("X-Mock-Scenario", "primary_503")
	wInj := httptest.NewRecorder()
	h.ServeHTTP(wInj, rInj)
	if wInj.Code != 400 || primaryCalls.Load() != 0 || fallbackCalls.Load() != 0 {
		t.Fatalf("fault injection must be rejected with 0 calls: code=%d p=%d f=%d", wInj.Code, primaryCalls.Load(), fallbackCalls.Load())
	}

	// Primary 503 on joblens session: primary=1, fallback=0, full refund (balance stays 100).
	rCall := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(sample)).WithContext(ctx)
	rCall.Header.Set("Authorization", "Bearer "+jlTok)
	wCall := httptest.NewRecorder()
	h.ServeHTTP(wCall, rCall)
	if wCall.Code != 502 || primaryCalls.Load() != 1 || fallbackCalls.Load() != 0 || wCall.Header().Get("X-Credits-Remaining") != "100" {
		t.Fatalf("joblens primary fail: code=%d p=%d f=%d bal=%s", wCall.Code, primaryCalls.Load(), fallbackCalls.Load(), wCall.Header().Get("X-Credits-Remaining"))
	}

	// Ordinary demo session still fails over to fallback (primary +1, fallback +1).
	ord := issue("", 201)
	ordTok := ord["token"].(string)
	t.Cleanup(func() { cache.Del(context.Background(), authPrefix+config.KeyHash(ordTok)) })
	rOrd := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(sample)).WithContext(ctx)
	rOrd.Header.Set("Authorization", "Bearer "+ordTok)
	wOrd := httptest.NewRecorder()
	h.ServeHTTP(wOrd, rOrd)
	if wOrd.Code != 200 || primaryCalls.Load() != 2 || fallbackCalls.Load() != 1 || wOrd.Header().Get("X-Gateway-Attempts") != "2" {
		t.Fatalf("ordinary failover broken: code=%d p=%d f=%d att=%s", wOrd.Code, primaryCalls.Load(), fallbackCalls.Load(), wOrd.Header().Get("X-Gateway-Attempts"))
	}
	// Session isolation: ordinary session cannot see JobLens session ledger/requests.
	if data := get(t, h, "/v1/requests", ordTok, 200); strings.Count(data, `"request_id"`) != 1 {
		t.Fatalf("cross-session request visibility leak: %s", data)
	}
}
