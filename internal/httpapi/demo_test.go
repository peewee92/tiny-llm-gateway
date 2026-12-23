package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"tiny-llm-gateway/internal/config"
	"tiny-llm-gateway/internal/store"
)

func TestDemoSessions(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	s, cache := dependencies(t, ctx)
	hash := func() string { return config.KeyHash(randomID(t)) }
	if err := s.Init(ctx, config.SeedHashes{Demo: hash(), EvalV1: hash(), EvalV2: hash()}); err != nil {
		t.Fatal(err)
	}
	h := newDemo(s, cache, "test:"+randomID(t))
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
