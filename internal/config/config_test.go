package config

import (
	"strings"
	"testing"
)

func TestLoad(t *testing.T) {
	t.Setenv("DATABASE_URL", "test")
	t.Setenv("REDIS_URL", "test")
	t.Setenv("SEED_DEMO_KEY", "test-demo")
	t.Setenv("SEED_EVAL_V1_KEY", "test-eval1")
	t.Setenv("SEED_EVAL_V2_KEY", "test-eval2")
	c, err := Load()
	if err != nil || len(c.Seeds.Demo) != 64 || c.Seeds.Demo != KeyHash("test-demo") {
		t.Fatal("invalid seed configuration", err)
	}
	for _, bad := range []string{"", "test-demo", "abc def", strings.Repeat("a", 1025)} {
		t.Setenv("SEED_EVAL_V1_KEY", bad)
		if _, err := Load(); err == nil {
			t.Error("accepted an invalid seed")
		}
	}
}

func TestLimitsAndClientIPHash(t *testing.T) {
	t.Setenv("SUMMARY_MAX_INFLIGHT", "5")
	t.Setenv("READ_MAX_INFLIGHT", "4")
	if _, err := LoadLimits(); err == nil {
		t.Fatal("summary inflight must not exceed read inflight")
	}
	t.Setenv("SUMMARY_MAX_INFLIGHT", "2")
	t.Setenv("TRUSTED_PROXY_HOPS", "1")
	t.Setenv("TRUSTED_PROXY_CIDRS", "")
	if _, err := LoadLimits(); err == nil {
		t.Fatal("hops without CIDRs must fail")
	}
	t.Setenv("TRUSTED_PROXY_CIDRS", "10.0.0.0/8")
	l, err := LoadLimits()
	if err != nil {
		t.Fatal(err)
	}
	// Untrusted peer forging XFF must resolve to peer IP hash, never XFF.
	direct := l.ClientIPHash("203.0.113.5:5555", nil)
	forged := l.ClientIPHash("203.0.113.5:5555", []string{"198.51.100.99"})
	if direct == "" || direct != forged || strings.Contains(direct, "203.0.113.5") {
		t.Fatalf("forged XFF must be ignored and raw IP never exposed: direct=%q forged=%q", direct, forged)
	}
	// Trusted proxy peels exactly 1 hop from the right.
	viaProxy := l.ClientIPHash("10.1.2.3:443", []string{"192.0.2.1, 198.51.100.7"})
	expected := KeyHash("ip:198.51.100.7")
	if viaProxy != expected {
		t.Fatalf("trusted proxy hop mismatch: got %q want %q", viaProxy, expected)
	}
	// Malformed or short XFF from trusted proxy fails safe to "" (global only).
	if got := l.ClientIPHash("10.1.2.3:443", []string{"not-an-ip"}); got != "" {
		t.Fatalf("expected empty hash for malformed XFF, got %q", got)
	}
	if got := l.ClientIPHash("10.1.2.3:443", nil); got != "" {
		t.Fatalf("expected empty hash for missing XFF from trusted proxy, got %q", got)
	}
}
