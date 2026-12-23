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
