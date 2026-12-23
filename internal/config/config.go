package config

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
)

type Config struct {
	DatabaseURL string
	RedisURL    string
	Seeds       SeedHashes
}

type SeedHashes struct {
	Demo, EvalV1, EvalV2 string
}

func KeyHash(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

func Load() (Config, error) {
	cfg := Config{DatabaseURL: os.Getenv("DATABASE_URL"), RedisURL: os.Getenv("REDIS_URL")}
	if cfg.DatabaseURL == "" || cfg.RedisURL == "" {
		return Config{}, errors.New("DATABASE_URL and REDIS_URL are required")
	}
	seen := make(map[string]bool)
	for _, field := range []struct {
		name string
		hash *string
	}{
		{"SEED_DEMO_KEY", &cfg.Seeds.Demo},
		{"SEED_EVAL_V1_KEY", &cfg.Seeds.EvalV1},
		{"SEED_EVAL_V2_KEY", &cfg.Seeds.EvalV2},
	} {
		token := os.Getenv(field.name)
		if token == "" || strings.ContainsAny(token, " \t\r\n") || len(token) > 1024 {
			return Config{}, fmt.Errorf("%s must be a nonempty bearer token of at most 1024 bytes", field.name)
		}
		digest := KeyHash(token)
		if seen[digest] {
			return Config{}, errors.New("seed keys must be distinct")
		}
		seen[digest] = true
		*field.hash = digest
	}
	return cfg, nil
}
