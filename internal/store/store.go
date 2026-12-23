package store

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"io/fs"
	"time"

	"github.com/pressly/goose/v3"

	"tiny-llm-gateway/internal/config"
)

//go:embed migrations/*.sql
var migrations embed.FS

type Store struct {
	DB *sql.DB
}

func (s *Store) Init(ctx context.Context, seeds config.SeedHashes) error {
	files, err := fs.Sub(migrations, "migrations")
	if err != nil {
		return err
	}
	provider, err := goose.NewProvider(goose.DialectPostgres, s.DB, files, goose.WithDisableVersioning(true))
	if err != nil {
		return err
	}
	if _, err := provider.Up(ctx); err != nil {
		return err
	}

	// Only insert missing keys. Do not rotate a key or restore spent credits on restart.
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `
        INSERT INTO api_keys (name, key_hash, rpm_limit, daily_quota_limit, on_quota_exceeded, credit_balance, max_attempts)
        VALUES ('joblens-public-demo', $1, 5, 20, 'fallback_mock', 100, 2),
               ('joblens-eval-v1', $2, 60, NULL, 'reject', 10000, 1),
               ('joblens-eval-v2', $3, 60, NULL, 'reject', 10000, 1)
        ON CONFLICT (name) DO NOTHING`, seeds.Demo, seeds.EvalV1, seeds.EvalV2)
	if err != nil {
		return err
	}
	var count int
	err = tx.QueryRowContext(ctx, `SELECT count(*) FROM api_keys WHERE
        (name = 'joblens-public-demo' AND key_hash = $1) OR
        (name = 'joblens-eval-v1' AND key_hash = $2) OR
        (name = 'joblens-eval-v2' AND key_hash = $3)`, seeds.Demo, seeds.EvalV1, seeds.EvalV2).Scan(&count)
	if err != nil {
		return err
	}
	if count != 3 {
		return errors.New("configured seed keys do not match stored keys")
	}
	return tx.Commit()
}

// Key contains only the short-lived authorization policy, never a balance or a token.
type Key struct {
	ExpiresAt       *time.Time `json:"expires_at,omitempty"`
	ID              int64      `json:"id"`
	MaxAttempts     int        `json:"max_attempts"`
	RPMLimit        int        `json:"rpm_limit"`
	DailyQuotaLimit *int       `json:"daily_quota_limit"`
	OnQuotaExceeded string     `json:"on_quota_exceeded"`
}

func (s *Store) LookupKey(ctx context.Context, digest string) (Key, error) {
	var key Key
	err := s.DB.QueryRowContext(ctx, `SELECT id, rpm_limit, daily_quota_limit, on_quota_exceeded, max_attempts, expires_at
        FROM api_keys WHERE key_hash = $1 AND enabled AND (expires_at IS NULL OR expires_at>now())`, digest).
		Scan(&key.ID, &key.RPMLimit, &key.DailyQuotaLimit, &key.OnQuotaExceeded, &key.MaxAttempts, &key.ExpiresAt)
	return key, err
}
