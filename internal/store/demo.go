package store

import (
	"context"
	"time"
)

func (s *Store) CreateDemo(ctx context.Context, name, hash string, limit int) (time.Time, error) {
	return s.CreateDemoWithPolicy(ctx, name, hash, limit, 2, "fallback_mock")
}

func (s *Store) CreateDemoWithPolicy(ctx context.Context, name, hash string, limit, maxAttempts int, onQuota string) (time.Time, error) {
	var expiry time.Time
	err := s.DB.QueryRowContext(ctx, `INSERT INTO api_keys
   (name,key_hash,rpm_limit,daily_quota_limit,on_quota_exceeded,credit_balance,max_attempts,expires_at)
   VALUES ($1,$2,5,$3,$4,100,$5,now()+interval '30 minutes')
   RETURNING expires_at`, name, hash, limit, onQuota, maxAttempts).Scan(&expiry)
	return expiry, err
}

// Only reap idle expired visitors. Retain a grace period for requests
// already admitted before expiration. The server is the only reaper.
func (s *Store) PurgeDemo(ctx context.Context) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT id FROM api_keys k
   WHERE expires_at <= now()-interval '5 minutes'
   AND NOT EXISTS(SELECT 1 FROM request_logs r WHERE r.api_key_id=k.id AND r.status_code IS NULL)
   ORDER BY expires_at LIMIT 100 FOR UPDATE`)
	if err != nil {
		return err
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(ids) == 0 {
		return tx.Commit()
	}
	for _, q := range []string{
		"DELETE FROM credit_ledger WHERE api_key_id=ANY($1)",
		"DELETE FROM request_logs WHERE api_key_id=ANY($1)",
		"DELETE FROM api_keys WHERE id=ANY($1)",
	} {
		if _, err := tx.ExecContext(ctx, q, ids); err != nil {
			return err
		}
	}
	return tx.Commit()
}
