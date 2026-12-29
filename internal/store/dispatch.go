package store

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

var ErrDispatchDenied = errors.New("dispatch not permitted")

// Actual attempts, not request start times, determine the UTC day. The
// second attempt can cross midnight. Free demonstrations never count.
const dailyUsage = `SELECT
    count(*) FILTER (WHERE first_sent_at >= $2 AND first_sent_at < $3) +
    count(*) FILTER (WHERE second_sent_at >= $2 AND second_sent_at < $3)
    FROM request_logs WHERE api_key_id=$1 AND
        ((first_sent_at >= $2 AND first_sent_at < $3) OR
         (second_sent_at >= $2 AND second_sent_at < $3)) AND
        CASE WHEN $4 THEN upstream_used IN ('mock-primary','mock-fallback')
             ELSE upstream_used IN ('primary','fallback') END`

func (s *Store) DayUsage(ctx context.Context, keyID int64, day time.Time, mock bool) (int64, error) {
	var used int64
	err := s.DB.QueryRowContext(ctx, dailyUsage, keyID, day, day.Add(24*time.Hour), mock).Scan(&used)
	return used, err
}

// MarkDispatch commits the point of no automatic return before the callback.
// A lost Redis key cannot grant extra attempts: serialized DB accounting
// checks the policy again, independently of the cache and its reservations.
func (s *Store) MarkDispatch(ctx context.Context, keyID int64, id string, attempt int, at time.Time, mock, free bool) error {
	return s.markDispatch(ctx, keyID, id, attempt, at, mock, free, false)
}

// MarkDispatchDirectFallback records a single attempt routed directly to the
// fallback upstream when the primary circuit breaker is open. It re-verifies
// under row lock that the key allows at least two attempts and has daily quota
// remaining; subsequent attempt=2 transitions are denied because upstream_used
// is already fallback/mock-fallback.
func (s *Store) MarkDispatchDirectFallback(ctx context.Context, keyID int64, id string, at time.Time, mock bool) error {
	return s.markDispatch(ctx, keyID, id, 1, at, mock, false, true)
}

func (s *Store) markDispatch(ctx context.Context, keyID int64, id string, attempt int, at time.Time, mock, free, directFallback bool) error {
	if attempt < 1 || attempt > 2 || (free && (!mock || attempt != 1 || directFallback)) || (directFallback && attempt != 1) {
		return ErrDispatchDenied
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var limit sql.NullInt64
	var policy string
	var maxAttempts int
	err = tx.QueryRowContext(ctx, `SELECT daily_quota_limit,on_quota_exceeded,max_attempts
        FROM api_keys WHERE id=$1 AND enabled AND (expires_at IS NULL OR expires_at>now()) FOR UPDATE`, keyID).Scan(&limit, &policy, &maxAttempts)
	if err != nil {
		return err
	}
	if attempt > maxAttempts || (directFallback && maxAttempts < 2) || (free && (policy != "fallback_mock" || !limit.Valid)) {
		return ErrDispatchDenied
	}
	if limit.Valid && !free {
		day := at.UTC().Truncate(24 * time.Hour)
		var used int64
		if err = tx.QueryRowContext(ctx, dailyUsage, keyID, day, day.Add(24*time.Hour), mock).Scan(&used); err != nil {
			return err
		}
		if used >= limit.Int64 {
			return ErrDispatchDenied
		}
	}
	upstream := "primary"
	primary := upstream
	if attempt == 2 || directFallback {
		upstream = "fallback"
	}
	if mock {
		upstream = "mock-" + upstream
		primary = "mock-" + primary
	}
	if free {
		upstream = "mock-degraded"
	}
	res, err := tx.ExecContext(ctx, `UPDATE request_logs SET attempts=$3,upstream_used=$4,
        first_sent_at=CASE WHEN $3=1 THEN $5 ELSE first_sent_at END,
        second_sent_at=CASE WHEN $3=2 THEN $5 ELSE second_sent_at END
        WHERE api_key_id=$1 AND request_id=$2 AND status_code IS NULL AND attempts=$3-1
        AND ($3=1 OR upstream_used=$6)`, keyID, id, attempt, upstream, at, primary)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		return ErrDispatchDenied
	}
	return tx.Commit()
}
