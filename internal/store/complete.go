package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
)

type Outcome struct {
	Status    int
	Code      string
	LatencyMS int64
	Usage     *Usage
	Body      json.RawMessage
}

// Complete is the only path from processing to a terminal request. There is
// no network callback inside this transaction, including during recovery.
func (s *Store) Complete(ctx context.Context, keyID int64, id string, out Outcome) (Settlement, error) {
	var e Settlement
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return e, err
	}
	defer tx.Rollback()
	var previous sql.NullInt64
	var cacheable, free bool
	err = tx.QueryRowContext(ctx, `SELECT status_code, idempotency_key IS NOT NULL AND NOT stream,
        upstream_used='mock-degraded' FROM request_logs
        WHERE api_key_id=$1 AND request_id=$2 FOR UPDATE`, keyID, id).Scan(&previous, &cacheable, &free)
	if err != nil {
		return e, err
	}
	if previous.Valid {
		if previous.Int64 != int64(out.Status) {
			return e, ErrTerminalConflict
		}
		err = tx.QueryRowContext(ctx, `SELECT entry_type,delta,balance_after,uncollected FROM credit_ledger
            WHERE api_key_id=$1 AND request_id=$2 AND entry_type IN ('settle','refund')`, keyID, id).
			Scan(&e.Entry, &e.Delta, &e.Balance, &e.Uncollected)
		if errors.Is(err, sql.ErrNoRows) {
			err = nil
		}
		return e, err
	}

	success := out.Status >= 200 && out.Status < 300
	kind, status := "refund", "unknown"
	var prompt, completion *int64
	var cost int64
	if success && out.Usage != nil {
		cost, err = out.Usage.Cost()
		if err != nil {
			return e, err
		}
		kind, status = "settle", "known"
		prompt, completion = &out.Usage.Prompt, &out.Usage.Completion
	}
	if !free {
		e, err = closeHold(ctx, tx, keyID, id, kind, cost)
		if err != nil && !(errors.Is(err, ErrMissingHold) && !success) {
			return e, err
		}
	}
	var body any
	if success && cacheable && len(out.Body) > 0 && len(out.Body) <= MaxReplayBytes && json.Valid(out.Body) {
		body = string(out.Body)
	}
	_, err = tx.ExecContext(ctx, `UPDATE request_logs SET
        status_code=$3,error_code=NULLIF($4,''),latency_ms=$5,usage_status=$6,
        prompt_tokens=$7,completion_tokens=$8,response_body=$9::jsonb,
        replay_expires_at=CASE WHEN $9::jsonb IS NOT NULL THEN now()+interval '24 hours' END,
        idempotency_key=CASE WHEN attempts=0 AND $3 IN (402,429) THEN NULL ELSE idempotency_key END
        WHERE api_key_id=$1 AND request_id=$2`, keyID, id, out.Status, out.Code,
		out.LatencyMS, status, prompt, completion, body)
	if err != nil {
		return e, err
	}
	return e, tx.Commit()
}

// Recover is called only by the sole server at startup, before accepting
// traffic. Never infer a dead request from its age or retry an upstream.
func (s *Store) Recover(ctx context.Context) error {
	if err := s.PurgeExpired(ctx); err != nil {
		return err
	}
	for {
		var keyID, ms int64
		var id string
		err := s.DB.QueryRowContext(ctx, `SELECT api_key_id,request_id,
            greatest(0,extract(epoch FROM now()-created_at)*1000)::bigint
            FROM request_logs WHERE status_code IS NULL ORDER BY id LIMIT 1`).Scan(&keyID, &id, &ms)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		_, err = s.Complete(ctx, keyID, id, Outcome{Status: 503, Code: "execution_interrupted", LatencyMS: ms})
		if err != nil {
			return err
		}
	}
}
