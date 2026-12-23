package store

import (
	"context"
	"encoding/json"
	"errors"
)

const MaxReplayBytes = 1 << 20

var (
	ErrInProgress  = errors.New("idempotency_in_progress")
	ErrConflict    = errors.New("idempotency_conflict")
	ErrUnavailable = errors.New("idempotency_unavailable")
)

type Request struct {
	KeyID                                  int64
	ID, Model, IdempotencyKey, Fingerprint string
	Stream                                 bool
}

type Replay struct {
	Upstream string
	Body     json.RawMessage
}

// Claim publishes a pending row before any charge. The partial unique index
// serializes competing owners; the second statement sees the winner's commit.
func (s *Store) Claim(ctx context.Context, r Request) (*Replay, error) {
	if r.ID == "" || (r.IdempotencyKey != "" && (r.Stream || len(r.Fingerprint) != 64)) {
		return nil, errors.New("invalid request identity")
	}
	res, err := s.DB.ExecContext(ctx, `INSERT INTO request_logs
        (api_key_id,request_id,model,stream,idempotency_key,fingerprint)
        VALUES ($1,$2,$3,$4,NULLIF($5,''),NULLIF($6,''))
        ON CONFLICT (api_key_id,idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING`,
		r.KeyID, r.ID, r.Model, r.Stream, r.IdempotencyKey, r.Fingerprint)
	if err != nil {
		return nil, err
	}
	n, err := res.RowsAffected()
	if err != nil || n == 1 {
		return nil, err
	}
	return s.LookupReplay(ctx, r)
}

// LookupReplay never creates a claim. A full day must not hide an earlier success.
func (s *Store) LookupReplay(ctx context.Context, r Request) (*Replay, error) {
	var state, digest string
	var result Replay
	var body []byte
	err := s.DB.QueryRowContext(ctx, `SELECT state,coalesce(fingerprint,''),upstream_used,
        CASE WHEN replay_expires_at>now() THEN response_body END
        FROM request_logs WHERE api_key_id=$1 AND idempotency_key=$2`, r.KeyID, r.IdempotencyKey).
		Scan(&state, &digest, &result.Upstream, &body)
	if err != nil {
		return nil, err
	}
	switch {
	case digest == "":
		return nil, ErrUnavailable
	case r.Fingerprint != digest:
		return nil, ErrConflict
	case state == "processing":
		return nil, ErrInProgress
	case state != "succeeded" || len(body) == 0:
		return nil, ErrUnavailable
	}
	result.Body = body
	return &result, nil
}

// Purge only the payload. Retain the unique key as a tombstone.
func (s *Store) PurgeExpired(ctx context.Context) error {
	_, err := s.DB.ExecContext(ctx, `UPDATE request_logs SET response_body=NULL
        WHERE response_body IS NOT NULL AND (replay_expires_at<=now() OR replay_expires_at IS NULL)`)
	return err
}

func (s *Store) Balance(ctx context.Context, keyID int64) (int64, error) {
	var b int64
	err := s.DB.QueryRowContext(ctx, "SELECT credit_balance FROM api_keys WHERE id=$1", keyID).Scan(&b)
	return b, err
}

// Rejections made before claiming an idempotency key never own that key.
func (s *Store) Reject(ctx context.Context, r Request, status int, code string, ms int64) error {
	_, err := s.DB.ExecContext(ctx, `INSERT INTO request_logs
        (api_key_id,request_id,model,stream,status_code,error_code,latency_ms)
        VALUES ($1,$2,$3,$4,$5,$6,$7)`, r.KeyID, r.ID, r.Model, r.Stream, status, code, ms)
	return err
}
