package store

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"time"
)

// The database stores microseconds. ID breaks ties even when timestamps are identical.
type Position struct {
	CreatedAt time.Time `json:"created_at"`
	ID        int64     `json:"-"`
}

func (p Position) cursor() string {
	var b [16]byte
	binary.BigEndian.PutUint64(b[:8], uint64(p.CreatedAt.UnixMicro()))
	binary.BigEndian.PutUint64(b[8:], uint64(p.ID))
	return base64.RawURLEncoding.EncodeToString(b[:])
}

func ParseCursor(value string) (*Position, error) {
	bad := errors.New("invalid cursor")
	if len(value) != base64.RawURLEncoding.EncodedLen(16) {
		return nil, bad
	}
	b, err := base64.RawURLEncoding.Strict().DecodeString(value)
	if err != nil || len(b) != 16 {
		return nil, bad
	}
	at := time.UnixMicro(int64(binary.BigEndian.Uint64(b[:8]))).UTC()
	id := int64(binary.BigEndian.Uint64(b[8:]))
	if id <= 0 || at.Year() < 1 || at.Year() > 9999 {
		return nil, bad
	}
	return &Position{CreatedAt: at, ID: id}, nil
}

const MaxPageSize = 100

type ListOptions struct {
	Limit int
	After *Position
}

type Page[T any] struct {
	Items      []T     `json:"items"`
	NextCursor *string `json:"next_cursor"`
}

type RequestLog struct {
	Position
	State            string  `json:"state"`
	RequestID        string  `json:"request_id"`
	Model            string  `json:"model"`
	UpstreamUsed     string  `json:"upstream_used"`
	Attempts         int     `json:"attempts"`
	Stream           bool    `json:"stream"`
	StatusCode       int     `json:"status_code"`
	UsageStatus      string  `json:"usage_status"`
	PromptTokens     *int64  `json:"prompt_tokens"`
	CompletionTokens *int64  `json:"completion_tokens"`
	LatencyMS        int64   `json:"latency_ms"`
	ErrorCode        *string `json:"error_code"`
}

type LedgerEntry struct {
	Position
	RequestID    string `json:"request_id"`
	EntryType    string `json:"entry_type"`
	Delta        int64  `json:"delta"`
	BalanceAfter int64  `json:"balance_after"`
	Uncollected  int64  `json:"uncollected"`
	Status       string `json:"status"`
}

func (s *Store) Requests(ctx context.Context, keyID int64, opts ListOptions) (Page[RequestLog], error) {
	return list(ctx, s.DB, keyID, opts, `
        SELECT id, created_at, state, request_id, model, upstream_used, attempts, stream,
               status_code, usage_status, prompt_tokens, completion_tokens, latency_ms, error_code
        FROM request_logs WHERE api_key_id = $1 AND status_code IS NOT NULL`, func(rows *sql.Rows, item *RequestLog) error {
		return rows.Scan(&item.ID, &item.CreatedAt, &item.State, &item.RequestID, &item.Model, &item.UpstreamUsed,
			&item.Attempts, &item.Stream, &item.StatusCode, &item.UsageStatus, &item.PromptTokens,
			&item.CompletionTokens, &item.LatencyMS, &item.ErrorCode)
	})
}

func (s *Store) Ledger(ctx context.Context, keyID int64, opts ListOptions) (Page[LedgerEntry], error) {
	return list(ctx, s.DB, keyID, opts, `
        SELECT id, created_at, request_id, entry_type, delta, balance_after, uncollected, status
        FROM credit_ledger WHERE api_key_id = $1`, func(rows *sql.Rows, item *LedgerEntry) error {
		return rows.Scan(&item.ID, &item.CreatedAt, &item.RequestID, &item.EntryType,
			&item.Delta, &item.BalanceAfter, &item.Uncollected, &item.Status)
	})
}

func list[T interface{ cursor() string }](ctx context.Context, db *sql.DB, keyID int64, opts ListOptions,
	query string, scan func(*sql.Rows, *T) error) (Page[T], error) {
	if opts.Limit < 1 || opts.Limit > MaxPageSize {
		return Page[T]{}, errors.New("invalid page size")
	}
	page := Page[T]{Items: make([]T, 0, opts.Limit)}
	args := []any{keyID, opts.Limit + 1}
	if p := opts.After; p != nil {
		query += " AND (created_at, id) < ($3, $4)"
		args = append(args, p.CreatedAt, p.ID)
	}
	rows, err := db.QueryContext(ctx, query+" ORDER BY created_at DESC, id DESC LIMIT $2", args...)
	if err != nil {
		return page, err
	}
	defer rows.Close()
	for rows.Next() {
		if len(page.Items) == opts.Limit {
			next := page.Items[opts.Limit-1].cursor()
			page.NextCursor = &next
			break
		}
		var item T
		if err := scan(rows, &item); err != nil {
			return page, err
		}
		page.Items = append(page.Items, item)
	}
	return page, rows.Err()
}
