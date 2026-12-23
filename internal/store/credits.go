package store

import (
	"context"
	"database/sql"
	"errors"
)

const DefaultHold int64 = 5

var (
	ErrInsufficientCredits = errors.New("insufficient credits")
	ErrTerminalConflict    = errors.New("different terminal operation already committed")
	ErrMissingHold         = errors.New("no matching hold")
	errInvalidAmount       = errors.New("invalid credit amount")
)

type Usage struct {
	Prompt, Completion int64
}

// Add the quotients first so even two very large counters cannot overflow.
func (u Usage) Cost() (int64, error) {
	if u.Prompt < 0 || u.Completion < 0 {
		return 0, errInvalidAmount
	}
	return u.Prompt/1000 + u.Completion/1000 + (u.Prompt%1000+u.Completion%1000+999)/1000, nil
}

type Settlement struct {
	Entry                       string
	Balance, Delta, Uncollected int64
}

func insertEntry(ctx context.Context, tx *sql.Tx, keyID int64, id string, e Settlement) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO credit_ledger
        (api_key_id,request_id,idempotency_key,entry_type,delta,balance_after,uncollected,status)
        VALUES ($1,$2,$3,$4,$5,$6,$7,CASE $4 WHEN 'hold' THEN 'held'
            WHEN 'settle' THEN 'settled' WHEN 'refund' THEN 'refunded' END)`,
		keyID, id, e.Entry+":"+id, e.Entry, e.Delta, e.Balance, e.Uncollected)
	return err
}

// A duplicate hold cannot escape the same transaction as the unique ledger insert.
func (s *Store) HoldCredits(ctx context.Context, keyID int64, id string, amount int64) (int64, error) {
	if amount <= 0 || id == "" {
		return 0, errInvalidAmount
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	var balance int64
	err = tx.QueryRowContext(ctx, `UPDATE api_keys SET credit_balance=credit_balance-$1
        WHERE id=$2 AND credit_balance >= $1 RETURNING credit_balance`, amount, keyID).Scan(&balance)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrInsufficientCredits
	}
	if err != nil {
		return 0, err
	}
	err = insertEntry(ctx, tx, keyID, id, Settlement{Entry: "hold", Balance: balance, Delta: -amount})
	if err != nil {
		return 0, err
	}
	return balance, tx.Commit()
}

// Serialize competing terminal operations on the original hold, not on the
// two different terminal idempotency keys. Never trust a caller-supplied hold.
func closeHold(ctx context.Context, tx *sql.Tx, keyID int64, id, kind string, cost int64) (Settlement, error) {
	var e Settlement
	if cost < 0 {
		return e, errInvalidAmount
	}
	var held int64
	err := tx.QueryRowContext(ctx, `SELECT -delta FROM credit_ledger
        WHERE api_key_id=$1 AND request_id=$2 AND entry_type='hold' FOR UPDATE`, keyID, id).Scan(&held)
	if errors.Is(err, sql.ErrNoRows) {
		return e, ErrMissingHold
	}
	if err != nil {
		return e, err
	}
	err = tx.QueryRowContext(ctx, `SELECT entry_type,delta,balance_after,uncollected FROM credit_ledger
        WHERE api_key_id=$1 AND request_id=$2 AND entry_type IN ('settle','refund')`, keyID, id).
		Scan(&e.Entry, &e.Delta, &e.Balance, &e.Uncollected)
	if err == nil {
		if e.Entry != kind {
			return e, ErrTerminalConflict
		}
		return e, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return e, err
	}
	var available int64
	err = tx.QueryRowContext(ctx, "SELECT credit_balance FROM api_keys WHERE id=$1 FOR UPDATE", keyID).Scan(&available)
	if err != nil {
		return e, err
	}
	e.Entry = kind
	e.Delta = max(held-cost, -available)
	e.Uncollected = cost - held + e.Delta
	err = tx.QueryRowContext(ctx, `UPDATE api_keys SET credit_balance=credit_balance+$1
        WHERE id=$2 RETURNING credit_balance`, e.Delta, keyID).Scan(&e.Balance)
	if err != nil {
		return e, err
	}
	return e, insertEntry(ctx, tx, keyID, id, e)
}

// Standalone ledger operations. The request path uses Complete to also
// persist the response in the same transaction.
func (s *Store) SettleCredits(ctx context.Context, keyID int64, id string, heldAmount, actualCost int64) (Settlement, error) {
	return s.closeStandalone(ctx, keyID, id, "settle", actualCost)
}

func (s *Store) RefundCredits(ctx context.Context, keyID int64, id string, heldAmount int64) (Settlement, error) {
	return s.closeStandalone(ctx, keyID, id, "refund", 0)
}

func (s *Store) closeStandalone(ctx context.Context, keyID int64, id, kind string, cost int64) (Settlement, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return Settlement{}, err
	}
	defer tx.Rollback()
	e, err := closeHold(ctx, tx, keyID, id, kind, cost)
	if err != nil {
		return e, err
	}
	return e, tx.Commit()
}
