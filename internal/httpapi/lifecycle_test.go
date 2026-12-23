package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"testing"
	"time"

	"tiny-llm-gateway/internal/config"
	"tiny-llm-gateway/internal/store"
)

func testContext(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func testSeeds(t *testing.T) config.SeedHashes {
	return config.SeedHashes{Demo: config.KeyHash(randomID(t)), EvalV1: config.KeyHash(randomID(t)), EvalV2: config.KeyHash(randomID(t))}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func scalar(t *testing.T, ctx context.Context, db *sql.DB, q string, args ...any) int64 {
	t.Helper()
	var n int64
	must(t, db.QueryRowContext(ctx, q, args...).Scan(&n))
	return n
}

func TestLifecycleUpgrade(t *testing.T) {
	ctx := testContext(t)
	s, _ := dependencies(t, ctx)
	db := s.DB
	seeds := testSeeds(t)
	old, err := os.ReadFile("../store/migrations/0001_init.sql")
	must(t, err)
	execSQL(t, ctx, db, string(old))
	execSQL(t, ctx, db, `INSERT INTO api_keys(name,key_hash,rpm_limit,credit_balance)
        VALUES ('joblens-public-demo',$1,5,87)`, seeds.Demo)
	execSQL(t, ctx, db, `INSERT INTO request_logs (api_key_id,request_id,model,status_code,latency_ms)
        VALUES (1,'past','example',499,32);
        INSERT INTO credit_ledger(api_key_id,request_id,idempotency_key,entry_type,delta,balance_after,status)
        VALUES (1,'past','hold:past','hold',-5,82,'held'),(1,'past','refund:past','refund',5,87,'refunded')`)
	for i := 0; i < 2; i++ {
		must(t, s.Init(ctx, seeds))
	}
	if scalar(t, ctx, db, "SELECT count(*) FROM pg_tables WHERE schemaname=current_schema()") != 3 ||
		scalar(t, ctx, db, "SELECT count(*) FROM credit_ledger WHERE uncollected=0") != 2 ||
		scalar(t, ctx, db, "SELECT count(*) FROM pg_indexes WHERE schemaname=current_schema() AND indexname IN ('request_logs_key_time','credit_ledger_key_time','request_logs_key_idempotency')") != 3 {
		t.Fatal("upgrade changed old schema or ledger")
	}
	r := store.Request{KeyID: 1, ID: "new", Model: "example", IdempotencyKey: "one", Fingerprint: config.KeyHash("abc")}
	_, err = s.Claim(ctx, r)
	must(t, err)
	r.ID = "other"
	if _, err = s.Claim(ctx, r); !errors.Is(err, store.ErrInProgress) {
		t.Fatal("not pending", err)
	}
	r.Fingerprint = config.KeyHash("def")
	if _, err = s.Claim(ctx, r); !errors.Is(err, store.ErrConflict) {
		t.Fatal("missing conflict", err)
	}
	page, err := s.Requests(ctx, 1, store.ListOptions{Limit: 20})
	must(t, err)
	u, err := s.Summary(ctx, 1, nil, nil)
	must(t, err)
	if len(page.Items) != 1 || page.Items[0].State != "cancelled" || u.TotalRequests != 1 || u.CreditBalance != 87 {
		t.Fatal("pending included or history changed", page, u)
	}
	t.Log("v1 -> v2 twice: tables=3 ledger=2 balance=87; pending excluded")
}
