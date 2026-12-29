package httpapi

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"tiny-llm-gateway/internal/store"
)

func insertHistory(t *testing.T, ctx context.Context, db *sql.DB) {
	t.Helper()
	// Four requests share the exact same microsecond, spanning a page boundary.
	execSQL(t, ctx, db, `
        INSERT INTO request_logs(api_key_id, request_id, model, upstream_used, attempts, stream,
            status_code, usage_status, prompt_tokens, completion_tokens, latency_ms, error_code,
            idempotency_key, response_body, created_at)
        SELECT k.id, r.id, 'test', r.upstream, r.attempts, r.code=499, r.code, r.usage,
               r.prompt, r.completion, r.ms, r.err, r.idem,
               CASE WHEN r.idem IS NOT NULL THEN '{"private":true}'::jsonb END,
               '2026-01-01T00:00:00.123456Z'::timestamptz + r.delay * interval '1 second'
        FROM (VALUES
            ('a','primary',1,200,'known',10,6,10,NULL,'shared',0),
            ('b','fallback',2,200,'known',30,8,20,NULL,NULL,0),
            ('c','primary',1,499,'unknown',NULL,NULL,30,NULL,NULL,0),
            ('d','none',0,400,'unknown',NULL,NULL,40,'content_blocked',NULL,0),
            ('e','mock-degraded',1,200,'known',900,700,50,NULL,NULL,1),
            ('other','primary',1,200,'known',500,500,600,NULL,'shared',0)
        ) AS r(id,upstream,attempts,code,usage,prompt,completion,ms,err,idem,delay)
        JOIN api_keys k ON k.name=CASE WHEN r.id='other' THEN 'joblens-eval-v1' ELSE 'joblens-public-demo' END
        ORDER BY r.id`)
	execSQL(t, ctx, db, `
        INSERT INTO credit_ledger(api_key_id,request_id,idempotency_key,entry_type,delta,balance_after,status,created_at)
        SELECT k.id,r.id,r.kind||':'||r.id,r.kind,r.delta,r.balance,r.status,'2026-01-01T00:00:00Z'
        FROM (VALUES (1,'a','hold',-5,95,'held'),(2,'a','settle',4,99,'settled'),
                     (3,'b','hold',-5,94,'held'),(4,'other','hold',-5,9995,'held'))
             AS r(n,id,kind,delta,balance,status)
        JOIN api_keys k ON k.name=CASE WHEN r.id='other' THEN 'joblens-eval-v1' ELSE 'joblens-public-demo' END
        ORDER BY r.n`)
}

func testConstraints(t *testing.T, ctx context.Context, db *sql.DB) {
	for _, tc := range []struct{ query, code string }{
		{"UPDATE api_keys SET credit_balance=-1", "23514"},
		{"UPDATE request_logs SET prompt_tokens=0 WHERE request_id='c'", "23514"},
		{"UPDATE request_logs SET status_code=499 WHERE request_id='a'", "23514"},
		{"UPDATE request_logs SET idempotency_key='shared' WHERE request_id='b'", "23505"},
		{"UPDATE credit_ledger SET idempotency_key='hold:a' WHERE request_id='b'", "23505"},
		{`INSERT INTO credit_ledger(api_key_id,request_id,idempotency_key,entry_type,delta,balance_after,status)
            SELECT api_key_id,'a','refund:a','refund',5,100,'refunded' FROM credit_ledger
            WHERE idempotency_key='hold:a'`, "23505"},
	} {
		_, err := db.ExecContext(ctx, tc.query)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != tc.code {
			t.Fatalf("expected %s: %v", tc.code, err)
		}
	}
}

func testPages(t *testing.T, h http.Handler, demo, other string) {
	for path, want := range map[string]string{
		"/v1/requests": "e d c b a", "/v1/credits/ledger": "b:hold a:settle a:hold",
	} {
		var found []string
		url := path + "?limit=2"
		for {
			body := get(t, h, url, demo, 200)
			for _, hidden := range []string{"api_key_id", "idempotency_key", "response_body", "private", "other", demo} {
				if strings.Contains(body, hidden) {
					t.Fatal("unexpected private field")
				}
			}
			var page store.Page[struct {
				ID   string `json:"request_id"`
				Type string `json:"entry_type"`
			}]
			if err := json.Unmarshal([]byte(body), &page); err != nil {
				t.Fatal(err)
			}
			if len(page.Items) == 0 || len(page.Items) > 2 || len(found) > 5 {
				t.Fatal("broken pagination")
			}
			for _, item := range page.Items {
				id := item.ID
				if item.Type != "" {
					id += ":" + item.Type
				}
				found = append(found, id)
			}
			if page.NextCursor == nil {
				if !strings.Contains(body, `"next_cursor":null`) {
					t.Fatal("missing end marker")
				}
				break
			}
			url = path + "?limit=2&cursor=" + *page.NextCursor
			if strings.Contains(get(t, h, url, other, 200), `"request_id":"a"`) {
				t.Fatal("cross-key cursor leak")
			}
		}
		if got := strings.Join(found, " "); got != want {
			t.Fatalf("%s: %s, want %s", path, got, want)
		}
		body := get(t, h, path, other, 200)
		if strings.Count(body, "request_id") != 1 || !strings.Contains(body, "other") {
			t.Fatal("key isolation", body)
		}
	}
	body := get(t, h, "/v1/requests", demo, 200)
	if strings.Count(body, `"prompt_tokens":null`) != 2 || strings.Count(body, `"completion_tokens":null`) != 2 {
		t.Fatal("unknown tokens must remain null")
	}
}

func testUsage(t *testing.T, h http.Handler, demo, other string) {
	read := func(token, query string) store.UsageSummary {
		var got store.UsageSummary
		body := get(t, h, "/v1/usage/summary"+query, token, 200)
		if err := json.Unmarshal([]byte(body), &got); err != nil {
			t.Fatal(err)
		}
		return got
	}
	avg, p95 := 30.0, 48.0
	want := store.UsageSummary{
		KeyName: "joblens-public-demo", CreditBalance: 71, TotalRequests: 5, UpstreamAttempts: 5,
		SuccessCount: 3, ErrorCount: 1, CancelledCount: 1, BlockedCount: 1, FailoverCount: 1,
		DegradedMockCount: 1, KnownPromptTokens: 40, KnownCompletionTokens: 14, UnknownUsageCount: 1,
		AvgLatencyMS: &avg, P95LatencyMS: &p95,
	}
	if got := read(demo, "?from=2026-01-01T00:00:00Z&to=2026-01-02T00:00:00Z"); !reflect.DeepEqual(got, want) {
		t.Fatalf("wrong summary: %+v", got)
	}
	window := read(demo, "?from=2026-01-01T00:00:00.123456Z&to=2026-01-01T00:00:01.123456Z")
	if window.TotalRequests != 4 || window.DegradedMockCount != 0 || window.P95LatencyMS == nil || *window.P95LatencyMS != 38.5 {
		t.Fatal("time range or percentile", window)
	}
	if got := read(demo, "?from=2027-01-01T00:00:00Z&to=2027-01-02T00:00:00Z"); got != (store.UsageSummary{KeyName: want.KeyName, CreditBalance: 71}) {
		t.Fatal("empty summary", got)
	}
	// Default 30-day window excludes 2026-01-01 rows while keeping live balance intact.
	if got := read(demo, ""); got != (store.UsageSummary{KeyName: want.KeyName, CreditBalance: 71}) {
		t.Fatal("default 30d window must keep live balance and exclude older rows", got)
	}
	if got := read(other, "?from=2026-01-01T00:00:00Z&to=2026-01-02T00:00:00Z"); got.TotalRequests != 1 || got.KnownPromptTokens != 500 || got.CreditBalance != 10000 {
		t.Fatal("cross-key totals", got)
	}
}
