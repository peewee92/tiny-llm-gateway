package store

import (
	"context"
	"time"
)

type UsageSummary struct {
	KeyName               string   `json:"key_name"`
	TotalRequests         int64    `json:"total_requests"`
	UpstreamAttempts      int64    `json:"upstream_attempts"`
	SuccessCount          int64    `json:"success_count"`
	ErrorCount            int64    `json:"error_count"`
	CancelledCount        int64    `json:"cancelled_count"`
	BlockedCount          int64    `json:"blocked_count"`
	FailoverCount         int64    `json:"failover_count"`
	DirectFallbackCount   int64    `json:"direct_fallback_count"`
	DegradedMockCount     int64    `json:"degraded_mock_count"`
	KnownPromptTokens     int64    `json:"known_prompt_tokens"`
	KnownCompletionTokens int64    `json:"known_completion_tokens"`
	UnknownUsageCount     int64    `json:"unknown_usage_count"`
	AvgLatencyMS          *float64 `json:"avg_latency_ms"`
	P95LatencyMS          *float64 `json:"p95_latency_ms"`
	CreditBalance         int64    `json:"credit_balance"`
}

func (s *Store) Summary(ctx context.Context, keyID int64, from, to *time.Time) (UsageSummary, error) {
	// The aggregate returns one row even for a new key. Read the balance in the same snapshot.
	var u UsageSummary
	err := s.DB.QueryRowContext(ctx, `
        SELECT k.name, k.credit_balance, stats.*
        FROM api_keys k CROSS JOIN (
            SELECT count(*), coalesce(sum(attempts),0),
                count(*) FILTER (WHERE status_code BETWEEN 200 AND 299),
                count(*) FILTER (WHERE status_code >= 400 AND status_code <> 499),
                count(*) FILTER (WHERE status_code = 499),
                count(*) FILTER (WHERE error_code = 'content_blocked'),
                count(*) FILTER (WHERE attempts = 2),
                count(*) FILTER (WHERE attempts = 1 AND upstream_used IN ('fallback','mock-fallback')),
                count(*) FILTER (WHERE upstream_used = 'mock-degraded'),
                coalesce(sum(prompt_tokens) FILTER (WHERE usage_status = 'known'
                    AND upstream_used IN ('primary','fallback')),0)::bigint,
                coalesce(sum(completion_tokens) FILTER (WHERE usage_status = 'known'
                    AND upstream_used IN ('primary','fallback')),0)::bigint,
                count(*) FILTER (WHERE attempts > 0 AND usage_status = 'unknown'),
                avg(latency_ms)::double precision,
                percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms)
            FROM request_logs WHERE api_key_id = $1 AND status_code IS NOT NULL
                AND created_at >= coalesce($2::timestamptz,'-infinity')
                AND created_at < coalesce($3::timestamptz,'infinity')
        ) stats WHERE k.id = $1`, keyID, from, to).Scan(
		&u.KeyName, &u.CreditBalance, &u.TotalRequests, &u.UpstreamAttempts,
		&u.SuccessCount, &u.ErrorCount, &u.CancelledCount, &u.BlockedCount, &u.FailoverCount,
		&u.DirectFallbackCount, &u.DegradedMockCount, &u.KnownPromptTokens, &u.KnownCompletionTokens, &u.UnknownUsageCount,
		&u.AvgLatencyMS, &u.P95LatencyMS)
	return u, err
}
