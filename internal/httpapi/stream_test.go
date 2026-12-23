package httpapi

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"tiny-llm-gateway/internal/store"
	"tiny-llm-gateway/internal/upstream"
)

const streamInput = `{"model":"test","stream":true,"messages":[{"role":"user","content":"abc"}]}`
const streamChunk = "data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\n"
const streamTail = "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":900,\"completion_tokens\":101}}\n\ndata: [DONE]\n\n"

func streamEndpoint(t *testing.T, wait time.Duration, fn http.HandlerFunc) *upstream.Client {
	t.Helper()
	server := httptest.NewServer(fn)
	t.Cleanup(server.Close)
	u, err := upstream.NewLocal(server.URL+"/v1", wait)
	must(t, err)
	return u
}

func TestStreamFailover(t *testing.T) {
	for _, tc := range []struct {
		name, primary             string
		limit, max, status, tries int
		done                      bool
		balance                   int64
	}{
		{"status_429", "429", 3, 2, 200, 2, true, 8},
		{"status_503", "503", 3, 2, 200, 2, true, 8},
		{"header_timeout", "header", 3, 2, 200, 2, true, 8},
		{"first_event_timeout", "event", 3, 2, 200, 2, true, 8},
		{"after_output", "truncated", 3, 2, 200, 1, false, 10},
		{"one_attempt", "429", 3, 1, 502, 1, false, 10},
		{"quota_exhausted", "429", 1, 2, 429, 1, false, 10},
		{"usage_missing", "unknown", 3, 2, 200, 1, true, 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := fixture(t, 100, tc.limit, 10, true)
			execSQL(t, f.ctx, f.p.store.DB, "UPDATE api_keys SET max_attempts=$1 WHERE id=$2", tc.max, f.key.ID)
			var first, second atomic.Int32
			primary := streamEndpoint(t, 100*time.Millisecond, func(w http.ResponseWriter, r *http.Request) {
				first.Add(1)
				defer r.Body.Close()
				body, err := io.ReadAll(r.Body)
				if err != nil || !strings.Contains(string(body), `"include_usage":true`) {
					t.Error("usage not requested")
				}
				switch tc.primary {
				case "429":
					w.WriteHeader(429)
				case "503":
					w.WriteHeader(503)
				case "header":
					<-r.Context().Done()
				case "event":
					w.Header().Set("Content-Type", "text/event-stream")
					w.(http.Flusher).Flush()
					_, _ = io.WriteString(w, ": heartbeat\n\n")
					w.(http.Flusher).Flush()
					<-r.Context().Done()
				case "truncated", "unknown":
					w.Header().Set("Content-Type", "text/event-stream")
					_, _ = io.WriteString(w, streamChunk)
					if tc.primary == "unknown" {
						_, _ = io.WriteString(w, "data: [DONE]\n\n")
					}
				}
			})
			backup := streamEndpoint(t, time.Second, func(w http.ResponseWriter, r *http.Request) {
				second.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, streamChunk+streamTail)
			})
			f.p.primary, f.p.fallback = remoteAttempt(primary), remoteAttempt(backup)
			rec := f.post(f.ctx, streamInput, "")
			if rec.Code != tc.status || first.Load() != 1 || second.Load() != int32(tc.tries-1) ||
				strings.Contains(rec.Body.String(), "[DONE]") != tc.done ||
				rec.Header().Get("X-Gateway-Attempts") != fmt.Sprint(tc.tries) {
				t.Fatalf("code=%d primary=%d backup=%d headers=%v body=%s", rec.Code, first.Load(), second.Load(), rec.Header(), rec.Body)
			}
			if scalar(t, f.ctx, f.p.store.DB, "SELECT count(*) FROM credit_ledger") != 2 {
				t.Fatal("must have only one debit and one terminal entry")
			}
			if tc.primary == "truncated" || tc.primary == "unknown" {
				if scalar(t, f.ctx, f.p.store.DB, "SELECT count(*) FROM request_logs WHERE usage_status='unknown' AND prompt_tokens IS NULL AND completion_tokens IS NULL") != 1 {
					t.Fatal("unknown usage must be NULL")
				}
			}
			b, err := f.p.store.Balance(f.ctx, f.key.ID)
			must(t, err)
			if b != tc.balance {
				t.Fatal("balance", b)
			}
		})
	}
}

func TestStreamClientDisconnect(t *testing.T) {
	f := fixture(t, 100, 3, 10, true)
	stopped := make(chan struct{})
	primary := streamEndpoint(t, time.Second, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, streamChunk)
		w.(http.Flusher).Flush()
		select {
		case <-r.Context().Done():
			close(stopped)
		case <-time.After(5 * time.Second):
		}
	})
	f.p.primary = remoteAttempt(primary)
	f.p.fallback = func(context.Context, dispatch, func([]byte) error) (store.Outcome, error) {
		t.Error("cancellation retried")
		return store.Outcome{}, nil
	}
	server := httptest.NewServer(f.h)
	defer server.Close()
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "POST", server.URL+"/v1/chat/completions", strings.NewReader(streamInput))
	must(t, err)
	req.Header.Set("Authorization", "Bearer "+f.token)
	reply, err := server.Client().Do(req)
	must(t, err)
	defer reply.Body.Close()
	line, err := bufio.NewReader(reply.Body).ReadString('\n')
	if err != nil || line != strings.SplitAfter(streamChunk, "\n")[0] || reply.Header.Get("X-Credits-Remaining") != "5" {
		t.Fatal(line, err, reply.Header)
	}
	cancel()
	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		t.Fatal("cancellation not propagated")
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if scalar(t, f.ctx, f.p.store.DB, "SELECT count(*) FROM request_logs WHERE status_code=499 AND usage_status='unknown' AND prompt_tokens IS NULL AND completion_tokens IS NULL") == 1 {
			if scalar(t, f.ctx, f.p.store.DB, "SELECT count(*) FROM credit_ledger WHERE entry_type='refund' AND delta=5") != 1 {
				t.Fatal("refund count")
			}
			b, err := f.p.store.Balance(f.ctx, f.key.ID)
			must(t, err)
			if b != 10 {
				t.Fatal("balance", b)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("cancellation not recorded")
}
