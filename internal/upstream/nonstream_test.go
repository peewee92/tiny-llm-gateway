package upstream

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const completion = `{"choices":[{"message":{"role":"assistant","content":"{}"}}],"usage":{"prompt_tokens":900,"completion_tokens":101}}`

func TestLocalResponse(t *testing.T) {
	for _, test := range []struct {
		name         string
		status       int
		response     string
		valid, known bool
	}{
		{"normal", 200, completion, true, true},
		{"missing", 200, `{"choices":[{"message":{"role":"assistant","content":"{}"}}]}`, true, false},
		{"partial", 200, `{"choices":[{"message":{"role":"assistant","content":"{}"}}],"usage":{"prompt_tokens":0}}`, true, false},
		{"bad_status", 503, completion, false, false},
		{"bad_json", 200, `{"choices":`, false, false},
		{"empty_choices", 200, `{"choices":[]}`, false, false},
		{"too_large", 200, strings.Repeat("x", maxResponse+1), false, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			var hits atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				raw, err := io.ReadAll(r.Body)
				if err != nil || string(raw) != `{"response_format":{"type":"json_schema"}}` ||
					r.URL.Path != "/v1/chat/completions" || r.Method != http.MethodPost ||
					r.Header.Get("Authorization") != "" || r.Header.Get("Idempotency-Key") != "" {
					t.Error("unexpected outbound request")
				}
				w.WriteHeader(test.status)
				_, _ = io.WriteString(w, test.response)
			}))
			defer srv.Close()
			client, err := NewLocal(srv.URL+"/v1", time.Second)
			if err != nil {
				t.Fatal(err)
			}
			got, err := client.Complete(context.Background(), []byte(`{"response_format":{"type":"json_schema"}}`))
			if (err == nil) != test.valid || (got.Usage != nil) != test.known || hits.Load() != 1 {
				t.Fatalf("reply=%v err=%v hits=%d", got.Usage, err, hits.Load())
			}
			if test.valid && string(got.Body) != test.response {
				t.Fatal("rewritten completion")
			}
			if test.known && (got.Usage.Prompt != 900 || got.Usage.Completion != 101) {
				t.Fatal(got.Usage)
			}
		})
	}
}

func TestLocalNoRedirect(t *testing.T) {
	for _, bad := range []string{"https://127.0.0.1/v1", "http://localhost/v1", "http://198.51.100.4/v1", "http://127.0.0.1/v1?q=x", "http://x@127.0.0.1/v1"} {
		if _, err := NewLocal(bad, time.Second); err == nil {
			t.Fatal("accepted", bad)
		}
	}
	var redirected atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/another" {
			redirected.Add(1)
			return
		}
		http.Redirect(w, r, "/another", http.StatusTemporaryRedirect)
	}))
	defer srv.Close()
	client, err := NewLocal(srv.URL+"/v1", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Complete(context.Background(), []byte("{}")); err == nil || redirected.Load() != 0 {
		t.Fatal("followed redirect")
	}
}
