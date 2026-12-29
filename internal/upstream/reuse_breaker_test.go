package upstream

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func tlsTestConfig(srv *httptest.Server, keepAlive bool) TransportConfig {
	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	return TransportConfig{
		KeepAlive:        keepAlive,
		MaxIdleConns:     8,
		IdleConnTimeout:  30 * time.Second,
		TLSHandshakeWait: 2 * time.Second,
		DialTimeout:      2 * time.Second,
		TLSConfig:        srv.TLS.Clone(),
	}
}

func makeLoopbackTLSClient(t *testing.T, srv *httptest.Server, headerWait time.Duration, keepAlive bool) *Client {
	t.Helper()
	cfg := tlsTestConfig(srv, keepAlive)
	cfg.TLSConfig.RootCAs = x509.NewCertPool()
	cfg.TLSConfig.RootCAs.AddCert(srv.Certificate())
	c, err := NewLocalTLSForTest(srv.URL+"/v1", headerWait, cfg)
	if err != nil {
		t.Fatalf("NewLocalTLSForTest failed: %v", err)
	}
	t.Cleanup(c.CloseIdleConnections)
	return c
}

func TestNewLocalTLSForTestValidation(t *testing.T) {
	for _, bad := range []string{
		"http://127.0.0.1:8080/v1",
		"https://localhost:8080/v1",
		"https://198.51.100.1:8080/v1",
		"https://127.0.0.1:8080/v2",
	} {
		if _, err := NewLocalTLSForTest(bad, time.Second, DefaultTransportConfig()); err == nil {
			t.Fatalf("expected error for %s", bad)
		}
	}
}

func TestTLSConnectionReuseAndIdleClose(t *testing.T) {
	var newConns atomic.Int64
	var posts atomic.Int64
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		posts.Add(1)
		_, _ = io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, completion)
	}))
	srv.Config.ConnState = func(_ net.Conn, st http.ConnState) {
		if st == http.StateNew {
			newConns.Add(1)
		}
	}
	srv.StartTLS()
	defer srv.Close()

	// Keep-alive enabled: 5 requests reuse 1 TLS connection; CloseIdleConnections forces a 2nd.
	reuseClient := makeLoopbackTLSClient(t, srv, 2*time.Second, true)
	for i := 0; i < 5; i++ {
		if _, err := reuseClient.Complete(context.Background(), []byte(`{"messages":[]}`)); err != nil {
			t.Fatalf("reuse request %d failed: %v", i, err)
		}
	}
	if newConns.Load() != 1 || posts.Load() != 5 {
		t.Fatalf("expected 1 conn / 5 posts with keep-alive, got conns=%d posts=%d", newConns.Load(), posts.Load())
	}
	reuseClient.CloseIdleConnections()
	if _, err := reuseClient.Complete(context.Background(), []byte(`{"messages":[]}`)); err != nil {
		t.Fatalf("post-close request failed: %v", err)
	}
	if newConns.Load() != 2 || posts.Load() != 6 {
		t.Fatalf("expected 2 conns / 6 posts after CloseIdleConnections, got conns=%d posts=%d", newConns.Load(), posts.Load())
	}

	// Keep-alive disabled: 5 requests create 5 fresh TLS connections.
	newConns.Store(0)
	posts.Store(0)
	noReuseClient := makeLoopbackTLSClient(t, srv, 2*time.Second, false)
	for i := 0; i < 5; i++ {
		if _, err := noReuseClient.Complete(context.Background(), []byte(`{"messages":[]}`)); err != nil {
			t.Fatalf("non-reuse request %d failed: %v", i, err)
		}
	}
	if newConns.Load() != 5 || posts.Load() != 5 {
		t.Fatalf("expected 5 conns / 5 posts without keep-alive, got conns=%d posts=%d", newConns.Load(), posts.Load())
	}
}

func TestTLSDisconnectAfterPOSTNoReplay(t *testing.T) {
	var hit atomic.Int64
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hit.Add(1)
		_, _ = io.ReadAll(r.Body)
		if n == 1 {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, completion)
			return
		}
		// Simulate abrupt drop right after receiving full POST body on a reused connection.
		hj, ok := w.(http.Hijacker)
		if !ok {
			http.Error(w, "no hijack", 500)
			return
		}
		conn, _, err := hj.Hijack()
		if err != nil {
			return
		}
		_ = conn.Close()
	}))
	defer srv.Close()

	client := makeLoopbackTLSClient(t, srv, 2*time.Second, true)
	if _, err := client.Complete(context.Background(), []byte(`{"step":1}`)); err != nil {
		t.Fatalf("warmup request failed: %v", err)
	}
	_, err := client.Complete(context.Background(), []byte(`{"step":2}`))
	if err == nil {
		t.Fatal("expected error when upstream drops after reading POST body")
	}
	if got := hit.Load(); got != 2 {
		t.Fatalf("expected strictly 1 POST for failing call (total 2), got %d", got)
	}
}

func TestTLSTimeoutsAndStreamBoundaries(t *testing.T) {
	t.Run("slow_response_header", func(t *testing.T) {
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-r.Context().Done():
			case <-time.After(350 * time.Millisecond):
				_, _ = io.WriteString(w, completion)
			}
		}))
		defer srv.Close()
		client := makeLoopbackTLSClient(t, srv, 80*time.Millisecond, true)
		_, err := client.Complete(context.Background(), []byte(`{}`))
		if err == nil || !AttributableFailure(err) {
			t.Fatalf("expected attributable timeout error, got %v", err)
		}
	})

	t.Run("slow_first_event", func(t *testing.T) {
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(200)
			w.(http.Flusher).Flush()
			select {
			case <-r.Context().Done():
			case <-time.After(350 * time.Millisecond):
				_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"late\"}}]}\n\ndata: [DONE]\n\n")
			}
		}))
		defer srv.Close()
		client := makeLoopbackTLSClient(t, srv, 80*time.Millisecond, true)
		emitted := 0
		_, err := client.Stream(context.Background(), []byte(`{"stream":true}`), func([]byte) error {
			emitted++
			return nil
		})
		if err == nil || emitted != 0 || !AttributableFailure(err) {
			t.Fatalf("expected pre-first-event attributable timeout, emitted=%d err=%v", emitted, err)
		}
	})

	t.Run("truncated_after_first_chunk", func(t *testing.T) {
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(200)
			_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"part\"}}]}\n\n")
			w.(http.Flusher).Flush()
		}))
		defer srv.Close()
		client := makeLoopbackTLSClient(t, srv, time.Second, true)
		emitted := 0
		usage, err := client.Stream(context.Background(), []byte(`{"stream":true}`), func([]byte) error {
			emitted++
			return nil
		})
		if err == nil || emitted != 1 || usage != nil {
			t.Fatalf("expected mid-stream EOF with 1 chunk and nil usage, emitted=%d usage=%v err=%v", emitted, usage, err)
		}
	})

	t.Run("missing_usage_stream", func(t *testing.T) {
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(200)
			_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\ndata: [DONE]\n\n")
		}))
		defer srv.Close()
		client := makeLoopbackTLSClient(t, srv, time.Second, true)
		emitted := 0
		usage, err := client.Stream(context.Background(), []byte(`{"stream":true}`), func([]byte) error {
			emitted++
			return nil
		})
		if err != nil || emitted != 1 || usage != nil {
			t.Fatalf("expected nil usage on missing usage stream, emitted=%d usage=%v err=%v", emitted, usage, err)
		}
	})

	t.Run("client_cancel_not_attributable", func(t *testing.T) {
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(200)
			_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"a\"}}]}\n\n")
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		}))
		defer srv.Close()
		client := makeLoopbackTLSClient(t, srv, time.Second, true)
		ctx, cancel := context.WithCancel(context.Background())
		_, err := client.Stream(ctx, []byte(`{"stream":true}`), func([]byte) error {
			cancel()
			return ctx.Err()
		})
		if !errors.Is(err, context.Canceled) || AttributableFailure(err) {
			t.Fatalf("expected non-attributable context.Canceled, got %v", err)
		}
	})
}

func TestAttributableFailureClassification(t *testing.T) {
	if AttributableFailure(nil) || AttributableFailure(context.Canceled) {
		t.Fatal("nil and cancel must not be attributable")
	}
	for _, code := range []int{400, 401, 403, 404, 429} {
		if AttributableFailure(StatusError(code)) {
			t.Fatalf("status %d must not trip breaker", code)
		}
	}
	if !IsRateLimit429(StatusError(429)) || IsRateLimit429(StatusError(503)) {
		t.Fatal("IsRateLimit429 mismatch")
	}
	for _, code := range []int{500, 502, 503, 504} {
		if !AttributableFailure(StatusError(code)) {
			t.Fatalf("status %d must be attributable", code)
		}
	}
	if !AttributableFailure(context.DeadlineExceeded) {
		t.Fatal("DeadlineExceeded must be attributable")
	}
	if !AttributableFailure(&net.OpError{Op: "dial", Err: errors.New("refused")}) {
		t.Fatal("dial OpError must be attributable")
	}
}

func TestBreakerStateTransitionsAndConcurrency(t *testing.T) {
	var mu sync.Mutex
	now := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}

	disabled := NewBreaker(BreakerConfig{Enabled: false, FailureThreshold: 1, Cooldown: 15 * time.Second, Now: clock})
	gen0, probe0, _, ok0 := disabled.Allow()
	if !ok0 || probe0 {
		t.Fatalf("disabled breaker must allow: ok=%v probe=%v", ok0, probe0)
	}
	if disabled.RecordFailure(gen0) || disabled.Snapshot().State != StateClosed {
		t.Fatal("disabled breaker must ignore failures")
	}

	b := NewBreaker(BreakerConfig{Enabled: true, FailureThreshold: 5, Cooldown: 15 * time.Second, Now: clock})
	// 429 never trips breaker.
	for i := 0; i < 6; i++ {
		b.RecordRateLimit429()
	}
	if snap := b.Snapshot(); snap.State != StateClosed || snap.Observed429 != 6 || snap.Trips != 0 {
		t.Fatalf("429 tripped breaker: %+v", snap)
	}

	// 4 failures keep closed; 5th trips open.
	for i := 0; i < 4; i++ {
		gen, _, _, ok := b.Allow()
		if !ok || b.RecordFailure(gen) {
			t.Fatalf("failure %d should not trip", i+1)
		}
	}
	staleClosedGen, _, _, ok := b.Allow()
	if !ok || !b.RecordFailure(staleClosedGen) {
		t.Fatal("5th failure must trip breaker")
	}
	if snap := b.Snapshot(); snap.State != StateOpen || snap.Trips != 1 {
		t.Fatalf("expected open with 1 trip, got %+v", snap)
	}

	// Rejects during cooldown with decreasing Retry-After.
	advance(5 * time.Second)
	_, _, retry, ok := b.Allow()
	if ok || retry != 10 {
		t.Fatalf("expected open reject retry=10, got ok=%v retry=%d", ok, retry)
	}

	// At cooldown boundary, 20 concurrent Allow() calls admit strictly 1 half-open probe.
	advance(10 * time.Second)
	var admitted, probes atomic.Int32
	var winningGen atomic.Uint64
	barrier := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-barrier
			g, p, _, a := b.Allow()
			if a {
				admitted.Add(1)
				winningGen.Store(g)
			}
			if p {
				probes.Add(1)
			}
		}()
	}
	close(barrier)
	wg.Wait()
	if admitted.Load() != 1 || probes.Load() != 1 {
		t.Fatalf("expected strictly 1 half-open probe, admitted=%d probes=%d", admitted.Load(), probes.Load())
	}

	// ReleaseProbe frees unused slot immediately; late stale failure is ignored.
	releasedGen := winningGen.Load()
	b.ReleaseProbe(releasedGen)
	nextGen, nextProbe, _, nextOK := b.Allow()
	if !nextOK || !nextProbe || nextGen == releasedGen {
		t.Fatalf("expected immediate fresh probe after release: ok=%v probe=%v gen=%d", nextOK, nextProbe, nextGen)
	}
	if b.RecordFailure(releasedGen) {
		t.Fatal("stale generation failure must be ignored")
	}
	if b.Snapshot().State != StateHalfOpen {
		t.Fatalf("stale failure altered state: %+v", b.Snapshot())
	}

	// Probe failure re-opens with fresh cooldown and increments Trips.
	if !b.RecordFailure(nextGen) {
		t.Fatal("probe failure must re-open breaker")
	}
	if snap := b.Snapshot(); snap.State != StateOpen || snap.Trips != 2 {
		t.Fatalf("expected open with 2 trips, got %+v", snap)
	}
	advance(15 * time.Second)
	recGen, recProbe, _, recOK := b.Allow()
	if !recOK || !recProbe {
		t.Fatal("expected recovery probe after 2nd cooldown")
	}
	b.RecordSuccess(recGen)
	if snap := b.Snapshot(); snap.State != StateClosed || snap.Consecutive != 0 || snap.ProbeInFlight {
		t.Fatalf("expected closed after probe success, got %+v", snap)
	}
	// Stale gen from earlier epoch cannot reopen recovered breaker.
	if b.RecordFailure(nextGen) || b.Snapshot().State != StateClosed {
		t.Fatal("stale generation reopened recovered breaker")
	}
}
