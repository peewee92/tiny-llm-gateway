package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"tiny-llm-gateway/internal/httpapi"
	"tiny-llm-gateway/internal/store"
)

func TestHealth(t *testing.T) {
	rec := httptest.NewRecorder()
	httpapi.New(&store.Store{}, nil).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK || rec.Header().Get("Content-Type") != "application/json" ||
		rec.Body.String() != "{\"status\":\"ok\"}\n" {
		t.Fatalf("unexpected response: %d %v %q", rec.Code, rec.Header(), rec.Body.String())
	}
}

func TestRoutes(t *testing.T) {
	for _, tc := range []struct {
		method, path string
		want         int
	}{
		{http.MethodPost, "/healthz", http.StatusMethodNotAllowed},
		{http.MethodGet, "/missing", http.StatusNotFound},
	} {
		rec := httptest.NewRecorder()
		httpapi.New(&store.Store{}, nil).ServeHTTP(rec, httptest.NewRequest(tc.method, tc.path, nil))
		if rec.Code != tc.want {
			t.Errorf("%s %s: got %d, want %d", tc.method, tc.path, rec.Code, tc.want)
		}
	}
}

func TestInvalidPort(t *testing.T) {
	for _, port := range []string{"0", "65536", "-1", "http", ":8080"} {
		if err := run(context.Background(), port); err == nil {
			t.Errorf("accepted invalid port %q", port)
		}
	}
}

func TestGracefulShutdown(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		stop() // Request shutdown while this response is still in flight.
		_, _ = io.WriteString(w, "complete")
	})
	done := make(chan error, 1)
	go func() { done <- serve(ctx, ln, handler) }()

	reqCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, "http://"+ln.Addr().String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil || string(body) != "complete" {
		t.Fatalf("interrupted response: %q, %v", body, err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("shutdown: %v", err)
		}
	case <-reqCtx.Done():
		t.Fatal("server did not stop")
	}
}
