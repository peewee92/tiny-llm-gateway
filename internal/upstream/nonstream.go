package upstream

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

const maxResponse = 1 << 20

// TransportConfig controls connection pooling and handshake bounds without
// setting http.Client.Timeout (which would truncate long SSE streams).
type TransportConfig struct {
	KeepAlive        bool
	MaxIdleConns     int
	IdleConnTimeout  time.Duration
	TLSHandshakeWait time.Duration
	DialTimeout      time.Duration
	TLSConfig        *tls.Config
}

func DefaultTransportConfig() TransportConfig {
	keepAlive := true
	switch strings.ToLower(strings.TrimSpace(os.Getenv("UPSTREAM_KEEP_ALIVE"))) {
	case "0", "false", "off", "no":
		keepAlive = false
	}
	return TransportConfig{
		KeepAlive:        keepAlive,
		MaxIdleConns:     16,
		IdleConnTimeout:  60 * time.Second,
		TLSHandshakeWait: 3 * time.Second,
		DialTimeout:      2 * time.Second,
	}
}

type Client struct {
	endpoint   string
	client     *http.Client
	headerWait time.Duration
	key        string
}

type Reply struct {
	Body  json.RawMessage
	Usage *Usage
}

type Usage struct{ Prompt, Completion int64 }

// NewLocal accepts only literal loopback addresses; never follows redirects.
func NewLocal(base string, timeout time.Duration) (*Client, error) {
	return NewLocalWithTransport(base, timeout, DefaultTransportConfig())
}

func NewLocalWithTransport(base string, timeout time.Duration, cfg TransportConfig) (*Client, error) {
	u, err := parseBase(base)
	if err != nil || u.Scheme != "http" || !net.ParseIP(u.Hostname()).IsLoopback() {
		return nil, errors.New("mock upstream must be http://<loopback IP>:<port>/v1")
	}
	return newClient(u, "", timeout, cfg), nil
}

func NewReal(base, key string, timeout time.Duration) (*Client, error) {
	return NewRealWithTransport(base, key, timeout, DefaultTransportConfig())
}

func NewRealWithTransport(base, key string, timeout time.Duration, cfg TransportConfig) (*Client, error) {
	u, err := parseBase(base)
	if err != nil || u.Scheme != "https" || key == "" || strings.ContainsAny(key, " \r\n\t") {
		return nil, errors.New("real upstream requires a configured HTTPS URL and server key")
	}
	return newClient(u, key, timeout, cfg), nil
}

// NewLocalTLSForTest allows strictly literal loopback HTTPS endpoints for
// connection-reuse and disconnect-after-POST verification tests without
// relaxing NewReal or NewLocal production validation.
func NewLocalTLSForTest(base string, timeout time.Duration, cfg TransportConfig) (*Client, error) {
	u, err := parseBase(base)
	if err != nil || u.Scheme != "https" || !net.ParseIP(u.Hostname()).IsLoopback() {
		return nil, errors.New("test TLS upstream must be https://<loopback IP>:<port>/v1")
	}
	return newClient(u, "", timeout, cfg), nil
}

func parseBase(base string) (*url.URL, error) {
	u, err := url.Parse(base)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery ||
		u.Fragment != "" || u.RawPath != "" || !strings.HasSuffix(u.Path, "/v1") {
		return nil, errors.New("invalid upstream base URL")
	}
	return u, nil
}

func newClient(u *url.URL, key string, timeout time.Duration, cfg TransportConfig) *Client {
	if cfg.MaxIdleConns <= 0 {
		cfg.MaxIdleConns = 16
	}
	if cfg.IdleConnTimeout <= 0 {
		cfg.IdleConnTimeout = 60 * time.Second
	}
	if cfg.TLSHandshakeWait <= 0 {
		cfg.TLSHandshakeWait = 3 * time.Second
	}
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = 2 * time.Second
	}
	dialer := &net.Dialer{Timeout: cfg.DialTimeout}
	if cfg.KeepAlive {
		dialer.KeepAlive = 30 * time.Second
	}
	tr := &http.Transport{
		DialContext:           dialer.DialContext,
		ResponseHeaderTimeout: timeout,
		TLSHandshakeTimeout:   cfg.TLSHandshakeWait,
		DisableKeepAlives:     !cfg.KeepAlive,
		MaxIdleConns:          cfg.MaxIdleConns,
		MaxIdleConnsPerHost:   cfg.MaxIdleConns,
		IdleConnTimeout:       cfg.IdleConnTimeout,
		TLSClientConfig:       cfg.TLSConfig,
	}
	// Never set http.Client.Timeout so long SSE streams are never truncated.
	return &Client{endpoint: u.String() + "/chat/completions", key: key, headerWait: timeout, client: &http.Client{
		Transport:     tr,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

// CloseIdleConnections releases pooled idle connections cleanly on shutdown.
func (p *Client) CloseIdleConnections() {
	if p != nil && p.client != nil {
		p.client.CloseIdleConnections()
	}
}

type StatusError int

func (e StatusError) Error() string { return "upstream did not return 200" }
func Retryable(err error) bool {
	var status StatusError
	var n net.Error
	return (errors.As(err, &status) && (status == 429 || status >= 500 && status < 600)) ||
		(errors.As(err, &n) && n.Timeout())
}

// AttributableFailure returns true only for upstream health failures that should
// feed the circuit breaker: 5xx, dial/connect/TLS errors, or pre-first-event
// timeouts. Cancellations, 4xx, and 429 return false.
func AttributableFailure(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	var status StatusError
	if errors.As(err, &status) {
		return status >= 500 && status < 600
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var n net.Error
	if errors.As(err, &n) {
		return true
	}
	var opErr *net.OpError
	return errors.As(err, &opErr)
}

func IsRateLimit429(err error) bool {
	var status StatusError
	return errors.As(err, &status) && status == 429
}

func (p *Client) open(ctx context.Context, body []byte, accept string) (*http.Response, error) {
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, p.endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	r.GetBody = nil
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Accept", accept)
	if p.key != "" {
		r.Header.Set("Authorization", "Bearer "+p.key)
	}
	resp, err := p.client.Do(r)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, StatusError(resp.StatusCode)
	}
	return resp, nil
}

func (p *Client) Complete(ctx context.Context, body []byte) (Reply, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	resp, err := p.open(ctx, body, "application/json")
	if err != nil {
		return Reply{}, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	if err != nil {
		return Reply{}, err
	}
	if len(data) > maxResponse {
		return Reply{}, errors.New("upstream response too large")
	}
	var envelope struct {
		Choices []struct {
			Message *struct {
				Role    string
				Content *string
			}
		}
		Usage *struct {
			Prompt     *int64 `json:"prompt_tokens"`
			Completion *int64 `json:"completion_tokens"`
		}
	}
	if err := json.Unmarshal(data, &envelope); err != nil || len(envelope.Choices) == 0 {
		return Reply{}, errors.New("invalid upstream completion")
	}
	for _, choice := range envelope.Choices {
		if choice.Message == nil || choice.Message.Role != "assistant" || choice.Message.Content == nil {
			return Reply{}, errors.New("unsupported upstream message")
		}
	}
	reply := Reply{Body: data}
	if u := envelope.Usage; u != nil && u.Prompt != nil && u.Completion != nil && *u.Prompt >= 0 && *u.Completion >= 0 {
		reply.Usage = &Usage{Prompt: *u.Prompt, Completion: *u.Completion}
	}
	return reply, nil
}
