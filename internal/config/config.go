package config

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"strconv"
	"strings"
)

type Config struct {
	DatabaseURL string
	RedisURL    string
	Seeds       SeedHashes
}

type SeedHashes struct {
	Demo, EvalV1, EvalV2 string
}

// Limits holds operator-configurable rate and concurrency protection bounds.
// Zero-trust defaults: forwarded headers are ignored unless TrustedProxyCIDRs
// and TrustedProxyHops are both explicitly configured.
type Limits struct {
	DemoIssueGlobalRPM       int
	DemoIssueIPRPM           int
	DemoIssueIPLimitOn       bool
	GlobalChatRPM            int
	GlobalReadRPM            int
	KeyReadRPM               int
	GlobalSummaryRPM         int
	KeySummaryRPM            int
	AuthMaxInflight          int
	AuthMaxMissInflight      int
	ReadMaxInflight          int
	SummaryMaxInflight       int
	TrustedProxyCIDRs        []netip.Prefix
	TrustedProxyHops         int
	ChatGlobalMax            int
	ChatDemoKeyMax           int
	ChatKeyMax               int
	ChatQueueCapacity        int
	ChatQueueMaxWaitMS       int
	ChatQueueAllowedKeys     map[int64]bool
	UpstreamKeepAlive        bool
	UpstreamMaxIdleConns     int
	CircuitBreakerEnabled    bool
	CircuitBreakerThreshold  int
	CircuitBreakerCooldownMS int
}

func DefaultLimits() Limits {
	return Limits{
		DemoIssueGlobalRPM:       20,
		DemoIssueIPRPM:           3,
		DemoIssueIPLimitOn:       true,
		GlobalChatRPM:            200,
		GlobalReadRPM:            120,
		KeyReadRPM:               60,
		GlobalSummaryRPM:         30,
		KeySummaryRPM:            15,
		AuthMaxInflight:          32,
		AuthMaxMissInflight:      8,
		ReadMaxInflight:          4,
		SummaryMaxInflight:       2,
		ChatGlobalMax:            16,
		ChatDemoKeyMax:           2,
		ChatKeyMax:               6,
		ChatQueueCapacity:        0,
		ChatQueueMaxWaitMS:       800,
		UpstreamKeepAlive:        true,
		UpstreamMaxIdleConns:     16,
		CircuitBreakerEnabled:    false,
		CircuitBreakerThreshold:  5,
		CircuitBreakerCooldownMS: 15000,
	}
}

func envPositiveInt(name string, def int) (int, error) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return def, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer", name)
	}
	return v, nil
}

func envBool(name string, def bool) (bool, error) {
	raw := strings.ToLower(strings.TrimSpace(os.Getenv(name)))
	switch raw {
	case "":
		return def, nil
	case "1", "true", "on", "yes":
		return true, nil
	case "0", "false", "off", "no":
		return false, nil
	default:
		return false, fmt.Errorf("%s must be a boolean", name)
	}
}

func LoadLimits() (Limits, error) {
	l := DefaultLimits()
	var err error
	for _, spec := range []struct {
		name string
		dst  *int
	}{
		{"DEMO_ISSUE_GLOBAL_RPM", &l.DemoIssueGlobalRPM},
		{"DEMO_ISSUE_IP_RPM", &l.DemoIssueIPRPM},
		{"GLOBAL_CHAT_RPM", &l.GlobalChatRPM},
		{"GLOBAL_READ_RPM", &l.GlobalReadRPM},
		{"KEY_READ_RPM", &l.KeyReadRPM},
		{"GLOBAL_SUMMARY_RPM", &l.GlobalSummaryRPM},
		{"KEY_SUMMARY_RPM", &l.KeySummaryRPM},
		{"AUTH_MAX_INFLIGHT", &l.AuthMaxInflight},
		{"AUTH_MAX_MISS_INFLIGHT", &l.AuthMaxMissInflight},
		{"READ_MAX_INFLIGHT", &l.ReadMaxInflight},
		{"SUMMARY_MAX_INFLIGHT", &l.SummaryMaxInflight},
		{"CHAT_GLOBAL_MAX_INFLIGHT", &l.ChatGlobalMax},
		{"CHAT_DEMO_KEY_MAX_INFLIGHT", &l.ChatDemoKeyMax},
		{"CHAT_KEY_MAX_INFLIGHT", &l.ChatKeyMax},
		{"CHAT_QUEUE_MAX_WAIT_MS", &l.ChatQueueMaxWaitMS},
		{"UPSTREAM_MAX_IDLE_CONNS", &l.UpstreamMaxIdleConns},
		{"CIRCUIT_BREAKER_FAILURE_THRESHOLD", &l.CircuitBreakerThreshold},
		{"CIRCUIT_BREAKER_COOLDOWN_MS", &l.CircuitBreakerCooldownMS},
	} {
		*spec.dst, err = envPositiveInt(spec.name, *spec.dst)
		if err != nil {
			return Limits{}, err
		}
	}
	if raw := strings.TrimSpace(os.Getenv("CHAT_QUEUE_CAPACITY")); raw != "" {
		capVal, cerr := strconv.Atoi(raw)
		if cerr != nil || capVal < 0 {
			return Limits{}, errors.New("CHAT_QUEUE_CAPACITY must be a non-negative integer")
		}
		l.ChatQueueCapacity = capVal
	}
	if raw := strings.TrimSpace(os.Getenv("CHAT_QUEUE_ALLOWED_KEY_IDS")); raw != "" {
		allowed := make(map[int64]bool)
		for _, part := range strings.Split(raw, ",") {
			idVal, ierr := strconv.ParseInt(strings.TrimSpace(part), 10, 64)
			if ierr != nil || idVal <= 0 {
				return Limits{}, errors.New("CHAT_QUEUE_ALLOWED_KEY_IDS must contain positive integer key IDs")
			}
			allowed[idVal] = true
		}
		l.ChatQueueAllowedKeys = allowed
	}
	if l.SummaryMaxInflight > l.ReadMaxInflight {
		return Limits{}, errors.New("SUMMARY_MAX_INFLIGHT must not exceed READ_MAX_INFLIGHT")
	}
	l.DemoIssueIPLimitOn, err = envBool("DEMO_ISSUE_IP_LIMIT_ENABLED", l.DemoIssueIPLimitOn)
	if err != nil {
		return Limits{}, err
	}
	l.UpstreamKeepAlive, err = envBool("UPSTREAM_KEEP_ALIVE", l.UpstreamKeepAlive)
	if err != nil {
		return Limits{}, err
	}
	l.CircuitBreakerEnabled, err = envBool("CIRCUIT_BREAKER_ENABLED", l.CircuitBreakerEnabled)
	if err != nil {
		return Limits{}, err
	}
	if raw := strings.TrimSpace(os.Getenv("TRUSTED_PROXY_CIDRS")); raw != "" {
		for _, part := range strings.Split(raw, ",") {
			p, perr := netip.ParsePrefix(strings.TrimSpace(part))
			if perr != nil {
				return Limits{}, errors.New("TRUSTED_PROXY_CIDRS contains an invalid CIDR")
			}
			l.TrustedProxyCIDRs = append(l.TrustedProxyCIDRs, p.Masked())
		}
	}
	if raw := strings.TrimSpace(os.Getenv("TRUSTED_PROXY_HOPS")); raw != "" {
		hops, herr := strconv.Atoi(raw)
		if herr != nil || hops < 0 {
			return Limits{}, errors.New("TRUSTED_PROXY_HOPS must be a non-negative integer")
		}
		l.TrustedProxyHops = hops
	}
	if l.TrustedProxyHops > 0 && len(l.TrustedProxyCIDRs) == 0 {
		return Limits{}, errors.New("TRUSTED_PROXY_HOPS requires TRUSTED_PROXY_CIDRS")
	}
	return l, nil
}

// ClientIPHash returns a SHA-256 hex digest of the validated source address
// without exposing the raw address. Forwarded headers are ignored unless the
// direct peer belongs to TrustedProxyCIDRs and TrustedProxyHops > 0.
// If a trusted proxy sends a missing/malformed chain, it returns "" so callers
// fail back to the global cap instead of attributing all visitors to the proxy.
func (l Limits) ClientIPHash(remoteAddr string, xffValues []string) string {
	addr, ok := parsePeerAddr(remoteAddr)
	if !ok {
		return ""
	}
	if l.isTrustedProxy(addr) && l.TrustedProxyHops > 0 {
		chain := parseForwardedChain(xffValues)
		if len(chain) < l.TrustedProxyHops {
			return ""
		}
		addr = chain[len(chain)-l.TrustedProxyHops]
	}
	return KeyHash("ip:" + addr.Unmap().String())
}

func (l Limits) isTrustedProxy(addr netip.Addr) bool {
	unmapped := addr.Unmap()
	for _, p := range l.TrustedProxyCIDRs {
		if p.Contains(unmapped) || p.Contains(addr) {
			return true
		}
	}
	return false
}

func parsePeerAddr(remoteAddr string) (netip.Addr, bool) {
	if ap, err := netip.ParseAddrPort(strings.TrimSpace(remoteAddr)); err == nil {
		return ap.Addr(), true
	}
	if a, err := netip.ParseAddr(strings.TrimSpace(remoteAddr)); err == nil {
		return a, true
	}
	return netip.Addr{}, false
}

func parseForwardedChain(values []string) []netip.Addr {
	var out []netip.Addr
	for _, header := range values {
		for _, part := range strings.Split(header, ",") {
			token := strings.TrimSpace(part)
			if token == "" {
				continue
			}
			a, err := netip.ParseAddr(token)
			if err != nil {
				return nil
			}
			out = append(out, a)
		}
	}
	return out
}

func KeyHash(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

func Load() (Config, error) {
	cfg := Config{DatabaseURL: os.Getenv("DATABASE_URL"), RedisURL: os.Getenv("REDIS_URL")}
	if cfg.DatabaseURL == "" || cfg.RedisURL == "" {
		return Config{}, errors.New("DATABASE_URL and REDIS_URL are required")
	}
	seen := make(map[string]bool)
	for _, field := range []struct {
		name string
		hash *string
	}{
		{"SEED_DEMO_KEY", &cfg.Seeds.Demo},
		{"SEED_EVAL_V1_KEY", &cfg.Seeds.EvalV1},
		{"SEED_EVAL_V2_KEY", &cfg.Seeds.EvalV2},
	} {
		token := os.Getenv(field.name)
		if token == "" || strings.ContainsAny(token, " \t\r\n") || len(token) > 1024 {
			return Config{}, fmt.Errorf("%s must be a nonempty bearer token of at most 1024 bytes", field.name)
		}
		digest := KeyHash(token)
		if seen[digest] {
			return Config{}, errors.New("seed keys must be distinct")
		}
		seen[digest] = true
		*field.hash = digest
	}
	return cfg, nil
}
