package httpapi

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"net/http"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"

	"tiny-llm-gateway/internal/config"
	"tiny-llm-gateway/internal/store"
)

var errAuthBusy = errors.New("auth concurrency limit reached")

type authenticator struct {
	redis   *redis.Client
	lookup  func(context.Context, string) (store.Key, error)
	group   singleflight.Group
	gate    chan struct{}
	missSem chan struct{}
}

const authPrefix = "tiny:auth:v3:"

func newAuthenticator(cache *redis.Client, lookup func(context.Context, string) (store.Key, error), maxInflight, maxMiss int) authenticator {
	if maxInflight <= 0 {
		maxInflight = 32
	}
	if maxMiss <= 0 {
		maxMiss = 8
	}
	return authenticator{
		redis:   cache,
		lookup:  lookup,
		gate:    make(chan struct{}, maxInflight),
		missSem: make(chan struct{}, maxMiss),
	}
}

func (a *authenticator) authenticate(ctx context.Context, h http.Header) (store.Key, error) {
	// Cheap pre-auth concurrency guard before parsing/touching Redis or PostgreSQL.
	if a.gate != nil {
		select {
		case a.gate <- struct{}{}:
			defer func() { <-a.gate }()
		default:
			return store.Key{}, errAuthBusy
		}
	}
	scheme, token, ok := strings.Cut(h.Get("Authorization"), " ")
	if len(h.Values("Authorization")) != 1 || !ok || !strings.EqualFold(scheme, "Bearer") ||
		token == "" || len(token) > 1024 || strings.ContainsAny(token, " \t\r\n") {
		return store.Key{}, sql.ErrNoRows
	}
	digest := config.KeyHash(token)
	// Coalesce both cache reads and database misses under an independent 2s
	// context so the first waiter cancelling never aborts other waiters.
	// Acquire missSem only when falling through to PostgreSQL (cache miss or
	// invalid cache entry) so warm Redis hits are never blocked by cold misses.
	result := a.group.DoChan(digest, func() (any, error) {
		lookupCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		name := authPrefix + digest
		data, err := a.redis.Get(lookupCtx, name).Bytes()
		if err == nil {
			var key store.Key
			if json.Unmarshal(data, &key) == nil && key.ID > 0 && key.RPMLimit > 0 &&
				(key.MaxAttempts == 1 || key.MaxAttempts == 2) &&
				(key.DailyQuotaLimit == nil || *key.DailyQuotaLimit >= 0) &&
				(key.OnQuotaExceeded == "reject" || key.OnQuotaExceeded == "fallback_mock") {
				if key.ExpiresAt != nil && !time.Now().Before(*key.ExpiresAt) {
					return nil, sql.ErrNoRows
				}
				return key, nil
			}
			// Invalid entries must never authorize a request; reload from the source.
		} else if !errors.Is(err, redis.Nil) {
			return nil, err
		}
		key, err := a.lookupBounded(lookupCtx, digest)
		if err != nil {
			return nil, err
		}
		data, err = json.Marshal(key)
		if err != nil {
			return nil, err
		}
		ttl := time.Duration(270+rand.IntN(61)) * time.Second
		if key.ExpiresAt != nil {
			ttl = min(ttl, time.Until(*key.ExpiresAt))
			if ttl < time.Millisecond {
				return nil, sql.ErrNoRows
			}
		}
		if err := a.redis.Set(lookupCtx, name, data, ttl).Err(); err != nil {
			return nil, err
		}
		return key, nil
	})
	select {
	case <-ctx.Done():
		return store.Key{}, ctx.Err()
	case res := <-result:
		if res.Err != nil {
			return store.Key{}, res.Err
		}
		return res.Val.(store.Key), nil
	}
}

// Release the database slot before the Redis fill; singleflight still covers both.
func (a *authenticator) lookupBounded(ctx context.Context, digest string) (store.Key, error) {
	if a.missSem != nil {
		select {
		case a.missSem <- struct{}{}:
			defer func() { <-a.missSem }()
		default:
			return store.Key{}, errAuthBusy
		}
	}
	return a.lookup(ctx, digest)
}
