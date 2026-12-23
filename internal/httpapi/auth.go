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

type authenticator struct {
	redis  *redis.Client
	lookup func(context.Context, string) (store.Key, error)
	group  singleflight.Group
}

const authPrefix = "tiny:auth:v3:"

func (a *authenticator) authenticate(ctx context.Context, h http.Header) (store.Key, error) {
	scheme, token, ok := strings.Cut(h.Get("Authorization"), " ")
	if len(h.Values("Authorization")) != 1 || !ok || !strings.EqualFold(scheme, "Bearer") ||
		token == "" || len(token) > 1024 || strings.ContainsAny(token, " \t\r\n") {
		return store.Key{}, sql.ErrNoRows
	}
	digest := config.KeyHash(token)
	// Coalesce both the cache read and the database miss. A waiting client can still leave early.
	result := a.group.DoChan(digest, func() (any, error) {
		name := authPrefix + digest
		data, err := a.redis.Get(ctx, name).Bytes()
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
		key, err := a.lookup(ctx, digest)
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
		if err := a.redis.Set(ctx, name, data, ttl).Err(); err != nil {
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
