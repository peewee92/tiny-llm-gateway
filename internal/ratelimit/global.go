package ratelimit

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// Single-script check-before-write limiter: rejects without consuming any budget.
var bucket = redis.NewScript(`
local n=tonumber(redis.call('GET',KEYS[1]) or '0')
if n>=tonumber(ARGV[1]) then return 0 end
if redis.call('INCR',KEYS[1])==1 then redis.call('EXPIREAT',KEYS[1],tonumber(ARGV[2])) end
return 1
`)

// Atomically check every key/limit pair before incrementing any bucket.
// Returns 0 when allowed, or the 1-based index of the first exhausted bucket.
var dualBucket = redis.NewScript(`
local count = #KEYS
for i = 1, count do
    local n = tonumber(redis.call('GET', KEYS[i]) or '0')
    local lim = tonumber(ARGV[i])
    if n >= lim then return i end
end
local expireAt = tonumber(ARGV[count + 1])
for i = 1, count do
    if redis.call('INCR', KEYS[i]) == 1 then redis.call('EXPIREAT', KEYS[i], expireAt) end
end
return 0
`)

func minuteWindow(now time.Time) (minuteUnix, expireAt, retryAfter int64) {
	u := now.UTC().Truncate(time.Minute)
	minuteUnix = u.Unix()
	end := minuteUnix + 60
	expireAt = end + 60
	retryAfter = max(int64(1), end-now.UTC().Unix())
	return minuteUnix, expireAt, retryAfter
}

// AllowGlobal caps aggregate load regardless of how many credentials are held.
func (g *Guard) AllowGlobal(ctx context.Context, kind string, limit int) (bool, error) {
	ok, _, err := g.AllowGlobalAt(ctx, kind, limit, time.Now())
	return ok, err
}

func (g *Guard) AllowGlobalAt(ctx context.Context, kind string, limit int, now time.Time) (bool, int64, error) {
	win, expireAt, retryAfter := minuteWindow(now)
	key := fmt.Sprintf("%s:global:%s:%d", g.Prefix, kind, win)
	n, err := bucket.Run(ctx, g.Redis, []string{key}, limit, expireAt).Int()
	if err != nil {
		return false, 0, err
	}
	return n == 1, retryAfter, nil
}

// AllowIssue checks both the global issue limit and an optional hashed source-IP
// limit in a single Redis script so an exhausted IP never consumes global budget.
// Returns ("", 0, nil) when allowed, or ("global"|"ip", retryAfter, nil).
func (g *Guard) AllowIssue(ctx context.Context, globalLimit, ipLimit int, ipHash string, now time.Time) (string, int64, error) {
	win, expireAt, retryAfter := minuteWindow(now)
	globalKey := fmt.Sprintf("%s:global:issue:%d", g.Prefix, win)
	if ipHash == "" || ipLimit <= 0 {
		n, err := bucket.Run(ctx, g.Redis, []string{globalKey}, globalLimit, expireAt).Int()
		if err != nil {
			return "", 0, err
		}
		if n != 1 {
			return "global", retryAfter, nil
		}
		return "", 0, nil
	}
	ipKey := fmt.Sprintf("%s:issue_ip:%s:%d", g.Prefix, ipHash[:min(len(ipHash), 32)], win)
	// Check IP first so a single noisy source returns "ip" without draining global quota.
	idx, err := dualBucket.Run(ctx, g.Redis, []string{ipKey, globalKey}, ipLimit, globalLimit, expireAt).Int()
	if err != nil {
		return "", 0, err
	}
	switch idx {
	case 0:
		return "", 0, nil
	case 1:
		return "ip", retryAfter, nil
	default:
		return "global", retryAfter, nil
	}
}

// AllowRead checks global and per-key read budgets (and optional summary sub-budgets)
// in one Redis script before incrementing any counter.
// Returns ("", 0, nil) when allowed, or ("global"|"rpm", retryAfter, nil).
func (g *Guard) AllowRead(ctx context.Context, keyID int64, isSummary bool, globalRead, keyRead, globalSummary, keySummary int, now time.Time) (string, int64, error) {
	win, expireAt, retryAfter := minuteWindow(now)
	globalReadKey := fmt.Sprintf("%s:global:read:%d", g.Prefix, win)
	keyReadKey := fmt.Sprintf("%s:read:{%d}:%d", g.Prefix, keyID, win)
	keys := []string{globalReadKey, keyReadKey}
	args := []any{globalRead, keyRead}
	if isSummary {
		keys = append(keys,
			fmt.Sprintf("%s:global:summary:%d", g.Prefix, win),
			fmt.Sprintf("%s:summary:{%d}:%d", g.Prefix, keyID, win),
		)
		args = append(args, globalSummary, keySummary)
	}
	args = append(args, expireAt)
	idx, err := dualBucket.Run(ctx, g.Redis, keys, args...).Int()
	if err != nil {
		return "", 0, err
	}
	switch idx {
	case 0:
		return "", 0, nil
	case 1, 3:
		return "global", retryAfter, nil
	default:
		return "rpm", retryAfter, nil
	}
}
