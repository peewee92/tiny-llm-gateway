package ratelimit

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"tiny-llm-gateway/internal/store"
)

type Guard struct {
	Redis  *redis.Client
	Store  *store.Store
	Prefix string
}

type Ticket struct {
	RPMFull, DayFull             bool
	Remaining, Reset, RetryAfter int64
	dayKey, member               string
	until                        int64
	client                       *redis.Client
}

// Score zero holds the durable count from the last cold start. Positive
// scores are individual attempts: provisional for 30s, then until midnight.
// A cold probe (-1) performs no writes, including no RPM increment.
var reserve = redis.NewScript(`
local now, rpm, limit, first, minuteEnd, dayEnd, baseline =
    tonumber(ARGV[1]),tonumber(ARGV[2]),tonumber(ARGV[3]),tonumber(ARGV[4]),
    tonumber(ARGV[5]),tonumber(ARGV[6]),tonumber(ARGV[7])
local count = tonumber(redis.call('GET', KEYS[1]) or '0')
if first == 1 and count >= rpm then return {1,0} end
local full = false
if limit >= 0 then
    local base = redis.call('ZRANGE', KEYS[2], 0, 0)[1]
    if not base then
        if baseline < 0 then return {-1,0} end
        redis.call('ZADD',KEYS[2],0,tostring(baseline))
        redis.call('EXPIREAT',KEYS[2],dayEnd)
        base = baseline
    end
    redis.call('ZREMRANGEBYSCORE',KEYS[2],1,now)
    full = tonumber(base) + redis.call('ZCARD',KEYS[2]) - 1 >= limit
    if not full then redis.call('ZADD',KEYS[2],'NX',now+30,ARGV[8]) end
end
if first == 1 then
    count = redis.call('INCR',KEYS[1])
    if count == 1 then redis.call('EXPIREAT',KEYS[1],minuteEnd) end
end
return {full and 2 or 0,math.max(0,rpm-count)}
`)

var reserveRPM = redis.NewScript(`
local rpm, minuteEnd = tonumber(ARGV[1]), tonumber(ARGV[2])
local count = tonumber(redis.call('GET', KEYS[1]) or '0')
if count >= rpm then return {1, 0} end
count = redis.call('INCR', KEYS[1])
if count == 1 then redis.call('EXPIREAT', KEYS[1], minuteEnd) end
return {0, math.max(0, rpm - count)}
`)

var reserveDay = redis.NewScript(`
local now, limit, dayEnd, baseline =
    tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3]), tonumber(ARGV[4])
if limit < 0 then return 0 end
local base = redis.call('ZRANGE', KEYS[1], 0, 0)[1]
if not base then
    if baseline < 0 then return -1 end
    redis.call('ZADD', KEYS[1], 0, tostring(baseline))
    redis.call('EXPIREAT', KEYS[1], dayEnd)
    base = baseline
end
redis.call('ZREMRANGEBYSCORE', KEYS[1], 1, now)
if tonumber(base) + redis.call('ZCARD', KEYS[1]) - 1 >= limit then return 2 end
redis.call('ZADD', KEYS[1], 'NX', now + 30, ARGV[5])
return 0
`)

// ReserveRPM checks and increments only the per-key minute bucket so replays
// and content-blocked requests keep occupying RPM without reserving daily quota.
func (g *Guard) ReserveRPM(ctx context.Context, key store.Key, now time.Time) (Ticket, error) {
	minute := now.UTC().Truncate(time.Minute)
	minuteEnd := minute.Unix() + 60
	minuteKey := fmt.Sprintf("%s:{%d}:m:%d", g.Prefix, key.ID, minute.Unix())
	resp, err := reserveRPM.Run(ctx, g.Redis, []string{minuteKey}, key.RPMLimit, minuteEnd).Int64Slice()
	if err != nil {
		return Ticket{}, err
	}
	return Ticket{
		RPMFull:    resp[0] == 1,
		Remaining:  resp[1],
		Reset:      minuteEnd,
		RetryAfter: max(int64(1), minuteEnd-now.Unix()),
	}, nil
}

// ReserveDay reserves a provisional daily-quota slot only after replay checks
// and concurrency/queue acquisition succeed.
func (g *Guard) ReserveDay(ctx context.Context, key store.Key, id string, attempt int, mock bool, now time.Time) (Ticket, error) {
	var ticket Ticket
	if id == "" || attempt < 1 || attempt > 2 || attempt > key.MaxAttempts {
		return ticket, store.ErrDispatchDenied
	}
	if key.DailyQuotaLimit == nil {
		return ticket, nil
	}
	limit := *key.DailyQuotaLimit
	day := now.UTC().Truncate(24 * time.Hour)
	dayEnd := day.Unix() + 86400
	dayKey := fmt.Sprintf("%s:{%d}:d:%t:%d", g.Prefix, key.ID, mock, day.Unix())
	member := fmt.Sprintf("%s:%d", id, attempt)
	run := func(base int64) (int64, error) {
		return reserveDay.Run(ctx, g.Redis, []string{dayKey}, now.Unix(), limit, dayEnd, base, member).Int64()
	}
	code, err := run(-1)
	if err != nil {
		return ticket, err
	}
	if code == -1 {
		base, err := g.Store.DayUsage(ctx, key.ID, day, mock)
		if err != nil {
			return ticket, err
		}
		code, err = run(base)
		if err != nil {
			return ticket, err
		}
	}
	ticket.DayFull = code == 2
	if code == 0 {
		ticket.client, ticket.dayKey, ticket.member, ticket.until = g.Redis, dayKey, member, dayEnd
	}
	return ticket, nil
}

func (g *Guard) Reserve(ctx context.Context, key store.Key, id string, attempt int, mock bool, now time.Time) (Ticket, error) {
	var ticket Ticket
	if id == "" || attempt < 1 || attempt > 2 || attempt > key.MaxAttempts {
		return ticket, store.ErrDispatchDenied
	}
	minute := now.UTC().Truncate(time.Minute)
	day := now.UTC().Truncate(24 * time.Hour)
	minuteEnd, dayEnd := minute.Unix()+60, day.Unix()+86400
	prefix := fmt.Sprintf("%s:{%d}", g.Prefix, key.ID)
	minuteKey := fmt.Sprintf("%s:m:%d", prefix, minute.Unix())
	dayKey := fmt.Sprintf("%s:d:%t:%d", prefix, mock, day.Unix())
	member := fmt.Sprintf("%s:%d", id, attempt)
	limit := -1
	if key.DailyQuotaLimit != nil {
		limit = *key.DailyQuotaLimit
	}
	run := func(base int64) ([]int64, error) {
		return reserve.Run(ctx, g.Redis, []string{minuteKey, dayKey}, now.Unix(), key.RPMLimit,
			limit, 2-attempt, minuteEnd, dayEnd, base, member).Int64Slice()
	}
	resp, err := run(-1)
	if err != nil {
		return ticket, err
	}
	if resp[0] == -1 {
		base, err := g.Store.DayUsage(ctx, key.ID, day, mock)
		if err != nil {
			return ticket, err
		}
		resp, err = run(base)
		if err != nil {
			return ticket, err
		}
	}
	ticket = Ticket{RPMFull: resp[0] == 1, DayFull: resp[0] == 2, Remaining: resp[1],
		Reset: minuteEnd, RetryAfter: minuteEnd - now.Unix()}
	if resp[0] == 0 && limit >= 0 {
		ticket.client, ticket.dayKey, ticket.member, ticket.until = g.Redis, dayKey, member, dayEnd
	}
	return ticket, nil
}

var commit = redis.NewScript(`
local score=redis.call('ZSCORE',KEYS[1],ARGV[1])
if not score or tonumber(score)<=tonumber(ARGV[2]) then return 0 end
redis.call('ZADD',KEYS[1],'XX',ARGV[3],ARGV[1])
return 1
`)

// Confirm fails closed if the reservation was lost or crossed midnight.
func (t Ticket) Confirm(ctx context.Context, now time.Time) error {
	if t.DayFull || t.RPMFull {
		return store.ErrDispatchDenied
	}
	if t.client == nil {
		return nil
	}
	if now.Unix() >= t.until {
		return store.ErrDispatchDenied
	}
	n, err := commit.Run(ctx, t.client, []string{t.dayKey}, t.member, now.Unix(), t.until).Int()
	if err != nil {
		return err
	}
	if n != 1 {
		return errors.New("quota reservation expired")
	}
	return nil
}

// Release targets the original window and attempt. Repeating it is harmless.
func (t Ticket) Release(ctx context.Context) error {
	if t.client == nil {
		return nil
	}
	return t.client.ZRem(ctx, t.dayKey, t.member).Err()
}
