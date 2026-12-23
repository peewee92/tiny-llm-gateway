package ratelimit

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

var bucket = redis.NewScript(`
local n=tonumber(redis.call('GET',KEYS[1]) or '0')
if n>=tonumber(ARGV[1]) then return 0 end
if redis.call('INCR',KEYS[1])==1 then redis.call('EXPIRE',KEYS[1],120) end
return 1
`)

// AllowGlobal caps aggregate load regardless of how many credentials are held.
func (g *Guard) AllowGlobal(ctx context.Context, kind string, limit int) (bool, error) {
	key := fmt.Sprintf("%s:global:%s:%d", g.Prefix, kind, time.Now().Unix()/60)
	n, err := bucket.Run(ctx, g.Redis, []string{key}, limit).Int()
	return n == 1, err
}
