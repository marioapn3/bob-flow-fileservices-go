package redislimit

import (
	"context"
	"crypto/sha256"
	"encoding/hex"

	"github.com/redis/go-redis/v9"
)

var take = redis.NewScript(`
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local current = redis.call('HMGET', KEYS[1], 'tokens', 'updated')
local tokens = tonumber(current[1]) or 60
local last = tonumber(current[2]) or now
tokens = math.min(60, tokens + math.max(0, now - last) * 0.002)
local allowed = 0
if tokens >= 1 then tokens = tokens - 1; allowed = 1 end
redis.call('HSET', KEYS[1], 'tokens', tokens, 'updated', now)
redis.call('PEXPIRE', KEYS[1], 60000)
return allowed
`)

func Allow(ctx context.Context, client *redis.Client, owner string) (bool, error) {
	hash := sha256.Sum256([]byte(owner))
	ok, err := take.Run(ctx, client, []string{"blob-flow:upload:" + hex.EncodeToString(hash[:])}).Int()
	return ok == 1, err
}
