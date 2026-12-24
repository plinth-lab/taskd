// Atomic Redis claim, completion and recovery primitives protect state even if a scoped lock expires.
package store

import "github.com/redis/go-redis/v9"

const luaClaimJob = `
if redis.call('HGET', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
if redis.call('EXISTS', KEYS[5]) == 1 then return 0 end
if ARGV[6] ~= '' then
  local holder = redis.call('HGET', KEYS[6], ARGV[6])
  if holder and redis.call('EXISTS', ARGV[8] .. holder) == 1 then return 0 end
end
local cap = tonumber(ARGV[9])
if cap > 0 then
  local active = 0
  for _, id in ipairs(redis.call('SMEMBERS', KEYS[4])) do
    if redis.call('EXISTS', ARGV[8] .. id) == 1 then active = active + 1 end
  end
  if active >= cap then return 0 end
end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[3])
redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('SADD', KEYS[3], ARGV[1])
redis.call('SADD', KEYS[4], ARGV[1])
redis.call('SET', KEYS[5], ARGV[4], 'PX', ARGV[5])
if ARGV[6] ~= '' then redis.call('HSET', KEYS[6], ARGV[6], ARGV[1]) end
return 1
`

const luaFinishJob = `
if redis.call('GET', KEYS[5]) ~= ARGV[4] then return 0 end
if redis.call('HGET', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[3])
redis.call('SREM', KEYS[3], ARGV[1])
redis.call('SREM', KEYS[4], ARGV[1])
redis.call('DEL', KEYS[5])
if ARGV[5] ~= '' and redis.call('HGET', KEYS[6], ARGV[5]) == ARGV[1] then
  redis.call('HDEL', KEYS[6], ARGV[5])
end
if ARGV[6] == 'pending' then
  redis.call('ZADD', KEYS[2], ARGV[7], ARGV[1])
else
  if ARGV[8] ~= '' and redis.call('GET', KEYS[7]) == ARGV[1] then
    redis.call('DEL', KEYS[7])
  end
  if KEYS[8] and KEYS[8] ~= '' then
    if ARGV[6] == 'succeeded' then
      redis.call('HINCRBY', KEYS[8], 'succeeded', 1)
    elseif ARGV[6] == 'dead' or ARGV[6] == 'failed' then
      redis.call('HINCRBY', KEYS[8], 'dead', 1)
    end
  end
end
return 1
`

var luaRecoverJob = redis.NewScript(`
if redis.call('EXISTS', KEYS[5]) == 1 then return 0 end
if redis.call('HGET', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[3])
redis.call('SREM', KEYS[3], ARGV[1])
redis.call('SREM', KEYS[4], ARGV[1])
if ARGV[4] ~= '' and redis.call('HGET', KEYS[6], ARGV[4]) == ARGV[1] then
  redis.call('HDEL', KEYS[6], ARGV[4])
end
redis.call('ZADD', KEYS[2], ARGV[5], ARGV[1])
return 1
`)

// transitionKeys keeps job and auxiliary indexes in the same atomic operation.
func (s *RedisStore) transitionKeys(j *Job) []string {
	return []string{s.k("jobs"), s.readyKey(j.Queue), s.runningKey(),
		s.queueRunningKey(j.Queue), s.leaseKey(j.ID), s.partKey(j.Queue)}
}

// Startup index repair must not replay a stale HGETALL snapshot over a newer claim.
const luaSyncJobIndexes = `
if redis.call('HGET', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
if ARGV[3] == 'pending' then
  redis.call('ZADD', KEYS[2], ARGV[5], ARGV[1])
elseif ARGV[3] == 'running' then
  redis.call('SADD', KEYS[3], ARGV[1])
  redis.call('SADD', KEYS[4], ARGV[1])
  if ARGV[4] ~= '' then
    local holder = redis.call('HGET', KEYS[6], ARGV[4])
    if not holder or (redis.call('EXISTS', ARGV[6] .. holder) == 0 and redis.call('EXISTS', KEYS[5]) == 1) then
      redis.call('HSET', KEYS[6], ARGV[4], ARGV[1])
    end
  end
end
return 1
`
