-- Puts an unused permit back on sale. KEYS as in gate.lua. ARGV: 1 user id   2 claim as the worker saw it
local now = redis.call('TIME')
local deadline = redis.call('ZSCORE', KEYS[3], ARGV[1])
if not deadline or tonumber(deadline) > now[1] * 1000 + math.floor(now[2] / 1000) then return 0 end
if redis.call('GET', KEYS[2]) ~= ARGV[2] then return 0 end   -- changed since: already settled or already released
redis.call('ZREM', KEYS[3], ARGV[1])
redis.call('DEL', KEYS[2])
redis.call('INCRBY', KEYS[1], string.match(ARGV[2], '^PENDING:(%d+):'))
return 1
