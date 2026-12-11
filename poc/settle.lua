-- Records what Postgres decided. KEYS as in gate.lua. ARGV: 1 user id   2 my order id   3 order id Postgres returned ('' = none)
redis.call('ZREM', KEYS[3], ARGV[1])
local qty, id = string.match(redis.call('GET', KEYS[2]) or '', '^PENDING:(%d+):(.+)$')
if ARGV[3] ~= '' then
  if id and id ~= ARGV[3] then redis.call('INCRBY', KEYS[1], qty) end   -- had an older order: spare permit goes back
  redis.call('SET', KEYS[2], 'WON:' .. ARGV[3])
elseif id == ARGV[2] then redis.call('DEL', KEYS[2]) end                -- no ticket: he may try again
