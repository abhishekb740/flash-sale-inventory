-- KEYS: 1 tickets left   2 this user's claim   3 permits waiting for Postgres (sorted by deadline)
-- ARGV: 1 qty   2 order id   3 user id
local mine = redis.call('GET', KEYS[2])
if mine then return mine end      -- 'PENDING:qty:order' = already has a permit, go finish in Postgres
                                  -- 'WON:order'         = already has tickets
local qty = tonumber(ARGV[1])
if not qty or qty < 1 or qty > 4 then return 'BAD_QTY' end   -- a negative qty would ADD stock
local left = tonumber(redis.call('GET', KEYS[1]))
if not left then return 'PAUSED' end                -- key missing = Redis lost state, so fail closed
if left <= 0 then return 'SOLD_OUT' end
if left < qty then return 'ONLY:' .. left end
redis.call('DECRBY', KEYS[1], qty)
redis.call('SET', KEYS[2], 'PENDING:' .. qty .. ':' .. ARGV[2])
local t = redis.call('TIME')
redis.call('ZADD', KEYS[3], t[1] * 1000 + math.floor(t[2] / 1000) + 10000, ARGV[3])   -- reserved for 10 s
return 'GRANTED'
