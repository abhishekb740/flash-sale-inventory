-- Sets the counter to the free rows in Postgres, but never while anyone's permit is reserved.
if redis.call('ZCARD', KEYS[3]) > 0 then return 0 end
redis.call('SET', KEYS[1], ARGV[1])
return 1
