-- KEYS[1] zset of slots. ARGV: slot id.
return redis.call('ZREM', KEYS[1], ARGV[1])
