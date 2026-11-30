-- Delete the lock only if it still holds the caller's owner token. KEYS[1] lock. ARGV: owner token.
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
