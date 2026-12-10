local recoveryKey = KEYS[1]
if redis.call('GET', recoveryKey) == ARGV[1] then
    return redis.call('DEL', recoveryKey)
end
return 0
