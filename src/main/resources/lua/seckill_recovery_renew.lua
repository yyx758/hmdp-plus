local recoveryKey = KEYS[1]
if redis.call('GET', recoveryKey) ~= ARGV[1] then
    return 0
end
return redis.call('EXPIRE', recoveryKey, ARGV[2])
