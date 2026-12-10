local stockKey = KEYS[1]
local orderKey = KEYS[2]
local recoveryKey = KEYS[3]
local stagingOrderKey = KEYS[4]
local recoveryToken = ARGV[1]
local expectedStock = ARGV[2]

if redis.call('GET', recoveryKey) ~= recoveryToken then
    return 0
end

redis.call('SET', stockKey, expectedStock)
redis.call('DEL', orderKey)
if redis.call('EXISTS', stagingOrderKey) == 1 then
    redis.call('SREM', stagingOrderKey, '__hmdp_rebuild_staging__')
    if redis.call('SCARD', stagingOrderKey) > 0 then
        redis.call('RENAME', stagingOrderKey, orderKey)
    else
        redis.call('DEL', stagingOrderKey)
    end
end
redis.call('DEL', recoveryKey)
return 1
