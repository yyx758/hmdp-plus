local stockKey = KEYS[1]
local orderKey = KEYS[2]
local subscriberKey = KEYS[3]
local subscribeQueueKey = KEYS[4]
local subscribeStatusKey = KEYS[5]
local handoffKey = KEYS[6]
local recoveryKey = KEYS[7]
local acceptedKey = KEYS[8]
local acceptedUserKey = KEYS[9]
local acceptedAuditKey = KEYS[10]

local voucherId = ARGV[1]
local userId = ARGV[2]
local orderId = ARGV[3]
local time = redis.call('TIME')
local currentTime = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local subscribeTtlMillis = tonumber(ARGV[4])

if redis.call('EXISTS', recoveryKey) == 1 then
    return 4
end

if redis.call('SISMEMBER', subscriberKey, userId) == 0 then
    redis.call('ZREM', subscribeQueueKey, userId)
    return 3
end

if redis.call('SISMEMBER', orderKey, userId) == 1 then
    redis.call('SREM', subscriberKey, userId)
    redis.call('ZREM', subscribeQueueKey, userId)
    redis.call('HSET', subscribeStatusKey, userId, '2')
    redis.call('PEXPIRE', subscribeStatusKey, subscribeTtlMillis)
    return 2
end

local stock = tonumber(redis.call('GET', stockKey))
if not stock or stock <= 0 then
    return 1
end

redis.call('DECR', stockKey)
redis.call('SADD', orderKey, userId)
redis.call('SREM', subscriberKey, userId)
redis.call('ZREM', subscribeQueueKey, userId)
redis.call('ZADD', handoffKey, currentTime, orderId .. '|' .. userId .. '|1')
redis.call('HSET', acceptedKey, orderId, userId .. '|' .. voucherId .. '|' .. currentTime .. '|PROCESSING|1')
redis.call('HSET', acceptedUserKey, userId, orderId)
redis.call('ZADD', acceptedAuditKey, currentTime + 60000, orderId)
return 0
