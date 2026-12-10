local voucherId = ARGV[1]
local userId = ARGV[2]
local orderId = ARGV[3]
local accessToken = ARGV[4]
local accessTokenEnabled = ARGV[5] == '1'
local time = redis.call('TIME')
local currentTime = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local stockKey = KEYS[1]
local orderKey = KEYS[2]
local metaKey = KEYS[3]
local accessTokenKey = KEYS[4]
local handoffKey = KEYS[5]
local recoveryKey = KEYS[6]
local acceptedKey = KEYS[7]
local acceptedUserKey = KEYS[8]
local acceptedAuditKey = KEYS[9]

if(redis.call('exists', recoveryKey) == 1) then
    return 8
end

-- 3.脚本业务
-- 3.1.获取秒杀活动开始时间和结束时间
local beginTime = tonumber(redis.call('hget', metaKey, 'beginTime'))
local endTime = tonumber(redis.call('hget', metaKey, 'endTime'))
local status = tonumber(redis.call('hget', metaKey, 'status'))
-- 3.2.判断秒杀活动配置是否存在
if(not currentTime or not beginTime or not endTime or not status) then
    -- 3.3.活动配置不存在，返回3
    return 3
end
-- 3.4.判断秒杀活动是否开始
if(currentTime < beginTime) then
    -- 3.5.秒杀尚未开始，返回4
    return 4
end
-- 3.6.判断秒杀活动是否结束
if(currentTime > endTime) then
    -- 3.7.秒杀已经结束，返回5
    return 5
end
-- 3.8.只有上架状态的秒杀券允许下单
if(status ~= 1) then
    return 6
end
-- 3.9.判断库存是否充足 get stockKey
local stock = redis.call('get', stockKey)
if(not stock or tonumber(stock) <= 0) then
    -- 3.10.库存不足，返回1
    return 1
end
-- 3.11.判断用户是否下单 SISMEMBER orderKey userId
if(redis.call('sismember', orderKey, userId) == 1) then
    -- 3.12.存在，说明是重复下单，返回2
    return 2
end
-- 3.13.资格令牌必须和预扣处于同一个Lua原子边界，避免令牌先被消费而预扣未发生
if accessTokenEnabled then
    local storedToken = redis.call('get', accessTokenKey)
    if not storedToken or storedToken ~= accessToken then
        return 7
    end
end
-- 3.14.消费资格令牌
if accessTokenEnabled then
    redis.call('del', accessTokenKey)
end
-- 3.15.扣库存 incrby stockKey -1
redis.call('incrby', stockKey, -1)
-- 3.16.下单（保存用户）sadd orderKey userId
redis.call('sadd', orderKey, userId)
-- 3.17.只写一条临时Handoff；Outbox提交后删除，不再维护Stream和Redis PROCESSING状态
local handoffMember = orderId .. '|' .. userId .. '|0'
redis.call('zadd', handoffKey, currentTime, handoffMember)
-- 保留受理凭证至终态和保留期结束，供故障时查询及逐单恢复。
redis.call('hset', acceptedKey, orderId, userId .. '|' .. voucherId .. '|' .. currentTime .. '|PROCESSING|0')
redis.call('hset', acceptedUserKey, userId, orderId)
redis.call('zadd', acceptedAuditKey, currentTime + 60000, orderId)
return 0
