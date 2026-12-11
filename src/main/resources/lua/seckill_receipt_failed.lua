local receipt = redis.call('HGET', KEYS[1], ARGV[1])
if not receipt then return 0 end
local prefix = ARGV[2] .. '|' .. ARGV[3]
if receipt ~= prefix and string.sub(receipt, 1, #prefix + 1) ~= prefix .. '|' then
    return -1
end
local parts = {}
for part in string.gmatch(receipt, '[^|]+') do parts[#parts + 1] = part end
if parts[4] ~= 'PROCESSING' then return 0 end
redis.call('HSET', KEYS[1], ARGV[1], prefix .. '|' .. (parts[3] or '0') .. '|FAILED|' .. (parts[5] or '0'))
redis.call('ZADD', KEYS[2], tonumber(ARGV[4]), ARGV[1])
redis.call('ZREM', KEYS[4], ARGV[1])
if redis.call('HGET', KEYS[3], ARGV[2]) == ARGV[1] then
    redis.call('HDEL', KEYS[3], ARGV[2])
    redis.call('SREM', KEYS[5], ARGV[2])
end
return 1
