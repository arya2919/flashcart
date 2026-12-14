-- KEYS[1] = cart:{userId}
-- ARGV[1] = productId
-- ARGV[2] = cartTtlSeconds

local productId = ARGV[1]
local cartTtl = tonumber(ARGV[2])

if (not productId) or productId == '' or (not cartTtl) or cartTtl < 1 then
    return { 'INVALID_ARGS', '0' }
end

redis.call('HDEL', KEYS[1], productId)
local remaining = redis.call('HLEN', KEYS[1])
if remaining > 0 then
    redis.call('EXPIRE', KEYS[1], cartTtl)
end

return { 'REMOVED', tostring(remaining) }
