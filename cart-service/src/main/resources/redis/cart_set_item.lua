-- KEYS[1] = cart:{userId}
-- ARGV[1] = productId
-- ARGV[2] = quantity (0..maxQty)
-- ARGV[3] = maxDistinctItems
-- ARGV[4] = maxQuantityPerItem
-- ARGV[5] = cartTtlSeconds

local productId = ARGV[1]
local qty = tonumber(ARGV[2])
local maxItems = tonumber(ARGV[3])
local maxQty = tonumber(ARGV[4])
local cartTtl = tonumber(ARGV[5])

if (not productId) or productId == '' or (not qty) or qty < 0
        or (not maxItems) or maxItems < 1 or (not maxQty) or maxQty < 1
        or (not cartTtl) or cartTtl < 1 then
    return { 'INVALID_ARGS', '0' }
end

if qty == 0 then
    redis.call('HDEL', KEYS[1], productId)
    local remaining = redis.call('HLEN', KEYS[1])
    if remaining > 0 then
        redis.call('EXPIRE', KEYS[1], cartTtl)
    end
    return { 'REMOVED', '0' }
end

if qty > maxQty then
    return { 'MAX_QUANTITY_EXCEEDED', tostring(qty) }
end

if redis.call('HEXISTS', KEYS[1], productId) == 0 then
    local currentCount = redis.call('HLEN', KEYS[1])
    if currentCount >= maxItems then
        return { 'MAX_ITEMS_EXCEEDED', tostring(currentCount) }
    end
end

redis.call('HSET', KEYS[1], productId, tostring(qty))
redis.call('EXPIRE', KEYS[1], cartTtl)

return { 'UPDATED', tostring(qty) }
