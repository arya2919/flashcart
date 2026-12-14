-- KEYS[1] = cart:{userId}
-- KEYS[2] = cart:idem:{userId}:{idempotencyKey}
-- ARGV[1] = productId
-- ARGV[2] = delta (1..maxQty)
-- ARGV[3] = maxDistinctItems
-- ARGV[4] = maxQuantityPerItem
-- ARGV[5] = cartTtlSeconds
-- ARGV[6] = requestFingerprint
-- ARGV[7] = idempotencyTtlSeconds

local productId = ARGV[1]
local delta = tonumber(ARGV[2])
local maxItems = tonumber(ARGV[3])
local maxQty = tonumber(ARGV[4])
local cartTtl = tonumber(ARGV[5])
local fingerprint = ARGV[6]
local idemTtl = tonumber(ARGV[7])

if (not productId) or productId == '' or (not delta) or delta < 1
        or (not maxItems) or maxItems < 1 or (not maxQty) or maxQty < 1
        or (not cartTtl) or cartTtl < 1 or (not fingerprint) or fingerprint == ''
        or (not idemTtl) or idemTtl < 1 then
    return { 'INVALID_ARGS', '0' }
end

-- 1. Atomic idempotency check BEFORE any limit check or mutation
local existingIdem = redis.call('GET', KEYS[2])
if existingIdem then
    local sep = string.find(existingIdem, '|', 1, true)
    local storedFp = sep and string.sub(existingIdem, 1, sep - 1) or existingIdem
    local storedQty = sep and string.sub(existingIdem, sep + 1) or '0'
    if storedFp == fingerprint then
        return { 'REPLAYED', storedQty }
    else
        return { 'IDEMPOTENCY_CONFLICT', '0' }
    end
end

-- 2. Validate distinct item limit and quantity cap BEFORE mutating
local existingQtyRaw = redis.call('HGET', KEYS[1], productId)
if not existingQtyRaw then
    local currentCount = redis.call('HLEN', KEYS[1])
    if currentCount >= maxItems then
        return { 'MAX_ITEMS_EXCEEDED', tostring(currentCount) }
    end
end

local currentQty = existingQtyRaw and tonumber(existingQtyRaw) or 0
if not currentQty then
    return { 'INVALID_STATE', '0' }
end

local newQty = currentQty + delta
if newQty > maxQty then
    return { 'MAX_QUANTITY_EXCEEDED', tostring(currentQty) }
end

-- 3. Atomic mutation + 7-day sliding TTL + 24-hour idempotency record
redis.call('HSET', KEYS[1], productId, tostring(newQty))
redis.call('EXPIRE', KEYS[1], cartTtl)
redis.call('SET', KEYS[2], fingerprint .. '|' .. tostring(newQty), 'EX', idemTtl)

return { 'APPLIED', tostring(newQty) }
