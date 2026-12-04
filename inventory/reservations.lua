-- Run on one Redis instance. All stock and reservation writes stay in this script.
local stock, reservations, expiry, requests, maintenance = unpack(KEYS)
local operation = ARGV[1]
local max_quantity = 2147483647  -- PostgreSQL PositiveIntegerField

local function reply(status, fields)
    fields = fields or {}
    fields.status = status
    return cjson.encode(fields)
end

local function redis_ms()
    local time = redis.call('TIME')
    return tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
end

-- Bind all keys to the stock namespace. A caller cannot substitute an open gate for live keys.
local root = string.match(stock, '^(.*):stock$')
local prefix = root and string.match(root, '^(.*):%{ticket_type:%d+%}$')
if root and not prefix and string.match(root, ':replay:[0-9a-f]+$') then
    prefix = root
end
if not prefix or reservations ~= root .. ':reservations' or expiry ~= root .. ':expiry'
    or requests ~= prefix .. ':requests' or maintenance ~= prefix .. ':maintenance' then
    return redis.error_reply('ERR Inventory keys disagree with stock namespace')
end
if redis.call('EXISTS', maintenance) == 1 then
    return reply('MAINTENANCE')
end

local available = tonumber(redis.call('GET', stock))
if operation == 'initialize' then
    if available then
        return reply('ALREADY_INITIALIZED', {available = available})
    end
    if redis.call('EXISTS', reservations, expiry) > 0 then
        return reply('RECOVERY_REQUIRED')
    end
    local capacity = tonumber(ARGV[2])
    if not redis.call('SET', stock, capacity, 'NX') then
        return reply('RECOVERY_REQUIRED')
    end
    return reply('INITIALIZED', {available = capacity})
end

if not available then
    return reply('NOT_INITIALIZED')
end

if operation == 'available' then
    return reply('READY', {available = available})
end

if operation == 'reserve' then
    local request_id, reservation_id, ticket_type_id, user_id = ARGV[2], ARGV[3], ARGV[4], ARGV[5]
    local quantity, ttl_ms = tonumber(ARGV[6]), tonumber(ARGV[7])
    if not quantity or quantity < 1 or quantity > max_quantity or quantity ~= math.floor(quantity) then
        return reply('INVALID_QUANTITY')
    end

    local previous = redis.call('HGET', requests, request_id)
    if previous then
        local request = cjson.decode(previous)
        if request.ticket_type_id ~= ticket_type_id or request.user_id ~= user_id
                or request.quantity ~= quantity or request.ttl_ms ~= ttl_ms then
            return reply('IDEMPOTENCY_CONFLICT')
        end
        return request.result
    end

    local result
    if available < quantity then
        result = reply('INSUFFICIENT_STOCK', {available = available})
    else
        if redis.call('HEXISTS', reservations, reservation_id) == 1
                or redis.call('ZSCORE', expiry, reservation_id) then
            return reply('RESERVATION_ID_COLLISION')
        end
        local expires_at = redis_ms() + ttl_ms
        result = reply('HELD', {
            reservation_id = reservation_id, quantity = quantity, expires_at_ms = expires_at,
            available = available - quantity,
        })
        redis.call('DECRBY', stock, quantity)
        redis.call('HSET', reservations, reservation_id, result)
        redis.call('ZADD', expiry, expires_at, reservation_id)
    end
    redis.call('HSET', requests, request_id, cjson.encode({
        ticket_type_id = ticket_type_id, user_id = user_id, quantity = quantity, ttl_ms = ttl_ms,
        result = result,
    }))
    return result
end

if operation == 'due' then
    return reply('READY', {
        reservation_ids = redis.call('ZRANGEBYSCORE', expiry, '-inf', redis_ms(), 'LIMIT', 0, ARGV[2]),
    })
end

if operation ~= 'release' and operation ~= 'expire' and operation ~= 'inspect_hold' then
    return redis.error_reply('ERR Unknown inventory operation')
end

local reservation_id = ARGV[2]
local stored = redis.call('HGET', reservations, reservation_id)
if not stored then
    return reply('NOT_FOUND')
end
local reservation = cjson.decode(stored)
if operation == 'inspect_hold' then
    if type(reservation) ~= 'table' or type(reservation.status) ~= 'string' then
        return reply('INVALID_RESERVATION')
    end
    reservation.now_ms = redis_ms()
    reservation.expiry_score = tonumber(redis.call('ZSCORE', expiry, reservation_id) or '')
    return cjson.encode(reservation)
end
local operation_id = ARGV[3]
local uuid_pattern = '^%x%x%x%x%x%x%x%x%-%x%x%x%x%-%x%x%x%x%-%x%x%x%x%-%x%x%x%x%x%x%x%x%x%x%x%x$'
if operation == 'expire' and (not operation_id or not string.match(operation_id, uuid_pattern)) then
    return reply('EXPIRY_OPERATION_REQUIRED')
end
-- RELEASED, EXPIRED and CONSUMED are terminal. Only a HELD hold restores stock.
if reservation.status ~= 'HELD' then
    if operation == 'release' and operation_id and reservation.status == 'RELEASED'
        and reservation.operation_id ~= operation_id then
        return reply('RELEASE_CONFLICT')
    end
    if operation == 'expire' and reservation.status == 'EXPIRED'
        and (reservation.operation_id ~= operation_id or reservation.operation_type ~= 'EXPIRE'
            or reservation.reservation_id ~= reservation_id or reservation.quantity ~= tonumber(ARGV[4])
            or reservation.expires_at_ms ~= tonumber(ARGV[5])) then
        return reply('EXPIRY_CONFLICT')
    end
    return stored
end
if operation == 'expire' and reservation.expires_at_ms > redis_ms() then
    return reply('NOT_DUE')
end
-- Verify the expiry index can be read before writing any state.
local expiry_score = redis.call('ZSCORE', expiry, reservation_id)
if operation_id then
    if reservation.reservation_id ~= reservation_id or reservation.quantity ~= tonumber(ARGV[4])
        or reservation.expires_at_ms ~= tonumber(ARGV[5]) or tonumber(expiry_score) ~= reservation.expires_at_ms then
        return reply('INVALID_RESERVATION')
    end
    if operation == 'release' then
        local now_ms = redis_ms()
        if now_ms >= reservation.expires_at_ms then
            return reply('DEADLINE_PASSED', {
                reservation_id = reservation_id, quantity = reservation.quantity,
                expires_at_ms = reservation.expires_at_ms, expiry_score = tonumber(expiry_score), now_ms = now_ms,
            })
        end
        reservation.release_decision_at_ms = now_ms
    end
    reservation.operation_id = operation_id
    if operation == 'expire' then
        reservation.operation_type = 'EXPIRE'
    end
end
reservation.status = operation == 'expire' and 'EXPIRED' or 'RELEASED'
reservation.available = available + reservation.quantity
local result = cjson.encode(reservation)
redis.call('INCRBY', stock, reservation.quantity)
redis.call('HSET', reservations, reservation_id, result)
redis.call('ZREM', expiry, reservation_id)
return result
