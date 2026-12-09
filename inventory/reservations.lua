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
if operation == 'repair_consume_guard' then
    if redis.call('GET', maintenance) ~= 'm2-guard:' .. (ARGV[3] or '') then
        return reply('MAINTENANCE')
    end
elseif redis.call('EXISTS', maintenance) == 1 then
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
    local due, offset, cutoff, limit = {}, 0, redis_ms(), tonumber(ARGV[2])
    while #due < limit do
        local batch = redis.call('ZRANGEBYSCORE', expiry, '-inf', cutoff, 'LIMIT', offset, limit)
        for _, id in ipairs(batch) do
            local raw = redis.call('HGET', reservations, id)
            local held = raw and cjson.decode(raw)
            if not held or not held.consume_guard_operation_id then
                table.insert(due, id)
                if #due == limit then break end
            end
        end
        if #batch < limit then break end
        offset = offset + #batch
    end
    return reply('READY', {reservation_ids = due})
end

if operation ~= 'release' and operation ~= 'expire' and operation ~= 'inspect_hold'
    and operation ~= 'consume' and operation ~= 'clear_consume_guard' and operation ~= 'repair_consume_guard' then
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
if operation == 'consume' or operation == 'clear_consume_guard' or operation == 'repair_consume_guard' then
    local valid, original = pcall(cjson.decode, ARGV[4] or '')
    if not operation_id or not string.match(operation_id, uuid_pattern) or not valid or type(original) ~= 'table'
        or original.reservation_id ~= reservation_id or type(original.request_id) ~= 'string'
        or type(original.quantity) ~= 'number' or original.quantity < 1
        or type(original.expires_at_ms) ~= 'number' or type(original.redis_sample_ms) ~= 'number'
        or original.namespace ~= prefix
        or reservation.reservation_id ~= reservation_id or reservation.quantity ~= original.quantity
        or reservation.expires_at_ms ~= original.expires_at_ms then
        return reply('CONSUME_QUARANTINED')
    end
    local guard = reservation.consume_guard_operation_id
    if guard and guard ~= operation_id then
        return reply('CONSUME_QUARANTINED')
    end
    local expiry_score = redis.call('ZSCORE', expiry, reservation_id)
    local request_raw = redis.call('HGET', requests, original.request_id)
    local decoded, request = pcall(cjson.decode, request_raw or '')
    if not decoded or type(request) ~= 'table' or type(request.result) ~= 'string' then
        return reply('CONSUME_QUARANTINED')
    end
    local request_valid, original_hold = pcall(cjson.decode, request.result)
    if not request_valid or type(original_hold) ~= 'table' or original_hold.status ~= 'HELD'
        or original_hold.reservation_id ~= reservation_id or original_hold.quantity ~= original.quantity
        or original_hold.expires_at_ms ~= original.expires_at_ms then
        return reply('CONSUME_QUARANTINED')
    end
    if reservation.status == 'CONSUMED' then
        local receipt = reservation.consume_receipt
        if type(receipt) ~= 'table' or type(receipt.authorization) ~= 'table'
            or receipt.status ~= 'CONSUMED' or receipt.operation_type ~= 'CONSUME'
            or receipt.source ~= 'REDIS_EXECUTION' or receipt.reservation_id ~= reservation_id
            or receipt.operation_id ~= operation_id or reservation.operation_id ~= operation_id
            or reservation.operation_type ~= 'CONSUME' or expiry_score
            or type(receipt.executed_at_ms) ~= 'number' or receipt.executed_at_ms < original.redis_sample_ms then
            return reply('CONSUME_QUARANTINED')
        end
        for key, value in pairs(original) do
            if receipt.authorization[key] ~= value then return reply('CONSUME_QUARANTINED') end
        end
        for key, _ in pairs(receipt.authorization) do
            if original[key] == nil then return reply('CONSUME_QUARANTINED') end
        end
        if operation == 'clear_consume_guard' then
            if guard then
                reservation.consume_guard_operation_id = nil
                redis.call('HSET', reservations, reservation_id, cjson.encode(reservation))
            end
            return reply('CONSUME_GUARD_CLEARED', {operation_id = operation_id})
        elseif guard then
            return cjson.encode(receipt)
        end
        return reply('CONSUME_QUARANTINED')
    end
    if operation == 'clear_consume_guard' or reservation.status ~= 'HELD' or reservation.operation_id or reservation.operation_type
        or reservation.consume_receipt or tonumber(expiry_score) ~= original.expires_at_ms then
        return reply('CONSUME_QUARANTINED')
    end
    if operation == 'repair_consume_guard' then
        if not guard then
            reservation.consume_guard_operation_id = operation_id
            redis.call('HSET', reservations, reservation_id, cjson.encode(reservation))
        end
        return reply('CONSUME_GUARD_REPAIRED', {operation_id = operation_id})
    end
    if not guard and ARGV[5] ~= 'first' then
        return reply('CONSUME_GUARD_MISSING')
    end
    local executed_at = redis_ms()
    if executed_at < original.redis_sample_ms then
        return reply('CONSUME_QUARANTINED')
    end
    local receipt = {
        status = 'CONSUMED', operation_type = 'CONSUME', source = 'REDIS_EXECUTION',
        reservation_id = reservation_id, operation_id = operation_id, authorization = original,
        executed_at_ms = executed_at,
    }
    reservation.consume_guard_operation_id = operation_id
    local guarded = cjson.encode(reservation)
    reservation.operation_id = operation_id
    reservation.operation_type = 'CONSUME'
    reservation.status = 'CONSUMED'
    reservation.consume_receipt = receipt
    local terminal = cjson.encode(reservation)
    local response = cjson.encode(receipt)
    if not guard then
        redis.call('HSET', reservations, reservation_id, guarded)
    end
    redis.call('HSET', reservations, reservation_id, terminal)
    redis.call('ZREM', expiry, reservation_id)
    return response
end
if reservation.consume_guard_operation_id then
    return reply('CONSUME_QUARANTINED')
end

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
