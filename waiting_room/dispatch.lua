-- One atomic operation for one event. Deadlines and Redis TIME are in milliseconds.
local queue, waiting, active, sequence, bucket = unpack(KEYS)
local root, operation, session_id, lease_id, request_key = unpack(ARGV)
local claim_expiry = tonumber(ARGV[6])
local capacity, rate, max_active, waiting_ttl, lease_ttl, batch, replay_ttl, max_waiting =
    tonumber(ARGV[7]), tonumber(ARGV[8]), tonumber(ARGV[9]), tonumber(ARGV[10]),
    tonumber(ARGV[11]), tonumber(ARGV[12]), tonumber(ARGV[13]), tonumber(ARGV[14])

local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local admitted_count, expired_waiting, expired_active = 0, 0, 0

local function session_key(id)
    return root .. ':session:' .. id
end

local function idem_key(digest)
    return root .. ':idem:' .. digest
end

local function load(id)
    return redis.call('HMGET', session_key(id), 'state', 'expires_at', 'lease', 'idem')
end

local function keep(id, digest, ttl)
    redis.call('PEXPIRE', session_key(id), ttl)
    redis.call('PEXPIRE', idem_key(digest), ttl)
end

local function finish(id, state, record)
    redis.call('ZREM', queue, id)
    redis.call('ZREM', waiting, id)
    redis.call('ZREM', active, id)
    if record[1] then
        redis.call('HSET', session_key(id), 'state', state)
        keep(id, record[4], replay_ttl)
    end
end

local function expire(id, record, state)
    finish(id, 'EXPIRED', record)
    if state == 'WAITING' then
        expired_waiting = expired_waiting + 1
    elseif state == 'ADMITTED' then
        expired_active = expired_active + 1
    end
end

local function prune(index, state)
    local expired = redis.call('ZRANGEBYSCORE', index, '-inf', now, 'LIMIT', 0, batch)
    for _, id in ipairs(expired) do
        expire(id, load(id), state)
    end
end

local function live_count(index)
    return redis.call('ZCOUNT', index, '(' .. now, '+inf')
end

local function dispatch()
    local values = redis.call('HMGET', bucket, 'tokens', 'updated_at')
    local last = tonumber(values[2]) or now
    local tick = math.max(last, now)
    local tokens = math.min(capacity, (tonumber(values[1]) or capacity) + (tick - last) * rate / 1000)
    local slots = math.max(0, max_active - live_count(active))

    -- Inspect a bounded block of the queue even if stale entries have accumulated.
    if slots > 0 and tokens >= 1 then
        local heads = redis.call('ZRANGE', queue, 0, batch - 1)
        for _, id in ipairs(heads) do
            if slots == 0 or tokens < 1 then
                break
            end
            local record = load(id)
            if record[1] ~= 'WAITING' or tonumber(record[2]) <= now then
                expire(id, record, 'WAITING')
            else
                local expires_at = now + lease_ttl
                redis.call('ZREM', queue, id)
                redis.call('ZREM', waiting, id)
                redis.call('ZADD', active, expires_at, id)
                redis.call('HSET', session_key(id), 'state', 'ADMITTED', 'expires_at', expires_at)
                keep(id, record[4], lease_ttl + replay_ttl)
                admitted_count = admitted_count + 1
                tokens = tokens - 1
                slots = slots - 1
            end
        end
    end
    redis.call('HSET', bucket, 'tokens', string.format('%.17g', tokens), 'updated_at', tick)
end

local function reply(state, id, deadline, lease, position)
    return cjson.encode({
        status = state, session_id = id, expires_at = deadline, lease_id = lease, position = position,
        queue_length = redis.call('ZCARD', queue), waiting_users = live_count(waiting),
        active_sessions = live_count(active), admitted_users = admitted_count,
        expired_waiting_sessions = expired_waiting, expired_active_leases = expired_active
    })
end

local function expired(record, id)
    local deadline = tonumber(record[2])
    if record[1] == 'WAITING' then
        local score = tonumber(redis.call('ZSCORE', waiting, id))
        return not score or score <= now
    elseif record[1] == 'ADMITTED' then
        local score = tonumber(redis.call('ZSCORE', active, id))
        return not score or score <= now
    end
    return not deadline or deadline <= now
end

if operation == 'join' or operation == 'status' then
    prune(waiting, 'WAITING')
    prune(active, 'ADMITTED')
    if operation == 'join' then
        local key = idem_key(request_key)
        local prior = redis.call('GET', key)
        if prior then
            session_id = prior
        else
            if live_count(waiting) >= max_waiting then
                dispatch()
                if live_count(waiting) >= max_waiting then
                    return reply('FULL')
                end
                -- Do not run another dispatch in this request.
                operation = 'enroll'
            end
            local order = redis.call('INCR', sequence)
            local expires_at = now + waiting_ttl
            redis.call('SET', key, session_id, 'PX', waiting_ttl + replay_ttl)
            redis.call('HSET', session_key(session_id),
                'state', 'WAITING', 'expires_at', expires_at, 'lease', lease_id, 'idem', request_key)
            keep(session_id, request_key, waiting_ttl + replay_ttl)
            redis.call('ZADD', queue, order, session_id)
            redis.call('ZADD', waiting, expires_at, session_id)
        end
    end
    if operation ~= 'enroll' then
        dispatch()
    end
end

local record = load(session_id)
local state, deadline, stored_lease = record[1], tonumber(record[2]), record[3]
local signed = operation == 'heartbeat' or operation == 'validate' or
    (operation == 'leave' and lease_id ~= '')
if signed and (stored_lease ~= lease_id or claim_expiry <= now
        or (state ~= 'ADMITTED' and not (operation == 'leave' and state == 'LEFT'))) then
    return reply('INVALID')
end
if not state then
    return reply('EXPIRED', session_id)
end
if state == 'EXPIRED' or state == 'LEFT' then
    return reply(state, session_id, deadline)
end
if expired(record, session_id) then
    expire(session_id, record, state)
    return reply(signed and 'INVALID' or 'EXPIRED', session_id, deadline)
end
if operation == 'leave' then
    finish(session_id, 'LEFT', record)
    return reply('LEFT', session_id, deadline)
end
if operation == 'heartbeat' and claim_expiry == deadline then
    deadline = math.max(deadline, now + lease_ttl)
    redis.call('ZADD', active, deadline, session_id)
    redis.call('HSET', session_key(session_id), 'expires_at', deadline)
    keep(session_id, record[4], lease_ttl + replay_ttl)
end
if state == 'WAITING' then
    -- If maintenance is behind, retry instead of reporting a rank inflated by stale tickets.
    if redis.call('ZCOUNT', waiting, '-inf', now) > 0 then
        return reply('BUSY')
    end
    local rank = redis.call('ZRANK', queue, session_id)
    if not rank then
        expire(session_id, record, 'WAITING')
        return reply('EXPIRED', session_id, deadline)
    end
    return reply('WAITING', session_id, deadline, nil, rank + 1)
end
return reply(state, session_id, deadline, stored_lease)
