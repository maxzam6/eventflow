-- One atomic operation for one event. Deadlines and Redis TIME are in milliseconds.
local queue, waiting, active, sequence, bucket = unpack(KEYS)
local root, operation, session_id, lease_id, request_key = unpack(ARGV)
local claim_expiry = tonumber(ARGV[6])
local capacity, rate, max_active = tonumber(ARGV[7]), tonumber(ARGV[8]), tonumber(ARGV[9])
local idle_ttl, max_wait, lease_ttl = tonumber(ARGV[10]), tonumber(ARGV[11]), tonumber(ARGV[12])
local batch, replay_ttl, max_waiting = tonumber(ARGV[13]), tonumber(ARGV[14]), tonumber(ARGV[15])
local max_active_duration, user_id = tonumber(ARGV[16]), ARGV[17]

local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local admitted_count, expired_waiting, expired_active = 0, 0, 0

local function session_key(id)
    return root .. ':session:' .. id
end

local function idem_key(owner, digest)
    return root .. ':idem:' .. owner .. ':' .. digest
end

local function user_key(owner)
    return root .. ':user:' .. owner
end

local function load(id)
    return redis.call('HMGET', session_key(id), 'state', 'expires_at', 'lease', 'idem', 'max_wait_until',
        'user_id', 'max_active_until')
end

local function keep(id, digest, owner, deadline)
    local ttl = deadline - now + replay_ttl
    local replay_key = idem_key(owner, digest)
    redis.call('PEXPIRE', session_key(id), ttl)
    if redis.call('GET', replay_key) == id then
        redis.call('PEXPIRE', replay_key, ttl)
    end
    local mapping = user_key(owner)
    if deadline > now and redis.call('GET', mapping) == id then
        redis.call('PEXPIRE', mapping, deadline - now)
    end
end

local function finish(id, state, record)
    redis.call('ZREM', queue, id)
    redis.call('ZREM', waiting, id)
    redis.call('ZREM', active, id)
    if record[1] then
        local mapping = user_key(record[6])
        if redis.call('GET', mapping) == id then
            redis.call('DEL', mapping)
        end
        redis.call('HSET', session_key(id), 'state', state)
        keep(id, record[4], record[6], now)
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
    local expired_ids = redis.call('ZRANGEBYSCORE', index, '-inf', now, 'LIMIT', 0, batch)
    for _, id in ipairs(expired_ids) do
        expire(id, load(id), state)
    end
end

local function prune_expired()
    prune(waiting, 'WAITING')
    prune(active, 'ADMITTED')
end

local function live_count(index)
    return redis.call('ZCOUNT', index, '(' .. now, '+inf')
end

local function expired(record, id)
    local deadline = tonumber(record[2])
    if not deadline or deadline <= now then
        return true
    end
    if record[1] == 'WAITING' then
        local maximum = tonumber(record[5])
        local score = tonumber(redis.call('ZSCORE', waiting, id))
        return not maximum or maximum <= now or not score or score <= now
    end
    local maximum = tonumber(record[7])
    local score = tonumber(redis.call('ZSCORE', active, id))
    return (maximum and maximum <= now) or not score or score <= now
end

local function live_session(record, id)
    local state = record[1]
    return (state == 'WAITING' or state == 'ADMITTED') and not expired(record, id)
        and (state ~= 'WAITING' or redis.call('ZSCORE', queue, id))
end

local function dispatch()
    local values = redis.call('HMGET', bucket, 'tokens', 'updated_at')
    local last = tonumber(values[2]) or now
    local tick = math.max(last, now)
    local tokens = math.min(capacity, (tonumber(values[1]) or capacity) + (tick - last) * rate / 1000)
    local slots = math.max(0, max_active - live_count(active))

    if slots > 0 and tokens >= 1 then
        local heads = redis.call('ZRANGE', queue, 0, batch - 1)
        for _, id in ipairs(heads) do
            if slots == 0 or tokens < 1 then
                break
            end
            local record = load(id)
            if record[1] ~= 'WAITING' or expired(record, id) then
                expire(id, record, 'WAITING')
            else
                local maximum = now + max_active_duration
                local deadline = math.min(now + lease_ttl, maximum)
                redis.call('ZREM', queue, id)
                redis.call('ZREM', waiting, id)
                redis.call('ZADD', active, deadline, id)
                redis.call('HSET', session_key(id), 'state', 'ADMITTED', 'expires_at', deadline,
                    'max_active_until', maximum)
                keep(id, record[4], record[6], deadline)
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

local function read_state(id)
    local record = load(id)
    local state, deadline = record[1], tonumber(record[2])
    if state and record[6] ~= user_id then
        return reply('INVALID')
    end
    if state == 'LEFT' or state == 'EXPIRED' then
        return reply(state, id, deadline)
    end
    if not state or expired(record, id) then
        return reply('EXPIRED', id, deadline)
    end
    if state == 'WAITING' then
        local rank = redis.call('ZRANK', queue, id)
        if not rank then
            return reply('EXPIRED', id, deadline)
        end
        -- Stale entries may make a waiting rank inaccurate until a write path prunes them.
        if redis.call('ZCOUNT', waiting, '-inf', now) > 0 then
            return reply('BUSY')
        end
        return reply('WAITING', id, deadline, nil, rank + 1)
    end
    return reply(state, id, deadline, record[3])
end

if operation == 'status' then
    return read_state(session_id)
end

if operation == 'join' then
    prune_expired()
    local dispatched = false
    local key = idem_key(user_id, request_key)
    local mapping = user_key(user_id)
    local current = redis.call('GET', mapping)
    if current then
        local record = load(current)
        if record[6] == user_id and live_session(record, current) then
            redis.call('SET', key, current, 'NX', 'PX', tonumber(record[2]) - now + replay_ttl)
            dispatch()
            return read_state(current)
        end
        if record[6] == user_id and (record[1] == 'WAITING' or record[1] == 'ADMITTED') then
            expire(current, record, record[1])
        else
            redis.call('DEL', mapping)
        end
    end
    local prior = redis.call('GET', key)
    if prior then
        session_id = prior
    else
        if live_count(waiting) >= max_waiting then
            dispatch()
            dispatched = true
            if live_count(waiting) >= max_waiting then
                return reply('FULL')
            end
        end
        local order = redis.call('INCR', sequence)
        local maximum = now + max_wait
        local deadline = math.min(now + idle_ttl, maximum)
        redis.call('SET', key, session_id, 'PX', deadline - now + replay_ttl)
        redis.call('SET', mapping, session_id, 'PX', deadline - now)
        redis.call('HSET', session_key(session_id), 'state', 'WAITING', 'expires_at', deadline,
            'lease', lease_id, 'idem', request_key, 'max_wait_until', maximum, 'user_id', user_id)
        keep(session_id, request_key, user_id, deadline)
        redis.call('ZADD', queue, order, session_id)
        redis.call('ZADD', waiting, deadline, session_id)
    end
    if not dispatched then
        dispatch()
    end
    return read_state(session_id)
end

local record = load(session_id)
local state, deadline = record[1], tonumber(record[2])
if state and record[6] ~= user_id then
    return reply('INVALID')
end
local signed = operation == 'heartbeat' or operation == 'validate' or
    (operation == 'leave' and lease_id ~= '')
if signed and (record[3] ~= lease_id
        or (state ~= 'ADMITTED' and not (operation == 'leave' and state == 'LEFT'))) then
    return reply('INVALID')
end
if not state then
    return reply('EXPIRED', session_id)
end
-- An authentic but expired token can trigger cleanup of its expired lease, then is rejected.
if (state == 'WAITING' or state == 'ADMITTED')
        and (expired(record, session_id) or (state == 'WAITING' and not redis.call('ZSCORE', queue, session_id))) then
    if operation ~= 'validate' then
        expire(session_id, record, state)
    end
    return reply(signed and 'INVALID' or 'EXPIRED', session_id, deadline)
end
if signed and claim_expiry <= now then
    return reply('INVALID')
end
if state == 'EXPIRED' or state == 'LEFT' then
    return reply(state, session_id, deadline)
end
if operation == 'leave' then
    finish(session_id, 'LEFT', record)
    if state == 'ADMITTED' then
        prune_expired()
        dispatch()
    end
    return reply('LEFT', session_id, deadline)
end
if operation == 'waiting_heartbeat' and state == 'WAITING' then
    deadline = math.min(now + idle_ttl, tonumber(record[5]))
    redis.call('HSET', session_key(session_id), 'expires_at', deadline)
    redis.call('ZADD', waiting, deadline, session_id)
    keep(session_id, record[4], record[6], deadline)
    prune_expired()
    dispatch()
    return read_state(session_id)
end
if operation == 'heartbeat' and claim_expiry == deadline then
    -- Pre-upgrade v3 leases keep their current deadline as a non-renewable bound.
    local maximum = tonumber(record[7]) or deadline
    local new_deadline = math.min(math.max(deadline, now + lease_ttl), maximum)
    if new_deadline ~= deadline then
        deadline = new_deadline
        redis.call('ZADD', active, deadline, session_id)
        redis.call('HSET', session_key(session_id), 'expires_at', deadline)
        keep(session_id, record[4], record[6], deadline)
    end
end
return reply(state, session_id, deadline, record[3])
