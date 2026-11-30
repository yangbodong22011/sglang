-- SPDX-FileCopyrightText: Copyright (c) 2026 The SGLang Authors
-- SPDX-License-Identifier: Apache-2.0

-- All placement state belongs to Valkey. Hashes are hex strings to retain 64 bits.
local req = cjson.decode(ARGV[1])
local nodes, workers, tree = KEYS[1], KEYS[2], KEYS[3]
local cache, changed, planned = {}, {}, {}
local function node(h)
    if not cache[h] then
        local raw = redis.call('HGET', nodes, h)
        cache[h] = raw and cjson.decode(raw) or
            {parent=false, path=false, children={}, owners={}, pending={}}
    end
    return cache[h]
end
local function binary(hex)
    return (hex:gsub('..', function(pair) return string.char(tonumber(pair,16)) end))
end
-- Validate the entire batch before touching storage, including cycles made by
-- reports that arrive before their ancestors.
for _, a in ipairs(req.actions) do
    if a.kind == 1 then
        local parent = a.parent
        for _, h in ipairs(a.hashes) do
            local old = planned[h] or node(h).parent
            if old and old ~= parent then return redis.error_reply('conflicting block parent') end
            planned[h] = parent
            parent = h
        end
    end
end
local done = {}
for h in pairs(planned) do
    local visiting, trail, p = {}, {}, h
    while p and p ~= '' and not done[p] do
        if visiting[p] then return redis.error_reply('cyclic block parents') end
        visiting[p] = true
        trail[#trail+1] = p
        p = planned[p] or node(p).parent
    end
    for _, hash in ipairs(trail) do done[hash] = true end
end
local function put(h, field, value)
    local n = node(h)
    if n.path then
        redis.call('PHSET', tree, binary(n.path), 'FIELDS', 1, field, value)
    else
        n.pending[field] = value
    end
    n.owners[field] = true
    changed[h] = true
end
local function revoke(h, field)
    local n = node(h)
    if n.path then redis.call('PHDEL', tree, binary(n.path), field) end
    n.pending[field], n.owners[field] = nil, nil
    changed[h] = true
end
local function resolve(first)
    local queue, head = {first}, 1
    while head <= #queue do
        local h = queue[head]
        head = head+1
        local n = node(h)
        if not n.path and n.parent then
            local parent_path = n.parent == '' and '' or node(n.parent).path
            if parent_path then
                n.path = (#parent_path == 128 and '' or parent_path)..h
                for field, value in pairs(n.pending) do
                    redis.call('PHSET', tree, binary(n.path), 'FIELDS', 1, field, value)
                end
                n.pending = {}
                changed[h] = true
                for child in pairs(n.children) do queue[#queue+1] = child end
            end
        end
    end
end
for _, a in ipairs(req.actions) do
    local field = cjson.encode({req.worker, a.tier})
    local holdings = KEYS[3+a.tier]
    if a.kind == 1 then
        local parent = a.parent
        for i, h in ipairs(a.hashes) do
            local n = node(h)
            n.parent = parent
            if parent ~= '' then
                node(parent).children[h] = true
                changed[parent] = true
            end
            resolve(h)
            local size = a.sizes[i] or 0
            -- Token count is common to all tiers; preserve a known size when a
            -- legacy report supplies zero, just like the in-memory backend.
            n.size = size > 0 and size or (n.size or 0)
            put(h,field,tostring(a.masks[i] or 0))
            redis.call('SADD',holdings,h)
            parent = h
        end
    elseif a.kind == 2 then
        for _, h in ipairs(a.hashes) do
            revoke(h,field)
            redis.call('SREM',holdings,h)
        end
    else
        for _, h in ipairs(redis.call('SMEMBERS',holdings)) do revoke(h,field) end
        redis.call('DEL',holdings)
    end
end
redis.call('HSET',workers,req.worker,cjson.encode({req.address,req.spec}))
-- Reclaim empty leaves, retaining parent links that still anchor descendants.
local queue = {}
for h in pairs(changed) do queue[#queue+1] = h end
local head = 1
while head <= #queue do
    local h = queue[head]
    head = head+1
    local n = cache[h]
    if n and not next(n.owners) and not next(n.children) then
        local parent = n.parent
        redis.call('HDEL',nodes,h)
        cache[h], changed[h] = nil, nil
        if parent and parent ~= '' then
            node(parent).children[h] = nil
            changed[parent] = true
            queue[#queue+1] = parent
        end
    end
end
for h in pairs(changed) do redis.call('HSET',nodes,h,cjson.encode(node(h))) end
return 1
