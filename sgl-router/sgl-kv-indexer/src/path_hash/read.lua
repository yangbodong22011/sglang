-- SPDX-FileCopyrightText: Copyright (c) 2026 The SGLang Authors
-- SPDX-License-Identifier: Apache-2.0

-- A single server-side snapshot spans all segments, placements and worker specs.
local rows, workers = {}, {}
local function binary(hex)
    return (hex:gsub('..', function(pair) return string.char(tonumber(pair,16)) end))
end
local function add(position, hash, fields)
    local raw = redis.call('HGET',KEYS[1],hash)
    if not raw then return end
    local size = cjson.decode(raw).size or 0
    for i=1,#fields,2 do
        local field = cjson.decode(fields[i])
        local worker = field[1]
        if not workers[worker] then
            local meta = redis.call('HGET',KEYS[2],worker)
            workers[worker] = meta and cjson.decode(meta) or {'','[]'}
        end
        rows[#rows+1] = {position,worker,field[2],tonumber(fields[i+1]),size}
    end
end
local hashes = cjson.decode(ARGV[2])
if ARGV[1] == 'prefix' then
    for start=1,#hashes,8 do
        local path = table.concat(hashes,'',start,math.min(start+7,#hashes))
        for _, hit in ipairs(redis.call('PHPREFIXES',KEYS[3],binary(path),'LENGTHS','WITHVALUES')) do
            local length = hit[1]
            if length % 8 ~= 0 or length < 8 or length > 64 then
                return redis.error_reply('invalid page path length')
            end
            local pos = start + length/8 - 1
            add(pos,hashes[pos],hit[2])
        end
    end
else
    for pos,h in ipairs(hashes) do
        local raw = redis.call('HGET',KEYS[1],h)
        if raw then
            local n = cjson.decode(raw)
            local fields = {}
            if n.path then
                fields = redis.call('PHGETALL',KEYS[3],binary(n.path))
            else
                for field,value in pairs(n.pending) do
                    fields[#fields+1],fields[#fields+2] = field,value
                end
            end
            add(pos,h,fields)
            if ARGV[1] == 'hit' and #fields > 0 then redis.call('HINCRBY',KEYS[4],h,1) end
        end
    end
end
return cjson.encode({rows=rows,workers=workers})
