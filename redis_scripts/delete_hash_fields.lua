-- KEYS=[g个锁 key, 业务Hash, fields registry]；ARGV=[g, g个owner, 字段...]，g必须大于0。
-- 成功返回实际删除字段数并清空全部字段负缓存；失锁或参数非法返回 Redis error，Go端限制字段数量。

local guard_count = tonumber(ARGV[1]) or 0
if guard_count <= 0 or #KEYS ~= guard_count + 2 then
	return redis.error_reply("invalid lock guards")
end
for index = 1, guard_count do
	if ARGV[1 + index] == "" or redis.call("get", KEYS[index]) ~= ARGV[1 + index] then
		return redis.error_reply("tablecache lock lost")
	end
end

local hash_key = KEYS[guard_count + 1]
local registry_key = KEYS[guard_count + 2]
local fields_start = guard_count + 2
if #ARGV < fields_start then
	return redis.error_reply("invalid hash fields")
end

-- 类型与全部字段先于 HDEL 校验，避免后项非法时留下部分删除。
local kind = redis.call("type", hash_key)
if type(kind) == "table" then
	kind = kind["ok"]
end
if kind ~= "none" and kind ~= "hash" then
	return redis.error_reply("invalid hash key type")
end

for index = fields_start, #ARGV do
	if ARGV[index] == "" then
		return redis.error_reply("invalid hash field")
	end
end
-- 字段上限可由调用方调大，分批展开参数以免超过 Lua 栈容量；仍在同一脚本内完成删除。
local deleted = 0
for first = fields_start, #ARGV, 256 do
	deleted = deleted + redis.call("hdel", hash_key, unpack(ARGV, first, math.min(first + 255, #ARGV)))
end
-- 任一字段变动都可能与已有字段组合重叠，不能只清除本次组合的负缓存。
redis.call("unlink", registry_key)
return deleted
