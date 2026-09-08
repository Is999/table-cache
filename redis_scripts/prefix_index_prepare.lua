-- KEYS=[g个锁 key, active位图, manifest]；ARGV=[g, g个owner, 位图TTL毫秒, 八字节空位图]，g必须大于0。
-- 位图正常时续期并返回0；缺失或损坏时撤销manifest、初始化位图并返回1；失锁返回Redis error。

local guard_count = tonumber(ARGV[1]) or 0
if guard_count <= 0 or #KEYS ~= guard_count + 2 then
	return redis.error_reply("invalid lock guards")
end
for index = 1, guard_count do
	if ARGV[1 + index] == "" or redis.call("get", KEYS[index]) ~= ARGV[1 + index] then
		return redis.error_reply("tablecache lock lost")
	end
end

local offset = guard_count + 2
local active = KEYS[guard_count + 1]
local manifest = KEYS[guard_count + 2]
local ttl = tonumber(ARGV[offset])
local empty_bitmap = ARGV[offset + 1]
if ttl == nil or ttl <= 0 or empty_bitmap == nil or empty_bitmap == "" then
	return redis.error_reply("invalid prefix index prepare arguments")
end

local kind = redis.call("type", active)
if type(kind) == "table" then
	kind = kind["ok"]
end
-- SETBIT 按最高分片编号扩展字符串，1～8字节都是合法的64分片位图。
local size = 0
if kind == "string" then
	size = redis.call("strlen", active)
end
-- 仅在全量对账后重置位图，并撤销旧manifest，不能据此宣布在线索引可信。
if size < 1 or size > 8 then
	redis.call("unlink", active)
	redis.call("unlink", manifest)
	redis.call("set", active, empty_bitmap, "PX", ttl)
	return 1
end
redis.call("pexpire", active, ttl)
return 0
