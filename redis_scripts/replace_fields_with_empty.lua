-- KEYS=[g个锁 key, 业务Hash, fields registry]；ARGV=[g, g个owner, 字段组合签名, TTL毫秒, 字段...]，g必须大于0。
-- 成功返回1；失锁或非法输入返回Redis error；字段删除与负缓存登记同脚本执行，Go端限制字段数量。
-- 组合score是按Redis时间计算的到期毫秒。

local guard_count = tonumber(ARGV[1]) or 0
if guard_count <= 0 or #KEYS < guard_count + 2 then
	return redis.error_reply("invalid lock guards")
end
for index = 1, guard_count do
	if ARGV[1 + index] == "" or redis.call("get", KEYS[index]) ~= ARGV[1 + index] then
		return redis.error_reply("tablecache lock lost")
	end
end

local hash_key = KEYS[guard_count + 1]
local registry_key = KEYS[guard_count + 2]
local member = ARGV[guard_count + 2]
local ttl = tonumber(ARGV[guard_count + 3]) or 0
local fields_start = guard_count + 4

if member == "" or ttl <= 0 or #ARGV < fields_start then
	return redis.error_reply("invalid fields empty marker")
end

for index = fields_start, #ARGV do
	if ARGV[index] == "" then
		return redis.error_reply("invalid hash field")
	end
end

-- 兼容 TYPE 的状态表回复与直接字符串回复。
local function key_type(key)
	local kind = redis.call("type", key)
	if type(kind) == "table" then
		return kind["ok"]
	end
	return kind
end

-- 两类 key 都在 HDEL 前预检，避免 registry 类型错误时先删掉旧字段。
local hash_type = key_type(hash_key)
if hash_type ~= "none" and hash_type ~= "hash" then
	return redis.error_reply("invalid hash key type")
end
local registry_type = key_type(registry_key)
if registry_type ~= "none" and registry_type ~= "zset" then
	return redis.error_reply("invalid fields registry type")
end

local now = redis.call("time")
local now_ms = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)
local expires_at = now_ms + ttl

-- 分批展开字段，避免合法的大字段请求超过 Lua 栈容量；负缓存仍在全部删除后登记。
for first = fields_start, #ARGV, 256 do
	redis.call("hdel", hash_key, unpack(ARGV, first, math.min(first + 255, #ARGV)))
end
-- 渐进剪枝，避免某个字段组合的更新承担整个registry的过期清理成本。
local expired = redis.call("zrangebyscore", registry_key, "-inf", now_ms, "limit", 0, 256)
if #expired > 0 then
	redis.call("zrem", registry_key, unpack(expired))
end
redis.call("zadd", registry_key, expires_at, member)
-- 最晚到期组合决定 registry 有效期，短 TTL 更新不能截断其它组合。
local latest = redis.call("zrevrange", registry_key, 0, 0, "withscores")
redis.call("pexpireat", registry_key, math.floor(tonumber(latest[2])))
return 1
