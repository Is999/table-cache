-- KEYS=[fields registry]；ARGV=[字段组合签名]；ZSET score为到期毫秒，未过期返回1，否则返回0。

if #KEYS ~= 1 or #ARGV ~= 1 or ARGV[1] == "" then
	return redis.error_reply("invalid fields empty lookup")
end

local key = KEYS[1]
local member = ARGV[1]
-- 用 Redis 时间比较组合到期点，避免应用实例间时钟偏差。
local now = redis.call("time")
local now_ms = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)

local result = 0
local score = redis.call("zscore", key, member)
if score ~= false and tonumber(score) > now_ms then
	result = 1
end

local latest = redis.call("zrevrange", key, 0, 0, "withscores")
if #latest == 0 or tonumber(latest[2]) <= now_ms then
	-- 所有组合均已过期时整 key 释放，避免逐成员清理。
	redis.call("unlink", key)
else
	-- 只清理 256 个过期成员，限制单次读取附带的清理成本。
	local expired = redis.call("zrangebyscore", key, "-inf", now_ms, "limit", 0, 256)
	if #expired > 0 then
		redis.call("zrem", key, unpack(expired))
	end
	-- registry 随最晚到期的组合失效，较短 TTL 的读取不能截断其它组合。
	redis.call("pexpireat", key, math.floor(tonumber(latest[2])))
end
return result
