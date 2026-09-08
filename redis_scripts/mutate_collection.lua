-- KEYS=[业务key]；ARGV=[hash/set/zset, TTL毫秒, 值...]，Hash为[field,value...]，ZSet为[score,member...]。
-- 成功返回1；空增量仍更新TTL，TTL=0执行PERSIST；脚本不含锁guard，供非guard写入入口使用。
-- 参数错误返回Redis error；执行中Redis错误不回滚已写批次，不能盲目重试增量写。

local key = KEYS[1]
local kind = ARGV[1]
local ttl = tonumber(ARGV[2])

-- 所有参数先于写入校验，避免后项非法时留下部分增量。
if ttl == nil or ttl < 0 then
	return redis.error_reply("invalid ttl")
end
if kind ~= "hash" and kind ~= "set" and kind ~= "zset" then
	return redis.error_reply("unsupported collection type: " .. kind)
end
if kind == "hash" and ((#ARGV - 2) % 2) ~= 0 then
	return redis.error_reply("invalid hash arguments")
end
if kind == "zset" then
	if ((#ARGV - 2) % 2) ~= 0 then
		return redis.error_reply("invalid zset arguments")
	end
	for i = 3, #ARGV, 2 do
		local score = tonumber(ARGV[i])
		if score == nil or score ~= score then
			return redis.error_reply("invalid zset score")
		end
	end
end

local function apply_ttl()
	if ttl > 0 then
		redis.call("pexpire", key, ttl)
	else
		redis.call("persist", key)
	end
end

local command = "zadd"
if kind == "hash" then
	command = "hset"
elseif kind == "set" then
	command = "sadd"
end

-- 每批最多 256 个参数，Hash/ZSet 的字段和值始终成对进入 Redis。
for first = 3, #ARGV, 256 do
	local last = math.min(first + 255, #ARGV)
	redis.call(command, key, unpack(ARGV, first, last))
	-- 后续批次发生运行时错误时，已写入数据仍保留调用方要求的 TTL。
	apply_ttl()
end
-- 空增量也必须应用 TTL=0 的持久化语义。
apply_ttl()
return 1
