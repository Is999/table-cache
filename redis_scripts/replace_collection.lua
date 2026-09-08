-- KEYS=[业务key, 同槽临时key]；ARGV=[hash/list/set/zset, TTL毫秒, 值...]，Hash为[field,value...]，ZSet为[score,member...]。
-- 成功返回1；空集合删除旧key，TTL=0表示持久化；非法参数返回Redis error。

local target = KEYS[1]
local temporary = KEYS[2]
local kind = ARGV[1]
local ttl = tonumber(ARGV[2])

if target == temporary then
	return redis.error_reply("temporary key equals target")
end
if ttl == nil or ttl < 0 then
	return redis.error_reply("invalid ttl")
end
if kind ~= "hash" and kind ~= "list" and kind ~= "set" and kind ~= "zset" then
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

-- 先在临时 key 构建集合，全部批次完成前不清旧目标。
redis.call("unlink", temporary)

local command = "zadd"
if kind == "hash" then
	command = "hset"
elseif kind == "list" then
	command = "rpush"
elseif kind == "set" then
	command = "sadd"
end
-- 直接展开 ARGV 的固定窗口，避免逐成员复制；256 为偶数，不会拆开 Hash/ZSet 的参数对。
for first = 3, #ARGV, 256 do
	local last = math.min(first + 255, #ARGV)
	redis.call(command, temporary, unpack(ARGV, first, last))
	-- 后续批次失败时，已建临时集合在 60 秒内自动回收。
	redis.call("pexpire", temporary, 60000)
end

if #ARGV == 2 then
	redis.call("unlink", target)
	return 1
end
if ttl > 0 then
	redis.call("pexpire", temporary, ttl)
end
if redis.call("exists", temporary) ~= 1 then
	return redis.error_reply("temporary collection missing")
end
-- 先异步释放旧集合，避免 RENAME 同步回收大值。
redis.call("unlink", target)
redis.call("rename", temporary, target)
if ttl == 0 then
	-- RENAME 会继承临时 key 的回收 TTL，持久化写入必须清掉它。
	redis.call("persist", target)
end
return 1
