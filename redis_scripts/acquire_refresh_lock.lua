-- KEYS=[锁 key, 可选的同范围完成标记]；ARGV=[owner, TTL毫秒]。
-- 返回 [1, owner] 或 [0, 当前owner]。竞争时若同一 owner 已发布结果，额外返回 1。

local key = KEYS[1]
local owner = ARGV[1]
local ttl = tonumber(ARGV[2])

if owner == "" or ttl == nil or ttl <= 0 then
	return redis.error_reply("invalid refresh lock arguments")
end
local locked = redis.call("set", key, owner, "PX", ttl, "NX")
if not locked then
	local current = redis.call("get", key) or ""
	if current ~= owner then
		-- 只复用仍在持锁的发布者。探测失败交给常规轮询处理，保留原有读错误和指标。
		if KEYS[2] and current ~= "" and redis.pcall("get", KEYS[2]) == current then
			return {0, current, 1}
		end
		return {0, current}
	end
	-- 响应丢失后的同 owner 重试按续期处理，清除标记同样可重放。
	redis.call("pexpire", key, ttl)
end
if KEYS[2] then
	-- 脚本报错不会回滚 SET。清理失败时在同一原子边界内释放刚取得的锁。
	local cleared = redis.pcall("unlink", KEYS[2])
	if type(cleared) == "table" and cleared.err then
		redis.call("del", key)
		return cleared
	end
end
return {1, owner}
