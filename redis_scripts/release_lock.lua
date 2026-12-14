-- ARGV=[owner] 时释放锁，可在 KEYS[2..] 指定一起删除的固定目标及其元信息。
-- ARGV=[owner, 标记值, TTL毫秒] 时发布 KEYS[2]，可选的 KEYS[3] 是必须仍存在的业务键。
-- 返回实际删除数，失锁返回 0。

if redis.call("get", KEYS[1]) == ARGV[1] then
	if #ARGV == 3 then
		if #KEYS < 2 or #KEYS > 3 or KEYS[2] == KEYS[3] then
			return redis.error_reply("invalid result keys")
		end
		-- 业务值已过期时不发布正向标记，仍需放锁供下一轮回源。
		if not KEYS[3] or redis.call("exists", KEYS[3]) == 1 then
			redis.call("set", KEYS[2], ARGV[2], "PX", ARGV[3])
		end
		return redis.call("del", KEYS[1])
	end
	if #ARGV ~= 1 then
		return redis.error_reply("invalid release arguments")
	end
	if #KEYS > 1 then
		-- 固定目标只有一个提交批次。业务键、占位、完成标记和本轮锁一起移除。
		return redis.call("unlink", unpack(KEYS))
	end
	return redis.call("del", KEYS[1])
end
return 0
