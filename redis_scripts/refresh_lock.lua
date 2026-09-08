-- KEYS=[锁 key]；ARGV=[owner, TTL毫秒]；仅匹配 owner 时续期，返回 1；失锁或 key 已消失返回 0。

if redis.call("get", KEYS[1]) == ARGV[1] then
	return redis.call("pexpire", KEYS[1], ARGV[2])
end
return 0
