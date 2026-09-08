-- KEYS=[锁 key]；ARGV=[owner]；返回实际删除数 0/1，过期 owner 不能释放后来者的锁。

if redis.call("get", KEYS[1]) == ARGV[1] then
	return redis.call("del", KEYS[1])
end
return 0
