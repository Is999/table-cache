-- KEYS=[g个锁 key, marker key, 待删key...]；ARGV=[g, g个owner, marker值, TTL毫秒]，g必须大于0。
-- 正向完成标记模式额外传 ARGV 末项 if_exists，marker 后只有一个只读的业务 key。
-- 成功返回旧key实际删除数；TTL=0表示持久化；marker不得同时在待删列表中。
-- 参数或Redis错误向Go返回，已成功的命令不会自动回滚。

local guard_count = tonumber(ARGV[1]) or 0
if guard_count <= 0 or #KEYS <= guard_count then
	return redis.error_reply("invalid lock guards")
end
-- 必须仍持有全部锁，才能发布 marker 或删除旧值。
for index = 1, guard_count do
	if ARGV[1 + index] == "" or redis.call("get", KEYS[index]) ~= ARGV[1 + index] then
		return redis.error_reply("tablecache lock lost")
	end
end

local marker_index = guard_count + 1
local marker = KEYS[marker_index]
local value = ARGV[guard_count + 2]
local ttl = tonumber(ARGV[guard_count + 3])
local delete_end = #KEYS

if ttl == nil or ttl < 0 then
	return redis.error_reply("invalid marker ttl")
end
-- 业务值与完成标记分次提交。不能让已过期的正向值被后到者当作空回源。
if #ARGV > guard_count + 3 then
	if #ARGV ~= guard_count + 4 or ARGV[guard_count + 4] ~= "if_exists" or #KEYS ~= marker_index + 1 or KEYS[#KEYS] == marker then
		return redis.error_reply("invalid conditional marker")
	end
	if redis.call("exists", KEYS[#KEYS]) == 0 then
		return 0
	end
	delete_end = marker_index
end
for i = marker_index + 1, delete_end do
	if KEYS[i] == marker then
		return redis.error_reply("marker key cannot be deleted")
	end
end

-- SET 失败会立即终止脚本，旧 key 不会进入删除阶段。
if ttl > 0 then
	redis.call("set", marker, value, "PX", ttl)
else
	redis.call("set", marker, value)
end

local deleted = 0
-- 跳过锁和 marker，直接展开最多 256 个待删 key；空列表不发送 UNLINK。
for first = marker_index + 1, delete_end, 256 do
	deleted = deleted + redis.call("unlink", unpack(KEYS, first, math.min(first + 255, delete_end)))
end
return deleted
