-- KEYS=[g个锁 key, 可选业务key, 仅覆盖集合时的临时key, 待删key...]，Go端校验Cluster同槽。
-- ARGV=[g, g个owner, has_write, 类型, TTL毫秒, overwrite, 值参数数, 值..., 可选续期毫秒]。
-- Hash值为[field,value...]，ZSet为[score,member...]；TTL=0表示持久化，g必须大于0。
-- 成功返回待删列表的实际删除数，不含覆盖旧值；失锁或参数非法返回Redis error。

local guard_count = tonumber(ARGV[1]) or 0
if guard_count <= 0 or #KEYS < guard_count then
	return redis.error_reply("invalid lock guards")
end
local offset = guard_count + 2
local has_write = tonumber(ARGV[offset]) or 0
local kind = ARGV[offset + 1]
local ttl = tonumber(ARGV[offset + 2])
local overwrite = tonumber(ARGV[offset + 3]) or 0
local value_count = tonumber(ARGV[offset + 4]) or 0
local values_start = offset + 5
local target_index = guard_count + 1
local temporary_index = target_index
local delete_start = target_index
local renew_ttl
local renew_requested = has_write == 1 and #ARGV == values_start + value_count
for index = 1, guard_count do
	-- 随写入续租时，锁键异常等同于原独立复核失败；其它提交保留锁命令原始错误。
	local owner = redis.pcall("get", KEYS[index])
	if type(owner) == "table" and owner.err and not renew_requested then
		return owner
	end
	if ARGV[1 + index] == "" or owner ~= ARGV[1 + index] then
		return redis.error_reply("tablecache lock lost")
	end
end

if has_write ~= 0 and has_write ~= 1 then
	return redis.error_reply("invalid guarded write flag")
end
if has_write == 1 then
	-- Lua 出错不会回滚已执行命令，全部参数必须在首个写删动作前校验。
	local last_value = values_start + value_count - 1
	if renew_requested then
		renew_ttl = tonumber(ARGV[last_value + 1])
		if guard_count ~= 1 or renew_ttl == nil or renew_ttl < 1 or renew_ttl % 1 ~= 0 then
			return redis.error_reply("invalid guarded lock renewal")
		end
	elseif #ARGV ~= last_value then
		return redis.error_reply("invalid guarded write arguments")
	end
	if ttl == nil or ttl < 0 or value_count < 0 then
		return redis.error_reply("invalid guarded write arguments")
	end
	if kind ~= "string" and kind ~= "hash" and kind ~= "list" and kind ~= "set" and kind ~= "zset" then
		return redis.error_reply("unsupported guarded write type")
	end
	if (kind == "string" or kind == "list") and overwrite ~= 1 then
		return redis.error_reply("unsupported incremental write type")
	end
	if kind == "string" and value_count ~= 1 then
		return redis.error_reply("invalid string arguments")
	end
	if (kind == "hash" or kind == "zset") and (value_count % 2) ~= 0 then
		return redis.error_reply("invalid paired collection arguments")
	end
	if kind == "zset" then
		for index = values_start, values_start + value_count - 1, 2 do
			local score = tonumber(ARGV[index])
			if score == nil or score ~= score then
				return redis.error_reply("invalid zset score")
			end
		end
	end
	if kind ~= "string" and overwrite == 1 then
		temporary_index = target_index + 1
		if KEYS[target_index] == KEYS[temporary_index] then
			return redis.error_reply("temporary key equals target")
		end
		delete_start = temporary_index + 1
	else
		delete_start = target_index + 1
	end
	for index = delete_start, #KEYS do
		if KEYS[index] == KEYS[target_index] or (temporary_index ~= target_index and KEYS[index] == KEYS[temporary_index]) then
			return redis.error_reply("guarded write key cannot be deleted")
		end
	end
elseif #ARGV ~= offset + 4 then
	return redis.error_reply("invalid guarded delete arguments")
end

-- 锁仍属于本轮且全部参数合法，沿用原租约时长续期后直接提交。
if renew_ttl ~= nil and redis.pcall("pexpire", KEYS[1], renew_ttl) ~= 1 then
	return redis.error_reply("tablecache lock lost")
end

-- 每批写后立即应用 TTL，保证后续批失败时已写部分仍受本次过期策略约束。
local function apply_ttl(key)
	if ttl > 0 then
		redis.call("pexpire", key, ttl)
	else
		redis.call("persist", key)
	end
end

if has_write == 1 then
	local target = KEYS[target_index]
	if kind == "string" then
		if ttl > 0 then
			redis.call("set", target, ARGV[values_start], "PX", ttl)
		else
			redis.call("set", target, ARGV[values_start])
		end
	else
		local destination = target
		if overwrite == 1 then
			-- 先构建临时集合，后续批次失败时仍保留旧目标。
			destination = KEYS[temporary_index]
			redis.call("unlink", destination)
		end
		local command = "zadd"
		if kind == "hash" then
			command = "hset"
		elseif kind == "list" then
			command = "rpush"
		elseif kind == "set" then
			command = "sadd"
		end
		-- 直接展开有界参数窗口；偶数批长保持 Hash/ZSet 参数配对，也限制 Lua 调用栈大小。
		local values_end = values_start + value_count - 1
		for first = values_start, values_end, 256 do
			local last = math.min(first + 255, values_end)
			redis.call(command, destination, unpack(ARGV, first, last))
			if overwrite == 1 then
				-- 后续批次失败时，临时 key 也会在短窗口内自动回收。
				redis.call("pexpire", destination, 60000)
			else
				apply_ttl(destination)
			end
		end
		if overwrite == 1 then
			if value_count == 0 then
				redis.call("unlink", target)
			else
				if redis.call("exists", destination) ~= 1 then
					return redis.error_reply("temporary collection missing")
				end
				-- 先异步释放旧集合，避免 RENAME 同步回收大值。
				redis.call("unlink", target)
				redis.call("rename", destination, target)
				apply_ttl(target)
			end
		else
			apply_ttl(target)
		end
	end
end

local deleted = 0
-- 写入成功后才清理旧 key；后批失败不回滚已删除的批次。
for first = delete_start, #KEYS, 256 do
	local last = math.min(first + 255, #KEYS)
	deleted = deleted + redis.call("unlink", unpack(KEYS, first, last))
end
return deleted
