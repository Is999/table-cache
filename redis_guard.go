package tablecache

import (
	"context"
	"slices"
	"strings"

	"github.com/Is999/go-utils/errors"
	"github.com/redis/go-redis/v9"
)

const (
	// redisTopologySingle 表示客户端明确连接到非 Cluster Redis。
	redisTopologySingle int32 = iota + 1
	// redisTopologyCluster 表示客户端实际连接到 Cluster 节点。
	redisTopologyCluster
)

// guardedMutationScript 在同一 Lua 边界内校验锁 owner 并执行真实写删。
var guardedMutationScript = redis.NewScript(guardedMutationLua)

// cleanLockGuards 在不修改输入的前提下，拒绝同一锁 key 携带不同 owner。
func cleanLockGuards(guards []LockGuard) ([]LockGuard, error) {
	if len(guards) == 0 {
		return nil, nil
	}
	if len(guards) == 1 {
		key := strings.TrimSpace(guards[0].Key)
		owner := strings.TrimSpace(guards[0].Owner)
		if key == "" || owner == "" {
			return nil, errors.Errorf("缓存提交锁guard不能为空")
		}
		// 已规范的单锁无需复制，后续提交只读取该切片。
		if key == guards[0].Key && owner == guards[0].Owner {
			return guards, nil
		}
		return []LockGuard{{Key: key, Owner: owner}}, nil
	}
	result := make([]LockGuard, len(guards))
	for index, guard := range guards {
		key := strings.TrimSpace(guard.Key)
		owner := strings.TrimSpace(guard.Owner)
		if key == "" || owner == "" {
			return nil, errors.Errorf("缓存提交锁guard不能为空")
		}
		result[index] = LockGuard{Key: key, Owner: owner}
	}
	// 同 key 相邻后才能去重并识别冲突 owner。
	slices.SortFunc(result, func(left, right LockGuard) int {
		return strings.Compare(left.Key, right.Key)
	})
	write := 0
	for _, guard := range result {
		if write > 0 && result[write-1].Key == guard.Key {
			if result[write-1].Owner != guard.Owner {
				return nil, errors.Errorf("缓存提交锁[%s]包含冲突owner", guard.Key)
			}
			continue
		}
		result[write] = guard
		write++
	}
	return result[:write], nil
}

// rejectGuardKeyOverlap 拒绝数据变更覆盖本次提交锁。
func rejectGuardKeyOverlap(guards []LockGuard, keys ...string) error {
	for _, key := range keys {
		for _, guard := range guards {
			// 枚举出的尾空白别名是另一物理 key，不能裁剪后误判成锁。
			if key == guard.Key {
				return errors.Errorf("缓存变更key不能与锁guard重叠")
			}
		}
	}
	return nil
}

// guardedMutationArgs 接收已清理的 guard 和已编码条目；KEYS 先放锁，ARGV 以锁数量和 owner 开头。
func guardedMutationArgs(guards []LockGuard, entry *preparedEntry) ([]string, []any) {
	// 计数单位是 Lua 标量参数，Hash/ZSet 每个字段或成员占两个参数。
	valueCount := 0
	keyCount := len(guards)
	if entry != nil {
		keyCount++
		switch entry.typ {
		case TypeString:
			valueCount = 1
		case TypeHash:
			valueCount = len(entry.mapValues) * 2
		case TypeZSet:
			valueCount = len(entry.zValues) * 2
		default:
			valueCount = len(entry.values)
		}
		if entry.typ != TypeString && entry.overwrite {
			keyCount++
		}
	}
	keys := make([]string, 0, keyCount)
	args := make([]any, 0, len(guards)+6+valueCount)
	args = append(args, len(guards))
	for _, guard := range guards {
		keys = append(keys, guard.Key)
		args = append(args, guard.Owner)
	}
	if entry == nil {
		return keys, append(args, 0, "", 0, 0, 0)
	}
	keys = append(keys, entry.key)
	if entry.typ != TypeString && entry.overwrite {
		keys = append(keys, collectionReplaceTempKey(entry.key))
	}
	overwrite := 0
	if entry.overwrite {
		overwrite = 1
	}
	args = append(args, 1, string(entry.typ), ttlMilliseconds(entry.ttl), overwrite, valueCount)
	switch entry.typ {
	case TypeString:
		args = append(args, entry.stringValue)
	case TypeHash:
		// 固定字段顺序，使增量脚本部分失败时已执行的字段顺序可预测。
		fields := make([]string, 0, len(entry.mapValues))
		for field := range entry.mapValues {
			fields = append(fields, field)
		}
		slices.Sort(fields)
		for _, field := range fields {
			args = append(args, field, entry.mapValues[field])
		}
	case TypeZSet:
		for _, value := range entry.zValues {
			args = append(args, value.Score, value.Member)
		}
	default:
		args = append(args, entry.values...)
	}
	return keys, args
}

// runGuardedMutation 在同一 Lua 中校验 owner 并提交至多一写、多删；返回确认删除数。
func (s *RedisStore) runGuardedMutation(ctx context.Context, client redis.UniversalClient, guards []LockGuard, entry *preparedEntry, deleteKeys []string) (int64, error) {
	keys, args, err := s.prepareGuardedMutation(guards, entry, deleteKeys)
	if err != nil {
		return 0, errors.Tag(err)
	}
	result, err := guardedMutationScript.Run(ctx, client, keys, args...).Int64()
	if err != nil {
		return 0, errors.Tag(normalizeLockGuardError(err))
	}
	return result, nil
}

// prepareGuardedMutation 在发出 Redis 命令前拒绝无效提交参数。
func (s *RedisStore) prepareGuardedMutation(guards []LockGuard, entry *preparedEntry, deleteKeys []string) ([]string, []any, error) {
	guards, err := cleanLockGuards(guards)
	if err != nil {
		return nil, nil, errors.Tag(err)
	}
	if len(guards) == 0 {
		return nil, nil, errors.Errorf("缓存提交缺少锁guard")
	}
	// 公开 DeleteKeys 已在 ApplyMutation 清理；SCAN/ZSCAN 给出的物理 key 再 trim 会误删其无空白别名。
	deleteKeys = uniqueSortedKeys(slices.Clone(deleteKeys))
	keys, args := guardedMutationArgs(guards, entry)
	keys = append(keys, deleteKeys...)
	if err := rejectGuardKeyOverlap(guards, keys[len(guards):]...); err != nil {
		return nil, nil, errors.Tag(err)
	}
	if s.knownDistributedClient() {
		if err := validateSameRedisSlot(keys); err != nil {
			return nil, nil, errors.Tag(err)
		}
	}
	return keys, args, nil
}

// writePreparedEntriesGuarded 供前缀全量替换使用；每条脚本校验 owner，批次整体不具备原子性。
func (s *RedisStore) writePreparedEntriesGuarded(ctx context.Context, guards []LockGuard, entries []preparedEntry) error {
	if len(entries) == 0 {
		return nil
	}
	guards, err := cleanLockGuards(guards)
	if err != nil {
		return errors.Tag(err)
	}
	if len(guards) == 0 {
		return errors.Errorf("缓存提交缺少锁guard")
	}
	for start := 0; start < len(entries); start += defaultWriteBatchChunkSize {
		end := min(start+defaultWriteBatchChunkSize, len(entries))
		if err := s.writePreparedEntriesGuardedChunk(ctx, guards, entries[start:end], true); err != nil {
			if !strings.Contains(strings.ToUpper(err.Error()), "NOSCRIPT") {
				return errors.Tag(err)
			}
			// 调用方仅传覆盖写；NOSCRIPT 时可整批重放，已成功条目会重新设置同一 TTL 时长。
			if retryErr := s.writePreparedEntriesGuardedChunk(ctx, guards, entries[start:end], false); retryErr != nil {
				return errors.Tag(retryErr)
			}
		}
	}
	return nil
}

// writePreparedEntriesGuardedChunk 中各条脚本独立提交，失败不回滚前项。
func (s *RedisStore) writePreparedEntriesGuardedChunk(ctx context.Context, guards []LockGuard, entries []preparedEntry, useSHA bool) error {
	pipe := s.client.Pipeline()
	cmds := make([]pipelineCmd, 0, len(entries))
	for index, entry := range entries {
		keys, args := guardedMutationArgs(guards, &entry)
		if err := rejectGuardKeyOverlap(guards, keys[len(guards):]...); err != nil {
			return errors.Tag(err)
		}
		if s.knownDistributedClient() {
			if err := validateSameRedisSlot(keys); err != nil {
				return errors.Tag(err)
			}
		}
		var cmd redis.Cmder
		// 首条 EVAL 装载脚本后才用 SHA，重放批次则全部发送原文。
		if useSHA && index > 0 {
			cmd = pipe.EvalSha(ctx, guardedMutationScript.Hash(), keys, args...)
		} else {
			cmd = pipe.Eval(ctx, guardedMutationLua, keys, args...)
		}
		cmds = append(cmds, pipelineCmd{key: entry.key, cmd: cmd})
	}
	if err := execAndCheckPipeline(ctx, pipe, cmds); err != nil {
		// 只归一化底层失锁原因，保留批次操作名和失败 key 的诊断信息。
		return errors.Tag(&PipelineExecError{
			Operation: "guarded_write_batch", FailedKeys: failedPipelineKeys(cmds), Cause: normalizeLockGuardError(err),
		})
	}
	return nil
}

// normalizeLockGuardError 把 Lua owner 不匹配收口为稳定业务错误。
func normalizeLockGuardError(err error) error {
	if err == nil {
		return nil
	}
	if strings.Contains(strings.ToLower(err.Error()), "tablecache lock lost") {
		return errors.Wrapf(ErrRefreshLockLost, "缓存提交锁owner已失效")
	}
	return err
}

// knownDistributedClient 仅按客户端接口判断是否需要同槽校验，不执行拓扑探测。
func (s *RedisStore) knownDistributedClient() bool {
	if s == nil || s.client == nil {
		return false
	}
	switch s.client.(type) {
	case *redis.ClusterClient, redisMasterScanner:
		return true
	default:
		return false
	}
}

// isRingTopology 识别必须在 Store 校验期拒绝的 Ring 拓扑。
func (s *RedisStore) isRingTopology() bool {
	if s == nil || s.client == nil {
		return false
	}
	if _, ring := s.client.(*redis.Ring); ring {
		return true
	}
	_, shardScanner := s.client.(redisShardScanner)
	_, masterScanner := s.client.(redisMasterScanner)
	// ClusterClient 同时支持分片和主节点遍历，不能因此误判为 Ring。
	return shardScanner && !masterScanner
}

// AllowsPrefixMutation 仅按客户端类型预判前缀能力；实际操作仍须调用 ValidatePrefixMutation。
func (s *RedisStore) AllowsPrefixMutation(prefix string) bool {
	prefix = strings.TrimSpace(prefix)
	if prefix == "" {
		return false
	}
	if s.isRingTopology() {
		return false
	}
	if _, single := s.client.(*redis.Client); single {
		return true
	}
	if s.knownDistributedClient() {
		return hasRedisClusterHashTag(prefix)
	}
	return false
}

// ValidatePrefixMutation 拒绝跨槽前缀及误连 Cluster 的单节点客户端，未知拓扑按不支持返回。
func (s *RedisStore) ValidatePrefixMutation(ctx context.Context, prefix string) error {
	if err := s.validate(); err != nil {
		return errors.Tag(err)
	}
	prefix = strings.TrimSpace(prefix)
	if prefix == "" {
		return errors.Errorf("缓存前缀不能为空")
	}
	if _, single := s.client.(*redis.Client); single {
		cluster, err := s.detectClusterTopology(ctx)
		if err != nil {
			return errors.Tag(err)
		}
		if cluster {
			return errors.Wrapf(ErrRedisTopologyUnsupported, "Redis单节点客户端连接了Cluster节点，前缀[%s]必须改用ClusterClient", prefix)
		}
		return nil
	}
	if s.AllowsPrefixMutation(prefix) {
		return nil
	}
	if s.knownDistributedClient() {
		return errors.Wrapf(ErrDistributedPrefixHashTagRequired, "Redis Cluster前缀[%s]必须包含固定hash tag", prefix)
	}
	return errors.Wrapf(ErrRedisTopologyUnsupported, "无法确认Redis客户端拓扑，拒绝前缀[%s]执行强一致操作", prefix)
}

// detectClusterTopology 在客户端生命周期内缓存已确认拓扑；连接、鉴权和未知响应不缓存。
func (s *RedisStore) detectClusterTopology(ctx context.Context) (bool, error) {
	switch s.topologyState.Load() {
	case redisTopologySingle:
		return false, nil
	case redisTopologyCluster:
		return true, nil
	}
	info, err := s.client.ClusterInfo(ctx).Result()
	if err == nil {
		cluster := strings.Contains(strings.ToLower(info), "cluster_state:")
		if !cluster {
			return false, errors.Wrapf(ErrRedisTopologyUnsupported, "Redis CLUSTER INFO响应无法确认拓扑")
		}
		s.topologyState.Store(redisTopologyCluster)
		return true, nil
	}
	if isClusterDisabledError(err) {
		s.topologyState.Store(redisTopologySingle)
		return false, nil
	}
	return false, errors.Tag(err)
}

// DeletePatternGuarded 要求调用方用同一锁域协调匹配 key 的写入。
func (s *RedisStore) DeletePatternGuarded(ctx context.Context, pattern string, count int64, guards []LockGuard) (int64, error) {
	if err := s.validate(); err != nil {
		return 0, errors.Tag(err)
	}
	pattern = strings.TrimSpace(pattern)
	if pattern == "" {
		return 0, nil
	}
	// 失败返回已确认删除量，先前成功批次不回滚。
	return s.deletePatternsExceptGuarded(ctx, []string{pattern}, normalizeScanCount(count), nil, guards)
}
