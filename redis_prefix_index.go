package tablecache

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Is999/go-utils/errors"
	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/errgroup"
)

const (
	// prefixIndexShardCount 对应八字节位图；带固定 tag 的前缀仍集中在同一 slot。
	prefixIndexShardCount = 64
	// prefixIndexManifestValue 长度须超过八字节，避免覆盖别的位图后仍被误认有效。
	prefixIndexManifestValue = "tcm:pidx:v2"
	// prefixIndexShardConcurrency 是索引遍历并发上限，避免 64 分片串行 RTT 或无界并发。
	prefixIndexShardConcurrency = 8
	// prefixIndexPipelineCommandLimit 限制单个索引 Pipeline 的 Lua 命令数，避免全量快照生成超大请求。
	prefixIndexPipelineCommandLimit = 64
	// prefixIndexSentinel 让没有业务成员的活跃分片仍可与被淘汰的分片区分。
	prefixIndexSentinel = "\x00tcm:pidx"
	// prefixIndexSentinelScore 使用 double 可精确表达的最大整数，避免自然过期清理删除哨兵。
	prefixIndexSentinelScore = float64(1<<53 - 1)
)

// ErrPrefixIndexUntrusted 表示完整性证据缺失；Manager 撤销 ready 后按配置决定是否允许 SCAN。
var ErrPrefixIndexUntrusted = errors.New("tablecache prefix index untrusted")

// prefixIndexActivateScript 原子读取旧位并登记本次活跃分片，减少索引写路径网络往返。
var prefixIndexActivateScript = redis.NewScript(prefixIndexActivateLua)

// prefixIndexCommitScript 仅在活跃位图类型与长度有效时原子续期并提交 manifest。
var prefixIndexCommitScript = redis.NewScript(prefixIndexCommitLua)

// prefixIndexPrepareScript 在锁栅栏内初始化重建所需的活跃位图，并撤销不再有完整性依据的 manifest。
var prefixIndexPrepareScript = redis.NewScript(prefixIndexPrepareLua)

// redisMasterScanner 表示可遍历 Redis Cluster 全部 master 的客户端能力。
type redisMasterScanner interface {
	// ForEachMaster 可并发调用各主节点回调，任一节点失败都必须返回错误。
	ForEachMaster(context.Context, func(context.Context, *redis.Client) error) error
}

// redisShardScanner 表示只有分片遍历能力的客户端，用于识别并拒绝 Ring 类拓扑。
type redisShardScanner interface {
	// ForEachShard 不能证明多 key 同槽，因此该能力不能替代 Cluster 主节点枚举。
	ForEachShard(context.Context, func(context.Context, *redis.Client) error) error
}

// RedisPrefixPattern 把 Redis key 前缀转换成只匹配该字面前缀的 glob pattern。
func RedisPrefixPattern(prefix string) string {
	return EscapeRedisGlobLiteral(prefix) + "*"
}

// EscapeRedisGlobLiteral 转义 Redis glob 元字符，避免业务前缀被解释成通配表达式。
func EscapeRedisGlobLiteral(value string) string {
	if !strings.ContainsAny(value, "*?[]\\") {
		return value
	}
	var builder strings.Builder
	builder.Grow(len(value))
	// Redis 按字节匹配 key；按 rune 重编码会改变非法 UTF-8 字节，扩大或偏移删除范围。
	for index := range len(value) {
		char := value[index]
		switch char {
		case '*', '?', '[', ']', '\\':
			builder.WriteByte('\\')
		}
		builder.WriteByte(char)
	}
	return builder.String()
}

// addPrefixIndexKeysGuarded 忽略空登记，其余索引写入必须携带共同前缀锁。
func (s *RedisStore) addPrefixIndexKeysGuarded(ctx context.Context, indexKey string, ttl time.Duration, guards []LockGuard, keys ...string) error {
	if err := validatePrefixIndexMutation(indexKey, ttl, guards, keys); err != nil {
		return errors.Tag(err)
	}
	indexKey = strings.TrimSpace(indexKey)
	cleanKeys := uniqueSortedKeys(cleanRedisKeys(keys))
	if indexKey == "" || len(cleanKeys) == 0 {
		return nil
	}
	return s.addPrefixIndexKeysGuardedInternal(ctx, indexKey, ttl, cleanKeys, guards)
}

// validatePrefixIndexMutation 不改输入；整批提交前复用此校验，防止后项无效时留下前项索引。
func validatePrefixIndexMutation(indexKey string, ttl time.Duration, guards []LockGuard, keys []string) error {
	if strings.TrimSpace(indexKey) == "" {
		return nil
	}
	var hasMembers, reserved bool
	for _, key := range keys {
		key = strings.TrimSpace(key)
		hasMembers = hasMembers || key != ""
		reserved = reserved || key == prefixIndexSentinel
	}
	if !hasMembers {
		return nil
	}
	if ttl < time.Millisecond {
		return errors.Errorf("前缀索引TTL不能小于1ms")
	}
	// 索引与业务提交须共用前缀锁，不能让全量重建穿过两阶段登记。
	if len(guards) == 0 {
		return errors.Wrapf(ErrInvalidConfig, "前缀索引变更必须持有与全量替换和删除共用的锁guard")
	}
	// 同名 ZSet 成员会覆盖哨兵，现有索引协议无法同时表达二者。
	if reserved {
		return errors.Wrapf(ErrInvalidConfig, "前缀索引成员不能使用内部保留值[%q]", prefixIndexSentinel)
	}
	return nil
}

// DeletePrefixIndexKeys 只使用可信索引删除业务 key；失败时返回已删除数量，不自行降级 SCAN。
func (s *RedisStore) DeletePrefixIndexKeys(ctx context.Context, indexKey string, count int64, guards []LockGuard) (int64, error) {
	if err := s.validate(); err != nil {
		return 0, errors.Tag(err)
	}
	indexKey = strings.TrimSpace(indexKey)
	if indexKey == "" {
		return 0, nil
	}
	count = normalizeScanCount(count)
	deleted, err := s.deletePrefixIndexKeysGuarded(ctx, indexKey, count, nil, guards)
	if err != nil {
		return deleted, errors.Tag(err)
	}
	return deleted, nil
}

// ReplacePrefix 以新快照替换前缀数据，失败返回已确认删除数。
func (s *RedisStore) ReplacePrefix(ctx context.Context, mutation PrefixReplaceMutation) (int64, error) {
	if err := s.validate(); err != nil {
		return 0, errors.Tag(err)
	}
	mutation.IndexKey = strings.TrimSpace(mutation.IndexKey)
	mutation.ReadyKey = strings.TrimSpace(mutation.ReadyKey)
	mutation.Prefix = strings.TrimSpace(mutation.Prefix)
	guards, err := cleanLockGuards(mutation.Guards)
	if err != nil {
		return 0, errors.Tag(err)
	}
	if len(guards) == 0 {
		return 0, errors.Errorf("安全前缀替换缺少锁guard")
	}
	if err := s.ValidatePrefixMutation(ctx, mutation.Prefix); err != nil {
		return 0, errors.Tag(err)
	}
	indexEnabled := mutation.IndexKey != ""
	if indexEnabled && mutation.IndexTTL < time.Millisecond {
		return 0, errors.Errorf("安全前缀替换的索引TTL不能小于1ms")
	}
	entries := mutation.Entries
	prepared, err := s.prepareWriteEntries(entries)
	if err != nil {
		return 0, errors.Tag(err)
	}
	for _, entry := range prepared {
		// 增量条目会保留快照已移除的字段或成员，不能用于全量替换。
		if !entry.overwrite {
			return 0, errors.Wrapf(ErrInvalidConfig, "安全前缀替换不能增量写入key[%s]", entry.key)
		}
	}
	keepKeys := prefixReplaceKeepKeys(entries, mutation.KeepKeys)
	// 保留集合也包含空值、完成标记等内部 key，清理阶段不能仅按业务 Entry 判断。
	keepSet := make(map[string]struct{}, len(keepKeys))
	for _, key := range keepKeys {
		if indexEnabled && key == prefixIndexSentinel {
			return 0, errors.Wrapf(ErrInvalidConfig, "前缀索引成员不能使用内部保留值[%q]", prefixIndexSentinel)
		}
		keepSet[key] = struct{}{}
	}
	var ready bool
	if indexEnabled {
		ready, err = s.prefixIndexReady(ctx, mutation.ReadyKey, mutation.IndexKey)
		if err != nil {
			return 0, errors.Tag(err)
		}
		if ready {
			if _, trustErr := s.trustedPrefixIndexShards(ctx, mutation.IndexKey); trustErr != nil {
				if !errors.Is(trustErr, ErrPrefixIndexUntrusted) {
					return 0, errors.Tag(trustErr)
				}
				ready = false
			}
		}
	}
	patterns := uniqueSortedKeys(cleanRedisKeys(mutation.DeletePatterns))
	if len(patterns) == 0 {
		return 0, errors.Errorf("安全前缀替换需要有效DeletePatterns完成旧快照对账")
	}
	mutation.DeletePatterns = patterns
	if mutation.ReadyKey != "" {
		// 提交完成前不恢复 ready，失败后的显式删除不能误用这份未完成的索引。
		if _, err := s.runGuardedMutation(ctx, s.client, guards, nil, []string{mutation.ReadyKey}); err != nil {
			return 0, errors.Tag(err)
		}
	}
	if indexEnabled {
		// 新 key 必须先进入索引；后续写入失败只会留下多余索引，不会形成漏记。
		if err := s.addPrefixIndexKeysGuardedInternal(ctx, mutation.IndexKey, mutation.IndexTTL, keepKeys, guards); err != nil {
			return 0, errors.Tag(err)
		}
		if ready {
			manifestExists, err := s.Exists(ctx, mutation.IndexKey)
			if err != nil {
				return 0, errors.Tag(err)
			}
			if !manifestExists {
				ready = false
			}
		}
	}
	// 新快照全部写完后才清理旧值，写入失败不能先清空旧前缀。
	if err := s.writePreparedEntriesGuarded(ctx, guards, prepared); err != nil {
		return 0, errors.Tag(err)
	}
	// 全量刷新已持有权威 keepSet；索引失信时必须 SCAN 对账，不能凭残缺索引宣布替换完成。
	count := normalizeScanCount(mutation.ScanCount)
	var deleted int64
	if indexEnabled && ready {
		deleted, err = s.deletePrefixIndexKeysGuarded(ctx, mutation.IndexKey, count, keepSet, guards)
		if errors.Is(err, ErrPrefixIndexUntrusted) {
			var scanDeleted int64
			scanDeleted, err = s.deletePatternsExceptGuarded(ctx, mutation.DeletePatterns, count, keepSet, guards)
			deleted += scanDeleted
		}
	} else {
		deleted, err = s.deletePatternsExceptGuarded(ctx, mutation.DeletePatterns, count, keepSet, guards)
	}
	if err != nil {
		return deleted, errors.Tag(err)
	}
	if indexEnabled {
		if err := s.rebuildPrefixIndexAfterCleanup(ctx, mutation.IndexKey, mutation.IndexTTL, keepKeys, guards); err != nil {
			return deleted, errors.Tag(err)
		}
	}
	return deleted, nil
}

// prefixIndexReady 只检查 ready 与 manifest 的存在性；使用索引前还须检查位图和哨兵。
func (s *RedisStore) prefixIndexReady(ctx context.Context, readyKey string, indexKey string) (bool, error) {
	if readyKey == "" {
		return false, nil
	}
	values, err := s.ExistsMulti(ctx, readyKey, indexKey)
	if err != nil {
		return false, errors.Tag(err)
	}
	return values[readyKey] && values[indexKey], nil
}

// prefixReplaceKeepKeys 汇总快照与显式保留的内部标记；裁剪、去重不修改调用方切片。
func prefixReplaceKeepKeys(entries []Entry, keys []string) []string {
	result := make([]string, 0, len(entries)+len(keys))
	result = append(result, keys...)
	for _, entry := range entries {
		result = append(result, entry.Key)
	}
	return uniqueSortedKeys(cleanRedisKeys(result))
}

// addPrefixIndexKeysGuardedInternal 按成员哈希写入索引，每批提交复核 owner，禁止失锁后修复可信状态。
func (s *RedisStore) addPrefixIndexKeysGuardedInternal(ctx context.Context, indexKey string, ttl time.Duration, keys []string, guards []LockGuard) error {
	if len(keys) == 0 {
		return nil
	}
	groups := make(map[int][]string)
	for _, key := range keys {
		shard := prefixIndexMemberShard(key)
		groups[shard] = append(groups[shard], key)
	}
	shards := make([]int, 0, len(groups))
	for shard := range groups {
		shards = append(shards, shard)
	}
	// 活跃位必须先于成员写入；脚本同时返回旧位，供分片Lua判断哨兵完整性。
	previous, err := s.activatePrefixIndexShards(ctx, indexKey, ttl, shards, guards)
	if err != nil {
		return errors.Tag(err)
	}
	if err := s.writePrefixIndexGroups(ctx, indexKey, ttl, groups, previous, guards, false); err != nil {
		if !strings.Contains(strings.ToLower(err.Error()), "missing sentinel") {
			return errors.Tag(err)
		}
		// 淘汰或在线剪枝后，补回当前成员不能证明历史齐全；先撤销 manifest，再有限重放。
		if len(guards) > 0 {
			if _, unlinkErr := s.runGuardedMutation(ctx, s.client, guards, nil, []string{indexKey}); unlinkErr != nil {
				return errors.Tag(unlinkErr)
			}
		} else if unlinkErr := s.client.Unlink(ctx, indexKey).Err(); unlinkErr != nil {
			return errors.Tag(unlinkErr)
		}
		// 重放仍按在线规则检查剪枝；积压未消化或再次淘汰时返回错误，交给全量刷新重新对账。
		if err := s.writePrefixIndexGroups(ctx, indexKey, ttl, groups, nil, guards, false); err != nil {
			return errors.Tag(err)
		}
	}
	return nil
}

// activatePrefixIndexShards 先登记活跃位，再返回旧位供写分片时判断是否必须已有哨兵。
func (s *RedisStore) activatePrefixIndexShards(ctx context.Context, indexKey string, ttl time.Duration, shards []int, guards []LockGuard) (map[int]bool, error) {
	guards, err := cleanLockGuards(guards)
	if err != nil {
		return nil, errors.Tag(err)
	}
	activeKey := prefixIndexActiveKey(indexKey)
	keys := make([]string, 0, len(guards)+2)
	args := make([]any, 0, len(guards)+len(shards)+2)
	args = append(args, len(guards))
	for _, guard := range guards {
		keys = append(keys, guard.Key)
		args = append(args, guard.Owner)
	}
	keys = append(keys, activeKey, indexKey)
	if err := rejectGuardKeyOverlap(guards, activeKey, indexKey); err != nil {
		return nil, errors.Tag(err)
	}
	args = append(args, ttlMilliseconds(scaleDuration(ttl, 3)))
	for _, shard := range shards {
		args = append(args, shard)
	}
	if s.knownDistributedClient() {
		if err := validateSameRedisSlot(keys); err != nil {
			return nil, errors.Tag(err)
		}
	}
	values, err := prefixIndexActivateScript.Run(ctx, s.client, keys, args...).Slice()
	if err != nil {
		return nil, errors.Tag(normalizeLockGuardError(err))
	}
	if len(values) != len(shards) {
		return nil, errors.Errorf("前缀索引活跃分片脚本返回值无效")
	}
	result := make(map[int]bool, len(shards))
	for index, shard := range shards {
		result[shard] = fmt.Sprint(values[index]) == "1"
	}
	return result, nil
}

// writePrefixIndexGroups 按命令上限分批写索引，失败保留先前批次的结果。
func (s *RedisStore) writePrefixIndexGroups(ctx context.Context, indexKey string, ttl time.Duration, groups map[int][]string, require map[int]bool, guards []LockGuard, prune bool) error {
	guards, err := cleanLockGuards(guards)
	if err != nil {
		return errors.Tag(err)
	}
	// 固定分片顺序，使跨 Pipeline 的部分提交与失败位置可预测。
	shards := make([]int, 0, len(groups))
	for shard := range groups {
		shards = append(shards, shard)
	}
	slices.Sort(shards)

	pipe := s.client.Pipeline()
	cmds := make([]pipelineCmd, 0, prefixIndexPipelineCommandLimit)
	flush := func() error {
		if len(cmds) == 0 {
			return nil
		}
		if err := execAndCheckPipeline(ctx, pipe, cmds); err != nil {
			// 分片写入与激活阶段使用同一失锁错误，保留 Pipeline 的失败 key 供调用方排障。
			return errors.Tag(&PipelineExecError{Operation: "prefix_index_add", FailedKeys: failedPipelineKeys(cmds), Cause: normalizeLockGuardError(err)})
		}
		// Exec 已消费队列；检查成功后释放命令引用，复用本轮 Pipeline 与固定容量元数据。
		clear(cmds)
		cmds = cmds[:0]
		return nil
	}

	for _, shard := range shards {
		// 同一分片的所有批次使用相同 key；guard owner 仍由每批 Lua 在提交时检查。
		shardKey := prefixIndexShardKey(indexKey, shard)
		keys := make([]string, 0, len(guards)+1)
		for _, guard := range guards {
			keys = append(keys, guard.Key)
		}
		keys = append(keys, shardKey)
		if err := rejectGuardKeyOverlap(guards, shardKey); err != nil {
			return errors.Tag(err)
		}
		if s.knownDistributedClient() {
			if err := validateSameRedisSlot(keys); err != nil {
				return errors.Tag(err)
			}
		}
		members := groups[shard]
		// 空分组仍发一批，供全量对账后恢复哨兵并剪枝。
		batchCount := max(1, (len(members)+defaultWriteBatchChunkSize-1)/defaultWriteBatchChunkSize)
		for batchIndex := 0; batchIndex < batchCount; batchIndex++ {
			start := min(batchIndex*defaultWriteBatchChunkSize, len(members))
			end := min(start+defaultWriteBatchChunkSize, len(members))
			batch := members[start:end]
			args := make([]any, 0, len(guards)+len(batch)+7)
			args = append(args, len(guards))
			for _, guard := range guards {
				args = append(args, guard.Owner)
			}
			// 分片保存 3×TTL，成员按最近登记时间保留 2×TTL；score 不是业务 key 的到期时间。
			args = append(args,
				ttlMilliseconds(scaleDuration(ttl, 3)),
				ttlMilliseconds(scaleDuration(ttl, 2)),
				boolInt(prefixIndexBatchRequiresSentinel(require, shard, batchIndex)),
				boolInt(prune),
				prefixIndexSentinel,
				prefixIndexSentinelScore,
			)
			for _, member := range batch {
				args = append(args, member)
			}
			cmds = append(cmds, pipelineCmd{key: shardKey, cmd: pipe.Eval(ctx, prefixIndexAddScript, keys, args...)})
			if len(cmds) == prefixIndexPipelineCommandLimit {
				if err := flush(); err != nil {
					return errors.Tag(err)
				}
			}
		}
	}
	return errors.Tag(flush())
}

// prefixIndexBatchRequiresSentinel 只允许每个分片首批按旧位图决定是否重建，后续批次必须证明前批仍存在。
func prefixIndexBatchRequiresSentinel(require map[int]bool, shard int, batchIndex int) bool {
	return batchIndex > 0 || require[shard]
}

// restorePrefixIndexSentinels 只在全量对账后补哨兵、续期和剪枝；在线补哨兵会掩盖分片淘汰。
func (s *RedisStore) restorePrefixIndexSentinels(ctx context.Context, indexKey string, ttl time.Duration, guards []LockGuard) error {
	shards, err := s.prefixIndexActiveShards(ctx, indexKey)
	if err != nil {
		return errors.Tag(err)
	}
	groups := make(map[int][]string, len(shards))
	for _, shard := range shards {
		groups[shard] = nil
	}
	return errors.Tag(s.writePrefixIndexGroups(ctx, indexKey, ttl, groups, nil, guards, true))
}

// rebuildPrefixIndexAfterCleanup 只接收已完成业务对账的快照。
func (s *RedisStore) rebuildPrefixIndexAfterCleanup(ctx context.Context, indexKey string, ttl time.Duration, keepKeys []string, guards []LockGuard) error {
	if err := s.preparePrefixIndexRebuild(ctx, indexKey, ttl, guards); err != nil {
		return errors.Tag(err)
	}
	// 哨兵须先于成员恢复，避免事后补哨兵掩盖成员写入期间的分片淘汰。
	if err := s.restorePrefixIndexSentinels(ctx, indexKey, ttl, guards); err != nil {
		return errors.Tag(err)
	}
	// 恢复哨兵时可能剪掉旧登记，必须重新登记本次权威成员。
	if err := s.addPrefixIndexKeysGuardedInternal(ctx, indexKey, ttl, keepKeys, guards); err != nil {
		return errors.Tag(err)
	}
	if err := s.commitPrefixIndex(ctx, indexKey, ttl, guards); err != nil {
		return errors.Tag(err)
	}
	// manifest 提交只检查位图，仍须确认写入期间没有分片被淘汰。
	_, err := s.trustedPrefixIndexShards(ctx, indexKey)
	return errors.Tag(err)
}

// preparePrefixIndexRebuild 在 guard 有效时初始化活跃位图；位图缺失或损坏时同步撤销旧 manifest。
func (s *RedisStore) preparePrefixIndexRebuild(ctx context.Context, indexKey string, ttl time.Duration, guards []LockGuard) error {
	guards, err := cleanLockGuards(guards)
	if err != nil {
		return errors.Tag(err)
	}
	if len(guards) == 0 {
		return errors.Errorf("前缀索引重建缺少锁guard")
	}
	activeKey := prefixIndexActiveKey(indexKey)
	keys := make([]string, 0, len(guards)+2)
	args := make([]any, 0, len(guards)+3)
	args = append(args, len(guards))
	for _, guard := range guards {
		keys = append(keys, guard.Key)
		args = append(args, guard.Owner)
	}
	keys = append(keys, activeKey, indexKey)
	if err := rejectGuardKeyOverlap(guards, activeKey, indexKey); err != nil {
		return errors.Tag(err)
	}
	args = append(args, ttlMilliseconds(scaleDuration(ttl, 3)), encodePrefixIndexBitmap(0))
	if s.knownDistributedClient() {
		if err := validateSameRedisSlot(keys); err != nil {
			return errors.Tag(err)
		}
	}
	if _, err := prefixIndexPrepareScript.Run(ctx, s.client, keys, args...).Int64(); err != nil {
		return errors.Tag(normalizeLockGuardError(err))
	}
	return nil
}

// prefixIndexActiveKey 保留现有 tag；普通索引则以完整 indexKey 作 tag，使位图与 manifest 同槽。
func prefixIndexActiveKey(indexKey string) string {
	if hasRedisClusterHashTag(indexKey) {
		return prefixIndexChildKey(indexKey, "active")
	}
	return tablecacheMetaKey("pidx:active", indexKey)
}

// encodePrefixIndexBitmap 按 Redis SETBIT 的高位优先顺序编码，分片 0 对应首字节最高位。
func encodePrefixIndexBitmap(bitmap uint64) string {
	value := make([]byte, prefixIndexShardCount/8)
	for shard := 0; shard < prefixIndexShardCount; shard++ {
		if bitmap&(uint64(1)<<shard) != 0 {
			value[shard/8] |= byte(1 << (7 - shard%8))
		}
	}
	return string(value)
}

// decodePrefixIndexBitmap 接受 SETBIT 按需扩展的 1～8 字节位图，未出现的尾字节视为零。
func decodePrefixIndexBitmap(value string) (uint64, error) {
	if len(value) == 0 || len(value) > prefixIndexShardCount/8 {
		return 0, errors.Wrapf(ErrPrefixIndexUntrusted, "前缀索引活跃分片位图长度[%d]异常", len(value))
	}
	value += strings.Repeat("\x00", prefixIndexShardCount/8-len(value))
	var bitmap uint64
	for shard := 0; shard < prefixIndexShardCount; shard++ {
		if value[shard/8]&byte(1<<(7-shard%8)) != 0 {
			bitmap |= uint64(1) << shard
		}
	}
	return bitmap, nil
}

// prefixIndexActiveShards 拒绝缺失或损坏的位图；合法空位图返回空分片，不能代替 manifest 检查。
func (s *RedisStore) prefixIndexActiveShards(ctx context.Context, indexKey string) ([]int, error) {
	value, err := s.client.Get(ctx, prefixIndexActiveKey(indexKey)).Result()
	if err == redis.Nil {
		return nil, errors.Wrapf(ErrPrefixIndexUntrusted, "前缀索引活跃分片位图不存在")
	}
	if err != nil {
		return nil, errors.Tag(err)
	}
	bitmap, err := decodePrefixIndexBitmap(value)
	if err != nil {
		return nil, errors.Tag(err)
	}
	shards := make([]int, 0, prefixIndexShardCount)
	for shard := 0; shard < prefixIndexShardCount; shard++ {
		if bitmap&(uint64(1)<<shard) != 0 {
			shards = append(shards, shard)
		}
	}
	return shards, nil
}

// requirePrefixIndexManifest 检查全量对账证据；哨兵可能被在线重放补回，不能替代 manifest。
func (s *RedisStore) requirePrefixIndexManifest(ctx context.Context, indexKey string) error {
	version, err := s.client.Get(ctx, indexKey).Result()
	if err != nil || version != prefixIndexManifestValue {
		if err != nil && err != redis.Nil {
			return errors.Tag(err)
		}
		return errors.Wrapf(ErrPrefixIndexUntrusted, "前缀索引manifest版本不可信")
	}
	return nil
}

// trustedPrefixIndexShards 检查 manifest、位图和全部活跃分片哨兵；缺失为失信，Redis 错误原样上抛。
func (s *RedisStore) trustedPrefixIndexShards(ctx context.Context, indexKey string) ([]int, error) {
	if err := s.requirePrefixIndexManifest(ctx, indexKey); err != nil {
		return nil, errors.Tag(err)
	}
	shards, err := s.prefixIndexActiveShards(ctx, indexKey)
	if err != nil {
		return nil, errors.Tag(err)
	}
	if len(shards) == 0 {
		return shards, nil
	}
	pipe := s.client.Pipeline()
	cmds := make([]*redis.FloatCmd, 0, len(shards))
	for _, shard := range shards {
		cmds = append(cmds, pipe.ZScore(ctx, prefixIndexShardKey(indexKey, shard), prefixIndexSentinel))
	}
	_, execErr := pipe.Exec(ctx)
	for index, cmd := range cmds {
		if cmd.Err() == redis.Nil {
			return nil, errors.Wrapf(ErrPrefixIndexUntrusted, "前缀索引活跃分片[%d]缺失", shards[index])
		}
		if cmd.Err() != nil {
			return nil, errors.Tag(cmd.Err())
		}
	}
	if execErr != nil {
		return nil, errors.Tag(execErr)
	}
	return shards, nil
}

// filterPrefixIndexSentinel 原地过滤哨兵，避免把完整性证据当作业务 key 删除。
func filterPrefixIndexSentinel(keys []string) []string {
	result := keys[:0]
	for _, key := range keys {
		if key != prefixIndexSentinel {
			result = append(result, key)
		}
	}
	return result
}

// deletePrefixIndexKeysGuarded 删除可信索引中 keep 以外的业务 key；keep 为 nil 时全部删除。
func (s *RedisStore) deletePrefixIndexKeysGuarded(ctx context.Context, indexKey string, count int64, keep map[string]struct{}, guards []LockGuard) (int64, error) {
	shards, err := s.trustedPrefixIndexShards(ctx, indexKey)
	if err != nil {
		return 0, errors.Tag(err)
	}
	var deleted atomic.Int64
	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(prefixIndexShardConcurrency)
	for _, shard := range shards {
		shardKey := prefixIndexShardKey(indexKey, shard)
		group.Go(func() error {
			actual, err := s.deletePrefixIndexShardGuarded(groupCtx, shardKey, count, keep, guards)
			deleted.Add(actual)
			return errors.Tag(err)
		})
	}
	if err := group.Wait(); err != nil {
		return deleted.Load(), errors.Tag(err)
	}
	// 遍历期间完整性证据可能失效，结束后再复核 manifest；Wait 后不能复用已取消的 groupCtx。
	return deleted.Load(), errors.Tag(s.requirePrefixIndexManifest(ctx, indexKey))
}

// deletePrefixIndexShardGuarded 按分片枚举并返回已确认删除的业务 key 数量。
func (s *RedisStore) deletePrefixIndexShardGuarded(ctx context.Context, shardKey string, count int64, keep map[string]struct{}, guards []LockGuard) (int64, error) {
	if err := s.requirePrefixIndexSentinel(ctx, shardKey); err != nil {
		return 0, errors.Tag(err)
	}
	var cursor uint64
	var deleted int64
	for {
		values, next, err := s.client.ZScan(ctx, shardKey, cursor, "*", count).Result()
		if err != nil {
			return deleted, errors.Tag(err)
		}
		keys := make([]string, 0, len(values)/2)
		for index := 0; index+1 < len(values); index += 2 {
			keys = append(keys, values[index])
		}
		keys = filterPrefixIndexSentinel(keys)
		if keep != nil {
			keys = filterStaleKeys(keys, keep)
		}
		// 只删除业务 key，保留登记交给时间剪枝，避免旧 owner 清掉新 owner 的成员。
		for start := 0; start < len(keys); start += s.unlinkChunkSize {
			end := min(start+s.unlinkChunkSize, len(keys))
			actual, err := s.runGuardedMutation(ctx, s.client, guards, nil, keys[start:end])
			deleted += actual
			if err != nil {
				return deleted, errors.Tag(err)
			}
		}
		cursor = next
		if cursor == 0 {
			break
		}
	}
	// 扫描中途分片被淘汰也会游标归零，结束前须再次确认哨兵。
	if err := s.requirePrefixIndexSentinel(ctx, shardKey); err != nil {
		return deleted, errors.Tag(err)
	}
	return deleted, nil
}

// requirePrefixIndexSentinel 验证分片在当前读取时刻仍具备完整性证据。
func (s *RedisStore) requirePrefixIndexSentinel(ctx context.Context, shardKey string) error {
	if err := s.client.ZScore(ctx, shardKey, prefixIndexSentinel).Err(); err != nil {
		if err == redis.Nil {
			return errors.Wrapf(ErrPrefixIndexUntrusted, "前缀索引分片[%s]缺少哨兵", shardKey)
		}
		return errors.Tag(err)
	}
	return nil
}

// deletePatternsExceptGuarded 删除匹配模式且不在 keep 中的 key；keep 为 nil 时全部删除。
func (s *RedisStore) deletePatternsExceptGuarded(ctx context.Context, patterns []string, count int64, keep map[string]struct{}, guards []LockGuard) (int64, error) {
	var deleted int64
	for _, pattern := range uniqueSortedKeys(cleanRedisKeys(patterns)) {
		for {
			// Cluster master 回调可能并发，两个计数都只在全部回调返回后读取。
			var passDeleted atomic.Int64
			var candidates atomic.Int64
			err := s.forEachScanNode(ctx, func(nodeCtx context.Context, client redis.UniversalClient) error {
				var cursor uint64
				for {
					keys, next, err := client.Scan(nodeCtx, cursor, pattern, count).Result()
					if err != nil {
						return errors.Tag(err)
					}
					keys = filterStaleKeys(keys, keep)
					candidates.Add(int64(len(keys)))
					for start := 0; start < len(keys); start += s.unlinkChunkSize {
						end := min(start+s.unlinkChunkSize, len(keys))
						actual, err := s.runGuardedMutation(nodeCtx, client, guards, nil, keys[start:end])
						// 丢失回复的删除无法确认，不计入公开返回数量。
						passDeleted.Add(actual)
						if err != nil {
							return errors.Tag(err)
						}
					}
					cursor = next
					if cursor == 0 {
						return nil
					}
				}
			})
			// 先合并本轮成功批次再处理错误，不能丢掉其它页或 master 已确认的删除量。
			deleted += passDeleted.Load()
			if err != nil {
				return deleted, errors.Tag(err)
			}
			// 边删边 SCAN 可能重复或漏页，须重扫至整轮无候选，不能凭删除数为零结束。
			if candidates.Load() == 0 {
				break
			}
		}
	}
	return deleted, nil
}

// forEachScanNode 遍历全部 Cluster 主节点；缺少枚举能力时返回错误，不能只扫描默认节点。
func (s *RedisStore) forEachScanNode(ctx context.Context, visit func(context.Context, redis.UniversalClient) error) error {
	if scanner, ok := s.client.(redisMasterScanner); ok {
		return errors.Tag(scanner.ForEachMaster(ctx, func(nodeCtx context.Context, client *redis.Client) error {
			return visit(nodeCtx, client)
		}))
	}
	cluster, err := s.detectClusterTopology(ctx)
	if err != nil {
		return errors.Tag(err)
	}
	if cluster {
		return errors.Wrapf(ErrRedisTopologyUnsupported, "Redis Cluster客户端未暴露ForEachMaster拓扑能力")
	}
	return visit(ctx, s.client)
}

// isClusterDisabledError 仅接受 Redis 明确关闭 Cluster 的响应，网络或权限错误不能据此降级。
func isClusterDisabledError(err error) bool {
	if err == nil {
		return false
	}
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "cluster support disabled")
}

// filterStaleKeys 按原始物理 key 比较快照；不能裁剪空白，也不对 SCAN 结果套用索引哨兵规则。
func filterStaleKeys(keys []string, keep map[string]struct{}) []string {
	result := keys[:0]
	for _, key := range keys {
		if _, ok := keep[key]; !ok {
			result = append(result, key)
		}
	}
	return result
}

// commitPrefixIndex 原子续期位图并写 manifest；调用方还需复核分片哨兵，之后才可发布 ready。
func (s *RedisStore) commitPrefixIndex(ctx context.Context, indexKey string, ttl time.Duration, guards []LockGuard) error {
	guards, err := cleanLockGuards(guards)
	if err != nil {
		return errors.Tag(err)
	}
	if len(guards) == 0 {
		return errors.Errorf("前缀索引提交缺少锁guard")
	}
	activeKey := prefixIndexActiveKey(indexKey)
	keys := make([]string, 0, len(guards)+2)
	args := make([]any, 0, len(guards)+4)
	args = append(args, len(guards))
	for _, guard := range guards {
		keys = append(keys, guard.Key)
		args = append(args, guard.Owner)
	}
	keys = append(keys, activeKey, indexKey)
	if err := rejectGuardKeyOverlap(guards, activeKey, indexKey); err != nil {
		return errors.Tag(err)
	}
	args = append(args,
		ttlMilliseconds(scaleDuration(ttl, 3)),
		ttlMilliseconds(scaleDuration(ttl, 2)),
		prefixIndexManifestValue,
	)
	if s.knownDistributedClient() {
		if err := validateSameRedisSlot(keys); err != nil {
			return errors.Tag(err)
		}
	}
	committed, err := prefixIndexCommitScript.Run(ctx, s.client, keys, args...).Int()
	if err != nil {
		return errors.Tag(normalizeLockGuardError(err))
	}
	if committed != 1 {
		return errors.Wrapf(ErrPrefixIndexUntrusted, "前缀索引活跃分片位图不存在或类型无效")
	}
	return nil
}

// prefixIndexMemberShard 使用既有 FNV-1a 字节序列取低六位；修改算法会让历史成员落到错误分片。
func prefixIndexMemberShard(key string) int {
	// FNV-1a 常量属于 Redis 索引分片协议，不能随散列实现替换而更改。
	const offset32 = uint32(2166136261)
	const prime32 = uint32(16777619)
	hash := offset32
	for index := 0; index < len(key); index++ {
		hash ^= uint32(key[index])
		hash *= prime32
	}
	return int(hash & (prefixIndexShardCount - 1))
}

// prefixIndexShardKey 保留固定 tag 的同槽布局；普通索引按摘要与分片号生成独立 tag。
func prefixIndexShardKey(indexKey string, shard int) string {
	if hasRedisClusterHashTag(indexKey) {
		return prefixIndexChildKey(indexKey, fmt.Sprintf("s:%02x", shard))
	}
	sum := sha256.Sum256([]byte(indexKey))
	digest := hex.EncodeToString(sum[:8])
	return fmt.Sprintf("tcm:pidx:{%s:%02x}:%s", digest, shard, digest)
}

// prefixIndexChildKey 保留完整 indexKey，避免尾冒号归一化造成串索引；v2 后缀隔离旧尾冒号布局。
// 切换协议前须停旧写者并清理原 namespace 或切新 namespace，不在线读取或迁移旧子 key。
func prefixIndexChildKey(indexKey string, suffix string) string {
	return indexKey + ":pidx:v2:" + suffix
}

// normalizeScanCount 限制 SCAN 的工作量提示；COUNT 不是 Redis 实际返回条数的硬上限。
func normalizeScanCount(count int64) int64 {
	if count <= 0 {
		return defaultScanCount
	}
	return min(count, maxScanCount)
}

// boolInt 把布尔值转换为 Lua 参数使用的整数。
func boolInt(value bool) int {
	if value {
		return 1
	}
	return 0
}

// scaleDuration 安全放大时长并在溢出时饱和到最大值。
func scaleDuration(value time.Duration, multiplier int64) time.Duration {
	if value <= 0 || multiplier <= 0 {
		return 0
	}
	const maxDuration = time.Duration(1<<63 - 1)
	if value > maxDuration/time.Duration(multiplier) {
		return maxDuration
	}
	return value * time.Duration(multiplier)
}
