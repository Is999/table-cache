package tablecache

import (
	"context"
	"crypto/rand"
	_ "embed"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	randv2 "math/rand/v2"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Is999/go-utils/errors"
	"github.com/redis/go-redis/v9"
)

// Lua 为构建期固定资产；执行前只去掉文件头注释，避免文件头说明改变脚本 SHA。
//
//go:embed redis_scripts/release_lock.lua
var releaseLockLuaAsset string

var releaseLockLua = stripLeadingLuaComments(releaseLockLuaAsset)

//go:embed redis_scripts/refresh_lock.lua
var refreshLockLuaAsset string

var refreshLockLua = stripLeadingLuaComments(refreshLockLuaAsset)

//go:embed redis_scripts/replace_collection.lua
var replaceCollectionAsset string

var replaceCollectionScript = stripLeadingLuaComments(replaceCollectionAsset)

//go:embed redis_scripts/mutate_collection.lua
var mutateCollectionAsset string

var mutateCollectionScript = stripLeadingLuaComments(mutateCollectionAsset)

//go:embed redis_scripts/prefix_index_add.lua
var prefixIndexAddAsset string

var prefixIndexAddScript = stripLeadingLuaComments(prefixIndexAddAsset)

//go:embed redis_scripts/prefix_index_activate.lua
var prefixIndexActivateAsset string

var prefixIndexActivateLua = stripLeadingLuaComments(prefixIndexActivateAsset)

//go:embed redis_scripts/prefix_index_commit.lua
var prefixIndexCommitAsset string

var prefixIndexCommitLua = stripLeadingLuaComments(prefixIndexCommitAsset)

//go:embed redis_scripts/prefix_index_prepare.lua
var prefixIndexPrepareAsset string

var prefixIndexPrepareLua = stripLeadingLuaComments(prefixIndexPrepareAsset)

//go:embed redis_scripts/fields_empty_registry.lua
var fieldsEmptyRegistryAsset string

var fieldsEmptyRegistryLua = stripLeadingLuaComments(fieldsEmptyRegistryAsset)

//go:embed redis_scripts/replace_fields_with_empty.lua
var replaceFieldsWithEmptyAsset string

var replaceFieldsWithEmptyLua = stripLeadingLuaComments(replaceFieldsWithEmptyAsset)

//go:embed redis_scripts/delete_hash_fields.lua
var deleteHashFieldsAsset string

var deleteHashFieldsLua = stripLeadingLuaComments(deleteHashFieldsAsset)

//go:embed redis_scripts/acquire_refresh_lock.lua
var acquireRefreshLockAsset string

var acquireRefreshLockLua = stripLeadingLuaComments(acquireRefreshLockAsset)

//go:embed redis_scripts/replace_with_marker.lua
var replaceWithMarkerAsset string

var replaceWithMarkerLua = stripLeadingLuaComments(replaceWithMarkerAsset)

//go:embed redis_scripts/guarded_mutation.lua
var guardedMutationAsset string

var guardedMutationLua = stripLeadingLuaComments(guardedMutationAsset)

//go:embed redis_scripts/read_collection_limited.lua
var readCollectionLimitedAsset string

var readCollectionLimitedLua = stripLeadingLuaComments(readCollectionLimitedAsset)

// releaseLockScript 仅在锁 owner 一致时释放重建锁。
var releaseLockScript = redis.NewScript(releaseLockLua)

// refreshLockScript 仅在锁 owner 一致时续期重建锁。
var refreshLockScript = redis.NewScript(refreshLockLua)

// replaceWithMarkerScript 先写元信息 marker，再删除同槽旧缓存。
var replaceWithMarkerScript = redis.NewScript(replaceWithMarkerLua)

// acquireRefreshLockScript 原子获取刷新锁，竞争失败时返回当前owner。
var acquireRefreshLockScript = redis.NewScript(acquireRefreshLockLua)

// readCollectionLimitedScript 原子检查集合规模并读取完整值。
var readCollectionLimitedScript = redis.NewScript(readCollectionLimitedLua)

// collectionReplaceSeq 为随机源异常时的集合临时 key 提供进程内去重序列。
var collectionReplaceSeq atomic.Uint64

const (
	// defaultUnlinkChunkSize 表示一次 Pipeline 中聚合的 UNLINK 命令数量，避免超大 pipeline 带来内存尖刺。
	defaultUnlinkChunkSize = 512
	// defaultWriteBatchChunkSize 表示一次写入 Pipeline 中最多聚合的 Entry 数量，避免全量刷新生成超大请求。
	defaultWriteBatchChunkSize = 256
	// defaultCollectionPageCount 在关闭全量读取限制时，仍约束分页及固定字段读取的规模。
	defaultCollectionPageCount = int64(1000)
	// defaultMaxCollectionCount 表示集合全量读写默认成员上限，0 仍可由调用方显式关闭。
	defaultMaxCollectionCount = 5000
	// maxUnlinkChunkSize 表示单个 UNLINK Pipeline 允许的命令数硬上限。
	maxUnlinkChunkSize = 10_000
	// maxPipelineRetries 限制首次执行之外的重试次数。
	maxPipelineRetries = 10
	// maxDefaultJitterRatio 表示默认 TTL 抖动最多等于基础 TTL。
	maxDefaultJitterRatio = 1.0
)

const (
	// collectionReadStateHit 表示受限集合读取成功。
	collectionReadStateHit = "tablecache_collection_hit"
	// collectionReadStateMiss 表示集合 key 不存在。
	collectionReadStateMiss = "tablecache_collection_miss"
	// collectionReadStateTooLarge 表示集合成员数超过读取上限。
	collectionReadStateTooLarge = "tablecache_collection_too_large"
)

// RedisStoreOption 在构造期设置配置；配置错误由 Store 校验返回。
type RedisStoreOption func(*RedisStore)

// RedisStore 复用调用方的 Redis 客户端；客户端和自定义编码器须支持并发调用。
type RedisStore struct {
	client                  redis.UniversalClient // 由调用方关闭；支持单节点、哨兵主节点和 Cluster master，拒绝 Ring
	encoder                 Encoder               // 默认 JSON 编码；成员中的原生标量直接交给 go-redis
	pipelineRetries         int                   // UNLINK 和全覆盖批次的额外重试次数，不区分错误类型
	unlinkChunkSize         int                   // 单次无锁删除的命令上限，也是带锁删除的 key 批次上限
	maxCollectionReadCount  int64                 // 全量读取成员上限；0 关闭全量限制，分页仍受限
	maxCollectionWriteCount int                   // 单 Entry 输入成员上限，按去重前数量计数；0 关闭限制
	defaultJitterRatio      float64               // 未指定 Jitter 时按 TTL 增加的随机比例；不缩短有效期
	topologyState           atomic.Int32          // 仅缓存已确认的拓扑；连接或鉴权失败不写入缓存
	configErr               error                 // 保留首个 Option 错误，构造后校验和运行入口均会返回
}

// PipelineExecError 保留 Pipeline 失败原因及已知失败 key；其它命令可能已经生效。
type PipelineExecError struct {
	Operation  string   // 操作名称，用于区分写入、索引登记和删除失败
	FailedKeys []string // 已排序去重的失败 key；UNLINK 还包含 Exec 失败后状态未知的项，列表可能为空
	Cause      error    // 保留错误链，支持 errors.Is 和 errors.As
}

// Error 返回稳定的 Pipeline 失败摘要，避免日志输出过长 key 列表。
func (e *PipelineExecError) Error() string {
	if e == nil {
		return ""
	}
	cause := ""
	if e.Cause != nil {
		cause = fmt.Sprintf(" cause=%v", e.Cause)
	}
	if len(e.FailedKeys) == 0 {
		return fmt.Sprintf("tablecache pipeline exec failed op=%s%s", e.Operation, cause)
	}
	return fmt.Sprintf("tablecache pipeline exec failed op=%s failed_keys=%d%s", e.Operation, len(e.FailedKeys), cause)
}

// Unwrap 返回底层错误，便于 errors.Is 和 errors.As 继续匹配。
func (e *PipelineExecError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// pipelineCmd 记录 Pipeline 命令及其失败时上报的 key。
type pipelineCmd struct {
	key string      // 该命令归属的 key，集合脚本使用目标 key 而非临时 key
	cmd redis.Cmder // Exec 后读取单命令错误，防止遗漏部分失败
}

// preparedEntry 保存预检后的编码值和一次采样的 TTL，分批及重试时复用。
// 容器由 Store 复制；原生 []byte 成员仍引用调用方缓冲区，提交完成前不能修改。
type preparedEntry struct {
	key         string         // 已去除两端空白并完成 hash tag 校验
	typ         CacheType      // 决定编码形状和集合 Lua 分支
	ttl         time.Duration  // 已含抖动；0 表示持久化，重试仍使用此时长
	overwrite   bool           // false 仅支持 Hash、Set、ZSet 增量写入
	stringValue string         // String 使用；nil 输入编码为空字符串
	mapValues   map[string]any // Hash 使用；不修改调用方 map
	values      []any          // 保留 List 顺序及输入重复项，Set 去重交给 Redis
	zValues     []redis.Z      // 已检查有限分数；重复成员交给 Redis 覆盖
}

// redisClusterOptionsProvider 让 Cluster 装饰器暴露底层路由配置，构造校验据此拒绝副本读。
type redisClusterOptionsProvider interface {
	Options() *redis.ClusterOptions
}

// redisClientOptionsProvider 让单节点和哨兵装饰器暴露可审计的底层配置。
type redisClientOptionsProvider interface {
	Options() *redis.Options
}

// uniqueSortedKeys 原地排序去重；调用方须拥有切片，返回值复用其底层数组。
func uniqueSortedKeys(keys []string) []string {
	if len(keys) == 0 {
		return nil
	}
	slices.Sort(keys)
	return slices.Compact(keys)
}

// cleanRedisKeys 复制并裁剪 key 两端空白，忽略空项；不去重、不修改输入切片。
func cleanRedisKeys(keys []string) []string {
	cleanKeys := make([]string, 0, len(keys))
	for _, key := range keys {
		key = strings.TrimSpace(key)
		if key != "" {
			cleanKeys = append(cleanKeys, key)
		}
	}
	return cleanKeys
}

// NewRedisStore 仅保存客户端和配置，不连接 Redis；客户端生命周期由调用方管理。
func NewRedisStore(client redis.UniversalClient, opts ...RedisStoreOption) *RedisStore {
	store := &RedisStore{
		client:                  client,
		encoder:                 defaultEncoder,
		pipelineRetries:         1,
		unlinkChunkSize:         defaultUnlinkChunkSize,
		defaultJitterRatio:      0.1,
		maxCollectionReadCount:  defaultMaxCollectionCount,
		maxCollectionWriteCount: defaultMaxCollectionCount,
	}
	for _, opt := range opts {
		if isNilInterface(opt) {
			store.setConfigError(errors.Errorf("RedisStore Option不能为空"))
			continue
		}
		opt(store)
	}
	return store
}

// validate 拒绝无法审计的客户端配置，不探测连接；Cluster 禁止副本读以免读到旧锁和旧值。
func (s *RedisStore) validate() error {
	if s == nil || isNilInterface(s.client) {
		return errors.Errorf("Redis客户端未初始化")
	}
	if s.isRingTopology() {
		return errors.Wrapf(ErrRedisTopologyUnsupported, "Redis Ring故障重映射可能复活旧值，table-cache拒绝使用")
	}
	if s.knownDistributedClient() {
		provider, ok := s.client.(redisClusterOptionsProvider)
		if !ok {
			return errors.Wrapf(ErrRedisTopologyUnsupported, "Redis Cluster装饰器必须暴露Options路由配置")
		}
		options := provider.Options()
		if options == nil {
			return errors.Wrapf(ErrRedisTopologyUnsupported, "Redis Cluster路由配置不能为空")
		}
		if options.ReadOnly || options.RouteByLatency || options.RouteRandomly {
			return errors.Errorf("Redis Cluster必须关闭副本读路由，确保锁、marker与业务值读取主节点")
		}
	} else {
		provider, ok := s.client.(redisClientOptionsProvider)
		if !ok {
			return errors.Wrapf(ErrRedisTopologyUnsupported, "Redis客户端装饰器必须暴露可识别的Options拓扑配置")
		}
		if provider.Options() == nil {
			return errors.Wrapf(ErrRedisTopologyUnsupported, "Redis单节点路由配置不能为空")
		}
	}
	if s.configErr != nil {
		return errors.Tag(s.configErr)
	}
	return nil
}

// ValidateTablecacheStore 供 Manager 构造期校验配置，不执行 Redis I/O。
func (s *RedisStore) ValidateTablecacheStore() error {
	return s.validate()
}

// setConfigError 保留第一个构造期配置错误，供启动校验统一返回。
func (s *RedisStore) setConfigError(err error) {
	if s != nil && s.configErr == nil && err != nil {
		s.configErr = err
	}
}

// WithUnlinkChunkSize 设置删除批次上限，默认 512，允许 1～10000 个 key。
func WithUnlinkChunkSize(size int) RedisStoreOption {
	return func(store *RedisStore) {
		if size > 0 && size <= maxUnlinkChunkSize {
			store.unlinkChunkSize = size
			return
		}
		store.setConfigError(errors.Errorf("UNLINK批次大小必须在1到%d之间", maxUnlinkChunkSize))
	}
}

// WithRedisEncoder 替换默认 JSON 编码器；编码器可能并发调用，原生标量成员会绕过它。
func WithRedisEncoder(encoder Encoder) RedisStoreOption {
	return func(store *RedisStore) {
		if encoder != nil {
			store.encoder = encoder
			return
		}
		store.setConfigError(errors.Errorf("Redis编码器不能为空"))
	}
}

// WithPipelineRetries 设置额外重试次数，默认 1，允许 0～10；增量写不会自动重放。
func WithPipelineRetries(retries int) RedisStoreOption {
	return func(store *RedisStore) {
		if retries >= 0 && retries <= maxPipelineRetries {
			store.pipelineRetries = retries
			return
		}
		store.setConfigError(errors.Errorf("Pipeline重试次数必须在0到%d之间", maxPipelineRetries))
	}
}

// WithMaxCollectionReadCount 设置集合读取上限，默认 5000；0 关闭全量限制，分页仍限 1000。
func WithMaxCollectionReadCount(limit int64) RedisStoreOption {
	return func(store *RedisStore) {
		if limit >= 0 {
			store.maxCollectionReadCount = limit
			return
		}
		store.setConfigError(errors.Errorf("集合读取上限不能为负数"))
	}
}

// WithMaxCollectionWriteCount 限制单 Entry 去重前的集合输入数量，默认 5000，0 关闭限制。
func WithMaxCollectionWriteCount(limit int) RedisStoreOption {
	return func(store *RedisStore) {
		if limit >= 0 {
			store.maxCollectionWriteCount = limit
			return
		}
		store.setConfigError(errors.Errorf("集合写入上限不能为负数"))
	}
}

// WithDefaultJitterRatio 设置 TTL 的默认附加抖动比例，范围 0～1；默认 0.1，0 关闭。
func WithDefaultJitterRatio(ratio float64) RedisStoreOption {
	return func(store *RedisStore) {
		if ratio >= 0 && ratio <= maxDefaultJitterRatio && !math.IsNaN(ratio) && !math.IsInf(ratio, 0) {
			store.defaultJitterRatio = ratio
			return
		}
		store.setConfigError(errors.Errorf("默认TTL抖动比例必须是0到%.0f之间的有限数", maxDefaultJitterRatio))
	}
}

// ApplyMutation 按索引登记、业务写入、旧值删除的顺序提交；失败不回滚已完成步骤。
func (s *RedisStore) ApplyMutation(ctx context.Context, mutation StoreMutation) error {
	if err := s.validate(); err != nil {
		return errors.Tag(err)
	}
	deleteKeys := cleanRedisKeys(mutation.DeleteKeys)
	prepared, err := s.prepareWriteEntries(mutation.WriteEntries)
	if err != nil {
		return errors.Tag(err)
	}
	if err := validateMutation(deleteKeys, prepared); err != nil {
		return errors.Tag(err)
	}
	guards, err := cleanLockGuards(mutation.Guards)
	if err != nil {
		return errors.Tag(err)
	}
	if len(guards) > 0 && len(prepared) > 1 {
		return errors.Wrapf(ErrInvalidConfig, "带锁缓存变更最多写入一条Entry")
	}
	// 全量预检索引成员和 guard，避免后项非法时前项已经登记。
	for _, indexMutation := range mutation.AddIndex {
		if err := validatePrefixIndexMutation(indexMutation.IndexKey, indexMutation.TTL, guards, indexMutation.Keys); err != nil {
			return errors.Tag(err)
		}
	}
	// 先登记形成安全超集，后续业务写删失败也不会让索引漏掉已写 key。
	for _, indexMutation := range mutation.AddIndex {
		if err := s.addPrefixIndexKeysGuarded(ctx, indexMutation.IndexKey, indexMutation.TTL, guards, indexMutation.Keys...); err != nil {
			return errors.Tag(err)
		}
	}
	if len(guards) > 0 && len(prepared) == 0 && len(deleteKeys) == 0 {
		return nil
	}
	if len(guards) > 0 {
		// 带锁业务写删共用 Lua 边界，owner 验证与副作用之间不能插入换锁。
		var entry *preparedEntry
		if len(prepared) == 1 {
			entry = &prepared[0]
		}
		_, err := s.runGuardedMutation(ctx, s.client, guards, entry, deleteKeys)
		return errors.Tag(err)
	}
	if err := s.writePreparedEntries(ctx, prepared); err != nil {
		return errors.Tag(err)
	}
	if _, err := s.unlinkKeys(ctx, s.client, deleteKeys); err != nil {
		return errors.Tag(err)
	}
	return nil
}

// validateMutation 拒绝同 key 同时写入和删除，防止新值随旧数据清理。
func validateMutation(deleteKeys []string, entries []preparedEntry) error {
	writeKeys := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		writeKeys[entry.key] = struct{}{}
	}
	for _, key := range deleteKeys {
		if _, exists := writeKeys[key]; exists {
			return errors.Wrapf(ErrInvalidConfig, "故障安全变更不能同时删除和写入key[%s]", key)
		}
	}
	return nil
}

// ReplaceWithMarker 在同一 Lua 中验证全部 owner、写 marker 并删除旧缓存；失锁不提交。
func (s *RedisStore) ReplaceWithMarker(ctx context.Context, guards []LockGuard, marker Entry, deleteKeys ...string) error {
	if err := s.validate(); err != nil {
		return errors.Tag(err)
	}
	if marker.Type != TypeString {
		return errors.Errorf("缓存marker必须是String类型")
	}
	prepared, err := s.prepareWriteEntry(marker)
	if err != nil {
		return errors.Tag(err)
	}
	deleteKeys = uniqueSortedKeys(cleanRedisKeys(deleteKeys))
	guards, err = cleanLockGuards(guards)
	if err != nil {
		return errors.Tag(err)
	}
	if len(guards) == 0 {
		return errors.Errorf("缓存marker提交缺少锁guard")
	}
	keys := make([]string, 0, len(guards)+len(deleteKeys)+1)
	args := make([]any, 0, len(guards)+3)
	args = append(args, len(guards))
	for _, guard := range guards {
		keys = append(keys, guard.Key)
		args = append(args, guard.Owner)
	}
	keys = append(keys, prepared.key)
	keys = append(keys, deleteKeys...)
	if err := rejectGuardKeyOverlap(guards, keys[len(guards):]...); err != nil {
		return errors.Tag(err)
	}
	if s.knownDistributedClient() {
		if err := validateSameRedisSlot(keys); err != nil {
			return errors.Tag(err)
		}
	}
	for _, key := range deleteKeys {
		if key == prepared.key {
			return errors.Errorf("缓存marker不能同时被删除")
		}
	}
	args = append(args, prepared.stringValue, ttlMilliseconds(prepared.ttl))
	if _, err := replaceWithMarkerScript.Run(ctx, s.client, keys, args...).Int64(); err != nil {
		return errors.Tag(normalizeLockGuardError(err))
	}
	return nil
}

// validateSameRedisSlot 按物理 key 的原始 hash tag 文本比较，不放行不同 tag 的槽号碰撞。
func validateSameRedisSlot(keys []string) error {
	if len(keys) < 2 {
		return nil
	}
	// 公开参数已在入口清理；SCAN 返回的空白或空 key 也是真实哈希输入，不能再次裁剪或跳过。
	slotTag := redisClusterHashTag(keys[0])
	for _, key := range keys[1:] {
		if redisClusterHashTag(key) != slotTag {
			return errors.Errorf("原子缓存变更包含跨slot key")
		}
	}
	return nil
}

// unlinkKeys 用单 key UNLINK 支持跨槽删除，只重试失败或状态未知的命令。
// 返回已确认的删除数；响应丢失后已删除的 key 无法从重试结果补计。
func (s *RedisStore) unlinkKeys(ctx context.Context, client redis.UniversalClient, keys []string) (int64, error) {
	if client == nil {
		return 0, errors.Errorf("Redis客户端未初始化")
	}
	// 限制单批命令数；重试只保留未确认的 key，已确认删除数不重复累计。
	chunkSize := s.unlinkChunkSize
	if chunkSize <= 0 {
		chunkSize = defaultUnlinkChunkSize
	}
	var deleted int64
	for start := 0; start < len(keys); start += chunkSize {
		end := min(start+chunkSize, len(keys))
		pending := slices.Clone(keys[start:end])
		var lastErr error
		retries := min(max(s.pipelineRetries, 0), maxPipelineRetries)
		for attempt := 0; len(pending) > 0; attempt++ {
			if attempt > 0 {
				if err := waitWithContext(ctx, pipelineRetryDelay(attempt)); err != nil {
					return deleted, errors.Tag(err)
				}
			}
			pipe := client.Pipeline()
			cmds := make([]*redis.IntCmd, 0, len(pending))
			for _, key := range pending {
				cmds = append(cmds, pipe.Unlink(ctx, key))
			}
			_, execErr := pipe.Exec(ctx)
			if execErr != nil {
				lastErr = execErr
			}
			next := make([]string, 0, len(pending))
			for index, cmd := range cmds {
				count, cmdErr := cmd.Result()
				if cmdErr != nil || (execErr != nil && count == 0) {
					lastErr = cmdErr
					if lastErr == nil {
						lastErr = execErr
					}
					next = append(next, pending[index])
					continue
				}
				deleted += count
			}
			pending = next
			if attempt >= retries {
				break
			}
		}
		if len(pending) > 0 {
			if lastErr == nil {
				lastErr = errors.Errorf("UNLINK命令执行状态未知")
			}
			return deleted, errors.Tag(&PipelineExecError{
				Operation:  "unlink_keys",
				FailedKeys: uniqueSortedKeys(pending),
				Cause:      lastErr,
			})
		}
	}
	return deleted, nil
}

// Exists 忽略 key 两端空白，空 key 按不存在返回。
func (s *RedisStore) Exists(ctx context.Context, key string) (bool, error) {
	if err := s.validate(); err != nil {
		return false, errors.Tag(err)
	}
	key = strings.TrimSpace(key)
	if key == "" {
		return false, nil
	}
	count, err := s.client.Exists(ctx, key).Result()
	return count > 0, errors.Tag(err)
}

// ExistsMulti 按清理后的 key 返回存在性；忽略空项，任一批失败都不返回部分结果。
func (s *RedisStore) ExistsMulti(ctx context.Context, keys ...string) (map[string]bool, error) {
	if err := s.validate(); err != nil {
		return nil, errors.Tag(err)
	}
	cleanKeys := uniqueSortedKeys(cleanRedisKeys(keys))
	if len(cleanKeys) == 0 {
		return map[string]bool{}, nil
	}
	result := make(map[string]bool, len(cleanKeys))
	// 每批固定上限，既合并高频等待轮询，也避免外部调用一次构造无界 Pipeline。
	for start := 0; start < len(cleanKeys); start += defaultWriteBatchChunkSize {
		end := min(start+defaultWriteBatchChunkSize, len(cleanKeys))
		pipe := s.client.Pipeline()
		cmds := make([]*redis.IntCmd, 0, end-start)
		for _, key := range cleanKeys[start:end] {
			cmds = append(cmds, pipe.Exists(ctx, key))
		}
		if _, err := pipe.Exec(ctx); err != nil {
			return nil, errors.Tag(err)
		}
		for index, cmd := range cmds {
			count, err := cmd.Result()
			if err != nil {
				return nil, errors.Tag(err)
			}
			result[cleanKeys[start+index]] = count > 0
		}
	}
	return result, nil
}

// Read 返回 Redis 字符串、字段或成员，不反序列化业务值；空集合与缺失 key 均视为未命中。
func (s *RedisStore) Read(ctx context.Context, key string, typ CacheType) (any, error) {
	if err := s.validate(); err != nil {
		return nil, errors.Tag(err)
	}
	key = strings.TrimSpace(key)
	if key == "" {
		return nil, errors.Tag(ErrCacheMiss)
	}
	switch typ {
	case TypeString:
		return s.readString(ctx, key)
	case TypeHash:
		return s.readHash(ctx, key)
	case TypeList:
		return s.readList(ctx, key)
	case TypeSet:
		return s.readSet(ctx, key)
	case TypeZSet:
		return s.readZSet(ctx, key)
	default:
		return nil, errors.Errorf("不支持的Redis缓存类型: %s", typ)
	}
}

// readRefreshSnapshot 将完成代际与业务值配对，供等待者判断本轮刷新结果。
func (s *RedisStore) readRefreshSnapshot(ctx context.Context, key string, typ CacheType, fields []string, resultKey string) (refreshSnapshot, bool, error) {
	if err := s.validate(); err != nil {
		return refreshSnapshot{}, true, errors.Tag(err)
	}
	key = strings.TrimSpace(key)
	resultKey = strings.TrimSpace(resultKey)
	fields = uniqueSortedKeys(cleanRedisKeys(fields))
	if key == "" || resultKey == "" {
		return refreshSnapshot{}, true, errors.Errorf("读穿快照业务key和结果key不能为空")
	}
	if len(fields) > 0 && typ != TypeHash {
		return refreshSnapshot{}, true, errors.Errorf("只有Hash读穿快照支持fields")
	}
	if len(fields) > 0 {
		if err := s.validateReadPageOptions(ReadPageOptions{Fields: fields}); err != nil {
			return refreshSnapshot{}, true, errors.Tag(err)
		}
	}
	if s.knownDistributedClient() {
		if err := validateSameRedisSlot([]string{resultKey, key}); err != nil {
			return refreshSnapshot{}, true, errors.Tag(err)
		}
	}
	switch {
	case typ == TypeString:
		pipe := s.client.Pipeline()
		// 先读代际再读值，避免把刷新前的旧值配给后来发布的新代际。
		resultCmd := pipe.Get(ctx, resultKey)
		valueCmd := pipe.Get(ctx, key)
		_, execErr := pipe.Exec(ctx)
		result, resultErr := resultCmd.Result()
		if resultErr != nil && resultErr != redis.Nil {
			return refreshSnapshot{}, true, errors.Tag(resultErr)
		}
		value, valueErr := valueCmd.Result()
		if valueErr != nil && valueErr != redis.Nil {
			return refreshSnapshot{}, true, errors.Tag(valueErr)
		}
		if execErr != nil && execErr != redis.Nil {
			return refreshSnapshot{}, true, errors.Tag(execErr)
		}
		return refreshSnapshot{
			Value:       value,
			ValueReady:  valueErr == nil,
			Result:      result,
			ResultReady: resultErr == nil,
		}, true, nil
	case typ == TypeHash && len(fields) > 0:
		pipe := s.client.Pipeline()
		// 固定字段同样先读代际，避免把旧字段值配给新代际。
		resultCmd := pipe.Get(ctx, resultKey)
		valueCmd := pipe.HMGet(ctx, key, fields...)
		_, execErr := pipe.Exec(ctx)
		result, resultErr := resultCmd.Result()
		if resultErr != nil && resultErr != redis.Nil {
			return refreshSnapshot{}, true, errors.Tag(resultErr)
		}
		values, valueErr := valueCmd.Result()
		if valueErr != nil {
			return refreshSnapshot{}, true, errors.Tag(valueErr)
		}
		if execErr != nil && execErr != redis.Nil {
			return refreshSnapshot{}, true, errors.Tag(execErr)
		}
		value := make(map[string]string, len(fields))
		for index, item := range values {
			if item != nil {
				value[fields[index]] = redisValueToString(item)
			}
		}
		return refreshSnapshot{
			Value:       value,
			ValueReady:  len(value) == len(fields), // HMGET 缺项不能作为本轮完整结果
			Result:      result,
			ResultReady: resultErr == nil,
		}, true, nil
	case isCollectionType(typ):
		if s.maxCollectionReadCount <= 0 {
			// 无界全读不进入受限 Lua，由调用方沿普通 Read 路径执行。
			return refreshSnapshot{}, false, nil
		}
		values, valueReady, result, resultReady, err := s.readCollectionLimitedSnapshot(ctx, key, typ, resultKey)
		if err != nil {
			return refreshSnapshot{}, true, errors.Tag(err)
		}
		if !valueReady {
			return refreshSnapshot{Result: result, ResultReady: resultReady}, true, nil
		}
		value, err := decodeCollectionValues(key, typ, values)
		if err != nil {
			return refreshSnapshot{}, true, errors.Tag(err)
		}
		return refreshSnapshot{Value: value, ValueReady: true, Result: result, ResultReady: resultReady}, true, nil
	default:
		return refreshSnapshot{}, true, errors.Errorf("不支持的Redis缓存类型: %s", typ)
	}
}

// ReadPage 按类型使用游标或闭区间读取；Hash Fields 优先，String 忽略分页选项。
func (s *RedisStore) ReadPage(ctx context.Context, key string, typ CacheType, options ReadPageOptions) (ReadPageResult, error) {
	if err := s.validate(); err != nil {
		return ReadPageResult{}, errors.Tag(err)
	}
	key = strings.TrimSpace(key)
	if key == "" {
		return ReadPageResult{}, errors.Tag(ErrCacheMiss)
	}
	if isCollectionType(typ) {
		options.Fields = uniqueSortedKeys(cleanRedisKeys(options.Fields))
		if err := s.validateReadPageOptions(options); err != nil {
			return ReadPageResult{}, errors.Tag(err)
		}
	}
	switch typ {
	case TypeString:
		value, err := s.readString(ctx, key)
		if err != nil {
			return ReadPageResult{}, errors.Tag(err)
		}
		return ReadPageResult{Value: value}, nil
	case TypeHash:
		return s.readHashPage(ctx, key, options)
	case TypeList:
		return s.readListPage(ctx, key, options)
	case TypeSet:
		return s.readSetPage(ctx, key, options)
	case TypeZSet:
		return s.readZSetPage(ctx, key, options)
	default:
		return ReadPageResult{}, errors.Errorf("不支持的Redis缓存类型: %s", typ)
	}
}

// AcquireRefreshLock 原子获取刷新锁，失败时在同一脚本内返回当前owner。
func (s *RedisStore) AcquireRefreshLock(ctx context.Context, key string, value string, ttl time.Duration) (bool, string, error) {
	if err := s.validate(); err != nil {
		return false, "", errors.Tag(err)
	}
	key = strings.TrimSpace(key)
	value = strings.TrimSpace(value)
	if key == "" || value == "" || ttl <= 0 {
		return false, "", errors.Errorf("Redis刷新锁key、owner和TTL必须有效")
	}
	result, err := acquireRefreshLockScript.Run(ctx, s.client, []string{key}, value, ttlMilliseconds(ttl)).Slice()
	if err != nil {
		return false, "", errors.Tag(err)
	}
	if len(result) != 2 {
		return false, "", errors.Errorf("Redis刷新锁脚本返回值无效")
	}
	locked := fmt.Sprint(result[0]) == "1"
	return locked, fmt.Sprint(result[1]), nil
}

// RefreshLock 仅当锁值与持有者标识一致时续期锁。
func (s *RedisStore) RefreshLock(ctx context.Context, key string, value string, ttl time.Duration) (bool, error) {
	if err := s.validate(); err != nil {
		return false, errors.Tag(err)
	}
	key = strings.TrimSpace(key)
	value = strings.TrimSpace(value)
	if key == "" || value == "" || ttl <= 0 {
		return false, nil
	}
	result, err := refreshLockScript.Run(ctx, s.client, []string{key}, value, ttlMilliseconds(ttl)).Int64()
	if err != nil {
		return false, errors.Tag(err)
	}
	return result > 0, nil
}

// ReleaseLock 仅当锁值与持有者标识一致时释放锁，避免误删其它实例刚抢到的锁。
func (s *RedisStore) ReleaseLock(ctx context.Context, key string, value string) (bool, error) {
	if err := s.validate(); err != nil {
		return false, errors.Tag(err)
	}
	key = strings.TrimSpace(key)
	value = strings.TrimSpace(value)
	if key == "" || value == "" {
		return false, nil
	}
	result, err := releaseLockScript.Run(ctx, s.client, []string{key}, value).Int64()
	if err != nil {
		return false, errors.Tag(err)
	}
	return result > 0, nil
}

// writePreparedEntries 每批最多提交 256 条；任一批失败均不回滚已成功的命令。
func (s *RedisStore) writePreparedEntries(ctx context.Context, entries []preparedEntry) error {
	if len(entries) == 0 {
		return nil
	}
	// 只有整次调用全为覆盖写才重放失败批次；重试复用编码值和 TTL 时长，但会重置到期时间。
	retryable := preparedEntriesRetryable(entries)
	const chunkSize = defaultWriteBatchChunkSize
	for start := 0; start < len(entries); start += chunkSize {
		end := min(start+chunkSize, len(entries))
		var finalCmds []pipelineCmd
		retries := 0
		if retryable {
			retries = s.pipelineRetries
		}
		err := execPipelineWithRetry(ctx, retries, func() error {
			pipe := s.client.Pipeline()
			cmds := make([]pipelineCmd, 0, end-start)
			for _, entry := range entries[start:end] {
				s.enqueuePreparedWrite(ctx, pipe, entry, &cmds)
			}
			finalCmds = cmds
			return execAndCheckPipeline(ctx, pipe, cmds)
		})
		if err != nil {
			return errors.Tag(&PipelineExecError{
				Operation:  "write_batch",
				FailedKeys: failedPipelineKeys(finalCmds),
				Cause:      err,
			})
		}
	}
	return nil
}

// preparedEntriesRetryable 对含增量写的整次调用禁用重放；状态未知时由调用方决定是否重新提交。
func preparedEntriesRetryable(entries []preparedEntry) bool {
	for _, entry := range entries {
		if !entry.overwrite {
			return false
		}
	}
	return true
}

// prepareWriteEntries 在业务写删前完成所有 Entry 的编码和预检，避免后项无效时先写入前项。
func (s *RedisStore) prepareWriteEntries(entries []Entry) ([]preparedEntry, error) {
	prepared := make([]preparedEntry, 0, len(entries))
	for _, entry := range entries {
		item, err := s.prepareWriteEntry(entry)
		if err != nil {
			return nil, errors.Tag(err)
		}
		prepared = append(prepared, item)
	}
	return prepared, nil
}

// prepareWriteEntry 生成自有写入计划，失败时不提交 Redis 命令。
func (s *RedisStore) prepareWriteEntry(entry Entry) (preparedEntry, error) {
	entry.Key = strings.TrimSpace(entry.Key)
	if entry.Key == "" {
		return preparedEntry{}, errors.Errorf("Redis缓存key不能为空")
	}
	if err := validateRedisClusterHashTagKey(entry.Key); err != nil {
		return preparedEntry{}, errors.Tag(err)
	}
	if err := validateEntryTTL(entry, s.defaultJitterRatio); err != nil {
		return preparedEntry{}, errors.Tag(err)
	}
	// TTL 抖动只采样一次，分批和重试复用同一时长。
	prepared := preparedEntry{
		key:       entry.Key,
		typ:       entry.Type,
		ttl:       jitterDurationWithDefault(entry.TTL, entry.Jitter, s.defaultJitterRatio),
		overwrite: entryShouldOverwrite(entry),
	}
	if (prepared.typ == TypeString || prepared.typ == TypeList) && !prepared.overwrite {
		return preparedEntry{}, errors.Wrapf(ErrInvalidConfig, "缓存key[%s]的类型[%s]不支持增量写入", entry.Key, entry.Type)
	}
	// 编码与复制前先检查输入数量，超限请求不能产生完整结果分配。
	if count, ok := rawCollectionInputCount(entry.Type, entry.Value); ok {
		if err := s.ensureCollectionWriteCount(entry.Key, entry.Type, count); err != nil {
			return preparedEntry{}, errors.Tag(err)
		}
	}
	// 各集合只负责填充对应容器；任一成员编码失败都丢弃整个预检结果。
	var err error
	switch entry.Type {
	case TypeString:
		value, err := s.encodeString(entry.Value)
		prepared.stringValue = value
		return prepared, errors.Tag(err)
	case TypeHash:
		prepared.mapValues, err = s.normalizeMap(entry.Value)
	case TypeList, TypeSet:
		prepared.values, err = s.normalizeSlice(entry.Value)
	case TypeZSet:
		prepared.zValues, err = s.normalizeZSet(entry.Value)
	default:
		return preparedEntry{}, errors.Errorf("不支持的Redis缓存类型: %s", entry.Type)
	}
	if err != nil {
		return preparedEntry{}, errors.Tag(err)
	}
	return prepared, nil
}

// rawCollectionInputCount 在复制和编码前取容器长度；false 表示交由规范化步骤报告类型错误。
func rawCollectionInputCount(typ CacheType, value any) (int, bool) {
	if value == nil {
		return 0, true
	}
	switch typ {
	case TypeHash:
		input := reflect.ValueOf(value)
		if input.Kind() == reflect.Map {
			return input.Len(), true
		}
	case TypeList, TypeSet:
		input := reflect.ValueOf(value)
		if input.Kind() == reflect.Slice || input.Kind() == reflect.Array {
			return input.Len(), true
		}
	case TypeZSet:
		switch input := value.(type) {
		case []ZMember:
			return len(input), true
		case map[string]float64:
			return len(input), true
		}
	}
	return 0, false
}

// enqueuePreparedWrite 仅构造命令，不再次编码或执行；集合写入与 TTL 变更由同一 Lua 完成。
func (s *RedisStore) enqueuePreparedWrite(ctx context.Context, pipe redis.Pipeliner, entry preparedEntry, cmds *[]pipelineCmd) {
	if entry.typ == TypeString {
		cmd := pipe.Set(ctx, entry.key, entry.stringValue, entry.ttl)
		*cmds = append(*cmds, pipelineCmd{key: entry.key, cmd: cmd})
		return
	}
	valueCount := len(entry.values)
	switch entry.typ {
	case TypeHash:
		valueCount = len(entry.mapValues) * 2
	case TypeZSet:
		valueCount = len(entry.zValues) * 2
	}
	// 类型与 TTL 占两个参数；字段和成员直接写入最终缓冲区，避免先展平再完整复制。
	args := make([]any, 0, valueCount+2)
	args = append(args, string(entry.typ), ttlMilliseconds(entry.ttl))
	switch entry.typ {
	case TypeHash:
		for field, value := range entry.mapValues {
			args = append(args, field, value)
		}
	case TypeZSet:
		for _, value := range entry.zValues {
			args = append(args, value.Score, value.Member)
		}
	default:
		args = append(args, entry.values...)
	}
	var cmd *redis.Cmd
	if entry.overwrite {
		// Lua 在同槽临时 key 完成构建后替换旧值，失败时保留原集合。
		temporaryKey := collectionReplaceTempKey(entry.key)
		cmd = pipe.Eval(ctx, replaceCollectionScript, []string{entry.key, temporaryKey}, args...)
	} else {
		// 空增量也执行 TTL 分支；TTL=0 必须 PERSIST，不能当作无操作跳过。
		cmd = pipe.Eval(ctx, mutateCollectionScript, []string{entry.key}, args...)
	}
	*cmds = append(*cmds, pipelineCmd{key: entry.key, cmd: cmd})
}

// validateEntryTTL 拒绝负时长及抖动相加溢出；TTL=0 表示持久化，不允许显式抖动。
func validateEntryTTL(entry Entry, defaultRatio float64) error {
	if entry.TTL < 0 || entry.Jitter < 0 {
		return errors.Errorf("缓存TTL和Jitter不能为负数")
	}
	if entry.TTL == 0 && entry.Jitter > 0 {
		return errors.Errorf("永久缓存不能配置Jitter")
	}
	if entry.TTL == 0 {
		return nil
	}
	const maxDuration = time.Duration(1<<63 - 1)
	jitter := entry.Jitter
	if jitter == 0 && defaultRatio > 0 {
		if math.IsNaN(defaultRatio) || math.IsInf(defaultRatio, 0) {
			return errors.Errorf("默认TTL抖动比例必须是有限数")
		}
		jitterValue := float64(entry.TTL) * defaultRatio
		if jitterValue > float64(maxDuration-entry.TTL) {
			return errors.Errorf("缓存TTL与默认Jitter相加溢出")
		}
		jitter = time.Duration(jitterValue)
	}
	if jitter > maxDuration-entry.TTL {
		return errors.Errorf("缓存TTL与Jitter相加溢出")
	}
	return nil
}

// execAndCheckPipeline 执行 Pipeline 并检查每条命令错误，避免 Exec 返回 nil 但单命令失败被遗漏。
func execAndCheckPipeline(ctx context.Context, pipe redis.Pipeliner, cmds []pipelineCmd) error {
	_, execErr := pipe.Exec(ctx)
	if execErr == nil {
		for _, cmd := range cmds {
			if cmd.cmd.Err() != nil {
				execErr = cmd.cmd.Err()
				break
			}
		}
	}
	if execErr != nil {
		return errors.Tag(execErr)
	}
	return nil
}

// failedPipelineKeys 仅收集命令明确报错的 key；不会推断 Exec 失败时其它命令是否已生效。
func failedPipelineKeys(cmds []pipelineCmd) []string {
	failed := make([]string, 0, 8)
	for _, cmd := range cmds {
		if cmd.cmd.Err() != nil {
			failed = append(failed, cmd.key)
		}
	}
	return uniqueSortedKeys(failed)
}

// execPipelineWithRetry 按次数重试所有执行错误；调用方负责保证重放安全，取消可打断退避。
func execPipelineWithRetry(ctx context.Context, retries int, exec func() error) error {
	retries = min(max(retries, 0), maxPipelineRetries)
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			if err := waitWithContext(ctx, pipelineRetryDelay(attempt)); err != nil {
				return errors.Tag(err)
			}
		}
		err := exec()
		if err == nil || attempt >= retries {
			return errors.Tag(err)
		}
	}
}

// pipelineRetryDelay 从 10ms 指数退避，最高 80ms；attempt 从 1 计数。
func pipelineRetryDelay(attempt int) time.Duration {
	delay := 10 * time.Millisecond
	for i := 1; i < attempt; i++ {
		delay *= 2
		if delay >= 80*time.Millisecond {
			return 80 * time.Millisecond
		}
	}
	return delay
}

// collectionReplaceTempKey 生成与目标同槽且低碰撞的集合替换临时 key。
func collectionReplaceTempKey(key string) string {
	var token uint64
	if err := binary.Read(rand.Reader, binary.LittleEndian, &token); err != nil {
		token = uint64(time.Now().UnixNano()) ^ collectionReplaceSeq.Add(1)
	}
	return tablecacheMetaKey(fmt.Sprintf("replace:%016x", token), key)
}

// readString 区分空字符串命中与 key 不存在；仅后者返回 ErrCacheMiss。
func (s *RedisStore) readString(ctx context.Context, key string) (string, error) {
	value, err := s.client.Get(ctx, key).Result()
	if err == redis.Nil {
		return "", errors.Tag(ErrCacheMiss)
	}
	return value, errors.Tag(err)
}

// readCollectionLimited 在一个 Lua 执行边界内检查成员数并读取集合，避免检查后并发增长绕过上限。
func (s *RedisStore) readCollectionLimited(ctx context.Context, key string, typ CacheType) ([]any, error) {
	values, ready, _, _, err := s.readCollectionLimitedSnapshot(ctx, key, typ, "")
	if err != nil {
		return nil, errors.Tag(err)
	}
	if !ready {
		return nil, errors.Tag(ErrCacheMiss)
	}
	return values, nil
}

// readCollectionLimitedSnapshot 原子读取可选完成代际，并在同一 Lua 边界内限制集合规模。
func (s *RedisStore) readCollectionLimitedSnapshot(ctx context.Context, key string, typ CacheType, resultKey string) ([]any, bool, string, bool, error) {
	keys := []string{key}
	if resultKey != "" {
		keys = append(keys, resultKey)
	}
	result, err := readCollectionLimitedScript.Run(ctx, s.client, keys, string(typ), s.maxCollectionReadCount).Slice()
	if err != nil {
		return nil, false, "", false, errors.Tag(err)
	}
	if len(result) < 2 {
		return nil, false, "", false, errors.Errorf("缓存key[%s]集合受限读取返回值无效", key)
	}
	generation, generationReady := redisOptionalString(result[1])
	switch redisValueToString(result[0]) {
	case collectionReadStateMiss:
		if len(result) != 2 {
			return nil, false, "", false, errors.Errorf("缓存key[%s]集合未命中返回值无效", key)
		}
		return nil, false, generation, generationReady, nil
	case collectionReadStateTooLarge:
		if len(result) != 3 {
			return nil, false, "", false, errors.Errorf("缓存key[%s]集合超限返回值无效", key)
		}
		size, parseErr := strconv.ParseInt(redisValueToString(result[2]), 10, 64)
		if parseErr != nil {
			return nil, false, "", false, errors.Wrapf(parseErr, "缓存key[%s]集合成员数返回值无效", key)
		}
		return nil, false, "", false, errors.Wrapf(ErrCollectionTooLarge, "缓存key[%s]集合成员数[%d]超过读取上限[%d]", key, size, s.maxCollectionReadCount)
	case collectionReadStateHit:
		if len(result) != 3 {
			return nil, false, "", false, errors.Errorf("缓存key[%s]集合读取返回值无效", key)
		}
		values, ok := result[2].([]any)
		if !ok {
			return nil, false, "", false, errors.Errorf("缓存key[%s]集合读取结果类型错误", key)
		}
		return values, true, generation, generationReady, nil
	default:
		return nil, false, "", false, errors.Errorf("缓存key[%s]集合读取状态无效", key)
	}
}

// readHash 在启用上限时由 Lua 同时检查 HLEN 和取值，避免并发增长绕过限制。
func (s *RedisStore) readHash(ctx context.Context, key string) (map[string]string, error) {
	if s.maxCollectionReadCount > 0 {
		values, err := s.readCollectionLimited(ctx, key, TypeHash)
		if err != nil {
			return nil, errors.Tag(err)
		}
		return decodeHashValues(key, values)
	}
	value, err := s.client.HGetAll(ctx, key).Result()
	if err != nil {
		return nil, errors.Tag(err)
	}
	if len(value) == 0 {
		return nil, errors.Tag(ErrCacheMiss)
	}
	return value, nil
}

// readList 按列表顺序返回成员；空结果视为未命中。
func (s *RedisStore) readList(ctx context.Context, key string) ([]string, error) {
	if s.maxCollectionReadCount > 0 {
		values, err := s.readCollectionLimited(ctx, key, TypeList)
		if err != nil {
			return nil, errors.Tag(err)
		}
		return decodeStringMembers(values), nil
	}
	value, err := s.client.LRange(ctx, key, 0, -1).Result()
	if err != nil {
		return nil, errors.Tag(err)
	}
	if len(value) == 0 {
		return nil, errors.Tag(ErrCacheMiss)
	}
	return value, nil
}

// readSet 返回顺序不固定；空结果视为未命中。
func (s *RedisStore) readSet(ctx context.Context, key string) ([]string, error) {
	if s.maxCollectionReadCount > 0 {
		values, err := s.readCollectionLimited(ctx, key, TypeSet)
		if err != nil {
			return nil, errors.Tag(err)
		}
		return decodeStringMembers(values), nil
	}
	value, err := s.client.SMembers(ctx, key).Result()
	if err != nil {
		return nil, errors.Tag(err)
	}
	if len(value) == 0 {
		return nil, errors.Tag(ErrCacheMiss)
	}
	return value, nil
}

// readZSet 按 Redis 分数顺序返回成员，拒绝不完整或非法分数响应。
func (s *RedisStore) readZSet(ctx context.Context, key string) ([]ZMember, error) {
	if s.maxCollectionReadCount > 0 {
		values, err := s.readCollectionLimited(ctx, key, TypeZSet)
		if err != nil {
			return nil, errors.Tag(err)
		}
		return decodeZSetValues(key, values)
	}
	value, err := s.client.ZRangeWithScores(ctx, key, 0, -1).Result()
	if err != nil {
		return nil, errors.Tag(err)
	}
	if len(value) == 0 {
		return nil, errors.Tag(ErrCacheMiss)
	}
	result := make([]ZMember, 0, len(value))
	for _, item := range value {
		result = append(result, ZMember{Member: item.Member, Score: item.Score})
	}
	return result, nil
}

// readHashPage 的固定字段读取只返回存在项；HSCAN 空页且游标非零时仍需继续。
func (s *RedisStore) readHashPage(ctx context.Context, key string, options ReadPageOptions) (ReadPageResult, error) {
	fields := options.Fields
	if len(fields) > 0 {
		values, err := s.client.HMGet(ctx, key, fields...).Result()
		if err != nil {
			return ReadPageResult{}, errors.Tag(err)
		}
		result := make(map[string]string, len(fields))
		for index, value := range values {
			if value == nil {
				continue
			}
			result[fields[index]] = redisValueToString(value)
		}
		if len(result) == 0 {
			return ReadPageResult{}, errors.Tag(ErrCacheMiss)
		}
		return ReadPageResult{Value: result}, nil
	}
	count := s.readPageCount(options.Count)
	values, cursor, err := s.client.HScan(ctx, key, options.Cursor, options.Match, count).Result()
	if err != nil {
		return ReadPageResult{}, errors.Tag(err)
	}
	// COUNT 只是扫描提示，紧凑编码可能整包返回；先检查实际规模，再分配结果 map。
	if int64(len(values)/2) > s.collectionPageLimit() {
		return ReadPageResult{}, errors.Wrapf(ErrCollectionTooLarge, "缓存key[%s]Hash分页结果超过上限[%d]", key, s.collectionPageLimit())
	}
	result := make(map[string]string, len(values)/2)
	for index := 0; index+1 < len(values); index += 2 {
		result[values[index]] = values[index+1]
	}
	if len(result) == 0 && cursor == 0 {
		return ReadPageResult{}, errors.Tag(ErrCacheMiss)
	}
	return ReadPageResult{Value: result, Cursor: cursor}, nil
}

// readListPage 使用含两端的下标范围，空页返回 ErrCacheMiss。
func (s *RedisStore) readListPage(ctx context.Context, key string, options ReadPageOptions) (ReadPageResult, error) {
	start, stop, err := s.normalizeRange(options)
	if err != nil {
		return ReadPageResult{}, errors.Tag(err)
	}
	values, err := s.client.LRange(ctx, key, start, stop).Result()
	if err != nil {
		return ReadPageResult{}, errors.Tag(err)
	}
	if len(values) == 0 {
		return ReadPageResult{}, errors.Tag(ErrCacheMiss)
	}
	return ReadPageResult{Value: values}, nil
}

// readSetPage 的 COUNT 仅为 Redis 扫描提示；结果仍检查硬上限，空页可带非零游标。
func (s *RedisStore) readSetPage(ctx context.Context, key string, options ReadPageOptions) (ReadPageResult, error) {
	count := s.readPageCount(options.Count)
	values, cursor, err := s.client.SScan(ctx, key, options.Cursor, options.Match, count).Result()
	if err != nil {
		return ReadPageResult{}, errors.Tag(err)
	}
	if len(values) == 0 && cursor == 0 {
		return ReadPageResult{}, errors.Tag(ErrCacheMiss)
	}
	if int64(len(values)) > s.collectionPageLimit() {
		return ReadPageResult{}, errors.Wrapf(ErrCollectionTooLarge, "缓存key[%s]Set分页结果超过上限[%d]", key, s.collectionPageLimit())
	}
	return ReadPageResult{Value: values, Cursor: cursor}, nil
}

// readZSetPage 使用按分数排序后的排名闭区间，空页返回 ErrCacheMiss。
func (s *RedisStore) readZSetPage(ctx context.Context, key string, options ReadPageOptions) (ReadPageResult, error) {
	start, stop, err := s.normalizeRange(options)
	if err != nil {
		return ReadPageResult{}, errors.Tag(err)
	}
	values, err := s.client.ZRangeWithScores(ctx, key, start, stop).Result()
	if err != nil {
		return ReadPageResult{}, errors.Tag(err)
	}
	if len(values) == 0 {
		return ReadPageResult{}, errors.Tag(ErrCacheMiss)
	}
	result := make([]ZMember, 0, len(values))
	for _, item := range values {
		result = append(result, ZMember{Member: item.Member, Score: item.Score})
	}
	return ReadPageResult{Value: result}, nil
}

// normalizeRange 返回 Redis 所需的非负闭区间，并拒绝超过单页上限的请求。
func (s *RedisStore) normalizeRange(options ReadPageOptions) (int64, int64, error) {
	start := options.Start
	if start < 0 || options.Stop < 0 {
		return 0, 0, errors.Errorf("集合分页范围不能为负数")
	}
	stop := options.Stop
	if stop == 0 {
		// Stop=0 表示未指定终点，按 Count 推导时先防止 int64 溢出。
		count := s.readPageCount(options.Count)
		const maxInt64 = int64(1<<63 - 1)
		if count-1 > maxInt64-start {
			return 0, 0, errors.Wrapf(ErrCollectionTooLarge, "集合分页范围计算溢出")
		}
		stop = start + count - 1
	}
	if stop < start {
		return 0, 0, errors.Errorf("集合分页Stop不能小于Start")
	}
	limit := s.collectionPageLimit()
	if stop-start >= limit {
		return 0, 0, errors.Wrapf(ErrCollectionTooLarge, "集合分页范围超过单页上限[%d]", limit)
	}
	return start, stop, nil
}

// validateReadPageOptions 校验请求规模；Count<=0 留给默认值处理，Start/Stop 不支持负索引。
func (s *RedisStore) validateReadPageOptions(options ReadPageOptions) error {
	limit := s.collectionPageLimit()
	if options.Count > limit {
		return errors.Wrapf(ErrCollectionTooLarge, "集合分页Count[%d]超过单页上限[%d]", options.Count, limit)
	}
	if int64(len(options.Fields)) > limit {
		return errors.Wrapf(ErrCollectionTooLarge, "Hash分页Fields数量超过单页上限[%d]", limit)
	}
	if options.Start < 0 || options.Stop < 0 {
		return errors.Errorf("集合分页范围不能为负数")
	}
	return nil
}

// collectionPageLimit 在全量读取不限量时仍保留 1000 的分页及字段操作上限。
func (s *RedisStore) collectionPageLimit() int64 {
	if s.maxCollectionReadCount > 0 {
		return s.maxCollectionReadCount
	}
	return defaultCollectionPageCount
}

// readPageCount 保留正数请求；非正数使用不超过单页上限的默认 COUNT。
func (s *RedisStore) readPageCount(count int64) int64 {
	if count > 0 {
		return count
	}
	return min(defaultScanCount, s.collectionPageLimit())
}

// redisValueToString 兼容直接命令和 Lua 的字符串、字节或数值响应，不解码业务 JSON。
func redisValueToString(value any) string {
	switch data := value.(type) {
	case string:
		return data
	case []byte:
		return string(data)
	default:
		return fmt.Sprint(data)
	}
}

// redisOptionalString 将 nil 和 Lua false 视为缺失，保留空字符串命中。
func redisOptionalString(value any) (string, bool) {
	if value == nil {
		return "", false
	}
	if flag, ok := value.(bool); ok && !flag {
		return "", false
	}
	return redisValueToString(value), true
}

// decodeCollectionValues 与普通读取共用转换规则，保证完成代际快照的值类型和错误判断一致。
func decodeCollectionValues(key string, typ CacheType, values []any) (any, error) {
	switch typ {
	case TypeHash:
		return decodeHashValues(key, values)
	case TypeList, TypeSet:
		return decodeStringMembers(values), nil
	case TypeZSet:
		return decodeZSetValues(key, values)
	default:
		return nil, errors.Errorf("不支持的Redis集合类型: %s", typ)
	}
}

// decodeHashValues 按 field/value 成对读取，拒绝字段缺值的响应，不解码业务 JSON。
func decodeHashValues(key string, values []any) (map[string]string, error) {
	if len(values)%2 != 0 {
		return nil, errors.Errorf("缓存key[%s]Hash读取结果字段不完整", key)
	}
	result := make(map[string]string, len(values)/2)
	for index := 0; index < len(values); index += 2 {
		result[redisValueToString(values[index])] = redisValueToString(values[index+1])
	}
	return result, nil
}

// decodeStringMembers 保留 Redis 的成员顺序和空字符串，List 不去重，Set 不另行排序。
func decodeStringMembers(values []any) []string {
	result := make([]string, len(values))
	for index, value := range values {
		result[index] = redisValueToString(value)
	}
	return result
}

// decodeZSetValues 按 member/score 成对读取并保留排名顺序，分数解析失败时不返回半份结果。
func decodeZSetValues(key string, values []any) ([]ZMember, error) {
	if len(values)%2 != 0 {
		return nil, errors.Errorf("缓存key[%s]ZSet读取结果成员不完整", key)
	}
	result := make([]ZMember, 0, len(values)/2)
	for index := 0; index < len(values); index += 2 {
		score, err := strconv.ParseFloat(redisValueToString(values[index+1]), 64)
		if err != nil {
			return nil, errors.Wrapf(err, "缓存key[%s]ZSet分数返回值无效", key)
		}
		result = append(result, ZMember{Member: redisValueToString(values[index]), Score: score})
	}
	return result, nil
}

// ensureCollectionWriteCount 按输入数量检查单 Entry 上限，Set/ZSet 尚未在 Redis 去重。
func (s *RedisStore) ensureCollectionWriteCount(key string, typ CacheType, count int) error {
	if s.maxCollectionWriteCount <= 0 || !isCollectionType(typ) {
		return nil
	}
	if count > s.maxCollectionWriteCount {
		return errors.Wrapf(ErrCollectionTooLarge, "缓存key[%s]集合成员数[%d]超过写入上限[%d]", key, count, s.maxCollectionWriteCount)
	}
	return nil
}

// encodeString 将 nil 记为空串，原样保留字符串和字节内容；其它类型使用配置的编码器。
func (s *RedisStore) encodeString(value any) (string, error) {
	if value == nil {
		return "", nil
	}
	switch typed := value.(type) {
	case string:
		return typed, nil
	case []byte:
		return string(typed), nil
	default:
		return s.encoder(typed)
	}
}

// normalizeMap 复制字符串 key 的 map 并编码成员；nil 视为空 Hash，不改写输入 map。
func (s *RedisStore) normalizeMap(value any) (map[string]any, error) {
	if value == nil {
		return map[string]any{}, nil
	}
	switch typed := value.(type) {
	case map[string]any:
		return s.encodeMapValues(typed)
	case map[string]string:
		result := make(map[string]any, len(typed))
		for key, item := range typed {
			result[key] = item
		}
		return result, nil
	}
	refValue := reflect.ValueOf(value)
	if refValue.Kind() != reflect.Map {
		return nil, errors.Errorf("Hash缓存值必须是map结构")
	}
	if refValue.Type().Key().Kind() != reflect.String {
		return nil, errors.Errorf("Hash缓存值必须使用字符串类型的map key")
	}
	result := make(map[string]any, refValue.Len())
	// 逐项编码，避免为全量字段额外保留反射 key 切片。
	iterator := refValue.MapRange()
	for iterator.Next() {
		item, err := s.encodeRedisValue(iterator.Value().Interface())
		if err != nil {
			return nil, errors.Tag(err)
		}
		result[iterator.Key().String()] = item
	}
	return result, nil
}

// encodeMapValues 写入新 map，避免编码结果覆盖调用方的原始成员。
func (s *RedisStore) encodeMapValues(value map[string]any) (map[string]any, error) {
	result := make(map[string]any, len(value))
	for field, item := range value {
		encoded, err := s.encodeRedisValue(item)
		if err != nil {
			return nil, errors.Tag(err)
		}
		result[field] = encoded
	}
	return result, nil
}

// normalizeSlice 复制数组或切片并保留顺序、重复项；nil 视为空集合。
func (s *RedisStore) normalizeSlice(value any) ([]any, error) {
	if value == nil {
		return []any{}, nil
	}
	switch typed := value.(type) {
	case []any:
		return s.encodeSliceValues(typed)
	case []string:
		result := make([]any, 0, len(typed))
		for _, item := range typed {
			result = append(result, item)
		}
		return result, nil
	case []int:
		result := make([]any, 0, len(typed))
		for _, item := range typed {
			result = append(result, item)
		}
		return result, nil
	}
	refValue := reflect.ValueOf(value)
	if refValue.Kind() != reflect.Slice && refValue.Kind() != reflect.Array {
		return nil, errors.Errorf("List/Set缓存值必须是数组或切片")
	}
	result := make([]any, 0, refValue.Len())
	for i := 0; i < refValue.Len(); i++ {
		item, err := s.encodeRedisValue(refValue.Index(i).Interface())
		if err != nil {
			return nil, errors.Tag(err)
		}
		result = append(result, item)
	}
	return result, nil
}

// encodeSliceValues 将编码结果写入新切片，不覆盖输入元素；字节成员仍共享缓冲区。
func (s *RedisStore) encodeSliceValues(value []any) ([]any, error) {
	result := make([]any, 0, len(value))
	for _, item := range value {
		encoded, err := s.encodeRedisValue(item)
		if err != nil {
			return nil, errors.Tag(err)
		}
		result = append(result, encoded)
	}
	return result, nil
}

// normalizeZSet 接受 []ZMember 或 map[string]float64，拒绝非有限分数；nil 视为空集合。
func (s *RedisStore) normalizeZSet(value any) ([]redis.Z, error) {
	if value == nil {
		return []redis.Z{}, nil
	}
	switch typed := value.(type) {
	case []ZMember:
		result := make([]redis.Z, 0, len(typed))
		for _, item := range typed {
			if math.IsNaN(item.Score) || math.IsInf(item.Score, 0) {
				return nil, errors.Errorf("ZSet缓存score必须是有限数")
			}
			member, err := s.encodeRedisValue(item.Member)
			if err != nil {
				return nil, errors.Tag(err)
			}
			result = append(result, redis.Z{Score: item.Score, Member: member})
		}
		return result, nil
	case map[string]float64:
		result := make([]redis.Z, 0, len(typed))
		for member, score := range typed {
			if math.IsNaN(score) || math.IsInf(score, 0) {
				return nil, errors.Errorf("ZSet缓存score必须是有限数")
			}
			result = append(result, redis.Z{Score: score, Member: member})
		}
		return result, nil
	}
	return nil, errors.Errorf("ZSet缓存值必须是[]ZMember或map[string]float64")
}

// encodeRedisValue 仅编码 go-redis 不能直接写入的成员，保持原生标量的存储形状。
func (s *RedisStore) encodeRedisValue(value any) (any, error) {
	if value == nil {
		return "", nil
	}
	switch value.(type) {
	case string, []byte, int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64,
		float32, float64, bool:
		// []byte 仍引用调用方缓冲区，提交完成前调用方不得修改。
		return value, nil
	default:
		return s.encoder(value)
	}
}

// defaultEncoder 使用标准 JSON 序列化复杂缓存值。
func defaultEncoder(value any) (string, error) {
	body, err := json.Marshal(value)
	if err != nil {
		return "", errors.Tag(err)
	}
	return string(body), nil
}

// jitterDurationWithDefault 只增加 TTL，附加范围为 [0, jitter)；基础值非正时返回 0。
func jitterDurationWithDefault(base time.Duration, jitter time.Duration, defaultRatio float64) time.Duration {
	if base <= 0 {
		return 0
	}
	if jitter <= 0 {
		if defaultRatio <= 0 {
			return base
		}
		jitter = time.Duration(float64(base) * defaultRatio)
	}
	const maxDuration = time.Duration(1<<63 - 1)
	if jitter > maxDuration-base {
		jitter = maxDuration - base
	}
	if jitter <= 0 {
		return base
	}
	// #nosec G404 -- TTL 抖动只用于分散过期时间，不生成锁 owner 或其它安全凭据。
	return base + time.Duration(randv2.Int64N(int64(jitter)))
}

// ttlMilliseconds 截断不足 1ms 的尾数，但正数最小保留 1ms；非正数返回 0。
func ttlMilliseconds(ttl time.Duration) int64 {
	if ttl <= 0 {
		return 0
	}
	return max(1, ttl.Milliseconds())
}

// entryShouldOverwrite 默认全量覆盖；显式 false 选择保留旧成员的增量语义。
func entryShouldOverwrite(entry Entry) bool {
	if entry.Overwrite == nil {
		return true
	}
	return *entry.Overwrite
}
