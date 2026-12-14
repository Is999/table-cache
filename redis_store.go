package tablecache

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Is999/go-utils/errors"
	"github.com/redis/go-redis/v9"
)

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

// redisClusterOptionsProvider 让 Cluster 装饰器暴露底层路由配置，构造校验据此拒绝副本读。
type redisClusterOptionsProvider interface {
	Options() *redis.ClusterOptions
}

// redisClientOptionsProvider 让单节点和哨兵装饰器暴露可审计的底层配置。
type redisClientOptionsProvider interface {
	Options() *redis.Options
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

// AcquireRefreshLock 原子获取刷新锁，失败时在同一脚本内返回当前owner。
func (s *RedisStore) AcquireRefreshLock(ctx context.Context, key string, value string, ttl time.Duration) (bool, string, error) {
	locked, observed, err := s.acquireRefreshLock(ctx, key, value, ttl, "")
	return locked, observed.owner, err
}

// lockObservation 保留竞争时看到的 owner 及同一脚本内核实的完成状态。
type lockObservation struct {
	owner     string // owner 是持锁者，未观察到锁时为空。
	completed bool   // completed 仅在本次主动刷新范围的完成标记与持锁者一致时为真。
}

// acquireRefreshLock 拿锁成功时撤销旧标记，竞争失败时只核实同槽的完成标记。
func (s *RedisStore) acquireRefreshLock(ctx context.Context, key, value string, ttl time.Duration, resultKey string) (bool, lockObservation, error) {
	if err := s.validate(); err != nil {
		return false, lockObservation{}, errors.Tag(err)
	}
	key = strings.TrimSpace(key)
	value = strings.TrimSpace(value)
	if key == "" || value == "" || ttl <= 0 {
		return false, lockObservation{}, errors.Errorf("Redis刷新锁key、owner和TTL必须有效")
	}
	keys := []string{key}
	if resultKey != "" {
		keys = []string{key, resultKey}
		if err := s.validateGuardedKeys(keys, 1); err != nil {
			return false, lockObservation{}, errors.Tag(err)
		}
	}
	result, err := acquireRefreshLockScript.Run(ctx, s.client, keys, value, ttlMilliseconds(ttl)).Slice()
	if err != nil {
		return false, lockObservation{}, errors.Tag(err)
	}
	if len(result) != 2 && len(result) != 3 {
		return false, lockObservation{}, errors.Errorf("Redis刷新锁脚本返回值无效")
	}
	observed := lockObservation{owner: fmt.Sprint(result[1])}
	observed.completed = len(result) == 3 && result[2] == int64(1)
	return result[0] == int64(1), observed, nil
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

// deleteAndRelease 仅用于固定目标，校验唯一的刷新锁后，在同一条 UNLINK 中放锁。
func (s *RedisStore) deleteAndRelease(ctx context.Context, guard LockGuard, keys []string) error {
	// 固定目标最多包含业务键、三类占位和三种刷新结果，禁止在这里批量删除前缀。
	if len(keys) == 0 || len(keys) > 7 || guard.Key == "" || guard.Owner == "" {
		return errors.Wrapf(ErrInvalidConfig, "固定目标删除缺少有效锁或键数量越界")
	}
	all := make([]string, 1, len(keys)+1)
	all[0] = guard.Key
	all = append(all, keys...)
	return s.commitAndRelease(ctx, all, guard.Owner)
}

// publishAndRelease 仅用于固定目标的最后一次提交，保持标记的编码、过期抖动及存在性条件。
func (s *RedisStore) publishAndRelease(ctx context.Context, guard LockGuard, key string, ttl time.Duration, requiredKey string) error {
	marker, err := s.prepareWriteEntry(Entry{Key: key, Type: TypeString, Value: guard.Owner, TTL: ttl})
	if err != nil {
		return errors.Tag(err)
	}
	keys := []string{guard.Key, marker.key}
	if requiredKey != "" {
		keys = append(keys, requiredKey)
	}
	return s.commitAndRelease(ctx, keys, guard.Owner, marker.stringValue, ttlMilliseconds(marker.ttl))
}

// commitAndRelease 只接受同槽键，脚本必须在本轮 owner 仍然持锁时执行提交并释放锁。
func (s *RedisStore) commitAndRelease(ctx context.Context, all []string, args ...any) error {
	if err := s.validateGuardedKeys(all, 1); err != nil {
		return errors.Tag(err)
	}
	deleted, err := releaseLockScript.Run(ctx, s.client, all, args...).Int64()
	if err != nil {
		return errors.Tag(err)
	}
	// 至少应删除锁本身。回包丢失后重放也须拒绝删除后来者的新值。
	if deleted == 0 {
		return errors.Tag(ErrRefreshLockLost)
	}
	return nil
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
