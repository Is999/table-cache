package tablecache

import (
	"cmp"
	"math"
	"strings"
	"time"

	utils "github.com/Is999/go-utils"
	"github.com/Is999/go-utils/errors"
)

const (
	// defaultLockTTL 是刷新锁的默认租约，刷新期间通过续期延长。
	defaultLockTTL = 10 * time.Second
	// defaultKeyPrefix 表示业务缓存 key 的默认命名空间前缀，用于和非 tablecache 管理的 Redis key 隔离。
	defaultKeyPrefix = "tc:"
	// defaultWaitStepMin 表示默认动态等待策略的最小轮询间隔。
	defaultWaitStepMin = 50 * time.Millisecond
	// defaultWaitStepMax 表示默认动态等待策略的最大轮询间隔。
	defaultWaitStepMax = 250 * time.Millisecond
	// defaultEmptyTTL 表示空值占位缓存默认过期时间。
	defaultEmptyTTL = 2 * time.Minute
	// defaultScanCount 是前缀清理的 SCAN COUNT 提示值，不限制单次返回数量。
	defaultScanCount = int64(1000)
	// defaultPrefixDeleteConcurrency 表示 DeleteByPrefix 默认按 pattern 串行删除，避免默认清理任务过度抢占 Redis。
	defaultPrefixDeleteConcurrency = 1
	// defaultAllowScanFallback 表示默认禁止索引未就绪时在线降级全库 SCAN。
	defaultAllowScanFallback = false
	// defaultRebuildResultTTL 表示重建完成元信息默认保留时间。
	defaultRebuildResultTTL = 30 * time.Second
	// defaultPrefixEpochTTL 表示前缀全量刷新代际元信息默认保留时间，避免长期运行产生无限元信息堆积。
	defaultPrefixEpochTTL = 7 * 24 * time.Hour
	// defaultPrefixKeyIndexTTL 是索引默认保留时间，过期后仅在显式允许时降级 SCAN。
	defaultPrefixKeyIndexTTL = 30 * 24 * time.Hour
	// defaultRefreshConcurrency 表示批量刷新默认并发度，1 表示保守串行。
	defaultRefreshConcurrency = 1
	// defaultLoaderTimeout 是排队和回源共用的默认预算，Loader 必须响应上下文取消。
	defaultLoaderTimeout = 30 * time.Second
	// defaultLoaderConcurrency 表示单个 Manager 默认允许的并发回源数量。
	defaultLoaderConcurrency = 32
	// minLockTTL 表示生产刷新锁允许的最短租约，避免亚毫秒级续期风暴。
	minLockTTL = 30 * time.Millisecond
	// minLockRenewInterval 表示显式锁续期允许的最短周期。
	minLockRenewInterval = 10 * time.Millisecond
	// minWaitStep 表示显式锁等待允许的最短轮询周期。
	minWaitStep = time.Millisecond
	// maxWaitAttempts 表示单轮显式锁等待允许的最大轮询次数。
	maxWaitAttempts = 100_000
	// maxWorkerConcurrency 表示 Manager 批处理和 Loader 允许的并发硬上限。
	maxWorkerConcurrency = 256
	// maxScanCount 限制 SCAN COUNT 配置，避免单轮扫描提示值过大。
	maxScanCount = int64(100_000)
	// maxOperationTimeout 表示锁和Loader允许的最大生产超时，避免异常配置放大等待循环。
	maxOperationTimeout = 24 * time.Hour
	// maxReadbackTimeout 表示刷新完成后最后一次缓存回读的内部超时。
	maxReadbackTimeout = 30 * time.Second
	// refreshOperationBudgetMultiplier 覆盖等待现有 owner、自身 Loader 和两次前缀提交锁窗口。
	refreshOperationBudgetMultiplier = 4
)

// Option 表示 Manager 的可选配置。
type Option func(*Manager)

// WithKeyPrefix 设置业务缓存 key 命名空间前缀，用于把 tablecache 管理的业务数据与其它 Redis key 隔离。
// 默认前缀为 "tc:"；配置必须以冒号结尾，刷新、删除和写回只接受已带该前缀的实际 Redis key。
func WithKeyPrefix(prefix string) Option {
	return func(manager *Manager) {
		manager.keyPrefix = strings.TrimSpace(prefix)
	}
}

// WithLockTTL 设置每次获取或续期的锁租约，零值保留默认配置。
func WithLockTTL(ttl time.Duration) Option {
	return func(manager *Manager) {
		if ttl != 0 {
			manager.lockTTL = ttl
		}
	}
}

// WithLockRenewInterval 设置续期间隔，零值按锁租约的三分之一计算且不低于 10ms。
func WithLockRenewInterval(interval time.Duration) Option {
	return func(manager *Manager) {
		manager.lockRenew = interval
	}
}

// WithRebuildResultTTL 设置重建完成元信息保留时间。
func WithRebuildResultTTL(ttl time.Duration) Option {
	return func(manager *Manager) {
		if ttl != 0 {
			manager.resultTTL = ttl
		}
	}
}

// WithPrefixEpochTTL 设置前缀全量刷新代际元信息保留时间。
func WithPrefixEpochTTL(ttl time.Duration) Option {
	return func(manager *Manager) {
		if ttl != 0 {
			manager.prefixEpochTTL = ttl
		}
	}
}

// WithPrefixKeyIndex 设置是否启用前缀 key 索引。
// 启用后前缀写入先维护索引；降级 SCAN 还需 WithScanFallback(true) 和 GuardedPatternStore 支持。
func WithPrefixKeyIndex(enabled bool) Option {
	return func(manager *Manager) {
		manager.prefixKeyIndex = enabled
	}
}

// WithPrefixKeyIndexTTL 设置前缀 key 索引与可信标记的保留时间。
// 过期会撤销索引可信度；未允许降级 SCAN 时，删除返回 ErrScanFallbackDisabled。
func WithPrefixKeyIndexTTL(ttl time.Duration) Option {
	return func(manager *Manager) {
		if ttl != 0 {
			manager.prefixKeyIndexTTL = ttl
		}
	}
}

// WithLoaderTimeout 设置等待并发槽和回源共用的超时，零值保留默认配置。
func WithLoaderTimeout(timeout time.Duration) Option {
	return func(manager *Manager) {
		if timeout != 0 {
			manager.loaderTTL = timeout
		}
	}
}

// WithLoaderConcurrency 设置单个 Manager 同时执行的 Loader 数量。
func WithLoaderConcurrency(concurrency int) Option {
	return func(manager *Manager) {
		manager.loaderConcurrency = concurrency
	}
}

// WithRebuildContextPolicy 设置缓存重建上下文取消策略。
func WithRebuildContextPolicy(policy RebuildContextPolicy) Option {
	return func(manager *Manager) {
		manager.ctxPolicy = policy
	}
}

// WithWait 设置未抢到锁时等待其它实例重建缓存的轮询策略。
func WithWait(step time.Duration, times int) Option {
	return func(manager *Manager) {
		if step != 0 {
			manager.waitStep = step
		}
		if times != 0 {
			manager.waitTimes = times
		}
		if step != 0 || times != 0 {
			manager.waitConfigured = true
		}
	}
}

// WithDecoder 设置缓存读取反序列化函数。
func WithDecoder(decoder Decoder) Option {
	return func(manager *Manager) {
		if decoder != nil {
			manager.decoder = decoder
		}
	}
}

// WithEmptyMarker 设置空值缓存占位内容和默认过期时间。
func WithEmptyMarker(marker string, ttl time.Duration) Option {
	return func(manager *Manager) {
		marker = strings.TrimSpace(marker)
		if marker != "" {
			manager.emptyMarker = marker
		}
		if ttl != 0 {
			manager.emptyTTL = ttl
		}
	}
}

// WithScanCount 设置前缀清理的 SCAN COUNT 提示值，Redis 不保证每轮恰好返回该数量。
func WithScanCount(count int64) Option {
	return func(manager *Manager) {
		if count != 0 {
			manager.scanCount = count
		}
	}
}

// WithPrefixDeleteConcurrency 设置 DeleteByPrefix 同时扫描删除的 pattern 数。
// 默认 1 表示保守串行；大 keyspace 且可接受更高 Redis 瞬时压力时可提高到 2~4 来缩短清理耗时。
func WithPrefixDeleteConcurrency(concurrency int) Option {
	return func(manager *Manager) {
		if concurrency != 0 {
			manager.prefixDeleteConcurrency = concurrency
		}
	}
}

// WithScanFallback 设置 DeleteByPrefix 在前缀索引不可用时是否允许降级 SCAN。
// 默认关闭；仅在受控维护窗口显式开启，让线上调用优先建立可信索引或转后台任务。
func WithScanFallback(enabled bool) Option {
	return func(manager *Manager) {
		manager.allowScanFallback = enabled
	}
}

// WithRefreshConcurrency 设置 RefreshAll 和 RefreshByKeys 的有限并发度。
func WithRefreshConcurrency(concurrency int) Option {
	return func(manager *Manager) {
		if concurrency != 0 {
			manager.concurrency = concurrency
		}
	}
}

// WithLogger 设置缓存管理器日志适配器。
func WithLogger(logger Logger) Option {
	return func(manager *Manager) {
		if isNilInterface(logger) {
			manager.logger = nil
			return
		}
		manager.logger = logger
	}
}

// WithGoUtilsLogger 设置 go-utils.Logger 日志适配器。
// 推荐在项目已统一使用 utils.Configure(utils.WithLogger(...)) 时直接传入 utils.Log()。
func WithGoUtilsLogger(logger utils.Logger) Option {
	return func(manager *Manager) {
		if isNilInterface(logger) {
			manager.logger = nil
			return
		}
		manager.logger = &utilsLoggerAdapter{logger: logger}
	}
}

// WithLogKeyRedaction 设置事件日志中 key/prefix/lock_name/err 等可能携带业务 key 的字段是否只输出摘要，默认开启。
func WithLogKeyRedaction(enabled bool) Option {
	return func(manager *Manager) {
		manager.redactLogKeys = enabled
	}
}

// WithMetrics 设置缓存运行指标记录器。
func WithMetrics(metrics Metrics) Option {
	return func(manager *Manager) {
		if isNilInterface(metrics) {
			manager.metrics = nil
			return
		}
		manager.metrics = metrics
	}
}

// validateManagerKeyPrefix 拒绝空前缀、保留根和容易误删的通配或空白前缀。
func validateManagerKeyPrefix(prefix string) error {
	if prefix == "" {
		return errors.Wrapf(ErrInvalidKeyPrefix, "tablecache不允许空keyPrefix")
	}
	if strings.ContainsAny(prefix, " \t\r\n*?") {
		return errors.Wrapf(ErrInvalidKeyPrefix, "tablecache keyPrefix[%s]包含空白或通配字符", prefix)
	}
	if !strings.HasSuffix(prefix, ":") {
		return errors.Wrapf(ErrInvalidKeyPrefix, "tablecache keyPrefix[%s]必须以冒号结尾", prefix)
	}
	reserved := metaKeyRoot + ":"
	if strings.HasPrefix(reserved, prefix) || strings.HasPrefix(prefix, reserved) {
		return errors.Wrapf(ErrInvalidKeyPrefix, "tablecache keyPrefix[%s]占用内部保留根[%s:]", prefix, metaKeyRoot)
	}
	if err := validateRedisClusterHashTagKey(prefix); err != nil {
		return errors.Tag(err)
	}
	return nil
}

const (
	// maxRedisBaseTTL 为默认 jitter 预留一倍时长空间，避免运行期 duration 溢出。
	maxRedisBaseTTL = time.Duration(math.MaxInt64 / 2)
)

// validateConfig 校验 Manager 启动参数，避免非法配置在流量进入后才暴露。
func (m *Manager) validateConfig() error {
	if m.lockTTL < minLockTTL {
		return errors.Wrapf(ErrInvalidConfig, "缓存锁TTL必须至少%s: %s", minLockTTL, m.lockTTL)
	}
	if m.lockTTL > maxOperationTimeout || m.loaderTTL > maxOperationTimeout {
		return errors.Wrapf(ErrInvalidConfig, "锁或Loader超时不能超过%s", maxOperationTimeout)
	}
	if m.lockRenew < 0 || m.lockRenew >= m.lockTTL {
		return errors.Wrapf(ErrInvalidConfig, "缓存锁续期间隔[%s]必须为0或小于锁TTL[%s]", m.lockRenew, m.lockTTL)
	}
	if m.lockRenew > 0 && m.lockRenew < minLockRenewInterval {
		return errors.Wrapf(ErrInvalidConfig, "缓存锁续期间隔必须为0或至少%s: %s", minLockRenewInterval, m.lockRenew)
	}
	if m.loaderTTL <= 0 {
		return errors.Wrapf(ErrInvalidConfig, "Loader超时时间必须大于0: %s", m.loaderTTL)
	}
	if m.loaderConcurrency <= 0 || m.loaderConcurrency > maxWorkerConcurrency {
		return errors.Wrapf(ErrInvalidConfig, "Loader并发上限必须在1到%d之间: %d", maxWorkerConcurrency, m.loaderConcurrency)
	}
	if !validRebuildContextPolicy(m.ctxPolicy) {
		return errors.Wrapf(ErrInvalidConfig, "缓存重建上下文策略非法: %d", m.ctxPolicy)
	}
	if m.concurrency <= 0 || m.concurrency > maxWorkerConcurrency {
		return errors.Wrapf(ErrInvalidConfig, "批量刷新并发度必须在1到%d之间: %d", maxWorkerConcurrency, m.concurrency)
	}
	if m.prefixDeleteConcurrency <= 0 || m.prefixDeleteConcurrency > maxWorkerConcurrency {
		return errors.Wrapf(ErrInvalidConfig, "前缀删除并发度必须在1到%d之间: %d", maxWorkerConcurrency, m.prefixDeleteConcurrency)
	}
	if m.scanCount <= 0 || m.scanCount > maxScanCount {
		return errors.Wrapf(ErrInvalidConfig, "Redis SCAN count必须在1到%d之间: %d", maxScanCount, m.scanCount)
	}
	if m.emptyTTL < time.Millisecond || m.resultTTL < time.Millisecond || m.prefixEpochTTL < time.Millisecond || m.prefixKeyIndexTTL < time.Millisecond {
		return errors.Wrapf(ErrInvalidConfig, "Manager内部Redis TTL必须全部至少1ms")
	}
	if m.emptyTTL > maxRedisBaseTTL || m.resultTTL > maxRedisBaseTTL || m.prefixEpochTTL > maxRedisBaseTTL || m.prefixKeyIndexTTL > maxRedisBaseTTL {
		return errors.Wrapf(ErrInvalidConfig, "Manager内部Redis TTL不能超过%s", maxRedisBaseTTL)
	}
	if m.waitConfigured {
		if m.waitStep < minWaitStep || m.waitTimes <= 0 {
			return errors.Wrapf(ErrInvalidConfig, "显式等待策略的step必须至少%s且times必须大于0", minWaitStep)
		}
		if m.waitTimes > maxWaitAttempts {
			return errors.Wrapf(ErrInvalidConfig, "显式等待次数不能超过%d: %d", maxWaitAttempts, m.waitTimes)
		}
		// 先除后比较，避免 step × times 溢出后绕过等待时长上限。
		if m.waitStep > maxOperationTimeout/time.Duration(m.waitTimes) {
			return errors.Wrapf(ErrInvalidConfig, "显式等待总时长不能超过%s", maxOperationTimeout)
		}
	}
	return nil
}

// validateTargetConfig 校验目标类型、TTL 和全量刷新契约。
func validateTargetConfig(target Target) error {
	if !validCacheType(target.Type) {
		return errors.Wrapf(ErrInvalidConfig, "缓存目标[%s]类型非法: %s", target.Index, target.Type)
	}
	if target.TTL < 0 || target.Jitter < 0 || target.EmptyTTL < 0 || target.LoaderTimeout < 0 {
		return errors.Wrapf(ErrInvalidConfig, "缓存目标[%s]包含负数TTL或超时", target.Index)
	}
	if target.TTL == 0 && target.Jitter > 0 {
		return errors.Wrapf(ErrInvalidConfig, "缓存目标[%s]永久TTL不能配置抖动", target.Index)
	}
	if target.Jitter > 0 && target.TTL > time.Duration(math.MaxInt64)-target.Jitter {
		return errors.Wrapf(ErrInvalidConfig, "缓存目标[%s]的TTL与抖动之和溢出", target.Index)
	}
	if target.Jitter == 0 && target.TTL > maxRedisBaseTTL {
		return errors.Wrapf(ErrInvalidConfig, "缓存目标[%s]的TTL超过默认抖动安全上限[%s]", target.Index, maxRedisBaseTTL)
	}
	if target.EmptyTTL > maxRedisBaseTTL {
		return errors.Wrapf(ErrInvalidConfig, "缓存目标[%s]的EmptyTTL超过默认抖动安全上限[%s]", target.Index, maxRedisBaseTTL)
	}
	if (target.TTL > 0 && target.TTL < time.Millisecond) || (target.EmptyTTL > 0 && target.EmptyTTL < time.Millisecond) {
		return errors.Wrapf(ErrInvalidConfig, "缓存目标[%s]的Redis TTL必须为0或至少1ms", target.Index)
	}
	if target.RefreshAll && target.Loader == nil {
		return errors.Wrapf(ErrLoaderRequired, "缓存目标[%s]启用RefreshAll但未配置Loader", target.Index)
	}
	if target.LoaderTimeout > maxOperationTimeout {
		return errors.Wrapf(ErrInvalidConfig, "缓存目标[%s]Loader超时不能超过%s", target.Index, maxOperationTimeout)
	}
	return nil
}

// validateEntryConfig 校验 Loader 返回条目的类型和过期配置。
func validateEntryConfig(target Target, entry Entry) error {
	if !validCacheType(entry.Type) {
		return errors.Wrapf(ErrInvalidConfig, "缓存目标[%s]返回了非法类型[%s]", target.Index, entry.Type)
	}
	if entry.TTL < 0 || entry.Jitter < 0 {
		return errors.Wrapf(ErrInvalidConfig, "缓存key[%s]包含负数TTL或抖动", entry.Key)
	}
	if entry.TTL == 0 && entry.Jitter > 0 {
		return errors.Wrapf(ErrInvalidConfig, "永久缓存key[%s]不能配置抖动", entry.Key)
	}
	if entry.Jitter > 0 && entry.TTL > time.Duration(math.MaxInt64)-entry.Jitter {
		return errors.Wrapf(ErrInvalidConfig, "缓存key[%s]的TTL与抖动之和溢出", entry.Key)
	}
	if entry.Jitter == 0 && entry.TTL > maxRedisBaseTTL {
		return errors.Wrapf(ErrInvalidConfig, "缓存key[%s]的TTL超过默认抖动安全上限[%s]", entry.Key, maxRedisBaseTTL)
	}
	if entry.TTL > 0 && entry.TTL < time.Millisecond {
		return errors.Wrapf(ErrInvalidConfig, "缓存key[%s]的TTL必须为0或至少1ms", entry.Key)
	}
	if (entry.Type == TypeString || entry.Type == TypeList) && entry.Overwrite != nil && !*entry.Overwrite {
		return errors.Wrapf(ErrInvalidConfig, "缓存key[%s]的类型[%s]不支持增量写入", entry.Key, entry.Type)
	}
	return nil
}

// loaderTimeout 统一校验、排队回源和锁等待使用的预算，调用方的显式超时优先于 Manager 默认值。
func (m *Manager) loaderTimeout(timeout time.Duration) time.Duration {
	if timeout > 0 {
		return timeout
	}
	return m.loaderTTL
}

// validateLoadThroughOptions 校验单次读穿覆盖项，避免非法值被静默忽略。
func (m *Manager) validateLoadThroughOptions(target Target, options LoadThroughOptions) error {
	if options.LoaderTimeout < 0 {
		return errors.Wrapf(ErrInvalidConfig, "单次Loader超时时间不能为负数: %s", options.LoaderTimeout)
	}
	if options.LoaderTimeout > maxOperationTimeout {
		return errors.Wrapf(ErrInvalidConfig, "单次Loader超时不能超过%s", maxOperationTimeout)
	}
	if options.ContextPolicy != nil && !validRebuildContextPolicy(*options.ContextPolicy) {
		return errors.Wrapf(ErrInvalidConfig, "单次缓存重建上下文策略非法: %d", *options.ContextPolicy)
	}
	timeout := m.loaderTimeout(cmp.Or(options.LoaderTimeout, target.LoaderTimeout))
	// 前缀代际必须覆盖 Loader 运行和提交窗口；单次覆盖项不能放宽注册时的安全约束。
	if m.allowsPrefixMutation(target) && timeout > m.prefixEpochTTL/2 {
		return errors.Wrapf(ErrInvalidConfig, "单次Loader超时[%s]超过前缀代际安全窗口[%s]", timeout, m.prefixEpochTTL/2)
	}
	return nil
}

// validateTargetRuntimeConfig 校验可执行跨 key 前缀操作的 Loader 不会越过代际保留窗口。
func (m *Manager) validateTargetRuntimeConfig(target Target) error {
	if !m.allowsPrefixMutation(target) {
		return nil
	}
	timeout := m.loaderTimeout(target.LoaderTimeout)
	if timeout > m.prefixEpochTTL/2 {
		return errors.Wrapf(ErrInvalidConfig, "缓存目标[%s]Loader超时[%s]超过前缀代际安全窗口[%s]", target.Index, timeout, m.prefixEpochTTL/2)
	}
	return nil
}

// validCacheType 判断缓存类型是否由当前 Store 契约支持。
func validCacheType(typ CacheType) bool {
	switch typ {
	case TypeString, TypeHash, TypeList, TypeSet, TypeZSet:
		return true
	default:
		return false
	}
}

// validRebuildContextPolicy 判断重建取消策略是否有效。
func validRebuildContextPolicy(policy RebuildContextPolicy) bool {
	return policy == RebuildContextInheritCancel || policy == RebuildContextIgnoreCancel
}

// normalizeTarget 补齐目标默认值；在添加 Manager 命名空间前从逻辑 key 推导 Index。
func normalizeTarget(target Target, emptyTTL time.Duration) (Target, error) {
	target.Index = strings.TrimSpace(target.Index)
	target.Title = strings.TrimSpace(target.Title)
	target.Key = strings.TrimSpace(target.Key)
	target.KeyTitle = strings.TrimSpace(target.KeyTitle)
	target.Remark = strings.TrimSpace(target.Remark)
	if target.Index == "" {
		// Index 只取逻辑 key 首段，无需拆分其余内容。
		index, _, _ := strings.Cut(target.Key, ":")
		target.Index = strings.Trim(index, "{}")
	}
	if target.Index == "" || target.Key == "" {
		return Target{}, errors.Errorf("tablecache目标配置缺少index或key")
	}
	if target.Type == "" {
		target.Type = TypeString
	}
	if target.EmptyTTL == 0 {
		target.EmptyTTL = emptyTTL
	}
	if err := validateTargetConfig(target); err != nil {
		return Target{}, errors.Tag(err)
	}
	return target, nil
}
