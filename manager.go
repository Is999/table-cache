package tablecache

import (
	"context"
	"crypto/rand"

	// sha1 仅用于日志 key 脱敏摘要；不用于任何安全/加密场景。
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"
	"sync/atomic"
	"time"

	utils "github.com/Is999/go-utils"
	"github.com/Is999/go-utils/errors"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/singleflight"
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

const (
	// metaKeyRoot 表示内部元信息 Redis key 根前缀，保持短前缀并与默认业务前缀 tc: 区分。
	metaKeyRoot = "tcm"
)

var (
	// ErrTargetNotFound 表示没有找到匹配的缓存目标配置。
	ErrTargetNotFound = errors.New("tablecache target not found")
	// ErrLoaderRequired 表示缓存目标缺少数据加载函数。
	ErrLoaderRequired = errors.New("tablecache loader required")
	// ErrWaitRebuildTimeout 表示等待其它实例重建缓存超时。
	ErrWaitRebuildTimeout = errors.New("tablecache wait rebuild timeout")
	// ErrRefreshLockLost 表示当前持锁操作无法继续确认刷新锁或前缀提交锁的所有权。
	ErrRefreshLockLost = errors.New("tablecache refresh lock lost")
	// ErrCacheMiss 表示缓存未命中。
	ErrCacheMiss = errors.New("tablecache cache miss")
	// ErrNotFound 表示加载器确认源数据不存在，可触发空值占位。
	ErrNotFound = errors.New("tablecache data not found")
	// ErrKeyPrefixRequired 表示刷新、删除或写回操作必须使用已带 Manager 指定前缀的实际 Redis key。
	ErrKeyPrefixRequired = errors.New("tablecache key prefix required")
	// ErrInvalidClusterHashTag 表示 key 中的花括号无法安全生成 Redis Cluster 同槽元信息 key。
	ErrInvalidClusterHashTag = errors.New("tablecache invalid redis cluster hash tag key")
	// ErrDistributedPrefixHashTagRequired 表示分布式 Redis 的前缀全量写删缺少固定 hash tag。
	ErrDistributedPrefixHashTagRequired = errors.New("tablecache distributed prefix hash tag required")
	// ErrEntryKeyOutOfScope 表示加载器返回了不属于当前缓存目标管理范围的写入 key。
	ErrEntryKeyOutOfScope = errors.New("tablecache entry key out of target scope")
	// ErrRefreshInvalidated 表示删除代际变化、丢失或初始快照不完整，本次结果禁止提交。
	ErrRefreshInvalidated = errors.New("tablecache refresh invalidated")
	// ErrScanFallbackDisabled 表示 DeleteByPrefix 需要降级 SCAN，但当前配置禁止降级。
	ErrScanFallbackDisabled = errors.New("tablecache scan fallback disabled")
	// ErrCollectionTooLarge 表示集合读写超过配置上限。
	ErrCollectionTooLarge = errors.New("tablecache collection too large")
	// ErrInvalidKeyPrefix 表示 key 前缀不符合生产安全配置。
	ErrInvalidKeyPrefix = errors.New("tablecache invalid key prefix")
	// ErrInvalidConfig 表示 Manager 或 Target 配置存在不安全取值。
	ErrInvalidConfig = errors.New("tablecache invalid config")
	// ErrPartialHashUnsupported 表示当前 Store 或目标配置不支持安全的 Hash 局部刷新。
	ErrPartialHashUnsupported = errors.New("tablecache partial hash unsupported")
	// ErrPrefixReplaceUnsupported 表示 Store 不支持无破坏的前缀全量替换。
	ErrPrefixReplaceUnsupported = errors.New("tablecache prefix replace unsupported")
	// ErrPrefixDeleteUnsupported 表示 Store 不支持带锁校验的前缀删除。
	ErrPrefixDeleteUnsupported = errors.New("tablecache prefix delete unsupported")
	// ErrRedisTopologyUnsupported 表示当前 Redis 客户端拓扑不能安全满足 table-cache 一致性契约。
	ErrRedisTopologyUnsupported = errors.New("tablecache redis topology unsupported")
	// ErrMarkerReplaceUnsupported 表示 Store 不支持 marker 与旧缓存的安全切换。
	ErrMarkerReplaceUnsupported = errors.New("tablecache marker replace unsupported")
	// errPrefixRefreshBusy 表示前缀刷新代际变化或丢失，本次快照须等待后重新回源。
	errPrefixRefreshBusy = errors.New("tablecache prefix refresh busy")
)

var (
	// lockValueFallbackSeq 在系统随机源失败时保证同进程 owner 标识不重复。
	lockValueFallbackSeq atomic.Uint64
	// lockValueFallbackSeed 隔离不同主机和进程的随机源失败路径。
	lockValueFallbackSeed = fallbackLockValueSeed()
)

// Option 表示 Manager 的可选配置。
type Option func(*Manager)

// Manager 管理一组表数据缓存目标，负责刷新、锁保护、TTL 抖动与空值占位。
type Manager struct {
	store                   Store                // store 承接缓存与锁操作，连接生命周期由调用方管理
	targets                 map[string]Target    // targets 按唯一 Index 保存归一化配置，构造完成后只读
	ordered                 []Target             // ordered 保留配置顺序，便于列表展示和批量刷新
	fixedKeys               map[string]Target    // fixedKeys 按实际 Redis key 保存固定目标，key 为带命名空间后的完整缓存 key
	prefixTargets           []Target             // prefixTargets 按 key 长度降序匹配前缀，注册时拒绝范围重叠
	prefixTargetsM          map[string]Target    // prefixTargetsM 按实际 Redis 前缀保存前缀目标，key 为带命名空间后的缓存前缀
	keyPrefix               string               // keyPrefix 是业务缓存 key 命名空间前缀，避免误删或覆盖非托管 Redis key
	lockTTL                 time.Duration        // lockTTL 是每次获取或续期后生效的锁租约
	waitStep                time.Duration        // waitStep 是等待其它实例重建时的轮询间隔
	waitTimes               int                  // waitTimes 包含首次立即检查，最后一次失败后不再休眠
	waitConfigured          bool                 // waitConfigured 标识是否显式配置了等待策略
	emptyMarker             string               // emptyMarker 是空值缓存占位内容
	emptyTTL                time.Duration        // emptyTTL 是空值缓存默认过期时间
	scanCount               int64                // scanCount 是清理前缀缓存时的 SCAN count，值越大网络往返越少但单轮 Redis 工作量越高
	prefixDeleteConcurrency int                  // prefixDeleteConcurrency 是 DeleteByPrefix 同时扫描删除的 pattern 数，用于大 keyspace 下缩短清理耗时
	allowScanFallback       bool                 // allowScanFallback 表示索引不可用时是否允许降级全库 SCAN
	lockRenew               time.Duration        // lockRenew 是缓存重建锁续期间隔，0 表示按 lockTTL 自动计算
	resultTTL               time.Duration        // resultTTL 是完成 owner 的保留时间，用于共享不写空占位的刷新结果
	prefixEpochTTL          time.Duration        // prefixEpochTTL 是前缀全量刷新代际元信息保留时间
	prefixKeyIndex          bool                 // prefixKeyIndex 表示是否启用前缀 key 索引，用于大 keyspace 下优先绕开全库 SCAN
	prefixKeyIndexTTL       time.Duration        // prefixKeyIndexTTL 是索引及可信标记的保留时间，过期后按 allowScanFallback 决定删除方式
	loaderTTL               time.Duration        // loaderTTL 是默认回源预算，包含等待并发槽的时间
	loaderConcurrency       int                  // loaderConcurrency 限制本 Manager 内所有目标的同时回源数
	loaderSlots             chan struct{}        // loaderSlots 控制不同 key 回源总并发，避免随机 miss 压垮数据源
	ctxPolicy               RebuildContextPolicy // ctxPolicy 是缓存重建上下文取消策略
	concurrency             int                  // concurrency 是批量刷新并发度
	redactLogKeys           bool                 // redactLogKeys 表示事件日志中 key/prefix 类字段只输出摘要
	logger                  Logger               // logger 是可选日志适配器
	metrics                 Metrics              // metrics 是可选运行指标记录器
	decoder                 Decoder              // decoder 默认按 JSON 解码；String 读取到 *string 时直接赋值
	group                   singleflight.Group   // group 仅合并同 key、字段集合和刷新语义的请求，单次配置覆盖会隔离
}

// refreshOptions 表示一次刷新执行过程中的内部控制项。
type refreshOptions struct {
	requested           bool                  // requested 表示当前刷新不是 RefreshAll，可按目标配置提交空值 marker
	missTriggered       bool                  // missTriggered 表示刷新前已发生 miss，拿锁后必须二次检查缓存
	lookupTarget        Target                // lookupTarget 同时识别注册配置或本次覆盖允许的空占位，关闭写入不忽略已有占位
	observedResult      string                // observedResult 是初次读取前看到的同语义完成 owner
	observedResultReady bool                  // observedResultReady 区分完成标记不存在与标记值为空
	contextPolicy       *RebuildContextPolicy // contextPolicy 为 nil 时沿用 Manager 的取消策略
	flightToken         string                // flightToken 非空时隔离本地 flight，并禁用跨实例完成标记共享
}

// refreshEpochSnapshot 表示刷新启动时看到的删除/前缀代际，用于写回前识别显式删除或全量刷新交错。
type refreshEpochSnapshot struct {
	prefixRefresh      string // prefixRefresh 是同前缀全量刷新代际
	prefixDelete       string // prefixDelete 是当前前缀显式删除代际
	prefixMemberDelete string // prefixMemberDelete 是前缀成员显式删除代际，仅约束全量刷新
}

// waitRebuildOutcome 表示等待其它实例刷新后的处理结果。
type waitRebuildOutcome int

const (
	// waitRebuildReady 表示同语义 owner 已完成刷新，成功空结果仍可能没有业务 key。
	waitRebuildReady waitRebuildOutcome = iota + 1
	// waitRebuildRetry 表示锁已释放但没有匹配的完成标记，需要重新抢锁。
	waitRebuildRetry
)

// NewManager 校验并注册全部目标，返回后配置只读，可由多个 goroutine 共用。
func NewManager(store Store, targets []Target, opts ...Option) (*Manager, error) {
	if isNilInterface(store) {
		return nil, errors.Errorf("tablecache store不能为空")
	}
	if validator, ok := store.(StoreValidator); ok {
		if err := validator.ValidateTablecacheStore(); err != nil {
			return nil, errors.Wrapf(ErrInvalidConfig, "Store配置非法: %v", err)
		}
	}
	manager := &Manager{
		store:                   store,
		targets:                 make(map[string]Target, len(targets)),
		ordered:                 make([]Target, 0, len(targets)),
		fixedKeys:               make(map[string]Target, len(targets)),
		prefixTargets:           make([]Target, 0, len(targets)),
		prefixTargetsM:          make(map[string]Target, len(targets)),
		keyPrefix:               defaultKeyPrefix,
		lockTTL:                 defaultLockTTL,
		emptyMarker:             DefaultEmptyMarker,
		emptyTTL:                defaultEmptyTTL,
		scanCount:               defaultScanCount,
		prefixDeleteConcurrency: defaultPrefixDeleteConcurrency,
		allowScanFallback:       defaultAllowScanFallback,
		resultTTL:               defaultRebuildResultTTL,
		prefixEpochTTL:          defaultPrefixEpochTTL,
		prefixKeyIndex:          true,
		prefixKeyIndexTTL:       defaultPrefixKeyIndexTTL,
		loaderTTL:               defaultLoaderTimeout,
		loaderConcurrency:       defaultLoaderConcurrency,
		concurrency:             defaultRefreshConcurrency,
		redactLogKeys:           true,
		decoder:                 json.Unmarshal,
	}
	for _, opt := range opts {
		if isNilInterface(opt) {
			return nil, errors.Wrapf(ErrInvalidConfig, "Manager Option不能为空")
		}
		opt(manager)
	}
	if err := manager.validateConfig(); err != nil {
		return nil, errors.Tag(err)
	}
	manager.loaderSlots = make(chan struct{}, manager.loaderConcurrency)
	if err := validateManagerKeyPrefix(manager.keyPrefix); err != nil {
		return nil, errors.Tag(err)
	}
	for _, target := range targets {
		normalized, err := normalizeTarget(target, manager.emptyTTL)
		if err != nil {
			return nil, errors.Tag(err)
		}
		if err := manager.validateLogicalTargetNamespace(normalized); err != nil {
			return nil, errors.Tag(err)
		}
		// 目标注册前统一转换成实际 Redis key 范围，后续匹配、删除和写回都基于同一命名空间判断。
		normalized = manager.withKeyPrefixTarget(normalized)
		if err := validateRedisClusterHashTagKey(normalized.Key); err != nil {
			return nil, errors.Tag(err)
		}
		if err := manager.validateTargetRuntimeConfig(normalized); err != nil {
			return nil, errors.Tag(err)
		}
		if err := manager.registerTarget(normalized); err != nil {
			return nil, errors.Tag(err)
		}
	}
	return manager, nil
}

// isNilInterface 识别接口中的 typed nil，避免构造期通过后在首次方法调用时 panic。
func isNilInterface(value any) bool {
	if value == nil {
		return true
	}
	ref := reflect.ValueOf(value)
	switch ref.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Ptr, reflect.Slice:
		return ref.IsNil()
	default:
		return false
	}
}

// validateLogicalTargetNamespace 拒绝 Target 预拼项目级前缀，避免逻辑 key 与物理 key 输入产生歧义。
func (m *Manager) validateLogicalTargetNamespace(target Target) error {
	if strings.HasPrefix(strings.TrimSpace(target.Key), m.keyPrefix) {
		return errors.Wrapf(ErrInvalidConfig, "缓存目标[%s]的Key必须是不含项目级前缀[%s]的逻辑key", target.Index, m.keyPrefix)
	}
	if strings.HasPrefix(strings.TrimSpace(target.KeyTitle), m.keyPrefix) {
		return errors.Wrapf(ErrInvalidConfig, "缓存目标[%s]的KeyTitle必须是不含项目级前缀[%s]的逻辑key", target.Index, m.keyPrefix)
	}
	return nil
}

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

// Items 返回缓存管理页展示的目标列表。
func (m *Manager) Items() []Item {
	items := make([]Item, 0, len(m.ordered))
	for _, target := range m.ordered {
		items = append(items, target.item())
	}
	return items
}

// IsFixedKey 判断 key 是否为固定内置缓存 key，模板和前缀型 key 不纳入固定 key。
func (m *Manager) IsFixedKey(key string) bool {
	key = m.withKeyPrefix(key)
	// 注册阶段已经将固定 key 与前缀目标分开，查询无需再次遍历和分类。
	_, ok := m.fixedKeys[key]
	return ok
}

// RefreshAll 刷新全部允许批量重建的缓存目标。
func (m *Manager) RefreshAll(ctx context.Context) error {
	_, _, err := m.RefreshAllWithSummary(ctx)
	return errors.Tag(err)
}

// RefreshAllDetailed 刷新全部允许批量重建的缓存目标，并逐项返回执行结果。
func (m *Manager) RefreshAllDetailed(ctx context.Context) []RefreshBatchResult {
	results, _, _ := m.RefreshAllWithSummary(ctx)
	return results
}

// RefreshAllWithSummary 按注册顺序返回结果，单项失败仍继续执行其余允许批量重建的目标。
func (m *Manager) RefreshAllWithSummary(ctx context.Context) ([]RefreshBatchResult, RefreshBatchSummary, error) {
	targets := make([]Target, 0, len(m.ordered))
	for _, target := range m.ordered {
		if !target.RefreshAll {
			continue
		}
		targets = append(targets, target)
	}
	results := make([]RefreshBatchResult, len(targets))
	group, groupCtx := errgroup.WithContext(ctx)
	// worker 完成一项后领取下一索引并独占原结果槽，慢 Loader 不阻塞其它目标的调度。
	var next atomic.Int64
	for range min(m.refreshConcurrency(), len(targets)) {
		group.Go(func() error {
			for {
				index := int(next.Add(1) - 1)
				if index >= len(targets) {
					return nil
				}
				target := targets[index]
				results[index] = RefreshBatchResult{
					Key:   target.Key,
					Error: m.refreshWithSingleflight(groupCtx, target, target.Key, nil, refreshOptions{requested: false}),
				}
			}
		})
	}
	_ = group.Wait()
	summary := SummarizeRefreshBatchResults(results)
	m.recordRefreshBatch(ctx, "all", summary)
	m.logInfoEvent("refresh_all_done", "", "", "result", refreshBatchResultLabel(summary), "total", summary.Total, "success", summary.Success, "failed", summary.Failed)
	if summary.HasError() {
		return results, summary, errors.Tag(&RefreshBatchError{Summary: summary})
	}
	return results, summary, nil
}

// RefreshByKey 根据 Redis key 刷新匹配的缓存目标。
func (m *Manager) RefreshByKey(ctx context.Context, key string, fields ...string) error {
	target, params, err := m.resolveForMutation(key, fields)
	if err != nil {
		return errors.Tag(err)
	}
	if err := m.validateFieldsRequest(target, params.Key, params.Fields); err != nil {
		return errors.Tag(err)
	}
	return m.refreshWithSingleflight(ctx, target, params.Key, params.Fields, refreshOptions{requested: true})
}

// RefreshByKeys 批量刷新多个缓存 key；同 key 会自动去重。
func (m *Manager) RefreshByKeys(ctx context.Context, keys []string) error {
	_, _, err := m.RefreshByKeysWithSummary(ctx, keys)
	return errors.Tag(err)
}

// RefreshByKeysDetailed 批量刷新多个缓存 key，并逐项返回执行结果。
func (m *Manager) RefreshByKeysDetailed(ctx context.Context, keys []string) []RefreshBatchResult {
	results, _, _ := m.RefreshByKeysWithSummary(ctx, keys)
	return results
}

// RefreshByKeysWithSummary 忽略空 key 并按首次出现顺序去重，逐项执行后汇总错误。
func (m *Manager) RefreshByKeysWithSummary(ctx context.Context, keys []string) ([]RefreshBatchResult, RefreshBatchSummary, error) {
	seen := make(map[string]struct{}, len(keys))
	uniqueKeys := make([]string, 0, len(keys))
	for _, key := range keys {
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		uniqueKeys = append(uniqueKeys, key)
	}
	results := make([]RefreshBatchResult, len(uniqueKeys))
	group, groupCtx := errgroup.WithContext(ctx)
	// 固定数量的 worker 按原索引独占结果槽，单项失败后继续领取。
	var next atomic.Int64
	for range min(m.refreshConcurrency(), len(uniqueKeys)) {
		group.Go(func() error {
			for {
				index := int(next.Add(1) - 1)
				if index >= len(uniqueKeys) {
					return nil
				}
				key := uniqueKeys[index]
				results[index] = RefreshBatchResult{
					Key:   key,
					Error: m.RefreshByKey(groupCtx, key),
				}
			}
		})
	}
	_ = group.Wait()
	summary := SummarizeRefreshBatchResults(results)
	m.recordRefreshBatch(ctx, "keys", summary)
	m.logInfoEvent("refresh_batch_done", "", "", "result", refreshBatchResultLabel(summary), "total", summary.Total, "success", summary.Success, "failed", summary.Failed)
	if summary.HasError() {
		return results, summary, errors.Tag(&RefreshBatchError{Summary: summary})
	}
	return results, summary, nil
}

// Get 将命中值解码到 dest，dest 为 nil 时只查询状态；空占位和未命中均返回 false。
func (m *Manager) Get(ctx context.Context, key string, dest any) (bool, error) {
	result, err := m.GetState(ctx, key, dest)
	if err != nil {
		return false, errors.Tag(err)
	}
	return result.State == LookupStateHit, nil
}

// GetState 从缓存读取指定 key，并返回命中、空值占位或未命中的明确状态。
func (m *Manager) GetState(ctx context.Context, key string, dest any) (LookupResult, error) {
	target, params, err := m.resolveForRead(key, nil)
	if err != nil {
		return LookupResult{}, errors.Tag(err)
	}
	result, err := m.lookup(ctx, target, params, dest)
	if err != nil {
		return LookupResult{}, errors.Tag(err)
	}
	m.recordLookupState(ctx, target.Index, result.State)
	return result, nil
}

// GetOrRefresh 先读取缓存；仅当真实未命中时触发刷新，命中空值占位时直接返回 empty。
func (m *Manager) GetOrRefresh(ctx context.Context, key string, dest any) (LookupResult, error) {
	return m.getOrRefresh(ctx, key, dest, LoadThroughOptions{})
}

// GetOrRefreshWithLoader 先读取缓存；miss 时使用本次传入的 Loader 回源、回填并返回最新结果。
func (m *Manager) GetOrRefreshWithLoader(ctx context.Context, key string, dest any, loader Loader) (LookupResult, error) {
	return m.GetOrRefreshWithOptions(ctx, key, dest, LoadThroughOptions{Loader: loader})
}

// GetOrRefreshWithOptions 先读取缓存；miss 时按本次 options 配置执行回源、回填并返回最新结果。
func (m *Manager) GetOrRefreshWithOptions(ctx context.Context, key string, dest any, options LoadThroughOptions) (LookupResult, error) {
	return m.getOrRefresh(ctx, key, dest, options)
}

// LoadThrough 提供更贴近业务侧语义的读穿缓存入口，内部复用 GetOrRefreshWithLoader。
func (m *Manager) LoadThrough(ctx context.Context, key string, dest any, loader Loader) (LookupResult, error) {
	return m.LoadThroughWithOptions(ctx, key, dest, LoadThroughOptions{Loader: loader})
}

// LoadThroughWithOptions 提供带可选参数的完整读穿缓存入口，适用于字段级局部刷新和临时覆盖 Loader。
func (m *Manager) LoadThroughWithOptions(ctx context.Context, key string, dest any, options LoadThroughOptions) (LookupResult, error) {
	return m.GetOrRefreshWithOptions(ctx, key, dest, options)
}

// LoadThroughBatch 批量执行读穿缓存；每个条目独立返回结果，单条失败不会中断整批处理。
func (m *Manager) LoadThroughBatch(ctx context.Context, items []LoadThroughItem) []LoadThroughBatchResult {
	return m.LoadThroughBatchWithBatchOptions(ctx, items, LoadThroughBatchOptions{})
}

// LoadThroughBatchWithBatchOptions 按输入顺序保留逐项结果，条目配置覆盖批次默认值且失败不取消其余项。
func (m *Manager) LoadThroughBatchWithBatchOptions(ctx context.Context, items []LoadThroughItem, options LoadThroughBatchOptions) []LoadThroughBatchResult {
	results := make([]LoadThroughBatchResult, len(items))
	if options.Concurrency < 0 || options.Concurrency > maxWorkerConcurrency {
		err := errors.Wrapf(ErrInvalidConfig, "批量读穿并发度必须在0到%d之间: %d", maxWorkerConcurrency, options.Concurrency)
		for index, item := range items {
			results[index] = LoadThroughBatchResult{Key: strings.TrimSpace(item.Key), Error: err}
		}
		return results
	}
	var group errgroup.Group
	// 有界 worker 复用原结果槽，原子领取保证每项只执行一次。
	var next atomic.Int64
	for range min(m.resolveBatchConcurrency(options.Concurrency), len(items)) {
		group.Go(func() error {
			for {
				index := int(next.Add(1) - 1)
				if index >= len(items) {
					return nil
				}
				item := items[index]
				key := strings.TrimSpace(item.Key)
				loadOptions := m.mergeBatchLoadThroughOptions(options.DefaultOptions, item.Options)
				// 取消由条目自身策略判断；不能在调度层跳过配置了 IgnoreCancel 的条目。
				result, err := m.LoadThroughWithOptions(ctx, key, item.Dest, loadOptions)
				results[index] = LoadThroughBatchResult{
					Key:          key,
					LookupResult: result,
					Error:        err,
				}
			}
		})
	}
	_ = group.Wait()
	return results
}

// LoadThroughBatchWithSummary 批量执行读穿缓存，并返回汇总信息与聚合错误，便于任务调度快速判定整批状态。
func (m *Manager) LoadThroughBatchWithSummary(ctx context.Context, items []LoadThroughItem) ([]LoadThroughBatchResult, LoadThroughBatchSummary, error) {
	return m.LoadThroughBatchWithSummaryOptions(ctx, items, LoadThroughBatchOptions{})
}

// LoadThroughBatchWithSummaryOptions 批量执行读穿缓存，并支持批次级默认参数、并发覆盖和汇总结果返回。
func (m *Manager) LoadThroughBatchWithSummaryOptions(ctx context.Context, items []LoadThroughItem, options LoadThroughBatchOptions) ([]LoadThroughBatchResult, LoadThroughBatchSummary, error) {
	results := m.LoadThroughBatchWithBatchOptions(ctx, items, options)
	summary := SummarizeLoadThroughBatchResults(results)
	if summary.HasError() {
		return results, summary, errors.Tag(&LoadThroughBatchError{Summary: summary})
	}
	return results, summary, nil
}

// DeleteByKey 删除指定 Redis key；前缀删除请使用 DeleteByPrefix。
func (m *Manager) DeleteByKey(ctx context.Context, key string) error {
	key = strings.TrimSpace(key)
	if key == "" {
		return nil
	}
	target, params, err := m.resolveForMutation(key, nil)
	if err != nil {
		return errors.Tag(err)
	}
	// params.Key 是 resolve 后的实际 Redis key，删除业务 key 与内部元信息必须使用同一个命名空间。
	key = params.Key
	return m.withExclusiveRefreshLock(ctx, target, key, nil, func(lockCtx context.Context, refreshGuard LockGuard) error {
		return m.withPrefixCommitLock(lockCtx, target, false, func(commitCtx context.Context, commitGuard LockGuard) error {
			guards := commitLockGuards(refreshGuard, commitGuard)
			if commitGuard.Key != "" {
				if err := m.writePrefixMemberDeleteEpoch(commitCtx, target, guards); err != nil {
					return errors.Tag(err)
				}
			}
			return m.deleteTargetKeys(
				commitCtx,
				guards,
				key,
				m.emptyKey(key),
				m.emptyCollectionKey(key),
				m.fieldsEmptyKey(key),
				m.refreshResultKey(key, nil, refreshOptions{requested: true}),
				m.refreshResultKey(key, nil, refreshOptions{requested: true, missTriggered: true}),
				m.refreshResultKey(key, nil, refreshOptions{requested: false}),
			)
		})
	})
}

// DeleteByPrefix 只接受已注册的完整物理前缀，删除前推进代际以阻止旧刷新写回。
func (m *Manager) DeleteByPrefix(ctx context.Context, prefix string) error {
	prefix = strings.TrimSpace(prefix)
	if prefix == "" {
		return nil
	}
	if err := m.requireKeyPrefix(prefix); err != nil {
		return errors.Tag(err)
	}
	target, err := m.resolvePrefixTarget(prefix)
	if err != nil {
		return errors.Tag(err)
	}
	if err := m.validateStrongPrefixOperation(ctx, target); err != nil {
		return errors.Tag(err)
	}
	return m.withPrefixCommitLock(ctx, target, false, func(lockCtx context.Context, guard LockGuard) error {
		guards := []LockGuard{guard}
		if err := m.writePrefixDeleteEpoch(lockCtx, target, guards); err != nil {
			return errors.Tag(err)
		}
		return m.deleteByPrefixUnlocked(lockCtx, target, guards)
	})
}

// deleteByPrefixUnlocked 执行前缀删除本体；调用方负责处理外部删除与刷新之间的互斥和代际标记。
func (m *Manager) deleteByPrefixUnlocked(ctx context.Context, target Target, guards []LockGuard) error {
	// indexed=false 说明没有可信索引，是否继续扫描由 allowScanFallback 决定。
	indexCount, indexed, indexErr := m.deletePrefixByIndex(ctx, target, guards)
	if indexErr != nil {
		return errors.Tag(indexErr)
	}
	if indexed {
		m.recordPrefixDelete(ctx, target.Index, target.Key, indexCount)
		return nil
	}
	if !m.allowScanFallback {
		return errors.Wrapf(ErrScanFallbackDisabled, "缓存前缀[%s]索引未就绪", target.Key)
	}
	m.recordScanFallback(ctx, target.Index, target.Key)
	m.logWarnEvent("prefix_scan_fallback", target.Index, target.Key)
	// patterns 覆盖业务缓存 key 与 tablecache 内部元信息 key，并对 Redis glob 字符做字面量转义。
	patterns := m.prefixDeletePatterns(target)
	// 索引尾部验信失败前可能已删除部分 key；整次成功后合并索引与 SCAN 的实际数量。
	totalCount, deleteErr := m.deletePrefixPatterns(ctx, patterns, guards)
	if deleteErr != nil {
		return errors.Tag(deleteErr)
	}
	m.recordPrefixDelete(ctx, target.Index, target.Key, indexCount+totalCount)
	return nil
}

// deletePrefixPatterns 汇总成功 pattern 的删除量，失败 pattern 可能已部分删除。
func (m *Manager) deletePrefixPatterns(ctx context.Context, patterns []string, guards []LockGuard) (int64, error) {
	store, ok := m.store.(GuardedPatternStore)
	if !ok {
		return 0, errors.Wrapf(ErrPrefixDeleteUnsupported, "Store不支持带锁校验的前缀删除")
	}
	concurrency := m.prefixDeleteConcurrencyValue()
	// 默认串行扫描，避免一次前缀删除同时占用多组 Redis 扫描资源。
	if concurrency <= 1 || len(patterns) <= 1 {
		var totalCount int64
		for _, pattern := range patterns {
			count, err := store.DeletePatternGuarded(ctx, pattern, m.scanCount, guards)
			if err != nil {
				return totalCount, errors.Wrapf(err, "删除前缀缓存pattern[%s]失败", pattern)
			}
			totalCount += count
		}
		return totalCount, nil
	}
	// 并行扫描只累计成功返回的删除量。
	var totalCount atomic.Int64
	// 首个扫描失败即取消其余扫描，避免故障期间继续施压 Redis。
	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(min(concurrency, len(patterns)))
	for _, pattern := range patterns {
		group.Go(func() error {
			count, err := store.DeletePatternGuarded(groupCtx, pattern, m.scanCount, guards)
			if err != nil {
				return errors.Wrapf(err, "删除前缀缓存pattern[%s]失败", pattern)
			}
			totalCount.Add(count)
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return totalCount.Load(), errors.Tag(err)
	}
	return totalCount.Load(), nil
}

// prefixDeleteConcurrencyValue 返回 DeleteByPrefix 的安全并发度，避免非法配置导致 errgroup SetLimit panic。
func (m *Manager) prefixDeleteConcurrencyValue() int {
	if m.prefixDeleteConcurrency <= 0 {
		return defaultPrefixDeleteConcurrency
	}
	return min(m.prefixDeleteConcurrency, maxWorkerConcurrency)
}

// deletePrefixByIndex 在索引可信时按前缀 key 索引删除，避免 Redis keyspace 特别大时执行全库 SCAN。
func (m *Manager) deletePrefixByIndex(ctx context.Context, target Target, guards []LockGuard) (int64, bool, error) {
	store, ok := m.prefixIndexStore()
	if !ok || !m.isPrefixTarget(target) {
		return 0, false, nil
	}
	// ready 只表明曾完成全量刷新；索引入口存在后，Store 仍须验证成员完整性。
	readyKey := m.prefixIndexReadyKey(target)
	indexKey := m.prefixIndexKey(target)
	existsMap, err := m.store.ExistsMulti(ctx, readyKey, indexKey)
	if err != nil {
		return 0, false, errors.Tag(err)
	}
	if !existsMap[readyKey] {
		return 0, false, nil
	}
	if !existsMap[indexKey] {
		if err := m.applyStoreMutation(ctx, StoreMutation{Guards: guards, DeleteKeys: []string{readyKey}}); err != nil {
			return 0, false, errors.Tag(err)
		}
		return 0, false, nil
	}
	// 前缀提交锁覆盖遍历和尾部验信；Store 只计实际删除数，失败也可能已删除部分 key。
	count, err := store.DeletePrefixIndexKeys(ctx, indexKey, m.scanCount, guards)
	if err != nil {
		if errors.Is(err, ErrPrefixIndexUntrusted) {
			if deleteErr := m.applyStoreMutation(ctx, StoreMutation{Guards: guards, DeleteKeys: []string{readyKey}}); deleteErr != nil {
				return 0, false, errors.Tag(deleteErr)
			}
			return count, false, nil
		}
		return count, true, errors.Wrapf(err, "按前缀索引删除缓存失败 index=%s", target.Index)
	}
	return count, true, nil
}

// deleteTargetKeys 删除业务或元信息 key 时保留索引登记，避免覆盖并发写入的登记。
func (m *Manager) deleteTargetKeys(ctx context.Context, guards []LockGuard, keys ...string) error {
	cleanKeys := cleanRedisKeys(keys)
	if len(cleanKeys) == 0 {
		return nil
	}
	mutation := StoreMutation{
		Guards:     guards,
		DeleteKeys: cleanKeys,
	}
	return m.applyStoreMutation(ctx, mutation)
}

// applyStoreMutation 通过 Store 的故障安全批量契约提交变更。
func (m *Manager) applyStoreMutation(ctx context.Context, mutation StoreMutation) error {
	return errors.Tag(m.store.ApplyMutation(ctx, mutation))
}

// prefixIndexMutation 构造当前目标的索引成员变更；索引关闭、固定目标或空成员时返回 false。
func (m *Manager) prefixIndexMutation(target Target, keys []string, ttl time.Duration) (PrefixIndexMutation, bool) {
	if !m.prefixKeyIndex || !m.allowsPrefixMutation(target) {
		return PrefixIndexMutation{}, false
	}
	cleanKeys := cleanRedisKeys(keys)
	if len(cleanKeys) == 0 {
		return PrefixIndexMutation{}, false
	}
	return PrefixIndexMutation{
		IndexKey: m.prefixIndexKey(target),
		TTL:      ttl,
		Keys:     cleanKeys,
	}, true
}

// markPrefixIndexReady 写入全量刷新完成标记，删除前仍由 Store 验证索引完整性。
func (m *Manager) markPrefixIndexReady(ctx context.Context, target Target, key string, guards []LockGuard) error {
	if !m.prefixKeyIndex || !m.isPrefixTarget(target) || key != target.Key {
		return nil
	}
	if _, ok := m.prefixIndexStore(); !ok {
		return nil
	}
	return m.applyStoreMutation(ctx, StoreMutation{
		Guards: guards,
		WriteEntries: []Entry{{
			Key:   m.prefixIndexReadyKey(target),
			Type:  TypeString,
			Value: time.Now().Format(time.RFC3339Nano),
			TTL:   m.prefixKeyIndexTTL,
		}},
	})
}

// prefixIndexStore 返回可选索引能力；关闭索引或 Store 未实现时返回 false。
func (m *Manager) prefixIndexStore() (PrefixIndexStore, bool) {
	if !m.prefixKeyIndex || m.store == nil {
		return nil, false
	}
	store, ok := m.store.(PrefixIndexStore)
	return store, ok
}

// isPrefixTarget 判断目标是否为前缀型缓存目标；只有前缀目标才需要维护 key 索引。
func (m *Manager) isPrefixTarget(target Target) bool {
	return strings.HasSuffix(target.Key, ":")
}

// allowsPrefixMutation 判断当前目标是否存在合法的跨 key 前缀写删路径。
func (m *Manager) allowsPrefixMutation(target Target) bool {
	if !m.isPrefixTarget(target) {
		return false
	}
	if topology, ok := m.store.(PrefixMutationTopologyStore); ok {
		return topology.AllowsPrefixMutation(target.Key)
	}
	return true
}

// validateStrongPrefixOperation 在 Loader 或任何前缀写删前确认 Store 明确开放强前缀能力。
func (m *Manager) validateStrongPrefixOperation(ctx context.Context, target Target) error {
	if validator, ok := m.store.(PrefixMutationValidator); ok {
		if err := validator.ValidatePrefixMutation(ctx, target.Key); err != nil {
			return errors.Tag(err)
		}
	}
	if topology, ok := m.store.(PrefixMutationTopologyStore); ok && !topology.AllowsPrefixMutation(target.Key) {
		return errors.Wrapf(ErrRedisTopologyUnsupported, "Store不允许缓存前缀[%s]执行强一致全量操作", target.Key)
	}
	return nil
}

// prefixIndexKey 返回前缀索引入口，RedisStore 将其用作 manifest 并派生活跃位图及成员分片。
func (m *Manager) prefixIndexKey(target Target) string {
	if hasRedisClusterHashTag(target.Key) {
		return tablecacheMetaKey("pidx", target.Key)
	}
	return metaKeyRoot + ":pidx:" + target.Key
}

// prefixIndexReadyKey 使用独立角色前缀，避免 manifest 与另一命名空间的完成标记重名。
func (m *Manager) prefixIndexReadyKey(target Target) string {
	if hasRedisClusterHashTag(target.Key) {
		return tablecacheMetaKey("pidx_ready", target.Key)
	}
	return metaKeyRoot + ":pidx_ready:" + target.Key
}

// getOrRefresh 仅对物理 key 的真实 miss 回源，逻辑 key 保持只读语义。
func (m *Manager) getOrRefresh(ctx context.Context, key string, dest any, options LoadThroughOptions) (LookupResult, error) {
	target, params, err := m.resolveForRead(key, options.Fields)
	if err != nil {
		return LookupResult{}, errors.Tag(err)
	}
	if err := m.validateLoadThroughOptions(target, options); err != nil {
		return LookupResult{}, errors.Tag(err)
	}
	effectiveTarget := m.mergeLoadThroughTarget(target, options)
	lookupTarget := target
	// 本次禁止写空占位时仍识别注册配置允许的旧占位，避免重复回源。
	lookupTarget.AllowEmptyMarker = target.AllowEmptyMarker || effectiveTarget.AllowEmptyMarker
	if err := m.validateFieldsRequest(lookupTarget, params.Key, params.Fields); err != nil {
		return LookupResult{}, errors.Tag(err)
	}
	refreshOptions := refreshOptions{
		requested:     true,
		missTriggered: true,
		lookupTarget:  lookupTarget,
		contextPolicy: options.ContextPolicy,
	}
	isolatedFlight := hasLoadThroughOverride(options)
	var result LookupResult
	if !effectiveTarget.AllowEmptyMarker && !isolatedFlight {
		// 只有共享空结果的读穿需要初读代际；其余命中路径不构造未使用的元信息 key。
		resultKey := m.refreshResultKey(params.Key, params.Fields, refreshOptions)
		result, refreshOptions.observedResult, refreshOptions.observedResultReady, err = m.lookupRefreshSnapshot(ctx, lookupTarget, params, dest, resultKey)
	} else {
		result, err = m.lookup(ctx, lookupTarget, params, dest)
	}
	if err != nil {
		return LookupResult{}, errors.Tag(err)
	}
	if result.State != LookupStateMiss {
		m.recordLookupState(ctx, lookupTarget.Index, result.State)
		return result, nil
	}
	if err := m.requireKeyPrefix(key); err != nil {
		// 逻辑 key 可读取命中值，但不能通过读穿隐式获得写入权限。
		m.recordLookupState(ctx, lookupTarget.Index, result.State)
		return result, nil
	}
	if isolatedFlight {
		refreshOptions.flightToken = newLockValue()
	}
	// 取消后调用可先于后台 flight 返回；异步刷新不能继续持有调用方可复用的策略指针。
	if options.ContextPolicy != nil {
		refreshOptions.contextPolicy = RebuildPolicy(*options.ContextPolicy)
	}
	m.recordLookupRefreshTriggered(ctx, effectiveTarget.Index)
	if err := m.refreshWithSingleflight(ctx, effectiveTarget, params.Key, params.Fields, refreshOptions); err != nil {
		return LookupResult{}, errors.Tag(err)
	}
	readbackCtx, cancelReadback := m.buildReadbackContext(ctx, options.ContextPolicy)
	defer cancelReadback()
	refreshedResult, err := m.lookup(readbackCtx, lookupTarget, params, dest)
	if err != nil {
		return LookupResult{}, errors.Tag(err)
	}
	refreshedResult.Refreshed = true
	m.recordLookupState(ctx, lookupTarget.Index, refreshedResult.State)
	return refreshedResult, nil
}

// mergeLoadThroughTarget 合并单次读穿调用参数，避免直接修改已注册目标配置。
func (m *Manager) mergeLoadThroughTarget(target Target, options LoadThroughOptions) Target {
	if options.Loader != nil {
		target.Loader = options.Loader
	}
	if options.LoaderTimeout > 0 {
		target.LoaderTimeout = options.LoaderTimeout
	}
	if options.AllowEmptyMarker != nil {
		target.AllowEmptyMarker = *options.AllowEmptyMarker
	}
	return target
}

// mergeBatchLoadThroughOptions 只用条目中显式设置的值覆盖批次默认值，空 Fields 继承默认字段。
func (m *Manager) mergeBatchLoadThroughOptions(defaultOptions LoadThroughOptions, itemOptions LoadThroughOptions) LoadThroughOptions {
	merged := defaultOptions
	if len(itemOptions.Fields) > 0 {
		merged.Fields = itemOptions.Fields
	}
	if itemOptions.Loader != nil {
		merged.Loader = itemOptions.Loader
	}
	if itemOptions.LoaderTimeout != 0 {
		merged.LoaderTimeout = itemOptions.LoaderTimeout
	}
	if itemOptions.AllowEmptyMarker != nil {
		merged.AllowEmptyMarker = itemOptions.AllowEmptyMarker
	}
	if itemOptions.ContextPolicy != nil {
		merged.ContextPolicy = itemOptions.ContextPolicy
	}
	return merged
}

// refreshWithSingleflight 合并同语义刷新，waiter 取消只退出自身等待，不终止 leader。
func (m *Manager) refreshWithSingleflight(ctx context.Context, target Target, key string, fields []string, options refreshOptions) error {
	flightKey := "refresh:" + m.refreshRequestName(key, fields, options)
	waitCtx := ctx
	if m.effectiveRebuildContextPolicy(options.contextPolicy) == RebuildContextIgnoreCancel {
		waitCtx = context.WithoutCancel(ctx)
	}
	for {
		result := m.group.DoChan(flightKey, func() (any, error) {
			err := m.refreshTarget(waitCtx, target, key, fields, options)
			// 独立返回 leader 的调用方取消状态，避免把 Loader 自身超时当成可重试取消。
			return waitCtx.Err(), err
		})
		select {
		case <-waitCtx.Done():
			return errors.Tag(waitCtx.Err())
		case response := <-result:
			if response.Err == nil {
				return nil
			}
			// leader 被自己的 ctx 取消时，仍存活的 waiter 重开一轮，避免首调用者污染同 key 请求。
			leaderContextErr, _ := response.Val.(error)
			if waitCtx.Err() == nil && leaderContextErr != nil && (errors.Is(response.Err, context.Canceled) || errors.Is(response.Err, context.DeadlineExceeded)) {
				continue
			}
			return errors.Tag(response.Err)
		}
	}
}

// refreshTarget 在锁保护下回源并写入缓存，避免热点缓存击穿。
func (m *Manager) refreshTarget(ctx context.Context, target Target, key string, fields []string, options refreshOptions) error {
	startedAt := time.Now()
	metricResult := "error"
	defer func() {
		m.recordRefresh(ctx, target.Index, metricResult, time.Since(startedAt))
	}()
	if target.Loader == nil {
		return errors.Tag(ErrLoaderRequired)
	}
	if err := m.validateFieldsRequest(target, key, fields); err != nil {
		return errors.Tag(err)
	}
	refreshCtx, cancelRefresh := m.buildRefreshContext(ctx, target, options.contextPolicy)
	defer cancelRefresh()
	if strings.HasSuffix(target.Key, ":") && key == target.Key {
		if _, ok := m.store.(PrefixReplaceStore); !ok {
			return errors.Wrapf(ErrPrefixReplaceUnsupported, "缓存目标[%s]的Store不支持安全前缀替换", target.Index)
		}
		if err := m.validateStrongPrefixOperation(refreshCtx, target); err != nil {
			return errors.Tag(err)
		}
	}
	resultKey := m.refreshResultKey(key, fields, options)
	for {
		if err := refreshCtx.Err(); err != nil {
			return errors.Tag(err)
		}
		lockName, lockKey, lockValue, observedOwner, locked, err := m.acquireRefreshLock(refreshCtx, key)
		if err != nil {
			return errors.Tag(err)
		}
		if !locked {
			m.recordLockFailed(ctx, target.Index)
			outcome, waitErr := m.waitRebuilt(refreshCtx, target, key, lockName, resultKey, observedOwner)
			if waitErr != nil {
				metricResult = "wait_error"
				return errors.Tag(waitErr)
			}
			if outcome == waitRebuildReady {
				metricResult = "wait_success"
				return nil
			}
			if err := waitWithContext(refreshCtx, m.waitDelay(target, 0)); err != nil {
				return errors.Tag(err)
			}
			continue
		}
		err = m.executeRefreshWithLock(ctx, refreshCtx, target, key, fields, options, LockGuard{Key: lockKey, Owner: lockValue}, resultKey)
		if errors.Is(err, errPrefixRefreshBusy) {
			m.recordPrefixRetry(ctx, target.Index)
			m.logInfoEvent("prefix_retry", target.Index, key, "lock_name", lockName)
			// 重试前等待，避免代际持续变化时反复抢锁并立即回源。
			if err := waitWithContext(refreshCtx, m.waitDelay(target, 0)); err != nil {
				return errors.Tag(err)
			}
			continue
		}
		if errors.Is(err, ErrRefreshLockLost) {
			metricResult = "lock_lost"
			m.logWarnEvent("lock_lost", target.Index, key, "lock_name", lockName, "err", err)
		}
		if errors.Is(err, ErrRefreshInvalidated) {
			metricResult = "invalidated"
			m.logWarnEvent("refresh_invalidated", target.Index, key, "lock_name", lockName, "err", err)
		}
		if err != nil {
			return errors.Tag(err)
		}
		metricResult = "success"
		return nil
	}
}

// buildRefreshContext 为一轮 flight 设置锁等待和重试预算，IgnoreCancel 不移除内部截止时间。
func (m *Manager) buildRefreshContext(ctx context.Context, target Target, override *RebuildContextPolicy) (context.Context, context.CancelFunc) {
	baseCtx := ctx
	if m.effectiveRebuildContextPolicy(override) == RebuildContextIgnoreCancel {
		baseCtx = context.WithoutCancel(ctx)
	}
	return context.WithTimeout(baseCtx, m.refreshOperationTimeout(target))
}

// acquireRefreshLock 返回锁域、锁 key、候选 owner 和原子获取时观察到的 owner，供竞争失败者等待。
func (m *Manager) acquireRefreshLock(ctx context.Context, key string) (string, string, string, string, bool, error) {
	lockName := key
	lockKey := m.lockKey(lockName)
	lockValue := newLockValue()
	locked, owner, err := m.store.AcquireRefreshLock(ctx, lockKey, lockValue, m.lockTTL)
	return lockName, lockKey, lockValue, owner, locked, errors.Tag(err)
}

// withExclusiveRefreshLock 在与刷新相同的锁域内执行显式删除，避免删除与旧刷新写回交错。
func (m *Manager) withExclusiveRefreshLock(ctx context.Context, target Target, key string, onWait func(), run func(lockCtx context.Context, guard LockGuard) error) (retErr error) {
	_, waitTimes := m.waitPolicy(target)
	var lastErr error
	var lastLockName string
	waitRecorded := false
	for i := 0; i < waitTimes; i++ {
		lockName, lockKey, lockValue, _, locked, err := m.acquireRefreshLock(ctx, key)
		if err != nil {
			return errors.Tag(err)
		}
		if locked {
			lockCtx, cancelCause := context.WithCancelCause(ctx)
			defer cancelCause(nil)
			stopRenew := m.startLockRenew(lockCtx, lockKey, lockValue, cancelCause)
			defer m.releaseRefreshLock(ctx, lockKey, lockValue, stopRenew)
			defer func() { retErr = preserveRefreshLockCause(lockCtx, retErr) }()
			if err := run(lockCtx, LockGuard{Key: lockKey, Owner: lockValue}); err != nil {
				return errors.Tag(err)
			}
			return nil
		}
		lastErr = ErrWaitRebuildTimeout
		lastLockName = lockName
		if !waitRecorded && onWait != nil {
			waitRecorded = true
			onWait()
		}
		if i+1 >= waitTimes {
			break
		}
		if err := waitWithContext(ctx, m.waitDelay(target, i)); err != nil {
			return errors.Tag(err)
		}
	}
	if lastErr != nil {
		m.recordWaitTimeout(ctx, target.Index)
		return errors.Wrapf(lastErr, "缓存锁[%s]等待互斥删除超时", lastLockName)
	}
	return nil
}

// withPrefixCommitLock 串行化前缀代际检查、业务和完成标记的索引提交；Loader 在锁外保留成员回源并发。
func (m *Manager) withPrefixCommitLock(ctx context.Context, target Target, recordWait bool, run func(commitCtx context.Context, guard LockGuard) error) error {
	if !m.allowsPrefixMutation(target) {
		return run(ctx, LockGuard{})
	}
	if !hasRedisClusterHashTag(target.Key) {
		if validator, ok := m.store.(PrefixMutationValidator); ok {
			if err := validator.ValidatePrefixMutation(ctx, target.Key); err != nil {
				if errors.Is(err, ErrDistributedPrefixHashTagRequired) {
					return run(ctx, LockGuard{})
				}
				return errors.Tag(err)
			}
		}
	}
	var onWait func()
	if recordWait {
		onWait = func() {
			m.recordPrefixWait(ctx, target.Index)
			m.logInfoEvent("prefix_wait", target.Index, target.Key, "prefix", target.Key)
		}
	}
	return m.withExclusiveRefreshLock(ctx, target, m.prefixCommitLockName(target), onWait, func(commitCtx context.Context, guard LockGuard) error {
		// 关闭索引的写入无法完整登记，须先撤销其它实例可能复用的旧可信标记。
		if !m.prefixKeyIndex {
			if err := m.applyStoreMutation(commitCtx, StoreMutation{Guards: []LockGuard{guard}, DeleteKeys: []string{m.prefixIndexReadyKey(target)}}); err != nil {
				return errors.Tag(err)
			}
		}
		return run(commitCtx, guard)
	})
}

// executeRefreshWithLock 持有刷新锁回源，提交时再校验前缀代际和全部锁 owner。
func (m *Manager) executeRefreshWithLock(ctx context.Context, refreshCtx context.Context, target Target, key string, fields []string, options refreshOptions, refreshGuard LockGuard, resultKey string) (retErr error) {
	rebuildCtx, cancelCause := context.WithCancelCause(refreshCtx)
	defer cancelCause(nil)
	stopRenew := m.startLockRenew(rebuildCtx, refreshGuard.Key, refreshGuard.Owner, cancelCause)
	defer m.releaseRefreshLock(ctx, refreshGuard.Key, refreshGuard.Owner, stopRenew)
	defer func() { retErr = preserveRefreshLockCause(rebuildCtx, retErr) }()
	if options.missTriggered {
		if resultKey != "" {
			currentResult, currentReady, err := m.readStringValue(rebuildCtx, resultKey)
			if err != nil {
				return errors.Tag(err)
			}
			if currentReady && (!options.observedResultReady || currentResult != options.observedResult) {
				// 初读后已有同语义刷新完成，即使成功结果为空也复用该轮结果。
				m.markReusedRefreshResult(rebuildCtx, target, key, resultKey, refreshGuard, func(commitCtx context.Context) (bool, error) {
					latestResult, ready, err := m.readStringValue(commitCtx, resultKey)
					return ready && latestResult == currentResult, err
				})
				return nil
			}
		}
		result, err := m.lookupWithoutMetrics(rebuildCtx, options.lookupTarget, m.loadParams(options.lookupTarget, key, fields))
		if err != nil {
			return errors.Tag(err)
		}
		if result.State != LookupStateMiss {
			if resultKey == "" {
				return nil
			}
			m.markReusedRefreshResult(rebuildCtx, target, key, resultKey, refreshGuard, func(commitCtx context.Context) (bool, error) {
				latest, err := m.lookupWithoutMetrics(commitCtx, options.lookupTarget, m.loadParams(options.lookupTarget, key, fields))
				return latest.State != LookupStateMiss, err
			})
			return nil
		}
	}
	if err := m.clearRefreshResult(rebuildCtx, resultKey, []LockGuard{refreshGuard}); err != nil {
		return errors.Tag(err)
	}
	epochs, err := m.prepareRefreshSnapshot(rebuildCtx, target, key, refreshGuard)
	if err != nil {
		return errors.Tag(err)
	}
	entries, writeEmptyMarker, err := m.loadRefreshEntries(ctx, rebuildCtx, target, key, fields, options)
	if err != nil {
		return errors.Tag(err)
	}
	recordCommitWait := strings.HasSuffix(target.Key, ":") && key != target.Key
	return m.withPrefixCommitLock(rebuildCtx, target, recordCommitWait, func(commitCtx context.Context, commitGuard LockGuard) error {
		guards := commitLockGuards(refreshGuard, commitGuard)
		if err := m.validateRefreshEpochs(commitCtx, target, key, epochs); err != nil {
			return errors.Tag(err)
		}
		if err := m.ensureRefreshLockOwned(commitCtx, refreshGuard.Key, refreshGuard.Owner); err != nil {
			return errors.Tag(err)
		}
		if strings.HasSuffix(target.Key, ":") && key == target.Key {
			if _, err := m.advancePrefixEpoch(commitCtx, target, guards); err != nil {
				return errors.Tag(err)
			}
			if err := m.replacePrefixEntries(commitCtx, target, entries, guards); err != nil {
				return errors.Tag(err)
			}
		} else {
			if writeEmptyMarker {
				if err := m.writeRefreshEmptyMarker(commitCtx, target, key, fields, guards); err != nil {
					return errors.Tag(err)
				}
				m.recordEmptyMarkerWrite(ctx, target.Index)
			} else if len(fields) > 0 && len(entries) == 0 {
				// 未写负缓存的空结果也须删除旧字段，保留请求范围外的 Hash 内容。
				store := m.store.(HashFieldsStore)
				if err := store.DeleteHashFields(commitCtx, guards, key, m.fieldsEmptyKey(key), fields); err != nil {
					return errors.Tag(err)
				}
			}
			if err := m.writeRefreshEntries(ctx, commitCtx, target, entries, guards); err != nil {
				return errors.Tag(err)
			}
		}
		return m.finalizeRefreshState(ctx, commitCtx, target, key, entries, writeEmptyMarker, fields, resultKey, refreshGuard.Owner, guards)
	})
}

// commitLockGuards 返回当前真实提交必须同时持有的锁 owner。
func commitLockGuards(refreshGuard LockGuard, commitGuard LockGuard) []LockGuard {
	guards := make([]LockGuard, 0, 2)
	if refreshGuard.Key != "" && refreshGuard.Owner != "" {
		guards = append(guards, refreshGuard)
	}
	if commitGuard.Key != "" && commitGuard.Owner != "" {
		guards = append(guards, commitGuard)
	}
	return guards
}

// preserveRefreshLockCause 在清理上下文前补回因失锁触发的取消原因。
func preserveRefreshLockCause(ctx context.Context, err error) error {
	// 仅为取消补充被掩盖的失锁原因，保留其它执行结果。
	if !errors.Is(err, context.Canceled) || errors.Is(err, ErrRefreshLockLost) {
		return err
	}
	if cause := context.Cause(ctx); errors.Is(cause, ErrRefreshLockLost) {
		return errors.Join(err, cause)
	}
	return err
}

// ensureRefreshLockOwned 提前探测锁丢失；探测后的竞态仍由每次 Store 提交中的 guard 阻断。
func (m *Manager) ensureRefreshLockOwned(ctx context.Context, lockKey string, lockValue string) error {
	ok, err := m.store.RefreshLock(ctx, lockKey, lockValue, m.lockTTL)
	if err != nil {
		return errors.Wrapf(errors.Join(ErrRefreshLockLost, err), "缓存锁[%s]owner复核失败", lockKey)
	}
	if !ok {
		return errors.Wrapf(ErrRefreshLockLost, "缓存锁[%s]owner复核失败: owner_mismatch", lockKey)
	}
	return nil
}

// releaseRefreshLock 用独立的 500ms 预算同步释放锁，失败交由租约过期且不覆盖刷新结果。
func (m *Manager) releaseRefreshLock(ctx context.Context, lockKey string, lockValue string, stopRenew func()) {
	stopRenew()
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 500*time.Millisecond)
	defer cancel()
	_, _ = m.store.ReleaseLock(releaseCtx, lockKey, lockValue)
}

// loadRefreshEntries 返回校验后的条目及是否需要写空占位，此阶段不修改业务缓存。
func (m *Manager) loadRefreshEntries(ctx context.Context, rebuildCtx context.Context, target Target, key string, fields []string, options refreshOptions) ([]Entry, bool, error) {
	params := m.loadParams(target, key, fields)
	writeEmptyMarker := false
	entries, err := m.loadEntries(rebuildCtx, target, params)
	if err != nil {
		if cause := context.Cause(rebuildCtx); cause != nil {
			return nil, false, cause
		}
		if !errors.Is(err, ErrNotFound) {
			m.recordLoaderError(ctx, target.Index, err)
			return nil, false, errors.Tag(err)
		}
		entries = nil
	}
	fullPrefix := strings.HasSuffix(target.Key, ":") && key == target.Key
	// 空全量快照由前缀替换清理，不能给前缀根生成业务空值占位。
	if len(entries) == 0 && target.AllowEmptyMarker && options.requested && !fullPrefix {
		writeEmptyMarker = true
	}
	entries, err = m.normalizeRefreshEntries(target, key, fields, entries)
	if err != nil {
		return nil, false, errors.Tag(err)
	}
	return entries, writeEmptyMarker, nil
}

// writeRefreshEntries 提交已完成本地校验的刷新结果。
func (m *Manager) writeRefreshEntries(ctx context.Context, rebuildCtx context.Context, target Target, entries []Entry, guards []LockGuard) error {
	if len(entries) == 0 {
		return nil
	}
	// Redis 不保存零成员集合，需用独立占位保留“命中空集合”语义。
	normalEntries := make([]Entry, 0, len(entries))
	emptyCollectionEntries := make([]Entry, 0, len(entries))
	for _, entry := range entries {
		if isEmptyCollectionEntry(entry) {
			emptyCollectionEntries = append(emptyCollectionEntries, entry)
		} else {
			normalEntries = append(normalEntries, entry)
		}
	}
	for _, entry := range emptyCollectionEntries {
		if err := m.writeEmptyCollectionMarker(rebuildCtx, target, entry, guards); err != nil {
			return errors.Tag(err)
		}
	}
	// 同次变更先登记业务 key，再写值并清除旧占位；写入失败可以留下冗余登记，不能漏记。
	cleanupKeys := make([]string, 0, len(normalEntries)*2)
	addIndexKeys := make([]string, 0, len(normalEntries))
	for _, entry := range normalEntries {
		addIndexKeys = append(addIndexKeys, entry.Key)
		cleanupKeys = append(cleanupKeys, m.emptyKey(entry.Key), m.emptyCollectionKey(entry.Key))
		if target.Type == TypeHash {
			// 任一正向 Hash 写回都撤销该 key 的全部字段负缓存，避免重叠字段组合继续误报空值。
			cleanupKeys = append(cleanupKeys, m.fieldsEmptyKey(entry.Key))
		}
	}
	if len(normalEntries) > 0 {
		mutation := StoreMutation{
			Guards:       guards,
			DeleteKeys:   cleanupKeys,
			WriteEntries: normalEntries,
		}
		if indexMutation, ok := m.prefixIndexMutation(target, addIndexKeys, m.prefixKeyIndexTTL); ok {
			mutation.AddIndex = append(mutation.AddIndex, indexMutation)
		}
		if err := m.applyStoreMutation(rebuildCtx, mutation); err != nil {
			return errors.Tag(err)
		}
	}
	m.recordRefreshEntryCount(ctx, target.Index, len(entries))
	return nil
}

// finalizeRefreshState 在业务变更成功后发布本轮完成状态。
func (m *Manager) finalizeRefreshState(ctx context.Context, rebuildCtx context.Context, target Target, key string, entries []Entry, writeEmptyMarker bool, fields []string, resultKey string, lockValue string, guards []LockGuard) error {
	fullPrefix := strings.HasSuffix(target.Key, ":") && key == target.Key
	// 整 key 空结果未写占位时仍须清除旧值，避免旧缓存继续命中。
	if len(fields) == 0 && len(entries) == 0 && !writeEmptyMarker && !fullPrefix {
		if err := m.deleteRefreshedKey(rebuildCtx, target, key, guards); err != nil {
			return errors.Tag(err)
		}
	}
	if err := m.markPrefixIndexReady(rebuildCtx, target, key, guards); err != nil {
		return errors.Tag(err)
	}
	// 成功但不落持久空值 marker 时也发布短完成标记，避免跨实例 waiter 依次重跑同一轮 Loader。
	m.markRefreshResult(rebuildCtx, target, resultKey, lockValue, guards)
	if len(entries) == 0 && !fullPrefix {
		m.recordRefreshEntryCount(ctx, target.Index, 0)
	}
	return nil
}

// clearRefreshResult 清除本次语义范围内的旧完成标记，避免 waiter 接受上一轮 owner。
func (m *Manager) clearRefreshResult(ctx context.Context, resultKey string, guards []LockGuard) error {
	if resultKey == "" {
		return nil
	}
	return m.deleteTargetKeys(ctx, guards, resultKey)
}

// markReusedRefreshResult 防止删除前的复用依据被发布给删除后的 waiter。
func (m *Manager) markReusedRefreshResult(ctx context.Context, target Target, key string, resultKey string, refreshGuard LockGuard, stillReusable func(context.Context) (bool, error)) {
	// 已有结果不随调用方取消撤销，抢锁和发布共用 500ms 预算。
	resultCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 500*time.Millisecond)
	defer cancel()
	err := m.withPrefixCommitLock(resultCtx, target, key != target.Key, func(commitCtx context.Context, commitGuard LockGuard) error {
		// 固定 key 的刷新锁已排除并发删除；前缀删除只持提交锁，必须在取得该锁后重读证据。
		if commitGuard.Key != "" {
			reusable, err := stillReusable(commitCtx)
			if err != nil || !reusable {
				return err
			}
		}
		return m.markRebuildResult(commitCtx, target, resultKey, refreshGuard.Owner, commitLockGuards(refreshGuard, commitGuard))
	})
	if err != nil {
		// 附属标记失败不撤销可读结果，也不能绕过提交锁补写。
		m.logWarnEvent("rebuild_result_write_failed", target.Index, resultKey, "err", err)
	}
}

// markRefreshResult 用独立短预算发布完成 owner；调用方已持有所需提交锁，失败不撤销业务结果。
func (m *Manager) markRefreshResult(ctx context.Context, target Target, resultKey string, lockValue string, guards []LockGuard) {
	if resultKey == "" {
		return
	}
	resultCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 500*time.Millisecond)
	defer cancel()
	if err := m.markRebuildResult(resultCtx, target, resultKey, lockValue, guards); err != nil {
		m.logWarnEvent("rebuild_result_write_failed", target.Index, resultKey, "err", err)
	}
}

// waitRebuilt 仅接受观察到的锁 owner 的完成标记，不能用业务 key 存在与否判定空结果完成。
func (m *Manager) waitRebuilt(ctx context.Context, target Target, key string, lockName string, resultKey string, observedOwner string) (waitRebuildOutcome, error) {
	_, waitTimes := m.waitPolicy(target)
	lockKey := m.lockKey(lockName)
	lastOwner := observedOwner
	for i := range waitTimes {
		lockValue, locked, err := m.readStringValue(ctx, lockKey)
		if err != nil {
			return 0, errors.Tag(err)
		}
		if locked {
			lastOwner = lockValue
		}
		// 先读锁再读完成标记：持锁时匹配当前 owner，释放后只接受最后观察到的非空 owner。
		if resultKey != "" {
			resultValue, resultReady, err := m.readStringValue(ctx, resultKey)
			if err != nil {
				return 0, errors.Tag(err)
			}
			if resultReady && resultValue == lastOwner && (locked || lastOwner != "") {
				return waitRebuildReady, nil
			}
		}
		if !locked {
			return waitRebuildRetry, nil
		}
		if i+1 >= waitTimes {
			break
		}
		if err := waitWithContext(ctx, m.waitDelay(target, i)); err != nil {
			return 0, errors.Tag(err)
		}
	}
	m.recordWaitTimeout(ctx, target.Index)
	return 0, errors.Wrapf(ErrWaitRebuildTimeout, "缓存key[%s]等待重建超时", key)
}

// readStringValue 读取 String 类型内部元信息，返回值、存在状态和错误，供锁等待逻辑做 owner 级判定。
func (m *Manager) readStringValue(ctx context.Context, key string) (string, bool, error) {
	value, err := m.store.Read(ctx, key, TypeString)
	if errors.Is(err, ErrCacheMiss) {
		return "", false, nil
	}
	if err != nil {
		return "", false, errors.Tag(err)
	}
	text, ok := value.(string)
	if !ok {
		return "", false, errors.Errorf("缓存key[%s]不是String类型元信息", key)
	}
	return text, true, nil
}

// resolveForRead 允许逻辑 key，只读取加上 Manager 前缀后的命名空间。
func (m *Manager) resolveForRead(key string, fields []string) (Target, LoadParams, error) {
	key = m.withKeyPrefix(key)
	return m.resolvePhysical(key, fields)
}

// resolveForMutation 要求显式传入物理 key，避免逻辑 key 获得隐式写删权限。
func (m *Manager) resolveForMutation(key string, fields []string) (Target, LoadParams, error) {
	key = strings.TrimSpace(key)
	if err := m.requireKeyPrefix(key); err != nil {
		return Target{}, LoadParams{}, errors.Tag(err)
	}
	return m.resolvePhysical(key, fields)
}

// resolvePhysical 匹配实际 Redis key 并归一化读取字段；初次读取不解析 KeyParts，刷新阶段按需构造。
func (m *Manager) resolvePhysical(key string, fields []string) (Target, LoadParams, error) {
	key = strings.TrimSpace(key)
	if key == "" {
		return Target{}, LoadParams{}, errors.Tag(ErrTargetNotFound)
	}
	if err := validateRedisClusterHashTagKey(key); err != nil {
		return Target{}, LoadParams{}, errors.Tag(err)
	}
	if target, ok := m.fixedKeys[key]; ok {
		params := LoadParams{Target: target, Index: target.Index, Key: key, Fields: normalizeFields(fields)}
		return target, params, nil
	}
	for _, target := range m.prefixTargets {
		if strings.HasPrefix(key, target.Key) {
			params := LoadParams{Target: target, Index: target.Index, Key: key, Fields: normalizeFields(fields)}
			return target, params, nil
		}
	}
	return Target{}, LoadParams{}, errors.Wrapf(ErrTargetNotFound, "缓存key[%s]未配置", key)
}

// loadParams 保留前缀后缀中的空段；固定 key 和全前缀刷新返回非 nil 的空 KeyParts。
func (m *Manager) loadParams(target Target, key string, fields []string) LoadParams {
	parts := make([]string, 0)
	if strings.HasSuffix(target.Key, ":") && strings.HasPrefix(key, target.Key) {
		remain := strings.TrimPrefix(key, target.Key)
		if remain != "" {
			parts = strings.Split(remain, ":")
		}
	}
	return LoadParams{
		Target:   target,
		Key:      key,
		Index:    target.Index,
		KeyParts: parts,
		Fields:   normalizeFields(fields),
	}
}

// withKeyPrefix 把读取路径的逻辑 key 转换成物理 key。
func (m *Manager) withKeyPrefix(key string) string {
	key = strings.TrimSpace(key)
	// 注册时已拒绝预拼前缀的逻辑 key，此处可直接识别物理 key。
	if key == "" || m.keyPrefix == "" || strings.HasPrefix(key, m.keyPrefix) {
		return key
	}
	return m.keyPrefix + key
}

// requireKeyPrefix 校验有副作用操作只能处理已带指定命名空间前缀的实际 Redis key。
func (m *Manager) requireKeyPrefix(key string) error {
	key = strings.TrimSpace(key)
	if key == "" {
		return errors.Tag(ErrTargetNotFound)
	}
	if m.keyPrefix == "" || strings.HasPrefix(key, m.keyPrefix) {
		return nil
	}
	return errors.Wrapf(ErrKeyPrefixRequired, "缓存key[%s]缺少指定前缀[%s]", key, m.keyPrefix)
}

// withKeyPrefixTarget 在注册时统一加前缀，供匹配、删除和同槽校验共用。
func (m *Manager) withKeyPrefixTarget(target Target) Target {
	target.Key = m.keyPrefix + strings.TrimSpace(target.Key)
	if target.KeyTitle != "" {
		target.KeyTitle = m.keyPrefix + strings.TrimSpace(target.KeyTitle)
	}
	return target
}

// decodeValue 将缓存原始值写入调用方接收对象，nil 只查询状态。
func (m *Manager) decodeValue(value any, dest any) error {
	if dest == nil {
		return nil
	}
	destValue := reflect.ValueOf(dest)
	if destValue.Kind() != reflect.Ptr || destValue.IsNil() {
		return errors.Errorf("缓存读取目标必须是非空指针")
	}
	if text, ok := value.(string); ok {
		// 读取原始 String 不要求它是合法 JSON。
		if destText, ok := dest.(*string); ok {
			*destText = text
			return nil
		}
		return m.decoder([]byte(text), dest)
	}
	body, err := json.Marshal(value)
	if err != nil {
		return errors.Tag(err)
	}
	return m.decoder(body, dest)
}

// lookup 统一执行一次缓存读取，供 Get、GetState 与 GetOrRefresh 复用。
func (m *Manager) lookup(ctx context.Context, target Target, params LoadParams, dest any) (LookupResult, error) {
	return m.lookupWithMetrics(ctx, target, params, dest, true)
}

// lookupWithoutMetrics 执行锁内二次检查，不重复累计调用方已记录的 hit/miss 指标。
func (m *Manager) lookupWithoutMetrics(ctx context.Context, target Target, params LoadParams) (LookupResult, error) {
	return m.lookupWithMetrics(ctx, target, params, nil, false)
}

// lookupRefreshSnapshot 优先用 RedisStore 的同槽快照把代际采样和业务读取合并为一次网络往返。
func (m *Manager) lookupRefreshSnapshot(ctx context.Context, target Target, params LoadParams, dest any, resultKey string) (LookupResult, string, bool, error) {
	// 只对精确 RedisStore 启用内部优化；嵌入并重写 Read 的装饰 Store 必须继续走其公开读取语义。
	if store, ok := m.store.(*RedisStore); ok {
		snapshot, handled, err := store.readRefreshSnapshot(ctx, params.Key, target.Type, params.Fields, resultKey)
		if err != nil {
			return LookupResult{}, "", false, errors.Tag(err)
		}
		if handled {
			readErr := error(nil)
			if !snapshot.ValueReady {
				readErr = ErrCacheMiss
			}
			result, err := m.lookupReadResult(ctx, target, params, dest, true, snapshot.Value, readErr)
			return result, snapshot.Result, snapshot.ResultReady, errors.Tag(err)
		}
	}
	observed, ready, err := m.readStringValue(ctx, resultKey)
	if err != nil {
		return LookupResult{}, "", false, errors.Tag(err)
	}
	result, err := m.lookup(ctx, target, params, dest)
	return result, observed, ready, errors.Tag(err)
}

// lookupWithMetrics 统一执行缓存读取，并按调用链决定是否记录底层命中指标。
func (m *Manager) lookupWithMetrics(ctx context.Context, target Target, params LoadParams, dest any, recordMetrics bool) (LookupResult, error) {
	value, err := m.readLookupValue(ctx, target, params)
	return m.lookupReadResult(ctx, target, params, dest, recordMetrics, value, err)
}

// lookupReadResult 区分业务命中、负缓存与真实 miss。
func (m *Manager) lookupReadResult(ctx context.Context, target Target, params LoadParams, dest any, recordMetrics bool, value any, err error) (LookupResult, error) {
	if err == nil {
		if err := m.decodeValue(value, dest); err != nil {
			return LookupResult{}, errors.Tag(err)
		}
		if recordMetrics {
			m.recordCacheHit(ctx, target.Index)
		}
		return LookupResult{State: LookupStateHit}, nil
	}
	// Store 读取失败不能降为 miss，否则会在 Redis 故障时继续回源。
	if !errors.Is(err, ErrCacheMiss) {
		return LookupResult{}, errors.Tag(err)
	}

	// 先识别负缓存，避免将无源数据解释为真实空集合。
	hidden, err := m.hasHiddenEmptyMarker(ctx, target, params.Key)
	if err != nil {
		return LookupResult{}, errors.Tag(err)
	}
	if hidden {
		if recordMetrics {
			m.recordCacheMiss(ctx, target.Index)
		}
		return LookupResult{State: LookupStateEmpty}, nil
	}
	fieldsEmpty, err := m.hasFieldsEmptyMarker(ctx, target, params.Key, params.Fields)
	if err != nil {
		return LookupResult{}, errors.Tag(err)
	}
	if fieldsEmpty {
		if recordMetrics {
			m.recordCacheMiss(ctx, target.Index)
		}
		return LookupResult{State: LookupStateEmpty}, nil
	}
	emptyCollection, err := m.hasEmptyCollectionMarker(ctx, target, params.Key)
	if err != nil {
		return LookupResult{}, errors.Tag(err)
	}
	if emptyCollection {
		// 真实空集合仍是业务命中，须按集合原类型写入接收对象。
		if err := m.decodeValue(emptyCollectionValue(target.Type), dest); err != nil {
			return LookupResult{}, errors.Tag(err)
		}
		if recordMetrics {
			m.recordCacheHit(ctx, target.Index)
		}
		return LookupResult{State: LookupStateHit}, nil
	}
	if recordMetrics {
		m.recordCacheMiss(ctx, target.Index)
	}
	return LookupResult{State: LookupStateMiss}, nil
}

// withTargetDefaults 将空 Type、零 TTL 和零 Jitter 解释为继承目标配置。
func (m *Manager) withTargetDefaults(target Target, entry Entry) Entry {
	if entry.Type == "" {
		entry.Type = target.Type
	}
	if entry.TTL == 0 {
		entry.TTL = target.TTL
	}
	if entry.Jitter == 0 {
		entry.Jitter = target.Jitter
	}
	return entry
}

// validateRefreshEntryScope 确保 Loader 只能写入当前注册目标管理范围内的 key。
func (m *Manager) validateRefreshEntryScope(target Target, entry Entry) error {
	entryKey := strings.TrimSpace(entry.Key)
	if entryKey == "" {
		return errors.Errorf("Redis缓存key不能为空")
	}
	if err := validateRedisClusterHashTagKey(entryKey); err != nil {
		return errors.Tag(err)
	}
	if strings.HasSuffix(target.Key, ":") {
		if strings.HasPrefix(entryKey, target.Key) {
			return nil
		}
		return errors.Wrapf(ErrEntryKeyOutOfScope, "缓存写入key[%s]不属于目标前缀[%s]", entryKey, target.Key)
	}
	if entryKey == target.Key {
		return nil
	}
	return errors.Wrapf(ErrEntryKeyOutOfScope, "缓存写入key[%s]不等于固定目标key[%s]", entryKey, target.Key)
}

// isEmptyCollectionEntry 判断 Entry 是否表示一个真实存在但内容为空的 Redis 集合结构。
func isEmptyCollectionEntry(entry Entry) bool {
	if !isCollectionType(entry.Type) {
		return false
	}
	if entry.Value == nil {
		return true
	}
	value := reflect.ValueOf(entry.Value)
	switch entry.Type {
	case TypeHash:
		// 非字符串 key 的空 map 仍交给 Store 报类型错误，不能转成占位并清掉旧 Hash。
		return value.Kind() == reflect.Map && value.Type().Key().Kind() == reflect.String && value.Len() == 0
	case TypeList, TypeSet:
		return (value.Kind() == reflect.Slice || value.Kind() == reflect.Array) && value.Len() == 0
	case TypeZSet:
		switch typed := entry.Value.(type) {
		case []ZMember:
			return len(typed) == 0
		case map[string]float64:
			return len(typed) == 0
		default:
			return false
		}
	default:
		return false
	}
}

// isCollectionType 判断 Redis 类型是否无法原生持久化空结构。
func isCollectionType(typ CacheType) bool {
	switch typ {
	case TypeHash, TypeList, TypeSet, TypeZSet:
		return true
	default:
		return false
	}
}

// emptyCollectionValue 返回空集合 marker 命中时用于反序列化的零元素值。
func emptyCollectionValue(typ CacheType) any {
	switch typ {
	case TypeHash:
		return map[string]string{}
	case TypeList, TypeSet:
		return []string{}
	case TypeZSet:
		return []ZMember{}
	default:
		return nil
	}
}

// emptyCollectionMarkerEntries 构造真实空集合元信息写入项，避免空集合被误判为缓存 miss。
func (m *Manager) emptyCollectionMarkerEntries(entries []Entry) []Entry {
	markerEntries := make([]Entry, 0, len(entries))
	for _, entry := range entries {
		markerEntries = append(markerEntries, Entry{
			Key:    m.emptyCollectionKey(entry.Key),
			Type:   TypeString,
			Value:  m.emptyMarker,
			TTL:    entry.TTL,
			Jitter: entry.Jitter,
		})
	}
	return markerEntries
}

// startLockRenew 在续期失败时取消刷新，返回的停止函数由持锁方恰好调用一次。
func (m *Manager) startLockRenew(ctx context.Context, key string, value string, onLockLost context.CancelCauseFunc) func() {
	if m.lockTTL <= 0 {
		return func() {}
	}
	interval := m.lockRenew
	if interval <= 0 {
		interval = m.lockTTL / 3
	}
	if interval < minLockRenewInterval {
		interval = minLockRenewInterval
	}
	done := make(chan struct{})
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-done:
				return
			case <-ticker.C:
				ok, err := m.store.RefreshLock(ctx, key, value, m.lockTTL)
				if err != nil {
					m.logWarnEvent("lock_renew_failed", "", "", "lock_key", key, "err", err)
					onLockLost(errors.Wrapf(errors.Join(ErrRefreshLockLost, err), "缓存锁[%s]续期失败", key))
					return
				}
				if !ok {
					m.logWarnEvent("lock_renew_failed", "", "", "lock_key", key, "owner_mismatch", true)
					onLockLost(errors.Wrapf(ErrRefreshLockLost, "缓存锁[%s]续期失败: owner_mismatch", key))
					return
				}
			}
		}
	}()
	return func() {
		close(done)
	}
}

// prefixCommitLockName 返回前缀变更的短提交锁域，Loader 不持有该锁。
func (m *Manager) prefixCommitLockName(target Target) string {
	return tablecacheMetaKey("rebuild:commit_scope", target.Key)
}

// prepareRefreshEpochs 在提交锁内记录回源前的代际，不支持跨 key 变更时返回空快照。
func (m *Manager) prepareRefreshEpochs(ctx context.Context, target Target, key string, guards []LockGuard) (refreshEpochSnapshot, error) {
	if !m.allowsPrefixMutation(target) {
		return refreshEpochSnapshot{}, nil
	}
	prefixEpoch, err := m.preparePrefixRefreshEpoch(ctx, target, key, guards)
	if err != nil {
		return refreshEpochSnapshot{}, errors.Tag(err)
	}
	prefixDeleteEpoch, err := m.ensurePrefixDeleteEpoch(ctx, target, guards)
	if err != nil {
		return refreshEpochSnapshot{}, errors.Tag(err)
	}
	prefixMemberDeleteEpoch, err := m.ensurePrefixMemberDeleteEpoch(ctx, target, key, guards)
	if err != nil {
		return refreshEpochSnapshot{}, errors.Tag(err)
	}
	return refreshEpochSnapshot{
		prefixRefresh:      prefixEpoch,
		prefixDelete:       prefixDeleteEpoch,
		prefixMemberDelete: prefixMemberDeleteEpoch,
	}, nil
}

// preparePrefixRefreshEpoch 在全量回源前推进代际使旧单 key 结果失效，单 key 回源仅确保代际存在。
func (m *Manager) preparePrefixRefreshEpoch(ctx context.Context, target Target, key string, guards []LockGuard) (string, error) {
	if !strings.HasSuffix(target.Key, ":") {
		return "", nil
	}
	if key == target.Key {
		epoch := newLockValue()
		if err := m.writePrefixRefreshEpoch(ctx, target, epoch, guards); err != nil {
			return "", errors.Tag(err)
		}
		return epoch, nil
	}
	epoch, err := m.readPrefixRefreshEpoch(ctx, target)
	if err != nil || epoch != "" {
		return epoch, errors.Tag(err)
	}
	epoch = newLockValue()
	if err := m.writePrefixRefreshEpoch(ctx, target, epoch, guards); err != nil {
		return "", errors.Tag(err)
	}
	return epoch, nil
}

// validateRefreshEpochs 在提交锁内核对代际，阻止回源期间失效的快照写回。
func (m *Manager) validateRefreshEpochs(ctx context.Context, target Target, key string, epochs refreshEpochSnapshot) error {
	if err := context.Cause(ctx); err != nil {
		return errors.Tag(err)
	}
	if !m.allowsPrefixMutation(target) {
		return nil
	}
	if epochs.prefixRefresh == "" || epochs.prefixDelete == "" || (key == target.Key && epochs.prefixMemberDelete == "") {
		return errors.Wrapf(ErrRefreshInvalidated, "缓存前缀[%s]刷新代际快照不完整", target.Key)
	}
	prefixDeleteEpoch, err := m.readPrefixDeleteEpoch(ctx, target)
	if err != nil {
		return errors.Tag(err)
	}
	// 显式删除必须终止旧刷新，不能通过重试把已删数据重新写入。
	if prefixDeleteEpoch != epochs.prefixDelete {
		return errors.Wrapf(ErrRefreshInvalidated, "缓存前缀[%s]刷新期间发生显式删除", target.Key)
	}
	prefixMemberDeleteEpoch, err := m.readPrefixMemberDeleteEpoch(ctx, target, key)
	if err != nil {
		return errors.Tag(err)
	}
	if prefixMemberDeleteEpoch != epochs.prefixMemberDelete {
		return errors.Wrapf(ErrRefreshInvalidated, "缓存前缀[%s]全量刷新期间发生成员删除", target.Key)
	}
	currentEpoch, err := m.readPrefixRefreshEpoch(ctx, target)
	if err != nil {
		return errors.Tag(err)
	}
	// 全量刷新改变或丢失代际时，单 key 须重新回源再提交。
	if currentEpoch != epochs.prefixRefresh {
		return errors.Tag(errPrefixRefreshBusy)
	}
	return nil
}

// prefixEpochKey 返回前缀全量刷新代际元信息 key。
func (m *Manager) prefixEpochKey(prefix string) string {
	return tablecacheMetaKey("rebuild:epoch", prefix)
}

// readPrefixRefreshEpoch 读取当前前缀全量刷新代际；未命中时返回空字符串。
func (m *Manager) readPrefixRefreshEpoch(ctx context.Context, target Target) (string, error) {
	if !strings.HasSuffix(target.Key, ":") {
		return "", nil
	}
	value, err := m.store.Read(ctx, m.prefixEpochKey(target.Key), TypeString)
	if err != nil {
		if errors.Is(err, ErrCacheMiss) {
			return "", nil
		}
		return "", errors.Tag(err)
	}
	text, ok := value.(string)
	if !ok {
		return "", errors.Errorf("缓存前缀[%s]代际值类型错误", target.Key)
	}
	return text, nil
}

// writePrefixRefreshEpoch 写入当前前缀全量刷新代际标记，供单 key 刷新识别是否已过期。
func (m *Manager) writePrefixRefreshEpoch(ctx context.Context, target Target, epoch string, guards []LockGuard) error {
	if !strings.HasSuffix(target.Key, ":") {
		return nil
	}
	ttl := m.prefixEpochTTL
	return m.applyStoreMutation(ctx, StoreMutation{Guards: guards, WriteEntries: []Entry{{
		Key: m.prefixEpochKey(target.Key), Type: TypeString, Value: epoch, TTL: ttl,
	}}})
}

// advancePrefixEpoch 推进前缀代际，使提交锁外加载的旧快照在后续提交时失效。
func (m *Manager) advancePrefixEpoch(ctx context.Context, target Target, guards []LockGuard) (string, error) {
	if !strings.HasSuffix(target.Key, ":") {
		return "", nil
	}
	epoch := newLockValue()
	if err := m.writePrefixRefreshEpoch(ctx, target, epoch, guards); err != nil {
		return "", errors.Tag(err)
	}
	return epoch, nil
}

// writePrefixDeleteEpoch 写入前缀显式删除代际，阻断同前缀已开始但尚未写回的旧刷新。
func (m *Manager) writePrefixDeleteEpoch(ctx context.Context, target Target, guards []LockGuard) error {
	if !strings.HasSuffix(target.Key, ":") {
		return nil
	}
	return m.writeDeleteEpoch(ctx, m.prefixDeleteEpochKey(target.Key), newLockValue(), guards)
}

// writePrefixMemberDeleteEpoch 记录前缀成员删除，阻断加载中的旧全量快照提交。
func (m *Manager) writePrefixMemberDeleteEpoch(ctx context.Context, target Target, guards []LockGuard) error {
	if !strings.HasSuffix(target.Key, ":") {
		return nil
	}
	return m.writeDeleteEpoch(ctx, m.prefixMemberDeleteEpochKey(target.Key), newLockValue(), guards)
}

// ensurePrefixDeleteEpoch 确保前缀删除代际非空；缺失可能来自首次运行或 Redis 淘汰。
func (m *Manager) ensurePrefixDeleteEpoch(ctx context.Context, target Target, guards []LockGuard) (string, error) {
	if !strings.HasSuffix(target.Key, ":") {
		return "", nil
	}
	return m.ensureDeleteEpoch(ctx, m.prefixDeleteEpochKey(target.Key), guards)
}

// ensurePrefixMemberDeleteEpoch 仅为全量刷新确保成员删除代际非空。
func (m *Manager) ensurePrefixMemberDeleteEpoch(ctx context.Context, target Target, key string, guards []LockGuard) (string, error) {
	if !strings.HasSuffix(target.Key, ":") || key != target.Key {
		return "", nil
	}
	return m.ensureDeleteEpoch(ctx, m.prefixMemberDeleteEpochKey(target.Key), guards)
}

// ensureDeleteEpoch 在提交锁保护下读取或建立删除代际。
func (m *Manager) ensureDeleteEpoch(ctx context.Context, key string, guards []LockGuard) (string, error) {
	epoch, err := m.readDeleteEpoch(ctx, key)
	if err != nil || epoch != "" {
		return epoch, errors.Tag(err)
	}
	epoch = newLockValue()
	if err := m.writeDeleteEpoch(ctx, key, epoch, guards); err != nil {
		return "", errors.Tag(err)
	}
	return epoch, nil
}

// writeDeleteEpoch 在当前锁栅栏内写入指定删除代际。
func (m *Manager) writeDeleteEpoch(ctx context.Context, key string, epoch string, guards []LockGuard) error {
	return m.applyStoreMutation(ctx, StoreMutation{Guards: guards, WriteEntries: []Entry{{
		Key: key, Type: TypeString, Value: epoch, TTL: m.prefixEpochTTL,
	}}})
}

// readDeleteEpoch 读取删除代际；不存在时返回空字符串。
func (m *Manager) readDeleteEpoch(ctx context.Context, key string) (string, error) {
	value, err := m.store.Read(ctx, key, TypeString)
	if err != nil {
		if errors.Is(err, ErrCacheMiss) {
			return "", nil
		}
		return "", errors.Tag(err)
	}
	text, ok := value.(string)
	if !ok {
		return "", errors.Errorf("缓存删除代际[%s]值类型错误", key)
	}
	return text, nil
}

// readPrefixDeleteEpoch 读取前缀显式删除代际；固定目标没有前缀删除代际。
func (m *Manager) readPrefixDeleteEpoch(ctx context.Context, target Target) (string, error) {
	if !strings.HasSuffix(target.Key, ":") {
		return "", nil
	}
	return m.readDeleteEpoch(ctx, m.prefixDeleteEpochKey(target.Key))
}

// readPrefixMemberDeleteEpoch 仅为全量刷新读取成员删除代际；单 key 刷新由同 key 锁和写入 guard 约束。
func (m *Manager) readPrefixMemberDeleteEpoch(ctx context.Context, target Target, key string) (string, error) {
	if !strings.HasSuffix(target.Key, ":") || key != target.Key {
		return "", nil
	}
	return m.readDeleteEpoch(ctx, m.prefixMemberDeleteEpochKey(target.Key))
}

// lockKey 返回缓存重建锁 Redis key。
func (m *Manager) lockKey(key string) string {
	return tablecacheMetaKey("rebuild:lock", key)
}

// refreshResultKey 按主动刷新、批量全量刷新、读穿和字段集合隔离完成标记，单次覆盖时返回空 key。
func (m *Manager) refreshResultKey(key string, fields []string, options refreshOptions) string {
	if options.flightToken != "" {
		return ""
	}
	scope := "scheduled"
	if options.missTriggered {
		scope = "load_through"
	} else if options.requested {
		scope = "requested"
	}
	if len(fields) > 0 {
		return tablecacheMetaKey("rebuild:fields_result", key) + ":" + fieldsID(fields) + ":" + scope
	}
	return tablecacheMetaKey("rebuild:result", key) + ":" + scope
}

// emptyKey 返回隐藏空值占位元信息 key。
func (m *Manager) emptyKey(key string) string {
	return tablecacheMetaKey("empty", key)
}

// emptyCollectionKey 返回真实空集合元信息 key。
func (m *Manager) emptyCollectionKey(key string) string {
	return tablecacheMetaKey("empty_collection", key)
}

// prefixDeleteEpochKey 返回前缀显式删除代际元信息 key。
func (m *Manager) prefixDeleteEpochKey(prefix string) string {
	return tablecacheMetaKey("delete:prefix_epoch", prefix)
}

// prefixMemberDeleteEpochKey 返回前缀成员删除代际元信息 key。
func (m *Manager) prefixMemberDeleteEpochKey(prefix string) string {
	return tablecacheMetaKey("delete:member_epoch", prefix)
}

// tablecacheMetaKey 生成与业务 key 同槽的内部元信息 key。
func tablecacheMetaKey(kind string, key string) string {
	kind = strings.TrimSpace(kind)
	if kind == "" {
		kind = "unknown"
	}
	key = strings.TrimSpace(key)
	if key == "" {
		key = "unknown"
	}
	// 已有 tag 必须沿用，否则与业务 key 落在不同槽。
	if hasRedisClusterHashTag(key) {
		return metaKeyRoot + ":" + kind + ":" + key
	}
	// 无显式 tag 时以完整业务 key 作为 tag，避免再拼一份 key。
	return metaKeyRoot + ":" + kind + ":{" + key + "}"
}

// tablecacheMetaKeyPattern 返回元信息前缀骨架，调用方必须转义字面量部分后再保留末尾通配符。
func tablecacheMetaKeyPattern(kind string, prefix string) string {
	kind = strings.TrimSpace(kind)
	if kind == "" {
		kind = "unknown"
	}
	prefix = strings.TrimSpace(prefix)
	if prefix == "" {
		prefix = "unknown"
	}
	if hasRedisClusterHashTag(prefix) {
		return metaKeyRoot + ":" + kind + ":" + prefix + "*"
	}
	// 无显式 hash tag 时元信息形如 tcm:kind:{prefix...}，无需匹配固定的右花括号位置。
	return metaKeyRoot + ":" + kind + ":{" + prefix + "*"
}

// redisClusterHashTag 返回 Redis Cluster 对 key 实际使用的 hash tag；无显式 tag 时使用完整 key。
func redisClusterHashTag(key string) string {
	start := strings.IndexByte(key, '{')
	if start < 0 {
		return key
	}
	end := strings.IndexByte(key[start+1:], '}')
	if end <= 0 {
		return key
	}
	return key[start+1 : start+1+end]
}

// hasRedisClusterHashTag 判断 key 是否包含 Redis Cluster 会实际采用的非空 hash tag。
func hasRedisClusterHashTag(key string) bool {
	key = strings.TrimSpace(key)
	if key == "" {
		return false
	}
	return redisClusterHashTag(key) != key
}

// validateRedisClusterHashTagKey 拒绝无法让 tablecache 元信息 key 与业务 key 保持同槽的异常花括号形式。
func validateRedisClusterHashTagKey(key string) error {
	key = strings.TrimSpace(key)
	if key == "" {
		return nil
	}
	start := strings.IndexByte(key, '{')
	if start < 0 {
		if strings.Contains(key, "}") {
			return errors.Wrapf(ErrInvalidClusterHashTag, "缓存key[%s]包含未配对的右花括号", key)
		}
		return nil
	}
	end := strings.IndexByte(key[start+1:], '}')
	if end <= 0 {
		return errors.Wrapf(ErrInvalidClusterHashTag, "缓存key[%s]包含空或未闭合的Redis Cluster hash tag", key)
	}
	return nil
}

// newLockValue 生成锁持有者标识，用于释放锁时确认只删除自己的锁。
func newLockValue() string {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err == nil {
		return hex.EncodeToString(buf[:])
	}
	return fmt.Sprintf("%s:%d:%d", lockValueFallbackSeed, time.Now().UnixNano(), lockValueFallbackSeq.Add(1))
}

// fallbackLockValueSeed 生成不暴露主机信息的进程级 owner 隔离种子。
func fallbackLockValueSeed() string {
	hostname, _ := os.Hostname()
	value := fmt.Sprintf("%s:%d:%d", hostname, os.Getpid(), time.Now().UnixNano())
	sum := sha1.Sum([]byte(value))
	return hex.EncodeToString(sum[:8])
}

// recordRefresh 每轮本地 flight 执行记录一次，耗时包含分布式锁等待和重试。
func (m *Manager) recordRefresh(ctx context.Context, index string, result string, duration time.Duration) {
	if m.metrics != nil {
		m.metrics.RecordRefresh(ctx, index, result, duration)
	}
}

// recordCacheHit 仅在值解码成功后计数，真实空集合也属于命中。
func (m *Manager) recordCacheHit(ctx context.Context, index string) {
	if m.metrics != nil {
		m.metrics.RecordCacheHit(ctx, index)
	}
}

// recordCacheMiss 包含负缓存命中，最终 empty 状态由 LookupMetrics 单独区分。
func (m *Manager) recordCacheMiss(ctx context.Context, index string) {
	if m.metrics != nil {
		m.metrics.RecordCacheMiss(ctx, index)
	}
}

// recordLockFailed 每次未获得刷新锁时计数，等待成功仍保留该竞争记录。
func (m *Manager) recordLockFailed(ctx context.Context, index string) {
	if m.metrics != nil {
		m.metrics.RecordLockFailed(ctx, index)
	}
}

// recordLoaderError 只向可选扩展指标上报回源错误，ErrNotFound 和刷新取消由调用方排除。
func (m *Manager) recordLoaderError(ctx context.Context, index string, err error) {
	extended, ok := m.metrics.(ExtendedMetrics)
	if ok {
		extended.RecordLoaderError(ctx, index, err)
	}
}

// recordEmptyMarkerWrite 记录已成功提交的负缓存，整 key 和字段占位共用此计数。
func (m *Manager) recordEmptyMarkerWrite(ctx context.Context, index string) {
	extended, ok := m.metrics.(ExtendedMetrics)
	if ok {
		extended.RecordEmptyMarkerWrite(ctx, index)
	}
}

// recordWaitTimeout 记录轮询次数耗尽，调用方上下文提前取消不计入此项。
func (m *Manager) recordWaitTimeout(ctx context.Context, index string) {
	extended, ok := m.metrics.(ExtendedMetrics)
	if ok {
		extended.RecordWaitTimeout(ctx, index)
	}
}

// recordPrefixWait 记录单 key 刷新等待提交锁，每次快照采样或提交至多记录一次。
func (m *Manager) recordPrefixWait(ctx context.Context, index string) {
	extended, ok := m.metrics.(ExtendedMetrics)
	if ok {
		extended.RecordPrefixWait(ctx, index)
	}
}

// recordPrefixRetry 记录单 key 因前缀全量刷新而重试的次数。
func (m *Manager) recordPrefixRetry(ctx context.Context, index string) {
	extended, ok := m.metrics.(ExtendedMetrics)
	if ok {
		extended.RecordPrefixRetry(ctx, index)
	}
}

// recordPrefixDelete 转交 Store 返回的删除计数，保留索引与扫描各自的计数口径。
func (m *Manager) recordPrefixDelete(ctx context.Context, index string, prefix string, count int64) {
	extended, ok := m.metrics.(ExtendedMetrics)
	if ok {
		extended.RecordPrefixDelete(ctx, index, prefix, count)
	}
}

// recordRefreshEntryCount 按 Loader 条目数记录提交量，包含真实空集合且不计内部元信息。
func (m *Manager) recordRefreshEntryCount(ctx context.Context, index string, count int) {
	extended, ok := m.metrics.(ExtendedMetrics)
	if ok {
		extended.RecordRefreshEntryCount(ctx, index, count)
	}
}

// recordLookupState 记录公开读取成功返回的最终状态，内部二次检查不重复上报。
func (m *Manager) recordLookupState(ctx context.Context, index string, state LookupState) {
	lookupMetrics, ok := m.metrics.(LookupMetrics)
	if ok {
		lookupMetrics.RecordLookupState(ctx, index, state)
	}
}

// recordLookupRefreshTriggered 按触发读穿的调用计数，共用一个 flight 的 waiter 也各记一次。
func (m *Manager) recordLookupRefreshTriggered(ctx context.Context, index string) {
	lookupMetrics, ok := m.metrics.(LookupMetrics)
	if ok {
		lookupMetrics.RecordLookupRefreshTriggered(ctx, index)
	}
}

// recordRefreshBatch 记录批量刷新与全量刷新任务的汇总指标。
func (m *Manager) recordRefreshBatch(ctx context.Context, mode string, summary RefreshBatchSummary) {
	refreshBatchMetrics, ok := m.metrics.(RefreshBatchMetrics)
	if ok {
		refreshBatchMetrics.RecordRefreshBatch(ctx, mode, refreshBatchResultLabel(summary), summary.Total, summary.Success, summary.Failed)
	}
}

// recordScanFallback 在已允许且即将执行 SCAN 时记录一次，不代表删除已经成功。
func (m *Manager) recordScanFallback(ctx context.Context, index string, prefix string) {
	scanFallbackMetrics, ok := m.metrics.(ScanFallbackMetrics)
	if ok {
		scanFallbackMetrics.RecordScanFallback(ctx, index, prefix)
	}
}

// logInfoEvent 以信息级别记录正常完成、等待和重试事件。
func (m *Manager) logInfoEvent(event string, index string, key string, fields ...any) {
	m.logEvent("info", event, index, key, fields...)
}

// logWarnEvent 以警告级别记录锁丢失、扫描降级或附属写入失败。
func (m *Manager) logWarnEvent(event string, index string, key string, fields ...any) {
	m.logEvent("warn", event, index, key, fields...)
}

// logEvent 输出可检索的 key=value 字段，可能包含业务 key 的值按配置脱敏。
func (m *Manager) logEvent(level string, event string, index string, key string, fields ...any) {
	if m.logger == nil {
		return
	}
	parts := []string{
		"component=tablecache",
		formatLogField("event", event),
	}
	if index != "" {
		parts = append(parts, formatLogField("index", index))
	}
	if key != "" {
		parts = append(parts, formatLogField("key", m.logFieldValue("key", key)))
	}
	for i := 0; i+1 < len(fields); i += 2 {
		name, ok := fields[i].(string)
		if !ok || strings.TrimSpace(name) == "" {
			continue
		}
		parts = append(parts, formatLogField(name, m.logFieldValue(name, fields[i+1])))
	}
	message := strings.Join(parts, " ")
	switch level {
	case "warn":
		m.logger.Warnf("%s", message)
	default:
		m.logger.Infof("%s", message)
	}
}

// logFieldValue 返回日志字段值；启用脱敏后 key/prefix/lock_name/err 类字段只保留摘要。
func (m *Manager) logFieldValue(name string, value any) any {
	if !m.redactLogKeys {
		return value
	}
	text := strings.TrimSpace(fmt.Sprint(value))
	if text == "" {
		return value
	}
	if isLogErrorField(name) {
		return redactKeyForLog(text)
	}
	if !isLogKeyField(name) {
		return value
	}
	return redactKeyForLog(text)
}

// isLogKeyField 判断日志字段是否可能包含业务 Redis key。
func isLogKeyField(name string) bool {
	name = strings.ToLower(strings.TrimSpace(name))
	switch name {
	case "key", "prefix", "lock_name", "lock_key":
		return true
	default:
		return strings.HasSuffix(name, "_key") || strings.HasSuffix(name, "_prefix")
	}
}

// isLogErrorField 判断日志字段是否为错误文本；开启脱敏时错误文本可能携带业务 key，也需要摘要化。
func isLogErrorField(name string) bool {
	name = strings.ToLower(strings.TrimSpace(name))
	return name == "err" || name == "error"
}

// redactKeyForLog 把 Redis key 收敛为稳定摘要，便于关联排障同时避免泄漏业务参数。
func redactKeyForLog(key string) string {
	sum := sha1.Sum([]byte(key))
	return fmt.Sprintf("sha1:%s:len:%d", hex.EncodeToString(sum[:])[:12], len(key))
}

// formatLogField 把日志字段统一格式化为 key=value 风格，便于日志平台检索。
func formatLogField(name string, value any) string {
	switch data := value.(type) {
	case string:
		return fmt.Sprintf("%s=%q", name, data)
	case error:
		return fmt.Sprintf("%s=%q", name, data.Error())
	default:
		return fmt.Sprintf("%s=%v", name, value)
	}
}

// utilsLoggerAdapter 把 go-utils.Logger 适配为当前缓存管理器使用的 Logger。
type utilsLoggerAdapter struct {
	logger utils.Logger // logger 是 go-utils 日志实现
}

// Infof 将格式化日志转换为 go-utils 的文本消息，空适配器不输出。
func (l *utilsLoggerAdapter) Infof(format string, args ...any) {
	if l == nil || l.logger == nil {
		return
	}
	l.logger.Info(fmt.Sprintf(format, args...))
}

// Warnf 将格式化警告转换为 go-utils 的文本消息，空适配器不输出。
func (l *utilsLoggerAdapter) Warnf(format string, args ...any) {
	if l == nil || l.logger == nil {
		return
	}
	l.logger.Warn(fmt.Sprintf(format, args...))
}

// refreshBatchResultLabel 返回当前批量刷新或全量刷新的结果标签。
func refreshBatchResultLabel(summary RefreshBatchSummary) string {
	if summary.Total == 0 {
		return "empty"
	}
	if summary.HasError() {
		return "partial_failed"
	}
	return "success"
}

// registerTarget 注册并校验缓存目标配置，避免重复与前缀重叠导致线上匹配歧义。
func (m *Manager) registerTarget(target Target) error {
	if _, ok := m.targets[target.Index]; ok {
		return errors.Errorf("tablecache目标index重复: %s", target.Index)
	}
	for _, item := range m.ordered {
		if item.Key == target.Key {
			return errors.Errorf("tablecache目标key重复: %s", target.Key)
		}
		if targetKeysOverlap(item.Key, target.Key) {
			return errors.Errorf("tablecache目标key存在重叠: %s <-> %s", item.Key, target.Key)
		}
	}
	m.targets[target.Index] = target
	m.ordered = append(m.ordered, target)
	if strings.HasSuffix(target.Key, ":") {
		m.prefixTargetsM[target.Key] = target
		insertAt := len(m.prefixTargets)
		for index, item := range m.prefixTargets {
			if len(target.Key) > len(item.Key) {
				insertAt = index
				break
			}
		}
		m.prefixTargets = append(m.prefixTargets, Target{})
		copy(m.prefixTargets[insertAt+1:], m.prefixTargets[insertAt:])
		m.prefixTargets[insertAt] = target
		return nil
	}
	m.fixedKeys[target.Key] = target
	return nil
}

// resolvePrefixTarget 校验并返回一个已注册的前缀型缓存目标，避免误删未托管的 Redis 前缀。
func (m *Manager) resolvePrefixTarget(prefix string) (Target, error) {
	prefix = strings.TrimSpace(prefix)
	if prefix == "" {
		return Target{}, errors.Tag(ErrTargetNotFound)
	}
	if target, ok := m.prefixTargetsM[prefix]; ok {
		return target, nil
	}
	return Target{}, errors.Wrapf(ErrTargetNotFound, "缓存前缀[%s]未注册", prefix)
}

// targetKeysOverlap 在注册时排除范围重叠，避免前缀写删影响其它目标。
func targetKeysOverlap(left string, right string) bool {
	leftPrefix := strings.HasSuffix(left, ":")
	rightPrefix := strings.HasSuffix(right, ":")
	switch {
	case leftPrefix && rightPrefix:
		// 两个前缀互相包含时会产生匹配歧义，例如 user: 与 user:profile:。
		return strings.HasPrefix(left, right) || strings.HasPrefix(right, left)
	case leftPrefix:
		return strings.HasPrefix(right, left)
	case rightPrefix:
		return strings.HasPrefix(left, right)
	default:
		// 两个固定 key 不相等时互不重叠；相等场景已由重复 key 校验提前处理。
		return false
	}
}

// refreshConcurrency 将默认批量并发限制在 Loader 并发与 worker 硬上限内。
func (m *Manager) refreshConcurrency() int {
	concurrency := m.concurrency
	if concurrency <= 0 {
		concurrency = defaultRefreshConcurrency
	}
	if m.loaderConcurrency > 0 {
		concurrency = min(concurrency, m.loaderConcurrency)
	}
	return min(concurrency, maxWorkerConcurrency)
}

// resolveBatchConcurrency 允许批次单独提高读取并发，实际回源仍受 Manager 的并发槽限制。
func (m *Manager) resolveBatchConcurrency(concurrency int) int {
	if concurrency > 0 {
		return min(concurrency, maxWorkerConcurrency)
	}
	return m.refreshConcurrency()
}

// waitPolicy 返回初始间隔和检查次数，次数包含首次立即检查及最后一次不休眠的检查。
func (m *Manager) waitPolicy(target Target) (time.Duration, int) {
	if m.waitConfigured && m.waitStep > 0 && m.waitTimes > 0 {
		return m.waitStep, m.waitTimes
	}
	total := m.defaultWaitTimeout(target)
	step := defaultWaitStepMin
	if total < step {
		step = total
	}
	// 只计算有限个指数阶段，剩余固定上限阶段用ceil公式收敛，避免超大Duration循环或溢出。
	times := 0
	waited := time.Duration(0)
	delay := step
	for delay < defaultWaitStepMax && waited < total {
		waited += delay
		times++
		delay *= 2
		if delay > defaultWaitStepMax {
			delay = defaultWaitStepMax
		}
	}
	if waited < total {
		remaining := total - waited
		steps := remaining / defaultWaitStepMax
		if remaining%defaultWaitStepMax != 0 {
			steps++
		}
		maxInt := int(^uint(0) >> 1)
		if steps > time.Duration(maxInt-times) {
			return step, maxInt
		}
		times += int(steps)
	}
	return step, times + 1
}

// waitDelay 默认逐步退避，降低热点 key 的轮询压力。
func (m *Manager) waitDelay(target Target, attempt int) time.Duration {
	step, _ := m.waitPolicy(target)
	if step <= 0 {
		step = defaultWaitStepMin
	}
	// 显式 WithWait 保留调用方约定的固定步长。
	if m.waitConfigured {
		return step
	}
	delay := step
	for i := 0; i < attempt; i++ {
		if delay >= defaultWaitStepMax {
			return defaultWaitStepMax
		}
		delay *= 2
		if delay >= defaultWaitStepMax {
			return defaultWaitStepMax
		}
	}
	return delay
}

// defaultWaitTimeout 返回默认等待其它实例完成刷新的总时长。
func (m *Manager) defaultWaitTimeout(target Target) time.Duration {
	total := m.lockTTL
	loaderTimeout := target.LoaderTimeout
	if loaderTimeout <= 0 {
		loaderTimeout = m.loaderTTL
	}
	if loaderTimeout > total {
		total = loaderTimeout
	}
	if total <= 0 {
		total = time.Second
	}
	return total
}

// refreshOperationTimeout 限制一轮 flight 内的 owner 轮换和前缀代际重试；存活 waiter 重开 flight 时重新计时。
func (m *Manager) refreshOperationTimeout(target Target) time.Duration {
	base := m.defaultWaitTimeout(target)
	if m.waitConfigured && m.waitStep > 0 && m.waitTimes > 0 {
		configured := maxOperationTimeout
		if m.waitTimes <= int(maxOperationTimeout/m.waitStep) {
			configured = m.waitStep * time.Duration(m.waitTimes)
		}
		base = max(base, configured)
	}
	if base > maxOperationTimeout/refreshOperationBudgetMultiplier {
		return maxOperationTimeout
	}
	return base * refreshOperationBudgetMultiplier
}

// waitWithContext 用可取消定时器等待退避间隔，零或负间隔仍检查已经发生的取消。
func waitWithContext(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		select {
		case <-ctx.Done():
			return errors.Tag(ctx.Err())
		default:
			return nil
		}
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return errors.Tag(ctx.Err())
	case <-timer.C:
		return nil
	}
}

// effectiveRebuildContextPolicy 在单次覆盖为 nil 时沿用 Manager 策略。
func (m *Manager) effectiveRebuildContextPolicy(override *RebuildContextPolicy) RebuildContextPolicy {
	if override != nil {
		return *override
	}
	return m.ctxPolicy
}

// buildReadbackContext 为刷新后的回读设置 30s 预算，IgnoreCancel 移除调用方取消和期限，保留上下文值。
func (m *Manager) buildReadbackContext(ctx context.Context, override *RebuildContextPolicy) (context.Context, context.CancelFunc) {
	baseCtx := ctx
	if m.effectiveRebuildContextPolicy(override) == RebuildContextIgnoreCancel {
		baseCtx = context.WithoutCancel(ctx)
	}
	return context.WithTimeout(baseCtx, maxReadbackTimeout)
}

// hasHiddenEmptyMarker 仅在读取配置允许负缓存时查询占位，关闭时返回 false。
func (m *Manager) hasHiddenEmptyMarker(ctx context.Context, target Target, key string) (bool, error) {
	if !target.AllowEmptyMarker {
		return false, nil
	}
	return m.store.Exists(ctx, m.emptyKey(key))
}

// hasEmptyCollectionMarker 只为集合类型查询真实空集合占位，不受负缓存开关影响。
func (m *Manager) hasEmptyCollectionMarker(ctx context.Context, target Target, key string) (bool, error) {
	if !isCollectionType(target.Type) {
		return false, nil
	}
	return m.store.Exists(ctx, m.emptyCollectionKey(key))
}

// writeHiddenEmptyMarker 写入隐藏空值占位元信息，避免业务 key 与空占位发生值碰撞。
func (m *Manager) writeHiddenEmptyMarker(ctx context.Context, target Target, key string, guards []LockGuard) error {
	ttl := target.EmptyTTL
	if ttl <= 0 {
		ttl = m.emptyTTL
	}
	markerKey := m.emptyKey(key)
	deleteKeys := []string{key, m.emptyCollectionKey(key), m.fieldsEmptyKey(key)}
	marker := Entry{
		Key:   markerKey,
		Type:  TypeString,
		Value: m.emptyMarker,
		TTL:   ttl,
	}
	return m.replaceWithMarker(ctx, target, marker, deleteKeys, guards)
}

// writeEmptyCollectionMarker 写入真实空集合元信息，并原子删除同槽旧业务值。
func (m *Manager) writeEmptyCollectionMarker(ctx context.Context, target Target, entry Entry, guards []LockGuard) error {
	markers := m.emptyCollectionMarkerEntries([]Entry{entry})
	deleteKeys := []string{entry.Key, m.emptyKey(entry.Key), m.fieldsEmptyKey(entry.Key)}
	return m.replaceWithMarker(ctx, target, markers[0], deleteKeys, guards)
}

// replaceWithMarker 通过同槽原子操作切换 marker，并以故障安全顺序维护前缀索引。
func (m *Manager) replaceWithMarker(ctx context.Context, target Target, marker Entry, deleteKeys []string, guards []LockGuard) error {
	store, ok := m.store.(MarkerReplaceStore)
	if !ok {
		return errors.Wrapf(ErrMarkerReplaceUnsupported, "缓存目标[%s]的Store不支持marker安全提交", target.Index)
	}
	// 先登记 marker，后续提交失败只会留下可清理的冗余索引成员。
	if add, ok := m.prefixIndexMutation(target, []string{marker.Key}, m.prefixKeyIndexTTL); ok {
		if err := m.applyStoreMutation(ctx, StoreMutation{Guards: guards, AddIndex: []PrefixIndexMutation{add}}); err != nil {
			return errors.Tag(err)
		}
	}
	if err := store.ReplaceWithMarker(ctx, guards, marker, deleteKeys...); err != nil {
		return errors.Tag(err)
	}
	return nil
}

// deleteRefreshedKey 删除当前刷新目标的业务 key 和隐藏空值元信息，避免空结果保留历史脏数据。
func (m *Manager) deleteRefreshedKey(ctx context.Context, target Target, key string, guards []LockGuard) error {
	keys := []string{m.emptyKey(key), m.emptyCollectionKey(key), m.fieldsEmptyKey(key)}
	if !(strings.HasSuffix(target.Key, ":") && key == target.Key) {
		keys = append(keys, key)
	}
	return m.deleteTargetKeys(ctx, guards, keys...)
}

// markRebuildResult 原样保存当前刷新 owner，等待方据此识别同一轮完成结果。
func (m *Manager) markRebuildResult(ctx context.Context, target Target, resultKey string, lockValue string, guards []LockGuard) error {
	if m.resultTTL <= 0 {
		return nil
	}
	mutation := StoreMutation{
		Guards: guards,
		WriteEntries: []Entry{{
			Key:   resultKey,
			Type:  TypeString,
			Value: lockValue,
			TTL:   m.resultTTL,
		}},
	}
	if indexMutation, ok := m.prefixIndexMutation(target, []string{resultKey}, m.prefixKeyIndexTTL); ok {
		mutation.AddIndex = append(mutation.AddIndex, indexMutation)
	}
	return m.applyStoreMutation(ctx, mutation)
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
