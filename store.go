package tablecache

import (
	"context"
	"time"
)

// Store 定义 Manager 的存储与锁契约；同一实例会被多个请求并发调用。
type Store interface {
	// AcquireRefreshLock 原子获取刷新锁；竞争失败时同时返回当前 owner。
	AcquireRefreshLock(ctx context.Context, key string, value string, ttl time.Duration) (locked bool, owner string, err error)
	// ApplyMutation 先登记索引、再写业务数据、最后清理旧 key；多批提交可能部分成功。
	// 实际 AddIndex 必须持有与同索引全量替换、删除共用的 guard。
	ApplyMutation(ctx context.Context, mutation StoreMutation) error
	// Exists 判断指定 key 是否存在。
	Exists(ctx context.Context, key string) (bool, error)
	// ExistsMulti 批量判断 key 是否存在，返回 map[key]exists。
	ExistsMulti(ctx context.Context, keys ...string) (map[string]bool, error)
	// Read 返回原始值，未命中返回 ErrCacheMiss；类型依次为 string、map[string]string、[]string 或 []ZMember。
	Read(ctx context.Context, key string, typ CacheType) (any, error)
	// RefreshLock 仅当锁值与持有者标识一致时续期锁。
	RefreshLock(ctx context.Context, key string, value string, ttl time.Duration) (bool, error)
	// ReleaseLock 仅当锁值与持有者标识一致时释放锁，避免误删其它实例刚抢到的锁。
	ReleaseLock(ctx context.Context, key string, value string) (bool, error)
}

// StoreValidator 定义 table-cache 构造期专用校验能力，避免碰撞自定义 Store 的通用 Validate 方法。
type StoreValidator interface {
	// ValidateTablecacheStore 校验 Store 配置能否安全服务 table-cache。
	ValidateTablecacheStore() error
}

// refreshSnapshot 保存业务值和读取前观察到的完成代际；两个 Ready 分别区分缺失与合法空值。
type refreshSnapshot struct {
	Value       any    // Value 是已命中的业务原始值
	ValueReady  bool   // ValueReady 表示业务值完整命中
	Result      string // Result 是读取业务值前观察到的完成代际
	ResultReady bool   // ResultReady 表示完成代际存在
}

// CollectionPageStore 提供可选分页能力，也是 Manager 执行局部 Hash 读取的前置能力。
type CollectionPageStore interface {
	// ReadPage 返回原始值和游标；Hash/Set 可能返回空页，只有 Cursor=0 才表示扫描完成。
	ReadPage(ctx context.Context, key string, typ CacheType, options ReadPageOptions) (ReadPageResult, error)
}

// HashFieldsStore 定义带锁删除部分 Hash 字段的能力。
// RedisStore 默认实现该接口；fields 回源为空时必须删除请求范围内的旧值，不能把过期字段继续当成命中。
type HashFieldsStore interface {
	// DeleteHashFields 仅在全部 guard 仍归当前请求持有时删除指定 Hash 字段，并清除该 Hash 的字段空值 registry。
	DeleteHashFields(ctx context.Context, guards []LockGuard, key string, registryKey string, fields []string) error
}

// PrefixIndexStore 定义按前缀安全超集索引删除的能力，用于大 keyspace 下绕开全库 SCAN。
// 未实现此接口时，Manager 只有在显式允许 SCAN 且实现 GuardedPatternStore 时才能降级删除。
type PrefixIndexStore interface {
	// DeletePrefixIndexKeys 删除实际存在的成员 key；失去完整性证据时返回 ErrPrefixIndexUntrusted，禁止猜测剩余范围。
	// guards 必须与同索引的追加、全量替换共用同一提交锁，避免删除期间发布新成员。
	DeletePrefixIndexKeys(ctx context.Context, indexKey string, count int64, guards []LockGuard) (int64, error)
}

// PrefixReplaceStore 定义前缀目标的安全全量替换能力。
// 实现必须先完整校验并写入新数据，再删除不在 KeepKeys 中的旧数据；失败时允许保留冗余数据，但不能先清空旧前缀。
type PrefixReplaceStore interface {
	// ReplacePrefix 写入当前快照并删除旧快照中不再保留的 key，返回实际删除数量。
	ReplacePrefix(ctx context.Context, mutation PrefixReplaceMutation) (int64, error)
}

// PrefixReplaceMutation 描述一次前缀全量快照替换。
// RedisStore 启用索引时拒绝 Entries/KeepKeys 中的精确 key "\x00tcm:pidx"，该值已被索引哨兵占用。
type PrefixReplaceMutation struct {
	Guards         []LockGuard   // Guards 须包含与同索引追加、删除共用的提交锁，每批写删都校验 owner
	Prefix         string        // Prefix 是全量替换的业务前缀，用于校验分布式 Redis 的同槽约束
	Entries        []Entry       // Entries 是待写快照；全部校验通过后才开始写入，跨批失败可能留下部分新数据
	KeepKeys       []string      // KeepKeys 指定清理时额外保留的实际 key；Entries 的 key 也会自动保留
	DeletePatterns []string      // DeletePatterns 是旧索引不可信时用于枚举旧 key 的已转义 Redis glob pattern
	IndexKey       string        // IndexKey 是索引 manifest key；空值关闭本次索引维护
	ReadyKey       string        // ReadyKey 表示索引已完成重建；仍需校验 manifest、活跃位图及分片哨兵
	IndexTTL       time.Duration // IndexTTL 是索引可信窗口，分片成员会保留更长的安全窗口
	ScanCount      int64         // ScanCount 是索引或 keyspace 分页枚举的单批建议数量
}

// MarkerReplaceStore 定义 String marker 与旧缓存的一致切换能力，guard 校验必须与写删原子执行。
type MarkerReplaceStore interface {
	// ReplaceWithMarker 先写入 marker，成功后再删除同槽旧 key。
	ReplaceWithMarker(ctx context.Context, guards []LockGuard, marker Entry, deleteKeys ...string) error
}

// FieldsEmptyStore 定义字段组合的独立空值有效期，不能把某一组合为空推广到整个 Hash。
type FieldsEmptyStore interface {
	// ReplaceFieldsWithEmpty 在同一锁栅栏内删除请求字段并更新组合有效期，其它字段和有效组合保持不变。
	ReplaceFieldsWithEmpty(ctx context.Context, guards []LockGuard, key string, registryKey string, fieldsID string, fields []string, ttl time.Duration) error
	// HasFieldsEmpty 判断字段组合是否仍在有效期内。
	HasFieldsEmpty(ctx context.Context, registryKey string, fieldsID string) (bool, error)
}

// GuardedPatternStore 定义带锁 owner 原子校验的 SCAN 删除能力。
type GuardedPatternStore interface {
	// DeletePatternGuarded 仅在全部 guard 仍归当前请求持有时删除每批匹配 key。
	DeletePatternGuarded(ctx context.Context, pattern string, count int64, guards []LockGuard) (int64, error)
}

// PrefixMutationValidator 在回源前校验前缀全量写删能否安全执行。
type PrefixMutationValidator interface {
	// ValidatePrefixMutation 拒绝无法与前缀锁原子提交的分布式跨槽前缀。
	ValidatePrefixMutation(ctx context.Context, prefix string) error
}

// PrefixMutationTopologyStore 暴露无需网络探测的前缀原子提交拓扑能力。
type PrefixMutationTopologyStore interface {
	// AllowsPrefixMutation 声明无需探测的前缀能力；另有 PrefixMutationValidator 时 Manager 会在回源前调用它。
	AllowsPrefixMutation(prefix string) bool
}

// LockGuard 表示一次 Redis 提交必须仍持有的分布式锁 owner。
type LockGuard struct {
	Key   string // Key 是刷新锁 Redis key
	Owner string // Owner 是抢锁前生成且仅当前请求持有的随机标识
}

// StoreMutation 描述一次缓存刷新或清理需要提交到底层 Store 的变更集合。
type StoreMutation struct {
	Guards       []LockGuard           // Guards 是业务写删同一原子边界内必须校验的锁 owner
	DeleteKeys   []string              // DeleteKeys 是需要删除的真实 Redis key 列表，来源于旧业务 key、空值元信息或重建结果元信息
	WriteEntries []Entry               // WriteEntries 是需要写入的缓存条目，来源于 Loader 结果或内部元信息
	AddIndex     []PrefixIndexMutation // AddIndex 在业务写入前登记；非空登记且未传 Guards 时返回 ErrInvalidConfig
}

// PrefixIndexMutation 只追加索引成员，在线删除保留旧成员以免覆盖并发写入的登记。
// 调用方须与同索引的替换、删除共用提交锁并持有至调用结束，同一 owner 不得并发复用。
// RedisStore 只校验 guard 的 owner；通过 Manager 调用时由 Manager 协调锁域。
type PrefixIndexMutation struct {
	IndexKey string        // IndexKey 是索引入口；空值忽略本项，否则由它派生活跃位图和分片 key
	TTL      time.Duration // TTL 是安全超集索引加入成员时刷新的有效保留时间，由 Store 校验
	// Keys 清理空白后无成员则忽略本项；RedisStore 拒绝精确值 "\x00tcm:pidx"，不限制其它含 NUL 的 key。
	Keys []string
}

// Metrics 由请求路径同步调用；实现须支持并发，避免阻塞，也不能将原始 key 用作高基数标签。
type Metrics interface {
	// RecordRefresh 记录一次刷新执行的结果与耗时。
	RecordRefresh(ctx context.Context, index string, result string, duration time.Duration)
	// RecordCacheHit 记录底层命中；一次读穿可能在回源前后分别采样，逻辑结果见 LookupMetrics。
	RecordCacheHit(ctx context.Context, index string)
	// RecordCacheMiss 记录底层未命中，空值占位也计入此项。
	RecordCacheMiss(ctx context.Context, index string)
	// RecordLockFailed 记录一次分布式锁竞争失败次数。
	RecordLockFailed(ctx context.Context, index string)
}

// ExtendedMetrics 定义可选的细分指标接口；实现后 Manager 会自动记录更丰富的生产排障指标。
type ExtendedMetrics interface {
	Metrics
	// RecordLoaderError 记录加载器回源错误次数与错误信息。
	RecordLoaderError(ctx context.Context, index string, err error)
	// RecordEmptyMarkerWrite 记录空值占位写入次数。
	RecordEmptyMarkerWrite(ctx context.Context, index string)
	// RecordWaitTimeout 记录等待其它实例重建超时次数。
	RecordWaitTimeout(ctx context.Context, index string)
	// RecordPrefixWait 记录单 key 等待前缀提交锁的次数，持锁方也可能是其它单 key 提交或前缀删除。
	RecordPrefixWait(ctx context.Context, index string)
	// RecordPrefixRetry 记录单 key 刷新因前缀全量刷新而重试的次数。
	RecordPrefixRetry(ctx context.Context, index string)
	// RecordPrefixDelete 记录前缀删除次数与删除 key 数量。
	RecordPrefixDelete(ctx context.Context, index string, prefix string, count int64)
	// RecordRefreshEntryCount 记录单次刷新写入条数。
	RecordRefreshEntryCount(ctx context.Context, index string, count int)
}

// LookupMetrics 定义读取链路细分指标接口，用于区分 hit/miss/empty 与读穿刷新触发次数。
type LookupMetrics interface {
	Metrics
	// RecordLookupState 记录读取最终状态（hit/miss/empty）。
	RecordLookupState(ctx context.Context, index string, state LookupState)
	// RecordLookupRefreshTriggered 按 miss 后参与刷新的调用计数，包含等待或复用结果的调用，不等于 Loader 执行次数。
	RecordLookupRefreshTriggered(ctx context.Context, index string)
}

// RefreshBatchMetrics 定义批量刷新与全量刷新任务的汇总指标接口。
type RefreshBatchMetrics interface {
	Metrics
	// RecordRefreshBatch 记录批量刷新/全量刷新任务的汇总信息。
	RecordRefreshBatch(ctx context.Context, mode string, result string, total int, success int, failed int)
}

// ScanFallbackMetrics 定义前缀删除降级全库扫描的可选指标。
type ScanFallbackMetrics interface {
	Metrics
	// RecordScanFallback 记录一次 DeleteByPrefix 索引未命中后的 SCAN 降级。
	RecordScanFallback(ctx context.Context, index string, prefix string)
}

// Logger 定义可选的 printf 风格日志接口。
// go-utils.Logger 应通过 WithGoUtilsLogger 接入。
type Logger interface {
	// Infof 输出信息日志。
	Infof(format string, args ...any)
	// Warnf 输出警告日志。
	Warnf(format string, args ...any)
}

// Encoder 编码 String 的非字符串输入及复杂集合成员；须支持并发，原生集合标量会绕过它。
type Encoder func(value any) (string, error)

// Decoder 接收 String 原始字节或集合的 JSON，须支持并发；String 写入 *string 时不经过它。
type Decoder func(data []byte, dest any) error
