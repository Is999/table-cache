package tablecache

import (
	"context"
	"time"
)

const (
	// TypeString 表示 Redis String 缓存类型。
	TypeString CacheType = "string"
	// TypeHash 表示 Redis Hash 缓存类型。
	TypeHash CacheType = "hash"
	// TypeList 表示 Redis List 缓存类型。
	TypeList CacheType = "list"
	// TypeSet 表示 Redis Set 缓存类型。
	TypeSet CacheType = "set"
	// TypeZSet 表示 Redis ZSet 缓存类型。
	TypeZSet CacheType = "zset"
)

const (
	// DefaultEmptyMarker 表示空值缓存占位符，用于缓存穿透保护。
	DefaultEmptyMarker = "__empty__"
)

const (
	// RebuildContextInheritCancel 表示重建上下文继承调用方取消信号。
	RebuildContextInheritCancel RebuildContextPolicy = iota
	// RebuildContextIgnoreCancel 保留上下文值，忽略调用方取消和期限；Loader 仍受自身超时限制。
	RebuildContextIgnoreCancel
)

const (
	// LookupStateHit 表示业务值完整命中，非 nil 目标已成功解码。
	LookupStateHit LookupState = "hit"
	// LookupStateMiss 表示缓存未命中，且当前没有空值占位。
	LookupStateMiss LookupState = "miss"
	// LookupStateEmpty 表示命中无源数据的空值占位；业务空集合占位返回 hit。
	LookupStateEmpty LookupState = "empty"
)

// CacheType 表示 Redis 目标数据结构类型。
type CacheType string

// RebuildContextPolicy 表示缓存重建上下文的取消信号策略。
type RebuildContextPolicy int

// LookupState 表示缓存读取状态。
type LookupState string

// Loader 从业务数据源返回快照；无数据返回空切片或 ErrNotFound，其它错误阻止写回。
// 不同 key 可并发调用，具体数据源须响应 ctx 的取消和超时。
type Loader func(ctx context.Context, params LoadParams) ([]Entry, error)

// Target 描述注册时的缓存目标；Manager 持有归一化后的副本，修改原配置不会热更新。
type Target struct {
	Index            string        // Index 在 Manager 内唯一；为空时取逻辑 Key 的首段并去除两端花括号
	Title            string        // Title 是缓存目标中文名称
	Key              string        // Key 是不含 Manager keyPrefix 的逻辑 key 或前缀，前缀型目标以冒号结尾
	KeyTitle         string        // KeyTitle 是不含 Manager keyPrefix 的展示模板，空值在管理列表中使用实际 Key
	Type             CacheType     // Type 是 Redis 数据结构类型，注册时为空则使用 String
	Remark           string        // Remark 是缓存用途说明
	TTL              time.Duration // TTL 是业务缓存基础过期时间，0 表示不过期
	Jitter           time.Duration // Jitter 是 TTL 的非负随机增量上限；0 沿用 Store 默认抖动，永久缓存不抖动
	EmptyTTL         time.Duration // EmptyTTL 是空值占位有效期；0 沿用 Manager 默认值，生效值至少为 1ms
	LoaderTimeout    time.Duration // LoaderTimeout 覆盖排队等槽和 Loader 执行，0 使用 Manager 默认超时
	RefreshAll       bool          // RefreshAll 控制 RefreshAll 是否包含此目标，不限制显式按 key 刷新
	AllowEmptyMarker bool          // AllowEmptyMarker 表示加载空数据时是否写入空值占位
	Loader           Loader        // Loader 为 nil 时可只读或单次覆盖；实际刷新时必须提供回源函数
}

// LoadParams 是 Loader 收到的归一化参数；Key 与 Target.Key 均已包含 Manager 命名空间。
type LoadParams struct {
	Target   Target   // Target 是当前命中的缓存目标配置
	Key      string   // Key 是本次请求刷新或读取的 Redis key
	Index    string   // Index 是缓存目标索引
	KeyParts []string // KeyParts 按冒号拆分前缀后的内容并保留空段；固定 key 或前缀根为非 nil 空切片
	Fields   []string // Fields 是排序去重后的 Hash 字段；为空表示读取或刷新整个 key
}

// LookupResult 表示一次缓存读取或“读取后按需刷新”的结果。
type LookupResult struct {
	State     LookupState `json:"state"`     // State 是本次读取最终状态
	Refreshed bool        `json:"refreshed"` // Refreshed 表示本次 miss 是否参与了刷新流程，包括执行、等待或复用同一轮结果
}

// LoadThroughOptions 仅覆盖本次读穿；除 Fields 外的显式覆盖项会隔离刷新合并，避免共享不同加载语义。
type LoadThroughOptions struct {
	Fields           []string              // Fields 仅支持单个 Hash key，前缀根不支持；去空白、排序、去重后传给 Loader，空值表示整 key
	Loader           Loader                // Loader 是本次调用临时覆盖的回源加载器，nil 表示继续使用 Target.Loader
	LoaderTimeout    time.Duration         // LoaderTimeout 大于 0 时覆盖目标超时；0 依次使用 Target 和 Manager 配置
	AllowEmptyMarker *bool                 // AllowEmptyMarker 控制本次 miss 回源是否允许写入空值占位，nil 表示沿用目标配置
	ContextPolicy    *RebuildContextPolicy // ContextPolicy 只控制刷新与回读的取消策略，初读仍用原 ctx；nil 沿用管理器配置
}

// LoadThroughItem 表示一条批量读穿请求；并发批次中各项应使用独立 Dest，避免同时写入同一对象。
type LoadThroughItem struct {
	Key     string             // Key 是本次批量读穿的目标缓存 key
	Dest    any                // Dest 为非 nil 指针时接收命中数据；nil 只取状态，miss/empty 不清空原对象
	Options LoadThroughOptions // Options 是当前 key 的读穿可选参数
}

// LoadThroughBatchOptions 表示一批读穿请求的批次级配置。
type LoadThroughBatchOptions struct {
	Concurrency    int                // Concurrency 是本批次读穿的并发度，0 表示沿用 Manager 默认配置，有效范围为0到256
	DefaultOptions LoadThroughOptions // DefaultOptions 按字段补齐条目选项；非零值或非 nil 指针覆盖默认值
}

// ReadPageOptions 表示集合类型分页读取配置。
type ReadPageOptions struct {
	Fields []string // Fields 在 Hash 读取中非空时使用 HMGET，忽略游标与 Match；返回 map 不含缺失字段
	Start  int64    // Start 是 List/ZSet 从 0 开始的下标，不支持 Redis 的负数倒序索引
	Stop   int64    // Stop 包含结束位置；0 按 Count 计算，读取首项需设置 Count=1
	Cursor uint64   // Cursor 是 Hash/Set 游标扫描的起始游标
	Match  string   // Match 是 Hash/Set 的 Redis glob 表达式；空值不筛选，不是字面前缀
	Count  int64    // Count 是 Hash/Set 扫描提示或 List/ZSet 默认范围长度；非正值取默认值，超出单页上限报错
}

// ReadPageResult 表示集合类型分页读取结果。
type ReadPageResult struct {
	Value  any    // Value 是当前页 Redis 原始值，类型与 Read 返回值保持一致
	Cursor uint64 // Cursor 是 Hash/Set 下一页游标；非 0 时即使当前页为空也需继续扫描
}

// LoadThroughBatchResult 表示单条批量读穿请求的执行结果。
type LoadThroughBatchResult struct {
	Key          string       `json:"key"`          // Key 是当前批量项的缓存 key
	LookupResult LookupResult `json:"lookupResult"` // LookupResult 是当前批量项的读取结果
	Error        error        `json:"-"`            // Error 是当前批量项的执行错误
}

// LoadThroughBatchSummary 表示一批读穿请求的汇总结果。
type LoadThroughBatchSummary struct {
	Total      int      `json:"total"`      // Total 是批量请求总数
	Success    int      `json:"success"`    // Success 是执行成功的条数
	Failed     int      `json:"failed"`     // Failed 是执行失败的条数
	Hit        int      `json:"hit"`        // Hit 是最终命中缓存数据的条数
	Miss       int      `json:"miss"`       // Miss 是最终仍未命中的条数
	Empty      int      `json:"empty"`      // Empty 是命中空值占位的条数
	Refreshed  int      `json:"refreshed"`  // Refreshed 是批次中参与刷新流程的条数
	FailedKeys []string `json:"failedKeys"` // FailedKeys 是执行失败的 key 列表
}

// LoadThroughBatchError 表示批量读穿存在失败项的聚合错误。
type LoadThroughBatchError struct {
	Summary LoadThroughBatchSummary // Summary 是当前批量结果的汇总信息
}

// Error 返回批量读穿聚合错误描述。
func (e *LoadThroughBatchError) Error() string {
	return "tablecache批量读穿存在失败项"
}

// HasError 返回当前批量汇总是否包含失败项。
func (s LoadThroughBatchSummary) HasError() bool {
	return s.Failed > 0
}

// RefreshBatchResult 表示单条批量刷新请求的执行结果。
type RefreshBatchResult struct {
	Key   string `json:"key"` // Key 是当前批量项的缓存 key
	Error error  `json:"-"`   // Error 是当前批量项的执行错误
}

// RefreshBatchSummary 表示一批刷新请求的汇总结果。
type RefreshBatchSummary struct {
	Total      int      `json:"total"`      // Total 是批量请求总数
	Success    int      `json:"success"`    // Success 是执行成功的条数
	Failed     int      `json:"failed"`     // Failed 是执行失败的条数
	FailedKeys []string `json:"failedKeys"` // FailedKeys 是执行失败的 key 列表
}

// RefreshBatchError 表示批量刷新存在失败项的聚合错误。
type RefreshBatchError struct {
	Summary RefreshBatchSummary // Summary 是当前批量刷新结果的汇总信息
}

// Error 返回批量刷新聚合错误描述。
func (e *RefreshBatchError) Error() string {
	return "tablecache批量刷新存在失败项"
}

// HasError 返回当前批量刷新汇总是否包含失败项。
func (s RefreshBatchSummary) HasError() bool {
	return s.Failed > 0
}

// SummarizeLoadThroughBatchResults 按输入顺序汇总，失败 key 保留重复项。
func SummarizeLoadThroughBatchResults(results []LoadThroughBatchResult) LoadThroughBatchSummary {
	summary := LoadThroughBatchSummary{
		Total:      len(results),
		FailedKeys: make([]string, 0), // 空批次仍输出 JSON 数组。
	}
	for _, result := range results {
		// 失败项可能携带中间状态，不能计入命中或已刷新数量。
		if result.Error != nil {
			summary.Failed++
			summary.FailedKeys = append(summary.FailedKeys, result.Key)
			continue
		}
		summary.Success++
		if result.LookupResult.Refreshed {
			summary.Refreshed++
		}
		switch result.LookupResult.State {
		case LookupStateHit:
			summary.Hit++
		case LookupStateMiss:
			summary.Miss++
		case LookupStateEmpty:
			summary.Empty++
		}
	}
	return summary
}

// SummarizeRefreshBatchResults 仅按 Error 判定成功，失败 key 保留输入顺序及重复项。
func SummarizeRefreshBatchResults(results []RefreshBatchResult) RefreshBatchSummary {
	summary := RefreshBatchSummary{
		Total:      len(results),
		FailedKeys: make([]string, 0),
	}
	for _, result := range results {
		if result.Error != nil {
			summary.Failed++
			summary.FailedKeys = append(summary.FailedKeys, result.Key)
			continue
		}
		summary.Success++
	}
	return summary
}

// Entry 表示一次 Redis 写入；通过 Manager 回源时，零值 Type、TTL 和 Jitter 先继承 Target 配置。
type Entry struct {
	Key       string        // Key 是最终写入的 Redis key
	Type      CacheType     // Type 是最终写入的 Redis 数据结构类型
	Value     any           // Value 按 Type 接收标量、字符串 key 的 map、切片或 ZMember 集合
	TTL       time.Duration // TTL 直接交给 Store 时 0 表示持久化；经 Manager 时 0 继承 Target.TTL
	Jitter    time.Duration // Jitter 为非负 TTL 增量；继承后仍为 0 时使用 Store 默认比例
	Overwrite *bool         // Overwrite 的 nil/true 表示替换；false 仅允许 Hash/Set/ZSet，且仍更新整个 key 的 TTL
}

// ZMember 表示 Redis ZSet 成员与分数。
type ZMember struct {
	Member any     // Member 经 Store 编码为 Redis 成员，同值成员只保留一次
	Score  float64 // Score 决定升序位置，不允许 NaN 或无穷值
}

// Bool 返回布尔指针，便于 Entry.Overwrite 显式设置 false。
func Bool(value bool) *bool {
	return &value
}

// RebuildPolicy 返回重建上下文策略指针，便于 LoadThroughOptions 显式设置单次调用策略。
func RebuildPolicy(value RebuildContextPolicy) *RebuildContextPolicy {
	return &value
}

// Item 表示缓存管理页可展示的缓存目标。
type Item struct {
	Index    string `json:"index"`    // Index 是缓存目标索引
	Title    string `json:"title"`    // Title 是缓存目标展示名称
	Key      string `json:"key"`      // Key 是注册后的固定 Redis key 或 Redis key 前缀
	KeyTitle string `json:"keyTitle"` // KeyTitle 是 Redis key 展示模板
	Type     string `json:"type"`     // Type 是 Redis 数据类型
	Remark   string `json:"remark"`   // Remark 是缓存说明
}

// item 为管理列表生成配置副本，不暴露 Loader 和运行参数。
func (t Target) item() Item {
	keyTitle := t.KeyTitle
	if keyTitle == "" {
		keyTitle = t.Key
	}
	return Item{
		Index:    t.Index,
		Title:    t.Title,
		Key:      t.Key,
		KeyTitle: keyTitle,
		Type:     string(t.Type),
		Remark:   t.Remark,
	}
}
