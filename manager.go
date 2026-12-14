package tablecache

import (
	"encoding/json"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Is999/go-utils/errors"
	"golang.org/x/sync/singleflight"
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

// Manager 管理一组表数据缓存目标，负责刷新、锁保护、TTL 抖动与空值占位。
type Manager struct {
	store                   Store                // store 承接缓存与锁操作，连接生命周期由调用方管理
	ordered                 []Target             // ordered 保留配置顺序，便于列表展示和批量刷新
	fixedKeys               map[string]int       // fixedKeys 把固定物理 key 映射到 ordered 的下标
	prefixTargets           []Target             // prefixTargets 按物理 key 的字典序排列，供成员查询二分定位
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
	remoteWaiters           sync.Map             // remoteWaiters 从主动刷新合并键映射到首次退避内的一次性加入通知
}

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
	if err := manager.registerTargets(targets); err != nil {
		return nil, errors.Tag(err)
	}
	return manager, nil
}

// registerTargets 只在构造期保留 Index 去重表和前缀冲突证据，运行期按物理 key 查询。
func (m *Manager) registerTargets(targets []Target) error {
	// 只为实际声明的逻辑前缀记录首个成员。父前缀后注册时也能定位最早冲突项。
	firstMember := make(map[string]string)
	for i := range targets {
		key := strings.TrimSpace(targets[i].Key)
		if strings.HasSuffix(key, ":") {
			firstMember[key] = ""
		}
	}
	m.ordered = make([]Target, 0, len(targets))
	m.fixedKeys = make(map[string]int, len(targets)-len(firstMember))
	m.prefixTargets = make([]Target, 0, len(firstMember))
	m.prefixTargetsM = make(map[string]Target, len(firstMember))
	indexes := make(map[string]struct{}, len(targets))
	for _, target := range targets {
		normalized, err := normalizeTarget(target, m.emptyTTL)
		if err != nil {
			return errors.Tag(err)
		}
		if err := m.validateLogicalTargetNamespace(normalized); err != nil {
			return errors.Tag(err)
		}
		// 目标注册前统一转换成实际 Redis key 范围，后续匹配、删除和写回都基于同一命名空间判断。
		normalized = m.withKeyPrefixTarget(normalized)
		if err := validateRedisClusterHashTagKey(normalized.Key); err != nil {
			return errors.Tag(err)
		}
		if err := m.validateTargetRuntimeConfig(normalized); err != nil {
			return errors.Tag(err)
		}
		if _, duplicate := indexes[normalized.Index]; duplicate {
			return errors.Errorf("tablecache目标index重复: %s", normalized.Index)
		}
		indexes[normalized.Index] = struct{}{}
		if err := m.registerTarget(normalized, firstMember); err != nil {
			return errors.Tag(err)
		}
	}
	// 只排序查询用的副本，管理列表和批量刷新仍按注册顺序返回。
	slices.SortFunc(m.prefixTargets, func(a, b Target) int { return strings.Compare(a.Key, b.Key) })
	return nil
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
	if strings.HasPrefix(target.Key, m.keyPrefix) {
		return errors.Wrapf(ErrInvalidConfig, "缓存目标[%s]的Key必须是不含项目级前缀[%s]的逻辑key", target.Index, m.keyPrefix)
	}
	if strings.HasPrefix(target.KeyTitle, m.keyPrefix) {
		return errors.Wrapf(ErrInvalidConfig, "缓存目标[%s]的KeyTitle必须是不含项目级前缀[%s]的逻辑key", target.Index, m.keyPrefix)
	}
	return nil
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

// registerTarget 按注册顺序检查重复和包含关系，固定 key 间只需一次精确查询。
func (m *Manager) registerTarget(target Target, firstMember map[string]string) error {
	if _, duplicate := m.fixedKeys[target.Key]; duplicate {
		return errors.Errorf("tablecache目标key重复: %s", target.Key)
	}
	if len(firstMember) > 0 {
		// 前缀必须以冒号结尾。只检查当前 key 的段边界，跳过共同的 Manager 命名空间。
		logical := target.Key[len(m.keyPrefix):]
		for i := 0; i < len(logical); i++ {
			if logical[i] != ':' {
				continue
			}
			prefix := logical[:i+1]
			first, declared := firstMember[prefix]
			if !declared {
				continue
			}
			if first == "" {
				firstMember[prefix] = logical
				continue
			}
			// 同一范围内允许多个子项共存，直到前缀本身也被注册。
			if first == logical {
				return errors.Errorf("tablecache目标key重复: %s", target.Key)
			}
			if first == prefix || logical == prefix {
				return errors.Errorf("tablecache目标key存在重叠: %s <-> %s", m.keyPrefix+first, target.Key)
			}
		}
	}
	if target.isPrefix() {
		m.prefixTargetsM[target.Key] = target
		m.prefixTargets = append(m.prefixTargets, target)
	} else {
		m.fixedKeys[target.Key] = len(m.ordered)
	}
	m.ordered = append(m.ordered, target)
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

// isPrefix 判断注册范围是否包含整组成员，依据物理 key 末尾的冒号。
func (t *Target) isPrefix() bool {
	return strings.HasSuffix(t.Key, ":")
}

// isFullPrefix 区分前缀全量操作与单个成员操作，两者的提交和空值语义不同。
func (t *Target) isFullPrefix(key string) bool {
	return t.Key == key && t.isPrefix()
}

// resolveForRead 允许逻辑 key，只读取加上 Manager 前缀后的命名空间。
func (m *Manager) resolveForRead(key string, fields []string) (LoadParams, error) {
	key = m.withKeyPrefix(key)
	return m.resolvePhysical(key, fields)
}

// resolveForMutation 要求显式传入物理 key，避免逻辑 key 获得隐式写删权限。
func (m *Manager) resolveForMutation(key string, fields []string) (LoadParams, error) {
	key = strings.TrimSpace(key)
	if err := m.requireKeyPrefix(key); err != nil {
		return LoadParams{}, errors.Tag(err)
	}
	return m.resolvePhysical(key, fields)
}

// resolvePhysical 匹配实际 Redis key 并归一化读取字段；初次读取不解析 KeyParts，刷新阶段按需构造。
func (m *Manager) resolvePhysical(key string, fields []string) (LoadParams, error) {
	key = strings.TrimSpace(key)
	if key == "" {
		return LoadParams{}, errors.Tag(ErrTargetNotFound)
	}
	if err := validateRedisClusterHashTagKey(key); err != nil {
		return LoadParams{}, errors.Tag(err)
	}
	var target Target
	index, ok := m.fixedKeys[key]
	if ok {
		target = m.ordered[index]
	} else {
		// 注册时已排除包含关系，匹配前缀必是字典序中最后一个不大于 key 的目标。
		end := sort.Search(len(m.prefixTargets), func(i int) bool { return m.prefixTargets[i].Key > key })
		if end > 0 {
			target = m.prefixTargets[end-1]
			ok = strings.HasPrefix(key, target.Key)
		}
	}
	if ok {
		return LoadParams{Target: target, Index: target.Index, Key: key, Fields: normalizeFields(fields)}, nil
	}
	return LoadParams{}, errors.Wrapf(ErrTargetNotFound, "缓存key[%s]未配置", key)
}

// loadParams 保留前缀后缀中的空段；固定 key 和全前缀刷新返回非 nil 的空 KeyParts。
func (m *Manager) loadParams(target Target, key string, fields []string) LoadParams {
	parts := make([]string, 0)
	if target.isPrefix() && strings.HasPrefix(key, target.Key) {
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
		// 入口已完成归一化，Loader 拿到独立副本，不影响后续提交范围校验。
		Fields: slices.Clone(fields),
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
	target.Key = m.keyPrefix + target.Key
	if target.KeyTitle != "" {
		target.KeyTitle = m.keyPrefix + target.KeyTitle
	}
	return target
}
