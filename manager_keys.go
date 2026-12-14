package tablecache

import (
	"context"
	"strings"

	"github.com/Is999/go-utils/errors"
)

const (
	// metaKeyRoot 表示内部元信息 Redis key 根前缀，保持短前缀并与默认业务前缀 tc: 区分。
	metaKeyRoot = "tcm"
)

// lockKey 返回缓存重建锁 Redis key。
func (m *Manager) lockKey(key string) string {
	return tablecacheMetaKey("rebuild:lock", key)
}

// scope 统一进程内请求合并与 Redis 完成标记的来源标识，避免两处复用不同的刷新语义。
func (o refreshOptions) scope() string {
	if o.missTriggered {
		return "load_through"
	}
	if o.requested {
		return "requested"
	}
	return "scheduled"
}

// refreshResultKey 按主动刷新、批量全量刷新、读穿和字段集合隔离完成标记，单次覆盖时返回空 key。
func (m *Manager) refreshResultKey(key string, fields []string, options refreshOptions) string {
	if options.flightToken != "" {
		return ""
	}
	scope := options.scope()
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

// scanNamespaceKey 让透传请求上下文的 Store 装饰器保留本次扫描范围。
type scanNamespaceKey struct{}

// scanNamespace 只约束 Manager 生成的有歧义模式，装饰器复用上下文时其它 glob 仍按原样执行。
type scanNamespace struct {
	prefix   string   // prefix 是当前 Manager 已注册的完整物理前缀。
	patterns []string // patterns 独立保存需核对归属的模式，供各扫描任务并发只读。
}

// prefixScan 枚举业务值和五类元信息。锁和代际须保留以阻止旧刷新写回。
func prefixScan(ctx context.Context, prefix string) (context.Context, []string) {
	// 各角色共用已转义的业务前缀，仅结尾的星号有通配含义。
	glob := RedisPrefixPattern(prefix)
	tagged := hasRedisClusterHashTag(prefix)
	leadingTag := strings.HasPrefix(prefix, "{")
	kinds := [...]string{"empty", "empty_collection", "empty_fields", "rebuild:result", "rebuild:fields_result"}
	patterns := make([]string, 1, 1+2*len(kinds))
	patterns[0] = glob
	// 普通 key 的外层花括号可能和显式 tag 互相匹配。不能与交给 Store 的切片共用可写元素。
	scope := scanNamespace{prefix: prefix}
	if !tagged || leadingTag {
		scope.patterns = make([]string, len(kinds))
	}
	for i, kind := range kinds {
		head := metaKeyRoot + ":" + kind + ":"
		direct := head + glob
		if !tagged {
			// 普通前缀先扫外层包裹布局，再扫成员自带 hash tag 的直接布局。
			scope.patterns[i] = head + "{" + glob
			patterns = append(patterns, scope.patterns[i])
		} else if leadingTag {
			// 固定 tag 只有直接布局，且仅在 tag 位于最前面时需要核对归属。
			scope.patterns[i] = direct
		}
		patterns = append(patterns, direct)
	}
	if scope.patterns != nil {
		ctx = context.WithValue(ctx, scanNamespaceKey{}, scope)
	}
	return ctx, patterns
}

// foreignMetadata 区分外层包裹的普通 key 和以显式 tag 开头的物理 key。
// 例如 {tc:items:42} 是包裹后的 key，而 {tc:items:42}:value 是另一 Manager 的物理 key。
func foreignMetadata(key, prefix string) bool {
	if !strings.HasPrefix(key, metaKeyRoot+":") {
		return false
	}
	kind, body, wrapped := strings.Cut(key, ":{")
	if !wrapped {
		return false
	}
	// 普通成员的外层右括号之后只能有完成标记的固定段。显式 tag 后还带业务路径。
	_, suffix, closed := strings.Cut(body, "}")
	if !closed {
		return false
	}
	var tagged bool
	switch kind {
	case metaKeyRoot + ":empty", metaKeyRoot + ":empty_collection", metaKeyRoot + ":empty_fields":
		tagged = suffix != ""
	case metaKeyRoot + ":rebuild:result":
		tagged = strings.Count(suffix, ":") > 1
	case metaKeyRoot + ":rebuild:fields_result":
		tagged = strings.Count(suffix, ":") > 2
	default:
		// tag 位于业务 key 中间时，开头的命名空间已由 glob 限定。
		return false
	}
	return tagged != strings.HasPrefix(prefix, "{")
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
