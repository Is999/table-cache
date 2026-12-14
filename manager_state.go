package tablecache

import (
	"context"
	"reflect"
	"strings"
	"time"

	"github.com/Is999/go-utils/errors"
)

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
	if target.isPrefix() {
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

// emptyCollectionMarker 用原条目的过期策略保存空集合，单 key 写入与全量快照使用相同布局。
func (m *Manager) emptyCollectionMarker(entry Entry) Entry {
	return Entry{
		Key:    m.emptyCollectionKey(entry.Key),
		Type:   TypeString,
		Value:  m.emptyMarker,
		TTL:    entry.TTL,
		Jitter: entry.Jitter,
	}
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
	deleteKeys := []string{entry.Key, m.emptyKey(entry.Key), m.fieldsEmptyKey(entry.Key)}
	return m.replaceWithMarker(ctx, target, m.emptyCollectionMarker(entry), deleteKeys, guards)
}

// replaceWithMarker 通过同槽原子操作切换 marker，并以故障安全顺序维护前缀索引。
func (m *Manager) replaceWithMarker(ctx context.Context, target Target, marker Entry, deleteKeys []string, guards []LockGuard) error {
	store, ok := m.store.(MarkerReplaceStore)
	if !ok {
		return errors.Wrapf(ErrMarkerReplaceUnsupported, "缓存目标[%s]的Store不支持marker安全提交", target.Index)
	}
	// 先登记 marker，后续提交失败只会留下可清理的冗余索引成员。
	if add, ok := m.prefixIndexMutation(target, []string{marker.Key}, m.prefixKeyIndexTTL); ok {
		if err := m.store.ApplyMutation(ctx, StoreMutation{Guards: guards, AddIndex: []PrefixIndexMutation{add}}); err != nil {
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
	if !target.isFullPrefix(key) {
		keys = append(keys, key)
	}
	return m.deleteTargetKeys(ctx, guards, keys...)
}

// normalizeRefreshEntries 在任何业务写入前校验整批回源结果。
func (m *Manager) normalizeRefreshEntries(target Target, key string, fields []string, entries []Entry) ([]Entry, error) {
	// 默认值和字段写入策略只作用于副本，Loader 可继续持有原切片。
	normalized := make([]Entry, len(entries))
	seenKeys := make(map[string]struct{}, len(entries))
	for index, entry := range entries {
		entry.Key = strings.TrimSpace(entry.Key)
		entry = m.withTargetDefaults(target, entry)
		if err := m.validateRefreshEntryScope(target, entry); err != nil {
			return nil, errors.Tag(err)
		}
		if err := validateEntryConfig(target, entry); err != nil {
			return nil, errors.Tag(err)
		}
		if entry.Type != target.Type {
			return nil, errors.Wrapf(ErrInvalidConfig, "缓存目标[%s]不能写入类型[%s]", target.Index, entry.Type)
		}
		if target.isPrefix() && key != target.Key && entry.Key != key {
			return nil, errors.Wrapf(ErrEntryKeyOutOfScope, "缓存目标[%s]单key刷新只能写入请求key[%s]", target.Index, key)
		}
		if isEmptyCollectionEntry(entry) && entry.Overwrite != nil && !*entry.Overwrite {
			return nil, errors.Wrapf(ErrInvalidConfig, "缓存目标[%s]空集合不能使用增量写入", target.Index)
		}
		if target.isFullPrefix(key) && entry.Overwrite != nil && !*entry.Overwrite {
			return nil, errors.Wrapf(ErrInvalidConfig, "缓存目标[%s]全量快照不能使用增量写入", target.Index)
		}
		// 重复 key 会让同一快照的结果依赖写入顺序。
		if _, ok := seenKeys[entry.Key]; ok {
			return nil, errors.Wrapf(ErrInvalidConfig, "缓存目标[%s]返回了重复key[%s]", target.Index, entry.Key)
		}
		seenKeys[entry.Key] = struct{}{}
		if len(fields) > 0 {
			if len(entries) != 1 {
				return nil, errors.Wrapf(ErrPartialHashUnsupported, "fields刷新key[%s]必须返回一条Entry", key)
			}
			var err error
			entry, err = normalizePartialHashEntry(key, fields, entry)
			if err != nil {
				return nil, errors.Tag(err)
			}
		}
		normalized[index] = entry
	}
	return normalized, nil
}

// writeRefreshEmptyMarker 按请求范围写负缓存，字段占位不能删除同 Hash 的其它字段。
func (m *Manager) writeRefreshEmptyMarker(ctx context.Context, target Target, key string, fields []string, guards []LockGuard) error {
	if len(fields) > 0 {
		return m.writeFieldsEmptyMarker(ctx, target, key, fields, guards)
	}
	return m.writeHiddenEmptyMarker(ctx, target, key, guards)
}

// refreshWriteEntries 用元信息保存 Redis 无法持久化的空集合。
func (m *Manager) refreshWriteEntries(entries []Entry) []Entry {
	// 全量快照已在 normalizeRefreshEntries 复制。首次遇到空集合后再收集占位，
	// 利用已读位置压紧普通条目，保留普通值在前、占位在后的提交顺序。
	writeEntries := entries[:0]
	var markers []Entry
	for _, entry := range entries {
		if isEmptyCollectionEntry(entry) {
			markers = append(markers, m.emptyCollectionMarker(entry))
			continue
		}
		writeEntries = append(writeEntries, entry)
	}
	return append(writeEntries, markers...)
}

// replacePrefixEntries 安全替换前缀快照；Store 不支持时拒绝破坏性降级。
func (m *Manager) replacePrefixEntries(ctx context.Context, target Target, entries []Entry, guards []LockGuard) error {
	store, ok := m.store.(PrefixReplaceStore)
	if !ok {
		return errors.Wrapf(ErrPrefixReplaceUnsupported, "缓存目标[%s]的Store不支持安全前缀替换", target.Index)
	}
	writeEntries := m.refreshWriteEntries(entries)
	// keepKeys 使用实际落库的 key；空集合保留占位，旧业务值仍需删除。
	keepKeys := make([]string, 0, len(writeEntries))
	for _, entry := range writeEntries {
		keepKeys = append(keepKeys, entry.Key)
	}
	indexKey := ""
	readyKey := ""
	indexTTL := time.Duration(0)
	if m.prefixKeyIndex {
		indexKey = m.prefixIndexKey(target)
		readyKey = m.prefixIndexReadyKey(target)
		indexTTL = m.prefixKeyIndexTTL
	}
	scanCtx, patterns := prefixScan(ctx, target.Key)
	deleted, err := store.ReplacePrefix(scanCtx, PrefixReplaceMutation{
		Guards:         guards,
		Prefix:         target.Key,
		Entries:        writeEntries,
		KeepKeys:       keepKeys,
		DeletePatterns: patterns,
		IndexKey:       indexKey,
		ReadyKey:       readyKey,
		IndexTTL:       indexTTL,
		ScanCount:      m.scanCount,
	})
	if err != nil {
		return errors.Tag(err)
	}
	m.recordPrefixDelete(ctx, target.Index, target.Key, deleted)
	m.recordRefreshEntryCount(ctx, target.Index, len(entries))
	return nil
}
