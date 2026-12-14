package tablecache

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"reflect"
	"slices"
	"strconv"
	"strings"

	"github.com/Is999/go-utils/errors"
)

// normalizeFields 与 Store 字段读取共用清理规则；先复制再排序，无有效字段时按整 key 处理。
func normalizeFields(fields []string) []string {
	return uniqueSortedKeys(cleanRedisKeys(fields))
}

// fieldsID 接收已归一化的字段集合，以字节长度前缀避免字段内容造成签名歧义。
func fieldsID(fields []string) string {
	capacity := len(fields)
	for _, field := range fields {
		capacity += len(field)
	}
	body := make([]byte, 0, capacity)
	for _, field := range fields {
		body = binary.AppendUvarint(body, uint64(len(field)))
		body = append(body, field...)
	}
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

// refreshReadyName 构造本地 flight 的 key 和字段范围，长度前缀防止业务 key 与作用域分隔符混淆。
func (m *Manager) refreshReadyName(key string, fields []string) string {
	key = strings.TrimSpace(key)
	if key == "" {
		key = "unknown"
	}
	if len(fields) == 0 {
		return "key:" + strconv.Itoa(len(key)) + ":" + key + "|scope:full"
	}
	return "key:" + strconv.Itoa(len(key)) + ":" + key + "|scope:fields:" + fieldsID(fields)
}

// refreshRequestName 按刷新来源隔离 flight，避免复用不同的空值语义。
func (m *Manager) refreshRequestName(key string, fields []string, options refreshOptions) string {
	name := m.refreshReadyName(key, fields) + "|scope=" + options.scope()
	if options.flightToken != "" {
		// 单次覆盖项可能改变加载语义，必须独立于同 key 的其它请求。
		return name + "|request=" + options.flightToken
	}
	if options.sampledResult && options.observedResultReady {
		// 初读时已看到该代际的请求，不能合入还可以复用它的旧请求。整键和字段读取都遵守这一边界。
		return name + "|observed=" + options.observedResult
	}
	return name
}

// hasLoadThroughOverride 将显式覆盖的刷新独立执行；Fields 已用集合签名隔离，无需另加请求标识。
func hasLoadThroughOverride(options LoadThroughOptions) bool {
	return options.Loader != nil || options.LoaderTimeout != 0 || options.AllowEmptyMarker != nil || options.ContextPolicy != nil
}

// validateFieldsRequest 在回源前确认 Store 能完成字段读取和空结果清理。
func (m *Manager) validateFieldsRequest(target Target, key string, fields []string) error {
	if len(fields) == 0 {
		return nil
	}
	// fields 不能把前缀全量刷新降为单 Hash 操作。
	if target.isFullPrefix(key) {
		return errors.Wrapf(ErrPartialHashUnsupported, "缓存目标[%s]的前缀全量入口不支持fields", target.Index)
	}
	if target.Type != TypeHash {
		return errors.Wrapf(ErrPartialHashUnsupported, "缓存目标[%s]不是Hash类型", target.Index)
	}
	if _, ok := m.store.(CollectionPageStore); !ok {
		return errors.Wrapf(ErrPartialHashUnsupported, "缓存目标[%s]的Store不支持HMGET", target.Index)
	}
	if _, ok := m.store.(HashFieldsStore); !ok {
		return errors.Wrapf(ErrPartialHashUnsupported, "缓存目标[%s]的Store不支持安全删除Hash字段", target.Index)
	}
	// 关闭负缓存时只需安全删除字段，不强制自定义 Store 实现 registry。
	if target.AllowEmptyMarker {
		if _, ok := m.store.(FieldsEmptyStore); !ok {
			return errors.Wrapf(ErrPartialHashUnsupported, "缓存目标[%s]的Store不支持fields空值registry", target.Index)
		}
	}
	return nil
}

// storeFields 让自定义 Store 只接触字段副本，避免读取或提交改写后续回读范围。内置 Store 自行复制。
func (m *Manager) storeFields(fields []string) []string {
	if _, builtin := m.store.(*RedisStore); builtin {
		return fields
	}
	return slices.Clone(fields)
}

// readLookupValue 按请求范围读取缓存；fields 缺少任一字段都视为 miss。
func (m *Manager) readLookupValue(ctx context.Context, params *LoadParams) (any, error) {
	if len(params.Fields) == 0 {
		return m.store.Read(ctx, params.Key, params.Target.Type)
	}
	store, ok := m.store.(CollectionPageStore)
	if !ok {
		return nil, errors.Tag(ErrPartialHashUnsupported)
	}
	page, err := store.ReadPage(ctx, params.Key, TypeHash, ReadPageOptions{Fields: m.storeFields(params.Fields)})
	if err != nil {
		return nil, errors.Tag(err)
	}
	values, ok := page.Value.(map[string]string)
	if !ok {
		return nil, errors.Errorf("缓存key[%s]的fields读取结果类型错误", params.Key)
	}
	// 仅判断数量会把等量的其它字段误当作本次命中。
	if !matchesHashFields(params.Fields, values) {
		return nil, errors.Tag(ErrCacheMiss)
	}
	return values, nil
}

// normalizePartialHashEntry 要求完整返回且仅返回请求字段。
func normalizePartialHashEntry(key string, fields []string, entry Entry) (Entry, error) {
	if entry.Key != key || entry.Type != TypeHash {
		return Entry{}, errors.Wrapf(ErrPartialHashUnsupported, "fields刷新只能写当前Hash key[%s]", key)
	}
	if entry.Overwrite != nil && *entry.Overwrite {
		return Entry{}, errors.Wrapf(ErrPartialHashUnsupported, "fields刷新不能覆盖整个Hash key[%s]", key)
	}
	// 常用字符串 Hash 可直接查表。字段未归一化或集合不同时，沿用下方校验以优先报告越界字段。
	if values, ok := entry.Value.(map[string]string); ok && matchesHashFields(fields, values) {
		entry.Overwrite = new(false)
		return entry, nil
	}
	value := reflect.ValueOf(entry.Value)
	if value.Kind() != reflect.Map || value.Type().Key().Kind() != reflect.String {
		return Entry{}, errors.Wrapf(ErrPartialHashUnsupported, "fields刷新key[%s]必须返回字符串key的map", key)
	}
	want := make(map[string]struct{}, len(fields))
	for _, field := range fields {
		want[field] = struct{}{}
	}
	iterator := value.MapRange()
	for iterator.Next() {
		field := iterator.Key().String()
		if _, ok := want[field]; !ok {
			return Entry{}, errors.Wrapf(ErrPartialHashUnsupported, "fields刷新key[%s]返回了未请求字段[%s]", key, field)
		}
	}
	// 字符串 map 的字段天然唯一；确认没有越界字段后，数量相等即可证明请求字段齐全。
	if value.Len() != len(want) {
		return Entry{}, errors.Wrapf(ErrPartialHashUnsupported, "fields刷新key[%s]未返回全部请求字段", key)
	}
	// 只替换本次字段，保留同一 Hash 中未请求的业务值。
	entry.Overwrite = new(false)
	return entry, nil
}

// matchesHashFields 以严格递增保证每个请求字段只计一次，等长且全部存在即可排除额外字段。
func matchesHashFields(fields []string, values map[string]string) bool {
	if len(fields) != len(values) {
		return false
	}
	for i, field := range fields {
		if i > 0 && fields[i-1] >= field {
			return false
		}
		if _, ok := values[field]; !ok {
			return false
		}
	}
	return true
}

// fieldsEmptyKey 为一个业务 Hash 共用字段负缓存 registry，各字段集合由签名区分。
func (m *Manager) fieldsEmptyKey(key string) string {
	return tablecacheMetaKey("empty_fields", key)
}

// hasFieldsEmptyMarker 仅匹配完整字段集合的占位，整 key 请求或关闭负缓存时返回 false。
func (m *Manager) hasFieldsEmptyMarker(ctx context.Context, target Target, key string, fields []string) (bool, error) {
	if len(fields) == 0 || !target.AllowEmptyMarker {
		return false, nil
	}
	store, ok := m.store.(FieldsEmptyStore)
	if !ok {
		return false, errors.Tag(ErrPartialHashUnsupported)
	}
	return store.HasFieldsEmpty(ctx, m.fieldsEmptyKey(key), fieldsID(fields))
}

// writeFieldsEmptyMarker 删除请求字段并写入字段集合专属空值占位，其它业务字段保持不变。
func (m *Manager) writeFieldsEmptyMarker(ctx context.Context, target Target, key string, fields []string, guards []LockGuard) error {
	store, ok := m.store.(FieldsEmptyStore)
	if !ok {
		return errors.Tag(ErrPartialHashUnsupported)
	}
	registryKey := m.fieldsEmptyKey(key)
	// 先登记索引，后续占位提交失败只留下可清理的冗余成员。
	if indexMutation, ok := m.prefixIndexMutation(target, []string{registryKey}, m.prefixKeyIndexTTL); ok {
		if err := m.store.ApplyMutation(ctx, StoreMutation{Guards: guards, AddIndex: []PrefixIndexMutation{indexMutation}}); err != nil {
			return errors.Tag(err)
		}
	}
	ttl := target.EmptyTTL
	if ttl <= 0 {
		ttl = m.emptyTTL
	}
	return store.ReplaceFieldsWithEmpty(ctx, guards, key, registryKey, fieldsID(fields), m.storeFields(fields), ttl)
}
