package tablecache

import (
	"context"
	"strings"
	"time"

	"github.com/Is999/go-utils/errors"
)

// DeleteByKey 删除指定 Redis key；前缀删除请使用 DeleteByPrefix。
func (m *Manager) DeleteByKey(ctx context.Context, key string) error {
	key = strings.TrimSpace(key)
	if key == "" {
		return nil
	}
	params, err := m.resolveForMutation(key, nil)
	if err != nil {
		return errors.Tag(err)
	}
	// params.Key 是 resolve 后的实际 Redis key，删除业务 key 与内部元信息必须使用同一个命名空间。
	key = params.Key
	target := params.Target
	return m.withExclusiveRefreshLock(ctx, target, key, nil, func(lockCtx context.Context, refreshGuard LockGuard) (bool, error) {
		keys := make([]string, 0, 10)
		keys = append(keys, key, m.emptyKey(key), m.emptyCollectionKey(key), m.fieldsEmptyKey(key))
		keys = m.appendRefreshResults(keys, key)
		// 固定目标无前缀代际或索引提交，删除成功即可放锁，避免下一次读穿等待旧租约。
		if store, ok := m.store.(*RedisStore); ok && !target.isPrefix() {
			err := store.deleteAndRelease(lockCtx, refreshGuard, keys)
			return err == nil, err
		}
		return false, m.withPrefixCommitLock(lockCtx, target, false, func(commitCtx context.Context, commitGuard LockGuard) error {
			guards := commitLockGuards(refreshGuard, commitGuard)
			if commitGuard.Key != "" {
				if err := m.writePrefixMemberDeleteEpoch(commitCtx, target, guards); err != nil {
					return errors.Tag(err)
				}
			}
			// 根快照可能已提交但尚未放锁。成员代际只能拦截在途提交，已发布的
			// 三种根完成标记必须与成员一起删除，避免后到的全量请求复用旧快照。
			if commitGuard.Key != "" && key != target.Key {
				keys = m.appendRefreshResults(keys, target.Key)
			}
			return m.deleteTargetKeys(commitCtx, guards, keys...)
		})
	})
}

// appendRefreshResults 枚举整键的三种完成范围。字段组合沿用初读代际和自身 TTL。
func (m *Manager) appendRefreshResults(keys []string, key string) []string {
	return append(keys,
		m.refreshResultKey(key, nil, refreshOptions{requested: true}),
		m.refreshResultKey(key, nil, refreshOptions{missTriggered: true}),
		m.refreshResultKey(key, nil, refreshOptions{}),
	)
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
	store, ok := m.store.(GuardedPatternStore)
	if !ok {
		return errors.Wrapf(ErrPrefixDeleteUnsupported, "Store不支持带锁校验的前缀删除")
	}
	// patterns 覆盖业务缓存 key 与 tablecache 内部元信息 key，并对 Redis glob 字符做字面量转义。
	scanCtx, patterns := prefixScan(ctx, target.Key)
	// 索引尾部验信失败前可能已删除部分 key；整次成功后合并索引与 SCAN 的实际数量。
	totalCount, deleteErr := runDeleteBatch(scanCtx, len(patterns), m.prefixDeleteConcurrencyValue(), func(ctx context.Context, index int) (int64, error) {
		// 每个索引只领取一次。首次调度前已取消的请求不产生扫描指标和日志。
		if index == 0 {
			m.recordScanFallback(ctx, target.Index, target.Key)
			if m.logger != nil {
				message := m.eventMessage("prefix_scan_fallback", target.Index, target.Key)
				m.logger.Warnf("%s", message)
			}
		}
		pattern := patterns[index]
		count, err := store.DeletePatternGuarded(ctx, pattern, m.scanCount, guards)
		if err != nil {
			return 0, errors.Wrapf(err, "删除前缀缓存pattern[%s]失败", pattern)
		}
		return count, nil
	})
	if deleteErr != nil {
		return errors.Tag(deleteErr)
	}
	m.recordPrefixDelete(ctx, target.Index, target.Key, indexCount+totalCount)
	return nil
}

// prefixDeleteConcurrencyValue 将同时执行的 SCAN 数量限制在 worker 上限内。
func (m *Manager) prefixDeleteConcurrencyValue() int {
	if m.prefixDeleteConcurrency <= 0 {
		return defaultPrefixDeleteConcurrency
	}
	return min(m.prefixDeleteConcurrency, maxWorkerConcurrency)
}

// deletePrefixByIndex 在索引可信时按前缀 key 索引删除，避免 Redis keyspace 特别大时执行全库 SCAN。
func (m *Manager) deletePrefixByIndex(ctx context.Context, target Target, guards []LockGuard) (int64, bool, error) {
	store, ok := m.prefixIndexStore()
	if !ok || !target.isPrefix() {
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
		if err := m.store.ApplyMutation(ctx, StoreMutation{Guards: guards, DeleteKeys: []string{readyKey}}); err != nil {
			return 0, false, errors.Tag(err)
		}
		return 0, false, nil
	}
	// 前缀提交锁覆盖遍历和尾部验信；Store 只计实际删除数，失败也可能已删除部分 key。
	count, err := store.DeletePrefixIndexKeys(ctx, indexKey, m.scanCount, guards)
	if err != nil {
		if errors.Is(err, ErrPrefixIndexUntrusted) {
			if deleteErr := m.store.ApplyMutation(ctx, StoreMutation{Guards: guards, DeleteKeys: []string{readyKey}}); deleteErr != nil {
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
	if !target.isFullPrefix(key) {
		return nil
	}
	if _, ok := m.prefixIndexStore(); !ok {
		return nil
	}
	mutation := StoreMutation{
		Guards: guards,
		WriteEntries: []Entry{{
			Key:   m.prefixIndexReadyKey(target),
			Type:  TypeString,
			Value: time.Now().Format(time.RFC3339Nano),
			TTL:   m.prefixKeyIndexTTL,
		}},
	}
	return errors.Tag(m.store.ApplyMutation(ctx, mutation))
}

// prefixIndexStore 返回可选索引能力；关闭索引或 Store 未实现时返回 false。
func (m *Manager) prefixIndexStore() (PrefixIndexStore, bool) {
	if !m.prefixKeyIndex || m.store == nil {
		return nil, false
	}
	store, ok := m.store.(PrefixIndexStore)
	return store, ok
}

// allowsPrefixMutation 判断当前目标是否存在合法的跨 key 前缀写删路径。
func (m *Manager) allowsPrefixMutation(target Target) bool {
	if !target.isPrefix() {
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

// prefixIndexKey 保留完整物理前缀及其原有 tag，RedisStore 据此派生活跃位图及成员分片。
func (m *Manager) prefixIndexKey(target Target) string {
	return metaKeyRoot + ":pidx:" + target.Key
}

// prefixIndexReadyKey 使用独立角色前缀，避免 manifest 与另一命名空间的完成标记重名。
func (m *Manager) prefixIndexReadyKey(target Target) string {
	return metaKeyRoot + ":pidx_ready:" + target.Key
}
