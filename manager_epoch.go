package tablecache

import (
	"context"

	"github.com/Is999/go-utils/errors"
)

// refreshEpochSnapshot 表示刷新启动时看到的删除/前缀代际，用于写回前识别显式删除或全量刷新交错。
type refreshEpochSnapshot struct {
	prefixRefresh      string // prefixRefresh 是同前缀全量刷新代际
	prefixDelete       string // prefixDelete 是当前前缀显式删除代际
	prefixMemberDelete string // prefixMemberDelete 是前缀成员显式删除代际，仅约束全量刷新
}

// prepareRefreshSnapshot 在短提交锁内采样回源前代际，代际丢失后禁止按旧快照提交。
func (m *Manager) prepareRefreshSnapshot(ctx context.Context, target Target, key string, refreshGuard LockGuard) (refreshEpochSnapshot, error) {
	if !m.allowsPrefixMutation(target) {
		return refreshEpochSnapshot{}, nil
	}
	var snapshot refreshEpochSnapshot
	recordWait := key != target.Key
	err := m.withPrefixCommitLock(ctx, target, recordWait, func(commitCtx context.Context, commitGuard LockGuard) error {
		var err error
		snapshot, err = m.prepareRefreshEpochs(commitCtx, target, key, commitLockGuards(refreshGuard, commitGuard))
		return errors.Tag(err)
	})
	return snapshot, errors.Tag(err)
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
	prefixDeleteEpoch, err := m.ensureDeleteEpoch(ctx, m.prefixDeleteEpochKey(target.Key), guards)
	if err != nil {
		return refreshEpochSnapshot{}, errors.Tag(err)
	}
	// 成员删除只会使整组快照过期，单个成员刷新已持有自己的刷新锁。
	var prefixMemberDeleteEpoch string
	if key == target.Key {
		prefixMemberDeleteEpoch, err = m.ensureDeleteEpoch(ctx, m.prefixMemberDeleteEpochKey(target.Key), guards)
		if err != nil {
			return refreshEpochSnapshot{}, errors.Tag(err)
		}
	}
	return refreshEpochSnapshot{
		prefixRefresh:      prefixEpoch,
		prefixDelete:       prefixDeleteEpoch,
		prefixMemberDelete: prefixMemberDeleteEpoch,
	}, nil
}

// preparePrefixRefreshEpoch 在全量回源前推进代际使旧单 key 结果失效，单 key 回源仅确保代际存在。
func (m *Manager) preparePrefixRefreshEpoch(ctx context.Context, target Target, key string, guards []LockGuard) (string, error) {
	// 全量刷新必须推进代际；单成员只在代际缺失时初始化。
	if key != target.Key {
		epoch, err := m.readPrefixRefreshEpoch(ctx, target)
		if err != nil || epoch != "" {
			return epoch, errors.Tag(err)
		}
	}
	return m.advancePrefixEpoch(ctx, target, guards)
}

// validateRefreshEpochs 在提交锁内核对代际，阻止回源期间失效的快照写回。
func (m *Manager) validateRefreshEpochs(ctx context.Context, target Target, key string, epochs refreshEpochSnapshot) error {
	if err := refreshContextError(ctx); err != nil {
		return errors.Tag(err)
	}
	if !m.allowsPrefixMutation(target) {
		return nil
	}
	fullPrefix := key == target.Key
	missingMemberEpoch := fullPrefix && epochs.prefixMemberDelete == ""
	if epochs.prefixRefresh == "" || epochs.prefixDelete == "" || missingMemberEpoch {
		return errors.Wrapf(ErrRefreshInvalidated, "缓存前缀[%s]刷新代际快照不完整", target.Key)
	}
	prefixDeleteEpoch, err := m.readDeleteEpoch(ctx, m.prefixDeleteEpochKey(target.Key))
	if err != nil {
		return errors.Tag(err)
	}
	// 显式删除必须终止旧刷新，不能通过重试把已删数据重新写入。
	if prefixDeleteEpoch != epochs.prefixDelete {
		return errors.Wrapf(ErrRefreshInvalidated, "缓存前缀[%s]刷新期间发生显式删除", target.Key)
	}
	if fullPrefix {
		prefixMemberDeleteEpoch, err := m.readDeleteEpoch(ctx, m.prefixMemberDeleteEpochKey(target.Key))
		if err != nil {
			return errors.Tag(err)
		}
		if prefixMemberDeleteEpoch != epochs.prefixMemberDelete {
			return errors.Wrapf(ErrRefreshInvalidated, "缓存前缀[%s]全量刷新期间发生成员删除", target.Key)
		}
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
	if !target.isPrefix() {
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
	if !target.isPrefix() {
		return nil
	}
	return m.writeEpoch(ctx, m.prefixEpochKey(target.Key), epoch, guards)
}

// advancePrefixEpoch 推进前缀代际，使提交锁外加载的旧快照在后续提交时失效。
func (m *Manager) advancePrefixEpoch(ctx context.Context, target Target, guards []LockGuard) (string, error) {
	if !target.isPrefix() {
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
	if !target.isPrefix() {
		return nil
	}
	return m.writeEpoch(ctx, m.prefixDeleteEpochKey(target.Key), newLockValue(), guards)
}

// writePrefixMemberDeleteEpoch 记录前缀成员删除，阻断加载中的旧全量快照提交。
func (m *Manager) writePrefixMemberDeleteEpoch(ctx context.Context, target Target, guards []LockGuard) error {
	if !target.isPrefix() {
		return nil
	}
	return m.writeEpoch(ctx, m.prefixMemberDeleteEpochKey(target.Key), newLockValue(), guards)
}

// ensureDeleteEpoch 在提交锁保护下读取或建立删除代际。
func (m *Manager) ensureDeleteEpoch(ctx context.Context, key string, guards []LockGuard) (string, error) {
	epoch, err := m.readDeleteEpoch(ctx, key)
	if err != nil || epoch != "" {
		return epoch, errors.Tag(err)
	}
	epoch = newLockValue()
	if err := m.writeEpoch(ctx, key, epoch, guards); err != nil {
		return "", errors.Tag(err)
	}
	return epoch, nil
}

// writeEpoch 在同一锁校验和保留期下写入刷新或删除代际。
func (m *Manager) writeEpoch(ctx context.Context, key string, epoch string, guards []LockGuard) error {
	entry := Entry{Key: key, Type: TypeString, Value: epoch, TTL: m.prefixEpochTTL}
	mutation := StoreMutation{Guards: guards, WriteEntries: []Entry{entry}}
	return errors.Tag(m.store.ApplyMutation(ctx, mutation))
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
