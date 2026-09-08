package tablecache

import (
	"context"
	"testing"
	"time"
)

// acquireTestLockGuard 使用真实 owner 校验，为测试变更提供有效 guard。
func acquireTestLockGuard(t testing.TB, store Store, scope string) []LockGuard {
	t.Helper()
	key := tablecacheMetaKey("test:lock", scope)
	owner := newLockValue()
	locked, _, err := store.AcquireRefreshLock(context.Background(), key, owner, time.Minute)
	if err != nil || !locked {
		t.Fatalf("AcquireRefreshLock(%s) = %v,%v", key, locked, err)
	}
	t.Cleanup(func() {
		// 测试 context 此时可能已取消，释放锁使用独立 context。
		_, _ = store.ReleaseLock(context.Background(), key, owner)
	})
	return []LockGuard{{Key: key, Owner: owner}}
}

// commitTestPrefixIndex 使用真实测试锁提交索引 manifest，覆盖生产方法的 fencing 契约。
func commitTestPrefixIndex(t testing.TB, store *RedisStore, indexKey string, ttl time.Duration) error {
	t.Helper()
	return store.commitPrefixIndex(context.Background(), indexKey, ttl, acquireTestLockGuard(t, store, "index-commit:"+indexKey))
}
