package tablecache

import (
	"context"
	"testing"
	"time"
)

// 无显式 tag 的物理 key 使用完整原始字节哈希；guard 以相同字节作 tag 时，公开扫描删除必须可以提交。
func TestRedisStoreRawKeySlot(t *testing.T) {
	client := collectionTestClient(t, "cluster")
	store := NewRedisStore(client, WithDefaultJitterRatio(0))
	name := "itc:raw-slot:" + newLockValue()
	rawKey := " " + name + " "
	guard := LockGuard{Key: "itc:raw-slot:guard:{" + rawKey + "}", Owner: newLockValue()}
	// 只清理本次随机原始 key 与锁，不扫描公共命名空间；两者的真实槽号在写入前确认。
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for _, key := range []string{rawKey, guard.Key} {
			if err := client.Unlink(ctx, key).Err(); err != nil {
				t.Errorf("clean raw slot key: %v", err)
			}
		}
	})
	rawSlot, err := client.ClusterKeySlot(testContext(), rawKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	guardSlot, err := client.ClusterKeySlot(testContext(), guard.Key).Result()
	if err != nil {
		t.Fatal(err)
	}
	if rawSlot != guardSlot {
		t.Fatalf("fixture is cross-slot: raw=%d guard=%d", rawSlot, guardSlot)
	}
	if acquired, _, err := store.AcquireRefreshLock(testContext(), guard.Key, guard.Owner, time.Minute); err != nil || !acquired {
		t.Fatalf("acquire guard = %t, %v", acquired, err)
	}
	if err := client.Set(testContext(), rawKey, "original", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(testContext(), 5*time.Second)
	defer cancel()
	// 字符类保留模式两端的字面空格，避免公开 pattern 清理改变本次匹配范围。
	deleted, err := store.DeletePatternGuarded(ctx, "[ ]"+EscapeRedisGlobLiteral(name)+"[ ]", 1, []LockGuard{guard})
	if err != nil || deleted != 1 {
		t.Fatalf("same-slot physical delete = %d, %v; want 1, nil", deleted, err)
	}
	if owner, err := client.Get(testContext(), guard.Key).Result(); err != nil || owner != guard.Owner {
		t.Fatalf("guard changed: owner=%q error=%v", owner, err)
	}
	if exists, err := client.Exists(testContext(), rawKey).Result(); err != nil || exists != 0 {
		t.Fatalf("raw key remains: exists=%d error=%v", exists, err)
	}
}
