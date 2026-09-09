package tablecache

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"
)

// TestRedisHashFieldsBatches 覆盖字段批界和可调大上限，确保批量删除仍与负缓存变更共用 owner 校验。
func TestRedisHashFieldsBatches(t *testing.T) {
	for _, topology := range []string{"memory", "single", "cluster"} {
		t.Run(topology, func(t *testing.T) {
			client := collectionTestClient(t, topology)
			store := NewRedisStore(client, WithDefaultJitterRatio(0), WithMaxCollectionReadCount(10000), WithMaxCollectionWriteCount(10001))
			for _, count := range []int{255, 256, 257, 10000} {
				for _, operation := range []string{"delete", "empty"} {
					t.Run(fmt.Sprintf("%s/%d", operation, count), func(t *testing.T) {
						// 随机同槽 key 隔离真实 Redis 数据，清理不依赖已结束的测试 context。
						prefix := fmt.Sprintf("itc:{fields-batch:%d}:", time.Now().UnixNano())
						key, registryKey := prefix+"hash", prefix+"registry"
						guard := LockGuard{Key: prefix + "lock", Owner: "fields-batch-owner"}
						t.Cleanup(func() {
							ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
							defer cancel()
							if err := client.Unlink(ctx, key, registryKey, guard.Key).Err(); err != nil {
								t.Errorf("clean field keys: %v", err)
							}
						})
						if acquired, _, err := store.AcquireRefreshLock(testContext(), guard.Key, guard.Owner, time.Minute); err != nil || !acquired {
							t.Fatalf("AcquireRefreshLock() = %t, %v", acquired, err)
						}
						fields := make([]string, count)
						values := make(map[string]string, count+1)
						values["keep"] = "untouched"
						for index := range fields {
							fields[index] = fmt.Sprintf("field:%05d", count-index)
							values[fields[index]] = "old"
						}
						fieldsBefore := slices.Clone(fields)
						guards := []LockGuard{guard}
						if err := store.ApplyMutation(testContext(), StoreMutation{
							Guards:       guards,
							WriteEntries: []Entry{{Key: key, Type: TypeHash, Value: values, TTL: time.Hour}},
						}); err != nil {
							t.Fatal(err)
						}
						// 旧组合比本次负缓存活得更久，替换不得缩短它；普通删除则须清空整个 registry。
						if err := store.ReplaceFieldsWithEmpty(testContext(), guards, key, registryKey, "prior", []string{"missing"}, 10*time.Minute); err != nil {
							t.Fatal(err)
						}
						priorScore, err := client.ZScore(testContext(), registryKey, "prior").Result()
						if err != nil {
							t.Fatal(err)
						}
						mutate := func(guards []LockGuard) error {
							if operation == "delete" {
								return store.DeleteHashFields(testContext(), guards, key, registryKey, fields)
							}
							return store.ReplaceFieldsWithEmpty(testContext(), guards, key, registryKey, "batch", fields, 2*time.Minute)
						}

						// 失效 owner 必须在首批字段或 registry 变动之前被拒绝。
						if err := mutate([]LockGuard{{Key: guard.Key, Owner: "expired-owner"}}); !errors.Is(err, ErrRefreshLockLost) {
							t.Fatalf("stale owner error = %v, want ErrRefreshLockLost", err)
						}
						if remaining, err := client.HLen(testContext(), key).Result(); err != nil || remaining != int64(count+1) {
							t.Fatalf("stale owner changed fields: count=%d, error=%v", remaining, err)
						}
						if score, err := client.ZScore(testContext(), registryKey, "prior").Result(); err != nil || score != priorScore {
							t.Fatalf("stale owner changed prior marker: score=%v, error=%v", score, err)
						}
						if size, err := client.ZCard(testContext(), registryKey).Result(); err != nil || size != 1 {
							t.Fatalf("stale owner changed registry: size=%d, error=%v", size, err)
						}
						if err := mutate(guards); err != nil {
							t.Fatalf("%s %d fields: %v", operation, count, err)
						}
						if remaining, err := client.HGetAll(testContext(), key).Result(); err != nil || len(remaining) != 1 || remaining["keep"] != "untouched" {
							t.Fatalf("remaining Hash = %v, error=%v", remaining, err)
						}
						if ttl, err := client.PTTL(testContext(), key).Result(); err != nil || ttl < 59*time.Minute || ttl > time.Hour {
							t.Fatalf("business TTL = %s, error=%v", ttl, err)
						}
						if !slices.Equal(fields, fieldsBefore) {
							t.Fatal("field mutation reordered caller input")
						}
						if operation == "delete" {
							if exists, err := client.Exists(testContext(), registryKey).Result(); err != nil || exists != 0 {
								t.Fatalf("deleted registry exists=%d, error=%v", exists, err)
							}
							return
						}
						if empty, err := store.HasFieldsEmpty(testContext(), registryKey, "batch"); err != nil || !empty {
							t.Fatalf("new empty marker = %t, error=%v", empty, err)
						}
						if score, err := client.ZScore(testContext(), registryKey, "prior").Result(); err != nil || score != priorScore {
							t.Fatalf("prior marker score = %v, want %v; error=%v", score, priorScore, err)
						}
						if ttl, err := client.PTTL(testContext(), registryKey).Result(); err != nil || ttl < 9*time.Minute || ttl > 10*time.Minute {
							t.Fatalf("registry TTL = %s, error=%v", ttl, err)
						}
					})
				}
			}
		})
	}
}
