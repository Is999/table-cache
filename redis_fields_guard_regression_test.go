package tablecache

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// TestRedisFieldsRegistryKeyBoundaries 覆盖 registry 与业务 key 重叠拒绝及正常字段失效。
func TestRedisFieldsRegistryKeyBoundaries(t *testing.T) {
	for _, topology := range []string{"memory", "single", "cluster"} {
		t.Run(topology, func(t *testing.T) {
			client := collectionTestClient(t, topology)
			store := NewRedisStore(client, WithDefaultJitterRatio(0))
			// 随机 hash tag 隔离数据，同时让 guard、业务 key 和 registry 在 Cluster 上同槽。
			prefix := fmt.Sprintf("itc:{fields-boundary:%d}:", time.Now().UnixNano())
			key, emptyKey, registryKey := prefix+"hash", prefix+"empty", prefix+"registry"
			guard := LockGuard{Key: prefix + "lock", Owner: "fields-boundary-owner"}
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := client.Unlink(ctx, key, emptyKey, registryKey, guard.Key).Err(); err != nil {
					t.Errorf("clean field keys: %v", err)
				}
			})
			if err := client.Set(testContext(), guard.Key, guard.Owner, time.Minute).Err(); err != nil {
				t.Fatal(err)
			}
			guards := []LockGuard{guard}
			t.Run("delete overlap", func(t *testing.T) {
				if err := client.HSet(testContext(), key, "name", "alice", "status", "active").Err(); err != nil {
					t.Fatal(err)
				}
				if err := client.PExpire(testContext(), key, time.Hour).Err(); err != nil {
					t.Fatal(err)
				}
				if err := store.DeleteHashFields(testContext(), guards, " "+key, key+" ", []string{"name"}); err == nil {
					t.Error("DeleteHashFields accepted a registry key equal to the business key")
				}
				if values := client.HGetAll(testContext(), key).Val(); len(values) != 2 || values["name"] != "alice" || values["status"] != "active" {
					t.Errorf("rejected delete changed Hash fields: %v", values)
				}
				if ttl := client.PTTL(testContext(), key).Val(); ttl < 59*time.Minute || ttl > time.Hour {
					t.Errorf("rejected delete changed TTL: %s", ttl)
				}
			})
			t.Run("empty overlap", func(t *testing.T) {
				if err := store.ReplaceFieldsWithEmpty(testContext(), guards, " "+emptyKey, emptyKey+" ", "name", []string{"name"}, time.Minute); err == nil {
					t.Error("ReplaceFieldsWithEmpty accepted a registry key equal to the business key")
				}
				if kind := client.Type(testContext(), emptyKey).Val(); kind != "none" {
					t.Errorf("rejected empty marker created a business key of type %s", kind)
				}
			})
			t.Run("distinct keys", func(t *testing.T) {
				if err := client.HSet(testContext(), key, "name", "alice", "status", "active").Err(); err != nil {
					t.Fatal(err)
				}
				if err := client.PExpire(testContext(), key, time.Hour).Err(); err != nil {
					t.Fatal(err)
				}
				if err := store.ReplaceFieldsWithEmpty(testContext(), guards, key, registryKey, "name", []string{"name"}, time.Minute); err != nil {
					t.Fatal(err)
				}
				if empty, err := store.HasFieldsEmpty(testContext(), registryKey, "name"); err != nil || !empty {
					t.Fatalf("field empty marker = %t, %v", empty, err)
				}
				if values := client.HGetAll(testContext(), key).Val(); len(values) != 1 || values["status"] != "active" {
					t.Fatalf("empty replacement changed unrelated fields: %v", values)
				}
				// 模拟重新回填字段，删除入口必须同时清掉该字段和先前的组合负缓存。
				if err := client.HSet(testContext(), key, "name", "updated").Err(); err != nil {
					t.Fatal(err)
				}
				if err := store.DeleteHashFields(testContext(), guards, key, registryKey, []string{"name"}); err != nil {
					t.Fatal(err)
				}
				if values := client.HGetAll(testContext(), key).Val(); len(values) != 1 || values["status"] != "active" {
					t.Errorf("field delete changed unrelated fields: %v", values)
				}
				if ttl := client.PTTL(testContext(), key).Val(); ttl < 59*time.Minute || ttl > time.Hour {
					t.Errorf("field invalidation changed business TTL: %s", ttl)
				}
				if exists := client.Exists(testContext(), registryKey).Val(); exists != 0 {
					t.Error("field delete retained an old empty registry")
				}
			})
		})
	}
}
