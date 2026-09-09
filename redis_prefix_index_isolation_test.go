package tablecache

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/Is999/go-utils/errors"
	"github.com/redis/go-redis/v9"
)

// 不同 manifest 即使仅相差尾冒号，也不能把各自业务前缀合并为同一个删除范围。
func TestRedisPrefixIndexDistinctNamesRemainIsolated(t *testing.T) {
	for _, topology := range []string{"memory", "single", "cluster"} {
		t.Run(topology, func(t *testing.T) {
			var client redis.UniversalClient
			if topology == "memory" {
				server := runStandaloneRedis(t)
				client = redis.NewClient(&redis.Options{Addr: server.Addr()})
				t.Cleanup(func() { _ = client.Close() })
			} else {
				client = collectionTestClient(t, topology)
			}
			store := NewRedisStore(client, WithDefaultJitterRatio(0))
			// 三种拓扑共用真实 guard；随机固定 tag 隔离业务、索引和锁，清理只使用本次确切 key。
			prefix := "itc:{index-isolation:" + newLockValue() + "}:"
			guards := acquireTestLockGuard(t, store, prefix+"commit")
			firstIndex, secondIndex := prefix+"index", prefix+"index:"
			firstKey, secondKey := prefix+"first:row", prefix+"second:row"
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := client.Unlink(ctx, firstKey, secondKey, firstIndex, secondIndex,
					prefixIndexActiveKey(firstIndex), prefixIndexActiveKey(secondIndex),
					prefixIndexShardKey(firstIndex, prefixIndexMemberShard(firstKey)),
					prefixIndexShardKey(secondIndex, prefixIndexMemberShard(secondKey)), guards[0].Key,
				).Err(); err != nil {
					t.Errorf("clean isolation keys: %v", err)
				}
			})
			for _, item := range []struct{ index, prefix, key string }{
				{firstIndex, prefix + "first:", firstKey},
				{secondIndex, prefix + "second:", secondKey},
			} {
				if _, err := store.ReplacePrefix(testContext(), PrefixReplaceMutation{
					Guards: guards, Prefix: item.prefix, IndexKey: item.index, IndexTTL: time.Hour,
					Entries:        []Entry{{Key: item.key, Type: TypeString, Value: item.key}},
					DeletePatterns: []string{RedisPrefixPattern(item.prefix)},
				}); err != nil {
					t.Fatalf("ReplacePrefix(%q) error = %v", item.index, err)
				}
			}
			deleted, err := store.DeletePrefixIndexKeys(testContext(), firstIndex, 100, guards)
			if err != nil || deleted != 1 {
				t.Fatalf("DeletePrefixIndexKeys(first) = %d, %v, want 1, nil", deleted, err)
			}
			if value, err := client.Get(testContext(), secondKey).Result(); err != nil || value != secondKey {
				t.Fatalf("second business value = %q, %v, want preserved %q", value, err, secondKey)
			}
			if deleted, err := store.DeletePrefixIndexKeys(testContext(), secondIndex, 100, guards); err != nil || deleted != 1 {
				t.Fatalf("DeletePrefixIndexKeys(second) = %d, %v, want 1, nil", deleted, err)
			}

		})
	}
}

// 公开 IndexKey 可以等于另一索引的内部 key；覆盖后必须拒绝缺少完整证据的删除。
func TestRedisPrefixIndexManifestOverlapFailsClosed(t *testing.T) {
	for _, scenario := range []struct{ name, indexKey, role string }{
		{"tagged_active", "index:{roles}", "active"},
		{"tagged_shard", "index:{roles}", "shard"},
		{"plain_active", "index:roles", "active"},
		{"plain_shard", "index:roles", "shard"},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			role := scenario.role
			server := runStandaloneRedis(t)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = client.Close() })
			store := NewRedisStore(client, WithDefaultJitterRatio(0))
			guards := acquireTestLockGuard(t, store, "index-role-isolation")
			firstIndex, prefix := scenario.indexKey, "data:{roles}:first:"
			entries := make([]Entry, 0, 4)
			// 旧 manifest "1" 的位图只含 2/3/7，额外分片 0 可以证明旧实现会静默漏删。
			for _, shard := range []int{0, 2, 3, 7} {
				for index := 0; ; index++ {
					key := fmt.Sprintf("%srow:%d", prefix, index)
					if prefixIndexMemberShard(key) == shard {
						entries = append(entries, Entry{Key: key, Type: TypeString, Value: key})
						break
					}
				}
			}
			firstMutation := PrefixReplaceMutation{
				Guards: guards, Prefix: prefix, IndexKey: firstIndex, IndexTTL: time.Hour,
				Entries: entries, DeletePatterns: []string{RedisPrefixPattern(prefix)},
			}
			if _, err := store.ReplacePrefix(testContext(), firstMutation); err != nil {
				t.Fatalf("ReplacePrefix(first) error = %v", err)
			}
			secondIndex := prefixIndexActiveKey(firstIndex)
			if role == "shard" {
				secondIndex = prefixIndexShardKey(firstIndex, 0)
			}
			secondPrefix := "data:{roles}:second:"
			secondKey := secondPrefix + "row"
			if _, err := store.ReplacePrefix(testContext(), PrefixReplaceMutation{
				Guards: guards, Prefix: secondPrefix, IndexKey: secondIndex, IndexTTL: time.Hour,
				Entries:        []Entry{{Key: secondKey, Type: TypeString, Value: "second"}},
				DeletePatterns: []string{RedisPrefixPattern(secondPrefix)},
			}); err != nil {
				t.Fatalf("ReplacePrefix(second) error = %v", err)
			}
			deleted, err := store.DeletePrefixIndexKeys(testContext(), firstIndex, 100, guards)
			if deleted != 0 || err == nil {
				t.Fatalf("DeletePrefixIndexKeys(first) = %d, %v, want 0 and rejected incomplete evidence", deleted, err)
			}
			if role == "active" && !errors.Is(err, ErrPrefixIndexUntrusted) {
				t.Fatalf("active collision error = %v, want ErrPrefixIndexUntrusted", err)
			}
			if role == "shard" && !strings.Contains(err.Error(), "WRONGTYPE") {
				t.Fatalf("shard collision error = %v, want Redis WRONGTYPE", err)
			}
			for _, entry := range entries {
				if value, err := client.Get(testContext(), entry.Key).Result(); err != nil || value != entry.Value {
					t.Fatalf("first business value %q = %q, %v, want unchanged", entry.Key, value, err)
				}
			}
			// 位图重建可以覆盖另一 manifest，但那份 manifest 随即失信；ZSet 被 String 覆盖则不能补哨兵成功。
			_, rebuildErr := store.ReplacePrefix(testContext(), firstMutation)
			if role == "active" {
				if rebuildErr != nil {
					t.Fatalf("ReplacePrefix(first repair) error = %v", rebuildErr)
				}
				if deleted, err := store.DeletePrefixIndexKeys(testContext(), secondIndex, 100, guards); deleted != 0 || !errors.Is(err, ErrPrefixIndexUntrusted) {
					t.Fatalf("DeletePrefixIndexKeys(overwritten manifest) = %d, %v, want 0, ErrPrefixIndexUntrusted", deleted, err)
				}
			} else if rebuildErr == nil || !strings.Contains(rebuildErr.Error(), "WRONGTYPE") {
				t.Fatalf("ReplacePrefix(first repair) error = %v, want Redis WRONGTYPE", rebuildErr)
			}
			if value, err := client.Get(testContext(), secondKey).Result(); err != nil || value != "second" {
				t.Fatalf("second business value = %q, %v, want preserved second", value, err)
			}
		})
	}
}

// 这里只验证旧尾冒号布局的混合分片不被新布局复用，不承诺在线迁移任意旧 IndexKey。
func TestRedisPrefixIndexRebuildDoesNotReuseLegacyMixedShards(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	store := NewRedisStore(client, WithDefaultJitterRatio(0))
	guards := acquireTestLockGuard(t, store, "legacy-index-isolation")
	indexKey, prefix := "index:{legacy}", "data:{legacy}:first:"
	firstKey, secondKey := prefix+"row", "data:{legacy}:second:row"
	for _, key := range []string{firstKey, secondKey} {
		if err := client.Set(testContext(), key, key, time.Hour).Err(); err != nil {
			t.Fatal(err)
		}
		shard := prefixIndexMemberShard(key)
		// 旧实现会把 indexKey 与 indexKey+":" 的成员登记到这一组相同子 key。
		if err := client.SetBit(testContext(), indexKey+":active", int64(shard), 1).Err(); err != nil {
			t.Fatal(err)
		}
		if err := client.ZAdd(testContext(), fmt.Sprintf("%s:s:%02x", indexKey, shard),
			redis.Z{Score: prefixIndexSentinelScore, Member: prefixIndexSentinel},
			redis.Z{Score: float64(time.Now().UnixMilli()), Member: key},
		).Err(); err != nil {
			t.Fatal(err)
		}
	}
	for _, legacyIndex := range []string{indexKey, indexKey + ":"} {
		if err := client.Set(testContext(), legacyIndex, "1", time.Hour).Err(); err != nil {
			t.Fatal(err)
		}
	}
	if deleted, err := store.DeletePrefixIndexKeys(testContext(), indexKey, 100, guards); deleted != 0 || !errors.Is(err, ErrPrefixIndexUntrusted) {
		t.Fatalf("DeletePrefixIndexKeys(legacy) = %d, %v, want 0, ErrPrefixIndexUntrusted", deleted, err)
	}
	if _, err := store.ReplacePrefix(testContext(), PrefixReplaceMutation{
		Guards: guards, Prefix: prefix, IndexKey: indexKey, IndexTTL: time.Hour,
		Entries:        []Entry{{Key: firstKey, Type: TypeString, Value: "rebuilt"}},
		DeletePatterns: []string{RedisPrefixPattern(prefix)},
	}); err != nil {
		t.Fatalf("ReplacePrefix(rebuild) error = %v", err)
	}
	if deleted, err := store.DeletePrefixIndexKeys(testContext(), indexKey, 100, guards); err != nil || deleted != 1 {
		t.Fatalf("DeletePrefixIndexKeys(rebuilt) = %d, %v, want 1, nil", deleted, err)
	}
	if value, err := client.Get(testContext(), secondKey).Result(); err != nil || value != secondKey {
		t.Fatalf("other business value = %q, %v, want preserved %q", value, err, secondKey)
	}
	legacyShard := fmt.Sprintf("%s:s:%02x", indexKey, prefixIndexMemberShard(secondKey))
	if _, err := client.ZScore(testContext(), legacyShard, secondKey).Result(); err != nil {
		t.Fatalf("legacy member was read or cleaned by the new layout: %v", err)
	}
}

// 子 key 的角色后缀必须区分尾冒号、索引自身后缀及无 tag 布局，不能再次归一化出别名。
func TestRedisPrefixIndexChildKeyRolesRemainDistinct(t *testing.T) {
	indexKeys := []string{
		"index:{roles}", "index:{roles}:", "index:{roles}::",
		"index:{roles}:active", "index:{roles}:s:00", "index:{roles}:pidx:v2",
		"index:roles", "index:roles:",
	}
	children := make(map[string]string)
	for _, indexKey := range indexKeys {
		keys := []string{prefixIndexActiveKey(indexKey)}
		for shard := range prefixIndexShardCount {
			keys = append(keys, prefixIndexShardKey(indexKey, shard))
		}
		for _, key := range keys {
			if owner, exists := children[key]; exists {
				t.Fatalf("child key %q belongs to both %q and %q", key, owner, indexKey)
			}
			children[key] = indexKey
			if hasRedisClusterHashTag(indexKey) {
				if err := validateSameRedisSlot([]string{indexKey, key}); err != nil {
					t.Fatalf("tagged index %q and child %q no longer share a slot: %v", indexKey, key, err)
				}
			}
		}
	}
}
