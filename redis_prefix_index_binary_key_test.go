package tablecache

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/Is999/go-utils/errors"
	"github.com/redis/go-redis/v9"
)

// TestRedisStoreReplacePrefixScansSentinelNamedKey 区分 keyspace 中的真实 key 与索引内部成员。
func TestRedisStoreReplacePrefixScansSentinelNamedKey(t *testing.T) {
	for _, indexed := range []bool{false, true} {
		name := "without index"
		if indexed {
			name = "unready index"
		}
		t.Run(name, func(t *testing.T) {
			// 精确二进制 key 无法附加随机前缀；使用独立实例，不访问共享 Redis 的同名数据。
			server := runStandaloneRedis(t)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = client.Close() })
			store := NewRedisStore(client, WithDefaultJitterRatio(0))
			guards := acquireTestLockGuard(t, store, "binary-sentinel-scan")
			ctx, cancel := context.WithTimeout(testContext(), 5*time.Second)
			defer cancel()
			const key, keep, other = "\x00tcm:pidx", "\x00tcm:keep", "unrelated:key"
			for _, entry := range []Entry{
				{Key: key, Type: TypeString, Value: "stale"},
				{Key: keep, Type: TypeString, Value: "keep"},
				{Key: other, Type: TypeString, Value: "outside"},
			} {
				if err := store.ApplyMutation(ctx, StoreMutation{Guards: guards, WriteEntries: []Entry{entry}}); err != nil {
					t.Fatal(err)
				}
			}
			mutation := PrefixReplaceMutation{
				Guards: guards, Prefix: "\x00tcm:", KeepKeys: []string{keep},
				DeletePatterns: []string{RedisPrefixPattern("\x00tcm:")},
			}
			if indexed {
				// 缺少 ready 的索引必须通过 SCAN 对账，不能把真实 key 当成分片哨兵忽略。
				mutation.IndexKey = "tcm:pidx:binary-sentinel-scan"
				mutation.ReadyKey = "tcm:ready:binary-sentinel-scan"
				mutation.IndexTTL = time.Hour
			}
			if deleted, err := store.ReplacePrefix(ctx, mutation); err != nil || deleted != 1 {
				t.Errorf("ReplacePrefix = %d, %v; want 1, nil", deleted, err)
			}
			if count, err := client.Exists(ctx, key).Result(); err != nil || count != 0 {
				t.Errorf("stale binary key exists = %d, %v; want 0, nil", count, err)
			}
			for key, want := range map[string]string{keep: "keep", other: "outside"} {
				if value, err := client.Get(ctx, key).Result(); err != nil || value != want {
					t.Errorf("retained key %q = %q, %v; want %q, nil", key, value, err, want)
				}
			}
		})
	}
}

// TestRedisStoreRejectsReservedIndexMember 拒绝无法与哨兵区分的成员，整批预检不得留下前项索引或业务写入。
func TestRedisStoreRejectsReservedIndexMember(t *testing.T) {
	for _, mode := range []string{"add", "later add", "trimmed add", "replace entry", "replace keep"} {
		t.Run(mode, func(t *testing.T) {
			server := runStandaloneRedis(t)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = client.Close() })
			store := NewRedisStore(client, WithDefaultJitterRatio(0))
			guards := acquireTestLockGuard(t, store, "reserved-index-member")
			ctx, cancel := context.WithTimeout(testContext(), 5*time.Second)
			defer cancel()
			const oldKey, newKey, indexKey, readyKey = "rows:old", "rows:new", "index:rows", "ready:rows"
			replacement := PrefixReplaceMutation{
				Guards: guards, Prefix: "rows:", IndexKey: indexKey, ReadyKey: readyKey, IndexTTL: time.Hour,
				Entries:        []Entry{{Key: oldKey, Type: TypeString, Value: "old", TTL: time.Hour}},
				DeletePatterns: []string{RedisPrefixPattern("rows:")},
			}
			if _, err := store.ReplacePrefix(ctx, replacement); err != nil {
				t.Fatal(err)
			}
			if err := client.Set(ctx, readyKey, "ready", time.Hour).Err(); err != nil {
				t.Fatal(err)
			}
			mutation := StoreMutation{
				Guards: guards, DeleteKeys: []string{oldKey},
				WriteEntries: []Entry{{Key: newKey, Type: TypeString, Value: "new"}},
				AddIndex:     []PrefixIndexMutation{{IndexKey: indexKey, TTL: time.Hour, Keys: []string{"\x00tcm:pidx"}}},
			}
			switch mode {
			case "later add":
				mutation.AddIndex = append([]PrefixIndexMutation{{IndexKey: indexKey, TTL: time.Hour, Keys: []string{newKey}}}, mutation.AddIndex...)
			case "trimmed add":
				mutation.AddIndex[0].Keys[0] = " \x00tcm:pidx\t"
			case "replace entry":
				replacement.Entries = []Entry{{Key: "\x00tcm:pidx", Type: TypeString, Value: "new"}}
			case "replace keep":
				replacement.Entries = mutation.WriteEntries
				replacement.KeepKeys = []string{" \x00tcm:pidx\t"}
			}
			// 对拓扑已确认的 Store 计数全部 I/O，同时比较现有业务、锁和索引的完整状态。
			before := server.Dump()
			hook := &prefixIndexIOHook{}
			client.AddHook(hook)
			hook.record.Store(true)
			var err error
			if strings.HasPrefix(mode, "replace") {
				_, err = store.ReplacePrefix(ctx, replacement)
			} else {
				err = store.ApplyMutation(ctx, mutation)
			}
			hook.record.Store(false)
			if !errors.Is(err, ErrInvalidConfig) {
				t.Errorf("reserved member = %v; want ErrInvalidConfig", err)
			}
			if calls := hook.calls.Load(); calls != 0 {
				t.Errorf("rejected member sent %d Redis calls; want 0", calls)
			}
			if after := server.Dump(); after != before {
				t.Error("rejected member changed existing Redis state")
			}
		})
	}
}

// TestRedisStoreReservedIndexMemberBoundaries 保留空登记、TTL/guard 错误顺序和其它二进制 key 的索引能力。
func TestRedisStoreReservedIndexMemberBoundaries(t *testing.T) {
	for _, mode := range []string{"empty index", "short ttl", "missing guard", "binary member"} {
		t.Run(mode, func(t *testing.T) {
			server := runStandaloneRedis(t)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = client.Close() })
			store := NewRedisStore(client, WithDefaultJitterRatio(0))
			guards := acquireTestLockGuard(t, store, "reserved-index-boundary")
			ctx, cancel := context.WithTimeout(testContext(), 5*time.Second)
			defer cancel()
			const indexKey = "index:binary-boundary"
			key := "\x00tcm:pidx"
			mutation := StoreMutation{
				Guards:   guards,
				AddIndex: []PrefixIndexMutation{{IndexKey: indexKey, TTL: time.Hour, Keys: []string{key}}},
			}
			switch mode {
			case "empty index":
				mutation.AddIndex[0].IndexKey = " \t"
				mutation.AddIndex[0].TTL = time.Nanosecond
			case "short ttl":
				mutation.AddIndex[0].TTL = time.Nanosecond
				mutation.Guards = nil
			case "missing guard":
				mutation.Guards = nil
			case "binary member":
				key += ":business\x00"
				mutation.AddIndex[0].Keys[0] = key
			}
			mutation.WriteEntries = []Entry{{Key: key, Type: TypeString, Value: "value"}}
			err := store.ApplyMutation(ctx, mutation)
			switch mode {
			case "short ttl":
				if err == nil || !strings.Contains(err.Error(), "TTL不能小于1ms") || errors.Is(err, ErrInvalidConfig) {
					t.Errorf("short TTL = %v; want existing TTL error", err)
				}
			case "missing guard":
				if !errors.Is(err, ErrInvalidConfig) || !strings.Contains(err.Error(), "锁guard") {
					t.Errorf("missing guard = %v; want existing guard error", err)
				}
			default:
				if err != nil {
					t.Fatal(err)
				}
				if value, err := store.Read(ctx, key, TypeString); err != nil || value != "value" {
					t.Errorf("binary business value = %v, %v; want value, nil", value, err)
				}
			}
			if mode == "binary member" {
				// 普通含 NUL 成员仍应能建立可信索引，并由公开索引删除入口准确删除。
				if _, err := store.ReplacePrefix(ctx, PrefixReplaceMutation{
					Guards: guards, Prefix: "\x00tcm:", IndexKey: indexKey, IndexTTL: time.Hour,
					Entries: mutation.WriteEntries, DeletePatterns: []string{RedisPrefixPattern("\x00tcm:")},
				}); err != nil {
					t.Fatal(err)
				}
				if deleted, err := store.DeletePrefixIndexKeys(ctx, indexKey, 10, guards); err != nil || deleted != 1 {
					t.Errorf("DeletePrefixIndexKeys = %d, %v; want 1, nil", deleted, err)
				}
				if exists, err := store.Exists(ctx, key); err != nil || exists {
					t.Errorf("deleted binary key exists = %t, %v; want false, nil", exists, err)
				}
			}
		})
	}
}
