package tablecache

import (
	"context"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Is999/go-utils/errors"
	"github.com/redis/go-redis/v9"
)

// TestRedisStorePrefixIndexRequiresGuard 验证索引登记必须带 guard，同时保留空操作与无索引批量写入。
func TestRedisStorePrefixIndexRequiresGuard(t *testing.T) {
	for _, topology := range []string{"memory", "single", "cluster"} {
		t.Run(topology, func(t *testing.T) {
			var client redis.UniversalClient
			if topology == "memory" {
				server := runStandaloneRedis(t)
				client = redis.NewClient(&redis.Options{Addr: server.Addr()})
				t.Cleanup(func() {
					if err := client.Close(); err != nil {
						t.Errorf("close Redis: %v", err)
					}
				})
			} else {
				client = collectionTestClient(t, topology)
			}
			store := NewRedisStore(client, WithDefaultJitterRatio(0))
			hook := &prefixIndexIOHook{}
			client.AddHook(hook)
			for _, test := range []struct {
				name        string
				mode        string
				emptyGuards bool
				seedIndex   bool
			}{
				{name: "nil_guards_missing_index", mode: "reject"},
				{name: "nil_guards_existing_index", mode: "reject", seedIndex: true},
				{name: "empty_guards_missing_index", mode: "reject", emptyGuards: true},
				{name: "empty_guards_existing_index", mode: "reject", emptyGuards: true, seedIndex: true},
				{name: "later_index_requires_guard", mode: "later_index", seedIndex: true},
				{name: "empty_index_is_noop", mode: "empty_index", seedIndex: true},
				{name: "cleaned_empty_members_are_noop", mode: "empty_members", seedIndex: true},
				{name: "no_index_multi_entry", mode: "no_index", seedIndex: true},
				{name: "short_ttl_precedes_missing_guard", mode: "short_ttl", seedIndex: true},
				{name: "stale_owner", mode: "stale_owner", seedIndex: true},
				{name: "valid_guard", mode: "valid_guard", seedIndex: true},
			} {
				t.Run(test.name, func(t *testing.T) {
					// 索引测试 key 全部同槽；无索引多条目分支另加一个异槽 key，保留旧批量写入能力。
					prefix := "itc:{index-guard:" + newLockValue() + "}:"
					businessPrefix := prefix + "rows:"
					oldKey, newKey := businessPrefix+"old", businessPrefix+"new"
					otherKey := "itc:{index-guard-other:" + newLockValue() + "}:new"
					for validateSameRedisSlot([]string{newKey, otherKey}) == nil {
						otherKey = "itc:{index-guard-other:" + newLockValue() + "}:new"
					}
					indexKey := prefix + "index"
					activeKey := prefixIndexActiveKey(indexKey)
					oldShard := prefixIndexShardKey(indexKey, prefixIndexMemberShard(oldKey))
					newShard := prefixIndexShardKey(indexKey, prefixIndexMemberShard(newKey))
					guard := acquireTestLockGuard(t, store, prefix+"commit")[0]
					keys := uniqueSortedKeys([]string{oldKey, newKey, otherKey, indexKey, activeKey, oldShard, newShard, guard.Key})
					t.Cleanup(func() {
						ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
						defer cancel()
						for _, key := range keys {
							if err := client.Unlink(ctx, key).Err(); err != nil {
								t.Errorf("clean index guard key %q: %v", key, err)
							}
						}
					})
					if err := client.Set(testContext(), oldKey, "old", 0).Err(); err != nil {
						t.Fatal(err)
					}
					if test.seedIndex {
						now, err := client.Time(testContext()).Result()
						if err != nil {
							t.Fatal(err)
						}
						if err := client.Set(testContext(), indexKey, prefixIndexManifestValue, time.Hour).Err(); err != nil {
							t.Fatal(err)
						}
						bitmap := uint64(1) << prefixIndexMemberShard(oldKey)
						if err := client.Set(testContext(), activeKey, encodePrefixIndexBitmap(bitmap), time.Hour).Err(); err != nil {
							t.Fatal(err)
						}
						if err := client.ZAdd(testContext(), oldShard,
							redis.Z{Score: float64(now.UnixMilli()), Member: oldKey},
							redis.Z{Score: prefixIndexSentinelScore, Member: prefixIndexSentinel}).Err(); err != nil {
							t.Fatal(err)
						}
					}
					// 按 Redis 类型快照现有索引；入口拒绝另断言零 I/O，因此 TTL 也不会被重置。
					snapshot := func() map[string]any {
						result := make(map[string]any)
						for _, key := range []string{indexKey, activeKey, guard.Key} {
							value, err := client.Get(testContext(), key).Result()
							if err != nil && err != redis.Nil {
								t.Fatal(err)
							}
							if err == redis.Nil {
								result[key] = nil
							} else {
								result[key] = value
							}
						}
						for _, key := range []string{oldShard, newShard} {
							value, err := client.ZRangeWithScores(testContext(), key, 0, -1).Result()
							if err != nil {
								t.Fatal(err)
							}
							result[key] = value
						}
						return result
					}
					before := snapshot()
					mutation := StoreMutation{
						DeleteKeys:   []string{oldKey},
						WriteEntries: []Entry{{Key: newKey, Type: TypeString, Value: "new"}},
						AddIndex:     []PrefixIndexMutation{{IndexKey: indexKey, TTL: time.Hour, Keys: []string{newKey}}},
					}
					if test.emptyGuards {
						mutation.Guards = []LockGuard{}
					}
					wantWrites := false
					switch test.mode {
					case "later_index":
						// 空操作不触发 guard 要求，但后项实际登记仍须在首次 I/O 前被拒绝。
						mutation.AddIndex = []PrefixIndexMutation{
							{IndexKey: " \t", TTL: time.Nanosecond, Keys: []string{newKey}},
							mutation.AddIndex[0],
						}
					case "empty_index":
						mutation.AddIndex[0].IndexKey = " \t"
						mutation.AddIndex[0].TTL = time.Nanosecond
						wantWrites = true
					case "empty_members":
						mutation.AddIndex[0].Keys = []string{"", " \t", "\n"}
						mutation.AddIndex[0].TTL = time.Nanosecond
						wantWrites = true
					case "no_index":
						mutation.AddIndex = nil
						mutation.WriteEntries = append(mutation.WriteEntries, Entry{Key: otherKey, Type: TypeString, Value: "other"})
						wantWrites = true
					case "short_ttl":
						mutation.AddIndex[0].TTL = time.Nanosecond
					case "stale_owner":
						mutation.Guards = []LockGuard{{Key: guard.Key, Owner: "stale:" + guard.Owner}}
					case "valid_guard":
						mutation.Guards = []LockGuard{guard}
						wantWrites = true
					}
					hook.calls.Store(0)
					hook.record.Store(true)
					err := store.ApplyMutation(testContext(), mutation)
					hook.record.Store(false)
					switch test.mode {
					case "reject", "later_index":
						if !errors.Is(err, ErrInvalidConfig) {
							t.Fatalf("ApplyMutation() = %v, want ErrInvalidConfig", err)
						}
					case "short_ttl":
						if err == nil || !strings.Contains(err.Error(), "前缀索引TTL不能小于1ms") || errors.Is(err, ErrInvalidConfig) {
							t.Fatalf("ApplyMutation() = %v, want existing short TTL error", err)
						}
					case "stale_owner":
						if !errors.Is(err, ErrRefreshLockLost) {
							t.Fatalf("ApplyMutation() = %v, want ErrRefreshLockLost", err)
						}
					default:
						if err != nil {
							t.Fatal(err)
						}
					}
					if (test.mode == "reject" || test.mode == "later_index" || test.mode == "short_ttl") && hook.calls.Load() != 0 {
						t.Fatalf("rejected mutation sent %d Redis calls, want 0", hook.calls.Load())
					}
					oldValue, oldErr := client.Get(testContext(), oldKey).Result()
					newValue, newErr := client.Get(testContext(), newKey).Result()
					if wantWrites {
						if oldErr != redis.Nil || newErr != nil || newValue != "new" {
							t.Fatalf("business mutation: old=(%q,%v), new=(%q,%v)", oldValue, oldErr, newValue, newErr)
						}
					} else if oldErr != nil || oldValue != "old" || newErr != redis.Nil {
						t.Fatalf("rejected mutation changed business values: old=(%q,%v), new=(%q,%v)", oldValue, oldErr, newValue, newErr)
					}
					if test.mode == "no_index" {
						if value, err := client.Get(testContext(), otherKey).Result(); err != nil || value != "other" {
							t.Fatalf("cross-slot second Entry = %q, %v", value, err)
						}
					}
					if test.mode == "valid_guard" {
						if err := client.ZScore(testContext(), newShard, newKey).Err(); err != nil {
							t.Fatalf("valid guard did not register new member: %v", err)
						}
						// 同一真实锁覆盖登记、全量对账和后续删除；不同锁域仍由直接调用方负责协调。
						if _, err := store.ReplacePrefix(testContext(), PrefixReplaceMutation{
							Guards: []LockGuard{guard}, Prefix: businessPrefix, IndexKey: indexKey, IndexTTL: time.Hour,
							Entries:        []Entry{{Key: newKey, Type: TypeString, Value: "new"}},
							DeletePatterns: []string{RedisPrefixPattern(businessPrefix)},
						}); err != nil {
							t.Fatalf("ReplacePrefix() with shared guard: %v", err)
						}
						deleted, err := store.DeletePrefixIndexKeys(testContext(), indexKey, 100, []LockGuard{guard})
						if err != nil || deleted != 1 {
							t.Fatalf("DeletePrefixIndexKeys() = %d, %v; want 1, nil", deleted, err)
						}
						if err := client.Get(testContext(), newKey).Err(); err != redis.Nil {
							t.Fatalf("shared-guard deletion left business value: %v", err)
						}
					} else {
						after := snapshot()
						if !reflect.DeepEqual(before, after) {
							t.Fatal("mutation changed manifest, active bitmap, or index members")
						}
					}
				})
			}
		})
	}
}

// prefixIndexIOHook 仅统计待测调用期间的 Redis I/O，区分入口拒绝与提交后失败。
type prefixIndexIOHook struct {
	record atomic.Bool
	calls  atomic.Int64
}

func (h *prefixIndexIOHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *prefixIndexIOHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if h.record.Load() {
			h.calls.Add(1)
		}
		return next(ctx, cmd)
	}
}

func (h *prefixIndexIOHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		if h.record.Load() {
			h.calls.Add(1)
		}
		return next(ctx, cmds)
	}
}
