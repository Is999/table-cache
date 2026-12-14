package tablecache

import (
	"context"
	"fmt"
	"reflect"
	"slices"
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
					if err := client.Set(t.Context(), oldKey, "old", 0).Err(); err != nil {
						t.Fatal(err)
					}
					if test.seedIndex {
						now, err := client.Time(t.Context()).Result()
						if err != nil {
							t.Fatal(err)
						}
						if err := client.Set(t.Context(), indexKey, prefixIndexManifestValue, time.Hour).Err(); err != nil {
							t.Fatal(err)
						}
						bitmap := uint64(1) << prefixIndexMemberShard(oldKey)
						if err := client.Set(t.Context(), activeKey, encodePrefixIndexBitmap(bitmap), time.Hour).Err(); err != nil {
							t.Fatal(err)
						}
						if err := client.ZAdd(t.Context(), oldShard,
							redis.Z{Score: float64(now.UnixMilli()), Member: oldKey},
							redis.Z{Score: prefixIndexSentinelScore, Member: prefixIndexSentinel}).Err(); err != nil {
							t.Fatal(err)
						}
					}
					// 按 Redis 类型快照现有索引；入口拒绝另断言零 I/O，因此 TTL 也不会被重置。
					snapshot := func() map[string]any {
						result := make(map[string]any)
						for _, key := range []string{indexKey, activeKey, guard.Key} {
							value, err := client.Get(t.Context(), key).Result()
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
							value, err := client.ZRangeWithScores(t.Context(), key, 0, -1).Result()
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
					err := store.ApplyMutation(t.Context(), mutation)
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
					oldValue, oldErr := client.Get(t.Context(), oldKey).Result()
					newValue, newErr := client.Get(t.Context(), newKey).Result()
					if wantWrites {
						if oldErr != redis.Nil || newErr != nil || newValue != "new" {
							t.Fatalf("business mutation: old=(%q,%v), new=(%q,%v)", oldValue, oldErr, newValue, newErr)
						}
					} else if oldErr != nil || oldValue != "old" || newErr != redis.Nil {
						t.Fatalf("rejected mutation changed business values: old=(%q,%v), new=(%q,%v)", oldValue, oldErr, newValue, newErr)
					}
					if test.mode == "no_index" {
						if value, err := client.Get(t.Context(), otherKey).Result(); err != nil || value != "other" {
							t.Fatalf("cross-slot second Entry = %q, %v", value, err)
						}
					}
					if test.mode == "valid_guard" {
						if err := client.ZScore(t.Context(), newShard, newKey).Err(); err != nil {
							t.Fatalf("valid guard did not register new member: %v", err)
						}
						// 同一真实锁覆盖登记、全量对账和后续删除；不同锁域仍由直接调用方负责协调。
						if _, err := store.ReplacePrefix(t.Context(), PrefixReplaceMutation{
							Guards: []LockGuard{guard}, Prefix: businessPrefix, IndexKey: indexKey, IndexTTL: time.Hour,
							Entries:        []Entry{{Key: newKey, Type: TypeString, Value: "new"}},
							DeletePatterns: []string{RedisPrefixPattern(businessPrefix)},
						}); err != nil {
							t.Fatalf("ReplacePrefix() with shared guard: %v", err)
						}
						deleted, err := store.DeletePrefixIndexKeys(t.Context(), indexKey, 100, []LockGuard{guard})
						if err != nil || deleted != 1 {
							t.Fatalf("DeletePrefixIndexKeys() = %d, %v; want 1, nil", deleted, err)
						}
						if err := client.Get(t.Context(), newKey).Err(); err != redis.Nil {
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

// TestPrefixIndexMemberPreflight 验证额外保留项和直接登记都不能留下无法带锁删除的成员。
func TestPrefixIndexMemberPreflight(t *testing.T) {
	for _, topology := range []string{"memory", "single", "cluster"} {
		t.Run(topology, func(t *testing.T) {
			client := collectionTestClient(t, topology)
			store := NewRedisStore(client)
			if topology == "memory" {
				// 用现有集群装饰器在离线测试中同样检查跨槽。
				store = NewRedisStore(&testMasterScanner{UniversalClient: client, clusterOptions: &redis.ClusterOptions{}})
			}
			hook := &prefixIndexIOHook{}
			client.AddHook(hook)
			root := "itc:" + newLockValue() + ":"
			ns := root + "{index-a}:"
			idx, lock, key := ns+"index", ns+"lock", ns+"rows:item"
			for _, tc := range []struct{ name, member, want string }{
				{"guard", " " + lock + " ", "锁guard重叠"},
				{"slot", root + "{index-b}:other", "跨slot"},
			} {
				if topology == "single" && tc.name == "slot" {
					continue
				}
				t.Run(tc.name, func(t *testing.T) {
					guards := []LockGuard{{Key: lock, Owner: "owner"}}
					entry := Entry{Key: key, Type: TypeString, Value: "new"}
					// 不创建真实锁，任何访问 Redis 的尝试都说明预检太迟。
					hook.calls.Store(0)
					hook.record.Store(true)
					n, replaceErr := store.ReplacePrefix(t.Context(), PrefixReplaceMutation{
						Guards: guards, Prefix: ns + "rows:", Entries: []Entry{entry}, KeepKeys: []string{key, tc.member},
						IndexKey: idx, IndexTTL: time.Minute, ReadyKey: ns + "ready", DeletePatterns: []string{RedisPrefixPattern(ns + "rows:")},
					})
					applyErr := store.ApplyMutation(t.Context(), StoreMutation{Guards: guards, AddIndex: []PrefixIndexMutation{
						{IndexKey: idx, TTL: time.Minute, Keys: []string{key}},
						{IndexKey: idx, TTL: time.Minute, Keys: []string{tc.member}},
					}})
					hook.record.Store(false)
					if n != 0 || replaceErr == nil || !strings.Contains(replaceErr.Error(), tc.want) || applyErr == nil || !strings.Contains(applyErr.Error(), tc.want) || hook.calls.Load() != 0 {
						t.Fatalf("deleted=%d, replace=%v, apply=%v, calls=%d, want %q before I/O", n, replaceErr, applyErr, hook.calls.Load(), tc.want)
					}
				})
			}
		})
	}
}

// TestReplacePrefixPreflightsAllEntries 验证第二批的确定性错误不会撤销 ready、登记索引或写入第一批。
func TestReplacePrefixPreflightsAllEntries(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	// Cluster 装饰器启用真实的同槽校验，不需要连接外部集群。
	store := NewRedisStore(&testMasterScanner{UniversalClient: client, clusterOptions: &redis.ClusterOptions{}})
	const prefix = "tc:{preflight}:rows:"
	guards := acquireTestLockGuard(t, store, prefix+"commit")
	hook := &prefixIndexIOHook{}
	client.AddHook(hook)
	for _, test := range []struct{ name, invalidKey, wantErr string }{
		{"guard", " " + guards[0].Key + " ", "锁guard重叠"},
		{"slot", "tc:{elsewhere}:row", "跨slot"},
	} {
		t.Run(test.name, func(t *testing.T) {
			entries := make([]Entry, defaultWriteBatchChunkSize+1)
			for i := range defaultWriteBatchChunkSize {
				entries[i] = Entry{Key: fmt.Sprintf("%s%d", prefix, i), Type: TypeString, Value: "new"}
			}
			entries[defaultWriteBatchChunkSize] = Entry{Key: test.invalidKey, Type: TypeString, Value: "invalid"}
			hook.calls.Store(0)
			hook.record.Store(true)
			deleted, err := store.ReplacePrefix(t.Context(), PrefixReplaceMutation{
				Guards: guards, Prefix: prefix, Entries: entries, DeletePatterns: []string{RedisPrefixPattern(prefix)},
				IndexKey: prefix + "index", ReadyKey: prefix + "ready", IndexTTL: time.Hour,
			})
			hook.record.Store(false)
			if deleted != 0 || err == nil || !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("ReplacePrefix() = %d, %v, want 0 and %q", deleted, err, test.wantErr)
			}
			if calls := hook.calls.Load(); calls != 0 {
				t.Fatalf("invalid second batch sent %d Redis calls, want 0", calls)
			}
		})
	}
}

// TestPrefixIndexMissingShardDoesNotMaskRedisError 确保分片顺序不影响失败分类，也不误触发全库扫描。
func TestPrefixIndexMissingShardDoesNotMaskRedisError(t *testing.T) {
	for _, wrongType := range []int{0, 1} {
		t.Run(fmt.Sprintf("wrong_type=%d", wrongType), func(t *testing.T) {
			server := runStandaloneRedis(t)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = client.Close() })
			store := &deletePatternCountingStore{RedisStore: NewRedisStore(client)}
			manager, err := newTestManager(store, []Target{{Index: "mixed", Key: "mixed:", Type: TypeString}})
			if err != nil {
				t.Fatal(err)
			}
			prefix := defaultPhysicalKey("mixed:")
			target := manager.prefixTargetsM[prefix]
			index, ready := manager.prefixIndexKey(target), manager.prefixIndexReadyKey(target)
			// 位图声明两个活跃分片，实际一个缺失，另一个会令 ZSCORE 返回 WRONGTYPE。
			ctx := t.Context()
			if err := client.MSet(ctx, ready, "1", index, prefixIndexManifestValue,
				prefixIndexActiveKey(index), encodePrefixIndexBitmap(3),
				prefixIndexShardKey(index, wrongType), "wrong type", prefix+"live", "value").Err(); err != nil {
				t.Fatal(err)
			}
			err = manager.DeleteByPrefix(ctx, prefix)
			if err == nil || !strings.Contains(err.Error(), "WRONGTYPE") || errors.Is(err, ErrPrefixIndexUntrusted) {
				t.Fatalf("DeleteByPrefix() = %v, want WRONGTYPE", err)
			}
			if calls := store.deletePatternCalls.Load(); calls != 0 {
				t.Fatalf("unexpected SCAN fallback: %d calls", calls)
			}
			if n, err := client.Exists(ctx, ready, prefix+"live").Result(); err != nil || n != 2 {
				t.Fatalf("ready and business key count = %d, %v, want 2, nil", n, err)
			}
		})
	}
}

// TestPrefixIndexShardFailureStopsDispatch 让每个已启动的分片在入口失败，未启动的分片不能再发起查询。
func TestPrefixIndexShardFailureStopsDispatch(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	store := NewRedisStore(client)
	guards := acquireTestLockGuard(t, store, "dispatch")
	ctx := t.Context()
	const index = "index:dispatch"
	// 全部哨兵可通过批量验信，仅在并发删除阶段拦截单条 ZSCORE。
	pipe := client.Pipeline()
	pipe.Set(ctx, index, prefixIndexManifestValue, time.Hour)
	pipe.Set(ctx, prefixIndexActiveKey(index), encodePrefixIndexBitmap(^uint64(0)), time.Hour)
	for shard := range prefixIndexShardCount {
		pipe.ZAdd(ctx, prefixIndexShardKey(index, shard), redis.Z{Score: prefixIndexSentinelScore, Member: prefixIndexSentinel})
	}
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatal(err)
	}
	hook := &prefixIndexIOHook{probeErr: errors.New("shard probe failed")}
	client.AddHook(hook)
	deleted, err := store.DeletePrefixIndexKeys(ctx, index, 100, guards)
	if deleted != 0 || !errors.Is(err, hook.probeErr) {
		t.Fatalf("DeletePrefixIndexKeys() = %d, %v, want 0 and shard failure", deleted, err)
	}
	if probes := hook.calls.Load(); probes == 0 || probes > prefixIndexShardConcurrency {
		t.Fatalf("started %d shard probes, want 1..%d", probes, prefixIndexShardConcurrency)
	}
}

// TestPrefixIndexShardKeepsPhysicalKeysAndPartialCount 验证 ZSCAN 仅删除原始成员，尾部验信失败仍计已确认删除量。
func TestPrefixIndexShardKeepsPhysicalKeysAndPartialCount(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	store := NewRedisStore(client)
	guards := acquireTestLockGuard(t, store, "partial")
	ctx := t.Context()
	const index = "index:partial"
	// 尾空白是物理 key 的一部分；分值和哨兵即使恰好也是 Redis key，也不属于待删业务成员。
	if err := client.MSet(ctx, index, prefixIndexManifestValue, prefixIndexActiveKey(index), encodePrefixIndexBitmap(1),
		"row", "keep", "row ", "stale", "1", "score", "2", "score", prefixIndexSentinel, "sentinel").Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.ZAdd(ctx, prefixIndexShardKey(index, 0),
		redis.Z{Score: 1, Member: "row"}, redis.Z{Score: 2, Member: "row "},
		redis.Z{Score: prefixIndexSentinelScore, Member: prefixIndexSentinel}).Err(); err != nil {
		t.Fatal(err)
	}
	// 第一次批量验信、第二次分片入口均成功，仅令第三次分片尾部验信失败。
	var probes atomic.Int64
	failure := errors.New("final probe failed")
	client.AddHook(&redisBeforeHook{
		match:  func(cmd redis.Cmder) bool { return cmd.Name() == "zscore" && probes.Add(1) == 3 },
		before: func(context.Context, redis.Cmder) error { return failure },
	})
	deleted, err := store.deletePrefixIndexKeysGuarded(ctx, index, 1, map[string]struct{}{"row": {}}, guards)
	if deleted != 1 || !errors.Is(err, failure) {
		t.Fatalf("deletePrefixIndexKeysGuarded() = %d, %v, want 1 and final probe failure", deleted, err)
	}
	if err := client.Get(ctx, "row ").Err(); err != redis.Nil {
		t.Fatalf("stale physical key: %v, want redis.Nil", err)
	}
	if n, err := client.Exists(ctx, "row", "1", "2", prefixIndexSentinel).Result(); err != nil || n != 4 {
		t.Fatalf("preserved key count = %d, %v, want 4, nil", n, err)
	}
}

// TestPrefixReplaceKeepKeys 验证同名快照和额外标记合并后都按裁剪后的 key 去重，输入保持不变。
func TestPrefixReplaceKeepKeys(t *testing.T) {
	entries := []Entry{{Key: " b "}, {Key: "a"}, {Key: "b"}}
	for _, test := range []struct {
		name       string
		keys, want []string
	}{
		{"same", []string{" b ", "a", "b"}, []string{"a", "b"}},
		{"different", []string{" c ", "a", "  "}, []string{"a", "b", "c"}},
		{"marker", []string{"marker"}, []string{"a", "b", "marker"}},
		{"entries_only", nil, []string{"a", "b"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			beforeEntries, beforeKeys := slices.Clone(entries), slices.Clone(test.keys)
			got := prefixReplaceKeepKeys(entries, test.keys)
			if !slices.Equal(got, test.want) {
				t.Fatalf("keep keys = %q, want %q", got, test.want)
			}
			got[0] = "changed"
			if !reflect.DeepEqual(entries, beforeEntries) || !slices.Equal(test.keys, beforeKeys) {
				t.Fatal("keep keys must not mutate or alias the input")
			}
		})
	}
}

// prefixIndexIOHook 统计待测调用期间的 Redis I/O，或仅拦截删除阶段的单条哨兵探测。
type prefixIndexIOHook struct {
	record   atomic.Bool
	calls    atomic.Int64
	probeErr error // 非空时单独统计并拒绝 ZSCORE，批量验信仍正常执行。
}

func (h *prefixIndexIOHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *prefixIndexIOHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if h.probeErr != nil && cmd.Name() == "zscore" {
			h.calls.Add(1)
			return h.probeErr
		}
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
