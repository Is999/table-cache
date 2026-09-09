package tablecache

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Is999/go-utils/errors"
	"github.com/redis/go-redis/v9"
)

// TestPrefixIndexDeleteDuringPruning 覆盖入口已验信后，旧客户端绕过提交锁追加并触发剪枝的交错。
func TestPrefixIndexDeleteDuringPruning(t *testing.T) {
	for _, topology := range []string{"memory", "single", "cluster"} {
		t.Run(topology, func(t *testing.T) {
			for _, operation := range []string{"store", "manager_no_scan", "manager_scan", "replace"} {
				t.Run(operation, func(t *testing.T) {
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
					// 同槽随机前缀同时隔离业务值、索引和锁；清理只使用本次生成的确切 key。
					keyPrefix := "itc:{scan-prune:" + newLockValue() + "}:"
					manager, err := NewManager(store, []Target{{Index: "rows", Key: "rows:", Type: TypeString}},
						WithKeyPrefix(keyPrefix), WithScanFallback(operation == "manager_scan"))
					if err != nil {
						t.Fatal(err)
					}
					target := manager.prefixTargetsM[keyPrefix+"rows:"]
					oldKey := target.Key + "old"
					oldShard := prefixIndexMemberShard(oldKey)
					newKey, keepKey := "", ""
					for sequence := 0; newKey == "" || keepKey == ""; sequence++ {
						candidate := fmt.Sprintf("%srow:%d", target.Key, sequence)
						if prefixIndexMemberShard(candidate) == oldShard {
							newKey = candidate
						} else {
							keepKey = candidate
						}
					}
					indexKey := manager.prefixIndexKey(target)
					readyKey := manager.prefixIndexReadyKey(target)
					shardKey := prefixIndexShardKey(indexKey, oldShard)
					guardScope := keyPrefix + "commit"
					t.Cleanup(func() {
						ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
						defer cancel()
						if err := client.Unlink(ctx, oldKey, newKey, keepKey, indexKey, readyKey,
							prefixIndexActiveKey(indexKey), shardKey, prefixIndexShardKey(indexKey, prefixIndexMemberShard(keepKey)),
							tablecacheMetaKey("test:lock", guardScope), manager.prefixDeleteEpochKey(target.Key),
							manager.lockKey(manager.prefixCommitLockName(target))).Err(); err != nil {
							t.Errorf("clean concurrent pruning keys: %v", err)
						}
					})
					guards := acquireTestLockGuard(t, store, guardScope)
					if err := store.ApplyMutation(testContext(), StoreMutation{
						Guards:       guards,
						AddIndex:     []PrefixIndexMutation{{IndexKey: indexKey, TTL: time.Hour, Keys: []string{oldKey}}},
						WriteEntries: []Entry{{Key: oldKey, Type: TypeString, Value: "old"}},
					}); err != nil {
						t.Fatal(err)
					}
					// 模拟登记早于 manifest 的历史快照；不改变真实 Redis 的时钟或服务配置。
					if err := client.ZAdd(testContext(), shardKey, redis.Z{Score: 1, Member: oldKey}).Err(); err != nil {
						t.Fatal(err)
					}
					if err := store.commitPrefixIndex(testContext(), indexKey, time.Hour, guards); err != nil {
						t.Fatal(err)
					}
					if err := client.Set(testContext(), readyKey, "ready", time.Hour).Err(); err != nil {
						t.Fatal(err)
					}
					hook := &prefixIndexPruneHook{shardKey: shardKey, beforeScan: func(ctx context.Context) error {
						// 公开追加已强制 guard；这里重放旧客户端的内部写入顺序，专门验证尾部验信。
						prepared, err := store.prepareWriteEntries([]Entry{{Key: newKey, Type: TypeString, Value: "new"}})
						if err != nil {
							return err
						}
						if err := store.addPrefixIndexKeysGuardedInternal(ctx, indexKey, time.Hour, []string{newKey}, nil); err != nil {
							return err
						}
						return store.writePreparedEntries(ctx, prepared)
					}}
					client.AddHook(hook)
					switch operation {
					case "store":
						deleted, err := store.DeletePrefixIndexKeys(testContext(), indexKey, 100, guards)
						if deleted != 1 || !errors.Is(err, ErrPrefixIndexUntrusted) {
							t.Fatalf("DeletePrefixIndexKeys() = %d, %v; want 1, ErrPrefixIndexUntrusted", deleted, err)
						}
						if value := client.Get(testContext(), oldKey).Val(); value != "old" {
							t.Fatalf("old value after partial deletion = %q, want old", value)
						}
					case "manager_no_scan":
						if err := manager.DeleteByPrefix(testContext(), target.Key); !errors.Is(err, ErrScanFallbackDisabled) {
							t.Fatalf("DeleteByPrefix() = %v, want ErrScanFallbackDisabled", err)
						}
						if value := client.Get(testContext(), oldKey).Val(); value != "old" {
							t.Fatalf("old value without SCAN = %q, want old", value)
						}
					case "manager_scan":
						if err := manager.DeleteByPrefix(testContext(), target.Key); err != nil {
							t.Fatal(err)
						}
						if count := client.Exists(testContext(), oldKey, newKey, readyKey).Val(); count != 0 {
							t.Fatalf("remaining values or ready after SCAN = %d, want 0", count)
						}
					case "replace":
						// keep 在另一个分片，避免替换预登记先触发待测剪枝。
						deleted, err := store.ReplacePrefix(testContext(), PrefixReplaceMutation{
							Guards: guards, Prefix: target.Key, IndexKey: indexKey, ReadyKey: readyKey, IndexTTL: time.Hour,
							DeletePatterns: []string{RedisPrefixPattern(target.Key)},
							Entries:        []Entry{{Key: keepKey, Type: TypeString, Value: "keep"}},
						})
						if err != nil || deleted != 2 {
							t.Fatalf("ReplacePrefix() = %d, %v; want 2, nil", deleted, err)
						}
						if value := client.Get(testContext(), keepKey).Val(); value != "keep" {
							t.Fatalf("kept value = %q, want keep", value)
						}
						if count := client.Exists(testContext(), oldKey, newKey).Val(); count != 0 {
							t.Fatalf("stale values after replacement = %d, want 0", count)
						}
						if _, err := store.trustedPrefixIndexShards(testContext(), indexKey); err != nil {
							t.Fatalf("replacement did not rebuild the index: %v", err)
						}
					}
					if !hook.fired.Load() {
						t.Fatal("pruning hook did not reach the old shard's ZSCAN")
					}
				})
			}
		})
	}
}

// prefixIndexPruneHook 在旧分片首次 ZSCAN 前插入旧客户端的无锁变更，保留真实 Redis 剪枝和重放。
type prefixIndexPruneHook struct {
	shardKey   string
	beforeScan func(context.Context) error
	fired      atomic.Bool
}

func (h *prefixIndexPruneHook) DialHook(next redis.DialHook) redis.DialHook {
	return next
}

func (h *prefixIndexPruneHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (h *prefixIndexPruneHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		args := cmd.Args()
		if cmd.Name() == "zscan" && len(args) > 1 && args[1] == h.shardKey && h.fired.CompareAndSwap(false, true) {
			if err := h.beforeScan(ctx); err != nil {
				return err
			}
		}
		return next(ctx, cmd)
	}
}

// TestPrefixIndexExpiredCommitGuardRejectsDelayedWrite 验证旧 owner 激活分片后失锁，不能跨越同锁新快照迟到写入。
func TestPrefixIndexExpiredCommitGuardRejectsDelayedWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(testContext(), 5*time.Second)
	defer cancel()
	server := runStandaloneRedis(t)
	start := time.Unix(1700000000, 0)
	server.SetTime(start)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	rebuildClient := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close(); _ = rebuildClient.Close() })
	store := NewRedisStore(client, WithDefaultJitterRatio(0))
	rebuildStore := NewRedisStore(rebuildClient, WithDefaultJitterRatio(0))
	const prefix = "tc:{expired-activation}:"
	const indexKey = "tcm:pidx:{expired-activation}:index"
	const commitKey = "tcm:lock:{expired-activation}:commit"
	const member = prefix + "delayed"
	const ttl = 100 * time.Millisecond
	keep := ""
	for sequence := range prefixIndexShardCount {
		candidate := fmt.Sprintf("%skept:%d", prefix, sequence)
		if prefixIndexMemberShard(candidate) != prefixIndexMemberShard(member) {
			keep = candidate
			break
		}
	}
	if keep == "" {
		t.Fatal("fixture needs a replacement member in another shard")
	}
	old := LockGuard{Key: commitKey, Owner: newLockValue()}
	current := LockGuard{Key: commitKey, Owner: newLockValue()}
	if locked, _, err := store.AcquireRefreshLock(ctx, old.Key, old.Owner, ttl); err != nil || !locked {
		t.Fatalf("acquire original commit lock = %v, %v", locked, err)
	}
	hook := &prefixIndexActivationHook{beforeBatch: func(ctx context.Context) error {
		if count, err := rebuildClient.Exists(ctx, prefixIndexActiveKey(indexKey), commitKey).Result(); err != nil || count != 2 {
			return errors.Errorf("activation must precede the pause: active and lock count = %d, %v", count, err)
		}
		// 首批成员尚未发出；同时过期活跃位和旧租约，再由同一个锁 key 的新 owner 重建。
		server.SetTime(start.Add(310 * time.Millisecond))
		server.FastForward(310 * time.Millisecond)
		if locked, _, err := rebuildStore.AcquireRefreshLock(ctx, current.Key, current.Owner, time.Minute); err != nil || !locked {
			return errors.Errorf("acquire replacement commit lock = %v, %v", locked, err)
		}
		_, err := rebuildStore.ReplacePrefix(ctx, PrefixReplaceMutation{
			Guards: []LockGuard{current}, Prefix: prefix, IndexKey: indexKey, IndexTTL: ttl,
			Entries:        []Entry{{Key: keep, Type: TypeString, Value: "kept"}},
			DeletePatterns: []string{RedisPrefixPattern(prefix)},
		})
		return err
	}}
	client.AddHook(hook)
	err := store.ApplyMutation(ctx, StoreMutation{
		Guards:       []LockGuard{old},
		AddIndex:     []PrefixIndexMutation{{IndexKey: indexKey, TTL: ttl, Keys: []string{member}}},
		WriteEntries: []Entry{{Key: member, Type: TypeString, Value: "stale"}},
	})
	if !hook.fired.Load() {
		t.Fatal("mutation did not reach the activated shard's first member batch")
	}
	if !errors.Is(err, ErrRefreshLockLost) {
		t.Errorf("delayed ApplyMutation() = %v, want ErrRefreshLockLost", err)
	}
	// 失锁分类供调用方判断，Pipeline 元信息仍须定位实际失败的分片。
	pipelineErr, ok := errors.AsType[*PipelineExecError](err)
	if !ok {
		t.Fatalf("delayed mutation lost PipelineExecError metadata: %v", err)
	}
	wantShard := prefixIndexShardKey(indexKey, prefixIndexMemberShard(member))
	if pipelineErr.Operation != "prefix_index_add" || len(pipelineErr.FailedKeys) != 1 || pipelineErr.FailedKeys[0] != wantShard {
		t.Errorf("pipeline failure metadata = %q, %v; want prefix_index_add, [%s]", pipelineErr.Operation, pipelineErr.FailedKeys, wantShard)
	}
	if count, err := rebuildClient.Exists(ctx, member, prefixIndexShardKey(indexKey, prefixIndexMemberShard(member))).Result(); err != nil || count != 0 {
		t.Fatalf("stale business value or index shard count = %d, %v; want neither written", count, err)
	}
	if value, err := rebuildClient.Get(ctx, keep).Result(); err != nil || value != "kept" {
		t.Fatalf("replacement value = %q, %v; want kept", value, err)
	}
	if owner, err := rebuildClient.Get(ctx, commitKey).Result(); err != nil || owner != current.Owner {
		t.Fatalf("replacement commit owner = %q, %v; want %q retained", owner, err, current.Owner)
	}
	// 替换操作结束后重新取得同域租约，独立删除仍必须覆盖完整的新快照。
	if released, err := rebuildStore.ReleaseLock(ctx, current.Key, current.Owner); err != nil || !released {
		t.Fatalf("release replacement commit lock = %v, %v", released, err)
	}
	deletion := LockGuard{Key: commitKey, Owner: newLockValue()}
	if locked, _, err := rebuildStore.AcquireRefreshLock(ctx, deletion.Key, deletion.Owner, time.Minute); err != nil || !locked {
		t.Fatalf("acquire deletion commit lock = %v, %v", locked, err)
	}
	deleted, err := rebuildStore.DeletePrefixIndexKeys(ctx, indexKey, 100, []LockGuard{deletion})
	if err != nil || deleted != 1 {
		t.Fatalf("independent prefix deletion = %d, %v; want 1, nil", deleted, err)
	}
	if count, err := rebuildClient.Exists(ctx, member, keep).Result(); err != nil || count != 0 {
		t.Fatalf("business values after deletion = %d, %v; want 0", count, err)
	}
}

// prefixIndexActivationHook 在已激活分片的首次成员 Pipeline 前插入完整交错，不跳过后续 Redis 命令。
type prefixIndexActivationHook struct {
	beforeBatch func(context.Context) error
	fired       atomic.Bool
}

func (h *prefixIndexActivationHook) DialHook(next redis.DialHook) redis.DialHook {
	return next
}

func (h *prefixIndexActivationHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return next
}

func (h *prefixIndexActivationHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		if prefixIndexAddPipeline(cmds) && h.fired.CompareAndSwap(false, true) {
			if err := h.beforeBatch(ctx); err != nil {
				return err
			}
		}
		return next(ctx, cmds)
	}
}
