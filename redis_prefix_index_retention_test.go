package tablecache

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Is999/go-utils/errors"
	"github.com/redis/go-redis/v9"
)

// TestManagerPrefixIndexPruningRejectsDelayedSnapshot 覆盖成员先于 manifest 登记、ready 仍有效时的在线剪枝。
func TestManagerPrefixIndexPruningRejectsDelayedSnapshot(t *testing.T) {
	for _, fallback := range []bool{false, true} {
		t.Run(fmt.Sprintf("scan_fallback=%v", fallback), func(t *testing.T) {
			server := runStandaloneRedis(t)
			start := time.Unix(1700000000, 0)
			server.SetTime(start)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = client.Close() })
			store := NewRedisStore(client, WithDefaultJitterRatio(0))
			const prefix = "tc:retention:"
			const oldKey = prefix + "old"
			const ttl = 100 * time.Millisecond
			newKey := ""
			for sequence := 0; newKey == ""; sequence++ {
				candidate := fmt.Sprintf("%snew:%d", prefix, sequence)
				if prefixIndexMemberShard(candidate) == prefixIndexMemberShard(oldKey) {
					newKey = candidate
				}
			}
			// 模拟快照写完后提交耗时 150ms；锁仍有效，业务值没有 TTL。
			hook := &prefixIndexClockHook{scriptHash: prefixIndexCommitScript.Hash(), advance: func() {
				server.SetTime(start.Add(150 * time.Millisecond))
				server.FastForward(150 * time.Millisecond)
			}}
			client.AddHook(hook)
			manager, err := NewManager(store, []Target{{Index: "retention", Key: "retention:", Type: TypeString, Loader: func(_ context.Context, params LoadParams) ([]Entry, error) {
				key := params.Key
				if key == prefix {
					key = oldKey
				}
				return []Entry{{Key: key, Value: "value", TTL: 0}}, nil
			}}}, WithPrefixKeyIndexTTL(ttl), WithScanFallback(fallback))
			if err != nil {
				t.Fatal(err)
			}
			if err := manager.RefreshByKey(testContext(), prefix); err != nil {
				t.Fatal(err)
			}
			if !hook.fired.Load() {
				t.Fatal("commit clock hook did not run")
			}
			target := manager.prefixTargetsM[prefix]
			indexKey := manager.prefixIndexKey(target)
			readyKey := manager.prefixIndexReadyKey(target)
			server.SetTime(start.Add(210 * time.Millisecond))
			server.FastForward(60 * time.Millisecond)
			if remaining := client.PTTL(testContext(), readyKey).Val(); remaining != 40*time.Millisecond {
				t.Fatalf("ready TTL = %s, want 40ms", remaining)
			}
			if remaining := client.PTTL(testContext(), indexKey).Val(); remaining != 140*time.Millisecond {
				t.Fatalf("manifest TTL = %s, want 140ms", remaining)
			}
			if err := manager.RefreshByKey(testContext(), newKey); err != nil {
				t.Fatal(err)
			}
			if _, err := store.trustedPrefixIndexShards(testContext(), indexKey); !errors.Is(err, ErrPrefixIndexUntrusted) {
				t.Fatalf("trust after pruning = %v, want ErrPrefixIndexUntrusted", err)
			}
			err = manager.DeleteByPrefix(testContext(), prefix)
			if fallback {
				if err != nil || client.Exists(testContext(), oldKey).Val() != 0 {
					t.Fatalf("SCAN deletion = %v, old key must be removed", err)
				}
				return
			}
			if !errors.Is(err, ErrScanFallbackDisabled) || client.Exists(testContext(), oldKey).Val() != 1 {
				t.Fatalf("untrusted deletion = %v, want controlled error and intact business key", err)
			}
			// 禁用 SCAN 时由下一次全量刷新对账并恢复索引，再允许索引删除。
			if err := manager.RefreshByKey(testContext(), prefix); err != nil {
				t.Fatal(err)
			}
			if err := manager.DeleteByPrefix(testContext(), prefix); err != nil || client.Exists(testContext(), oldKey).Val() != 0 {
				t.Fatalf("deletion after rebuild = %v, old key must be removed", err)
			}
		})
	}
}

// TestPrefixIndexPruningKeepsBoundedRetryUntrusted 验证超过两批的积压不会因重放补回哨兵而伪装完整。
func TestPrefixIndexPruningKeepsBoundedRetryUntrusted(t *testing.T) {
	for _, topology := range []string{"memory", "single", "cluster"} {
		t.Run(topology, func(t *testing.T) {
			var client redis.UniversalClient
			if topology == "memory" {
				// 该 fixture 返回标准的 Cluster 已关闭响应，内存测试也经过完整拓扑校验。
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
			// 随机 tag 隔离实际 Redis 数据，并使索引、业务值和提交锁在 Cluster 上同槽。
			prefix := "itc:{retention:" + newLockValue() + "}:"
			indexKey := tablecacheMetaKey("pidx", prefix)
			member := prefix + "current"
			shard := prefixIndexMemberShard(member)
			shardKey := prefixIndexShardKey(indexKey, shard)
			guardScope := prefix + "commit"
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := client.Unlink(ctx, indexKey, prefixIndexActiveKey(indexKey), shardKey, member,
					tablecacheMetaKey("test:lock", guardScope)).Err(); err != nil {
					t.Errorf("clean retention keys: %v", err)
				}
			})
			guards := acquireTestLockGuard(t, store, guardScope)
			if err := client.Set(testContext(), member, "old", 0).Err(); err != nil {
				t.Fatal(err)
			}
			if err := store.addPrefixIndexKeysGuarded(testContext(), indexKey, time.Hour, guards, member); err != nil {
				t.Fatal(err)
			}
			if err := store.commitPrefixIndex(testContext(), indexKey, time.Hour, guards); err != nil {
				t.Fatal(err)
			}
			expired := make([]redis.Z, 1000)
			for index := range expired {
				expired[index] = redis.Z{Score: 1, Member: fmt.Sprintf("%sexpired:%04d", prefix, index)}
			}
			if err := client.ZAdd(testContext(), shardKey, expired...).Err(); err != nil {
				t.Fatal(err)
			}
			err := store.addPrefixIndexKeysGuarded(testContext(), indexKey, time.Hour, guards, member)
			if err == nil || !strings.Contains(err.Error(), "missing sentinel") {
				t.Fatalf("pruning backlog error = %v, want missing sentinel", err)
			}
			if count := client.ZCard(testContext(), shardKey).Val(); count != 489 {
				t.Fatalf("remaining members = %d, want 1000 - 2*256 + 1", count)
			}
			if err := client.ZScore(testContext(), shardKey, prefixIndexSentinel).Err(); err != redis.Nil {
				t.Fatalf("sentinel after failed replay = %v, want redis.Nil", err)
			}
			if _, err := store.trustedPrefixIndexShards(testContext(), indexKey); !errors.Is(err, ErrPrefixIndexUntrusted) {
				t.Fatalf("trust after failed replay = %v, want ErrPrefixIndexUntrusted", err)
			}
			// 历史积压没有对应业务 key；前两次维护调用继续剪枝，第三次才能完成全量对账。
			mutation := PrefixReplaceMutation{
				Guards:         guards,
				Prefix:         prefix,
				IndexKey:       indexKey,
				IndexTTL:       time.Hour,
				DeletePatterns: []string{RedisPrefixPattern(prefix)},
				Entries:        []Entry{{Key: member, Type: TypeString, Value: "value"}},
			}
			for attempt := range 3 {
				_, err := store.ReplacePrefix(testContext(), mutation)
				if attempt < 2 {
					if err == nil || !strings.Contains(err.Error(), "missing sentinel") {
						t.Fatalf("ReplacePrefix() attempt %d = %v, want controlled pruning error", attempt+1, err)
					}
					if _, err := store.trustedPrefixIndexShards(testContext(), indexKey); !errors.Is(err, ErrPrefixIndexUntrusted) {
						t.Fatalf("trust after attempt %d = %v, want ErrPrefixIndexUntrusted", attempt+1, err)
					}
					if value := client.Get(testContext(), member).Val(); value != "old" {
						t.Fatalf("value after failed attempt %d = %q, want old", attempt+1, value)
					}
					continue
				}
				if err != nil {
					t.Fatalf("ReplacePrefix() after backlog drained = %v", err)
				}
			}
			if _, err := store.trustedPrefixIndexShards(testContext(), indexKey); err != nil {
				t.Fatalf("trust after full replacement = %v", err)
			}
			if count := client.ZCard(testContext(), shardKey).Val(); count != 2 {
				t.Fatalf("rebuilt members = %d, want current member and sentinel", count)
			}
		})
	}
}

// TestManagerPrefixIndexRebuildRegistersMembersAfterPruning 覆盖全量对账超出成员保留期后重新登记权威快照。
func TestManagerPrefixIndexRebuildRegistersMembersAfterPruning(t *testing.T) {
	server := runStandaloneRedis(t)
	start := time.Unix(1700000000, 0)
	server.SetTime(start)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	store := NewRedisStore(client, WithDefaultJitterRatio(0))
	const prefix = "tc:slow-rebuild:"
	const member = prefix + "current"
	const ttl = 100 * time.Millisecond
	// restore 会清掉 t=0 的登记；紧随其后的 keepKeys 写入必须在提交前补回。
	hook := &prefixIndexClockHook{scriptHash: prefixIndexPrepareScript.Hash(), advance: func() {
		server.SetTime(start.Add(210 * time.Millisecond))
		server.FastForward(210 * time.Millisecond)
	}}
	client.AddHook(hook)
	manager, err := NewManager(store, []Target{{Index: "slow-rebuild", Key: "slow-rebuild:", Type: TypeString, Loader: func(context.Context, LoadParams) ([]Entry, error) {
		return []Entry{{Key: member, Value: "value", TTL: 0}}, nil
	}}}, WithPrefixKeyIndexTTL(ttl), WithScanFallback(false))
	if err != nil {
		t.Fatal(err)
	}
	if err := manager.RefreshByKey(testContext(), prefix); err != nil {
		t.Fatal(err)
	}
	if !hook.fired.Load() {
		t.Fatal("prepare clock hook did not run")
	}
	indexKey := manager.prefixIndexKey(manager.prefixTargetsM[prefix])
	score, err := client.ZScore(testContext(), prefixIndexShardKey(indexKey, prefixIndexMemberShard(member)), member).Result()
	if err != nil || score != float64(start.Add(210*time.Millisecond).UnixMilli()) {
		t.Fatalf("rebuilt member score = %v,%v, want the post-cleanup registration time", score, err)
	}
	if err := manager.DeleteByPrefix(testContext(), prefix); err != nil || client.Exists(testContext(), member).Val() != 0 {
		t.Fatalf("deletion after slow rebuild = %v, member must be removed", err)
	}
}

// TestManagerPrefixIndexDisabledRefreshRepairsLegacyOmission 验证旧索引已漏记时，可通过公开全量刷新恢复。
func TestManagerPrefixIndexDisabledRefreshRepairsLegacyOmission(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	store := NewRedisStore(client)
	const prefix = "tc:legacy-index:"
	const member = prefix + "current"
	const orphan = prefix + "omitted"
	targets := []Target{{Index: "legacy-index", Key: "legacy-index:", Type: TypeString, Loader: func(context.Context, LoadParams) ([]Entry, error) {
		return []Entry{{Key: member, Value: "value", TTL: 0}}, nil
	}}}
	manager, err := NewManager(store, targets, WithScanFallback(false))
	if err != nil {
		t.Fatal(err)
	}
	if err := manager.RefreshByKey(testContext(), prefix); err != nil {
		t.Fatal(err)
	}
	// 模拟旧版遗留状态：业务 key 存在，成员已丢失，三个完整性标记仍有效。
	if err := client.Set(testContext(), orphan, "orphan", 0).Err(); err != nil {
		t.Fatal(err)
	}
	target := manager.prefixTargetsM[prefix]
	indexKey := manager.prefixIndexKey(target)
	readyKey := manager.prefixIndexReadyKey(target)
	if _, err := store.trustedPrefixIndexShards(testContext(), indexKey); err != nil {
		t.Fatal(err)
	}
	withoutIndex, err := NewManager(store, targets, WithPrefixKeyIndex(false), WithScanFallback(false))
	if err != nil {
		t.Fatal(err)
	}
	if err := withoutIndex.RefreshByKey(testContext(), prefix); err != nil {
		t.Fatal(err)
	}
	if count := client.Exists(testContext(), orphan, readyKey).Val(); count != 0 {
		t.Fatalf("orphan and old ready remaining = %d, want 0", count)
	}
	if err := manager.RefreshByKey(testContext(), prefix); err != nil {
		t.Fatal(err)
	}
	if client.Exists(testContext(), readyKey).Val() != 1 {
		t.Fatal("enabled refresh did not publish ready")
	}
	if err := manager.DeleteByPrefix(testContext(), prefix); err != nil || client.Exists(testContext(), member).Val() != 0 {
		t.Fatalf("deletion after legacy repair = %v, member must be removed", err)
	}
}

// prefixIndexClockHook 在指定脚本首次执行前推进 Redis 时钟，保持连接和锁有效。
type prefixIndexClockHook struct {
	scriptHash string
	advance    func()
	fired      atomic.Bool
}

func (h *prefixIndexClockHook) DialHook(next redis.DialHook) redis.DialHook {
	return next
}

func (h *prefixIndexClockHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (h *prefixIndexClockHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		args := cmd.Args()
		if cmd.Name() == "evalsha" && len(args) > 1 && args[1] == h.scriptHash && h.fired.CompareAndSwap(false, true) {
			h.advance()
		}
		return next(ctx, cmd)
	}
}

// TestManagerPrefixIndexExpiresDuringRebuild 验证短索引 TTL 不会让合法长操作发布不完整的 ready。
func TestManagerPrefixIndexExpiresDuringRebuild(t *testing.T) {
	for _, stage := range []string{"prepare", "commit"} {
		t.Run(stage, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(testContext(), 5*time.Second)
			defer cancel()
			server := runStandaloneRedis(t)
			start := time.Unix(1700000000, 0)
			server.SetTime(start)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = client.Close() })
			store := NewRedisStore(client, WithDefaultJitterRatio(0))
			const prefix = "tc:guarded-window:"
			const member = prefix + "live"
			scriptHash := prefixIndexPrepareScript.Hash()
			if stage == "commit" {
				scriptHash = prefixIndexCommitScript.Hash()
			}
			// 只过期索引证据，锁仍有效；prepare 后可重新登记，commit 前丢失证据必须拒绝 ready。
			hook := &prefixIndexClockHook{scriptHash: scriptHash, advance: func() {
				server.SetTime(start.Add(310 * time.Millisecond))
				server.FastForward(310 * time.Millisecond)
			}}
			client.AddHook(hook)
			manager, err := NewManager(store, []Target{{Index: "guarded-window", Key: "guarded-window:", Type: TypeString, Loader: func(context.Context, LoadParams) ([]Entry, error) {
				return []Entry{{Key: member, Value: "live"}}, nil
			}}}, WithPrefixKeyIndexTTL(100*time.Millisecond), WithScanFallback(false))
			if err != nil {
				t.Fatal(err)
			}
			refreshErr := manager.RefreshByKey(ctx, prefix)
			if !hook.fired.Load() {
				t.Fatal("TTL hook did not execute")
			}
			target := manager.prefixTargetsM[prefix]
			ready := client.Exists(ctx, manager.prefixIndexReadyKey(target)).Val()
			manifest := client.Exists(ctx, manager.prefixIndexKey(target)).Val()
			deleteErr := manager.DeleteByPrefix(ctx, prefix)
			remaining := client.Exists(ctx, member).Val()
			t.Logf("stage=%s refresh=%v ready=%d manifest=%d deletion=%v remaining=%d", stage, refreshErr, ready, manifest, deleteErr, remaining)
			if stage == "prepare" {
				if refreshErr != nil || ready != 1 || manifest != 1 || deleteErr != nil || remaining != 0 {
					t.Fatal("expired initial index was not fully rebuilt")
				}
			} else if !errors.Is(refreshErr, ErrPrefixIndexUntrusted) || ready != 0 || manifest != 0 || !errors.Is(deleteErr, ErrScanFallbackDisabled) || remaining != 1 {
				t.Fatal("expired commit incorrectly published a trusted index")
			}
		})
	}
}
