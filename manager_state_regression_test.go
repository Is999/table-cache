package tablecache

import (
	"context"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Is999/go-utils/errors"
	"github.com/redis/go-redis/v9"
)

// TestManagerPrefixNamespacesKeepIndexRolesSeparate 验证不同 Manager 的 manifest 与 ready 不会因合法命名空间前缀相撞。
func TestManagerPrefixNamespacesKeepIndexRolesSeparate(t *testing.T) {
	for _, logicalKey := range []string{"users:", "users:{all}:"} {
		t.Run(logicalKey, func(t *testing.T) {
			server := runStandaloneRedis(t)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = client.Close() })
			store := NewRedisStore(client, WithDefaultJitterRatio(0))
			// 两个 Manager 使用不重叠的业务范围，数据源仅返回各自范围内的成员。
			loader := func(_ context.Context, params LoadParams) ([]Entry, error) {
				return []Entry{{Key: params.Target.Key + "row", Value: params.Target.Key, TTL: time.Minute}}, nil
			}
			first, err := NewManager(store, []Target{{Key: "tc:" + logicalKey, Loader: loader}}, WithKeyPrefix("ready:"))
			if err != nil {
				t.Fatal(err)
			}
			second, err := NewManager(store, []Target{{Key: logicalKey, Loader: loader}})
			if err != nil {
				t.Fatal(err)
			}
			managers := []*Manager{first, second} // managers 按发生旧角色碰撞的写入顺序执行，随后分别删除并重建。
			for range 2 {
				for _, manager := range managers {
					if err := manager.RefreshByKey(testContext(), manager.prefixTargets[0].Key); err != nil {
						t.Fatal(err)
					}
				}
				for index, manager := range managers {
					target := manager.prefixTargets[0]
					if err := manager.DeleteByPrefix(testContext(), target.Key); err != nil {
						t.Fatalf("DeleteByPrefix(%q) after independent namespace refresh: %v", target.Key, err)
					}
					if count := client.Exists(testContext(), target.Key+"row").Val(); count != 0 {
						t.Fatalf("deleted namespace %q retained %d business keys", target.Key, count)
					}
					// 删除保留两个索引的证据，且不能删除尚未处理的另一业务命名空间。
					for otherIndex, other := range managers {
						otherTarget := other.prefixTargets[0]
						if manifest, err := client.Get(testContext(), other.prefixIndexKey(otherTarget)).Result(); err != nil || manifest != prefixIndexManifestValue {
							t.Fatalf("namespace %q manifest=%q error=%v", otherTarget.Key, manifest, err)
						}
						if ready := client.Exists(testContext(), other.prefixIndexReadyKey(otherTarget)).Val(); ready != 1 {
							t.Fatalf("namespace %q ready count=%d", otherTarget.Key, ready)
						}
						if otherIndex > index {
							if value, err := client.Get(testContext(), otherTarget.Key+"row").Result(); err != nil || value != otherTarget.Key {
								t.Fatalf("independent namespace %q value=%q error=%v", otherTarget.Key, value, err)
							}
						}
					}
				}
			}
		})
	}
}

// TestManagerPrefixNamespacesCannotRestoreRevokedReady 验证其它命名空间重建不能替关闭索引期间的写入恢复旧可信状态。
func TestManagerPrefixNamespacesCannotRestoreRevokedReady(t *testing.T) {
	for _, logicalKey := range []string{"users:", "users:{all}:"} {
		t.Run(logicalKey, func(t *testing.T) {
			server := runStandaloneRedis(t)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = client.Close() })
			store := NewRedisStore(client, WithDefaultJitterRatio(0))
			loader := func(_ context.Context, params LoadParams) ([]Entry, error) {
				key := params.Key // key 让全量快照与逐成员回源共用同一合法 Loader。
				if key == params.Target.Key {
					key += "row"
				}
				return []Entry{{Key: key, Value: "current", TTL: time.Minute}}, nil
			}
			first, err := NewManager(store, []Target{{Key: "tc:" + logicalKey, Loader: loader}}, WithKeyPrefix("ready:"))
			if err != nil {
				t.Fatal(err)
			}
			second, err := NewManager(store, []Target{{Key: logicalKey, Loader: loader}})
			if err != nil {
				t.Fatal(err)
			}
			off, err := NewManager(store, []Target{{Key: logicalKey, Loader: loader}}, WithPrefixKeyIndex(false))
			if err != nil {
				t.Fatal(err)
			}
			prefix := second.prefixTargets[0].Key // prefix 是被关闭索引写入污染的业务范围，另一 Manager 不属于此范围。
			if err := second.RefreshByKey(testContext(), prefix); err != nil {
				t.Fatal(err)
			}
			if err := off.RefreshByKey(testContext(), prefix+"new"); err != nil {
				t.Fatal(err)
			}
			if err := first.RefreshByKey(testContext(), first.prefixTargets[0].Key); err != nil {
				t.Fatal(err)
			}
			if err := second.DeleteByPrefix(testContext(), prefix); !errors.Is(err, ErrScanFallbackDisabled) {
				t.Fatalf("DeleteByPrefix() error=%v, retained business keys=%d; want revoked ready to reject the stale index", err, client.Exists(testContext(), prefix+"row", prefix+"new").Val())
			}
			if count := client.Exists(testContext(), prefix+"row", prefix+"new").Val(); count != 2 {
				t.Fatalf("rejected delete retained %d business keys, want 2", count)
			}
			// 权威预热通过 SCAN 排除关闭索引期间的额外成员，然后重新开放索引删除。
			if err := second.RefreshByKey(testContext(), prefix); err != nil {
				t.Fatal(err)
			}
			if count := client.Exists(testContext(), prefix+"new").Val(); count != 0 {
				t.Fatalf("full snapshot retained %d unindexed old keys", count)
			}
			if err := second.DeleteByPrefix(testContext(), prefix); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestManagerLegacyPrefixReadyRequiresWarmup 验证旧位置的 ready 不会被复用或擅自删除，新 ready 缺失时须全量预热。
func TestManagerLegacyPrefixReadyRequiresWarmup(t *testing.T) {
	for _, logicalKey := range []string{"legacy:", "legacy:{all}:"} {
		t.Run(logicalKey, func(t *testing.T) {
			server := runStandaloneRedis(t)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = client.Close() })
			manager, err := NewManager(NewRedisStore(client, WithDefaultJitterRatio(0)), []Target{{Key: logicalKey,
				Loader: func(_ context.Context, params LoadParams) ([]Entry, error) {
					return []Entry{{Key: params.Target.Key + "row", Value: "current", TTL: time.Minute}}, nil
				},
			}})
			if err != nil {
				t.Fatal(err)
			}
			target := manager.prefixTargets[0]
			if err := manager.RefreshByKey(testContext(), target.Key); err != nil {
				t.Fatal(err)
			}
			// manifest/位图/成员保持健康，只把 ready 移回旧协议位置以复现升级存量状态。
			legacyReady := metaKeyRoot + ":pidx:ready:" + target.Key
			readyValue, err := client.Get(testContext(), manager.prefixIndexReadyKey(target)).Result()
			if err != nil {
				t.Fatal(err)
			}
			if err := client.Del(testContext(), metaKeyRoot+":pidx_ready:"+target.Key).Err(); err != nil {
				t.Fatal(err)
			}
			if err := client.Set(testContext(), legacyReady, readyValue, time.Minute).Err(); err != nil {
				t.Fatal(err)
			}
			if err := manager.DeleteByPrefix(testContext(), target.Key); !errors.Is(err, ErrScanFallbackDisabled) {
				t.Fatalf("DeleteByPrefix() error=%v, want full warmup required", err)
			}
			if count := client.Exists(testContext(), target.Key+"row", legacyReady).Val(); count != 2 {
				t.Fatalf("rejected delete retained %d business/legacy keys, want 2", count)
			}
			if err := manager.RefreshByKey(testContext(), target.Key); err != nil {
				t.Fatal(err)
			}
			if count := client.Exists(testContext(), manager.prefixIndexReadyKey(target), legacyReady).Val(); count != 2 {
				t.Fatalf("warmup ready/legacy count=%d, want independent records", count)
			}
			if err := manager.DeleteByPrefix(testContext(), target.Key); err != nil {
				t.Fatal(err)
			}
			if count := client.Exists(testContext(), target.Key+"row").Val(); count != 0 {
				t.Fatalf("warmed index deletion retained %d business keys", count)
			}
		})
	}
}

// TestManagerPrefixDeleteCountsIndexAndScan 验证合法短索引 TTL 在遍历中耗尽后，成功降级不会漏记已经删除的 key。
func TestManagerPrefixDeleteCountsIndexAndScan(t *testing.T) {
	server := runStandaloneRedis(t)
	start := time.Unix(1700000000, 0) // start 让索引 TTL 的推进不依赖机器调度速度。
	server.SetTime(start)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	metrics := &prefixDeleteCountMetrics{}
	manager, err := NewManager(NewRedisStore(client, WithDefaultJitterRatio(0)), []Target{{Key: "count:",
		Loader: func(_ context.Context, params LoadParams) ([]Entry, error) {
			return []Entry{
				{Key: params.Target.Key + "1", Value: "one"},
				{Key: params.Target.Key + "2", Value: "two"},
				{Key: params.Target.Key + "3", Value: "three"},
			}, nil
		},
	}}, WithScanFallback(true), WithPrefixKeyIndexTTL(100*time.Millisecond), WithMetrics(metrics))
	if err != nil {
		t.Fatal(err)
	}
	target := manager.prefixTargets[0]
	if err := manager.RefreshByKey(testContext(), target.Key); err != nil {
		t.Fatal(err)
	}
	// 全量刷新也上报删除计数；本断言只统计接下来的公开 DeleteByPrefix。
	metrics.calls.Store(0)
	metrics.keys.Store(0)
	keys := []string{target.Key + "1", target.Key + "2", target.Key + "3", manager.rebuildResultKey(target.Key)}
	before, err := client.Exists(testContext(), keys...).Result()
	if err != nil || before != int64(len(keys)) {
		t.Fatalf("fixture keys=%d error=%v", before, err)
	}
	hook := &prefixManifestExpiryHook{key: manager.prefixIndexKey(target), advance: func() {
		// 真实索引删除结束后才推进 210ms：manifest 已过期，10s 提交锁仍有效，模拟合法慢删除。
		server.SetTime(start.Add(210 * time.Millisecond))
		server.FastForward(210 * time.Millisecond)
	}}
	client.AddHook(hook)
	if err := manager.DeleteByPrefix(testContext(), target.Key); err != nil {
		t.Fatal(err)
	}
	after, err := client.Exists(testContext(), keys...).Result()
	if err != nil || after != 0 || hook.reads.Load() != 2 {
		t.Fatalf("delete after=%d error=%v manifest reads=%d; want actual deletion followed by expired tail check", after, err, hook.reads.Load())
	}
	if calls, deleted := metrics.calls.Load(), metrics.keys.Load(); calls != 1 || deleted != before-after {
		t.Fatalf("successful delete metric calls=%d keys=%d, actual deleted=%d", calls, deleted, before-after)
	}
}

// prefixDeleteCountMetrics 只替换删除指标，其他可选指标沿用已有并发记录器。
type prefixDeleteCountMetrics struct {
	recordingMetrics
	calls atomic.Int64 // calls 检查整次删除只发布一次成功事件。
	keys  atomic.Int64 // keys 累计 Store 已确认删除的业务和元信息 key。
}

// RecordPrefixDelete 记录最终成功上报值，便于与删除前后的 key 状态独立比较。
func (m *prefixDeleteCountMetrics) RecordPrefixDelete(_ context.Context, _, _ string, count int64) {
	m.calls.Add(1)
	m.keys.Add(count)
}

// prefixManifestExpiryHook 在第二次 manifest 读取前推进时间，其余命令保持原执行链。
type prefixManifestExpiryHook struct {
	key     string       // key 只定位当前目标 manifest，不干扰其他 String 读取。
	reads   atomic.Int64 // reads 区分删除前与遍历后两次完整性检查。
	advance func()       // advance 只修改当前隔离 miniredis 的时钟。
}

func (h *prefixManifestExpiryHook) DialHook(next redis.DialHook) redis.DialHook {
	return next
}

func (h *prefixManifestExpiryHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (h *prefixManifestExpiryHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if args := cmd.Args(); cmd.Name() == "get" && len(args) > 1 && args[1] == h.key && h.reads.Add(1) == 2 {
			h.advance()
		}
		return next(ctx, cmd)
	}
}

// TestManagerPrefixCommitAllowsConcurrentLoaders 验证全量 Loader 不阻塞单 key Loader，提交仍按代际串行。
func TestManagerPrefixCommitAllowsConcurrentLoaders(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	store := &blockingPrefixReplaceStore{
		RedisStore:     NewRedisStore(client),
		replaceStarted: make(chan struct{}),
		replaceRelease: make(chan struct{}),
	}
	metrics := &recordingMetrics{}
	fullStarted := make(chan struct{})
	fullRelease := make(chan struct{})
	singleStarted := make(chan struct{})
	singleRelease := make(chan struct{})
	var singleCalls atomic.Int64
	manager, err := newTestManager(store, []Target{{
		Index: "commit-race",
		Key:   "commit-race:",
		Type:  TypeString,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			if params.Key == defaultPhysicalKey("commit-race:") {
				close(fullStarted)
				<-fullRelease
				return []Entry{{Key: defaultPhysicalKey("commit-race:1"), Value: "full"}}, nil
			}
			if singleCalls.Add(1) == 1 {
				close(singleStarted)
				<-singleRelease
				return []Entry{{Key: params.Key, Value: "stale"}}, nil
			}
			return []Entry{{Key: params.Key, Value: "fresh"}}, nil
		},
	}}, WithWait(5*time.Millisecond, 200), WithMetrics(metrics))
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	fullDone := make(chan error, 1)
	go func() { fullDone <- manager.RefreshByKey(ctx, defaultPhysicalKey("commit-race:")) }()
	<-fullStarted
	singleDone := make(chan error, 1)
	go func() { singleDone <- manager.RefreshByKey(ctx, defaultPhysicalKey("commit-race:1")) }()
	select {
	case <-singleStarted:
	case <-time.After(time.Second):
		t.Fatal("single loader did not enter while full loader was blocked")
	}
	close(fullRelease)
	<-store.replaceStarted
	close(singleRelease)
	select {
	case err := <-singleDone:
		t.Fatalf("single refresh committed during full replace: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(store.replaceRelease)
	if err := <-fullDone; err != nil {
		t.Fatalf("full RefreshByKey() error = %v", err)
	}
	if err := <-singleDone; err != nil {
		t.Fatalf("single RefreshByKey() error = %v", err)
	}
	if got := singleCalls.Load(); got != 2 {
		t.Fatalf("single loader calls = %d, want 2 after generation retry", got)
	}
	if got := metrics.prefixWait.Load(); got != 1 {
		t.Fatalf("prefix commit waits = %d, want 1", got)
	}
	if got := client.Get(ctx, defaultPhysicalKey("commit-race:1")).Val(); got != "fresh" {
		t.Fatalf("commit-race:1 = %q, want fresh", got)
	}
}

// TestManagerFullStartEpochWaitsForSingleCommit 验证全量起始代际不会插入已校验的单key提交。
func TestManagerFullStartEpochWaitsForSingleCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(testContext(), 5*time.Second)
	defer cancel()
	server := runStandaloneRedis(t)
	store := &blockingMutationStore{
		RedisStore: NewRedisStore(redis.NewClient(&redis.Options{Addr: server.Addr()})),
		key:        defaultPhysicalKey("start-epoch:1"),
		started:    make(chan struct{}),
		release:    make(chan struct{}),
		commitWait: make(chan struct{}),
	}
	fullLoaderStarted := make(chan struct{})
	manager, err := newTestManager(store, []Target{{
		Index: "start-epoch",
		Key:   "start-epoch:",
		Type:  TypeString,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			if params.Key == defaultPhysicalKey("start-epoch:") {
				close(fullLoaderStarted)
				return []Entry{{Key: defaultPhysicalKey("start-epoch:1"), Value: "full"}}, nil
			}
			return []Entry{{Key: params.Key, Value: "single"}}, nil
		},
	}}, WithWait(5*time.Millisecond, 200))
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	store.commitLockKey = manager.lockKey(manager.prefixCommitLockName(manager.prefixTargets[0]))
	singleDone := make(chan error, 1)
	go func() { singleDone <- manager.RefreshByKey(ctx, defaultPhysicalKey("start-epoch:1")) }()
	select {
	case <-store.started:
	case <-ctx.Done():
		t.Fatal("single refresh did not reach business commit")
	}
	fullDone := make(chan error, 1)
	go func() { fullDone <- manager.RefreshByKey(ctx, defaultPhysicalKey("start-epoch:")) }()
	select {
	case <-store.commitWait:
	case <-ctx.Done():
		t.Fatal("full refresh did not contend for the held commit lock")
	}
	select {
	case <-fullLoaderStarted:
		t.Fatal("full loader entered before existing single commit released")
	default:
	}
	close(store.release)
	if err := <-singleDone; err != nil {
		t.Fatalf("single refresh wrote then returned error: %v", err)
	}
	select {
	case <-fullLoaderStarted:
	case <-ctx.Done():
		t.Fatal("full loader did not enter after single commit")
	}
	if err := <-fullDone; err != nil {
		t.Fatalf("full refresh error = %v", err)
	}
}

// TestManagerDeleteByKeyInvalidatesFullSnapshot 验证成员删除返回后，加载中的旧全量快照不能复活该 key。
func TestManagerDeleteByKeyInvalidatesFullSnapshot(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	started := make(chan struct{})
	release := make(chan struct{})
	manager, err := newTestManager(NewRedisStore(client), []Target{{
		Index: "delete-full",
		Key:   "delete-full:",
		Type:  TypeString,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			close(started)
			<-release
			return []Entry{{Key: defaultPhysicalKey("delete-full:1"), Value: "stale"}}, nil
		},
	}})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	if err := client.Set(ctx, defaultPhysicalKey("delete-full:1"), "old", 0).Err(); err != nil {
		t.Fatal(err)
	}
	refreshDone := make(chan error, 1)
	go func() { refreshDone <- manager.RefreshByKey(ctx, defaultPhysicalKey("delete-full:")) }()
	<-started
	if err := manager.DeleteByKey(ctx, defaultPhysicalKey("delete-full:1")); err != nil {
		t.Fatalf("DeleteByKey() error = %v", err)
	}
	close(release)
	if err := <-refreshDone; !errors.Is(err, ErrRefreshInvalidated) {
		t.Fatalf("full refresh error = %v, want ErrRefreshInvalidated", err)
	}
	if client.Exists(ctx, defaultPhysicalKey("delete-full:1")).Val() != 0 {
		t.Fatal("deleted key was resurrected by old full snapshot")
	}
}

// TestManagerDeleteByPrefixInvalidatesSingleCommit 验证前缀删除可在线程加载期间完成并阻断旧提交。
func TestManagerDeleteByPrefixInvalidatesSingleCommit(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	started := make(chan struct{})
	release := make(chan struct{})
	manager, err := newTestManager(NewRedisStore(client), []Target{{
		Index: "delete-prefix",
		Key:   "delete-prefix:",
		Type:  TypeString,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			close(started)
			<-release
			return []Entry{{Key: params.Key, Value: "stale"}}, nil
		},
	}})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	refreshDone := make(chan error, 1)
	go func() { refreshDone <- manager.RefreshByKey(ctx, defaultPhysicalKey("delete-prefix:1")) }()
	<-started
	if err := manager.DeleteByPrefix(ctx, defaultPhysicalKey("delete-prefix:")); err != nil {
		t.Fatalf("DeleteByPrefix() error = %v", err)
	}
	close(release)
	if err := <-refreshDone; !errors.Is(err, ErrRefreshInvalidated) {
		t.Fatalf("single refresh error = %v, want ErrRefreshInvalidated", err)
	}
	if client.Exists(ctx, defaultPhysicalKey("delete-prefix:1")).Val() != 0 {
		t.Fatal("prefix delete was followed by stale single-key write")
	}
}

// TestManagerSkipsRedundantEpochIO 验证只在存在合法跨 key 前缀操作时读取必要代际。
func TestManagerSkipsRedundantEpochIO(t *testing.T) {
	t.Run("fixed target", func(t *testing.T) {
		ctx := context.Background()
		server := runStandaloneRedis(t)
		store := &epochCountingStore{RedisStore: NewRedisStore(redis.NewClient(&redis.Options{Addr: server.Addr()}))}
		manager, err := newTestManager(store, []Target{{
			Index: "epoch-fixed",
			Key:   "epoch-fixed",
			Type:  TypeString,
			Loader: func(_ context.Context, params LoadParams) ([]Entry, error) {
				return []Entry{{Key: params.Key, Type: TypeString, Value: "ok"}}, nil
			},
		}})
		if err != nil {
			t.Fatalf("newTestManager() error = %v", err)
		}
		key := defaultPhysicalKey("epoch-fixed")
		if err := manager.RefreshByKey(ctx, key); err != nil {
			t.Fatalf("RefreshByKey() error = %v", err)
		}
		if reads := store.reads.Load(); reads != 0 {
			t.Fatalf("Store.Read calls = %d, want 0 epoch reads", reads)
		}
		if err := manager.DeleteByKey(ctx, key); err != nil {
			t.Fatalf("DeleteByKey() error = %v", err)
		}
		if writes := store.keyDeleteWrites.Load(); writes != 0 {
			t.Fatalf("key delete epoch writes = %d, want 0", writes)
		}
	})

	t.Run("distributed untagged prefix", func(t *testing.T) {
		server := runStandaloneRedis(t)
		ring := redis.NewRing(&redis.RingOptions{Addrs: map[string]string{"one": server.Addr()}})
		t.Cleanup(func() { _ = ring.Close() })
		store := &epochCountingStore{RedisStore: NewRedisStore(ring)}
		_, err := newTestManager(store, []Target{{
			Index: "epoch-ring",
			Key:   "epoch-ring:",
			Type:  TypeString,
			Loader: func(_ context.Context, params LoadParams) ([]Entry, error) {
				return []Entry{{Key: params.Key, Type: TypeString, Value: "ok"}}, nil
			},
		}})
		if !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("newTestManager() error = %v, want ErrInvalidConfig", err)
		}
	})

	t.Run("single redis prefix", func(t *testing.T) {
		ctx := context.Background()
		server := runStandaloneRedis(t)
		store := &epochCountingStore{RedisStore: NewRedisStore(redis.NewClient(&redis.Options{Addr: server.Addr()}))}
		manager, err := newTestManager(store, []Target{{
			Index: "epoch-prefix",
			Key:   "epoch-prefix:",
			Type:  TypeString,
			Loader: func(_ context.Context, params LoadParams) ([]Entry, error) {
				return []Entry{{Key: params.Key, Type: TypeString, Value: "ok"}}, nil
			},
		}})
		if err != nil {
			t.Fatalf("newTestManager() error = %v", err)
		}
		if err := manager.RefreshByKey(ctx, defaultPhysicalKey("epoch-prefix:1")); err != nil {
			t.Fatalf("RefreshByKey() error = %v", err)
		}
		if reads := store.reads.Load(); reads != 4 {
			t.Fatalf("Store.Read calls = %d, want 4 retained prefix epoch reads", reads)
		}
	})
}

// TestManagerPrefixReplaceValidatesBeforeMutation 验证非法全量结果不会触碰旧业务缓存。
func TestManagerPrefixReplaceValidatesBeforeMutation(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	if err := client.Set(ctx, defaultPhysicalKey("snapshot:old"), "keep", 0).Err(); err != nil {
		t.Fatal(err)
	}
	manager, err := newTestManager(NewRedisStore(client), []Target{{
		Index: "snapshot",
		Key:   "snapshot:",
		Type:  TypeString,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			return []Entry{{Key: defaultPhysicalKey("outside:1"), Value: "bad"}}, nil
		},
	}})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	if err := manager.RefreshByKey(ctx, defaultPhysicalKey("snapshot:")); !errors.Is(err, ErrEntryKeyOutOfScope) {
		t.Fatalf("RefreshByKey() error = %v, want ErrEntryKeyOutOfScope", err)
	}
	if got := client.Get(ctx, defaultPhysicalKey("snapshot:old")).Val(); got != "keep" {
		t.Fatalf("snapshot:old = %q, want keep", got)
	}
}

// TestManagerPrefixReplaceRejectsTypeMismatchAndDuplicateKeys 验证整批本地校验失败时零写入。
func TestManagerPrefixReplaceRejectsTypeMismatchAndDuplicateKeys(t *testing.T) {
	tests := []struct {
		name    string
		entries []Entry
	}{
		{
			name: "type",
			entries: []Entry{{
				Key:   defaultPhysicalKey("entry-check:1"),
				Type:  TypeHash,
				Value: map[string]any{"a": "1"},
			}},
		},
		{
			name: "duplicate",
			entries: []Entry{
				{Key: defaultPhysicalKey("entry-check:1"), Value: "a"},
				{Key: " " + defaultPhysicalKey("entry-check:1") + " ", Value: "b"},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := runStandaloneRedis(t)
			store := &recordingPrefixReplaceStore{RedisStore: NewRedisStore(redis.NewClient(&redis.Options{Addr: server.Addr()}))}
			manager, err := newTestManager(store, []Target{{
				Index: "entry-check",
				Key:   "entry-check:",
				Type:  TypeString,
				Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
					return tt.entries, nil
				},
			}})
			if err != nil {
				t.Fatalf("newTestManager() error = %v", err)
			}
			if err := manager.RefreshByKey(context.Background(), defaultPhysicalKey("entry-check:")); !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("RefreshByKey() error = %v, want ErrInvalidConfig", err)
			}
			if store.calls.Load() != 0 {
				t.Fatalf("ReplacePrefix calls = %d, want 0", store.calls.Load())
			}
		})
	}
}

// TestManagerPrefixReplaceFailurePreservesOldData 验证安全替换失败不会先清空旧快照。
func TestManagerPrefixReplaceFailurePreservesOldData(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	store := &failingPrefixReplaceStore{RedisStore: NewRedisStore(client)}
	if err := client.Set(ctx, defaultPhysicalKey("replace-fail:old"), "keep", 0).Err(); err != nil {
		t.Fatal(err)
	}
	manager, err := newTestManager(store, []Target{{
		Index: "replace-fail",
		Key:   "replace-fail:",
		Type:  TypeString,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			return []Entry{{Key: defaultPhysicalKey("replace-fail:new"), Value: "new"}}, nil
		},
	}})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	if err := manager.RefreshByKey(ctx, defaultPhysicalKey("replace-fail:")); err == nil {
		t.Fatal("RefreshByKey() error = nil, want replace failure")
	}
	if got := client.Get(ctx, defaultPhysicalKey("replace-fail:old")).Val(); got != "keep" {
		t.Fatalf("replace-fail:old = %q, want keep", got)
	}
}

// TestManagerEmptyFullRefreshMarksCompletion 验证空全量快照仍可让跨实例waiter复用完成状态。
func TestManagerEmptyFullRefreshMarksCompletion(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	redisStore := NewRedisStore(redis.NewClient(&redis.Options{Addr: server.Addr()}))
	store := &prefixAttemptStore{RedisStore: redisStore, lockKey: tablecacheMetaKey("rebuild:lock", defaultPhysicalKey("empty-full:")), second: make(chan struct{})}
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int64
	loader := func(ctx context.Context, params LoadParams) ([]Entry, error) {
		if calls.Add(1) == 1 {
			close(started)
			<-release
		}
		return nil, nil
	}
	manager1, err := newTestManager(store, []Target{{Index: "empty-full", Key: "empty-full:", Type: TypeString, Loader: loader}}, WithWait(5*time.Millisecond, 200))
	if err != nil {
		t.Fatalf("newTestManager(1) error = %v", err)
	}
	manager2, err := newTestManager(store, []Target{{Index: "empty-full", Key: "empty-full:", Type: TypeString, Loader: loader}}, WithWait(5*time.Millisecond, 200))
	if err != nil {
		t.Fatalf("newTestManager(2) error = %v", err)
	}
	firstDone := make(chan error, 1)
	go func() { firstDone <- manager1.RefreshByKey(ctx, defaultPhysicalKey("empty-full:")) }()
	<-started
	secondDone := make(chan error, 1)
	go func() { secondDone <- manager2.RefreshByKey(ctx, defaultPhysicalKey("empty-full:")) }()
	<-store.second
	close(release)
	if err := <-firstDone; err != nil {
		t.Fatalf("first full refresh error = %v", err)
	}
	if err := <-secondDone; err != nil {
		t.Fatalf("second full refresh error = %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("full loader calls = %d, want 1", calls.Load())
	}
}

// TestManagerEmptyFullRefreshSkipsMarker 验证空全量快照不会生成前缀根伪业务 key。
func TestManagerEmptyFullRefreshSkipsMarker(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	metrics := &recordingMetrics{}
	manager, err := newTestManager(NewRedisStore(client), []Target{{
		Index:            "empty-full-marker",
		Key:              "empty-full-marker:",
		Type:             TypeString,
		AllowEmptyMarker: true,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			return nil, errors.Tag(ErrNotFound)
		},
	}}, WithMetrics(metrics))
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	if err := client.Set(ctx, defaultPhysicalKey("empty-full-marker:old"), "old", 0).Err(); err != nil {
		t.Fatal(err)
	}
	target := manager.prefixTargets[0]
	if err := manager.RefreshByKey(ctx, target.Key); err != nil {
		t.Fatalf("RefreshByKey() error = %v", err)
	}
	if exists := client.Exists(ctx, defaultPhysicalKey("empty-full-marker:old"), target.Key, manager.emptyKey(target.Key)).Val(); exists != 0 {
		t.Fatalf("empty full snapshot left business or marker keys = %d", exists)
	}
	if calls := metrics.refreshEntryCountCalls.Load(); calls != 1 {
		t.Fatalf("refresh entry count metric calls = %d, want 1", calls)
	}
}

// TestManagerPrefixReplaceRequiresSafeStore 验证不支持安全替换时在调用 Loader 前失败。
func TestManagerPrefixReplaceRequiresSafeStore(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	var calls atomic.Int64
	manager, err := newTestManager(&basicStore{Store: NewRedisStore(client)}, []Target{{
		Index: "unsupported",
		Key:   "unsupported:",
		Type:  TypeString,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			calls.Add(1)
			return nil, nil
		},
	}})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	if err := manager.RefreshByKey(context.Background(), defaultPhysicalKey("unsupported:")); !errors.Is(err, ErrPrefixReplaceUnsupported) {
		t.Fatalf("RefreshByKey() error = %v, want ErrPrefixReplaceUnsupported", err)
	}
	if calls.Load() != 0 {
		t.Fatalf("loader calls = %d, want 0", calls.Load())
	}
}

// TestManagerReportsPrefixDeleteCapabilityAccurately 验证自定义 Store 缺少带锁 SCAN 时返回专用错误。
func TestManagerReportsPrefixDeleteCapabilityAccurately(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	manager, err := newTestManager(&basicStore{Store: NewRedisStore(client)}, []Target{{
		Index: "unsupported-delete",
		Key:   "unsupported-delete:",
		Type:  TypeString,
	}})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	err = manager.DeleteByPrefix(context.Background(), defaultPhysicalKey("unsupported-delete:"))
	if !errors.Is(err, ErrPrefixDeleteUnsupported) {
		t.Fatalf("DeleteByPrefix() error = %v, want ErrPrefixDeleteUnsupported", err)
	}
}

// flightWaitContext 只用于显式刷新测试：该调用链首次读取 Done 时已从 DoChan 返回，证明 waiter 已加入 flight。
type flightWaitContext struct {
	context.Context
	joined      chan struct{} // joined 在进入 singleflight 结果等待时关闭，不能用于存在更早 Done 读取的调用链。
	once        sync.Once     // once 允许后续重试和内部超时上下文重复读取 Done。
	retryJoined chan struct{} // retryJoined 可选，仅用于首轮已加入的 waiter；第二次 Done 读取表明已注册重试 flight。
	doneCalls   atomic.Int64  // doneCalls 允许重试 leader 创建子上下文时并发读取 Done。
}

// Done 保留原上下文的取消信号，只额外发布一次已加入 flight 的同步通知。
func (c *flightWaitContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.joined) })
	if c.retryJoined != nil && c.doneCalls.Add(1) == 2 {
		close(c.retryJoined)
	}
	return c.Context.Done()
}

// TestManagerSingleflightWaiterRetriesAfterLeaderCancel 验证 leader ctx 取消不会污染仍存活 waiter。
func TestManagerSingleflightWaiterRetriesAfterLeaderCancel(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	// 用例预算只限制失败等待；显式等待 Loader 启动后取消，避免慢 Redis 连接跳过待测的 leader 退出路径。
	testCtx, stopTest := context.WithTimeout(testContext(), 5*time.Second)
	defer stopTest()
	started := make(chan struct{})
	var calls atomic.Int64
	manager, err := newTestManager(NewRedisStore(client), []Target{{
		Index: "flight-cancel",
		Key:   "flight-cancel",
		Type:  TypeString,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			if calls.Add(1) == 1 {
				close(started)
				<-ctx.Done()
				return nil, errors.Tag(ctx.Err())
			}
			return []Entry{{Key: params.Key, Value: "ok"}}, nil
		},
	}})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	leaderCtx, cancel := context.WithCancel(testCtx)
	defer cancel()
	leaderDone := make(chan error, 1)
	go func() { leaderDone <- manager.RefreshByKey(leaderCtx, defaultPhysicalKey("flight-cancel")) }()
	select {
	case <-started:
	case <-testCtx.Done():
		t.Fatal("leader did not enter Loader")
	}
	waiterDone := make(chan error, 1)
	waiterCtx := &flightWaitContext{Context: testCtx, joined: make(chan struct{})}
	go func() { waiterDone <- manager.RefreshByKey(waiterCtx, defaultPhysicalKey("flight-cancel")) }()
	select {
	case <-waiterCtx.joined:
	case <-testCtx.Done():
		t.Fatal("waiter did not join the first flight")
	}
	cancel()
	select {
	case err := <-leaderDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("leader error = %v, want context.Canceled", err)
		}
	case <-testCtx.Done():
		t.Fatal("canceled leader did not return")
	}
	select {
	case err := <-waiterDone:
		if err != nil {
			t.Fatalf("waiter error = %v", err)
		}
	case <-testCtx.Done():
		t.Fatal("live waiter did not finish after leader cancellation")
	}
	if calls.Load() != 2 {
		t.Fatalf("loader calls = %d, want 2", calls.Load())
	}
}

// TestManagerSingleflightLeaderCancelRetriesStayCoalesced 验证多个 waiter 重试时仍只创建一个新 flight。
func TestManagerSingleflightLeaderCancelRetriesStayCoalesced(t *testing.T) {
	ctx, cancel := context.WithTimeout(testContext(), 5*time.Second)
	defer cancel()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	firstStarted := make(chan struct{})
	retryStarted := make(chan struct{})
	retryRelease := make(chan struct{})
	var calls atomic.Int64
	manager, err := newTestManager(NewRedisStore(client), []Target{{
		Index: "flight-cancel-many",
		Key:   "flight-cancel-many",
		Type:  TypeString,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			call := calls.Add(1)
			if call == 1 {
				close(firstStarted)
				<-ctx.Done()
				return nil, errors.Tag(ctx.Err())
			}
			if call == 2 {
				close(retryStarted)
			}
			select {
			case <-retryRelease:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return []Entry{{Key: params.Key, Value: "ok"}}, nil
		},
	}})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	leaderCtx, cancelLeader := context.WithCancel(ctx)
	defer cancelLeader()
	leaderDone := make(chan error, 1)
	go func() { leaderDone <- manager.RefreshByKey(leaderCtx, defaultPhysicalKey("flight-cancel-many")) }()
	select {
	case <-firstStarted:
	case <-ctx.Done():
		t.Fatal("leader did not enter Loader")
	}

	const waiters = 24
	waiterContexts := make([]*flightWaitContext, waiters)
	waiterDone := make(chan error, waiters)
	for index := range waiters {
		waiterCtx := &flightWaitContext{Context: ctx, joined: make(chan struct{}), retryJoined: make(chan struct{})}
		waiterContexts[index] = waiterCtx
		go func() {
			waiterDone <- manager.RefreshByKey(waiterCtx, defaultPhysicalKey("flight-cancel-many"))
		}()
	}
	for _, waiterCtx := range waiterContexts {
		select {
		case <-waiterCtx.joined:
		case <-ctx.Done():
			t.Fatal("waiter did not join the first flight")
		}
	}
	cancelLeader()
	if err := <-leaderDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("leader error = %v, want context.Canceled", err)
	}
	select {
	case <-retryStarted:
	case <-ctx.Done():
		t.Fatal("retry Loader did not start")
	}
	// 全部 waiter 注册第二轮后才放行 Loader，避免迟到请求在测试放行后另开合法的新刷新。
	for _, waiterCtx := range waiterContexts {
		select {
		case <-waiterCtx.retryJoined:
		case <-ctx.Done():
			t.Fatal("waiter did not join the retry flight")
		}
	}
	if got := calls.Load(); got != 2 {
		close(retryRelease)
		t.Fatalf("loader calls before retry release = %d, want 2", got)
	}
	close(retryRelease)
	for range waiters {
		if err := <-waiterDone; err != nil {
			t.Fatalf("waiter error = %v", err)
		}
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("loader calls after all waiters completed = %d, want 2", got)
	}
}

// TestManagerLoadThroughOverridesDoNotShareFlight 验证不同临时 Loader 不复用同一 flight 结果。
func TestManagerLoadThroughOverridesDoNotShareFlight(t *testing.T) {
	ctx, cancel := context.WithTimeout(testContext(), 5*time.Second)
	defer cancel()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	store := &acquireSignalStore{RedisStore: NewRedisStore(client), secondAttempt: make(chan struct{})}
	manager, err := newTestManager(store, []Target{{Index: "override", Key: "override", Type: TypeString}})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	firstStarted := make(chan struct{})
	firstRelease := make(chan struct{})
	var firstCalls atomic.Int64
	var secondCalls atomic.Int64
	firstDone := make(chan error, 1)
	go func() {
		var value string
		_, err := manager.LoadThroughWithOptions(ctx, defaultPhysicalKey("override"), &value, LoadThroughOptions{Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			firstCalls.Add(1)
			close(firstStarted)
			select {
			case <-firstRelease:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return []Entry{{Key: params.Key, Value: "first"}}, nil
		}})
		firstDone <- err
	}()
	select {
	case <-firstStarted:
	case <-ctx.Done():
		t.Fatal("first Loader did not start")
	}
	secondDone := make(chan error, 1)
	go func() {
		var value string
		_, err := manager.LoadThroughWithOptions(ctx, defaultPhysicalKey("override"), &value, LoadThroughOptions{Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			secondCalls.Add(1)
			return []Entry{{Key: params.Key, Value: "second"}}, nil
		}})
		secondDone <- err
	}()
	// 第二次锁申请证明覆盖 Loader 的调用没有合并进仍被阻塞的首轮 flight。
	select {
	case <-store.secondAttempt:
	case <-ctx.Done():
		t.Fatal("override did not enter an independent flight")
	}
	close(firstRelease)
	if err := <-firstDone; err != nil {
		t.Fatalf("first LoadThrough() error = %v", err)
	}
	if err := <-secondDone; err != nil {
		t.Fatalf("second LoadThrough() error = %v", err)
	}
	if firstCalls.Load() != 1 || secondCalls.Load() != 0 {
		t.Fatalf("loader calls = %d/%d, want 1/0 after shared Redis completion", firstCalls.Load(), secondCalls.Load())
	}
}

// TestManagerLoadThroughWithoutReadableStateRetriesLoader 验证单次 Loader 覆盖不共享空结果完成标记。
func TestManagerLoadThroughWithoutReadableStateRetriesLoader(t *testing.T) {
	ctx, cancel := context.WithTimeout(testContext(), 5*time.Second)
	defer cancel()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	store := &acquireSignalStore{RedisStore: NewRedisStore(client), secondAttempt: make(chan struct{})}
	manager, err := newTestManager(store, []Target{{Index: "no-state", Key: "no-state", Type: TypeString}})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	firstStarted := make(chan struct{})
	firstRelease := make(chan struct{})
	var firstCalls atomic.Int64
	var secondCalls atomic.Int64
	firstDone := make(chan error, 1)
	go func() {
		var value string
		_, err := manager.LoadThroughWithOptions(ctx, defaultPhysicalKey("no-state"), &value, LoadThroughOptions{Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			firstCalls.Add(1)
			close(firstStarted)
			select {
			case <-firstRelease:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return nil, nil
		}})
		firstDone <- err
	}()
	select {
	case <-firstStarted:
	case <-ctx.Done():
		t.Fatal("first Loader did not start")
	}
	secondDone := make(chan error, 1)
	go func() {
		var value string
		_, err := manager.LoadThroughWithOptions(ctx, defaultPhysicalKey("no-state"), &value, LoadThroughOptions{Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			secondCalls.Add(1)
			return nil, nil
		}})
		secondDone <- err
	}()
	select {
	case <-store.secondAttempt:
	case <-ctx.Done():
		t.Fatal("second empty override did not enter an independent flight")
	}
	close(firstRelease)
	if err := <-firstDone; err != nil {
		t.Fatalf("first LoadThrough() error = %v", err)
	}
	if err := <-secondDone; err != nil {
		t.Fatalf("second LoadThrough() error = %v", err)
	}
	if firstCalls.Load() != 1 || secondCalls.Load() != 1 {
		t.Fatalf("loader calls = %d/%d, want 1/1 without readable state", firstCalls.Load(), secondCalls.Load())
	}
}

// TestManagerInternalLoaderTimeoutDoesNotRetryFlight 验证内部Loader超时不会被误判为leader caller取消。
func TestManagerInternalLoaderTimeoutDoesNotRetryFlight(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	var calls atomic.Int64
	started := make(chan struct{})
	manager, err := newTestManager(NewRedisStore(client), []Target{{
		Index:         "internal-timeout",
		Key:           "internal-timeout",
		Type:          TypeString,
		LoaderTimeout: 500 * time.Millisecond,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			if calls.Add(1) == 1 {
				close(started)
			}
			<-ctx.Done()
			return nil, errors.Tag(ctx.Err())
		},
	}})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	results := make(chan error, 2)
	for range 2 {
		go func() { results <- manager.RefreshByKey(context.Background(), defaultPhysicalKey("internal-timeout")) }()
	}
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("loader did not start")
	}
	for range 2 {
		if err := <-results; !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("RefreshByKey() error = %v, want deadline exceeded", err)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("loader calls = %d, want 1", calls.Load())
	}
}

// TestManagerPartialHashRefreshPreservesFields 验证缺少字段触发局部回源且不会覆盖已有 Hash。
func TestManagerPartialHashRefreshPreservesFields(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	if err := client.HSet(ctx, defaultPhysicalKey("partial:1"), "name", "alpha").Err(); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int64
	manager, err := newTestManager(NewRedisStore(client), []Target{{
		Index: "partial",
		Key:   "partial:",
		Type:  TypeHash,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			calls.Add(1)
			return []Entry{{Key: params.Key, Type: TypeHash, Value: map[string]any{"status": "enabled"}}}, nil
		},
	}})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	var value map[string]string
	result, err := manager.LoadThroughWithOptions(ctx, defaultPhysicalKey("partial:1"), &value, LoadThroughOptions{Fields: []string{"status"}})
	if err != nil {
		t.Fatalf("LoadThroughWithOptions() error = %v", err)
	}
	if result.State != LookupStateHit || value["status"] != "enabled" || calls.Load() != 1 {
		t.Fatalf("result=%+v value=%v calls=%d", result, value, calls.Load())
	}
	all := client.HGetAll(ctx, defaultPhysicalKey("partial:1")).Val()
	if all["name"] != "alpha" || all["status"] != "enabled" {
		t.Fatalf("hash = %v, want preserved name and refreshed status", all)
	}
}

// TestManagerPartialHashWithoutEmptyMarkerNeedsPageAndDeleteStore 验证关闭字段空值后不强制自定义Store实现registry能力。
func TestManagerPartialHashWithoutEmptyMarkerNeedsPageAndDeleteStore(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	redisStore := NewRedisStore(redis.NewClient(&redis.Options{Addr: server.Addr()}))
	store := &pageOnlyStore{Store: redisStore, page: redisStore, fields: redisStore}
	manager, err := newTestManager(store, []Target{{
		Index: "page-only",
		Key:   "page-only",
		Type:  TypeHash,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			return []Entry{{Key: params.Key, Type: TypeHash, Value: map[string]any{"status": "ok"}}}, nil
		},
	}})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	var value map[string]string
	result, err := manager.LoadThroughWithOptions(ctx, defaultPhysicalKey("page-only"), &value, LoadThroughOptions{Fields: []string{"status"}})
	if err != nil {
		t.Fatalf("LoadThroughWithOptions() error = %v", err)
	}
	if result.State != LookupStateHit || value["status"] != "ok" {
		t.Fatalf("result=%+v value=%v, want hit/status=ok", result, value)
	}
}

// TestManagerPartialHashWithoutEmptyMarkerDeletesStaleFields 验证 fields 空回源会删除请求字段而保留其它 Hash 内容。
func TestManagerPartialHashWithoutEmptyMarkerDeletesStaleFields(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	store := NewRedisStore(client)
	key := defaultPhysicalKey("fields-empty-delete")
	if err := client.HSet(ctx, key, "name", "alpha", "status", "stale").Err(); err != nil {
		t.Fatalf("HSet() error = %v", err)
	}
	if err := client.Expire(ctx, key, time.Hour).Err(); err != nil {
		t.Fatalf("Expire() error = %v", err)
	}
	manager, err := newTestManager(store, []Target{{
		Index: "fields-empty-delete",
		Key:   "fields-empty-delete",
		Type:  TypeHash,
		Loader: func(context.Context, LoadParams) ([]Entry, error) {
			return nil, errors.Tag(ErrNotFound)
		},
	}})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	if err := manager.RefreshByKey(ctx, key, "status"); err != nil {
		t.Fatalf("RefreshByKey(fields) error = %v", err)
	}
	values := client.HGetAll(ctx, key).Val()
	if len(values) != 1 || values["name"] != "alpha" {
		t.Fatalf("hash = %v, want only name=alpha", values)
	}
	if ttl := client.TTL(ctx, key).Val(); ttl <= 0 {
		t.Fatalf("hash TTL = %v, want preserved positive TTL", ttl)
	}
	if exists := client.Exists(ctx, manager.fieldsEmptyKey(key)).Val(); exists != 0 {
		t.Fatalf("fields empty registry exists = %d, want 0", exists)
	}
}

// TestManagerPartialHashWithoutEmptyMarkerClearsRegistry 验证正向字段写回清除整个历史负缓存 registry。
func TestManagerPartialHashWithoutEmptyMarkerClearsRegistry(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	redisStore := NewRedisStore(redis.NewClient(&redis.Options{Addr: server.Addr()}))
	manager, err := newTestManager(redisStore, []Target{{
		Index: "fields-disabled",
		Key:   "fields-disabled",
		Type:  TypeHash,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			return []Entry{{Key: params.Key, Type: TypeHash, Value: map[string]any{"status": "ok"}}}, nil
		},
	}})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	key := defaultPhysicalKey("fields-disabled")
	registryKey := manager.fieldsEmptyKey(key)
	otherFieldsID := fieldsID([]string{"name"})
	if err := redisStore.ReplaceFieldsWithEmpty(ctx, acquireTestLockGuard(t, redisStore, key), key, registryKey, otherFieldsID, []string{"name"}, time.Minute); err != nil {
		t.Fatalf("ReplaceFieldsWithEmpty() error = %v", err)
	}
	if err := manager.RefreshByKey(ctx, defaultPhysicalKey("fields-disabled"), "status"); err != nil {
		t.Fatalf("RefreshByKey(fields) error = %v", err)
	}
	marked, err := redisStore.HasFieldsEmpty(ctx, registryKey, otherFieldsID)
	if err != nil {
		t.Fatalf("HasFieldsEmpty() error = %v", err)
	}
	if marked {
		t.Fatal("partial refresh kept a stale fields signature")
	}
}

// TestManagerPartialHashEmptyMarkerRemovesStaleFields 验证字段级空值会删除请求字段并保留其它业务字段。
func TestManagerPartialHashEmptyMarkerRemovesStaleFields(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	if err := client.HSet(ctx, defaultPhysicalKey("partial-empty:1"), "name", "alpha", "status", "stale").Err(); err != nil {
		t.Fatal(err)
	}
	manager, err := newTestManager(NewRedisStore(client), []Target{{
		Index:            "partial-empty",
		Key:              "partial-empty:",
		Type:             TypeHash,
		AllowEmptyMarker: true,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			return nil, errors.Tag(ErrNotFound)
		},
	}})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	if err := manager.RefreshByKey(ctx, defaultPhysicalKey("partial-empty:1"), "status"); err != nil {
		t.Fatalf("RefreshByKey(fields) error = %v", err)
	}
	if status := client.HGet(ctx, defaultPhysicalKey("partial-empty:1"), "status").Val(); status != "" {
		t.Fatalf("stale status = %q, want deleted", status)
	}
	var value map[string]string
	result, err := manager.LoadThroughWithOptions(ctx, defaultPhysicalKey("partial-empty:1"), &value, LoadThroughOptions{Fields: []string{"status"}})
	if err != nil {
		t.Fatalf("LoadThroughWithOptions() error = %v", err)
	}
	if result.State != LookupStateEmpty || client.HGet(ctx, defaultPhysicalKey("partial-empty:1"), "name").Val() != "alpha" {
		t.Fatalf("result=%+v hash=%v", result, client.HGetAll(ctx, defaultPhysicalKey("partial-empty:1")).Val())
	}
	fieldsStore := any(manager.store).(FieldsEmptyStore)
	marked, err := fieldsStore.HasFieldsEmpty(ctx, manager.fieldsEmptyKey(defaultPhysicalKey("partial-empty:1")), fieldsID([]string{"status"}))
	if err != nil || !marked {
		t.Fatal("fields empty marker not written")
	}
}

// TestManagerPartialHashMarkersAreIndependent 验证字段 marker 独立到期，正向写回统一撤销历史负缓存。
func TestManagerPartialHashMarkersAreIndependent(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	manager, err := newTestManager(NewRedisStore(client), []Target{{
		Index:            "field-marker",
		Key:              "field-marker:",
		Type:             TypeHash,
		EmptyTTL:         100 * time.Millisecond,
		AllowEmptyMarker: true,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			return []Entry{{Key: params.Key, Type: TypeHash, Value: map[string]any{params.Fields[0]: "ok"}}}, nil
		},
	}})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	target := manager.prefixTargets[0]
	left := []string{"name"}
	right := []string{"status"}
	key := defaultPhysicalKey("field-marker:1")
	if err := manager.writeFieldsEmptyMarker(ctx, target, key, left, acquireTestLockGuard(t, manager.store, key)); err != nil {
		t.Fatal(err)
	}
	target.EmptyTTL = 200 * time.Millisecond
	if err := manager.writeFieldsEmptyMarker(ctx, target, key, right, acquireTestLockGuard(t, manager.store, defaultPhysicalKey("field-marker:1:right"))); err != nil {
		t.Fatal(err)
	}
	registryKey := manager.fieldsEmptyKey(key)
	leftExpiry := client.ZScore(ctx, registryKey, fieldsID(left)).Val()
	rightExpiry := client.ZScore(ctx, registryKey, fieldsID(right)).Val()
	if rightExpiry-leftExpiry < 90 {
		t.Fatalf("field marker expiries = %.0f/%.0f, want independent TTL scores", leftExpiry, rightExpiry)
	}
	// 任一字段成功写回都清除整个 registry，避免重叠组合留下假阴性。
	if err := manager.RefreshByKey(ctx, defaultPhysicalKey("field-marker:1"), "name"); err != nil {
		t.Fatalf("RefreshByKey(fields) error = %v", err)
	}
	leftMarked, _ := any(manager.store).(FieldsEmptyStore).HasFieldsEmpty(ctx, registryKey, fieldsID(left))
	rightMarked, _ := any(manager.store).(FieldsEmptyStore).HasFieldsEmpty(ctx, registryKey, fieldsID(right))
	if leftMarked || rightMarked {
		t.Fatal("successful field refresh kept stale fields markers")
	}
}

// TestFieldsIDSeparatesDelimiterContent 验证字段内容中的分隔符不会造成签名碰撞。
func TestFieldsIDSeparatesDelimiterContent(t *testing.T) {
	left := fieldsID(normalizeFields([]string{"a,b", "c"}))
	right := fieldsID(normalizeFields([]string{"a", "b,c"}))
	if left == right {
		t.Fatalf("fields signatures collide: %s", left)
	}
}

// TestManagerLoaderBulkheadBoundsConcurrency 验证全局回源上限和等待槽位取消。
func TestManagerLoaderBulkheadBoundsConcurrency(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int64
	var startedOnce sync.Once
	manager, err := newTestManager(NewRedisStore(client), []Target{{
		Index: "bulkhead",
		Key:   "bulkhead:",
		Type:  TypeString,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			calls.Add(1)
			startedOnce.Do(func() { close(started) })
			<-release
			return []Entry{{Key: params.Key, Value: "ok"}}, nil
		},
	}}, WithLoaderConcurrency(1))
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	firstDone := make(chan error, 1)
	go func() { firstDone <- manager.RefreshByKey(context.Background(), defaultPhysicalKey("bulkhead:1")) }()
	<-started
	secondCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := manager.RefreshByKey(secondCtx, defaultPhysicalKey("bulkhead:2")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second RefreshByKey() error = %v, want deadline exceeded", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("loader calls = %d, want 1", calls.Load())
	}
	close(release)
	if err := <-firstDone; err != nil {
		t.Fatalf("first RefreshByKey() error = %v", err)
	}
}

// TestManagerHiddenEmptyFailureOrdering 验证索引和安全状态切换按失败保守顺序执行。
func TestManagerHiddenEmptyFailureOrdering(t *testing.T) {
	tests := []struct {
		name        string
		failAdd     bool
		failReplace bool
		wantOld     bool
		wantMarker  bool
		wantCalls   int64
		wantError   bool
	}{
		{name: "add", failAdd: true, wantOld: true, wantError: true},
		{name: "replace", failReplace: true, wantOld: true, wantCalls: 1, wantError: true},
		{name: "superset", wantMarker: true, wantCalls: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			server := runStandaloneRedis(t)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			store := &hiddenFaultStore{RedisStore: NewRedisStore(client), failAdd: tt.failAdd, failReplace: tt.failReplace}
			manager, err := newTestManager(store, []Target{{
				Index:            "hidden-fault",
				Key:              "hidden-fault:",
				Type:             TypeString,
				AllowEmptyMarker: true,
				Loader:           func(ctx context.Context, params LoadParams) ([]Entry, error) { return nil, errors.Tag(ErrNotFound) },
			}})
			if err != nil {
				t.Fatalf("newTestManager() error = %v", err)
			}
			key := defaultPhysicalKey("hidden-fault:1")
			if err := client.Set(ctx, key, "old", 0).Err(); err != nil {
				t.Fatal(err)
			}
			if err := manager.RefreshByKey(ctx, defaultPhysicalKey("hidden-fault:1")); (err != nil) != tt.wantError {
				t.Fatalf("RefreshByKey() error = %v, wantError %v", err, tt.wantError)
			}
			if got := client.Exists(ctx, key).Val() == 1; got != tt.wantOld {
				t.Fatalf("old exists = %v, want %v", got, tt.wantOld)
			}
			if got := client.Exists(ctx, manager.emptyKey(key)).Val() == 1; got != tt.wantMarker {
				t.Fatalf("marker exists = %v, want %v", got, tt.wantMarker)
			}
			if store.replaceCalls.Load() != tt.wantCalls {
				t.Fatalf("replace calls = %d, want %d", store.replaceCalls.Load(), tt.wantCalls)
			}
		})
	}
}

// TestManagerEmptyCollectionMarkerKeepsIndexSuperset 验证空集合提交后在线索引保留安全超集。
func TestManagerEmptyCollectionMarkerKeepsIndexSuperset(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	store := &hiddenFaultStore{RedisStore: NewRedisStore(client)}
	var calls atomic.Int64 // calls 先提交普通集合建立索引，再切换为空集合。
	manager, err := newTestManager(store, []Target{{
		Index: "empty-collection-fault",
		Key:   "empty-collection-fault:",
		Type:  TypeList,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			if calls.Add(1) == 1 {
				return []Entry{{Key: params.Key, Type: TypeList, Value: []string{"old"}}}, nil
			}
			return []Entry{{Key: params.Key, Type: TypeList, Value: []string{}}}, nil
		},
	}})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	key := defaultPhysicalKey("empty-collection-fault:1")
	if err := manager.RefreshByKey(ctx, key); err != nil {
		t.Fatalf("initial RefreshByKey() error = %v", err)
	}
	indexKey := manager.prefixIndexKey(manager.prefixTargets[0])
	if !testPrefixIndexContains(ctx, client, indexKey, key) {
		t.Fatal("initial business key is missing from prefix index")
	}
	if err := manager.RefreshByKey(ctx, key); err != nil {
		t.Fatalf("RefreshByKey() error = %v", err)
	}
	if exists := client.Exists(ctx, key).Val(); exists != 0 {
		t.Fatalf("old list exists = %d, want 0", exists)
	}
	for _, member := range []string{key, manager.emptyCollectionKey(key), manager.rebuildResultKey(key)} {
		if !testPrefixIndexContains(ctx, client, indexKey, member) {
			t.Fatalf("prefix index is missing retained or newly written member %q", member)
		}
	}
	var value []string
	result, err := manager.GetState(ctx, key, &value)
	if err != nil {
		t.Fatalf("GetState() error = %v", err)
	}
	if result.State != LookupStateHit || len(value) != 0 {
		t.Fatalf("GetState() result=%+v value=%v, want empty hit", result, value)
	}
}

// TestManagerHiddenEmptyFailureKeepsFieldsRegistry 验证隐藏空值切换失败时保留既有字段空值状态。
func TestManagerHiddenEmptyFailureKeepsFieldsRegistry(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	store := &hiddenFaultStore{RedisStore: NewRedisStore(client), failReplace: true}
	manager, err := newTestManager(store, []Target{{
		Index:            "hidden-fields-fault",
		Key:              "hidden-fields-fault:",
		Type:             TypeHash,
		AllowEmptyMarker: true,
		Loader:           func(ctx context.Context, params LoadParams) ([]Entry, error) { return nil, errors.Tag(ErrNotFound) },
	}})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	key := defaultPhysicalKey("hidden-fields-fault:1")
	registryKey := manager.fieldsEmptyKey(key)
	fields := []string{"name"}
	if err := store.ReplaceFieldsWithEmpty(ctx, acquireTestLockGuard(t, store, key), key, registryKey, fieldsID(fields), fields, time.Minute); err != nil {
		t.Fatalf("ReplaceFieldsWithEmpty() error = %v", err)
	}
	if err := manager.RefreshByKey(ctx, key); err == nil {
		t.Fatal("RefreshByKey() error = nil, want injected failure")
	}
	marked, err := store.HasFieldsEmpty(ctx, registryKey, fieldsID(fields))
	if err != nil {
		t.Fatalf("HasFieldsEmpty() error = %v", err)
	}
	if !marked {
		t.Fatal("fields empty registry was removed before hidden marker commit")
	}
}

// TestManagerConfigValidation 验证非法类型、TTL、锁和上下文策略在启动期失败。
func TestManagerConfigValidation(t *testing.T) {
	server := runStandaloneRedis(t)
	store := NewRedisStore(redis.NewClient(&redis.Options{Addr: server.Addr()}))
	tests := []struct {
		name    string
		targets []Target
		opts    []Option
	}{
		{name: "cache type", targets: []Target{{Index: "bad", Key: "bad", Type: CacheType("stream")}}},
		{name: "negative ttl", targets: []Target{{Index: "bad", Key: "bad", TTL: -time.Second}}},
		{name: "permanent jitter", targets: []Target{{Index: "bad", Key: "bad", Jitter: time.Second}}},
		{name: "refresh all loader", targets: []Target{{Index: "bad", Key: "bad", RefreshAll: true}}},
		{name: "lock renew", opts: []Option{WithLockTTL(time.Second), WithLockRenewInterval(time.Second)}},
		{name: "context policy", opts: []Option{WithRebuildContextPolicy(RebuildContextPolicy(99))}},
		{name: "scan count", opts: []Option{WithScanCount(-1)}},
		{name: "loader concurrency", opts: []Option{WithLoaderConcurrency(0)}},
		{name: "short index ttl", opts: []Option{WithPrefixKeyIndexTTL(time.Nanosecond)}},
		{name: "short epoch window", targets: []Target{{Index: "bad", Key: "bad:"}}, opts: []Option{WithPrefixEpochTTL(100 * time.Millisecond)}},
		{name: "target loader window", targets: []Target{{Index: "bad", Key: "bad:", LoaderTimeout: time.Hour}}, opts: []Option{WithPrefixEpochTTL(time.Hour)}},
		{name: "ttl overflow", targets: []Target{{Index: "bad", Key: "bad", TTL: time.Duration(math.MaxInt64), Jitter: time.Nanosecond}}},
		{name: "lock max", opts: []Option{WithLockTTL(time.Duration(math.MaxInt64))}},
		{name: "loader max", opts: []Option{WithLoaderTimeout(time.Duration(math.MaxInt64))}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := newTestManager(store, tt.targets, tt.opts...)
			if err == nil {
				t.Fatal("NewManager() error = nil, want invalid config")
			}
		})
	}
}

// TestManagerScopesLoaderEpochWindowToPrefixMutations 验证只有真实存在跨 key 前缀操作的目标受代际窗口约束。
func TestManagerScopesLoaderEpochWindowToPrefixMutations(t *testing.T) {
	t.Run("fixed target", func(t *testing.T) {
		server := runStandaloneRedis(t)
		manager, err := newTestManager(NewRedisStore(redis.NewClient(&redis.Options{Addr: server.Addr()})), []Target{{
			Index: "epoch-window-fixed",
			Key:   "epoch-window-fixed",
			Type:  TypeString,
			Loader: func(_ context.Context, params LoadParams) ([]Entry, error) {
				return []Entry{{Key: params.Key, Type: TypeString, Value: "ok"}}, nil
			},
		}}, WithPrefixEpochTTL(2*time.Second), WithLoaderTimeout(1500*time.Millisecond))
		if err != nil {
			t.Fatalf("newTestManager() error = %v", err)
		}
		var value string
		result, err := manager.LoadThroughWithOptions(context.Background(), defaultPhysicalKey("epoch-window-fixed"), &value, LoadThroughOptions{
			LoaderTimeout: 1800 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("LoadThroughWithOptions() error = %v", err)
		}
		if result.State != LookupStateHit || value != "ok" {
			t.Fatalf("LoadThroughWithOptions() = %#v/%q, want hit/ok", result, value)
		}
	})

	t.Run("distributed untagged prefix", func(t *testing.T) {
		server := runStandaloneRedis(t)
		ring := redis.NewRing(&redis.RingOptions{Addrs: map[string]string{"one": server.Addr()}})
		t.Cleanup(func() { _ = ring.Close() })
		_, err := newTestManager(NewRedisStore(ring), []Target{{
			Index: "epoch-window-ring",
			Key:   "epoch-window-ring:",
			Type:  TypeString,
			Loader: func(_ context.Context, params LoadParams) ([]Entry, error) {
				return []Entry{{Key: params.Key, Type: TypeString, Value: "ok"}}, nil
			},
		}}, WithPrefixEpochTTL(2*time.Second), WithLoaderTimeout(1500*time.Millisecond))
		if !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("newTestManager() error = %v, want ErrInvalidConfig", err)
		}
	})

	t.Run("key prefix introduces distributed hash tag", func(t *testing.T) {
		server := runStandaloneRedis(t)
		ring := redis.NewRing(&redis.RingOptions{Addrs: map[string]string{"one": server.Addr()}})
		t.Cleanup(func() { _ = ring.Close() })
		_, err := newTestManager(NewRedisStore(ring), []Target{{
			Index: "epoch-window-tagged",
			Key:   "epoch-window-tagged:",
			Type:  TypeString,
		}}, WithKeyPrefix("tc:{all}:"), WithPrefixEpochTTL(2*time.Second), WithLoaderTimeout(1500*time.Millisecond))
		if !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("newTestManager() error = %v, want ErrInvalidConfig", err)
		}
	})
}

// TestManagerIgnoresUnrelatedValidateMethod 验证自定义 Store 的通用 Validate 方法不会被构造器误调用。
func TestManagerIgnoresUnrelatedValidateMethod(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	store := &unrelatedValidateStore{Store: NewRedisStore(client)}
	manager, err := newTestManager(store, []Target{{
		Index: "custom-validate",
		Key:   "custom-validate",
		Type:  TypeString,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			return []Entry{{Key: params.Key, Value: "ok"}}, nil
		},
	}})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	if err := manager.RefreshByKey(ctx, defaultPhysicalKey("custom-validate")); err != nil {
		t.Fatalf("RefreshByKey() error = %v", err)
	}
	if store.validateCalls.Load() != 0 {
		t.Fatalf("unrelated Validate calls = %d, want 0", store.validateCalls.Load())
	}
	if value := client.Get(ctx, defaultPhysicalKey("custom-validate")).Val(); value != "ok" {
		t.Fatalf("cached value = %q, want ok", value)
	}
}

// TestManagerFullRefreshRejectsIncrementalEntry 验证权威快照不会混入旧集合成员。
func TestManagerFullRefreshRejectsIncrementalEntry(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	incremental := true
	manager, err := newTestManager(NewRedisStore(client), []Target{{
		Index: "full-overwrite",
		Key:   "full-overwrite:",
		Type:  TypeHash,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			entry := Entry{Key: params.Key + "1", Type: TypeHash, Value: map[string]string{"new": "value"}}
			if incremental {
				entry.Overwrite = Bool(false)
			}
			return []Entry{entry}, nil
		},
	}})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	if err := client.HSet(ctx, defaultPhysicalKey("full-overwrite:1"), "old", "value").Err(); err != nil {
		t.Fatal(err)
	}
	target := manager.prefixTargets[0]
	if err := manager.RefreshByKey(ctx, target.Key); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("incremental full RefreshByKey() error = %v, want ErrInvalidConfig", err)
	}
	if value := client.HGet(ctx, defaultPhysicalKey("full-overwrite:1"), "old").Val(); value != "value" {
		t.Fatalf("old field after rejected refresh = %q, want value", value)
	}
	incremental = false
	if err := manager.RefreshByKey(ctx, target.Key); err != nil {
		t.Fatalf("overwrite full RefreshByKey() error = %v", err)
	}
	values := client.HGetAll(ctx, defaultPhysicalKey("full-overwrite:1")).Val()
	if len(values) != 1 || values["new"] != "value" {
		t.Fatalf("full snapshot fields = %#v, want only new field", values)
	}
}

// TestManagerPrefixRootRejectsFields 验证前缀全量入口不会被 fields 误降级成局部刷新。
func TestManagerPrefixRootRejectsFields(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	var loaderCalls atomic.Int64
	manager, err := newTestManager(NewRedisStore(client), []Target{{
		Index: "prefix-fields",
		Key:   "prefix-fields:",
		Type:  TypeHash,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			loaderCalls.Add(1)
			return []Entry{{Key: params.Key, Type: TypeHash, Value: map[string]string{"name": "new"}}}, nil
		},
	}})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	if err := client.HSet(ctx, defaultPhysicalKey("prefix-fields:1"), "name", "one").Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.HSet(ctx, defaultPhysicalKey("prefix-fields:2"), "name", "two").Err(); err != nil {
		t.Fatal(err)
	}
	target := manager.prefixTargets[0]
	if err := manager.RefreshByKey(ctx, target.Key, "name"); !errors.Is(err, ErrPartialHashUnsupported) {
		t.Fatalf("RefreshByKey(prefix, fields) error = %v, want ErrPartialHashUnsupported", err)
	}
	var value map[string]string
	_, err = manager.GetOrRefreshWithOptions(ctx, target.Key, &value, LoadThroughOptions{Fields: []string{"name"}})
	if !errors.Is(err, ErrPartialHashUnsupported) {
		t.Fatalf("GetOrRefreshWithOptions(prefix, fields) error = %v, want ErrPartialHashUnsupported", err)
	}
	if loaderCalls.Load() != 0 {
		t.Fatalf("loader calls = %d, want 0", loaderCalls.Load())
	}
	if first := client.HGet(ctx, defaultPhysicalKey("prefix-fields:1"), "name").Val(); first != "one" {
		t.Fatalf("first sibling = %q, want one", first)
	}
	if second := client.HGet(ctx, defaultPhysicalKey("prefix-fields:2"), "name").Val(); second != "two" {
		t.Fatalf("second sibling = %q, want two", second)
	}
}

// TestManagerWaitPolicyHandlesMaxDuration 验证退避次数计算不会按超大Duration循环。
func TestManagerWaitPolicyHandlesMaxDuration(t *testing.T) {
	manager := &Manager{lockTTL: time.Duration(math.MaxInt64), loaderTTL: time.Duration(math.MaxInt64)}
	step, times := manager.waitPolicy(Target{})
	if step <= 0 || times <= 0 {
		t.Fatalf("waitPolicy() = %s/%d, want positive", step, times)
	}
}

// TestManagerRejectsUnsafePerCallLoaderWindow 验证前缀操作可达时单次超时不能越过代际安全窗口。
func TestManagerRejectsUnsafePerCallLoaderWindow(t *testing.T) {
	server := runStandaloneRedis(t)
	var calls atomic.Int64
	manager, err := newTestManager(NewRedisStore(redis.NewClient(&redis.Options{Addr: server.Addr()})), []Target{{
		Index: "call-window",
		Key:   "call-window:",
		Type:  TypeString,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			calls.Add(1)
			return nil, nil
		},
	}}, WithPrefixEpochTTL(2*time.Second), WithLoaderTimeout(500*time.Millisecond))
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	var value string
	_, err = manager.LoadThroughWithOptions(context.Background(), defaultPhysicalKey("call-window:1"), &value, LoadThroughOptions{LoaderTimeout: 1500 * time.Millisecond})
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("LoadThroughWithOptions() error = %v, want ErrInvalidConfig", err)
	}
	if calls.Load() != 0 {
		t.Fatalf("loader calls = %d, want 0", calls.Load())
	}
}

// TestRefreshWriteEntriesDoesNotDuplicateEmptyCollection 验证一个空集合只生成一个 marker。
func TestRefreshWriteEntriesDoesNotDuplicateEmptyCollection(t *testing.T) {
	manager := &Manager{}
	entries := manager.refreshWriteEntries([]Entry{{Key: "empty-list", Type: TypeList, Value: []string{}}})
	if len(entries) != 1 || entries[0].Key != manager.emptyCollectionKey("empty-list") {
		t.Fatalf("write entries = %#v, want one empty collection marker", entries)
	}
}

// TestManagerIndexDisableInvalidatesReady 验证关闭索引期间的写入不会让后续实例复用旧ready。
func TestManagerIndexDisableInvalidatesReady(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	store := NewRedisStore(redis.NewClient(&redis.Options{Addr: server.Addr()}))
	on, err := newTestManager(store, []Target{{
		Index: "toggle-index",
		Key:   "toggle-index:",
		Type:  TypeString,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			return []Entry{{Key: defaultPhysicalKey("toggle-index:1"), Value: "one"}}, nil
		},
	}})
	if err != nil {
		t.Fatalf("newTestManager(on) error = %v", err)
	}
	if err := on.RefreshByKey(ctx, defaultPhysicalKey("toggle-index:")); err != nil {
		t.Fatalf("full refresh error = %v", err)
	}
	readyKey := on.prefixIndexReadyKey(on.prefixTargets[0])
	if store.client.Exists(ctx, readyKey).Val() != 1 {
		t.Fatal("prefix index ready missing after full refresh")
	}
	off, err := newTestManager(store, []Target{{
		Index: "toggle-index",
		Key:   "toggle-index:",
		Type:  TypeString,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			return []Entry{{Key: params.Key, Value: "two"}}, nil
		},
	}}, WithPrefixKeyIndex(false))
	if err != nil {
		t.Fatalf("newTestManager(off) error = %v", err)
	}
	if err := off.RefreshByKey(ctx, defaultPhysicalKey("toggle-index:2")); err != nil {
		t.Fatalf("off index refresh error = %v", err)
	}
	if store.client.Exists(ctx, readyKey).Val() != 0 {
		t.Fatal("index-off write preserved stale ready")
	}
	onAgain, err := newTestManager(store, []Target{{Index: "toggle-index", Key: "toggle-index:", Type: TypeString}})
	if err != nil {
		t.Fatalf("newTestManager(on again) error = %v", err)
	}
	if err := onAgain.DeleteByPrefix(ctx, defaultPhysicalKey("toggle-index:")); err != nil {
		t.Fatalf("DeleteByPrefix() error = %v", err)
	}
	if store.client.Exists(ctx, defaultPhysicalKey("toggle-index:1"), defaultPhysicalKey("toggle-index:2")).Val() != 0 {
		t.Fatal("SCAN fallback missed index-off write")
	}
}

// TestManagerWaitRebuiltRejectsStaleMarker 验证锁释放后不会接受其它 owner 遗留的完成标记。
func TestManagerWaitRebuiltRejectsStaleMarker(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	manager, err := newTestManager(NewRedisStore(client), nil, WithWait(5*time.Millisecond, 20))
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	key := "stale-owner"
	resultKey := manager.rebuildResultKey(key)
	if err := client.Set(ctx, manager.lockKey(key), "new-owner", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.Set(ctx, resultKey, "old-owner", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	locked, observedOwner, err := manager.store.AcquireRefreshLock(ctx, manager.lockKey(key), "waiter", time.Minute)
	if err != nil || locked || observedOwner != "new-owner" {
		t.Fatalf("AcquireRefreshLock() = %v/%q/%v, want competing new-owner", locked, observedOwner, err)
	}
	if err := client.Del(ctx, manager.lockKey(key)).Err(); err != nil {
		t.Fatal(err)
	}
	outcome, err := manager.waitRebuilt(ctx, Target{Index: "stale"}, key, key, resultKey, observedOwner)
	if err != nil {
		t.Fatalf("waitRebuilt() error = %v", err)
	}
	if outcome != waitRebuildRetry {
		t.Fatalf("waitRebuilt() outcome = %v, want retry", outcome)
	}
}

// TestManagerWaitRebuiltOwnerTransitions 核对锁仍存在与释放后的完成归属，读取错误不能被误判为可重试 miss。
func TestManagerWaitRebuiltOwnerTransitions(t *testing.T) {
	lockFailure := errors.New("lock read failed")
	resultFailure := errors.New("result read failed")
	for _, test := range []struct {
		name      string
		observed  string // observed 来自首次抢锁失败时的原子 owner 快照。
		owners    []any  // owners 是逐轮锁值，nil 表示该轮锁已释放。
		result    any    // result 是完成标记值，nil 表示尚未发布。
		lockErr   error
		resultErr error
		isolated  bool // isolated 表示本次覆盖配置禁止共享完成标记。
		want      waitRebuildOutcome
		wantErr   error
	}{
		{name: "held current owner", observed: "old", owners: []any{"current"}, result: "current", want: waitRebuildReady},
		{name: "held stale result", observed: "old", owners: []any{"current"}, result: "old", wantErr: ErrWaitRebuildTimeout},
		{name: "held empty owner", observed: "old", owners: []any{""}, result: "", want: waitRebuildReady},
		{name: "released observed owner", observed: "current", owners: []any{nil}, result: "current", want: waitRebuildReady},
		{name: "released unknown owner", owners: []any{nil}, result: "", want: waitRebuildRetry},
		{name: "released stale result", observed: "current", owners: []any{nil}, result: "old", want: waitRebuildRetry},
		{name: "released missing result", observed: "current", owners: []any{nil}, want: waitRebuildRetry},
		{name: "owner changes before release", observed: "old", owners: []any{"current", nil}, result: "old", want: waitRebuildRetry},
		{name: "lock error first", owners: []any{nil}, lockErr: lockFailure, resultErr: resultFailure, wantErr: lockFailure},
		{name: "released result error", owners: []any{nil}, resultErr: resultFailure, wantErr: resultFailure},
		{name: "held result error", owners: []any{"current"}, resultErr: resultFailure, wantErr: resultFailure},
		{name: "isolated held", owners: []any{"current"}, isolated: true, wantErr: ErrWaitRebuildTimeout},
		{name: "isolated released", owners: []any{nil}, isolated: true, want: waitRebuildRetry},
	} {
		t.Run(test.name, func(t *testing.T) {
			const key = "tc:owner-transition"
			// 只统计 Store 边界的调用次序；退避使用两个有限轮次，不依赖 goroutine 调度。
			lockKey := tablecacheMetaKey("rebuild:lock", key)
			resultKey := tablecacheMetaKey("rebuild:result", key) + ":requested"
			polls := 0
			var reads []string
			store := &batchObservedStore{read: func(_ context.Context, readKey string) (any, error) {
				reads = append(reads, readKey)
				var value any
				switch readKey {
				case lockKey:
					value = test.owners[min(polls, len(test.owners)-1)]
					polls++
					if test.lockErr != nil {
						return nil, test.lockErr
					}
				case resultKey:
					value = test.result
					if test.resultErr != nil {
						return nil, test.resultErr
					}
				default:
					return nil, errors.Errorf("unexpected read key %q", readKey)
				}
				if value == nil {
					return nil, ErrCacheMiss
				}
				return value, nil
			}}
			manager, err := NewManager(store, nil, WithWait(time.Millisecond, 2))
			if err != nil {
				t.Fatal(err)
			}
			if test.isolated {
				resultKey = ""
			}
			outcome, err := manager.waitRebuilt(testContext(), Target{Index: "owner-transition"}, key, key, resultKey, test.observed)
			if outcome != test.want || !errors.Is(err, test.wantErr) {
				t.Fatalf("waitRebuilt() = %v, %v; want %v, %v", outcome, err, test.want, test.wantErr)
			}
			wantReads := polls * 2
			if test.isolated || test.lockErr != nil {
				wantReads = polls
			}
			if len(reads) != wantReads {
				t.Fatalf("reads = %v, want %d lock/result reads", reads, wantReads)
			}
			for index, readKey := range reads {
				wantKey := lockKey
				if !test.isolated && index%2 == 1 {
					wantKey = resultKey
				}
				if readKey != wantKey {
					t.Fatalf("reads[%d] = %q, want %q", index, readKey, wantKey)
				}
			}
		})
	}
}

// TestManagerFastOwnerCompletionDoesNotReload 验证竞争方原子观察owner后可接受其已完成结果。
func TestManagerFastOwnerCompletionDoesNotReload(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	redisStore := NewRedisStore(redis.NewClient(&redis.Options{Addr: server.Addr()}))
	observed := make(chan struct{})
	resume := make(chan struct{})
	waiterStore := &fastOwnerBarrierStore{RedisStore: redisStore, observed: observed, resume: resume}
	loaderStarted := make(chan struct{})
	loaderRelease := make(chan struct{})
	var calls atomic.Int64
	target := Target{
		Index: "fast-owner",
		Key:   "fast-owner",
		Type:  TypeString,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			if calls.Add(1) == 1 {
				close(loaderStarted)
				<-loaderRelease
			}
			return []Entry{{Key: params.Key, Value: "ok"}}, nil
		},
	}
	leader, err := newTestManager(redisStore, []Target{target}, WithWait(5*time.Millisecond, 20))
	if err != nil {
		t.Fatalf("newTestManager(leader) error = %v", err)
	}
	waiter, err := newTestManager(waiterStore, []Target{target}, WithWait(5*time.Millisecond, 20))
	if err != nil {
		t.Fatalf("newTestManager(waiter) error = %v", err)
	}
	leaderDone := make(chan error, 1)
	go func() { leaderDone <- leader.RefreshByKey(ctx, defaultPhysicalKey("fast-owner")) }()
	<-loaderStarted
	waiterDone := make(chan error, 1)
	go func() { waiterDone <- waiter.RefreshByKey(ctx, defaultPhysicalKey("fast-owner")) }()
	<-observed
	close(loaderRelease)
	if err := <-leaderDone; err != nil {
		t.Fatalf("leader RefreshByKey() error = %v", err)
	}
	close(resume)
	if err := <-waiterDone; err != nil {
		t.Fatalf("waiter RefreshByKey() error = %v", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("loader calls = %d, want 1", got)
	}
}

// TestManagerLookupMetricRecordsFinalStateOnce 验证读穿只记录一次最终状态。
func TestManagerLookupMetricRecordsFinalStateOnce(t *testing.T) {
	server := runStandaloneRedis(t)
	metrics := &recordingMetrics{}
	manager, err := newTestManager(NewRedisStore(redis.NewClient(&redis.Options{Addr: server.Addr()})), []Target{{
		Index: "metric-once",
		Key:   "metric-once",
		Type:  TypeString,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			return []Entry{{Key: params.Key, Value: "ok"}}, nil
		},
	}}, WithMetrics(metrics))
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	var value string
	if _, err := manager.GetOrRefresh(context.Background(), defaultPhysicalKey("metric-once"), &value); err != nil {
		t.Fatalf("GetOrRefresh() error = %v", err)
	}
	if metrics.lookupHit.Load() != 1 || metrics.lookupMiss.Load() != 0 {
		t.Fatalf("lookup metrics hit/miss = %d/%d, want 1/0", metrics.lookupHit.Load(), metrics.lookupMiss.Load())
	}
}

// blockingPrefixReplaceStore 在全量快照提交阶段提供确定性阻塞点。
type blockingPrefixReplaceStore struct {
	*RedisStore
	replaceStarted chan struct{}
	replaceRelease chan struct{}
}

// prefixAttemptStore 记录同一前缀leadership锁的第二次竞争。
type prefixAttemptStore struct {
	*RedisStore
	lockKey string
	calls   atomic.Int64
	second  chan struct{}
}

// AcquireRefreshLock 在原子抢锁路径保留相同的第二次请求屏障。
func (s *prefixAttemptStore) AcquireRefreshLock(ctx context.Context, key string, value string, ttl time.Duration) (bool, string, error) {
	if key == s.lockKey && s.calls.Add(1) == 2 {
		close(s.second)
	}
	return s.RedisStore.AcquireRefreshLock(ctx, key, value, ttl)
}

// blockingMutationStore 在单key业务写入时阻塞，验证full起始代际锁序。
type blockingMutationStore struct {
	*RedisStore
	key           string        // key 限定业务提交，代际和完成标记写入不得触发屏障。
	started       chan struct{} // started 表明单 key 已完成代际校验并进入业务写入。
	release       chan struct{} // release 由测试放行该次业务写入。
	once          atomic.Bool   // once 仅拦截首次业务写入。
	commitLockKey string        // commitLockKey 定位共享前缀提交锁，不计成员刷新锁的竞争。
	commitWait    chan struct{} // commitWait 确认全量刷新已在该提交锁上竞争失败。
	waitOnce      sync.Once     // waitOnce 允许轮询重试多次观察同一次等待。
}

// ApplyMutation 在安全合并写入路径中阻塞第一次业务写入。
func (s *blockingMutationStore) ApplyMutation(ctx context.Context, mutation StoreMutation) error {
	for _, entry := range mutation.WriteEntries {
		if entry.Key != s.key || !s.once.CompareAndSwap(false, true) {
			continue
		}
		close(s.started)
		select {
		case <-s.release:
		case <-ctx.Done():
			return ctx.Err()
		}
		break
	}
	return s.RedisStore.ApplyMutation(ctx, mutation)
}

// AcquireRefreshLock 在真实提交锁竞争失败后通知测试，避免用休眠推断全量请求已经到达。
func (s *blockingMutationStore) AcquireRefreshLock(ctx context.Context, key string, value string, ttl time.Duration) (bool, string, error) {
	locked, owner, err := s.RedisStore.AcquireRefreshLock(ctx, key, value, ttl)
	if err == nil && !locked && key == s.commitLockKey {
		s.waitOnce.Do(func() { close(s.commitWait) })
	}
	return locked, owner, err
}

// ReplacePrefix 阻塞安全替换，便于验证短提交锁。
func (s *blockingPrefixReplaceStore) ReplacePrefix(ctx context.Context, mutation PrefixReplaceMutation) (int64, error) {
	close(s.replaceStarted)
	<-s.replaceRelease
	return s.RedisStore.ReplacePrefix(ctx, mutation)
}

// failingPrefixReplaceStore 模拟安全前缀替换在写入前失败。
type failingPrefixReplaceStore struct{ *RedisStore }

// ReplacePrefix 返回故障，旧业务缓存应保持可读。
func (s *failingPrefixReplaceStore) ReplacePrefix(ctx context.Context, mutation PrefixReplaceMutation) (int64, error) {
	return 0, errors.Errorf("mock replace failure")
}

// recordingPrefixReplaceStore 统计安全替换调用，验证本地校验发生在Store之前。
type recordingPrefixReplaceStore struct {
	*RedisStore
	calls atomic.Int64
}

// epochCountingStore 统计刷新路径的 Store.Read 与已废弃单 key 删除代际写入。
type epochCountingStore struct {
	*RedisStore
	reads           atomic.Int64
	keyDeleteWrites atomic.Int64
}

// Read 记录 Manager 经 Store 发起的读取；目标用例中这些读取只可能来自 epoch 校验。
func (s *epochCountingStore) Read(ctx context.Context, key string, typ CacheType) (any, error) {
	s.reads.Add(1)
	return s.RedisStore.Read(ctx, key, typ)
}

// ApplyMutation 记录单 key 删除代际写入，同时透传真实 Redis 原子变更。
func (s *epochCountingStore) ApplyMutation(ctx context.Context, mutation StoreMutation) error {
	for _, entry := range mutation.WriteEntries {
		if strings.Contains(entry.Key, ":delete:epoch:") {
			s.keyDeleteWrites.Add(1)
		}
	}
	return s.RedisStore.ApplyMutation(ctx, mutation)
}

// ReplacePrefix 记录调用后透传真实实现。
func (s *recordingPrefixReplaceStore) ReplacePrefix(ctx context.Context, mutation PrefixReplaceMutation) (int64, error) {
	s.calls.Add(1)
	return s.RedisStore.ReplacePrefix(ctx, mutation)
}

// basicStore 只暴露基础 Store，验证 Manager 不做破坏性前缀降级。
type basicStore struct{ Store }

// pageOnlyStore 仅在基础Store之外提供Hash分页读取与字段删除能力。
type pageOnlyStore struct {
	Store
	page   CollectionPageStore
	fields HashFieldsStore
}

// ReadPage 转发集合分页读取，不额外暴露字段空值registry能力。
func (s *pageOnlyStore) ReadPage(ctx context.Context, key string, typ CacheType, options ReadPageOptions) (ReadPageResult, error) {
	return s.page.ReadPage(ctx, key, typ, options)
}

// DeleteHashFields 转发带锁字段删除，不额外暴露字段空值registry能力。
func (s *pageOnlyStore) DeleteHashFields(ctx context.Context, guards []LockGuard, key string, registryKey string, fields []string) error {
	return s.fields.DeleteHashFields(ctx, guards, key, registryKey, fields)
}

// fastOwnerBarrierStore 在竞争失败返回Manager前等待leader完成，用于稳定复现快owner窗口。
type fastOwnerBarrierStore struct {
	*RedisStore
	observed chan struct{}
	resume   chan struct{}
}

// AcquireRefreshLock 原子观察当前owner，并在首次竞争失败后提供测试屏障。
func (s *fastOwnerBarrierStore) AcquireRefreshLock(ctx context.Context, key string, value string, ttl time.Duration) (bool, string, error) {
	locked, owner, err := s.RedisStore.AcquireRefreshLock(ctx, key, value, ttl)
	if err == nil && !locked {
		close(s.observed)
		select {
		case <-ctx.Done():
			return false, owner, errors.Tag(ctx.Err())
		case <-s.resume:
		}
	}
	return locked, owner, errors.Tag(err)
}

// hiddenFaultStore 注入隐藏空值索引和状态切换故障。
type hiddenFaultStore struct {
	*RedisStore
	failAdd      bool
	failReplace  bool
	replaceCalls atomic.Int64
}

// unrelatedValidateStore 带有业务自用 Validate 方法，但没有实现 table-cache 专用校验接口。
type unrelatedValidateStore struct {
	Store
	validateCalls atomic.Int64
}

// Validate 模拟第三方 Store 自有校验语义，不应被 NewManager 隐式调用。
func (s *unrelatedValidateStore) Validate() error {
	s.validateCalls.Add(1)
	return errors.Errorf("unrelated validate should not be called")
}

// ApplyMutation 在安全合并变更的索引添加阶段注入故障。
func (s *hiddenFaultStore) ApplyMutation(ctx context.Context, mutation StoreMutation) error {
	if s.failAdd && len(mutation.AddIndex) > 0 {
		return errors.Errorf("mock add index failure")
	}
	return s.RedisStore.ApplyMutation(ctx, mutation)
}

// ReplaceWithMarker 在专用安全状态切换阶段注入故障。
func (s *hiddenFaultStore) ReplaceWithMarker(ctx context.Context, guards []LockGuard, marker Entry, deleteKeys ...string) error {
	s.replaceCalls.Add(1)
	if s.failReplace {
		return errors.Errorf("mock hidden replace failure")
	}
	return s.RedisStore.ReplaceWithMarker(ctx, guards, marker, deleteKeys...)
}

// TestManagerReusedResultSerializesWithPrefixRebuild 覆盖完成代际和业务值两种复用路径的索引登记窗口。
func TestManagerReusedResultSerializesWithPrefixRebuild(t *testing.T) {
	for _, reuse := range []string{"completed_generation", "cached_value"} {
		t.Run(reuse, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(testContext(), 5*time.Second)
			defer cancel()
			server := runStandaloneRedis(t)
			start := time.Unix(1700000000, 0)
			server.SetTime(start)
			clientA := redis.NewClient(&redis.Options{Addr: server.Addr()})
			clientB := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = clientA.Close(); _ = clientB.Close() })
			storeA := &delayedAcquireStore{
				RedisStore: NewRedisStore(clientA, WithDefaultJitterRatio(0)),
				started:    make(chan struct{}), release: make(chan struct{}),
			}
			const prefix = "tc:fast-result:"
			const fastKey = prefix + "fast:0"
			const otherKey = prefix + "other:0"
			var loaderCalls atomic.Int64
			managerA, err := NewManager(storeA, []Target{{Index: "fast-result", Key: "fast-result:", Type: TypeString,
				Loader: func(context.Context, LoadParams) ([]Entry, error) {
					loaderCalls.Add(1)
					return nil, errors.New("unexpected Loader during reuse")
				},
			}}, WithPrefixKeyIndexTTL(100*time.Millisecond), WithRebuildResultTTL(time.Minute), WithScanFallback(false))
			if err != nil {
				t.Fatal(err)
			}
			resultKey := managerA.refreshResultKey(fastKey, nil, refreshOptions{missTriggered: true})
			resultShard := prefixIndexMemberShard(resultKey)
			// 全量结果不得恰好覆盖待测分片，否则遗漏的 active 位会被其他登记掩盖。
			if resultShard == prefixIndexMemberShard(otherKey) || resultShard == prefixIndexMemberShard(managerA.rebuildResultKey(prefix)) {
				t.Fatal("fixture must place the reused marker outside the full snapshot's shards")
			}
			storeB := &blockingMutationStore{RedisStore: NewRedisStore(clientB, WithDefaultJitterRatio(0)), commitWait: make(chan struct{})}
			managerB, err := NewManager(storeB, []Target{{Index: "fast-result", Key: "fast-result:", Type: TypeString,
				Loader: func(_ context.Context, params LoadParams) ([]Entry, error) {
					key := params.Key
					if key == prefix {
						key = otherKey
					}
					return []Entry{{Key: key, Value: "value"}}, nil
				},
			}}, WithPrefixKeyIndexTTL(100*time.Millisecond), WithRebuildResultTTL(time.Minute), WithScanFallback(false))
			if err != nil {
				t.Fatal(err)
			}
			storeB.commitLockKey = managerB.lockKey(managerB.prefixCommitLockName(managerB.prefixTargetsM[prefix]))
			hook := &reusedResultActivationHook{activated: make(chan struct{}), release: make(chan struct{})}
			clientA.AddHook(hook)
			var releaseOnce sync.Once
			defer releaseOnce.Do(func() { close(hook.release) })
			reusedDone := make(chan error, 1)
			go func() { _, err := managerA.GetOrRefresh(ctx, fastKey, new(string)); reusedDone <- err }()
			select {
			case <-storeA.started:
			case <-ctx.Done():
				t.Fatal("read-through did not reach its first lock attempt")
			}
			if reuse == "completed_generation" {
				_, err = managerB.GetOrRefresh(ctx, fastKey, new(string))
			} else {
				err = managerB.RefreshByKey(ctx, fastKey)
			}
			if err != nil {
				t.Fatal(err)
			}
			if ready := clientB.Exists(ctx, resultKey).Val() == 1; ready != (reuse == "completed_generation") {
				t.Fatalf("load-through completion present = %v; wrong reuse branch fixture", ready)
			}
			// 业务值与完成标记仍存活；只让短 TTL 索引过期，复用登记由缺失的 active 位开始。
			server.SetTime(start.Add(310 * time.Millisecond))
			server.FastForward(310 * time.Millisecond)
			close(storeA.release)
			select {
			case <-hook.activated:
			case <-ctx.Done():
				t.Fatal("reuse did not activate its result shard")
			}
			server.SetTime(start.Add(620 * time.Millisecond))
			server.FastForward(310 * time.Millisecond)
			fullDone := make(chan error, 1)
			go func() { fullDone <- managerB.RefreshByKey(ctx, prefix) }()
			var fullErr error
			fullFinished, waitedForCommit := false, false
			select {
			case <-storeB.commitWait:
				waitedForCommit = true
			case fullErr = <-fullDone:
				fullFinished = true
			case <-ctx.Done():
				t.Fatal("full refresh did not attempt the shared commit lock")
			}
			releaseOnce.Do(func() { close(hook.release) })
			select {
			case err := <-reusedDone:
				if err != nil {
					t.Fatalf("reused read error = %v", err)
				}
			case <-ctx.Done():
				t.Fatal("reused read did not finish")
			}
			if !fullFinished {
				select {
				case fullErr = <-fullDone:
				case <-ctx.Done():
					t.Fatal("full refresh did not finish")
				}
			}
			if fullErr != nil {
				t.Fatalf("full refresh error = %v", fullErr)
			}
			if !waitedForCommit {
				t.Error("full refresh crossed the reused result's index registration")
			}
			if got := loaderCalls.Load(); got != 0 {
				t.Errorf("reused Loader calls = %d, want 0", got)
			}
			if err := managerB.DeleteByPrefix(ctx, prefix); err != nil {
				t.Fatal(err)
			}
			if count := clientB.Exists(ctx, resultKey, fastKey, otherKey).Val(); count != 0 {
				t.Fatalf("successful prefix deletion left %d values or completion markers", count)
			}
		})
	}
}

// reusedResultActivationHook 暂停已成功激活的分片，保留真实 Lua 写入和后续 guard 校验。
type reusedResultActivationHook struct {
	activated chan struct{}
	release   chan struct{}
	fired     atomic.Bool
}

func (h *reusedResultActivationHook) DialHook(next redis.DialHook) redis.DialHook {
	return next
}

func (h *reusedResultActivationHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (h *reusedResultActivationHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		err := next(ctx, cmd)
		args := cmd.Args()
		if err == nil && cmd.Name() == "evalsha" && len(args) > 1 && args[1] == prefixIndexActivateScript.Hash() && h.fired.CompareAndSwap(false, true) {
			close(h.activated)
			select {
			case <-h.release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return err
	}
}

// TestManagerReusedResultSkipsPublicationWhenCommitLockBusy 验证附属标记超时不破坏已读缓存，也不绕过其他 owner 的提交锁。
func TestManagerReusedResultSkipsPublicationWhenCommitLockBusy(t *testing.T) {
	ctx, cancel := context.WithTimeout(testContext(), 5*time.Second)
	defer cancel()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	store := &delayedAcquireStore{
		RedisStore: NewRedisStore(client, WithDefaultJitterRatio(0)),
		started:    make(chan struct{}), release: make(chan struct{}),
	}
	logger := &recordingLogger{}
	var loaderCalls atomic.Int64
	manager, err := NewManager(store, []Target{{Index: "busy-result", Key: "busy-result:", Type: TypeString,
		Loader: func(context.Context, LoadParams) ([]Entry, error) {
			loaderCalls.Add(1)
			return nil, errors.New("unexpected Loader during reuse")
		},
	}}, WithLogger(logger))
	if err != nil {
		t.Fatal(err)
	}
	const key = "tc:busy-result:1"
	var result LookupResult
	var value string
	done := make(chan error, 1)
	go func() {
		var readErr error
		result, readErr = manager.GetOrRefresh(ctx, key, &value)
		done <- readErr
	}()
	select {
	case <-store.started:
	case <-ctx.Done():
		t.Fatal("read-through did not reach its first lock attempt")
	}
	// 首次 miss 已完成；只补业务值，不生成 load_through 完成标记，确保进入缓存值复用分支。
	if err := client.Set(ctx, key, "cached", 0).Err(); err != nil {
		t.Fatal(err)
	}
	commitKey := manager.lockKey(manager.prefixCommitLockName(manager.prefixTargets[0]))
	const otherOwner = "other-commit-owner"
	if locked, _, err := store.RedisStore.AcquireRefreshLock(ctx, commitKey, otherOwner, time.Minute); err != nil || !locked {
		t.Fatalf("acquire competing commit lock = %v, %v", locked, err)
	}
	close(store.release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("cached reuse error = %v, want nil", err)
		}
	case <-ctx.Done():
		t.Fatal("cached reuse did not finish within its bounded publication budget")
	}
	if result.State != LookupStateHit || !result.Refreshed || value != "cached" {
		t.Errorf("cached reuse = %+v, %q; want refreshed hit with cached value", result, value)
	}
	if calls := loaderCalls.Load(); calls != 0 {
		t.Errorf("Loader calls = %d, want 0", calls)
	}
	resultKey := manager.refreshResultKey(key, nil, refreshOptions{missTriggered: true})
	if count, err := client.Exists(ctx, resultKey).Result(); err != nil || count != 0 {
		t.Errorf("completion marker count = %d, %v; publication must require the commit lock", count, err)
	}
	if owner, err := client.Get(ctx, commitKey).Result(); err != nil || owner != otherOwner {
		t.Errorf("competing commit lock = %q, %v; want owner %q retained", owner, err, otherOwner)
	}
	if count, err := client.Exists(ctx, manager.lockKey(key)).Result(); err != nil || count != 0 {
		t.Errorf("own refresh lock count = %d, %v; want released", count, err)
	}
	if !logger.contains("event=\"rebuild_result_write_failed\"") {
		t.Errorf("publication failure was not logged: %v", logger.messages())
	}
}
