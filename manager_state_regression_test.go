package tablecache

import (
	"context"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Is999/go-utils/errors"
	"github.com/alicebob/miniredis/v2"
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
					if err := manager.RefreshByKey(t.Context(), manager.prefixTargets[0].Key); err != nil {
						t.Fatal(err)
					}
				}
				for index, manager := range managers {
					target := manager.prefixTargets[0]
					if err := manager.DeleteByPrefix(t.Context(), target.Key); err != nil {
						t.Fatalf("DeleteByPrefix(%q) after independent namespace refresh: %v", target.Key, err)
					}
					if count := client.Exists(t.Context(), target.Key+"row").Val(); count != 0 {
						t.Fatalf("deleted namespace %q retained %d business keys", target.Key, count)
					}
					// 删除保留两个索引的证据，且不能删除尚未处理的另一业务命名空间。
					for otherIndex, other := range managers {
						otherTarget := other.prefixTargets[0]
						if manifest, err := client.Get(t.Context(), other.prefixIndexKey(otherTarget)).Result(); err != nil || manifest != prefixIndexManifestValue {
							t.Fatalf("namespace %q manifest=%q error=%v", otherTarget.Key, manifest, err)
						}
						if ready := client.Exists(t.Context(), other.prefixIndexReadyKey(otherTarget)).Val(); ready != 1 {
							t.Fatalf("namespace %q ready count=%d", otherTarget.Key, ready)
						}
						if otherIndex > index {
							if value, err := client.Get(t.Context(), otherTarget.Key+"row").Result(); err != nil || value != otherTarget.Key {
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
			if err := second.RefreshByKey(t.Context(), prefix); err != nil {
				t.Fatal(err)
			}
			if err := off.RefreshByKey(t.Context(), prefix+"new"); err != nil {
				t.Fatal(err)
			}
			if err := first.RefreshByKey(t.Context(), first.prefixTargets[0].Key); err != nil {
				t.Fatal(err)
			}
			if err := second.DeleteByPrefix(t.Context(), prefix); !errors.Is(err, ErrScanFallbackDisabled) {
				t.Fatalf("DeleteByPrefix() error=%v, retained business keys=%d; want revoked ready to reject the stale index", err, client.Exists(t.Context(), prefix+"row", prefix+"new").Val())
			}
			if count := client.Exists(t.Context(), prefix+"row", prefix+"new").Val(); count != 2 {
				t.Fatalf("rejected delete retained %d business keys, want 2", count)
			}
			// 权威预热通过 SCAN 排除关闭索引期间的额外成员，然后重新开放索引删除。
			if err := second.RefreshByKey(t.Context(), prefix); err != nil {
				t.Fatal(err)
			}
			if count := client.Exists(t.Context(), prefix+"new").Val(); count != 0 {
				t.Fatalf("full snapshot retained %d unindexed old keys", count)
			}
			if err := second.DeleteByPrefix(t.Context(), prefix); err != nil {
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
			if err := manager.RefreshByKey(t.Context(), target.Key); err != nil {
				t.Fatal(err)
			}
			// manifest/位图/成员保持健康，只把 ready 移回旧协议位置以复现升级存量状态。
			legacyReady := metaKeyRoot + ":pidx:ready:" + target.Key
			readyValue, err := client.Get(t.Context(), manager.prefixIndexReadyKey(target)).Result()
			if err != nil {
				t.Fatal(err)
			}
			if err := client.Del(t.Context(), metaKeyRoot+":pidx_ready:"+target.Key).Err(); err != nil {
				t.Fatal(err)
			}
			if err := client.Set(t.Context(), legacyReady, readyValue, time.Minute).Err(); err != nil {
				t.Fatal(err)
			}
			if err := manager.DeleteByPrefix(t.Context(), target.Key); !errors.Is(err, ErrScanFallbackDisabled) {
				t.Fatalf("DeleteByPrefix() error=%v, want full warmup required", err)
			}
			if count := client.Exists(t.Context(), target.Key+"row", legacyReady).Val(); count != 2 {
				t.Fatalf("rejected delete retained %d business/legacy keys, want 2", count)
			}
			if err := manager.RefreshByKey(t.Context(), target.Key); err != nil {
				t.Fatal(err)
			}
			if count := client.Exists(t.Context(), manager.prefixIndexReadyKey(target), legacyReady).Val(); count != 2 {
				t.Fatalf("warmup ready/legacy count=%d, want independent records", count)
			}
			if err := manager.DeleteByPrefix(t.Context(), target.Key); err != nil {
				t.Fatal(err)
			}
			if count := client.Exists(t.Context(), target.Key+"row").Val(); count != 0 {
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
	if err := manager.RefreshByKey(t.Context(), target.Key); err != nil {
		t.Fatal(err)
	}
	// 全量刷新也上报删除计数；本断言只统计接下来的公开 DeleteByPrefix。
	metrics.calls.Store(0)
	metrics.keys.Store(0)
	keys := []string{target.Key + "1", target.Key + "2", target.Key + "3", manager.rebuildResultKey(target.Key)}
	before, err := client.Exists(t.Context(), keys...).Result()
	if err != nil || before != int64(len(keys)) {
		t.Fatalf("fixture keys=%d error=%v", before, err)
	}
	hook := &prefixManifestExpiryHook{key: manager.prefixIndexKey(target), advance: func() {
		// 真实索引删除结束后才推进 210ms：manifest 已过期，10s 提交锁仍有效，模拟合法慢删除。
		server.SetTime(start.Add(210 * time.Millisecond))
		server.FastForward(210 * time.Millisecond)
	}}
	client.AddHook(hook)
	if err := manager.DeleteByPrefix(t.Context(), target.Key); err != nil {
		t.Fatal(err)
	}
	after, err := client.Exists(t.Context(), keys...).Result()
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
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	store := &blockingPrefixReplaceStore{
		lockContentionStore: &lockContentionStore{RedisStore: NewRedisStore(client), contended: make(chan struct{})},
		replaceStarted:      make(chan struct{}),
		replaceRelease:      make(chan struct{}),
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
				if err := waitForRefreshSignal(ctx, fullRelease); err != nil {
					return nil, err
				}
				return []Entry{{Key: defaultPhysicalKey("commit-race:1"), Value: "full"}}, nil
			}
			if singleCalls.Add(1) == 1 {
				close(singleStarted)
				if err := waitForRefreshSignal(ctx, singleRelease); err != nil {
					return nil, err
				}
				return []Entry{{Key: params.Key, Value: "stale"}}, nil
			}
			return []Entry{{Key: params.Key, Value: "fresh"}}, nil
		},
	}}, WithWait(5*time.Millisecond, 200), WithMetrics(metrics))
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	store.lockKey = manager.lockKey(manager.prefixCommitLockName(manager.prefixTargets[0]))
	fullDone := make(chan error, 1)
	go func() { fullDone <- manager.RefreshByKey(ctx, defaultPhysicalKey("commit-race:")) }()
	if err := waitForRefreshSignal(ctx, fullStarted); err != nil {
		t.Fatalf("full Loader did not start: %v", err)
	}
	singleDone := make(chan error, 1)
	go func() { singleDone <- manager.RefreshByKey(ctx, defaultPhysicalKey("commit-race:1")) }()
	select {
	case <-singleStarted:
	case <-time.After(time.Second):
		t.Fatal("single loader did not enter while full loader was blocked")
	}
	close(fullRelease)
	if err := waitForRefreshSignal(ctx, store.replaceStarted); err != nil {
		t.Fatalf("full refresh did not start replacing the prefix: %v", err)
	}
	close(singleRelease)
	// 先确认单项提交确实遇到全量持有的提交锁，再检查它仍未完成。
	if err := waitForRefreshSignal(ctx, store.contended); err != nil {
		t.Fatalf("single refresh did not contend for the commit lock: %v", err)
	}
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
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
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
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	started := make(chan struct{})
	release := make(chan struct{})
	manager, err := newTestManager(NewRedisStore(client), []Target{{
		Index: "delete-full",
		Key:   "delete-full:",
		Type:  TypeString,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			close(started)
			if err := waitForRefreshSignal(ctx, release); err != nil {
				return nil, err
			}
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
	if err := waitForRefreshSignal(ctx, started); err != nil {
		t.Fatalf("full Loader did not start: %v", err)
	}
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
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	started := make(chan struct{})
	release := make(chan struct{})
	manager, err := newTestManager(NewRedisStore(client), []Target{{
		Index: "delete-prefix",
		Key:   "delete-prefix:",
		Type:  TypeString,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			close(started)
			if err := waitForRefreshSignal(ctx, release); err != nil {
				return nil, err
			}
			return []Entry{{Key: params.Key, Value: "stale"}}, nil
		},
	}})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	refreshDone := make(chan error, 1)
	go func() { refreshDone <- manager.RefreshByKey(ctx, defaultPhysicalKey("delete-prefix:1")) }()
	if err := waitForRefreshSignal(ctx, started); err != nil {
		t.Fatalf("single Loader did not start: %v", err)
	}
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
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	store := &lockContentionStore{RedisStore: NewRedisStore(client), contended: make(chan struct{})}
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int64
	loader := func(ctx context.Context, params LoadParams) ([]Entry, error) {
		if calls.Add(1) == 1 {
			close(started)
			if err := waitForRefreshSignal(ctx, release); err != nil {
				return nil, err
			}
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
	store.lockKey = manager1.lockKey(defaultPhysicalKey("empty-full:"))
	firstDone := make(chan error, 1)
	go func() { firstDone <- manager1.RefreshByKey(ctx, defaultPhysicalKey("empty-full:")) }()
	if err := waitForRefreshSignal(ctx, started); err != nil {
		t.Fatalf("first full Loader did not start: %v", err)
	}
	secondDone := make(chan error, 1)
	go func() { secondDone <- manager2.RefreshByKey(ctx, defaultPhysicalKey("empty-full:")) }()
	// 第二个 Manager 确实观察到首个 owner 后才能放行，否则可能直接获得已释放的锁。
	if err := waitForRefreshSignal(ctx, store.contended); err != nil {
		t.Fatalf("second full refresh did not contend for the lock: %v", err)
	}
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
	t.Cleanup(func() { _ = client.Close() })
	metrics := &recordingMetrics{}
	manager, err := newTestManager(&basicStore{Store: NewRedisStore(client)}, []Target{{
		Index: "unsupported-delete",
		Key:   "unsupported-delete:",
		Type:  TypeString,
	}}, WithMetrics(metrics))
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	err = manager.DeleteByPrefix(context.Background(), defaultPhysicalKey("unsupported-delete:"))
	if !errors.Is(err, ErrPrefixDeleteUnsupported) {
		t.Fatalf("DeleteByPrefix() error = %v, want ErrPrefixDeleteUnsupported", err)
	}
	if got := metrics.scanFallback.Load(); got != 0 {
		t.Fatalf("scan fallback count = %d without SCAN support", got)
	}
}

// flightWaitContext 在 DoChan 返回后的首次 Done 调用通知测试方，证明 waiter 已加入 flight。
type flightWaitContext struct {
	context.Context
	joined         chan struct{} // joined 在进入 singleflight 结果等待时关闭。
	lookupTriggers *atomic.Int64 // lookupTriggers 用于同实例的第二次读穿，排除初读 Redis 期间的 Done 调用。
	once           sync.Once     // once 允许后续重试和内部超时上下文重复读取 Done。
	retryJoined    chan struct{} // retryJoined 可选，仅用于首轮已加入的 waiter；第二次 Done 读取表明已注册重试 flight。
	doneCalls      atomic.Int64  // doneCalls 允许重试 leader 创建子上下文时并发读取 Done。
}

// Done 保留原上下文的取消信号，只额外发布一次已加入 flight 的同步通知。
func (c *flightWaitContext) Done() <-chan struct{} {
	if c.lookupTriggers != nil && c.lookupTriggers.Load() < 2 {
		return c.Context.Done()
	}
	c.once.Do(func() { close(c.joined) })
	if c.retryJoined != nil && c.doneCalls.Add(1) == 2 {
		close(c.retryJoined)
	}
	return c.Context.Done()
}

// TestManagerSingleflightWaiterRetriesAfterLeaderCancel 验证 leader ctx 取消不会污染仍存活 waiter。
func TestManagerSingleflightWaiterRetriesAfterLeaderCancel(t *testing.T) {
	t.Run("plain", func(t *testing.T) { testLeaderCancellation(t, nil) })
	t.Run("custom_cause", func(t *testing.T) {
		testLeaderCancellation(t, errors.New("leader disconnected"))
	})
	t.Run("upstream_lock_lost", func(t *testing.T) {
		// 上游操作丢锁只取消发起方，本轮刷新锁仍归当前 Manager。
		testLeaderCancellation(t, errors.Wrapf(ErrRefreshLockLost, "upstream"))
	})
	t.Run("slice_cause", func(t *testing.T) {
		testLeaderCancellation(t, cancellationDetails{"connection closed"})
	})
}

// cancellationDetails 模拟携带多条诊断信息、不能直接用等号比较的取消原因。
type cancellationDetails []string

// Error 返回本次取消的诊断信息。
func (d cancellationDetails) Error() string { return strings.Join(d, ", ") }

// boxedCancellation 的类型可比较，字段中的切片值却不可比较。
type boxedCancellation struct{ detail any }

// Error 故意使用固定文本，验证归因不依赖错误消息。
func (boxedCancellation) Error() string { return "caller stopped" }

// cancelAcquireStore 在等待者已加入后取消首个请求，模拟抢锁或持锁变更原样透传取消原因。
type cancelAcquireStore struct {
	neverOwnedStore
	cancel          context.CancelCauseFunc
	cause           error
	started, joined chan struct{}
	attempts        atomic.Int32
	onMutation      bool // onMutation 将取消点从首次抢锁推迟到持锁后清理旧标记。
}

// cancelFirst 在第二个调用加入后取消首轮，避免两个独立任务掩盖错误归因。
func (s *cancelAcquireStore) cancelFirst(ctx context.Context) error {
	close(s.started)
	if err := waitForRefreshSignal(ctx, s.joined); err != nil {
		return err
	}
	s.cancel(s.cause)
	return context.Cause(ctx)
}

// AcquireRefreshLock 在抢锁场景拒绝首轮，其余情况授予锁。
func (s *cancelAcquireStore) AcquireRefreshLock(ctx context.Context, _, _ string, _ time.Duration) (bool, string, error) {
	if s.attempts.Add(1) == 1 && !s.onMutation {
		return false, "", s.cancelFirst(ctx)
	}
	return true, "", nil
}

// ApplyMutation 只在首轮持锁时模拟由上游取消导致的变更中止。
func (s *cancelAcquireStore) ApplyMutation(ctx context.Context, _ StoreMutation) error {
	if s.onMutation && s.attempts.Load() == 1 {
		return s.cancelFirst(ctx)
	}
	return nil
}

// RefreshLock 允许重试提交。
func (*cancelAcquireStore) RefreshLock(context.Context, string, string, time.Duration) (bool, error) {
	return true, nil
}

// TestManagerSingleflightAcquireCause 验证仍存活的请求可在发起者退出后重新获得锁。
func TestManagerSingleflightAcquireCause(t *testing.T) {
	for _, tc := range []struct {
		name       string
		cause      error
		onMutation bool
	}{
		{"standard", context.Canceled, false},
		{"lock_sentinel", ErrRefreshLockLost, false},
		{"wrapped_lock_sentinel", errors.Wrapf(ErrRefreshLockLost, "upstream"), false},
		{"mutation_lock_sentinel", ErrRefreshLockLost, true},
		{"mutation_wrapped_lock_sentinel", errors.Wrapf(ErrRefreshLockLost, "upstream"), true},
		{"mutation_inherited_loss", errors.Wrapf(&lockFailure{ErrRefreshLockLost}, "outer refresh"), true},
		{"pointer", errors.New("closed"), false},
		{"slice", cancellationDetails{"closed"}, false},
		{"boxed", boxedCancellation{[]string{"closed"}}, false},
		{"joined", errors.Join(cancellationDetails{"closed"}, errors.New("caller stopped")), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, stop := context.WithTimeout(t.Context(), 4*time.Second)
			defer stop()
			first, cancel := context.WithCancelCause(ctx)
			defer cancel(nil)
			s := &cancelAcquireStore{cancel: cancel, cause: tc.cause, started: make(chan struct{}), joined: make(chan struct{}), onMutation: tc.onMutation}
			var calls atomic.Int32
			m, err := NewManager(s, []Target{{Key: "cause", Type: TypeString, Loader: func(_ context.Context, p LoadParams) ([]Entry, error) {
				calls.Add(1)
				return []Entry{{Key: p.Key, Value: "fresh"}}, nil
			}}})
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- m.RefreshByKey(first, "tc:cause") }()
			if err := waitForRefreshSignal(ctx, s.started); err != nil {
				t.Fatal(err)
			}
			waiter := &flightWaitContext{Context: ctx, joined: s.joined}
			waitErr := m.RefreshByKey(waiter, "tc:cause")
			select {
			case leader := <-done:
				if !errors.Is(leader, context.Canceled) || waitErr != nil || s.attempts.Load() != 2 || calls.Load() != 1 {
					t.Fatalf("leader=%v waiter=%v locks=%d loads=%d", leader, waitErr, s.attempts.Load(), calls.Load())
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		})
	}
}

// canceledOperation 模拟将自有错误映射到标准取消信号的存储适配器。
type canceledOperation struct{ error }

// Unwrap 保留底层错误。
func (e canceledOperation) Unwrap() error { return e.error }

// Is 声明该次操作由取消中止。
func (e canceledOperation) Is(target error) bool { return target == context.Canceled }

// TestCancellationKeepsStoreFailure 拒绝把独立失败或混合错误当成调用方退出。
func TestCancellationKeepsStoreFailure(t *testing.T) {
	ctx, cancel := context.WithCancelCause(t.Context())
	cause := boxedCancellation{[]string{"closed"}}
	cancel(cause)
	other := boxedCancellation{[]string{"storage failed"}}
	if !causedByContext(ctx, canceledOperation{errors.New("interrupted")}) {
		t.Fatal("lost cancellation reported by the wrapper")
	}
	for _, err := range []error{other, errors.Join(context.Canceled, other), errors.Join(cause, other)} {
		if causedByContext(ctx, err) {
			t.Fatalf("lost store failure: %v", err)
		}
	}
}

// cancelCommitStore 在成员 Loader 完成、提交锁已获得时模拟发起方退出。
type cancelCommitStore struct {
	*RedisStore
	commitKey string                  // commitKey 只匹配前缀提交锁，排除成员刷新锁。
	cancel    context.CancelCauseFunc // cancel 只结束首次请求。
	locks     atomic.Int32            // locks 区分代际采样与写回两次加锁。
}

// AcquireRefreshLock 让提交前的代际检查收到不可比较的取消原因。
func (s *cancelCommitStore) AcquireRefreshLock(ctx context.Context, key, owner string, ttl time.Duration) (bool, string, error) {
	locked, observed, err := s.RedisStore.AcquireRefreshLock(ctx, key, owner, ttl)
	if err == nil && locked && key == s.commitKey && s.locks.Add(1) == 2 {
		s.cancel(cancellationDetails{"closed before commit"})
	}
	return locked, observed, err
}

// TestManagerSingleflightCancelBeforeCommit 验证取消原因不会从代际检查泄露给存活的等待者。
func TestManagerSingleflightCancelBeforeCommit(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	leader, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	store := &cancelCommitStore{RedisStore: NewRedisStore(client), cancel: cancel}
	waiter := &flightWaitContext{Context: ctx, joined: make(chan struct{})}
	started := make(chan struct{})
	var calls atomic.Int32
	manager, err := newTestManager(store, []Target{{Key: "before-commit:", Type: TypeString,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			if calls.Add(1) == 1 {
				close(started)
				if err := waitForRefreshSignal(ctx, waiter.joined); err != nil {
					return nil, err
				}
				return []Entry{{Key: params.Key, Value: "stale"}}, nil
			}
			return []Entry{{Key: params.Key, Value: "fresh"}}, nil
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	store.commitKey = manager.lockKey(manager.prefixCommitLockName(manager.prefixTargets[0]))
	key := defaultPhysicalKey("before-commit:1")
	done := make(chan error, 1)
	go func() { done <- manager.RefreshByKey(leader, key) }()
	if err := waitForRefreshSignal(ctx, started); err != nil {
		t.Fatal(err)
	}
	waitErr := manager.RefreshByKey(waiter, key)
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("leader error = %v, want cancellation", err)
	}
	if got := client.Get(ctx, key).Val(); waitErr != nil || got != "fresh" || calls.Load() != 2 {
		t.Fatalf("waiter error=%v, value=%q, calls=%d, want nil, fresh, 2", waitErr, got, calls.Load())
	}
}

// cancelOwnerCheckStore 在提交前复核锁归属时取消发起方，可在实际取消错误上叠加独立故障。
type cancelOwnerCheckStore struct {
	*RedisStore
	cancel   context.CancelFunc // cancel 只绑定首次请求，重试使用等待者自己的上下文。
	canceled atomic.Bool        // canceled 记录首次锁校验是否观察到请求取消。
	failure  error              // failure 只在模拟 Store 同时报告独立故障时设置。
}

// RefreshLock 只取消发起方，重复调用 cancel 不影响等待者的锁校验。
func (s *cancelOwnerCheckStore) RefreshLock(ctx context.Context, key, owner string, ttl time.Duration) (bool, error) {
	s.cancel()
	if s.failure == ErrRefreshLockLost && ctx.Err() != nil {
		// 同时发生独立的 owner 变化，不能把 Store 明确的 false 当作取消错误。
		s.canceled.Store(true)
		return false, nil
	}
	ok, err := s.RedisStore.RefreshLock(ctx, key, owner, ttl)
	if errors.Is(err, context.Canceled) {
		s.canceled.Store(true)
		if s.failure != nil {
			return false, errors.Join(err, s.failure)
		}
	}
	return ok, err
}

// TestManagerSingleflightCancelDuringOwnerCheck 验证提交前的锁校验被取消时，存活的等待者能重试写回。
func TestManagerSingleflightCancelDuringOwnerCheck(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	t.Run("caller_only", func(t *testing.T) {
		testCancelDuringOwnerCheck(t, client, defaultKeyPrefix, nil)
	})
	t.Run("with_store_error", func(t *testing.T) {
		testCancelDuringOwnerCheck(t, client, "tc:failure:", errors.New("independent store error"))
	})
	t.Run("upstream_and_owner_mismatch", func(t *testing.T) {
		testCancelDuringOwnerCheck(t, client, "tc:mismatch:", ErrRefreshLockLost)
	})
}

// testCancelDuringOwnerCheck 使用调用方的命名空间和客户端，在模拟与真实 Redis 上复现同一取消时序。
func testCancelDuringOwnerCheck(t *testing.T, client redis.UniversalClient, prefix string, failure error) {
	t.Helper()
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	leader, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var cause error
	if failure == ErrRefreshLockLost {
		cause = ErrRefreshLockLost
	}
	store := &cancelOwnerCheckStore{RedisStore: NewRedisStore(client), cancel: func() { cancel(cause) }, failure: failure}
	waiter := &flightWaitContext{Context: ctx, joined: make(chan struct{})}
	started := make(chan struct{})
	var calls atomic.Int32
	target := Target{
		Key: "cancel-check", Type: TypeString, TTL: time.Minute,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			// 等待者加入首轮后才进入锁校验，排除两个请求各自独立回源的情况。
			if calls.Add(1) == 1 {
				close(started)
				if err := waitForRefreshSignal(ctx, waiter.joined); err != nil {
					return nil, err
				}
				return []Entry{{Key: params.Key, Value: "stale"}}, nil
			}
			// 首次校验取消后不能留下写入，避免重试的成功值掩盖短暂的错误提交。
			if err := client.Get(ctx, params.Key).Err(); !errors.Is(err, redis.Nil) {
				return nil, errors.Errorf("expected missing key before retry, got %v", err)
			}
			return []Entry{{Key: params.Key, Value: "fresh"}}, nil
		},
	}
	// 首次定时续期晚于测试预算，确保取消发生在提交前的主动校验。
	manager, err := NewManager(store, []Target{target}, WithKeyPrefix(prefix), WithLockTTL(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	key := prefix + target.Key
	done := make(chan error, 1)
	go func() { done <- manager.RefreshByKey(leader, key) }()
	if err := waitForRefreshSignal(ctx, started); err != nil {
		t.Fatal(err)
	}
	waitErr := manager.RefreshByKey(waiter, key)
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) || !store.canceled.Load() {
			t.Fatalf("leader error = %v, RedisStore canceled = %v, want both canceled", err, store.canceled.Load())
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if failure != nil {
		// 独立存储故障必须保留并停止重试，不能被发起方同时取消掩盖。
		if !errors.Is(waitErr, failure) || !errors.Is(waitErr, ErrRefreshLockLost) || calls.Load() != 1 {
			t.Fatalf("waiter error=%v, Loader calls=%d, want store failure and no retry", waitErr, calls.Load())
		}
		if err := client.Get(ctx, key).Err(); !errors.Is(err, redis.Nil) {
			t.Fatalf("key after failed owner check: %v, want redis.Nil", err)
		}
		return
	}
	if waitErr != nil || calls.Load() != 2 {
		t.Fatalf("waiter error = %v, loader calls = %d, want nil, 2", waitErr, calls.Load())
	}
	if got, err := client.Get(ctx, key).Result(); err != nil || got != "fresh" {
		t.Fatalf("cache after retry = %q, %v, want fresh", got, err)
	}
}

// testLeaderCancellation 等 waiter 合入首轮后再取消 leader，检查不同取消原因下的重试和写回。
func testLeaderCancellation(t *testing.T, cause error) {
	t.Helper()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	// 用例预算只限制失败等待；显式等待 Loader 启动后取消，避免慢 Redis 连接跳过待测的 leader 退出路径。
	testCtx, stopTest := context.WithTimeout(t.Context(), 5*time.Second)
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
	leaderCtx, cancel := context.WithCancelCause(testCtx)
	defer cancel(nil)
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
	// 非空 cause 与 context.Canceled 无关，waiter 仍须按首个请求的取消状态重试。
	cancel(cause)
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
	if got, err := client.Get(testCtx, defaultPhysicalKey("flight-cancel")).Result(); err != nil || got != "ok" {
		t.Fatalf("cache after retry = %q, %v, want ok", got, err)
	}
}

// firstRefreshMetrics 在首轮释放刷新锁后、向本地等待者分发结果前控制测试时序。
type firstRefreshMetrics struct {
	recordingMetrics
	first func() // 仅首轮执行，后续刷新可独立完成。
}

// RecordRefresh 用原子计数区分首轮，避免首轮暂停时连带阻塞其他回源。
func (m *firstRefreshMetrics) RecordRefresh(context.Context, string, string, time.Duration) {
	if m.refresh.Add(1) == 1 {
		m.first()
	}
}

// loaderErrorMetrics 在回源报错时取消发起方，模拟独立的调用方生命周期。
type loaderErrorMetrics struct {
	recordingMetrics
	cancel context.CancelFunc // cancel 只结束首个请求，等待者继续等待原始错误。
}

// RecordLoaderError 在数据源返回错误后、释放刷新锁前结束首个请求。
func (m *loaderErrorMetrics) RecordLoaderError(context.Context, string, error) { m.cancel() }

// TestManagerSingleflightPreservesLoaderDeadlineAfterLeaderCancel 验证清理期间取消不会把数据源超时变成重试。
func TestManagerSingleflightPreservesLoaderDeadlineAfterLeaderCancel(t *testing.T) {
	testIndependentLoaderFailure(t, context.DeadlineExceeded, false)
}

// TestManagerSingleflightPreservesLoaderCancellation 验证上报回源指标时取消不会掩盖数据源自身的取消。
func TestManagerSingleflightPreservesLoaderCancellation(t *testing.T) {
	testIndependentLoaderFailure(t, context.Canceled, true)
}

// testIndependentLoaderFailure 控制数据源先失败、请求随后取消，等待者应收到数据源的原始错误。
func testIndependentLoaderFailure(t *testing.T, failure error, cancelOnLoaderError bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	leaderCtx, cancelLeader := context.WithCancel(ctx)
	defer cancelLeader()
	var metrics Metrics = &firstRefreshMetrics{first: cancelLeader}
	if cancelOnLoaderError {
		metrics = &loaderErrorMetrics{cancel: cancelLeader}
	}
	waiter := &flightWaitContext{Context: ctx, joined: make(chan struct{})}
	started := make(chan struct{})
	var calls atomic.Int64
	manager, err := newTestManager(NewRedisStore(client), []Target{{
		Key: "loader-deadline", Type: TypeString,
		Loader: func(loaderCtx context.Context, params LoadParams) ([]Entry, error) {
			// 错误重试会留下可观察的写入，不能仅凭最终错误判定未重试。
			if calls.Add(1) != 1 {
				return []Entry{{Key: params.Key, Value: "unexpected-retry"}}, nil
			}
			close(started)
			// 等待者加入后，先返回独立的数据源错误，后续指标回调才会取消请求。
			if err := waitForRefreshSignal(loaderCtx, waiter.joined); err != nil {
				return nil, err
			}
			return nil, failure
		},
	}}, WithMetrics(metrics))
	if err != nil {
		t.Fatal(err)
	}
	key := defaultPhysicalKey("loader-deadline")
	leaderDone := make(chan error, 1)
	go func() { leaderDone <- manager.RefreshByKey(leaderCtx, key) }()
	if err := waitForRefreshSignal(ctx, started); err != nil {
		t.Fatalf("leader did not enter Loader: %v", err)
	}
	waiterErr := manager.RefreshByKey(waiter, key)
	// 发起方可能先收到自身取消或数据源错误，等待者只应看到数据源错误。
	leaderErr := <-leaderDone
	if !errors.Is(leaderErr, context.Canceled) && !errors.Is(leaderErr, failure) {
		t.Errorf("leader error = %v, want cancellation or %v", leaderErr, failure)
	}
	if leaderCtx.Err() != context.Canceled || ctx.Err() != nil || !errors.Is(waiterErr, failure) {
		t.Errorf("leader ctx = %v, waiter ctx = %v, waiter error = %v, want canceled/live/%v", leaderCtx.Err(), ctx.Err(), waiterErr, failure)
	}
	if got := calls.Load(); got != 1 || server.Exists(key) {
		t.Fatalf("Loader calls = %d, cached = %v, want one call and no write", got, server.Exists(key))
	}
}

// TestManagerSingleflightLeaderCancelRetriesStayCoalesced 验证多个 waiter 重试时仍只创建一个新 flight。
func TestManagerSingleflightLeaderCancelRetriesStayCoalesced(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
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
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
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
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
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

// TestManagerLoaderBulkheadBoundsConcurrency 验证同一 Manager 的回源上限和等待槽位取消。
func TestManagerLoaderBulkheadBoundsConcurrency(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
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
			if err := waitForRefreshSignal(ctx, release); err != nil {
				return nil, err
			}
			return []Entry{{Key: params.Key, Value: "ok"}}, nil
		},
	}}, WithLoaderConcurrency(1))
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	firstDone := make(chan error, 1)
	go func() { firstDone <- manager.RefreshByKey(ctx, defaultPhysicalKey("bulkhead:1")) }()
	if err := waitForRefreshSignal(ctx, started); err != nil {
		t.Fatalf("first Loader did not start: %v", err)
	}
	secondCtx, cancelSecond := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancelSecond()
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

// TestPrefixSnapshotMarkerOrder 验证普通条目和空集合各自保序，压紧快照不影响 Loader 持有的切片。
func TestPrefixSnapshotMarkerOrder(t *testing.T) {
	manager := &Manager{}
	target := Target{Index: "mixed", Key: "tc:mixed:", Type: TypeList}
	source := []Entry{
		{Key: "tc:mixed:1", Value: []string{}, TTL: time.Minute, Jitter: time.Second},
		{Key: "tc:mixed:2", Value: []string{"second"}},
		{Key: "tc:mixed:3", Value: []string{}},
		{Key: "tc:mixed:4", Value: []string{"fourth"}},
	}
	entries, err := manager.normalizeRefreshEntries(target, target.Key, nil, source)
	if err != nil {
		t.Fatal(err)
	}
	got := manager.refreshWriteEntries(entries)
	want := []string{"tc:mixed:2", "tc:mixed:4", manager.emptyCollectionKey("tc:mixed:1"), manager.emptyCollectionKey("tc:mixed:3")}
	if len(got) != len(want) {
		t.Fatalf("snapshot length = %d, want %d", len(got), len(want))
	}
	for i, key := range want {
		if got[i].Key != key {
			t.Errorf("snapshot[%d] key = %q, want %q", i, got[i].Key, key)
		}
	}
	if got[2].Type != TypeString || got[2].TTL != time.Minute || got[2].Jitter != time.Second {
		t.Errorf("marker lost expiry policy: %+v", got[2])
	}
	if source[0].Key != "tc:mixed:1" || source[0].Type != "" || source[2].Key != "tc:mixed:3" {
		t.Errorf("mutated Loader entries: %+v", source)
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

// rotatingOwnerStore 让首次抢锁稳定遇到正在处理该 key 的远端实例。
type rotatingOwnerStore struct{ batchObservedStore }

// AcquireRefreshLock 返回首个持锁者，后续换锁由 Read 按虚拟时钟呈现。
func (*rotatingOwnerStore) AcquireRefreshLock(context.Context, string, string, time.Duration) (bool, string, error) {
	return false, "0", nil
}

// TestManagerRefreshRetryAfterRelease 验证连续两次放锁却没有匹配标记时，最多省去一次默认退避。
func TestManagerRefreshRetryAfterRelease(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []Option
		want time.Duration
	}{
		{"default", nil, 50 * time.Millisecond},
		{"configured", []Option{WithWait(80*time.Millisecond, 3)}, 160 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store := &rotatingOwnerStore{}
				target := Target{Key: "retry", Loader: func(context.Context, LoadParams) ([]Entry, error) {
					return nil, errors.New("unexpected local load")
				}}
				m, err := NewManager(store, []Target{target}, tc.opts...)
				if err != nil {
					t.Fatal(err)
				}
				const key = "tc:retry"
				lock := m.lockKey(key)
				marker := m.refreshResultKey(key, nil, refreshOptions{requested: true})
				reads := 0
				store.read = func(_ context.Context, k string) (any, error) {
					switch k {
					case lock:
						reads++
						return nil, ErrCacheMiss
					case marker:
						if reads == 3 {
							return "0", nil
						}
						return "stale", nil
					}
					return nil, errors.New("unexpected read")
				}
				start := time.Now()
				if err := m.RefreshByKey(t.Context(), key); err != nil {
					t.Fatal(err)
				}
				if elapsed := time.Since(start); reads != 3 || elapsed != tc.want {
					t.Fatalf("polls=%d elapsed=%v, want 3 polls in %v", reads, elapsed, tc.want)
				}
			})
		})
	}
}

// TestManagerRefreshCompletedOwner 验证已发布结果的持锁者可直接被同范围请求识别。
func TestManagerRefreshCompletedOwner(t *testing.T) {
	ctx := t.Context()
	client := collectionTestClient(t, "memory")
	hook := &prefixIndexIOHook{}
	client.AddHook(hook)
	target := Target{Key: "busy", Loader: func(context.Context, LoadParams) ([]Entry, error) {
		return nil, errors.New("unexpected local load")
	}}
	m, err := NewManager(NewRedisStore(client), []Target{target}, WithWait(80*time.Millisecond, 1))
	if err != nil {
		t.Fatal(err)
	}
	const key = "tc:busy"
	lock := m.lockKey(key)
	result := m.refreshResultKey(key, nil, refreshOptions{requested: true})
	scheduled := m.refreshResultKey(key, nil, refreshOptions{})
	if err := acquireRefreshLockScript.Load(ctx, client).Err(); err != nil {
		t.Fatal(err)
	}
	// 其它来源已完成、本次来源仍是旧 owner，都不得提前返回成功。
	if err := client.MSet(ctx, lock, "current", scheduled, "current", result, "old").Err(); err != nil {
		t.Fatal(err)
	}
	if err := m.RefreshByKey(ctx, key); !errors.Is(err, ErrWaitRebuildTimeout) {
		t.Fatalf("stale completion: %v", err)
	}
	// 探测到类型错误应回到常规等待路径，不能视作成功或等待超时。
	if err := client.Del(ctx, result).Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.LPush(ctx, result, "current").Err(); err != nil {
		t.Fatal(err)
	}
	if err := m.RefreshByKey(ctx, key); err == nil || !strings.Contains(err.Error(), "WRONGTYPE") {
		t.Fatalf("invalid completion: %v", err)
	}
	if err := client.Set(ctx, result, "current", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	hook.record.Store(true)
	err = m.RefreshByKey(ctx, key)
	hook.record.Store(false)
	if err != nil || hook.calls.Load() != 1 {
		t.Fatalf("published owner: calls=%d err=%v", hook.calls.Load(), err)
	}
	for _, k := range []string{lock, result, scheduled} {
		if v, err := client.Get(ctx, k).Result(); err != nil || v != "current" {
			t.Fatalf("contender changed %s: %q %v", k, v, err)
		}
	}
}

// TestManagerActiveRefreshRoundTrips 验证固定键主动刷新只在取得锁时撤销本范围的完成标记。
func TestManagerActiveRefreshRoundTrips(t *testing.T) {
	client := collectionTestClient(t, "memory")
	hook := &prefixIndexIOHook{}
	client.AddHook(hook)
	ctx := t.Context()
	const key = "tc:active"
	var resultKey string
	target := Target{Key: "active", Type: TypeString, TTL: time.Minute, Loader: func(ctx context.Context, p LoadParams) ([]Entry, error) {
		if hook.record.Swap(false) {
			if n := hook.calls.Load(); n != 1 {
				return nil, errors.Errorf("before loader: %d Redis calls, want 1", n)
			}
			if n, err := client.Exists(ctx, resultKey).Result(); err != nil || n != 0 {
				return nil, errors.Errorf("old completion still visible: %d, %v", n, err)
			}
		}
		return []Entry{{Key: p.Key, Value: "value"}}, nil
	}}
	m, err := NewManager(NewRedisStore(client), []Target{target})
	if err != nil {
		t.Fatal(err)
	}
	resultKey = m.refreshResultKey(key, nil, refreshOptions{requested: true})
	// 先装载脚本并留下旧代际，另一个范围的完成标记不得被清理。
	if err := m.RefreshByKey(ctx, key); err != nil {
		t.Fatal(err)
	}
	scheduled := m.refreshResultKey(key, nil, refreshOptions{})
	if err := client.Set(ctx, scheduled, "scheduled", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	hook.record.Store(true)
	if err := m.RefreshByKey(ctx, key); err != nil {
		t.Fatal(err)
	}
	if v, err := client.Get(ctx, scheduled).Result(); err != nil || v != "scheduled" {
		t.Fatalf("scheduled marker = %q, %v", v, err)
	}
}

// TestManagerRefreshLeasePrecision 用固定耗时覆盖 PX 截断和 Redis 毫秒计时边界。
func TestManagerRefreshLeasePrecision(t *testing.T) {
	m := &Manager{store: &RedisStore{}, lockTTL: 30*time.Millisecond + 900*time.Microsecond}
	for _, tc := range []struct {
		elapsed time.Duration
		skip    bool
	}{
		{29*time.Millisecond - time.Nanosecond, true},
		{29 * time.Millisecond, false},
		{30 * time.Millisecond, false},
		{30*time.Millisecond + 500*time.Microsecond, false},
	} {
		if got := m.canSkipResultClear("marker", tc.elapsed); got != tc.skip {
			t.Errorf("elapsed=%s skip=%v, want %v", tc.elapsed, got, tc.skip)
		}
	}
}

// expiredGrantHook 模拟抢锁成功后，回包到达调用者前租约已过期的窗口。
type expiredGrantHook struct {
	prefixIndexIOHook
	expire func()
}

// ProcessHook 只延迟成功的抢锁响应，后续 owner 检查正常执行。
func (h *expiredGrantHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		err := next(ctx, cmd)
		if err == nil && cmd.Name() == "evalsha" && cmd.Args()[1] == acquireRefreshLockScript.Hash() {
			h.expire()
		}
		return err
	}
}

// TestManagerExpiredGrantSkipsLoader 验证迟到的抢锁回包不能触发已失去所有权的回源。
func TestManagerExpiredGrantSkipsLoader(t *testing.T) {
	srv := runStandaloneRedis(t)
	c := redis.NewClient(&redis.Options{Addr: srv.Addr()})
	defer c.Close()
	if err := acquireRefreshLockScript.Load(t.Context(), c).Err(); err != nil {
		t.Fatal(err)
	}
	c.AddHook(&expiredGrantHook{expire: func() {
		srv.FastForward(2 * minLockTTL)
		time.Sleep(minLockTTL)
	}})
	var loads atomic.Int32
	target := Target{Key: "late", Type: TypeString, Loader: func(context.Context, LoadParams) ([]Entry, error) {
		loads.Add(1)
		return nil, nil
	}}
	m, err := NewManager(NewRedisStore(c), []Target{target}, WithLockTTL(minLockTTL))
	if err != nil {
		t.Fatal(err)
	}
	err = m.RefreshByKey(t.Context(), "tc:late")
	if !errors.Is(err, ErrRefreshLockLost) || loads.Load() != 0 {
		t.Fatalf("loads=%d err=%v, want lock loss before loading", loads.Load(), err)
	}
}

// TestManagerRefreshWaitOwnerRotation 验证热点连续换锁时仍可观察到同一 owner 的完成窗口。
func TestManagerRefreshWaitOwnerRotation(t *testing.T) {
	for _, nextHold := range []int64{12, 30} {
		t.Run(strconv.FormatInt(nextHold, 10)+"ms", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const key = "tc:rotating"
				store := &rotatingOwnerStore{}
				var loads atomic.Int32
				target := Target{Key: "rotating", Loader: func(context.Context, LoadParams) ([]Entry, error) {
					loads.Add(1)
					return nil, nil
				}}
				m, err := NewManager(store, []Target{target})
				if err != nil {
					t.Fatal(err)
				}
				lock := m.lockKey(key)
				result := m.refreshResultKey(key, nil, refreshOptions{requested: true})
				start := time.Now()
				store.read = func(_ context.Context, k string) (any, error) {
					// 每 50ms 新实例开始一次刷新。首次耗时 30ms，后续分别模拟快慢两种持锁时间。
					// 只在 50ms 的整数倍轮询会一直看到新锁，错过每一次完成。
					ms := time.Since(start).Milliseconds()
					owner := strconv.FormatInt(ms/50, 10)
					held := ms < 30 || ms%50 < nextHold
					if (k == lock && held) || (k == result && !held) {
						return owner, nil
					}
					return nil, ErrCacheMiss
				}
				ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
				defer cancel()
				if err := m.RefreshByKey(ctx, key); err != nil {
					t.Fatal(err)
				}
				if elapsed := time.Since(start); elapsed < time.Duration(50+nextHold)*time.Millisecond || elapsed >= 100*time.Millisecond || loads.Load() != 0 {
					t.Fatalf("elapsed=%s loads=%d, want second owner completion without reloading", elapsed, loads.Load())
				}
			})
		})
	}
}

// TestManagerRefreshJoinWindow 用虚拟时钟让同一组的等待者在远端放锁前一毫秒加入。
func TestManagerRefreshJoinWindow(t *testing.T) {
	for _, tc := range []struct {
		name        string
		opts        []Option
		lockReads   int
		resultReads int
	}{
		{"default", nil, 3, 2},
		// 显式等待不补查，晚到请求只能再竞争一轮。
		{"configured", []Option{WithWait(5*time.Millisecond, 3)}, 3, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store := &batchObservedStore{}
				const key = "tc:join"
				target := Target{Key: "join", Type: TypeString, Loader: func(context.Context, LoadParams) ([]Entry, error) {
					return nil, errors.New("unexpected local load")
				}}
				m, err := NewManager(store, []Target{target}, tc.opts...)
				if err != nil {
					t.Fatal(err)
				}
				lock := m.lockKey(key)
				marker := m.refreshResultKey(key, nil, refreshOptions{requested: true})
				var locks, results atomic.Int32
				start := time.Now()
				store.read = func(_ context.Context, k string) (any, error) {
					held := time.Since(start) < 2*time.Millisecond
					switch k {
					case lock:
						locks.Add(1)
						if held {
							return "other-owner", nil
						}
					case marker:
						results.Add(1)
						if !held {
							return "other-owner", nil
						}
					default:
						return nil, errors.Errorf("unexpected read %s", k)
					}
					return nil, ErrCacheMiss
				}
				// 一批同时到达的请求最多触发一次额外锁读取，完成标记仍只在常规轮询读取。
				callers := 33
				if len(tc.opts) > 0 {
					callers = 2
				}
				done := make(chan error, callers)
				refresh := func() { done <- m.RefreshByKey(t.Context(), key) }
				go refresh()
				time.Sleep(time.Millisecond)
				for i := 1; i < callers; i++ {
					go refresh()
				}
				for range callers {
					if err := <-done; err != nil {
						t.Fatal(err)
					}
				}
				if locks.Load() != int32(tc.lockReads) || results.Load() != int32(tc.resultReads) || time.Since(start) != 5*time.Millisecond {
					t.Fatalf("lock reads=%d marker reads=%d elapsed=%v", locks.Load(), results.Load(), time.Since(start))
				}
				m.remoteWaiters.Range(func(key, value any) bool { t.Errorf("leaked notification for %v", key); return false })
			})
		})
	}
}

// TestManagerRefreshWaitBudget 验证没有完成标记时，连续换锁、同一慢请求和显式等待都按原预算结束。
func TestManagerRefreshWaitBudget(t *testing.T) {
	for _, tc := range []struct {
		name   string
		rotate bool
		opts   []Option
		polls  int
		wait   time.Duration
	}{
		{"stable", false, nil, 125, 30100 * time.Millisecond},
		{"rotating", true, nil, 367, 30100 * time.Millisecond},
		{"configured", true, []Option{WithWait(50*time.Millisecond, 2)}, 2, 50 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store := &batchObservedStore{}
				m, err := NewManager(store, nil, tc.opts...)
				if err != nil {
					t.Fatal(err)
				}
				params := LoadParams{Target: Target{Index: "budget"}, Key: "tc:budget"}
				lock := m.lockKey(params.Key)
				polls := 0
				store.read = func(_ context.Context, k string) (any, error) {
					if k != lock {
						return nil, ErrCacheMiss
					}
					polls++
					if tc.rotate {
						return strconv.Itoa(polls), nil
					}
					return "stable", nil
				}
				// 独立期限兜住错误实现的无限重试，正常应先耗尽轮询预算。
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				start := time.Now()
				_, err = m.waitRebuilt(ctx, &params, m.rebuildResultKey(params.Key), &refreshOptions{}, "stable", start)
				if elapsed := time.Since(start); !errors.Is(err, ErrWaitRebuildTimeout) || polls != tc.polls || elapsed != tc.wait {
					t.Fatalf("polls=%d elapsed=%s err=%v, want %d polls in %s and wait timeout", polls, elapsed, err, tc.polls, tc.wait)
				}
			})
		})
	}
}

// TestManagerRefreshWaitSchedule 验证每段退避只增加两次短复查，且不改变原总等待窗口。
func TestManagerRefreshWaitSchedule(t *testing.T) {
	m := &Manager{}
	for attempt, second := range []time.Duration{20 * time.Millisecond, 100 * time.Millisecond / 3, 200 * time.Millisecond / 3, 250 * time.Millisecond / 3} {
		delay := m.waitDelay(Target{}, attempt)
		steps := appendRefreshWaitSteps(nil, delay, true)
		if len(steps) != 3 || steps[0] != 5*time.Millisecond || steps[0]+steps[1] != second || steps[2] != delay-second {
			t.Fatalf("attempt %d: unexpected steps %v", attempt, steps)
		}
		if plain := appendRefreshWaitSteps(nil, delay, false); len(plain) != 1 || plain[0] != delay {
			t.Fatalf("unexpected unsplit delay %v", plain)
		}
	}
}

// TestManagerRefreshWaitPipeline 验证每轮只分发一次业务 Pipeline，且锁 miss 不掩盖结果读取失败。
func TestManagerRefreshWaitPipeline(t *testing.T) {
	testRedisPipelineStates(t, func(t *testing.T, server *miniredis.Miniredis, client *redis.Client, hook *roundTripCountingHook, warm bool) {
		m, err := NewManager(NewRedisStore(client), nil, WithWait(time.Millisecond, 1))
		if err != nil {
			t.Fatal(err)
		}
		ctx := t.Context()
		params := LoadParams{Target: Target{Index: "wait"}, Key: "tc:wait"}
		// 直接放入完成标记，令首次 Pipeline 同时观察到锁缺失和匹配的 owner。
		resultKey := m.rebuildResultKey(params.Key)
		if err := server.Set(resultKey, "other"); err != nil {
			t.Fatal(err)
		}
		server.SetTTL(resultKey, time.Minute)
		at, err := m.waitRebuilt(ctx, &params, resultKey, &refreshOptions{}, "other", time.Now())
		if err != nil || at.IsZero() {
			t.Fatalf("ready=%t error=%v", !at.IsZero(), err)
		}
		hook.assertPipelineBatches(t, warm, 2)

		// 用错误类型替换完成标记，同时保持锁缺失，验证错误仍被传给等待者。
		if err := client.Del(ctx, resultKey).Err(); err != nil {
			t.Fatal(err)
		}
		if err := client.HSet(ctx, resultKey, "field", "wrong type").Err(); err != nil {
			t.Fatal(err)
		}
		if _, err := m.waitRebuilt(ctx, &params, resultKey, &refreshOptions{}, "other", time.Now()); err == nil || !strings.Contains(err.Error(), "WRONGTYPE") {
			t.Fatalf("result type error masked by lock miss: %v", err)
		}
	})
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
	params := LoadParams{Target: Target{Index: "stale"}, Key: key}
	outcome, err := manager.waitRebuilt(ctx, &params, resultKey, &refreshOptions{}, observedOwner, time.Now())
	if err != nil {
		t.Fatalf("waitRebuilt() error = %v", err)
	}
	if !outcome.IsZero() {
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
		ready     bool // ready 要求等待结果携带匹配 owner 的观察时间。
		wantErr   error
	}{
		{name: "held current owner", observed: "old", owners: []any{"current"}, result: "current", ready: true},
		{name: "held stale result", observed: "old", owners: []any{"current"}, result: "old", wantErr: ErrWaitRebuildTimeout},
		{name: "held empty owner", observed: "old", owners: []any{""}, result: "", ready: true},
		{name: "released observed owner", observed: "current", owners: []any{nil}, result: "current", ready: true},
		{name: "released unknown owner", owners: []any{nil}, result: "", ready: false},
		{name: "released stale result", observed: "current", owners: []any{nil}, result: "old", ready: false},
		{name: "released missing result", observed: "current", owners: []any{nil}, ready: false},
		{name: "owner changes before release", observed: "old", owners: []any{"current", nil}, result: "old", ready: false},
		{name: "lock error first", owners: []any{nil}, lockErr: lockFailure, resultErr: resultFailure, wantErr: lockFailure},
		{name: "released result error", owners: []any{nil}, resultErr: resultFailure, wantErr: resultFailure},
		{name: "held result error", owners: []any{"current"}, resultErr: resultFailure, wantErr: resultFailure},
		{name: "isolated held", owners: []any{"current"}, isolated: true, wantErr: ErrWaitRebuildTimeout},
		{name: "isolated released", owners: []any{nil}, isolated: true, ready: false},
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
			initial := time.Now().Add(-time.Second)
			params := LoadParams{Target: Target{Index: "owner-transition"}, Key: key}
			observedAt, err := manager.waitRebuilt(t.Context(), &params, resultKey, &refreshOptions{}, test.observed, initial)
			if ready := !observedAt.IsZero(); ready != test.ready || !errors.Is(err, test.wantErr) {
				t.Fatalf("waitRebuilt() ready=%v, error=%v; want %v, %v", ready, err, test.ready, test.wantErr)
			}
			if test.ready && (observedAt.After(initial) != (test.owners[0] != nil)) {
				t.Fatalf("unexpected observation time %v for owners %v", observedAt, test.owners)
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
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	redisStore := NewRedisStore(client)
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
				if err := waitForRefreshSignal(ctx, loaderRelease); err != nil {
					return nil, err
				}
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
	if err := waitForRefreshSignal(ctx, loaderStarted); err != nil {
		t.Fatalf("leader Loader did not start: %v", err)
	}
	waiterDone := make(chan error, 1)
	go func() { waiterDone <- waiter.RefreshByKey(ctx, defaultPhysicalKey("fast-owner")) }()
	if err := waitForRefreshSignal(ctx, observed); err != nil {
		t.Fatalf("waiter did not observe the leader: %v", err)
	}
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
	*lockContentionStore
	replaceStarted chan struct{}
	replaceRelease chan struct{}
}

// blockingMutationStore 在单 key 业务写入时阻塞，验证全量刷新起始代际的锁序。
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
	if err := waitForRefreshSignal(ctx, s.replaceRelease); err != nil {
		return 0, err
	}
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
	blocked  atomic.Bool // blocked 只让首次竞争失败进入屏障，重试时跳过已关闭的观察通道。
}

// AcquireRefreshLock 原子观察当前owner，并在首次竞争失败后提供测试屏障。
func (s *fastOwnerBarrierStore) AcquireRefreshLock(ctx context.Context, key string, value string, ttl time.Duration) (bool, string, error) {
	locked, owner, err := s.RedisStore.AcquireRefreshLock(ctx, key, value, ttl)
	// 只关注读取顺序的场景不设置观察通道，锁竞争保持原行为。
	if err == nil && !locked && s.observed != nil && s.blocked.CompareAndSwap(false, true) {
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
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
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
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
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
