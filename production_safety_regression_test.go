package tablecache

import (
	"context"
	stdErrors "errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
)

// delayedAcquireStore 把第一次锁申请暂停到测试显式放行，用于复现 miss 后的快速 owner 窗口。
type delayedAcquireStore struct {
	*RedisStore
	started chan struct{}
	release chan struct{}
	gateCtx context.Context // gateCtx 可将测试屏障的期限与刷新取消分开，默认跟随刷新。
	once    sync.Once
}

// AcquireRefreshLock 暂停第一次锁申请，其余调用复用真实 Redis 锁。
func (s *delayedAcquireStore) AcquireRefreshLock(ctx context.Context, key string, value string, ttl time.Duration) (bool, string, error) {
	s.once.Do(func() {
		close(s.started)
		waitCtx := ctx
		if s.gateCtx != nil {
			waitCtx = s.gateCtx
		}
		_ = waitForRefreshSignal(waitCtx, s.release)
	})
	return s.RedisStore.AcquireRefreshLock(ctx, key, value, ttl)
}

// neverOwnedStore 模拟始终无法获锁且方法忽略 ctx 的自定义 Store。
type neverOwnedStore struct{}

// AcquireRefreshLock 始终返回竞争失败。
func (*neverOwnedStore) AcquireRefreshLock(context.Context, string, string, time.Duration) (bool, string, error) {
	return false, "other-owner", nil
}

// ApplyMutation 不产生副作用，预算用例只观察始终未获锁的路径。
func (*neverOwnedStore) ApplyMutation(context.Context, StoreMutation) error { return nil }

// Exists 将元信息视为缺失，使等待者继续尝试获锁。
func (*neverOwnedStore) Exists(context.Context, string) (bool, error) { return false, nil }

// ExistsMulti 不提供完成证据，使批量轮询继续等待。
func (*neverOwnedStore) ExistsMulti(context.Context, ...string) (map[string]bool, error) {
	return map[string]bool{}, nil
}

// Read 始终返回 miss，模拟竞争 owner 已释放但未发布结果。
func (*neverOwnedStore) Read(context.Context, string, CacheType) (any, error) {
	return nil, ErrCacheMiss
}

// RefreshLock 不授予租约，保持测试始终未获锁的前提。
func (*neverOwnedStore) RefreshLock(context.Context, string, string, time.Duration) (bool, error) {
	return false, nil
}

// ReleaseLock 不产生副作用，替身没有可释放的锁。
func (*neverOwnedStore) ReleaseLock(context.Context, string, string) (bool, error) {
	return false, nil
}

// deniedTopologyStore 声明强前缀能力不可用，并记录是否错误进入 Loader 后写删。
type deniedTopologyStore struct {
	Store
	replaceCalls atomic.Int64
	deleteCalls  atomic.Int64
}

// readOverrideStore 模拟嵌入 RedisStore 但重写公开 Read 语义的外部装饰 Store。
type readOverrideStore struct {
	*RedisStore
	key       string
	readCalls atomic.Int64
}

// Read 为指定业务 key 返回装饰层值，其它内部元信息仍委托 RedisStore。
func (s *readOverrideStore) Read(ctx context.Context, key string, typ CacheType) (any, error) {
	if key == s.key {
		s.readCalls.Add(1)
		return "wrapped", nil
	}
	return s.RedisStore.Read(ctx, key, typ)
}

// roundTripCountingHook 分别记录业务分发和连接初始化，保留每批业务 Pipeline 的大小。
type roundTripCountingHook struct {
	mu    sync.Mutex
	trips redisRoundTrips
}

// redisRoundTrips 记录一次测试操作经过 Hook 的请求批次。
type redisRoundTrips struct {
	commands     int   // 通过普通命令入口分发的业务请求
	pipelines    []int // 按分发顺序记录业务 Pipeline 的命令数
	setupBatches int   // 由握手、维护通知协商或客户端身份声明组成的批次
}

// DialHook 不改变 Redis 建连行为。
func (*roundTripCountingHook) DialHook(next redis.DialHook) redis.DialHook { return next }

// ProcessHook 统计一次普通命令批次。
func (h *roundTripCountingHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		h.record([]redis.Cmder{cmd}, false)
		return next(ctx, cmd)
	}
}

// ProcessPipelineHook 记录完整批次，区分业务拆批与新连接的身份声明。
func (h *roundTripCountingHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		h.record(cmds, true)
		return next(ctx, cmds)
	}
}

// record 只排除全部由连接初始化命令组成的批次，混有业务命令时仍计入业务。
func (h *roundTripCountingHook) record(cmds []redis.Cmder, pipeline bool) {
	setup := len(cmds) > 0
	for _, cmd := range cmds {
		switch cmd.Name() {
		case "hello":
			continue
		case "client":
			args := cmd.Args()
			if len(args) > 1 {
				// 只匹配已知的连接子命令，保留其它 CLIENT 请求的业务计数。
				switch args[1] {
				case "setinfo", "maint_notifications":
					continue
				}
			}
		}
		setup = false
		break
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	switch {
	case setup:
		h.trips.setupBatches++
	case pipeline:
		h.trips.pipelines = append(h.trips.pipelines, len(cmds))
	default:
		h.trips.commands++
	}
}

// snapshot 返回当前计数和独立的批次切片，便于在后续故障断言前核对首次操作。
func (h *roundTripCountingHook) snapshot() redisRoundTrips {
	h.mu.Lock()
	defer h.mu.Unlock()
	trips := h.trips
	trips.pipelines = slices.Clone(trips.pipelines)
	return trips
}

// warmRedisPipeline 通过实际 Pipeline 预热连接，兼容客户端使用独立连接池的情况。
func warmRedisPipeline(t *testing.T, client redis.UniversalClient) {
	t.Helper()
	_, err := client.Pipelined(t.Context(), func(pipe redis.Pipeliner) error {
		pipe.Ping(t.Context())
		return nil
	})
	if err != nil {
		t.Fatalf("warm Redis pipeline: %v", err)
	}
}

// testRedisPipelineStates 为冷热场景分别创建客户端，预热命令不计入被测操作。
func testRedisPipelineStates(t *testing.T, run func(*testing.T, *miniredis.Miniredis, *redis.Client, *roundTripCountingHook, bool)) {
	t.Helper()
	for _, state := range []string{"cold", "warm"} {
		t.Run(state, func(t *testing.T) {
			server := runStandaloneRedis(t)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = client.Close() })
			warm := state == "warm"
			if warm {
				warmRedisPipeline(t, client)
			}
			hook := &roundTripCountingHook{}
			client.AddHook(hook)
			run(t, server, client, hook, warm)
		})
	}
}

// assertPipelineBatches 核对完整业务批次，并确认冷连接确有握手、热连接复用了连接。
func (h *roundTripCountingHook) assertPipelineBatches(t *testing.T, warm bool, want ...int) {
	t.Helper()
	got := h.snapshot()
	if got.commands != 0 || !slices.Equal(got.pipelines, want) {
		t.Fatalf("Redis business commands=%d pipeline sizes=%v, want 0 commands and %v", got.commands, got.pipelines, want)
	}
	if (got.setupBatches == 0) != warm {
		t.Fatalf("Redis connection setup batches=%d, want zero only for a warm connection (warm=%t)", got.setupBatches, warm)
	}
}

// AllowsPrefixMutation 明确拒绝强前缀能力。
func (*deniedTopologyStore) AllowsPrefixMutation(string) bool { return false }

// ReplacePrefix 记录不应到达的前缀替换。
func (s *deniedTopologyStore) ReplacePrefix(context.Context, PrefixReplaceMutation) (int64, error) {
	s.replaceCalls.Add(1)
	return 0, nil
}

// DeletePatternGuarded 记录不应到达的前缀扫描删除。
func (s *deniedTopologyStore) DeletePatternGuarded(context.Context, string, int64, []LockGuard) (int64, error) {
	s.deleteCalls.Add(1)
	return 0, nil
}

// TestGetOrRefreshHitUsesOneRedisRoundTrip 验证 String 命中只分发一次业务 Pipeline。
func TestGetOrRefreshHitUsesOneRedisRoundTrip(t *testing.T) {
	testRedisPipelineStates(t, func(t *testing.T, server *miniredis.Miniredis, client *redis.Client, hook *roundTripCountingHook, warm bool) {
		manager, err := newTestManager(NewRedisStore(client), []Target{{Index: "snapshot-hit", Key: "snapshot-hit", Type: TypeString}})
		if err != nil {
			t.Fatalf("newTestManager() error = %v", err)
		}
		// 直接准备服务端数据，避免 SET 让共用连接池的客户端失去冷连接条件。
		key := defaultPhysicalKey("snapshot-hit")
		if err := server.Set(key, "value"); err != nil {
			t.Fatal(err)
		}
		server.SetTTL(key, time.Minute)
		var value string
		result, err := manager.GetOrRefresh(t.Context(), key, &value)
		if err != nil {
			t.Fatalf("GetOrRefresh() error = %v", err)
		}
		if result.State != LookupStateHit || value != "value" {
			t.Fatalf("result=%+v value=%q, want hit/value", result, value)
		}
		hook.assertPipelineBatches(t, warm, 2)
	})
}

// TestRefreshSnapshotRejectsOversizedFieldsBeforeRedis 验证快照优化不会绕过 Hash fields 单页硬上限。
func TestRefreshSnapshotRejectsOversizedFieldsBeforeRedis(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	hook := &roundTripCountingHook{}
	client.AddHook(hook)
	manager, err := newTestManager(NewRedisStore(client), []Target{{Index: "snapshot-fields", Key: "snapshot-fields", Type: TypeHash}})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	fields := make([]string, defaultMaxCollectionCount+1)
	for index := range fields {
		fields[index] = fmt.Sprintf("field-%d", index)
	}
	var value map[string]string
	_, err = manager.GetOrRefreshWithOptions(context.Background(), defaultPhysicalKey("snapshot-fields"), &value, LoadThroughOptions{Fields: fields})
	if !stdErrors.Is(err, ErrCollectionTooLarge) {
		t.Fatalf("GetOrRefreshWithOptions(oversized fields) error = %v, want ErrCollectionTooLarge", err)
	}
	if trips := hook.snapshot(); trips.commands != 0 || len(trips.pipelines) != 0 || trips.setupBatches != 0 {
		t.Fatalf("Redis round trips = %+v, want no communication after local rejection", trips)
	}
}

// TestStringRefreshSnapshotFailsClosedOnWrongType 验证 String 类型污染不会被快照路径静默当成 miss 覆盖。
func TestStringRefreshSnapshotFailsClosedOnWrongType(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	var loaderCalls atomic.Int64
	manager, err := newTestManager(NewRedisStore(client), []Target{{
		Index: "snapshot-wrong-type", Key: "snapshot-wrong-type", Type: TypeString,
		Loader: func(context.Context, LoadParams) ([]Entry, error) {
			loaderCalls.Add(1)
			return nil, nil
		},
	}})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	key := defaultPhysicalKey("snapshot-wrong-type")
	if err := client.HSet(context.Background(), key, "field", "value").Err(); err != nil {
		t.Fatalf("HSet() error = %v", err)
	}
	var value string
	if _, err := manager.GetOrRefresh(context.Background(), key, &value); err == nil {
		t.Fatal("GetOrRefresh(wrong type) error = nil")
	}
	if calls := loaderCalls.Load(); calls != 0 {
		t.Fatalf("loader calls = %d, want 0", calls)
	}
}

// TestRedisStoreExistsMultiUsesBoundedPipelines 验证公开批量存在性读取不会构造无界 Pipeline。
func TestRedisStoreExistsMultiUsesBoundedPipelines(t *testing.T) {
	testRedisPipelineStates(t, func(t *testing.T, _ *miniredis.Miniredis, client *redis.Client, hook *roundTripCountingHook, warm bool) {
		store := NewRedisStore(client)
		// 用固定的边界输入验证每批大小，避免实现常量回归时测试预期随之变化。
		keys := make([]string, 513)
		for index := range keys {
			keys[index] = fmt.Sprintf("exists-%d", index)
		}
		values, err := store.ExistsMulti(t.Context(), keys...)
		if err != nil {
			t.Fatalf("ExistsMulti() error = %v", err)
		}
		if len(values) != len(keys) {
			t.Fatalf("ExistsMulti() result size = %d, want %d", len(values), len(keys))
		}
		hook.assertPipelineBatches(t, warm, 256, 256, 1)
	})
}

// TestRefreshSnapshotDoesNotBypassDecoratedRead 验证内部快照优化不会绕过外部 Store 的公开 Read 实现。
func TestRefreshSnapshotDoesNotBypassDecoratedRead(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	key := defaultPhysicalKey("snapshot-wrapper")
	store := &readOverrideStore{RedisStore: NewRedisStore(client), key: key}
	manager, err := newTestManager(store, []Target{{Index: "snapshot-wrapper", Key: "snapshot-wrapper", Type: TypeString}})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	var value string
	result, err := manager.GetOrRefresh(context.Background(), key, &value)
	if err != nil {
		t.Fatalf("GetOrRefresh() error = %v", err)
	}
	if result.State != LookupStateHit || value != "wrapped" || store.readCalls.Load() != 1 {
		t.Fatalf("result=%+v value=%q readCalls=%d, want decorated hit", result, value, store.readCalls.Load())
	}
}

// TestManagerLoadThroughClosesFastOwnerWindow 验证数据命中与不落 marker 的空结果都只回源一次。
func TestManagerLoadThroughClosesFastOwnerWindow(t *testing.T) {
	for _, test := range []struct {
		name       string
		withValue  bool
		fullPrefix bool
		wantState  LookupState
	}{
		{name: "value", withValue: true, wantState: LookupStateHit},
		{name: "empty without marker", wantState: LookupStateMiss},
		{name: "empty prefix with member markers", fullPrefix: true, wantState: LookupStateMiss},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := runStandaloneRedis(t)
			clientA := redis.NewClient(&redis.Options{Addr: server.Addr()})
			clientB := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() {
				_ = clientA.Close()
				_ = clientB.Close()
			})
			loaderStarted := make(chan struct{})
			releaseLoader := make(chan struct{})
			var loaderCalls atomic.Int64
			loader := func(ctx context.Context, params LoadParams) ([]Entry, error) {
				if loaderCalls.Add(1) == 1 {
					close(loaderStarted)
					select {
					case <-releaseLoader:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
				if test.withValue {
					return []Entry{{Key: params.Key, Type: TypeString, Value: "value"}}, nil
				}
				return nil, nil
			}
			target := Target{Index: "fast-owner", Key: "fast-owner", Type: TypeString, Loader: loader}
			if test.fullPrefix {
				// 成员允许负缓存，全量空快照仍不在前缀根写占位。
				target.Key += ":"
				target.AllowEmptyMarker = true
			}
			managerA, err := newTestManager(NewRedisStore(clientA), []Target{target}, WithWait(time.Millisecond, 200))
			if err != nil {
				t.Fatalf("newTestManager(A) error = %v", err)
			}
			storeB := &delayedAcquireStore{
				RedisStore: NewRedisStore(clientB),
				started:    make(chan struct{}),
				release:    make(chan struct{}),
			}
			managerB, err := newTestManager(storeB, []Target{target}, WithWait(time.Millisecond, 200))
			if err != nil {
				t.Fatalf("newTestManager(B) error = %v", err)
			}
			key := defaultPhysicalKey(target.Key)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			type lookupResponse struct {
				result LookupResult
				err    error
			}
			responseA := make(chan lookupResponse, 1)
			go func() {
				var value string
				result, err := managerA.GetOrRefresh(ctx, key, &value)
				responseA <- lookupResponse{result: result, err: err}
			}()
			select {
			case <-loaderStarted:
			case <-ctx.Done():
				t.Fatal("first request did not enter Loader")
			}
			responseB := make(chan lookupResponse, 1)
			go func() {
				var value string
				result, err := managerB.GetOrRefresh(ctx, key, &value)
				responseB <- lookupResponse{result: result, err: err}
			}()
			// B 已读到 miss 但尚未抢锁，先让 A 发布完成结果再释放 B。
			select {
			case <-storeB.started:
			case <-ctx.Done():
				t.Fatal("second request did not reach the lock")
			}
			close(releaseLoader)
			first := <-responseA
			if first.err != nil {
				t.Fatalf("GetOrRefresh(A) error = %v", first.err)
			}
			resultKey := managerA.refreshResultKey(key, nil, refreshOptions{requested: true, missTriggered: true})
			ownerA := clientA.Get(context.Background(), resultKey).Val()
			if ownerA == "" {
				t.Fatal("first refresh result owner is empty")
			}
			// 推进虚拟时间，区分保留旧完成标记和使用相同 owner 重设 TTL。
			server.FastForward(time.Second)
			remaining := server.TTL(resultKey)
			close(storeB.release)
			second := <-responseB
			if second.err != nil {
				t.Fatalf("GetOrRefresh(B) error = %v", second.err)
			}
			if second.result.State != test.wantState || !second.result.Refreshed {
				t.Fatalf("GetOrRefresh(B) result = %+v, want state=%s refreshed", second.result, test.wantState)
			}
			if calls := loaderCalls.Load(); calls != 1 {
				t.Fatalf("loader calls = %d, want 1", calls)
			}
			ownerB := clientB.Get(context.Background(), resultKey).Val()
			if ownerB != ownerA || remaining <= 0 || server.TTL(resultKey) != remaining {
				t.Fatalf("reused generation changed: owner=%q, ttl=%s, want %q and %s", ownerB, server.TTL(resultKey), ownerA, remaining)
			}
			// 新到的请求不能一直复用上轮没有业务值的完成标记。
			if test.wantState == LookupStateMiss {
				next, err := managerA.GetOrRefresh(ctx, key, nil)
				if err != nil || next.State != LookupStateMiss || !next.Refreshed || loaderCalls.Load() != 2 {
					t.Fatalf("next lookup = %+v, %v, loader calls = %d, want 2", next, err, loaderCalls.Load())
				}
			}
		})
	}
}

// TestDistributedScheduledAndLoadThroughScopesStayIsolated 验证跨实例 scheduled 空结果不会吞掉请求型空值语义。
func TestDistributedScheduledAndLoadThroughScopesStayIsolated(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	server := runStandaloneRedis(t)
	clientA := redis.NewClient(&redis.Options{Addr: server.Addr()})
	clientB := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() {
		_ = clientA.Close()
		_ = clientB.Close()
	})
	loaderStarted := make(chan struct{})
	releaseLoader := make(chan struct{})
	var loaderCalls atomic.Int64
	loader := func(ctx context.Context, _ LoadParams) ([]Entry, error) {
		if loaderCalls.Add(1) == 1 {
			close(loaderStarted)
			select {
			case <-releaseLoader:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return nil, nil
	}
	target := Target{
		Index: "distributed-scope", Key: "distributed-scope", Type: TypeString,
		RefreshAll: true, AllowEmptyMarker: true, Loader: loader,
	}
	managerA, err := newTestManager(NewRedisStore(clientA), []Target{target}, WithWait(time.Millisecond, 200))
	if err != nil {
		t.Fatalf("newTestManager(A) error = %v", err)
	}
	storeB := &lockContentionStore{RedisStore: NewRedisStore(clientB), contended: make(chan struct{})}
	managerB, err := newTestManager(storeB, []Target{target}, WithWait(time.Millisecond, 200))
	if err != nil {
		t.Fatalf("newTestManager(B) error = %v", err)
	}
	storeB.lockKey = managerA.lockKey(defaultPhysicalKey("distributed-scope"))
	scheduledDone := make(chan error, 1)
	go func() { scheduledDone <- managerA.RefreshAll(ctx) }()
	if err := waitForRefreshSignal(ctx, loaderStarted); err != nil {
		t.Fatalf("scheduled Loader did not start: %v", err)
	}
	type lookupResponse struct {
		result LookupResult
		err    error
	}
	requestedDone := make(chan lookupResponse, 1)
	go func() {
		var value string
		result, err := managerB.GetOrRefresh(ctx, defaultPhysicalKey("distributed-scope"), &value)
		requestedDone <- lookupResponse{result: result, err: err}
	}()
	// 请求必须先实际遇到定时刷新的锁，才能验证两种空结果没有相互复用。
	if err := waitForRefreshSignal(ctx, storeB.contended); err != nil {
		t.Fatalf("read-through did not contend for the scheduled refresh lock: %v", err)
	}
	close(releaseLoader)
	if err := <-scheduledDone; err != nil {
		t.Fatalf("RefreshAll() error = %v", err)
	}
	requested := <-requestedDone
	if requested.err != nil {
		t.Fatalf("GetOrRefresh() error = %v", requested.err)
	}
	if requested.result.State != LookupStateEmpty || !requested.result.Refreshed {
		t.Fatalf("GetOrRefresh() result = %+v, want refreshed empty", requested.result)
	}
	if calls := loaderCalls.Load(); calls != 2 {
		t.Fatalf("loader calls = %d, want 2", calls)
	}
}

// TestRefreshOperationHasTotalBudget 验证 IgnoreCancel 下持续锁竞争仍受内部总预算终止。
func TestRefreshOperationHasTotalBudget(t *testing.T) {
	manager, err := NewManager(&neverOwnedStore{}, []Target{{
		Index: "total-budget", Key: "total-budget", Type: TypeString,
		Loader: func(context.Context, LoadParams) ([]Entry, error) {
			return loaderFailure(t, "loader must not run without the lock")
		},
	}}, WithLockTTL(minLockTTL), WithLoaderTimeout(time.Millisecond), WithWait(minWaitStep, 1), WithRebuildContextPolicy(RebuildContextIgnoreCancel))
	if err != nil {
		t.Fatalf("NewManager() error = %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	startedAt := time.Now()
	err = manager.RefreshByKey(ctx, defaultPhysicalKey("total-budget"))
	if !stdErrors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("RefreshByKey() error = %v, want context.DeadlineExceeded", err)
	}
	if elapsed := time.Since(startedAt); elapsed > time.Second {
		t.Fatalf("RefreshByKey() elapsed = %s, want bounded completion", elapsed)
	}
}

// TestDeniedTopologyFailsBeforeStrongPrefixWork 验证 topology=false 不能被空 validator 接口绕过。
func TestDeniedTopologyFailsBeforeStrongPrefixWork(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	store := &deniedTopologyStore{Store: NewRedisStore(client)}
	var loaderCalls atomic.Int64
	manager, err := newTestManager(store, []Target{{
		Index: "denied-prefix", Key: "denied-prefix:", Type: TypeString,
		Loader: func(context.Context, LoadParams) ([]Entry, error) {
			loaderCalls.Add(1)
			return nil, nil
		},
	}})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	prefix := defaultPhysicalKey("denied-prefix:")
	if err := manager.RefreshByKey(context.Background(), prefix); !stdErrors.Is(err, ErrRedisTopologyUnsupported) {
		t.Fatalf("RefreshByKey() error = %v, want ErrRedisTopologyUnsupported", err)
	}
	if err := manager.DeleteByPrefix(context.Background(), prefix); !stdErrors.Is(err, ErrRedisTopologyUnsupported) {
		t.Fatalf("DeleteByPrefix() error = %v, want ErrRedisTopologyUnsupported", err)
	}
	if loaderCalls.Load() != 0 || store.replaceCalls.Load() != 0 || store.deleteCalls.Load() != 0 {
		t.Fatalf("strong prefix work escaped fail-close: loader=%d replace=%d delete=%d", loaderCalls.Load(), store.replaceCalls.Load(), store.deleteCalls.Load())
	}
}

// TestRuntimeResourceLimitsFailAtConstruction 验证危险资源参数不会延迟到流量期才失控。
func TestRuntimeResourceLimitsFailAtConstruction(t *testing.T) {
	managerOptions := []Option{
		WithLoaderConcurrency(maxWorkerConcurrency + 1),
		WithRefreshConcurrency(maxWorkerConcurrency + 1),
		WithPrefixDeleteConcurrency(maxWorkerConcurrency + 1),
		WithScanCount(maxScanCount + 1),
		WithLockTTL(minLockTTL - time.Nanosecond),
		WithLockRenewInterval(minLockRenewInterval - time.Nanosecond),
		WithWait(minWaitStep-time.Nanosecond, 1),
		WithWait(minWaitStep, maxWaitAttempts+1),
		WithRebuildResultTTL(maxRedisBaseTTL + 1),
		WithPrefixEpochTTL(maxRedisBaseTTL + 1),
		WithPrefixKeyIndexTTL(maxRedisBaseTTL + 1),
		WithEmptyMarker("empty", maxRedisBaseTTL+1),
		nil,
	}
	if _, err := NewManager(&typedNilStore{}, []Target{{Index: "ttl-limit", Key: "ttl-limit", TTL: maxRedisBaseTTL + 1}}); !stdErrors.Is(err, ErrInvalidConfig) {
		t.Fatalf("NewManager(target TTL) error = %v, want ErrInvalidConfig", err)
	}
	for index, option := range managerOptions {
		if _, err := NewManager(&typedNilStore{}, nil, option); !stdErrors.Is(err, ErrInvalidConfig) {
			t.Fatalf("manager option[%d] error = %v, want ErrInvalidConfig", index, err)
		}
	}

	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	redisOptions := []RedisStoreOption{
		WithUnlinkChunkSize(maxUnlinkChunkSize + 1),
		WithPipelineRetries(maxPipelineRetries + 1),
		WithDefaultJitterRatio(maxDefaultJitterRatio + 0.01),
		nil,
	}
	for index, option := range redisOptions {
		if err := NewRedisStore(client, option).ValidateTablecacheStore(); err == nil {
			t.Fatalf("redis option[%d] error = nil", index)
		}
	}
	if got := normalizeScanCount(math.MaxInt64); got != maxScanCount {
		t.Fatalf("normalizeScanCount(MaxInt64) = %d, want %d", got, maxScanCount)
	}
	var retryCalls atomic.Int64
	retryErr := stdErrors.New("retry")
	if err := execPipelineWithRetry(context.Background(), math.MaxInt, func() error {
		retryCalls.Add(1)
		return retryErr
	}); !stdErrors.Is(err, retryErr) {
		t.Fatalf("execPipelineWithRetry() error = %v, want retry error", err)
	}
	if calls := retryCalls.Load(); calls != maxPipelineRetries+1 {
		t.Fatalf("retry calls = %d, want %d", calls, maxPipelineRetries+1)
	}
}

// embeddedClusterClient 模拟生产代码常见的 Cluster 客户端装饰器，嵌入类型会提升 Options 和拓扑方法。
type embeddedClusterClient struct {
	*redis.ClusterClient
}

// embeddedSingleClient 模拟保留单节点 Options 能力的常见客户端装饰器。
type embeddedSingleClient struct {
	*redis.Client
}

// optionsOnlySingleClient 模拟显式透出单节点配置的组合式装饰器。
type optionsOnlySingleClient struct {
	redis.UniversalClient
	options *redis.Options // options 是包装器创建底层客户端时使用的只读配置
}

// Options 暴露底层单节点路由配置，供构造期区分不透明客户端。
func (c *optionsOnlySingleClient) Options() *redis.Options {
	return c.options
}

// optionsOnlyClusterClient 模拟保留路由配置、但未暴露全节点扫描能力的 Cluster 装饰器。
type optionsOnlyClusterClient struct {
	redis.UniversalClient
	options *redis.ClusterOptions // options 是包装器创建底层客户端时使用的只读配置
}

// Options 暴露底层 Cluster 路由配置，不表示包装器支持跨节点 SCAN。
func (c *optionsOnlyClusterClient) Options() *redis.ClusterOptions {
	return c.options
}

// opaqueClusterClient 模拟只暴露主节点遍历、无法审计底层路由配置的自定义装饰器。
type opaqueClusterClient struct {
	redis.UniversalClient
}

// ForEachMaster 仅满足 Cluster 拓扑能力；校验应在调用该方法前拒绝缺失的路由配置。
func (*opaqueClusterClient) ForEachMaster(context.Context, func(context.Context, *redis.Client) error) error {
	return nil
}

// TestClusterReplicaReadRoutingIsRejected 验证三种可审计的 Cluster 客户端形态都不能绕过副本读校验。
func TestClusterReplicaReadRoutingIsRejected(t *testing.T) {
	for name, options := range map[string]*redis.ClusterOptions{
		"readonly":         {Addrs: []string{"127.0.0.1:1"}, ReadOnly: true},
		"route by latency": {Addrs: []string{"127.0.0.1:1"}, RouteByLatency: true},
		"route randomly":   {Addrs: []string{"127.0.0.1:1"}, RouteRandomly: true},
	} {
		t.Run(name, func(t *testing.T) {
			client := redis.NewClusterClient(options)
			t.Cleanup(func() { _ = client.Close() })
			for kind, candidate := range map[string]redis.UniversalClient{
				"direct":       client,
				"embedded":     &embeddedClusterClient{ClusterClient: client},
				"options only": &optionsOnlyClusterClient{UniversalClient: client, options: options},
			} {
				if err := NewRedisStore(candidate).ValidateTablecacheStore(); err == nil {
					t.Fatalf("ValidateTablecacheStore(%s) error = nil", kind)
				}
			}
		})
	}
	client := redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{"127.0.0.1:1"}})
	t.Cleanup(func() { _ = client.Close() })
	if err := NewRedisStore(&embeddedClusterClient{ClusterClient: client}).ValidateTablecacheStore(); err != nil {
		t.Fatalf("ValidateTablecacheStore(safe embedded) error = %v", err)
	}
	optionsOnly := &optionsOnlyClusterClient{UniversalClient: client, options: client.Options()}
	store := NewRedisStore(optionsOnly)
	if err := store.ValidateTablecacheStore(); err != nil {
		t.Fatalf("ValidateTablecacheStore(safe options only) error = %v", err)
	}
	if !store.AllowsPrefixMutation("tc:{safe}:") {
		t.Fatal("AllowsPrefixMutation(safe options only) = false")
	}
	if err := store.ValidatePrefixMutation(t.Context(), "tc:{safe}:"); !stdErrors.Is(err, ErrRedisTopologyUnsupported) {
		t.Fatalf("ValidatePrefixMutation(safe options only) error = %v, want ErrRedisTopologyUnsupported", err)
	}
}

// TestSingleClientWrappersExposeTopology 验证单节点装饰器只有保留 Options 能力才可通过构造校验。
func TestSingleClientWrappersExposeTopology(t *testing.T) {
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"})
	t.Cleanup(func() { _ = client.Close() })
	for name, candidate := range map[string]redis.UniversalClient{
		"direct":       client,
		"embedded":     &embeddedSingleClient{Client: client},
		"options only": &optionsOnlySingleClient{UniversalClient: client, options: client.Options()},
	} {
		t.Run(name, func(t *testing.T) {
			if err := NewRedisStore(candidate).ValidateTablecacheStore(); err != nil {
				t.Fatalf("ValidateTablecacheStore() error = %v", err)
			}
		})
	}
}

// TestOpaqueRedisClientsAreRejected 验证完全隐藏底层 Options 的客户端不会被误判为安全拓扑。
func TestOpaqueRedisClientsAreRejected(t *testing.T) {
	clients := map[string]redis.UniversalClient{
		"single":  redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"}),
		"cluster": redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{"127.0.0.1:1"}}),
	}
	for name, client := range clients {
		t.Run(name, func(t *testing.T) {
			t.Cleanup(func() { _ = client.Close() })
			wrapper := &opaqueRedisClient{UniversalClient: client}
			if err := NewRedisStore(wrapper).ValidateTablecacheStore(); !stdErrors.Is(err, ErrRedisTopologyUnsupported) {
				t.Fatalf("ValidateTablecacheStore() error = %v, want ErrRedisTopologyUnsupported", err)
			}
		})
	}
}

// TestOptionsOnlyClusterWrapperCoordinatesPrefixMembers 验证普通成员仍进入可识别 Manager 的索引删除协议。
func TestOptionsOnlyClusterWrapperCoordinatesPrefixMembers(t *testing.T) {
	ctx := t.Context()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	clusterOptions := &redis.ClusterOptions{}
	fullStore := NewRedisStore(&testMasterScanner{
		UniversalClient: client,
		masters:         []*redis.Client{client},
		clusterOptions:  clusterOptions,
	})
	memberStore := NewRedisStore(&optionsOnlyClusterClient{UniversalClient: client, options: clusterOptions})
	const logicalPrefix = "wrapper:{tenant}:"
	fullManager, err := newTestManager(fullStore, []Target{{
		Index: "wrapper", Key: logicalPrefix, Type: TypeString,
		Loader: func(_ context.Context, params LoadParams) ([]Entry, error) {
			return []Entry{{Key: params.Target.Key + "old", Type: TypeString, Value: "old"}}, nil
		},
	}}, WithScanFallback(false))
	if err != nil {
		t.Fatalf("newTestManager(full) error = %v", err)
	}
	memberManager, err := newTestManager(memberStore, []Target{{
		Index: "wrapper", Key: logicalPrefix, Type: TypeString,
		Loader: func(_ context.Context, params LoadParams) ([]Entry, error) {
			return []Entry{{Key: params.Key, Type: TypeString, Value: "new"}}, nil
		},
	}})
	if err != nil {
		t.Fatalf("newTestManager(member) error = %v", err)
	}
	prefix := defaultPhysicalKey(logicalPrefix)
	if err := fullManager.RefreshByKey(ctx, prefix); err != nil {
		t.Fatalf("RefreshByKey(full) error = %v", err)
	}
	memberKey := prefix + "new"
	if err := memberManager.RefreshByKey(ctx, memberKey); err != nil {
		t.Fatalf("RefreshByKey(member) error = %v", err)
	}
	if !testPrefixIndexContains(ctx, client, fullManager.prefixIndexKey(fullManager.prefixTargets[0]), memberKey) {
		t.Fatal("member key was not added to the shared prefix index")
	}
	if err := fullManager.DeleteByPrefix(ctx, prefix); err != nil {
		t.Fatalf("DeleteByPrefix() error = %v", err)
	}
	exists, err := client.Exists(ctx, memberKey).Result()
	if err != nil || exists != 0 {
		t.Fatalf("Exists(member) = %d,%v after indexed delete", exists, err)
	}
}

// TestClientWrapperWithoutRouteOptionsIsRejected 验证缺失或未返回路由配置的装饰器按未知拓扑拒绝。
func TestClientWrapperWithoutRouteOptionsIsRejected(t *testing.T) {
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"})
	t.Cleanup(func() { _ = client.Close() })
	for name, wrapper := range map[string]redis.UniversalClient{
		"missing options method": &opaqueClusterClient{UniversalClient: client},
		"nil cluster options":    &testMasterScanner{UniversalClient: client},
		"nil single options":     &optionsOnlySingleClient{UniversalClient: client},
	} {
		t.Run(name, func(t *testing.T) {
			if err := NewRedisStore(wrapper).ValidateTablecacheStore(); !stdErrors.Is(err, ErrRedisTopologyUnsupported) {
				t.Fatalf("ValidateTablecacheStore() error = %v, want ErrRedisTopologyUnsupported", err)
			}
		})
	}
}

// TestSafeDefaultsAndTypedNilOptions 验证高风险默认值与可选接口都在构造期收口。
func TestSafeDefaultsAndTypedNilOptions(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	store := NewRedisStore(client)
	if store.maxCollectionReadCount != defaultMaxCollectionCount || store.maxCollectionWriteCount != defaultMaxCollectionCount {
		t.Fatalf("default collection limits = %d/%d, want %d", store.maxCollectionReadCount, store.maxCollectionWriteCount, defaultMaxCollectionCount)
	}
	var logger *recordingLogger
	var metrics *recordingMetrics
	manager, err := NewManager(&typedNilStore{}, nil, WithLogger(logger), WithMetrics(metrics))
	if err != nil {
		t.Fatalf("NewManager() error = %v", err)
	}
	if manager.logger != nil || manager.metrics != nil || manager.allowScanFallback || !manager.redactLogKeys {
		t.Fatalf("safe defaults/logger/metrics not closed: logger=%v metrics=%v scan=%v redact=%v", manager.logger, manager.metrics, manager.allowScanFallback, manager.redactLogKeys)
	}
	var registerer *prometheus.Registry
	if _, err := NewPrometheusMetrics(WithPrometheusNamespace("typed_nil_registerer"), WithPrometheusRegisterer(registerer)); err != nil {
		t.Fatalf("NewPrometheusMetrics(typed nil) error = %v", err)
	}
	var option PrometheusMetricsOption
	if _, err := NewPrometheusMetrics(option); !stdErrors.Is(err, ErrInvalidConfig) {
		t.Fatalf("NewPrometheusMetrics(nil option) error = %v, want ErrInvalidConfig", err)
	}
}

// TestPrefixDeleteEpochEvictionInvalidatesStaleRefresh 验证删除代际丢失时旧单 key Loader 不能复活数据。
func TestPrefixDeleteEpochEvictionInvalidatesStaleRefresh(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	loaderStarted := make(chan struct{})
	releaseLoader := make(chan struct{})
	manager, err := newTestManager(NewRedisStore(client), []Target{{
		Index: "epoch-evict", Key: "epoch-evict:", Type: TypeString,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			close(loaderStarted)
			select {
			case <-releaseLoader:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return []Entry{{Key: params.Key, Type: TypeString, Value: "stale"}}, nil
		},
	}}, WithWait(time.Millisecond, 200))
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	key := defaultPhysicalKey("epoch-evict:1")
	prefix := defaultPhysicalKey("epoch-evict:")
	refreshDone := make(chan error, 1)
	go func() { refreshDone <- manager.RefreshByKey(ctx, key) }()
	if err := waitForRefreshSignal(ctx, loaderStarted); err != nil {
		t.Fatalf("single Loader did not start: %v", err)
	}
	target := manager.prefixTargetsM[prefix]
	deleteEpochKey := manager.prefixDeleteEpochKey(target.Key)
	if value := client.Get(ctx, deleteEpochKey).Val(); value == "" {
		t.Fatal("refresh did not establish a non-empty delete epoch")
	}
	if err := manager.DeleteByPrefix(ctx, prefix); err != nil {
		t.Fatalf("DeleteByPrefix() error = %v", err)
	}
	if err := client.Del(ctx, deleteEpochKey).Err(); err != nil {
		t.Fatalf("Del(delete epoch) error = %v", err)
	}
	close(releaseLoader)
	if err := <-refreshDone; !stdErrors.Is(err, ErrRefreshInvalidated) {
		t.Fatalf("RefreshByKey() error = %v, want ErrRefreshInvalidated", err)
	}
	if exists := client.Exists(ctx, key).Val(); exists != 0 {
		t.Fatalf("stale key exists = %d, want 0", exists)
	}
}

// TestPrefixMemberEpochEvictionInvalidatesFullSnapshot 验证成员删除代际丢失时旧全量快照不能复活成员。
func TestPrefixMemberEpochEvictionInvalidatesFullSnapshot(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	loaderStarted := make(chan struct{})
	releaseLoader := make(chan struct{})
	manager, err := newTestManager(NewRedisStore(client), []Target{{
		Index: "member-epoch-evict", Key: "member-epoch-evict:", Type: TypeString,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			close(loaderStarted)
			select {
			case <-releaseLoader:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return []Entry{{Key: params.Key + "1", Type: TypeString, Value: "stale"}}, nil
		},
	}}, WithWait(time.Millisecond, 200))
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	prefix := defaultPhysicalKey("member-epoch-evict:")
	key := prefix + "1"
	refreshDone := make(chan error, 1)
	go func() { refreshDone <- manager.RefreshByKey(ctx, prefix) }()
	if err := waitForRefreshSignal(ctx, loaderStarted); err != nil {
		t.Fatalf("full Loader did not start: %v", err)
	}
	target := manager.prefixTargetsM[prefix]
	memberEpochKey := manager.prefixMemberDeleteEpochKey(target.Key)
	if value := client.Get(ctx, memberEpochKey).Val(); value == "" {
		t.Fatal("full refresh did not establish a non-empty member epoch")
	}
	if err := manager.DeleteByKey(ctx, key); err != nil {
		t.Fatalf("DeleteByKey() error = %v", err)
	}
	if err := client.Del(ctx, memberEpochKey).Err(); err != nil {
		t.Fatalf("Del(member epoch) error = %v", err)
	}
	close(releaseLoader)
	if err := <-refreshDone; !stdErrors.Is(err, ErrRefreshInvalidated) {
		t.Fatalf("RefreshByKey(full) error = %v, want ErrRefreshInvalidated", err)
	}
	if exists := client.Exists(ctx, key).Val(); exists != 0 {
		t.Fatalf("stale member exists = %d, want 0", exists)
	}
}

// TestEmptyRefreshClearsHistoricalFieldsRegistry 验证 full/fields 空刷新关闭旧字段空值 registry。
func TestEmptyRefreshClearsHistoricalFieldsRegistry(t *testing.T) {
	t.Run("full refresh", func(t *testing.T) {
		server := runStandaloneRedis(t)
		client := redis.NewClient(&redis.Options{Addr: server.Addr()})
		t.Cleanup(func() { _ = client.Close() })
		store := NewRedisStore(client)
		key := defaultPhysicalKey("clear-fields-full")
		registryKey := tablecacheMetaKey("empty_fields", key)
		markerManager, err := newTestManager(store, []Target{{
			Index: "clear-fields-full", Key: "clear-fields-full", Type: TypeHash, AllowEmptyMarker: true,
			Loader: func(context.Context, LoadParams) ([]Entry, error) { return nil, ErrNotFound },
		}})
		if err != nil {
			t.Fatalf("newTestManager(marker) error = %v", err)
		}
		if err := markerManager.RefreshByKey(context.Background(), key, "name"); err != nil {
			t.Fatalf("RefreshByKey(fields marker) error = %v", err)
		}
		if exists := client.Exists(context.Background(), registryKey).Val(); exists != 1 {
			t.Fatalf("fields registry exists = %d, want 1", exists)
		}
		clearManager, err := newTestManager(store, []Target{{
			Index: "clear-fields-full", Key: "clear-fields-full", Type: TypeHash,
			Loader: func(context.Context, LoadParams) ([]Entry, error) { return nil, nil },
		}})
		if err != nil {
			t.Fatalf("newTestManager(clear) error = %v", err)
		}
		if err := clearManager.RefreshByKey(context.Background(), key); err != nil {
			t.Fatalf("RefreshByKey(full empty) error = %v", err)
		}
		if exists := client.Exists(context.Background(), registryKey).Val(); exists != 0 {
			t.Fatalf("fields registry exists after full empty = %d, want 0", exists)
		}
	})

	t.Run("fields refresh", func(t *testing.T) {
		server := runStandaloneRedis(t)
		client := redis.NewClient(&redis.Options{Addr: server.Addr()})
		t.Cleanup(func() { _ = client.Close() })
		store := NewRedisStore(client)
		key := defaultPhysicalKey("clear-fields-partial")
		markerManager, err := newTestManager(store, []Target{{
			Index: "clear-fields-partial", Key: "clear-fields-partial", Type: TypeHash, AllowEmptyMarker: true,
			Loader: func(context.Context, LoadParams) ([]Entry, error) { return nil, ErrNotFound },
		}})
		if err != nil {
			t.Fatalf("newTestManager(marker) error = %v", err)
		}
		if err := markerManager.RefreshByKey(context.Background(), key, "name"); err != nil {
			t.Fatalf("RefreshByKey(fields marker) error = %v", err)
		}
		clearManager, err := newTestManager(store, []Target{{
			Index: "clear-fields-partial", Key: "clear-fields-partial", Type: TypeHash,
			Loader: func(context.Context, LoadParams) ([]Entry, error) { return nil, nil },
		}})
		if err != nil {
			t.Fatalf("newTestManager(clear) error = %v", err)
		}
		if err := clearManager.RefreshByKey(context.Background(), key, "name"); err != nil {
			t.Fatalf("RefreshByKey(fields empty) error = %v", err)
		}
		registryKey := tablecacheMetaKey("empty_fields", key)
		empty, err := store.HasFieldsEmpty(context.Background(), registryKey, fieldsID([]string{"name"}))
		if err != nil {
			t.Fatalf("HasFieldsEmpty() error = %v", err)
		}
		if empty {
			t.Fatal("fields empty registry remained after marker-disabled refresh")
		}
	})
}

// TestPartialHashPositiveRefreshClearsOverlappingNegativeMarker 验证字段正向写回不会保留重叠组合的旧负缓存。
func TestPartialHashPositiveRefreshClearsOverlappingNegativeMarker(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	var calls atomic.Int64
	manager, err := newTestManager(NewRedisStore(client), []Target{{
		Index:            "fields-overlap",
		Key:              "fields-overlap",
		Type:             TypeHash,
		AllowEmptyMarker: true,
		Loader: func(_ context.Context, params LoadParams) ([]Entry, error) {
			switch calls.Add(1) {
			case 1:
				return nil, ErrNotFound
			case 2:
				return []Entry{{Key: params.Key, Type: TypeHash, Value: map[string]string{"a": "A"}}}, nil
			default:
				return []Entry{{Key: params.Key, Type: TypeHash, Value: map[string]string{"a": "A", "b": "B"}}}, nil
			}
		},
	}})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	key := defaultPhysicalKey("fields-overlap")
	if err := client.HSet(t.Context(), key, "keep", "untouched").Err(); err != nil {
		t.Fatal(err)
	}
	if err := manager.RefreshByKey(context.Background(), key, "a", "b"); err != nil {
		t.Fatalf("RefreshByKey(a,b empty) error = %v", err)
	}
	registryKey := manager.fieldsEmptyKey(key)
	if exists := client.Exists(context.Background(), registryKey).Val(); exists != 1 {
		t.Fatalf("fields registry exists = %d, want 1", exists)
	}
	if err := manager.RefreshByKey(context.Background(), key, "a"); err != nil {
		t.Fatalf("RefreshByKey(a hit) error = %v", err)
	}
	if exists := client.Exists(context.Background(), registryKey).Val(); exists != 0 {
		t.Fatalf("fields registry exists after positive refresh = %d, want 0", exists)
	}
	var value map[string]string
	result, err := manager.LoadThroughWithOptions(context.Background(), key, &value, LoadThroughOptions{Fields: []string{"a", "b"}})
	if err != nil {
		t.Fatalf("LoadThroughWithOptions(a,b) error = %v", err)
	}
	if result.State != LookupStateHit || value["a"] != "A" || value["b"] != "B" || calls.Load() != 3 {
		t.Fatalf("result=%+v value=%v calls=%d, want refreshed a/b hit", result, value, calls.Load())
	}
	// map[string]string 快速校验也必须使用增量写，不能覆盖未请求字段。
	if keep, err := client.HGet(t.Context(), key, "keep").Result(); err != nil || keep != "untouched" {
		t.Fatalf("unrequested field = %q, %v", keep, err)
	}
}
