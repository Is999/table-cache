package tablecache

import (
	"context"
	"encoding/json"
	stdErrors "errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	utils "github.com/Is999/go-utils"
	"github.com/Is999/go-utils/errors"
	"github.com/alicebob/miniredis/v2"
	miniredisserver "github.com/alicebob/miniredis/v2/server"
	"github.com/redis/go-redis/v9"
)

// runStandaloneRedis 创建明确模拟 standalone 拓扑的 miniredis，避免测试放宽生产 fail-close 判定。
func runStandaloneRedis(t *testing.T) *miniredis.Miniredis {
	t.Helper()
	instance := miniredis.RunT(t)
	instance.Server().SetPreHook(func(peer *miniredisserver.Peer, command string, args ...string) bool {
		if !strings.EqualFold(command, "cluster") || len(args) != 1 || !strings.EqualFold(args[0], "info") {
			return false
		}
		peer.WriteError("ERR This instance has cluster support disabled")
		return true
	})
	return instance
}

// loaderFailure 标记断言失败并把错误交还 Manager。Loader 由 DoChan 异步调用，
// 在这里调用 Fatal 会退出回源协程，等待方收不到结果。批量汇总又可能隐藏原始错误。
func loaderFailure(t *testing.T, format string, args ...any) ([]Entry, error) {
	t.Helper()
	err := fmt.Errorf(format, args...)
	t.Error(err)
	return nil, err
}

// waitForRefreshSignal 等待测试中的刷新步骤，调用方取消或预算耗尽时解除阻塞。
func waitForRefreshSignal(ctx context.Context, signal <-chan struct{}) error {
	select {
	case <-signal:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// newTestManager 使用生产默认前缀并显式开放测试 SCAN，避免无关用例依赖生产 fail-close 默认值。
func newTestManager(store Store, targets []Target, opts ...Option) (*Manager, error) {
	testOptions := append([]Option{WithScanFallback(true)}, opts...)
	return NewManager(store, targets, testOptions...)
}

// rebuildResultKey 返回测试默认请求型完成标记。
func (m *Manager) rebuildResultKey(key string) string {
	return m.refreshResultKey(key, nil, refreshOptions{requested: true})
}

// fieldsRebuildResultKey 返回测试默认字段组合完成标记。
func (m *Manager) fieldsRebuildResultKey(key string, fields []string) string {
	return m.refreshResultKey(key, fields, refreshOptions{requested: true})
}

// defaultPhysicalKey 返回使用生产默认命名空间的实际 Redis key。
func defaultPhysicalKey(key string) string {
	return defaultKeyPrefix + key
}

// TestManagerItemsExposeTitle 验证管理列表及其 JSON 契约不会丢失目标展示名称。
func TestManagerItemsExposeTitle(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	manager, err := newTestManager(NewRedisStore(client), []Target{{
		Index:    "users",
		Title:    "用户缓存",
		Key:      "users:",
		KeyTitle: "users:{id}",
		Type:     TypeHash,
		Remark:   "用户资料",
	}})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	items := manager.Items()
	if len(items) != 1 || items[0].Title != "用户缓存" ||
		items[0].Key != defaultPhysicalKey("users:") ||
		items[0].KeyTitle != defaultPhysicalKey("users:{id}") {
		t.Fatalf("Items() = %+v, want distinct registered key and display template", items)
	}
	encoded, err := json.Marshal(items[0])
	if err != nil {
		t.Fatalf("json.Marshal(Item) error = %v", err)
	}
	for _, field := range []string{
		`"title":"用户缓存"`,
		`"key":"tc:users:"`,
		`"keyTitle":"tc:users:{id}"`,
	} {
		if !strings.Contains(string(encoded), field) {
			t.Fatalf("Item JSON = %s, want field %s", encoded, field)
		}
	}
}

// TestManagerRefreshByKey 验证指定 key 刷新、正向 TTL 和独立空值占位。
func TestManagerRefreshByKey(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index:            "demo",
			Title:            "演示缓存",
			Key:              "demo:",
			KeyTitle:         "demo:{id}",
			Type:             TypeHash,
			TTL:              10 * time.Minute,
			AllowEmptyMarker: true,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				if len(params.KeyParts) == 0 || params.KeyParts[0] != "1" {
					return nil, nil
				}
				return []Entry{{
					Key:   params.Key,
					Type:  TypeHash,
					Value: map[string]any{"name": "alpha"},
				}}, nil
			},
		},
	})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}

	if err := manager.RefreshByKey(ctx, defaultPhysicalKey("demo:1")); err != nil {
		t.Fatalf("RefreshByKey(demo:1) error = %v", err)
	}
	if got := client.HGet(ctx, defaultPhysicalKey("demo:1"), "name").Val(); got != "alpha" {
		t.Fatalf("demo:1 name = %q, want alpha", got)
	}
	if ttl := client.TTL(ctx, defaultPhysicalKey("demo:1")).Val(); ttl <= 0 {
		t.Fatalf("demo:1 ttl = %v, want positive", ttl)
	}

	if err := manager.RefreshByKey(ctx, defaultPhysicalKey("demo:404")); err != nil {
		t.Fatalf("RefreshByKey(demo:404) error = %v", err)
	}
	if got := client.Get(ctx, manager.emptyKey(defaultPhysicalKey("demo:404"))).Val(); got != DefaultEmptyMarker {
		t.Fatalf("demo:404 empty marker = %q, want %q", got, DefaultEmptyMarker)
	}
	if exists := client.Exists(ctx, defaultPhysicalKey("demo:404")).Val(); exists != 0 {
		t.Fatalf("demo:404 business key exists = %d, want 0", exists)
	}
}

// TestManagerRefreshAll 验证批量刷新只处理显式启用 RefreshAll 的目标。
func TestManagerRefreshAll(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	called := 0
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index:      "fixed",
			Title:      "固定缓存",
			Key:        "fixed",
			Type:       TypeString,
			RefreshAll: true,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				called++
				return []Entry{{Key: params.Key, Type: TypeString, Value: "ok"}}, nil
			},
		},
		{
			Index: "detail",
			Title: "明细缓存",
			Key:   "detail:",
			Type:  TypeHash,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				called++
				return []Entry{{Key: params.Key, Type: TypeHash, Value: map[string]any{"id": 1}}}, nil
			},
		},
	})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	if err := manager.RefreshAll(ctx); err != nil {
		t.Fatalf("RefreshAll() error = %v", err)
	}
	if called != 1 {
		t.Fatalf("loader called = %d, want 1", called)
	}
	if got := client.Get(ctx, defaultPhysicalKey("fixed")).Val(); got != "ok" {
		t.Fatalf("fixed value = %q, want ok", got)
	}
	if exists := client.Exists(ctx, defaultPhysicalKey("detail:1")).Val(); exists != 0 {
		t.Fatalf("detail:1 exists = %d, want 0", exists)
	}
}

// TestManagerRefreshAllWithSummary 验证全量刷新可返回逐项结果、汇总信息和聚合错误。
func TestManagerRefreshAllWithSummary(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	var fixedCalls atomic.Int64
	var failCalls atomic.Int64
	metrics := &recordingMetrics{}
	logger := &recordingLogger{}
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index:      "fixed-ok",
			Title:      "固定成功缓存",
			Key:        "fixed-ok",
			Type:       TypeString,
			RefreshAll: true,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				fixedCalls.Add(1)
				return []Entry{{Key: params.Key, Type: TypeString, Value: "ok"}}, nil
			},
		},
		{
			Index:      "fixed-fail",
			Title:      "固定失败缓存",
			Key:        "fixed-fail",
			Type:       TypeString,
			RefreshAll: true,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				failCalls.Add(1)
				return nil, errors.Errorf("mock refresh all fail")
			},
		},
		{
			Index: "detail-ignore",
			Title: "忽略前缀缓存",
			Key:   "detail-ignore:",
			Type:  TypeString,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				return loaderFailure(t, "RefreshAllWithSummary() 不应执行未开启 RefreshAll 的目标")
			},
		},
	}, WithMetrics(metrics), WithLogger(logger))
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	results, summary, err := manager.RefreshAllWithSummary(ctx)
	if len(results) != 2 {
		t.Fatalf("results len = %d, want 2", len(results))
	}
	batchErr := &RefreshBatchError{}
	if !errors.As(err, &batchErr) {
		t.Fatalf("RefreshAllWithSummary() error = %v, want RefreshBatchError", err)
	}
	if summary.Total != 2 || summary.Success != 1 || summary.Failed != 1 {
		t.Fatalf("summary = %+v, want total=2 success=1 failed=1", summary)
	}
	if len(summary.FailedKeys) != 1 || summary.FailedKeys[0] != defaultPhysicalKey("fixed-fail") {
		t.Fatalf("summary failed keys = %#v, want fixed-fail", summary.FailedKeys)
	}
	if got := fixedCalls.Load(); got != 1 {
		t.Fatalf("fixedCalls = %d, want 1", got)
	}
	if got := failCalls.Load(); got != 1 {
		t.Fatalf("failCalls = %d, want 1", got)
	}
	if got := client.Get(ctx, defaultPhysicalKey("fixed-ok")).Val(); got != "ok" {
		t.Fatalf("fixed-ok value = %q, want ok", got)
	}
	if got := metrics.refreshBatchCount.Load(); got != 1 {
		t.Fatalf("refreshBatchCount = %d, want 1", got)
	}
	if got := metrics.refreshBatchSuccess.Load(); got != 1 {
		t.Fatalf("refreshBatchSuccess = %d, want 1", got)
	}
	if got := metrics.refreshBatchFailed.Load(); got != 1 {
		t.Fatalf("refreshBatchFailed = %d, want 1", got)
	}
	if !logger.contains("event=\"refresh_all_done\"") {
		t.Fatalf("refresh all done log not found, logs=%v", logger.messages())
	}
}

// TestManagerRejectsOutOfScopeEntryKeys 验证 Loader 不能越过已注册目标范围写入 Redis key。
func TestManagerRejectsOutOfScopeEntryKeys(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index: "scope",
			Title: "作用域缓存",
			Key:   "scope:",
			Type:  TypeString,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				return []Entry{{Key: defaultPhysicalKey("other:1"), Type: TypeString, Value: "bad"}}, nil
			},
		},
	})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	err = manager.RefreshByKey(ctx, defaultPhysicalKey("scope:1"))
	if !errors.Is(err, ErrEntryKeyOutOfScope) {
		t.Fatalf("RefreshByKey(scope:1) error = %v, want ErrEntryKeyOutOfScope", err)
	}
	if exists := client.Exists(ctx, defaultPhysicalKey("other:1")).Val(); exists != 0 {
		t.Fatalf("other:1 exists = %d, want 0", exists)
	}
}

// TestManagerEmptyCollectionEntriesHit 验证真实空集合会被记录为命中，而不是反复 miss 回源。
func TestManagerEmptyCollectionEntriesHit(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	cases := []struct {
		name  string
		typ   CacheType
		key   string
		value any
		dest  any
		check func(t *testing.T, dest any)
	}{
		{
			name:  "hash",
			typ:   TypeHash,
			key:   "empty-hash:1",
			value: map[string]any{},
			dest:  &map[string]string{},
			check: func(t *testing.T, dest any) {
				if got := *(dest.(*map[string]string)); len(got) != 0 {
					t.Fatalf("hash dest = %#v, want empty", got)
				}
			},
		},
		{
			name:  "list",
			typ:   TypeList,
			key:   "empty-list:1",
			value: []any{},
			dest:  &[]string{},
			check: func(t *testing.T, dest any) {
				if got := *(dest.(*[]string)); len(got) != 0 {
					t.Fatalf("list dest = %#v, want empty", got)
				}
			},
		},
		{
			name:  "set",
			typ:   TypeSet,
			key:   "empty-set:1",
			value: []string{},
			dest:  &[]string{},
			check: func(t *testing.T, dest any) {
				if got := *(dest.(*[]string)); len(got) != 0 {
					t.Fatalf("set dest = %#v, want empty", got)
				}
			},
		},
		{
			name:  "zset",
			typ:   TypeZSet,
			key:   "empty-zset:1",
			value: []ZMember{},
			dest:  &[]ZMember{},
			check: func(t *testing.T, dest any) {
				if got := *(dest.(*[]ZMember)); len(got) != 0 {
					t.Fatalf("zset dest = %#v, want empty", got)
				}
			},
		},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			physicalKey := defaultPhysicalKey(tt.key)
			manager, err := newTestManager(NewRedisStore(client), []Target{
				{
					Index: tt.name,
					Title: tt.name,
					Key:   strings.TrimSuffix(tt.key, "1"),
					Type:  tt.typ,
					Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
						return []Entry{{Key: params.Key, Type: tt.typ, Value: tt.value}}, nil
					},
				},
			})
			if err != nil {
				t.Fatalf("newTestManager() error = %v", err)
			}
			if err := manager.RefreshByKey(ctx, physicalKey); err != nil {
				t.Fatalf("RefreshByKey(%s) error = %v", tt.key, err)
			}
			if exists := client.Exists(ctx, physicalKey).Val(); exists != 0 {
				t.Fatalf("%s business key exists = %d, want 0", tt.key, exists)
			}
			if exists := client.Exists(ctx, manager.emptyCollectionKey(physicalKey)).Val(); exists != 1 {
				t.Fatalf("%s empty collection marker exists = %d, want 1", tt.key, exists)
			}
			result, err := manager.GetState(ctx, tt.key, tt.dest)
			if err != nil {
				t.Fatalf("GetState(%s) error = %v", tt.key, err)
			}
			if result.State != LookupStateHit {
				t.Fatalf("GetState(%s) state = %s, want hit", tt.key, result.State)
			}
			tt.check(t, tt.dest)
		})
	}
}

// TestManagerEmptyCollectionMarkerClearedByNormalWrite 验证空集合元信息会在后续正常写入时清理。
func TestManagerEmptyCollectionMarkerClearedByNormalWrite(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	var calls atomic.Int64
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index: "empty-clear",
			Title: "空集合清理",
			Key:   "empty-clear:",
			Type:  TypeList,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				if calls.Add(1) == 1 {
					return []Entry{{Key: params.Key, Type: TypeList, Value: []string{}}}, nil
				}
				return []Entry{{Key: params.Key, Type: TypeList, Value: []string{"alpha"}}}, nil
			},
		},
	})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	if err := manager.RefreshByKey(ctx, defaultPhysicalKey("empty-clear:1")); err != nil {
		t.Fatalf("RefreshByKey(empty-clear:1) first error = %v", err)
	}
	if exists := client.Exists(ctx, manager.emptyCollectionKey(defaultPhysicalKey("empty-clear:1"))).Val(); exists != 1 {
		t.Fatalf("empty collection marker exists = %d, want 1", exists)
	}
	if err := manager.RefreshByKey(ctx, defaultPhysicalKey("empty-clear:1")); err != nil {
		t.Fatalf("RefreshByKey(empty-clear:1) second error = %v", err)
	}
	if exists := client.Exists(ctx, manager.emptyCollectionKey(defaultPhysicalKey("empty-clear:1"))).Val(); exists != 0 {
		t.Fatalf("empty collection marker exists after normal write = %d, want 0", exists)
	}
	if got := client.LRange(ctx, defaultPhysicalKey("empty-clear:1"), 0, -1).Val(); len(got) != 1 || got[0] != "alpha" {
		t.Fatalf("empty-clear:1 list = %#v, want alpha", got)
	}
}

// TestManagerWaitRebuildTimeout 验证等待其它实例重建超时时返回明确错误。
func TestManagerWaitRebuildTimeout(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index: "timeout",
			Title: "超时缓存",
			Key:   "timeout",
			Type:  TypeString,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				return loaderFailure(t, "等待已有锁时不应执行加载器")
			},
		},
	}, WithWait(time.Millisecond, 2))
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	if err := client.Set(ctx, manager.lockKey(defaultPhysicalKey("timeout")), "other-owner", time.Minute).Err(); err != nil {
		t.Fatalf("set lock error = %v", err)
	}
	err = manager.RefreshByKey(ctx, defaultPhysicalKey("timeout"))
	if !errors.Is(err, ErrWaitRebuildTimeout) {
		t.Fatalf("RefreshByKey(timeout) error = %v, want ErrWaitRebuildTimeout", err)
	}
}

// failedReleaseStore 在业务提交后模拟释放失败，保留原锁直到租约到期。
type failedReleaseStore struct {
	*RedisStore
	err error
}

// ReleaseLock 模拟超时、存储错误和 owner 不匹配三种返回。
func (s *failedReleaseStore) ReleaseLock(context.Context, string, string) (bool, error) {
	return false, s.err
}

// TestManagerReleaseLockFailure 验证故障日志可区分、脱敏且不影响已提交结果。
func TestManagerReleaseLockFailure(t *testing.T) {
	for _, tc := range []struct {
		reason string
		err    error
	}{
		{"timeout", errors.Wrapf(context.DeadlineExceeded, "secret-key")},
		{"store_error", errors.New("secret-key")},
		{"owner_mismatch", nil},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			server := runStandaloneRedis(t)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = client.Close() })
			logger := &recordingLogger{}
			store := &failedReleaseStore{RedisStore: NewRedisStore(client), err: tc.err}
			target := Target{Index: "release", Key: "secret-key", Type: TypeString, Loader: func(_ context.Context, p LoadParams) ([]Entry, error) {
				return []Entry{{Key: p.Key, Value: "saved"}}, nil
			}}
			m, err := newTestManager(store, []Target{target}, WithLogger(logger), WithLogKeyRedaction(true), WithLockTTL(time.Second), WithWait(time.Millisecond, 1))
			if err != nil {
				t.Fatal(err)
			}
			ctx, key := t.Context(), defaultPhysicalKey(target.Key)
			if err := m.RefreshByKey(ctx, key); err != nil {
				t.Fatal(err)
			}
			logs := strings.Join(logger.messages(), "\n")
			if !strings.Contains(logs, `event="lock_release_failed"`) || !strings.Contains(logs, `reason="`+tc.reason+`"`) ||
				!strings.Contains(logs, `lock_key="sha1:`) || strings.Contains(logs, target.Key) {
				t.Fatalf("unexpected logs: %s", logs)
			}
			if v, err := client.Get(ctx, key).Result(); err != nil || v != "saved" {
				t.Fatalf("committed value=%q, err=%v", v, err)
			}
			if err := m.DeleteByKey(ctx, key); !errors.Is(err, ErrWaitRebuildTimeout) {
				t.Fatalf("delete while locked: %v", err)
			}
			server.FastForward(2 * time.Second)
			if err := m.DeleteByKey(ctx, key); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestManagerReleaseLockSafely 验证锁过期后旧 owner 不会误删新锁，也不会继续写入脏缓存。
func TestManagerReleaseLockSafely(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	var manager *Manager
	var err error
	manager, err = newTestManager(NewRedisStore(client), []Target{
		{
			Index: "safe",
			Title: "安全锁缓存",
			Key:   "safe:",
			Type:  TypeString,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				// 模拟当前持锁实例加载耗时超过锁 TTL，随后其它实例重新持有同一把锁。
				server.FastForward(2 * time.Second)
				if err := client.Set(ctx, manager.lockKey(params.Key), "other-owner", time.Minute).Err(); err != nil {
					return nil, errors.Tag(err)
				}
				return []Entry{{Key: params.Key, Type: TypeString, Value: "ok"}}, nil
			},
		},
	}, WithLockTTL(time.Second))
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	err = manager.RefreshByKey(ctx, defaultPhysicalKey("safe:1"))
	if !errors.Is(err, ErrRefreshLockLost) {
		t.Fatalf("RefreshByKey(safe:1) error = %v, want ErrRefreshLockLost", err)
	}
	if exists := client.Exists(ctx, defaultPhysicalKey("safe:1")).Val(); exists != 0 {
		t.Fatalf("safe:1 exists = %d, want 0", exists)
	}
	if got := client.Get(ctx, manager.lockKey(defaultPhysicalKey("safe:1"))).Val(); got != "other-owner" {
		t.Fatalf("lock owner = %q, want other-owner", got)
	}
}

// TestManagerRefreshStopsAfterLockLost 验证续期失败保留根因、取消回源并拒绝迟到结果，内部取消错误不触发重开 flight。
func TestManagerRefreshStopsAfterLockLost(t *testing.T) {
	for _, test := range []struct {
		name    string
		failure error
	}{
		{name: "owner_mismatch"},
		{name: "store_error", failure: &net.OpError{Op: "read", Net: "tcp", Err: stdErrors.New("renew unavailable")}},
		{name: "store_canceled", failure: context.Canceled},
		{name: "store_deadline", failure: context.DeadlineExceeded},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			server := runStandaloneRedis(t)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = client.Close() })
			loaderStarted := make(chan struct{})
			observedCancel := make(chan error, 1)
			var loaderCalls atomic.Int64
			store := &lockLostStore{Store: NewRedisStore(client), loaderStarted: loaderStarted, failure: test.failure}
			logger := &recordingLogger{}
			manager, err := newTestManager(store, []Target{{
				Index: "lock-lost", Title: "失锁缓存", Key: "lock-lost", Type: TypeString,
				Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
					// 等待续期失败主动取消，再返回迟到结果；提交前的 owner 复核不能替代这条路径。
					if loaderCalls.Add(1) == 1 {
						close(loaderStarted)
					}
					<-ctx.Done()
					select {
					case observedCancel <- context.Cause(ctx):
					default:
					}
					return []Entry{{Key: params.Key, Type: TypeString, Value: "should-not-write"}}, nil
				},
			}}, WithLockTTL(time.Second), WithLockRenewInterval(10*time.Millisecond), WithLogger(logger))
			if err != nil {
				t.Fatalf("newTestManager() error = %v", err)
			}
			err = manager.RefreshByKey(ctx, defaultPhysicalKey("lock-lost"))
			var loaderCause error
			select {
			case loaderCause = <-observedCancel:
			default:
				t.Fatal("refresh returned without canceling the running Loader")
			}
			for name, cause := range map[string]error{"refresh": err, "Loader": loaderCause} {
				if !errors.Is(cause, ErrRefreshLockLost) {
					t.Errorf("%s cause = %v, want ErrRefreshLockLost", name, cause)
				}
				if test.failure != nil && !errors.Is(cause, test.failure) {
					t.Errorf("%s cause = %v, want original Store error", name, cause)
				}
				if expected, ok := stdErrors.AsType[*net.OpError](test.failure); ok {
					if got, ok := stdErrors.AsType[*net.OpError](cause); !ok || got != expected {
						t.Errorf("%s cause does not retain typed Store error: %v", name, cause)
					}
				}
			}
			if calls := loaderCalls.Load(); calls != 1 {
				t.Errorf("Loader calls = %d, want 1 while caller remains live", calls)
			}
			if err := ctx.Err(); err != nil {
				t.Errorf("live caller expired while processing a Store renewal failure: %v", err)
			}
			if exists, readErr := client.Exists(t.Context(), defaultPhysicalKey("lock-lost"), manager.lockKey(defaultPhysicalKey("lock-lost"))).Result(); readErr != nil || exists != 0 {
				t.Errorf("business/lock count = %d, error = %v; want no late value and released lock", exists, readErr)
			}
			if !logger.contains("event=\"lock_lost\"") {
				t.Errorf("lock lost log not found, logs=%v", logger.messages())
			}
			if !logger.contains("event=\"lock_renew_failed\"") {
				t.Errorf("renewal failure not logged: %v", logger.messages())
			}
		})
	}
}

// TestManagerPrefixRefreshUsesLayeredLock 验证前缀全量刷新与单 key 刷新采用分层锁域。
func TestManagerPrefixRefreshUsesLayeredLock(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	store := &recordingLockStore{Store: NewRedisStore(client)}
	manager, err := newTestManager(store, []Target{
		{
			Index: "prefix-lock",
			Title: "前缀锁缓存",
			Key:   "prefix-lock:",
			Type:  TypeString,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				if params.Key == defaultPhysicalKey("prefix-lock:1") {
					return []Entry{{Key: params.Key, Type: TypeString, Value: "one"}}, nil
				}
				return nil, nil
			},
		},
	})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	if err := manager.RefreshByKey(ctx, defaultPhysicalKey("prefix-lock:1")); err != nil {
		t.Fatalf("RefreshByKey(prefix-lock:1) error = %v", err)
	}
	if err := manager.RefreshByKey(ctx, defaultPhysicalKey("prefix-lock:2")); err != nil {
		t.Fatalf("RefreshByKey(prefix-lock:2) error = %v", err)
	}
	if err := manager.RefreshByKey(ctx, defaultPhysicalKey("prefix-lock:")); err != nil {
		t.Fatalf("RefreshByKey(prefix-lock:) error = %v", err)
	}
	lockKeys := store.lockKeys()
	if len(lockKeys) != 9 {
		t.Fatalf("refresh lock keys len = %d, want 9", len(lockKeys))
	}
	if lockKeys[0] != manager.lockKey(defaultPhysicalKey("prefix-lock:1")) {
		t.Fatalf("lock key[0] = %q, want %q", lockKeys[0], manager.lockKey(defaultPhysicalKey("prefix-lock:1")))
	}
	commitKey := manager.lockKey(manager.prefixCommitLockName(manager.prefixTargets[0]))
	if lockKeys[1] != commitKey {
		t.Fatalf("lock key[1] = %q, want %q", lockKeys[1], commitKey)
	}
	if lockKeys[2] != commitKey || lockKeys[3] != manager.lockKey(defaultPhysicalKey("prefix-lock:2")) || lockKeys[4] != commitKey || lockKeys[5] != commitKey {
		t.Fatalf("single key lock sequence = %v", lockKeys[:6])
	}
	if lockKeys[6] != manager.lockKey(defaultPhysicalKey("prefix-lock:")) || lockKeys[7] != commitKey || lockKeys[8] != commitKey {
		t.Fatalf("full refresh lock sequence = %v", lockKeys[6:])
	}
}

// TestManagerPrefixSingleKeyWaitsFullRefresh 验证单 key 刷新等待前缀提交锁，不把全量 Loader 本身视为互斥区。
func TestManagerPrefixSingleKeyWaitsFullRefresh(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	metrics := &recordingMetrics{}
	logger := &recordingLogger{}
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index: "prefix-wait",
			Title: "前缀等待缓存",
			Key:   "prefix-wait:",
			Type:  TypeString,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				return []Entry{{Key: params.Key, Type: TypeString, Value: "ok"}}, nil
			},
		},
	}, WithWait(20*time.Millisecond, 10), WithMetrics(metrics), WithLogger(logger))
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	commitLockKey := manager.lockKey(manager.prefixCommitLockName(manager.prefixTargets[0]))
	if err := client.Set(ctx, commitLockKey, "other-owner", time.Minute).Err(); err != nil {
		t.Fatalf("set prefix lock error = %v", err)
	}
	go func() {
		time.Sleep(60 * time.Millisecond)
		_ = client.Del(ctx, commitLockKey).Err()
	}()
	startedAt := time.Now()
	if err := manager.RefreshByKey(ctx, defaultPhysicalKey("prefix-wait:1")); err != nil {
		t.Fatalf("RefreshByKey(prefix-wait:1) error = %v", err)
	}
	if elapsed := time.Since(startedAt); elapsed < 60*time.Millisecond {
		t.Fatalf("RefreshByKey(prefix-wait:1) elapsed = %v, want >= 60ms", elapsed)
	}
	if got := client.Get(ctx, defaultPhysicalKey("prefix-wait:1")).Val(); got != "ok" {
		t.Fatalf("prefix-wait:1 value = %q, want ok", got)
	}
	if got := metrics.prefixWait.Load(); got != 1 {
		t.Fatalf("prefix wait = %d, want 1", got)
	}
	if !logger.contains("event=\"prefix_wait\"") {
		t.Fatalf("prefix wait log not found, logs=%v", logger.messages())
	}
}

// TestManagerPrefixSingleKeyRetryMetrics 验证单 key 在写回前遇到前缀全量刷新时会记录重试指标与日志。
func TestManagerPrefixSingleKeyRetryMetrics(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	metrics := &recordingMetrics{}
	logger := &recordingLogger{}
	firstStarted := make(chan struct{}, 1)
	firstReleased := make(chan struct{})
	var loaderCalls atomic.Int64
	store := &lockContentionStore{RedisStore: NewRedisStore(client), contended: make(chan struct{})}
	manager, err := newTestManager(store, []Target{
		{
			Index: "prefix-retry",
			Title: "前缀重试缓存",
			Key:   "prefix-retry:",
			Type:  TypeString,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				call := loaderCalls.Add(1)
				if call == 1 {
					firstStarted <- struct{}{}
					if err := waitForRefreshSignal(ctx, firstReleased); err != nil {
						return nil, err
					}
				}
				return []Entry{{Key: params.Key, Type: TypeString, Value: "ok"}}, nil
			},
		},
	}, WithWait(20*time.Millisecond, 20), WithMetrics(metrics), WithLogger(logger))
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	commitLockKey := manager.lockKey(manager.prefixCommitLockName(manager.prefixTargets[0]))
	store.lockKey = commitLockKey
	done := make(chan error, 1)
	go func() {
		done <- manager.RefreshByKey(ctx, defaultPhysicalKey("prefix-retry:1"))
	}()
	if err := waitForRefreshSignal(ctx, firstStarted); err != nil {
		t.Fatalf("first Loader did not start: %v", err)
	}
	if err := client.Set(ctx, commitLockKey, "full-owner", time.Minute).Err(); err != nil {
		t.Fatalf("set prefix lock error = %v", err)
	}
	if err := manager.writePrefixRefreshEpoch(ctx, manager.prefixTargets[0], "new-generation", acquireTestLockGuard(t, manager.store, defaultPhysicalKey("prefix-epoch:"))); err != nil {
		t.Fatalf("write prefix epoch error = %v", err)
	}
	close(firstReleased)
	// 在成员写回真实遇到全量提交锁后放行，确保重试和等待指标来自同一次冲突。
	if err := waitForRefreshSignal(ctx, store.contended); err != nil {
		t.Fatalf("single refresh did not contend for the commit lock: %v", err)
	}
	if err := client.Del(ctx, commitLockKey).Err(); err != nil {
		t.Fatalf("del prefix lock error = %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("RefreshByKey(prefix-retry:1) error = %v", err)
	}
	if got := loaderCalls.Load(); got != 2 {
		t.Fatalf("loader calls = %d, want 2", got)
	}
	if got := metrics.prefixRetry.Load(); got != 1 {
		t.Fatalf("prefix retry = %d, want 1", got)
	}
	if got := metrics.prefixWait.Load(); got != 1 {
		t.Fatalf("prefix wait = %d, want 1", got)
	}
	if !logger.contains("event=\"prefix_retry\"") {
		t.Fatalf("prefix retry log not found, logs=%v", logger.messages())
	}
}

// TestManagerPrefixEpochBlocksStaleSingleKeyWrite 验证前缀全量刷新已完成后，旧单 key 刷新也会因代际变化放弃旧结果并重试。
func TestManagerPrefixEpochBlocksStaleSingleKeyWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	metrics := &recordingMetrics{}
	logger := &recordingLogger{}
	firstStarted := make(chan struct{}, 1)
	firstReleased := make(chan struct{})
	var singleCalls atomic.Int64
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index: "prefix-epoch",
			Title: "前缀代际缓存",
			Key:   "prefix-epoch:",
			Type:  TypeString,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				switch params.Key {
				case defaultPhysicalKey("prefix-epoch:1"):
					call := singleCalls.Add(1)
					if call == 1 {
						firstStarted <- struct{}{}
						if err := waitForRefreshSignal(ctx, firstReleased); err != nil {
							return nil, err
						}
						return []Entry{{Key: params.Key, Type: TypeString, Value: "stale"}}, nil
					}
					return []Entry{{Key: params.Key, Type: TypeString, Value: "fresh"}}, nil
				case defaultPhysicalKey("prefix-epoch:"):
					return []Entry{{Key: defaultPhysicalKey("prefix-epoch:1"), Type: TypeString, Value: "full-refresh"}}, nil
				default:
					return nil, nil
				}
			},
		},
	}, WithWait(20*time.Millisecond, 20), WithMetrics(metrics), WithLogger(logger))
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	done := make(chan error, 1)
	go func() {
		done <- manager.RefreshByKey(ctx, defaultPhysicalKey("prefix-epoch:1"))
	}()
	if err := waitForRefreshSignal(ctx, firstStarted); err != nil {
		t.Fatalf("first Loader did not start: %v", err)
	}
	if err := manager.RefreshByKey(ctx, defaultPhysicalKey("prefix-epoch:")); err != nil {
		t.Fatalf("RefreshByKey(prefix-epoch:) error = %v", err)
	}
	close(firstReleased)
	if err := <-done; err != nil {
		t.Fatalf("RefreshByKey(prefix-epoch:1) error = %v", err)
	}
	if got := singleCalls.Load(); got != 2 {
		t.Fatalf("single loader calls = %d, want 2", got)
	}
	if got := client.Get(ctx, defaultPhysicalKey("prefix-epoch:1")).Val(); got != "fresh" {
		t.Fatalf("prefix-epoch:1 value = %q, want fresh", got)
	}
	if got := metrics.prefixRetry.Load(); got != 1 {
		t.Fatalf("prefix retry = %d, want 1", got)
	}
	if !logger.contains("event=\"prefix_retry\"") {
		t.Fatalf("prefix retry log not found, logs=%v", logger.messages())
	}
}

// TestManagerDefaultWaitUsesLoaderTimeout 验证默认等待策略会参考 lockTTL/loaderTTL，避免固定 240ms 误超时。
func TestManagerDefaultWaitUsesLoaderTimeout(t *testing.T) {
	target := Target{Index: "wait-adaptive", Title: "自适应等待缓存", Key: "wait-adaptive", Type: TypeString}
	checkWaitForResultMarker(t, target, 260*time.Millisecond, WithLockTTL(100*time.Millisecond), WithLoaderTimeout(320*time.Millisecond))
}

// checkWaitForResultMarker 让另一持有者在真实竞争后发布完成标记，再释放锁。
// 延迟从竞争发生后开始计时，避免测试启动慢时先释放锁，意外走进 Loader。
func checkWaitForResultMarker(t *testing.T, target Target, delay time.Duration, opts ...Option) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	store := &lockContentionStore{RedisStore: NewRedisStore(client), contended: make(chan struct{})}
	target.Loader = func(context.Context, LoadParams) ([]Entry, error) {
		return loaderFailure(t, "等待其它实例重建时不应执行加载器")
	}
	manager, err := newTestManager(store, []Target{target}, opts...)
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	key := defaultPhysicalKey(target.Key)
	store.lockKey = manager.lockKey(key)
	if err := client.Set(ctx, store.lockKey, "other-owner", time.Minute).Err(); err != nil {
		t.Fatalf("set lock error = %v", err)
	}

	// 主测试协程控制 owner 的写入次序，断言失败时取消仍在等待的刷新。
	done := make(chan error, 1)
	go func() { done <- manager.RefreshByKey(ctx, key) }()
	if err := waitForRefreshSignal(ctx, store.contended); err != nil {
		t.Fatalf("RefreshByKey(%s) did not contend for the lock: %v", key, err)
	}
	select {
	case err := <-done:
		t.Fatalf("RefreshByKey(%s) returned before publication: %v", key, err)
	case <-time.After(delay):
	}
	if err := client.Set(ctx, manager.rebuildResultKey(key), "other-owner", time.Minute).Err(); err != nil {
		t.Fatalf("publish result marker: %v", err)
	}
	if err := client.Del(ctx, store.lockKey).Err(); err != nil {
		t.Fatalf("release lock: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("RefreshByKey(%s) error = %v, want nil", key, err)
	}
}

// TestManagerSingleflight 验证同一轮并发请求只执行一次 Loader，并共享刷新锁与两次提交锁。
func TestManagerSingleflight(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	store := &countingStore{Store: NewRedisStore(client)}
	releaseLoader := make(chan struct{})
	var loaderCalls atomic.Int64
	manager, err := newTestManager(store, []Target{
		{
			Index: "sf",
			Title: "单飞缓存",
			Key:   "sf:",
			Type:  TypeString,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				loaderCalls.Add(1)
				select {
				case <-releaseLoader:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				return []Entry{{Key: params.Key, Type: TypeString, Value: "ok"}}, nil
			},
		},
	}, WithWait(10*time.Millisecond, 20))
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}

	const workers = 32
	start := make(chan struct{})
	errs := make(chan error, workers)
	// RefreshByKey 在 DoChan 注册后首次读取 Done，收齐通知才能证明所有请求属于同一轮。
	requests := make([]*flightWaitContext, workers)
	for index := range workers {
		requestCtx := &flightWaitContext{Context: ctx, joined: make(chan struct{})}
		requests[index] = requestCtx
		go func() {
			<-start
			errs <- manager.RefreshByKey(requestCtx, defaultPhysicalKey("sf:1"))
		}()
	}
	close(start)
	for _, request := range requests {
		select {
		case <-request.joined:
		case <-ctx.Done():
			t.Fatal("not all requests joined the first flight")
		}
	}
	close(releaseLoader)
	for range workers {
		select {
		case err := <-errs:
			if err != nil {
				t.Fatalf("RefreshByKey(sf:1) error = %v", err)
			}
		case <-ctx.Done():
			t.Fatal("shared refresh did not finish")
		}
	}
	if got := loaderCalls.Load(); got != 1 {
		t.Fatalf("loader calls = %d, want 1", got)
	}
	if got := store.acquireCalls.Load(); got != 3 {
		t.Fatalf("AcquireRefreshLock calls = %d, want 3 key+two commit windows", got)
	}
	if got := client.Get(ctx, defaultPhysicalKey("sf:1")).Val(); got != "ok" {
		t.Fatalf("sf:1 value = %q, want ok", got)
	}
}

// TestRedisStoreWriteBatch 验证批量写入可以一次提交多种缓存结构。
func TestRedisStoreWriteBatch(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	store := NewRedisStore(client)
	err := store.writeBatch(ctx, []Entry{
		{Key: "batch:string", Type: TypeString, Value: "ok"},
		{Key: "batch:hash", Type: TypeHash, Value: map[string]any{"name": "alpha"}},
		{Key: "batch:set", Type: TypeSet, Value: []any{"a", "b"}},
		{Key: "batch:zset", Type: TypeZSet, Value: []ZMember{{Member: "a", Score: 1}}},
	})
	if err != nil {
		t.Fatalf("WriteBatch() error = %v", err)
	}
	if got := client.Get(ctx, "batch:string").Val(); got != "ok" {
		t.Fatalf("batch:string = %q, want ok", got)
	}
	if got := client.HGet(ctx, "batch:hash", "name").Val(); got != "alpha" {
		t.Fatalf("batch:hash name = %q, want alpha", got)
	}
	if ok := client.SIsMember(ctx, "batch:set", "a").Val(); !ok {
		t.Fatalf("batch:set missing member a")
	}
	if score := client.ZScore(ctx, "batch:zset", "a").Val(); score != 1 {
		t.Fatalf("batch:zset score = %v, want 1", score)
	}
}

// TestManagerGet 验证 Manager.Get 可以读取、反序列化并记录命中/未命中指标。
func TestManagerGet(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	metrics := &recordingMetrics{}
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index: "profile",
			Title: "资料缓存",
			Key:   "profile:",
			Type:  TypeString,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				return []Entry{{
					Key:   params.Key,
					Type:  TypeString,
					Value: map[string]any{"name": "alpha"},
				}}, nil
			},
		},
	}, WithMetrics(metrics))
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	if err := manager.RefreshByKey(ctx, defaultPhysicalKey("profile:1")); err != nil {
		t.Fatalf("RefreshByKey(profile:1) error = %v", err)
	}
	var profile struct {
		Name string `json:"name"`
	}
	ok, err := manager.Get(ctx, "profile:1", &profile)
	if err != nil {
		t.Fatalf("Get(profile:1) error = %v", err)
	}
	if !ok || profile.Name != "alpha" {
		t.Fatalf("Get(profile:1) ok=%v profile=%+v, want alpha", ok, profile)
	}
	ok, err = manager.Get(ctx, "profile:404", &profile)
	if err != nil {
		t.Fatalf("Get(profile:404) error = %v", err)
	}
	if ok {
		t.Fatalf("Get(profile:404) ok = true, want false")
	}
	if got := metrics.hit.Load(); got != 1 {
		t.Fatalf("metrics hit = %d, want 1", got)
	}
	if got := metrics.miss.Load(); got != 1 {
		t.Fatalf("metrics miss = %d, want 1", got)
	}
	if got := metrics.refresh.Load(); got != 1 {
		t.Fatalf("metrics refresh = %d, want 1", got)
	}
}

// TestManagerLoaderJoinedErrors 只有所有来源均确认无数据时，才允许清除已提交的值。
func TestManagerLoaderJoinedErrors(t *testing.T) {
	for _, logical := range []string{"fixed", "{group}:rows:"} {
		t.Run(logical, func(t *testing.T) {
			ctx := t.Context()
			server := runStandaloneRedis(t)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = client.Close() })
			root := defaultPhysicalKey(logical)
			key := root
			if strings.HasSuffix(root, ":") {
				key += "x"
			}
			var calls atomic.Int32
			target := Target{Key: logical, Type: TypeString, AllowEmptyMarker: true, Loader: func(context.Context, LoadParams) ([]Entry, error) {
				switch calls.Add(1) {
				case 1:
					return []Entry{{Key: key, Value: "old"}}, nil
				case 2:
					return nil, fmt.Errorf("snapshot: %w", stdErrors.Join(ErrNotFound, context.DeadlineExceeded))
				case 3:
					return nil, fmt.Errorf("snapshot: %w, %w", context.DeadlineExceeded, stdErrors.Join(ErrNotFound, ErrNotFound))
				default:
					return nil, stdErrors.Join(ErrNotFound, fmt.Errorf("other: %w", ErrNotFound))
				}
			}}
			m, err := newTestManager(NewRedisStore(client), []Target{target})
			if err != nil {
				t.Fatal(err)
			}
			if err := m.RefreshByKey(ctx, root); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if err := m.RefreshByKey(ctx, root); !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, ErrNotFound) {
					t.Errorf("mixed failure = %v, want deadline and missing", err)
				}
				if value, err := client.Get(ctx, key).Result(); err != nil || value != "old" {
					t.Errorf("previous snapshot = %q, %v", value, err)
				}
			}
			if err := m.RefreshByKey(ctx, root); err != nil {
				t.Fatal(err)
			}
			if n, err := client.Exists(ctx, key).Result(); err != nil || n != 0 {
				t.Fatalf("authoritative empty snapshot left %d keys, %v", n, err)
			}
		})
	}
}

// TestManagerErrNotFoundWritesEmptyMarker 验证加载器返回 ErrNotFound 时写入空值占位。
func TestManagerErrNotFoundWritesEmptyMarker(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index:            "missing",
			Title:            "不存在缓存",
			Key:              "missing:",
			Type:             TypeHash,
			AllowEmptyMarker: true,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				return nil, errors.Tag(ErrNotFound)
			},
		},
	})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	if err := manager.RefreshByKey(ctx, defaultPhysicalKey("missing:1")); err != nil {
		t.Fatalf("RefreshByKey(missing:1) error = %v", err)
	}
	var value map[string]string
	ok, err := manager.Get(ctx, "missing:1", &value)
	if err != nil {
		t.Fatalf("Get(missing:1) error = %v", err)
	}
	if ok {
		t.Fatalf("Get(missing:1) ok = true, want false")
	}
	if got := client.Get(ctx, manager.emptyKey(defaultPhysicalKey("missing:1"))).Val(); got != DefaultEmptyMarker {
		t.Fatalf("empty marker = %q, want %q", got, DefaultEmptyMarker)
	}
}

// dropFirstUnlock 只拦截目标键的第一条独立放锁命令，模拟传输先于清理预算超时。
type dropFirstUnlock struct {
	prefixIndexIOHook
	key string
}

func (h *dropFirstUnlock) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		args := cmd.Args()
		if cmd.Name() == "evalsha" && len(args) == 5 && args[1] == releaseLockScript.Hash() && args[3] == h.key && h.record.CompareAndSwap(true, false) {
			return context.DeadlineExceeded
		}
		return next(ctx, cmd)
	}
}

// TestManagerReleaseRetry 验证首次超时后仍使用原截止时间和旧 owner，不能释放继任者的锁。
func TestManagerReleaseRetry(t *testing.T) {
	ctx := t.Context()
	client := collectionTestClient(t, "memory")
	logger := &recordingLogger{}
	m, err := NewManager(NewRedisStore(client), []Target{{Key: "ready", Type: TypeString}}, WithLogger(logger))
	if err != nil {
		t.Fatal(err)
	}
	guard := LockGuard{Key: m.lockKey("tc:ready"), Owner: "first"}
	if err := client.Set(ctx, guard.Key, guard.Owner, time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	var deadlines []time.Time
	match := func(cmd redis.Cmder) bool {
		a := cmd.Args()
		return cmd.Name() == "evalsha" && len(a) == 5 && a[1] == releaseLockScript.Hash() && a[3] == guard.Key
	}
	// 第一次请求未送达，第二次请求之前已换主。两个 Hook 依次记录实际命令的截止时间。
	for i := range 2 {
		client.AddHook(&redisBeforeHook{match: match, before: func(ctx context.Context, _ redis.Cmder) error {
			end, _ := ctx.Deadline()
			deadlines = append(deadlines, end)
			if i == 0 {
				return context.DeadlineExceeded
			}
			return client.Set(ctx, guard.Key, "next", time.Minute).Err()
		}})
	}
	m.releaseRefreshLock(ctx, guard, func(bool) {}, false)
	if len(deadlines) != 2 || deadlines[0].IsZero() || !deadlines[0].Equal(deadlines[1]) {
		t.Fatalf("release deadlines=%v", deadlines)
	}
	if owner, err := client.Get(ctx, guard.Key).Result(); err != nil || owner != "next" || !logger.contains("owner_mismatch") {
		t.Fatalf("owner=%q err=%v logs=%v", owner, err, logger.messages())
	}
}

// TestManagerRefreshAndDelete 验证独立放锁首次传输失败或读穿合并放锁时，后续删除不等待旧租约。
func TestManagerRefreshAndDelete(t *testing.T) {
	for _, mode := range []string{"active", "through"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			client := collectionTestClient(t, "memory")
			const key = "tc:ready"
			target := Target{Key: "ready", Type: TypeString, Loader: func(context.Context, LoadParams) ([]Entry, error) {
				return []Entry{{Key: key, Value: "ready"}}, nil
			}}
			m, err := NewManager(NewRedisStore(client), []Target{target}, WithWait(time.Millisecond, 1))
			if err != nil {
				t.Fatal(err)
			}
			lock := m.lockKey(key)
			hook := &dropFirstUnlock{key: lock}
			client.AddHook(hook)
			hook.record.Store(true)
			through := mode == "through"
			if through {
				var v string
				if r, err := m.GetOrRefresh(ctx, key, &v); err != nil || r.State != LookupStateHit || v != "ready" {
					t.Fatalf("through=%+v value=%q err=%v", r, v, err)
				}
			} else if err := m.RefreshByKey(ctx, key); err != nil {
				t.Fatal(err)
			}
			if hook.record.Load() != through {
				t.Fatalf("independent release attempted=%v, through=%v", !hook.record.Load(), through)
			}
			hook.record.Store(false)
			result := m.refreshResultKey(key, nil, refreshOptions{requested: true, missTriggered: through})
			if owner, err := client.Get(ctx, result).Result(); err != nil || owner == "" {
				t.Fatalf("marker=%q err=%v", owner, err)
			}
			if err := m.DeleteByKey(ctx, key); err != nil {
				t.Fatalf("immediate delete: %v", err)
			}
			if count, err := client.Exists(ctx, key, lock, result).Result(); err != nil || count != 0 {
				t.Fatalf("residual=%d err=%v", count, err)
			}
		})
	}
}

// TestManagerFixedWriteRenewsLease 验证正向提交省去独立复核，并保留原续期时长和换主拒写。
func TestManagerFixedWriteRenewsLease(t *testing.T) {
	for _, mode := range []string{"active", "read through", "owner changed", "invalid lock type"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			client := collectionTestClient(t, "memory")
			const ttl = 10 * time.Second
			m, err := NewManager(NewRedisStore(client), []Target{{Key: "ready", Type: TypeString, Loader: func(_ context.Context, p LoadParams) ([]Entry, error) {
				return []Entry{{Key: p.Key, Value: "new"}}, nil
			}}}, WithLockTTL(ttl))
			if err != nil {
				t.Fatal(err)
			}
			const key = "tc:ready"
			lock := m.lockKey(key)
			var calls atomic.Int32
			write := &redisBeforeHook{match: func(cmd redis.Cmder) bool {
				a := cmd.Args()
				if cmd.Name() == "evalsha" && len(a) > 3 && a[1] == refreshLockScript.Hash() && a[3] == lock {
					calls.Add(1)
				}
				return cmd.Name() == "evalsha" && len(a) > 4 && a[1] == guardedMutationScript.Hash() && a[3] == lock && a[4] == key
			}, before: func(ctx context.Context, _ redis.Cmder) error {
				switch mode {
				case "owner changed":
					return client.Set(ctx, lock, "successor", time.Minute).Err()
				case "invalid lock type":
					if err := client.Set(ctx, key, "old", 0).Err(); err != nil {
						return err
					}
					if err := client.Del(ctx, lock).Err(); err != nil {
						return err
					}
					return client.LPush(ctx, lock, "unexpected").Err()
				}
				return client.PExpire(ctx, lock, 500*time.Millisecond).Err()
			}}
			client.AddHook(write)
			result := m.refreshResultKey(key, nil, refreshOptions{requested: true, missTriggered: mode == "read through"})
			var remaining time.Duration
			check := &redisBeforeHook{match: func(cmd redis.Cmder) bool {
				a := cmd.Args()
				return cmd.Name() == "evalsha" && len(a) > 4 && a[3] == lock && a[4] == result &&
					(a[1] == guardedMutationScript.Hash() || a[1] == releaseLockScript.Hash())
			}, before: func(ctx context.Context, _ redis.Cmder) error {
				var err error
				remaining, err = client.PTTL(ctx, lock).Result()
				return err
			}}
			client.AddHook(check)
			var got string
			if mode == "read through" {
				_, err = m.GetOrRefresh(ctx, key, &got)
			} else {
				err = m.RefreshByKey(ctx, key)
			}
			if !write.fired.Load() || calls.Load() != 0 {
				t.Fatalf("write=%v standalone renewal calls=%d", write.fired.Load(), calls.Load())
			}
			if mode == "owner changed" {
				owner, lockErr := client.Get(ctx, lock).Result()
				valueCount, existsErr := client.Exists(ctx, key, result).Result()
				if !stdErrors.Is(err, ErrRefreshLockLost) || lockErr != nil || owner != "successor" || existsErr != nil || valueCount != 0 {
					t.Fatalf("error=%v owner=%q/%v cache keys=%d/%v", err, owner, lockErr, valueCount, existsErr)
				}
			} else if mode == "invalid lock type" {
				value, valueErr := client.Get(ctx, key).Result()
				lockType, lockErr := client.Type(ctx, lock).Result()
				if !stdErrors.Is(err, ErrRefreshLockLost) || valueErr != nil || value != "old" || lockErr != nil || lockType != "list" || check.fired.Load() {
					t.Fatalf("error=%v old=%q/%v lock type=%q/%v published=%v", err, value, valueErr, lockType, lockErr, check.fired.Load())
				}
			} else if err != nil || !check.fired.Load() || remaining < 9*time.Second || remaining > ttl || (mode == "read through" && got != "new") {
				t.Fatalf("error=%v marker published=%v lease=%s value=%q", err, check.fired.Load(), remaining, got)
			}
		})
	}
}

// TestManagerFixedWriteTransportFailure 验证命令未发送和提交回包丢失的错误与最终状态。
func TestManagerFixedWriteTransportFailure(t *testing.T) {
	for _, topology := range []string{"memory", "single", "cluster"} {
		t.Run(topology, func(t *testing.T) {
			for _, afterCommit := range []bool{false, true} {
				name, wantValue := "before send", "old"
				if afterCommit {
					name, wantValue = "after commit", "new"
				}
				t.Run(name, func(t *testing.T) {
					testFixedWriteTransportFailure(t, topology, afterCommit, wantValue)
				})
			}
		})
	}
}

// testFixedWriteTransportFailure 通过真实刷新入口验证失败后数据、完成标记和锁的归属。
func testFixedWriteTransportFailure(t *testing.T, topology string, afterCommit bool, wantValue string) {
	t.Helper()
	ctx := t.Context()
	client := collectionTestClient(t, topology)
	// 业务键、锁和完成标记使用同一个唯一 hash tag，清理时只处理本用例的键。
	targetKey := fmt.Sprintf("{fixed-write-failure:%d}", time.Now().UnixNano())
	key := "tc:" + targetKey
	m, err := NewManager(NewRedisStore(client), []Target{{Key: targetKey, Type: TypeString, TTL: time.Minute, Loader: func(_ context.Context, p LoadParams) ([]Entry, error) {
		return []Entry{{Key: p.Key, Value: "new"}}, nil
	}}}, WithWait(80*time.Millisecond, 3))
	if err != nil {
		t.Fatal(err)
	}
	lock := m.lockKey(key)
	result := m.refreshResultKey(key, nil, refreshOptions{requested: true})
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := client.Unlink(cleanupCtx, key, lock, result).Err(); err != nil {
			t.Errorf("clean fixed refresh keys: %v", err)
		}
	})
	if err := client.Set(ctx, key, "old", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	// 预载脚本排除 EVALSHA 冷缓存回退，单独观测本轮提交和放锁的命令数。
	for _, script := range []*redis.Script{guardedMutationScript, releaseLockScript} {
		if err := script.Load(ctx, client).Err(); err != nil {
			t.Fatal(err)
		}
	}
	fault := stdErrors.New("injected fixed write transport failure")
	hook := &fixedWriteFaultHook{lock: lock, key: key, fault: fault}
	if afterCommit {
		// 模拟写入成功后、旧调用收到错误前换主，核对旧调用的放锁仍检查 owner。
		hook.onCommit = func(ctx context.Context) error {
			return client.Set(ctx, lock, "successor", time.Minute).Err()
		}
	}
	client.AddHook(hook)
	err = m.RefreshByKey(ctx, key)
	if !stdErrors.Is(err, fault) || stdErrors.Is(err, ErrRefreshLockLost) {
		t.Fatalf("refresh error = %v, want original transport failure", err)
	}
	if writes, renewals, releases := hook.writes.Load(), hook.renewals.Load(), hook.releases.Load(); writes != 1 || renewals != 0 || releases != 1 {
		t.Fatalf("commit=%d standalone renewal=%d release=%d, want 1/0/1", writes, renewals, releases)
	}
	if value, err := client.Get(ctx, key).Result(); err != nil || value != wantValue {
		t.Fatalf("value=%q err=%v, want %q", value, err, wantValue)
	}
	if count, err := client.Exists(ctx, result).Result(); err != nil || count != 0 {
		t.Fatalf("completion marker count=%d err=%v, want 0", count, err)
	}
	owner, err := client.Get(ctx, lock).Result()
	if afterCommit {
		if err != nil || owner != "successor" {
			t.Fatalf("successor lock owner=%q err=%v", owner, err)
		}
	} else if !stdErrors.Is(err, redis.Nil) {
		t.Fatalf("failed refresh did not release its lock: owner=%q err=%v", owner, err)
	}
}

// fixedWriteFaultHook 控制首条固定键提交命令的发送与回包，并记录提交、续期与释放次数。
type fixedWriteFaultHook struct {
	prefixIndexIOHook
	lock, key string
	fault     error
	onCommit  func(context.Context) error
	writes    atomic.Int32
	renewals  atomic.Int32
	releases  atomic.Int32
}

// ProcessHook 仅在目标提交上注入错误。onCommit 有值时先执行真实脚本，再替换成功回包。
func (h *fixedWriteFaultHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		args := cmd.Args()
		if (cmd.Name() != "evalsha" && cmd.Name() != "eval") || len(args) < 4 || args[3] != h.lock {
			return next(ctx, cmd)
		}
		switch args[1] {
		case refreshLockScript.Hash(), stripLeadingLuaComments(refreshLockLuaAsset):
			h.renewals.Add(1)
		case releaseLockScript.Hash(), stripLeadingLuaComments(releaseLockLuaAsset):
			h.releases.Add(1)
		case guardedMutationScript.Hash(), guardedMutationLua:
			// 只拦截首次数据写入，后续分发会被计数并保留原行为。
			if len(args) < 5 || args[4] != h.key || h.writes.Add(1) != 1 {
				return next(ctx, cmd)
			}
			if h.onCommit != nil {
				if err := next(ctx, cmd); err != nil {
					return err
				}
				if err := h.onCommit(ctx); err != nil {
					cmd.SetErr(err)
					return err
				}
			}
			cmd.SetErr(h.fault)
			return h.fault
		}
		return next(ctx, cmd)
	}
}

// TestGuardedWriteFailureAfterRenewal 验证数据命令错误保留原分类，旧数据与删除候选保持原状。
func TestGuardedWriteFailureAfterRenewal(t *testing.T) {
	ctx := t.Context()
	client := collectionTestClient(t, "memory")
	store := NewRedisStore(client)
	const lock, key, stale = "lock:{one}", "data:{one}", "stale:{one}"
	if err := client.Set(ctx, lock, "owner", time.Second).Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.MSet(ctx, key, "old", stale, "keep").Err(); err != nil {
		t.Fatal(err)
	}
	// 增量 Hash 写入现存字符串应返回 WRONGTYPE，只有锁复核错误才归为失锁。
	err := store.applyMutation(ctx, StoreMutation{
		Guards:       []LockGuard{{Key: lock, Owner: "owner"}},
		WriteEntries: []Entry{{Key: key, Type: TypeHash, Overwrite: Bool(false), Value: map[string]string{"field": "new"}}},
		DeleteKeys:   []string{stale},
	}, 10*time.Second)
	if err == nil || stdErrors.Is(err, ErrRefreshLockLost) || !strings.Contains(err.Error(), "WRONGTYPE") {
		t.Fatalf("unexpected write error: %v", err)
	}
	for k, want := range map[string]string{lock: "owner", key: "old", stale: "keep"} {
		got, err := client.Get(ctx, k).Result()
		if err != nil || got != want {
			t.Fatalf("%s=%q, want %q, err=%v", k, got, want, err)
		}
	}
	if err := client.Del(ctx, lock).Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.LPush(ctx, lock, "unexpected").Err(); err != nil {
		t.Fatal(err)
	}
	err = store.ApplyMutation(ctx, StoreMutation{
		Guards:       []LockGuard{{Key: lock, Owner: "owner"}},
		WriteEntries: []Entry{{Key: key, Type: TypeString, Value: "new"}},
	})
	if err == nil || stdErrors.Is(err, ErrRefreshLockLost) || !strings.Contains(err.Error(), "WRONGTYPE") {
		t.Fatalf("unexpected error without renewal: %v", err)
	}
	if got, err := client.Get(ctx, key).Result(); err != nil || got != "old" {
		t.Fatalf("value=%q, want old, err=%v", got, err)
	}
}

// TestManagerRefreshJoinDuringPublish 验证慢提交在发布前仍能合并同实例的主动刷新。
func TestManagerRefreshJoinDuringPublish(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client := collectionTestClient(t, "memory")
	var loads atomic.Int32
	target := Target{Key: "ready", Type: TypeString, Loader: func(_ context.Context, p LoadParams) ([]Entry, error) {
		loads.Add(1)
		return []Entry{{Key: p.Key, Value: "saved"}}, nil
	}}
	m, err := NewManager(NewRedisStore(client), []Target{target}, WithWait(time.Millisecond, 1))
	if err != nil {
		t.Fatal(err)
	}
	const key = "tc:ready"
	result := m.refreshResultKey(key, nil, refreshOptions{requested: true})
	// 在业务提交处制造延迟，兼容复核随写入提交的固定键路径。
	delay := &redisBeforeHook{match: func(cmd redis.Cmder) bool {
		a := cmd.Args()
		return cmd.Name() == "evalsha" && len(a) > 4 && a[1] == guardedMutationScript.Hash() && a[4] == key
	}, before: func(context.Context, redis.Cmder) error {
		time.Sleep(defaultWaitStepMin)
		return nil
	}}
	client.AddHook(delay)

	// 等第二个调用进入同键 flight 再发出发布命令。提前结束合并会使它独立抢锁或重复回源。
	late := &flightWaitContext{Context: ctx, joined: make(chan struct{})}
	done := make(chan error, 1)
	var attempts atomic.Int32
	publish := &redisBeforeHook{match: func(cmd redis.Cmder) bool {
		a := cmd.Args()
		// 等待者即使抢锁失败也可能读到刚发布的标记，仅断言回源次数无法发现这次竞争。
		if cmd.Name() == "evalsha" && len(a) > 3 && a[1] == acquireRefreshLockScript.Hash() && a[3] == m.lockKey(key) {
			attempts.Add(1)
		}
		return cmd.Name() == "evalsha" && len(a) > 4 && a[4] == result &&
			(a[1] == guardedMutationScript.Hash() || a[1] == releaseLockScript.Hash())
	}, before: func(ctx context.Context, _ redis.Cmder) error {
		go func() { done <- m.RefreshByKey(late, key) }()
		return waitForRefreshSignal(ctx, late.joined)
	}}
	client.AddHook(publish)
	if err := m.RefreshByKey(ctx, key); err != nil || !publish.fired.Load() || !delay.fired.Load() {
		t.Fatalf("refresh=%v publish=%v delayed=%v", err, publish.fired.Load(), delay.fired.Load())
	}
	select {
	case err := <-done:
		if err != nil || loads.Load() != 1 || attempts.Load() != 1 {
			t.Fatalf("late refresh=%v loads=%d attempts=%d", err, loads.Load(), attempts.Load())
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

// TestManagerCollectionMissRoundTrips 验证整键集合缺失时只排队一次查询占位，负缓存仍优先。
func TestManagerCollectionMissRoundTrips(t *testing.T) {
	ctx := t.Context()
	client := collectionTestClient(t, "memory")
	h := &prefixIndexIOHook{}
	client.AddHook(h)
	m, err := NewManager(NewRedisStore(client), []Target{{Key: "missing", Type: TypeHash, AllowEmptyMarker: true}})
	if err != nil {
		t.Fatal(err)
	}
	const key = "tc:missing"
	if _, err := m.GetState(ctx, key, nil); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name    string
		markers []string
		want    LookupState
	}{
		{"miss", nil, LookupStateMiss},
		{"empty collection", []string{m.emptyCollectionKey(key)}, LookupStateHit},
		{"negative wins", []string{m.emptyKey(key), m.emptyCollectionKey(key)}, LookupStateEmpty},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if err := client.Del(ctx, m.emptyKey(key), m.emptyCollectionKey(key)).Err(); err != nil {
				t.Fatal(err)
			}
			for _, marker := range tt.markers {
				if err := client.Set(ctx, marker, "1", time.Minute).Err(); err != nil {
					t.Fatal(err)
				}
			}
			h.calls.Store(0)
			h.record.Store(true)
			var dest map[string]string
			r, err := m.GetState(ctx, key, &dest)
			h.record.Store(false)
			if err != nil || r.State != tt.want || h.calls.Load() != 2 || (dest != nil) != (tt.want == LookupStateHit) {
				t.Fatalf("result=%+v dest=%#v calls=%d err=%v", r, dest, h.calls.Load(), err)
			}
		})
	}
}

// TestManagerDeleteAndRefill 验证固定键删除成功后，另一实例无需等待旧锁租约就能读穿新值。
func TestManagerDeleteAndRefill(t *testing.T) {
	client := collectionTestClient(t, "memory")
	ctx := t.Context()
	const key = "tc:refill"
	var calls atomic.Int32
	target := Target{Key: "refill", Type: TypeString, Loader: func(_ context.Context, p LoadParams) ([]Entry, error) {
		return []Entry{{Key: p.Key, Value: fmt.Sprint(calls.Add(1))}}, nil
	}}
	store := NewRedisStore(client)
	writer, err := NewManager(store, []Target{target})
	if err != nil {
		t.Fatal(err)
	}
	reader, err := NewManager(store, []Target{target}, WithWait(time.Millisecond, 1))
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.RefreshByKey(ctx, key); err != nil {
		t.Fatal(err)
	}
	// 限定故障只影响本次删除后的单独放锁，回填请求仍使用正常的 Redis 连接。
	hook := &dropFirstUnlock{key: writer.lockKey(key)}
	client.AddHook(hook)
	hook.record.Store(true)
	if err := writer.DeleteByKey(ctx, key); err != nil {
		t.Fatal(err)
	}
	if !hook.record.Swap(false) {
		t.Fatal("fixed-key deletion used a separate release")
	}
	var value string
	state, err := reader.GetState(ctx, key, &value)
	if err != nil || state.State != LookupStateMiss {
		t.Fatalf("after delete: %+v, %v", state, err)
	}
	state, err = reader.GetOrRefresh(ctx, key, &value)
	if err != nil || state.State != LookupStateHit || value != "2" || calls.Load() != 2 {
		t.Fatalf("refill: %+v, value=%q calls=%d err=%v", state, value, calls.Load(), err)
	}
}

// scriptReplyHook 在指定脚本首次成功执行后暂缓返回，精确控制提交与调用方收到结果之间的时序。
type scriptReplyHook struct {
	prefixIndexIOHook
	hash    string
	onReply func(context.Context)
}

func (h *scriptReplyHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		err := next(ctx, cmd)
		if err == nil && cmd.Name() == "evalsha" && cmd.Args()[1] == h.hash && h.record.CompareAndSwap(true, false) {
			h.onReply(ctx)
		}
		return err
	}
}

// TestManagerDeleteDelayedReply 验证删除已提交但回包延迟时，续期看到本轮主动放锁不产生误告警。
func TestManagerDeleteDelayedReply(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	client := collectionTestClient(t, "memory")
	logger := &recordingLogger{}
	m, err := NewManager(NewRedisStore(client), []Target{{Key: "slow-delete"}}, WithLogger(logger), WithLockRenewInterval(10*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	const key = "tc:slow-delete"
	if err := releaseLockScript.Load(ctx, client).Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.Set(ctx, key, "before", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	// 在响应交给 Manager 前等待续期发现锁已不存在，避免依赖固定休眠。
	hook := &scriptReplyHook{hash: releaseLockScript.Hash(), onReply: func(lockCtx context.Context) {
		<-lockCtx.Done()
	}}
	client.AddHook(hook)
	hook.record.Store(true)
	if err := m.DeleteByKey(ctx, key); err != nil || ctx.Err() != nil || hook.record.Load() {
		t.Fatalf("delete: %v ctx=%v reply pending=%v", err, ctx.Err(), hook.record.Load())
	}
	if logger.contains("lock_renew_failed") || logger.contains("lock_release_failed") {
		t.Fatalf("unexpected warning: %v", logger.messages())
	}
	if n, err := client.Exists(ctx, key, m.lockKey(key)).Result(); err != nil || n != 0 {
		t.Fatalf("residual: %d %v", n, err)
	}
}

// TestManagerRefreshJoinedAfterDelete 验证原生脚本确认完成后、收到回包前才加入的请求不能复用删除前的结果。
func TestManagerRefreshJoinedAfterDelete(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client := collectionTestClient(t, "memory")
	var loads atomic.Int32
	target := Target{Key: "published", Type: TypeString, Loader: func(_ context.Context, p LoadParams) ([]Entry, error) {
		loads.Add(1)
		return []Entry{{Key: p.Key, Value: "new"}}, nil
	}}
	m, err := NewManager(NewRedisStore(client), []Target{target})
	if err != nil {
		t.Fatal(err)
	}
	const key = "tc:published"
	lock := m.lockKey(key)
	result := m.refreshResultKey(key, nil, refreshOptions{requested: true})
	if err := acquireRefreshLockScript.Load(ctx, client).Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.MSet(ctx, lock, "owner", result, "owner", key, "old").Err(); err != nil {
		t.Fatal(err)
	}
	seen, resume := make(chan struct{}), make(chan struct{})
	hook := &scriptReplyHook{hash: acquireRefreshLockScript.Hash(), onReply: func(ctx context.Context) {
		close(seen)
		if err := waitForRefreshSignal(ctx, resume); err != nil {
			t.Error(err)
		}
	}}
	client.AddHook(hook)
	hook.record.Store(true)
	done := make(chan error, 2)
	go func() { done <- m.RefreshByKey(ctx, key) }()
	if err := waitForRefreshSignal(ctx, seen); err != nil {
		t.Fatal(err)
	}
	if err := client.Del(ctx, lock).Err(); err != nil {
		t.Fatal(err)
	}
	if err := m.DeleteByKey(ctx, key); err != nil {
		t.Fatal(err)
	}
	late := &flightWaitContext{Context: ctx, joined: make(chan struct{})}
	go func() { done <- m.RefreshByKey(late, key) }()
	if err := waitForRefreshSignal(ctx, late.joined); err != nil {
		t.Fatal(err)
	}
	close(resume)
	for range 2 {
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
	if val, err := client.Get(ctx, key).Result(); err != nil || val != "new" || loads.Load() != 1 {
		t.Fatalf("value=%q loads=%d err=%v", val, loads.Load(), err)
	}
}

// TestManagerDeleteByKeyAndPrefix 验证精确删除和前缀删除语义分离。
func TestManagerDeleteByKeyAndPrefix(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index: "demo",
			Title: "演示缓存",
			Key:   "demo:",
			Type:  TypeString,
		},
	})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	demoRoot := defaultPhysicalKey("demo:")
	demo1 := defaultPhysicalKey("demo:1")
	demo2 := defaultPhysicalKey("demo:2")
	if err := client.MSet(ctx,
		demoRoot, "root",
		demo1, "one",
		demo2, "two",
		manager.emptyKey(demo1), DefaultEmptyMarker,
		manager.rebuildResultKey(demo1), "done",
		manager.emptyKey(demo2), DefaultEmptyMarker,
		manager.rebuildResultKey(demo2), "done",
	).Err(); err != nil {
		t.Fatalf("MSet error = %v", err)
	}
	if err := manager.DeleteByKey(ctx, defaultPhysicalKey("demo:1")); err != nil {
		t.Fatalf("DeleteByKey(demo:1) error = %v", err)
	}
	if exists := client.Exists(ctx, demo1, manager.emptyKey(demo1), manager.rebuildResultKey(demo1)).Val(); exists != 0 {
		t.Fatalf("demo:1 related keys exists = %d, want 0", exists)
	}
	if exists := client.Exists(ctx, demoRoot, demo2, manager.emptyKey(demo2), manager.rebuildResultKey(demo2)).Val(); exists != 4 {
		t.Fatalf("demo root/demo:2 related keys exists = %d, want 4", exists)
	}
	if err := manager.DeleteByPrefix(ctx, defaultPhysicalKey("demo:")); err != nil {
		t.Fatalf("DeleteByPrefix(demo:) error = %v", err)
	}
	if exists := client.Exists(ctx, demoRoot, demo2, manager.emptyKey(demo2), manager.rebuildResultKey(demo2)).Val(); exists != 0 {
		t.Fatalf("demo prefix related keys exists = %d, want 0", exists)
	}
}

// TestManagerDeleteByKeyWaitsInFlightRefresh 验证单 key 删除会等待同 key 刷新结束后再删除。
func TestManagerDeleteByKeyWaitsInFlightRefresh(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	store := &lockContentionStore{RedisStore: NewRedisStore(client), contended: make(chan struct{})}
	loaderStarted := make(chan struct{})
	releaseLoader := make(chan struct{})
	manager, err := newTestManager(store, []Target{{
		Index: "delete-race",
		Title: "删除刷新竞态缓存",
		Key:   "delete-race:",
		Type:  TypeString,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			close(loaderStarted)
			select {
			case <-releaseLoader:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return []Entry{{Key: params.Key, Type: TypeString, Value: "stale"}}, nil
		},
	}}, WithWait(5*time.Millisecond, 200))
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	store.lockKey = manager.lockKey(defaultPhysicalKey("delete-race:1"))
	refreshDone := make(chan error, 1)
	go func() {
		refreshDone <- manager.RefreshByKey(ctx, defaultPhysicalKey("delete-race:1"))
	}()
	select {
	case <-loaderStarted:
	case <-ctx.Done():
		t.Fatal("refresh did not enter Loader")
	}
	deleteDone := make(chan error, 1)
	go func() {
		deleteDone <- manager.DeleteByKey(ctx, defaultPhysicalKey("delete-race:1"))
	}()
	// 删除实际抢锁失败后再放行 Loader，确保最终删除发生在同 key 刷新提交之后。
	select {
	case <-store.contended:
	case <-ctx.Done():
		t.Fatal("delete did not contend for the in-flight refresh lock")
	}
	close(releaseLoader)
	select {
	case err := <-refreshDone:
		if err != nil {
			t.Fatalf("RefreshByKey(delete-race:1) error = %v", err)
		}
	case <-ctx.Done():
		t.Fatal("refresh did not finish")
	}
	select {
	case err := <-deleteDone:
		if err != nil {
			t.Fatalf("DeleteByKey(delete-race:1) error = %v", err)
		}
	case <-ctx.Done():
		t.Fatal("delete did not finish")
	}
	if exists := client.Exists(ctx, defaultPhysicalKey("delete-race:1")).Val(); exists != 0 {
		t.Fatalf("delete-race:1 exists = %d, want 0 after DeleteByKey", exists)
	}
}

// TestManagerDeleteByPrefixInvalidatesInFlightRefresh 验证前缀删除会阻断已开始但尚未写回的旧单 key 刷新。
func TestManagerDeleteByPrefixInvalidatesInFlightRefresh(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	loaderStarted := make(chan struct{})
	releaseLoader := make(chan struct{})
	manager, err := newTestManager(NewRedisStore(client), []Target{{
		Index: "prefix-delete-race",
		Title: "前缀删除刷新竞态缓存",
		Key:   "prefix-delete-race:",
		Type:  TypeString,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			close(loaderStarted)
			if err := waitForRefreshSignal(ctx, releaseLoader); err != nil {
				return nil, err
			}
			return []Entry{{Key: params.Key, Type: TypeString, Value: "stale"}}, nil
		},
	}}, WithWait(5*time.Millisecond, 200))
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	refreshDone := make(chan error, 1)
	go func() {
		refreshDone <- manager.RefreshByKey(ctx, defaultPhysicalKey("prefix-delete-race:1"))
	}()
	if err := waitForRefreshSignal(ctx, loaderStarted); err != nil {
		t.Fatalf("refresh did not enter Loader: %v", err)
	}
	if err := manager.DeleteByPrefix(ctx, defaultPhysicalKey("prefix-delete-race:")); err != nil {
		t.Fatalf("DeleteByPrefix(prefix-delete-race:) error = %v", err)
	}
	close(releaseLoader)
	err = <-refreshDone
	if !errors.Is(err, ErrRefreshInvalidated) {
		t.Fatalf("RefreshByKey after prefix delete error = %v, want ErrRefreshInvalidated", err)
	}
	if exists := client.Exists(ctx, defaultPhysicalKey("prefix-delete-race:1")).Val(); exists != 0 {
		t.Fatalf("prefix-delete-race:1 exists = %d, want 0 after invalidated refresh", exists)
	}
}

// TestManagerDeleteRejectsUnregisteredKey 验证删除能力只允许操作已注册缓存目标。
func TestManagerDeleteRejectsUnregisteredKey(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index: "demo",
			Title: "演示缓存",
			Key:   "demo:",
			Type:  TypeString,
		},
	})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	err = manager.DeleteByKey(ctx, defaultPhysicalKey("other:1"))
	if !errors.Is(err, ErrTargetNotFound) {
		t.Fatalf("DeleteByKey(other:1) error = %v, want ErrTargetNotFound", err)
	}
	err = manager.DeleteByPrefix(ctx, defaultPhysicalKey("other:"))
	if !errors.Is(err, ErrTargetNotFound) {
		t.Fatalf("DeleteByPrefix(other:) error = %v, want ErrTargetNotFound", err)
	}
	managedKey := defaultPhysicalKey("demo:1")
	if err := client.Set(ctx, managedKey, "keep", time.Hour).Err(); err != nil {
		t.Fatalf("Set(managed key) error = %v", err)
	}
	err = manager.DeleteByPrefix(ctx, defaultPhysicalKey("demo:*"))
	if !errors.Is(err, ErrTargetNotFound) {
		t.Fatalf("DeleteByPrefix(demo:*) error = %v, want ErrTargetNotFound", err)
	}
	if exists := client.Exists(ctx, managedKey).Val(); exists != 1 {
		t.Fatalf("managed key exists after wildcard request = %d, want 1", exists)
	}
}

// TestManagerDeleteByPrefixConcurrentPatterns 验证大 keyspace 场景下多个删除 pattern 可以按配置并发执行。
func TestManagerDeleteByPrefixConcurrentPatterns(t *testing.T) {
	for _, test := range []struct {
		prefix string
		calls  int64
	}{
		{"fast:", 11},
		{"{tenant}:fast:", 6},
	} {
		t.Run(test.prefix, func(t *testing.T) {
			store := &concurrentDeletePatternStore{}
			metrics := &recordingMetrics{}
			manager, err := newTestManager(store, []Target{{
				Index: "fast-delete", Key: test.prefix, Type: TypeString,
			}}, WithPrefixDeleteConcurrency(4), WithMetrics(metrics))
			if err != nil {
				t.Fatal(err)
			}
			if err := manager.DeleteByPrefix(t.Context(), defaultPhysicalKey(test.prefix)); err != nil {
				t.Fatal(err)
			}
			if got := store.calls.Load(); got != test.calls {
				t.Fatalf("DeletePattern calls = %d, want %d", got, test.calls)
			}
			if got := store.maxActive.Load(); got <= 1 || got > 4 {
				t.Fatalf("max active DeletePattern = %d, want 2..4", got)
			}
			if got := metrics.scanFallback.Load(); got != 1 {
				t.Fatalf("scan fallback count = %d, want one per prefix", got)
			}
		})
	}
}

// TestManagerDeleteCancelledBeforeScan 验证代际写入后、首次扫描前取消不会上报扫描降级。
func TestManagerDeleteCancelledBeforeScan(t *testing.T) {
	for _, concurrency := range []int{1, 4} {
		t.Run(fmt.Sprint(concurrency), func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			store := &concurrentDeletePatternStore{afterMutation: cancel}
			metrics := &recordingMetrics{}
			manager, err := newTestManager(store, []Target{{
				Index: "cancel-delete", Key: "rows:", Type: TypeString,
			}}, WithPrefixDeleteConcurrency(concurrency), WithMetrics(metrics))
			if err != nil {
				t.Fatal(err)
			}
			err = manager.DeleteByPrefix(ctx, defaultPhysicalKey("rows:"))
			if !errors.Is(err, context.Canceled) || store.calls.Load() != 0 || metrics.scanFallback.Load() != 0 {
				t.Fatalf("delete = %v, calls = %d, fallback = %d", err, store.calls.Load(), metrics.scanFallback.Load())
			}
		})
	}
}

// TestManagerPrefixScanMemberTags 验证同一前缀下两种元信息布局都能清理，且不会越过目标边界。
func TestManagerPrefixScanMemberTags(t *testing.T) {
	for _, operation := range []string{"delete", "replace"} {
		t.Run(operation, func(t *testing.T) {
			server := runStandaloneRedis(t)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = client.Close() })
			manager, err := newTestManager(NewRedisStore(client), []Target{{
				Index: "items", Key: "items*:", Type: TypeHash, AllowEmptyMarker: true,
				Loader: func(context.Context, LoadParams) ([]Entry, error) { return nil, nil },
			}})
			if err != nil {
				t.Fatal(err)
			}
			const prefix = "tc:items*:"
			// 元信息按实际 key 生成，防止测试复用待测的 pattern 规则。
			keys := func(member string) []string {
				return []string{member, manager.emptyKey(member), manager.emptyCollectionKey(member),
					manager.fieldsEmptyKey(member), manager.rebuildResultKey(member),
					manager.fieldsRebuildResultKey(member, []string{"name"})}
			}
			expired := append(keys(prefix+"1"), keys(prefix+"{42}:2")...)
			other := keys("tc:items-other:{42}:2")
			for _, key := range append(expired, other...) {
				if err := client.Set(t.Context(), key, "old", time.Minute).Err(); err != nil {
					t.Fatal(err)
				}
			}
			if operation == "delete" {
				err = manager.DeleteByPrefix(t.Context(), prefix)
			} else {
				err = manager.RefreshByKey(t.Context(), prefix)
			}
			if err != nil {
				t.Fatal(err)
			}
			for _, key := range expired {
				if server.Exists(key) {
					t.Errorf("stale key %q", key)
				}
			}
			for _, key := range other {
				if !server.Exists(key) {
					t.Errorf("removed unrelated key %q", key)
				}
			}
		})
	}
}

// TestManagerPrefixScanIsolatesTaggedNamespace 验证普通前缀的外层花括号不会吞掉另一命名空间的 hash tag。
func TestManagerPrefixScanIsolatesTaggedNamespace(t *testing.T) {
	for _, operation := range []string{"delete", "replace"} {
		t.Run(operation, func(t *testing.T) {
			server := runStandaloneRedis(t)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = client.Close() })
			// 装饰 Store 必须仍收到原调用，且透传上下文后与直接使用 RedisStore 有相同边界。
			store := &deletePatternCountingStore{RedisStore: NewRedisStore(client)}
			manager, err := newTestManager(store, []Target{{
				Key: "items:", Loader: func(context.Context, LoadParams) ([]Entry, error) { return nil, nil },
			}}, WithPrefixKeyIndex(false))
			if err != nil {
				t.Fatal(err)
			}
			other, err := NewManager(store, []Target{{Key: "value"}}, WithKeyPrefix("{tc:items:foo}:"))
			if err != nil {
				t.Fatal(err)
			}
			// 两组业务 key 互不包含，但两组占位都以 tcm:empty:{tc:items: 开头。
			key := other.Items()[0].Key
			keep := []string{other.emptyKey(key), other.emptyCollectionKey(key), other.fieldsEmptyKey(key),
				other.rebuildResultKey(key), other.fieldsRebuildResultKey(key, []string{"name"})}
			for _, marker := range keep {
				if err := client.Set(t.Context(), marker, "foreign", time.Minute).Err(); err != nil {
					t.Fatal(err)
				}
			}
			if operation == "delete" {
				err = manager.DeleteByPrefix(t.Context(), "tc:items:")
				if store.deletePatternCalls.Load() != 11 {
					t.Errorf("expected 11 guarded scans through Store, got %d", store.deletePatternCalls.Load())
				}
			} else {
				err = manager.RefreshByKey(t.Context(), "tc:items:")
			}
			if err != nil {
				t.Fatal(err)
			}
			for _, marker := range keep {
				if value, err := client.Get(t.Context(), marker).Result(); err != nil || value != "foreign" {
					t.Errorf("foreign marker %q = %q, %v", marker, value, err)
				}
			}
			// 直接调用底层 Store 仍按明确的 glob 删除，不继承 Manager 的命名空间。
			guards := acquireTestLockGuard(t, store, "raw-scan")
			deleted, err := store.DeletePatternGuarded(t.Context(), "tcm:empty:{tc:items:*", 10, guards)
			if err != nil || deleted != 1 {
				t.Errorf("raw DeletePatternGuarded() = %d, %v, want 1", deleted, err)
			}
		})
	}
}

// TestPrefixScanContextOnlyFiltersGeneratedPatterns 验证装饰器复用上下文时，额外的底层 glob 仍按原语义删除。
func TestPrefixScanContextOnlyFiltersGeneratedPatterns(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	store := NewRedisStore(client)
	guards := acquireTestLockGuard(t, store, "scan-pattern-scope")
	const (
		own     = "tcm:empty:{tc:items:1}"
		foreign = "tcm:empty:{tc:items:foo}:value"
		extra   = "tcm:empty:{other:foo}:value"
	)
	if err := client.MSet(t.Context(), own, "own", foreign, "foreign", extra, "extra").Err(); err != nil {
		t.Fatal(err)
	}
	// 模拟 Store 取出原模式后复用入参切片，作用域快照须保持不变。
	scanCtx, patterns := prefixScan(t.Context(), "tc:items:")
	ctx, cancel := context.WithCancel(scanCtx)
	defer cancel()
	scoped := patterns[1]
	patterns[1] = "tcm:empty:{other:*"
	deleted, err := store.DeletePatternGuarded(ctx, scoped, 10, guards)
	if err != nil || deleted != 1 || server.Exists(own) || !server.Exists(foreign) {
		t.Fatalf("scoped deletion = %d, %v, own=%t, foreign=%t", deleted, err, server.Exists(own), server.Exists(foreign))
	}
	// 另一个模式没有参与 Manager 清理，即使用同一个派生 context，也不套用原命名空间的过滤。
	deleted, err = store.DeletePatternGuarded(ctx, patterns[1], 10, guards)
	if err != nil || deleted != 1 || server.Exists(extra) || !server.Exists(foreign) {
		t.Fatalf("raw deletion = %d, %v, extra=%t, foreign=%t", deleted, err, server.Exists(extra), server.Exists(foreign))
	}
}

// TestManagerTaggedPrefixPreservesWrappedResult 验证显式 tag 的扫描不会把普通成员的字段摘要当成业务前缀。
func TestManagerTaggedPrefixPreservesWrappedResult(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	fields := []string{"name"}
	logical := fieldsID(fields) + ":"
	manager, err := newTestManager(NewRedisStore(client), []Target{{Key: logical}}, WithKeyPrefix("{tc:items:foo}:"), WithPrefixKeyIndex(false))
	if err != nil {
		t.Fatal(err)
	}
	prefix := manager.Items()[0].Key
	keep := manager.fieldsRebuildResultKey("tc:items:foo", fields)
	remove := manager.fieldsRebuildResultKey(prefix+"member", fields)
	for _, key := range []string{keep, remove} {
		if err := client.Set(t.Context(), key, "owner", time.Minute).Err(); err != nil {
			t.Fatal(err)
		}
	}
	if err := manager.DeleteByPrefix(t.Context(), prefix); err != nil {
		t.Fatal(err)
	}
	if !server.Exists(keep) || server.Exists(remove) {
		t.Fatalf("foreign marker exists=%t, own marker exists=%t", server.Exists(keep), server.Exists(remove))
	}
}

// TestManagerDeleteByPrefixUsesPrefixIndex 验证前缀全量刷新建立索引后，DeleteByPrefix 可绕开全库 SCAN。
func TestManagerDeleteByPrefixUsesPrefixIndex(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	store := &deletePatternCountingStore{RedisStore: NewRedisStore(client)}
	manager, err := newTestManager(store, []Target{{
		Index: "indexed",
		Title: "索引前缀缓存",
		Key:   "indexed:",
		Type:  TypeString,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			return []Entry{
				{Key: defaultPhysicalKey("indexed:1"), Type: TypeString, Value: "one"},
				{Key: defaultPhysicalKey("indexed:2"), Type: TypeString, Value: "two"},
			}, nil
		},
	}}, WithPrefixKeyIndexTTL(time.Hour))
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	if err := manager.RefreshByKey(ctx, defaultPhysicalKey("indexed:")); err != nil {
		t.Fatalf("RefreshByKey(indexed:) error = %v", err)
	}
	// ready 只说明全量重建已完成；快删还要验证 manifest、active 和各分片证据。
	target := manager.prefixTargetsM[defaultPhysicalKey("indexed:")]
	indexKey := manager.prefixIndexKey(target)
	readyKey := manager.prefixIndexReadyKey(target)
	if exists := client.Exists(ctx, readyKey).Val(); exists != 1 {
		t.Fatalf("prefix index ready exists = %d, want 1", exists)
	}
	if ok := testPrefixIndexContains(ctx, client, indexKey, defaultPhysicalKey("indexed:1")); !ok {
		t.Fatalf("index missing indexed:1 member")
	}
	store.deletePatternCalls.Store(0)
	if err := manager.DeleteByPrefix(ctx, defaultPhysicalKey("indexed:")); err != nil {
		t.Fatalf("DeleteByPrefix(indexed:) error = %v", err)
	}
	if got := store.deletePatternCalls.Load(); got != 0 {
		t.Fatalf("DeletePattern calls = %d, want 0 when prefix index is ready", got)
	}
	if exists := client.Exists(ctx, defaultPhysicalKey("indexed:1"), defaultPhysicalKey("indexed:2")).Val(); exists != 0 {
		t.Fatalf("indexed business keys exist = %d, want 0", exists)
	}
	if exists := client.Exists(ctx, indexKey, readyKey).Val(); exists != 2 {
		t.Fatalf("safe superset index/ready exists = %d, want 2", exists)
	}
}

// TestManagerDeleteByPrefixFallsBackScanWithoutReadyIndex 验证索引未可信时仍降级全库 SCAN。
func TestManagerDeleteByPrefixFallsBackScanWithoutReadyIndex(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	store := &deletePatternCountingStore{RedisStore: NewRedisStore(client)}
	manager, err := newTestManager(store, []Target{{Index: "fallback", Key: "fallback:", Type: TypeString}})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	if err := client.Set(ctx, defaultPhysicalKey("fallback:stale"), "old", 0).Err(); err != nil {
		t.Fatalf("Set(fallback:stale) error = %v", err)
	}
	if err := manager.DeleteByPrefix(ctx, defaultPhysicalKey("fallback:")); err != nil {
		t.Fatalf("DeleteByPrefix(fallback:) error = %v", err)
	}
	if got := store.deletePatternCalls.Load(); got == 0 {
		t.Fatalf("DeletePattern calls = 0, want scan fallback for non-ready index")
	}
	if exists := client.Exists(ctx, defaultPhysicalKey("fallback:stale")).Val(); exists != 0 {
		t.Fatalf("fallback:stale exists = %d, want 0", exists)
	}
}

// TestManagerDeleteByPrefixFallsBackWhenReadyIndexMissing 验证 ready 标记残留但索引集合缺失时会降级 SCAN，避免漏删业务 key。
func TestManagerDeleteByPrefixFallsBackWhenReadyIndexMissing(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	store := &deletePatternCountingStore{RedisStore: NewRedisStore(client)}
	manager, err := newTestManager(store, []Target{{Index: "fallback-missing", Key: "fallback-missing:", Type: TypeString}})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	target := manager.prefixTargetsM[defaultPhysicalKey("fallback-missing:")]
	readyKey := manager.prefixIndexReadyKey(target)
	if err := client.Set(ctx, defaultPhysicalKey("fallback-missing:stale"), "old", 0).Err(); err != nil {
		t.Fatalf("Set(fallback-missing:stale) error = %v", err)
	}
	// 只保留完成标记，模拟索引入口已过期；不能据此跳过旧业务值的扫描。
	if err := client.Set(ctx, readyKey, "ready", time.Hour).Err(); err != nil {
		t.Fatalf("Set(%s) error = %v", readyKey, err)
	}
	if err := manager.DeleteByPrefix(ctx, defaultPhysicalKey("fallback-missing:")); err != nil {
		t.Fatalf("DeleteByPrefix(fallback-missing:) error = %v", err)
	}
	if got := store.deletePatternCalls.Load(); got == 0 {
		t.Fatalf("DeletePattern calls = 0, want scan fallback when ready exists but index is missing")
	}
	if exists := client.Exists(ctx, defaultPhysicalKey("fallback-missing:stale"), readyKey).Val(); exists != 0 {
		t.Fatalf("fallback-missing stale/ready exists = %d, want 0", exists)
	}
}

// TestManagerDeleteByPrefixCanDisableScanFallback 验证生产可关闭索引未就绪时的全库 SCAN 降级。
func TestManagerDeleteByPrefixCanDisableScanFallback(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	store := &deletePatternCountingStore{RedisStore: NewRedisStore(client)}
	metrics := &recordingMetrics{}
	logger := &recordingLogger{}
	manager, err := newTestManager(
		store,
		[]Target{{Index: "no-scan", Key: "no-scan:", Type: TypeString}},
		WithScanFallback(false),
		WithMetrics(metrics),
		WithLogger(logger),
	)
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	if err := client.Set(ctx, defaultPhysicalKey("no-scan:stale"), "old", 0).Err(); err != nil {
		t.Fatalf("Set(no-scan:stale) error = %v", err)
	}
	err = manager.DeleteByPrefix(ctx, defaultPhysicalKey("no-scan:"))
	if !errors.Is(err, ErrScanFallbackDisabled) {
		t.Fatalf("DeleteByPrefix(no-scan:) error = %v, want ErrScanFallbackDisabled", err)
	}
	if got := store.deletePatternCalls.Load(); got != 0 {
		t.Fatalf("DeletePattern calls = %d, want 0 when scan fallback disabled", got)
	}
	if got := metrics.scanFallback.Load(); got != 0 {
		t.Fatalf("scanFallback metric = %d, want 0 when fallback is rejected", got)
	}
	if logger.contains("event=\"prefix_scan_fallback\"") {
		t.Fatalf("unexpected prefix scan fallback log, logs=%v", logger.messages())
	}
	if exists := client.Exists(ctx, defaultPhysicalKey("no-scan:stale")).Val(); exists != 1 {
		t.Fatalf("no-scan:stale exists = %d, want 1 after disabled scan fallback", exists)
	}
}

// TestManagerDeleteByKeyKeepsPrefixIndexSuperset 验证精确删除保留安全超集成员，避免旧 owner 误删新索引。
func TestManagerDeleteByKeyKeepsPrefixIndexSuperset(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	manager, err := newTestManager(NewRedisStore(client), []Target{{
		Index: "remove-index",
		Title: "删除索引成员缓存",
		Key:   "remove-index:",
		Type:  TypeString,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			return []Entry{{Key: params.Key, Type: TypeString, Value: "ok"}}, nil
		},
	}}, WithPrefixKeyIndexTTL(time.Hour))
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	if err := manager.RefreshByKey(ctx, defaultPhysicalKey("remove-index:1")); err != nil {
		t.Fatalf("RefreshByKey(remove-index:1) error = %v", err)
	}
	target := manager.prefixTargetsM[defaultPhysicalKey("remove-index:")]
	indexKey := manager.prefixIndexKey(target)
	if ok := testPrefixIndexContains(ctx, client, indexKey, defaultPhysicalKey("remove-index:1")); !ok {
		t.Fatalf("index missing remove-index:1 before DeleteByKey")
	}
	if err := manager.DeleteByKey(ctx, defaultPhysicalKey("remove-index:1")); err != nil {
		t.Fatalf("DeleteByKey(remove-index:1) error = %v", err)
	}
	if ok := testPrefixIndexContains(ctx, client, indexKey, defaultPhysicalKey("remove-index:1")); !ok {
		t.Fatalf("safe superset should retain remove-index:1 after DeleteByKey")
	}
}

// TestManagerRefreshUsesApplyMutation 验证刷新通过 StoreMutation 写入业务值并登记索引。
func TestManagerRefreshUsesApplyMutation(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	store := &mutationCountingStore{RedisStore: NewRedisStore(client)}
	manager, err := newTestManager(store, []Target{{
		Index: "mutation",
		Title: "合并写入缓存",
		Key:   "mutation:",
		Type:  TypeString,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			return []Entry{{Key: params.Key, Type: TypeString, Value: "ok"}}, nil
		},
	}}, WithPrefixKeyIndexTTL(time.Hour))
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	if err := manager.RefreshByKey(ctx, defaultPhysicalKey("mutation:1")); err != nil {
		t.Fatalf("RefreshByKey(mutation:1) error = %v", err)
	}
	if got := store.mutationCalls.Load(); got == 0 {
		t.Fatalf("mutation calls = 0, want ApplyMutation fast path")
	}
	if got := client.Get(ctx, defaultPhysicalKey("mutation:1")).Val(); got != "ok" {
		t.Fatalf("mutation:1 value = %q, want ok", got)
	}
	target := manager.prefixTargetsM[defaultPhysicalKey("mutation:")]
	if ok := testPrefixIndexContains(ctx, client, manager.prefixIndexKey(target), defaultPhysicalKey("mutation:1")); !ok {
		t.Fatalf("prefix index missing mutation:1 after refresh")
	}
}

// TestManagerDefaultKeyPrefix 验证默认命名空间隔离和物理 key 写删权限。
func TestManagerDefaultKeyPrefix(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	// 裸逻辑 key 应保持不存在，只有物理 key 可以落库。
	physicalKey := defaultKeyPrefix + "ns:1"
	// 被拒绝的逻辑 key 刷新不得进入 Loader。
	var loaderCalls atomic.Int64
	manager, err := NewManager(NewRedisStore(client), []Target{
		{
			Index:    "ns",
			Title:    "默认命名空间缓存",
			Key:      "ns:",
			KeyTitle: "ns:{id}",
			Type:     TypeString,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				loaderCalls.Add(1)
				if params.Key != physicalKey {
					return loaderFailure(t, "loader params key = %q, want %q", params.Key, physicalKey)
				}
				if len(params.KeyParts) != 1 || params.KeyParts[0] != "1" {
					return loaderFailure(t, "loader key parts = %#v, want [1]", params.KeyParts)
				}
				return []Entry{{Key: params.Key, Type: TypeString, Value: "ok"}}, nil
			},
		},
	})
	if err != nil {
		t.Fatalf("NewManager() error = %v", err)
	}
	if err := manager.RefreshByKey(ctx, "ns:1"); !errors.Is(err, ErrKeyPrefixRequired) {
		t.Fatalf("RefreshByKey(ns:1) error = %v, want ErrKeyPrefixRequired", err)
	}
	if got := loaderCalls.Load(); got != 0 {
		t.Fatalf("loader calls after logical refresh = %d, want 0", got)
	}
	if err := manager.RefreshByKeys(ctx, []string{physicalKey, physicalKey}); err != nil {
		t.Fatalf("RefreshByKeys(physicalKey) error = %v", err)
	}
	if got := loaderCalls.Load(); got != 1 {
		t.Fatalf("loader calls = %d, want 1 after physical dedupe", got)
	}
	if got := client.Get(ctx, physicalKey).Val(); got != "ok" {
		t.Fatalf("%s value = %q, want ok", physicalKey, got)
	}
	if exists := client.Exists(ctx, "ns:1").Val(); exists != 0 {
		t.Fatalf("logical key exists = %d, want 0", exists)
	}
	var value string
	result, err := manager.GetState(ctx, "ns:1", &value)
	if err != nil {
		t.Fatalf("GetState(ns:1) error = %v", err)
	}
	if result.State != LookupStateHit || value != "ok" {
		t.Fatalf("GetState(ns:1) = %+v value=%q, want hit ok", result, value)
	}
	if err := manager.DeleteByKey(ctx, "ns:1"); !errors.Is(err, ErrKeyPrefixRequired) {
		t.Fatalf("DeleteByKey(ns:1) error = %v, want ErrKeyPrefixRequired", err)
	}
	if exists := client.Exists(ctx, physicalKey).Val(); exists != 1 {
		t.Fatalf("physical key exists after logical delete = %d, want 1", exists)
	}
	if err := manager.DeleteByKey(ctx, physicalKey); err != nil {
		t.Fatalf("DeleteByKey(physicalKey) error = %v", err)
	}
	if exists := client.Exists(ctx, physicalKey).Val(); exists != 0 {
		t.Fatalf("physical key exists after delete = %d, want 0", exists)
	}
}

// TestManagerRejectsUnsafeKeyPrefix 验证构造期会拒绝空前缀和危险前缀。
func TestManagerRejectsUnsafeKeyPrefix(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	_, err := NewManager(
		NewRedisStore(client),
		[]Target{{Index: "strict", Key: "strict:", Type: TypeString}},
		WithKeyPrefix(""),
	)
	if !errors.Is(err, ErrInvalidKeyPrefix) {
		t.Fatalf("NewManager(empty prefix) error = %v, want ErrInvalidKeyPrefix", err)
	}
	_, err = NewManager(
		NewRedisStore(client),
		[]Target{{Index: "strict", Key: "strict:", Type: TypeString}},
		WithKeyPrefix("bad * prefix:"),
	)
	if !errors.Is(err, ErrInvalidKeyPrefix) {
		t.Fatalf("NewManager(wildcard prefix) error = %v, want ErrInvalidKeyPrefix", err)
	}
	_, err = NewManager(
		NewRedisStore(client),
		[]Target{{Index: "strict", Key: "strict:", Type: TypeString}},
		WithKeyPrefix("app"),
	)
	if !errors.Is(err, ErrInvalidKeyPrefix) {
		t.Fatalf("NewManager(prefix without delimiter) error = %v, want ErrInvalidKeyPrefix", err)
	}
	for _, prefix := range []string{"tcm", "tcm:", "tcm:business:"} {
		_, err = NewManager(
			NewRedisStore(client),
			[]Target{{Index: "strict", Key: "strict:", Type: TypeString}},
			WithKeyPrefix(prefix),
		)
		if !errors.Is(err, ErrInvalidKeyPrefix) {
			t.Fatalf("NewManager(reserved prefix %q) error = %v, want ErrInvalidKeyPrefix", prefix, err)
		}
	}
}

// TestManagerLogKeyRedaction 验证 key、前缀、锁名及错误中的业务数据都被脱敏。
func TestManagerLogKeyRedaction(t *testing.T) {
	logger := &recordingLogger{}
	manager, err := NewManager(
		&batchReadStore{},
		nil,
		WithLogger(logger),
		WithLogKeyRedaction(true),
	)
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	manager.logger.Infof("%s", manager.eventMessage("redact", "user", "user:secret:42", "prefix", "user:secret:", "lock_name", "user:secret:42"))
	manager.logger.Warnf("%s", manager.eventMessage("redact_error", "user", "user:secret:99", "err", errors.Errorf("缓存key[user:secret:99]写入失败")))
	logs := strings.Join(logger.messages(), "\n")
	if strings.Contains(logs, "user:secret") {
		t.Fatalf("redacted logs contain raw key, logs=%v", logger.messages())
	}
	if !strings.Contains(logs, "sha1:") {
		t.Fatalf("redacted logs missing hash marker, logs=%v", logger.messages())
	}
}

// TestManagerUnprefixedLoadThroughReadOnly 验证未带指定前缀的 key 只允许查询，不会在 miss 时触发回源写入。
func TestManagerUnprefixedLoadThroughReadOnly(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	physicalHitKey := defaultKeyPrefix + "readonly:hit"
	if err := client.Set(ctx, physicalHitKey, "cached", 0).Err(); err != nil {
		t.Fatalf("Set(%s) error = %v", physicalHitKey, err)
	}
	var loaderCalls atomic.Int64
	manager, err := NewManager(NewRedisStore(client), []Target{
		{
			Index:            "readonly",
			Title:            "只读逻辑 key",
			Key:              "readonly:",
			Type:             TypeString,
			AllowEmptyMarker: true,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				loaderCalls.Add(1)
				return []Entry{{Key: params.Key, Type: TypeString, Value: "fresh"}}, nil
			},
		},
	})
	if err != nil {
		t.Fatalf("NewManager() error = %v", err)
	}
	var value string
	result, err := manager.LoadThrough(ctx, "readonly:hit", &value, nil)
	if err != nil {
		t.Fatalf("LoadThrough(readonly:hit) error = %v", err)
	}
	if result.State != LookupStateHit || result.Refreshed || value != "cached" {
		t.Fatalf("LoadThrough(readonly:hit) = %+v value=%q, want readonly hit cached", result, value)
	}
	result, err = manager.LoadThrough(ctx, "readonly:miss", &value, nil)
	if err != nil {
		t.Fatalf("LoadThrough(readonly:miss) error = %v", err)
	}
	if result.State != LookupStateMiss || result.Refreshed {
		t.Fatalf("LoadThrough(readonly:miss) = %+v, want readonly miss without refresh", result)
	}
	if got := loaderCalls.Load(); got != 0 {
		t.Fatalf("loader calls = %d, want 0 for unprefixed read-through miss", got)
	}
	if exists := client.Exists(ctx, defaultKeyPrefix+"readonly:miss", manager.emptyKey(defaultKeyPrefix+"readonly:miss")).Val(); exists != 0 {
		t.Fatalf("readonly miss related keys exists = %d, want 0", exists)
	}
}

// TestManagerDefaultPrefixIsolatesBareKeyAndTreatsMarkerFieldAsData 验证命名空间隔离和普通 Hash 字段语义。
func TestManagerDefaultPrefixIsolatesBareKeyAndTreatsMarkerFieldAsData(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	manager, err := NewManager(NewRedisStore(client), []Target{
		{
			Index:            "namespace",
			Title:            "命名空间隔离缓存",
			Key:              "namespace:",
			Type:             TypeHash,
			AllowEmptyMarker: true,
		},
	})
	if err != nil {
		t.Fatalf("NewManager() error = %v", err)
	}
	if err := client.HSet(ctx, "namespace:1", "name", "bare").Err(); err != nil {
		t.Fatalf("HSet(namespace:1) error = %v", err)
	}
	result, err := manager.GetState(ctx, "namespace:1", &map[string]string{})
	if err != nil {
		t.Fatalf("GetState(namespace:1) error = %v", err)
	}
	if result.State != LookupStateMiss {
		t.Fatalf("GetState(namespace:1) state = %s, want miss for bare key", result.State)
	}
	physicalKey := defaultKeyPrefix + "namespace:2"
	if err := client.HSet(ctx, physicalKey, "value", DefaultEmptyMarker).Err(); err != nil {
		t.Fatalf("HSet(%s) error = %v", physicalKey, err)
	}
	value := map[string]string{}
	result, err = manager.GetState(ctx, "namespace:2", &value)
	if err != nil {
		t.Fatalf("GetState(namespace:2) error = %v", err)
	}
	if result.State != LookupStateHit || value["value"] != DefaultEmptyMarker {
		t.Fatalf("GetState(namespace:2) = %+v value=%#v, want hit with literal marker field", result, value)
	}
}

// TestManagerLiteralEmptyMarkerCanBeBusinessValue 验证真实业务值等于空值占位字符串时不会被误判为空值命中。
func TestManagerLiteralEmptyMarkerCanBeBusinessValue(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index: "literal",
			Title: "真实占位符值缓存",
			Key:   "literal:",
			Type:  TypeString,
		},
		{
			Index:            "hidden-literal",
			Title:            "隐藏空值真实占位符",
			Key:              "hidden-literal:",
			Type:             TypeString,
			AllowEmptyMarker: true,
		},
	})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	if err := client.Set(ctx, defaultPhysicalKey("literal:1"), DefaultEmptyMarker, 0).Err(); err != nil {
		t.Fatalf("Set(literal:1) error = %v", err)
	}
	if err := client.Set(ctx, defaultPhysicalKey("hidden-literal:1"), DefaultEmptyMarker, 0).Err(); err != nil {
		t.Fatalf("Set(hidden-literal:1) error = %v", err)
	}
	var literal string
	result, err := manager.GetState(ctx, "literal:1", &literal)
	if err != nil {
		t.Fatalf("GetState(literal:1) error = %v", err)
	}
	if result.State != LookupStateHit || literal != DefaultEmptyMarker {
		t.Fatalf("literal result=%+v value=%q, want hit literal marker", result, literal)
	}
	var hiddenLiteral string
	result, err = manager.GetState(ctx, "hidden-literal:1", &hiddenLiteral)
	if err != nil {
		t.Fatalf("GetState(hidden-literal:1) error = %v", err)
	}
	if result.State != LookupStateHit || hiddenLiteral != DefaultEmptyMarker {
		t.Fatalf("hidden literal result=%+v value=%q, want hit literal marker", result, hiddenLiteral)
	}
}

// TestManagerCustomKeyPrefix 验证业务可通过 WithKeyPrefix 设置项目级 Redis 命名空间，并避免落到默认前缀下。
func TestManagerCustomKeyPrefix(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	// customPrefix 表示业务项目自定义的 Redis 命名空间，用于验证默认前缀可被外部覆盖。
	customPrefix := "app:cache:"
	manager, err := NewManager(NewRedisStore(client), []Target{
		{
			Index: "custom-user",
			Title: "自定义前缀用户缓存",
			Key:   "user:",
			Type:  TypeString,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				return []Entry{{Key: params.Key, Type: TypeString, Value: "custom"}}, nil
			},
		},
	}, WithKeyPrefix(customPrefix), WithScanFallback(true))
	if err != nil {
		t.Fatalf("NewManager() error = %v", err)
	}
	if err := manager.RefreshByKey(ctx, "user:9"); !errors.Is(err, ErrKeyPrefixRequired) {
		t.Fatalf("RefreshByKey(user:9) error = %v, want ErrKeyPrefixRequired", err)
	}
	if err := manager.RefreshByKey(ctx, customPrefix+"user:9"); err != nil {
		t.Fatalf("RefreshByKey(custom prefixed user:9) error = %v", err)
	}
	if got := client.Get(ctx, customPrefix+"user:9").Val(); got != "custom" {
		t.Fatalf("custom prefixed value = %q, want custom", got)
	}
	if exists := client.Exists(ctx, defaultKeyPrefix+"user:9").Val(); exists != 0 {
		t.Fatalf("default prefixed key exists = %d, want 0", exists)
	}
	if err := manager.DeleteByPrefix(ctx, "user:"); !errors.Is(err, ErrKeyPrefixRequired) {
		t.Fatalf("DeleteByPrefix(user:) error = %v, want ErrKeyPrefixRequired", err)
	}
	if err := manager.DeleteByPrefix(ctx, customPrefix+"user:"); err != nil {
		t.Fatalf("DeleteByPrefix(custom prefixed user:) error = %v", err)
	}
	if exists := client.Exists(ctx, customPrefix+"user:9").Val(); exists != 0 {
		t.Fatalf("custom prefixed key exists after delete = %d, want 0", exists)
	}
}

// TestManagerRejectsPrefixedLogicalTarget 验证 Target.Key 与 KeyTitle 不再接受预拼项目级前缀。
func TestManagerRejectsPrefixedLogicalTarget(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	for _, target := range []Target{
		{Index: "prefixed-key", Key: "app:user:", Type: TypeString},
		{Index: "prefixed-title", Key: "user:", KeyTitle: "app:user:{id}", Type: TypeString},
	} {
		if _, err := NewManager(NewRedisStore(client), []Target{target}, WithKeyPrefix("app:")); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("NewManager(%s) error = %v, want ErrInvalidConfig", target.Index, err)
		}
	}
}

// TestRedisStoreDeletePatternIncremental 验证 DeletePattern 使用小批次 SCAN 与 UNLINK 完成增量删除。
func TestRedisStoreDeletePatternIncremental(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	// key 数量超过 SCAN 提示和 UNLINK 分块大小，验证多批删除及相邻前缀保留。
	store := NewRedisStore(client, WithUnlinkChunkSize(4))
	keys := make([]string, 0, 25)
	for index := 0; index < 25; index++ {
		key := fmt.Sprintf("scan-fast:%02d", index)
		keys = append(keys, key)
		if err := client.Set(ctx, key, "value", 0).Err(); err != nil {
			t.Fatalf("Set(%s) error = %v", key, err)
		}
	}
	if err := client.Set(ctx, "scan-slow:keep", "value", 0).Err(); err != nil {
		t.Fatalf("Set(scan-slow:keep) error = %v", err)
	}
	if store.unlinkChunkSize != 4 {
		t.Fatalf("store unlink chunk size = %d, want 4", store.unlinkChunkSize)
	}
	deleted, err := store.deletePattern(ctx, "scan-fast:*", 5)
	if err != nil {
		t.Fatalf("DeletePattern(scan-fast:*) error = %v", err)
	}
	if deleted != int64(len(keys)) {
		t.Fatalf("deleted = %d, want %d", deleted, len(keys))
	}
	if exists := client.Exists(ctx, keys...).Val(); exists != 0 {
		t.Fatalf("scan-fast keys exists = %d, want 0", exists)
	}
	if exists := client.Exists(ctx, "scan-slow:keep").Val(); exists != 1 {
		t.Fatalf("scan-slow:keep exists = %d, want 1", exists)
	}
}

// TestRedisStorePrefixIndexMethods 验证 RedisStore 可按安全超集索引删除真实 key 并保留索引证据。
func TestRedisStorePrefixIndexMethods(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	store := NewRedisStore(client, WithUnlinkChunkSize(2))
	indexKey := "tcm:pidx:test"
	guards := acquireTestLockGuard(t, store, indexKey)
	if err := client.MSet(ctx, "indexed-store:1", "one", "indexed-store:2", "two", "indexed-store:keep", "keep").Err(); err != nil {
		t.Fatalf("MSet indexed-store keys error = %v", err)
	}
	if err := store.ApplyMutation(ctx, StoreMutation{
		Guards:   guards,
		AddIndex: []PrefixIndexMutation{{IndexKey: indexKey, TTL: time.Hour, Keys: []string{"indexed-store:1", "indexed-store:2", ""}}},
	}); err != nil {
		t.Fatalf("ApplyMutation(index) error = %v", err)
	}
	if err := store.commitPrefixIndex(ctx, indexKey, time.Hour, guards); err != nil {
		t.Fatalf("commitPrefixIndex() error = %v", err)
	}
	deleted, err := store.DeletePrefixIndexKeys(ctx, indexKey, 1, guards)
	if err != nil {
		t.Fatalf("DeletePrefixIndexKeys() error = %v", err)
	}
	if deleted != 2 {
		t.Fatalf("deleted = %d, want 2", deleted)
	}
	if exists := client.Exists(ctx, "indexed-store:1", "indexed-store:2").Val(); exists != 0 {
		t.Fatalf("indexed store business keys exist = %d, want 0", exists)
	}
	if exists := client.Exists(ctx, indexKey).Val(); exists != 1 {
		t.Fatalf("safe superset index exists = %d, want 1", exists)
	}
	if exists := client.Exists(ctx, "indexed-store:keep").Val(); exists != 1 {
		t.Fatalf("indexed-store:keep exists = %d, want 1", exists)
	}
}

// TestRedisStoreApplyMutation 验证 RedisStore 在共同 guard 下完成删除、写入和索引维护。
func TestRedisStoreApplyMutation(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	store := NewRedisStore(client, WithUnlinkChunkSize(2))
	indexKey := "tcm:pidx:mutation"
	guards := acquireTestLockGuard(t, store, indexKey)
	if err := client.MSet(ctx, "mutation:old", "old", "mutation:stale", "stale").Err(); err != nil {
		t.Fatalf("MSet old keys error = %v", err)
	}
	if err := store.ApplyMutation(ctx, StoreMutation{
		Guards:   guards,
		AddIndex: []PrefixIndexMutation{{IndexKey: indexKey, TTL: time.Hour, Keys: []string{"mutation:old", "mutation:stale"}}},
	}); err != nil {
		t.Fatalf("ApplyMutation(initial index) error = %v", err)
	}
	mutation := StoreMutation{
		Guards:       guards,
		DeleteKeys:   []string{"mutation:old"},
		WriteEntries: []Entry{{Key: "mutation:new", Type: TypeString, Value: "new", TTL: time.Hour}},
		AddIndex:     []PrefixIndexMutation{{IndexKey: indexKey, TTL: time.Hour, Keys: []string{"mutation:new"}}},
	}
	if err := store.ApplyMutation(ctx, mutation); err != nil {
		t.Fatalf("ApplyMutation() error = %v", err)
	}
	if exists := client.Exists(ctx, "mutation:old").Val(); exists != 0 {
		t.Fatalf("mutation:old exists = %d, want 0", exists)
	}
	if got := client.Get(ctx, "mutation:new").Val(); got != "new" {
		t.Fatalf("mutation:new = %q, want new", got)
	}
	if ok := testPrefixIndexContains(ctx, client, indexKey, "mutation:new"); !ok {
		t.Fatalf("index missing mutation:new")
	}
	if ok := testPrefixIndexContains(ctx, client, indexKey, "mutation:old"); !ok {
		t.Fatalf("safe superset should retain mutation:old")
	}
	if ok := testPrefixIndexContains(ctx, client, indexKey, "mutation:stale"); !ok {
		t.Fatalf("index should keep unrelated mutation:stale member")
	}
}

// TestRedisStoreApplyMutationRejectsOverlap 验证合并变更在写入前拒绝危险重叠。
func TestRedisStoreApplyMutationRejectsOverlap(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	store := NewRedisStore(client)
	mutation := StoreMutation{
		DeleteKeys:   []string{"mutation:overlap"},
		WriteEntries: []Entry{{Key: "mutation:overlap", Type: TypeString, Value: "new"}},
	}
	if err := client.Set(ctx, "mutation:overlap", "old", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := store.ApplyMutation(ctx, mutation); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("ApplyMutation() error = %v, want ErrInvalidConfig", err)
	}
	if value := client.Get(ctx, "mutation:overlap").Val(); value != "old" {
		t.Fatalf("rejected overlap value = %q, want old", value)
	}
}

// TestRedisStoreApplyMutationPrevalidatesWriteEntries 验证合并变更会在删除旧 key 前校验写入项，避免局部失败导致旧缓存丢失。
func TestRedisStoreApplyMutationPrevalidatesWriteEntries(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	store := NewRedisStore(client)
	indexKey := "tcm:pidx:prevalidate"
	if err := client.Set(ctx, "prevalidate:old", "old", 0).Err(); err != nil {
		t.Fatalf("Set(prevalidate:old) error = %v", err)
	}
	if err := store.addPrefixIndexKeys(ctx, indexKey, time.Hour, "prevalidate:old"); err != nil {
		t.Fatalf("seed historical prefix index error = %v", err)
	}
	err := store.ApplyMutation(ctx, StoreMutation{
		DeleteKeys:   []string{"prevalidate:old"},
		WriteEntries: []Entry{{Key: "prevalidate:new", Type: CacheType("stream"), Value: "bad"}},
	})
	if err == nil {
		t.Fatalf("ApplyMutation() error = nil, want unsupported type")
	}
	if got := client.Get(ctx, "prevalidate:old").Val(); got != "old" {
		t.Fatalf("prevalidate:old = %q, want old after failed preflight", got)
	}
	if ok := testPrefixIndexContains(ctx, client, indexKey, "prevalidate:old"); !ok {
		t.Fatalf("index missing prevalidate:old after failed preflight")
	}
	if exists := client.Exists(ctx, "prevalidate:new").Val(); exists != 0 {
		t.Fatalf("prevalidate:new exists = %d, want 0", exists)
	}
}

// TestRedisStoreCollectionLimitsAndReadPage 验证集合全量读写可限流，分页读取仍可小步读取大集合。
func TestRedisStoreCollectionLimitsAndReadPage(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	store := NewRedisStore(client, WithMaxCollectionReadCount(2), WithMaxCollectionWriteCount(2))
	err := store.write(ctx, Entry{Key: "limit:list", Type: TypeList, Value: []string{"a", "b", "c"}})
	if !errors.Is(err, ErrCollectionTooLarge) {
		t.Fatalf("Write oversized list error = %v, want ErrCollectionTooLarge", err)
	}
	if exists := client.Exists(ctx, "limit:list").Val(); exists != 0 {
		t.Fatalf("limit:list exists = %d, want 0 after rejected write", exists)
	}
	if err := client.RPush(ctx, "limit:list", "a", "b", "c").Err(); err != nil {
		t.Fatalf("RPush(limit:list) error = %v", err)
	}
	if _, err := store.Read(ctx, "limit:list", TypeList); !errors.Is(err, ErrCollectionTooLarge) {
		t.Fatalf("Read oversized list error = %v, want ErrCollectionTooLarge", err)
	}
	page, err := store.ReadPage(ctx, "limit:list", TypeList, ReadPageOptions{Start: 0, Count: 2})
	if err != nil {
		t.Fatalf("ReadPage(limit:list) error = %v", err)
	}
	values, ok := page.Value.([]string)
	if !ok || len(values) != 2 || values[0] != "a" || values[1] != "b" {
		t.Fatalf("ReadPage(limit:list) = %#v, want first two values", page.Value)
	}
	if err := client.HSet(ctx, "limit:hash", "name", "alpha", "age", "18").Err(); err != nil {
		t.Fatalf("HSet(limit:hash) error = %v", err)
	}
	hashPage, err := store.ReadPage(ctx, "limit:hash", TypeHash, ReadPageOptions{Fields: []string{"age"}})
	if err != nil {
		t.Fatalf("ReadPage(limit:hash fields) error = %v", err)
	}
	hashValues, ok := hashPage.Value.(map[string]string)
	if !ok || len(hashValues) != 1 || hashValues["age"] != "18" {
		t.Fatalf("ReadPage(limit:hash fields) = %#v, want age=18", hashPage.Value)
	}
}

// TestRedisStoreOverwriteFlag 验证 Overwrite=false 时保留旧数据并执行增量写入。
func TestRedisStoreOverwriteFlag(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	store := NewRedisStore(client)
	if err := store.write(ctx, Entry{Key: "merge:hash", Type: TypeHash, Value: map[string]any{"a": "1"}}); err != nil {
		t.Fatalf("Write initial hash error = %v", err)
	}
	if err := store.write(ctx, Entry{Key: "merge:hash", Type: TypeHash, Value: map[string]any{"b": "2"}, Overwrite: Bool(false)}); err != nil {
		t.Fatalf("Write merge hash error = %v", err)
	}
	if got := client.HGetAll(ctx, "merge:hash").Val(); len(got) != 2 || got["a"] != "1" || got["b"] != "2" {
		t.Fatalf("merged hash = %#v, want a+b", got)
	}
	if err := store.write(ctx, Entry{Key: "merge:hash", Type: TypeHash, Value: map[string]any{"c": "3"}}); err != nil {
		t.Fatalf("Write overwrite hash error = %v", err)
	}
	if got := client.HGetAll(ctx, "merge:hash").Val(); len(got) != 1 || got["c"] != "3" {
		t.Fatalf("overwritten hash = %#v, want only c", got)
	}
}

// TestRedisStoreCollectionOverwriteUsesAtomicScript 验证集合结构默认覆盖写通过单条 Lua 脚本完成。
func TestRedisStoreCollectionOverwriteUsesAtomicScript(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	recorder := &pipelineCommandRecorder{}
	client.AddHook(recorder)
	store := NewRedisStore(client)
	if err := store.write(ctx, Entry{Key: "atomic:hash", Type: TypeHash, Value: map[string]any{"a": "1"}, TTL: time.Minute}); err != nil {
		t.Fatalf("Write(atomic hash) error = %v", err)
	}
	names := recorder.pipelineNames()
	if len(names) != 1 || names[0] != "eval" {
		t.Fatalf("pipeline commands = %#v, want single eval", names)
	}
	if got := client.HGet(ctx, "atomic:hash", "a").Val(); got != "1" {
		t.Fatalf("atomic:hash a = %q, want 1", got)
	}
	if ttl := client.TTL(ctx, "atomic:hash").Val(); ttl <= 0 {
		t.Fatalf("atomic:hash ttl = %v, want positive ttl", ttl)
	}
}

// TestTablecacheMetaKeysUseClusterHashTags 验证内部元信息 key 遵循 Redis Cluster 同槽 tag 规范。
func TestTablecacheMetaKeysUseClusterHashTags(t *testing.T) {
	if got := redisClusterHashTag("user:1"); got != "user:1" {
		t.Fatalf("redisClusterHashTag(user:1) = %q, want user:1", got)
	}
	if got := redisClusterHashTag("user:{42}:profile"); got != "42" {
		t.Fatalf("redisClusterHashTag(user:{42}:profile) = %q, want 42", got)
	}
	if hasRedisClusterHashTag("user:1") {
		t.Fatalf("hasRedisClusterHashTag(user:1) = true, want false")
	}
	if !hasRedisClusterHashTag("user:{42}:profile") {
		t.Fatalf("hasRedisClusterHashTag(user:{42}:profile) = false, want true")
	}
	manager, err := newTestManager(NewRedisStore(redis.NewClient(&redis.Options{Addr: runStandaloneRedis(t).Addr()})), []Target{
		{Index: "user", Key: "user:", Type: TypeString, Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) { return nil, nil }},
	})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	for _, metaKey := range []string{
		manager.lockKey("user:1"),
		manager.emptyKey("user:1"),
		manager.emptyCollectionKey("user:1"),
		manager.rebuildResultKey("user:1"),
		manager.prefixEpochKey("user:"),
	} {
		if !strings.Contains(metaKey, "{") || !strings.Contains(metaKey, "}") {
			t.Fatalf("meta key %q missing cluster hash tag", metaKey)
		}
	}
	if got := manager.emptyKey("user:1"); got != "tcm:empty:{user:1}" {
		t.Fatalf("emptyKey(user:1) = %q, want compact tagged meta key", got)
	}
	if got := manager.lockKey("user:{42}:profile"); got != "tcm:rebuild:lock:user:{42}:profile" {
		t.Fatalf("lockKey(user:{42}:profile) = %q, want existing tag reused", got)
	}
	// 普通前缀每种元信息先扫描外层包裹布局，再扫描成员自带 tag 的布局。
	_, patterns := prefixScan(t.Context(), "user:")
	if len(patterns) != 11 || patterns[0] != "user:*" {
		t.Fatalf("prefixScan(user:) = %q, want 11 patterns starting with user:*", patterns)
	}
	if patterns[1] != "tcm:empty:{user:*" || patterns[2] != "tcm:empty:user:*" {
		t.Fatalf("prefixScan(user:) = %q, want business, wrapped, direct patterns", patterns)
	}
	// 固定 tag 不生成外层包裹布局，非 UTF-8 字节和字面星号在业务与元信息模式中必须一致。
	_, patterns = prefixScan(t.Context(), "user:{42}:\xff*:")
	if len(patterns) != 6 || patterns[0] != "user:{42}:\xff\\*:*" || patterns[1] != "tcm:empty:user:{42}:\xff\\*:*" {
		t.Fatalf("tagged prefix scan = %q, want 6 byte-preserving patterns", patterns)
	}
}

// TestPrefixIndexKeysPreserveManifestAndSeparateChildren 验证 manifest 名称不变，带 tag 的子角色保留完整父 key 并显式分隔。
func TestPrefixIndexKeysPreserveManifestAndSeparateChildren(t *testing.T) {
	manager := &Manager{}
	legacyIndexKeysToken := "index" + ":keys"
	legacyIndexReadyToken := "index" + ":ready"
	for _, item := range []struct {
		name      string
		target    Target
		indexKey  string
		readyKey  string
		activeKey string
	}{
		{
			name:      "plain",
			target:    Target{Key: "user:"},
			indexKey:  "tcm:pidx:user:",
			readyKey:  "tcm:pidx_ready:user:",
			activeKey: "tcm:pidx:active:{tcm:pidx:user:}",
		},
		{
			name:      "hash tag",
			target:    Target{Key: "tc:{all}:user:"},
			indexKey:  "tcm:pidx:tc:{all}:user:",
			readyKey:  "tcm:pidx_ready:tc:{all}:user:",
			activeKey: "tcm:pidx:tc:{all}:user::pidx:v2:active",
		},
	} {
		indexKey := manager.prefixIndexKey(item.target)
		readyKey := manager.prefixIndexReadyKey(item.target)
		activeKey := prefixIndexActiveKey(indexKey)
		for label, key := range map[string]string{"index": indexKey, "ready": readyKey, "active": activeKey} {
			if strings.Contains(key, legacyIndexKeysToken) || strings.Contains(key, legacyIndexReadyToken) {
				t.Fatalf("%s %s key = %q, want compact pidx name", item.name, label, key)
			}
		}
		if indexKey != item.indexKey || readyKey != item.readyKey || activeKey != item.activeKey {
			t.Fatalf("%s keys = %q,%q,%q, want %q,%q,%q", item.name, indexKey, readyKey, activeKey, item.indexKey, item.readyKey, item.activeKey)
		}
	}
	if shardKey := prefixIndexShardKey("tcm:pidx:user:", 7); !strings.HasPrefix(shardKey, "tcm:pidx:") {
		t.Fatalf("shard key = %q, want compact pidx shard key", shardKey)
	}
	if shardKey := prefixIndexShardKey("tcm:pidx:tc:{all}:user:", 7); shardKey != "tcm:pidx:tc:{all}:user::pidx:v2:s:07" {
		t.Fatalf("tagged shard key = %q, want an unambiguous child of the complete index key", shardKey)
	}
}

// TestManagerRefreshByKeys 验证批量刷新会去重并刷新每个有效 key。
func TestManagerRefreshByKeys(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	var loaderCalls atomic.Int64
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index: "multi",
			Title: "批量缓存",
			Key:   "multi:",
			Type:  TypeString,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				loaderCalls.Add(1)
				return []Entry{{Key: params.Key, Type: TypeString, Value: params.Key}}, nil
			},
		},
	})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	if err := manager.RefreshByKeys(ctx, []string{defaultPhysicalKey("multi:1"), defaultPhysicalKey("multi:1"), "", defaultPhysicalKey("multi:2")}); err != nil {
		t.Fatalf("RefreshByKeys() error = %v", err)
	}
	if got := loaderCalls.Load(); got != 2 {
		t.Fatalf("loader calls = %d, want 2", got)
	}
	if got := client.Get(ctx, defaultPhysicalKey("multi:2")).Val(); got != defaultPhysicalKey("multi:2") {
		t.Fatalf("multi:2 = %q, want multi:2", got)
	}
}

// TestManagerWaitRebuiltByResultMarker 验证空结果刷新也能通过重建结果元信息通知等待方完成。
func TestManagerWaitRebuiltByResultMarker(t *testing.T) {
	target := Target{Index: "result", Title: "结果元信息缓存", Key: "result", Type: TypeString}
	checkWaitForResultMarker(t, target, 15*time.Millisecond, WithWait(5*time.Millisecond, 20), WithRebuildResultTTL(time.Minute))
}

// TestManagerWaitRebuiltByOwnerResultMarker 验证锁释放失败时等待方可通过同 owner 的完成标记判定刷新已完成。
func TestManagerWaitRebuiltByOwnerResultMarker(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index: "owner-result",
			Title: "owner完成标记缓存",
			Key:   "owner-result",
			Type:  TypeString,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				return loaderFailure(t, "等待已有锁时不应执行加载器")
			},
		},
	}, WithWait(2*time.Millisecond, 2), WithRebuildResultTTL(time.Minute))
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	// 保持锁不释放，分别验证其它 owner 和当前 owner 的完成标记。
	lockKey := manager.lockKey(defaultPhysicalKey("owner-result"))
	resultKey := manager.rebuildResultKey(defaultPhysicalKey("owner-result"))
	if err := client.Set(ctx, lockKey, "owner-1", time.Minute).Err(); err != nil {
		t.Fatalf("Set(lockKey) error = %v", err)
	}
	if err := client.Set(ctx, resultKey, "stale-owner", time.Minute).Err(); err != nil {
		t.Fatalf("Set(stale resultKey) error = %v", err)
	}
	err = manager.RefreshByKey(ctx, defaultPhysicalKey("owner-result"))
	if !errors.Is(err, ErrWaitRebuildTimeout) {
		t.Fatalf("RefreshByKey(owner-result stale marker) error = %v, want ErrWaitRebuildTimeout", err)
	}
	if err := client.Set(ctx, resultKey, "owner-1", time.Minute).Err(); err != nil {
		t.Fatalf("Set(owner resultKey) error = %v", err)
	}
	if err := manager.RefreshByKey(ctx, defaultPhysicalKey("owner-result")); err != nil {
		t.Fatalf("RefreshByKey(owner-result owner marker) error = %v, want nil", err)
	}
}

// TestManagerWaitRebuildIgnoresStaleKeyAndResultMarker 验证等待其它实例刷新时不会把旧业务 key 或旧完成标记误判为本轮成功。
func TestManagerWaitRebuildIgnoresStaleKeyAndResultMarker(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	store := NewRedisStore(client)
	waiterStore := &lockContentionStore{RedisStore: store, contended: make(chan struct{})}
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	var ownerReleased atomic.Bool
	manager1, err := newTestManager(store, []Target{
		{
			Index: "stale-wait",
			Title: "旧值等待缓存",
			Key:   "stale-wait:",
			Type:  TypeString,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				started <- struct{}{}
				select {
				case <-release:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				return nil, errors.Errorf("mock owner refresh failed")
			},
		},
	}, WithWait(5*time.Millisecond, 100), WithRebuildResultTTL(time.Minute))
	if err != nil {
		t.Fatalf("newTestManager(manager1) error = %v", err)
	}
	manager2, err := newTestManager(waiterStore, []Target{
		{
			Index: "stale-wait",
			Title: "旧值等待缓存",
			Key:   "stale-wait:",
			Type:  TypeString,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				if !ownerReleased.Load() {
					return nil, errors.Errorf("waiter acquired loader before owner released")
				}
				return []Entry{{Key: params.Key, Type: TypeString, Value: "fresh"}}, nil
			},
		},
	}, WithWait(5*time.Millisecond, 100), WithRebuildResultTTL(time.Minute))
	if err != nil {
		t.Fatalf("newTestManager(manager2) error = %v", err)
	}
	waiterStore.lockKey = manager1.lockKey(defaultPhysicalKey("stale-wait:1"))
	if err := client.Set(ctx, defaultPhysicalKey("stale-wait:1"), "old", 0).Err(); err != nil {
		t.Fatalf("Set(stale-wait:1) error = %v", err)
	}
	if err := client.Set(ctx, manager1.rebuildResultKey(defaultPhysicalKey("stale-wait:1")), "stale-done", time.Minute).Err(); err != nil {
		t.Fatalf("Set(stale result marker) error = %v", err)
	}
	firstErr := make(chan error, 1)
	go func() {
		firstErr <- manager1.RefreshByKey(ctx, defaultPhysicalKey("stale-wait:1"))
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("owner did not enter Loader")
	}
	secondErr := make(chan error, 1)
	go func() {
		secondErr <- manager2.RefreshByKey(ctx, defaultPhysicalKey("stale-wait:1"))
	}()
	// waiter 已观察到正在回源的 owner 后才允许其失败，旧值和旧标记都不能替代该 owner 的完成结果。
	select {
	case <-waiterStore.contended:
	case <-ctx.Done():
		t.Fatal("waiter did not observe the in-flight refresh owner")
	}
	ownerReleased.Store(true)
	close(release)
	select {
	case err := <-firstErr:
		if err == nil {
			t.Fatal("first RefreshByKey error = nil, want owner loader failure")
		}
	case <-ctx.Done():
		t.Fatal("failed owner did not return")
	}
	select {
	case err := <-secondErr:
		if err != nil {
			t.Fatalf("second RefreshByKey error = %v, want retry success", err)
		}
	case <-ctx.Done():
		t.Fatal("waiter did not finish its retry")
	}
	if got := client.Get(ctx, defaultPhysicalKey("stale-wait:1")).Val(); got != "fresh" {
		t.Fatalf("stale-wait:1 value = %q, want fresh", got)
	}
}

// TestManagerFieldsWaiterDoesNotAcceptDifferentFieldsMarker 验证不同 fields 局部刷新不会互相复用完成标记。
func TestManagerFieldsWaiterDoesNotAcceptDifferentFieldsMarker(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	store := NewRedisStore(client)
	waiterStore := &lockContentionStore{RedisStore: store, contended: make(chan struct{})}
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	manager1, err := newTestManager(store, []Target{
		{
			Index: "fields-wait",
			Title: "字段等待缓存",
			Key:   "fields-wait:",
			Type:  TypeHash,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				started <- struct{}{}
				select {
				case <-release:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				return []Entry{{Key: params.Key, Type: TypeHash, Value: map[string]any{"name": "alpha"}}}, nil
			},
		},
	}, WithWait(5*time.Millisecond, 100), WithRebuildResultTTL(time.Minute))
	if err != nil {
		t.Fatalf("newTestManager(manager1) error = %v", err)
	}
	manager2, err := newTestManager(waiterStore, []Target{
		{
			Index: "fields-wait",
			Title: "字段等待缓存",
			Key:   "fields-wait:",
			Type:  TypeHash,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				return []Entry{{Key: params.Key, Type: TypeHash, Value: map[string]any{"status": "enabled"}}}, nil
			},
		},
	}, WithWait(5*time.Millisecond, 100), WithRebuildResultTTL(time.Minute))
	if err != nil {
		t.Fatalf("newTestManager(manager2) error = %v", err)
	}
	waiterStore.lockKey = manager1.lockKey(defaultPhysicalKey("fields-wait:1"))
	if err := client.Set(ctx, manager1.rebuildResultKey(defaultPhysicalKey("fields-wait:1")), "old-full", time.Minute).Err(); err != nil {
		t.Fatalf("Set(old full result marker) error = %v", err)
	}
	firstErr := make(chan error, 1)
	go func() {
		firstErr <- manager1.RefreshByKey(ctx, defaultPhysicalKey("fields-wait:1"), "name")
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("first fields Loader did not start")
	}
	secondErr := make(chan error, 1)
	go func() {
		secondErr <- manager2.RefreshByKey(ctx, defaultPhysicalKey("fields-wait:1"), "status")
	}()
	// 不同 fields 的请求实际竞争同一成员锁后再发布 name 结果，status 仍必须独立回源。
	select {
	case <-waiterStore.contended:
	case <-ctx.Done():
		t.Fatal("second fields request did not contend for the first refresh")
	}
	close(release)
	select {
	case err := <-firstErr:
		if err != nil {
			t.Fatalf("first fields RefreshByKey error = %v", err)
		}
	case <-ctx.Done():
		t.Fatal("first fields refresh did not finish")
	}
	select {
	case err := <-secondErr:
		if err != nil {
			t.Fatalf("second fields RefreshByKey error = %v", err)
		}
	case <-ctx.Done():
		t.Fatal("second fields refresh did not finish")
	}
	if got := client.HGet(ctx, defaultPhysicalKey("fields-wait:1"), "status").Val(); got != "enabled" {
		t.Fatalf("fields-wait:1 status = %q, want enabled", got)
	}
}

// TestManagerHiddenEmptyMarker 验证默认隐藏空值占位不会污染业务 key，但仍能被 Get 识别。
func TestManagerHiddenEmptyMarker(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index:            "hidden",
			Title:            "隐藏空值缓存",
			Key:              "hidden:",
			Type:             TypeString,
			AllowEmptyMarker: true,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				return nil, errors.Tag(ErrNotFound)
			},
		},
	})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	if err := manager.RefreshByKey(ctx, defaultPhysicalKey("hidden:1")); err != nil {
		t.Fatalf("RefreshByKey(hidden:1) error = %v", err)
	}
	if exists := client.Exists(ctx, defaultPhysicalKey("hidden:1")).Val(); exists != 0 {
		t.Fatalf("hidden:1 exists = %d, want 0", exists)
	}
	if got := client.Get(ctx, manager.emptyKey(defaultPhysicalKey("hidden:1"))).Val(); got != DefaultEmptyMarker {
		t.Fatalf("hidden empty marker = %q, want %q", got, DefaultEmptyMarker)
	}
	var value string
	ok, err := manager.Get(ctx, "hidden:1", &value)
	if err != nil {
		t.Fatalf("Get(hidden:1) error = %v", err)
	}
	if ok {
		t.Fatalf("Get(hidden:1) ok = true, want false")
	}
}

// TestManagerGetState 验证状态化读取可以区分命中、未命中和空值占位。
func TestManagerGetState(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index: "state",
			Title: "状态缓存",
			Key:   "state:",
			Type:  TypeString,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				if len(params.KeyParts) == 0 {
					return nil, errors.Tag(ErrNotFound)
				}
				switch params.KeyParts[0] {
				case "1":
					return []Entry{{Key: params.Key, Type: TypeString, Value: "alpha"}}, nil
				case "2":
					return nil, errors.Tag(ErrNotFound)
				default:
					return nil, nil
				}
			},
			AllowEmptyMarker: true,
		},
	})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	if err := manager.RefreshByKey(ctx, defaultPhysicalKey("state:1")); err != nil {
		t.Fatalf("RefreshByKey(state:1) error = %v", err)
	}
	if err := manager.RefreshByKey(ctx, defaultPhysicalKey("state:2")); err != nil {
		t.Fatalf("RefreshByKey(state:2) error = %v", err)
	}
	var value string
	result, err := manager.GetState(ctx, "state:1", &value)
	if err != nil {
		t.Fatalf("GetState(state:1) error = %v", err)
	}
	if result.State != LookupStateHit || value != "alpha" {
		t.Fatalf("GetState(state:1) = %+v value=%q, want hit alpha", result, value)
	}
	result, err = manager.GetState(ctx, "state:2", &value)
	if err != nil {
		t.Fatalf("GetState(state:2) error = %v", err)
	}
	if result.State != LookupStateEmpty {
		t.Fatalf("GetState(state:2) = %+v, want empty", result)
	}
	result, err = manager.GetState(ctx, "state:3", &value)
	if err != nil {
		t.Fatalf("GetState(state:3) error = %v", err)
	}
	if result.State != LookupStateMiss {
		t.Fatalf("GetState(state:3) = %+v, want miss", result)
	}
}

// TestManagerGetOrRefreshAfterExpiry 验证旧完成标记仍在时，业务值或负缓存到期都能重新回源。
func TestManagerGetOrRefreshAfterExpiry(t *testing.T) {
	for _, first := range []LookupState{LookupStateHit, LookupStateEmpty} {
		t.Run(string(first), func(t *testing.T) {
			server := runStandaloneRedis(t)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = client.Close() })
			var calls atomic.Int64
			manager, err := newTestManager(NewRedisStore(client, WithDefaultJitterRatio(0)), []Target{{
				Index: "renew", Key: "renew", Type: TypeString, AllowEmptyMarker: true,
				TTL: time.Second, EmptyTTL: time.Second,
				Loader: func(_ context.Context, params LoadParams) ([]Entry, error) {
					if calls.Add(1) == 1 && first == LookupStateEmpty {
						return nil, ErrNotFound
					}
					return []Entry{{Key: params.Key, Value: fmt.Sprint(calls.Load())}}, nil
				},
			}})
			if err != nil {
				t.Fatal(err)
			}
			const key = "tc:renew"
			var value string
			result, err := manager.GetOrRefresh(t.Context(), key, &value)
			if err != nil || !result.Refreshed || result.State != first {
				t.Fatalf("first lookup = %+v, %v", result, err)
			}
			server.FastForward(2 * time.Second)
			if !server.Exists(manager.refreshResultKey(key, nil, refreshOptions{missTriggered: true})) {
				t.Fatal("expected a surviving completion marker")
			}
			result, err = manager.GetOrRefresh(t.Context(), key, &value)
			if err != nil || !result.Refreshed || result.State != LookupStateHit || value != "2" || calls.Load() != 2 {
				t.Fatalf("second lookup = %+v, %v, value %q, calls %d", result, err, value, calls.Load())
			}
		})
	}
}

// TestManagerGetOrRefreshHitAndEmpty 验证 GetOrRefresh 对命中和空值占位不会重复刷新。
func TestManagerGetOrRefreshHitAndEmpty(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	var loaderCalls atomic.Int64
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index: "load",
			Title: "读取即刷新缓存",
			Key:   "load:",
			Type:  TypeString,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				loaderCalls.Add(1)
				if len(params.KeyParts) == 0 {
					return nil, errors.Tag(ErrNotFound)
				}
				switch params.KeyParts[0] {
				case "1":
					return []Entry{{Key: params.Key, Type: TypeString, Value: "alpha"}}, nil
				case "2":
					return nil, errors.Tag(ErrNotFound)
				default:
					return nil, nil
				}
			},
			AllowEmptyMarker: true,
		},
	})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	var value string
	result, err := manager.GetOrRefresh(ctx, defaultPhysicalKey("load:1"), &value)
	if err != nil {
		t.Fatalf("GetOrRefresh(load:1) error = %v", err)
	}
	if result.State != LookupStateHit || !result.Refreshed || value != "alpha" {
		t.Fatalf("GetOrRefresh(load:1) = %+v value=%q, want refreshed hit alpha", result, value)
	}
	if got := loaderCalls.Load(); got != 1 {
		t.Fatalf("loader calls after load:1 = %d, want 1", got)
	}
	result, err = manager.GetOrRefresh(ctx, defaultPhysicalKey("load:1"), &value)
	if err != nil {
		t.Fatalf("GetOrRefresh(load:1) second error = %v", err)
	}
	if result.State != LookupStateHit || result.Refreshed {
		t.Fatalf("GetOrRefresh(load:1) second = %+v, want direct hit", result)
	}
	if got := loaderCalls.Load(); got != 1 {
		t.Fatalf("loader calls after second load:1 = %d, want 1", got)
	}
	result, err = manager.GetOrRefresh(ctx, defaultPhysicalKey("load:2"), &value)
	if err != nil {
		t.Fatalf("GetOrRefresh(load:2) error = %v", err)
	}
	if result.State != LookupStateEmpty || !result.Refreshed {
		t.Fatalf("GetOrRefresh(load:2) = %+v, want refreshed empty", result)
	}
	if got := loaderCalls.Load(); got != 2 {
		t.Fatalf("loader calls after load:2 = %d, want 2", got)
	}
	result, err = manager.GetOrRefresh(ctx, defaultPhysicalKey("load:2"), &value)
	if err != nil {
		t.Fatalf("GetOrRefresh(load:2) second error = %v", err)
	}
	if result.State != LookupStateEmpty || result.Refreshed {
		t.Fatalf("GetOrRefresh(load:2) second = %+v, want direct empty", result)
	}
	if got := loaderCalls.Load(); got != 2 {
		t.Fatalf("loader calls after second load:2 = %d, want 2", got)
	}
}

// TestManagerGetOrRefreshWithLoaderAndLoadThrough 验证显式 Loader 的读穿接口可以直接完成回源、回填与返回。
func TestManagerGetOrRefreshWithLoaderAndLoadThrough(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	var loaderCalls atomic.Int64
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index:            "through",
			Title:            "读穿缓存",
			Key:              "through:",
			Type:             TypeString,
			AllowEmptyMarker: true,
		},
	})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	loader := func(ctx context.Context, params LoadParams) ([]Entry, error) {
		loaderCalls.Add(1)
		if len(params.KeyParts) == 0 {
			return nil, errors.Tag(ErrNotFound)
		}
		switch params.KeyParts[0] {
		case "1":
			return []Entry{{Key: params.Key, Type: TypeString, Value: "alpha"}}, nil
		case "2":
			return nil, errors.Tag(ErrNotFound)
		default:
			return nil, nil
		}
	}
	var value string
	result, err := manager.GetOrRefreshWithLoader(ctx, defaultPhysicalKey("through:1"), &value, loader)
	if err != nil {
		t.Fatalf("GetOrRefreshWithLoader(through:1) error = %v", err)
	}
	if result.State != LookupStateHit || !result.Refreshed || value != "alpha" {
		t.Fatalf("GetOrRefreshWithLoader(through:1) = %+v value=%q, want refreshed hit alpha", result, value)
	}
	result, err = manager.LoadThrough(ctx, defaultPhysicalKey("through:2"), &value, loader)
	if err != nil {
		t.Fatalf("LoadThrough(through:2) error = %v", err)
	}
	if result.State != LookupStateEmpty || !result.Refreshed {
		t.Fatalf("LoadThrough(through:2) = %+v, want refreshed empty", result)
	}
	if got := loaderCalls.Load(); got != 2 {
		t.Fatalf("loader calls = %d, want 2", got)
	}
}

// TestManagerLoadThroughWithOptions 验证完整读穿配置可以透传 fields 并临时覆盖 Loader。
func TestManagerLoadThroughWithOptions(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index: "detail",
			Title: "明细缓存",
			Key:   "detail:",
			Type:  TypeHash,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				return loaderFailure(t, "传入临时 Loader 后不应走 Target.Loader")
			},
		},
	})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	var loaderFields []string
	var value map[string]string
	result, err := manager.LoadThroughWithOptions(ctx, defaultPhysicalKey("detail:1"), &value, LoadThroughOptions{
		Fields: []string{" name ", "", "status"},
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			loaderFields = append(loaderFields, params.Fields...)
			return []Entry{{
				Key:  params.Key,
				Type: TypeHash,
				Value: map[string]any{
					"name":   "alpha",
					"status": "enabled",
				},
			}}, nil
		},
	})
	if err != nil {
		t.Fatalf("LoadThroughWithOptions(detail:1) error = %v", err)
	}
	if result.State != LookupStateHit || !result.Refreshed {
		t.Fatalf("LoadThroughWithOptions(detail:1) = %+v, want refreshed hit", result)
	}
	if len(loaderFields) != 2 || loaderFields[0] != "name" || loaderFields[1] != "status" {
		t.Fatalf("loader fields = %#v, want [name status]", loaderFields)
	}
	if value["name"] != "alpha" || value["status"] != "enabled" {
		t.Fatalf("value = %#v, want name/status", value)
	}
}

// TestManagerLoadThroughWithOptionsDisableEmptyMarker 验证单次读穿可关闭空值占位写入。
func TestManagerLoadThroughWithOptionsDisableEmptyMarker(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index:            "empty",
			Title:            "空值缓存",
			Key:              "empty:",
			Type:             TypeString,
			AllowEmptyMarker: true,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				return nil, errors.Tag(ErrNotFound)
			},
		},
	})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	var value string
	result, err := manager.LoadThroughWithOptions(ctx, defaultPhysicalKey("empty:1"), &value, LoadThroughOptions{
		AllowEmptyMarker: Bool(false),
	})
	if err != nil {
		t.Fatalf("LoadThroughWithOptions(empty:1) error = %v", err)
	}
	if result.State != LookupStateMiss || !result.Refreshed {
		t.Fatalf("LoadThroughWithOptions(empty:1) = %+v, want refreshed miss", result)
	}
	if exists := client.Exists(ctx, defaultPhysicalKey("empty:1"), manager.emptyKey(defaultPhysicalKey("empty:1"))).Val(); exists != 0 {
		t.Fatalf("empty:1 related keys exists = %d, want 0", exists)
	}
}

// TestManagerLoadThroughWithOptionsLoaderTimeout 验证单次读穿可覆盖回源超时时间。
func TestManagerLoadThroughWithOptionsLoaderTimeout(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index: "timeout-through",
			Title: "读穿超时缓存",
			Key:   "timeout-through:",
			Type:  TypeString,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				<-ctx.Done()
				return nil, errors.Tag(ctx.Err())
			},
		},
	})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	var value string
	_, err = manager.LoadThroughWithOptions(ctx, defaultPhysicalKey("timeout-through:1"), &value, LoadThroughOptions{
		LoaderTimeout: 20 * time.Millisecond,
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("LoadThroughWithOptions(timeout-through:1) error = %v, want context deadline exceeded", err)
	}
}

// TestManagerLoadThroughWithOptionsIgnoreCancel 验证单次读穿可忽略调用方取消并完成回源与回读。
func TestManagerLoadThroughWithOptionsIgnoreCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index: "cancel-through",
			Title: "忽略取消读穿缓存",
			Key:   "cancel-through:",
			Type:  TypeString,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				cancel()
				select {
				case <-ctx.Done():
					return nil, errors.Tag(ctx.Err())
				case <-time.After(20 * time.Millisecond):
				}
				return []Entry{{Key: params.Key, Type: TypeString, Value: "ok"}}, nil
			},
		},
	})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	var value string
	result, err := manager.LoadThroughWithOptions(ctx, defaultPhysicalKey("cancel-through:1"), &value, LoadThroughOptions{
		ContextPolicy: RebuildPolicy(RebuildContextIgnoreCancel),
	})
	if err != nil {
		t.Fatalf("LoadThroughWithOptions(cancel-through:1) error = %v", err)
	}
	if result.State != LookupStateHit || !result.Refreshed || value != "ok" {
		t.Fatalf("LoadThroughWithOptions(cancel-through:1) = %+v value=%q, want refreshed hit ok", result, value)
	}
}

// TestManagerLoadThroughBatch 验证批量读穿会逐项返回结果且单条失败不影响其它条目。
func TestManagerLoadThroughBatch(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	var loaderCalls atomic.Int64
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index:            "batch-load",
			Title:            "批量读穿缓存",
			Key:              "batch-load:",
			Type:             TypeString,
			AllowEmptyMarker: true,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				loaderCalls.Add(1)
				if len(params.KeyParts) == 0 {
					return nil, errors.Tag(ErrNotFound)
				}
				switch params.KeyParts[0] {
				case "1":
					return []Entry{{Key: params.Key, Type: TypeString, Value: "alpha"}}, nil
				case "2":
					return nil, errors.Tag(ErrNotFound)
				default:
					return nil, nil
				}
			},
		},
	})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	var value1 string
	var value2 string
	var value3 string
	results := manager.LoadThroughBatch(ctx, []LoadThroughItem{
		{Key: defaultPhysicalKey("batch-load:1"), Dest: &value1},
		{Key: defaultPhysicalKey("batch-load:2"), Dest: &value2},
		{Key: defaultPhysicalKey("other:1"), Dest: &value3},
	})
	if len(results) != 3 {
		t.Fatalf("LoadThroughBatch() results len = %d, want 3", len(results))
	}
	if results[0].Error != nil || results[0].LookupResult.State != LookupStateHit || !results[0].LookupResult.Refreshed || value1 != "alpha" {
		t.Fatalf("results[0] = %+v value1=%q, want refreshed hit alpha", results[0], value1)
	}
	if results[1].Error != nil || results[1].LookupResult.State != LookupStateEmpty || !results[1].LookupResult.Refreshed {
		t.Fatalf("results[1] = %+v, want refreshed empty", results[1])
	}
	if !errors.Is(results[2].Error, ErrTargetNotFound) {
		t.Fatalf("results[2].Error = %v, want ErrTargetNotFound", results[2].Error)
	}
	if got := loaderCalls.Load(); got != 2 {
		t.Fatalf("loader calls = %d, want 2", got)
	}
}

// TestManagerLoadThroughBatchWithSummary 验证批量读穿汇总信息和聚合错误符合预期。
func TestManagerLoadThroughBatchWithSummary(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index:            "batch-summary",
			Title:            "批量汇总缓存",
			Key:              "batch-summary:",
			Type:             TypeString,
			AllowEmptyMarker: true,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				switch params.Key {
				case defaultPhysicalKey("batch-summary:1"):
					return []Entry{{Key: params.Key, Type: TypeString, Value: "ok"}}, nil
				case defaultPhysicalKey("batch-summary:2"):
					return nil, errors.Tag(ErrNotFound)
				default:
					return nil, nil
				}
			},
		},
	})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	var value1 string
	var value2 string
	results, summary, err := manager.LoadThroughBatchWithSummary(ctx, []LoadThroughItem{
		{Key: defaultPhysicalKey("batch-summary:1"), Dest: &value1},
		{Key: defaultPhysicalKey("batch-summary:2"), Dest: &value2},
		{Key: defaultPhysicalKey("other:1")},
	})
	if len(results) != 3 {
		t.Fatalf("LoadThroughBatchWithSummary() results len = %d, want 3", len(results))
	}
	batchErr := &LoadThroughBatchError{}
	if !errors.As(err, &batchErr) {
		t.Fatalf("LoadThroughBatchWithSummary() error = %v, want LoadThroughBatchError", err)
	}
	if summary.Total != 3 || summary.Success != 2 || summary.Failed != 1 {
		t.Fatalf("summary = %+v, want total=3 success=2 failed=1", summary)
	}
	if summary.Hit != 1 || summary.Empty != 1 || summary.Miss != 0 || summary.Refreshed != 2 {
		t.Fatalf("summary = %+v, want hit=1 empty=1 miss=0 refreshed=2", summary)
	}
	if len(summary.FailedKeys) != 1 || summary.FailedKeys[0] != defaultPhysicalKey("other:1") {
		t.Fatalf("summary failed keys = %#v, want other:1", summary.FailedKeys)
	}
}

// TestManagerRefreshByKeysWithSummary 验证批量刷新可返回逐项结果、汇总信息和聚合错误。
func TestManagerRefreshByKeysWithSummary(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	metrics := &recordingMetrics{}
	logger := &recordingLogger{}
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index: "refresh-summary",
			Title: "刷新汇总缓存",
			Key:   "refresh-summary:",
			Type:  TypeString,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				return []Entry{{Key: params.Key, Type: TypeString, Value: "ok"}}, nil
			},
		},
	}, WithMetrics(metrics), WithLogger(logger))
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	results, summary, err := manager.RefreshByKeysWithSummary(ctx, []string{
		defaultPhysicalKey("refresh-summary:1"),
		defaultPhysicalKey("refresh-summary:1"),
		defaultPhysicalKey("other:1"),
	})
	if len(results) != 2 {
		t.Fatalf("results len = %d, want 2", len(results))
	}
	batchErr := &RefreshBatchError{}
	if !errors.As(err, &batchErr) {
		t.Fatalf("RefreshByKeysWithSummary() error = %v, want RefreshBatchError", err)
	}
	if summary.Total != 2 || summary.Success != 1 || summary.Failed != 1 {
		t.Fatalf("summary = %+v, want total=2 success=1 failed=1", summary)
	}
	if len(summary.FailedKeys) != 1 || summary.FailedKeys[0] != defaultPhysicalKey("other:1") {
		t.Fatalf("summary failed keys = %#v, want other:1", summary.FailedKeys)
	}
	if got := client.Get(ctx, defaultPhysicalKey("refresh-summary:1")).Val(); got != "ok" {
		t.Fatalf("refresh-summary:1 value = %q, want ok", got)
	}
	if got := metrics.refreshBatchCount.Load(); got != 1 {
		t.Fatalf("refreshBatchCount = %d, want 1", got)
	}
	if got := metrics.refreshBatchSuccess.Load(); got != 1 {
		t.Fatalf("refreshBatchSuccess = %d, want 1", got)
	}
	if got := metrics.refreshBatchFailed.Load(); got != 1 {
		t.Fatalf("refreshBatchFailed = %d, want 1", got)
	}
	if !logger.contains("event=\"refresh_batch_done\"") {
		t.Fatalf("refresh batch done log not found, logs=%v", logger.messages())
	}
}

// TestSummarizeLoadThroughBatchResults 验证批量读穿结果汇总函数可正确统计状态。
func TestSummarizeLoadThroughBatchResults(t *testing.T) {
	summary := SummarizeLoadThroughBatchResults([]LoadThroughBatchResult{
		{Key: "demo:1", LookupResult: LookupResult{State: LookupStateHit, Refreshed: true}},
		{Key: "demo:2", LookupResult: LookupResult{State: LookupStateMiss}},
		{Key: "demo:3", LookupResult: LookupResult{State: LookupStateEmpty, Refreshed: true}},
		{Key: "demo:4", Error: ErrTargetNotFound},
	})
	if summary.Total != 4 || summary.Success != 3 || summary.Failed != 1 {
		t.Fatalf("summary = %+v, want total=4 success=3 failed=1", summary)
	}
	if summary.Hit != 1 || summary.Miss != 1 || summary.Empty != 1 || summary.Refreshed != 2 {
		t.Fatalf("summary = %+v, want hit=1 miss=1 empty=1 refreshed=2", summary)
	}
	if !summary.HasError() {
		t.Fatalf("summary.HasError() = false, want true")
	}
	if len(summary.FailedKeys) != 1 || summary.FailedKeys[0] != "demo:4" {
		t.Fatalf("summary failed keys = %#v, want demo:4", summary.FailedKeys)
	}
}

// TestManagerLoadThroughBatchWithBatchOptions 验证批次级默认参数会生效，且条目级参数优先覆盖。
func TestManagerLoadThroughBatchWithBatchOptions(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index:            "batch-options",
			Title:            "批次配置缓存",
			Key:              "batch-options:",
			Type:             TypeHash,
			AllowEmptyMarker: true,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				switch params.Key {
				case defaultPhysicalKey("batch-options:1"):
					if len(params.Fields) != 1 || params.Fields[0] != "name" {
						return loaderFailure(t, "params.Fields = %#v, want [name]", params.Fields)
					}
					return []Entry{{Key: params.Key, Type: TypeHash, Value: map[string]any{"name": "alpha"}}}, nil
				case defaultPhysicalKey("batch-options:2"):
					return nil, errors.Tag(ErrNotFound)
				default:
					return nil, nil
				}
			},
		},
	}, WithRefreshConcurrency(1))
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	var value1 map[string]string
	var value2 map[string]string
	results := manager.LoadThroughBatchWithBatchOptions(ctx, []LoadThroughItem{
		{
			Key:  defaultPhysicalKey("batch-options:1"),
			Dest: &value1,
		},
		{
			Key:  defaultPhysicalKey("batch-options:2"),
			Dest: &value2,
			Options: LoadThroughOptions{
				AllowEmptyMarker: Bool(false),
			},
		},
	}, LoadThroughBatchOptions{
		Concurrency: 2,
		DefaultOptions: LoadThroughOptions{
			Fields:           []string{"name"},
			AllowEmptyMarker: Bool(true),
			ContextPolicy:    RebuildPolicy(RebuildContextIgnoreCancel),
		},
	})
	if results[0].Error != nil || results[0].LookupResult.State != LookupStateHit || value1["name"] != "alpha" {
		t.Fatalf("results[0] = %+v value1=%v, want hit alpha", results[0], value1)
	}
	if results[1].Error != nil || results[1].LookupResult.State != LookupStateMiss {
		t.Fatalf("results[1] = %+v, want miss", results[1])
	}
	if exists := client.Exists(ctx, defaultPhysicalKey("batch-options:2"), manager.emptyKey(defaultPhysicalKey("batch-options:2"))).Val(); exists != 0 {
		t.Fatalf("batch-options:2 related keys exists = %d, want 0", exists)
	}
}

// TestManagerLoadThroughBatchRejectsNegativeOptions 验证批量读穿不会静默接受负数超时或并发度。
func TestManagerLoadThroughBatchRejectsNegativeOptions(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	var loaderCalls atomic.Int64
	manager, err := newTestManager(NewRedisStore(client), []Target{{
		Index: "batch-invalid",
		Title: "非法批次配置缓存",
		Key:   "batch-invalid:",
		Type:  TypeString,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			loaderCalls.Add(1)
			return []Entry{{Key: params.Key, Type: TypeString, Value: "unexpected"}}, nil
		},
	}})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	items := []LoadThroughItem{
		{Key: defaultPhysicalKey("batch-invalid:1"), Dest: new(string)},
		{Key: defaultPhysicalKey("batch-invalid:2"), Dest: new(string)},
	}

	t.Run("item loader timeout", func(t *testing.T) {
		itemOptions := append([]LoadThroughItem(nil), items...)
		itemOptions[0].Options.LoaderTimeout = -time.Second
		results := manager.LoadThroughBatchWithBatchOptions(ctx, itemOptions, LoadThroughBatchOptions{})
		if !errors.Is(results[0].Error, ErrInvalidConfig) {
			t.Fatalf("results[0].Error = %v, want ErrInvalidConfig", results[0].Error)
		}
	})

	t.Run("batch concurrency", func(t *testing.T) {
		results := manager.LoadThroughBatchWithBatchOptions(ctx, items, LoadThroughBatchOptions{Concurrency: -1})
		for index, result := range results {
			if !errors.Is(result.Error, ErrInvalidConfig) {
				t.Fatalf("results[%d].Error = %v, want ErrInvalidConfig", index, result.Error)
			}
		}
	})

	if got := loaderCalls.Load(); got != 1 {
		t.Fatalf("loader calls = %d, want 1 for the valid item only", got)
	}
}

// TestManagerLookupMetrics 验证读取链路细分指标可以区分状态并统计读穿刷新触发次数。
func TestManagerLookupMetrics(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	metrics := &recordingMetrics{}
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index:            "metric",
			Title:            "指标缓存",
			Key:              "metric:",
			Type:             TypeString,
			AllowEmptyMarker: true,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				switch params.Key {
				case defaultPhysicalKey("metric:1"), defaultPhysicalKey("metric:4"):
					return []Entry{{Key: params.Key, Type: TypeString, Value: "ok"}}, nil
				case defaultPhysicalKey("metric:2"):
					return nil, errors.Tag(ErrNotFound)
				default:
					return nil, nil
				}
			},
		},
	}, WithMetrics(metrics))
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	if err := manager.RefreshByKey(ctx, defaultPhysicalKey("metric:1")); err != nil {
		t.Fatalf("RefreshByKey(metric:1) error = %v", err)
	}
	if err := manager.RefreshByKey(ctx, defaultPhysicalKey("metric:2")); err != nil {
		t.Fatalf("RefreshByKey(metric:2) error = %v", err)
	}
	var value string
	if _, err := manager.GetState(ctx, "metric:1", &value); err != nil {
		t.Fatalf("GetState(metric:1) error = %v", err)
	}
	if _, err := manager.GetState(ctx, "metric:2", &value); err != nil {
		t.Fatalf("GetState(metric:2) error = %v", err)
	}
	if _, err := manager.GetState(ctx, "metric:3", &value); err != nil {
		t.Fatalf("GetState(metric:3) error = %v", err)
	}
	if _, err := manager.GetOrRefresh(ctx, defaultPhysicalKey("metric:4"), &value); err != nil {
		t.Fatalf("GetOrRefresh(metric:4) error = %v", err)
	}
	if got := metrics.lookupHit.Load(); got != 2 {
		t.Fatalf("lookup hit = %d, want 2", got)
	}
	if got := metrics.lookupMiss.Load(); got != 1 {
		t.Fatalf("lookup miss = %d, want 1", got)
	}
	if got := metrics.lookupEmpty.Load(); got != 1 {
		t.Fatalf("lookup empty = %d, want 1", got)
	}
	if got := metrics.lookupRefreshTriggered.Load(); got != 1 {
		t.Fatalf("lookup refresh triggered = %d, want 1", got)
	}
}

// TestManagerLoaderTimeout 验证遵守 ctx 的 Loader 到期退出，刷新随后释放锁。
func TestManagerLoaderTimeout(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index:         "timeout-loader",
			Title:         "加载超时缓存",
			Key:           "timeout-loader:",
			Type:          TypeString,
			LoaderTimeout: 20 * time.Millisecond,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				<-ctx.Done()
				return nil, errors.Tag(ctx.Err())
			},
		},
	})
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	err = manager.RefreshByKey(ctx, defaultPhysicalKey("timeout-loader:1"))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("RefreshByKey(timeout-loader:1) error = %v, want context deadline exceeded", err)
	}
	if exists := client.Exists(ctx, manager.lockKey(defaultPhysicalKey("timeout-loader:1"))).Val(); exists != 0 {
		t.Fatalf("timeout-loader lock exists = %d, want 0", exists)
	}
}

// TestNewManagerRejectsOverlappingPrefixTargets 验证启动时拒绝重叠前缀目标，避免线上匹配歧义。
func TestNewManagerRejectsOverlappingPrefixTargets(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	_, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index: "user",
			Title: "用户缓存",
			Key:   "user:",
			Type:  TypeString,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				return nil, nil
			},
		},
		{
			Index: "profile",
			Title: "用户资料缓存",
			Key:   "user:profile:",
			Type:  TypeString,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				return nil, nil
			},
		},
	})
	if err == nil {
		t.Fatalf("newTestManager() error = nil, want overlapping prefix error")
	}
}

// TestNewManagerRejectsFixedPrefixOverlap 验证固定 key 落入前缀目标范围时会在启动期失败，避免 DeleteByPrefix 误删固定目标。
func TestNewManagerRejectsFixedPrefixOverlap(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	cases := []struct {
		name    string   // name 是当前子用例名称，用于区分注册顺序。
		targets []Target // targets 是待注册目标列表，覆盖“先前缀后固定”和“先固定后前缀”两种边界。
	}{
		{
			name: "prefix then fixed",
			targets: []Target{
				{Index: "user", Key: "user:", Type: TypeString},
				{Index: "user-profile", Key: "user:profile", Type: TypeString},
			},
		},
		{
			name: "fixed then prefix",
			targets: []Target{
				{Index: "user-profile", Key: "user:profile", Type: TypeString},
				{Index: "user", Key: "user:", Type: TypeString},
			},
		},
	}
	for _, item := range cases {
		t.Run(item.name, func(t *testing.T) {
			_, err := newTestManager(NewRedisStore(client), item.targets)
			if err == nil || !strings.Contains(err.Error(), "重叠") {
				t.Fatalf("newTestManager() error = %v, want overlapping target error", err)
			}
		})
	}
}

// TestManagerRejectsInvalidClusterHashTagKeys 验证无法安全生成同槽元信息 key 的异常花括号 key 会被拒绝。
func TestManagerRejectsInvalidClusterHashTagKeys(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	_, err := newTestManager(NewRedisStore(client), []Target{
		{Index: "bad-empty-tag", Key: "bad{}:", Type: TypeString},
	})
	if !errors.Is(err, ErrInvalidClusterHashTag) {
		t.Fatalf("newTestManager(bad{}:) error = %v, want ErrInvalidClusterHashTag", err)
	}
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index: "brace",
			Key:   "brace:",
			Type:  TypeString,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				return []Entry{{Key: params.Key, Type: TypeString, Value: "bad"}}, nil
			},
		},
	})
	if err != nil {
		t.Fatalf("newTestManager(brace) error = %v", err)
	}
	err = manager.RefreshByKey(ctx, defaultPhysicalKey("brace:1}"))
	if !errors.Is(err, ErrInvalidClusterHashTag) {
		t.Fatalf("RefreshByKey(brace:1}) error = %v, want ErrInvalidClusterHashTag", err)
	}
	if exists := client.Exists(ctx, defaultPhysicalKey("brace:1}")).Val(); exists != 0 {
		t.Fatalf("brace:1} exists = %d, want 0", exists)
	}
}

// TestRedisStoreRefreshLock 验证锁续期只对当前持有者生效。
func TestRedisStoreRefreshLock(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	store := NewRedisStore(client)
	locked, _, err := store.AcquireRefreshLock(ctx, "lock:test", "owner-1", time.Second)
	if err != nil || !locked {
		t.Fatalf("AcquireRefreshLock locked=%v err=%v, want locked", locked, err)
	}
	ok, err := store.RefreshLock(ctx, "lock:test", "owner-2", 2*time.Second)
	if err != nil {
		t.Fatalf("RefreshLock wrong owner error = %v", err)
	}
	if ok {
		t.Fatalf("RefreshLock wrong owner ok = true, want false")
	}
	ok, err = store.RefreshLock(ctx, "lock:test", "owner-1", 2*time.Second)
	if err != nil {
		t.Fatalf("RefreshLock owner error = %v", err)
	}
	if !ok {
		t.Fatalf("RefreshLock owner ok = false, want true")
	}
}

// TestJitterDurationBounds 验证 TTL 抖动落在预期范围内。
func TestJitterDurationBounds(t *testing.T) {
	base := 100 * time.Millisecond
	jitter := 10 * time.Millisecond
	for i := 0; i < 100; i++ {
		got := jitterDurationWithDefault(base, jitter, 0.1)
		if got < base || got >= base+jitter {
			t.Fatalf("jitterDurationWithDefault() = %v, want [%v,%v)", got, base, base+jitter)
		}
	}
}

// TestJitterDurationWithDefaultRatio 验证未显式配置 Jitter 时可使用默认比例，也可显式关闭。
func TestJitterDurationWithDefaultRatio(t *testing.T) {
	base := 100 * time.Millisecond
	for i := 0; i < 100; i++ {
		got := jitterDurationWithDefault(base, 0, 0.2)
		if got < base || got >= base+20*time.Millisecond {
			t.Fatalf("jitterDurationWithDefault() = %v, want [%v,%v)", got, base, base+20*time.Millisecond)
		}
	}
	if got := jitterDurationWithDefault(base, 0, 0); got != base {
		t.Fatalf("jitterDurationWithDefault(default disabled) = %v, want %v", got, base)
	}
	got := jitterDurationWithDefault(base, 5*time.Millisecond, 0)
	if got < base || got >= base+5*time.Millisecond {
		t.Fatalf("jitterDurationWithDefault(explicit jitter) = %v, want [%v,%v)", got, base, base+5*time.Millisecond)
	}
}

// TestManagerDefaultWaitDelayBackoff 验证默认等待策略采用递增退避，降低热点轮询压力。
func TestManagerDefaultWaitDelayBackoff(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index: "wait-backoff",
			Title: "等待退避缓存",
			Key:   "wait-backoff",
			Type:  TypeString,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				return nil, nil
			},
		},
	}, WithLockTTL(time.Second))
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	first := manager.waitDelay(Target{}, 0)
	second := manager.waitDelay(Target{}, 1)
	third := manager.waitDelay(Target{}, 2)
	if !(first > 0 && second > first && third >= second) {
		t.Fatalf("wait delays = %v, %v, %v, want increasing", first, second, third)
	}
	if got := manager.waitDelay(Target{}, 16); got != defaultWaitStepMax {
		t.Fatalf("waitDelay capped = %v, want %v", got, defaultWaitStepMax)
	}
}

// TestManagerConfiguredWaitKeepsFixedStep 验证显式 WithWait 配置时继续保持固定步长语义。
func TestManagerConfiguredWaitKeepsFixedStep(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index: "wait-fixed",
			Title: "固定等待缓存",
			Key:   "wait-fixed",
			Type:  TypeString,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				return nil, nil
			},
		},
	}, WithWait(12*time.Millisecond, 5))
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	for attempt := 0; attempt < 4; attempt++ {
		if got := manager.waitDelay(Target{}, attempt); got != 12*time.Millisecond {
			t.Fatalf("waitDelay(attempt=%d) = %v, want 12ms", attempt, got)
		}
	}
}

// BenchmarkManagerWaitDelay 测量退避计算开销，不包含 Redis 轮询等待。
func BenchmarkManagerWaitDelay(b *testing.B) {
	server := miniredis.RunT(b)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index: "bench-wait",
			Title: "等待退避基准",
			Key:   "bench-wait",
			Type:  TypeString,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				return nil, nil
			},
		},
	})
	if err != nil {
		b.Fatalf("newTestManager() error = %v", err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = manager.waitDelay(Target{}, i%8)
	}
}

// BenchmarkRefreshReadyName 衡量 fields 签名收敛开销，给热点读穿路径提供基础性能参考。
func BenchmarkRefreshReadyName(b *testing.B) {
	server := miniredis.RunT(b)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	manager, err := newTestManager(NewRedisStore(client), []Target{
		{
			Index: "bench-ready",
			Title: "就绪标识基准",
			Key:   "bench-ready:",
			Type:  TypeString,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				return nil, nil
			},
		},
	})
	if err != nil {
		b.Fatalf("newTestManager() error = %v", err)
	}
	fields := []string{"name", "age", "status", "avatar", "department", "updated_at"}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = manager.refreshReadyName("bench-ready:1", fields)
	}
}

// BenchmarkRedisHotPathHelpers 衡量 TTL 抖动与带锁提交参数构造的基础开销。
func BenchmarkRedisHotPathHelpers(b *testing.B) {
	b.Run("jitter", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_ = jitterDurationWithDefault(time.Minute, 0, 0.1)
		}
	})
	b.Run("single_guard", func(b *testing.B) {
		guards := []LockGuard{{Key: "tcm:{bench}:lock", Owner: "owner"}}
		for i := 0; i < b.N; i++ {
			_, _ = cleanLockGuards(guards)
		}
	})
	b.Run("guarded_list_args", func(b *testing.B) {
		guards := []LockGuard{{Key: "tcm:{bench}:lock", Owner: "owner"}}
		entry := preparedEntry{
			key:       "tc:{bench}:list",
			typ:       TypeList,
			ttl:       time.Minute,
			overwrite: true,
			values:    make([]any, 100),
		}
		for i := 0; i < b.N; i++ {
			_, _ = guardedMutationArgs(guards, &entry, 0)
		}
	})
}

// lockContentionStore 只通知真实的目标锁竞争失败，不暂停 Redis 返回或改变 Manager 的重试时序。
type lockContentionStore struct {
	*RedisStore
	lockKey   string
	contended chan struct{}
	once      sync.Once
}

func (s *lockContentionStore) AcquireRefreshLock(ctx context.Context, key string, value string, ttl time.Duration) (bool, string, error) {
	locked, owner, err := s.RedisStore.AcquireRefreshLock(ctx, key, value, ttl)
	if err == nil && !locked && key == s.lockKey {
		s.once.Do(func() { close(s.contended) })
	}
	return locked, owner, err
}

// countingStore 统计刷新锁请求次数，用于验证 singleflight 是否拦截本机并发。
type countingStore struct {
	Store        // 复用底层 RedisStore 的完整 Store 实现
	acquireCalls atomic.Int64
}

// AcquireRefreshLock 统计刷新锁请求次数后再透传到底层 Store。
func (s *countingStore) AcquireRefreshLock(ctx context.Context, key string, value string, ttl time.Duration) (bool, string, error) {
	s.acquireCalls.Add(1)
	return s.Store.AcquireRefreshLock(ctx, key, value, ttl)
}

// lockLostStore 在 Loader 开始后模拟失锁，避免慢连接让取消发生在回源之前。
type lockLostStore struct {
	Store
	refreshLockCalls atomic.Int64
	loaderStarted    <-chan struct{}
	failure          error // failure 为 nil 时模拟 owner 不匹配，其余值模拟 Store 续期错误。
}

// RefreshLock 等待 Loader 已进入后注入续期结果，测试预算到期也会解除等待。
func (s *lockLostStore) RefreshLock(ctx context.Context, key string, value string, ttl time.Duration) (bool, error) {
	s.refreshLockCalls.Add(1)
	select {
	case <-s.loaderStarted:
		return false, s.failure
	case <-ctx.Done():
		return false, ctx.Err()
	}
}

// concurrentDeletePatternStore 模拟慢速 pattern 删除存储，用于验证 DeleteByPrefix 的多 pattern 有界并发。
type concurrentDeletePatternStore struct {
	Store                      // Store 是未使用的嵌入接口，仅用于满足测试中除 DeletePattern 外的 Store 方法集
	active        atomic.Int64 // active 表示当前正在执行 DeletePattern 的调用数
	maxActive     atomic.Int64 // maxActive 表示测试期间观测到的最大并发 DeletePattern 调用数
	calls         atomic.Int64 // calls 包含业务 key 和五类内部元信息 pattern 的删除调用
	afterMutation func()       // afterMutation 在提交代际后触发测试取消，早于扫描调度。
}

// AcquireRefreshLock 模拟原子获取删除互斥锁成功。
func (s *concurrentDeletePatternStore) AcquireRefreshLock(ctx context.Context, key string, value string, ttl time.Duration) (bool, string, error) {
	return true, "", nil
}

// RefreshLock 模拟当前测试持有删除互斥锁。
func (s *concurrentDeletePatternStore) RefreshLock(ctx context.Context, key string, value string, ttl time.Duration) (bool, error) {
	return true, nil
}

// ReleaseLock 模拟释放删除互斥锁。
func (s *concurrentDeletePatternStore) ReleaseLock(ctx context.Context, key string, value string) (bool, error) {
	return true, nil
}

// ApplyMutation 接收带 guard 的删除代际写入，避免测试替身依赖真实 Redis。
func (s *concurrentDeletePatternStore) ApplyMutation(ctx context.Context, mutation StoreMutation) error {
	if s.afterMutation != nil {
		s.afterMutation()
	}
	return nil
}

// DeletePattern 记录并发度并模拟一次较慢的 Redis SCAN 删除任务。
func (s *concurrentDeletePatternStore) DeletePattern(ctx context.Context, pattern string, count int64) (int64, error) {
	current := s.active.Add(1)
	for {
		maxActive := s.maxActive.Load()
		if current <= maxActive || s.maxActive.CompareAndSwap(maxActive, current) {
			break
		}
	}
	s.calls.Add(1)
	defer s.active.Add(-1)
	select {
	case <-ctx.Done():
		return 0, errors.Tag(ctx.Err())
	case <-time.After(30 * time.Millisecond):
		// 保留短暂重叠窗口以观测并发；实际峰值仍由原子计数断言。
		return 1, nil
	}
}

// DeletePatternGuarded 复用慢速删除实现，测试只关注 Manager 的有界并发调度。
func (s *concurrentDeletePatternStore) DeletePatternGuarded(ctx context.Context, pattern string, count int64, guards []LockGuard) (int64, error) {
	return s.DeletePattern(ctx, pattern, count)
}

// deletePatternCountingStore 包装 RedisStore 并统计 DeletePattern 调用次数，用于验证索引快路径是否绕过全库 SCAN。
type deletePatternCountingStore struct {
	*RedisStore                     // RedisStore 提供真实 Redis 读写、锁与前缀索引能力
	deletePatternCalls atomic.Int64 // deletePatternCalls 表示测试期间 DeletePattern 被调用的次数
}

// DeletePatternGuarded 统计 Manager 实际使用的带锁 SCAN 删除调用。
func (s *deletePatternCountingStore) DeletePatternGuarded(ctx context.Context, pattern string, count int64, guards []LockGuard) (int64, error) {
	s.deletePatternCalls.Add(1)
	return s.RedisStore.DeletePatternGuarded(ctx, pattern, count, guards)
}

// mutationCountingStore 包装 RedisStore 并统计合并变更调用次数。
type mutationCountingStore struct {
	*RedisStore                // RedisStore 提供真实 Redis 写入、索引维护和锁能力
	mutationCalls atomic.Int64 // mutationCalls 表示 ApplyMutation 快路径调用次数
}

// ApplyMutation 统计安全合并变更调用次数后再透传到底层 RedisStore。
func (s *mutationCountingStore) ApplyMutation(ctx context.Context, mutation StoreMutation) error {
	s.mutationCalls.Add(1)
	return s.RedisStore.ApplyMutation(ctx, mutation)
}

// recordingLockStore 记录实际使用的锁 key，便于验证不同刷新入口的锁域是否一致。
type recordingLockStore struct {
	Store
	mu   sync.Mutex
	keys []string
}

// AcquireRefreshLock 记录所有刷新锁 key，再透传到底层 Store。
func (s *recordingLockStore) AcquireRefreshLock(ctx context.Context, key string, value string, ttl time.Duration) (bool, string, error) {
	s.mu.Lock()
	s.keys = append(s.keys, key)
	s.mu.Unlock()
	return s.Store.AcquireRefreshLock(ctx, key, value, ttl)
}

// ReplacePrefix 透传安全前缀替换能力，避免锁记录器改变被测Store契约。
func (s *recordingLockStore) ReplacePrefix(ctx context.Context, mutation PrefixReplaceMutation) (int64, error) {
	store, ok := s.Store.(PrefixReplaceStore)
	if !ok {
		return 0, errors.Tag(ErrPrefixReplaceUnsupported)
	}
	return store.ReplacePrefix(ctx, mutation)
}

// lockKeys 返回当前测试记录到的锁 key 列表副本。
func (s *recordingLockStore) lockKeys() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	keys := make([]string, len(s.keys))
	copy(keys, s.keys)
	return keys
}

// pipelineCommandRecorder 记录 go-redis pipeline 命令名，用于验证写入命令形态。
type pipelineCommandRecorder struct {
	mu    sync.Mutex
	names []string
}

func (r *pipelineCommandRecorder) DialHook(next redis.DialHook) redis.DialHook {
	return next
}

func (r *pipelineCommandRecorder) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return next
}

func (r *pipelineCommandRecorder) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		r.mu.Lock()
		for _, cmd := range cmds {
			name := strings.ToLower(cmd.Name())
			if name == "client" {
				continue
			}
			r.names = append(r.names, name)
		}
		r.mu.Unlock()
		return next(ctx, cmds)
	}
}

func (r *pipelineCommandRecorder) pipelineNames() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	names := make([]string, len(r.names))
	copy(names, r.names)
	return names
}

// recordingMetrics 记录测试中的缓存指标调用次数。
type recordingMetrics struct {
	refresh                atomic.Int64
	hit                    atomic.Int64
	miss                   atomic.Int64
	lock                   atomic.Int64
	prefixWait             atomic.Int64
	prefixRetry            atomic.Int64
	refreshBatchCount      atomic.Int64
	refreshBatchSuccess    atomic.Int64
	refreshBatchFailed     atomic.Int64
	scanFallback           atomic.Int64
	lookupHit              atomic.Int64
	lookupMiss             atomic.Int64
	lookupEmpty            atomic.Int64
	lookupRefreshTriggered atomic.Int64
	refreshEntryCountCalls atomic.Int64
}

// RecordRefresh 记录刷新次数。
func (m *recordingMetrics) RecordRefresh(ctx context.Context, index string, result string, duration time.Duration) {
	m.refresh.Add(1)
}

// RecordCacheHit 记录命中次数。
func (m *recordingMetrics) RecordCacheHit(ctx context.Context, index string) {
	m.hit.Add(1)
}

// RecordCacheMiss 记录未命中次数。
func (m *recordingMetrics) RecordCacheMiss(ctx context.Context, index string) {
	m.miss.Add(1)
}

// RecordLockFailed 记录锁竞争失败次数。
func (m *recordingMetrics) RecordLockFailed(ctx context.Context, index string) {
	m.lock.Add(1)
}

// RecordLoaderError 仅保留 ExtendedMetrics 能力；本记录器不统计 Loader 错误。
func (m *recordingMetrics) RecordLoaderError(ctx context.Context, index string, err error) {
}

// RecordEmptyMarkerWrite 仅保留 ExtendedMetrics 能力；本记录器不统计占位写入。
func (m *recordingMetrics) RecordEmptyMarkerWrite(ctx context.Context, index string) {
}

// RecordWaitTimeout 仅保留 ExtendedMetrics 能力；本记录器不统计等待超时。
func (m *recordingMetrics) RecordWaitTimeout(ctx context.Context, index string) {
}

// RecordPrefixWait 记录前缀等待次数。
func (m *recordingMetrics) RecordPrefixWait(ctx context.Context, index string) {
	m.prefixWait.Add(1)
}

// RecordPrefixRetry 记录前缀重试次数。
func (m *recordingMetrics) RecordPrefixRetry(ctx context.Context, index string) {
	m.prefixRetry.Add(1)
}

// RecordRefreshBatch 记录批量刷新与全量刷新任务的汇总信息。
func (m *recordingMetrics) RecordRefreshBatch(ctx context.Context, mode string, result string, total int, success int, failed int) {
	m.refreshBatchCount.Add(1)
	m.refreshBatchSuccess.Add(int64(success))
	m.refreshBatchFailed.Add(int64(failed))
}

// RecordPrefixDelete 仅保留 ExtendedMetrics 能力；本记录器不统计删除量。
func (m *recordingMetrics) RecordPrefixDelete(ctx context.Context, index string, prefix string, count int64) {
}

// RecordScanFallback 记录前缀删除降级扫描次数。
func (m *recordingMetrics) RecordScanFallback(ctx context.Context, index string, prefix string) {
	m.scanFallback.Add(1)
}

// RecordRefreshEntryCount 记录刷新条数指标调用次数。
func (m *recordingMetrics) RecordRefreshEntryCount(ctx context.Context, index string, count int) {
	m.refreshEntryCountCalls.Add(1)
}

// RecordLookupState 记录读取链路命中状态细分指标。
func (m *recordingMetrics) RecordLookupState(ctx context.Context, index string, state LookupState) {
	switch state {
	case LookupStateHit:
		m.lookupHit.Add(1)
	case LookupStateMiss:
		m.lookupMiss.Add(1)
	case LookupStateEmpty:
		m.lookupEmpty.Add(1)
	}
}

// RecordLookupRefreshTriggered 记录读取 miss 后触发回源刷新的次数。
func (m *recordingMetrics) RecordLookupRefreshTriggered(ctx context.Context, index string) {
	m.lookupRefreshTriggered.Add(1)
}

// TestManagerWithGoUtilsLoggerOption 验证显式 go-utils 日志接入入口可正常工作。
func TestManagerWithGoUtilsLoggerOption(t *testing.T) {
	logger := &recordingUtilsLogger{}
	manager, err := NewManager(&batchReadStore{}, nil, WithGoUtilsLogger(logger))
	if err != nil {
		t.Fatalf("newTestManager() error = %v", err)
	}
	if err := manager.RefreshAll(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !logger.contains("refresh_all_done") || !logger.contains(`result="empty"`) {
		t.Fatalf("utils logger option message not found, logs=%v", logger.messages())
	}
}

// testPrefixIndexContains 检查分片 ZSet 是否包含指定业务 key。
func testPrefixIndexContains(ctx context.Context, client redis.UniversalClient, indexKey string, key string) bool {
	shardKey := prefixIndexShardKey(indexKey, prefixIndexMemberShard(key))
	return client.ZScore(ctx, shardKey, key).Err() == nil
}

// recordingLogger 记录测试中的结构化日志内容。
type recordingLogger struct {
	mu    sync.Mutex
	lines []string
}

// recordingUtilsLogger 记录 go-utils.Logger 风格日志内容。
type recordingUtilsLogger struct {
	mu    sync.Mutex
	lines []string
}

// Infof 记录信息日志。
func (l *recordingLogger) Infof(format string, args ...any) {
	l.append(format, args...)
}

// Warnf 记录警告日志。
func (l *recordingLogger) Warnf(format string, args ...any) {
	l.append(format, args...)
}

// contains 判断当前日志是否包含指定片段。
func (l *recordingLogger) contains(keyword string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, line := range l.lines {
		if strings.Contains(line, keyword) {
			return true
		}
	}
	return false
}

// messages 返回当前测试收集到的日志副本。
func (l *recordingLogger) messages() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	lines := make([]string, len(l.lines))
	copy(lines, l.lines)
	return lines
}

// append 统一写入一条格式化后的日志。
func (l *recordingLogger) append(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, fmt.Sprintf(format, args...))
}

// Debug 记录调试日志。
func (l *recordingUtilsLogger) Debug(msg string, args ...any) {
	l.append(msg, args...)
}

// Info 记录信息日志。
func (l *recordingUtilsLogger) Info(msg string, args ...any) {
	l.append(msg, args...)
}

// Warn 记录警告日志。
func (l *recordingUtilsLogger) Warn(msg string, args ...any) {
	l.append(msg, args...)
}

// Error 记录错误日志。
func (l *recordingUtilsLogger) Error(msg string, args ...any) {
	l.append(msg, args...)
}

// With 返回附带上下文字段的子 logger；测试场景直接复用同一记录器。
func (l *recordingUtilsLogger) With(args ...any) utils.Logger {
	return l
}

// Enabled 表示所有日志级别都可输出。
func (l *recordingUtilsLogger) Enabled(ctx context.Context, level utils.LogLevel) bool {
	return true
}

// contains 判断当前日志是否包含指定片段。
func (l *recordingUtilsLogger) contains(keyword string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, line := range l.lines {
		if strings.Contains(line, keyword) {
			return true
		}
	}
	return false
}

// messages 返回当前测试收集到的日志副本。
func (l *recordingUtilsLogger) messages() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	lines := make([]string, len(l.lines))
	copy(lines, l.lines)
	return lines
}

// append 统一写入一条日志。
func (l *recordingUtilsLogger) append(msg string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(args) == 0 {
		l.lines = append(l.lines, msg)
		return
	}
	l.lines = append(l.lines, fmt.Sprintf("%s %v", msg, args))
}
