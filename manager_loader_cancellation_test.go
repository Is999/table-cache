package tablecache

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Is999/go-utils/errors"
	"github.com/redis/go-redis/v9"
)

// cancelBeforeLoaderStore 在最后一次回源前 Redis 操作完成时取消请求，复现排队结束与取消同时就绪的窗口。
type cancelBeforeLoaderStore struct {
	*RedisStore
	cancel   context.CancelFunc // cancel 只取消首轮请求，后续请求用于检查槽位与锁是否释放。
	once     sync.Once          // once 防止后续成功刷新再次触发故障注入。
	released chan struct{}      // released 等待已取消 flight 的锁清理完成，避免把提前返回当成执行结束。
}

// ApplyMutation 在 Redis 已成功清理完成标记后取消请求，不模拟下游错误。
func (s *cancelBeforeLoaderStore) ApplyMutation(ctx context.Context, mutation StoreMutation) error {
	if err := s.RedisStore.ApplyMutation(ctx, mutation); err != nil {
		return err
	}
	s.once.Do(s.cancel)
	return nil
}

// ReleaseLock 仅在底层清理完成后通知测试，覆盖调用方取消后仍在退出的 flight。
func (s *cancelBeforeLoaderStore) ReleaseLock(ctx context.Context, key, owner string) (bool, error) {
	released, err := s.RedisStore.ReleaseLock(ctx, key, owner)
	s.released <- struct{}{}
	return released, err
}

// TestManagerCanceledRefreshSkipsLoader 检查取消发生在回源前时不再访问数据源，且后续刷新仍可取得槽位和锁。
func TestManagerCanceledRefreshSkipsLoader(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	var canceledCalls atomic.Int64 // canceledCalls 只统计携带已取消上下文启动的业务回调。
	for range 64 {
		ctx, cancel := context.WithCancel(testContext())
		store := &cancelBeforeLoaderStore{
			RedisStore: NewRedisStore(client),
			cancel:     cancel,
			released:   make(chan struct{}, 2),
		}
		manager, err := NewManager(store, []Target{{
			Index: "cancel", Key: "cancel", Type: TypeString,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				if err := ctx.Err(); err != nil {
					canceledCalls.Add(1)
					return nil, err
				}
				return []Entry{{Key: params.Key, Type: TypeString, Value: "ready"}}, nil
			},
		}}, WithLoaderConcurrency(1))
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		if err := manager.RefreshByKey(ctx, "tc:cancel"); !errors.Is(err, context.Canceled) {
			cancel()
			t.Fatalf("RefreshByKey() error = %v, want context.Canceled", err)
		}
		cancel()
		select {
		case <-store.released:
		case <-time.After(5 * time.Second):
			t.Fatal("canceled refresh did not release its lock")
		}
		if len(manager.loaderSlots) != 0 {
			t.Fatal("canceled refresh retained a loader slot")
		}
		if err := manager.RefreshByKey(testContext(), "tc:cancel"); err != nil {
			t.Fatalf("subsequent refresh failed: %v", err)
		}
		if value, err := client.Get(testContext(), "tc:cancel").Result(); err != nil || value != "ready" {
			t.Fatalf("subsequent cached value = %q, error = %v", value, err)
		}
	}
	if calls := canceledCalls.Load(); calls != 0 {
		t.Fatalf("Loader started with canceled context %d times, want 0", calls)
	}
}

// TestManagerRejectsLateLoaderResults 验证子预算耗尽后不提交迟到的数据或空结果，且具体回源错误保持可识别。
func TestManagerRejectsLateLoaderResults(t *testing.T) {
	loaderFailure := errors.New("loader failed after deadline")
	for _, test := range []struct {
		name         string
		loaderErr    error
		override     bool
		ignoreCancel bool
	}{
		{name: "target entries"},
		{name: "target empty", loaderErr: ErrNotFound},
		{name: "target error", loaderErr: loaderFailure},
		{name: "override entries", override: true},
		{name: "override empty", loaderErr: ErrNotFound, override: true},
		{name: "ignore caller cancellation", ignoreCancel: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := runStandaloneRedis(t)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = client.Close() })
			requestCtx, cancelRequest := context.WithCancel(testContext())
			defer cancelRequest()
			var calls atomic.Int64
			loaderDone := make(chan error, 1)
			// 首轮回调通过 loaderDone 发布预算，主测试收到后再读取，避免跨 goroutine 竞争。
			var hasDeadline bool
			var remainingBudget time.Duration
			// 单次覆盖须短于注册预算，否则不能证明它独立约束回调结果。
			targetTimeout := 20 * time.Millisecond
			if test.override {
				targetTimeout = time.Second
			}
			policy := RebuildContextInheritCancel
			if test.ignoreCancel {
				policy = RebuildContextIgnoreCancel
			}
			manager, err := NewManager(NewRedisStore(client), []Target{{
				Index: "late", Key: "late", Type: TypeString,
				LoaderTimeout: targetTimeout, AllowEmptyMarker: true,
				Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
					if calls.Add(1) == 1 {
						deadline, ok := ctx.Deadline()
						hasDeadline = ok
						remainingBudget = time.Until(deadline)
						if test.ignoreCancel {
							cancelRequest()
						}
						// 由真实 deadline 触发迟到返回，不用 sleep 猜测回调与计时器的顺序。
						<-ctx.Done()
						loaderDone <- ctx.Err()
						if test.loaderErr != nil {
							return nil, test.loaderErr
						}
						return []Entry{{Key: params.Key, Type: TypeString, Value: "late"}}, nil
					}
					return []Entry{{Key: params.Key, Type: TypeString, Value: "ready"}}, nil
				},
			}}, WithLoaderConcurrency(1), WithRebuildContextPolicy(policy))
			if err != nil {
				t.Fatal(err)
			}
			// 主动刷新保留旧值；读穿覆盖使用 miss，确保确实进入单次 LoaderTimeout 路径。
			if !test.override {
				if err := client.Set(testContext(), "tc:late", "old", time.Hour).Err(); err != nil {
					t.Fatal(err)
				}
			}
			if test.override {
				_, err = manager.LoadThroughWithOptions(requestCtx, "tc:late", nil, LoadThroughOptions{LoaderTimeout: 20 * time.Millisecond})
			} else {
				err = manager.RefreshByKey(requestCtx, "tc:late")
			}
			wantErr := error(context.DeadlineExceeded)
			if test.loaderErr == loaderFailure {
				wantErr = loaderFailure
			}
			if !errors.Is(err, wantErr) {
				t.Errorf("refresh error = %v, want %v", err, wantErr)
			}
			select {
			case err := <-loaderDone:
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("Loader context error = %v, want internal deadline", err)
				}
			default:
				t.Fatal("refresh returned before the Loader deadline")
			}
			if !hasDeadline || remainingBudget > 20*time.Millisecond {
				t.Errorf("Loader has deadline = %v, remaining budget = %v, want at most 20ms", hasDeadline, remainingBudget)
			}
			value, readErr := client.Get(testContext(), "tc:late").Result()
			if test.override {
				if readErr != redis.Nil {
					t.Errorf("late read-through value = %q, error = %v, want missing", value, readErr)
				}
			} else {
				if readErr != nil || value != "old" {
					t.Errorf("cached value = %q, error = %v, want old", value, readErr)
				}
				if ttl := client.TTL(testContext(), "tc:late").Val(); ttl < 59*time.Minute || ttl > time.Hour {
					t.Errorf("old value TTL = %v, want original hour", ttl)
				}
			}
			if exists := client.Exists(testContext(), manager.emptyKey("tc:late"), manager.lockKey("tc:late")).Val(); exists != 0 {
				t.Errorf("empty marker or refresh lock remains: %d", exists)
			}
			if len(manager.loaderSlots) != 0 {
				t.Fatal("late Loader retained its slot")
			}
			if err := manager.RefreshByKey(testContext(), "tc:late"); err != nil {
				t.Fatalf("subsequent refresh error = %v", err)
			}
			if value, err := client.Get(testContext(), "tc:late").Result(); err != nil || value != "ready" || calls.Load() != 2 {
				t.Fatalf("subsequent value = %q, error = %v, Loader calls = %d", value, err, calls.Load())
			}
		})
	}
}
