package tablecache

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// mutationCancelStore 暂停首次变更直到持锁上下文取消，模拟尚未提交的 Redis 操作返回错误。
type mutationCancelStore struct {
	*RedisStore
	entered      chan struct{}
	cause        chan error
	released     chan struct{}
	transfer     func(string) error
	storeErr     error
	returnCancel bool
	blocked      atomic.Bool
}

func (s *mutationCancelStore) ApplyMutation(ctx context.Context, mutation StoreMutation) error {
	if !s.blocked.CompareAndSwap(false, true) {
		return s.RedisStore.ApplyMutation(ctx, mutation)
	}
	close(s.entered)
	<-ctx.Done()
	s.cause <- context.Cause(ctx)
	if s.returnCancel {
		return errors.Join(ctx.Err(), s.storeErr)
	}
	return s.storeErr
}

func (s *mutationCancelStore) RefreshLock(ctx context.Context, key, owner string, ttl time.Duration) (bool, error) {
	select {
	case <-s.entered:
	case <-ctx.Done():
		return false, ctx.Err()
	}
	if s.transfer != nil {
		if err := s.transfer(key); err != nil {
			return false, err
		}
	}
	return s.RedisStore.RefreshLock(ctx, key, owner, ttl)
}

func (s *mutationCancelStore) ReleaseLock(ctx context.Context, key, owner string) (bool, error) {
	released, err := s.RedisStore.ReleaseLock(ctx, key, owner)
	close(s.released)
	return released, err
}

// TestManagerPreservesLockLossCause 覆盖 Loader 前与显式删除中的取消错误，不把普通取消或具体 Store 错误重分类为失锁。
func TestManagerPreservesLockLossCause(t *testing.T) {
	storeFailure := errors.New("mutation failed")
	for _, operation := range []string{"refresh", "delete"} {
		t.Run(operation, func(t *testing.T) {
			for _, test := range []struct {
				name         string
				loseLock     bool
				returnCancel bool
				storeErr     error
			}{
				{name: "lease_lost", loseLock: true, returnCancel: true},
				{name: "lease_lost_with_store_error", loseLock: true, returnCancel: true, storeErr: storeFailure},
				{name: "specific_store_error", loseLock: true, storeErr: storeFailure},
				{name: "caller_canceled", returnCancel: true},
			} {
				t.Run(test.name, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(testContext(), 5*time.Second)
					defer cancel()
					requestCtx, cancelRequest := context.WithCancel(ctx)
					defer cancelRequest()
					server := runStandaloneRedis(t)
					client := redis.NewClient(&redis.Options{Addr: server.Addr()})
					t.Cleanup(func() { _ = client.Close() })
					store := &mutationCancelStore{
						RedisStore: NewRedisStore(client), entered: make(chan struct{}),
						cause: make(chan error, 1), released: make(chan struct{}),
						storeErr: test.storeErr, returnCancel: test.returnCancel,
					}
					const replacementOwner = "replacement-owner"
					if test.loseLock {
						store.transfer = func(key string) error {
							// 原 owner 租约实际过期，新 owner 合法抢到同一把锁后再执行续期 Lua。
							server.FastForward(time.Second)
							locked, _, err := store.RedisStore.AcquireRefreshLock(ctx, key, replacementOwner, time.Minute)
							if err != nil {
								return err
							}
							if !locked {
								return errors.New("replacement owner did not acquire expired lock")
							}
							return nil
						}
					}
					var loaderCalls atomic.Int32
					manager, err := NewManager(store, []Target{{Key: "lock-cause", Type: TypeString,
						Loader: func(context.Context, LoadParams) ([]Entry, error) {
							loaderCalls.Add(1)
							return nil, nil
						},
					}}, WithLockTTL(30*time.Millisecond))
					if err != nil {
						t.Fatal(err)
					}
					const key = "tc:lock-cause"
					if err := client.Set(ctx, key, "old", time.Minute).Err(); err != nil {
						t.Fatal(err)
					}
					done := make(chan error, 1)
					go func() {
						if operation == "refresh" {
							done <- manager.RefreshByKey(requestCtx, key)
						} else {
							done <- manager.DeleteByKey(requestCtx, key)
						}
					}()
					select {
					case <-store.entered:
					case <-ctx.Done():
						t.Fatal("request did not enter the guarded mutation")
					}
					if !test.loseLock {
						cancelRequest()
					}
					select {
					case err = <-done:
					case <-ctx.Done():
						t.Fatal("canceled mutation did not return")
					}
					wantLost := test.loseLock && test.returnCancel
					if errors.Is(err, ErrRefreshLockLost) != wantLost || errors.Is(err, context.Canceled) != test.returnCancel {
						t.Errorf("error = %v, want lost=%v canceled=%v", err, wantLost, test.returnCancel)
					}
					if test.storeErr != nil && !errors.Is(err, test.storeErr) {
						t.Errorf("error = %v, want original Store error %v", err, test.storeErr)
					}
					select {
					case cause := <-store.cause:
						if errors.Is(cause, ErrRefreshLockLost) != test.loseLock {
							t.Errorf("internal cancellation cause = %v, want lost=%v", cause, test.loseLock)
						}
					case <-ctx.Done():
						t.Fatal("mutation did not observe cancellation")
					}
					// 公开刷新可先响应调用方取消；等待后台清理后再核对锁所有权和业务终态。
					select {
					case <-store.released:
					case <-ctx.Done():
						t.Fatal("request did not finish lock cleanup")
					}
					if value, err := client.Get(ctx, key).Result(); err != nil || value != "old" || loaderCalls.Load() != 0 {
						t.Errorf("cached value = %q, error = %v, Loader calls = %d", value, err, loaderCalls.Load())
					}
					owner, err := client.Get(ctx, manager.lockKey(key)).Result()
					if test.loseLock {
						if err != nil || owner != replacementOwner {
							t.Errorf("replacement lock = %q, %v; owner must remain unchanged", owner, err)
						}
					} else if !errors.Is(err, redis.Nil) {
						t.Errorf("own lock = %q, %v; want released", owner, err)
					}
				})
			}
		})
	}
}
