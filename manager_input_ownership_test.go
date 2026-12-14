package tablecache

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/redis/go-redis/v9"
)

// fieldPageStore 模拟自行整理字段参数或返回错误列的分页装饰器。
type fieldPageStore struct {
	*RedisStore
	mutate bool // mutate 模拟装饰器复用收到的字段切片。
}

// ReadPage 在首读和锁内复查时返回请求范围外的同数量字段，回源成功后交给 Redis 读取。
func (s *fieldPageStore) ReadPage(ctx context.Context, key string, typ CacheType, options ReadPageOptions) (ReadPageResult, error) {
	page, err := s.RedisStore.ReadPage(ctx, key, typ, options)
	if !errors.Is(err, ErrCacheMiss) {
		return page, err
	}
	if s.mutate {
		options.Fields[0] = "other"
	}
	return ReadPageResult{Value: map[string]string{"other": "unrequested"}}, nil
}

// TestManagerOwnsHashReadFields 验证数量相同的其它字段不构成命中，Store 的改写也不能改变回源范围。
func TestManagerOwnsHashReadFields(t *testing.T) {
	for _, mutate := range []bool{false, true} {
		name := "wrong_column"
		if mutate {
			name = "mutated_request"
		}
		t.Run(name, func(t *testing.T) {
			server := runStandaloneRedis(t)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = client.Close() })
			store := &fieldPageStore{RedisStore: NewRedisStore(client), mutate: mutate}
			var calls atomic.Int32
			manager, err := NewManager(store, []Target{{Key: "profile", Type: TypeHash,
				Loader: func(_ context.Context, params LoadParams) ([]Entry, error) {
					calls.Add(1)
					if len(params.Fields) != 1 || params.Fields[0] != "name" {
						return nil, errors.New("field scope changed")
					}
					return []Entry{{Key: params.Key, Type: TypeHash, Value: map[string]string{"name": "Ada"}}}, nil
				},
			}})
			if err != nil {
				t.Fatal(err)
			}
			var value map[string]string
			opts := LoadThroughOptions{Fields: []string{"name"}}
			got, err := manager.LoadThroughWithOptions(t.Context(), "tc:profile", &value, opts)
			if err != nil || got.State != LookupStateHit || !got.Refreshed || calls.Load() != 1 ||
				len(value) != 1 || value["name"] != "Ada" || opts.Fields[0] != "name" {
				t.Fatalf("lookup=%+v, err=%v, calls=%d, value=%v, fields=%v", got, err, calls.Load(), value, opts.Fields)
			}
		})
	}
}

// cancelLookupMetrics 在初读未命中后、分派后台任务前取消调用。
type cancelLookupMetrics struct {
	recordingMetrics
	cancel context.CancelFunc
}

func (m *cancelLookupMetrics) RecordLookupRefreshTriggered(context.Context, string) {
	m.cancel()
}

// TestManagerOwnsLoadThroughContextPolicy 验证调用返回后复用策略变量不影响已分派的任务。
func TestManagerOwnsLoadThroughContextPolicy(t *testing.T) {
	t.Run("before_dispatch", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			metrics := &cancelLookupMetrics{cancel: cancel}
			store := &batchObservedStore{read: func(context.Context, string) (any, error) { return nil, ErrCacheMiss }}
			m, err := NewManager(store, []Target{{Key: "policy", Loader: func(context.Context, LoadParams) ([]Entry, error) {
				t.Error("取消后的调用不应继续回源")
				return nil, nil
			}}}, WithMetrics(metrics))
			if err != nil {
				t.Fatal(err)
			}
			policy := RebuildContextInheritCancel
			_, err = m.GetOrRefreshWithOptions(ctx, "tc:policy", nil, LoadThroughOptions{ContextPolicy: &policy})
			policy = RebuildContextIgnoreCancel
			synctest.Wait()
			if !errors.Is(err, context.Canceled) || metrics.refresh.Load() != 0 {
				t.Fatalf("error=%v, refreshes=%d, want canceled without dispatch", err, metrics.refresh.Load())
			}
		})
	})
	client := collectionTestClient(t, "memory")
	for _, mutate := range []bool{false, true} {
		name := "unchanged"
		if mutate {
			name = "reuse_after_return"
		}
		t.Run(name, func(t *testing.T) {
			ctx, timeout := context.WithTimeout(t.Context(), 5*time.Second)
			defer timeout()
			caller, cancel := context.WithCancel(ctx)
			defer cancel()
			var loaded atomic.Int32
			finished := make(chan struct{})
			metrics := &firstRefreshMetrics{first: func() { close(finished) }}
			// 屏障只受测试期限约束，确保调用方改写策略时后台仍停留在申请锁的步骤。
			store := &delayedAcquireStore{
				RedisStore: NewRedisStore(client), gateCtx: ctx,
				started: make(chan struct{}), release: make(chan struct{}),
			}
			manager, err := NewManager(store, []Target{{Key: "policy", Loader: func(context.Context, LoadParams) ([]Entry, error) {
				loaded.Add(1)
				return nil, errors.New("取消后的调用不应继续回源")
			}}}, WithMetrics(metrics))
			if err != nil {
				t.Fatal(err)
			}
			// 明确等到后台开始申请刷新锁再取消，避免依赖 goroutine 的调度顺序。
			policy := RebuildContextInheritCancel
			done := make(chan error, 1)
			go func() {
				_, err := manager.GetOrRefreshWithOptions(caller, "tc:policy", nil, LoadThroughOptions{ContextPolicy: &policy})
				done <- err
			}()
			if err := waitForRefreshSignal(ctx, store.started); err != nil {
				t.Fatal(err)
			}
			cancel()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatalf("error=%v, want context.Canceled", err)
			}
			if mutate {
				policy = RebuildContextIgnoreCancel
			}
			close(store.release)
			if err := waitForRefreshSignal(ctx, finished); err != nil {
				t.Fatal(err)
			}
			if loaded.Load() != 0 {
				t.Fatalf("Loader calls=%d, want 0", loaded.Load())
			}
		})
	}
}

func TestManagerValidatesEmptyHashKeyType(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	type hashField string
	cases := []struct {
		name  string
		value any
		valid bool
	}{
		{name: "empty_integer_keys", value: map[int]string{}},
		{name: "nil_integer_keys", value: map[int]string(nil)},
		{name: "nonempty_integer_keys", value: map[int]string{1: "bad"}},
		{name: "empty_string_keys", value: map[string]string{}, valid: true},
		{name: "empty_named_string_keys", value: map[hashField]string{}, valid: true},
		{name: "nil_value", value: nil, valid: true},
	}
	for _, fullPrefix := range []bool{false, true} {
		scope := "fixed"
		if fullPrefix {
			scope = "full_prefix"
		}
		t.Run(scope, func(t *testing.T) {
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					logicalKey := "hash:" + scope + ":" + tc.name
					requestKey := "tc:" + logicalKey
					businessKey := requestKey
					if fullPrefix {
						logicalKey += ":"
						requestKey += ":"
						businessKey = requestKey + "row"
					}
					oldTTL := 10 * time.Minute
					if err := client.HSet(t.Context(), businessKey, "old", "preserve").Err(); err != nil {
						t.Fatal(err)
					}
					if err := client.PExpire(t.Context(), businessKey, oldTTL).Err(); err != nil {
						t.Fatal(err)
					}
					store := NewRedisStore(client)
					// 两个 Manager 提交流程都应保留 Store 对字符串 map key 的原有要求。
					if !tc.valid {
						err := store.ApplyMutation(t.Context(), StoreMutation{WriteEntries: []Entry{{Key: businessKey, Type: TypeHash, Value: tc.value}}})
						if err == nil {
							t.Fatal("Store accepted invalid Hash key type")
						}
					}
					manager, err := NewManager(store, []Target{{Key: logicalKey, Type: TypeHash, TTL: time.Minute, Loader: func(context.Context, LoadParams) ([]Entry, error) {
						return []Entry{{Key: businessKey, Value: tc.value}}, nil
					}}})
					if err != nil {
						t.Fatal(err)
					}
					err = manager.RefreshByKey(t.Context(), requestKey)
					markerKey := manager.emptyCollectionKey(businessKey)
					if tc.valid {
						if err != nil {
							t.Fatal(err)
						}
						if exists := client.Exists(t.Context(), businessKey).Val(); exists != 0 {
							t.Fatal("空集合快照未清除旧 Hash")
						}
						if exists := client.Exists(t.Context(), markerKey).Val(); exists != 1 {
							t.Fatal("合法空 Hash 缺少集合占位")
						}
						var value map[string]string
						result, err := manager.GetState(t.Context(), businessKey, &value)
						if err != nil || result.State != LookupStateHit || len(value) != 0 {
							t.Fatalf("result=%+v value=%v error=%v", result, value, err)
						}
						return
					}
					if err == nil || !strings.Contains(err.Error(), "Hash缓存值必须使用字符串类型的map key") {
						t.Errorf("error=%v, want Hash key type error", err)
					}
					values, readErr := client.HGetAll(t.Context(), businessKey).Result()
					if readErr != nil {
						t.Fatal(readErr)
					}
					if len(values) != 1 || values["old"] != "preserve" {
						t.Errorf("old Hash=%v, want old=preserve", values)
					}
					if ttl := client.PTTL(t.Context(), businessKey).Val(); ttl != oldTTL {
						t.Errorf("old TTL=%s, want %s", ttl, oldTTL)
					}
					if exists := client.Exists(t.Context(), markerKey).Val(); exists != 0 {
						t.Error("非法 Hash 被写成空集合占位")
					}
				})
			}
		})
	}
}

// fieldCommitStore 模拟自定义 Store 在完成字段提交后复用传入的切片。
type fieldCommitStore struct {
	*RedisStore
	reused atomic.Bool // reused 确认本次回读前确实发生了切片改写
}

// DeleteHashFields 先按原请求删除字段，再改写切片以暴露与回读参数的共享。
func (s *fieldCommitStore) DeleteHashFields(ctx context.Context, guards []LockGuard, key, registryKey string, fields []string) error {
	if err := s.RedisStore.DeleteHashFields(ctx, guards, key, registryKey, fields); err != nil {
		return err
	}
	fields[0] = "other"
	s.reused.Store(true)
	return nil
}

// ReplaceFieldsWithEmpty 保留原字段组合的负缓存，只改写提交后的字段切片。
func (s *fieldCommitStore) ReplaceFieldsWithEmpty(ctx context.Context, guards []LockGuard, key, registryKey, fieldsID string, fields []string, ttl time.Duration) error {
	if err := s.RedisStore.ReplaceFieldsWithEmpty(ctx, guards, key, registryKey, fieldsID, fields, ttl); err != nil {
		return err
	}
	fields[0] = "other"
	s.reused.Store(true)
	return nil
}

// TestManagerOwnsHashCommitFields 验证空结果提交后，回读仍局限于最初请求的字段。
func TestManagerOwnsHashCommitFields(t *testing.T) {
	for _, allowEmpty := range []bool{false, true} {
		name, want := "delete_fields", LookupStateMiss
		if allowEmpty {
			name, want = "replace_with_empty", LookupStateEmpty
		}
		t.Run(name, func(t *testing.T) {
			server := runStandaloneRedis(t)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = client.Close() })

			// 仅 other 有值。若回读沿用 Store 改写的切片，就会错误命中并泄露该值。
			const key = "tc:profile"
			if err := client.HSet(t.Context(), key, "other", "secret").Err(); err != nil {
				t.Fatal(err)
			}
			store := &fieldCommitStore{RedisStore: NewRedisStore(client)}
			manager, err := NewManager(store, []Target{{
				Key: "profile", Type: TypeHash, AllowEmptyMarker: allowEmpty,
				Loader: func(context.Context, LoadParams) ([]Entry, error) {
					return nil, nil
				},
			}})
			if err != nil {
				t.Fatal(err)
			}

			// 两种提交都必须实际发生，且不能改写调用方的字段或把其它列填入结果。
			opts := LoadThroughOptions{Fields: []string{"name"}}
			var value map[string]string
			got, err := manager.LoadThroughWithOptions(t.Context(), key, &value, opts)
			if err != nil {
				t.Fatal(err)
			}
			if !store.reused.Load() || !got.Refreshed || got.State != want {
				t.Errorf("lookup=%+v, reused=%t, want refreshed %s after field reuse", got, store.reused.Load(), want)
			}
			if len(value) != 0 || opts.Fields[0] != "name" {
				t.Errorf("value=%v, fields=%v, want no data for name", value, opts.Fields)
			}
			// 避免因误删其它字段而得到看似正确的未命中结果。
			other, err := client.HGet(t.Context(), key, "other").Result()
			if err != nil || other != "secret" {
				t.Errorf("other=%q, err=%v, want original value", other, err)
			}
		})
	}
}
