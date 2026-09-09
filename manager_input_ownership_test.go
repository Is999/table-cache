package tablecache

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// refreshCompletionMetrics 在真实初读后取消请求，并通知测试后台 flight 已结束。
type refreshCompletionMetrics struct {
	done   chan struct{}
	cancel context.CancelFunc
}

func (m *refreshCompletionMetrics) RecordRefresh(context.Context, string, string, time.Duration) {
	close(m.done)
}
func (*refreshCompletionMetrics) RecordCacheHit(context.Context, string)                 {}
func (*refreshCompletionMetrics) RecordCacheMiss(context.Context, string)                {}
func (*refreshCompletionMetrics) RecordLockFailed(context.Context, string)               {}
func (*refreshCompletionMetrics) RecordLookupState(context.Context, string, LookupState) {}
func (m *refreshCompletionMetrics) RecordLookupRefreshTriggered(context.Context, string) {
	m.cancel()
}

func TestManagerOwnsLoadThroughContextPolicy(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	// 单 P 让已取消的调用先退出等待，再让后台 flight 消费已发布的参数。
	previous := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(previous)
	for _, mutate := range []bool{false, true} {
		name := "unchanged"
		if mutate {
			name = "reuse_after_return"
		}
		t.Run(name, func(t *testing.T) {
			var loaded atomic.Int32
			ctx, cancel := context.WithCancel(testContext())
			defer cancel()
			metrics := &refreshCompletionMetrics{done: make(chan struct{}), cancel: cancel}
			manager, err := NewManager(NewRedisStore(client), []Target{{Key: "policy", Loader: func(context.Context, LoadParams) ([]Entry, error) {
				loaded.Add(1)
				return nil, errors.New("取消后的调用不应继续回源")
			}}}, WithMetrics(metrics))
			if err != nil {
				t.Fatal(err)
			}
			policy := RebuildContextInheritCancel
			_, err = manager.GetOrRefreshWithOptions(ctx, "tc:policy", nil, LoadThroughOptions{ContextPolicy: &policy})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("error=%v, want context.Canceled", err)
			}
			// 方法返回后复用调用方变量，不得改变已发布的取消语义。
			if mutate {
				policy = RebuildContextIgnoreCancel
			}
			select {
			case <-metrics.done:
			case <-time.After(time.Second):
				t.Fatal("后台刷新未结束")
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
					if err := client.HSet(testContext(), businessKey, "old", "preserve").Err(); err != nil {
						t.Fatal(err)
					}
					if err := client.PExpire(testContext(), businessKey, oldTTL).Err(); err != nil {
						t.Fatal(err)
					}
					store := NewRedisStore(client)
					// 两个 Manager 提交流程都应保留 Store 对字符串 map key 的原有要求。
					if !tc.valid {
						err := store.ApplyMutation(testContext(), StoreMutation{WriteEntries: []Entry{{Key: businessKey, Type: TypeHash, Value: tc.value}}})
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
					err = manager.RefreshByKey(testContext(), requestKey)
					markerKey := manager.emptyCollectionKey(businessKey)
					if tc.valid {
						if err != nil {
							t.Fatal(err)
						}
						if exists := client.Exists(testContext(), businessKey).Val(); exists != 0 {
							t.Fatal("空集合快照未清除旧 Hash")
						}
						if exists := client.Exists(testContext(), markerKey).Val(); exists != 1 {
							t.Fatal("合法空 Hash 缺少集合占位")
						}
						var value map[string]string
						result, err := manager.GetState(testContext(), businessKey, &value)
						if err != nil || result.State != LookupStateHit || len(value) != 0 {
							t.Fatalf("result=%+v value=%v error=%v", result, value, err)
						}
						return
					}
					if err == nil || !strings.Contains(err.Error(), "Hash缓存值必须使用字符串类型的map key") {
						t.Errorf("error=%v, want Hash key type error", err)
					}
					values, readErr := client.HGetAll(testContext(), businessKey).Result()
					if readErr != nil {
						t.Fatal(readErr)
					}
					if len(values) != 1 || values["old"] != "preserve" {
						t.Errorf("old Hash=%v, want old=preserve", values)
					}
					if ttl := client.PTTL(testContext(), businessKey).Val(); ttl != oldTTL {
						t.Errorf("old TTL=%s, want %s", ttl, oldTTL)
					}
					if exists := client.Exists(testContext(), markerKey).Val(); exists != 0 {
						t.Error("非法 Hash 被写成空集合占位")
					}
				})
			}
		})
	}
}
