package tablecache

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/redis/go-redis/v9"
)

// batchReadStore 将命中读取留在进程内，避免网络耗时掩盖 Manager 的批量调度成本。
type batchReadStore struct {
	neverOwnedStore // 命中基准不进入刷新，其余方法保持无写入的测试实现。
}

// Read 固定返回已缓存值，使每个批量条目均经过公开读穿入口的命中分支。
func (*batchReadStore) Read(context.Context, string, CacheType) (any, error) {
	return "cached", nil
}

// batchObservedStore 在公开读取边界注入延迟和失败，检验实际批量调用的调度和结果归属。
type batchObservedStore struct {
	batchReadStore
	read func(context.Context, string) (any, error) // read 仅接收当前 key，测试不改写注册配置或 Manager 内部状态。
}

// Read 按测试给出的时序返回业务值或读取错误。
func (s *batchObservedStore) Read(ctx context.Context, key string, _ CacheType) (any, error) {
	return s.read(ctx, key)
}

// TestManagerBatchSlowItemPreservesProgress 验证慢项只占用一个并发槽，其余项继续完成且结果按输入排列。
func TestManagerBatchSlowItemPreservesProgress(t *testing.T) {
	const size = 32       // size 大于并发度，使测试必须复用 worker 才能完成其余条目。
	const concurrency = 4 // concurrency 也是读取边界允许观察到的最大活跃数。
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	started := make(chan struct{}, size)    // started 通知读取已占用并发槽。
	releaseBatch := make(chan struct{})     // releaseBatch 等首组占满后统一放行，避免快速命中掩盖超并发。
	releaseSlow := make(chan struct{})      // releaseSlow 保持首项未完成，检查其余索引是否被静态分片阻塞。
	othersDone := make(chan struct{})       // othersDone 在除首项外所有读取均结束时关闭。
	seen := make([]atomic.Int32, size)      // seen 按业务 key 记录执行次数，捕获遗漏和重复领取。
	var active, peak, finished atomic.Int32 // active/peak 记录活跃槽数，finished 只统计非首项。
	readErr := errors.New("read failed")
	store := &batchObservedStore{read: func(ctx context.Context, key string) (any, error) {
		index, err := strconv.Atoi(strings.TrimPrefix(key, "tc:batch:"))
		if err != nil || index < 0 || index >= size {
			return nil, fmt.Errorf("unexpected key %q", key)
		}
		seen[index].Add(1)
		current := active.Add(1)
		for previous := peak.Load(); current > previous && !peak.CompareAndSwap(previous, current); previous = peak.Load() {
		}
		defer active.Add(-1)
		if index != 0 {
			defer func() {
				if finished.Add(1) == size-1 {
					close(othersDone)
				}
			}()
		}
		started <- struct{}{}
		select {
		case <-releaseBatch:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if index == 0 {
			select {
			case <-releaseSlow:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		if index == 1 {
			return nil, readErr
		}
		return key, nil
	}}
	manager, err := NewManager(store, []Target{{Index: "batch", Key: "batch:", Type: TypeString, AllowEmptyMarker: true}})
	if err != nil {
		t.Fatal(err)
	}
	items := make([]LoadThroughItem, size)
	for index := range items {
		items[index] = LoadThroughItem{Key: fmt.Sprintf("tc:batch:%d", index), Dest: new(string)}
	}
	completed := make(chan []LoadThroughBatchResult, 1) // completed 发布 Wait 返回后的完整结果，避免读取仍在写入的切片。
	go func() {
		completed <- manager.LoadThroughBatchWithBatchOptions(ctx, items, LoadThroughBatchOptions{Concurrency: concurrency})
	}()
	for range concurrency {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("first group of reads did not fill the configured concurrency")
		}
	}
	close(releaseBatch)
	select {
	case <-othersDone:
	case <-ctx.Done():
		t.Fatal("slow first item blocked later inputs")
	}
	close(releaseSlow)
	var results []LoadThroughBatchResult
	select {
	case results = <-completed:
	case <-ctx.Done():
		t.Fatal("batch did not return after all reads completed")
	}
	if got := peak.Load(); got != concurrency {
		t.Fatalf("peak concurrent reads = %d, want %d", got, concurrency)
	}
	if len(results) != len(items) {
		t.Fatalf("result count = %d, want %d", len(results), len(items))
	}
	for index, result := range results {
		if result.Key != items[index].Key || seen[index].Load() != 1 {
			t.Fatalf("result[%d] = %+v, executions = %d", index, result, seen[index].Load())
		}
		if index == 1 {
			if !errors.Is(result.Error, readErr) {
				t.Fatalf("result[%d].Error = %v, want read failure", index, result.Error)
			}
			continue
		}
		if result.Error != nil || result.LookupResult.State != LookupStateHit || *items[index].Dest.(*string) != items[index].Key {
			t.Fatalf("result[%d] = %+v, value = %q", index, result, *items[index].Dest.(*string))
		}
	}
}

// TestManagerPreCanceledRefreshBatch 验证取消发生在批次入口时不创建逐键刷新任务。
func TestManagerPreCanceledRefreshBatch(t *testing.T) {
	for _, mode := range []string{"keys", "all"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const size = 128
				var loads atomic.Int32
				metrics := &recordingMetrics{}
				targets := make([]Target, size)
				keys := make([]string, size)
				for i := range targets {
					key := "cancel-" + strconv.Itoa(i)
					keys[i] = defaultKeyPrefix + key
					targets[i] = Target{Key: key, Type: TypeString, RefreshAll: true,
						Loader: func(context.Context, LoadParams) ([]Entry, error) {
							loads.Add(1)
							return nil, nil
						},
					}
				}
				m, err := NewManager(&batchReadStore{}, targets, WithRefreshConcurrency(1), WithMetrics(metrics))
				if err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				var rows []RefreshBatchResult
				if mode == "all" {
					rows = m.RefreshAllDetailed(ctx)
				} else {
					rows = m.RefreshByKeysDetailed(ctx, keys)
				}
				// 等所有已启动的异步回调停止运行，防止只在批次返回瞬间读计数而漏检。
				synctest.Wait()
				if len(rows) != size {
					t.Fatalf("got %d results, want %d", len(rows), size)
				}
				for i, row := range rows {
					if row.Key != keys[i] || !errors.Is(row.Error, context.Canceled) {
						t.Fatalf("result[%d]=%+v, want %s canceled", i, row, keys[i])
					}
				}
				if metrics.refresh.Load() != 0 || loads.Load() != 0 {
					t.Fatalf("pre-canceled batch started %d refreshes and %d loads, want none", metrics.refresh.Load(), loads.Load())
				}
			})
		})
	}
}

// TestManagerRefreshBatchIgnoreCancelCompletesAll 验证调用方在首项回源时取消后，批量刷新仍执行所有 IgnoreCancel 目标。
func TestManagerRefreshBatchIgnoreCancelCompletesAll(t *testing.T) {
	for _, mode := range []string{"all", "keys"} {
		t.Run(mode, func(t *testing.T) {
			server := runStandaloneRedis(t)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = client.Close() })
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			const size = 8 // size 大于并发上限，确保取消后仍有尚未领取的目标。
			targets := make([]Target, size)
			keys := make([]string, size)
			var calls atomic.Int32 // calls 验证取消没有让调度层丢弃后续目标。
			for index := range targets {
				key := fmt.Sprintf("cancel-batch-%d", index)
				keys[index] = "tc:" + key
				targets[index] = Target{
					Index: key, Key: key, Type: TypeString, RefreshAll: true,
					Loader: func(loaderCtx context.Context, params LoadParams) ([]Entry, error) {
						if calls.Add(1) == 1 {
							cancel()
						}
						if err := loaderCtx.Err(); err != nil {
							return nil, err
						}
						return []Entry{{Key: params.Key, Value: params.Key}}, nil
					},
				}
			}
			manager, err := NewManager(NewRedisStore(client), targets, WithRefreshConcurrency(2), WithRebuildContextPolicy(RebuildContextIgnoreCancel))
			if err != nil {
				t.Fatal(err)
			}
			var results []RefreshBatchResult // results 使用两个公开入口共同的逐项契约检查。
			if mode == "all" {
				results = manager.RefreshAllDetailed(ctx)
			} else {
				results = manager.RefreshByKeysDetailed(ctx, keys)
			}
			if len(results) != size || calls.Load() != size {
				t.Fatalf("results = %d, loader calls = %d, want %d", len(results), calls.Load(), size)
			}
			for index, result := range results {
				if result.Key != keys[index] || result.Error != nil {
					t.Errorf("result[%d] = %+v, want successful %s", index, result, keys[index])
				}
				if value, err := client.Get(t.Context(), keys[index]).Result(); err != nil || value != keys[index] {
					t.Errorf("GET %s = %q, %v", keys[index], value, err)
				}
			}
		})
	}
}

// TestManagerIsFixedKeyUsesRegisteredScope 验证索引查询仍接受逻辑 key，且不会把前缀或展示模板当作固定 key。
func TestManagerIsFixedKeyUsesRegisteredScope(t *testing.T) {
	manager, err := NewManager(&batchReadStore{}, []Target{
		{Index: "fixed", Key: "fixed", Type: TypeString},
		{Index: "users", Key: "users:", KeyTitle: "users:{id}", Type: TypeString},
	})
	if err != nil {
		t.Fatal(err)
	}
	for key, want := range map[string]bool{
		"fixed": true, "tc:fixed": true, " tc:fixed ": true,
		"": false, "tc:users:": false, "users:1": false, "tc:users:{id}": false,
	} {
		if got := manager.IsFixedKey(key); got != want {
			t.Errorf("IsFixedKey(%q) = %v, want %v", key, got, want)
		}
	}
}

// BenchmarkManagerLoadThroughBatchHit 衡量无网络等待时的批量命中吞吐与分配，按一整批计费。
func BenchmarkManagerLoadThroughBatchHit(b *testing.B) {
	for _, size := range []int{100, 1000} {
		for _, concurrency := range []int{1, 32, 256} {
			b.Run(fmt.Sprintf("items=%d/concurrency=%d", size, concurrency), func(b *testing.B) {
				// 开启空值占位使命中分支只读取业务值；基准不测无 marker 配置的 generation 采样。
				manager, err := NewManager(&batchReadStore{}, []Target{{
					Index:            "batch-hit",
					Key:              "batch-hit",
					Type:             TypeString,
					AllowEmptyMarker: true,
				}})
				if err != nil {
					b.Fatal(err)
				}
				// 每项独占目标指针；并发读取不会共享可写的业务结果。
				items := make([]LoadThroughItem, size)
				for index := range items {
					items[index] = LoadThroughItem{Key: "tc:batch-hit", Dest: new(string)}
				}
				options := LoadThroughBatchOptions{Concurrency: concurrency}
				b.ReportAllocs()
				for b.Loop() {
					results := manager.LoadThroughBatchWithBatchOptions(b.Context(), items, options)
					if len(results) != size || results[size-1].Error != nil || results[size-1].LookupResult.State != LookupStateHit {
						b.Fatalf("unexpected final batch result: %+v", results)
					}
				}
			})
		}
	}
}

// TestManagerRegistrationConflicts 验证同一批有多处错误时仍按注册顺序报告第一个冲突。
func TestManagerRegistrationConflicts(t *testing.T) {
	for _, test := range []struct {
		name string   // name 标识冲突类型及先后顺序。
		keys []string // keys 是未拼命名空间的逻辑 key。
		want string   // want 包含首个冲突的完整物理 key。
	}{
		{"duplicate_fixed", []string{"a", "a "}, "目标key重复: tc:a"},
		{"duplicate_prefix", []string{"a:", " a:"}, "目标key重复: tc:a:"},
		{"parent_first", []string{"a:", "a:b:child", "x", "x"}, "重叠: tc:a: <-> tc:a:b:child"},
		{"parent_last", []string{"a:z", "a:a:", "a:"}, "重叠: tc:a:z <-> tc:a:"},
		{"nested_prefix", []string{"a::b:", "a::"}, "重叠: tc:a::b: <-> tc:a::"},
		{"before_invalid", []string{"a:", "a:1", ""}, "重叠: tc:a: <-> tc:a:1"},
	} {
		t.Run(test.name, func(t *testing.T) {
			targets := make([]Target, len(test.keys))
			for i, key := range test.keys {
				targets[i] = Target{Index: strconv.Itoa(i), Key: key}
			}
			if _, err := NewManager(&batchReadStore{}, targets); err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("NewManager() error = %v, want %q", err, test.want)
			}
		})
	}
	// 同一项同时重复 Index 和 key 时，Index 错误优先。
	_, err := NewManager(&batchReadStore{}, []Target{{Key: "dup"}, {Key: "dup"}})
	if err == nil || !strings.Contains(err.Error(), "目标index重复: dup") {
		t.Fatalf("duplicate index error = %v", err)
	}
}

// BenchmarkNewManager 分别量化纯固定和固定、前缀混合注册的成本，不包含 Redis I/O。
func BenchmarkNewManager(b *testing.B) {
	for _, size := range []int{10, 1000} {
		for _, kind := range []string{"fixed", "mixed", "prefix"} {
			b.Run(fmt.Sprintf("%s/targets=%d", kind, size), func(b *testing.B) {
				targets := make([]Target, size)
				for i := range targets {
					key := fmt.Sprintf("tenant:%04d", size-i)
					if kind == "prefix" || (kind == "mixed" && i%2 == 0) {
						key += ":"
					}
					targets[i] = Target{Index: strconv.Itoa(i), Key: key}
				}
				store := &batchReadStore{}
				b.ReportAllocs()
				for b.Loop() {
					if _, err := NewManager(store, targets); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

// BenchmarkManagerIsFixedKey 衡量目标数增长后末项查询成本，构造期校验不计入基准。
func BenchmarkManagerIsFixedKey(b *testing.B) {
	for _, size := range []int{1, 100, 1000} {
		b.Run(fmt.Sprintf("targets=%d", size), func(b *testing.B) {
			// 固定 key 互不重叠，末项在顺序扫描实现中需要检查全部目标。
			targets := make([]Target, size)
			for index := range targets {
				key := fmt.Sprintf("fixed-%04d", index)
				targets[index] = Target{Index: key, Key: key, Type: TypeString}
			}
			manager, err := NewManager(&batchReadStore{}, targets)
			if err != nil {
				b.Fatal(err)
			}
			key := "tc:" + targets[size-1].Key
			b.ReportAllocs()
			for b.Loop() {
				if !manager.IsFixedKey(key) {
					b.Fatalf("IsFixedKey(%q) = false", key)
				}
			}
		})
	}
}
