package tablecache

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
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
	ctx, cancel := context.WithTimeout(testContext(), 5*time.Second)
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

// TestManagerRefreshBatchIgnoreCancelCompletesAll 验证调用方在首项回源时取消后，批量刷新仍执行所有 IgnoreCancel 目标。
func TestManagerRefreshBatchIgnoreCancelCompletesAll(t *testing.T) {
	for _, mode := range []string{"all", "keys"} {
		t.Run(mode, func(t *testing.T) {
			server := runStandaloneRedis(t)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = client.Close() })
			ctx, cancel := context.WithCancel(testContext())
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
				if value, err := client.Get(testContext(), keys[index]).Result(); err != nil || value != keys[index] {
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
				b.ResetTimer()
				for range b.N {
					results := manager.LoadThroughBatchWithBatchOptions(testContext(), items, options)
					if len(results) != size || results[size-1].Error != nil || results[size-1].LookupResult.State != LookupStateHit {
						b.Fatalf("unexpected final batch result: %+v", results)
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
			b.ResetTimer()
			for range b.N {
				if !manager.IsFixedKey(key) {
					b.Fatalf("IsFixedKey(%q) = false", key)
				}
			}
		})
	}
}
