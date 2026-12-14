package tablecache

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/redis/go-redis/v9"
)

// TestManagerLookupMissPreservesLoaderKeyParts 验证命中阶段延迟解析不会改变真实回源的参数，空段仍按原位置保留。
func TestManagerLookupMissPreservesLoaderKeyParts(t *testing.T) {
	for _, test := range []struct {
		name   string   // name 区分成员、固定 key 和前缀全量入口。
		target string   // target 是未拼 Manager 命名空间的注册 key。
		key    string   // key 使用实际 Redis key，使 miss 获准执行回源。
		parts  []string // parts 包含有意义的空段；固定 key 与全量入口仍收到非 nil 空切片。
	}{
		{name: "prefix_member", target: "lookup:", key: "tc:lookup:tenant::42:user:", parts: []string{"tenant", "", "42", "user", ""}},
		{name: "fixed", target: "lookup", key: "tc:lookup", parts: []string{}},
		{name: "full_prefix", target: "lookup:", key: "tc:lookup:", parts: []string{}},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := runStandaloneRedis(t)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = client.Close() })
			observed := make(chan LoadParams, 1) // observed 在 Loader 返回前发布完整参数，主测试不直接读取异步可写状态。
			manager, err := newTestManager(NewRedisStore(client), []Target{{
				Index: "lookup", Key: test.target, Type: TypeString,
				Loader: func(_ context.Context, params LoadParams) ([]Entry, error) {
					select {
					case observed <- params:
					default:
						return nil, errors.New("unexpected repeated Loader call")
					}
					if test.name == "full_prefix" {
						// 空全量快照只清理成员，不为前缀根生成业务值。
						return nil, nil
					}
					return []Entry{{Key: params.Key, Value: "loaded"}}, nil
				},
			}})
			if err != nil {
				t.Fatal(err)
			}
			var value string // value 同时核对默认读穿完成后的真实 Redis 回读。
			result, err := manager.GetOrRefresh(t.Context(), test.key, &value)
			if err != nil || !result.Refreshed {
				t.Fatalf("GetOrRefresh() = %+v, %v", result, err)
			}
			select {
			case params := <-observed:
				if params.Key != test.key || params.Target.Key != "tc:"+test.target || params.Index != "lookup" {
					t.Fatalf("Loader identity = %+v", params)
				}
				if params.KeyParts == nil || !slices.Equal(params.KeyParts, test.parts) {
					t.Fatalf("Loader KeyParts = %#v, want %#v", params.KeyParts, test.parts)
				}
			default:
				t.Fatal("cache miss did not enter Loader")
			}
			if test.name == "full_prefix" {
				if result.State != LookupStateMiss || value != "" {
					t.Fatalf("empty prefix result = %+v, value %q", result, value)
				}
			} else if result.State != LookupStateHit || value != "loaded" {
				t.Fatalf("refreshed result = %+v, value %q", result, value)
			}
		})
	}
}

// TestManagerPrefixLookupOrder 验证前缀查找与展示顺序相互独立，缺口不能匹配相邻目标。
func TestManagerPrefixLookupOrder(t *testing.T) {
	targets := []Target{
		{Index: "z", Key: "z:", Type: TypeString},
		{Index: "aa", Key: "aa:", Type: TypeString},
		{Index: "a", Key: "a:", Type: TypeString},
	}
	manager, err := NewManager(&batchReadStore{}, targets)
	if err != nil {
		t.Fatal(err)
	}
	items := manager.Items()
	for i, target := range targets {
		if items[i].Key != defaultPhysicalKey(target.Key) {
			t.Fatalf("Items()[%d] = %+v", i, items[i])
		}
		for _, key := range []string{items[i].Key, items[i].Key + "42:1"} {
			got, err := manager.resolvePhysical(key, nil)
			if err != nil || got.Index != target.Index {
				t.Errorf("resolvePhysical(%q) = %q, %v", key, got.Index, err)
			}
		}
	}
	for _, key := range []string{"tc:0", "tc:a", "tc:ab:1", "tc:zz:1"} {
		if _, err := manager.GetState(t.Context(), key, nil); !errors.Is(err, ErrTargetNotFound) {
			t.Errorf("GetState(%q) error = %v", key, err)
		}
	}
}

// BenchmarkManagerPrefixLookup 用等长前缀的末项命中衡量目标数量对公开查询的影响。
func BenchmarkManagerPrefixLookup(b *testing.B) {
	for _, count := range []int{1, 100, 1000} {
		b.Run(fmt.Sprintf("targets=%d", count), func(b *testing.B) {
			targets := make([]Target, count)
			for i := range targets {
				name := fmt.Sprintf("users%04d", i)
				targets[i] = Target{Index: name, Key: name + ":", Type: TypeString}
			}
			manager, err := NewManager(&batchReadStore{}, targets)
			if err != nil {
				b.Fatal(err)
			}
			key := defaultPhysicalKey(targets[count-1].Key) + "42"
			var value string
			b.ReportAllocs()
			for b.Loop() {
				result, err := manager.GetState(b.Context(), key, &value)
				if err != nil || result.State != LookupStateHit || value != "cached" {
					b.Fatalf("GetState() = %+v, %v, value %q", result, err, value)
				}
			}
		})
	}
}

// BenchmarkManagerLookupHit 分离网络成本，比较固定 key 和多段前缀 key 在公开命中入口中的分配。
func BenchmarkManagerLookupHit(b *testing.B) {
	for _, prefix := range []bool{false, true} {
		name := "fixed"
		targetKey := "lookup"
		key := "tc:lookup"
		if prefix {
			name = "prefix"
			targetKey = "lookup:"
			key = "tc:lookup:tenant:42:user:7"
		}
		b.Run(name, func(b *testing.B) {
			for _, mode := range []string{"get_state", "with_marker", "without_marker", "loader_override"} {
				b.Run(mode, func(b *testing.B) {
					// 命中 Store 不进入回源，覆盖 Loader 仅用于验证隔离选项的热路径成本。
					options := LoadThroughOptions{}
					if mode == "loader_override" {
						options.Loader = func(context.Context, LoadParams) ([]Entry, error) {
							return nil, nil
						}
					}
					manager, err := NewManager(&batchReadStore{}, []Target{{
						Index: "lookup", Key: targetKey, Type: TypeString,
						AllowEmptyMarker: mode == "with_marker",
					}})
					if err != nil {
						b.Fatal(err)
					}
					var value string // value 复用调用方接收对象，计入解码而不计入业务对象创建。
					b.ReportAllocs()
					if mode == "get_state" {
						for b.Loop() {
							result, err := manager.GetState(b.Context(), key, &value)
							if err != nil || result.State != LookupStateHit || value != "cached" {
								b.Fatalf("GetState() = %+v, %v, value %q", result, err, value)
							}
						}
						return
					}
					for b.Loop() {
						result, err := manager.GetOrRefreshWithOptions(b.Context(), key, &value, options)
						if err != nil || result.State != LookupStateHit || value != "cached" {
							b.Fatalf("GetOrRefreshWithOptions() = %+v, %v, value %q", result, err, value)
						}
					}
				})
			}
		})
	}
}
