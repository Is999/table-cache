package tablecache

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// prefixIndexBenchmarkHook 只模拟 Pipeline 成功，隔离组装开销；不发起连接或改变 Redis 数据。
type prefixIndexBenchmarkHook struct{}

func (prefixIndexBenchmarkHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (prefixIndexBenchmarkHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return next
}

// ProcessPipelineHook 隔离传输和 Redis 执行成本，保留 Eval 参数组装与队列消费。
func (prefixIndexBenchmarkHook) ProcessPipelineHook(redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(context.Context, []redis.Cmder) error { return nil }
}

// BenchmarkRedisPrefixIndexGroups 比较恰好 64 条命令和每分片跨批的分配，含真实 Cluster slot 校验和锁参数。
func BenchmarkRedisPrefixIndexGroups(b *testing.B) {
	client := redis.NewClient(&redis.Options{Addr: "unused:6379"})
	client.AddHook(prefixIndexBenchmarkHook{})
	b.Cleanup(func() { _ = client.Close() })
	// 复用现有 master 能力装饰器，使基准执行与 Cluster 相同的本地 key 校验。
	store := NewRedisStore(&testMasterScanner{UniversalClient: client, clusterOptions: &redis.ClusterOptions{}})
	for _, members := range []int{1, 257} {
		for _, guarded := range []bool{false, true} {
			b.Run(fmt.Sprintf("members=%d/guarded=%t", members, guarded), func(b *testing.B) {
				groups := make(map[int][]string, prefixIndexShardCount)
				for shard := range prefixIndexShardCount {
					values := make([]string, members)
					for member := range members {
						values[member] = fmt.Sprintf("tc:{index-bench}:%d:%d", shard, member)
					}
					groups[shard] = values
				}
				var guards []LockGuard
				if guarded {
					guards = []LockGuard{{Key: "tcm:{index-bench}:lock", Owner: "benchmark-owner"}}
				}
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					if err := store.writePrefixIndexGroups(testContext(), "tcm:{index-bench}:pidx", time.Minute, groups, nil, guards, false); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

// BenchmarkCleanLockGuards 衡量固定 key 单锁与前缀双锁的清理开销。
func BenchmarkCleanLockGuards(b *testing.B) {
	guards := []LockGuard{
		{Key: "tcm:{guards}:refresh", Owner: "refresh-owner"},
		{Key: "tcm:{guards}:commit", Owner: "commit-owner"},
	}
	for _, count := range []int{1, 2} {
		b.Run(fmt.Sprintf("guards=%d", count), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				result, err := cleanLockGuards(guards[:count])
				if err != nil || len(result) != count {
					b.Fatalf("cleanLockGuards() = %v, %v", result, err)
				}
			}
		})
	}
}
