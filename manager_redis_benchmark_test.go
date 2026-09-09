package tablecache

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// BenchmarkManagerRedisBatchHit 测量真实 Redis 上的整批命中，包含连接池等待、网络、解析与 Manager 调度。
func BenchmarkManagerRedisBatchHit(b *testing.B) {
	for _, topology := range []string{"single", "cluster"} {
		b.Run(topology, func(b *testing.B) {
			client := collectionTestClient(b, topology)
			for _, marker := range []bool{false, true} {
				b.Run(fmt.Sprintf("empty-marker=%t", marker), func(b *testing.B) {
					// 固定目标只命中一个槽；关闭空值占位时仍包含默认完成代际采样的网络开销。
					prefix := fmt.Sprintf("bench:{tablecache-batch}:%d:", time.Now().UnixNano())
					key := prefix + "item"
					manager, err := NewManager(NewRedisStore(client), []Target{{
						Index: "batch", Key: "item", Type: TypeString, AllowEmptyMarker: marker,
					}}, WithKeyPrefix(prefix))
					if err != nil {
						b.Fatal(err)
					}
					if err := client.Set(testContext(), key, "cached", time.Hour).Err(); err != nil {
						b.Fatal(err)
					}
					b.Cleanup(func() {
						ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
						defer cancel()
						if err := client.Unlink(ctx, key).Err(); err != nil {
							b.Errorf("clean benchmark key: %v", err)
						}
					})
					// 1000 个请求各持有独立接收对象，32 并发与默认回源保护规模相同。
					items := make([]LoadThroughItem, 1000)
					for index := range items {
						items[index] = LoadThroughItem{Key: key, Dest: new(string)}
					}
					options := LoadThroughBatchOptions{Concurrency: 32}
					b.ReportAllocs()
					b.ResetTimer()
					for range b.N {
						results := manager.LoadThroughBatchWithBatchOptions(testContext(), items, options)
						for index, result := range results {
							if result.Error != nil || result.LookupResult.State != LookupStateHit || *items[index].Dest.(*string) != "cached" {
								b.Fatalf("unexpected cache hit: %+v", result)
							}
						}
					}
					b.ReportMetric(float64(b.N*len(items))/b.Elapsed().Seconds(), "items/s")
				})
			}
		})
	}
}
