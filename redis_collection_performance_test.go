package tablecache

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// collectionTestClient 共用现有集成配置；未配置真实 Redis 时，普通测试仍覆盖 Lua 参数边界。
func collectionTestClient(t testing.TB, topology string) redis.UniversalClient {
	t.Helper()
	var client redis.UniversalClient
	switch topology {
	case "memory":
		server := miniredis.RunT(t)
		client = redis.NewClient(&redis.Options{Addr: server.Addr()})
	case "single":
		config, ok := loadSingleIntegrationConfig()
		if !ok {
			t.Skip("未配置真实单节点 Redis")
		}
		client = redis.NewClient(&redis.Options{Addr: config.Addr, Password: config.Password, DB: config.DB})
	case "cluster":
		config, ok := loadClusterIntegrationConfig()
		if !ok {
			t.Skip("未配置真实 Redis Cluster")
		}
		var err error
		client, err = newClusterIntegrationClient(t.Context(), config)
		if err != nil {
			t.Fatal(err)
		}
	default:
		t.Fatalf("unknown Redis topology %q", topology)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Errorf("close Redis: %v", err)
		}
	})
	if err := client.Ping(t.Context()).Err(); err != nil {
		t.Fatal(err)
	}
	return client
}

// collectionWriteValue 生成可逐项核对的值；Hash 使用反射输入类型，覆盖公开写入路径中的 MapRange。
func collectionWriteValue(typ CacheType, count int) any {
	switch typ {
	case TypeHash:
		values := make(map[string]int, count)
		for index := range count {
			values[fmt.Sprintf("member:%05d", index)] = index
		}
		return values
	case TypeZSet:
		values := make([]ZMember, count)
		for index := range count {
			values[index] = ZMember{Member: fmt.Sprintf("member:%05d", index), Score: float64(index)}
		}
		return values
	default:
		values := make([]string, count)
		for index := range count {
			values[index] = fmt.Sprintf("member:%05d", index)
		}
		return values
	}
}

// TestRedisCollectionWriteBatches 覆盖单双参数集合的 256 参数批界、尾批、空值、持久化及失锁拒写。
func TestRedisCollectionWriteBatches(t *testing.T) {
	for _, topology := range []string{"memory", "single", "cluster"} {
		t.Run(topology, func(t *testing.T) {
			client := collectionTestClient(t, topology)
			store := NewRedisStore(client, WithDefaultJitterRatio(0))
			// 同一随机 hash tag 同时隔离测试数据并保证真实 Cluster 上的 guard 与业务 key 同槽。
			prefix := fmt.Sprintf("itc:{collection:%d}:", time.Now().UnixNano())
			keys := []string{prefix + "lock"}
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := client.Unlink(ctx, keys...).Err(); err != nil {
					t.Errorf("clean collection keys: %v", err)
				}
			})
			guard := LockGuard{Key: keys[0], Owner: "collection-owner"}
			if err := client.Set(t.Context(), guard.Key, guard.Owner, time.Minute).Err(); err != nil {
				t.Fatal(err)
			}
			for _, typ := range []CacheType{TypeHash, TypeList, TypeSet, TypeZSet} {
				for _, guarded := range []bool{false, true} {
					for _, count := range []int{0, 1, 127, 128, 129, 255, 256, 257, 5000} {
						name := fmt.Sprintf("%s/guarded=%t/count=%d", typ, guarded, count)
						t.Run(name, func(t *testing.T) {
							key := prefix + name
							keys = append(keys, key)
							mutation := StoreMutation{WriteEntries: []Entry{{Key: key, Type: typ, Value: collectionWriteValue(typ, count), TTL: time.Minute}}}
							if guarded {
								mutation.Guards = []LockGuard{guard}
							}
							if count == 0 {
								seed := mutation
								seed.WriteEntries = []Entry{{Key: key, Type: typ, Value: collectionWriteValue(typ, 1)}}
								if err := store.ApplyMutation(t.Context(), seed); err != nil {
									t.Fatal(err)
								}
							}
							if err := store.ApplyMutation(t.Context(), mutation); err != nil {
								t.Fatal(err)
							}
							if count == 0 {
								if exists := client.Exists(t.Context(), key).Val(); exists != 0 {
									t.Fatalf("empty collection exists = %d", exists)
								}
								return
							}
							value, err := store.Read(t.Context(), key, typ)
							if err != nil {
								t.Fatal(err)
							}
							want := collectionWriteValue(typ, count)
							if typ == TypeHash {
								fields := make(map[string]string, count)
								for field, number := range want.(map[string]int) {
									fields[field] = fmt.Sprint(number)
								}
								want = fields
							} else if typ == TypeSet {
								slices.Sort(value.([]string))
							}
							if !reflect.DeepEqual(value, want) {
								t.Fatalf("%s contents differ across the batch boundary", typ)
							}
							if ttl := client.PTTL(t.Context(), key).Val(); ttl <= 0 || ttl > time.Minute {
								t.Fatalf("TTL = %s, want (0, 1m]", ttl)
							}
							// 增量分支必须保留旧成员；空增量仍需执行 PERSIST，而 List 只允许覆盖。
							mutation.WriteEntries[0].TTL = 0
							if typ != TypeList {
								mutation.WriteEntries[0].Overwrite = new(false)
								for _, incrementalCount := range []int{count, 1, 0} {
									mutation.WriteEntries[0].Value = collectionWriteValue(typ, incrementalCount)
									if err := store.ApplyMutation(t.Context(), mutation); err != nil {
										t.Fatal(err)
									}
								}
							} else if err := store.ApplyMutation(t.Context(), mutation); err != nil {
								t.Fatal(err)
							}
							if ttl := client.PTTL(t.Context(), key).Val(); ttl != -1 {
								t.Fatalf("persistent TTL = %s, want -1ns", ttl)
							}
							value, err = store.Read(t.Context(), key, typ)
							if err != nil {
								t.Fatal(err)
							}
							if typ == TypeSet {
								slices.Sort(value.([]string))
							}
							if !reflect.DeepEqual(value, want) {
								t.Fatal("incremental write removed existing members")
							}
							if guarded {
								mutation.Guards = []LockGuard{{Key: guard.Key, Owner: "previous-owner"}}
								mutation.WriteEntries[0].Value = collectionWriteValue(typ, 0)
								mutation.WriteEntries[0].Overwrite = new(true)
								if err := store.ApplyMutation(t.Context(), mutation); !errors.Is(err, ErrRefreshLockLost) {
									t.Fatalf("lost guard error = %v", err)
								}
								if exists := client.Exists(t.Context(), key).Val(); exists != 1 {
									t.Fatal("lost guard removed the collection")
								}
							}
						})
					}
				}
			}
		})
	}
}

// BenchmarkRedisCollectionWrite 测量真实 Redis 完整提交开销，包含预检、编码、Lua 传输与服务器写入。
func BenchmarkRedisCollectionWrite(b *testing.B) {
	client := collectionTestClient(b, "single")
	store := NewRedisStore(client, WithDefaultJitterRatio(0))
	prefix := fmt.Sprintf("itc:{collection-bench:%d}:", time.Now().UnixNano())
	keys := []string{prefix + "lock"}
	b.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := client.Unlink(ctx, keys...).Err(); err != nil {
			b.Errorf("clean benchmark keys: %v", err)
		}
	})
	guard := LockGuard{Key: keys[0], Owner: "collection-benchmark"}
	if err := client.Set(b.Context(), guard.Key, guard.Owner, 10*time.Minute).Err(); err != nil {
		b.Fatal(err)
	}
	for _, typ := range []CacheType{TypeHash, TypeList, TypeSet, TypeZSet} {
		for _, mode := range []string{"replace", "mutate", "guarded"} {
			if typ == TypeList && mode == "mutate" {
				continue
			}
			for _, count := range []int{256, 5000} {
				name := fmt.Sprintf("%s/%s/%d", typ, mode, count)
				b.Run(name, func(b *testing.B) {
					key := prefix + name
					keys = append(keys, key)
					mutation := StoreMutation{WriteEntries: []Entry{{Key: key, Type: typ, Value: collectionWriteValue(typ, count), TTL: time.Minute}}}
					if mode == "guarded" {
						mutation.Guards = []LockGuard{guard}
					} else if mode == "mutate" {
						mutation.WriteEntries[0].Overwrite = new(false)
					}
					b.ReportAllocs()
					for b.Loop() {
						if err := store.ApplyMutation(b.Context(), mutation); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		}
	}
}

// BenchmarkRedisGuardedHashArgs 测量已编码 Hash 构造带锁 Lua 参数的开销，覆盖写包含同槽临时 key。
func BenchmarkRedisGuardedHashArgs(b *testing.B) {
	store := NewRedisStore(nil, WithDefaultJitterRatio(0))
	guards := []LockGuard{{Key: "tc:{bench}:lock", Owner: "owner"}}
	for _, overwrite := range []bool{false, true} {
		b.Run(fmt.Sprintf("overwrite=%t/5000", overwrite), func(b *testing.B) {
			// 计时前完成编码，循环只构造提交参数，不发送 Redis 命令。
			entry, err := store.prepareWriteEntry(Entry{
				Key: "tc:{bench}:hash", Type: TypeHash, Value: collectionWriteValue(TypeHash, 5000),
				TTL: time.Minute, Overwrite: new(overwrite),
			})
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, _, err := store.prepareGuardedMutation(guards, &entry, nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkNormalizeMapReflection 单独观察反射 Hash 编码的临时分配，不把 Redis 网络波动混入结果。
func BenchmarkNormalizeMapReflection(b *testing.B) {
	store := NewRedisStore(nil)
	for _, count := range []int{256, 5000} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			value := collectionWriteValue(TypeHash, count)
			b.ReportAllocs()
			for b.Loop() {
				if _, err := store.normalizeMap(value); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
