package tablecache

import (
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// TestRedisCollectionWriteArgs 检查最终 EVAL 参数，防止合并缓冲区后错位、丢值或改写输入。
func TestRedisCollectionWriteArgs(t *testing.T) {
	client := redis.NewClient(&redis.Options{Addr: "unused:6379"})
	t.Cleanup(func() { _ = client.Close() })
	store := NewRedisStore(client, WithDefaultJitterRatio(0))
	for _, typ := range []CacheType{TypeHash, TypeList, TypeSet, TypeZSet} {
		for _, overwrite := range []bool{false, true} {
			if typ == TypeList && !overwrite {
				continue
			}
			for _, count := range []int{0, 257} {
				t.Run(fmt.Sprintf("%s/overwrite=%t/count=%d", typ, overwrite, count), func(t *testing.T) {
					entry, err := store.prepareWriteEntry(Entry{
						Key: "tc:{args}:value", Type: typ, Value: collectionWriteValue(typ, count),
						TTL: 500 * time.Microsecond, Overwrite: Bool(overwrite),
					})
					if err != nil {
						t.Fatal(err)
					}
					pipe := client.Pipeline()
					var commands []pipelineCmd
					store.enqueuePreparedWrite(testContext(), pipe, entry, &commands)
					if len(commands) != 1 || commands[0].key != entry.key {
						t.Fatalf("queued commands = %v", commands)
					}
					args := commands[0].cmd.Args()
					keyCount, script := 1, mutateCollectionScript
					if overwrite {
						keyCount, script = 2, replaceCollectionScript
						if err := validateSameRedisSlot([]string{entry.key, args[4].(string)}); err != nil {
							t.Fatalf("temporary key slot: %v", err)
						}
					}
					if args[0] != "eval" || args[1] != script || args[2] != keyCount || args[3] != entry.key {
						t.Fatal("collection command or key layout changed")
					}
					payload := args[3+keyCount:]
					if payload[0] != string(typ) || payload[1] != int64(1) {
						t.Fatalf("type/TTL = %v", payload[:2])
					}
					values := payload[2:]
					switch typ {
					case TypeHash:
						fields := make(map[string]any, len(values)/2)
						for index := 0; index < len(values); index += 2 {
							fields[values[index].(string)] = values[index+1]
						}
						if len(values) != count*2 || !reflect.DeepEqual(fields, entry.mapValues) {
							t.Fatal("hash field/value pairs changed")
						}
					case TypeZSet:
						if len(values) != count*2 {
							t.Fatalf("zset argument count = %d", len(values))
						}
						for index, member := range entry.zValues {
							if values[index*2] != member.Score || values[index*2+1] != member.Member {
								t.Fatalf("zset pair %d changed", index)
							}
						}
					default:
						if !slices.Equal(values, entry.values) {
							t.Fatal("collection member sequence changed")
						}
					}
				})
			}
		}
	}
}

// TestRedisPreparedCollectionRetry 保留编码一次、覆盖可重试、增量不重试及最终 TTL 的公开写入行为。
func TestRedisPreparedCollectionRetry(t *testing.T) {
	for _, typ := range []CacheType{TypeHash, TypeSet, TypeZSet} {
		for _, overwrite := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/overwrite=%t", typ, overwrite), func(t *testing.T) {
				server := runStandaloneRedis(t)
				client := redis.NewClient(&redis.Options{Addr: server.Addr()})
				t.Cleanup(func() { _ = client.Close() })
				attempts, encodes := 0, 0
				client.AddHook(&redisFaultHook{pipelineMatch: func(commands []redis.Cmder) bool {
					if !pipelineContainsCommand(commands, "eval") {
						return false
					}
					attempts++
					return true
				}})
				store := NewRedisStore(client, WithPipelineRetries(1), WithDefaultJitterRatio(0), WithRedisEncoder(func(value any) (string, error) {
					encodes++
					return fmt.Sprint(value), nil
				}))
				// 复杂成员确保实际经过自定义编码器，重试只能复用编码结果。
				member := struct{ ID int }{ID: 7}
				var value any = []any{member}
				if typ == TypeHash {
					value = map[string]any{"id": member}
				} else if typ == TypeZSet {
					value = []ZMember{{Member: member, Score: 7}}
				}
				key := "retry:" + string(typ)
				err := store.ApplyMutation(testContext(), StoreMutation{WriteEntries: []Entry{{
					Key: key, Type: typ, Value: value, TTL: 1500 * time.Millisecond, Overwrite: Bool(overwrite),
				}}})
				if encodes != 1 {
					t.Fatalf("encoder calls = %d, want 1", encodes)
				}
				if !overwrite {
					if err == nil || attempts != 1 || client.Exists(testContext(), key).Val() != 0 {
						t.Fatalf("incremental error=%v attempts=%d", err, attempts)
					}
					return
				}
				if err != nil || attempts != 2 {
					t.Fatalf("overwrite retry error=%v attempts=%d", err, attempts)
				}
				if value, err := store.Read(testContext(), key, typ); err != nil || reflect.ValueOf(value).Len() != 1 {
					t.Fatalf("retried collection value=%v error=%v", value, err)
				}
				if ttl := server.TTL(key); ttl != 1500*time.Millisecond {
					t.Fatalf("retried TTL = %s", ttl)
				}
			})
		}
	}
}

// TestValidateSameRedisSlotPreservesKeys 物理 key 不能裁剪；空 key 也参与比较，不同 tag 即使槽号碰撞仍拒绝。
func TestValidateSameRedisSlotPreservesKeys(t *testing.T) {
	for _, test := range []struct {
		name    string
		keys    []string
		wantErr bool
	}{
		{name: "nil"},
		{name: "empty list", keys: []string{}},
		{name: "single empty key", keys: []string{""}},
		{name: "equal empty keys", keys: []string{"", ""}},
		{name: "empty then nonempty", keys: []string{"", "raw"}, wantErr: true},
		{name: "nonempty then empty", keys: []string{"raw", ""}, wantErr: true},
		{name: "empty and whitespace", keys: []string{"", " "}, wantErr: true},
		{name: "whitespace tag", keys: []string{" ", "guard:{ }"}},
		{name: "fixed tag", keys: []string{" tc:{same}:1 ", "tc:{same}:2"}},
		{name: "raw key as tag", keys: []string{" raw ", "guard:{ raw }"}},
		{name: "raw key alias", keys: []string{" raw ", "raw"}, wantErr: true},
		{name: "different tags", keys: []string{"tc:{first}:1", "tc:{second}:2"}, wantErr: true},
		// 这两个 tag 的 CRC16 模 16384 均为 13764；本库要求文本相同，不能仅凭槽号放行。
		{name: "slot collision", keys: []string{"tc:{collision:59}:1", "tc:{collision:1406}:2"}, wantErr: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			before := slices.Clone(test.keys)
			err := validateSameRedisSlot(test.keys)
			if (err != nil) != test.wantErr || !slices.Equal(test.keys, before) {
				t.Fatalf("slot validation keys=%q error=%v", test.keys, err)
			}
		})
	}
}

// BenchmarkRedisWriteArgs 隔离已编码集合到 EVAL 队列的分配开销，不执行网络请求。
func BenchmarkRedisWriteArgs(b *testing.B) {
	client := redis.NewClient(&redis.Options{Addr: "unused:6379"})
	b.Cleanup(func() { _ = client.Close() })
	store := NewRedisStore(client, WithDefaultJitterRatio(0))
	for _, typ := range []CacheType{TypeHash, TypeList, TypeSet, TypeZSet} {
		for _, overwrite := range []bool{false, true} {
			if typ == TypeList && !overwrite {
				continue
			}
			b.Run(fmt.Sprintf("%s/overwrite=%t/5000", typ, overwrite), func(b *testing.B) {
				entry, err := store.prepareWriteEntry(Entry{Key: "tc:{bench}:value", Type: typ, Value: collectionWriteValue(typ, 5000), Overwrite: Bool(overwrite)})
				if err != nil {
					b.Fatal(err)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					pipe := client.Pipeline()
					var commands []pipelineCmd
					store.enqueuePreparedWrite(testContext(), pipe, entry, &commands)
				}
			})
		}
	}
}

// BenchmarkValidateSameRedisSlot 衡量 Cluster 逐条写入和批量删除共用校验的内存成本。
func BenchmarkValidateSameRedisSlot(b *testing.B) {
	for _, count := range []int{2, 512} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			keys := make([]string, count)
			for index := range keys {
				keys[index] = fmt.Sprintf("tc:{slot}:%d", index)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if err := validateSameRedisSlot(keys); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
