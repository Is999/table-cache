package tablecache

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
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
						TTL: 500 * time.Microsecond, Overwrite: new(overwrite),
					})
					if err != nil {
						t.Fatal(err)
					}
					pipe := client.Pipeline()
					var commands []pipelineCmd
					store.enqueuePreparedWrite(t.Context(), pipe, entry, &commands)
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
				err := store.ApplyMutation(t.Context(), StoreMutation{WriteEntries: []Entry{{
					Key: key, Type: typ, Value: value, TTL: 1500 * time.Millisecond, Overwrite: new(overwrite),
				}}})
				if encodes != 1 {
					t.Fatalf("encoder calls = %d, want 1", encodes)
				}
				if !overwrite {
					if err == nil || attempts != 1 || client.Exists(t.Context(), key).Val() != 0 {
						t.Fatalf("incremental error=%v attempts=%d", err, attempts)
					}
					return
				}
				if err != nil || attempts != 2 {
					t.Fatalf("overwrite retry error=%v attempts=%d", err, attempts)
				}
				if value, err := store.Read(t.Context(), key, typ); err != nil || reflect.ValueOf(value).Len() != 1 {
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

// TestCleanLockGuards 验证锁与 owner 成对排序去重，并保持调用方输入及校验顺序。
func TestCleanLockGuards(t *testing.T) {
	a := LockGuard{Key: "a", Owner: "first"}
	b := LockGuard{Key: "b", Owner: "second"}
	conflict := LockGuard{Key: "a", Owner: "other"}
	for _, test := range []struct {
		name    string
		guards  []LockGuard
		want    []LockGuard
		wantErr string
	}{
		{name: "single", guards: []LockGuard{a}, want: []LockGuard{a}},
		{name: "ordered", guards: []LockGuard{a, b}, want: []LockGuard{a, b}},
		{name: "trim owner", guards: []LockGuard{a, {Key: "b", Owner: " second "}}, want: []LockGuard{a, b}},
		{name: "sort and merge", guards: []LockGuard{b, a, {Key: " b ", Owner: "second"}}, want: []LockGuard{a, b}},
		{name: "owner conflict", guards: []LockGuard{a, conflict}, wantErr: "锁[a]包含冲突owner"},
		// 所有锁均须通过非空检查，再按 key 查找冲突，避免只根据前两项提前返回。
		{name: "empty before conflict", guards: []LockGuard{a, conflict, {Key: "b", Owner: " "}}, wantErr: "锁guard不能为空"},
	} {
		t.Run(test.name, func(t *testing.T) {
			original := slices.Clone(test.guards)
			got, err := cleanLockGuards(test.guards)
			if !slices.Equal(test.guards, original) || !slices.Equal(got, test.want) {
				t.Fatalf("cleanLockGuards() = %v, want %v; input=%v, want %v", got, test.want, test.guards, original)
			}
			if test.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantErr) {
					t.Fatalf("cleanLockGuards() error = %v, want %q", err, test.wantErr)
				}
			} else if err != nil {
				t.Fatal(err)
			}
		})
	}
}

// BenchmarkCleanOrderedLockGuards 衡量前缀写入各阶段重复校验同一组有序锁的成本。
func BenchmarkCleanOrderedLockGuards(b *testing.B) {
	guards := []LockGuard{
		{Key: "tcm:{guards}:commit", Owner: "commit-owner"},
		{Key: "tcm:{guards}:refresh", Owner: "refresh-owner"},
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := cleanLockGuards(guards); err != nil {
			b.Fatal(err)
		}
	}
}

// TestRedisGuardedMutationArgs 验证只对待删段去重，保留锁、业务 key、临时 key 的位置及 Hash 参数顺序。
func TestRedisGuardedMutationArgs(t *testing.T) {
	store := NewRedisStore(nil, WithDefaultJitterRatio(0))
	guards := []LockGuard{
		{Key: "tc:{args}:lock-b", Owner: "second"},
		{Key: "tc:{args}:lock-a", Owner: "first"},
	}
	// 模拟 SCAN 重复返回物理 key，末尾空格必须与无空格的同名项分开处理。
	deleteKeys := []string{"tc:{args}:old ", "tc:{args}:old", "tc:{args}:old "}
	before := slices.Clone(deleteKeys)
	for _, overwrite := range []bool{false, true} {
		t.Run(fmt.Sprintf("overwrite=%t", overwrite), func(t *testing.T) {
			entry, err := store.prepareWriteEntry(Entry{
				Key: "tc:{args}:value", Type: TypeHash, Value: map[string]string{"z": "last", "a": "first"},
				TTL: time.Second, Overwrite: new(overwrite),
			})
			if err != nil {
				t.Fatal(err)
			}
			keys, args, err := store.prepareGuardedMutation(guards, &entry, deleteKeys)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(deleteKeys, before) {
				t.Fatal("guarded mutation changed the caller's delete keys")
			}

			// 前三项是按锁 key 排序的 guard 和目标 Hash，只有覆盖写在删除段前插入临时 key。
			wantKeys := []string{"tc:{args}:lock-a", "tc:{args}:lock-b", "tc:{args}:value"}
			overwriteFlag := 0
			if overwrite {
				overwriteFlag = 1
				if len(keys) < 4 || keys[3] == entry.key || redisClusterHashTag(keys[3]) != "args" {
					t.Fatalf("missing same-slot temporary key in %q", keys)
				}
				wantKeys = append(wantKeys, keys[3])
			}
			wantKeys = append(wantKeys, "tc:{args}:old", "tc:{args}:old ")
			if !slices.Equal(keys, wantKeys) {
				t.Fatalf("KEYS = %q, want %q", keys, wantKeys)
			}
			// 锁 owner 须与 KEYS 一一匹配，字段按字典序与值配对。
			wantArgs := []any{2, "first", "second", 1, "hash", int64(1000), overwriteFlag, 4, "a", "first", "z", "last"}
			if !slices.Equal(args, wantArgs) {
				t.Fatalf("ARGV = %v, want %v", args, wantArgs)
			}
		})
	}
}

// BenchmarkRedisGuardedDeleteArgs 测量默认和最大删除批次的 key 整理与 Lua 参数构造开销。
func BenchmarkRedisGuardedDeleteArgs(b *testing.B) {
	store := NewRedisStore(nil)
	guards := []LockGuard{{Key: "tc:{bench}:lock", Owner: "owner"}}
	for _, count := range []int{defaultUnlinkChunkSize, maxUnlinkChunkSize} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			// 固定逆序输入，避免把 key 生成或网络 I/O 计入每批开销。
			keys := make([]string, count)
			for i := range keys {
				keys[i] = fmt.Sprintf("tc:{bench}:%05d", count-i)
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, _, err := store.prepareGuardedMutation(guards, nil, keys); err != nil {
					b.Fatal(err)
				}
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
				entry, err := store.prepareWriteEntry(Entry{Key: "tc:{bench}:value", Type: typ, Value: collectionWriteValue(typ, 5000), Overwrite: new(overwrite)})
				if err != nil {
					b.Fatal(err)
				}
				b.ReportAllocs()
				for b.Loop() {
					pipe := client.Pipeline()
					var commands []pipelineCmd
					store.enqueuePreparedWrite(b.Context(), pipe, entry, &commands)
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
			for b.Loop() {
				if err := validateSameRedisSlot(keys); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
