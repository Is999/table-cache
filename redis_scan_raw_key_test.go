package tablecache

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/Is999/go-utils/errors"
	"github.com/redis/go-redis/v9"
)

// Redis 枚举结果是物理 key，不能按公开入参裁剪；否则会误删模式外或 keep 内的别名并反复扫描。
func TestRedisStoreScanPreservesPhysicalKeys(t *testing.T) {
	for _, topology := range []string{"memory", "single", "cluster"} {
		t.Run(topology, func(t *testing.T) {
			var client redis.UniversalClient
			if topology == "memory" {
				server := runStandaloneRedis(t)
				client = redis.NewClient(&redis.Options{Addr: server.Addr()})
				t.Cleanup(func() { _ = client.Close() })
			} else {
				client = collectionTestClient(t, topology)
			}
			for _, operation := range []string{"pattern", "replace"} {
				for _, validOwner := range []bool{true, false} {
					name := operation + "/valid_owner"
					if !validOwner {
						name = operation + "/lost_owner"
					}
					t.Run(name, func(t *testing.T) {
						// 小批次覆盖同一轮枚举内多次 guard 校验；随机固定 tag 保证 Cluster 同槽并隔离共享服务。
						store := NewRedisStore(client, WithDefaultJitterRatio(0), WithUnlinkChunkSize(2))
						prefix := "itc:{raw-scan:" + newLockValue() + "}:"
						guards := acquireTestLockGuard(t, store, prefix+"commit")
						entryKey, keepKey := prefix+"entry", prefix+"keep"
						// 锁 key 加空格是另一合法物理 key，精确锁保护不能把它误判成锁本身。
						rawKeys := []string{entryKey + " ", entryKey + "\t", keepKey + " ", keepKey + "\t", guards[0].Key + " "}
						cleanupKeys := append([]string{entryKey, keepKey, guards[0].Key}, rawKeys...)
						t.Cleanup(func() {
							ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
							defer cancel()
							if err := client.Unlink(ctx, cleanupKeys...).Err(); err != nil {
								t.Errorf("clean raw scan keys: %v", err)
							}
						})
						for _, key := range append([]string{entryKey, keepKey}, rawKeys...) {
							if err := client.Set(testContext(), key, "keep", time.Hour).Err(); err != nil {
								t.Fatal(err)
							}
						}
						wantOwner := guards[0].Owner
						if !validOwner {
							if released, err := store.ReleaseLock(testContext(), guards[0].Key, guards[0].Owner); err != nil || !released {
								t.Fatalf("release old owner = %t, %v", released, err)
							}
							wantOwner = newLockValue()
							if locked, _, err := store.AcquireRefreshLock(testContext(), guards[0].Key, wantOwner, time.Minute); err != nil || !locked {
								t.Fatalf("acquire new owner = %t, %v", locked, err)
							}
						}
						// 超时只限制错误循环的存活时间；成功必须自行扫到空轮，并给出精确删除数量。
						ctx, cancel := context.WithTimeout(testContext(), 5*time.Second)
						defer cancel()
						var deleted int64
						var err error
						if operation == "pattern" {
							// 字符类只匹配尾空格或 tab，两个无空白别名及真正的锁均不属于删除范围。
							deleted, err = store.DeletePatternGuarded(ctx, "*"+RedisPrefixPattern(prefix)+"[ \t]", 2, guards)
						} else {
							deleted, err = store.ReplacePrefix(ctx, PrefixReplaceMutation{
								Guards: guards, Prefix: prefix, ScanCount: 2,
								Entries:        []Entry{{Key: entryKey, Type: TypeString, Value: "keep"}},
								KeepKeys:       []string{keepKey},
								DeletePatterns: []string{RedisPrefixPattern(prefix), EscapeRedisGlobLiteral(guards[0].Key) + "[ ]"},
							})
						}
						if validOwner {
							if err != nil || deleted != int64(len(rawKeys)) {
								t.Fatalf("%s = %d, %v, want %d, nil", operation, deleted, err, len(rawKeys))
							}
						} else if deleted != 0 || !errors.Is(err, ErrRefreshLockLost) {
							t.Fatalf("%s with lost owner = %d, %v, want 0, ErrRefreshLockLost", operation, deleted, err)
						}
						for _, key := range []string{entryKey, keepKey} {
							if value, err := client.Get(testContext(), key).Result(); err != nil || value != "keep" {
								t.Errorf("preserved alias %q = %q, %v", key, value, err)
							}
						}
						wantRawCount := int64(len(rawKeys))
						if validOwner {
							wantRawCount = 0
						}
						if count, err := client.Exists(testContext(), rawKeys...).Result(); err != nil || count != wantRawCount {
							t.Errorf("raw keys remaining = %d, %v, want %d", count, err, wantRawCount)
						}
						if owner, err := client.Get(testContext(), guards[0].Key).Result(); err != nil || owner != wantOwner {
							t.Errorf("lock owner = %q, %v, want %q", owner, err, wantOwner)
						}
						if !validOwner {
							return
						}
						// 公开 DeleteKeys 仍需 trim、忽略空项和去重；原始扫描修复不能放宽这层输入契约。
						if err := client.Set(testContext(), rawKeys[0], "raw", time.Hour).Err(); err != nil {
							t.Fatal(err)
						}
						deleteKeys := []string{" " + entryKey + "\t", entryKey, " \t"}
						before := slices.Clone(deleteKeys)
						if err := store.ApplyMutation(ctx, StoreMutation{Guards: guards, DeleteKeys: deleteKeys}); err != nil {
							t.Fatalf("ApplyMutation cleaned input: %v", err)
						}
						if !slices.Equal(before, deleteKeys) {
							t.Error("ApplyMutation changed caller DeleteKeys")
						}
						if exists, err := client.Exists(testContext(), entryKey).Result(); err != nil || exists != 0 {
							t.Errorf("cleaned public key exists = %d, %v", exists, err)
						}
						if value, err := client.Get(testContext(), rawKeys[0]).Result(); err != nil || value != "raw" {
							t.Errorf("public deletion changed raw key = %q, %v", value, err)
						}
						if err := store.ApplyMutation(ctx, StoreMutation{Guards: guards, DeleteKeys: []string{" " + guards[0].Key + "\t"}}); err == nil {
							t.Error("public input normalization allowed deleting its guard")
						}
						if owner, err := client.Get(testContext(), guards[0].Key).Result(); err != nil || owner != wantOwner {
							t.Errorf("rejected guard deletion changed owner = %q, %v", owner, err)
						}
					})
				}
			}
		})
	}
}

// 空 key 无法添加随机 tag，仅在独立实例验证；公开模式为空仍是 no-op，与枚举出的空物理 key 不同。
func TestRedisStoreScanDeletesEmptyPhysicalKeys(t *testing.T) {
	for _, operation := range []string{"pattern", "replace"} {
		t.Run(operation, func(t *testing.T) {
			server := runStandaloneRedis(t)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = client.Close() })
			store := NewRedisStore(client, WithDefaultJitterRatio(0), WithUnlinkChunkSize(1))
			guards := acquireTestLockGuard(t, store, "empty-physical-key")
			for _, key := range []string{"", " ", "\t", "retained"} {
				if err := client.Set(testContext(), key, "keep", time.Hour).Err(); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithTimeout(testContext(), 5*time.Second)
			defer cancel()
			var deleted int64
			var err error
			wantDeleted, wantEmpty := int64(2), int64(1)
			if operation == "pattern" {
				deleted, err = store.DeletePatternGuarded(ctx, "[ \t]", 1, guards)
			} else {
				// 全库模式只用于独立 fixture；保留真正的 guard，不能让测试依赖删除锁后的行为。
				deleted, err = store.ReplacePrefix(ctx, PrefixReplaceMutation{
					Prefix: "empty-physical-key:", Guards: guards, DeletePatterns: []string{"*"},
					KeepKeys: []string{guards[0].Key, "retained"}, ScanCount: 1,
				})
				wantDeleted, wantEmpty = 3, 0
			}
			if err != nil || deleted != wantDeleted {
				t.Fatalf("%s = %d, %v, want %d, nil", operation, deleted, err, wantDeleted)
			}
			if count, err := client.Exists(testContext(), " ", "\t").Result(); err != nil || count != 0 {
				t.Errorf("whitespace keys remaining = %d, %v", count, err)
			}
			if count, err := client.Exists(testContext(), "").Result(); err != nil || count != wantEmpty {
				t.Errorf("empty key remaining = %d, %v, want %d", count, err, wantEmpty)
			}
			if value, err := client.Get(testContext(), "retained").Result(); err != nil || value != "keep" {
				t.Errorf("retained value = %q, %v", value, err)
			}
			if owner, err := client.Get(testContext(), guards[0].Key).Result(); err != nil || owner != guards[0].Owner {
				t.Errorf("guard owner = %q, %v", owner, err)
			}
		})
	}
}

// TestRedisStoreScanReturnsConfirmedDeletionCount 区分已确认批次与失去回复的批次，不把部分删除误报为整轮成功。
func TestRedisStoreScanReturnsConfirmedDeletionCount(t *testing.T) {
	for _, test := range []struct {
		failure   string // 空值扫描至空轮；其余值在首次成功删除后注入对应失败。
		confirmed int64  // 公开返回只累计得到成功回复的批次。
		remaining int64  // 丢回复时 Redis 已执行删除，因此剩余量不等于总数减确认量。
	}{
		{confirmed: 3},
		{failure: "scan", confirmed: 2, remaining: 1},
		{failure: "delete", confirmed: 1, remaining: 2},
		{failure: "reply", confirmed: 1, remaining: 1},
	} {
		t.Run("failure="+test.failure, func(t *testing.T) {
			server := runStandaloneRedis(t)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = client.Close() })
			store := NewRedisStore(client, WithUnlinkChunkSize(1))
			guards := acquireTestLockGuard(t, store, "scan-confirmed-count")
			ctx, cancel := context.WithTimeout(testContext(), 5*time.Second)
			defer cancel()
			// 确定的分页只替换 SCAN 结果；实际写入与每批 owner 校验、UNLINK 均由 Redis 执行。
			keys := []string{"count:one ", "count:two\t", "count:three"}
			for _, key := range keys {
				if err := client.Set(ctx, key, "old", time.Hour).Err(); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := guardedMutationScript.Load(ctx, client).Result(); err != nil {
				t.Fatal(err)
			}
			injected := errors.New("injected scan deletion failure")
			hook := &scanDeletionHook{keys: keys, failure: test.failure, err: injected}
			client.AddHook(hook)
			deleted, err := store.DeletePatternGuarded(ctx, "count:*", 2, guards)
			if deleted != test.confirmed {
				t.Errorf("confirmed deletion = %d, want %d", deleted, test.confirmed)
			}
			if test.failure == "" && err != nil || test.failure != "" && !errors.Is(err, injected) {
				t.Errorf("DeletePatternGuarded error = %v, failure stage = %q", err, test.failure)
			}
			if remaining, err := client.Exists(ctx, keys...).Result(); err != nil || remaining != test.remaining {
				t.Errorf("remaining = %d, %v, want %d, nil", remaining, err, test.remaining)
			}
			if owner, err := client.Get(ctx, guards[0].Key).Result(); err != nil || owner != guards[0].Owner {
				t.Errorf("guard owner = %q, %v, want retained owner", owner, err)
			}
		})
	}
}

// scanDeletionHook 固定两页候选和最后空轮，在第二页或第二次删除注入失败；测试只串行使用。
type scanDeletionHook struct {
	keys    []string // SCAN 返回的原始物理 key，包含尾空白以检查删除参数保持原字节。
	failure string   // scan/delete 在命令执行前失败，reply 在 Redis 删除成功后丢弃回复。
	err     error    // 各故障点返回同一原因，公开入口须保留 errors.Is 链。
	scans   int      // 第三次 SCAN 返回空轮，证明成功不依赖 context 超时退出。
	deletes int      // 仅统计预加载后的 guardedMutationScript，忽略其它 Redis 命令。
}

// DialHook 保留真实连接，故障注入只发生在已建连后的命令边界。
func (h *scanDeletionHook) DialHook(next redis.DialHook) redis.DialHook { return next }

// ProcessPipelineHook 不拦截批量命令；本测试只计数逐批执行的删除 Lua。
func (h *scanDeletionHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

// ProcessHook 仅替换扫描页和选定的故障点，其余命令照常验证 Redis 数据与锁。
func (h *scanDeletionHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if scan, ok := cmd.(*redis.ScanCmd); ok {
			h.scans++
			switch h.scans {
			case 1:
				scan.SetVal(slices.Clone(h.keys[:2]), 1)
			case 2:
				if h.failure == "scan" {
					return h.err
				}
				scan.SetVal(slices.Clone(h.keys[2:]), 0)
			default:
				scan.SetVal(nil, 0)
			}
			return nil
		}
		args := cmd.Args()
		if cmd.Name() != "evalsha" || len(args) < 2 || args[1] != guardedMutationScript.Hash() {
			return next(ctx, cmd)
		}
		h.deletes++
		if h.deletes == 2 && h.failure == "delete" {
			return h.err
		}
		if err := next(ctx, cmd); err != nil {
			return err
		}
		if h.deletes == 2 && h.failure == "reply" {
			return h.err
		}
		return nil
	}
}
