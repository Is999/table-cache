package tablecache

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// TestRedisPrefixPatternPreservesBytes 覆盖 Redis 二进制 key；非法 UTF-8 字节不能变成替换字符。
func TestRedisPrefixPatternPreservesBytes(t *testing.T) {
	for _, test := range []struct {
		value string // value 覆盖普通前缀、二进制字节与 glob 元字符组合。
		want  string // want 保留原始字节，只在 glob 元字符前插入反斜杠。
	}{
		{value: "", want: ""},
		{value: "tenant:42:", want: "tenant:42:"},
		{value: "用户:资料:", want: "用户:资料:"},
		{value: "raw:\xff:\xc0\xaf:\x00:", want: "raw:\xff:\xc0\xaf:\x00:"},
		{value: "raw:\xff:[x]*?\\:", want: "raw:\xff:\\[x\\]\\*\\?\\\\:"},
	} {
		if got := EscapeRedisGlobLiteral(test.value); got != test.want {
			t.Errorf("EscapeRedisGlobLiteral(%q) = %q, want %q", test.value, got, test.want)
		}
		if got := RedisPrefixPattern(test.value); got != test.want+"*" {
			t.Errorf("RedisPrefixPattern(%q) = %q, want %q", test.value, got, test.want+"*")
		}
	}
}

// TestManagerDeleteBinaryPrefix 检查公开删除入口不会把原始字节前缀混同于 Unicode 替换字符前缀。
func TestManagerDeleteBinaryPrefix(t *testing.T) {
	// miniredis 的 SCAN 使用 Go regexp，无法处理非法 UTF-8 pattern；该边界由真实 Redis 验证。
	for _, topology := range []string{"single", "cluster"} {
		t.Run(topology, func(t *testing.T) {
			client := collectionTestClient(t, topology)
			// hash tag 隔离测试并让 Cluster 上的业务 key、提交锁和删除代际同槽。
			prefix := fmt.Sprintf("itc:{binary-prefix:%d}:", time.Now().UnixNano())
			manager, err := NewManager(NewRedisStore(client), []Target{
				{Index: "binary", Key: "raw:\xff:", Type: TypeString},
				{Index: "unicode", Key: "raw:\ufffd:", Type: TypeString},
			}, WithKeyPrefix(prefix), WithPrefixKeyIndex(false), WithScanFallback(true))
			if err != nil {
				t.Fatal(err)
			}
			target := manager.prefixTargetsM[prefix+"raw:\xff:"]
			key, keep := target.Key+"1", prefix+"raw:\ufffd:1"
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := client.Unlink(ctx, key, keep, manager.prefixDeleteEpochKey(target.Key),
					manager.lockKey(manager.prefixCommitLockName(target))).Err(); err != nil {
					t.Errorf("clean binary prefix keys: %v", err)
				}
			})
			ctx, cancel := context.WithTimeout(testContext(), 10*time.Second)
			defer cancel()
			if err := client.MSet(ctx, key, "delete", keep, "keep").Err(); err != nil {
				t.Fatal(err)
			}
			if err := manager.DeleteByPrefix(ctx, target.Key); err != nil {
				t.Fatal(err)
			}
			if count, err := client.Exists(ctx, key).Result(); err != nil || count != 0 {
				t.Errorf("binary key exists = %d, error = %v; want deleted", count, err)
			}
			if value, err := client.Get(ctx, keep).Result(); err != nil || value != "keep" {
				t.Errorf("unrelated Unicode key = %q, error = %v; want keep", value, err)
			}
		})
	}
}

// BenchmarkEscapeRedisGlobLiteral 分别测量常见字面前缀和必须转义的输入，计入结果分配。
func BenchmarkEscapeRedisGlobLiteral(b *testing.B) {
	for _, value := range []string{"tc:tenant:42:user:", "tc:用户:资料:", "tc:[tenant]*?\\:", "tc:raw:\xff:"} {
		b.Run(fmt.Sprintf("%q", value), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				_ = EscapeRedisGlobLiteral(value)
			}
		})
	}
}
