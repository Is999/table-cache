package tablecache

import (
	"context"
	stdErrors "errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// pipelineShapeHook 记录 Pipeline 命令名称，用于防止每条 full entry 重复发送 Lua 原文。
type pipelineShapeHook struct {
	mu        sync.Mutex
	pipelines [][]string
}

func (h *pipelineShapeHook) DialHook(next redis.DialHook) redis.DialHook {
	return next
}

func (h *pipelineShapeHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook { return next }

func (h *pipelineShapeHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		names := make([]string, len(cmds))
		for index, cmd := range cmds {
			names[index] = strings.ToLower(cmd.Name())
		}
		h.mu.Lock()
		h.pipelines = append(h.pipelines, names)
		h.mu.Unlock()
		return next(ctx, cmds)
	}
}

// guardedWritePipeline 返回批次副本，调用方读取时不再持有记录锁。
func (h *pipelineShapeHook) guardedWritePipeline() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, names := range h.pipelines {
		if len(names) > 0 && names[0] == "eval" {
			return slices.Clone(names)
		}
	}
	return nil
}

// TestReplacePrefixGuardedPipelineUsesSingleLuaBody 验证每批只发送一次 Lua 原文，其余条目使用 SHA。
func TestReplacePrefixGuardedPipelineUsesSingleLuaBody(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	shapes := &pipelineShapeHook{}
	client.AddHook(shapes)
	store := NewRedisStore(client)
	prefix := "pipeline-full:"
	entries := []Entry{
		{Key: prefix + "1", Type: TypeString, Value: "one"},
		{Key: prefix + "2", Type: TypeString, Value: "two"},
		{Key: prefix + "3", Type: TypeString, Value: "three"},
	}
	if _, err := store.ReplacePrefix(ctx, PrefixReplaceMutation{
		Guards: acquireTestLockGuard(t, store, prefix), Prefix: prefix,
		Entries: entries, DeletePatterns: []string{RedisPrefixPattern(prefix)}, ScanCount: 10,
	}); err != nil {
		t.Fatalf("ReplacePrefix() error = %v", err)
	}
	if names := shapes.guardedWritePipeline(); !slices.Equal(names, []string{"eval", "evalsha", "evalsha"}) {
		t.Fatalf("guarded pipeline = %v, want [eval evalsha evalsha]", names)
	}
	for _, entry := range entries {
		if value := client.Get(ctx, entry.Key).Val(); value == "" {
			t.Fatalf("entry %s was not written", entry.Key)
		}
	}
}

// TestRedisStoreReplacePrefixRejectsIncrementalEntry 验证直接 Store 调用也不能绕过全量覆盖语义。
func TestRedisStoreReplacePrefixRejectsIncrementalEntry(t *testing.T) {
	ctx := context.Background()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	store := NewRedisStore(client)
	prefix := "prefix-incremental:"
	_, err := store.ReplacePrefix(ctx, PrefixReplaceMutation{
		Guards: acquireTestLockGuard(t, store, prefix), Prefix: prefix,
		Entries: []Entry{{
			Key: prefix + "1", Type: TypeHash, Value: map[string]any{"name": "bad"}, Overwrite: Bool(false),
		}},
		DeletePatterns: []string{RedisPrefixPattern(prefix)}, ScanCount: 10,
	})
	if !stdErrors.Is(err, ErrInvalidConfig) {
		t.Fatalf("ReplacePrefix() error = %v, want ErrInvalidConfig", err)
	}
	if exists := client.Exists(ctx, prefix+"1").Val(); exists != 0 {
		t.Fatalf("incremental full entry exists = %d, want 0", exists)
	}
}

// TestReplacePrefixGuardedPipelinePreservesLockError 失锁仍拒写，并保留整批失败 key 供调用方诊断。
func TestReplacePrefixGuardedPipelinePreservesLockError(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	store := NewRedisStore(client, WithDefaultJitterRatio(0))
	guards := acquireTestLockGuard(t, store, "pipeline-lock-error")
	ctx, cancel := context.WithTimeout(testContext(), 5*time.Second)
	defer cancel()
	const oldKey, newKey = "pipeline-lock-error:old", "pipeline-lock-error:new"
	if err := client.Set(ctx, oldKey, "old", time.Hour).Err(); err != nil {
		t.Fatal(err)
	}
	// 旧租约到期后由新 owner 接管；旧调用只验证错误形状，不允许改变业务或新锁。
	server.FastForward(time.Minute)
	if locked, _, err := store.AcquireRefreshLock(ctx, guards[0].Key, "new-owner", time.Minute); err != nil || !locked {
		t.Fatalf("new owner acquired = %t, %v", locked, err)
	}
	_, err := store.ReplacePrefix(ctx, PrefixReplaceMutation{
		Guards: guards, Prefix: "pipeline-lock-error:",
		Entries: []Entry{
			{Key: oldKey, Type: TypeString, Value: "late"},
			{Key: newKey, Type: TypeString, Value: "late"},
		},
		DeletePatterns: []string{RedisPrefixPattern("pipeline-lock-error:")},
	})
	if !stdErrors.Is(err, ErrRefreshLockLost) {
		t.Errorf("ReplacePrefix = %v; want ErrRefreshLockLost", err)
	}
	var pipelineErr *PipelineExecError
	if !stdErrors.As(err, &pipelineErr) {
		t.Errorf("ReplacePrefix lost PipelineExecError metadata: %v", err)
	} else if pipelineErr.Operation != "guarded_write_batch" || !slices.Equal(pipelineErr.FailedKeys, []string{newKey, oldKey}) {
		t.Errorf("pipeline diagnostics = %q, %q", pipelineErr.Operation, pipelineErr.FailedKeys)
	}
	if value, err := client.Get(ctx, oldKey).Result(); err != nil || value != "old" {
		t.Errorf("old value = %q, %v; want old, nil", value, err)
	}
	if exists, err := client.Exists(ctx, newKey).Result(); err != nil || exists != 0 {
		t.Errorf("late key exists = %d, %v; want 0, nil", exists, err)
	}
	if owner, err := client.Get(ctx, guards[0].Key).Result(); err != nil || owner != "new-owner" {
		t.Errorf("current owner = %q, %v; want new-owner, nil", owner, err)
	}
}
