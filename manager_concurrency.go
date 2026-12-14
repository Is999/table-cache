package tablecache

import (
	"context"
	"reflect"
	"sync"
	"sync/atomic"

	"github.com/Is999/go-utils/errors"
	"golang.org/x/sync/errgroup"
)

// refreshConcurrency 将默认批量并发限制在 Loader 并发与 worker 硬上限内。
func (m *Manager) refreshConcurrency() int {
	concurrency := m.concurrency
	if concurrency <= 0 {
		concurrency = defaultRefreshConcurrency
	}
	if m.loaderConcurrency > 0 {
		concurrency = min(concurrency, m.loaderConcurrency)
	}
	return min(concurrency, maxWorkerConcurrency)
}

// resolveBatchConcurrency 允许批次单独提高读取并发，实际回源仍受 Manager 的并发槽限制。
func (m *Manager) resolveBatchConcurrency(concurrency int) int {
	if concurrency > 0 {
		return min(concurrency, maxWorkerConcurrency)
	}
	return m.refreshConcurrency()
}

// runBatch 逐项执行读穿或刷新，每个索引独占原结果槽。取消由条目自身处理，以保留 IgnoreCancel 语义。
func runBatch(size, concurrency int, run func(int)) {
	workers := min(concurrency, size)
	if workers <= 1 {
		for i := range size {
			run(i)
		}
		return
	}
	// 空闲 worker 动态领取下一项，慢项不阻塞后续输入。快速命中已领完整批时停止增派。
	var next atomic.Int64
	work := func() {
		for {
			i := int(next.Add(1) - 1)
			if i >= size {
				return
			}
			run(i)
		}
	}
	var group sync.WaitGroup
	for i := 1; i < workers && next.Load() < int64(size); i++ {
		group.Go(work)
	}
	work()
	group.Wait()
}

// runDeleteBatch 有界执行前缀扫描或索引分片删除，首个错误取消后续调度，保留各任务已确认的删除量。
func runDeleteBatch(ctx context.Context, size, concurrency int, remove func(context.Context, int) (int64, error)) (int64, error) {
	if concurrency <= 1 || size <= 1 {
		var total int64
		for i := range size {
			if err := ctx.Err(); err != nil {
				return total, errors.Tag(err)
			}
			count, err := remove(ctx, i)
			total += count
			if err != nil {
				return total, errors.Tag(err)
			}
		}
		return total, nil
	}
	var next, total atomic.Int64
	group, groupCtx := errgroup.WithContext(ctx)
	for range min(concurrency, size) {
		group.Go(func() error {
			for {
				if err := groupCtx.Err(); err != nil {
					return errors.Tag(err)
				}
				i := int(next.Add(1) - 1)
				if i >= size {
					return nil
				}
				count, err := remove(groupCtx, i)
				total.Add(count)
				if err != nil {
					return errors.Tag(err)
				}
			}
		})
	}
	err := group.Wait()
	return total.Load(), errors.Tag(err)
}

// loadEntries 将排队和回源纳入同一超时预算。
func (m *Manager) loadEntries(ctx context.Context, target Target, params LoadParams) ([]Entry, error) {
	// 构造期保证默认预算为正，排队和实际调用共用同一个截止时间。
	loaderCtx, cancel := context.WithTimeout(ctx, m.loaderTimeout(target.LoaderTimeout))
	defer cancel()
	select {
	case m.loaderSlots <- struct{}{}:
		// Loader 返回前不释放槽位，避免不响应取消的回源突破并发上限。
		defer func() { <-m.loaderSlots }()
	case <-loaderCtx.Done():
		return nil, errors.Tag(loaderCtx.Err())
	}
	// 槽位与取消可能同时就绪，回源前复核以免启动已过期任务。
	if err := loaderCtx.Err(); err != nil {
		return nil, errors.Tag(err)
	}
	entries, err := target.Loader(loaderCtx, params)
	// ErrNotFound 也会提交空快照，超时后的数据和空结果均不得写回。
	if ctxErr := loaderCtx.Err(); ctxErr != nil && (err == nil || onlyError(err, ErrNotFound, nil)) {
		return nil, errors.Tag(ctxErr)
	}
	return entries, err
}

// onlyError 要求每个分支都匹配目标错误。调用方传入的取消原因本身也可作为一个整体匹配。
func onlyError(err, target, cause error) bool {
	// 含接口字段的结构体可能在运行时不可比较。此时只识别原样传回的同一份取消原因，
	// 不按错误文本或字段内容推断来源，以免把独立的存储故障当作可重试的取消。
	original := reflect.ValueOf(cause)
	comparable := cause != nil && original.Comparable()
	for current := err; current != nil; current = errors.Unwrap(current) {
		if cause != nil && (reflect.ValueOf(current) == original || (comparable && current == cause)) {
			return true
		}
		joined, ok := current.(interface{ Unwrap() []error })
		if !ok {
			continue
		}
		parts := joined.Unwrap()
		for _, part := range parts {
			if !onlyError(part, target, cause) {
				return false
			}
		}
		return len(parts) > 0
	}
	// 普通包装链保留自定义 Is 的匹配语义，组合错误已在上面逐项检查。
	return errors.Is(err, target) || (comparable && errors.Is(err, cause))
}
