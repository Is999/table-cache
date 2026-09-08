package tablecache

import (
	"context"

	"github.com/Is999/go-utils/errors"
)

// loadEntries 将排队和回源纳入同一超时预算。
func (m *Manager) loadEntries(ctx context.Context, target Target, params LoadParams) ([]Entry, error) {
	timeout := target.LoaderTimeout
	if timeout <= 0 {
		timeout = m.loaderTTL
	}
	loaderCtx := ctx
	cancel := func() {}
	if timeout > 0 {
		loaderCtx, cancel = context.WithTimeout(ctx, timeout)
	}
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
	if ctxErr := loaderCtx.Err(); ctxErr != nil && (err == nil || errors.Is(err, ErrNotFound)) {
		return nil, errors.Tag(ctxErr)
	}
	return entries, err
}
