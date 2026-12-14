package tablecache

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"

	"github.com/Is999/go-utils/errors"
)

// Get 将命中值解码到 dest，dest 为 nil 时只查询状态；空占位和未命中均返回 false。
func (m *Manager) Get(ctx context.Context, key string, dest any) (bool, error) {
	result, err := m.GetState(ctx, key, dest)
	if err != nil {
		return false, errors.Tag(err)
	}
	return result.State == LookupStateHit, nil
}

// GetState 从缓存读取指定 key，并返回命中、空值占位或未命中的明确状态。
func (m *Manager) GetState(ctx context.Context, key string, dest any) (LookupResult, error) {
	params, err := m.resolveForRead(key, nil)
	if err != nil {
		return LookupResult{}, errors.Tag(err)
	}
	result, err := m.lookup(ctx, &params, dest, true)
	if err != nil {
		return LookupResult{}, errors.Tag(err)
	}
	m.recordLookupState(ctx, params.Index, result.State)
	return result, nil
}

// GetOrRefresh 先读取缓存；仅当真实未命中时触发刷新，命中空值占位时直接返回 empty。
func (m *Manager) GetOrRefresh(ctx context.Context, key string, dest any) (LookupResult, error) {
	return m.GetOrRefreshWithOptions(ctx, key, dest, LoadThroughOptions{})
}

// GetOrRefreshWithLoader 先读取缓存；miss 时使用本次传入的 Loader 回源、回填并返回最新结果。
func (m *Manager) GetOrRefreshWithLoader(ctx context.Context, key string, dest any, loader Loader) (LookupResult, error) {
	return m.GetOrRefreshWithOptions(ctx, key, dest, LoadThroughOptions{Loader: loader})
}

// LoadThrough 是 GetOrRefreshWithLoader 的读穿入口，nil Loader 沿用注册配置。
func (m *Manager) LoadThrough(ctx context.Context, key string, dest any, loader Loader) (LookupResult, error) {
	return m.GetOrRefreshWithOptions(ctx, key, dest, LoadThroughOptions{Loader: loader})
}

// LoadThroughWithOptions 提供带可选参数的完整读穿缓存入口，适用于字段级局部刷新和临时覆盖 Loader。
func (m *Manager) LoadThroughWithOptions(ctx context.Context, key string, dest any, options LoadThroughOptions) (LookupResult, error) {
	return m.GetOrRefreshWithOptions(ctx, key, dest, options)
}

// LoadThroughBatch 批量执行读穿缓存；每个条目独立返回结果，单条失败不会中断整批处理。
func (m *Manager) LoadThroughBatch(ctx context.Context, items []LoadThroughItem) []LoadThroughBatchResult {
	return m.LoadThroughBatchWithBatchOptions(ctx, items, LoadThroughBatchOptions{})
}

// LoadThroughBatchWithBatchOptions 按输入顺序保留逐项结果，条目配置覆盖批次默认值且失败不取消其余项。
func (m *Manager) LoadThroughBatchWithBatchOptions(ctx context.Context, items []LoadThroughItem, options LoadThroughBatchOptions) []LoadThroughBatchResult {
	results := make([]LoadThroughBatchResult, len(items))
	if options.Concurrency < 0 || options.Concurrency > maxWorkerConcurrency {
		err := errors.Wrapf(ErrInvalidConfig, "批量读穿并发度必须在0到%d之间: %d", maxWorkerConcurrency, options.Concurrency)
		for index, item := range items {
			results[index] = LoadThroughBatchResult{Key: strings.TrimSpace(item.Key), Error: err}
		}
		return results
	}
	runBatch(len(items), m.resolveBatchConcurrency(options.Concurrency), func(index int) {
		item := items[index]
		key := strings.TrimSpace(item.Key)
		loadOptions := m.mergeBatchLoadThroughOptions(options.DefaultOptions, item.Options)
		result, err := m.GetOrRefreshWithOptions(ctx, key, item.Dest, loadOptions)
		results[index] = LoadThroughBatchResult{Key: key, LookupResult: result, Error: err}
	})
	return results
}

// LoadThroughBatchWithSummary 批量执行读穿缓存，并返回汇总信息与聚合错误，便于任务调度快速判定整批状态。
func (m *Manager) LoadThroughBatchWithSummary(ctx context.Context, items []LoadThroughItem) ([]LoadThroughBatchResult, LoadThroughBatchSummary, error) {
	return m.LoadThroughBatchWithSummaryOptions(ctx, items, LoadThroughBatchOptions{})
}

// LoadThroughBatchWithSummaryOptions 批量执行读穿缓存，并支持批次级默认参数、并发覆盖和汇总结果返回。
func (m *Manager) LoadThroughBatchWithSummaryOptions(ctx context.Context, items []LoadThroughItem, options LoadThroughBatchOptions) ([]LoadThroughBatchResult, LoadThroughBatchSummary, error) {
	results := m.LoadThroughBatchWithBatchOptions(ctx, items, options)
	summary := SummarizeLoadThroughBatchResults(results)
	if summary.HasError() {
		return results, summary, errors.Tag(&LoadThroughBatchError{Summary: summary})
	}
	return results, summary, nil
}

// GetOrRefreshWithOptions 仅在物理 key 未命中时按本次配置回源并回读，逻辑 key 保持只读语义。
func (m *Manager) GetOrRefreshWithOptions(ctx context.Context, key string, dest any, options LoadThroughOptions) (LookupResult, error) {
	params, err := m.resolveForRead(key, options.Fields)
	if err != nil {
		return LookupResult{}, errors.Tag(err)
	}
	if err := m.validateLoadThroughOptions(params.Target, options); err != nil {
		return LookupResult{}, errors.Tag(err)
	}
	effectiveTarget := m.mergeLoadThroughTarget(params.Target, options)
	// 本次禁止写空占位时仍识别注册配置允许的旧占位，避免重复回源。
	params.Target.AllowEmptyMarker = params.Target.AllowEmptyMarker || effectiveTarget.AllowEmptyMarker
	if err := m.validateFieldsRequest(params.Target, params.Key, params.Fields); err != nil {
		return LookupResult{}, errors.Tag(err)
	}
	refreshOptions := refreshOptions{
		requested:     true,
		missTriggered: true,
		lookupTarget:  params.Target,
	}
	isolatedFlight := hasLoadThroughOverride(options)
	var result LookupResult
	// 前缀根不写负缓存。和禁用占位的目标一样，只有比较初读代际才能复用并发完成的空结果。
	fullPrefix := params.Target.isFullPrefix(params.Key)
	if !isolatedFlight && (!effectiveTarget.AllowEmptyMarker || fullPrefix) {
		refreshOptions.sampledResult = true
		resultKey := m.refreshResultKey(params.Key, params.Fields, refreshOptions)
		result, refreshOptions.observedResult, refreshOptions.observedResultReady, err = m.lookupRefreshSnapshot(ctx, &params, dest, resultKey)
	} else {
		result, err = m.lookup(ctx, &params, dest, true)
	}
	if err != nil {
		return LookupResult{}, errors.Tag(err)
	}
	// 只允许带命名空间的物理 key 触发写回。逻辑 key 和命中请求在此结束。
	if result.State != LookupStateMiss || m.requireKeyPrefix(key) != nil {
		m.recordLookupState(ctx, params.Index, result.State)
		return result, nil
	}
	if isolatedFlight {
		refreshOptions.flightToken = newLockValue()
	}
	// 在当前调用内解析策略，后台刷新与回读均不再持有调用方的配置指针。
	waitCtx := m.rebuildContext(ctx, options.ContextPolicy)
	m.recordLookupRefreshTriggered(ctx, effectiveTarget.Index)
	if err := m.refreshWithSingleflight(waitCtx, effectiveTarget, params.Key, params.Fields, refreshOptions); err != nil {
		return LookupResult{}, errors.Tag(err)
	}
	// 回读拥有独立期限，不复用已经完成的刷新预算。
	readbackCtx, cancelReadback := context.WithTimeout(waitCtx, maxReadbackTimeout)
	defer cancelReadback()
	refreshedResult, err := m.lookup(readbackCtx, &params, dest, true)
	if err != nil {
		return LookupResult{}, errors.Tag(err)
	}
	refreshedResult.Refreshed = true
	m.recordLookupState(ctx, params.Index, refreshedResult.State)
	return refreshedResult, nil
}

// mergeLoadThroughTarget 合并单次读穿调用参数，避免直接修改已注册目标配置。
func (m *Manager) mergeLoadThroughTarget(target Target, options LoadThroughOptions) Target {
	if options.Loader != nil {
		target.Loader = options.Loader
	}
	if options.LoaderTimeout > 0 {
		target.LoaderTimeout = options.LoaderTimeout
	}
	if options.AllowEmptyMarker != nil {
		target.AllowEmptyMarker = *options.AllowEmptyMarker
	}
	return target
}

// mergeBatchLoadThroughOptions 只用条目中显式设置的值覆盖批次默认值，空 Fields 继承默认字段。
func (m *Manager) mergeBatchLoadThroughOptions(defaultOptions LoadThroughOptions, itemOptions LoadThroughOptions) LoadThroughOptions {
	merged := defaultOptions
	if len(itemOptions.Fields) > 0 {
		merged.Fields = itemOptions.Fields
	}
	if itemOptions.Loader != nil {
		merged.Loader = itemOptions.Loader
	}
	if itemOptions.LoaderTimeout != 0 {
		merged.LoaderTimeout = itemOptions.LoaderTimeout
	}
	if itemOptions.AllowEmptyMarker != nil {
		merged.AllowEmptyMarker = itemOptions.AllowEmptyMarker
	}
	if itemOptions.ContextPolicy != nil {
		merged.ContextPolicy = itemOptions.ContextPolicy
	}
	return merged
}

// decodeValue 将缓存原始值写入调用方接收对象，nil 只查询状态。
func (m *Manager) decodeValue(value any, dest any) error {
	if dest == nil {
		return nil
	}
	destValue := reflect.ValueOf(dest)
	if destValue.Kind() != reflect.Ptr || destValue.IsNil() {
		return errors.Errorf("缓存读取目标必须是非空指针")
	}
	if text, ok := value.(string); ok {
		// 读取原始 String 不要求它是合法 JSON。
		if destText, ok := dest.(*string); ok {
			*destText = text
			return nil
		}
		return m.decoder([]byte(text), dest)
	}
	body, err := json.Marshal(value)
	if err != nil {
		return errors.Tag(err)
	}
	return m.decoder(body, dest)
}

// lookupRefreshSnapshot 优先用 RedisStore 的同槽快照把代际采样和业务读取合并为一次网络往返。
func (m *Manager) lookupRefreshSnapshot(ctx context.Context, params *LoadParams, dest any, resultKey string) (LookupResult, string, bool, error) {
	// 只对精确 RedisStore 启用内部优化；嵌入并重写 Read 的装饰 Store 必须继续走其公开读取语义。
	if store, ok := m.store.(*RedisStore); ok {
		snapshot, handled, err := store.readRefreshSnapshot(ctx, params.Key, params.Target.Type, params.Fields, resultKey)
		if err != nil {
			return LookupResult{}, "", false, errors.Tag(err)
		}
		if handled {
			var readErr error
			if !snapshot.ValueReady {
				readErr = ErrCacheMiss
			}
			result, err := m.lookupReadResult(ctx, params, dest, true, snapshot.Value, readErr)
			return result, snapshot.Result, snapshot.ResultReady, errors.Tag(err)
		}
	}
	observed, ready, err := m.readStringValue(ctx, resultKey)
	if err != nil {
		return LookupResult{}, "", false, errors.Tag(err)
	}
	result, err := m.lookup(ctx, params, dest, true)
	return result, observed, ready, errors.Tag(err)
}

// lookup 统一执行缓存读取，并按调用链决定是否记录底层命中指标。
func (m *Manager) lookup(ctx context.Context, params *LoadParams, dest any, recordMetrics bool) (LookupResult, error) {
	value, err := m.readLookupValue(ctx, params)
	return m.lookupReadResult(ctx, params, dest, recordMetrics, value, err)
}

// lookupReadResult 区分业务命中、负缓存与真实 miss。
func (m *Manager) lookupReadResult(ctx context.Context, params *LoadParams, dest any, recordMetrics bool, value any, err error) (LookupResult, error) {
	target := params.Target
	if err == nil {
		if err := m.decodeValue(value, dest); err != nil {
			return LookupResult{}, errors.Tag(err)
		}
		if recordMetrics {
			m.recordCacheHit(ctx, target.Index)
		}
		return LookupResult{State: LookupStateHit}, nil
	}
	// Store 读取失败不能降为 miss，否则会在 Redis 故障时继续回源。
	if !errors.Is(err, ErrCacheMiss) {
		return LookupResult{}, errors.Tag(err)
	}

	// 先识别负缓存，避免将无源数据解释为真实空集合。
	negative, emptyCollection, err := m.lookupMissMarkers(ctx, params)
	if err != nil {
		return LookupResult{}, errors.Tag(err)
	}
	if negative {
		if recordMetrics {
			m.recordCacheMiss(ctx, target.Index)
		}
		return LookupResult{State: LookupStateEmpty}, nil
	}
	if emptyCollection {
		// 真实空集合仍是业务命中，须按集合原类型写入接收对象。
		if err := m.decodeValue(emptyCollectionValue(target.Type), dest); err != nil {
			return LookupResult{}, errors.Tag(err)
		}
		if recordMetrics {
			m.recordCacheHit(ctx, target.Index)
		}
		return LookupResult{State: LookupStateHit}, nil
	}
	if recordMetrics {
		m.recordCacheMiss(ctx, target.Index)
	}
	return LookupResult{State: LookupStateMiss}, nil
}

// lookupMissMarkers 按负缓存、字段占位、真实空集合的优先级解释未命中。
func (m *Manager) lookupMissMarkers(ctx context.Context, params *LoadParams) (negative, emptyCollection bool, err error) {
	target, key := params.Target, params.Key
	collection := isCollectionType(target.Type)
	if target.AllowEmptyMarker {
		// 原生整键集合将两个存在性检查排在同一条管道。字段读取与自定义 Store 保持逐项判断。
		if store, ok := m.store.(*RedisStore); ok && collection && len(params.Fields) == 0 {
			return store.readMissMarkers(ctx, m.emptyKey(key), m.emptyCollectionKey(key))
		}
		negative, err = m.store.Exists(ctx, m.emptyKey(key))
		if err != nil || negative {
			return negative, false, err
		}
		negative, err = m.hasFieldsEmptyMarker(ctx, target, key, params.Fields)
		if err != nil || negative {
			return negative, false, err
		}
	}
	if collection {
		emptyCollection, err = m.store.Exists(ctx, m.emptyCollectionKey(key))
	}
	return false, emptyCollection, err
}
