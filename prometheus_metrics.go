package tablecache

import (
	"context"
	"math"
	"slices"
	"time"

	"github.com/Is999/go-utils/errors"

	"github.com/prometheus/client_golang/prometheus"
)

// defaultRefreshEntryBuckets 表示单次刷新写入条数直方图默认桶。
var defaultRefreshEntryBuckets = []float64{0, 1, 2, 5, 10, 20, 50, 100, 200, 500}

// PrometheusMetricsOption 表示 Prometheus 指标适配器的可选配置。
type PrometheusMetricsOption func(*PrometheusMetricsConfig)

// PrometheusMetricsConfig 仅在构造时消费，桶切片在所有 Option 应用后复制。
type PrometheusMetricsConfig struct {
	Namespace           string                // Namespace 为指标名称前缀；空值时不添加此段
	Subsystem           string                // Subsystem 为 Namespace 后的名称段；空值时省略
	Registerer          prometheus.Registerer // Registerer 是指标注册器，nil 时默认使用全局注册器
	RefreshBuckets      []float64             // RefreshBuckets 以秒为单位，必须严格递增且不含 NaN
	RefreshEntryBuckets []float64             // RefreshEntryBuckets 以条数为单位，同时用于写入条数和批次规模直方图
}

// PrometheusMetrics 经构造器注册后可并发写入本地指标，不受请求取消影响。
type PrometheusMetrics struct {
	refreshTotal                *prometheus.CounterVec   // 本地 flight 次数，包含等待其它实例完成的轮次
	refreshDuration             *prometheus.HistogramVec // refreshDuration 按秒观察刷新耗时，标签与 refreshTotal 相同
	cacheHitTotal               *prometheus.CounterVec   // 包含真实空集合命中，不包含负缓存命中
	cacheMissTotal              *prometheus.CounterVec   // 包含负缓存命中；最终 empty 状态由 lookupStateTotal 区分
	lockFailedTotal             *prometheus.CounterVec   // lockFailedTotal 记录锁竞争失败次数
	loaderErrorTotal            *prometheus.CounterVec   // loaderErrorTotal 记录 Loader 错误次数
	emptyMarkerWriteTotal       *prometheus.CounterVec   // emptyMarkerWriteTotal 记录空值占位写入次数
	waitTimeoutTotal            *prometheus.CounterVec   // waitTimeoutTotal 记录等待重建超时次数
	prefixWaitTotal             *prometheus.CounterVec   // prefixWaitTotal 记录单 key 等待前缀提交锁的次数
	prefixRetryTotal            *prometheus.CounterVec   // prefixRetryTotal 记录单 key 因前缀全量刷新重试的次数
	prefixDeleteTotal           *prometheus.CounterVec   // 成功清理次数，包含全量刷新对账
	prefixDeleteKeysTotal       *prometheus.CounterVec   // 实际删除量，成功降级时合计索引与 SCAN
	refreshEntryCount           *prometheus.HistogramVec // Loader 提交条目数，含空集合、不含内部 marker
	lookupStateTotal            *prometheus.CounterVec   // lookupStateTotal 记录每次逻辑读取的最终状态
	lookupRefreshTriggeredTotal *prometheus.CounterVec   // 记录参与刷新流程的读取，包含等待或复用其它请求的结果
	refreshBatchTotal           *prometheus.CounterVec   // refreshBatchTotal 记录批量刷新与全量刷新任务次数
	refreshBatchSize            *prometheus.HistogramVec // refreshBatchSize 记录每次批量刷新涉及的目标数量
	refreshBatchSuccessItems    *prometheus.CounterVec   // refreshBatchSuccessItems 记录批量刷新成功条目数量
	refreshBatchFailedItems     *prometheus.CounterVec   // refreshBatchFailedItems 记录批量刷新失败条目数量
	scanFallbackTotal           *prometheus.CounterVec   // scanFallbackTotal 记录实际执行的前缀降级 SCAN 次数
}

// WithPrometheusNamespace 设置 Prometheus 指标命名空间。
func WithPrometheusNamespace(namespace string) PrometheusMetricsOption {
	return func(config *PrometheusMetricsConfig) {
		config.Namespace = namespace
	}
}

// WithPrometheusSubsystem 设置 Prometheus 指标子系统。
func WithPrometheusSubsystem(subsystem string) PrometheusMetricsOption {
	return func(config *PrometheusMetricsConfig) {
		config.Subsystem = subsystem
	}
}

// WithPrometheusRegisterer 设置 Prometheus 指标注册器。
func WithPrometheusRegisterer(registerer prometheus.Registerer) PrometheusMetricsOption {
	return func(config *PrometheusMetricsConfig) {
		if isNilInterface(registerer) {
			config.Registerer = nil
			return
		}
		config.Registerer = registerer
	}
}

// WithPrometheusRefreshBuckets 设置刷新耗时桶，单位为秒。
func WithPrometheusRefreshBuckets(buckets []float64) PrometheusMetricsOption {
	return func(config *PrometheusMetricsConfig) {
		// 空切片不覆盖已配置的桶。
		if len(buckets) > 0 {
			// 每次应用 Option 都取得副本，避免不同构造共享调用方的可变切片。
			config.RefreshBuckets = slices.Clone(buckets)
		}
	}
}

// WithPrometheusRefreshEntryBuckets 为刷新条目数和批次规模设置共用的桶。
func WithPrometheusRefreshEntryBuckets(buckets []float64) PrometheusMetricsOption {
	return func(config *PrometheusMetricsConfig) {
		// 空切片不覆盖已配置的桶。
		if len(buckets) > 0 {
			// 每次应用 Option 都取得副本，避免不同构造共享调用方的可变切片。
			config.RefreshEntryBuckets = slices.Clone(buckets)
		}
	}
}

// NewPrometheusMetrics 注册或复用兼容指标向量，失败时保留此前已注册项。
func NewPrometheusMetrics(opts ...PrometheusMetricsOption) (*PrometheusMetrics, error) {
	config := PrometheusMetricsConfig{
		Registerer:          prometheus.DefaultRegisterer,
		RefreshBuckets:      append([]float64(nil), prometheus.DefBuckets...),
		RefreshEntryBuckets: slices.Clone(defaultRefreshEntryBuckets),
	}
	for _, opt := range opts {
		if isNilInterface(opt) {
			return nil, errors.Wrapf(ErrInvalidConfig, "Prometheus Option不能为空")
		}
		opt(&config)
	}
	if isNilInterface(config.Registerer) {
		config.Registerer = prometheus.DefaultRegisterer
	}
	// 自定义 Option 也可直接赋调用方切片；延迟创建的 Histogram 必须持有独立桶配置。
	config.RefreshBuckets = slices.Clone(config.RefreshBuckets)
	config.RefreshEntryBuckets = slices.Clone(config.RefreshEntryBuckets)
	if err := validateHistogramBuckets("刷新耗时", config.RefreshBuckets); err != nil {
		return nil, errors.Tag(err)
	}
	if err := validateHistogramBuckets("刷新写入条数", config.RefreshEntryBuckets); err != nil {
		return nil, errors.Tag(err)
	}
	// 共享 Registry 中的指标可能已被其它使用者复用，不能在后续注册失败时回滚。
	metrics := &PrometheusMetrics{}
	var err error
	metrics.refreshTotal, err = registerCounterVec(config,
		"refresh_total", "tablecache refresh total count",
		"index", "result",
	)
	if err != nil {
		return nil, errors.Tag(err)
	}
	metrics.refreshDuration, err = registerHistogramVec(config,
		"refresh_duration_seconds", "tablecache refresh duration in seconds", config.RefreshBuckets,
		"index", "result",
	)
	if err != nil {
		return nil, errors.Tag(err)
	}
	metrics.cacheHitTotal, err = registerCounterVec(config,
		"cache_hit_total", "tablecache cache hit total count",
		"index",
	)
	if err != nil {
		return nil, errors.Tag(err)
	}
	metrics.cacheMissTotal, err = registerCounterVec(config,
		"cache_miss_total", "tablecache cache miss total count",
		"index",
	)
	if err != nil {
		return nil, errors.Tag(err)
	}
	metrics.lockFailedTotal, err = registerCounterVec(config,
		"lock_failed_total", "tablecache lock failed total count",
		"index",
	)
	if err != nil {
		return nil, errors.Tag(err)
	}
	metrics.loaderErrorTotal, err = registerCounterVec(config,
		"loader_error_total", "tablecache loader error total count",
		"index",
	)
	if err != nil {
		return nil, errors.Tag(err)
	}
	metrics.emptyMarkerWriteTotal, err = registerCounterVec(config,
		"empty_marker_write_total", "tablecache empty marker write total count",
		"index",
	)
	if err != nil {
		return nil, errors.Tag(err)
	}
	metrics.waitTimeoutTotal, err = registerCounterVec(config,
		"wait_timeout_total", "tablecache wait timeout total count",
		"index",
	)
	if err != nil {
		return nil, errors.Tag(err)
	}
	metrics.prefixWaitTotal, err = registerCounterVec(config,
		"prefix_wait_total", "tablecache prefix full refresh wait total count",
		"index",
	)
	if err != nil {
		return nil, errors.Tag(err)
	}
	metrics.prefixRetryTotal, err = registerCounterVec(config,
		"prefix_retry_total", "tablecache prefix full refresh retry total count",
		"index",
	)
	if err != nil {
		return nil, errors.Tag(err)
	}
	metrics.prefixDeleteTotal, err = registerCounterVec(config,
		"prefix_delete_total", "tablecache prefix delete total count",
		"index",
	)
	if err != nil {
		return nil, errors.Tag(err)
	}
	metrics.prefixDeleteKeysTotal, err = registerCounterVec(config,
		"prefix_delete_keys_total", "tablecache prefix delete actual deleted key total count",
		"index",
	)
	if err != nil {
		return nil, errors.Tag(err)
	}
	metrics.refreshEntryCount, err = registerHistogramVec(config,
		"refresh_entry_count", "tablecache refresh written entry count", config.RefreshEntryBuckets,
		"index",
	)
	if err != nil {
		return nil, errors.Tag(err)
	}
	metrics.lookupStateTotal, err = registerCounterVec(config,
		"lookup_state_total", "tablecache logical lookup final state total count",
		"index", "state",
	)
	if err != nil {
		return nil, errors.Tag(err)
	}
	metrics.lookupRefreshTriggeredTotal, err = registerCounterVec(config,
		"lookup_refresh_triggered_total", "tablecache lookup refresh triggered total count",
		"index",
	)
	if err != nil {
		return nil, errors.Tag(err)
	}
	metrics.refreshBatchTotal, err = registerCounterVec(config,
		"refresh_batch_total", "tablecache refresh batch total count",
		"mode", "result",
	)
	if err != nil {
		return nil, errors.Tag(err)
	}
	metrics.refreshBatchSize, err = registerHistogramVec(config,
		"refresh_batch_size", "tablecache refresh batch size", config.RefreshEntryBuckets,
		"mode", "result",
	)
	if err != nil {
		return nil, errors.Tag(err)
	}
	metrics.refreshBatchSuccessItems, err = registerCounterVec(config,
		"refresh_batch_success_items_total", "tablecache refresh batch success item total count",
		"mode",
	)
	if err != nil {
		return nil, errors.Tag(err)
	}
	metrics.refreshBatchFailedItems, err = registerCounterVec(config,
		"refresh_batch_failed_items_total", "tablecache refresh batch failed item total count",
		"mode",
	)
	if err != nil {
		return nil, errors.Tag(err)
	}
	metrics.scanFallbackTotal, err = registerCounterVec(config,
		"scan_fallback_total", "tablecache executed prefix delete scan fallback total count",
		"index",
	)
	if err != nil {
		return nil, errors.Tag(err)
	}
	return metrics, nil
}

// validateHistogramBuckets 在构造期拒绝非法桶，避免首次记录指标时触发 Prometheus panic。
func validateHistogramBuckets(name string, buckets []float64) error {
	for index, bucket := range buckets {
		if math.IsNaN(bucket) {
			return errors.Errorf("%s直方图桶不能包含NaN: index=%d", name, index)
		}
		if index > 0 && buckets[index-1] >= bucket {
			return errors.Errorf("%s直方图桶必须严格递增: index=%d", name, index)
		}
	}
	return nil
}

// RecordRefresh 按 Manager 本轮的最终结果记录刷新。
func (m *PrometheusMetrics) RecordRefresh(ctx context.Context, index string, result string, duration time.Duration) {
	addMetricCounter(m.refreshTotal, 1, index, result)
	// 本轮锁等待和重试时间一并计入耗时，统一转换为秒。
	observeMetricHistogram(m.refreshDuration, duration.Seconds(), index, result)
}

// RecordCacheHit 在解码成功后计数；Manager 的真实空集合也属于命中。
func (m *PrometheusMetrics) RecordCacheHit(ctx context.Context, index string) {
	addMetricCounter(m.cacheHitTotal, 1, index)
}

// RecordCacheMiss 包含 Manager 的负缓存命中，最终 empty 状态由 RecordLookupState 区分。
func (m *PrometheusMetrics) RecordCacheMiss(ctx context.Context, index string) {
	addMetricCounter(m.cacheMissTotal, 1, index)
}

// RecordLockFailed 记录锁竞争失败次数。
func (m *PrometheusMetrics) RecordLockFailed(ctx context.Context, index string) {
	addMetricCounter(m.lockFailedTotal, 1, index)
}

// RecordLoaderError 只累计错误次数，不以错误文本构造标签，避免敏感信息和高基数序列。
func (m *PrometheusMetrics) RecordLoaderError(ctx context.Context, index string, err error) {
	addMetricCounter(m.loaderErrorTotal, 1, index)
}

// RecordEmptyMarkerWrite 记录空值占位写入次数。
func (m *PrometheusMetrics) RecordEmptyMarkerWrite(ctx context.Context, index string) {
	addMetricCounter(m.emptyMarkerWriteTotal, 1, index)
}

// RecordWaitTimeout 记录等待重建超时次数。
func (m *PrometheusMetrics) RecordWaitTimeout(ctx context.Context, index string) {
	addMetricCounter(m.waitTimeoutTotal, 1, index)
}

// RecordPrefixWait 记录单 key 等待前缀提交锁的次数，不区分持锁方的操作类型。
func (m *PrometheusMetrics) RecordPrefixWait(ctx context.Context, index string) {
	addMetricCounter(m.prefixWaitTotal, 1, index)
}

// RecordPrefixRetry 记录单 key 因前缀全量刷新重试的次数。
func (m *PrometheusMetrics) RecordPrefixRetry(ctx context.Context, index string) {
	addMetricCounter(m.prefixRetryTotal, 1, index)
}

// RecordPrefixDelete 记录已完成的前缀清理，prefix 不进入指标标签。
func (m *PrometheusMetrics) RecordPrefixDelete(ctx context.Context, index string, prefix string, count int64) {
	// 全量对账也计为清理完成，后续刷新失败不撤回本次计数。
	addMetricCounter(m.prefixDeleteTotal, 1, index)
	addMetricCounter(m.prefixDeleteKeysTotal, float64(count), index)
}

// RecordRefreshEntryCount 按 Loader 条目计量，真实空集合也占一条，内部 marker 不计入。
func (m *PrometheusMetrics) RecordRefreshEntryCount(ctx context.Context, index string, count int) {
	observeMetricHistogram(m.refreshEntryCount, float64(count), index)
}

// RecordLookupState 记录一次逻辑读取的最终状态。
func (m *PrometheusMetrics) RecordLookupState(ctx context.Context, index string, state LookupState) {
	addMetricCounter(m.lookupStateTotal, 1, index, string(state))
}

// RecordLookupRefreshTriggered 按参与刷新流程的读取计数，等待和复用不会折算为一次 Loader 执行。
func (m *PrometheusMetrics) RecordLookupRefreshTriggered(ctx context.Context, index string) {
	addMetricCounter(m.lookupRefreshTriggeredTotal, 1, index)
}

// RecordRefreshBatch 记录批次规模及结果；total、success、failed 均由调用方传入非负条数。
func (m *PrometheusMetrics) RecordRefreshBatch(ctx context.Context, mode string, result string, total int, success int, failed int) {
	addMetricCounter(m.refreshBatchTotal, 1, mode, result)
	observeMetricHistogram(m.refreshBatchSize, float64(total), mode, result)
	addMetricCounter(m.refreshBatchSuccessItems, float64(success), mode)
	addMetricCounter(m.refreshBatchFailedItems, float64(failed), mode)
}

// RecordScanFallback 每次前缀删除降级记一次，不按 SCAN 页数或原始 prefix 建立序列。
func (m *PrometheusMetrics) RecordScanFallback(ctx context.Context, index string, prefix string) {
	addMetricCounter(m.scanFallbackTotal, 1, index)
}

// addMetricCounter 记录合法标签下的非负增量。
func addMetricCounter(vector *prometheus.CounterVec, count float64, labels ...string) {
	// Counter 不接受负增量，丢弃错误样本以免触发 panic。
	if count < 0 {
		return
	}
	// 标签校验失败只丢弃样本，不能中断缓存请求。
	if metric, err := vector.GetMetricWithLabelValues(labels...); err == nil {
		metric.Add(count)
	}
}

// observeMetricHistogram 记录非负的耗时或条数样本。
func observeMetricHistogram(vector *prometheus.HistogramVec, value float64, labels ...string) {
	if value < 0 {
		return
	}
	// 非法标签直接丢弃，不转义以免合并不同目标的序列。
	if metric, err := vector.GetMetricWithLabelValues(labels...); err == nil {
		metric.Observe(value)
	}
}

// registerCounterVec 在配置的命名空间内注册或复用计数向量。
func registerCounterVec(config PrometheusMetricsConfig, name string, help string, labels ...string) (*prometheus.CounterVec, error) {
	counter := prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: config.Namespace,
		Subsystem: config.Subsystem,
		Name:      name,
		Help:      help,
	}, labels)
	err := config.Registerer.Register(counter)
	if err == nil {
		return counter, nil
	}
	existingError, ok := errors.AsType[prometheus.AlreadyRegisteredError](err)
	if !ok {
		return nil, errors.Tag(err)
	}
	existingCounter, ok := existingError.ExistingCollector.(*prometheus.CounterVec)
	if !ok {
		return nil, errors.Tag(err)
	}
	// Registry 认为名称相同还不够，按位置写标签要求定义及 Curry 状态一致。
	if err := validateRegisteredMetricVec(existingCounter.MetricVec, counter.MetricVec, labels); err != nil {
		return nil, errors.Tag(err)
	}
	return existingCounter, nil
}

// registerHistogramVec 在配置的命名空间内注册或复用直方图向量。
func registerHistogramVec(config PrometheusMetricsConfig, name string, help string, buckets []float64, labels ...string) (*prometheus.HistogramVec, error) {
	histogram := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: config.Namespace,
		Subsystem: config.Subsystem,
		Name:      name,
		Help:      help,
		Buckets:   buckets,
	}, labels)
	err := config.Registerer.Register(histogram)
	if err == nil {
		return histogram, nil
	}
	existingError, ok := errors.AsType[prometheus.AlreadyRegisteredError](err)
	if !ok {
		return nil, errors.Tag(err)
	}
	existingHistogram, ok := existingError.ExistingCollector.(*prometheus.HistogramVec)
	if !ok {
		return nil, errors.Tag(err)
	}
	// 重复注册沿用已有桶，但标签必须仍能按当前位置写入。
	if err := validateRegisteredMetricVec(existingHistogram.MetricVec, histogram.MetricVec, labels); err != nil {
		return nil, errors.Tag(err)
	}
	return existingHistogram, nil
}

// validateRegisteredMetricVec 确认复用向量能安全接受完整的位置标签。
func validateRegisteredMetricVec(existing *prometheus.MetricVec, requested *prometheus.MetricVec, labels []string) error {
	// MetricVec 恰好描述一个指标，容量为 1 可直接读取；不适用于任意数量描述符的 Collector。
	descriptors := make(chan *prometheus.Desc, 1)
	existing.Describe(descriptors)
	existingDesc := <-descriptors
	requested.Describe(descriptors)
	requestedDesc := <-descriptors
	// 直接比较当前 client 版本生成的完整描述，不解析文本；其中保留了 variable labels 的原始顺序。
	if existingDesc.String() != requestedDesc.String() {
		return errors.Wrapf(ErrInvalidConfig, "已注册指标的标签定义或顺序不一致: %s", requestedDesc)
	}
	// 固定全部预期标签只创建向量视图，不创建采样序列；已有固定标签会返回错误。
	probe := make(prometheus.Labels, len(labels))
	for _, label := range labels {
		probe[label] = ""
	}
	if _, err := existing.CurryWith(probe); err != nil {
		return errors.Wrapf(ErrInvalidConfig, "已注册指标不能按完整标签记录: %s: %v", requestedDesc, err)
	}
	return nil
}
