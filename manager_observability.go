package tablecache

import (
	"context"
	// sha1 仅用于日志 key 脱敏摘要。
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	utils "github.com/Is999/go-utils"
)

// recordRefresh 每轮本地 flight 执行记录一次，耗时包含分布式锁等待和重试。
func (m *Manager) recordRefresh(ctx context.Context, index string, result string, duration time.Duration) {
	if m.metrics != nil {
		m.metrics.RecordRefresh(ctx, index, result, duration)
	}
}

// recordCacheHit 仅在值解码成功后计数，真实空集合也属于命中。
func (m *Manager) recordCacheHit(ctx context.Context, index string) {
	if m.metrics != nil {
		m.metrics.RecordCacheHit(ctx, index)
	}
}

// recordCacheMiss 包含负缓存命中，最终 empty 状态由 LookupMetrics 单独区分。
func (m *Manager) recordCacheMiss(ctx context.Context, index string) {
	if m.metrics != nil {
		m.metrics.RecordCacheMiss(ctx, index)
	}
}

// recordLockFailed 每次未获得刷新锁时计数，等待成功仍保留该竞争记录。
func (m *Manager) recordLockFailed(ctx context.Context, index string) {
	if m.metrics != nil {
		m.metrics.RecordLockFailed(ctx, index)
	}
}

// recordLoaderError 向可选扩展指标上报回源错误，纯无数据结果和刷新取消由调用方排除。
func (m *Manager) recordLoaderError(ctx context.Context, index string, err error) {
	extended, ok := m.metrics.(ExtendedMetrics)
	if ok {
		extended.RecordLoaderError(ctx, index, err)
	}
}

// recordEmptyMarkerWrite 记录已成功提交的负缓存，整 key 和字段占位共用此计数。
func (m *Manager) recordEmptyMarkerWrite(ctx context.Context, index string) {
	extended, ok := m.metrics.(ExtendedMetrics)
	if ok {
		extended.RecordEmptyMarkerWrite(ctx, index)
	}
}

// recordWaitTimeout 记录轮询次数耗尽，调用方上下文提前取消不计入此项。
func (m *Manager) recordWaitTimeout(ctx context.Context, index string) {
	extended, ok := m.metrics.(ExtendedMetrics)
	if ok {
		extended.RecordWaitTimeout(ctx, index)
	}
}

// recordPrefixWait 记录单 key 刷新等待提交锁，每次快照采样或提交至多记录一次。
func (m *Manager) recordPrefixWait(ctx context.Context, index string) {
	extended, ok := m.metrics.(ExtendedMetrics)
	if ok {
		extended.RecordPrefixWait(ctx, index)
	}
}

// recordPrefixRetry 记录单 key 因前缀全量刷新而重试的次数。
func (m *Manager) recordPrefixRetry(ctx context.Context, index string) {
	extended, ok := m.metrics.(ExtendedMetrics)
	if ok {
		extended.RecordPrefixRetry(ctx, index)
	}
}

// recordPrefixDelete 转交 Store 返回的删除计数，保留索引与扫描各自的计数口径。
func (m *Manager) recordPrefixDelete(ctx context.Context, index string, prefix string, count int64) {
	extended, ok := m.metrics.(ExtendedMetrics)
	if ok {
		extended.RecordPrefixDelete(ctx, index, prefix, count)
	}
}

// recordRefreshEntryCount 按 Loader 条目数记录提交量，包含真实空集合且不计内部元信息。
func (m *Manager) recordRefreshEntryCount(ctx context.Context, index string, count int) {
	extended, ok := m.metrics.(ExtendedMetrics)
	if ok {
		extended.RecordRefreshEntryCount(ctx, index, count)
	}
}

// recordLookupState 记录公开读取成功返回的最终状态，内部二次检查不重复上报。
func (m *Manager) recordLookupState(ctx context.Context, index string, state LookupState) {
	lookupMetrics, ok := m.metrics.(LookupMetrics)
	if ok {
		lookupMetrics.RecordLookupState(ctx, index, state)
	}
}

// recordLookupRefreshTriggered 按触发读穿的调用计数，共用一个 flight 的 waiter 也各记一次。
func (m *Manager) recordLookupRefreshTriggered(ctx context.Context, index string) {
	lookupMetrics, ok := m.metrics.(LookupMetrics)
	if ok {
		lookupMetrics.RecordLookupRefreshTriggered(ctx, index)
	}
}

// recordRefreshBatch 记录批量刷新与全量刷新任务的汇总指标。
func (m *Manager) recordRefreshBatch(ctx context.Context, mode string, summary RefreshBatchSummary) {
	refreshBatchMetrics, ok := m.metrics.(RefreshBatchMetrics)
	if ok {
		refreshBatchMetrics.RecordRefreshBatch(ctx, mode, refreshBatchResultLabel(summary), summary.Total, summary.Success, summary.Failed)
	}
}

// recordScanFallback 在已允许且即将执行 SCAN 时记录一次，不代表删除已经成功。
func (m *Manager) recordScanFallback(ctx context.Context, index string, prefix string) {
	scanFallbackMetrics, ok := m.metrics.(ScanFallbackMetrics)
	if ok {
		scanFallbackMetrics.RecordScanFallback(ctx, index, prefix)
	}
}

// eventMessage 统一构造脱敏后的日志字段，调用方在实际事件分支输出，便于定位来源。
func (m *Manager) eventMessage(event, index, key string, fields ...any) string {
	parts := []string{
		"component=tablecache",
		formatLogField("event", event),
	}
	if index != "" {
		parts = append(parts, formatLogField("index", index))
	}
	if key != "" {
		parts = append(parts, formatLogField("key", m.logFieldValue("key", key)))
	}
	for i := 0; i+1 < len(fields); i += 2 {
		name, ok := fields[i].(string)
		if !ok || strings.TrimSpace(name) == "" {
			continue
		}
		parts = append(parts, formatLogField(name, m.logFieldValue(name, fields[i+1])))
	}
	return strings.Join(parts, " ")
}

// refreshBatchMessage 保持两种批量刷新使用相同的状态标签与计数口径。
func (m *Manager) refreshBatchMessage(event string, summary RefreshBatchSummary) string {
	return m.eventMessage(event, "", "", "result", refreshBatchResultLabel(summary),
		"total", summary.Total, "success", summary.Success, "failed", summary.Failed)
}

// logFieldValue 返回日志字段值；启用脱敏后 key/prefix/lock_name/err 类字段只保留摘要。
func (m *Manager) logFieldValue(name string, value any) any {
	if !m.redactLogKeys {
		return value
	}
	text := strings.TrimSpace(fmt.Sprint(value))
	if text == "" {
		return value
	}
	if isLogErrorField(name) {
		return redactKeyForLog(text)
	}
	if !isLogKeyField(name) {
		return value
	}
	return redactKeyForLog(text)
}

// isLogKeyField 判断日志字段是否可能包含业务 Redis key。
func isLogKeyField(name string) bool {
	name = strings.ToLower(strings.TrimSpace(name))
	switch name {
	case "key", "prefix", "lock_name", "lock_key":
		return true
	default:
		return strings.HasSuffix(name, "_key") || strings.HasSuffix(name, "_prefix")
	}
}

// isLogErrorField 判断日志字段是否为错误文本；开启脱敏时错误文本可能携带业务 key，也需要摘要化。
func isLogErrorField(name string) bool {
	name = strings.ToLower(strings.TrimSpace(name))
	return name == "err" || name == "error"
}

// redactKeyForLog 把 Redis key 收敛为稳定摘要，便于关联排障同时避免泄漏业务参数。
func redactKeyForLog(key string) string {
	sum := sha1.Sum([]byte(key))
	return fmt.Sprintf("sha1:%s:len:%d", hex.EncodeToString(sum[:])[:12], len(key))
}

// formatLogField 把日志字段统一格式化为 key=value 风格，便于日志平台检索。
func formatLogField(name string, value any) string {
	switch data := value.(type) {
	case string:
		return fmt.Sprintf("%s=%q", name, data)
	case error:
		return fmt.Sprintf("%s=%q", name, data.Error())
	default:
		return fmt.Sprintf("%s=%v", name, value)
	}
}

// utilsLoggerAdapter 把 go-utils.Logger 适配为当前缓存管理器使用的 Logger。
type utilsLoggerAdapter struct {
	logger utils.Logger // logger 是 go-utils 日志实现
}

// Infof 将格式化日志转换为 go-utils 的文本消息，空适配器不输出。
func (l *utilsLoggerAdapter) Infof(format string, args ...any) {
	if l == nil || l.logger == nil {
		return
	}
	l.logger.Info(fmt.Sprintf(format, args...))
}

// Warnf 将格式化警告转换为 go-utils 的文本消息，空适配器不输出。
func (l *utilsLoggerAdapter) Warnf(format string, args ...any) {
	if l == nil || l.logger == nil {
		return
	}
	l.logger.Warn(fmt.Sprintf(format, args...))
}

// refreshBatchResultLabel 返回当前批量刷新或全量刷新的结果标签。
func refreshBatchResultLabel(summary RefreshBatchSummary) string {
	if summary.Total == 0 {
		return "empty"
	}
	if summary.HasError() {
		return "partial_failed"
	}
	return "success"
}
