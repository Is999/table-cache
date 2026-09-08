package tablecache

// RefreshBatchAdminItem 表示管理页可直接返回的单条批量刷新结果。
type RefreshBatchAdminItem struct {
	Key     string `json:"key"`     // 沿用逐项结果的 key，不额外规范化或去重
	Success bool   `json:"success"` // 无刷新错误即为 true，允许成功的空回源结果
	Code    string `json:"code"`    // Code 是稳定且不包含内部细节的结果码
	Message string `json:"message"` // Message 是可安全展示的结果文案
	Error   error  `json:"-"`       // Error 保留原始错误，供调用方在受控日志中使用
}

// RefreshBatchAdminResponse 表示管理页批量刷新接口可直接返回的标准 JSON 结构。
type RefreshBatchAdminResponse struct {
	Success bool                    `json:"success"` // Success 表示整批是否全部成功
	Code    string                  `json:"code"`    // Code 是稳定且不包含内部细节的结果码
	Message string                  `json:"message"` // Message 是面向管理页展示的安全文案
	Error   error                   `json:"-"`       // Error 保留整批聚合错误，供调用方在受控日志中使用
	Summary RefreshBatchSummary     `json:"summary"` // 有明细时重新汇总；无明细时保留调用方提供的统计
	Items   []RefreshBatchAdminItem `json:"items"`   // 保留输入顺序和重复项；构造器在空批次返回 [] 而非 null
}

// BuildRefreshBatchAdminResponse 根据批量刷新结果构建管理页标准响应结构。
func BuildRefreshBatchAdminResponse(results []RefreshBatchResult) RefreshBatchAdminResponse {
	// 非空批次由 WithSummary 统一汇总；空批次仍输出 failedKeys: []，保持管理页 JSON 形状。
	return BuildRefreshBatchAdminResponseWithSummary(results, RefreshBatchSummary{FailedKeys: []string{}}, nil)
}

// BuildRefreshBatchAdminResponseWithSummary 将批量刷新结果转换为不含内部错误详情的管理响应。
func BuildRefreshBatchAdminResponseWithSummary(results []RefreshBatchResult, summary RefreshBatchSummary, err error) RefreshBatchAdminResponse {
	// 有明细时重算可能过期的汇总，无明细时保留调用方统计。
	if len(results) > 0 {
		summary = SummarizeRefreshBatchResults(results)
	}
	items := make([]RefreshBatchAdminItem, 0, len(results))
	for _, result := range results {
		code, message := adminErrorDetails(result.Error)
		items = append(items, RefreshBatchAdminItem{
			Key:     result.Key,
			Success: result.Error == nil,
			Code:    code,
			Message: message,
			Error:   result.Error,
		})
	}
	success, code, message := adminBatchResult(
		summary.HasError(),
		err,
		"批量刷新执行成功",
		"批量刷新存在失败项",
	)
	return RefreshBatchAdminResponse{
		Success: success,
		Code:    code,
		Message: message,
		Error:   err,
		Summary: summary,
		Items:   items,
	}
}
