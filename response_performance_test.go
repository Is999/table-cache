package tablecache

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

// TestBatchAdminResponsesPreserveEmptyArrays 固定空批次的 JSON 数组形状，避免减少汇总次数时把 [] 变成 null。
func TestBatchAdminResponsesPreserveEmptyArrays(t *testing.T) {
	for _, results := range [][]LoadThroughBatchResult{nil, {}} {
		response := BuildLoadThroughBatchAdminResponse(results)
		if !response.Success || response.Summary.Total != 0 || response.Summary.FailedKeys == nil || response.Items == nil {
			t.Fatalf("empty load-through response = %+v, want success with non-nil empty arrays", response)
		}
		body, err := json.Marshal(response)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(body), `"failedKeys":[]`) || !strings.Contains(string(body), `"items":[]`) {
			t.Fatalf("empty load-through JSON = %s, want empty arrays", body)
		}
	}
	for _, results := range [][]RefreshBatchResult{nil, {}} {
		response := BuildRefreshBatchAdminResponse(results)
		if !response.Success || response.Summary.Total != 0 || response.Summary.FailedKeys == nil || response.Items == nil {
			t.Fatalf("empty refresh response = %+v, want success with non-nil empty arrays", response)
		}
		body, err := json.Marshal(response)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(body), `"failedKeys":[]`) || !strings.Contains(string(body), `"items":[]`) {
			t.Fatalf("empty refresh JSON = %s, want empty arrays", body)
		}
	}
}

// TestBatchAdminResponsesRebuildFailureKeys 验证管理响应始终以本次逐项结果为准。
func TestBatchAdminResponsesRebuildFailureKeys(t *testing.T) {
	loadResults := []LoadThroughBatchResult{
		{Key: "user:2", Error: ErrTargetNotFound},
		{Key: "user:1", LookupResult: LookupResult{State: LookupStateHit, Refreshed: true}},
		{Key: "user:2", Error: ErrLoaderRequired},
	}
	refreshResults := []RefreshBatchResult{
		{Key: "user:2", Error: ErrTargetNotFound},
		{Key: "user:1"},
		{Key: "user:2", Error: ErrLoaderRequired},
	}
	wantLoadSummary := LoadThroughBatchSummary{
		Total: 3, Success: 1, Failed: 2, Hit: 1, Refreshed: 1, FailedKeys: []string{"user:2", "user:2"},
	}
	wantRefreshSummary := RefreshBatchSummary{
		Total: 3, Success: 1, Failed: 2, FailedKeys: []string{"user:2", "user:2"},
	}
	loadResponse := BuildLoadThroughBatchAdminResponse(loadResults)
	refreshResponse := BuildRefreshBatchAdminResponse(refreshResults)
	if !reflect.DeepEqual(loadResponse.Summary, wantLoadSummary) || !reflect.DeepEqual(refreshResponse.Summary, wantRefreshSummary) {
		t.Fatalf("summaries = (%+v, %+v), want failures in input order", loadResponse.Summary, refreshResponse.Summary)
	}
	// 聚合错误不能覆盖逐项结果或改变失败 key 的输入顺序。
	for _, aggregateErr := range []error{nil, ErrInvalidConfig} {
		loadResponse = BuildLoadThroughBatchAdminResponseWithSummary(loadResults, LoadThroughBatchSummary{Total: 99, FailedKeys: []string{"stale"}}, aggregateErr)
		refreshResponse = BuildRefreshBatchAdminResponseWithSummary(refreshResults, RefreshBatchSummary{Total: 99, FailedKeys: []string{"stale"}}, aggregateErr)
		if !reflect.DeepEqual(loadResponse.Summary, wantLoadSummary) || !reflect.DeepEqual(refreshResponse.Summary, wantRefreshSummary) {
			t.Fatalf("summaries = (%+v, %+v), want stale summaries rebuilt", loadResponse.Summary, refreshResponse.Summary)
		}
		if loadResponse.Success || refreshResponse.Success || loadResponse.Code != AdminCodePartialFailure || refreshResponse.Code != AdminCodePartialFailure {
			t.Fatalf("batch status = (%+v, %+v), want partial failure ahead of aggregate error", loadResponse, refreshResponse)
		}
		// 原始聚合错误仍留给调用方记录，管理响应不能替换或丢失它。
		if loadResponse.Error != aggregateErr || refreshResponse.Error != aggregateErr {
			t.Fatalf("aggregate errors = (%v, %v), want original %v", loadResponse.Error, refreshResponse.Error, aggregateErr)
		}
	}
	// 没有逐项结果时，WithSummary 仍接受外部汇总，不能把摘要接口的失败状态重置成空批次成功。
	if got := BuildLoadThroughBatchAdminResponseWithSummary(nil, wantLoadSummary, ErrInvalidConfig); got.Success || !reflect.DeepEqual(got.Summary, wantLoadSummary) || got.Error != ErrInvalidConfig {
		t.Fatalf("summary-only load-through response = %+v, want supplied failure summary", got)
	}
	if got := BuildRefreshBatchAdminResponseWithSummary(nil, wantRefreshSummary, ErrInvalidConfig); got.Success || !reflect.DeepEqual(got.Summary, wantRefreshSummary) || got.Error != ErrInvalidConfig {
		t.Fatalf("summary-only refresh response = %+v, want supplied failure summary", got)
	}
}

// BenchmarkBatchAdminResponse 分别覆盖空批次、普通批次和大批次；半数失败用于观察 FailedKeys 重复汇总的分配成本。
func BenchmarkBatchAdminResponse(b *testing.B) {
	for _, size := range []int{0, 32, 1024} {
		for _, failures := range []bool{false, true} {
			loadResults := make([]LoadThroughBatchResult, size)
			refreshResults := make([]RefreshBatchResult, size)
			for index := range size {
				key := fmt.Sprintf("user:%d", index)
				loadResults[index] = LoadThroughBatchResult{Key: key, LookupResult: LookupResult{State: LookupStateHit}}
				refreshResults[index] = RefreshBatchResult{Key: key}
				if failures && index%2 == 0 {
					loadResults[index].Error = ErrTargetNotFound
					refreshResults[index].Error = ErrTargetNotFound
				}
			}
			b.Run(fmt.Sprintf("load-through/items=%d/failures=%t", size, failures), func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					BuildLoadThroughBatchAdminResponse(loadResults)
				}
			})
			b.Run(fmt.Sprintf("refresh/items=%d/failures=%t", size, failures), func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					BuildRefreshBatchAdminResponse(refreshResults)
				}
			})
		}
	}
}
