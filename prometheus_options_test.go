package tablecache

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// TestPrometheusMetricsCopiesCustomOptionBuckets 覆盖公开 Option 直接赋值的入口，调用方修改原切片不能破坏延迟创建的 Histogram。
func TestPrometheusMetricsCopiesCustomOptionBuckets(t *testing.T) {
	for _, metric := range []string{"refresh_duration_seconds", "refresh_entry_count", "refresh_batch_size"} {
		t.Run(metric, func(t *testing.T) {
			registry := prometheus.NewRegistry()
			buckets := []float64{1, 2, 5}
			metrics, err := NewPrometheusMetrics(WithPrometheusRegisterer(registry), func(config *PrometheusMetricsConfig) {
				if metric == "refresh_duration_seconds" {
					config.RefreshBuckets = buckets
				} else {
					config.RefreshEntryBuckets = buckets
				}
			})
			if err != nil {
				t.Fatal(err)
			}
			// 首次记录前破坏调用方切片；若构造器未取得独立副本，Prometheus 会因重复桶而 panic。
			buckets[1] = buckets[0]
			defer func() {
				if recovered := recover(); recovered != nil {
					t.Errorf("recording after caller bucket mutation panicked: %v", recovered)
				}
			}()
			labels := map[string]string{"index": "user"}
			switch metric {
			case "refresh_duration_seconds":
				labels["result"] = "success"
				metrics.RecordRefresh(testContext(), "user", "success", time.Second)
			case "refresh_entry_count":
				metrics.RecordRefreshEntryCount(testContext(), "user", 1)
			case "refresh_batch_size":
				labels = map[string]string{"mode": "keys", "result": "success"}
				metrics.RecordRefreshBatch(testContext(), "keys", "success", 1, 1, 0)
			}
			families, err := registry.Gather()
			if err != nil {
				t.Fatal(err)
			}
			histogram := findMetric(t, families, metric, labels).GetHistogram()
			if histogram.GetSampleCount() != 1 || len(histogram.GetBucket()) != 3 {
				t.Fatalf("histogram = %v, want one sample in the original three buckets", histogram)
			}
			for index, bound := range []float64{1, 2, 5} {
				if got := histogram.GetBucket()[index].GetUpperBound(); got != bound {
					t.Fatalf("bucket %d upper bound = %v, want %v", index, got, bound)
				}
			}
		})
	}
}
