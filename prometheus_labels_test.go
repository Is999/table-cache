package tablecache

import (
	"context"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
)

// TestPrometheusMetricsInvalidLabels 不可编码的样本应被丢弃，后续合法样本仍可采集。
func TestPrometheusMetricsInvalidLabels(t *testing.T) {
	invalid := "binary\xff"
	tests := []struct {
		name   string
		record func(*PrometheusMetrics, context.Context)
	}{
		{"refresh index", func(m *PrometheusMetrics, ctx context.Context) { m.RecordRefresh(ctx, invalid, "success", time.Second) }},
		{"refresh result", func(m *PrometheusMetrics, ctx context.Context) { m.RecordRefresh(ctx, "valid", invalid, time.Second) }},
		{"hit", func(m *PrometheusMetrics, ctx context.Context) { m.RecordCacheHit(ctx, invalid) }},
		{"miss", func(m *PrometheusMetrics, ctx context.Context) { m.RecordCacheMiss(ctx, invalid) }},
		{"lock", func(m *PrometheusMetrics, ctx context.Context) { m.RecordLockFailed(ctx, invalid) }},
		{"loader", func(m *PrometheusMetrics, ctx context.Context) { m.RecordLoaderError(ctx, invalid, ErrNotFound) }},
		{"empty", func(m *PrometheusMetrics, ctx context.Context) { m.RecordEmptyMarkerWrite(ctx, invalid) }},
		{"timeout", func(m *PrometheusMetrics, ctx context.Context) { m.RecordWaitTimeout(ctx, invalid) }},
		{"prefix wait", func(m *PrometheusMetrics, ctx context.Context) { m.RecordPrefixWait(ctx, invalid) }},
		{"prefix retry", func(m *PrometheusMetrics, ctx context.Context) { m.RecordPrefixRetry(ctx, invalid) }},
		{"prefix delete", func(m *PrometheusMetrics, ctx context.Context) { m.RecordPrefixDelete(ctx, invalid, "ignored", 1) }},
		{"entries", func(m *PrometheusMetrics, ctx context.Context) { m.RecordRefreshEntryCount(ctx, invalid, 1) }},
		{"lookup index", func(m *PrometheusMetrics, ctx context.Context) { m.RecordLookupState(ctx, invalid, LookupStateMiss) }},
		{"lookup state", func(m *PrometheusMetrics, ctx context.Context) {
			m.RecordLookupState(ctx, "valid", LookupState(invalid))
		}},
		{"triggered", func(m *PrometheusMetrics, ctx context.Context) { m.RecordLookupRefreshTriggered(ctx, invalid) }},
		{"batch mode", func(m *PrometheusMetrics, ctx context.Context) {
			m.RecordRefreshBatch(ctx, invalid, "success", 1, 1, 0)
		}},
		{"batch result", func(m *PrometheusMetrics, ctx context.Context) { m.RecordRefreshBatch(ctx, "keys", invalid, 1, 1, 0) }},
		{"scan", func(m *PrometheusMetrics, ctx context.Context) { m.RecordScanFallback(ctx, invalid, "ignored") }},
		{"negative delete count", func(m *PrometheusMetrics, ctx context.Context) { m.RecordPrefixDelete(ctx, "valid", "ignored", -1) }},
		{"negative batch count", func(m *PrometheusMetrics, ctx context.Context) {
			m.RecordRefreshBatch(ctx, "keys", "failed", -1, -1, -1)
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			registry := prometheus.NewRegistry()
			metrics, err := NewPrometheusMetrics(WithPrometheusRegisterer(registry))
			if err != nil {
				t.Fatal(err)
			}
			test.record(metrics, testContext())
			metrics.RecordCacheHit(testContext(), "正常目标")
			families, err := registry.Gather()
			if err != nil {
				t.Fatal(err)
			}
			assertMetricCounter(t, families, "cache_hit_total", map[string]string{"index": "正常目标"}, 1)
			for _, family := range families {
				for _, metric := range family.GetMetric() {
					for _, label := range metric.GetLabel() {
						if !utf8.ValidString(label.GetValue()) {
							t.Fatalf("invalid sample label: %q", label.GetValue())
						}
					}
					if metric.GetCounter().GetValue() < 0 || metric.GetHistogram().GetSampleSum() < 0 {
						t.Fatalf("negative sample: %v", metric)
					}
				}
			}
		})
	}
}

// TestManagerBinaryIndexMetrics 指标格式限制不能阻止合法二进制 key 读穿或改写业务 key。
func TestManagerBinaryIndexMetrics(t *testing.T) {
	for _, index := range []string{"", "explicit\xff", "readable"} {
		t.Run(index, func(t *testing.T) {
			server := runStandaloneRedis(t)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = client.Close() })
			registry := prometheus.NewRegistry()
			metrics, err := NewPrometheusMetrics(WithPrometheusRegisterer(registry))
			if err != nil {
				t.Fatal(err)
			}
			target := Target{Index: index, Key: "binary\xff", Type: TypeString,
				Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
					return []Entry{{Key: params.Key, Type: TypeString, Value: "fresh", TTL: time.Minute}}, nil
				},
			}
			manager, err := NewManager(NewRedisStore(client), []Target{target}, WithMetrics(metrics))
			if err != nil {
				t.Fatal(err)
			}
			key := defaultPhysicalKey(target.Key)
			result, err := manager.GetState(testContext(), key, nil)
			if err != nil || result.State != LookupStateMiss {
				t.Fatalf("GetState() = %+v, %v", result, err)
			}
			var value string
			result, err = manager.GetOrRefresh(testContext(), key, &value)
			if err != nil || result.State != LookupStateHit || value != "fresh" {
				t.Fatalf("GetOrRefresh() = %+v, %q, %v", result, value, err)
			}
			if stored, err := client.Get(testContext(), key).Result(); err != nil || stored != "fresh" {
				t.Fatalf("business key = %q, %v", stored, err)
			}
			families, err := registry.Gather()
			if err != nil {
				t.Fatal(err)
			}
			if index == "readable" {
				assertMetricCounter(t, families, "refresh_total", map[string]string{"index": index, "result": "success"}, 1)
			} else if len(families) != 0 {
				t.Fatalf("unencodable target created metric series: %v", families)
			}
		})
	}
}
