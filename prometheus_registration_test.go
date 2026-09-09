package tablecache

import (
	"testing"
	"time"

	"github.com/Is999/go-utils/errors"
	"github.com/prometheus/client_golang/prometheus"
)

// TestPrometheusMetricsRejectsIncompatibleDuplicate 拒绝 Registry 视为同一描述符、但按位置写标签会错配或 panic 的向量。
func TestPrometheusMetricsRejectsIncompatibleDuplicate(t *testing.T) {
	for _, kind := range []string{"counter", "histogram"} {
		for _, conflict := range []string{"reversed labels", "partially curried", "fully curried"} {
			t.Run(kind+"/"+conflict, func(t *testing.T) {
				registry := prometheus.NewRegistry()
				labels := []string{"index", "result"}
				if conflict == "reversed labels" {
					labels = []string{"result", "index"}
				}
				var collector prometheus.Collector
				var vec *prometheus.MetricVec
				if kind == "counter" {
					counter := prometheus.NewCounterVec(prometheus.CounterOpts{
						Name: "refresh_total", Help: "tablecache refresh total count",
					}, labels)
					collector, vec = counter, counter.MetricVec
				} else {
					histogram := prometheus.NewHistogramVec(prometheus.HistogramOpts{
						Name: "refresh_duration_seconds", Help: "tablecache refresh duration in seconds",
					}, labels)
					collector, vec = histogram, histogram.MetricVec
				}
				if conflict != "reversed labels" {
					fixed := prometheus.Labels{"index": "fixed-index"}
					if conflict == "fully curried" {
						fixed["result"] = "fixed-result"
					}
					curried, err := vec.CurryWith(fixed)
					if err != nil {
						t.Fatal(err)
					}
					if kind == "counter" {
						collector = &prometheus.CounterVec{MetricVec: curried}
					} else {
						collector = &prometheus.HistogramVec{MetricVec: curried}
					}
				}
				if err := registry.Register(collector); err != nil {
					t.Fatal(err)
				}
				metrics, err := NewPrometheusMetrics(WithPrometheusRegisterer(registry))
				if metrics != nil || !errors.Is(err, ErrInvalidConfig) {
					t.Fatalf("NewPrometheusMetrics() = (%v, %v), want nil metrics and ErrInvalidConfig", metrics, err)
				}
				families, err := registry.Gather()
				if err != nil || len(families) != 0 {
					t.Fatalf("Gather() = (%v, %v), registration validation must not create samples", families, err)
				}
			})
		}
	}
}

// TestPrometheusMetricsDuplicateRegistrationPreservesSamples 重复构造只复用已有序列，兼容外层 Registerer 的前缀与固定标签。
func TestPrometheusMetricsDuplicateRegistrationPreservesSamples(t *testing.T) {
	for _, wrapped := range []bool{false, true} {
		name := "plain"
		if wrapped {
			name = "wrapped"
		}
		t.Run(name, func(t *testing.T) {
			registry := prometheus.NewRegistry()
			var registerer prometheus.Registerer = registry
			prefix := ""
			labels := map[string]string{"index": "user", "result": "success"}
			if wrapped {
				prefix = "wrapped_"
				labels["instance"] = "test"
				registerer = prometheus.WrapRegistererWithPrefix(prefix, prometheus.WrapRegistererWith(prometheus.Labels{"instance": "test"}, registry))
			}
			for range 2 {
				metrics, err := NewPrometheusMetrics(WithPrometheusRegisterer(registerer))
				if err != nil {
					t.Fatal(err)
				}
				metrics.RecordRefresh(testContext(), "user", "success", 150*time.Millisecond)
			}
			families, err := registry.Gather()
			if err != nil {
				t.Fatal(err)
			}
			if len(families) != 2 {
				t.Fatalf("Gather() returned %d metric families, want only the two recorded refresh metrics", len(families))
			}
			for _, family := range families {
				if len(family.GetMetric()) != 1 {
					t.Fatalf("metric %q has %d series, want only the recorded labels", family.GetName(), len(family.GetMetric()))
				}
			}
			assertMetricCounter(t, families, prefix+"refresh_total", labels, 2)
			assertHistogramSampleCount(t, families, prefix+"refresh_duration_seconds", labels, 2)
			histogram := findMetric(t, families, prefix+"refresh_duration_seconds", labels).GetHistogram()
			if histogram.GetSampleSum() != 0.3 {
				t.Fatalf("refresh duration sum = %v, want 0.3 seconds", histogram.GetSampleSum())
			}
		})
	}
}
