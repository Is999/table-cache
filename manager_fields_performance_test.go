package tablecache

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/Is999/go-utils/errors"
)

// TestNormalizePartialHashEntryFieldSet 验证越界字段错误先于缺字段错误返回。
func TestNormalizePartialHashEntryFieldSet(t *testing.T) {
	for _, test := range []struct {
		name    string
		value   map[string]string
		wantErr string
	}{
		{name: "complete", value: map[string]string{"name": "Ada", "status": "active"}},
		{name: "missing", value: map[string]string{"name": "Ada"}, wantErr: "未返回全部请求字段"},
		{name: "extra", value: map[string]string{"name": "Ada", "status": "active", "role": "admin"}, wantErr: "返回了未请求字段"},
		{name: "missing and extra", value: map[string]string{"name": "Ada", "role": "admin"}, wantErr: "返回了未请求字段"},
	} {
		t.Run(test.name, func(t *testing.T) {
			fields := []string{"status", "name", "name"}
			originalFields := slices.Clone(fields)
			originalValue := maps.Clone(test.value)
			overwrite := new(false)
			entry := Entry{Key: "tc:user:1", Type: TypeHash, Value: test.value, Overwrite: overwrite}
			result, err := normalizePartialHashEntry(entry.Key, fields, entry)
			if test.wantErr == "" {
				if err != nil || result.Overwrite == nil || *result.Overwrite || !maps.Equal(result.Value.(map[string]string), originalValue) {
					t.Fatalf("normalizePartialHashEntry() = (%+v, %v), want complete incremental Hash", result, err)
				}
			} else if !errors.Is(err, ErrPartialHashUnsupported) || !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("normalizePartialHashEntry() error = %v, want ErrPartialHashUnsupported containing %q", err, test.wantErr)
			}
			// 校验结果不得改变调用方持有的字段、map 和覆盖策略。
			if !slices.Equal(fields, originalFields) || !maps.Equal(test.value, originalValue) || entry.Overwrite != overwrite || *overwrite {
				t.Fatalf("input changed: fields=%v value=%v overwrite=%v", fields, test.value, *overwrite)
			}
		})
	}
}

// TestPartialHashDuplicateCannotHideExtraField 验证字段数相等时重复字段不会掩盖越界写入。
func TestPartialHashDuplicateCannotHideExtraField(t *testing.T) {
	entry := Entry{Key: "tc:user:1", Type: TypeHash, Value: map[string]string{"name": "Ada", "role": "admin"}}
	_, err := normalizePartialHashEntry(entry.Key, []string{"name", "name"}, entry)
	if !errors.Is(err, ErrPartialHashUnsupported) || !strings.Contains(err.Error(), "未请求字段[role]") {
		t.Fatalf("expected unrequested role, got %v", err)
	}
}

// BenchmarkNormalizePartialHashEntry 覆盖单字段和大字段集合，单独量化回源结果校验成本。
func BenchmarkNormalizePartialHashEntry(b *testing.B) {
	for _, count := range []int{1, 32, 1000} {
		fields := make([]string, count)
		value := make(map[string]string, count)
		for index := range count {
			field := fmt.Sprintf("field:%04d", index)
			fields[index] = field
			value[field] = "value"
		}
		entry := Entry{Key: "tc:user:1", Type: TypeHash, Value: value}
		b.Run(fmt.Sprintf("fields=%d", count), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := normalizePartialHashEntry(entry.Key, fields, entry); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
