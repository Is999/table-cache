package tablecache

import (
	"strings"
	"testing"
)

// TestStripLeadingLuaComments 验证只剥离文件头注释，不修改脚本正文注释。
func TestStripLeadingLuaComments(t *testing.T) {
	// 直接比较完整正文，锁定影响 go-redis 脚本 SHA 的 BOM、空白与换行边界。
	for _, test := range []struct {
		name   string
		source string
		want   string
	}{
		{name: "empty"},
		{name: "whitespace only", source: " \t\n\r\n", want: " \t\n\r\n"},
		{name: "body without header", source: "\n  return '-- keep'\n", want: "\n  return '-- keep'\n"},
		{name: "BOM without header", source: "\ufeff\nreturn 1", want: "\nreturn 1"},
		{name: "header only", source: "-- 资产说明\n \t\n-- 无末尾换行"},
		{name: "CRLF header", source: " \r\n\t-- 资产说明\r\n\r\n  return 1\r\n", want: "  return 1\r\n"},
		{name: "body leading CR", source: "-- 资产说明\n\r  return 1", want: "  return 1"},
		{name: "body comments", source: "\ufeff-- 资产说明\n-- KEYS说明\n\nlocal value = '-- keep'\n-- body\nreturn value\n", want: "local value = '-- keep'\n-- body\nreturn value\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := stripLeadingLuaComments(test.source); got != test.want {
				t.Fatalf("stripLeadingLuaComments() = %q, want %q", got, test.want)
			}
		})
	}
	for name, script := range map[string]string{
		"guarded_mutation":        guardedMutationLua,
		"read_collection_limited": readCollectionLimitedLua,
		"replace_fields_empty":    replaceFieldsWithEmptyLua,
	} {
		if strings.HasPrefix(strings.TrimSpace(script), "--") {
			t.Fatalf("%s executable script still has leading comment", name)
		}
	}
}

// TestCollectionReplacementUnlinksOldValue 验证大集合替换使用异步释放旧值，并在释放后原子改名。
func TestCollectionReplacementUnlinksOldValue(t *testing.T) {
	tests := []struct {
		name   string
		script string
		unlink string
		rename string
	}{
		{
			name:   "replace_collection",
			script: replaceCollectionScript,
			unlink: `redis.call("unlink", target)`,
			rename: `redis.call("rename", temporary, target)`,
		},
		{
			name:   "guarded_mutation",
			script: guardedMutationLua,
			unlink: `redis.call("unlink", target)`,
			rename: `redis.call("rename", destination, target)`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			unlinkAt := strings.LastIndex(test.script, test.unlink)
			renameAt := strings.LastIndex(test.script, test.rename)
			if unlinkAt < 0 || renameAt < 0 || unlinkAt > renameAt {
				t.Fatalf("collection replacement must unlink target before rename")
			}
		})
	}
}
