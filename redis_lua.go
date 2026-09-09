package tablecache

import "strings"

// stripLeadingLuaComments 移除资产 BOM 与头部说明，保留正文注释参与脚本 SHA 计算。
func stripLeadingLuaComments(source string) string {
	source = strings.TrimPrefix(source, "\ufeff")
	// 记录原字节偏移，避免重组正文时改变缩进和换行。
	body := 0
	stripped := false
	for _, line := range strings.SplitAfter(source, "\n") {
		if trimmed := strings.TrimSpace(line); trimmed != "" {
			if !strings.HasPrefix(trimmed, "--") {
				// 首条语句之后的 -- 可能是过程注释或字符串内容，不能继续剥离。
				break
			}
			stripped = true
		}
		body += len(line)
	}
	if !stripped {
		// 没有文件头说明时保留原空行，避免无故改变脚本内容和 SHA。
		return source
	}
	return strings.TrimLeft(source[body:], "\r\n")
}
