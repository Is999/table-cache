package tablecache

import (
	_ "embed"
	"strings"

	"github.com/redis/go-redis/v9"
)

// 逐个嵌入 Lua 文件，缺少任一脚本都会使构建失败。文件头说明不参与脚本 SHA 计算。
// 单次运行由 redis.Script 处理 NOSCRIPT 回退，Pipeline 保留正文供 EVAL 装载或重放。

//go:embed redis_scripts/acquire_refresh_lock.lua
var acquireRefreshLockAsset string // 同一 owner 重入会续期，允许在响应丢失后重试

//go:embed redis_scripts/refresh_lock.lua
var refreshLockLuaAsset string // 仅对仍属于该 owner 的锁执行 PEXPIRE

//go:embed redis_scripts/release_lock.lua
var releaseLockLuaAsset string // 比较 owner 和删除锁在同一脚本内完成

var (
	acquireRefreshLockScript = redis.NewScript(stripLeadingLuaComments(acquireRefreshLockAsset)) // 竞争失败时一并返回当前 owner
	refreshLockScript        = redis.NewScript(stripLeadingLuaComments(refreshLockLuaAsset))     // 续期返回 0 表示已失锁
	releaseLockScript        = redis.NewScript(stripLeadingLuaComments(releaseLockLuaAsset))     // 按实际删除数判断是否释放成功
)

//go:embed redis_scripts/read_collection_limited.lua
var readCollectionLimitedAsset string // 在同一脚本中检查集合规模、读取成员和可选的刷新代际

//go:embed redis_scripts/replace_collection.lua
var replaceCollectionAsset string // 在同槽临时 key 构建新集合，空集合直接删除原值

//go:embed redis_scripts/mutate_collection.lua
var mutateCollectionAsset string // 增量写入 Hash、Set 或 ZSet，空增量也更新 TTL

//go:embed redis_scripts/guarded_mutation.lua
var guardedMutationAsset string // 先校验全部锁，业务写成功后才删除旧 key

//go:embed redis_scripts/replace_with_marker.lua
var replaceWithMarkerAsset string // 写入 marker 失败时保留旧缓存

var (
	readCollectionLimitedLua    = stripLeadingLuaComments(readCollectionLimitedAsset)              // 返回命中、缺失或超限三种状态
	readCollectionLimitedScript = redis.NewScript(readCollectionLimitedLua)                        // 普通全读和刷新快照共用读取上限
	replaceCollectionScript     = stripLeadingLuaComments(replaceCollectionAsset)                  // 覆盖命令传入目标和临时 key
	mutateCollectionScript      = stripLeadingLuaComments(mutateCollectionAsset)                   // 增量命令只传目标 key
	guardedMutationLua          = stripLeadingLuaComments(guardedMutationAsset)                    // 单次写删和前缀批量覆盖共用正文
	replaceWithMarkerScript     = redis.NewScript(stripLeadingLuaComments(replaceWithMarkerAsset)) // 旧 key 列表排在锁和 marker 之后
)

//go:embed redis_scripts/fields_empty_registry.lua
var fieldsEmptyRegistryAsset string // 按 Redis 时间判断字段组合的负缓存是否有效

//go:embed redis_scripts/replace_fields_with_empty.lua
var replaceFieldsWithEmptyAsset string // 在同一脚本内删除业务字段并登记空结果

//go:embed redis_scripts/delete_hash_fields.lua
var deleteHashFieldsAsset string // 任一字段变化都可能使多组负缓存失效

var (
	fieldsEmptyRegistryLua    = stripLeadingLuaComments(fieldsEmptyRegistryAsset)    // 以字段组合签名查询过期时间
	replaceFieldsWithEmptyLua = stripLeadingLuaComments(replaceFieldsWithEmptyAsset) // 登记短 TTL 组合时保留其它组合的有效期
	deleteHashFieldsLua       = stripLeadingLuaComments(deleteHashFieldsAsset)       // 删除指定字段并清空整份登记表
)

//go:embed redis_scripts/prefix_index_prepare.lua
var prefixIndexPrepareAsset string // 为索引重建检查位图，重置位图时撤销旧 manifest

//go:embed redis_scripts/prefix_index_activate.lua
var prefixIndexActivateAsset string // 登记活跃分片并返回旧标记

//go:embed redis_scripts/prefix_index_add.lua
var prefixIndexAddAsset string // 按 Redis 登记时间写入分片成员

//go:embed redis_scripts/prefix_index_commit.lua
var prefixIndexCommitAsset string // 仅在活跃位图有效时续期并写入 manifest

var (
	prefixIndexPrepareLua  = stripLeadingLuaComments(prefixIndexPrepareAsset)  // 返回值区分位图续期和重置
	prefixIndexActivateLua = stripLeadingLuaComments(prefixIndexActivateAsset) // 旧标记决定登记时是否强制检查哨兵
	prefixIndexAddScript   = stripLeadingLuaComments(prefixIndexAddAsset)      // 由 Pipeline 分片执行，成员保留时间独立于分片 TTL
	prefixIndexCommitLua   = stripLeadingLuaComments(prefixIndexCommitAsset)   // 提交成功后仍需由 Go 复核活跃分片的哨兵
)

// stripLeadingLuaComments 移除资产 BOM 与头部说明，保留正文注释参与脚本 SHA 计算。
func stripLeadingLuaComments(source string) string {
	source = strings.TrimPrefix(source, "\ufeff")
	// 记录原字节偏移，避免重组正文时改变缩进和换行。
	body := 0
	stripped := false
	for line := range strings.SplitAfterSeq(source, "\n") {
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
