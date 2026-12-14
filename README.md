# tablecache

`tablecache` 是一个不依赖特定框架的 Go 库，用 Redis 缓存表数据。注册缓存目标和回源函数后，业务请求可以按需加载数据，定时任务可以批量预热，管理后台可以刷新或删除缓存。三种入口共用同一套 key、过期策略和刷新锁。

- **首次接入**　[安装](#安装) · [快速开始](#快速开始) · [核心概念](#核心概念) · [API 选择](#api-选择)
- **生产使用**　[并发与一致性](#并发与一致性) · [Redis 配置建议](#redis-配置建议) · [生产配置](#生产配置) · [上线检查](#上线检查)
- **运维与维护**　[指标](#指标) · [日志](#日志) · [管理后台接入](#管理后台接入) · [源码阅读与维护](#源码阅读与维护) · [测试](#测试) · [性能基准](#性能基准)

## 特性概览

| 能力 | 说明 |
| --- | --- |
| 读穿缓存 | `LoadThrough` / `GetOrRefresh` 先读缓存，miss 后按注册的 `Loader` 回源并写回。 |
| 防击穿 | 同进程使用 `singleflight` 合并同 key 刷新，多实例通过 Lua 原子获取刷新锁并观察当前 owner。 |
| 防穿透 | `AllowEmptyMarker` 对重复访问的不存在 key 写短 TTL 空值占位；随机高基数 miss 由 Loader 全局并发上限继续保护数据源。 |
| 防雪崩 | `TTL + Jitter` 分散过期时间；Loader 默认 30 秒超时、单 Manager 默认最多并发 32 个回源。 |
| 安全提交 | Manager 把当前锁的 `LockGuard` 传到底层提交；RedisStore 在 Lua 实际写删时原子校验 owner，锁已失效则不修改缓存。 |
| 前缀治理 | 单节点/哨兵支持普通前缀；Cluster 仅允许固定 hash tag 同槽前缀。 |
| Redis 部署 | 支持单节点、哨兵主节点和 Cluster master 读取；Ring 因故障重映射可能复活旧值，在构造期整体拒绝。 |
| 集合治理 | 集合分页读取及全量读写默认限制 5000 个成员，避免大 Hash/List/Set/ZSet 一次性拉爆内存。 |
| 管理页响应 | 内置批量刷新、批量读穿响应；JSON 只输出稳定 `code/message`，原始错误仅保留在 Go 字段中。 |
| 可观测性 | 支持 Prometheus 指标、结构化事件日志和 key 脱敏。 |

## 版本要求

- 源码兼容 Go 1.26+；生产构建至少使用 Go 1.26.6，本仓库使用 Go 1.26.8 验证。依赖库的 `toolchain` 不会替调用项目升级编译器，发布应用时仍须核对实际构建版本。
- Redis 6.2+，推荐 Redis 7+
- 依赖 `go-redis`、Prometheus client、`go-utils` 等基础库

## 安装

```bash
go get github.com/Is999/table-cache
```

## 快速开始

### 运行示例

在本仓库根目录运行 [Go 示例](example_test.go)。读穿示例使用进程内的 miniredis，无需另外部署 Redis。

```bash
go test -run '^Example' -count=1 .
```

- `ExampleManager_LoadThrough` 连续读取 `tc:greeting` 两次。第一次从数据源加载并写回，第二次直接命中。两次最终状态都是 `hit`，只有第一次的 `Refreshed` 为 `true`。
- `ExampleBuildLoadThroughBatchAdminResponse` 展示批量读取部分失败时的响应。命中空值占位的项返回 `ok` 和 `empty`，目标未注册的项返回 `target_not_found`。

### 接入用户资料缓存

下面的片段需要调用方提供 Redis 客户端和实现了 `UserModel` 的数据源。注册时用逻辑前缀 `user:`，配置项目前缀 `a:` 后，读穿和刷新传入实际 key `a:user:1`。

```go
package cache

import (
	"context"
	"fmt"
	"reflect"
	"strconv"
	"time"

	tablecache "github.com/Is999/table-cache"
	"github.com/redis/go-redis/v9"
)

type User struct {
	ID   int64  `json:"id"`
	Name string `json:"name"`
}

type UserModel interface {
	FindOne(ctx context.Context, id int64) (*User, error)
}

func NewUserCache(client redis.UniversalClient, model UserModel) (*tablecache.Manager, error) {
	if model == nil {
		return nil, fmt.Errorf("示例用户数据源不能为空")
	}
	// 接口可包装类型化 nil；在构造期拒绝，避免缺失数据源进入 Loader。
	modelValue := reflect.ValueOf(model)
	switch modelValue.Kind() {
	case reflect.Chan, reflect.Func, reflect.Map, reflect.Ptr, reflect.Slice:
		if modelValue.IsNil() {
			return nil, fmt.Errorf("示例用户数据源不能为空")
		}
	}
	store := tablecache.NewRedisStore(client)

	return tablecache.NewManager(store, []tablecache.Target{
		{
			Index:            "user",
			Title:            "用户资料",
			Key:              "user:",
			KeyTitle:         "user:{id}",
			Type:             tablecache.TypeString,
			TTL:              time.Hour,
			Jitter:           10 * time.Minute,
			AllowEmptyMarker: true,
			Loader: func(ctx context.Context, params tablecache.LoadParams) ([]tablecache.Entry, error) {
				if len(params.KeyParts) != 1 {
					return nil, fmt.Errorf("user前缀全量刷新未实现")
				}
				id, err := strconv.ParseInt(params.KeyParts[0], 10, 64)
				if err != nil {
					return nil, err
				}
				// 只缓存规范 ID，避免 01、+1 等别名在失效后留下旧副本。
				if id <= 0 || strconv.FormatInt(id, 10) != params.KeyParts[0] {
					return nil, fmt.Errorf("用户ID必须是规范的正整数")
				}
				user, err := model.FindOne(ctx, id)
				if err != nil {
					return nil, err
				}
				if user == nil {
					return nil, tablecache.ErrNotFound
				}
				return []tablecache.Entry{{
					Key:   params.Key,
					Type:  tablecache.TypeString,
					Value: user,
				}}, nil
			},
		},
	}, tablecache.WithKeyPrefix("a:"))
}
```

启动时调用 `NewUserCache` 并检查返回的错误。业务请求复用创建好的 `manager`，传入自己的 `ctx`。最后一个参数传 `nil` 沿用注册的 Loader，只有命中时才读取 `user` 的内容。

```go
var user User
result, err := manager.LoadThrough(ctx, "a:user:1", &user, nil)
if err != nil {
	return err
}
if result.State == tablecache.LookupStateHit {
	// user 来自缓存命中或 miss 后回源写回。
}
```

管理页刷新：

```go
if err := manager.RefreshByKey(ctx, "a:user:1"); err != nil {
	return err
}
```

批量预热：

```go
results, summary, err := manager.RefreshByKeysWithSummary(ctx, []string{
	"a:user:1",
	"a:user:2",
})
response := tablecache.BuildRefreshBatchAdminResponseWithSummary(results, summary, err)
_ = response
```

完整可运行示例见 [example/admin_integration](./example/admin_integration)。

## 核心概念

### Target

`Target` 描述一个缓存目标。`Key` / `KeyTitle` 必须是不含 `WithKeyPrefix` 的逻辑值，注册时始终拼接项目命名空间；预拼物理前缀会在构造期返回 `ErrInvalidConfig`。固定 key 用完整逻辑 key，前缀型 key 以冒号结尾。

| 字段 | 说明 |
| --- | --- |
| `Index` | 稳定索引名，用于管理页、指标和日志。 |
| `Title` | 展示名称。 |
| `Key` | 逻辑 key 或逻辑前缀，例如 `user:`。 |
| `KeyTitle` | 展示模板，例如 `user:{id}`。 |
| `Type` | Redis 类型：String、Hash、List、Set、ZSet。 |
| `TTL` / `Jitter` | 基础过期时间和最大抖动；`Jitter=0` 时 RedisStore 默认按 TTL 的 10% 抖动，只有 `WithDefaultJitterRatio(0)` 才会关闭。 |
| `EmptyTTL` | 空值占位过期时间。 |
| `LoaderTimeout` | 当前目标回源超时时间。 |
| `RefreshAll` | 是否允许被 `RefreshAll` 批量刷新。 |
| `AllowEmptyMarker` | 查无数据时是否写空值占位。 |
| `Loader` | 回源函数，返回要写入 Redis 的 `Entry` 列表。 |

`Manager.Items()` 返回管理列表展示契约，其中 `key` 是注册后真正用于操作的固定 key 或前缀，`keyTitle` 是展示模板；二者不会互相覆盖。结果还包含 `index`、`title`、`type` 和 `remark`。

### Key 前缀

默认业务 key 前缀是 `tc:`。生产项目建议显式传入以冒号结尾的短项目前缀，例如 `WithKeyPrefix("a:")`。

内部锁、空值占位、前缀索引等元信息 key 使用短根前缀 `tcm:`，与业务 key 前缀分开管理。

- `Get` / `GetState` 支持传逻辑 key，会自动补前缀后只读查询。
- `RefreshByKey`、`RefreshByKeys`、`DeleteByKey`、`DeleteByPrefix`、`LoadThrough` 和 `GetOrRefresh` 的写回路径必须传实际 key。
- 未带前缀的 miss 请求只做只读查询，不会触发回源写入，避免误写非托管 key。
- 构造期始终拒绝空前缀、未以冒号结尾的前缀、通配符、空白字符和内部保留根 `tcm:`；目标 key 会独立校验 Redis Cluster hash tag。
- 内部前缀删除通过 `RedisPrefixPattern` 转义 Redis glob 字符；自定义 `PrefixReplaceStore` 也必须使用已经转义的 `DeletePatterns`。

### Entry

`Entry` 是 Loader 返回的写入单元。Loader 的写入范围按本次请求收紧：

- 固定目标只能写固定 key。
- 前缀目标的非全量请求只能返回 `Entry.Key == params.Key`；不能借一次单 key 回源顺带写入同前缀其它 key。
- 只有 `params.Key == params.Target.Key` 的前缀全量请求可以返回该 Target 前缀内的多个 key，并且必须给出完整、权威快照。
- Hash/List/Set/ZSet 的空集合会写内部元信息，使后续读取明确返回 hit，而不是反复 miss。
- `Overwrite=nil/true` 使用可重试的覆盖写；`Overwrite=false` 只允许 Hash、Set、ZSet 的幂等增量写。String 没有独立增量语义，List 增量 `RPUSH` 在网络响应丢失重放时会重复成员，二者都会在构造写计划时返回 `ErrInvalidConfig`。

## 并发与一致性

当多个请求同时读取一个不存在的缓存：

1. 所有请求先查缓存。原生 RedisStore 读取整个集合未命中且允许负缓存时，在一次管道中查询负缓存和真实空集合标记。负缓存优先。字段读取仍需检查对应的字段占位。
2. 同一进程内按物理 key、刷新来源和字段范围合并可共享的请求。采样完成代际的整键和字段请求还须在初读时看到同一个 owner，或都未看到标记。单次覆盖 Loader、超时、占位策略或取消策略的调用独立执行。
3. 多实例通过 Lua 原子竞争重建锁并观察 owner。原生 RedisStore 在显式刷新和预热拿锁时一并清理同一范围的旧完成标记。竞争失败时只有同一范围的完成标记与当前非空 owner 匹配才直接复用，否则仍按原等待策略轮询。若抢锁往返耗时距实际租约到期不足或等于 1 毫秒，回源前仍需通过带锁清理复核 owner。读穿先在锁内核对初读代际，装饰器和自定义 Store 沿用公开提交入口。
4. 未抢到锁的请求只接受同一语义、同一 owner 的完成标记。已采样的请求还会排除初读时就存在的代际，即使原 owner 尚未放锁。业务值或占位到期后，旧完成标记不能阻止下一次回源。关闭空值占位的共享读穿和前缀根的共享读穿会在拿锁后比较初读时采样的 generation，以复用两次检查之间完成的空结果。未复用时在锁内复查缓存。
5. Loader 返回空切片且无错误，或所有错误分支都匹配 `ErrNotFound` 时，可写空值占位。若同时返回独立错误，例如 `errors.Join(ErrNotFound, context.DeadlineExceeded)`，刷新失败，保留原快照。
6. 长 Loader 会自动续期锁；锁续期和 Go 侧预检只用于尽早发现失锁，不是最终正确性边界。

请求型读穿、显式刷新和 `RefreshAll` 的本地 flight 与分布式结果 marker 相互隔离，不能用 scheduled 空结果替代请求型空值语义。未使用单次 Loader、超时、marker 或 context policy 覆盖时，即使 `AllowEmptyMarker=false`，一次成功但为空的默认读穿也会发布短完成 generation，只合并已经进入同一轮的 waiter，不会把后续新请求变成持久负缓存。带单次覆盖的调用无法证明跨实例语义相同，不共享 generation；热点空值仍应开启 `AllowEmptyMarker`。`LookupResult.Refreshed` 表示本次 miss 参与了执行、等待或复用刷新结果，不等同于“当前 goroutine 一定执行了 Loader”。

**本地合并的结束时点**。读穿在写入请求键的业务值、真实空集合或空值占位前停止接收新等待者，防止后到者复用已经过期的数据。关闭空值占位或读取前缀根时，RedisStore 在发布正向完成标记的脚本中还会检查值或空集合标记是否仍存在。仅实现公开 Store 契约的后端会省略这类正向完成标记，等待者取得锁后复查缓存。没有写入请求键的空回源、不含根值的快照及主动刷新最迟在放锁前停止合并。已加入的调用仍可收到结果。

等待其它实例刷新时，本地请求没有持锁。已采样的读穿发起者看到匹配的新代际后直接回读。未采样的读穿还须确认业务值或占位仍可读；若已经过期，则等待放锁后重新竞争，避免旧完成标记延长负缓存的有效期。本地读穿等待者先按各自的初读记录复查。如果完成代际已更新，或当前能读到业务值、空值占位或空集合，等待者直接回读，不为这次复查抢锁或发布新标记。若删除使复用依据失效，等待者最多再合并一轮。内部复查不计入命中和未命中指标。

显式刷新和 `RefreshAll` 没有初读记录。等待其它实例时，以本进程最后一次确认该 owner 持锁的查询开始时间为界。更晚加入的请求会重新参与竞争，避免删除后仍接受旧的完成标记。这个判断只比较本进程的单调时钟，即使期间没有删除，也可能多执行一次回源。

默认显式刷新和预热在首次轮询后，以及后续常规轮询发现换锁时，增加两次定时复查。第一次在 5 毫秒后，第二次在原退避间隔的三分之一处，最早为 20 毫秒。首次退避中若有新的本地同组请求加入，最多额外读取一次锁，用于确认加入时远端仍持锁。该读取不消费完成标记，不重置定时器。拿不到证据的请求仍按原时点判断是否重新竞争。网络和调度时间计入实际耗时。原生 RedisStore 在一次管道往返中依次读取锁与完成标记，分别检查两条命令的结果。管道不提供事务隔离。显式 `WithWait` 仍按指定的固定间隔和次数检查，不触发加入补查。

默认显式刷新和预热确认锁已释放、又没有匹配的完成标记时，每轮刷新最多立即重试一次抢锁。后续竞争继续退避。读穿和显式 `WithWait` 保持原等待间隔。持续换锁时若指定次数内始终未观察到可复用的完成结果且锁仍被占用，调用会返回 `ErrWaitRebuildTimeout`。

**取消与重试**。等待者取消只结束自己的等待。如果发起方的取消中止了共享刷新，包括中断提交前的锁归属检查，仍在等待的请求可以重新竞争。上游取消即使携带 `ErrRefreshLockLost` 也不代表本轮续期失败。实际失锁仍会阻止提交。Loader 自身超时、数据源取消或存储出错会返回给等待者。随后发生的请求取消不会把已经确定的数据源失败变为重试。

**复用已有结果**。拿锁后发现初读以来已有新代际时，保留原 owner 和剩余 TTL，避免后到的请求把复用误认为新一轮空回源。整键标记需要补登前缀索引时，在前缀提交锁内核实原 owner，确认后只写索引。复用业务值时仍可发布完成标记，前缀成员须先在提交锁内复查缓存，固定 key 的刷新锁已排除同 key 删除。

复用依据已被删除时不发布标记，原请求继续最终回读。本地等待者按自己的初读记录复核，必要时再合并一轮。补登索引或发布标记的抢锁、复核与写入共用独立的 500ms 预算，失败只记录 `rebuild_result_write_failed`。Loader 仍在提交锁外执行。

Hash 局部读穿按字段组合记录完成标记。`DeleteByKey` 不扫描全部字段组合，旧标记按 TTL 过期。删除后到达的请求即使读到这个标记，也不能把它当作新的空结果。 在支持前缀变更的目标下，删除成员时会一并撤销前缀根的三种整键完成标记，避免后到的全量刷新接受删除前的快照。

`DeleteByKey` 与同 key 刷新共用刷新锁，失锁后的旧请求再由 Lua fencing 阻断写回，不额外维护重复的 key epoch。跨 key 的前缀全量刷新和前缀删除仍使用前缀提交锁及必要的 prefix/member epoch，避免旧单 key 刷新覆盖新全量结果，或旧全量快照复活已删除成员。刷新起始会在短提交锁内确保代际非空；提交时代际缺失、被淘汰或变化都按失效处理，不能把“首次为空”和“删除后被淘汰为空”误判成相等。

原生 RedisStore 删除固定目标时，在一个 Lua 脚本内核对 owner，再用一条 `UNLINK` 同时移除业务键、占位、三种整键完成标记和锁。删除成功后，下一次读穿可以立即竞争。若提交响应丢失，调用可能报错，即使删除已生效。旧 owner 重放无法删除新持有者的值或锁。前缀目标和自定义 Store 仍在提交后单独放锁。

所有 Manager 可见的业务写入、删除、marker 切换和 ready 状态提交都会携带当前刷新锁或前缀锁的 `LockGuard`。RedisStore 在每批真实 Redis 写删所用的 Lua 内先校验 `LockGuard.Key` 对应的值仍等于 `LockGuard.Owner`，并在同一个原子执行边界内完成该批变更；任一 guard 不匹配时整批不落数据。索引新成员可以在业务写入前先登记，因为它只会把索引扩大为安全超集，不会让删除漏掉已可见数据。前缀全量操作可能分成多批，它保证的是“每一批都在仍持锁时提交”，不是把整个快照伪装成单个超大事务。自定义 Store 也必须提供等价的原子 guard 语义，不能只在 Go 中先 `GET` 再写删。

### 回源并发边界

- Loader 默认超时为 30 秒，可用 `WithLoaderTimeout` 或 `Target.LoaderTimeout` 调整；`0` 表示沿用上级默认值，负数或超过 24 小时会在启动期返回 `ErrInvalidConfig`。
- Loader 超时包围槽位等待和 Loader 本身。主刷新路径的锁等待、代际采样和业务提交受单轮预算约束。完成标记发布与独立放锁各有 500ms 预算。原生 RedisStore 在单次放锁返回 `context.DeadlineExceeded` 且独立预算仍有剩余时，使用同一截止时间和 owner 再试一次。释放失败时保留已提交结果，等待原租约到期或新持有者释放锁。配置日志后，`lock_release_failed` 事件的 `reason` 可区分 `timeout`、`store_error` 和 `owner_mismatch`。
- 原生 RedisStore 整键读穿固定键时，若已写入条目并结束本地合并，则在发布完成标记的脚本内放锁。未确认脚本成功时仍按 owner 独立放锁。主动刷新和预热在发布期间继续接收本地等待者，结束合并后再放锁。
- 存活 waiter 因其它调用方取消而重新加入 flight 时会开始新一轮预算；遵从调用方取消时，整个调用的等待上限仍应由调用方 deadline 约束。`RebuildContextIgnoreCancel` 会移除调用方取消与期限，但每轮刷新和最终回读仍保留内部期限。
- Loader 返回时再次检查其上下文：已超时或取消的成功结果、`ErrNotFound` 均不得写回或清除旧缓存；处理回源结果时，刷新上下文已失效则优先取消或失锁原因，否则保留其它回源错误。
- Loader 及其 DB/RPC 调用必须透传并响应 `ctx`；Go context 不能强制终止忽略取消信号的业务函数，违反该约定仍会长期占用 goroutine 和刷新锁。
- 刷新锁 TTL 至少 30ms，显式续期间隔至少 10ms；显式等待步长至少 1ms、最多 100000 次且总窗口不超过 24 小时。
- 单个 Manager 默认最多同时执行 32 个 Loader，可用 `WithLoaderConcurrency` 调整；Loader、批量刷新和批量读穿并发硬上限均为 256，并按实际任务数分配并发槽。
- 批量 API 复用至多配置并发数的 worker，结果按输入顺序返回。应用每项取消策略后，已取消的刷新直接返回该项错误，不再启动后台刷新。选择 `RebuildContextIgnoreCancel` 的条目仍继续处理。Loader 取得并发槽后会再次检查上下文。
- 该上限是单进程、单 Manager 的数据源保护边界；多实例部署仍应结合数据库/RPC 容量设置每实例值。
- 只有真实允许跨 key 前缀操作的目标，Loader 有效超时才必须不超过前缀代际 TTL 的一半；固定 key 和 Cluster 无 tag 的逐 key 路径不使用 prefix epoch，不受这项无关限制。

### Hash fields 局部刷新

`LoadThroughOptions.Fields` 只允许用于 `TypeHash`，并要求 Store 同时实现 `CollectionPageStore` 和 `HashFieldsStore`；开启字段级空值占位时还要实现 `FieldsEmptyStore`：

- 字段名会去除首尾空白、排序并去重，没有有效字段时按整键处理。HMGET 的返回字段必须与请求集合相同。自定义 Store 即使返回相同数量的其它字段，也按 miss 处理。
- Loader 必须返回同一个 Hash key、恰好一条 Entry，并完整覆盖请求字段；返回额外字段或缺字段都会失败。
- 局部刷新强制增量写入，显式 `Overwrite=true` 会返回 `ErrPartialHashUnsupported`，避免误删未请求字段。
- Loader 返回不存在时始终通过同槽 Lua 原子删除本次请求字段；开启空值占位时再登记字段组合空值，关闭时同时清除该 Hash 的全部历史 fields registry。整 key 空刷新也会清除全部历史 registry。
- 字段删除在同一 Lua 内每批向 `HDEL` 展开至多 256 个字段；调大读取上限不会触发一次展开超出 Lua 栈容量，删除与负缓存切换仍是同一个原子操作。
- 字段组合使用同槽 ZSET registry 保存独立到期时间，并按 Redis 服务器时间清理；单次最多渐进移除 256 个过期成员，全部过期时使用 `UNLINK` 异步释放。任一字段正向写回会在同一原子提交中清除该 Hash 的整个 registry，避免重叠组合保留错误负缓存；代价只是其它组合下次可能多回源一次。

直接调用 `RedisStore.DeleteHashFields` 或 `ReplaceFieldsWithEmpty` 时，registry 必须使用独立于业务 Hash 的 key；去除首尾空白后重名会在执行 Redis 命令前返回错误，避免误删整份 Hash 或误建业务 key。Manager 自动生成独立 registry，不需要调用方指定。

单 key 刷新中的隐藏空值和真实空集合通过 `MarkerReplaceStore.ReplaceWithMarker` 在同一个 Redis hash slot 内先写 marker、再删除旧状态。前缀全量快照的 marker 与旧数据切换由 `PrefixReplaceStore.ReplacePrefix` 统一提交。自定义 Store 不支持对应能力时直接返回错误，不会退回可能暴露中间空窗的多次命令。

### 前缀全量替换

前缀目标执行全量刷新时，Manager 要求 Store 实现 `PrefixReplaceStore`。实现必须先校验并写入新快照，再删除不在 `KeepKeys` 中的旧 key；失败时可以暂时保留冗余旧数据，但不能先清空旧前缀。自定义 Store 未实现该接口时会返回 `ErrPrefixReplaceUnsupported`，不会破坏性降级。

`DeleteByPrefix` 只有在可信索引可用，或 Store 实现 `GuardedPatternStore` 时才能执行；缺少带锁 SCAN 能力会返回专用的 `ErrPrefixDeleteUnsupported`，不会复用全量替换错误或执行无 guard 删除。

可信索引失去分片时，先检查同批其它 Redis 命令。若同时出现 `WRONGTYPE` 等执行错误，调用方会收到该错误，系统不会据此改走 SCAN。索引删除最多并行处理 8 个分片，遇错取消后续调度，已发出的写删仍可能生效。

需要 SCAN 时，固定 hash tag 前缀使用 6 个匹配模式，覆盖业务 key 和五类元信息。单节点普通前缀使用 11 个模式，同时清理 `tc:items:42` 和 `tc:items:{42}` 对应的两种元信息布局。每个模式可能多轮遍历，直到整轮没有待删项。可信索引正常工作时不增加 SCAN。若旧版普通前缀曾混用这两种布局，并且已有未登记的历史占位，可在维护窗口按[前缀索引维护](#前缀索引维护)对该目标重新对账。

普通前缀的扫描还要区分两种外观相似的 key。例如 `tcm:empty:{tc:items:42}` 属于 `tc:items:`，而 `tcm:empty:{tc:items:42}:value` 可能来自另一个使用 `{tc:items:42}:` 的 Manager。内置 RedisStore 只对本次 Manager 生成的歧义模式核对命名空间。包装 Store 时，请将原请求的 context 传给 `DeletePatternGuarded` 和 `ReplacePrefix`。自行实现扫描的 Store 需自行保证命名空间隔离。

直接调用 RedisStore 的通用模式删除时，模式首尾空白会被去除。要匹配以空格结尾的 key，可以使用 `user:*[ ]`。SCAN 返回的实际 key 会保留原始字节。

SCAN 返回的是 Redis 中实际存在的 key，删除、保留集合比较和同槽校验都按原始字节处理。例如扫描到 `user:1 ` 时只能删除这一项，不能去掉末尾空格后删除 `user:1`。公开 `ApplyMutation.DeleteKeys` 等入参仍按各自入口规则清理空白；这些输入规则不适用于 Redis 返回的物理 key。

`WithScanFallback(false)` 只控制 `Manager.DeleteByPrefix` 的在线降级。首次前缀 full refresh、索引证据丢失后的 full refresh，仍必须通过 `ReplacePrefix` 执行带 guard 的 SCAN 对账，才能建立权威快照和可信 ready；这类操作应放在维护窗口，并按整个 Redis keyspace、Cluster master 数量和连接池容量评估压力。

前缀 Loader 收到 `params.Key == params.Target.Key` 时表示全量刷新，此时 `KeyParts` 为空且不能携带 `Fields`。Loader 必须返回该前缀当前完整、权威的 Entry 快照；返回空切片会被解释为“当前快照为空”并安全删除旧成员，不会为前缀根生成空值 marker。全量 Entry 必须使用默认覆盖语义或显式 `Overwrite=true`，`Overwrite=false` 会被拒绝，避免旧 Hash 字段或集合成员混入新快照。若业务不支持全量刷新，必须返回普通错误明确拒绝，不能访问 `KeyParts[0]`，也不能用 `ErrNotFound` 代替“不支持”。

前缀全量刷新和 `DeleteByPrefix` 还受 Redis 拓扑约束：

- 单节点或哨兵当前主节点没有跨 slot 问题，普通前缀可以执行全量刷新和前缀删除。
- Cluster 上不带固定 hash tag 的普通前缀会分散到多个 slot，无法让一个前缀锁与所有真实写删处于同一 Lua 原子边界，因此前缀全量刷新和 `DeleteByPrefix` 会快速失败（fail-fast），不执行 Loader、SCAN 或部分写删。
- Cluster 上只有包含固定非空 hash tag 的前缀才允许这两个操作，例如 `a:user:{all}:`。该前缀下的业务 key、锁、marker 和在线索引都会集中到同一个 slot；这换取了原子 guard 能力，也会集中容量与热点，必须按单 slot 预算评估。
- Ring 的故障摘除会重映射单 key，节点恢复后可能重新暴露刷新或删除前的旧值；该风险无法由逐 key 锁修复，因此 `RedisStore` 在构造校验期整体拒绝 Ring，而不只拒绝前缀操作。
- 普通无固定 hash tag 的分布式前缀应使用 `RefreshByKeys` 和 `DeleteByKey` 按实际 key 操作；每个 key 的业务值、锁和元信息会在自己的 slot 内安全提交。

## Redis 配置建议

### 单节点

```go
client := redis.NewClient(&redis.Options{
	Addr:     "127.0.0.1:6379",
	Password: "",
	DB:       0,
	PoolSize: 20,
	// 让请求和 Manager 的期限参与连接读写超时。
	ContextTimeoutEnabled: true,
})
store := tablecache.NewRedisStore(client)
```

### Cluster

```go
client := redis.NewClusterClient(&redis.ClusterOptions{
	Addrs: []string{
		"127.0.0.1:7001",
		"127.0.0.1:7002",
		"127.0.0.1:7003",
	},
	Password: "",
	PoolSize: 20,
	ReadOnly: false,
	RouteByLatency: false,
	RouteRandomly: false,
	ContextTimeoutEnabled: true,
})
store := tablecache.NewRedisStore(client)
```

`RedisStore` 使用调用方提供的客户端，不改写其连接选项。应启用 `ContextTimeoutEnabled`，并保留有界的 `DialTimeout`、`ReadTimeout`、`WriteTimeout` 和重试次数；这些选项与 ctx 期限共同约束 Redis I/O。仅设置 Manager 的 Loader 超时，不能强制中断忽略期限的客户端或自定义 Store；`ContextTimeoutEnabled` 也不等于任意无期限 ctx 的取消信号都能立即中断正在进行的 socket 读取。示例的单节点、Cluster 节点及种子探测均启用此选项，默认连接超时和重试值仍由 go-redis 提供。

go-redis v9.24.1 默认使用独立的 Pipeline 连接池，按需建连，池满时回退到普通池。`PipelinePoolSize` 默认为 10。设置 `MaxActiveConns` 后，应按每个客户端的 `MaxActiveConns + PipelinePoolSize` 估算这两个池的连接上限；Cluster 需按各节点客户端分别计算。

如果 Redis Cluster 返回的是容器 hostname，需要在业务 Redis 客户端层处理地址改写；真实集成测试可参考 `redis_cluster_integration_test.go` 的 `TABLECACHE_REDIS_ADDR_MAP`。Redis 6.2 不支持 `CLUSTER SHARDS` 时，示例会回退到 `CLUSTER SLOTS`。

`RedisStore` 接受 `redis.UniversalClient`，但生产支持范围只包括可审计配置的单节点、哨兵当前主节点和 Cluster master 路由：

- 单节点和哨兵客户端及装饰器须真实透出 `Options() *redis.Options`，Cluster 客户端及装饰器须真实透出 `Options() *redis.ClusterOptions`；完全隐藏底层配置或返回 nil 会被 `ValidateTablecacheStore` 拒绝，并使 `NewManager` 构造失败。
- 这是客户端装饰器的输入约束收紧；已有仅嵌入 `redis.UniversalClient` 的装饰器须在升级前透出底层 `Options`，或直接传入具体客户端。
- 哨兵须使用 `redis.NewFailoverClient` 并保持 `ReplicaOnly=false`；返回的 `*redis.Client` 无法回溯该选项，调用方须在创建客户端时保证主节点路由。
- Cluster 普通无固定 hash tag 的前缀全量刷新和 `DeleteByPrefix` 始终 fail-fast；即使客户端能遍历全部节点，也不会放宽原子提交边界。
- Cluster 固定 hash tag 的成员刷新只需安全的 `Options`，并继续参与前缀锁、代际和索引；全量刷新、`DeleteByPrefix` 和 SCAN 对账还须暴露可靠的 `ForEachMaster`，缺失时在副作用前拒绝。
- Cluster 的 `ReadOnly`、`RouteByLatency`、`RouteRandomly` 必须全部为 `false`。锁、marker、代际和业务值必须从 master 读取；副本延迟会破坏写后读与击穿判断，构造校验会直接拒绝这三种配置。
- `redis.NewClient` 若实际连接到 Cluster seed，会在任何前缀 Loader、SCAN 或写入前拒绝，必须改用 `redis.NewClusterClient`，避免只处理一个 master。
- 单节点/哨兵客户端首次执行前缀操作会通过 `CLUSTER INFO` 确认拓扑并缓存结果；ACL、网络错误或无法识别的响应都会 fail-close，生产账号需允许该探测命令。
- Ring 当前版本完全不支持；请改用单节点、哨兵或 Cluster master 路由。
- 无法确认拓扑或无法保证同槽时返回错误，不会扫描部分节点或提交部分结果后伪装成功。

## 生产配置

推荐起步配置：

```go
store := tablecache.NewRedisStore(
	client,
	tablecache.WithUnlinkChunkSize(512),
	tablecache.WithMaxCollectionReadCount(5000),
	tablecache.WithMaxCollectionWriteCount(5000),
)

manager, err := tablecache.NewManager(
	store,
	targets,
	tablecache.WithKeyPrefix("a:"),
	tablecache.WithPrefixKeyIndex(true),
	tablecache.WithPrefixKeyIndexTTL(30*24*time.Hour),
	tablecache.WithScanFallback(false),
	tablecache.WithScanCount(2000),
	tablecache.WithPrefixDeleteConcurrency(1),
	tablecache.WithRefreshConcurrency(4),
	tablecache.WithLoaderTimeout(30*time.Second),
	tablecache.WithLoaderConcurrency(32),
	tablecache.WithLogKeyRedaction(true),
)
```

| 配置 | 建议 |
| --- | --- |
| `WithKeyPrefix` | 使用以冒号结尾的短项目前缀，例如 `a:`、`crm:`，避免 Redis key 过长。 |
| `WithPrefixKeyIndex` | 默认开启，为允许执行前缀操作的 Target 维护安全 superset 索引，减少 SCAN。 |
| `WithScanFallback(false)` | 默认值；索引不可信时显式失败。仅维护窗口在容量评审后传 `true`，且不能绕过 Cluster 同槽要求。 |
| `WithScanCount` | 常见取值 1000 到 5000，硬上限 100000；越大单轮 Redis 压力越高。 |
| `WithUnlinkChunkSize` | 常见取值 500 到 1000，硬上限 10000，控制 Pipeline 大小。 |
| `WithPipelineRetries` | 默认 1、硬上限 10；只重试可证明幂等的 Pipeline。 |
| `WithPrefixDeleteConcurrency` | 高峰期保持 1 或 2；后台维护窗口可适当提高。 |
| `WithMaxCollectionReadCount` | 默认 5000 个成员；超限返回 `ErrCollectionTooLarge`，显式 `0` 才关闭。 |
| `WithMaxCollectionWriteCount` | 默认 5000 个成员；限制单 Entry 集合成员数，显式 `0` 才关闭。 |
| `WithLoaderTimeout` | 默认 30 秒；按数据源超时预算调小，`0` 保持默认，负数非法。 |
| `WithLoaderConcurrency` | 默认 32、硬上限 256；按单实例可分配的数据源并发预算设置。 |
| `WithDefaultJitterRatio` | 默认 0.1，只接受 0 到 1；`0` 关闭默认抖动。 |
| `WithLogKeyRedaction` | 默认开启；只有受控本地诊断才显式关闭。 |

集合上限只按成员数计算，不是序列化字节上限。不要把超大 blob 当表缓存；业务必须按 Redis `proto-max-bulk-len`、`maxmemory`、网络和 Loader 超时控制单 Entry 字节数，以及一次 full Loader 的总条目和总字节。大对象应拆分、分页或放到对象存储；只有完成容量评审后才能显式传 `0` 关闭成员上限。

### 前缀索引

在线前缀索引是安全 superset，不承诺与当前业务 key 集合时刻完全相等。写入新业务 key 时先登记索引、再写业务值；在线删除不破坏性移除成员，陈旧成员由成员时间和 TTL 自然收敛。因此超时、进程退出或 Redis 部分失败最多留下可清理的陈旧成员，不会让一次成功可见的 Manager 提交产生“业务 key 已存在但索引漏记”的结果。按可信索引删除时遇到陈旧成员是安全的，因为删除不存在的 key 不会扩大操作范围。索引成员每 256 个组成一条 Lua 命令，每个 Pipeline 最多 64 条命令；过期成员每次最多渐进清理 256 个，避免大快照或过期积压制造客户端和 Redis 主线程尖峰。

`DeleteByKey` 和 `DeleteByPrefix` 成功后会删除真实业务状态，但保留索引成员、manifest 与 ready 证据；后续删除仍可继续走索引快路径，不会因为一次在线清理强制退化为全节点 SCAN。

索引的 manifest、ready 和完整性证据只用于证明这个 superset 可以安全作为删除候选集。重建时，位图初始化、历史哨兵恢复、权威成员写入和 manifest 提交都要校验当前锁 owner。首次成功且拓扑允许的前缀全量刷新会完成旧数据对账后建立 ready。

`DeleteByPrefix` 发现 manifest 缺失或收到 `ErrPrefixIndexUntrusted` 时会撤销 ready，并按 `WithScanFallback` 选择 SCAN 或显式报错。批量检查哨兵时若同时出现分片缺失与 Redis 命令错误，则返回命令错误，保留 ready，下一次仍需重新验证。Cluster 普通无固定 hash tag 仍直接 fail-fast，不能借索引或 SCAN 绕过拓扑边界。Ring 在 Store 校验期已整体拒绝。

Manager 的 ready 使用独立角色前缀 `tcm:pidx_ready:`，后接完整业务前缀并保留 hash tag；manifest 仍使用 `tcm:pidx:`。旧 `tcm:pidx:ready:` 可能与另一个合法 `ready:` 命名空间的 manifest 相撞，导致跨目标恢复已撤销的 ready，并在删除返回成功后遗留数据。

如果当前已使用 v2 分片布局，仅升级 ready 角色时可保留业务 key、manifest、位图和分片。先停止共用 Redis 的旧版本 table-cache 写入者，再启动新版，并对每个允许前缀全量操作的目标调用 `RefreshByKey(完整物理前缀)`；权威 Loader 返回完整快照，SCAN 对账成功后才建立新 ready、恢复前缀删除任务。每次预热须设置总超时并检查错误，超过维护预算即停止，不能把部分成功视为预热完成。缺少新 ready 时，默认 `DeleteByPrefix` 返回 `ErrScanFallbackDisabled`；新版不读取旧 ready，也不支持新旧写入者混跑。

禁止按 `tcm:pidx:ready:*` 批量清理旧 key，其中可能包含另一目标的现行 manifest。遗留记录按其所有者的 TTL 到期，或在核对所有目标归属后于维护窗口精确处理。回滚也须停写；存在上述冲突命名空间时，不能直接恢复旧 ready 协议，须先隔离命名空间并从权威数据重建，或继续使用修复版本。

带 hash tag 的子 key 以完整 `IndexKey` 追加 `:pidx:v2:active` 或 `:pidx:v2:s:xx`，不合并末尾冒号；普通无 tag 索引的子 key 布局保留。manifest 仍写入指定的 `IndexKey`，严格值为 `tcm:pidx:v2`；它长于八字节，覆盖另一索引位图时只能失信，不能被当成有效位图后静默漏删。直接调用方仍应分配互不重叠的元信息 key；manifest 与另一分片重名时，覆盖写可能成功，受影响索引的后续操作才因类型冲突受控失败，不承诺恢复被覆盖的元信息。

成员 score 是最近登记时间，不是业务值的到期时间。在线清理超龄成员时，Lua 会同步撤销分片哨兵；调用方撤销 manifest 后最多重放一次，不能把补回哨兵当作完整性证明。索引删除在遍历结束后还会复核 manifest，防止并发追加已补回哨兵，却掩盖扫描期间的剪枝；每次完整遍历增加一次 GET，不按分片或分页重复检查。若积压仍未清完，本次刷新返回错误，索引保持不可信；后续 `DeleteByPrefix` 按 SCAN 开关处理。全量刷新在旧数据对账后先清理历史分片，再重新登记全部权威成员，最后提交 manifest 和 ready。

直接调用 `RedisStore.ApplyMutation` 时，有效 `AddIndex` 必须携带与同索引 `ReplacePrefix`、`DeletePrefixIndexKeys` 共用的提交锁 guard。锁须覆盖整个调用，每次临界区独占 owner，不得让并发请求复用 owner；RedisStore 校验锁值，调用方负责选择一致的锁域，Manager 已统一处理。该约束防止登记中途位图过期且被全量重建后，迟到业务写入未进入新位图。

这是底层输入契约收紧：有效索引登记缺少 guard 时，在 Redis I/O 前返回 `ErrInvalidConfig`。空 `IndexKey` 或清理后无成员仍忽略本项；索引 TTL 小于 1ms 仍优先返回原 TTL 错误。不带 `AddIndex` 的无锁批量写保持原样；原先无锁多 Entry 且带索引的调用，须改为持共同锁逐条提交或使用 Manager。带 guard 的多项登记中，后续失败仍可能保留前项的冗余索引，不承诺整批事务回滚。

启用索引后，`ReplacePrefix.KeepKeys` 和 `AddIndex.Keys` 中的成员后续也会作为带锁删除的目标。成员不得与本次锁键重名，在 Cluster 上还须与锁使用同一哈希标签。RedisStore 在首次写入前校验这些约束，避免登记成功后才发现成员无法删除。旧索引若曾由直接调用方写入非法成员，应先核对键归属和锁域，再用权威快照重建。

索引内部使用精确字节串 `"\x00tcm:pidx"` 作为哨兵（首字节为 NUL）。`AddIndex.Keys`，以及启用索引的 `ReplacePrefix.Entries`/`KeepKeys`，在清理两端空白后不能使用这个精确成员；RedisStore 在任何业务或索引写入前返回 `ErrInvalidConfig`，整批登记不会先写入前项。空操作、TTL 和 guard 的原校验顺序保留。其它含 NUL 的 key、无索引业务写入及 SCAN 清理仍受支持。旧实现曾接受该成员，但它与哨兵共用一个 ZSet 成员，无法可靠登记和删除；该限制用于防止成功返回后静默漏删，不改变现有 key 或 Lua 布局。

从旧分片布局升级到上述 v2 布局时，不读取、迁移或清理旧格式索引，也不支持新旧实例混跑。此类升级或回滚必须先停止全部实例，按 Target 清理原缓存与内部元信息或切换到新的 Redis namespace；启动目标版本后，只对单节点/哨兵普通前缀或 Cluster 固定 hash tag 前缀执行一次全量刷新。旧 manifest 自动失信不能替代清理：任意历史 `IndexKey` 仍可能与新派生 key 重名，未清理的混合分片不能重新宣布可信。

### 前缀索引维护

以下两阶段用于同版本运行期间的索引对账；跨分片协议版本时，须先完成上文的停写及命名空间切换或清理。仅 ready 角色升级按上文一次全量预热流程执行。

旧版本可能在成员登记与 manifest 提交有延迟时，清掉仍存活业务 key 的索引成员，却保留有效完整性标记。升级修复不会自动识别已经漏记的 key。对已有且允许前缀操作的 Target，在维护窗口使用同一 Store、Target 和 `WithKeyPrefix` 分两阶段对账：

1. 临时构造 `WithPrefixKeyIndex(false)` 的 Manager，对完整物理根前缀调用 `RefreshByKey`。该路径在前缀提交锁内撤销旧 ready，并通过带 guard 的 SCAN 写入权威快照、清理旧业务 key。
2. 第一阶段成功后，用正常开启索引的 Manager 对同一物理根前缀再次调用 `RefreshByKey`。ready 缺失会强制重新对账，再建立索引及 ready；成功后恢复正常调度。

这两个阶段均要求 Loader 返回完整权威快照，不需要打开 `WithScanFallback`，也不需要手工删除内部 key。先升级所有实例、改完直接 AddIndex 调用方并停止旧无锁写入，再暂停该 Target 的自动全量任务，避免旧实现继续写入错误证据。遵守共同锁的普通单 key 访问仍受现有锁和代际约束。

若直接调用方曾把精确 key `"\x00tcm:pidx"` 登记进索引，新校验无法从已有哨兵还原其归属。先停止旧写入方，再按原业务前缀执行带共同 guard 的无索引 `ReplacePrefix`，通过 SCAN 对账；不能用旧索引删除结果证明该 key 已清理。该 key 若仍属于权威快照，应继续使用无索引路径，或由调用方调整业务命名后再开启索引。业务中已不再包含该精确 key 时，才按上述第二阶段重建可信索引。

每次调用都须检查错误，未成功不能视为维护完成。大量历史成员积压时，第二阶段可能需要多次有界调用才能完成；设置总超时和最大尝试次数，超出预算后停止并保留错误供排查，不要无间隔无限重试。两个阶段都可能扫描整个 Redis keyspace，Cluster 会访问各 master，须按现有容量安排。固定 key 与 Cluster 无固定 hash tag 的逐 key 路径不适用此维护流程。

## API 选择

| 场景 | 推荐 API |
| --- | --- |
| 只读缓存 | `Get` / `GetState` |
| 业务读穿 | `LoadThrough` |
| 读穿并临时覆盖 Loader、超时或 fields | `LoadThroughWithOptions` |
| 批量读穿 | `LoadThroughBatchWithSummaryOptions` |
| 管理页刷新单 key | `RefreshByKey` |
| 定时任务批量预热 | `RefreshByKeysWithSummary` |
| 管理页全量刷新 | 对拓扑允许的 Target 使用 `RefreshAllWithSummary` |
| 精确删除 | `DeleteByKey` |
| 前缀删除 | 单节点/哨兵普通前缀或 Cluster 固定 hash tag 前缀使用 `DeleteByPrefix`；其它分布式场景使用 `DeleteByKey` |
| 集合局部读取 | `CollectionPageStore.ReadPage` |

批量读穿示例：

```go
var user1 User
var user2 User

results, summary, err := manager.LoadThroughBatchWithSummaryOptions(ctx, []tablecache.LoadThroughItem{
	{Key: "a:user:1", Dest: &user1},
	{Key: "a:user:2", Dest: &user2},
}, tablecache.LoadThroughBatchOptions{
	Concurrency: 4,
	DefaultOptions: tablecache.LoadThroughOptions{
		LoaderTimeout:    200 * time.Millisecond,
		AllowEmptyMarker: new(true),
		ContextPolicy:    new(tablecache.RebuildContextIgnoreCancel),
	},
})
response := tablecache.BuildLoadThroughBatchAdminResponseWithSummary(results, summary, err)
_ = response
```

## 指标

`PrometheusMetrics` 同时实现基础指标、扩展指标、读穿指标、批量刷新指标和扫描降级指标。

```go
metrics, err := tablecache.NewPrometheusMetrics(
	tablecache.WithPrometheusNamespace("admin"),
	tablecache.WithPrometheusSubsystem("tablecache"),
)
if err != nil {
	return err
}

manager, err := tablecache.NewManager(store, targets, tablecache.WithMetrics(metrics))
```

自定义 `WithPrometheusRefreshBuckets` 或 `WithPrometheusRefreshEntryBuckets` 时，桶必须严格递增且不能包含 NaN；非法配置会由 `NewPrometheusMetrics` 直接返回错误，不会延迟到首次记录时 panic。

构造器在应用全部 Option 后复制最终桶切片，自定义 Option 直接赋值也会复制。构造完成后修改原切片不会改变指标。

Redis key 可以包含非 UTF-8 字节；这类目标若需要指标，应显式设置有效 UTF-8 的 `Index`。适配器使用返回错误的标签取值接口，丢弃不可编码的样本和负数计量，不转义标签、不影响缓存读写；后续合法样本仍正常记录。

在同一 Registerer 中重复构造时，复用已有指标及直方图桶。已有向量的标签定义和顺序必须一致，且不能通过 `CurryWith` 预先固定标签；否则构造器返回 `ErrInvalidConfig`，避免按位置记录时标签错配或数量不符。此检查只在构造期执行，不创建探测样本。

`prefix_wait_total` 的 HELP 已按实际锁阶段修正；升级须使用新 Registry（通常随进程替换建立），不能在保留旧 HELP 描述符的同一 Registry 中替换。

指标按项注册，构造失败不会回滚此前已注册的项。在同一 Registerer 上重试可能复用这些指标；需要隔离失败重试时，应使用独立 Registry，失败后另建 Registry 重试。

| 指标 | 说明 |
| --- | --- |
| `refresh_total` / `refresh_duration_seconds` | 每轮本地 flight 计一次，耗时包含分布式锁等待与重试；多个 waiter 共享的一轮不重复计数。 |
| `cache_hit_total` / `cache_miss_total` | 真实空集合计入 hit，负缓存命中计入 miss；与最终 `lookup_state_total` 的计数口径不同。 |
| `lock_failed_total` | 重建锁竞争失败次数。 |
| `loader_error_total` | Loader 回源错误次数。 |
| `empty_marker_write_total` | 空值占位写入次数。 |
| `wait_timeout_total` | 等待其它实例重建超时次数。 |
| `prefix_wait_total` / `prefix_retry_total` | 单 key 在代际采样、业务提交或复用结果发布时等待前缀提交锁，以及因全量代际推进而重试的次数；Loader 在锁外执行。 |
| `prefix_delete_total` / `prefix_delete_keys_total` | 前缀清理完成次数及实际删除 key 数，包含全量刷新对账；成功降级时合计索引与 SCAN 删除量。已不存在的 key、未完成清理的部分删除量不计；后续刷新失败不撤回已上报计数。 |
| `lookup_state_total` | 每次逻辑读取只记录一个最终状态：hit、miss、empty；miss 后回源成功不会再同时计一次 miss。 |
| `lookup_refresh_triggered_total` | miss 后参与刷新流程的调用数，包含等待和复用其它请求结果，不能作为 Loader 执行次数。 |
| `scan_fallback_total` | 每次实际调用 Store 执行前缀降级扫描时按前缀计一次。禁用降级、缺少能力或首个模式调度前已取消时不计数。 |

## 日志

自定义 printf 风格日志使用 `WithLogger(...)`，go-utils 日志使用 `WithGoUtilsLogger(...)`；接入后统一输出稳定字段：

```text
component=tablecache event="prefix_wait" index="user" key="sha1:7f7f...:len:8"
```

业务 key 默认通过 `sha1:<摘要>:len:<长度>` 脱敏；只有显式设置 `WithLogKeyRedaction(false)` 才会输出原始 key。

常见事件：

| 事件 | 含义 |
| --- | --- |
| `lock_lost` | 刷新过程中锁丢失，写回被中止。 |
| `lock_renew_failed` | 锁续期失败。 |
| `prefix_wait` | 单 key 在代际采样、业务提交或复用结果发布时，正在等待同前缀的短提交锁。 |
| `prefix_retry` | 单 key 刷新发现前缀代际变化后主动重试。 |
| `prefix_scan_fallback` | 前缀索引不可用，降级为 SCAN。 |
| `refresh_batch_done` / `refresh_all_done` | 批量刷新或全量刷新完成。 |

## 管理后台接入

推荐按三层接入：

1. `svc` 层创建 `redis.UniversalClient`、`Store`、`Manager`，并缓存 `manager.Items()` 供页面展示。
2. `logic` 或 `service` 层封装 `RefreshByKey`、`RefreshByKeysWithSummary`、`LoadThroughBatchWithSummaryOptions`。
3. `handler` 层只做参数解析和响应输出，直接复用 `BuildRefreshBatchAdminResponse...` 或 `BuildLoadThroughBatchAdminResponse...`。

批量响应的顶层和逐项结果统一包含 `success/code/message`。`code/message` 是稳定、安全的公开契约；`Error` 字段标记为 `json:"-"`，只供调用方在受控日志中使用，未知下游错误统一输出 `internal_error / 操作失败`。不要把 `Error.Error()` 直接写入 HTTP JSON 或未脱敏日志。

公开 code 包括：`ok`、`partial_failure`、`invalid_request`、`target_not_found`、`loader_required`、`wait_timeout`、`refresh_unavailable`、`cache_miss`、`data_not_found`、`invalid_key`、`scan_fallback_disabled`、`collection_too_large` 和兜底 `internal_error`。配置或 fields 请求不符合约束时返回 `invalid_request`；Store 缺少安全刷新能力时返回 `refresh_unavailable`。调用方应按 code 分支，message 只用于展示。

HTTP JSON 不输出 `error` 字段，调用方只按稳定的 `code` 分支并展示 `message`。Go 调用方仍可通过顶层和逐项 `Error` 字段取得原始错误链。

完整接入示例见 [example/admin_integration](./example/admin_integration)。它为了本地验证提供 HTTP 路由和内存数据源，并具备以下边界：

- 默认仅监听 `127.0.0.1:8080`，显式使用 `tc:` key 前缀和严格前缀校验。
- Redis 地址环境变量未设置或为空时采用本机默认地址；显式配置只有逗号的空地址列表会拒绝启动，直接构造 Config 也不接受空地址节点。
- 用户回源 key 只接受正整数的标准十进制表示，拒绝 `01`、`+1`、`0` 和负数；升级前已缓存的别名不会主动清除，仍按原 TTL 到期。
- JSON 请求体最多 64 KiB，拒绝未知字段和多个 JSON 对象；批量用户 ID 最多 100 个并按顺序去重。
- HTTP 配置了 header/read/write/idle 超时，日志不输出 Redis 地址、业务 key 或下游原始错误。
- 示例没有业务鉴权、权限码、MFA、审计和限流契约，`/metrics` 也没有访问控制；**不能直接绑定公网或作为生产服务部署**。接入真实项目时必须复用项目现有鉴权和审计中间件。

## 源码阅读与维护

先看[包文档](doc.go)和[可运行示例](example_test.go)。以一次读穿为例，从 `Manager.LoadThrough` 跟到初读、未命中时的刷新和最终回读。检查并发问题时，区分用于复用刷新结果的完成标记、表示源数据不存在的空值占位，以及前缀删除依赖的索引。

| 阅读入口 | 重点 |
| --- | --- |
| [types.go](types.go)、[store.go](store.go) | `Target` 和 `Entry` 的输入范围、结果所有权、Store 的原子提交和可选能力。 |
| [manager.go](manager.go)、[manager_config.go](manager_config.go) | 目标注册、固定 key 和前缀匹配、选项默认值与校验。 |
| [manager_lookup.go](manager_lookup.go)、[manager_refresh.go](manager_refresh.go) | 只读与读穿的区别、进程内刷新合并、回源写回与最终回读。 |
| [manager_concurrency.go](manager_concurrency.go)、[manager_lock.go](manager_lock.go) | 批量调度、Loader 排队与执行时限、取消处理、分布式锁续租和等待。 |
| [manager_state.go](manager_state.go)、[manager_fields.go](manager_fields.go) | 回源结果预检、空集合与负缓存切换、局部 Hash 字段完整性。 |
| [manager_prefix.go](manager_prefix.go)、[manager_epoch.go](manager_epoch.go)、[manager_keys.go](manager_keys.go) | 前缀删除与索引选择、代际校验、锁和完成标记等元信息 key 的格式。 |
| [redis_store.go](redis_store.go)、[redis_guard.go](redis_guard.go) | 客户端与存储配置校验、物理 key 的同槽检查、锁操作和写入时的锁持有者检查。 |
| [redis_read.go](redis_read.go)、[redis_write.go](redis_write.go) | 分页及全量读取、业务值与完成标记的联合读取、写前编码、写删批次和重试。 |
| [redis_prefix_index.go](redis_prefix_index.go)、[redis_fields_empty.go](redis_fields_empty.go) | 前缀索引可信条件与 SCAN 对账顺序、Hash 局部字段的空值占位。 |
| [redis_lua.go](redis_lua.go)、[redis_scripts](redis_scripts) | 脚本嵌入、Lua 内最终锁校验和每批实际写删范围。 |
| [manager_observability.go](manager_observability.go)、[prometheus_metrics.go](prometheus_metrics.go) | 日志脱敏、指标标签和计数口径。 |
| [admin_response.go](admin_response.go)、[refresh_response.go](refresh_response.go) | 逐项执行成功与缓存命中的区别、管理页结果码和错误脱敏。 |
| [example/admin_integration](example/admin_integration) | 从配置、客户端初始化到 HTTP 调用的完整示范，由服务负责关闭客户端。 |

修改逻辑时同时查看同模块的测试。Manager 测试核对回源次数和最终状态，Redis 测试核对实际值、TTL、锁持有者及部分失败。并发测试应在关键操作处设置同步点，确保触发预期的执行顺序。

实现注释按一个逻辑点就近书写：校验原因贴校验分支，提交顺序贴写删步骤，重试或清理策略贴失败路径，一句话能说清就不展开段落。方法头保留调用契约，Lua 文件头保留参数与返回协议，不用一段总说明代替后续各步骤的原因。

## 测试

基础验证：

```bash
go test ./... -count=1
go test -race ./... -count=1
go vet ./...
```

真实 Redis 集成测试：

```bash
TABLECACHE_REDIS_SINGLE_ADDR='127.0.0.1:6380' \
TABLECACHE_REDIS_SINGLE_DB='0' \
TABLECACHE_REDIS_CLUSTER_ADDRS='127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003' \
go test -count=1 -run 'TestRedis(Single|Cluster)Integration' -v ./...
```

配置相同环境变量后，`go test -count=1 -run '^TestRedisCollectionWriteBatches$' -v .` 会在单节点、Cluster 和 miniredis 上检查集合写入批界、空集合、增量保留、TTL 与失锁拒写。测试只清理各自生成的 key，不执行清库或清脚本缓存。

`go test -count=1 -run '^TestManagerDeleteBinaryPrefix$' -v .` 检查前缀删除对原始字节 key 的隔离。Redis glob 转义保留原始字节，只转义 ASCII 元字符；此集成测试使用真实单节点与 Cluster，因为 miniredis 的 SCAN 使用 Go 正则表达式，无法处理非法 UTF-8 pattern。

可选环境变量：

| 变量 | 说明 |
| --- | --- |
| `TABLECACHE_REDIS_SINGLE_ADDR` | 单节点 Redis 地址。 |
| `TABLECACHE_REDIS_SINGLE_PASSWORD` | 单节点 Redis 密码。 |
| `TABLECACHE_REDIS_SINGLE_DB` | 单节点 Redis DB。 |
| `TABLECACHE_REDIS_CLUSTER_ADDRS` | Cluster 种子节点，逗号分隔。 |
| `TABLECACHE_REDIS_CLUSTER_PASSWORD` | Cluster 密码。 |
| `TABLECACHE_REDIS_ADDR_MAP` | Cluster 返回内网 hostname 时的地址改写，格式 `host=ip,host2=ip2`。 |

### 性能基准

```bash
go test -run '^$' -bench '^BenchmarkNewManager$' -benchmem -benchtime=180ms -count=5 -cpu=10 .
go test -run '^$' -bench 'Benchmark(ManagerLoadThroughBatchHit|ManagerIsFixedKey|BatchAdminResponse|NormalizeMapReflection)$' -benchmem -benchtime=300ms -count=5 .
go test -run '^$' -bench 'Benchmark(ManagerLookupHit|NormalizePartialHashEntry|RedisWriteArgs|ValidateSameRedisSlot|EscapeRedisGlobLiteral|RedisPrefixIndexGroups)$' -benchmem -benchtime=300ms -count=5 .
go test -run '^$' -bench 'Benchmark(ManagerPrefixLookup|RedisGuardedHashArgs|RedisGuardedDeleteArgs|PrefixReplaceKeepKeys)$' -benchmem -benchtime=300ms -count=5 .
# 以下两组需要上面的真实 Redis 环境变量。
go test -run '^$' -bench '^BenchmarkManagerRedisBatchHit$' -benchmem -benchtime=1s -count=5 .
go test -run '^$' -bench '^BenchmarkRedisCollectionWrite$' -benchmem -benchtime=300ms -count=5 .
```

`ManagerLoadThroughBatchHit` 使用进程内 Store 隔离调度成本；`ManagerRedisBatchHit` 每批 1000 项、32 并发，包含连接池、网络和解码，并分别覆盖默认完成代际采样和空值占位配置。Cluster 命中基准固定 hash tag，测试 key 在 tag 外随机隔离，保证前后运行访问同一槽。`RedisCollectionWrite` 测量单节点上的编码、Lua 传输与实际写入；集合 Lua 每次最多向 Redis 命令展开 256 个参数，Hash/ZSet 每批最多 128 对。

批量基准的 `ns/op`、`B/op`、`allocs/op` 均按整批计算；`items/s` 按单项计算。比较同一工具链、配置与数据规模下多轮运行的中位数，前后版本串行运行，避免并行构建或其它压测干扰。CPU 基准不能代表真实 Redis 或业务数据源的整体吞吐。

前后对比、环境和取舍见 [性能基准记录](BENCHMARKS.md)。

各文件的检查内容、修改依据、验证命令及维护要求见[代码审查记录](REVIEW.md)。

## 上线检查

- 所有 Target 的 `Index`、逻辑 `Key` 不重复且不重叠，`Key` / `KeyTitle` 没有预拼 `WithKeyPrefix`。
- 生产项目显式配置以冒号结尾、短且不以 `tcm:` 开头的 `WithKeyPrefix`；危险前缀会在构造期直接失败。
- 单节点/哨兵普通前缀可以执行前缀全量刷新 / `DeleteByPrefix`；Cluster 仅对固定 hash tag 前缀开放，并已评估单 slot 容量与热点。
- Cluster 普通无固定 hash tag 使用 `RefreshByKeys` / `DeleteByKey`，没有尝试用索引或全节点 SCAN 绕过 fail-fast；Ring 已改用受支持拓扑。
- 允许执行前缀操作的 Target 开启索引；生产默认 `WithScanFallback(false)`，只有受控维护窗口才显式开启 SCAN。
- 跨协议发布前按[前缀索引](#前缀索引)选择维护步骤：仅 ready 角色升级先停旧写入者再全量预热；分片布局变更按对应流程清理或切换 namespace。内部等价重构不新增清理要求。
- 自定义 Store 按使用能力实现 `MarkerReplaceStore`、`HashFieldsStore`、`FieldsEmptyStore`、`PrefixReplaceStore` 和 `GuardedPatternStore`，并遵守 marker 状态切换与“先写新快照、后删旧 key”的失败语义；`DeleteByPrefix` 需要按可信索引走快路径时还要实现 `PrefixIndexStore`，否则只能通过 `GuardedPatternStore` 执行带 guard 的 SCAN。需要支持前缀操作时还应在 Loader 前完成等价的拓扑校验。
- 自定义 Store 的 `ApplyMutation` 必须先登记新索引、再提交业务状态；在线删除可以保留陈旧索引成员，不能让旧 owner 延迟移除新成员。收到 `LockGuard` 的可见写删必须在实际变更的同一原子边界内校验 owner；需要构造期校验时实现专用 `StoreValidator`。
- 自定义 Store 的 `AcquireRefreshLock` 必须原子返回锁竞争时的当前 owner，避免快 Loader 在抢锁与读取 owner 之间完成所造成的重复回源窗口。
- Redis 客户端装饰器真实透出底层只读 `Options`；需要前缀 SCAN 对账的 Cluster 装饰器还暴露完整 `ForEachMaster`，并已在真实环境验证所有 master 可达。
- 非 full Loader 只返回 `Entry.Key == params.Key`；只有前缀 full Loader 可以返回同 Target 前缀下的完整快照。
- 根据单实例数据源预算设置 `WithLoaderTimeout` 和 `WithLoaderConcurrency`。
- 不存在数据的热点 key 开启 `AllowEmptyMarker`。
- 随机高基数 miss 另有网关限流、业务参数校验或数据源熔断，不能只依赖空值占位。
- 大集合配置读写上限，并优先使用 `ReadPage` 做局部读取。
- 指标、日志和告警至少覆盖 `loader_error_total`、`wait_timeout_total`、`lock_lost`、`prefix_scan_fallback`。
- 管理路由已接入业务鉴权、权限、审计和限流；示例路由未直接部署。

以上 Option 在 `NewManager` / `NewRedisStore` 构造期生效，变更后需重启进程，不涉及 MySQL 或业务数据迁移。缓存协议升级、回滚以及关闭后重新启用索引的操作，以[前缀索引](#前缀索引)和[前缀索引维护](#前缀索引维护)中的对应流程为准；完成对应目标的权威预热后恢复调度。
