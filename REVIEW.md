# 逐文件语义审查

## 注册、读穿与前缀隔离

以下按当前符号定位。后续各轮记录中的文件和行号均对应各自的历史版本。完整源码导航见 [README](README.md#源码阅读与维护)。

| 维护入口 | 必须保留的行为 | 复现或回归 |
| --- | --- | --- |
| [注册与解析](manager.go) | 按注册顺序报告首个重复 Index、重复 key 或父子范围冲突。管理列表顺序与查询索引顺序独立。 | `TestManagerRegistrationConflicts`、`TestManagerPrefixLookupOrder`、[构造成本](BENCHMARKS.md#目标注册成本) |
| [读穿](manager_lookup.go)、[刷新](manager_refresh.go) | 初读和最终回读计入命中或未命中，锁内复查不计数。一次成功调用只记录一次最终状态。 | `TestManagerLookupMetricRecordsFinalStateOnce`、`TestManagerLoadThroughClosesFastOwnerWindow` |
| [删除与复用](manager_refresh.go) | 前缀提交时复用依据已消失，原调用仍回读，本地等待者重新核实。整键删除后残留的字段代际不得转发。 | `TestManagerReusedResultRejectsDeletedEvidence`、`TestManagerFieldGenerationAfterKeyDelete` |
| [互斥与续期](manager_lock.go)、[代际](manager_epoch.go) | 候选锁与观察到的持有人分开传递。锁内核对显式删除和全量刷新，前者拒绝过期提交，后者允许重新回源。 | `TestManagerWaitRebuiltOwnerTransitions`、`TestManagerDeleteByPrefixInvalidatesInFlightRefresh` |
| [元信息](manager_keys.go)、[前缀扫描](redis_prefix_index.go) | 双向区分包裹普通 key 的花括号与显式 tag。直接调用 Store 的 glob 保持通用匹配。 | `TestManagerPrefixScanIsolatesTaggedNamespace`、`TestManagerTaggedPrefixPreservesWrappedResult`、`TestManagerPrefixScanMemberTags` |
| [Redis 读取](redis_read.go)、[写入](redis_write.go)、[脚本](redis_lua.go) | 读取保持集合和字段缺失语义。部分失败只重试未确认的 UNLINK，按实计数。嵌入脚本与 Redis 参数顺序保持一致。 | `TestRedisStoreUnlinkMixedResults`、[脚本完整性测试](redis_lua_test.go) |
| [公开用法](example_test.go) | 外部包示例通过公开符号演示回源、命中和批次部分失败，由 Go 测试核对输出。 | `go test -run '^Example' -count=1 .` |

## 共享刷新与 Store 扩展边界

以 `main` 的 `5eda6a8` 为基线。复核时先按入口判断一次调用可否共享，再检查 Redis 实际写入与返回值。以下用例都能单独运行，涉及并发的用例通过信号控制先后顺序。

| 调用链 | 维护约束 | 回归 |
| --- | --- | --- |
| `RefreshByKey → refreshWithSingleflight → executeRefreshWithLock` | 发起方退出时，等待者可以重新竞争。独立的回源失败先于取消时，应保留错误且不重试。 | `TestManagerSingleflightWaiterRetriesAfterLeaderCancel`、`TestManagerSingleflightCancelBeforeCommit`、`TestManagerSingleflightPreservesLoaderCancellation`、`TestManagerSingleflightPreservesLoaderDeadlineAfterLeaderCancel` |
| `GetOrRefreshWithOptions → refreshTarget → executeRefreshWithLock` | 删除后到达的读穿不能复用旧空代际。复用完成标记时须保留 owner 和剩余 TTL。 | `TestManagerEmptyGenerationAfterSourceChange`、`TestManagerGetOrRefreshReloadsAfterDeleteDuringLocalFlight`、`TestManagerGetOrRefreshReloadsAfterDeleteDuringRemoteWait` |
| `refreshWithSingleflight → refreshTarget → waitRebuilt` | 显式刷新和预热在本地提交放锁前结束合并。等待远端时，晚于最后持锁证据的请求重新竞争。 | `TestManagerRefreshAfterDelete`、`TestManagerRefreshAfterDeleteDuringRemoteWait` |
| `RefreshByKeysWithSummary`、`RefreshAllWithSummary` | 按项应用取消策略，预取消批次保留结果顺序且不启动刷新。 | `TestManagerPreCanceledRefreshBatch`、`TestManagerRefreshBatchIgnoreCancelCompletesAll` |
| `refreshWithSingleflight → refreshEvidence` | 外部回源完成时，本地等待者按自己的初读记录复查。已有值不受下一次主动刷新阻塞，空结果不因等待者复查而更新代际。 | `TestManagerSharedReadAfterRemoteCompletion`，单机和 Cluster 的 `shared_read_after_remote_completion` |
| `ensureRefreshLockOwned → flightError` | 发起方取消中断提交前的复核时，存活的等待者可以重新竞争。实际失锁仍须拒绝写回。 | `TestManagerSingleflightCancelDuringOwnerCheck`、`TestManagerPreservesLockLossCause`，单机和 Cluster 的 `cancel_during_owner_check` |
| `LoadThroughWithOptions → readLookupValue → matchesHashFields`、`applyRefresh → storeFields` | 装饰器改写读取或提交参数不得改变回源与回读范围。列数相同但列名不同仍是未命中。 | `TestManagerOwnsHashReadFields`、`TestManagerOwnsHashCommitFields` |
| `prefixScan → DeletePatternGuarded` | 只核对 Manager 生成的歧义模式。装饰器复用 context 调用其它 glob 不得漏删。 | `TestPrefixScanContextOnlyFiltersGeneratedPatterns` |
| `unlinkKeys` | 只重试未确认项。最终错误保留本轮命令与管道的独立原因，已成功的重试不再携带上一轮错误。 | `TestRedisStoreUnlinkMixedResults`、`TestRedisStoreUnlinkRetryReportsPendingCause` |

## 第十六轮缓存一致性与批量性能复核

以 `main` 的 `5eda6a8fd963d83334adb92d3b94435afc944d74` 为基线，在独立源码目录比较两个版本。范围限于本库和自带示例。按 [README](README.md) 的读穿、前缀全量替换和指标约定，以及 `types.go`、`store.go` 的公开类型和接口推导预期。以下行号对应本轮候选。

### 入口与判定

| 入口及调用链 | 原始行为和应保留的边界 | 实现与反例 |
| --- | --- | --- |
| `GetOrRefresh → getOrRefresh → executeRefreshWithLock`，`manager.go:932,1231` | 开启负缓存时，1 秒业务值或占位到期后，存活的 30 秒完成标记曾使新请求返回 miss，Loader 累计仅执行 1 次。 | 只比较初读时采样过的代际。前缀根永不写占位，也需要采样。两实例交错时先完成者的空结果只复用一次，新到请求重新回源。见 `TestManagerGetOrRefreshAfterExpiry` 和 `TestManagerLoadThroughClosesFastOwnerWindow`。 |
| `GetState → resolvePhysical`，`manager.go:1548,2473` | 固定目标优先，注册拒绝前缀重叠，管理页和批量刷新保留注册顺序。 | 只排序前缀查询副本，二分找出不大于请求 key 的最后一项，再核对字面前缀。乱序注册、前缀根、成员、相邻缺口由 `TestManagerPrefixLookupOrder` 覆盖。 |
| `RefreshAllWithSummary / RefreshByKeysWithSummary / LoadThroughBatchWithBatchOptions → runBatch`，`manager_concurrency.go:13` | 慢项不能阻断余项，逐项报错，取消按条目策略处理。 | 串行直接执行，并发按索引动态领取并独占结果槽。每批并发受条目数和配置约束，硬上限 256，回源仍受单个 Manager 默认 32 个槽限制。`TestManagerBatchSlowItemPreservesProgress` 与 `TestManagerRefreshBatchIgnoreCancelCompletesAll` 检查慢首项、顺序、失败和取消。 |
| `RefreshByKey → normalizeRefreshEntries → writeRefreshEntries / replacePrefixEntries`，`manager.go:1388`、`manager_state.go:81`、`manager_fields.go:157` | 单 key 最多提交一条，字段刷新不能覆盖其它字段，空集合是 hit。 | 普通快照和占位按原顺序分组，只复用归一化副本。字符串 Hash 在请求字段严格递增、等长且齐全时直接查表，其余输入保留反射及越界优先错误。测试覆盖重复字段、未请求字段留存、快照顺序和 TTL。 |
| `DeleteByPrefix → deleteByPrefixUnlocked` 与 `RefreshByKey → ReplacePrefix`，`manager_state.go:136`、`manager.go:740` | 普通前缀下的成员自带 tag 时，旧 SCAN 漏掉五类元信息。缺少扫描能力的 Store 也被记为已扫描。 | 保留原 glob 字面量转义并补充直接拼成员 key 的模式。仅首次实际下发模式时计数。未开启降级仍拒绝，固定 tag 仍为 6 个模式。见 `TestManagerPrefixScanMemberTags`、`TestManagerDeleteCancelledBeforeScan` 和能力测试。 |
| `RedisStore.ReplacePrefix → validateGuardedKeys → writePreparedEntriesGuarded`，`redis_prefix_index.go:140`、`redis_guard.go:67–98` | 后一批业务 key 与锁重名或跨槽时，原先可先提交第一批。 | 所有业务 key 在修改 ready 前完成检查。Go 组装脚本命令时仍校验同槽与临时 key，Lua 提交时复核 owner。无效第二批在模拟 Cluster 的测试中发送 0 条 Redis 命令。逐批提交，不提供跨批回滚。 |
| `DeletePrefixIndexKeys → trustedPrefixIndexShards → runDeleteBatch`，`redis_prefix_index.go:552`、`manager_concurrency.go:41` | 同批缺哨兵与 WRONGTYPE 的顺序曾决定是否误扫。分片探测全部失败时仍发起 64 次调用。 | 真实命令错误优先，保留 ready 并返回错误。单纯失信按原策略撤销 ready。分片最多 8 个 worker，遇错取消，已确认删除量保留。ZSCAN 按成员、分值成对读取，原始字节、哨兵、保留项和部分计数均有断言。 |

### 文件覆盖与同步

本轮文件集合与下方第十五轮的 80 项文件清单相同。按当前调用职责复查，未新增目录、依赖、公开接口或脚本。既有分散测试继续在对应断言和基准所在文件内扩展。

| 范围 | 本轮处置 |
| --- | --- |
| Manager | 修改 `manager.go`、`manager_concurrency.go`、`manager_state.go`、`manager_fields.go`。复查 `manager_config.go` 的超时、代际与并发校验，保留原默认值。 |
| Redis | 修改 `redis_guard.go`、`redis_store.go`、`redis_fields_empty.go`、`redis_prefix_index.go`。核对 `redis_lua.go` 和 `redis_scripts/*.lua` 的锁顺序、owner、字段、分片、TTL、临时 key 和部分失败处理。15 份 Lua 内容不变。 |
| 公开契约及示例 | `types.go`、`store.go`、`admin_response.go`、`refresh_response.go`、`prometheus_metrics.go` 和 `example/admin_integration/main.go` 不变，核对错误、JSON、指标标签和示例 HTTP 调用。 |
| 测试及基准 | 43 个测试文件随库和示例运行。更新 `manager_test.go`、`manager_state_regression_test.go`、`manager_fields_performance_test.go`、`manager_lookup_performance_test.go`、`production_safety_regression_test.go`、`redis_prefix_index_guard_test.go`、`redis_prefix_index_performance_test.go`、`redis_collection_performance_test.go`、`redis_write_args_test.go`。其余保留。 |
| 模块与文档 | `go.mod`、`go.sum`、`LICENSE` 保持原样。`README.md` 说明读穿代际和扫描成本，[BENCHMARKS.md](BENCHMARKS.md) 列出前后测量和限制。 |

### 失败分类与恢复

| 正常逻辑缺陷 | 极端运行条件 | 验证环境阻塞 |
| --- | --- | --- |
| 在健康依赖下复现短 TTL 读穿、普通前缀漏清、无能力误报指标和后批参数错误。按上表修正。在复核时补测前缀根跨实例合并和扫描前取消，分别要求同轮仅调用一次 Loader 及零次扫描、零次降级计数。 | 注入分片探测失败、哨兵缺失并存 WRONGTYPE、尾部验信失败，检查原始错误、保留数据、已确认计数及并发上限。候选处理符合预期。未模拟真实集群切主、长期过载或整套 Redis 停机。 | 本地 amd64 工具链无法完成 arm64 竞态构建，改用原生 Go 1.26.8。使用已有隔离测试前缀运行单机和 Cluster 组，未跳过真实 Redis 用例。 |

普通前缀需要扫描时由 6 个模式增加到 11 个，默认串行，每个模式需要扫描至无待删项。可信索引路径不增加全库扫描。若过去存在索引外的遗漏占位，按 README 的维护步骤仅对受影响前缀对账。已有包裹式元信息模式与另一 Manager 将该业务前缀用作命名空间开头的 hash tag 时可能相交，部署方应避免这类命名。未改变 key 编码、TTL、配置和数据结构，无 SQL 迁移或统一清缓存要求。

### 本轮验证

在源码根目录使用 Go 1.26.8、Redis 8.2.2 单机及 Redis 8.2.7 Cluster。执行 `go test -mod=readonly -count=1 -json ./...` 及相同范围的 `-race`，各 1,022 项测试与子测试通过，零失败、零跳过。快速 owner、取消、短 TTL、混合 tag、部分 Hash、慢项、分片失败等定向测试以 `-count=10 -shuffle=20261213` 重跑通过。比较导出文档用 `go doc -all .`。注释扫描的 34 条提示与基线相同，涉及嵌入脚本和示例字段，逐项依据见第十四轮。Redis 字面量提示对应默认前缀、进程内 flight 名和示例前缀。

## 第十五轮生产复核

2026-09-09 以 `main` 的 `7d54bf426f18146211d120c502b311ed0ed7418d` 为起点，重新检查全部 80 个跟踪文件：16 个生产 Go、43 个测试 Go、15 个 Lua、2 个模块文件及 4 份文档/许可。复核从 Manager 公开入口追到 singleflight、分布式锁、Loader、代际、Redis 写删、完成状态和指标；Redis 分区逐项对照 Go 与 Lua 的 KEYS/ARGV、同槽、TTL、索引完整性及失败返回。本轮仍只检查 table-cache，不读取或修改消费者项目。

### 处理结果

| 问题 | 触发与证据 | 处理及行为边界 |
| --- | --- | --- |
| 可识别的 Cluster 包装器绕过副本读校验 | 原实现只断言具体 `*redis.ClusterClient`，但嵌入包装器提升的 `ForEachMaster` 又会被识别为 Cluster。新增回归在 `ReadOnly`、`RouteByLatency`、`RouteRandomly` 三种配置下均先得到错误的 `nil`。 | `redis_store.go` 按 `Options() *redis.ClusterOptions` 能力校验包装器；返回 nil 或启用副本读均拒绝，安全包装器继续通过。 |
| 不透明包装器绕过拓扑与前缀协调 | 只嵌入 `redis.UniversalClient` 会隐藏底层 `Options` 和 `ForEachMaster`，单节点及 Cluster 包装器校验均错误返回 nil；只有 Cluster `Options` 的包装器又把固定 tag 前缀能力判为 false，两个 Manager 共用 Redis 时，新成员没有登记到已建立的可信索引。 | 校验只接受可识别且非 nil 的 `Options`，装饰器负责真实透出底层配置，其它包装器 fail-close；固定 tag 的安全 Cluster 包装器即使没有 `ForEachMaster`，成员刷新仍进入前缀锁、代际和索引。全量写删另行要求 `ForEachMaster`，缺失时在 Loader 或 Redis 副作用前拒绝。 |
| 锁 owner 弱随机备用分支不可达 | Go 1.26 的 `crypto/rand.Read` 保证填满缓冲区，系统随机源失败会不可恢复终止；原 hostname/PID/时间 fallback、两个全局状态和唯一 `os` 依赖没有可达调用。 | `newLockValue` 保留 16 字节随机值及 32 位十六进制格式，删除不可达分支；不把此项描述为随机源故障恢复。 |
| 错误与等待说明偏离真实顺序 | `prefix_wait` 可发生在代际采样、业务提交或无 Loader 的复用结果发布；刷新上下文已有取消 cause 时不会保留 Loader 返回的其它错误。 | README 按真实锁阶段和回源结果处理分支修正；Prometheus 只更正 `prefix_wait_total` HELP，名称、类型、标签和计数位置不变。 |

公开 Go 声明和签名、JSON 字段、错误常量、Redis Key/值、TTL、Lua 参数与返回协议均未改。`redis.UniversalClient` 装饰器须保留底层 `Options` 方法；Cluster 前缀强操作还须暴露 `ForEachMaster`。无法审计拓扑时，`ValidateTablecacheStore` 和 RedisStore 操作返回既有 `ErrRedisTopologyUnsupported`；`NewManager` 按原契约包装为 `ErrInvalidConfig` 并拒绝启动。`prefix_wait_total` HELP 的修正须使用新 Registry（通常随进程替换建立），不能复用仍保留旧 HELP 描述符的 Registry。15 份 Lua 均未修改，无脚本 SHA、缓存重建或数据迁移要求。

### 诊断分类

| 正常逻辑缺陷 | 极端运行条件 | 验证环境阻塞 |
| --- | --- | --- |
| 两组正常配置缺陷均已修复：嵌入 `*redis.ClusterClient` 并启用任一副本读选项时，三个红灯子例均错误返回 nil；完全不透明的单节点和 Cluster 包装器也错误通过构造。安全 Options-only Cluster 包装器的固定 tag 前缀能力错误为 false，动态回归确认成员未登记共享索引。修复后构造、能力、索引登记和后续删除全部符合预期。真实副本延迟没有动态注入，不把配置校验回归扩大为旧读实测。 | 既有测试继续覆盖失锁、命令/回复故障、超时、部分 Pipeline、索引证据丢失及代际淘汰；最终全量和 race 均在受控错误或拒写边界结束。本轮未演练整套 Redis 停机、哨兵切主和真实 Cluster 槽迁移，未发现新的韧性缺陷。 | 聚焦拓扑测试首次在沙箱内绑定 miniredis 端口失败，尚未到达待测逻辑；使用获准的本地网络权限原命令重跑后通过。初次 `go list` 和 API 对照未指定可写 `GOCACHE`，被默认缓存权限阻断；改用 `/private/tmp` 后原检查通过。Docker Redis 环境可用，最终真实用例 0 跳过，无剩余阻塞。 |

### 本轮验证

执行目录 `/Users/a0000/dnmp/www/table-cache`，使用 Go 1.26.8、单节点 Redis 8.2.2 和六节点 Cluster Redis 8.2.7；仓库外启动器只注入本地连接配置，不修改服务数据目录。代码修改及本账本写入后均按相同范围验证最终快照。

| 检查 | 命令与结果 |
| --- | --- |
| 缺陷复现 | `go test -count=1 -run '^TestClusterReplicaReadRoutingIsRejected$' .`：修复前 3 个 embedded 子例失败，均为校验错误地返回 nil。 |
| 聚焦回归 | 包装器路由、构造拒绝、前缀索引协调和拓扑探测共 8 个顶层用例通过；关键包装器用例另以 `-count=20` 重跑。 |
| 全量 | `go test -json -count=1 -timeout=180s ./...`：991 项通过，0 失败、0 跳过；包含真实单节点与 Cluster。 |
| 竞态 | `go test -race -shuffle=2026090901 -json -count=1 -timeout=180s ./...`：991 项通过，0 失败、0 跳过，无竞态报告。 |
| 静态与模块 | `go vet ./...`、`go build ./...`、`go list ./...`、`go mod verify`、`go mod tidy -diff`、`gofmt -l .`、`git diff --check` 均退出 0；模块文件无变化，格式列表为空。 |
| API | 仓库外 AST 对照器比较本轮起点与最终源码：库 209 项、示例 21 项导出声明及签名一致。 |
| 已知漏洞 | `govulncheck@v1.7.0 ./...` 退出 0，结果为 `No vulnerabilities found.`；工具未加入项目依赖。 |
| 审查扫描 | Go 注释扫描保留 34 条已逐项复核的结构提示，理由沿用下方资产装载块和示例字段记录；Redis 扫描的 3 条分别是统一默认命名空间、进程内 flight 名和示例命名空间，不是散落业务 Key。 |

### 第十五轮逐文件语义账本

| 文件 | 本轮语义检查 | 结果 |
| --- | --- | --- |
| `BENCHMARKS.md` | 核对基准规模、真实网络与分配口径；本轮没有性能数据，不沿用历史数字宣称提升。 | 保留 |
| `LICENSE` | 核对 MIT 权利主体和再分发文本，与运行实现无联动。 | 保留 |
| `README.md` | 对照构造、读穿、刷新、拓扑、指标和发布说明；修正包装器能力、Loader 错误和 prefix wait 顺序。 | 修改 |
| `REVIEW.md` | 检查历史轮次的时点边界，新增本轮问题、验证、分类及 80 文件账本。 | 修改 |
| `admin_response.go` | 核对逐项错误、摘要纠正、安全业务码和 JSON 隔离。 | 保留 |
| `admin_response_test.go` | 核对混合状态、过期摘要、空数组及原始错误不序列化。 | 保留 |
| `example/admin_integration/main.go` | 核对 Redis 构造、共享 Manager、预热、HTTP 输入、TLS、拓扑回退和资源关闭。 | 保留 |
| `example/admin_integration/main_test.go` | 核对路由、请求上限、预热失败、SHARDS/SLOTS、TLS 和类型 nil。 | 保留 |
| `example/admin_integration/redis_deadline_test.go` | 核对请求已到达后的读期限、错误返回和连接回收。 | 保留 |
| `go.mod` | 核对 Go 1.26/toolchain 及直接、间接依赖，未新增或升级依赖。 | 保留 |
| `go.sum` | 核对与模块清单一致，本轮没有依赖内容变化。 | 保留 |
| `lock_guard_test.go` | 核对真实锁 owner 获取、失败中止和独立上下文释放。 | 保留 |
| `manager.go` | 复核全部公开入口到锁、Loader、代际、提交、回读和指标；删除随机 owner 不可达 fallback。 | 修改 |
| `manager_concurrency.go` | 核对槽位等待、执行预算、取消复查、迟到结果拒写和槽位释放。 | 保留 |
| `manager_config.go` | 核对 Target/Entry/Option 的默认、范围、TTL 溢出和能力约束。 | 保留 |
| `manager_fields.go` | 核对字段归一、签名、flight 隔离、完整性检查、增量写和字段负缓存。 | 保留 |
| `manager_fields_performance_test.go` | 核对错误优先级、输入所有权及 1/32/1000 字段基准边界。 | 保留 |
| `manager_guard_regression_test.go` | 核对失锁拒写、锁名、同槽、字段和空集合提交边界；不透明客户端改为构造期拒绝。 | 修改测试边界 |
| `manager_input_ownership_test.go` | 核对策略指针复制、取消后复用及非法 Hash key 零副作用。 | 保留 |
| `manager_loader_cancellation_test.go` | 核对排队取消、Loader 迟到成功/空值/错误、锁和旧值终态。 | 保留 |
| `manager_lock_cause_test.go` | 核对 owner 接管、续期取消、Store 原错误与失锁 cause 组合。 | 保留 |
| `manager_lookup_performance_test.go` | 核对 KeyParts 形状、固定/前缀命中入口和目标匹配基准。 | 保留 |
| `manager_performance_test.go` | 核对批量进度、结果顺序、IgnoreCancel 后续任务和并发峰值。 | 保留 |
| `manager_redis_benchmark_test.go` | 核对真实 Redis 1000 项、32 并发、独立 Dest、marker 和清理范围。 | 保留 |
| `manager_reuse_regression_test.go` | 核对删除后旧业务值与完成代际不能被迟到 owner 再发布。 | 保留 |
| `manager_runtime_regression_test.go` | 核对 typed nil、Loader 自取消和 scheduled/requested flight 隔离。 | 保留 |
| `manager_state.go` | 核对回源前代际采样、整批预检、重复 key、空集合和前缀替换顺序。 | 保留 |
| `manager_state_regression_test.go` | 核对 ready/代际、删除交错、字段 marker、取消和复用发布回归。 | 保留 |
| `manager_test.go` | 核对公开入口矩阵、锁顺序、等待重试、指标、分页和配置失败断言。 | 保留 |
| `production_safety_regression_test.go` | 扩展单节点及 Cluster 包装器矩阵，并用双 Manager 回归锁定固定 tag 成员的索引登记和删除。 | 修改 |
| `prometheus_labels_test.go` | 核对非法 UTF-8、负数样本丢弃和后续合法样本。 | 保留 |
| `prometheus_metrics.go` | 核对注册/复用、标签基数和计数位置；修正 prefix wait HELP 的锁阶段。 | 修改 |
| `prometheus_metrics_test.go` | 核对 Gather 输出、计数与直方图、重复构造和标签匹配。 | 保留 |
| `prometheus_options_test.go` | 核对桶切片所有权、Option 复用和并发构造。 | 保留 |
| `prometheus_registration_test.go` | 核对类型、标签、Curry 冲突、已有桶和部分注册失败。 | 保留 |
| `redis_cluster_integration_test.go` | 核对单节点/Cluster 真实入口、地址改写、种子误连、固定 tag 和精确清理。 | 保留 |
| `redis_collection_performance_test.go` | 核对写入批界、集合类型、TTL、覆盖/增量及多拓扑测试入口。 | 保留 |
| `redis_fields_batch_test.go` | 核对 255/256/257/10000 字段、失锁先拒、其它字段与 TTL 保留。 | 保留 |
| `redis_fields_empty.go` | 核对字段组合 registry、TTL、guard、同槽、类型预检和 Lua 参数。 | 保留 |
| `redis_fields_guard_regression_test.go` | 核对 registry/业务 key 别名、空 key 和正向写回撤销旧组合。 | 保留 |
| `redis_guard.go` | 核对 guarded mutation、同槽、Pipeline 错误和拓扑识别；Options-only 包装器的成员提交参与前缀协议，全量操作仍要求 master 遍历。 | 修改 |
| `redis_guard_pipeline_test.go` | 核对首条 EVAL、后续 SHA、失锁拒写和失败 key 诊断。 | 保留 |
| `redis_lua.go` | 核对 BOM、头部说明及正文前换行处理，正文注释和字符串字节保持。 | 保留 |
| `redis_lua_test.go` | 核对 BOM、CRLF、字符串内 `--`、正文注释及脚本顺序。 | 保留 |
| `redis_prefix_index.go` | 核对登记、64 分片、manifest/位图/哨兵、SCAN 收敛和确认删除量。 | 保留 |
| `redis_prefix_index_binary_key_test.go` | 核对 NUL 业务 key、内部哨兵和原始字节边界。 | 保留 |
| `redis_prefix_index_concurrency_test.go` | 核对 ZSCAN/剪枝交错、过期 owner 和 guard 阻断。 | 保留 |
| `redis_prefix_index_guard_test.go` | 核对共同 guard、跨槽、预检和无效输入零 I/O。 | 保留 |
| `redis_prefix_index_isolation_test.go` | 核对不同索引角色、旧布局、manifest 和子 key 隔离。 | 保留 |
| `redis_prefix_index_performance_test.go` | 测试 Cluster 装饰器补充安全路由配置，保持组装基准不走网络。 | 修改测试装配 |
| `redis_prefix_index_pipeline_regression_test.go` | 核对命令上限、跨批哨兵要求和部分失败位置。 | 保留 |
| `redis_prefix_index_retention_test.go` | 核对限量剪枝、恢复登记、延迟快照和重建中过期。 | 保留 |
| `redis_prefix_pattern_test.go` | 核对 glob 转义、非 UTF-8 前缀和实际二进制删除。 | 保留 |
| `redis_pruning_regression_test.go` | 核对字段 registry 与前缀索引每次最多剪枝 256 项。 | 保留 |
| `redis_scan_raw_key_test.go` | 核对空白/空物理 key、分页错误和已确认删除计数。 | 保留 |
| `redis_scripts/acquire_refresh_lock.lua` | 对照锁重入、NX、owner 返回与毫秒 TTL。 | 保留 |
| `redis_scripts/delete_hash_fields.lua` | 对照 guard/类型预检、字段删除和 registry 清理顺序。 | 保留 |
| `redis_scripts/fields_empty_registry.lua` | 对照 Redis TIME、有效期判断和有界过期剪枝。 | 保留 |
| `redis_scripts/guarded_mutation.lua` | 对照参数预检、覆盖/增量、临时集合、TTL 和写后删。 | 保留 |
| `redis_scripts/mutate_collection.lua` | 对照类型、配对、分数校验、批量增量和空输入 TTL。 | 保留 |
| `redis_scripts/prefix_index_activate.lua` | 对照旧 manifest 撤信、位图激活和分片登记顺序。 | 保留 |
| `redis_scripts/prefix_index_add.lua` | 对照 owner、哨兵、成员时间、256 项剪枝和 TTL。 | 保留 |
| `redis_scripts/prefix_index_commit.lua` | 对照位图、manifest 提交、TTL 和后续验信职责。 | 保留 |
| `redis_scripts/prefix_index_prepare.lua` | 对照重建准备、空位图和在线可信状态隔离。 | 保留 |
| `redis_scripts/read_collection_limited.lua` | 对照代际、类型、数量上限和三态返回。 | 保留 |
| `redis_scripts/refresh_lock.lua` | 对照 owner 相等续期及失锁返回值。 | 保留 |
| `redis_scripts/release_lock.lua` | 对照旧 owner 不得释放后继锁。 | 保留 |
| `redis_scripts/replace_collection.lua` | 对照临时 key、完整构建后替换、空集合和最终 TTL。 | 保留 |
| `redis_scripts/replace_fields_with_empty.lua` | 对照双 key 类型预检、字段删除、组合登记和期限。 | 保留 |
| `redis_scripts/replace_with_marker.lua` | 对照 guard/别名预检、先写 marker 后批量删除。 | 保留 |
| `redis_slot_test.go` | 核对原始物理 key、真实 Cluster slot 和 guard 同槽。 | 保留 |
| `redis_store.go` | 复核构造、预检、编码、读取、分页、TTL 和结果转换；按单节点或 Cluster Options 校验装饰器并拒绝不透明拓扑。 | 修改 |
| `redis_store_regression_test.go` | 测试 master 和拓扑探测装饰器补充对应 Options，继续覆盖写删、锁、索引与读取上限。 | 修改测试装配 |
| `redis_write_args_test.go` | 核对参数配对、编码一次、重试、输入所有权和原始 key。 | 保留 |
| `redis_write_preflight_test.go` | 核对集合上限先于编码，后项编码失败时整批零副作用。 | 保留 |
| `refresh_response.go` | 核对逐项失败优先、摘要纠正、安全响应和原错误保留。 | 保留 |
| `refresh_response_test.go` | 核对成功、失败、取消、摘要和空数组 JSON。 | 保留 |
| `response_performance_test.go` | 核对失败 key 顺序、原始错误、外部摘要和基准输入。 | 保留 |
| `store.go` | 核对 Store 及可选能力接口、共同锁域、部分提交和失败契约；澄清成员协调与全量校验的职责边界。 | 修改注释 |
| `types.go` | 核对 Target/Entry/Options/结果类型、默认继承、JSON 和输入所有权。 | 保留 |

仓库没有项目自有 YAML、SQL、数据库 Model 或 CI 文件。本轮开始前已有的 `.idea/` 不参与构建和发布，保持未跟踪且不纳入交付。没有新增目录或依赖；新增两个私有 Options 能力接口，分别校验单节点/哨兵和 Cluster 装饰器。没有迁移、回填、缓存失效或补偿任务；上线前须确认现有客户端装饰器没有只嵌入 `redis.UniversalClient` 而隐藏底层 `Options`。

## 第十四轮范围与结果

2026-09-09 按文件重新阅读 table-cache 的全部 80 个跟踪文件：16 个非测试 Go、43 个测试 Go、15 个 Lua、2 个模块文件及 4 份文档/许可。逐文件核对公开入口、主调用链、成功和失败分支、Redis 副作用、注册配置及测试；REVIEW 的历史正文保留原文，只检查记录边界。本轮未读取、修改或验证消费者项目。

本轮修改 42 个既有文件，其中 40 个 Go/Lua 文件仅调整注释，另更新 README 和本账本。重点是一个逻辑点一条就近注释：方法头保留调用契约，校验原因、执行顺序和失败策略分别放在对应步骤，不用一段说明概括多个分支。发现的注释误述已纠正；没有新确认的功能 Bug，也没有为减少行数改动既有执行逻辑。

59 个 Go 和 15 个 Lua 的非注释词法单元与本轮起点一致，Go 构建指令也一致。公开 API/JSON、Redis Key/值、TTL、错误和锁协议保持本轮起点行为。13 份 Lua 因正文注释调整而改变执行字节和 SHA；这是脚本加载内容变化，不能写成脚本 SHA 不变。

### 修改及调用依据

| 入口与文件 | 本轮处理 | 保留的执行边界及验证 |
| --- | --- | --- |
| `manager.go`、`manager_concurrency.go`：读穿/刷新/删除 → singleflight、Loader、锁、提交及完成标记 | 将串行/并发首错处理、索引撤信、空结果清理、失锁原因、复用发布预算、退避等说明放到各自分支；槽位占用和迟到结果拒绝分别说明。 | 排队与回源共享预算、owner 校验、取消原因、释放顺序不变；现有公开入口、锁竞争和取消回归在 T14/R14 重跑。 |
| `manager_state.go`、`manager_fields.go`、`store.go`、`types.go` | 副本所有权、重复 key 拒绝、空集合提交顺序、字段覆盖隔离及失败项统计各贴到实际判断；接口头保留共同锁域职责，哨兵限制贴到字段。 | 保留整批预检、字段签名、增量覆盖、负缓存、空数组与公开扩展接口，不按当前调用数量删除基础能力。 |
| `redis_guard.go`、`redis_prefix_index.go`：变更/替换/前缀删除 → Lua、索引登记与 SCAN | 将单锁复用、同槽检查、EVAL/SHA 顺序、先写后删、恢复哨兵、最终验信、确认删除量分别说明；部分失败返回契约保留在委托返回旁。 | 64 分片、并发和批次上限、重试范围及删除计数不变；真实 Redis 和回复故障回归核对最终数据与确认量。 |
| `redis_store.go`、`redis_fields_empty.go`、`redis_lua.go` | 预检、代际先读、HMGET 完整性、TTL 毫秒下界、一次编码/抖动、范围换算和可重放条件分开注释；命令归属 key 不再笼统称为业务 key，剥离器说明保留正文注释参与 SHA。 | 保留同槽原子写、全批预检、输入所有权、集合上限、部分成功及资源释放；59 个 Go 执行 token 不变。 |
| 13 份 `redis_scripts/*.lua` | 头部保留 KEYS/ARGV 和返回协议；将 owner 重入、类型预检、Redis TIME、256 项剪枝、临时集合回收和写删顺序等原因移到具体步骤。 | 15 份 Lua 均通过语法及 token 对照；13 份执行 SHA 改变，续期/释放锁两份不变。T14/R14 重跑脚本、NOSCRIPT 重放及失锁拒写用例。 |
| `prometheus_metrics.go` | 桶拷贝、无效样本丢弃、计数口径和共享 Registry 不回滚分别说明；将“复用已有序列”改为准确的“复用兼容指标向量”，保留部分注册失败契约。 | 不改变标签、注册顺序、错误返回和样本计数；真实 Registry/Gather、重复注册和并发桶所有权测试重跑。 |
| `admin_response.go`、`refresh_response.go`、`example/admin_integration/main.go` | 汇总纠正与逐项失败优先级贴到分支；示例的全量快照、连接所有权、种子清理、SHARDS 回退、JSON 边界及保序去重分别说明。 | 路由、公开类型和 JSON 不变；示例保留业务适配层、HTTP 鉴权接入要求、初始化失败释放和请求读期限。 |
| 触达的测试及 `README.md` | 修正“持续竞争失败”被写成“owner 轮换”等误述；说明并发屏障、部分提交、双时钟和请求已到达的证据；删除 Hook 透传套话，补充维护约定。 | 测试输入、断言及基准体不变；不为注释新增镜像测试，不新增生产抽象、helper、目录或依赖。 |

本轮未运行性能基准，不根据注释数量、代码行数或测试耗时宣称吞吐提升。保留分页/字段/前缀等可选 Store 能力、guard 与槽位校验、受控重试、分批及示例适配层，它们各自承担现有调用或公开契约职责。

### 诊断分类

| 正常逻辑缺陷 | 极端运行条件 | 验证环境阻塞 |
| --- | --- | --- |
| 未发现新确认的功能缺陷。合法请求、普通并发、TTL、字段缺失、owner 变化、调用取消及编码失败沿既有路径检查，预期与实际均为既定状态或受控错误。此次修正的是注释位置和事实表述，没有改执行代码或声称缺陷红绿修复。 | **已测范围内代码处理符合预期，未确认新的韧性缺陷。** `TestRedisStoreScanReturnsConfirmedDeletionCount` 在删除执行后注入回复丢失，预期/实际均返回原错误和已确认批次计数；`TestRedisClientReadDeadline` 在接收 GET 后停响应，预期/实际均在读期限内返回且结束连接。两者通过 T14/R14 重跑，无需本轮代码修复；未演练整套服务中断、哨兵切主或真实 Cluster 故障切换。 | 分区初次 miniredis 监听被沙箱拒绝，尚未到达待测逻辑；授权本地监听后定向测试完成，最终真实 Redis 用例 0 跳过。仓库外 API 对照器最初把注释移位产生的空行误判为声明变化，规范化声明 token 后库 209 项/示例 21 项一致；修改仅限临时工具。无剩余环境阻塞，均不计为产品 Bug。 |

### 最后一次源码修改后的验证

执行目录 `/Users/a0000/dnmp/www/table-cache`，环境 `GOWORK=off GOTOOLCHAIN=go1.26.8 GOCACHE=/private/tmp/tablecache-go-build`。INFO 实测单节点 Redis 8.2.2、Cluster 8.2.7；仓库外启动器注入本地连接信息，测试只清理自己的隔离 key，未停止或清空用户 Redis。

| 标记 | 命令与范围 | 结果 |
| --- | --- | --- |
| T14 | `go test -json -count=1 -timeout=180s ./...`，库与示例，含真实单节点/Cluster | 979 项测试及子测试通过，0 失败、0 跳过；示例 2.359s；库 11.744s。 |
| R14 | `go test -race -shuffle=2026090914 -json -count=1 -timeout=180s ./...`，相同范围 | 979 项通过，0 失败、0 跳过，无竞态报告；示例 4.243s；库 19.476s。 |
| 静态与模块 | `go vet ./...`、`go build ./...`、`gofmt -l .`、`go mod verify` | 均退出 0，格式列表为空，all modules verified；go.mod/go.sum 与本轮起点字节一致。 |
| API | 仓库外 Go AST 提取导出声明、类型、字段与签名，再规范化 token 比较 | 库 209 项、示例 21 项一致；注释位置产生的空行不再误报。 |
| 执行代码 | `go run /private/tmp/tablecache-r14-uoe2eang/compare-code.go /private/tmp/tablecache-r14-uoe2eang/baseline /Users/a0000/dnmp/www/table-cache` | 59 Go/15 Lua 语法可解析，非注释 token 一致，Go 构建指令一致；4 个反例确认字符串内注释符、布尔及运算符差异可被识别。 |
| Lua SHA | 仓库外程序使用当前剥离函数，比较基线/最终 15 个脚本的执行字节和 SHA1 | 13 份因正文注释改变 SHA；refresh_lock/release_lock 两份不变；源码语义另由 token 对照与 T14/R14 验证。 |
| 已知漏洞 | `GOPROXY=https://proxy.golang.org go run golang.org/x/vuln/cmd/govulncheck@v1.7.0 -json ./...` | 退出 0，符号级源码扫描 0 条 finding；数据库时间 2026-09-02T19:12:04Z，工具未加入项目依赖。 |
| 注释 | `go run /Users/a0000/dnmp/.agents/skills/go-comment-style-audit/scripts/go_comment_audit.go .` 与逐文件人工审查 | 扫描退出 1，34 条结构提示，全部保留依据见下文；不是零提示结论。 |
| 交付检查 | `git diff --check`、`git diff --cached --check`，账本/跟踪文件/索引/源码哈希核对 | 两项检查退出 0；80 文件账本无遗漏或重复。本轮 42 文件已暂存，合计 74 个既有及本轮暂存路径，无未暂存跟踪文件，非本轮索引条目保持原样。 |

76 个 Go/Lua/模块文件按相对路径排序，以 `路径 + NUL + 内容 + NUL` 计算最终 SHA-256：`51499070cdc75abf30dc9a7a98c5728ed844eeab423bdc1af13dbcda2fda3b3b`。上述测试、静态及漏洞检查针对该源码快照，后续只整理本记录。命令、JSON 日志、基线、候选及哈希位于 `/private/tmp/tablecache-r14-uoe2eang`，不纳入交付仓库。

### 注释扫描处置

非测试 Go AST 扫描退出 1，保留 34 条结构提示，不能表述为扫描零提示。逐文件人工复核按注释是否提供真实信息判断，未为满足数量给同一资产装载逻辑重复写说明。

| 文件与精确对象 | 条数 | 就近信息及保留依据 |
| --- | --- | --- |
| `example/admin_integration/main.go`：`User.ID`、`User.Name` | 2 | 类型说明已明确数据源记录与 JSON 缓存共用字段，没有额外单位、空值或独立生命周期约束；逐字段补名称翻译不增加信息。 |
| 同文件：`CacheLogic.svcCtx` | 1 | 指向启动期共享的 ServiceContext；组件字段已经说明共享 Manager 与 Redis 关闭所有权，该指针不另管生命周期。 |
| 同文件：`userIDRequest.UserID` | 1 | 紧邻类型说明正数由 HTTP 入口验证；重复字段注释只复述同一限制。 |
| 同文件：`userIDsRequest.UserIDs` | 1 | 类型指向 normalizeUserIDs，数量上限、正数与保序去重原因位于实际步骤。 |
| `redis_store.go`：`releaseLockLua` | 1 | 与下列资产/转换变量共用构建期来源说明，go:embed 给出精确路径；Lua 内说明参数和失败协议，剥离器说明 SHA 边界。各变量没有额外独立策略。 |
| 同文件：`refreshLockLuaAsset/refreshLockLua`、`replaceCollectionAsset/replaceCollectionScript`、`mutateCollectionAsset/mutateCollectionScript` | 6 | 同一资产装载逻辑，保留上述共同说明。 |
| 同文件：`prefixIndexAddAsset/prefixIndexAddScript`、`prefixIndexActivateAsset/prefixIndexActivateLua`、`prefixIndexCommitAsset/prefixIndexCommitLua`、`prefixIndexPrepareAsset/prefixIndexPrepareLua` | 8 | 同一资产装载逻辑；各自顺序、owner 与验信边界已在对应 Lua 步骤说明。 |
| 同文件：`fieldsEmptyRegistryAsset/fieldsEmptyRegistryLua`、`replaceFieldsWithEmptyAsset/replaceFieldsWithEmptyLua`、`deleteHashFieldsAsset/deleteHashFieldsLua` | 6 | 同一资产装载逻辑；类型预检、过期时间和清理顺序在对应 Lua 内说明。 |
| 同文件：`acquireRefreshLockAsset/acquireRefreshLockLua`、`replaceWithMarkerAsset/replaceWithMarkerLua`、`guardedMutationAsset/guardedMutationLua`、`readCollectionLimitedAsset/readCollectionLimitedLua` | 8 | 同一资产装载逻辑；重入、marker 写删、guard 和读取上限在执行步骤说明。 |

### 非源码文件及发布边界

仓库没有项目自有 YAML、SQL 初始化或数据库 Model。80 个跟踪文件之外仅发现本轮开始前已有的 `.idea/` 元数据：`.gitignore` 是 JetBrains 工作状态忽略规则，`go.imports.xml` 是 GoLand 导入偏好，`modules.xml`、`table-cache.iml` 是 IDE 模块标记，`vcs.xml` 是 IDE Git 映射。五份均不参与 Go 构建或发布，保持原样且未暂存。

本轮没有新增数据库迁移、回填、缓存清理或补偿任务。正文注释改变的 Lua 由当前编译产物按新 SHA 正常加载，无需 SCRIPT FLUSH；Key、值和 TTL 无迁移。发布仍按现有进程替换流程执行，本次没有发布或重启业务服务。

如果部署版本尚未包含前轮 ready 角色修复，仍须执行 README“前缀索引”对应的停旧写入者、权威全量预热及验信步骤；本轮注释整理不取消尚未执行的发布义务。分片升级、回滚和关闭后重开索引分别遵循原有段落，不扩大为无条件清理 namespace。

### 当前逐文件语义账本

下表恰好覆盖本轮 80 个跟踪文件，逐行记录全文阅读的职责和修改/保留依据。最终测试范围统一以 T14/R14 为准，分区定向结果不替代最终快照验证。

| 文件 | 语义检查及处理依据 | 本轮结果 |
| --- | --- | --- |
| `BENCHMARKS.md` | 读取所有历史基准的规模、计时、分配及真实 Redis 吞吐口径；保留原数据、命令和未测限制；本轮仅注释整理，不运行基准或宣称性能变化。 | 保留 |
| `LICENSE` | 全文核对 MIT 许可、权利主体与再分发条件；保留许可原文，授权内容与本轮维护优化无关。 | 保留 |
| `README.md` | 全文核对构造、读穿、刷新、TTL、空结果、Hash 字段、前缀索引、拓扑、指标及发布步骤；新增一段维护约定：原因紧贴分支或步骤，方法头保留调用契约；保留现有 ready 升级及重建义务，不改 API 或运维协议。 | 修改文档 |
| `REVIEW.md` | 重读当前第十三轮结果与账本，核对历史折叠边界；历史正文仅保留并检查结构；更新本轮 80 文件语义账本和最终候选证据；第十三轮及更早记录按原文折叠，不拿历史验证替代本轮结果。 | 修改文档 |
| `admin_response.go` | 批量读穿明细→汇总纠正→管理 JSON；首项失败、批次错误和空数组；把过期汇总重算及逐项失败优先级分别贴到分支，方法头保留安全展示契约；执行 token 与 JSON 标签不变。 | 修改注释，执行 token 不变 |
| `admin_response_test.go` | 全文核对混合命中/空值/失败、摘要过期、nil 切片与错误序列化；保留公开 JSON 和内部错误隔离断言；注释已对应单个契约，无需补数量。 | 保留 |
| `example/admin_integration/main.go` | 完整装配→连接验证→缓存构造→预热/路由/关闭；ID 校验、拓扑发现、TLS、HTTP 错误响应；将全量快照、初始化释放、种子关闭、SHARDS 回退、JSON 限制和去重顺序说明移近步骤；明确共享 Manager，公开类型及执行 token 不变。 | 修改注释，执行 token 不变 |
| `example/admin_integration/main_test.go` | 全文核对 HTTP 路由、构造失败、请求边界、取消、预热与 SHARDS/SLOTS/TLS 地址矩阵；保留端到端请求响应和拓扑顺序断言；多个处理入口参数及错误语义不同，不合并为模板分发。 | 保留 |
| `example/admin_integration/redis_deadline_test.go` | 真实 socket 接收 GET 后停响应→请求 deadline→返回与关闭；将服务端等待和收到请求后才计时的理由贴到实际步骤，避免将建连失败误当读期限验证；屏障和断言不变。 | 修改注释，执行 token 不变 |
| `go.mod` | 核对 module、Go/toolchain 和每项直接/间接依赖用途；保留 Go 1.26/toolchain 1.26.8，无新增依赖或顺带升级；工具只在仓库外运行。 | 保留 |
| `go.sum` | 全文核对依赖校验和及与基线字节一致性；保留校验清单；通过模块校验验证下载内容，本轮不执行无关 tidy。 | 保留 |
| `lock_guard_test.go` | 全文复核真实 owner 获取、失败中止和 Cleanup 释放；把独立 context 的原因放到释放调用旁；保留 helper 作为所有 guard 测试的实际装配入口，Go token 不变。 | 修改注释，执行 token 不变 |
| `manager.go` | 检查 NewManager→读穿/主动刷新/批量→锁、代际、Store 提交、回读和指标；将串行/首错取消、索引撤信、空结果清理、失锁分类、复用发布预算、同槽与退避说明贴到对应步骤并压缩重复方法头；全部执行 token 保留。 | 修改注释，执行 token 不变 |
| `manager_concurrency.go` | 检查 loadEntries 排队→槽位→Loader→迟到结果分支；方法头只保留共享预算，槽位释放处注明不响应取消的 Loader 仍计入并发，取消复核与迟到拒写各压一句；保留超时和原错误返回。 | 修改注释，执行 token 不变 |
| `manager_config.go` | 检查构造/目标/Entry/单次覆盖配置校验与 normalizeTarget；保留 TTL 溢出、毫秒下限、等待除法和半代际窗口注释，均紧贴校验或单一契约；未改默认值、错误、范围和注册顺序。 | 保留 |
| `manager_fields.go` | 检查 fields 归一化/签名→读取能力→完整字段回源→增量提交→负缓存；将覆盖 flight 隔离、前缀根拒绝、可选 registry 和增量保留其它字段说明移到对应分支；签名、字段范围和 TTL 保留。 | 修改注释，执行 token 不变 |
| `manager_fields_performance_test.go` | 检查缺字段/多字段优先序、输入所有权断言和 1/32/1000 字段基准；方法头聚焦错误优先序，输入不得改写说明移到实际断言；用例与基准执行体保留。 | 修改注释，执行 token 不变 |
| `manager_guard_regression_test.go` | 检查真实 RefreshByKey 复核后失锁、Store 各类型写删/marker 拒绝、拓扑、锁名、字段和空集合边界；将无 TOCTOU 的概括改为本用例实际证明的复核后失锁拒写；未改故障屏障与断言。 | 修改注释，执行 token 不变 |
| `manager_input_ownership_test.go` | 检查取消后策略变量复用与固定/前缀空 Hash key 类型回归，追到 loaderSlots、后台结束通知、旧值/TTL/占位断言；已有注释贴近单 P 调度和输入复用步骤且不堆叠，全部保留。 | 保留 |
| `manager_loader_cancellation_test.go` | 检查回源前取消与目标/单次覆盖/IgnoreCancel 的迟到成功、空值、具体错误路径，核对后续请求复用槽位/锁；注释已说明真实 deadline 屏障和首次取消注入，保持原用例。 | 保留 |
| `manager_lock_cause_test.go` | 检查刷新/删除首次变更阻塞→租约过期→新 owner→续期取消→根因与旧数据断言；注释准确区分具体 Store 错误、调用方取消和后台锁清理，保留原故障模型。 | 保留 |
| `manager_lookup_performance_test.go` | 检查公开 GetOrRefresh 的成员/固定/前缀根 KeyParts 与四种命中基准；空段、非 nil 空切片、独立参数发布和复用 Dest 注释对应真实断言，保留文件。 | 保留 |
| `manager_performance_test.go` | 检查批量慢项不中断、并发峰值、结果顺序、IgnoreCancel 后续项和固定 key 索引基准；将无写入测试替身边界移到嵌入字段，删除类型顶部重复说明；调度和基准规模保留。 | 修改注释，执行 token 不变 |
| `manager_redis_benchmark_test.go` | 检查 single/cluster 真实 Redis 1000 请求、独立 Dest、32 并发、marker 开关和有界清理；现有注释区分网络与调度成本并贴近建模步骤，保留命令入口及清理。 | 保留 |
| `manager_reuse_regression_test.go` | 检查初读 miss→完成代际/业务值复用屏障→DeleteByPrefix→新 waiter 观察旧 owner→禁止旧证据发布；已有注释定位跨删除窗口与完成通知，保留真实读写和二次 Loader 断言。 | 保留 |
| `manager_runtime_regression_test.go` | 检查 typed nil Store/client 构造拒绝、IgnoreCancel 不重试 Loader 自取消、scheduled/requested 分别申请锁；测试替身仅承担构造拒绝与锁申请观测，保留公开契约和原用例。 | 保留 |
| `manager_state.go` | 检查全前缀/单成员快照采样、整批条目校验、字段/整 key 空值、空集合转换、替换与删除 pattern；副本所有权说明移到分配处、重复 key 说明移到拒绝处、空集合顺序移到合并处，保留提交顺序。 | 修改注释，执行 token 不变 |
| `manager_state_regression_test.go` | 检查全部代际/索引角色隔离、旧 ready 预热、索引过期删除量、并发快照、singleflight 取消/覆盖、Hash registry、配置和复用登记回归；屏障与故障说明已跟随对应步骤，保留 2441 行用例及 fixture。 | 保留 |
| `manager_test.go` | 检查全部公开刷新/读取/删除/批量入口、命名空间、TTL、marker、指标/日志、Store 原子写、锁和测试替身；压缩默认前缀方法头/变量解释并将等待基准说明限定为实测范围；测试执行体保留。 | 修改注释，执行 token 不变 |
| `production_safety_regression_test.go` | 全文复核稳态 1 次 I/O、字段上限预检、错类型、装饰 Read、快速 owner 窗口、总预算、拓扑拒绝、代际丢失和负缓存重叠；纠正“owner 轮换”为持续竞争失败，替换模板注释，补并发峰值与放行顺序原因；测试输入和断言不变。 | 修改注释，执行 token 不变 |
| `prometheus_labels_test.go` | 全文核对三种 Counter、两种 Histogram 的非法 UTF-8 标签及后续正常记录；保留真实 Registry/Gather 和不 panic 的边界；指标记录失败只丢该样本，不中断缓存调用。 | 保留 |
| `prometheus_metrics.go` | 构造注册→重复 collector 复用→标签/桶兼容→记录/Gather；负数、非法标签和部分注册失败；拆开桶拷贝、非法样本丢弃、计数口径和共享 Registry 不回滚原因；修正“已有序列”为指标向量，保留注册及返回行为。 | 修改注释，执行 token 不变 |
| `prometheus_metrics_test.go` | 全文核对 Manager 指标、样本计数、标签维度、重复注册与错误类型；保留 Collector 的实际输出断言及未将业务 key 作为 label 的边界；测试体不改。 | 保留 |
| `prometheus_options_test.go` | 全文核对 Option 输入切片、多次应用、构造后修改与并发独立桶；保留数据所有权与并发证据；现有注释解释拷贝阶段，未补标识符翻译。 | 保留 |
| `prometheus_registration_test.go` | 全文核对类型冲突、标签顺序/缺失/Curry、桶兼容与部分注册保留；保留通过真实 Registry 与 Gather 验证失败不回滚的测试；不简化为仅检查错误的用例。 | 保留 |
| `redis_cluster_integration_test.go` | 全文复核配置来源、skip 条件、单机/Cluster 公开入口、分片清理、SHARDS/SLOTS 回退、地址映射和主从排序；删字段名称复述，把摘要分片清理与协议回退原因移到步骤旁；保留真实环境装配和有界清理职责，Go token 不变。 | 修改注释，执行 token 不变 |
| `redis_collection_performance_test.go` | 全文复核 memory/single/cluster 选择、256 参数批界、5000 成员、空覆盖、PERSIST、增量保留、失效 owner 和基准计时范围；已有就近注释对应边界，保留文件不改，无新增性能结论。 | 保留 |
| `redis_fields_batch_test.go` | 全文复核 255/256/257/10000 字段、失锁先拒、剩余字段与业务 TTL、输入切片所有权、旧组合 score 及 registry 最晚 TTL；现有注释已在 fixture 与断言旁说明原因，保留不改。 | 保留 |
| `redis_fields_empty.go` | 全文复核 DeleteHashFields/ReplaceFieldsWithEmpty/HasFieldsEmpty 的参数清理、别名拒绝、字段上限、TTL、guard、同槽及失锁错误归一；把输入复制和毫秒精度原因放近步骤，缩短方法头；key、TTL、owner 和 Lua 参数布局不变。 | 修改注释，执行 token 不变 |
| `redis_fields_guard_regression_test.go` | 全文复核业务/registry 空白别名拒绝、空 key 不误建 ZSet、正向回填后字段删除清 registry 及其余字段 TTL；现有注释已定位到回填步骤，保留不改。 | 保留 |
| `redis_guard.go` | 本轮全文重读基线 349 行；ApplyMutation/ReplacePrefix/DeletePatternGuarded → guard 清理、锁重叠预检、Lua Pipeline、拓扑判断；将单锁复用、排序识别冲突、原字节锁比较、EVAL/SHA 顺序、Cluster/Ring 区分移到条件旁，DeletePatternGuarded 最终委托前补回失败返回已确认删除量且不回滚前批的约定；保留输入复制、错误归一化、同槽校验和分批重放，分别保护调用方输入、业务错误、Cluster 原子边界和 NOSCRIPT 恢复。 | 修改注释，执行 token 不变 |
| `redis_guard_pipeline_test.go` | 本轮全文重读基线 150 行；ReplacePrefix → guarded_write_batch → EVAL/EVALSHA 和错误元信息断言；保留现有注释，已就近解释旧租约到期后新 owner 接管；三个测试分别核对首条原文、拒绝增量快照、失锁不写及 FailedKeys，Hook 透传是 go-redis 接口所需。 | 保留 |
| `redis_lua.go` | 全文复核 BOM、首部空白、行注释、首条语句及 TrimLeft 对正文前换行的裁剪；方法头准确描述保留正文注释参与 SHA，停止扫描原因放进分支；剥离算法及资产初始化行为不变。 | 修改注释，执行 token 不变 |
| `redis_lua_test.go` | 全文复核完整文本比较的 BOM/CRLF/无头部/正文 -- 用例及 UNLINK 先于 RENAME 的大集合释放检查；现有短注释直接说明断言保护的边界，保留不改且不补实现镜像测试。 | 保留 |
| `redis_prefix_index.go` | 本轮全文重读基线 861 行；ApplyMutation/ReplacePrefix/DeletePrefixIndexKeys → 分组登记、位图、分片哨兵、清理、重建、manifest；将先写后删、空分组、恢复哨兵→重新登记→提交后验信、保留旧成员、扫描末尾验哨兵及确认删除量说明移到对应步骤；保留 64 分片、8 并发、64 命令、TTL、key 布局和有真值专测的 prefixIndexBatchRequiresSentinel。 | 修改注释，执行 token 不变 |
| `redis_prefix_index_binary_key_test.go` | 本轮全文重读基线 194 行；ReplacePrefix/ApplyMutation → 二进制业务 key、保留哨兵值预检 → 零 I/O 与完整 Redis 状态断言；保留独立实例、精确 NUL 哨兵及其它 NUL 成员的就近说明，不能用 keyspace 真 key 套用索引内部哨兵过滤规则。 | 保留 |
| `redis_prefix_index_concurrency_test.go` | 本轮全文重读基线 295 行；DeletePrefixIndexKeys/Manager.DeleteByPrefix/ReplacePrefix → ZSCAN 前剪枝交错；ApplyMutation → 激活后租约失效 → 新 owner 重建；保留各暂停点的时间、锁域及尾部验信说明，Hook CAS 保证一次交错并继续真实 Redis 命令。 | 保留 |
| `redis_prefix_index_guard_test.go` | 本轮全文重读基线 251 行；ApplyMutation → 空登记或实际登记预检 → I/O 计数、业务值、manifest/位图/成员快照；保留 TTL 先于缺 guard、无索引跨槽批写、共同锁覆盖登记替换删除的具体说明，零 I/O 与状态快照分别检查入口拒绝和无副作用。 | 保留 |
| `redis_prefix_index_isolation_test.go` | 本轮全文重读基线 228 行；ReplacePrefix/DeletePrefixIndexKeys → 尾冒号 index 隔离、manifest/active/shard 角色冲突、旧布局拒绝、全 64 子 key 唯一性；保留原说明，明确旧布局不在线迁移且修复 active 与 WRONGTYPE 分片的结果不同。 | 保留 |
| `redis_prefix_index_performance_test.go` | 本轮全文重读基线 78 行；BenchmarkRedisPrefixIndexGroups → Pipeline Hook → 参数组装与 Cluster 本地同槽检查；BenchmarkCleanLockGuards → 单锁复用/双锁复制排序；删除 DialHook/ProcessHook 透传套话，纠正将单锁也概括为复制排序的头注释，保留隔离网络成本和固定输入规模说明。 | 修改注释，执行 token 不变 |
| `redis_prefix_index_pipeline_regression_test.go` | 本轮全文重读基线 210 行；分片 300 成员跨批写入 → 首批 UNLINK 淘汰 → 缺哨兵重放；64 命令上限 → 第二 Pipeline 哨兵参数；删除四条透传套话，将观察 Hook 的说明聚焦拆批后仍需哨兵，保留真实分段执行、原子计数和脚本参数索引协议。 | 修改注释，执行 token 不变 |
| `redis_prefix_index_retention_test.go` | 本轮全文重读基线 358 行；Manager.RefreshByKey/DeleteByPrefix 与 ReplacePrefix → 延迟提交、在线剪枝、1000 项积压、prepare/commit 过期；保留时间推进附近的 150/210/310ms 原因及恢复动作说明，专门区分业务值无 TTL、manifest/ready 仍有效与安全重建窗口。 | 保留 |
| `redis_prefix_pattern_test.go` | 本轮全文重读基线 84 行；RedisPrefixPattern/EscapeRedisGlobLiteral → 字节转义；Manager.DeleteByPrefix → 真实 single/cluster 二进制前缀删除；保留非法 UTF-8 与 Unicode 替换字符隔离说明，以及 miniredis regexp 不能验证该边界的明确依据。 | 保留 |
| `redis_pruning_regression_test.go` | 本轮全文重读基线 62 行；HasFieldsEmpty 和 writePrefixIndexGroups → 1000 个过期成员 → 每次 256 项剪枝后剩 745；保留两条测试职责注释，前者保存 future 成员、后者保存哨兵，不能合并为只覆盖一个 Lua 的用例。 | 保留 |
| `redis_scan_raw_key_test.go` | 本轮全文重读基线 283 行；DeletePatternGuarded/ReplacePrefix/ApplyMutation → 物理空白/空 key 与公开 trim 输入；scanDeletionHook → 第二页、第二次删除前、删除后丢回复；保留就近说明，断言精确剩余值、owner 和已确认删除数，独立实例上的全库模式不接触共享 Redis。 | 保留 |
| `redis_scripts/acquire_refresh_lock.lua` | 全文复核 TTL/owner 校验、SET NX、读取竞争 owner、相同 owner 续期及返回形状；将响应丢失后的同 owner 重试原因从头部移到续期分支；非注释行逐字节相同，执行 SHA 改变。 | 修改注释，执行 token 不变 |
| `redis_scripts/delete_hash_fields.lua` | 全文复核全部 owner、Hash 类型与字段预检、256 参数 HDEL 和清空 registry 的先后；在 TYPE 前补“先全量预检避免部分删除”，保留重叠组合整体失效原因；非注释行相同，执行 SHA 改变。 | 修改注释，执行 token 不变 |
| `redis_scripts/fields_empty_registry.lua` | 全文复核 Redis TIME、score 边界、最晚组合、整 key 释放、256 成员渐进剪枝及 PEXPIREAT；把时钟偏差、清理上限和全过期释放原因移至步骤旁；非注释行相同，执行 SHA 改变。 | 修改注释，执行 token 不变 |
| `redis_scripts/guarded_mutation.lua` | 全文复核 owner、写标志、类型/配对/分数预检、临时 key、覆盖/增量/空集合、每批 TTL、换名和最终删除；就近说明 Lua 不回滚、旧值保留、异步释放和写后删除；参数、owner、TTL 与副作用顺序不变，执行 SHA 改变。 | 修改注释，执行 token 不变 |
| `redis_scripts/mutate_collection.lua` | 全文复核 Hash/Set/ZSet 输入、分数预检、256 参数配对、每批 TTL 和空增量 PERSIST；在预检与最终 TTL 调用旁说明部分增量及空输入边界；非注释行相同，执行 SHA 改变。 | 修改注释，执行 token 不变 |
| `redis_scripts/prefix_index_activate.lua` | 本轮全文重读基线 49 行；activatePrefixIndexShards → owner 校验 → 位图类型/长度检查 → SETBIT 旧位返回；头部保留 KEYS/ARGV 与旧 bit 返回协议，将丢失或损坏位图撤销 manifest 的原因放到判断前、先激活再写成员放到循环前；Lua 代码行不变，执行字节及 SHA 已变化。 | 修改注释，执行 token 不变 |
| `redis_scripts/prefix_index_add.lua` | 本轮全文重读基线 54 行；writePrefixIndexGroups → owner/哨兵校验 → Redis TIME → ZADD → 最多 256 项剪枝 → TTL；头部保留 KEYS/ARGV、返回与错误协议，将登记时间不等于业务到期和固定大 score 的原因分别移到 TIME/哨兵构造旁；在线剪枝撤哨兵再受控重放顺序不变，执行字节及 SHA 已变化。 | 修改注释，执行 token 不变 |
| `redis_scripts/prefix_index_commit.lua` | 本轮全文重读基线 41 行；commitPrefixIndex → owner 校验 → manifest 参数与位图检查 → PEXPIRE/SET PX；头部保留 KEYS/ARGV 与 0/1/error 协议，将超过八字节的角色隔离原因移到参数判断前、Go 仍须验哨兵的边界移到成功返回前；Lua 代码行不变，执行字节及 SHA 已变化。 | 修改注释，执行 token 不变 |
| `redis_scripts/prefix_index_prepare.lua` | 本轮全文重读基线 40 行；rebuildPrefixIndexAfterCleanup → preparePrefixIndexRebuild → owner 校验 → 位图检查 → 必要时撤 manifest 并初始化；头部保留 KEYS/ARGV 与 0/1/error 协议，将全量对账后才允许重置、不能宣布在线索引可信放到重置条件前；Lua 代码行不变，执行字节及 SHA 已变化。 | 修改注释，执行 token 不变 |
| `redis_scripts/read_collection_limited.lua` | 全文复核可选代际、成员数量、miss/too_large/hit 三态及各类型返回形状；把原子计数取值防止并发增长绕过上限的原因移到超限分支；非注释行相同，执行 SHA 改变。 | 修改注释，执行 token 不变 |
| `redis_scripts/refresh_lock.lua` | 全文复核 owner 相等才 PEXPIRE、失锁返回 0；仅一个判断与一个副作用，头部已是单句调用契约，无需再拆重复注释，文件与执行 SHA 不变。 | 保留 |
| `redis_scripts/release_lock.lua` | 全文复核 owner 相等才 DEL、失锁返回 0；头部一句说明过期 owner 不释放后来者的锁，已覆盖唯一并发边界，文件与执行 SHA 不变。 | 保留 |
| `redis_scripts/replace_collection.lua` | 全文复核全参数预检、同槽临时集合、配对批次、60 秒回收、空覆盖、最终业务 TTL 与 UNLINK/RENAME/PERSIST；把构建、回收和持久化原因移近实际步骤；非注释行相同，执行 SHA 改变。 | 修改注释，执行 token 不变 |
| `redis_scripts/replace_fields_with_empty.lua` | 全文复核 owner、字段与双 key 类型预检、Redis 到期时间、批量 HDEL、256 过期剪枝、ZADD 和最晚到期；把 TYPE 兼容与 HDEL 前预检拆到各自位置，将 registry 最晚 TTL 原因移至取最大 score；非注释行相同，执行 SHA 改变。 | 修改注释，执行 token 不变 |
| `redis_scripts/replace_with_marker.lua` | 全文复核全部 owner、TTL、marker 不可同时删除、SET 成功后 UNLINK 及批量删除计数；将 owner 的副作用约束从头部移到验证循环；非注释行相同，执行 SHA 改变。 | 修改注释，执行 token 不变 |
| `redis_slot_test.go` | 全文复核含两端空白的原始物理 key、真实 ClusterKeySlot 证明、同槽 guard、字面 glob 和精确清理；已有注释紧贴 fixture/删除调用，保留不改。 | 保留 |
| `redis_store.go` | 全文复核构造配置、ApplyMutation、预检/编码、索引先登记、owner 提交、Pipeline 重试、marker、锁、读取/快照/分页、解码、TTL/抖动及覆盖默认值；将多点方法头拆到预检、代际读取、重试和范围推导处，搜索全部 pipelineCmd 构造确认 key 既含 Entry 目标也含 prefix shard，类型/字段注释按命令归属 key 表述，保留资产组共享说明；14 个 Go 文件 scanner token 比较含隐式分号一致。 | 修改注释，执行 token 不变 |
| `redis_store_regression_test.go` | 全文复核真实 mutation 测试入口、SCAN 清理、marker、锁重入、全批预检、TTL、编码一次、fields registry、索引淘汰/重建/失锁、拓扑、故障 hook 及受限读取；补 SCAN 空轮、miniredis 双时钟和部分提交原因，删拓扑替身字段名复述；输入/断言/调用链不变。 | 修改注释，执行 token 不变 |
| `redis_write_args_test.go` | 全文复核公开写入重试与编码一次、EVAL 键/ARGV 配对、1ms TTL、输入保留、原始物理 key 与 hash tag 碰撞拒绝及基准范围；已有说明对应具体协议或计时边界，保留不改。 | 保留 |
| `redis_write_preflight_test.go` | 全文复核超限集合编码次数/I/O 为零、后项编码失败的错误链、前项未写和旧值未删；fixture 的复杂成员与命令计数证明预检边界，现有注释保留不改。 | 保留 |
| `refresh_response.go` | 刷新明细→汇总→管理状态和失败项；内部错误隔离与空数组；汇总纠正理由贴到 len 分支，头部只保留响应契约；执行 token 与 JSON 标签不变。 | 修改注释，执行 token 不变 |
| `refresh_response_test.go` | 全文核对成功/失败/过期摘要/取消和 nil 结果 JSON；保留与读穿不同的公开响应类型及断言，避免泛化共享结构改变 JSON。 | 保留 |
| `response_performance_test.go` | 全文核对摘要去重、原错误保留、明细纠正状态及响应构造基准；把批次错误不得盖过明细、原错误供调用方日志使用的原因贴到断言；基准体和数据不改，本轮不作提速结论。 | 修改注释，执行 token 不变 |
| `store.go` | 检查 Store 与可选分页/字段/前缀/marker 接口的实现调用及 guards/索引/计数约定；压缩 PrefixIndexMutation 锁域责任，哨兵成员限制移到 Keys 字段；并发、部分成功、同槽和扩展能力契约保留。 | 修改注释，执行 token 不变 |
| `types.go` | 检查公开 Target/Entry/Options/Lookup/Batch JSON 与 Manager 消费路径；将失败项不计命中/Refreshed 的原因贴到错误分支，空数组说明单列，管理展示转换注明不暴露 Loader；字段和 JSON 标签保留。 | 修改注释，执行 token 不变 |

<details>
<summary>前十三轮审查记录（历史快照，原文保留）</summary>

# 逐文件语义审查

## 第十三轮范围与结果

2026-09-09 重新检查 table-cache 的全部 80 个跟踪文件：16 个非测试 Go、43 个测试 Go、15 个 Lua、模块清单及文档。源码、测试和使用文档按文件重新阅读，沿公开入口核对最终响应和 Redis 副作用；REVIEW 历史部分保留原文，仅检查记录边界，不用旧结论替代本轮证据。本轮未读取、修改或验证消费者项目。

本轮修改 15 个既有文件，以减少重复流程、说明并发与失败边界为主，未发现新的已确认代码缺陷。公开 API/JSON、业务及内部 Redis Key、TTL、错误与锁协议保持本轮起点行为；15 份 Lua 的实际执行字节也已对照。本轮结果仅证明下述检查范围，没有消费者部署验收或所有故障模型的保证。

### 改动及调用依据

| 入口与文件 | 处理与保留的边界 | 验证 |
| --- | --- | --- |
| `manager.go`：刷新、读穿 → `refreshTarget → waitRebuilt` | 共用完成标记读取分支，仍先读锁、更新 owner、再读结果；锁释放后只接受最后观察到的非空 owner。读取错误优先级、持锁空 owner、等待次数、退避和 Redis 往返数不变。 | `manager_state_regression_test.go` 新增 13 个状态子例，核对 owner 轮换、释放、缺失标记、读取错误与共享关闭；现有公开入口并发测试由 T13/R13 重跑。 |
| `manager.go`：六种元信息角色 → `tablecacheMetaKey` | 删除角色方法中重复的 trim/unknown 规则，集中使用原有 key 生成入口；保留语义角色名、固定字符串及 hash tag 规则。 | 同槽及 key 布局回归通过；没有新的协议迁移步骤。 |
| `redis_guard.go`、`redis_prefix_index.go`：`DeletePatternGuarded → deletePatternsExceptGuarded → runGuardedMutation` | 单模式删除复用现有 SCAN 循环；入口的校验、空模式、COUNT 顺序不变。逐页保留原始物理 key，每批原子校验 owner；报错前合并本轮确认量，只有整轮无候选才结束。 | `redis_scan_raw_key_test.go` 新增成功、SCAN 失败、删除前失败、执行后丢回复四个子例，同时检查确认量、真实剩余 key 和锁。修改前后行为一致，不计为新修复的计数缺陷。 |
| `redis_guard.go`、`redis_prefix_index.go`：Hash 参数与索引分组 | 用 `slices.Sorted(maps.Keys(...))` 表达既有排序；补清分片次序、空位图/manifest 的区别、主节点计数并发及 keep 输入所有权。 | 原参数及跨 Pipeline 测试通过；排序方向、批量上限、Lua 参数与索引生命周期不变。 |
| `redis_store.go`：`ApplyMutation → prepareWriteEntries → prepareWriteEntry` | 集合分支共用预检错误出口；String 分支仍保留原返回约定。正 TTL 的毫秒下界改为 `max`，非正值仍为 0；编码次数、一次抖动采样及全批预检不变。 | `redis_write_preflight_test.go` 新增四种集合编码失败回归：错误原因可匹配、全部 Redis 命令为 0、前项未写且旧值未删。T13/R13 重跑 TTL 与编码边界。 |
| `redis_lua.go`、`redis_lua_test.go`：embed 资产 → 脚本加载 | 逐行迭代记录原始字节偏移，代替全量拆行再拼正文；保留 BOM、无头说明时空白及正文首部 CR/LF 规则，补充固定边界向量。 | 28,561 个组合输入和 15 个资产与基线输出逐字节一致；EVAL/Script SHA 不变。 |
| `prometheus_metrics.go`：构造注册 → 记录方法 | 注册 helper 平铺错误分支；补清本地 flight、全量对账清理和 Loader 条目计数口径。重复注册仍复用原 collector，拒绝类型、标签位置及 Curry 不兼容。 | 实际 registry/Gather、重复构造和非法标签测试通过；保留显式注册顺序及首错停止，不引入通用注册描述表。 |
| `admin_response.go`、`refresh_response.go` | 相邻重复说明合并为明细纠正过期汇总的单条注释；保留不同公开响应类型、nil/空数组及错误不进入 JSON 的边界。 | 响应运行逻辑无差异；JSON、摘要和空值回归通过。 |
| `example/admin_integration/main.go`：拓扑地址选择 | 用 `cmp.Or` 表达 endpoint → hostname → IP 的首个非空地址；已有端口保留，无端口才按传输配置补齐。 | 示例地址矩阵、TLS 端口及网络读取期限测试通过；HTTP 路由及请求响应不变。 |
| `README.md`、`REVIEW.md` | 指标说明对齐实际计数；末尾维护摘要引用前文对应协议流程，消除 ready 角色升级与分片迁移清理步骤的混淆；更新当前逐文件账本。 | 对照真实注册、指标调用、ready 派生及维护段落；历史记录折叠保留。 |

没有新增生产目录、接口、结构体、状态、helper 或依赖。新增 `scanDeletionHook` 只隔离一个测试的 SCAN 页与回复故障点，接口透传方法为 go-redis Hook 所需；其它回归复用已有夹具。保留 Store 可选能力、同槽/guard 双重校验、集合分批、受控重试及示例业务适配层，各自仍承担外部依赖或具体协议职责，不能按当前业务调用数量删掉。未运行性能基准，不以源码行数或临时对象变化宣称吞吐提升。

### 诊断分类

| 正常逻辑缺陷 | 极端运行条件 | 验证环境阻塞 |
| --- | --- | --- |
| 未发现新的已确认代码缺陷。普通 owner 轮换、合法 TTL、调用取消、集合编码失败和读取错误均核对受控返回；新回归约束重构等价，不作为缺陷红绿证据。另修正文档问题：README 末尾笼统要求旧 namespace 清理，与前文仅 ready 角色升级的预热步骤冲突；统一摘要引用后不会新增清理要求。 | **已测试边界内代码处理符合预期，未确认新的韧性缺陷。** 执行后丢回复注入时，已删除但未确认的当前批次不计数，返回原错误；前面已确认批次保留。既有真实 socket 测试在 Redis 收到 GET 后停响应，验证读期限和资源释放；部分 Pipeline 故障检查受控错误、ready 撤销和增量不重放。未演练整套服务中断、哨兵切主或真实 Cluster 故障切换。 | 分区初次 miniredis 因沙箱禁止监听而未到达业务断言，授权隔离监听后通过；部分初稿审计命令参数错误修正后执行。首次漏洞检查在获取工具前遇到模块镜像 504，切换进程级官方 GOPROXY 后完成；未修改项目或系统代理配置。分区定向测试的真实 Redis 跳过已由最终 T13/R13 补足，当前无剩余验证阻塞。 |

### 最后一次源码修改后的验证

执行目录 `/Users/a0000/dnmp/www/table-cache`，环境 `GOWORK=off GOTOOLCHAIN=go1.26.8 GOCACHE=/private/tmp/tablecache-go-build`。INFO 实测单节点 Redis 8.2.2、Cluster 8.2.7；仓库外启动器注入本地连接信息，测试仅清理自己的隔离 key，未停止或清空用户 Redis。

| 标记 | 命令与范围 | 结果 |
| --- | --- | --- |
| T13 | `go test -json -count=1 -timeout=180s ./...`，库与示例，含真实单节点/Cluster | 979 项测试及子测试通过，0 失败、0 跳过；库 13.895s，示例 2.487s。 |
| R13 | `go test -race -shuffle=2026090913 -json -count=1 -timeout=180s ./...`，相同范围 | 979 项通过，0 失败、0 跳过，无竞态报告；库 19.689s，示例 5.154s。 |
| 静态与模块 | `go vet ./...`、`go build ./...`、`gofmt -l .`、`go mod verify` | 均退出 0；格式列表为空，all modules verified；go.mod/go.sum 与本轮起点字节一致。 |
| API | Go AST 对比本轮基线和最终非测试源码的导出声明、类型、字段与签名 | 库 209 项、示例 21 项一致；行为与 Redis 副作用另由调用链和回归核对。 |
| Lua | 仓库外对照程序提取基线/候选实际剥离函数，检查 13 种片段的四段组合及所有资产 | 28,561 个组合输入、15 份资产输出字节及 SHA1 一致；资产文件本身未修改。 |
| 已知漏洞 | `GOPROXY=https://proxy.golang.org go run golang.org/x/vuln/cmd/govulncheck@v1.7.0 -json ./...` | 退出 0，符号级源码扫描 0 条 finding；数据库时间 2026-09-02T19:12:04Z，工具未加入项目依赖。 |
| 注释 | 非测试 Go AST 中文注释扫描及逐文件语义审查 | 扫描退出 1，38 条结构提示，逐项处理依据见下文；不是“零提示”结论。 |
| 交付检查 | `git diff --check`、`git diff --cached --check`，跟踪清单/账本/索引/源码哈希核对 | 两项 diff 检查退出 0；80 文件账本无遗漏或重复。本轮 15 文件已暂存，合计 70 个既有及本轮暂存路径，无未暂存跟踪文件，非本轮索引条目保持原样。 |

76 个 Go/Lua/模块文件按相对路径排序，以 `路径 + NUL + 内容 + NUL` 计算的最终 SHA-256：`6871eb769fe92cd6c9d1adc10df0cb0f1b6cff7cdae4f208cb0218b809283c02`。T13/R13、静态检查和漏洞扫描均针对该快照；之后仅更新审查记录。临时命令、JSON 日志、候选和逐文件哈希位于 `/private/tmp/tablecache-r13-wl2pe_35`，不纳入交付仓库。

### 注释与非源码文件边界

AST 的 38 条提示分别为 Lua 资产及执行变量 29 条、`pipelineCmd` 字段 2 条、示例数据/装配/请求字段 7 条。Lua 资产块说明构建来源与剥离原因，脚本登记及 Lua 头部就近说明 owner、KEYS/ARGV、批次和失败；`pipelineCmd` 类型说明命令与失败 key 的对应关系；示例类型说明数据来源、资源归属或入口校验。按用户要求保留共享逻辑块说明，不给每个标识符重复添加名称翻译。新改的等待、删除计数、编码预检、指标及地址选择已补就近原因和边界。

仓库没有项目自有 YAML、SQL 初始化或数据库 Model。未跟踪 `.idea/` 是本轮开始前已有的 JetBrains 元数据，不进入源码和发布范围：

| 本地文件 | 所有者及排除依据 |
| --- | --- |
| `.idea/.gitignore` | JetBrains 私有工作状态及数据源忽略规则，保持原样。 |
| `.idea/go.imports.xml` | GoLand 导入路径偏好，非构建依赖。 |
| `.idea/modules.xml` | JetBrains 模块位置，非 Go module 配置。 |
| `.idea/vcs.xml` | IDE Git 映射，非项目运行配置。 |
| `.idea/table-cache.iml` | IDE 模块与 SDK 标记，非发布资产。 |

### 数据与发布

本轮没有新增数据库迁移、回填、缓存清理、脚本缓存清理或补偿任务。发布本轮编译产物按现有进程替换流程执行；本次未发布或重启业务服务。

如果部署版本尚未包含前轮 ready 角色修复，仍须执行 README“前缀索引”中该升级的停旧写入者、权威全量预热和验信步骤；本轮等价重构不取消此前尚未执行的发布义务。分片协议升级、回滚和关闭后重新开启索引分别按对应段落执行，不统一扩大为无条件清理整个 namespace。

### 当前逐文件语义账本

下表恰好覆盖本轮 80 个跟踪文件。每行记录实际读过的职责和修改/保留原因；最终可执行测试范围统一采用 T13/R13，分区定向日志不是最终快照的替代证据。

| 文件 | 入口、状态或协议检查 | 修改或保留依据 |
| --- | --- | --- |
| `BENCHMARKS.md` | 读取各轮规模、命令、分配与真实 Redis 吞吐口径，区分历史快照和部署负载 | 保留原始数据与未测限制；本轮未跑基准，不将简化分支或减少临时切片宣称为吞吐提升。 |
| `LICENSE` | 许可全文、权利主体和再分发条件 | 保留 MIT 授权原文，不为代码优化变更项目授权。 |
| `README.md` | 公开构造、类型、TTL、空结果、单 key/批次/前缀、局部 Hash、拓扑限制、指标、维护和上线步骤 | 修正刷新指标的本地 flight 口径；末尾维护摘要改为引用前文各协议流程，消除“ready 角色升级也须先清整个 namespace”的冲突。未新增维护动作。 |
| `REVIEW.md` | 当前结论、源码快照、三类诊断、逐文件覆盖与历史记录边界 | 写入本轮 80 文件账本及最终验证；旧轮次记录按原文折叠保留，不将历史测试或缺陷重复计入本轮。历史长记录只核对结构与边界，不声称逐句重审旧轮内容。 |
| `admin_response.go` | 读穿批量明细→汇总→管理响应，Err 不进入 JSON，空切片保持数组、首条失败摘要 | 合并相邻重复注释，说明传入汇总过期时以明细为准；保留公开便利入口及单遍转换，不抽泛型响应框架。 |
| `admin_response_test.go` | 混合命中/空值/失败、过期汇总、首错信息、取消与空响应序列化 | 保留用户可见 JSON、错误隔离和零值断言，与原始错误对象不外泄契约对应。 |
| `example/admin_integration/main.go` | 启动/关闭、构造选项、路由绑定、预热、读取及批量刷新、Cluster 节点映射、TLS 与 socket deadline | 节点 host 用 cmp.Or 表达 endpoint→hostname→IP 的首个非空顺序，端口/TLS规则不动；保留示例业务适配层及显式错误返回，不合并有不同参数和日志语义的路由。 |
| `example/admin_integration/main_test.go` | 示例构造、路由响应、非法 ID、取消、warmup、Cluster SHARDS/SLOTS地址与 TLS 端口 | 保留 HTTP 可见行为及拓扑地址优先级矩阵；本轮没有改路由、请求响应或鉴权集成边界。 |
| `example/admin_integration/redis_deadline_test.go` | Redis 建连后接收 GET 但不响应，短请求期限触发网络读超时及连接释放 | 保留真实 socket 等待和服务端完成通知；属于局部依赖停响应注入，不推断整体故障切换行为。 |
| `go.mod` | 模块路径、Go/toolchain、直接依赖及测试/指标用途 | 保留 Go 1.26/toolchain 1.26.8 和现有依赖；采用标准库迭代器、cmp、max，无新增依赖或工具入库。 |
| `go.sum` | 与模块清单对应的依赖校验和；本轮前后字节一致性 | 保留全部校验和，不顺带 tidy 或升级依赖；最终由 go mod verify 和符号漏洞扫描核对。 |
| `lock_guard_test.go` | `acquireTestLockGuard` 为 Store/索引测试获取真实 owner；Cleanup 在测试结束后释放，故使用独立 background context；`commitTestPrefixIndex` 同时构造 guard，不是纯转发。 | 保留；多个 Store 索引/marker 测试调用，所属定向测试覆盖获得锁、提交和释放。 |
| `manager.go` | NewManager 注册/校验；公开读取、读穿、刷新、批量、删除；singleflight→获取刷新锁→代际采样→Loader→提交锁→guard写删→完成标记；续期、取消、waiter和指标 | 修改 waitRebuilt：当前 owner 更新后共用完成标记读取，再决定释放重试；保留 GET lock→GET result、空 owner、错误优先级及等待终态。六个元信息角色由现有 tablecacheMetaKey 统一 trim/unknown，保留角色方法、固定字符串和 hash tag 规则。 |
| `manager_concurrency.go` | loadRefreshEntries→loadEntries：排队与 Loader 共用 deadline，取消与槽位同时就绪时二次检查，迟到成功/ErrNotFound 拒绝提交 | 保留并发槽和取消二次检查；它们分别防止排队预算漏算、已取消任务启动、回调返回前释放槽位。没有无职责包装。 |
| `manager_config.go` | NewManager/读穿覆盖→validateConfig、validateTargetConfig、validateEntryConfig、validateLoadThroughOptions、normalizeTarget | 保留 manager/target/entry 三种默认值和错误文本，TTL溢出、前缀代际窗口、显式等待预算逐项有边界；合并会混淆不同层级的继承与校验顺序。 |
| `manager_fields.go` | resolvePhysical→normalizeFields；本地 flight字段签名；readLookupValue→ReadPage；normalizePartialHashEntry；FieldsEmptyStore提交 | 保留长度编码签名、先校验多余字段再查缺字段、独立registry和增量覆盖语义。map反射接受命名字符串key，不能替换为只接收map[string]string的窄接口。 |
| `manager_fields_performance_test.go` | complete/missing/extra/missing+extra字段集及输入切片、map、Overwrite所有权；1/32/1000字段基准 | 保留：测试明确锁定报错优先级和输入不变；基准独立量化校验成本，本轮未执行且不作提速结论。 |
| `manager_guard_regression_test.go` | Lua提交前失锁屏障；普通/集合增量/覆盖/marker/fields旧owner；Ring/未知拓扑；成员范围、空集合类型 | 保留确定性故障替身和专用断言；延迟点在真实Store写入前，不能用仅调用helper的测试替代。旧sort写法未触达，不扩散格式化。 |
| `manager_input_ownership_test.go` | 初读取消后复用ContextPolicy指针；固定/全前缀空Hash的字符串key类型和旧值TTL | 保留单P和完成通知，它们使后台flight消费参数的时序可复现；空map有效类型与非法整数key边界有真实Redis状态断言。 |
| `manager_loader_cancellation_test.go` | 回源前最后一次变更取消；槽位释放；target/override/IgnoreCancel迟到结果及下次成功刷新 | 保留以ctx.Done和ReleaseLock通知确定完成的结构，避免靠sleep推测取消与回源顺序；具体Loader错误仍保持可匹配。 |
| `manager_lock_cause_test.go` | refresh/delete的ApplyMutation取消；真实owner替换；原Store错误、调用方取消和失锁cause | 保留受控等待、原错误链匹配和新owner保留断言，防止把所有Canceled误分类为失锁。 |
| `manager_lookup_performance_test.go` | GetOrRefresh真实miss传递KeyParts的空段、固定key和前缀根；命中读取模式基准 | 保留非nil空切片和readback断言；基准拆分注册配置/marker/override，本轮不修改或运行基准。 |
| `manager_performance_test.go` | 有限worker慢首项、失败项、每项一次、并发峰值、输入顺序；IgnoreCancel批量全处理；固定key注册范围 | 保留channel发布完整结果与atomic领取证据；不把总并发数和Loader槽位上限合并。命中与固定key基准保持原样。 |
| `manager_redis_benchmark_test.go` | single/cluster真实Redis批量命中；连接生命周期、独占Dest、清理key、items/s口径 | 保留基准隔离的TTL和清理预算；本轮未运行网络基准，不声称性能变化。 |
| `manager_reuse_regression_test.go` | 初读miss/复用证据屏障→DeleteByPrefix→旧请求回读→删除后的waiter必须重新回源 | 保留两个证据分支和真正owner竞争点；单纯清完成标记不能覆盖发布窗口。 |
| `manager_runtime_regression_test.go` | typed nil Store/client构造拒绝；IgnoreCancel内部取消不重试；scheduled/requested flight空结果隔离 | 保留typed nil的不可调用替身和独立第二次锁申请证明；这些是公开装配和语义隔离契约，不作为未用代码删除。 |
| `manager_state.go` | prepareRefreshSnapshot短提交锁；整批Entry拷贝/范围/重复key/字段校验；空集合转换；ReplacePrefix和删除pattern | 保留整批预校验、普通条目先于空集合marker、keepKeys取实际落库key及锁/代际不被删的模式。未将normal与empty提交顺序强行统一。 |
| `manager_state_regression_test.go` | 命名空间ready隔离、legacy预热、索引与SCAN计数、代际并发、singleflight取消、空结果、字段registry、配置、复用发布锁 | 新增 TestManagerWaitRebuiltOwnerTransitions 13例：持锁/释放/轮换、合法空owner、未知owner、缺标记、两层读取错误和isolated；复用batchObservedStore，不新增替身类型。原有真实入口并发测试全部保留。 |
| `manager_test.go` | 管理列表JSON、全量/单key/批量、TTL、empty/hit/miss、前缀删除/索引/命名空间、等待owner、fields、上下文与指标/日志；测试替身和基准 | 保留已存在公开入口和同槽key输出断言，聚焦命令实际执行等待、锁分层、key、读穿部分；未全量重排历史测试或重复补注释。 |
| `production_safety_regression_test.go` | 屏障 Store 复现快速 owner、调度/请求隔离；拓扑装饰 Store 检查 Loader 前拒绝；命令 hook 统计批次；还有总预算、代际淘汰、字段负缓存切换。 | 保留具体并发/外部能力替身、公开入口及最终状态断言；不合成需要额外操作模式的通用 mock。 |
| `prometheus_labels_test.go` | Unicode/二进制业务 Index、日志错误隔离、合法标签归集与负样本不传播 panic | 保留业务缓存允许字节与 Prometheus 标签允许编码的边界；记录器静默丢弃无效样本不等于拒绝缓存请求。 |
| `prometheus_metrics.go` | 构造期逐项注册→已有 collector 类型/标签验证→并发记录；负数、非法编码标签及桶所有权 | 注册 helper 改为成功即返回、失败分支平铺；补清 flight、清理完成及 Loader 条目计数。保留显式注册顺序及首错停止；不引入通用注册描述表。默认桶原复制方式保留，避免改变自定义 Option 可见的 nil/空切片语义。 |
| `prometheus_metrics_test.go` | 默认/自定义桶、指标族名称和标签、记录值、重复构造与 registry 错误 | 保留公开记录入口与 Gather 后的实际样本断言；注册重构由这些真实 registry 测试验证。 |
| `prometheus_options_test.go` | Option 创建和构造的两次切片所有权、nil Option、定制默认项、非有限样本 | 保留复制时点及负值拒绝的测试；不能把“未修改输入”简化成只在构造时复制一次。 |
| `prometheus_registration_test.go` | counter/histogram 标签数量、次序、已 Curry collector 以及记录时安全性 | 保留构造期拒绝不兼容注册的路径，不能只依赖 Registry 自带的描述检查。 |
| `redis_cluster_integration_test.go` | 环境变量选择真实单节点/Cluster，CLUSTER SHARDS 按能力回退 SLOTS；地址改写保持 master 在先；清理显式派生 64 个摘要分片并保留其它命名空间。 | 保留真实连接环境、地址重写及精确测试清理；最终 single/Cluster 与清理隔离用例均执行，不扩展为故障切换验证。 |
| `redis_collection_performance_test.go` | `collectionTestClient` 统一 memory/single/cluster fixture，写入矩阵覆盖单双参数 256 批界、空集合、增量保留和 TTL；bench 单独度量写入/反射路径。 | 保留 memory/single/Cluster 的批界、空集合、增量和 TTL 矩阵；最终全仓均执行，benchmark 未运行。 |
| `redis_fields_batch_test.go` | 255/256/257/10000 字段删除与负缓存切换，先检查失效 owner 不产生首批副作用；保留 `keep` 字段、输入顺序和最长组合 TTL。 | 保留实际首批无副作用、keep 字段及组合 TTL 断言；三个拓扑夹具均由最终全仓检查执行。 |
| `redis_fields_empty.go` | `DeleteHashFields` / `ReplaceFieldsWithEmpty` 在字段清理去重后限制数量，拒绝业务/registry/guard 别名，Cluster 要求同槽；`HasFieldsEmpty` 委托服务器时间。 | 保留；三个方法错误及元信息生命周期不同，不合并成操作开关 helper；字段批次、独立 TTL、错误类型和 alias 用例通过。 |
| `redis_fields_guard_regression_test.go` | 公开参数清理后仍拒绝业务/registry 同 key，确认拒绝不改 Hash、TTL 或创建错误类型；正常失效清理旧组合。 | 保留 Hash 内容、TTL、类型与别名拒绝后的状态断言；参数被清理后仍可能重名，不能删除运行时校验。 |
| `redis_guard.go` | `ApplyMutation` / `ReplacePrefix` 经 `prepareGuardedMutation` 或 guarded Pipeline 到 owner 校验 Lua；`DeletePatternGuarded` 是 Manager 的 SCAN 删除能力入口。保留 validate → trim → 空模式 no-op → COUNT 规范化顺序，物理 key 不 trim，当前失败 Lua 只返回确认数 0。 | 删除公开模式删除与既有 cleanup 的重复 SCAN 循环；入口仍负责校验及参数规范化。Hash 字段仍按字典序序列化，使用标准库收集排序。`TestRedisStoreScanReturnsConfirmedDeletionCount` 修改前后四场景一致，聚焦集通过。 |
| `redis_guard_pipeline_test.go` | 公开 `ReplacePrefix` 每批首条 EVAL 后续 EVALSHA；增量 Entry 在写入前拒绝；旧 owner 失锁保留 `PipelineExecError.Operation/FailedKeys` 及新 owner 的锁。 | 保留真实 ReplacePrefix 的 Pipeline 形状、失锁和失败 key 断言；Hook 透传方法属于外部接口实现，不能当作无职责业务包装删除。 |
| `redis_lua.go` | 构建资产加载链 `go:embed → stripLeadingLuaComments → redis.NewScript/EVAL`；只剥离文件头，不修改正文注释和字符串。 | 修改为顺序字节偏移；8 个固定向量、28561 个组合输入和 15 个现有资产与基线输出相同，脚本 SHA 不变。 |
| `redis_lua_test.go` | 固定正文字符串/SHA 影响边界；`TestCollectionReplacementUnlinksOldValue` 约束 UNLINK 在 RENAME 之前。 | 补充影响脚本 SHA 的空白边界，逐字节检查正文；保留覆盖替换的 UNLINK/RENAME 顺序断言。 |
| `redis_prefix_index.go` | `ApplyMutation.AddIndex` 预检后先登记再写业务；`ReplacePrefix` 撤 ready、登记 keep、写快照、索引或 SCAN 对账、prepare/restore/add/commit/trust；公开索引删除先验 manifest/位图/哨兵，分片前后与结束再验信。 | 分片 map 收集排序使用标准库且保持升序；补空位图与 manifest 的区别、主节点回调并发、错误前合并本轮确认数、丢回复不计数和 keep 输入所有权说明。未改 key、TTL、返回码、Lua 参数、锁域及重建顺序。 |
| `redis_prefix_index_binary_key_test.go` | 区分真实 `\x00tcm:pidx` key 与 ZSet 哨兵；整批登记预检拒绝保留值；TTL 早于 guard 错误、空登记 no-op、普通含 NUL 成员仍可索引删除。 | 保留零 I/O 与数据快照断言；保留值预检不能误拒合法含 NUL 成员，也不能把 ZSet 哨兵当成业务 key 删除。 |
| `redis_prefix_index_concurrency_test.go` | ZSCAN 前旧客户端绕过 guard 追加并剪枝；旧 owner 激活位图后超时，新 owner 全量重建，再恢复旧成员 Pipeline。检查受控失信/失锁、确认删除数、新快照和锁未被旧 owner 改写。 | 保留有确定触发点的时钟、旧 owner 恢复与实际 Redis 状态断言；单节点和 Cluster 分支在最终全仓检查均执行。 |
| `redis_prefix_index_guard_test.go` | AddIndex 缺 guard 在首次 I/O 前拒绝；空索引、空成员与不带索引多条目仍保留原能力；TTL 错误顺序、失锁拒写和共同锁下追加/重建/删除一致。 | 保留输入预检与实际 Lua 提交两层 guard 校验，分别覆盖缺 guard 和预检之后失锁；共同锁下的追加、重建、删除均有状态断言。 |
| `redis_prefix_index_isolation_test.go` | 不同尾冒号 manifest 的子 key 隔离；manifest 与别的位图/ZSet 重名时拒绝错误信任；旧混合分片布局不在线读取；固定 hash tag 子 key 同槽。 | 保留 v2 布局、角色冲突和固定 tag 同槽边界；本轮未改协议名称或迁移步骤。 |
| `redis_prefix_index_performance_test.go` | Pipeline Hook 仅隔离组装成本；64 分片、1/257 成员与 guard 组合；`BenchmarkCleanLockGuards` 单/双锁分别计分配。 | 全文审查后保留。Hook 不连 Redis、不可证明网络性能；本次未跑前后 benchmark，未作速度或分配改善声明。 |
| `redis_prefix_index_pipeline_regression_test.go` | 同一分片首批写入后淘汰，后续批次必须报缺哨兵；有界重放恢复成员。64 条命令边界跨 Pipeline 后仍要求前批哨兵。 | 保留跨 Pipeline 的淘汰 hook、命令数和参数位置断言；后批依赖前批哨兵，不能用单批测试代替。 |
| `redis_prefix_index_retention_test.go` | 150/210ms 登记与提交交错、1000 条积压每轮 256 有界剪枝、restore 后重登 keep、旧遗漏全量修复、prepare/commit 前证据过期。 | 保留时钟推进、ready/manifest TTL 与业务值断言；成员 score 表示索引保留窗口，不能当成业务过期时间。 |
| `redis_prefix_pattern_test.go` | `EscapeRedisGlobLiteral` 按字节转义 glob，非法 UTF-8 不能被重编码；公开 Manager 删除必须区分原始字节与 Unicode 替换字符前缀。 | 保留按字节转义与真实 Redis 二进制前缀测试；miniredis 的 regexp 行为不能代替真实服务器匹配，最终真实拓扑用例已执行。 |
| `redis_pruning_regression_test.go` | 字段空值 registry 和前缀索引各用 1000 条历史成员验证单次 Lua 最多删除 256 条，保留未来成员或哨兵。 | 保留两类 Lua 各自的有界剪枝断言，避免测试一个 registry 后假定另一种实现同样受限。 |
| `redis_scan_raw_key_test.go` | 模式删除/快照替换必须删除尾空白物理 key 而保留无空白别名与真正 guard；公开 DeleteKeys 仍 trim；空串物理 key 与空模式 no-op 不同。 | 新增公开入口确认数回归及串行 Hook，覆盖成功、SCAN 失败、第二批拒绝和执行后丢回复；核对错误链、确认量、真实剩余 key 与 guard。原始字节拓扑回归保留。 |
| `redis_scripts/acquire_refresh_lock.lua` | 单 key SET PX NX；同 owner 重试续租；竞争失败在同一 Lua 返回当前 owner，缺失 owner 返回空串。 | 保留；AcquireRefreshLock 当前 owner/重放/亚毫秒租约测试通过，实际执行字节哈希不变。 |
| `redis_scripts/delete_hash_fields.lua` | 全部 owner 校验与 Hash 类型预检先于 HDEL；每批最多 256 字段；任一字段变化后清空全部组合 registry。 | 保留；字段批界、失锁、无关字段和 TTL 用例通过，批次不能为少行数删掉。 |
| `redis_scripts/fields_empty_registry.lua` | 使用 Redis TIME，ZSET score 为到期毫秒；读取只认未来 score，每次至多剪除 256 过期成员，registry 随最晚组合到期。 | 保留；独立组合时间/过期/最终释放测试通过；不存在需要 key 迁移的改动。 |
| `redis_scripts/guarded_mutation.lua` | ARGV 先 owner 再写入头，校验配对/有限 score/写删别名；覆盖集合在临时 key 构造，增量每批应用 TTL，删除每批 256。 | 保留；集合写入矩阵、TTL、owner、增量不重放等测试通过；运行错误不回滚已完成批次的契约不变。 |
| `redis_scripts/mutate_collection.lua` | 只接受 Hash/Set/ZSet；所有可本地判断参数先预检，最多 256 标量参数一批，空增量也执行 PERSIST/PEXPIRE。 | 保留；增量 TTL 精度、空增量与失效重放控制测试通过；没有合并到覆盖脚本掩盖差异。 |
| `redis_scripts/prefix_index_activate.lua` | `[guards, active, manifest]` / `[g, owners, ttl, shards...]`；先校验 owner，再辨类型与 1～8 字节长度，撤销受损证据，SETBIT 返回旧位并续期。 | 全文逐段核对 Go `activatePrefixIndexShards` 编码及旧 bit 解释后保留；不能把位图登记移到成员之后。原始文件 SHA-256 与 baseline 一致。 |
| `redis_scripts/prefix_index_add.lua` | `[guards, shard]`；g 可为 0 的内部协议、TTL/retention、require/prune、哨兵及 score 的偏移固定；Redis TIME 登记，单次最多剪 256；在线剪枝撤哨兵并返回 error。 | 保留 Lua 原子边界、有限剪枝和缺哨兵错误文案；在线补当前成员不能证明历史齐全。原始文件 SHA-256 与 baseline 一致。 |
| `redis_scripts/prefix_index_commit.lua` | g 必须正数；先验 owner、TTL 与 manifest 长度 >8，再验 active 为 1～8 字节 string；续期 active 后提交 manifest，返回 1/0；Go 之后仍验哨兵。 | 保留独立提交阶段，它不能替代 Go 的分片完整性复核；manifest 长度防角色重名误认位图。原始文件 SHA-256 与 baseline 一致。 |
| `redis_scripts/prefix_index_prepare.lua` | g 必须正数；全量对账之后，在 owner 栅栏内检测位图，受损时撤 manifest 并写空位图，否则续期；返回 1/0。 | 保留 prepare 与在线 activate 的差异：只在权威全量对账后允许初始化空状态。Go 再 restore → add → commit；原始文件 SHA-256 与 baseline 一致。 |
| `redis_scripts/read_collection_limited.lua` | 可选 generation 与 cardinality/完整值在同一 Lua 读取；超限不取完整集合；miss/hit/too_large 返回形状固定。 | 保留；四类集合上限原子读取及 generation/miss 值类型测试通过，Lua 字节与返回布局不变。 |
| `redis_scripts/refresh_lock.lua` | 只有 owner 相同时 PEXPIRE，失锁返回 0；TTL 单位由 Go `ttlMilliseconds` 保证。 | 保留；Store/Manager 锁与所有资产执行字节验证覆盖，不改续租时序。 |
| `redis_scripts/release_lock.lua` | owner 比较与 DEL 同一执行边界，旧 owner 不可释放后来者。 | 保留；锁 helper 清理及资产契约验证覆盖，不改 DEL/返回计数语义。 |
| `redis_scripts/replace_collection.lua` | 同槽临时 key 构建，最多 256 标量参数一批；每批临时 TTL 60 秒，成功后 UNLINK/RENAME 应用业务 TTL；空值删除旧 key。 | 保留；完整写入批界、NaN 预检旧值保留及空集合测试通过；临时 key 不改名、不改 TTL。 |
| `redis_scripts/replace_fields_with_empty.lua` | owner 和两个 key 类型预检在 HDEL 前，字段批删后按 Redis 时间登记组合，registry 使用最长到期。 | 保留；错误 registry 类型不丢旧字段、批次和独立 TTL 测试通过。 |
| `redis_scripts/replace_with_marker.lua` | owner/参数/marker 别名先校验；先 SET marker，成功后按 256 key 窗口 UNLINK，返回实际旧 key 删除数。 | 保留；0/255/256/257/513 key、TTL 0/正数、失锁和输入不变矩阵通过。 |
| `redis_slot_test.go` | 真实 Cluster 验证无显式 tag 的空白物理 key 与以相同原始字节作 tag 的 guard 同槽，公开扫描删除不能裁剪物理 key。 | 保留实际 Cluster slot 与公开扫描删除断言，最终 Cluster 分支已执行；不能用仅复算 CRC 的单元测试代替路由验证。 |
| `redis_store.go` | `ApplyMutation → prepareWriteEntries → prepareWriteEntry → 具体编码器 → guarded Lua 或 bounded Pipeline → UNLINK`；Read/Page 区分 miss、超限、固定字段；Retry/TTL/客户端归属独立。 | 合并集合返回与毫秒下界；保留 String 错误返回、全批预检、一次抖动、全覆盖可重放和增量不重放。 |
| `redis_store_regression_test.go` | 生产 StoreMutation 测试入口与故障 hook：部分 pipeline、ready 撤销、安全超集、owner/别名、索引淘汰重建、集合上限同 Lua。 | 保留公开 StoreMutation、具体故障点与 Redis 状态断言；历史快照、拓扑和清理 helper 各有明确测试职责。 |
| `redis_write_args_test.go` | 核对最终 EVAL KEYS/ARGV、TTL 亚毫秒、Hash/ZSet 参数配对、Set/List 顺序；公开写入断言编码一次和覆盖重放；slot 检查保留原始 key。 | 保留；参数、重试与槽判断测试通过；benchmark 未运行且无性能结论。 |
| `redis_write_preflight_test.go` | 原测试用命令/编码计数证明超限在编码前拒绝；新用例证明合法规模但成员编码失败时整次 mutation 尚无 Redis 副作用。 | 新增四种集合编码失败回归，复用已有命令计数器；最终核对零 Redis 命令、错误原因、前项未写及旧值未删。 |
| `refresh_response.go` | 刷新批量结果→汇总→管理响应，明细优先，空输入保留调用方汇总 | 合并重复说明；保留与读穿响应不同的公开结果类型和转换职责，未引入参数转发层。 |
| `refresh_response_test.go` | 混合成功失败、无明细汇总、明细覆盖旧汇总、取消与 nil 输入 | 保留汇总和响应状态一致性断言；本轮没有响应运行逻辑差异。 |
| `response_performance_test.go` | 两种批次响应单次摘要计数、错误对象隔离、nil/空数组及规模基准 | 保留为公开响应边界和单遍转换提供独立证据；性能基准本轮未执行。 |
| `store.go` | Store/可选分页/字段/索引/替换/拓扑接口及mutation/guard/metrics/codec契约 | 保留接口：隔离外部Store、多种测试装配和可选拓扑能力有现有调用方；原子guard边界与多批部分成功语义不能合并成单一成功保证。 |
| `types.go` | Target/Entry零值继承、LoadParams、取消策略、批次配置、Lookup/Batch JSON及汇总与公开指针helper | 保留全部API和JSON键；空批次FailedKeys非nil数组、失败项不计状态、输入顺序/重复key均有独立语义；Bool/RebuildPolicy是公开API不能删除。 |

<details>
<summary>前十二轮审查记录（历史快照，原文保留）</summary>

# 逐文件语义审查

## 第十二轮范围与结果

2026-09-08 按项目重新复核 table-cache 全部 80 个跟踪文件：16 个非测试 Go、43 个测试 Go、15 个 Lua、模块清单及文档。分区重新阅读源码、测试与使用文档，沿公开入口检查最终 Redis 副作用；历史 REVIEW 原文按时点保留，不作为本轮已验证依据。本轮只检查本仓库，没有读取、修改或验证消费者项目。

本轮确认并修复两项正常逻辑缺陷：内部 ready 与另一 Manager 的 manifest 重名导致成功漏删，以及索引失信后成功 SCAN 的删除量少计。最终源码的全量、竞态及真实单节点/Cluster 验证均已执行；在下列范围内没有遗留已确认未修复的问题。不能据此保证所有输入及运行环境下绝对无 Bug，也不能替代消费者部署验收。

### 修改与实际调用链

| 入口与文件 | 处理及同步依据 |
| --- | --- |
| `manager.go`：`RefreshByKey → replacePrefixEntries/finalizeRefreshState`、`DeleteByPrefix → deletePrefixByIndex`、关闭索引的写入撤销 | 所有 ready 读、写、传参和撤销均从 `prefixIndexReadyKey` 派生。将内部角色 `pidx:ready` 改为 `pidx_ready`，与 manifest 的 `pidx` 角色分离；完整物理前缀及其 hash tag 保留。没有旧 ready 双读或清理分支，manifest、位图、成员、锁及业务 key 不改名。 |
| `manager.go`：`DeleteByPrefix → deletePrefixByIndex → RedisStore.DeletePrefixIndexKeys → deletePrefixPatterns → recordPrefixDelete` | 尾部验信失败可能发生在真实删除之后；成功撤销 ready 时保留已确认的 count，SCAN 完整成功后合并两阶段数量，只发布一次删除事件。SCAN 失败仍返回错误，未完成清理的部分计数不发布。 |
| `manager_state_regression_test.go` | 新增四个公开入口测试函数。前三组各含普通前缀与固定 tag 两种输入，覆盖两 Manager 反复刷新/删除、关闭索引写入后不能误恢复 ready、旧 ready 预热；第四组通过公开全量刷新建立数据，推进隔离 Redis 时钟，使合法短 TTL 在尾检到期，核对真实删除 4 个 key 和单次指标 4。 |
| `manager_test.go`、`redis_cluster_integration_test.go` | 两处手写布局断言和真实集成清理同步新 ready 角色。清理仍限定测试范围，保留其它索引的断言；直接 Store 自定义 `ReadyKey` 契约保持。 |
| `README.md` | 同步 ready 角色变更、停旧写者、全量预热、停止条件、旧位置可能属于其它索引及回滚约束；区分仅 ready 升级与历史 v2 分片升级。指标说明按清理完成上报，全量对账之后刷新失败不撤销已上报计数。 |
| `REVIEW.md` | 当前 80 文件语义账本、三类诊断、最终命令与哈希置顶；前十一轮记录折叠保留，不复用其测试计数。 |

共修改 6 个既有文件，没有新增生产接口、helper、结构体、状态、目录、依赖或配置。测试新增的记录器用于独立核对删除数量，时钟 hook 只控制当前隔离夹具的到期顺序；其余操作仍走真实 Store 调用链。公开导出声明、JSON 字段、错误码、业务 key 和 TTL 配置保持；**内部 ready 存储位置改变，已有缓存须按下文预热**。SQL/Lua、响应转换和示例入口无源码差异，不产生数据库或 HTTP 契约同步面。

### 问题分类

| 正常逻辑缺陷 | 极端运行条件 | 验证环境阻塞 |
| --- | --- | --- |
| **已修复 ready/manifest 角色冲突。** 健康 Redis 中，A 使用 `WithKeyPrefix("ready:")`、逻辑目标 `tc:user:`，B 使用默认前缀、逻辑目标 `user:`；业务范围不相交，但 A manifest 与 B 旧 ready 同为 `tcm:pidx:ready:tc:user:`。两方全量刷新后 A 删除受阻；B 关闭索引写入撤销 ready 后，A 刷新还能恢复这个位置，使 B 删除返回 nil 却留下新成员。正式红例在普通/固定 tag 下均复现，修复后拒绝失信删除、完整预热及隔离删除均通过。责任在 Manager 元信息派生，已修并同步维护流程。 | **代码处理符合已测试预期，本轮未确认新的韧性缺陷。** T12/R12 重跑 Redis 收到 GET 后停响应、部分 Pipeline 失败及索引证据淘汰等主动故障注入，检查受控错误与清理；取消、错误类型和合法期限边界另作普通错误分支验证，不据此计为极端运行条件。未演练整套 Redis 服务中断、哨兵切主或真实 Cluster 故障切换，不能把这些用例扩大为所有故障模型的保证。 | **无剩余验证阻塞。** 早期仓库外探针因沙箱禁止随机端口监听或默认 Go 缓存访问，在到达业务断言前失败；自动审核允许本地隔离执行后通过。临时账本写入的审批超时未生效，随后普通权限写入成功。没有通过改生产逻辑或削弱断言绕过限制。 |
| **已修复成功降级的指标少计。** 合法 `IndexTTL=100ms`、共同锁仍有效时，删除耗时使 manifest 在尾检前自然到期。Store 已删除 key 并返回 count，Manager 原失信分支丢弃该数量，SCAN 最终成功仅上报新增删除量。独立探针实际 3、指标 0；正式公开刷新/删除回归包含完成 marker，实际 4、指标 0。修复后正式测试只上报一次 4，最终业务 key 均消失；影响是观测数值，不另计业务删除缺陷。 | 100ms 合法 TTL 的普通慢删除归入左栏，不把服务健康时的时间边界错误归为故障注入。未额外引入重试、超时或恢复状态。 | 临时探针初稿的编译/夹具问题已修正后才收集红绿证据，不计为生产代码问题，也不混入最终测试结果。 |

空增量集合候选经 6 组公开 ApplyMutation 探针核对，按 `Entry.Overwrite=false` 的整 key TTL 契约只更新 TTL、保留值与类型，未收紧输入。示例 SHARDS 缺 master 的静态候选未取得健康服务端可达证据，未新增自定义解析器；判断对照本机 go-redis 源码、[官方 SHARDS 协议](https://redis.io/docs/latest/commands/cluster-shards/)及 [Redis 7.2 生成路径](https://github.com/redis/redis/blob/7.2/src/cluster.c#L5331-L5427)，属于可达性推断，不替代切换演练。

### 最后一次源码修改后的验证

执行目录 `/Users/a0000/dnmp/www/table-cache`，环境 `GOWORK=off GOTOOLCHAIN=go1.26.8 GOCACHE=/private/tmp/tablecache-go-build`。INFO 实测 Redis 8.2.2 单节点、8.2.7 Cluster。仓库外启动器注入本地地址与凭据，测试使用隔离 key；没有停止、清空用户 Redis，也没有修改消费者。

| 标记 | 命令与范围 | 结果 |
| --- | --- | --- |
| T12 | `go test -json -count=1 -timeout=180s ./...`，库及示例，含真实 single/Cluster | 947 项测试及子测试通过，0 失败、0 跳过；库 10.973s，示例 3.646s。 |
| R12 | `go test -race -shuffle=2026090812 -json -count=1 -timeout=180s ./...`，相同范围 | 947 项通过，0 失败、0 跳过，无竞态报告；库 17.620s，示例 4.758s。 |
| 真实 ready 专项 | `go test -overlay=/private/tmp/tablecache-r12-qnina6zk/ready-real-final-overlay.json -count=1 -timeout=120s -run '^TestR12RealManager' -v .` | 最终共享源码上 3 组 × single 普通前缀/single 固定 tag/Cluster 固定 tag，共 9 子例通过、0 跳过，3.175s。旧 ready 位置确实是另一 Manager manifest，拒绝、预热和双方删除后仍保留有效索引。清理逐项核对本例 231 个精确 key，9 例残留均为 0。 |
| 缺陷红绿 | 仓库外基线 overlay 执行正式回归；修复候选执行删除、索引开关、局部 Hash、复用结果及布局/清理用例 | ready 的 3 组正式回归在原版失败，指标正式红例实际删除 4 却计 0；修复后的定向组退出 0，新正式用例再由 T12/R12 全部执行。 |
| 静态与模块 | `go vet ./...`、`go build ./...`、`gofmt -l .`、`go mod verify` | 均退出 0；格式列表为空，all modules verified，go.mod/go.sum 与起点字节一致。 |
| API 对照 | Go AST 对比本轮基线与最终非测试源码的导出声明、类型、字段及签名 | 库 209 项、示例 21 项一致；内部 key 变化和指标副作用另由上述调用链、回归与发布说明审查。 |
| 已知漏洞 | `go run golang.org/x/vuln/cmd/govulncheck@v1.7.0 -json ./...` | 符号级源码扫描 0 条 finding；数据库时间 2026-09-02T19:12:04Z，工具未加入项目依赖。 |
| 注释 | 非测试 Go AST 中文注释扫描及逐文件 Go/Lua、测试和文档人工审查 | 扫描退出 1，38 条结构提示；逐项核对已有逻辑块说明，见下文，没有用重复注释制造零提示。 |
| 文件与暂存 | 80 行对照 `git ls-files`；`git diff --check`、`git diff --cached --check`、`git status --short` | 最终交付检查记录在本轮证据目录；本轮 6 文件暂存后复核工作区、index 和源码指纹，既有非本轮暂存内容保留，未创建提交。 |

最终源码 SHA-256：`5e839e4f89a71d5a967bdb1502f135e37f85e19a8bf8a1e3b11645218f64cbed`。对 76 个 Go/Lua/go.mod/go.sum 文件按路径排序，依次拼接路径、NUL、内容、NUL 计算；全量、竞态和真实专项之后指纹一致，后续仅更新文档。没有运行基准，不从测试耗时宣称吞吐或性能提升。

证据位于本机 `/private/tmp/tablecache-r12-qnina6zk`：起点副本、原 index/status、四份独立分区记录、缺陷红例、候选及独立复核、最终全量/竞态/静态/漏洞/注释日志和哈希。`run-validation.py`、`*-summary.json` 记录命令、目录、退出结果；仓库外 overlay 和探针不进入发布资产。

### 注释与发布边界

- 38 条 AST 提示逐块核对：`redis_store.go` 的 29 个嵌入/执行值共享顶部构建资产和 SHA 说明，15 个 Lua 文件头及 Go 调用处说明协议；`pipelineCmd` 两字段共享命令与业务 key 对应关系；示例七字段按类型就近说明数据来源、装配生命周期或请求约束。结构扫描不识别这些共享说明，保留既有逻辑块注释。新注释说明角色冲突、失信前部分计数及测试时钟/上报范围；仓库无项目自有 YAML。
- 本轮没有数据库迁移、SQL、业务数据回填或消费者接口改动。**发布仍需缓存元信息重建：停止共用 Redis 的旧版本 table-cache 写入者，部署新版，对拓扑允许的每个目标执行带预算的权威全量预热，全部成功后恢复前缀删除任务。** 单节点/哨兵普通前缀及 Cluster 固定 tag 可执行；固定 key 和 Cluster 普通无 tag 的逐 key 能力保持，不强行全量操作。
- 已采用 v2 分片布局时，本轮无需预先清空业务缓存；新 ready 缺失会强制 SCAN 对账。不能按 `tcm:pidx:ready:*` 清理旧位置，那里可能是其它目标的 manifest。若更早分片协议也需升级，另遵循 README 的分片迁移流程。维护超过总时间或尝试预算即停止，保留错误；不支持新旧协议写者混跑。
- 回滚也先停写；存在冲突命名空间时，不得直接恢复有缺陷的 ready 协议，需先隔离命名空间并从权威数据重建，或保持修复版本。维护及部署由实际应用发布负责人执行，本轮没有部署或对存量用户缓存执行维护。
- 本轮未重跑 Redis 6.2 兼容组：Lua、Store 与依赖未变，历史结果只作追溯。哨兵切主、真实 Cluster 故障切换、TLS CA/主机名校验和消费者生产负载未演练；示例 HTTP 仍须应用层鉴权、审计与部署配置。

## 逐文件账本（第十二轮）

下表与本仓库 80 个跟踪文件一一对应。T12/R12 针对最终源码执行；测试文件记录实际断言对象，基准文件只核对测量边界。保留未触发缺陷的公开基础能力，不以当前没有消费者调用为由删除扩展契约。

| 文件 | 本轮语义与处理依据 |
| --- | --- |
| `BENCHMARKS.md` | 历史基准的候选、规模、计量单位和网络/参数构造范围明确分开。 保留历史数据；本轮不执行基准，不从测试时间宣称吞吐变化。 |
| `LICENSE` | MIT 授权、版权保留和责任条款全文核对。 保留原文，没有引入第三方实现或依赖。 |
| `README.md` | 重新核对读写参数、锁域、索引、字段负缓存、指标、拓扑及预算；新增 ready 角色更新的停旧写者、权威全量预热、失败停止和禁止通配清理说明，并与历史 v2 分片迁移区分。指标文字区分清理成功与后续刷新失败；公开 API 和业务 key 保持。 |
| `REVIEW.md` | 更新当前轮次的两项修复、红绿证据、最终快照、三栏诊断与全部 80 文件映射。前十一轮原文折叠保留，历史未变内容按时点隔离，不把旧测试或消费者状态当作本轮验收。 |
| `admin_response.go` | 明细重算摘要，部分失败优先，安全码不含原始错误，Go 字段保留错误身份。 保留顺序、重复 key 和空数组；没有错误不代表命中。 |
| `admin_response_test.go` | 检查原错误保持、敏感 JSON 隐藏、明细重算、聚合失败及各结果码。 保留实际输出断言，不新增镜像测试。 |
| `example/admin_integration/main.go` | 依赖和动态 nil、配置、失败 Close、SHARDS/SLOTS 与 TLS、HTTP 方法/大小/ID 和脱敏。 未确认新合法输入缺陷；缺主节点的假造 SHARDS 不能作为正常生产路径证据。 |
| `example/admin_integration/main_test.go` | 十二种模型构造/零拨号、真实读穿/全量/批次、请求拒绝、错误隐藏、配置及 TLS 实际读写。 保留 R11 修复；跳过身份验证的握手不计为 CA/主机名校验。 |
| `example/admin_integration/redis_deadline_test.go` | GET 到达后停响应，两客户端检查期限、Dest 不变和恢复读取。 清理先解阻再关连接；不把配置值当作取消证明。 |
| `go.mod` | Go 1.26、toolchain 1.26.8 与各依赖职责，无本地 replace。 不做无关依赖调整，最终编译和模块/漏洞检查核对。 |
| `go.sum` | 56 条模块摘要，无本机路径，与基线一致。 保留原文，最终 mod verify 核对。 |
| `lock_guard_test.go` | 获取随机 owner 后返回实际锁 guard；测试清理经 ReleaseLock CAS，旧 owner 不会删除后来者锁。commitTestPrefixIndex 使用真实 guard 进入生产提交。 测试基础能力保留，未修改。 |
| `manager.go` | 追完公开读穿、刷新、删除到 flight、owner 续租/释放、前缀锁、marker 与 Store 提交。修复 ready 与另一目标 manifest 的角色冲突；索引尾部失信时保留实际删除数，SCAN 最终成功后合计上报。锁域、参数和重试边界保持。 |
| `manager_concurrency.go` | Loader 槽覆盖排队及调用；取得槽后复核取消，迟到成功及 ErrNotFound 不提交，普通 Loader 原错误保留，未发现新增偏差。 |
| `manager_config.go` | 锁/Loader/并发/SCAN/Redis TTL 有上下限与溢出校验；prefix epoch 窗口只约束跨 key 路径及单次覆盖，未发现新增偏差。 |
| `manager_fields.go` | fields 复制后去空白排序去重，签名用长度前缀；局部 Hash 要求完整且不越界，正向写与 fields registry 能力边界匹配。 |
| `manager_fields_performance_test.go` | 完整/缺字段/多字段及同数量错字段断言保持输入 map/切片/Overwrite，基准按字段规模单独量化本地预检成本。 |
| `manager_guard_regression_test.go` | guard 回归真实拒绝旧 owner 写删/marker/fields，覆盖未知拓扑、内部锁域与 fields 标识碰撞、空集合非法类型及增量保护。 |
| `manager_input_ownership_test.go` | 取消返回后复用 ContextPolicy 的屏障确实等待后台 flight 完成；Hash 空 map key 类型回归同时核对旧数据、TTL、marker 及全量路径。 |
| `manager_loader_cancellation_test.go` | 测试取消与空闲槽同时就绪、回源子预算迟到结果及错误；检查后续刷新仍可获槽/锁，不把公开提前返回等同后台已释放。 |
| `manager_lock_cause_test.go` | 首次变更阻塞后触发真实续期失锁，区分调用方取消、Store 原错误与组合错误，并检查不误删新 owner。 |
| `manager_lookup_performance_test.go` | 真实 miss 检查前缀 KeyParts 中间/尾部空段及固定/根非 nil 空切片，命中基准覆盖字段无关配置而不触发 Loader。 |
| `manager_performance_test.go` | 有界 worker 屏障校验峰值、慢首项后续进度、失败不漏项及原结果顺序；批量 IgnoreCancel 覆盖未领取项继续执行。 |
| `manager_redis_benchmark_test.go` | Redis 批量命中基准每项独占 Dest，随机 key 在固定 tag 外隔离；清理只删除本次 key，基准依赖真实 Redis 不代替故障回归。 |
| `manager_reuse_regression_test.go` | 已删除缓存/完成代际不得重新发布给删除后的 waiter，双分支屏障实际经过另一 Manager 的 DeleteByPrefix 并核对回源次数。 |
| `manager_runtime_regression_test.go` | typed nil 构造拒绝、自身 canceled Loader 不重试、scheduled 与 requested 空值语义分隔测试均追到实际锁与空值终态。 |
| `manager_state.go` | 批量条目先校验范围/类型/TTL/重复/增量；prefix 安全替换先保留实际写入 key，空集合与负缓存分开，代际在短提交锁采样。 |
| `manager_state_regression_test.go` | 重新核对前缀/成员代际、并发 Loader、leader 取消、fields/TTL、故障保留及复用提交屏障。新增四个公开入口回归：普通/固定 tag 的命名空间隔离、不能恢复其它目标已撤销 ready、旧 ready 全量预热，以及合法短 TTL 失信后的实际删除数与单次上报。 |
| `manager_test.go` | 全文核对公开参数、命名空间、状态、批量错误、指标、锁竞争及真实 Store 副作用。本轮只同步两种 ready 布局预期；既有取消、超时和 Is/As 错误身份回归由 T12/R12 重跑。 |
| `production_safety_regression_test.go` | 全文核对 String 快照 1 次往返、超限 fields 零 I/O、WRONGTYPE 不进 Loader、装饰 Store 不绕过 Read、快速 owner/空完成代际、总预算、资源构造校验、副本读拒绝、epoch 淘汰与重叠负缓存失效。断言涉及实际调用次数、状态、Redis key 与最终错误身份。 未发现新普通输入缺陷；故障注入用例不当作健康依赖缺陷。 |
| `prometheus_labels_test.go` | 非法 UTF-8/负值丢弃后仍可采集中文；二进制目标实际读穿成功。 保留业务与指标的双重断言。 |
| `prometheus_metrics.go` | 二十项注册元数据、顺序、桶复制，重复注册类型/描述/标签顺序/Curry，坏样本丢弃。 未确认新缺陷；共享注册失败不回滚旧指标，不新增恢复框架。 |
| `prometheus_metrics_test.go` | 非法桶拒绝、标准 Option 复制、全部指标值、重复累计和空标签错名。 保留本文件实际覆盖，不混入其它文件的 Option 断言。 |
| `prometheus_options_test.go` | 自定义 Option 切片在首个序列创建前被改坏，三个直方图仍须保持原桶。 保留延迟创建窗口的独立所有权验证。 |
| `prometheus_registration_test.go` | 两种向量的倒序/Curry 拒绝且零样本，包装 Registry 重复构造保留累计值。 不扩张为任意自定义 Registerer 的行为保证。 |
| `redis_cluster_integration_test.go` | 重读单节点/Cluster 配置与拓扑、共同 guard、字段正负缓存、可信索引及无 tag 拒绝；清理限定随机前缀并显式派生摘要分片。本轮同步 ready 派生，保留清理后外部索引不变的断言，T12/R12 的真实集成没有跳过。 |
| `redis_collection_performance_test.go` | TestRedisCollectionWriteBatches 在 0/1/127/128/129/255/256/257/5000 成员上交叉四类型与 guard；断言完整成员、顺序、空覆盖删除、增量保留、空增量 PERSIST、TTL 与失锁不删。benchmark 为完整提交与反射分配基线，没有被当作本轮性能证据。 全文审查；按分工未运行 benchmark。 |
| `redis_fields_batch_test.go` | 255/256/257/10000 字段跨 Lua 256 参数批界；先证明 stale owner 不改 Hash/registry，再证明有效删除保留 keep 字段和业务 TTL、清 registry，空替换保留较晚 prior 到期时间；检查 fields 输入顺序不变。 全文审查，测试覆盖请求可调大后的栈窗口。 |
| `redis_fields_empty.go` | DeleteHashFields/ReplaceFieldsWithEmpty 在 I/O 前 trim+copy+dedupe，剔除空白字段，清理后整体为空才拒绝；另拒绝业务/registry 别名、guard 重叠、超限、无 guard 及已知跨槽；HasFieldsEmpty 明确使用调用方签名查询；owner 错误转 ErrRefreshLockLost。 三入口与对应 Lua 已连读；无改动。 |
| `redis_fields_guard_regression_test.go` | 公开字段入口拒绝 trim 后业务/registry 别名，分别核对不删整 Hash、不创建错误类型；正常 distinct-key 正/负替换保留未请求字段和业务 TTL 并清旧 registry。 全文审查，反例在发生副作用前被拒绝。 |
| `redis_guard.go` | `cleanLockGuards` 清理并拒绝冲突 owner；公开写删、逐批快照和 SCAN 物理 key 的 Lua 同边界 owner 校验、同槽/guard 重叠校验、NOSCRIPT 仅覆盖写重放、拓扑失败和部分删除数均可追溯；无新增缺陷证据。 |
| `redis_guard_pipeline_test.go` | 覆盖每批首条 EVAL/后续 SHA、拒绝增量快照、旧 owner 拒写及 `PipelineExecError` 元信息；无仅断言 helper 后冒充入口覆盖。 |
| `redis_lua.go` | stripLeadingLuaComments 去 BOM 和头部行注释；一旦遇首句停止，正文字符串/注释保留；无头注释时保留原空白，不无故变更 SHA。 构建资产处理，无运行期输入导致 panic；未修改。 |
| `redis_lua_test.go` | 对 BOM、头说明、正文 `--` 及执行脚本头校验；静态断言 UNLINK 在 RENAME 前仅证明脚本结构，未把它当 Redis 原子副作用测试。 结合集合公开入口测试与 Lua 全文判断，保留测试边界。 |
| `redis_prefix_index.go` | 公开 `ApplyMutation.AddIndex` 先登记后业务写入；`ReplacePrefix` 先快照后对账，恢复历史哨兵后再登记权威 keep，提交/尾部验信；删除读取 manifest、活跃位及哨兵并保留原始 key；已核对空集合、部分计数、单次重放与扫描取消。 |
| `redis_prefix_index_binary_key_test.go` | SCAN 中哨兵同名真实 key 可删除；索引精确保留成员在首次 I/O 前拒绝，空 index/短 TTL/缺 guard 的错误顺序及其它 NUL key 保持。 |
| `redis_prefix_index_concurrency_test.go` | 覆盖验信后剪枝使尾部 manifest 失信，以及激活后旧 owner 过期、同锁新 owner 全量完成时的迟到登记拒写；fixture 明确区分旧无锁绕过与当前公开 guard 契约。 |
| `redis_prefix_index_guard_test.go` | memory/single/Cluster 矩阵验证有效 AddIndex 缺 guard 零 I/O 拒绝、空操作、TTL 顺序、旧 owner 和有效共同锁从登记到全量/删除的公开链。 |
| `redis_prefix_index_isolation_test.go` | 完整 IndexKey 尾冒号隔离；manifest 与别索引 active/shard 冲突时失信或 WRONGTYPE；旧混合分片不被 v2 重用；直接调用方元信息互斥约束有 README 说明。 |
| `redis_prefix_index_performance_test.go` | 基准隔离组装和 Pipeline；64 分片与257成员跨批覆盖分配、同槽和单/双 guard，不把无网络结果当真实吞吐。 |
| `redis_prefix_index_pipeline_regression_test.go` | 首批淘汰导致后批哨兵校验失败后有限重放；64命令切分及下一 Pipeline 的同分片 require_sentinel 不丢失；原测试未覆盖时间推进，外部探针补该维度。 |
| `redis_prefix_index_retention_test.go` | score 是登记时间；覆盖提交延迟、>512超龄积压有界错误、多次维护收敛、全量后重新登记、旧遗漏两阶段对账、prepare/commit 期间证据过期。 |
| `redis_prefix_pattern_test.go` | 转义按字节而非 rune；非法 UTF-8 与 Unicode replacement 字符前缀隔离由真实 Redis 测试覆盖，miniredis 限制明确。 |
| `redis_pruning_regression_test.go` | 字段 registry 及 prefix 分片各次最多剪枝256成员；这里只证明单次工作量上限，不证明过期积压一次清空。 |
| `redis_scan_raw_key_test.go` | SCAN 物理 key 原字节删除及 keep 比较；空 key/空白 key 与公开输入 trim 区分；有效/失效 owner、原锁及其尾空白别名均覆盖。 |
| `redis_scripts/acquire_refresh_lock.lua` | SET NX PX 与失败后的 GET 同脚本；同 owner 重放续期并返回成功，竞争者返回当前 owner；Go 入口拒绝空 owner/非正 TTL，正数最少 1ms。 有限原子锁操作；无改动。 |
| `redis_scripts/delete_hash_fields.lua` | 所有 guard 首先 GET 比较；Hash 类型在 HDEL 前检查，字段每 256 项展开，之后 UNLINK 整个 registry；剩余 Hash 不改 TTL。registry 仅删除，不依赖其原类型。 普通输入/批界可到达路径已核；无改动。 |
| `redis_scripts/fields_empty_registry.lua` | 以 Redis TIME 判定 score 严格大于 now；无有效最晚成员时整 key UNLINK，否则最多剪除 256 个过期项并按最晚到期 PEXPIREAT，不缩短其它组合有效期。 registry 类型不符返回 Redis 错误；不当 miss 静默吞掉。 |
| `redis_scripts/guarded_mutation.lua` | owner 全通过后校验类型、值参数配对与 ZSet 分数；集合覆盖先构建临时 key、每批 60 秒保护，再替换并应用 TTL；增量批后更新 TTL，空增量也执行 TTL；写成功后每 256 key 删除。 保存有 guard 的成功/失锁/部分 Redis 故障语义；空增量 TTL-only 行为保留，不收紧契约。 |
| `redis_scripts/mutate_collection.lua` | 仅 Hash/Set/ZSet，256 参数偶数窗口不拆 field/value 或 score/member；每批后应用 TTL，TTL=0 PERSIST，零成员仍应用 TTL；Go 不对含增量调用自动重放。 有界参数展开与重试语义保留；空增量类型候选不计缺陷。 |
| `redis_scripts/prefix_index_activate.lua` | guard 检查先行；位图异常或缺失原子撤销 manifest，随后 SETBIT+TTL，旧位一一返回供下批哨兵要求使用。 |
| `redis_scripts/prefix_index_add.lua` | key3×TTL、成员2×TTL；批次最多256成员；在线剪枝原子移除哨兵并返回错误，重建 prune 模式仅在全量对账后使用。 |
| `redis_scripts/prefix_index_commit.lua` | 必须非空 guard；位图类型/1～8字节长度通过后续期并写超过8字节 manifest；Go 继续核对分片哨兵。 |
| `redis_scripts/prefix_index_prepare.lua` | 非空 guard 后初始化或续期位图；缺失/坏类型撤销 manifest，再恢复空位图；仅由全量对账后重建链调用。 |
| `redis_scripts/read_collection_limited.lua` | 可选 generation GET 后同 Lua 内按类型获取 cardinality，零返回 miss，超过 limit 不读取全量，命中再读取完整集合；返回形状保留 generation 存在性。 原子限制避免检查/读取间并发增长；无改动。 |
| `redis_scripts/refresh_lock.lua` | GET owner 相等才 PEXPIRE；错误类型由 redis.call 返回，网络错误由 go-redis 执行层返回；owner 不匹配或 key 已失效返回 0。 不修改后来者锁；无改动。 |
| `redis_scripts/release_lock.lua` | GET owner 相等才 DEL；GET 与删除同 Lua，旧 owner 不误删新 owner；空参数在 Go 入口退出。 单 key 锁生命周期边界保留。 |
| `redis_scripts/replace_collection.lua` | 校验 TTL/类型/配对/分数后才操作临时 key；256 参数分批、60 秒临时 TTL，构建失败保旧目标；空覆盖删除目标，成功 UNLINK+RENAME，TTL=0 PERSIST。 临时 key 由现有 meta helper 派生同槽，未增加抽象。 |
| `redis_scripts/replace_fields_with_empty.lua` | owner 与字段/TTL/两 key TYPE 先检查，再按 Redis 时间计算绝对到期、分批 HDEL、有限剪枝、ZADD 与最晚 score PEXPIREAT；未请求字段/TTL 不改。 类型失败不先删 Hash；有效组合彼此独立。 |
| `redis_scripts/replace_with_marker.lua` | owner 和 marker/delete 别名先检查；SET marker 成功后才分批 UNLINK 旧 key；TTL=0 用持久 SET，任何先前错误直接返回，后续 Redis 失败不承诺事务回滚。 公开入口同时拒绝 guard 重叠与已知跨槽；无改动。 |
| `redis_slot_test.go` | 真实 Cluster 先用 CLUSTER KEYSLOT 确认含首尾空格原始 key 与 guard 同槽，再经公开 DeletePatternGuarded 删除原始字节，保持 guard；只精确清随机 key。 不把公开输入 trim 套到 SCAN 物理 key；未更改。 |
| `redis_store.go` | 从 ApplyMutation 的全量编码/数量/TTL 预检追至索引登记、guard Lua 或 256 Entry Pipeline 与最终 UNLINK；检查 nil、空集合、map/slice 所有权、标量/复杂编码、ZSet 有限分数、覆盖重试复用编码、增量禁重试、失败 key 与 Cause；读取含空 String 命中、全量原子限额、分页范围溢出/硬限、固定 fields 与 String 快照顺序。 没有已证实的新正常缺陷；[]byte 按现有契约由调用方在提交结束前保持不变，非新增复制；无源码变更。 |
| `redis_store_regression_test.go` | 全文核对 marker 多 guard/255-513 删除界限、owner 重放、全批预检、分页限制、TTL 毫秒/持久、NaN 保旧、编码一次、fields独立过期/类型预检、guard key 禁写删、索引安全超集与缺片/位图失效、故障部分提交、拓扑 fail-close、受限读取与快照类型和值一致。 生产链路回归测试与静态检查区分；不依靠历史绿色结论。 |
| `redis_write_args_test.go` | 最终 EVAL KEYS/ARGV 校验覆盖/增量、四集合、0/257 成员、1ms 下界、配对/顺序/临时同槽；公开重试路径检查编码一次、覆盖两次尝试与增量一次；hash tag 比较保留原始空白/空 key并拒绝碰撞 tag。 全文审查；benchmark 未执行。 |
| `redis_write_preflight_test.go` | 四类型去重前成员超限，经 ApplyMutation 在编码与 Redis 命令之前返回 ErrCollectionTooLarge；同时计数 encoder 调用与 Redis 命令均为 0。 聚焦输入预检证据保留，未修改。 |
| `refresh_response.go` | 明细和批次错误分别保留，空回源可成功，JSON 不输出错误原文。 保留结构、顺序、重复项和空数组。 |
| `refresh_response_test.go` | 成功/失败明细、安全码、敏感文本隐藏、聚合错误和失败 key 汇总。 保留不同错误来源的独立检查。 |
| `response_performance_test.go` | 空输入仍是数组，失败 key 保序重复，明细纠正摘要，空明细接受外部摘要。 保留契约回归，基准只编译。 |
| `store.go` | Store/可选能力明确原子 guard 与部分失败、直接索引调用共同锁职责；Metrics 为同步并发扩展，ready 由 PrefixReplaceMutation 显式传入。 |
| `types.go` | Target 副本、Loader 参数、Options 优先级、Entry 零值继承和可选覆盖均有公开语义；批量汇总保留失败顺序与重复，不改签名/JSON。 |

## 历史审查记录

<details>
<summary>展开前十一轮修复、验证、账本与发布记录</summary>

以下为历史时点记录，其中的“本轮”和消费者状态均不指第十二轮。

## 第十一轮范围与结果

2026-09-08 重新全文审查 table-cache 的全部 80 个跟踪文件：16 个非测试 Go、43 个测试 Go、15 个 Lua、模块清单及文档。审查者交换分区，沿公开入口复核参数、调用顺序、失败结果和外部副作用；两处修复另经独立差异复核。本轮没有检查或修改消费者仓库，历史消费者记录不能作为当前接入验收。

本轮修改 6 个既有文件，修复示例缺失依赖校验，补足续期失败的错误可识别性，并同步测试、快速开始与本账本。当前候选完成下列验证，未发现本轮尚未修复的发布阻塞问题；这一结论限定于所列源码、用例和拓扑，不是所有运行条件下无 Bug 的保证。

### 修改与调用链

| 入口与文件 | 修复和验证边界 |
| --- | --- |
| `example/admin_integration/main.go`、`main_test.go` | `NewUserCache` 原来只比较接口与 nil；接口包装 nil 指针仍可构造成功，健康 Redis 下首次 `GetForBiz → LoadThrough → Loader → FindOne` 会 panic。现在在原校验旁拒绝动态 nil，沿用缺失数据源错误；有效零值和非 nil 空容器仍可构造。12 个构造分支检查错误、返回值及零 Redis 连接，原业务读穿流程另验证有效模型。 |
| `README.md` | 快速开始有独立的 `NewUserCache`，同步普通 nil 和五类动态 nil 校验。片段原样提取到仓库外独立模块，原版六个 nil 分支失败，最终十二分支及 race 三轮通过；没有仅用文字前置条件代替可执行检查。 |
| `manager.go`、`manager_test.go` | `RefreshByKey → refreshWithSingleflight → startLockRenew` 原续期失败只把 Store 错误格式化到文本，调用方与 Loader 取消原因无法用 Is/As 识别底层错误。改为与提交前 owner 复核一致的 Join；四个分支覆盖 owner 失配、typed error、Store 自身取消和超时，并检查调用方仍存活、Loader 仅一次、迟到值拒写与锁释放。 |
| `REVIEW.md` | 置顶当前 80 文件账本、红绿证据和最终验证，保留前十轮记录供追溯；历史测试不混入本轮结果。 |

导出声明、JSON 字段、Key/TTL、Lua 参数和返回协议未改变。续期错误仍匹配 `ErrRefreshLockLost`，现在也保留底层错误；原始错误文本的排列随 Join 改变，不保证逐字节相同。没有新增生产接口、helper、状态、目录或依赖；示例使用标准库反射就近校验，四个测试数据源类型只用于覆盖不同可空动态值。注释说明构造拒绝原因及取消测试的到达顺序，不按标识符补数量。

### 问题分类

| 正常逻辑缺陷 | 极端运行条件 | 验证环境阻塞 |
| --- | --- | --- |
| **已修复缺失数据源校验。** 普通构造输入中接口包装 nil 即可触发，不依赖故障 Redis；`typed-nil-readthrough-red.log` 记录公开读穿进入 nil 接收者后的 panic。预期构造失败，原版却接受；示例与 README 已同步拒绝，正式回归由红转绿。影响限于示例接入，未发现本轮需修复的库读写一致性问题。 | **原数据保护符合预期，已补足错误链。** Loader 进入后注入 `RefreshLock` 的 `*net.OpError`，原版拒绝迟到写入且释放锁，但返回 error 和 Loader cause 丢失底层 Is/As；正式红例另覆盖 Store canceled/deadline。Join 后四分支及全仓 race 通过，未见无界重试、误写或泄漏。本轮修复可识别性，不将原有安全取消误报为新发现的韧性缺陷。 | **无剩余阻塞。** 首次 Store 定向测试因沙箱禁止 `127.0.0.1:0` 监听，未到业务断言；工具自动审核允许隔离监听后原命令通过。没有改代码或削弱断言来绕过环境限制；最终全测真实 Redis 子项全部执行，无跳过。 |

### 最后一次源码修改后的验证

执行目录为 `/Users/a0000/dnmp/www/table-cache`，环境为 `GOWORK=off GOTOOLCHAIN=go1.26.8 GOCACHE=/private/tmp/tablecache-go-build`，实际 Go 1.26.8、darwin/amd64。仓库外执行器注入本地 Redis 地址及凭据；INFO 确认为 Redis 8.2.2 单节点和 8.2.7 Cluster。测试只清理各自隔离 key，没有停止或清空用户服务。

| 标记 | 命令与范围 | 结果 |
| --- | --- | --- |
| T11 | `go test -json -count=1 -timeout=180s ./...`，库与示例，含真实 single/Cluster | 937 项测试及子测试通过，0 失败、0 跳过；库 10.587s，示例 2.748s。 |
| R11 | `go test -race -shuffle=2026090811 -json -count=1 -timeout=180s ./...`，同一范围 | 937 项通过，0 失败、0 跳过，无竞态报告；库 17.528s，示例 4.238s。 |
| 定向红绿 | 原版 overlay / 副本运行正式回归；修后 Manager 和示例定向 race 各三轮 | Manager 原版三个错误分支失败、修后定向 race 84 项通过；示例原版五类动态 nil 失败，修后十二构造分支和既有真实读穿流程三轮通过。 |
| 文档片段 | 独立临时模块执行 `go test -mod=readonly -race -run '^TestNewUserCacheModelValidation$' -count=3 -v .` | README 原样片段十二分支三轮通过，构造全程零 Redis 连接；临时模块不进入项目依赖。 |
| 静态与模块 | `go vet ./...`、`go build ./...`、`gofmt -l .`、`go mod verify` | 均退出 0，格式列表为空，all modules verified；go.mod/go.sum 与起点逐字节一致。 |
| API 对照 | Go AST 对比 R11 基线和最终非测试源码的导出声明、类型、字段及签名 | 库 209 项、示例 21 项一致；错误原因与副作用另由人工调用链复核及 T11/R11 检查。 |
| 已知漏洞 | `go run golang.org/x/vuln/cmd/govulncheck@v1.7.0 -json ./...` | 符号级源码扫描 0 条 finding；数据库时间 2026-09-02T19:12:04Z，扫描工具未加入依赖。 |
| 注释 | 非测试 Go AST 中文注释扫描，逐文件人工核对 Go/Lua、测试与文档 | 扫描退出 1，38 条结构提示；逐项按下文逻辑块说明核对，没有用套话制造零提示。 |
| 交付检查 | 当前账本对照 `git ls-files`；`git diff --check`、`git diff --cached --check`、`git status --short` | 80 行无遗漏、重复或额外路径；差异检查无诊断，本轮交付已暂存，未创建提交。 |

最终源码 SHA-256 为 `1aa07bd0f44924c58c5d94b1b4abd7c057078c2fd426f483ed272d0c58b36a88`：对 76 个 Go/Lua/go.mod/go.sum 文件按路径排序，依次拼接路径、NUL、内容、NUL 计算。两组全测后源码指纹不变，后续只更新审查文档。基准本轮仅编译，未运行；不从测试耗时推算吞吐收益。

本机证据位于 `/private/tmp/tablecache-r11-0q2whok6`：起点副本与 index、四份分区账本、独立修复复核、原版失败日志、定向与全量日志、静态/漏洞/注释结果及最终哈希。`run-validation.py` 和各 `*-summary.json` 记录最终命令、目录和退出结果；这些临时材料不是发布资产。

### 注释与发布边界

- AST 的 38 条提示对应 `redis_store.go` 的 29 个 Lua 嵌入/执行值、`pipelineCmd` 两字段，以及示例七字段。资产块顶部说明来源与剥离目的，脚本头和调用入口说明协议；`pipelineCmd` 类型说明命令与业务 key 的对应关系。示例各类型就近说明记录来源、装配生命周期或请求限制。逐块复核后保留共享说明；测试文件按场景和断言人工审查。仓库没有项目自有 YAML。
- 本轮无需数据库迁移、缓存协议迁移或补偿任务。实际应用重新构建、重启后才取得库修复，本轮没有部署。历史索引协议升级仍须遵守 README 的停旧写入者、精确清理或切 namespace、允许范围内全量预热顺序。
- 本轮没有重跑 Redis 6.2 兼容组；Lua、Store 与依赖均未改变，前一轮结果只作为历史证据保留。哨兵切主、真实 Cluster 故障切换及 TLS CA/主机名校验未演练；不能把当前单机集成验证等同于消费者生产部署验收。示例 HTTP 仍需实际项目的鉴权与审计，不能直接作为生产管理服务部署。

## 逐文件账本（第十一轮）

下表与 `git ls-files` 的 80 个文件一一对应。T11/R11 均针对最终候选执行；测试文件记录实际断言对象，基准文件记录测量范围。本轮没有用旧账本代替重新阅读，也没有把历史修复重复计入成果。

| 文件 | 本轮核对的语义 | 修改或保留依据 |
| --- | --- | --- |
| `BENCHMARKS.md` | 重读历史候选、输入规模、每批与每项计量及真实网络和本地组装的测量差别；Go/Redis 版本和多轮波动必须随原数据解释。 | 保留历史数值和不确定性说明。本轮没有重跑基准，不能用本次构造校验、测试耗时或旧分配结果宣称当前吞吐提高。 |
| `LICENSE` | 核对 MIT 授权、版权保留及责任条款全文，未发现与本轮标准库反射使用有关的许可同步面。 | 保留原许可及版权。没有新增第三方依赖或复制外部实现，不改变分发条款。 |
| `README.md` | 从公开读取、刷新和删除说明复核 key 所有权、TTL、共同 guard、索引升级及取消预算；参与刷新计数与 Loader 次数有明确区分。根复核指出快速开始独立构造片段仍会捕获缺失模型。 | 同步普通 nil 和五类动态 nil 的构造检查，保持片段原有 fmt 错误风格。代码原样提取到独立模块做红绿编译与十二分支验证，不以文字要求调用者保证代替可执行检查。 |
| `REVIEW.md` | 核对当前候选、80 行账本、三类诊断、红绿测试及发布范围；历史轮次的源码指纹和消费者记录不能替代本轮验收。 | 置顶 R11 全仓复核与实际修复，保留前十轮历史；按路径校验无遗漏、重复及额外项，验证后复查源码与原有 index。 |
| `admin_response.go` | 逐项追踪错误链到安全结果码和文案；有明细时重算汇总，部分失败优先，原错误只保留在 Go 字段。key、顺序和重复项按调用结果保留，空明细为数组。 | 保留转换和公开包装职责。没有执行错误仅表示调用成功，不等于命中或存在源数据；未知错误不把原始下游文本写入 JSON。 |
| `admin_response_test.go` | 检查安全码、明细与摘要冲突、聚合错误、部分失败和 JSON 敏感文本断言；原错误在 Go 返回结构中仍能追踪。 | 保留各错误来源的独立断言，未把仅检查 Success 或错误文案当作完整汇总证明；无需为本轮构造校验修改响应测试。 |
| `example/admin_integration/main.go` | 从环境和直接 Config 到客户端、种子发现、Manager 与 HTTP 路由追踪初始化及失败 Close；核对 64KiB、100 项、规范 ID、TLS 端口和期限。发现接口包装 nil 模型被接受后在读穿中 panic。 | 仅在 NewUserCache 原校验旁补动态 nil 检查和原因注释，沿用原错误，不增加接口、helper 或 Recover。有效模型、拓扑、注册顺序和 HTTP 形状保持；示例未承诺信号驱动的优雅停机。 |
| `example/admin_integration/main_test.go` | 重读用户读穿、空值、全量与批次、HTTP 错误输出、拓扑回退和真实 TLS 路由断言。新回归检查普通 nil、五类动态 nil、六类有效值和构造零 Redis Dialer 调用。 | 在现有文件补公开构造测试，原版五项失败后修复转绿；复用既有 TestUserCacheFlow 证明合法模型实际缓存读写。自签证书跳过身份校验不能证明 CA 或主机名验证。 |
| `example/admin_integration/redis_deadline_test.go` | 两种客户端在真实 TCP 上收到 GET 后暂停响应，要求请求期限内失败，完成通知之后才检查 Dest 未变；解除阻塞后重新读取成功。 | 保留到达屏障、失败窗口和恢复断言，清理先解阻再关闭。该场景不保证无 deadline 的取消立即打断 socket，也不证明多主节点故障切换。 |
| `go.mod` | 核对语言 Go 1.26、toolchain 1.26.8 与生产、测试直接依赖的实际职责；本轮新增反射来自标准库，不引入模块或本机 replace。 | 版本与基线保持，不做无关 tidy；T11/R11、build 和 mod verify 均通过，已知漏洞扫描无 finding。 |
| `go.sum` | 阅读 56 条模块及 go.mod 摘要，核对没有本地工作区路径或本轮依赖增补；文件与 R11 基线一致。 | 与基线逐字节一致，go mod verify 通过；不为整理制造依赖差异。 |
| `lock_guard_test.go` | 辅助入口通过真实 Acquire 获取随机 owner，Cleanup 按原 owner 释放；manifest 提交也实际携带 guard。这个 helper 承担锁生命周期，不能按转发删除。 | 全文只读；核对 Store 锁脚本和使用方，没有改变公共或测试锁域。 |
| `manager.go` | 逻辑/物理 key 分离；批次领取及顺序；读穿初读/复用/回读；成员锁与前缀提交锁顺序；owner、代际、空值提交、删除和释放预算 | 发现续期失败仅格式化底层 error，和提交前 owner 复核的 Join 不一致；公开 RefreshByKey typed-error 红例证实迟到值拒写、取消及释放有效，Is/As 原因丢失；已复用 owner 复核的 Join 写法修复，定向及 race×3 通过。其余代码保留。 |
| `manager_concurrency.go` | 排队与 Loader 共用预算；取消与槽位同时就绪；迟到 nil/ErrNotFound 结果拒写；具体 Loader 错误保留；Loader 返回前持槽 | 已有取消回归覆盖实际生产分支；本轮正式回归及 race×3 让 Loader 取消后返回 Entry+nil，确认未写回；无源码修改。 |
| `manager_config.go` | 24h 操作预算、worker/SCAN 硬上限、毫秒 TTL、抖动溢出、续期间隔和等待乘法；仅可达跨 key 前缀路径校验 Loader/epoch 窗口 | 逐项核对构造与单次覆盖调用顺序；保留零值默认及错误优先级，无新缺陷。 |
| `manager_fields.go` | 字段复制清理；长度编码签名；fields capability/type/scope；partial Hash 多字段先于缺字段、强制增量；registry 先登记 | Loader 参数另有字段副本；Store HMGET 扩展契约要求只返回请求字段，因此不为违规 Store 新增冗余比对。保留。 |
| `manager_fields_performance_test.go` | 完整/缺/多/缺且多字段错误顺序；输入 slice/map/Overwrite 所有权；1/32/1000 字段基准 | 断言与 MapRange 数量判定对应；本轮不跑基准、不宣称新增吞吐收益。 |
| `manager_guard_regression_test.go` | 旧 owner 的普通/集合/marker/字段/全量提交拒绝；新值保留；未知拓扑/Ring；锁域、字段结果槽和 flight 碰撞；非法空容器 | 重新核对屏障位于真实提交前、错误状态及未修改旧值断言；公开入口与私有协议测试职责分别保留。 |
| `manager_input_ownership_test.go` | 初读后取消再复用调用方 ContextPolicy；空 Hash 非 string map key 的固定/全量路径；合法空集合回读与旧 TTL | 单 P fixture 明确放大已返回调用的异步参数窗口，typed key 验证经过公开 Store/Manager。无新修改。 |
| `manager_loader_cancellation_test.go` | 槽位与取消同时就绪的 64 次公开调用；迟到成功/NotFound/业务错误；目标/单次超时及 IgnoreCancel；锁和 slot 回收 | 既有断言区分业务错误与超时，后续正常刷新证明槽位可复用；本轮与错误链修复相关的两项取消测试已做 race×3，无槽位泄漏；未修改该文件。 |
| `manager_lock_cause_test.go` | 刷新/删除两层锁失效；Store 返回 canceled、Join(canceled,业务错) 或独立业务错；替代 owner 与旧值保留 | 现有用例针对提交取消错误链，不覆盖 RefreshLock 自身 typed error；R11 扩展 manager_test.go 的既有续期测试覆盖差异，本文件八种失锁/取消组合也做定向及 race×3。 |
| `manager_lookup_performance_test.go` | 固定/成员/前缀根的 Loader KeyParts 原位空段、非 nil 空 slice；公开回读；命中分配基准四选项 | 参数构造延迟至 Loader 未改变空段语义；基准仅量化 Manager 命中，不代替网络吞吐。保留。 |
| `manager_performance_test.go` | 慢首项不阻塞其余领取；并发峰值和每项一次；批次返回顺序/错误归属；取消后的 IgnoreCancel 全批执行 | Dest 各项独占，完成通道发布后读结果；已有真实 Redis 回读断言，不添加镜像调度测试。 |
| `manager_redis_benchmark_test.go` | single/Cluster 命中路径、每项独立 Dest、随机业务 key、限时精确清理、items/s 口径 | 全命中只创建业务 key，清理范围对应实际写入；本轮不启动压测。 |
| `manager_reuse_regression_test.go` | 旧 completed generation/cached value 在删除后失效；新 waiter 已观察旧 owner 后必须重新加载 | 屏障在读取证据后、标记发布前；结果/Loader 次数/锁/标记均有最终断言，防止只证明本次删除。保留。 |
| `manager_runtime_regression_test.go` | typed nil Store/client 构造失败；IgnoreCancel 不重试 Loader 自取消；scheduled/requested flight 分离 | 竞争通知来源实际 Acquire；回源次数与空值结果共同验证分离。IgnoreCancel 自取消用例定向及 race×3 通过，文件保留。 |
| `manager_state.go` | 全量起始代际位于提交锁内；整批 scope/type/duplicate/fields 校验；空集合替换及 keepKeys；业务/5 类元信息扫描且保留锁/epoch | Entry slice 复制、物理 keepKeys、Lua guard 传递及错误停止顺序均核对；不新增跨 key 事务承诺。 |
| `manager_state_regression_test.go` | 全量/成员交错与 epoch 重试；删除阻断旧快照；index 开关失信；字段负缓存重叠；单飞取消重开及覆盖隔离；快路径登记共同锁/500ms预算 | 重新读取全部屏障和结果断言；强协议 case 经过公开 Manager，私有 marker/代际 fixture 仅制造时序。leader 取消两项及内部超时用例定向与 race×3 通过，无新增数据一致性问题。 |
| `manager_test.go` | Items/JSON；五类型读写/真实空集合；刷新/删除及摘要；owner 完成标记；字段 scope；命名空间/保留根；全量/批次/metrics；取消、等待和测试 Store | 全文件重读；扩展既有续期用例为 owner mismatch、typed error、Store canceled/deadline 四种；原版后三种错误链断言失败，现版及 race×3 均通过，验证 Loader 一次、Is/As、取消原因、迟到拒写及锁释放。无新 helper。 |
| `production_safety_regression_test.go` | 核对快照 generation 先读、装饰 Store 读取不被绕过、跨实例 scheduled/requested 隔离、代际淘汰拒绝迟到写、字段正值清空重叠负缓存的终态断言；故障 fixture 仍区分真实 Redis 与伪 Store。 | 全文只读；通知/暂停屏障和 Loader 最终次数逐项核对；未把 Hook 次数解释为 Cluster 物理网络包数。 |
| `prometheus_labels_test.go` | 检查所有计量入口的非法 UTF-8 标签和负数样本，再检查合法中文标签仍可采样；另经 Manager 的二进制 key 读穿证明指标拒样本不会破坏业务成功。 | 保留计量结果与真实缓存结果的双重断言。非 UTF-8 Index 不被扩大成业务 key 禁令，单纯无 panic 不能替代后续采样与读写成功。 |
| `prometheus_metrics.go` | 重读 20 项注册元数据、AlreadyRegistered 类型与描述比较、标签顺序和 Curry 拒绝；最终桶切片在所有 Option 后复制。逐入口检查坏标签返回错误后丢样本、负值不倒扣及各计数时点。 | 未确认新缺陷，保留两个注册 helper 和两个记录 helper 的隔离职责。重复注册复用原向量及原桶，失败不承诺撤销此前注册，不新增回滚状态或通用注册框架。 |
| `prometheus_metrics_test.go` | 核对重复、倒序、NaN 桶拒绝，标准桶 Option 的输入复制，以及全部指标采样的名称、标签和值；重复实例累计值和空值错名不匹配有独立断言。 | 保留这些实际输出约束。没有把其它文件的中文标签、自定义 Option 或 Curry 回归混算成本文件覆盖，也不以序列数代替逐项值检查。 |
| `prometheus_options_test.go` | 自定义 Option 直接交出桶切片，构造后、首次采样前破坏原切片，三个直方图仍须保留原桶上界与单个样本；这针对延迟创建子指标的所有权窗口。 | 保留公开 Option 场景及采样后断言。标准 Option 自己复制输入不能替代此用例，也不把源码中的 nil Option 拒绝误称为本文件测试。 |
| `prometheus_registration_test.go` | CounterVec 和 HistogramVec 分别挑战标签倒序、部分 Curry 与完全 Curry；不兼容注册应返回错误且不创建样本。普通及前缀、固定标签包装的注册表检查重复累计。 | 保留两种向量与注册表包装矩阵，未发现需要改变的注册兼容规则。没有将描述相同误解为可以忽略 Curry 状态，也不宣称本文件覆盖任意自定义 Registerer 故障。 |
| `redis_cluster_integration_test.go` | 核对三类客户端/种子关闭、随机命名空间清理和实际子 Target 分片精确派生；Cluster 未带 tag 的全量入口拒绝，单 key/fields 仍可执行。测试 SHARDS 回退只识别不支持错误。 | 保留；T11/R11 均注入真实地址并执行，未跳过所需的 single/Cluster 分支。 |
| `redis_collection_performance_test.go` | 核对单双参数集合 127/128/129 与 255/256/257 批界、0/5000 成员、持久化、增量保留旧成员及失锁拒写；共享客户端在父 Cleanup 关闭、子数据先清理。 | 全文只读；未运行基准，也不根据缓冲区写法宣称吞吐改善。 |
| `redis_fields_batch_test.go` | 核对两个字段入口 255/256/257/10000 字段、过期 owner 首批拒绝、未请求字段/业务 TTL 不变、旧组合较长 TTL 不被截短。 | 全文只读；输入切片独立备份，断言读取实际剩余 Hash/registry，不以返回 nil 单独证明完成。 |
| `redis_fields_empty.go` | 业务与 registry 清理后同名、guard 重叠、空 fields/fieldsID、最小 TTL 和字段数量均在 Lua 前拒绝；HasFieldsEmpty 仅返回尚未到期的精确组合。 | 全文只读；定向覆盖组合独立到期、类型预检及实际清理；未增加 helper 或改错误顺序。 |
| `redis_fields_guard_regression_test.go` | 核对业务/registry 两端空白别名拒绝、空业务不能被建成 registry、正向回填后的精确字段删除与旧负缓存清除。 | 全文只读；三拓扑 fixture 使用同槽随机 key，另保留业务 TTL 与非请求字段断言。 |
| `redis_guard.go` | guard 复制/排序/去重、物理删除 key 不裁剪、同槽校验、覆盖写 NOSCRIPT 有限重放、拓扑缓存及完整空轮 SCAN；逐批 owner 校验不能变成客户端先查后写。 | 保留。无候选时允许无副作用结束；真实候选必须经过 guard，扫描期间写入仍由调用方协调。受控错误保留已确认删除量，不宣称整次删除事务。 |
| `redis_guard_pipeline_test.go` | 首条 EVAL 后续 EVALSHA、全量入口拒绝增量、失锁分类与 PipelineExecError 同时保留；实际检查旧值、新 key 缺失和新 owner。 | 保留。Hook 返回记录副本，Cleanup 先释放锁再关客户端；命令形状与实际数据断言各有职责。 |
| `redis_lua.go` | 剥离构建资产 BOM/文件头行注释，遇到正文即停止，保留正文字符串中的 `--`；不是运行期任意 Lua 解析器。 | 全文只读；`TestStripLeadingLuaComments` 本轮通过，未扩大语法承诺。 |
| `redis_lua_test.go` | 头部剥离用完整字符串比较；替换静态测试只证明 UNLINK 位于 RENAME 前，实际值/TTL 安全须结合公开集合测试，不能只凭文本匹配证明事务。 | 全文只读；头部用例定向通过，保留静态与动态断言各自职责。 |
| `redis_prefix_index.go` | 从 ReplacePrefix 预检、撤 ready、登记 keep、覆盖写、索引/SCAN 清理到重建验信；核对 64 分片、8 并发、64 命令批界、一次重放、删除计数和无损 key 派生。 | 保留。在线剪枝必须撤 manifest，权威对账后按恢复旧分片→登记 keep→commit→复核顺序恢复；普通无 tag 索引不能被误当成 Cluster 跨槽能力。 |
| `redis_prefix_index_binary_key_test.go` | 区分 keyspace 中哨兵同名业务 key 与 ZSet 保留成员；核对后项非法登记零 I/O、旧数据保持，以及空操作、TTL、guard 的错误优先级。 | 保留。精确 NUL 保留值只在独立实例测试；其它二进制成员仍通过公开登记、重建和删除。 |
| `redis_prefix_index_concurrency_test.go` | 首次 ZSCAN 前旧写入触发剪枝，四种入口分别拒绝或补扫；激活后旧租约过期、新 owner 完成替换，迟到旧写必须被拒绝。 | 保留确定交错。失信时检查部分计数、旧值、ready；失锁时检查批次元信息、新值与新 owner，再重新获取同域锁验证独立删除。 |
| `redis_prefix_index_guard_test.go` | 三拓扑覆盖 nil/空 guard、后项登记、空操作、短 TTL、旧 owner；同时检查零 I/O、业务与索引快照，无索引异槽批次不被误拒绝。 | 保留。合法路径持同一真实 guard 完成登记→替换→删除；直接调用方仍须选择共同锁域，不能复用同 owner 执行并发临界区。 |
| `redis_prefix_index_isolation_test.go` | 尾冒号不同 IndexKey 分开替换/删除；manifest 与 active/shard 角色覆盖后失信或 WRONGTYPE；旧布局不被新索引复用。 | 保留。不同角色子 key 及同槽断言有效；元信息重名允许先覆盖后受控失败，文档不承诺自动还原或迁移任意 IndexKey。 |
| `redis_prefix_index_performance_test.go` | Hook 只截断传输，保留参数构造、同槽验证、64 分片及单/跨批成员；另测单/双 guard 清理。 | 保留现有基准，未运行。本地组装成本与真实 Redis 吞吐不同，不从本轮全测耗时推导性能。 |
| `redis_prefix_index_pipeline_regression_test.go` | 第一批实际写入后删除分片，后批必须识别哨兵缺失，重放逐个检查全部成员；65 条命令分两批且第二批仍要求哨兵。 | 保留。首次失败、重放内容和 Pipeline 边界同时受断言约束，不以最终数量代替中途完整性判断。 |
| `redis_prefix_index_retention_test.go` | 成员登记早于 manifest、短 TTL prepare/commit 过期、1000 项积压两批重放仍失信，以及关闭索引后公开全量恢复历史遗漏。 | 保留。Redis TIME 与过期时钟配套推进；失败保留原业务值，慢对账后重新登记 keep，不能补哨兵即发布 ready。 |
| `redis_prefix_pattern_test.go` | 原字节转义 glob，含 NUL、非法 UTF-8 和全部元字符；公开 Manager 删除原始前缀时保留 Unicode 替换字符别名。 | 保留真实 single/Cluster 验证；miniredis 的 regexp 不能证明非法 UTF-8 模式正确。基准只编译。 |
| `redis_pruning_regression_test.go` | 字段 registry 和前缀分片分别从 1000 个旧成员中只剪 256 个，当前成员/哨兵保留，最终 745 项。 | 保留两个独立协议入口；相同数量不意味着相同状态规则，也不证明积压已清空。 |
| `redis_scan_raw_key_test.go` | 公开 pattern/ReplacePrefix 删除尾空格和 tab 原始 key，保留无空白别名及真实锁；失锁零删除，公共 DeleteKeys 仍清理输入。 | 保留三拓扑、两入口、两 owner 状态；纯空白/空 key 仅独立实例，成功必须自行扫到无候选并核对精确删除数。 |
| `redis_scripts/acquire_refresh_lock.lua` | NX 获取与竞争 owner 读取同一执行边界；同 owner 重放仅续租，前提是 owner 不被多个临界区复用。错误返回不转换成竞争成功。 | 全文只读；定向验证首次获取、同 owner 续租、其它 owner 竞争与 1ns 上调 1ms。 |
| `redis_scripts/delete_hash_fields.lua` | 先逐 guard 校验，再检查 Hash 类型和全部字段，最后按 256 参数 HDEL 并清空整个 registry；清理组合重叠是删除全部 registry 的原因。 | 全文只读；对照 Go 偏移 `g+2`、批界测试与失败前旧字段断言，未发现错位。 |
| `redis_scripts/fields_empty_registry.lua` | 按 Redis TIME 判断精确成员；最多剪除 256 个到期项，全部到期可整 key UNLINK；PTTL 按最晚组合设置，不由当前查询截短。 | 全文只读；组合先后到期及最终 registry 消失的定向测试通过。 |
| `redis_scripts/guarded_mutation.lua` | 校验 owner、类型、配对数量和写删冲突后提交；覆盖集合先构建临时 key，增量每批应用业务 TTL；guard、target、temp、delete 的偏移分别核对。 | 全文只读；不将多批 Lua 运行时错误误作回滚保证；公开参数先经 Go 预检，原始 Lua 不是导出输入契约。 |
| `redis_scripts/mutate_collection.lua` | Hash/Set/ZSet 增量仅改请求成员，256 为偶数保持参数配对；空增量仍执行 PEXPIRE/PERSIST，运行错误不撤回既有批次。 | 全文只读；定向复核增量失败不重试、1ms 精度及持久化行为。 |
| `redis_scripts/prefix_index_activate.lua` | owner 先验证，位图缺失/错类型/超长撤 manifest，SETBIT 返回旧位，最后续期；分片范围为 0～63。 | 保留。Go 只传合法整数分片，脚本旧位约束首批哨兵；不能将活跃位登记视为成员提交成功。 |
| `redis_scripts/prefix_index_add.lua` | 参数偏移、Redis 毫秒时间、256 成员批、先登记再有界剪枝、在线剪枝撤哨兵及 TTL，恢复模式允许保留完整性标记。 | 保留。错误不回滚先前命令；成员时间不是业务到期时间，在线修复不得伪装历史齐全。 |
| `redis_scripts/prefix_index_commit.lua` | 全部 owner、正 TTL、manifest 长度大于 8、位图 String 且 1～8 字节；续期并写 manifest 后仍由 Go 检查分片。 | 保留。类型与长度失败返回受控结果，不能因为 prepare 成功就省略提交时复核。 |
| `redis_scripts/prefix_index_prepare.lua` | 全量对账后持 guard 准备位图；缺失/损坏清 manifest 并返回 1，正常位图只续期返回 0，长度在脚本内读取一次。 | 保留。该入口不能用于在线证据丢失后的直接验信；准备、登记和最终提交保持分离。 |
| `redis_scripts/read_collection_limited.lua` | 可选完成代际在业务计数前 GET，规模和全读位于同一脚本；超过 limit 不执行集合全读，缺失仍保留代际。 | 全文只读；四集合低于/等于/高于上限及 miss 的定向断言通过。 |
| `redis_scripts/refresh_lock.lua` | 仅匹配 owner 才 PEXPIRE；正 TTL 和非空输入由公开入口校验，失配返回 false，不动后来者。 | 全文只读；对照 Acquire/Release 及 owner 转移测试，没有引入新的租约或自动重入规则。 |
| `redis_scripts/release_lock.lua` | GET 比较与 DEL 同一脚本，过期 owner 无法删除新 owner；没有把普通 DEL 暴露为锁释放。 | 全文只读；核对 Go 层空值处理、错误传播与 Cleanup 调用，客户端关闭仍由调用方负责。 |
| `redis_scripts/replace_collection.lua` | 全部本地参数验证后才触碰临时集合；每批短 TTL，完成后才释放旧 key/RENAME，空集合删除旧 key，TTL=0 在最终目标 PERSIST。 | 全文只读；定向验证非法 ZSet 分数保留原集合、无临时 key，以及覆盖和 TTL 行为。 |
| `redis_scripts/replace_fields_with_empty.lua` | 先校验 guard、全部字段及 Hash/registry 类型，随后 HDEL 和精确组合 ZADD；score 来自 Redis TIME，registry 到期时间取全体最晚组合。 | 全文只读；Go 偏移 `g+4` 与字段批界测试相符；类型错误前旧字段保留的定向用例通过。 |
| `redis_scripts/replace_with_marker.lua` | owner 和 marker/delete 冲突在 SET 前验证，SET 成功后按 256 key UNLINK，0 待删 key 不发空 UNLINK；永久和正 TTL 分支独立。 | 全文只读；重新核对现有两 guard、0/255/256/257/513 删除范围及未请求 key 保留断言。 |
| `redis_slot_test.go` | 使用真实 CLUSTER KEYSLOT 证明带两端空格的原始 key 与 guard 同槽，公开 SCAN 删除后检查业务消失、当前 owner 不变。 | 全文只读；该用例需要真实 Cluster，不拿纯函数校验代替物理槽验证。 |
| `redis_store.go` | 构造不接管客户端；全部 Entry 编码先于业务写删/索引登记；无 guard 多批可部分成功，覆盖才有 Store 额外重试；空 String 命中与缺失、集合原子上限、分页计数、TTL 溢出及输入复制逐分支核对。 | 全文只读；14 个基础定向函数覆盖此主链，未发现新的可触发错误，保留 preparedEntry 的编码/TTL 所有权职责。 |
| `redis_store_regression_test.go` | 逐项核对预检最后一项失败、编码一次、错误类型不覆盖原值、分页上限、字段 TTL、索引失信/SCAN 恢复、实际删除数和新 owner 保留；私有索引种子明确属于历史/故障快照。 | 全文只读；本轮定向执行其中 9 个基础函数，索引交错仅重新读断言，不重复归功历史修复。 |
| `redis_write_args_test.go` | 最终 EVAL 的 KEY/ARGV 布局、map 字段配对、ZSet 分数成员顺序、空/257 成员、编码一次和覆盖/增量重试分别验证；槽校验必须保留原始物理 key。 | 全文只读；3 个非基准函数本轮通过；基准未运行。 |
| `redis_write_preflight_test.go` | 四种集合按编码前原始数量拒绝超限，并分别断言 Encoder 与 Redis 命令均为 0；不能仅用最终 key 不存在推测未开始提交。 | 全文只读；四子项定向通过，未修改输入限制或故障断言。 |
| `refresh_response.go` | 核对每项刷新结果、安全错误转换及聚合错误保留；有明细以真实结果重算摘要，无明细接受外部摘要，顺序和重复 key 不折叠。 | 保留公开响应构造职责和空数组形状。有效空回源也可成功，不能把 Success 改成数据存在，或用全部成功明细覆盖整批错误。 |
| `refresh_response_test.go` | 重读全部成功、全部失败、部分失败、过时摘要、成功明细与整批错误并存，以及敏感错误不进入 JSON 的断言。 | 保留错误来源和汇总结果分别检查；原诊断仍可从 Go 字段取得。未确认与本次示例依赖校验有关的响应同步面。 |
| `response_performance_test.go` | 公开构造器断言非 nil 空数组、失败 key 顺序与重复项、摘要纠偏和仅摘要输入；基准按完整批次响应构造计量。 | 保留正确性断言与测量边界，未运行基准。不通过去重失败项、丢明细或把空数组变为 nil 减少分配，避免改变外部结果。 |
| `store.go` | 基础 Store 原子 guard 义务；AddIndex 共同 guard 与调用方协调责任；无锁多条可用；安全超集及多阶段非事务；可选 page/fields/prefix/metrics 能力 | 不将只读 wrapper 的能力集扩大为基础接口，不要求带 guard 后项错误整批回滚；保留已确认公开契约。 |
| `types.go` | Target 副本与静态配置；Loader 取消/快照；Fields/KeyParts 空值；Dest 命中、miss/empty 所有权；批量选项及聚合错误 Unwrap | 默认继承、显式覆盖和批次独立 Dest 说明与实现一致；自定义 Decoder 沿用调用方解码语义，无额外清空约定。 |

## 历史审查记录

<details>
<summary>展开前十轮修复、验证、账本与发布记录</summary>

以下为历史时点记录，其中的“本轮”和消费者状态均不指第十一轮。

## 第十轮范围与结果

2026-09-08 重新审查 table-cache 全部 80 个跟踪文件，覆盖生产 Go、15 个 Lua 资产、测试、示例、模块清单和文档。本轮只检查本仓库；下方折叠的消费者记录属于历史，未在本轮重新验证。

本轮以阅读和维护为目标，修改 25 个文件：平铺读取分支，合并重复遍历、批处理和客户端初始化，删除无职责的私有转发，补足逻辑块旁的预算、所有权、计数和失败说明。没有确认新的行为缺陷。导出声明、JSON、公开输入范围、错误优先级、Redis Key 与 Lua 参数/返回协议保持；未新增依赖、配置、生产接口或状态。

### 修改依据

| 入口与修改文件 | 整理内容与保留边界 |
| --- | --- |
| `manager.go`、`manager_state.go`、`types.go`、`store.go`、`manager_test.go` | `lookupReadResult` 平铺为成功、普通错误和 miss；负缓存、字段负缓存、真实空集合的探测顺序不变。合并正常条目的两次纯派生遍历，删除两个私有清理函数中未消费的 Target 参数。注释区分单轮 flight、Loader 排队预算、索引证据及参与刷新计数；移走测试中的名称翻译，保留场景原因。 |
| `redis_store.go`、`redis_guard.go`、`redis_prefix_index.go` | 批界使用 min，已保证非空的输入副本使用 slices.Clone；重试在本轮成功或耗尽时直接返回。合并相同 SCAN 分支，保留索引失信后已删除数的累加；去掉冗余 nil map 判断、局部声明和重复 key 派生。不改变 I/O 顺序、重试范围或 guard。 |
| 7 个 `redis_scripts/*.lua` 资产 | 两个字段脚本直接按 ARGV 窗口 HDEL，marker 脚本直接按 KEYS 窗口 UNLINK；仍先验证全部输入，每批最多 256 项。合并 registry 的相同删除分支，prepare 只读一次 String 长度，另外两个脚本仅校准注释。没有增加 Lua 回滚或全量原子性承诺。 |
| `prometheus_metrics.go`、两个响应文件 | 原两个注册 helper 接收公共配置，构造函数只保留各指标不同的元数据；独立对照 20 项注册的类型、名称、Help、桶、标签及顺序完全相同。响应仅补注释，说明 Success 与命中不同、明细优先汇总、保留顺序和重复项。 |
| `example/admin_integration/main.go` 与 4 个 Redis 测试文件 | 合并 single/Cluster 创建后的 PING 和失败 Close；删除示例及测试中只转发 SLOTS 的私有接口/函数和单调用点分片切片 helper。测试 DialHook 直接返回 next，补两个客户端 Cleanup。扩展既有 ReplaceWithMarker 公开回归，验证三拓扑、0/255/256/257/513 条旧 key、两个 guard、持久/到期 marker、失锁拒绝及输入不变。 |
| `README.md`、`REVIEW.md` | 增加源码阅读导航，校准指标与预算说明；主刷新路径、完成标记、释放锁和存活 waiter 新 flight 的期限分别描述。当前账本置顶，历史修复与发布证据折叠保留。 |

没有新建目录、文件或抽象。保留 Store 的可选能力、公开 Bool/RebuildPolicy 便捷函数、Redis 6.2 拓扑回退及编码/字段校验，它们仍承载接口契约、外部依赖隔离或独立验证职责。没有按单一调用方或注释数量判断是否删除。

### 问题分类

| 正常逻辑缺陷 | 极端运行条件 | 验证环境阻塞 |
| --- | --- | --- |
| 本轮未确认新的正常输入缺陷。代码变更是等价整理，字段/marker 批界和初始化失败由公开入口断言约束；没有将注释纠偏或中间数组删除计为 Bug 修复。 | 既有测试覆盖 owner 接管、索引过期/淘汰、命令失败、迟到 Loader、服务端收到 GET 后停响应。最终用例仍检查受控错误、原值/新 owner、部分计数、取消和恢复，代码处理符合预期。本轮未增加真实 Cluster 切主或整体断网演练，不扩大韧性结论。 | Manager 定向测试曾因未注入地址跳过两个真实 Redis 子项，已在下述三组全测执行。版本探测首次因宿主缺少 redis-cli 未启动；改用项目 go-redis 客户端 INFO 后取得真实版本。均未修改业务逻辑来绕过环境问题，最终无测试跳过。 |

### 最后一次源码修改后的验证

执行目录均为 `/Users/a0000/dnmp/www/table-cache`，使用 `GOWORK=off GOTOOLCHAIN=go1.26.8 GOCACHE=/private/tmp/tablecache-go-build`，实际工具链 Go 1.26.8、darwin/amd64。测试凭据由仓库外执行器注入；INFO 确认为 Redis 8.2.2 单节点和 8.2.7 Cluster。兼容组只把单节点切到独占 Redis 6.2.24，Cluster 仍为 8.2.7。

| 标记 | 命令与范围 | 结果 |
| --- | --- | --- |
| T10 | `go test -json -count=1 ./...`，库和示例全部测试 | 920 项测试及子测试通过，0 失败、0 跳过；库 11.608s，示例 2.674s。 |
| R10 | `go test -race -shuffle=20260908 -json -count=1 ./...`，同一范围 | 920 项通过，0 失败、0 跳过，无竞态报告；库 41.536s，示例 4.982s。 |
| C10 | 单节点改为 Redis 6.2.24 后执行 T10 命令 | 920 项通过，0 失败、0 跳过；库 11.407s，示例 3.520s。不代表验证过 6.2 Cluster。 |
| 静态与模块 | `go vet ./...`、`go build ./...`、`gofmt -l .`、`go mod verify` | vet/build 退出 0，无待格式化文件；all modules verified。go.mod/go.sum 与本轮起点逐字节一致。 |
| API 对照 | Go AST 对比 R10 起点与最终非测试源码的导出声明、字段、类型和签名 | 库 209 项、示例 21 项一致；实际返回/错误语义和 Lua 偏移另由人工差异复核及 T10/R10/C10 核对。 |
| 已知漏洞 | `go run golang.org/x/vuln/cmd/govulncheck@v1.7.0 -json ./...` | 0 条 finding，符号级源码扫描；数据库时间 2026-09-02T19:12:04Z，不保证未知漏洞不存在。扫描工具未加入模块依赖。 |
| 注释 | Go AST 中文注释扫描，人工复核全部 Go/Lua、测试、示例与文档 | 扫描退出 1、38 条结构提示，逐项归属见下文；未用补套话制造零提示。 |
| 交付检查 | 当前账本与 `git ls-files` 比较；`git diff --check`、`git diff --cached --check`、`git status --short` | 80 行无遗漏、重复或额外路径；差异检查无诊断，交付改动已暂存，未创建提交。 |

最终源码 SHA-256 为 `9b753dfa8ce826789294da2bc6abaf2db3bd96caa8bcf2696526cf693ebed684`：对 76 个 Go/Lua/go.mod/go.sum 文件按路径排序，依次拼接路径、NUL、内容、NUL 计算。三组全测和静态检查结束后逐文件复核，源码未变；后续仅整理文档。未运行本轮性能基准，不用测试耗时、循环或分配点数量推断吞吐收益。

本机证据目录为 `/private/tmp/tablecache-r10-1rjp38pz`，包含 R10 基线、精确差异、三组 `library-*-final.log`、`validation-summary.json`、静态/漏洞/注释日志和源码哈希。临时证据不是发布资产。测试只清理随机隔离 key；独占 Redis 6.2 在 DBSIZE=0、名称与任务标签核对后回收容器及卷，用户已有 Redis 服务保持运行。

### 注释取舍与发布边界

- 29 个 Lua 嵌入源/执行值由顶部资产说明、各脚本头和调用入口共同解释；AST 只将共享说明绑定第一个变量。7 个示例字段由紧邻类型说明数据来源、生命周期和请求约束。`pipelineCmd` 的两个字段由类型注释说明命令与业务 key 的对应关系；不重复翻译 key/cmd。38 项均按实际逻辑块核对，测试另按场景和断言全文审查。仓库没有项目自有 YAML 配置。
- 新注释说明原因、时序、所有权或失败范围；删去“减少往返”“强制终止”等超出实际断言的测试描述。局部变量不逐项补名称翻译，成熟依赖和有效公开扩展契约不因优化要求而替换。
- 本轮没有新增数据库迁移、缓存协议迁移或补偿任务。发布模块并重新构建、重启实际应用后才取得修改；历史版本跨索引协议升级仍须遵守 README 的停旧写入者、精确清理或切 namespace、全量预热顺序。本轮没有执行部署或业务缓存维护。
- 验证结论限定在上述候选、测试分支和 Redis 拓扑。Loader/自定义 Store 必须响应 context；哨兵切主、真实 Cluster 故障切换和 TLS CA/主机名校验仍未演练。示例 HTTP 服务是本机接入示范，不能直接作为带鉴权的生产管理服务。

## 逐文件账本（第十轮）

T10、R10、C10 三组最终全量验证各为 920 PASS，0 失败、0 跳过。基准仅编译，本轮未运行，不据代码简化或测试耗时推算性能收益。

下表与 `git ls-files` 的 80 个文件一一对应，按路径排序；记录当前 R10 的语义核对和实际修改，不将历史修复重复记为本轮成果。

| 文件 | 本轮核对的语义 | 修改或保留依据 |
| --- | --- | --- |
| `BENCHMARKS.md` | 核对基准输入规模、整批与单项计量、拓扑、运行版本及历史候选，区分客户端组装成本和包含网络的提交成本。已有比较结论仍须绑定原候选与测量条件，不能推广为所有读写场景。 | 保留既有数据和说明；本轮没有重跑基准，不将循环合并、Lua 副本减少或全测耗时解释为吞吐提升，也不改写历史结果使其看似来自当前候选。 |
| `LICENSE` | 核对 MIT 许可的授权、版权保留和责任条款，以及本轮依赖变化是否影响许可声明。 | 保留原版权和许可全文，与 R10 起点逐字节一致。 |
| `README.md` | 从快速示例和公开契约追到刷新、锁、代际、TTL、索引恢复及客户端期限，区分参与刷新的调用数与 Loader 执行次数。核对主路径、完成标记和释放锁各自的预算，避免把单轮期限写成整个调用的统一上限。 | 修正超时与指标口径，以 new(value) 简化示例，补充按真实入口组织的源码导航；保留既有协议升级和部署条件，没有增加配置、接口或迁移步骤。 |
| `REVIEW.md` | 核对既有修复、验证、发布条件和消费者历史记录，区分历史结论与本轮候选的证据。逐文件记录须覆盖当前全部 80 文件，不能用旧测试或工具提示数量代替本轮语义审查。 | 将本轮结论和 80 文件账本置顶，历史记录折叠保留，明确当前只检查 table-cache；最终命令、未覆盖范围与源码指纹单独记录，不把待发布写成已上线。 |
| `admin_response.go` | 核对安全结果码和文案、保留在 Go 字段中的原始错误，以及部分失败优先和有明细时重新汇总的规则。逐项 key 不二次规范化，输入顺序和重复项保留，空批次输出数组。 | 仅补结果来源和成功含义的注释：没有执行错误不等于缓存命中或源数据存在；保留公开构造器、JSON 形状及聚合错误处理，不因包装相似而合并职责。 |
| `admin_response_test.go` | 核对安全码映射、聚合错误与明细矛盾、部分失败优先，以及 JSON 不泄露敏感错误而 Go 错误链仍可追溯的断言。结构检查和结果来源检查约束不同的外部行为，不能相互替代。 | 保留现有公开响应测试和错误分支；不因两个响应构造器内部形式相似而删去测试，也不把只检查安全文案当作已经证明原始错误或汇总状态正确。 |
| `example/admin_integration/main.go` | 核对配置校验、两种拓扑创建、拓扑发现、Manager、HTTP 入口和停机清理，包含请求体及批次数量上限、规范 ID、TLS 端口和敏感错误输出。连接检查成功后才移交客户端所有权。 | 合并两种拓扑相同的 PING 与失败 Close，内联 SLOTS 回退，删除仅透传的私有接口和函数；客户端选项及关闭顺序不变，公开业务示例包装继续保留。 |
| `example/admin_integration/main_test.go` | 核对实际路由的读穿、全量与批次、空值、非法输入和安全错误输出；SHARDS 只有不受支持才回退 SLOTS。双端口 TLS 场景既检查节点选项，也通过真实握手和读写证明路由。 | 保留真实入口约束，承接本轮初始化合并；自签证书且跳过身份校验的测试不证明 CA 或主机名校验，也不能外推为真实 Cluster 故障切主验证。 |
| `example/admin_integration/redis_deadline_test.go` | 核对 GET 已到服务端后暂停响应，再以请求期限要求客户端有界失败；调用结束后 Dest 不变，恢复响应后仍能继续读取。单节点与单主节点 ClusterClient 分别覆盖各自连接路径。 | 保留服务端到达屏障、断言窗口和后续连接验证，清理先解除阻塞再关闭连接；这证明带 deadline 的读取边界，不承诺没有 deadline 的取消立即打断 socket。 |
| `go.mod` | 核对 Go 1.26、toolchain 1.26.8、生产与测试直接依赖及间接模块职责；本轮整理仅使用现有语言和标准库能力。 | 未改版本或新增依赖；按独立模块执行构建、依赖完整性与已知漏洞检查。 |
| `go.sum` | 核对 56 条记录均为模块或 go.mod 摘要，无本地路径及重复路径版本对。 | 与 R10 起点逐字节一致；go mod verify 校验全部模块，没有通过重新 tidy 制造无关差异。 |
| `lock_guard_test.go` | 核对测试 guard 使用随机 owner，经真实 Store 获取，并以独立上下文释放；索引提交夹具必须先持锁再提交 manifest。获取、提交和释放的顺序本身就是合法故障状态的前提。 | 保留两个夹具的职责和清理时序；它们承担真实锁生命周期与索引先决条件，不能作为无职责包装删除，也不能用私有历史构造证明公开无 guard 写入合法。 |
| `manager.go` | 核对构造、逻辑读取与物理写入权限、flight 隔离、锁内复用、回源提交、前缀代际与删除。miss 仍按整 key 负缓存、字段负缓存、真实空集合探测，错误即返，成功解码才计 hit。 | 平铺读取分支，合并无副作用的条目派生遍历，删除两层未消费的 Target 参数；保留空集合先提交、索引先登记和写删顺序，补正失锁、ready 与单轮预算注释。 |
| `manager_concurrency.go` | 核对 Loader 排队与执行共用子预算，槽位和取消同时就绪时再次检查；迟到成功值或 ErrNotFound 不能提交，具体回源错误保留。槽位直到回调实际退出才释放。 | 保留两次取消检查，它们约束不同竞态；同步调用不承诺强制终止忽略上下文的 Loader，也不改为后台 goroutine 提前释放槽位，后续请求仍依赖真实回调结束后复用资源。 |
| `manager_config.go` | 核对 Manager、Target、Entry 和单次覆盖的类型、TTL、抖动溢出、等待总量、并发及扫描范围，区分固定目标与前缀代际窗口。默认 Index 在物理前缀拼接前推导。 | 保留分层校验及整数除法防溢出说明；相似校验具有不同默认值和错误优先级，不能抽成统一校验器，也不让无关 Validate 方法介入当前构造或覆盖规则。 |
| `manager_fields.go` | 核对字段复制后清理、排序和去重，长度编码签名以及来源、覆盖配置的 flight 隔离；检查 HMGET 完整性、局部写回范围、字段空 registry 和索引前置登记。 | 保留签名、能力校验和局部写约束的独立职责；读取先检查能力，多余字段错误仍优先于缺失字段错误，不为缩短调用链改变字段所有权或错误顺序。 |
| `manager_fields_performance_test.go` | 核对字段完整、缺少、多余及两者并存时的错误优先级，并检查原 fields、map 和 Overwrite 不被修改。基准按不同字段规模分开测量，输入在计时循环外准备。 | 保留行为断言与基准的不同职责；这些用例约束字段规范化及调用方所有权，不能替换为只匹配实现细节的镜像测试，也不将组装成本解释为 Redis 吞吐。 |
| `manager_guard_regression_test.go` | 核对业务 Lua 前拒绝旧 owner、集合覆盖和增量、负缓存 guard、全量新 key、未知拓扑及锁域签名防碰撞；同时检查成员越界和空容器类型边界。 | 保留提交点的故障筛选和最终状态断言；Set 无序结果仅在比较时归一化，不改写 Store 夹具或放宽共同 guard 契约，不能用提前暂停代替实际提交边界。 |
| `manager_input_ownership_test.go` | 核对取消调用先返回后复用策略指针，完成通知证明后台已退出；固定目标与全量目标均通过公开刷新检查非法 Hash key 类型。旧值、TTL 和空集合 marker 必须同时保持。 | 保留调度、返回后变更和完成通道，它们分别证明异步输入所有权与执行结束；非法 Hash 回归不能简化为 helper 校验，也不以错误存在代替 Redis 未被改写的断言。 |
| `manager_loader_cancellation_test.go` | 核对回源前取消、槽位竞争、迟到值与空结果、具体错误优先、单次超时覆盖及 IgnoreCancel；清理完成后再次请求须成功。回调到期与调用方提前退出是不同边界。 | 保留实际 release 屏障和收到的子 deadline 断言，避免只靠最终超时报错证明覆盖生效；旧值、TTL、marker、锁和 Loader 次数共同约束迟到结果不得写回。 |
| `manager_lock_cause_test.go` | 暂停在首次 Store 变更后让原租约过期，由新 owner 获取同锁，再执行旧 owner 续期 Lua 触发取消；刷新和删除分别核对 canceled、lost 与具体 Store 错误。 | 保留故障夹具和释放完成屏障，检查旧值、新 owner 及 Loader 未执行；它证明错误可识别性，不代表真实网络中断演练。 |
| `manager_lookup_performance_test.go` | 核对默认读穿传给 Loader 的多段及空段 KeyParts，固定和全量目标仍给非 nil 空切片；结果经通道发布并通过最终回读核对。命中基准区分目标类型、空占位和单次覆盖。 | 保留参数与回读的公开行为检查；去掉网络的命中基准只描述本地查找成本，不能作为真实 Redis 吞吐，也不能把固定目标的空切片改成 nil 来减少表面分配。 |
| `manager_performance_test.go` | 核对首项慢时其它条目仍有进展、并发峰值、每项恰好执行一次及结果槽所有权；取消后的 IgnoreCancel 批次仍按约定执行。固定 key 范围与纯调度基准分别承担不同检查。 | 保留初组满槽和慢项释放屏障，分别证明并发上界与后续进展；每项独立 Dest，不能用 sleep 或共享目标简化测试，也不据本轮遍历合并声称性能收益。 |
| `manager_redis_benchmark_test.go` | 核对真实单节点与 Cluster 的整批命中模型、固定同槽 key、独立 Dest、初读代际开关，以及计时外初始化和限时精确清理。网络、连接池与协议解析都属于该基准的测量范围。 | 保留单槽模型与独立清理，不把它解释为 Cluster 均匀分片或 Loader 回源吞吐；输入规模和计量单位保持，避免和去网络的本地基准合并后丢失成本边界。 |
| `manager_reuse_regression_test.go` | 核对复用证据捕获后另一 Manager 完成前缀删除，新 waiter 在删除后实际观察旧 owner；旧调用回读 miss，新 waiter 必须重新回源。缓存值与完成代际是两种独立证据。 | 保留 miss、证据捕获及 owner 观察三个屏障，不合并为通用等待；通道发布隔离 goroutine 输出，终态同时约束旧调用与新调用，避免只验证其中一方就漏掉复用污染。 |
| `manager_runtime_regression_test.go` | 核对类型化 nil Store/client 在构造期拒绝、IgnoreCancel 不把 Loader 自行取消当成重试原因，以及定时和主动刷新使用不同 flight。两种来源仍必须竞争同一 Redis 锁。 | 保留用于证明不应调用的测试 panic，不将其视为生产退出路径；第二次锁申请与最终回源次数分别证明来源隔离和分布式串行，不能删去其中一个观察点。 |
| `manager_state.go` | 核对短提交锁内采样、整批 Entry 的范围、类型、覆盖、重复和字段预检，以及普通值和空集合的提交次序、KeepKeys 与全量清理范围。条目复制仅为浅副本，不拥有深拷贝 Value 的保证。 | 将重复 key 必须在整批提交前检查的原因移到逻辑块旁；保留字段校验顺序、全量替换和 marker 策略 helper，避免改变错误优先级或扩大事务承诺。 |
| `manager_state_regression_test.go` | 核对全量、成员和删除交错，缓存及完成代际的复用，覆盖 Loader 的独立 flight，存活 waiter 重开后合并，以及字段、空集合和索引故障顺序。锁和代际变化须对应真实操作。 | 保留各场景专属屏障、失锁后不发布标记和尽力发布失败仍回读的终态断言；现有计时用于轮询或观测，不通过调整错误预期或计数掩盖并发行为变化。 |
| `manager_test.go` | 核对展示、命名空间、刷新读穿与批次、分层锁、代际、索引和 SCAN、元信息同槽、空集合、日志指标及注册拒绝；逐个检查记录夹具与计时用例实际证明的边界。 | 删除局部变量翻译式注释及多余循环变量副本，将故障和锁证据说明靠近构造位置；纠正超出断言的抖动、强制终止和性能表述，不改测试名称、断言或超时。 |
| `production_safety_regression_test.go` | 核对延迟锁和通知锁、装饰 Store 的读取保护、总预算、owner 快速窗口、非法配置及类型化 nil、代际丢失和字段负缓存重叠。各观察点须对应真实入口或可选扩展能力。 | 保留通道和 Store 包装的依赖隔离职责，不把有用途的测试能力当作无用层删除；重试次数和原错误链仍受断言约束，不为匿名字段逐项补名称翻译。 |
| `prometheus_labels_test.go` | 核对无效 UTF-8 Index 经各指标入口及 Manager 读穿时不会使成功缓存请求失败，负数样本不倒扣计量，后续合法中文标签仍可采样。标签错误与业务 key 合法性是不同边界。 | 保留真实读取和后续合法采样的断言，不把标签丢弃改成 Manager 输入禁令；单纯证明没有 panic 不足以替代采样仍可用及业务调用成功的检查。 |
| `prometheus_metrics.go` | 核对20 项指标的注册顺序、名称、说明、标签、桶及重复注册兼容，包含配置切片所有权和坏标签、负计量处理。基础命中与逻辑最终状态不同，参与刷新也不等于回源次数。 | 用原两个注册 helper 收口公共配置，构造器只列差异元数据；逐项保持注册描述与失败顺序，仅补计数口径原因，没有增加指标、helper、状态或失败回滚机制。 |
| `prometheus_metrics_test.go` | 核对非法桶在构造期拒绝、标准桶选项复制输入，以及基础、扩展和读取链路的逐项采样与重复注册累计。标签匹配同时检查名称和值，空值不能让错误标签名蒙混通过。 | 保留这些外部输出断言以约束注册整理；匹配 helper 不能只读取 map 零值，指标名称、标签和采样数值各有检查职责，不用序列数量代替完整匹配。 |
| `prometheus_options_test.go` | 核对自定义 Option 直接赋桶切片后，调用方在首次采样前破坏原桶，三个直方图仍保留原三桶、正确上界和单个样本。可写配置与延迟建桶共同形成需要隔离的所有权边界。 | 保留公开扩展入口和采样后的桶断言；标准桶选项自身复制输入不能替代该场景，也不能仅比较构造完成时的数值就认为后续采样不再受调用方修改影响。 |
| `prometheus_registration_test.go` | 核对计数器与直方图分别拒绝标签倒序、部分及全部 Curry，且拒绝时不创建样本；普通和前缀、固定标签包装注册表重复构造后，原序列和累计值仍须保持。 | 保留注册校验顺序与已有向量复用，不增加失败回滚状态；拒绝不兼容定义和保留已有样本是不同断言，不能仅检查构造返回错误就宣称共享注册表未受影响。 |
| `redis_cluster_integration_test.go` | 核对环境加载、拓扑回退、地址映射、master 顺序、PING 失败关闭，以及清理实际目标的全部索引分片。清理依赖连接仍有效，不能只删基础前缀就认为元数据已经释放。 | 删除单次使用的分片列表 helper、SLOTS 接口和透传函数，直接遍历64 个分片并取命令结果；错误包装与清理后关闭顺序保留，ready 和安全超集说明靠近使用处。 |
| `redis_collection_performance_test.go` | 核对客户端关闭、随机同槽清理、反射 Hash 输入、四种集合单双参数批界、空与大集合、增量保留和失锁拒写。公开读取后的内容及 TTL 必须证明实际提交结果。 | 保留完整提交与反射编码两个测量对象，初始化不混入计时循环；不把客户端组装结果外推为服务端吞吐，也不为合并基准牺牲类型、空值或批界断言。 |
| `redis_fields_batch_test.go` | 核对字段删除和字段负缓存两个公开入口跨越批界及达到字段上限时的行为，包含原输入不变、失效 owner、保留字段和旧组合较长 TTL。随机同槽 key 与精确清理保证测试隔离。 | 保留公开状态回归，用它约束 Lua 改为直接参数窗口后的实际结果；不另写只复刻索引偏移的镜像测试，也不以错误返回代替旧字段和 registry 未变的断言。 |
| `redis_fields_empty.go` | 核对三个字段入口的清理规则、业务与 registry 同名拒绝、字段上限、毫秒 TTL 下限、owner 和同槽预检，以及 Lua 参数位置。调用方字段切片必须先复制再规范化。 | 保留两个写入口各自的参数和错误顺序，避免公共构造隐藏边界；同名拒绝不能由后续类型检查替代，空业务 key 和 registry 的角色仍明确区分。 |
| `redis_fields_guard_regression_test.go` | 核对业务 key 与 registry 清理后同名必须拒绝，空业务 key 不能被误建为 ZSet；正常替换、回填和字段删除须保持保留字段及原有过期语义。别名检查先于实际副作用。 | 保留公开入口、旧值和 TTL 的联合断言；类型检查只约束数据类型，不能替代角色别名预检，也不为了缩短测试而仅断言错误类型、忽略 registry 是否被创建。 |
| `redis_guard.go` | 核对 owner 清理与冲突、原始物理删除 key 的复制和精确比较、参数顺序、同槽预检及 EVAL/SHA 重放。失锁保留批次诊断，SCAN 以完整一轮无候选结束，失败返回确认删除数。 | 仅合并独立 err 声明与 guard 赋值；保留编码、预检、提交和有界重放的职责，不能因 helper 相邻而合并，也不让公开输入清理再次作用于 Redis 枚举结果。 |
| `redis_guard_pipeline_test.go` | 核对每批首条 EVAL、其余 EVALSHA，增量全量条目拒写，以及失锁同时保留错误分类和失败 key 元信息。旧业务和新 owner 必须保持，不能只检查脚本命令形状。 | 移除 DialHook 纯转发闭包，用 slices.Clone 返回受锁保护的记录副本，补两个客户端清理；锁先释放、连接后关闭、服务器最后退出，保留资源依赖顺序。 |
| `redis_lua.go` | 核对 BOM、头部空行及注释剥离，遇首条语句停止，未出现头注释时保留原空行和脚本摘要。资产处理不能误删正文中的注释或字符串，也不能无意改变脚本缓存身份。 | 保留 stripped 状态，它区分只有空行与确实剥离头注释两种情况；不单凭正文偏移改写算法，避免看似简化却改变没有头注释资产的字节结果。 |
| `redis_lua_test.go` | 核对头注释剥离后正文字符串和内部注释保持，嵌入资产已经过正确处理，集合异步释放位于重命名之前。资产字节和命令顺序分别承担构建完整性与发布语义约束。 | 保留字符串级检查，不将它描述为真实 Redis 数据验证；状态变化仍由集合公开读写测试承担，不能因为脚本已被集成执行就删除对剥离边界的独立检查。 |
| `redis_prefix_index.go` | 核对预检、撤销 ready、预登记、覆盖写、索引或扫描清理与重建提交顺序，包含分片及批次上限、在线有限重放、保留期和末尾验信。索引失信补扫须累加已经确认的删除数。 | 合并重复 SCAN 分支，去掉 nil map 冗余判断，改用 slices.Sort 并复用 active key 派生；保留协议职责，v2 注释只指旧尾冒号布局，不暗示任意历史输入可在线迁移。 |
| `redis_prefix_index_binary_key_test.go` | 核对 keyspace 中真实哨兵同名 key 与 ZSet 内部成员的区别；保留值经 AddIndex、后项登记、Entries 或 KeepKeys 输入均须在副作用前拒绝。空操作和 TTL、guard 优先级另有约束。 | 保留 Redis 状态与零 I/O 的双重断言，不把纯写入二进制 key 一并禁止；无法加随机前缀的精确保留值仅用独立实例，避免触碰共享服务中的同名数据。 |
| `redis_prefix_index_concurrency_test.go` | 核对首次 ZSCAN 与激活后首批成员的真实到达点，观察失信错误、部分计数、补扫和旧 owner 拒写。当前 owner、新快照及批次错误元信息共同证明交错的终态。 | 保留确定性 hook 和逐分支断言，不以 sleep 替代提交边界；绕过共同锁域的旧 writer 夹具属于历史故障模型，不能据此宣称合法共同 guard 并发存在缺陷。 |
| `redis_prefix_index_guard_test.go` | 核对无 guard、空 guard、后项无 guard 和短 TTL 在首次 I/O 前拒绝，旧业务、锁、manifest、位图及成员保持。正常共享 guard 覆盖登记、全量替换和删除，无索引异槽批写仍有效。 | 保留类型快照与命令计数，它们分别约束已有状态和未发生副作用；不以补测试锁为名放宽共同锁域要求，也不让索引 gate 误伤无索引公开写入。 |
| `redis_prefix_index_isolation_test.go` | 核对尾冒号不同索引经公开替换和删除互不串扰，manifest 覆盖位图或分片后拒绝缺失证据的操作。修复位图覆盖另一 manifest 时，后者必须随即失信。 | 保留角色覆盖与历史混合分片场景；旧格式断言仅证明尾冒号布局不复用，不能扩张为任意 IndexKey 的在线迁移承诺，人工历史态仍由独立实例控制。 |
| `redis_prefix_index_performance_test.go` | 核对基准保留 Eval 参数构造、每分片单批或跨批成员、guard 参数及本地 Cluster 槽预检，Hook 只截断传输。另一个基准区分单锁和双锁的输入复制与排序。 | 保留两个独立测量范围，不把无连接的组装成本解释为 Redis 执行或网络吞吐；批次与锁场景仍对应真实内部调用，不新增泛化基准框架或共享可变输入。 |
| `redis_prefix_index_pipeline_regression_test.go` | 核对首批写入成员和哨兵后才注入淘汰，后批必须拒绝缺失哨兵，重放结束逐个检查成员。命令跨 Pipeline 边界时，后续批次仍须延续同分片完整性要求。 | 保留记录与故障注入各自职责，不能只比较最终成员数量而忽略首次拒绝；nil require map 和跨批条件继续由现有场景约束，不抽成隐藏执行顺序的通用夹具。 |
| `redis_prefix_index_retention_test.go` | 核对成员登记与 manifest、ready 的时间差，积压剪枝后的有限失败、旧业务保留及后续重建；慢对账后必须重新登记 keep，提交前证据过期不得发布 ready。 | 保留 Redis 时钟和 TTL 推进的配对，以及关闭索引后扫描修复历史遗漏的路径；时间控制用于具体保留期边界，不把补回哨兵或重放成功当成历史完整性证明。 |
| `redis_prefix_pattern_test.go` | 核对非法 UTF-8、NUL、中文及 glob 元字符按原字节转义，Manager 删除原始字节前缀时须保留 Unicode 替换字符别名。清理范围同时包含业务 key 与本次生成的元数据。 | 保留真实 Redis 的非法字节模式验证；miniredis 使用正则的实现不能承担这一证明，也不以普通中文用例替代二进制边界，字面转义基准与删除回归各自保留。 |
| `redis_pruning_regression_test.go` | 核对字段 registry 和前缀索引分别最多剪除固定数量的历史成员，当前有效组合或哨兵仍保留。两组剩余数量虽然相同，但数据来源、入口和完整性协议并不相同。 | 保留独立公开或内部协议入口，不抽成只比较数量的通用包装；数字断言用于约束单次清理上限，不能扩张为一次维护已清空积压或证明所有业务 key 均已过期。 |
| `redis_scan_raw_key_test.go` | 核对尾空格或 tab 的物理 key 与无空白别名、guard 本体与其后缀 key 的区别；成功精确计数并自行结束，失锁保留数据和新 owner。公开删除输入仍清理且不改调用方切片。 | 保留两种删除入口和不同 owner 场景，空 key 与纯空白 key 用独立实例；不因原始扫描修复放宽公开 pattern、KeepKeys 或 DeleteKeys 的既有规范化契约。 |
| `redis_scripts/acquire_refresh_lock.lua` | 核对单锁 key、owner 和毫秒 TTL，首次设置与已有 owner 的返回协议；相同 owner 重放可以续期，响应丢失后的再次执行仍能确认原租约身份。锁竞争与请求重试不能混同。 | 保留相同 owner 分支及0/1 返回含义，不简化为普通 SET NX 失败；该分支承担幂等获取责任，删除会改变网络结果未知时的判断，不能只看正常首次获取用例。 |
| `redis_scripts/delete_hash_fields.lua` | 核对 guard 数量、owner、字段存在、Hash 类型及全部字段非空预检，随后删除字段并清除 registry，返回实际删除数。所有校验仍在首批写入前完成。 | 删除中间字段数组，直接展开 ARGV 的256 参数窗口；保留请求顺序、批界、原子执行范围和返回求和，不把输入为空变成成功，也不先删部分字段再验证后项。 |
| `redis_scripts/fields_empty_registry.lua` | 核对组合签名、Redis 毫秒时间、score 严格晚于当前时间才命中，以及最多剪除固定数量的旧组合。整个 registry 以最晚组合到期时间续期，不能使用当前查询组合缩短它。 | 合并空 registry 与全部过期时相同的删除分支；依赖 Lua 短路避免访问空结果，保留后续剪枝与最晚到期处理，不改变临界毫秒的命中判断或组合独立性。 |
| `redis_scripts/guarded_mutation.lua` | 核对 guard 偏移、无写完整头部、各类型值数量、成对参数、临时 key 与待删别名，以及逐批 TTL。覆盖旧值不计入返回删除数，运行时错误不承诺回滚此前命令。 | 仅删除重复解释每批 TTL 的局部注释，保留函数旁失败语义和临时对象回收说明；编码、批界、空集合、持久化及覆盖后删除顺序均不变，不合并两种过期职责。 |
| `redis_scripts/mutate_collection.lua` | 核对单业务 key 的类型、TTL 和值参数，增量分批写入后立即应用过期策略，空输入也须更新 TTL。调用方不能因脚本形式相似而对增量结果未知的操作整批重放。 | 只把历史批界措辞改为当前256 参数约束；保留末尾 TTL 调用，它承担空增量的持久化或续期，不能因非空批次已经设置过期时间而作为重复代码删除。 |
| `redis_scripts/prefix_index_activate.lua` | 核对 owner 先检查、位图缺失或损坏时撤销 manifest、登记活跃位后返回原位及最终续期。旧位决定后续成员写入是否必须已有哨兵，不能仅凭新位判断历史分片完整。 | 保留现有顺序和协议注释；位图恢复不等于全量提交，无 guard 参数只服务历史或故障夹具的私有入口，公开实际登记仍受 Go 层共同 guard 检查约束。 |
| `redis_scripts/prefix_index_add.lua` | 核对参数偏移、开关、Redis 毫秒时间、当前成员先登记再剪枝及固定剪枝上限。在线剪枝须撤销哨兵，全量恢复才可保留；返回错误不回滚已经完成的命令。 | 保留当前流程，不将补回当前成员当作历史完整性证明；成员登记时间不等于业务到期时间，有限重放耗尽仍须保持失信，不能为让维护成功而跳过哨兵规则。 |
| `redis_scripts/prefix_index_commit.lua` | 核对必须持 guard、正 TTL、manifest 长度超过位图上限，以及位图的 String 类型和1～8 字节范围。此脚本只提交位图与 manifest，全部分片哨兵仍由 Go 复核。 | 保留长度和类型防护，不因已在前阶段建立位图而删去提交时校验；不能把成功写 manifest 直接解释为 ready 可发布，也不接受旧短版本值与位图混淆。 |
| `redis_scripts/prefix_index_prepare.lua` | 核对全量对账之后才允许准备索引，无效位图先撤销 manifest，正常位图只续期。类型与长度判断处在同一原子脚本内，中途不会被其它请求修改。 | 将重复长度读取收为一次 STRLEN，非 String 按长度零进入原无效分支；保留初始化和续期的不同返回与副作用，不将在线证据丢失直接修复成可信索引。 |
| `redis_scripts/read_collection_limited.lua` | 核对可选完成代际先读取，再按集合类型取得数量，超过限制时不全量读取；miss、过大和命中各自的数组形状须与 Go 解码对应，Hash 和 ZSet 保留成对返回。 | 保留四种类型的计数与读取分支，它们使用不同命令和结果结构；不加入动态命令抽象，也不把先检查容量改为读完后截断，避免失去单次脚本的规模保护。 |
| `redis_scripts/refresh_lock.lua` | 核对单锁 key、owner 和毫秒 TTL，只有当前值匹配才续期，缺失锁或旧 owner 返回零。读取身份与应用过期处在同一脚本，不能被其它持有者的接管穿过。 | 保留简短脚本及协议说明，不将其替换成客户端先 GET 后 EXPIRE；返回零是受控失锁证据，不能当成无需处理的空操作，也不与获取锁的幂等续期分支混用。 |
| `redis_scripts/release_lock.lua` | 核对单锁及 owner 参数，只有值匹配时删除，返回值区分释放与已经失效；旧调用不能删除同一 key 上的新 owner。身份比较和删除必须保持原子执行。 | 保留小锁使用同步 DEL 的职责，不为统一样式改成大集合的异步清理流程；也不拆成客户端读取后删除，避免在两条命令之间让新租约被旧持有者释放。 |
| `redis_scripts/replace_collection.lua` | 核对类型、成对参数和 score 预检，临时集合按有界窗口构建并逐批设置回收 TTL，完整后异步释放旧值并重命名。最终 TTL 为零时持久化，与临时对象回收不同。 | 保留临时对象存在性检查及两阶段过期策略，不删失败后自动回收的防护；覆盖前的全部预检、空集合清理和原值发布顺序不变，不能把临时构建当作原值增量写入。 |
| `redis_scripts/replace_fields_with_empty.lua` | 核对全部 owner、组合、TTL 和字段预检，再检查 Hash 与 registry 类型后删除字段；Redis 时间计算组合到期，最晚到期控制整 key TTL，剪枝保持有界。 | 删除中间字段数组，直接展开原参数窗口；全部字段检查仍先于首条 HDEL，保留两个额外参数造成的偏移及请求顺序，不缩短其它组合的较长有效期。 |
| `redis_scripts/replace_with_marker.lua` | 核对 owner、TTL、marker 与待删 key 的别名，先设置 marker 再删除旧值，返回待删列表的实际删除总数。命令运行错误不回滚前面的成功副作用。 | 将逐 key 数组和尾批分支改成直接展开有界 KEYS 窗口；原有批界、逐项参数顺序和确认删除数求和不变，没有待删项时仍不发 UNLINK，不增加回滚或全批事务承诺。 |
| `redis_slot_test.go` | 核对真实 Cluster 中原始空白 key 与以完整字节作 tag 的 guard，写前用 Redis 槽号确认夹具，再通过公开模式删除。业务 key 精确消失而 owner 保留，清理仅涉及本次两个 key。 | 保留从 SCAN 到原始物理 key 再到 Lua 的完整调用路径；私有字符串表只能检查本地算法，不能代替服务端槽位与公开删除的联合断言，也不规范化枚举结果。 |
| `redis_store.go` | 核对构造、完整编码预检、索引先登记、guard 分支、批次失败诊断、快照错误顺序、读取限额、反射输入及 TTL。无锁重试和删除计数必须区分已确认结果与结果未知。 | 用 min 合并批界，以 slices.Clone 表达 pending 所有权，重试成功或耗尽直接返回并删除 lastErr；清除字段复述注释，保留各类型读取和编码规则，不改错误优先级。 |
| `redis_store_regression_test.go` | 核对公开变更、marker、锁、TTL、分页、编码与别名，区分历史索引种子和真实公开路径；拓扑缓存、淘汰恢复与原子集合读取各有终态约束。失败回归须检查旧业务及索引。 | 将已有 marker 场景扩展为三拓扑公开状态检查，移除故障 Hook 的纯转发闭包，补注故障和包装客户端边界；保留私有历史 seed，不把它解释为公开无 guard 合法。 |
| `redis_write_args_test.go` | 核对四种集合最终 EVAL 参数、临时 key 同槽、空与跨批参数配对顺序、编码一次和增量不重放；原始槽 tag 输入不修改，空物理 key 也参与比较。 | 保留私有参数表与公开重试回归，它们分别约束编码协议和外部副作用；不因数值槽号偶然碰撞而放宽同槽文本规则，也不再次裁剪用于 Redis 哈希的原字节。 |
| `redis_write_preflight_test.go` | 核对大集合在编码与命令发送前拒绝，命令统计必须为零；原生复杂成员使自定义编码器次数能够反映真实执行，而不是被现成标量捷径绕过。预检要覆盖所有集合类型。 | 将 DialHook 改为直接返回 next，删除无操作闭包和对应导入；保留单命令与 Pipeline 计数，不以只得到容量错误替代零 I/O、零编码的前置拒绝证明。 |
| `refresh_response.go` | 核对聚合与单项错误各自保留，有明细重新计算汇总，无明细接受外部摘要；输入顺序、重复项和空数组形状不变。成功只表示没有刷新错误，允许有效空回源。 | 仅补明细来源与重复项不合并的说明，保留公开名称、JSON 和错误结构；不把执行成功改成数据存在，也不由聚合错误覆盖原本应报告的部分失败状态。 |
| `refresh_response_test.go` | 核对全部成功、全部失败、部分失败、过期摘要，以及成功明细不能掩盖整批错误；JSON 隐藏原始敏感错误，调用方仍可从 Go 结果取回诊断。汇总和错误来源分别参与结果判断。 | 保留各错误来源与输出形状断言，不合并成只比较 Success 的用例；有明细重算和无明细保留摘要是不同入口契约，不能只测正常明细分支。 |
| `response_performance_test.go` | 从公开构造器核对非 nil 空数组、失败 key 的重复和顺序、纠正过时摘要及仅摘要输入。基准以整批响应构造计量，不能把批次规模或明细输出从工作量中隐藏。 | 保留外部行为断言和整批计量边界，不将空结果统一成 nil，也不去重失败明细来减少分配；性能部分与响应正确性分开理解，不能由编译结果推算收益。 |
| `store.go` | 核对基础与可选 Store 能力、共同 guard、分页和负缓存、元信息快照存在位、拓扑探测及编解码并发约定。可选接口仍承载真实扩展能力，不能因某路径未使用而删除。 | 仅澄清参与刷新计数包含 waiter 和复用，不等于 Loader 次数；与 Manager 记录点一致，未增加方法或 guard 要求，也不改变公开错误和实际删除数契约。 |
| `types.go` | 核对目标、加载参数、覆盖选项、批次与读取结果、分页、Entry 的覆盖和 TTL，以及汇总顺序和非 nil 失败列表。Loader 可被并发调用，字段和结果所有权须按公开约定理解。 | 仅说明 LoaderTimeout 包含等槽、nil Loader 支持只读或单次覆盖；保留 JSON、导出名和 nil/空形状，Bool 与 RebuildPolicy 仍是公开便捷接口，不能因新语法可替代而删除。 |

## 历史审查记录

<details>
<summary>展开前九轮修复、验证、账本与发布记录</summary>

以下保留执行当时的记录；其中的“本轮”和消费者状态均指对应历史时点，不能替代第十轮验证。

## 第九轮范围与结论

2026-09-08 按项目重新读取 table-cache 的全部 80 个文件，覆盖生产 Go、15 个 Lua 资产、测试、示例、模块清单和文档；逐文件账本见下文。当前范围仅 table-cache，历史消费者记录不属于本轮结论。

本轮优先核对逻辑块注释，再追踪真实读写、锁与索引、取消、错误及资源释放。确认并修复原始 key 被裁剪导致的误删和同槽误判，修复示例 Redis 客户端未使用请求期限，并补足失锁取消错误的原因。导出声明、JSON 字段、公开输入清理规则、Lua 参数与内部 v2 协议不变。未新增依赖或配置字段；仅新增一个私有错误转换函数，被两个现有持锁边界共用。

## 第九轮发现与处理

| 正常逻辑缺陷 | 极端运行条件 | 验证环境阻塞 |
| --- | --- | --- |
| **已修复：SCAN 原始 key 被裁剪后误删别名。** 健康 Redis 下，DeletePatternGuarded / ReplacePrefix 扫描到 `user:1 `，旧内部清理将其改为 `user:1`，删除匹配范围外或 keep 中的值，原始项仍存在；再次扫描可重复直到 ctx 结束。原实现两条受控时序红例均显示别名被删、原项保留。内部现在只复制、排序和去重，锁重叠也按原字节比较；三拓扑回归核对 Entries/KeepKeys、空白近似锁名、两项批界、确切计数、公开 DeleteKeys 清理与输入所有权。 | owner 已被合法接管时，旧操作返回 ErrRefreshLockLost，删除数为 0，原始项、别名和新 owner 均保留；代码处理符合预期。纯空白及真正空 key 仅在独立 miniredis 验证，未对共享服务使用全库删除模式。 | 红绿验证均进入实际 Lua；无最终环境阻塞。故意在第二次 SCAN 前停止红例，仅限制误删观察窗口，不把测试屏障错误计为生产故障。 |
| **已修复：原始无 tag key 被误判跨槽。** 原始 key ` raw ` 和 guard `guard:{ raw }` 具有相同 Redis 哈希输入；旧校验却 trim 前者。真实 Cluster 的随机 key 红例先用 CLUSTER KEYSLOT 证明两者同槽，再经公开 DeletePatternGuarded 得到跨槽错误和 deleted=0。校验现在比较原字节的 hash tag 文本，空物理 key 也参与比较；保留不同文本即使 CRC 槽号碰撞仍拒绝的规则。 | 不需要依赖故障；影响直接调用 RedisStore 的扫描删除。Manager 在 Cluster 上的前缀操作仍要求固定非空 hash tag，未扩大其接受范围。 | 真实 Cluster 精确删除回归与 nil/空列表/空 key/首尾空白/tag/碰撞等 13 条边界均执行。测试只清理随机原始 key 及对应 guard。 |
| 正常响应时示例读穿路径未发现新错误；连接配置问题在服务端延迟响应时暴露。 | **已修复示例期限处理缺陷。** Redis 已收到 GET 后停响应，150ms 请求期限结束，旧配置仍等待；1s 后恢复响应，原实现返回成功并填充 Dest。单节点、Cluster 节点及种子探测现在启用 ContextTimeoutEnabled。两个真实 TCP 暂停回归均改为期限错误、Dest 不变，恢复后可读取原值。Store 仍使用调用方客户端，不修改其配置；任意无 deadline 的取消不保证立即中断 socket 读取。 | 单节点及单 master ClusterClient 的 TCP 停响应已验证；种子发现的停响应未单独注入，多 master 故障切换也未由此覆盖。未用构造选项断言代替数据读路径红绿测试。 |
| 未发现由本轮失锁原因补足引起的新写入或删除分支。 | **错误可识别性完善，原数据保护有效。** 真实租约过期、新 owner 接管后，旧刷新在 Loader 前或旧显式删除的 Store 操作返回 context.Canceled，内部 Cause 为 ErrRefreshLockLost，原公开错误却丢失失锁分类。现在仅在取消错误且 Cause 确认为失锁时合并错误链；保留原 Store 错误、普通取消和已成功的 nil 返回。八分支回归中旧版四条失锁取消断言失败，业务旧值、新 owner 和 Loader=0 始终成立；本项不计作误写或无界阻塞类韧性缺陷。 | 租约到期由 miniredis 时钟控制，新 owner 经真实获取锁和续期 Lua 完成交错。最后定向 race 三次通过，完整测试另见下表。 |

注释同步：PipelineExecError.FailedKeys 明确 UNLINK 可包含响应未知项；README 补原始 key、客户端 deadline 及规范十进制 ID 示例，后者与既有可运行示例一致。未把没有本轮前后基准数据的修改描述为吞吐提升。

### 第九轮最终验证

全部检查在 table-cache 仓库根目录执行，使用 `GOWORK=off`、实际 Go 1.26.8、darwin/amd64。凭据由仓库外执行器注入，不写入源码或日志。INFO server 实测为 Redis 8.2.2 单节点、8.2.7 Cluster；兼容组另用独占 Redis 6.2.24 单节点，Cluster 仍为 8.2.7，不能解释为 6.2 Cluster 验证。

| 标记 | 最后修改后的命令与范围 | 结果 |
| --- | --- | --- |
| T9 | `go test -json -count=1 ./...`，库和示例全部测试 | 887 项测试及子测试通过，0 失败、0 跳过；库 32.832s，示例 10.440s。 |
| R9 | `go test -race -shuffle=20260908 -json -count=1 ./...`，同上 | 887 项通过，0 失败、0 跳过，无竞态报告；库 35.132s，示例 9.533s。 |
| REDIS62-9 | 单节点地址改为独占 Redis 6.2.24，执行 T9 命令 | 887 项通过，0 失败、0 跳过；库 18.680s，示例 6.731s。结束后 DBSIZE=0。 |
| V9 / M9 | `go vet ./...`、`go build ./...`、`gofmt -l .`、`go mod verify` | vet/build 退出 0；无待格式化文件；all modules verified。go.mod/go.sum 与本轮起点逐字节一致。 |
| API9 | Go AST 比较本轮基线与最终非测试源码的导出声明、类型、字段、签名 | 库 209 项、示例 21 项一致；Lua 资产全部与本轮基线相同。公开参数与错误链的行为边界另由回归核对。 |
| VULN9 | 实际 Go 1.26.8 执行 govulncheck v1.7.0 `-json ./...` | 0 条 finding；数据库时间 2026-09-02T19:12:04Z。属于已知漏洞扫描，不承诺未知漏洞不存在。 |
| 注释审查 | AST 中文注释扫描与全部 80 文件语义复读 | AST 提示 36 项、退出 1：29 个嵌入脚本变量和 7 个示例字段由就近块注释覆盖，解释见下文。测试文件另按真实断言逐个审查。 |
| D9 | 逐文件账本与 Git 跟踪清单比较，`git diff --check`、`git diff --cached --check`、`git status --short` | 80 文件无遗漏、重复或额外路径；差异检查无诊断；本轮四个新增测试和其余交付修改均已暂存，未创建提交。 |

测试前冻结的源码 SHA-256 为 `8890bb5a2e61adda198bb3881cb1ba017f180c834f918e9ef1d7ea6e7157f675`。对 76 个 Go/Lua/go.mod/go.sum 文件按相对路径排序，逐个拼接路径、NUL、内容、NUL 计算；所有最终命令结束后再次逐文件核对，无字节变化。文档不计入源码指纹。本轮没有运行性能基准，不把测试耗时或删除批界解释为吞吐提升。

本机证据目录为 `/private/tmp/tablecache-r9-u28_675b`：三组测试日志分别为 `library-all-final.log`、`library-race-final.log`、`library-redis62-final.log`，另有 `validation-summary.json`、`govulncheck-final.json`、`comment-audit-final.log` 和源码哈希清单。此临时目录不是发布资产。定向红绿日志同时记录原始扫描两入口、真实 Cluster 同槽误拒绝、示例两种客户端期限，以及刷新/删除失锁原因的八分支；各修复均已重新纳入最终全测。

真实服务测试仅清理各自随机 key；独占 Redis 6.2 经 DBSIZE=0 和任务标签核对后删除容器及匿名卷。未停用用户已有单节点或 Cluster。

### 第九轮发布与维护边界

本轮没有新增数据库迁移、内部 Redis 协议迁移或自动补偿任务。发布修复模块并重新构建、重启实际应用后才会生效；使用自建 Redis 客户端的调用方需自行启用 ContextTimeoutEnabled，并配置有界连接超时和重试。Loader 与自定义 Store 必须响应 context，库无法强制终止不协作的回调。

如果旧扫描已经误删了缓存别名，修复无法还原该值，应由其数据所属业务按权威数据源重新读穿或显式刷新；不得假定扫描范围外的 key 属于当前 Target 而直接重建。历史索引协议升级仍遵守 README 的停旧写入者、清理或切 namespace、全量预热顺序；第九轮未再次改协议，也没有对用户现有业务缓存执行维护。

哨兵切主、真实 Cluster 故障切换和 TLS CA/主机名校验尚未演练；示例 HTTP 服务仍是本机接入示范，不能直接作为带鉴权的生产管理服务。当前结论限于上表实际执行的代码、拓扑和故障分支；没有以单次全测代替部署环境验收。

## 注释与实现取舍（第九轮）

- 原始 key 与公开输入在内部准备、锁重叠和同槽校验处就近说明，避免再次复用会 trim 的公开输入 helper；不增加处理模式或重复状态。
- `preserveRefreshLockCause` 被两个现有持锁边界使用，统一保留取消错误及已确认的失锁原因；清理 defer 后注册、实际先执行，不逐个改写主流程返回点。新增测试夹具只控制具体交错，不加入生产 hook。
- 15 组 Lua 源和执行值共用顶部资产说明，各脚本头及 Go 执行入口另说明参数、TTL 和失败语义；AST 只把共享说明绑定第一个变量，余 29 项无需复制同义注释。
- 示例 User 的 ID/Name、ServiceContext 的 Redis/Cache、CacheLogic 的 svcCtx、userIDRequest.UserID、userIDsRequest.UserIDs 共 7 项由紧邻类型说明数据来源、共享生命周期或请求边界。AST 共 36 项均逐一复核；默认扫描不含测试，测试注释按断言和调度块人工检查。仓库无项目自有 YAML 配置。
- Store 可选接口、Redis 6.2 命令回退、Prometheus 注册隔离和现有编解码 helper 均有当前职责或公开契约，本轮未因单一调用方缺失而删除。历史基准保留；未新增扩展层、运行状态或依赖。

## 逐文件账本（第九轮重新审查）

以下 80 行来自本轮逐文件阅读全文和调用链复核；“未改”表示没有需要落代码的问题，不表示跳过审查。T9/R9/REDIS62-9 均包含全部测试，基准只编译。

| 文件 | 本轮核对的语义与边界 | 本轮动作 / 验证范围 |
| --- | --- | --- |
| `BENCHMARKS.md` | 核对基准输入、整批计量、版本指纹与网络拓扑；历史分配/耗时不能证明本次修复的吞吐。保留现有基准入口，本轮不量化性能收益。 | 未改；本轮未运行性能基准。 |
| `LICENSE` | 重新读取现有 MIT 许可与版权声明；本轮未变更许可、作者或分发条件。 | 未改，许可与版权文本和本轮起点一致。 |
| `README.md` | 逐段对照公开入口、目标/字段/TTL、锁与索引协议、依赖配置、完整示例、测试及发布顺序；快速示例补规范十进制 ID；连接示例启用 deadline 并说明 Store 不改写客户端配置。 | 同步原始 key 语义、客户端 deadline、规范 ID 示例；逐项对照实际入口。 |
| `REVIEW.md` | 核对本轮源码、原实现失败和最终测试快照；旧轮结果保留为历史，当前范围仅 table-cache；逐文件清单须与 Git 路径精确一致。 | 更新三栏诊断、80 文件账本与本轮最终候选证据；D9。 |
| `admin_response.go` | 重读逐项错误到安全 code/message、明细重算 summary、无明细保留外部汇总、partial_failure 优先与原错误只留 Go 字段；公开包装提供空数组契约，不能随意内联删除。 | 未改。 T9/R9/REDIS62-9。 API9。 |
| `admin_response_test.go` | 覆盖摘要纠偏、部分失败优先、每项状态、原错误可追踪及 JSON 不含私密错误；全部公开业务码分支逐项对照生产 switch。 | 未改。 T9/R9/REDIS62-9。 |
| `example/admin_integration/main.go` | 从 env/直接 Config→客户端→Manager→HTTP 路由追到读写与资源关闭；保留 64KiB/100项、规范ID、敏感错误隔离和拓扑回退条件。修复 single、Cluster 节点和 seed 未应用 ctx deadline；示例仍只用于本机接入演示。 | 已按左列修改。 T9/R9/REDIS62-9。 API9。 |
| `example/admin_integration/main_test.go` | 重读真实路由/用户读穿与全量、空值、参数及错误输出；Config 空节点/TLS约束、SHARDS选择及真实加密端口断言有效。TLS身份校验和多master切主未覆盖，不将模拟拓扑当成真实Cluster。 | 未改。 T9/R9/REDIS62-9。 |
| `example/admin_integration/redis_deadline_test.go` | 新增单节点/单master ClusterClient 的真实TCP响应暂停；received先证明GET抵达，done后才读Dest；150ms期限须在1s断言窗口内报错，迟到响应不改对象，解除暂停后读回原值。仅故障时注入暂停，Cleanup先解阻再关连接。 | 已按左列修改。 T9/R9/REDIS62-9。 |
| `go.mod` | Go 1.26 语言与 1.26.8 工具链不变；六项直接依赖均有实际生产或测试引用，不为消除行数删除测试基础能力。 | 未改；M9/VULN9。 |
| `go.sum` | 与本轮起始字节比较，依赖校验和未变；M9 已核对本地模块内容。 | 未改；M9/VULN9。 |
| `lock_guard_test.go` | 真实 AcquireRefreshLock 获取随机 owner；cleanup 按同 owner Release；commit 夹具持锁，不直接发布 manifest。 | 未改。helper 1 分钟租约是测试边界；不能将持同 owner 并发操作解释为生产共同锁互斥证明。 T9/R9/REDIS62-9。 |
| `manager.go` | 从 GetState/GetOrRefresh、RefreshByKey/批量入口、DeleteByKey/DeleteByPrefix 追踪：逻辑 key 只读，物理 key 才能触发写；批量结果按原位保存且单项失败不取消其它项；flight 按 key/fields/触发原因/覆盖配置隔离；前缀提交锁内检查代际及复用证据，Loader 在锁外；删除与发布使用共同 guard；最终回读属于调用方。重查 owner 变化、字段签名、空结果、新调用与旧 waiter 的接受条件。 | 本轮在两处既有持锁函数退出边界统一补足取消错误的失锁原因，成功与纯具体 Store 错误不改，公开 8 分支红绿及相邻取消/删除回归 race3 通过；内部刷新预算只包住一轮 refreshTarget，存活 waiter 重新加入因其它调用方取消而结束的 flight 时另开一轮预算，不能宣称所有公开等待有同一个跨轮绝对时限。 T9/R9/REDIS62-9。 API9。 |
| `manager_concurrency.go` | LoaderTimeout 同时涵盖槽位等待和回调；抢槽后再次检查 ctx，避免取消和空槽同时就绪启动回源；回调结束后拒绝迟到 nil/ErrNotFound，保留具体 Loader error；槽位在回调真正返回后才释放。 | 未改。明确无法强制终止不理会 context 的 Loader；没有用后台 goroutine 假装释放仍在执行的工作。 T9/R9/REDIS62-9。 API9。 |
| `manager_config.go` | 逐项检查锁 TTL/续期间隔/Loader 预算、worker/SCAN 范围、内部毫秒 TTL、乘法和 jitter 溢出；Target/Entry/单次覆盖校验保留不同零值语义；prefix epoch 约束仅用于具有跨 key 变更能力的目标。 | 未改。normalizeTarget 在拼物理前缀前从逻辑首段推导 Index；有效固定 key 不受无关 prefix epoch 窗口限制，非法配置在副作用前返回可识别错误。 T9/R9/REDIS62-9。 API9。 |
| `manager_fields.go` | fields 的 trim、过滤、排序、去重复制调用方切片；签名对分隔字符无歧义；局部 Hash 回源先拒绝额外字段，再拒绝遗漏字段，并强制增量写；正向写清理字段负缓存 registry，空回源只删除所选字段。 | 未改。只保留有实际转换/验证职责的函数；不会把 full prefix+fields 当单项提交，也不借用调用方 fields 的可写底层数组。 T9/R9/REDIS62-9。 API9。 |
| `manager_fields_performance_test.go` | 额外字段优先于缺字段的错误顺序、原字段/原 map/overwrite 输入不变；1/32/1000 字段基准仅度量本地规范化，不包含 Redis 回源。 | 未改、未重跑基准；不把既有性能测试当本轮吞吐提升。 T9/R9/REDIS62-9。 |
| `manager_guard_regression_test.go` | 业务 Lua 前真实 owner 替换后拒绝旧写、旧删、marker/fields-empty、全量 unseen key；核对前缀 commit 锁名与业务成员、fields flight/metadata 同槽无冲突；未知拓扑在 Loader 前失败，非法空集合不覆写旧值。 | 未改。输入校验与失锁 guard 的期望明确；不会以字符串 key 相似或单一 Exists 代替业务旧值保留断言。 T9/R9/REDIS62-9。 |
| `manager_input_ownership_test.go` | ContextPolicy 在公开调用取消返回后复用变量，等待后台 RecordRefresh 结束再断言 Loader 次数；空 Hash map key 类型按 Store/Manager 两条路径核对，非法结果保留旧 Hash/TTL，合法空值生成集合 marker。 | 未改。已有测试覆盖 pointee 的异步借用窗口；函数闭包内业务对象由调用方同步不在该用例保证内。 T9/R9/REDIS62-9。 |
| `manager_loader_cancellation_test.go` | 取消发生在真实 clear-result 成功后，等待异步 flight 释放锁再测槽位与下次刷新；子预算到期后覆盖数据、ErrNotFound 和特定错误、override、IgnoreCancel 分支，保留原值/TTL并最终成功重试。 | 未改。这里的特定 Loader error 保留不代表前置 Store 操作的 context.Canceled 自动带上租约失效 Cause；本轮探针补查此差别。 T9/R9/REDIS62-9。 |
| `manager_lock_cause_test.go` | 新增 refresh/delete × 租约丢失、租约丢失且原错误含具体 Store error、纯具体 Store error、普通调用方取消八分支；等待真实首次 mutation 后使原租约过期，新 owner 经真实 Acquire 获取同一锁，再让旧 owner 续期 Lua 判失败。返回后等待后台释放完成，核对 Loader=0、旧值、新 owner/自有锁清理。 | 新增。旧基线四个失锁取消分支红，其余四分支通过；修复后八分支及相邻七函数定向 race3 全部通过，日志见第九轮最终验证。 T9/R9/REDIS62-9。 |
| `manager_lookup_performance_test.go` | 公开 miss 保留完整前缀 KeyParts，包括中间空段、末尾空段；固定/fullprefix 仍为非 nil 空切片；hit 基准分别覆盖有/无 marker 与 override，对结果和 Dest 同时检查。 | 未改。延迟 KeyParts 构造只用于初读成功解析，真实 Loader 使用完整 loadParams。 T9/R9/REDIS62-9。 |
| `manager_performance_test.go` | 慢首项屏障证明后续 31 项仍能完成，峰值等于并发度、每项只读一次且错项原位返回；批量 IgnoreCancel 在首项取消后仍执行全部目标；固定 key 查找验证逻辑/物理 key 与前缀边界。 | 未改、未重跑基准；worker 动态领取带来的调度语义与原接口保持一致，未尝试改变 Redis I/O 波次。 T9/R9/REDIS62-9。 |
| `manager_redis_benchmark_test.go` | 真 single/cluster 批量命中，1000 独立 Dest、固定 32 并发，marker 配置区分 generation 采样；按 b.Elapsed 输出实际 items/s，清理仅本基准随机隔离 key。 | 未改、未执行本轮性能测试；该基准不覆盖 miss 或多槽业务，不能推导所有工作负载吞吐。 T9/R9/REDIS62-9。 |
| `manager_reuse_regression_test.go` | 重新推演 completed_generation/cached_value 两分支：读取证据后暂停，真实 DeleteByPrefix 完成，另一个 waiter 观察当前 owner，再恢复旧调用；断言没有陈旧结果标记传播，新 waiter 必须实际 Loader 2 次并读到新值。 | 未改。该文件两例均从 GetOrRefresh 进入，属于一个公开 API 的两条分支；不能写成两个不同公开 API。 T9/R9/REDIS62-9。 |
| `manager_runtime_regression_test.go` | typed-nil Store 与三种 typed-nil Redis client 在构造校验拒绝；IgnoreCancel 不能把 Loader 自身返回 Canceled 当成另一个请求取消而重试；scheduled 空回源与请求型读穿使用独立 flight，第二次实际锁申请及最终 Loader=2 证明语义隔离。 | 未改。检查带 panic 的 typed-nil 替身仅是证明非法依赖不会被调用的测试断言；生产路径不执行这些方法。 T9/R9/REDIS62-9。 |
| `manager_state.go` | 在短提交锁内准备回源代际；整批复制/规范化 Entry 后校验类型、作用域、重复 key、全量覆盖与字段完整性；空集合转换为独立元信息并纳入 KeepKeys；prefix 替换只在 Store 能力具备时执行，删除 pattern 明确保留锁与代际。 | 未改。核对本地校验在任何全量副作用前完成，业务空集合与数据不存在的 marker 路径不混用，Loader 原 Entry 切片不被改写。 T9/R9/REDIS62-9。 API9。 |
| `manager_state_regression_test.go` | 全量/单项 Loader 并发但提交串行，单删使旧全量失效，前缀删使旧单项失效；leader 取消后的 waiter 实际 join/retry 同步，所有 waiter 结束后再核对 Loader 次数；字段负缓存、空集合索引超集、index 开关、快路径 marker 共同锁及 500ms 发布失败均核对真实最终状态。 | 未改。部分历史调度用例保留固定延时，但终态/次数/等待指标可使未进入目标竞争的错误夹具失败；没有为本轮审查泛化重写计时测试。 T9/R9/REDIS62-9。 |
| `manager_test.go` | 逐项重读构造、命名空间、刷新/读取/删除、批量汇总、singleflight、metadata命名、字段隔离、索引降级、计时回退与日志/指标夹具；真实锁竞争屏障位于 Acquire 返回失败后；基准不参与正确性结论。 | 未改。确认 fullprefix/single 的三段锁序、六种业务/元信息 SCAN pattern、v2 tagged active/shard 精确名称；历史 inline 机械注释仍有可读性空间，但不引入行为变化或数量式清理。 T9/R9/REDIS62-9。 |
| `production_safety_regression_test.go` | 逐测试区分 Store 1RTT/256 Exists 分批/超限 fields/错类型错误与 Manager 快 owner、取消预算、外部 Read 装饰扩展、scope、epoch 和 fields marker 失效。 | 未改。默认 getter 热路径和错误前零 I/O 有定量断言；Manager 并发用例有显式 channel 协调；它们不覆盖任意网络分区或任意自定义 Store 忽略 context 后永不返回。 T9/R9/REDIS62-9。 |
| `prometheus_labels_test.go` | 每个记录入口覆盖不可编码标签或负数样本，后续有效采集可用；Manager 二进制 key 公共读写不因指标失败，显式有效 Index 才创建序列。 | 未改。 T9/R9/REDIS62-9。 |
| `prometheus_metrics.go` | 重读 Option 的复制时点、NaN/递增桶、重复注册标签顺序及 Curry 状态、失败不回滚共享 Registry；记录入口拒负值/非法 UTF-8，不使用 key 或错误文本作标签。20 个向量保留既有指标契约，未加新状态。 | 未改。 T9/R9/REDIS62-9。 API9。 |
| `prometheus_metrics_test.go` | 全部记录方法采集后核对名称与标签值；非法桶构造失败、桶复制、重复注册共用计数与空标签名不误配均有断言。 | 未改。 T9/R9/REDIS62-9。 |
| `prometheus_options_test.go` | 自定义 Option 直接赋桶后破坏调用方切片，三种延迟 Histogram 仍使用原桶且记录成功；验证复制所有权而非仅比较配置。 | 未改。 T9/R9/REDIS62-9。 |
| `prometheus_registration_test.go` | Counter/Histogram 的反序、部分/完全 Curry 均在构造拒绝且不创建序列；带前缀及固定标签的 Registerer 重用累计样本、原桶保留。 | 未改。 T9/R9/REDIS62-9。 |
| `redis_cluster_integration_test.go` | 真实 single/Cluster 入口、配置加载、6.2 CLUSTER SHARDS 不支持回退、地址映射、seed 临时客户端关闭；cleanup 基础 namespace 及实际 Target 派生 active/64 shards/manifest/ready。 | 未改。子 Target 清理回归使用独立连接检查全部剩余 key、外部 String/ZSet 保留，并确认被清理 client 已关闭；故障错误不泄漏密码。 T9/R9/REDIS62-9。 |
| `redis_collection_performance_test.go` | 三拓扑 client 创建/失败/Close；随机同槽 namespace；4 类集合 × guard 两分支 × 0/1/127/128/129/255/256/257/5000；成员和顺序、PERSIST、失效 owner；基准实际执行边界。 | 未改。真实拓扑未配置时显式 Skip；本轮已配置并执行，无跳过。cleanup 使用独立 5s context 并先于 client Close。 T9/R9/REDIS62-9。 |
| `redis_fields_batch_test.go` | 三拓扑下大 fields 经公开 ApplyMutation/字段接口；拒旧 owner 与 registry 保持；正确删除保留其它字段、业务 TTL；调用方 fields 不被排序。 | 未改。断言覆盖 HDEL 批界与更长 prior 组合的 score/TTL，并区分删除整组 registry 与追加负缓存。 T9/R9/REDIS62-9。 |
| `redis_fields_empty.go` | fields 规范化、单页限制、guard 清理、业务/registry/guard 重叠、Cluster 同槽；Replace TTL 小于 1ms 的拒绝顺序；错误归一化和 Redis TIME 查找。 | 未改。字段操作不因另一个组合 TTL 更短而缩短 registry；普通字段删除使所有组合负缓存失效；没有在查询失败后返回有效空标记。 T9/R9/REDIS62-9。 API9。 |
| `redis_fields_guard_regression_test.go` | trim 后 Hash=registry 拒绝；现有 Hash/TTL 保留；不同 key 的负缓存与正向回填删除。 | 未改。真实 Cluster 所有 key 同 tag；清理仅列出本次随机 key。 T9/R9/REDIS62-9。 |
| `redis_guard.go` | 逐个调用者核对 guard 的 trim/去重/冲突 owner、物理 key 与 guard 重叠、guarded args 的 Hash/ZSet 成对顺序、覆盖批次 NOSCRIPT 重放、Pipeline 元数据保留、拓扑仅缓存成功、SCAN 每轮候选数与实际删数。发现枚举结果被二次 trim，导致范围外误删和循环。 | 内部删除复制去重但不改字节；重叠检查比较物理 key。三拓扑原始 key、失锁、公开 ApplyMutation 清理契约和既有三个 guarded Pipeline 用例 `race×3`。 T9/R9/REDIS62-9。 API9。 |
| `redis_guard_pipeline_test.go` | 重读 EVAL/EVALSHA 形状与三条实际值、禁止全量增量 Entry、失锁同时保留 Is/AsType 错误链和 FailedKeys；后者检查旧值、迟到 key 和新 owner。 | 未修改；三个用例纳入最终定向 race×3。 T9/R9/REDIS62-9。 |
| `redis_lua.go` | 去 BOM、只去首段空白/行注释、正文原样保留；没有依据运行期输入解析或改写脚本。 | 未改。对应资产测试分别检查开头注释剥离与覆盖时 UNLINK/RENAME 顺序；文本断言不替代真实 Redis 状态测试。 T9/R9/REDIS62-9。 API9。 |
| `redis_lua_test.go` | BOM/头注释移除且正文保持；两个覆盖脚本 UNLINK 出现在最终 RENAME 前。 | 未改。仅为资产和命令顺序测试，不描述为网络/TTL/失败恢复测试。 T9/R9/REDIS62-9。 |
| `redis_prefix_index.go` | 重读公开预检到 SCAN/索引删除链路：keep 在删除前按原物理 key 过滤；256 成员、64 命令、8 分片并发及失败后的已确认计数；索引失信只有限重放，末尾再次查 manifest；TTL 的 2×/3×放大先饱和再转毫秒。跨索引 v2 子 key 完整拼装与长 manifest 检查保留。本轮确定 keep 过滤后的 raw key 被下游 trim 破坏。 | 只修改 filterStaleKeys 的就近注释，明确原字节与哨兵边界；行为修复集中在 guard 的既有内部准备函数。ReplacePrefix 公开三拓扑和空 key 回归。 T9/R9/REDIS62-9。 API9。 |
| `redis_prefix_index_binary_key_test.go` | NUL 精确保留值覆盖无索引和未就绪 SCAN；有效索引预检检查零 I/O + 整库快照；TTL/guard/no-op 优先级与其它 NUL 成员正常索引删除。现有二进制测试未覆盖 TrimSpace 会改变的边界字节。 | 未修改；本轮空白/raw 回归另放新文件，不放宽既有哨兵限制。 T9/R9/REDIS62-9。 |
| `redis_prefix_index_concurrency_test.go` | 重新核对四条剪枝交错结果：Store 部分计数和 untrusted、Manager 无 SCAN 错误/有 SCAN 清除、Replace 保留 keep 并重建；hook 必须实际触发。激活后失锁检查旧分片/业务均未写、新 owner 保留，以及独立后续索引删除。 | 未修改；故意无锁的 private fixture 只代表旧客户端故障注入，不被误列为合法公开写入。 T9/R9/REDIS62-9。 |
| `redis_prefix_index_guard_test.go` | nil/空 guards、后项实际 AddIndex、无索引多 Entry、空登记、短 TTL、过期 owner 与真 guard 的 11 场景逐一读取断言；错误优先级、零 I/O、锁/业务/索引快照均有实证。 | 未修改；新精确物理 key 检查不代替这些公开入参测试。 T9/R9/REDIS62-9。 |
| `redis_prefix_index_isolation_test.go` | 重新确认尾冒号两个索引各删 1；tagged/plain 两布局的 manifest→active/shard 覆盖实际让受影响后续操作拒绝，反向重建不误信另一 manifest；旧尾冒号混合分片隔离不承诺兼容任意历史输入。 | 未修改；内部 v2 命名和发布边界未被本轮变更触及。 T9/R9/REDIS62-9。 |
| `redis_prefix_index_performance_test.go` | 64 分片 × 1/257 成员与 guard 组合只模拟 Pipeline 传输，仍走参数/slot 构造；guard 基准输入反序验证排序成本。未用 mock 证明 Redis 行为或吞吐。 | 只读，未跑基准，不声明性能提升。 T9/R9/REDIS62-9。 |
| `redis_prefix_index_pipeline_regression_test.go` | 首 256 成员后实际删 shard，后批必须见 missing sentinel，重放后检查 300 个成员和哨兵；另核对 65 命令分为两个 ≤64 Pipeline、续批要求哨兵及最终成员数。 | 只读，批次失败没有只看顶层返回忽略实际成员的缺口。 T9/R9/REDIS62-9。 |
| `redis_prefix_index_retention_test.go` | 重读时间推进与结果对应：延迟提交仍活业务被剪枝后必失信；1000 积压两次剪 256、有限维护后恢复；restore 后重新登记当前成员 score；旧 orphan 经禁索引 SCAN 对账；prepare 可重建、commit 过期必须拒绝 ready。 | 只读，无新增 TTL/计数伪成功。全量执行见 T9/R9。 T9/R9/REDIS62-9。 |
| `redis_prefix_pattern_test.go` | byte 转义函数的普通/Unicode/非法 UTF-8/NUL/glob 输入；真实 Redis 测试检查 `0xff` 前缀删除且 U+FFFD 前缀保留。该测试只覆盖编码替换，未覆盖枚举后再次 trim。 | 未修改；新增 raw key 回归填补删除侧边界。 T9/R9/REDIS62-9。 |
| `redis_pruning_regression_test.go` | registry 和 prefix shard 均以 1000 过期项证明每次剪 256，未来 registry 命中保留、索引哨兵使最终计数为 745。private 索引恢复是有意的历史态 fixture。 | 只读，无新增问题。 T9/R9/REDIS62-9。 |
| `redis_scan_raw_key_test.go` | 新增三拓扑、两公开入口、有效/失效 owner 的 12 叶子：五个尾空白物理 key、模式外别名、Entries/KeepKeys 保留、guard 近似 key、2-key 批界、确切计数与自行完成；公开 DeleteKeys 仍 trim/去空/去重且不修改输入，真实 guard 仍拒删。另用独立实例覆盖空 key/纯空白 key，两叶子检查保留项与 owner。 | 新增；最终三轮 race 全部执行，真实 single/cluster 没有 skip。 T9/R9/REDIS62-9。 |
| `redis_scripts/acquire_refresh_lock.lua` | KEYS 一个锁；ARGV owner/毫秒 TTL；SET NX 失败在同一脚本读 owner，相同 owner 重试续期；返回成功标记及当前 owner。 | 未改。Go 保证 TTL 正数且正亚毫秒转 1ms；不将锁竞争误作 Redis error。 T9/R9/REDIS62-9。 |
| `redis_scripts/delete_hash_fields.lua` | 全部 owner 先检查；Hash 类型和全部字段先检查；HDEL 按 256 个字段调用，累计真实字段数，最后 UNLINK registry。 | 未改。255/256/257/10000 回归断言对应脚本分支、剩余字段/TTL 和失效 owner 无副作用；完整执行见 T9/R9。 T9/R9/REDIS62-9。 |
| `redis_scripts/fields_empty_registry.lua` | Redis TIME 毫秒与 score 比较，等于到期时间即失效；按最晚到期成员决定整组删除或有界剪枝；最多移除 256 个过期成员。 | 未改。错类型返回 Redis error，不把 registry 读取失败等价为空；读取短组合不缩短长组合 TTL。 T9/R9/REDIS62-9。 |
| `redis_scripts/guarded_mutation.lua` | 为本次修复补读整个资产：guard 在任何变更前验证；删除列表按 256 个原始 KEYS UNLINK，空物理 key 没有特殊过滤；计数累加实际响应。覆盖临时 key、TTL/PERSIST、值参数配对和运行错误不回滚的约束均保留。 | 只读，证明问题来自 Go 二次规范化而不是 Lua。新增空/纯空白 key 实际运行此脚本。 T9/R9/REDIS62-9。 |
| `redis_scripts/mutate_collection.lua` | 只支持 Hash/Set/ZSet，奇数配对和非法 score 先拒绝；固定参数窗口写入；每批以及空增量均应用 TTL/PERSIST。 | 未改。空增量更新 TTL 是现有明确语义，不误报为无操作缺陷。非空写入的 Redis 命令检查现有 key 类型。 T9/R9/REDIS62-9。 |
| `redis_scripts/prefix_index_activate.lua` | KEYS 数量和全部 owner 校验在 SETBIT 前；active 类型/长度损坏时撤销 manifest；分片参数来自 Go 的 0～63 分组，返回旧位供首批哨兵要求；TTL 非正值受控错误。没有把合法长 manifest 当作位图。 | 只读，无新增缺陷或修改。 T9/R9/REDIS62-9。 |
| `redis_scripts/prefix_index_add.lua` | g/owner、TTL/retention、sentinel 要求在写入前；Redis TIME 以毫秒登记，精确大整数哨兵不会被当前时间剪枝；最多清 256，在线剪枝同步撤哨兵，full prune 只用于权威对账。Go duration 毫秒范围远低于 Lua double 的整数精度边界。 | 只读，未引入无界重放或放大 unpack。 T9/R9/REDIS62-9。 |
| `redis_scripts/prefix_index_commit.lua` | 全部 owner → active 类型/1～8 字节 → 续期 → 写长 manifest；当前严格值 11 字节，Lua 另要求超过 8；Go 仍在提交后查活跃分片哨兵。active TTL 3×、manifest TTL 2×由调用者统一传入。 | 只读，参数/返回值/时序未改变。 T9/R9/REDIS62-9。 |
| `redis_scripts/prefix_index_prepare.lua` | 已有效位图只续期；无效时清 active/manifest 后建立 8 字节空位图，全部在 owner 栅栏内。恢复历史分片与权威 keep 的调用顺序在 Go 中保持；不把自动失信描述成任意历史协议迁移。 | 只读，无新增缺陷。 T9/R9/REDIS62-9。 |
| `redis_scripts/read_collection_limited.lua` | 业务 key 和可选 generation 同 Lua 读取；按类型计数，超限不全读；miss/too_large/hit 三种返回形状和 false generation。 | 未改。没有 HLEN 与 HGETALL 之间的并发增长窗口；响应转换测试区分空字符串与 false/nil，缺失业务值仍保留已读 generation。 T9/R9/REDIS62-9。 |
| `redis_scripts/refresh_lock.lua` | 只匹配 owner 时 PEXPIRE；返回 0/1；不续期后来者。 | 未改。TTL 的有效性由公开 Go 入口处理；Lua 执行错误原样返回。 T9/R9/REDIS62-9。 |
| `redis_scripts/release_lock.lua` | GET 比较 owner 后 DEL 小 String 锁，返回实际删除数 0/1。 | 未改。不是业务大集合删除，不应机械替换为 UNLINK；旧 owner 不能删新锁。 T9/R9/REDIS62-9。 |
| `redis_scripts/replace_collection.lua` | 写前校验类型、TTL、Hash/ZSet 配对及 score；同槽临时集合构建，每批设 60s TTL；空覆盖删目标；非空确认临时存在后 UNLINK+RENAME。 | 未改。旧目标在构建失败前保持；TTL=0 成功后 PERSIST，正 TTL 精度为毫秒。原子执行不等于 Redis 错误自动回滚。 T9/R9/REDIS62-9。 |
| `redis_scripts/replace_fields_with_empty.lua` | 全 owner/Hash/registry 类型预检；HDEL 256 字段窗口；TIME 派生到期 score；剪枝后登记，registry 到期取最晚 score。 | 未改。不会在 registry 错类型时先删业务字段；单个组合新 TTL 不截断其它组合。 T9/R9/REDIS62-9。 |
| `redis_scripts/replace_with_marker.lua` | owner 和 marker/delete 重叠先校验；SET marker 成功后才按 256 key UNLINK；返回实际删除数。 | 未改。TTL=0 持久化，失锁/非法 marker 不清旧值；正常返回不表示删除列表每项之前都存在。 T9/R9/REDIS62-9。 |
| `redis_slot_test.go` | 只创建一个随机无显式 tag 的物理 key（两端空格）及一个 guard；guard tag 等于完整原始 key。写前用真实 Cluster KEYSLOT 验证同槽，公开 AcquireRefreshLock + DeletePatternGuarded 执行，最后检查删除数、原始 key 不存在、guard owner 不变。 | 新正式回归。pattern 两端使用 `[ ]`，不绕过公开 pattern trim；cleanup 按两个精确 key 单独 UNLINK，独立 5s context，先于 client.Close。 T9/R9/REDIS62-9。 |
| `redis_store.go` | 从 ApplyMutation 全批编码预检到登记、单 Lua / 无锁分批提交；Hash 字符串键和原生/复杂值转换；有限 ZSet score；nil/空集合；TTL=0、正数不足 1ms、显式抖动及 Duration 溢出；全量 Lua 读取与页读取；pipeline 部分结果、重试次数和上下文退避。 | 改正 FailedKeys 注释；修复同槽校验重复 trim 的误拒绝，最终按首个真实 key 的 hash tag 文本比较后续 key。公开入口清理保留；不同 tag 槽号碰撞仍拒绝。批量 Exists 任一批失败不返回部分 map；UNLINK 只补计确认成功删除数。Store 不创建客户端后台生命周期。 T9/R9/REDIS62-9。 API9。 |
| `redis_store_regression_test.go` | Store 公开写入包装、集合和字段边界、批次后项错误零业务写入、索引故障历史夹具、拓扑探测、故障 hook 命令形状和原始 Read/snapshot 同值转换。 | 未改。公开写入仍经 ApplyMutation；私有索引 helper 明确限历史/故障快照；真实生产 AddIndex guard 校验由独立公开回归承担，未把私有夹具当契约证明。 T9/R9/REDIS62-9。 |
| `redis_write_args_test.go` | 257 成员和空集合 EVAL 参数布局；Hash/ZSet 配对，原生输入不变，亚毫秒 TTL；编码一次及 Store 层覆盖可重试/增量不重试；同槽校验不修改切片。 | 扩展原私有校验回归为 13 个具名场景：空列表/空 key/空白/原始别名/固定 tag/CRC 槽号碰撞及输入不变。其余原测试未变；hook 重试不等于 go-redis 自身网络重试次数。 T9/R9/REDIS62-9。 |
| `redis_write_preflight_test.go` | 超限 Hash/List/Set/ZSet 在调用自定义编码器和发送任何 Redis 命令前拒绝。 | 未改。以 encoder 和命令计数双断言证明输入数量保护；不把成员数量上限宣称为字节上限。 T9/R9/REDIS62-9。 |
| `refresh_response.go` | 逐项/聚合错误分别保留，明细存在时重算、缺失时接受外部摘要；items 按输入次序且空输入仍为数组，与批量刷新返回语义一致。 | 未改。 T9/R9/REDIS62-9。 API9。 |
| `refresh_response_test.go` | 公开响应的错误码、敏感文本不输出和真实 summary 计数均有断言；聚合错误不能被全部成功明细覆盖。 | 未改。 T9/R9/REDIS62-9。 |
| `response_performance_test.go` | 空数组、重复失败 key 顺序、过期摘要纠偏和 summary-only 分支均从公开 builder 验证；基准按整批测量，本轮只运行断言并编译基准。 | 未改。 T9/R9/REDIS62-9。 |
| `store.go` | 逐个核对 Store 与可选分页、字段、marker、prefix 替换/删除接口；ApplyMutation 的索引写必须带共同提交 guard；替换/删除是分批原子与可恢复保守索引，不能描述为全批事务；实现须支持并发并响应 context。 | 未改。context 传递是协作契约，Redis 客户端 deadline 设置及任意自定义 Store 的终止能力不能由 Manager 的 WithTimeout 推导。 T9/R9/REDIS62-9。 API9。 |
| `types.go` | 重新核对公开 Target/LoadParams/Entry、Options、LookupResult 与批量对象的值/指针归属；Target 返回副本但 Loader 函数环境由调用者负责；nil Dest 只请求状态，miss/empty 不清零；默认 Decoder 遵循 json.Unmarshal，复用 map/struct 不能假设未出现在 JSON 中的旧字段自动清除。 | 未改。未增加输入限制或隐式深拷贝；HTTP/业务身份不属于库本轮审查范围。 T9/R9/REDIS62-9。 API9。 |

以下第三至第八轮内容是历史追溯；其中“本轮”指对应历史轮次。第九轮文件账本及上述最终验证才对应当前候选。

## 第八轮范围与口径（历史）

2026-09-08 第八轮按项目重新审查全部 76 个文件：生产 Go、15 个 Lua 资产、测试、示例、模块清单和文档均重新读取；没有沿用历史“只读”标记代替本轮语义审查。新增三个聚焦回归文件。admin-go 只复核实际消费者链路并联调，不把这项工作称为整个 admin-go 的生产验收。

注释按逻辑块就近说明顺序、输入所有权、TTL、并发和失败原因；不按变量数补数量。Go 导出声明、JSON 字段和 Lua KEYS/ARGV/返回形状保持不变；本轮修复内部索引命名与 manifest 版本，发布前须停旧写入者并清理原 namespace 或切新 namespace。历史已确认的 AddIndex guard 约束、精确保留成员限制和 admin-go 密钥 v2 业务协议继续保留。

以下先列第八轮结果和验证；后续第三至第七轮记录用于追溯，不能替代当前候选的最终检查。

## 第八轮项目复核结果

| 正常逻辑缺陷 | 极端运行条件 | 验证环境阻塞 |
| --- | --- | --- |
| **已修复：删除后发布过期完成证据。** A 读到完成 owner 或缓存后暂停，公开 DeleteByPrefix 成功；随后到来的 C 观察到 A 的刷新锁。旧 A 会发布假完成标记，C 返回 miss 且不回源。现在 markReusedRefreshResult 在同一前缀提交锁内复核原 owner 或缓存，依据消失不发布；C 重新回源。GetOrRefresh 两种快复用分支的公开回归原均失败，修后两次 Loader、正确回读且无假标记。 | 无需依赖故障。既有他人持锁超过 500ms 的用例继续验证附属发布受控失败、自有锁释放、他人 owner 保留；代码处理符合预期。 | 精确时序由 miniredis 和 channel 屏障控制，非真实网络交错演练；最终无阻塞。 |
| **已修复：不同索引串删。** 健康 Redis、同一有效 guard、串行 ReplacePrefix，两个仅差末尾冒号的 IndexKey 原共享子 key；删除第一份返回 2 且误删第二份业务值。tag 子 key 现保留完整 IndexKey 并追加固定 v2 角色后缀，公开回归分别只删一条；三拓扑执行。 | 无故障注入，属于普通合法输入。 | 原版红例与新三拓扑回归均进入实际写删；无跳过。 |
| **已修复：manifest 被当成位图。** 第二个 IndexKey 等于第一份 active key 时，旧 manifest 的值“1”会被解成分片 2/3/7；真实还存在分片 0，删除返回 3 且漏掉它。manifest 改为严格 11 字节值 tcm:pidx:v2，Go/Lua 的位图长度校验使角色覆盖失信；分片被覆盖成 String 则受控 WRONGTYPE，重建不得补哨兵伪装可信。 | 元信息角色冲突无需 Redis 故障；原 String/ZSet 类型错误本就受控，本轮增加恢复断言。既有失锁、剪枝、淘汰和部分提交注入在 T8/R8 重跑，未发现新增韧性缺陷。 | 特定角色覆盖与旧混合分片使用 miniredis。新子 key 不能与任意历史公开 IndexKey 完全隔离，必须执行停写清理／切 namespace，不能把自动失信称为迁移完成。 |
| **已修复：大字段请求 Lua 展开失败。** WithMaxCollectionReadCount(10000) 下，两条公开字段删除入口原把全部 fields 一次 unpack，真实 Redis 报 too many results to unpack，Hash 仍有 10001 个字段。现按 256 字段在单脚本内 HDEL，保持预检、原子性及负缓存顺序；255/256/257/10000、失锁、TTL、旧组合均有回归。 | 健康依赖和有效配置即可触发，不属于大面积服务故障；字段上限不被收紧。 | 原版 memory/single/cluster 六条红例均到达 Lua；修后均通过。 |
| **测试证明缺口已补。** 三个旧用例不再以 20/30ms 等待猜测对方已进入竞争，改为真实目标锁失败后的通知，再检查最终删除、新值和 fields 独立回源；不新增生产 hook。 | 屏障不暂停 Redis 返回，不用测试替身本身阻塞来制造假通过。 | 并行编辑测试 helper 时曾有临时编译失败，落齐并冻结后重新验证；没有把中间快照当成最终候选失败。 |

| 正常逻辑缺陷 | 极端运行条件 | 验证环境阻塞 |
| --- | --- | --- |
| **测试清理缺口已修复。** 真实单节点集成在根 prefix 下注册 managed 子 Target，旧 helper 只派生根索引，遗留两个摘要分片；miniredis 聚焦红例也证明子 Target 分片未回收。helper 现接收实际 Target 前缀逐个精确清理，保留基础 prefix 清理与关闭次序；新断言同时检查外部 String/ZSet 保留及自有客户端关闭。本项是测试资源问题，不计作生产删除错误。 | Redis 健康；本轮共享单节点遗留的六个分片按三次测试时间窗、唯一 namespace、索引摘要和全部成员逐项核实后精确回收；没有按宽泛通配符删除外部数据。 | 自有 Redis 6.2 容器原剩两片，精确清理后重新跑全库并核对 DBSIZE。新回归首次监听限制属于环境阻塞，获准重跑后才得到实际行为红例；最终无阻塞。 |

### 构建安全与依赖

固定实际 Go 1.26.5 运行 govulncheck v1.7.0，报告 8 个 stdlib 模块公告，其中 3 个含符号调用链；它们不是 21 个独立漏洞，21 是不同深度的 finding 记录数。调用链存在不等于证明生产部署满足利用条件，例如 HTTP/2 明文公告需要额外协议配置。本库构建工具链更新为 Go 1.26.8，语言版本和第三方模块版本不变；admin-go 保留现有 Go 1.26.6。

官方说明：TLS KeyUpdate 的无界计算、ASN.1 递归栈耗尽以及明文 HTTP/2 首读超时均由 Go 1.26.6 修复，见 [Go 发布记录](https://go.dev/doc/devel/release)、[TLS 公告](https://pkg.go.dev/vuln/GO-2026-6090)、[ASN.1 公告](https://pkg.go.dev/vuln/GO-2026-5972)、[HTTP 公告](https://pkg.go.dev/vuln/GO-2026-6089)。这类恶意输入触发的依赖韧性风险通过工具链修复处理，未运行利用载荷，不能计作本库普通请求逻辑缺陷。升级后扫描未发现已知可达漏洞；数据库更新时间为 2026-09-02T19:12:04Z，不是对未知漏洞的保证。

### 第八轮最终验证

以下库检查在仓库根目录执行，包含最后一次测试清理修复；T8/R8/REDIS62 使用 Go 1.26.8，darwin/amd64。单节点 Redis 8.2.2、Cluster 8.2.7 均为真实服务；REDIS62 另用独占 Redis 6.2.24 单节点，Cluster 仍为 8.2.7，不代表测试过 6.2 Cluster。测试使用随机 namespace，凭据由仓库外执行器注入。

| 标记 | 命令与范围 | 最后一次执行结果 |
| --- | --- | --- |
| T8 | `go test -json -count=1 ./...`，全部库与示例 | 840 项通过，0 失败、0 跳过；库 14.279s，示例 4.854s；日志 `library-all-final.log`。 |
| R8 | `go test -race -json -count=1 ./...`，同上 | 840 项通过，0 失败、0 跳过；库 17.790s，示例 4.342s；日志 `library-race-final.log`。 |
| REDIS62 | 单节点地址切至独占 Redis 6.2.24，再执行 T8 命令 | 840 项通过，0 失败、0 跳过；库 10.072s，示例 2.203s；日志 `library-redis62-final.log`。全测结束后 DBSIZE=0。 |
| MVS8 | 仓库外 go.work 联用 admin-go，执行 T8 命令 | 实际 Go 1.26.6、go-utils v1.26.27、go-redis v9.21.0；840 项通过，0 失败、0 跳过；库 15.764s，示例 2.265s；日志 `library-mvs-final.log`。未写本机 replace。 |
| V8 / M8 | 最后一次测试修改后 `go vet ./...`、全部 Go 文件 `gofmt -l`、`go mod verify` | vet 退出 0；gofmt 无输出；全部模块校验通过。语言版本与第三方依赖版本保持原样，仅本库 toolchain 更新。 |
| API | Go AST 比较本轮起点与最终非测试源码的导出声明、类型、字段和函数签名 | 库 209 项、示例 21 项完全一致；JSON 与 Lua 参数/返回形状另按 diff 和回归断言核对。此检查不否认已注明的内部索引协议变化。 |
| 注释审查 | AST 中文注释扫描与 76 个文件逐项语义复读 | 扫描提示 36 项，已按下文解释为 29 个嵌入脚本变量及 7 个示例字段的块级注释范围；没有通过重复注释制造零告警。 |
| VULN8 | govulncheck v1.7.0 `-json ./...`，实际 Go 1.26.8 | 0 条 finding；日志 `govulncheck-final.json` 含实际工具链与漏洞库时间。扫描后仅改测试清理夹具，生产源码及依赖未变。 |

最终源码指纹为 `2523b8537e68c86efb0c74f4dccd540efe30a2c9b899d84e043b9a274287bb5a`：对 72 个 Go/Lua/go.mod/go.sum 文件按路径排序，逐个拼接路径、NUL、文件内容、NUL 后计算 SHA-256。账本与 Git 跟踪清单逐项比较，76 个文件无缺项、无重复；文档不计入源码指纹。本轮没有重跑性能基准，不把批处理边界或测试耗时作为吞吐提升证据。

### 第八轮消费者验证

为避免覆盖其它任务，admin-go 的 994 个跟踪文件复制到独立目录后验证，使用仓库外 go.work 联用本库。执行目录为该隔离副本根目录；Go 1.26.6 与模块组合见 MVS8。本轮未修改共享 admin-go；收尾时其跟踪文件、隔离副本与起始快照逐字节一致，暂存条目及 git status 也与起始记录一致。

| 范围 | 命令 | 结果与边界 |
| --- | --- | --- |
| 全仓 | `go test -json -count=1 ./...`；`go vet ./...` | 108 个测试包、2652 项通过、19 项跳过、0 失败；vet 退出 0。日志 `admin-all.log`、`admin-vet.log`。 |
| 消费者并发 | `go test -race -json -count=1 ./common/rediskeys ./internal/logic/cache ./internal/logic/cachemanage ./internal/logic/secretkey ./internal/logic/config ./internal/svc` | 421 项通过、6 项跳过、0 失败；日志 `admin-race.log`。 |
| 真实 MySQL 写入 | 对 secretkey/config 两包执行 `go test -json -count=1 -run '^(TestSecretKeyWritesPreserveStatus\|TestSysConfigMoveTreeBatches\|TestSysConfigMoveTree\|TestSysConfigCreatesPreserveGroupType\|TestSysConfigSingleWritesSkipTransaction\|TestSysConfigUpdateCASConflict)$'` | 17 项通过、0 跳过，补跑前两行中相同的 6 个顶层 MySQL 跳过项。专用库从现有初始化资产建表，未修改用户数据库。日志 `admin-mysql-writes.log`。 |
| SQL 身份与取消 | secretkey 包 `go test -race -tags=integration -json -count=1 -run '^TestSecretKeyCacheRejectsSQLIdentityAliases$'`；cache 包 `go test -tags=integration -json -count=1 -run '^TestTableCacheManagerCancelsSlowMySQLLoader$'` | 分别 3 项、1 项通过，无跳过。真实 MySQL 身份别名测试使用 miniredis/无 Redis；慢 Loader 的 2s SQL 被 150ms 子预算取消，未发布缓存，连接归还。日志 `admin-mysql-alias.log`、`admin-mysql-loader.log`。 |
| 真实预热 | cachemanage 包 `go test -tags=integration -json -count=1 -run '^TestSecretKeyWarmupPreservesIdentifiers$'`，分别注入真实单节点、Cluster | 两次各 1 项通过、0 跳过；每次验证 12 项预热、Hash 内容与索引，并精确清理。日志 `admin-warmup-single.log`、`admin-warmup-cluster.log`。 |

剩余 13 个跳过项属于分片回填、角色管理、Kafka、IPv4/IPv6 XDB、用户标签清理、运行时配置三项、RBAC 两项、用户身份创建和任务历史清理；未执行这些外部集成，不能将消费者联调扩大为 admin-go 全项目生产验收。消费者执行后，本库仅修改 `redis_cluster_integration_test.go` 的清理夹具；生产源码与依赖保持消费者受测字节，随后重跑以上四组库测试。

### 第八轮发布条件与资源回收

本轮已修复的四项生产逻辑缺陷均有原实现失败、修后通过的回归；不改变导出接口、HTTP 字段或数据库结构。投产前仍须发布包含修复的 table-cache 模块、更新 admin-go 当前 v1.26.2 引用并重新构建，核对产物的实际模块及 Go 版本；当前联调不能使现有部署自动获得修复。

跨索引协议版本必须停止旧实例及旧任务，清理原缓存与内部元信息或切换新 namespace，再启动目标版本并按 README 对允许前缀操作的 Target 全量预热。任意历史 IndexKey 不能靠新后缀自动迁移；Cluster 无固定 hash tag 继续逐 key 操作。密钥业务 v2 协议沿用下文的停写、精确清理或等待 TTL 和重新预热要求。本轮无需业务数据库迁移、回填或数据补偿。

两个仓库的 `git diff --check` 与 `git diff --cached --check` 均退出 0；已检查 `git status --short`，仅暂存本任务库文件，未改 admin-go 索引，未创建提交。

真实测试产生的自有 key 已回收；独占 Redis 6.2 全测后为空。创建的两个带任务归属标签的 MySQL/Redis 容器已删除，用户原有 Redis/Cluster 保持运行。哨兵切主、真实 Cluster 故障切换及 TLS CA/主机名校验未执行，不能据当前结果声明这些部署场景已验收。

## 第三轮问题分类（历史）

| 正常逻辑缺陷 | 极端运行条件 | 验证环境阻塞 |
| --- | --- | --- |
| `DeleteHashFields` 的 registry 与业务 key 经去空白后相同，会在 HDEL 后 UNLINK 整个 Hash；`ReplaceFieldsWithEmpty` 同样重名会将不存在的业务 key 建成 ZSet。两个入口均在 Redis I/O 前拒绝重名；回归同时检查未请求字段、TTL 和不存在状态。Manager 生成不同元信息 key，受影响的是直接调用 RedisStore 的调用方。 | 此项无需故障注入，Redis 健康即可触发。 | 定向测试已在 miniredis、真实单节点和 Cluster 执行；无未解除阻塞。 |
| 前缀成员登记与 manifest 提交之间有延迟时，在线时间剪枝会移除仍存活的业务成员，但旧 ready/manifest/sentinel 仍有效，导致前缀删除返回成功却漏删。剪枝现在原子撤销 sentinel，沿现有错误路径撤销 manifest，至多重放一次；积压未清完则返回受控错误。 | 延迟测试推进 Redis 时钟，连接和锁始终有效，属于正常时序问题；失锁和索引淘汰的既有注入回归另检查拒写和撤销可信状态。 | 延迟时序使用 miniredis 可控时钟验证；1000 项积压失信与恢复已覆盖真实 single/Cluster。裸 miniredis 缺 CLUSTER INFO 响应的夹具阻塞已改用现有 standalone fixture 解除，未绕过拓扑校验。 |
| 示例启用 TLS 且 CLUSTER SHARDS 同时公布明文/TLS 端口时，原转换函数优先明文端口，go-redis 最终节点会配置为明文端口加 TLS。现在将 seed 的 TLS 状态传到端口选择；三个配置回归检查地址改写后真实 master Options。仅影响示例自定义 ClusterSlots 回调。 | 无需服务故障；合法双端口配置即可触发，预期 TLS 端口与实际明文端口不一致。 | 第四轮新增真实 TLS 监听和握手：从示例构造入口启动 PING、解析双端口 SHARDS、在选中的 master 上 SET/GET，明文端口误连为 0。自签证书跳过身份校验，不能据此证明 CA 信任或主机名校验。 |
| 多个并发测试仅凭 sleep 假定 waiter 已加入，部分状态测试使用错误 fixture/key 或未检查删除后的索引成员；已补同步屏障、最终 Loader 次数、真实物理 key 和提交阻塞点。指标测试标签匹配也改为同时检查名称和值，避免空值掩盖名称错误。这些属于测试证明缺口，不计为新增生产故障。 | 既有故障注入覆盖 owner 丢失、代际淘汰、WRONGTYPE、提交错误，代码处理符合预期；按注入点检查受控错误、指定旧值保留及可信状态撤销，不把预期失败计为缺陷。 | 本机监听和 Redis 连接验证使用获准的本地测试权限；未将 sandbox 监听限制记为代码缺陷。 |

## 第四轮处理结果

| 正常逻辑缺陷 | 极端运行条件 | 验证环境阻塞 |
| --- | --- | --- |
| **已修复：遍历期间剪枝被重放掩盖。** 删除入口验证 manifest 后，无 guard 的公开 ApplyMutation 在旧分片 ZSCAN 前完成剪枝、撤销 manifest 和恢复哨兵；旧实现返回 `deleted=1, err=nil`，旧业务值仍存在。删除现在在所有分片结束后再检查一次 manifest；Store 返回已删除数量和 ErrPrefixIndexUntrusted，Manager 按开关报 ErrScanFallbackDisabled 或 SCAN，ReplacePrefix 则保留 keep 并通过 SCAN 清旧值。对应生产文件 redis_prefix_index.go 和新增并发回归覆盖四个入口、三种拓扑。 | Redis、锁和网络均健康，不属于故障注入；每次整体遍历增加一次 GET，不按分页累加。 | 四种入口在旧 Go 实现上均失败；最终测试覆盖 miniredis、本地单节点和 Cluster，无环境阻塞。 |
| **第四轮未解决，第六轮按确认契约修复：无 guard 追加跨过位图重建。** activate 与成员写入之间位图过期，全量替换生成另一份有效位图；原追加成功返回后仍未登记到新位图，后续独立删除漏掉已写业务值。源码链路为 ApplyMutation → addPrefixIndexKeysGuardedInternal → activatePrefixIndexShards / writePrefixIndexGroups → writePreparedEntries。原复现和第六轮处理见下节，不计入第四轮已修复数量。 | miniredis 可控时钟模拟正常经过 310ms，未中断依赖或丢失锁；不是以故障处理为目标的注入。 | 红例已执行并保留实际输出；未在真实 Redis 重放该时间窗口，不把未覆盖写成测试通过。 |
| **测试证明缺口已补：** singleflight 等待 32 个请求全部加入后才释放 Loader；失锁测试检查运行中 Loader 的取消原因为 ErrRefreshLockLost；受限集合普通读取与完成代际快照共用转换规则后，同时核对类型、值、顺序、miss、超限和完成代际。 | 禁用续期的临时对照中，旧失锁测试误通过，新测试在 5 秒内因取消原因错误而失败；没有改动生产续期代码。 | 定向 race 重复 3 次通过；完整 T/R 结果见下表。 |

## 第五轮处理结果

| 正常逻辑缺陷 | 极端运行条件 | 验证环境阻塞 |
| --- | --- | --- |
| **已修复：Manager 快速复用的完成标记漏记。** executeRefreshWithLock 的已完成 generation 和缓存二读命中分支原来只带刷新锁登记结果；短索引 TTL 过期并被另一 Manager 全量重建后，公开 DeleteByPrefix 成功却遗留结果 key。两分支现在通过 markReusedRefreshResult 在共同前缀提交锁内发布，抢锁与写入共用 500ms；失败保留已读结果、记录原事件，禁止无锁发布。影响读穿复用的附属标记，Loader 不进入提交锁。 | Redis 和 owner 有效，正常并发及时钟推进即可触发，不属于依赖故障。另用真实他人锁超过发布预算验证受控失败：不发布标记、不释放他人锁、自有刷新锁释放，代码处理符合预期。 | 两个公开时序及锁竞争用例在旧实现上均失败，新实现重复 race 三轮通过；完整 T/R 同时覆盖既有 single/Cluster 路径。精确跨代时序由 miniredis 验证，未冒充真实 Redis 的时钟重放。 |
| **已修复：Loader 迟到结果仍提交。** loadEntries 的子预算到期后，回调返回成功或 ErrNotFound，原实现仍使用剩余总预算覆盖或删除旧值。现在回调返回后检查子上下文，拒绝这两类提交；具体数据源错误保持原错误。影响目标超时、单次覆盖及忽略调用方取消的刷新，旧值和 TTL 保留，槽位仍在回调返回后释放。 | 无需依赖故障，真实内部 deadline 到期即可触发。回调永久忽略取消仍受 Loader 契约约束，未增加异步丢弃 goroutine 来伪装终止。 | 六个子例覆盖成功、空结果、具体错误、短单次预算和 IgnoreCancel；旧实现五例失败、具体错误一例通过。新断言检查 deadline 来源、旧值/缺失、TTL、marker、锁、槽和下一次刷新成功；T/R。 |
| **已修复：示例空地址误连默认 Redis。** 显式环境变量仅含逗号时，loadConfig 清理后原来回退本机；直接传入含空白节点的 Config 时，go-redis 也会采用默认地址。前者现在报配置错误，后者在创建客户端前逐项拒绝；未设置或空环境变量仍使用原默认值。 | 健康服务和错误配置即可触发非预期目标连接；不需要断网，未改重试或超时设置。 | 配置回归覆盖逗号列表以及空/空白/混合节点；T/R。失败发生在连接前，不将预期校验错误计为环境阻塞。 |
| **已修复：示例用户 key 别名写入。** UserLoader 原来只做 ParseInt，接受 01、+1、0 和负数，可能向非标准 key 写业务值或空结果。现在要求正整数且 FormatInt 回转与原段一致，在查询前拒绝；正常 HTTP 入口已使用标准十进制，不变更请求结构或业务码。 | 普通输入即可触发；未主动清理已有别名缓存，已有命中仍按原 TTL 到期。 | 从公开刷新入口逐项验证错误及 key 不存在；T/R。运维只需部署示例修复，无批量清理要求。 |

第五轮另补了全量刷新 prepare/commit 阶段索引自然过期的公开回归：prepare 时可带锁 SCAN 重建；commit 时必须失信、撤销 ready/manifest，并在关闭降级时拒绝索引删除。该回归不改变原无 guard 输入契约；此契约在第六轮确认后调整。字段归一化合并到 Store 已有清理规则；排序使用标准库，Hash 分页超限在结果 map 分配前返回。这些属于删减与分配保护，不计为新业务缺陷。

## 无锁跨代写入的修复

第六轮用户确认收紧输入契约后，已在 addPrefixIndexKeysGuarded 中拒绝有效且无 guard 的索引登记；不是为原无锁语义增加隐藏租约。沿用现有 owner 原子校验，追加、全量替换和删除共用提交锁；正常 Manager 调用已遵守该约束，直接 Store 调用方须完成适配。

旧契约最小复现使用现有 standalone miniredis fixture、两个 RedisStore 和同槽 key：

1. 索引 TTL 为 100ms，A 调用无 guard 的 ApplyMutation，登记 shard 23 并在成员 Pipeline 之前暂停。
2. 推进 Redis 时间和过期计时 310ms，原 active 位图自然过期；B 持有效 guard 完成 ReplacePrefix，只保留 shard 15 的业务 key，并提交 manifest。
3. A 恢复成员 Pipeline 和持久业务值写入，ApplyMutation 返回 nil。
4. A 完整返回后，再独立调用 DeletePrefixIndexKeys；实际输出为 `writtenShard=23 activeShards=[15] deleted=1 err=<nil> memberExists=1`，期望删除已成功发布的成员或返回索引失信错误。

历史 overlay 红例 `TestPrefixIndexDelayedActivationProbe` 在第四轮 manifest 末检修复后执行，退出码为 1，日志 SHA-256 为 `fea94deebe0194290737c415fc9b642cdd0d64841fc16469c0459f1cd87803ae`；未加入常规回归套件，也未用 skip 隐藏失败。该记录说明旧契约缺陷；新契约在登记前拒绝无 guard 调用，不再把迟到成功视为合法预期。

固定探测 64 个分片只能发现仍存在的孤立分片；登记也过期后就没有证据可查。客户端期限不能撤销 Redis 已接收的命令，尾部重新登记或撤销 manifest 也有全量交错窗口。因此本轮只增加已确认的入口约束，复用原有 guard 与 Lua，不增加新 key、状态、轮询、协议版本或重试。

实际登记在空操作与 TTL 检查之后要求 guard；无 guard 返回 ErrInvalidConfig，整个调用尚未进行 Redis I/O。空 IndexKey、清理后空成员及不带 AddIndex 的无锁多 Entry 保留旧行为，亚毫秒 TTL 保留原错误优先级。带 guard 的多项登记若后项失败，仍允许前项保留冗余索引；没有把原有分阶段提交改成整批事务承诺。

| 正常逻辑缺陷 | 极端运行条件 | 验证环境阻塞 |
| --- | --- | --- |
| **第六轮已修复：** 原无锁追加可跨代漏记，新入口拒绝该输入。TestRedisStorePrefixIndexRequiresGuard 的五种无 guard 拒绝场景在旧 wrapper 上全部失败；当前 memory/single/Cluster 共 33 个子例覆盖缺失/已有索引、nil/空 guards、前 no-op 后实际登记、零 I/O、业务及索引状态保留、空操作与共同 guard 的写入→替换→删除。修改 redis_prefix_index.go，接入约束同步 store.go、redis_store.go 和 README。 | 激活后租约过期、新 owner 完成重建的回归检查 Lua 拒写旧请求，不能写入迟到业务值、修改新 owner 或破坏新快照，代码处理符合预期。旧客户端绕过 guard 的剪枝注入仍保留，只通过测试私有步骤造状态，不伪称符合新契约。 | 真实单节点和 Cluster 契约回归已执行，无跳过；完整 T/R 见下表。精确 TTL 交错使用 miniredis，不修改真实 Redis 时钟。 |
| **第六轮已修复：Pipeline 失锁错误不能识别。** activate 单命令会归一化为 ErrRefreshLockLost，成员 Pipeline 原来只把 Lua 文本放入 PipelineExecError.Cause，errors.Is 返回 false。writePrefixIndexGroups 现在归一化 Cause，保留 Operation 和 FailedKeys，调用方可同时识别失锁及读取批次诊断。 | 回归让 A 的锁与 active 到期，B 在同一锁 key 上获得新 owner 并完成替换，A 成员提交被 Lua 拒绝；数据保护原本正确，修的是错误契约，不计为迟到写入或资源泄漏。 | 新共同锁交错在修复前因 errors.Is 不匹配失败，未放宽断言；修后同时检查 Pipeline 元数据和新快照/owner 保留。可控时钟只在 miniredis 执行，T/R 包含此回归。 |

Manager 的四处 AddIndex 构造分别用于业务值、空标记、字段负缓存和完成标记；普通提交均在 executeRefreshWithLock 的 withPrefixCommitLock 内，快速复用由 markReusedRefreshResult 取得同域锁，全量 ReplacePrefix 复用同组 guards。固定 key、Ring 及 Cluster 无固定 tag 的路径不生成可执行的前缀索引变更。直接 Store 调用的锁域一致性由调用方保证，同一 owner 不得被并发临界区复用；原无锁多 Entry + AddIndex 需持共同锁逐条提交或改走 Manager。

第六轮仅改变底层 Store 输入约束，仓库内示例通过 Manager 使用缓存，没有新增 route、请求字段、JSON tag、业务码或依赖。外部直接 Store 调用方不能由本仓库测试证明已经升级，发布前须按 README 检查；历史漏记在停止旧无锁写入后对账，代码修复不自动恢复既有遗漏。

## 第七轮输入与错误边界

| 正常逻辑缺陷 | 极端运行条件 | 验证环境阻塞 |
| --- | --- | --- |
| 公开读穿返回取消后仍把调用方 ContextPolicy 指针留给后台 flight，复用变量可让已取消操作继续回源。真实 miss 发布前复制显式策略，命中路径不增加复制；回归在 Redis 初读后取消，返回后修改原变量，Loader 必须不运行。 | 正常请求取消即可触发，不依赖 Redis 故障。 | miniredis 控制调度，旧实现复现失败，最终 T/R 包含新夹具；无阻塞。 |
| Loader 的空 map[int]string 原被视为合法空 Hash，清除旧值并写集合占位。空集合识别现在也要求字符串 key，非法值进入原 Store 校验；固定 key 与全量入口均保留原 Hash、TTL 和错误。 | Loader 类型错误属于普通调用边界，不是依赖故障。 | 12 个叶子同时覆盖非法空/非空及合法空值，修复前四个非法空值叶子失败；T/R。 |
| 合法二进制目标推导或显式使用非 UTF-8 Index 时，Prometheus WithLabelValues 触发 panic。适配器改用错误返回接口，按单个样本丢弃不可编码标签和负数计量，不改变业务 key 或合法标签；原始失败日志保存于本地验证目录。 | 无需故障注入，健康 Redis 上公开 GetState 和读穿即可触发；修复后缓存读写正常，合法 Index 仍能采样。 | T/R 覆盖全部记录入口、后续中文标签与公开二进制 key；无阻塞。 |
| SCAN 把真实业务 key `"\x00tcm:pidx"` 误当索引哨兵而漏删；现在仅索引遍历过滤哨兵。该精确值无法作为索引成员表示，整批 AddIndex 和启用索引的 ReplacePrefix 在写前返回 ErrInvalidConfig；纯写入、无索引 SCAN 和其它 NUL key 保持可用。 | 无需故障；旧输入形式上被接受但静默破坏索引。新校验不识别历史碰撞，运维须按 README 停旧写者后 SCAN 对账。 | 11 个子例覆盖两种清理、五种零写入拒绝和四种输入边界，使用独立 miniredis 避免触碰共享同名 key；T/R。 |
| 无新增迟到写入缺陷；guarded_write_batch 的外层错误归一化会丢失 PipelineExecError 元数据。现在归一化 Cause，同时保留失锁识别、Operation、FailedKeys。 | 租约过期注入的拒写原本符合预期，旧值及新 owner 不变；仅修复错误诊断契约。 | 公开 ReplacePrefix 红例原仅错误类型断言失败，修后 Is/AsType 和最终数据均满足；T/R。 |

本轮两个指标 helper 收口 20 处外部指标取值的错误处理；索引纯校验函数由整批预检和实际登记共用，避免复制输入规则。没有新增运行期状态、框架或依赖，也没有以额外遍历换取的输入保护宣称吞吐提升。

## 第七轮验证记录（历史）

以下检查均在 `table-cache` 仓库根目录针对最后一次源码修改后的候选执行。Go 1.26.5，darwin/amd64；按 README 配置本地单节点 Redis 8.2.2 和 Cluster 8.2.7。真实测试使用独立随机 key 并精确清理，未执行清库或清脚本缓存。

| 标记 | 命令或检查 | 最终结果 |
| --- | --- | --- |
| T | `go test -json -count=1 ./...` | 796 个测试及子测试通过，0 失败、0 跳过；核心包 11.816s，示例包 3.389s。 |
| R | `go test -race -json -count=1 ./...` | 同一范围 796 个通过，0 失败、0 跳过，无竞态报告；核心包 19.255s，示例包 4.294s。 |
| MVS | 临时 go.work 联用 admin-go，`go test -json -count=1 ./...` | Go 1.26.6、go-utils v1.26.27、go-redis v9.21.0 下同一范围 796 个通过，无失败/跳过；不修改两个仓库 go.mod/go.sum。 |
| V | `go vet ./...`、`gofmt -l .` | 退出码均为 0，无诊断、无待格式化文件。 |
| M | `go mod verify` | `all modules verified`；未变更模块版本或校验和。 |
| A | Go AST 对照第五轮结束快照，忽略注释与函数体 | 核心库 209 项、示例 21 项导出声明及签名不变；另人工核对 JSON tag、Redis key 模板与 Lua KEYS/ARGV/返回协议。 |
| D | 逐文件对照调用链、断言与文档 | 73 个文件各有一行，清单无遗漏、重复或多余路径。 |
| 格式与索引 | `git diff --check`、`git diff --cached --check`、`git status --short` | 差异检查通过；交付文件已暂存，无未暂存或未跟踪的任务文件，未创建提交。 |

源码候选 SHA-256 为 `6c20ae3a42ae0059d7edddffb78e8451f9a2316b49278c24034214985f5428ca`：将全部受版本控制的 Go（含测试）、Lua、go.mod、go.sum 按相对路径排序，依次连接路径、NUL、文件内容、NUL 后计算。文档更新不改变该源码摘要。

缺陷回归在旧实现上先复现失败，再验证修复。字段重名覆盖三拓扑；索引延迟用可控时钟，积压失信与有界维护恢复覆盖三拓扑；TLS 回归在原配置检查之外补真实握手和节点读写。第四轮剪枝交错覆盖 Store、Manager 两种 SCAN 策略和全量替换；第五轮补公开 Manager 复用、提交锁等待失败及 Loader 迟到结果。第六轮用正式契约回归替代原无锁成功的合法性预期，另覆盖共同锁中途失效；原缺陷日志保留为历史证据，未用 skip 隐藏失败。表中 T/R 只编译基准；第五轮另执行单/双 guard 清理基准，双 guard 分配从 168 B / 4 次降到 64 B / 1 次，范围与命令见 BENCHMARKS.md，不声明 Redis 吞吐提升。

## 注释与删减取舍（历史）

- `redis_store.go` 顶部 15 组嵌入源及执行值共用一段资产说明；各脚本的参数和失败语义在对应 Lua 头及执行入口解释。AST 将共享注释只绑定第一个 var，余 29 项属于工具不能表达块级范围，不重复添加 29 份同义注释。
- 示例的 User.ID/Name、ServiceContext.Redis/Cache、CacheLogic.svcCtx、userIDRequest.UserID 和 userIDsRequest.UserIDs 共 7 个字段由紧邻类型的共享说明覆盖数据来源、共享生命周期或请求校验边界；不重复添加只翻译字段名的行尾注释。AST 扫描退出码为 1，共提示 36 项，已逐项归入这 7 项及上述 29 项，没有将机械扫描写成零告警。默认扫描不包含测试，测试文件已逐文件人工检查逻辑和断言。仓库无项目自有 YAML 配置文件。
- 删除 `refreshLockName`、`waitRefreshRebuilt` 等私有转发，以及 preflight 已排除的负 TTL 分支；保留 `StoreValidator`、可选 Store 接口和编码/读集合 helper，它们承载公开扩展契约、复制编码或错误转换职责。
- 保留默认 Prometheus 桶的原复制表达式：上游导出的 DefBuckets 被设为空切片时，自定义 Option 仍观察到原有 nil；其余已保证非空的复制使用 slices.Clone。
- 第四轮三个集合转换 helper 分别被普通读取及快照读取共用，负责返回形状和分数错误校验；索引遍历以已有 keep 集合区分全删和保留，不增加模式状态或转发层。
- 第五轮 markReusedRefreshResult 的两个现有调用方均缺少提交锁，新方法集中抢锁、500ms 预算及失败日志；正常收尾已持锁，保留原入口避免重入。markRebuildResult 的 owner 仅来自本次 AcquireRefreshLock 使用的非空随机值，不再保留不可达的 TrimSpace/时间戳分支。
- 字段归一化与 Store 的字段读取共用现有清理函数；排序/去重仅修改已复制切片，不增加新状态或策略接口。Hash 分页的 COUNT 只是 Redis 提示，紧凑编码可能一次返回全部成员，因此实际规模检查放在 map 分配前。
- 第六轮只增加入口 guard 分支及既有 Pipeline Cause 归一化；新增测试 hook 仅统计 I/O 或控制明确交错。未新增运行期持久状态、框架或依赖；前轮示例只向现有地址转换函数传入 TLS 选择布尔值。旧 Redis 命令回退、公开 Bool/RebuildPolicy helper 和自定义 Store 能力不是已废弃代码；不能仅凭当前业务调用少而删除。

## 第八轮交付与维护（历史）

本轮不涉及业务数据库迁移、回填或业务数据补偿。须先按第八轮发布条件完成模块升级、停写和 namespace 清理或切换，再部署应用。旧版前缀索引可能已漏记业务成员，升级后的防护无法从现有标记中识别所有历史漏记；同版本运行期间的对账按 [README 的前缀索引维护说明](README.md#前缀索引维护) 执行，不能代替跨协议清理。未对用户已有业务 namespace 执行清理或恢复。回滚旧版本会重新引入剪枝缺陷，对账不能替代该修复。

第六轮已落实用户确认的输入契约调整；部署前须适配所有直接 AddIndex 调用方并停止旧无锁写入。不能仅传任意有效 guard 或复用并发 owner 来代替共同提交锁。回滚会重新允许无 guard 索引写入，不能恢复这类旧调用与前缀全量操作的并发；历史索引仍按 README 对账。示例旧 ID 别名仅等待原 TTL，不涉及业务数据迁移。

第七轮未运行 Redis 6.2 真机；第八轮补测见上文。哨兵切主和网络整体不可达演练仍未执行；TLS 只覆盖本机加密握手与节点路由，未覆盖 CA/主机名校验或真实 Cluster 故障切换。现有模拟测试只证明对应分支，不扩大为上述环境的验证结论。

非法空 Hash 已产生的历史集合占位无法自动区别于合法空结果；先修正 Loader 的 map key 类型，再显式刷新受影响 key 或允许全量的前缀。无需数据库迁移。

## admin-go 消费者接入（历史）

本节检查 admin-go 的实际表缓存调用链，不代表全仓审查 admin-go。缓存注册有 17 个 Loader；共享 ServiceContext 保存 Store 和指标，请求构造 Manager。单个 Manager 的并发上限不能据此解释为整个进程的数据库并发上限。未修改 bootstrap、ServiceContext 生命周期、HTTP 请求结构、业务码、数据库字段或初始化 SQL。

用户确认后，密钥业务缓存切换到独立 v2 根前缀，AppID 与版本逐段使用规范 RawURL Base64。严格解码后还须回编码一致，拒绝标准库允许的换行及其它别名。数据库继续存原值；查询结果必须与请求原值一致，避免 MySQL 的大小写、重音等价行被缓存到失效范围之外。新根前缀隔离旧原文 key；仅在旧前缀内编码仍会与字面值 `YQ` 等旧身份碰撞。

材料 Loader 按“资格探测→登记两个材料 key→主库权威重查→发布”执行。探测快照不发布；不存在且不属于当前稳定版或灰度版的版本不写负值、不登记索引。索引以 Redis TIME 毫秒维护 ZSet，先更新当前成员再清理严格超过两小时的至多 256 个成员。当前材料 TTL 最长 66 分钟、完整刷新预算最长 120 秒，合计小于两小时成员保护窗；调整这些上限必须同时重审保护窗。整键 TTL 另加一次不足 10% 的抖动，不能替代成员过期清理。

路由及材料写入统一通过 Manager。业务写后刷新先精确删除，等待旧回源结束并清除其完成标记，再刷新和回读；仅 Refresh 可能复用数据库提交前的快照。材料删除只使用同一部署应用、同一 AppID 的规范成员及确定版本提示，保留索引超集，不整键删除并发登记。无 Redis 的既有密钥读取继续使用主库；配置了 Redis 时，缓存错误不会静默转成数据库成功。

系统配置同样需要写后删除栅栏：旧主动刷新与更新请求属于同一 requested scope，直接 Refresh 可能把旧任务完成视为本次刷新成功。单项 RenewByUUID 保留原单项错误链，批量刷新保留原批量结果语义，两者复用已有精确失效入口。写结果不确定时也调用同一删除路径，继续尝试其余 key 并合并失败，不把旧值迟到写回后的状态报告为已失效。

| 正常逻辑缺陷 | 极端运行条件 | 验证环境阻塞 |
| --- | --- | --- |
| 配置 UUID 首段解析使合法 `a:b` 与 `a` 混用；密钥 `(a:b,c)` 与 `(a,b:c)` 生成同一旧 key。完整后缀还原及 v2 分段协议已修复，公开读取/刷新与真实预热检查不同数据不串读。 | 不需要中断依赖。 | 回归及真实 MySQL/Redis 已到达目标逻辑；无剩余阻塞。 |
| 旧密钥回源可覆盖停用结果；配置正常提交后的刷新可复用提交前主动任务的旧快照。公开业务入口通过确定屏障复现；写后先删除再刷新，成功不得遗留旧值，等待失败必须返回错误。 | 持有旧锁超过等待预算时返回可识别超时，重试可完成；属于受控并发失败，不新增无锁降级。 | 调度用 miniredis 与 GORM 查询回调控制，未伪称真实 MySQL 故障或网络时序。 |
| 密钥索引登记过晚会漏掉在途材料；整键删除会抹掉新登记；只续期整个集合会长期积累旧版本。现改为登记后主库重查、保留删除超集、按成员时间有界剪枝。 | 索引 WRONGTYPE 注入时停止业务 Hash 发布，错误向调用方返回，代码处理符合预期。 | 时钟边界和登记交错用可控夹具；单节点及 Cluster 运行真实登记 Lua，验证预热和索引读回。 |
| MySQL ai_ci 将大小写、重音别名映射到同一行，而 Redis 原值 key 不等，精确失效会遗漏别名。查询成功行现核对 UUID/版本原值；真实 MySQL 先证明别名命中，再证明公开调用拒绝且原值成功。 | 无需故障，合法普通请求可触发旧行为；不以改排序规则或禁止冒号掩盖错误。 | 真实测试采用原始密钥 DDL、独立库和事务回收，没有生产 DDL 变更。 |
| 此项为错误路径：普通配置写入成功时已走刷新，不走不确定结果的补偿删除。 | **原有韧性缺陷已修复：** SQL 实际提交但返回失败时，直接 DEL 可被旧 Loader 晚到结果覆盖。现用 Manager 删除并保留原 SQL 错误；删除等待失败时也保留 ErrWaitRebuildTimeout，外层可要求重试。回归注入 SQL 响应丢失，不宣称覆盖真实网络断连。 | 注入执行到真实 Update、Manager 和 Redis 分支；无环境阻塞。 |
| 预热集成测试的清理夹具遗漏嵌套 active 及摘要分片，业务写读已成功却在清理阶段失败。已按本次目标精确派生元 key，既有测试 namespace 也已回收；不计为生产缓存故障。 | 无依赖故障。 | 隔离目录首次全测缺少兄弟仓库路径，两项测试在读取快照前失败；补只读路径后全测通过。未修改业务代码来绕过快照校验。 |

### 接入文件账本

下表路径相对于 admin-go；只列本任务修改文件。调用方审查还覆盖缓存管理器、缓存 helper、安全缓存同步、ServiceContext、配置及密钥 handler/请求类型、密钥初始化 DDL、签名/加密中间件。api-go 只读搜索未发现这些私有密钥 key 的消费者，未改动该仓库。

| 文件 | 已核对的语义与边界 | 修改及验证对象 |
| --- | --- | --- |
| `common/rediskeys/redis_keys.go` | 注册和展示模板必须共用新根前缀，常量文件不混入函数；索引类型和 TTL 注释与实际命令相符。 | 同步四类 v2 模板、ZSet 及保护窗；原有静态规则和 helper 回归。 |
| `common/rediskeys/secret_key.go` | 逻辑 key 与部署命名空间分离，原始字节逐段编码，规范解码不收窄 HTTP 允许字符。 | 新增四个业务构造入口及 Loader 解码；读写、删除、预热共用。 |
| `common/rediskeys/secret_key_test.go` | 冒号组合、空段、空白、花括号、Unicode 和二进制值保持身份；新旧前缀不能相撞。 | 12 类输入及 10 类非法编码，回转与碰撞断言。 |
| `internal/logic/cache/table_cache_targets.go` | 配置 UUID 还原整个后缀；密钥参数精确解码，所有身份查询及最终行核对原值；登记失败不发布。 | 修复 UUID 首段串读及排序规则别名；材料先登记再重查，空值基础 TTL 只在 Store 抖动一次。 |
| `internal/logic/cache/lua_scripts.go` | 延续既有 embed、剥离资产头注释和 NewScript 入口，运行错误向 Loader 返回。 | 登记脚本接入；无需新框架或依赖。 |
| `internal/logic/cache/assets/register_secret_key_version.lua` | 单索引原子登记和有界剪枝，不承诺脚本运行错误回滚已执行命令。 | 注明参数单位、两小时依据及 256 成员上限；边界、持续续期与真实 Redis 预热回归。 |
| `internal/logic/cache/table_cache_uuid_test.go` | 从公开配置读穿及刷新入口检查完整 UUID、绑定查询参数及不同记录，不仅测试拆分 helper。 | 新增冒号、连续空段、内部空白、正常及空参数回归。 |
| `internal/logic/cache/table_cache_secret_key_test.go` | 公开 Manager 的解码、索引先后、负值资格、错误、剪枝、重登记和身份别名。 | 新增确定调度和 Redis 时间边界；GORM 回调只控制查询结果，不声称是真实 MySQL 并发。 |
| `internal/logic/cache/table_cache_context_test.go` | 各 Loader 使用自己的取消上下文，合法参数必须让测试到达数据库取消边界。 | 仅更新三个密钥 fixture；保留另一任务新增的其它断言。 |
| `internal/logic/cachemanage/warmup.go` | 数据库枚举最多 5001 条用于检测超限，最多执行 5000 个 key；读库枚举不代替主库权威快照。 | 三类密钥预热按数据库原值调用同一 key helper，不再裁剪或原文拼接。 |
| `internal/logic/cachemanage/warmup_secret_key_integration_test.go` | 公开预热→主库 Loader→真实 Redis→Hash 回读及索引；只使用专用空库和随机 key。 | 新增真实 MySQL 配合单节点、Cluster；12 项预热及两类索引检查。清理限定随机 namespace，并精确派生本次索引元 key，逐 key UNLINK。 |
| `internal/logic/config/config.go` | 人工刷新及写后单项刷新不能复用提交前的完成标记，原单项错误链必须保留。 | RenewByUUID 先调用既有精确失效入口，再维持原单项刷新。 |
| `internal/logic/config/excel.go` | 批量成功刷新和写结果不确定的失效必须与在途 Loader 使用同一删除锁；空集合不依赖 Redis。 | 集中 Manager 精确删除并合并失败；批量刷新先失效，保留原去重、刷新并发和返回语义。 |
| `internal/logic/config/config_cache_fence_test.go` | 公开 Update 的正常提交、提交响应丢失及删除超时三条链路，SQL 原因与失效错误不能相互覆盖。 | 新增真实 Manager/miniredis 与 GORM 回调屏障，检查最终新值、原错误、超时原因及重试；另检查空集合/无 Redis。 |
| `internal/logic/secretkey/secret_key.go` | 实际签名/加密读路由及材料、管理写后刷新、负值、取消、缓存故障及 nil Redis；索引归属和并发失效。 | 删除重复的直接 Redis Hash 写入；Manager 删除后刷新，回读调用方所需材料；nil Redis 查询同样核对身份。 |
| `internal/logic/secretkey/secret_key_test.go` | 路径、状态及既有输入契约，精确删除不能移除整个索引。 | 更新 v2/ZSet fixture；原孤立负值布尔断言迁到真实 Loader/Redis 测试。 |
| `internal/logic/secretkey/secret_key_cache_test.go` | 旧路由回源与停用交错、材料登记前后两个删除窗口、脏索引、空标记及真实 AES 文件引用。 | 新增显式同步屏障；成功不得留旧值，等待超时必须可识别且能重试，无 Redis 不再访问 nil 客户端。 |
| `internal/logic/secretkey/secret_key_identity_integration_test.go` | 原始 DDL 的 ai_ci 查询确实匹配别名，再检查公开路由/AES 的身份拒绝和原值成功。 | 新增真实 MySQL、Redis/nil Redis 两分支；独立库、事务回滚回收数据。 |
| `docs/site/接口文档/后台系统/秘钥管理接口.md` | 运行态缓存格式、身份语义、索引保护窗、写后同步失败及旧部署切换。 | 同步 v2 协议和运维顺序；HTTP/数据库结构原样保留。 |
| `docs/site/接口文档/后台系统/基础规范与认证接口.md` | 签名/加密运行时与管理缓存必须使用同一协议。 | 同步读取、登记及失败边界，链接完整切换说明。 |

### 并行工作区保护（第七轮合回记录）

在共享目录已完成配置 UUID 修复后建立隔离快照，后续变更均在独立 worktree 完成。合回前对每个目标核对实时内容与基线，生成并检查 19 个文件的精确补丁；另外一个修改文件是已在基线内的 UUID 回归。补丁应用后核对结果与候选逐字节一致，非任务文件无变化，原有 986 个索引条目的 blob 和 mode 均未改变。仅暂存本轮八个新增交付文件，未整文件暂存已有大差异，也未覆盖其他任务的缓存上下文测试。该保护记录针对本次合回时点，不限制其他任务之后继续编辑。

### 第七轮消费者验证（历史）

以下命令在合回后的 admin-go 根目录执行，使用临时 go.work 联用当前 table-cache；Go 1.26.6、go-utils v1.26.27、go-redis v9.21.0。共享目录的交付文件与隔离候选逐字节一致；没有用旧隔离测试结果替代合回后的全测。

| 命令与范围 | 最终结果 | 证据边界 |
| --- | --- | --- |
| `go test -json -count=1 ./...` | 2652 项测试及子测试通过，19 项跳过，0 失败。 | 108 个有测试包通过；跳过项需要各自 MySQL、Kafka 或 XDB 环境，不能解释为已验证。 |
| `go test -race -json -count=1 ./common/rediskeys ./internal/logic/cache ./internal/logic/cachemanage ./internal/logic/secretkey ./internal/logic/config ./internal/svc` | 421 项通过，6 项跳过，0 失败，无竞态报告。 | 六包的跳过项是既有配置/密钥 MySQL 回归，随后另行真实执行，见 MYSQL-W；不把后续普通测试称为 race。 |
| `go vet ./...`、任务 Go 文件 `gofmt -l` | 退出码为 0，无诊断和格式差异。 | 未格式化其它任务文件。 |
| `go test -tags=integration -json -count=1 -run '^TestSecretKeyWarmupPreservesIdentifiers$' ./internal/logic/cachemanage`，分别使用 single / cluster RedisConfig | 两次均通过、无跳过；各 12 项预热、Hash 回读和索引成员检查。 | 使用专用真实 MySQL 8.0，Redis 8.2.2 单节点及 8.2.7 Cluster，通过生产 Redis 工厂建连；测试只回收自有表和随机缓存。 |
| `go test -tags=integration -race -json -count=1 -run '^TestSecretKeyCacheRejectsSQLIdentityAliases$' ./internal/logic/secretkey` | 3 项通过，无跳过或竞态。 | 真实 MySQL 原始 DDL，Redis 分支使用 miniredis，另覆盖 nil Redis；不声称在真实 Redis 重放身份并发。 |
| `go test -tags=integration -json -count=1 -run '^TestTableCacheManagerCancelsSlowMySQLLoader$' ./internal/logic/cache` | 通过，无跳过。 | 真实 MySQL 慢查询由 150ms Loader 预算触发取消，在 1 秒内返回；父请求有效、连接 InUse 为 0、不发布缓存，不承诺服务端语句立即停止。 |
| MYSQL-W：下列六个既有配置/密钥数据库用例 | 连同子例共 17 项通过，无跳过或失败。 | 初始化本任务隔离库的 sys_config、secret_key、secret_key_version 现有资产，真实创建/编辑/导入、树移动、状态及 CAS；未操作用户数据库。 |
| `git diff --check`、`git diff --cached --check`、`git status --short` | 两个仓库差异检查通过，任务新增文件已暂存。 | admin-go 既有文件的本轮精确差异保留在工作区，原有暂存内容未变；未创建提交。 |

MYSQL-W 的实际命令为：

```sh
go test -json -count=1 -run '^(TestSecretKeyWritesPreserveStatus|TestSysConfigMoveTreeBatches|TestSysConfigMoveTree|TestSysConfigCreatesPreserveGroupType|TestSysConfigSingleWritesSkipTransaction|TestSysConfigUpdateCASConflict)$' ./internal/logic/secretkey ./internal/logic/config
```

真实 MySQL 运行时显式配置 INTEGRATION_MYSQL_DSN 或 CRON_ADMIN_TEST_MYSQL_DSN，并按测试要求设置 CRON_ADMIN_TEST_DISPOSABLE；真实 Redis 通过 INTEGRATION_REDIS_CONFIG 提供认证和地址映射。全测剩余 13 个未执行的集成入口属于回填、角色管理、Kafka、XDB、用户标签、运行配置、RBAC、用户身份和任务历史，不据此宣称整个 admin-go 已完成生产环境验收。

验证结束后已回收本任务专用 MySQL 容器及匿名数据卷；未停止现有 Redis 服务、其它任务容器或用户数据库。

消费者候选摘要为 `59f5aa7e5ad62872ed5f296e9fe53f468c7780c16501df8f7217ad1fe49b942c`：对上表交付范围内 17 个 Go 文件、1 个 Lua 文件以及未变更的 go.mod/go.sum，按相对路径排序，依次连接路径、NUL、内容、NUL 后计算 SHA-256。两份接口文档不计入源码摘要。本轮没有吞吐前后对照；密钥冷回源增加索引资格探测和权威点查，用于关闭失效竞态，不宣称数据库吞吐提升。

### 消费者发布边界

admin-go 的 go.mod 仍引用 table-cache v1.26.2；本轮用仓库外临时 go.work 联调当前源码，没有提交本机 replace。发布前必须发布包含本库修复的版本、更新消费者依赖并重新构建，再确认产物使用该版本。当前工作区测试结果不能证明现有部署已经取得本库修复。

密钥协议切换无需数据库迁移。先停止旧协议写入者及旧预热任务，再统一升级、按新模板预热并验证读回；不双读旧 key，不自动清理用户 namespace。旧 key 只在归属明确且旧写入停止后按精确范围清理，否则等待实际 TTL。回滚也须停止新写入后按旧协议重建，不能把残留旧缓存当作当前状态。业务写入已成功而返回 syncPending 的操作只重试缓存同步，不重复执行数据库变更。

</details>

</details>

</details>

</details>

</details>
