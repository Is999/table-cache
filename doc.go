// Package tablecache 管理 Redis 中的表数据缓存，支持按需回源、批量预热和主动失效。
//
// 用 [NewRedisStore] 接入已有的 Redis 客户端，再用 [NewManager] 注册
// [Target]。多个请求可以共用同一个 [Manager]，客户端由调用方负责关闭。
//
// 注册时使用逻辑 key，例如 greeting。使用默认前缀时，将 tc:greeting
// 传给 [Manager.LoadThrough]，未命中时由 [Loader] 回源并写回。
// 只想查看缓存状态时使用 [Manager.GetState]。读取成功后，只有
// [LookupResult] 的 State 为 [LookupStateHit] 时才使用接收对象中的值。
package tablecache
