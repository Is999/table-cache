package tablecache_test

import (
	"context"
	"fmt"
	"time"

	tablecache "github.com/Is999/table-cache"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// ExampleManager_LoadThrough 展示同一个 key 首次回源写回、再次直接命中的区别。
func ExampleManager_LoadThrough() {
	// 示例用独立的内存 Redis，业务服务可复用启动时创建的客户端。
	server, err := miniredis.Run()
	if err != nil {
		fmt.Println("启动示例 Redis 失败")
		return
	}
	defer server.Close()
	client := redis.NewClient(&redis.Options{
		Addr:                  server.Addr(), // 仅连接本次示例的临时端口
		ContextTimeoutEnabled: true,          // 让请求期限约束 Redis 读写
	})
	defer client.Close()

	// Manager 为逻辑 key 添加默认前缀，Loader 按收到的实际 key 写回。
	target := tablecache.Target{
		Key: "greeting",  // 固定 key，默认使用 String
		TTL: time.Minute, // 写入值继承目标的基础过期时间
		Loader: func(_ context.Context, params tablecache.LoadParams) ([]tablecache.Entry, error) {
			return []tablecache.Entry{{Key: params.Key, Value: "hello"}}, nil
		},
	}
	store := tablecache.NewRedisStore(client)
	manager, err := tablecache.NewManager(store, []tablecache.Target{target})
	if err != nil {
		fmt.Println("注册缓存目标失败")
		return
	}

	// nil 沿用注册的 Loader。State 表示最终结果，Refreshed 表示是否参与了刷新。
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for range 2 {
		var value string
		result, err := manager.LoadThrough(ctx, "tc:greeting", &value, nil)
		if err != nil {
			fmt.Println("读穿缓存失败")
			return
		}
		// miss 和 empty 都不会填充接收对象。
		if result.State != tablecache.LookupStateHit {
			fmt.Println("没有可用的值", result.State)
			return
		}
		fmt.Printf("state=%s refreshed=%t value=%q\n", result.State, result.Refreshed, value)
	}
	// Output:
	// state=hit refreshed=true value="hello"
	// state=hit refreshed=false value="hello"
}

// ExampleBuildLoadThroughBatchAdminResponse 展示如何从部分失败的批次中识别成功项。
func ExampleBuildLoadThroughBatchAdminResponse() {
	// 第一项命中空值占位，读取成功。第二项的目标未注册，只有这一项失败。
	results := []tablecache.LoadThroughBatchResult{
		{Key: "tc:user:1", LookupResult: tablecache.LookupResult{State: tablecache.LookupStateEmpty}},
		{Key: "tc:unknown", Error: tablecache.ErrTargetNotFound},
	}

	// 管理页按公开结果码处理失败项，原始错误仅供内部诊断。
	response := tablecache.BuildLoadThroughBatchAdminResponse(results)
	fmt.Println(response.Code)
	for _, item := range response.Items {
		fmt.Printf("success=%t code=%s state=%q\n", item.Success, item.Code, item.State)
	}
	// Output:
	// partial_failure
	// success=true code=ok state="empty"
	// success=false code=target_not_found state=""
}
