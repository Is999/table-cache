package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Is999/go-utils/errors"
	"github.com/alicebob/miniredis/v2"
	miniredisserver "github.com/alicebob/miniredis/v2/server"
	"github.com/redis/go-redis/v9"
)

// testContext 为 Go 1.22 测试提供基础上下文；取消场景在用例内显式派生并控制时序。
func testContext() context.Context {
	return context.Background()
}

// runStandaloneRedis 创建明确模拟 standalone 拓扑的 miniredis，避免示例测试依赖不完整的 CLUSTER INFO 实现。
func runStandaloneRedis(t *testing.T) *miniredis.Miniredis {
	t.Helper()
	instance := miniredis.RunT(t)
	instance.Server().SetPreHook(func(peer *miniredisserver.Peer, command string, args ...string) bool {
		if !strings.EqualFold(command, "cluster") || len(args) != 1 || !strings.EqualFold(args[0], "info") {
			return false
		}
		peer.WriteError("ERR This instance has cluster support disabled")
		return true
	})
	return instance
}

// failingUserModel 返回带敏感文本的错误，用于验证 HTTP 输出不会泄漏下游细节。
type failingUserModel struct{}

// FindOne 模拟数据库查询失败。
func (failingUserModel) FindOne(ctx context.Context, id int64) (*User, error) {
	return nil, errors.Errorf("database password=secret user_id=%d", id)
}

// FindAll 模拟全量数据库查询失败。
func (failingUserModel) FindAll(ctx context.Context) ([]User, error) {
	return nil, errors.Errorf("database password=secret full scan")
}

// 这些数据源覆盖可承载 nil 的非指针类型；方法不访问接收者，以免用方法 panic 代替构造校验。
type mapUserModel map[int64]User
type sliceUserModel []User
type funcUserModel func()
type chanUserModel chan User

func (mapUserModel) FindOne(context.Context, int64) (*User, error) { return nil, nil }
func (mapUserModel) FindAll(context.Context) ([]User, error)       { return nil, nil }
func (sliceUserModel) FindOne(context.Context, int64) (*User, error) {
	return nil, nil
}
func (sliceUserModel) FindAll(context.Context) ([]User, error) { return nil, nil }
func (funcUserModel) FindOne(context.Context, int64) (*User, error) {
	return nil, nil
}
func (funcUserModel) FindAll(context.Context) ([]User, error) { return nil, nil }
func (chanUserModel) FindOne(context.Context, int64) (*User, error) {
	return nil, nil
}
func (chanUserModel) FindAll(context.Context) ([]User, error) { return nil, nil }

// TestNewUserCacheModelValidation 要求缺失数据源在构造期拒绝，合法零值不误判且整个校验不连接 Redis。
func TestNewUserCacheModelValidation(t *testing.T) {
	var dials atomic.Int64
	client := redis.NewClient(&redis.Options{
		Addr: "127.0.0.1:1",
		Dialer: func(context.Context, string, string) (net.Conn, error) {
			dials.Add(1)
			return nil, errors.New("unexpected Redis dial")
		},
	})
	t.Cleanup(func() { _ = client.Close() })
	for _, test := range []struct {
		name    string
		model   userModel
		invalid bool
	}{
		{name: "nil interface", invalid: true},
		{name: "nil pointer", model: (*memoryUserModel)(nil), invalid: true},
		{name: "nil map", model: mapUserModel(nil), invalid: true},
		{name: "nil slice", model: sliceUserModel(nil), invalid: true},
		{name: "nil func", model: funcUserModel(nil), invalid: true},
		{name: "nil chan", model: chanUserModel(nil), invalid: true},
		{name: "zero value", model: failingUserModel{}},
		{name: "empty pointer", model: new(memoryUserModel)},
		{name: "empty map", model: mapUserModel{}},
		{name: "empty slice", model: sliceUserModel{}},
		{name: "non-nil func", model: funcUserModel(func() {})},
		{name: "non-nil chan", model: make(chanUserModel)},
	} {
		t.Run(test.name, func(t *testing.T) {
			cache, err := NewUserCache(client, test.model)
			if test.invalid {
				if cache != nil || err == nil || err.Error() != "示例用户数据源不能为空" {
					t.Fatalf("NewUserCache() cache=%v error=%v, want nil and missing data source error", cache, err)
				}
			} else if cache == nil || err != nil {
				t.Fatalf("NewUserCache() cache=%v error=%v, want accepted model", cache, err)
			}
		})
	}
	if got := dials.Load(); got != 0 {
		t.Fatalf("constructor Redis dials = %d, want 0", got)
	}
}

// newTestUserCache 创建使用独立内存 Redis 的示例缓存。
func newTestUserCache(t *testing.T, model userModel) (*UserCache, *redis.Client) {
	t.Helper()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Errorf("redis client close error = %v", err)
		}
	})
	cache, err := NewUserCache(client, model)
	if err != nil {
		t.Fatalf("NewUserCache() error = %v", err)
	}
	return cache, client
}

// TestUserCacheFlow 验证示例默认前缀下的读穿、空值保护、刷新和批量流程都可运行。
func TestUserCacheFlow(t *testing.T) {
	ctx := context.Background()
	cache, client := newTestUserCache(t, NewMemoryUserModel())

	user, err := cache.GetForBiz(ctx, 1)
	if err != nil {
		t.Fatalf("GetForBiz(1) error = %v", err)
	}
	if user == nil || user.ID != 1 || user.Name != "alpha" {
		t.Fatalf("GetForBiz(1) = %+v, want alpha user", user)
	}
	if exists := client.Exists(ctx, exampleKeyPrefix+"user_profile:1").Val(); exists != 1 {
		t.Fatalf("prefixed cache key exists = %d, want 1", exists)
	}
	for _, invalidKey := range []string{
		exampleKeyPrefix + "user_profile::",
		exampleKeyPrefix + "user_profile::1::",
		exampleKeyPrefix + "user_profile:1:",
		exampleKeyPrefix + "user_profile:1:extra",
		exampleKeyPrefix + "user_profile:01",
		exampleKeyPrefix + "user_profile:+1",
		exampleKeyPrefix + "user_profile:0",
		exampleKeyPrefix + "user_profile:-1",
	} {
		if err := cache.Manager().RefreshByKey(ctx, invalidKey); err == nil {
			t.Fatalf("RefreshByKey(%s) error = nil", invalidKey)
		}
		if exists := client.Exists(ctx, invalidKey).Val(); exists != 0 {
			t.Fatalf("invalid alias key %s exists = %d, want 0", invalidKey, exists)
		}
	}
	if err := cache.Manager().RefreshAll(ctx); err != nil {
		t.Fatalf("RefreshAll() error = %v", err)
	}
	if exists := client.Exists(ctx, exampleKeyPrefix+"user_profile:1", exampleKeyPrefix+"user_profile:2", exampleKeyPrefix+"user_profile:3").Val(); exists != 3 {
		t.Fatalf("full refresh cache keys = %d, want 3", exists)
	}

	missing, err := cache.GetForBiz(ctx, 404)
	if err != nil {
		t.Fatalf("GetForBiz(404) error = %v", err)
	}
	if missing != nil {
		t.Fatalf("GetForBiz(404) = %+v, want nil", missing)
	}

	if err := cache.RefreshFromAdmin(ctx, 2); err != nil {
		t.Fatalf("RefreshFromAdmin(2) error = %v", err)
	}
	response, err := cache.WarmupByTaskWithSummary(ctx, []int64{1, 2})
	if err != nil {
		t.Fatalf("WarmupByTaskWithSummary() error = %v", err)
	}
	if !response.Success || response.Code != "ok" || response.Summary.Success != 2 {
		t.Fatalf("WarmupByTaskWithSummary() response = %+v, want two successes", response)
	}
	readResponse, err := cache.LoadThroughBatchForAdmin(ctx, []int64{1, 404})
	if err != nil {
		t.Fatalf("LoadThroughBatchForAdmin() error = %v", err)
	}
	if !readResponse.Success || readResponse.Code != "ok" || len(readResponse.Items) != 2 || readResponse.Items[1].Code != "ok" || readResponse.Items[1].State != "empty" {
		t.Fatalf("LoadThroughBatchForAdmin() response = %+v, want hit and empty", readResponse)
	}
}

// TestUserCacheClusterSkipsUntaggedRefreshAll 验证 Cluster 示例不会声明无法安全执行的普通前缀全量刷新。
func TestUserCacheClusterSkipsUntaggedRefreshAll(t *testing.T) {
	client := redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{"127.0.0.1:1"}})
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Errorf("cluster client close error = %v", err)
		}
	})
	cache, err := NewUserCache(client, failingUserModel{})
	if err != nil {
		t.Fatalf("NewUserCache() error = %v", err)
	}
	results, summary, err := cache.Manager().RefreshAllWithSummary(context.Background())
	if err != nil {
		t.Fatalf("RefreshAllWithSummary() error = %v", err)
	}
	if len(results) != 0 || summary.Total != 0 {
		t.Fatalf("RefreshAllWithSummary() results=%v summary=%+v, want empty", results, summary)
	}
}

// TestAdminRoutesValidateRequests 验证示例路由限制方法、请求体和批量大小。
func TestAdminRoutesValidateRequests(t *testing.T) {
	cache, _ := newTestUserCache(t, NewMemoryUserModel())
	mux := http.NewServeMux()
	registerRoutes(mux, &ServiceContext{Cache: cache, TableList: cache.Manager().Items()})

	tooManyIDs := make([]string, 0, maxBatchUserIDs+1)
	for index := 1; index <= maxBatchUserIDs+1; index++ {
		tooManyIDs = append(tooManyIDs, fmt.Sprintf("%d", index))
	}
	tests := []struct {
		name   string
		method string
		path   string
		body   string
		status int
	}{
		{name: "items method", method: http.MethodPost, path: "/tablecache/items", status: http.StatusMethodNotAllowed},
		{name: "unknown field", method: http.MethodPost, path: "/tablecache/user/refresh", body: `{"userId":1,"password":"secret"}`, status: http.StatusBadRequest},
		{name: "invalid id", method: http.MethodPost, path: "/tablecache/user/refresh", body: `{"userId":0}`, status: http.StatusBadRequest},
		{name: "empty batch", method: http.MethodPost, path: "/tablecache/user/read", body: `{"userIds":[]}`, status: http.StatusBadRequest},
		{name: "large batch", method: http.MethodPost, path: "/tablecache/user/warmup", body: `{"userIds":[` + strings.Join(tooManyIDs, ",") + `]}`, status: http.StatusBadRequest},
		{name: "body too large", method: http.MethodPost, path: "/tablecache/user/refresh", body: strings.Repeat(" ", int(maxRequestBodyBytes)+1), status: http.StatusBadRequest},
		{name: "multiple json", method: http.MethodPost, path: "/tablecache/user/refresh", body: `{"userId":1}{"userId":2}`, status: http.StatusBadRequest},
		{name: "invalid query id", method: http.MethodGet, path: "/biz/user?userId=invalid", status: http.StatusBadRequest},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			request := httptest.NewRequest(test.method, test.path, strings.NewReader(test.body))
			response := httptest.NewRecorder()
			mux.ServeHTTP(response, request)
			if response.Code != test.status {
				t.Fatalf("status = %d body=%s, want %d", response.Code, response.Body.String(), test.status)
			}
			if strings.Contains(response.Body.String(), "secret") {
				t.Fatalf("response leaked request detail: %s", response.Body.String())
			}
		})
	}
}

// TestAdminRoutesHideDownstreamError 验证下游原始错误仅保留在 Go 返回值，不进入 HTTP JSON。
func TestAdminRoutesHideDownstreamError(t *testing.T) {
	cache, _ := newTestUserCache(t, failingUserModel{})
	mux := http.NewServeMux()
	registerRoutes(mux, &ServiceContext{Cache: cache, TableList: cache.Manager().Items()})

	request := httptest.NewRequest(http.MethodPost, "/tablecache/user/read", strings.NewReader(`{"userIds":[1]}`))
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", response.Code)
	}
	body := response.Body.String()
	if strings.Contains(body, "password=secret") || strings.Contains(body, "database") {
		t.Fatalf("response leaked downstream error: %s", body)
	}
	if strings.Contains(body, `"error":`) {
		t.Fatalf("response contains removed error field: %s", body)
	}
	if !strings.Contains(body, `"code":"partial_failure"`) || !strings.Contains(body, `"code":"internal_error"`) {
		t.Fatalf("response = %s, want safe batch and item codes", body)
	}
}

// TestNormalizeUserIDs 验证批量参数会保持顺序去重。
func TestNormalizeUserIDs(t *testing.T) {
	userIDs, err := normalizeUserIDs([]int64{2, 1, 2})
	if err != nil {
		t.Fatalf("normalizeUserIDs() error = %v", err)
	}
	if len(userIDs) != 2 || userIDs[0] != 2 || userIDs[1] != 1 {
		t.Fatalf("normalizeUserIDs() = %#v, want [2 1]", userIDs)
	}
}

// TestLoadConfigValidation 验证 Redis 模式、数值和 TLS 配置错误会在启动前失败。
func TestLoadConfigValidation(t *testing.T) {
	envKeys := []string{
		"TABLECACHE_HTTP_ADDR",
		"TABLECACHE_REDIS_TYPE",
		"TABLECACHE_REDIS_ADDRS",
		"TABLECACHE_REDIS_ADDR_MAP",
		"TABLECACHE_REDIS_PASSWORD",
		"TABLECACHE_REDIS_DB",
		"TABLECACHE_REDIS_POOL_SIZE",
		"TABLECACHE_REDIS_TLS",
		"TABLECACHE_REDIS_TLS_INSECURE_SKIP_VERIFY",
	}
	tests := []struct {
		name    string
		values  map[string]string
		wantErr bool
	}{
		{name: "defaults"},
		{name: "valid cluster", values: map[string]string{"TABLECACHE_REDIS_TYPE": "cluster", "TABLECACHE_REDIS_ADDRS": "127.0.0.1:7001,127.0.0.1:7002"}},
		{name: "invalid type", values: map[string]string{"TABLECACHE_REDIS_TYPE": "sentinel"}, wantErr: true},
		{name: "invalid db", values: map[string]string{"TABLECACHE_REDIS_DB": "x"}, wantErr: true},
		{name: "negative db", values: map[string]string{"TABLECACHE_REDIS_DB": "-1"}, wantErr: true},
		{name: "invalid pool", values: map[string]string{"TABLECACHE_REDIS_POOL_SIZE": "0"}, wantErr: true},
		{name: "invalid tls", values: map[string]string{"TABLECACHE_REDIS_TLS": "maybe"}, wantErr: true},
		{name: "insecure without tls", values: map[string]string{"TABLECACHE_REDIS_TLS_INSECURE_SKIP_VERIFY": "true"}, wantErr: true},
		{name: "invalid addr map", values: map[string]string{"TABLECACHE_REDIS_ADDR_MAP": "redis-node"}, wantErr: true},
		{name: "duplicate addr map", values: map[string]string{"TABLECACHE_REDIS_ADDR_MAP": "node=127.0.0.1,node=127.0.0.2"}, wantErr: true},
		{name: "single multiple addresses", values: map[string]string{"TABLECACHE_REDIS_ADDRS": "127.0.0.1:6379,127.0.0.1:6380"}, wantErr: true},
		{name: "empty address list", values: map[string]string{"TABLECACHE_REDIS_ADDRS": ",, "}, wantErr: true},
		{name: "cluster db", values: map[string]string{"TABLECACHE_REDIS_TYPE": "cluster", "TABLECACHE_REDIS_DB": "1"}, wantErr: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			for _, key := range envKeys {
				t.Setenv(key, "")
			}
			for key, value := range test.values {
				t.Setenv(key, value)
			}
			_, err := loadConfig()
			if (err != nil) != test.wantErr {
				t.Fatalf("loadConfig() error = %v, wantErr %v", err, test.wantErr)
			}
		})
	}
}

// TestValidateConfigRejectsEmptyRedisAddress 避免直接配置的空节点触发 go-redis 默认地址回退。
func TestValidateConfigRejectsEmptyRedisAddress(t *testing.T) {
	for _, test := range []struct {
		name  string
		typ   string
		addrs []string
	}{
		{name: "empty single", typ: "single", addrs: []string{""}},
		{name: "blank single", typ: "single", addrs: []string{" "}},
		{name: "empty cluster seed", typ: "cluster", addrs: []string{"127.0.0.1:7001", ""}},
	} {
		t.Run(test.name, func(t *testing.T) {
			config := Config{HTTPAddr: defaultHTTPAddr, RedisType: test.typ, RedisAddrs: test.addrs, RedisPoolSize: 1}
			if err := validateConfig(config); err == nil {
				t.Fatal("validateConfig() error = nil, want invalid Redis address")
			}
		})
	}
}

// TestIsClusterShardsUnsupported 验证 Redis 6.2 会选择 ClusterSlots 协议。
func TestIsClusterShardsUnsupported(t *testing.T) {
	if !isClusterShardsUnsupported(errors.New("ERR unknown subcommand 'SHARDS'. Try CLUSTER HELP.")) {
		t.Fatalf("Redis 6.2 unknown subcommand should enable ClusterSlots fallback")
	}
	if isClusterShardsUnsupported(errors.New("ERR cluster is down")) {
		t.Fatalf("unrelated cluster error should not enable fallback")
	}
}

// clusterShardsReplyHook 提供固定 SHARDS 响应，隔离拓扑转换测试的网络依赖。
type clusterShardsReplyHook struct{ node redis.Node }

func (h clusterShardsReplyHook) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h clusterShardsReplyHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}
func (h clusterShardsReplyHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if shardCmd, ok := cmd.(*redis.ClusterShardsCmd); ok {
			shardCmd.SetVal([]redis.ClusterShard{{
				Slots: []redis.SlotRange{{Start: 0, End: 16383}},
				Nodes: []redis.Node{h.node},
			}})
			return nil
		}
		return fmt.Errorf("unexpected command %s", cmd.Name())
	}
}

// TestClusterTopologySelectsTransportPort 检查地址改写后，master 客户端的端口与 TLS 配置仍匹配。
func TestClusterTopologySelectsTransportPort(t *testing.T) {
	for _, test := range []struct {
		name string
		tls  bool
		port int64
		want string
	}{
		{name: "plain dual port", port: 6379, want: "mapped.example:6379"},
		{name: "TLS dual port", tls: true, port: 6379, want: "mapped.example:6380"},
		{name: "TLS only", tls: true, port: 0, want: "mapped.example:6380"},
	} {
		t.Run(test.name, func(t *testing.T) {
			var tlsConfig *tls.Config
			if test.tls {
				tlsConfig = &tls.Config{MinVersion: tls.VersionTLS12}
			}
			seed := redis.NewClient(&redis.Options{Addr: "seed.example:6380", TLSConfig: tlsConfig})
			t.Cleanup(func() { _ = seed.Close() })
			seed.AddHook(clusterShardsReplyHook{node: redis.Node{
				ID: "master", Role: "master", Endpoint: "redis.example", IP: "127.0.0.1",
				Port: test.port, TLSPort: 6380, Health: "online",
			}})
			slots, err := loadClusterTopologySlots(testContext(), seed, map[string]string{"redis.example": "mapped.example"})
			if err != nil {
				t.Fatal(err)
			}
			cluster := redis.NewClusterClient(&redis.ClusterOptions{
				TLSConfig:    tlsConfig,
				ClusterSlots: func(context.Context) ([]redis.ClusterSlot, error) { return slots, nil },
			})
			t.Cleanup(func() { _ = cluster.Close() })
			var count atomic.Int64
			err = cluster.ForEachMaster(testContext(), func(_ context.Context, master *redis.Client) error {
				count.Add(1)
				options := master.Options()
				t.Logf("master addr=%s TLS=%t", options.Addr, options.TLSConfig != nil)
				if options.Addr != test.want || (options.TLSConfig != nil) != test.tls {
					return fmt.Errorf("master addr=%s TLS=%t, want addr=%s TLS=%t", options.Addr, options.TLSConfig != nil, test.want, test.tls)
				}
				return nil
			})
			if err != nil {
				t.Error(err)
			}
			if count.Load() != 1 {
				t.Errorf("master count=%d, want 1", count.Load())
			}
		})
	}
}

// TestNewRedisClientClusterTLS 验证真实 TLS 握手、SHARDS 解析和 master 读写使用同一传输配置。
func TestNewRedisClientClusterTLS(t *testing.T) {
	// 复用标准库测试证书；本测试跳过身份校验，只验证加密传输与端口路由。
	certificateServer := httptest.NewTLSServer(http.NotFoundHandler())
	t.Cleanup(certificateServer.Close)
	serverTLS := &tls.Config{Certificates: certificateServer.TLS.Certificates, MinVersion: tls.VersionTLS12}
	certificateServer.Close()
	server := miniredis.NewMiniRedis()
	if err := server.StartTLS(serverTLS); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(server.Close)
	tlsPort := server.Server().Addr().Port

	// 明文端口只统计误连并立即关闭，错误路由不会卡在 TLS 握手阶段。
	plain, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var plainConnections atomic.Int64
	var acceptLoop sync.WaitGroup
	acceptLoop.Add(1)
	go func() {
		defer acceptLoop.Done()
		for {
			conn, err := plain.Accept()
			if err != nil {
				return
			}
			plainConnections.Add(1)
			_ = conn.Close()
		}
	}()
	t.Cleanup(func() {
		_ = plain.Close()
		acceptLoop.Wait()
	})
	plainPort := plain.Addr().(*net.TCPAddr).Port

	// miniredis 默认不返回 tls-port；只替换双端口拓扑，握手与数据命令仍由它处理。
	var shardsCalls atomic.Int64
	server.Server().SetPreHook(func(peer *miniredisserver.Peer, command string, args ...string) bool {
		if !strings.EqualFold(command, "cluster") || len(args) != 1 || !strings.EqualFold(args[0], "shards") {
			return false
		}
		shardsCalls.Add(1)
		peer.WriteLen(1)
		peer.WriteMapLen(2)
		peer.WriteBulk("slots")
		peer.WriteLen(2)
		peer.WriteInt(0)
		peer.WriteInt(16383)
		peer.WriteBulk("nodes")
		peer.WriteLen(1)
		peer.WriteMapLen(6)
		peer.WriteBulk("id")
		peer.WriteBulk("master")
		peer.WriteBulk("endpoint")
		peer.WriteBulk("redis.test")
		peer.WriteBulk("port")
		peer.WriteInt(plainPort)
		peer.WriteBulk("tls-port")
		peer.WriteInt(tlsPort)
		peer.WriteBulk("role")
		peer.WriteBulk("master")
		peer.WriteBulk("health")
		peer.WriteBulk("online")
		return true
	})

	// 从示例入口执行启动 PING，再按真实槽位路由读写；localhost 保留地址映射链路。
	client, err := newRedisClient(Config{
		HTTPAddr:                   "127.0.0.1:0",
		RedisType:                  "cluster",
		RedisAddrs:                 []string{server.Addr()},
		RedisAddrMap:               map[string]string{"redis.test": "localhost"},
		RedisPoolSize:              2,
		RedisTLS:                   true,
		RedisTLSInsecureSkipVerify: true,
	})
	if err != nil {
		t.Fatalf("newRedisClient() error = %v, plaintext connections = %d", err, plainConnections.Load())
	}
	t.Cleanup(func() { _ = client.Close() })
	ctx, cancel := context.WithTimeout(testContext(), 5*time.Second)
	defer cancel()
	if err := client.Set(ctx, "tls:{routing}:value", "through-master", 0).Err(); err != nil {
		t.Fatalf("Set() error = %v", err)
	}
	if value, err := client.Get(ctx, "tls:{routing}:value").Result(); err != nil || value != "through-master" {
		t.Fatalf("Get() = %q, %v, want through-master", value, err)
	}
	if shardsCalls.Load() == 0 {
		t.Error("SHARDS callback was not called")
	}
	if count := plainConnections.Load(); count != 0 {
		t.Errorf("plaintext connections = %d, want 0", count)
	}
}
