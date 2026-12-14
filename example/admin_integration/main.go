package main

import (
	"cmp"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	utils "github.com/Is999/go-utils"
	"github.com/Is999/go-utils/errors"
	tablecache "github.com/Is999/table-cache"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
)

const (
	// defaultHTTPAddr 表示示例服务默认监听地址。
	defaultHTTPAddr = "127.0.0.1:8080"
	// defaultRedisAddr 表示示例 Redis 默认地址。
	defaultRedisAddr = "127.0.0.1:6379"
	// defaultRedisType 表示示例 Redis 默认模式。
	defaultRedisType = "single"
	// exampleKeyPrefix 表示示例显式使用的业务缓存前缀。
	exampleKeyPrefix = "tc:"
	// maxRequestBodyBytes 表示示例 JSON 请求体上限。
	maxRequestBodyBytes int64 = 64 << 10
	// maxBatchUserIDs 表示单次批量操作允许的用户 ID 上限。
	maxBatchUserIDs = 100
	// apiCodeMethodNotAllowed 表示请求方法不受支持。
	apiCodeMethodNotAllowed = "method_not_allowed"
)

// Config 在启动时读取一次；修改环境变量后须重启示例进程。
type Config struct {
	HTTPAddr                   string            // 默认仅监听本机；路由未接入鉴权
	RedisType                  string            // 仅允许 single 或 cluster，非法值拒绝启动
	RedisAddrs                 []string          // single 恰好一个地址；cluster 为可轮换的种子节点
	RedisAddrMap               map[string]string // RedisAddrMap 按主机名映射地址，保留节点原端口；空 map 不改写
	RedisPassword              string            // 直接传给 Redis 客户端，不写入日志
	RedisDB                    int               // RedisDB 是单节点逻辑库编号；Cluster 仅允许 0
	RedisPoolSize              int               // 每节点连接池大小，必须大于 0
	RedisTLS                   bool              // single 与 cluster 共用，默认关闭
	RedisTLSInsecureSkipVerify bool              // RedisTLSInsecureSkipVerify 仅在启用 TLS 时允许，true 会关闭服务端证书身份校验
}

// User 同时作为内存数据源记录和 JSON 缓存值，字段名保持一致。
type User struct {
	ID   int64  `json:"id"`   // ID 用于查询内存数据源并生成用户缓存 key
	Name string `json:"name"` // Name 随用户资料写入缓存并返回给业务调用方
}

// userModel 隔离示例 Loader 使用的数据源。
type userModel interface {
	FindOne(ctx context.Context, id int64) (*User, error)
	// FindAll 必须返回当前完整快照，缺项会在全量对账时被删除。
	FindAll(ctx context.Context) ([]User, error)
}

// memoryUserModel 初始化后只读，可供多个 Loader 并发查询。
type memoryUserModel struct {
	users map[int64]User // 按 ID 索引，构造后不再写入
}

// NewMemoryUserModel 创建示例内存用户数据源。
func NewMemoryUserModel() *memoryUserModel {
	return &memoryUserModel{
		users: map[int64]User{
			1: {
				ID:   1,
				Name: "alpha",
			},
			2: {
				ID:   2,
				Name: "beta",
			},
			3: {
				ID:   3,
				Name: "gamma",
			},
		},
	}
}

// FindOne 从只读内存数据源取得用户副本。
func (m *memoryUserModel) FindOne(ctx context.Context, id int64) (*User, error) {
	user, ok := m.users[id]
	if !ok {
		// 仓储缺失以 nil 表示，由 Loader 转换为缓存层的 ErrNotFound。
		return nil, nil
	}
	// map 读取已复制 User，返回该局部值不会暴露源数据的地址。
	return &user, nil
}

// FindAll 返回完整用户快照，供前缀目标执行全量刷新。
func (m *memoryUserModel) FindAll(ctx context.Context) ([]User, error) {
	users := make([]User, 0, len(m.users))
	for _, user := range m.users {
		users = append(users, user)
	}
	// 固定全量快照顺序，避免 map 遍历顺序造成预热结果和测试波动。
	slices.SortFunc(users, func(left, right User) int {
		return cmp.Compare(left.ID, right.ID)
	})
	return users, nil
}

// UserCache 将用户 ID 映射为物理 key，调用方无需拼接命名空间。
type UserCache struct {
	manager *tablecache.Manager // 供业务、管理页和预热任务共享锁与并发预算
}

// NewUserCache 创建示例用户缓存组件。
func NewUserCache(client redis.UniversalClient, model userModel) (*UserCache, error) {
	if model == nil {
		return nil, errors.Errorf("示例用户数据源不能为空")
	}
	// 接口可包装类型化 nil；在创建缓存前拒绝，避免缺失数据源延迟到 Loader 执行时才暴露。
	modelValue := reflect.ValueOf(model)
	switch modelValue.Kind() {
	case reflect.Chan, reflect.Func, reflect.Map, reflect.Ptr, reflect.Slice:
		if modelValue.IsNil() {
			return nil, errors.Errorf("示例用户数据源不能为空")
		}
	}
	store := tablecache.NewRedisStore(client)
	// 按客户端类型预判是否参与 RefreshAll，实际前缀操作仍校验拓扑；Cluster 使用按用户 ID 预热。
	refreshAll := store.AllowsPrefixMutation(exampleKeyPrefix + "user_profile:")
	metrics, err := tablecache.NewPrometheusMetrics(
		tablecache.WithPrometheusNamespace("admin"),
		tablecache.WithPrometheusSubsystem("tablecache"),
	)
	if err != nil {
		return nil, errors.Tag(err)
	}
	manager, err := tablecache.NewManager(store, []tablecache.Target{
		{
			Index:            "user_profile",
			Title:            "用户资料",
			Key:              "user_profile:",
			KeyTitle:         "user_profile:{userID}",
			Type:             tablecache.TypeString,
			TTL:              time.Hour,
			Jitter:           10 * time.Minute,
			RefreshAll:       refreshAll,
			AllowEmptyMarker: true,
			LoaderTimeout:    500 * time.Millisecond,
			Loader: func(ctx context.Context, params tablecache.LoadParams) ([]tablecache.Entry, error) {
				// 前缀根请求代表权威全量快照，不能按单个用户查询。
				if params.Key == params.Target.Key {
					users, err := model.FindAll(ctx)
					if err != nil {
						return nil, errors.Tag(err)
					}
					entries := make([]tablecache.Entry, 0, len(users))
					for _, user := range users {
						entries = append(entries, tablecache.Entry{
							Key:   params.Target.Key + strconv.FormatInt(user.ID, 10),
							Type:  tablecache.TypeString,
							Value: user,
						})
					}
					return entries, nil
				}
				// keyParts 必须只包含一个用户ID，拒绝空段或别名后缀触发错误查询。
				keyParts := params.KeyParts
				if len(keyParts) != 1 {
					return nil, errors.Errorf("示例用户缓存key参数数量非法")
				}
				userID, err := strconv.ParseInt(keyParts[0], 10, 64)
				if err != nil {
					return nil, errors.Tag(err)
				}
				// 同一用户只保留规范十进制 key，避免 01、+1 等别名在刷新后留下旧副本。
				if userID <= 0 || strconv.FormatInt(userID, 10) != keyParts[0] {
					return nil, errors.Errorf("示例用户缓存key参数必须是规范的正整数")
				}
				user, err := model.FindOne(ctx, userID)
				if err != nil {
					return nil, errors.Tag(err)
				}
				if user == nil {
					return nil, errors.Tag(tablecache.ErrNotFound)
				}
				return []tablecache.Entry{{
					Key:   params.Key,
					Type:  tablecache.TypeString,
					Value: user,
				}}, nil
			},
		},
	},
		tablecache.WithMetrics(metrics),
		tablecache.WithGoUtilsLogger(utils.Log()),
		tablecache.WithKeyPrefix(exampleKeyPrefix),
		tablecache.WithRefreshConcurrency(4),
		tablecache.WithLoaderTimeout(500*time.Millisecond),
		tablecache.WithLogKeyRedaction(true),
	)
	if err != nil {
		return nil, errors.Tag(err)
	}
	return &UserCache{
		manager: manager,
	}, nil
}

// key 根据用户 ID 生成已注册缓存 key。
func (c *UserCache) key(userID int64) string {
	return exampleKeyPrefix + "user_profile:" + strconv.FormatInt(userID, 10)
}

// Manager 返回底层缓存管理器，供管理页展示和任务调度复用。
func (c *UserCache) Manager() *tablecache.Manager {
	return c.manager
}

// GetForBiz 在业务读取链路中直接执行读穿缓存。
func (c *UserCache) GetForBiz(ctx context.Context, userID int64) (*User, error) {
	var user User
	result, err := c.manager.LoadThrough(ctx, c.key(userID), &user, nil)
	if err != nil {
		return nil, errors.Tag(err)
	}
	if result.State == tablecache.LookupStateHit {
		return &user, nil
	}
	// miss 和空值占位都表示当前没有可返回的用户，不暴露未填充的零值对象。
	return nil, nil
}

// RefreshFromAdmin 处理管理页手动刷新单个缓存。
func (c *UserCache) RefreshFromAdmin(ctx context.Context, userID int64) error {
	return c.manager.RefreshByKey(ctx, c.key(userID))
}

// WarmupByTaskWithSummary 处理定时预热任务并返回标准批量刷新响应。
func (c *UserCache) WarmupByTaskWithSummary(ctx context.Context, userIDs []int64) (tablecache.RefreshBatchAdminResponse, error) {
	keys := make([]string, 0, len(userIDs))
	for _, userID := range userIDs {
		keys = append(keys, c.key(userID))
	}
	results, summary, err := c.manager.RefreshByKeysWithSummary(ctx, keys)
	return tablecache.BuildRefreshBatchAdminResponseWithSummary(results, summary, err), errors.Tag(err)
}

// LoadThroughBatchForAdmin 处理管理页批量读缓存状态。
func (c *UserCache) LoadThroughBatchForAdmin(ctx context.Context, userIDs []int64) (tablecache.LoadThroughBatchAdminResponse, error) {
	items := make([]tablecache.LoadThroughItem, 0, len(userIDs))
	// 每个批量项持有独立接收位置，不能让并发读穿写入同一个 User。
	users := make([]User, len(userIDs))
	for index, userID := range userIDs {
		items = append(items, tablecache.LoadThroughItem{
			Key:  c.key(userID),
			Dest: &users[index],
		})
	}
	results, summary, err := c.manager.LoadThroughBatchWithSummaryOptions(ctx, items, tablecache.LoadThroughBatchOptions{
		Concurrency: 4,
		DefaultOptions: tablecache.LoadThroughOptions{
			LoaderTimeout:    300 * time.Millisecond,
			AllowEmptyMarker: new(true),
		},
	})
	return tablecache.BuildLoadThroughBatchAdminResponseWithSummary(results, summary, err), errors.Tag(err)
}

// ServiceContext 保存启动期装配后由各路由共享的组件。
type ServiceContext struct {
	Redis     redis.UniversalClient // 连接由服务退出路径统一关闭
	Cache     *UserCache            // 业务读取、管理操作和预热共用同一 Manager
	TableList []tablecache.Item     // 启动时取得的展示快照，运行期只读
}

// NewServiceContext 在 Redis 通过连通性检查后装配用户缓存。
func NewServiceContext(config Config) (*ServiceContext, error) {
	client, err := newRedisClient(config)
	if err != nil {
		return nil, errors.Tag(err)
	}
	// model 是示例内存数据源，真实项目可替换成 GORM、RPC 或其它仓储实现。
	model := NewMemoryUserModel()
	cache, err := NewUserCache(client, model)
	if err != nil {
		// 缓存初始化失败时连接尚未交给服务，必须在此释放。
		_ = client.Close()
		return nil, errors.Tag(err)
	}
	return &ServiceContext{
		Redis:     client,
		Cache:     cache,
		TableList: cache.Manager().Items(),
	}, nil
}

// CacheLogic 展示业务层的缓存接入位置；这里只演示调用关系，不代替鉴权和审计。
type CacheLogic struct {
	svcCtx *ServiceContext // svcCtx 引用各请求共享的用户缓存和管理列表
}

// NewCacheLogic 创建缓存逻辑对象。
func NewCacheLogic(svcCtx *ServiceContext) *CacheLogic {
	return &CacheLogic{svcCtx: svcCtx}
}

// ListItems 返回启动时生成的展示列表，调用方应只读使用。
func (l *CacheLogic) ListItems(ctx context.Context) []tablecache.Item {
	return l.svcCtx.TableList
}

// GetBizUser 返回业务接口读取到的用户对象。
func (l *CacheLogic) GetBizUser(ctx context.Context, userID int64) (*User, error) {
	return l.svcCtx.Cache.GetForBiz(ctx, userID)
}

// RefreshUserFromAdmin 处理管理页刷新单个用户缓存。
func (l *CacheLogic) RefreshUserFromAdmin(ctx context.Context, userID int64) error {
	return l.svcCtx.Cache.RefreshFromAdmin(ctx, userID)
}

// WarmupUsers 处理定时预热任务并返回标准批量刷新响应。
func (l *CacheLogic) WarmupUsers(ctx context.Context, userIDs []int64) (tablecache.RefreshBatchAdminResponse, error) {
	response, err := l.svcCtx.Cache.WarmupByTaskWithSummary(ctx, userIDs)
	return response, errors.Tag(err)
}

// ReadUsersForAdmin 处理管理页批量读取缓存状态。
func (l *CacheLogic) ReadUsersForAdmin(ctx context.Context, userIDs []int64) (tablecache.LoadThroughBatchAdminResponse, error) {
	response, err := l.svcCtx.Cache.LoadThroughBatchForAdmin(ctx, userIDs)
	return response, errors.Tag(err)
}

// userIDRequest 在 HTTP 入口校验 ID 为正数后才调用缓存。
type userIDRequest struct {
	UserID int64 `json:"userId"` // UserID 指定要手动刷新的用户，必须为正整数
}

// userIDsRequest 承载管理页批量操作的用户 ID，输入边界由 normalizeUserIDs 统一校验。
type userIDsRequest struct {
	UserIDs []int64 `json:"userIds"` // UserIDs 接受 1 到 100 个正整数，按首次出现顺序去重
}

// initLogger 初始化示例统一日志实现。
func initLogger() {
	handler := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	})
	// 直接设置 slog 默认 logger，go-utils 默认会跟随 slog.Default()。
	slog.SetDefault(slog.New(handler))
}

// loadConfig 加载并校验示例配置，非法环境变量直接返回错误。
func loadConfig() (Config, error) {
	redisAddrsText := strings.TrimSpace(os.Getenv("TABLECACHE_REDIS_ADDRS"))
	if redisAddrsText == "" {
		redisAddrsText = defaultRedisAddr
	}
	redisAddrs := make([]string, 0)
	for addr := range strings.SplitSeq(redisAddrsText, ",") {
		addr = strings.TrimSpace(addr)
		if addr != "" {
			redisAddrs = append(redisAddrs, addr)
		}
	}
	if len(redisAddrs) == 0 {
		return Config{}, errors.Errorf("TABLECACHE_REDIS_ADDRS必须包含有效地址")
	}
	redisType := strings.ToLower(getenvDefault("TABLECACHE_REDIS_TYPE", defaultRedisType))
	if redisType != "single" && redisType != "cluster" {
		return Config{}, errors.Errorf("TABLECACHE_REDIS_TYPE只支持single或cluster")
	}
	redisDB, err := strconv.Atoi(getenvDefault("TABLECACHE_REDIS_DB", "0"))
	if err != nil || redisDB < 0 {
		return Config{}, errors.Errorf("TABLECACHE_REDIS_DB必须是非负整数")
	}
	redisPoolSize, err := strconv.Atoi(getenvDefault("TABLECACHE_REDIS_POOL_SIZE", "20"))
	if err != nil || redisPoolSize <= 0 {
		return Config{}, errors.Errorf("TABLECACHE_REDIS_POOL_SIZE必须是正整数")
	}
	redisTLS, err := parseBoolEnv("TABLECACHE_REDIS_TLS")
	if err != nil {
		return Config{}, errors.Tag(err)
	}
	redisTLSInsecure, err := parseBoolEnv("TABLECACHE_REDIS_TLS_INSECURE_SKIP_VERIFY")
	if err != nil {
		return Config{}, errors.Tag(err)
	}
	addrMap, err := parseAddrMap(os.Getenv("TABLECACHE_REDIS_ADDR_MAP"))
	if err != nil {
		return Config{}, errors.Tag(err)
	}
	config := Config{
		HTTPAddr:                   getenvDefault("TABLECACHE_HTTP_ADDR", defaultHTTPAddr),
		RedisType:                  redisType,
		RedisAddrs:                 redisAddrs,
		RedisAddrMap:               addrMap,
		RedisPassword:              os.Getenv("TABLECACHE_REDIS_PASSWORD"),
		RedisDB:                    redisDB,
		RedisPoolSize:              redisPoolSize,
		RedisTLS:                   redisTLS,
		RedisTLSInsecureSkipVerify: redisTLSInsecure,
	}
	if err := validateConfig(config); err != nil {
		return Config{}, errors.Tag(err)
	}
	return config, nil
}

// getenvDefault 返回环境变量值，若为空则回退到默认值。
func getenvDefault(key string, defaultValue string) string {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return defaultValue
	}
	return value
}

// parseBoolEnv 严格解析布尔环境变量，空值表示 false。
func parseBoolEnv(key string) (bool, error) {
	value := strings.ToLower(strings.TrimSpace(os.Getenv(key)))
	switch value {
	case "":
		return false, nil
	case "1", "true", "yes", "on":
		return true, nil
	case "0", "false", "no", "off":
		return false, nil
	}
	return false, errors.Errorf("%s必须是布尔值", key)
}

// parseAddrMap 解析形如 host=ip,host2=ip2 的地址改写配置。
func parseAddrMap(text string) (map[string]string, error) {
	result := make(map[string]string)
	for item := range strings.SplitSeq(text, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		host, mapped, ok := strings.Cut(item, "=")
		if !ok {
			return nil, errors.Errorf("TABLECACHE_REDIS_ADDR_MAP条目[%s]缺少等号", item)
		}
		host = strings.TrimSpace(host)
		mapped = strings.TrimSpace(mapped)
		if host == "" || mapped == "" {
			return nil, errors.Errorf("TABLECACHE_REDIS_ADDR_MAP条目不能为空")
		}
		if _, exists := result[host]; exists {
			return nil, errors.Errorf("TABLECACHE_REDIS_ADDR_MAP主机[%s]重复", host)
		}
		result[host] = mapped
	}
	return result, nil
}

// validateConfig 校验单节点与集群配置不会被静默互相降级。
func validateConfig(config Config) error {
	if strings.TrimSpace(config.HTTPAddr) == "" {
		return errors.Errorf("TABLECACHE_HTTP_ADDR不能为空")
	}
	if config.RedisType != "single" && config.RedisType != "cluster" {
		return errors.Errorf("RedisType只支持single或cluster")
	}
	if len(config.RedisAddrs) == 0 {
		return errors.Errorf("RedisAddrs不能为空")
	}
	// go-redis 会将空地址替换为 localhost:6379，必须在创建客户端前拒绝配置缺项。
	for _, addr := range config.RedisAddrs {
		if strings.TrimSpace(addr) == "" {
			return errors.Errorf("RedisAddrs不能包含空地址")
		}
	}
	if config.RedisType == "single" && len(config.RedisAddrs) != 1 {
		return errors.Errorf("single模式只能配置一个Redis地址")
	}
	if config.RedisType == "cluster" && config.RedisDB != 0 {
		return errors.Errorf("cluster模式不支持非零Redis DB")
	}
	if config.RedisDB < 0 || config.RedisPoolSize <= 0 {
		return errors.Errorf("Redis DB和连接池配置非法")
	}
	if config.RedisTLSInsecureSkipVerify && !config.RedisTLS {
		return errors.Errorf("跳过TLS证书校验前必须启用Redis TLS")
	}
	return nil
}

// buildRedisTLSConfig 根据配置构建 Redis TLS 连接配置。
func buildRedisTLSConfig(config Config) *tls.Config {
	if !config.RedisTLS {
		return nil
	}
	return &tls.Config{
		InsecureSkipVerify: config.RedisTLSInsecureSkipVerify,
	}
}

// newRedisClient 只向调用方交付已通过连通性检查的 Redis 客户端。
func newRedisClient(config Config) (redis.UniversalClient, error) {
	if err := validateConfig(config); err != nil {
		return nil, errors.Tag(err)
	}
	tlsConfig := buildRedisTLSConfig(config)
	var client redis.UniversalClient
	if config.RedisType == "cluster" {
		client = redis.NewClusterClient(&redis.ClusterOptions{
			Addrs:     config.RedisAddrs,
			Password:  config.RedisPassword,
			PoolSize:  config.RedisPoolSize,
			TLSConfig: tlsConfig,
			// 让 Manager 的上下文期限约束节点读写，避免退回默认连接超时。
			ContextTimeoutEnabled: true,
			// 使用可改写地址的拓扑回调，使容器公布的节点地址可从宿主机访问。
			ClusterSlots: func(ctx context.Context) ([]redis.ClusterSlot, error) {
				return loadClusterSlotsWithAddrMap(ctx, config.RedisAddrs, config.RedisPassword, tlsConfig, config.RedisAddrMap)
			},
		})
	} else {
		client = redis.NewClient(&redis.Options{
			Addr:      config.RedisAddrs[0],
			Password:  config.RedisPassword,
			DB:        config.RedisDB,
			PoolSize:  config.RedisPoolSize,
			TLSConfig: tlsConfig,
			// 请求已超时时，不能继续等待默认读超时后把迟到响应作为命中返回。
			ContextTimeoutEnabled: true,
		})
	}
	if err := client.Ping(context.Background()).Err(); err != nil {
		// 校验失败的客户端未交付给调用方，在此关闭以免泄漏连接。
		_ = client.Close()
		return nil, errors.Tag(err)
	}
	return client, nil
}

// loadClusterSlotsWithAddrMap 通过种子节点取得宿主机可访问的集群拓扑。
func loadClusterSlotsWithAddrMap(ctx context.Context, addrs []string, password string, tlsConfig *tls.Config, addrMap map[string]string) ([]redis.ClusterSlot, error) {
	var lastErr error
	for _, addr := range addrs {
		seedClient := redis.NewClient(&redis.Options{
			Addr:      addr,
			Password:  password,
			TLSConfig: tlsConfig,
			// 拓扑探测与数据命令共用调用方期限，避免种子探测拖长整体请求。
			ContextTimeoutEnabled: true,
		})
		slots, err := loadClusterTopologySlots(ctx, seedClient, addrMap)
		// 种子连接仅用于本次探测，不能随拓扑刷新累积。
		_ = seedClient.Close()
		if err != nil {
			// 单个种子失败仍尝试后续地址，全部失败时保留最后一次原因。
			lastErr = err
			continue
		}
		return slots, nil
	}
	if lastErr == nil {
		lastErr = errors.New("没有可用的 Redis Cluster 种子节点")
	}
	return nil, errors.Tag(lastErr)
}

// loadClusterTopologySlots 将服务端拓扑转换为 go-redis 所需的槽位列表。
func loadClusterTopologySlots(ctx context.Context, seedClient *redis.Client, addrMap map[string]string) ([]redis.ClusterSlot, error) {
	shards, err := seedClient.ClusterShards(ctx).Result()
	if err == nil {
		return clusterShardsToSlots(shards, addrMap, seedClient.Options().TLSConfig != nil), nil
	}
	// 只有命令不受支持才允许回退，认证或网络错误不能伪装成旧版本。
	if !isClusterShardsUnsupported(err) {
		return nil, errors.Tag(err)
	}
	slots, err := seedClient.ClusterSlots(ctx).Result()
	if err != nil {
		return nil, errors.Tag(err)
	}
	for slotIndex, slot := range slots {
		for nodeIndex, node := range slot.Nodes {
			slots[slotIndex].Nodes[nodeIndex].Addr = rewriteClusterAddr(node.Addr, addrMap)
		}
	}
	return slots, nil
}

// clusterShardsToSlots 把 Redis 7 的 ClusterShards 结果转换成 go-redis ClusterSlots 回调需要的结构。
func clusterShardsToSlots(shards []redis.ClusterShard, addrMap map[string]string, useTLS bool) []redis.ClusterSlot {
	slots := make([]redis.ClusterSlot, 0, len(shards))
	for _, shard := range shards {
		masters := make([]redis.ClusterNode, 0, 1)
		replicas := make([]redis.ClusterNode, 0, len(shard.Nodes))
		for _, node := range shard.Nodes {
			addr := rewriteClusterAddr(clusterShardNodeAddr(node, useTLS), addrMap)
			if strings.TrimSpace(addr) == "" {
				continue
			}
			clusterNode := redis.ClusterNode{
				ID:   node.ID,
				Addr: addr,
			}
			if strings.EqualFold(node.Role, "master") {
				masters = append(masters, clusterNode)
			} else {
				replicas = append(replicas, clusterNode)
			}
		}
		// go-redis 将 Nodes 首项视为 master，不能直接沿用服务端的节点排列。
		nodes := append(masters, replicas...)
		if len(nodes) == 0 {
			continue
		}
		for _, slotRange := range shard.Slots {
			slots = append(slots, redis.ClusterSlot{
				Start: int(slotRange.Start),
				End:   int(slotRange.End),
				Nodes: nodes,
			})
		}
	}
	return slots
}

// clusterShardNodeAddr 生成与客户端传输配置匹配的节点地址。
func clusterShardNodeAddr(node redis.Node, useTLS bool) string {
	// 优先使用服务端 endpoint，其次是公布主机名和 IP。
	host := cmp.Or(strings.TrimSpace(node.Endpoint), strings.TrimSpace(node.Hostname), strings.TrimSpace(node.IP))
	if host == "" {
		return ""
	}
	// endpoint 已携带端口时保留服务端公布值。
	if _, _, err := net.SplitHostPort(host); err == nil {
		return host
	}
	port := node.Port
	// 双端口节点须按客户端 TLS 配置选端口，避免向明文端口发起 TLS 握手。
	if node.TLSPort > 0 && (useTLS || port <= 0) {
		port = node.TLSPort
	}
	if port <= 0 {
		return host
	}
	return net.JoinHostPort(host, strconv.FormatInt(port, 10))
}

// isClusterShardsUnsupported 判断当前错误是否表示 Redis 服务端不支持 ClusterShards。
func isClusterShardsUnsupported(err error) bool {
	if err == nil {
		return false
	}
	message := strings.ToLower(err.Error())
	if !strings.Contains(message, "shards") {
		return false
	}
	return strings.Contains(message, "unknown command") || strings.Contains(message, "unknown subcommand")
}

// rewriteClusterAddr 按 addr_map 把集群返回的 hostname 改写为宿主机可访问地址。
func rewriteClusterAddr(addr string, addrMap map[string]string) string {
	host, port, err := net.SplitHostPort(strings.TrimSpace(addr))
	if err != nil {
		return addr
	}
	mappedHost, ok := addrMap[host]
	if !ok || strings.TrimSpace(mappedHost) == "" {
		return addr
	}
	return net.JoinHostPort(mappedHost, port)
}

// decodeJSONBody 将一个受大小限制的 JSON 对象解码到请求结构。
func decodeJSONBody(writer http.ResponseWriter, request *http.Request, dest any) error {
	decoder := json.NewDecoder(http.MaxBytesReader(writer, request.Body, maxRequestBodyBytes))
	// 字段拼写错误必须报错，不能静默忽略后执行缺省操作。
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dest); err != nil {
		return errors.Tag(err)
	}
	// 首次解码成功不代表正文结束，继续拒绝尾随对象或其它内容。
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		if err == nil {
			return errors.Errorf("请求体只能包含一个JSON对象")
		}
		return errors.Tag(err)
	}
	return nil
}

// validateUserID 校验示例用户 ID 的业务边界。
func validateUserID(userID int64) error {
	if userID <= 0 {
		return errors.Errorf("userId必须大于0")
	}
	return nil
}

// normalizeUserIDs 生成可供批量缓存操作使用的用户 ID 列表。
func normalizeUserIDs(userIDs []int64) ([]int64, error) {
	if len(userIDs) == 0 {
		return nil, errors.Errorf("userIds不能为空")
	}
	// 上限约束原始项数，不能通过大量重复 ID 绕过去重前的输入限制。
	if len(userIDs) > maxBatchUserIDs {
		return nil, errors.Errorf("userIds不能超过%d项", maxBatchUserIDs)
	}
	seen := make(map[int64]struct{}, len(userIDs))
	result := make([]int64, 0, len(userIDs))
	for _, userID := range userIDs {
		if err := validateUserID(userID); err != nil {
			return nil, errors.Tag(err)
		}
		// 保留首次出现的顺序，重复 ID 不额外占用缓存与回源预算。
		if _, ok := seen[userID]; ok {
			continue
		}
		seen[userID] = struct{}{}
		result = append(result, userID)
	}
	return result, nil
}

// requireMethod 校验路由方法并输出稳定错误响应。
func requireMethod(writer http.ResponseWriter, request *http.Request, method string) bool {
	if request.Method == method {
		return true
	}
	writer.Header().Set("Allow", method)
	writeAPIError(writer, http.StatusMethodNotAllowed, apiCodeMethodNotAllowed, "请求方法不支持")
	return false
}

// writeAPIError 输出不包含内部错误细节的失败响应。
func writeAPIError(writer http.ResponseWriter, statusCode int, code string, message string) {
	writeJSON(writer, statusCode, map[string]any{
		"success": false,
		"code":    code,
		"message": message,
	})
}

// logSafeError 只记录错误类型，避免示例把 Redis key、下游地址或密钥写入日志。
func logSafeError(event string, err error) {
	if err == nil {
		return
	}
	slog.Error(event, "error_type", fmt.Sprintf("%T", err))
}

// registerRoutes 仅用于启动期装配，须对同一 mux 调用一次。
func registerRoutes(mux *http.ServeMux, svcCtx *ServiceContext) {
	cacheLogic := NewCacheLogic(svcCtx)

	// 以下示例路由未接入业务鉴权，实际服务须在这一层加入访问控制。
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/tablecache/items", func(writer http.ResponseWriter, request *http.Request) {
		if !requireMethod(writer, request, http.MethodGet) {
			return
		}
		writeJSON(writer, http.StatusOK, map[string]any{
			"success": true,
			"code":    tablecache.AdminCodeOK,
			"message": "查询成功",
			"items":   cacheLogic.ListItems(request.Context()),
		})
	})
	mux.HandleFunc("/tablecache/user/refresh", func(writer http.ResponseWriter, request *http.Request) {
		if !requireMethod(writer, request, http.MethodPost) {
			return
		}
		var payload userIDRequest
		if err := decodeJSONBody(writer, request, &payload); err != nil {
			logSafeError("tablecache_request_invalid", err)
			writeAPIError(writer, http.StatusBadRequest, tablecache.AdminCodeInvalidRequest, "请求参数错误")
			return
		}
		if err := validateUserID(payload.UserID); err != nil {
			writeAPIError(writer, http.StatusBadRequest, tablecache.AdminCodeInvalidRequest, "请求参数错误")
			return
		}
		if err := cacheLogic.RefreshUserFromAdmin(request.Context(), payload.UserID); err != nil {
			logSafeError("tablecache_refresh_failed", err)
			writeAPIError(writer, http.StatusInternalServerError, tablecache.AdminCodeInternalError, "刷新失败")
			return
		}
		writeJSON(writer, http.StatusOK, map[string]any{
			"success": true,
			"code":    tablecache.AdminCodeOK,
			"message": "刷新成功",
		})
	})
	mux.HandleFunc("/tablecache/user/warmup", func(writer http.ResponseWriter, request *http.Request) {
		if !requireMethod(writer, request, http.MethodPost) {
			return
		}
		var payload userIDsRequest
		if err := decodeJSONBody(writer, request, &payload); err != nil {
			logSafeError("tablecache_request_invalid", err)
			writeAPIError(writer, http.StatusBadRequest, tablecache.AdminCodeInvalidRequest, "请求参数错误")
			return
		}
		userIDs, err := normalizeUserIDs(payload.UserIDs)
		if err != nil {
			writeAPIError(writer, http.StatusBadRequest, tablecache.AdminCodeInvalidRequest, "请求参数错误")
			return
		}
		response, err := cacheLogic.WarmupUsers(request.Context(), userIDs)
		if err != nil {
			logSafeError("tablecache_warmup_failed", err)
		}
		writeJSON(writer, http.StatusOK, response)
	})
	mux.HandleFunc("/tablecache/user/read", func(writer http.ResponseWriter, request *http.Request) {
		if !requireMethod(writer, request, http.MethodPost) {
			return
		}
		var payload userIDsRequest
		if err := decodeJSONBody(writer, request, &payload); err != nil {
			logSafeError("tablecache_request_invalid", err)
			writeAPIError(writer, http.StatusBadRequest, tablecache.AdminCodeInvalidRequest, "请求参数错误")
			return
		}
		userIDs, err := normalizeUserIDs(payload.UserIDs)
		if err != nil {
			writeAPIError(writer, http.StatusBadRequest, tablecache.AdminCodeInvalidRequest, "请求参数错误")
			return
		}
		response, err := cacheLogic.ReadUsersForAdmin(request.Context(), userIDs)
		if err != nil {
			logSafeError("tablecache_read_failed", err)
		}
		writeJSON(writer, http.StatusOK, response)
	})
	mux.HandleFunc("/biz/user", func(writer http.ResponseWriter, request *http.Request) {
		if !requireMethod(writer, request, http.MethodGet) {
			return
		}
		userIDText := strings.TrimSpace(request.URL.Query().Get("userId"))
		userID, err := strconv.ParseInt(userIDText, 10, 64)
		if err != nil || validateUserID(userID) != nil {
			writeAPIError(writer, http.StatusBadRequest, tablecache.AdminCodeInvalidRequest, "请求参数错误")
			return
		}
		user, err := cacheLogic.GetBizUser(request.Context(), userID)
		if err != nil {
			logSafeError("tablecache_biz_read_failed", err)
			writeAPIError(writer, http.StatusInternalServerError, tablecache.AdminCodeInternalError, "查询失败")
			return
		}
		writeJSON(writer, http.StatusOK, map[string]any{
			"success": true,
			"code":    tablecache.AdminCodeOK,
			"message": "查询成功",
			"data":    user,
		})
	})
}

// writeJSON 按调用方选定的状态码输出 JSON 响应。
func writeJSON(writer http.ResponseWriter, statusCode int, value any) {
	writer.Header().Set("Content-Type", "application/json; charset=utf-8")
	writer.WriteHeader(statusCode)
	if err := json.NewEncoder(writer).Encode(value); err != nil {
		// 响应头已经提交，不能再写错误正文，只记录脱敏日志。
		logSafeError("tablecache_response_encode_failed", err)
	}
}

// run 启动示例并在初始化或监听失败时返回错误。
func run() error {
	config, err := loadConfig()
	if err != nil {
		return errors.Tag(err)
	}
	svcCtx, err := NewServiceContext(config)
	if err != nil {
		return errors.Tag(err)
	}
	defer func() {
		if err := svcCtx.Redis.Close(); err != nil {
			logSafeError("admin_integration_example_redis_close_failed", err)
		}
	}()

	mux := http.NewServeMux()
	registerRoutes(mux, svcCtx)

	server := &http.Server{
		Addr:              config.HTTPAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}

	// 启动日志记录 HTTP 监听地址、Redis 模式和节点数，不输出 Redis 地址或认证信息。
	utils.Log().Info("admin_integration_example_started", "addr", config.HTTPAddr, "redis_type", config.RedisType, "redis_nodes", len(config.RedisAddrs))
	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return errors.Tag(err)
	}
	return nil
}

// main 启动管理后台接入的最小可运行示例。
func main() {
	initLogger()
	if err := run(); err != nil {
		logSafeError("admin_integration_example_failed", err)
		os.Exit(1)
	}
}
