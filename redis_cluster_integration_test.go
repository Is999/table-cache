package tablecache

import (
	"context"
	"fmt"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Is999/go-utils/errors"
	"github.com/redis/go-redis/v9"
)

// clusterIntegrationConfig 由环境变量提供种子与地址映射，连接真实 Cluster。
type clusterIntegrationConfig struct {
	Addrs    []string          // 拓扑发现按顺序尝试的种子地址
	Password string            // 种子及发现节点共用的认证密码
	AddrMap  map[string]string // 容器 hostname 到宿主机地址的映射；未配置项保持原地址
	PoolSize int               // 传给 go-redis 的每节点连接池大小，测试默认 20
}

// singleIntegrationConfig 由环境变量选择真实单节点及测试数据库。
type singleIntegrationConfig struct {
	Addr     string // 为空时跳过真实单节点测试
	Password string // 直接使用环境变量原值，保留密码中的空白
	DB       int    // 使用 Atoi 解析结果；环境变量为空时选 DB 0
	PoolSize int    // 传给 go-redis 的连接池大小，测试默认 20
}

// integrationClientCloser 表示真实 Redis 测试结束时需要关闭的客户端。
type integrationClientCloser interface {
	Close() error
}

// integrationCleanupStore 暴露集成测试清理所需的底层 Redis 原语，不扩大 Manager 的 Store 契约。
type integrationCleanupStore interface {
	Store
	deleteKeys(ctx context.Context, keys ...string) error
	deletePattern(ctx context.Context, pattern string, count int64) (int64, error)
}

// registerRedisIntegrationCleanup 在关闭客户端前清理本次测试前缀及 Target 索引。
func registerRedisIntegrationCleanup(t *testing.T, store integrationCleanupStore, client integrationClientCloser, prefix string, targetPrefixes ...string) {
	t.Helper()
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		patterns := []string{
			prefix + "*",
			metaKeyRoot + ":*" + prefix + "*",
		}
		for _, pattern := range patterns {
			if _, err := store.deletePattern(cleanupCtx, pattern, defaultScanCount); err != nil {
				t.Errorf("integration cleanup pattern %q error = %v", pattern, err)
			}
		}
		// 摘要分片不含测试前缀，须按每个 Target 派生，不能依赖上面的 SCAN。
		for _, targetPrefix := range append([]string{prefix}, targetPrefixes...) {
			indexKey := metaKeyRoot + ":pidx:" + targetPrefix
			readyKey := metaKeyRoot + ":pidx_ready:" + targetPrefix
			if hasRedisClusterHashTag(targetPrefix) {
				indexKey = tablecacheMetaKey("pidx", targetPrefix)
				readyKey = tablecacheMetaKey("pidx_ready", targetPrefix)
			}
			indexKeys := []string{indexKey, prefixIndexActiveKey(indexKey), readyKey}
			for shard := range prefixIndexShardCount {
				indexKeys = append(indexKeys, prefixIndexShardKey(indexKey, shard))
			}
			if err := store.deleteKeys(cleanupCtx, indexKeys...); err != nil {
				t.Errorf("integration cleanup target %q index error = %v", targetPrefix, err)
			}
		}
		if err := client.Close(); err != nil {
			t.Errorf("integration redis close error = %v", err)
		}
	})
}

// 子 Target 的摘要分片不含测试前缀，清理必须显式派生这些 key，且不能影响其它索引。
func TestRedisIntegrationCleanupRemovesTargetShards(t *testing.T) {
	server := runStandaloneRedis(t)
	inspector := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = inspector.Close() })
	prefix := fmt.Sprintf("itc:cleanup:%d:", time.Now().UnixNano())
	targetPrefix := prefix + "managed:"
	outsideKey := "outside:row"
	outsideShard := prefixIndexShardKey("tcm:pidx:outside:", prefixIndexMemberShard(outsideKey))
	if err := inspector.Set(t.Context(), outsideKey, "untouched", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := inspector.ZAdd(t.Context(), outsideShard, redis.Z{Score: 1, Member: outsideKey}).Err(); err != nil {
		t.Fatal(err)
	}
	var client *redis.Client
	t.Run("integration", func(t *testing.T) {
		client = redis.NewClient(&redis.Options{Addr: server.Addr()})
		store := NewRedisStore(client, WithDefaultJitterRatio(0))
		registerRedisIntegrationCleanup(t, store, client, prefix, targetPrefix)
		manager, err := NewManager(store, []Target{{
			Index: "cleanup", Key: "managed:", Type: TypeString,
			Loader: func(_ context.Context, params LoadParams) ([]Entry, error) {
				return []Entry{
					{Key: params.Key + "one", Type: TypeString, Value: "one"},
					{Key: params.Key + "two", Type: TypeString, Value: "two"},
				}, nil
			},
		}}, WithKeyPrefix(prefix))
		if err != nil {
			t.Fatal(err)
		}
		if err := manager.RefreshByKey(t.Context(), targetPrefix); err != nil {
			t.Fatal(err)
		}
		indexKey := manager.prefixIndexKey(manager.prefixTargetsM[targetPrefix])
		shardKey := prefixIndexShardKey(indexKey, prefixIndexMemberShard(targetPrefix+"one"))
		if exists, err := client.Exists(t.Context(), shardKey).Result(); err != nil || exists != 1 {
			t.Fatalf("target shard was not created: exists=%d, error=%v", exists, err)
		}
	})

	// 子测试返回时 cleanup 已完成；另一个连接核对状态，避免通过关闭连接掩盖残留数据。
	keys := server.Keys()
	wantKeys := []string{outsideKey, outsideShard}
	slices.Sort(keys)
	slices.Sort(wantKeys)
	if !slices.Equal(keys, wantKeys) {
		t.Errorf("keys after cleanup = %q, want only %q", keys, wantKeys)
	}
	if value, err := inspector.Get(t.Context(), outsideKey).Result(); err != nil || value != "untouched" {
		t.Errorf("outside value = %q, error=%v", value, err)
	}
	if score, err := inspector.ZScore(t.Context(), outsideShard, outsideKey).Result(); err != nil || score != 1 {
		t.Errorf("outside shard score = %v, error=%v", score, err)
	}
	if err := client.Ping(t.Context()).Err(); !errors.Is(err, redis.ErrClosed) {
		t.Errorf("integration client error = %v, want redis.ErrClosed", err)
	}
}

// testSharedRefreshIntegration 在两种 Redis 拓扑上验证同一组共享刷新时序，沿用父测试的隔离前缀和清理。
func testSharedRefreshIntegration(t *testing.T, client redis.UniversalClient, prefix string) {
	t.Run("expired empty marker", func(t *testing.T) {
		testExpiredLookup(t, client, prefix, time.Sleep, false, "")
		testExpiredLookup(t, client, prefix+"local:", time.Sleep, true, "")
	})
	t.Run("expired positive value", func(t *testing.T) {
		testExpiredLookup(t, client, prefix+"value:", time.Sleep, false, "positive")
		testExpiredLookup(t, client, prefix+"local-value:", time.Sleep, true, "positive")
	})
	t.Run("empty generation after source change", func(t *testing.T) {
		testEmptyGenerationAfterSourceChange(t, client, prefix)
	})
	t.Run("refresh after remote delete", func(t *testing.T) {
		testRefreshAfterDeleteDuringRemoteWait(t, client, prefix)
	})
	t.Run("refresh after delete", func(t *testing.T) {
		testRefreshAfterDelete(t, client, prefix)
	})
	t.Run("shared read after remote completion", func(t *testing.T) {
		testRemoteReadWaiters(t, client, prefix)
	})
	t.Run("cancel during owner check", func(t *testing.T) {
		testCancelDuringOwnerCheck(t, client, prefix, nil)
	})
}

// TestRedisSingleIntegration 验证真实单机 Redis 环境下的关键缓存能力。
func TestRedisSingleIntegration(t *testing.T) {
	config, ok := loadSingleIntegrationConfig()
	if !ok {
		t.Skip("未配置真实单机 Redis 集成测试环境变量，跳过集成测试")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client := redis.NewClient(&redis.Options{
		Addr:     config.Addr,
		Password: config.Password,
		DB:       config.DB,
		PoolSize: config.PoolSize,
	})
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		t.Fatalf("single redis ping error = %v", err)
	}
	store := NewRedisStore(client)
	prefix := fmt.Sprintf("itc:single:%d:", time.Now().UnixNano())
	registerRedisIntegrationCleanup(t, store, client, prefix, prefix+"managed:")

	t.Run("store write and pattern delete", func(t *testing.T) {
		err := store.writeBatch(ctx, []Entry{
			{Key: prefix + "string", Type: TypeString, Value: "ok"},
			{Key: prefix + "hash", Type: TypeHash, Value: map[string]any{"name": "alpha"}},
			{Key: prefix + "list", Type: TypeList, Value: []string{"a", "b"}},
		})
		if err != nil {
			t.Fatalf("WriteBatch() error = %v", err)
		}
		deleted, err := store.deletePattern(ctx, prefix+"*", defaultScanCount)
		if err != nil {
			t.Fatalf("DeletePattern() error = %v", err)
		}
		if deleted < 3 {
			t.Fatalf("DeletePattern() deleted = %d, want >= 3", deleted)
		}
	})

	t.Run("manager load through and delete guard", func(t *testing.T) {
		managedPrefix := prefix + "managed:"
		manager, err := NewManager(store, []Target{
			{
				Index: "single_itc",
				Title: "单机集成测试缓存",
				Key:   "managed:",
				Type:  TypeString,
				Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
					return []Entry{{Key: params.Key, Type: TypeString, Value: "value:" + params.Key}}, nil
				},
			},
		}, WithKeyPrefix(prefix), WithScanFallback(true))
		if err != nil {
			t.Fatalf("NewManager() error = %v", err)
		}
		var value string
		result, err := manager.LoadThrough(ctx, managedPrefix+"1", &value, nil)
		if err != nil {
			t.Fatalf("LoadThrough() error = %v", err)
		}
		if result.State != LookupStateHit || !result.Refreshed || value != "value:"+managedPrefix+"1" {
			t.Fatalf("LoadThrough() result=%+v value=%q, want refreshed hit/value", result, value)
		}
		if err := manager.DeleteByKey(ctx, prefix+"other:1"); err == nil || !errors.Is(err, ErrTargetNotFound) {
			t.Fatalf("DeleteByKey(prefixed other:1) error = %v, want ErrTargetNotFound", err)
		}
		if err := manager.DeleteByPrefix(ctx, managedPrefix); err != nil {
			t.Fatalf("DeleteByPrefix() error = %v", err)
		}
		exists, err := client.Exists(ctx, managedPrefix+"1").Result()
		if err != nil {
			t.Fatalf("Exists(%s) error = %v", managedPrefix+"1", err)
		}
		if exists != 0 {
			t.Fatalf("%s exists = %d, want 0", managedPrefix+"1", exists)
		}
	})

	// 前面的删除计数只应覆盖原用例写入的键。
	testSharedRefreshIntegration(t, client, prefix)
}

// TestRedisClusterIntegration 验证真实 Redis Cluster 环境下的关键缓存能力。
func TestRedisClusterIntegration(t *testing.T) {
	config, ok := loadClusterIntegrationConfig()
	if !ok {
		t.Skip("未配置真实 Redis Cluster 集成测试环境变量，跳过集成测试")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	client, err := newClusterIntegrationClient(ctx, config)
	if err != nil {
		t.Fatalf("newClusterIntegrationClient() error = %v", err)
	}
	store := NewRedisStore(client)
	prefix := fmt.Sprintf("itc:cluster:%d:", time.Now().UnixNano())
	registerRedisIntegrationCleanup(t, store, client, prefix, prefix+"fields:", prefix+"{indexed}:", prefix+"managed:")

	t.Run("ping and slots", func(t *testing.T) {
		if err := client.Ping(ctx).Err(); err != nil {
			t.Fatalf("cluster ping error = %v", err)
		}
		slots, err := loadRewrittenClusterSlots(ctx, config)
		if err != nil {
			t.Fatalf("loadRewrittenClusterSlots() error = %v", err)
		}
		if len(slots) == 0 {
			t.Fatalf("loadRewrittenClusterSlots() len = 0, want > 0")
		}
	})

	t.Run("single client cluster seed fails closed", func(t *testing.T) {
		seedClient := redis.NewClient(&redis.Options{
			Addr:     config.Addrs[0],
			Password: config.Password,
			PoolSize: config.PoolSize,
		})
		t.Cleanup(func() { _ = seedClient.Close() })
		seedStore := NewRedisStore(seedClient)
		miswiredPrefix := prefix + "miswired:"
		if err := seedStore.ValidatePrefixMutation(ctx, miswiredPrefix); !errors.Is(err, ErrRedisTopologyUnsupported) {
			t.Fatalf("ValidatePrefixMutation() error = %v, want ErrRedisTopologyUnsupported", err)
		}
		if _, err := seedStore.deletePattern(ctx, RedisPrefixPattern(miswiredPrefix), defaultScanCount); !errors.Is(err, ErrRedisTopologyUnsupported) {
			t.Fatalf("deletePattern() error = %v, want ErrRedisTopologyUnsupported", err)
		}
		var loaderCalls atomic.Int64
		manager, err := NewManager(seedStore, []Target{{
			Index: "cluster_seed_miswired",
			Key:   "miswired:",
			Type:  TypeString,
			Loader: func(context.Context, LoadParams) ([]Entry, error) {
				loaderCalls.Add(1)
				return nil, nil
			},
		}}, WithKeyPrefix(prefix))
		if err != nil {
			t.Fatalf("NewManager() error = %v", err)
		}
		if err := manager.RefreshByKey(ctx, miswiredPrefix); !errors.Is(err, ErrRedisTopologyUnsupported) {
			t.Fatalf("RefreshByKey(full) error = %v, want ErrRedisTopologyUnsupported", err)
		}
		if loaderCalls.Load() != 0 {
			t.Fatalf("loader calls = %d, want 0", loaderCalls.Load())
		}
	})

	t.Run("store lock and pattern delete", func(t *testing.T) {
		locked, _, err := store.AcquireRefreshLock(ctx, prefix+"lock", "owner-1", time.Minute)
		if err != nil {
			t.Fatalf("AcquireRefreshLock() error = %v", err)
		}
		if !locked {
			t.Fatalf("AcquireRefreshLock() locked = false, want true")
		}
		ok, err := store.RefreshLock(ctx, prefix+"lock", "owner-1", 2*time.Minute)
		if err != nil {
			t.Fatalf("RefreshLock() error = %v", err)
		}
		if !ok {
			t.Fatalf("RefreshLock() ok = false, want true")
		}
		released, err := store.ReleaseLock(ctx, prefix+"lock", "owner-1")
		if err != nil {
			t.Fatalf("ReleaseLock() error = %v", err)
		}
		if !released {
			t.Fatalf("ReleaseLock() released = false, want true")
		}
		err = store.writeBatch(ctx, []Entry{
			{Key: prefix + "string", Type: TypeString, Value: "ok"},
			{Key: prefix + "hash", Type: TypeHash, Value: map[string]any{"name": "alpha"}},
			{Key: prefix + "set", Type: TypeSet, Value: []any{"a", "b"}},
		})
		if err != nil {
			t.Fatalf("WriteBatch() error = %v", err)
		}
		deleted, err := store.deletePattern(ctx, prefix+"*", defaultScanCount)
		if err != nil {
			t.Fatalf("DeletePattern() error = %v", err)
		}
		if deleted < 3 {
			t.Fatalf("DeletePattern() deleted = %d, want >= 3", deleted)
		}
	})

	t.Run("manager untagged hash fields", func(t *testing.T) {
		fieldsPrefix := prefix + "fields:"
		manager, err := NewManager(store, []Target{{
			Index:            "cluster_fields_itc",
			Title:            "集群Hash字段刷新测试缓存",
			Key:              "fields:",
			Type:             TypeHash,
			AllowEmptyMarker: true,
			Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
				if strings.HasSuffix(params.Key, "empty") {
					return nil, errors.Tag(ErrNotFound)
				}
				return []Entry{{
					Key: params.Key, Type: TypeHash,
					Value: map[string]any{"name": "cluster"}, Overwrite: Bool(false),
				}}, nil
			},
		}}, WithKeyPrefix(prefix), WithWait(50*time.Millisecond, 20))
		if err != nil {
			t.Fatalf("NewManager(fields) error = %v", err)
		}
		key := fieldsPrefix + "1"
		var value map[string]string
		result, err := manager.GetOrRefreshWithOptions(ctx, key, &value, LoadThroughOptions{Fields: []string{"name"}})
		if err != nil {
			t.Fatalf("GetOrRefreshWithOptions(fields) error = %v", err)
		}
		if result.State != LookupStateHit || !result.Refreshed || value["name"] != "cluster" {
			t.Fatalf("fields result=%+v value=%v, want refreshed hit", result, value)
		}
		value = nil
		result, err = manager.GetOrRefreshWithOptions(ctx, key, &value, LoadThroughOptions{Fields: []string{"name"}})
		if err != nil || result.State != LookupStateHit || result.Refreshed || value["name"] != "cluster" {
			t.Fatalf("fields cached result=%+v value=%v err=%v", result, value, err)
		}
		emptyKey := fieldsPrefix + "empty"
		result, err = manager.GetOrRefreshWithOptions(ctx, emptyKey, &value, LoadThroughOptions{Fields: []string{"name"}})
		if err != nil || result.State != LookupStateEmpty || !result.Refreshed {
			t.Fatalf("fields empty result=%+v err=%v", result, err)
		}
	})

	t.Run("manager prefix index delete", func(t *testing.T) {
		indexedPrefix := prefix + "{indexed}:"
		manager, err := NewManager(store, []Target{
			{
				Index: "cluster_index_itc",
				Title: "集群索引删除测试缓存",
				Key:   "{indexed}:",
				Type:  TypeString,
				Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
					return []Entry{
						{Key: params.Target.Key + "1", Type: TypeString, Value: "one"},
						{Key: params.Target.Key + "2", Type: TypeString, Value: "two"},
					}, nil
				},
			},
		}, WithKeyPrefix(prefix), WithPrefixKeyIndexTTL(time.Hour))
		if err != nil {
			t.Fatalf("NewManager(index) error = %v", err)
		}
		if err := manager.RefreshByKey(ctx, indexedPrefix); err != nil {
			t.Fatalf("RefreshByKey(prefix) error = %v", err)
		}
		// 全量刷新完成后应发布 ready；删除业务成员仍保留 ready 和索引安全超集。
		target := manager.prefixTargetsM[indexedPrefix]
		indexKey := manager.prefixIndexKey(target)
		readyKey := manager.prefixIndexReadyKey(target)
		exists, err := client.Exists(ctx, readyKey).Result()
		if err != nil {
			t.Fatalf("Exists(%s) error = %v", readyKey, err)
		}
		if exists != 1 {
			t.Fatalf("prefix index ready exists = %d, want 1", exists)
		}
		if err := manager.DeleteByPrefix(ctx, indexedPrefix); err != nil {
			t.Fatalf("DeleteByPrefix(indexed prefix) error = %v", err)
		}
		for _, key := range []string{indexedPrefix + "1", indexedPrefix + "2"} {
			exists, err := client.Exists(ctx, key).Result()
			if err != nil {
				t.Fatalf("Exists(%s) error = %v", key, err)
			}
			if exists != 0 {
				t.Fatalf("key %s exists = %d, want 0", key, exists)
			}
		}
		if exists, err := client.Exists(ctx, readyKey, indexKey).Result(); err != nil || exists != 2 {
			t.Fatalf("safe superset ready/index exists = %d error=%v, want 2,nil", exists, err)
		}
	})

	t.Run("manager registered key guard", func(t *testing.T) {
		managedPrefix := prefix + "managed:"
		manager, err := NewManager(store, []Target{
			{
				Index: "cluster_itc",
				Title: "集群集成测试缓存",
				Key:   "managed:",
				Type:  TypeString,
				Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
					return []Entry{{Key: params.Key, Type: TypeString, Value: "value:" + params.Key}}, nil
				},
			},
		}, WithKeyPrefix(prefix), WithWait(50*time.Millisecond, 20))
		if err != nil {
			t.Fatalf("NewManager() error = %v", err)
		}
		if err := manager.RefreshByKey(ctx, managedPrefix+"1"); err != nil {
			t.Fatalf("RefreshByKey() error = %v", err)
		}
		var value string
		result, err := manager.GetState(ctx, managedPrefix+"1", &value)
		if err != nil {
			t.Fatalf("GetState() error = %v", err)
		}
		if result.State != LookupStateHit || value != "value:"+managedPrefix+"1" {
			t.Fatalf("GetState() result=%+v value=%q, want hit/value", result, value)
		}
		if err := manager.RefreshByKeys(ctx, []string{managedPrefix + "2", managedPrefix + "3", managedPrefix + "2"}); err != nil {
			t.Fatalf("RefreshByKeys() error = %v", err)
		}
		if err := manager.DeleteByKey(ctx, prefix+"other:1"); err == nil || !errors.Is(err, ErrTargetNotFound) {
			t.Fatalf("DeleteByKey(prefixed other:1) error = %v, want ErrTargetNotFound", err)
		}
		if err := manager.RefreshByKey(ctx, managedPrefix); !errors.Is(err, ErrDistributedPrefixHashTagRequired) {
			t.Fatalf("RefreshByKey(full) error = %v, want ErrDistributedPrefixHashTagRequired", err)
		}
		if err := manager.DeleteByPrefix(ctx, managedPrefix); !errors.Is(err, ErrDistributedPrefixHashTagRequired) {
			t.Fatalf("DeleteByPrefix() error = %v, want ErrDistributedPrefixHashTagRequired", err)
		}
		for _, key := range []string{managedPrefix + "1", managedPrefix + "2", managedPrefix + "3"} {
			if err := manager.DeleteByKey(ctx, key); err != nil {
				t.Fatalf("DeleteByKey(%s) error = %v", key, err)
			}
		}
		for _, key := range []string{managedPrefix + "1", managedPrefix + "2", managedPrefix + "3"} {
			exists, err := client.Exists(ctx, key).Result()
			if err != nil {
				t.Fatalf("Exists(%s) error = %v", key, err)
			}
			if exists != 0 {
				t.Fatalf("key %s exists = %d, want 0", key, exists)
			}
		}
	})

	testSharedRefreshIntegration(t, client, prefix)
}

// loadSingleIntegrationConfig 仅在配置地址时启用真实单节点测试。
func loadSingleIntegrationConfig() (singleIntegrationConfig, bool) {
	addr := strings.TrimSpace(os.Getenv("TABLECACHE_REDIS_SINGLE_ADDR"))
	if addr == "" {
		return singleIntegrationConfig{}, false
	}
	db, _ := strconv.Atoi(strings.TrimSpace(os.Getenv("TABLECACHE_REDIS_SINGLE_DB")))
	return singleIntegrationConfig{
		Addr:     addr,
		Password: os.Getenv("TABLECACHE_REDIS_SINGLE_PASSWORD"),
		DB:       db,
		PoolSize: 20,
	}, true
}

// loadClusterIntegrationConfig 仅在至少配置一个种子时启用真实 Cluster 测试。
func loadClusterIntegrationConfig() (clusterIntegrationConfig, bool) {
	addrsText := strings.TrimSpace(os.Getenv("TABLECACHE_REDIS_CLUSTER_ADDRS"))
	if addrsText == "" {
		return clusterIntegrationConfig{}, false
	}
	config := clusterIntegrationConfig{
		Addrs:    splitAndTrim(addrsText),
		Password: os.Getenv("TABLECACHE_REDIS_CLUSTER_PASSWORD"),
		AddrMap:  parseAddrMap(os.Getenv("TABLECACHE_REDIS_ADDR_MAP")),
		PoolSize: 20,
	}
	return config, len(config.Addrs) > 0
}

// newClusterIntegrationClient 创建支持地址改写的真实 Redis Cluster 客户端。
func newClusterIntegrationClient(ctx context.Context, config clusterIntegrationConfig) (*redis.ClusterClient, error) {
	client := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:    config.Addrs,
		Password: config.Password,
		PoolSize: config.PoolSize,
		ClusterSlots: func(ctx context.Context) ([]redis.ClusterSlot, error) {
			return loadRewrittenClusterSlots(ctx, config)
		},
	})
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		return nil, errors.Tag(err)
	}
	return client, nil
}

// loadRewrittenClusterSlots 从首个可访问种子取得拓扑，并改写宿主机不可达的容器地址。
func loadRewrittenClusterSlots(ctx context.Context, config clusterIntegrationConfig) ([]redis.ClusterSlot, error) {
	var lastErr error
	for _, addr := range config.Addrs {
		seedClient := redis.NewClient(&redis.Options{
			Addr:     addr,
			Password: config.Password,
		})
		slots, err := loadClusterTopologySlotsForTest(ctx, seedClient, config.AddrMap)
		_ = seedClient.Close()
		if err != nil {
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

// loadClusterTopologySlotsForTest 按 Redis 服务端能力选择 ClusterShards 或 ClusterSlots。
func loadClusterTopologySlotsForTest(ctx context.Context, seedClient *redis.Client, addrMap map[string]string) ([]redis.ClusterSlot, error) {
	shards, err := seedClient.ClusterShards(ctx).Result()
	if err == nil {
		return clusterShardsToSlotsForTest(shards, addrMap), nil
	}
	if !isClusterShardsUnsupportedForTest(err) {
		return nil, errors.Tag(err)
	}
	// 仅在服务器不支持 SHARDS 时回退 SLOTS，连接或鉴权错误不能掩盖。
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

// clusterShardsToSlotsForTest 把 Redis 7 的 ClusterShards 结果转换成 ClusterSlots 回调需要的结构。
func clusterShardsToSlotsForTest(shards []redis.ClusterShard, addrMap map[string]string) []redis.ClusterSlot {
	slots := make([]redis.ClusterSlot, 0, len(shards))
	for _, shard := range shards {
		masters := make([]redis.ClusterNode, 0, 1)
		replicas := make([]redis.ClusterNode, 0, len(shard.Nodes))
		for _, node := range shard.Nodes {
			addr := rewriteClusterAddr(clusterShardNodeAddrForTest(node), addrMap)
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
		// ClusterSlots 要求首节点是 master，否则客户端会把主库请求路由给副本。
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

// clusterShardNodeAddrForTest 返回 ClusterShards 节点的可连接地址。
func clusterShardNodeAddrForTest(node redis.Node) string {
	host := strings.TrimSpace(node.Endpoint)
	if host == "" {
		host = strings.TrimSpace(node.Hostname)
	}
	if host == "" {
		host = strings.TrimSpace(node.IP)
	}
	if host == "" {
		return ""
	}
	if _, _, err := net.SplitHostPort(host); err == nil {
		return host
	}
	port := node.Port
	if port <= 0 {
		port = node.TLSPort
	}
	if port <= 0 {
		return host
	}
	return net.JoinHostPort(host, fmt.Sprintf("%d", port))
}

// isClusterShardsUnsupportedForTest 判断当前错误是否表示 Redis 服务端不支持 ClusterShards。
func isClusterShardsUnsupportedForTest(err error) bool {
	if err == nil {
		return false
	}
	message := strings.ToLower(err.Error())
	if !strings.Contains(message, "shards") {
		return false
	}
	return strings.Contains(message, "unknown command") || strings.Contains(message, "unknown subcommand")
}

// TestIsClusterShardsUnsupportedForTest 验证 Redis 6.2 与代理层的两类不支持错误都会回退到 ClusterSlots。
func TestIsClusterShardsUnsupportedForTest(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil"},
		{name: "redis 6.2", err: errors.New("ERR unknown subcommand 'SHARDS'. Try CLUSTER HELP."), want: true},
		{name: "proxy", err: errors.New("ERR unknown command 'cluster shards'"), want: true},
		{name: "other cluster error", err: errors.New("ERR cluster is down")},
		{name: "other unknown command", err: errors.New("ERR unknown command 'hello'")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := isClusterShardsUnsupportedForTest(test.err); got != test.want {
				t.Fatalf("isClusterShardsUnsupportedForTest(%v) = %v, want %v", test.err, got, test.want)
			}
		})
	}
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

// parseAddrMap 解析形如 host=ip,host2=ip2 的地址改写配置。
func parseAddrMap(text string) map[string]string {
	result := make(map[string]string)
	for _, item := range splitAndTrim(text) {
		host, mapped, ok := strings.Cut(item, "=")
		if !ok {
			continue
		}
		host = strings.TrimSpace(host)
		mapped = strings.TrimSpace(mapped)
		if host == "" || mapped == "" {
			continue
		}
		result[host] = mapped
	}
	return result
}

// splitAndTrim 按逗号分隔并清理空白项。
func splitAndTrim(text string) []string {
	parts := strings.Split(text, ",")
	result := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			result = append(result, part)
		}
	}
	return result
}
