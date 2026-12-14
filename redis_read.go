package tablecache

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/Is999/go-utils/errors"
	"github.com/redis/go-redis/v9"
)

const (
	// collectionReadStateHit 表示受限集合读取成功。
	collectionReadStateHit = "tablecache_collection_hit"
	// collectionReadStateMiss 表示集合 key 不存在。
	collectionReadStateMiss = "tablecache_collection_miss"
	// collectionReadStateTooLarge 表示集合成员数超过读取上限。
	collectionReadStateTooLarge = "tablecache_collection_too_large"
)

// Exists 忽略 key 两端空白，空 key 按不存在返回。
func (s *RedisStore) Exists(ctx context.Context, key string) (bool, error) {
	if err := s.validate(); err != nil {
		return false, errors.Tag(err)
	}
	key = strings.TrimSpace(key)
	if key == "" {
		return false, nil
	}
	count, err := s.client.Exists(ctx, key).Result()
	return count > 0, errors.Tag(err)
}

// readMissMarkers 只在整键集合未命中时查询。负缓存已命中时不依赖第二个命令的结果。
func (s *RedisStore) readMissMarkers(ctx context.Context, negativeKey, collectionKey string) (bool, bool, error) {
	pipe := s.client.Pipeline()
	negative := pipe.Exists(ctx, negativeKey)
	collection := pipe.Exists(ctx, collectionKey)
	_, err := pipe.Exec(ctx)
	if negative.Err() != nil {
		return false, false, errors.Tag(negative.Err())
	}
	if negative.Val() > 0 {
		return true, false, nil
	}
	if collection.Err() != nil {
		return false, false, errors.Tag(collection.Err())
	}
	if err != nil {
		return false, false, errors.Tag(err)
	}
	return false, collection.Val() > 0, nil
}

// ExistsMulti 按清理后的 key 返回存在性；忽略空项，任一批失败都不返回部分结果。
func (s *RedisStore) ExistsMulti(ctx context.Context, keys ...string) (map[string]bool, error) {
	if err := s.validate(); err != nil {
		return nil, errors.Tag(err)
	}
	cleanKeys := uniqueSortedKeys(cleanRedisKeys(keys))
	if len(cleanKeys) == 0 {
		return map[string]bool{}, nil
	}
	result := make(map[string]bool, len(cleanKeys))
	// 每批固定上限，既合并高频等待轮询，也避免外部调用一次构造无界 Pipeline。
	for start := 0; start < len(cleanKeys); start += defaultWriteBatchChunkSize {
		end := min(start+defaultWriteBatchChunkSize, len(cleanKeys))
		pipe := s.client.Pipeline()
		cmds := make([]*redis.IntCmd, 0, end-start)
		for _, key := range cleanKeys[start:end] {
			cmds = append(cmds, pipe.Exists(ctx, key))
		}
		if _, err := pipe.Exec(ctx); err != nil {
			return nil, errors.Tag(err)
		}
		for index, cmd := range cmds {
			count, err := cmd.Result()
			if err != nil {
				return nil, errors.Tag(err)
			}
			result[cleanKeys[start+index]] = count > 0
		}
	}
	return result, nil
}

// Read 返回 Redis 字符串、字段或成员，不反序列化业务值；空集合与缺失 key 均视为未命中。
func (s *RedisStore) Read(ctx context.Context, key string, typ CacheType) (any, error) {
	if err := s.validate(); err != nil {
		return nil, errors.Tag(err)
	}
	key = strings.TrimSpace(key)
	if key == "" {
		return nil, errors.Tag(ErrCacheMiss)
	}
	switch typ {
	case TypeString:
		return s.readString(ctx, key)
	case TypeHash:
		return s.readHash(ctx, key)
	case TypeList:
		return s.readList(ctx, key)
	case TypeSet:
		return s.readSet(ctx, key)
	case TypeZSet:
		return s.readZSet(ctx, key)
	default:
		return nil, errors.Errorf("不支持的Redis缓存类型: %s", typ)
	}
}

// ReadPage 按类型使用游标或闭区间读取；Hash Fields 优先，String 忽略分页选项。
func (s *RedisStore) ReadPage(ctx context.Context, key string, typ CacheType, options ReadPageOptions) (ReadPageResult, error) {
	if err := s.validate(); err != nil {
		return ReadPageResult{}, errors.Tag(err)
	}
	key = strings.TrimSpace(key)
	if key == "" {
		return ReadPageResult{}, errors.Tag(ErrCacheMiss)
	}
	if isCollectionType(typ) {
		options.Fields = uniqueSortedKeys(cleanRedisKeys(options.Fields))
		if err := s.validateReadPageOptions(options); err != nil {
			return ReadPageResult{}, errors.Tag(err)
		}
	}
	switch typ {
	case TypeString:
		value, err := s.readString(ctx, key)
		if err != nil {
			return ReadPageResult{}, errors.Tag(err)
		}
		return ReadPageResult{Value: value}, nil
	case TypeHash:
		return s.readHashPage(ctx, key, options)
	case TypeSet:
		return s.readSetPage(ctx, key, options)
	case TypeList, TypeZSet:
		// List 以位置取值，ZSet 以排名取值，两者都先校验闭区间再发送命令。
		start, stop, err := s.normalizeRange(options)
		if err != nil {
			return ReadPageResult{}, errors.Tag(err)
		}
		var value any
		if typ == TypeList {
			value, err = s.readListRange(ctx, key, start, stop)
		} else {
			value, err = s.readZSetRange(ctx, key, start, stop)
		}
		if err != nil {
			return ReadPageResult{}, errors.Tag(err)
		}
		return ReadPageResult{Value: value}, nil
	default:
		return ReadPageResult{}, errors.Errorf("不支持的Redis缓存类型: %s", typ)
	}
}

// stringRead 区分缺失和实际存储的空串。
type stringRead struct {
	text  string // text 保留 GET 返回的原始字节串。
	found bool   // found 为假表示键不存在，此时忽略 text。
}

// readStringPair 将两个同槽 GET 合并为一次网络往返。按入队顺序检查错误，首条 miss 不掩盖后续失败。
func (s *RedisStore) readStringPair(ctx context.Context, first, second string) (stringRead, stringRead, error) {
	pipe := s.client.Pipeline()
	a := pipe.Get(ctx, first)
	b := pipe.Get(ctx, second)
	_, execErr := pipe.Exec(ctx)
	for _, err := range []error{a.Err(), b.Err(), execErr} {
		if err != nil && err != redis.Nil {
			return stringRead{}, stringRead{}, errors.Tag(err)
		}
	}
	return stringRead{a.Val(), a.Err() == nil}, stringRead{b.Val(), b.Err() == nil}, nil
}

// readRefreshSnapshot 将完成代际与业务值配对，供等待者判断本轮刷新结果。
// fields 由 Manager.resolvePhysical 清理、排序并去重，此处只读，保持与完成代际使用的字段集合一致。
func (s *RedisStore) readRefreshSnapshot(ctx context.Context, key string, typ CacheType, fields []string, resultKey string) (refreshSnapshot, bool, error) {
	if err := s.validate(); err != nil {
		return refreshSnapshot{}, true, errors.Tag(err)
	}
	key = strings.TrimSpace(key)
	resultKey = strings.TrimSpace(resultKey)
	if key == "" || resultKey == "" {
		return refreshSnapshot{}, true, errors.Errorf("读穿快照业务key和结果key不能为空")
	}
	if len(fields) > 0 && typ != TypeHash {
		return refreshSnapshot{}, true, errors.Errorf("只有Hash读穿快照支持fields")
	}
	if len(fields) > 0 {
		if err := s.validateReadPageOptions(ReadPageOptions{Fields: fields}); err != nil {
			return refreshSnapshot{}, true, errors.Tag(err)
		}
	}
	if s.knownDistributedClient() {
		if err := validateSameRedisSlot([]string{resultKey, key}); err != nil {
			return refreshSnapshot{}, true, errors.Tag(err)
		}
	}
	switch {
	case typ == TypeString:
		// 先读代际再读值，避免把刷新前的旧值配给后来发布的新代际。
		result, value, err := s.readStringPair(ctx, resultKey, key)
		if err != nil {
			return refreshSnapshot{}, true, errors.Tag(err)
		}
		return refreshSnapshot{
			Value:       value.text,
			ValueReady:  value.found,
			Result:      result.text,
			ResultReady: result.found,
		}, true, nil
	case typ == TypeHash && len(fields) > 0:
		pipe := s.client.Pipeline()
		// 固定字段同样先读代际，避免把旧字段值配给新代际。
		resultCmd := pipe.Get(ctx, resultKey)
		valueCmd := pipe.HMGet(ctx, key, fields...)
		_, execErr := pipe.Exec(ctx)
		result, resultErr := resultCmd.Result()
		if resultErr != nil && resultErr != redis.Nil {
			return refreshSnapshot{}, true, errors.Tag(resultErr)
		}
		values, valueErr := valueCmd.Result()
		if valueErr != nil {
			return refreshSnapshot{}, true, errors.Tag(valueErr)
		}
		if execErr != nil && execErr != redis.Nil {
			return refreshSnapshot{}, true, errors.Tag(execErr)
		}
		value := decodeHashFields(fields, values)
		return refreshSnapshot{
			Value:       value,
			ValueReady:  len(value) == len(fields), // HMGET 缺项不能作为本轮完整结果
			Result:      result,
			ResultReady: resultErr == nil,
		}, true, nil
	case isCollectionType(typ):
		if s.maxCollectionReadCount <= 0 {
			// 无界全读不进入受限 Lua，由调用方沿普通 Read 路径执行。
			return refreshSnapshot{}, false, nil
		}
		values, valueReady, result, resultReady, err := s.readCollectionLimitedSnapshot(ctx, key, typ, resultKey)
		if err != nil {
			return refreshSnapshot{}, true, errors.Tag(err)
		}
		if !valueReady {
			return refreshSnapshot{Result: result, ResultReady: resultReady}, true, nil
		}
		value, err := decodeCollectionValues(key, typ, values)
		if err != nil {
			return refreshSnapshot{}, true, errors.Tag(err)
		}
		return refreshSnapshot{Value: value, ValueReady: true, Result: result, ResultReady: resultReady}, true, nil
	default:
		return refreshSnapshot{}, true, errors.Errorf("不支持的Redis缓存类型: %s", typ)
	}
}

// readString 区分空字符串命中与 key 不存在；仅后者返回 ErrCacheMiss。
func (s *RedisStore) readString(ctx context.Context, key string) (string, error) {
	value, err := s.client.Get(ctx, key).Result()
	if err == redis.Nil {
		return "", errors.Tag(ErrCacheMiss)
	}
	return value, errors.Tag(err)
}

// readCollectionLimited 在一个 Lua 执行边界内检查成员数并读取集合，避免检查后并发增长绕过上限。
func (s *RedisStore) readCollectionLimited(ctx context.Context, key string, typ CacheType) ([]any, error) {
	values, ready, _, _, err := s.readCollectionLimitedSnapshot(ctx, key, typ, "")
	if err != nil {
		return nil, errors.Tag(err)
	}
	if !ready {
		return nil, errors.Tag(ErrCacheMiss)
	}
	return values, nil
}

// readCollectionLimitedSnapshot 原子读取可选完成代际，并在同一 Lua 边界内限制集合规模。
func (s *RedisStore) readCollectionLimitedSnapshot(ctx context.Context, key string, typ CacheType, resultKey string) ([]any, bool, string, bool, error) {
	keys := []string{key}
	if resultKey != "" {
		keys = append(keys, resultKey)
	}
	result, err := readCollectionLimitedScript.Run(ctx, s.client, keys, string(typ), s.maxCollectionReadCount).Slice()
	if err != nil {
		return nil, false, "", false, errors.Tag(err)
	}
	if len(result) < 2 {
		return nil, false, "", false, errors.Errorf("缓存key[%s]集合受限读取返回值无效", key)
	}
	generation, generationReady := redisOptionalString(result[1])
	switch redisValueToString(result[0]) {
	case collectionReadStateMiss:
		if len(result) != 2 {
			return nil, false, "", false, errors.Errorf("缓存key[%s]集合未命中返回值无效", key)
		}
		return nil, false, generation, generationReady, nil
	case collectionReadStateTooLarge:
		if len(result) != 3 {
			return nil, false, "", false, errors.Errorf("缓存key[%s]集合超限返回值无效", key)
		}
		size, parseErr := strconv.ParseInt(redisValueToString(result[2]), 10, 64)
		if parseErr != nil {
			return nil, false, "", false, errors.Wrapf(parseErr, "缓存key[%s]集合成员数返回值无效", key)
		}
		return nil, false, "", false, errors.Wrapf(ErrCollectionTooLarge, "缓存key[%s]集合成员数[%d]超过读取上限[%d]", key, size, s.maxCollectionReadCount)
	case collectionReadStateHit:
		if len(result) != 3 {
			return nil, false, "", false, errors.Errorf("缓存key[%s]集合读取返回值无效", key)
		}
		values, ok := result[2].([]any)
		if !ok {
			return nil, false, "", false, errors.Errorf("缓存key[%s]集合读取结果类型错误", key)
		}
		return values, true, generation, generationReady, nil
	default:
		return nil, false, "", false, errors.Errorf("缓存key[%s]集合读取状态无效", key)
	}
}

// readHash 在启用上限时由 Lua 同时检查 HLEN 和取值，避免并发增长绕过限制。
func (s *RedisStore) readHash(ctx context.Context, key string) (map[string]string, error) {
	if s.maxCollectionReadCount > 0 {
		values, err := s.readCollectionLimited(ctx, key, TypeHash)
		if err != nil {
			return nil, errors.Tag(err)
		}
		return decodeHashValues(key, values)
	}
	value, err := s.client.HGetAll(ctx, key).Result()
	if err != nil {
		return nil, errors.Tag(err)
	}
	if len(value) == 0 {
		return nil, errors.Tag(ErrCacheMiss)
	}
	return value, nil
}

// readList 按列表顺序返回成员；空结果视为未命中。
func (s *RedisStore) readList(ctx context.Context, key string) ([]string, error) {
	if s.maxCollectionReadCount > 0 {
		values, err := s.readCollectionLimited(ctx, key, TypeList)
		if err != nil {
			return nil, errors.Tag(err)
		}
		return decodeStringMembers(values), nil
	}
	return s.readListRange(ctx, key, 0, -1)
}

// readListRange 按原顺序读取闭区间，分页和不限量全读都将空结果视为未命中。
func (s *RedisStore) readListRange(ctx context.Context, key string, start, stop int64) ([]string, error) {
	value, err := s.client.LRange(ctx, key, start, stop).Result()
	if err != nil {
		return nil, errors.Tag(err)
	}
	if len(value) == 0 {
		return nil, errors.Tag(ErrCacheMiss)
	}
	return value, nil
}

// readSet 返回顺序不固定；空结果视为未命中。
func (s *RedisStore) readSet(ctx context.Context, key string) ([]string, error) {
	if s.maxCollectionReadCount > 0 {
		values, err := s.readCollectionLimited(ctx, key, TypeSet)
		if err != nil {
			return nil, errors.Tag(err)
		}
		return decodeStringMembers(values), nil
	}
	value, err := s.client.SMembers(ctx, key).Result()
	if err != nil {
		return nil, errors.Tag(err)
	}
	if len(value) == 0 {
		return nil, errors.Tag(ErrCacheMiss)
	}
	return value, nil
}

// readZSet 按 Redis 分数顺序返回成员，拒绝不完整或非法分数响应。
func (s *RedisStore) readZSet(ctx context.Context, key string) ([]ZMember, error) {
	if s.maxCollectionReadCount > 0 {
		values, err := s.readCollectionLimited(ctx, key, TypeZSet)
		if err != nil {
			return nil, errors.Tag(err)
		}
		return decodeZSetValues(key, values)
	}
	return s.readZSetRange(ctx, key, 0, -1)
}

// readZSetRange 保留 Redis 的排名和分数，全量读取与分页共用成员转换规则。
func (s *RedisStore) readZSetRange(ctx context.Context, key string, start, stop int64) ([]ZMember, error) {
	value, err := s.client.ZRangeWithScores(ctx, key, start, stop).Result()
	if err != nil {
		return nil, errors.Tag(err)
	}
	if len(value) == 0 {
		return nil, errors.Tag(ErrCacheMiss)
	}
	result := make([]ZMember, 0, len(value))
	for _, item := range value {
		result = append(result, ZMember{Member: item.Member, Score: item.Score})
	}
	return result, nil
}

// readHashPage 的固定字段读取只返回存在项；HSCAN 空页且游标非零时仍需继续。
func (s *RedisStore) readHashPage(ctx context.Context, key string, options ReadPageOptions) (ReadPageResult, error) {
	fields := options.Fields
	if len(fields) > 0 {
		values, err := s.client.HMGet(ctx, key, fields...).Result()
		if err != nil {
			return ReadPageResult{}, errors.Tag(err)
		}
		result := decodeHashFields(fields, values)
		if len(result) == 0 {
			return ReadPageResult{}, errors.Tag(ErrCacheMiss)
		}
		return ReadPageResult{Value: result}, nil
	}
	count := s.readPageCount(options.Count)
	values, cursor, err := s.client.HScan(ctx, key, options.Cursor, options.Match, count).Result()
	if err != nil {
		return ReadPageResult{}, errors.Tag(err)
	}
	// COUNT 只是扫描提示，紧凑编码可能整包返回；先检查实际规模，再分配结果 map。
	if int64(len(values)/2) > s.collectionPageLimit() {
		return ReadPageResult{}, errors.Wrapf(ErrCollectionTooLarge, "缓存key[%s]Hash分页结果超过上限[%d]", key, s.collectionPageLimit())
	}
	result := make(map[string]string, len(values)/2)
	for index := 0; index+1 < len(values); index += 2 {
		result[values[index]] = values[index+1]
	}
	if len(result) == 0 && cursor == 0 {
		return ReadPageResult{}, errors.Tag(ErrCacheMiss)
	}
	return ReadPageResult{Value: result, Cursor: cursor}, nil
}

// readSetPage 的 COUNT 仅为 Redis 扫描提示；结果仍检查硬上限，空页可带非零游标。
func (s *RedisStore) readSetPage(ctx context.Context, key string, options ReadPageOptions) (ReadPageResult, error) {
	count := s.readPageCount(options.Count)
	values, cursor, err := s.client.SScan(ctx, key, options.Cursor, options.Match, count).Result()
	if err != nil {
		return ReadPageResult{}, errors.Tag(err)
	}
	if len(values) == 0 && cursor == 0 {
		return ReadPageResult{}, errors.Tag(ErrCacheMiss)
	}
	if int64(len(values)) > s.collectionPageLimit() {
		return ReadPageResult{}, errors.Wrapf(ErrCollectionTooLarge, "缓存key[%s]Set分页结果超过上限[%d]", key, s.collectionPageLimit())
	}
	return ReadPageResult{Value: values, Cursor: cursor}, nil
}

// normalizeRange 将 ReadPage 已校验非负的下标换算为闭区间，并限制区间长度。
func (s *RedisStore) normalizeRange(options ReadPageOptions) (int64, int64, error) {
	start := options.Start
	stop := options.Stop
	if stop == 0 {
		// Stop=0 表示未指定终点，按 Count 推导时先防止 int64 溢出。
		count := s.readPageCount(options.Count)
		const maxInt64 = int64(1<<63 - 1)
		if count-1 > maxInt64-start {
			return 0, 0, errors.Wrapf(ErrCollectionTooLarge, "集合分页范围计算溢出")
		}
		stop = start + count - 1
	}
	if stop < start {
		return 0, 0, errors.Errorf("集合分页Stop不能小于Start")
	}
	limit := s.collectionPageLimit()
	if stop-start >= limit {
		return 0, 0, errors.Wrapf(ErrCollectionTooLarge, "集合分页范围超过单页上限[%d]", limit)
	}
	return start, stop, nil
}

// validateReadPageOptions 校验请求规模；Count<=0 留给默认值处理，Start/Stop 不支持负索引。
func (s *RedisStore) validateReadPageOptions(options ReadPageOptions) error {
	limit := s.collectionPageLimit()
	if options.Count > limit {
		return errors.Wrapf(ErrCollectionTooLarge, "集合分页Count[%d]超过单页上限[%d]", options.Count, limit)
	}
	if int64(len(options.Fields)) > limit {
		return errors.Wrapf(ErrCollectionTooLarge, "Hash分页Fields数量超过单页上限[%d]", limit)
	}
	if options.Start < 0 || options.Stop < 0 {
		return errors.Errorf("集合分页范围不能为负数")
	}
	return nil
}

// collectionPageLimit 在全量读取不限量时仍保留 1000 的分页及字段操作上限。
func (s *RedisStore) collectionPageLimit() int64 {
	if s.maxCollectionReadCount > 0 {
		return s.maxCollectionReadCount
	}
	return defaultCollectionPageCount
}

// readPageCount 保留正数请求；非正数使用不超过单页上限的默认 COUNT。
func (s *RedisStore) readPageCount(count int64) int64 {
	if count > 0 {
		return count
	}
	return min(defaultScanCount, s.collectionPageLimit())
}

// redisValueToString 兼容直接命令和 Lua 的字符串、字节或数值响应，不解码业务 JSON。
func redisValueToString(value any) string {
	switch data := value.(type) {
	case string:
		return data
	case []byte:
		return string(data)
	default:
		return fmt.Sprint(data)
	}
}

// redisOptionalString 将 nil 和 Lua false 视为缺失，保留空字符串命中。
func redisOptionalString(value any) (string, bool) {
	if value == nil {
		return "", false
	}
	if flag, ok := value.(bool); ok && !flag {
		return "", false
	}
	return redisValueToString(value), true
}

// decodeCollectionValues 与普通读取共用转换规则，保证完成代际快照的值类型和错误判断一致。
func decodeCollectionValues(key string, typ CacheType, values []any) (any, error) {
	switch typ {
	case TypeHash:
		return decodeHashValues(key, values)
	case TypeList, TypeSet:
		return decodeStringMembers(values), nil
	case TypeZSet:
		return decodeZSetValues(key, values)
	default:
		return nil, errors.Errorf("不支持的Redis集合类型: %s", typ)
	}
}

// decodeHashFields 按 HMGET 的位置还原字段，跳过缺项并保留空串。
// 分页允许部分命中，刷新快照要求全部字段就绪，两者各自判断完整性。
func decodeHashFields(fields []string, values []any) map[string]string {
	result := make(map[string]string, len(fields))
	for index, value := range values {
		if value != nil {
			result[fields[index]] = redisValueToString(value)
		}
	}
	return result
}

// decodeHashValues 按 field/value 成对读取，拒绝字段缺值的响应，不解码业务 JSON。
func decodeHashValues(key string, values []any) (map[string]string, error) {
	if len(values)%2 != 0 {
		return nil, errors.Errorf("缓存key[%s]Hash读取结果字段不完整", key)
	}
	result := make(map[string]string, len(values)/2)
	for index := 0; index < len(values); index += 2 {
		result[redisValueToString(values[index])] = redisValueToString(values[index+1])
	}
	return result, nil
}

// decodeStringMembers 保留 Redis 的成员顺序和空字符串，List 不去重，Set 不另行排序。
func decodeStringMembers(values []any) []string {
	result := make([]string, len(values))
	for index, value := range values {
		result[index] = redisValueToString(value)
	}
	return result
}

// decodeZSetValues 按 member/score 成对读取并保留排名顺序，分数解析失败时不返回半份结果。
func decodeZSetValues(key string, values []any) ([]ZMember, error) {
	if len(values)%2 != 0 {
		return nil, errors.Errorf("缓存key[%s]ZSet读取结果成员不完整", key)
	}
	result := make([]ZMember, 0, len(values)/2)
	for index := 0; index < len(values); index += 2 {
		score, err := strconv.ParseFloat(redisValueToString(values[index+1]), 64)
		if err != nil {
			return nil, errors.Wrapf(err, "缓存key[%s]ZSet分数返回值无效", key)
		}
		result = append(result, ZMember{Member: redisValueToString(values[index]), Score: score})
	}
	return result, nil
}
