package tablecache

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	randv2 "math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Is999/go-utils/errors"
	"github.com/redis/go-redis/v9"
)

// collectionReplaceSeq 为随机源异常时的集合临时 key 提供进程内去重序列。
var collectionReplaceSeq atomic.Uint64

// PipelineExecError 保留 Pipeline 失败原因及已知失败 key；其它命令可能已经生效。
type PipelineExecError struct {
	Operation  string   // 操作名称，用于区分写入、索引登记和删除失败
	FailedKeys []string // 已排序去重的失败 key；UNLINK 还包含 Exec 失败后状态未知的项，列表可能为空
	Cause      error    // 保留错误链，支持 errors.Is 和 errors.As
}

// Error 返回稳定的 Pipeline 失败摘要，避免日志输出过长 key 列表。
func (e *PipelineExecError) Error() string {
	if e == nil {
		return ""
	}
	cause := ""
	if e.Cause != nil {
		cause = fmt.Sprintf(" cause=%v", e.Cause)
	}
	if len(e.FailedKeys) == 0 {
		return fmt.Sprintf("tablecache pipeline exec failed op=%s%s", e.Operation, cause)
	}
	return fmt.Sprintf("tablecache pipeline exec failed op=%s failed_keys=%d%s", e.Operation, len(e.FailedKeys), cause)
}

// Unwrap 返回底层错误，便于 errors.Is 和 errors.As 继续匹配。
func (e *PipelineExecError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// pipelineCmd 记录 Pipeline 命令及其失败时上报的 key。
type pipelineCmd struct {
	key string      // 该命令归属的 key，集合脚本使用目标 key 而非临时 key
	cmd redis.Cmder // Exec 后读取单命令错误，防止遗漏部分失败
}

// preparedEntry 保存预检后的编码值和一次采样的 TTL，分批及重试时复用。
// 容器由 Store 复制；原生 []byte 成员仍引用调用方缓冲区，提交完成前不能修改。
type preparedEntry struct {
	key         string         // 已去除两端空白并完成 hash tag 校验
	typ         CacheType      // 决定编码形状和集合 Lua 分支
	ttl         time.Duration  // 已含抖动；0 表示持久化，重试仍使用此时长
	lockTTL     time.Duration  // 正值时在受保护写入内续租，独立于业务值 TTL
	overwrite   bool           // false 仅支持 Hash、Set、ZSet 增量写入
	stringValue string         // String 使用；nil 输入编码为空字符串
	mapValues   map[string]any // Hash 使用；不修改调用方 map
	values      []any          // 保留 List 顺序及输入重复项，Set 去重交给 Redis
	zValues     []redis.Z      // 已检查有限分数；重复成员交给 Redis 覆盖
}

// ApplyMutation 按索引登记、业务写入、旧值删除的顺序提交；失败不回滚已完成步骤。
func (s *RedisStore) ApplyMutation(ctx context.Context, mutation StoreMutation) error {
	return s.applyMutation(ctx, mutation, 0)
}

// applyMutation 可在单锁、单条业务写入内续租。索引登记、空写和多锁提交不使用此路径。
func (s *RedisStore) applyMutation(ctx context.Context, mutation StoreMutation, renewTTL time.Duration) error {
	if err := s.validate(); err != nil {
		return errors.Tag(err)
	}
	deleteKeys := cleanRedisKeys(mutation.DeleteKeys)
	prepared, err := s.prepareWriteEntries(mutation.WriteEntries)
	if err != nil {
		return errors.Tag(err)
	}
	if err := validateMutation(deleteKeys, prepared); err != nil {
		return errors.Tag(err)
	}
	guards, err := cleanLockGuards(mutation.Guards)
	if err != nil {
		return errors.Tag(err)
	}
	if len(guards) > 0 && len(prepared) > 1 {
		return errors.Wrapf(ErrInvalidConfig, "带锁缓存变更最多写入一条Entry")
	}
	if renewTTL > 0 && (len(guards) != 1 || len(prepared) != 1 || len(mutation.AddIndex) != 0) {
		return errors.Wrapf(ErrInvalidConfig, "随提交续期仅允许单锁单条业务写入")
	}
	// 多项登记须在首次写入前排除后项错误。单项由登记入口校验一次即可。
	if len(mutation.AddIndex) > 1 {
		for _, index := range mutation.AddIndex {
			if err := s.validatePrefixIndexMutation(index.IndexKey, index.TTL, guards, index.Keys); err != nil {
				return errors.Tag(err)
			}
		}
	}
	// 先登记形成安全超集，后续业务写删失败也不会让索引漏掉已写 key。
	for _, indexMutation := range mutation.AddIndex {
		if err := s.addPrefixIndexKeysGuarded(ctx, indexMutation.IndexKey, indexMutation.TTL, guards, indexMutation.Keys...); err != nil {
			return errors.Tag(err)
		}
	}
	if len(guards) > 0 {
		if len(prepared) == 0 && len(deleteKeys) == 0 {
			return nil
		}
		// 带锁业务写删共用 Lua 边界，owner 验证与副作用之间不能插入换锁。
		var entry *preparedEntry
		if len(prepared) == 1 {
			entry = &prepared[0]
			entry.lockTTL = renewTTL
		}
		_, err := s.runGuardedMutation(ctx, s.client, guards, entry, deleteKeys)
		return errors.Tag(err)
	}
	if err := s.writePreparedEntries(ctx, prepared); err != nil {
		return errors.Tag(err)
	}
	if _, err := s.unlinkKeys(ctx, s.client, deleteKeys); err != nil {
		return errors.Tag(err)
	}
	return nil
}

// validateMutation 拒绝同 key 同时写入和删除，防止新值随旧数据清理。
func validateMutation(deleteKeys []string, entries []preparedEntry) error {
	// 只有同时写入和删除时才可能发生冲突，纯写批次无需构建 key 集合。
	if len(deleteKeys) == 0 || len(entries) == 0 {
		return nil
	}
	writeKeys := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		writeKeys[entry.key] = struct{}{}
	}
	for _, key := range deleteKeys {
		if _, exists := writeKeys[key]; exists {
			return errors.Wrapf(ErrInvalidConfig, "故障安全变更不能同时删除和写入key[%s]", key)
		}
	}
	return nil
}

// ReplaceWithMarker 在同一 Lua 中验证全部 owner、写 marker 并删除旧缓存；失锁不提交。
func (s *RedisStore) ReplaceWithMarker(ctx context.Context, guards []LockGuard, marker Entry, deleteKeys ...string) error {
	return s.writeMarker(ctx, guards, marker, "", uniqueSortedKeys(cleanRedisKeys(deleteKeys)))
}

// writeMarker 在提交脚本中校验 owner。requiredKey 只用于正向读穿，过期时跳过发布。
func (s *RedisStore) writeMarker(ctx context.Context, guards []LockGuard, marker Entry, requiredKey string, deleteKeys []string) error {
	if err := s.validate(); err != nil {
		return errors.Tag(err)
	}
	if marker.Type != TypeString {
		return errors.Errorf("缓存marker必须是String类型")
	}
	prepared, err := s.prepareWriteEntry(marker)
	if err != nil {
		return errors.Tag(err)
	}
	guards, err = cleanLockGuards(guards)
	if err != nil {
		return errors.Tag(err)
	}
	if len(guards) == 0 {
		return errors.Errorf("缓存marker提交缺少锁guard")
	}
	keys := append(guardKeys(guards, 2+len(deleteKeys)), prepared.key)
	keys = append(keys, deleteKeys...)
	args := append(guardArgs(guards, 3), prepared.stringValue, ttlMilliseconds(prepared.ttl))
	if requiredKey != "" {
		keys = append(keys, requiredKey)
		args = append(args, "if_exists")
	}
	if err := s.validateGuardedKeys(keys, len(guards)); err != nil {
		return errors.Tag(err)
	}
	for _, key := range deleteKeys {
		if key == prepared.key {
			return errors.Errorf("缓存marker不能同时被删除")
		}
	}
	if _, err := replaceWithMarkerScript.Run(ctx, s.client, keys, args...).Int64(); err != nil {
		return errors.Tag(normalizeLockGuardError(err))
	}
	return nil
}

// prepareWriteEntries 在业务写删前完成所有 Entry 的编码和预检，避免后项无效时先写入前项。
func (s *RedisStore) prepareWriteEntries(entries []Entry) ([]preparedEntry, error) {
	prepared := make([]preparedEntry, 0, len(entries))
	for _, entry := range entries {
		item, err := s.prepareWriteEntry(entry)
		if err != nil {
			return nil, errors.Tag(err)
		}
		prepared = append(prepared, item)
	}
	return prepared, nil
}

// prepareWriteEntry 生成自有写入计划，失败时不提交 Redis 命令。
func (s *RedisStore) prepareWriteEntry(entry Entry) (preparedEntry, error) {
	entry.Key = strings.TrimSpace(entry.Key)
	if entry.Key == "" {
		return preparedEntry{}, errors.Errorf("Redis缓存key不能为空")
	}
	if err := validateRedisClusterHashTagKey(entry.Key); err != nil {
		return preparedEntry{}, errors.Tag(err)
	}
	if err := validateEntryTTL(entry, s.defaultJitterRatio); err != nil {
		return preparedEntry{}, errors.Tag(err)
	}
	// TTL 抖动只采样一次，分批和重试复用同一时长。
	prepared := preparedEntry{
		key:       entry.Key,
		typ:       entry.Type,
		ttl:       jitterDurationWithDefault(entry.TTL, entry.Jitter, s.defaultJitterRatio),
		overwrite: entry.Overwrite == nil || *entry.Overwrite, // 仅显式 false 启用增量写
	}
	if (prepared.typ == TypeString || prepared.typ == TypeList) && !prepared.overwrite {
		return preparedEntry{}, errors.Wrapf(ErrInvalidConfig, "缓存key[%s]的类型[%s]不支持增量写入", entry.Key, entry.Type)
	}
	// 编码与复制前先检查输入数量，超限请求不能产生完整结果分配。
	if count, ok := rawCollectionInputCount(entry.Type, entry.Value); ok {
		if err := s.ensureCollectionWriteCount(entry.Key, entry.Type, count); err != nil {
			return preparedEntry{}, errors.Tag(err)
		}
	}
	// 各集合只负责填充对应容器；任一成员编码失败都丢弃整个预检结果。
	var err error
	switch entry.Type {
	case TypeString:
		value, err := s.encodeString(entry.Value)
		prepared.stringValue = value
		return prepared, errors.Tag(err)
	case TypeHash:
		prepared.mapValues, err = s.normalizeMap(entry.Value)
	case TypeList, TypeSet:
		prepared.values, err = s.normalizeSlice(entry.Value)
	case TypeZSet:
		prepared.zValues, err = s.normalizeZSet(entry.Value)
	default:
		return preparedEntry{}, errors.Errorf("不支持的Redis缓存类型: %s", entry.Type)
	}
	if err != nil {
		return preparedEntry{}, errors.Tag(err)
	}
	return prepared, nil
}

// rawCollectionInputCount 在复制和编码前取容器长度；false 表示交由规范化步骤报告类型错误。
func rawCollectionInputCount(typ CacheType, value any) (int, bool) {
	if value == nil {
		return 0, true
	}
	switch typ {
	case TypeHash:
		input := reflect.ValueOf(value)
		if input.Kind() == reflect.Map {
			return input.Len(), true
		}
	case TypeList, TypeSet:
		input := reflect.ValueOf(value)
		if input.Kind() == reflect.Slice || input.Kind() == reflect.Array {
			return input.Len(), true
		}
	case TypeZSet:
		switch input := value.(type) {
		case []ZMember:
			return len(input), true
		case map[string]float64:
			return len(input), true
		}
	}
	return 0, false
}

// ensureCollectionWriteCount 按输入数量检查单 Entry 上限，Set/ZSet 尚未在 Redis 去重。
func (s *RedisStore) ensureCollectionWriteCount(key string, typ CacheType, count int) error {
	if s.maxCollectionWriteCount <= 0 || !isCollectionType(typ) {
		return nil
	}
	if count > s.maxCollectionWriteCount {
		return errors.Wrapf(ErrCollectionTooLarge, "缓存key[%s]集合成员数[%d]超过写入上限[%d]", key, count, s.maxCollectionWriteCount)
	}
	return nil
}

// writePreparedEntries 每批最多提交 256 条；任一批失败均不回滚已成功的命令。
func (s *RedisStore) writePreparedEntries(ctx context.Context, entries []preparedEntry) error {
	if len(entries) == 0 {
		return nil
	}
	// 只有整次调用全为覆盖写才重放失败批次；重试复用编码值和 TTL 时长，但会重置到期时间。
	retries := s.pipelineRetries
	for i := range entries {
		if !entries[i].overwrite {
			retries = 0
			break
		}
	}
	const chunkSize = defaultWriteBatchChunkSize
	for start := 0; start < len(entries); start += chunkSize {
		end := min(start+chunkSize, len(entries))
		var finalCmds []pipelineCmd
		err := execPipelineWithRetry(ctx, retries, func() error {
			pipe := s.client.Pipeline()
			cmds := make([]pipelineCmd, 0, end-start)
			for _, entry := range entries[start:end] {
				s.enqueuePreparedWrite(ctx, pipe, entry, &cmds)
			}
			finalCmds = cmds
			return execAndCheckPipeline(ctx, pipe, cmds)
		})
		if err != nil {
			return errors.Tag(&PipelineExecError{
				Operation:  "write_batch",
				FailedKeys: failedPipelineKeys(finalCmds),
				Cause:      err,
			})
		}
	}
	return nil
}

// enqueuePreparedWrite 仅构造命令，不再次编码或执行；集合写入与 TTL 变更由同一 Lua 完成。
func (s *RedisStore) enqueuePreparedWrite(ctx context.Context, pipe redis.Pipeliner, entry preparedEntry, cmds *[]pipelineCmd) {
	if entry.typ == TypeString {
		cmd := pipe.Set(ctx, entry.key, entry.stringValue, entry.ttl)
		*cmds = append(*cmds, pipelineCmd{key: entry.key, cmd: cmd})
		return
	}
	valueCount := len(entry.values)
	switch entry.typ {
	case TypeHash:
		valueCount = len(entry.mapValues) * 2
	case TypeZSet:
		valueCount = len(entry.zValues) * 2
	}
	// 类型与 TTL 占两个参数；字段和成员直接写入最终缓冲区，避免先展平再完整复制。
	args := make([]any, 0, valueCount+2)
	args = append(args, string(entry.typ), ttlMilliseconds(entry.ttl))
	switch entry.typ {
	case TypeHash:
		for field, value := range entry.mapValues {
			args = append(args, field, value)
		}
	case TypeZSet:
		for _, value := range entry.zValues {
			args = append(args, value.Score, value.Member)
		}
	default:
		args = append(args, entry.values...)
	}
	var cmd *redis.Cmd
	if entry.overwrite {
		// Lua 在同槽临时 key 完成构建后替换旧值，失败时保留原集合。
		temporaryKey := collectionReplaceTempKey(entry.key)
		cmd = pipe.Eval(ctx, replaceCollectionScript, []string{entry.key, temporaryKey}, args...)
	} else {
		// 空增量也执行 TTL 分支；TTL=0 必须 PERSIST，不能当作无操作跳过。
		cmd = pipe.Eval(ctx, mutateCollectionScript, []string{entry.key}, args...)
	}
	*cmds = append(*cmds, pipelineCmd{key: entry.key, cmd: cmd})
}

// collectionReplaceTempKey 生成与目标同槽且低碰撞的集合替换临时 key。
func collectionReplaceTempKey(key string) string {
	var token uint64
	if err := binary.Read(rand.Reader, binary.LittleEndian, &token); err != nil {
		token = uint64(time.Now().UnixNano()) ^ collectionReplaceSeq.Add(1)
	}
	return tablecacheMetaKey(fmt.Sprintf("replace:%016x", token), key)
}

// unlinkKeys 用单 key UNLINK 支持跨槽删除，只重试失败或状态未知的命令。
// 返回已确认的删除数；响应丢失后已删除的 key 无法从重试结果补计。
func (s *RedisStore) unlinkKeys(ctx context.Context, client redis.UniversalClient, keys []string) (int64, error) {
	if client == nil {
		return 0, errors.Errorf("Redis客户端未初始化")
	}
	// 限制单批命令数；重试只保留未确认的 key，已确认删除数不重复累计。
	chunkSize := s.unlinkChunkSize
	if chunkSize <= 0 {
		chunkSize = defaultUnlinkChunkSize
	}
	var deleted int64
	for start := 0; start < len(keys); start += chunkSize {
		end := min(start+chunkSize, len(keys))
		pending := slices.Clone(keys[start:end])
		retries := min(max(s.pipelineRetries, 0), maxPipelineRetries)
		for attempt := 0; ; attempt++ {
			if attempt > 0 {
				if err := waitWithContext(ctx, pipelineRetryDelay(attempt)); err != nil {
					return deleted, errors.Tag(err)
				}
			}
			pipe := client.Pipeline()
			cmds := make([]*redis.IntCmd, 0, len(pending))
			for _, key := range pending {
				cmds = append(cmds, pipe.Unlink(ctx, key))
			}
			_, execErr := pipe.Exec(ctx)
			// pending 是本批的独占副本，未确认项只会写回原位置或更早的位置。
			next := pending[:0]
			var causes []error
			for index, cmd := range cmds {
				count, cmdErr := cmd.Result()
				if cmdErr != nil {
					// 只保留末轮未确认的错误。整批故障常被复制给所有命令，只需记录一次。
					if attempt == retries && !errors.Is(execErr, cmdErr) {
						causes = append(causes, cmdErr)
					}
				} else if execErr == nil || count != 0 {
					deleted += count
					continue
				}
				// Exec 失败时，零回执也要重试，但不能用整批错误覆盖单命令错误。
				next = append(next, pending[index])
			}
			if len(next) == 0 {
				break
			}
			if attempt < retries {
				pending = next
				continue
			}
			// 各命令可能有不同的失败原因，调用方可逐一用 errors.Is 识别。
			cause := execErr
			if len(causes) > 0 {
				cause = errors.Join(append(causes, execErr)...)
			}
			return deleted, errors.Tag(&PipelineExecError{
				Operation:  "unlink_keys",
				FailedKeys: uniqueSortedKeys(next),
				Cause:      cause,
			})
		}
	}
	return deleted, nil
}

// execAndCheckPipeline 执行 Pipeline 并检查每条命令错误，避免 Exec 返回 nil 但单命令失败被遗漏。
func execAndCheckPipeline(ctx context.Context, pipe redis.Pipeliner, cmds []pipelineCmd) error {
	if _, err := pipe.Exec(ctx); err != nil {
		return errors.Tag(err)
	}
	for _, cmd := range cmds {
		if err := cmd.cmd.Err(); err != nil {
			return errors.Tag(err)
		}
	}
	return nil
}

// failedPipelineKeys 仅收集命令明确报错的 key；不会推断 Exec 失败时其它命令是否已生效。
func failedPipelineKeys(cmds []pipelineCmd) []string {
	failed := make([]string, 0, 8)
	for _, cmd := range cmds {
		if cmd.cmd.Err() != nil {
			failed = append(failed, cmd.key)
		}
	}
	return uniqueSortedKeys(failed)
}

// execPipelineWithRetry 按次数重试所有执行错误；调用方负责保证重放安全，取消可打断退避。
func execPipelineWithRetry(ctx context.Context, retries int, exec func() error) error {
	retries = min(max(retries, 0), maxPipelineRetries)
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			if err := waitWithContext(ctx, pipelineRetryDelay(attempt)); err != nil {
				return errors.Tag(err)
			}
		}
		err := exec()
		if err == nil || attempt >= retries {
			return errors.Tag(err)
		}
	}
}

// pipelineRetryDelay 从 10ms 指数退避，最高 80ms；attempt 从 1 计数。
func pipelineRetryDelay(attempt int) time.Duration {
	delay := 10 * time.Millisecond
	for i := 1; i < attempt; i++ {
		delay *= 2
		if delay >= 80*time.Millisecond {
			return 80 * time.Millisecond
		}
	}
	return delay
}

// encodeString 将 nil 记为空串，原样保留字符串和字节内容；其它类型使用配置的编码器。
func (s *RedisStore) encodeString(value any) (string, error) {
	if value == nil {
		return "", nil
	}
	switch typed := value.(type) {
	case string:
		return typed, nil
	case []byte:
		return string(typed), nil
	default:
		return s.encoder(typed)
	}
}

// normalizeMap 复制字符串 key 的 map 并编码成员；nil 视为空 Hash，不改写输入 map。
func (s *RedisStore) normalizeMap(value any) (map[string]any, error) {
	if value == nil {
		return map[string]any{}, nil
	}
	switch typed := value.(type) {
	case map[string]any:
		return s.encodeMapValues(typed)
	case map[string]string:
		result := make(map[string]any, len(typed))
		for key, item := range typed {
			result[key] = item
		}
		return result, nil
	}
	refValue := reflect.ValueOf(value)
	if refValue.Kind() != reflect.Map {
		return nil, errors.Errorf("Hash缓存值必须是map结构")
	}
	if refValue.Type().Key().Kind() != reflect.String {
		return nil, errors.Errorf("Hash缓存值必须使用字符串类型的map key")
	}
	result := make(map[string]any, refValue.Len())
	// 逐项编码，避免为全量字段额外保留反射 key 切片。
	iterator := refValue.MapRange()
	for iterator.Next() {
		item, err := s.encodeRedisValue(iterator.Value().Interface())
		if err != nil {
			return nil, errors.Tag(err)
		}
		result[iterator.Key().String()] = item
	}
	return result, nil
}

// encodeMapValues 写入新 map，避免编码结果覆盖调用方的原始成员。
func (s *RedisStore) encodeMapValues(value map[string]any) (map[string]any, error) {
	result := make(map[string]any, len(value))
	for field, item := range value {
		encoded, err := s.encodeRedisValue(item)
		if err != nil {
			return nil, errors.Tag(err)
		}
		result[field] = encoded
	}
	return result, nil
}

// normalizeSlice 复制数组或切片并保留顺序、重复项；nil 视为空集合。
func (s *RedisStore) normalizeSlice(value any) ([]any, error) {
	if value == nil {
		return []any{}, nil
	}
	switch typed := value.(type) {
	case []any:
		return s.encodeSliceValues(typed)
	case []string:
		result := make([]any, 0, len(typed))
		for _, item := range typed {
			result = append(result, item)
		}
		return result, nil
	case []int:
		result := make([]any, 0, len(typed))
		for _, item := range typed {
			result = append(result, item)
		}
		return result, nil
	}
	refValue := reflect.ValueOf(value)
	if refValue.Kind() != reflect.Slice && refValue.Kind() != reflect.Array {
		return nil, errors.Errorf("List/Set缓存值必须是数组或切片")
	}
	result := make([]any, 0, refValue.Len())
	for i := 0; i < refValue.Len(); i++ {
		item, err := s.encodeRedisValue(refValue.Index(i).Interface())
		if err != nil {
			return nil, errors.Tag(err)
		}
		result = append(result, item)
	}
	return result, nil
}

// encodeSliceValues 将编码结果写入新切片，不覆盖输入元素；字节成员仍共享缓冲区。
func (s *RedisStore) encodeSliceValues(value []any) ([]any, error) {
	result := make([]any, 0, len(value))
	for _, item := range value {
		encoded, err := s.encodeRedisValue(item)
		if err != nil {
			return nil, errors.Tag(err)
		}
		result = append(result, encoded)
	}
	return result, nil
}

// normalizeZSet 接受 []ZMember 或 map[string]float64，拒绝非有限分数；nil 视为空集合。
func (s *RedisStore) normalizeZSet(value any) ([]redis.Z, error) {
	if value == nil {
		return []redis.Z{}, nil
	}
	switch typed := value.(type) {
	case []ZMember:
		result := make([]redis.Z, 0, len(typed))
		for _, item := range typed {
			if math.IsNaN(item.Score) || math.IsInf(item.Score, 0) {
				return nil, errors.Errorf("ZSet缓存score必须是有限数")
			}
			member, err := s.encodeRedisValue(item.Member)
			if err != nil {
				return nil, errors.Tag(err)
			}
			result = append(result, redis.Z{Score: item.Score, Member: member})
		}
		return result, nil
	case map[string]float64:
		result := make([]redis.Z, 0, len(typed))
		for member, score := range typed {
			if math.IsNaN(score) || math.IsInf(score, 0) {
				return nil, errors.Errorf("ZSet缓存score必须是有限数")
			}
			result = append(result, redis.Z{Score: score, Member: member})
		}
		return result, nil
	}
	return nil, errors.Errorf("ZSet缓存值必须是[]ZMember或map[string]float64")
}

// encodeRedisValue 仅编码 go-redis 不能直接写入的成员，保持原生标量的存储形状。
func (s *RedisStore) encodeRedisValue(value any) (any, error) {
	if value == nil {
		return "", nil
	}
	switch value.(type) {
	case string, []byte, int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64,
		float32, float64, bool:
		// []byte 仍引用调用方缓冲区，提交完成前调用方不得修改。
		return value, nil
	default:
		return s.encoder(value)
	}
}

// defaultEncoder 使用标准 JSON 序列化复杂缓存值。
func defaultEncoder(value any) (string, error) {
	body, err := json.Marshal(value)
	if err != nil {
		return "", errors.Tag(err)
	}
	return string(body), nil
}

// validateEntryTTL 拒绝负时长及抖动相加溢出；TTL=0 表示持久化，不允许显式抖动。
func validateEntryTTL(entry Entry, defaultRatio float64) error {
	if entry.TTL < 0 || entry.Jitter < 0 {
		return errors.Errorf("缓存TTL和Jitter不能为负数")
	}
	if entry.TTL == 0 && entry.Jitter > 0 {
		return errors.Errorf("永久缓存不能配置Jitter")
	}
	if entry.TTL == 0 {
		return nil
	}
	const maxDuration = time.Duration(1<<63 - 1)
	jitter := entry.Jitter
	if jitter == 0 && defaultRatio > 0 {
		if math.IsNaN(defaultRatio) || math.IsInf(defaultRatio, 0) {
			return errors.Errorf("默认TTL抖动比例必须是有限数")
		}
		jitterValue := float64(entry.TTL) * defaultRatio
		if jitterValue > float64(maxDuration-entry.TTL) {
			return errors.Errorf("缓存TTL与默认Jitter相加溢出")
		}
		jitter = time.Duration(jitterValue)
	}
	if jitter > maxDuration-entry.TTL {
		return errors.Errorf("缓存TTL与Jitter相加溢出")
	}
	return nil
}

// jitterDurationWithDefault 只增加 TTL，附加范围为 [0, jitter)；基础值非正时返回 0。
func jitterDurationWithDefault(base time.Duration, jitter time.Duration, defaultRatio float64) time.Duration {
	if base <= 0 {
		return 0
	}
	if jitter <= 0 {
		if defaultRatio <= 0 {
			return base
		}
		jitter = time.Duration(float64(base) * defaultRatio)
	}
	const maxDuration = time.Duration(1<<63 - 1)
	if jitter > maxDuration-base {
		jitter = maxDuration - base
	}
	if jitter <= 0 {
		return base
	}
	// #nosec G404 -- TTL 抖动只用于分散过期时间，不生成锁 owner 或其它安全凭据。
	return base + time.Duration(randv2.Int64N(int64(jitter)))
}

// ttlMilliseconds 截断不足 1ms 的尾数，但正数最小保留 1ms；非正数返回 0。
func ttlMilliseconds(ttl time.Duration) int64 {
	if ttl <= 0 {
		return 0
	}
	return max(1, ttl.Milliseconds())
}
