package tablecache

import (
	"context"
	"strings"
	"time"

	"github.com/Is999/go-utils/errors"
	"github.com/redis/go-redis/v9"
)

// fieldsEmptyRegistryScript 按 Redis 时间判断组合有效期，并最多剪除 256 个过期成员。
var fieldsEmptyRegistryScript = redis.NewScript(fieldsEmptyRegistryLua)

// replaceFieldsWithEmptyScript 在同一 Lua 中验证 owner、删除字段并登记负缓存。
var replaceFieldsWithEmptyScript = redis.NewScript(replaceFieldsWithEmptyLua)

// deleteHashFieldsScript 删除指定字段时清空 registry，避免复用可能重叠的旧组合负缓存。
var deleteHashFieldsScript = redis.NewScript(deleteHashFieldsLua)

// DeleteHashFields 删除请求字段并撤销组合负缓存，保留其余 Hash 字段及 TTL。
func (s *RedisStore) DeleteHashFields(ctx context.Context, guards []LockGuard, key string, registryKey string, fields []string) error {
	if err := s.validate(); err != nil {
		return errors.Tag(err)
	}
	key = strings.TrimSpace(key)
	registryKey = strings.TrimSpace(registryKey)
	// 在自有切片内清理与排序，保留调用方字段顺序。
	fields = uniqueSortedKeys(cleanRedisKeys(fields))
	if key == "" || registryKey == "" || len(fields) == 0 {
		return errors.Errorf("Hash业务key、registry key和fields不能为空")
	}
	// Lua 会清空 registry，必须在删字段前拒绝业务 key 别名。
	if key == registryKey {
		return errors.Errorf("Hash业务key不能与registry key相同")
	}
	if int64(len(fields)) > s.collectionPageLimit() {
		return errors.Wrapf(ErrCollectionTooLarge, "Hash字段数量超过单次删除上限[%d]", s.collectionPageLimit())
	}
	guards, err := cleanLockGuards(guards)
	if err != nil {
		return errors.Tag(err)
	}
	if len(guards) == 0 {
		return errors.Errorf("Hash字段删除缺少锁guard")
	}
	if err := rejectGuardKeyOverlap(guards, key, registryKey); err != nil {
		return errors.Tag(err)
	}
	keys := make([]string, 0, len(guards)+2)
	args := make([]any, 0, len(guards)+len(fields)+1)
	args = append(args, len(guards))
	for _, guard := range guards {
		keys = append(keys, guard.Key)
		args = append(args, guard.Owner)
	}
	keys = append(keys, key, registryKey)
	for _, field := range fields {
		args = append(args, field)
	}
	if s.knownDistributedClient() {
		if err := validateSameRedisSlot(keys); err != nil {
			return errors.Tag(err)
		}
	}
	if _, err := deleteHashFieldsScript.Run(ctx, s.client, keys, args...).Int64(); err != nil {
		return errors.Tag(normalizeLockGuardError(err))
	}
	return nil
}

// ReplaceFieldsWithEmpty 以 fieldsID 登记组合负缓存，保留未请求字段及其 TTL。
func (s *RedisStore) ReplaceFieldsWithEmpty(ctx context.Context, guards []LockGuard, key string, registryKey string, fieldsID string, fields []string, ttl time.Duration) error {
	if err := s.validate(); err != nil {
		return errors.Tag(err)
	}
	key = strings.TrimSpace(key)
	registryKey = strings.TrimSpace(registryKey)
	fieldsID = strings.TrimSpace(fieldsID)
	// 在自有切片内清理与排序，保留调用方字段顺序。
	fields = uniqueSortedKeys(cleanRedisKeys(fields))
	if key == "" || registryKey == "" || fieldsID == "" || len(fields) == 0 {
		return errors.Errorf("字段空值业务key、registry key、fieldsID和fields不能为空")
	}
	// 两个 key 均不存在时，类型预检无法阻止 registry 把业务 key 建成 ZSet。
	if key == registryKey {
		return errors.Errorf("字段空值业务key不能与registry key相同")
	}
	// registry 使用毫秒到期点，拒绝精度不足的 TTL 后再附加抖动。
	if ttl < time.Millisecond {
		return errors.Errorf("字段空值TTL不能小于1ms")
	}
	ttl = jitterDurationWithDefault(ttl, 0, s.defaultJitterRatio)
	if int64(len(fields)) > s.collectionPageLimit() {
		return errors.Wrapf(ErrCollectionTooLarge, "Hash字段数量超过单次空值替换上限[%d]", s.collectionPageLimit())
	}
	guards, err := cleanLockGuards(guards)
	if err != nil {
		return errors.Tag(err)
	}
	if len(guards) == 0 {
		return errors.Errorf("字段空值提交缺少锁guard")
	}
	if err := rejectGuardKeyOverlap(guards, key, registryKey); err != nil {
		return errors.Tag(err)
	}
	keys := make([]string, 0, len(guards)+2)
	args := make([]any, 0, len(guards)+len(fields)+3)
	args = append(args, len(guards))
	for _, guard := range guards {
		keys = append(keys, guard.Key)
		args = append(args, guard.Owner)
	}
	keys = append(keys, key, registryKey)
	if s.knownDistributedClient() {
		if err := validateSameRedisSlot(keys); err != nil {
			return errors.Tag(err)
		}
	}
	args = append(args, fieldsID, ttlMilliseconds(ttl))
	for _, field := range fields {
		args = append(args, field)
	}
	if _, err := replaceFieldsWithEmptyScript.Run(ctx, s.client, keys, args...).Int64(); err != nil {
		return errors.Tag(normalizeLockGuardError(err))
	}
	return nil
}

// HasFieldsEmpty 按 Redis 时间判定负缓存，并清理过期组合；registry 随最晚到期组合失效。
func (s *RedisStore) HasFieldsEmpty(ctx context.Context, registryKey string, fieldsID string) (bool, error) {
	if err := s.validate(); err != nil {
		return false, errors.Tag(err)
	}
	registryKey = strings.TrimSpace(registryKey)
	fieldsID = strings.TrimSpace(fieldsID)
	if registryKey == "" || fieldsID == "" {
		return false, errors.Errorf("字段空值registry key和fieldsID不能为空")
	}
	result, err := fieldsEmptyRegistryScript.Run(ctx, s.client, []string{registryKey}, fieldsID).Int64()
	if err != nil {
		return false, errors.Tag(err)
	}
	return result == 1, nil
}
