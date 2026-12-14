package tablecache

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"sync/atomic"
	"time"

	"github.com/Is999/go-utils/errors"
)

// acquireRefreshLock 竞争刷新锁。原生 RedisStore 可同时检查或清理主动刷新的完成标记。
func (m *Manager) acquireRefreshLock(ctx context.Context, key, resultKey string) (LockGuard, lockObservation, bool, error) {
	guard := LockGuard{Key: m.lockKey(key), Owner: newLockValue()}
	if store, ok := m.store.(*RedisStore); ok && resultKey != "" {
		locked, observed, err := store.acquireRefreshLock(ctx, guard.Key, guard.Owner, m.lockTTL, resultKey)
		return guard, observed, locked, errors.Tag(err)
	}
	locked, owner, err := m.store.AcquireRefreshLock(ctx, guard.Key, guard.Owner, m.lockTTL)
	return guard, lockObservation{owner: owner}, locked, errors.Tag(err)
}

// withExclusiveRefreshLock 在刷新锁域内执行互斥操作。回调仅在提交已原子释放锁时返回 true。
func (m *Manager) withExclusiveRefreshLock(ctx context.Context, target Target, key string, onWait func(), run func(lockCtx context.Context, guard LockGuard) (released bool, err error)) (retErr error) {
	_, waitTimes := m.waitPolicy(target)
	for i := range waitTimes {
		guard, _, locked, err := m.acquireRefreshLock(ctx, key, "")
		if err != nil {
			return errors.Tag(err)
		}
		if locked {
			lockCtx, cancelCause := context.WithCancelCause(ctx)
			defer cancelCause(nil)
			stopRenew := m.startLockRenew(lockCtx, guard.Key, guard.Owner, cancelCause)
			var released bool
			defer func() {
				if !released {
					retErr = preserveRefreshLockCause(lockCtx, retErr)
				}
				m.releaseRefreshLock(ctx, guard, stopRenew, released)
			}()
			released, retErr = run(lockCtx, guard)
			return errors.Tag(retErr)
		}
		// 只在第一次竞争时记录等待，最后一次失败后不再退避。
		if i == 0 && onWait != nil {
			onWait()
		}
		if i+1 >= waitTimes {
			break
		}
		if err := waitWithContext(ctx, m.waitDelay(target, i)); err != nil {
			return errors.Tag(err)
		}
	}
	m.recordWaitTimeout(ctx, target.Index)
	return errors.Wrapf(ErrWaitRebuildTimeout, "缓存锁[%s]等待互斥删除超时", key)
}

// withPrefixCommitLock 串行化前缀代际检查、业务和完成标记的索引提交；Loader 在锁外保留成员回源并发。
func (m *Manager) withPrefixCommitLock(ctx context.Context, target Target, recordWait bool, run func(commitCtx context.Context, guard LockGuard) error) error {
	if !m.allowsPrefixMutation(target) {
		return run(ctx, LockGuard{})
	}
	if !hasRedisClusterHashTag(target.Key) {
		if validator, ok := m.store.(PrefixMutationValidator); ok {
			if err := validator.ValidatePrefixMutation(ctx, target.Key); err != nil {
				if errors.Is(err, ErrDistributedPrefixHashTagRequired) {
					return run(ctx, LockGuard{})
				}
				return errors.Tag(err)
			}
		}
	}
	var onWait func()
	if recordWait {
		onWait = func() {
			m.recordPrefixWait(ctx, target.Index)
			if m.logger != nil {
				message := m.eventMessage("prefix_wait", target.Index, target.Key, "prefix", target.Key)
				m.logger.Infof("%s", message)
			}
		}
	}
	return m.withExclusiveRefreshLock(ctx, target, m.prefixCommitLockName(target), onWait, func(commitCtx context.Context, guard LockGuard) (bool, error) {
		// 关闭索引的写入无法完整登记，须先撤销其它实例可能复用的旧可信标记。
		if !m.prefixKeyIndex {
			if err := m.store.ApplyMutation(commitCtx, StoreMutation{Guards: []LockGuard{guard}, DeleteKeys: []string{m.prefixIndexReadyKey(target)}}); err != nil {
				return false, errors.Tag(err)
			}
		}
		return false, run(commitCtx, guard)
	})
}

// commitLockGuards 返回当前真实提交必须同时持有的锁 owner。
func commitLockGuards(refreshGuard LockGuard, commitGuard LockGuard) []LockGuard {
	guards := make([]LockGuard, 0, 2)
	if refreshGuard.Key != "" && refreshGuard.Owner != "" {
		guards = append(guards, refreshGuard)
	}
	if commitGuard.Key != "" && commitGuard.Owner != "" {
		guards = append(guards, commitGuard)
	}
	return guards
}

// lockFailure 标识本库在续期、提交前复核或 Lua 提交中确认的失锁。
type lockFailure struct {
	error // error 保留失锁哨兵及底层错误，供调用者按公开契约判断。
}

// Unwrap 保留失锁哨兵及 Redis 原始错误。
func (e *lockFailure) Unwrap() error { return e.error }

// refreshContextError 只保留续期产生的失锁诊断，调用方取消统一返回标准错误。
func refreshContextError(ctx context.Context) error {
	err := ctx.Err()
	if err == context.Canceled {
		if cause, ok := context.Cause(ctx).(*lockFailure); ok {
			return cause
		}
	}
	return err
}

// preserveRefreshLockCause 在清理上下文前补回因失锁触发的取消原因。
func preserveRefreshLockCause(ctx context.Context, err error) error {
	// 仅为取消补充被掩盖的失锁原因，保留其它执行结果。
	if !errors.Is(err, context.Canceled) || errors.Is(err, ErrRefreshLockLost) {
		return err
	}
	if cause := refreshContextError(ctx); errors.Is(cause, ErrRefreshLockLost) {
		return errors.Join(err, cause)
	}
	return err
}

// causedByContext 同时识别标准取消错误和 WithCancelCause 的原因，不把独立的存储错误归因于取消。
func causedByContext(ctx context.Context, err error) bool {
	done := ctx.Err()
	if done == nil || err == nil {
		return false
	}
	cause := context.Cause(ctx)
	// Store 可能原样返回携带失锁哨兵的上游原因。本轮独立确认的失锁即使
	// 与上游共享同一个公开哨兵，也不能归为单纯的调用方取消。
	var lost, inherited *lockFailure
	if errors.As(err, &lost) && (!errors.As(cause, &inherited) || lost != inherited) {
		return false
	}
	return onlyError(err, done, cause)
}

// ensureRefreshLockOwned 提前探测锁丢失；探测后的竞态仍由每次 Store 提交中的 guard 阻断。
func (m *Manager) ensureRefreshLockOwned(ctx context.Context, lockKey string, lockValue string) error {
	ok, err := m.store.RefreshLock(ctx, lockKey, lockValue, m.lockTTL)
	if err != nil {
		// 请求取消会中断校验。保留取消错误，由外层区分发起方退出、内部超时和续期失锁。
		if causedByContext(ctx, err) {
			return errors.Tag(refreshContextError(ctx))
		}
		return &lockFailure{errors.Wrapf(errors.Join(ErrRefreshLockLost, err), "缓存锁[%s]owner复核失败", lockKey)}
	}
	if !ok {
		return &lockFailure{errors.Wrapf(ErrRefreshLockLost, "缓存锁[%s]owner复核失败: owner_mismatch", lockKey)}
	}
	return nil
}

// releaseRefreshLock 停止续期。未随提交确认释放时，再用独立的 500ms 预算校验 owner 并放锁。
func (m *Manager) releaseRefreshLock(ctx context.Context, guard LockGuard, stopRenew func(bool), released bool) {
	stopRenew(released)
	if released {
		return
	}
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 500*time.Millisecond)
	defer cancel()
	ok, err := m.store.ReleaseLock(releaseCtx, guard.Key, guard.Owner)
	// 原生脚本按 owner 校验，可在单次传输先超时、独立预算仍有剩余时安全重试一次。
	// 不延长截止时间，也不重试其它 Store 的自定义副作用。
	if err != nil && releaseCtx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
		if store, native := m.store.(*RedisStore); native {
			ok, err = store.ReleaseLock(releaseCtx, guard.Key, guard.Owner)
		}
	}
	// 释放失败不撤销已提交的数据，也不能对可能已换主的锁直接 DEL。
	if m.logger != nil && (err != nil || !ok) {
		reason := "owner_mismatch"
		if err != nil {
			reason = "store_error"
			if errors.Is(err, context.DeadlineExceeded) {
				reason = "timeout"
			}
		}
		message := m.eventMessage("lock_release_failed", "", "", "lock_key", guard.Key, "reason", reason, "err", err)
		m.logger.Warnf("%s", message)
	}
}

// waitRebuilt 只接受最后观察到的 owner 的完成标记。成功返回观察时点，锁已释放且无匹配标记时返回零值以重新抢锁。
func (m *Manager) waitRebuilt(ctx context.Context, params *LoadParams, resultKey string, options *refreshOptions, observedOwner string, observedAt time.Time) (time.Time, error) {
	target, key := params.Target, params.Key
	initialResult := options.observedResult
	step, waitTimes := m.waitPolicy(target)
	lockKey := m.lockKey(key)
	lastOwner := observedOwner
	fast := !options.missTriggered && !m.waitConfigured && step == defaultWaitStepMin
	// 首次读取返回前就可能有新请求加入，须先登记。读穿和显式等待不增加任何读操作。
	var joined chan struct{}
	if fast && options.flightKey != "" {
		joined = make(chan struct{})
		m.remoteWaiters.Store(options.flightKey, joined)
		defer m.remoteWaiters.Delete(options.flightKey)
	}
	var steps [3]time.Duration
	var pauses []time.Duration
	for attempt := 0; ; {
		// 取发起读取前的时间，不能把网络返回期间才加入的请求当作已观察到持锁。
		pollStarted := time.Now()
		lock, result, err := m.readRefreshOwners(ctx, lockKey, resultKey)
		if err != nil {
			return time.Time{}, errors.Tag(err)
		}
		rotated := lock.found && lock.text != lastOwner
		if lock.found {
			lastOwner, observedAt = lock.text, pollStarted
		}
		// 放锁后只接受最后观察到的非空 owner，排除初读已见的代际。
		matched := result.found && result.text == lastOwner && (lock.found || lastOwner != "")
		if matched && (initialResult == "" || result.text != initialResult) {
			if !options.missTriggered || options.sampledResult {
				return observedAt, nil
			}
			// 未采样的读穿必须仍能读到值或占位。若已过期，等待放锁后重新竞争，
			// 后续轮询跳过这个 owner，避免在持锁期间反复读取业务数据。
			value, err := m.lookup(ctx, params, nil, false)
			if err != nil {
				return time.Time{}, errors.Tag(err)
			}
			if value.State != LookupStateMiss {
				return observedAt, nil
			}
			initialResult = result.text
		}
		if !lock.found {
			return time.Time{}, nil
		}
		if len(pauses) == 0 {
			if attempt+1 >= waitTimes {
				break
			}
			// 热点换锁后，新 owner 可能在长退避内完成又被替换。每个原间隔最多
			// 拆分一次，期间再次换锁也不重置预算，防止持续竞争导致无限轮询。
			pauses = appendRefreshWaitSteps(steps[:0], m.waitDelay(target, attempt), fast && (attempt == 0 || rotated))
			attempt++
		}
		if joined != nil {
			lastOwner, observedAt = m.observeJoinedRefresh(ctx, lockKey, lastOwner, observedAt, pauses[0], joined)
			joined = nil
			if err := ctx.Err(); err != nil {
				return time.Time{}, errors.Tag(err)
			}
		} else if err := waitWithContext(ctx, pauses[0]); err != nil {
			return time.Time{}, errors.Tag(err)
		}
		pauses = pauses[1:]
	}
	m.recordWaitTimeout(ctx, target.Index)
	return time.Time{}, errors.Wrapf(ErrWaitRebuildTimeout, "缓存key[%s]等待重建超时", key)
}

// observeJoinedRefresh 在首次退避中为新加入者补一次持锁证据。只读锁，不提前消费完成标记，
// 不重置原定时器。若锁已释放或补查失败，保留原观察边界，后到者仍须重新竞争。
func (m *Manager) observeJoinedRefresh(ctx context.Context, lockKey, owner string, observedAt time.Time, delay time.Duration, joined <-chan struct{}) (string, time.Time) {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return owner, observedAt
		case <-timer.C:
			return owner, observedAt
		case <-joined:
			joined = nil
			start := time.Now()
			if current, ok, err := m.readStringValue(ctx, lockKey); err == nil && ok {
				owner, observedAt = current, start
			}
		}
	}
}

// appendRefreshWaitSteps 保留一次快速复查，第二次随退避间隔错开，减少轮询与周期性换锁同步的机会。
func appendRefreshWaitSteps(dst []time.Duration, delay time.Duration, split bool) []time.Duration {
	if !split {
		return append(dst, delay)
	}
	const first = 5 * time.Millisecond
	second := max(20*time.Millisecond, delay/3)
	return append(dst, first, second-first, delay-second)
}

// readRefreshOwners 只对原生 RedisStore 合并同槽的锁和完成标记读取，装饰器仍使用公开 Read。
func (m *Manager) readRefreshOwners(ctx context.Context, lockKey, resultKey string) (stringRead, stringRead, error) {
	if store, ok := m.store.(*RedisStore); ok && resultKey != "" {
		return store.readStringPair(ctx, lockKey, resultKey)
	}
	lock, held, err := m.readStringValue(ctx, lockKey)
	if err != nil || resultKey == "" {
		return stringRead{lock, held}, stringRead{}, err
	}
	owner, ready, err := m.readStringValue(ctx, resultKey)
	return stringRead{lock, held}, stringRead{owner, ready}, err
}

// readStringValue 读取 String 类型内部元信息，返回值、存在状态和错误，供锁等待逻辑做 owner 级判定。
func (m *Manager) readStringValue(ctx context.Context, key string) (string, bool, error) {
	value, err := m.store.Read(ctx, key, TypeString)
	if errors.Is(err, ErrCacheMiss) {
		return "", false, nil
	}
	if err != nil {
		return "", false, errors.Tag(err)
	}
	text, ok := value.(string)
	if !ok {
		return "", false, errors.Errorf("缓存key[%s]不是String类型元信息", key)
	}
	return text, true, nil
}

// startLockRenew 在续期失败时立即取消刷新。持锁方停止续期时说明是否已经随提交释放锁。
func (m *Manager) startLockRenew(ctx context.Context, key string, value string, onLockLost context.CancelCauseFunc) func(released bool) {
	if m.lockTTL <= 0 {
		return func(bool) {}
	}
	interval := m.lockRenew
	if interval <= 0 {
		interval = m.lockTTL / 3
	}
	if interval < minLockRenewInterval {
		interval = minLockRenewInterval
	}
	done := make(chan struct{})
	var mismatch atomic.Bool
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-done:
				return
			case <-ticker.C:
				ok, err := m.store.RefreshLock(ctx, key, value, m.lockTTL)
				if err != nil {
					if m.logger != nil {
						message := m.eventMessage("lock_renew_failed", "", "", "lock_key", key, "err", err)
						m.logger.Warnf("%s", message)
					}
					onLockLost(&lockFailure{errors.Wrapf(errors.Join(ErrRefreshLockLost, err), "缓存锁[%s]续期失败", key)})
					return
				}
				if !ok {
					// 提交脚本可能已经放锁但回包仍在途。取消不能等，告警需等提交结果确定。
					mismatch.Store(true)
					onLockLost(&lockFailure{errors.Wrapf(ErrRefreshLockLost, "缓存锁[%s]续期失败: owner_mismatch", key)})
					return
				}
			}
		}
	}()
	return func(released bool) {
		close(done)
		if !released && m.logger != nil && mismatch.Load() {
			message := m.eventMessage("lock_renew_failed", "", "", "lock_key", key, "owner_mismatch", true)
			m.logger.Warnf("%s", message)
		}
	}
}

// prefixCommitLockName 返回前缀变更的短提交锁域，Loader 不持有该锁。
func (m *Manager) prefixCommitLockName(target Target) string {
	return tablecacheMetaKey("rebuild:commit_scope", target.Key)
}

// newLockValue 生成锁持有者标识，用于释放锁时确认只删除自己的锁。
func newLockValue() string {
	var buf [16]byte
	// Go 1.24+ 保证填满缓冲区；弱随机降级会破坏跨进程 owner 唯一性。
	rand.Read(buf[:])
	return hex.EncodeToString(buf[:])
}

// waitPolicy 返回初始间隔和检查次数，次数包含首次立即检查及最后一次不休眠的检查。
func (m *Manager) waitPolicy(target Target) (time.Duration, int) {
	if m.waitConfigured && m.waitStep > 0 && m.waitTimes > 0 {
		return m.waitStep, m.waitTimes
	}
	total := m.defaultWaitTimeout(target)
	step := defaultWaitStepMin
	if total < step {
		step = total
	}
	// 只计算有限个指数阶段，剩余固定上限阶段用ceil公式收敛，避免超大Duration循环或溢出。
	times := 0
	waited := time.Duration(0)
	delay := step
	for delay < defaultWaitStepMax && waited < total {
		waited += delay
		times++
		delay *= 2
		if delay > defaultWaitStepMax {
			delay = defaultWaitStepMax
		}
	}
	if waited < total {
		remaining := total - waited
		steps := remaining / defaultWaitStepMax
		if remaining%defaultWaitStepMax != 0 {
			steps++
		}
		maxInt := int(^uint(0) >> 1)
		if steps > time.Duration(maxInt-times) {
			return step, maxInt
		}
		times += int(steps)
	}
	return step, times + 1
}

// waitDelay 默认逐步退避，降低热点 key 的轮询压力。
func (m *Manager) waitDelay(target Target, attempt int) time.Duration {
	step, _ := m.waitPolicy(target)
	if step <= 0 {
		step = defaultWaitStepMin
	}
	// 显式 WithWait 保留调用方约定的固定步长。
	if m.waitConfigured {
		return step
	}
	delay := step
	for i := 0; i < attempt; i++ {
		if delay >= defaultWaitStepMax {
			return defaultWaitStepMax
		}
		delay *= 2
	}
	return min(delay, defaultWaitStepMax)
}

// defaultWaitTimeout 返回默认等待其它实例完成刷新的总时长。
func (m *Manager) defaultWaitTimeout(target Target) time.Duration {
	total := max(m.lockTTL, m.loaderTimeout(target.LoaderTimeout))
	if total <= 0 {
		total = time.Second
	}
	return total
}

// refreshOperationTimeout 限制一轮 flight 内的 owner 轮换和前缀代际重试；存活 waiter 重开 flight 时重新计时。
func (m *Manager) refreshOperationTimeout(target Target) time.Duration {
	base := m.defaultWaitTimeout(target)
	if m.waitConfigured && m.waitStep > 0 && m.waitTimes > 0 {
		configured := maxOperationTimeout
		if m.waitTimes <= int(maxOperationTimeout/m.waitStep) {
			configured = m.waitStep * time.Duration(m.waitTimes)
		}
		base = max(base, configured)
	}
	if base > maxOperationTimeout/refreshOperationBudgetMultiplier {
		return maxOperationTimeout
	}
	return base * refreshOperationBudgetMultiplier
}

// waitWithContext 用可取消定时器等待退避间隔，零或负间隔仍检查已经发生的取消。
func waitWithContext(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		select {
		case <-ctx.Done():
			return errors.Tag(ctx.Err())
		default:
			return nil
		}
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return errors.Tag(ctx.Err())
	case <-timer.C:
		return nil
	}
}
