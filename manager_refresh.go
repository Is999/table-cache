package tablecache

import (
	"context"
	"strings"
	"time"

	"github.com/Is999/go-utils/errors"
)

var (
	// errReuseNotShared 只在本地 flight 内传递，原请求可回读，等待者须重新核对复用依据。
	errReuseNotShared = errors.New("tablecache reuse evidence not shared")
	// errRefreshCallerDone 表示本轮因发起方退出而终止，仍活跃的等待者可以重新竞争。
	errRefreshCallerDone = errors.New("tablecache refresh caller done")
)

// refreshOptions 表示一次刷新执行过程中的内部控制项。
type refreshOptions struct {
	requested           bool   // requested 表示当前刷新不是 RefreshAll，可按目标配置提交空值 marker
	missTriggered       bool   // missTriggered 表示刷新前已发生 miss，拿锁后必须二次检查缓存
	lookupTarget        Target // lookupTarget 同时识别注册配置或本次覆盖允许的空占位，关闭写入不忽略已有占位
	observedResult      string // observedResult 是初次读取前看到的同语义完成 owner
	sampledResult       bool   // sampledResult 表示已执行初读代际采样，采样时可能没有完成标记
	resultCleared       bool   // resultCleared 表示抢锁已清理旧标记，且回包仍在本轮租约内
	observedResultReady bool   // observedResultReady 区分完成标记不存在与标记值为空
	flightKey           string // flightKey 标识本地合并组，在写入值前或发布完成状态后停止接收新请求
	flightToken         string // flightToken 非空时隔离本地 flight，并禁用跨实例完成标记共享
}

// RefreshAll 刷新全部允许批量重建的缓存目标。
func (m *Manager) RefreshAll(ctx context.Context) error {
	_, _, err := m.RefreshAllWithSummary(ctx)
	return errors.Tag(err)
}

// RefreshAllDetailed 刷新全部允许批量重建的缓存目标，并逐项返回执行结果。
func (m *Manager) RefreshAllDetailed(ctx context.Context) []RefreshBatchResult {
	results, _, _ := m.RefreshAllWithSummary(ctx)
	return results
}

// RefreshAllWithSummary 按注册顺序返回结果，单项失败仍继续执行其余允许批量重建的目标。
func (m *Manager) RefreshAllWithSummary(ctx context.Context) ([]RefreshBatchResult, RefreshBatchSummary, error) {
	// 批量执行仅需保存只读注册表的下标，避免为每个目标复制完整配置。
	positions := make([]int, 0, len(m.ordered))
	for i := range m.ordered {
		if !m.ordered[i].RefreshAll {
			continue
		}
		positions = append(positions, i)
	}
	results := make([]RefreshBatchResult, len(positions))
	waitCtx := m.rebuildContext(ctx, nil)
	runBatch(len(positions), m.refreshConcurrency(), func(index int) {
		target := m.ordered[positions[index]]
		results[index] = RefreshBatchResult{
			Key:   target.Key,
			Error: m.refreshWithSingleflight(waitCtx, target, target.Key, nil, refreshOptions{}),
		}
	})
	summary := SummarizeRefreshBatchResults(results)
	m.recordRefreshBatch(ctx, "all", summary)
	if m.logger != nil {
		message := m.refreshBatchMessage("refresh_all_done", summary)
		m.logger.Infof("%s", message)
	}
	if summary.HasError() {
		return results, summary, errors.Tag(&RefreshBatchError{Summary: summary})
	}
	return results, summary, nil
}

// RefreshByKey 根据 Redis key 刷新匹配的缓存目标。
func (m *Manager) RefreshByKey(ctx context.Context, key string, fields ...string) error {
	params, err := m.resolveForMutation(key, fields)
	if err != nil {
		return errors.Tag(err)
	}
	if err := m.validateFieldsRequest(params.Target, params.Key, params.Fields); err != nil {
		return errors.Tag(err)
	}
	return m.refreshWithSingleflight(m.rebuildContext(ctx, nil), params.Target, params.Key, params.Fields, refreshOptions{requested: true})
}

// RefreshByKeys 批量刷新多个缓存 key；同 key 会自动去重。
func (m *Manager) RefreshByKeys(ctx context.Context, keys []string) error {
	_, _, err := m.RefreshByKeysWithSummary(ctx, keys)
	return errors.Tag(err)
}

// RefreshByKeysDetailed 批量刷新多个缓存 key，并逐项返回执行结果。
func (m *Manager) RefreshByKeysDetailed(ctx context.Context, keys []string) []RefreshBatchResult {
	results, _, _ := m.RefreshByKeysWithSummary(ctx, keys)
	return results
}

// RefreshByKeysWithSummary 忽略空 key 并按首次出现顺序去重，逐项执行后汇总错误。
func (m *Manager) RefreshByKeysWithSummary(ctx context.Context, keys []string) ([]RefreshBatchResult, RefreshBatchSummary, error) {
	seen := make(map[string]struct{}, len(keys))
	results := make([]RefreshBatchResult, 0, len(keys))
	for _, key := range keys {
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		results = append(results, RefreshBatchResult{Key: key})
	}
	// 去重完成后切片不再增长，每个 worker 只回填自己负责的结果。
	runBatch(len(results), m.refreshConcurrency(), func(index int) {
		results[index].Error = m.RefreshByKey(ctx, results[index].Key)
	})
	summary := SummarizeRefreshBatchResults(results)
	m.recordRefreshBatch(ctx, "keys", summary)
	if m.logger != nil {
		message := m.refreshBatchMessage("refresh_batch_done", summary)
		m.logger.Infof("%s", message)
	}
	if summary.HasError() {
		return results, summary, errors.Tag(&RefreshBatchError{Summary: summary})
	}
	return results, summary, nil
}

// refreshWithSingleflight 合并同语义刷新，waiter 取消只退出自身等待，不终止 leader。
func (m *Manager) refreshWithSingleflight(waitCtx context.Context, target Target, key string, fields []string, options refreshOptions) error {
	// 主动刷新没有初读代际，等待外部 owner 时用本进程的单调时钟判断请求先后。
	var requestedAt time.Time
	if !options.missTriggered {
		requestedAt = time.Now()
	}
	options.flightKey = "refresh:" + m.refreshRequestName(key, fields, options)
	retriedReuse := false
	for {
		// waitCtx 已应用取消策略。批次仍逐项返回错误，但已取消项不再创建后台任务。
		if err := waitCtx.Err(); err != nil {
			return errors.Tag(err)
		}
		// 在加入前通知已等待远端的同组请求。若中途换组，新组仍会独立取证。
		if !options.missTriggered && !m.waitConfigured {
			if joined, ok := m.remoteWaiters.LoadAndDelete(options.flightKey); ok {
				close(joined.(chan struct{}))
			}
		}
		// 只有本轮执行回调的调用方是 leader。通过 result 通道收到结果后才读取该标识。
		leader := false
		result := m.group.DoChan(options.flightKey, func() (any, error) {
			leader = true
			sharedUntil, err := m.refreshTarget(waitCtx, target, key, fields, options)
			if sharedUntil.IsZero() {
				return nil, err
			}
			return sharedUntil, err
		})
		select {
		case <-waitCtx.Done():
			return errors.Tag(waitCtx.Err())
		case response := <-result:
			if response.Err == nil {
				// 远端放锁后可能已完成删除。晚于最后一次持锁证据的请求重新合并；
				// 原组已停止接收请求，下一轮观察必然晚于本次请求。
				if until, remote := response.Val.(time.Time); remote && requestedAt.After(until) {
					continue
				}
				return nil
			}
			switch {
			case errors.Is(response.Err, errReuseNotShared):
				// 发起者已核实过依据。等待者可能在删除后才加入，须使用自己的初读代际。
				if leader || retriedReuse {
					return nil
				}
				// 有结果时直接回读，避免争抢下一轮的锁或把旧空结果转发成新代际。
				checkCtx, cancel := context.WithTimeout(waitCtx, maxReadbackTimeout)
				params := LoadParams{Target: options.lookupTarget, Key: key, Fields: fields}
				resultKey := m.refreshResultKey(key, fields, options)
				_, ready, err := m.refreshEvidence(checkCtx, &params, resultKey, &options)
				cancel()
				if err != nil || ready {
					return errors.Tag(err)
				}
				retriedReuse = true
			case !errors.Is(response.Err, errRefreshCallerDone):
				// 只重试由本轮发起方取消的任务，保留 Loader 和存储层自身的超时。
				return errors.Tag(response.Err)
			}
		}
	}
}

// flightError 在释放锁和上报指标前判定错误来源，避免清理期间才发生的取消掩盖原始错误。
func flightError(caller context.Context, err error) error {
	if err != nil && causedByContext(caller, err) {
		return errRefreshCallerDone
	}
	return err
}

// refreshTarget 在锁保护下回源。只有复用远端主动刷新时才返回本地请求可共享该结果的截止时点。
func (m *Manager) refreshTarget(ctx context.Context, target Target, key string, fields []string, options refreshOptions) (time.Time, error) {
	startedAt := time.Now()
	metricResult := "error"
	defer func() {
		m.recordRefresh(ctx, target.Index, metricResult, time.Since(startedAt))
	}()
	if target.Loader == nil {
		return time.Time{}, errors.Tag(ErrLoaderRequired)
	}
	if err := m.validateFieldsRequest(target, key, fields); err != nil {
		return time.Time{}, errors.Tag(err)
	}
	// 每轮获得独立预算，包括锁等待、回源和前缀代际重试。
	refreshCtx, cancelRefresh := context.WithTimeout(ctx, m.refreshOperationTimeout(target))
	defer cancelRefresh()
	if target.isFullPrefix(key) {
		if _, ok := m.store.(PrefixReplaceStore); !ok {
			return time.Time{}, errors.Wrapf(ErrPrefixReplaceUnsupported, "缓存目标[%s]的Store不支持安全前缀替换", target.Index)
		}
		if err := m.validateStrongPrefixOperation(refreshCtx, target); err != nil {
			return time.Time{}, flightError(ctx, err)
		}
	}
	resultKey := m.refreshResultKey(key, fields, options)
	// 读穿需要先在锁内比较初读代际。主动刷新没有这一步，可以在抢锁成功时清理。
	var activeResult string
	if !options.missTriggered {
		activeResult = resultKey
	}
	retryReleased := !options.missTriggered && !m.waitConfigured
	for {
		if err := refreshCtx.Err(); err != nil {
			return time.Time{}, flightError(ctx, err)
		}
		observedAt := time.Now()
		guard, observed, locked, err := m.acquireRefreshLock(refreshCtx, key, activeResult)
		if err != nil {
			return time.Time{}, flightError(ctx, err)
		}
		if !locked {
			m.recordLockFailed(ctx, target.Index)
			// 抢锁脚本已核实同范围、同 owner 的完成结果时，复用截至请求发出前的证据。
			sharedUntil := observedAt
			if !observed.completed {
				params := LoadParams{Target: target, Key: key, Fields: fields}
				sharedUntil, err = m.waitRebuilt(refreshCtx, &params, resultKey, &options, observed.owner, observedAt)
				if err != nil {
					metricResult = "wait_error"
					return time.Time{}, flightError(ctx, err)
				}
			}
			if !sharedUntil.IsZero() {
				m.group.Forget(options.flightKey)
				metricResult = "wait_success"
				// 观察外部 owner 的结果时没有持锁。标记读出到返回之间可能已被删除，
				// 只有发起方可直接回读，期间加入的本地请求按各自的初读证据再核对一轮。
				if options.missTriggered {
					return time.Time{}, errReuseNotShared
				}
				return sharedUntil, nil
			}
			// 已确认锁不存在，且没有可复用的完成标记。默认主动刷新可立即再争一次，
			// 持续换锁时仍按原间隔退避，避免空转。显式等待和读穿保持原节奏。
			if retryReleased {
				retryReleased = false
				continue
			}
			if err := waitWithContext(refreshCtx, m.waitDelay(target, 0)); err != nil {
				return time.Time{}, flightError(ctx, err)
			}
			continue
		}
		options.resultCleared = m.canSkipResultClear(activeResult, time.Since(observedAt))
		err = m.executeRefreshWithLock(ctx, refreshCtx, target, key, fields, options, guard, resultKey)
		if errors.Is(err, errReuseNotShared) {
			// 复用结果未转发，原调用继续回读，不计作业务刷新失败。
			metricResult = "success"
			return time.Time{}, errReuseNotShared
		}
		if errors.Is(err, errPrefixRefreshBusy) {
			m.recordPrefixRetry(ctx, target.Index)
			if m.logger != nil {
				message := m.eventMessage("prefix_retry", target.Index, key, "lock_name", key)
				m.logger.Infof("%s", message)
			}
			// 重试前等待，避免代际持续变化时反复抢锁并立即回源。
			if err := waitWithContext(refreshCtx, m.waitDelay(target, 0)); err != nil {
				return time.Time{}, flightError(ctx, err)
			}
			continue
		}
		if errors.Is(err, ErrRefreshLockLost) {
			metricResult = "lock_lost"
			if m.logger != nil {
				message := m.eventMessage("lock_lost", target.Index, key, "lock_name", key, "err", err)
				m.logger.Warnf("%s", message)
			}
		}
		if errors.Is(err, ErrRefreshInvalidated) {
			metricResult = "invalidated"
			if m.logger != nil {
				message := m.eventMessage("refresh_invalidated", target.Index, key, "lock_name", key, "err", err)
				m.logger.Warnf("%s", message)
			}
		}
		if err != nil {
			return time.Time{}, errors.Tag(err)
		}
		metricResult = "success"
		return time.Time{}, nil
	}
}

// canSkipResultClear 只允许已原子清理的原生 Store 跳过回源前的带锁清理。
// PX 截断不足毫秒的尾数，另预留一个时钟刻度。接近到期时仍须重新确认 owner。
func (m *Manager) canSkipResultClear(key string, elapsed time.Duration) bool {
	_, native := m.store.(*RedisStore)
	return native && key != "" && elapsed.Milliseconds()+1 < ttlMilliseconds(m.lockTTL)
}

// executeRefreshWithLock 持有刷新锁回源，提交时再校验前缀代际和全部锁 owner。
func (m *Manager) executeRefreshWithLock(ctx context.Context, refreshCtx context.Context, target Target, key string, fields []string, options refreshOptions, refreshGuard LockGuard, resultKey string) (retErr error) {
	rebuildCtx, cancelCause := context.WithCancelCause(refreshCtx)
	defer cancelCause(nil)
	stopRenew := m.startLockRenew(rebuildCtx, refreshGuard.Key, refreshGuard.Owner, cancelCause)
	var released bool
	defer func() { m.releaseRefreshLock(ctx, refreshGuard, stopRenew, released) }()
	var loaderFailure error
	defer func() {
		// 数据源独立失败后才发生的取消不能触发重试，即使指标回调结束了发起方请求。
		if loaderFailure != nil {
			m.recordLoaderError(ctx, target.Index, loaderFailure)
			return
		}
		retErr = flightError(ctx, preserveRefreshLockCause(rebuildCtx, retErr))
	}()
	// 抢锁期间可能已有同语义请求完成。先验证可复用的结果，再清理旧标记并回源。
	if options.missTriggered {
		reused, err := m.reuseRefreshResult(rebuildCtx, key, fields, options, refreshGuard, resultKey)
		if err != nil || reused {
			return errors.Tag(err)
		}
	}
	if resultKey != "" && !options.resultCleared {
		if err := m.deleteTargetKeys(rebuildCtx, []LockGuard{refreshGuard}, resultKey); err != nil {
			return errors.Tag(err)
		}
	}
	epochs, err := m.prepareRefreshSnapshot(rebuildCtx, target, key, refreshGuard)
	if err != nil {
		return errors.Tag(err)
	}
	// Loader 仅持有字段副本，返回后仍按原始请求范围校验并提交。
	entries, err := m.loadEntries(rebuildCtx, target, m.loadParams(target, key, fields))
	if err != nil {
		if ctxErr := refreshContextError(rebuildCtx); ctxErr != nil {
			return ctxErr
		}
		// 空快照会删除旧数据，组合错误中的每个分支都必须确认无数据。
		if !onlyError(err, ErrNotFound, nil) {
			loaderFailure = err
			return errors.Tag(err)
		}
		entries = nil
	}
	entries, err = m.normalizeRefreshEntries(target, key, fields, entries)
	if err != nil {
		return errors.Tag(err)
	}
	var requiredKey string
	if options.sampledResult {
		requiredKey = m.refreshValueKey(key, entries)
	}
	// 回源在提交锁外完成，进入提交区后先复核代际和 owner，再写业务数据并发布完成状态。
	recordCommitWait := target.isPrefix() && key != target.Key
	return m.withPrefixCommitLock(rebuildCtx, target, recordCommitWait, func(commitCtx context.Context, commitGuard LockGuard) error {
		guards := commitLockGuards(refreshGuard, commitGuard)
		if err := m.validateRefreshEpochs(commitCtx, target, key, epochs); err != nil {
			return errors.Tag(err)
		}
		// 固定键整键正向写入可在提交脚本内复核并续租。其余写入路径保留独立复核。
		var renewStore *RedisStore
		if !target.isPrefix() && len(fields) == 0 && len(entries) == 1 && !isEmptyCollectionEntry(entries[0]) {
			renewStore, _ = m.store.(*RedisStore)
		}
		if renewStore == nil {
			if err := m.ensureRefreshLockOwned(commitCtx, refreshGuard.Key, refreshGuard.Owner); err != nil {
				return errors.Tag(err)
			}
		}
		params := LoadParams{Target: target, Key: key, Fields: fields}
		// 值或占位从写入时开始计时，过期后的新请求必须能独立回源。
		stopBeforeWrite := options.missTriggered && (!options.sampledResult || requiredKey != "")
		if stopBeforeWrite {
			m.group.Forget(options.flightKey)
		}
		if err := m.applyRefresh(ctx, commitCtx, &params, entries, options.requested, guards, renewStore); err != nil {
			return errors.Tag(err)
		}
		if err := m.markPrefixIndexReady(commitCtx, target, key, guards); err != nil {
			return errors.Tag(err)
		}
		// 仅整键读穿已写入条目且已停止合并时，才能随标记放锁。主动刷新和预热
		// 必须在发布期间继续接收本地等待者，否则慢提交会让同组请求重新竞争。
		var releaseStore *RedisStore
		if stopBeforeWrite && len(entries) > 0 && !target.isPrefix() && len(fields) == 0 {
			releaseStore, _ = m.store.(*RedisStore)
		}
		released = m.markRefreshResult(commitCtx, target, resultKey, guards, requiredKey, releaseStore)
		// 每轮只能结束自己的合并组，不得移除后来者新建的组。
		if !stopBeforeWrite {
			m.group.Forget(options.flightKey)
		}
		if len(entries) == 0 && !target.isFullPrefix(key) {
			m.recordRefreshEntryCount(ctx, target.Index, 0)
		}
		return nil
	})
}

// refreshValueKey 找到发布完成代际时仍须存活的值。全量快照也可能包含根条目，
// 只有不含请求键的快照才能在没有该值的情况下发布空结果。
func (m *Manager) refreshValueKey(key string, entries []Entry) string {
	for i := range entries {
		if entries[i].Key != key {
			continue
		}
		if isEmptyCollectionEntry(entries[i]) {
			return m.emptyCollectionKey(key)
		}
		return key
	}
	return ""
}

// refreshEvidence 按本次初读判断是否可以直接回读。只有初读后完成的代际才能证明空结果有效。
// ready 为真时，非空 owner 表示复用完成标记，空 owner 表示命中了缓存值或占位。
func (m *Manager) refreshEvidence(ctx context.Context, params *LoadParams, resultKey string, options *refreshOptions) (owner string, ready bool, err error) {
	if options.sampledResult {
		current, exists, err := m.readStringValue(ctx, resultKey)
		if err != nil {
			return "", false, errors.Tag(err)
		}
		if exists && current != "" && (!options.observedResultReady || current != options.observedResult) {
			return current, true, nil
		}
	}
	// 内部复查不累计调用方的命中指标，字段隔离由读取入口统一处理。
	result, err := m.lookup(ctx, params, nil, false)
	return "", err == nil && result.State != LookupStateMiss, err
}

// reuseRefreshResult 在持锁后复查并按需发布复用依据。只有两种依据都缺失时才回源。
func (m *Manager) reuseRefreshResult(ctx context.Context, key string, fields []string, options refreshOptions, guard LockGuard, resultKey string) (bool, error) {
	params := LoadParams{Target: options.lookupTarget, Key: key, Fields: fields}
	owner, ready, err := m.refreshEvidence(ctx, &params, resultKey, &options)
	if err != nil || !ready {
		return false, errors.Tag(err)
	}
	if resultKey == "" {
		return true, nil
	}
	m.group.Forget(options.flightKey)
	m.markReusedRefreshResult(ctx, &params, resultKey, owner, guard)
	// 代际只证明本次初读后有过回源，复用的值或占位可能在复查返回前过期。
	// 等待者用自己的初读和当前可读状态决定是否再竞争一次。
	return true, errReuseNotShared
}

// writeRefreshEntries 提交非全量刷新，范围和重复 key 校验保证至多一条记录。
func (m *Manager) writeRefreshEntries(ctx context.Context, rebuildCtx context.Context, target Target, entries []Entry, guards []LockGuard, renewStore *RedisStore) error {
	if len(entries) == 0 {
		return nil
	}
	entry := entries[0]
	if isEmptyCollectionEntry(entry) {
		// Redis 不保存零成员集合，用占位区分空集合与未命中。
		if err := m.writeEmptyCollectionMarker(rebuildCtx, target, entry, guards); err != nil {
			return errors.Tag(err)
		}
	} else {
		cleanupKeys := make([]string, 0, 3)
		cleanupKeys = append(cleanupKeys, m.emptyKey(entry.Key), m.emptyCollectionKey(entry.Key))
		if target.Type == TypeHash {
			// 正向写回使重叠字段组合的负缓存同时失效。
			cleanupKeys = append(cleanupKeys, m.fieldsEmptyKey(entry.Key))
		}
		mutation := StoreMutation{Guards: guards, DeleteKeys: cleanupKeys, WriteEntries: entries}
		// 同次变更先登记索引再写值，写入失败时允许冗余登记。
		if add, ok := m.prefixIndexMutation(target, []string{entry.Key}, m.prefixKeyIndexTTL); ok {
			mutation.AddIndex = []PrefixIndexMutation{add}
		}
		var err error
		if renewStore != nil {
			err = renewStore.applyMutation(rebuildCtx, mutation, m.lockTTL)
		} else {
			err = m.store.ApplyMutation(rebuildCtx, mutation)
		}
		if err != nil {
			return errors.Tag(err)
		}
	}
	m.recordRefreshEntryCount(ctx, target.Index, 1)
	return nil
}

// applyRefresh 按请求范围提交一种业务变更。成功后调用方才可发布索引和完成标记。
func (m *Manager) applyRefresh(ctx, commitCtx context.Context, params *LoadParams, entries []Entry, requested bool, guards []LockGuard, renewStore *RedisStore) error {
	target, key := params.Target, params.Key
	switch {
	case target.isFullPrefix(key):
		// 空全量快照也必须替换旧成员，前缀根不写业务占位。
		if _, err := m.advancePrefixEpoch(commitCtx, target, guards); err != nil {
			return errors.Tag(err)
		}
		return m.replacePrefixEntries(commitCtx, target, entries, guards)
	case len(entries) > 0:
		return m.writeRefreshEntries(ctx, commitCtx, target, entries, guards, renewStore)
	case requested && target.AllowEmptyMarker:
		if err := m.writeRefreshEmptyMarker(commitCtx, target, key, params.Fields, guards); err != nil {
			return errors.Tag(err)
		}
		m.recordEmptyMarkerWrite(ctx, target.Index)
		return nil
	case len(params.Fields) > 0:
		// 未写负缓存时仅删除本次请求的字段，保留同一 Hash 内其它业务数据。
		store, ok := m.store.(HashFieldsStore)
		if !ok {
			return errors.Tag(ErrPartialHashUnsupported)
		}
		return store.DeleteHashFields(commitCtx, guards, key, m.fieldsEmptyKey(key), m.storeFields(params.Fields))
	default:
		return m.deleteRefreshedKey(commitCtx, target, key, guards)
	}
}

// markReusedRefreshResult 在提交锁内复核复用依据，避免前缀删除后恢复已失效的标记。
func (m *Manager) markReusedRefreshResult(ctx context.Context, params *LoadParams, resultKey, owner string, refreshGuard LockGuard) {
	target := params.Target
	var index PrefixIndexMutation
	if owner != "" {
		// 旧代际没有发生新的回源，只需补登可能提前过期的前缀索引。字段标记沿用原 TTL。
		if len(params.Fields) > 0 {
			return
		}
		var ok bool
		index, ok = m.prefixIndexMutation(target, []string{resultKey}, m.prefixKeyIndexTTL)
		if !ok {
			return
		}
	}
	// 已有结果不随调用方取消撤销，抢锁和登记共用 500ms 预算。
	resultCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 500*time.Millisecond)
	defer cancel()
	err := m.withPrefixCommitLock(resultCtx, target, params.Key != target.Key, func(commitCtx context.Context, commitGuard LockGuard) error {
		guards := commitLockGuards(refreshGuard, commitGuard)
		if owner != "" {
			latest, exists, err := m.readStringValue(commitCtx, resultKey)
			if err != nil || !exists || latest != owner {
				return err
			}
			// 保留原 owner 和剩余 TTL，避免后到的请求将复用误认为新一轮空回源。
			return m.store.ApplyMutation(commitCtx, StoreMutation{Guards: guards, AddIndex: []PrefixIndexMutation{index}})
		}
		// 固定 key 的刷新锁已排除并发删除；前缀删除只持提交锁，取得该锁后必须重读缓存。
		if commitGuard.Key != "" {
			result, err := m.lookup(commitCtx, params, nil, false)
			if err != nil {
				return err
			}
			if result.State == LookupStateMiss {
				return nil
			}
		}
		// 复用已有值也不能延长其生命期。占位读穿在等待端复查，空集合可直接回读。
		var requiredKey string
		if !target.AllowEmptyMarker || target.isFullPrefix(params.Key) {
			requiredKey = params.Key
		}
		return m.markRebuildResult(commitCtx, target, resultKey, refreshGuard.Owner, guards, requiredKey)
	})
	// 附属标记失败不撤销可读结果，也不能绕过提交锁补写。
	if err != nil && m.logger != nil {
		message := m.eventMessage("rebuild_result_write_failed", target.Index, resultKey, "err", err)
		m.logger.Warnf("%s", message)
	}
}

// markRefreshResult 使用独立短预算发布结果。若指定了放锁的原生 Store，返回是否已随发布释放。
func (m *Manager) markRefreshResult(ctx context.Context, target Target, resultKey string, guards []LockGuard, requiredKey string, releaseStore *RedisStore) bool {
	if resultKey == "" || m.resultTTL <= 0 {
		return false
	}
	// 完成标记是附属结果，失败不撤销业务值，仍由调用方按 owner 独立放锁。
	resultCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 500*time.Millisecond)
	defer cancel()
	var err error
	if releaseStore != nil {
		err = releaseStore.publishAndRelease(resultCtx, guards[0], resultKey, m.resultTTL, requiredKey)
	} else {
		err = m.markRebuildResult(resultCtx, target, resultKey, guards[0].Owner, guards, requiredKey)
	}
	if err != nil && m.logger != nil {
		message := m.eventMessage("rebuild_result_write_failed", target.Index, resultKey, "err", err)
		m.logger.Warnf("%s", message)
	}
	return releaseStore != nil && err == nil
}

// markRebuildResult 原样保存当前刷新 owner，等待方据此识别同一轮完成结果。
func (m *Manager) markRebuildResult(ctx context.Context, target Target, resultKey string, lockValue string, guards []LockGuard, requiredKey string) error {
	if m.resultTTL <= 0 {
		return nil
	}
	marker := Entry{Key: resultKey, Type: TypeString, Value: lockValue, TTL: m.resultTTL}
	mutation := StoreMutation{Guards: guards}
	if indexMutation, ok := m.prefixIndexMutation(target, []string{resultKey}, m.prefixKeyIndexTTL); ok {
		mutation.AddIndex = append(mutation.AddIndex, indexMutation)
	}
	if requiredKey != "" {
		// 嵌入 RedisStore 的包装器也能原子发布。仅实现公开 Store 的后端
		// 没有该能力，跳过正向标记，让等待者拿锁后复查实际缓存。
		store, ok := m.store.(interface {
			writeMarker(context.Context, []LockGuard, Entry, string, []string) error
		})
		if !ok {
			return nil
		}
		if len(mutation.AddIndex) > 0 {
			if err := m.store.ApplyMutation(ctx, mutation); err != nil {
				return errors.Tag(err)
			}
		}
		return store.writeMarker(ctx, guards, marker, requiredKey, nil)
	}
	mutation.WriteEntries = []Entry{marker}
	return errors.Tag(m.store.ApplyMutation(ctx, mutation))
}

// rebuildContext 统一刷新与回读的取消策略。忽略外部取消时仍保留值和各阶段内部期限。
func (m *Manager) rebuildContext(ctx context.Context, override *RebuildContextPolicy) context.Context {
	policy := m.ctxPolicy
	if override != nil {
		policy = *override
	}
	if policy == RebuildContextIgnoreCancel {
		return context.WithoutCancel(ctx)
	}
	return ctx
}
