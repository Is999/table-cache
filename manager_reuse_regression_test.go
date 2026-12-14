package tablecache

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Is999/go-utils/errors"
	"github.com/redis/go-redis/v9"
)

// reusedResultReadStore 暂停已经读到的 miss 和复用依据，让删除发生在读取证据与发布标记之间。
type reusedResultReadStore struct {
	*fastOwnerBarrierStore
	key, reuseKey               string
	missRead, reuseRead         chan struct{}
	releaseMiss, releaseReuse   chan struct{}
	missObserved, reuseObserved atomic.Bool
}

func (s *reusedResultReadStore) Read(ctx context.Context, key string, typ CacheType) (any, error) {
	value, err := s.RedisStore.Read(ctx, key, typ)
	var release <-chan struct{}
	switch {
	case key == s.key && s.missObserved.CompareAndSwap(false, true):
		close(s.missRead)
		release = s.releaseMiss
	case key == s.reuseKey && err == nil && s.reuseObserved.CompareAndSwap(false, true):
		close(s.reuseRead)
		release = s.releaseReuse
	}
	if release != nil {
		select {
		case <-release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return value, err
}

// TestManagerFieldGenerationAfterKeyDelete 验证旧请求不能把整键删除前的字段完成标记转给新请求。
func TestManagerFieldGenerationAfterKeyDelete(t *testing.T) {
	t.Run("separate_manager", func(t *testing.T) { testFieldGenerationAfterDelete(t, false) })
	t.Run("mixed_local_waiters", func(t *testing.T) { testFieldGenerationAfterDelete(t, true) })
}

// testFieldGenerationAfterDelete 固定字段写入、整键删除与竞争锁的顺序，区分本地合并和跨实例等待。
func testFieldGenerationAfterDelete(t *testing.T, local bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	base := NewRedisStore(client)
	const key = "tc:profile"
	options := LoadThroughOptions{Fields: []string{"name"}}
	var loads atomic.Int64
	target := Target{Key: "profile", Type: TypeHash, TTL: time.Minute,
		Loader: func(context.Context, LoadParams) ([]Entry, error) {
			loads.Add(1)
			return []Entry{{Key: key, Type: TypeHash, Value: map[string]string{"name": "alice"}}}, nil
		},
	}
	newReader := func(store Store) *Manager {
		t.Helper()
		manager, err := NewManager(store, []Target{target}, WithWait(time.Millisecond, 1000))
		if err != nil {
			t.Fatal(err)
		}
		return manager
	}
	writer := newReader(base)
	marker := writer.refreshResultKey(key, options.Fields, refreshOptions{missTriggered: true})
	waiter := &fastOwnerBarrierStore{RedisStore: base, observed: make(chan struct{}), resume: make(chan struct{})}
	barrier := &reusedResultReadStore{
		fastOwnerBarrierStore: waiter, key: marker, reuseKey: marker,
		missRead: make(chan struct{}), reuseRead: make(chan struct{}),
		releaseMiss: make(chan struct{}), releaseReuse: make(chan struct{}),
	}
	lookup := func(m *Manager, want LookupState) <-chan error {
		done := make(chan error, 1)
		go func() {
			result, err := m.LoadThroughWithOptions(ctx, key, nil, options)
			if err == nil && (result.State != want || !result.Refreshed) {
				err = errors.Errorf("lookup = %+v, want refreshed %s", result, want)
			}
			done <- err
		}()
		return done
	}
	wait := func(ch <-chan struct{}) {
		t.Helper()
		select {
		case <-ch:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	// 旧请求先采样到空代际。另一实例写回字段后整键删除，字段组合标记仍会保留到 TTL。
	reader := newReader(barrier)
	first := lookup(reader, LookupStateMiss)
	wait(barrier.missRead)
	// 第二个旧请求也采样到缺失。只暂停在进入本地 flight 之前，复用公开读穿的实际初读路径。
	params, err := reader.resolveForRead(key, options.Fields)
	if err != nil {
		t.Fatal(err)
	}
	sample := refreshOptions{requested: true, missTriggered: true, sampledResult: true, lookupTarget: params.Target}
	initial, sampleOwner, ready, err := reader.lookupRefreshSnapshot(ctx, &params, nil, marker)
	if err != nil || initial.State != LookupStateMiss || ready {
		t.Fatalf("unexpected early sample: %+v, ready=%v, err=%v", initial, ready, err)
	}
	sample.observedResult, sample.observedResultReady = sampleOwner, ready
	if err := <-lookup(writer, LookupStateHit); err != nil {
		t.Fatal(err)
	}
	if err := writer.DeleteByKey(ctx, key); err != nil {
		t.Fatal(err)
	}
	if server.Exists(key) || !server.Exists(marker) {
		t.Fatal("expected only the field generation to remain")
	}
	close(barrier.releaseMiss)
	wait(barrier.reuseRead)
	nextReader := newReader(waiter)
	previous := make(chan error, 1)
	if local {
		// 先让旧采样合入仍在执行的请求。新采样必须独立竞争锁，不能再次合入旧采样的重试。
		joining := &flightWaitContext{Context: ctx, joined: make(chan struct{})}
		go func() {
			previous <- reader.refreshWithSingleflight(joining, params.Target, key, params.Fields, sample)
		}()
		wait(joining.joined)
		nextReader = reader
	}
	// 新请求在删除后观察到旧请求持锁，必须自行确认字段，不能接受旧请求转发的完成依据。
	next := lookup(nextReader, LookupStateHit)
	wait(waiter.observed)
	close(barrier.releaseReuse)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if local {
		if err := <-previous; err != nil {
			t.Fatal(err)
		}
	}
	close(waiter.resume)
	if err := <-next; err != nil {
		t.Errorf("post-delete lookup = %v", err)
	}
	if calls := loads.Load(); calls != 2 || client.HGet(ctx, key, "name").Val() != "alice" {
		t.Fatalf("Loader calls=%d, want two loads and restored field", calls)
	}
}

// pendingReleaseStore 在根快照已经提交、提交锁已释放时暂停根刷新锁的释放。
type pendingReleaseStore struct {
	*RedisStore
	rootLock  string
	published chan struct{}
	resume    chan struct{}
}

// ReleaseLock 只阻塞根锁，保证成员删除能够在两个全量请求之间完成。
func (s *pendingReleaseStore) ReleaseLock(ctx context.Context, key, owner string) (bool, error) {
	if key == s.rootLock {
		close(s.published)
		if err := waitForRefreshSignal(ctx, s.resume); err != nil {
			return false, err
		}
	}
	return s.RedisStore.ReleaseLock(ctx, key, owner)
}

// TestManagerDeleteMemberAfterFullCommit 删除后新来的显式刷新和预热都须读取最新快照。
func TestManagerDeleteMemberAfterFullCommit(t *testing.T) {
	for _, operation := range []string{"requested", "scheduled", "load_through"} {
		t.Run(operation, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			server := runStandaloneRedis(t)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = client.Close() })
			base := NewRedisStore(client)
			const root, key = "tc:{rows}:", "tc:{rows}:one"
			var calls atomic.Int32
			targets := []Target{{Key: "{rows}:", Type: TypeString, RefreshAll: true,
				Loader: func(context.Context, LoadParams) ([]Entry, error) {
					return []Entry{{Key: key, Value: calls.Add(1)}}, nil
				},
			}}
			observer := &lockContentionStore{RedisStore: base, contended: make(chan struct{})}
			next, err := newTestManager(observer, targets)
			if err != nil {
				t.Fatal(err)
			}
			observer.lockKey = next.lockKey(root)
			store := &pendingReleaseStore{RedisStore: base, rootLock: next.lockKey(root), published: make(chan struct{}), resume: make(chan struct{})}
			release := sync.OnceFunc(func() { close(store.resume) })
			defer release()
			first, err := newTestManager(store, targets)
			if err != nil {
				t.Fatal(err)
			}
			refresh := func(m *Manager) <-chan error {
				done := make(chan error, 1)
				go func() {
					switch operation {
					case "load_through":
						_, err := m.GetOrRefresh(ctx, root, nil)
						done <- err
					case "scheduled":
						done <- m.RefreshAll(ctx)
					default:
						done <- m.RefreshByKey(ctx, root)
					}
				}()
				return done
			}
			a := refresh(first)
			select {
			case <-store.published:
			case err := <-a:
				t.Fatalf("first refresh ended before commit: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if v, err := client.Get(ctx, key).Result(); err != nil || v != "1" {
				t.Fatalf("first snapshot = %q, %v", v, err)
			}
			if err := next.DeleteByKey(ctx, key); err != nil {
				t.Fatal(err)
			}
			if n, err := client.Exists(ctx, key).Result(); err != nil || n != 0 {
				t.Fatalf("member count after delete = %d, %v", n, err)
			}
			// 必须先观察到旧 owner 尚未放锁，再放行首轮；无竞争时本来就会重新回源。
			b := refresh(next)
			if err := waitForRefreshSignal(ctx, observer.contended); err != nil {
				t.Fatal(err)
			}
			release()
			for _, done := range []<-chan error{a, b} {
				if err := awaitMarkerRead(ctx, done); err != nil {
					t.Fatal(err)
				}
			}
			if v, err := client.Get(ctx, key).Result(); err != nil || v != "2" || calls.Load() != 2 {
				t.Fatalf("after delete = %q, %v, loads=%d", v, err, calls.Load())
			}
		})
	}
}

// TestManagerRefreshAfterDelete 验证显式刷新和全量预热不会复用删除前已提交的结果。
func TestManagerRefreshAfterDelete(t *testing.T) {
	testRefreshAfterDelete(t, collectionTestClient(t, "memory"), defaultKeyPrefix)
}

// testRefreshAfterDelete 在首轮释放锁但仍上报指标时删除 Hash，再从相同入口发起新请求。
func testRefreshAfterDelete(t *testing.T, client redis.UniversalClient, prefix string) {
	t.Helper()
	for _, mode := range []string{"field", "all"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			published, resume := make(chan struct{}), make(chan struct{})
			metrics := &firstRefreshMetrics{first: func() {
				close(published)
				_ = waitForRefreshSignal(ctx, resume)
			}}
			var loads atomic.Int32
			target := Target{Key: "profile-" + mode, Type: TypeHash, RefreshAll: true,
				Loader: func(_ context.Context, p LoadParams) ([]Entry, error) {
					name := "bob"
					if loads.Add(1) == 1 {
						name = "alice"
					}
					return []Entry{{Key: p.Key, Type: TypeHash, Value: map[string]string{"name": name}}}, nil
				},
			}
			m, err := NewManager(NewRedisStore(client), []Target{target}, WithMetrics(metrics), WithKeyPrefix(prefix))
			if err != nil {
				t.Fatal(err)
			}
			key := prefix + target.Key
			refresh := func(ctx context.Context) error {
				if mode == "all" {
					return m.RefreshAll(ctx)
				}
				return m.RefreshByKey(ctx, key, "name")
			}
			done := make(chan error, 2)
			go func() { done <- refresh(ctx) }()
			if err := waitForRefreshSignal(ctx, published); err != nil {
				t.Fatal(err)
			}
			if value, err := client.HGet(ctx, key, "name").Result(); err != nil || value != "alice" {
				t.Fatalf("initial name=%q, error=%v", value, err)
			}
			if err := m.DeleteByKey(ctx, key); err != nil {
				t.Fatal(err)
			}
			if n, err := client.Exists(ctx, key).Result(); err != nil || n != 0 {
				t.Fatalf("after deletion: keys=%d, error=%v", n, err)
			}

			// 保证新请求已经进入 singleflight，才让旧调用完成指标上报。
			next := &flightWaitContext{Context: ctx, joined: make(chan struct{})}
			go func() { done <- refresh(next) }()
			if err := waitForRefreshSignal(ctx, next.joined); err != nil {
				t.Fatal(err)
			}
			close(resume)
			for range 2 {
				if err := <-done; err != nil {
					t.Error(err)
				}
			}
			if value, err := client.HGet(ctx, key, "name").Result(); err != nil || value != "bob" || loads.Load() != 2 {
				t.Fatalf("final name=%q, error=%v, Loader calls=%d, want bob and two loads", value, err, loads.Load())
			}
		})
	}
}

// TestManagerRefreshAfterDeleteDuringRemoteWait 在外部完成标记读出后删除，旧等待者不能替后到请求确认刷新。
func TestManagerRefreshAfterDeleteDuringRemoteWait(t *testing.T) {
	testRefreshAfterDeleteDuringRemoteWait(t, collectionTestClient(t, "memory"), defaultKeyPrefix)
}

// testRefreshAfterDeleteDuringRemoteWait 在两次主动刷新间保留旧字段标记，验证等待者能识别时序。
func testRefreshAfterDeleteDuringRemoteWait(t *testing.T, client redis.UniversalClient, prefix string) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	base := NewRedisStore(client)
	key := prefix + "remote-profile"
	barrier := &fastOwnerBarrierStore{RedisStore: base, observed: make(chan struct{}), resume: make(chan struct{})}
	started := make(chan struct{})
	var loads atomic.Int32
	target := Target{Key: "remote-profile", Type: TypeHash, Loader: func(ctx context.Context, p LoadParams) ([]Entry, error) {
		name := "fresh"
		if loads.Add(1) == 1 {
			close(started)
			if err := waitForRefreshSignal(ctx, barrier.observed); err != nil {
				return nil, err
			}
			name = "old"
		}
		return []Entry{{Key: p.Key, Type: TypeHash, Value: map[string]string{"name": name}}}, nil
	}}
	owner, err := NewManager(base, []Target{target}, WithKeyPrefix(prefix))
	if err != nil {
		t.Fatal(err)
	}
	store := &reusedResultReadStore{
		fastOwnerBarrierStore: barrier, reuseKey: owner.fieldsRebuildResultKey(key, []string{"name"}),
		reuseRead: make(chan struct{}), releaseReuse: make(chan struct{}),
	}
	reader, err := NewManager(store, []Target{target}, WithKeyPrefix(prefix))
	if err != nil {
		t.Fatal(err)
	}
	refresh := func(ctx context.Context, m *Manager) <-chan error {
		done := make(chan error, 1)
		go func() { done <- m.RefreshByKey(ctx, key, "name") }()
		return done
	}
	remote := refresh(ctx, owner)
	if err := waitForRefreshSignal(ctx, started); err != nil {
		t.Fatal(err)
	}
	first := refresh(ctx, reader)
	if err := <-remote; err != nil {
		t.Fatal(err)
	}
	close(barrier.resume)
	if err := waitForRefreshSignal(ctx, store.reuseRead); err != nil {
		t.Fatal(err)
	}
	// 删除不枚举所有字段组合，事后仅重读相同的字段完成标记不能证明结果仍有效。
	if err := owner.DeleteByKey(ctx, key); err != nil {
		t.Fatal(err)
	}
	next := &flightWaitContext{Context: ctx, joined: make(chan struct{})}
	late := refresh(next, reader)
	if err := waitForRefreshSignal(ctx, next.joined); err != nil {
		t.Fatal(err)
	}
	close(store.releaseReuse)
	if err := <-first; err != nil {
		t.Error(err)
	}
	if err := <-late; err != nil {
		t.Error(err)
	}
	if value, err := client.HGet(ctx, key, "name").Result(); err != nil || value != "fresh" || loads.Load() != 2 {
		t.Fatalf("final name=%q, error=%v, Loader calls=%d, want fresh and two loads", value, err, loads.Load())
	}
}

// TestManagerGetOrRefreshReloadsAfterDeleteDuringLocalFlight 验证写回后被删除的值不能让新读穿沿用旧请求的成功结果。
func TestManagerGetOrRefreshReloadsAfterDeleteDuringLocalFlight(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	store := NewRedisStore(client)
	key := defaultPhysicalKey("local-delete")
	var calls atomic.Int64
	target := Target{Key: "local-delete", Type: TypeString, TTL: time.Minute,
		Loader: func(_ context.Context, params LoadParams) ([]Entry, error) {
			value := "fresh"
			if calls.Add(1) == 1 {
				value = "old"
			}
			return []Entry{{Key: params.Key, Value: value}}, nil
		},
	}
	// 暂停在第一次回源已经释放 Redis 锁、本地 flight 尚未返回的窗口。
	published, resume := make(chan struct{}), make(chan struct{})
	metrics := &firstRefreshMetrics{first: func() {
		close(published)
		_ = waitForRefreshSignal(ctx, resume)
	}}
	reader, err := newTestManager(store, []Target{target}, WithMetrics(metrics))
	if err != nil {
		t.Fatal(err)
	}
	deleter, err := newTestManager(store, []Target{target})
	if err != nil {
		t.Fatal(err)
	}
	oldDone := make(chan struct{})
	go func() {
		defer close(oldDone)
		_, _ = reader.GetOrRefresh(ctx, key, nil)
	}()
	if err := waitForRefreshSignal(ctx, published); err != nil {
		t.Fatalf("first refresh did not reach RecordRefresh: %v", err)
	}
	if value, err := client.Get(ctx, key).Result(); err != nil || value != "old" {
		t.Fatalf("first write = %q, %v, want old", value, err)
	}
	if err := deleter.DeleteByKey(ctx, key); err != nil {
		t.Fatal(err)
	}
	if server.Exists(key) {
		t.Fatal("DeleteByKey retained the first value")
	}

	// 等第二次初读 miss 并进入本地等待后再放行。旧请求回读可能早于或晚于新值写入。
	waiter := &flightWaitContext{Context: ctx, joined: make(chan struct{}), lookupTriggers: &metrics.lookupRefreshTriggered}
	done := make(chan error, 1)
	var result LookupResult
	var value string
	go func() {
		var err error
		result, err = reader.GetOrRefresh(waiter, key, &value)
		done <- err
	}()
	if err := waitForRefreshSignal(ctx, waiter.joined); err != nil {
		t.Fatalf("post-delete request did not enter its flight: %v", err)
	}
	close(resume)
	if err := waitForRefreshSignal(ctx, oldDone); err != nil {
		t.Fatalf("old request did not return: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if result.State != LookupStateHit || !result.Refreshed || value != "fresh" || calls.Load() != 2 {
		t.Fatalf("post-delete lookup = %+v, value = %q, Loader calls = %d, want fresh hit after two loads", result, value, calls.Load())
	}
}

// TestManagerGetOrRefreshReloadsAfterDeleteDuringRemoteWait 验证等待外部刷新时读到的旧完成标记不能误导删除后的本地请求。
func TestManagerGetOrRefreshReloadsAfterDeleteDuringRemoteWait(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	base := NewRedisStore(client)
	key := defaultPhysicalKey("remote-delete")
	waiter := &fastOwnerBarrierStore{RedisStore: base, observed: make(chan struct{}), resume: make(chan struct{})}
	started := make(chan struct{})
	var calls atomic.Int64
	target := Target{Key: "remote-delete", Type: TypeString, TTL: time.Minute,
		Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
			// 外部 owner 确认本地请求已观察到它持锁后才写入。删除后的回源直接返回新值。
			if calls.Add(1) == 1 {
				close(started)
				if err := waitForRefreshSignal(ctx, waiter.observed); err != nil {
					return nil, err
				}
				return []Entry{{Key: params.Key, Value: "old"}}, nil
			}
			return []Entry{{Key: params.Key, Value: "fresh"}}, nil
		},
	}
	owner, err := newTestManager(base, []Target{target})
	if err != nil {
		t.Fatal(err)
	}
	marker := owner.refreshResultKey(key, nil, refreshOptions{missTriggered: true})
	store := &reusedResultReadStore{
		fastOwnerBarrierStore: waiter, reuseKey: marker,
		reuseRead: make(chan struct{}), releaseReuse: make(chan struct{}),
	}
	metrics := &recordingMetrics{}
	reader, err := newTestManager(store, []Target{target}, WithMetrics(metrics))
	if err != nil {
		t.Fatal(err)
	}
	ownerDone := make(chan error, 1)
	go func() {
		_, err := owner.GetOrRefresh(ctx, key, nil)
		ownerDone <- err
	}()
	if err := waitForRefreshSignal(ctx, started); err != nil {
		t.Fatalf("owner did not start: %v", err)
	}
	lock := owner.lockKey(key)
	token, err := client.Get(ctx, lock).Result()
	if err != nil || token == "" {
		t.Fatalf("refresh owner = %q, %v", token, err)
	}

	// A 竞争失败后，先让外部 owner 完成写回并释放锁，再让 A 读取匹配的完成标记。
	oldDone := make(chan struct{})
	go func() {
		defer close(oldDone)
		_, _ = reader.GetOrRefresh(ctx, key, nil)
	}()
	select {
	case err := <-ownerDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("external owner did not finish")
	}
	if got, err := client.Get(ctx, key).Result(); err != nil || got != "old" {
		t.Fatalf("external value = %q, %v, want old", got, err)
	}
	if got, err := client.Get(ctx, marker).Result(); err != nil || got != token || server.Exists(lock) {
		t.Fatalf("completion marker = %q, %v, want %q and released lock", got, err, token)
	}
	close(waiter.resume)
	if err := waitForRefreshSignal(ctx, store.reuseRead); err != nil {
		t.Fatalf("local waiter did not read the completion marker: %v", err)
	}
	// Store 已读到标记但尚未返回。跨实例删除必须在新请求初读前清掉业务值和标记。
	if err := owner.DeleteByKey(ctx, key); err != nil {
		t.Fatal(err)
	}
	if server.Exists(key) || server.Exists(marker) {
		t.Fatal("DeleteByKey retained the value or completion marker")
	}
	next := &flightWaitContext{Context: ctx, joined: make(chan struct{}), lookupTriggers: &metrics.lookupRefreshTriggered}
	done := make(chan error, 1)
	go func() {
		var value string
		result, err := reader.GetOrRefresh(next, key, &value)
		if err == nil && (result.State != LookupStateHit || !result.Refreshed || value != "fresh") {
			err = errors.Errorf("post-delete lookup = %+v, value = %q, want refreshed hit with fresh value", result, value)
		}
		done <- err
	}()
	// 新请求已初读 miss 并进入本地等待，此时才让 A 消费旧标记。A 的最终回读顺序不限。
	if err := waitForRefreshSignal(ctx, next.joined); err != nil {
		t.Fatalf("post-delete lookup did not enter its flight: %v", err)
	}
	close(store.releaseReuse)
	if err := waitForRefreshSignal(ctx, oldDone); err != nil {
		t.Fatalf("old waiter did not finish: %v", err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Error(err)
		}
	case <-ctx.Done():
		t.Fatal("post-delete lookup did not finish")
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("Loader calls = %d, want 2", got)
	}
}

// emptyCommitMetrics 在指定的写回阶段暂停首轮提交。
type emptyCommitMetrics struct {
	recordingMetrics
	published chan struct{} // published 通知读者已到达指定写回阶段。
	resume    chan struct{} // resume 在新读者看到持锁者后放行。
}

// RecordRefreshEntryCount 只暂停首次空回源，后续写回照常完成。
func (m *emptyCommitMetrics) RecordRefreshEntryCount(ctx context.Context, _ string, count int) {
	if count == 0 {
		m.pauseCommit(ctx)
	}
}

// pauseCommit 允许首轮之外的并发刷新继续，避免阻塞需要验证的后到请求。
func (m *emptyCommitMetrics) pauseCommit(ctx context.Context) {
	if m.refreshEntryCountCalls.Add(1) == 1 {
		close(m.published)
		_ = waitForRefreshSignal(ctx, m.resume)
	}
}

// expiredMarkerMetrics 将竞争者停在首次抢锁失败处，保证第一次轮询发生在原 owner 放锁之后。
type expiredMarkerMetrics struct {
	emptyCommitMetrics
	observed, poll chan struct{}
	once           sync.Once
	local          bool // 同实例在发布完成标记前暂停，跨实例在发布后暂停。
	positive       bool // 正向值在写回与发布完成标记之间自然过期。
}

// RecordRefreshEntryCount 正向值写回后暂停首轮，其它场景沿用空结果的发布屏障。
func (m *expiredMarkerMetrics) RecordRefreshEntryCount(ctx context.Context, index string, count int) {
	if m.positive && count > 0 {
		m.pauseCommit(ctx)
		return
	}
	m.emptyCommitMetrics.RecordRefreshEntryCount(ctx, index, count)
}

// RecordEmptyMarkerWrite 本地场景在首次写入空占位后暂停，复用首轮提交屏障。
func (m *expiredMarkerMetrics) RecordEmptyMarkerWrite(ctx context.Context, index string) {
	if m.local {
		m.pauseCommit(ctx)
	}
}

// RecordLockFailed 只同步首次竞争，后续重试正常执行。
func (m *expiredMarkerMetrics) RecordLockFailed(ctx context.Context, _ string) {
	if m.local {
		return
	}
	m.once.Do(func() {
		close(m.observed)
		_ = waitForRefreshSignal(ctx, m.poll)
	})
}

// readAfterMarkerExpiry 在同步屏障另一侧读穿，校验后到请求确实得到了新值。
func readAfterMarkerExpiry(ctx context.Context, m *Manager, key string) <-chan error {
	late := make(chan error, 1)
	go func() {
		var value string
		got, err := m.GetOrRefresh(ctx, key, &value)
		if err == nil && (!got.Refreshed || got.State != LookupStateHit || value != "fresh") {
			err = errors.Errorf("late read = %+v, value=%q, want refreshed hit", got, value)
		}
		late <- err
	}()
	return late
}

// awaitMarkerRead 限制测试等待时间，避免被阻塞的读穿拖到整包超时。
func awaitMarkerRead(ctx context.Context, done <-chan error) error {
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// testExpiredLookup 在本地合并和远端持锁窗口验证过期值和过期占位均不能被完成标记延长。
// positiveKey 为空时验证负占位，末尾带冒号时验证快照中真实存在的根值。
func testExpiredLookup(t *testing.T, client redis.UniversalClient, prefix string, advance func(time.Duration), local bool, positiveKey string) {
	t.Helper()
	positive := positiveKey != ""
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	metrics := &expiredMarkerMetrics{
		local: local, positive: positive, emptyCommitMetrics: emptyCommitMetrics{published: make(chan struct{}), resume: make(chan struct{})},
		observed: make(chan struct{}), poll: make(chan struct{}),
	}
	var calls atomic.Int32
	target := Target{Key: "expired-empty", Type: TypeString, AllowEmptyMarker: !positive, EmptyTTL: 100 * time.Millisecond,
		Loader: func(_ context.Context, p LoadParams) ([]Entry, error) {
			if calls.Add(1) == 1 {
				if positive {
					if p.Target.isFullPrefix(p.Key) {
						// 根条目排在其它成员之后，避免只判断首个 Entry。
						return []Entry{{Key: p.Key + "one", Value: "member"}, {Key: p.Key, Value: "old", TTL: 100 * time.Millisecond}}, nil
					}
					return []Entry{{Key: p.Key, Value: "old", TTL: 100 * time.Millisecond}}, nil
				}
				return nil, nil
			}
			return []Entry{{Key: p.Key, Value: "fresh"}}, nil
		},
	}
	if positive {
		target.Key = positiveKey
	}
	newReader := func() *Manager {
		t.Helper()
		m, err := NewManager(NewRedisStore(client), []Target{target}, WithMetrics(metrics), WithKeyPrefix(prefix))
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	first := newReader()
	second, lateCtx := first, ctx
	if local {
		lateCtx = &flightWaitContext{Context: ctx, joined: metrics.observed, lookupTriggers: &metrics.lookupRefreshTriggered}
	} else {
		second = newReader()
	}
	key := prefix + target.Key
	done := make(chan error, 1)
	go func() { _, err := first.GetOrRefresh(ctx, key, nil); done <- err }()
	if err := waitForRefreshSignal(ctx, metrics.published); err != nil {
		t.Fatal(err)
	}
	// 先确认业务值或占位确实写入，再推进时钟或等待真实过期。
	expiring := first.emptyKey(key)
	if positive {
		expiring = key
	}
	ttl, err := client.PTTL(ctx, expiring).Result()
	if err != nil || ttl <= 0 {
		t.Fatalf("initial TTL=%s, error=%v", ttl, err)
	}
	advance(ttl + time.Millisecond)
	if n, err := client.Exists(ctx, expiring).Result(); err != nil || n != 0 {
		t.Fatalf("expired key count=%d, error=%v", n, err)
	}
	marker := first.refreshResultKey(key, nil, refreshOptions{missTriggered: true})
	owner, err := client.Get(ctx, first.lockKey(key)).Result()
	if err != nil || owner == "" || (!positive && !local && client.Get(ctx, marker).Val() != owner) {
		t.Fatalf("missing original owner: %v", err)
	}
	if positive {
		if n, err := client.Exists(ctx, marker).Result(); err != nil || n != 0 {
			t.Fatalf("premature result count=%d, error=%v", n, err)
		}
	}

	late := readAfterMarkerExpiry(lateCtx, second, key)
	if err := waitForRefreshSignal(ctx, metrics.observed); err != nil {
		t.Fatal(err)
	}
	close(metrics.resume)
	if err := awaitMarkerRead(ctx, done); err != nil {
		t.Fatal(err)
	}
	if !local {
		if n, err := client.Exists(ctx, first.lockKey(key)).Result(); err != nil || n != 0 {
			t.Fatalf("lock count=%d, error=%v", n, err)
		}
		close(metrics.poll)
	}
	if err := awaitMarkerRead(ctx, late); err != nil || calls.Load() != 2 {
		t.Fatalf("late error=%v, loads=%d, want two loads", err, calls.Load())
	}
}

// delayedMarkerStore 暂缓返回锁内已读到的占位，允许其在新请求到达前过期。
type delayedMarkerStore struct {
	*delayedAcquireStore
	marker           string
	captured, resume chan struct{}
	once             sync.Once
}

// Exists 只拦截首次命中目标占位的响应，初读 miss 和后续读取照常执行。
func (s *delayedMarkerStore) Exists(ctx context.Context, key string) (bool, error) {
	ok, err := s.RedisStore.Exists(ctx, key)
	if key == s.marker && err == nil && ok {
		s.once.Do(func() {
			close(s.captured)
			_ = waitForRefreshSignal(ctx, s.resume)
		})
	}
	return ok, err
}

// TestManagerExpiredEmptyMarkerDuringReuse 验证锁内复查曾命中的旧占位不能转给后到者。
func TestManagerExpiredEmptyMarkerDuringReuse(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	gate := &delayedAcquireStore{RedisStore: NewRedisStore(client), started: make(chan struct{}), release: make(chan struct{})}
	store := &delayedMarkerStore{delayedAcquireStore: gate, captured: make(chan struct{}), resume: make(chan struct{})}
	var calls atomic.Int32
	target := Target{Key: "ttl-reuse", Type: TypeString, AllowEmptyMarker: true, Loader: func(_ context.Context, p LoadParams) ([]Entry, error) {
		calls.Add(1)
		return []Entry{{Key: p.Key, Value: "fresh"}}, nil
	}}
	metrics := &recordingMetrics{}
	m, err := NewManager(store, []Target{target}, WithMetrics(metrics))
	if err != nil {
		t.Fatal(err)
	}
	key := defaultPhysicalKey(target.Key)
	store.marker = m.emptyKey(key)
	first := make(chan error, 1)
	go func() { _, err := m.GetOrRefresh(ctx, key, nil); first <- err }()
	if err := waitForRefreshSignal(ctx, gate.started); err != nil {
		t.Fatal(err)
	}
	// 模拟另一实例在初读与抢锁之间写入占位。
	if err := client.Set(ctx, store.marker, m.emptyMarker, time.Second).Err(); err != nil {
		t.Fatal(err)
	}
	close(gate.release)
	if err := waitForRefreshSignal(ctx, store.captured); err != nil {
		t.Fatal(err)
	}
	server.FastForward(2 * time.Second)
	joined := &flightWaitContext{Context: ctx, joined: make(chan struct{}), lookupTriggers: &metrics.lookupRefreshTriggered}
	late := readAfterMarkerExpiry(joined, m, key)
	if err := waitForRefreshSignal(ctx, joined.joined); err != nil {
		t.Fatal(err)
	}
	close(store.resume)
	for _, done := range []<-chan error{first, late} {
		if err := awaitMarkerRead(ctx, done); err != nil {
			t.Error(err)
		}
	}
	if calls.Load() != 1 {
		t.Errorf("loads=%d, want one fresh load", calls.Load())
	}
}

// TestManagerHashCompletionRequiresLiveValue 检查字段写回和真实空 Hash 各自的存活依据。
func TestManagerHashCompletionRequiresLiveValue(t *testing.T) {
	for _, tc := range []struct {
		name   string
		fields []string
		expire bool
	}{
		{"fields", []string{"v"}, false},
		{"expired_fields", []string{"v"}, true},
		{"empty_collection", nil, false},
		{"expired_collection", nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			server := runStandaloneRedis(t)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = client.Close() })
			metrics := &expiredMarkerMetrics{local: true, positive: true, emptyCommitMetrics: emptyCommitMetrics{
				published: make(chan struct{}), resume: make(chan struct{}),
			}}
			target := Target{Key: "hash", Type: TypeHash, TTL: time.Second, Loader: func(_ context.Context, p LoadParams) ([]Entry, error) {
				value := map[string]string{}
				if len(p.Fields) > 0 {
					value["v"] = "value"
				}
				return []Entry{{Key: p.Key, Value: value}}, nil
			}}
			m, err := newTestManager(NewRedisStore(client), []Target{target}, WithMetrics(metrics))
			if err != nil {
				t.Fatal(err)
			}
			key := defaultPhysicalKey(target.Key)
			backing := key
			if len(tc.fields) == 0 {
				backing = m.emptyCollectionKey(key)
			}
			done := make(chan error, 1)
			go func() {
				_, err := m.LoadThroughWithOptions(ctx, key, nil, LoadThroughOptions{Fields: tc.fields})
				done <- err
			}()
			if err := waitForRefreshSignal(ctx, metrics.published); err != nil {
				t.Fatal(err)
			}
			// 暂停点位于业务提交之后、代际发布之前，真实空集合只写隐藏键。
			if n, err := client.Exists(ctx, backing).Result(); err != nil || n != 1 {
				t.Fatalf("backing count=%d, err=%v", n, err)
			}
			want := int64(1)
			if tc.expire {
				server.FastForward(2 * time.Second)
				want = 0
			}
			close(metrics.resume)
			if err := awaitMarkerRead(ctx, done); err != nil {
				t.Fatal(err)
			}
			marker := m.refreshResultKey(key, tc.fields, refreshOptions{missTriggered: true})
			if n, err := client.Exists(ctx, marker).Result(); err != nil || n != want {
				t.Fatalf("marker count=%d, expired=%v, err=%v", n, tc.expire, err)
			}
		})
	}
}

// TestManagerExpiredEmptyMarker 在无外部服务的测试中精确推进值、根和占位的 TTL。
func TestManagerExpiredEmptyMarker(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	t.Run("remote", func(t *testing.T) { testExpiredLookup(t, client, defaultKeyPrefix, server.FastForward, false, "") })
	t.Run("local", func(t *testing.T) { testExpiredLookup(t, client, "tc:local:", server.FastForward, true, "") })
	t.Run("positive_remote", func(t *testing.T) { testExpiredLookup(t, client, "tc:value:", server.FastForward, false, "positive") })
	t.Run("positive_local", func(t *testing.T) {
		testExpiredLookup(t, client, "tc:local-value:", server.FastForward, true, "positive")
	})
	t.Run("root_remote", func(t *testing.T) { testExpiredLookup(t, client, "tc:group:", server.FastForward, false, "{root}:") })
	t.Run("root_local", func(t *testing.T) {
		testExpiredLookup(t, client, "tc:local-group:", server.FastForward, true, "{root}:")
	})
}

// testPublishedEmptyGeneration 固定初读已见完成标记、抢锁仍观察到同一 owner 的窗口。
func testPublishedEmptyGeneration(t *testing.T, client redis.UniversalClient, prefix string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	store := &fastOwnerBarrierStore{RedisStore: NewRedisStore(client), observed: make(chan struct{}), resume: make(chan struct{})}
	metrics := &emptyCommitMetrics{published: make(chan struct{}), resume: make(chan struct{})}
	var calls atomic.Int32
	target := Target{Key: "late-published", Type: TypeString, Loader: func(_ context.Context, p LoadParams) ([]Entry, error) {
		if calls.Add(1) == 1 {
			return nil, nil
		}
		return []Entry{{Key: p.Key, Value: "fresh"}}, nil
	}}
	m, err := NewManager(store, []Target{target}, WithMetrics(metrics), WithKeyPrefix(prefix))
	if err != nil {
		t.Fatal(err)
	}
	key := prefix + target.Key
	read := func(dest *string) <-chan error {
		done := make(chan error, 1)
		go func() {
			_, err := m.GetOrRefresh(ctx, key, dest)
			done <- err
		}()
		return done
	}
	first := read(new(string))
	if err := waitForRefreshSignal(ctx, metrics.published); err != nil {
		t.Fatal(err)
	}
	var value string
	late := read(&value)
	if err := waitForRefreshSignal(ctx, store.observed); err != nil {
		t.Fatal(err)
	}
	// 让原 owner 先放锁，后到者第一次轮询时只剩初读时已见的旧标记。
	close(metrics.resume)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	close(store.resume)
	if err := <-late; err != nil || value != "fresh" || calls.Load() != 2 {
		t.Fatalf("late value=%q, calls=%d, error=%v, want fresh and two loads", value, calls.Load(), err)
	}
}

// TestManagerEmptyGenerationAfterSourceChange 覆盖后到者初读发生在空回源结束和旧读者抢锁之间的窗口。
func TestManagerEmptyGenerationAfterSourceChange(t *testing.T) {
	t.Run("flight_scope", func(t *testing.T) {
		m := &Manager{}
		options := refreshOptions{requested: true, missTriggered: true, sampledResult: true}
		for _, fields := range [][]string{nil, {"name"}} {
			// 初读无标记、看到不同 owner 的请求，三者都不能共享本地判断。
			flight := func(owner string) string {
				options.observedResult, options.observedResultReady = owner, owner != ""
				return m.refreshRequestName("tc:late", fields, options)
			}
			none, first, second := flight(""), flight("first"), flight("second")
			if none == first || first == second || none == second || first != flight("first") {
				t.Fatalf("unexpected generation scope: %q, %q, %q", none, first, second)
			}
		}
	})
	testEmptyGenerationAfterSourceChange(t, collectionTestClient(t, "memory"), defaultKeyPrefix)
}

// testEmptyGenerationAfterSourceChange 同时验证独立实例和同一 Manager 内的代际隔离。
func testEmptyGenerationAfterSourceChange(t *testing.T, client redis.UniversalClient, prefix string) {
	t.Helper()
	t.Run("published", func(t *testing.T) { testPublishedEmptyGeneration(t, client, prefix) })
	for _, mode := range []string{"separate", "local"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var loads atomic.Int32
			var available atomic.Bool
			target := Target{Key: "late-" + mode, Type: TypeString, Loader: func(_ context.Context, p LoadParams) ([]Entry, error) {
				loads.Add(1)
				if !available.Load() {
					return nil, nil
				}
				return []Entry{{Key: p.Key, Value: "fresh"}}, nil
			}}
			key := prefix + target.Key
			newReader := func(store Store, opts ...Option) *Manager {
				t.Helper()
				m, err := NewManager(store, []Target{target}, append(opts, WithKeyPrefix(prefix))...)
				if err != nil {
					t.Fatal(err)
				}
				return m
			}
			read := func(ctx context.Context, m *Manager, wantFresh bool) <-chan error {
				done := make(chan error, 1)
				go func() {
					var value string
					result, err := m.GetOrRefresh(ctx, key, &value)
					if err == nil && wantFresh && (!result.Refreshed || result.State != LookupStateHit || value != "fresh") {
						err = errors.Errorf("late read = %+v, value=%q, want fresh hit", result, value)
					}
					done <- err
				}()
				return done
			}

			// 旧读者已 miss，但尚未抢锁。另一实例先完成一次空回源，随后数据源才有值。
			base := NewRedisStore(client)
			gate := &delayedAcquireStore{RedisStore: base, started: make(chan struct{}), release: make(chan struct{})}
			metrics := &recordingMetrics{}
			first := newReader(gate, WithMetrics(metrics))
			early := read(ctx, first, false)
			if err := waitForRefreshSignal(ctx, gate.started); err != nil {
				t.Fatal(err)
			}
			empty, err := newReader(base).GetOrRefresh(ctx, key, nil)
			if err != nil || empty.State != LookupStateMiss || !empty.Refreshed || loads.Load() != 1 {
				t.Fatalf("initial empty load = %+v, calls=%d, error=%v", empty, loads.Load(), err)
			}
			marker := first.refreshResultKey(key, nil, refreshOptions{missTriggered: true})
			owner, err := client.Get(ctx, marker).Result()
			if err != nil || owner == "" {
				t.Fatalf("missing initial owner: %v", err)
			}
			available.Store(true)

			// 新请求必须先采样到原 owner。跨实例时再暂停其抢锁，直接检查旧读者没有换代。
			next := &delayedAcquireStore{RedisStore: base, started: make(chan struct{}), release: make(chan struct{})}
			var late <-chan error
			if mode == "local" {
				waiter := &flightWaitContext{Context: ctx, joined: next.started, lookupTriggers: &metrics.lookupRefreshTriggered}
				late = read(waiter, first, true)
			} else {
				late = read(ctx, newReader(next), true)
			}
			if err := waitForRefreshSignal(ctx, next.started); err != nil {
				t.Fatal(err)
			}
			close(gate.release)
			if err := <-early; err != nil {
				t.Error(err)
			}
			if mode == "separate" {
				if current, err := client.Get(ctx, marker).Result(); err != nil || current != owner || loads.Load() != 1 {
					t.Errorf("reuse changed generation or reloaded: calls=%d, error=%v", loads.Load(), err)
				}
				close(next.release)
			}
			if err := <-late; err != nil {
				t.Error(err)
			}
			if value, err := client.Get(ctx, key).Result(); err != nil || value != "fresh" || loads.Load() != 2 {
				t.Fatalf("final value=%q, error=%v, Loader calls=%d, want fresh and two loads", value, err, loads.Load())
			}
		})
	}
}

// TestManagerSharedReadAfterRemoteCompletion 验证本地等待者不因复用外部结果而重复抢锁或发布虚假代际。
func TestManagerSharedReadAfterRemoteCompletion(t *testing.T) {
	server := runStandaloneRedis(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	testRemoteReadWaiters(t, client, defaultKeyPrefix)
}

// testRemoteReadWaiters 在模拟和真实 Redis 上复用相同的回源、等待与写回顺序。
func testRemoteReadWaiters(t *testing.T, client redis.UniversalClient, prefix string) {
	t.Helper()
	for _, tc := range []struct {
		name        string // name 同时隔离各场景的业务 key 和锁。
		empty       bool   // empty 表示首次回源无数据，下一次已有新值。
		allowMarker bool   // allowMarker 开启时初读不会采样完成代际。
	}{
		{name: "cached"},
		{name: "cached_with_marker", allowMarker: true},
		{name: "empty", empty: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			wait := func(signal <-chan struct{}) {
				t.Helper()
				if err := waitForRefreshSignal(ctx, signal); err != nil {
					t.Fatal(err)
				}
			}

			// 外部 owner 等两位读者加入同一轮才提交。第二次回源由独立实例发起。
			started, writing, resume := make(chan struct{}), make(chan struct{}), make(chan struct{})
			metrics := &recordingMetrics{}
			joined := &flightWaitContext{Context: ctx, joined: make(chan struct{}), lookupTriggers: &metrics.lookupRefreshTriggered}
			var loads atomic.Int32
			key := prefix + tc.name
			target := Target{
				Key: tc.name, Type: TypeString, TTL: time.Minute, AllowEmptyMarker: tc.allowMarker,
				Loader: func(ctx context.Context, p LoadParams) ([]Entry, error) {
					switch loads.Add(1) {
					case 1:
						close(started)
						if err := waitForRefreshSignal(ctx, joined.joined); err != nil {
							return nil, err
						}
						if tc.empty {
							return nil, nil
						}
						return []Entry{{Key: p.Key, Value: "visible"}}, nil
					case 2:
						close(writing)
						if err := waitForRefreshSignal(ctx, resume); err != nil {
							return nil, err
						}
						return []Entry{{Key: p.Key, Value: "fresh"}}, nil
					default:
						return nil, errors.New("unexpected extra Loader call")
					}
				},
			}
			newManager := func(store Store, opts ...Option) *Manager {
				t.Helper()
				m, err := NewManager(store, []Target{target}, append(opts, WithKeyPrefix(prefix))...)
				if err != nil {
					t.Fatal(err)
				}
				return m
			}
			base := NewRedisStore(client)
			owner := newManager(base)
			marker := owner.refreshResultKey(key, nil, refreshOptions{missTriggered: true})
			barrier := &reusedResultReadStore{
				fastOwnerBarrierStore: &fastOwnerBarrierStore{RedisStore: base, observed: make(chan struct{}), resume: make(chan struct{})},
				reuseKey:              marker,
				reuseRead:             make(chan struct{}),
				releaseReuse:          make(chan struct{}),
			}
			reader := newManager(barrier, WithMetrics(metrics), WithWait(5*time.Millisecond, 4))
			read := func(ctx context.Context, m *Manager, want string) <-chan error {
				done := make(chan error, 1)
				go func() {
					var value string
					got, err := m.GetOrRefresh(ctx, key, &value)
					state := LookupStateHit
					if want == "" {
						state = LookupStateMiss
					}
					if err == nil && (!got.Refreshed || got.State != state || value != want) {
						err = errors.Errorf("read = %+v, %q, want refreshed %s, %q", got, value, state, want)
					}
					done <- err
				}()
				return done
			}

			// A 观察到外部锁，B 加入 A，随后 A 读到完成标记但尚未交还给 Manager。
			want := "visible"
			if tc.empty {
				want = ""
			}
			initial := read(ctx, owner, want)
			wait(started)
			a := read(ctx, reader, want)
			wait(barrier.observed)
			b := read(joined, reader, want)
			if err := <-initial; err != nil {
				t.Fatal(err)
			}
			close(barrier.resume)
			wait(barrier.reuseRead)
			before, err := client.Get(ctx, marker).Result()
			if err != nil {
				t.Fatal(err)
			}

			var next <-chan error
			if tc.empty {
				// 新读者先采样旧空结果，等 A/B 返回再抢锁。没有真实回源就不应出现新代际。
				gate := &delayedAcquireStore{RedisStore: base, started: make(chan struct{}), release: resume}
				next = read(ctx, newManager(gate), "fresh")
				wait(gate.started)
			} else {
				// 主动刷新持锁时旧值一直可读，两位读者都应直接回读命中。
				writer := newManager(base)
				done := make(chan error, 1)
				go func() { done <- writer.RefreshByKey(ctx, key) }()
				next = done
				wait(writing)
			}
			close(barrier.releaseReuse)
			for _, result := range []<-chan error{a, b} {
				if err := <-result; err != nil {
					t.Error(err)
				}
			}
			if current, err := client.Get(ctx, marker).Result(); err != nil || current != before {
				t.Errorf("waiter changed the completion marker without loading data: %v", err)
			}
			// 两个本地请求只合并一轮。内部复查不重复计入初读和最终回读的四次访问。
			if rounds, reads := metrics.refresh.Load(), metrics.hit.Load()+metrics.miss.Load(); rounds != 1 || reads != 4 {
				t.Errorf("refresh rounds=%d, reads=%d, want 1 and 4", rounds, reads)
			}
			close(resume)
			if err := <-next; err != nil {
				t.Error(err)
			}
			if value, err := client.Get(ctx, key).Result(); err != nil || value != "fresh" || loads.Load() != 2 {
				t.Fatalf("final value=%q, err=%v, Loader calls=%d, want fresh and two loads", value, err, loads.Load())
			}
		})
	}
}

// TestManagerReusedResultRejectsDeletedEvidence 验证删除前捕获的复用依据不能通知删除后的新请求跳过回源。
func TestManagerReusedResultRejectsDeletedEvidence(t *testing.T) {
	for _, test := range []struct {
		name       string // name 区分复用依据和等待方式。
		generation bool   // generation 选择完成代际，关闭时复用缓存值。
		local      bool   // local 让新请求加入旧 Manager 的同一 flight。
	}{
		{"completed_generation", true, false},
		{"cached_value", false, false},
		{"local_generation", true, true},
		{"local_value", false, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			server := runStandaloneRedis(t)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = client.Close() })
			base := NewRedisStore(client)
			const prefix, key = "tc:reuse-delete:", "tc:reuse-delete:item"
			var loads atomic.Int64
			// 旧调用须先完成最终回读，避免新调用补回的值掩盖失效结果。
			resume := make(chan struct{})
			releaseWaiter := sync.OnceFunc(func() { close(resume) })
			defer releaseWaiter()
			target := Target{Index: "reuse-delete", Key: "reuse-delete:", Type: TypeString, TTL: time.Minute,
				Loader: func(ctx context.Context, params LoadParams) ([]Entry, error) {
					if loads.Add(1) > 1 {
						select {
						case <-resume:
						case <-ctx.Done():
							return nil, ctx.Err()
						}
					}
					return []Entry{{Key: params.Key, Value: "source-value"}}, nil
				},
			}
			store := &reusedResultReadStore{
				fastOwnerBarrierStore: &fastOwnerBarrierStore{RedisStore: base}, key: key, reuseKey: key,
				missRead: make(chan struct{}), reuseRead: make(chan struct{}),
				releaseMiss: make(chan struct{}), releaseReuse: make(chan struct{}),
			}
			releaseMiss := sync.OnceFunc(func() { close(store.releaseMiss) })
			releaseReuse := sync.OnceFunc(func() { close(store.releaseReuse) })
			defer releaseMiss()
			defer releaseReuse()
			options := []Option{WithScanFallback(true), WithWait(time.Millisecond, 1000)}
			metrics := &recordingMetrics{}
			old, err := NewManager(store, []Target{target}, append(options, WithMetrics(metrics))...)
			if err != nil {
				t.Fatal(err)
			}
			direct, err := NewManager(base, []Target{target}, options...)
			if err != nil {
				t.Fatal(err)
			}
			resultKey := old.refreshResultKey(key, nil, refreshOptions{missTriggered: true})
			if test.generation {
				store.reuseKey = resultKey
			}
			oldDone := make(chan error, 1)
			var oldResult LookupResult
			go func() {
				var err error
				oldResult, err = old.GetOrRefresh(ctx, key, nil)
				oldDone <- err
			}()
			select {
			case <-store.missRead:
			case <-ctx.Done():
				t.Fatal("old request did not finish its initial miss read")
			}
			if test.generation {
				_, err = direct.GetOrRefresh(ctx, key, nil)
			} else {
				err = direct.RefreshByKey(ctx, key)
			}
			if err != nil {
				t.Fatal(err)
			}
			if exists := client.Exists(ctx, resultKey).Val() == 1; exists != test.generation {
				t.Fatal("fixture published the wrong refresh result scope")
			}
			releaseMiss()
			select {
			case <-store.reuseRead:
			case <-ctx.Done():
				t.Fatal("old request did not capture its reuse evidence")
			}
			if err := direct.DeleteByPrefix(ctx, prefix); err != nil {
				t.Fatal(err)
			}
			if count, err := client.Exists(ctx, key, resultKey).Result(); err != nil || count != 0 {
				t.Fatalf("prefix deletion left %d business/result keys, error=%v", count, err)
			}

			// 新请求须在删除后实际加入旧 flight，或在另一实例观察到旧 owner。
			joined := make(chan struct{})
			waiter, waiterCtx := old, ctx
			if test.local {
				waiterCtx = &flightWaitContext{Context: ctx, joined: joined, lookupTriggers: &metrics.lookupRefreshTriggered}
			} else {
				waiterStore := &fastOwnerBarrierStore{RedisStore: base, observed: joined, resume: resume}
				waiter, err = NewManager(waiterStore, []Target{target}, options...)
				if err != nil {
					t.Fatal(err)
				}
			}
			var result LookupResult
			var value string
			waiterDone := make(chan error, 1)
			go func() {
				var err error
				result, err = waiter.GetOrRefresh(waiterCtx, key, &value)
				waiterDone <- err
			}()
			select {
			case <-joined:
			case <-ctx.Done():
				t.Fatal("post-delete request did not observe the old refresh owner")
			}
			releaseReuse()
			select {
			case err := <-oldDone:
				if err != nil {
					t.Fatalf("old request readback error = %v", err)
				}
			case <-ctx.Done():
				t.Fatal("old request did not finish its readback")
			}
			if oldResult.State != LookupStateMiss || !oldResult.Refreshed || (!test.local && loads.Load() != 1) {
				t.Errorf("old request = %+v, Loader calls=%d; want final readback miss", oldResult, loads.Load())
			}
			if count, err := client.Exists(ctx, resultKey).Result(); err != nil || count != 0 {
				t.Errorf("deleted evidence produced %d new completion markers, error=%v", count, err)
			}
			// 同实例的等待者此时可能已获取了下一轮锁。
			if count, err := client.Exists(ctx, old.lockKey(key)).Result(); err != nil || (!test.local && count != 0) {
				t.Errorf("old refresh lock count=%d, error=%v; want released", count, err)
			}
			releaseWaiter()
			select {
			case err := <-waiterDone:
				if err != nil {
					t.Fatalf("post-delete request error = %v", err)
				}
			case <-ctx.Done():
				t.Fatal("post-delete request did not finish")
			}
			if result.State != LookupStateHit || !result.Refreshed || value != "source-value" || loads.Load() != 2 {
				t.Fatalf("post-delete request = %+v, value=%q, Loader calls=%d; want refreshed hit after the second Loader", result, value, loads.Load())
			}
		})
	}
}
