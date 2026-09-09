package tablecache

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// reusedResultReadStore 暂停已经读到的 miss 和复用依据，让删除发生在读取证据与发布标记之间。
type reusedResultReadStore struct {
	*RedisStore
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

// TestManagerReusedResultRejectsDeletedEvidence 验证删除前捕获的复用依据不能通知删除后的新请求跳过回源。
func TestManagerReusedResultRejectsDeletedEvidence(t *testing.T) {
	for _, reuse := range []string{"completed_generation", "cached_value"} {
		t.Run(reuse, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(testContext(), 5*time.Second)
			defer cancel()
			server := runStandaloneRedis(t)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = client.Close() })
			base := NewRedisStore(client)
			const prefix, key = "tc:reuse-delete:", "tc:reuse-delete:item"
			var loads atomic.Int64
			target := Target{Index: "reuse-delete", Key: "reuse-delete:", Type: TypeString, TTL: time.Minute,
				Loader: func(_ context.Context, params LoadParams) ([]Entry, error) {
					loads.Add(1)
					return []Entry{{Key: params.Key, Value: "source-value"}}, nil
				},
			}
			store := &reusedResultReadStore{
				RedisStore: base, key: key, reuseKey: key,
				missRead: make(chan struct{}), reuseRead: make(chan struct{}),
				releaseMiss: make(chan struct{}), releaseReuse: make(chan struct{}),
			}
			releaseMiss := sync.OnceFunc(func() { close(store.releaseMiss) })
			releaseReuse := sync.OnceFunc(func() { close(store.releaseReuse) })
			defer releaseMiss()
			defer releaseReuse()
			options := []Option{WithScanFallback(true), WithWait(time.Millisecond, 1000)}
			old, err := NewManager(store, []Target{target}, options...)
			if err != nil {
				t.Fatal(err)
			}
			direct, err := NewManager(base, []Target{target}, options...)
			if err != nil {
				t.Fatal(err)
			}
			resultKey := old.refreshResultKey(key, nil, refreshOptions{missTriggered: true})
			if reuse == "completed_generation" {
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
			if reuse == "completed_generation" {
				_, err = direct.GetOrRefresh(ctx, key, nil)
			} else {
				err = direct.RefreshByKey(ctx, key)
			}
			if err != nil {
				t.Fatal(err)
			}
			if exists := client.Exists(ctx, resultKey).Val() == 1; exists != (reuse == "completed_generation") {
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

			// 新请求必须在删除成功后 miss 并实际观察旧请求的 owner，才能证明完成标记不会跨删除传播。
			waiterStore := &fastOwnerBarrierStore{RedisStore: base, observed: make(chan struct{}), resume: make(chan struct{})}
			releaseWaiter := sync.OnceFunc(func() { close(waiterStore.resume) })
			defer releaseWaiter()
			waiter, err := NewManager(waiterStore, []Target{target}, options...)
			if err != nil {
				t.Fatal(err)
			}
			var result LookupResult
			var value string
			waiterDone := make(chan error, 1)
			go func() {
				var err error
				result, err = waiter.GetOrRefresh(ctx, key, &value)
				waiterDone <- err
			}()
			select {
			case <-waiterStore.observed:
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
			if oldResult.State != LookupStateMiss || !oldResult.Refreshed || loads.Load() != 1 {
				t.Errorf("old request = %+v, Loader calls=%d; want final readback miss without another Loader", oldResult, loads.Load())
			}
			if count, err := client.Exists(ctx, resultKey).Result(); err != nil || count != 0 {
				t.Errorf("deleted evidence produced %d new completion markers, error=%v", count, err)
			}
			if count, err := client.Exists(ctx, old.lockKey(key)).Result(); err != nil || count != 0 {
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
