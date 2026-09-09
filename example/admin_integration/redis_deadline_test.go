package main

import (
	"context"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Is999/go-utils/errors"
	tablecache "github.com/Is999/table-cache"
	miniredisserver "github.com/alicebob/miniredis/v2/server"
)

// TestRedisClientReadDeadline 验证 Redis 停响应时按请求期限返回，恢复后仍可读取。
func TestRedisClientReadDeadline(t *testing.T) {
	for _, mode := range []string{"single", "cluster"} {
		t.Run(mode, func(t *testing.T) {
			server := runStandaloneRedis(t)
			key := "deadline:{request}:value"
			received := make(chan struct{})
			release := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			var stall atomic.Bool
			server.Server().SetPreHook(func(peer *miniredisserver.Peer, command string, args ...string) bool {
				if strings.EqualFold(command, "cluster") && len(args) == 1 && strings.EqualFold(args[0], "shards") {
					// 声明单 master 的完整槽位；拓扑发现与后续读取均经过真实 TCP 连接。
					peer.WriteLen(1)
					peer.WriteMapLen(2)
					peer.WriteBulk("slots")
					peer.WriteLen(2)
					peer.WriteInt(0)
					peer.WriteInt(16383)
					peer.WriteBulk("nodes")
					peer.WriteLen(1)
					peer.WriteMapLen(4)
					peer.WriteBulk("id")
					peer.WriteBulk("master")
					peer.WriteBulk("endpoint")
					peer.WriteBulk("127.0.0.1")
					peer.WriteBulk("port")
					peer.WriteInt(server.Server().Addr().Port)
					peer.WriteBulk("role")
					peer.WriteBulk("master")
					return true
				}
				// 只暂停首次 GET，后续请求用于验证同一客户端能够恢复。
				if strings.EqualFold(command, "get") && len(args) == 1 && args[0] == key && stall.Swap(false) {
					close(received)
					<-release
				}
				return false
			})
			client, err := newRedisClient(Config{
				HTTPAddr: "127.0.0.1:0", RedisType: mode,
				RedisAddrs: []string{server.Addr()}, RedisPoolSize: 2,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = client.Close() })
			t.Cleanup(unblock)
			manager, err := tablecache.NewManager(tablecache.NewRedisStore(client), []tablecache.Target{{
				Index: "deadline", Key: "{request}:value", Type: tablecache.TypeString,
			}}, tablecache.WithKeyPrefix("deadline:"))
			if err != nil {
				t.Fatal(err)
			}
			if err := client.Set(testContext(), key, "preserved", 0).Err(); err != nil {
				t.Fatal(err)
			}

			ctx, cancel := context.WithTimeout(testContext(), 150*time.Millisecond)
			defer cancel()
			stall.Store(true)
			value := "unchanged"
			done := make(chan error, 1)
			go func() {
				_, err := manager.GetState(ctx, key, &value)
				done <- err
			}()
			// 先确认请求到达 Redis，避免把拨号失败误判为读超时。
			select {
			case <-received:
			case <-time.After(time.Second):
				t.Fatal("read did not reach the server")
			}
			// 断言窗口宽于请求期限，只为容纳调度抖动。
			select {
			case err = <-done:
			case <-time.After(time.Second):
				t.Error("read exceeded the request deadline while waiting for Redis")
				unblock()
				select {
				case err = <-done:
				case <-time.After(5 * time.Second):
					t.Fatal("read did not finish after the server resumed")
				}
			}
			unblock()
			if timeout, ok := errors.AsType[net.Error](err); !errors.Is(err, context.DeadlineExceeded) && (!ok || !timeout.Timeout()) {
				t.Errorf("read error = %v, want a deadline or network timeout", err)
			}
			if value != "unchanged" {
				t.Errorf("timed-out read changed destination to %q", value)
			}

			// 解除服务端暂停后，新请求仍能读取原业务值。
			resumeCtx, resumeCancel := context.WithTimeout(testContext(), 5*time.Second)
			defer resumeCancel()
			result, err := manager.GetState(resumeCtx, key, &value)
			if err != nil || result.State != tablecache.LookupStateHit || value != "preserved" {
				t.Fatalf("read after recovery = %+v, %q, %v", result, value, err)
			}
		})
	}
}
