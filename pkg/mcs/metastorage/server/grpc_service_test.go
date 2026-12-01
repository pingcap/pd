// Copyright 2026 TiKV Project Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/pingcap/kvproto/pkg/meta_storagepb"

	bs "github.com/tikv/pd/pkg/basicserver"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/grpcutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/testutil"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

type watchServingServer struct{ bs.Server }

func (*watchServingServer) IsServing() bool { return true }

type metaWatchStream struct {
	grpc.ServerStream
	ctx  context.Context
	send func(*meta_storagepb.WatchResponse) error
}

func (s *metaWatchStream) Context() context.Context { return s.ctx }

func (s *metaWatchStream) Send(response *meta_storagepb.WatchResponse) error {
	return s.send(response)
}

func newWatchTestService(t *testing.T, timeout time.Duration) (*Service, context.Context) {
	t.Helper()
	_, client, cleanup := etcdutil.NewTestEtcdCluster(t, 1, nil)
	t.Cleanup(cleanup)
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	t.Cleanup(cancel)
	ctx = metadata.NewIncomingContext(ctx, metadata.Pairs(grpcutil.WatchCompactionRecoveryMetadataKey, "true"))
	return &Service{ctx: ctx, manager: &Manager{srv: &watchServingServer{}, client: client}}, ctx
}

func receiveWatch[T any](t *testing.T, ctx context.Context, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-ctx.Done():
		t.Fatal("timed out waiting for watch: ", ctx.Err())
		var zero T
		return zero
	}
}

type observedWatchStream struct {
	grpc.ClientStream
	resume  <-chan struct{}
	done    <-chan struct{}
	observe func(*etcdserverpb.WatchResponse)
}

func (s *observedWatchStream) RecvMsg(message any) error {
	if s.resume != nil {
		select {
		case <-s.resume:
		case <-s.done:
			return context.Canceled
		}
	}
	if err := s.ClientStream.RecvMsg(message); err != nil {
		return err
	}
	s.observe(message.(*etcdserverpb.WatchResponse))
	return nil
}

func TestWatchResumesAfterConnectionLoss(t *testing.T) {
	for _, tc := range []struct {
		name      string
		history   bool
		compacted bool
		legacy    bool
	}{
		{name: "before first event"},
		{name: "between historical batches", history: true},
		{name: "compacted while disconnected", compacted: true},
		{name: "legacy before first event", legacy: true},
		{name: "legacy between historical batches", history: true, legacy: true},
		{name: "legacy compacted while disconnected", compacted: true, legacy: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			service, ctx := newWatchTestService(t, 30*time.Second)
			if tc.legacy {
				ctx = metadata.NewIncomingContext(ctx, nil)
			}
			client := service.manager.client
			var revisions []int64
			write := func() {
				value := strconv.Itoa(len(revisions))
				response, err := client.Txn(ctx).Then(clientv3.OpPut("/ms/watch/reconnect/a", value), clientv3.OpPut("/ms/watch/reconnect/b", value)).Commit()
				re.NoError(err)
				revisions = append(revisions, response.Header.Revision)
			}
			var startRevision int64
			if tc.history {
				// etcd sends at most 1000 historical revisions in one batch.
				for range 1002 {
					write()
				}
				startRevision = revisions[0]
			}
			if startRevision == 0 {
				_, err := client.Put(ctx, "/ms/watch/reconnect/a", "existing")
				re.NoError(err)
			}
			resume := make(chan struct{})
			observed := make(chan *etcdserverpb.WatchResponse, 1)
			var connection atomic.Pointer[net.TCPConn]
			var attempts atomic.Int64
			watchClient, err := clientv3.New(clientv3.Config{
				Endpoints: client.Endpoints(), DialTimeout: 5 * time.Second,
				DialOptions: []grpc.DialOption{
					grpc.WithContextDialer(func(ctx context.Context, address string) (net.Conn, error) {
						conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", address)
						if err == nil {
							connection.Store(conn.(*net.TCPConn))
						}
						return conn, err
					}),
					grpc.WithChainStreamInterceptor(func(ctx context.Context, desc *grpc.StreamDesc, conn *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
						stream, err := streamer(ctx, desc, conn, method, opts...)
						if err != nil || method != "/etcdserverpb.Watch/Watch" || attempts.Add(1) != 1 {
							return stream, err
						}
						observedStream := &observedWatchStream{ClientStream: stream, done: ctx.Done()}
						observedStream.observe = func(response *etcdserverpb.WatchResponse) {
							if (startRevision == 0 && response.Created) || (startRevision != 0 && len(response.Events) > 0) {
								// Hold the next receive until the real TCP connection is cut.
								observedStream.resume = resume
								observed <- response
							}
						}
						return observedStream, nil
					}),
				},
			})
			re.NoError(err)
			defer watchClient.Close()
			service.manager.client = watchClient
			completed := errors.New("received all revisions")
			var events []*meta_storagepb.Event
			var compacted *meta_storagepb.WatchResponse
			expectedEvents := (len(revisions) + 1) * 2
			result := make(chan error, 1)
			go func() {
				result <- service.Watch(&meta_storagepb.WatchRequest{
					Key: []byte("/ms/watch/reconnect/"), RangeEnd: []byte(clientv3.GetPrefixRangeEnd("/ms/watch/reconnect/")), StartRevision: startRevision, PrevKv: true,
				}, &metaWatchStream{ctx: ctx, send: func(response *meta_storagepb.WatchResponse) error {
					if response.Header.GetError() != nil {
						compacted = response
					}
					events = append(events, response.Events...)
					if len(events) == expectedEvents {
						return completed
					}
					return nil
				}})
			}()
			boundary := receiveWatch(t, ctx, observed)
			if len(boundary.Events) > 0 {
				re.Less(boundary.Events[len(boundary.Events)-1].Kv.ModRevision+1, boundary.Header.Revision)
			}
			re.NoError(connection.Load().Close())
			write()
			if tc.compacted {
				write()
				_, err := client.Compact(ctx, revisions[len(revisions)-1])
				re.NoError(err)
			}
			close(resume)
			err = receiveWatch(t, ctx, result)
			if tc.compacted {
				re.ErrorIs(err, rpctypes.ErrCompacted)
			} else {
				re.ErrorIs(err, completed)
			}
			re.GreaterOrEqual(attempts.Load(), int64(2))
			if tc.compacted {
				re.Empty(events)
				re.NotNil(compacted)
				re.Equal(meta_storagepb.ErrorType_DATA_COMPACTED, compacted.Header.Error.Type)
				re.Equal(revisions[len(revisions)-1], compacted.CompactRevision)
				return
			}
			re.Len(events, len(revisions)*2)
			for i, revision := range revisions {
				for j, key := range []string{"/ms/watch/reconnect/a", "/ms/watch/reconnect/b"} {
					event := events[i*2+j]
					re.Equal(meta_storagepb.Event_PUT, event.Type)
					re.Equal(key, string(event.Kv.Key))
					re.Equal(strconv.Itoa(i), string(event.Kv.Value))
					re.Equal(revision, event.Kv.ModRevision)
					if i > 0 {
						re.Equal(strconv.Itoa(i-1), string(event.PrevKv.Value))
					}
				}
			}
		})
	}
}

func TestWatchPreservesRevisionAndPreviousValue(t *testing.T) {
	re := require.New(t)
	service, ctx := newWatchTestService(t, 10*time.Second)
	client := service.manager.client
	put, err := client.Put(ctx, "/ms/watch/key", "previous")
	re.NoError(err)
	deleted, err := client.Delete(ctx, "/ms/watch/key")
	re.NoError(err)
	request := &meta_storagepb.WatchRequest{
		Key: []byte("/ms/watch/"), RangeEnd: []byte(clientv3.GetPrefixRangeEnd("/ms/watch/")), StartRevision: put.Header.Revision, PrevKv: true,
	}
	completed := errors.New("received deletion")
	var events []*meta_storagepb.Event
	err = service.Watch(request, &metaWatchStream{ctx: ctx, send: func(response *meta_storagepb.WatchResponse) error {
		events = append(events, response.Events...)
		if response.Header.Revision == deleted.Header.Revision {
			return completed
		}
		return nil
	}})
	re.ErrorIs(err, completed)
	re.Len(events, 2)
	re.Equal(put.Header.Revision, events[0].Kv.ModRevision)
	re.Equal(deleted.Header.Revision, events[1].Kv.ModRevision)
	re.Equal(meta_storagepb.Event_DELETE, events[1].Type)
	re.Equal([]byte("previous"), events[1].PrevKv.Value)

	_, err = client.Compact(ctx, deleted.Header.Revision)
	re.NoError(err)
	var compacted *meta_storagepb.WatchResponse
	err = service.Watch(request, &metaWatchStream{ctx: ctx, send: func(response *meta_storagepb.WatchResponse) error {
		compacted = response
		return nil
	}})
	re.ErrorIs(err, rpctypes.ErrCompacted)
	re.NotNil(compacted)
	re.Equal(meta_storagepb.ErrorType_DATA_COMPACTED, compacted.Header.Error.Type)
	re.Equal(deleted.Header.Revision, compacted.CompactRevision)
}

func TestWatchSlowConsumerPreservesEvents(t *testing.T) {
	for _, mode := range []string{"replay", "replay compacted", "legacy compacted"} {
		t.Run(mode, func(t *testing.T) {
			re := require.New(t)
			service, ctx := newWatchTestService(t, 30*time.Second)
			legacy := mode == "legacy compacted"
			compacted := mode != "replay"
			if legacy {
				ctx = metadata.NewIncomingContext(ctx, nil)
			}
			client := service.manager.client
			var streams atomic.Int64
			paused := make(chan struct{})
			const watchers, slowWatchers, updates = 32, 16, 256
			upstreamCaughtUp := make(chan struct{}, watchers)
			var pauseOnce sync.Once
			watchClient, err := clientv3.New(clientv3.Config{
				Endpoints: client.Endpoints(), DialTimeout: 5 * time.Second,
				DialOptions: []grpc.DialOption{grpc.WithChainStreamInterceptor(func(ctx context.Context, desc *grpc.StreamDesc, conn *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
					stream, err := streamer(ctx, desc, conn, method, opts...)
					if err != nil || method != "/etcdserverpb.Watch/Watch" {
						return stream, err
					}
					streams.Add(1)
					return &observedWatchStream{ClientStream: stream, observe: func(response *etcdserverpb.WatchResponse) {
						if response.Canceled && response.WatchId < 16 {
							pauseOnce.Do(func() { close(paused) })
						}
						if legacy {
							for _, event := range response.Events {
								if string(event.Kv.Value) == strconv.Itoa(updates-1) {
									upstreamCaughtUp <- struct{}{}
								}
							}
						}
					}}, nil
				})},
			})
			re.NoError(err)
			defer watchClient.Close()
			put, err := client.Put(ctx, "/ms/watch/slow", "0")
			re.NoError(err)
			service.manager.client = watchClient
			started, caughtUp := make(chan struct{}, watchers), make(chan int, watchers)
			released := make(chan struct{})
			var release sync.Once
			defer release.Do(func() { close(released) })
			completed := errors.New("received all updates")
			compactedResponses := make([]*meta_storagepb.WatchResponse, slowWatchers)
			events := make([][]*meta_storagepb.Event, watchers)
			results := make(chan error, watchers)
			start := func(index int) {
				go func() {
					results <- service.Watch(&meta_storagepb.WatchRequest{Key: []byte("/ms/watch/slow"), StartRevision: put.Header.Revision, PrevKv: true}, &metaWatchStream{ctx: ctx, send: func(response *meta_storagepb.WatchResponse) error {
						if index < slowWatchers && response.Header.GetError() != nil {
							compactedResponses[index] = response
						}
						if len(events[index]) == 0 {
							started <- struct{}{}
							if index < slowWatchers {
								select {
								case <-released:
								case <-ctx.Done():
									return ctx.Err()
								}
							}
						}
						events[index] = append(events[index], response.Events...)
						for _, event := range response.Events {
							if string(event.Kv.Value) == strconv.Itoa(updates-1) {
								caughtUp <- index
							}
						}
						if len(events[index]) >= updates+1 {
							return completed
						}
						return nil
					}})
				}()
				receiveWatch(t, ctx, started)
			}
			// Register the blocked senders before the healthy senders.
			for i := range watchers {
				start(i)
			}
			re.Equal(int64(1), streams.Load(), "concurrent watches must share their upstream RPC")
			for i := 1; i < updates; i++ {
				_, err := client.Put(ctx, "/ms/watch/slow", strconv.Itoa(i))
				re.NoError(err)
			}
			if legacy {
				// Compaction cannot invalidate events already buffered by the native client.
				for range watchers {
					receiveWatch(t, ctx, upstreamCaughtUp)
				}
				select {
				case <-paused:
					t.Fatal("legacy subscription was canceled under backpressure")
				default:
				}
			} else {
				receiveWatch(t, ctx, paused)
			}
			for range watchers - slowWatchers {
				index := receiveWatch(t, ctx, caughtUp)
				re.GreaterOrEqual(index, slowWatchers, "healthy senders must catch up while slow senders are blocked")
			}
			re.Equal(int64(1), streams.Load(), "pausing one watch must not close the shared RPC")
			remaining := watchers
			if compacted {
				current, err := client.Get(ctx, "/ms/watch/slow")
				re.NoError(err)
				_, err = client.Compact(ctx, current.Header.Revision)
				re.NoError(err)
			}
			release.Do(func() { close(released) })
			if compacted && !legacy {
				for range slowWatchers {
					err := receiveWatch(t, ctx, results)
					re.ErrorIs(err, rpctypes.ErrCompacted)
				}
				remaining -= slowWatchers
			} else {
				for range slowWatchers {
					index := receiveWatch(t, ctx, caughtUp)
					re.Less(index, slowWatchers)
				}
			}
			_, err = client.Put(ctx, "/ms/watch/slow", strconv.Itoa(updates))
			re.NoError(err)
			for range remaining {
				err := receiveWatch(t, ctx, results)
				re.ErrorIs(err, completed)
			}
			for index, received := range events {
				if compacted && !legacy && index < slowWatchers {
					response := compactedResponses[index]
					re.NotNil(response)
					re.Equal(meta_storagepb.ErrorType_DATA_COMPACTED, response.Header.GetError().GetType())
					re.NotEmpty(received)
					re.Less(len(received), updates+1)
				} else {
					re.Len(received, updates+1)
				}
				for i, event := range received {
					re.Equal(strconv.Itoa(i), string(event.Kv.Value))
					if i > 0 {
						re.Greater(event.Kv.ModRevision, received[i-1].Kv.ModRevision)
						re.Equal(strconv.Itoa(i-1), string(event.PrevKv.Value))
					}
				}
			}
		})
	}
}

func TestWatchPermissionFailureDoesNotInterruptOtherWatches(t *testing.T) {
	re := require.New(t)
	service, ctx := newWatchTestService(t, 30*time.Second)
	client := service.manager.client
	_, err := client.UserAdd(ctx, "root", "root-password")
	re.NoError(err)
	_, err = client.UserGrantRole(ctx, "root", "root")
	re.NoError(err)
	_, err = client.UserAdd(ctx, "watcher", "watch-password")
	re.NoError(err)
	_, err = client.RoleAdd(ctx, "watch-reader")
	re.NoError(err)
	_, err = client.RoleGrantPermission(ctx, "watch-reader", "/ms/watch/allowed", "", clientv3.PermissionType(clientv3.PermRead))
	re.NoError(err)
	_, err = client.UserGrantRole(ctx, "watcher", "watch-reader")
	re.NoError(err)
	put, err := client.Put(ctx, "/ms/watch/allowed", "before")
	re.NoError(err)
	_, err = client.AuthEnable(ctx)
	re.NoError(err)
	root, err := clientv3.New(clientv3.Config{Endpoints: client.Endpoints(), Username: "root", Password: "root-password", DialTimeout: 5 * time.Second})
	re.NoError(err)
	defer root.Close()
	watchClient, err := clientv3.New(clientv3.Config{Endpoints: client.Endpoints(), Username: "watcher", Password: "watch-password", DialTimeout: 5 * time.Second})
	re.NoError(err)
	defer watchClient.Close()
	service.manager.client = watchClient
	started := make(chan struct{})
	result := make(chan error, 1)
	completed := errors.New("received authorized update")
	var events []*meta_storagepb.Event
	go func() {
		result <- service.Watch(&meta_storagepb.WatchRequest{Key: []byte("/ms/watch/allowed"), StartRevision: put.Header.Revision}, &metaWatchStream{ctx: ctx, send: func(response *meta_storagepb.WatchResponse) error {
			events = append(events, response.Events...)
			if len(events) == 1 {
				close(started)
			}
			if len(events) == 2 {
				return completed
			}
			return nil
		}})
	}()
	receiveWatch(t, ctx, started)
	var denied *meta_storagepb.WatchResponse
	err = service.Watch(&meta_storagepb.WatchRequest{Key: []byte("/ms/watch/denied")}, &metaWatchStream{ctx: ctx, send: func(response *meta_storagepb.WatchResponse) error {
		denied = response
		return nil
	}})
	re.ErrorContains(err, "permission denied")
	re.NotNil(denied)
	re.Equal(meta_storagepb.ErrorType_UNKNOWN, denied.Header.GetError().GetType())
	_, err = root.Put(ctx, "/ms/watch/allowed", "after")
	re.NoError(err)
	err = receiveWatch(t, ctx, result)
	re.ErrorIs(err, completed)
	re.Len(events, 2)
	re.Equal("before", string(events[0].Kv.Value))
	re.Equal("after", string(events[1].Kv.Value))
}

func TestWatchLargeHistoricalResponse(t *testing.T) {
	re := require.New(t)
	service, ctx := newWatchTestService(t, 20*time.Second)
	client := service.manager.client
	const count = 20
	value := string(make([]byte, 1<<20))
	var firstRevision int64
	for i := range count {
		put, err := client.Put(ctx, "/ms/watch/history/"+strconv.Itoa(i), value)
		re.NoError(err)
		if i == 0 {
			firstRevision = put.Header.Revision
		}
	}
	completed := errors.New("received historical batch")
	var events []*meta_storagepb.Event
	err := service.Watch(&meta_storagepb.WatchRequest{
		Key: []byte("/ms/watch/history/"), RangeEnd: []byte(clientv3.GetPrefixRangeEnd("/ms/watch/history/")), StartRevision: firstRevision,
	}, &metaWatchStream{ctx: ctx, send: func(response *meta_storagepb.WatchResponse) error {
		events = response.Events
		return completed
	}})
	re.ErrorIs(err, completed)
	re.Len(events, count)
	for i, event := range events {
		re.Equal("/ms/watch/history/"+strconv.Itoa(i), string(event.Kv.Key))
		re.Equal(value, string(event.Kv.Value))
		re.Equal(firstRevision+int64(i), event.Kv.ModRevision)
	}
}

func TestValidateMetaStorageAccess(t *testing.T) {
	labelPrefix := strings.TrimSuffix(keypath.RegionLabelPathPrefix(), "/")
	for _, tc := range []struct {
		name    string
		key     string
		end     string
		allowed bool
	}{
		{name: "service discovery", key: "/ms/42/router/registry/address", allowed: true},
		{name: "timestamp read", key: "/ms/42/tso/00001/gta/timestamp", allowed: true},
		{name: "resource group", key: "resource_group/settings/default", allowed: true},
		{name: "controller", key: "resource_group/controller", allowed: true},
		{name: "keyspace resource group", key: "resource_group/keyspace/settings/1/default", allowed: true},
		{name: "backup checkpoint", key: "/tidb/br-stream/storage-checkpoint/task/1", allowed: true},
		{name: "region label", key: labelPrefix + "/rule", allowed: true},
		{name: "region label prefix", key: labelPrefix, end: fmt.Sprintf("/pd/%d/region_labem", keypath.ClusterID()), allowed: true},
		{name: "discovery prefix", key: "/ms/42/router/registry/", end: "/ms/42/router/registry0", allowed: true},
		{name: "settings prefix", key: "resource_group/settings", end: "resource_group/settingt", allowed: true},
		{name: "whole discovery namespace", key: "/ms/", end: "/ms0", allowed: true},
		{name: "whole resource namespace", key: "resource_group/", end: "resource_group0", allowed: true},
		{name: "backup snapshot prefix", key: "/tidb/br-stream", end: "/tidb/br-strean", allowed: true},
		{name: "binary suffix", key: "/ms/\xff\xff", end: "/ms0", allowed: true},
		{name: "literal dot segments", key: "/ms/../pd/42/leader", allowed: true},
		{name: "empty key"},
		{name: "whole keyspace", end: "\x00"},
		{name: "root", key: "/"},
		{name: "pd election", key: "/pd/42/leader"},
		{name: "raft", key: "/raft/42/meta"},
		{name: "encryption keys", key: "encryption_keys"},
		{name: "unscoped key", key: "test"},
		{name: "discovery lookalike", key: "/ms_evil/42"},
		{name: "resource group lookalike", key: "resource_group_evil/settings"},
		{name: "backup sibling", key: "/tidb/br-strean"},
		{name: "other cluster labels", key: fmt.Sprintf("/pd/%d/region_label/rule", keypath.ClusterID()+1)},
		{name: "region label sibling", key: fmt.Sprintf("/pd/%d/region_labem", keypath.ClusterID())},
		{name: "cross namespace", key: "/ms/42/", end: "resource_group/settings"},
		{name: "unbounded discovery", key: "/ms/42/", end: "\x00"},
		{name: "unbounded resources", key: "resource_group/", end: "\x00"},
		{name: "unbounded backup", key: "/tidb/br-stream", end: "\x00"},
		{name: "unbounded region labels", key: labelPrefix, end: "\x00"},
		{name: "past region label boundary", key: labelPrefix, end: fmt.Sprintf("/pd/%d/region_labem\x00", keypath.ClusterID())},
		{name: "past exclusive boundary", key: "/ms/", end: "/ms0\x00"},
		{name: "reversed range", key: "resource_group/z", end: "resource_group/a"},
		{name: "empty range", key: "resource_group/a", end: "resource_group/a"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateMetaStorageAccess([]byte(tc.key), []byte(tc.end))
			if tc.allowed {
				require.NoError(t, err)
			} else {
				require.Equal(t, codes.PermissionDenied, status.Code(err))
			}
		})
	}
}

func TestValidateMetaStorageWriteAccess(t *testing.T) {
	for _, tc := range []struct {
		name    string
		key     string
		allowed bool
	}{
		{name: "timestamp", key: keypath.TimestampPath(1)},
		{name: "default tso primary", key: "/ms/42/tso/00000/primary"},
		{name: "service registry", key: "/ms/42/router/registry/address"},
		{name: "discovery root", key: "/ms/"},
		{name: "binary discovery suffix", key: "/ms/\xff"},
		{name: "controller", key: "resource_group/controller"},
		{name: "resource group settings", key: "resource_group/settings/default"},
		{name: "resource group state", key: "resource_group/states/default"},
		{name: "keyspace resource group", key: "resource_group/keyspace/settings/42/default"},
		{name: "backup checkpoint", key: "/tidb/br-stream/storage-checkpoint/task/1", allowed: true},
		{name: "backup prefix", key: "/tidb/br-stream", allowed: true},
		{name: "backup sibling", key: "/tidb/br-strean"},
		{name: "region label", key: keypath.RegionLabelPathPrefix() + "rule"},
		{name: "outside allowed namespaces", key: "/pd/42/leader"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateMetaStorageWriteAccess([]byte(tc.key))
			if tc.allowed {
				require.NoError(t, err)
			} else {
				require.Equal(t, codes.PermissionDenied, status.Code(err))
			}
		})
	}
}

func TestValidateMetaStorageAccessClusterID(t *testing.T) {
	previousID := keypath.ClusterID()
	t.Cleanup(func() { keypath.SetClusterID(previousID) })
	keypath.SetClusterID(42)
	require.NoError(t, validateMetaStorageAccess([]byte("/pd/42/region_label/rule"), nil))

	keypath.SetClusterID(43)
	require.Equal(t, codes.PermissionDenied, status.Code(validateMetaStorageAccess([]byte("/pd/42/region_label/rule"), nil)))
	require.NoError(t, validateMetaStorageAccess([]byte("/pd/43/region_label/rule"), nil))
}

func TestValidateMetaStorageAccessAllocations(t *testing.T) {
	for _, tc := range []struct {
		name, key, end string
		write          bool
	}{
		{name: "read key", key: "/ms/" + strings.Repeat("x", 4096)},
		{name: "read range", key: "/ms/", end: "/ms/" + strings.Repeat("x", 4096)},
		{name: "write key", key: "/tidb/br-stream/" + strings.Repeat("x", 4096), write: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key, end := []byte(tc.key), []byte(tc.end)
			var err error
			allocations := testing.AllocsPerRun(100, func() {
				if tc.write {
					err = validateMetaStorageWriteAccess(key)
				} else {
					err = validateMetaStorageAccess(key, end)
				}
			})
			require.NoError(t, err)
			require.Zero(t, allocations)
		})
	}
}
