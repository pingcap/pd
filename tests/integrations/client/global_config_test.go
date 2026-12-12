// Copyright 2023 TiKV Project Authors.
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

package client_test

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/log"

	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/pkg/caller"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/syncutil"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/server"
	"github.com/tikv/pd/tests"
)

const globalConfigPath = "/global/config/"

type testReceiver struct {
	ctx     context.Context
	changes chan []*pdpb.GlobalConfigItem
	grpc.ServerStream
}

func (s testReceiver) Send(m *pdpb.WatchGlobalConfigResponse) error {
	log.Info("received", zap.Any("received", m.GetChanges()))
	select {
	case s.changes <- m.GetChanges():
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

func (s testReceiver) Context() context.Context {
	return s.ctx
}

type globalConfigTestSuite struct {
	suite.Suite
	ctx     context.Context
	cancel  context.CancelFunc
	cluster *tests.TestCluster
	server  *server.GrpcServer
	client  pd.Client
	mu      syncutil.Mutex
}

func TestGlobalConfigTestSuite(t *testing.T) {
	suite.Run(t, new(globalConfigTestSuite))
}

func (suite *globalConfigTestSuite) SetupSuite() {
	re := suite.Require()
	var err error
	suite.ctx, suite.cancel = context.WithCancel(context.Background())

	suite.cluster, err = tests.NewTestCluster(suite.ctx, 1)
	re.NoError(err)
	err = suite.cluster.RunInitialServers()
	re.NoError(err)

	leaderName := suite.cluster.WaitLeader()
	re.NotEmpty(leaderName)
	gsi := suite.cluster.GetLeaderServer().GetServer()
	suite.server = &server.GrpcServer{Server: gsi}
	addr := suite.server.GetAddr()
	suite.client, err = pd.NewClientWithContext(suite.server.Context(),
		caller.TestComponent,
		[]string{addr}, pd.SecurityOption{},
	)
	re.NoError(err)
}

func (suite *globalConfigTestSuite) TearDownSuite() {
	suite.client.Close()
	suite.cancel()
	suite.cluster.Destroy()
}

func getEtcdPath(configPath string) string {
	return globalConfigPath + configPath
}

func (suite *globalConfigTestSuite) TestLoadWithoutNames() {
	re := suite.Require()
	defer func() {
		// clean up
		_, err := suite.server.GetClient().Delete(suite.server.Context(), getEtcdPath("test"))
		re.NoError(err)
	}()
	r, err := suite.server.GetClient().Put(suite.server.Context(), getEtcdPath("test"), "test")
	re.NoError(err)
	res, err := suite.server.LoadGlobalConfig(suite.server.Context(), &pdpb.LoadGlobalConfigRequest{
		ConfigPath: globalConfigPath,
	})
	re.NoError(err)
	re.Len(res.Items, 1)
	suite.LessOrEqual(r.Header.GetRevision(), res.Revision)
	re.Equal("test", string(res.Items[0].Payload))
}

func (suite *globalConfigTestSuite) TestLoadWithoutConfigPath() {
	re := suite.Require()
	defer func() {
		// clean up
		_, err := suite.server.GetClient().Delete(suite.server.Context(), getEtcdPath("source_id"))
		re.NoError(err)
	}()
	_, err := suite.server.GetClient().Put(suite.server.Context(), getEtcdPath("source_id"), "1")
	re.NoError(err)
	res, err := suite.server.LoadGlobalConfig(suite.server.Context(), &pdpb.LoadGlobalConfigRequest{
		Names: []string{"source_id"},
	})
	re.NoError(err)
	re.Len(res.Items, 1)
	re.Equal([]byte("1"), res.Items[0].Payload)
}

func (suite *globalConfigTestSuite) TestRejectInvalidConfigPath() {
	re := suite.Require()
	invalidPaths := []string{
		"OtherConfigPath",
		"/tmp/codex-repro/",
		"/global/configuration/",
		"/",
		keypath.ControllerConfigPath() + "-other",
		keypath.ControllerConfigPath() + "s",
		keypath.ControllerConfigPath() + "/child",
	}
	for _, configPath := range invalidPaths {
		_, err := suite.server.StoreGlobalConfig(suite.server.Context(), &pdpb.StoreGlobalConfigRequest{
			ConfigPath: configPath,
			Changes: []*pdpb.GlobalConfigItem{{
				Kind:    pdpb.EventType_PUT,
				Name:    "",
				Payload: []byte("1"),
			}},
		})
		re.Equal(codes.InvalidArgument, status.Code(err), configPath)

		_, err = suite.server.LoadGlobalConfig(suite.server.Context(), &pdpb.LoadGlobalConfigRequest{
			Names:      []string{"source_id"},
			ConfigPath: configPath,
		})
		re.Equal(codes.InvalidArgument, status.Code(err), configPath)

		_, err = suite.server.LoadGlobalConfig(suite.server.Context(), &pdpb.LoadGlobalConfigRequest{
			ConfigPath: configPath,
		})
		re.Equal(codes.InvalidArgument, status.Code(err), configPath)

		err = suite.server.WatchGlobalConfig(&pdpb.WatchGlobalConfigRequest{
			ConfigPath: configPath,
		}, testReceiver{ctx: suite.server.Context()})
		re.Equal(codes.InvalidArgument, status.Code(err), configPath)
	}
}

func (suite *globalConfigTestSuite) TestLiteralConfigPath() {
	re := suite.Require()
	configPaths := []string{
		"/global/config/../pd/",
		"/global/config/child/../../pd/",
		"/global/config/./child/",
		"/global/config//child/",
		"/global/config//",
		`/global/config/child\secret/`,
	}
	defer func() {
		for _, configPath := range configPaths {
			_, err := suite.server.GetClient().Delete(suite.server.Context(), configPath+"source_id")
			re.NoError(err)
		}
	}()

	for _, configPath := range configPaths {
		_, err := suite.server.StoreGlobalConfig(suite.server.Context(), &pdpb.StoreGlobalConfigRequest{
			ConfigPath: configPath,
			Changes: []*pdpb.GlobalConfigItem{{
				Kind:    pdpb.EventType_PUT,
				Name:    "source_id",
				Payload: []byte(configPath),
			}},
		})
		re.NoError(err, configPath)

		res, err := suite.server.GetClient().Get(suite.server.Context(), configPath+"source_id")
		re.NoError(err, configPath)
		re.Len(res.Kvs, 1, configPath)
		re.Equal([]byte(configPath), res.Kvs[0].Value, configPath)
	}
}

func (suite *globalConfigTestSuite) TestResourceGroupControllerPrefixLoadCompatibility() {
	re := suite.Require()
	controllerPath := keypath.ControllerConfigPath()
	siblingKey := controllerPath + "-other"
	defer func() {
		for _, key := range []string{controllerPath, siblingKey} {
			_, err := suite.server.GetClient().Delete(suite.server.Context(), key)
			re.NoError(err)
		}
	}()

	_, err := suite.server.GetClient().Put(suite.server.Context(), controllerPath, "controller")
	re.NoError(err)
	_, err = suite.server.GetClient().Put(suite.server.Context(), siblingKey, "other")
	re.NoError(err)

	// LoadGlobalConfig without Names is a prefix query. Keep that legacy result
	// behavior for the exact controller path while rejecting sibling paths as
	// direct requests.
	res, err := suite.server.LoadGlobalConfig(suite.server.Context(), &pdpb.LoadGlobalConfigRequest{
		ConfigPath: controllerPath,
	})
	re.NoError(err)
	re.Equal([]*pdpb.GlobalConfigItem{{
		Kind:    pdpb.EventType_PUT,
		Name:    controllerPath,
		Payload: []byte("controller"),
	}, {
		Kind:    pdpb.EventType_PUT,
		Name:    siblingKey,
		Payload: []byte("other"),
	}}, res.Items)

	_, err = suite.server.StoreGlobalConfig(suite.server.Context(), &pdpb.StoreGlobalConfigRequest{
		ConfigPath: controllerPath,
		Changes: []*pdpb.GlobalConfigItem{{
			Kind:    pdpb.EventType_PUT,
			Name:    "settings",
			Payload: []byte("1"),
		}},
	})
	re.Equal(codes.InvalidArgument, status.Code(err))

	_, err = suite.server.LoadGlobalConfig(suite.server.Context(), &pdpb.LoadGlobalConfigRequest{
		Names:      []string{"settings"},
		ConfigPath: controllerPath,
	})
	re.Equal(codes.InvalidArgument, status.Code(err))

	err = suite.server.WatchGlobalConfig(&pdpb.WatchGlobalConfigRequest{
		ConfigPath: controllerPath,
	}, testReceiver{ctx: suite.server.Context()})
	re.Equal(codes.InvalidArgument, status.Code(err))
}

func (suite *globalConfigTestSuite) TestNestedConfigPath() {
	re := suite.Require()
	nestedPath := "/global/config/tidb"
	nestedKey := nestedPath + "/source_id"
	siblingKey := "/global/config/tidb-other/source_id"
	defer func() {
		for _, key := range []string{nestedKey, siblingKey} {
			_, err := suite.server.GetClient().Delete(suite.server.Context(), key)
			re.NoError(err)
		}
	}()

	_, err := suite.server.StoreGlobalConfig(suite.server.Context(), &pdpb.StoreGlobalConfigRequest{
		ConfigPath: nestedPath,
		Changes: []*pdpb.GlobalConfigItem{{
			Kind:    pdpb.EventType_PUT,
			Name:    "source_id",
			Payload: []byte("1"),
		}},
	})
	re.NoError(err)
	_, err = suite.server.GetClient().Put(suite.server.Context(), siblingKey, "2")
	re.NoError(err)

	res, err := suite.server.LoadGlobalConfig(suite.server.Context(), &pdpb.LoadGlobalConfigRequest{
		ConfigPath: nestedPath + "/",
	})
	re.NoError(err)
	re.Equal([]*pdpb.GlobalConfigItem{{
		Kind:    pdpb.EventType_PUT,
		Name:    nestedKey,
		Payload: []byte("1"),
	}}, res.Items)

	res, err = suite.server.LoadGlobalConfig(suite.server.Context(), &pdpb.LoadGlobalConfigRequest{
		Names:      []string{"source_id"},
		ConfigPath: nestedPath + "/",
	})
	re.NoError(err)
	re.Equal([]*pdpb.GlobalConfigItem{{
		Kind:    pdpb.EventType_PUT,
		Name:    "source_id",
		Payload: []byte("1"),
	}}, res.Items)
}

func (suite *globalConfigTestSuite) TestEmptyConfigName() {
	re := suite.Require()
	rootPath := "/global/config"
	defer func() {
		_, err := suite.server.GetClient().Delete(suite.server.Context(), rootPath)
		re.NoError(err)
	}()

	_, err := suite.server.StoreGlobalConfig(suite.server.Context(), &pdpb.StoreGlobalConfigRequest{
		Changes: []*pdpb.GlobalConfigItem{{
			Kind:    pdpb.EventType_PUT,
			Name:    "",
			Payload: []byte("root"),
		}},
	})
	re.NoError(err)
	getRes, err := suite.server.GetClient().Get(suite.server.Context(), rootPath)
	re.NoError(err)
	re.Len(getRes.Kvs, 1)
	re.Equal([]byte("root"), getRes.Kvs[0].Value)

	res, err := suite.server.LoadGlobalConfig(suite.server.Context(), &pdpb.LoadGlobalConfigRequest{
		Names: []string{""},
	})
	re.NoError(err)
	re.Equal([]*pdpb.GlobalConfigItem{{
		Kind:    pdpb.EventType_PUT,
		Name:    "",
		Payload: []byte("root"),
	}}, res.Items)
}

func (suite *globalConfigTestSuite) TestCompatibleConfigName() {
	re := suite.Require()
	names := []string{
		".",
		"..",
		"nested/source_id",
		"nested/..",
		"nested/../source_id",
		"../source_id",
		"nested/../../pd",
		`nested\source_id`,
		"source id",
		"source:id",
		"source..id",
		"配置",
		"/absolute",
	}
	defer func() {
		for _, name := range names {
			_, err := suite.server.GetClient().Delete(suite.server.Context(), getEtcdPath(name))
			re.NoError(err)
		}
	}()

	changes := make([]*pdpb.GlobalConfigItem, 0, len(names))
	for _, name := range names {
		changes = append(changes, &pdpb.GlobalConfigItem{
			Kind:    pdpb.EventType_PUT,
			Name:    name,
			Payload: []byte(name),
		})
	}
	_, err := suite.server.StoreGlobalConfig(suite.server.Context(), &pdpb.StoreGlobalConfigRequest{
		Changes: changes,
	})
	re.NoError(err)

	res, err := suite.server.LoadGlobalConfig(suite.server.Context(), &pdpb.LoadGlobalConfigRequest{
		Names: names,
	})
	re.NoError(err)
	re.Len(res.Items, len(names))
	for i, item := range res.Items {
		re.Equal(names[i], item.Name)
		re.Equal([]byte(names[i]), item.Payload)

		expectedKey := getEtcdPath(names[i])
		getRes, err := suite.server.GetClient().Get(suite.server.Context(), expectedKey)
		re.NoError(err)
		re.Len(getRes.Kvs, 1)
		re.Equal(expectedKey, string(getRes.Kvs[0].Key))
	}
}

func (suite *globalConfigTestSuite) TestLoadAndStore() {
	re := suite.Require()
	defer func() {
		for i := range 3 {
			_, err := suite.server.GetClient().Delete(suite.server.Context(), getEtcdPath(strconv.Itoa(i)))
			re.NoError(err)
		}
	}()
	changes := []*pdpb.GlobalConfigItem{{Kind: pdpb.EventType_PUT, Name: "0", Payload: []byte("0")}, {Kind: pdpb.EventType_PUT, Name: "1", Payload: []byte("1")}, {Kind: pdpb.EventType_PUT, Name: "2", Payload: []byte("2")}}
	_, err := suite.server.StoreGlobalConfig(suite.server.Context(), &pdpb.StoreGlobalConfigRequest{
		ConfigPath: "/global/config",
		Changes:    changes,
	})
	re.NoError(err)
	res, err := suite.server.LoadGlobalConfig(suite.server.Context(), &pdpb.LoadGlobalConfigRequest{
		ConfigPath: globalConfigPath,
	})
	re.Len(res.Items, 3)
	re.NoError(err)
	for i, item := range res.Items {
		re.Equal(&pdpb.GlobalConfigItem{Kind: pdpb.EventType_PUT, Name: getEtcdPath(strconv.Itoa(i)), Payload: []byte(strconv.Itoa(i))}, item)
	}
}

func (suite *globalConfigTestSuite) TestStore() {
	re := suite.Require()
	defer func() {
		for i := range 3 {
			_, err := suite.server.GetClient().Delete(suite.server.Context(), getEtcdPath(strconv.Itoa(i)))
			re.NoError(err)
		}
	}()
	changes := []*pdpb.GlobalConfigItem{{Kind: pdpb.EventType_PUT, Name: "0", Payload: []byte("0")}, {Kind: pdpb.EventType_PUT, Name: "1", Payload: []byte("1")}, {Kind: pdpb.EventType_PUT, Name: "2", Payload: []byte("2")}}
	_, err := suite.server.StoreGlobalConfig(suite.server.Context(), &pdpb.StoreGlobalConfigRequest{
		Changes: changes,
	})
	re.NoError(err)
	for i := range 3 {
		res, err := suite.server.GetClient().Get(suite.server.Context(), getEtcdPath(strconv.Itoa(i)))
		re.NoError(err)
		re.Equal(getEtcdPath(string(res.Kvs[0].Value)), string(res.Kvs[0].Key))
	}
}

func (suite *globalConfigTestSuite) TestWatch() {
	re := suite.Require()
	defer func() {
		for i := range 3 {
			// clean up
			_, err := suite.server.GetClient().Delete(suite.server.Context(), getEtcdPath(strconv.Itoa(i)))
			re.NoError(err)
		}
	}()
	ctx, cancel := context.WithCancel(suite.server.Context())
	defer cancel()
	res, err := suite.server.LoadGlobalConfig(ctx, &pdpb.LoadGlobalConfigRequest{ConfigPath: globalConfigPath})
	re.NoError(err)
	// Replay every write even if the watch goroutine starts after the writes.
	startRevision := res.Revision + 1
	receiver := testReceiver{ctx: ctx, changes: make(chan []*pdpb.GlobalConfigItem, 9)}
	done := make(chan error, 1)
	go func() {
		done <- suite.server.WatchGlobalConfig(&pdpb.WatchGlobalConfigRequest{
			ConfigPath: globalConfigPath,
			Revision:   startRevision,
		}, receiver)
	}()
	defer func() {
		cancel()
		re.NoError(<-done)
	}()
	expected := make([]*pdpb.GlobalConfigItem, 0, 9)
	for i := range 6 {
		name := strconv.Itoa(i)
		_, err := suite.server.GetClient().Put(ctx, getEtcdPath(name), name)
		re.NoError(err)
		expected = append(expected, &pdpb.GlobalConfigItem{Kind: pdpb.EventType_PUT, Name: getEtcdPath(name), Payload: []byte(name)})
	}
	for i := 3; i < 6; i++ {
		name := strconv.Itoa(i)
		_, err := suite.server.GetClient().Delete(ctx, getEtcdPath(name))
		re.NoError(err)
		expected = append(expected, &pdpb.GlobalConfigItem{Kind: pdpb.EventType_DELETE, Name: getEtcdPath(name), Payload: []byte(name)})
	}
	var changes []*pdpb.GlobalConfigItem
	testutil.Eventually(re, func() bool {
		for {
			select {
			case batch := <-receiver.changes:
				changes = append(changes, batch...)
			default:
				return len(changes) >= len(expected)
			}
		}
	})
	re.Equal(expected, changes)
	res, err = suite.server.LoadGlobalConfig(ctx, &pdpb.LoadGlobalConfigRequest{
		ConfigPath: globalConfigPath,
	})
	re.NoError(err)
	re.Len(res.Items, 3)
}

func (suite *globalConfigTestSuite) TestClientLoadWithoutNames() {
	re := suite.Require()
	defer func() {
		for i := range 3 {
			_, err := suite.server.GetClient().Delete(suite.server.Context(), getEtcdPath(strconv.Itoa(i)))
			re.NoError(err)
		}
	}()
	for i := range 3 {
		_, err := suite.server.GetClient().Put(suite.server.Context(), getEtcdPath(strconv.Itoa(i)), strconv.Itoa(i))
		re.NoError(err)
	}
	res, _, err := suite.client.LoadGlobalConfig(suite.server.Context(), nil, globalConfigPath)
	re.NoError(err)
	re.Len(res, 3)
	for i, item := range res {
		re.Equal(pd.GlobalConfigItem{EventType: pdpb.EventType_PUT, Name: getEtcdPath(strconv.Itoa(i)), PayLoad: []byte(strconv.Itoa(i)), Value: strconv.Itoa(i)}, item)
	}
}

func (suite *globalConfigTestSuite) TestClientLoadWithoutConfigPath() {
	re := suite.Require()
	defer func() {
		_, err := suite.server.GetClient().Delete(suite.server.Context(), getEtcdPath("source_id"))
		re.NoError(err)
	}()
	_, err := suite.server.GetClient().Put(suite.server.Context(), getEtcdPath("source_id"), "1")
	re.NoError(err)
	res, _, err := suite.client.LoadGlobalConfig(suite.server.Context(), []string{"source_id"}, "")
	re.NoError(err)
	re.Len(res, 1)
	re.Equal(pd.GlobalConfigItem{EventType: pdpb.EventType_PUT, Name: "source_id", PayLoad: []byte("1"), Value: "1"}, res[0])
}

func (suite *globalConfigTestSuite) TestClientRejectOtherConfigPath() {
	re := suite.Require()
	_, _, err := suite.client.LoadGlobalConfig(suite.server.Context(), []string{"source_id"}, "OtherConfigPath")
	re.Equal(codes.InvalidArgument, status.Code(err))
}

func (suite *globalConfigTestSuite) TestClientStore() {
	re := suite.Require()
	defer func() {
		for i := range 3 {
			_, err := suite.server.GetClient().Delete(suite.server.Context(), getEtcdPath(strconv.Itoa(i)))
			re.NoError(err)
		}
	}()
	err := suite.client.StoreGlobalConfig(suite.server.Context(), globalConfigPath,
		[]pd.GlobalConfigItem{{Name: "0", Value: "0"}, {Name: "1", Value: "1"}, {Name: "2", Value: "2"}})
	re.NoError(err)
	for i := range 3 {
		res, err := suite.server.GetClient().Get(suite.server.Context(), getEtcdPath(strconv.Itoa(i)))
		re.NoError(err)
		re.Equal(getEtcdPath(string(res.Kvs[0].Value)), string(res.Kvs[0].Key))
	}
}

func (suite *globalConfigTestSuite) TestClientWatchWithRevision() {
	re := suite.Require()
	ctx := suite.server.Context()
	defer func() {
		_, err := suite.server.GetClient().Delete(ctx, getEtcdPath("test"))
		re.NoError(err)

		for i := 3; i < 9; i++ {
			_, err := suite.server.GetClient().Delete(ctx, getEtcdPath(strconv.Itoa(i)))
			re.NoError(err)
		}
	}()
	// Mock get revision by loading
	r, err := suite.server.GetClient().Put(ctx, getEtcdPath("test"), "test")
	re.NoError(err)
	res, revision, err := suite.client.LoadGlobalConfig(ctx, nil, globalConfigPath)
	re.NoError(err)
	re.Len(res, 1)
	suite.LessOrEqual(r.Header.GetRevision(), revision)
	re.Equal(pd.GlobalConfigItem{EventType: pdpb.EventType_PUT, Name: getEtcdPath("test"), PayLoad: []byte("test"), Value: "test"}, res[0])
	// Mock when start watcher there are existed some keys, will load firstly
	for i := range 6 {
		_, err = suite.server.GetClient().Put(suite.server.Context(), getEtcdPath(strconv.Itoa(i)), strconv.Itoa(i))
		re.NoError(err)
	}
	// Start watcher at next revision
	configChan, err := suite.client.WatchGlobalConfig(suite.server.Context(), globalConfigPath, revision)
	re.NoError(err)
	// Mock delete
	for i := range 3 {
		_, err = suite.server.GetClient().Delete(suite.server.Context(), getEtcdPath(strconv.Itoa(i)))
		re.NoError(err)
	}
	// Mock put
	for i := 6; i < 9; i++ {
		_, err = suite.server.GetClient().Put(suite.server.Context(), getEtcdPath(strconv.Itoa(i)), strconv.Itoa(i))
		re.NoError(err)
	}
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	runTest := false
	for {
		select {
		case <-timer.C:
			re.True(runTest)
			return
		case res, ok := <-configChan:
			re.True(ok, "watch closed before caller cancellation")
			re.NotEmpty(res)
			for _, r := range res {
				re.Equal(getEtcdPath(r.Value), r.Name)
			}
			runTest = true
		}
	}
}

func (suite *globalConfigTestSuite) TestClientWatchSlowConsumer() {
	re := suite.Require()
	etcd := suite.server.GetClient()
	cli, rpcContexts := newWatchTestSDK(suite.T(), etcd.Endpoints())
	ctx, cancel := context.WithTimeout(suite.T().Context(), 20*time.Second)
	defer cancel()
	path := globalConfigPath + "client-slow/"
	key := path + "value"
	defer func() {
		_, err := etcd.Delete(suite.server.Context(), key)
		re.NoError(err)
	}()
	seed, err := etcd.Put(ctx, key, "0")
	re.NoError(err)
	events, err := cli.WatchGlobalConfig(ctx, path, seed.Header.Revision)
	re.NoError(err)
	var rpcCtx context.Context
	select {
	case rpcCtx = <-rpcContexts:
	case <-ctx.Done():
		suite.T().Fatal("watch RPC did not start")
	}
	re.NoError(rpcCtx.Err(), "watch must remain live after WatchGlobalConfig returns")
	for i := range cap(events) {
		if i > 0 {
			_, err = etcd.Put(ctx, key, strconv.Itoa(i))
			re.NoError(err)
		}
		re.Eventually(func() bool { return len(events) == i+1 }, 5*time.Second, time.Millisecond)
	}
	_, err = etcd.Put(ctx, key, "overflow")
	re.NoError(err)
	select {
	case <-rpcCtx.Done():
	case <-ctx.Done():
		suite.T().Fatal("full receive buffer did not cancel the watch RPC")
	}
	count := 0
	for changes := range events {
		re.Len(changes, 1)
		re.Equal(strconv.Itoa(count), changes[0].Value)
		count++
	}
	re.Equal(cap(events), count)

	snapshot, revision, err := cli.LoadGlobalConfig(ctx, nil, path)
	re.NoError(err)
	re.Len(snapshot, 1)
	re.Equal("overflow", snapshot[0].Value)
	events, err = cli.WatchGlobalConfig(ctx, path, revision+1)
	re.NoError(err)
	_, err = etcd.Put(ctx, key, "resumed")
	re.NoError(err)
	select {
	case changes, ok := <-events:
		re.True(ok)
		re.Len(changes, 1)
		re.Equal("resumed", changes[0].Value)
	case <-ctx.Done():
		suite.T().Fatal("watch did not resume after reloading the snapshot")
	}
	select {
	case rpcCtx = <-rpcContexts:
	case <-ctx.Done():
		suite.T().Fatal("resumed watch RPC did not start")
	}
	cancel()
	select {
	case <-rpcCtx.Done():
	case <-time.After(5 * time.Second):
		suite.T().Fatal("caller cancellation did not cancel the watch RPC")
	}
}

func (suite *globalConfigTestSuite) TestEtcdNotStart() {
	re := suite.Require()
	cli := suite.server.GetClient()
	defer func() {
		suite.mu.Lock()
		suite.server.SetClient(cli)
		suite.mu.Unlock()
	}()
	suite.mu.Lock()
	suite.server.SetClient(nil)
	suite.mu.Unlock()
	err := suite.server.WatchGlobalConfig(&pdpb.WatchGlobalConfigRequest{
		ConfigPath: globalConfigPath,
		Revision:   0,
	}, nil)
	re.Error(err)

	_, err = suite.server.StoreGlobalConfig(suite.server.Context(), &pdpb.StoreGlobalConfigRequest{
		ConfigPath: globalConfigPath,
		Changes:    []*pdpb.GlobalConfigItem{{Kind: pdpb.EventType_PUT, Name: "0", Payload: []byte("0")}},
	})
	re.Error(err)

	_, err = suite.server.LoadGlobalConfig(suite.server.Context(), &pdpb.LoadGlobalConfigRequest{
		Names: []string{"pd_tests"},
	})
	re.Error(err)
}
