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

// Copyright 2023 The Go Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/meta_storagepb"
	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"

	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/clients/metastorage"
	"github.com/tikv/pd/client/constants"
	"github.com/tikv/pd/client/errs"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/utils/testutil"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

// MockResourceGroupProvider is a mock implementation of the ResourceGroupProvider interface.
type MockResourceGroupProvider struct {
	mock.Mock
}

func newMockResourceGroupProvider() *MockResourceGroupProvider {
	mockProvider := &MockResourceGroupProvider{}
	mockProvider.On("Get", mock.Anything, []byte(controllerConfigPath), mock.Anything).Return(&meta_storagepb.GetResponse{}, nil)
	mockProvider.On("LoadResourceGroups", mock.Anything).Return([]*rmpb.ResourceGroup{}, int64(0), nil)
	mockProvider.On("Watch", mock.Anything, mock.Anything, mock.Anything).Return(make(chan *metastorage.WatchResponse), nil)
	return mockProvider
}

func resourceGroupMetaKey(keyspaceID uint32, name string) []byte {
	if keyspaceID == constants.NullKeyspaceID {
		return []byte("resource_group/settings/" + name)
	}
	return fmt.Appendf(nil, "resource_group/keyspace/settings/%d/%s", keyspaceID, name)
}

func resourceGroupMetaResponse(t *testing.T, group *rmpb.ResourceGroup, revision int64) *meta_storagepb.GetResponse {
	t.Helper()
	resp := &meta_storagepb.GetResponse{Header: &meta_storagepb.ResponseHeader{Revision: revision}}
	if group != nil {
		value, err := proto.Marshal(group)
		require.NoError(t, err)
		resp.Kvs = []*meta_storagepb.KeyValue{{Value: value}}
	}
	return resp
}

func (m *MockResourceGroupProvider) GetResourceGroup(ctx context.Context, resourceGroupName string, opts ...pd.GetResourceGroupOption) (*rmpb.ResourceGroup, error) {
	var err error
	failpoint.Inject("gerResourceGroupError", func() {
		err = errors.New("fake get resource group error")
	})
	if err != nil {
		return nil, &errs.ErrClientGetResourceGroup{ResourceGroupName: resourceGroupName, Cause: err.Error(), Err: err}
	}

	args := m.Called(ctx, resourceGroupName, opts)
	var group *rmpb.ResourceGroup
	if ret := args.Get(0); ret != nil {
		group = ret.(*rmpb.ResourceGroup)
	}
	return group, args.Error(1)
}

func (m *MockResourceGroupProvider) ListResourceGroups(ctx context.Context, opts ...pd.GetResourceGroupOption) ([]*rmpb.ResourceGroup, error) {
	args := m.Called(ctx, opts)
	return args.Get(0).([]*rmpb.ResourceGroup), args.Error(1)
}

func (m *MockResourceGroupProvider) AddResourceGroup(ctx context.Context, metaGroup *rmpb.ResourceGroup) (string, error) {
	args := m.Called(ctx, metaGroup)
	return args.String(0), args.Error(1)
}

func (m *MockResourceGroupProvider) ModifyResourceGroup(ctx context.Context, metaGroup *rmpb.ResourceGroup) (string, error) {
	args := m.Called(ctx, metaGroup)
	return args.String(0), args.Error(1)
}

func (m *MockResourceGroupProvider) DeleteResourceGroup(ctx context.Context, resourceGroupName string) (string, error) {
	args := m.Called(ctx, resourceGroupName)
	return args.String(0), args.Error(1)
}

func (m *MockResourceGroupProvider) AcquireTokenBuckets(ctx context.Context, request *rmpb.TokenBucketsRequest) ([]*rmpb.TokenBucketResponse, error) {
	args := m.Called(ctx, request)
	return args.Get(0).([]*rmpb.TokenBucketResponse), args.Error(1)
}

func (m *MockResourceGroupProvider) LoadResourceGroups(ctx context.Context) ([]*rmpb.ResourceGroup, int64, error) {
	args := m.Called(ctx)
	return args.Get(0).([]*rmpb.ResourceGroup), args.Get(1).(int64), args.Error(2)
}

func (m *MockResourceGroupProvider) Watch(ctx context.Context, key []byte, opts ...opt.MetaStorageOption) (chan *metastorage.WatchResponse, error) {
	args := m.Called(ctx, key, opts)
	return args.Get(0).(chan *metastorage.WatchResponse), args.Error(1)
}

func (m *MockResourceGroupProvider) Get(ctx context.Context, key []byte, opts ...opt.MetaStorageOption) (*meta_storagepb.GetResponse, error) {
	args := m.Called(ctx, key, opts)
	return args.Get(0).(*meta_storagepb.GetResponse), args.Error(1)
}

func (m *MockResourceGroupProvider) Put(ctx context.Context, key []byte, value []byte, opts ...opt.MetaStorageOption) (*meta_storagepb.PutResponse, error) {
	args := m.Called(ctx, key, value, opts)
	return args.Get(0).(*meta_storagepb.PutResponse), args.Error(1)
}

func reloadResourceGroupMeta(ctx context.Context, controller *ResourceGroupsController) error {
	snapshot, err := controller.loadResourceGroupSnapshot(ctx)
	if err != nil {
		return err
	}
	controller.applyResourceGroupSnapshot(snapshot)
	return nil
}

func TestWatchCompactionReloadsControllerState(t *testing.T) {
	for _, tc := range []struct {
		name            string
		failReload      bool
		overrideRU      bool
		emptyConfig     bool
		enableDegraded  bool
		blockedReload   string
		stopReload      bool
		uncachedDefault bool
		missingDefault  bool
		failDefault     bool
		replay          bool
	}{
		{name: "reload"},
		{name: "reload retry", failReload: true},
		{name: "custom RU", overrideRU: true},
		{name: "custom RU without server config", overrideRU: true, emptyConfig: true},
		{name: "without server config", emptyConfig: true},
		{name: "enable degraded mode", enableDegraded: true},
		{name: "slow metadata", blockedReload: "metadata"},
		{name: "slow config", blockedReload: "config"},
		{name: "stop slow metadata", blockedReload: "metadata", stopReload: true},
		{name: "stop slow config", blockedReload: "config", stopReload: true},
		{name: "snapshot default", uncachedDefault: true},
		{name: "slow default", uncachedDefault: true, missingDefault: true, blockedReload: "default"},
		{name: "slow lazy default", uncachedDefault: true, missingDefault: true, blockedReload: "lazy default"},
		{name: "stop slow default", uncachedDefault: true, missingDefault: true, blockedReload: "default", stopReload: true},
		{name: "unavailable default", uncachedDefault: true, missingDefault: true, failDefault: true},
		{name: "replayed metadata", replay: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				re := require.New(t)
				ctx := t.Context()
				provider := &MockResourceGroupProvider{}
				initial := DefaultConfig()
				if tc.blockedReload != "" {
					initial.DegradedModeWaitDuration = NewDuration(time.Second)
				}
				initialData, err := json.Marshal(initial)
				re.NoError(err)
				initialResponse := &meta_storagepb.GetResponse{
					Header: &meta_storagepb.ResponseHeader{Revision: 10},
					Kvs:    []*meta_storagepb.KeyValue{{Value: initialData}},
				}
				if tc.emptyConfig {
					initialResponse.Kvs = nil
				}
				provider.On("Get", mock.Anything, []byte(controllerConfigPath), mock.Anything).Return(initialResponse, nil).Twice()
				updated := DefaultConfig()
				updated.RUVersionPolicy = &RUVersionPolicy{Default: 2}
				updated.RequestUnit.ReadBaseCost = 1.5
				if tc.enableDegraded {
					updated.DegradedModeWaitDuration = NewDuration(time.Second)
				}
				updatedData, err := json.Marshal(updated)
				re.NoError(err)
				reloadResponse := &meta_storagepb.GetResponse{
					Header: &meta_storagepb.ResponseHeader{Revision: 20},
					Kvs:    []*meta_storagepb.KeyValue{{Value: updatedData}},
				}
				expectedCost := RequestUnit(updated.RequestUnit.ReadBaseCost)
				expectedVersion := RUVersion(2)
				if tc.emptyConfig {
					reloadResponse.Kvs = nil
					expectedCost = RequestUnit(initial.RequestUnit.ReadBaseCost)
					expectedVersion = DefaultRUVersion
				}
				reloadStarted, releaseReload := make(chan struct{}), make(chan struct{})
				unblockReload := sync.OnceFunc(func() { close(releaseReload) })
				defer unblockReload()
				blockReload := func(args mock.Arguments) {
					close(reloadStarted)
					select {
					case <-releaseReload:
					case <-args.Get(0).(context.Context).Done():
					}
				}
				configReload := provider.On("Get", mock.Anything, []byte(controllerConfigPath), mock.Anything).Return(reloadResponse, nil).Once()
				if tc.blockedReload == "config" {
					configReload.Run(blockReload)
				}
				provider.On("AcquireTokenBuckets", mock.Anything, mock.Anything).Return([]*rmpb.TokenBucketResponse(nil), nil)
				group := func(name string, priority uint32) *rmpb.ResourceGroup {
					return &rmpb.ResourceGroup{Name: name, Mode: rmpb.GroupMode_RUMode, Priority: priority,
						RUSettings: &rmpb.GroupRequestUnitSettings{RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 1000000}}}}
				}
				var requestUnitConfig *RequestUnitConfig
				if tc.overrideRU {
					customRU := DefaultRequestUnitConfig()
					customRU.ReadBaseCost = 42.5
					requestUnitConfig = &customRU
					expectedCost = 42.5
				}
				controller, err := NewResourceGroupController(ctx, 1, provider, requestUnitConfig, constants.NullKeyspaceID)
				re.NoError(err)
				if requestUnitConfig != nil {
					re.Equal(expectedCost, controller.GetConfig().ReadBaseCost)
					requestUnitConfig.ReadBaseCost = 99
				}
				for _, name := range []string{defaultResourceGroupName, "changed", "deleted", "deleted-too", "revived", "already-deleted"} {
					if tc.uncachedDefault && name == defaultResourceGroupName {
						continue
					}
					provider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, name), mock.Anything).Return(resourceGroupMetaResponse(t, group(name, 1), 10), nil)
					cached, err := controller.tryGetResourceGroupController(ctx, name, false)
					re.NoError(err)
					if name == "revived" {
						cached.tombstone.Store(true)
					}
					if name == "already-deleted" {
						cached.tombstone.Store(true)
						cached.addRUConsumption(&rmpb.Consumption{RRU: 17})
					}
				}
				if tc.failReload {
					provider.On("LoadResourceGroups", mock.Anything).Return([]*rmpb.ResourceGroup(nil), int64(0), errors.New("snapshot unavailable")).Once()
				}
				groups := []*rmpb.ResourceGroup{group("changed", 8), group("revived", 8), group("uncached", 8)}
				if !tc.missingDefault {
					groups = append(groups, group(defaultResourceGroupName, 1))
				} else {
					defaultResponse := resourceGroupMetaResponse(t, group(defaultResourceGroupName, 1), 21)
					var defaultErr error
					if tc.failDefault {
						defaultErr = status.Error(codes.Unavailable, "default metadata unavailable")
					}
					if tc.blockedReload == "lazy default" {
						defaultResponse.Kvs = nil
						provider.On("GetResourceGroup", mock.Anything, defaultResourceGroupName, mock.Anything).
							Run(blockReload).Return(group(defaultResourceGroupName, 1), nil).Once()
					}
					defaultReload := provider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, defaultResourceGroupName), mock.Anything).
						Return(defaultResponse, defaultErr).Once()
					if tc.blockedReload == "default" {
						defaultReload.Run(blockReload)
					}
				}
				metaReload := provider.On("LoadResourceGroups", mock.Anything).Return(groups, int64(20), nil).Once()
				if tc.blockedReload == "metadata" {
					metaReload.Run(blockReload)
				}
				meta, configs := make(chan *metastorage.WatchResponse, 1), make(chan *metastorage.WatchResponse, 1)
				nextMeta, nextConfigs := make(chan *metastorage.WatchResponse, 1), make(chan *metastorage.WatchResponse, 1)
				prefix := pd.GroupSettingsPathPrefixBytes(constants.NullKeyspaceID)
				watchOptions := func(revision int64) any {
					return mock.MatchedBy(func(options []opt.MetaStorageOption) bool {
						op := &opt.MetaStorageOp{}
						for _, option := range options {
							option(op)
						}
						return op.Revision == revision
					})
				}
				var metaRevision, configRevision int64
				captureWatch := func(revision *int64) func(mock.Arguments) {
					return func(args mock.Arguments) {
						op := &opt.MetaStorageOp{}
						for _, option := range args.Get(2).([]opt.MetaStorageOption) {
							option(op)
						}
						*revision = op.Revision
					}
				}
				provider.On("Watch", mock.Anything, prefix, watchOptions(0)).Return(meta, nil).Once()
				provider.On("Watch", mock.Anything, pd.ControllerConfigPathPrefixBytes, watchOptions(10)).Return(configs, nil).Once()
				provider.On("Watch", mock.Anything, prefix, mock.Anything).Run(captureWatch(&metaRevision)).Return(nextMeta, nil).Once()
				provider.On("Watch", mock.Anything, pd.ControllerConfigPathPrefixBytes, mock.Anything).Run(captureWatch(&configRevision)).Return(nextConfigs, nil).Once()
				controller.Start(ctx)
				defer func() {
					unblockReload()
					synctest.Wait()
					re.NoError(controller.Stop())
				}()
				synctest.Wait()
				meta <- &metastorage.WatchResponse{CompactRevision: 15}
				configs <- &metastorage.WatchResponse{CompactRevision: 15}
				close(meta)
				close(configs)
				synctest.Wait()
				time.Sleep(watchRetryInterval)
				synctest.Wait()
				if tc.blockedReload != "" {
					select {
					case <-reloadStarted:
					default:
						t.Fatal("reconnect reload did not start")
					}
					if tc.stopReload {
						re.NoError(controller.Stop())
						re.True(controller.groupMetaMu.TryAcquire(1), "shutdown must release snapshot publication access")
						controller.groupMetaMu.Release(1)
						return
					}
					if tc.blockedReload == "default" {
						provider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "after-snapshot"), mock.Anything).
							Return(resourceGroupMetaResponse(t, group("after-snapshot", 8), 21), nil).Once()
						lookupDone := make(chan error, 1)
						go func() {
							_, err := controller.tryGetResourceGroupController(ctx, "after-snapshot", false)
							lookupDone <- err
						}()
						synctest.Wait()
						select {
						case err := <-lookupDone:
							re.NoError(err)
						default:
							t.Error("default metadata reads must not block cache publication")
						}
					}
					cached, ok := controller.loadGroupController("changed")
					re.True(ok)
					cached.initialRequestCompleted.Store(false)
					select {
					case controller.tokenResponseChan <- []*rmpb.TokenBucketResponse{{ResourceGroupName: "changed"}}:
					default:
						t.Fatal("token responses must apply before the reload finishes")
					}
					synctest.Wait()
					re.True(cached.initialRequestCompleted.Load(), "token responses must apply before the reload finishes")
					re.False(controller.IsDegraded())
					controller.lowTokenNotifyChan <- notifyMsg{}
					synctest.Wait()
					re.Empty(controller.lowTokenNotifyChan, "low-token notifications must be handled during reload")
					time.Sleep(time.Second)
					synctest.Wait()
					re.True(controller.IsDegraded(), "response deadlines must fire before the reload finishes")
					unblockReload()
					synctest.Wait()
				}
				if tc.failReload {
					cached, ok := controller.loadGroupController("changed")
					re.True(ok)
					re.Equal(uint32(1), cached.getMeta().Priority, "failed snapshots must preserve cached state")
					time.Sleep(watchRetryInterval)
					synctest.Wait()
				}
				for _, name := range []string{"changed", "revived"} {
					cached, ok := controller.loadGroupController(name)
					re.True(ok)
					re.Equal(uint32(8), cached.getMeta().Priority)
					re.False(cached.tombstone.Load())
				}
				for _, name := range []string{"deleted", "deleted-too"} {
					deleted, ok := controller.loadGroupController(name)
					if tc.failDefault {
						re.False(ok, "unavailable defaults must not cause another RPC per deleted group")
					} else {
						re.True(ok)
						re.True(deleted.tombstone.Load())
					}
				}
				alreadyDeleted, ok := controller.loadGroupController("already-deleted")
				re.True(ok)
				re.True(alreadyDeleted.tombstone.Load())
				alreadyDeleted.mu.Lock()
				pendingRRU := alreadyDeleted.mu.consumption.RRU
				alreadyDeleted.mu.Unlock()
				re.Equal(float64(17), pendingRRU, "snapshot reload must preserve unreported tombstone consumption")
				_, ok = controller.loadGroupController("uncached")
				re.False(ok, "snapshot reload must preserve lazy cache population")
				re.Equal(expectedVersion, controller.GetRUVersion())
				re.Equal(expectedCost, controller.GetConfig().ReadBaseCost)
				re.Equal(int64(21), metaRevision)
				re.Equal(int64(21), configRevision)
				if tc.replay {
					// A cache miss can see the recreated group before the resumed watch
					// delivers the create/delete/recreate history after snapshot 20.
					provider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "created"), mock.Anything).
						Return(resourceGroupMetaResponse(t, group("created", 8), 23), nil).Once()
					created, err := controller.tryGetResourceGroupController(ctx, "created", false)
					re.NoError(err)
					controller.ReportConsumption("created", &rmpb.Consumption{RRU: 17})
					oldData, err := proto.Marshal(group("created", 1))
					re.NoError(err)
					newData, err := proto.Marshal(group("created", 8))
					re.NoError(err)
					for _, event := range []*meta_storagepb.Event{
						{Type: meta_storagepb.Event_PUT, Kv: &meta_storagepb.KeyValue{Value: oldData, ModRevision: 21}},
						{Type: meta_storagepb.Event_DELETE, Kv: &meta_storagepb.KeyValue{ModRevision: 22}, PrevKv: &meta_storagepb.KeyValue{Value: oldData}},
						{Type: meta_storagepb.Event_PUT, Kv: &meta_storagepb.KeyValue{Value: newData, ModRevision: 23}},
					} {
						nextMeta <- &metastorage.WatchResponse{Events: []*meta_storagepb.Event{event}}
						synctest.Wait()
						cached, ok := controller.loadGroupController("created")
						re.True(ok)
						if cached != created {
							t.Error("replay must preserve the newer controller and its counters")
						}
						if priority := cached.getMeta().Priority; priority != 8 {
							t.Errorf("replay must preserve newer metadata: priority %d, want 8", priority)
						}
						if consumption := cached.mu.consumption.RRU; consumption != 17 {
							t.Errorf("replay must preserve unreported consumption: RRU %v, want 17", consumption)
						}
					}
					deletion := &metastorage.WatchResponse{Events: []*meta_storagepb.Event{{
						Type: meta_storagepb.Event_DELETE, Kv: &meta_storagepb.KeyValue{ModRevision: 24}, PrevKv: &meta_storagepb.KeyValue{Value: newData},
					}}}
					nextMeta <- deletion
					synctest.Wait()
					tombstone, ok := controller.loadGroupController("created")
					re.True(ok)
					re.True(tombstone.tombstone.Load(), "a newer delete must still apply")
					controller.ReportConsumption("created", &rmpb.Consumption{RRU: 5})
					nextMeta <- deletion
					synctest.Wait()
					cached, ok := controller.loadGroupController("created")
					re.True(ok)
					re.Same(tombstone, cached, "duplicate deletes must preserve tombstone consumption")
					re.Equal(float64(5), cached.mu.consumption.RRU)
				}
				if tc.enableDegraded {
					time.Sleep(defaultTargetPeriod)
					synctest.Wait()
				}
				data, err := proto.Marshal(group("changed", 16))
				re.NoError(err)
				nextMeta <- &metastorage.WatchResponse{Events: []*meta_storagepb.Event{{
					Type: meta_storagepb.Event_PUT, Kv: &meta_storagepb.KeyValue{Value: data, ModRevision: 21},
				}}}
				synctest.Wait()
				cached, ok := controller.loadGroupController("changed")
				re.True(ok)
				re.Equal(uint32(16), cached.getMeta().Priority, "updates after the snapshot must still apply")
				nextConfigs <- &metastorage.WatchResponse{Events: []*meta_storagepb.Event{{
					Type: meta_storagepb.Event_PUT, Kv: &meta_storagepb.KeyValue{Value: updatedData, ModRevision: 21},
				}}}
				synctest.Wait()
				if !tc.overrideRU {
					expectedCost = RequestUnit(updated.RequestUnit.ReadBaseCost)
				}
				re.Equal(expectedCost, controller.GetConfig().ReadBaseCost)
				re.Equal(RUVersion(2), controller.GetRUVersion())
				provider.AssertExpectations(t)
			})
		})
	}
}

func TestSendTokenBucketRequestsStopsWhenContextIsCanceled(t *testing.T) {
	defer goleak.VerifyNone(t)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	mockProvider := newMockResourceGroupProvider()
	called := make(chan struct{})
	var response []*rmpb.TokenBucketResponse
	mockProvider.On("AcquireTokenBuckets", mock.Anything, mock.Anything).
		Run(func(mock.Arguments) { close(called) }).
		Return(response, context.Canceled).
		Once()
	controller, err := NewResourceGroupController(ctx, 1, mockProvider, nil, constants.NullKeyspaceID)
	require.NoError(t, err)
	// Make a plain send block so the canceled context is the only exit path.
	controller.tokenResponseChan <- nil
	controller.sendTokenBucketRequests(ctx, nil, nil, FromLowRU, notifyMsg{})
	select {
	case <-called:
	case <-time.After(time.Second):
		t.Fatal("AcquireTokenBuckets was not called")
	}
}

func TestControllerWithTwoGroupRequestConcurrency(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()

		re.NoError(failpoint.Enable("github.com/tikv/pd/client/resource_group/controller/triggerPeriodicReport", fmt.Sprintf("return(\"%s\")", defaultResourceGroupName)))
		re.NoError(failpoint.Enable("github.com/tikv/pd/client/resource_group/controller/triggerLowRUReport", fmt.Sprintf("return(\"%s\")", "test-group")))
		defer func() {
			re.NoError(failpoint.Disable("github.com/tikv/pd/client/resource_group/controller/triggerPeriodicReport"))
			re.NoError(failpoint.Disable("github.com/tikv/pd/client/resource_group/controller/triggerLowRUReport"))
		}()

		mockProvider := newMockResourceGroupProvider()
		controller, err := NewResourceGroupController(ctx, 1, mockProvider, nil, constants.NullKeyspaceID)
		re.NoError(err)
		controller.Start(ctx)

		defaultResourceGroup := &rmpb.ResourceGroup{Name: defaultResourceGroupName, Mode: rmpb.GroupMode_RUMode, RUSettings: &rmpb.GroupRequestUnitSettings{RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 1000000}}}}
		testResourceGroup := &rmpb.ResourceGroup{Name: "test-group", Mode: rmpb.GroupMode_RUMode, RUSettings: &rmpb.GroupRequestUnitSettings{RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 1000000}}}}
		mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, defaultResourceGroupName), mock.Anything).Return(resourceGroupMetaResponse(t, defaultResourceGroup, 10), nil)
		mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "test-group"), mock.Anything).Return(resourceGroupMetaResponse(t, testResourceGroup, 10), nil)

		c1, err := controller.tryGetResourceGroupController(ctx, defaultResourceGroupName, false)
		re.NoError(err)
		re.Equal(defaultResourceGroup, c1.meta)

		c2, err := controller.tryGetResourceGroupController(ctx, "test-group", false)
		re.NoError(err)
		re.Equal(testResourceGroup, c2.meta)

		// test report ru consumption
		var totalConsumption rmpb.Consumption
		c2.mu.Lock()
		totalConsumption = *c2.mu.consumption
		c2.mu.Unlock()
		delta := &rmpb.Consumption{
			RRU:                      1.0,
			WRU:                      2.0,
			ReadBytes:                10,
			WriteBytes:               20,
			TotalCpuTimeMs:           30.0,
			SqlLayerCpuTimeMs:        40.0,
			KvReadRpcCount:           50,
			KvWriteRpcCount:          60,
			ReadCrossAzTrafficBytes:  100,
			WriteCrossAzTrafficBytes: 200,
		}
		controller.ReportConsumption("test-group", delta)
		// check the consumption
		c2.mu.Lock()
		add(&totalConsumption, delta)
		require.Equal(t, c2.mu.consumption, &totalConsumption)
		c2.mu.Unlock()

		controller.ReportRUV2Consumption("test-group", 3.0, 4.0, 5.0)
		c2.mu.Lock()
		totalConsumption.TikvRUV2 += 3.0
		totalConsumption.TidbRUV2 += 4.0
		totalConsumption.TiflashRUV2 += 5.0
		require.Equal(t, c2.mu.consumption, &totalConsumption)
		c2.mu.Unlock()

		// test report with unknown group
		controller.ReportConsumption("unknown-name", delta)
		controller.ReportRUV2Consumption("unknown-name", 1.0, 1.0, 1.0)

		var expectResp []*rmpb.TokenBucketResponse
		recTestGroupAcquireTokenRequest := make(chan bool)
		mockProvider.On("AcquireTokenBuckets", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
			request := args.Get(1).(*rmpb.TokenBucketsRequest)
			var responses []*rmpb.TokenBucketResponse
			for _, req := range request.Requests {
				if req.ResourceGroupName == defaultResourceGroupName {
					// no response the default group request, that's mean `len(c.run.currentRequests) != 0` always.
					select {
					case <-ctx.Done():
						return
					case <-time.After(100 * time.Second):
					}
					responses = append(responses, &rmpb.TokenBucketResponse{
						ResourceGroupName: defaultResourceGroupName,
						GrantedRUTokens: []*rmpb.GrantedRUTokenBucket{
							{
								GrantedTokens: &rmpb.TokenBucket{
									Tokens: 100000,
								},
							},
						},
					})
				} else {
					responses = append(responses, &rmpb.TokenBucketResponse{
						ResourceGroupName: req.ResourceGroupName,
						GrantedRUTokens: []*rmpb.GrantedRUTokenBucket{
							{
								GrantedTokens: &rmpb.TokenBucket{
									Tokens: 100000,
								},
							},
						},
					})
				}
			}
			// receive test-group request
			if len(request.Requests) == 1 && request.Requests[0].ResourceGroupName == "test-group" {
				recTestGroupAcquireTokenRequest <- true
			}
			expectResp = responses
		}).Return(expectResp, nil)
		// wait default group request token by PeriodicReport.
		synctest.Sleep(2 * time.Second)
		counter := c2.run.requestUnitTokens
		counter.limiter.mu.Lock()
		counter.limiter.notify()
		counter.limiter.mu.Unlock()
		select {
		case res := <-recTestGroupAcquireTokenRequest:
			re.True(res)
		case <-time.After(5 * time.Second):
			re.Fail("timeout")
		}
	})
}

func TestTryGetController(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	mockProvider := newMockResourceGroupProvider()
	controller, err := NewResourceGroupController(ctx, 1, mockProvider, nil, constants.NullKeyspaceID)
	re.NoError(err)
	controller.Start(ctx)

	defaultResourceGroup := &rmpb.ResourceGroup{Name: defaultResourceGroupName, Mode: rmpb.GroupMode_RUMode, RUSettings: &rmpb.GroupRequestUnitSettings{RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 1000000}}}}
	testResourceGroup := &rmpb.ResourceGroup{Name: "test-group", Mode: rmpb.GroupMode_RUMode, RUSettings: &rmpb.GroupRequestUnitSettings{RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 1000000}}}}
	mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, defaultResourceGroupName), mock.Anything).Return(resourceGroupMetaResponse(t, defaultResourceGroup, 10), nil)
	mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "test-group"), mock.Anything).Return(resourceGroupMetaResponse(t, testResourceGroup, 10), nil)
	mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "test-group-non-existent"), mock.Anything).Return(resourceGroupMetaResponse(t, (*rmpb.ResourceGroup)(nil), 10), nil)

	gc, err := controller.tryGetResourceGroupController(ctx, "test-group-non-existent", false)
	re.Error(err)
	re.Nil(gc)
	gc, err = controller.tryGetResourceGroupController(ctx, defaultResourceGroupName, false)
	re.NoError(err)
	re.Equal(defaultResourceGroup, gc.getMeta())
	gc, err = controller.tryGetResourceGroupController(ctx, "test-group", false)
	re.NoError(err)
	re.Equal(testResourceGroup, gc.getMeta())
	requestInfo, responseInfo := NewTestRequestInfo(true, 1, 1, AccessCrossZone), NewTestResponseInfo(1, time.Millisecond, true)
	_, _, _, _, err = controller.OnRequestWait(ctx, "test-group", requestInfo)
	re.NoError(err)
	consumption, err := controller.OnResponse("test-group", requestInfo, responseInfo)
	re.NoError(err)
	re.NotEmpty(consumption)
	// Mark the tombstone manually to test the fallback case.
	gc, err = controller.tryGetResourceGroupController(ctx, "test-group", false)
	re.NoError(err)
	re.NotNil(gc)
	controller.tombstoneGroupCostController("test-group", 0)
	gc, err = controller.tryGetResourceGroupController(ctx, "test-group", false)
	re.Error(err)
	re.Nil(gc)
	gc, err = controller.tryGetResourceGroupController(ctx, "test-group", true)
	re.NoError(err)
	re.Equal(defaultResourceGroup, gc.getMeta())
	_, _, _, _, err = controller.OnRequestWait(ctx, "test-group", requestInfo)
	re.NoError(err)
	consumption, err = controller.OnResponse("test-group", requestInfo, responseInfo)
	re.NoError(err)
	re.NotEmpty(consumption)
	// Test the default group protection.
	gc, err = controller.tryGetResourceGroupController(ctx, defaultResourceGroupName, false)
	re.NoError(err)
	re.Equal(defaultResourceGroup, gc.getMeta())
	controller.tombstoneGroupCostController(defaultResourceGroupName, 0)
	gc, err = controller.tryGetResourceGroupController(ctx, defaultResourceGroupName, false)
	re.NoError(err)
	re.Equal(defaultResourceGroup, gc.getMeta())
	gc, err = controller.tryGetResourceGroupController(ctx, defaultResourceGroupName, true)
	re.NoError(err)
	re.Equal(defaultResourceGroup, gc.getMeta())
	_, _, _, _, err = controller.OnRequestWait(ctx, defaultResourceGroupName, requestInfo)
	re.NoError(err)
	consumption, err = controller.OnResponse(defaultResourceGroupName, requestInfo, responseInfo)
	re.NoError(err)
	re.NotEmpty(consumption)
}

func TestTryGetControllerConcurrentCreation(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	mockProvider := newMockResourceGroupProvider()
	controller, err := NewResourceGroupController(ctx, 1, mockProvider, nil, constants.NullKeyspaceID, WithMaxWaitDuration(5*time.Second))
	re.NoError(err)
	const callers = 32
	var fetched sync.WaitGroup
	fetched.Add(callers)
	group := &rmpb.ResourceGroup{Name: "test-group", Mode: rmpb.GroupMode_RUMode, RUSettings: &rmpb.GroupRequestUnitSettings{RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 1000000}}}}
	// Every caller misses the cache before any of them stores a controller.
	mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "test-group"), mock.Anything).
		Run(func(mock.Arguments) {
			fetched.Done()
			fetched.Wait()
		}).
		Return(resourceGroupMetaResponse(t, group, 10), nil)

	configUpdated := make(chan struct{})
	go func() {
		fetched.Wait()
		controller.applyConfig(DefaultConfig())
		close(configUpdated)
	}()
	results := make(chan *groupCostController, callers)
	for range callers {
		go func() {
			gc, _ := controller.tryGetResourceGroupController(ctx, "test-group", false)
			results <- gc
		}()
	}
	gcs := make([]*groupCostController, 0, callers)
	for range callers {
		gcs = append(gcs, <-results)
	}
	<-configUpdated
	// A caller that loses the race must use the registered controller, or
	// what it records is never reported.
	registered, ok := controller.loadGroupController("test-group")
	re.True(ok)
	for _, gc := range gcs {
		re.Same(registered, gc)
		re.Equal(5*time.Second, gc.mainCfg.LTBMaxWaitDuration)
	}
}

func TestTryGetControllerDuringSnapshotReload(t *testing.T) {
	for _, tc := range []struct {
		name    string
		deleted bool
		cached  bool
	}{
		{name: "updated"},
		{name: "deleted", deleted: true},
		{name: "cached-deleted", deleted: true, cached: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			ctx := t.Context()
			provider := &MockResourceGroupProvider{}
			provider.On("Get", mock.Anything, []byte(controllerConfigPath), mock.Anything).Return(&meta_storagepb.GetResponse{}, nil)
			controller, err := NewResourceGroupController(ctx, 1, provider, nil, constants.NullKeyspaceID)
			re.NoError(err)
			controller.loopCtx = ctx
			group := func(priority uint32) *rmpb.ResourceGroup {
				return &rmpb.ResourceGroup{Name: "g", Priority: priority, Mode: rmpb.GroupMode_RUMode,
					RUSettings: &rmpb.GroupRequestUnitSettings{RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 1000}}}}
			}
			started, release := make(chan struct{}), make(chan struct{})
			provider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "g"), mock.Anything).Run(func(mock.Arguments) {
				close(started)
				<-release
			}).Return(resourceGroupMetaResponse(t, group(1), 10), nil).Once()
			if tc.cached {
				provider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "g"), mock.Anything).Return(resourceGroupMetaResponse(t, group(1), 10), nil).Once()
				defaultGroup := group(1)
				defaultGroup.Name = defaultResourceGroupName
				provider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, defaultResourceGroupName), mock.Anything).Return(resourceGroupMetaResponse(t, defaultGroup, 20), nil)
			}
			var current *rmpb.ResourceGroup
			if !tc.deleted {
				current = group(8)
			}
			var snapshot []*rmpb.ResourceGroup
			if current != nil {
				snapshot = append(snapshot, current)
			}
			provider.On("LoadResourceGroups", mock.Anything).Return(snapshot, int64(20), nil)
			provider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "g"), mock.Anything).Return(resourceGroupMetaResponse(t, current, 20), nil)
			result := make(chan error, 1)
			go func() {
				_, err := controller.tryGetResourceGroupController(ctx, "g", false)
				result <- err
			}()
			<-started
			if tc.cached {
				_, err = controller.tryGetResourceGroupController(ctx, "g", false)
				re.NoError(err)
			}
			err = reloadResourceGroupMeta(ctx, controller)
			re.NoError(err)
			close(release)
			err = <-result
			cached, ok := controller.loadGroupController("g")
			if tc.deleted {
				re.Error(err)
				re.Equal(tc.cached, ok, "a deleted group must not be resurrected by an older read")
				if tc.cached {
					re.True(cached.tombstone.Load())
				}
			} else {
				re.NoError(err)
				re.True(ok)
				re.Equal(uint32(8), cached.getMeta().Priority)
			}
		})
	}
}

func TestTryGetControllerAfterSnapshotReload(t *testing.T) {
	for _, keyspaceID := range []uint32{constants.NullKeyspaceID, 7} {
		for _, state := range []string{"deleted", "updated", "created"} {
			t.Run(fmt.Sprintf("keyspace=%d/%s", keyspaceID, state), func(t *testing.T) {
				re := require.New(t)
				ctx := t.Context()
				provider := &MockResourceGroupProvider{}
				provider.On("Get", mock.Anything, []byte(controllerConfigPath), mock.Anything).Return(&meta_storagepb.GetResponse{}, nil)
				controller, err := NewResourceGroupController(ctx, 1, provider, nil, keyspaceID)
				re.NoError(err)
				group := &rmpb.ResourceGroup{Name: "g", Priority: 8, Mode: rmpb.GroupMode_RUMode,
					RUSettings: &rmpb.GroupRequestUnitSettings{RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 1000}}}}
				stale := proto.Clone(group).(*rmpb.ResourceGroup)
				stale.Priority = 1
				var snapshot []*rmpb.ResourceGroup
				if state == "updated" {
					snapshot = append(snapshot, group)
				}
				if state == "created" {
					stale = nil
				}
				// The standalone RM has not yet applied the snapshot's metadata changes.
				provider.On("GetResourceGroup", mock.Anything, "g", mock.Anything).Return(stale, nil).Maybe()
				provider.On("LoadResourceGroups", mock.Anything).Return(snapshot, int64(20), nil).Once()
				err = reloadResourceGroupMeta(ctx, controller)
				re.NoError(err)
				if state == "deleted" {
					group = nil
				}
				stored := group
				if stored != nil {
					stored = proto.Clone(group).(*rmpb.ResourceGroup)
					stored.RUStats = &rmpb.Consumption{RRU: 17}
				}
				provider.On("Get", mock.Anything, resourceGroupMetaKey(keyspaceID, "g"), mock.Anything).
					Return(resourceGroupMetaResponse(t, stored, 21), nil).Once()
				gc, err := controller.tryGetResourceGroupController(ctx, "g", false)
				if state == "deleted" {
					re.Error(err)
					re.Nil(gc)
					_, cached := controller.loadGroupController("g")
					re.False(cached, "a deleted uncached group must not be resurrected by the RM's stale cache")
				} else {
					re.NoError(err)
					re.Equal(group, gc.getMeta())
					cached, err := controller.tryGetResourceGroupController(ctx, "g", false)
					re.NoError(err)
					re.Same(gc, cached)
				}
				provider.AssertNotCalled(t, "GetResourceGroup", mock.Anything, "g", mock.Anything)
				provider.AssertExpectations(t)
			})
		}
	}
}

func TestTryGetControllerCancellationDuringSnapshotReload(t *testing.T) {
	for _, degraded := range []bool{false, true} {
		t.Run(fmt.Sprintf("degraded=%t", degraded), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				re := require.New(t)
				ctx := t.Context()
				provider := &MockResourceGroupProvider{}
				provider.On("Get", mock.Anything, []byte(controllerConfigPath), mock.Anything).Return(&meta_storagepb.GetResponse{}, nil)
				settings := &rmpb.GroupRequestUnitSettings{RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 1000}}}
				group := &rmpb.ResourceGroup{Name: "g", Mode: rmpb.GroupMode_RUMode, RUSettings: settings}
				controller, err := NewResourceGroupController(ctx, 1, provider, nil, constants.NullKeyspaceID, WithDegradedRUSettings(settings))
				re.NoError(err)
				cachedGroup := proto.Clone(group).(*rmpb.ResourceGroup)
				cachedGroup.Name = "cached"
				cached, err := newGroupCostController(cachedGroup, controller.GetConfig(), controller.lowTokenNotifyChan, controller.tokenBucketUpdateChan)
				re.NoError(err)
				controller.groupsController.Store("cached", cached)
				var fetchErr error
				if degraded {
					fetchErr = status.Error(codes.Unavailable, "metadata unavailable")
				}
				provider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "g"), mock.Anything).
					Return(resourceGroupMetaResponse(t, group, 21), fetchErr).Once()
				// Keep the cached group in the snapshot so reconciliation does not remove it.
				snapshotReady, releaseSnapshot := make(chan struct{}), make(chan struct{})
				provider.On("LoadResourceGroups", mock.Anything).Run(func(mock.Arguments) {
					close(snapshotReady)
					<-releaseSnapshot
				}).Return([]*rmpb.ResourceGroup{cachedGroup}, int64(20), nil).Once()
				reloaded := make(chan error, 1)
				go func() {
					err := reloadResourceGroupMeta(ctx, controller)
					reloaded <- err
				}()
				finishReload := sync.OnceFunc(func() {
					close(releaseSnapshot)
					re.NoError(<-reloaded)
				})
				defer finishReload()
				<-snapshotReady
				lookupCtx, cancel := context.WithCancel(ctx)
				defer cancel()
				lookupDone := make(chan error, 1)
				go func() {
					_, err := controller.tryGetResourceGroupController(lookupCtx, "g", false)
					lookupDone <- err
				}()
				synctest.Wait()
				re.Empty(lookupDone, "lookup must be waiting for publication access")
				cancel()
				synctest.Wait()
				select {
				case err := <-lookupDone:
					re.ErrorIs(err, context.Canceled)
				default:
					t.Error("canceled lookup must return before the snapshot is released")
				}
				gc, err := controller.tryGetResourceGroupController(lookupCtx, "cached", false)
				re.NoError(err)
				re.Same(cached, gc)
				finishReload()
				_, ok := controller.loadGroupController("g")
				re.False(ok, "canceled lookups must not publish a controller")
			})
		})
	}
}

func TestSnapshotReloadPreservesConcurrentGroupConsumption(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()
		provider := &MockResourceGroupProvider{}
		provider.On("Get", mock.Anything, []byte(controllerConfigPath), mock.Anything).Return(&meta_storagepb.GetResponse{}, nil)
		controller, err := NewResourceGroupController(ctx, 1, provider, nil, constants.NullKeyspaceID)
		re.NoError(err)
		controller.loopCtx = ctx
		for _, name := range []string{"deleted", "created", defaultResourceGroupName} {
			group := &rmpb.ResourceGroup{Name: name, Mode: rmpb.GroupMode_RUMode,
				RUSettings: &rmpb.GroupRequestUnitSettings{RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 1000}}}}
			revision := int64(21)
			if name == "deleted" {
				revision = 19
			}
			provider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, name), mock.Anything).Return(resourceGroupMetaResponse(t, group, revision), nil).Once()
		}
		_, err = controller.GetResourceGroup("deleted")
		re.NoError(err)

		snapshotReady, releaseSnapshot := make(chan struct{}), make(chan struct{})
		provider.On("LoadResourceGroups", mock.Anything).Run(func(mock.Arguments) {
			close(snapshotReady)
			<-releaseSnapshot
		}).Return([]*rmpb.ResourceGroup(nil), int64(20), nil).Once()
		reloaded := make(chan error, 1)
		go func() {
			err := reloadResourceGroupMeta(ctx, controller)
			reloaded <- err
		}()
		<-snapshotReady

		// This group was created after the snapshot revision and must survive its application.
		lookupDone := make(chan error, 1)
		go func() {
			_, err := controller.GetResourceGroup("created")
			if err == nil {
				controller.ReportConsumption("created", &rmpb.Consumption{RRU: 17})
			}
			lookupDone <- err
		}()
		// Wait until the lookup is blocked on metadata access, rather than merely scheduled.
		synctest.Wait()
		// A cache miss cannot publish while the snapshot is being acquired.
		var published bool
		select {
		case err = <-lookupDone:
			published = true
		default:
		}
		close(releaseSnapshot)
		re.NoError(<-reloaded)
		if !published {
			err = <-lookupDone
		}
		re.NoError(err)
		re.False(published, "snapshot acquisition must exclude cache publication")
		gc, ok := controller.loadGroupController("created")
		re.True(ok)
		re.Equal(float64(17), gc.mu.consumption.RRU)
		_, err = controller.GetResourceGroup("created")
		re.NoError(err)
		deleted, ok := controller.loadGroupController("deleted")
		re.True(ok)
		re.True(deleted.tombstone.Load(), "deletion must also work when the default group was not cached")
	})
}

func TestCleanUpResourceGroupJudgesWholeInterval(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	mockProvider := newMockResourceGroupProvider()
	controller, err := NewResourceGroupController(ctx, 1, mockProvider, nil, 0)
	re.NoError(err)

	newGroup := func(name string) *rmpb.ResourceGroup {
		return &rmpb.ResourceGroup{Name: name, Mode: rmpb.GroupMode_RUMode, RUSettings: &rmpb.GroupRequestUnitSettings{RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 1000000}}}}
	}
	for _, name := range []string{defaultResourceGroupName, "bursty", "idle", "deleted"} {
		mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, name), mock.Anything).Return(resourceGroupMetaResponse(t, newGroup(name), 10), nil)
		_, err = controller.tryGetResourceGroupController(ctx, name, false)
		re.NoError(err)
	}
	controller.tombstoneGroupCostController("deleted", 0)

	requestInfo, responseInfo := NewTestRequestInfo(true, 1, 1, AccessCrossZone), NewTestResponseInfo(1, time.Millisecond, true)
	consume := func(name string) {
		gc, err := controller.tryGetResourceGroupController(ctx, name, true)
		re.NoError(err)
		_, _, _, _, err = gc.onRequestWaitImpl(ctx, requestInfo)
		re.NoError(err)
		_, err = gc.onResponseImpl(requestInfo, responseInfo)
		re.NoError(err)
	}
	// cleanUpAfterIdleSecond simulates a cleanup pass that sees no consumption since the last state update.
	cleanUpAfterIdleSecond := func() {
		controller.executeOnAllGroups((*groupCostController).updateRunState)
		controller.cleanUpResourceGroup()
	}
	exists := func(name string) bool {
		_, ok := controller.loadGroupController(name)
		return ok
	}

	// The bursty group consumes during every cleanup interval, the tombstone only during the first one.
	consume("bursty")
	consume("deleted")
	cleanUpAfterIdleSecond()
	re.True(exists("bursty"))
	re.True(exists("idle"))
	re.True(exists("deleted"))

	consume("bursty")
	cleanUpAfterIdleSecond()
	re.True(exists("bursty"))
	re.False(exists("idle"))
	re.False(exists("deleted"))

	// The bursty group is deleted after two cleanup intervals without consumption.
	cleanUpAfterIdleSecond()
	re.True(exists("bursty"))
	cleanUpAfterIdleSecond()
	re.False(exists("bursty"))
}

func TestGetResourceGroup(t *testing.T) {
	ctx := t.Context()

	newResourceGroup := func(name string, fillRate uint64, burstLimit int64) *rmpb.ResourceGroup {
		return &rmpb.ResourceGroup{
			Name: name,
			Mode: rmpb.GroupMode_RUMode,
			RUSettings: &rmpb.GroupRequestUnitSettings{
				RU: &rmpb.TokenBucket{
					Settings: &rmpb.TokenLimitSettings{
						FillRate:   fillRate,
						BurstLimit: burstLimit,
					},
				},
			},
		}
	}
	wrapGetResourceGroupErr := func(name string, err error) error {
		if err == nil {
			return nil
		}
		return &errs.ErrClientGetResourceGroup{
			ResourceGroupName: name,
			Cause:             err.Error(),
			Err:               err,
		}
	}
	newController := func(t *testing.T, provider *MockResourceGroupProvider, opts ...ResourceControlCreateOption) *ResourceGroupsController {
		re := require.New(t)
		controller, err := NewResourceGroupController(ctx, 1, provider, nil, constants.NullKeyspaceID, opts...)
		re.NoError(err)
		return controller
	}

	degradedRUSettings := &rmpb.GroupRequestUnitSettings{
		RU: &rmpb.TokenBucket{
			Settings: &rmpb.TokenLimitSettings{
				FillRate:   50,
				BurstLimit: 100,
			},
		},
	}
	degradedResourceGroup := newResourceGroup("test-group", 50, 100)

	t.Run("reserved-default-is-created-lazily", func(t *testing.T) {
		re := require.New(t)
		provider := &MockResourceGroupProvider{}
		provider.On("Get", mock.Anything, []byte(controllerConfigPath), mock.Anything).Return(&meta_storagepb.GetResponse{}, nil)
		controller := newController(t, provider)
		group := newResourceGroup(defaultResourceGroupName, 1000, -1)
		provider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, defaultResourceGroupName), mock.Anything).
			Return(resourceGroupMetaResponse(t, nil, 10), nil).Once()
		provider.On("GetResourceGroup", mock.Anything, defaultResourceGroupName, mock.Anything).Return(group, nil).Once()
		gc, err := controller.tryGetResourceGroupController(ctx, defaultResourceGroupName, false)
		re.NoError(err)
		re.Equal(group, gc.getMeta())
		provider.AssertExpectations(t)
	})

	t.Run("single-group-uses-resource-manager", func(t *testing.T) {
		re := require.New(t)
		provider := &MockResourceGroupProvider{}
		provider.On("Get", mock.Anything, []byte(controllerConfigPath), mock.Anything).Return(&meta_storagepb.GetResponse{}, nil)
		controller := newController(t, provider, EnableSingleGroupByKeyspace())
		group := newResourceGroup(defaultResourceGroupName, 1000, -1)
		provider.On("GetResourceGroup", mock.Anything, defaultResourceGroupName, mock.Anything).Return(group, nil).Once()
		gc, err := controller.tryGetResourceGroupController(ctx, defaultResourceGroupName, false)
		re.NoError(err)
		re.Equal(group, gc.getMeta())
		provider.AssertNotCalled(t, "Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, defaultResourceGroupName), mock.Anything)
		provider.AssertExpectations(t)
	})

	t.Run("config-reload-during-degraded-lookups", func(t *testing.T) {
		re := require.New(t)
		mockProvider := newMockResourceGroupProvider()
		controller := newController(t, mockProvider, WithDegradedRUSettings(degradedRUSettings))
		mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "test-group"), mock.Anything).
			Return(resourceGroupMetaResponse(t, (*rmpb.ResourceGroup)(nil), 10), status.Error(codes.Unavailable, "resource manager unavailable"))
		var wg sync.WaitGroup
		wg.Go(func() {
			for range 32 {
				controller.applyConfig(DefaultConfig())
			}
		})
		defer wg.Wait()
		for range 32 {
			gc, err := controller.tryGetResourceGroupController(ctx, "test-group", false)
			re.NoError(err)
			re.Equal(degradedResourceGroup, gc.getMeta())
		}
	})

	t.Run("transient-rm-unavailability-uses-degraded-and-recovers", func(t *testing.T) {
		re := require.New(t)
		mockProvider := newMockResourceGroupProvider()
		controller := newController(t, mockProvider, WithDegradedRUSettings(degradedRUSettings))

		realGroup := newResourceGroup("test-group", 1000000, 0)
		mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "test-group"), mock.Anything).
			Return(resourceGroupMetaResponse(t, (*rmpb.ResourceGroup)(nil), 10), wrapGetResourceGroupErr("test-group", status.Error(codes.Unavailable, "resource manager unavailable"))).
			Once()
		mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "test-group"), mock.Anything).
			Return(resourceGroupMetaResponse(t, realGroup, 10), nil).
			Once()

		gc, err := controller.tryGetResourceGroupController(ctx, "test-group", false)
		re.NoError(err)
		re.Equal(degradedResourceGroup, gc.getMeta())

		gc, err = controller.tryGetResourceGroupController(ctx, "test-group", false)
		re.NoError(err)
		re.Equal(realGroup, gc.getMeta())
		mockProvider.AssertNumberOfCalls(t, "Get", 3)
	})

	t.Run("resource-group-not-found-returns-original-error", func(t *testing.T) {
		re := require.New(t)
		mockProvider := newMockResourceGroupProvider()
		controller := newController(t, mockProvider, WithDegradedRUSettings(degradedRUSettings))

		notFoundErr := wrapGetResourceGroupErr("test-group",
			status.Error(codes.Unknown, "[PD:resourcemanager:ErrGroupNotExists]the test-group resource group does not exist"))
		mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "test-group"), mock.Anything).
			Return(resourceGroupMetaResponse(t, (*rmpb.ResourceGroup)(nil), 10), notFoundErr).
			Once()

		gc, err := controller.tryGetResourceGroupController(ctx, "test-group", false)
		re.Error(err)
		re.Same(notFoundErr, err)
		re.Nil(gc)
		mockProvider.AssertNumberOfCalls(t, "Get", 2)
	})

	t.Run("caller-cancellation-returns-context-canceled", func(t *testing.T) {
		re := require.New(t)
		mockProvider := newMockResourceGroupProvider()
		controller := newController(t, mockProvider, WithDegradedRUSettings(degradedRUSettings))

		callerCtx, cancel := context.WithCancel(ctx)
		cancel()

		mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "test-group"), mock.Anything).
			Return(resourceGroupMetaResponse(t, (*rmpb.ResourceGroup)(nil), 10), status.Error(codes.Canceled, "caller context is done")).
			Once()

		gc, err := controller.tryGetResourceGroupController(callerCtx, "test-group", false)
		re.ErrorIs(err, context.Canceled)
		re.Equal(context.Canceled, err)
		re.Nil(gc)
		mockProvider.AssertNumberOfCalls(t, "Get", 2)
	})

	t.Run("caller-deadline-returns-context-deadline-exceeded", func(t *testing.T) {
		re := require.New(t)
		mockProvider := newMockResourceGroupProvider()
		controller := newController(t, mockProvider, WithDegradedRUSettings(degradedRUSettings))

		callerCtx, cancel := context.WithDeadline(ctx, time.Unix(0, 0))
		defer cancel()

		mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "test-group"), mock.Anything).
			Return(resourceGroupMetaResponse(t, (*rmpb.ResourceGroup)(nil), 10), status.Error(codes.DeadlineExceeded, "caller context is done")).
			Once()

		gc, err := controller.tryGetResourceGroupController(callerCtx, "test-group", false)
		re.ErrorIs(err, context.DeadlineExceeded)
		re.Equal(context.DeadlineExceeded, err)
		re.Nil(gc)
		mockProvider.AssertNumberOfCalls(t, "Get", 2)
	})

	t.Run("server-grpc-status-without-degraded-settings-preserves-original-error", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			code codes.Code
		}{
			{name: "canceled", code: codes.Canceled},
			{name: "deadline-exceeded", code: codes.DeadlineExceeded},
		} {
			t.Run(tc.name, func(t *testing.T) {
				re := require.New(t)
				activeCtx, cancel := context.WithCancel(context.Background())
				t.Cleanup(cancel)

				mockProvider := newMockResourceGroupProvider()
				controller := newController(t, mockProvider)

				serverErr := status.Error(tc.code, "resource manager returned an error")
				wrappedErr := &errs.ErrClientGetResourceGroup{
					ResourceGroupName: "test-group",
					Cause:             serverErr.Error(),
					Err:               serverErr,
				}
				mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "test-group"), mock.Anything).
					Return(resourceGroupMetaResponse(t, (*rmpb.ResourceGroup)(nil), 10), wrappedErr).
					Once()

				gc, err := controller.tryGetResourceGroupController(activeCtx, "test-group", false)
				re.Nil(gc)
				re.Same(wrappedErr, err)
				re.Same(serverErr, wrappedErr.Err)
				re.Equal(tc.code, status.Code(err))
				mockProvider.AssertNumberOfCalls(t, "Get", 2)
			})
		}
	})

	t.Run("grpc-deadline-exceeded-uses-degraded-group", func(t *testing.T) {
		re := require.New(t)
		mockProvider := newMockResourceGroupProvider()
		controller := newController(t, mockProvider, WithDegradedRUSettings(degradedRUSettings))

		mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "test-group"), mock.Anything).
			Return(resourceGroupMetaResponse(t, (*rmpb.ResourceGroup)(nil), 10), wrapGetResourceGroupErr("test-group", status.Error(codes.DeadlineExceeded, "rpc deadline exceeded"))).
			Once()

		gc, err := controller.tryGetResourceGroupController(ctx, "test-group", false)
		re.NoError(err)
		re.Equal(degradedResourceGroup, gc.getMeta())
		mockProvider.AssertNumberOfCalls(t, "Get", 2)
	})

	t.Run("generic-non-retryable-error-returns-original-error", func(t *testing.T) {
		re := require.New(t)
		mockProvider := newMockResourceGroupProvider()
		controller := newController(t, mockProvider, WithDegradedRUSettings(degradedRUSettings))

		permissionErr := wrapGetResourceGroupErr("test-group", status.Error(codes.PermissionDenied, "permission denied"))
		mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "test-group"), mock.Anything).
			Return(resourceGroupMetaResponse(t, (*rmpb.ResourceGroup)(nil), 10), permissionErr).
			Once()

		gc, err := controller.tryGetResourceGroupController(ctx, "test-group", false)
		re.Error(err)
		re.Same(permissionErr, err)
		re.Nil(gc)
		mockProvider.AssertNumberOfCalls(t, "Get", 2)
	})

	t.Run("without-degraded-settings-propagates-transient-error", func(t *testing.T) {
		re := require.New(t)
		mockProvider := newMockResourceGroupProvider()
		controller := newController(t, mockProvider)

		unavailableErr := wrapGetResourceGroupErr("test-group", status.Error(codes.Unavailable, "resource manager unavailable"))
		mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "test-group"), mock.Anything).
			Return(resourceGroupMetaResponse(t, (*rmpb.ResourceGroup)(nil), 10), unavailableErr).
			Once()

		gc, err := controller.tryGetResourceGroupController(ctx, "test-group", false)
		re.Error(err)
		re.Same(unavailableErr, err)
		re.Nil(gc)
		mockProvider.AssertNumberOfCalls(t, "Get", 2)
	})
}

func TestGetResourceGroupRuntimeState(t *testing.T) {
	testCases := []struct {
		name                            string
		responseBurstLimit              int64
		sendResponse                    bool
		resourceGroupName               string
		expectOK                        bool
		expectResourceGroupRuntimeState ResourceGroupRuntimeState
	}{
		{
			name:              "unknown before first token response",
			resourceGroupName: "test-group",
		},
		{
			name:               "unlimited response remains burstable",
			responseBurstLimit: -1,
			sendResponse:       true,
			resourceGroupName:  "test-group",
			expectOK:           true,
		},
		{
			name:               "override limited burst from token response",
			responseBurstLimit: 100,
			sendResponse:       true,
			resourceGroupName:  "test-group",
			expectOK:           true,
			expectResourceGroupRuntimeState: ResourceGroupRuntimeState{
				HasLimitedBurst: true,
			},
		},
		{
			name:               "unknown resource group",
			responseBurstLimit: 100,
			sendResponse:       true,
			resourceGroupName:  "unknown",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)

			group := &rmpb.ResourceGroup{
				Name: "test-group",
				Mode: rmpb.GroupMode_RUMode,
				RUSettings: &rmpb.GroupRequestUnitSettings{
					RU: &rmpb.TokenBucket{
						Settings: &rmpb.TokenLimitSettings{
							FillRate:   1000,
							BurstLimit: -1,
						},
					},
				},
			}
			gc, err := newGroupCostController(group, DefaultRUConfig(), make(chan notifyMsg), make(chan *groupCostController))
			re.NoError(err)

			controller := &ResourceGroupsController{}
			controller.groupsController.Store(group.Name, gc)

			if tc.sendResponse {
				controller.handleTokenBucketResponse([]*rmpb.TokenBucketResponse{
					{
						ResourceGroupName: group.Name,
						GrantedRUTokens: []*rmpb.GrantedRUTokenBucket{
							{
								GrantedTokens: &rmpb.TokenBucket{
									Settings: &rmpb.TokenLimitSettings{
										FillRate:   1000,
										BurstLimit: tc.responseBurstLimit,
									},
									Tokens: 1000,
								},
							},
						},
					},
				})
				// Mirror the main loop, which refreshes the derived state
				// (e.g. burstable) after handling token bucket responses.
				gc.updateRunState()
				gc.updateAvgRequestResourcePerSec()
			}

			state, ok := controller.GetResourceGroupRuntimeState(tc.resourceGroupName)
			re.Equal(tc.expectOK, ok)
			re.Equal(tc.expectResourceGroupRuntimeState, state)
		})
	}
}

func TestTokenBucketsRequestWithKeyspaceID(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	checkKeyspace := func(keyspaceID uint32) {
		mockProvider := newMockResourceGroupProvider()
		controller, err := NewResourceGroupController(ctx, 1, mockProvider, nil, keyspaceID)
		re.NoError(err)
		controller.Start(ctx)

		testResourceGroup := &rmpb.ResourceGroup{
			Name: "test-group",
			Mode: rmpb.GroupMode_RUMode,
			RUSettings: &rmpb.GroupRequestUnitSettings{
				RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 1000000}},
			},
		}
		mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "test-group"), mock.Anything).Return(resourceGroupMetaResponse(t, testResourceGroup, 10), nil)

		gc, err := controller.tryGetResourceGroupController(ctx, "test-group", false)
		re.NoError(err)
		re.NotNil(gc)

		requestReceived := make(chan bool, 1)

		mockProvider.On("AcquireTokenBuckets", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
			request := args.Get(1).(*rmpb.TokenBucketsRequest)
			re.Len(request.Requests, 1)
			req := request.Requests[0]
			re.NotNil(req.KeyspaceId)
			re.Equal(keyspaceID, req.GetKeyspaceId().GetValue())
			requestReceived <- true
		}).Return([]*rmpb.TokenBucketResponse{}, nil)

		// Trigger a low token report to ensure collectTokenBucketRequests is called
		counter := gc.run.requestUnitTokens
		counter.limiter.mu.Lock()
		counter.limiter.notify()
		counter.limiter.mu.Unlock()

		select {
		case <-requestReceived:
			// Success
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for AcquireTokenBuckets to be called")
		}
	}
	checkKeyspace(constants.NullKeyspaceID)
	checkKeyspace(1)
}

func TestGetRUVersionDefault(t *testing.T) {
	re := require.New(t)
	mockProvider := newMockResourceGroupProvider()
	gc, err := NewResourceGroupController(context.Background(), 1, mockProvider, nil, 1)
	re.NoError(err)

	// Default should return 1 (v1) when no policy is set.
	re.Equal(int32(1), gc.GetRUVersion())
}

func TestGetRUVersionAfterSet(t *testing.T) {
	re := require.New(t)
	mockProvider := newMockResourceGroupProvider()
	gc, err := NewResourceGroupController(context.Background(), 1, mockProvider, nil, 1)
	re.NoError(err)

	// Simulate ru_version update via atomic store.
	gc.ruVersion.Store(3)
	re.Equal(int32(3), gc.GetRUVersion())

	// Zero should return 1 (default).
	gc.ruVersion.Store(0)
	re.Equal(int32(1), gc.GetRUVersion())

	// Negative should also return 1 (default).
	gc.ruVersion.Store(-1)
	re.Equal(int32(1), gc.GetRUVersion())
}

func TestRUVersionFromControllerConfig(t *testing.T) {
	re := require.New(t)
	mockProvider := newMockResourceGroupProvider()
	// keyspaceID = 42
	gc, err := NewResourceGroupController(context.Background(), 1, mockProvider, nil, 42)
	re.NoError(err)

	// Simulate a controller config with RUVersionPolicy containing an override for keyspace 42.
	config := DefaultConfig()
	config.RUVersionPolicy = &RUVersionPolicy{
		Default:   1,
		Overrides: map[uint32]RUVersion{42: 3},
	}
	gc.updateRUVersionFromConfig(config)
	re.Equal(int32(3), gc.GetRUVersion())
}

func TestRUVersionOverrideFromControllerConfig(t *testing.T) {
	re := require.New(t)
	mockProvider := newMockResourceGroupProvider()
	// keyspaceID = 42
	gc, err := NewResourceGroupController(context.Background(), 1, mockProvider, nil, 42)
	re.NoError(err)

	// Override takes precedence over default.
	config := DefaultConfig()
	config.RUVersionPolicy = &RUVersionPolicy{
		Default:   5,
		Overrides: map[uint32]RUVersion{42: 3, 100: 7},
	}
	gc.updateRUVersionFromConfig(config)
	re.Equal(int32(3), gc.GetRUVersion())
}

func TestRUVersionDefaultFallback(t *testing.T) {
	re := require.New(t)
	mockProvider := newMockResourceGroupProvider()
	// keyspaceID = 42, no override for 42
	gc, err := NewResourceGroupController(context.Background(), 1, mockProvider, nil, 42)
	re.NoError(err)

	config := DefaultConfig()
	config.RUVersionPolicy = &RUVersionPolicy{
		Default:   5,
		Overrides: map[uint32]RUVersion{100: 7},
	}
	gc.updateRUVersionFromConfig(config)
	// No override for keyspace 42, use default.
	re.Equal(int32(5), gc.GetRUVersion())
}

func TestRUVersionNilPolicy(t *testing.T) {
	re := require.New(t)
	mockProvider := newMockResourceGroupProvider()
	gc, err := NewResourceGroupController(context.Background(), 1, mockProvider, nil, 42)
	re.NoError(err)

	// Set a non-default version first.
	gc.ruVersion.Store(5)
	re.Equal(int32(5), gc.GetRUVersion())

	// Nil policy resets to 0 (GetRUVersion returns 1 as default).
	config := DefaultConfig()
	config.RUVersionPolicy = nil
	gc.updateRUVersionFromConfig(config)
	re.Equal(int32(1), gc.GetRUVersion())
}

func TestRUVersionFromInitialControllerConfig(t *testing.T) {
	re := require.New(t)

	// Simulate a provider that returns a controller config with RUVersionPolicy.
	configWithPolicy := &Config{
		RUVersionPolicy: &RUVersionPolicy{
			Default:   1,
			Overrides: map[uint32]RUVersion{42: 3},
		},
	}
	configBytes, err := json.Marshal(configWithPolicy)
	re.NoError(err)

	mockProvider := &MockResourceGroupProvider{}
	mockProvider.On("Get", mock.Anything, []byte(controllerConfigPath), mock.Anything).Return(&meta_storagepb.GetResponse{
		Header: &meta_storagepb.ResponseHeader{Revision: 1},
		Kvs: []*meta_storagepb.KeyValue{
			{Value: configBytes},
		},
	}, nil)
	mockProvider.On("LoadResourceGroups", mock.Anything).Return([]*rmpb.ResourceGroup{}, int64(0), nil)
	mockProvider.On("Watch", mock.Anything, mock.Anything, mock.Anything).Return(make(chan *metastorage.WatchResponse), nil)

	gc, err := NewResourceGroupController(context.Background(), 1, mockProvider, nil, 42)
	re.NoError(err)
	// The initial load should set ruVersion from the policy.
	re.Equal(int32(3), gc.GetRUVersion())
}

func TestRUVersionWatchViaControllerConfig(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	mockProvider := &MockResourceGroupProvider{}
	mockProvider.On("Get", mock.Anything, []byte(controllerConfigPath), mock.Anything).Return(&meta_storagepb.GetResponse{
		Header: &meta_storagepb.ResponseHeader{Revision: 1},
	}, nil)
	mockProvider.On("LoadResourceGroups", mock.Anything).Return([]*rmpb.ResourceGroup{}, int64(0), nil)

	watchConfigChan := make(chan *metastorage.WatchResponse, 1)
	mockProvider.On("Watch", mock.Anything, pd.ControllerConfigPathPrefixBytes, mock.Anything).Return(watchConfigChan, nil)
	mockProvider.On("Watch", mock.Anything, mock.Anything, mock.Anything).Return(make(chan *metastorage.WatchResponse), nil)

	controller, err := NewResourceGroupController(ctx, 1, mockProvider, nil, 42)
	re.NoError(err)
	controller.Start(ctx)

	// Case 1: Config with RUVersionPolicy containing override for keyspace 42
	configWithPolicy := &Config{
		RUVersionPolicy: &RUVersionPolicy{
			Default:   1,
			Overrides: map[uint32]RUVersion{42: 3},
		},
	}
	val, _ := json.Marshal(configWithPolicy)
	watchConfigChan <- &metastorage.WatchResponse{
		Events: []*meta_storagepb.Event{{
			Type: meta_storagepb.Event_PUT,
			Kv:   &meta_storagepb.KeyValue{Value: val},
		}},
	}
	testutil.Eventually(re, func() bool {
		return controller.GetRUVersion() == 3
	})

	// Case 2: Config without RUVersionPolicy (nil) resets to default
	configNoPolicy := &Config{}
	val, _ = json.Marshal(configNoPolicy)
	watchConfigChan <- &metastorage.WatchResponse{
		Events: []*meta_storagepb.Event{{
			Type: meta_storagepb.Event_PUT,
			Kv:   &meta_storagepb.KeyValue{Value: val},
		}},
	}
	testutil.Eventually(re, func() bool {
		return controller.GetRUVersion() == 1 // Reset to default
	})
}
