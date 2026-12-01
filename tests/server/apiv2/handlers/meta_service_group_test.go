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

package handlers

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptrace"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/server/apiv2/handlers"
	"github.com/tikv/pd/server/config"
	"github.com/tikv/pd/tests"
)

type metaServiceGroupTestSuite struct {
	suite.Suite
	cleanup func()
	cluster *tests.TestCluster
	server  *tests.TestServer
}

func TestMetaServiceGroupTestSuite(t *testing.T) {
	suite.Run(t, new(metaServiceGroupTestSuite))
}

func mockMetaServiceGroups() map[string]string {
	return map[string]string{
		"etcd-group-0": "etcd-group-0.tidb-serverless.cluster.svc.local",
		"etcd-group-1": "etcd-group-1.tidb-serverless.cluster.svc.local",
		"etcd-group-2": "etcd-group-2.tidb-serverless.cluster.svc.local",
	}
}

func (suite *metaServiceGroupTestSuite) SetupTest() {
	re := suite.Require()
	ctx, cancel := context.WithCancel(context.Background())
	suite.cleanup = cancel
	cluster, err := tests.NewTestCluster(ctx, 1, func(conf *config.Config, _ string) {
		conf.Keyspace.WaitRegionSplit = false
		conf.Keyspace.MetaServiceGroups = mockMetaServiceGroups()
		conf.Keyspace.WaitRegionSplit = false
	})
	suite.cluster = cluster
	re.NoError(err)
	re.NoError(cluster.RunInitialServers())
	re.NotEmpty(cluster.WaitLeader())
	suite.server = cluster.GetLeaderServer()
	re.NoError(suite.server.BootstrapCluster())
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/keyspace/skipSplitRegion", "return(true)"))
}

func (suite *metaServiceGroupTestSuite) TearDownTest() {
	re := suite.Require()
	suite.cleanup()
	suite.cluster.Destroy()
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/keyspace/skipSplitRegion"))
}

func (suite *metaServiceGroupTestSuite) TestSplitTimeoutRollbackWithStatusPatch() {
	re, srv := suite.Require(), suite.server.GetServer()
	old := srv.GetPersistOptions().GetKeyspaceConfig()
	cfg := old.Clone()
	cfg.WaitRegionSplit, cfg.WaitRegionSplitTimeout.Duration = true, 500*time.Millisecond
	cfg.CheckRegionSplitInterval.Duration = 50 * time.Millisecond
	re.NoError(srv.SetKeyspaceConfig(old, cfg))
	const group = "etcd-group-0"
	const skipSplit = "github.com/tikv/pd/pkg/keyspace/skipSplitRegion"
	const commit = "github.com/tikv/pd/pkg/storage/kv/beforeTxnCommit"
	for _, params := range []*handlers.CreateKeyspaceByIDParams{
		{Name: "allocated-id"}, {Name: "explicit-id", ID: new(uint32(100))},
	} {
		suite.Run(params.Name, func() {
			t, re := suite.T(), suite.Require()
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			etcd := suite.server.GetEtcdClient()
			load := func(path string) []byte {
				value, err := etcdutil.GetValue(etcd, path)
				re.NoError(err)
				return value
			}
			checkStatus := func(enabled bool, count int) {
				var status endpoint.MetaServiceGroupStatus
				re.NoError(json.Unmarshal(load(keypath.MetaServiceGroupStatusPath(group)), &status))
				re.Equal(endpoint.MetaServiceGroupStatus{Enabled: enabled, AssignmentCount: count}, status)
			}
			patch := func(ctx context.Context, enabled bool, count *int) {
				mustPatchMetaServiceGroupStatus(ctx, re, suite.server, group, &keyspace.MetaServiceGroupStatusPatch{Enabled: &enabled, AssignmentCount: count})
			}
			patch(ctx, true, new(0))
			re.NoError(failpoint.Disable(skipSplit))
			defer func() { re.NoError(failpoint.Enable(skipSplit, "return(true)")) }()
			namePath := keypath.KeyspaceIDPath(params.Name)
			ready, reached := context.WithCancel(ctx)
			defer reached()
			resume, release := context.WithCancelCause(ctx)
			defer release(nil)
			re.NoError(failpoint.EnableCall(commit, func(ops []clientv3.Op) {
				if slices.ContainsFunc(ops, func(op clientv3.Op) bool { return op.IsDelete() && string(op.KeyBytes()) == namePath }) {
					reached()
					<-resume.Done()
				}
			}))
			defer func() { re.NoError(failpoint.Disable(commit)) }()
			var body []byte
			var code int
			done := make(chan error, 1)
			go func() {
				var err error
				body, code, err = PostKeyspace(ctx, suite.server, params)
				done <- err
			}()
			select {
			case <-ready.Done():
				re.NoError(ctx.Err(), "rollback never reached commit")
			case err := <-done:
				t.Fatalf("create returned HTTP %d before rollback reached commit: %s (%v)", code, body, err)
			}

			pendingID, err := strconv.ParseUint(string(load(namePath)), endpoint.SpaceIDBase, 32)
			re.NoError(err)
			id := uint32(pendingID)
			metaPath := keypath.KeyspaceMetaPath(id)
			// The regular keyspace loader would wait for the paused group's lock.
			var pending keyspacepb.KeyspaceMeta
			re.NoError(pending.Unmarshal(load(metaPath)))
			re.Equal(keyspacepb.KeyspaceState_DISABLED, pending.GetState())
			re.Equal(group, pending.GetConfig()[keyspace.MetaServiceGroupIDKey])
			checkStatus(true, 1)
			if manager := srv.GetMetaServiceGroupManager(); manager.TryRLock() {
				manager.RUnlock()
				t.Fatal("status PATCH can acquire its lock before rollback commits")
			}
			// Write the real PATCH request before releasing the paused transaction.
			trace := &httptrace.ClientTrace{WroteRequest: func(info httptrace.WroteRequestInfo) { release(info.Err) }}
			patch(httptrace.WithClientTrace(ctx, trace), false, nil)
			re.ErrorIs(context.Cause(resume), context.Canceled)
			checkStatus(false, 0)
			patch(ctx, true, new(20))
			checkStatus(true, 20)
			re.NoError(<-done)
			re.Equal(http.StatusInternalServerError, code, string(body))
			re.Contains(string(body), errs.ErrRegionSplitTimeout.Error())
			for _, path := range []string{metaPath, namePath, keypath.RegionLabelKeyPath(keyspace.MakeTxnLabelRule(id).ID)} {
				re.Nil(load(path), path)
			}

			re.NoError(failpoint.Enable(skipSplit, "return(true)"))
			retried := mustPostKeyspace(ctx, re, suite.server, params)
			re.Equal(params.Name, retried.GetName())
			re.Equal(keyspacepb.KeyspaceState_ENABLED, retried.GetState())
			re.Equal(group, retried.GetConfig()[keyspace.MetaServiceGroupIDKey])
			if params.ID == nil {
				re.NotEqual(id, retried.GetId())
			} else {
				re.Equal(*params.ID, retried.GetId())
			}
			re.Equal(strconv.FormatUint(uint64(retried.GetId()), endpoint.SpaceIDBase), string(load(namePath)))
			checkStatus(true, 21)
		})
	}
}

func collectStatus(re *require.Assertions, keyspaces []*keyspacepb.KeyspaceMeta) map[string]*handlers.MetaServiceGroupStatus {
	collectedStatuses := make(map[string]*handlers.MetaServiceGroupStatus)
	for _, meta := range keyspaces {
		id := meta.GetConfig()[keyspace.MetaServiceGroupIDKey]
		addresses := meta.GetConfig()[keyspace.MetaServiceGroupAddressesKey]
		re.NotEmpty(id)
		if collectedStatuses[id] == nil {
			collectedStatuses[id] = &handlers.MetaServiceGroupStatus{
				ID:        id,
				Addresses: addresses,
				Status: &endpoint.MetaServiceGroupStatus{
					Enabled:         true,
					AssignmentCount: 1,
				},
			}
		} else {
			re.Equal(id, collectedStatuses[id].ID)
			re.Equal(addresses, collectedStatuses[id].Addresses)
			collectedStatuses[id].Status.AssignmentCount++
		}
	}
	return collectedStatuses
}

// TestUpdateMetaServiceGroupsViaConfigAPI verifies that changing
// meta-service-groups through the generic /config API is routed through the
// MetaServiceGroupManager (UpdateGroupsSafely) rather than directly mutating the
// keyspace manager. The /config payload is merged into the existing config, so
// groups can be added or updated, and the change is reflected by the v2 API.
func (suite *metaServiceGroupTestSuite) TestUpdateMetaServiceGroupsViaConfigAPI() {
	re := suite.Require()
	// Adding a new group through /config should succeed and be visible via v2 API.
	added := mockMetaServiceGroups()
	added["etcd-group-x"] = suite.cluster.GetEtcdClient().Endpoints()[0]
	code, body := suite.setMetaServiceGroupsViaConfig(re, added)
	re.Equal(http.StatusOK, code, body)
	groups := mustLoadMetaServiceGroups(re, suite.server)
	re.Len(groups, len(added))
	var x *handlers.MetaServiceGroupStatus
	for _, group := range groups {
		if group.ID == "etcd-group-x" {
			x = group
		}
	}
	re.NotNil(x, "etcd-group-x should be added via /config")
	re.Equal(suite.cluster.GetEtcdClient().Endpoints()[0], x.Addresses)

	// Updating an existing group to an unhealthy endpoint should be rejected.
	added["etcd-group-x"] = "http://127.0.0.1:1"
	code, body = suite.setMetaServiceGroupsViaConfig(re, added)
	re.Equal(http.StatusBadRequest, code, body)
	re.Contains(body, "meta-service group etcd server is unhealthy")
	groups = mustLoadMetaServiceGroups(re, suite.server)
	for _, group := range groups {
		if group.ID == "etcd-group-x" {
			re.Equal(suite.cluster.GetEtcdClient().Endpoints()[0], group.Addresses)
		}
	}
}

func (suite *metaServiceGroupTestSuite) TestUpdateMetaServiceGroupsViaConfigAPIRejectsUnhealthyGroup() {
	re := suite.Require()
	groups := mockMetaServiceGroups()
	groups["unhealthy"] = "http://127.0.0.1:1"
	code, body := suite.setMetaServiceGroupsViaConfig(re, groups)
	re.Equal(http.StatusBadRequest, code, body)
	re.Contains(body, "meta-service group etcd server is unhealthy")
	for _, group := range mustLoadMetaServiceGroups(re, suite.server) {
		re.NotEqual("unhealthy", group.ID)
	}
}

func (suite *metaServiceGroupTestSuite) setMetaServiceGroupsViaConfig(re *require.Assertions, groups map[string]string) (int, string) {
	payload, err := json.Marshal(map[string]any{"keyspace.meta-service-groups": groups})
	re.NoError(err)
	httpReq, err := http.NewRequest(http.MethodPost, suite.server.GetAddr()+"/pd/api/v1/config", bytes.NewBuffer(payload))
	re.NoError(err)
	resp, err := tests.TestDialClient.Do(httpReq)
	re.NoError(err)
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	re.NoError(err)
	return resp.StatusCode, string(data)
}

func (suite *metaServiceGroupTestSuite) TestMetaServiceGroupOperations() {
	re := suite.Require()
	// Default keyspace must not contain any meta-service group config.
	defaultKeyspace := mustLoadKeyspaces(re, suite.server, keyspace.GetBootstrapKeyspaceName())
	re.NotContains(defaultKeyspace.GetConfig(), keyspace.MetaServiceGroupIDKey)
	re.NotContains(defaultKeyspace.GetConfig(), keyspace.MetaServiceGroupAddressesKey)
	// Meta-service groups are disabled by default and must be enabled before assignment.
	for _, group := range mustLoadMetaServiceGroups(re, suite.server) {
		re.False(group.Status.Enabled)
		mustEnableMetaServiceGroup(re, suite.server, group.ID)
	}
	// Create keyspaces and collect their meta-service group configs.
	keyspaces := mustMakeTestKeyspaces(re, suite.server, 20)
	collectedGroups := collectStatus(re, keyspaces)
	// Make sure result collected from keyspace config and load meta-service group api matches.
	groups := mustLoadMetaServiceGroups(re, suite.server)
	re.Len(groups, len(collectedGroups))
	for _, group := range groups {
		collectedStatus := collectedGroups[group.ID]
		re.Equal(collectedStatus.ID, group.ID)
		re.Equal(collectedStatus.Addresses, group.Addresses)
		re.Equal(collectedStatus.Status.AssignmentCount, group.Status.AssignmentCount)
		// Make sure keyspaces are relatively evenly distributed among meta-service groups.
		re.InDelta(collectedStatus.Status.AssignmentCount, len(keyspaces)/len(groups), 1)
	}
	// Add two more meta-service groups.
	addr4 := suite.cluster.GetEtcdClient().Endpoints()[0]
	addr5 := suite.cluster.GetEtcdClient().Endpoints()[0]
	patch := map[string]*string{
		"etcd-group-4": &addr4,
		"etcd-group-5": &addr5,
	}
	groups = mustPatchMetaServiceGroups(re, suite.server, patch)
	// Newly added groups are disabled by default; enable them so they become
	// eligible for keyspace assignment.
	mustEnableMetaServiceGroup(re, suite.server, "etcd-group-4")
	mustEnableMetaServiceGroup(re, suite.server, "etcd-group-5")
	re.Equal(len(groups), len(mockMetaServiceGroups())+len(patch))
	// Newly assigned meta-service group should have no assigned keyspace.
	for _, group := range groups {
		if collectedGroups[group.ID] == nil {
			re.Zero(group.Status.AssignmentCount)
		}
	}
	// Create more keyspaces and check that newly added meta-service groups are used.
	keyspaces = append(keyspaces, mustMakeTestKeyspaces(re, suite.server, 40)...)
	collectedGroups = collectStatus(re, keyspaces)
	groups = mustLoadMetaServiceGroups(re, suite.server)
	for _, group := range groups {
		collectedStatus := collectedGroups[group.ID]
		re.Equal(collectedStatus.ID, group.ID)
		re.Equal(collectedStatus.Addresses, group.Addresses)
		re.Equal(collectedStatus.Status.AssignmentCount, group.Status.AssignmentCount)
		// Make sure keyspaces are relatively evenly distributed among meta-service groups.
		re.InDelta(collectedStatus.Status.AssignmentCount, len(keyspaces)/len(groups), 1)
	}
	// Modify address of etcd-group-1
	newAddr := suite.cluster.GetEtcdClient().Endpoints()[0]
	modifyPatch := map[string]*string{
		"etcd-group-1": &newAddr,
	}
	groups = mustPatchMetaServiceGroups(re, suite.server, modifyPatch)
	found := false
	for _, group := range groups {
		if group.ID == "etcd-group-1" {
			found = true
			re.Equal(newAddr, group.Addresses)
		}
	}
	re.True(found, "etcd-group-1 should exist after modify")

	// Deleting a group with assigned keyspaces should be rejected.
	rejectPatch := map[string]*string{
		"etcd-group-2": nil,
	}
	mustPatchMetaServiceGroupsFail(re, suite.server, rejectPatch)

	// Deleting etcd-group-4 should also be rejected once it has assigned keyspaces.
	deletePatch := map[string]*string{
		"etcd-group-4": nil,
	}
	mustPatchMetaServiceGroupsFail(re, suite.server, deletePatch)

	// A top-level JSON null body should be rejected rather than treated as a no-op.
	mustPatchMetaServiceGroupsRawFail(re, suite.server, []byte("null"))

	// A group ID with a '/' would not be addressable via /{id}/status, so it is
	// rejected on add/update.
	invalidIDAddr := "etcd-group-x.tidb-serverless.cluster.svc.local"
	mustPatchMetaServiceGroupsFail(re, suite.server, map[string]*string{
		"etcd/group/x": &invalidIDAddr,
	})

	// Duplicated group IDs after normalization should be rejected.
	normalizedDuplicateAddr := "etcd-group-6.tidb-serverless.cluster.svc.local"
	normalizedDuplicatePatch := map[string]*string{
		"etcd-group-6":   &normalizedDuplicateAddr,
		" etcd-group-6 ": nil, //nolint:gocritic // The whitespace is intentional to verify ID normalization.
	}
	mustPatchMetaServiceGroupsFail(re, suite.server, normalizedDuplicatePatch)

	// Delete a newly-added group with no assigned keyspaces.
	unusedAddr := suite.cluster.GetEtcdClient().Endpoints()[0]
	groups = mustPatchMetaServiceGroups(re, suite.server, map[string]*string{
		"etcd-group-unused": &unusedAddr,
	})
	re.Len(groups, len(collectedGroups)+1)
	groups = mustPatchMetaServiceGroups(re, suite.server, map[string]*string{
		"etcd-group-unused": nil,
	})
	for _, group := range groups {
		re.NotEqual("etcd-group-unused", group.ID)
	}
}
