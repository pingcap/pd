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

package keyspace_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"

	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/opt"
	bs "github.com/tikv/pd/pkg/basicserver"
	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace"
	"github.com/tikv/pd/pkg/keyspace/constant"
	mcs "github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/tempurl"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/utils/tsoutil"
	"github.com/tikv/pd/server/apiv2/handlers"
	"github.com/tikv/pd/tests"
	"github.com/tikv/pd/tests/integrations/mcs/utils"
	handlersutil "github.com/tikv/pd/tests/server/apiv2/handlers"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

const (
	skipSplitRegion      = "github.com/tikv/pd/pkg/keyspace/skipSplitRegion"
	keyspaceGroupsPrefix = "/pd/api/v2/tso/keyspace-groups"
)

type keyspaceGroupTestSuite struct {
	suite.Suite
	ctx              context.Context
	cleanupFunc      testutil.CleanupFunc
	cluster          *tests.TestCluster
	server           *tests.TestServer
	backendEndpoints string
}

func TestKeyspaceGroupTestSuite(t *testing.T) {
	suite.Run(t, new(keyspaceGroupTestSuite))
}

func (suite *keyspaceGroupTestSuite) SetupTest() {
	re := suite.Require()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/keyspace/acceleratedAllocNodes", `return(true)`))
	re.NoError(failpoint.Enable(skipSplitRegion, "return(true)"))
	ctx, cancel := context.WithCancel(context.Background())
	suite.ctx = ctx
	cluster, err := tests.NewTestClusterWithKeyspaceGroup(suite.ctx, 1)
	suite.cluster = cluster
	re.NoError(err)
	re.NoError(cluster.RunInitialServers())
	re.NotEmpty(cluster.WaitLeader())
	suite.server = cluster.GetLeaderServer()
	re.NoError(suite.server.BootstrapCluster())
	suite.backendEndpoints = suite.server.GetAddr()
	suite.cleanupFunc = func() {
		cancel()
	}
}

func (suite *keyspaceGroupTestSuite) TearDownTest() {
	re := suite.Require()
	suite.cleanupFunc()
	suite.cluster.Destroy()
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/keyspace/acceleratedAllocNodes"))
	re.NoError(failpoint.Disable(skipSplitRegion))
}

// getTSOServerURLs gets the TSO server URLs from PD, mimicking the client's getTSOServer logic
func (suite *keyspaceGroupTestSuite) getTSOServerURLs() ([]string, error) {
	// Connect to PD via gRPC
	// Remove "http://" or "https://" prefix if present, as gRPC Dial expects address without scheme
	addr := suite.backendEndpoints
	addr = strings.TrimPrefix(addr, "http://")

	conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials())) //nolint:staticcheck
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	// Call GetClusterInfo to get TsoUrls (same as client's discoverMicroservice does)
	pdClient := pdpb.NewPDClient(conn)
	resp, err := pdClient.GetClusterInfo(suite.ctx, &pdpb.GetClusterInfoRequest{})
	if err != nil {
		return nil, err
	}

	return resp.TsoUrls, nil
}

// closeAllTSONodesAndWait closes all TSO nodes and waits for them to deregister from etcd
func (suite *keyspaceGroupTestSuite) closeAllTSONodesAndWait(re *require.Assertions, nodes map[string]bs.Server) {
	// Close all TSO nodes
	nodeCount := 0
	for _, node := range nodes {
		node.Close()
		nodeCount++
	}

	// Wait for nodes to deregister from etcd (TTL is 3 seconds)
	// Use the same logic as client's getTSOServer: check if TsoUrls is empty
	testutil.Eventually(re, func() bool {
		// Get TSO server URLs using the same method as client's getTSOServer
		tsoURLs, err := suite.getTSOServerURLs()
		if err != nil {
			return false
		}

		// Check if TsoUrls is empty (same condition as in client's getTSOServer)
		// When len(tsoURLs) == 0, client will enter the fallback logic
		noTSOServers := len(tsoURLs) == 0
		return noTSOServers
	}, testutil.WithWaitFor(10*time.Second), testutil.WithTickInterval(500*time.Millisecond))
}

func (suite *keyspaceGroupTestSuite) TestAllocNodesUpdate() {
	re := suite.Require()
	// add three nodes.
	nodes := make(map[string]bs.Server)
	var cleanups []func()
	defer func() {
		for _, cleanup := range cleanups {
			cleanup()
		}
	}()
	for range mcs.DefaultKeyspaceGroupReplicaCount + 1 {
		s, cleanup := tests.StartSingleTSOTestServer(suite.ctx, re, suite.backendEndpoints, tempurl.Alloc())
		cleanups = append(cleanups, cleanup)
		nodes[s.GetAddr()] = s
	}
	tests.WaitForPrimaryServing(re, nodes)

	// create a keyspace group.
	kgs := &handlers.CreateKeyspaceGroupParams{KeyspaceGroups: []*endpoint.KeyspaceGroup{
		{
			ID:       uint32(1),
			UserKind: endpoint.Standard.String(),
		},
	}}
	code := suite.tryCreateKeyspaceGroup(re, kgs)
	re.Equal(http.StatusOK, code)

	// alloc nodes for the keyspace group.
	id := 1
	params := &handlers.AllocNodesForKeyspaceGroupParams{
		Replica: mcs.DefaultKeyspaceGroupReplicaCount,
	}
	got, code := suite.tryAllocNodesForKeyspaceGroup(re, id, params)
	re.Equal(http.StatusOK, code)
	re.Len(got, mcs.DefaultKeyspaceGroupReplicaCount)
	oldMembers := make(map[string]struct{})
	for _, member := range got {
		re.Contains(nodes, member.Address)
		oldMembers[member.Address] = struct{}{}
	}

	// alloc node update to 3.
	params.Replica = mcs.DefaultKeyspaceGroupReplicaCount + 1
	got, code = suite.tryAllocNodesForKeyspaceGroup(re, id, params)
	re.Equal(http.StatusOK, code)
	re.Len(got, params.Replica)
	newMembers := make(map[string]struct{})
	for _, member := range got {
		re.Contains(nodes, member.Address)
		newMembers[member.Address] = struct{}{}
	}
	for member := range oldMembers {
		// old members should be in new members.
		re.Contains(newMembers, member)
	}
}

func (suite *keyspaceGroupTestSuite) TestAllocReplica() {
	re := suite.Require()
	nodes := make(map[string]bs.Server)
	var cleanups []func()
	defer func() {
		for _, cleanup := range cleanups {
			cleanup()
		}
	}()
	for range mcs.DefaultKeyspaceGroupReplicaCount {
		s, cleanup := tests.StartSingleTSOTestServer(suite.ctx, re, suite.backendEndpoints, tempurl.Alloc())
		cleanups = append(cleanups, cleanup)
		nodes[s.GetAddr()] = s
	}
	tests.WaitForPrimaryServing(re, nodes)

	// miss replica.
	id := 1
	params := &handlers.AllocNodesForKeyspaceGroupParams{}
	got, code := suite.tryAllocNodesForKeyspaceGroup(re, id, params)
	re.Equal(http.StatusBadRequest, code)
	re.Empty(got)

	// replica is less than default replica.
	params = &handlers.AllocNodesForKeyspaceGroupParams{
		Replica: mcs.DefaultKeyspaceGroupReplicaCount - 1,
	}
	_, code = suite.tryAllocNodesForKeyspaceGroup(re, id, params)
	re.Equal(http.StatusBadRequest, code)

	// there is no any keyspace group.
	params = &handlers.AllocNodesForKeyspaceGroupParams{
		Replica: mcs.DefaultKeyspaceGroupReplicaCount,
	}
	_, code = suite.tryAllocNodesForKeyspaceGroup(re, id, params)
	re.Equal(http.StatusBadRequest, code)

	// create a keyspace group.
	kgs := &handlers.CreateKeyspaceGroupParams{KeyspaceGroups: []*endpoint.KeyspaceGroup{
		{
			ID:       uint32(id),
			UserKind: endpoint.Standard.String(),
		},
	}}
	code = suite.tryCreateKeyspaceGroup(re, kgs)
	re.Equal(http.StatusOK, code)
	params = &handlers.AllocNodesForKeyspaceGroupParams{
		Replica: mcs.DefaultKeyspaceGroupReplicaCount,
	}
	got, code = suite.tryAllocNodesForKeyspaceGroup(re, id, params)
	re.Equal(http.StatusOK, code)
	for _, member := range got {
		re.Contains(nodes, member.Address)
	}

	// the keyspace group is exist, but the replica is more than the num of nodes.
	params = &handlers.AllocNodesForKeyspaceGroupParams{
		Replica: mcs.DefaultKeyspaceGroupReplicaCount + 1,
	}
	_, code = suite.tryAllocNodesForKeyspaceGroup(re, id, params)
	re.Equal(http.StatusBadRequest, code)

	// the keyspace group is exist, the new replica is more than the old replica.
	s2, cleanup2 := tests.StartSingleTSOTestServer(suite.ctx, re, suite.backendEndpoints, tempurl.Alloc())
	defer cleanup2()
	nodes[s2.GetAddr()] = s2
	tests.WaitForPrimaryServing(re, nodes)
	params = &handlers.AllocNodesForKeyspaceGroupParams{
		Replica: mcs.DefaultKeyspaceGroupReplicaCount + 1,
	}
	got, code = suite.tryAllocNodesForKeyspaceGroup(re, id, params)
	re.Equal(http.StatusOK, code)
	for _, member := range got {
		re.Contains(nodes, member.Address)
	}

	// the keyspace group is exist, the new replica is equal to the old replica.
	params = &handlers.AllocNodesForKeyspaceGroupParams{
		Replica: mcs.DefaultKeyspaceGroupReplicaCount + 1,
	}
	_, code = suite.tryAllocNodesForKeyspaceGroup(re, id, params)
	re.Equal(http.StatusBadRequest, code)

	// the keyspace group is exist, the new replica is less than the old replica.
	params = &handlers.AllocNodesForKeyspaceGroupParams{
		Replica: mcs.DefaultKeyspaceGroupReplicaCount,
	}
	_, code = suite.tryAllocNodesForKeyspaceGroup(re, id, params)
	re.Equal(http.StatusBadRequest, code)

	// the keyspace group is not exist.
	id = 2
	params = &handlers.AllocNodesForKeyspaceGroupParams{
		Replica: mcs.DefaultKeyspaceGroupReplicaCount,
	}
	_, code = suite.tryAllocNodesForKeyspaceGroup(re, id, params)
	re.Equal(http.StatusBadRequest, code)
}

func (suite *keyspaceGroupTestSuite) TestSetNodes() {
	re := suite.Require()
	nodes := make(map[string]bs.Server)
	nodesList := []string{}
	var cleanups []func()
	defer func() {
		for _, cleanup := range cleanups {
			cleanup()
		}
	}()
	for range mcs.DefaultKeyspaceGroupReplicaCount {
		s, cleanup := tests.StartSingleTSOTestServer(suite.ctx, re, suite.backendEndpoints, tempurl.Alloc())
		cleanups = append(cleanups, cleanup)
		nodes[s.GetAddr()] = s
		nodesList = append(nodesList, s.GetAddr())
	}
	tests.WaitForPrimaryServing(re, nodes)

	// the keyspace group is not exist.
	id := 1
	params := &handlers.SetNodesForKeyspaceGroupParams{
		Nodes: nodesList,
	}
	_, code := suite.trySetNodesForKeyspaceGroup(re, id, params)
	re.Equal(http.StatusBadRequest, code)

	// the keyspace group is exist.
	kgs := &handlers.CreateKeyspaceGroupParams{KeyspaceGroups: []*endpoint.KeyspaceGroup{
		{
			ID:       uint32(id),
			UserKind: endpoint.Standard.String(),
		},
	}}
	code = suite.tryCreateKeyspaceGroup(re, kgs)
	re.Equal(http.StatusOK, code)
	params = &handlers.SetNodesForKeyspaceGroupParams{
		Nodes: nodesList,
	}
	kg, code := suite.trySetNodesForKeyspaceGroup(re, id, params)
	re.Equal(http.StatusOK, code)
	re.Len(kg.Members, 2)
	for _, member := range kg.Members {
		re.Contains(nodes, member.Address)
	}

	// the keyspace group is exist, but the nodes is not exist.
	params = &handlers.SetNodesForKeyspaceGroupParams{
		Nodes: append(nodesList, "pingcap.com:2379"),
	}
	_, code = suite.trySetNodesForKeyspaceGroup(re, id, params)
	re.Equal(http.StatusBadRequest, code)

	// the keyspace group is exist, but the count of nodes is less than the default replica.
	params = &handlers.SetNodesForKeyspaceGroupParams{
		Nodes: []string{nodesList[0]},
	}
	_, code = suite.trySetNodesForKeyspaceGroup(re, id, params)
	re.Equal(http.StatusOK, code)

	// the keyspace group is not exist.
	id = 2
	params = &handlers.SetNodesForKeyspaceGroupParams{
		Nodes: nodesList,
	}
	_, code = suite.trySetNodesForKeyspaceGroup(re, id, params)
	re.Equal(http.StatusBadRequest, code)
}

func (suite *keyspaceGroupTestSuite) TestCreateKeyspaceRejectsConcurrentReassignment() {
	srv := suite.server.GetServer()
	manager, groups := srv.GetKeyspaceManager(), srv.GetKeyspaceGroupManager()
	etcd, regions := suite.server.GetEtcdClient(), srv.GetBasicCluster()
	const groupKey = keyspace.TSOKeyspaceGroupIDKey
	const commit = "github.com/tikv/pd/pkg/storage/kv/beforeTxnCommit"
	standard := endpoint.Standard.String()
	for i, tc := range []struct {
		name                                               string
		id                                                 *uint32
		wide, deleteFirst, split, timeout, merge, conflict bool
	}{
		{name: "allocated-id", split: true},
		{name: "explicit-id", id: new(uint32(100)), split: true},
		{name: "delete-first", id: new(uint32(200)), deleteFirst: true},
		{name: "wide-group-id", wide: true},
		{name: "allocated-id-timeout", timeout: true},
		{name: "explicit-id-timeout", id: new(uint32(300)), timeout: true, wide: true},
		{name: "timeout-after-group-merge", timeout: true, merge: true},
		{name: "rollback-commit-conflict", timeout: true, conflict: true},
	} {
		suite.Run(tc.name, func() {
			t, re := suite.T(), suite.Require()
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			prev := srv.GetPersistOptions().GetKeyspaceConfig()
			next := prev.Clone()
			next.WaitRegionSplit, next.WaitRegionSplitTimeout.Duration = true, 15*time.Second
			if tc.timeout {
				next.WaitRegionSplitTimeout.Duration = 5 * time.Second
			}
			re.NoError(srv.SetKeyspaceConfig(prev, next))
			name, source := fmt.Sprintf("create_reassign_%d", i), uint32(7+3*i)
			target := source + 1
			deleteGroupOnCleanup := func(id uint32) {
				t.Cleanup(func() {
					_, err := groups.DeleteKeyspaceGroupByID(id)
					re.NoError(err)
				})
			}
			createGroup := func(group *endpoint.KeyspaceGroup) {
				group.UserKind = standard
				handlersutil.MustCreateKeyspaceGroup(re, suite.server, &handlers.CreateKeyspaceGroupParams{
					KeyspaceGroups: []*endpoint.KeyspaceGroup{group},
				})
				deleteGroupOnCleanup(group.ID)
			}
			createGroup(&endpoint.KeyspaceGroup{ID: source})
			var splitMember *keyspacepb.KeyspaceMeta
			if tc.split {
				splitMember = handlersutil.MustCreateKeyspace(re, suite.server, &handlers.CreateKeyspaceParams{
					Name: fmt.Sprintf("split_member_%d", i), Config: map[string]string{keyspace.UserKindKey: standard},
				})
			}
			re.NoError(failpoint.Disable(skipSplitRegion))
			defer func() { re.NoError(failpoint.Enable(skipSplitRegion, "return(true)")) }()
			var request sync.WaitGroup
			var body []byte
			var code int
			var postErr error
			request.Go(func() {
				body, code, postErr = handlersutil.PostKeyspace(ctx, suite.server, &handlers.CreateKeyspaceByIDParams{
					ID: tc.id, Name: name, Config: map[string]string{keyspace.UserKindKey: standard},
				})
			})
			defer request.Wait()

			var pending *keyspacepb.KeyspaceMeta
			re.Eventually(func() bool {
				var err error
				pending, err = manager.LoadKeyspace(name)
				return err == nil && pending.GetState() == keyspacepb.KeyspaceState_DISABLED &&
					pending.GetConfig()[groupKey] == strconv.FormatUint(uint64(source), 10)
			}, 4*time.Second, 20*time.Millisecond)
			id := pending.GetId()
			metaPath, namePath := keypath.KeyspaceMetaPath(id), keypath.KeyspaceIDPath(name)
			labelPath := keypath.RegionLabelKeyPath(keyspace.MakeTxnLabelRule(id).ID)
			re.Eventually(func() bool {
				value, err := etcdutil.GetValue(etcd, labelPath)
				return err == nil && len(value) > 0
			}, 4*time.Second, 20*time.Millisecond)
			checkMeta := func() {
				meta, err := manager.LoadKeyspace(name)
				re.NoError(err)
				re.Equal(pending, meta)
			}
			checkGroup := func(members ...uint32) {
				group, err := groups.GetKeyspaceGroupByID(target)
				re.NoError(err)
				re.NotNil(group)
				re.ElementsMatch(members, group.Keyspaces)
			}
			checkMembership := func(keyspaceID uint32, want ...uint32) {
				allGroups, err := groups.GetKeyspaceGroups(constant.DefaultKeyspaceGroupID, 0)
				re.NoError(err)
				var membership []uint32
				for _, group := range allGroups {
					for _, member := range group.Keyspaces {
						if member == keyspaceID {
							membership = append(membership, group.ID)
						}
					}
				}
				re.ElementsMatch(want, membership)
			}
			load := func(path string) []byte {
				value, err := etcdutil.GetValue(etcd, path)
				re.NoError(err)
				return value
			}
			patch := func(keyspaceName, groupID string, checks ...func([]byte, int, http.Header)) {
				body := fmt.Appendf(nil, `{"config":{%q:%q}}`, groupKey, groupID)
				url := suite.backendEndpoints + "/pd/api/v2/keyspaces/" + keyspaceName + "/config"
				re.NoError(testutil.CheckPatchJSON(tests.TestDialClient, url, body, checks...))
			}
			targetGroup := &endpoint.KeyspaceGroup{ID: target}
			if tc.split {
				targetGroup.Members = make([]endpoint.KeyspaceGroupMember, mcs.DefaultKeyspaceGroupReplicaCount)
			}
			if tc.timeout {
				// Older release branches allow group creation with preassigned keyspaces.
				targetGroup.Keyspaces = []uint32{id}
			}
			createGroup(targetGroup)
			if tc.deleteFirst {
				handlersutil.MustDeleteKeyspaceGroup(re, suite.server, source)
			}
			expectCreationInProgress := []func([]byte, int, http.Header){
				testutil.Status(re, http.StatusBadRequest),
				testutil.StringContain(re, "keyspace creation is in progress"),
			}
			targetID := strconv.FormatUint(uint64(target), 10)
			wideID := strconv.FormatUint(1<<32+uint64(target), 10)
			if tc.wide {
				patch(name, wideID, expectCreationInProgress...)
			}
			patch(name, targetID, expectCreationInProgress...)
			checkMeta()
			checkGroup(targetGroup.Keyspaces...)
			if tc.split {
				patch(splitMember.GetName(), targetID, testutil.StatusOK(re))
				splitID := target + 1
				deleteGroupOnCleanup(splitID)
				handlersutil.MustSplitKeyspaceGroup(re, suite.server, target, &handlers.SplitKeyspaceGroupByIDParams{
					NewID:           splitID,
					StartKeyspaceID: min(id, splitMember.GetId()),
					EndKeyspaceID:   max(id, splitMember.GetId()),
				})
				handlersutil.MustFinishSplitKeyspaceGroup(re, suite.server, splitID)
				checkGroup()
				checkMembership(splitMember.GetId(), splitID)
			}
			if tc.merge {
				createGroup(&endpoint.KeyspaceGroup{ID: target + 1})
				handlersutil.MustMergeKeyspaceGroup(re, suite.server, target+1, &handlers.MergeKeyspaceGroupsParams{MergeList: []uint32{target}})
				target++
				checkGroup(id)
			}
			conflicts := make(chan error, 2)
			if tc.conflict {
				path := keypath.KeyspaceGroupIDPath(target)
				value := load(path)
				re.NotEmpty(value)
				re.NoError(failpoint.EnableCall(commit, func(ops []clientv3.Op) {
					if slices.ContainsFunc(ops, func(op clientv3.Op) bool { return op.IsDelete() && string(op.KeyBytes()) == metaPath }) {
						_, err := etcd.Put(ctx, path, string(value))
						select {
						case conflicts <- err:
						default:
						}
					}
				}))
				defer func() { re.NoError(failpoint.Disable(commit)) }()
			}
			addSplitBoundaries := func() {
				bounds := keyspace.MakeRegionBound(id)
				regions.PutRegion(core.NewRegionInfo(&metapb.Region{Id: 101, StartKey: bounds.TxnLeftBound, EndKey: bounds.TxnRightBound}, nil))
				regions.PutRegion(core.NewRegionInfo(&metapb.Region{Id: 102, StartKey: bounds.TxnRightBound}, nil))
				t.Cleanup(func() {
					regions.RemoveRegionIfExist(101)
					regions.RemoveRegionIfExist(102)
				})
			}
			if !tc.timeout {
				addSplitBoundaries()
			}
			request.Wait()
			re.NoError(postErr)
			if tc.timeout || tc.deleteFirst {
				re.Equal(http.StatusInternalServerError, code, string(body))
			}
			if tc.timeout {
				re.Contains(string(body), errs.ErrRegionSplitTimeout.Error())
			}
			cachedGroup := target
			switch {
			case tc.conflict:
				re.Len(conflicts, 1, "rollback must make a single commit attempt")
				re.NoError(<-conflicts)
				checkMeta()
				checkGroup(id)
				checkMembership(id, target)
				re.NotEmpty(load(labelPath))
			case tc.timeout || tc.deleteFirst:
				re.Nil(load(namePath))
				re.False(manager.KeyspaceExist(id))
				checkGroup()
				checkMembership(id)
				if tc.deleteFirst {
					re.Contains(string(body), fmt.Sprintf("keyspace group %d", source))
					_, err := manager.LoadKeyspaceByID(id)
					re.ErrorIs(err, errs.ErrKeyspaceNotFound)
					_, err = manager.LoadKeyspace(name)
					re.ErrorIs(err, errs.ErrKeyspaceNotFound)
					return
				}
				re.Nil(load(metaPath))
				re.Nil(load(labelPath))
				_, err := groups.GetGroupByKeyspaceID(id)
				re.ErrorIs(err, errs.ErrKeyspaceNotInAnyKeyspaceGroup)
				addSplitBoundaries()
				reused := handlersutil.MustCreateKeyspaceByID(re, suite.server, &handlers.CreateKeyspaceByIDParams{ID: &id, Name: fmt.Sprintf("reused_id_%d", i)})
				re.Equal("0", reused.GetConfig()[groupKey])
				checkGroup()
				checkMembership(id, constant.DefaultKeyspaceGroupID)
				cachedGroup = constant.DefaultKeyspaceGroupID
			default:
				re.Equal(http.StatusOK, code, string(body))
				var response handlers.KeyspaceMeta
				re.NoError(json.Unmarshal(body, &response))
				pending.State, pending.StateChangedAt = keyspacepb.KeyspaceState_ENABLED, response.GetStateChangedAt()
				re.Equal(pending, response.KeyspaceMeta)
				checkMeta()
				checkMembership(id, source)
				cachedGroup = source
				if tc.wide {
					patch(name, wideID, testutil.Status(re, http.StatusBadRequest),
						testutil.StringContain(re, "the keyspace group id is invalid"))
					checkMeta()
					checkMembership(id, source)
				}
			}
			got, err := groups.GetGroupByKeyspaceID(id)
			re.NoError(err)
			re.Equal(cachedGroup, got)
		})
	}
}

func (suite *keyspaceGroupTestSuite) TestDefaultKeyspaceGroup() {
	re := suite.Require()
	nodes := make(map[string]bs.Server)
	var cleanups []func()
	defer func() {
		for _, cleanup := range cleanups {
			cleanup()
		}
	}()
	for range mcs.DefaultKeyspaceGroupReplicaCount {
		s, cleanup := tests.StartSingleTSOTestServer(suite.ctx, re, suite.backendEndpoints, tempurl.Alloc())
		cleanups = append(cleanups, cleanup)
		nodes[s.GetAddr()] = s
	}
	tests.WaitForPrimaryServing(re, nodes)

	// the default keyspace group is exist.
	var kg *endpoint.KeyspaceGroup
	var code int
	testutil.Eventually(re, func() bool {
		kg, code = suite.tryGetKeyspaceGroup(re, constant.DefaultKeyspaceGroupID)
		return code == http.StatusOK && kg != nil
	}, testutil.WithWaitFor(time.Second*1))
	re.Equal(constant.DefaultKeyspaceGroupID, kg.ID)
	// the allocNodesToAllKeyspaceGroups loop will run every 100ms.
	testutil.Eventually(re, func() bool {
		return len(kg.Members) == mcs.DefaultKeyspaceGroupReplicaCount
	})
	for _, member := range kg.Members {
		re.Contains(nodes, member.Address)
	}
}

func (suite *keyspaceGroupTestSuite) TestAllocNodes() {
	re := suite.Require()
	// add three nodes.
	nodes := make(map[string]bs.Server)
	var cleanups []func()
	defer func() {
		for _, cleanup := range cleanups {
			cleanup()
		}
	}()
	for range mcs.DefaultKeyspaceGroupReplicaCount + 1 {
		s, cleanup := tests.StartSingleTSOTestServer(suite.ctx, re, suite.backendEndpoints, tempurl.Alloc())
		cleanups = append(cleanups, cleanup)
		nodes[s.GetAddr()] = s
	}
	tests.WaitForPrimaryServing(re, nodes)

	// create a keyspace group.
	kgs := &handlers.CreateKeyspaceGroupParams{KeyspaceGroups: []*endpoint.KeyspaceGroup{
		{
			ID:       uint32(1),
			UserKind: endpoint.Standard.String(),
		},
	}}
	code := suite.tryCreateKeyspaceGroup(re, kgs)
	re.Equal(http.StatusOK, code)

	// alloc nodes for the keyspace group
	var kg *endpoint.KeyspaceGroup
	testutil.Eventually(re, func() bool {
		kg, code = suite.tryGetKeyspaceGroup(re, constant.DefaultKeyspaceGroupID)
		return code == http.StatusOK && kg != nil && len(kg.Members) == mcs.DefaultKeyspaceGroupReplicaCount
	})
	stopNode := kg.Members[0].Address
	// close one of members
	nodes[stopNode].Close()

	// the member list will be updated
	testutil.Eventually(re, func() bool {
		kg, code = suite.tryGetKeyspaceGroup(re, constant.DefaultKeyspaceGroupID)
		for _, member := range kg.Members {
			if member.Address == stopNode {
				return false
			}
		}
		return code == http.StatusOK && kg != nil && len(kg.Members) == mcs.DefaultKeyspaceGroupReplicaCount
	})
}

func (suite *keyspaceGroupTestSuite) TestAllocOneNode() {
	re := suite.Require()
	// add one tso server
	nodes := make(map[string]bs.Server)
	oldTSOServer, cleanupOldTSOserver := tests.StartSingleTSOTestServer(suite.ctx, re, suite.backendEndpoints, tempurl.Alloc())
	defer cleanupOldTSOserver()
	nodes[oldTSOServer.GetAddr()] = oldTSOServer

	tests.WaitForPrimaryServing(re, nodes)

	// create a keyspace group.
	kgs := &handlers.CreateKeyspaceGroupParams{KeyspaceGroups: []*endpoint.KeyspaceGroup{
		{
			ID:       uint32(1),
			UserKind: endpoint.Standard.String(),
		},
	}}
	code := suite.tryCreateKeyspaceGroup(re, kgs)
	re.Equal(http.StatusOK, code)

	// alloc nodes for the keyspace group
	var kg *endpoint.KeyspaceGroup
	testutil.Eventually(re, func() bool {
		kg, code = suite.tryGetKeyspaceGroup(re, constant.DefaultKeyspaceGroupID)
		return code == http.StatusOK && kg != nil && len(kg.Members) == 1
	})
	stopNode := kg.Members[0].Address
	// close old tso server
	nodes[stopNode].Close()

	// create a new tso server
	newTSOServer, cleanupNewTSOServer := tests.StartSingleTSOTestServer(suite.ctx, re, suite.backendEndpoints, tempurl.Alloc())
	defer cleanupNewTSOServer()
	nodes[newTSOServer.GetAddr()] = newTSOServer

	tests.WaitForPrimaryServing(re, nodes)

	// the member list will be updated
	testutil.Eventually(re, func() bool {
		kg, code = suite.tryGetKeyspaceGroup(re, constant.DefaultKeyspaceGroupID)
		if len(kg.Members) != 0 && kg.Members[0].Address == stopNode {
			return false
		}
		return code == http.StatusOK && kg != nil && len(kg.Members) == 1
	})
}

func (suite *keyspaceGroupTestSuite) tryAllocNodesForKeyspaceGroup(re *require.Assertions, id int, request *handlers.AllocNodesForKeyspaceGroupParams) ([]endpoint.KeyspaceGroupMember, int) {
	data, err := json.Marshal(request)
	re.NoError(err)
	httpReq, err := http.NewRequest(http.MethodPost, suite.server.GetAddr()+keyspaceGroupsPrefix+fmt.Sprintf("/%d/alloc", id), bytes.NewBuffer(data))
	re.NoError(err)
	resp, err := tests.TestDialClient.Do(httpReq)
	re.NoError(err)
	defer resp.Body.Close()
	nodes := make([]endpoint.KeyspaceGroupMember, 0)
	if resp.StatusCode == http.StatusOK {
		bodyBytes, err := io.ReadAll(resp.Body)
		re.NoError(err)
		re.NoError(json.Unmarshal(bodyBytes, &nodes))
	}
	return nodes, resp.StatusCode
}

func (suite *keyspaceGroupTestSuite) tryCreateKeyspaceGroup(re *require.Assertions, request *handlers.CreateKeyspaceGroupParams) int {
	data, err := json.Marshal(request)
	re.NoError(err)
	httpReq, err := http.NewRequest(http.MethodPost, suite.server.GetAddr()+keyspaceGroupsPrefix, bytes.NewBuffer(data))
	re.NoError(err)
	resp, err := tests.TestDialClient.Do(httpReq)
	re.NoError(err)
	defer resp.Body.Close()
	return resp.StatusCode
}

func (suite *keyspaceGroupTestSuite) tryGetKeyspaceGroup(re *require.Assertions, id uint32) (*endpoint.KeyspaceGroup, int) {
	httpReq, err := http.NewRequest(http.MethodGet, suite.server.GetAddr()+keyspaceGroupsPrefix+fmt.Sprintf("/%d", id), http.NoBody)
	re.NoError(err)
	resp, err := tests.TestDialClient.Do(httpReq)
	re.NoError(err)
	defer resp.Body.Close()
	kg := &endpoint.KeyspaceGroup{}
	if resp.StatusCode == http.StatusOK {
		bodyBytes, err := io.ReadAll(resp.Body)
		re.NoError(err)
		re.NoError(json.Unmarshal(bodyBytes, kg))
	}
	return kg, resp.StatusCode
}

func (suite *keyspaceGroupTestSuite) trySetNodesForKeyspaceGroup(re *require.Assertions, id int, request *handlers.SetNodesForKeyspaceGroupParams) (*endpoint.KeyspaceGroup, int) {
	data, err := json.Marshal(request)
	re.NoError(err)
	httpReq, err := http.NewRequest(http.MethodPatch, suite.server.GetAddr()+keyspaceGroupsPrefix+fmt.Sprintf("/%d", id), bytes.NewBuffer(data))
	re.NoError(err)
	resp, err := tests.TestDialClient.Do(httpReq)
	re.NoError(err)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, resp.StatusCode
	}
	return suite.tryGetKeyspaceGroup(re, uint32(id))
}

// tsoTestSetup holds the setup information for TSO tests
type tsoTestSetup struct {
	nodes         map[string]bs.Server
	cleanups      []func()
	client        pd.Client
	initialTS     uint64
	firstNodeAddr string
	keyspaceID    uint32
}

// setupTSONodesAndClient creates TSO nodes, keyspace group, and returns initialized client
func (suite *keyspaceGroupTestSuite) setupTSONodesAndClient(re *require.Assertions, nodeCount int, keyspaceGroupID uint32, opts ...opt.ClientOption) *tsoTestSetup {
	// Create TSO nodes
	nodes := make(map[string]bs.Server)
	var cleanups []func()

	// Start TSO servers
	for range nodeCount {
		s, cleanup := tests.StartSingleTSOTestServer(suite.ctx, re, suite.backendEndpoints, tempurl.Alloc())
		cleanups = append(cleanups, cleanup)
		nodes[s.GetAddr()] = s
	}
	tests.WaitForPrimaryServing(re, nodes)

	// Enable failpoint to assign keyspace to the specified keyspace group instead of default group 0
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/keyspace/assignToSpecificKeyspaceGroup", fmt.Sprintf("return(%d)", keyspaceGroupID)))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/keyspace/assignToSpecificKeyspaceGroup"))
	}()

	keyspaceID := keyspaceGroupID
	keyspaceName := fmt.Sprintf("keyspace_%d", keyspaceID)
	config := map[string]string{keyspace.UserKindKey: endpoint.Standard.String()}
	manager := suite.server.GetServer().GetKeyspaceManager()
	_, err := manager.CreateKeyspaceByID(&keyspace.CreateKeyspaceByIDRequest{ID: &keyspaceID, Name: keyspaceName, Config: config})
	re.True(errs.ErrKeyspaceGroupNotExists.Equal(err), "%v", err)
	_, err = manager.LoadKeyspace(keyspaceName)
	re.ErrorIs(err, errs.ErrKeyspaceNotFound)
	etcd, metaPath := suite.server.GetEtcdClient(), keypath.KeyspaceMetaPath(keyspaceID)
	value, err := etcdutil.GetValue(etcd, metaPath)
	re.NoError(err)
	re.Nil(value)

	// Create keyspace group and assign the keyspace to it
	kgs := &handlers.CreateKeyspaceGroupParams{KeyspaceGroups: []*endpoint.KeyspaceGroup{
		{
			ID:       keyspaceGroupID,
			UserKind: endpoint.Standard.String(),
		},
	}}
	code := suite.tryCreateKeyspaceGroup(re, kgs)
	re.Equal(http.StatusOK, code)

	// Alloc nodes for keyspace group
	params := &handlers.AllocNodesForKeyspaceGroupParams{
		Replica: nodeCount,
	}
	got, code := suite.tryAllocNodesForKeyspaceGroup(re, int(keyspaceGroupID), params)
	re.Equal(http.StatusOK, code)
	re.Len(got, nodeCount)

	// Wait for keyspace group to be ready
	testutil.Eventually(re, func() bool {
		kg, code := suite.tryGetKeyspaceGroup(re, keyspaceGroupID)
		return code == http.StatusOK && kg != nil && len(kg.Members) == nodeCount
	})

	// Create keyspace (will be assigned to keyspaceGroupID via failpoint)
	handlersutil.MustCreateKeyspaceByID(re, suite.server, &handlers.CreateKeyspaceByIDParams{ID: &keyspaceID, Name: keyspaceName, Config: config})
	group, err := suite.server.GetServer().GetKeyspaceGroupManager().GetKeyspaceGroupByID(keyspaceGroupID)
	re.NoError(err)
	re.Equal([]uint32{keyspaceID}, group.Keyspaces)
	txn, err := etcd.Txn(suite.ctx).Then(clientv3.OpGet(metaPath), clientv3.OpGet(keypath.KeyspaceGroupIDPath(keyspaceGroupID))).Commit()
	re.NoError(err)
	metaKVs, groupKVs := txn.Responses[0].GetResponseRange().Kvs, txn.Responses[1].GetResponseRange().Kvs
	re.Len(metaKVs, 1)
	re.Len(groupKVs, 1)
	re.Equal(metaKVs[0].ModRevision, groupKVs[0].ModRevision)

	// Wait for keyspace to be created (HTTP verification)
	// Note: Since LoadKeyspace is mocked, we don't need to wait for gRPC availability
	testutil.Eventually(re, func() bool {
		resp, err := tests.TestDialClient.Get(suite.server.GetAddr() + "/pd/api/v2/keyspaces/" + keyspaceName)
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, testutil.WithWaitFor(5*time.Second), testutil.WithTickInterval(100*time.Millisecond))

	// Create client using keyspace name (not ID) to ensure keyspace meta is loaded and passed to tsoServiceDiscovery
	apiCtx := pd.NewAPIContextV2(keyspaceName)
	client := utils.SetupClientWithAPIContext(suite.ctx, re, apiCtx, []string{suite.backendEndpoints}, opts...)
	utils.WaitForTSOServiceAvailable(suite.ctx, re, client)

	physical, logical, err := client.GetTS(suite.ctx)
	re.NoError(err)
	initialTS := tsoutil.ComposeTS(physical, logical)
	re.NotZero(initialTS)

	// Save the first node's address for later restart
	var firstNodeAddr string
	for addr := range nodes {
		firstNodeAddr = addr
		break
	}
	return &tsoTestSetup{
		nodes:         nodes,
		cleanups:      cleanups,
		client:        client,
		initialTS:     initialTS,
		firstNodeAddr: firstNodeAddr,
		keyspaceID:    keyspaceID,
	}
}

// TestUpdateMemberWhenRecovery verifies that in TSO microservice mode (API_SVC_MODE), when all TSO nodes
// become temporarily unavailable and then recover, the client should NOT fallback to
// the legacy path (group 0), but should eventually get a newer TSO once service recovers.
//
// Test scenario:
// 1. Setup: Start 2 TSO nodes and create keyspace group 1, client gets initial TSO
// 2. Close all TSO nodes to simulate total TSO microservice failure
// 3. Wait until all TSO nodes are deregistered (getTSOServerURLs returns empty)
// 4. Enable failpoints: assertNotReachLegacyPath (panic if fallback) and extend timeout
// 5. Start an async GetTS call while the TSO service is down
// 6. Restart one TSO node to recover the TSO service
// 7. Verify eventual recovery: either the in-flight GetTS or a fresh retry gets a newer TS
func (suite *keyspaceGroupTestSuite) TestUpdateMemberWhenRecovery() {
	re := suite.Require()

	const keyspaceGroupID = uint32(1)

	// Enable mockLoadKeyspace failpoint to return hardcoded keyspace meta for testing
	// This bypasses the gRPC LoadKeyspace call which may fail due to timing issues
	// Must enable before setupTSONodesAndClient because that's when the client is created
	re.NoError(failpoint.Enable("github.com/tikv/pd/client/mockLoadKeyspace", "return(true)"))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/client/mockLoadKeyspace"))
	}()

	// Step 1: Setup - Create 2 TSO nodes and client, get initial TSO
	// use a longer timeout to avoid test flakiness
	setup := suite.setupTSONodesAndClient(re, 2, keyspaceGroupID, opt.WithCustomTimeoutOption(60*time.Second))
	defer func() {
		for _, cleanup := range setup.cleanups {
			cleanup()
		}
	}()
	defer setup.client.Close()

	nodes := setup.nodes
	client := setup.client
	firstNodeAddr := setup.firstNodeAddr

	// Step 2: Close all TSO nodes to simulate total TSO microservice failure
	// Step 3: Wait until all TSO nodes are deregistered
	suite.closeAllTSONodesAndWait(re, nodes)

	// Step 4: Enable failpoints for verification and timeout extension
	// assertNotReachLegacyPath: ensures we don't fallback to legacy path (will panic if we do)
	re.NoError(failpoint.Enable("github.com/tikv/pd/client/servicediscovery/assertNotReachLegacyPath", "return(true)"))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/client/servicediscovery/assertNotReachLegacyPath"))
	}()

	// Step 5: Start an async GetTS call while the TSO service is unavailable
	// Use an independent context with explicit timeout for this GetTS operation
	getTSCtx, getTSCancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer getTSCancel()

	type getTSResult struct {
		physicalTS int64
		logicalTS  int64
		err        error
	}
	resultCh := make(chan getTSResult, 1)

	requestStarted := make(chan struct{})
	notify := sync.OnceFunc(func() { close(requestStarted) })
	const hook = "github.com/tikv/pd/client/afterDispatchTSORequest"
	re.NoError(failpoint.EnableCall(hook, func(ctx context.Context) {
		if ctx == getTSCtx {
			notify()
		}
	}))
	defer func() { re.NoError(failpoint.Disable(hook)) }()
	go func() {
		physicalTS, logicalTS, getErr := client.GetTS(getTSCtx)
		resultCh <- getTSResult{physicalTS: physicalTS, logicalTS: logicalTS, err: getErr}
	}()

	select {
	case <-requestStarted:
	case <-time.After(10 * time.Second):
		suite.T().Fatal("GetTS did not attempt to dispatch while the service was unavailable")
	}

	// Step 6: Restart one TSO node to recover the TSO service
	newNode, cleanup := tests.StartSingleTSOTestServer(suite.ctx, re, suite.backendEndpoints, firstNodeAddr)
	setup.cleanups = append(setup.cleanups, cleanup)
	nodes[newNode.GetAddr()] = newNode
	tests.WaitForPrimaryServing(re, map[string]bs.Server{newNode.GetAddr(): newNode})
	testutil.Eventually(re, func() bool {
		_, group, groupID, revision, err :=
			newNode.GetKeyspaceGroupManager().FindGroupByKeyspaceID(suite.ctx, setup.keyspaceID)
		return err == nil && group != nil && groupID == keyspaceGroupID && revision > 0 &&
			newNode.IsKeyspaceServingByGroup(setup.keyspaceID, keyspaceGroupID)
	}, testutil.WithWaitFor(30*time.Second), testutil.WithTickInterval(100*time.Millisecond))

	// Step 7: Verify eventual recovery after node restart.
	// The in-flight GetTS may stay attached to stale discovery/metadata during
	// recovery. Allow either the blocked request or a fresh retry to observe the
	// recovered TSO service and return a newer timestamp.
	var recoveredTS uint64
	testutil.Eventually(re, func() bool {
		select {
		case result := <-resultCh:
			if result.err == nil {
				recoveredTS = tsoutil.ComposeTS(result.physicalTS, result.logicalTS)
				return recoveredTS > setup.initialTS
			}
		default:
		}

		retryCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)

		physicalTS, logicalTS, err := client.GetTS(retryCtx)
		cancel()
		if err != nil {
			return false
		}
		recoveredTS = tsoutil.ComposeTS(physicalTS, logicalTS)
		return recoveredTS > setup.initialTS
	}, testutil.WithWaitFor(90*time.Second), testutil.WithTickInterval(500*time.Millisecond))
	getTSCancel()
	re.Greater(recoveredTS, setup.initialTS)

	// KEY VERIFICATION: If code incorrectly tried to fallback to legacy path,
	// assertNotReachLegacyPath failpoint would have panicked already
}
