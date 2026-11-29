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

package handlers

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	clientv3 "go.etcd.io/etcd/client/v3"

	perrors "github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace"
	kgconstant "github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/mcs/discovery"
	mcsconstant "github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/utils/apiutil"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/logutil"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/server/apiv2/handlers"
	"github.com/tikv/pd/server/config"
	"github.com/tikv/pd/tests"
)

type keyspaceGroupTestSuite struct {
	suite.Suite
	ctx     context.Context
	cancel  context.CancelFunc
	cluster *tests.TestCluster
	server  *tests.TestServer
}

func TestKeyspaceGroupTestSuite(t *testing.T) {
	suite.Run(t, new(keyspaceGroupTestSuite))
}

func TestEvictTSOPrimaryAuditBody(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster, err := tests.NewTestClusterWithKeyspaceGroup(ctx, 1, func(cfg *config.Config, _ string) {
		cfg.Security.RedactInfoLog = logutil.RedactInfoLogOFF
	})
	re.NoError(err)
	defer cluster.Destroy()
	re.NoError(cluster.RunInitialServers())
	re.NotEmpty(cluster.WaitLeader())
	leader := cluster.GetLeaderServer()
	forwarded := make(chan string, 1)
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/tso/api/v1/primary/evict" {
			http.NotFound(w, r)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		forwarded <- string(body)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer target.Close()
	entry := &discovery.ServiceRegistryEntry{ServiceAddr: target.URL}
	value, err := entry.Serialize()
	re.NoError(err)
	_, err = leader.GetServer().GetClient().Put(ctx, keypath.RegistryPath(mcsconstant.TSOServiceName, target.URL), value)
	re.NoError(err)
	logFile := testutil.InitTempFileLogger(t, "info")
	const payload = `{"new_primary":"replacement"}`
	response, err := tests.TestDialClient.Post(leader.GetAddr()+"/pd/api/v2/ms/tso/primary/evict?node="+url.QueryEscape(target.URL), "application/json", strings.NewReader(payload))
	re.NoError(err)
	defer response.Body.Close()
	re.Equal(http.StatusNoContent, response.StatusCode)
	re.JSONEq(payload, <-forwarded)
	data, err := os.ReadFile(logFile)
	re.NoError(err)
	re.Contains(string(data), "ServiceLabel:EvictTSOPrimary,")
	re.Contains(string(data), "replacement")
}

func TestAuditEarlyRejection(t *testing.T) {
	for _, redaction := range []logutil.RedactInfoLogType{logutil.RedactInfoLogOFF, logutil.RedactInfoLogMarker} {
		t.Run(fmt.Sprintf("redaction=%d", redaction), func(t *testing.T) {
			re := require.New(t)
			cluster, err := tests.NewTestCluster(t.Context(), 3, func(cfg *config.Config, _ string) {
				cfg.Security.RedactInfoLog = redaction
			})
			re.NoError(err)
			defer cluster.Destroy()
			re.NoError(cluster.RunInitialServers())
			re.NotEmpty(cluster.WaitLeader())
			leader := cluster.GetLeaderServer()
			follower := cluster.GetServer(cluster.GetFollower())
			re.NotNil(follower)
			for _, bootstrapped := range []bool{false, true} {
				if bootstrapped {
					re.NoError(leader.BootstrapCluster())
				}
				for _, enabled := range []bool{false, true} {
					re.NoError(leader.GetServer().SetAuditConfig(config.AuditConfig{EnableAudit: enabled}))
					follower.GetServer().GetServiceMiddlewarePersistOptions().SetAuditConfig(&config.AuditConfig{EnableAudit: enabled})
					for _, target := range []struct {
						name   string
						server *tests.TestServer
						status int
						header string
					}{
						{name: "leader", server: leader, status: http.StatusInternalServerError},
						{name: "follower", server: follower, status: http.StatusInternalServerError, header: apiutil.PDRedirectorHeader + ": already-forwarded\r\n"},
					} {
						if bootstrapped && target.name == "leader" {
							target.status = http.StatusBadRequest
						}
						t.Run(fmt.Sprintf("bootstrap=%t/audit=%t/%s", bootstrapped, enabled, target.name), func(t *testing.T) {
							re := require.New(t)
							address, err := url.Parse(target.server.GetAddr())
							re.NoError(err)
							conn, err := net.Dial("tcp", address.Host)
							re.NoError(err)
							defer conn.Close()
							re.NoError(conn.SetDeadline(time.Now().Add(10 * time.Second)))
							// Send headers only: the native rejection must precede any
							// 100 Continue or attempt to consume the pending body.
							_, err = fmt.Fprintf(conn,
								"POST /pd/api/v2/tso/keyspace-groups/invalid/split HTTP/1.1\r\nHost: %s\r\nContent-Length: 100000\r\nExpect: 100-continue\r\n%sConnection: close\r\n\r\n",
								address.Host, target.header)
							re.NoError(err)
							response, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodPost})
							re.NoError(err)
							re.NoError(response.Body.Close())
							re.Equal(target.status, response.StatusCode)
						})
					}
				}
			}
		})
	}
}

func (suite *keyspaceGroupTestSuite) SetupTest() {
	re := suite.Require()
	suite.ctx, suite.cancel = context.WithCancel(context.Background())
	cluster, err := tests.NewTestClusterWithKeyspaceGroup(suite.ctx, 1)
	suite.cluster = cluster
	re.NoError(err)
	re.NoError(cluster.RunInitialServers())
	re.NotEmpty(cluster.WaitLeader())
	suite.server = cluster.GetLeaderServer()
	re.NoError(suite.server.BootstrapCluster())
}

func (suite *keyspaceGroupTestSuite) TearDownTest() {
	suite.cancel()
	suite.cluster.Destroy()
}

func (suite *keyspaceGroupTestSuite) TestCreateKeyspaceGroups() {
	re := suite.Require()
	kgs := &handlers.CreateKeyspaceGroupParams{KeyspaceGroups: []*endpoint.KeyspaceGroup{
		{
			ID:       uint32(1),
			UserKind: endpoint.Standard.String(),
		},
		{
			ID:       uint32(2),
			UserKind: endpoint.Standard.String(),
		},
	}}
	MustCreateKeyspaceGroup(re, suite.server, kgs)

	// miss user kind, use default value.
	kgs = &handlers.CreateKeyspaceGroupParams{KeyspaceGroups: []*endpoint.KeyspaceGroup{
		{
			ID: uint32(3),
		},
	}}
	MustCreateKeyspaceGroup(re, suite.server, kgs)

	// invalid user kind.
	kgs = &handlers.CreateKeyspaceGroupParams{KeyspaceGroups: []*endpoint.KeyspaceGroup{
		{
			ID:       uint32(4),
			UserKind: "invalid",
		},
	}}
	FailCreateKeyspaceGroupWithCode(re, suite.server, kgs, http.StatusBadRequest)

	// miss ID.
	kgs = &handlers.CreateKeyspaceGroupParams{KeyspaceGroups: []*endpoint.KeyspaceGroup{
		{
			UserKind: endpoint.Standard.String(),
		},
	}}
	FailCreateKeyspaceGroupWithCode(re, suite.server, kgs, http.StatusInternalServerError)

	// invalid ID.
	kgs = &handlers.CreateKeyspaceGroupParams{KeyspaceGroups: []*endpoint.KeyspaceGroup{
		{
			ID:       mcsconstant.MaxKeyspaceGroupCount + 1,
			UserKind: endpoint.Standard.String(),
		},
	}}
	FailCreateKeyspaceGroupWithCode(re, suite.server, kgs, http.StatusBadRequest)

	// repeated ID.
	kgs = &handlers.CreateKeyspaceGroupParams{KeyspaceGroups: []*endpoint.KeyspaceGroup{
		{
			ID:       uint32(2),
			UserKind: endpoint.Standard.String(),
		},
	}}
	FailCreateKeyspaceGroupWithCode(re, suite.server, kgs, http.StatusInternalServerError)
}

func (suite *keyspaceGroupTestSuite) TestLoadKeyspaceGroup() {
	re := suite.Require()
	kgs := &handlers.CreateKeyspaceGroupParams{KeyspaceGroups: []*endpoint.KeyspaceGroup{
		{
			ID:        uint32(1),
			UserKind:  endpoint.Standard.String(),
			Keyspaces: []uint32{111, 222},
		},
		{
			ID:       uint32(2),
			UserKind: endpoint.Standard.String(),
		},
	}}

	MustCreateKeyspaceGroup(re, suite.server, kgs)
	resp := MustLoadKeyspaceGroups(re, suite.server, "0", "0")
	re.Len(resp, 3)
	re.Equal([]uint32{111, 222}, resp[1].Keyspaces)

	for _, hideValue := range []string{"true", "TRUE", "True"} {
		httpReq, err := http.NewRequest(
			http.MethodGet,
			suite.server.GetAddr()+keyspaceGroupsPrefix+"?hide_keyspaces="+hideValue,
			http.NoBody,
		)
		re.NoError(err)
		httpResp, err := tests.TestDialClient.Do(httpReq)
		re.NoError(err)
		re.Equal(http.StatusOK, httpResp.StatusCode)
		var hiddenGroups []map[string]any
		re.NoError(json.NewDecoder(httpResp.Body).Decode(&hiddenGroups))
		re.NoError(httpResp.Body.Close())
		re.Len(hiddenGroups, 3)
		_, ok := hiddenGroups[1]["keyspaces"]
		re.False(ok)
	}

	httpReq, err := http.NewRequest(
		http.MethodGet,
		suite.server.GetAddr()+keyspaceGroupsPrefix+"/1?hide_keyspaces=true",
		http.NoBody,
	)
	re.NoError(err)
	httpResp, err := tests.TestDialClient.Do(httpReq)
	re.NoError(err)
	defer httpResp.Body.Close()
	re.Equal(http.StatusOK, httpResp.StatusCode)
	var hiddenGroup map[string]any
	re.NoError(json.NewDecoder(httpResp.Body).Decode(&hiddenGroup))
	_, ok := hiddenGroup["keyspaces"]
	re.False(ok)
}

func (suite *keyspaceGroupTestSuite) TestDeleteKeyspaceGroup() {
	re := suite.Require()
	const targetID, sourceID, emptyID uint32 = 1, 2, 3
	MustCreateKeyspaceGroup(re, suite.server, &handlers.CreateKeyspaceGroupParams{
		KeyspaceGroups: []*endpoint.KeyspaceGroup{
			{
				ID:       targetID,
				UserKind: endpoint.Standard.String(),
				Members:  []endpoint.KeyspaceGroupMember{{Address: "127.0.0.1:1234"}},
			},
			{ID: sourceID, UserKind: endpoint.Standard.String(), Keyspaces: []uint32{111}},
			{ID: emptyID, UserKind: endpoint.Standard.String()},
		},
	})
	checkRejected := func(id uint32, expected error) {
		before := MustLoadKeyspaceGroupByID(re, suite.server, id)
		request, err := http.NewRequest(
			http.MethodDelete,
			fmt.Sprintf("%s%s/%d", suite.server.GetAddr(), keyspaceGroupsPrefix, id),
			http.NoBody,
		)
		re.NoError(err)
		response, err := tests.TestDialClient.Do(request)
		re.NoError(err)
		defer response.Body.Close()
		re.Equal(http.StatusBadRequest, response.StatusCode)

		var message string
		re.NoError(json.NewDecoder(response.Body).Decode(&message))
		re.Equal(expected.Error(), message)
		re.Equal(before, MustLoadKeyspaceGroupByID(re, suite.server, id))
	}

	checkRejected(kgconstant.DefaultKeyspaceGroupID, errs.ErrModifyDefaultKeyspaceGroup)
	checkRejected(sourceID, errs.ErrKeyspaceGroupNotEmpty.FastGenByArgs(sourceID))
	MustMergeKeyspaceGroup(re, suite.server, targetID, &handlers.MergeKeyspaceGroupsParams{MergeList: []uint32{sourceID}})
	checkRejected(targetID, errs.ErrKeyspaceGroupInMerging.FastGenByArgs(targetID))
	MustDeleteKeyspaceGroup(re, suite.server, emptyID)
}

func (suite *keyspaceGroupTestSuite) TestSplitKeyspaceGroup() {
	re := suite.Require()
	kgs := &handlers.CreateKeyspaceGroupParams{KeyspaceGroups: []*endpoint.KeyspaceGroup{
		{
			ID:        uint32(1),
			UserKind:  endpoint.Standard.String(),
			Keyspaces: []uint32{111, 222, 333},
			Members:   make([]endpoint.KeyspaceGroupMember, mcsconstant.DefaultKeyspaceGroupReplicaCount),
		},
	}}

	MustCreateKeyspaceGroup(re, suite.server, kgs)
	resp := MustLoadKeyspaceGroups(re, suite.server, "0", "0")
	re.Len(resp, 2)
	MustSplitKeyspaceGroup(re, suite.server, 1, &handlers.SplitKeyspaceGroupByIDParams{
		NewID:     uint32(2),
		Keyspaces: []uint32{111, 222},
	})
	resp = MustLoadKeyspaceGroups(re, suite.server, "0", "0")
	re.Len(resp, 3)
	// Check keyspace group 1.
	kg1 := MustLoadKeyspaceGroupByID(re, suite.server, 1)
	re.Equal(uint32(1), kg1.ID)
	re.Equal([]uint32{333}, kg1.Keyspaces)
	re.True(kg1.IsSplitSource())
	re.Equal(kg1.ID, kg1.SplitSource())
	// Check keyspace group 2.
	kg2 := MustLoadKeyspaceGroupByID(re, suite.server, 2)
	re.Equal(uint32(2), kg2.ID)
	re.Equal([]uint32{111, 222}, kg2.Keyspaces)
	re.True(kg2.IsSplitTarget())
	re.Equal(kg1.ID, kg2.SplitSource())
	// They should have the same user kind and members.
	re.Equal(kg1.UserKind, kg2.UserKind)
	re.Equal(kg1.Members, kg2.Members)

	request, err := http.NewRequest(http.MethodDelete, fmt.Sprintf("%s%s/%d", suite.server.GetAddr(), keyspaceGroupsPrefix, kg2.ID), http.NoBody)
	re.NoError(err)
	response, err := tests.TestDialClient.Do(request)
	re.NoError(err)
	defer response.Body.Close()
	re.Equal(http.StatusBadRequest, response.StatusCode)

	// Finish the split and check the split state.
	MustFinishSplitKeyspaceGroup(re, suite.server, 2)
	kg1 = MustLoadKeyspaceGroupByID(re, suite.server, 1)
	re.False(kg1.IsSplitting())
	kg2 = MustLoadKeyspaceGroupByID(re, suite.server, 2)
	re.False(kg2.IsSplitting())
}

func (suite *keyspaceGroupTestSuite) TestMergingSourceIDReuseReturnsBadRequest() {
	re := suite.Require()
	MustCreateKeyspaceGroup(re, suite.server, &handlers.CreateKeyspaceGroupParams{
		KeyspaceGroups: []*endpoint.KeyspaceGroup{
			{ID: 1},
			{
				ID:        2,
				Keyspaces: []uint32{111, 222},
				Members:   make([]endpoint.KeyspaceGroupMember, mcsconstant.DefaultKeyspaceGroupReplicaCount),
			},
			{
				ID:      3,
				Members: []endpoint.KeyspaceGroupMember{{Address: "127.0.0.1:1234"}},
			},
		},
	})
	MustMergeKeyspaceGroup(re, suite.server, 3, &handlers.MergeKeyspaceGroupsParams{
		MergeList: []uint32{1},
	})
	FailCreateKeyspaceGroupWithCode(re, suite.server, &handlers.CreateKeyspaceGroupParams{
		KeyspaceGroups: []*endpoint.KeyspaceGroup{{ID: 1}},
	}, http.StatusBadRequest)

	request, err := http.NewRequest(http.MethodPost, suite.server.GetAddr()+keyspaceGroupsPrefix+"/2/split",
		strings.NewReader(`{"new-id":1,"keyspaces":[222]}`))
	re.NoError(err)
	resp, err := tests.TestDialClient.Do(request)
	re.NoError(err)
	defer resp.Body.Close()
	var message string
	re.NoError(json.NewDecoder(resp.Body).Decode(&message))
	re.Equal(http.StatusBadRequest, resp.StatusCode, message)
	re.Equal(errs.ErrKeyspaceGroupInMerging.FastGenByArgs(uint32(1)).Error(), message)
}

// TestKeyspaceGroupErrorMessage verifies that BindJSON errors return clear error messages.
func (suite *keyspaceGroupTestSuite) TestKeyspaceGroupErrorMessage() {
	re := suite.Require()

	// Test SplitKeyspaceGroupByID with invalid JSON
	httpReq, err := http.NewRequest(
		http.MethodPost,
		suite.server.GetAddr()+keyspaceGroupsPrefix+"/1/split",
		bytes.NewBufferString("{invalid json}"),
	)
	re.NoError(err)
	resp, err := tests.TestDialClient.Do(httpReq)
	re.NoError(err)
	defer resp.Body.Close()
	re.Equal(http.StatusBadRequest, resp.StatusCode)

	var errorMsg string
	re.NoError(json.NewDecoder(resp.Body).Decode(&errorMsg))
	re.NotEmpty(errorMsg, "Error message should not be empty")
	re.Contains(errorMsg, "invalid", "Error message should indicate invalid input")

	// Test MergeKeyspaceGroups with invalid JSON
	httpReq, err = http.NewRequest(
		http.MethodPost,
		suite.server.GetAddr()+keyspaceGroupsPrefix+"/1/merge",
		bytes.NewBufferString("{invalid json}"),
	)
	re.NoError(err)
	resp, err = tests.TestDialClient.Do(httpReq)
	re.NoError(err)
	defer resp.Body.Close()
	re.Equal(http.StatusBadRequest, resp.StatusCode)

	errorMsg = ""
	re.NoError(json.NewDecoder(resp.Body).Decode(&errorMsg))
	re.NotEmpty(errorMsg, "Error message should not be empty")
	re.Contains(errorMsg, "invalid", "Error message should indicate invalid input")

	// Test AllocNodesForKeyspaceGroup with invalid JSON
	httpReq, err = http.NewRequest(
		http.MethodPost,
		suite.server.GetAddr()+keyspaceGroupsPrefix+"/1/alloc",
		bytes.NewBufferString("{invalid json}"),
	)
	re.NoError(err)
	resp, err = tests.TestDialClient.Do(httpReq)
	re.NoError(err)
	defer resp.Body.Close()
	re.Equal(http.StatusBadRequest, resp.StatusCode)

	errorMsg = ""
	re.NoError(json.NewDecoder(resp.Body).Decode(&errorMsg))
	re.NotEmpty(errorMsg, "Error message should not be empty")
	re.Contains(errorMsg, "invalid", "Error message should indicate invalid input")

	// Test SetNodesForKeyspaceGroup with invalid JSON
	httpReq, err = http.NewRequest(
		http.MethodPatch,
		suite.server.GetAddr()+keyspaceGroupsPrefix+"/1",
		bytes.NewBufferString("{invalid json}"),
	)
	re.NoError(err)
	resp, err = tests.TestDialClient.Do(httpReq)
	re.NoError(err)
	defer resp.Body.Close()
	re.Equal(http.StatusBadRequest, resp.StatusCode)

	errorMsg = ""
	re.NoError(json.NewDecoder(resp.Body).Decode(&errorMsg))
	re.NotEmpty(errorMsg, "Error message should not be empty")
	re.Contains(errorMsg, "invalid", "Error message should indicate invalid input")
	// Test SetPriorityForKeyspaceGroup with invalid JSON
	httpReq, err = http.NewRequest(
		http.MethodPatch,
		suite.server.GetAddr()+keyspaceGroupsPrefix+"/1/test-node",
		bytes.NewBufferString("{invalid json}"),
	)
	re.NoError(err)
	resp, err = tests.TestDialClient.Do(httpReq)
	re.NoError(err)
	defer resp.Body.Close()
	re.Equal(http.StatusBadRequest, resp.StatusCode)

	errorMsg = ""
	re.NoError(json.NewDecoder(resp.Body).Decode(&errorMsg))
	re.NotEmpty(errorMsg, "Error message should not be empty")
	re.Contains(errorMsg, "invalid", "Error message should indicate invalid input")
}

func (suite *keyspaceGroupTestSuite) TestFinishMergeKeyspaceGroupRevision() {
	re := suite.Require()
	MustCreateKeyspaceGroup(re, suite.server, &handlers.CreateKeyspaceGroupParams{
		KeyspaceGroups: []*endpoint.KeyspaceGroup{{ID: 1}, {ID: 2}},
	})
	manager := suite.server.GetServer().GetKeyspaceGroupManager()
	const targetID = kgconstant.DefaultKeyspaceGroupID
	finishURL := suite.server.GetAddr() + keyspaceGroupsPrefix + "/0/merge"
	finish := func(query string, status int, message string) {
		req, err := http.NewRequestWithContext(suite.ctx, http.MethodDelete, finishURL+query, http.NoBody)
		re.NoError(err)
		resp, err := tests.TestDialClient.Do(req)
		re.NoError(err)
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		re.NoError(err)
		re.Equal(status, resp.StatusCode, string(body))
		re.Contains(string(body), message)
	}

	re.NoError(manager.MergeKeyspaceGroups(targetID, []uint32{1}))
	first, err := manager.GetKeyspaceGroupByID(targetID)
	re.NoError(err)
	re.Positive(first.ModRevision)
	finish("", http.StatusOK, "null")

	re.NoError(manager.MergeKeyspaceGroups(targetID, []uint32{2}))
	second, err := manager.GetKeyspaceGroupByID(targetID)
	re.NoError(err)
	re.Greater(second.ModRevision, first.ModRevision)
	finish("?mod_revision=0", http.StatusBadRequest, "invalid mod_revision")
	finish("?mod_revision=-1", http.StatusBadRequest, "invalid mod_revision")
	finish("?mod_revision=invalid", http.StatusBadRequest, "invalid mod_revision")
	finish(fmt.Sprintf("?mod_revision=%d", first.ModRevision), http.StatusBadRequest, "keyspace group mod revision is stale")
	current, err := manager.GetKeyspaceGroupByID(targetID)
	re.NoError(err)
	re.Equal(second.ModRevision, current.ModRevision)
	re.Equal([]uint32{2}, current.MergeState.MergeList)
	finish(fmt.Sprintf("?mod_revision=%d", second.ModRevision), http.StatusOK, "null")
	current, err = manager.GetKeyspaceGroupByID(targetID)
	re.NoError(err)
	re.Nil(current.MergeState)
}

func (suite *keyspaceGroupTestSuite) TestMergeKeyspaceGroupValidation() {
	re := suite.Require()
	MustCreateKeyspaceGroup(re, suite.server, &handlers.CreateKeyspaceGroupParams{
		KeyspaceGroups: []*endpoint.KeyspaceGroup{{ID: 1}, {ID: 2}, {ID: 4095}},
	})
	FailCreateKeyspaceGroupWithCode(re, suite.server, &handlers.CreateKeyspaceGroupParams{
		KeyspaceGroups: []*endpoint.KeyspaceGroup{{ID: 4096}},
	}, http.StatusBadRequest)
	MustMergeKeyspaceGroup(re, suite.server, 0, &handlers.MergeKeyspaceGroupsParams{MergeList: []uint32{2}})

	oversizedList := make([]uint32, etcdutil.MaxEtcdTxnOps/2)
	for i := range oversizedList {
		oversizedList[i] = uint32(i + 1)
	}
	oversizedBody, err := json.Marshal(handlers.MergeKeyspaceGroupsParams{MergeList: oversizedList})
	re.NoError(err)
	baseURL := suite.server.GetAddr() + keyspaceGroupsPrefix
	for _, tc := range []struct {
		name, groupID, body, message string
	}{
		{"target in list", "1", `{"merge-list":[1]}`, "merge list includes the target group"},
		{"duplicate source", "0", `{"merge-list":[1,1]}`, "duplicate source group 1"},
		{"out of range target", "4096", `{"merge-list":[1]}`, "invalid keyspace group id"},
		{"out of range source", "0", `{"merge-list":[4096]}`, "invalid keyspace group id"},
		{"overflowing target", "4294967296", `{"merge-list":[1]}`, "invalid keyspace group id"},
		{"memberless target", "4095", `{"merge-list":[1]}`, "not enough replicas"},
		{"too many transaction operations", "0", string(oversizedBody), "exceed max etcd txn operations"},
		{"target already merging", "0", `{"merge-list":[1]}`, errs.ErrKeyspaceGroupInMerging.FastGenByArgs(uint32(0)).Error()},
	} {
		suite.Run(tc.name, func() {
			re := suite.Require()
			resp, err := tests.TestDialClient.Post(baseURL+"/"+tc.groupID+"/merge", "application/json", strings.NewReader(tc.body))
			re.NoError(err)
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			re.NoError(err)
			re.Equal(http.StatusBadRequest, resp.StatusCode, string(body))
			re.Contains(string(body), tc.message)
		})
	}
}

func (suite *keyspaceGroupTestSuite) TestRemoveKeyspacesFromGroup() {
	re := suite.Require()
	re.NoError(failpoint.Enable("github.com/tikv/pd/server/delayStartServerLoop", `return(true)`))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/server/delayStartServerLoop"))
	}()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/keyspace/skipSplitRegion", "return(true)"))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/keyspace/skipSplitRegion"))
	}()

	keyspaceManager := suite.server.GetKeyspaceManager()
	re.NotNil(keyspaceManager)

	// Create test keyspaces (automatically added to default keyspace group 0)
	keyspaceMeta1, err := keyspaceManager.CreateKeyspace(&keyspace.CreateKeyspaceRequest{
		Name:       "test_keyspace_1",
		CreateTime: 0,
	})
	re.NoError(err)
	keyspaceID1 := keyspaceMeta1.GetId()

	keyspaceMeta2, err := keyspaceManager.CreateKeyspace(&keyspace.CreateKeyspaceRequest{
		Name:       "test_keyspace_2",
		CreateTime: 0,
	})
	re.NoError(err)
	keyspaceID2 := keyspaceMeta2.GetId()

	keyspaceMeta3, err := keyspaceManager.CreateKeyspace(&keyspace.CreateKeyspaceRequest{
		Name:       "test_keyspace_3",
		CreateTime: 0,
	})
	re.NoError(err)
	keyspaceID3 := keyspaceMeta3.GetId()

	// Verify all keyspaces are in the default group
	kg := MustLoadKeyspaceGroupByID(re, suite.server, kgconstant.DefaultKeyspaceGroupID)
	re.Contains(kg.Keyspaces, keyspaceID1)
	re.Contains(kg.Keyspaces, keyspaceID2)
	re.Contains(kg.Keyspaces, keyspaceID3)

	// Test 1: Try to remove ENABLED keyspaces (should succeed but nothing removed)
	kg = MustRemoveKeyspacesFromGroup(re, suite.server, kgconstant.DefaultKeyspaceGroupID,
		[]uint32{keyspaceID1})
	// Verify nothing is removed (keyspace is still there because it's ENABLED)
	re.Contains(kg.Keyspaces, keyspaceID1)

	// Test 2: Update keyspaces to ARCHIVED/TOMBSTONE state and batch remove
	// Set keyspace1 to ARCHIVED
	_, err = keyspaceManager.UpdateKeyspaceStateByID(keyspaceID1, keyspacepb.KeyspaceState_DISABLED, 0)
	re.NoError(err)
	_, err = keyspaceManager.UpdateKeyspaceStateByID(keyspaceID1, keyspacepb.KeyspaceState_ARCHIVED, 0)
	re.NoError(err)

	// Set keyspace2 to TOMBSTONE
	_, err = keyspaceManager.UpdateKeyspaceStateByID(keyspaceID2, keyspacepb.KeyspaceState_DISABLED, 0)
	re.NoError(err)
	_, err = keyspaceManager.UpdateKeyspaceStateByID(keyspaceID2, keyspacepb.KeyspaceState_ARCHIVED, 0)
	re.NoError(err)
	_, err = keyspaceManager.UpdateKeyspaceStateByID(keyspaceID2, keyspacepb.KeyspaceState_TOMBSTONE, 0)
	re.NoError(err)

	// Batch remove keyspace1 and keyspace2
	MustRemoveKeyspacesFromGroup(re, suite.server, kgconstant.DefaultKeyspaceGroupID,
		[]uint32{keyspaceID1, keyspaceID2})

	// Verify both keyspaces are removed
	kg = MustLoadKeyspaceGroupByID(re, suite.server, kgconstant.DefaultKeyspaceGroupID)
	re.NotContains(kg.Keyspaces, keyspaceID1)
	re.NotContains(kg.Keyspaces, keyspaceID2)
	re.Contains(kg.Keyspaces, keyspaceID3) // keyspace3 should still be there
	_, err = keyspaceManager.LoadKeyspaceByID(keyspaceID1)
	re.True(perrors.ErrorEqual(err, errs.ErrKeyspaceNotFound))
	_, err = keyspaceManager.LoadKeyspaceByID(keyspaceID2)
	re.True(perrors.ErrorEqual(err, errs.ErrKeyspaceNotFound))

	// Test 3: Mix valid and invalid keyspaces
	// Set keyspace3 to ARCHIVED
	_, err = keyspaceManager.UpdateKeyspaceStateByID(keyspaceID3, keyspacepb.KeyspaceState_DISABLED, 0)
	re.NoError(err)
	_, err = keyspaceManager.UpdateKeyspaceStateByID(keyspaceID3, keyspacepb.KeyspaceState_ARCHIVED, 0)
	re.NoError(err)

	// Include: valid (keyspace3), already removed (keyspace1), non-existent (99999)
	// Should only remove keyspace3, others are skipped
	MustRemoveKeyspacesFromGroup(re, suite.server, kgconstant.DefaultKeyspaceGroupID,
		[]uint32{keyspaceID3, keyspaceID1, 99999})

	// Verify only keyspace3 is removed
	kg = MustLoadKeyspaceGroupByID(re, suite.server, kgconstant.DefaultKeyspaceGroupID)
	re.NotContains(kg.Keyspaces, keyspaceID3)
	_, err = keyspaceManager.LoadKeyspaceByID(keyspaceID3)
	re.True(perrors.ErrorEqual(err, errs.ErrKeyspaceNotFound))

	// Test 4: Try to remove from non-existent group
	FailRemoveKeyspacesFromGroupWithCode(re, suite.server, 999,
		[]uint32{keyspaceID1}, http.StatusNotFound)

	// Test 5: Try to remove with empty keyspace list (should fail - empty list)
	FailRemoveKeyspacesFromGroupWithCode(re, suite.server, kgconstant.DefaultKeyspaceGroupID,
		[]uint32{}, http.StatusBadRequest)

	// Test 6: All keyspaces in wrong state (should succeed but nothing removed)
	keyspaceMeta4, err := keyspaceManager.CreateKeyspace(&keyspace.CreateKeyspaceRequest{
		Name:       "test_keyspace_4",
		CreateTime: 0,
	})
	re.NoError(err)
	keyspaceID4 := keyspaceMeta4.GetId()

	kg = MustRemoveKeyspacesFromGroup(re, suite.server, kgconstant.DefaultKeyspaceGroupID,
		[]uint32{keyspaceID4}) // ENABLED state, will be skipped
	// Verify keyspace4 is still there
	re.Contains(kg.Keyspaces, keyspaceID4)
}

func (suite *keyspaceGroupTestSuite) TestRemoveKeyspacesFromMissingGroupReturnsNotFound() {
	re := suite.Require()

	FailRemoveKeyspacesFromGroupWithCode(re, suite.server, 999,
		[]uint32{99999}, http.StatusNotFound)
}

func (suite *keyspaceGroupTestSuite) TestRemoveKeyspacesFromGroupLeadershipConflictReturnsConflict() {
	re := suite.Require()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/keyspace/skipSplitRegion", "return(true)"))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/keyspace/skipSplitRegion"))
	}()

	keyspaceManager := suite.server.GetKeyspaceManager()
	const keyspaceCount = 64 // One more than a full removal batch.
	keyspaceIDs := make([]uint32, 0, keyspaceCount)
	for i := range keyspaceCount {
		meta, err := keyspaceManager.CreateKeyspace(&keyspace.CreateKeyspaceRequest{
			Name: fmt.Sprintf("conflict_%d", i),
		})
		re.NoError(err)
		_, err = keyspaceManager.UpdateKeyspaceStateByID(meta.GetId(), keyspacepb.KeyspaceState_DISABLED, 0)
		re.NoError(err)
		_, err = keyspaceManager.UpdateKeyspaceStateByID(meta.GetId(), keyspacepb.KeyspaceState_ARCHIVED, 0)
		re.NoError(err)
		keyspaceIDs = append(keyspaceIDs, meta.GetId())
	}

	batchBoundaryCh := make(chan struct{}, 1)
	continueCh := make(chan struct{})
	re.NoError(failpoint.EnableCall("github.com/tikv/pd/pkg/keyspace/afterRemoveKeyspacesFromGroupBatch", func() {
		batchBoundaryCh <- struct{}{}
		select {
		case <-continueCh:
		case <-suite.ctx.Done():
		}
	}))
	defer func() {
		select {
		case <-continueCh:
		default:
			close(continueCh)
		}
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/keyspace/afterRemoveKeyspacesFromGroupBatch"))
	}()

	params := &handlers.RemoveKeyspacesFromGroupParams{Keyspaces: keyspaceIDs}
	data, err := json.Marshal(params)
	re.NoError(err)
	httpReq, err := http.NewRequest(
		http.MethodDelete,
		suite.server.GetAddr()+keyspaceGroupsPrefix+"/0/keyspaces",
		bytes.NewBuffer(data),
	)
	re.NoError(err)
	type responseResult struct {
		statusCode int
		body       string
		err        error
	}
	resultCh := make(chan responseResult, 1)
	go func() {
		resp, err := tests.TestDialClient.Do(httpReq)
		if err != nil {
			resultCh <- responseResult{err: err}
			return
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		resultCh <- responseResult{statusCode: resp.StatusCode, body: string(body), err: err}
	}()

	select {
	case <-batchBoundaryCh:
	case <-time.After(5 * time.Second):
		re.FailNow("timed out waiting for a keyspace removal batch boundary")
	}

	leadership := suite.server.GetServer().GetMember().GetLeadership()
	oldTerm, ok := leadership.CaptureTerm()
	re.True(ok)
	etcdClient := suite.server.GetEtcdClient()
	newLease, err := etcdClient.Grant(suite.ctx, 60)
	re.NoError(err)
	re.NotEqual(oldTerm.LeaseID(), newLease.ID)
	_, err = etcdClient.Put(
		suite.ctx,
		leadership.GetLeaderKey(),
		oldTerm.LeaderValue(),
		clientv3.WithLease(newLease.ID),
	)
	re.NoError(err)
	defer func() {
		_, err := etcdClient.Put(
			suite.ctx,
			leadership.GetLeaderKey(),
			oldTerm.LeaderValue(),
			clientv3.WithLease(oldTerm.LeaseID()),
		)
		re.NoError(err)
		_, err = etcdClient.Revoke(suite.ctx, newLease.ID)
		re.NoError(err)
	}()
	close(continueCh)

	select {
	case result := <-resultCh:
		re.NoError(result.err)
		re.Equal(http.StatusConflict, result.statusCode, result.body)
		re.Contains(result.body, errs.ErrEtcdTxnConflict.Error())
	case <-time.After(5 * time.Second):
		re.FailNow("timed out waiting for keyspace removal response")
	}
}
