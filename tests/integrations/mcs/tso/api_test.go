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

package tso

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/tsopb"

	bs "github.com/tikv/pd/pkg/basicserver"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace"
	"github.com/tikv/pd/pkg/keyspace/constant"
	tso "github.com/tikv/pd/pkg/mcs/tso/server"
	apis "github.com/tikv/pd/pkg/mcs/tso/server/apis/v1"
	"github.com/tikv/pd/pkg/member"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/utils/apiutil"
	"github.com/tikv/pd/pkg/utils/grpcutil"
	"github.com/tikv/pd/pkg/utils/tempurl"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/versioninfo"
	"github.com/tikv/pd/server/apiv2/handlers"
	"github.com/tikv/pd/server/config"
	"github.com/tikv/pd/tests"
	handlersutil "github.com/tikv/pd/tests/server/apiv2/handlers"
)

const (
	tsoKeyspaceGroupsPrefix = "/tso/api/v1/keyspace-groups"
)

type tsoAPITestSuite struct {
	suite.Suite
	ctx              context.Context
	cancel           context.CancelFunc
	pdCluster        *tests.TestCluster
	tsoCluster       *tests.TestTSOCluster
	backendEndpoints string
}

func TestTSOAPI(t *testing.T) {
	suite.Run(t, new(tsoAPITestSuite))
}

func (suite *tsoAPITestSuite) SetupTest() {
	re := suite.Require()

	var err error
	suite.ctx, suite.cancel = context.WithCancel(context.Background())
	suite.pdCluster, err = tests.NewTestClusterWithKeyspaceGroup(suite.ctx, 1)
	re.NoError(err)
	err = suite.pdCluster.RunInitialServers()
	re.NoError(err)
	leaderName := suite.pdCluster.WaitLeader()
	re.NotEmpty(leaderName)
	pdLeaderServer := suite.pdCluster.GetServer(leaderName)
	re.NoError(pdLeaderServer.BootstrapCluster())
	suite.backendEndpoints = pdLeaderServer.GetAddr()
	suite.tsoCluster, err = tests.NewTestTSOCluster(suite.ctx, 2, suite.backendEndpoints)
	re.NoError(err)
}

func (suite *tsoAPITestSuite) TearDownTest() {
	suite.cancel()
	suite.tsoCluster.Destroy()
	suite.pdCluster.Destroy()
}

func (suite *tsoAPITestSuite) TestGetKeyspaceGroupMembers() {
	re := suite.Require()

	primary := suite.tsoCluster.WaitForDefaultPrimaryServing(re)
	re.NotNil(primary)
	members := mustGetKeyspaceGroupMembers(re, primary)
	re.Len(members, 1)
	defaultGroupMember := members[constant.DefaultKeyspaceGroupID]
	re.NotNil(defaultGroupMember)
	re.Equal(constant.DefaultKeyspaceGroupID, defaultGroupMember.Group.ID)
	re.True(defaultGroupMember.IsPrimary)
	primaryMember, err := primary.GetMember(constant.DefaultKeyspaceID, constant.DefaultKeyspaceGroupID)
	re.NoError(err)
	re.Equal(primaryMember.(*member.Participant).GetPrimaryID(), defaultGroupMember.PrimaryID)
}

func (suite *tsoAPITestSuite) TestForwardResetTS() {
	re := suite.Require()

	primary := suite.tsoCluster.WaitForDefaultPrimaryServing(re)
	re.NotNil(primary)
	url := suite.backendEndpoints + "/pd/api/v1/admin/reset-ts"

	// Test reset ts
	input := []byte(`{"tso":"121312", "force-use-larger":true}`)
	err := testutil.CheckPostJSON(tests.TestDialClient, url, input,
		testutil.StatusOK(re), testutil.StringContain(re, "Reset ts successfully"), testutil.WithHeader(re, apiutil.XForwardedToMicroserviceHeader, "true"))
	re.NoError(err)

	// Test reset ts with invalid tso
	input = []byte(`{}`)
	err = testutil.CheckPostJSON(tests.TestDialClient, url, input,
		testutil.StatusNotOK(re), testutil.StringContain(re, "invalid tso value"), testutil.WithHeader(re, apiutil.XForwardedToMicroserviceHeader, "true"))
	re.NoError(err)
}

func mustGetKeyspaceGroupMembers(re *require.Assertions, server *tso.Server) map[uint32]*apis.KeyspaceGroupMember {
	httpReq, err := http.NewRequest(http.MethodGet, server.GetAddr()+tsoKeyspaceGroupsPrefix+"/members", http.NoBody)
	re.NoError(err)
	httpResp, err := tests.TestDialClient.Do(httpReq)
	re.NoError(err)
	defer httpResp.Body.Close()
	data, err := io.ReadAll(httpResp.Body)
	re.NoError(err)
	re.Equal(http.StatusOK, httpResp.StatusCode, string(data))
	var resp map[uint32]*apis.KeyspaceGroupMember
	re.NoError(json.Unmarshal(data, &resp))
	return resp
}

func TestDefaultGroupFallback(t *testing.T) {
	re := require.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cluster, err := tests.NewTestClusterWithKeyspaceGroup(ctx, 1, func(conf *config.Config, _ string) {
		conf.Keyspace.WaitRegionSplit = false
	})
	re.NoError(err)
	defer cluster.Destroy()
	re.NoError(cluster.RunInitialServers())
	re.NotEmpty(cluster.WaitLeader())
	pdServer := cluster.GetLeaderServer()
	re.NoError(pdServer.BootstrapCluster())
	tsoServer, cleanup := tests.StartSingleTSOTestServer(ctx, re, pdServer.GetAddr(), tempurl.Alloc())
	defer cleanup()
	tests.WaitForPrimaryServing(re, map[string]bs.Server{tsoServer.GetAddr(): tsoServer})

	const watch = "github.com/tikv/pd/pkg/tso/SkipKeyspaceWatch"
	re.NoError(failpoint.Enable(watch, fmt.Sprintf("return(%q)", tsoServer.GetAddr())))
	defer func() { re.NoError(failpoint.Disable(watch)) }()
	const groupID = uint32(7)
	handlersutil.MustCreateKeyspaceGroup(re, pdServer, &handlers.CreateKeyspaceGroupParams{
		KeyspaceGroups: []*endpoint.KeyspaceGroup{{
			ID:       groupID,
			UserKind: endpoint.Standard.String(),
		}},
	})
	id := uint32(100)
	handlersutil.MustCreateKeyspaceByID(re, pdServer, &handlers.CreateKeyspaceByIDParams{
		ID:   &id,
		Name: "custom-group",
		Config: map[string]string{
			keyspace.UserKindKey: endpoint.Standard.String(),
		},
	})

	conn, err := grpcutil.GetClientConn(ctx, tsoServer.GetAddr(), nil)
	re.NoError(err)
	defer conn.Close()
	client := tsopb.NewTSOClient(conn)
	findGroup := func(id uint32) *tsopb.FindGroupByKeyspaceIDResponse {
		resp, err := client.FindGroupByKeyspaceID(ctx, &tsopb.FindGroupByKeyspaceIDRequest{
			Header:   &tsopb.RequestHeader{ClusterId: pdServer.GetClusterID()},
			Keyspace: &tsopb.FindGroupByKeyspaceIDRequest_KeyspaceId{KeyspaceId: id},
		})
		re.NoError(err)
		return resp
	}
	resp := findGroup(id)
	re.Contains(resp.GetHeader().GetError().GetMessage(), errs.ErrKeyspaceNotAssigned.FastGenByArgs(id).Error())
	re.Nil(resp.GetKeyspaceGroup())

	resp = findGroup(id + 1)
	re.Nil(resp.GetHeader().GetError())
	re.NotNil(resp.GetKeyspaceGroup())
	re.Equal(constant.DefaultKeyspaceGroupID, resp.GetKeyspaceGroup().GetId())
}

func TestTSOServerStartFirst(t *testing.T) {
	re := require.New(t)
	re.NoError(failpoint.Enable("github.com/tikv/pd/server/delayStartServerLoop", `return(true)`))
	t.Cleanup(func() { re.NoError(failpoint.Disable("github.com/tikv/pd/server/delayStartServerLoop")) })
	ctx := t.Context()

	cluster, err := tests.NewTestClusterWithKeyspaceGroup(ctx, 1, func(conf *config.Config, _ string) {
		conf.Keyspace.PreAlloc = []string{"k1", "k2"}
		conf.Keyspace.WaitRegionSplit = false
	})
	defer cluster.Destroy()
	re.NoError(err)
	addr := cluster.GetConfig().GetClientURL()
	type clusterResult struct {
		cluster *tests.TestTSOCluster
		err     error
	}
	clusterCh := make(chan clusterResult, 1)
	go func() {
		tsoCluster, err := tests.NewTestTSOCluster(ctx, 2, addr)
		clusterCh <- clusterResult{cluster: tsoCluster, err: err}
	}()
	err = cluster.RunInitialServers()
	re.NoError(err)
	leaderName := cluster.WaitLeader()
	re.NotEmpty(leaderName)
	pdLeaderServer := cluster.GetServer(leaderName)
	re.NoError(pdLeaderServer.BootstrapCluster())
	re.NoError(err)
	result := <-clusterCh
	re.NoError(result.err)
	tsoCluster := result.cluster
	defer tsoCluster.Destroy()
	primary := tsoCluster.WaitForDefaultPrimaryServing(re)
	re.NotNil(primary)

	testutil.Eventually(re, func() bool {
		group, err := pdLeaderServer.GetServer().GetKeyspaceGroupManager().GetKeyspaceGroupByID(constant.DefaultKeyspaceGroupID)
		if err != nil || group == nil || len(group.Members) != 2 || !slices.Contains(group.Keyspaces, uint32(2)) {
			return false
		}
		_, group, _, _, err = primary.GetKeyspaceGroupManager().FindGroupByKeyspaceID(ctx, 2)
		return err == nil && group != nil && slices.Contains(group.Keyspaces, uint32(2))
	})
	input := make(map[string]any)
	input["new-id"] = 1
	input["keyspaces"] = []uint32{2}
	jsonBody, err := json.Marshal(input)
	re.NoError(err)
	httpReq, err := http.NewRequest(http.MethodPost, addr+"/pd/api/v2/tso/keyspace-groups/0/split", bytes.NewBuffer(jsonBody))
	re.NoError(err)
	httpResp, err := tests.TestDialClient.Do(httpReq)
	re.NoError(err)
	defer httpResp.Body.Close()
	re.Equal(http.StatusOK, httpResp.StatusCode)

	httpReq, err = http.NewRequest(http.MethodGet, addr+"/pd/api/v2/tso/keyspace-groups/0", http.NoBody)
	re.NoError(err)
	httpResp, err = tests.TestDialClient.Do(httpReq)
	re.NoError(err)
	data, err := io.ReadAll(httpResp.Body)
	re.NoError(err)
	defer httpResp.Body.Close()
	re.Equal(http.StatusOK, httpResp.StatusCode)

	var group endpoint.KeyspaceGroup
	re.NoError(json.Unmarshal(data, &group))
	re.Len(group.Keyspaces, 2)
	re.Len(group.Members, 2)
}

func TestForwardOnlyTSONoScheduling(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	tc, err := tests.NewTestClusterWithKeyspaceGroup(ctx, 1)
	defer tc.Destroy()
	re.NoError(err)
	err = tc.RunInitialServers()
	re.NoError(err)
	pdAddr := tc.GetConfig().GetClientURL()
	ttc, err := tests.NewTestTSOCluster(ctx, 2, pdAddr)
	re.NoError(err)
	tc.WaitLeader()
	leaderServer := tc.GetLeaderServer()
	re.NoError(leaderServer.BootstrapCluster())

	urlPrefix := fmt.Sprintf("%s/pd/api/v1", pdAddr)

	// Test /operators, it should not forward when there is no scheduling server.
	var slice []string
	err = testutil.ReadGetJSON(re, tests.TestDialClient, fmt.Sprintf("%s/%s", urlPrefix, "operators"), &slice,
		testutil.WithoutHeader(re, apiutil.XForwardedToMicroserviceHeader))
	re.NoError(err)
	re.Empty(slice)

	// Test admin/reset-ts, it should forward to tso server.
	input := []byte(`{"tso":"121312", "force-use-larger":true}`)
	err = testutil.CheckPostJSON(tests.TestDialClient, fmt.Sprintf("%s/%s", urlPrefix, "admin/reset-ts"), input,
		testutil.StatusOK(re), testutil.StringContain(re, "Reset ts successfully"), testutil.WithHeader(re, apiutil.XForwardedToMicroserviceHeader, "true"))
	re.NoError(err)

	// If close tso server, it should try forward to tso server, but return error in non-serverless env.
	ttc.Destroy()
	err = testutil.CheckPostJSON(tests.TestDialClient, fmt.Sprintf("%s/%s", urlPrefix, "admin/reset-ts"), input,
		testutil.Status(re, http.StatusInternalServerError), testutil.StringContain(re, "[PD:apiutil:ErrRedirect]redirect failed"))
	re.NoError(err)
}

func (suite *tsoAPITestSuite) TestMetrics() {
	re := suite.Require()

	primary := suite.tsoCluster.WaitForDefaultPrimaryServing(re)
	resp, err := tests.TestDialClient.Get(primary.GetConfig().GetAdvertiseListenAddr() + "/metrics")
	re.NoError(err)
	defer resp.Body.Close()
	re.Equal(http.StatusOK, resp.StatusCode)
	respBytes, err := io.ReadAll(resp.Body)
	re.NoError(err)
	re.Contains(string(respBytes), "pd_server_info")
}

func (suite *tsoAPITestSuite) TestStatus() {
	re := suite.Require()

	primary := suite.tsoCluster.WaitForDefaultPrimaryServing(re)
	resp, err := tests.TestDialClient.Get(primary.GetConfig().GetAdvertiseListenAddr() + "/status")
	re.NoError(err)
	defer resp.Body.Close()
	re.Equal(http.StatusOK, resp.StatusCode)
	respBytes, err := io.ReadAll(resp.Body)
	re.NoError(err)
	var s versioninfo.Status
	re.NoError(json.Unmarshal(respBytes, &s))
	re.Equal(versioninfo.PDBuildTS, s.BuildTS)
	re.Equal(versioninfo.PDGitHash, s.GitHash)
	re.Equal(versioninfo.PDReleaseVersion, s.Version)
	re.Equal(versioninfo.PDKernelType, s.KernelType)
}

func (suite *tsoAPITestSuite) TestConfig() {
	re := suite.Require()

	primary := suite.tsoCluster.WaitForDefaultPrimaryServing(re)
	resp, err := tests.TestDialClient.Get(primary.GetConfig().GetAdvertiseListenAddr() + "/tso/api/v1/config")
	re.NoError(err)
	defer resp.Body.Close()
	re.Equal(http.StatusOK, resp.StatusCode)
	respBytes, err := io.ReadAll(resp.Body)
	re.NoError(err)
	var cfg tso.Config
	re.NoError(json.Unmarshal(respBytes, &cfg))
	re.Equal(cfg.GetListenAddr(), primary.GetConfig().GetListenAddr())
	re.Equal(cfg.GetTSOSaveInterval(), primary.GetConfig().GetTSOSaveInterval())
	re.Equal(cfg.GetTSOUpdatePhysicalInterval(), primary.GetConfig().GetTSOUpdatePhysicalInterval())
	re.Equal(cfg.GetMaxResetTSGap(), primary.GetConfig().GetMaxResetTSGap())
}

func (suite *tsoAPITestSuite) TestHealth() {
	re := suite.Require()

	s := suite.tsoCluster.WaitForDefaultPrimaryServing(re)
	testutil.Eventually(re, func() bool {
		return s.IsServing()
	})
	resp, err := tests.TestDialClient.Get(s.GetConfig().GetAdvertiseListenAddr() + "/health")
	re.NoError(err)
	defer resp.Body.Close()
	re.Equal(http.StatusOK, resp.StatusCode)
}

// TestForwardingBehavior specifically tests the API forwarding logic.
func (suite *tsoAPITestSuite) TestForwardingBehavior() {
	re := suite.Require()

	primary := suite.tsoCluster.WaitForDefaultPrimaryServing(re)
	re.NotNil(primary)
	var follower *tso.Server
	for _, srv := range suite.tsoCluster.GetServers() {
		if srv.Name() != primary.Name() {
			follower = srv
			break
		}
	}
	re.NotNil(follower)
	// Primary readiness does not wait for the follower's membership watcher.
	testutil.Eventually(re, func() bool {
		return follower.GetKeyspaceGroupManager().GetKeyspaceGroupByID(constant.DefaultKeyspaceGroupID) != nil
	})
	re.True(primary.IsServing())
	re.False(follower.IsServing())
	re.NotEqual(follower.GetConfig().GetListenAddr(), primary.GetConfig().GetListenAddr())

	followerAddr := follower.GetAddr()
	followerURL := func(path string) string {
		return fmt.Sprintf("%s%s%s", followerAddr, apis.APIPathPrefix, path)
	}

	// Test: PUT /admin/log should be handled by the follower locally.
	logURL := followerURL("/admin/log")
	level := "debug"
	logPayload, err := json.Marshal(level)
	re.NoError(err)
	req, _ := http.NewRequest(http.MethodPut, logURL, bytes.NewBuffer(logPayload))
	req.Header.Set("Content-Type", "application/json")
	resp, err := tests.TestDialClient.Do(req)
	re.NoError(err)
	defer resp.Body.Close()
	re.Equal(http.StatusOK, resp.StatusCode)

	// Test: GET /config should be handled by the follower locally.
	configURL := followerURL("/config")
	var followerCfg tso.Config
	err = testutil.ReadGetJSON(re, tests.TestDialClient, configURL, &followerCfg)
	re.NoError(err)
	re.Equal(follower.GetConfig().GetListenAddr(), followerCfg.GetListenAddr())
	re.NotEqual(primary.GetConfig().GetListenAddr(), followerCfg.GetListenAddr())
	re.Equal(level, followerCfg.Log.Level)

	// Test: GET /keyspace-groups/members should be handled by the follower locally.
	membersURL := followerURL("/keyspace-groups/members")
	var kgms map[uint32]*apis.KeyspaceGroupMember
	err = testutil.ReadGetJSON(re, tests.TestDialClient, membersURL, &kgms)
	re.NoError(err)
	re.Len(kgms, 1)
	kgm := kgms[constant.DefaultKeyspaceGroupID]
	re.NotNil(kgm)
	re.Len(kgm.Member.ListenUrls, 1)
	respListenURL := kgm.Member.ListenUrls[0]
	re.Equal(follower.GetConfig().GetListenAddr(), respListenURL)
	re.NotEqual(primary.GetConfig().GetListenAddr(), respListenURL)
	re.False(kgm.IsPrimary)
}
