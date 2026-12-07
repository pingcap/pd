// Copyright 2020 TiKV Project Authors.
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

//go:build !without_dashboard

package dashboard_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.uber.org/goleak"

	"github.com/tikv/pd/pkg/dashboard"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/versioninfo/kerneltype"
	"github.com/tikv/pd/server/config"
	"github.com/tikv/pd/tests"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

type dashboardTestSuite struct {
	suite.Suite
	ctx        context.Context
	cancel     context.CancelFunc
	httpClient *http.Client
}

func TestDashboardTestSuite(t *testing.T) {
	suite.Run(t, new(dashboardTestSuite))
}

func (suite *dashboardTestSuite) SetupSuite() {
	dashboard.SetCheckInterval(10 * time.Millisecond)
	suite.ctx, suite.cancel = context.WithCancel(context.Background())
	suite.httpClient = &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error {
			// ErrUseLastResponse can be returned by Client.CheckRedirect hooks to
			// control how redirects are processed. If returned, the next request
			// is not sent and the most recent response is returned with its body
			// unclosed.
			return http.ErrUseLastResponse
		},
	}
}

func (suite *dashboardTestSuite) TearDownSuite() {
	suite.cancel()
	suite.httpClient.CloseIdleConnections()
	dashboard.SetCheckInterval(time.Second)
}

func (suite *dashboardTestSuite) TestDashboardRedirect() {
	if kerneltype.IsNextGen() {
		suite.T().Skip("Skip flaky test")
	}
	suite.testDashboard(suite.Require(), false)
}

func (suite *dashboardTestSuite) TestDashboardProxy() {
	if kerneltype.IsNextGen() {
		suite.T().Skip("Skip flaky test")
	}
	suite.testDashboard(suite.Require(), true)
}

func (suite *dashboardTestSuite) TestDashboardLogSearchDisabled() {
	if kerneltype.IsNextGen() {
		suite.T().Skip("Skip flaky test")
	}
	re := suite.Require()
	cluster, err := tests.NewTestCluster(suite.ctx, 3, func(conf *config.Config, _ string) {
		conf.Dashboard.EnableLogSearch = false
	})
	re.NoError(err)
	defer cluster.Destroy()
	err = cluster.RunInitialServers()
	re.NoError(err)

	re.NotEmpty(cluster.WaitLeader())
	servers := cluster.GetServers()
	leader := cluster.GetLeaderServer()

	// Wait until the Dashboard service is running on one of the servers.
	// The Dashboard node is selected automatically, it is not necessarily
	// the current leader.
	var dashboardAddr string
	testutil.Eventually(re, func() bool {
		dashboardAddress := leader.GetServer().GetPersistOptions().GetDashboardAddress()
		if dashboardAddress == "" || dashboardAddress == "auto" || dashboardAddress == "none" {
			return false
		}
		for _, srv := range servers {
			if srv.GetPersistOptions().GetDashboardAddress() != dashboardAddress {
				return false
			}
		}
		dashboardAddr = dashboardAddress
		return true
	})

	// The Dashboard UI is still served while Log Search is disabled.
	suite.checkRespCode(re, fmt.Sprintf("%s/dashboard/", dashboardAddr), http.StatusOK)
	// Other Dashboard APIs keep requiring authentication.
	suite.checkRespCode(re, fmt.Sprintf("%s/dashboard/api/keyvisual/heatmaps", dashboardAddr), http.StatusUnauthorized)

	// The unauthenticated info endpoint reports the disabled switch.
	testutil.Eventually(re, func() bool {
		resp, err := suite.httpClient.Get(fmt.Sprintf("%s/dashboard/api/info/info", dashboardAddr))
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return false
		}
		var info struct {
			EnableLogSearch bool `json:"enable_log_search"`
		}
		err = json.NewDecoder(resp.Body).Decode(&info)
		return err == nil && !info.EnableLogSearch
	})

	// Every Log Search API is blocked with 403, including the
	// unauthenticated download endpoint.
	suite.checkRespCode(re, fmt.Sprintf("%s/dashboard/api/logs/download", dashboardAddr), http.StatusForbidden)
	suite.checkRespCode(re, fmt.Sprintf("%s/dashboard/api/logs/download/acquire_token", dashboardAddr), http.StatusForbidden)
	suite.checkRespCode(re, fmt.Sprintf("%s/dashboard/api/logs/taskgroups", dashboardAddr), http.StatusForbidden)
}

func (suite *dashboardTestSuite) checkRespCode(re *require.Assertions, url string, code int) {
	testutil.Eventually(re, func() bool {
		resp, err := suite.httpClient.Get(url)
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		_, err = io.Copy(io.Discard, resp.Body)
		return err == nil && resp.StatusCode == code
	})
	resp, err := suite.httpClient.Get(url)
	re.NoError(err)
	_, err = io.ReadAll(resp.Body)
	re.NoError(err)
	resp.Body.Close()
	re.Equal(code, resp.StatusCode)
}

func (suite *dashboardTestSuite) checkServiceIsStarted(re *require.Assertions, internalProxy bool, servers map[string]*tests.TestServer, leader *tests.TestServer) string {
	var dashboardAddress string
	testutil.Eventually(re, func() bool {
		dashboardAddress = leader.GetServer().GetPersistOptions().GetDashboardAddress()
		if dashboardAddress == "" || dashboardAddress == "auto" || dashboardAddress == "none" {
			return false
		}
		for _, srv := range servers {
			if srv.GetPersistOptions().GetDashboardAddress() != dashboardAddress {
				return false
			}
		}
		return true
	})
	hasServiceNode := false
	for _, srv := range servers {
		re.Equal(dashboardAddress, srv.GetPersistOptions().GetDashboardAddress())
		addr := srv.GetAddr()
		if addr == dashboardAddress || internalProxy {
			suite.checkRespCode(re, fmt.Sprintf("%s/dashboard/", addr), http.StatusOK)
			suite.checkRespCode(re, fmt.Sprintf("%s/dashboard/api/keyvisual/heatmaps", addr), http.StatusUnauthorized)
			if addr == dashboardAddress {
				hasServiceNode = true
			}
		} else {
			suite.checkRespCode(re, fmt.Sprintf("%s/dashboard/", addr), http.StatusTemporaryRedirect)
			suite.checkRespCode(re, fmt.Sprintf("%s/dashboard/api/keyvisual/heatmaps", addr), http.StatusTemporaryRedirect)
		}
	}
	re.True(hasServiceNode)
	return dashboardAddress
}

func (suite *dashboardTestSuite) checkServiceIsStopped(re *require.Assertions, servers map[string]*tests.TestServer) {
	testutil.Eventually(re, func() bool {
		for _, srv := range servers {
			if srv.GetPersistOptions().GetDashboardAddress() != "none" {
				return false
			}
		}
		return true
	})
	for _, srv := range servers {
		re.Equal("none", srv.GetPersistOptions().GetDashboardAddress())
		addr := srv.GetAddr()
		suite.checkRespCode(re, fmt.Sprintf("%s/dashboard/", addr), http.StatusNotFound)
		suite.checkRespCode(re, fmt.Sprintf("%s/dashboard/api/keyvisual/heatmaps", addr), http.StatusNotFound)
	}
}

func (suite *dashboardTestSuite) testDashboard(re *require.Assertions, internalProxy bool) {
	cluster, err := tests.NewTestCluster(suite.ctx, 3, func(conf *config.Config, _ string) {
		conf.Dashboard.InternalProxy = internalProxy
	})
	re.NoError(err)
	defer cluster.Destroy()
	err = cluster.RunInitialServers()
	re.NoError(err)

	re.NotEmpty(cluster.WaitLeader())
	servers := cluster.GetServers()
	leader := cluster.GetLeaderServer()
	leaderAddr := leader.GetAddr()

	// auto select node
	dashboardAddress1 := suite.checkServiceIsStarted(re, internalProxy, servers, leader)

	// pd-ctl set another addr
	var dashboardAddress2 string
	for _, srv := range servers {
		if srv.GetAddr() != dashboardAddress1 {
			dashboardAddress2 = srv.GetAddr()
			break
		}
	}

	input := map[string]any{
		"dashboard-address": dashboardAddress2,
	}
	data, err := json.Marshal(input)
	re.NoError(err)
	req, err := http.NewRequest(http.MethodPost, leaderAddr+"/pd/api/v1/config", bytes.NewBuffer(data))
	re.NoError(err)
	resp, err := suite.httpClient.Do(req)
	re.NoError(err)
	resp.Body.Close()
	suite.checkServiceIsStarted(re, internalProxy, servers, leader)
	re.Equal(dashboardAddress2, leader.GetServer().GetPersistOptions().GetDashboardAddress())

	// pd-ctl set stop
	input = map[string]any{
		"dashboard-address": "none",
	}
	data, err = json.Marshal(input)
	re.NoError(err)
	req, err = http.NewRequest(http.MethodPost, leaderAddr+"/pd/api/v1/config", bytes.NewBuffer(data))
	re.NoError(err)
	resp, err = suite.httpClient.Do(req)
	re.NoError(err)
	resp.Body.Close()
	suite.checkServiceIsStopped(re, servers)
}
