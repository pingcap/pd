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
	"maps"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/goleak"
	"go.uber.org/zap"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/logutil"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/versioninfo/kerneltype"
	"github.com/tikv/pd/server/apiv2/handlers"
	"github.com/tikv/pd/server/config"
	"github.com/tikv/pd/tests"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

func TestAuditJSONReadErrorCompatibility(t *testing.T) {
	for _, redaction := range []logutil.RedactInfoLogType{logutil.RedactInfoLogOFF, logutil.RedactInfoLogMarker} {
		t.Run(fmt.Sprintf("redaction=%d", redaction), func(t *testing.T) {
			re := require.New(t)
			cluster, err := tests.NewTestCluster(t.Context(), 1, func(cfg *config.Config, _ string) {
				cfg.Security.RedactInfoLog = redaction
			})
			re.NoError(err)
			defer cluster.Destroy()
			re.NoError(cluster.RunInitialServers())
			re.NotEmpty(cluster.WaitLeader())
			leader := cluster.GetLeaderServer()
			re.NoError(leader.BootstrapCluster())
			address, err := url.Parse(leader.GetAddr())
			re.NoError(err)
			for _, enabled := range []bool{false, true} {
				t.Run(fmt.Sprintf("audit=%t", enabled), func(t *testing.T) {
					re := require.New(t)
					re.NoError(leader.GetServer().SetAuditConfig(config.AuditConfig{EnableAudit: enabled}))
					const payload = `{"name":"`
					conn, err := net.Dial("tcp", address.Host)
					re.NoError(err)
					defer conn.Close()
					re.NoError(conn.SetDeadline(time.Now().Add(10 * time.Second)))
					_, err = fmt.Fprintf(conn,
						"POST /pd/api/v2/keyspaces HTTP/1.1\r\nHost: %s\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s",
						address.Host, len(payload)+20, payload)
					re.NoError(err)
					re.NoError(conn.(*net.TCPConn).CloseWrite())
					response, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodPost})
					re.NoError(err)
					data, err := io.ReadAll(response.Body)
					re.NoError(err)
					re.NoError(response.Body.Close())
					re.Equal(http.StatusBadRequest, response.StatusCode)
					re.Contains(string(data), "[PD:gin:ErrBindJSON]unexpected EOF")
				})
			}
		})
	}
}

func TestAuditFollowerWithoutConfigRead(t *testing.T) {
	re := require.New(t)
	cluster, err := tests.NewTestCluster(t.Context(), 3)
	re.NoError(err)
	defer cluster.Destroy()
	re.NoError(cluster.RunInitialServers())
	leaderName := cluster.WaitLeader()
	re.NotEmpty(leaderName)
	leader := cluster.GetLeaderServer()
	re.NoError(leader.BootstrapCluster())
	follower := cluster.GetServer(cluster.GetFollower())
	re.NotNil(follower)
	logFile := testutil.InitTempFileLogger(t, "info")
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("audit=%t", enabled), func(t *testing.T) {
			re := require.New(t)
			re.NoError(leader.GetServer().SetAuditConfig(config.AuditConfig{EnableAudit: enabled}))
			follower.GetServer().GetServiceMiddlewarePersistOptions().SetAuditConfig(&config.AuditConfig{EnableAudit: enabled})
			before, err := os.ReadFile(logFile)
			re.NoError(err)
			// A storage lookup would exceed its deadline. Auditing must use the
			// local switch so forwarding does not depend on that lookup.
			const slowGet = "github.com/tikv/pd/pkg/utils/etcdutil/SlowEtcdKVGet"
			delaySeconds := int(etcdutil.DefaultRequestTimeout/time.Second) + 1
			re.NoError(failpoint.Enable(slowGet, fmt.Sprintf("return(%d)", delaySeconds)))
			t.Cleanup(func() { re.NoError(failpoint.Disable(slowGet)) })
			re.NoError(testutil.CheckPostJSON(tests.TestDialClient, leader.GetAddr()+"/pd/api/v2/keyspaces", []byte("{"),
				testutil.Status(re, http.StatusBadRequest), testutil.StringContain(re, "[PD:gin:ErrBindJSON]")))
			response, err := tests.TestDialClient.Post(follower.GetAddr()+"/pd/api/v2/keyspaces", "application/json", strings.NewReader("{"))
			re.NoError(err)
			data, err := io.ReadAll(response.Body)
			re.NoError(err)
			re.NoError(response.Body.Close())
			after, err := os.ReadFile(logFile)
			re.NoError(err)
			entries := string(after[len(before):])
			re.NotContains(entries, keypath.ServiceMiddlewarePath())
			expected := 0
			if enabled {
				expected = 2 // The leader audits the direct and forwarded requests.
			}
			re.Equal(expected, strings.Count(entries, "ServiceLabel:CreateKeyspace,"))
			re.True(leader.GetServer().GetMember().IsServing())
			re.Equal(leaderName, cluster.GetLeader())
			re.Equal(http.StatusBadRequest, response.StatusCode)
			re.Contains(string(data), "[PD:gin:ErrBindJSON]")
		})
	}
}

type keyspaceTestSuite struct {
	suite.Suite
	cleanup func()
	cluster *tests.TestCluster
	server  *tests.TestServer
}

func TestKeyspaceTestSuite(t *testing.T) {
	suite.Run(t, new(keyspaceTestSuite))
}

func (suite *keyspaceTestSuite) SetupTest() {
	re := suite.Require()
	ctx, cancel := context.WithCancel(context.Background())
	suite.cleanup = cancel
	cluster, err := tests.NewTestCluster(ctx, 1)
	suite.cluster = cluster
	re.NoError(err)
	re.NoError(cluster.RunInitialServers())
	re.NotEmpty(cluster.WaitLeader())
	suite.server = cluster.GetLeaderServer()
	re.NoError(suite.server.BootstrapCluster())
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/keyspace/skipSplitRegion", "return(true)"))
}

func (suite *keyspaceTestSuite) TearDownTest() {
	re := suite.Require()
	suite.cleanup()
	suite.cluster.Destroy()
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/keyspace/skipSplitRegion"))
}

func (suite *keyspaceTestSuite) TestCreateLoadKeyspace() {
	re := suite.Require()
	keyspaces := mustMakeTestKeyspaces(re, suite.server, 10)
	for _, created := range keyspaces {
		loaded := mustLoadKeyspaces(re, suite.server, created.Name)
		re.Equal(created, loaded)
	}
	bootstrapKeyspace := mustLoadKeyspaces(re, suite.server, keyspace.GetBootstrapKeyspaceName())
	re.Equal(keyspace.GetBootstrapKeyspaceName(), bootstrapKeyspace.Name)
	re.Equal(keyspacepb.KeyspaceState_ENABLED, bootstrapKeyspace.State)
}

func (suite *keyspaceTestSuite) TestCreateKeyspaceRejectsStateAndConfigUpdatesDuringSplit() {
	srv := suite.server.GetServer()
	manager := srv.GetKeyspaceManager()
	cfg := srv.GetPersistOptions().GetKeyspaceConfig().Clone()
	cfg.WaitRegionSplit = false
	srv.UpdateKeyspaceConfig(cfg)

	re := suite.Require()
	const skipSplit = "github.com/tikv/pd/pkg/keyspace/skipSplitRegion"
	const beforeCommit = "github.com/tikv/pd/pkg/storage/kv/beforeTxnCommit"
	re.NoError(failpoint.Disable(skipSplit))
	defer func() { re.NoError(failpoint.Enable(skipSplit, "return(true)")) }()
	labelPrefix := keypath.RegionLabelKeyPath(constant.RegionLabelIDPrefix)
	for _, params := range []*handlers.CreateKeyspaceByIDParams{
		{Name: "allocated-id", Config: map[string]string{"test": "value"}},
		{Name: "explicit-id", ID: new(uint32(100)), Config: map[string]string{"test": "value"}},
	} {
		suite.Run(params.Name, func() {
			re := suite.Require()
			ctx, cancel := context.WithTimeout(suite.T().Context(), 10*time.Second)
			defer cancel()
			ready := make(chan struct{})
			resume, release := context.WithCancel(ctx)
			re.NoError(failpoint.EnableCall(beforeCommit, func(ops []clientv3.Op) {
				for _, op := range ops {
					if op.IsPut() && strings.HasPrefix(string(op.KeyBytes()), labelPrefix) {
						close(ready)
						<-resume.Done()
						return
					}
				}
			}))
			defer func() { re.NoError(failpoint.Disable(beforeCommit)) }()
			defer release()
			var body []byte
			var code int
			done := make(chan error, 1)
			go func() {
				var err error
				body, code, err = PostKeyspace(ctx, suite.server, params)
				done <- err
			}()
			select {
			case <-ready:
			case err := <-done:
				suite.T().Fatalf("create returned HTTP %d before the region label write: %s (%v)", code, body, err)
			case <-ctx.Done():
				suite.T().Fatal("create never reached the region label write")
			}
			meta := mustLoadKeyspaces(re, suite.server, params.Name)
			re.Equal(keyspacepb.KeyspaceState_DISABLED, meta.GetState())
			re.Equal("value", meta.GetConfig()["test"])

			url := suite.server.GetAddr() + keyspacesPrefix + "/" + params.Name + "/state"
			re.NoError(testutil.CheckPutJSON(tests.TestDialClient, url, []byte(`{"state":"enabled"}`),
				testutil.Status(re, http.StatusBadRequest), testutil.StringContain(re, "keyspace creation is in progress")))
			_, err := manager.UpdateKeyspaceStateByID(meta.GetId(), keyspacepb.KeyspaceState_ARCHIVED, 0)
			re.ErrorIs(err, errs.ErrIllegalOperation)

			patch := map[string]*string{"test": new("updated")}
			for _, preconditions := range []map[string]*string{nil, {"test": new("value")}, {"test": nil}} {
				status, body, _ := tryUpdateKeyspaceConfig(re, suite.server, params.Name, &handlers.UpdateConfigParams{
					Config: patch, Preconditions: preconditions,
				})
				re.Equal(http.StatusBadRequest, status, body)
				re.Contains(body, "keyspace creation is in progress")
			}
			re.Equal(meta, mustLoadKeyspaces(re, suite.server, params.Name))

			release()
			select {
			case err := <-done:
				re.NoError(err)
				re.Equal(http.StatusOK, code, string(body))
			case <-ctx.Done():
				re.NoError(ctx.Err())
			}
			var created handlers.KeyspaceMeta
			re.NoError(json.Unmarshal(body, &created))
			re.Equal(keyspacepb.KeyspaceState_ENABLED, created.GetState())
			re.Equal("value", created.GetConfig()["test"])
			status, response, _ := tryUpdateKeyspaceConfig(re, suite.server, params.Name, &handlers.UpdateConfigParams{
				Config: patch, Preconditions: map[string]*string{"test": nil},
			})
			re.Equal(http.StatusConflict, status, response)
			labelID := keyspace.MakeTxnLabelRule(meta.GetId()).ID
			re.NotNil(srv.GetRaftCluster().GetRegionLabeler().GetLabelRule(labelID))
			success, _ := sendUpdateStateRequest(re, suite.server, params.Name, &handlers.UpdateStateParam{State: "disabled"})
			re.True(success)
		})
	}
}

func auditMetricCounts(re *require.Assertions) map[string]float64 {
	families, err := prometheus.DefaultGatherer.Gather()
	re.NoError(err)
	counts := make(map[string]float64)
	for _, family := range families {
		if family.GetName() != "pd_service_audit_requests_total" && family.GetName() != "pd_service_audit_handling_seconds" {
			continue
		}
		for _, metric := range family.GetMetric() {
			var service string
			for _, label := range metric.GetLabel() {
				if label.GetName() == "service" {
					service = label.GetValue()
				}
			}
			counts[family.GetName()+":"+service] += metric.GetCounter().GetValue() + float64(metric.GetHistogram().GetSampleCount())
		}
	}
	return counts
}

func (suite *keyspaceTestSuite) TestHTTPAuditSwitch() {
	re := suite.Require()
	logFile := testutil.InitTempFileLogger(suite.T(), "info")
	configURL := suite.server.GetAddr() + "/pd/api/v1/service-middleware/config"

	for i, enabled := range []bool{false, true, false} {
		body := fmt.Appendf(nil, `{"audit.enable-audit":"%t"}`, enabled)
		re.NoError(testutil.CheckPostJSON(tests.TestDialClient, configURL, body, testutil.StatusOK(re)))
		before := auditMetricCounts(re)
		request := &handlers.CreateKeyspaceParams{Name: fmt.Sprintf("audit-keyspace-%d", i)}
		MustCreateKeyspace(re, suite.server, request)
		re.Equal(request.Name, mustLoadKeyspaces(re, suite.server, request.Name).Name)
		re.NoError(testutil.CheckGetJSON(tests.TestDialClient, suite.server.GetAddr()+"/pd/api/v1/members", nil, testutil.StatusOK(re)))
		microserviceStatus := http.StatusNotFound
		if suite.server.GetServer().IsKeyspaceGroupEnabled() {
			microserviceStatus = http.StatusOK
		}
		re.NoError(testutil.CheckGetJSON(tests.TestDialClient, suite.server.GetAddr()+"/pd/api/v2/ms/members/tso", nil, testutil.Status(re, microserviceStatus)))
		data, err := os.ReadFile(logFile)
		re.NoError(err)
		expected := 0
		if i > 0 {
			expected = 1
		}
		re.Equal(expected, strings.Count(string(data), "ServiceLabel:CreateKeyspace,"))
		re.NotContains(string(data), "ServiceLabel:LoadKeyspace,")
		after := auditMetricCounts(re)
		increment := float64(0)
		if enabled {
			increment = 1
		}
		for _, family := range []string{"pd_service_audit_requests_total", "pd_service_audit_handling_seconds"} {
			for _, service := range []string{"CreateKeyspace", "LoadKeyspace", "GetMembers", "GetMicroserviceMembers"} {
				key := family + ":" + service
				re.Equal(increment, after[key]-before[key], key)
			}
		}
	}
}

func (suite *keyspaceTestSuite) TestHTTPAuditRedactsRequestBodies() {
	for _, mode := range []logutil.RedactInfoLogType{logutil.RedactInfoLogOFF, logutil.RedactInfoLogON, logutil.RedactInfoLogMarker} {
		suite.Run(fmt.Sprintf("redaction=%d", mode), func() {
			re := suite.Require()
			var logger *zap.Logger
			var props *log.ZapProperties
			re.NoError(logutil.SetupLogger(&log.Config{}, &logger, &props, mode))
			suite.T().Cleanup(func() {
				re.NoError(logutil.SetupLogger(&log.Config{}, &logger, &props, logutil.RedactInfoLogOFF))
			})
			logFile := testutil.InitTempFileLogger(suite.T(), "info")
			re.NoError(suite.server.GetServer().SetAuditConfig(config.AuditConfig{EnableAudit: true}))
			name := fmt.Sprintf("audit-private-%d", mode)
			byIDName := fmt.Sprintf("audit-by-id-%d", mode)
			const marker = "synthetic-private-value"
			sensitive := strings.Repeat(marker, 256)
			updated := sensitive + "-updated"
			for _, tc := range []struct {
				method, path, label, body, name, value string
			}{
				{http.MethodPost, "", "CreateKeyspace", fmt.Sprintf(`{"name":%q,"config":{"opaque":%q}}`, name, sensitive), name, sensitive},
				{http.MethodPost, "/id", "CreateKeyspaceByID", fmt.Sprintf(`{"id":%d,"name":%q,"config":{"opaque":%q}}`, 2000+mode, byIDName, sensitive), byIDName, sensitive},
				{http.MethodPatch, "/" + name + "/config", "UpdateKeyspaceConfig", fmt.Sprintf(`{"config":{"opaque":%q},"preconditions":{"opaque":%q}}`, updated, sensitive), name, updated},
				{http.MethodPut, "/" + name + "/state", "UpdateKeyspaceState", fmt.Sprintf(`{"state":"DISABLED","unused":%q}`, sensitive), name, updated},
			} {
				before := auditMetricCounts(re)
				request, err := http.NewRequest(tc.method, suite.server.GetAddr()+"/pd/api/v2/keyspaces"+tc.path, strings.NewReader(tc.body))
				re.NoError(err)
				request.Header.Set("Content-Type", "application/json")
				response, err := tests.TestDialClient.Do(request)
				re.NoError(err)
				data, err := io.ReadAll(response.Body)
				re.NoError(err)
				re.NoError(response.Body.Close())
				re.Equal(http.StatusOK, response.StatusCode, string(data))
				meta := &handlers.KeyspaceMeta{}
				re.NoError(json.Unmarshal(data, meta))
				re.Equal(tc.name, meta.Name)
				re.Equal(tc.value, meta.Config["opaque"])
				stored := mustLoadKeyspaces(re, suite.server, tc.name)
				re.Equal(meta.KeyspaceMeta, stored)
				if tc.method == http.MethodPut {
					re.Equal(keyspacepb.KeyspaceState_DISABLED, stored.State)
				}
				after := auditMetricCounts(re)
				for _, family := range []string{"pd_service_audit_requests_total", "pd_service_audit_handling_seconds"} {
					key := family + ":" + tc.label
					re.Equal(float64(1), after[key]-before[key], key)
				}
				data, err = os.ReadFile(logFile)
				re.NoError(err)
				var entries []string
				for line := range strings.SplitSeq(string(data), "\n") {
					if strings.Contains(line, "audit log") && strings.Contains(line, "ServiceLabel:"+tc.label+",") {
						entries = append(entries, line)
					}
				}
				re.Len(entries, 1, tc.label)
				re.NotContains(entries[0], marker, tc.label)
				re.Contains(entries[0], "BodyParam:"+logutil.RedactString("?"), tc.label)
				if tc.method != http.MethodPost && mode != logutil.RedactInfoLogON {
					re.Contains(entries[0], tc.name)
				}
			}
		})
	}
}

func (suite *keyspaceTestSuite) TestCreateLoadKeyspaceByID() {
	re := suite.Require()
	keyspaces := mustMakeTestKeyspacesByIDs(re, suite.server, 10)
	for _, created := range keyspaces {
		loaded := mustLoadKeyspaces(re, suite.server, created.Name)
		re.Equal(created, loaded)
	}
	bootstrapKeyspace := mustLoadKeyspaces(re, suite.server, keyspace.GetBootstrapKeyspaceName())
	re.Equal(keyspace.GetBootstrapKeyspaceName(), bootstrapKeyspace.Name)
	re.Equal(keyspacepb.KeyspaceState_ENABLED, bootstrapKeyspace.State)
}

func (suite *keyspaceTestSuite) TestUpdateKeyspaceConfig() {
	re := suite.Require()
	keyspaces := mustMakeTestKeyspaces(re, suite.server, 10)
	status, body, _ := tryUpdateKeyspaceConfig(re, suite.server, keyspaces[0].Name, &handlers.UpdateConfigParams{
		Config: map[string]*string{keyspace.TSOKeyspaceGroupIDKey: new("4294967296")},
	})
	re.Equal(http.StatusBadRequest, status, body)
	re.Contains(body, "keyspace config tso_keyspace_group_id is read-only")
	for _, created := range keyspaces {
		config1val := "300"
		updateRequest := &handlers.UpdateConfigParams{
			Config: map[string]*string{
				"config1": &config1val,
				"config2": nil,
			},
		}
		updated := mustUpdateKeyspaceConfig(re, suite.server, created.Name, updateRequest)
		checkUpdateRequest(re, updateRequest, created.Config, updated.Config)
	}
}

func (suite *keyspaceTestSuite) TestUpdateKeyspaceConfigPreconditions() {
	re := suite.Require()
	missingStatus, missingBody, _ := tryUpdateKeyspaceConfig(re, suite.server, "missing_keyspace", &handlers.UpdateConfigParams{})
	re.Equal(http.StatusNotFound, missingStatus, missingBody)
	created := MustCreateKeyspace(re, suite.server, &handlers.CreateKeyspaceParams{
		Name:   "test_keyspace_cas",
		Config: map[string]string{},
	})
	re.NotNil(created)

	currentKey := "current_file_id"
	nextKey := "next_file_id"

	next := "1000"
	status, body, meta := tryUpdateKeyspaceConfig(re, suite.server, created.Name, &handlers.UpdateConfigParams{
		Config: map[string]*string{
			nextKey: &next,
		},
		Preconditions: map[string]*string{
			nextKey: nil,
		},
	})
	re.Equal(http.StatusOK, status, body)
	re.Equal(next, meta.Config[nextKey])

	otherNext := "2000"
	status, body, meta = tryUpdateKeyspaceConfig(re, suite.server, created.Name, &handlers.UpdateConfigParams{
		Config: map[string]*string{
			nextKey: &otherNext,
		},
		Preconditions: map[string]*string{
			nextKey: nil,
		},
	})
	re.Equal(http.StatusConflict, status)
	re.Nil(meta)
	re.Contains(body, "precondition failed")

	status, _, meta = tryUpdateKeyspaceConfig(re, suite.server, created.Name, &handlers.UpdateConfigParams{
		Config: map[string]*string{
			currentKey: &next,
		},
		Preconditions: map[string]*string{
			nextKey: &next,
		},
	})
	re.Equal(http.StatusOK, status)
	re.Equal(next, meta.Config[currentKey])
	re.Equal(next, meta.Config[nextKey])

	wrongExpected := "999"
	status, body, meta = tryUpdateKeyspaceConfig(re, suite.server, created.Name, &handlers.UpdateConfigParams{
		Config: map[string]*string{
			nextKey: nil,
		},
		Preconditions: map[string]*string{
			nextKey: &wrongExpected,
		},
	})
	re.Equal(http.StatusConflict, status)
	re.Nil(meta)
	re.Contains(body, "expected")

	status, _, meta = tryUpdateKeyspaceConfig(re, suite.server, created.Name, &handlers.UpdateConfigParams{
		Config: map[string]*string{
			nextKey: nil,
		},
		Preconditions: map[string]*string{
			nextKey: &next,
		},
	})
	re.Equal(http.StatusOK, status)
	re.Equal(next, meta.Config[currentKey])
	re.NotContains(meta.GetConfig(), nextKey)
}

func (suite *keyspaceTestSuite) TestUpdateKeyspaceConfigPreconditionsConcurrentSetNextIfAbsent() {
	re := suite.Require()
	created := MustCreateKeyspace(re, suite.server, &handlers.CreateKeyspaceParams{
		Name:   "test_keyspace_cas2",
		Config: map[string]string{},
	})
	re.NotNil(created)

	nextKey := "next_file_id"
	start := make(chan struct{})
	results := make(chan int, 2)

	go func() {
		<-start
		next := "1000"
		status, body, _ := tryUpdateKeyspaceConfig(re, suite.server, created.Name, &handlers.UpdateConfigParams{
			Config: map[string]*string{
				nextKey: &next,
			},
			Preconditions: map[string]*string{
				nextKey: nil,
			},
		})
		if status != http.StatusOK && status != http.StatusConflict {
			re.FailNow("unexpected status", "status=%d body=%s", status, body)
		}
		results <- status
	}()
	go func() {
		<-start
		next := "2000"
		status, body, _ := tryUpdateKeyspaceConfig(re, suite.server, created.Name, &handlers.UpdateConfigParams{
			Config: map[string]*string{
				nextKey: &next,
			},
			Preconditions: map[string]*string{
				nextKey: nil,
			},
		})
		if status != http.StatusOK && status != http.StatusConflict {
			re.FailNow("unexpected status", "status=%d body=%s", status, body)
		}
		results <- status
	}()

	close(start)

	s1 := <-results
	s2 := <-results
	re.ElementsMatch([]int{http.StatusOK, http.StatusConflict}, []int{s1, s2})
}

func (suite *keyspaceTestSuite) TestUpdateKeyspaceState() {
	re := suite.Require()
	keyspaces := mustMakeTestKeyspaces(re, suite.server, 10)
	for _, created := range keyspaces {
		// Should NOT allow archiving ENABLED keyspace.
		success, _ := sendUpdateStateRequest(re, suite.server, created.Name, &handlers.UpdateStateParam{State: "archived"})
		re.False(success)
		// Disabling an ENABLED keyspace is allowed.
		success, disabled := sendUpdateStateRequest(re, suite.server, created.Name, &handlers.UpdateStateParam{State: "disabled"})
		re.True(success)
		re.Equal(keyspacepb.KeyspaceState_DISABLED, disabled.State)
		// Disabling an already DISABLED keyspace should not result in any change.
		success, disabledAgain := sendUpdateStateRequest(re, suite.server, created.Name, &handlers.UpdateStateParam{State: "disabled"})
		re.True(success)
		re.Equal(disabled, disabledAgain)
		// Tombstone a DISABLED keyspace should not be allowed.
		success, _ = sendUpdateStateRequest(re, suite.server, created.Name, &handlers.UpdateStateParam{State: "tombstone"})
		re.False(success)
		// Archiving a DISABLED keyspace should be allowed.
		success, archived := sendUpdateStateRequest(re, suite.server, created.Name, &handlers.UpdateStateParam{State: "archived"})
		re.True(success)
		re.Equal(keyspacepb.KeyspaceState_ARCHIVED, archived.State)
		// Enabling an ARCHIVED keyspace is not allowed.
		success, _ = sendUpdateStateRequest(re, suite.server, created.Name, &handlers.UpdateStateParam{State: "enabled"})
		re.False(success)
		// Tombstone an ARCHIVED keyspace is allowed.
		success, tombstone := sendUpdateStateRequest(re, suite.server, created.Name, &handlers.UpdateStateParam{State: "tombstone"})
		re.True(success)
		re.Equal(keyspacepb.KeyspaceState_TOMBSTONE, tombstone.State)
	}
	// Changing default keyspace's state is NOT allowed.
	success, _ := sendUpdateStateRequest(re, suite.server, constant.DefaultKeyspaceName, &handlers.UpdateStateParam{State: "disabled"})
	re.False(success)
}

func (suite *keyspaceTestSuite) TestLoadRangeKeyspace() {
	re := suite.Require()
	keyspaces := mustMakeTestKeyspaces(re, suite.server, 50)
	loadResponse := sendLoadRangeRequest(re, suite.server, "", "")
	re.Empty(loadResponse.NextPageToken) // Load response should contain no more pages.
	// Load response should contain all created keyspace and a bootstrap keyspace.
	re.Len(loadResponse.Keyspaces, len(keyspaces)+1)

	// Find the bootstrap keyspace in the response
	var bootstrapKeyspace *handlers.KeyspaceMeta
	var userKeyspaces []*handlers.KeyspaceMeta
	for _, ks := range loadResponse.Keyspaces {
		if ks.Name == keyspace.GetBootstrapKeyspaceName() {
			bootstrapKeyspace = ks
		} else {
			userKeyspaces = append(userKeyspaces, ks)
		}
	}

	// Verify bootstrap keyspace exists and is enabled
	re.NotNil(bootstrapKeyspace)
	re.Equal(keyspace.GetBootstrapKeyspaceName(), bootstrapKeyspace.Name)
	re.Equal(keyspacepb.KeyspaceState_ENABLED, bootstrapKeyspace.State)

	// Verify we have the correct number of user keyspaces
	re.Len(userKeyspaces, len(keyspaces))
}

func mustMakeTestKeyspaces(re *require.Assertions, server *tests.TestServer, count int) []*keyspacepb.KeyspaceMeta {
	testConfig := map[string]string{
		"config1": "100",
		"config2": "200",
	}
	resultMeta := make([]*keyspacepb.KeyspaceMeta, count)
	base := uint64(time.Now().UnixNano())
	for i := range count {
		createRequest := &handlers.CreateKeyspaceParams{
			Name:   fmt.Sprintf("ks_%x_%02d", base&0xffffffff, i),
			Config: testConfig,
		}
		resultMeta[i] = MustCreateKeyspace(re, server, createRequest)
	}
	return resultMeta
}

func mustMakeTestKeyspacesByIDs(re *require.Assertions, server *tests.TestServer, count int) []*keyspacepb.KeyspaceMeta {
	testConfig := map[string]string{
		"config1": "100",
		"config2": "200",
	}
	resultMeta := make([]*keyspacepb.KeyspaceMeta, count)
	for i := range count {
		name := strconv.Itoa(i + 1)
		id := uint32(i + 1)
		createRequest := &handlers.CreateKeyspaceByIDParams{
			ID:     &id,
			Name:   name,
			Config: testConfig,
		}
		resultMeta[i] = MustCreateKeyspaceByID(re, server, createRequest)
	}
	return resultMeta
}

// checkUpdateRequest verifies a keyspace meta matches a update request.
func checkUpdateRequest(re *require.Assertions, request *handlers.UpdateConfigParams, oldConfig, newConfig map[string]string) {
	expected := map[string]string{}
	maps.Copy(expected, oldConfig)
	for k, v := range request.Config {
		if v == nil {
			delete(expected, k)
		} else {
			expected[k] = *v
		}
	}
	re.Equal(expected, newConfig)
}

// TestKeyspaceErrorMessage verifies that BindJSON errors return clear error messages.
func (suite *keyspaceTestSuite) TestKeyspaceErrorMessage() {
	re := suite.Require()

	// Test CreateKeyspace with invalid JSON
	resp, err := tests.TestDialClient.Post(
		suite.server.GetAddr()+keyspacesPrefix,
		"application/json",
		bytes.NewBufferString("{invalid json}"),
	)
	re.NoError(err)
	defer resp.Body.Close()
	re.Equal(http.StatusBadRequest, resp.StatusCode)

	var errorMsg string
	re.NoError(json.NewDecoder(resp.Body).Decode(&errorMsg))
	re.NotEmpty(errorMsg, "Error message should not be empty")
	re.Contains(errorMsg, "invalid", "Error message should indicate invalid input")

	// Test UpdateKeyspaceConfig with invalid JSON
	httpReq, err := http.NewRequest(
		http.MethodPatch,
		suite.server.GetAddr()+keyspacesPrefix+"/test/config",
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

	// Test UpdateKeyspaceState with invalid JSON
	httpReq, err = http.NewRequest(
		http.MethodPut,
		suite.server.GetAddr()+keyspacesPrefix+"/test/state",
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

func (suite *keyspaceTestSuite) TestGCModePolicy() {
	re := suite.Require()
	matching, other := "unified", "keyspace_level"
	if kerneltype.IsNextGen() {
		matching, other = other, matching
	}
	for routeIndex, route := range []string{"", "/id"} {
		for caseIndex, config := range []map[string]string{nil, {keyspace.GCManagementType: matching}, {keyspace.GCManagementType: other}, {keyspace.GCManagementType: ""}, {keyspace.GCManagementType: "invalid"}, {"safe_point_version": "v2"}, {keyspace.GCManagementType: matching, "safe_point_version": ""}} {
			name := fmt.Sprintf("gc_policy_%d_%d", routeIndex, caseIndex)
			id := uint32(100 + routeIndex*10 + caseIndex)
			data, err := json.Marshal(&handlers.CreateKeyspaceByIDParams{ID: &id, Name: name, Config: config})
			re.NoError(err)
			response, err := tests.TestDialClient.Post(suite.server.GetAddr()+keyspacesPrefix+route, "application/json", bytes.NewReader(data))
			re.NoError(err)
			var body json.RawMessage
			re.NoError(json.NewDecoder(response.Body).Decode(&body))
			re.NoError(response.Body.Close())
			if caseIndex > 1 {
				re.Equal(http.StatusBadRequest, response.StatusCode, string(body))
				continue
			}
			re.Equal(http.StatusOK, response.StatusCode, string(body))
			loaded := mustLoadKeyspaces(re, suite.server, name)
			re.Equal(matching, loaded.Config[keyspace.GCManagementType])
		}
	}
	// Existing independent and unified modes remain usable under either kernel.
	for index, mode := range []string{"unified", "keyspace_level"} {
		meta, err := tests.CreateKeyspaceWithHistoricalGCMode(suite.T().Context(), suite.server.GetServer(), &keyspace.CreateKeyspaceRequest{
			Name:   fmt.Sprintf("history_%d", index),
			Config: map[string]string{keyspace.GCManagementType: mode},
		})
		re.NoError(err)
		status, body, updated := tryUpdateKeyspaceConfig(re, suite.server, meta.Name, &handlers.UpdateConfigParams{Config: map[string]*string{keyspace.GCManagementType: &mode}})
		re.Equal(http.StatusOK, status, body)
		re.Equal(mode, updated.Config[keyspace.GCManagementType])
		opposite := "keyspace_level"
		if mode == opposite {
			opposite = "unified"
		}
		invalid := "invalid"
		empty := ""
		legacy := "v2"
		for _, patch := range []map[string]*string{{keyspace.GCManagementType: &opposite}, {keyspace.GCManagementType: &invalid}, {keyspace.GCManagementType: &empty}, {"safe_point_version": &legacy}, {"safe_point_version": nil}} {
			status, body, _ = tryUpdateKeyspaceConfig(re, suite.server, meta.Name, &handlers.UpdateConfigParams{Config: patch})
			re.Equal(http.StatusBadRequest, status, body)
			re.Equal(mode, mustLoadKeyspaces(re, suite.server, meta.Name).Config[keyspace.GCManagementType])
		}
	}
}
