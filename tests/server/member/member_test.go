// Copyright 2018 TiKV Project Authors.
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

package member_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
	"go.uber.org/goleak"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/pkg/election"
	"github.com/tikv/pd/pkg/errs"
	mcs "github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/utils/tsoutil"
	"github.com/tikv/pd/pkg/utils/typeutil"
	"github.com/tikv/pd/server/config"
	"github.com/tikv/pd/tests"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

func TestMemberDelete(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster, err := tests.NewTestCluster(ctx, 3)
	defer cluster.Destroy()
	re.NoError(err)

	err = cluster.RunInitialServers()
	re.NoError(err)
	leaderName := cluster.WaitLeader()
	re.NotEmpty(leaderName)
	leader := cluster.GetLeaderServer()
	var members []*tests.TestServer
	for _, s := range cluster.GetConfig().InitialServers {
		if s.Name != leaderName {
			members = append(members, cluster.GetServer(s.Name))
		}
	}
	re.Len(members, 2)

	var tables = []struct {
		path    string
		status  int
		members []*config.Config
	}{
		{path: "name/foobar", status: http.StatusNotFound},
		{path: "name/" + members[0].GetConfig().Name, members: []*config.Config{leader.GetConfig(), members[1].GetConfig()}},
		{path: "name/" + members[0].GetConfig().Name, status: http.StatusNotFound},
		{path: fmt.Sprintf("id/%d", members[1].GetServerID()), members: []*config.Config{leader.GetConfig()}},
	}

	for _, table := range tables {
		t.Log(time.Now(), "try to delete:", table.path)
		testutil.Eventually(re, func() bool {
			addr := leader.GetConfig().ClientUrls + "/pd/api/v1/members/" + table.path
			req, err := http.NewRequest(http.MethodDelete, addr, http.NoBody)
			re.NoError(err)
			res, err := tests.TestDialClient.Do(req)
			re.NoError(err)
			defer res.Body.Close()
			// Check by status.
			if table.status != 0 {
				return res.StatusCode == table.status
			}
			// Check by member list.
			re.NotEmpty(cluster.WaitLeader())
			if err = checkMemberList(re, leader.GetConfig().ClientUrls, table.members); err != nil {
				t.Logf("check member fail: %v", err)
				return false
			}
			return true
		})
	}
}

func checkMemberList(re *require.Assertions, clientURL string, configs []*config.Config) error {
	addr := clientURL + "/pd/api/v1/members"
	res, err := tests.TestDialClient.Get(addr)
	re.NoError(err)
	defer res.Body.Close()
	buf, err := io.ReadAll(res.Body)
	re.NoError(err)
	if res.StatusCode != http.StatusOK {
		return errors.Errorf("load members failed, status: %v, data: %q", res.StatusCode, buf)
	}
	data := &pdpb.GetMembersResponse{}
	err = json.Unmarshal(buf, &data)
	re.NoError(err)
	if len(data.GetMembers()) != len(configs) {
		return errors.Errorf("member length not match, %v vs %v", len(data.GetMembers()), len(configs))
	}
	for _, member := range data.GetMembers() {
		for _, cfg := range configs {
			if member.GetName() == cfg.Name {
				re.Equal([]string{cfg.ClientUrls}, member.ClientUrls)
				re.Equal([]string{cfg.PeerUrls}, member.PeerUrls)
			}
		}
	}
	return nil
}

func TestLeaderPriority(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster, err := tests.NewTestCluster(ctx, 3, func(conf *config.Config, _ string) {
		conf.LeaderPriorityCheckInterval = typeutil.NewDuration(time.Second)
	})
	defer cluster.Destroy()
	re.NoError(err)

	err = cluster.RunInitialServers()
	re.NoError(err)

	re.NotEmpty(cluster.WaitLeader())

	leader, err := cluster.GetServer("pd1").GetEtcdLeader()
	re.NoError(err)
	server := cluster.GetServer(leader)
	addr := server.GetConfig().ClientUrls
	// PD leader should sync with etcd leader.
	testutil.Eventually(re, func() bool {
		leader, err := cluster.GetServer("pd1").GetEtcdLeader()
		if err != nil {
			return false
		}
		return cluster.GetLeader() == leader
	})
	// Bind a lower priority to current leader.
	post(t, re, addr+"/pd/api/v1/members/name/"+leader, `{"leader-priority": -1}`)

	// Wait etcd leader change.
	waitEtcdLeaderChange(re, server, leader)
	// PD leader should sync with etcd leader again.
	testutil.Eventually(re, func() bool {
		etcdLeader, err := server.GetEtcdLeader()
		if err != nil {
			return false
		}
		if cluster.GetLeader() == etcdLeader {
			return true
		}
		return false
	})
}

func post(t *testing.T, re *require.Assertions, url string, body string) {
	testutil.Eventually(re, func() bool {
		res, err := tests.TestDialClient.Post(url, "", bytes.NewBufferString(body)) // #nosec
		re.NoError(err)
		b, err := io.ReadAll(res.Body)
		res.Body.Close()
		re.NoError(err)
		t.Logf("post %s, status: %v res: %s", url, res.StatusCode, string(b))
		return res.StatusCode == http.StatusOK
	})
}

func waitEtcdLeaderChange(re *require.Assertions, server *tests.TestServer, old string) string {
	var leader string
	testutil.Eventually(re, func() bool {
		var err error
		leader, err = server.GetEtcdLeader()
		if err != nil {
			return false
		}
		return leader != old
	}, testutil.WithWaitFor(90*time.Second), testutil.WithTickInterval(time.Second))
	return leader
}

func TestLeaderResign(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster, err := tests.NewTestCluster(ctx, 3)
	defer cluster.Destroy()
	re.NoError(err)

	err = cluster.RunInitialServers()
	re.NoError(err)

	leader1 := cluster.WaitLeader()
	re.NotEmpty(leader1)
	addr1 := cluster.GetServer(leader1).GetConfig().ClientUrls

	post(t, re, addr1+"/pd/api/v1/leader/resign", "")
	leader2 := waitLeaderChange(re, cluster, leader1)
	t.Log("leader2:", leader2)
	addr2 := cluster.GetServer(leader2).GetConfig().ClientUrls
	post(t, re, addr2+"/pd/api/v1/leader/transfer/"+leader1, "")
	leader3 := waitLeaderChange(re, cluster, leader2)
	re.Equal(leader1, leader3)
}

func TestLeaderResignWithBlock(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster, err := tests.NewTestCluster(ctx, 3)
	defer cluster.Destroy()
	re.NoError(err)

	err = cluster.RunInitialServers()
	re.NoError(err)

	leader1 := cluster.WaitLeader()
	re.NotEmpty(leader1)
	addr1 := cluster.GetServer(leader1).GetConfig().ClientUrls

	re.NoError(failpoint.Enable("github.com/tikv/pd/server/raftclusterIsBusy", `pause`))
	post(t, re, addr1+"/pd/api/v1/leader/resign", "")
	leader2 := waitLeaderChange(re, cluster, leader1)
	t.Log("leader2:", leader2)
	re.NotEqual(leader1, leader2)
	re.NoError(failpoint.Disable("github.com/tikv/pd/server/raftclusterIsBusy"))
}

func TestPDLeaderLostWhileEtcdLeaderIntact(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster, err := tests.NewTestCluster(ctx, 2)
	defer cluster.Destroy()
	re.NoError(err)

	err = cluster.RunInitialServers()
	re.NoError(err)

	leader1 := cluster.WaitLeader()
	re.NotEmpty(leader1)
	memberID := cluster.GetLeaderServer().GetLeader().GetMemberId()

	re.NoError(failpoint.Enable("github.com/tikv/pd/server/leaderLoopCheckAgain", fmt.Sprintf("return(\"%d\")", memberID)))
	re.NoError(failpoint.Enable("github.com/tikv/pd/server/exitCampaignLeader", fmt.Sprintf("return(\"%d\")", memberID)))
	re.NoError(failpoint.Enable("github.com/tikv/pd/server/timeoutWaitPDLeader", `return(true)`))
	leader2 := waitLeaderChange(re, cluster, leader1)
	re.NotEqual(leader1, leader2)
	re.NoError(failpoint.Disable("github.com/tikv/pd/server/leaderLoopCheckAgain"))
	re.NoError(failpoint.Disable("github.com/tikv/pd/server/exitCampaignLeader"))
	re.NoError(failpoint.Disable("github.com/tikv/pd/server/timeoutWaitPDLeader"))
}

func waitLeaderChange(re *require.Assertions, cluster *tests.TestCluster, old string) string {
	var leader string
	testutil.Eventually(re, func() bool {
		leader = cluster.GetLeader()
		if leader == old || leader == "" {
			return false
		}
		return true
	})
	return leader
}

func TestMoveLeader(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster, err := tests.NewTestCluster(ctx, 2)
	defer cluster.Destroy()
	re.NoError(err)

	err = cluster.RunInitialServers()
	re.NoError(err)
	originalLeader := cluster.WaitLeader()
	re.NotEmpty(originalLeader)
	originalLeaderServer := cluster.GetServer(originalLeader)
	re.NotNil(originalLeaderServer)

	// First, resign the original leader.
	err = originalLeaderServer.ResignLeaderWithRetry()
	re.NoError(err)
	newLeader := cluster.WaitLeader()
	re.NotEmpty(newLeader)
	re.NotEqual(originalLeader, newLeader)
	newLeaderServer := cluster.GetServer(newLeader)
	re.NotNil(newLeaderServer)
	// Then, move leader back to the original leader.
	testutil.Eventually(re, func() bool {
		return newLeaderServer.MoveEtcdLeader(
			newLeaderServer.GetServerID(),
			originalLeaderServer.GetServerID(),
		) == nil
	})
	testutil.Eventually(re, func() bool {
		return originalLeaderServer.IsLeader()
	})
}

func TestResignLeaderWithRetry(t *testing.T) {
	for _, tc := range []struct {
		name            string
		resetPDLeader   bool
		transferFailure string
		wantError       bool
	}{
		{name: "transfer succeeds"},
		{name: "PD cache reset", resetPDLeader: true},
		{name: "retry succeeds", transferFailure: "1*return(true)"},
		{name: "transfer fails", transferFailure: "return(true)", wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			cluster, err := tests.NewTestCluster(t.Context(), 2)
			re.NoError(err)
			defer cluster.Destroy()
			re.NoError(cluster.RunInitialServers())
			leaderName := cluster.WaitLeader()
			re.NotEmpty(leaderName)
			leader := cluster.GetServer(leaderName)
			member := leader.GetServer().GetMember()

			// Prevent re-campaigning from repopulating the PD cache after Resign.
			const fp = "github.com/tikv/pd/server/leaderLoopCheckAgain"
			re.NoError(failpoint.Enable(fp, fmt.Sprintf(`return("%d")`, member.ID())))
			defer func() { re.NoError(failpoint.Disable(fp)) }()
			if tc.resetPDLeader {
				leader.ResetPDLeader()
				re.False(leader.IsLeader())
			}
			re.Equal(member.ID(), member.GetEtcdLeader())
			if tc.transferFailure != "" {
				const transferFP = "github.com/tikv/pd/tests/resignLeaderError"
				re.NoError(failpoint.Enable(transferFP, tc.transferFailure))
				defer func() { re.NoError(failpoint.Disable(transferFP)) }()
			}

			err = leader.ResignLeaderWithRetry()
			if tc.wantError {
				re.EqualError(err, "injected leader transfer failure")
				re.Equal(member.ID(), member.GetEtcdLeader())
				return
			}

			re.NoError(err)
			re.NotZero(member.GetEtcdLeader())
			re.NotEqual(member.ID(), member.GetEtcdLeader())
			re.NoError(failpoint.Disable(fp))
			newLeader := cluster.WaitLeader()
			re.NotEmpty(newLeader)
			re.NotEqual(leaderName, newLeader)
			cachedLeader := leader.GetLeader()
			re.NotNil(cachedLeader)
			re.NoError(leader.ResignLeaderWithRetry())
			re.Same(cachedLeader, leader.GetLeader())
		})
	}
}

func TestCampaignLeaderFrequently(t *testing.T) {
	for _, tc := range []struct {
		name    string
		members int
	}{
		{name: "multiple-voters", members: 3},
		{name: "single-voter-with-learner", members: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			cluster, err := tests.NewTestCluster(t.Context(), tc.members)
			re.NoError(err)
			t.Cleanup(cluster.Destroy)
			re.NoError(cluster.RunInitialServers())
			// The first campaign succeeds locally.
			leader := cluster.WaitLeader()
			re.NotEmpty(leader)
			if tc.members == 1 {
				startEtcdLearner(t, cluster.GetLeaderServer())
			}

			// Three campaigns within five minutes must not transfer leadership.
			for range 2 {
				cluster.GetLeaderServer().ResetPDLeader()
				re.Equal(leader, cluster.WaitLeader())
			}
			// The fourth campaign hands off only when another voter exists.
			cluster.GetLeaderServer().ResetPDLeader()
			nextLeader := cluster.WaitLeader()
			re.NotEmpty(nextLeader)
			if tc.members == 1 {
				re.Equal(leader, nextLeader)
				re.Equal(1, cluster.GetLeaderServer().GetServer().GetMember().GetLeadership().GetCampaignTimesNum())
			} else {
				re.NotEqual(leader, nextLeader)
			}
		})
	}
}

func TestCampaignHistoryResetsAfterEtcdTerm(t *testing.T) {
	re := require.New(t)
	cluster, err := tests.NewTestCluster(t.Context(), 3)
	re.NoError(err)
	t.Cleanup(cluster.Destroy)
	re.NoError(cluster.RunInitialServers())
	re.NotEmpty(cluster.WaitLeader())
	oldLeader := cluster.GetLeaderServer()
	member := oldLeader.GetServer().GetMember()
	term := member.Etcd().Server.Term()
	// Keep enough history to force another handoff unless the new term clears it.
	for range 3 {
		member.GetLeadership().AddCampaignTimes()
	}
	const campaignHook = "github.com/tikv/pd/server/leaderLoopCheckAgain"
	re.NoError(failpoint.Enable(campaignHook, fmt.Sprintf(`return("%d")`, oldLeader.GetServerID())))
	t.Cleanup(func() { re.NoError(failpoint.Disable(campaignHook)) })
	var peer *tests.TestServer
	for _, server := range cluster.GetServers() {
		if server != oldLeader {
			peer = server
			break
		}
	}
	re.NoError(oldLeader.MoveEtcdLeader(oldLeader.GetServerID(), peer.GetServerID()))
	testutil.Eventually(re, peer.IsLeader)
	re.NoError(peer.MoveEtcdLeader(peer.GetServerID(), oldLeader.GetServerID()))
	testutil.Eventually(re, func() bool { return member.Etcd().Server.Term() > term })
	re.NoError(failpoint.Disable(campaignHook))
	testutil.Eventually(re, oldLeader.IsLeader)
	re.Equal(1, member.GetLeadership().GetCampaignTimesNum())
}

func TestGrantLeaseFailed(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster, err := tests.NewTestCluster(ctx, 5)
	defer cluster.Destroy()
	re.NoError(err)

	err = cluster.RunInitialServers()
	re.NoError(err)
	re.NotEmpty(cluster.WaitLeader())
	leader := cluster.GetLeader()
	re.NotEmpty(cluster.GetLeader())
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/election/skipGrantLeader", fmt.Sprintf("return(\"%s\")", leader)))

	for range 3 {
		cluster.GetLeaderServer().ResetPDLeader()
		re.NotEmpty(cluster.WaitLeader())
	}
	// PD leader should be different from before because etcd leader changed.
	re.NotEmpty(cluster.GetLeader())
	re.NotEqual(leader, cluster.GetLeader())
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/election/skipGrantLeader"))
}

func TestPDInitializationFailureTransfersEtcdLeader(t *testing.T) {
	for _, tc := range []struct {
		name         string
		members      int
		microservice bool
		expireLease  bool
		commitAt     string
	}{
		{name: "expired-lease", members: 3, expireLease: true},
		{name: "microservice-expired-lease", members: 3, microservice: true, expireLease: true},
		{name: "expired-lease-at-commit", members: 3, expireLease: true, commitAt: "rules"},
		{name: "microservice-expired-lease-at-commit", members: 3, microservice: true, expireLease: true, commitAt: "rules"},
		{name: "keyspace-group-expired-lease-at-commit", members: 3, microservice: true, expireLease: true, commitAt: "keyspace-group"},
		{name: "live-lease-txn-conflict", members: 3, microservice: true, commitAt: "keyspace-group"},
		{name: "single-member-expired-lease", members: 1, expireLease: true},
		{name: "other-initialization-error", members: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			newCluster := tests.NewTestCluster
			if tc.microservice {
				newCluster = tests.NewTestClusterWithKeyspaceGroup
			}
			cluster, err := newCluster(t.Context(), tc.members)
			re.NoError(err)
			t.Cleanup(cluster.Destroy)
			re.NoError(cluster.RunInitialServers())
			oldLeaderName := cluster.WaitLeader()
			re.NotEmpty(oldLeaderName)
			oldLeader := cluster.GetServer(oldLeaderName)
			re.NoError(oldLeader.BootstrapCluster())
			svr := oldLeader.GetServer()
			var previous *pdpb.Timestamp
			if !tc.microservice {
				client := earlyTSOClient(t, oldLeader)
				previous = requestEarlyTSO(t, earlyTSOStream(t, client, ""), oldLeader.GetClusterID())
			}

			// Hold the first new campaign after Keep starts. Renewal failures keep
			// the etcd lease alive while its local deadline expires, as can happen
			// when a slow election finishes before the first renewal response.
			const reloadHook = "github.com/tikv/pd/server/beforeLeaderReloadConfig"
			const renewHook = "github.com/tikv/pd/pkg/election/keepAliveFailed"
			reached, release := make(chan struct{}), make(chan struct{})
			resume := sync.OnceFunc(func() { close(release) })
			var attempts atomic.Int32
			leaseRenewed := make(chan bool, 1)
			re.NoError(failpoint.EnableCall(reloadHook, func(id uint64) {
				if id == oldLeader.GetServerID() {
					attempt := attempts.Add(1)
					if attempt == 1 {
						close(reached)
						<-release
					} else if attempt == 2 && tc.expireLease && tc.members == 1 {
						// Recovery must renew its replacement lease during initialization.
						time.Sleep(time.Duration(svr.GetConfig().LeaderLease+1) * time.Second)
						lease := svr.GetMember().GetLeadership().GetLease()
						leaseRenewed <- lease != nil && !lease.IsExpired()
					}
				}
			}))
			t.Cleanup(func() {
				resume()
				re.NoError(failpoint.Disable(reloadHook))
			})
			oldLeader.ResetPDLeader()
			select {
			case <-reached:
			case <-time.After(30 * time.Second):
				t.Fatal("new campaign did not reach config reload")
			}
			lease := svr.GetMember().GetLeadership().GetLease()
			re.NotNil(lease)
			resumeInitialization := resume
			var commitKey, commitValue string
			if tc.commitAt != "" {
				commitKey = keypath.RulesPathPrefix()
				if tc.commitAt == "keyspace-group" {
					commitKey = keypath.KeyspaceGroupIDPath(0)
				}
				resp, err := svr.GetClient().Get(t.Context(), commitKey, clientv3.WithPrefix())
				re.NoError(err)
				re.NotEmpty(resp.Kvs)
				commitValue = string(resp.Kvs[0].Value)
				_, err = svr.GetClient().Delete(t.Context(), commitKey, clientv3.WithPrefix())
				re.NoError(err)
				const commitHook = "github.com/tikv/pd/pkg/storage/kv/beforeTxnCommit"
				commitReached, commitRelease := make(chan struct{}), make(chan struct{})
				resumeInitialization = sync.OnceFunc(func() { close(commitRelease) })
				var once sync.Once
				re.NoError(failpoint.EnableCall(commitHook, func(ops []clientv3.Op) {
					for _, op := range ops {
						if op.IsPut() && strings.HasPrefix(string(op.KeyBytes()), commitKey) {
							once.Do(func() { close(commitReached) })
							<-commitRelease
							return
						}
					}
				}))
				t.Cleanup(func() { resumeInitialization(); re.NoError(failpoint.Disable(commitHook)) })
				resume()
				select {
				case <-commitReached:
				case <-time.After(30 * time.Second):
					t.Fatal("initialization did not reach metadata commit")
				}
			}
			renewStopped := make(chan error, 1)
			if tc.expireLease {
				re.NoError(failpoint.Enable(renewHook, fmt.Sprintf(`return("leader election@%s")`, oldLeaderName)))
				t.Cleanup(func() { re.NoError(failpoint.Disable(renewHook)) })
				const withdrawnHook = "github.com/tikv/pd/pkg/member/afterMemberLeaderWithdrawn"
				var stopRenew sync.Once
				re.NoError(failpoint.EnableCall(withdrawnHook, func(id uint64) {
					if id == oldLeader.GetServerID() {
						// The old lease is fenced; stop injecting before a new Keep starts.
						stopRenew.Do(func() { renewStopped <- failpoint.Disable(renewHook) })
					}
				}))
				t.Cleanup(func() { re.NoError(failpoint.Disable(withdrawnHook)) })
				testutil.Eventually(re, lease.IsExpired, testutil.WithWaitFor(15*time.Second))
				if tc.commitAt != "" {
					_, err := svr.GetClient().Revoke(t.Context(), lease.GetID())
					re.NoError(err)
				}
			} else if tc.commitAt != "" {
				// Restoring the loaded key conflicts with the pending transaction
				// while the initializing member still owns a valid lease.
				_, err := svr.GetClient().Put(t.Context(), commitKey, commitValue)
				re.NoError(err)
				re.True(svr.GetMember().IsLeaseValid(lease))
			} else {
				const failureHook = "github.com/tikv/pd/server/cluster/raftClusterReturn"
				re.NoError(failpoint.Enable(failureHook, "1*return(true)"))
				t.Cleanup(func() { re.NoError(failpoint.Disable(failureHook)) })
			}
			re.False(svr.IsServing(), "an initializing member must not serve PD requests")
			resumeInitialization()
			if tc.expireLease {
				select {
				case err := <-renewStopped:
					re.NoError(err)
				case <-time.After(30 * time.Second):
					t.Fatal("lease withdrawal did not stop renewal failure injection")
				}
			}
			if tc.expireLease && tc.members == 1 {
				select {
				case renewed := <-leaseRenewed:
					re.True(renewed, "replacement lease must renew during initialization")
				case <-time.After(30 * time.Second):
					t.Fatal("replacement initialization did not report lease renewal")
				}
			}

			// Observe the first recovered leader, so the existing transfer after
			// several failed campaigns cannot hide a retry on the failed member.
			newLeaderName := cluster.WaitLeader()
			re.NotEmpty(newLeaderName)
			if tc.expireLease && tc.members > 1 {
				re.NotEqual(oldLeaderName, newLeaderName)
				re.Equal(int32(1), attempts.Load(), "failed member retried before handing off etcd")
				re.False(svr.IsServing())
			} else {
				re.Equal(oldLeaderName, newLeaderName)
				re.Equal(int32(2), attempts.Load())
			}
			newLeader := cluster.GetServer(newLeaderName)
			re.True(newLeader.GetServer().IsServing())
			re.Equal(newLeader.GetServerID(), newLeader.GetServer().GetMember().GetEtcdLeader())
			re.NotSame(lease, newLeader.GetServer().GetMember().GetLeadership().GetLease())
			re.True(newLeader.GetServer().DirectlyGetRaftCluster().IsRunning())
			if previous != nil {
				client := earlyTSOClient(t, newLeader)
				next := requestEarlyTSO(t, earlyTSOStream(t, client, ""), newLeader.GetClusterID())
				re.Negative(tsoutil.CompareTimestamp(previous, next))
			}
		})
	}
}

func startEtcdLearner(t *testing.T, leader *tests.TestServer) {
	t.Helper()
	re := require.New(t)
	cfg := etcdutil.NewTestEtcdConfig()
	cfg.Dir = t.TempDir()
	cfg.ClusterState = embed.ClusterStateFlagExisting
	leaderCfg := leader.GetServer().GetMember().Etcd().Config()
	cfg.InitialClusterToken = leaderCfg.InitialClusterToken
	cfg.TickMs, cfg.ElectionMs = leaderCfg.TickMs, leaderCfg.ElectionMs
	var added *clientv3.MemberAddResponse
	testutil.Eventually(re, func() bool {
		var err error
		added, err = leader.GetEtcdClient().MemberAddAsLearner(t.Context(), []string{cfg.AdvertisePeerUrls[0].String()})
		return err == nil
	})
	var members []string
	for _, member := range added.Members {
		name := member.Name
		if member.ID == added.Member.ID {
			name = cfg.Name
		}
		for _, peerURL := range member.PeerURLs {
			members = append(members, name+"="+peerURL)
		}
	}
	cfg.InitialCluster = strings.Join(members, ",")
	learner, err := embed.StartEtcd(cfg)
	re.NoError(err)
	t.Cleanup(learner.Close)
	select {
	case <-learner.Server.ReadyNotify():
	case <-time.After(30 * time.Second):
		t.Fatal("learner did not become ready")
	}
	re.True(learner.Server.IsLearner())
	index := leader.GetServer().GetMember().Etcd().Server.CommittedIndex()
	testutil.Eventually(re, func() bool { return learner.Server.AppliedIndex() >= index })
}

func TestResignEtcdLeaderDoesNotTransferSuccessor(t *testing.T) {
	for _, microservice := range []bool{false, true} {
		t.Run(fmt.Sprintf("microservice=%t", microservice), func(t *testing.T) {
			re := require.New(t)
			newCluster := tests.NewTestCluster
			if microservice {
				newCluster = tests.NewTestClusterWithKeyspaceGroup
			}
			cluster, err := newCluster(t.Context(), 3)
			re.NoError(err)
			t.Cleanup(cluster.Destroy)
			re.NoError(cluster.RunInitialServers())
			re.NotEmpty(cluster.WaitLeader())
			oldLeader := cluster.GetLeaderServer()
			re.NoError(oldLeader.BootstrapCluster())
			oldMember := oldLeader.GetServer().GetMember()

			// Pause after choosing a target so another peer can finish taking
			// over before the old leader submits its pending resignation.
			const transferHook = "github.com/tikv/pd/pkg/member/beforeResignEtcdLeader"
			selected := make(chan uint64, 1)
			release := make(chan struct{})
			resume := sync.OnceFunc(func() { close(release) })
			re.NoError(failpoint.EnableCall(transferHook, func(from, to uint64) {
				if from == oldLeader.GetServerID() {
					selected <- to
					<-release
				}
			}))
			t.Cleanup(func() {
				resume()
				re.NoError(failpoint.Disable(transferHook))
			})
			result := make(chan error, 1)
			go func() {
				result <- oldMember.ResignEtcdLeader(t.Context(), oldLeader.GetConfig().Name, "")
			}()
			var targetID uint64
			select {
			case targetID = <-selected:
			case <-time.After(30 * time.Second):
				t.Fatal("resignation did not select a target")
			}
			var successor *tests.TestServer
			for _, server := range cluster.GetServers() {
				if id := server.GetServerID(); id != oldLeader.GetServerID() && id != targetID {
					successor = server
				}
			}
			re.NotNil(successor)
			re.NoError(oldLeader.MoveEtcdLeader(oldLeader.GetServerID(), successor.GetServerID()))
			testutil.Eventually(re, successor.IsLeader)
			testutil.Eventually(re, func() bool {
				return oldMember.GetEtcdLeader() == successor.GetServerID()
			})
			lease := successor.GetServer().GetMember().GetLeadership().GetLease()
			resume()
			select {
			case err := <-result:
				re.ErrorIs(err, errs.ErrNotLeader)
			case <-time.After(10 * time.Second):
				t.Fatal("obsolete resignation did not return")
			}
			// Cover the transfer timeout, including asynchronous Raft processing.
			re.Never(func() bool {
				return !successor.IsLeader() || oldMember.GetEtcdLeader() != successor.GetServerID()
			}, 5*time.Second, 10*time.Millisecond)
			re.Same(lease, successor.GetServer().GetMember().GetLeadership().GetLease())
			const staleLeaderHook = "github.com/tikv/pd/pkg/member/staleEtcdLeaderView"
			re.NoError(failpoint.Enable(staleLeaderHook, fmt.Sprintf(`return("%s")`, oldLeader.GetConfig().Name)))
			t.Cleanup(func() { re.NoError(failpoint.Disable(staleLeaderHook)) })
			re.Equal(oldLeader.GetServerID(), oldMember.GetEtcdLeader())
			re.ErrorIs(oldMember.ResignEtcdLeader(t.Context(), oldLeader.GetConfig().Name, ""), errs.ErrNotLeader)
		})
	}
}

func TestGetLeader(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster, err := tests.NewTestCluster(ctx, 1)
	re.NoError(err)
	defer cluster.Destroy()

	wg := &sync.WaitGroup{}
	wg.Add(1)
	done := make(chan bool)

	err = cluster.RunInitialServers()
	re.NoError(err)

	leader := cluster.WaitLeader()
	re.NotEmpty(leader)
	leaderServer := cluster.GetLeaderServer()
	re.NotNil(leaderServer)

	// Send requests after server has started.
	requestDone := make(chan struct{})
	go sendRequest(re, wg, done, requestDone, leaderServer.GetAddr())
	defer func() { close(done); wg.Wait() }()
	select {
	case <-requestDone:
	case <-time.After(5 * time.Second):
		t.Fatal("leader request did not complete")
	}

	re.NotNil(leaderServer.GetLeader())
}

func sendRequest(re *require.Assertions, wg *sync.WaitGroup, done <-chan bool, requestDone chan struct{}, addr string) {
	defer wg.Done()
	notifyRequestDone := sync.OnceFunc(func() { close(requestDone) })

	req := &pdpb.AllocIDRequest{Header: testutil.NewRequestHeader(0)}

	for {
		select {
		case <-done:
			return
		default:
			// We don't need to check the response and error,
			// just make sure the server will not panic.
			grpcPDClient, conn := testutil.MustNewGrpcClient(re, addr)
			if grpcPDClient != nil {
				_, _ = grpcPDClient.AllocID(context.Background(), req)
			}
			if conn != nil {
				conn.Close()
			}
		}
		notifyRequestDone()
		time.Sleep(10 * time.Millisecond)
	}
}

func TestElectionClientStaysOnLocalMember(t *testing.T) {
	re := require.New(t)
	// Speed up endpoint discovery.
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/utils/etcdutil/fastTick", "return(true)"))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/utils/etcdutil/fastTick"))
	}()

	ctx := t.Context()
	cluster, err := tests.NewTestCluster(ctx, 3)
	re.NoError(err)
	defer cluster.Destroy()
	re.NoError(cluster.RunInitialServers())
	re.NotEmpty(cluster.WaitLeader())

	for name, svr := range cluster.GetServers() {
		s := svr.GetServer()
		localURLs := strings.Split(s.GetConfig().AdvertiseClientUrls, ",")
		// Confirm discovery is active before checking the election client.
		testutil.Eventually(re, func() bool {
			return len(s.GetClient().Endpoints()) > len(localURLs)
		})
		re.Equal(localURLs, s.GetMember().Client().Endpoints(), name)
	}
}

func TestPDLeaderStepsDownWhenLeaseIsLostWithStaleEtcdLeaderView(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster, err := tests.NewTestCluster(ctx, 3)
	re.NoError(err)
	defer cluster.Destroy()
	re.NoError(cluster.RunInitialServers())

	oldLeaderName := cluster.WaitLeader()
	re.NotEmpty(oldLeaderName)
	oldLeaderServer := cluster.GetServer(oldLeaderName)
	oldLeader := oldLeaderServer.GetServer()
	var newEtcdLeaderServer *tests.TestServer
	for name, svr := range cluster.GetServers() {
		if name != oldLeaderName {
			newEtcdLeaderServer = svr
			break
		}
	}
	re.NotNil(newEtcdLeaderServer)

	// Keep the colocation check stale so lease loss is the only step-down signal.
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/member/staleEtcdLeaderView",
		fmt.Sprintf("return(\"%s\")", oldLeaderName)))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/member/staleEtcdLeaderView"))
	}()
	re.Equal(oldLeader.GetMember().ID(), oldLeader.GetMember().GetEtcdLeader())

	// Move etcd leadership while the old member still observes itself as leader.
	testutil.Eventually(re, func() bool {
		return oldLeaderServer.MoveEtcdLeader(oldLeaderServer.GetServerID(), newEtcdLeaderServer.GetServerID()) == nil
	})

	// Negative control: a stale view alone must not end a term with a valid lease.
	re.Never(func() bool {
		return !oldLeader.IsServing() || cluster.GetLeader() != oldLeaderName
	}, 2*time.Second, 10*time.Millisecond)
	re.True(oldLeader.IsServing())
	re.Equal(oldLeaderName, cluster.GetLeader())

	lease := oldLeader.GetMember().GetLeadership().GetLease()
	re.NotNil(lease)
	leaseID := lease.GetID()
	re.NotEqual(clientv3.NoLease, leaseID)
	_, err = newEtcdLeaderServer.GetServer().GetClient().Revoke(ctx, leaseID)
	re.NoError(err)

	testutil.Eventually(re, func() bool {
		return !oldLeader.IsServing() && oldLeader.GetRaftCluster() == nil
	}, testutil.WithWaitFor(30*time.Second))
	re.NotEqual(oldLeaderName, waitLeaderChange(re, cluster, oldLeaderName))
}

func TestPDLeaderStepsDownWhenRenewalsFail(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster, err := tests.NewTestCluster(ctx, 3)
	re.NoError(err)
	defer cluster.Destroy()
	re.NoError(cluster.RunInitialServers())

	oldLeaderName := cluster.WaitLeader()
	re.NotEmpty(oldLeaderName)
	oldLeaderServer := cluster.GetServer(oldLeaderName)
	oldLeader := oldLeaderServer.GetServer()

	// Disable the colocation signal.
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/member/staleEtcdLeaderView",
		fmt.Sprintf("return(\"%s\")", oldLeaderName)))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/member/staleEtcdLeaderView"))
	}()
	re.True(oldLeader.IsServing())

	// Keep the etcd lease alive while only the old leader observes renewal failures.
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/election/keepAliveFailed",
		fmt.Sprintf("return(\"leader election@%s\")", oldLeaderName)))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/election/keepAliveFailed"))
	}()

	testutil.Eventually(re, func() bool {
		return !oldLeader.IsServing()
	}, testutil.WithWaitFor(30*time.Second))
	re.NotEqual(oldLeaderName, waitLeaderChange(re, cluster, oldLeaderName))
}

func pauseLeaseClose(t *testing.T, lease *election.Lease) (wait, resume func()) {
	t.Helper()
	const hook = "github.com/tikv/pd/pkg/election/beforeRevokeLease"
	reached := make(chan struct{})
	release := make(chan struct{})
	require.NoError(t, failpoint.EnableCall(hook, func(closingLease *election.Lease) {
		if closingLease == lease {
			close(reached)
			<-release
		}
	}))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable(hook)) })
	return func() {
		t.Helper()
		select {
		case <-reached:
		case <-time.After(30 * time.Second):
			t.Fatal("lease cleanup did not reach the revoke checkpoint")
		}
	}, sync.OnceFunc(func() { close(release) })
}

// TestPDLeaderClearsIdentityBeforeBlockingCleanup asserts the ordering inside the
// step-down path: the in-memory leader identity is dropped before anything that
// can block for an unbounded time.
//
// Two paths report leadership without consulting IsServing - GetMembers reads
// GetLeader directly, and the v1 redirector handles a request locally when the
// cached leader name is its own - so a member whose cleanup never finishes would
// otherwise keep answering as the leader for as long as a storage stall lasts.
func TestPDLeaderClearsIdentityBeforeBlockingCleanup(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	// One member is enough: everything asserted below is this member's own
	// in-memory state, and no peer has to take over for the assertions to mean
	// what they say.
	cluster, err := tests.NewTestCluster(ctx, 1)
	re.NoError(err)
	defer cluster.Destroy()
	re.NoError(cluster.RunInitialServers())

	leaderName := cluster.WaitLeader()
	re.NotEmpty(leaderName)
	leaderServer := cluster.GetServer(leaderName).GetServer()
	re.True(leaderServer.IsServing())

	// Pin the cleanup checkpoint to the term being given up.
	oldLease := leaderServer.GetMember().GetLeadership().GetLease()
	re.NotNil(oldLease)
	oldLeaseID := oldLease.GetID()
	re.NotEqual(clientv3.NoLease, oldLeaseID)

	waitClose, resumeClose := pauseLeaseClose(t, oldLease)
	// Release the checkpoint before the deferred cluster shutdown waits for it.
	defer resumeClose()
	// Fail renewals so the local deadline is what ends the term.
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/election/keepAliveFailed",
		fmt.Sprintf("return(\"leader election@%s\")", leaderName)))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/election/keepAliveFailed"))
	}()

	// Observe the actual cleanup checkpoint: leaderValue is cleared before
	// Close and cannot be used as a marker that cleanup is still blocked.
	waitClose()
	m := leaderServer.GetMember()
	re.Nil(m.GetLeader())
	re.Empty(m.GetLeadership().GetLeaderValue())
	re.False(m.GetLeadership().Check())
	re.Nil(m.GetLeadership().GetLease())
}

// TestPDLeaderResignsBeforeLoggingStepDown covers the other half of the same
// ordering, the one inside campaignLeader: the leadership is given up before the
// line explaining why it was given up is written.
//
// The two are separate because they can be reversed separately. Member.Resign
// puts the in-memory stores ahead of the lease teardown; campaignLeader puts the
// whole resign ahead of its own log call. Logging is not obviously blocking, but
// it writes to a file that can share a volume with the data directory, and on a
// stalled volume it does not return - which is exactly when the member must not
// still be answering as the leader.
func TestPDLeaderResignsBeforeLoggingStepDown(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster, err := tests.NewTestCluster(ctx, 1)
	re.NoError(err)
	defer cluster.Destroy()
	re.NoError(cluster.RunInitialServers())

	leaderName := cluster.WaitLeader()
	re.NotEmpty(leaderName)
	leaderServer := cluster.GetServer(leaderName).GetServer()
	re.True(leaderServer.IsServing())

	oldLease := leaderServer.GetMember().GetLeadership().GetLease()
	re.NotNil(oldLease)
	oldLeaseID := oldLease.GetID()
	re.NotEqual(clientv3.NoLease, oldLeaseID)

	// Capture the log after the cluster is up, so that this replacement is the
	// one that sticks. The test helper restores the previous global logger,
	// closes the file, and removes its temporary directory during cleanup.
	fname := testutil.InitTempFileLogger(t, "info")

	// Hold the step-down open until the identity and log assertions complete.
	waitClose, resumeClose := pauseLeaseClose(t, oldLease)
	defer resumeClose()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/election/keepAliveFailed",
		fmt.Sprintf("return(\"leader election@%s\")", leaderName)))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/election/keepAliveFailed"))
	}()

	const stepDownMsg = "no longer a leader because lease has expired"

	waitClose()
	m := leaderServer.GetMember()
	re.Nil(m.GetLeader())
	re.Empty(m.GetLeadership().GetLeaderValue())
	re.False(m.GetLeadership().Check())
	re.Nil(m.GetLeadership().GetLease())

	// The identity is gone, and the reason has not been written yet. Reverse the
	// two in campaignLeader and the line is already there by the time the resign
	// it precedes has cleared the leader.
	content, err := os.ReadFile(fname)
	re.NoError(err)
	re.NotContains(string(content), stepDownMsg)

	// And the line does arrive once the blocked close finishes. This is what
	// keeps the assertion above from passing merely because nothing was ever
	// captured.
	resumeClose()
	testutil.Eventually(re, func() bool {
		content, err := os.ReadFile(fname)
		re.NoError(err)
		return strings.Contains(string(content), stepDownMsg)
	}, testutil.WithWaitFor(30*time.Second))
}

// TestPDLeaderPublishesIdentityLastOnStepUp covers the step-up side of the same
// ordering: the identity is published only once nothing between it and the
// watchdog loop can block. The ready-to-serve log is a synchronous file write;
// were the promotion to come first, a member blocked on that write would keep
// reporting itself as the leader after its lease expired, with no step-down
// path running yet. blockReadyToServe stands in for the blocked write.
func TestPDLeaderPublishesIdentityLastOnStepUp(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster, err := tests.NewTestCluster(ctx, 1)
	re.NoError(err)
	defer cluster.Destroy()
	re.NoError(cluster.RunInitialServers())

	leaderName := cluster.WaitLeader()
	re.NotEmpty(leaderName)
	svr := cluster.GetServer(leaderName).GetServer()
	memberID := svr.GetMember().ID()

	// The lease of the current term; the assertion below is about the term
	// after this one.
	oldLease := svr.GetMember().GetLeadership().GetLease()
	re.NotNil(oldLease)
	oldLeaseID := oldLease.GetID()
	re.NotEqual(clientv3.NoLease, oldLeaseID)

	re.NoError(failpoint.Enable("github.com/tikv/pd/server/blockReadyToServe",
		fmt.Sprintf("return(\"%d\")", memberID)))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/server/blockReadyToServe"))
	}()
	// Failing renewals does two things: it ends the current term through the
	// step-down path, which starts the campaign that blocks on the failpoint
	// above, and it then expires the lease of that blocked campaign.
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/election/keepAliveFailed",
		fmt.Sprintf("return(\"leader election@%s\")", leaderName)))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/election/keepAliveFailed"))
	}()

	// A fresh, granted lease that already reads as expired, with the leader
	// value in place, is a campaign that won and is now stuck ahead of its
	// watchdog loop - the loop that would notice the expiry does not exist
	// until the blocked write returns.
	testutil.Eventually(re, func() bool {
		m := svr.GetMember()
		l := m.GetLeadership().GetLease()
		return l != nil && l.GetID() != oldLeaseID && l.GetID() != clientv3.NoLease &&
			m.GetLeadership().GetLeaderValue() != "" &&
			!m.GetLeadership().Check()
	}, testutil.WithWaitFor(30*time.Second))

	// At that instant the identity must not have been published yet. With the
	// promotion moved back ahead of the blocked write, this returns the member.
	re.Nil(svr.GetMember().GetLeader())
}

// TestTSOAllocatorResignsBeforeBlockingReset pins the ordering inside
// resetAllocatorLocked: the resign, whose first action is the in-memory
// identity store, runs before resetTimestamp, whose synchronous log can block
// on a stalled volume. With the two reversed, the reset line is already on
// disk by the time the resign has cleared the leader.
func TestTSOAllocatorResignsBeforeBlockingReset(t *testing.T) {
	for _, early := range []bool{false, true} {
		name := "PD ready"
		if early {
			name = "PD initialization paused"
		}
		t.Run(name, func(t *testing.T) {
			re := require.New(t)
			ctx := t.Context()
			cluster, err := tests.NewTestCluster(ctx, 1)
			re.NoError(err)
			t.Cleanup(cluster.Destroy)
			re.NoError(cluster.RunInitialServers())

			leaderName := cluster.WaitLeader()
			re.NotEmpty(leaderName)
			leader := cluster.GetServer(leaderName)
			svr := leader.GetServer()
			resumeInitialization := func() {}
			if early {
				wait, resume := pauseAfterTSOInitialization(t, leader)
				resumeInitialization = resume
				leader.ResetPDLeader()
				wait()
				re.False(svr.IsServing())
			}
			client := earlyTSOClient(t, leader)
			stream := earlyTSOStream(t, client, "")
			previous := requestEarlyTSO(t, stream, leader.GetClusterID())

			pdLease := svr.GetMember().GetLeadership().GetLease()
			oldLease := svr.GetTSOAllocator().GetMember().GetLeadership().GetLease()
			re.NotNil(oldLease)
			re.NotEqual(clientv3.NoLease, oldLease.GetID())

			// Capture the log the same way TestPDLeaderResignsBeforeLoggingStepDown
			// does, and for the same reasons.
			fname := testutil.InitTempFileLogger(t, "info")
			// Hold re-election at the existing transfer-affinity guard until the
			// withdrawn timestamp state and blocked cleanup have been inspected.
			expectedKey := keypath.ExpectedPrimaryPath(&keypath.MsParam{ServiceName: mcs.TSOServiceName})
			_, err = svr.GetClient().Put(ctx, expectedKey, "unavailable-primary")
			re.NoError(err)
			t.Cleanup(func() {
				cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				_, err := svr.GetClient().Delete(cleanupCtx, expectedKey)
				re.NoError(err)
			})

			const resetMsg = "reset the timestamp in memory"

			// Hold the resign open inside Lease.Close, so that there is a window in
			// which it has started but not finished.
			waitClose, resumeClose := pauseLeaseClose(t, oldLease)
			defer resumeClose()
			// Fail the periodic TSO update while the lease is still valid: that hands
			// the step-down to the allocator rather than to the campaign loop, which is
			// the path under test.
			re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/tso/failedToUpdateTimestamp", `return(true)`))
			defer func() {
				re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/tso/failedToUpdateTimestamp"))
			}()

			// The allocator's resign has started - the leader and the published lease
			// are gone while cleanup of the captured old lease is still blocked.
			waitClose()
			m := svr.GetTSOAllocator().GetMember()
			re.Empty(m.GetServingUrls())
			re.False(m.GetLeadership().Check())
			re.Nil(m.GetLeadership().GetLease())
			re.True(svr.GetTSOAllocator().IsInitialize())
			requireEarlyTSORejected(t, stream, leader.GetClusterID())

			// And the reset has not logged yet: the identity cleared first. With the
			// resign after resetTimestamp, the line is already here.
			content, err := os.ReadFile(fname)
			re.NoError(err)
			re.NotContains(string(content), resetMsg)
			// Let the withdrawn initialization finish. Recovery below must use a
			// new lease after the allocator reset completes.
			resumeInitialization()

			// The line does arrive once the blocked close returns, which is what keeps
			// the assertion above from passing merely because nothing was captured.
			resumeClose()
			testutil.Eventually(re, func() bool {
				content, err := os.ReadFile(fname)
				re.NoError(err)
				return strings.Contains(string(content), resetMsg)
			}, testutil.WithWaitFor(30*time.Second))
			testutil.Eventually(re, func() bool { return !svr.GetTSOAllocator().IsInitialize() })
			re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/tso/failedToUpdateTimestamp"))
			_, err = svr.GetClient().Delete(ctx, expectedKey)
			re.NoError(err)
			testutil.Eventually(re, func() bool {
				lease := m.GetLeadership().GetLease()
				return lease != nil && lease != oldLease && m.IsServing() && svr.IsServing()
			})
			re.Same(pdLease, svr.GetMember().GetLeadership().GetLease())
			next := requestEarlyTSO(t, earlyTSOStream(t, client, ""), leader.GetClusterID())
			re.Negative(tsoutil.CompareTimestamp(previous, next))
		})
	}
}

// TestPDLeaderRejectsPromotionAfterWithdrawal covers the interval before Resign
// detaches the lease: the lease is still live, but its member identity is gone.
func TestPDLeaderRejectsPromotionAfterWithdrawal(t *testing.T) {
	re := require.New(t)
	cluster := newEarlyTSOCluster(t, 1)
	leader := cluster.GetLeaderServer()
	svr := leader.GetServer()
	client := earlyTSOClient(t, leader)
	previous := requestEarlyTSO(t, earlyTSOStream(t, client, ""), leader.GetClusterID())

	const promotionHook = "github.com/tikv/pd/server/beforePDLeaderPromoted"
	reachedPromotion := make(chan struct{})
	releasePromotion := make(chan struct{})
	resumePromotion := sync.OnceFunc(func() { close(releasePromotion) })
	t.Cleanup(resumePromotion)
	re.NoError(failpoint.EnableCall(promotionHook, func(id uint64) {
		if id == leader.GetServerID() {
			close(reachedPromotion)
			<-releasePromotion
		}
	}))
	t.Cleanup(func() { re.NoError(failpoint.Disable(promotionHook)) })
	leader.ResetPDLeader()
	select {
	case <-reachedPromotion:
	case <-time.After(30 * time.Second):
		t.Fatal("PD initialization did not reach promotion")
	}
	oldLease := svr.GetMember().GetLeadership().GetLease()
	re.NotNil(oldLease)
	re.False(svr.IsServing())
	testutil.Eventually(re, svr.GetTSOAllocator().GetMember().IsServing)
	stream := earlyTSOStream(t, client, "")
	requestEarlyTSO(t, stream, leader.GetClusterID())

	const withdrawalHook = "github.com/tikv/pd/pkg/member/afterMemberLeaderWithdrawn"
	withdrawn := make(chan struct{})
	releaseWithdrawal := make(chan struct{})
	resumeWithdrawal := sync.OnceFunc(func() { close(releaseWithdrawal) })
	t.Cleanup(resumeWithdrawal)
	var withdrawnOnce sync.Once
	re.NoError(failpoint.EnableCall(withdrawalHook, func(id uint64) {
		if id == leader.GetServerID() {
			withdrawnOnce.Do(func() { close(withdrawn) })
			<-releaseWithdrawal
		}
	}))
	t.Cleanup(func() { re.NoError(failpoint.Disable(withdrawalHook)) })
	// Withdrawal must cancel cluster work even while lease revocation and
	// final PD promotion are blocked independently.
	const serviceCheckHook = "github.com/tikv/pd/server/cluster/afterServiceCheckJobCanceled"
	serviceCanceled := make(chan struct{})
	var serviceCanceledOnce sync.Once
	re.NoError(failpoint.EnableCall(serviceCheckHook, func(id uint64) {
		if id == leader.GetServerID() {
			serviceCanceledOnce.Do(func() { close(serviceCanceled) })
		}
	}))
	t.Cleanup(func() { re.NoError(failpoint.Disable(serviceCheckHook)) })
	go svr.GetMember().Resign()
	select {
	case <-withdrawn:
	case <-time.After(30 * time.Second):
		t.Fatal("PD member did not withdraw leadership")
	}
	m := svr.GetMember()
	re.Nil(m.GetLeader())
	re.Same(oldLease, m.GetLeadership().GetLease())
	re.True(m.GetLeadership().Check())

	select {
	case <-serviceCanceled:
	case <-time.After(30 * time.Second):
		t.Fatal("service check job was not canceled during leadership withdrawal")
	}
	re.Same(oldLease, m.GetLeadership().GetLease())
	re.True(m.GetLeadership().Check())
	members, err := client.GetMembers(t.Context(), &pdpb.GetMembersRequest{})
	re.NoError(err)
	re.Nil(members.GetLeader())
	requireEarlyTSORejected(t, earlyTSOStream(t, client, ""), leader.GetClusterID())

	attempted := make(chan bool, 1)
	const attemptHook = "github.com/tikv/pd/server/afterPDLeaderPromotionAttempt"
	re.NoError(failpoint.EnableCall(attemptHook, func(id uint64, promoted bool) {
		if id == leader.GetServerID() {
			attempted <- promoted
		}
	}))
	t.Cleanup(func() { re.NoError(failpoint.Disable(attemptHook)) })
	resumePromotion()
	select {
	case promoted := <-attempted:
		re.False(promoted)
	case <-time.After(30 * time.Second):
		t.Fatal("promotion waited for blocked lease revocation")
	}
	re.Nil(m.GetLeader())
	re.False(svr.IsServing())
	members, err = client.GetMembers(t.Context(), &pdpb.GetMembersRequest{})
	re.NoError(err)
	re.Nil(members.GetLeader())
	requireEarlyTSORejected(t, stream, leader.GetClusterID())

	re.NoError(failpoint.Disable(promotionHook))
	re.NoError(failpoint.Disable(attemptHook))
	resumeWithdrawal()
	testutil.Eventually(re, func() bool {
		lease := m.GetLeadership().GetLease()
		return lease != nil && lease != oldLease && svr.IsServing() && svr.GetTSOAllocator().GetMember().IsServing()
	})
	next := requestEarlyTSO(t, earlyTSOStream(t, client, ""), leader.GetClusterID())
	re.Negative(tsoutil.CompareTimestamp(previous, next))
}
