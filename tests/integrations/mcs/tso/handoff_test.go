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

package tso

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/kvproto/pkg/tsopb"

	"github.com/tikv/pd/pkg/mcs/discovery"
	mcs "github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/tso/handoff"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/utils/tsoutil"
	"github.com/tikv/pd/server/config"
	"github.com/tikv/pd/tests"
)

func TestSafeTSOHandoffRoundTrip(t *testing.T) {
	re := require.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	cluster, err := tests.NewTestClusterWithKeyspaceGroup(ctx, 3, func(cfg *config.Config, _ string) {
		cfg.Microservice.EnableTSODynamicSwitching = true
	})
	re.NoError(err)
	defer cluster.Destroy()
	re.NoError(cluster.RunInitialServers())
	leaderName := cluster.WaitLeader()
	leader := cluster.GetServer(leaderName)
	re.NoError(leader.BootstrapCluster())
	s := leader.GetServer()
	testutil.Eventually(re, s.GetTSOAllocator().IsInitialize)
	term, ok := s.GetMember().GetLeadership().CaptureTerm()
	re.True(ok)

	request := func(target handoff.Provider, expectedStatus int) {
		t.Helper()
		body, err := json.Marshal(map[string]handoff.Provider{"target": target})
		re.NoError(err)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, leader.GetAddr()+handoff.PDPath, bytes.NewReader(body))
		re.NoError(err)
		req.Header.Set("Content-Type", "application/json")
		resp, err := s.GetHTTPClient().Do(req)
		re.NoError(err)
		defer resp.Body.Close()
		re.Equal(expectedStatus, resp.StatusCode)
	}
	request(handoff.Embedded, http.StatusAccepted)
	testutil.Eventually(re, func() bool {
		return s.GetTSOAllocator().HandoffToken() != nil
	})
	capability, err := s.GetTSOHandoffCapability(ctx)
	re.NoError(err)
	initialRevision := capability.State.Revision

	// An old or unresponsive service must refuse the operation without stopping
	// the current allocator or changing durable intent.
	oldNode := httptest.NewServer(http.NotFoundHandler())
	defer oldNode.Close()
	entry := &discovery.ServiceRegistryEntry{ServiceAddr: oldNode.URL}
	value, err := entry.Serialize()
	re.NoError(err)
	registryKey := keypath.RegistryPath(mcs.TSOServiceName, oldNode.URL)
	_, err = s.GetClient().Put(ctx, registryKey, value)
	re.NoError(err)
	request(handoff.Independent, http.StatusConflict)
	capability, err = s.GetTSOHandoffCapability(ctx)
	re.NoError(err)
	re.Equal(initialRevision, capability.State.Revision)
	_, err = s.GetTSOAllocator().GenerateTSO(ctx, 1)
	re.NoError(err)
	_, err = s.GetClient().Delete(ctx, registryKey)
	re.NoError(err)

	tsoCluster, err := tests.NewTestTSOCluster(ctx, 2, leader.GetAddr())
	re.NoError(err)
	defer tsoCluster.Destroy()
	testutil.Eventually(re, func() bool {
		for _, server := range tsoCluster.GetServers() {
			capability, err := server.GetTSOHandoffCapability(ctx)
			if err != nil || !capability.Prepared {
				return false
			}
		}
		return true
	})
	for _, server := range tsoCluster.GetServers() {
		allocator, err := server.GetTSOAllocator(0)
		re.NoError(err)
		re.False(allocator.IsInitialize())
	}

	dial := func(address string) *grpc.ClientConn {
		t.Helper()
		conn, err := grpc.NewClient(strings.TrimPrefix(address, "http://"), grpc.WithTransportCredentials(insecure.NewCredentials()))
		re.NoError(err)
		t.Cleanup(func() { _ = conn.Close() })
		return conn
	}
	pdStream, err := pdpb.NewPDClient(dial(leader.GetAddr())).Tso(ctx)
	re.NoError(err)
	var tsoAddress string
	for address := range tsoCluster.GetServers() {
		tsoAddress = address
		break
	}
	tsoStream, err := tsopb.NewTSOClient(dial(tsoAddress)).Tso(ctx)
	re.NoError(err)
	getPD := func() (uint64, error) {
		if err := pdStream.Send(&pdpb.TsoRequest{Header: &pdpb.RequestHeader{ClusterId: keypath.ClusterID()}, Count: 1}); err != nil {
			return 0, err
		}
		resp, err := pdStream.Recv()
		return tsoutil.GenerateTS(resp.GetTimestamp()), err
	}
	getTSO := func() (uint64, error) {
		if err := tsoStream.Send(&tsopb.TsoRequest{Header: &tsopb.RequestHeader{ClusterId: keypath.ClusterID()}, Count: 1}); err != nil {
			return 0, err
		}
		resp, err := tsoStream.Recv()
		return tsoutil.GenerateTS(resp.GetTimestamp()), err
	}
	last, err := getPD()
	re.NoError(err)
	for _, target := range []handoff.Provider{handoff.Independent, handoff.Embedded} {
		entered, release := make(chan struct{}), make(chan struct{})
		var enteredOnce, releaseOnce sync.Once
		releaseTarget := func() { releaseOnce.Do(func() { close(release) }) }
		const hook = "github.com/tikv/pd/pkg/tso/handoff/beforeReserveWindowCommit"
		re.NoError(failpoint.EnableCall(hook, func() {
			enteredOnce.Do(func() { close(entered) })
			select {
			case <-release:
			case <-ctx.Done():
			}
		}))
		t.Cleanup(func() { releaseTarget(); _ = failpoint.Disable(hook) })
		oldEntered, oldRelease := make(chan struct{}), make(chan struct{})
		var oldEnteredOnce, oldReleaseOnce sync.Once
		releaseSource := func() { oldReleaseOnce.Do(func() { close(oldRelease) }) }
		const sourceHook = "github.com/tikv/pd/pkg/tso/afterGenerateTSOServingCheck"
		re.NoError(failpoint.EnableCall(sourceHook, func() {
			oldEnteredOnce.Do(func() { close(oldEntered) })
			select {
			case <-oldRelease:
			case <-ctx.Done():
			}
		}))
		t.Cleanup(func() { releaseSource(); _ = failpoint.Disable(sourceHook) })
		result := make(chan struct {
			ts  uint64
			err error
		}, 1)
		go func() {
			get := getPD
			if target == handoff.Embedded {
				get = getTSO
			}
			ts, err := get()
			result <- struct {
				ts  uint64
				err error
			}{ts, err}
		}()
		select {
		case <-oldEntered:
		case <-ctx.Done():
			t.Fatal("source allocation did not start")
		}
		request(target, http.StatusAccepted)
		testutil.Eventually(re, func() bool {
			state, err := handoff.NewStore(s.GetClient()).Load(ctx)
			return err == nil && state != nil && state.Phase == handoff.Draining
		})
		select {
		case <-entered:
			t.Fatal("target initialized before the source allocation drained")
		case <-time.After(50 * time.Millisecond):
		}
		releaseSource()
		re.NoError(failpoint.Disable(sourceHook))
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("target did not start initialization")
		}
		select {
		case <-result:
			t.Fatal("request completed before target initialization")
		case <-time.After(50 * time.Millisecond):
		}
		releaseTarget()
		select {
		case received := <-result:
			re.NoError(received.err)
			re.Greater(received.ts, last)
			last = received.ts
		case <-ctx.Done():
			t.Fatal("queued request did not complete")
		}
		re.NoError(failpoint.Disable(hook))
		capability, err := s.GetTSOHandoffCapability(ctx)
		re.NoError(err)
		re.Equal(handoff.Active, capability.State.Phase)
		re.Equal(target, capability.State.Owner)
		// Keep both original streams open through both directions.
		for _, get := range []func() (uint64, error){getTSO, getPD} {
			next, err := get()
			re.NoError(err)
			re.Greater(next, last)
			last = next
		}
		re.Equal(leaderName, cluster.WaitLeader())
		currentTerm, ok := s.GetMember().GetLeadership().CaptureTerm()
		re.True(ok)
		re.Equal(term.LeaseID(), currentTerm.LeaseID())
		re.True(s.IsKeyspaceGroupEnabled())
		if target == handoff.Independent {
			oldPrimary := tsoCluster.WaitForDefaultPrimaryServing(re)
			oldAllocator, err := oldPrimary.GetTSOAllocator(0)
			re.NoError(err)
			oldTerm, ok := oldAllocator.GetMember().GetLeadership().CaptureTerm()
			re.True(ok)
			oldAllocator.GetMember().Resign()
			testutil.Eventually(re, func() bool {
				state, err := handoff.NewStore(s.GetClient()).Load(ctx)
				return err == nil && state != nil && state.Phase == handoff.Active &&
					state.Owner == handoff.Independent && state.Lease.ID != oldTerm.LeaseID()
			})
			re.False(s.GetTSOAllocator().IsInitialize())
		}
	}
}

func TestSafeTSOHandoffAdoptsIndependentAndRecovers(t *testing.T) {
	re := require.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	cluster, err := tests.NewTestClusterWithKeyspaceGroup(ctx, 1, func(cfg *config.Config, _ string) {
		cfg.Microservice.EnableTSODynamicSwitching = false
	})
	re.NoError(err)
	defer cluster.Destroy()
	re.NoError(cluster.RunInitialServers())
	leader := cluster.GetServer(cluster.WaitLeader())
	re.NoError(leader.BootstrapCluster())
	s := leader.GetServer()
	tsoCluster, err := tests.NewTestTSOCluster(ctx, 1, leader.GetAddr())
	re.NoError(err)
	defer func() { tsoCluster.Destroy() }()
	primary := tsoCluster.WaitForDefaultPrimaryServing(re)
	allocator, err := primary.GetTSOAllocator(0)
	re.NoError(err)
	before, err := allocator.GenerateTSO(ctx, 1)
	re.NoError(err)
	term, ok := allocator.GetMember().GetLeadership().CaptureTerm()
	re.True(ok)
	state, err := s.RequestTSOHandoff(ctx, handoff.Independent)
	re.NoError(err)
	re.Equal(term.LeaseID(), state.Lease.ID)
	testutil.Eventually(re, func() bool { return allocator.HandoffToken() != nil })
	after, err := allocator.GenerateTSO(ctx, 1)
	re.NoError(err)
	re.Greater(tsoutil.GenerateTS(&after), tsoutil.GenerateTS(&before))
	re.False(s.GetTSOAllocator().IsInitialize())

	// Losing registration is not evidence that the issuer stopped.
	entries, err := discovery.GetMSMembers(mcs.TSOServiceName, s.GetClient())
	re.NoError(err)
	re.Len(entries, 1)
	registryKey := keypath.RegistryPath(mcs.TSOServiceName, entries[0].ServiceAddr)
	registration, err := s.GetClient().Get(ctx, registryKey)
	re.NoError(err)
	re.Len(registration.Kvs, 1)
	_, err = s.GetClient().Delete(ctx, registryKey)
	re.NoError(err)
	time.Sleep(300 * time.Millisecond)
	state, err = handoff.NewStore(s.GetClient()).Load(ctx)
	re.NoError(err)
	re.Equal(handoff.Active, state.Phase)
	re.Equal(handoff.Independent, state.Owner)
	re.False(s.GetTSOAllocator().IsInitialize())
	_, err = allocator.GenerateTSO(ctx, 1)
	re.NoError(err)

	// An actual source loss takes the lease-expiration path and retains intent.
	tsoCluster.Destroy()
	testutil.Eventually(re, s.GetTSOAllocator().IsInitialize)
	state, err = handoff.NewStore(s.GetClient()).Load(ctx)
	re.NoError(err)
	re.Equal(handoff.Embedded, state.Owner)
	re.Equal(handoff.Independent, state.Desired)
	fallbackTS, err := s.GetTSOAllocator().GenerateTSO(ctx, 1)
	re.NoError(err)
	re.Greater(tsoutil.GenerateTS(&fallbackTS), tsoutil.GenerateTS(&after))
	tsoCluster, err = tests.NewTestTSOCluster(ctx, 1, leader.GetAddr())
	re.NoError(err)
	primary = tsoCluster.WaitForDefaultPrimaryServing(re)
	testutil.Eventually(re, func() bool {
		state, err := handoff.NewStore(s.GetClient()).Load(ctx)
		return err == nil && state != nil && state.Phase == handoff.Active && state.Owner == handoff.Independent
	})
	allocator, err = primary.GetTSOAllocator(0)
	re.NoError(err)
	restoredTS, err := allocator.GenerateTSO(ctx, 1)
	re.NoError(err)
	re.Greater(tsoutil.GenerateTS(&restoredTS), tsoutil.GenerateTS(&fallbackTS))
}

func TestSafeTSOHandoffWaitsForDeployment(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster, err := tests.NewTestClusterWithKeyspaceGroup(ctx, 1, func(cfg *config.Config, _ string) {
		cfg.Microservice.EnableTSODynamicSwitching = true
	})
	re.NoError(err)
	defer cluster.Destroy()
	re.NoError(cluster.RunInitialServers())
	leader := cluster.GetServer(cluster.WaitLeader())
	re.NoError(leader.BootstrapCluster())
	s := leader.GetServer()
	testutil.Eventually(re, s.GetTSOAllocator().IsInitialize)
	state, err := s.RequestTSOHandoff(ctx, handoff.Independent)
	re.NoError(err)
	re.Equal(handoff.Active, state.Phase)
	re.Equal(handoff.Embedded, state.Owner)
	re.Equal(handoff.Independent, state.Desired)
	testutil.Eventually(re, func() bool {
		_, err := s.GetTSOAllocator().GenerateTSO(ctx, 1)
		return err == nil
	})
	tsoCluster, err := tests.NewTestTSOCluster(ctx, 1, leader.GetAddr())
	re.NoError(err)
	defer tsoCluster.Destroy()
	tsoCluster.WaitForDefaultPrimaryServing(re)
	testutil.Eventually(re, func() bool {
		state, err := handoff.NewStore(s.GetClient()).Load(ctx)
		return err == nil && state != nil && state.Phase == handoff.Active && state.Owner == handoff.Independent
	})
}
