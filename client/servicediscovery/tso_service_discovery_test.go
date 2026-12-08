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

package servicediscovery

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/pingcap/kvproto/pkg/tsopb"

	"github.com/tikv/pd/client/opt"
)

func TestKeyspaceGroupSvcDiscoveryUpdateKeepsPrimary(t *testing.T) {
	re := require.New(t)
	originalGroup := &tsopb.KeyspaceGroup{Id: 1}
	newGroup := &tsopb.KeyspaceGroup{Id: 2}
	k := &keyspaceGroupSvcDiscovery{
		group:         originalGroup,
		primaryURL:    "http://primary-1",
		secondaryURLs: []string{"http://secondary-1"},
		urls:          []string{"http://primary-1", "http://secondary-1"},
		modRevision:   atomic.Uint64{},
	}
	k.modRevision.Store(10)

	oldPrimaryURL, primarySwitched, metaChanged, membersChanged := k.update(
		newGroup,
		"http://primary-2",
		[]string{"http://secondary-2"},
		[]string{"http://primary-2", "http://secondary-2"},
		9,
	)

	re.Empty(oldPrimaryURL)
	re.False(primarySwitched)
	re.False(metaChanged)
	re.False(membersChanged)
	re.Equal("http://primary-1", k.primaryURL)
	re.Equal([]string{"http://secondary-1"}, k.secondaryURLs)
	re.Equal([]string{"http://primary-1", "http://secondary-1"}, k.urls)
	re.Same(originalGroup, k.group)
	re.Equal(uint64(10), k.getModRevision())
}

func TestKeyspaceGroupSvcDiscoveryUpdateUpdatesAllFieldsOnFreshRevision(t *testing.T) {
	re := require.New(t)
	newGroup := &tsopb.KeyspaceGroup{Id: 2}
	k := &keyspaceGroupSvcDiscovery{
		primaryURL:    "http://primary-1",
		secondaryURLs: []string{"http://secondary-1"},
		urls:          []string{"http://primary-1", "http://secondary-1"},
		modRevision:   atomic.Uint64{},
	}
	k.modRevision.Store(10)

	oldPrimaryURL, primarySwitched, metaChanged, membersChanged := k.update(
		newGroup,
		"http://primary-2",
		[]string{"http://secondary-2"},
		[]string{"http://primary-2", "http://secondary-2"},
		11,
	)

	re.Equal("http://primary-1", oldPrimaryURL)
	re.True(primarySwitched)
	re.True(metaChanged)
	re.True(membersChanged)
	re.Equal("http://primary-2", k.primaryURL)
	re.Equal([]string{"http://secondary-2"}, k.secondaryURLs)
	re.Equal([]string{"http://primary-2", "http://secondary-2"}, k.urls)
	re.Same(newGroup, k.group)
	re.Equal(uint64(11), k.getModRevision())
}

func TestTSOServiceDiscoveryMemberNotifications(t *testing.T) {
	const primary, oldSecondary, newSecondary = "http://127.0.0.1:1", "http://127.0.0.1:2", "http://127.0.0.1:3"
	option := opt.NewOption()
	var response tsopb.FindGroupByKeyspaceIDResponse
	option.GRPCDialOptions = []grpc.DialOption{grpc.WithUnaryInterceptor(func(
		_ context.Context, _ string, _, reply any, _ *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption,
	) error {
		*reply.(*tsopb.FindGroupByKeyspaceIDResponse) = response
		return nil
	})}
	discovery := NewTSOServiceDiscovery(t.Context(), nil, NewMockServiceDiscovery(nil, nil), 0, nil, nil, option).(*tsoServiceDiscovery)
	t.Cleanup(discovery.Close)
	discovery.keyspaceGroupSD.primaryURL = primary
	discovery.keyspaceGroupSD.secondaryURLs = []string{oldSecondary}
	discovery.keyspaceGroupSD.urls = []string{primary, oldSecondary}
	discovery.keyspaceGroupSD.modRevision.Store(1)
	var observed []string
	called := 0
	discovery.AddMembersChangedCallback(func() {
		called++
		observed = discovery.GetBackupURLs()
	})
	for _, tc := range []struct {
		name             string
		secondaries      []string
		revision         uint64
		wantCalls        int
		wantErr          bool
		noPrimary        bool
		switchPrimary    bool
		duplicatePrimary bool
	}{
		{name: "replace-secondary", secondaries: []string{newSecondary}, revision: 2, wantCalls: 1},
		{name: "unchanged", secondaries: []string{newSecondary}, revision: 3, wantCalls: 1},
		{name: "add-secondary", secondaries: []string{newSecondary, oldSecondary}, revision: 4, wantCalls: 2},
		{name: "reordered", secondaries: []string{oldSecondary, newSecondary}, revision: 5, wantCalls: 2},
		{name: "outside-group", secondaries: []string{oldSecondary, newSecondary}, revision: 6, wantCalls: 2, wantErr: true, noPrimary: true},
		{name: "group-member", secondaries: []string{oldSecondary, newSecondary}, revision: 6, wantCalls: 2},
		{name: "primary-switched", secondaries: []string{oldSecondary, newSecondary}, revision: 7, wantCalls: 3, switchPrimary: true},
		{name: "stale", secondaries: []string{oldSecondary}, revision: 4, wantCalls: 3, wantErr: true},
		{name: "restore-primary-with-duplicate", secondaries: []string{oldSecondary}, revision: 8, wantCalls: 4, duplicatePrimary: true},
		{name: "distinct-member-after-duplicate", secondaries: []string{oldSecondary, newSecondary}, revision: 9, wantCalls: 5},
		{name: "duplicate-primary-only", secondaries: []string{oldSecondary, newSecondary}, revision: 10, wantCalls: 5, duplicatePrimary: true},
		{name: "remove-duplicate-primary", secondaries: []string{oldSecondary, newSecondary}, revision: 11, wantCalls: 5},
		{name: "duplicate-secondary-only", secondaries: []string{oldSecondary, oldSecondary, newSecondary}, revision: 12, wantCalls: 5},
		{name: "remove-distinct-secondary", secondaries: []string{newSecondary, newSecondary}, revision: 13, wantCalls: 6},
	} {
		t.Run(tc.name, func(t *testing.T) {
			response = tsopb.FindGroupByKeyspaceIDResponse{
				Header: &tsopb.ResponseHeader{}, ModRevision: tc.revision,
				KeyspaceGroup: &tsopb.KeyspaceGroup{Members: []*tsopb.KeyspaceGroupMember{{Address: primary, IsPrimary: !tc.noPrimary && !tc.switchPrimary}}},
			}
			for _, url := range tc.secondaries {
				response.KeyspaceGroup.Members = append(response.KeyspaceGroup.Members, &tsopb.KeyspaceGroupMember{Address: url, IsPrimary: tc.switchPrimary && url == oldSecondary})
			}
			if tc.duplicatePrimary {
				response.KeyspaceGroup.Members = append(response.KeyspaceGroup.Members, &tsopb.KeyspaceGroupMember{Address: primary, IsPrimary: true})
			}
			beforeCalls := called
			err := discovery.updateMemberInner(primary)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.wantCalls, called)
			if called > beforeCalls {
				require.ElementsMatch(t, observed, discovery.GetBackupURLs(), "notify after publishing the secondary snapshot")
			}
			if tc.noPrimary {
				require.Equal(t, primary, discovery.GetServingURL(), "an outside-group response must preserve the known primary")
			}
		})
	}
}
