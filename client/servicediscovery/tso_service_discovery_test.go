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
	const primary, old, added = "http://primary", "http://old-secondary", "http://added-secondary"
	var response tsopb.FindGroupByKeyspaceIDResponse
	option := opt.NewOption()
	option.GRPCDialOptions = []grpc.DialOption{grpc.WithUnaryInterceptor(func(
		_ context.Context, _ string, _, reply any, _ *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption,
	) error {
		*reply.(*tsopb.FindGroupByKeyspaceIDResponse) = response
		return nil
	})}
	discovery := NewTSOServiceDiscovery(t.Context(), nil, NewMockServiceDiscovery(nil, nil), 0, nil, nil, option).(*tsoServiceDiscovery)
	t.Cleanup(discovery.Close)
	discovery.keyspaceGroupSD.primaryURL = primary
	discovery.keyspaceGroupSD.secondaryURLs = []string{old}
	discovery.keyspaceGroupSD.urls = []string{primary, old}
	var observed []string
	calls := 0
	discovery.AddMembersChangedCallback(func() {
		calls++
		observed = discovery.GetBackupURLs()
	})
	for _, tc := range []struct {
		urls               []string
		changed, noPrimary bool
	}{
		{urls: []string{old, primary}},
		{urls: []string{primary, primary, old}},
		{urls: []string{primary, old, old}},
		{urls: []string{primary, old, added}, changed: true},
		{urls: []string{added, old, primary}},
		{urls: []string{primary, added, added}, changed: true},
		{urls: []string{primary}, changed: true},
		{urls: []string{primary, old}, changed: true},
		{urls: []string{primary, old}, changed: true, noPrimary: true},
		{urls: []string{old, primary}, noPrimary: true},
		{urls: []string{primary, old}, changed: true},
	} {
		response = tsopb.FindGroupByKeyspaceIDResponse{
			Header:        &tsopb.ResponseHeader{},
			ModRevision:   discovery.keyspaceGroupSD.getModRevision() + 1,
			KeyspaceGroup: &tsopb.KeyspaceGroup{},
		}
		for _, url := range tc.urls {
			response.KeyspaceGroup.Members = append(response.KeyspaceGroup.Members,
				&tsopb.KeyspaceGroupMember{Address: url, IsPrimary: url == primary && !tc.noPrimary})
		}
		before := calls
		err := discovery.updateMemberInner(primary)
		if tc.noPrimary {
			require.ErrorIs(t, err, errNoPrimaryURL)
		} else {
			require.NoError(t, err)
		}
		require.Equal(t, tc.changed, calls == before+1, "members %v", tc.urls)
		if tc.changed {
			require.ElementsMatch(t, discovery.GetBackupURLs(), observed, "notify after publishing the secondary snapshot")
		} else {
			require.Equal(t, before, calls)
		}
		require.Equal(t, tc.urls, discovery.GetServiceURLs())
		require.Equal(t, primary, discovery.GetServingURL(), "outside-group replies must retain the known primary")
	}
}
