// Copyright 2025 TiKV Project Authors.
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

package affinity

import (
	"fmt"
	"testing"

	"github.com/sasha-s/go-deadlock"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/pingcap/kvproto/pkg/metapb"

	"github.com/tikv/pd/pkg/codec"
	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/utils/keyutil"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/versioninfo/kerneltype"
)

func TestMain(m *testing.M) {
	// Pooled timers cannot cross synctest bubble boundaries.
	deadlock.Opts.TimerPool = deadlock.TimerPoolDisabled
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

func createGroupForTest(re *require.Assertions, m *Manager, id string, rangeCount int) []keyutil.KeyRange {
	gkr := GroupKeyRanges{
		KeyRanges: make([]keyutil.KeyRange, rangeCount),
		GroupID:   id,
	}
	for i := range rangeCount {
		gkr.KeyRanges[i] = keyutil.KeyRange{
			StartKey: keyForTest(fmt.Appendf(nil, "test-%s-%04d", id, i)),
			EndKey:   keyForTest(fmt.Appendf(nil, "test-%s-%04d", id, i+1)),
		}
	}
	re.NoError(m.CreateAffinityGroups([]GroupKeyRanges{gkr}))
	return gkr.KeyRanges
}

func keyForTest(raw []byte) []byte {
	if kerneltype.IsNextGen() && len(raw) > 0 {
		return codec.EncodeBytes(append(codec.MakeKeyspacePrefix(codec.TxnKeyspaceModePrefix, 1), raw...))
	}
	return raw
}

// generateRegionForTest generates a test Region from the given information,
// where voterStoreIDs[0] is used as the leaderStoreID.
func generateRegionForTest(id uint64, voterStoreIDs []uint64, keyRange keyutil.KeyRange) *core.RegionInfo {
	peers := make([]*metapb.Peer, len(voterStoreIDs))
	for i, storeID := range voterStoreIDs {
		peers[i] = &metapb.Peer{
			Id:      id*10 + uint64(i),
			StoreId: storeID,
		}
	}
	meta := &metapb.Region{
		Id:       id,
		StartKey: keyRange.StartKey,
		EndKey:   keyRange.EndKey,
		Peers:    peers,
	}
	return core.NewRegionInfo(meta, peers[0])
}

var nonOverlappingRange = keyutil.KeyRange{
	StartKey: []byte("non-overlapping"),
	EndKey:   []byte("noop"),
}
