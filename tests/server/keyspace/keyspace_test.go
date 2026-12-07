// Copyright 2022 TiKV Project Authors.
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

package keyspace

import (
	"context"
	"encoding/hex"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.uber.org/goleak"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/metapb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/keyspace"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/schedule/checker"
	"github.com/tikv/pd/pkg/schedule/labeler"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/server/config"
	"github.com/tikv/pd/tests"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

type keyspaceTestSuite struct {
	suite.Suite
	cancel  context.CancelFunc
	cluster *tests.TestCluster
	server  *tests.TestServer
	manager *keyspace.Manager
}

// preAllocKeyspace is used to test keyspace pre-allocation.
var preAllocKeyspace = []string{"pre-alloc0", "pre-alloc1", "pre-alloc2"}

func TestKeyspaceTestSuite(t *testing.T) {
	suite.Run(t, new(keyspaceTestSuite))
}

func (suite *keyspaceTestSuite) SetupTest() {
	re := suite.Require()
	ctx, cancel := context.WithCancel(context.Background())
	suite.cancel = cancel
	cluster, err := tests.NewTestCluster(ctx, 3, func(conf *config.Config, _ string) {
		conf.Keyspace.PreAlloc = preAllocKeyspace
		conf.Keyspace.WaitRegionSplit = false
	})
	suite.cluster = cluster
	re.NoError(err)
	re.NoError(cluster.RunInitialServers())
	re.NotEmpty(cluster.WaitLeader())
	suite.server = cluster.GetLeaderServer()
	suite.manager = suite.server.GetKeyspaceManager()
	re.NoError(suite.server.BootstrapCluster())
}

func (suite *keyspaceTestSuite) TearDownTest() {
	suite.cancel()
	suite.cluster.Destroy()
}

func (suite *keyspaceTestSuite) TestRegionLabeler() {
	re := suite.Require()
	regionLabeler := suite.server.GetRaftCluster().GetRegionLabeler()

	// Create test keyspaces.
	count := 20
	now := time.Now().Unix()
	keyspaces := make([]*keyspacepb.KeyspaceMeta, count)
	manager := suite.manager
	var err error
	for i := range count {
		keyspaces[i], err = manager.CreateKeyspace(&keyspace.CreateKeyspaceRequest{
			Name:       fmt.Sprintf("test_keyspace_%d", i),
			CreateTime: now,
		})
		re.NoError(err)
	}
	// Check for region labels.
	for _, meta := range keyspaces {
		checkLabelRule(re, meta.GetId(), regionLabeler)
	}
}

func (suite *keyspaceTestSuite) TestMetadataModeOnCreate() {
	opts := suite.server.GetPersistOptions()
	original := opts.GetPDServerConfig()
	defer opts.SetPDServerConfig(original)
	for i, mode := range []string{"raw", "txn"} {
		cfg := original.Clone()
		cfg.KeyType = mode
		opts.SetPDServerConfig(cfg)
		for _, byID := range []bool{false, true} {
			suite.Run(fmt.Sprintf("%s/by-id=%t", mode, byID), func() {
				re := suite.Require()
				name := fmt.Sprintf("mode-%s-%t", mode, byID)
				var meta *keyspacepb.KeyspaceMeta
				var err error
				if byID {
					id := uint32(7001 + i)
					meta, err = suite.manager.CreateKeyspaceByID(&keyspace.CreateKeyspaceByIDRequest{ID: &id, Name: name})
				} else {
					meta, err = suite.manager.CreateKeyspace(&keyspace.CreateKeyspaceRequest{Name: name})
				}
				re.NoError(err)
				loaded, err := suite.manager.LoadKeyspaceByID(meta.GetId())
				re.NoError(err)
				re.Equal(mode, loaded.GetConfig()[keyspace.RegionBoundType])
				if byID && mode == "raw" {
					suite.checkEmbeddedLabelBoundaries(loaded.GetId())
				}
			})
		}
	}
}

func (suite *keyspaceTestSuite) checkEmbeddedLabelBoundaries(id uint32) {
	re := suite.Require()
	cluster := suite.server.GetRaftCluster()
	ctx := suite.T().Context()
	client := suite.server.GetEtcdClient()
	start := keyspace.MakeRegionBound(id - 1).RawLeftBound
	bound := keyspace.MakeRegionBound(id)
	at := bound.RawLeftBound
	end := keyspace.MakeRegionBound(id + 3).RawLeftBound
	region := func(id uint64, lo, hi []byte) *core.RegionInfo {
		return core.NewRegionInfo(&metapb.Region{Id: id, StartKey: lo, EndKey: hi}, nil)
	}
	regionLabeler := cluster.GetRegionLabeler()
	split := checker.NewSplitChecker(cluster, cluster.GetRuleManager(), regionLabeler)
	re.NotNil(split.Check(region(1, start, end)))
	re.False(checker.AllowMerge(cluster, region(1, start, at), region(2, at, end)))

	labelID := "keyspaces/" + strconv.FormatUint(uint64(id), endpoint.SpaceIDBase)
	re.NoError(regionLabeler.DeleteLabelRule(labelID))

	// A decodable value with a mismatched ID must not index that value's mode
	// or prevent a nearby healthy keyspace from splitting.
	badID := id + 2
	badPath := keypath.KeyspaceMetaPath(badID)
	meta := &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: badID + 1},
		Config:   map[string]string{keyspace.RegionBoundType: "txn"},
	}
	value, err := meta.Marshal()
	re.NoError(err)
	_, err = client.Put(ctx, badPath, string(value))
	re.NoError(err)
	unknown := &keyspace.IDRange{Start: badID, End: badID}
	testutil.Eventually(re, func() bool {
		rawIDs, txnIDs, ready := cluster.GetKeyspaceBoundaryIDs(unknown, unknown, 1, true)
		return ready && len(rawIDs) == 1 && len(txnIDs) == 1
	})
	testutil.Eventually(re, func() bool {
		op := split.Check(region(1, start, end))
		return op != nil && op.Desc() == "keyspace-split-region" &&
			!checker.AllowMerge(cluster, region(1, start, at), region(2, at, end))
	})
	step, ok := split.Check(region(1, start, end)).Step(0).(operator.SplitRegion)
	re.True(ok)
	re.Equal([][]byte{bound.RawLeftBound, bound.RawRightBound}, step.SplitKeys)

	_, err = client.Delete(ctx, keypath.KeyspaceMetaPath(id))
	re.NoError(err)
	testutil.Eventually(re, func() bool { return split.Check(region(1, start, end)) == nil })
	re.False(checker.AllowMerge(cluster, region(1, start, at), region(2, at, end)))
	_, err = client.Delete(ctx, badPath)
	re.NoError(err)
	testutil.Eventually(re, func() bool {
		return split.Check(region(1, start, end)) == nil &&
			checker.AllowMerge(cluster, region(1, start, at), region(2, at, end))
	})
}

func checkLabelRule(re *require.Assertions, id uint32, regionLabeler *labeler.RegionLabeler) {
	labelID := "keyspaces/" + strconv.FormatUint(uint64(id), endpoint.SpaceIDBase)
	loadedLabel := regionLabeler.GetLabelRule(labelID)
	re.NotNil(loadedLabel)

	rangeRule, ok := loadedLabel.Data.([]*labeler.KeyRangeRule)
	re.True(ok)
	re.Len(rangeRule, 1)

	bound := keyspace.MakeRegionBound(id)
	re.Equal(hex.EncodeToString(bound.TxnLeftBound), rangeRule[0].StartKeyHex)
	re.Equal(hex.EncodeToString(bound.TxnRightBound), rangeRule[0].EndKeyHex)
}

func (suite *keyspaceTestSuite) TestPreAlloc() {
	re := suite.Require()
	regionLabeler := suite.server.GetRaftCluster().GetRegionLabeler()
	for _, keyspaceName := range preAllocKeyspace {
		// Check pre-allocated keyspaces are correctly allocated.
		meta, err := suite.manager.LoadKeyspace(keyspaceName)
		re.NoError(err)
		// Check pre-allocated keyspaces also have the correct region label.
		checkLabelRule(re, meta.GetId(), regionLabeler)
	}
}

func makeMutations() []*keyspace.Mutation {
	return []*keyspace.Mutation{
		{
			Op:    keyspace.OpPut,
			Key:   "config_entry_1",
			Value: "new val",
		},
		{
			Op:    keyspace.OpPut,
			Key:   "new config",
			Value: "new val",
		},
		{
			Op:  keyspace.OpDel,
			Key: "config_entry_2",
		},
	}
}

func TestProtectedKeyspace(t *testing.T) {
	re := require.New(t)
	const classic = `return(false)`
	const nextGen = `return(true)`

	cases := []struct {
		name                  string
		nextGenFlag           string
		protectedKeyspaceID   uint32
		protectedKeyspaceName string
		gcConfig              string
	}{
		{
			name:                  "classic_default_keyspace",
			nextGenFlag:           classic,
			protectedKeyspaceID:   constant.DefaultKeyspaceID,
			protectedKeyspaceName: constant.DefaultKeyspaceName,
			gcConfig:              keyspace.UnifiedGC,
		},
		{
			name:                  "nextgen_system_keyspace",
			nextGenFlag:           nextGen,
			protectedKeyspaceID:   constant.SystemKeyspaceID,
			protectedKeyspaceName: constant.SystemKeyspaceName,
			gcConfig:              keyspace.KeyspaceLevelGC,
		},
	}

	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/versioninfo/kerneltype/mockNextGenBuildFlag"))
	}()
	for _, c := range cases {
		t.Run(c.name, func(_ *testing.T) {
			re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/versioninfo/kerneltype/mockNextGenBuildFlag", c.nextGenFlag))
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			cluster, err := tests.NewTestCluster(ctx, 3, func(conf *config.Config, _ string) {
				conf.Keyspace.WaitRegionSplit = false
			})
			re.NoError(err)
			defer cluster.Destroy()
			re.NoError(cluster.RunInitialServers())
			re.NotEmpty(cluster.WaitLeader())
			server := cluster.GetLeaderServer()
			re.NoError(server.BootstrapCluster())
			manager := server.GetKeyspaceManager()
			// Load keyspace.
			meta, err := manager.LoadKeyspace(c.protectedKeyspaceName)
			re.NoError(err)
			re.Equal(c.protectedKeyspaceID, meta.GetId())
			// Check gc config.
			gcConfig := meta.Config[keyspace.GCManagementType]
			re.Equal(c.gcConfig, gcConfig)

			// Update keyspace.
			// Changing state of keyspace is not allowed.
			newTime := time.Now().Unix()
			_, err = manager.UpdateKeyspaceState(c.protectedKeyspaceName, keyspacepb.KeyspaceState_DISABLED, newTime)
			re.Error(err)
			// Changing config of keyspace is allowed.
			mutations := makeMutations()
			_, err = manager.UpdateKeyspaceConfig(c.protectedKeyspaceName, mutations)
			re.NoError(err)
		})
	}
}
