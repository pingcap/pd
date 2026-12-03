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
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/goleak"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/metapb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/schedule/checker"
	"github.com/tikv/pd/pkg/schedule/labeler"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/utils/typeutil"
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
			})
		}
	}
}

func (suite *keyspaceTestSuite) TestEmbeddedMetadataBoundaries() {
	re := suite.Require()
	t := suite.T()
	opts := suite.server.GetPersistOptions()
	original := opts.GetPDServerConfig()
	defer opts.SetPDServerConfig(original)
	cfg := original.Clone()
	cfg.KeyType = "raw"
	opts.SetPDServerConfig(cfg)

	id := uint32(17000)
	cluster := suite.server.GetRaftCluster()
	start := keyspace.MakeRegionBound(id - 1).RawLeftBound
	bound := keyspace.MakeRegionBound(id)
	at := bound.RawLeftBound
	end := keyspace.MakeRegionBound(id + 2).RawLeftBound
	region := func(id uint64, lo, hi []byte) *core.RegionInfo {
		return core.NewRegionInfo(&metapb.Region{Id: id, StartKey: lo, EndKey: hi}, nil)
	}
	regionLabeler := cluster.GetRegionLabeler()
	split := checker.NewSplitChecker(cluster, cluster.GetRuleManager(), regionLabeler)
	crossing, left, right := region(1, start, end), region(1, start, at), region(2, at, end)
	labelID := "keyspaces/" + strconv.FormatUint(uint64(id), endpoint.SpaceIDBase)
	checkMetadata := func() {
		op := split.Check(crossing)
		re.NotNil(op)
		re.Equal("keyspace-split-region", op.Desc())
		re.Equal([][]byte{bound.RawLeftBound, bound.RawRightBound}, op.Step(0).(operator.SplitRegion).SplitKeys)
		re.False(checker.AllowMerge(cluster, left, right))
	}
	re.Eventually(func() bool {
		return checker.AllowMerge(cluster, left, right)
	}, 10*time.Second, 10*time.Millisecond, "warm the cache with an empty target range through the checker")
	re.Nil(split.Check(crossing))

	commitReady, releaseCommit := make(chan struct{}), make(chan struct{})
	unblockCommit := sync.OnceFunc(func() { close(releaseCommit) })
	defer unblockCommit()
	const commitHook = "github.com/tikv/pd/pkg/storage/kv/afterTxnCommit"
	var firstCommit sync.Once
	re.NoError(failpoint.EnableCall(commitHook, func(ops []clientv3.Op, err *error) {
		if *err != nil {
			return
		}
		for _, op := range ops {
			if op.IsPut() && string(op.KeyBytes()) == keypath.KeyspaceMetaPath(id) {
				firstCommit.Do(func() { close(commitReady); <-releaseCommit })
				break
			}
		}
	}))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable(commitHook)) })

	// The first DISABLED commit must protect the boundary before Create writes its label.
	labelReady, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	const hook = "github.com/tikv/pd/pkg/keyspace/beforeKeyspaceLabel"
	re.NoError(failpoint.EnableCall(hook, func(current uint32) {
		if id == current {
			close(labelReady)
			<-release
		}
	}))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable(hook)) })
	defer unblock()
	created := make(chan error, 1)
	go func() {
		_, err := suite.manager.CreateKeyspaceByID(&keyspace.CreateKeyspaceByIDRequest{ID: &id, Name: "embedded-metadata"})
		created <- err
	}()
	select {
	case <-commitReady:
	case err := <-created:
		t.Fatalf("create returned before the metadata commit pause: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("create did not commit metadata")
	}
	meta, err := suite.manager.LoadKeyspaceByID(id)
	re.NoError(err)
	re.Equal(keyspacepb.KeyspaceState_DISABLED, meta.GetState())
	re.Nil(split.Check(crossing), "a pending metadata transaction must not supply split keys")
	re.False(checker.AllowMerge(cluster, left, right), "pending metadata conservatively blocks crossing merges")

	outside := func(offset uint32) []byte { return keyspace.MakeRegionBound(id + offset).RawLeftBound }
	re.True(checker.AllowMerge(cluster, region(3, outside(10), outside(11)), region(4, outside(11), outside(12))))
	unblockCommit()
	select {
	case <-labelReady:
	case <-time.After(10 * time.Second):
		t.Fatal("create did not reach the keyspace label")
	}
	re.Nil(regionLabeler.GetLabelRule(labelID))
	checkMetadata()
	unblock()
	select {
	case err := <-created:
		re.NoError(err)
	case <-time.After(10 * time.Second):
		t.Fatal("create did not finish")
	}
	meta, err = suite.manager.LoadKeyspaceByID(id)
	re.NoError(err)
	re.Equal(keyspacepb.KeyspaceState_ENABLED, meta.GetState())
	re.Equal("labeler-split-region", split.Check(crossing).Desc())
	re.NoError(regionLabeler.DeleteLabelRule(labelID))
	checkMetadata()
	_, err = suite.manager.UpdateKeyspaceStateByID(id, keyspacepb.KeyspaceState_DISABLED, 1)
	re.NoError(err)
	_, err = suite.manager.UpdateKeyspaceStateByID(id, keyspacepb.KeyspaceState_ARCHIVED, 2)
	re.NoError(err)
	checkMetadata()
	_, err = suite.manager.UpdateKeyspaceStateByID(id, keyspacepb.KeyspaceState_TOMBSTONE, 3)
	re.NoError(err)
	re.Nil(split.Check(crossing))
	re.True(checker.AllowMerge(cluster, left, right))
}

func (suite *keyspaceTestSuite) TestEmbeddedMetadataCreationRollback() {
	re := suite.Require()
	server := suite.server.GetServer()
	for _, name := range preAllocKeyspace {
		re.Eventually(func() bool {
			meta, err := suite.manager.LoadKeyspace(name)
			return err == nil && meta.GetState() == keyspacepb.KeyspaceState_ENABLED
		}, 10*time.Second, 10*time.Millisecond)
	}
	old := server.GetPersistOptions().GetKeyspaceConfig()
	wait := old.Clone()
	wait.WaitRegionSplit = true
	wait.WaitRegionSplitTimeout = typeutil.NewDuration(80 * time.Millisecond)
	wait.CheckRegionSplitInterval = typeutil.NewDuration(10 * time.Millisecond)
	re.NoError(server.SetKeyspaceConfig(old, wait))
	defer func() { re.NoError(server.SetKeyspaceConfig(wait, old)) }()

	rc := server.GetRaftCluster()
	for i, byID := range []bool{false, true} {
		suite.Run(fmt.Sprintf("by-id=%t", byID), func() {
			t := suite.T()
			re := suite.Require()
			id := uint32(19000 + i)
			name := fmt.Sprintf("rollback-%d", i)
			reached, release := make(chan uint32, 1), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			const hook = "github.com/tikv/pd/pkg/keyspace/beforeKeyspaceLabel"
			re.NoError(failpoint.EnableCall(hook, func(id uint32) {
				reached <- id
				<-release
			}))
			t.Cleanup(func() { require.NoError(t, failpoint.Disable(hook)) })
			result := make(chan error, 1)
			go func() {
				var err error
				if byID {
					_, err = suite.manager.CreateKeyspaceByID(&keyspace.CreateKeyspaceByIDRequest{ID: &id, Name: name})
				} else {
					_, err = suite.manager.CreateKeyspace(&keyspace.CreateKeyspaceRequest{Name: name})
				}
				result <- err
			}()
			var allocated uint32
			select {
			case allocated = <-reached:
			case err := <-result:
				t.Fatalf("create returned before writing the label: %v", err)
			case <-time.After(10 * time.Second):
				t.Fatal("create did not reach the label write")
			}
			r := &keyspace.IDRange{Start: allocated, End: allocated}
			re.Eventually(func() bool {
				raw, txn, ready := rc.GetKeyspaceBoundaryIDs(r, r, 1)
				return ready && len(raw)+len(txn) == 1
			}, 10*time.Second, 10*time.Millisecond)
			// A repeated DISABLED update must not keep a failed creation's name reserved.
			meta, err := suite.manager.UpdateKeyspaceState(name, keyspacepb.KeyspaceState_DISABLED, time.Now().Unix())
			re.NoError(err)
			re.Equal(keyspacepb.KeyspaceState_DISABLED, meta.GetState())
			unblock()
			select {
			case err := <-result:
				re.ErrorIs(err, errs.ErrRegionSplitTimeout)
			case <-time.After(10 * time.Second):
				t.Fatal("create rollback did not finish")
			}
			_, err = suite.manager.LoadKeyspaceByID(allocated)
			re.ErrorIs(err, errs.ErrKeyspaceNotFound)
			mapping, err := server.GetClient().Get(t.Context(), keypath.KeyspaceIDPath(name))
			re.NoError(err)
			re.Empty(mapping.Kvs)
			raw, txn, ready := rc.GetKeyspaceBoundaryIDs(r, r, 1)
			re.True(ready)
			re.Empty(raw)
			re.Empty(txn)
		})
	}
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
