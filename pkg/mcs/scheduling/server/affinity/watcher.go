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

package affinity

import (
	"context"
	"encoding/json"
	"strings"
	"sync"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"

	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/schedule/affinity"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
)

// Watcher synchronizes affinity groups from PD.
type Watcher struct {
	cancel     context.CancelFunc
	wg         *sync.WaitGroup
	etcdClient *clientv3.Client

	// affinityManager is used to manage the affinity groups in the scheduling server.
	affinityManager *affinity.Manager

	groupWatcher *etcdutil.LoopWatcher
}

// NewWatcher creates a new watcher to watch the affinity changes from PD.
func NewWatcher(
	ctx context.Context,
	etcdClient *clientv3.Client,
	affinityManager *affinity.Manager,
) (*Watcher, error) {
	ctx, cancel := context.WithCancel(ctx)
	w := &Watcher{
		cancel:          cancel,
		wg:              &sync.WaitGroup{},
		etcdClient:      etcdClient,
		affinityManager: affinityManager,
	}
	err := w.initializeGroupWatcher(ctx)
	if err != nil {
		w.Close()
		return nil, err
	}
	return w, nil
}

func (w *Watcher) applyGroupPut(kv *mvccpb.KeyValue) error {
	log.Info("update affinity group", zap.String("key", string(kv.Key)), zap.String("value", string(kv.Value)))
	group := &affinity.Group{}
	if err := json.Unmarshal(kv.Value, group); err != nil {
		log.Warn("failed to unmarshal affinity group", zap.String("key", string(kv.Key)), zap.Error(err))
		return err
	}
	w.affinityManager.SyncGroupFromEtcdWithRevision(group, kv.ModRevision)
	return nil
}

func (w *Watcher) applyGroupDelete(kv *mvccpb.KeyValue) error {
	key := string(kv.Key)
	log.Info("delete affinity group", zap.String("key", key))
	groupID := strings.TrimPrefix(key, keypath.AffinityGroupsPrefix())
	w.affinityManager.SyncGroupDeleteFromEtcdWithRevision(groupID, kv.ModRevision)
	return nil
}

// initializeGroupWatcher initializes the watcher for affinity group changes.
func (w *Watcher) initializeGroupWatcher(ctx context.Context) error {
	w.groupWatcher = etcdutil.NewLoopWatcher(
		ctx, w.wg,
		w.etcdClient,
		"scheduling-affinity-group-watcher",
		strings.TrimSuffix(keypath.AffinityGroupsPrefix(), "/"),
		func([]*clientv3.Event) error { return nil },
		w.applyGroupPut, w.applyGroupDelete,
		w.reconcileRangeConflicts,
		true, /* withPrefix */
	)
	w.groupWatcher.SetReconcileDeletedKeys()
	w.groupWatcher.StartWatchLoop()
	return w.groupWatcher.WaitLoad()
}

func (w *Watcher) reconcileRangeConflicts([]*clientv3.Event) error {
	w.affinityManager.ReconcileRangeConflicts()
	return nil
}

// Close closes the watcher.
func (w *Watcher) Close() {
	if w.cancel != nil {
		w.cancel()
	}
	if w.wg != nil {
		w.wg.Wait()
	}
}
