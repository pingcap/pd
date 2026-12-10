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

package discovery

import (
	"context"
	"encoding/json"
	"sync"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"

	"github.com/pingcap/errors"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/balancer"
	"github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
)

// TSOServiceDiscovery watches registered TSO servers independently of keyspace groups.
// It updates the supplied balancer so readers and group allocation share one address set.
type TSOServiceDiscovery struct {
	cancel context.CancelFunc
	wg     sync.WaitGroup
	nodes  balancer.Balancer[string]
	// Only the watcher accesses this mapping from registry keys to addresses.
	serviceRegistryMap map[string]string
}

// NewTSOServiceDiscovery starts watching TSO registrations using the supplied balancer.
// The balancer must be non-nil. A nil client leaves it available without starting a watcher.
func NewTSOServiceDiscovery(ctx context.Context, client *clientv3.Client, nodes balancer.Balancer[string]) *TSOServiceDiscovery {
	ctx, cancel := context.WithCancel(ctx)
	d := &TSOServiceDiscovery{
		cancel:             cancel,
		nodes:              nodes,
		serviceRegistryMap: make(map[string]string),
	}
	if client != nil {
		d.newWatcher(ctx, client).StartWatchLoop()
	}
	return d
}

// Close stops the registration watcher and waits for it to exit.
func (d *TSOServiceDiscovery) Close() {
	if d == nil {
		return
	}
	d.cancel()
	d.wg.Wait()
}

// GetTSOServiceAddrs returns the registered TSO server addresses.
func (d *TSOServiceDiscovery) GetTSOServiceAddrs() []string {
	if d == nil || d.nodes == nil {
		return nil
	}
	return d.nodes.GetAll()
}

// HasTSOService reports whether an independent TSO server is registered.
func (d *TSOServiceDiscovery) HasTSOService() bool {
	return d != nil && d.nodes != nil && d.nodes.Len() > 0
}

func (d *TSOServiceDiscovery) newWatcher(ctx context.Context, client *clientv3.Client) *etcdutil.LoopWatcher {
	putFn := func(kv *mvccpb.KeyValue) error {
		s := &ServiceRegistryEntry{}
		if err := json.Unmarshal(kv.Value, s); err != nil {
			log.Warn("failed to unmarshal service registry entry",
				zap.String("event-kv-key", string(kv.Key)), zap.Error(err))
			return err
		}
		d.nodes.Put(s.ServiceAddr)
		d.serviceRegistryMap[string(kv.Key)] = s.ServiceAddr
		return nil
	}
	deleteFn := func(kv *mvccpb.KeyValue) error {
		key := string(kv.Key)
		if serviceAddr, ok := d.serviceRegistryMap[key]; ok {
			delete(d.serviceRegistryMap, key)
			d.nodes.Delete(serviceAddr)
			return nil
		}
		return errors.Errorf("failed to find the service address for key %s", key)
	}

	watcher := etcdutil.NewLoopWatcher(
		ctx,
		&d.wg,
		client,
		"tso-nodes-watcher",
		keypath.ServicePath(constant.TSOServiceName),
		func([]*clientv3.Event) error { return nil },
		putFn,
		deleteFn,
		func([]*clientv3.Event) error { return nil },
		true, /* withPrefix */
	)
	watcher.SetReconcileDeletedKeys()
	return watcher
}
