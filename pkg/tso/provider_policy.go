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
	"context"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"

	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
)

// canCampaignProvider avoids repeatedly granting and revoking leases while fallback is
// disabled. admitPrimaryProvider repeats the condition under the acquired lease.
func (a *Allocator) canCampaignProvider() bool {
	cfg, embedded := a.cfg.(EmbeddedConfig)
	if !embedded || a.keyspaceGroupID != 0 || cfg.IsTSOFallbackEnabled() {
		return true
	}
	ctx, cancel := context.WithTimeout(a.ctx, etcdutil.DefaultRequestTimeout)
	defer cancel()
	resp, err := a.member.Client().Get(ctx, keypath.TSOPrimaryModePath())
	if err != nil {
		log.Warn("failed to load TSO provider mode", append(a.logFields, zap.Error(err))...)
		return false
	}
	return len(resp.Kvs) == 0
}

// admitPrimaryProvider checks fallback policy and persists the selected provider.
// It runs before initialization, while the shared election excludes other issuers.
func (a *Allocator) admitPrimaryProvider(ctx context.Context) error {
	if a.keyspaceGroupID != 0 {
		return nil
	}
	term, ok := a.member.GetLeadership().CaptureTerm()
	if !ok {
		return errs.ErrCheckCampaign
	}
	cmps := term.Comparisons()
	op := clientv3.OpPut(keypath.TSOPrimaryModePath(), "tso")
	if cfg, embedded := a.cfg.(EmbeddedConfig); embedded {
		// Absence represents ordinary bootstrap or an admitted return to PD.
		op = clientv3.OpDelete(keypath.TSOPrimaryModePath())
		if !cfg.IsTSOFallbackEnabled() {
			cmps = append(cmps, clientv3.Compare(clientv3.CreateRevision(keypath.TSOPrimaryModePath()), "=", 0))
		}
	}
	ctx, cancel := context.WithTimeout(ctx, etcdutil.DefaultRequestTimeout)
	defer cancel()
	resp, err := a.member.Client().Txn(ctx).If(cmps...).
		Then(op).Commit()
	if err != nil {
		return err
	}
	if !resp.Succeeded {
		return errs.ErrCheckCampaign
	}
	return nil
}
