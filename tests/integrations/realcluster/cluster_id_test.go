// Copyright 2024 TiKV Project Authors.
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

package realcluster

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/caller"
)

func TestClusterID(t *testing.T) {
	t.Run("TestClientClusterID", func(t *testing.T) {
		re := require.New(t)
		s := clusterSuite{suiteName: "cluster_id", mode: modeTiKVSlim}
		ctx := context.Background()
		// deploy first cluster
		cluster1 := newCluster(re, s.tag(), s.mode, map[string]int{"pd": 1, "kv": 1, "db": 0, "tiflash": 0})
		defer cluster1.stop()
		cluster1.start()
		// deploy second cluster
		cluster2 := newCluster(re, s.tag(), s.mode, map[string]int{"pd": 1, "kv": 1, "db": 0, "tiflash": 0})
		cluster2.portOffset = 10000
		defer cluster2.stop()
		cluster2.start()

		var pdEndpoints []string
		warmUpCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		for {
			ep1, ep2 := cluster1.pdEndpoints(), cluster2.pdEndpoints()
			if len(ep1) == 1 && len(ep2) == 1 {
				id1, id2 := fetchClusterID(warmUpCtx, ep1), fetchClusterID(warmUpCtx, ep2)
				if id1 != 0 && id2 != 0 && id1 != id2 {
					pdEndpoints = []string{ep1[0], ep2[0]}
					break
				}
			}
			re.NoError(warmUpCtx.Err(), "clusters don't serve distinct cluster IDs")
			time.Sleep(500 * time.Millisecond)
		}

		// Try to create a client with the mixed endpoints.
		cli, err := pd.NewClientWithContext(
			ctx, caller.TestComponent, pdEndpoints,
			pd.SecurityOption{}, opt.WithMaxErrorRetry(1),
		)
		if err == nil {
			cli.Close()
		}
		re.Error(err)
		re.Contains(err.Error(), "unmatched cluster id")
	})
}

// fetchClusterID returns 0 if the cluster is not ready to serve.
func fetchClusterID(ctx context.Context, endpoints []string) uint64 {
	cli, err := pd.NewClientWithContext(
		ctx, caller.TestComponent, endpoints,
		pd.SecurityOption{}, opt.WithMaxErrorRetry(1),
	)
	if err != nil {
		return 0
	}
	defer cli.Close()
	return cli.GetClusterID(ctx)
}
