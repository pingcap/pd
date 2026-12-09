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

package handoff

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
)

const (
	// PDPath is deliberately new: an older binary returns 404.
	PDPath = "/pd/api/v2/ms/tso/handoff"
	// TSOPath reports this node's support without redirecting to its primary.
	TSOPath = "/tso/api/v1/handoff"
)

// Capability reports local protocol observation and allocator preparation.
type Capability struct {
	Version  int       `json:"version"`
	APIMode  bool      `json:"api-mode"`
	Prepared bool      `json:"prepared"`
	Serving  bool      `json:"serving"`
	State    *Snapshot `json:"state"`
}

// Probe refuses unknown versions, old nodes and nodes that have not installed
// the current allocation gate. The caller supplies its existing TLS HTTP client.
func Probe(ctx context.Context, client *http.Client, address, path, scheme string, current *Snapshot) (*Capability, error) {
	if !strings.Contains(address, "://") {
		address = scheme + "://" + address
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(address, "/")+path, nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("TSO handoff capability at %s: HTTP %d", address, resp.StatusCode)
	}
	var capability Capability
	if err := json.NewDecoder(io.LimitReader(resp.Body, 16<<10)).Decode(&capability); err != nil {
		return nil, err
	}
	if capability.Version != Version || !capability.APIMode {
		return nil, ErrUnsupported
	}
	if current != nil && (capability.State == nil || capability.State.Revision != current.Revision) {
		return nil, ErrPaused
	}
	return &capability, nil
}
