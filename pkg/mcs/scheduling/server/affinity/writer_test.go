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
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/tikv/pd/pkg/schedule/affinity"
)

func TestTargetWriterFailures(t *testing.T) {
	for _, tc := range []struct {
		name, body, wantError string
		status                int
		written               []string
	}{
		{name: "not found", status: http.StatusNotFound, body: "404 page not found", wantError: "404 Not Found 404 page not found"},
		{name: "validation error", status: http.StatusBadRequest, body: "invalid target", wantError: "400 Bad Request invalid target"},
		{name: "internal error", status: http.StatusInternalServerError, body: "rejected", wantError: "500 Internal Server Error rejected"},
		{name: "unavailable", status: http.StatusServiceUnavailable, body: "rejected", wantError: "503 Service Unavailable rejected"},
		{name: "partial commit", status: http.StatusInternalServerError, body: `{"written_group_ids":["g"],"error":"transaction failed"}`, wantError: "500 Internal Server Error", written: []string{"g"}},
		{name: "invalid response", status: http.StatusOK, body: "invalid JSON", wantError: "decode affinity group targets response"},
		{name: "timeout", wantError: "context deadline exceeded"},
		{name: "unreachable", wantError: "connect"},
		{name: "no leader", wantError: "PD leader is not found"},
		{name: "canceled", wantError: "context canceled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				_, _ = io.Copy(io.Discard, r.Body)
				if tc.name == "timeout" || tc.name == "canceled" {
					<-r.Context().Done()
					return
				}
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			t.Cleanup(server.Close)
			if tc.name == "unreachable" {
				server.Close()
			}
			failures := 0
			writer := NewTargetWriter(http.DefaultClient, func() (string, error) {
				if tc.name == "no leader" {
					return "", errors.New(tc.wantError)
				}
				return server.URL + "/", nil
			}, func() { failures++ })
			writer.timeout = 100 * time.Millisecond
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.name == "canceled" {
				cancel()
			}
			result, err := writer.WriteGroupTargets(ctx, []affinity.GroupTarget{{Expected: affinity.Group{ID: "g"}, LeaderStoreID: 1, VoterStoreIDs: []uint64{1}}})
			re.ErrorContains(err, tc.wantError)
			re.Equal(tc.written, result.WrittenGroupIDs)
			re.Equal(1, failures)
			re.Equal(tc.name == "no leader", errors.Is(err, affinity.ErrTargetWriterNotReady))
			re.Equal(tc.name == "validation error", errors.Is(err, affinity.ErrTargetWriteRejected))
			if tc.name == "no leader" {
				re.Zero(requests.Load())
			}
		})
	}
}

type targetTransport func(*http.Request) (*http.Response, error)

func (f targetTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestTargetWriterBatchTimeout(t *testing.T) {
	for _, size := range []int{1, 120} {
		client := &http.Client{Transport: targetTransport(func(r *http.Request) (*http.Response, error) {
			deadline, ok := r.Context().Deadline()
			require.True(t, ok)
			require.WithinDuration(t, time.Now().Add(writeTimeout), deadline, time.Second)
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"written_group_ids":["g"]}`))}, nil
		})}
		writer := NewTargetWriter(client, func() (string, error) { return "http://pd", nil }, func() { t.Fatal("unexpected write failure") })
		result, err := writer.WriteGroupTargets(t.Context(), make([]affinity.GroupTarget, size))
		require.NoError(t, err)
		require.Equal(t, []string{"g"}, result.WrittenGroupIDs)
	}
}
