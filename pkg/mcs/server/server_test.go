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

package server

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func TestCloseBackendClients(t *testing.T) {
	t.Run("no clients", func(t *testing.T) {
		NewBaseServer(context.Background()).CloseBackendClients()
	})
	t.Run("initialized clients", func(t *testing.T) {
		server := NewBaseServer(context.Background())
		client := clientv3.NewCtxClient(context.Background())
		defer client.Close()
		transport := &idleConnectionTransport{}
		server.SetEtcdClient(client)
		server.SetHTTPClient(&http.Client{Transport: transport})
		server.CloseBackendClients()
		select {
		case <-client.Ctx().Done():
		default:
			t.Fatal("etcd client context was not canceled")
		}
		require.True(t, transport.closed)
	})
}

type idleConnectionTransport struct{ closed bool }

func (*idleConnectionTransport) RoundTrip(*http.Request) (*http.Response, error) {
	panic("unexpected HTTP request")
}
func (t *idleConnectionTransport) CloseIdleConnections() { t.closed = true }
