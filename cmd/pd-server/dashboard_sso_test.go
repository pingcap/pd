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

package main

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	jose "github.com/go-jose/go-jose/v4"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/tikv/pd/pkg/utils/testutil"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

func TestDashboardSSORSAKeyLimit(t *testing.T) {
	small, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	large, err := rsa.GenerateKey(rand.Reader, 8192)
	require.NoError(t, err)

	n := new(big.Int).Lsh(big.NewInt(1), 8192)
	n.SetBit(n, 0, 1)
	oversized := &rsa.PublicKey{N: n, E: 65537}

	// go-oidc skips unsupported keys in a JWKS; parsing the key directly checks the limit.
	t.Run("8193-bit JWK is rejected", func(t *testing.T) {
		raw, err := json.Marshal(jose.JSONWebKey{Key: oversized})
		require.NoError(t, err)
		var key jose.JSONWebKey
		require.ErrorIs(t, json.Unmarshal(raw, &key), jose.ErrUnsupportedKeyType)
	})

	for _, tc := range []struct {
		name       string
		signingKey *rsa.PrivateKey
		extraKey   *rsa.PublicKey
	}{
		{name: "2048-bit signing key", signingKey: small},
		{name: "8192-bit signing key", signingKey: large},
		{name: "2048-bit signer and unused 8192-bit key", signingKey: small, extraKey: &large.PublicKey},
		{name: "2048-bit signer and unused 8193-bit key", signingKey: small, extraKey: oversized},
	} {
		t.Run(tc.name, func(t *testing.T) {
			keys := []jose.JSONWebKey{{Key: &tc.signingKey.PublicKey, KeyID: "signing", Algorithm: "RS256", Use: "sig"}}
			if tc.extraKey != nil {
				keys = append(keys, jose.JSONWebKey{Key: tc.extraKey, KeyID: "unused", Algorithm: "RS256", Use: "sig"})
			}
			jwks, err := json.Marshal(jose.JSONWebKeySet{Keys: keys})
			require.NoError(t, err)
			provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write(jwks)
			}))
			t.Cleanup(provider.Close)

			claims, err := json.Marshal(map[string]any{
				"iss": provider.URL,
				"aud": "dashboard",
				"sub": "dashboard-user",
				"exp": time.Now().Add(time.Hour).Unix(),
			})
			require.NoError(t, err)
			signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: tc.signingKey},
				(&jose.SignerOptions{}).WithHeader("kid", "signing"))
			require.NoError(t, err)
			signed, err := signer.Sign(claims)
			require.NoError(t, err)
			raw, err := signed.CompactSerialize()
			require.NoError(t, err)

			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			verifier := oidc.NewVerifier(provider.URL, oidc.NewRemoteKeySet(ctx, provider.URL), &oidc.Config{
				ClientID: "dashboard", SupportedSigningAlgs: []string{"RS256"},
			})
			token, err := verifier.Verify(ctx, raw)
			require.NoError(t, err)
			require.Equal(t, "dashboard-user", token.Subject)
		})
	}
}
