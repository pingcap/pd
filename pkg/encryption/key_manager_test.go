// Copyright 2020 TiKV Project Authors.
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

package encryption

import (
	"context"
	"encoding/hex"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/goleak"

	"github.com/pingcap/kvproto/pkg/encryptionpb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/election"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/utils/typeutil"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

// #nosec G101
const (
	testMasterKey       = "8fd7e3e917c170d92f3e51a981dd7bc8fba11f3df7d8df994842f6e86f69b530"
	testMasterKey2      = "8fd7e3e917c170d92f3e51a981dd7bc8fba11f3df7d8df994842f6e86f69b531"
	testCiphertextKey   = "8fd7e3e917c170d92f3e51a981dd7bc8fba11f3df7d8df994842f6e86f69b532"
	testDataKey         = "be798242dde0c40d9a65cdbc36c1c9ac"
	testKeyCreationTime = 1601679533
)

func getTestDataKey(re *require.Assertions) []byte {
	key, err := hex.DecodeString(testDataKey)
	re.NoError(err)
	return key
}

func newTestEtcd(t *testing.T) (client *clientv3.Client) {
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	t.Cleanup(func() {
		clean()
	})
	return client
}

func newTestKeyFile(t *testing.T, re *require.Assertions, key ...string) (keyFilePath string) {
	testKey := testMasterKey
	for _, k := range key {
		testKey = k
	}

	keyFilePath = filepath.Join(t.TempDir(), "key")
	err := os.WriteFile(keyFilePath, []byte(testKey), 0600)
	re.NoError(err)

	return keyFilePath
}

func newTestLeader(re *require.Assertions, client *clientv3.Client) *election.Leadership {
	leader := election.NewLeadership(client, "test_leader", "test", "test_member")
	timeout := int64(30000000) // about a year.
	err := leader.Campaign(timeout, "")
	re.NoError(err)
	return leader
}

func checkMasterKeyMeta(re *require.Assertions, value []byte, meta *encryptionpb.MasterKey, ciphertextKey []byte) {
	content := &encryptionpb.EncryptedContent{}
	err := content.Unmarshal(value)
	re.NoError(err)
	re.True(proto.Equal(content.MasterKey, meta))
	re.Equal(content.CiphertextKey, ciphertextKey)
}

func TestNewKeyManagerBasic(t *testing.T) {
	re := require.New(t)
	// Initialize.
	client := newTestEtcd(t)
	// Use default config.
	config := &Config{}
	err := config.Adjust()
	re.NoError(err)
	// Create the key manager.
	m, err := NewManager(client, config)
	re.NoError(err)
	// Check config.
	re.Equal(encryptionpb.EncryptionMethod_PLAINTEXT, m.method)
	re.NotNil(m.masterKeyMeta.GetPlaintext())
	// Check loaded keys.
	re.Nil(m.keys.Load())
	// Check etcd KV.
	value, err := etcdutil.GetValue(client, EncryptionKeysPath)
	re.NoError(err)
	re.Nil(value)
}

func TestNewKeyManagerWithCustomConfig(t *testing.T) {
	re := require.New(t)
	// Initialize.
	client := newTestEtcd(t)
	keyFile := newTestKeyFile(t, re)
	// Custom config
	rotatePeriod, err := time.ParseDuration("100h")
	re.NoError(err)
	config := &Config{
		DataEncryptionMethod:  "aes128-ctr",
		DataKeyRotationPeriod: typeutil.NewDuration(rotatePeriod),
		MasterKey: MasterKeyConfig{
			Type: "file",
			MasterKeyFileConfig: MasterKeyFileConfig{
				FilePath: keyFile,
			},
		},
	}
	err = config.Adjust()
	re.NoError(err)
	// Create the key manager.
	m, err := NewManager(client, config)
	re.NoError(err)
	// Check config.
	re.Equal(encryptionpb.EncryptionMethod_AES128_CTR, m.method)
	re.Equal(rotatePeriod, m.dataKeyRotationPeriod)
	re.NotNil(m.masterKeyMeta)
	keyFileMeta := m.masterKeyMeta.GetFile()
	re.NotNil(keyFileMeta)
	re.Equal(config.MasterKey.FilePath, keyFileMeta.Path)
	// Check loaded keys.
	re.Nil(m.keys.Load())
	// Check etcd KV.
	value, err := etcdutil.GetValue(client, EncryptionKeysPath)
	re.NoError(err)
	re.Nil(value)
}

func TestNewKeyManagerLoadKeys(t *testing.T) {
	re := require.New(t)
	// Initialize.
	client := newTestEtcd(t)
	keyFile := newTestKeyFile(t, re)
	leadership := newTestLeader(re, client)
	// Use default config.
	config := &Config{}
	err := config.Adjust()
	re.NoError(err)
	// Store initial keys in etcd.
	masterKeyMeta := newTestMasterKey(keyFile)
	keys := newTestKeyDictionary(re, testKeyCreationTime, true)
	err = saveKeys(leadership, masterKeyMeta, keys, defaultKeyManagerHelper())
	re.NoError(err)
	// Create the key manager.
	m, err := NewManager(client, config)
	re.NoError(err)
	// Check config.
	re.Equal(encryptionpb.EncryptionMethod_PLAINTEXT, m.method)
	re.NotNil(m.masterKeyMeta.GetPlaintext())
	// Check loaded keys.
	re.True(proto.Equal(m.keys.Load().(*encryptionpb.KeyDictionary), keys))
	// Check etcd KV.
	requireStoredKeyDictionaryEqual(t, client, keys)
}

func TestGetCurrentKey(t *testing.T) {
	re := require.New(t)
	// Initialize.
	client := newTestEtcd(t)
	// Use default config.
	config := &Config{}
	err := config.Adjust()
	re.NoError(err)
	// Create the key manager.
	m, err := NewManager(client, config)
	re.NoError(err)
	// Test encryption disabled.
	currentKeyID, currentKey, err := m.GetCurrentKey()
	re.NoError(err)
	re.Equal(uint64(disableEncryptionKeyID), currentKeyID)
	re.Nil(currentKey)
	// Test normal case.
	keys := newTestKeyDictionary(re, testKeyCreationTime, true)
	m.keys.Store(keys)
	currentKeyID, currentKey, err = m.GetCurrentKey()
	re.NoError(err)
	re.Equal(keys.CurrentKeyId, currentKeyID)
	re.True(proto.Equal(currentKey, keys.Keys[keys.CurrentKeyId]))
	// Test current key missing.
	keys = &encryptionpb.KeyDictionary{
		CurrentKeyId: 123,
		Keys:         make(map[uint64]*encryptionpb.DataKey),
	}
	m.keys.Store(keys)
	_, _, err = m.GetCurrentKey()
	re.Error(err)
}

func TestGetKey(t *testing.T) {
	re := require.New(t)
	// Initialize.
	client := newTestEtcd(t)
	keyFile := newTestKeyFile(t, re)
	leadership := newTestLeader(re, client)
	// Store initial keys in etcd.
	masterKeyMeta := newTestMasterKey(keyFile)
	keys := newTestKeyDictionary(re, testKeyCreationTime, true)
	keys.Keys[456] = &encryptionpb.DataKey{
		Key:          getTestDataKey(re),
		Method:       encryptionpb.EncryptionMethod_AES128_CTR,
		CreationTime: testKeyCreationTime + 1,
	}
	err := saveKeys(leadership, masterKeyMeta, keys, defaultKeyManagerHelper())
	re.NoError(err)
	// Use default config.
	config := &Config{}
	err = config.Adjust()
	re.NoError(err)
	// Create the key manager.
	m, err := NewManager(client, config)
	re.NoError(err)
	// Get existing key.
	key, err := m.GetKey(uint64(123))
	re.NoError(err)
	re.True(proto.Equal(key, keys.Keys[123]))
	// Get key that require a reload.
	// Deliberately cancel watcher, delete a key and check if it has reloaded.
	loadedKeys := m.keys.Load().(*encryptionpb.KeyDictionary)
	newLoadedKeys := typeutil.DeepClone(loadedKeys, core.KeyDictionaryFactory)

	delete(newLoadedKeys.Keys, 456)
	m.keys.Store(newLoadedKeys)
	m.mu.keysRevision = 0
	key, err = m.GetKey(uint64(456))
	re.NoError(err)
	re.True(proto.Equal(key, keys.Keys[456]))
	re.True(proto.Equal(m.keys.Load().(*encryptionpb.KeyDictionary), keys))
	// Get non-existing key.
	_, err = m.GetKey(uint64(789))
	re.Error(err)
}

func TestLoadKeyEmpty(t *testing.T) {
	re := require.New(t)
	// Initialize.
	client := newTestEtcd(t)
	keyFile := newTestKeyFile(t, re)
	leadership := newTestLeader(re, client)
	// Store initial keys in etcd.
	masterKeyMeta := newTestMasterKey(keyFile)
	keys := newTestKeyDictionary(re, testKeyCreationTime, true)
	err := saveKeys(leadership, masterKeyMeta, keys, defaultKeyManagerHelper())
	re.NoError(err)
	// Use default config.
	config := &Config{}
	err = config.Adjust()
	re.NoError(err)
	// Create the key manager.
	m, err := NewManager(client, config)
	re.NoError(err)
	// Simulate keys get deleted.
	_, err = client.Delete(context.Background(), EncryptionKeysPath)
	re.NoError(err)
	re.Error(m.loadKeys())
}

func TestWatcher(t *testing.T) {
	re := require.New(t)
	// Initialize.
	ctx := t.Context()
	env := newLeadershipTestEnv(t)
	// Listen on watcher event
	watchStarted := make(chan struct{})
	notifyWatchStarted := sync.OnceFunc(func() { close(watchStarted) })
	env.helper.tick = func(ticker *time.Ticker) <-chan time.Time {
		notifyWatchStarted()
		return ticker.C
	}
	reloadEvent := env.watchReloads()
	// Use default config.
	config := &Config{}
	m := env.newManager(t, config)
	go m.StartBackgroundLoop(ctx)
	_, err := m.GetKey(123)
	re.Error(err)
	_, err = m.GetKey(456)
	re.Error(err)
	// Update keys in etcd
	masterKeyMeta := newTestMasterKey(env.keyFile)
	keys := newTestKeyDictionary(re, testKeyCreationTime, true)
	select {
	case <-watchStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("encryption key watcher did not start")
	}
	err = saveKeys(env.leadership, masterKeyMeta, keys, defaultKeyManagerHelper())
	re.NoError(err)
	<-reloadEvent
	key, err := m.GetKey(123)
	re.NoError(err)
	re.True(proto.Equal(key, keys.Keys[123]))
	_, err = m.GetKey(456)
	re.Error(err)
	// Update again
	keys = newTestKeyDictionary(re, testKeyCreationTime, true)
	keys.CurrentKeyId = 456
	keys.Keys[456] = &encryptionpb.DataKey{
		Key:          getTestDataKey(re),
		Method:       encryptionpb.EncryptionMethod_AES128_CTR,
		CreationTime: testKeyCreationTime + 1,
	}
	err = saveKeys(env.leadership, masterKeyMeta, keys, defaultKeyManagerHelper())
	re.NoError(err)
	<-reloadEvent
	key, err = m.GetKey(123)
	re.NoError(err)
	re.True(proto.Equal(key, keys.Keys[123]))
	key, err = m.GetKey(456)
	re.NoError(err)
	re.True(proto.Equal(key, keys.Keys[456]))
}

func TestSetLeadershipWithEncryptionOff(t *testing.T) {
	re := require.New(t)
	// Initialize.
	client := newTestEtcd(t)
	// Use default config.
	config := &Config{}
	err := config.Adjust()
	re.NoError(err)
	// Create the key manager.
	m, err := NewManager(client, config)
	re.NoError(err)
	re.Nil(m.keys.Load())
	// Set leadership
	leadership := newTestLeader(re, client)
	err = m.SetLeadership(leadership)
	re.NoError(err)
	// Check encryption stays off.
	re.Nil(m.keys.Load())
	value, err := etcdutil.GetValue(client, EncryptionKeysPath)
	re.NoError(err)
	re.Nil(value)
}

func TestSetLeadershipWithEncryptionEnabling(t *testing.T) {
	re := require.New(t)
	// Initialize.
	ctx := t.Context()
	env := newLeadershipTestEnv(t)
	reloadEvent := env.watchReloads()
	// Config with encryption on.
	config := newTestFileKeyConfig(methodAes128Ctr, env.keyFile)
	m := env.newManager(t, config)
	re.Nil(m.keys.Load())
	env.startAndSetLeadership(ctx, t, m)
	// Check encryption is on and persisted.
	<-reloadEvent
	re.NotNil(m.keys.Load())
	currentKeyID, currentKey, err := m.GetCurrentKey()
	re.NoError(err)
	method, err := config.GetMethod()
	re.NoError(err)
	re.Equal(method, currentKey.Method)
	loadedKeys := m.keys.Load().(*encryptionpb.KeyDictionary)
	re.True(proto.Equal(loadedKeys.Keys[currentKeyID], currentKey))
	requireStoredKeyDictionaryEqual(t, env.client, loadedKeys)
}

func TestSetLeadershipWithExistingKey(t *testing.T) {
	tests := []struct {
		name            string
		method          string
		rotationPeriod  string
		now             int64
		wasExposed      bool
		changeMasterKey bool
		wantMethod      encryptionpb.EncryptionMethod
		wantKeyLength   int
		checkCurrentKey func(*require.Assertions, *encryptionpb.DataKey, time.Time)
	}{
		{
			name:          "encryption-method-changed",
			method:        methodAes256Ctr,
			now:           testKeyCreationTime,
			wantMethod:    encryptionpb.EncryptionMethod_AES256_CTR,
			wantKeyLength: 32,
		},
		{
			name:          "current-key-exposed",
			method:        methodAes128Ctr,
			now:           testKeyCreationTime,
			wasExposed:    true,
			wantMethod:    encryptionpb.EncryptionMethod_AES128_CTR,
			wantKeyLength: 16,
			checkCurrentKey: func(re *require.Assertions, key *encryptionpb.DataKey, _ time.Time) {
				re.False(key.WasExposed)
			},
		},
		{
			name:           "current-key-expired",
			method:         methodAes128Ctr,
			rotationPeriod: "100s",
			now:            testKeyCreationTime + 101,
			wantMethod:     encryptionpb.EncryptionMethod_AES128_CTR,
			wantKeyLength:  16,
			checkCurrentKey: func(re *require.Assertions, key *encryptionpb.DataKey, now time.Time) {
				re.False(key.WasExposed)
				re.Equal(uint64(now.Unix()), key.CreationTime)
			},
		},
		{
			name:            "master-key-changed",
			method:          methodAes128Ctr,
			now:             testKeyCreationTime,
			changeMasterKey: true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			re := require.New(t)
			ctx := t.Context()
			env := newLeadershipTestEnv(t)
			env.helper.now = func() time.Time { return time.Unix(test.now, 0) }
			reloadEvent := env.watchReloads()

			keys := newTestKeyDictionary(re, testKeyCreationTime, test.wasExposed)
			re.NoError(saveKeys(env.leadership, newTestMasterKey(env.keyFile), keys, defaultKeyManagerHelper()))
			config := newTestFileKeyConfig(test.method, env.keyFile)
			if test.rotationPeriod != "" {
				rotationPeriod, err := time.ParseDuration(test.rotationPeriod)
				re.NoError(err)
				config.DataKeyRotationPeriod = typeutil.NewDuration(rotationPeriod)
			}
			if test.changeMasterKey {
				config.MasterKey.FilePath = newTestKeyFile(t, re, testMasterKey2)
			}
			m := env.newManager(t, config)
			re.True(proto.Equal(m.keys.Load().(*encryptionpb.KeyDictionary), keys))

			env.startAndSetLeadership(ctx, t, m)
			<-reloadEvent
			if test.changeMasterKey {
				re.True(proto.Equal(m.keys.Load().(*encryptionpb.KeyDictionary), keys))
				storedValue := requireStoredKeyDictionaryEqual(t, env.client, keys)
				meta, err := config.GetMasterKeyMeta()
				re.NoError(err)
				checkMasterKeyMeta(re, storedValue, meta, nil)
				return
			}

			re.NotNil(m.keys.Load())
			currentKeyID, currentKey, err := m.GetCurrentKey()
			re.NoError(err)
			re.Equal(test.wantMethod, currentKey.Method)
			re.Len(currentKey.Key, test.wantKeyLength)
			if test.checkCurrentKey != nil {
				test.checkCurrentKey(re, currentKey, env.helper.now())
			}
			loadedKeys := m.keys.Load().(*encryptionpb.KeyDictionary)
			re.Equal(currentKeyID, loadedKeys.CurrentKeyId)
			re.True(proto.Equal(loadedKeys.Keys[123], keys.Keys[123]))
			requireStoredKeyDictionaryEqual(t, env.client, loadedKeys)
		})
	}
}

func TestPlaintextMasterKeyStartupCompatibility(t *testing.T) {
	re := require.New(t)
	client := newTestEtcd(t)
	leadership := newTestLeader(re, client)
	keyFile := newTestKeyFile(t, re)
	plaintextMaster := &encryptionpb.MasterKey{
		Backend: &encryptionpb.MasterKey_Plaintext{Plaintext: &encryptionpb.MasterKeyPlaintext{}},
	}
	for _, method := range []string{methodAes128Ctr, methodAes192Ctr, methodAes256Ctr} {
		for _, masterType := range []string{"", masterKeyTypePlaintext} {
			for _, state := range []string{"missing", "empty", "disabled", "missing-current", "plaintext-current", "active-aes", "protected-aes"} {
				t.Run(method+"/"+masterType+"/"+state, func(t *testing.T) {
					re := require.New(t)
					_, err := client.Delete(t.Context(), EncryptionKeysPath)
					re.NoError(err)
					if state != "missing" {
						keys := newTestKeyDictionary(re, 0, true)
						switch state {
						case "empty":
							keys = &encryptionpb.KeyDictionary{}
						case "disabled":
							keys.CurrentKeyId = disableEncryptionKeyID
						case "missing-current":
							keys.CurrentKeyId = 456
						case "plaintext-current":
							keys.Keys[123].Method = encryptionpb.EncryptionMethod_PLAINTEXT
						}
						meta := plaintextMaster
						if state == "protected-aes" {
							meta = newTestMasterKey(keyFile)
						}
						re.NoError(saveKeys(leadership, meta, keys, defaultKeyManagerHelper()))
					}
					before, err := etcdutil.GetValue(client, EncryptionKeysPath)
					re.NoError(err)
					config := &Config{DataEncryptionMethod: method, MasterKey: MasterKeyConfig{Type: masterType}}
					re.NoError(config.Adjust())
					m, err := NewManager(client, config)
					if state == "active-aes" {
						re.NoError(err)
						id, key, err := m.GetCurrentKey()
						re.NoError(err)
						re.Equal(uint64(123), id)
						re.Equal(getTestDataKey(re), key.Key)
					} else {
						re.ErrorContains(err, "data encryption requires a file or KMS master key")
						re.Nil(m)
					}
					after, err := etcdutil.GetValue(client, EncryptionKeysPath)
					re.NoError(err)
					re.Equal(before, after)
				})
			}
		}
	}
}

func TestMigratePlaintextKeyDictionary(t *testing.T) {
	re := require.New(t)
	client := newTestEtcd(t)
	leadership := newTestLeader(re, client)
	keyFile := newTestKeyFile(t, re)
	keys := newTestKeyDictionary(re, uint64(time.Now().Unix()), false)
	plaintextMaster := &encryptionpb.MasterKey{
		Backend: &encryptionpb.MasterKey_Plaintext{Plaintext: &encryptionpb.MasterKeyPlaintext{}},
	}
	re.NoError(saveKeys(leadership, plaintextMaster, keys, defaultKeyManagerHelper()))
	re.True(keys.Keys[123].WasExposed)

	// Upgrade with the unchanged legacy config before introducing a protected master key.
	legacyConfig := &Config{DataEncryptionMethod: methodAes128Ctr}
	re.NoError(legacyConfig.Adjust())
	legacy, err := NewManager(client, legacyConfig)
	re.NoError(err)
	re.NoError(legacy.SetLeadership(leadership))
	legacyID, legacyKey, err := legacy.GetCurrentKey()
	re.NoError(err)
	re.True(legacyKey.WasExposed)
	restartedLegacy, err := NewManager(client, legacyConfig)
	re.NoError(err)
	key, err := restartedLegacy.GetKey(legacyID)
	re.NoError(err)
	re.True(proto.Equal(legacyKey, key))

	config := &Config{
		DataEncryptionMethod: methodAes128Ctr,
		MasterKey: MasterKeyConfig{
			Type:                masterKeyTypeFile,
			MasterKeyFileConfig: MasterKeyFileConfig{FilePath: keyFile},
		},
	}
	re.NoError(config.Adjust())
	m, err := NewManager(client, config)
	re.NoError(err)
	oldKey, err := m.GetKey(123)
	re.NoError(err)
	re.True(proto.Equal(keys.Keys[123], oldKey))
	re.NoError(m.SetLeadership(leadership))
	currentID, currentKey, err := m.GetCurrentKey()
	re.NoError(err)
	re.NotEqual(uint64(123), currentID)
	re.False(currentKey.WasExposed)

	resp, err := etcdutil.EtcdKVGet(client, EncryptionKeysPath)
	re.NoError(err)
	re.Len(resp.Kvs, 1)
	content := &encryptionpb.EncryptedContent{}
	re.NoError(content.Unmarshal(resp.Kvs[0].Value))
	re.Equal(keyFile, content.MasterKey.GetFile().GetPath())
	storedKeys, err := extractKeysFromKV(resp.Kvs[0], defaultKeyManagerHelper())
	re.NoError(err)
	re.Equal(currentID, storedKeys.CurrentKeyId)
	re.True(proto.Equal(keys.Keys[123], storedKeys.Keys[123]))

	restarted, err := NewManager(client, config)
	re.NoError(err)
	oldKey, err = restarted.GetKey(123)
	re.NoError(err)
	re.True(proto.Equal(keys.Keys[123], oldKey))
	keyID, key, err := restarted.GetCurrentKey()
	re.NoError(err)
	re.Equal(currentID, keyID)
	re.True(proto.Equal(currentKey, key))
	legacyKeyAfterMigration, err := restarted.GetKey(legacyID)
	re.NoError(err)
	re.True(proto.Equal(legacyKey, legacyKeyAfterMigration))
	// A stale plaintext config must not undo the master-key migration on restart.
	_, err = NewManager(client, legacyConfig)
	re.ErrorContains(err, "data encryption requires a file or KMS master key")
}

func TestSetLeadershipMasterKeyWithCiphertextKey(t *testing.T) {
	re := require.New(t)
	// Initialize.
	env := newLeadershipTestEnv(t)
	// Mock time
	env.helper.now = func() time.Time { return time.Unix(testKeyCreationTime, 0) }
	// mock NewMasterKey
	newMasterKeyCalled := 0
	outputMasterKey, err := hex.DecodeString(testMasterKey)
	re.NoError(err)
	outputCiphertextKey, err := hex.DecodeString(testCiphertextKey)
	re.NoError(err)
	env.helper.newMasterKey = func(
		_ *encryptionpb.MasterKey,
		ciphertext []byte,
	) (*MasterKey, error) {
		if newMasterKeyCalled < 2 {
			// initial load and save. no ciphertextKey
			re.Nil(ciphertext)
		} else if newMasterKeyCalled == 2 {
			// called by loadKeys after saveKeys
			re.Equal(ciphertext, outputCiphertextKey)
		}
		newMasterKeyCalled += 1
		return NewCustomMasterKeyForTest(outputMasterKey, outputCiphertextKey), nil
	}
	// Update keys in etcd
	masterKeyMeta := newTestMasterKey(env.keyFile)
	keys := newTestKeyDictionary(re, testKeyCreationTime, false)
	err = saveKeys(env.leadership, masterKeyMeta, keys, defaultKeyManagerHelper())
	re.NoError(err)
	// Config with a different master key.
	config := newTestFileKeyConfig(methodAes128Ctr, env.keyFile)
	m := env.newManager(t, config)
	re.True(proto.Equal(m.keys.Load().(*encryptionpb.KeyDictionary), keys))
	re.NoError(m.SetLeadership(env.leadership))
	re.Equal(3, newMasterKeyCalled)
	// Check if keys are the same
	re.True(proto.Equal(m.keys.Load().(*encryptionpb.KeyDictionary), keys))
	storedValue := requireStoredKeyDictionaryEqual(t, env.client, keys)
	meta, err := config.GetMasterKeyMeta()
	re.NoError(err)
	// Check ciphertext key is stored with keys.
	checkMasterKeyMeta(re, storedValue, meta, outputCiphertextKey)
}

func TestSetLeadershipWithEncryptionDisabling(t *testing.T) {
	re := require.New(t)
	// Initialize.
	ctx := t.Context()
	env := newLeadershipTestEnv(t)
	reloadEvent := env.watchReloads()
	// Update keys in etcd
	masterKeyMeta := newTestMasterKey(env.keyFile)
	keys := newTestKeyDictionary(re, testKeyCreationTime, false)
	err := saveKeys(env.leadership, masterKeyMeta, keys, defaultKeyManagerHelper())
	re.NoError(err)
	// Use default config.
	config := &Config{}
	m := env.newManager(t, config)
	re.True(proto.Equal(m.keys.Load().(*encryptionpb.KeyDictionary), keys))
	env.startAndSetLeadership(ctx, t, m)
	// Check encryption is disabled
	<-reloadEvent
	expectedKeys := typeutil.DeepClone(keys, core.KeyDictionaryFactory)
	expectedKeys.CurrentKeyId = disableEncryptionKeyID
	expectedKeys.Keys[123].WasExposed = true
	re.True(proto.Equal(m.keys.Load().(*encryptionpb.KeyDictionary), expectedKeys))
	requireStoredKeyDictionaryEqual(t, env.client, expectedKeys)
}

func TestKeyRotation(t *testing.T) {
	re := require.New(t)
	// Initialize.
	ctx := t.Context()
	env := newLeadershipTestEnv(t)
	// Mock time
	mockNow := int64(testKeyCreationTime)
	env.helper.now = func() time.Time { return time.Unix(atomic.LoadInt64(&mockNow), 0) }
	mockTick := make(chan time.Time)
	env.helper.tick = func(_ *time.Ticker) <-chan time.Time { return mockTick }
	reloadEvent := env.watchReloads()
	// Listen on ticker event
	tickerEvent := make(chan struct{}, 10)
	env.helper.eventAfterTicker = func() {
		var e struct{}
		tickerEvent <- e
	}
	// Update keys in etcd
	masterKeyMeta := newTestMasterKey(env.keyFile)
	keys := newTestKeyDictionary(re, testKeyCreationTime, false)
	err := saveKeys(env.leadership, masterKeyMeta, keys, defaultKeyManagerHelper())
	re.NoError(err)
	// Config with 100s rotation period.
	rotationPeriod, err := time.ParseDuration("100s")
	re.NoError(err)
	config := newTestFileKeyConfig(methodAes128Ctr, env.keyFile)
	config.DataKeyRotationPeriod = typeutil.NewDuration(rotationPeriod)
	m := env.newManager(t, config)
	re.True(proto.Equal(m.keys.Load().(*encryptionpb.KeyDictionary), keys))
	env.startAndSetLeadership(ctx, t, m)
	// Check keys
	re.True(proto.Equal(m.keys.Load().(*encryptionpb.KeyDictionary), keys))
	requireStoredKeyDictionaryEqual(t, env.client, keys)
	// Advance time and trigger ticker
	atomic.AddInt64(&mockNow, int64(101))
	mockTick <- time.Unix(atomic.LoadInt64(&mockNow), 0)
	<-tickerEvent
	<-reloadEvent
	// Check key is rotated.
	currentKeyID, currentKey, err := m.GetCurrentKey()
	re.NoError(err)
	re.NotEqual(uint64(123), currentKeyID)
	re.Equal(encryptionpb.EncryptionMethod_AES128_CTR, currentKey.Method)
	re.Len(currentKey.Key, 16)
	re.Equal(uint64(mockNow), currentKey.CreationTime)
	re.False(currentKey.WasExposed)
	loadedKeys := m.keys.Load().(*encryptionpb.KeyDictionary)
	re.Equal(currentKeyID, loadedKeys.CurrentKeyId)
	re.True(proto.Equal(loadedKeys.Keys[123], keys.Keys[123]))
	re.True(proto.Equal(loadedKeys.Keys[currentKeyID], currentKey))
	requireStoredKeyDictionaryEqual(t, env.client, loadedKeys)
}

func TestKeyRotationConflict(t *testing.T) {
	re := require.New(t)
	// Initialize.
	ctx := t.Context()
	env := newLeadershipTestEnv(t)
	// Mock time
	mockNow := int64(testKeyCreationTime)
	env.helper.now = func() time.Time { return time.Unix(atomic.LoadInt64(&mockNow), 0) }
	mockTick := make(chan time.Time, 10)
	env.helper.tick = func(_ *time.Ticker) <-chan time.Time { return mockTick }
	// Listen on ticker event
	tickerEvent := make(chan struct{}, 10)
	env.helper.eventAfterTicker = func() {
		var e struct{}
		tickerEvent <- e
	}
	// Listen on leader check event
	shouldResetLeader := int32(0)
	env.helper.eventAfterLeaderCheckSuccess = func() {
		if atomic.LoadInt32(&shouldResetLeader) != 0 {
			env.leadership.Reset()
		}
	}
	// Listen on save key failure event
	shouldListenSaveKeysFailure := int32(0)
	saveKeysFailureEvent := make(chan struct{}, 10)
	env.helper.eventSaveKeysFailure = func() {
		if atomic.LoadInt32(&shouldListenSaveKeysFailure) != 0 {
			var e struct{}
			saveKeysFailureEvent <- e
		}
	}
	// Update keys in etcd
	masterKeyMeta := newTestMasterKey(env.keyFile)
	keys := newTestKeyDictionary(re, testKeyCreationTime, false)
	err := saveKeys(env.leadership, masterKeyMeta, keys, defaultKeyManagerHelper())
	re.NoError(err)
	// Config with 100s rotation period.
	rotationPeriod, err := time.ParseDuration("100s")
	re.NoError(err)
	config := newTestFileKeyConfig(methodAes128Ctr, env.keyFile)
	config.DataKeyRotationPeriod = typeutil.NewDuration(rotationPeriod)
	m := env.newManager(t, config)
	re.True(proto.Equal(m.keys.Load().(*encryptionpb.KeyDictionary), keys))
	env.startAndSetLeadership(ctx, t, m)
	// Check keys
	re.True(proto.Equal(m.keys.Load().(*encryptionpb.KeyDictionary), keys))
	requireStoredKeyDictionaryEqual(t, env.client, keys)
	// Invalidate leader after leader check.
	atomic.StoreInt32(&shouldResetLeader, 1)
	atomic.StoreInt32(&shouldListenSaveKeysFailure, 1)
	// Advance time and trigger ticker
	atomic.AddInt64(&mockNow, int64(101))
	mockTick <- time.Unix(atomic.LoadInt64(&mockNow), 0)
	<-tickerEvent
	<-saveKeysFailureEvent
	// Check keys is unchanged.
	requireStoredKeyDictionaryEqual(t, env.client, keys)
}

type leadershipTestEnv struct {
	client     *clientv3.Client
	keyFile    string
	leadership *election.Leadership
	helper     keyManagerHelper
}

func newLeadershipTestEnv(t *testing.T) *leadershipTestEnv {
	t.Helper()
	re := require.New(t)
	client := newTestEtcd(t)
	keyFile := newTestKeyFile(t, re)
	return &leadershipTestEnv{
		client:     client,
		keyFile:    keyFile,
		leadership: newTestLeader(re, client),
		helper:     defaultKeyManagerHelper(),
	}
}

func (env *leadershipTestEnv) watchReloads() <-chan struct{} {
	reloadEvent := make(chan struct{}, 10)
	env.helper.eventAfterReloadByWatcher = func() {
		reloadEvent <- struct{}{}
	}
	return reloadEvent
}

func (env *leadershipTestEnv) newManager(t *testing.T, config *Config) *Manager {
	t.Helper()
	require.NoError(t, config.Adjust())
	m, err := newKeyManagerImpl(env.client, config, env.helper)
	require.NoError(t, err)
	return m
}

func (env *leadershipTestEnv) startAndSetLeadership(ctx context.Context, t *testing.T, m *Manager) {
	t.Helper()
	go m.StartBackgroundLoop(ctx)
	require.NoError(t, m.SetLeadership(env.leadership))
}

func newTestFileKeyConfig(method, keyFile string) *Config {
	return &Config{
		DataEncryptionMethod: method,
		MasterKey: MasterKeyConfig{
			Type:                masterKeyTypeFile,
			MasterKeyFileConfig: MasterKeyFileConfig{FilePath: keyFile},
		},
	}
}

func newTestKeyDictionary(re *require.Assertions, creationTime uint64, wasExposed bool) *encryptionpb.KeyDictionary {
	return &encryptionpb.KeyDictionary{
		CurrentKeyId: 123,
		Keys: map[uint64]*encryptionpb.DataKey{
			123: {
				Key:          getTestDataKey(re),
				Method:       encryptionpb.EncryptionMethod_AES128_CTR,
				CreationTime: creationTime,
				WasExposed:   wasExposed,
			},
		},
	}
}

func requireStoredKeyDictionaryEqual(t *testing.T, client *clientv3.Client, expected *encryptionpb.KeyDictionary) []byte {
	t.Helper()
	resp, err := etcdutil.EtcdKVGet(client, EncryptionKeysPath)
	require.NoError(t, err)
	require.NotEmpty(t, resp.Kvs)
	storedKeys, err := extractKeysFromKV(resp.Kvs[0], defaultKeyManagerHelper())
	require.NoError(t, err)
	require.True(t, proto.Equal(storedKeys, expected))
	return resp.Kvs[0].Value
}

func newTestMasterKey(keyFile string) *encryptionpb.MasterKey {
	return &encryptionpb.MasterKey{
		Backend: &encryptionpb.MasterKey_File{
			File: &encryptionpb.MasterKeyFile{
				Path: keyFile,
			},
		},
	}
}
