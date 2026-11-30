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

package endpoint

import (
	"context"
	"strconv"

	"github.com/gogo/protobuf/proto"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/pingcap/kvproto/pkg/keyspacepb"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/keypath"
)

const (
	// SpaceIDBase is base used to encode/decode spaceID.
	// It's set to 10 for better readability.
	SpaceIDBase = 10
	// spaceIDBitSizeMax is the max bitSize of spaceID.
	// It's currently set to 24 (3bytes).
	// In kv encode, the first byte is represented by r/x, which means txn kv/raw kv, so there are 24 bits left.
	spaceIDBitSizeMax = 24
)

// KeyspaceStorage defines storage operations on keyspace related data.
type KeyspaceStorage interface {
	SaveKeyspaceMeta(txn kv.Txn, meta *keyspacepb.KeyspaceMeta) error
	LoadKeyspaceMeta(txn kv.Txn, id uint32) (*keyspacepb.KeyspaceMeta, error)
	LoadKeyspaceMetaWithRevision(ctx context.Context, id uint32) (*keyspacepb.KeyspaceMeta, int64, error)
	SaveKeyspaceID(txn kv.Txn, id uint32, name string) error
	LoadKeyspaceID(txn kv.Txn, name string) (bool, uint32, error)
	RemoveKeyspace(txn kv.Txn, id uint32, name string) error
	// LoadRangeKeyspace loads no more than limit keyspaces starting at startID.
	LoadRangeKeyspace(txn kv.Txn, startID uint32, limit int) ([]*keyspacepb.KeyspaceMeta, error)
	// ScanKeyspaceMeta reads one page of keyspace metadata starting at startID.
	ScanKeyspaceMeta(ctx context.Context, startID uint32, limit int) ([]*keyspacepb.KeyspaceMeta, error)
	RunInTxn(ctx context.Context, f func(txn kv.Txn) error) error
}

var _ KeyspaceStorage = (*StorageEndpoint)(nil)

// SaveKeyspaceMeta adds a save keyspace meta operation to target transaction.
func (*StorageEndpoint) SaveKeyspaceMeta(txn kv.Txn, meta *keyspacepb.KeyspaceMeta) error {
	metaPath := keypath.KeyspaceMetaPath(meta.GetId())
	metaVal, err := proto.Marshal(meta)
	if err != nil {
		return errs.ErrProtoMarshal.Wrap(err).GenWithStackByCause()
	}
	return txn.Save(metaPath, string(metaVal))
}

// LoadKeyspaceMeta load and return keyspace meta specified by id.
// If keyspace does not exist or error occurs, returned meta will be nil.
func (*StorageEndpoint) LoadKeyspaceMeta(txn kv.Txn, id uint32) (*keyspacepb.KeyspaceMeta, error) {
	metaVal, _, err := kv.LoadWithRevision(txn, keypath.KeyspaceMetaPath(id))
	if err != nil || metaVal == "" {
		return nil, err
	}
	meta := &keyspacepb.KeyspaceMeta{}
	err = proto.Unmarshal([]byte(metaVal), meta)
	if err != nil {
		return nil, errs.ErrProtoUnmarshal.Wrap(err).GenWithStackByCause()
	}
	return meta, nil
}

// LoadKeyspaceMetaWithRevision loads metadata and its modification revision in one linearizable read.
// Missing or empty metadata returns nil, matching LoadKeyspaceMeta.
func (se *StorageEndpoint) LoadKeyspaceMetaWithRevision(ctx context.Context, id uint32) (*keyspacepb.KeyspaceMeta, int64, error) {
	value, revision, err := se.loadValueWithRevision(ctx, keypath.KeyspaceMetaPath(id))
	if err != nil {
		return nil, 0, err
	}
	if value == "" {
		return nil, revision, nil
	}
	meta := &keyspacepb.KeyspaceMeta{}
	if err := proto.Unmarshal([]byte(value), meta); err != nil {
		return nil, 0, errs.ErrProtoUnmarshal.Wrap(err).GenWithStackByCause()
	}
	return meta, revision, nil
}

// SaveKeyspaceID saves keyspace ID to the path specified by keyspace name.
func (*StorageEndpoint) SaveKeyspaceID(txn kv.Txn, id uint32, name string) error {
	idPath := keypath.KeyspaceIDPath(name)
	idVal := strconv.FormatUint(uint64(id), SpaceIDBase)
	return txn.Save(idPath, idVal)
}

// RemoveKeyspace removes keyspace meta and keyspace ID mapping.
func (*StorageEndpoint) RemoveKeyspace(txn kv.Txn, id uint32, name string) error {
	idPath := keypath.KeyspaceMetaPath(id)
	err := txn.Remove(idPath)
	if err != nil {
		return err
	}
	namePath := keypath.KeyspaceIDPath(name)
	return txn.Remove(namePath)
}

// LoadKeyspaceID loads keyspace ID from the path specified by keyspace name.
// An additional boolean is returned to indicate whether target id exists,
// it returns false if target id not found, or if error occurred.
func (*StorageEndpoint) LoadKeyspaceID(txn kv.Txn, name string) (bool, uint32, error) {
	idPath := keypath.KeyspaceIDPath(name)
	idVal, err := txn.Load(idPath)
	// Failed to load the keyspaceID if loading operation errored, or if keyspace does not exist.
	if err != nil || idVal == "" {
		return false, 0, err
	}
	id64, err := strconv.ParseUint(idVal, SpaceIDBase, spaceIDBitSizeMax)
	if err != nil {
		return false, 0, err
	}
	return true, uint32(id64), nil
}

// LoadRangeKeyspace loads keyspaces starting at startID.
// limit specifies the limit of loaded keyspaces.
func (*StorageEndpoint) LoadRangeKeyspace(txn kv.Txn, startID uint32, limit int) ([]*keyspacepb.KeyspaceMeta, error) {
	return loadKeyspaceRange(startID, limit, txn.LoadRange)
}

// ScanKeyspaceMeta reads a snapshot of up to limit keyspaces starting at startID.
func (se *StorageEndpoint) ScanKeyspaceMeta(ctx context.Context, startID uint32, limit int) ([]*keyspacepb.KeyspaceMeta, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	loadRange := se.LoadRange
	if reader, ok := se.Base.(interface {
		LoadRangeWithContext(context.Context, string, string, int) ([]string, []string, error)
	}); ok {
		loadRange = func(key, endKey string, limit int) ([]string, []string, error) {
			return reader.LoadRangeWithContext(ctx, key, endKey, limit)
		}
	}
	keyspaces, err := loadKeyspaceRange(startID, limit, loadRange)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return keyspaces, nil
}

func loadKeyspaceRange(
	startID uint32,
	limit int,
	loadRange func(key, endKey string, limit int) (keys, values []string, err error),
) ([]*keyspacepb.KeyspaceMeta, error) {
	startKey := keypath.KeyspaceMetaPath(startID)
	endKey := clientv3.GetPrefixRangeEnd(keypath.KeyspaceMetaPrefix())
	_, values, err := loadRange(startKey, endKey, limit)
	if err != nil {
		return nil, err
	}
	keyspaces := make([]*keyspacepb.KeyspaceMeta, 0, len(values))
	for _, value := range values {
		keyspace := &keyspacepb.KeyspaceMeta{}
		if err = proto.Unmarshal([]byte(value), keyspace); err != nil {
			return nil, err
		}
		keyspaces = append(keyspaces, keyspace)
	}
	return keyspaces, nil
}
