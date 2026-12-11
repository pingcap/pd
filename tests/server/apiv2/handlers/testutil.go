// Copyright 2023 TiKV Project Authors.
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

package handlers

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/stretchr/testify/require"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"

	"github.com/tikv/pd/pkg/keyspace"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/utils/apiutil"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/server/apiv2/handlers"
	"github.com/tikv/pd/tests"
)

const (
	v2Prefix                = "/pd/api/v2"
	keyspacesPrefix         = "/pd/api/v2/keyspaces"
	keyspaceGroupsPrefix    = "/pd/api/v2/tso/keyspace-groups"
	metaServiceGroupsPrefix = "/pd/api/v2/meta-service-groups"
)

func sendLoadRangeRequest(re *require.Assertions, server *tests.TestServer, token, limit string) *handlers.LoadAllKeyspacesResponse {
	// Construct load range request.
	httpReq, err := http.NewRequest(http.MethodGet, server.GetAddr()+keyspacesPrefix, http.NoBody)
	re.NoError(err)
	query := httpReq.URL.Query()
	query.Add("page_token", token)
	query.Add("limit", limit)
	httpReq.URL.RawQuery = query.Encode()
	// Send request.
	httpResp, err := tests.TestDialClient.Do(httpReq)
	re.NoError(err)
	defer httpResp.Body.Close()
	re.Equal(http.StatusOK, httpResp.StatusCode)
	// Receive & decode response.
	data, err := io.ReadAll(httpResp.Body)
	re.NoError(err)
	resp := &handlers.LoadAllKeyspacesResponse{}
	re.NoError(json.Unmarshal(data, resp))
	return resp
}

func sendUpdateStateRequest(re *require.Assertions, server *tests.TestServer, name string, request *handlers.UpdateStateParam) (bool, *keyspacepb.KeyspaceMeta) {
	data, err := json.Marshal(request)
	re.NoError(err)
	httpReq, err := http.NewRequest(http.MethodPut, server.GetAddr()+keyspacesPrefix+"/"+name+"/state", bytes.NewBuffer(data))
	re.NoError(err)
	httpResp, err := tests.TestDialClient.Do(httpReq)
	re.NoError(err)
	defer httpResp.Body.Close()
	if httpResp.StatusCode != http.StatusOK {
		return false, nil
	}
	data, err = io.ReadAll(httpResp.Body)
	re.NoError(err)
	meta := &handlers.KeyspaceMeta{}
	re.NoError(json.Unmarshal(data, meta))
	return true, meta.KeyspaceMeta
}

// MustCreateKeyspace creates a keyspace with HTTP API.
func MustCreateKeyspace(re *require.Assertions, server *tests.TestServer, request *handlers.CreateKeyspaceParams) *keyspacepb.KeyspaceMeta {
	meta := mustPostKeyspace(re, server, &handlers.CreateKeyspaceByIDParams{Name: request.Name, Config: request.Config})
	checkCreateRequest(re, request, meta)
	return meta
}

// MustCreateKeyspaceByID creates a keyspace with HTTP API.
func MustCreateKeyspaceByID(re *require.Assertions, server *tests.TestServer, request *handlers.CreateKeyspaceByIDParams) *keyspacepb.KeyspaceMeta {
	meta := mustPostKeyspace(re, server, request)
	checkCreateByIDRequest(re, request, meta)
	return meta
}

func mustPostKeyspace(re *require.Assertions, server *tests.TestServer, request *handlers.CreateKeyspaceByIDParams) *keyspacepb.KeyspaceMeta {
	data, code, err := PostKeyspace(context.Background(), server, request)
	re.NoError(err)
	re.Equal(http.StatusOK, code, string(data))
	var meta handlers.KeyspaceMeta
	re.NoError(json.Unmarshal(data, &meta))
	return meta.KeyspaceMeta
}

// PostKeyspace sends a create request to the endpoint selected by the optional ID.
func PostKeyspace(ctx context.Context, server *tests.TestServer, request *handlers.CreateKeyspaceByIDParams) ([]byte, int, error) {
	url := server.GetAddr() + keyspacesPrefix
	var params any = &handlers.CreateKeyspaceParams{Name: request.Name, Config: request.Config}
	if request.ID != nil {
		url += "/id"
		params = request
	}
	data, err := json.Marshal(params)
	if err != nil {
		return nil, 0, err
	}
	resp, err := apiutil.PostJSONWithContext(ctx, tests.TestDialClient, url, data)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	data, err = io.ReadAll(resp.Body)
	return data, resp.StatusCode, err
}

// checkCreateRequest verifies a keyspace meta matches a create request.
func checkCreateRequest(re *require.Assertions, request *handlers.CreateKeyspaceParams, meta *keyspacepb.KeyspaceMeta) {
	re.Equal(request.Name, meta.Name)
	re.Equal(keyspacepb.KeyspaceState_ENABLED, meta.State)
	checkConfig(re, request.Config, keyspace.IgnoreMetaServiceGroup(meta.Config))
}

// checkCreateByIDRequest verifies a keyspace meta matches a create request.
func checkCreateByIDRequest(re *require.Assertions, request *handlers.CreateKeyspaceByIDParams, meta *keyspacepb.KeyspaceMeta) {
	re.Equal(*request.ID, meta.GetId())
	re.Equal(keyspacepb.KeyspaceState_ENABLED, meta.State)
	checkConfig(re, request.Config, keyspace.IgnoreMetaServiceGroup(meta.Config))
}

// checkConfig verifies that expected config is a subset of actual config
// This allows for system-generated fields that may be added automatically
func checkConfig(re *require.Assertions, expected, actual map[string]string) {
	for key, expectedValue := range expected {
		actualValue, exists := actual[key]
		re.True(exists, "Expected config key %s not found in actual config", key)
		re.Equal(expectedValue, actualValue, "Config value mismatch for key %s", key)
	}
}

func mustUpdateKeyspaceConfig(re *require.Assertions, server *tests.TestServer, name string, request *handlers.UpdateConfigParams) *keyspacepb.KeyspaceMeta {
	data, err := json.Marshal(request)
	re.NoError(err)
	httpReq, err := http.NewRequest(http.MethodPatch, server.GetAddr()+keyspacesPrefix+"/"+name+"/config", bytes.NewBuffer(data))
	re.NoError(err)
	resp, err := tests.TestDialClient.Do(httpReq)
	re.NoError(err)
	defer resp.Body.Close()
	re.Equal(http.StatusOK, resp.StatusCode)
	data, err = io.ReadAll(resp.Body)
	re.NoError(err)
	meta := &handlers.KeyspaceMeta{}
	re.NoError(json.Unmarshal(data, meta))
	return meta.KeyspaceMeta
}

func tryUpdateKeyspaceConfig(re *require.Assertions, server *tests.TestServer, name string, request *handlers.UpdateConfigParams) (int, string, *keyspacepb.KeyspaceMeta) {
	data, err := json.Marshal(request)
	re.NoError(err)
	httpReq, err := http.NewRequest(http.MethodPatch, server.GetAddr()+keyspacesPrefix+"/"+name+"/config", bytes.NewBuffer(data))
	re.NoError(err)
	resp, err := tests.TestDialClient.Do(httpReq)
	re.NoError(err)
	defer resp.Body.Close()
	data, err = io.ReadAll(resp.Body)
	re.NoError(err)
	if resp.StatusCode != http.StatusOK {
		return resp.StatusCode, string(data), nil
	}
	meta := &handlers.KeyspaceMeta{}
	re.NoError(json.Unmarshal(data, meta))
	return resp.StatusCode, string(data), meta.KeyspaceMeta
}

func mustLoadKeyspaces(re *require.Assertions, server *tests.TestServer, name string) *keyspacepb.KeyspaceMeta {
	resp, err := tests.TestDialClient.Get(server.GetAddr() + keyspacesPrefix + "/" + name)
	re.NoError(err)
	defer resp.Body.Close()
	re.Equal(http.StatusOK, resp.StatusCode)
	data, err := io.ReadAll(resp.Body)
	re.NoError(err)
	meta := &handlers.KeyspaceMeta{}
	re.NoError(json.Unmarshal(data, meta))
	return meta.KeyspaceMeta
}

// MustLoadKeyspaceGroups loads all keyspace groups from the server.
func MustLoadKeyspaceGroups(re *require.Assertions, server *tests.TestServer, token, limit string) []*endpoint.KeyspaceGroup {
	// Construct load range request.
	httpReq, err := http.NewRequest(http.MethodGet, server.GetAddr()+keyspaceGroupsPrefix, http.NoBody)
	re.NoError(err)
	query := httpReq.URL.Query()
	query.Add("page_token", token)
	query.Add("limit", limit)
	httpReq.URL.RawQuery = query.Encode()
	// Send request.
	httpResp, err := tests.TestDialClient.Do(httpReq)
	re.NoError(err)
	defer httpResp.Body.Close()
	data, err := io.ReadAll(httpResp.Body)
	re.NoError(err)
	re.Equal(http.StatusOK, httpResp.StatusCode, string(data))
	var resp []*endpoint.KeyspaceGroup
	re.NoError(json.Unmarshal(data, &resp))
	return resp
}

func tryCreateKeyspaceGroup(re *require.Assertions, server *tests.TestServer, request *handlers.CreateKeyspaceGroupParams) (int, string) {
	data, err := json.Marshal(request)
	re.NoError(err)
	httpReq, err := http.NewRequest(http.MethodPost, server.GetAddr()+keyspaceGroupsPrefix, bytes.NewBuffer(data))
	re.NoError(err)
	resp, err := tests.TestDialClient.Do(httpReq)
	re.NoError(err)
	defer resp.Body.Close()
	data, err = io.ReadAll(resp.Body)
	re.NoError(err)
	return resp.StatusCode, string(data)
}

// MustLoadKeyspaceGroupByID loads the keyspace group by ID with HTTP API.
func MustLoadKeyspaceGroupByID(re *require.Assertions, server *tests.TestServer, id uint32) *endpoint.KeyspaceGroup {
	var (
		kg   *endpoint.KeyspaceGroup
		code int
	)
	testutil.Eventually(re, func() bool {
		kg, code = TryLoadKeyspaceGroupByID(re, server, id)
		return code == http.StatusOK
	})
	return kg
}

// TryLoadKeyspaceGroupByID loads the keyspace group by ID with HTTP API.
func TryLoadKeyspaceGroupByID(re *require.Assertions, server *tests.TestServer, id uint32) (*endpoint.KeyspaceGroup, int) {
	httpReq, err := http.NewRequest(http.MethodGet, server.GetAddr()+keyspaceGroupsPrefix+fmt.Sprintf("/%d", id), http.NoBody)
	re.NoError(err)
	resp, err := tests.TestDialClient.Do(httpReq)
	re.NoError(err)
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	re.NoError(err)
	if resp.StatusCode != http.StatusOK {
		return nil, resp.StatusCode
	}

	var kg endpoint.KeyspaceGroup
	re.NoError(json.Unmarshal(data, &kg))
	return &kg, resp.StatusCode
}

// MustCreateKeyspaceGroup creates a keyspace group with HTTP API.
func MustCreateKeyspaceGroup(re *require.Assertions, server *tests.TestServer, request *handlers.CreateKeyspaceGroupParams) {
	code, data := tryCreateKeyspaceGroup(re, server, request)
	re.Equal(http.StatusOK, code, data)
}

// MustCreateKeyspaceGroupsWithNewKeyspaces creates empty groups, then creates
// new test keyspaces assigned to those groups.
func MustCreateKeyspaceGroupsWithNewKeyspaces(re *require.Assertions, server *tests.TestServer, request *handlers.CreateKeyspaceGroupParams) {
	emptyGroups := &handlers.CreateKeyspaceGroupParams{
		KeyspaceGroups: make([]*endpoint.KeyspaceGroup, 0, len(request.KeyspaceGroups)),
	}
	for _, group := range request.KeyspaceGroups {
		emptyGroup := &endpoint.KeyspaceGroup{
			ID: group.ID, UserKind: group.UserKind, Members: group.Members,
		}
		emptyGroups.KeyspaceGroups = append(emptyGroups.KeyspaceGroups, emptyGroup)
	}
	MustCreateKeyspaceGroup(re, server, emptyGroups)
	for _, group := range request.KeyspaceGroups {
		if len(group.Keyspaces) != 0 {
			createKeyspacesWithTSOGroup(re, server, group.ID, group.UserKind, group.Keyspaces...)
		}
	}
}

func createKeyspacesWithTSOGroup(re *require.Assertions, server *tests.TestServer, groupID uint32, userKind string, ids ...uint32) []*keyspacepb.KeyspaceMeta {
	const assignGroup = "github.com/tikv/pd/pkg/keyspace/assignToSpecificKeyspaceGroup"
	const skipSplit = "github.com/tikv/pd/pkg/keyspace/skipSplitRegion"
	re.NoError(failpoint.Enable(assignGroup, fmt.Sprintf("return(%d)", groupID)))
	defer func() { re.NoError(failpoint.Disable(assignGroup)) }()
	re.NoError(failpoint.Enable(skipSplit, "return(true)"))
	defer func() { re.NoError(failpoint.Disable(skipSplit)) }()
	metas := make([]*keyspacepb.KeyspaceMeta, 0, len(ids))
	for _, id := range ids {
		metas = append(metas, MustCreateKeyspaceByID(re, server, &handlers.CreateKeyspaceByIDParams{
			ID: &id, Name: fmt.Sprintf("tso-fixture-%d", id), Config: map[string]string{keyspace.UserKindKey: userKind},
		}))
	}
	return metas
}

// FailCreateKeyspaceGroupWithCode fails to create a keyspace group with HTTP API.
func FailCreateKeyspaceGroupWithCode(re *require.Assertions, server *tests.TestServer, request *handlers.CreateKeyspaceGroupParams, expect int) {
	code, data := tryCreateKeyspaceGroup(re, server, request)
	re.Equal(expect, code, data)
}

// MustDeleteKeyspaceGroup deletes a keyspace group with HTTP API.
func MustDeleteKeyspaceGroup(re *require.Assertions, server *tests.TestServer, id uint32) {
	httpReq, err := http.NewRequest(http.MethodDelete, server.GetAddr()+keyspaceGroupsPrefix+fmt.Sprintf("/%d", id), http.NoBody)
	re.NoError(err)
	resp, err := tests.TestDialClient.Do(httpReq)
	re.NoError(err)
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	re.NoError(err)
	re.Equal(http.StatusOK, resp.StatusCode, string(data))
}

// MustSplitKeyspaceGroup splits a keyspace group with HTTP API.
func MustSplitKeyspaceGroup(re *require.Assertions, server *tests.TestServer, id uint32, request *handlers.SplitKeyspaceGroupByIDParams) {
	data, err := json.Marshal(request)
	re.NoError(err)
	httpReq, err := http.NewRequest(http.MethodPost, server.GetAddr()+keyspaceGroupsPrefix+fmt.Sprintf("/%d/split", id), bytes.NewBuffer(data))
	re.NoError(err)
	// Send request.
	resp, err := tests.TestDialClient.Do(httpReq)
	re.NoError(err)
	defer resp.Body.Close()
	data, err = io.ReadAll(resp.Body)
	re.NoError(err)
	re.Equal(http.StatusOK, resp.StatusCode, string(data))
}

// MustFinishSplitKeyspaceGroup finishes a keyspace group split with HTTP API.
func MustFinishSplitKeyspaceGroup(re *require.Assertions, server *tests.TestServer, id uint32) {
	testutil.Eventually(re, func() bool {
		httpReq, err := http.NewRequest(http.MethodDelete, server.GetAddr()+keyspaceGroupsPrefix+fmt.Sprintf("/%d/split", id), http.NoBody)
		if err != nil {
			return false
		}
		// Send request.
		resp, err := tests.TestDialClient.Do(httpReq)
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		if err != nil {
			return false
		}
		if resp.StatusCode == http.StatusServiceUnavailable {
			return false
		}
		if resp.StatusCode == http.StatusInternalServerError {
			if !strings.Contains(string(data), "ErrKeyspaceGroupNotInSplit") {
				return false
			}
			// A TSO server can finish the split after this test observes that the
			// target group is ready but before this request reaches PD. Treat that
			// race as success only after verifying the intended final state.
			manager := server.GetServer().GetKeyspaceGroupManager()
			if manager == nil {
				return false
			}
			group, err := manager.GetKeyspaceGroupByID(id)
			return err == nil && group != nil && !group.IsSplitting()
		}
		re.Equal(http.StatusOK, resp.StatusCode, string(data))
		return true
	})
}

// MustMergeKeyspaceGroup merges keyspace groups with HTTP API.
func MustMergeKeyspaceGroup(re *require.Assertions, server *tests.TestServer, id uint32, request *handlers.MergeKeyspaceGroupsParams) {
	data, err := json.Marshal(request)
	re.NoError(err)
	httpReq, err := http.NewRequest(http.MethodPost, server.GetAddr()+keyspaceGroupsPrefix+fmt.Sprintf("/%d/merge", id), bytes.NewBuffer(data))
	re.NoError(err)
	// Send request.
	resp, err := tests.TestDialClient.Do(httpReq)
	re.NoError(err)
	defer resp.Body.Close()
	data, err = io.ReadAll(resp.Body)
	re.NoError(err)
	re.Equal(http.StatusOK, resp.StatusCode, string(data))
}

func mustLoadMetaServiceGroups(re *require.Assertions, server *tests.TestServer) []*handlers.MetaServiceGroupStatus {
	httpReq, err := http.NewRequest(http.MethodGet, server.GetAddr()+metaServiceGroupsPrefix, http.NoBody)
	re.NoError(err)
	resp, err := tests.TestDialClient.Do(httpReq)
	re.NoError(err)
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	re.NoError(err)
	re.Equal(http.StatusOK, resp.StatusCode)
	var groups []*handlers.MetaServiceGroupStatus
	re.NoError(json.Unmarshal(data, &groups))
	return groups
}

func mustPatchMetaServiceGroups(re *require.Assertions, server *tests.TestServer, patch map[string]*string) []*handlers.MetaServiceGroupStatus {
	data, err := json.Marshal(patch)
	re.NoError(err)
	httpReq, err := http.NewRequest(http.MethodPatch, server.GetAddr()+metaServiceGroupsPrefix, bytes.NewBuffer(data))
	re.NoError(err)
	resp, err := tests.TestDialClient.Do(httpReq)
	re.NoError(err)
	defer resp.Body.Close()
	data, err = io.ReadAll(resp.Body)
	re.NoError(err)
	re.Equal(http.StatusOK, resp.StatusCode)
	var groups []*handlers.MetaServiceGroupStatus
	re.NoError(json.Unmarshal(data, &groups))
	return groups
}

func mustPatchMetaServiceGroupsFail(re *require.Assertions, server *tests.TestServer, patch map[string]*string) {
	data, err := json.Marshal(patch)
	re.NoError(err)
	mustPatchMetaServiceGroupsRawFail(re, server, data)
}

func mustPatchMetaServiceGroupsRawFail(re *require.Assertions, server *tests.TestServer, body []byte) {
	httpReq, err := http.NewRequest(http.MethodPatch, server.GetAddr()+metaServiceGroupsPrefix, bytes.NewBuffer(body))
	re.NoError(err)
	resp, err := tests.TestDialClient.Do(httpReq)
	re.NoError(err)
	defer resp.Body.Close()
	re.Equal(http.StatusBadRequest, resp.StatusCode)
}

func mustEnableMetaServiceGroup(re *require.Assertions, server *tests.TestServer, groupID string) {
	enabled := true
	mustPatchMetaServiceGroupStatus(re, server, groupID, &keyspace.MetaServiceGroupStatusPatch{
		Enabled: &enabled,
	})
}

func mustPatchMetaServiceGroupStatus(
	re *require.Assertions,
	server *tests.TestServer,
	groupID string,
	request *keyspace.MetaServiceGroupStatusPatch,
) []*handlers.MetaServiceGroupStatus {
	data, err := json.Marshal(request)
	re.NoError(err)
	httpReq, err := http.NewRequest(http.MethodPatch, server.GetAddr()+metaServiceGroupsPrefix+"/"+groupID+"/status", bytes.NewBuffer(data))
	re.NoError(err)
	resp, err := tests.TestDialClient.Do(httpReq)
	re.NoError(err)
	defer resp.Body.Close()
	data, err = io.ReadAll(resp.Body)
	re.NoError(err)
	re.Equal(http.StatusOK, resp.StatusCode, string(data))
	var groups []*handlers.MetaServiceGroupStatus
	re.NoError(json.Unmarshal(data, &groups))
	return groups
}

// MustRemoveKeyspacesFromGroup removes keyspaces from a keyspace group with HTTP API.
func MustRemoveKeyspacesFromGroup(re *require.Assertions, server *tests.TestServer, groupID uint32, keyspaceIDs []uint32) *endpoint.KeyspaceGroup {
	params := &handlers.RemoveKeyspacesFromGroupParams{
		Keyspaces: keyspaceIDs,
	}
	data, err := json.Marshal(params)
	re.NoError(err)
	httpReq, err := http.NewRequest(http.MethodDelete, server.GetAddr()+keyspaceGroupsPrefix+fmt.Sprintf("/%d/keyspaces", groupID), bytes.NewBuffer(data))
	re.NoError(err)
	resp, err := tests.TestDialClient.Do(httpReq)
	re.NoError(err)
	defer resp.Body.Close()
	respData, err := io.ReadAll(resp.Body)
	re.NoError(err)
	re.Equal(http.StatusOK, resp.StatusCode, string(respData))
	var kg endpoint.KeyspaceGroup
	re.NoError(json.Unmarshal(respData, &kg))
	return &kg
}

// FailRemoveKeyspacesFromGroupWithCode fails to remove keyspaces from a keyspace group with HTTP API.
func FailRemoveKeyspacesFromGroupWithCode(re *require.Assertions, server *tests.TestServer, groupID uint32, keyspaceIDs []uint32, expectCode int) {
	params := &handlers.RemoveKeyspacesFromGroupParams{
		Keyspaces: keyspaceIDs,
	}
	data, err := json.Marshal(params)
	re.NoError(err)
	httpReq, err := http.NewRequest(http.MethodDelete, server.GetAddr()+keyspaceGroupsPrefix+fmt.Sprintf("/%d/keyspaces", groupID), bytes.NewBuffer(data))
	re.NoError(err)
	resp, err := tests.TestDialClient.Do(httpReq)
	re.NoError(err)
	defer resp.Body.Close()
	respData, err := io.ReadAll(resp.Body)
	re.NoError(err)
	re.Equal(expectCode, resp.StatusCode, string(respData))
}
