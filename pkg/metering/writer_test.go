// Copyright 2025 TiKV Project Authors.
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

package metering

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"go.uber.org/zap"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/metering_sdk/config"
	meteringreader "github.com/pingcap/metering_sdk/reader/metering"
	"github.com/pingcap/metering_sdk/storage"

	"github.com/tikv/pd/pkg/utils/testutil"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

type mockCollector struct {
	sync.RWMutex
	category string
	data     []any
	flushed  []map[string]any
}

func newMockCollector(category string) *mockCollector {
	return &mockCollector{
		category: category,
		data:     make([]any, 0),
		flushed:  make([]map[string]any, 0),
	}
}

// Category implements the Collector interface.
func (mc *mockCollector) Category() string {
	return mc.category
}

// Collect implements the Collector interface.
func (mc *mockCollector) Collect(data any) {
	mc.Lock()
	defer mc.Unlock()
	mc.data = append(mc.data, data)
}

// Aggregate implements the Collector interface.
func (mc *mockCollector) Aggregate() []map[string]any {
	mc.Lock()
	defer mc.Unlock()

	records := make([]map[string]any, len(mc.data))
	for i, d := range mc.data {
		records[i] = map[string]any{"data": d}
	}

	mc.flushed = append(mc.flushed, records...)
	mc.data = make([]any, 0)

	return records
}

func (mc *mockCollector) getFlushedData() []map[string]any {
	mc.RLock()
	defer mc.RUnlock()
	return mc.flushed
}

func (mc *mockCollector) getCollectedData() []any {
	mc.RLock()
	defer mc.RUnlock()
	return mc.data
}

func TestConfigValidate(t *testing.T) {
	re := require.New(t)

	// Test config without Type field - should set default to S3.
	c := &config.MeteringConfig{
		Region: "us-west-2",
		Bucket: "test-bucket",
	}

	err := validateMeteringConfig(c)
	re.Error(err)

	// Test config without Bucket field - should return error.
	c = &config.MeteringConfig{
		Type:   storage.ProviderTypeS3,
		Region: "us-west-2",
	}
	err = validateMeteringConfig(c)
	re.Error(err)

	// Test Azure config - valid
	c = &config.MeteringConfig{
		Type:   storage.ProviderTypeAzure,
		Region: "eastus",
		Bucket: "metering-container",
	}
	err = validateMeteringConfig(c)
	re.NoError(err)

	c = &config.MeteringConfig{
		Type:   storage.ProviderTypeAzure,
		Bucket: "metering-container",
	}
	err = validateMeteringConfig(c)
	re.NoError(err)

	// Test Azure config without Bucket - should return error
	c = &config.MeteringConfig{
		Type:   storage.ProviderTypeAzure,
		Region: "eastus",
	}
	err = validateMeteringConfig(c)
	re.Error(err)
	re.Contains(err.Error(), "bucket")

	// Test COS config - valid.
	c = &config.MeteringConfig{
		Type:   storage.ProviderTypeCOS,
		Region: "ap-beijing",
		Bucket: "metering-123456",
	}
	err = validateMeteringConfig(c)
	re.NoError(err)

	// Test COS config with a custom endpoint - valid without Region.
	c = &config.MeteringConfig{
		Type:     storage.ProviderTypeCOS,
		Bucket:   "metering-123456",
		Endpoint: "https://metering-123456.cos.ap-beijing.myqcloud.com",
	}
	err = validateMeteringConfig(c)
	re.NoError(err)

	// Test COS config without Region or Endpoint - should return error.
	c = &config.MeteringConfig{
		Type:   storage.ProviderTypeCOS,
		Bucket: "metering-123456",
	}
	err = validateMeteringConfig(c)
	re.Error(err)
	re.Contains(err.Error(), "region")

	// Test COS config without Bucket - should return error.
	c = &config.MeteringConfig{
		Type:   storage.ProviderTypeCOS,
		Region: "ap-beijing",
	}
	err = validateMeteringConfig(c)
	re.Error(err)
	re.Contains(err.Error(), "bucket")

	// Test TOS config - valid.
	c = &config.MeteringConfig{
		Type:   storage.ProviderTypeTOS,
		Region: "cn-beijing",
		Bucket: "metering-bucket",
	}
	err = validateMeteringConfig(c)
	re.NoError(err)

	// Test TOS config without Region - should return error even when Endpoint is set.
	c = &config.MeteringConfig{
		Type:     storage.ProviderTypeTOS,
		Bucket:   "metering-bucket",
		Endpoint: "https://tos-cn-beijing.ivolces.com",
	}
	err = validateMeteringConfig(c)
	re.Error(err)
	re.Contains(err.Error(), "region")

	// Test TOS config without Bucket - should return error.
	c = &config.MeteringConfig{
		Type:   storage.ProviderTypeTOS,
		Region: "cn-beijing",
	}
	err = validateMeteringConfig(c)
	re.Error(err)
	re.Contains(err.Error(), "bucket")
}

func TestNewWriterWithCOSConfig(t *testing.T) {
	c := config.NewMeteringConfig().
		WithCOS("ap-beijing", "metering-123456").
		WithCOSConfig(&config.MeteringCOSConfig{
			AccessKey:       "test-access-key",
			SecretAccessKey: "test-secret-access-key",
		})

	writer, err := NewWriter(context.Background(), c, "testcoswriter")
	require.NoError(t, err)
	require.NotNil(t, writer)
	writer.Stop()
}

func TestNewWriterWithTOSConfig(t *testing.T) {
	t.Run("static credentials", func(t *testing.T) {
		c := config.NewMeteringConfig().
			WithTOS("cn-beijing", "metering-bucket").
			WithTOSConfig(&config.MeteringTOSConfig{
				AccessKey:       "test-access-key",
				SecretAccessKey: "test-secret-access-key",
			})

		writer, err := NewWriter(t.Context(), c, "testtoswriter")
		require.NoError(t, err)
		require.NotNil(t, writer)
		writer.Stop()
	})

	t.Run("assume role without static credentials", func(t *testing.T) {
		t.Setenv("VOLCSTACK_ACCESS_KEY_ID", "")
		t.Setenv("VOLCSTACK_ACCESS_KEY", "")
		t.Setenv("VOLCSTACK_SECRET_ACCESS_KEY", "")
		t.Setenv("VOLCSTACK_SECRET_KEY", "")
		t.Setenv("VOLCSTACK_SESSION_TOKEN", "")
		t.Setenv("VOLCENGINE_OIDC_TOKEN_FILE", "")
		t.Setenv("VOLCENGINE_OIDC_ROLE_TRN", "")

		c := config.NewMeteringConfig().
			WithTOSAssumeRole("cn-beijing", "metering-bucket", "trn:iam::1234567890:role/metering-writer")

		writer, err := NewWriter(t.Context(), c, "testtosassumerolewriter")
		require.NoError(t, err)
		require.NotNil(t, writer)
		writer.Stop()
	})
}

func TestRegisterCollector(t *testing.T) {
	re := require.New(t)

	// Create a mock writer.
	ctx, cancel := context.WithCancel(context.Background())
	writer := &Writer{
		id:         "testid",
		ctx:        ctx,
		cancel:     cancel,
		collectors: make(map[string]Collector),
	}
	defer writer.Stop()

	// Test registering a collector.
	collector1 := newMockCollector("category1")
	writer.RegisterCollector(collector1)

	collectors := writer.GetCollectors()
	re.Len(collectors, 1)
	re.Contains(collectors, "category1")
	re.Equal(collector1, collectors["category1"])

	// Test registering another collector.
	collector2 := newMockCollector("category2")
	writer.RegisterCollector(collector2)

	collectors = writer.GetCollectors()
	re.Len(collectors, 2)
	re.Contains(collectors, "category1")
	re.Contains(collectors, "category2")

	// Test overwriting existing collector.
	collector1New := newMockCollector("category1")
	writer.RegisterCollector(collector1New)

	collectors = writer.GetCollectors()
	re.Len(collectors, 2)
	re.Equal("category1", collectors["category1"].Category())
	// Verify it's a different instance by checking if it's not the original.
	re.NotSame(collector1, collectors["category1"])
}

func TestFlushMeteringDataWithCollectors(t *testing.T) {
	re := require.New(t)

	ctx, cancel := context.WithCancel(context.Background())
	writer := &Writer{
		id:         "testid",
		ctx:        ctx,
		cancel:     cancel,
		collectors: make(map[string]Collector),
		inner:      nil,
	}
	defer writer.Stop()

	ts := time.Now().Unix()
	// Noop if no registered collectors.
	writer.flushMeteringData(ctx, ts)

	// Add collectors with data.
	collector1 := newMockCollector("category1")
	collector1.Collect("data1")
	collector1.Collect("data2")

	collector2 := newMockCollector("category2")
	collector2.Collect("data3")

	collector3 := newMockCollector("category3")
	// collector3 has no data.

	writer.RegisterCollector(collector1)
	writer.RegisterCollector(collector2)
	writer.RegisterCollector(collector3)

	// Verify data before flush.
	re.Len(collector1.getCollectedData(), 2)
	re.Len(collector2.getCollectedData(), 1)
	re.Empty(collector3.getCollectedData())

	// Call flush.
	writer.flushMeteringData(ctx, ts)

	// Verify collectors were flushed (data cleared).
	re.Empty(collector1.getCollectedData())
	re.Empty(collector2.getCollectedData())
	re.Empty(collector3.getCollectedData())

	// Verify flushed data was generated.
	re.Len(collector1.getFlushedData(), 2)
	re.Len(collector2.getFlushedData(), 1)
	re.Empty(collector3.getFlushedData())
}

func newLocalWriter(ctx context.Context, re *require.Assertions, dir string) (*Writer, *meteringreader.MeteringReader) {
	c := config.NewMeteringConfig().WithLocalFS(dir)
	writer, err := NewWriter(ctx, c, "testlocalwriter")
	re.NoError(err)

	provider, err := storage.NewObjectStorageProvider(c.ToProviderConfig())
	re.NoError(err)
	meteringConfig := config.DefaultConfig().WithLogger(zap.L())
	reader := meteringreader.NewMeteringReader(provider, meteringConfig)
	return writer, reader
}

func readMeteringData(
	ctx context.Context, re *require.Assertions,
	reader *meteringreader.MeteringReader,
	category string, ts int64,
) []map[string]any {
	_, err := reader.ListFilesByTimestamp(ctx, ts)
	re.NoError(err)

	categories, err := reader.GetCategories(ctx, ts)
	re.NoError(err)

	var data []map[string]any
	for _, c := range categories {
		if c != category {
			continue
		}
		categoryFiles, err := reader.GetFilesByCategory(ctx, ts, c)
		re.NoError(err)
		if len(categoryFiles) == 0 {
			return nil
		}
		data = make([]map[string]any, 0, len(categoryFiles))
		for _, filePath := range categoryFiles {
			meteringData, err := reader.ReadFile(ctx, filePath)
			re.NoError(err)
			data = append(data, meteringData.Data...)
		}
	}
	return data
}

func TestMeteringDataReadWriteSingleCategory(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	// Create writer and reader using helper function.
	writer, reader := newLocalWriter(ctx, re, t.TempDir())
	defer writer.Stop()

	// Create and register a collector.
	category := "test-category"
	collector := newMockCollector(category)
	writer.RegisterCollector(collector)

	// Add some test data.
	testData := []any{
		map[string]any{"id": 1, "value": "test1", "timestamp": time.Now().Unix()},
		map[string]any{"id": 2, "value": "test2", "timestamp": time.Now().Unix()},
		map[string]any{"id": 3, "value": "test3", "timestamp": time.Now().Unix()},
	}
	for _, data := range testData {
		collector.Collect(data)
	}

	// Flush the data.
	ts := time.Now().Truncate(time.Minute).Unix()
	writer.flushMeteringData(ctx, ts)

	// Read the data back using helper function.
	readData := readMeteringData(ctx, re, reader, category, ts)
	re.NotNil(readData)
	re.Len(readData, 3)

	// Verify the data content.
	verifyReadData(re, readData, testData)
}

func verifyReadData(re *require.Assertions, readData []map[string]any, testData []any) {
	for i, record := range readData {
		data := record["data"].(map[string]any)
		originalData := testData[i].(map[string]any)
		re.Equal(originalData["id"], int(data["id"].(float64)))
		re.Equal(originalData["value"], data["value"])
		re.Equal(originalData["timestamp"], int64(data["timestamp"].(float64)))
	}
}

func TestMeteringDataReadWriteMultipleCategories(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	// Create writer and reader using helper function.
	writer, reader := newLocalWriter(ctx, re, t.TempDir())
	defer writer.Stop()

	// Create and register multiple collectors.
	categories := []string{"category-0", "category-1", "category-2"}
	collectors := make([]*mockCollector, 0, len(categories))
	for _, category := range categories {
		collector := newMockCollector(category)
		writer.RegisterCollector(collector)
		collectors = append(collectors, collector)
	}

	// Add different test data to each collector.
	collectors[0].Collect(map[string]any{"type": "type1", "count": 10})
	collectors[0].Collect(map[string]any{"type": "type1", "count": 20})
	collectors[1].Collect(map[string]any{"metric": "cpu", "value": 75.5})
	collectors[1].Collect(map[string]any{"metric": "memory", "value": 85.2})
	collectors[1].Collect(map[string]any{"metric": "disk", "value": 45.8})
	collectors[2].Collect(map[string]any{"event": "login", "user": "user1"})

	// Flush the data.
	ts := time.Now().Truncate(time.Minute).Unix()
	writer.flushMeteringData(ctx, ts)

	// Read data for each category.
	data0 := readMeteringData(ctx, re, reader, categories[0], ts)
	data1 := readMeteringData(ctx, re, reader, categories[1], ts)
	data2 := readMeteringData(ctx, re, reader, categories[2], ts)

	// Verify category-0 data.
	re.NotNil(data0)
	re.Len(data0, 2)
	data0_0 := data0[0]["data"].(map[string]any)
	re.Equal("type1", data0_0["type"])
	re.Equal(10, int(data0_0["count"].(float64)))
	data0_1 := data0[1]["data"].(map[string]any)
	re.Equal("type1", data0_1["type"])
	re.Equal(20, int(data0_1["count"].(float64)))

	// Verify category-2 data.
	re.NotNil(data1)
	re.Len(data1, 3)
	data1_0 := data1[0]["data"].(map[string]any)
	re.Equal("cpu", data1_0["metric"])
	re.Equal(75.5, data1_0["value"])
	data1_1 := data1[1]["data"].(map[string]any)
	re.Equal("memory", data1_1["metric"])
	re.Equal(85.2, data1_1["value"])
	data1_2 := data1[2]["data"].(map[string]any)
	re.Equal("disk", data1_2["metric"])
	re.Equal(45.8, data1_2["value"])

	// Verify category-3 data.
	re.NotNil(data2)
	re.Len(data2, 1)
	data2_0 := data2[0]["data"].(map[string]any)
	re.Equal("login", data2_0["event"])
	re.Equal("user1", data2_0["user"])
}

func TestMeteringDataReadWriteEmptyData(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	// Create writer and reader using helper function.
	writer, reader := newLocalWriter(ctx, re, t.TempDir())
	defer writer.Stop()

	// Create and register a collector but don't add any data.
	emptyCategory := "empty-category"
	collector := newMockCollector(emptyCategory)
	writer.RegisterCollector(collector)

	// Flush without any data.
	ts := time.Now().Truncate(time.Minute).Unix()
	writer.flushMeteringData(ctx, ts)

	// Try to read data - should return nil for empty category.
	readData := readMeteringData(ctx, re, reader, emptyCategory, ts)
	re.Nil(readData)

	// Try to read data for non-existent category.
	nonExistentData := readMeteringData(ctx, re, reader, "non-existent", ts)
	re.Nil(nonExistentData)
}

func TestMeteringDataReadWriteWithRetry(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	// Create writer and reader using helper function.
	writer, reader := newLocalWriter(ctx, re, t.TempDir())
	defer writer.Stop()

	// Create and register a collector.
	category := "test-category"
	collector := newMockCollector(category)
	writer.RegisterCollector(collector)

	// Add some test data.
	testData := []any{
		map[string]any{"id": 1, "value": "test1", "timestamp": time.Now().Unix()},
		map[string]any{"id": 2, "value": "test2", "timestamp": time.Now().Unix()},
		map[string]any{"id": 3, "value": "test3", "timestamp": time.Now().Unix()},
	}

	// Inject the mock write error with `writeMaxAttempts` times to make sure all the attempts fail.
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/metering/mockWriteError", fmt.Sprintf("return(%d)", writeMaxAttempts)))

	ts := time.Now().Truncate(time.Minute).Unix()
	// Collect and flush the data.
	for _, data := range testData {
		collector.Collect(data)
	}
	writer.flushMeteringData(ctx, ts)

	// Should not read any data since all the attempts failed.
	readData := readMeteringData(ctx, re, reader, category, ts)
	re.Empty(readData)

	// Inject the mock write error with `writeMaxAttempts-1` times to make sure the last attempt will succeed.
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/metering/mockWriteError", fmt.Sprintf("return(%d)", writeMaxAttempts-1)))

	// Collect and flush the data again.
	for _, data := range testData {
		collector.Collect(data)
	}
	writer.flushMeteringData(ctx, ts)

	// Should read the data since the last attempt succeeded.
	readData = readMeteringData(ctx, re, reader, category, ts)
	re.NotNil(readData)
	re.Len(readData, 3)

	// Verify the data content.
	verifyReadData(re, readData, testData)

	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/metering/mockWriteError"))
}

func TestFlushSkipsCategoryMinuteAlreadyWritten(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	writer, reader := newLocalWriter(ctx, re, t.TempDir())
	defer writer.Stop()

	category := "columnar-sync"
	collector := newMockCollector(category)
	other := newMockCollector("storage-size")
	writer.RegisterCollector(collector)
	writer.RegisterCollector(other)

	ts := time.Now().Truncate(time.Minute).Add(time.Minute).Unix()
	collector.Collect(map[string]any{"id": 1, "value": "first"})
	other.Collect(map[string]any{"id": 9, "value": "other"})
	writer.FlushCategory(ctx, category, ts)
	re.Empty(collector.getCollectedData())
	re.Len(collector.getFlushedData(), 1)

	// The minute loop reaches the same timestamp while this category already
	// has an object. Its new batch stays pending. Another category still flushes.
	collector.Collect(map[string]any{"id": 2, "value": "second"})
	writer.flushMeteringData(ctx, ts)
	re.Len(collector.getCollectedData(), 1)
	re.Len(collector.getFlushedData(), 1)
	re.Empty(other.getCollectedData())
	re.Len(readMeteringData(ctx, re, reader, category, ts), 1)

	writer.flushMeteringData(ctx, ts+60)
	re.Empty(collector.getCollectedData())
	re.Len(collector.getFlushedData(), 2)
	re.Len(readMeteringData(ctx, re, reader, category, ts+60), 1)
}

func TestEmptyFlushDoesNotReserveTheMinute(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	writer, _ := newLocalWriter(ctx, re, t.TempDir())
	defer writer.Stop()

	collector := newMockCollector("columnar-sync")
	writer.RegisterCollector(collector)
	ts := time.Now().Truncate(time.Minute).Add(time.Minute).Unix()
	writer.FlushCategory(ctx, "columnar-sync", ts)

	collector.Collect(map[string]any{"id": 1, "value": "later"})
	writer.flushMeteringData(ctx, ts)
	re.Empty(collector.getCollectedData())
	re.Len(collector.getFlushedData(), 1)
}
