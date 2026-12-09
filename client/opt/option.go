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

package opt

import (
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"

	"github.com/pingcap/errors"

	"github.com/tikv/pd/client/pkg/retry"
)

const (
	defaultPDTimeout                             = 3 * time.Second
	maxInitClusterRetries                        = 100
	defaultMaxTSOBatchWaitInterval time.Duration = 0
	defaultEnableTSOFollowerProxy                = false
	defaultEnableFollowerHandle                  = false
	defaultTSOClientRPCConcurrency               = 1
	defaultEnableRouterClient                    = true
)

// DynamicOption is used to distinguish the dynamic option type.
type DynamicOption int

const (
	// MaxTSOBatchWaitInterval is the max TSO batch wait interval option.
	// It is stored as time.Duration and should be between 0 and 10ms.
	MaxTSOBatchWaitInterval DynamicOption = iota
	// EnableTSOFollowerProxy is the TSO Follower Proxy option.
	// It is stored as bool.
	EnableTSOFollowerProxy
	// EnableFollowerHandle is the follower handle option.
	EnableFollowerHandle
	// TSOClientRPCConcurrency controls the amount of ongoing TSO RPC requests at the same time in a single TSO client.
	TSOClientRPCConcurrency
	// EnableRouterClient is the router client option.
	// It is stored as bool.
	EnableRouterClient

	dynamicOptionCount
)

// Option is the configurable option for the PD client.
// It provides the ability to change some PD client's options online from the outside.
type Option struct {
	// Static options.
	GRPCDialOptions   []grpc.DialOption
	Timeout           time.Duration
	MaxRetryTimes     int
	EnableForwarding  bool
	UseTSOServerProxy bool
	MetricsLabels     prometheus.Labels
	InitMetrics       bool
	Backoffer         *retry.Backoffer

	// Dynamic options.
	dynamicOptions [dynamicOptionCount]atomic.Value

	EnableTSOFollowerProxyCh chan struct{}
	EnableFollowerHandleCh   chan struct{}
	EnableRouterClientCh     chan struct{}
}

// NewOption creates a new PD client option with the default values set.
func NewOption() *Option {
	co := &Option{
		Timeout:                  defaultPDTimeout,
		MaxRetryTimes:            maxInitClusterRetries,
		EnableTSOFollowerProxyCh: make(chan struct{}, 1),
		EnableFollowerHandleCh:   make(chan struct{}, 1),
		EnableRouterClientCh:     make(chan struct{}, 1),
		InitMetrics:              true,
	}

	co.dynamicOptions[MaxTSOBatchWaitInterval].Store(defaultMaxTSOBatchWaitInterval)
	co.dynamicOptions[EnableTSOFollowerProxy].Store(defaultEnableTSOFollowerProxy)
	co.dynamicOptions[EnableFollowerHandle].Store(defaultEnableFollowerHandle)
	co.dynamicOptions[TSOClientRPCConcurrency].Store(defaultTSOClientRPCConcurrency)
	co.dynamicOptions[EnableRouterClient].Store(defaultEnableRouterClient)
	return co
}

// SetMaxTSOBatchWaitInterval sets the max TSO batch wait interval option.
// It only accepts the interval value between 0 and 10ms.
func (o *Option) SetMaxTSOBatchWaitInterval(interval time.Duration) error {
	if interval < 0 || interval > 10*time.Millisecond {
		return errors.New("[pd] invalid max TSO batch wait interval, should be between 0 and 10ms")
	}
	o.dynamicOptions[MaxTSOBatchWaitInterval].CompareAndSwap(o.GetMaxTSOBatchWaitInterval(), interval)
	return nil
}

// SetEnableFollowerHandle set the Follower Handle option.
func (o *Option) SetEnableFollowerHandle(enable bool) {
	if o.dynamicOptions[EnableFollowerHandle].CompareAndSwap(!enable, enable) {
		select {
		case o.EnableFollowerHandleCh <- struct{}{}:
		default:
		}
	}
}

// GetEnableFollowerHandle gets the Follower Handle enable option.
func (o *Option) GetEnableFollowerHandle() bool {
	return o.dynamicOptions[EnableFollowerHandle].Load().(bool)
}

// GetMaxTSOBatchWaitInterval gets the max TSO batch wait interval option.
func (o *Option) GetMaxTSOBatchWaitInterval() time.Duration {
	return o.dynamicOptions[MaxTSOBatchWaitInterval].Load().(time.Duration)
}

// SetEnableTSOFollowerProxy sets the TSO Follower Proxy option.
func (o *Option) SetEnableTSOFollowerProxy(enable bool) {
	if o.dynamicOptions[EnableTSOFollowerProxy].CompareAndSwap(!enable, enable) {
		select {
		case o.EnableTSOFollowerProxyCh <- struct{}{}:
		default:
		}
	}
}

// GetEnableTSOFollowerProxy gets the TSO Follower Proxy option.
func (o *Option) GetEnableTSOFollowerProxy() bool {
	return o.dynamicOptions[EnableTSOFollowerProxy].Load().(bool)
}

// SetTSOClientRPCConcurrency sets the TSO client RPC concurrency option.
func (o *Option) SetTSOClientRPCConcurrency(value int) {
	o.dynamicOptions[TSOClientRPCConcurrency].CompareAndSwap(o.GetTSOClientRPCConcurrency(), value)
}

// GetTSOClientRPCConcurrency gets the TSO client RPC concurrency option.
func (o *Option) GetTSOClientRPCConcurrency() int {
	return o.dynamicOptions[TSOClientRPCConcurrency].Load().(int)
}

// SetEnableRouterClient sets the router client option.
func (o *Option) SetEnableRouterClient(enable bool) {
	if o.dynamicOptions[EnableRouterClient].CompareAndSwap(!enable, enable) {
		select {
		case o.EnableRouterClientCh <- struct{}{}:
		default:
		}
	}
}

// GetEnableRouterClient gets the router client option.
func (o *Option) GetEnableRouterClient() bool {
	return o.dynamicOptions[EnableRouterClient].Load().(bool)
}

// ClientOption configures client.
type ClientOption func(*Option)

// WithGRPCDialOptions configures the client with gRPC dial options.
func WithGRPCDialOptions(opts ...grpc.DialOption) ClientOption {
	return func(op *Option) {
		op.GRPCDialOptions = append(op.GRPCDialOptions, opts...)
	}
}

// WithCustomTimeoutOption configures the client with timeout option.
func WithCustomTimeoutOption(timeout time.Duration) ClientOption {
	return func(op *Option) {
		op.Timeout = timeout
	}
}

// WithForwardingOption configures the client with forwarding option.
func WithForwardingOption(enableForwarding bool) ClientOption {
	return func(op *Option) {
		op.EnableForwarding = enableForwarding
	}
}

// WithTSOServerProxyOption configures the client to use TSO server proxy,
// i.e., the client will send TSO requests to the API leader (the TSO server
// proxy) which will forward the requests to the TSO servers.
func WithTSOServerProxyOption(useTSOServerProxy bool) ClientOption {
	return func(op *Option) {
		op.UseTSOServerProxy = useTSOServerProxy
	}
}

// WithMaxErrorRetry configures the client max retry times when connect meets error.
func WithMaxErrorRetry(count int) ClientOption {
	return func(op *Option) {
		op.MaxRetryTimes = count
	}
}

// WithMetricsLabels sets the constant labels used when the client registers metrics.
//
// Deprecated: Call metrics.InitAndRegisterMetrics once at process startup
// before creating clients.
func WithMetricsLabels(labels prometheus.Labels) ClientOption {
	return func(op *Option) {
		op.MetricsLabels = labels
	}
}

// WithInitMetricsOption controls whether creating the client registers metrics.
//
// Deprecated: Call metrics.InitAndRegisterMetrics once at process startup
// before creating clients.
func WithInitMetricsOption(initMetrics bool) ClientOption {
	return func(op *Option) {
		op.InitMetrics = initMetrics
	}
}

// WithBackoffer configures the client with backoffer.
func WithBackoffer(bo *retry.Backoffer) ClientOption {
	return func(op *Option) {
		op.Backoffer = bo
	}
}

// WithEnableRouterClient configures the client with router client option.
func WithEnableRouterClient(enable bool) ClientOption {
	return func(op *Option) {
		op.SetEnableRouterClient(enable)
	}
}

// WithEnableFollowerHandle configures the client with allow follower handle option.
func WithEnableFollowerHandle(enable bool) ClientOption {
	return func(op *Option) {
		op.SetEnableFollowerHandle(enable)
	}
}

// GetStoreOp represents available options when getting stores.
type GetStoreOp struct {
	ExcludeTombstone         bool
	AllowRouterServiceHandle bool
}

// GetStoreOption configures GetStoreOp.
type GetStoreOption func(*GetStoreOp)

// WithExcludeTombstone excludes tombstone stores from the result.
func WithExcludeTombstone() GetStoreOption {
	return func(op *GetStoreOp) { op.ExcludeTombstone = true }
}

// WithAllowRouterServiceHandleStoreRequest means that client can use router service to handle this store request.
func WithAllowRouterServiceHandleStoreRequest() GetStoreOption {
	return func(op *GetStoreOp) { op.AllowRouterServiceHandle = true }
}

// WithPDLeaderHandleStoreRequestOnly means the store request must be handled by PD leader.
func WithPDLeaderHandleStoreRequestOnly() GetStoreOption {
	return func(op *GetStoreOp) {
		op.AllowRouterServiceHandle = false
	}
}

// RegionsOp represents available options when operate regions
type RegionsOp struct {
	Group          string
	RetryLimit     uint64
	SkipStoreLimit bool
}

// RegionsOption configures RegionsOp
type RegionsOption func(op *RegionsOp)

// WithGroup specify the group during Scatter/Split Regions
func WithGroup(group string) RegionsOption {
	return func(op *RegionsOp) { op.Group = group }
}

// WithRetry specify the retry limit during Scatter/Split Regions
func WithRetry(retry uint64) RegionsOption {
	return func(op *RegionsOp) { op.RetryLimit = retry }
}

// WithSkipStoreLimit specify if skip the store limit check during Scatter/Split Regions
func WithSkipStoreLimit() RegionsOption {
	return func(op *RegionsOp) { op.SkipStoreLimit = true }
}

// GetRegionOp represents available options when getting regions.
type GetRegionOp struct {
	NeedBuckets                  bool
	AllowFollowerHandle          bool
	OutputMustContainAllKeyRange bool
	AllowRouterServiceHandle     bool
}

// Apply applies the given options to op.
func (op *GetRegionOp) Apply(opts ...GetRegionOption) {
	for _, opt := range opts {
		opt(op)
	}
}

// GetRegionOption configures GetRegionOp.
type GetRegionOption func(op *GetRegionOp)

// WithBuckets means getting region and its buckets.
func WithBuckets() GetRegionOption {
	return func(op *GetRegionOp) { op.NeedBuckets = true }
}

// WithAllowFollowerHandle means that client can send request to follower and let it handle this request.
func WithAllowFollowerHandle() GetRegionOption {
	return func(op *GetRegionOp) { op.AllowFollowerHandle = true }
}

// WithAllowRouterServiceHandle means that client can use router service to handle this request.
func WithAllowRouterServiceHandle() GetRegionOption {
	return func(op *GetRegionOp) { op.AllowRouterServiceHandle = true }
}

// WithOutputMustContainAllKeyRange means the output must contain all key ranges.
func WithOutputMustContainAllKeyRange() GetRegionOption {
	return func(op *GetRegionOp) { op.OutputMustContainAllKeyRange = true }
}

// WithAllowPDLeaderOnly means the request must be handled by PD leader.
func WithAllowPDLeaderOnly() GetRegionOption {
	return func(op *GetRegionOp) {
		op.AllowRouterServiceHandle = false
		op.AllowFollowerHandle = false
	}
}

// MetaStorageOp represents available options when using meta storage client.
type MetaStorageOp struct {
	RangeEnd         []byte
	Revision         int64
	PrevKv           bool
	Lease            int64
	Limit            int64
	IsOptsWithPrefix bool
}

// MetaStorageOption configures MetaStorageOp.
type MetaStorageOption func(*MetaStorageOp)

// WithLimit specifies the limit of the key.
func WithLimit(limit int64) MetaStorageOption {
	return func(op *MetaStorageOp) { op.Limit = limit }
}

// WithRangeEnd specifies the range end of the key.
func WithRangeEnd(rangeEnd []byte) MetaStorageOption {
	return func(op *MetaStorageOp) { op.RangeEnd = rangeEnd }
}

// WithRev specifies the start revision of the key.
func WithRev(revision int64) MetaStorageOption {
	return func(op *MetaStorageOp) { op.Revision = revision }
}

// WithPrevKV specifies the previous key-value pair of the key.
func WithPrevKV() MetaStorageOption {
	return func(op *MetaStorageOp) { op.PrevKv = true }
}

// WithLease specifies the lease of the key.
func WithLease(lease int64) MetaStorageOption {
	return func(op *MetaStorageOp) { op.Lease = lease }
}

// WithPrefix specifies the prefix of the key.
func WithPrefix() MetaStorageOption {
	return func(op *MetaStorageOp) {
		op.IsOptsWithPrefix = true
	}
}
