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

package metrics

import (
	"maps"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
)

const (
	namespace              = "resource_manager_client"
	requestSubsystem       = "request"
	tokenRequestSubsystem  = "token_request"
	resourceGroupSubsystem = "resource_group"
	resourceSubsystem      = "resource"

	// TODO: remove old label in 8.x
	resourceGroupNameLabel    = "name"
	newResourceGroupNameLabel = "resource_group"

	typeLabel      = "type"
	directionLabel = "direction"
)

var registerOnce sync.Once

var (
	// ResourceGroupStatusGauge comments placeholder
	ResourceGroupStatusGauge *prometheus.GaugeVec
	// SuccessfulRequestDuration comments placeholder
	SuccessfulRequestDuration *prometheus.HistogramVec
	// FailedLimitReserveDuration comments placeholder
	FailedLimitReserveDuration *prometheus.HistogramVec
	// FailedRequestCounter comments placeholder
	FailedRequestCounter *prometheus.CounterVec
	// GroupRunningKVRequestCounter comments placeholder
	GroupRunningKVRequestCounter *prometheus.GaugeVec
	// RequestRetryCounter comments placeholder
	RequestRetryCounter *prometheus.CounterVec
	// TokenRequestDuration comments placeholder
	TokenRequestDuration *prometheus.HistogramVec
	// ResourceGroupTokenRequestCounter comments placeholder
	ResourceGroupTokenRequestCounter *prometheus.CounterVec
	// LowTokenRequestNotifyCounter comments placeholder
	LowTokenRequestNotifyCounter *prometheus.CounterVec
	// TokenConsumedHistogram comments placeholder
	TokenConsumedHistogram *prometheus.HistogramVec
	// FailedTokenRequestDuration comments placeholder, WithLabelValues is a heavy operation, define variable to avoid call it every time.
	FailedTokenRequestDuration prometheus.Observer
	// SuccessfulTokenRequestDuration comments placeholder, WithLabelValues is a heavy operation, define variable to avoid call it every time.
	SuccessfulTokenRequestDuration prometheus.Observer
	// TokenConsumedByTypeCounter tracks RU consumption flow broken down by RU type (rru/wru) and direction (charge/refund).
	TokenConsumedByTypeCounter *prometheus.CounterVec
	// ActualGrantTokensCounter tracks RU tokens actually granted by PD per resource group.
	ActualGrantTokensCounter *prometheus.CounterVec
	// TokenBalanceGauge exposes the current available token balance per resource group.
	TokenBalanceGauge *prometheus.GaugeVec
	// FillRateGauge exposes the current effective fill rate (RU/s) per resource group.
	FillRateGauge *prometheus.GaugeVec
	// BurstLimitGauge exposes the current burst limit per resource group.
	BurstLimitGauge *prometheus.GaugeVec
	// AvgRUPerSecGauge exposes the estimated average RU consumption rate per resource group.
	AvgRUPerSecGauge *prometheus.GaugeVec
	// DemandRUPerSecGauge exposes the estimated pre-throttling demand RU/s per resource group.
	DemandRUPerSecGauge *prometheus.GaugeVec
	// ThrottledGauge exposes whether each resource group is currently in throttled (trickle) mode.
	ThrottledGauge *prometheus.GaugeVec
	// ReadByteCost tracks client-side read bytes per resource group.
	ReadByteCost *prometheus.CounterVec
	// WriteByteCost tracks client-side write bytes per resource group and direction (charge/refund).
	WriteByteCost *prometheus.CounterVec
	// KVCPUCost tracks client-side KV CPU time in milliseconds per resource group.
	KVCPUCost *prometheus.CounterVec
	// SQLCPUCost tracks client-side SQL CPU time in milliseconds per resource group.
	SQLCPUCost *prometheus.CounterVec

	// CopReadPrechargeCounter counts read coprocessor RPCs that carried a positive
	// PredictedReadBytes hint and triggered RC read-byte pre-charge.
	CopReadPrechargeCounter *prometheus.CounterVec
	// CopReadNoPrechargeCounter counts read coprocessor RPCs without a positive
	// PredictedReadBytes hint, so request-side read-byte pre-charge was skipped.
	CopReadNoPrechargeCounter *prometheus.CounterVec

	// PagingPrechargeBytesCounter accumulates bytes used as the RC paging pre-charge basis
	// (sum of predicted hints from coprocessor RPCs).
	PagingPrechargeBytesCounter *prometheus.CounterVec
	// PagingActualBytesCounter accumulates actual bytes read by pre-charged coprocessor RPCs.
	PagingActualBytesCounter *prometheus.CounterVec
	// PagingPredictionResidualBytes records the distribution of (actual - predicted) read
	// bytes for pre-charged coprocessor RPCs.
	PagingPredictionResidualBytes *prometheus.HistogramVec
)

func init() {
	initMetrics(nil)
}

func initMetrics(constLabels prometheus.Labels) {
	ResourceGroupStatusGauge = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace:   namespace,
			Subsystem:   resourceGroupSubsystem,
			Name:        "status",
			Help:        "Status of the resource group.",
			ConstLabels: constLabels,
		}, []string{resourceGroupNameLabel, newResourceGroupNameLabel})

	SuccessfulRequestDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace:   namespace,
			Subsystem:   requestSubsystem,
			Name:        "success",
			Buckets:     []float64{0.0005, .005, .01, .05, .1, .5, 1, 5, 10, 20, 25, 30, 60, 600, 1800, 3600}, // 0.0005 ~ 1h
			Help:        "Bucketed histogram of wait duration of successful request.",
			ConstLabels: constLabels,
		}, []string{resourceGroupNameLabel, newResourceGroupNameLabel})

	FailedLimitReserveDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace:   namespace,
			Subsystem:   requestSubsystem,
			Name:        "limit_reserve_time_failed",
			Buckets:     []float64{0.0005, .01, .05, .1, .5, 1, 5, 10, 20, 25, 30, 60, 600, 1800, 3600, 86400}, // 0.0005 ~ 24h
			Help:        "Bucketed histogram of wait duration of failed request.",
			ConstLabels: constLabels,
		}, []string{resourceGroupNameLabel, newResourceGroupNameLabel})

	FailedRequestCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace:   namespace,
			Subsystem:   requestSubsystem,
			Name:        "fail",
			Help:        "Counter of failed request.",
			ConstLabels: constLabels,
		}, []string{resourceGroupNameLabel, newResourceGroupNameLabel, typeLabel})

	GroupRunningKVRequestCounter = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace:   namespace,
			Subsystem:   requestSubsystem,
			Name:        "running_kv_request",
			Help:        "Counter of running kv request.",
			ConstLabels: constLabels,
		}, []string{newResourceGroupNameLabel})

	RequestRetryCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace:   namespace,
			Subsystem:   requestSubsystem,
			Name:        "retry",
			Help:        "Counter of retry time for request.",
			ConstLabels: constLabels,
		}, []string{resourceGroupNameLabel, newResourceGroupNameLabel})

	TokenRequestDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace:   namespace,
			Subsystem:   tokenRequestSubsystem,
			Buckets:     prometheus.ExponentialBuckets(0.001, 2, 13), // 1ms ~ 8s
			Name:        "duration",
			Help:        "Bucketed histogram of latency(s) of token request.",
			ConstLabels: constLabels,
		}, []string{"type"})

	ResourceGroupTokenRequestCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace:   namespace,
			Subsystem:   tokenRequestSubsystem,
			Name:        "resource_group",
			Help:        "Counter of token request by every resource group.",
			ConstLabels: constLabels,
		}, []string{resourceGroupNameLabel, newResourceGroupNameLabel})

	LowTokenRequestNotifyCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace:   namespace,
			Subsystem:   tokenRequestSubsystem,
			Name:        "low_token_notified",
			Help:        "Counter of low token request.",
			ConstLabels: constLabels,
		}, []string{newResourceGroupNameLabel})
	TokenConsumedHistogram = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace:   namespace,
			Subsystem:   tokenRequestSubsystem,
			Name:        "consume",
			Buckets:     []float64{.5, 1, 2, 5, 10, 15, 20, 40, 64, 128, 256, 512, 1024, 2048}, // 0 ~ 2048
			Help:        "Bucketed histogram of token consume.",
			ConstLabels: constLabels,
		}, []string{newResourceGroupNameLabel})

	// WithLabelValues is a heavy operation, define variable to avoid call it every time.
	FailedTokenRequestDuration = TokenRequestDuration.WithLabelValues("fail")
	SuccessfulTokenRequestDuration = TokenRequestDuration.WithLabelValues("success")
	TokenConsumedByTypeCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace:   namespace,
			Subsystem:   resourceGroupSubsystem,
			Name:        "consume_by_type",
			Help:        "Counter of token consumption flow broken down by RU type and direction.",
			ConstLabels: constLabels,
		}, []string{newResourceGroupNameLabel, typeLabel, directionLabel})

	ActualGrantTokensCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace:   namespace,
			Subsystem:   resourceGroupSubsystem,
			Name:        "actual_grant_tokens",
			Help:        "Counter of RU tokens actually granted by PD per resource group.",
			ConstLabels: constLabels,
		}, []string{newResourceGroupNameLabel})

	TokenBalanceGauge = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace:   namespace,
			Subsystem:   resourceGroupSubsystem,
			Name:        "token_balance",
			Help:        "Current available token balance in the limiter per resource group.",
			ConstLabels: constLabels,
		}, []string{newResourceGroupNameLabel})

	FillRateGauge = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace:   namespace,
			Subsystem:   resourceGroupSubsystem,
			Name:        "fill_rate",
			Help:        "Current effective fill rate (RU/s) of the limiter per resource group.",
			ConstLabels: constLabels,
		}, []string{newResourceGroupNameLabel})

	BurstLimitGauge = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace:   namespace,
			Subsystem:   resourceGroupSubsystem,
			Name:        "burst_limit",
			Help:        "Current burst limit of the limiter per resource group.",
			ConstLabels: constLabels,
		}, []string{newResourceGroupNameLabel})

	AvgRUPerSecGauge = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace:   namespace,
			Subsystem:   resourceGroupSubsystem,
			Name:        "avg_ru_per_sec",
			Help:        "Estimated average RU consumption rate per second (EMA) per resource group.",
			ConstLabels: constLabels,
		}, []string{newResourceGroupNameLabel})

	DemandRUPerSecGauge = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace:   namespace,
			Subsystem:   resourceGroupSubsystem,
			Name:        "demand_ru_per_sec",
			Help:        "Estimated pre-throttling demand RU/s per resource group.",
			ConstLabels: constLabels,
		}, []string{newResourceGroupNameLabel})

	ThrottledGauge = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace:   namespace,
			Subsystem:   resourceGroupSubsystem,
			Name:        "throttled",
			Help:        "Whether the resource group is currently in throttled (trickle) mode. 1 = throttled, 0 = normal.",
			ConstLabels: constLabels,
		}, []string{newResourceGroupNameLabel})

	ReadByteCost = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace:   namespace,
			Subsystem:   resourceSubsystem,
			Name:        "read_byte_sum",
			Help:        "Counter of the read byte cost for all resource groups on the client side.",
			ConstLabels: constLabels,
		}, []string{newResourceGroupNameLabel})

	WriteByteCost = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace:   namespace,
			Subsystem:   resourceSubsystem,
			Name:        "write_byte_sum",
			Help:        "Counter of the write byte cost flow for all resource groups on the client side.",
			ConstLabels: constLabels,
		}, []string{newResourceGroupNameLabel, directionLabel})

	KVCPUCost = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace:   namespace,
			Subsystem:   resourceSubsystem,
			Name:        "kv_cpu_time_ms_sum",
			Help:        "Counter of the KV CPU time cost in milliseconds for all resource groups on the client side.",
			ConstLabels: constLabels,
		}, []string{newResourceGroupNameLabel})

	SQLCPUCost = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace:   namespace,
			Subsystem:   resourceSubsystem,
			Name:        "sql_cpu_time_ms_sum",
			Help:        "Counter of the SQL CPU time cost in milliseconds for all resource groups on the client side.",
			ConstLabels: constLabels,
		}, []string{newResourceGroupNameLabel})

	CopReadPrechargeCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace:   namespace,
			Subsystem:   requestSubsystem,
			Name:        "cop_read_precharge_total",
			Help:        "Counter of read coprocessor RPCs that carried a positive PredictedReadBytes hint and triggered request-side read-byte pre-charge.",
			ConstLabels: constLabels,
		}, []string{newResourceGroupNameLabel})

	CopReadNoPrechargeCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace:   namespace,
			Subsystem:   requestSubsystem,
			Name:        "cop_read_no_precharge_total",
			Help:        "Counter of read coprocessor RPCs that reached the RC interceptor without a positive PredictedReadBytes hint, so request-side read-byte pre-charge was skipped.",
			ConstLabels: constLabels,
		}, []string{newResourceGroupNameLabel})

	PagingPrechargeBytesCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace:   namespace,
			Subsystem:   requestSubsystem,
			Name:        "paging_precharge_bytes_total",
			Help:        "Sum of bytes used as the RC paging pre-charge basis (predicted hint from coprocessor RPCs).",
			ConstLabels: constLabels,
		}, []string{newResourceGroupNameLabel})

	PagingActualBytesCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace:   namespace,
			Subsystem:   requestSubsystem,
			Name:        "paging_actual_bytes_total",
			Help:        "Sum of actual bytes read by pre-charged coprocessor RPCs.",
			ConstLabels: constLabels,
		}, []string{newResourceGroupNameLabel})

	PagingPredictionResidualBytes = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Subsystem: requestSubsystem,
			Name:      "paging_prediction_residual_bytes",
			// Signed residual = actual - predicted for a single coprocessor
			// RPC response. Buckets span ±64MB to cover per-RPC prediction
			// residuals in both directions while factor-4 spacing keeps
			// resolution near zero.
			Buckets:     []float64{-67108864, -16777216, -4194304, -1048576, -262144, -65536, -16384, -4096, 0, 4096, 16384, 65536, 262144, 1048576, 4194304, 16777216, 67108864},
			Help:        "Histogram of signed (actual_read_bytes - predicted_read_bytes) for pre-charged coprocessor RPCs. Use bucket series for distribution/quantiles; _sum is non-monotonic because observations can be negative.",
			ConstLabels: constLabels,
		}, []string{newResourceGroupNameLabel})
}

// InitAndRegisterMetrics registers the process-wide resource group metrics once
// using the constant labels from the first call.
func InitAndRegisterMetrics(constLabels prometheus.Labels) {
<<<<<<< HEAD
	initMetrics(constLabels)
	prometheus.MustRegister(ResourceGroupStatusGauge)
	prometheus.MustRegister(SuccessfulRequestDuration)
	prometheus.MustRegister(FailedRequestCounter)
	prometheus.MustRegister(FailedLimitReserveDuration)
	prometheus.MustRegister(GroupRunningKVRequestCounter)
	prometheus.MustRegister(RequestRetryCounter)
	prometheus.MustRegister(TokenRequestDuration)
	prometheus.MustRegister(ResourceGroupTokenRequestCounter)
	prometheus.MustRegister(LowTokenRequestNotifyCounter)
	prometheus.MustRegister(TokenConsumedHistogram)
	prometheus.MustRegister(TokenConsumedByTypeCounter)
	prometheus.MustRegister(ActualGrantTokensCounter)
	prometheus.MustRegister(TokenBalanceGauge)
	prometheus.MustRegister(FillRateGauge)
	prometheus.MustRegister(BurstLimitGauge)
	prometheus.MustRegister(AvgRUPerSecGauge)
	prometheus.MustRegister(DemandRUPerSecGauge)
	prometheus.MustRegister(ThrottledGauge)
	prometheus.MustRegister(ReadByteCost)
	prometheus.MustRegister(WriteByteCost)
	prometheus.MustRegister(KVCPUCost)
	prometheus.MustRegister(SQLCPUCost)
	prometheus.MustRegister(CopReadPrechargeCounter)
	prometheus.MustRegister(CopReadNoPrechargeCounter)
	prometheus.MustRegister(PagingPrechargeBytesCounter)
	prometheus.MustRegister(PagingActualBytesCounter)
	prometheus.MustRegister(PagingPredictionResidualBytes)
=======
	registerOnce.Do(func() {
		if _, ok := constLabels["le"]; ok {
			panic(`"le" is not allowed as label name in histograms`)
		}
		reg := prometheus.DefaultRegisterer
		if len(constLabels) > 0 {
			reg = prometheus.WrapRegistererWith(maps.Clone(constLabels), reg)
		}
		reg.MustRegister(
			ResourceGroupStatusGauge,
			SuccessfulRequestDuration,
			FailedRequestCounter,
			FailedLimitReserveDuration,
			GroupRunningKVRequestCounter,
			RequestRetryCounter,
			TokenRequestDuration,
			ResourceGroupTokenRequestCounter,
			LowTokenRequestNotifyCounter,
			TokenConsumedHistogram,
			RequestSourceRUCounter,
			CopReadPrechargeCounter,
			CopReadNoPrechargeCounter,
			PagingPrechargeBytesCounter,
			PagingActualBytesCounter,
			PagingPredictionResidualBytes,
		)
	})
>>>>>>> fdb7f7a63f (client/metrics: initialize collectors once to fix init data races (#11718))
}
