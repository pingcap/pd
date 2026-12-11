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

package server

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"

	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/kvproto/pkg/schedulingpb"
	"github.com/pingcap/log"

	bs "github.com/tikv/pd/pkg/basicserver"
	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/mcs/registry"
	"github.com/tikv/pd/pkg/mcs/scheduling/server/meta"
	"github.com/tikv/pd/pkg/utils/apiutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/logutil"
	"github.com/tikv/pd/pkg/versioninfo"
)

// SetUpRestHandler is a hook to sets up the REST service.
var SetUpRestHandler = func(*Service) (http.Handler, apiutil.APIServiceGroup) {
	return dummyRestService{}, apiutil.APIServiceGroup{}
}

type dummyRestService struct{}

// ServeHTTP implements the http.Handler interface.
func (dummyRestService) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusNotImplemented)
	w.Write([]byte("not implemented"))
}

// Service is the scheduling grpc service.
type Service struct {
	*Server
}

// NewService creates a new scheduling service.
func NewService(svr bs.Server) registry.RegistrableService {
	server, ok := svr.(*Server)
	if !ok {
		log.Fatal("create scheduling server failed")
	}
	return &Service{
		Server: server,
	}
}

// heartbeatServer wraps Scheduling_RegionHeartbeatServer to ensure when any error
// occurs on Send() or Recv(), both endpoints will be closed.
type heartbeatServer struct {
	stream schedulingpb.Scheduling_RegionHeartbeatServer
	closed atomic.Int32
}

// Send implements the HeartbeatStream interface.
func (s *heartbeatServer) Send(m core.RegionHeartbeatResponse) error {
	if s.closed.Load() == 1 {
		return io.EOF
	}
	done := make(chan error, 1)
	go func() {
		defer logutil.LogPanic()
		done <- s.stream.Send(m.(*schedulingpb.RegionHeartbeatResponse))
	}()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case err := <-done:
		if err != nil {
			s.closed.Store(1)
		}
		return errors.WithStack(err)
	case <-timer.C:
		s.closed.Store(1)
		return errs.ErrSendHeartbeatTimeout
	}
}

func (s *heartbeatServer) recv() (*schedulingpb.RegionHeartbeatRequest, error) {
	if s.closed.Load() == 1 {
		return nil, io.EOF
	}
	req, err := s.stream.Recv()
	if err != nil {
		s.closed.Store(1)
		return nil, errors.WithStack(err)
	}
	return req, nil
}

// RegionHeartbeat implements gRPC SchedulingServer.
func (s *Service) RegionHeartbeat(stream schedulingpb.Scheduling_RegionHeartbeatServer) error {
	var (
		server   = &heartbeatServer{stream: stream}
		cancel   context.CancelFunc
		lastBind time.Time
	)
	defer func() {
		// cancel the forward stream
		if cancel != nil {
			cancel()
		}
	}()

	for {
		request, err := server.recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return errors.WithStack(err)
		}

		c := s.GetCluster()
		if c == nil {
			resp := &schedulingpb.RegionHeartbeatResponse{Header: notBootstrappedHeader()}
			err := server.Send(resp)
			return errors.WithStack(err)
		}

		storeID := request.GetLeader().GetStoreId()
		store := c.GetStore(storeID)
		if store == nil {
			return errors.Errorf("invalid store ID %d, not found", storeID)
		}
		if store.IsRemoved() {
			log.Debug("skip region heartbeat from tombstone store", zap.Uint64("store-id", storeID))
			continue
		}

		storeAddress := store.GetAddress()
		storeLabel := strconv.FormatUint(storeID, 10)

		if time.Since(lastBind) > time.Minute {
			streams := c.GetHeartbeatStreams()
			if streams == nil {
				resp := &schedulingpb.RegionHeartbeatResponse{Header: notBootstrappedHeader()}
				err := server.Send(resp)
				return errors.WithStack(err)
			}
			streams.BindStream(storeID, server)
			lastBind = time.Now()
		}

		start := time.Now()
		// scheduling service doesn't sync the pd server config, so we use 0 here
		region := core.RegionFromHeartbeat(request, 0)
		err = c.HandleRegionHeartbeat(region)
		if err != nil {
			regionHeartbeatCounter.WithLabelValues(storeAddress, storeLabel, "error").Inc()
			regionHeartbeatHandleDuration.WithLabelValues(storeAddress, storeLabel).Observe(time.Since(start).Seconds())
			log.Debug("failed handle region heartbeat", zap.Error(err))
			continue
		}

		regionHeartbeatCounter.WithLabelValues(storeAddress, storeLabel, "success").Inc()
		regionHeartbeatHandleDuration.WithLabelValues(storeAddress, storeLabel).Observe(time.Since(start).Seconds())
	}
}

// RegionBuckets implements gRPC SchedulingServer.
func (s *Service) RegionBuckets(stream schedulingpb.Scheduling_RegionBucketsServer) error {
	var cancel context.CancelFunc
	defer func() {
		// cancel the forward stream
		if cancel != nil {
			cancel()
		}
	}()

	for {
		request, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return errors.WithStack(err)
		}

		c := s.GetCluster()
		if c == nil {
			resp := &schedulingpb.RegionBucketsResponse{Header: notBootstrappedHeader()}
			err := stream.Send(resp)
			return errors.WithStack(err)
		}

		buckets := request.GetBuckets()
		if buckets == nil || len(buckets.Keys) == 0 {
			continue
		}

		var (
			storeLabel   string
			storeAddress string
		)
		store := c.GetLeaderStoreByRegionID(buckets.GetRegionId())
		if store == nil {
			// As TiKV report buckets just after the region heartbeat, for new created region, PD may receive buckets report before the first region heartbeat is handled.
			// So we should not return error here.
			log.Debug("the store of the bucket in region is not found", zap.Uint64("region-id", buckets.GetRegionId()))
		} else if store.IsRemoved() {
			continue
		} else {
			storeLabel = strconv.FormatUint(store.GetID(), 10)
			storeAddress = store.GetAddress()
		}

		start := time.Now()
		err = c.HandleRegionBuckets(buckets)
		if err != nil {
			regionBucketsCounter.WithLabelValues(storeAddress, storeLabel, "error").Inc()
			regionBucketsHandleDuration.WithLabelValues(storeAddress, storeLabel).Observe(time.Since(start).Seconds())
			regionBucketsReportInterval.WithLabelValues(storeAddress, storeLabel).Observe(float64(buckets.GetPeriodInMs() / 1000))
			log.Debug("failed handle region buckets", zap.Error(err))
		} else {
			regionBucketsCounter.WithLabelValues(storeAddress, storeLabel, "success").Inc()
			regionBucketsHandleDuration.WithLabelValues(storeAddress, storeLabel).Observe(time.Since(start).Seconds())
			regionBucketsReportInterval.WithLabelValues(storeAddress, storeLabel).Observe(float64(buckets.GetPeriodInMs() / 1000))
		}
		response := &schedulingpb.RegionBucketsResponse{
			Header: wrapHeader(),
		}
		if err := stream.Send(response); err != nil {
			return errors.WithStack(err)
		}
	}
}

// StoreHeartbeat implements gRPC SchedulingServer.
func (s *Service) StoreHeartbeat(_ context.Context, request *schedulingpb.StoreHeartbeatRequest) (*schedulingpb.StoreHeartbeatResponse, error) {
	c := s.GetCluster()
	var metaWatcher *meta.Watcher
	if c != nil {
		metaWatcher = c.GetMetaWatcher()
	}
	if c == nil || metaWatcher == nil {
		return &schedulingpb.StoreHeartbeatResponse{Header: notBootstrappedHeader()}, nil
	}

	storeID := request.GetStats().GetStoreId()
	if c.GetStore(storeID) == nil {
		metaWatcher.GetStoreWatcher().ForceLoad()
	}

	store := c.GetStore(storeID)
	if store == nil {
		return &schedulingpb.StoreHeartbeatResponse{
			Header: wrapErrorToHeader(schedulingpb.ErrorType_UNKNOWN, fmt.Sprintf("store %v not found", storeID)),
		}, nil
	}
	if store.IsRemoved() {
		return &schedulingpb.StoreHeartbeatResponse{
			Header: wrapErrorToHeader(schedulingpb.ErrorType_UNKNOWN, fmt.Sprintf("store %v is tombstone", storeID)),
		}, nil
	}

	start := time.Now()
	storeAddress := store.GetAddress()
	storeLabel := strconv.FormatUint(storeID, 10)
	if err := c.HandleStoreHeartbeat(request); err != nil {
		storeHeartbeatCounter.WithLabelValues(storeAddress, storeLabel, "error").Inc()
		storeHeartbeatHandleDuration.WithLabelValues(storeAddress, storeLabel).Observe(time.Since(start).Seconds())
		log.Debug("handle store heartbeat failed", zap.Error(err))
	} else {
		storeHeartbeatCounter.WithLabelValues(storeAddress, storeLabel, "success").Inc()
		storeHeartbeatHandleDuration.WithLabelValues(storeAddress, storeLabel).Observe(time.Since(start).Seconds())
	}
	return &schedulingpb.StoreHeartbeatResponse{Header: wrapHeader()}, nil
}

// SplitRegions split regions by the given split keys
func (s *Service) SplitRegions(ctx context.Context, request *schedulingpb.SplitRegionsRequest) (*schedulingpb.SplitRegionsResponse, error) {
	c := s.GetCluster()
	if c == nil {
		return &schedulingpb.SplitRegionsResponse{Header: notBootstrappedHeader()}, nil
	}
	finishedPercentage, newRegionIDs := c.GetRegionSplitter().SplitRegions(ctx, request.GetSplitKeys(), int(request.GetRetryLimit()))
	return &schedulingpb.SplitRegionsResponse{
		Header:             wrapHeader(),
		RegionsId:          newRegionIDs,
		FinishedPercentage: uint64(finishedPercentage),
	}, nil
}

// ScatterRegions implements gRPC SchedulingServer.
func (s *Service) ScatterRegions(_ context.Context, request *schedulingpb.ScatterRegionsRequest) (*schedulingpb.ScatterRegionsResponse, error) {
	c := s.GetCluster()
	if c == nil {
		return &schedulingpb.ScatterRegionsResponse{Header: notBootstrappedHeader()}, nil
	}

	opsCount, failures, err := c.GetRegionScatterer().ScatterRegionsByID(request.GetRegionsId(), request.GetGroup(), int(request.GetRetryLimit()), request.GetSkipStoreLimit())
	if err != nil {
		header := errorHeader(&schedulingpb.Error{
			Type:    schedulingpb.ErrorType_UNKNOWN,
			Message: err.Error(),
		})
		return &schedulingpb.ScatterRegionsResponse{Header: header}, nil
	}
	percentage := 100
	failedRegionIDs := make([]uint64, 0, len(failures))
	if len(failures) > 0 {
		percentage = 100 - 100*len(failures)/(opsCount+len(failures))
		log.Debug("scatter regions", zap.Errors("failures", func() []error {
			r := make([]error, 0, len(failures))
			for _, err := range failures {
				r = append(r, err)
			}
			return r
		}()))
		for regionID := range failures {
			failedRegionIDs = append(failedRegionIDs, regionID)
		}
	}
	return &schedulingpb.ScatterRegionsResponse{
		Header:             wrapHeader(),
		FinishedPercentage: uint64(percentage),
		FailedRegionsId:    failedRegionIDs,
	}, nil
}

// GetOperator gets information about the operator belonging to the specify region.
func (s *Service) GetOperator(_ context.Context, request *schedulingpb.GetOperatorRequest) (*schedulingpb.GetOperatorResponse, error) {
	c := s.GetCluster()
	if c == nil {
		return &schedulingpb.GetOperatorResponse{Header: notBootstrappedHeader()}, nil
	}

	opController := c.GetCoordinator().GetOperatorController()
	requestID := request.GetRegionId()
	r := opController.GetOperatorStatus(requestID)
	if r == nil {
		header := errorHeader(&schedulingpb.Error{
			Type:    schedulingpb.ErrorType_UNKNOWN,
			Message: "region not found",
		})
		return &schedulingpb.GetOperatorResponse{Header: header}, nil
	}

	return &schedulingpb.GetOperatorResponse{
		Header:   wrapHeader(),
		RegionId: requestID,
		Desc:     []byte(r.Desc()),
		Kind:     []byte(r.Kind().String()),
		Status:   r.Status,
	}, nil
}

// AskBatchSplit implements gRPC SchedulingServer.
func (s *Service) AskBatchSplit(ctx context.Context, request *schedulingpb.AskBatchSplitRequest) (*schedulingpb.AskBatchSplitResponse, error) {
	c := s.GetCluster()
	if c == nil {
		return &schedulingpb.AskBatchSplitResponse{Header: notBootstrappedHeader()}, nil
	}

	if request.GetRegion() == nil {
		return &schedulingpb.AskBatchSplitResponse{
			Header: wrapErrorToHeader(schedulingpb.ErrorType_UNKNOWN,
				"missing region for split"),
		}, nil
	}

	if c.IsSchedulingHalted() {
		return nil, errs.ErrSchedulingIsHalted.FastGenByArgs()
	}
	if !c.persistConfig.IsTikvRegionSplitEnabled() {
		return nil, errs.ErrSchedulerTiKVSplitDisabled.FastGenByArgs()
	}
	reqRegion := request.GetRegion()
	splitCount := request.GetSplitCount()
	err := c.ValidRegion(reqRegion)
	if err != nil {
		return &schedulingpb.AskBatchSplitResponse{
			Header: wrapErrorToHeader(schedulingpb.ErrorType_UNKNOWN, err.Error()),
		}, nil
	}
	region := c.GetRegion(reqRegion.GetId())
	splitRegion := region
	if reqRegion != nil && (splitRegion == nil || reqRegion.GetRegionEpoch().GetVersion() > splitRegion.GetRegionEpoch().GetVersion()) {
		// A child may request a split before its first heartbeat, even if it keeps the parent's ID.
		splitRegion = core.NewRegionInfo(reqRegion, nil)
	}
	// Unlike c.GetHeartbeatStreams, the coordinator's streams stay set after the cluster stops.
	if affinityManager := c.GetAffinityManager(); affinityManager != nil && !affinityManager.CheckSplit(splitRegion, request.GetReason(), c.GetCoordinator().GetHeartbeatStreams()) {
		return &schedulingpb.AskBatchSplitResponse{
			Header: wrapErrorToHeader(schedulingpb.ErrorType_UNKNOWN, "cannot split affinity region"),
		}, nil
	}
	if err := core.ValidateBatchSplitRequest(splitCount, reqRegion); err != nil {
		return &schedulingpb.AskBatchSplitResponse{
			Header: wrapErrorToHeader(schedulingpb.ErrorType_UNKNOWN, err.Error()),
		}, nil
	}
	splitIDs := make([]*pdpb.SplitID, 0, splitCount)
	recordRegions := make([]uint64, 0, splitCount+1)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(c.ctx, cancel)
	defer stop()
	// The validated response budget bounds the ID count well below uint32 capacity.
	requestIDCount := uint32(uint64(splitCount) * (1 + uint64(len(reqRegion.GetPeers()))))
	id, count, err := c.allocIDWithContext(ctx, requestIDCount)
	if err != nil {
		return nil, err
	}

	// If the PD leader does not support batch ID allocation, allocate IDs individually.
	if requestIDCount != count {
		// use non batch way to split region
		for range splitCount {
			newRegionID, _, err := c.allocIDWithContext(ctx, 1)
			if err != nil {
				return nil, err
			}
			peerIDs := make([]uint64, len(request.Region.Peers))
			for i := range peerIDs {
				peerIDs[i], _, err = c.allocIDWithContext(ctx, 1)
				if err != nil {
					return nil, err
				}
			}
			recordRegions = append(recordRegions, newRegionID)
			splitIDs = append(splitIDs, &pdpb.SplitID{
				NewRegionId: newRegionID,
				NewPeerIds:  peerIDs,
			})
			log.Info("alloc ids for region split", zap.Uint64("region-id", newRegionID), zap.Uint64s("peer-ids", peerIDs))
		}
	} else {
		// use batch way to split region
		curID := id - uint64(requestIDCount) + 1
		for range splitCount {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			newRegionID := curID
			curID++

			peerIDs := make([]uint64, len(request.Region.Peers))
			for j := range peerIDs {
				peerIDs[j] = curID
				curID++
			}

			recordRegions = append(recordRegions, newRegionID)
			splitIDs = append(splitIDs, &pdpb.SplitID{
				NewRegionId: newRegionID,
				NewPeerIds:  peerIDs,
			})

			log.Info("alloc ids for region split", zap.Uint64("region-id", newRegionID), zap.Uint64s("peer-ids", peerIDs))
		}
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	recordRegions = append(recordRegions, reqRegion.GetId())
	if versioninfo.IsFeatureSupported(c.persistConfig.GetClusterVersion(), versioninfo.RegionMerge) {
		// Disable merge the regions in a period of time.
		c.GetCoordinator().GetMergeChecker().RecordRegionSplit(recordRegions)
	}

	// If region splits during the scheduling process, regions with abnormal
	// status may be left, and these regions need to be checked with higher
	// priority.
	c.GetCoordinator().GetCheckerController().AddPendingProcessedRegions(false, recordRegions...)
	if request.GetReason() == pdpb.SplitReason_LOAD {
		newRegionIDs := recordRegions[:len(recordRegions)-1]
		c.GetCoordinator().GetCheckerController().RecordSplitScatterBatch(
			reqRegion.GetId(),
			// TiKV assigns every result region oldVersion+len(split requests).
			reqRegion.GetRegionEpoch().GetVersion()+uint64(len(newRegionIDs)),
			newRegionIDs,
		)
	}

	return &schedulingpb.AskBatchSplitResponse{
		Header: wrapHeader(),
		Ids:    splitIDs,
	}, nil
}

// RegisterGRPCService registers the service to gRPC server.
func (s *Service) RegisterGRPCService(g *grpc.Server) {
	schedulingpb.RegisterSchedulingServer(g, s)
}

// RegisterRESTHandler registers the service to REST server.
func (s *Service) RegisterRESTHandler(userDefineHandlers map[string]http.Handler) error {
	handler, group := SetUpRestHandler(s)
	return apiutil.RegisterUserDefinedHandlers(userDefineHandlers, &group, handler)
}

func errorHeader(err *schedulingpb.Error) *schedulingpb.ResponseHeader {
	return &schedulingpb.ResponseHeader{
		ClusterId: keypath.ClusterID(),
		Error:     err,
	}
}

func notBootstrappedHeader() *schedulingpb.ResponseHeader {
	return errorHeader(&schedulingpb.Error{
		Type:    schedulingpb.ErrorType_NOT_BOOTSTRAPPED,
		Message: "cluster is not initialized",
	})
}

func wrapHeader() *schedulingpb.ResponseHeader {
	if keypath.ClusterID() == 0 {
		return wrapErrorToHeader(schedulingpb.ErrorType_NOT_BOOTSTRAPPED, "cluster id is not ready")
	}
	return &schedulingpb.ResponseHeader{ClusterId: keypath.ClusterID()}
}

func wrapErrorToHeader(
	errorType schedulingpb.ErrorType, message string) *schedulingpb.ResponseHeader {
	return errorHeader(&schedulingpb.Error{Type: errorType, Message: message})
}
