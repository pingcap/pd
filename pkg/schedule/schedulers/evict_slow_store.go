// Copyright 2021 TiKV Project Authors.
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

package schedulers

import (
	"errors"
	"net/http"
	"slices"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/gorilla/mux"
	"github.com/unrolled/render"
	"go.uber.org/zap"

	perrors "github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"
	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/core/constant"
	sche "github.com/tikv/pd/pkg/schedule/core"
	"github.com/tikv/pd/pkg/schedule/filter"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/placement"
	"github.com/tikv/pd/pkg/schedule/plan"
	"github.com/tikv/pd/pkg/schedule/types"
	"github.com/tikv/pd/pkg/utils/apiutil"
	"github.com/tikv/pd/pkg/utils/keyutil"
)

const (
	slowStoreEvictThreshold = 100
	// For network slow store, its slow scores include the scores from each tikv(If the score
	// is equal to 1, it will not report to PD). These scores should meet the following
	// conditions and then will be considered as a slow store:
	// 1. At least one network slow score is greater than networkSlowStoreIssueThreshold.
	// 2. A network with a slow score exceeding networkSlowStoreIssueThreshold is considered
	//    a problem network. Since it is impossible to directly identify which side of the
	//    network has a problem, the score is removed from the stores on both sides.
	// 3. After removing the problem network slow score, if the number of scores are greater
	//    than or equal to networkSlowStoreFluctuationThreshold is greater than or equal
	//    to 2 in one store, it is considered a slow store.
	networkSlowStoreIssueThreshold       = 95 // Threshold for detecting network issues with a specific store
	networkSlowStoreFluctuationThreshold = 10 // Threshold for detecting network fluctuations with other stores

	// Why 6? Store heartbeat reports a score every 10 seconds. Therefore, if the average
	// score of all six store heartbeats is above 99, it indicates that network jitter has
	// occurred within all six 10-second intervals.
	maxNetworkEvictThresholdTriggerCount = 6
	slowStoreRecoverThreshold            = 1
	// Currently only support one network slow store
	defaultMaxNetworkSlowStore = 1
)

type slowStoreType string

const (
	diskSlowStore       slowStoreType = "disk"
	networkSlowStore    slowStoreType = "network"
	networkEvictedStore slowStoreType = "network-evicted"
)

type evictSlowStoreSchedulerConfig struct {
	baseDefaultSchedulerConfig

	cluster *core.BasicCluster
	// Last timestamp of the chosen slow store for eviction.
	lastSlowStoreCaptureTS time.Time
	isRecovered            bool

	// The value should be nil when store is slow. Once the store's
	// score becomes 1, the store prepares to recover and record the
	// timestamp.
	networkSlowStoreRecoverStartAts map[uint64]*time.Time
	// Duration gap for recovering the candidate, unit: s.
	RecoverySec uint64 `json:"recovery-duration"`
	// EvictedStores is only used by disk slow store scheduler. It holds at most one id, the
	// primary evicted store, so it keeps the single-store format that PD versions without
	// group eviction understand: an older leader restores, drains and recovers exactly that
	// store, which is a state it can reach on its own. Use evictedStores() for the full set.
	EvictedStores []uint64 `json:"evict-stores"`
	// EvictedGroupStores holds the other same-domain stores evicted together with the primary
	// in EvictedStores. Older PD versions ignore the field and drop it on their next persist,
	// so they never observe a multi-store eviction. Non-empty only if EvictedStores is.
	EvictedGroupStores []uint64 `json:"evict-group-stores"`
	// EnableGroupEviction allows the disk slow store scheduler to evict leaders from every
	// slow store that shares one isolation domain, instead of only a single store. The
	// domain is derived from the placement rules (see groupIsolationLabels), so this switch
	// only opts into the behavior; it never widens what counts as one domain. Disabled by
	// default.
	EnableGroupEviction      bool     `json:"enable-group-eviction"`
	EnableNetworkSlowStore   bool     `json:"enable-network-slow-store"`
	PausedNetworkSlowStores  []uint64 `json:"paused-network-slow-stores"`
	EvictedNetworkSlowStores []uint64 `json:"evicted-network-slow-stores"`
	// TODO: We only add batch for evict-slow-store-scheduler now.
	// If necessary, we also need to support evict-slow-trend-scheduler.
	Batch int `json:"batch"`
}

func initEvictSlowStoreSchedulerConfig() *evictSlowStoreSchedulerConfig {
	return &evictSlowStoreSchedulerConfig{
		baseDefaultSchedulerConfig:      newBaseDefaultSchedulerConfig(),
		lastSlowStoreCaptureTS:          time.Time{},
		RecoverySec:                     defaultRecoverySec,
		EvictedStores:                   make([]uint64, 0),
		EvictedGroupStores:              make([]uint64, 0),
		EnableGroupEviction:             false,
		Batch:                           EvictLeaderBatchSize,
		EnableNetworkSlowStore:          false,
		PausedNetworkSlowStores:         make([]uint64, 0),
		EvictedNetworkSlowStores:        make([]uint64, 0),
		networkSlowStoreRecoverStartAts: make(map[uint64]*time.Time),
	}
}

func (conf *evictSlowStoreSchedulerConfig) persistLocked(updateFn func()) error {
	var (
		oldLastSlowStoreCaptureTS          = conf.lastSlowStoreCaptureTS
		oldNetworkSlowStoreRecoverStartAts = make(map[uint64]*time.Time)
		oldIsRecovered                     = conf.isRecovered
		oldEvictedStores                   = conf.EvictedStores
		oldEvictedGroupStores              = conf.EvictedGroupStores
		oldEnableGroupEviction             = conf.EnableGroupEviction
		oldPausedNetworkSlowStores         = conf.PausedNetworkSlowStores
		oldEvictedNetworkSlowStores        = conf.EvictedNetworkSlowStores
		oldRecoverySec                     = conf.RecoverySec
		oldBatch                           = conf.Batch
	)
	for k, v := range conf.networkSlowStoreRecoverStartAts {
		oldNetworkSlowStoreRecoverStartAts[k] = v
	}
	updateFn()
	if err := conf.save(); err != nil {
		conf.lastSlowStoreCaptureTS = oldLastSlowStoreCaptureTS
		conf.networkSlowStoreRecoverStartAts = oldNetworkSlowStoreRecoverStartAts
		conf.isRecovered = oldIsRecovered
		conf.EvictedStores = oldEvictedStores
		conf.EvictedGroupStores = oldEvictedGroupStores
		conf.EnableGroupEviction = oldEnableGroupEviction
		conf.PausedNetworkSlowStores = oldPausedNetworkSlowStores
		conf.EvictedNetworkSlowStores = oldEvictedNetworkSlowStores
		conf.RecoverySec = oldRecoverySec
		conf.Batch = oldBatch
		return err
	}
	return nil
}

func (conf *evictSlowStoreSchedulerConfig) getStores() []uint64 {
	conf.RLock()
	defer conf.RUnlock()

	return append(conf.evictedStoresLocked(), conf.EvictedNetworkSlowStores...)
}

func (*evictSlowStoreSchedulerConfig) getKeyRangesByID(uint64) []keyutil.KeyRange {
	return []keyutil.KeyRange{keyutil.NewKeyRange("", "")}
}

func (conf *evictSlowStoreSchedulerConfig) getBatch() int {
	conf.RLock()
	defer conf.RUnlock()
	return conf.Batch
}

// evictedStores returns a copy of the disk slow stores currently being evicted.
func (conf *evictSlowStoreSchedulerConfig) evictedStores() []uint64 {
	conf.RLock()
	defer conf.RUnlock()
	return conf.evictedStoresLocked()
}

// evictedStoresLocked returns a copy of the disk slow stores currently being evicted: the
// primary followed by the rest of its group.
func (conf *evictSlowStoreSchedulerConfig) evictedStoresLocked() []uint64 {
	res := make([]uint64, 0, len(conf.EvictedStores)+len(conf.EvictedGroupStores))
	res = append(res, conf.EvictedStores...)
	return append(res, conf.EvictedGroupStores...)
}

// setEvictedStoresLocked replaces the disk slow store eviction set with the deduplicated ids,
// keeping the persisted layout: the first id is the primary in EvictedStores and the rest go
// to EvictedGroupStores. Removing the primary therefore promotes the next group member, so
// an older PD still drains one store of the group instead of none.
func (conf *evictSlowStoreSchedulerConfig) setEvictedStoresLocked(ids []uint64) {
	uniq := make([]uint64, 0, len(ids))
	for _, id := range ids {
		if !slices.Contains(uniq, id) {
			uniq = append(uniq, id)
		}
	}
	if len(uniq) == 0 {
		conf.EvictedStores = []uint64{}
		conf.EvictedGroupStores = []uint64{}
		return
	}
	conf.EvictedStores = uniq[:1:1]
	conf.EvictedGroupStores = append(make([]uint64, 0, len(uniq)-1), uniq[1:]...)
}

// normalizeEvictedStores rewrites a loaded config into the persisted layout. It also accepts
// a config whose evict-stores lists several ids, as written by development builds of group
// eviction. It reports whether the layout changed, in which case the caller must persist the
// normalized value so an older PD never reads the multi-id evict-stores.
func (conf *evictSlowStoreSchedulerConfig) normalizeEvictedStores() bool {
	oldEvicted, oldGroup := conf.EvictedStores, conf.EvictedGroupStores
	conf.setEvictedStoresLocked(conf.evictedStoresLocked())
	return !slices.Equal(oldEvicted, conf.EvictedStores) || !slices.Equal(oldGroup, conf.EvictedGroupStores)
}

// isEvictingDiskSlowStore reports whether any disk slow store is being evicted.
func (conf *evictSlowStoreSchedulerConfig) isEvictingDiskSlowStore() bool {
	conf.RLock()
	defer conf.RUnlock()
	return len(conf.EvictedStores)+len(conf.EvictedGroupStores) > 0
}

// isGroupEvictionEnabled reports whether same-domain group eviction is turned on.
func (conf *evictSlowStoreSchedulerConfig) isGroupEvictionEnabled() bool {
	conf.RLock()
	defer conf.RUnlock()
	return conf.EnableGroupEviction
}

func (conf *evictSlowStoreSchedulerConfig) getPausedNetworkSlowStores() []uint64 {
	conf.RLock()
	defer conf.RUnlock()
	return conf.PausedNetworkSlowStores
}

func (conf *evictSlowStoreSchedulerConfig) getEvictNetworkSlowStores() []uint64 {
	conf.RLock()
	defer conf.RUnlock()
	return conf.EvictedNetworkSlowStores
}

func (conf *evictSlowStoreSchedulerConfig) deleteNetworkSlowStoreLocked(storeID uint64, cluster sche.SchedulerCluster) {
	log.Info("deleting network slow store",
		zap.Uint64("store-id", storeID))

	needRecoverEvict := slices.Contains(conf.EvictedNetworkSlowStores, storeID)
	if err := conf.persistLocked(func() {
		conf.PausedNetworkSlowStores = slices.DeleteFunc(conf.PausedNetworkSlowStores, func(val uint64) bool {
			return val == storeID
		})
		conf.EvictedNetworkSlowStores = slices.DeleteFunc(conf.EvictedNetworkSlowStores, func(val uint64) bool {
			return val == storeID
		})
	}); err != nil {
		log.Warn("failed to persist evict slow store config",
			zap.Uint64("store-id", storeID),
			zap.Error(err))
		return
	}
	cluster.ResumeLeaderTransfer(storeID)
	if needRecoverEvict {
		log.Info("recovered network evicted slow store", zap.Uint64("store-id", storeID))
		cluster.SlowStoreRecovered(storeID)
		evictedSlowStoreStatusGauge.DeleteLabelValues(strconv.FormatUint(storeID, 10), string(networkEvictedStore))
	}

	evictedSlowStoreStatusGauge.DeleteLabelValues(strconv.FormatUint(storeID, 10), string(networkSlowStore))
	delete(conf.networkSlowStoreRecoverStartAts, storeID)
}

func (conf *evictSlowStoreSchedulerConfig) addNetworkSlowStoreLocked(storeID uint64, cluster sche.SchedulerCluster) {
	log.Info("detected network slow store, start to pause scheduler",
		zap.Uint64("store-id", storeID))
	if err := cluster.PauseLeaderTransfer(storeID); err != nil {
		log.Warn("failed to pause leader transfer for network slow store",
			zap.Uint64("store-id", storeID),
			zap.Error(err))
		return
	}

	err := conf.persistLocked(func() {
		conf.PausedNetworkSlowStores = append(conf.PausedNetworkSlowStores, storeID)
		conf.networkSlowStoreRecoverStartAts[storeID] = nil
	})
	if err != nil {
		log.Warn("failed to persist evict slow store config",
			zap.Uint64("store-id", storeID),
			zap.Error(err))
		cluster.ResumeLeaderTransfer(storeID)
		// The pause never took effect (both the leader-transfer pause and the
		// config-map entry were rolled back above), so the store isn't
		// actually evicted -- publishing the gauge here would misreport it
		// as paused. Skip it; the next round re-evaluates this store (it's
		// absent from networkSlowStoreRecoverStartAts) and retries.
		return
	}
	evictedSlowStoreStatusGauge.WithLabelValues(strconv.FormatUint(storeID, 10), string(networkSlowStore)).Set(1)
}

// readyForRecovery checks whether the last captured candidate is ready for recovery.
func (conf *evictSlowStoreSchedulerConfig) readyForRecovery() bool {
	conf.RLock()
	defer conf.RUnlock()
	recoverySec := conf.RecoverySec
	failpoint.Inject("transientRecoveryGap", func() {
		recoverySec = 0
	})
	return uint64(time.Since(conf.lastSlowStoreCaptureTS).Seconds()) >= recoverySec
}

// setEvictedStoresAndPersist replaces the disk slow store eviction set with ids
// and resets the recovery clock (the group is freshly slow): the capture timestamp
// and the recovered flag, so the next cycle in which every member is healthy starts
// a full recovery window from then.
func (conf *evictSlowStoreSchedulerConfig) setEvictedStoresAndPersist(ids []uint64) error {
	conf.Lock()
	defer conf.Unlock()
	return conf.persistLocked(func() {
		conf.setEvictedStoresLocked(ids)
		// Reset the recovery clock so as for multi store issues we need to wait whole zone is stable
		conf.lastSlowStoreCaptureTS = time.Now()
		conf.isRecovered = false
	})
}

// addEvictedAndPersist appends ids to the disk slow store eviction set and persists it in
// one critical section, so a concurrent ReloadConfig is never overwritten by a stale
// snapshot. Ids already in the set are skipped and returned as dup. When anything is added,
// the recovery clock is reset (the group is freshly slow): the capture timestamp and the
// recovered flag. Leaving the flag set while the group was recovering would let a later
// cycle skip the transition back to recovered and release the group without a new window.
func (conf *evictSlowStoreSchedulerConfig) addEvictedAndPersist(ids []uint64) (dup []uint64, err error) {
	conf.Lock()
	defer conf.Unlock()
	next := conf.evictedStoresLocked()
	for _, id := range ids {
		if slices.Contains(next, id) {
			dup = append(dup, id)
			continue
		}
		next = append(next, id)
	}
	if len(dup) == len(ids) {
		return dup, nil
	}
	if err := conf.persistLocked(func() {
		conf.setEvictedStoresLocked(next)
		// Reset the recovery clock so as for multi store issues we need to wait whole zone is stable
		conf.lastSlowStoreCaptureTS = time.Now()
		conf.isRecovered = false
	}); err != nil {
		return nil, err
	}
	return dup, nil
}

// removeEvictedAndPersist drops the given ids from the eviction set (only those
// actually present) and returns the ids removed. Used when an evicted store
// leaves the cluster mid-drain; the remaining group keeps its recovery clock.
func (conf *evictSlowStoreSchedulerConfig) removeEvictedAndPersist(ids []uint64) (removed []uint64, err error) {
	conf.Lock()
	defer conf.Unlock()
	drop := make(map[uint64]struct{}, len(ids))
	for _, id := range ids {
		drop[id] = struct{}{}
	}
	all := conf.evictedStoresLocked()
	kept := make([]uint64, 0, len(all))
	for _, id := range all {
		if _, ok := drop[id]; ok {
			removed = append(removed, id)
			continue
		}
		kept = append(kept, id)
	}
	if len(removed) == 0 {
		return nil, nil
	}
	if err = conf.persistLocked(func() {
		conf.setEvictedStoresLocked(kept)
	}); err != nil {
		return nil, err
	}
	return removed, nil
}

func (conf *evictSlowStoreSchedulerConfig) tryUpdateRecoverStatus(isRecovered bool) error {
	conf.RLock()
	if conf.isRecovered == isRecovered {
		conf.RUnlock()
		return nil
	}
	conf.RUnlock()

	conf.Lock()
	defer conf.Unlock()
	return conf.persistLocked(func() {
		conf.lastSlowStoreCaptureTS = time.Now()
		conf.isRecovered = isRecovered
	})
}

// clearEvictedAndPersist releases the whole disk slow store eviction set and
// returns the ids that were evicted. If persisting fails, the set is kept and no
// ids are returned so the caller can retry, unless force is set: then the
// in-memory set is cleared anyway and the ids are returned along with the error.
func (conf *evictSlowStoreSchedulerConfig) clearEvictedAndPersist(force bool) (oldIDs []uint64, err error) {
	conf.Lock()
	defer conf.Unlock()
	oldIDs = conf.evictedStoresLocked()
	if len(oldIDs) == 0 {
		return nil, nil
	}
	err = conf.persistLocked(func() {
		conf.setEvictedStoresLocked(nil)
		conf.lastSlowStoreCaptureTS = time.Time{}
	})
	if err != nil {
		if !force {
			return nil, err
		}
		conf.setEvictedStoresLocked(nil)
		conf.lastSlowStoreCaptureTS = time.Time{}
		return oldIDs, err
	}
	return oldIDs, nil
}

type evictSlowStoreHandler struct {
	rd     *render.Render
	config *evictSlowStoreSchedulerConfig
}

func newEvictSlowStoreHandler(config *evictSlowStoreSchedulerConfig) http.Handler {
	h := &evictSlowStoreHandler{
		config: config,
		rd:     render.New(render.Options{IndentJSON: true}),
	}
	router := mux.NewRouter()
	router.HandleFunc("/config", h.updateConfig).Methods(http.MethodPost)
	router.HandleFunc("/list", h.listConfig).Methods(http.MethodGet)
	return router
}

func (handler *evictSlowStoreHandler) updateConfig(w http.ResponseWriter, r *http.Request) {
	var input map[string]any
	if err := apiutil.ReadJSONRespondError(handler.rd, w, r.Body, &input); err != nil {
		return
	}
	recoveryDurationGapFloat, inputRecoveryDuration := input["recovery-duration"].(float64)
	if input["recovery-duration"] != nil && !inputRecoveryDuration {
		handler.rd.JSON(w, http.StatusBadRequest, perrors.New("invalid argument for 'recovery-duration'").Error())
		return
	}

	batchFloat, inputBatch := input["batch"].(float64)
	if input["batch"] != nil && !inputBatch {
		handler.rd.JSON(w, http.StatusBadRequest, perrors.New("invalid argument for 'batch'").Error())
		return
	}
	if inputBatch {
		if batchFloat < 1 || batchFloat > 10 {
			handler.rd.JSON(w, http.StatusBadRequest, "batch is invalid, it should be in [1, 10]")
			return
		}
	}

	enableNetworkSlowStore, inputEnableNetworkSlowStore := input["enable-network-slow-store"].(bool)
	if input["enable-network-slow-store"] != nil && !inputEnableNetworkSlowStore {
		handler.rd.JSON(w, http.StatusBadRequest, perrors.New("invalid argument for 'enable-network-slow-store'").Error())
		return
	}

	enableGroupEviction, inputEnableGroupEviction := input["enable-group-eviction"].(bool)
	if input["enable-group-eviction"] != nil && !inputEnableGroupEviction {
		handler.rd.JSON(w, http.StatusBadRequest, perrors.New("invalid argument for 'enable-group-eviction'").Error())
		return
	}

	handler.config.Lock()
	defer handler.config.Unlock()
	recoverySec := uint64(recoveryDurationGapFloat)

	// In scheduling MCS, PD serves this handler from a handler-only copy that is never
	// reloaded, so its eviction sets can be stale. Save the persisted sets, which the running
	// scheduler owns, so a config update cannot drop the service's evictions.
	stored := &evictSlowStoreSchedulerConfig{}
	loadErr := handler.config.load(stored)
	if loadErr != nil {
		log.Warn("failed to load persisted evict-slow-store config, keeping in-memory evictions", zap.Error(loadErr))
	} else {
		stored.normalizeEvictedStores()
	}

	if err := handler.config.persistLocked(func() {
		if loadErr == nil {
			handler.config.EvictedStores = stored.EvictedStores
			handler.config.EvictedGroupStores = stored.EvictedGroupStores
			handler.config.PausedNetworkSlowStores = stored.PausedNetworkSlowStores
			handler.config.EvictedNetworkSlowStores = stored.EvictedNetworkSlowStores
		}
		if inputRecoveryDuration {
			handler.config.RecoverySec = recoverySec
		}
		if inputBatch {
			handler.config.Batch = int(batchFloat)
		}
		if inputEnableNetworkSlowStore {
			handler.config.EnableNetworkSlowStore = enableNetworkSlowStore
		}
		if inputEnableGroupEviction {
			handler.config.EnableGroupEviction = enableGroupEviction
		}
	}); err != nil {
		handler.rd.JSON(w, http.StatusInternalServerError, err.Error())
		return
	}
	log.Info("evict-slow-store-scheduler update config",
		zap.Uint64("cur-recovery-duration", recoverySec),
		zap.Float64("cur-batch", batchFloat),
		zap.Bool("cur-enable-network-slow-store", enableNetworkSlowStore),
		zap.Bool("cur-enable-group-eviction", enableGroupEviction),
	)

	handler.rd.JSON(w, http.StatusOK, "Config updated.")
}

func (handler *evictSlowStoreHandler) listConfig(w http.ResponseWriter, _ *http.Request) {
	handler.config.RLock()
	defer handler.config.RUnlock()
	conf := &evictSlowStoreSchedulerConfig{
		RecoverySec:              handler.config.RecoverySec,
		Batch:                    handler.config.Batch,
		EvictedStores:            handler.config.EvictedStores,
		EvictedGroupStores:       handler.config.EvictedGroupStores,
		EnableGroupEviction:      handler.config.EnableGroupEviction,
		EnableNetworkSlowStore:   handler.config.EnableNetworkSlowStore,
		PausedNetworkSlowStores:  handler.config.PausedNetworkSlowStores,
		EvictedNetworkSlowStores: handler.config.EvictedNetworkSlowStores,
	}
	handler.rd.JSON(w, http.StatusOK, conf)
}

type evictSlowStoreScheduler struct {
	*BaseScheduler
	conf    *evictSlowStoreSchedulerConfig
	handler http.Handler
	// evictLeaderNext is the index in getStores() at which the next schedulerEvictLeader
	// call starts. Schedule runs on a single goroutine, so it needs no lock.
	evictLeaderNext int
	// prepareUndone is set when a failed PrepareConfig undid its own marks, so CleanConfig
	// must not undo them again.
	prepareUndone atomic.Bool
}

// ServeHTTP implements the http.Handler interface.
func (s *evictSlowStoreScheduler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.handler.ServeHTTP(w, r)
}

// EncodeConfig implements the Scheduler interface.
func (s *evictSlowStoreScheduler) EncodeConfig() ([]byte, error) {
	return EncodeConfig(s.conf)
}

// ReloadConfig implements the Scheduler interface.
//
// Disk-evicted stores get the same runtime mark as on every other path (SlowStoreEvicted /
// SlowStoreRecovered for ids the reload adds / removes), so every id in the eviction set
// carries exactly one slow-evicted mark no matter how it entered the set. Paused network
// slow stores keep using the leader-transfer pause.
func (s *evictSlowStoreScheduler) ReloadConfig() error {
	s.conf.Lock()
	defer s.conf.Unlock()

	newCfg := &evictSlowStoreSchedulerConfig{}
	if err := s.conf.load(newCfg); err != nil {
		return err
	}
	if newCfg.Batch == 0 {
		newCfg.Batch = EvictLeaderBatchSize
	}
	rewrite := newCfg.normalizeEvictedStores()

	oldEvicted := s.conf.evictedStoresLocked()
	loaded := newCfg.evictedStoresLocked()
	newEvicted := make([]uint64, 0, len(loaded))
	for _, id := range oldEvicted {
		if !slices.Contains(loaded, id) {
			s.conf.cluster.SlowStoreRecovered(id)
			evictedSlowStoreStatusGauge.DeleteLabelValues(strconv.FormatUint(id, 10), string(diskSlowStore))
		}
	}
	for _, id := range loaded {
		if slices.Contains(oldEvicted, id) {
			newEvicted = append(newEvicted, id)
			continue
		}
		// An id that cannot be marked (its store is not in the cluster) is dropped, as
		// PrepareConfig does, rather than kept in the set without a mark: if the store
		// came back before reconciliation it would be treated as evicted while still
		// eligible for leaders.
		if err := s.conf.cluster.SlowStoreEvicted(id); err != nil {
			log.Warn("failed to evict slow store on config reload, dropping it",
				zap.Uint64("store-id", id), zap.Error(err))
			rewrite = true
			continue
		}
		newEvicted = append(newEvicted, id)
		evictedSlowStoreStatusGauge.WithLabelValues(strconv.FormatUint(id, 10), string(diskSlowStore)).Set(1)
	}

	old := make(map[uint64]struct{})
	for _, id := range s.conf.PausedNetworkSlowStores {
		old[id] = struct{}{}
	}
	new := make(map[uint64]struct{})
	for _, id := range newCfg.PausedNetworkSlowStores {
		new[id] = struct{}{}
	}
	pauseAndResumeLeaderTransfer(s.conf.cluster, old, new)
	s.conf.RecoverySec = newCfg.RecoverySec
	s.conf.setEvictedStoresLocked(newEvicted)
	s.conf.EnableGroupEviction = newCfg.EnableGroupEviction
	s.conf.PausedNetworkSlowStores = newCfg.PausedNetworkSlowStores
	s.conf.EvictedNetworkSlowStores = newCfg.EvictedNetworkSlowStores
	s.conf.EnableNetworkSlowStore = newCfg.EnableNetworkSlowStore
	s.conf.Batch = newCfg.Batch
	if rewrite {
		// The stored value has a multi-id evict-stores or an id that was dropped above;
		// replace it with the applied set in the normalized layout, so an older PD never
		// observes the multi-id value.
		return s.conf.save()
	}
	return nil
}

// PrepareConfig implements the Scheduler interface.
//
// Disk-evicted stores that are no longer in the cluster (or are removed) are pruned and the
// surviving set is persisted before anything is marked. Otherwise one stale id would fail
// SlowStoreEvicted, abort Controller.AddScheduler, and keep the scheduler from ever reaching
// reconcileDiskSlowStoreGroup, which is what drops such ids at runtime.
//
// Every mark is attempted and the errors are returned together. release-8.5 lacks #11300,
// so Controller.AddScheduler does not call CleanConfig when PrepareConfig fails. On failure
// PrepareConfig therefore undoes the marks and pauses it applied itself and sets
// prepareUndone, which turns the later CleanConfig (run by AddSchedulerHandler's
// still-registered handler on removal, or by AddScheduler once #11300 is backported) into a
// no-op so nothing is undone twice. With #11300 in place this local rollback is redundant.
func (s *evictSlowStoreScheduler) PrepareConfig(cluster sche.SchedulerCluster) error {
	var (
		errs    []error
		gone    []uint64
		evicted []uint64 // stores this call marked as slow-evicted
		paused  []uint64 // stores whose leader transfer this call paused
	)
	defer func() {
		if len(errs) == 0 {
			s.prepareUndone.Store(false)
			return
		}
		for _, storeID := range evicted {
			cluster.SlowStoreRecovered(storeID)
		}
		for _, storeID := range paused {
			cluster.ResumeLeaderTransfer(storeID)
		}
		s.prepareUndone.Store(true)
	}()
	for _, storeID := range s.conf.evictedStores() {
		if store := cluster.GetStore(storeID); store == nil || store.IsRemoved() {
			gone = append(gone, storeID)
		}
	}
	if len(gone) > 0 {
		// If this persist fails, the ids stay in the set and PrepareConfig fails, so the
		// marks below are undone.
		removed, err := s.conf.removeEvictedAndPersist(gone)
		if err != nil {
			errs = append(errs, err)
		}
		for _, storeID := range removed {
			log.Info("evicted slow store is no longer in the cluster, dropping it", zap.Uint64("store-id", storeID))
			evictedSlowStoreStatusGauge.DeleteLabelValues(strconv.FormatUint(storeID, 10), string(diskSlowStore))
		}
	}
	for _, storeID := range s.conf.evictedStores() {
		if err := cluster.SlowStoreEvicted(storeID); err != nil {
			errs = append(errs, err)
			continue
		}
		evicted = append(evicted, storeID)
	}
	for _, storeID := range s.conf.getPausedNetworkSlowStores() {
		s.conf.networkSlowStoreRecoverStartAts[storeID] = nil
		if err := cluster.PauseLeaderTransfer(storeID); err != nil {
			errs = append(errs, err)
			continue
		}
		paused = append(paused, storeID)
	}
	for _, storeID := range s.conf.getEvictNetworkSlowStores() {
		if err := cluster.SlowStoreEvicted(storeID); err != nil {
			errs = append(errs, err)
			continue
		}
		evicted = append(evicted, storeID)
	}
	return errors.Join(errs...)
}

// CleanConfig implements the Scheduler interface.
func (s *evictSlowStoreScheduler) CleanConfig(cluster sche.SchedulerCluster) {
	if s.prepareUndone.Load() {
		// The failed PrepareConfig already undid its marks.
		return
	}
	s.cleanupEvictLeader(cluster, true)
	networkSlowStores := s.conf.getPausedNetworkSlowStores()
	s.conf.Lock()
	defer s.conf.Unlock()
	for _, storeID := range networkSlowStores {
		s.conf.deleteNetworkSlowStoreLocked(storeID, cluster)
	}
}

// prepareEvictLeader marks the given newly-detected stores as evicted and adds them
// to the persisted set. On any failure it rolls back the marks it added so the
// slow-evicted counter stays balanced. A store that is already in the set (for
// example, added by a concurrent ReloadConfig) already carries the set's mark, so
// the extra mark made here is undone.
func (s *evictSlowStoreScheduler) prepareEvictLeader(cluster sche.SchedulerCluster, addIDs []uint64) error {
	if len(addIDs) == 0 {
		return nil
	}
	marked := make([]uint64, 0, len(addIDs))
	for _, storeID := range addIDs {
		if err := cluster.SlowStoreEvicted(storeID); err != nil {
			log.Info("failed to evict slow store", zap.Uint64("store-id", storeID), zap.Error(err))
			for _, id := range marked {
				cluster.SlowStoreRecovered(id)
			}
			return err
		}
		marked = append(marked, storeID)
	}

	failpoint.InjectCall("beforeAddEvictedStores")
	dup, err := s.conf.addEvictedAndPersist(addIDs)
	if err != nil {
		log.Info("failed to persist evicted slow store", zap.Uint64s("store-ids", addIDs), zap.Error(err))
		for _, id := range addIDs {
			cluster.SlowStoreRecovered(id)
		}
		return err
	}
	for _, id := range dup {
		cluster.SlowStoreRecovered(id)
	}
	return nil
}

// cleanupEvictLeader releases every disk-evicted store. During scheduling (final is
// false) a persist failure keeps the set and the marks so the next cycle retries.
// From CleanConfig (final is true) nothing runs afterwards to retry, so the marks
// are released even if the empty set could not be persisted; otherwise the stores
// would stay excluded from leader transfers after they recover.
func (s *evictSlowStoreScheduler) cleanupEvictLeader(cluster sche.SchedulerCluster, final bool) {
	evictSlowStores, err := s.conf.clearEvictedAndPersist(final)
	if err != nil {
		log.Info("evict-slow-store-scheduler persist config failed",
			zap.Uint64s("store-ids", evictSlowStores), zap.Bool("final", final), zap.Error(err))
	}
	for _, storeID := range evictSlowStores {
		cluster.SlowStoreRecovered(storeID)
		evictedSlowStoreStatusGauge.DeleteLabelValues(strconv.FormatUint(storeID, 10), string(diskSlowStore))
	}
}

// schedulerEvictLeader returns at most batch operators. It visits the evicted stores
// round-robin, one operator per store per pass, and stops as soon as batch operators
// exist, so the work per call is bounded by batch rather than by the number of evicted
// stores (the shared scheduleEvictLeaderBatch builds an operator for every store on each
// pass). Passes repeat while they still produce new operators, which keeps the
// single-store behavior of up to batch operators per call. The next call resumes after
// the last store that produced an operator, so every evicted store gets its turn.
func (s *evictSlowStoreScheduler) schedulerEvictLeader(cluster sche.SchedulerCluster) []*operator.Operator {
	stores := s.conf.getStores()
	batch := s.conf.getBatch()
	n := len(stores)
	if n == 0 {
		return nil
	}
	start := s.evictLeaderNext % n
	ops := make([]*operator.Operator, 0, batch)
	for len(ops) < batch {
		progressed := false
		for i := range n {
			if len(ops) >= batch {
				break
			}
			idx := (start + i) % n
			before := len(ops)
			ops = uniqueAppendOperator(ops, scheduleEvictLeaderOnce(s.R, s.GetName(), cluster,
				singleEvictLeaderStore{evictSlowStoreSchedulerConfig: s.conf, storeID: stores[idx]})...)
			if len(ops) > before {
				progressed = true
				s.evictLeaderNext = idx + 1
			}
		}
		if !progressed {
			break
		}
	}
	return ops
}

// singleEvictLeaderStore narrows the evicted stores to one store, so
// scheduleEvictLeaderOnce builds at most one operator.
type singleEvictLeaderStore struct {
	*evictSlowStoreSchedulerConfig
	storeID uint64
}

func (s singleEvictLeaderStore) getStores() []uint64 {
	return []uint64{s.storeID}
}

// IsScheduleAllowed implements the Scheduler interface.
func (s *evictSlowStoreScheduler) IsScheduleAllowed(cluster sche.SchedulerCluster) bool {
	if s.conf.isEvictingDiskSlowStore() {
		allowed := s.OpController.OperatorCount(operator.OpLeader) < cluster.GetSchedulerConfig().GetLeaderScheduleLimit()
		if !allowed {
			operator.IncOperatorLimitCounter(s.GetType(), operator.OpLeader)
		}
		return allowed
	}
	return true
}

// Schedule implements the Scheduler interface.
func (s *evictSlowStoreScheduler) Schedule(cluster sche.SchedulerCluster, _ bool) ([]*operator.Operator, []plan.Plan) {
	evictSlowStoreCounter.Inc()
	s.scheduleNetworkSlowStore(cluster)
	s.scheduleDiskSlowStore(cluster)
	return s.schedulerEvictLeader(cluster), nil
}

func (s *evictSlowStoreScheduler) scheduleNetworkSlowStore(cluster sche.SchedulerCluster) {
	// If necessary, we can split the lock into finer granularity
	s.conf.Lock()
	defer s.conf.Unlock()

	if s.conf.EnableNetworkSlowStore {
		// Try to recover network slow stores that have become normal
		s.tryRecoverNetworkSlowStores(cluster)

		// Activate paused network slow stores if capacity allows
		s.activatePausedNetworkSlowStores(cluster)

		// Detect and handle new network slow stores
		s.detectAndHandleNetworkSlowStores(cluster)

		s.tryEvictLeaderFromNetworkSlowStores(cluster)
	} else {
		// Clear network slow stores if the feature is disabled
		for _, storeID := range s.conf.PausedNetworkSlowStores {
			s.conf.deleteNetworkSlowStoreLocked(storeID, cluster)
		}
		clear(s.conf.networkSlowStoreRecoverStartAts)
	}
}

func (s *evictSlowStoreScheduler) tryEvictLeaderFromNetworkSlowStores(cluster sche.SchedulerCluster) {
	for storeID, startTime := range s.conf.networkSlowStoreRecoverStartAts {
		if !slices.Contains(s.conf.PausedNetworkSlowStores, storeID) {
			continue
		}

		if startTime != nil {
			// Already recovering
			continue
		}

		if slices.Contains(s.conf.EvictedNetworkSlowStores, storeID) {
			continue
		}

		store := cluster.GetStore(storeID)
		if store == nil {
			continue
		}

		if store.GetNetworkSlowTriggers() >= maxNetworkEvictThresholdTriggerCount {
			if err := cluster.SlowStoreEvicted(storeID); err != nil {
				log.Info("failed to evict slow store",
					zap.Uint64("store-id", storeID),
					zap.Error(err))
				continue
			}
			if err := s.conf.persistLocked(func() {
				s.conf.EvictedNetworkSlowStores = append(s.conf.EvictedNetworkSlowStores, storeID)
			}); err != nil {
				log.Warn("failed to persist evicted network slow store",
					zap.Uint64("store-id", storeID),
					zap.Error(err))
				cluster.SlowStoreRecovered(storeID)
			}
			log.Info("evicted network slow store", zap.Uint64("store-id", storeID))
			evictedSlowStoreStatusGauge.WithLabelValues(strconv.FormatUint(storeID, 10), string(networkEvictedStore)).Set(1)
		}
	}
}

// tryRecoverNetworkSlowStores attempts to recover network slow stores that have returned to normal
func (s *evictSlowStoreScheduler) tryRecoverNetworkSlowStores(cluster sche.SchedulerCluster) {
	var (
		networkSlowStoreRecoverStartAts = s.conf.networkSlowStoreRecoverStartAts
		recoveryGap                     = s.conf.RecoverySec
		storesStillSlow                 = make([]uint64, 0)
		storesPrepareToRecover          = make([]uint64, 0)
	)
	failpoint.Inject("transientRecoveryGap", func() {
		recoveryGap = 0
	})

	for storeID, startTime := range networkSlowStoreRecoverStartAts {
		store := cluster.GetStore(storeID)
		if store == nil || store.IsRemoved() || store.IsRemoving() {
			log.Info("network slow store has been removed",
				zap.Uint64("store-id", storeID))
			s.conf.deleteNetworkSlowStoreLocked(storeID, cluster)
			continue
		}

		networkSlowScores := filterNetworkSlowScores(cluster, store.GetNetworkSlowScores(), networkSlowStoreRecoverStartAts)
		avgScore := calculateAvgScore(networkSlowScores)

		// Recover the slow store only if the recoveryGap time is
		// continuously less than or equal to slowStoreRecoverThreshold.
		if avgScore > slowStoreRecoverThreshold {
			storesStillSlow = append(storesStillSlow, storeID)
			continue
		}

		if startTime == nil {
			storesPrepareToRecover = append(storesPrepareToRecover, storeID)
			continue
		}

		if uint64(time.Since(*startTime).Seconds()) >= recoveryGap {
			s.conf.deleteNetworkSlowStoreLocked(storeID, cluster)
		}
	}

	for _, storeID := range storesStillSlow {
		s.conf.networkSlowStoreRecoverStartAts[storeID] = nil
	}
	for _, storeID := range storesPrepareToRecover {
		now := time.Now()
		s.conf.networkSlowStoreRecoverStartAts[storeID] = &now
	}
}

// activatePausedNetworkSlowStores activates paused network slow stores if capacity allows
func (s *evictSlowStoreScheduler) activatePausedNetworkSlowStores(cluster sche.SchedulerCluster) {
	pausedNetworkSlowStores := s.conf.PausedNetworkSlowStores
	networkSlowStoreRecoverStartAts := s.conf.networkSlowStoreRecoverStartAts

	if len(pausedNetworkSlowStores) < defaultMaxNetworkSlowStore && len(networkSlowStoreRecoverStartAts) > 0 {
		var slowStoreID uint64
		for storeID := range networkSlowStoreRecoverStartAts {
			slowStoreID = storeID
			break
		}
		s.conf.addNetworkSlowStoreLocked(slowStoreID, cluster)
	}
}

// detectAndHandleNetworkSlowStores detects new network slow stores and handles them
func (s *evictSlowStoreScheduler) detectAndHandleNetworkSlowStores(cluster sche.SchedulerCluster) {
	stores := cluster.GetStores()
	// A tombstoned store stops heartbeating, so its GetNetworkSlowScores() is
	// frozen at its last reported value. Restrict candidate evaluation, the
	// "who reports whom" map, and the denominator used to decide consensus to
	// stores that are still actually part of the cluster: otherwise a
	// tombstoned store's frozen score could get it added to
	// networkSlowStoreRecoverStartAts directly (even though
	// tryRecoverNetworkSlowStores would just undo that on the very next
	// round), and its presence in the denominator can also mask a genuinely
	// slow live store from ever being detected in the first place.
	liveStores := make([]*core.StoreInfo, 0, len(stores))
	for _, store := range stores {
		if !store.IsRemoved() {
			liveStores = append(liveStores, store)
		}
	}
	networkSlowStoreRecoverStartAts := s.conf.networkSlowStoreRecoverStartAts
	pausedNetworkSlowStores := s.conf.PausedNetworkSlowStores

	// Build problematic network map
	problematicNetwork := buildProblematicNetworkMap(cluster, liveStores, networkSlowStoreRecoverStartAts)

	// Evaluate each store for network slowness
	for _, store := range liveStores {
		if shouldSkipStoreEvaluation(store, problematicNetwork, networkSlowStoreRecoverStartAts) {
			continue
		}

		if isNetworkSlowStore(cluster, store, liveStores, problematicNetwork, networkSlowStoreRecoverStartAts) {
			storeID := store.GetID()

			// liveStores is a snapshot taken at the top of this function; the
			// evaluation above can still run against a store's stale, frozen
			// data if it was tombstoned after the snapshot but before this
			// point. Re-check right before acting narrows, but doesn't
			// eliminate, that window. The residual differs by branch below:
			// for addNetworkSlowStoreLocked, the next round's
			// tryRecoverNetworkSlowStores would undo a slip-through, so it's
			// bounded to one round; slowStoreTriggerLimitGauge has no such
			// per-round cleanup (only deleteStore's DeleteStoreMetrics call,
			// on final removal), so that branch needs its own post-write
			// recheck instead, mirroring adjustNetworkSlowStore's pattern.
			if current := cluster.GetStore(storeID); current == nil || current.IsRemoved() {
				continue
			}

			if len(pausedNetworkSlowStores) >= defaultMaxNetworkSlowStore {
				failpoint.InjectCall("evictSlowStoreTriggerLimit")
				slowStoreTriggerLimitGauge.WithLabelValues(strconv.FormatUint(storeID, 10), string(networkSlowStore)).Inc()
				if current := cluster.GetStore(storeID); current == nil || current.IsRemoved() {
					slowStoreTriggerLimitGauge.DeleteLabelValues(strconv.FormatUint(storeID, 10), string(networkSlowStore))
				}
				s.conf.networkSlowStoreRecoverStartAts[storeID] = nil
				continue
			}

			s.conf.addNetworkSlowStoreLocked(storeID, cluster)
		}
	}
}

// buildProblematicNetworkMap builds a map of stores with problematic network connections
func buildProblematicNetworkMap(
	cluster sche.SchedulerCluster,
	stores []*core.StoreInfo,
	networkSlowStoreRecoverStartAts map[uint64]*time.Time,
) map[uint64]map[uint64]struct{} {
	problematicNetwork := make(map[uint64]map[uint64]struct{})

	for _, store := range stores {
		storeID := store.GetID()
		if _, exist := networkSlowStoreRecoverStartAts[storeID]; exist {
			continue
		}

		networkSlowScores := filterNetworkSlowScores(cluster, store.GetNetworkSlowScores(), networkSlowStoreRecoverStartAts)
		if len(networkSlowScores) < 2 {
			continue
		}

		potentialSlowStores := filterPotentialSlowStores(networkSlowScores, networkSlowStoreIssueThreshold)
		if len(potentialSlowStores) == 0 {
			continue
		}

		for potentialSlowStore := range potentialSlowStores {
			if _, ok := problematicNetwork[potentialSlowStore]; !ok {
				problematicNetwork[potentialSlowStore] = make(map[uint64]struct{})
			}
			if _, ok := problematicNetwork[storeID]; !ok {
				problematicNetwork[storeID] = make(map[uint64]struct{})
			}
			problematicNetwork[potentialSlowStore][storeID] = struct{}{}
			problematicNetwork[storeID][potentialSlowStore] = struct{}{}
		}
	}

	return problematicNetwork
}

// shouldSkipStoreEvaluation checks if a store should be skipped for network slowness evaluation
func shouldSkipStoreEvaluation(
	store *core.StoreInfo,
	problematicNetwork map[uint64]map[uint64]struct{},
	networkSlowStoreRecoverStartAts map[uint64]*time.Time,
) bool {
	storeID := store.GetID()
	_, hasProblematicNetwork := problematicNetwork[storeID]
	_, alreadySlowStore := networkSlowStoreRecoverStartAts[storeID]

	return !hasProblematicNetwork || alreadySlowStore
}

// isNetworkSlowStore determines if a store should be considered a network slow store
func isNetworkSlowStore(
	cluster sche.SchedulerCluster,
	store *core.StoreInfo,
	allStores []*core.StoreInfo,
	problematicNetwork map[uint64]map[uint64]struct{},
	networkSlowStoreRecoverStartAts map[uint64]*time.Time,
) bool {
	storeID := store.GetID()
	networkSlowScores := filterNetworkSlowScores(cluster, store.GetNetworkSlowScores(), networkSlowStoreRecoverStartAts)

	// Can not detect slow stores with less than 3 scores
	if len(networkSlowScores) <= 2 {
		return false
	}

	// Check if all other stores report problems with this store. Only count
	// networkSlowStoreRecoverStartAts entries that are also part of allStores
	// (the live population): a store already excluded from allStores (e.g.
	// removed, or one whose rollback path in persistLocked left it in this
	// map) would otherwise be subtracted a second time, shrinking the
	// denominator below what the live population actually supports and
	// making consensus easier to reach than it should be.
	liveIDs := make(map[uint64]struct{}, len(allStores))
	for _, s := range allStores {
		liveIDs[s.GetID()] = struct{}{}
	}
	liveRecovering := 0
	for id := range networkSlowStoreRecoverStartAts {
		if _, ok := liveIDs[id]; ok {
			liveRecovering++
		}
	}
	if len(problematicNetwork[storeID]) >= len(allStores)-1-liveRecovering {
		return true
	}

	// Check for network fluctuations with other peers
	fluctuationCount := 0
	problematicStores := problematicNetwork[storeID]
	for storeID, score := range networkSlowScores {
		// There is a network problem, but we don't know which side of the network has the problem.
		// To avoid misjudgment, filter it.
		if _, isProblematic := problematicStores[storeID]; isProblematic {
			continue
		}
		if score >= networkSlowStoreFluctuationThreshold {
			fluctuationCount++
		}
	}
	// At least 2 scores >= networkSlowStoreFluctuationThreshold (10) after removing
	// problematic network. This confirms the store has network fluctuations with other peers
	return fluctuationCount >= 2
}

// filterNetworkSlowScores removes already slow stores, and stores confirmed
// removed from the cluster, from network slow scores to avoid duplicate
// detection and evaluating a target that can no longer be evicted. A target
// missing from GetStore (nil) is ambiguous -- e.g. a store referenced only as
// a NetworkSlowScores map key before it has ever registered -- so only a
// store known to be removed is filtered; nil is kept.
func filterNetworkSlowScores(
	cluster sche.SchedulerCluster,
	scores map[uint64]uint64,
	networkSlowStoreRecoverStartAts map[uint64]*time.Time,
) map[uint64]uint64 {
	filteredScores := make(map[uint64]uint64)
	for storeID, score := range scores {
		if target := cluster.GetStore(storeID); target != nil && target.IsRemoved() {
			continue
		}
		if _, isSlowStore := networkSlowStoreRecoverStartAts[storeID]; !isSlowStore {
			filteredScores[storeID] = score
		}
	}
	return filteredScores
}

// minRemainingHealthyDomains is the number of distinct isolation domains (besides the one
// being drained) that must still be able to host leaders before PD will group-evict. It
// prevents draining a domain on a too-small topology where all leaders would pile onto a
// single survivor.
const minRemainingHealthyDomains = 2

// groupIsolationLabels returns the labels that identify a drainable failure domain. Group
// eviction is only allowed when every placement rule enforces the same non-empty isolation
// prefix, so draining a single domain is known to be safe for every region.
//
// With placement rules disabled, replica scheduling follows the replication config and the
// RuleManager can still hold rules that are no longer enforced, so no domain is reported and
// multiple slow stores keep the conservative do-nothing behavior.
//
// This runs on every detection and reconciliation cycle, so it must stay cheap: it delegates
// to GetIsolationPrefix rather than GetAllRules, which would clone every rule through JSON
// and sort the result on each call.
func groupIsolationLabels(cluster sche.SchedulerCluster) ([]string, bool) {
	if !cluster.GetSchedulerConfig().IsPlacementRulesEnabled() {
		return nil, false
	}
	return cluster.GetRuleManager().GetIsolationPrefix()
}

// collectDiskSlowStores returns the serving/preparing stores that are currently slow.
//
// The cluster passed to Schedule caches GetStores() at the start of the call (cacheCluster),
// while network slow-store handling earlier in the same call can pause or evict a store,
// which replaces its StoreInfo. The disk path must see those changes, so it filters the
// snapshot and re-reads only the matches with GetStore, which is not cached. That avoids a
// locked lookup per store.
func collectDiskSlowStores(cluster sche.SchedulerCluster) []*core.StoreInfo {
	isSlow := func(store *core.StoreInfo) bool {
		return !store.IsRemoved() && (store.IsPreparing() || store.IsServing()) && store.IsSlow()
	}
	var slowStores []*core.StoreInfo
	for _, store := range cluster.GetStores() {
		if !isSlow(store) {
			continue
		}
		if current := cluster.GetStore(store.GetID()); current != nil && isSlow(current) {
			slowStores = append(slowStores, current)
		}
	}
	return slowStores
}

func storeIDs(stores []*core.StoreInfo) []uint64 {
	ids := make([]uint64, 0, len(stores))
	for _, store := range stores {
		ids = append(ids, store.GetID())
	}
	return ids
}

// hasAllLabels reports whether the store has a non-empty value for every label.
func hasAllLabels(store *core.StoreInfo, labels []string) bool {
	for _, l := range labels {
		if store.GetLabelValue(l) == "" {
			return false
		}
	}
	return true
}

// sameLocation reports whether store is in the same failure domain as ref for the
// isolation labels. It requires store to have all labels set, so an unlabeled store is
// never treated as co-located (CompareLocation alone would treat a missing label as a
// wildcard match).
func sameLocation(ref, store *core.StoreInfo, labels []string) bool {
	return hasAllLabels(store, labels) && ref.CompareLocation(store, labels) == -1
}

// isHealthyLeaderTarget reports whether the store could actually receive leaders, applying
// the same target-store checks as a leader transfer (StoreStateFilter with TransferLeader
// set) so the domain counting matches what the operator layer will accept. It additionally
// rejects:
//   - non-TiKV stores: a leader can only move to a voter, and TiFlash keeps learners only,
//     so those stores never appear in the per-region follower candidates that
//     scheduleEvictLeaderOnce picks from. StoreStateFilter does not check the engine.
//   - disk-slow stores, which the leader-target filter does not reject either.
//   - stores that match none of leaderConstraints, the label constraints of the Voter and
//     Leader rules, which operator.Builder requires of a leader's store.
func isHealthyLeaderTarget(cluster sche.SchedulerCluster, store *core.StoreInfo, leaderConstraints [][]placement.LabelConstraint) bool {
	stateFilter := &filter.StoreStateFilter{
		ActionScope:    types.EvictSlowStoreScheduler.String(),
		TransferLeader: true,
		OperatorLevel:  constant.Urgent,
	}
	if !stateFilter.Target(cluster.GetSchedulerConfig(), store).IsOK() || !isTiKVStore(store) || store.IsSlow() {
		return false
	}
	for _, constraints := range leaderConstraints {
		if placement.MatchLabelConstraints(store, constraints) {
			return true
		}
	}
	return false
}

// isTiKVStore reports whether the store runs the TiKV engine, i.e. its engine label is
// unset, empty or "tikv". This matches StoreInfo.IsTiKV on master, which release-8.5 lacks; unlike
// !IsTiFlash it also rejects TiFlash compute nodes.
func isTiKVStore(store *core.StoreInfo) bool {
	for _, l := range store.GetLabels() {
		if l.GetKey() == core.EngineKey {
			return l.GetValue() == "" || l.GetValue() == core.EngineTiKV
		}
	}
	return true
}

// hasEnoughHealthyDomains reports whether at least minRemainingHealthyDomains distinct
// failure domains (by all isolation labels) other than the drained store's domain still
// have a store able to host leaders. Domains are deduplicated with CompareLocation so the
// counting stays consistent with the grouping decision.
//
// It runs on every admission and expansion attempt, so it checks stores lazily: the cheap
// label and domain checks on the cached snapshot come first, the live store (see
// collectDiskSlowStores) and the leader-target checks only for a store in a domain not
// counted yet, and it stops at the last domain it needs.
func hasEnoughHealthyDomains(cluster sche.SchedulerCluster, labels []string, drained *core.StoreInfo) bool {
	var leaderConstraints [][]placement.LabelConstraint
	loaded := false
	reps := make([]*core.StoreInfo, 0, minRemainingHealthyDomains)
	for _, store := range cluster.GetStores() {
		if !hasAllLabels(store, labels) || drained.CompareLocation(store, labels) == -1 {
			continue
		}
		counted := false
		for _, rep := range reps {
			if rep.CompareLocation(store, labels) == -1 {
				counted = true
				break
			}
		}
		if counted {
			continue
		}
		current := cluster.GetStore(store.GetID())
		if current == nil {
			continue
		}
		if !loaded {
			leaderConstraints, loaded = cluster.GetRuleManager().GetLeaderRuleConstraints(), true
		}
		if !isHealthyLeaderTarget(cluster, current, leaderConstraints) {
			continue
		}
		reps = append(reps, current)
		if len(reps) >= minRemainingHealthyDomains {
			return true
		}
	}
	return false
}

// startEvictDiskSlowStores marks the given stores as evicted and records their status. It
// reports whether the stores were added.
func (s *evictSlowStoreScheduler) startEvictDiskSlowStores(cluster sche.SchedulerCluster, stores []*core.StoreInfo) bool {
	ids := storeIDs(stores)
	if err := s.prepareEvictLeader(cluster, ids); err != nil {
		log.Info("prepare for evicting leader failed", zap.Error(err), zap.Uint64s("store-ids", ids))
		return false
	}
	for _, id := range ids {
		evictedSlowStoreStatusGauge.WithLabelValues(strconv.FormatUint(id, 10), string(diskSlowStore)).Set(1)
	}
	return true
}

func (s *evictSlowStoreScheduler) scheduleDiskSlowStore(cluster sche.SchedulerCluster) {
	if s.conf.isEvictingDiskSlowStore() {
		s.reconcileDiskSlowStoreGroup(cluster)
		return
	}

	// Detection: nothing is being evicted yet.
	slowStores := collectDiskSlowStores(cluster)
	if len(slowStores) == 0 {
		return
	}
	if len(slowStores) == 1 {
		// Single slow store: unchanged behavior.
		if slowStores[0].GetSlowScore() >= slowStoreEvictThreshold {
			log.Info("detected slow store, start to evict leaders",
				zap.Uint64("store-id", slowStores[0].GetID()))
			s.startEvictDiskSlowStores(cluster, slowStores[:1])
		}
		return
	}

	// Multiple slow stores: group eviction only when it is enabled, the placement rules
	// define one isolation domain, and every slow store shares that domain.
	if !s.conf.isGroupEvictionEnabled() {
		// Grouping disabled; keep the conservative behavior (do nothing for 2+ slow stores).
		return
	}
	labels, ok := groupIsolationLabels(cluster)
	if !ok {
		// Placement rules do not uniformly enforce an isolation level; fall back to the
		// conservative behavior (do nothing for more than one slow store).
		return
	}
	ref := slowStores[0]
	if !hasAllLabels(ref, labels) {
		// Reference store is missing an isolation label; cannot determine its domain.
		return
	}
	for _, store := range slowStores[1:] {
		if !sameLocation(ref, store, labels) {
			// Slow stores span more than one domain (or one lacks the labels); never
			// drain across failure domains.
			return
		}
	}
	if !hasEnoughHealthyDomains(cluster, labels, ref) {
		return
	}

	var toEvict []*core.StoreInfo
	for _, store := range slowStores {
		if store.GetSlowScore() >= slowStoreEvictThreshold {
			toEvict = append(toEvict, store)
		}
	}
	if len(toEvict) == 0 {
		// All same-domain slow stores are still below the evict threshold; wait.
		return
	}
	log.Info("detected slow stores in a single isolation domain, start to evict leaders",
		zap.Strings("isolation-labels", labels),
		zap.Uint64s("store-ids", storeIDs(toEvict)))
	s.startEvictDiskSlowStores(cluster, toEvict)
}

// reconcileDiskSlowStoreGroup runs each cycle while a domain is being drained: it
// releases stores that left the cluster, releases the whole group once every
// evicted store has recovered for the recovery duration, and (unless a slow store
// has appeared outside the locked domain) adds newly-slow same-domain stores.
func (s *evictSlowStoreScheduler) reconcileDiskSlowStoreGroup(cluster sche.SchedulerCluster) {
	evicted := s.conf.evictedStores()

	// Single pass: drop stores that have left the cluster; compute maxScore and pick a
	// surviving store as the locked-domain reference (all survivors share one domain by
	// construction) so we only call GetStore once per evicted id.
	var (
		gone       []uint64
		maxScore   uint64
		survivorID uint64
	)
	for _, id := range evicted {
		store := cluster.GetStore(id)
		if store == nil || store.IsRemoved() {
			gone = append(gone, id)
			continue
		}
		if score := store.GetSlowScore(); score > maxScore {
			maxScore = score
		}
		survivorID = id
	}
	if len(gone) > 0 {
		removed, err := s.conf.removeEvictedAndPersist(gone)
		if err != nil {
			log.Info("evict-slow-store-scheduler persist config failed", zap.Uint64s("store-ids", gone), zap.Error(err))
			return
		}
		for _, id := range removed {
			log.Info("evicted slow store has been removed", zap.Uint64("store-id", id))
			cluster.SlowStoreRecovered(id)
			evictedSlowStoreStatusGauge.DeleteLabelValues(strconv.FormatUint(id, 10), string(diskSlowStore))
		}
	}
	if !s.conf.isEvictingDiskSlowStore() {
		// All evicted stores have left the cluster.
		return
	}

	// Expand before the recovery check: a same-domain store that becomes slow while the
	// evicted ones wait out recovery-duration must be drained now, not after the window.
	// Adding it resets the recovery clock, so the group is released only once every
	// store, including the new one, has been stable for the whole duration.
	if s.expandLockedDomain(cluster, survivorID) {
		return
	}

	// Group recovery: release the whole group only when every evicted store has
	// recovered below the threshold for the recovery duration.
	if maxScore <= slowStoreRecoverThreshold {
		if err := s.conf.tryUpdateRecoverStatus(true); err != nil {
			log.Info("evict-slow-store-scheduler persist config failed", zap.Error(err))
			return
		}
		if !s.conf.readyForRecovery() {
			return
		}
		log.Info("slow store group has been recovered", zap.Uint64s("store-ids", s.conf.evictedStores()))
		s.cleanupEvictLeader(cluster, false)
		return
	}
	if err := s.conf.tryUpdateRecoverStatus(false); err != nil {
		log.Info("evict-slow-store-scheduler persist config failed", zap.Error(err))
		return
	}
}

// expandLockedDomain adds newly-slow stores in the locked domain to the eviction set and
// reports whether it added any. survivorID is an evicted store still in the cluster; all
// evicted stores share its domain by construction.
func (s *evictSlowStoreScheduler) expandLockedDomain(cluster sche.SchedulerCluster, survivorID uint64) bool {
	// Resolve the locked domain from a surviving evicted store. If grouping was turned off,
	// the isolation prefix is no longer well-defined (rules changed), or the locked store no
	// longer carries the labels, keep draining the current group but do not expand.
	if !s.conf.isGroupEvictionEnabled() {
		return false
	}
	labels, ok := groupIsolationLabels(cluster)
	if !ok {
		return false
	}
	lockedRef := cluster.GetStore(survivorID)
	if lockedRef == nil || !hasAllLabels(lockedRef, labels) {
		return false
	}

	// Freeze brake: if any slow store sits outside the locked domain, stop expanding
	// the eviction set (we never start draining a second domain).
	slowStores := collectDiskSlowStores(cluster)
	for _, store := range slowStores {
		if !sameLocation(lockedRef, store, labels) {
			return false
		}
	}

	// Reconcile: add newly-slow same-domain stores that reached the evict threshold.
	// Check the disk group's own membership, not EvictedAsSlowStore(): a network-evicted
	// store must still join so the disk group holds its own mark, otherwise network
	// recovery would release the only mark of a store that is still disk-slow.
	evicted := s.conf.evictedStores()
	var toAdd []*core.StoreInfo
	for _, store := range slowStores {
		if slices.Contains(evicted, store.GetID()) {
			continue
		}
		if sameLocation(lockedRef, store, labels) && store.GetSlowScore() >= slowStoreEvictThreshold {
			toAdd = append(toAdd, store)
		}
	}
	if len(toAdd) == 0 {
		return false
	}

	// Only expand if the topology can still absorb draining the locked domain.
	// This prevents the single-store → reconcile-add bypass of the domain guard.
	if !hasEnoughHealthyDomains(cluster, labels, lockedRef) {
		return false
	}

	log.Info("adding newly-slow stores in the locked domain to eviction",
		zap.Strings("isolation-labels", labels), zap.Uint64s("store-ids", storeIDs(toAdd)))
	return s.startEvictDiskSlowStores(cluster, toAdd)
}

// newEvictSlowStoreScheduler creates a scheduler that detects and evicts slow stores.
func newEvictSlowStoreScheduler(opController *operator.Controller, conf *evictSlowStoreSchedulerConfig) Scheduler {
	handler := newEvictSlowStoreHandler(conf)
	return &evictSlowStoreScheduler{
		BaseScheduler: NewBaseScheduler(opController, types.EvictSlowStoreScheduler, conf),
		conf:          conf,
		handler:       handler,
	}
}

func calculateAvgScore(scores map[uint64]uint64) uint64 {
	if len(scores) == 0 {
		return 0
	}
	var sum uint64

	for _, score := range scores {
		sum += score
	}

	return sum / uint64(len(scores))
}

// filterPotentialSlowStores filters the potential stores that are considered slow based on the threshold
func filterPotentialSlowStores(scores map[uint64]uint64, threshold uint64) map[uint64]struct{} {
	potentialSlowStores := make(map[uint64]struct{})

	for storeID, score := range scores {
		if score >= threshold {
			potentialSlowStores[storeID] = struct{}{}
		}
	}
	return potentialSlowStores
}
