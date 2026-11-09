package spdk

import (
	"context"
	"fmt"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"

	retrygo "github.com/avast/retry-go/v5"
	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/longhorn/backupstore"
	"github.com/longhorn/go-spdk-helper/pkg/jsonrpc"
	"github.com/longhorn/types/pkg/generated/spdkrpc"

	btypes "github.com/longhorn/backupstore/types"
	butil "github.com/longhorn/backupstore/util"
	commonbitmap "github.com/longhorn/go-common-libs/bitmap"
	commonnet "github.com/longhorn/go-common-libs/net"
	commonutils "github.com/longhorn/go-common-libs/utils"
	spdkclient "github.com/longhorn/go-spdk-helper/pkg/spdk/client"
	spdktypes "github.com/longhorn/go-spdk-helper/pkg/spdk/types"
	helpertypes "github.com/longhorn/go-spdk-helper/pkg/types"
	helperutil "github.com/longhorn/go-spdk-helper/pkg/util"

	"github.com/longhorn/longhorn-spdk-engine/pkg/api"
	"github.com/longhorn/longhorn-spdk-engine/pkg/client"
	"github.com/longhorn/longhorn-spdk-engine/pkg/types"
	"github.com/longhorn/longhorn-spdk-engine/pkg/util"

	safelog "github.com/longhorn/longhorn-spdk-engine/pkg/log"
)

type NvmeTcpTarget struct {
	IP   string
	Port int32

	Nqn      string
	Nguid    string
	ANAState NvmeTCPANAState
}

func toSPDKListenerANAState(anaState NvmeTCPANAState) (spdktypes.NvmfSubsystemListenerAnaState, error) {
	switch anaState {
	case NvmeTCPANAStateOptimized:
		return spdktypes.NvmfSubsystemListenerAnaStateOptimized, nil
	case NvmeTCPANAStateNonOptimized:
		return spdktypes.NvmfSubsystemListenerAnaStateNonOptimized, nil
	case NvmeTCPANAStateInaccessible:
		return spdktypes.NvmfSubsystemListenerAnaStateInaccessible, nil
	default:
		return "", fmt.Errorf("unsupported NVMe/TCP ANA state %q", anaState)
	}
}

// ReplicaAdder abstracts the two pluggable steps of the replica-add flow:
// shallow copy and finish. Production code uses realReplicaAdder; tests
// can supply a MockReplicaAdder via Engine.SetReplicaAdder().
type ReplicaAdder interface {
	ReplicaShallowCopy(dstReplicaServiceCli *client.SPDKClient, srcReplicaName, dstReplicaName string, rebuildingSnapshots []*api.Lvol, fastSync bool) error
	ReplicaAddFinish(srcReplicaServiceCli, dstReplicaServiceCli *client.SPDKClient, srcReplicaName, srcReplicaAddress, dstReplicaName, dstReplicaAddress string) error
}

// realReplicaAdder is the production ReplicaAdder that delegates to Engine methods.
type realReplicaAdder struct {
	e *Engine
}

func (ra *realReplicaAdder) ReplicaShallowCopy(dstReplicaServiceCli *client.SPDKClient, srcReplicaName, dstReplicaName string, rebuildingSnapshots []*api.Lvol, fastSync bool) error {
	return ra.e.replicaShallowCopy(dstReplicaServiceCli, srcReplicaName, dstReplicaName, rebuildingSnapshots, fastSync)
}

func (ra *realReplicaAdder) ReplicaAddFinish(srcReplicaServiceCli, dstReplicaServiceCli *client.SPDKClient, srcReplicaName, srcReplicaAddress, dstReplicaName, dstReplicaAddress string) error {
	return ra.e.replicaAddFinish(srcReplicaServiceCli, dstReplicaServiceCli, srcReplicaName, srcReplicaAddress, dstReplicaName, dstReplicaAddress)
}

// MockReplicaAdder allows tests to override specific replica-add operations.
// Set individual function fields to non-nil to mock that operation; nil fields
// fall through to the real Engine implementation via the embedded Real adder.
//
// When a mock FinishFunc injects an error, it is the mock's responsibility
// to call Real.ReplicaAddFinish() for SPDK resource cleanup before returning
// the error. The engine goroutine will NOT perform fallback cleanup.
type MockReplicaAdder struct {
	Real            ReplicaAdder
	ShallowCopyFunc func(dstReplicaServiceCli *client.SPDKClient, srcReplicaName, dstReplicaName string, rebuildingSnapshots []*api.Lvol, fastSync bool) error
	FinishFunc      func(srcReplicaServiceCli, dstReplicaServiceCli *client.SPDKClient, srcReplicaName, srcReplicaAddress, dstReplicaName, dstReplicaAddress string) error
}

func (m *MockReplicaAdder) ReplicaShallowCopy(dstReplicaServiceCli *client.SPDKClient, srcReplicaName, dstReplicaName string, rebuildingSnapshots []*api.Lvol, fastSync bool) error {
	if m.ShallowCopyFunc != nil {
		return m.ShallowCopyFunc(dstReplicaServiceCli, srcReplicaName, dstReplicaName, rebuildingSnapshots, fastSync)
	}
	return m.Real.ReplicaShallowCopy(dstReplicaServiceCli, srcReplicaName, dstReplicaName, rebuildingSnapshots, fastSync)
}

func (m *MockReplicaAdder) ReplicaAddFinish(srcReplicaServiceCli, dstReplicaServiceCli *client.SPDKClient, srcReplicaName, srcReplicaAddress, dstReplicaName, dstReplicaAddress string) error {
	if m.FinishFunc != nil {
		return m.FinishFunc(srcReplicaServiceCli, dstReplicaServiceCli, srcReplicaName, srcReplicaAddress, dstReplicaName, dstReplicaAddress)
	}
	return m.Real.ReplicaAddFinish(srcReplicaServiceCli, dstReplicaServiceCli, srcReplicaName, srcReplicaAddress, dstReplicaName, dstReplicaAddress)
}

type Engine struct {
	sync.RWMutex

	// replicaAddLock serializes the replica add steps that suspend and resume the
	// frontend outside the Engine lock. It must be acquired before the Engine lock.
	replicaAddLock sync.Mutex

	ctx       context.Context
	cancelCtx context.CancelFunc

	restore *EngineRestore

	Name       string
	VolumeName string
	SpecSize   uint64
	ActualSize uint64
	Frontend   string
	ipFamily   commonnet.IPFamily

	// SharedBlock allows engine frontends on multiple nodes to connect to the
	// engine target at the same time (RWX block volume). The target then
	// accepts a range of controller IDs and persists the NVMe reservation
	// state.
	SharedBlock bool
	// sharedBlockState is only used by a shared block engine.
	sharedBlockState sharedBlockEngineState

	ctrlrLossTimeout     int
	fastIOFailTimeoutSec int
	// backends maps each peer's name to its Backend. Each one provides a base
	// bdev to the engine's bdev_raid1: one per replica in RAID1 mode
	// (replicaBackend), or a single shardGroupBackend in EC mode. The Backend
	// interface lets that shardgroup stand in as one replica, so the engine
	// treats every entry the same and calls any backend a "replica" - for an
	// EC engine, that one "replica" is the shardgroup.
	backends map[string]Backend

	NvmeTcpTarget *NvmeTcpTarget

	State    types.InstanceState
	ErrorMsg string

	Head        *api.Lvol
	SnapshotMap map[string]*api.Lvol

	SnapshotMaxCount int32

	IsRestoring           bool
	RestoringSnapshotName string

	isExpanding           bool
	lastExpansionFailedAt string
	lastExpansionError    string

	isCloning bool // true while SnapshotClone is in progress (linked-clone mode only)

	// UpdateCh should not be protected by the engine lock
	UpdateCh chan interface{}

	log *safelog.SafeLogger

	// replicaAdder provides the pluggable replica-add operations (shallow copy + finish).
	// Production uses realReplicaAdder; tests can supply MockReplicaAdder.
	replicaAdder ReplicaAdder

	// replicaAddFinishUnlockedHook is an optional hook that fires inside
	// replicaAddFinish after the Engine lock is released and before the slow
	// RPC calls (ReplicaRebuildingSrcFinish / ReplicaRebuildingDstFinish).
	//
	// Purpose: regression guard for the 3-phase lock pattern. The hook lets
	// tests call TryLock() to prove the lock is truly released during phase 2.
	// Without this, a future change that accidentally holds the lock through
	// the RPCs (reverting to single-phase) would be undetectable from
	// external behavior alone - replica-add would still succeed or fail
	// identically, but all other Engine operations would stall for 10+
	// seconds on same-node NVMe-oF ETIMEDOUT.
	replicaAddFinishUnlockedHook func()

	newServiceClient ServiceClientFactory
}

func NewEngine(engineName, volumeName, frontend string, ipFamily commonnet.IPFamily, specSize uint64, engineUpdateCh chan interface{}, snapshotMaxCount int32, newServiceClient ServiceClientFactory,
	sharedBlock bool, metadataDir string) *Engine {
	log := logrus.StandardLogger().WithFields(logrus.Fields{
		"engineName":  engineName,
		"volumeName":  volumeName,
		"sharedBlock": sharedBlock,
	})

	roundedSpecSize := util.RoundUp(specSize, helpertypes.MiB)
	if roundedSpecSize != specSize {
		log.Infof("Rounded up spec size from %v to %v since the spec size should be multiple of MiB", specSize, roundedSpecSize)
	}
	log.WithField("specSize", roundedSpecSize)

	if newServiceClient == nil {
		newServiceClient = GetServiceClient
	}

	ctx, cancelCtx := context.WithCancel(context.Background())

	e := &Engine{
		ctx:       ctx,
		cancelCtx: cancelCtx,

		Name:       engineName,
		VolumeName: volumeName,
		Frontend:   frontend,
		ipFamily:   ipFamily,
		SpecSize:   specSize,

		SharedBlock:      sharedBlock,
		sharedBlockState: sharedBlockEngineState{metadataDir: metadataDir},

		// TODO: support user-defined values
		ctrlrLossTimeout:     replicaCtrlrLossTimeoutSec,
		fastIOFailTimeoutSec: replicaFastIOFailTimeoutSec,

		backends: map[string]Backend{},

		NvmeTcpTarget: &NvmeTcpTarget{},

		State: types.InstanceStatePending,

		SnapshotMaxCount: snapshotMaxCount,

		SnapshotMap: map[string]*api.Lvol{},

		UpdateCh: engineUpdateCh,

		log: safelog.NewSafeLogger(log),

		newServiceClient: newServiceClient,
	}
	e.replicaAdder = &realReplicaAdder{e: e}
	return e
}

// Create builds the engine's bdev_raid1 over the backends in
// replicaAddressMap. backendFactory selects the backend implementation
// (replicaBackend for RAID1, shardGroupBackend for EC); it is the only
// channel through which storage topology enters the engine. The engine
// itself never reads DataLayoutType.
func (e *Engine) Create(spdkClient *spdkclient.Client, replicaAddressMap map[string]string, portCount int32, superiorPortAllocator *commonbitmap.Bitmap,
	salvageRequested bool, backendFactory BackendFactory) (ret *spdkrpc.Engine, err error) {
	e.log.WithFields(logrus.Fields{
		"portCount":         portCount,
		"replicaAddressMap": replicaAddressMap,
		"salvageRequested":  salvageRequested,
		"frontend":          e.Frontend,
		"sharedBlock":       e.SharedBlock,
	}).Info("Creating engine")

	requireUpdate := true

	e.Lock()
	defer func() {
		e.Unlock()
		if requireUpdate {
			e.UpdateCh <- nil
		}
	}()

	if e.State != types.InstanceStatePending {
		requireUpdate = false
		return nil, fmt.Errorf("invalid state %s for engine %s creation", e.State, e.Name)
	}

	if e.SharedBlock && e.Frontend == types.FrontendUBLK {
		requireUpdate = false
		return nil, fmt.Errorf("frontend %s is not supported for shared block engine %s", e.Frontend, e.Name)
	}

	if err := e.validateReplicaSize(replicaAddressMap, backendFactory); err != nil {
		return nil, errors.Wrapf(err, "failed to validate replica size during engine target creation")
	}

	defer func() {
		if err != nil {
			e.log.WithError(err).Errorf("Failed to create engine %s", e.Name)
			e.State = types.InstanceStateError
			e.ErrorMsg = err.Error()

			// Return the error-state engine object instead of a Go error
			// so the gRPC layer can persist and report the engine status
			// without triggering a gRPC error code.
			ret = e.getWithoutLock()
			err = nil
		} else if e.State != types.InstanceStateError {
			e.ErrorMsg = ""
		}
	}()

	_, err = spdkClient.BdevRaidGet(e.Name, 0)
	if err != nil && !jsonrpc.IsJSONRPCRespErrorNoSuchDevice(err) {
		return nil, errors.Wrapf(err, "failed to get raid bdev %v during engine creation", e.Name)
	}

	if salvageRequested {
		e.log.Info("Requesting salvage for engine replicas")
		replicaAddressMap, err = e.filterSalvageCandidates(replicaAddressMap)
		if err != nil {
			return nil, errors.Wrapf(err, "failed to update replica mode to filter salvage candidates")
		}
	}

	replicaBdevList := e.connectReplicas(spdkClient, replicaAddressMap, backendFactory)

	e.log.UpdateLoggerWithWarnOnFailure(logrus.Fields{
		"replicaStatusMap": e.backends,
	}, "Failed to update logger with replica status map during engine creation")

	e.checkAndUpdateInfoFromReplicasNoLock()

	e.log.Infof("Connected all available replicas %+v, then launching raid during engine creation", e.backends)
	if err := e.createRaidBdevNoLock(spdkClient, replicaBdevList, e.getRaidBdevCreateUUID()); err != nil {
		return nil, err
	}

	switch e.Frontend {
	case types.FrontendSPDKTCPBlockdev, types.FrontendSPDKTCPNvmf:
		e.log.Infof("Creating NVMe TCP target for engine %v", e.Name)
		if err := e.createNVMeTCPTarget(spdkClient, superiorPortAllocator, portCount, NvmeTCPANAStateOptimized); err != nil {
			return nil, errors.Wrapf(err, "failed to create NVMe TCP target for engine %v", e.Name)
		}
	case types.FrontendUBLK:
		e.log.Infof("Creating UBLK target for engine %v", e.Name)
		if err := createUblkTarget(spdkClient); err != nil {
			return nil, err
		}
	}

	e.State = types.InstanceStateRunning

	e.log.Info("Created engine target")

	return e.getWithoutLock(), nil
}

// createNVMeTCPTarget creates the NVMe/TCP target for this engine.
// initialANAState controls the ANA state the listener is created with.
// Normal (first-time) engine creation should use NvmeTCPANAStateOptimized.
// Migration/switchover targets should use NvmeTCPANAStateInaccessible so the
// kernel multipath layer does not route I/O to the new path until explicitly
// promoted.
func (e *Engine) createNVMeTCPTarget(spdkClient *spdkclient.Client, superiorPortAllocator *commonbitmap.Bitmap, portCount int32, initialANAState NvmeTCPANAState) error {
	podIP, err := commonnet.GetIPForPodByNetworkAndFamily(e.ipFamily)
	if err != nil {
		return err
	}

	port, _, err := superiorPortAllocator.AllocateRange(portCount)
	if err != nil {
		return errors.Wrapf(err, "failed to allocate port for engine target %v", e.Name)
	}
	e.log.Infof("Allocated port %v for engine target %v", port, e.Name)

	e.NvmeTcpTarget.IP = podIP
	e.NvmeTcpTarget.Port = port
	e.NvmeTcpTarget.Nqn = getStableVolumeNQN(e.VolumeName)
	e.NvmeTcpTarget.Nguid = getStableVolumeNGUID(e.VolumeName)

	spdkANAState, err := toSPDKListenerANAState(initialANAState)
	if err != nil {
		return errors.Wrapf(err, "invalid initial ANA state %q for engine target %v", initialANAState, e.Name)
	}

	e.log.Info("Blindly stopping expose RAID bdev for engine")
	if err := spdkClient.StopExposeBdev(e.NvmeTcpTarget.Nqn); err != nil && !jsonrpc.IsJSONRPCRespErrorNoSuchDevice(err) {
		return errors.Wrapf(err, "failed to blindly stop exposing RAID bdev for engine target %v", e.Name)
	}

	minCntlid, maxCntlid := getTargetCntlidRange(e.NvmeTcpTarget.IP, e.NvmeTcpTarget.Port, e.SharedBlock)
	if err := e.startExposeNVMeTCPTarget(spdkClient, initialANAState, spdkANAState, minCntlid, maxCntlid); err != nil {
		// No need to release ports here. The engine will be marked as ERR by
		// Create's deferred error handler, and Delete will release the ports
		// when the user cleans up this engine.
		return errors.Wrapf(err, "failed to start exposing RAID bdev for engine target %v", e.Name)
	}

	e.NvmeTcpTarget.ANAState = initialANAState

	return nil
}

func (e *Engine) startExposeNVMeTCPTarget(spdkClient *spdkclient.Client, anaState NvmeTCPANAState, spdkANAState spdktypes.NvmfSubsystemListenerAnaState, minCntlid, maxCntlid uint16) error {
	nsUUID := getStableVolumeNsUUID(e.VolumeName)

	ptplFile := e.getReservationPtplFile()
	if ptplFile != "" {
		// SPDK writes the ptpl file but does not create its directory.
		if err := os.MkdirAll(filepath.Dir(ptplFile), 0755); err != nil {
			return errors.Wrapf(err, "failed to create reservation ptpl directory for engine target %v", e.Name)
		}
		if err := e.prepareReservationPtplFile(ptplFile); err != nil {
			return err
		}
		e.sharedBlockState.reservationPrepared = true
	}

	e.log.Infof("Starting to expose RAID bdev for engine target %v on %v:%v with ANA state %v, cntlid range [%v, %v], nsUUID %v, ptpl file %q",
		e.Name, e.NvmeTcpTarget.IP, e.NvmeTcpTarget.Port, anaState, minCntlid, maxCntlid, nsUUID, ptplFile)
	return spdkClient.StartExposeBdevWithANAStateAndPtplFile(e.NvmeTcpTarget.Nqn, e.Name, e.NvmeTcpTarget.Nguid, nsUUID,
		e.NvmeTcpTarget.IP, strconv.Itoa(int(e.NvmeTcpTarget.Port)), spdkANAState, minCntlid, maxCntlid, ptplFile)
}

// connectReplicas connects to each backend's NVMf bdev and populates
// backends. The backendFactory builds the layout-specific Backend
// implementation (replicaBackend or shardGroupBackend) - connectReplicas
// itself stays layout-blind. It returns the list of successfully connected
// bdev names.
func (e *Engine) connectReplicas(spdkClient *spdkclient.Client, replicaAddressMap map[string]string, backendFactory BackendFactory) []string {
	replicaBdevList := []string{}
	for replicaName, replicaAddr := range replicaAddressMap {
		e.backends[replicaName] = backendFactory(replicaName, replicaAddr)

		bdevName, err := connectNVMfBdev(spdkClient, replicaName, replicaAddr, e.ctrlrLossTimeout, e.fastIOFailTimeoutSec, maxRetries, retryInterval)
		if err != nil {
			e.log.WithError(err).Warnf("Failed to get bdev from replica %s with address %s during engine creation, will mark the mode to ERR and continue", replicaName, replicaAddr)
			e.backends[replicaName].SetMode(types.ModeERR)
		} else {
			// TODO: Check if a replica is really a RW replica rather than a rebuilding failed replica
			e.backends[replicaName].SetMode(types.ModeRW)
			e.backends[replicaName].SetBdevName(bdevName)
			replicaBdevList = append(replicaBdevList, bdevName)
		}
	}
	return replicaBdevList
}

func (e *Engine) SetTargetListenerANAState(spdkClient *spdkclient.Client, anaState NvmeTCPANAState) error {
	if e == nil {
		return fmt.Errorf("engine is nil")
	}
	if spdkClient == nil {
		return fmt.Errorf("SPDK client is nil for engine %s", e.Name)
	}

	spdkANAState, err := toSPDKListenerANAState(anaState)
	if err != nil {
		return err
	}

	// Hold the write lock for the entire RPC + state update.
	//
	// Expand also holds the write lock while it tears down and re-creates the
	// NVMe-TCP subsystem. Because the subsystem keeps the same stable NQN,
	// IP, and port across an Expand, a check-after-RPC pattern cannot detect
	// whether the subsystem was recycled. Without the write lock the SPDK RPC
	// could land on the newly recreated subsystem and silently overwrite the
	// ANA state that Expand carefully preserved.
	//
	// This is safe because:
	//  - NvmfSubsystemListenerSetANAState is a fast SPDK RPC (flips an
	//    internal flag, no I/O involved).
	//  - SetTargetListenerANAState is only called during switchover, so
	//    contention with Expand is rare.
	//  - The SPDK RPC does not call back into Engine, so there is no
	//    deadlock risk.
	e.Lock()
	defer e.Unlock()

	if e.NvmeTcpTarget == nil {
		return fmt.Errorf("engine %s does not have an NVMe/TCP target", e.Name)
	}

	nqn := e.NvmeTcpTarget.Nqn
	ip := e.NvmeTcpTarget.IP
	port := e.NvmeTcpTarget.Port

	if nqn == "" || ip == "" || port == 0 {
		return fmt.Errorf("engine %s has incomplete NVMe/TCP target information", e.Name)
	}

	targetAdrfam := spdkclient.DetectAddressFamily(ip)

	_, err = spdkClient.NvmfSubsystemListenerSetANAState(
		nqn,
		ip,
		strconv.Itoa(int(port)),
		spdktypes.NvmeTransportTypeTCP,
		targetAdrfam,
		spdkANAState,
		spdktypes.DefaultNvmfANAGroupID,
	)
	if err != nil {
		return errors.Wrapf(err, "failed to set target listener ANA state %s for engine %s", anaState, e.Name)
	}

	// NOTE: We intentionally do NOT read back and verify the ANA state via
	// NvmfSubsystemGetListeners. The SPDK nvmf_subsystem_get_listeners RPC
	// does not always include the ana_state field in its response (it depends
	// on the SPDK version and whether ANA reporting is enabled at the
	// subsystem level). The nvmf_subsystem_listener_set_ana_state RPC returns
	// true on success, which is sufficient confirmation.

	e.NvmeTcpTarget.ANAState = anaState

	e.log.WithFields(logrus.Fields{
		"targetIP":   ip,
		"targetPort": port,
		"anaState":   anaState,
	}).Info("Updated engine target listener ANA state")

	return nil
}

// validateReplicaSize is invoked before connectReplicas, so e.backends is
// still empty. It uses the backendFactory to build ephemeral backends so
// the size check dispatches through the layout-correct Get() RPC
// (ReplicaGet for RAID1, ShardGroupGet for EC) instead of hardcoding
// ReplicaGet.
func (e *Engine) validateReplicaSize(replicaAddressMap map[string]string, backendFactory BackendFactory) error {
	if len(replicaAddressMap) == 0 {
		return fmt.Errorf("no replicas provided for engine %s", e.Name)
	}

	// Validate the engine & replica sizes before creating the engine
	replicaSizeMap := make(map[string]uint64, len(replicaAddressMap))
	for replicaName, replicaAddr := range replicaAddressMap {
		u := backendFactory(replicaName, replicaAddr)
		view, err := u.Get()
		if err != nil {
			return errors.Wrapf(err, "failed to get backend %v from %v", replicaName, replicaAddr)
		}

		replicaSizeMap[replicaName] = view.SpecSize
	}

	// check if all replica sizes are the same
	expectedSize := uint64(0)
	for _, replicaSize := range replicaSizeMap {
		if expectedSize == 0 {
			expectedSize = replicaSize
			continue
		}

		if expectedSize != replicaSize {
			return fmt.Errorf("found different replica sizes: %+v", replicaSizeMap)
		}
	}

	if e.SpecSize < expectedSize {
		return fmt.Errorf("engine spec size %d is smaller than replica size %d", e.SpecSize, expectedSize)
	}

	return nil
}

// filterSalvageCandidates updates the replicaAddressMap by retaining only replicas
// eligible for salvage based on the largest volume head size.
//
// It iterates through all replicas and:
//   - Retrieves the volume head size for each replica.
//   - Identifies replicas with the largest volume head size as salvage candidates.
//   - Remove the replicas that are not eligible as salvage candidates.
func (e *Engine) filterSalvageCandidates(replicaAddressMap map[string]string) (map[string]string, error) {
	// Initialize filteredCandidates to hold a copy of replicaAddressMap.
	filteredCandidates := map[string]string{}
	for key, value := range replicaAddressMap {
		filteredCandidates[key] = value
	}

	volumeHeadSizeToReplicaNames := map[uint64][]string{}

	// Collect volume head size for each replica.
	for replicaName, replicaAddress := range replicaAddressMap {
		func() {
			// Get service client for the current replica.
			replicaServiceCli, err := e.newServiceClient(replicaAddress)
			if err != nil {
				e.log.WithError(err).Warnf("Skipping salvage for replica %s with address %s due to failed to get replica service client", replicaName, replicaAddress)
				return
			}

			defer func() {
				if errClose := replicaServiceCli.Close(); errClose != nil {
					e.log.WithError(errClose).Errorf("Failed to close replica %s client with address %s during salvage candidate filtering", replicaName, replicaAddress)
				}
			}()

			// Retrieve replica information.
			replica, err := replicaServiceCli.ReplicaGet(replicaName)
			if err != nil {
				e.log.WithError(err).Warnf("Skipping salvage for replica %s with address %s due to failed to get replica info", replicaName, replicaAddress)
				delete(filteredCandidates, replicaName)
				return
			}

			// Map volume head size to replica names.
			volumeHeadSizeToReplicaNames[replica.Head.ActualSize] = append(volumeHeadSizeToReplicaNames[replica.Head.ActualSize], replicaName)
		}()
	}

	// Sort the volume head sizes to find the largest.
	volumeHeadSizeSorted, err := commonutils.SortKeys(volumeHeadSizeToReplicaNames)
	if err != nil {
		return nil, errors.Wrap(err, "failed to sort keys of salvage candidate by volume head size")
	}

	if len(volumeHeadSizeSorted) == 0 {
		return nil, errors.New("failed to find any salvage candidate with volume head size")
	}

	// Determine salvage candidates with the largest volume head size.
	largestVolumeHeadSize := volumeHeadSizeSorted[len(volumeHeadSizeSorted)-1]
	e.log.Infof("Selecting salvage candidates with the largest volume head size %v from %+v", largestVolumeHeadSize, volumeHeadSizeToReplicaNames)

	// Filter out replicas that do not match the largest volume head size.
	salvageCandidates := volumeHeadSizeToReplicaNames[largestVolumeHeadSize]
	for replicaName := range replicaAddressMap {
		if !commonutils.Contains(salvageCandidates, replicaName) {
			e.log.Infof("Skipping salvage for replica %s with address %s due to not having the largest volume head size (%v)", replicaName, replicaAddressMap[replicaName])
			delete(filteredCandidates, replicaName)
			continue
		}

		e.log.Infof("Including replica %s as a salvage candidate", replicaName)
	}

	return filteredCandidates, nil
}

func (e *Engine) Delete(spdkClient *spdkclient.Client, superiorPortAllocator *commonbitmap.Bitmap) (err error) {
	requireUpdate := false

	if e.SharedBlock {
		// The work of a suspension acquires the engine lock, so wait for it
		// before acquiring the lock.
		e.sharedBlockState.frontends.stopForDeletion()
	}

	e.Lock()
	defer func() {
		// Considering that there may be still pending validations, it's better to update the state after the deletion.
		if err != nil {
			e.log.WithError(err).Errorf("Failed to delete engine %s", e.Name)
			if e.State != types.InstanceStateError {
				e.State = types.InstanceStateError
				e.ErrorMsg = err.Error()
				e.log.WithError(err).Error("Failed to delete engine")
				requireUpdate = true
			}
		} else {
			if e.State != types.InstanceStateError {
				e.ErrorMsg = ""
			}
		}
		if e.State == types.InstanceStateRunning {
			e.State = types.InstanceStateTerminating
			requireUpdate = true
		}

		e.Unlock()

		if requireUpdate {
			e.UpdateCh <- nil
		}
	}()

	e.log.Info("Deleting engine")
	if e.IsRestoring && e.restore != nil {
		e.log.Info("Canceling volume restoration before engine deletion")
		e.cancelCtx()
		e.restore.Stop()
	}

	e.log.Infof("Stopping to expose RAID bdev for engine %s", e.Name)
	switch e.Frontend {
	case types.FrontendUBLK:
		if err := spdkClient.UblkDestroyTarget(); err != nil && !jsonrpc.IsJSONRPCRespErrorNoSuchDevice(err) {
			return errors.Wrapf(err, "failed to destroy UBLK target for engine %s", e.Name)
		}
	case types.FrontendSPDKTCPBlockdev, types.FrontendSPDKTCPNvmf:
		if err := spdkClient.StopExposeBdev(e.NvmeTcpTarget.Nqn); err != nil && !jsonrpc.IsJSONRPCRespErrorNoSuchDevice(err) {
			return errors.Wrapf(err, "failed to stop exposing bdev for engine %s", e.Name)
		}
	}

	if e.NvmeTcpTarget != nil {
		e.NvmeTcpTarget.Nqn = ""
		e.NvmeTcpTarget.Nguid = ""
		e.NvmeTcpTarget.IP = ""
		// Port is released by releasePorts below.
	}

	// Release the ports if they are allocated
	if err := e.releasePorts(superiorPortAllocator); err != nil {
		return err
	}

	requireUpdate = true

	if _, err := spdkClient.BdevRaidDelete(e.Name); err != nil && !jsonrpc.IsJSONRPCRespErrorNoSuchDevice(err) {
		return err
	}

	requireUpdate, err = e.disconnectReplicas(spdkClient)
	if err != nil {
		return err
	}

	e.log.Info("Deleted engine")

	return nil
}

func (e *Engine) disconnectReplicas(spdkClient *spdkclient.Client) (requireUpdate bool, err error) {
	for replicaName, replicaStatus := range e.backends {
		if err := disconnectNVMfBdev(spdkClient, replicaStatus.BdevName(), disconnectMaxRetries, disconnectRetryInterval); err != nil {
			if replicaStatus.Mode() != types.ModeERR {
				e.log.WithError(err).Errorf("Engine failed to disconnect replica %s with bdev %s during deletion, will update the mode from %v to ERR", replicaName, replicaStatus.BdevName(), replicaStatus.Mode())
				replicaStatus.SetMode(types.ModeERR)
				requireUpdate = true
			}
			return requireUpdate, err
		}
		delete(e.backends, replicaName)
		requireUpdate = true
	}

	return requireUpdate, nil
}

func (e *Engine) releasePorts(superiorPortAllocator *commonbitmap.Bitmap) error {
	if e.NvmeTcpTarget == nil {
		return nil
	}

	err := releasePortIfExists(superiorPortAllocator,
		map[int32]struct{}{
			e.NvmeTcpTarget.Port: {},
		},
		e.NvmeTcpTarget.Port)

	e.NvmeTcpTarget.Port = 0

	return err
}

func releasePortIfExists(superiorPortAllocator *commonbitmap.Bitmap, ports map[int32]struct{}, port int32) error {
	if port == 0 {
		return nil
	}

	_, exists := ports[port]
	if exists {
		if err := superiorPortAllocator.ReleaseRange(port, port); err != nil {
			return err
		}
		delete(ports, port)
	}

	return nil
}

func (e *Engine) Get() (res *spdkrpc.Engine) {
	e.RLock()
	defer e.RUnlock()

	return e.getWithoutLock()
}

func (e *Engine) getWithoutLock() (res *spdkrpc.Engine) {
	res = &spdkrpc.Engine{
		Name:                  e.Name,
		VolumeName:            e.VolumeName,
		SpecSize:              e.SpecSize,
		ActualSize:            e.ActualSize,
		ReplicaAddressMap:     map[string]string{},
		ReplicaModeMap:        map[string]spdkrpc.ReplicaMode{},
		Snapshots:             map[string]*spdkrpc.Lvol{},
		Frontend:              e.Frontend,
		State:                 string(e.State),
		ErrorMsg:              e.ErrorMsg,
		IsExpanding:           e.isExpanding,
		LastExpansionError:    e.lastExpansionError,
		LastExpansionFailedAt: e.lastExpansionFailedAt,
		SnapshotMaxCount:      e.SnapshotMaxCount,
		SharedBlock:           e.SharedBlock,
	}

	if e.sharedBlockState.reservationPrepared {
		res.Reservation = e.getReservationState()
	}

	if e.NvmeTcpTarget != nil {
		res.Ip = e.NvmeTcpTarget.IP
		res.Port = e.NvmeTcpTarget.Port
	}

	for replicaName, replicaStatus := range e.backends {
		res.ReplicaAddressMap[replicaName] = replicaStatus.Address()
		res.ReplicaModeMap[replicaName] = types.ReplicaModeToGRPCReplicaMode(replicaStatus.Mode())
	}

	res.Head = api.LvolToProtoLvol(e.Head)

	for snapshotName, snapApiLvol := range e.SnapshotMap {
		res.Snapshots[snapshotName] = api.LvolToProtoLvol(snapApiLvol)
	}

	return res
}

func (e *Engine) SetSnapshotMaxCount(count int32) {
	e.Lock()
	e.SnapshotMaxCount = count
	e.Unlock()

	select {
	case e.UpdateCh <- nil:
	default:
	}
}

// replicaAddFrontendSuspendResumeWrapper suspends the frontend I/O around work.
// If suspendRequired is set, work does not run unless the frontend is
// suspended, or cannot be suspended at all (e.g. a ublk frontend).
type replicaAddFrontendSuspendResumeWrapper func(work func() error, suspendRequired bool) error

// ReplicaAdd performs the full replica-add flow consisting of three phases:
//
// Phase 0 - Synchronous Setup (returns on completion):
//  0. Suspend the frontend via frontendSuspendResumeWrapper (if present) before taking
//     the Engine lock, and resume it after Phase 0 releases the Engine lock. An engine
//     frontend snapshot operation holds the frontend lock while it calls into the
//     Engine, so the opposite lock order deadlocks.
//     The suspension is required: an SPDK snapshot taken while writes allocate
//     clusters in a replica head can abort spdk_tgt or corrupt the lvstore
//     metadata (spdk/spdk#3113). If the frontend cannot be suspended, the replica
//     add fails, and longhorn-manager retries it.
//  1. Under the Engine lock, validate engine state is Running, dst replica doesn't exist, no other WO replica.
//  2. Obtain replica gRPC clients for all existing replicas, plus src/dst rebuild clients.
//  3. Pick an RW replica as the rebuild source.
//  4. Call replicaAddStart:
//     a. Create rebuild snapshot across all replicas.
//     b. Get rebuilding snapshot list from src replica.
//     c. ReplicaRebuildingSrcStart: src replica exposes snapshot as NVMe-oF target.
//     d. ReplicaRebuildingDstStart: dst replica attaches external snapshot, creates head.
//     e. BdevRaidGrowBaseBdev: add dst head bdev to RAID as base bdev.
//     f. Mark dst replica as WO in backends.
//  5. Launch replicaAddAsync goroutine (Phase 1-2 below).
//  6. Return nil (or setupErr on failure) - background goroutine takes over.
//     On sync error: outer defer marks dst replica ERR and (if applicable) sets engine to Error state.
//
// Phase 1 - Shallow Copy (replicaAddAsync goroutine):
//  7. Check for setup errors: if Phase 0 failed (setupErr != nil), set asyncErr and skip to cleanup.
//  8. adder.ReplicaShallowCopy(): copy all snapshots from src to dst; on failure set asyncErr.
//
// Phase 2 - Finish or Cleanup (replicaAddCleanupOrFinish, two mutually exclusive paths):
//
//	Path A - Failure (asyncErr != nil):
//	  9. Call e.replicaAddFinish() directly (no frontendSuspendResumeWrapper, no suspend/resume) for SPDK resource cleanup.
//	     Replica is already ERR. replicaAddFinish uses the same DstFinish->SrcFinish order as the success path.
//
//	Path B - Success (asyncErr == nil):
//	 10. Call adder.ReplicaAddFinish() via frontendSuspendResumeWrapper (if present) or directly.
//	     frontendSuspendResumeWrapper (buildGRPCReplicaAddFrontendSuspendResumeWrapper) does:
//	       a. EF Suspend (gRPC to EngineFrontend).
//	       b. Execute replicaAddFinish (3-phase lock pattern):
//	          Phase 1 (lock): read dst mode. Phase 2 (unlock): RPC calls. Phase 3 (lock): update mode.
//	       c. EF Resume (gRPC to EngineFrontend).
//	 11. If finish returns error: mark dst replica ERR. SPDK resource cleanup is NOT retried -
//	     it is the responsibility of the ReplicaAdder (mock should call Real.ReplicaAddFinish()
//	     before returning error) or r.Delete() when the replica is subsequently removed.
func (e *Engine) ReplicaAdd(spdkClient *spdkclient.Client, dstReplicaName, dstReplicaAddress string, fastSync bool, linkedCloneSrcReplicaName, linkedCloneSrcEngineName, linkedCloneSrcEngineAddress string, frontendSuspendResumeWrapper replicaAddFrontendSuspendResumeWrapper) error {
	// The frontend suspension is not reference counted: without this lock, a
	// concurrent replica add or finish step could resume the frontend before
	// this one takes the rebuild snapshot.
	e.replicaAddLock.Lock()
	defer e.replicaAddLock.Unlock()

	addFn := func() error {
		return e.replicaAdd(spdkClient, dstReplicaName, dstReplicaAddress, fastSync, linkedCloneSrcReplicaName, linkedCloneSrcEngineName, linkedCloneSrcEngineAddress, frontendSuspendResumeWrapper)
	}
	if frontendSuspendResumeWrapper == nil {
		return addFn()
	}
	return frontendSuspendResumeWrapper(addFn, true)
}

func (e *Engine) replicaAdd(spdkClient *spdkclient.Client, dstReplicaName, dstReplicaAddress string, fastSync bool, linkedCloneSrcReplicaName, linkedCloneSrcEngineName, linkedCloneSrcEngineAddress string, frontendSuspendResumeWrapper replicaAddFrontendSuspendResumeWrapper) (err error) {
	updateRequired := false

	e.Lock()
	defer func() {
		e.Unlock()

		if updateRequired {
			e.UpdateCh <- nil
		}
	}()

	e.log.Infof("Engine is starting replica %s add", dstReplicaName)

	// Syncing with the SPDK TGT server only when the engine is running.
	if e.State != types.InstanceStateRunning {
		return fmt.Errorf("invalid state %v for engine %s replica %s add start", e.State, e.Name, dstReplicaName)
	}
	if e.IsRestoring {
		return fmt.Errorf("cannot add replica %s while engine %s restore is in progress", dstReplicaName, e.Name)
	}
	if e.isCloning {
		return fmt.Errorf("cannot add replica %s while engine %s linked-clone is in progress", dstReplicaName, e.Name)
	}

	if _, exists := e.backends[dstReplicaName]; exists {
		return fmt.Errorf("replica %s already exists", dstReplicaName)
	}

	for replicaName, replicaStatus := range e.backends {
		if replicaStatus.Mode() == types.ModeWO {
			return fmt.Errorf("cannot add a new replica %s since there is already a rebuilding replica %s", dstReplicaName, replicaName)
		}
	}

	linkedCloneFieldCount := 0
	for _, f := range []string{linkedCloneSrcReplicaName, linkedCloneSrcEngineName, linkedCloneSrcEngineAddress} {
		if f != "" {
			linkedCloneFieldCount++
		}
	}
	if linkedCloneFieldCount != 0 && linkedCloneFieldCount != 3 {
		return fmt.Errorf("engine %s replica %s add has partial linked-clone src fields: replicaName=%q engineName=%q engineAddress=%q",
			e.Name, dstReplicaName, linkedCloneSrcReplicaName, linkedCloneSrcEngineName, linkedCloneSrcEngineAddress)
	}

	if linkedCloneFieldCount == 3 {
		if err := e.checkLinkedCloneSrcReplicaMode(linkedCloneSrcEngineName, linkedCloneSrcEngineAddress, linkedCloneSrcReplicaName); err != nil {
			return err
		}
	}

	// engineErr will be set when the engine failed to do any non-recoverable operations, then there is no way to make the engine continue working. Typically, it's related to the frontend suspend or resume failures.
	// While err means replica-related operation errors. It will fail the current replica add flow.
	var engineErr error
	var srcReplicaName, srcReplicaAddress string
	var srcReplicaServiceCli, dstReplicaServiceCli *client.SPDKClient

	defer func() {
		if engineErr != nil {
			if e.State != types.InstanceStateError {
				e.State = types.InstanceStateError
				updateRequired = true
			}
			e.ErrorMsg = engineErr.Error()
		} else {
			if e.State != types.InstanceStateError {
				e.ErrorMsg = ""
			}
		}
		if engineErr != nil || err != nil {
			prevMode := types.Mode("")
			if e.backends[dstReplicaName] != nil {
				prevMode = e.backends[dstReplicaName].Mode()
				e.backends[dstReplicaName].SetMode(types.ModeERR)
				// SetAddress only exists on replicaBackend. EC engines are
				// rejected at the server boundary, so this branch only sees
				// replicaBackend today - but a panic in this deferred error
				// handler kills the IM and every volume on it, so guard the
				// cast explicitly.
				if ru, ok := e.backends[dstReplicaName].(*replicaBackend); ok {
					ru.SetAddress(dstReplicaAddress)
				} else {
					e.log.Warnf("Engine backend %s is not a replicaBackend (%T); skipping SetAddress on rebuild failure path", dstReplicaName, e.backends[dstReplicaName])
				}
			} else {
				u := newReplicaBackend(dstReplicaName, dstReplicaAddress, e.newServiceClient)
				u.SetMode(types.ModeERR)
				e.backends[dstReplicaName] = u
			}

			e.log.WithError(err).Errorf("Engine failed to start replica %s rebuilding, will mark the rebuilding replica mode from %v to ERR", dstReplicaName, prevMode)
			updateRequired = true
		}
	}()

	srcReplicaName, srcReplicaAddress, err = e.getReplicaAddSrcReplica()
	if err != nil {
		return err
	}

	// On error, getSrcAndDstReplicaClients() closes any partially created
	// replica service clients before returning. On success, these clients are
	// intentionally kept open here and are closed later by replicaAddFinish(),
	// which is reached from either the async cleanup path or the async finish path.
	srcReplicaServiceCli, dstReplicaServiceCli, err = e.getSrcAndDstReplicaClients(srcReplicaName, srcReplicaAddress, dstReplicaName, dstReplicaAddress)
	if err != nil {
		return err
	}

	// Perform the synchronous setup phase. ReplicaAdd has suspended the frontend.
	var rebuildingSnapshotList []*api.Lvol
	var setupErr error
	startFn := func() error {
		var startEngineErr error
		var startUpdateRequired bool
		rebuildingSnapshotList, startUpdateRequired, startEngineErr, setupErr = e.replicaAddStart(spdkClient,
			srcReplicaServiceCli, dstReplicaServiceCli, srcReplicaName, srcReplicaAddress, dstReplicaName, dstReplicaAddress, linkedCloneSrcReplicaName, linkedCloneSrcEngineName, linkedCloneSrcEngineAddress)
		updateRequired = updateRequired || startUpdateRequired
		if startEngineErr != nil {
			engineErr = startEngineErr
		}
		if setupErr != nil {
			return setupErr
		}
		return startEngineErr
	}

	// startFn captures fatal engine errors in engineErr, so keep setup
	// failures replica-scoped.
	if fnErr := startFn(); fnErr != nil {
		setupErr = fnErr
	}

	// Launch the async phase: shallow copy followed by cleanup or finish.
	// The finish step waits for ReplicaAdd to resume the frontend, as both
	// hold replicaAddLock.
	// Even on setup failure, the goroutine handles SPDK resource cleanup
	// (exposed snapshot, NVMe connections) via replicaAddCleanupOrFinish.
	go e.replicaAddAsync(srcReplicaServiceCli, dstReplicaServiceCli, srcReplicaName, srcReplicaAddress, dstReplicaName, dstReplicaAddress, rebuildingSnapshotList, fastSync, frontendSuspendResumeWrapper, setupErr)

	if setupErr != nil {
		return setupErr
	}

	// TODO: Mark the destination replica as WO mode here does not prevent the RAID bdev from using this. May need to have a SPDK API to control the corresponding base bdev mode.
	// Reading data from this dst replica is not a good choice as the flow will be more zigzag than reading directly from the src replica:
	// application -> RAID1 -> this base bdev (dest replica) -> the exposed snapshot (src replica).
	e.log.UpdateLoggerWithWarnOnFailure(logrus.Fields{
		"replicaStatusMap": e.backends,
	}, "Failed to update logger with replica status map during engine creation")

	e.log.Infof("Engine started to rebuild replica %s from healthy replica %s with fastSync %v", dstReplicaName, srcReplicaName, fastSync)

	return nil
}

// replicaAddStart performs the synchronous setup phase of replica add:
// creates a rebuild snapshot, starts src/dst rebuilding, connects the
// dst head bdev, and grows the RAID base bdev.
//
// Returns:
//   - rebuildingSnapshotList: snapshots to be shallow-copied in the async phase
//   - startUpdateRequired: true if engine state changed and UpdateCh should be notified
//   - engineErr: non-nil if the engine should transition to Error state
//   - err: non-nil for replica-related operation errors
func (e *Engine) replicaAddStart(spdkClient *spdkclient.Client,
	srcReplicaServiceCli, dstReplicaServiceCli *client.SPDKClient,
	srcReplicaName, srcReplicaAddress, dstReplicaName, dstReplicaAddress, linkedCloneSrcReplicaName, linkedCloneSrcEngineName, linkedCloneSrcEngineAddress string,
) (rebuildingSnapshotList []*api.Lvol, startUpdateRequired bool, engineErr, err error) {
	snapshotName := GenerateRebuildingSnapshotName()
	opts := &api.SnapshotOptions{
		Timestamp: util.Now(),
	}

	var replicasErr error
	startUpdateRequired, replicasErr, engineErr = e.snapshotOperationWithoutLock(spdkClient, snapshotName, SnapshotOperationCreate, opts)
	if replicasErr != nil {
		return nil, startUpdateRequired, engineErr, replicasErr
	}
	if engineErr != nil {
		return nil, startUpdateRequired, engineErr, nil
	}
	e.checkAndUpdateInfoFromReplicasNoLock()

	var linkedCloneSrcSnapshotName string
	rebuildingSnapshotList, linkedCloneSrcSnapshotName, err = getRebuildingInfo(srcReplicaServiceCli, srcReplicaName)
	if err != nil {
		return nil, startUpdateRequired, nil, err
	}

	// Ask the source replica to expose the newly created snapshot if the source replica and destination replica are not on the same node.
	externalSnapshotAddress, err := srcReplicaServiceCli.ReplicaRebuildingSrcStart(srcReplicaName, dstReplicaName, dstReplicaAddress, snapshotName)
	if err != nil {
		return nil, startUpdateRequired, nil, err
	}

	// Build LinkedCloneSource for linked-clone rebuilds (nil for normal rebuilds).
	// If the src replica lost its clone identity (LinkedCloneInfo is nil / SourceSnapshotName
	// is empty), fall back to a normal rebuild - the entrypoint was already lost.
	var linkedCloneSource *spdkrpc.LinkedCloneSource
	if linkedCloneSrcReplicaName != "" && linkedCloneSrcSnapshotName != "" {
		linkedCloneSource = &spdkrpc.LinkedCloneSource{
			SnapshotName:  linkedCloneSrcSnapshotName,
			ReplicaName:   linkedCloneSrcReplicaName,
			EngineName:    linkedCloneSrcEngineName,
			EngineAddress: linkedCloneSrcEngineAddress,
		}
	}

	// The destination replica attaches the source replica exposed snapshot as the external snapshot then create a head based on it.
	dstHeadLvolAddress, err := dstReplicaServiceCli.ReplicaRebuildingDstStart(dstReplicaName, srcReplicaName, srcReplicaAddress, snapshotName, externalSnapshotAddress, rebuildingSnapshotList, linkedCloneSource)
	if err != nil {
		return nil, startUpdateRequired, nil, err
	}

	// Ensure the dst head lvol size matches the engine spec size before connecting and growing the RAID.
	if err := e.ensureRebuildingReplicaSize(dstReplicaServiceCli, dstReplicaName); err != nil {
		return nil, startUpdateRequired, nil, err
	}

	// Add rebuilding replica head bdev to the base bdev list of the RAID bdev
	dstHeadLvolBdevName, err := connectNVMfBdev(spdkClient, dstReplicaName, dstHeadLvolAddress, e.ctrlrLossTimeout, e.fastIOFailTimeoutSec, maxRetries, retryInterval)
	if err != nil {
		return nil, startUpdateRequired, nil, err
	}

	// Double-confirm the actual bdev size reported by SPDK after connecting.
	bdevList, err := spdkClient.BdevGetBdevs(dstHeadLvolBdevName, 0)
	if err != nil {
		return nil, startUpdateRequired, nil, errors.Wrapf(err, "failed to get bdev info for rebuilding replica %s head bdev %s", dstReplicaName, dstHeadLvolBdevName)
	}
	if len(bdevList) != 1 {
		return nil, startUpdateRequired, nil, fmt.Errorf("expected 1 bdev for rebuilding replica %s head bdev %s, got %d", dstReplicaName, dstHeadLvolBdevName, len(bdevList))
	}
	if err := validateReplicaBdevSize(e, dstReplicaName, &bdevList[0]); err != nil {
		return nil, startUpdateRequired, nil, errors.Wrapf(err, "rebuilding replica %s head bdev %s has wrong size, cannot add to engine %s", dstReplicaName, dstHeadLvolBdevName, e.Name)
	}

	e.log.Infof("Adding rebuilding replica %s head bdev %s to the base bdev list for engine %s", dstReplicaName, dstHeadLvolBdevName, e.Name)
	if _, err := spdkClient.BdevRaidGrowBaseBdev(e.Name, dstHeadLvolBdevName); err != nil {
		return nil, startUpdateRequired, nil, errors.Wrapf(err, "failed to adding the rebuilding replica %s head bdev %s to the base bdev list for engine %s", dstReplicaName, dstHeadLvolBdevName, e.Name)
	}

	u := newReplicaBackend(dstReplicaName, dstReplicaAddress, e.newServiceClient)
	// Dst replica is WO until the shallow copy finishes. The constructor
	// defaults to WO already, but set it here so the rebuild contract is
	// visible at the call site instead of relying on the default.
	u.SetMode(types.ModeWO)
	u.SetBdevName(dstHeadLvolBdevName)
	e.backends[dstReplicaName] = u
	startUpdateRequired = true
	return rebuildingSnapshotList, startUpdateRequired, nil, nil
}

// replicaAddAsync runs the asynchronous phase of replica add: shallow copy
// followed by cleanup or finish. It is launched as a goroutine from ReplicaAdd.
// setupErr is non-nil if the synchronous setup phase (replicaAddStart) failed.
func (e *Engine) replicaAddAsync(
	srcReplicaServiceCli, dstReplicaServiceCli *client.SPDKClient,
	srcReplicaName, srcReplicaAddress, dstReplicaName, dstReplicaAddress string,
	rebuildingSnapshotList []*api.Lvol,
	fastSync bool,
	frontendSuspendResumeWrapper replicaAddFrontendSuspendResumeWrapper,
	setupErr error,
) {
	defer func() {
		if r := recover(); r != nil {
			e.log.Errorf("Recovered panic during engine %s replica %s add: %v", e.Name, dstReplicaName, r)
		}
	}()

	// Resolve the replica adder under lock
	e.RLock()
	adder := e.replicaAdder
	e.RUnlock()

	var asyncErr error
	defer func() {
		e.replicaAddCleanupOrFinish(adder, srcReplicaServiceCli, dstReplicaServiceCli, srcReplicaName, srcReplicaAddress, dstReplicaName, dstReplicaAddress, frontendSuspendResumeWrapper, asyncErr)
	}()

	// Check for errors from the synchronous setup phase
	if setupErr != nil {
		asyncErr = fmt.Errorf("replica add setup failed: %v", setupErr)
		e.log.Errorf("Engine %s won't do shallow copy for replica %s add due to setup error: %v", e.Name, dstReplicaName, setupErr)
		return
	}

	// Shallow copy phase
	if scErr := adder.ReplicaShallowCopy(dstReplicaServiceCli, srcReplicaName, dstReplicaName, rebuildingSnapshotList, fastSync); scErr != nil {
		asyncErr = scErr
		e.log.WithError(scErr).Errorf("Engine %s failed to do the shallow copy for replica %s add", e.Name, dstReplicaName)
		return
	}
}

// replicaAddCleanupOrFinish handles the completion of the async replica add phase.
// If asyncErr is non-nil, it calls replicaAddFinish directly (no frontendSuspendResumeWrapper) for
// SPDK resource cleanup. If asyncErr is nil, it runs the finish flow via the adder
// (optionally wrapped by frontendSuspendResumeWrapper for suspend/resume).
func (e *Engine) replicaAddCleanupOrFinish(
	adder ReplicaAdder,
	srcReplicaServiceCli, dstReplicaServiceCli *client.SPDKClient,
	srcReplicaName, srcReplicaAddress, dstReplicaName, dstReplicaAddress string,
	frontendSuspendResumeWrapper replicaAddFrontendSuspendResumeWrapper,
	asyncErr error,
) {
	if asyncErr != nil {
		// Setup or shallow copy failed. The replica is already
		// marked ERR by replicaShallowCopy's defer or ReplicaAdd's
		// outer defer. Call replicaAddFinish directly (no wrapper)
		// for SPDK resource cleanup (exposed snapshot, NVMe
		// connections). The mode is already ERR, so replicaAddFinish
		// uses the same DstFinish->SrcFinish order as the success path.
		if cleanupErr := e.replicaAddFinish(srcReplicaServiceCli, dstReplicaServiceCli, srcReplicaName, srcReplicaAddress, dstReplicaName, dstReplicaAddress); cleanupErr != nil {
			e.log.WithError(cleanupErr).Errorf("Engine %s failed to clean up after replica %s add failure", e.Name, dstReplicaName)
		}
		return
	}

	// Success path: shallow copy completed, run finish.
	e.log.Infof("Starting to finish replica %s add for engine %s", dstReplicaName, e.Name)

	finishFn := func() error {
		return adder.ReplicaAddFinish(srcReplicaServiceCli, dstReplicaServiceCli, srcReplicaName, srcReplicaAddress, dstReplicaName, dstReplicaAddress)
	}

	var finishErr error
	if frontendSuspendResumeWrapper != nil {
		finishErr = func() error {
			e.replicaAddLock.Lock()
			defer e.replicaAddLock.Unlock()
			return frontendSuspendResumeWrapper(finishFn, false)
		}()
	} else {
		finishErr = finishFn()
	}
	if finishErr != nil {
		e.log.WithError(finishErr).Errorf("Engine %s failed to finish replica %s add", e.Name, dstReplicaName)

		// Mark the replica as ERR. SPDK resource cleanup is the
		// responsibility of the ReplicaAdder (mock should call
		// Real.ReplicaAddFinish before returning error) or will
		// be handled by r.Delete() when the replica is removed.
		e.Lock()
		if dstStatus := e.backends[dstReplicaName]; dstStatus != nil && dstStatus.Mode() != types.ModeERR {
			dstStatus.SetMode(types.ModeERR)
		}
		e.Unlock()
	}
}

func (e *Engine) closeReplicaAddClients(srcReplicaServiceCli, dstReplicaServiceCli *client.SPDKClient, srcReplicaName, srcReplicaAddress, dstReplicaName, dstReplicaAddress, phase string) {
	if srcReplicaServiceCli != nil {
		if errClose := srcReplicaServiceCli.Close(); errClose != nil {
			e.log.WithError(errClose).Errorf("Engine %s failed to close source replica %s client with address %s during %s", e.Name, srcReplicaName, srcReplicaAddress, phase)
		}
	}
	if dstReplicaServiceCli != nil {
		if errClose := dstReplicaServiceCli.Close(); errClose != nil {
			e.log.WithError(errClose).Errorf("Engine %s failed to close dest replica %s client with address %s during %s", e.Name, dstReplicaName, dstReplicaAddress, phase)
		}
	}
}

func (e *Engine) getSrcAndDstReplicaClients(srcReplicaName, srcReplicaAddress, dstReplicaName, dstReplicaAddress string) (srcReplicaServiceCli, dstReplicaServiceCli *client.SPDKClient, err error) {
	defer func() {
		if err != nil {
			if srcReplicaServiceCli != nil {
				if errClose := srcReplicaServiceCli.Close(); errClose != nil {
					e.log.WithError(errClose).Errorf("Failed to close source replica %s client with address %s during get get src and dst replica clients", srcReplicaName, srcReplicaAddress)
				}
			}
			if dstReplicaServiceCli != nil {
				if errClose := dstReplicaServiceCli.Close(); errClose != nil {
					e.log.WithError(errClose).Errorf("Failed to close dest replica %s client with address %s during get get src and dst replica clients", dstReplicaName, dstReplicaAddress)
				}
			}
			srcReplicaServiceCli = nil
			dstReplicaServiceCli = nil
		}
	}()

	srcReplicaServiceCli, err = e.newServiceClient(srcReplicaAddress)
	if err != nil {
		return
	}
	dstReplicaServiceCli, err = e.newServiceClient(dstReplicaAddress)
	return
}

func (e *Engine) replicaShallowCopy(dstReplicaServiceCli *client.SPDKClient, srcReplicaName, dstReplicaName string, rebuildingSnapshotList []*api.Lvol, fastSync bool) (err error) {
	updateRequired := false
	defer func() {
		if updateRequired {
			e.UpdateCh <- nil
		}
	}()

	defer func() {
		// Blindly mark the rebuilding replica as mode ERR now.
		if err != nil {
			e.Lock()
			if e.backends[dstReplicaName] != nil && e.backends[dstReplicaName].Mode() != types.ModeERR {
				e.log.WithError(err).Errorf("Engine failed to do shallow copy from src replica %s to dst replica %s, will mark the rebuilding replica mode from %v to ERR", srcReplicaName, dstReplicaName, e.backends[dstReplicaName].Mode())
				e.backends[dstReplicaName].SetMode(types.ModeERR)
				updateRequired = true
			}
			e.Unlock()
		}
	}()

	e.log.Infof("Engine is starting snapshots shallow copy from rebuilding src replica %s to rebuilding dst replica %s", srcReplicaName, dstReplicaName)

	rebuildingSnapshotMap := map[string]*api.Lvol{}
	for _, snapshotApiLvol := range rebuildingSnapshotList {
		rebuildingSnapshotMap[snapshotApiLvol.Name] = snapshotApiLvol
	}

	// Traverse the src replica snapshot tree with a DFS way and do shallow copy one by one
	timer := time.NewTimer(MaxShallowCopyWaitTime)
	defer timer.Stop()
	ticker := time.NewTicker(ShallowCopyCheckInterval)
	defer ticker.Stop()
	currentSnapshotName := ""
	for idx := 0; idx < len(rebuildingSnapshotList); idx++ {
		currentSnapshotName = rebuildingSnapshotList[idx].Name
		e.log.Infof("Engine is syncing snapshot %s from rebuilding src replica %s to rebuilding dst replica %s", currentSnapshotName, srcReplicaName, dstReplicaName)

		if err := dstReplicaServiceCli.ReplicaRebuildingDstShallowCopyStart(dstReplicaName, currentSnapshotName, fastSync); err != nil {
			return errors.Wrapf(err, "failed to start shallow copy snapshot %s", currentSnapshotName)
		}

		timer.Reset(MaxShallowCopyWaitTime)
		continuousRetryCount := 0
		for finished := false; !finished; {
			select {
			case <-timer.C:
				return errors.Errorf("Timeout engine failed to check the dst replica %s snapshot %s shallow copy status over %d times", dstReplicaName, currentSnapshotName, maxRetries)
			case <-ticker.C:
				shallowCopyStatus, err := dstReplicaServiceCli.ReplicaRebuildingDstShallowCopyCheck(dstReplicaName)
				if err != nil {
					continuousRetryCount++
					if continuousRetryCount > maxRetries {
						return errors.Wrapf(err, "Engine failed to check the dst replica %s snapshot %s shallow copy status over %d times", dstReplicaName, currentSnapshotName, maxRetries)
					}
					e.log.WithError(err).Errorf("Engine failed to check the dst replica %s snapshot %s shallow copy status, retry count %d", dstReplicaName, currentSnapshotName, continuousRetryCount)
					continue
				}
				if shallowCopyStatus.State == helpertypes.ShallowCopyStateError || shallowCopyStatus.Error != "" {
					return fmt.Errorf("rebuilding error during shallow copy for snapshot %s: %s", shallowCopyStatus.SnapshotName, shallowCopyStatus.Error)
				}

				continuousRetryCount = 0
				if shallowCopyStatus.State == helpertypes.ShallowCopyStateComplete {
					if shallowCopyStatus.Progress != 100 {
						e.log.Warnf("Shallow copy snapshot %s is %s but somehow the progress is not 100%%", shallowCopyStatus.SnapshotName, helpertypes.ShallowCopyStateComplete)
					}
					e.log.Infof("Shallow copied snapshot %s", shallowCopyStatus.SnapshotName)
					finished = true
					break // nolint: staticcheck
				}
			}
		}

		snapshotOptions := &api.SnapshotOptions{
			UserCreated: rebuildingSnapshotMap[currentSnapshotName].UserCreated,
			Timestamp:   rebuildingSnapshotMap[currentSnapshotName].SnapshotTimestamp,
		}

		if err = dstReplicaServiceCli.ReplicaRebuildingDstSnapshotCreate(dstReplicaName, currentSnapshotName, snapshotOptions); err != nil {
			return err
		}
	}

	e.log.Infof("Engine shallow copied all snapshots from rebuilding src replica %s to rebuilding dst replica %s", srcReplicaName, dstReplicaName)

	return nil
}

// replicaAddFinish tries its best to finish the replica add no matter if the dst replica is rebuilt successfully or not.
// It returns fatal errors that lead to engine unavailable only. As for the errors during replica rebuilding wrap-up, it will be logged and ignored.
//
// The function uses a 3-phase lock pattern to avoid holding the Engine lock during
// potentially slow RPC calls (ReplicaRebuildingSrcFinish, ReplicaRebuildingDstFinish):
//
//	Phase 1 (lock):   Read dst replica mode from backends
//	Phase 2 (unlock): Execute RPC calls (DstFinish -> SrcFinish) to src/dst replicas
//	Phase 3 (lock):   Update replica mode and engine state
func (e *Engine) replicaAddFinish(srcReplicaServiceCli, dstReplicaServiceCli *client.SPDKClient, srcReplicaName, srcReplicaAddress, dstReplicaName, dstReplicaAddress string) error {
	defer e.closeReplicaAddClients(srcReplicaServiceCli, dstReplicaServiceCli,
		srcReplicaName, srcReplicaAddress, dstReplicaName, dstReplicaAddress, "add replica finish")

	// Phase 1: Read replica state under lock
	e.Lock()
	dstReplicaStatus := e.backends[dstReplicaName]
	var dstMode types.Mode
	if dstReplicaStatus != nil {
		dstMode = dstReplicaStatus.Mode()
	}
	e.Unlock()

	// Phase 2: Execute RPC calls without holding the Engine lock - these may be
	// slow (e.g. bdev_nvme_detach_controller returning ETIMEDOUT) and would
	// otherwise block other Engine operations.
	e.RLock()
	phase2Hook := e.replicaAddFinishUnlockedHook
	e.RUnlock()
	if phase2Hook != nil {
		phase2Hook()
	}

	// The RPC order is always DstFinish first, then SrcFinish.
	// DstFinish calls BdevLvolSetParent (for ModeWO) to switch the dst
	// replica's snapshot chain from the external (src-exposed) snapshot
	// to the locally rebuilt chain. This parent-switch requires the
	// external snapshot bdev to still be accessible, so the src must
	// keep exposing it until DstFinish completes. For ModeERR the parent
	// switch is a no-op, but we still call DstFinish to actively clean
	// up dst-side resources (external snapshot attachment, NVMe controller).
	var dstReplicaErr error
	if dstReplicaStatus == nil {
		// Dst replica was already removed from the engine map during Phase 1->2.
		// Skip dst-side finish, but still clean up src-side resources (exposed
		// snapshot, NVMe-oF target, port) so they don't leak.
		e.log.Infof("Engine skipped finishing rebuilding dst replica %s as it was already removed, will still clean up src replica %s", dstReplicaName, srcReplicaName)
		if srcReplicaServiceCli != nil {
			if srcErr := srcReplicaServiceCli.ReplicaRebuildingSrcFinish(srcReplicaName, dstReplicaName); srcErr != nil {
				// WARNING: src replica may retain residual rebuilding state
				// (exposed snapshot, NVMe-oF target, port, dstRebuildingBdevName)
				// that will block subsequent rebuilds using this src replica.
				// Because dst replica is already removed from the engine map,
				// there is no engine-side state to mark ERR.
				// The residual state will be cleaned up when the src replica is
				// itself deleted (Replica.Delete calls doCleanupForRebuildingSrc).
				e.log.WithError(srcErr).Errorf("Engine failed to finish rebuilding src replica %s after dst replica %s was removed: src may retain residual rebuilding state (exposed snapshot, port) until src replica is deleted", srcReplicaName, dstReplicaName)
			}
		}
	} else if srcReplicaServiceCli == nil || dstReplicaServiceCli == nil {
		// The clients can be nil when replicaAddFinish is called for cleanup
		// after an early failure in ReplicaAdd (e.g. getReplicaClients or
		// getReplicaAddSrcReplica failed before clients were created).
		// Skip RPC calls; Phase 3 will still update the replica mode.
		e.log.Warnf("Engine skipping rebuilding RPC cleanup for replica %s because replica service clients are unavailable (src=%v, dst=%v)", dstReplicaName, srcReplicaServiceCli != nil, dstReplicaServiceCli != nil)
	} else {
		// Unified path: DstFinish first, then SrcFinish
		if dstErr := dstReplicaServiceCli.ReplicaRebuildingDstFinish(dstReplicaName); dstErr != nil {
			e.log.WithError(dstErr).Errorf("Engine failed to finish rebuilding dst replica %s, will update the mode from %v to ERR then continue rebuilding src replica %s finish", dstReplicaName, dstMode, srcReplicaName)
			dstReplicaErr = dstErr
		}

		// The source replica blindly stops exposing the snapshot and wipes
		// the rebuilding info. If this fails, the src replica retains residual
		// rebuilding state (exposed snapshot, NVMe-oF target, port,
		// dstRebuildingBdevName) that will be cleaned up when the src replica
		// is itself deleted (doCleanupForRebuildingSrc). This does NOT block
		// dst promotion to RW because the dst data is already correct after
		// a successful DstFinish (parent switch completed).
		if srcErr := srcReplicaServiceCli.ReplicaRebuildingSrcFinish(srcReplicaName, dstReplicaName); srcErr != nil {
			// TODO: Should we mark this healthy replica as error?
			e.log.WithError(srcErr).Errorf("Engine failed to finish rebuilding src replica %s, will ignore this error", srcReplicaName)
		}

		if dstReplicaErr == nil && dstMode == types.ModeWO {
			e.log.Infof("Engine succeeded to finish rebuilding dst replica %s, will update the mode from %v to RW", dstReplicaName, dstMode)
		}
	}

	// Phase 3: Update engine state under lock
	updateRequired := false

	e.Lock()
	defer func() {
		e.Unlock()

		if updateRequired {
			e.UpdateCh <- nil
		}
	}()

	if e.State != types.InstanceStateError {
		e.ErrorMsg = ""
	}

	// Re-read replica status - it may have been removed while we were unlocked.
	// Use the current mode (not the phase-1 snapshot dstMode) to decide the
	// state transition, so that concurrent downgrades (e.g. validateReplicaStatusMapNoLock
	// setting WO -> ERR during unlocked phase 2) are not overwritten with RW.
	dstReplicaStatus = e.backends[dstReplicaName]
	if dstReplicaStatus != nil {
		switch dstReplicaStatus.Mode() {
		case types.ModeERR:
			updateRequired = true
		case types.ModeWO:
			if dstReplicaErr != nil {
				dstReplicaStatus.SetMode(types.ModeERR)
			} else {
				dstReplicaStatus.SetMode(types.ModeRW)
			}
			updateRequired = true
		}
	}

	e.checkAndUpdateInfoFromReplicasNoLock()

	if dstReplicaErr != nil {
		e.log.Errorf("Engine failed to finish rebuilding replica %s from healthy replica %s (dstErr=%v)", dstReplicaName, srcReplicaName, dstReplicaErr)
	} else if dstReplicaStatus != nil && dstReplicaStatus.Mode() == types.ModeERR {
		// All RPCs succeeded, but the replica mode is ERR because another
		// goroutine (e.g. validateReplicaStatusMapNoLock) downgraded WO -> ERR
		// during the unlocked phase 2. Phase 3 correctly preserved that
		// concurrent downgrade instead of overwriting it with RW.
		e.log.Warnf("Engine finished rebuilding RPC cleanup for replica %s from healthy replica %s, but replica mode is ERR due to concurrent downgrade during unlocked phase", dstReplicaName, srcReplicaName)
	} else {
		e.log.Infof("Engine finished rebuilding replica %s from healthy replica %s", dstReplicaName, srcReplicaName)
	}

	return nil
}

// getReplicaAddSrcReplica picks the first RW replica from backends as the rebuild source.
func (e *Engine) getReplicaAddSrcReplica() (srcReplicaName, srcReplicaAddress string, err error) {
	for replicaName, replicaStatus := range e.backends {
		if replicaStatus.Mode() != types.ModeRW {
			continue
		}
		srcReplicaName = replicaName
		srcReplicaAddress = replicaStatus.Address()
		break
	}
	if srcReplicaName == "" || srcReplicaAddress == "" {
		return "", "", fmt.Errorf("cannot find an RW replica in engine %s during replica add", e.Name)
	}
	return srcReplicaName, srcReplicaAddress, nil
}

// checkLinkedCloneSrcReplicaMode verifies that the linked-clone src replica is
// RW in its engine before starting the rebuild.
func (e *Engine) checkLinkedCloneSrcReplicaMode(linkedCloneSrcEngineName, linkedCloneSrcEngineAddress, linkedCloneSrcReplicaName string) error {
	cli, err := GetServiceClient(linkedCloneSrcEngineAddress)
	if err != nil {
		return errors.Wrapf(err, "failed to get service client for linked clone src engine %s at %s", linkedCloneSrcEngineName, linkedCloneSrcEngineAddress)
	}
	defer func() {
		if errClose := cli.Close(); errClose != nil {
			e.log.WithError(errClose).Warnf("Failed to close linked clone src engine %s client during pre-check", linkedCloneSrcEngineName)
		}
	}()

	srcEngine, err := cli.EngineGet(linkedCloneSrcEngineName)
	if err != nil {
		return errors.Wrapf(err, "failed to get linked clone src engine %s for replica mode pre-check", linkedCloneSrcEngineName)
	}
	if srcEngine.State != types.InstanceStateRunning {
		return fmt.Errorf("linked clone src engine %s is not running (state %v) at replica add start", linkedCloneSrcEngineName, srcEngine.State)
	}
	if srcEngine.ReplicaModeMap[linkedCloneSrcReplicaName] != types.ModeRW {
		return fmt.Errorf("linked clone src replica %s is not in RW mode (mode %v) at replica add start", linkedCloneSrcReplicaName, srcEngine.ReplicaModeMap[linkedCloneSrcReplicaName])
	}
	return nil
}

// getRebuildingInfo fetches the snapshot tree from the src replica and returns
// the ordered list of snapshots that need to be shallow-copied to the dst
// replica, along with the clone entrypoint snapshot name (non-empty only for
// linked-clone replicas). It finds the ancestor snapshot (empty parent or
// backing image parent) and traverses the tree via DFS to produce the copy order.
func getRebuildingInfo(srcReplicaServiceCli *client.SPDKClient, srcReplicaName string) (rebuildingSnapshotList []*api.Lvol, linkedCloneSrcSnapshotName string, err error) {
	rpcSrcReplica, err := srcReplicaServiceCli.ReplicaGet(srcReplicaName)
	if err != nil {
		return []*api.Lvol{}, "", err
	}
	ancestorSnapshotName, latestSnapshotName := "", ""
	for snapshotName, snapApiLvol := range rpcSrcReplica.Snapshots {
		// The root/ancestor snapshot is the one whose parent is not in this replica's snapshot map.
		// Parent is empty for normal replicas; for replicas with a backing image or linked-clone
		// entrypoint, the parent name is not a valid snapshot key in rpcSrcReplica.Snapshots.
		if snapApiLvol.Parent == "" || rpcSrcReplica.Snapshots[snapApiLvol.Parent] == nil {
			ancestorSnapshotName = snapshotName
		}
		if snapApiLvol.Children[types.VolumeHead] {
			latestSnapshotName = snapshotName
		}
	}
	if ancestorSnapshotName == "" || latestSnapshotName == "" {
		return []*api.Lvol{}, "", fmt.Errorf("cannot find the ancestor snapshot %s or latest snapshot %s from RW replica %s snapshot map during rebuilding snapshot list retrieval", ancestorSnapshotName, latestSnapshotName, srcReplicaName)
	}

	// For linked-clone replicas, extract the source snapshot name
	// so it can be passed explicitly to the DST replica at rebuild start.
	if rpcSrcReplica.LinkedCloneInfo != nil {
		if rpcSrcReplica.LinkedCloneInfo.SourceSnapshotName == "" {
			return []*api.Lvol{}, "", fmt.Errorf("linked clone replica %s has LinkedCloneInfo but source snapshot name is empty", srcReplicaName)
		}
		linkedCloneSrcSnapshotName = rpcSrcReplica.LinkedCloneInfo.SourceSnapshotName
	}

	return retrieveRebuildingSnapshotList(rpcSrcReplica, ancestorSnapshotName, []*api.Lvol{}), linkedCloneSrcSnapshotName, nil
}

// retrieveRebuildingSnapshotList recursively traverses the replica snapshot tree with a DFS way
func retrieveRebuildingSnapshotList(rpcSrcReplica *api.Replica, currentSnapshotName string, rebuildingSnapshotList []*api.Lvol) []*api.Lvol {
	if currentSnapshotName == "" || currentSnapshotName == types.VolumeHead {
		return rebuildingSnapshotList
	}
	rebuildingSnapshotList = append(rebuildingSnapshotList, rpcSrcReplica.Snapshots[currentSnapshotName])
	for childSnapshotName := range rpcSrcReplica.Snapshots[currentSnapshotName].Children {
		rebuildingSnapshotList = retrieveRebuildingSnapshotList(rpcSrcReplica, childSnapshotName, rebuildingSnapshotList)
	}
	return rebuildingSnapshotList
}

func (e *Engine) ReplicaDelete(spdkClient *spdkclient.Client, replicaName, replicaAddress string) (err error) {
	e.log.Infof("Deleting replica %s with address %s from engine", replicaName, replicaAddress)

	e.Lock()
	defer e.Unlock()

	if replicaName == "" {
		for rName, rStatus := range e.backends {
			if rStatus.Address() == replicaAddress {
				replicaName = rName
				break
			}
		}
	}
	if replicaName == "" {
		return fmt.Errorf("cannot find replica name with address %s for engine %s replica delete", replicaAddress, e.Name)
	}
	replicaStatus := e.backends[replicaName]
	if replicaStatus == nil {
		return fmt.Errorf("cannot find replica %s from the replica status map for engine %s replica delete", replicaName, e.Name)
	}
	if replicaAddress != "" && replicaStatus.Address() != replicaAddress {
		return fmt.Errorf("replica %s recorded address %s does not match the input address %s for engine %s replica delete", replicaName, replicaStatus.Address(), replicaAddress, e.Name)
	}

	e.log.Infof("Removing base bdev %v from engine", replicaStatus.BdevName())
	if _, err := spdkClient.BdevRaidRemoveBaseBdev(replicaStatus.BdevName()); err != nil && !jsonrpc.IsJSONRPCRespErrorNoSuchDevice(err) {
		return errors.Wrapf(err, "failed to remove base bdev %s for deleting replica %s", replicaStatus.BdevName(), replicaName)
	}

	controllerName := helperutil.GetNvmeControllerNameFromNamespaceName(replicaStatus.BdevName())
	// Fallback to use replica name. Make sure there won't be a leftover controller even if somehow `replicaStatus.BdevName()` has no record
	if controllerName == "" {
		e.log.Infof("No NVMf controller found for replica %s, so fallback to use replica name %s", replicaName, replicaName)
		controllerName = replicaName
	}
	// Detaching the corresponding NVMf controller to remote replica
	e.log.Infof("Detaching the corresponding NVMf controller %v during remote replica %s delete", controllerName, replicaName)
	if _, err := spdkClient.BdevNvmeDetachController(controllerName); err != nil && !jsonrpc.IsJSONRPCRespErrorNoSuchDevice(err) {
		return errors.Wrapf(err, "failed to detach controller %s for deleting replica %s", controllerName, replicaName)
	}

	delete(e.backends, replicaName)

	e.log.UpdateLoggerWithWarnOnFailure(logrus.Fields{
		"replicaStatusMap": e.backends,
	}, "Failed to update logger with replica status map during engine creation")

	return nil
}

type SnapshotOperationType string

const (
	SnapshotOperationCreate = SnapshotOperationType("snapshot-create")
	SnapshotOperationDelete = SnapshotOperationType("snapshot-delete")
	SnapshotOperationRevert = SnapshotOperationType("snapshot-revert")
	SnapshotOperationPurge  = SnapshotOperationType("snapshot-purge")
	SnapshotOperationHash   = SnapshotOperationType("snapshot-hash")
)

// SnapshotCreate creates a snapshot. engineFrontendName is the engine frontend
// requesting the snapshot, which has suspended itself. For a shared block
// engine, the engine frontends on the other hosts are suspended as well.
func (e *Engine) SnapshotCreate(ctx context.Context, spdkClient *spdkclient.Client, inputSnapshotName, engineFrontendName string) (snapshotName string, err error) {
	e.log.Infof("Creating snapshot %s", inputSnapshotName)

	opts := &api.SnapshotOptions{
		UserCreated: true,
		Timestamp:   util.Now(),
	}

	if !e.SharedBlock {
		return e.snapshotOperation(spdkClient, inputSnapshotName, SnapshotOperationCreate, opts)
	}

	err = e.withSharedBlockFrontendsSuspended(ctx, spdkClient, engineFrontendName, false, false, func() (opErr error) {
		snapshotName, opErr = e.snapshotOperation(spdkClient, inputSnapshotName, SnapshotOperationCreate, opts)
		return opErr
	})
	return snapshotName, err
}

func (e *Engine) SnapshotDelete(spdkClient *spdkclient.Client, snapshotName string) (err error) {
	e.log.Infof("Deleting snapshot %s", snapshotName)

	_, err = e.snapshotOperation(spdkClient, snapshotName, SnapshotOperationDelete, nil)
	return err
}

func (e *Engine) SnapshotRevert(spdkClient *spdkclient.Client, snapshotName string) (err error) {
	e.log.Infof("Reverting snapshot %s", snapshotName)

	_, err = e.snapshotOperation(spdkClient, snapshotName, SnapshotOperationRevert, nil)
	return err
}

func (e *Engine) SnapshotPurge(spdkClient *spdkclient.Client) (err error) {
	e.log.Infof("Purging snapshots")

	_, err = e.snapshotOperation(spdkClient, "", SnapshotOperationPurge, nil)
	return err
}

func (e *Engine) SnapshotHash(spdkClient *spdkclient.Client, snapshotName string, rehash bool) (err error) {
	e.log.Infof("Hashing snapshot %s, rehash %v", snapshotName, rehash)

	_, err = e.snapshotOperation(spdkClient, snapshotName, SnapshotOperationHash, rehash)
	return err
}

func (e *Engine) snapshotOperation(spdkClient *spdkclient.Client, inputSnapshotName string, snapshotOp SnapshotOperationType, opts any) (snapshotName string, err error) {
	updateRequired := false

	e.Lock()
	defer func() {
		e.Unlock()

		if updateRequired {
			e.UpdateCh <- nil
		}
	}()

	// Syncing with the SPDK TGT server only when the engine is running.
	if e.State != types.InstanceStateRunning {
		return "", fmt.Errorf("invalid state %v for engine %s snapshot %s operation", e.State, e.Name, inputSnapshotName)
	}

	if snapshotName, err = e.snapshotOperationPreCheckWithoutLock(inputSnapshotName, snapshotOp); err != nil {
		return "", err
	}

	var engineErr, replicasErr error
	defer func() {
		if engineErr != nil {
			if e.State != types.InstanceStateError {
				e.State = types.InstanceStateError
				updateRequired = true
			}
			e.ErrorMsg = engineErr.Error()
		} else {
			if e.State != types.InstanceStateError {
				e.ErrorMsg = ""
			}
		}
	}()

	updateRequired, replicasErr, engineErr = e.snapshotOperationWithoutLock(spdkClient, snapshotName, snapshotOp, opts)
	if replicasErr != nil {
		return "", replicasErr
	}
	if engineErr != nil {
		return "", engineErr
	}

	e.checkAndUpdateInfoFromReplicasNoLock()

	e.log.Infof("Engine finished snapshot operation %s name %s", snapshotOp, snapshotName)

	return snapshotName, nil
}

func (e *Engine) getReplicaClients() (replicaClients map[string]*client.SPDKClient, err error) {
	replicaClients = map[string]*client.SPDKClient{}
	for replicaName, replicaStatus := range e.backends {
		if !isBackendDispatchable(replicaStatus) {
			continue
		}
		c, err := e.newServiceClient(replicaStatus.Address())
		if err != nil {
			e.closeReplicaClients(replicaClients)
			return nil, err
		}
		replicaClients[replicaName] = c
	}

	return replicaClients, nil
}

func (e *Engine) closeReplicaClients(replicaClients map[string]*client.SPDKClient) {
	for replicaName := range replicaClients {
		if replicaClients[replicaName] != nil {
			if errClose := replicaClients[replicaName].Close(); errClose != nil {
				e.log.WithError(errClose).Errorf("Failed to close replica %s client", replicaName)
			}
		}
	}
}

func (e *Engine) snapshotOperationPreCheckWithoutLock(snapshotName string, snapshotOp SnapshotOperationType) (string, error) {
	if e.isCloning {
		return "", fmt.Errorf("cannot perform snapshot operation %v while engine %s linked-clone is in progress", snapshotOp, e.Name)
	}

	if snapshotOp == SnapshotOperationCreate && snapshotName == "" {
		snapshotName = util.UUID()[:8]
	}

	if snapshotOp == SnapshotOperationCreate && e.SnapshotMaxCount > 0 && int32(len(e.SnapshotMap)) >= e.SnapshotMaxCount {
		return "", fmt.Errorf("snapshot count %d is equal or larger than snapshotMaxCount %d", len(e.SnapshotMap), e.SnapshotMaxCount)
	}

	if snapshotOp == SnapshotOperationDelete {
		if snapshotName == "" {
			return "", fmt.Errorf("empty snapshot name for engine %s snapshot deletion", e.Name)
		}
		// Refresh snapshot topology before validation to avoid stale SnapshotMap checks.
		e.checkAndUpdateInfoFromReplicasNoLock()
		if e.SnapshotMap[snapshotName] == nil {
			return "", fmt.Errorf("engine %s does not contain snapshot %s during snapshot deletion", e.Name, snapshotName)
		}
		if len(e.SnapshotMap[snapshotName].Children) > 1 {
			return "", fmt.Errorf("engine %s cannot delete snapshot %s since it contains multiple children %+v", e.Name, snapshotName, e.SnapshotMap[snapshotName].Children)
		}
		// Guard: if any replica has an active clone entrypoint for this snapshot, the snapshot
		// is the base of a linked-clone volume and must not be deleted. We check this at the
		// engine level (before dispatching to replicas) so that a healthy replica is never
		// incorrectly marked ERR just because it refused a guarded deletion.
		replicaClients, err := e.getReplicaClients()
		if err != nil {
			return "", err
		}
		defer e.closeReplicaClients(replicaClients)
		for replicaName, replicaClient := range replicaClients {
			r, err := replicaClient.ReplicaGet(replicaName)
			if err != nil {
				return "", errors.Wrapf(err, "cannot verify clone-entrypoint guard for replica %s during snapshot %s deletion pre-check", replicaName, snapshotName)
			}
			if _, hasEP := r.CloneSnapshotUsage[snapshotName]; hasEP {
				return "", fmt.Errorf("cannot delete snapshot %s: replica %s has an active linked-clone entrypoint for this snapshot; delete the linked-clone volume first",
					snapshotName, replicaName)
			}
		}
	}

	for replicaName, replicaStatus := range e.backends {
		if !isBackendDispatchable(replicaStatus) {
			continue
		}
		switch snapshotOp {
		case SnapshotOperationCreate:
		case SnapshotOperationDelete:
			if replicaStatus.Mode() == types.ModeWO {
				return "", fmt.Errorf("engine %s contains WO replica %s during snapshot %s delete", e.Name, replicaName, snapshotName)
			}
		case SnapshotOperationRevert:
			if snapshotName == "" {
				return "", fmt.Errorf("empty snapshot name for engine %s snapshot deletion", e.Name)
			}
			if e.Frontend != types.FrontendEmpty {
				return "", fmt.Errorf("invalid frontend %v for engine %s snapshot %s revert", e.Frontend, e.Name, snapshotName)
			}
			if replicaStatus.Mode() == types.ModeWO {
				return "", fmt.Errorf("engine %s contains WO replica %s during snapshot %s revert", e.Name, replicaName, snapshotName)
			}
			view, err := replicaStatus.Get()
			if err != nil {
				return "", err
			}
			if view.Snapshots[snapshotName] == nil {
				return "", fmt.Errorf("replica %s does not contain the reverting snapshot %s", replicaName, snapshotName)
			}
		case SnapshotOperationPurge:
			if replicaStatus.Mode() == types.ModeWO {
				return "", fmt.Errorf("engine %s contains WO replica %s during snapshot purge", e.Name, replicaName)
			}
			// TODO: Do we need to verify that all replicas hold the same system snapshot list?
		case SnapshotOperationHash:
			if replicaStatus.Mode() == types.ModeWO {
				return "", fmt.Errorf("engine %s contains WO replica %s during snapshot hash", e.Name, replicaName)
			}
			// TODO: Do we need to verify that all replicas hold the same system snapshot list?
		default:
			return "", fmt.Errorf("unknown replica snapshot operation %s", snapshotOp)
		}
	}

	return snapshotName, nil
}

func (e *Engine) snapshotOperationWithoutLock(spdkClient *spdkclient.Client, snapshotName string, snapshotOp SnapshotOperationType, opts any) (updated bool, replicasErr error, engineErr error) {
	if snapshotOp == SnapshotOperationRevert {
		if _, err := spdkClient.BdevRaidDelete(e.Name); err != nil && !jsonrpc.IsJSONRPCRespErrorNoSuchDevice(err) {
			e.log.WithError(err).Errorf("Failed to delete RAID after snapshot %s revert", snapshotName)
			return false, err, err
		}
	}

	replicaErrorList := []error{}
	for replicaName, replicaStatus := range e.backends {
		if !isBackendDispatchable(replicaStatus) {
			continue
		}
		if err := e.replicaSnapshotOperation(spdkClient, replicaStatus, replicaName, snapshotName, snapshotOp, opts); err != nil && replicaStatus.Mode() != types.ModeERR {
			replicaErrorList = append(replicaErrorList, err)
			if snapshotOp != SnapshotOperationHash {
				e.log.WithError(err).Errorf("Engine failed to issue operation %s for replica %s snapshot %s, will mark the replica mode from %v to ERR", snapshotOp, replicaName, snapshotName, replicaStatus.Mode())
				replicaStatus.SetMode(types.ModeERR)
				updated = true
			}
		}
	}
	replicasErr = util.CombineErrors(replicaErrorList...)

	if snapshotOp == SnapshotOperationRevert {
		replicaBdevList := []string{}
		for _, replicaStatus := range e.backends {
			if replicaStatus.Mode() != types.ModeRW {
				continue
			}
			if replicaStatus.BdevName() == "" {
				continue
			}
			replicaBdevList = append(replicaBdevList, replicaStatus.BdevName())
		}

		engineErr = retrygo.New(
			retrygo.Attempts(uint(maxRetries)),
			retrygo.Delay(retryInterval),
			retrygo.LastErrorOnly(true),
		).Do(
			func() error {
				return e.createRaidBdevNoLock(spdkClient, replicaBdevList, e.getRaidBdevCreateUUID())
			},
		)
	}

	return updated, replicasErr, engineErr
}

// raidBdevCreateOptionsNoLock returns the bdev_raid_create options for the RAID bdev of the
// engine. A RAID1-layout engine creates it with DisableAutoResize, so the RAID bdev grows only
// when Expand asks for it with bdev_raid_resize. An EC-layout engine, inferred from the
// backend types as isShardedEngine does, keeps the automatic resize that
// ExpandViaBackendReset relies on.
func (e *Engine) raidBdevCreateOptionsNoLock() spdktypes.BdevRaidCreateOptions {
	for _, u := range e.backends {
		if _, ok := u.(*shardGroupBackend); ok {
			return spdktypes.BdevRaidCreateOptions{}
		}
	}
	return spdktypes.BdevRaidCreateOptions{DisableAutoResize: true}
}

// createRaidBdevNoLock creates the RAID1 bdev of the engine on baseBdevs with the options of
// its layout. SPDK applies the options before it adds the base bdevs, so no base bdev resize
// event can grow the RAID bdev of a RAID1-layout engine on its own. Every RAID bdev creation
// of an engine must go through this function.
func (e *Engine) createRaidBdevNoLock(spdkClient *spdkclient.Client, baseBdevs []string, uuid string) error {
	_, err := engineBdevRaidCreate(spdkClient, e.Name, baseBdevs, uuid, e.raidBdevCreateOptionsNoLock())
	return err
}

// replicaSnapshotOperation forwards a single per-backend snapshot RPC
// through the Backend interface. replicaBackend dispatches to
// ReplicaSnapshot*; shardGroupBackend dispatches to ShardGroupSnapshot*.
// SnapshotHash returns Unimplemented for EC volumes (initial release).
//
// The Revert case still drives bdev-layer disconnect/reconnect via
// spdkClient - that's local to the engine process and is not on the
// Backend interface. The cross-process lvol-side body (head delete +
// clone + namespace swap) executes inside the backend process via
// replicaStatus.SnapshotRevert.
func (e *Engine) replicaSnapshotOperation(spdkClient *spdkclient.Client, replicaStatus Backend, replicaName, snapshotName string, snapshotOp SnapshotOperationType, opts any) error {
	switch snapshotOp {
	case SnapshotOperationCreate:
		// TODO: execute `sync` for the NVMe initiator before snapshot start
		optsPtr, ok := opts.(*api.SnapshotOptions)
		if !ok {
			return fmt.Errorf("invalid opts types %+v for snapshot create operation", opts)
		}
		return replicaStatus.SnapshotCreate(snapshotName, optsPtr)
	case SnapshotOperationDelete:
		return replicaStatus.SnapshotDelete(snapshotName)
	case SnapshotOperationRevert:
		if err := disconnectNVMfBdev(spdkClient, replicaStatus.BdevName(), disconnectMaxRetries, disconnectRetryInterval); err != nil {
			return err
		}
		replicaStatus.SetBdevName("")
		// If the below step failed, the replica will be marked as ERR during ValidateAndUpdate.
		if err := replicaStatus.SnapshotRevert(snapshotName); err != nil {
			return err
		}
		bdevName, err := connectNVMfBdev(spdkClient, replicaName, replicaStatus.Address(), e.ctrlrLossTimeout, e.fastIOFailTimeoutSec, maxRetries, retryInterval)
		if err != nil {
			return err
		}
		if bdevName != "" {
			replicaStatus.SetBdevName(bdevName)
		}
	case SnapshotOperationPurge:
		return replicaStatus.SnapshotPurge()
	case SnapshotOperationHash:
		rehash, ok := opts.(bool)
		if !ok {
			return fmt.Errorf("rehash should be a boolean value for snapshot hash operation")
		}
		if err := replicaStatus.SnapshotHash(snapshotName, rehash); err != nil {
			return err
		}
	default:
		return fmt.Errorf("unknown replica snapshot operation %s", snapshotOp)
	}

	return nil
}

func (e *Engine) SnapshotHashStatus(snapshotName string) (*spdkrpc.EngineSnapshotHashStatusResponse, error) {
	resp := &spdkrpc.EngineSnapshotHashStatusResponse{
		Status: map[string]*spdkrpc.ReplicaSnapshotHashStatusResponse{},
	}

	e.Lock()
	defer e.Unlock()

	for replicaName, replicaStatus := range e.backends {
		if replicaStatus.Mode() != types.ModeRW {
			continue
		}

		replicaSnapshotHashStatusResponse, err := e.getReplicaSnapshotHashStatus(replicaName, replicaStatus.Address(), snapshotName)
		if err != nil {
			return nil, err
		}
		resp.Status[replicaStatus.Address()] = replicaSnapshotHashStatusResponse
	}

	return resp, nil
}

type replicaCandidate struct {
	ip      string
	lvsUUID string
	address string
}

func (e *Engine) SnapshotClone(snapshotName, srcEngineName, srcEngineAddress string, cloneMode spdkrpc.CloneMode, dstReplicaSrcReplicaPairMap map[string]string) (err error) {
	e.Lock()
	defer func() {
		e.Unlock()

		if err != nil {
			err = errors.Wrap(err, "failed to do SnapshotClone")
		}

		select {
		case e.UpdateCh <- nil:
		default:
		}
	}()

	e.log.Infof("Engine is starting cloning snapshot %s (cloneMode=%v)", snapshotName, cloneMode)

	if cloneMode != spdkrpc.CloneMode_CLONE_MODE_LINKED_CLONE {
		// Deep-copy clone requires exactly 1 replica to avoid data inconsistency.
		if len(e.backends) != 1 {
			return fmt.Errorf("destination engine must only have 1 replica when doing deep-copy snapshot clone. Current replica count is %v", len(e.backends))
		}
	}

	srcEngineServiceCli, err := e.newServiceClient(srcEngineAddress)
	if err != nil {
		return err
	}
	defer func() {
		if errClose := srcEngineServiceCli.Close(); errClose != nil {
			e.log.WithError(errClose).Errorf("Engine %v failed to close src engine %v client with address %v"+
				" during snapshot clone", e.Name, srcEngineName, srcEngineAddress)
		}
	}()

	srcEngine, err := srcEngineServiceCli.EngineGet(srcEngineName)
	if err != nil {
		return err
	}
	if srcEngine.State != types.InstanceStateRunning {
		return fmt.Errorf("engine %s cannot start snapshot %s clone with mode %s since its src engine %s is not running", e.Name, snapshotName, cloneMode, srcEngineName)
	}

	srcReplicas, err := srcEngineServiceCli.EngineReplicaList(srcEngineName)
	if err != nil {
		return err
	}

	srcReplicaCandidates := map[string]replicaCandidate{}
	for rName, mode := range srcEngine.ReplicaModeMap {
		if mode != types.ModeRW {
			e.log.Debugf("Src replica %s excluded from candidates: mode=%v (not RW)", rName, mode)
			continue
		}
		rAddr, ok := srcEngine.ReplicaAddressMap[rName]
		if !ok {
			e.log.Debugf("Src replica %s excluded from candidates: not in ReplicaAddressMap", rName)
			continue
		}
		r, ok := srcReplicas[rName]
		if !ok {
			e.log.Debugf("Src replica %s excluded from candidates: not in EngineReplicaList result", rName)
			continue
		}
		srcReplicaCandidates[rName] = replicaCandidate{ip: r.IP, lvsUUID: r.LvsUUID, address: rAddr}
	}
	e.log.Infof("Built srcReplicaCandidates with %d entries from src engine %s (mode map has %d, replica list has %d)",
		len(srcReplicaCandidates), srcEngineName, len(srcEngine.ReplicaModeMap), len(srcReplicas))

	if cloneMode == spdkrpc.CloneMode_CLONE_MODE_LINKED_CLONE {
		if len(dstReplicaSrcReplicaPairMap) == 0 {
			return fmt.Errorf("linked-clone snapshot clone requires a non-empty dst->src replica name map from the manager")
		}
		e.log.Infof("Linked-clone: dstReplicaSrcReplicaPairMap has %d entries, engine backends has %d entries",
			len(dstReplicaSrcReplicaPairMap), len(e.backends))
		// New path: manager provided an explicit dst->src replica name map (proxy API >= 7).
		return e.snapshotCloneLinkedN(snapshotName, dstReplicaSrcReplicaPairMap, srcReplicaCandidates)
	}

	// Deep-copy: single-replica path.
	dstReplicaName, dstReplicaAddr := "", ""
	for rName, rStatus := range e.backends {
		if rStatus.Mode() != types.ModeRW {
			continue
		}
		dstReplicaName = rName
		dstReplicaAddr = rStatus.Address()
		break
	}

	if dstReplicaName == "" || dstReplicaAddr == "" {
		return fmt.Errorf("cannot find a RW destination replica")
	}

	e.log.Infof("Selecting replica %v with address %v as dst replica for cloning", dstReplicaName, dstReplicaAddr)

	dstReplicaServiceCli, err := e.newServiceClient(dstReplicaAddr)
	if err != nil {
		return err
	}
	defer func() {
		if errClose := dstReplicaServiceCli.Close(); errClose != nil {
			e.log.WithError(errClose).Errorf("Engine %v failed to close dst replica %v client with address %v",
				e.Name, dstReplicaName, dstReplicaAddr)
		}
	}()

	dstReplica, err := dstReplicaServiceCli.ReplicaGet(dstReplicaName)
	if err != nil {
		return err
	}

	srcReplicaName := ""
	srcReplicaAddress := ""
	for rName, cand := range srcReplicaCandidates {
		if cand.ip == dstReplica.IP && cand.lvsUUID == dstReplica.LvsUUID {
			srcReplicaName = rName
			srcReplicaAddress = cand.address
			break
		}
	}

	if srcReplicaName == "" || srcReplicaAddress == "" {
		for rName, cand := range srcReplicaCandidates {
			srcReplicaName = rName
			srcReplicaAddress = cand.address
			break
		}
	}

	if srcReplicaName == "" || srcReplicaAddress == "" {
		return fmt.Errorf("cannot find the src replica for cloning")
	}

	return dstReplicaServiceCli.ReplicaSnapshotCloneDstStart(dstReplicaName, snapshotName, srcReplicaName, srcReplicaAddress, cloneMode)
}

// snapshotCloneLinkedN performs SnapshotCloneDstStart on ALL RW dst replicas simultaneously
// (linked-clone mode only). It uses the explicit dst->src replica name map provided by the
// manager (which already ran the scheduler) instead of auto-detecting by IP+lvsUUID co-location.
// Must be called with the engine lock held.
func (e *Engine) snapshotCloneLinkedN(snapshotName string, dstReplicaSrcReplicaPairMap map[string]string, srcReplicaCandidates map[string]replicaCandidate) error {
	type dstEntry struct {
		name           string
		address        string
		srcReplicaName string
		srcReplicaAddr string
	}

	var dstEntries []dstEntry
	for rName, rStatus := range e.backends {
		if dstReplicaSrcReplicaPairMap[rName] == "" {
			rStatus.SetMode(types.ModeERR)
			e.log.Warnf("Dst replica %s is not included in the dst-src replica pair map for linked-clone, marking it ERR", rName)
		}
	}
	for dstName, srcName := range dstReplicaSrcReplicaPairMap {
		dstStatus, ok := e.backends[dstName]
		if !ok || dstStatus == nil {
			e.log.Warnf("Dst replica %s not found in engine backends map, skipping", dstName)
			continue
		}
		if dstStatus.Mode() != types.ModeRW {
			dstStatus.SetMode(types.ModeERR)
			e.log.Warnf("Dst replica %s is not RW (mode=%v), marking it ERR for linked-clone", dstName, dstStatus.Mode())
			continue
		}

		srcCand, ok := srcReplicaCandidates[srcName]
		if !ok {
			e.log.Warnf("Src replica %s not found in src engine replica list for dst replica %s, will record clone error via empty src address", srcName, dstName)
		}

		entry := dstEntry{
			name:           dstName,
			address:        dstStatus.Address(),
			srcReplicaName: srcName,
		}
		if ok {
			entry.srcReplicaAddr = srcCand.address
		}
		dstEntries = append(dstEntries, entry)
	}

	if len(dstEntries) == 0 {
		return fmt.Errorf("no valid dst-src replica pairs found for linked-clone")
	}

	e.log.Infof("Starting linked-clone on %d replicas simultaneously for snapshot %s", len(dstEntries), snapshotName)
	for _, entry := range dstEntries {
		e.log.Infof("  dst replica %s (addr %s) <- src replica %s (addr %s)", entry.name, entry.address, entry.srcReplicaName, entry.srcReplicaAddr)
	}

	e.isCloning = true
	defer func() { e.isCloning = false }()

	var wg sync.WaitGroup
	var mu sync.Mutex
	cloneErrs := make(map[string]error, len(dstEntries))

	for _, entry := range dstEntries {
		wg.Add(1)
		go func(dst dstEntry) {
			defer wg.Done()
			cli, err := GetServiceClient(dst.address)
			if err != nil {
				mu.Lock()
				cloneErrs[dst.name] = errors.Wrapf(err, "failed to get client for dst replica %s", dst.name)
				mu.Unlock()
				return
			}
			defer func() {
				if errClose := cli.Close(); errClose != nil {
					e.log.WithError(errClose).Warnf("Failed to close client for dst replica %s", dst.name)
				}
			}()

			if err := cli.ReplicaSnapshotCloneDstStart(dst.name, snapshotName, dst.srcReplicaName, dst.srcReplicaAddr, spdkrpc.CloneMode_CLONE_MODE_LINKED_CLONE); err != nil {
				mu.Lock()
				cloneErrs[dst.name] = errors.Wrapf(err, "dst replica %s: SnapshotCloneDstStart failed", dst.name)
				mu.Unlock()
			}
		}(entry)
	}
	wg.Wait()

	// Mark failed replicas as ERR so the manager can schedule rebuilds for them.
	var errList []error
	for replicaName, cloneErr := range cloneErrs {
		if rStatus, ok := e.backends[replicaName]; ok && rStatus != nil {
			rStatus.SetMode(types.ModeERR)
		}
		e.log.WithError(cloneErr).Errorf("Dst replica %s failed during N-replica linked-clone", replicaName)
		errList = append(errList, cloneErr)
	}

	if len(cloneErrs) == len(dstEntries) {
		// All replicas failed - return a combined error.
		return util.CombineErrors(errList...)
	}

	if len(cloneErrs) > 0 {
		e.log.Warnf("%d/%d dst replicas failed during linked-clone and have been marked ERR for later rebuild",
			len(cloneErrs), len(dstEntries))
	}
	return nil
}

func (e *Engine) getReplicaSnapshotHashStatus(replicaName, replicaAddress, snapshotName string) (*spdkrpc.ReplicaSnapshotHashStatusResponse, error) {
	replicaServiceCli, err := e.newServiceClient(replicaAddress)
	if err != nil {
		return nil, err
	}
	defer func() {
		if errClose := replicaServiceCli.Close(); errClose != nil {
			e.log.WithError(errClose).Errorf("Failed to close replica client with address %s during get hash status", replicaAddress)
		}
	}()

	return replicaServiceCli.ReplicaSnapshotHashStatus(replicaName, snapshotName)
}

func (e *Engine) ReplicaList(spdkClient *spdkclient.Client) (ret map[string]*api.Replica, err error) {
	e.Lock()
	defer e.Unlock()

	replicas := map[string]*api.Replica{}

	for name, replicaStatus := range e.backends {
		replicaServiceCli, err := e.newServiceClient(replicaStatus.Address())
		if err != nil {
			e.log.WithError(err).Errorf("Failed to get service client for replica %s with address %s during list replicas", name, replicaStatus.Address())
			continue
		}

		func() {
			defer func() {
				if errClose := replicaServiceCli.Close(); errClose != nil {
					e.log.WithError(errClose).Errorf("Failed to close replica %s client with address %s during list replicas", name, replicaStatus.Address())
				}
			}()

			replica, err := replicaServiceCli.ReplicaGet(name)
			if err != nil {
				e.log.WithError(err).Errorf("Failed to get replica %s with address %s", name, replicaStatus.Address())
				return
			}

			replicas[name] = replica
		}()
	}

	return replicas, nil
}

func (e *Engine) SetErrorState() {
	needUpdate := false

	e.Lock()
	defer func() {
		e.Unlock()

		if needUpdate {
			e.UpdateCh <- nil
		}
	}()

	if e.State != types.InstanceStateStopped && e.State != types.InstanceStateError {
		e.State = types.InstanceStateError
		needUpdate = true
	}
}

func (e *Engine) BackupCreate(backupName, volumeName, engineName, snapshotName, backingImageName, backingImageChecksum string,
	labels []string, backupTarget string, credential map[string]string, concurrentLimit int32, compressionMethod, storageClassName string, size uint64) (*BackupCreateInfo, error) {
	e.log.Infof("Creating backup %s", backupName)

	e.Lock()
	defer func() {
		e.Unlock()
		e.UpdateCh <- nil
	}()

	replicaName, replicaAddress := "", ""
	for name, replicaStatus := range e.backends {
		if replicaStatus.Mode() != types.ModeRW {
			continue
		}
		replicaName = name
		replicaAddress = replicaStatus.Address()
		break
	}

	e.log.Infof("Creating backup %s for volume %s on replica %s address %s", backupName, volumeName, replicaName, replicaAddress)

	replicaServiceCli, err := e.newServiceClient(replicaAddress)
	if err != nil {
		return nil, grpcstatus.Errorf(grpccodes.Internal, "%v", err)
	}
	defer func() {
		if errClose := replicaServiceCli.Close(); errClose != nil {
			e.log.WithError(errClose).Errorf("Failed to close replica %s client with address %s during create backup", replicaName, replicaAddress)
		}
	}()

	// NOTE: labels are forwarded to the replica opaquely on purpose. Well-known
	// backup parameters are smuggled into this slice under a reserved
	// DNS-qualified prefix by the entry-side client wrapper
	// (client.EngineBackupCreate via types.EncodeBackupParametersIntoLabels)
	// and extracted again on the replica-side server
	// (server_replica.ReplicaBackupCreate via types.ExtractBackupParametersFromLabels).
	// Do not filter, deduplicate, or normalize labels here or those reserved
	// entries will silently disappear and callers' intent (e.g. forcing a full
	// backup) will be lost.
	recv, err := replicaServiceCli.ReplicaBackupCreate(&client.BackupCreateRequest{
		BackupName:           backupName,
		SnapshotName:         snapshotName,
		VolumeName:           volumeName,
		ReplicaName:          replicaName,
		Size:                 size,
		BackupTarget:         backupTarget,
		StorageClassName:     storageClassName,
		BackingImageName:     backingImageName,
		BackingImageChecksum: backingImageChecksum,
		CompressionMethod:    compressionMethod,
		ConcurrentLimit:      concurrentLimit,
		Labels:               labels,
		Credential:           credential,
	})
	if err != nil {
		return nil, err
	}
	return &BackupCreateInfo{
		BackupName:     recv.Backup,
		IsIncremental:  recv.IsIncremental,
		ReplicaAddress: replicaAddress,
	}, nil
}

func (e *Engine) BackupStatus(backupName, replicaAddress string) (*spdkrpc.BackupStatusResponse, error) {
	e.Lock()
	defer e.Unlock()

	found := false
	for name, replicaStatus := range e.backends {
		if replicaStatus.Address() == replicaAddress {
			if replicaStatus.Mode() != types.ModeRW {
				return nil, grpcstatus.Errorf(grpccodes.Internal, "replica %s is not in RW mode", name)
			}
			found = true
			break
		}
	}

	if !found {
		return nil, grpcstatus.Errorf(grpccodes.NotFound, "replica address %s is not found in engine %s for getting backup %v status", replicaAddress, e.Name, backupName)
	}

	replicaServiceCli, err := e.newServiceClient(replicaAddress)
	if err != nil {
		return nil, grpcstatus.Errorf(grpccodes.Internal, "%v", err)
	}
	defer func() {
		if errClose := replicaServiceCli.Close(); errClose != nil {
			e.log.WithError(errClose).Errorf("Failed to close replica client with address %s during get backup %s status", replicaAddress, backupName)
		}
	}()

	return replicaServiceCli.ReplicaBackupStatus(backupName)
}

// BackupRestore initiates a backup restore for the engine.
// It returns a done channel that is closed when the restore goroutine completes
// (whether successfully, with an error, or cancelled). Callers that set up a
// temporary frontend connection should wait on this channel before tearing it down.
func (e *Engine) BackupRestore(spdkClient *spdkclient.Client, backupUrl, endpoint string, credential map[string]string, concurrentLimit int32, superiorPortAllocator *commonbitmap.Bitmap) (resp *spdkrpc.EngineBackupRestoreResponse, doneCh <-chan struct{}, err error) {
	e.log.Infof("Restoring backup %s", backupUrl)

	resp = &spdkrpc.EngineBackupRestoreResponse{
		Errors: map[string]string{},
	}

	e.Lock()
	if err := e.precheckBackupRestore(backupUrl); err != nil {
		e.Unlock()
		return resp, nil, err
	}
	e.Unlock()

	backupInfo, err := backupstore.InspectBackup(backupUrl)
	if err != nil {
		e.Lock()
		e.recordBackupRestoreStartErrorLocked(spdkClient, backupUrl, "", superiorPortAllocator, err)
		e.Unlock()
		return resp, nil, err
	}

	// Fail fast on a persistently broken replica I/O path before the restore
	// starts, instead of waiting for the idle timeout. This runs without the
	// engine lock, so the re-checks do not block other engine RPCs.
	if replicaName, preflightErr := e.preflightReplicaIOPathsForRestore(spdkClient); preflightErr != nil {
		e.Lock()
		if e.recordBackupRestoreStartErrorLocked(spdkClient, backupUrl, "", superiorPortAllocator, preflightErr) {
			e.restore.RecordErrorSource(replicaName)
		}
		e.Unlock()
		return resp, nil, preflightErr
	}

	e.Lock()
	defer e.Unlock()

	// need to recheck the backup restore precheck after inspecting the backup,
	// because we release the lock during backup inspection which can take a long time, and the engine state may change when we reacquire the lock.
	if err := e.precheckBackupRestore(backupUrl); err != nil {
		return resp, nil, err
	}

	if backupInfo.VolumeSize != int64(e.SpecSize) {
		err := fmt.Errorf("the backup volume %v size %v must be the same as the Longhorn volume size %v", backupInfo.VolumeName, backupInfo.VolumeSize, e.SpecSize)
		e.recordBackupRestoreStartErrorLocked(spdkClient, backupUrl, "", superiorPortAllocator, err)
		return resp, nil, err
	}

	encryption, err := backupstore.NewEncryptionConfig(credential)
	if err != nil {
		e.recordBackupRestoreStartErrorLocked(spdkClient, backupUrl, "", superiorPortAllocator, err)
		return resp, nil, err
	}

	prevRestore := e.restore
	var prevRestoreStatus *EngineRestore
	if prevRestore != nil {
		prevRestoreStatus = prevRestore.DeepCopy()
	}

	isFullRestore, err := e.backupRestorePrepare(spdkClient, backupUrl, credential, superiorPortAllocator)
	if err != nil {
		if !errors.Is(err, ErrAlreadyRestored) {
			e.recordBackupRestoreStartErrorLocked(spdkClient, backupUrl, "", superiorPortAllocator, err)
		}
		return resp, nil, err
	}

	lastRestored := e.restore.LastRestored

	defer func() {
		if err != nil {
			e.IsRestoring = false
		}
	}()

	// The frontend (NVMe-TCP initiator) is managed by EngineFrontend.
	// Store the provided endpoint so EngineRestore.OpenVolumeDev can access the block device.
	// Also copy it into e.restore.endpoint so OpenVolumeDev does not need to re-acquire the
	// engine lock (which would deadlock - BackupRestore already holds e.Lock()).
	e.log.Infof("Using endpoint %v for backup restore", endpoint)
	e.restore.endpoint = endpoint

	// Start the backup restore. The goroutine is launched only after these calls
	// succeed so that a failure here does not leave completeBackupRestore blocked
	// forever in waitForRestoreComplete (goroutine leak).
	if isFullRestore {
		e.log.Infof("Starting a new full restore for backup %v", backupUrl)
		if err := e.backupRestore(backupUrl, concurrentLimit, encryption); err != nil {
			err = errors.Wrapf(err, "failed to start full backup restore")
			e.handleBackupRestoreStartErrorLocked(resp, prevRestore, prevRestoreStatus, err)
			return resp, nil, err
		}
		e.log.Infof("Successfully initiated full restore for %v to %v", backupUrl, e.Name)
	} else {
		e.log.Infof("Starting an incremental restore for backup %v", backupUrl)
		if err := e.backupRestoreIncrementally(backupUrl, lastRestored, concurrentLimit, encryption); err != nil {
			err = errors.Wrapf(err, "failed to start incremental backup restore")
			e.handleBackupRestoreStartErrorLocked(resp, prevRestore, prevRestoreStatus, err)
			return resp, nil, err
		}
		e.log.Infof("Successfully initiated incremental restore for %v to %v", backupUrl, e.Name)
	}

	// ch is closed when completeBackupRestore finishes (success, error, or cancel).
	// The caller (EngineFrontend) waits on this channel before tearing down the initiator.
	ch := make(chan struct{})
	go func() {
		defer close(ch)
		e.log.WithFields(logrus.Fields{
			"snapshotName": backupInfo.SnapshotName,
			"endpoint":     endpoint,
		}).Info("Waiting for replica restore completion in background")
		if err := e.completeBackupRestore(spdkClient, backupInfo.SnapshotName); err != nil {
			e.log.WithError(err).Warn("Failed to complete backup restore")
			return
		}
		e.log.WithField("snapshotName", backupInfo.SnapshotName).Info("Background backup restore completion finished")
	}()

	return resp, ch, nil
}

// handleBackupRestoreStartErrorLocked reports a failure to start the backupstore restore
// per replica, like a v1 restore task error. A lock conflict is retryable, so the restore
// status is reverted instead of being marked as failed, matching the v1 replica behavior.
func (e *Engine) handleBackupRestoreStartErrorLocked(resp *spdkrpc.EngineBackupRestoreResponse, prevRestore, prevRestoreStatus *EngineRestore, startErr error) {
	if backupstore.IsLockConflictError(startErr) {
		e.log.WithError(startErr).Warn("Reverting the restore status since the backupstore lock is held by another operation")
		if prevRestore == nil || e.restore != prevRestore {
			// The restore built for this attempt is dropped; release its cycle
			// context since no worker was started.
			e.restore.ReleaseCycle()
			e.restore = prevRestore
		} else {
			e.restore.Revert(prevRestoreStatus)
		}
	} else {
		e.restore.UpdateRestoreStatus(e.restore.SnapshotName, 0, startErr)
	}

	for _, replicaStatus := range e.backends {
		resp.Errors[replicaStatus.Address()] = startErr.Error()
	}
}

// recordBackupRestoreStartErrorLocked publishes a restore start error in
// e.restore so the control plane can observe it. It reports whether the error
// was recorded; it declines when another restore is already in progress,
// because e.restore then belongs to that restore.
func (e *Engine) recordBackupRestoreStartErrorLocked(spdkClient *spdkclient.Client, backupURL, backupName string, superiorPortAllocator *commonbitmap.Bitmap, restoreErr error) (recorded bool) {
	if restoreErr == nil {
		return false
	}

	// If another restore is already in progress, don't overwrite its state.
	// This guards against a TOCTOU race where a concurrent BackupRestore call
	// started between our precheck (which released the lock) and this error
	// recording (which re-acquired it).
	if e.IsRestoring {
		e.log.Warnf("Skipping restore error recording for %v: another restore is already in progress", backupURL)
		return false
	}

	if backupName == "" {
		var err error
		backupName, _, _, err = backupstore.DecodeBackupURL(util.UnescapeURL(backupURL))
		if err != nil {
			e.log.WithError(err).Warnf("Failed to decode backup URL %v while recording restore error", backupURL)
			backupName = backupURL
		}
	}

	if e.restore == nil {
		e.restore = NewEngineRestore(spdkClient, backupURL, backupName, e, superiorPortAllocator)
	} else {
		e.restore.StartNewRestore(backupURL, backupName, true)
	}
	e.restore.UpdateRestoreStatus("", 0, restoreErr)
	return true
}

func (e *Engine) precheckBackupRestore(backupURL string) error {
	if len(e.backends) == 0 {
		return fmt.Errorf("cannot restore backup %s: no replicas available", backupURL)
	}

	for _, replicaStatus := range e.backends {
		if replicaStatus.Mode() != types.ModeRW {
			return fmt.Errorf("cannot restore backup %s: replica %s is in mode %v",
				backupURL, replicaStatus.Address(), replicaStatus.Mode())
		}
	}

	if e.IsRestoring {
		return fmt.Errorf("%w", ErrRestoringInProgress)
	}

	return nil
}

func (e *Engine) backupRestorePrepare(spdkClient *spdkclient.Client, backupUrl string, credential map[string]string, superiorPortAllocator *commonbitmap.Bitmap) (isFullRestore bool, err error) {
	backupType, err := butil.CheckBackupType(backupUrl)
	if err != nil {
		return false, errors.Wrapf(err, "failed to check backup type for %v", backupUrl)
	}
	if err = butil.SetupCredential(backupType, credential); err != nil {
		return false, errors.Wrapf(err, "failed to setup credential for %v", backupUrl)
	}

	backupName, _, _, err := backupstore.DecodeBackupURL(util.UnescapeURL(backupUrl))
	if err != nil {
		return false, errors.Wrapf(err, "failed to decode backup URL %v", backupUrl)
	}

	if e.restore == nil {
		e.restore = NewEngineRestore(spdkClient, backupUrl, backupName, e, superiorPortAllocator)
	} else {
		if e.restore.LastRestored == backupName {
			return false, fmt.Errorf("%w %v", ErrAlreadyRestored, backupName)
		}
		if e.restore.State == btypes.ProgressStateError || e.restore.State == btypes.ProgressStateCanceled {
			lastRestored := e.restore.LastRestored
			// The snapshot of the last completed restore. It is still on the
			// replicas and completeBackupRestore deletes it on the next
			// success, so it is kept even when LastRestored is cleared below.
			snapshotName := e.restore.SnapshotName
			// The errored cycle is replaced, not restarted, so nothing else
			// cancels its context; release it here. A cycle that ran and
			// finished has already been canceled by FinalizeRestore; the
			// second cancel is a no-op.
			e.restore.ReleaseCycle()
			e.restore = NewEngineRestore(spdkClient, backupUrl, backupName, e, superiorPortAllocator)
			e.restore.LastRestored = lastRestored
			e.restore.SnapshotName = snapshotName
			if !e.canDoIncrementalRestore(e.restore, backupUrl, backupName) {
				e.restore.LastRestored = ""
			}
		} else {
			validLastRestoredBackup := e.canDoIncrementalRestore(e.restore, backupUrl, backupName)
			e.restore.StartNewRestore(backupUrl, backupName, validLastRestoredBackup)
		}
	}

	e.IsRestoring = true
	e.log.WithFields(logrus.Fields{
		"replicas":        len(e.backends),
		"requestedBackup": backupUrl,
		"lastRestored":    e.restore.LastRestored,
	}).Info("Engine marked as restoring")

	isFullRestore = e.restore.LastRestored == ""
	return isFullRestore, nil
}

func (e *Engine) canDoIncrementalRestore(restore *EngineRestore, backupURL, requestedBackupName string) bool {
	if restore.LastRestored == "" {
		e.log.Warnf("There is a restore record but last restored backup is empty with restore state %v, will do full restore instead", restore.State)
		return false
	}
	if _, err := backupstore.InspectBackup(strings.Replace(backupURL, requestedBackupName, restore.LastRestored, 1)); err != nil {
		e.log.WithError(err).Warnf("The last restored backup %v becomes invalid for incremental restore, will do full restore instead", restore.LastRestored)
		return false
	}
	return true
}

// snapshotRevertFn reverts the engine's volume head to a snapshot. It is a
// variable so tests can replace it.
var snapshotRevertFn = func(e *Engine, spdkClient *spdkclient.Client, snapshotName string) error {
	return e.SnapshotRevert(spdkClient, snapshotName)
}

// restoreBaselineSnapshotToRevertLocked returns the snapshot to revert the
// volume head to before the next restore, or "" if no revert is needed. The
// caller holds the engine lock.
//
// A restore writes into the live head. A cycle that failed or was canceled
// after opening the device leaves the head as the baseline plus part of the
// failed backup. Neither an incremental nor a full restore can remove those
// blocks, so the head is reverted to the snapshot of the last completed
// restore first.
func (e *Engine) restoreBaselineSnapshotToRevertLocked() string {
	if e.restore == nil || e.IsRestoring {
		return ""
	}

	e.restore.RLock()
	defer e.restore.RUnlock()

	if e.restore.State != btypes.ProgressStateError && e.restore.State != btypes.ProgressStateCanceled {
		return ""
	}
	if !e.restore.volumeDevOpened {
		return ""
	}
	return e.restore.SnapshotName
}

// revertRestoreBaseline reverts the volume head to the restore baseline if
// the previous restore cycle may have left it partially overwritten. It must
// run before the restore data path is set up, because the revert recreates
// the raid bdev.
//
// If the engine is not running or a replica is still rebuilding, it returns
// an error and leaves the restore state as is; the next attempt reverts.
//
// Any other revert failure clears LastRestored and volumeDevOpened, so the
// next attempt skips the revert and runs a full restore instead of failing
// the same way again.
func (e *Engine) revertRestoreBaseline(spdkClient *spdkclient.Client) error {
	e.Lock()
	snapshotName := e.restoreBaselineSnapshotToRevertLocked()
	restore := e.restore
	var transientErr error
	if snapshotName != "" {
		transientErr = e.revertRestoreBaselineBlockerLocked()
	}
	e.Unlock()

	if snapshotName == "" {
		return nil
	}
	if transientErr != nil {
		return errors.Wrapf(transientErr, "cannot revert the volume head to restore baseline snapshot %v yet", snapshotName)
	}

	e.log.Infof("Reverting the volume head to restore baseline snapshot %v before the next restore", snapshotName)
	if err := snapshotRevertFn(e, spdkClient, snapshotName); err != nil {
		restore.Lock()
		restore.LastRestored = ""
		restore.volumeDevOpened = false
		restore.Unlock()
		e.log.WithError(err).Warnf("Failed to revert the volume head to restore baseline snapshot %v; stale blocks from the failed restore may remain and the next restore will be a full restore", snapshotName)
		return errors.Wrapf(err, "failed to revert the volume head to restore baseline snapshot %v; the next restore will be a full restore", snapshotName)
	}

	restore.Lock()
	restore.volumeDevOpened = false
	restore.Unlock()
	return nil
}

// revertRestoreBaselineBlockerLocked returns the reason a baseline revert
// must wait, or nil. The caller holds the engine lock.
func (e *Engine) revertRestoreBaselineBlockerLocked() error {
	if e.State != types.InstanceStateRunning {
		return fmt.Errorf("engine %s is in state %v", e.Name, e.State)
	}
	for replicaName, replicaStatus := range e.backends {
		if isBackendDispatchable(replicaStatus) && replicaStatus.Mode() == types.ModeWO {
			return fmt.Errorf("replica %s is still rebuilding", replicaName)
		}
	}
	return nil
}

// Overridable in tests so a restore helper can be checked for the encryption
// config it forwards, without contacting a backup target.
var (
	restoreDeltaBlockBackupFn              = backupstore.RestoreDeltaBlockBackup
	restoreDeltaBlockBackupIncrementallyFn = backupstore.RestoreDeltaBlockBackupIncrementally
)

func (e *Engine) backupRestore(backupURL string, concurrentLimit int32, encryption *backupstore.EncryptionConfig) error {
	backupURL = butil.UnescapeURL(backupURL)

	e.log.WithFields(logrus.Fields{
		"backupURL":       backupURL,
		"concurrentLimit": concurrentLimit,
	}).Info("Starting full backup restore")

	// The restore cycle's own context, not the engine's: FinalizeRestore and
	// signalStop cancel it, so an aborted restore also ends the backupstore
	// block producers, not just the workers.
	return restoreDeltaBlockBackupFn(e.restore.Context(), &backupstore.DeltaRestoreConfig{
		BackupURL:       backupURL,
		DeltaOps:        e.restore,
		Filename:        "",
		ConcurrentLimit: concurrentLimit,
		Encryption:      encryption,
	})
}

func (e *Engine) backupRestoreIncrementally(backupURL, lastRestored string, concurrentLimit int32, encryption *backupstore.EncryptionConfig) error {
	backupURL = butil.UnescapeURL(backupURL)

	e.log.WithFields(logrus.Fields{
		"backupURL":       backupURL,
		"lastRestored":    lastRestored,
		"concurrentLimit": concurrentLimit,
	}).Info("Starting incremental backup restore")

	// See backupRestore for why this passes the restore cycle's context.
	return restoreDeltaBlockBackupIncrementallyFn(e.restore.Context(), &backupstore.DeltaRestoreConfig{
		BackupURL:       backupURL,
		DeltaOps:        e.restore,
		LastBackupName:  lastRestored,
		Filename:        "",
		ConcurrentLimit: concurrentLimit,
		Encryption:      encryption,
	})
}

func (e *Engine) completeBackupRestore(spdkClient *spdkclient.Client, backupSnapshotName string) (err error) {
	// waitForRestoreComplete only reads e.restore fields under e.restore.RLock;
	// no engine lock is needed (and must not be held - SnapshotCreate/Delete acquire it).
	waitErr := e.waitForRestoreComplete(spdkClient)

	// Acquire the engine lock to mutate shared fields and tear down the temporary
	// NVMe-TCP target. This runs regardless of success or failure so that the target
	// is always stopped and the port always released.
	// The EngineFrontend initiator is still connected at this point;
	// it will be torn down after doneCh is closed (i.e. after this function returns).
	e.Lock()
	e.log.Infof("Finalizing backup restore state")

	if !e.IsRestoring {
		e.Unlock()
		return fmt.Errorf("BUG: engine is not being restored")
	}

	isCanceled := e.restore != nil && e.restore.State == btypes.ProgressStateCanceled

	// Snapshot name recorded by a previous restore cycle (used below once the lock is dropped).
	oldSnapshotName := ""
	if e.restore != nil {
		oldSnapshotName = e.restore.SnapshotName
	}

	// Stop the temporary NVMe-TCP target and release its port.
	if e.Frontend == types.FrontendEmpty {
		e.cleanupTemporaryNvmeTcpTargetForRestoreLocked(spdkClient, e.restore.superiorPortAllocator, "backup restore completion")
	}

	e.Unlock()

	if waitErr != nil {
		updateRequired := false
		e.Lock()
		e.IsRestoring = false
		// Restore writes go through the raid bdev, so losing it is an engine failure rather than a replica one.
		if bdevMap, err := GetBdevMap(spdkClient); err != nil {
			e.log.WithError(err).Warn("Failed to get bdev map after backup restore failure")
		} else if _, raidErr := e.getRaidBdevNoLock(bdevMap); raidErr != nil {
			e.applyValidateAndUpdateErrorNoLock(raidErr, &updateRequired)
		}
		if e.restore != nil {
			// The watcher gave up before the backupstore workers finished.
			// Stop the workers that are between blocks and record the outcome
			// before any late worker report can change it.
			e.restore.signalStop()
			e.restore.FinalizeRestore(waitErr)
		}
		e.Unlock()
		if updateRequired {
			e.UpdateCh <- nil
		}
		return errors.Wrapf(waitErr, "failed to wait for engine restore complete")
	}

	// Finalize restore state under the engine lock after snapshot operations complete.
	defer func() {
		e.Lock()
		e.IsRestoring = false
		if e.restore != nil {
			e.restore.FinalizeRestore(err)
		}
		e.Unlock()
	}()

	if isCanceled {
		e.log.Info("Doing nothing for canceled backup restoration")
		return nil
	}

	// Delete previous snapshot after restore if it exists.
	// SnapshotDelete acquires e.Lock() internally.
	if oldSnapshotName != "" {
		e.RLock()
		_, snapshotExists := e.SnapshotMap[oldSnapshotName]
		e.RUnlock()
		if snapshotExists {
			e.log.Infof("Deleting existing snapshot %v of the restored volume", oldSnapshotName)
			if delErr := e.SnapshotDelete(spdkClient, oldSnapshotName); delErr != nil {
				e.log.WithError(delErr).Warnf("Failed to delete existing snapshot %v of the restored volume", oldSnapshotName)
			}
		}
	}

	// Prefer using the backup source snapshot name for better traceability.
	// Fall back to a UUID-based name if it is not available.
	// SnapshotCreate acquires e.Lock() internally.
	var newSnapshotName string
	if backupSnapshotName == "" {
		newSnapshotName = fmt.Sprintf("restore-%s", util.UUID())
	} else {
		newSnapshotName = fmt.Sprintf("restore-%s", backupSnapshotName)

		// Avoid conflict if the snapshot already exists.
		e.RLock()
		_, exists := e.SnapshotMap[newSnapshotName]
		e.RUnlock()
		if exists {
			suffix := util.UUID()[:5]
			e.log.Warnf("Snapshot %v already exists, generating a unique restored snapshot name", newSnapshotName)
			newSnapshotName = fmt.Sprintf("restore-%s-%s", backupSnapshotName, suffix)
		}
	}

	e.log.Infof("Creating snapshot %v for the restored volume", newSnapshotName)
	if _, createErr := e.SnapshotCreate(context.Background(), spdkClient, newSnapshotName, ""); createErr != nil {
		e.log.WithError(createErr).Warnf("Failed to create snapshot %v for the restored volume", newSnapshotName)
	}

	e.restore.Lock()
	e.restore.SnapshotName = newSnapshotName
	e.restore.Unlock()
	e.log.Infof("Successfully created restored snapshot %v", newSnapshotName)

	return nil
}

func (e *Engine) cleanupTemporaryNvmeTcpTargetForRestore(spdkClient *spdkclient.Client, superiorPortAllocator *commonbitmap.Bitmap, reason string) {
	e.Lock()
	defer e.Unlock()
	e.cleanupTemporaryNvmeTcpTargetForRestoreLocked(spdkClient, superiorPortAllocator, reason)
}

// cleanupTemporaryNvmeTcpTargetForRestoreLocked removes the temporary
// NVMe-TCP target and releases its port. A StopExposeBdev failure is not
// returned. Both the next restore and the engine deletion call StopExposeBdev
// on the volume NQN before anything else, so a subsystem left behind here is
// removed then. Reusing the port is safe because SPDK shares a TCP listener
// across subsystems and hosts connect by NQN.
func (e *Engine) cleanupTemporaryNvmeTcpTargetForRestoreLocked(spdkClient *spdkclient.Client, superiorPortAllocator *commonbitmap.Bitmap, reason string) {
	if e.Frontend != types.FrontendEmpty || e.NvmeTcpTarget == nil {
		return
	}

	if e.NvmeTcpTarget.Nqn != "" {
		e.log.Infof("Cleaning up temporary NVMe-TCP target %s after %s", e.NvmeTcpTarget.Nqn, reason)
		if stopErr := spdkClient.StopExposeBdev(e.NvmeTcpTarget.Nqn); stopErr != nil && !jsonrpc.IsJSONRPCRespErrorNoSuchDevice(stopErr) {
			e.log.WithError(stopErr).Warnf("Failed to stop exposing bdev during %s", reason)
		}
	}

	e.NvmeTcpTarget.Nqn = ""
	e.NvmeTcpTarget.Nguid = ""
	e.NvmeTcpTarget.IP = ""
	if relErr := e.releasePorts(superiorPortAllocator); relErr != nil {
		e.log.WithError(relErr).Warnf("Failed to release ports during %s", reason)
	}
}

// restoreIdleTimeout is how long a restore may go without completing a block
// before the engine aborts it. It also bounds the final sync and close, which
// report no blocks: it must be long enough for a normal flush over a slow but
// live path, and it is the only thing that ends a sync over a path that never
// connected.
//
// This is a variable so tests can shorten it.
var restoreIdleTimeout = 10 * time.Minute

// idleTimer tracks how long the reported block count has gone without
// changing, and expires once that exceeds the timeout. The caller supplies
// the current time, which keeps tests deterministic.
type idleTimer struct {
	timeout        time.Duration
	lastReported   uint64
	lastReportedAt time.Time
}

// newIdleTimer returns a timer whose idle clock starts at now. If blocks
// are reported before the first check, that check sees a changed count and
// restarts the clock.
func newIdleTimer(timeout time.Duration, now time.Time) *idleTimer {
	return &idleTimer{
		timeout:        timeout,
		lastReportedAt: now,
	}
}

// check records the report count seen at now. A changed count restarts the
// timer. It returns how long the count has been unchanged and whether that
// exceeds the timeout.
func (t *idleTimer) check(reported uint64, now time.Time) (idleFor time.Duration, expired bool) {
	if reported != t.lastReported {
		t.lastReported = reported
		t.lastReportedAt = now
		return 0, false
	}
	idleFor = now.Sub(t.lastReportedAt)
	return idleFor, idleFor > t.timeout
}

// listNvmeIOPathsFn lists the NVMe I/O paths of every bdev on the local SPDK
// target in one RPC. It is a variable so tests can replace it.
var listNvmeIOPathsFn = func(spdkClient *spdkclient.Client) ([]spdktypes.BdevNvmePollGroupIoPaths, error) {
	return spdkClient.BdevNvmeGetIoPaths("")
}

// findReplicaWithoutUsableIOPath returns the first replica, in name order,
// that has no usable I/O path on some reactor, and a description of the
// unusable paths. It returns empty strings when every replica is healthy.
// All replicas are evaluated from one SPDK query, so a query error means no
// replica could be checked.
func (e *Engine) findReplicaWithoutUsableIOPath(spdkClient *spdkclient.Client) (string, string, error) {
	type replicaBdev struct {
		replicaName string
		bdevName    string
	}

	e.RLock()
	candidates := make([]replicaBdev, 0, len(e.backends))
	for replicaName, backend := range e.backends {
		if backend.Mode() == types.ModeERR || backend.BdevName() == "" {
			continue
		}
		candidates = append(candidates, replicaBdev{replicaName: replicaName, bdevName: backend.BdevName()})
	}
	e.RUnlock()

	// Name order makes the result stable when more than one replica is broken.
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].replicaName < candidates[j].replicaName })

	if len(candidates) == 0 {
		return "", "", nil
	}

	pollGroups, err := listNvmeIOPathsFn(spdkClient)
	if err != nil {
		return "", "", errors.Wrap(err, "failed to query NVMe I/O paths")
	}
	for _, candidate := range candidates {
		usable, detail := nvmeEveryPollGroupHasUsableIOPath(nvmeIOPathsOfBdev(pollGroups, candidate.bdevName))
		if !usable {
			e.log.Warnf("Replica %s bdev %s has a reactor without a usable I/O path: %s", candidate.replicaName, candidate.bdevName, detail)
			return candidate.replicaName, detail, nil
		}
	}
	return "", "", nil
}

// recordBrokenReplicaAsRestoreErrorSource records the first replica without a
// usable I/O path as the restore error source, so the manager fails only that
// replica. This is best effort: the broken path may not be the cause of the
// failure. When no broken replica is found, or the I/O path query fails, the
// error stays at the engine level.
func (e *Engine) recordBrokenReplicaAsRestoreErrorSource(spdkClient *spdkclient.Client) {
	replicaName, _, queryErr := e.findReplicaWithoutUsableIOPath(spdkClient)
	if queryErr != nil {
		e.log.WithError(queryErr).Warn("Cannot check replica I/O paths, so no replica is recorded as the restore error source")
	}
	e.restore.RecordErrorSource(replicaName)
}

// restorePreflightRetryInterval and restorePreflightTimeout control how often
// and for how long the restore preflight re-checks a broken replica I/O path
// before giving up. The timeout must exceed replicaCtrlrLossTimeoutSec,
// because SPDK can still reconnect the controller within that time. They are
// package-level variables so tests can adjust them.
var (
	restorePreflightRetryInterval = 5 * time.Second
	restorePreflightTimeout       = 2 * replicaCtrlrLossTimeoutSec * time.Second
)

// preflightReplicaIOPathsForRestore verifies that every replica has a usable
// NVMe I/O path before a restore starts. A broken path is re-checked until
// the preflight timeout, so a transient reconnect does not fail the restore.
// On failure it returns the name of the broken replica so the caller can
// record it as the restore error source.
//
// If the SPDK query keeps failing until the timeout, the restore does not
// start and the returned name is empty.
//
// It sleeps between re-checks. Do not call it with the engine lock held.
func (e *Engine) preflightReplicaIOPathsForRestore(spdkClient *spdkclient.Client) (string, error) {
	deadline := time.Now().Add(restorePreflightTimeout)
	for {
		replicaName, detail, queryErr := e.findReplicaWithoutUsableIOPath(spdkClient)
		if replicaName == "" && queryErr == nil {
			return "", nil
		}

		var reason error
		if replicaName != "" {
			reason = fmt.Errorf("replica %s has no usable NVMe I/O path (%s)", replicaName, detail)
		} else {
			reason = errors.Wrap(queryErr, "cannot verify the replica NVMe I/O paths")
		}
		if time.Now().After(deadline) {
			return replicaName, errors.Wrapf(reason, "restore preflight failed after re-checking for %v", restorePreflightTimeout)
		}
		e.log.WithError(reason).Warnf("Restore preflight check did not pass, re-checking in %v; giving up in %v", restorePreflightRetryInterval, time.Until(deadline).Truncate(time.Second))
		time.Sleep(restorePreflightRetryInterval)
	}
}

// waitForRestoreComplete blocks until the restore completes, fails, is
// canceled, or exceeds the idle timeout. On failure or timeout, it records a
// replica with a broken I/O path, if any, as the error source.
func (e *Engine) waitForRestoreComplete(spdkClient *spdkclient.Client) error {
	idleTimeout := restoreIdleTimeout

	e.log.WithFields(logrus.Fields{
		"interval":     restorePeriodicRefreshInterval.String(),
		"idleTimeout":  idleTimeout.String(),
		"snapshotName": e.RestoringSnapshotName,
	}).Info("Waiting for restore to complete")

	timer := newIdleTimer(idleTimeout, time.Now())

	return retrygo.New(
		retrygo.Delay(restorePeriodicRefreshInterval),
		retrygo.MaxDelay(restorePeriodicRefreshInterval),
		retrygo.DelayType(retrygo.FixedDelay),
		retrygo.Attempts(0), // retry until success, error, cancellation, or the idle timeout expires
	).Do(
		func() error {
			e.restore.RLock()
			restoreProgress := e.restore.Progress
			restoreReports := e.restore.statusReports
			restoreError := e.restore.Error
			restoreState := e.restore.State
			e.restore.RUnlock()

			if restoreState == btypes.ProgressStateCanceled {
				return retrygo.Unrecoverable(fmt.Errorf("%v", btypes.ErrorMsgRestoreCancelled))
			}
			if restoreError != "" {
				err := fmt.Errorf("%v", restoreError)
				e.log.WithError(err).Error("Found backup restoration error")
				// A replica I/O path that breaks mid-restore surfaces as a
				// write error from backupstore, not as an idle restore.
				e.recordBrokenReplicaAsRestoreErrorSource(spdkClient)
				return retrygo.Unrecoverable(err)
			}
			if restoreProgress == 100 {
				e.log.Infof("Backup restore is done: %v%%", restoreProgress)
				return nil
			}

			e.log.WithFields(logrus.Fields{
				"progress":     restoreProgress,
				"state":        restoreState,
				"snapshotName": e.RestoringSnapshotName,
			}).Debug("Restore is still in progress")

			if idleFor, expired := timer.check(restoreReports, time.Now()); expired {
				err := fmt.Errorf("restore idle: no block completed for %v at %v%%, timeout %v", idleFor.Truncate(time.Second), restoreProgress, idleTimeout)
				e.log.WithError(err).Error("Aborting idle restore")
				e.recordBrokenReplicaAsRestoreErrorSource(spdkClient)
				return retrygo.Unrecoverable(err)
			}

			return fmt.Errorf("restore is still in progress")
		},
	)
}

func (e *Engine) RestoreStatus() (*spdkrpc.RestoreStatusResponse, error) {
	resp := &spdkrpc.RestoreStatusResponse{
		Status: map[string]*spdkrpc.ReplicaRestoreStatusResponse{},
	}

	e.RLock()
	defer e.RUnlock()

	// Otherwise an engine failure would be reported as a restore error on every replica.
	if e.State == types.InstanceStateError {
		return nil, fmt.Errorf("cannot get restore status for engine %v in state %v: %v", e.Name, e.State, e.ErrorMsg)
	}

	if e.restore == nil {
		for replicaName, replicaStatus := range e.backends {
			resp.Status[replicaStatus.Address()] = &spdkrpc.ReplicaRestoreStatusResponse{
				ReplicaName:    replicaName,
				ReplicaAddress: GetBackendReplicaURL(replicaStatus.Address()),
				IsRestoring:    false,
			}
		}
		return resp, nil
	}

	e.restore.RLock()
	restoreProgress := e.restore.Progress
	restoreError := e.restore.Error
	restoreState := e.restore.State
	lastRestored := e.restore.LastRestored
	currentRestoringBackup := e.restore.CurrentRestoringBackup
	backupURL := e.restore.BackupURL
	errorSourceReplicaName := e.restore.ErrorSourceReplicaName
	e.restore.RUnlock()

	// The restore error is reported in exactly one place. If the replica that
	// caused the error is still a member of this engine, the error appears
	// only on that replica's entry, and the control plane fails only that
	// replica. In every other case the error is engine-level and is reported
	// through EngineError. Copying the error to every replica's entry would
	// fail healthy replicas for a problem they did not cause.
	if _, sourceIsMember := e.backends[errorSourceReplicaName]; !sourceIsMember {
		errorSourceReplicaName = ""
	}
	// An error without a source replica is not final while the restore is
	// still running: a backupstore worker publishes its error first, and the
	// restore watcher needs up to one poll interval to inspect the replica
	// I/O paths and record the source. Reporting the error in that window
	// would make the control plane treat a replica failure as an engine
	// failure. Hold the error back until the restore has ended; the next
	// status poll then reports it, attributed or not.
	engineErrorIsFinal := !e.IsRestoring
	if restoreError != "" && errorSourceReplicaName == "" && engineErrorIsFinal {
		resp.EngineError = restoreError
	}

	for replicaName, replicaStatus := range e.backends {
		replicaError := ""
		if replicaName == errorSourceReplicaName {
			replicaError = restoreError
		}
		resp.Status[replicaStatus.Address()] = &spdkrpc.ReplicaRestoreStatusResponse{
			ReplicaName:            replicaName,
			ReplicaAddress:         GetBackendReplicaURL(replicaStatus.Address()),
			IsRestoring:            e.IsRestoring,
			LastRestored:           lastRestored,
			Progress:               int32(restoreProgress),
			Error:                  replicaError,
			State:                  string(restoreState),
			BackupUrl:              backupURL,
			CurrentRestoringBackup: currentRestoringBackup,
		}
	}

	return resp, nil
}

// Expand performs an online volume expansion of a RAID1-layout engine without tearing down
// the RAID bdev or the engine NVMe/TCP target, and returns once the expansion is done.
//
// The RAID bdev is created with disable_auto_resize (createRaidBdevNoLock), so it keeps its
// size until the expansion grows it:
//  1. For one replica at a time, expand its lvol in place, while it stays exposed, and wait
//     until its NVMe bdev, which stays attached to the RAID bdev, reports the new size.
//  2. Like the V1 engine, mark the replicas that failed as ERR and remove them from the RAID
//     bdev. The expansion fails only if every replica failed.
//  3. Grow the RAID bdev with bdev_raid_resize.
func (e *Engine) Expand(spdkClient *spdkclient.Client, size uint64) error {
	expand, err := e.startExpansion(spdkClient, size)
	if err != nil || expand == nil {
		return err
	}
	return expand()
}

// StartExpand is Expand, but returns once the expansion has started, like the V1 engine
// controller, since expanding the replicas one at a time can take longer than a request.
// The caller waits until the engine no longer reports IsExpanding.
func (e *Engine) StartExpand(spdkClient *spdkclient.Client, size uint64) error {
	expand, err := e.startExpansion(spdkClient, size)
	if err != nil || expand == nil {
		return err
	}
	go func() {
		if err := expand(); err != nil {
			e.log.WithError(err).Errorf("Failed to expand engine to size %v", size)
		}
		select {
		case e.UpdateCh <- nil:
		default:
		}
	}()
	return nil
}

// startExpansion prechecks the expansion under the engine lock. If there is something to
// expand, it marks the engine as expanding and returns expand, which keeps the engine lock
// until the expansion is done. Otherwise it releases the lock and returns a nil expand.
func (e *Engine) startExpansion(spdkClient *spdkclient.Client, size uint64) (expand func() error, err error) {
	e.Lock()
	defer func() {
		if expand == nil {
			e.Unlock()
		}
	}()

	requireExpansion, err := e.expandPrecheckNoLock(size)
	if err != nil {
		return nil, err
	}
	if !requireExpansion {
		raidSize, err := e.getRaidBdevSizeNoLock(spdkClient)
		if err != nil {
			return nil, err
		}
		// An engine in the error state takes the full path, which checks the RAID bdev
		// members and moves it back to running.
		if raidSize >= size && e.SpecSize >= size && e.State == types.InstanceStateRunning {
			// Clear stale expansion error from a previous partial failure,
			// since there is nothing left to expand.
			e.lastExpansionError = ""
			e.lastExpansionFailedAt = ""
			return nil, nil
		}
		// An earlier expansion expanded the replicas but did not grow the RAID bdev.
		e.log.Infof("Replicas are already at size %v, but raid bdev %s is at size %v, completing the expansion", size, e.Name, raidSize)
	}

	if e.Frontend == types.FrontendUBLK {
		return nil, fmt.Errorf("not support ublk frontend for expansion for engine %s", e.Name)
	}

	originalSize := e.SpecSize
	e.isExpanding = true
	e.lastExpansionFailedAt = ""
	e.lastExpansionError = ""

	e.log.Infof("Expanding engine from size %v to %v without tearing down raid bdev", originalSize, size)

	return func() (err error) {
		defer e.Unlock()
		defer func() {
			e.isExpanding = false
			e.finishExpansion(originalSize, size, err)
		}()

		replicaClients, err := e.getReplicaClients()
		if err != nil {
			return err
		}
		defer e.closeReplicaClients(replicaClients)

		// Replica.Expand does nothing for a replica already at size, so this also completes
		// an earlier expansion.
		if err := e.expandReplicas(spdkClient, replicaClients, size); err != nil {
			return err
		}
		return e.growRaidBdevNoLock(spdkClient, size)
	}, nil
}

// ExpandViaBackendReset expands the engine by resetting each backend
// bdev_nvme controller so the SPDK reset-refresh patch propagates the new
// namespace size to the local nvme bdev, then polling the engine's
// bdev_raid1 until it grows in response. raid1 resizes automatically on the
// resulting BDEV_EVENT_RESIZE (see module/bdev/raid/raid1.c:504); the engine
// issues no other SPDK call.
//
// The reset is load-bearing, not the AER chain. ShardGroup.Expand resizes
// the head lvol via a Stop/Resize/Start dance (required to avoid a loopback
// resize hang on the engine's own bdev_nvme initiator), which severs the
// AER that would otherwise carry the size change to this initiator. The
// explicit controller reset is the compensation.
//
// This is the path used for EC volumes: ShardGroupController already drove
// ShardExpand + ShardGroupExpand against the ShardGroup process, so by the
// time EngineExpand arrives the backend lvol has been resized. RAID1 uses
// Engine.Expand, which expands the replicas itself and grows its RAID bdev,
// created with disable_auto_resize, with an explicit bdev_raid_resize.
func (e *Engine) ExpandViaBackendReset(spdkClient *spdkclient.Client, size uint64) (err error) {
	const (
		pollInterval = 500 * time.Millisecond
		pollTimeout  = 60 * time.Second
	)

	// The write lock is held for the whole expand, including the controller reset
	// and the size poll below, to serialize it against teardown and reconcile.
	// Engine reads block until it returns; the poll is normally brief
	// (the 60s is only the failure-path bound).
	e.Lock()
	originalSize := e.SpecSize

	if e.IsRestoring {
		e.Unlock()
		return fmt.Errorf("%w", ErrRestoringInProgress)
	}
	if e.isExpanding {
		e.Unlock()
		return fmt.Errorf("%w", ErrExpansionInProgress)
	}

	if e.SpecSize > size {
		e.Unlock()
		return fmt.Errorf("%w: cannot expand engine %s to a smaller size %v, current spec size %v",
			ErrExpansionInvalidSize, e.Name, size, e.SpecSize)
	}
	if e.SpecSize == size {
		// No-op: already at requested size, e.g. a retried EngineExpand
		// after the backend reset grew the raid bdev on a prior call.
		e.lastExpansionError = ""
		e.lastExpansionFailedAt = ""
		e.Unlock()
		return nil
	}

	e.isExpanding = true
	e.lastExpansionFailedAt = ""
	e.lastExpansionError = ""
	defer e.Unlock()

	e.log.Infof("Expanding engine via backend-reset raid1 resize from size %v to %v", originalSize, size)

	defer func() {
		e.isExpanding = false
		e.finishExpansion(originalSize, size, err)
	}()

	// Refresh each backend bdev's cached blockcnt by resetting its controller;
	// the reset, not the AER chain, is what propagates the new size. The backend
	// map key equals the bdev_nvme controller name, so iterating the map keys
	// gives the correct controller names directly.
	for backendName, u := range e.backends {
		// Skip non-dispatchable backends: resetting a dead or address-less
		// controller would fail the whole expand.
		if !isBackendDispatchable(u) {
			continue
		}
		if _, err := spdkClient.BdevNvmeResetController(backendName); err != nil {
			return errors.Wrapf(err, "failed to reset backend nvme controller %s during backend-reset expand", backendName)
		}
	}

	deadline := time.Now().Add(pollTimeout)
	for {
		bdevRaid, getErr := spdkClient.BdevRaidGet(e.Name, 0)
		if getErr != nil {
			return errors.Wrapf(getErr, "failed to get raid bdev %s during backend-reset expand", e.Name)
		}
		if len(bdevRaid) == 0 {
			return fmt.Errorf("raid bdev %s not found during backend-reset expand", e.Name)
		}
		currentSize := bdevRaid[0].NumBlocks * uint64(bdevRaid[0].BlockSize)
		if currentSize >= size {
			e.log.Infof("Engine raid bdev %s reached size %v >= requested %v after backend-reset resize", e.Name, currentSize, size)
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out waiting for raid bdev %s to reach size %v via backend reset (current %v)", e.Name, size, currentSize)
		}
		time.Sleep(pollInterval)
	}
}

// finishExpansion records the result of an expansion. On success the engine moves to toSize,
// even if some replicas failed: they were removed from the RAID bdev, which already serves
// toSize, and their failure stays in lastExpansionError as a warning. On failure the engine
// keeps fromSize.
func (e *Engine) finishExpansion(fromSize, toSize uint64, err error) {
	if err != nil {
		e.SpecSize = fromSize
		e.State = types.InstanceStateError
		e.ErrorMsg = err.Error()
		e.lastExpansionError = errors.Wrap(err, "engine failed to expand expansion").Error()
		e.lastExpansionFailedAt = time.Now().UTC().Format(time.RFC3339Nano)

		e.log.WithError(err).Errorf("Engine %s failed to expand", e.Name)
		e.log.Infof("Failed to expand from size %v to %v", fromSize, toSize)
		return
	}

	e.State = types.InstanceStateRunning
	e.ErrorMsg = ""
	e.SpecSize = toSize
	if e.lastExpansionError != "" {
		if e.lastExpansionFailedAt == "" {
			e.lastExpansionFailedAt = time.Now().UTC().Format(time.RFC3339Nano)
		}
		e.log.Warnf("Expanded from size %v to %v, but some replicas failed and were removed from the raid bdev: %v",
			fromSize, toSize, e.lastExpansionError)
		return
	}

	e.log.Infof("Succeeded to expand from size %v to %v", fromSize, toSize)
}

// expandReplicas expands the replicas one at a time, and makes the NVMe bdev of each one,
// which stays attached to the RAID bdev, report the new size. Like the V1 engine, it goes
// through every replica: the replicas that failed are marked as ERR and removed from the RAID
// bdev, and it fails only if every replica failed.
func (e *Engine) expandReplicas(spdkClient *spdkclient.Client, replicaClients map[string]*client.SPDKClient, size uint64) error {
	e.log.Info("Expanding replicas")

	failed := make(map[string]error)
	for _, replicaName := range slices.Sorted(maps.Keys(replicaClients)) {
		err := expansionReplicaExpand(replicaClients[replicaName], replicaName, size)
		if err == nil {
			err = waitForNvmeBdevSize(spdkClient, e.backends[replicaName].BdevName(), size)
		}
		if err != nil {
			e.log.WithError(err).WithField("replica", replicaName).Warn("Failed to expand replica")
			failed[replicaName] = err
		}
	}

	return e.handleReplicaExpandResult(spdkClient, replicaClients, failed)
}

// handleReplicaExpandResult also fails the replicas that raid1 removed from the RAID bdev on
// its own, for example after a write failed: they are out of sync, so they cannot serve the
// new size even if they expanded.
func (e *Engine) handleReplicaExpandResult(spdkClient *spdkclient.Client, replicaClients map[string]*client.SPDKClient, failed map[string]error) error {
	members, err := e.getRaidBdevMembersNoLock(spdkClient)
	if err != nil {
		return err
	}
	evicted := map[string]error{}
	for replicaName := range replicaClients {
		if bdevName := e.backends[replicaName].BdevName(); !members[bdevName] {
			evicted[replicaName] = fmt.Errorf("base bdev %s is no longer a member of raid bdev %s", bdevName, e.Name)
			if _, ok := failed[replicaName]; !ok {
				failed[replicaName] = evicted[replicaName]
			}
		}
	}

	if len(failed) == 0 {
		e.log.Info("All replicas expand success")
		return nil
	}

	aggregatedErr := aggregateReplicaErrors(failed)

	if len(failed) == len(replicaClients) {
		e.log.WithFields(logrus.Fields{"failedReplicas": aggregatedErr}).
			Error("All replicas failed to expand")
		// Like the V1 engine, the replicas that are out of sync are marked as ERR although the
		// expansion failed. The others still serve the current size.
		e.markReplicasERR(evicted)
		return fmt.Errorf("all replicas failed to expand; the raid bdev keeps its size: %+v", aggregatedErr)
	}

	e.log.WithFields(logrus.Fields{"failedReplicas": aggregatedErr}).
		Warn("Some replicas failed to expand, marking them as ERR and removing them from the raid bdev")
	return e.failReplicasForExpansionNoLock(spdkClient, failed)
}

func aggregateReplicaErrors(failed map[string]error) map[string]string {
	out := make(map[string]string, len(failed))
	for replicaName, err := range failed {
		out[replicaName] = err.Error()
	}
	return out
}

func (e *Engine) markReplicasERR(failed map[string]error) {
	for replicaName := range failed {
		if status, ok := e.backends[replicaName]; ok {
			status.SetMode(types.ModeERR)
		}
	}
}

// failReplicasForExpansionNoLock marks the replicas that cannot serve the new size as ERR,
// records the failure as a warning, and removes their base bdevs from the RAID bdev, which
// is sized by its smallest base bdev.
func (e *Engine) failReplicasForExpansionNoLock(spdkClient *spdkclient.Client, failed map[string]error) error {
	e.markReplicasERR(failed)
	e.lastExpansionError = fmt.Sprintf("%+v", aggregateReplicaErrors(failed))

	for replicaName := range failed {
		replicaStatus, ok := e.backends[replicaName]
		if !ok || replicaStatus.BdevName() == "" {
			continue
		}
		e.log.Infof("Removing base bdev %s of replica %s from raid bdev %s for expansion", replicaStatus.BdevName(), replicaName, e.Name)
		if _, err := expansionBdevRaidRemoveBaseBdev(spdkClient, replicaStatus.BdevName()); err != nil && !jsonrpc.IsJSONRPCRespErrorNoSuchDevice(err) {
			return errors.Wrapf(err, "failed to remove base bdev %s of replica %s from raid bdev %s", replicaStatus.BdevName(), replicaName, e.Name)
		}
	}
	return nil
}

// Retry bounds of the replica bdev size wait and the raid bdev resize, variables so that tests
// can shorten them.
var (
	expansionRetryInterval = 500 * time.Millisecond
	expansionRetryTimeout  = 20 * time.Second
)

// growRaidBdevNoLock grows the RAID bdev of the engine to size in place with
// bdev_raid_resize. The NVMe bdevs of its members must already report size.
func (e *Engine) growRaidBdevNoLock(spdkClient *spdkclient.Client, size uint64) error {
	resp, err := e.resizeRaidBdevNoLock(spdkClient, size/helpertypes.MiB)
	if err != nil {
		return errors.Wrapf(err, "failed to resize raid bdev %s to size %v", e.Name, size)
	}
	e.log.Infof("Resized raid bdev %s from %v to %v blocks (resized: %v)", e.Name, resp.OldBlockcnt, resp.NewBlockcnt, resp.Resized)
	return nil
}

// waitForNvmeBdevSize waits until the NVMe bdev bdevName, which stays attached to the RAID
// bdev, reports at least size. The replica resizes its lvol while it stays exposed, so its
// NVMe-oF target sends a namespace attribute changed notice, which makes the bdev read the new
// size.
func waitForNvmeBdevSize(spdkClient *spdkclient.Client, bdevName string, size uint64) error {
	ctx, cancel := context.WithTimeout(context.Background(), expansionRetryTimeout)
	defer cancel()

	err := retrygo.New(
		retrygo.Context(ctx),
		retrygo.UntilSucceeded(),
		retrygo.Delay(expansionRetryInterval),
		retrygo.DelayType(retrygo.FixedDelay),
		retrygo.LastErrorOnly(true),
		retrygo.WrapContextErrorWithLastError(true),
	).Do(func() error {
		bdevs, err := expansionBdevGetBdevs(spdkClient, bdevName)
		if err != nil {
			return err
		}
		if len(bdevs) != 1 {
			return fmt.Errorf("found %d bdevs for %s", len(bdevs), bdevName)
		}
		if bdevSize := bdevs[0].NumBlocks * uint64(bdevs[0].BlockSize); bdevSize < size {
			return fmt.Errorf("bdev %s reports size %v, smaller than %v", bdevName, bdevSize, size)
		}
		return nil
	})
	return errors.Wrapf(retryLastError(err), "timed out waiting for bdev %s to report size %v", bdevName, size)
}

// retryLastError returns the last error of the retried function from a retrygo error that
// also wraps the context error, so that the error stays on a single line.
func retryLastError(err error) error {
	var retryErr retrygo.Error
	if errors.As(err, &retryErr) && retryErr.LastError() != nil {
		return retryErr.LastError()
	}
	return err
}

// getRaidBdevMembersNoLock returns the names of the configured base bdevs of the RAID bdev
// that are not being removed. raid1 schedules the removal of a failed member, which stays
// configured until the asynchronous removal completes, so it is not counted as a member.
func (e *Engine) getRaidBdevMembersNoLock(spdkClient *spdkclient.Client) (map[string]bool, error) {
	bdevRaid, err := e.getRaidBdevInfoNoLock(spdkClient)
	if err != nil {
		return nil, err
	}
	if bdevRaid.DriverSpecific == nil || bdevRaid.DriverSpecific.Raid == nil {
		return nil, fmt.Errorf("cannot find the members of raid bdev %s", e.Name)
	}

	members := map[string]bool{}
	for _, baseBdev := range bdevRaid.DriverSpecific.Raid.BaseBdevsList {
		if baseBdev.IsConfigured && !baseBdev.RemoveScheduled && baseBdev.Name != "" {
			members[baseBdev.Name] = true
		}
	}
	return members, nil
}

// resizeRaidBdevNoLock grows the RAID bdev from its current members with bdev_raid_resize.
// SPDK refuses the resize with ENOSPC, keeping the size, if a member is smaller than
// expectedSizeInMib. It refuses with EBUSY while a base bdev is being removed or added,
// for example a removal that SPDK started on its own, so a busy RAID bdev is retried.
func (e *Engine) resizeRaidBdevNoLock(spdkClient *spdkclient.Client, expectedSizeInMib uint64) (spdktypes.BdevRaidResizeResponse, error) {
	ctx, cancel := context.WithTimeout(context.Background(), expansionRetryTimeout)
	defer cancel()

	resp, err := retrygo.NewWithData[spdktypes.BdevRaidResizeResponse](
		retrygo.Context(ctx),
		retrygo.UntilSucceeded(),
		retrygo.Delay(expansionRetryInterval),
		retrygo.DelayType(retrygo.FixedDelay),
		retrygo.LastErrorOnly(true),
		retrygo.WrapContextErrorWithLastError(true),
		retrygo.RetryIf(jsonrpc.IsJSONRPCRespErrorDeviceOrResourceBusy),
		retrygo.OnRetry(func(_ uint, err error) {
			e.log.WithError(err).Warnf("Raid bdev %s is busy, will retry resizing it", e.Name)
		}),
	).Do(func() (spdktypes.BdevRaidResizeResponse, error) {
		return expansionBdevRaidResize(spdkClient, e.Name, expectedSizeInMib)
	})
	return resp, retryLastError(err)
}

func (e *Engine) getRaidBdevInfoNoLock(spdkClient *spdkclient.Client) (*spdktypes.BdevInfo, error) {
	bdevRaid, err := expansionBdevRaidGet(spdkClient, e.Name)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to get raid bdev %s", e.Name)
	}
	if len(bdevRaid) == 0 {
		return nil, fmt.Errorf("raid bdev %s not found", e.Name)
	}
	return &bdevRaid[0], nil
}

func (e *Engine) getRaidBdevSizeNoLock(spdkClient *spdkclient.Client) (uint64, error) {
	bdevRaid, err := e.getRaidBdevInfoNoLock(spdkClient)
	if err != nil {
		return 0, err
	}
	return bdevRaid.NumBlocks * uint64(bdevRaid.BlockSize), nil
}

func (e *Engine) ExpandPrecheck(spdkClient *spdkclient.Client, size uint64) (requireExpansion bool, err error) {
	e.Lock()
	defer e.Unlock()

	return e.expandPrecheckNoLock(size)
}

func (e *Engine) expandPrecheckNoLock(size uint64) (requireExpansion bool, err error) {
	e.log.Info("Prechecking engine expansion")

	if e.isExpanding {
		return false, fmt.Errorf("%w", ErrExpansionInProgress)
	}

	if e.IsRestoring {
		return false, fmt.Errorf("%w", ErrRestoringInProgress)
	}

	if e.isCloning {
		return false, fmt.Errorf("engine %s linked-clone is in progress", e.Name)
	}

	defer func() {
		if err != nil {
			e.log.WithError(err).Error("Engine precheck expansion failed")
		} else {
			e.log.Infof("Engine precheck expansion result: requireExpansion=%v", requireExpansion)
		}
	}()

	// Ensure all replicas are in RW mode and have the same size
	if len(e.backends) == 0 {
		return false, fmt.Errorf("cannot expand engine with no replica")
	}

	currentReplicaSize := uint64(0)
	for replicaName, replicaStatus := range e.backends {
		e.log.Infof("Checking replica %s status", replicaName)
		if replicaStatus.Mode() != types.ModeRW {
			return false, fmt.Errorf("cannot expand engine with replica %s in mode %v", replicaName, replicaStatus.Mode())
		}

		view, err := replicaStatus.Get()
		if err != nil {
			return false, errors.Wrapf(err, "cannot get backend %s before expansion", replicaName)
		}

		if currentReplicaSize == 0 {
			currentReplicaSize = view.SpecSize
			continue
		}

		if currentReplicaSize != view.SpecSize {
			return false, fmt.Errorf("cannot expand engine with replicas in different sizes: replica %s has size %v while other replicas have size %v",
				replicaName, view.SpecSize, currentReplicaSize)
		}
	}

	if currentReplicaSize > size {
		return false, fmt.Errorf("%w: cannot expand engine to a smaller size %v, current replica size %v",
			ErrExpansionInvalidSize, size, currentReplicaSize)
	}
	if currentReplicaSize == size {
		e.log.Infof("Replicas already at requested size %v, skipping expansion", size)
		return false, nil // no need to expand
	}

	return true, nil
}

func (e *Engine) ValidateAndUpdate(spdkClient *spdkclient.Client) (err error) {
	updateRequired := false

	e.Lock()
	defer func() {
		e.Unlock()

		if updateRequired {
			e.UpdateCh <- nil
		}
	}()

	if e.shouldSkipValidateAndUpdateNoLock() {
		return nil
	}

	bdevMap, err := GetBdevMap(spdkClient)
	if err != nil {
		return err
	}

	defer func() {
		e.applyValidateAndUpdateErrorNoLock(err, &updateRequired)
	}()

	bdevRaid, err := e.getRaidBdevNoLock(bdevMap)
	if err != nil {
		return err
	}

	if err := e.validateAndMaybeAdjustSpecSizeNoLock(bdevRaid); err != nil {
		return err
	}

	containValidReplica := e.validateReplicaStatusMapNoLock(bdevMap, &updateRequired)

	e.log.UpdateLoggerWithWarnOnFailure(logrus.Fields{
		"replicaStatusMap": e.backends,
	}, "Failed to update logger with replica status map during engine creation")

	if !containValidReplica {
		e.State = types.InstanceStateError
		e.log.Error("Engine had no RW replica found at the end of ValidateAndUpdate, will be marked as error")
		updateRequired = true
		// TODO: should we delete the engine automatically here?
	}

	e.checkAndUpdateInfoFromReplicasNoLock()

	return nil
}

func (e *Engine) shouldSkipValidateAndUpdateNoLock() bool {
	if e.IsRestoring {
		e.log.Debug("Engine is restoring, will skip the validation and update")
		return true
	}

	if e.isExpanding {
		e.log.Debug("Engine is expanding, will skip the validation and update")
		return true
	}

	if e.isCloning {
		e.log.Debug("Engine is cloning, will skip the validation and update")
		return true
	}

	// Syncing with the SPDK TGT server only when the engine is running.
	if e.State != types.InstanceStateRunning {
		return true
	}

	return false
}

func (e *Engine) applyValidateAndUpdateErrorNoLock(err error, updateRequired *bool) {
	// TODO: we may not need to mark the engine as ERR for each error
	if err != nil {
		if e.State != types.InstanceStateError {
			e.State = types.InstanceStateError
			e.log.WithError(err).Error("Found error during engine validation and update")
			*updateRequired = true
		}
		e.ErrorMsg = err.Error()
		return
	}

	if e.State != types.InstanceStateError {
		e.ErrorMsg = ""
	}
}

func (e *Engine) getRaidBdevNoLock(bdevMap map[string]*spdktypes.BdevInfo) (*spdktypes.BdevInfo, error) {
	bdevRaid := bdevMap[e.Name]
	if spdktypes.GetBdevType(bdevRaid) != spdktypes.BdevTypeRaid {
		return nil, fmt.Errorf("cannot find a raid bdev for engine %v", e.Name)
	}
	return bdevRaid, nil
}

func (e *Engine) validateAndMaybeAdjustSpecSizeNoLock(bdevRaid *spdktypes.BdevInfo) error {
	bdevRaidSize := bdevRaid.NumBlocks * uint64(bdevRaid.BlockSize)

	if e.SpecSize > bdevRaidSize {
		// not directly return error
		//
		// If the volume is not attached and do the expand
		// At first, we create and attach the engine with new size, but not yet to expand
		// it will cause infinite loop for size mismatching
		// loop to destroy and create engine
		// and there is no chance to execute EngineExpand()
		//
		// wait the lh-manager to reconcile engine CR and call EngineExpand()

		e.SpecSize = bdevRaidSize
		e.log.Warnf("found mismatching between engine spec size %d and actual raid bdev size %d for engine %s", e.SpecSize, bdevRaidSize, e.Name)
		return nil
	}

	if e.SpecSize < bdevRaidSize {
		// should not happen
		return fmt.Errorf("engine spec size %d is smaller than actual raid bdev size %d for engine %s", e.SpecSize, bdevRaidSize, e.Name)
	}

	return nil
}

func (e *Engine) validateReplicaStatusMapNoLock(bdevMap map[string]*spdktypes.BdevInfo, updateRequired *bool) bool {
	containValidReplica := false

	for replicaName, replicaStatus := range e.backends {
		if replicaStatus.Address() == "" || replicaStatus.BdevName() == "" {
			if replicaStatus.Mode() != types.ModeERR {
				e.log.Errorf("Engine marked replica %s mode from %v to ERR since its address %s or bdev name %s is empty during ValidateAndUpdate", replicaName, replicaStatus.Mode(), replicaStatus.Address(), replicaStatus.BdevName())
				replicaStatus.SetMode(types.ModeERR)
				*updateRequired = true
			}
		}

		if replicaStatus.Mode() != types.ModeRW && replicaStatus.Mode() != types.ModeWO && replicaStatus.Mode() != types.ModeERR {
			e.log.Errorf("Engine found replica %s invalid mode %v during ValidateAndUpdate", replicaName, replicaStatus.Mode())
			replicaStatus.SetMode(types.ModeERR)
			*updateRequired = true
		}

		if replicaStatus.Mode() != types.ModeERR {
			e.log.Debugf("Engine validating replica %s with bdev name %s and address %s during ValidateAndUpdate", replicaName, replicaStatus.BdevName(), replicaStatus.Address())
			mode, err := e.validateAndUpdateReplicaNvme(replicaName, bdevMap[replicaStatus.BdevName()])
			if err != nil {
				e.log.WithError(err).Errorf("Engine found valid NVMe for replica %v, will update the mode from %s to ERR during ValidateAndUpdate", replicaName, replicaStatus.Mode())
				replicaStatus.SetMode(types.ModeERR)
				*updateRequired = true
			} else if replicaStatus.Mode() != mode {
				replicaStatus.SetMode(mode)
				*updateRequired = true
			}
		}

		if replicaStatus.Mode() == types.ModeRW {
			containValidReplica = true
		}
	}

	return containValidReplica
}

type replicaInspection struct {
	view              *BackendView
	ancestor          *api.Lvol
	foundBackingImage bool
	foundSnapshot     bool
}

// checkAndUpdateInfoFromReplicasNoLock refreshes engine-level info (SnapshotMap, Head,
// ActualSize) from the replicas. It iterates backends, inspects each RW/WO
// replica, resolves its ancestor lineage, and selects the replica with the earliest
// ancestor CreationTime as the info source. Must be called with the Engine lock held.
func (e *Engine) checkAndUpdateInfoFromReplicasNoLock() {
	replicaViewMap := map[string]*BackendView{}
	replicaAncestorMap := map[string]*api.Lvol{}
	hasBackingImage := false
	hasSnapshot := false

	for replicaName, replicaStatus := range e.backends {
		if !e.ensureReplicaModeForInfoUpdate(replicaName, replicaStatus) {
			continue
		}

		inspection, ok := e.inspectReplicaForInfoUpdate(replicaName, replicaStatus, hasBackingImage, hasSnapshot)
		if !ok {
			continue
		}

		if inspection.foundBackingImage {
			hasBackingImage = true
		}
		if inspection.foundSnapshot {
			hasSnapshot = true
		}

		replicaViewMap[replicaName] = inspection.view
		replicaAncestorMap[replicaName] = inspection.ancestor
	}

	e.selectAndApplyEarliestReplicaInfo(replicaViewMap, replicaAncestorMap, hasBackingImage, hasSnapshot)
}

// ensureReplicaModeForInfoUpdate checks whether a replica's mode qualifies it
// for info update inspection. Returns true for RW and WO replicas. For any
// unexpected mode (not RW, WO, or ERR), it downgrades the mode to ERR and
// returns false.
func (e *Engine) ensureReplicaModeForInfoUpdate(replicaName string, replicaStatus Backend) bool {
	if replicaStatus.Mode() == types.ModeRW || replicaStatus.Mode() == types.ModeWO {
		return true
	}
	if replicaStatus.Mode() != types.ModeERR {
		e.log.Warnf("Engine found unexpected mode for replica %s with address %s during info update from replica, mark the mode from %v to ERR and continue info update for other replicas",
			replicaName, replicaStatus.Address(), replicaStatus.Mode())
		replicaStatus.SetMode(types.ModeERR)
	}
	return false
}

// inspectReplicaForInfoUpdate validates and inspects an backend as an info source candidate.
//
// Here, "info source" means the backend selected as the source of truth for this update round,
// i.e. the backend whose data may be used to update engine state such as SnapshotMap, Head,
// and ActualSize.
//
// Flow:
//  1. Fetch the backend view via Backend.Get() (ReplicaGet for RAID1, ShardGroupGet for EC).
//  2. If the backend is WO (rebuilding), only check shallow-copy state; do not use it as an info source.
//  3. If the backend is RW, resolve its ancestor (backing image snapshot / oldest snapshot / head)
//     based on current global context (hasBackingImage, hasSnapshot).
func (e *Engine) inspectReplicaForInfoUpdate(replicaName string, replicaStatus Backend, hasBackingImage bool, hasSnapshot bool) (*replicaInspection, bool) {
	view, err := replicaStatus.Get()
	if err != nil {
		e.log.WithError(err).Warnf("Engine failed to get backend %s with address %s, mark the mode from %v to ERR", replicaName, replicaStatus.Address(), replicaStatus.Mode())
		replicaStatus.SetMode(types.ModeERR)
		return nil, false
	}

	if replicaStatus.Mode() == types.ModeWO {
		if err := e.handleWOReplicaDuringInfoUpdate(replicaName, replicaStatus); err != nil {
			e.log.WithError(err).Warn("Skip WO replica during info update")
		}
		return nil, false
	}

	inspection := &replicaInspection{view: view}
	ancestor, foundBackingImage, foundSnapshot, ok := e.resolveReplicaAncestor(replicaName, view, replicaStatus, hasBackingImage, hasSnapshot)
	if !ok {
		return nil, false
	}
	inspection.ancestor = ancestor
	inspection.foundBackingImage = foundBackingImage
	inspection.foundSnapshot = foundSnapshot

	return inspection, true
}

// handleWOReplicaDuringInfoUpdate inspects a rebuilding (WO) RAID1 replica's
// shallow-copy state. WO is RAID1-only - EC volumes do not surface
// rebuild-in-progress at the engine layer (rebuild is driven inside the
// ShardGroup process via ShardGroupShardRebuildStart). The lazy SPDK client
// is constructed inline because this is the only RAID1-specific use of
// ReplicaRebuildingDstShallowCopyCheck and it is not on the Backend
// interface.
func (e *Engine) handleWOReplicaDuringInfoUpdate(replicaName string, replicaStatus Backend) error {
	serviceClient, err := e.newServiceClient(replicaStatus.Address())
	if err != nil {
		return errors.Wrapf(err, "failed to get service client for replica %s during WO shallow-copy check", replicaName)
	}
	defer func() {
		if errClose := serviceClient.Close(); errClose != nil {
			e.log.WithError(errClose).Warnf("Failed to close replica %s client during WO shallow-copy check", replicaName)
		}
	}()

	shallowCopyStatus, err := serviceClient.ReplicaRebuildingDstShallowCopyCheck(replicaName)
	if err != nil {
		return errors.Wrapf(err, "Engine failed to get rebuilding replica %s shallow copy info, will skip this replica and continue info update for other replicas", replicaName)
	}
	if shallowCopyStatus.TotalState == helpertypes.ShallowCopyStateError || shallowCopyStatus.Error != "" {
		replicaStatus.SetMode(types.ModeERR)
		return fmt.Errorf("Engine found rebuilding replica %s error %v during info update from replica, will mark the mode from WO to ERR and continue info update for other replicas", replicaName, shallowCopyStatus.Error)
	}
	// rebuilding replica is not used as info source
	return nil
}

// resolveReplicaAncestor determines the ancestor lvol used to compare backend lineage
// during engine info refresh.
//
// Selection order per backend:
// 1. Backing image snapshot (if the backend has a backing image)
// 2. Oldest snapshot (snapshot with empty Parent)
// 3. Head (when no snapshots exist)
//
// It also enforces cross-backend consistency for this round:
// - If any backend has backing image lineage, backends without backing image lineage are skipped.
// - If any backend has snapshot lineage (and no backing image lineage), backends without snapshots are skipped.
//
// Returns:
// - ancestor: selected lvol for lineage/creation-time comparison.
// - foundBackingImage: true if this backend contributes backing-image lineage.
// - foundSnapshot: true if this backend contributes snapshot lineage.
// - ok: false when the backend should be skipped (inconsistent lineage, missing ancestor, or lookup failure).
func (e *Engine) resolveReplicaAncestor(replicaName string, view *BackendView,
	replicaStatus Backend, hasBackingImage bool, hasSnapshot bool) (ancestor *api.Lvol, foundBackingImage bool, foundSnapshot bool, ok bool) {
	if view.BackingImageName != "" {
		backingImage, err := replicaStatus.BackingImageGet(view.BackingImageName, view.LvsUUID)
		if err != nil {
			e.log.WithError(err).Warnf("Failed to get backing image %s with disk UUID %s from replica %s head parent %s, will mark the mode from %v to ERR and continue info update for other replicas", view.BackingImageName, view.LvsUUID, replicaName, view.Head.Parent, replicaStatus.Mode())
			replicaStatus.SetMode(types.ModeERR)
			return nil, false, false, false
		}
		return backingImage.Snapshot, true, len(view.Snapshots) > 0, true
	}

	if len(view.Snapshots) > 0 {
		if hasBackingImage {
			e.log.Warnf("Engine found replica %s does not have a backing image while other replicas have during info update for other replicas", replicaName)
			return nil, false, false, false
		}
		for _, snapApiLvol := range view.Snapshots {
			if snapApiLvol.Parent == "" || view.Snapshots[snapApiLvol.Parent] == nil {
				return snapApiLvol, false, true, true
			}
		}
		e.log.Warnf("Engine cannot find replica %s ancestor, will skip this replica and continue info update for other replicas", replicaName)
		return nil, false, false, false
	}

	if hasSnapshot {
		e.log.Warnf("Engine found replica %s does not have a snapshot while other replicas have during info update for other replicas", replicaName)
		return nil, false, false, false
	}
	if view.Head == nil {
		e.log.Warnf("Engine found backend %s does not have a head lvol during info update", replicaName)
		return nil, false, false, false
	}
	return view.Head, false, false, true
}

// selectAndApplyEarliestReplicaInfo chooses one replica as the engine info source
// and applies its state to the engine.
//
// From replicas that already passed inspection, it filters candidates by lineage type:
// - backing-image lineage if hasBackingImage is true
// - snapshot lineage if hasBackingImage is false and hasSnapshot is true
// - head lineage otherwise
//
// It then selects the candidate whose chosen ancestor has the earliest CreationTime.
// Once selected, it updates engine state from that replica:
// - e.SnapshotMap
// - e.Head
// - e.ActualSize
//
// If candidate switching happens and ancestor names differ, it emits a warning log.
//
// Notes:
// - Replicas with invalid/unparsable ancestor CreationTime are skipped.
// - If no valid candidate remains, engine state is left unchanged.
func (e *Engine) selectAndApplyEarliestReplicaInfo(replicaViewMap map[string]*BackendView, replicaAncestorMap map[string]*api.Lvol, hasBackingImage bool, hasSnapshot bool) {
	candidateReplicaName := ""
	earliestCreationTime := time.Now()

	for replicaName, ancestorApiLvol := range replicaAncestorMap {
		if !shouldConsiderAncestor(ancestorApiLvol, replicaName, hasBackingImage, hasSnapshot) {
			continue
		}

		creationTime, err := time.Parse(time.RFC3339, ancestorApiLvol.CreationTime)
		if err != nil {
			e.log.WithError(err).Warnf("Failed to parse replica %s ancestor creation time, will skip this replica and continue info update for other replicas: %+v", replicaName, ancestorApiLvol)
			continue
		}
		if !earliestCreationTime.After(creationTime) {
			continue
		}

		earliestCreationTime = creationTime
		e.SnapshotMap = replicaViewMap[replicaName].Snapshots
		e.Head = replicaViewMap[replicaName].Head
		e.ActualSize = replicaViewMap[replicaName].ActualSize

		if candidateReplicaName != "" && candidateReplicaName != replicaName {
			e.logReplicaAncestorSwitch(candidateReplicaName, replicaName, replicaAncestorMap)
		}
		candidateReplicaName = replicaName
	}
}

func shouldConsiderAncestor(ancestor *api.Lvol, replicaName string, hasBackingImage bool, hasSnapshot bool) bool {
	if ancestor == nil {
		return false
	}

	if hasBackingImage {
		return ancestor.Name != types.VolumeHead && !IsReplicaSnapshotLvol(replicaName, ancestor.Name)
	}
	if hasSnapshot {
		return ancestor.Name != types.VolumeHead
	}
	return ancestor.Name == types.VolumeHead
}

func (e *Engine) logReplicaAncestorSwitch(prevReplica string, currReplica string, replicaAncestorMap map[string]*api.Lvol) {
	prevName := replicaAncestorMap[prevReplica].Name
	currName := replicaAncestorMap[currReplica].Name

	prevDisplay := normalizeAncestorNameForLog(e, prevName)
	currDisplay := normalizeAncestorNameForLog(e, currName)

	if prevDisplay != currDisplay {
		e.log.Warnf("Comparing with replica %s ancestor %s, replica %s has a different and earlier ancestor %s, will update info from this replica",
			prevReplica, prevName, currReplica, currName)
	}
}

func normalizeAncestorNameForLog(e *Engine, name string) string {
	if !types.IsBackingImageSnapLvolName(name) {
		return name
	}
	backingImageName, _, err := ExtractBackingImageAndDiskUUID(name)
	if err != nil {
		e.log.WithError(err).Warnf("BUG: ancestor name %v is from backingImage.Snapshot lvol name, it should be a valid backing image lvol name", name)
		return name
	}
	return backingImageName
}

func (e *Engine) validateAndUpdateReplicaNvme(replicaName string, bdev *spdktypes.BdevInfo) (types.Mode, error) {
	if bdev == nil {
		return types.ModeERR, fmt.Errorf("cannot find a bdev for replica %s", replicaName)
	}

	if err := validateReplicaBdevSize(e, replicaName, bdev); err != nil {
		return types.ModeERR, err
	}

	nvmeInfo, err := validateAndGetSingleNvmeInfo(replicaName, bdev)
	if err != nil {
		return types.ModeERR, err
	}
	if err := validateNvmeTransport(replicaName, bdev.Name, nvmeInfo); err != nil {
		return types.ModeERR, err
	}

	replicaStatus := e.backends[replicaName]
	if err := validateReplicaAddress(replicaName, bdev.Name, replicaStatus.Address(), nvmeInfo); err != nil {
		return types.ModeERR, err
	}
	if err := validateControllerName(replicaName, bdev.Name, replicaStatus.BdevName()); err != nil {
		return types.ModeERR, err
	}

	return replicaStatus.Mode(), nil
}

// ensureRebuildingReplicaSize checks the dst replica's spec size against the engine spec size
// before the NVMe bdev is connected. If the replica is smaller (e.g. created before a volume
// expansion), it is expanded in place so that only a single connectNVMfBdev call is needed.
// Returns an error if the replica is larger than the engine spec size.
func (e *Engine) ensureRebuildingReplicaSize(dstReplicaServiceCli *client.SPDKClient, replicaName string) error {
	replica, err := dstReplicaServiceCli.ReplicaGet(replicaName)
	if err != nil {
		return errors.Wrapf(err, "failed to get rebuilding replica %s info before size check", replicaName)
	}

	if replica.SpecSize == e.SpecSize {
		return nil
	}
	if replica.SpecSize > e.SpecSize {
		return fmt.Errorf("rebuilding replica %s size %d exceeds engine %s spec size %d",
			replicaName, replica.SpecSize, e.Name, e.SpecSize)
	}

	e.log.Infof("Rebuilding replica %s size %d is smaller than engine %s spec size %d, expanding before connecting",
		replicaName, replica.SpecSize, e.Name, e.SpecSize)
	if err := dstReplicaServiceCli.ReplicaExpand(replicaName, e.SpecSize); err != nil {
		return errors.Wrapf(err, "failed to expand rebuilding replica %s to engine %s spec size %d", replicaName, e.Name, e.SpecSize)
	}
	return nil
}

func validateReplicaBdevSize(e *Engine, replicaName string, bdev *spdktypes.BdevInfo) error {
	bdevSpecSize := bdev.NumBlocks * uint64(bdev.BlockSize)
	if e.SpecSize != bdevSpecSize {
		return fmt.Errorf(
			"found mismatching between replica bdev %s spec size %d and the engine %s spec size %d during replica %s mode validation",
			bdev.Name, bdevSpecSize, e.Name, e.SpecSize, replicaName,
		)
	}
	return nil
}

func validateAndGetSingleNvmeInfo(replicaName string, bdev *spdktypes.BdevInfo) (spdktypes.NvmeNamespaceInfo, error) {
	if spdktypes.GetBdevType(bdev) != spdktypes.BdevTypeNvme {
		return spdktypes.NvmeNamespaceInfo{}, fmt.Errorf(
			"found bdev type %v rather than %v during replica %s mode validation",
			spdktypes.GetBdevType(bdev), spdktypes.BdevTypeNvme, replicaName,
		)
	}
	if bdev.DriverSpecific.Nvme == nil || len(*bdev.DriverSpecific.Nvme) != 1 {
		return spdktypes.NvmeNamespaceInfo{}, fmt.Errorf(
			"found zero or multiple NVMe info in a NVMe base bdev %v during replica %s mode validation",
			bdev.Name, replicaName,
		)
	}
	return (*bdev.DriverSpecific.Nvme)[0], nil
}

func validateNvmeTransport(replicaName, bdevName string, nvmeInfo spdktypes.NvmeNamespaceInfo) error {
	if !strings.EqualFold(string(nvmeInfo.Trid.Trtype), string(spdktypes.NvmeTransportTypeTCP)) {
		return fmt.Errorf(
			"found invalid transport type %s in a remote NVMe base bdev %s during replica %s mode validation",
			nvmeInfo.Trid.Trtype, bdevName, replicaName,
		)
	}
	if !strings.EqualFold(string(nvmeInfo.Trid.Adrfam), string(spdktypes.NvmeAddressFamilyIPv4)) &&
		!strings.EqualFold(string(nvmeInfo.Trid.Adrfam), string(spdktypes.NvmeAddressFamilyIPv6)) {
		return fmt.Errorf(
			"found invalid address family %s in a remote NVMe base bdev %s during replica %s mode validation",
			nvmeInfo.Trid.Adrfam, bdevName, replicaName,
		)
	}
	return nil
}

func validateReplicaAddress(replicaName, bdevName, expectedAddr string, nvmeInfo spdktypes.NvmeNamespaceInfo) error {
	actualAddr := net.JoinHostPort(nvmeInfo.Trid.Traddr, nvmeInfo.Trid.Trsvcid)
	if expectedAddr != actualAddr {
		return fmt.Errorf(
			"found mismatching between replica bdev %s address %s and the NVMe bdev actual address %s during replica %s mode validation",
			bdevName, expectedAddr, actualAddr, replicaName,
		)
	}
	return nil
}

func validateControllerName(replicaName, bdevName, namespaceBdevName string) error {
	controllerName := helperutil.GetNvmeControllerNameFromNamespaceName(namespaceBdevName)
	if controllerName != replicaName {
		return fmt.Errorf(
			"found unexpected the NVMe bdev controller name %s (bdev name %s) during replica %s mode validation",
			controllerName, bdevName, replicaName,
		)
	}
	return nil
}

// SetReplicaAdder replaces the ReplicaAdder used by ReplicaAdd.
// For testing, pass a *MockReplicaAdder. Pass nil to restore production behavior.
func (e *Engine) SetReplicaAdder(adder ReplicaAdder) {
	e.Lock()
	defer e.Unlock()
	if adder == nil {
		e.replicaAdder = &realReplicaAdder{e: e}
	} else {
		// If substituting a MockReplicaAdder, inject the real adder for fallback.
		if m, ok := adder.(*MockReplicaAdder); ok && m.Real == nil {
			m.Real = &realReplicaAdder{e: e}
		}
		e.replicaAdder = adder
	}
}

// SetReplicaAddFinishUnlockedHook injects (or clears) the regression-guard
// hook for the 3-phase lock pattern in replicaAddFinish. See the field comment
// on replicaAddFinishUnlockedHook for details. Pass nil to clear.
func (e *Engine) SetReplicaAddFinishUnlockedHook(hook func()) {
	e.Lock()
	defer e.Unlock()
	e.replicaAddFinishUnlockedHook = hook
}

func GetBackendReplicaURL(address string) string {
	return "tcp://" + address
}

// ensureNvmeTcpTargetForRestore creates a temporary NVMe-TCP target if the engine does not
// already have one (e.g. engines with Frontend = ""). Called by EngineFrontend before
// connecting its restore initiator so that the target address is available.
func (e *Engine) ensureNvmeTcpTargetForRestore(spdkClient *spdkclient.Client, superiorPortAllocator *commonbitmap.Bitmap) error {
	e.Lock()
	defer e.Unlock()

	if e.NvmeTcpTarget.IP != "" && e.NvmeTcpTarget.Port != 0 {
		return nil // target already present (e.g. from a prior partial restore attempt)
	}

	e.log.Info("Creating temporary NVMe-TCP target for backup restore")
	if err := e.createNVMeTCPTarget(spdkClient, superiorPortAllocator, 1, NvmeTCPANAStateOptimized); err != nil {
		if relErr := e.releasePorts(superiorPortAllocator); relErr != nil {
			e.log.WithError(relErr).Warn("Failed to release ports after temporary NVMe-TCP target creation failure")
		}
		e.NvmeTcpTarget.IP = ""
		e.NvmeTcpTarget.Nguid = ""
		e.NvmeTcpTarget.Nqn = ""
		return errors.Wrap(err, "failed to create temporary NVMe-TCP target for backup restore")
	}
	return nil
}

// getRaidBdevCreateUUID returns the UUID for creating the RAID bdev. A shared
// block engine uses a UUID derived from the volume name, since SPDK refuses to
// restore a ptpl file that was saved for a bdev with a different UUID. Other
// engines let SPDK generate one.
func (e *Engine) getRaidBdevCreateUUID() string {
	if !e.SharedBlock {
		return ""
	}
	return getStableVolumeRaidUUID(e.VolumeName)
}

// getReservationPtplDir returns the directory holding the ptpl files of a
// shared block engine target, or empty for other engines.
func (e *Engine) getReservationPtplDir() string {
	if !e.SharedBlock || e.sharedBlockState.metadataDir == "" {
		return ""
	}
	return getVolumeReservationPtplDir(e.sharedBlockState.metadataDir, e.VolumeName)
}

func getVolumeReservationPtplDir(metadataDir, volumeName string) string {
	return filepath.Join(metadataDir, reservationPtplSubDir, volumeName)
}

// isValidReservationPtplPathComponent returns whether the name can be used as
// a single component of the path of a ptpl file without escaping its directory,
// e.g., it is not empty, "." or "..", and contains no separator such as "/".
func isValidReservationPtplPathComponent(name string) bool {
	return name != "" && name != "." && name != ".." && !strings.ContainsRune(name, filepath.Separator)
}

// getReservationPtplFile returns the file SPDK persists the NVMe reservation
// state of a shared block engine target to, or empty for other engines. Each
// lifetime of the volume and each epoch of the state has its own file.
func (e *Engine) getReservationPtplFile() string {
	dir := e.getReservationPtplDir()
	if dir == "" {
		return ""
	}
	return filepath.Join(dir, fmt.Sprintf("%s-%d.json", e.sharedBlockState.volumeUID, e.sharedBlockState.reservationEpoch))
}

// cleanupVolumeReservationPtplFiles removes the ptpl files of a shared block
// volume. It is required only when the volume is deleted, as the files are the
// latest reservation state when the engine is recreated, e.g., after an error.
func cleanupVolumeReservationPtplFiles(metadataDir, volumeName string) error {
	dir := getVolumeReservationPtplDir(metadataDir, volumeName)
	if err := os.RemoveAll(dir); err != nil {
		return errors.Wrapf(err, "failed to remove reservation ptpl files of volume %s", volumeName)
	}
	logrus.Infof("Removed reservation ptpl files of volume %s in %s", volumeName, dir)
	return nil
}

// prepareReservationPtplFile gets the ptpl file of a shared block engine target
// ready for SPDK to restore before the namespace is added.
//
// SPDK writes the file first and the state is synced to the cluster later, so a
// valid local file of the current epoch is never older than the state the
// manager passes, and is kept. It exists if the engine is recreated on the same
// node, e.g., after an instance manager crash. Otherwise, the file is rebuilt
// from the state the manager passes. That includes an empty file: SPDK empties
// it when the hosts disable persistence, but also truncates it right before
// writing a new state, so a crash may leave it empty while a persisted
// reservation is active. The synced state is empty as well once the hosts
// disabled persistence. A synced state SPDK cannot restore fails the target
// instead. Files of other epochs are stale and removed.
func (e *Engine) prepareReservationPtplFile(ptplFile string) error {
	bdevUUID := getStableVolumeRaidUUID(e.VolumeName)

	if err := e.removeStaleReservationPtplFiles(ptplFile); err != nil {
		return err
	}

	data, err := os.ReadFile(ptplFile)
	if err != nil && !os.IsNotExist(err) {
		return errors.Wrapf(err, "failed to read reservation ptpl file %s for engine %s", ptplFile, e.Name)
	}
	if err == nil {
		_, parseErr := parseReservationPtplData(data, bdevUUID)
		if parseErr == nil {
			e.log.Infof("Restoring reservation state of epoch %v from local ptpl file %s", e.sharedBlockState.reservationEpoch, ptplFile)
			return nil
		}
		// An empty or partial file may be left by a crash in the middle of a
		// write. Fall back to the synced state, which is better than
		// discarding the state.
		e.log.WithError(parseErr).Warnf("Replacing local reservation ptpl file %s that SPDK cannot restore with the synced state", ptplFile)
	}

	seed, err := reservationStateToPtplData(e.sharedBlockState.reservationSeed, bdevUUID)
	if err != nil {
		return errors.Wrapf(err, "failed to encode reservation state for engine %s", e.Name)
	}
	if seed != nil {
		// The synced state is always reported from a valid file, so an invalid
		// one is corrupted. Exposing the target without it would let hosts the
		// reservation fences write.
		if _, err := parseReservationPtplData(seed, bdevUUID); err != nil {
			return errors.Wrapf(err, "invalid synced reservation state for engine %s", e.Name)
		}
	}
	if seed == nil {
		if err := os.Remove(ptplFile); err != nil && !os.IsNotExist(err) {
			return errors.Wrapf(err, "failed to remove reservation ptpl file %s for engine %s", ptplFile, e.Name)
		}
		return nil
	}

	if err := writeFileAtomically(ptplFile, seed); err != nil {
		return errors.Wrapf(err, "failed to write reservation ptpl file %s for engine %s", ptplFile, e.Name)
	}
	e.log.Infof("Restoring reservation state of epoch %v with %d registrants from the synced state", e.sharedBlockState.reservationEpoch, len(e.sharedBlockState.reservationSeed.Registrants))
	return nil
}

// removeStaleReservationPtplFiles removes the files of the volume other than
// the ptpl file of the current lifetime and epoch.
func (e *Engine) removeStaleReservationPtplFiles(ptplFile string) error {
	entries, err := os.ReadDir(filepath.Dir(ptplFile))
	if err != nil {
		return errors.Wrapf(err, "failed to list reservation ptpl files for engine %s", e.Name)
	}
	for _, entry := range entries {
		file := filepath.Join(filepath.Dir(ptplFile), entry.Name())
		if file == ptplFile {
			continue
		}
		if err := os.RemoveAll(file); err != nil {
			return errors.Wrapf(err, "failed to remove stale reservation ptpl file %s for engine %s", file, e.Name)
		}
		e.log.Infof("Removed stale reservation ptpl file %s", file)
	}
	return nil
}

// getReservationState returns the reservation state SPDK persists in the ptpl
// file of a shared block engine target, or nil if it is unknown, e.g., the
// engine is not a shared block engine or SPDK is writing the file. An unknown
// state keeps the synced one, which is restored if the engine is recreated.
func (e *Engine) getReservationState() *spdkrpc.ReservationState {
	ptplFile := e.getReservationPtplFile()
	if ptplFile == "" {
		return nil
	}

	data, err := os.ReadFile(ptplFile)
	if err != nil {
		if os.IsNotExist(err) {
			return &spdkrpc.ReservationState{Epoch: e.sharedBlockState.reservationEpoch, Registrants: []*spdkrpc.ReservationRegistrant{}}
		}
		return nil
	}
	// An empty file is unknown as well. SPDK empties it when the hosts disable
	// persistence, but also truncates it right before writing a new state, so
	// a crash may leave it empty while a persisted reservation is active.
	record, err := parseReservationPtplData(data, getStableVolumeRaidUUID(e.VolumeName))
	if err != nil {
		return nil
	}
	return reservationPtplRecordToState(record, e.sharedBlockState.reservationEpoch)
}

// RegisterFrontend records how to suspend an engine frontend of the shared
// block engine. An engine frontend registers before it connects to the engine
// target and periodically afterwards, so that the registration survives an
// engine restart and follows an engine frontend address change. It is rejected
// while the engine frontends are suspended, so that no host can connect then.
// It also allows new connections to the engine target if allowing them failed
// after a suspension.
func (e *Engine) RegisterFrontend(spdkClient *spdkclient.Client, name, address, hostNQN string) error {
	if !e.SharedBlock {
		return errors.Errorf("engine %s is not a shared block engine", e.Name)
	}

	allowNewConnections := func() error {
		e.RLock()
		nqn := ""
		if e.NvmeTcpTarget != nil {
			nqn = e.NvmeTcpTarget.Nqn
		}
		e.RUnlock()
		if nqn == "" {
			// A recreated engine target allows new connections.
			return nil
		}
		if _, err := sharedBlockNvmfSubsystemAllowAnyHost(spdkClient, nqn, true); err != nil {
			return err
		}
		e.log.Infof("Allowed new connections to engine %s rejected by the previous suspension", e.Name)
		return nil
	}
	changed, err := e.sharedBlockState.frontends.register(name, address, hostNQN, allowNewConnections)
	if err != nil {
		return errors.Wrapf(err, "cannot register engine frontend %s to engine %s", name, e.Name)
	}
	if changed {
		e.log.Infof("Registered engine frontend %s at %s with host NQN %s", name, address, hostNQN)
	}
	return nil
}

// withSharedBlockFrontendsSuspended runs work while the engine frontends on
// all connected hosts are suspended, so that no host can write to the engine
// target.
// callerName is the engine frontend requesting the work, which has suspended
// itself, or empty if there is none. The engine target rejects new connections
// throughout, so a host that is not connected, e.g., one whose engine frontend
// is deleted or not registered yet after an engine restart, cannot connect and
// write. Before running work, it verifies that every host connected to the
// engine target belongs to a suspended engine frontend, and fails otherwise. It
// does not run work either if ctx is done, as the requester may no longer wait
// for it, e.g., the caller may resume itself after its request times out. work
// should acquire the engine lock by itself, as it is not held while the engine
// frontends are called.
func (e *Engine) withSharedBlockFrontendsSuspended(ctx context.Context, spdkClient *spdkclient.Client, callerName string, noFlush, noLockFS bool, work func() error) (err error) {
	frontends, err := e.sharedBlockState.frontends.startFreezing()
	if err != nil {
		return errors.Wrapf(err, "engine %s", e.Name)
	}
	defer e.sharedBlockState.frontends.stopFreezing()

	e.RLock()
	// A pending engine may expose the target right after the check below.
	if e.State == types.InstanceStatePending {
		e.RUnlock()
		return fmt.Errorf("cannot suspend engine frontends of engine %s while its creation is pending", e.Name)
	}
	nqn := ""
	if e.NvmeTcpTarget != nil {
		nqn = e.NvmeTcpTarget.Nqn
	}
	e.RUnlock()
	if nqn == "" {
		// No host can write without the engine target.
		return work()
	}

	// Reject new connections before the connected hosts are queried, so that
	// they are the only ones that can write until the work is done. Until new
	// connections are allowed again, the next engine frontend registration
	// allows them, as the rejection may take effect even if the call fails.
	e.sharedBlockState.frontends.setNewConnectionsRejected(true)
	if _, err := sharedBlockNvmfSubsystemAllowAnyHost(spdkClient, nqn, false); err != nil {
		return errors.Wrapf(err, "failed to reject new connections to engine %s before suspending engine frontends", e.Name)
	}
	defer func() {
		if _, err := sharedBlockNvmfSubsystemAllowAnyHost(spdkClient, nqn, true); err != nil {
			e.log.WithError(err).Errorf("Failed to allow new connections to engine %s after the work, will allow them on the next engine frontend registration", e.Name)
			return
		}
		e.sharedBlockState.frontends.setNewConnectionsRejected(false)
	}()

	connectedHosts, err := getConnectedHostNQNs(spdkClient, nqn)
	if err != nil {
		return errors.Wrapf(err, "failed to get the hosts connected to engine %s before suspending engine frontends", e.Name)
	}

	frozenHosts := map[string]bool{}
	if caller := frontends[callerName]; caller != nil {
		frozenHosts[caller.hostNQN] = true
	}
	delete(frontends, callerName)

	suspended, err := e.suspendFrontends(frontends, connectedHosts, noFlush, noLockFS)
	defer e.resumeFrontends(suspended)
	if err != nil {
		return err
	}
	for _, frontend := range suspended {
		frozenHosts[frontend.hostNQN] = true
	}

	// A host may have connected right before new connections were rejected.
	connectedHosts, err = getConnectedHostNQNs(spdkClient, nqn)
	if err != nil {
		return errors.Wrapf(err, "failed to get the hosts connected to engine %s after suspending engine frontends", e.Name)
	}
	for hostNQN := range connectedHosts {
		if !frozenHosts[hostNQN] {
			return errors.Errorf("host %s is connected to engine %s without a suspended engine frontend", hostNQN, e.Name)
		}
	}

	if err := ctx.Err(); err != nil {
		return errors.Wrapf(err, "cancelled the work of engine %s after suspending engine frontends", e.Name)
	}
	return work()
}

// withSharedBlockFreezeExclusion runs work while the engine frontends are
// marked as being suspended without suspending them, so that no suspension,
// e.g., of a snapshot, can start and resume them during the work.
func (e *Engine) withSharedBlockFreezeExclusion(work func() error) error {
	if _, err := e.sharedBlockState.frontends.startFreezing(); err != nil {
		return errors.Wrapf(err, "engine %s", e.Name)
	}
	defer e.sharedBlockState.frontends.stopFreezing()

	return work()
}

// suspendFrontends suspends the engine frontends of the connected hosts in
// parallel and returns the suspended ones. The engine frontends of the other
// hosts, e.g., deleted or unreachable ones, are skipped without a request that
// may wait for the timeout, as these hosts cannot connect and write while new
// connections are rejected. Any failure fails the suspension, and the caller
// should resume the returned engine frontends.
func (e *Engine) suspendFrontends(frontends map[string]*registeredFrontend, connectedHosts map[string]bool, noFlush, noLockFS bool) (map[string]*registeredFrontend, error) {
	var (
		lock      sync.Mutex
		wg        sync.WaitGroup
		suspended = map[string]*registeredFrontend{}
		failures  []string
	)
	for name, frontend := range frontends {
		if !connectedHosts[frontend.hostNQN] {
			e.log.Infof("Skipped suspending engine frontend %s at %s, as its host %s is not connected", name, frontend.address, frontend.hostNQN)
			continue
		}
		wg.Add(1)
		go func(name string, frontend *registeredFrontend) {
			defer wg.Done()

			err := e.callFrontend(frontend.address, func(c *client.SPDKClient) error {
				suspendErr := c.EngineFrontendSuspendWithOptions(name, noFlush, noLockFS)
				if grpcstatus.Code(errors.UnwrapAll(suspendErr)) == grpccodes.DeadlineExceeded {
					// The suspension may still complete after the request timed
					// out, and nothing else would resume it.
					if resumeErr := c.EngineFrontendResume(name); resumeErr != nil {
						e.log.WithError(resumeErr).Warnf("Failed to resume engine frontend %s at %s after the suspension timed out", name, frontend.address)
					}
				}
				return suspendErr
			})

			lock.Lock()
			defer lock.Unlock()
			if err == nil {
				suspended[name] = frontend
				return
			}
			failures = append(failures, errors.Wrapf(err, "failed to suspend engine frontend %s at %s", name, frontend.address).Error())
		}(name, frontend)
	}
	wg.Wait()

	if len(failures) > 0 {
		sort.Strings(failures)
		return suspended, errors.Errorf("failed to suspend engine frontends of engine %s: %v", e.Name, failures)
	}
	return suspended, nil
}

// resumeFrontends resumes the engine frontends in parallel. A failure is only
// logged, as the result of the work does not depend on it.
func (e *Engine) resumeFrontends(frontends map[string]*registeredFrontend) {
	var wg sync.WaitGroup
	for name, frontend := range frontends {
		wg.Add(1)
		go func(name string, frontend *registeredFrontend) {
			defer wg.Done()

			if err := e.callFrontend(frontend.address, func(c *client.SPDKClient) error {
				return c.EngineFrontendResume(name)
			}); err != nil {
				e.log.WithError(err).Errorf("Failed to resume engine frontend %s at %s", name, frontend.address)
			}
		}(name, frontend)
	}
	wg.Wait()
}

func (e *Engine) callFrontend(address string, call func(*client.SPDKClient) error) error {
	c, err := e.newServiceClient(address)
	if err != nil {
		return grpcstatus.Errorf(grpccodes.Unavailable, "failed to create SPDK client for %s: %v", address, err)
	}
	defer func() {
		if errClose := c.Close(); errClose != nil {
			e.log.WithError(errClose).Warnf("Failed to close SPDK client for %s", address)
		}
	}()
	return call(c)
}

// buildSharedBlockReplicaAddFrontendSuspendResumeWrapper builds the
// replicaAddFrontendSuspendResumeWrapper of a replica add of the shared block
// engine, which suspends the engine frontends on all hosts. Like
// buildGRPCReplicaAddFrontendSuspendResumeWrapper, the snapshot step does not
// run the work unless they are suspended, and the finish step proceeds without
// the suspension if it fails, including during the engine deletion. The finish
// step waits for another suspension instead, as the engine frontends may be
// resumed during the work otherwise. For the same reason, no suspension can
// start while it proceeds without the suspension.
// ctx is the context of the request, which only the snapshot step runs in.
// getSPDKClient returns the current SPDK client, as the finish step runs after
// the shallow copy, which may outlive the client of the request.
func (e *Engine) buildSharedBlockReplicaAddFrontendSuspendResumeWrapper(ctx context.Context, getSPDKClient func() *spdkclient.Client) replicaAddFrontendSuspendResumeWrapper {
	return func(work func() error, suspendRequired bool) error {
		if suspendRequired {
			return e.withSharedBlockFrontendsSuspended(ctx, getSPDKClient(), "", true, true, work)
		}

		workStarted := false
		err := retrygo.New(
			retrygo.UntilSucceeded(),
			retrygo.Delay(sharedBlockFreezingRetryInterval),
			retrygo.DelayType(retrygo.FixedDelay),
			retrygo.LastErrorOnly(true),
			retrygo.RetryIf(func(err error) bool {
				return !workStarted && errors.Is(err, ErrSharedBlockFrontendsFreezing)
			}),
			retrygo.OnRetry(func(_ uint, err error) {
				e.log.WithError(err).Warn("Engine frontends are being suspended, will retry suspending them before replica add work")
			}),
		).Do(func() error {
			startWork := func() error {
				workStarted = true
				return work()
			}
			err := e.withSharedBlockFrontendsSuspended(context.Background(), getSPDKClient(), "", true, true, startWork)
			if workStarted || errors.Is(err, ErrSharedBlockFrontendsFreezing) {
				return err
			}
			if !errors.Is(err, ErrSharedBlockEngineDeleting) {
				e.log.WithError(err).Warn("Failed to suspend engine frontends before replica add work, proceeding without suspension")
				err = e.withSharedBlockFreezeExclusion(startWork)
				if workStarted || !errors.Is(err, ErrSharedBlockEngineDeleting) {
					return err
				}
			}
			// No suspension can start during the deletion, so no exclusion is
			// needed.
			e.log.WithError(err).Warn("Engine is being deleted, proceeding without suspension before replica add work")
			return startWork()
		})
		return retryLastError(err)
	}
}
