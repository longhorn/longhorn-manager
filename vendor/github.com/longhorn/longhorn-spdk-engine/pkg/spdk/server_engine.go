package spdk

import (
	"context"
	"fmt"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"
	"google.golang.org/protobuf/types/known/emptypb"

	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/longhorn/types/pkg/generated/spdkrpc"

	"github.com/longhorn/longhorn-spdk-engine/pkg/api"
	"github.com/longhorn/longhorn-spdk-engine/pkg/types"
	"github.com/longhorn/longhorn-spdk-engine/pkg/util"
)

// EngineCreate creates an engine
func (s *Server) EngineCreate(ctx context.Context, req *spdkrpc.EngineCreateRequest) (ret *spdkrpc.Engine, err error) {
	if req.Name == "" {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "engine name is required")
	}
	if req.VolumeName == "" {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "engine volume name is required")
	}
	if req.SpecSize == 0 {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "engine spec size is required")
	}
	// Without the volume UID, a new volume with the same name would restore the
	// reservation state of a deleted volume.
	if req.SharedBlock && (req.Reservation == nil || req.Reservation.VolumeUid == "") {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "reservation state with the volume UID is required for a shared block engine")
	}
	// Both are components of the path of the ptpl file.
	if req.SharedBlock {
		for _, name := range []string{req.VolumeName, req.Reservation.VolumeUid} {
			if !isValidReservationPtplPathComponent(name) {
				return nil, grpcstatus.Errorf(grpccodes.InvalidArgument, "invalid volume name or UID %q for a shared block engine", name)
			}
		}
	}

	s.Lock()

	e, ok := s.engineMap[req.Name]
	if ok {
		s.Unlock()
		return nil, grpcstatus.Errorf(grpccodes.AlreadyExists, "engine %v already exists", req.Name)
	}

	if e == nil {
		e = NewEngine(req.Name, req.VolumeName, req.Frontend, s.ipFamily, req.SpecSize, s.updateChs[types.InstanceTypeEngine], req.SnapshotMaxCount, s.newServiceClient,
			req.SharedBlock, s.metadataDir)
		if req.SharedBlock {
			e.sharedBlockState.reservationEpoch = req.Reservation.Epoch
			e.sharedBlockState.reservationSeed = req.Reservation
			e.sharedBlockState.volumeUID = req.Reservation.VolumeUid
		}
		s.engineMap[req.Name] = e
	}

	spdkClient := s.spdkClient
	s.Unlock()

	backendFactory, err := selectBackendFactory(req.DataLayoutType, s.newServiceClient)
	if err != nil {
		return nil, err
	}

	return e.Create(spdkClient, req.ReplicaAddressMap, req.PortCount, s.portAllocator, req.SalvageRequested, backendFactory)
}

// selectBackendFactory is the only place the server-layer translates the
// EngineCreateRequest.DataLayoutType discriminator into an Backend
// implementation. Once Engine.backends is populated, the engine never
// re-reads the layout.
func selectBackendFactory(layout spdkrpc.DataLayoutType, newServiceClient ServiceClientFactory) (BackendFactory, error) {
	switch layout {
	case spdkrpc.DataLayoutType_DATA_LAYOUT_TYPE_REPLICATED:
		return func(name, address string) Backend {
			return newReplicaBackend(name, address, newServiceClient)
		}, nil
	case spdkrpc.DataLayoutType_DATA_LAYOUT_TYPE_SHARDED:
		return func(name, address string) Backend {
			return newShardGroupBackend(name, address, newServiceClient)
		}, nil
	default:
		return nil, grpcstatus.Errorf(grpccodes.InvalidArgument, "unsupported data_layout_type %v", layout)
	}
}

func (s *Server) EngineSnapshotMaxCountSet(ctx context.Context, req *spdkrpc.EngineSnapshotMaxCountSetRequest) (ret *emptypb.Empty, err error) {
	if req.Name == "" {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "engine name is required")
	}

	s.RLock()
	e := s.engineMap[req.Name]
	s.RUnlock()

	if e == nil {
		return nil, grpcstatus.Errorf(grpccodes.NotFound, "cannot find engine %v for snapshot max count update", req.Name)
	}

	e.SetSnapshotMaxCount(req.Count)
	return &emptypb.Empty{}, nil
}

// EngineDelete deletes an engine
func (s *Server) EngineDelete(ctx context.Context, req *spdkrpc.EngineDeleteRequest) (ret *emptypb.Empty, err error) {
	s.RLock()
	spdkClient := s.spdkClient
	e := s.engineMap[req.Name]
	s.RUnlock()

	defer func() {
		if err == nil {
			s.Lock()
			delete(s.engineMap, req.Name)
			restoreEF := s.restoreFrontendMap[req.Name]
			if restoreEF != nil {
				// Deleting the engine also deletes the SPDK target that the
				// stale restore data path pointed at. Signal the teardown so
				// it finishes and drops the entry; see teardownRestoreFrontend
				// for what it still attempts after the stop.
				restoreEF.signalStop()
			}
			s.Unlock()

			if restoreEF != nil {
				s.waitForRestoreTeardown(req.Name, restoreEF)
			}
		}
	}()

	if e != nil {
		if err := e.Delete(spdkClient, s.portAllocator); err != nil {
			return nil, err
		}
	}

	return &emptypb.Empty{}, nil
}

// waitForRestoreTeardown waits, bounded by restoreTeardownWaitTimeout, for
// the restore data path teardown of a deleted engine to end, then drops the
// restore frontend entry so a recreated engine can restore again.
//
// The wait is needed because signalStop cannot interrupt an attempt that is
// already inside the disconnect. That disconnect targets the volume NQN and
// the dm device named after the volume, both of which a recreated engine's
// restore or frontend would reuse. The restore frontend entry must therefore
// stay registered, blocking new restores and frontend creates for the volume,
// until the attempt has ended.
//
// If the wait expires, the entry is left registered on purpose. The teardown
// goroutine unregisters it when its running operation ends (see the engine
// deleted bullet of teardownRestoreFrontend's doc), so the entry blocks new
// restores and frontend creates for exactly as long as the stale disconnect
// can still reach them. Removing it here on expiry would reopen the window in
// the one case this wait exists for, a disconnect stuck in the kernel.
//
// The caller must not hold the server lock: unregisterRestoreFrontend takes
// it before restoreTeardownDone is closed.
func (s *Server) waitForRestoreTeardown(engineName string, restoreEF *EngineFrontend) {
	select {
	case <-restoreEF.restoreTeardownDone:
	case <-time.After(restoreTeardownWaitTimeout):
		logrus.WithFields(logrus.Fields{
			"engine":         engineName,
			"volume":         restoreEF.VolumeName,
			"nqn":            restoreEF.VolumeNQN,
			"enginefrontend": restoreEF.Name,
		}).Warnf("Restore data path teardown is still in progress %v after the engine deletion; the volume keeps rejecting restores and frontend creates until it ends", restoreTeardownWaitTimeout)
		return
	}

	s.Lock()
	// The teardown goroutine has already unregistered itself on every
	// engine-deleted exit. The entry is still here only if the teardown gave
	// up before the deletion; drop it so the recreated engine can restore.
	// Identity check: a newer restore may have registered in between.
	if s.restoreFrontendMap[engineName] == restoreEF {
		delete(s.restoreFrontendMap, engineName)
	}
	s.Unlock()
}

// EngineGet returns a specific engine
func (s *Server) EngineExpand(ctx context.Context, req *spdkrpc.EngineExpandRequest) (ret *emptypb.Empty, err error) {
	if req.Name == "" {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "engine name is required")
	}

	s.RLock()
	e := s.engineMap[req.Name]
	spdkClient := s.spdkClient
	s.RUnlock()

	if e == nil {
		return nil, grpcstatus.Errorf(grpccodes.NotFound, "cannot find engine %v for expansion", req.Name)
	}

	if types.IsUblkFrontend(e.Frontend) {
		return nil, grpcstatus.Errorf(grpccodes.Unimplemented, "cannot expand ublk frontend engine %v", req.Name)
	}

	// EC volumes take the backend-reset path because ShardGroupExpand has
	// already driven the backend resize against the ShardGroup process;
	// RAID1 expands its replicas and grows its RAID bdev in place, without
	// tearing it down. Like the V1 engine controller, RAID1 returns once the
	// expansion has started, and the caller waits until the engine no longer
	// reports IsExpanding. The engine itself remains layout-blind - the
	// dispatch is decided here by inspecting which Backend implementation
	// EngineCreate's factory populated. EngineExpandRequest does not
	// currently carry DataLayoutType, so this inference is the substitute
	// for req.data_layout_type.
	if isShardedEngine(e) {
		err = e.ExpandViaBackendReset(spdkClient, req.Size)
	} else {
		err = e.StartExpand(spdkClient, req.Size)
	}
	if err != nil {
		return nil, toExpansionGRPCError(err, "failed to expand engine %v", req.Name)
	}

	return &emptypb.Empty{}, nil
}

// isShardedEngine reports whether the engine's backends are
// shardGroupBackend (EC layout). This is the only place server_engine.go
// peers into Backend concrete types, and it does so to preserve the
// "engine.go knows no layout" invariant: the layout is read from what
// EngineCreate's factory already populated, not from a layout field on
// Engine. This dispatch site is expected to be removed once
// Engine.ExpandViaBackendReset covers both layouts.
func isShardedEngine(e *Engine) bool {
	e.RLock()
	defer e.RUnlock()
	for _, u := range e.backends {
		if _, ok := u.(*shardGroupBackend); ok {
			return true
		}
	}
	return false
}

// EngineExpandPrecheck checks if expansion is required for an engine. The engine spec size should be updated before precheck.
func (s *Server) EngineExpandPrecheck(ctx context.Context, req *spdkrpc.EngineExpandPrecheckRequest) (*spdkrpc.EngineExpandPrecheckResponse, error) {
	if req.Name == "" {
		return &spdkrpc.EngineExpandPrecheckResponse{
			ExpansionRequired: false,
		}, grpcstatus.Error(grpccodes.InvalidArgument, "engine name is required")
	}

	s.RLock()
	e := s.engineMap[req.Name]
	spdkClient := s.spdkClient
	s.RUnlock()

	if e == nil {
		return &spdkrpc.EngineExpandPrecheckResponse{}, grpcstatus.Errorf(grpccodes.NotFound, "cannot find engine %v for expansion", req.Name)
	}

	requireExpansion, err := e.ExpandPrecheck(spdkClient, req.Size)
	if err != nil {
		return &spdkrpc.EngineExpandPrecheckResponse{
			ExpansionRequired: false,
		}, toExpansionGRPCError(err, "failed to precheck expand engine %v", req.Name)
	}

	return &spdkrpc.EngineExpandPrecheckResponse{
		ExpansionRequired: requireExpansion,
	}, nil
}

// EngineFrontendSwitchOver switches over the frontend of an engine to a new target address. The engine frontend should be in normal state before switch over.
func (s *Server) EngineFrontendSwitchOver(ctx context.Context, req *spdkrpc.EngineFrontendSwitchOverRequest) (ret *emptypb.Empty, err error) {
	if req == nil {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "request is required")
	}
	if req.Name == "" {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "engine frontend or engine name is required")
	}
	if req.TargetAddress == "" {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "target address is required")
	}
	if targetIP, targetPort, splitErr := splitHostPort(req.TargetAddress); splitErr != nil || targetIP == "" || targetPort == 0 {
		return nil, grpcstatus.Errorf(grpccodes.InvalidArgument, "invalid target address %q", req.TargetAddress)
	}

	s.RLock()
	ef := s.engineFrontendMap[req.Name]
	if ef == nil {
		// Backward compatible lookup: allow name to be engine name if there is exactly one frontend.
		for _, frontend := range s.engineFrontendMap {
			if frontend.EngineName != req.Name {
				continue
			}
			if ef != nil {
				s.RUnlock()
				return nil, grpcstatus.Errorf(grpccodes.FailedPrecondition, "multiple engine frontends found for engine %s", req.Name)
			}
			ef = frontend
		}
	}
	s.RUnlock()

	if ef == nil {
		return nil, grpcstatus.Errorf(grpccodes.NotFound, "cannot find engine frontend or engine %v for target switchover", req.Name)
	}

	unlockVolumeHost := s.acquireVolumeHostLock(ef.VolumeName)
	defer unlockVolumeHost()

	s.RLock()
	spdkClient := s.spdkClient
	s.RUnlock()
	if err := ef.SwitchOverTarget(spdkClient, req.EngineName, req.TargetAddress, req.SwitchoverPhase); err != nil {
		return nil, toSwitchOverGRPCError(err, "failed to switch over target for %s", req.Name)
	}

	return &emptypb.Empty{}, nil
}

// EngineDeleteTarget deletes the target for an engine.
// TODO: The API is currently not implemented and will be removed in the future as target management will be handled by engine frontends instead of the engine itself.
func (s *Server) EngineDeleteTarget(ctx context.Context, req *spdkrpc.EngineDeleteTargetRequest) (ret *emptypb.Empty, err error) {
	return &emptypb.Empty{}, grpcstatus.Error(grpccodes.Unimplemented, "EngineDeleteTarget is not implemented yet and will be removed in the future")
}

// EngineReservationCleanup removes the persisted NVMe reservation state of a
// shared block volume on the node. The engine of the volume must be deleted
// first, as the state is the latest one of the engine.
func (s *Server) EngineReservationCleanup(ctx context.Context, req *spdkrpc.EngineReservationCleanupRequest) (ret *emptypb.Empty, err error) {
	volumeName := req.VolumeName
	if !isValidReservationPtplPathComponent(volumeName) {
		return nil, grpcstatus.Errorf(grpccodes.InvalidArgument, "invalid volume name %q for reservation cleanup", volumeName)
	}

	// Hold the lock through the removal, so that an engine of the volume cannot
	// be created after the check and lose its ptpl file.
	s.RLock()
	defer s.RUnlock()

	metadataDir := s.metadataDir
	engineName := ""
	for _, e := range s.engineMap {
		if e.VolumeName == volumeName {
			engineName = e.Name
			break
		}
	}

	if engineName != "" {
		return nil, grpcstatus.Errorf(grpccodes.FailedPrecondition, "cannot clean up reservation of volume %s since engine %s still exists", volumeName, engineName)
	}
	if metadataDir == "" {
		return &emptypb.Empty{}, nil
	}
	if err := cleanupVolumeReservationPtplFiles(metadataDir, volumeName); err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
	}
	return &emptypb.Empty{}, nil
}

// EngineSetTargetListenerANAState updates the ANA state of an engine's exported NVMe/TCP listener.
func (s *Server) EngineSetTargetListenerANAState(ctx context.Context, req *spdkrpc.EngineSetTargetListenerANAStateRequest) (ret *emptypb.Empty, err error) {
	if req == nil {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "request is required")
	}
	if req.Name == "" {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "engine name is required")
	}
	if req.AnaState == "" {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "ANA state is required")
	}

	anaState := NvmeTCPANAState(req.AnaState)
	if _, mapErr := toSPDKListenerANAState(anaState); mapErr != nil {
		return nil, grpcstatus.Errorf(grpccodes.InvalidArgument, "invalid ANA state %q", req.AnaState)
	}

	s.RLock()
	e := s.engineMap[req.Name]
	spdkClient := s.spdkClient
	s.RUnlock()

	if e == nil {
		return nil, grpcstatus.Errorf(grpccodes.NotFound, "cannot find engine %v for ANA state update", req.Name)
	}

	if err := e.SetTargetListenerANAState(spdkClient, anaState); err != nil {
		return nil, grpcstatus.Errorf(grpccodes.Internal, "failed to set ANA state %s for engine %s: %v", anaState, req.Name, err)
	}

	return &emptypb.Empty{}, nil
}

func (s *Server) EngineRegisterFrontend(ctx context.Context, req *spdkrpc.EngineRegisterFrontendRequest) (ret *emptypb.Empty, err error) {
	if req.Name == "" || req.FrontendName == "" || req.FrontendAddress == "" || req.HostNqn == "" {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "engine name, frontend name, frontend address and host NQN are required")
	}

	s.RLock()
	e := s.engineMap[req.Name]
	spdkClient := s.spdkClient
	s.RUnlock()

	if e == nil {
		return nil, grpcstatus.Errorf(grpccodes.NotFound, "cannot find engine %v for engine frontend registration", req.Name)
	}

	if err := e.RegisterFrontend(spdkClient, req.FrontendName, req.FrontendAddress, req.HostNqn); err != nil {
		// Aborted tells the engine frontend that the engine is reachable and
		// suspending the engine frontends, so that it can wait for it.
		if errors.Is(err, ErrSharedBlockFrontendsFreezing) {
			return nil, grpcstatus.Error(grpccodes.Aborted, err.Error())
		}
		return nil, grpcstatus.Error(grpccodes.FailedPrecondition, err.Error())
	}

	return &emptypb.Empty{}, nil
}

// EngineGet returns a specific engine
func (s *Server) EngineGet(ctx context.Context, req *spdkrpc.EngineGetRequest) (ret *spdkrpc.Engine, err error) {
	s.RLock()
	e := s.engineMap[req.Name]
	s.RUnlock()

	if e == nil {
		return nil, grpcstatus.Errorf(grpccodes.NotFound, "cannot find engine %v", req.Name)
	}

	return e.Get(), nil
}

// EngineList returns all engines
func (s *Server) EngineList(ctx context.Context, req *emptypb.Empty) (*spdkrpc.EngineListResponse, error) {
	engineMap := map[string]*Engine{}
	res := map[string]*spdkrpc.Engine{}

	s.RLock()
	for k, v := range s.engineMap {
		engineMap[k] = v
	}
	s.RUnlock()

	for engineName, e := range engineMap {
		res[engineName] = e.Get()
	}

	return &spdkrpc.EngineListResponse{Engines: res}, nil
}

// EngineWatch returns a stream of engine updates
func (s *Server) EngineWatch(req *emptypb.Empty, srv spdkrpc.SPDKService_EngineWatchServer) error {
	responseCh, err := s.Subscribe(srv.Context(), types.InstanceTypeEngine)
	if err != nil {
		return err
	}

	defer func() {
		if err != nil {
			logrus.WithError(err).Error("SPDK service engine watch errored out")
		} else {
			logrus.Info("SPDK service engine watch ended successfully")
		}
	}()
	logrus.Info("Started new SPDK service engine update watch")

	done := false
	for {
		select {
		case <-s.ctx.Done():
			logrus.Info("spdk gRPC server: stopped engine watch due to the context done")
			done = true
		case <-responseCh:
			if err := srv.Send(&emptypb.Empty{}); err != nil {
				return err
			}
		}
		if done {
			break
		}
	}

	return nil
}

// EngineReplicaAdd handles the full replica-add lifecycle.
//
// When EngineFrontendName and EngineFrontendAddress are both provided, Engine
// calls back to the EngineFrontend for suspend/resume around the snapshot and
// finish steps. When both are omitted, ReplicaAdd runs without a frontendSuspendResumeWrapper,
// preserving the older direct-engine API behavior.
func (s *Server) EngineReplicaAdd(ctx context.Context, req *spdkrpc.EngineReplicaAddRequest) (ret *emptypb.Empty, err error) {
	if req.ReplicaName == "" || req.ReplicaAddress == "" {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "replica name and address are required")
	}

	efName := req.EngineFrontendName
	efAddress := req.EngineFrontendAddress
	if (efName == "") != (efAddress == "") {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "engine frontend name and address must be provided together")
	}

	s.RLock()
	e := s.engineMap[req.EngineName]
	spdkClient := s.spdkClient
	s.RUnlock()

	if e == nil {
		return nil, grpcstatus.Errorf(grpccodes.NotFound, "cannot find engine %v for replica %s add", req.EngineName, req.ReplicaName)
	}

	// EC engines have no replicas at the engine layer - shard replacement
	// is driven inside the ShardGroup process via ShardGroupShardReplace.
	// Reject ReplicaAdd at the boundary so a misconfigured caller cannot
	// inject a *replicaBackend into a shardGroupBackend-keyed map.
	if isShardedEngine(e) {
		return nil, grpcstatus.Errorf(grpccodes.FailedPrecondition, "replica add is not supported on EC engine %v", req.EngineName)
	}

	var frontendSuspendResumeWrapper replicaAddFrontendSuspendResumeWrapper
	if e.SharedBlock {
		frontendSuspendResumeWrapper = e.buildSharedBlockReplicaAddFrontendSuspendResumeWrapper(ctx, s.getSPDKClient)
	} else if efName != "" {
		log := logrus.WithFields(logrus.Fields{
			"engineName":     req.EngineName,
			"replicaName":    req.ReplicaName,
			"engineFrontend": efName,
		})
		frontendSuspendResumeWrapper = buildGRPCReplicaAddFrontendSuspendResumeWrapper(efName, efAddress, log, s.newServiceClient)
	}

	var linkedCloneSrcReplicaName, linkedCloneSrcEngineName, linkedCloneSrcEngineAddress string
	if req.LinkedCloneSource != nil {
		linkedCloneSrcReplicaName = req.LinkedCloneSource.ReplicaName
		linkedCloneSrcEngineName = req.LinkedCloneSource.EngineName
		linkedCloneSrcEngineAddress = req.LinkedCloneSource.EngineAddress
	}
	if err := e.ReplicaAdd(spdkClient, req.ReplicaName, req.ReplicaAddress, req.FastSync, linkedCloneSrcReplicaName, linkedCloneSrcEngineName, linkedCloneSrcEngineAddress, frontendSuspendResumeWrapper); err != nil {
		return nil, grpcstatus.Errorf(grpccodes.Internal, "failed to add replica %s to engine %s: %v", req.ReplicaName, req.EngineName, err)
	}
	return &emptypb.Empty{}, nil
}

// EngineReplicaList returns all replicas for an engine. EC engines have no
// replicas at the engine layer - their single backend is a ShardGroup and
// shards are queried via ShardList - so the response is an empty map. The
// guard lives at the server layer (not in Engine.ReplicaList) so engine.go
// stays layout-blind.
func (s *Server) EngineReplicaList(ctx context.Context, req *spdkrpc.EngineReplicaListRequest) (ret *spdkrpc.EngineReplicaListResponse, err error) {
	s.RLock()
	e := s.engineMap[req.EngineName]
	spdkClient := s.spdkClient
	s.RUnlock()

	if e == nil {
		return nil, grpcstatus.Errorf(grpccodes.NotFound, "cannot find engine %v for replica list", req.EngineName)
	}

	if isShardedEngine(e) {
		return &spdkrpc.EngineReplicaListResponse{Replicas: map[string]*spdkrpc.Replica{}}, nil
	}

	replicas, err := e.ReplicaList(spdkClient)
	if err != nil {
		return nil, err
	}

	ret = &spdkrpc.EngineReplicaListResponse{
		Replicas: map[string]*spdkrpc.Replica{},
	}

	for _, r := range replicas {
		ret.Replicas[r.Name] = api.ReplicaToProtoReplica(r)
	}

	return ret, nil
}

func (s *Server) EngineReplicaDelete(ctx context.Context, req *spdkrpc.EngineReplicaDeleteRequest) (ret *emptypb.Empty, err error) {
	s.RLock()
	e := s.engineMap[req.EngineName]
	spdkClient := s.spdkClient
	s.RUnlock()

	if e == nil {
		return nil, grpcstatus.Errorf(grpccodes.NotFound, "cannot find engine %v for replica %s with address %s delete", req.EngineName, req.ReplicaName, req.ReplicaAddress)
	}

	// Symmetric to EngineReplicaAdd: replica add/delete are RAID1-only.
	// EC volumes manage shards via the ShardGroup controller, not at the
	// engine layer.
	if isShardedEngine(e) {
		return nil, grpcstatus.Errorf(grpccodes.FailedPrecondition, "replica delete is not supported on EC engine %v", req.EngineName)
	}

	if err := e.ReplicaDelete(spdkClient, req.ReplicaName, req.ReplicaAddress); err != nil {
		return nil, err
	}

	return &emptypb.Empty{}, nil
}

func (s *Server) EngineSnapshotCreate(ctx context.Context, req *spdkrpc.SnapshotRequest) (ret *spdkrpc.SnapshotResponse, err error) {
	if req.Name == "" {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "engine name are required")
	}
	if req.SnapshotName != "" {
		if err := ValidateReplicaOrSnapshotName(req.SnapshotName); err != nil {
			return nil, grpcstatus.Errorf(grpccodes.InvalidArgument, "invalid snapshot name: %v", err)
		}
	}

	s.RLock()
	e := s.engineMap[req.Name]
	spdkClient := s.spdkClient
	s.RUnlock()

	if e == nil {
		return nil, grpcstatus.Errorf(grpccodes.NotFound, "cannot find engine %v for snapshot creation", req.Name)
	}

	snapshotName, err := e.SnapshotCreate(ctx, spdkClient, req.SnapshotName, req.EngineFrontendName)
	// Aborted tells the engine frontend that the engine has not taken the
	// snapshot, so that it can resume at once.
	if errors.Is(err, ErrSharedBlockFrontendsFreezing) || errors.Is(err, ErrSharedBlockEngineDeleting) {
		return nil, grpcstatus.Error(grpccodes.Aborted, err.Error())
	}
	return &spdkrpc.SnapshotResponse{SnapshotName: snapshotName}, err
}

func (s *Server) EngineSnapshotDelete(ctx context.Context, req *spdkrpc.SnapshotRequest) (ret *emptypb.Empty, err error) {
	if req.Name == "" || req.SnapshotName == "" {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "engine name and snapshot name are required")
	}

	s.RLock()
	e := s.engineMap[req.Name]
	spdkClient := s.spdkClient
	s.RUnlock()

	if e == nil {
		return nil, grpcstatus.Errorf(grpccodes.NotFound, "cannot find engine %v for snapshot deletion", req.Name)
	}

	if err := e.SnapshotDelete(spdkClient, req.SnapshotName); err != nil {
		return nil, err
	}

	return &emptypb.Empty{}, nil
}

func (s *Server) EngineSnapshotRevert(ctx context.Context, req *spdkrpc.SnapshotRequest) (ret *emptypb.Empty, err error) {
	if req.Name == "" || req.SnapshotName == "" {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "engine name and snapshot name are required")
	}

	s.RLock()
	e := s.engineMap[req.Name]
	spdkClient := s.spdkClient
	s.RUnlock()

	if e == nil {
		return nil, grpcstatus.Errorf(grpccodes.NotFound, "cannot find engine %v for snapshot revert", req.Name)
	}

	if err := e.SnapshotRevert(spdkClient, req.SnapshotName); err != nil {
		return nil, err
	}

	return &emptypb.Empty{}, nil
}

func (s *Server) EngineSnapshotPurge(ctx context.Context, req *spdkrpc.SnapshotRequest) (ret *emptypb.Empty, err error) {
	if req.Name == "" {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "engine name is required")
	}

	s.RLock()
	e := s.engineMap[req.Name]
	spdkClient := s.spdkClient
	s.RUnlock()

	if e == nil {
		return nil, grpcstatus.Errorf(grpccodes.NotFound, "cannot find engine %v for snapshot purge", req.Name)
	}

	if err := e.SnapshotPurge(spdkClient); err != nil {
		return nil, err
	}

	return &emptypb.Empty{}, nil
}

func (s *Server) EngineSnapshotHash(ctx context.Context, req *spdkrpc.SnapshotHashRequest) (ret *emptypb.Empty, err error) {
	if req.Name == "" || req.SnapshotName == "" {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "engine name and snapshot name are required")
	}

	s.RLock()
	e := s.engineMap[req.Name]
	spdkClient := s.spdkClient
	s.RUnlock()

	if e == nil {
		return nil, grpcstatus.Errorf(grpccodes.NotFound, "cannot find engine %v for snapshot hash", req.Name)
	}

	if err := e.SnapshotHash(spdkClient, req.SnapshotName, req.Rehash); err != nil {
		return nil, err
	}

	return &emptypb.Empty{}, nil
}

func (s *Server) EngineSnapshotHashStatus(ctx context.Context, req *spdkrpc.SnapshotHashStatusRequest) (ret *spdkrpc.EngineSnapshotHashStatusResponse, err error) {
	if req.Name == "" || req.SnapshotName == "" {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "engine name and snapshot name are required")
	}

	s.RLock()
	e := s.engineMap[req.Name]
	s.RUnlock()

	if e == nil {
		return nil, grpcstatus.Errorf(grpccodes.NotFound, "cannot find engine %v for snapshot hash status", req.Name)
	}

	// Snapshot hashing is not supported on EC volumes in the initial release;
	// shardGroupBackend.SnapshotHash returns Unimplemented for the same
	// reason. Reject the status query at the server boundary so it never
	// reaches Engine.SnapshotHashStatus's RAID1-only iteration path.
	if isShardedEngine(e) {
		return nil, grpcstatus.Errorf(grpccodes.Unimplemented, "snapshot hash status is not supported on EC engine %v", req.Name)
	}

	return e.SnapshotHashStatus(req.SnapshotName)
}

func (s *Server) EngineSnapshotClone(ctx context.Context, req *spdkrpc.EngineSnapshotCloneRequest) (ret *emptypb.Empty, err error) {
	if err := util.VerifyParams(
		util.Param{Name: "name", Value: req.Name},
		util.Param{Name: "snapshotName", Value: req.SnapshotName},
		util.Param{Name: "srcEngineName", Value: req.SrcEngineName},
		util.Param{Name: "srcEngineAddress", Value: req.SrcEngineAddress},
		util.Param{Name: "dstReplicaSrcReplicaPairMap", Value: fmt.Sprintf("%+v", req.DstReplicaSrcReplicaPairMap)},
	); err != nil {
		return nil, grpcstatus.Errorf(grpccodes.InvalidArgument, "%v", err)
	}

	s.RLock()
	e := s.engineMap[req.Name]
	s.RUnlock()

	if e == nil {
		return nil, grpcstatus.Errorf(grpccodes.NotFound, "cannot find engine %v for snapshot clone", req.Name)
	}

	if err := e.SnapshotClone(req.SnapshotName, req.SrcEngineName, req.SrcEngineAddress, req.CloneMode, req.DstReplicaSrcReplicaPairMap); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (s *Server) EngineBackupCreate(ctx context.Context, req *spdkrpc.BackupCreateRequest) (ret *spdkrpc.BackupCreateResponse, err error) {
	s.RLock()
	e := s.engineMap[req.EngineName]
	s.RUnlock()

	if e == nil {
		return nil, grpcstatus.Errorf(grpccodes.NotFound, "cannot find engine %v for backup creation", req.EngineName)
	}

	recv, err := e.BackupCreate(req.BackupName, req.VolumeName, req.EngineName, req.SnapshotName, req.BackingImageName, req.BackingImageChecksum,
		req.Labels, req.BackupTarget, req.Credential, req.ConcurrentLimit, req.CompressionMethod, req.StorageClassName, e.SpecSize)
	if err != nil {
		return nil, err
	}
	return &spdkrpc.BackupCreateResponse{
		Backup:         recv.BackupName,
		IsIncremental:  recv.IsIncremental,
		ReplicaAddress: recv.ReplicaAddress,
	}, nil
}

func (s *Server) EngineBackupStatus(ctx context.Context, req *spdkrpc.BackupStatusRequest) (*spdkrpc.BackupStatusResponse, error) {
	s.RLock()
	e := s.engineMap[req.EngineName]
	s.RUnlock()

	if e == nil {
		return nil, grpcstatus.Errorf(grpccodes.NotFound, "cannot find engine %v for backup creation", req.EngineName)
	}

	return e.BackupStatus(req.Backup, req.ReplicaAddress)
}

// validateEngineReadyForRestoreLocked returns a FailedPrecondition error when
// engine engineName of volume volumeName cannot start a backup restore. Two
// conditions block a restore: the engine already has a non-empty frontend, or
// a previous restore of the same volume has not finished tearing down its
// data path.
//
// The frontend check matches by engine name because it protects the engine's
// raid bdev that the restore is about to overwrite. The teardown check matches
// by volume name, like validateVolumeReadyForFrontendLocked, because the
// restore initiator connects to the volume NQN and dm device; a replacement
// engine with a different name shares both with the engine whose teardown is
// still running.
//
// The caller must hold the server write lock.
func (s *Server) validateEngineReadyForRestoreLocked(engineName, volumeName string) error {
	// Backup restore is only supported when the engine has no frontend (empty EngineFrontend).
	// Reject requests if any frontend is configured.
	for _, frontend := range s.engineFrontendMap {
		frontend.RLock()
		frontendEngineName := frontend.EngineName
		frontendType := frontend.Frontend
		frontendName := frontend.Name
		frontend.RUnlock()

		if frontendEngineName == engineName && frontendType != types.FrontendEmpty {
			return grpcstatus.Errorf(grpccodes.FailedPrecondition, "cannot restore backup: engine %v has a non-empty frontend %v", engineName, frontendName)
		}
	}

	// A registered restore frontend for the volume means the previous
	// restore's data path may still exist and could break the new restore's
	// NVMe connection.
	for _, prev := range s.restoreFrontendMap {
		prev.RLock()
		prevVolumeName := prev.VolumeName
		prev.RUnlock()

		if prevVolumeName == volumeName {
			return grpcstatus.Errorf(grpccodes.FailedPrecondition, "cannot restore backup to engine %v: %s", engineName, prev.restoreTeardownBlockReason())
		}
	}

	return nil
}

func (s *Server) EngineBackupRestore(ctx context.Context, req *spdkrpc.EngineBackupRestoreRequest) (ret *spdkrpc.EngineBackupRestoreResponse, err error) {
	logrus.WithFields(logrus.Fields{
		"backup":     req.BackupUrl,
		"engine":     req.EngineName,
		"concurrent": req.ConcurrentLimit,
	}).Info("Restoring backup")

	s.RLock()
	e, exist := s.engineMap[req.EngineName]
	s.RUnlock()
	if !exist {
		return nil, grpcstatus.Errorf(grpccodes.NotFound, "cannot find engine %v for restoring backup", req.EngineName)
	}

	e.RLock()
	volumeName := e.VolumeName
	specSize := e.SpecSize
	replicaCount := len(e.backends)
	sharedBlock := e.SharedBlock
	frontend := e.Frontend
	e.RUnlock()

	// The snapshot of the restored volume suspends the engine frontends of a
	// shared block engine, which cannot include the restore initiator if the
	// engine keeps its target. The restore runs with the frontend disabled.
	if sharedBlock && frontend != types.FrontendEmpty {
		return nil, grpcstatus.Errorf(grpccodes.FailedPrecondition, "cannot restore backup to shared block engine %v with frontend %v, as the frontend must be disabled", req.EngineName, frontend)
	}

	// EngineFrontendCreate checks restoreFrontendMap while holding the volume
	// host lock and keeps holding it until its frontend is in
	// engineFrontendMap. Registering under the same lock means the two
	// requests always see each other: either the create finds our restore
	// frontend, or we find its engine frontend.
	unlockVolumeHost := s.acquireVolumeHostLock(volumeName)
	tempEF, err := s.registerRestoreFrontend(e, volumeName, specSize)
	unlockVolumeHost()
	if err != nil {
		return nil, err
	}

	s.RLock()
	spdkClient := s.spdkClient
	portAllocator := s.portAllocator
	s.RUnlock()

	logrus.WithFields(logrus.Fields{
		"enginefrontend": tempEF.Name,
		"engine":         tempEF.EngineName,
		"volume":         tempEF.VolumeName,
		"frontend":       tempEF.Frontend,
		"replicas":       replicaCount,
		"specSize":       specSize,
	}).Info("Creating temporary engine frontend for backup restore request")

	resp, err := tempEF.BackupRestore(e, spdkClient, req.BackupUrl, req.Credential, req.ConcurrentLimit, portAllocator)
	if err != nil && resp != nil && len(resp.Errors) > 0 {
		// The client turns per-replica errors into a TaskError so the caller can classify them like v1.
		return resp, nil
	}
	return resp, err
}

// registerRestoreFrontend checks that engine e can start a backup restore and
// registers a temporary engine frontend for it in restoreFrontendMap. The
// check and the registration happen under one server write lock so that no
// other restore of the same engine can register in between.
//
// The caller must hold the volume host lock of the engine's volume.
func (s *Server) registerRestoreFrontend(e *Engine, volumeName string, specSize uint64) (*EngineFrontend, error) {
	s.Lock()
	defer s.Unlock()

	if s.engineMap[e.Name] != e {
		return nil, grpcstatus.Errorf(grpccodes.NotFound, "cannot find engine %v for restoring backup", e.Name)
	}

	if err := s.validateEngineReadyForRestoreLocked(e.Name, volumeName); err != nil {
		return nil, err
	}

	// The volume check above does not cover an engine name reused for a
	// different volume while the previous engine's restore teardown is still
	// running. Overwriting that entry would drop the previous volume's guard.
	if prev := s.restoreFrontendMap[e.Name]; prev != nil {
		return nil, grpcstatus.Errorf(grpccodes.FailedPrecondition, "cannot restore backup to engine %v: %s", e.Name, prev.restoreTeardownBlockReason())
	}

	// The temporary frontend is NOT registered in engineFrontendMap; it is
	// tracked only in restoreFrontendMap until its data-path teardown
	// completes.
	//
	// FrontendSPDKTCPBlockdev causes BackupRestore to create an NVMe-TCP
	// initiator and expose a block device that EngineRestore.OpenVolumeDev
	// can open.
	//
	// The channel must be buffered with capacity 2: EngineFrontend.BackupRestore
	// sends once on the success path (via defer) and the teardown goroutine
	// sends once on completion. There is no reader, so an unbuffered channel
	// would block both senders permanently. The buffer absorbs both sends and
	// the channel is GC'd with tempEF.
	throwawayUpdateCh := make(chan interface{}, 2)
	tempEF := NewEngineFrontend(
		e.Name+"-restore",
		e.Name,
		volumeName,
		types.FrontendSPDKTCPBlockdev,
		specSize,
		types.DefaultUblkQueueDepth,
		types.DefaultUblkNumberOfQueue,
		throwawayUpdateCh,
		s.newServiceClient,
		false,
	)
	tempEF.unregisterRestoreFrontendFn = func() {
		s.Lock()
		// Only remove our own entry: if this ever fires late, after the
		// engine was deleted and a newer restore registered its own
		// frontend, it must not unregister the newer restore's frontend.
		if s.restoreFrontendMap[e.Name] == tempEF {
			delete(s.restoreFrontendMap, e.Name)
		}
		s.Unlock()
	}
	s.restoreFrontendMap[e.Name] = tempEF

	return tempEF, nil
}

func (s *Server) EngineRestoreStatus(ctx context.Context, req *spdkrpc.RestoreStatusRequest) (*spdkrpc.RestoreStatusResponse, error) {
	s.RLock()
	e := s.engineMap[req.EngineName]
	s.RUnlock()

	if e == nil {
		return nil, grpcstatus.Errorf(grpccodes.NotFound, "cannot find engine %v for restore status", req.EngineName)
	}

	resp, err := e.RestoreStatus()
	if err != nil {
		err = errors.Wrapf(err, "failed to get restore status for engine %v", req.EngineName)
		return nil, grpcstatus.Errorf(grpccodes.Internal, "%v", err)
	}
	return resp, nil
}
