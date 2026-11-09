package client

import (
	"context"
	"crypto/tls"
	"fmt"

	"github.com/cockroachdb/errors"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"

	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	rpc "github.com/longhorn/types/pkg/generated/imrpc"

	"github.com/longhorn/longhorn-instance-manager/pkg/api"
	"github.com/longhorn/longhorn-instance-manager/pkg/meta"
	"github.com/longhorn/longhorn-instance-manager/pkg/types"
	"github.com/longhorn/longhorn-instance-manager/pkg/util"
)

type InstanceServiceContext struct {
	cc *grpc.ClientConn

	ctx  context.Context
	quit context.CancelFunc

	service rpc.InstanceServiceClient
	health  healthpb.HealthClient
}

func (c InstanceServiceContext) Close() error {
	c.quit()
	if c.cc == nil {
		return nil
	}
	if err := c.cc.Close(); err != nil {
		return errors.Wrap(err, "failed to close instance gRPC connection")
	}
	return nil
}

func (c *InstanceServiceClient) getControllerServiceClient() rpc.InstanceServiceClient {
	return c.service
}

type InstanceServiceClient struct {
	serviceURL string
	tlsConfig  *tls.Config
	InstanceServiceContext
}

func NewInstanceServiceClient(ctx context.Context, ctxCancel context.CancelFunc, serviceURL string, tlsConfig *tls.Config) (*InstanceServiceClient, error) {
	getInstanceServiceContext := func(serviceUrl string, tlsConfig *tls.Config) (InstanceServiceContext, error) {
		connection, err := util.Connect(serviceUrl, tlsConfig)
		if err != nil {
			return InstanceServiceContext{}, errors.Wrapf(err, "cannot connect to Instance Service %v", serviceUrl)
		}

		return InstanceServiceContext{
			cc:      connection,
			ctx:     ctx,
			quit:    ctxCancel,
			service: rpc.NewInstanceServiceClient(connection),
			health:  healthpb.NewHealthClient(connection),
		}, nil
	}

	serviceContext, err := getInstanceServiceContext(serviceURL, tlsConfig)
	if err != nil {
		return nil, err
	}

	return &InstanceServiceClient{
		serviceURL:             serviceURL,
		tlsConfig:              tlsConfig,
		InstanceServiceContext: serviceContext,
	}, nil
}

func NewInstanceServiceClientWithTLS(ctx context.Context, ctxCancel context.CancelFunc, serviceURL, caFile, certFile, keyFile, peerName string) (*InstanceServiceClient, error) {
	tlsConfig, err := util.LoadClientTLS(caFile, certFile, keyFile, peerName)
	if err != nil {
		return nil, errors.Wrap(err, "failed to load tls key pair from file")
	}

	return NewInstanceServiceClient(ctx, ctxCancel, serviceURL, tlsConfig)
}

type EngineCreateRequest struct {
	ReplicaAddressMap map[string]string
	Frontend          string
	UblkQueueDepth    int
	UblkNumberOfQueue int
	InitiatorAddress  string
	TargetAddress     string
	UpgradeRequired   bool
	SalvageRequested  bool
	SnapshotMaxCount  int
	SharedBlock       bool
	Reservation       *api.ReservationState
}

type EngineFrontendCreateRequest struct {
	Frontend          string
	UblkQueueDepth    int
	UblkNumberOfQueue int
	NvmeTcpNrIoQueues int
	TargetAddress     string
	EngineName        string
	SharedBlock       bool
}

type ReplicaCreateRequest struct {
	DiskName         string
	DiskUUID         string
	ProvisioningMode string
	ExposeRequired   bool
	BackingImageName string
}

type ShardCreateRequest struct {
	LvsName   string
	LvsUUID   string
	SlotIndex uint32
}

// ShardGroupCreateRequest carries the EC creation parameters for a ShardGroup instance.
type ShardGroupCreateRequest struct {
	DataChunks       uint32
	ParityChunks     uint32
	StripSizeKb      uint32
	Shards           map[string]*rpc.ShardEndpoint
	SalvageRequested bool
}

type InstanceCreateRequest struct {
	DataEngine   string
	Name         string
	InstanceType string
	VolumeName   string
	Size         uint64
	PortCount    int
	PortArgs     []string

	Binary     string
	BinaryArgs []string

	Engine         EngineCreateRequest
	EngineFrontend EngineFrontendCreateRequest
	Replica        ReplicaCreateRequest
	Shard          ShardCreateRequest
	ShardGroup     ShardGroupCreateRequest
	DataLayoutType rpc.DataLayoutType

	// Deprecated: replaced by DataEngine.
	BackendStoreDriver string
}

// InstanceCreate creates an instance.
func (c *InstanceServiceClient) InstanceCreate(req *InstanceCreateRequest) (*api.Instance, error) {
	if req.Name == "" || req.InstanceType == "" {
		return nil, fmt.Errorf("failed to create instance: missing required parameter")
	}

	driver, ok := rpc.DataEngine_value[getDataEngine(req.DataEngine)]
	if !ok {
		return nil, fmt.Errorf("failed to create instance: invalid data engine %v", req.DataEngine)
	}

	client := c.getControllerServiceClient()
	ctx, cancel := context.WithTimeout(context.Background(), types.GRPCServiceTimeout)
	defer cancel()

	var processInstanceSpec *rpc.ProcessInstanceSpec
	var spdkInstanceSpec *rpc.SpdkInstanceSpec
	var localInstanceSpec *rpc.LocalInstanceSpec
	switch rpc.DataEngine(driver) {
	case rpc.DataEngine_DATA_ENGINE_V1:
		processInstanceSpec = &rpc.ProcessInstanceSpec{
			Binary: req.Binary,
			Args:   req.BinaryArgs,
		}
	case rpc.DataEngine_DATA_ENGINE_V2:
		switch req.InstanceType {
		case types.InstanceTypeEngine:
			spdkInstanceSpec = &rpc.SpdkInstanceSpec{
				Size:              req.Size,
				ReplicaAddressMap: req.Engine.ReplicaAddressMap,
				Frontend:          req.Engine.Frontend,
				SalvageRequested:  req.Engine.SalvageRequested,
				SnapshotMaxCount:  int32(req.Engine.SnapshotMaxCount),
				UblkQueueDepth:    int32(req.Engine.UblkQueueDepth),
				UblkNumberOfQueue: int32(req.Engine.UblkNumberOfQueue),
				SharedBlock:       req.Engine.SharedBlock,
				Reservation:       api.ReservationStateToRPC(req.Engine.Reservation),
			}
		case types.InstanceTypeEngineFrontend:
			spdkInstanceSpec = &rpc.SpdkInstanceSpec{
				Size:              req.Size,
				Frontend:          req.EngineFrontend.Frontend,
				UblkQueueDepth:    int32(req.EngineFrontend.UblkQueueDepth),
				UblkNumberOfQueue: int32(req.EngineFrontend.UblkNumberOfQueue),
				NvmeTcpNrIoQueues: int32(req.EngineFrontend.NvmeTcpNrIoQueues),
				SharedBlock:       req.EngineFrontend.SharedBlock,
			}
		case types.InstanceTypeReplica:
			spdkInstanceSpec = &rpc.SpdkInstanceSpec{
				Size:             req.Size,
				DiskName:         req.Replica.DiskName,
				DiskUuid:         req.Replica.DiskUUID,
				ExposeRequired:   req.Replica.ExposeRequired,
				BackingImageName: req.Replica.BackingImageName,
			}
		case types.InstanceTypeShard:
			spdkInstanceSpec = &rpc.SpdkInstanceSpec{
				Size:      req.Size,
				LvsName:   req.Shard.LvsName,
				LvsUuid:   req.Shard.LvsUUID,
				SlotIndex: req.Shard.SlotIndex,
			}
		case types.InstanceTypeShardGroup:
			spdkInstanceSpec = &rpc.SpdkInstanceSpec{
				Size: req.Size,
				ShardGroupSpec: &rpc.ShardGroupSpec{
					DataChunks:       req.ShardGroup.DataChunks,
					ParityChunks:     req.ShardGroup.ParityChunks,
					StripSizeKb:      req.ShardGroup.StripSizeKb,
					Shards:           req.ShardGroup.Shards,
					SalvageRequested: req.ShardGroup.SalvageRequested,
				},
			}
		default:
			return nil, fmt.Errorf("failed to create instance: invalid instance type %v", req.InstanceType)
		}
	case rpc.DataEngine_DATA_ENGINE_LOCAL:
		switch req.InstanceType {
		case types.InstanceTypeReplica:
			localInstanceSpec = &rpc.LocalInstanceSpec{
				Size:             req.Size,
				DiskName:         req.Replica.DiskName,
				DiskUuid:         req.Replica.DiskUUID,
				ProvisioningMode: req.Replica.ProvisioningMode,
			}
		case types.InstanceTypeEngine:
			// The local engine attaches to a single replica; the address in the
			// generic replica address map is meaningless (no data-path port).
			if len(req.Engine.ReplicaAddressMap) != 1 {
				return nil, fmt.Errorf("failed to create instance: exactly one replica is required for the local data engine")
			}
			replicaName := ""
			for name := range req.Engine.ReplicaAddressMap {
				replicaName = name
			}
			localInstanceSpec = &rpc.LocalInstanceSpec{
				Size:        req.Size,
				ReplicaName: replicaName,
			}
		default:
			return nil, fmt.Errorf("failed to create instance: instance type %v is not supported for the local data engine", req.InstanceType)
		}
	default:
		return nil, fmt.Errorf("failed to create instance: invalid data engine %v", req.DataEngine)
	}

	p, err := client.InstanceCreate(ctx, &rpc.InstanceCreateRequest{
		Spec: &rpc.InstanceSpec{
			// nolint:all replaced with DataEngine
			BackendStoreDriver: rpc.BackendStoreDriver(driver),
			DataEngine:         rpc.DataEngine(driver),
			Name:               req.Name,
			Type:               req.InstanceType,
			VolumeName:         req.VolumeName,
			PortCount:          int32(req.PortCount),
			PortArgs:           req.PortArgs,

			ProcessInstanceSpec: processInstanceSpec,
			SpdkInstanceSpec:    spdkInstanceSpec,
			LocalInstanceSpec:   localInstanceSpec,

			UpgradeRequired:  req.Engine.UpgradeRequired,
			InitiatorAddress: req.Engine.InitiatorAddress,
			TargetAddress: func() string {
				if req.InstanceType == types.InstanceTypeEngineFrontend {
					return req.EngineFrontend.TargetAddress
				}
				return req.Engine.TargetAddress
			}(),
			EngineName: func() string {
				if req.InstanceType == types.InstanceTypeEngineFrontend {
					return req.EngineFrontend.EngineName
				}
				return ""
			}(),
		},
		DataLayoutType: req.DataLayoutType,
	})
	if err != nil {
		return nil, errors.Wrap(err, "failed to create instance")
	}

	return api.RPCToInstance(p), nil
}

// InstanceDelete deletes the instance by name. UUID will be validated if not empty.
func (c *InstanceServiceClient) InstanceDelete(dataEngine, name, uuid, instanceType, diskUUID string, cleanupRequired bool) (*api.Instance, error) {
	if name == "" {
		return nil, fmt.Errorf("failed to delete instance: missing required parameter name")
	}

	driver, ok := rpc.DataEngine_value[getDataEngine(dataEngine)]
	if !ok {
		return nil, fmt.Errorf("failed to delete instance: invalid data engine %v", dataEngine)
	}

	client := c.getControllerServiceClient()
	ctx, cancel := context.WithTimeout(context.Background(), types.GRPCServiceTimeout)
	defer cancel()

	p, err := client.InstanceDelete(ctx, &rpc.InstanceDeleteRequest{
		Name: name,
		Uuid: uuid,
		Type: instanceType,
		// nolint:all replaced with DataEngine
		BackendStoreDriver: rpc.BackendStoreDriver(driver),
		DataEngine:         rpc.DataEngine(driver),
		DiskUuid:           diskUUID,
		CleanupRequired:    cleanupRequired,
	})
	if err != nil {
		return nil, errors.Wrapf(err, "failed to delete instance %v", name)
	}
	return api.RPCToInstance(p), nil
}

// InstanceGet returns the instance by name.
func (c *InstanceServiceClient) InstanceGet(dataEngine, name, instanceType string) (*api.Instance, error) {
	if name == "" {
		return nil, fmt.Errorf("failed to get instance: missing required parameter name")
	}

	driver, ok := rpc.DataEngine_value[getDataEngine(dataEngine)]
	if !ok {
		return nil, fmt.Errorf("failed to get instance: invalid data engine %v", dataEngine)
	}

	client := c.getControllerServiceClient()
	ctx, cancel := context.WithTimeout(context.Background(), types.GRPCServiceTimeout)
	defer cancel()

	p, err := client.InstanceGet(ctx, &rpc.InstanceGetRequest{
		Name: name,
		Type: instanceType,
		// nolint:all replaced with DataEngine
		BackendStoreDriver: rpc.BackendStoreDriver(driver),
		DataEngine:         rpc.DataEngine(driver),
	})
	if err != nil {
		return nil, errors.Wrapf(err, "failed to get instance %v", name)
	}
	return api.RPCToInstance(p), nil
}

func (c *InstanceServiceClient) InstanceList() (map[string]*api.Instance, error) {
	client := c.getControllerServiceClient()
	ctx, cancel := context.WithTimeout(context.Background(), types.GRPCServiceTimeout)
	defer cancel()

	instances, err := client.InstanceList(ctx, &emptypb.Empty{})
	if err != nil {
		return nil, errors.Wrap(err, "failed to list instances")
	}
	return api.RPCToInstanceList(instances), nil
}

// InstanceLog returns the log stream of an instance.
func (c *InstanceServiceClient) InstanceLog(ctx context.Context, dataEngine, name, instanceType string) (*api.LogStream, error) {
	if name == "" {
		return nil, fmt.Errorf("failed to get instance: missing required parameter name")
	}

	driver, ok := rpc.DataEngine_value[getDataEngine(dataEngine)]
	if !ok {
		return nil, fmt.Errorf("failed to log instance: invalid data engine %v", dataEngine)
	}

	client := c.getControllerServiceClient()
	stream, err := client.InstanceLog(ctx, &rpc.InstanceLogRequest{
		Name: name,
		Type: instanceType,
		// nolint:all replaced with DataEngine
		BackendStoreDriver: rpc.BackendStoreDriver(driver),
		DataEngine:         rpc.DataEngine(driver),
	})
	if err != nil {
		return nil, errors.Wrapf(err, "failed to get instance log of %v", name)
	}
	return api.NewLogStream(stream), nil
}

// InstanceWatch watches for instance updates.
func (c *InstanceServiceClient) InstanceWatch(ctx context.Context) (*api.InstanceStream, error) {
	client := c.getControllerServiceClient()
	stream, err := client.InstanceWatch(ctx, &emptypb.Empty{})
	if err != nil {
		return nil, errors.Wrap(err, "failed to open instance update stream")
	}

	return api.NewInstanceStream(stream), nil
}

// InstanceReplace replaces an instance with a new one.
func (c *InstanceServiceClient) InstanceReplace(dataEngine, name, instanceType, binary string, portCount int, args, portArgs []string, terminateSignal string) (*api.Instance, error) {
	if name == "" || binary == "" {
		return nil, fmt.Errorf("failed to replace instance: missing required parameter")
	}

	driver, ok := rpc.DataEngine_value[getDataEngine(dataEngine)]
	if !ok {
		return nil, fmt.Errorf("failed to replace instance: invalid data engine %v", dataEngine)
	}

	if terminateSignal != "SIGHUP" {
		return nil, fmt.Errorf("unsupported terminate signal %v", terminateSignal)
	}

	client := c.getControllerServiceClient()
	ctx, cancel := context.WithTimeout(context.Background(), types.GRPCServiceTimeout)
	defer cancel()

	p, err := client.InstanceReplace(ctx, &rpc.InstanceReplaceRequest{
		Spec: &rpc.InstanceSpec{
			Name: name,
			Type: instanceType,
			// nolint:all replaced with DataEngine
			BackendStoreDriver: rpc.BackendStoreDriver(driver),
			DataEngine:         rpc.DataEngine(driver),
			ProcessInstanceSpec: &rpc.ProcessInstanceSpec{
				Binary: binary,
				Args:   args,
			},
			PortCount: int32(portCount),
			PortArgs:  portArgs,
		},
		TerminateSignal: terminateSignal,
	})
	if err != nil {
		return nil, errors.Wrap(err, "failed to replace instance")
	}
	return api.RPCToInstance(p), nil
}

// LocalReplicaInstanceExpand expands a local replica LV in place. Filesystem
// expansion remains the CSI node service's responsibility.
func (c *InstanceServiceClient) LocalReplicaInstanceExpand(name, diskName, diskUUID string, size uint64) (*api.Instance, error) {
	if name == "" || diskName == "" || diskUUID == "" || size == 0 {
		return nil, fmt.Errorf("failed to expand local replica: missing required parameter")
	}

	client := c.getControllerServiceClient()
	ctx, cancel := context.WithTimeout(context.Background(), types.GRPCServiceTimeout)
	defer cancel()

	p, err := client.InstanceReplace(ctx, &rpc.InstanceReplaceRequest{
		Spec: &rpc.InstanceSpec{
			Name:       name,
			Type:       types.InstanceTypeReplica,
			DataEngine: rpc.DataEngine_DATA_ENGINE_LOCAL,
			LocalInstanceSpec: &rpc.LocalInstanceSpec{
				Size:     size,
				DiskName: diskName,
				DiskUuid: diskUUID,
			},
		},
	})
	if err != nil {
		return nil, errors.Wrap(err, "failed to expand local replica")
	}
	return api.RPCToInstance(p), nil
}

// InstanceSuspend suspends an instance.
func (c *InstanceServiceClient) InstanceSuspend(dataEngine, name, instanceType string) error {
	if name == "" {
		return fmt.Errorf("failed to suspend instance: missing required parameter name")
	}

	driver, ok := rpc.DataEngine_value[getDataEngine(dataEngine)]
	if !ok {
		return fmt.Errorf("failed to suspend instance: invalid data engine %v", dataEngine)
	}

	client := c.getControllerServiceClient()
	ctx, cancel := context.WithTimeout(context.Background(), types.GRPCServiceTimeout)
	defer cancel()

	_, err := client.InstanceSuspend(ctx, &rpc.InstanceSuspendRequest{
		Name:       name,
		Type:       instanceType,
		DataEngine: rpc.DataEngine(driver),
	})
	if err != nil {
		return errors.Wrapf(err, "failed to suspend instance %v", name)
	}

	return nil
}

// InstanceResume suspends an instance.
func (c *InstanceServiceClient) InstanceResume(dataEngine, name, instanceType string) error {
	if name == "" {
		return fmt.Errorf("failed to resume instance: missing required parameter name")
	}

	driver, ok := rpc.DataEngine_value[getDataEngine(dataEngine)]
	if !ok {
		return fmt.Errorf("failed to resume instance: invalid data engine %v", dataEngine)
	}

	client := c.getControllerServiceClient()
	ctx, cancel := context.WithTimeout(context.Background(), types.GRPCServiceTimeout)
	defer cancel()

	_, err := client.InstanceResume(ctx, &rpc.InstanceResumeRequest{
		Name:       name,
		Type:       instanceType,
		DataEngine: rpc.DataEngine(driver),
	})
	if err != nil {
		return errors.Wrapf(err, "failed to resume instance %v", name)
	}

	return nil
}

// InstanceSwitchOverTarget switches over the target for an instance.
func (c *InstanceServiceClient) InstanceSwitchOverTarget(dataEngine, name, instanceType, targetAddress, engineName, switchoverPhase string) error {
	if name == "" {
		return fmt.Errorf("failed to switch over target for instance: missing required parameter name")
	}

	if targetAddress == "" {
		return fmt.Errorf("failed to switch over target for instance: missing required parameter target address")
	}

	driver, ok := rpc.DataEngine_value[getDataEngine(dataEngine)]
	if !ok {
		return fmt.Errorf("failed to switch over target instance: invalid data engine %v", dataEngine)
	}

	client := c.getControllerServiceClient()
	ctx, cancel := context.WithTimeout(context.Background(), types.GRPCServiceTimeout)
	defer cancel()

	_, err := client.InstanceSwitchOverTarget(ctx, &rpc.InstanceSwitchOverTargetRequest{
		Name:            name,
		Type:            instanceType,
		DataEngine:      rpc.DataEngine(driver),
		TargetAddress:   targetAddress,
		EngineName:      engineName,
		SwitchoverPhase: switchoverPhase,
	})
	if err != nil {
		return errors.Wrapf(err, "failed to switch over target for instance %v", name)
	}

	return nil
}

// InstanceDeleteTarget delete target for an instance.
func (c *InstanceServiceClient) InstanceDeleteTarget(dataEngine, name, instanceType string) error {
	if name == "" {
		return fmt.Errorf("failed to delete target for instance: missing required parameter name")
	}

	driver, ok := rpc.DataEngine_value[getDataEngine(dataEngine)]
	if !ok {
		return fmt.Errorf("failed to delete target instance: invalid data engine %v", dataEngine)
	}

	client := c.getControllerServiceClient()
	ctx, cancel := context.WithTimeout(context.Background(), types.GRPCServiceTimeout)
	defer cancel()

	_, err := client.InstanceDeleteTarget(ctx, &rpc.InstanceDeleteTargetRequest{
		Name:       name,
		Type:       instanceType,
		DataEngine: rpc.DataEngine(driver),
	})
	if err != nil {
		return errors.Wrapf(err, "failed to delete target for instance %v", name)
	}

	return nil
}

// InstanceReservationCleanup removes the persisted NVMe reservation state of a
// shared block volume on the node. It is required only when the volume is
// deleted, after its engine is deleted.
func (c *InstanceServiceClient) InstanceReservationCleanup(dataEngine, volumeName string) error {
	if volumeName == "" {
		return fmt.Errorf("failed to clean up reservation: missing required parameter volume name")
	}

	driver, ok := rpc.DataEngine_value[getDataEngine(dataEngine)]
	if !ok {
		return fmt.Errorf("failed to clean up reservation: invalid data engine %v", dataEngine)
	}

	client := c.getControllerServiceClient()
	ctx, cancel := context.WithTimeout(context.Background(), types.GRPCServiceTimeout)
	defer cancel()

	_, err := client.InstanceReservationCleanup(ctx, &rpc.InstanceReservationCleanupRequest{
		DataEngine: rpc.DataEngine(driver),
		VolumeName: volumeName,
	})
	if err != nil {
		return errors.Wrapf(err, "failed to clean up reservation of volume %v", volumeName)
	}
	return nil
}

// InstanceResume resumes an instance.
func (c *InstanceServiceClient) VersionGet() (*meta.VersionOutput, error) {
	client := c.getControllerServiceClient()
	ctx, cancel := context.WithTimeout(context.Background(), types.GRPCServiceTimeout)
	defer cancel()

	resp, err := client.VersionGet(ctx, &emptypb.Empty{})
	if err != nil {
		return nil, errors.Wrap(err, "failed to get version")
	}

	return &meta.VersionOutput{
		Version:   resp.Version,
		GitCommit: resp.GitCommit,
		BuildDate: resp.BuildDate,

		InstanceManagerAPIVersion:    int(resp.InstanceManagerAPIVersion),
		InstanceManagerAPIMinVersion: int(resp.InstanceManagerAPIMinVersion),

		InstanceManagerProxyAPIVersion:    int(resp.InstanceManagerProxyAPIVersion),
		InstanceManagerProxyAPIMinVersion: int(resp.InstanceManagerProxyAPIMinVersion),
	}, nil
}

// LogSetLevel sets the log level.
func (c *InstanceServiceClient) LogSetLevel(dataEngine, service, level string) error {
	client := c.getControllerServiceClient()
	ctx, cancel := context.WithTimeout(context.Background(), types.GRPCServiceTimeout)
	defer cancel()

	driver, ok := getLogDataEngine(dataEngine)
	if !ok {
		return fmt.Errorf("failed to set log level: invalid data engine %v", dataEngine)
	}

	_, err := client.LogSetLevel(ctx, &rpc.LogSetLevelRequest{
		DataEngine: rpc.DataEngine(driver),
		Level:      level,
	})
	return err
}

// LogSetFlags sets the log flags.
func (c *InstanceServiceClient) LogSetFlags(dataEngine, service, flags string) error {
	client := c.getControllerServiceClient()
	ctx, cancel := context.WithTimeout(context.Background(), types.GRPCServiceTimeout)
	defer cancel()

	driver, ok := getLogDataEngine(dataEngine)
	if !ok {
		return fmt.Errorf("failed to set log flags: invalid data engine %v", dataEngine)
	}

	_, err := client.LogSetFlags(ctx, &rpc.LogSetFlagsRequest{
		DataEngine: rpc.DataEngine(driver),
		Flags:      flags,
	})
	return err
}

// LogGetLevel returns the log level.
func (c *InstanceServiceClient) LogGetLevel(dataEngine, service string) (string, error) {
	client := c.getControllerServiceClient()
	ctx, cancel := context.WithTimeout(context.Background(), types.GRPCServiceTimeout)
	defer cancel()

	driver, ok := getLogDataEngine(dataEngine)
	if !ok {
		return "", fmt.Errorf("failed to get log level: invalid data engine %v", dataEngine)
	}

	resp, err := client.LogGetLevel(ctx, &rpc.LogGetLevelRequest{
		DataEngine: rpc.DataEngine(driver),
	})
	if err != nil {
		return "", err
	}
	return resp.Level, nil
}

// LogGetFlags returns the log flags.
func (c *InstanceServiceClient) LogGetFlags(dataEngine, service string) (string, error) {
	client := c.getControllerServiceClient()
	ctx, cancel := context.WithTimeout(context.Background(), types.GRPCServiceTimeout)
	defer cancel()

	driver, ok := getLogDataEngine(dataEngine)
	if !ok {
		return "", fmt.Errorf("failed to get log flags: invalid data engine %v", dataEngine)
	}

	resp, err := client.LogGetFlags(ctx, &rpc.LogGetFlagsRequest{
		DataEngine: rpc.DataEngine(driver),
	})
	if err != nil {
		return "", err
	}
	return resp.Flags, nil
}

func (c *InstanceServiceClient) CheckConnection() error {
	req := &healthpb.HealthCheckRequest{}
	ctx, cancel := getContextWithGRPCTimeout(c.ctx)
	defer cancel()
	_, err := c.health.Check(ctx, req)
	return err
}
