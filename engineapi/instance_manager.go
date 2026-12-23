package engineapi

import (
	"context"
	"fmt"
	"math"
	"path/filepath"
	"strconv"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"
	"go.uber.org/multierr"

	lhlonghorn "github.com/longhorn/go-common-libs/longhorn"
	lhtypes "github.com/longhorn/go-common-libs/types"
	imapi "github.com/longhorn/longhorn-instance-manager/pkg/api"
	imclient "github.com/longhorn/longhorn-instance-manager/pkg/client"
	immeta "github.com/longhorn/longhorn-instance-manager/pkg/meta"
	imutil "github.com/longhorn/longhorn-instance-manager/pkg/util"
	imrpc "github.com/longhorn/types/pkg/generated/imrpc"

	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

const (
	CurrentInstanceManagerAPIVersion = 6
	MinInstanceManagerAPIVersion     = 1
	UnknownInstanceManagerAPIVersion = 0

	UnknownInstanceManagerProxyAPIVersion = 0
	// UnsupportedInstanceManagerProxyAPIVersion means the instance manager without the proxy client (Longhorn release before v1.3.0)
	UnsupportedInstanceManagerProxyAPIVersion = 0

	// MinProxyAPIVersionForNReplicaLinkedClone is the minimum proxy API version that supports
	// N-replica simultaneous linked-clone via DstReplicaSrcReplicaPairMap.
	MinProxyAPIVersionForNReplicaLinkedClone = 7

	// MinProxyAPIVersionForBackupSignAcceptEncoding is the minimum proxy API version whose backup
	// env allowlist contains AWS_SIGN_ACCEPT_ENCODING. Older proxies reject the whole backup
	// request when the key is present, which happens on every live upgrade until the engines move
	// to the new instance manager.
	MinProxyAPIVersionForBackupSignAcceptEncoding = 8

	DefaultEnginePortCount = 1

	DefaultReplicaPortCountV1 = 10
	DefaultReplicaPortCountV2 = 5

	DefaultPortArg         = "--listen,:"
	DefaultTerminateSignal = "SIGHUP"

	// InstanceTypeShard is the instance type string for EC shard instances.
	// Mirrors longhorn-instance-manager/pkg/types.InstanceTypeShard.
	InstanceTypeShard = "shard"

	// InstanceTypeShardGroup is the instance type string for the long-lived
	// ShardGroup process that owns the EC volume's bdev_ec, lvol store, head lvol,
	// and NVMe-oF export. Mirrors longhorn-instance-manager/pkg/types.InstanceTypeShardGroup.
	InstanceTypeShardGroup = "shardgroup"

	// IncompatibleInstanceManagerAPIVersion means the instance manager version in v0.7.0
	IncompatibleInstanceManagerAPIVersion = -1
	DeprecatedInstanceManagerBinaryName   = "longhorn-instance-manager"
)

type InstanceManagerClient struct {
	ip            string
	apiMinVersion int
	apiVersion    int

	// TODO: After eliminating all old instance manager pods, this process manager client can be removed.
	// The gRPC client supports backward compatibility.
	instanceServiceGrpcClient *imclient.InstanceServiceClient
	processManagerGrpcClient  *imclient.ProcessManagerClient
}

func (c *InstanceManagerClient) GetAPIVersion() int {
	return c.apiVersion
}

func (c *InstanceManagerClient) Close() error {
	var err error

	if c.processManagerGrpcClient != nil {
		err = multierr.Append(err, c.processManagerGrpcClient.Close())
	}

	if c.instanceServiceGrpcClient != nil {
		err = multierr.Append(err, c.instanceServiceGrpcClient.Close())
	}

	return err
}

func GetDeprecatedInstanceManagerBinary(image string) string {
	cname := types.GetImageCanonicalName(image)
	return filepath.Join(types.EngineBinaryDirectoryOnHost, cname, DeprecatedInstanceManagerBinaryName)
}

func CheckInstanceManagerCompatibility(imMinVersion, imVersion int) error {
	if MinInstanceManagerAPIVersion > imVersion || CurrentInstanceManagerAPIVersion < imMinVersion {
		return fmt.Errorf("current InstanceManager version %v-%v is not compatible with InstanceManagerAPIVersion %v and InstanceManagerAPIMinVersion %v",
			CurrentInstanceManagerAPIVersion, MinInstanceManagerAPIVersion, imVersion, imMinVersion)
	}
	return nil
}

func CheckInstanceManagerProxySupport(im *longhorn.InstanceManager) error {
	if UnsupportedInstanceManagerProxyAPIVersion == im.Status.ProxyAPIVersion {
		return fmt.Errorf("%v does not support proxy", im.Name)
	}
	return nil
}

// NewInstanceManagerClient creates a new instance manager client. Usually, we only want to attempt to communicate with
// an instance manager in state running. However, sometimes it makes sense to make a best effort attempt to communicate
// with an instance manager in state unknown. It should be safe to do so, since Kubernetes should not reassign the pod's
// IP address until it is at least terminating, which puts the instance manager in state error. However, there is an
// increased chance of failure.
func NewInstanceManagerClient(im *longhorn.InstanceManager, allowUnknown bool) (*InstanceManagerClient, error) {
	// Do not check the major version here since IM cannot get the major version without using this client to call
	// VersionGet().

	if im.Status.IP == "" {
		return nil, fmt.Errorf("invalid instance manager %v, state %v, IP %v", im.Name, im.Status.CurrentState, im.Status.IP)
	}
	if im.Status.CurrentState == longhorn.InstanceManagerStateUnknown && allowUnknown {
		logrus.Warnf("Communicating with instance manager %v, state %v, IP %v", im.Name, im.Status.CurrentState, im.Status.IP)
	} else if im.Status.CurrentState != longhorn.InstanceManagerStateRunning {
		return nil, fmt.Errorf("invalid instance manager %v, state %v, IP %v", im.Name, im.Status.CurrentState, im.Status.IP)
	}

	// Create a new process manager client
	var err error
	endpoint := "tcp://" + imutil.GetURL(im.Status.IP, InstanceManagerProcessManagerServiceDefaultPort)
	if im.Status.APIVersion < 4 {
		caFile, certFile, keyFile, peerName := imTLSFiles()

		newClient := func() (*imclient.ProcessManagerClient, error) {
			ctx, cancel := context.WithCancel(context.Background())
			return imclient.NewProcessManagerClientWithTLS(ctx, cancel, endpoint,
				caFile, certFile, keyFile, peerName)
		}

		buildPlain := func() (*imclient.ProcessManagerClient, error) {
			ctx, cancel := context.WithCancel(context.Background())
			return imclient.NewProcessManagerClient(ctx, cancel, endpoint, nil)
		}

		checkVersion := func(c *imclient.ProcessManagerClient) error {
			version, err := c.VersionGet()
			if err != nil {
				return err
			}
			logrus.Tracef("Instance Manager Process Manager Service Client Version: %+v", version)
			return nil
		}

		processManagerClient, err := newIMClient(
			newClient,
			buildPlain,
			checkVersion,
			logrus.StandardLogger(), im.Name, im.Status.IP, "process manager",
		)
		if err != nil {
			return nil, errors.Wrapf(err,
				"failed to initialize process manager client for %v IP %v", im.Name, im.Status.IP)
		}
		return &InstanceManagerClient{
			ip:                       im.Status.IP,
			apiMinVersion:            im.Status.APIMinVersion,
			apiVersion:               im.Status.APIVersion,
			processManagerGrpcClient: processManagerClient,
		}, nil
	}

	// Create a new instance service client
	endpoint = "tcp://" + imutil.GetURL(im.Status.IP, InstanceManagerInstanceServiceDefaultPort)
	caFile, certFile, keyFile, peerName := imTLSFiles()

	newClient := func() (*imclient.InstanceServiceClient, error) {
		ctx, cancel := context.WithCancel(context.Background())
		return imclient.NewInstanceServiceClientWithTLS(ctx, cancel, endpoint,
			caFile, certFile, keyFile, peerName)
	}

	buildPlain := func() (*imclient.InstanceServiceClient, error) {
		ctx, cancel := context.WithCancel(context.Background())
		return imclient.NewInstanceServiceClient(ctx, cancel, endpoint, nil)
	}

	checkVersion := func(c *imclient.InstanceServiceClient) error {
		version, err := c.VersionGet()
		if err != nil {
			return err
		}
		logrus.Tracef("Instance Manager Instance Service Client Version: %+v", version)
		return nil
	}

	instanceServiceClient, err := newIMClient(
		newClient,
		buildPlain,
		checkVersion,
		logrus.StandardLogger(), im.Name, im.Status.IP, "instance service",
	)
	if err != nil {
		return nil, errors.Wrapf(err,
			"failed to initialize instance service client for %v IP %v", im.Name, im.Status.IP)
	}

	// TODO: consider evaluating im client version since we do the call anyway to validate the connection, i.e. fallback to non tls
	// This way we don't need the per call compatibility check, ref: `CheckInstanceManagerCompatibility`

	return &InstanceManagerClient{
		ip:                        im.Status.IP,
		apiMinVersion:             im.Status.APIMinVersion,
		apiVersion:                im.Status.APIVersion,
		instanceServiceGrpcClient: instanceServiceClient,
	}, nil
}

func parseInstance(p *imapi.Instance) *longhorn.InstanceProcess {
	if p == nil {
		return nil
	}

	paths := make([]longhorn.EngineFrontendNvmeTCPPath, 0, len(p.InstanceStatus.Paths))
	for _, path := range p.InstanceStatus.Paths {
		paths = append(paths, longhorn.EngineFrontendNvmeTCPPath{
			TargetIP:   path.TargetIP,
			TargetPort: int(path.TargetPort),
			EngineName: path.EngineName,
			NQN:        path.NQN,
			NGUID:      path.NGUID,
			ANAState:   path.ANAState,
		})
	}

	reservation, err := instanceReservationToVolumeReservation(p.InstanceStatus.Reservation, "")
	if err != nil {
		logrus.WithError(err).Warnf("Failed to parse the reservation state of instance %v", p.Name)
	}

	return &longhorn.InstanceProcess{
		Spec: longhorn.InstanceProcessSpec{
			Name:       p.Name,
			DataEngine: getDataEngineFromInstanceProcess(p),
		},
		Status: longhorn.InstanceProcessStatus{
			Type:            getTypeForInstance(longhorn.InstanceType(p.Type), p.Name),
			State:           longhorn.InstanceState(p.InstanceStatus.State),
			ErrorMsg:        p.InstanceStatus.ErrorMsg,
			Conditions:      p.InstanceStatus.Conditions,
			ActivePath:      p.InstanceStatus.ActivePath,
			PreferredPath:   p.InstanceStatus.PreferredPath,
			Paths:           paths,
			PortStart:       p.InstanceStatus.PortStart,
			PortEnd:         p.InstanceStatus.PortEnd,
			TargetPortStart: p.InstanceStatus.TargetPortStart,
			TargetPortEnd:   p.InstanceStatus.TargetPortEnd,
			UblkID:          p.InstanceStatus.UblkID,
			UUID:            p.InstanceStatus.UUID,
			Endpoint:        p.InstanceStatus.Endpoint,
			Frontend:        p.InstanceStatus.Frontend,
			Reservation:     reservation,
			// FIXME: These fields are not used, maybe we can deprecate them later.
			Listen: "",
		},
	}
}

func parseProcess(p *imapi.Process) *longhorn.InstanceProcess {
	if p == nil {
		return nil
	}

	return &longhorn.InstanceProcess{
		Spec: longhorn.InstanceProcessSpec{
			Name:       p.Name,
			DataEngine: longhorn.DataEngineTypeV1,
		},
		Status: longhorn.InstanceProcessStatus{
			Type:       getTypeForProcess(p.Name),
			State:      longhorn.InstanceState(p.ProcessStatus.State),
			ErrorMsg:   p.ProcessStatus.ErrorMsg,
			Conditions: p.ProcessStatus.Conditions,
			PortStart:  p.ProcessStatus.PortStart,
			PortEnd:    p.ProcessStatus.PortEnd,
			UUID:       p.ProcessStatus.UUID,

			// FIXME: These fields are not used, maybe we can deprecate them later.
			Listen:   "",
			Endpoint: "",
		},
	}
}

func getDataEngineFromInstanceProcess(p *imapi.Instance) longhorn.DataEngineType {
	if p.DataEngine != "" {
		return longhorn.DataEngineType(p.DataEngine)
	}

	// nolint:all
	return longhorn.DataEngineType(p.BackendStoreDriver)
}

func getTypeForInstance(instanceType longhorn.InstanceType, name string) longhorn.InstanceType {
	if instanceType != longhorn.InstanceTypeNone {
		return instanceType
	}

	if lhlonghorn.IsEngineProcess(name) {
		return longhorn.InstanceTypeEngine
	}

	return longhorn.InstanceTypeReplica
}

func getTypeForProcess(name string) longhorn.InstanceType {
	return getTypeForInstance(longhorn.InstanceTypeNone, name)
}

func getBinaryAndArgsForEngineProcessCreation(e *longhorn.Engine,
	frontend string, engineReplicaTimeout, replicaFileSyncHTTPClientTimeout int64,
	dataLocality longhorn.DataLocality, engineCLIAPIVersion int, encrypted bool) (string, []string, error) {

	args := []string{"controller", e.Spec.VolumeName,
		"--frontend", frontend,
	}

	if e.Spec.RevisionCounterDisabled {
		args = append(args, "--disableRevCounter")
	}

	if e.Spec.SalvageRequested {
		args = append(args, "--salvageRequested")
	}

	if engineCLIAPIVersion >= 6 {
		requestSize, err := util.GetActualBackendSize(e.Spec.VolumeSize, encrypted, engineCLIAPIVersion)
		if err != nil {
			return "", nil, err
		}
		requestCurrentSize, err := util.GetActualBackendSize(e.Status.CurrentSize, encrypted, engineCLIAPIVersion)
		if err != nil {
			return "", nil, err
		}
		args = append(args,
			"--size", strconv.FormatInt(requestSize, 10),
			"--current-size", strconv.FormatInt(requestCurrentSize, 10))
	}

	if engineCLIAPIVersion >= 7 {
		args = append(args,
			"--engine-replica-timeout", strconv.FormatInt(engineReplicaTimeout, 10),
			"--file-sync-http-client-timeout", strconv.FormatInt(replicaFileSyncHTTPClientTimeout, 10))

		if dataLocality == longhorn.DataLocalityStrictLocal {
			args = append(args, "--data-server-protocol", "unix")
		}

		if e.Spec.UnmapMarkSnapChainRemovedEnabled {
			args = append(args, "--unmap-mark-snap-chain-removed")
		}
	}

	if engineCLIAPIVersion >= 9 {
		args = append([]string{"--engine-instance-name", e.Name}, args...)
	}

	if engineCLIAPIVersion >= 10 {
		args = append(args, "--snapshot-max-count", strconv.Itoa(e.Spec.SnapshotMaxCount))
		args = append(args, "--snapshot-max-size", strconv.FormatInt(e.Spec.SnapshotMaxSize, 10))
	}

	if engineCLIAPIVersion >= 11 {
		args = append(args, "--rebuild-sync-concurrent-limit", strconv.Itoa(e.Spec.RebuildConcurrentSyncLimit))
	}

	for _, addr := range e.Status.CurrentReplicaAddressMap {
		args = append(args, "--replica", GetBackendReplicaURL(addr))
	}
	binary := filepath.Join(types.GetEngineBinaryDirectoryForEngineManagerContainer(e.Spec.Image), types.EngineBinaryName)

	return binary, args, nil
}

func getBinaryAndArgsForReplicaProcessCreation(r *longhorn.Replica,
	dataPath, backingImagePath string, dataLocality longhorn.DataLocality, portCount, engineCLIAPIVersion int, encrypted bool) (string, []string, error) {

	requestSize, err := util.GetActualBackendSize(r.Spec.VolumeSize, encrypted, engineCLIAPIVersion)
	if err != nil {
		return "", nil, err
	}

	args := []string{
		"replica", types.GetReplicaMountedDataPath(dataPath),
		"--size", strconv.FormatInt(requestSize, 10),
	}
	if backingImagePath != "" {
		args = append(args, "--backing-file", backingImagePath)
	}
	if r.Spec.RevisionCounterDisabled {
		args = append(args, "--disableRevCounter")
	}
	if engineCLIAPIVersion >= 7 {
		if engineCLIAPIVersion < 9 {
			// Replaced by the global --volume-name flag when engineCLIAPIVersion == 9.
			args = append(args, "--volume-name", r.Spec.VolumeName)
		}

		if dataLocality == longhorn.DataLocalityStrictLocal {
			args = append(args, "--data-server-protocol", "unix")
		}

		if r.Spec.UnmapMarkDiskChainRemovedEnabled {
			args = append(args, "--unmap-mark-disk-chain-removed")
		}
	}

	if engineCLIAPIVersion >= 9 {
		args = append(args, "--replica-instance-name", r.Name)
		args = append([]string{"--volume-name", r.Spec.VolumeName}, args...)
	}

	if engineCLIAPIVersion >= 10 {
		args = append(args, "--snapshot-max-count", strconv.Itoa(r.Spec.SnapshotMaxCount))
		args = append(args, "--snapshot-max-size", strconv.FormatInt(r.Spec.SnapshotMaxSize, 10))
	}

	if encrypted && engineCLIAPIVersion >= lhtypes.CliAPIVersionForSupportingExtendLuks2HeaderSize {
		args = append(args, "--encrypted")
	}

	// 3 ports are already used by replica server, data server and syncagent server
	syncAgentPortCount := portCount - 3
	args = append(args, "--sync-agent-port-count", strconv.Itoa(syncAgentPortCount))

	binary := filepath.Join(types.GetEngineBinaryDirectoryForReplicaManagerContainer(r.Spec.Image), types.EngineBinaryName)

	return binary, args, nil
}

type EngineInstanceCreateRequest struct {
	Engine                           *longhorn.Engine
	Encrypted                        bool
	ExtraLUKS2HeaderSpaceRequired    bool
	VolumeFrontend                   longhorn.VolumeFrontend
	UblkQueueDepth                   int
	UblkNumberOfQueue                int
	EngineReplicaTimeout             int64
	ReplicaFileSyncHTTPClientTimeout int64
	DataLocality                     longhorn.DataLocality
	DataLayoutType                   imrpc.DataLayoutType
	EngineCLIAPIVersion              int
	UpgradeRequired                  bool
	InitiatorAddress                 string
	TargetAddress                    string
	SharedBlock                      bool
	// Reservation is the NVMe reservation state for a shared block engine to
	// restore, with the epoch of the engine.
	Reservation *longhorn.VolumeReservation
	// VolumeUID identifies the lifetime of the volume, so that the state of a
	// deleted volume is never restored to a new volume with the same name.
	VolumeUID string
}

// EngineInstanceCreate creates a new engine instance
func (c *InstanceManagerClient) EngineInstanceCreate(req *EngineInstanceCreateRequest) (*longhorn.InstanceProcess, error) {
	if err := CheckInstanceManagerCompatibility(c.apiMinVersion, c.apiVersion); err != nil {
		return nil, err
	}

	binary := ""
	args := []string{}
	replicaAddresses := map[string]string{}

	var err error

	frontend, err := GetEngineInstanceFrontend(req.Engine.Spec.DataEngine, req.VolumeFrontend)
	if err != nil {
		return nil, err
	}

	volumeSize := req.Engine.Spec.VolumeSize
	switch req.Engine.Spec.DataEngine {
	case longhorn.DataEngineTypeV1:
		binary, args, err = getBinaryAndArgsForEngineProcessCreation(req.Engine, frontend, req.EngineReplicaTimeout, req.ReplicaFileSyncHTTPClientTimeout, req.DataLocality, req.EngineCLIAPIVersion, req.Encrypted)
		if err != nil {
			return nil, err
		}
	case longhorn.DataEngineTypeV2:
		replicaAddresses = req.Engine.Status.CurrentReplicaAddressMap
		// v2 target doesn't need frontend - it will be set by initiator (EngineFrontend)
		if req.ExtraLUKS2HeaderSpaceRequired {
			volumeSize, err = util.GetActualBackendSize(req.Engine.Spec.VolumeSize, req.Encrypted, lhtypes.CliAPIVersionExtraLUKS2HeaderReservation)
			if err != nil {
				return nil, err
			}
		}
	case longhorn.DataEngineTypeLocal:
		replicaAddresses = req.Engine.Spec.ReplicaAddressMap
	}

	if c.GetAPIVersion() < 4 {
		/* Fall back to the old way of creating engine process */
		process, err := c.processManagerGrpcClient.ProcessCreate(req.Engine.Name, binary, DefaultEnginePortCount, args, []string{DefaultPortArg})
		if err != nil {
			return nil, err
		}
		return parseProcess(imapi.RPCToProcess(process)), nil
	}

	instance, err := c.instanceServiceGrpcClient.InstanceCreate(&imclient.InstanceCreateRequest{
		BackendStoreDriver: string(req.Engine.Spec.DataEngine), // nolint: staticcheck
		DataEngine:         string(req.Engine.Spec.DataEngine),
		Name:               req.Engine.Name,
		InstanceType:       string(longhorn.InstanceManagerTypeEngine),
		VolumeName:         req.Engine.Spec.VolumeName,
		Size:               uint64(volumeSize),
		PortCount:          DefaultEnginePortCount,
		PortArgs:           []string{DefaultPortArg},
		DataLayoutType:     req.DataLayoutType,

		Binary:     binary,
		BinaryArgs: args,

		Engine: imclient.EngineCreateRequest{
			ReplicaAddressMap: replicaAddresses,
			Frontend:          frontend,
			UblkQueueDepth:    req.UblkQueueDepth,
			UblkNumberOfQueue: req.UblkNumberOfQueue,
			UpgradeRequired:   req.UpgradeRequired,
			InitiatorAddress:  req.InitiatorAddress,
			TargetAddress:     req.TargetAddress,
			SalvageRequested:  req.Engine.Spec.SalvageRequested,
			SnapshotMaxCount:  req.Engine.Spec.SnapshotMaxCount,
			SharedBlock:       req.SharedBlock,
			Reservation:       volumeReservationToInstanceReservation(req.Reservation, req.VolumeUID),
		},
	})

	if err != nil {
		return nil, err
	}
	return parseInstance(instance), nil
}

type ReplicaInstanceCreateRequest struct {
	Replica                       *longhorn.Replica
	ProvisioningMode              longhorn.ProvisioningMode
	DiskName                      string
	DataPath                      string
	BackingImagePath              string
	DataLocality                  longhorn.DataLocality
	EngineCLIAPIVersion           int
	Encrypted                     bool
	ExtraLUKS2HeaderSpaceRequired bool
}

// EngineFrontendInstanceCreateRequest contains the parameters to create an engine frontend (initiator) instance
type EngineFrontendInstanceCreateRequest struct {
	EngineFrontend                *longhorn.EngineFrontend
	VolumeFrontend                longhorn.VolumeFrontend
	UblkQueueDepth                int
	UblkNumberOfQueue             int
	NvmeTcpNrIoQueues             int
	TargetIP                      string
	TargetPort                    int
	EngineName                    string
	Encrypted                     bool
	ExtraLUKS2HeaderSpaceRequired bool
	SharedBlock                   bool
}

func getEngineFrontendInstanceSize(ef *longhorn.EngineFrontend) int64 {
	if ef == nil {
		return 0
	}
	if ef.Spec.Size != 0 {
		return ef.Spec.Size
	}
	return ef.Spec.VolumeSize
}

// EngineFrontendInstanceCreate creates a new engine frontend (initiator) instance for v2 data engine
func (c *InstanceManagerClient) EngineFrontendInstanceCreate(req *EngineFrontendInstanceCreateRequest) (*longhorn.InstanceProcess, error) {
	if err := CheckInstanceManagerCompatibility(c.apiMinVersion, c.apiVersion); err != nil {
		return nil, err
	}

	frontend, err := GetEngineInstanceFrontend(req.EngineFrontend.Spec.DataEngine, req.VolumeFrontend)
	if err != nil {
		return nil, err
	}

	// EngineFrontend (initiator) is only supported in v2 data engine and API version >= 4
	if c.GetAPIVersion() < 4 {
		return nil, fmt.Errorf("engine frontend (initiator) requires instance manager API version >= 4")
	}

	volumeSize := getEngineFrontendInstanceSize(req.EngineFrontend)
	if req.ExtraLUKS2HeaderSpaceRequired {
		volumeSize, err = util.GetActualBackendSize(getEngineFrontendInstanceSize(req.EngineFrontend), req.Encrypted, lhtypes.CliAPIVersionExtraLUKS2HeaderReservation)
		if err != nil {
			return nil, err
		}
	}

	targetAddress := util.BuildTargetAddress(req.TargetIP, req.TargetPort)

	instance, err := c.instanceServiceGrpcClient.InstanceCreate(&imclient.InstanceCreateRequest{
		BackendStoreDriver: string(req.EngineFrontend.Spec.DataEngine), // nolint: staticcheck
		DataEngine:         string(req.EngineFrontend.Spec.DataEngine),
		Name:               req.EngineFrontend.Name,
		InstanceType:       string(longhorn.InstanceTypeEngineFrontend), // v2 initiator
		VolumeName:         req.EngineFrontend.Spec.VolumeName,
		Size:               uint64(volumeSize),
		PortCount:          DefaultEnginePortCount,
		PortArgs:           []string{DefaultPortArg},

		EngineFrontend: imclient.EngineFrontendCreateRequest{
			Frontend:          frontend,
			UblkQueueDepth:    req.UblkQueueDepth,
			UblkNumberOfQueue: req.UblkNumberOfQueue,
			NvmeTcpNrIoQueues: req.NvmeTcpNrIoQueues,
			TargetAddress:     targetAddress,
			EngineName:        req.EngineName,
			SharedBlock:       req.SharedBlock,
		},
	})

	if err != nil {
		return nil, err
	}
	return parseInstance(instance), nil
}

// EngineFrontendSwitchOverTarget switches over the target for an engine frontend instance
func (c *InstanceManagerClient) EngineFrontendSwitchOverTarget(dataEngine longhorn.DataEngineType, name, targetAddress, engineName, switchoverPhase string) error {
	if c.GetAPIVersion() < 4 {
		return fmt.Errorf("engine frontend switch over target requires instance manager API version >= 4")
	}
	return c.instanceServiceGrpcClient.InstanceSwitchOverTarget(string(dataEngine), name, string(longhorn.InstanceTypeEngineFrontend), targetAddress, engineName, switchoverPhase)
}

// EngineFrontendSuspend suspends the engine frontend instance
func (c *InstanceManagerClient) EngineFrontendSuspend(dataEngine longhorn.DataEngineType, name string) error {
	if c.GetAPIVersion() < 4 {
		return fmt.Errorf("engine frontend suspend requires instance manager API version >= 4")
	}
	return c.instanceServiceGrpcClient.InstanceSuspend(string(dataEngine), name, string(longhorn.InstanceTypeEngineFrontend))
}

// EngineFrontendResume resumes the engine frontend instance
func (c *InstanceManagerClient) EngineFrontendResume(dataEngine longhorn.DataEngineType, name string) error {
	if c.GetAPIVersion() < 4 {
		return fmt.Errorf("engine frontend resume requires instance manager API version >= 4")
	}
	return c.instanceServiceGrpcClient.InstanceResume(string(dataEngine), name, string(longhorn.InstanceTypeEngineFrontend))
}

// ReplicaInstanceCreate creates a new replica instance
func (c *InstanceManagerClient) ReplicaInstanceCreate(req *ReplicaInstanceCreateRequest) (*longhorn.InstanceProcess, error) {
	if err := CheckInstanceManagerCompatibility(c.apiMinVersion, c.apiVersion); err != nil {
		return nil, err
	}
	binary := ""
	args := []string{}
	var err error
	if types.IsDataEngineV1(req.Replica.Spec.DataEngine) {
		binary, args, err = getBinaryAndArgsForReplicaProcessCreation(req.Replica, req.DataPath, req.BackingImagePath, req.DataLocality, DefaultReplicaPortCountV1, req.EngineCLIAPIVersion, req.Encrypted)
		if err != nil {
			return nil, err
		}
	}

	if c.GetAPIVersion() < 4 {
		/* Fall back to the old way of creating replica process */
		process, err := c.processManagerGrpcClient.ProcessCreate(req.Replica.Name, binary, DefaultReplicaPortCountV1, args, []string{DefaultPortArg})
		if err != nil {
			return nil, err
		}
		return parseProcess(imapi.RPCToProcess(process)), nil
	}

	portCount := DefaultReplicaPortCountV1
	volumeSize := req.Replica.Spec.VolumeSize
	if types.IsDataEngineLocal(req.Replica.Spec.DataEngine) {
		// Local replicas are kernel block devices without ports.
		portCount = 0
	}
	if types.IsDataEngineV2(req.Replica.Spec.DataEngine) {
		portCount = DefaultReplicaPortCountV2
		if req.ExtraLUKS2HeaderSpaceRequired {
			volumeSize, err = util.GetActualBackendSize(req.Replica.Spec.VolumeSize, req.Encrypted, lhtypes.CliAPIVersionExtraLUKS2HeaderReservation)
			if err != nil {
				return nil, err
			}
		}
	}

	instance, err := c.instanceServiceGrpcClient.InstanceCreate(&imclient.InstanceCreateRequest{
		BackendStoreDriver: string(req.Replica.Spec.DataEngine), // nolint: staticcheck
		DataEngine:         string(req.Replica.Spec.DataEngine),
		Name:               req.Replica.Name,
		InstanceType:       string(longhorn.InstanceManagerTypeReplica),
		VolumeName:         req.Replica.Spec.VolumeName,
		Size:               uint64(volumeSize),
		PortCount:          portCount,
		PortArgs:           []string{DefaultPortArg},

		Binary:     binary,
		BinaryArgs: args,

		Replica: imclient.ReplicaCreateRequest{
			DiskName:         req.DiskName,
			DiskUUID:         req.Replica.Spec.DiskID,
			ProvisioningMode: string(req.ProvisioningMode),
			BackingImageName: req.Replica.Spec.BackingImage,
		},
	})
	if err != nil {
		return nil, err
	}
	return parseInstance(instance), nil
}

// ShardInstanceCreateRequest carries the parameters for creating a shard instance.
type ShardInstanceCreateRequest struct {
	Shard   *longhorn.Shard
	LvsName string
	LvsUUID string
}

// ShardInstanceCreate creates a new shard instance on the InstanceManager running on the shard's node.
func (c *InstanceManagerClient) ShardInstanceCreate(req *ShardInstanceCreateRequest) (*longhorn.InstanceProcess, error) {
	if err := CheckInstanceManagerCompatibility(c.apiMinVersion, c.apiVersion); err != nil {
		return nil, err
	}

	instance, err := c.instanceServiceGrpcClient.InstanceCreate(&imclient.InstanceCreateRequest{
		BackendStoreDriver: string(longhorn.DataEngineTypeV2), // nolint: staticcheck
		DataEngine:         string(longhorn.DataEngineTypeV2),
		Name:               req.Shard.Name,
		InstanceType:       InstanceTypeShard,
		VolumeName:         req.Shard.Spec.ShardGroupName,
		Size:               uint64(req.Shard.Spec.Size),
		PortCount:          DefaultReplicaPortCountV2,
		PortArgs:           []string{DefaultPortArg},
		Shard: imclient.ShardCreateRequest{
			LvsName:   req.LvsName,
			LvsUUID:   req.LvsUUID,
			SlotIndex: uint32(req.Shard.Spec.SlotIndex),
		},
	})
	if err != nil {
		return nil, err
	}
	return parseInstance(instance), nil
}

// ShardGroupInstanceCreateRequest carries the parameters for provisioning a ShardGroup
// process, which owns an EC volume's storage (its lvstore) the way a Replica process owns
// a RAID1 volume's data.
type ShardGroupInstanceCreateRequest struct {
	ShardGroup *longhorn.ShardGroup
	Size       uint64

	// ShardAddressMap maps each shard slot index to its NVMe-oF address `ip:port`, matching
	// the ECShardAddressMap on the ShardGroup status.
	ShardAddressMap map[string]string

	// SalvageRequested is set on re-bind after engine-node failover, so the SPDK service
	// reuses the existing lvstore instead of creating a new one.
	SalvageRequested bool
}

// ShardGroupInstanceCreate creates a ShardGroup process instance on the InstanceManager
// running on ShardGroup.Spec.NodeID. Internally the SPDK service connects to all k+m
// shard NVMe-oF endpoints, builds bdev_ec, creates the lvol store and head lvol, and
// exports the head lvol via NVMe-oF for the engine to consume.
func (c *InstanceManagerClient) ShardGroupInstanceCreate(req *ShardGroupInstanceCreateRequest) (*longhorn.InstanceProcess, error) {
	if err := CheckInstanceManagerCompatibility(c.apiMinVersion, c.apiVersion); err != nil {
		return nil, err
	}

	shards := make(map[string]*imrpc.ShardEndpoint, len(req.ShardAddressMap))
	for slotStr, addr := range req.ShardAddressMap {
		slot, err := strconv.ParseUint(slotStr, 10, 32)
		if err != nil {
			return nil, errors.Wrapf(err, "invalid slot index %q for shardgroup %v", slotStr, req.ShardGroup.Name)
		}
		// shards is keyed by the Shard CR name `<shardGroupName>-<slotIndex>`, the same key the
		// controller uses for shard replace and force-fail lookups.
		shardName := fmt.Sprintf("%s-%d", req.ShardGroup.Name, slot)
		shards[shardName] = &imrpc.ShardEndpoint{
			Address:   addr,
			SlotIndex: uint32(slot),
		}
	}

	instance, err := c.instanceServiceGrpcClient.InstanceCreate(&imclient.InstanceCreateRequest{
		BackendStoreDriver: string(longhorn.DataEngineTypeV2), // nolint: staticcheck
		DataEngine:         string(longhorn.DataEngineTypeV2),
		Name:               req.ShardGroup.Name,
		InstanceType:       InstanceTypeShardGroup,
		VolumeName:         req.ShardGroup.Spec.VolumeName,
		Size:               req.Size,
		PortCount:          DefaultEnginePortCount,
		PortArgs:           []string{DefaultPortArg},
		ShardGroup: imclient.ShardGroupCreateRequest{
			DataChunks:       uint32(req.ShardGroup.Spec.DataChunks),
			ParityChunks:     uint32(req.ShardGroup.Spec.ParityChunks),
			StripSizeKb:      uint32(req.ShardGroup.Spec.StripSizeKB),
			Shards:           shards,
			SalvageRequested: req.SalvageRequested,
		},
	})
	if err != nil {
		return nil, err
	}
	return parseInstance(instance), nil
}

// LocalReplicaInstanceExpand expands the LV backing a local replica to size
// bytes. The caller names the size explicitly rather than the client reading
// it off the replica, whose informer copy may lag behind the engine spec.
func (c *InstanceManagerClient) LocalReplicaInstanceExpand(replica *longhorn.Replica, diskName string, size int64) error {
	if !types.IsDataEngineLocal(replica.Spec.DataEngine) {
		return fmt.Errorf("replica %v does not use the local data engine", replica.Name)
	}
	if size <= 0 {
		return fmt.Errorf("invalid expansion size %v for local replica %v", size, replica.Name)
	}
	_, err := c.instanceServiceGrpcClient.LocalReplicaInstanceExpand(
		replica.Name, diskName, replica.Spec.DiskID, uint64(size))
	return err
}

// InstanceDelete deletes the instance by name. UUID will be validated if not empty.
func (c *InstanceManagerClient) InstanceDelete(dataEngine longhorn.DataEngineType, name, uuid, kind, diskUUID string, cleanupRequired bool) (err error) {
	if c.GetAPIVersion() < 4 {
		/* Fall back to the old way of deleting process */
		_, err = c.processManagerGrpcClient.ProcessDelete(name, uuid)
	} else {
		_, err = c.instanceServiceGrpcClient.InstanceDelete(string(dataEngine), name, uuid, kind, diskUUID, cleanupRequired)
	}

	return err
}

// InstanceGet returns the instance process
func (c *InstanceManagerClient) InstanceGet(dataEngine longhorn.DataEngineType, name, kind string) (*longhorn.InstanceProcess, error) {
	if err := CheckInstanceManagerCompatibility(c.apiMinVersion, c.apiVersion); err != nil {
		return nil, err
	}

	if c.GetAPIVersion() < 4 {
		/* Fall back to the old way of getting process */
		process, err := c.processManagerGrpcClient.ProcessGet(name)
		if err != nil {
			return nil, err
		}
		return parseProcess(imapi.RPCToProcess(process)), nil
	}

	instance, err := c.instanceServiceGrpcClient.InstanceGet(string(dataEngine), name, kind)
	if err != nil {
		return nil, err
	}
	return parseInstance(instance), nil
}

// EngineInstanceReservationGet returns the NVMe reservation state the target of
// a shared block engine persists through power loss, or nil if it is unknown.
// nodeID is the node the engine runs on.
func (c *InstanceManagerClient) EngineInstanceReservationGet(e *longhorn.Engine, nodeID string) (*longhorn.VolumeReservation, error) {
	if err := CheckInstanceManagerCompatibility(c.apiMinVersion, c.apiVersion); err != nil {
		return nil, err
	}

	instance, err := c.instanceServiceGrpcClient.InstanceGet(string(e.Spec.DataEngine), e.Name, string(longhorn.InstanceManagerTypeEngine))
	if err != nil {
		return nil, err
	}
	return instanceReservationToVolumeReservation(instance.InstanceStatus.Reservation, nodeID)
}

// EngineInstanceReservationCleanup removes the NVMe reservation state a shared
// block engine persisted on the node of the instance manager. It is required
// only when the volume is deleted, after its engine is deleted.
func (c *InstanceManagerClient) EngineInstanceReservationCleanup(dataEngine longhorn.DataEngineType, volumeName string) error {
	if err := CheckInstanceManagerCompatibility(c.apiMinVersion, c.apiVersion); err != nil {
		return err
	}
	return c.instanceServiceGrpcClient.InstanceReservationCleanup(string(dataEngine), volumeName)
}

func volumeReservationToInstanceReservation(r *longhorn.VolumeReservation, volumeUID string) *imapi.ReservationState {
	if r == nil {
		return nil
	}

	res := &imapi.ReservationState{
		Epoch:        uint64(r.Epoch),
		Type:         uint32(r.Type),
		HolderHostID: r.HolderHostID,
		Registrants:  []imapi.ReservationRegistrant{},
		VolumeUID:    volumeUID,
	}
	// The keys were formatted by instanceReservationToVolumeReservation, but
	// skip any registrant whose key cannot be parsed rather than failing the
	// engine creation.
	if key, err := strconv.ParseUint(r.HolderKey, 0, 64); err == nil {
		res.HolderKey = key
	}
	for _, reg := range r.Registrants {
		key, err := strconv.ParseUint(reg.Key, 0, 64)
		if err != nil {
			continue
		}
		res.Registrants = append(res.Registrants, imapi.ReservationRegistrant{Key: key, HostID: reg.HostID})
	}
	return res
}

func instanceReservationToVolumeReservation(r *imapi.ReservationState, nodeID string) (*longhorn.VolumeReservation, error) {
	if r == nil {
		return nil, nil
	}
	if r.Epoch > math.MaxInt64 {
		return nil, fmt.Errorf("invalid reservation epoch %v", r.Epoch)
	}

	res := &longhorn.VolumeReservation{
		Epoch:        int64(r.Epoch),
		NodeID:       nodeID,
		Type:         longhorn.VolumeReservationType(r.Type),
		HolderHostID: r.HolderHostID,
		Registrants:  []longhorn.VolumeReservationRegistrant{},
	}
	if r.HolderKey != 0 {
		res.HolderKey = formatReservationKey(r.HolderKey)
	}
	for _, reg := range r.Registrants {
		res.Registrants = append(res.Registrants, longhorn.VolumeReservationRegistrant{
			Key:    formatReservationKey(reg.Key),
			HostID: reg.HostID,
		})
	}
	return res, nil
}

func formatReservationKey(key uint64) string {
	return fmt.Sprintf("%#x", key)
}

// InstanceGetBinary returns the binary name of the instance
func (c *InstanceManagerClient) InstanceGetBinary(dataEngine longhorn.DataEngineType, name, kind, diskUUID string) (string, error) {
	if err := CheckInstanceManagerCompatibility(c.apiMinVersion, c.apiVersion); err != nil {
		return "", err
	}

	if c.GetAPIVersion() < 4 {
		/* Fall back to the old way of getting binary name */
		process, err := c.processManagerGrpcClient.ProcessGet(name)
		if err != nil {
			return "", err
		}
		return imapi.RPCToProcess(process).Binary, nil
	}

	instance, err := c.instanceServiceGrpcClient.InstanceGet(string(dataEngine), name, kind)
	if err != nil {
		return "", err
	}

	if instance.InstanceProccessSpec == nil {
		return "", fmt.Errorf("instance %v has no InstanceProccessSpec", name)
	}
	return instance.InstanceProccessSpec.Binary, nil
}

// InstanceLog returns a grpc stream that will be closed when the passed context is cancelled or the underlying grpc client is closed
func (c *InstanceManagerClient) InstanceLog(ctx context.Context, dataEngine longhorn.DataEngineType, name, kind string) (*imapi.LogStream, error) {
	if err := CheckInstanceManagerCompatibility(c.apiMinVersion, c.apiVersion); err != nil {
		return nil, err
	}

	if c.GetAPIVersion() < 4 {
		/* Fall back to the old way of logging process */
		return c.processManagerGrpcClient.ProcessLog(ctx, name)
	}

	return c.instanceServiceGrpcClient.InstanceLog(ctx, string(dataEngine), name, kind)
}

// InstanceWatch returns a grpc stream that will be closed when the passed context is cancelled or the underlying grpc client is closed
func (c *InstanceManagerClient) InstanceWatch(ctx context.Context) (interface{}, error) {
	if err := CheckInstanceManagerCompatibility(c.apiMinVersion, c.apiVersion); err != nil {
		return nil, err
	}

	if c.GetAPIVersion() < 4 {
		/* Fall back to the old way of creating replica process */
		return c.processManagerGrpcClient.ProcessWatch(ctx)
	}

	return c.instanceServiceGrpcClient.InstanceWatch(ctx)
}

// InstanceList returns a map of instance name to instance process
func (c *InstanceManagerClient) InstanceList() (map[string]longhorn.InstanceProcess, error) {
	if err := CheckInstanceManagerCompatibility(c.apiMinVersion, c.apiVersion); err != nil {
		return nil, err
	}

	result := map[string]longhorn.InstanceProcess{}

	if c.GetAPIVersion() < 4 {
		/* Fall back to the old way of listing processes */
		processes, err := c.processManagerGrpcClient.ProcessList()
		if err != nil {
			return nil, err
		}
		result := map[string]longhorn.InstanceProcess{}
		for name, process := range processes {
			result[name] = *parseProcess(imapi.RPCToProcess(process))
		}
		return result, nil
	}

	instances, err := c.instanceServiceGrpcClient.InstanceList()
	if err != nil {
		return nil, err
	}
	for name, instance := range instances {
		result[name] = *parseInstance(instance)
	}

	return result, nil
}

type EngineInstanceUpgradeRequest struct {
	Engine                           *longhorn.Engine
	Encrypted                        bool
	VolumeFrontend                   longhorn.VolumeFrontend
	EngineReplicaTimeout             int64
	ReplicaFileSyncHTTPClientTimeout int64
	DataLocality                     longhorn.DataLocality
	EngineCLIAPIVersion              int
}

// EngineInstanceUpgrade upgrades the engine process
func (c *InstanceManagerClient) EngineInstanceUpgrade(req *EngineInstanceUpgradeRequest) (*longhorn.InstanceProcess, error) {
	engine := req.Engine
	switch engine.Spec.DataEngine {
	case longhorn.DataEngineTypeV1:
		return c.engineInstanceUpgrade(req)
	case longhorn.DataEngineTypeV2:
		/* TODO: Handle SPDK engine upgrade */
		return nil, fmt.Errorf("SPDK engine upgrade is not supported yet")
	default:
		return nil, fmt.Errorf("unknown data engine %v", engine.Spec.DataEngine)
	}
}

func (c *InstanceManagerClient) engineInstanceUpgrade(req *EngineInstanceUpgradeRequest) (*longhorn.InstanceProcess, error) {
	if err := CheckInstanceManagerCompatibility(c.apiMinVersion, c.apiVersion); err != nil {
		return nil, err
	}

	frontend, err := GetEngineInstanceFrontend(req.Engine.Spec.DataEngine, req.VolumeFrontend)
	if err != nil {
		return nil, err
	}
	args := []string{"controller", req.Engine.Spec.VolumeName, "--frontend", frontend, "--upgrade"}
	for _, addr := range req.Engine.Spec.UpgradedReplicaAddressMap {
		args = append(args, "--replica", GetBackendReplicaURL(addr))
	}

	if req.Engine.Spec.RevisionCounterDisabled {
		args = append(args, "--disableRevCounter")
	}

	if req.EngineCLIAPIVersion >= 6 {
		requestSize := req.Engine.Spec.VolumeSize
		requestCurrentSize := req.Engine.Status.CurrentSize
		if req.Encrypted {
			is16MiBHeaderPkgVersion, err := util.IsCryptsetupVerWithFixed16MiBHeaderSize()
			if err != nil {
				return nil, err
			}
			if is16MiBHeaderPkgVersion {
				requestSize = lhtypes.GetBackendSize(req.Engine.Spec.VolumeSize, req.Encrypted, req.EngineCLIAPIVersion)
				requestCurrentSize = lhtypes.GetBackendSize(req.Engine.Status.CurrentSize, req.Encrypted, req.EngineCLIAPIVersion)
			}
		}
		args = append(args,
			"--size", strconv.FormatInt(requestSize, 10),
			"--current-size", strconv.FormatInt(requestCurrentSize, 10))
	}

	if req.EngineCLIAPIVersion >= 7 {
		args = append(args,
			"--engine-replica-timeout", strconv.FormatInt(req.EngineReplicaTimeout, 10),
			"--file-sync-http-client-timeout", strconv.FormatInt(req.ReplicaFileSyncHTTPClientTimeout, 10))

		if req.DataLocality == longhorn.DataLocalityStrictLocal {
			args = append(args,
				"--data-server-protocol", "unix")
		}

		if req.Engine.Spec.UnmapMarkSnapChainRemovedEnabled {
			args = append(args, "--unmap-mark-snap-chain-removed")
		}
	}

	if req.EngineCLIAPIVersion >= 9 {
		args = append([]string{"--engine-instance-name", req.Engine.Name}, args...)
	}

	binary := filepath.Join(types.GetEngineBinaryDirectoryForEngineManagerContainer(req.Engine.Spec.Image), types.EngineBinaryName)

	if c.GetAPIVersion() < 4 {
		process, err := c.processManagerGrpcClient.ProcessReplace(
			req.Engine.Name, binary, DefaultEnginePortCount, args, []string{DefaultPortArg}, DefaultTerminateSignal)
		if err != nil {
			return nil, err
		}
		return parseProcess(imapi.RPCToProcess(process)), nil
	}

	instance, err := c.instanceServiceGrpcClient.InstanceReplace(string(req.Engine.Spec.DataEngine), req.Engine.Name,
		string(longhorn.InstanceManagerTypeEngine), binary, DefaultEnginePortCount, args, []string{DefaultPortArg}, DefaultTerminateSignal)
	if err != nil {
		return nil, err
	}
	return parseInstance(instance), nil
}

// VersionGet returns the version of the instance manager
func (c *InstanceManagerClient) VersionGet() (int, int, int, int, error) {
	var err error
	var output *immeta.VersionOutput

	if c.GetAPIVersion() < 4 {
		/* Fall back to the old way of getting version */
		output, err = c.processManagerGrpcClient.VersionGet()
	} else {
		output, err = c.instanceServiceGrpcClient.VersionGet()
	}
	if err != nil {
		return 0, 0, 0, 0, err
	}
	return output.InstanceManagerAPIMinVersion, output.InstanceManagerAPIVersion,
		output.InstanceManagerProxyAPIMinVersion, output.InstanceManagerProxyAPIVersion, nil
}

func (c *InstanceManagerClient) LogSetLevel(dataEngine longhorn.DataEngineType, component, level string) error {
	if err := CheckInstanceManagerCompatibility(c.apiMinVersion, c.apiVersion); err != nil {
		return err
	}

	if c.GetAPIVersion() < 6 {
		return nil
	}

	return c.instanceServiceGrpcClient.LogSetLevel(string(dataEngine), component, level)
}

func (c *InstanceManagerClient) LogSetFlags(dataEngine longhorn.DataEngineType, component, flags string) error {
	if err := CheckInstanceManagerCompatibility(c.apiMinVersion, c.apiVersion); err != nil {
		return err
	}

	if c.GetAPIVersion() < 6 {
		return nil
	}

	return c.instanceServiceGrpcClient.LogSetFlags(string(dataEngine), component, flags)
}
