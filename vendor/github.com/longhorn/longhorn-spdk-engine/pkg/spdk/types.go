package spdk

import (
	"crypto/tls"
	"encoding/hex"
	"fmt"
	"hash/fnv"
	"net"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/google/uuid"

	"github.com/longhorn/types/pkg/generated/spdkrpc"

	spdkclient "github.com/longhorn/go-spdk-helper/pkg/spdk/client"
	spdktypes "github.com/longhorn/go-spdk-helper/pkg/spdk/types"

	"github.com/longhorn/longhorn-spdk-engine/pkg/client"
	"github.com/longhorn/longhorn-spdk-engine/pkg/types"
	"github.com/longhorn/longhorn-spdk-engine/pkg/util"
)

const (
	DiskTypeFilesystem = "filesystem"
	DiskTypeBlock      = "block"

	ReplicaRebuildingLvolSuffix         = "rebuilding"
	ReplicaExpiredLvolSuffix            = "expired"
	ReplicaCloningLvolSuffix            = "cloning"
	RebuildingSnapshotNamePrefix        = "rebuild"
	ReplicaCloneEntrypointLvolInfix     = "clone-ep"
	ReplicaCloneEntrypointTmpHeadSuffix = "tmp-head"

	SyncTimeout = 60 * time.Minute

	maxRetries    = 30
	retryInterval = 1 * time.Second

	disconnectMaxRetries    = 5
	disconnectRetryInterval = 1 * time.Second

	MaxShallowCopyWaitTime   = 72 * time.Hour
	ShallowCopyCheckInterval = 3 * time.Second

	MaxSnapshotCloneWaitTime         = 72 * time.Hour
	SnapshotCloneStatusCheckInterval = 3 * time.Second

	// sharedBlockMaxFrontends is the number of controller IDs a shared block
	// engine target accepts, so up to this many hosts can connect at the same
	// time. It matches SPDK_NVMF_MAX_NUM_REGISTRANTS, the maximum number of NVMe
	// reservation registrants per namespace.
	sharedBlockMaxFrontends = 16

	// reservationPtplSubDir is the directory under the metadata directory that
	// holds the NVMe reservation ptpl files of shared block engine targets.
	reservationPtplSubDir = "reservations"
)

const (
	// Timeouts for RAID base bdev (replica)
	// The ctrlr_loss_timeout_sec setting applies to the base bdev's NVMe controller
	// and defines the timeout duration (30 seconds) for SPDK to attempt reconnecting to the controller
	// after losing connection.
	//
	// When an instance manager containing a replica is deleted, SPDK starts to reconnect to the base bdev's controller.
	// If the connection cannot be reestablished within the ctrlr_loss_timeout_sec period, the base bdev is removed from the RAID bdev.
	//
	// Because the ctrl-loss-tmo for the NVMe/TCP initiator connecting to the RAID target is also set to 30 seconds,
	// replicaCtrlrLossTimeoutSec and replicaFastIOFailTimeoutSec are set to 15 seconds and 10 seconds, respectively.
	//
	// If an I/O operation to a replica (base bdev) is unresponsive within 10 seconds, an I/O error is returned,
	// and the base bdev is deleted after 5 seconds.
	replicaCtrlrLossTimeoutSec  = 15
	replicaReconnectDelaySec    = 2
	replicaFastIOFailTimeoutSec = 10
	replicaTransportAckTimeout  = 10
	replicaKeepAliveTimeoutMs   = 10000
	replicaMultipath            = "disable"
)

var (
	cloneEntrypointLvolSeparator = "-" + ReplicaCloneEntrypointLvolInfix + "-"

	// reservedNameTokens are substrings that must not appear in user-supplied
	// replica or snapshot names. Their presence would cause the classification
	// helpers (IsCloneEntrypointLvol, IsCloneEntrypointTmpHeadLvol, etc.) and
	// extraction helpers (GetSourceReplicaNameFromCloneEntrypointLvolName, etc.)
	// to misidentify ordinary lvols as internal objects.
	reservedNameTokens = []string{cloneEntrypointLvolSeparator}
	reservedNameSuffix = "-" + ReplicaCloneEntrypointTmpHeadSuffix
)

// ValidateReplicaOrSnapshotName checks that a user-supplied replica or snapshot
// name does not contain reserved tokens that would confuse the internal lvol
// classification and extraction helpers.
func ValidateReplicaOrSnapshotName(name string) error {
	for _, token := range reservedNameTokens {
		if strings.Contains(name, token) {
			return fmt.Errorf("name %q contains reserved token %q which is used internally for clone entrypoint management", name, token)
		}
	}
	if strings.HasSuffix(name, reservedNameSuffix) {
		return fmt.Errorf("name %q ends with reserved suffix %q which is used internally for clone entrypoint temporary heads", name, reservedNameSuffix)
	}
	return nil
}

var (
	// ErrEngineFrontendCreateInvalidArgument indicates the create request carries
	// invalid input, such as an unparsable target address.
	ErrEngineFrontendCreateInvalidArgument = errors.New("engine frontend create invalid argument")
	// ErrEngineFrontendCreatePrecondition indicates the frontend is not in a
	// state that can satisfy create preconditions.
	ErrEngineFrontendCreatePrecondition = errors.New("engine frontend create precondition failed")
	// ErrEngineFrontendLifecyclePrecondition indicates suspend/resume/delete
	// cannot proceed because the frontend is in an incompatible state.
	ErrEngineFrontendLifecyclePrecondition = errors.New("engine frontend lifecycle precondition failed")
	// ErrEngineFrontendLifecycleUnimplemented indicates the requested lifecycle
	// operation is not implemented for the current frontend type.
	ErrEngineFrontendLifecycleUnimplemented = errors.New("engine frontend lifecycle unimplemented")
)

var (
	// ErrRecoverDeviceNotFound indicates the NVMe device was not found on the
	// host during recovery. The persisted record should be removed.
	ErrRecoverDeviceNotFound = errors.New("device not found on host during recovery")
	// ErrRecoveryCancelled indicates that recovery was aborted because a
	// concurrent operation (e.g. EngineFrontendCreate) changed the ef state
	// from Pending, meaning host-level operations should not proceed.
	ErrRecoveryCancelled = errors.New("recovery cancelled by concurrent operation")
)

var (
	// ErrSwitchOverTargetInvalidInput indicates invalid user input for a target switchover request.
	ErrSwitchOverTargetInvalidInput = errors.New("invalid switchover target request")
	// ErrSwitchOverTargetPrecondition indicates the current frontend state cannot satisfy switchover preconditions.
	ErrSwitchOverTargetPrecondition = errors.New("switchover target precondition failed")
	// ErrSwitchOverTargetEngineNotFound indicates no engine can be resolved from the target side.
	ErrSwitchOverTargetEngineNotFound = errors.New("cannot find target engine for switchover")
	// ErrSwitchOverTargetInternal indicates switchover execution failed due to runtime/internal reasons.
	ErrSwitchOverTargetInternal = errors.New("failed to switch over target")
	// ErrSwitchOverRestartRequired indicates a failed phase rolled back the switchover,
	// so the caller must restart it from preparing instead of retrying the phase.
	ErrSwitchOverRestartRequired = errors.New("switchover restart required")
)

var (
	// ErrExpansionInProgress indicates expansion cannot proceed because another
	// expansion operation is already running.
	ErrExpansionInProgress = errors.New("expansion is in progress")
	// ErrRestoringInProgress indicates expansion cannot proceed while restoring.
	ErrRestoringInProgress = errors.New("restoring is in progress")
	// ErrExpansionInvalidSize indicates an invalid target size for expansion.
	ErrExpansionInvalidSize = errors.New("invalid expansion size")
	// ErrAlreadyRestored indicates the requested backup has already been restored.
	ErrAlreadyRestored = errors.New("already restored backup")
)

type Lvol struct {
	sync.RWMutex

	Name       string
	UUID       string
	Alias      string
	SpecSize   uint64
	ActualSize uint64
	// Parent is the snapshot lvol name. <snapshot lvol name> consists of `<replica name>-snap-<snapshot name>`
	Parent string
	// Children is map[<snapshot lvol name>] rather than map[<snapshot name>]. <snapshot lvol name> consists of `<replica name>-snap-<snapshot name>`
	Children          map[string]*Lvol
	CreationTime      string
	UserCreated       bool
	SnapshotTimestamp string
	SnapshotChecksum  string
}

func ServiceBackingImageLvolToProtoBackingImageLvol(lvol *Lvol) *spdkrpc.Lvol {
	lvol.RLock()
	defer lvol.RUnlock()

	res := &spdkrpc.Lvol{
		Uuid:       lvol.UUID,
		Name:       lvol.Name,
		SpecSize:   lvol.SpecSize,
		ActualSize: lvol.ActualSize,
		// BackingImage has no parent
		Parent:       "",
		Children:     map[string]bool{},
		CreationTime: lvol.CreationTime,
		UserCreated:  false,
		// Use creation time instead
		SnapshotTimestamp: "",
	}

	for childLvolName := range lvol.Children {
		// For backing image, the children is map[<snapshot lvol name>]
		res.Children[childLvolName] = true
	}

	return res
}

func ServiceLvolToProtoLvol(replicaName string, lvol *Lvol) *spdkrpc.Lvol {
	if lvol == nil {
		return nil
	}
	// Clear the parent field when it references a clone entrypoint or backing
	// image lvol that is not part of this replica's snapshot chain.
	parent := lvol.Parent
	if parent != "" && !IsReplicaSnapshotLvol(replicaName, parent) {
		parent = ""
	} else {
		parent = GetSnapshotNameFromReplicaSnapshotLvolName(replicaName, parent)
	}

	res := &spdkrpc.Lvol{
		Uuid:              lvol.UUID,
		SpecSize:          lvol.SpecSize,
		ActualSize:        lvol.ActualSize,
		Parent:            parent,
		Children:          map[string]bool{},
		CreationTime:      lvol.CreationTime,
		UserCreated:       lvol.UserCreated,
		SnapshotTimestamp: lvol.SnapshotTimestamp,
		SnapshotChecksum:  lvol.SnapshotChecksum,
	}

	if lvol.Name == replicaName {
		res.Name = types.VolumeHead
	} else {
		res.Name = GetSnapshotNameFromReplicaSnapshotLvolName(replicaName, lvol.Name)
	}

	for childLvolName := range lvol.Children {
		// spdkrpc.Lvol.Children is map[<snapshot name>] rather than map[<snapshot lvol name>]
		if childLvolName == replicaName {
			res.Children[types.VolumeHead] = true
		} else {
			res.Children[GetSnapshotNameFromReplicaSnapshotLvolName(replicaName, childLvolName)] = true
		}
	}

	return res
}

func BdevLvolInfoToServiceLvol(bdev *spdktypes.BdevInfo) *Lvol {
	svcLvol := &Lvol{
		Name:              spdktypes.GetLvolNameFromAlias(bdev.Aliases[0]),
		Alias:             bdev.Aliases[0],
		UUID:              bdev.UUID,
		SpecSize:          bdev.NumBlocks * uint64(bdev.BlockSize),
		ActualSize:        bdev.DriverSpecific.Lvol.NumAllocatedClusters * defaultClusterSize,
		Parent:            bdev.DriverSpecific.Lvol.BaseSnapshot,
		Children:          map[string]*Lvol{},
		CreationTime:      bdev.CreationTime,
		UserCreated:       bdev.DriverSpecific.Lvol.Xattrs[spdkclient.UserCreated] == strconv.FormatBool(true),
		SnapshotTimestamp: bdev.DriverSpecific.Lvol.Xattrs[spdkclient.SnapshotTimestamp],
		SnapshotChecksum:  bdev.DriverSpecific.Lvol.Xattrs[spdkclient.SnapshotChecksum],
	}

	// Need to further update this separately
	for _, childLvolName := range bdev.DriverSpecific.Lvol.Clones {
		svcLvol.Children[childLvolName] = nil
	}

	return svcLvol
}

func IsProbablyReplicaName(name string) bool {
	matched, _ := regexp.MatchString("^.+-r-[a-zA-Z0-9]{8}$", name)
	return matched
}

func ParseShardLvolName(name string) (volumeName string, slotIndex uint32, err error) {
	rest := strings.TrimPrefix(name, "shard-")
	if rest == name {
		return "", 0, fmt.Errorf("invalid shard lvol name %s: missing 'shard-' prefix", name)
	}
	lastDash := strings.LastIndex(rest, "-")
	if lastDash < 0 {
		return "", 0, fmt.Errorf("invalid shard lvol name %s: cannot find slot index separator", name)
	}
	idx, err := strconv.ParseUint(rest[lastDash+1:], 10, 32)
	if err != nil {
		return "", 0, fmt.Errorf("invalid shard lvol name %s: slot index is not a valid uint32: %w", name, err)
	}
	volumeName = rest[:lastDash]
	if volumeName == "" {
		return "", 0, fmt.Errorf("invalid shard lvol name %s: empty volume name", name)
	}
	return volumeName, uint32(idx), nil
}

func GetBackingImageSnapLvolName(backingImageName string, lvsUUID string) string {
	return fmt.Sprintf("bi-%s-disk-%s", backingImageName, lvsUUID)
}

func GetBackingImageTempHeadLvolName(backingImageName string, lvsUUID string) string {
	return fmt.Sprintf("bi-%s-disk-%s-temp-head", backingImageName, lvsUUID)
}

func GetReplicaSnapshotLvolNamePrefix(replicaName string) string {
	return fmt.Sprintf("%s-snap-", replicaName)
}

func GetReplicaSnapshotLvolName(replicaName, snapshotName string) string {
	return fmt.Sprintf("%s%s", GetReplicaSnapshotLvolNamePrefix(replicaName), snapshotName)
}

func GetSnapshotNameFromReplicaSnapshotLvolName(replicaName, snapLvolName string) string {
	return strings.TrimPrefix(snapLvolName, GetReplicaSnapshotLvolNamePrefix(replicaName))
}

func IsReplicaLvol(replicaName, lvolName string) bool {
	return strings.HasPrefix(lvolName, fmt.Sprintf("%s-", replicaName)) || lvolName == replicaName
}

func IsReplicaSnapshotLvol(replicaName, lvolName string) bool {
	return strings.HasPrefix(lvolName, GetReplicaSnapshotLvolNamePrefix(replicaName))
}

func GenerateRebuildingSnapshotName() string {
	return fmt.Sprintf("%s-%s", RebuildingSnapshotNamePrefix, util.UUID()[:8])
}

func GenerateReplicaExpiredLvolName(replicaName string) string {
	return fmt.Sprintf("%s-%s-%s", replicaName, ReplicaExpiredLvolSuffix, util.UUID()[:8])
}

func GetReplicaRebuildingLvolName(replicaName string) string {
	return fmt.Sprintf("%s-%s", replicaName, ReplicaRebuildingLvolSuffix)
}

func IsRebuildingLvol(lvolName string) bool {
	return strings.HasSuffix(lvolName, ReplicaRebuildingLvolSuffix)
}

func IsReplicaExpiredLvol(replicaName, lvolName string) bool {
	return strings.HasPrefix(lvolName, fmt.Sprintf("%s-%s", replicaName, ReplicaExpiredLvolSuffix))
}

func GetReplicaNameFromRebuildingLvolName(lvolName string) string {
	return strings.TrimSuffix(lvolName, fmt.Sprintf("-%s", ReplicaRebuildingLvolSuffix))
}

func GetReplicaCloningLvolName(replicaName string) string {
	return fmt.Sprintf("%s-%s", replicaName, ReplicaCloningLvolSuffix)
}

func IsCloningLvol(lvolName string) bool {
	return strings.HasSuffix(lvolName, ReplicaCloningLvolSuffix)
}

func GetReplicaNameFromCloningLvolName(lvolName string) string {
	return strings.TrimSuffix(lvolName, fmt.Sprintf("-%s", ReplicaCloningLvolSuffix))
}

func GetTmpSnapNameForCloningLvol(replicaName string) string {
	return fmt.Sprintf("%s-%s-tmp", replicaName, ReplicaCloningLvolSuffix)
}

func GetCloneEntrypointLvolNamePrefix(replicaName string) string {
	return fmt.Sprintf("%s-%s-", replicaName, ReplicaCloneEntrypointLvolInfix)
}

func GetCloneEntrypointLvolName(replicaName, snapshotName string) string {
	return fmt.Sprintf("%s%s", GetCloneEntrypointLvolNamePrefix(replicaName), snapshotName)
}

func GetCloneEntrypointTmpHeadLvolName(replicaName, snapshotName string) string {
	return fmt.Sprintf("%s-%s", GetCloneEntrypointLvolName(replicaName, snapshotName), ReplicaCloneEntrypointTmpHeadSuffix)
}

func IsCloneEntrypointLvol(lvolName string) bool {
	return strings.Contains(lvolName, cloneEntrypointLvolSeparator) && !IsCloneEntrypointTmpHeadLvol(lvolName)
}

func IsCloneEntrypointOfReplica(replicaName, lvolName string) bool {
	return strings.HasPrefix(lvolName, GetCloneEntrypointLvolNamePrefix(replicaName)) &&
		!IsCloneEntrypointTmpHeadLvol(lvolName)
}

func IsCloneEntrypointTmpHeadLvol(lvolName string) bool {
	return strings.Contains(lvolName, cloneEntrypointLvolSeparator) && strings.HasSuffix(lvolName, ReplicaCloneEntrypointTmpHeadSuffix)
}

func GetSnapshotNameFromCloneEntrypointLvolName(replicaName, epLvolName string) string {
	return strings.TrimPrefix(epLvolName, GetCloneEntrypointLvolNamePrefix(replicaName))
}

func GetSnapshotNameFromCloneEntrypointLvolNameWithoutReplicaName(epLvolName string) (string, error) {
	sepIdx := strings.Index(epLvolName, cloneEntrypointLvolSeparator)
	if sepIdx < 0 {
		return "", fmt.Errorf("invalid clone entrypoint name %q: missing %q separator", epLvolName, cloneEntrypointLvolSeparator)
	}
	snapshotName := epLvolName[sepIdx+len(cloneEntrypointLvolSeparator):]
	if snapshotName == "" {
		return "", fmt.Errorf("invalid clone entrypoint name %q: no content after %q separator", epLvolName, cloneEntrypointLvolSeparator)
	}
	return snapshotName, nil
}

func GetSourceReplicaNameFromCloneEntrypointLvolName(epLvolName string) string {
	idx := strings.Index(epLvolName, cloneEntrypointLvolSeparator)
	if idx < 0 {
		return ""
	}
	return epLvolName[:idx]
}

// GetCloneReplicaNameFromEntrypointChildLvol extracts the clone replica name
// from a direct child of a clone entrypoint. The child may be the clone
// replica head (name == replicaName) or a snapshot taken after cloning
// (name == replicaName-snap-xxx).
func GetCloneReplicaNameFromEntrypointChildLvol(childLvolName string) string {
	if idx := strings.Index(childLvolName, "-snap-"); idx > 0 {
		return childLvolName[:idx]
	}
	return childLvolName
}

func GetNvmfEndpoint(nqn, ip string, port int32) string {
	return fmt.Sprintf("nvmf://%s/%s", net.JoinHostPort(ip, strconv.Itoa(int(port))), nqn)
}

// ServiceClientFactory creates an SPDK gRPC client for the given address.
type ServiceClientFactory func(address string) (*client.SPDKClient, error)

// NewServiceClientFactory returns a ServiceClientFactory that uses the given TLS config.
// A nil tlsConfig produces plaintext connections (equivalent to GetServiceClient).
func NewServiceClientFactory(tlsConfig *tls.Config) ServiceClientFactory {
	if tlsConfig == nil {
		return GetServiceClient
	}
	return func(address string) (*client.SPDKClient, error) {
		ip, _, err := net.SplitHostPort(address)
		if err != nil {
			return nil, err
		}
		addr := net.JoinHostPort(ip, strconv.Itoa(types.SPDKServicePort))
		return client.NewSPDKClientWithTLSConfig(addr, tlsConfig)
	}
}

func GetServiceClient(address string) (*client.SPDKClient, error) {
	ip, _, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	// TODO: Can we use the fixed port
	addr := net.JoinHostPort(ip, strconv.Itoa(types.SPDKServicePort))

	// TODO: Can we share the clients in the whole server?
	return client.NewSPDKClient(addr)
}

func GetBdevMap(cli *spdkclient.Client) (map[string]*spdktypes.BdevInfo, error) {
	bdevList, err := cli.BdevGetBdevs("", 0)
	if err != nil {
		return nil, err
	}

	bdevMap := map[string]*spdktypes.BdevInfo{}
	for idx := range bdevList {
		bdev := &bdevList[idx]
		bdevType := spdktypes.GetBdevType(bdev)

		switch bdevType {
		case spdktypes.BdevTypeLvol:
			if len(bdev.Aliases) != 1 {
				continue
			}
			bdevMap[bdev.Aliases[0]] = bdev
		case spdktypes.BdevTypeRaid:
			fallthrough
		default:
			bdevMap[bdev.Name] = bdev
		}
	}

	return bdevMap, nil
}

func GetBdevLvolMap(cli *spdkclient.Client) (map[string]*spdktypes.BdevInfo, error) {
	return GetBdevLvolMapWithFilter(cli, func(*spdktypes.BdevInfo) bool { return true })
}

func GetBdevLvolMapWithFilter(cli *spdkclient.Client, filter func(*spdktypes.BdevInfo) bool) (map[string]*spdktypes.BdevInfo, error) {
	bdevList, err := cli.BdevLvolGetWithFilter("", 0, filter)
	if err != nil {
		return nil, err
	}

	bdevLvolMap := map[string]*spdktypes.BdevInfo{}
	for idx := range bdevList {
		bdev := &bdevList[idx]
		bdevType := spdktypes.GetBdevType(bdev)
		if bdevType != spdktypes.BdevTypeLvol {
			continue
		}
		if len(bdev.Aliases) != 1 {
			continue
		}
		lvolName := spdktypes.GetLvolNameFromAlias(bdev.Aliases[0])
		bdevLvolMap[lvolName] = bdev
	}

	return bdevLvolMap, nil
}

func GetNvmfSubsystemMap(cli *spdkclient.Client) (map[string]*spdktypes.NvmfSubsystem, error) {
	subsystemList, err := cli.NvmfGetSubsystems("", "")
	if err != nil {
		return nil, err
	}

	subsystemMap := map[string]*spdktypes.NvmfSubsystem{}
	for idx := range subsystemList {
		subsystem := &subsystemList[idx]
		subsystemMap[subsystem.Nqn] = subsystem
	}

	return subsystemMap, nil
}

type BackupCreateInfo struct {
	BackupName     string
	IsIncremental  bool
	ReplicaAddress string
}

func generateNGUID(name string) string {
	nguid := uuid.NewSHA1(uuid.NameSpaceOID, []byte(name))
	return hex.EncodeToString(nguid[:]) // 32-char hex

}

// generateNsUUID creates a deterministic UUID for an NVMe namespace.
// Uses a different UUID namespace (URL) than generateNGUID (OID) to ensure
// the UUID and NGUID values differ while remaining stable for the same input.
func generateNsUUID(name string) string {
	nsUUID := uuid.NewSHA1(uuid.NameSpaceURL, []byte(name))
	return nsUUID.String() // standard UUID format: 8-4-4-4-12
}

// maxValidCntlid is the largest controller ID the NVMe spec allows to be assigned.
const maxValidCntlid = 0xFFEF

// getTargetCntlid derives an NVMe controller ID from the target address.
//
// The ID only has to be unique among the controllers a host currently holds for the
// subsystem NQN. Deriving it from the address rather than the engine name keeps a
// re-created engine from reusing the ID of its own stale controller, which a host that
// could not tear that controller down (e.g. after a network outage) rejects with
// "Duplicate cntlid". It stays stable while the address does, so re-exposing the same
// target during an expansion keeps the existing controller session.
func getTargetCntlid(ip string, port int32) uint16 {
	h := fnv.New32a()
	_, _ = fmt.Fprintf(h, "%s:%d", ip, port)
	return uint16(h.Sum32()%maxValidCntlid) + 1
}

// getTargetCntlidRange returns the controller ID range of an engine target.
// Without shared block, the range is the single ID from getTargetCntlid, so
// the target accepts one host. With shared block, it is a range of
// sharedBlockMaxFrontends IDs derived from the address in the same way.
func getTargetCntlidRange(ip string, port int32, sharedBlock bool) (minCntlid, maxCntlid uint16) {
	if !sharedBlock {
		cntlid := getTargetCntlid(ip, port)
		return cntlid, cntlid
	}

	h := fnv.New32a()
	_, _ = fmt.Fprintf(h, "%s:%d", ip, port)
	minCntlid = uint16(h.Sum32()%(maxValidCntlid-sharedBlockMaxFrontends+1)) + 1
	return minCntlid, minCntlid + sharedBlockMaxFrontends - 1
}
