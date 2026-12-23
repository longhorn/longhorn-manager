package csi

import (
	"context"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/moby/sys/mountinfo"
	"github.com/sirupsen/logrus"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"k8s.io/client-go/rest"
	"k8s.io/mount-utils"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clientset "k8s.io/client-go/kubernetes"
	utilexec "k8s.io/utils/exec"

	lhns "github.com/longhorn/go-common-libs/ns"
	lhtypes "github.com/longhorn/go-common-libs/types"

	"github.com/longhorn/longhorn-manager/csi/crypto"
	"github.com/longhorn/longhorn-manager/engineapi"
	"github.com/longhorn/longhorn-manager/types"

	longhornclient "github.com/longhorn/longhorn-manager/client"
	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhclientset "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned"
)

const (
	defaultFsType = "ext4"

	mountOptionReadOnly = "ro"
)

// procMountInfoPath is a variable so tests can point it at a fixture.
var procMountInfoPath = "/proc/self/mountinfo"

type fsParameters struct {
	formatParameters string
}

var supportedFs = map[string]fsParameters{
	"ext4": {
		formatParameters: "-b4096",
	},
	"xfs": {
		formatParameters: "-ssize=4096 -bsize=4096",
	},
}

type NodeServer struct {
	csi.UnimplementedNodeServer
	apiClient   *longhornclient.RancherClient
	nodeID      string
	caps        []*csi.NodeServiceCapability
	log         *logrus.Entry
	lhNamespace string
	kubeClient  *clientset.Clientset
	lhClient    *lhclientset.Clientset
}

func NewNodeServer(apiClient *longhornclient.RancherClient, nodeID string) (*NodeServer, error) {
	lhNamespace := os.Getenv(types.EnvPodNamespace)
	if lhNamespace == "" {
		return nil, fmt.Errorf("failed to detect pod namespace, environment variable %v is missing", types.EnvPodNamespace)
	}

	config, err := rest.InClusterConfig()
	if err != nil {
		return nil, errors.Wrap(err, "failed to get client config")
	}

	kubeClient, err := clientset.NewForConfig(config)
	if err != nil {
		return nil, errors.Wrap(err, "failed to get k8s client")
	}

	lhClient, err := lhclientset.NewForConfig(config)
	if err != nil {
		return nil, errors.Wrap(err, "failed to get longhorn clientset")
	}

	return &NodeServer{
		apiClient: apiClient,
		nodeID:    nodeID,
		caps: getNodeServiceCapabilities(
			[]csi.NodeServiceCapability_RPC_Type{
				csi.NodeServiceCapability_RPC_GET_VOLUME_STATS,
				csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME,
				csi.NodeServiceCapability_RPC_EXPAND_VOLUME,
				csi.NodeServiceCapability_RPC_SINGLE_NODE_MULTI_WRITER,
			}),
		log:         logrus.StandardLogger().WithField("component", "csi-node-server"),
		lhNamespace: lhNamespace,
		kubeClient:  kubeClient,
		lhClient:    lhClient,
	}, nil
}

func getV2VolumeEndpointForNode(volume *longhornclient.Volume, nodeID string) (string, error) {
	if volume == nil {
		return "", fmt.Errorf("volume is required")
	}

	if len(volume.Controllers) == 0 {
		return "", fmt.Errorf("volume %s has no controller", volume.Name)
	}

	for _, c := range volume.Controllers {
		if c.HostId == nodeID && c.Endpoint != "" {
			return c.Endpoint, nil
		}
	}

	// The engine frontend of a migratable or shared block volume on another node
	// cannot be used on this node.
	if !volume.Migratable && !volume.SharedBlock {
		for _, c := range volume.Controllers {
			if c.Endpoint != "" {
				return c.Endpoint, nil
			}
		}
	}

	return "", fmt.Errorf("volume %s has no ready controller on node %s", volume.Name, nodeID)
}

// NodePublishVolume will mount the volume /dev/longhorn/<volume_name> to target_path
func (ns *NodeServer) NodePublishVolume(ctx context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
	log := ns.log.WithFields(logrus.Fields{"function": "NodePublishVolume"})

	logCSIRequest(log, "NodePublishVolume", req)

	targetPath := req.GetTargetPath()
	if targetPath == "" {
		return nil, status.Error(codes.InvalidArgument, "target path missing in request")
	}

	stagingTargetPath := req.GetStagingTargetPath()
	if stagingTargetPath == "" {
		return nil, status.Error(codes.InvalidArgument, "staging target path missing in request")
	}

	volumeCapability := req.GetVolumeCapability()
	if volumeCapability == nil {
		return nil, status.Error(codes.InvalidArgument, "volume capability missing in request")
	}

	volumeID := req.GetVolumeId()
	if len(volumeID) == 0 {
		return nil, status.Error(codes.InvalidArgument, "volume id missing in request")
	}

	volume, err := ns.apiClient.Volume.ById(volumeID)
	if err != nil {
		return nil, status.Error(codes.Internal, errors.Wrapf(err, "failed to get volume %s for publishing volume", volumeID).Error())
	}
	if volume == nil {
		return nil, status.Errorf(codes.NotFound, "volume %s not found", volumeID)
	}

	mounter, err := ns.getMounter(volume, volumeCapability, req.VolumeContext)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	// For mounting volumes, we don't want multiple controllers for a volume, since the filesystem could get messed up
	if len(volume.Controllers) == 0 || (len(volume.Controllers) > 1 && volumeCapability.GetBlock() == nil) {
		return nil, status.Errorf(codes.InvalidArgument, "volume %s has invalid controller count %v", volumeID, len(volume.Controllers))
	}

	if volume.SharedBlock && volumeCapability.GetBlock() == nil {
		return nil, status.Errorf(codes.InvalidArgument, "shared block volume %s only supports the block volume mode", volumeID)
	}

	if volume.DisableFrontend {
		return nil, status.Errorf(codes.InvalidArgument, "volume %s frontend is disabled", volumeID)
	}

	if volume.Frontend != string(longhorn.VolumeFrontendBlockDev) &&
		volume.Frontend != string(longhorn.VolumeFrontendUblk) {
		return nil, status.Errorf(codes.InvalidArgument, "volume %s has invalid frontend type %v", volumeID, volume.Frontend)
	}

	// Check volume attachment status
	if types.IsDataEngineV1(longhorn.DataEngineType(volume.DataEngine)) || types.IsDataEngineLocal(longhorn.DataEngineType(volume.DataEngine)) {
		if volume.State != string(longhorn.VolumeStateAttached) || volume.Controllers[0].Endpoint == "" {
			log.WithField("state", volume.State).Infof("Volume %v hasn't been attached yet, unmounting potential mount point %v", volumeID, targetPath)
			if err := unmount(targetPath, mounter); err != nil {
				log.WithError(err).Warnf("Failed to unmount targetPath %v", targetPath)
			}
			return nil, status.Errorf(codes.InvalidArgument, "volume %s hasn't been attached yet", volumeID)
		}
	}

	if !volume.Ready {
		if volume.NotReadyMessage != "" {
			return nil, status.Errorf(codes.Aborted, "volume %s is not ready for workloads: %v", volumeID, volume.NotReadyMessage)
		}
		return nil, status.Errorf(codes.Aborted, "volume %s is not ready for workloads", volumeID)
	}

	podsStatus := ns.collectWorkloadPodsStatus(volume, log)
	if !isWorkloadMountReady(podsStatus) {
		return nil, status.Errorf(codes.Aborted, "volume %v workload pods are not ready to be mounted: %+v", volumeID, podsStatus)
	}

	// It may be necessary to restage the volume before we can publish it. For example, sometimes kubelet calls
	// NodePublishVolume without calling NodeStageVolume. According to the CSI spec, we should be able to respond with
	// FailedPrecondition and expect kubelet to call NodeStageVolume again, but as of Kubernetes v1.27 it does not.
	isBlock := volumeCapability.GetBlock() != nil

	storageNetworkSetting, err := ns.apiClient.Setting.ById(string(types.SettingNameStorageNetwork))
	if err != nil {
		log.WithError(err).Warnf("Skipping restaging condition check for storage network setting")
	}

	restageRequired, err := restageRequired(volume, volumeID, stagingTargetPath, mounter, isBlock, storageNetworkSetting.Value != "")
	if !restageRequired && err != nil {
		log.WithError(err).Warnf("Skipping restaging condition check for volume %v", volumeID)
	}
	if restageRequired {
		msg := fmt.Sprintf("Staging target path %v is no longer valid for volume %v", stagingTargetPath, volumeID)
		log.WithError(err).Warn(msg)

		log.Warnf("Calling NodeUnstageVolume for volume %v", volumeID)
		_, _ = ns.NodeUnstageVolume(ctx, &csi.NodeUnstageVolumeRequest{
			VolumeId:          volumeID,
			StagingTargetPath: stagingTargetPath,
		})

		log.Warnf("Calling NodeStageVolume for volume %v", volumeID)
		_, err := ns.NodeStageVolume(ctx, &csi.NodeStageVolumeRequest{
			VolumeId:          volumeID,
			PublishContext:    req.PublishContext,
			StagingTargetPath: stagingTargetPath,
			VolumeCapability:  volumeCapability,
			Secrets:           req.Secrets,
			VolumeContext:     req.VolumeContext,
		})
		if err != nil {
			log.WithError(err).Errorf("Failed NodeStageVolume staging path is still in a bad state for volume %v", volumeID)
			return nil, status.Error(codes.FailedPrecondition, msg)
		}
	}

	if isBlock {
		devicePath := getStageBlockVolumePath(stagingTargetPath, volumeID)
		_, err := os.Stat(devicePath)
		if err != nil {
			if !os.IsNotExist(err) {
				return nil, status.Errorf(codes.Internal, "failed to stat device %s: %v", devicePath, err)
			}
		}

		if err := ns.nodePublishBlockVolume(volumeID, devicePath, targetPath, mounter); err != nil {
			log.WithError(err).Errorf("Failed to publish BlockVolume %s", volumeID)
			return nil, err
		}

		log.Infof("Published BlockVolume %s", volumeID)
		return &csi.NodePublishVolumeResponse{}, nil
	}

	isMnt, err := ensureMountPoint(targetPath, mounter)
	if err != nil {
		msg := fmt.Sprintf("Failed to prepare mount point for volume %v error %v", volumeID, err)
		log.WithError(err).Error(msg)
		return nil, status.Error(codes.Internal, msg)
	}
	if isMnt {
		return &csi.NodePublishVolumeResponse{}, nil
	}

	mountOptions := []string{"bind"}
	if req.GetReadonly() {
		mountOptions = append(mountOptions, mountOptionReadOnly)
	}
	mountOptions = append(mountOptions, volumeCapability.GetMount().GetMountFlags()...)

	if err := mounter.Mount(stagingTargetPath, targetPath, "", mountOptions); err != nil {
		return nil, status.Errorf(codes.Internal, "failed to bind mount volume %v", volumeID)
	}

	return &csi.NodePublishVolumeResponse{}, nil
}

func (ns *NodeServer) collectWorkloadPodsStatus(volume *longhornclient.Volume, log *logrus.Entry) map[corev1.PodPhase][]string {
	podsStatus := map[corev1.PodPhase][]string{}

	for _, workload := range volume.KubernetesStatus.WorkloadsStatus {
		phase := corev1.PodPhase(workload.PodStatus)
		podsStatus[phase] = append(podsStatus[phase], workload.PodName)
	}

	return podsStatus
}

// isWorkloadMountReady reports whether NodePublishVolume may proceed based on workload pod states.
// A volume is considered mount-ready if any of the following is true:
//   - No workload pod status is recorded; an empty status alone is not sufficient
//     to reject the mount.
//   - At least one workload pod is Pending.
//   - At least one non-terminal workload pod exists and all non-terminal workload pods are Running.
//
// Failed and Succeeded workload pods are treated as terminal and excluded from
// the non-terminal readiness check.
func isWorkloadMountReady(podsStatus map[corev1.PodPhase][]string) bool {
	if len(podsStatus[corev1.PodPending]) > 0 {
		return true
	}
	workloadCount := 0
	for _, pods := range podsStatus {
		workloadCount += len(pods)
	}
	if workloadCount == 0 {
		return true
	}
	terminalWorkloadCount := len(podsStatus[corev1.PodFailed]) + len(podsStatus[corev1.PodSucceeded])
	nonTerminalWorkloadCount := workloadCount - terminalWorkloadCount
	if nonTerminalWorkloadCount == 0 {
		return false
	}
	return len(podsStatus[corev1.PodRunning]) == nonTerminalWorkloadCount
}

// getRWXVolumeNumberOfConnections returns the value of the
// rwx-volume-number-of-connections setting, used as the NFS nconnect mount
// option. 0 means the nconnect mount option is left out. A setting that
// cannot be read or is invalid falls back to the default, so it never blocks
// the mount.
func (ns *NodeServer) getRWXVolumeNumberOfConnections() int {
	settingName := types.SettingNameRWXVolumeNumberOfConnections
	log := ns.log.WithField("setting", settingName)

	setting, err := ns.apiClient.Setting.ById(string(settingName))
	if err != nil {
		log.WithError(err).Warnf("Failed to get setting, using the default value %v", types.DefaultRWXVolumeNumberOfConnections)
		return types.DefaultRWXVolumeNumberOfConnections
	}
	if setting == nil {
		log.Warnf("Setting not found, using the default value %v", types.DefaultRWXVolumeNumberOfConnections)
		return types.DefaultRWXVolumeNumberOfConnections
	}

	return parseRWXVolumeNumberOfConnections(setting.Value, log)
}

func parseRWXVolumeNumberOfConnections(value string, log logrus.FieldLogger) int {
	if err := types.ValidateSetting(string(types.SettingNameRWXVolumeNumberOfConnections), value); err != nil {
		log.WithError(err).Warnf("Invalid setting value, using the default value %v", types.DefaultRWXVolumeNumberOfConnections)
		return types.DefaultRWXVolumeNumberOfConnections
	}

	numberOfConnections, err := strconv.Atoi(strings.TrimSpace(value))
	if err != nil {
		log.WithError(err).Warnf("Failed to parse setting value %q, using the default value %v", value, types.DefaultRWXVolumeNumberOfConnections)
		return types.DefaultRWXVolumeNumberOfConnections
	}
	return numberOfConnections
}

// getSharedVolumeMountOptionsList returns the NFS mount options to try in order.
// Custom mount options (from the StorageClass nfsOptions parameter) are used
// as they are, with no fallback. Otherwise the default options are tried
// first, then fallbacks for older kernels that reject an option with "an
// incorrect mount option was specified": soft instead of softerr (kernel
// < 5.6), and finally without nconnect (kernel < 5.3).
func getSharedVolumeMountOptionsList(customMountOptions []string, nconnect int) [][]string {
	if len(customMountOptions) != 0 {
		return [][]string{customMountOptions}
	}

	defaultMountOptions := []string{
		"vers=4.1",
		"noresvport",
		//"sync",    // sync mode is prohibitively expensive on the client, so we allow for host defaults
		//"intr",
		//"hard",
		//"softerr", // for this release we use soft mode, so we can always cleanup mount points
		"timeo=600", // This is tenths of a second, so a 60 second timeout, each retrans the timeout will be linearly increased, 60s, 120s, 240s, 480s, 600s(max)
		"retrans=5", // We try the io operation for a total of 5 times, before failing
	}

	withNconnect := slices.Clone(defaultMountOptions)
	if nconnect > 0 {
		withNconnect = append(withNconnect, fmt.Sprintf("nconnect=%d", nconnect))
	}

	mountOptionsList := [][]string{
		append(slices.Clone(withNconnect), "softerr"),
		append(slices.Clone(withNconnect), "soft"),
	}
	if nconnect > 0 {
		mountOptionsList = append(mountOptionsList, append(slices.Clone(defaultMountOptions), "soft"))
	}
	return mountOptionsList
}

func (ns *NodeServer) nodeStageSharedVolume(volumeID, shareEndpoint, targetPath string, mounter mount.Interface, mountOptionsList [][]string) error {
	log := ns.log.WithFields(logrus.Fields{"function": "nodeStageSharedVolume"})

	isMnt, err := ensureMountPoint(targetPath, mounter)
	if err != nil {
		return status.Errorf(codes.Internal, "failed to prepare mount point for shared volume %v: %v", volumeID, err)
	}
	if isMnt {
		return nil
	}

	uri, err := url.Parse(shareEndpoint)
	if err != nil {
		return status.Errorf(codes.InvalidArgument, "invalid share endpoint %v for volume %v: %v", shareEndpoint, volumeID, err)
	}

	// share endpoint is of the form nfs://server/export
	fsType := uri.Scheme
	if fsType != "nfs" {
		return status.Errorf(codes.InvalidArgument, "unsupported share fsType %v for volume %v share endpoint %v", fsType, volumeID, shareEndpoint)
	}

	server := uri.Host
	exportPath := uri.Path
	export := fmt.Sprintf("%s:%s", server, exportPath)

	if len(mountOptionsList) == 0 {
		return status.Errorf(codes.Internal, "no mount options for shared volume %v", volumeID)
	}

	for i, mountOptions := range mountOptionsList {
		if i == 0 {
			log.Infof("Mounting shared volume %v on node %v via share endpoint %v with mount options %v", volumeID, ns.nodeID, shareEndpoint, mountOptions)
		} else {
			log.WithError(err).Warnf("Failed to mount volume %v with the previous mount options, retrying with mount options %v", volumeID, mountOptions)
		}
		err = mounter.Mount(export, targetPath, fsType, mountOptions)
		if err == nil || !strings.Contains(err.Error(), "an incorrect mount option was specified") {
			break
		}
	}
	if err != nil {
		// Log with mounting node and kernel version for possible troubleshooting.  Don't step on actual mount error.
		kernelRelease, err1 := lhns.GetKernelRelease()
		if err1 != nil {
			kernelRelease = err1.Error()
		}
		osDistro, err2 := lhns.GetOSDistro()
		if err2 != nil {
			osDistro = err2.Error()
		}
		log.WithError(err).Warnf("Failed to mount volume %v on node %s with kernel release %s, os distro %s", volumeID, ns.nodeID, kernelRelease, osDistro)
		return status.Error(codes.Internal, err.Error())
	}

	return nil
}

func probeDeviceForInitialization(
	devicePath, volumeID string,
	mayInitialize bool,
	probe func(string) (string, error),
	checkReadable func(string) error,
) (string, error) {
	diskFormat, err := probe(devicePath)
	if err != nil {
		return "", status.Errorf(codes.Internal, "failed to evaluate device filesystem %v format: %v", devicePath, err)
	}
	if diskFormat != "" || !mayInitialize {
		return diskFormat, nil
	}
	if err := checkReadable(devicePath); err != nil {
		return "", status.Errorf(
			codes.Aborted,
			"device %v is not readable, refusing to initialize volume %v: %v",
			devicePath,
			volumeID,
			err,
		)
	}

	return diskFormat, nil
}

func (ns *NodeServer) nodeStageMountVolume(
	volumeID, devicePath, stagingTargetPath, fsType, observedFormat string,
	mountFlags []string,
	checkReadable func(string) error,
	mounter *mount.SafeFormatAndMount,
) error {
	log := ns.log.WithFields(logrus.Fields{"function": "nodeStageMountVolume"})

	isMnt, err := ensureMountPoint(stagingTargetPath, mounter)
	if err != nil {
		return status.Errorf(codes.Internal, "failed to prepare mount point %v for volume %v: %v", stagingTargetPath, volumeID, err)
	}
	if isMnt {
		return nil
	}

	if _, err := os.Stat(devicePath); err != nil {
		return status.Error(codes.Internal, errors.Wrapf(err, "failed to check if device %v exists", devicePath).Error())
	}

	guard := &formatGuardExec{
		Interface:      mounter.Exec,
		devicePath:     devicePath,
		observedFormat: observedFormat,
		checkReadable:  checkReadable,
	}
	guardedMounter := *mounter
	guardedMounter.Exec = guard

	log.Infof("Staging device %v with fsType %v at %v with mount flags %v", devicePath, fsType, stagingTargetPath, mountFlags)
	if err := guardedMounter.FormatAndMount(devicePath, stagingTargetPath, fsType, mountFlags); err != nil {
		if guard.rejectionErr != nil {
			log.WithError(guard.rejectionErr).Warnf("Refusing to format device %v for volume %v", devicePath, volumeID)
			return status.Errorf(codes.Aborted, "refusing to format device %v for volume %v: %v", devicePath, volumeID, guard.rejectionErr)
		}
		return status.Error(codes.Internal, err.Error())
	}
	return ns.checkStagedMount(volumeID, stagingTargetPath, mountFlags, mounter, syncMountPointDirectory)
}

func (ns *NodeServer) checkStagedMount(volumeID, stagingTargetPath string, mountFlags []string, mounter mount.Interface, probe func(string) error) error {
	// The probe (syncMountPointDirectory) writes a file, so it cannot run on a read-only mount.
	if slices.Contains(mountFlags, mountOptionReadOnly) {
		return nil
	}

	// The new mount can reuse a broken filesystem still held by another mount, so retry on I/O errors until that mount is gone.
	if err := probe(stagingTargetPath); errors.Is(err, unix.EIO) || errors.Is(err, unix.EROFS) {
		if unmountErr := unmount(stagingTargetPath, mounter); unmountErr != nil {
			ns.log.WithFields(logrus.Fields{"function": "checkStagedMount"}).WithError(unmountErr).Warnf("Failed to unmount unhealthy mount point %v", stagingTargetPath)
		}
		return status.Errorf(codes.Aborted, "filesystem of volume %v mounted at %v is unhealthy, it may still be held by another mount: %v", volumeID, stagingTargetPath, err)
	}
	return nil
}

// nodeStageBlockVolume utilizes the stagingTargetPath to create a volumeID file to bind mount the devicePath
// this is valid since the csi plugin is in control of the staging path
func (ns *NodeServer) nodeStageBlockVolume(volumeID, devicePath, stagingTargetPath string, mounter mount.Interface) error {
	path := getStageBlockVolumePath(stagingTargetPath, volumeID)
	return ns.nodePublishBlockVolume(volumeID, devicePath, path, mounter)
}

func (ns *NodeServer) nodePublishBlockVolume(volumeID, devicePath, targetPath string, mounter mount.Interface) error {
	log := ns.log.WithFields(logrus.Fields{"function": "nodePublishBlockVolume"})

	// we ensure the parent directory exists and is valid
	if _, err := ensureDirectory(filepath.Dir(targetPath)); err != nil {
		return status.Errorf(codes.Internal, "failed to prepare mount point directory for block device %v: %v", devicePath, err)
	}

	// ensure the bind mount point is clear
	isMnt, err := ensureBindMountPoint(targetPath, mounter)
	if err != nil {
		return status.Errorf(codes.Internal, "failed to prepare mount point file for block device %v: %v", devicePath, err)
	}
	if isMnt {
		log.Infof("Bind mount target %s is already mounted, skip remount device %v", targetPath, devicePath)
		return nil
	}

	log.Infof("Bind mounting device %v at %v", devicePath, targetPath)
	err = mounter.Mount(devicePath, targetPath, "", []string{"bind"})
	if err != nil {
		log.WithError(err).Errorf("Cleaning up the mount target %s due to mount error", targetPath)
		if removeErr := unmountAndCleanupMountPoint(targetPath, mounter); removeErr != nil {
			log.WithError(removeErr).Errorf("Failed to clean up the mount target %q for failed mounting", targetPath)
		}
		return status.Errorf(codes.Internal, "failed to bind mount %q at %q: %v", devicePath, targetPath, err)
	}

	return nil
}

func (ns *NodeServer) NodeUnpublishVolume(ctx context.Context, req *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error) {
	log := ns.log.WithFields(logrus.Fields{"function": "NodeUnpublishVolume"})

	logCSIRequest(log, "NodeUnpublishVolume", req)

	targetPath := req.GetTargetPath()
	if targetPath == "" {
		return nil, status.Error(codes.InvalidArgument, "target path missing in request")
	}

	volumeID := req.GetVolumeId()
	if len(volumeID) == 0 {
		return nil, status.Error(codes.InvalidArgument, "volume id missing in request")
	}

	if err := unmountAndCleanupMountPoint(targetPath, mount.New("")); err != nil {
		return nil, status.Errorf(codes.Internal, "failed to cleanup volume %s mount point %v: %v", volumeID, targetPath, err)
	}

	log.Infof("Volume %s unmounted from path %s", volumeID, targetPath)
	return &csi.NodeUnpublishVolumeResponse{}, nil
}

func (ns *NodeServer) NodeStageVolume(ctx context.Context, req *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error) {
	log := ns.log.WithFields(logrus.Fields{"function": "NodeStageVolume"})

	logCSIRequest(log, "NodeStageVolume", req)

	stagingTargetPath := req.GetStagingTargetPath()
	if stagingTargetPath == "" {
		return nil, status.Error(codes.InvalidArgument, "staging target path missing in request")
	}

	volumeCapability := req.GetVolumeCapability()
	if volumeCapability == nil {
		return nil, status.Error(codes.InvalidArgument, "volume capability missing in request")
	}

	volumeID := req.GetVolumeId()
	if len(volumeID) == 0 {
		return nil, status.Error(codes.InvalidArgument, "volume id missing in request")
	}

	volume, err := ns.apiClient.Volume.ById(volumeID)
	if err != nil {
		return nil, status.Error(codes.Internal, errors.Wrapf(err, "failed to get volume %s for staging volume", volumeID).Error())
	}
	if volume == nil {
		return nil, status.Errorf(codes.NotFound, "volume %s not found", volumeID)
	}

	// ControllerPublishVolume rejects volumes with their own endpoint network.
	// Keep this guard in NodeStageVolume in case a stage request still reaches the node.
	// The NFS address is on a network this CSI pod cannot reach, so fail before mounting.
	if err := checkVolumeEndpointNetwork(volume); err != nil {
		return nil, err
	}

	mounter, err := ns.getMounter(volume, volumeCapability, req.VolumeContext)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	// For mounting volumes, we don't want multiple controllers for a volume, since the filesystem could get messed up
	if len(volume.Controllers) == 0 || (len(volume.Controllers) > 1 && volumeCapability.GetBlock() == nil) {
		return nil, status.Errorf(codes.InvalidArgument, "volume %s has invalid controller count %v", volumeID, len(volume.Controllers))
	}

	if volume.SharedBlock && volumeCapability.GetBlock() == nil {
		return nil, status.Errorf(codes.InvalidArgument, "shared block volume %s only supports the block volume mode", volumeID)
	}

	if volume.DisableFrontend {
		return nil, status.Errorf(codes.InvalidArgument, "volume %s frontend is disabled", volumeID)
	}

	if volume.Frontend != string(longhorn.VolumeFrontendBlockDev) &&
		volume.Frontend != string(longhorn.VolumeFrontendUblk) {
		return nil, status.Errorf(codes.InvalidArgument, "volume %s has invalid frontend type %v", volumeID, volume.Frontend)
	}

	// Check volume attachment status
	v2DevicePath := ""
	if types.IsDataEngineV2(longhorn.DataEngineType(volume.DataEngine)) {
		v2DevicePath, err = getV2VolumeEndpointForNode(volume, ns.nodeID)
		if err != nil {
			log.WithError(err).Warnf("Volume %v does not have a ready v2 engine frontend on node %v", volumeID, ns.nodeID)
		}
	}
	if volume.State != string(longhorn.VolumeStateAttached) ||
		((types.IsDataEngineV1(longhorn.DataEngineType(volume.DataEngine)) || types.IsDataEngineLocal(longhorn.DataEngineType(volume.DataEngine))) && volume.Controllers[0].Endpoint == "") ||
		(types.IsDataEngineV2(longhorn.DataEngineType(volume.DataEngine)) && v2DevicePath == "") {
		log.Infof("Volume %v hasn't been attached yet, unmounting potential mount point %v", volumeID, stagingTargetPath)
		if err := unmount(stagingTargetPath, mounter); err != nil {
			log.WithError(err).Warnf("Failed to unmount stagingTargetPath %v", stagingTargetPath)
		}
		return nil, status.Errorf(codes.InvalidArgument, "volume %s hasn't been attached yet", volumeID)
	}

	if !volume.Ready {
		if volume.NotReadyMessage != "" {
			return nil, status.Errorf(codes.Aborted, "volume %s is not ready for workloads: %v", volumeID, volume.NotReadyMessage)
		}
		return nil, status.Errorf(codes.Aborted, "volume %s is not ready for workloads", volumeID)
	}

	if requiresSharedAccess(volume, volumeCapability) && !volume.Migratable && !volume.SharedBlock {
		if volume.AccessMode != string(longhorn.AccessModeReadWriteMany) {
			return nil, status.Errorf(codes.FailedPrecondition, "volume %s requires shared access but is not marked for shared use", volumeID)
		}

		if !isVolumeShareAvailable(volume) {
			return nil, status.Errorf(codes.Aborted, "volume %s share not yet available", volumeID)
		}

		// The StorageClass nfsOptions parameter takes precedence: when set, its
		// mount options are used as they are, and the
		// rwx-volume-number-of-connections setting is ignored.
		var customMountOptions []string
		if len(req.VolumeContext["nfsOptions"]) > 0 {
			customMountOptions = strings.Split(req.VolumeContext["nfsOptions"], ",")
		}

		numberOfConnections := 0
		if len(customMountOptions) == 0 {
			numberOfConnections = ns.getRWXVolumeNumberOfConnections()
		}

		mountOptionsList := getSharedVolumeMountOptionsList(customMountOptions, numberOfConnections)
		if err := ns.nodeStageSharedVolume(volumeID, volume.ShareEndpoint, stagingTargetPath, mounter, mountOptionsList); err != nil {
			return nil, err
		}

		log.Infof("Mounted shared volume %v on node %v via share endpoint %v", volumeID, ns.nodeID, volume.ShareEndpoint)
		return &csi.NodeStageVolumeResponse{}, nil
	}

	devicePath := volume.Controllers[0].Endpoint
	if types.IsDataEngineV2(longhorn.DataEngineType(volume.DataEngine)) {
		devicePath = v2DevicePath
	}

	if volume.SharedBlock && volume.Encrypted {
		// Another node may have written the LUKS header; drop cached blocks so the probe reads the device.
		if err := flushBlockDeviceBuffers(devicePath); err != nil {
			return nil, status.Errorf(codes.Internal, "failed to flush buffers of device %v: %v", devicePath, err)
		}
	}

	// Only paths that can initialize the device need the readability guard.
	// Unencrypted raw block volumes are bind-mounted without encryption or mkfs.
	mayInitialize := volume.Encrypted || volumeCapability.GetBlock() == nil
	diskFormat, err := probeDeviceForInitialization(
		devicePath,
		volumeID,
		mayInitialize,
		getDiskFormat,
		checkDeviceReadable,
	)
	if err != nil {
		if status.Code(err) == codes.Aborted {
			log.WithError(err).Warnf("Refusing to initialize unreadable device %v for volume %v", devicePath, volumeID)
		}
		return nil, err
	}

	dataEngine := volume.DataEngine
	log.Infof("Volume %v (%v) device %v contains filesystem of format %v", volumeID, dataEngine, devicePath, diskFormat)

	if volume.Encrypted {
		secrets := req.GetSecrets()
		keyProvider := secrets[lhtypes.CryptoKeyProvider]
		passphrase := secrets[lhtypes.CryptoKeyValue]
		if keyProvider != "" && keyProvider != "secret" {
			return nil, status.Errorf(codes.InvalidArgument, "unsupported key provider %v for encrypted volume %v", keyProvider, volumeID)
		}

		if len(passphrase) == 0 {
			return nil, status.Errorf(codes.InvalidArgument, "missing passphrase for encrypted volume %v", volumeID)
		}

		if diskFormat != "" && diskFormat != "crypto_LUKS" {
			return nil, status.Errorf(codes.InvalidArgument, "unsupported disk encryption format %v", diskFormat)
		}

		cryptoParams := crypto.NewEncryptParams(keyProvider,
			secrets[lhtypes.CryptoKeyCipher], secrets[lhtypes.CryptoKeyHash], secrets[lhtypes.CryptoKeySize],
			secrets[lhtypes.CryptoPBKDF], secrets[lhtypes.CryptoPBKDFForceIterations], secrets[lhtypes.CryptoPBKDFMemory])

		// initial setup of longhorn device for crypto
		if diskFormat == "" {
			// Concurrent stages of a shared block volume would write different LUKS headers,
			// so only the primary engine frontend node formats it.
			if !canFormatEncryptedVolume(volume, ns.nodeID) {
				return nil, status.Errorf(codes.Unavailable, "waiting for the primary node to format encrypted shared block volume %v", volumeID)
			}
			if err := crypto.EncryptVolume(devicePath, passphrase, cryptoParams); err != nil {
				return nil, status.Error(codes.Internal, err.Error())
			}
		}

		cryptoDevice := crypto.VolumeMapper(volumeID, dataEngine)
		log.Infof("Volume %s requires crypto device %s", volumeID, cryptoDevice)

		// check if the crypto device is open at the null path.
		// this will happen if the crypto device is not closed properly and a new attaching request is made on the same node.
		// reference issue: https://github.com/longhorn/longhorn/issues/9385
		if mappedToNullPath, err := crypto.IsDeviceMappedToNullPath(cryptoDevice); err != nil {
			return nil, status.Errorf(codes.Internal, "failed to check if the crypto device %s for volume %s is mapped to the null path: %v", cryptoDevice, volumeID, err.Error())
		} else if mappedToNullPath {
			log.Warnf("Closing active crypto device %s for volume %s since the volume is not closed properly before", cryptoDevice, volumeID)
			if err := crypto.CloseVolume(volumeID, dataEngine); err != nil {
				return nil, status.Errorf(codes.Internal, "failed to close active crypto device %s for volume %s: %v ", cryptoDevice, volumeID, err.Error())
			}
		}

		if err := crypto.OpenVolume(volumeID, dataEngine, devicePath, passphrase); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}

		// update the device path to point to the new crypto device
		devicePath = cryptoDevice

		// Filesystem volumes are formatted and mounted through the mapper. Probe
		// it independently so the format guard protects the device on which mkfs
		// would actually run.
		if volumeCapability.GetBlock() == nil {
			diskFormat, err = probeDeviceForInitialization(
				devicePath,
				volumeID,
				true,
				getDiskFormat,
				checkDeviceReadable,
			)
			if err != nil {
				if status.Code(err) == codes.Aborted {
					log.WithError(err).Warnf("Refusing to initialize unreadable crypto device %v for volume %v", devicePath, volumeID)
				}
				return nil, err
			}
		}
	}

	if volumeCapability.GetBlock() != nil {
		if err := ns.nodeStageBlockVolume(volumeID, devicePath, stagingTargetPath, mounter); err != nil {
			log.WithError(err).Errorf("Failed to stage BlockVolume %s device %s under staging target path %s", volumeID, devicePath, stagingTargetPath)
			return nil, err
		}

		logrus.Infof("Volume %v device %v available for usage as block device", volumeID, devicePath)
		return &csi.NodeStageVolumeResponse{}, nil
	}

	options := volumeCapability.GetMount().GetMountFlags()
	fsType := volumeCapability.GetMount().GetFsType()
	if fsType == "" {
		fsType = defaultFsType
	}
	if fsType == "xfs" {
		// By default, xfs does not allow mounting of two volumes with the same filesystem uuid.
		// Force ignore this uuid to be able to mount volume + its clone / restored snapshot on the same node.
		options = append(options, "nouuid")
	}

	formatMounter, ok := mounter.(*mount.SafeFormatAndMount)
	if !ok {
		return nil, status.Errorf(codes.Internal, "volume %v cannot get format mounter that support filesystem %v creation", volumeID, fsType)
	}

	if err := ns.nodeStageMountVolume(
		volumeID,
		devicePath,
		stagingTargetPath,
		fsType,
		diskFormat,
		options,
		checkDeviceReadable,
		formatMounter,
	); err != nil {
		return nil, err
	}

	// check if we need to resize the fs
	// this is important since cloned volumes of bigger size don't trigger NodeExpandVolume
	// therefore NodeExpandVolume is kind of redundant since we have to do this anyway
	// some refs below for more details
	// https://github.com/kubernetes/kubernetes/issues/94929
	// https://github.com/kubernetes-sigs/aws-ebs-csi-driver/pull/753
	resizer := mount.NewResizeFs(utilexec.New())
	if needsResize, err := resizer.NeedResize(devicePath, stagingTargetPath); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	} else if needsResize {
		if resized, err := resizer.Resize(devicePath, stagingTargetPath); err != nil {
			log.WithError(err).Errorf("Mounted volume %v on node %v failed required filesystem resize", volumeID, ns.nodeID)
			return nil, status.Error(codes.Internal, err.Error())
		} else if resized {
			log.Infof("Mounted volume %v on node %v successfully resized filesystem after mount", volumeID, ns.nodeID)
		} else {
			log.Infof("Mounted volume %v on node %v already has correct filesystem size", volumeID, ns.nodeID)
		}
	} else {
		log.Infof("Mounted volume %v on node %v does not require filesystem resize", volumeID, ns.nodeID)
	}

	log.Infof("Mounted volume %v on node %v via device %v", volumeID, ns.nodeID, devicePath)
	return &csi.NodeStageVolumeResponse{}, nil
}

func (ns *NodeServer) NodeUnstageVolume(ctx context.Context, req *csi.NodeUnstageVolumeRequest) (*csi.NodeUnstageVolumeResponse, error) {
	log := ns.log.WithFields(logrus.Fields{"function": "NodeUnstageVolume"})

	logCSIRequest(log, "NodeUnstageVolume", req)

	stagingTargetPath := req.GetStagingTargetPath()
	if stagingTargetPath == "" {
		return nil, status.Error(codes.InvalidArgument, "staging target path missing in request")
	}

	volumeID := req.GetVolumeId()
	if len(volumeID) == 0 {
		return nil, status.Error(codes.InvalidArgument, "volume id missing in request")
	}

	mounter := mount.New("")

	// optionally try to retrieve the volume and check if it's an RWX volume
	volume, _ := ns.apiClient.Volume.ById(volumeID)

	// NodeStageVolume mounts a regular RWX volume in the host mount namespace (see getMounter), so the host's mount
	// adds an entry to the host's /run/mount/utab. Unmount it in the host mount namespace first to remove that entry.
	// The unmount below is the fallback.
	if requireHostNamespaceMounter, _ := ns.requireHostNamespaceMounter(volume, nil, nil); requireHostNamespaceMounter {
		// Like UnmountWithForce in the fallback, retry with -f only when the umount times out.
		for _, umountArgs := range [][]string{{"umount", stagingTargetPath}, {"umount", "-f", stagingTargetPath}} {
			unmountCtx, cancel := context.WithTimeout(ctx, defaultForceUmountTimeout)
			cmd := exec.CommandContext(unmountCtx, nsmounterPath, umountArgs...)
			// Do not wait for a umount helper that outlives the timeout and still holds the output pipes.
			cmd.WaitDelay = time.Second
			output, err := cmd.CombinedOutput()
			timedOut := unmountCtx.Err() == context.DeadlineExceeded
			cancel()
			if err != nil && !strings.Contains(string(output), "not mounted") {
				log.WithError(err).Warnf("Failed to run %v in the host mount namespace, output: %s", umountArgs, output)
			}
			if !timedOut {
				break
			}
		}
	}

	// CO owns the staging_path so we only unmount but not remove the path
	if err := unmount(stagingTargetPath, mounter); err != nil {
		return nil, status.Error(codes.Internal, errors.Wrapf(err, "failed to unmount volume %s mount point %v", volumeID, stagingTargetPath).Error())
	}

	// For block mode we use the staging path as parent, so we have to do additional cleanup of the subfolder/files
	// we should transition the regular fs mounts to also use the same sub folder, this allows us to store additional
	// metadata as well as do more forcefully removals since we no longer share the control of the staging_path with kubernetes
	//
	// The unmount of the parent is a no op for block mode, this is also important for backwards compatibility of the existing block devices.
	deviceFilePath := getStageBlockVolumePath(stagingTargetPath, volumeID)
	if err := unmountAndCleanupMountPoint(deviceFilePath, mounter); err != nil {
		return nil, status.Error(codes.Internal, errors.Wrapf(err, "failed to clean up volume %s device mount point %v", volumeID, deviceFilePath).Error())
	}

	// if it is an RWX volume, we let the share-manager clean up the crypto device
	dataEngine := string(longhorn.DataEngineTypeV1)
	if volume != nil {
		dataEngine = volume.DataEngine
	}
	sharedAccess := requiresSharedAccess(volume, nil)
	cleanupCryptoDevice := !sharedAccess || (sharedAccess && (volume.Migratable || volume.SharedBlock))
	if cleanupCryptoDevice {
		cryptoDevice := crypto.VolumeMapper(volumeID, dataEngine)
		if isOpen, err := crypto.IsDeviceOpen(cryptoDevice); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		} else if isOpen {
			log.Infof("Volume %s closing active crypto device %s", volumeID, cryptoDevice)
			if err := crypto.CloseVolume(volumeID, dataEngine); err != nil {
				return nil, status.Error(codes.Internal, err.Error())
			}
		}
	}

	log.Infof("Volume %s unmounted from node path %s", volumeID, stagingTargetPath)
	return &csi.NodeUnstageVolumeResponse{}, nil
}

func (ns *NodeServer) NodeGetVolumeStats(ctx context.Context, req *csi.NodeGetVolumeStatsRequest) (*csi.NodeGetVolumeStatsResponse, error) {
	volumePath := req.GetVolumePath()
	if volumePath == "" {
		return nil, status.Error(codes.InvalidArgument, "volume path missing in request")
	}

	volumeID := req.GetVolumeId()
	if len(volumeID) == 0 {
		return nil, status.Error(codes.InvalidArgument, "volume id missing in request")
	}

	existVol, err := ns.apiClient.Volume.ById(volumeID)
	if err != nil {
		return nil, status.Error(codes.Internal, errors.Wrapf(err, "failed to get volume %s for volume statistics", volumeID).Error())
	}
	if existVol == nil {
		return nil, status.Errorf(codes.NotFound, "volume %s not found", volumeID)
	}

	isBlockVolume, err := isBlockDevice(volumePath)
	if err != nil {
		// ENOENT means the volumePath does not exist
		// See https://man7.org/linux/man-pages/man2/stat.2.html for details.
		if errors.Is(err, unix.ENOENT) {
			return nil, status.Errorf(codes.NotFound, "volume %v is not mounted on path %v", volumeID, volumePath)
		}
		return nil, status.Errorf(codes.Internal, "failed to check volume mode for volume path %v: %v", volumePath, err)
	}

	if isBlockVolume {
		volCapacity, err := strconv.ParseInt(existVol.Size, 10, 64)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "failed to convert volume size %v for volume %v: %v", existVol.Size, volumeID, err)
		}
		return &csi.NodeGetVolumeStatsResponse{
			Usage: []*csi.VolumeUsage{
				&csi.VolumeUsage{
					Total: volCapacity,
					Unit:  csi.VolumeUsage_BYTES,
				},
			},
		}, nil
	}

	stats, err := getFilesystemStatistics(volumePath)
	if err != nil {
		// ENOENT means the volumePath does not exist
		// See http://man7.org/linux/man-pages/man2/statfs.2.html for details.
		if errors.Is(err, unix.ENOENT) {
			return nil, status.Errorf(codes.NotFound, "volume %v is not mounted on path %v", volumeID, volumePath)
		}
		return nil, status.Errorf(codes.Internal, "failed to retrieve capacity statistics for volume path %v for volume %v: %v", volumePath, volumeID, err)
	}

	return &csi.NodeGetVolumeStatsResponse{
		Usage: []*csi.VolumeUsage{
			&csi.VolumeUsage{
				Available: stats.availableBytes,
				Total:     stats.totalBytes,
				Used:      stats.usedBytes,
				Unit:      csi.VolumeUsage_BYTES,
			},
			&csi.VolumeUsage{
				Available: stats.availableInodes,
				Total:     stats.totalInodes,
				Used:      stats.usedInodes,
				Unit:      csi.VolumeUsage_INODES,
			},
		},
	}, nil
}

// NodeExpandShared Volume is designed to expand the file system in an RWX volume for ONLINE expansion.
// It does so with a gRPC call into the share-manager pod.
func (ns *NodeServer) NodeExpandSharedVolume(volumeName string) error {
	log := ns.log.WithFields(logrus.Fields{"function": "NodeExpandSharedVolume"})

	sm, err := ns.lhClient.LonghornV1beta2().ShareManagers(ns.lhNamespace).Get(context.TODO(), volumeName, metav1.GetOptions{})
	if err != nil {
		return errors.Wrap(err, "failed to get ShareManager CR")
	}

	podName := types.GetShareManagerPodNameFromShareManagerName(sm.Name)
	pod, err := ns.kubeClient.CoreV1().Pods(ns.lhNamespace).Get(context.TODO(), podName, metav1.GetOptions{})
	if err != nil {
		return errors.Wrap(err, "failed to get ShareManager pod")
	}

	client, err := engineapi.NewShareManagerClient(sm, pod)
	if err != nil {
		return errors.Wrapf(err, "failed to launch gRPC client for share manager before resizing volume %v", volumeName)
	}
	defer func(client io.Closer) {
		if closeErr := client.Close(); closeErr != nil {
			ns.log.WithError(closeErr).Warn("Failed to close share manager client")
		}
	}(client)

	// Each node with a workload pod will send an RPC request.  The first will win, and the others are no-ops.
	err = client.FilesystemResize()
	if status.Code(err) == codes.Unimplemented {
		// This is a downrev longhorn-share-manager image.  It will be necessary either to kill the share-manager pod
		// and let it restart with the new image, or scale the workload down and back up to accomplish the same thing.
		// It might be tempting to delete the pod here, but there will be one of these calls for each workload pod,
		// and it would be messy to have multiple kill requests at once.  So the kill will need to be done by the user.
		log.WithError(err).Warn("Share Manager image is down-rev, does not implement RPC FilesystemResize.  Share Manager pod must be restarted with current image.")
	}

	return errors.Wrapf(err, "failed to expand shared volume %v", volumeName)
}

// NodeExpandVolume is designed to expand the file system for ONLINE expansion,
func (ns *NodeServer) NodeExpandVolume(ctx context.Context, req *csi.NodeExpandVolumeRequest) (*csi.NodeExpandVolumeResponse, error) {
	log := ns.log.WithFields(logrus.Fields{"function": "NodeExpandVolume"})

	logCSIRequest(log, "NodeExpandVolume", req)

	if req.CapacityRange == nil {
		return nil, status.Error(codes.InvalidArgument, "capacity range missing in request")
	}
	requestedSize := req.CapacityRange.GetRequiredBytes()

	volumeCapability := req.GetVolumeCapability()
	if volumeCapability == nil {
		return nil, status.Error(codes.InvalidArgument, "volume capability missing in request")
	}

	volumeID := req.GetVolumeId()
	if len(volumeID) == 0 {
		return nil, status.Error(codes.InvalidArgument, "volume id missing in request")
	}

	volume, err := ns.apiClient.Volume.ById(volumeID)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "%v", err)
	}
	if volume == nil {
		return nil, status.Errorf(codes.NotFound, "volume %s missing", volumeID)
	}
	if len(volume.Controllers) == 0 || (len(volume.Controllers) > 1 && !volume.SharedBlock) {
		return nil, status.Errorf(codes.InvalidArgument, "invalid controller count %v for volume %v node expansion", len(volume.Controllers), volumeID)
	}
	if volume.State != string(longhorn.VolumeStateAttached) {
		return nil, status.Errorf(codes.FailedPrecondition, "invalid state %v for volume %v node expansion", volume.State, volumeID)
	}

	if requiresSharedAccess(volume, volumeCapability) && !volume.Migratable && !volume.SharedBlock {
		if volume.AccessMode != string(longhorn.AccessModeReadWriteMany) {
			return nil, status.Errorf(codes.FailedPrecondition, "volume %s requires shared access but is not marked for shared use", volumeID)
		}

		// Regular (Non-migratable) Longhorn RWX volumes will not have the `Block` volume mode.
		// Therefore, we do not need to check `req.VolumeCapability.GetBlock()` here.
		log.Infof("Expanding shared volume %v on node %v via share manager", volumeID, ns.nodeID)
		if err := ns.NodeExpandSharedVolume(volumeID); err != nil {
			log.WithError(err).Errorf("failed to expand shared volume %v", volumeID)
			return nil, err
		}

		return &csi.NodeExpandVolumeResponse{CapacityBytes: requestedSize}, nil
	}

	isBlockVolume := volumeCapability.GetBlock() != nil
	devicePath := volume.Controllers[0].Endpoint
	if types.IsDataEngineV2(longhorn.DataEngineType(volume.DataEngine)) {
		devicePath, err = getV2VolumeEndpointForNode(volume, ns.nodeID)
		if err != nil {
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		}
	}

	diskFormat, err := getDiskFormat(devicePath)
	if err != nil {
		return nil, status.Error(codes.Internal, fmt.Sprintf("failed to evaluate device disk format for device %v node expansion: %v", devicePath, err.Error()))
	}

	if diskFormat == "" {
		// if the volume is in block mode, and it might has no filesystem yet.
		// if not block mode, and no filesystem detected, we cannot proceed.
		if !isBlockVolume {
			return nil, fmt.Errorf("unknown filesystem type for volume %v node expansion", volumeID)
		}
	}

	if volume.Encrypted {
		if diskFormat != "crypto_LUKS" {
			return nil, status.Error(codes.InvalidArgument, fmt.Sprintf("unsupported disk encryption format %v for device %v node expansion", diskFormat, devicePath))
		}
		devicePath, err = ns.expandEncryptedVolume(req, volume, volumeID)
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
	}

	if isBlockVolume {
		log.Infof("Volume %v on node %v does not require filesystem resize", volumeID, ns.nodeID)
		return &csi.NodeExpandVolumeResponse{CapacityBytes: requestedSize}, nil
	}

	resizer := mount.NewResizeFs(utilexec.New())
	if needsResize, err := resizer.NeedResize(devicePath, req.StagingTargetPath); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	} else if needsResize {
		if resized, err := resizer.Resize(devicePath, req.StagingTargetPath); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		} else if resized {
			log.Infof("Volume %v on node %v successfully resized filesystem after mount", volumeID, ns.nodeID)
		} else {
			log.Infof("Volume %v on node %v already has correct filesystem size", volumeID, ns.nodeID)
		}
	} else {
		log.Infof("Volume %v on node %v does not require filesystem resize", volumeID, ns.nodeID)
	}

	return &csi.NodeExpandVolumeResponse{CapacityBytes: requestedSize}, nil
}

// expandEncryptedVolume handles the expansion of encrypted volumes and
// returns updated device path, and error if any.
func (ns *NodeServer) expandEncryptedVolume(req *csi.NodeExpandVolumeRequest, volume *longhornclient.Volume, volumeID string) (string, error) {
	log := ns.log.WithFields(logrus.Fields{"function": "expandEncryptedVolume"})
	dataEngine := volume.DataEngine
	encryptedDevicePath := crypto.VolumeMapper(volumeID, dataEngine)

	// Need to enable feature gate in v1.25:
	// https://github.com/kubernetes/enhancements/issues/3107
	// https://kubernetes.io/blog/2022/09/21/kubernetes-1-25-use-secrets-while-expanding-csi-volumes-on-node-alpha/
	secrets := req.GetSecrets()
	if len(secrets) == 0 {
		log.Infof("Skip encrypted device resizing for volume %v node expansion since the secret is empty, maybe the related feature gate is not enabled", volumeID)
		return encryptedDevicePath, nil
	}
	passphrase, err := ns.getEncryptionPassphrase(secrets, volumeID)
	if err != nil {
		return encryptedDevicePath, err
	}

	// blindly resize the crypto device
	if err := crypto.ResizeEncryptoDevice(volumeID, dataEngine, passphrase); err != nil {
		return encryptedDevicePath, fmt.Errorf("failed to resize crypto device %v for volume %v node expansion: %v", encryptedDevicePath, volumeID, err)
	}

	return encryptedDevicePath, nil
}

// getEncryptionPassphrase checks the encryption secrets and returns the passphrase if valid
func (ns *NodeServer) getEncryptionPassphrase(secrets map[string]string, volumeID string) (string, error) {
	keyProvider := secrets[lhtypes.CryptoKeyProvider]
	passphrase := secrets[lhtypes.CryptoKeyValue]
	if keyProvider != "" && keyProvider != "secret" {
		return "", fmt.Errorf("unsupported key provider %v for encrypted volume %v", keyProvider, volumeID)
	}
	if len(passphrase) == 0 {
		return "", fmt.Errorf("missing passphrase for encrypted volume %v", volumeID)
	}

	return passphrase, nil
}

func (ns *NodeServer) NodeGetInfo(ctx context.Context, req *csi.NodeGetInfoRequest) (*csi.NodeGetInfoResponse, error) {
	topologySegments := map[string]string{}
	// Get allowed topology keys from setting
	allowedKeys := ns.getAllowedTopologyKeys(ctx)

	// Get Kubernetes node labels and add allowed keys to topology segments
	// This enables StorageClass allowedTopologies to match node labels
	kubeNode, err := ns.kubeClient.CoreV1().Nodes().Get(ctx, ns.nodeID, metav1.GetOptions{})
	if err != nil {
		ns.log.WithError(err).Warnf("Failed to get Kubernetes node %s for topology labels", ns.nodeID)
	} else {
		for key, value := range kubeNode.Labels {
			if allowedKeys[key] {
				topologySegments[key] = value
			}
		}
	}

	// Always expose hostname, zone and region topology keys in CSINode regardless of the csi-allowed-topology-keys setting.
	// Controller server relies on these keys to locate the correct node or zone when responding to capacity queries.
	// Note: these keys are only included in PV node affinity if listed in the csi-allowed-topology-keys setting.
	if kubeNode != nil {
		ns.ensureTopologyKey(kubeNode.Name, topologySegments, kubeNode.Labels, corev1.LabelHostname)
		ns.ensureTopologyKey(kubeNode.Name, topologySegments, kubeNode.Labels, corev1.LabelTopologyZone)
		ns.ensureTopologyKey(kubeNode.Name, topologySegments, kubeNode.Labels, corev1.LabelTopologyRegion)
	}

	return &csi.NodeGetInfoResponse{
		NodeId:            ns.nodeID,
		MaxVolumesPerNode: 0, // technically the scsi kernel limit is the max limit of volumes
		AccessibleTopology: &csi.Topology{
			Segments: topologySegments,
		},
	}, nil
}

// ensureTopologyKey adds the given label key to topologySegments if not already present, and warns if the label is missing.
func (ns *NodeServer) ensureTopologyKey(nodeName string, topologySegments, nodeLabels map[string]string, key string) {
	labelVal, hasLabel := nodeLabels[key]
	if !hasLabel {
		ns.log.Warnf("Node %q is missing label %q, capacity tracking may not work correctly", nodeName, key)
		return
	}
	_, inTopology := topologySegments[key]
	if !inTopology {
		topologySegments[key] = labelVal
		ns.log.Infof("Added label %q to CSINode %q topology keys", key, nodeName)
	}
}

// getAllowedTopologyKeys fetches the CSI Allowed Topology Keys setting and
// returns a map of allowed keys. If the setting is empty or cannot be fetched,
// an empty map is returned.
func (ns *NodeServer) getAllowedTopologyKeys(ctx context.Context) map[string]bool {
	obj, err := ns.lhClient.LonghornV1beta2().Settings(ns.lhNamespace).Get(ctx, string(types.SettingNameCSIAllowedTopologyKeys), metav1.GetOptions{})
	if err != nil {
		ns.log.WithError(err).Warn("Failed to get CSI allowed topology keys setting")
		return nil
	}

	return types.ParseCSIAllowedTopologyKeys(obj.Value)
}

func (ns *NodeServer) NodeGetCapabilities(ctx context.Context, req *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
	return &csi.NodeGetCapabilitiesResponse{
		Capabilities: ns.caps,
	}, nil
}

func getNodeServiceCapabilities(cs []csi.NodeServiceCapability_RPC_Type) []*csi.NodeServiceCapability {
	var nscs []*csi.NodeServiceCapability

	for _, cap := range cs {
		logrus.Infof("Enabling node service capability: %v", cap.String())
		nscs = append(nscs, &csi.NodeServiceCapability{
			Type: &csi.NodeServiceCapability_Rpc{
				Rpc: &csi.NodeServiceCapability_RPC{
					Type: cap,
				},
			},
		})
	}

	return nscs
}

func (ns *NodeServer) requireHostNamespaceMounter(volume *longhornclient.Volume, volumeCapability *csi.VolumeCapability, volumeContext map[string]string) (bool, error) {
	if !requiresSharedAccess(volume, volumeCapability) {
		return false, nil
	}
	if volume.Migratable || volume.SharedBlock {
		return false, nil
	}

	endpointNetworkForRWXVolumeSetting, err := ns.apiClient.Setting.ById(string(types.SettingNameEndpointNetworkForRWXVolume))
	if err != nil {
		return false, err
	}

	return endpointNetworkForRWXVolumeSetting.Value == "", nil
}

func (ns *NodeServer) getMounter(volume *longhornclient.Volume, volumeCapability *csi.VolumeCapability, volumeContext map[string]string) (mount.Interface, error) {
	if volumeCapability.GetBlock() != nil {
		return mount.New(""), nil
	}

	// HACK: to nsenter host namespaces for the nfs mounts to stay available after csi plugin dies.
	// Only do this for regular RWX volume with SettingNameEndpointNetworkForRWXVolume not set
	requireHostNamespaceMounter, err := ns.requireHostNamespaceMounter(volume, volumeCapability, volumeContext)
	if err != nil {
		return nil, err
	}
	if requireHostNamespaceMounter {
		return mount.New(nsmounterPath), nil
	}

	// mounter that can format and use hard coded filesystem params
	if volumeCapability.GetMount() != nil {
		fsType := volumeCapability.GetMount().GetFsType()
		if fsType == "" {
			fsType = defaultFsType
		}

		// To allow users to override the default block size,
		// put the default block size in front of other user-defined parameters.
		params := ""
		if fsParams, ok := supportedFs[fsType]; ok {
			params += fsParams.formatParameters
		}

		//If the user specifies parameters in the storage class, the parameters are appended after the default value.
		if mkfsParams, ok := volumeContext["mkfsParams"]; ok && mkfsParams != "" {
			params += " " + mkfsParams
		}

		mounter := &mount.SafeFormatAndMount{Interface: mount.New(""), Exec: utilexec.New()}
		if _, ok := supportedFs[fsType]; ok {
			logrus.Infof("Volume %v using user and longhorn provided %v fs creation params: %s", volume.Name, fsType, params)
			cmdParamMapping := map[string]string{"mkfs." + fsType: params}
			mounter = &mount.SafeFormatAndMount{
				Interface: mount.New(""),
				Exec:      NewForcedParamsExec(cmdParamMapping),
			}
		} else {
			logrus.Warnf("Volume %v with unsupported filesystem %v, use default fs creation params", volume.Name, fsType)
		}

		return mounter, nil
	}

	return nil, fmt.Errorf("failed to get mounter for volume %v unsupported volume capability %v", volume.Name, volumeCapability.GetAccessType())
}

// restageRequired determines whether it is necessary to manually call NodeUnstageVolume and NodeStageVolume again
// before publishing. If it returns true, it may also return an error containing the underlying reason restaging is
// required. restageRequired has side effects for v1 mount volumes due to its use of ensureMountPoint. These side
// effects are neither harmful nor helpful, as ensureMountPoint will be called again in the restage flow.
func restageRequired(volume *longhornclient.Volume,
	volumeID, stagingTargetPath string,
	mounter mount.Interface,
	isBlock, isStorageNetworkConfigured bool) (bool, error) {

	if isStorageNetworkConfigured && volume.AccessMode == string(longhorn.AccessModeReadWriteMany) && !volume.SharedBlock {
		return true, fmt.Errorf("always unstage RWX volume %v when storage network is configured", volumeID)
	}

	if isBlock {
		stageBlockVolumePath := getStageBlockVolumePath(stagingTargetPath, volumeID)
		isStaged, err := mounter.IsMountPoint(stageBlockVolumePath)
		// Before v1.6.0, NodeStageVolume was a no-op for block volumes. Instead, we directly bind mounted the
		// device from /dev/longhorn to targetPath. It is possible that we are responding to a NodePublishVolume request
		// for a volume that was "staged" using the old flow. If we are, nothing exists at stageBlockVolumePath, and we
		// will return restageRequired == true. This is fine, because:
		// - NodeUnstageVolume will do nothing for a volume staged with this flow.
		// - NodeStageVolume will add an additional bind mount at stageBlockVolumePath. This additional bind mount will
		//   not affect the original direct bind mount.
		if err != nil || !isStaged {
			return !isStaged, err
		}
		// The staging bind mount stays after the device it was mounted from is removed, for example when the engine
		// frontend restarts, but the kernel refuses to bind mount from it afterwards.
		deleted, err := isDeletedBindMount(stageBlockVolumePath)
		if err != nil {
			return false, errors.Wrapf(err, "failed to check whether the staged device of volume %v was removed", volumeID)
		}
		if deleted {
			return true, fmt.Errorf("device staged at %v for volume %v was removed", stageBlockVolumePath, volumeID)
		}
		return false, nil
	}
	isStaged, err := ensureMountPoint(stagingTargetPath, mounter)
	return !isStaged, err
}

// isDeletedBindMount reports whether the file bind mounted at path has since been deleted.
func isDeletedBindMount(path string) (bool, error) {
	// mountinfo records resolved paths, as IsMountPoint also assumes.
	resolvedPath, err := filepath.EvalSymlinks(path)
	if err != nil {
		return false, err
	}
	file, err := os.Open(procMountInfoPath)
	if err != nil {
		return false, err
	}
	defer func() {
		if closeErr := file.Close(); closeErr != nil {
			logrus.WithError(closeErr).Warnf("Failed to close %v", procMountInfoPath)
		}
	}()
	// This parser decodes escaped characters such as spaces in mount paths.
	mountInfos, err := mountinfo.GetMountsFromReader(file, func(info *mountinfo.Info) (skip, stop bool) {
		return info.Mountpoint != resolvedPath, false
	})
	if err != nil {
		return false, err
	}
	if len(mountInfos) == 0 {
		return false, nil
	}
	// A path can have several mounts stacked on it. Mountinfo lists them in the order they were created, which is
	// not always the stacking order, so find the top mount by parent IDs: it is the only one no other mount uses
	// as its parent.
	parentIDs := make(map[int]bool, len(mountInfos))
	for _, info := range mountInfos {
		parentIDs[info.Parent] = true
	}
	var topMounts []*mountinfo.Info
	for _, info := range mountInfos {
		if !parentIDs[info.ID] {
			topMounts = append(topMounts, info)
		}
	}
	if len(topMounts) != 1 {
		return false, fmt.Errorf("found %d top mounts at %v, expected 1", len(topMounts), resolvedPath)
	}
	// The kernel appends "//deleted" to the root field of a mount whose source has been deleted.
	// Ref: https://github.com/torvalds/linux/blob/v7.3/fs/d_path.c#L373-L382
	return strings.HasSuffix(topMounts[0].Root, "//deleted"), nil
}
