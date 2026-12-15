package manager

import (
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/client-go/util/retry"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/longhorn/longhorn-manager/controller"
	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/engineapi"
	"github.com/longhorn/longhorn-manager/scheduler"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

// allReplicaExpansionFailedError prefixes the expansion error the v1 engine
// records when the expansion failed on every replica. See Controller.Expand in
// longhorn-engine.
const allReplicaExpansionFailedError = "the expansion failed since all replica expansion failed"

// replicaExpansionSnapshotLabel labels the snapshot the v1 replica creates
// when it is expanded, with the expanded size as the value. A replica rolls the
// snapshot back if its expansion fails. See GenerateExpansionSnapshotLabels in
// longhorn-engine.
const replicaExpansionSnapshotLabel = "replica-expansion"

type VolumeManager struct {
	ds                        *datastore.DataStore
	scheduler                 *scheduler.ReplicaScheduler
	snapshotConcurrentLimiter *controller.SnapshotConcurrentLimiter

	currentNodeID string

	proxyConnCounter util.Counter
}

func NewVolumeManager(currentNodeID string, ds *datastore.DataStore, proxyConnCounter util.Counter, snapshotConcurrentLimiter *controller.SnapshotConcurrentLimiter) *VolumeManager {
	return &VolumeManager{
		ds:        ds,
		scheduler: scheduler.NewReplicaScheduler(ds),

		currentNodeID: currentNodeID,

		proxyConnCounter:          proxyConnCounter,
		snapshotConcurrentLimiter: snapshotConcurrentLimiter,
	}
}

func (m *VolumeManager) GetCurrentNodeID() string {
	return m.currentNodeID
}

func (m *VolumeManager) Node2APIAddress(nodeID string) (string, error) {
	nodeIPMap, err := m.ds.GetManagerNodeIPMap()
	if err != nil {
		return "", err
	}
	ip, exists := nodeIPMap[nodeID]
	if !exists {
		return "", fmt.Errorf("cannot find longhorn manager on node %v", nodeID)
	}
	return types.GetAPIServerAddressFromIP(ip), nil
}

func (m *VolumeManager) List() (map[string]*longhorn.Volume, error) {
	return m.ds.ListVolumes()
}

func (m *VolumeManager) ListSorted() ([]*longhorn.Volume, error) {
	volumeMap, err := m.List()
	if err != nil {
		return []*longhorn.Volume{}, err
	}

	volumes := make([]*longhorn.Volume, len(volumeMap))
	volumeNames, err := util.SortKeys(volumeMap)
	if err != nil {
		return []*longhorn.Volume{}, err
	}
	for i, volumeName := range volumeNames {
		volumes[i] = volumeMap[volumeName]
	}
	return volumes, nil
}

func (m *VolumeManager) Get(vName string) (*longhorn.Volume, error) {
	return m.ds.GetVolume(vName)
}

func (m *VolumeManager) GetEngines(vName string) (map[string]*longhorn.Engine, error) {
	return m.ds.ListVolumeEngines(vName)
}

func (m *VolumeManager) GetEnginesSorted(vName string) ([]*longhorn.Engine, error) {
	engineMap, err := m.ds.ListVolumeEngines(vName)
	if err != nil {
		return []*longhorn.Engine{}, err
	}

	engines := make([]*longhorn.Engine, len(engineMap))
	engineNames, err := util.SortKeys(engineMap)
	if err != nil {
		return []*longhorn.Engine{}, err
	}
	for i, engineName := range engineNames {
		engines[i] = engineMap[engineName]
	}
	return engines, nil
}

func (m *VolumeManager) GetEngineFrontendsSorted(vName string) ([]*longhorn.EngineFrontend, error) {
	engineFrontendMap, err := m.ds.ListVolumeEngineFrontends(vName)
	if err != nil {
		return []*longhorn.EngineFrontend{}, err
	}

	engineFrontends := make([]*longhorn.EngineFrontend, len(engineFrontendMap))
	engineFrontendNames, err := util.SortKeys(engineFrontendMap)
	if err != nil {
		return []*longhorn.EngineFrontend{}, err
	}
	for i, engineFrontendName := range engineFrontendNames {
		engineFrontends[i] = engineFrontendMap[engineFrontendName]
	}
	return engineFrontends, nil
}

func (m *VolumeManager) GetReplicas(vName string) (map[string]*longhorn.Replica, error) {
	return m.ds.ListVolumeReplicas(vName)
}

func (m *VolumeManager) GetReplicasSorted(vName string) ([]*longhorn.Replica, error) {
	replicaMap, err := m.ds.ListVolumeReplicas(vName)
	if err != nil {
		return []*longhorn.Replica{}, err
	}

	replicas := make([]*longhorn.Replica, len(replicaMap))
	replicaNames, err := util.SortKeys(replicaMap)
	if err != nil {
		return []*longhorn.Replica{}, err
	}
	for i, replicaName := range replicaNames {
		replicas[i] = replicaMap[replicaName]
	}
	return replicas, nil
}

func (m *VolumeManager) Create(name string, spec *longhorn.VolumeSpec, recurringJobSelector []longhorn.VolumeRecurringJob) (v *longhorn.Volume, err error) {
	defer func() {
		err = errors.Wrapf(err, "unable to create volume %v", name)
		if err != nil {
			logrus.Errorf("manager: unable to create volume %v: %+v: %v", name, spec, err)
		}
	}()

	labels := map[string]string{}
	for _, job := range recurringJobSelector {
		labelType := types.LonghornLabelRecurringJob
		if job.IsGroup {
			labelType = types.LonghornLabelRecurringJobGroup
		}
		key := types.GetRecurringJobLabelKey(labelType, job.Name)
		labels[key] = types.LonghornLabelValueEnabled
	}

	if spec.DataSource != "" {
		if err := m.verifyDataSourceForVolumeCreation(spec.DataSource, spec.Size, spec.FromBackup); err != nil {
			return nil, err
		}
	}

	backupTargetName := spec.BackupTargetName
	if spec.BackupTargetName == "" {
		backupTargetName = types.DefaultBackupTargetName
	}
	// restore backing image if needed
	// TODO: We should record the secret and secret namespace in the backing image
	// so we can auto fill in the secret and namespace when auto restore the backing image in volume creation api.
	// Currently, if the backing image is encrypted, users need to restore it first so they can specifically assign the secret and namespace
	if err := m.restoreBackingImage(backupTargetName, spec.BackingImage, "", "", string(spec.DataEngine)); err != nil {
		return nil, errors.Wrapf(err, "failed to restore backing image %v when create volume %v", spec.BackingImage, name)
	}

	v = &longhorn.Volume{
		ObjectMeta: metav1.ObjectMeta{
			Name:   name,
			Labels: labels,
		},
		Spec: longhorn.VolumeSpec{
			Size:                            spec.Size,
			AccessMode:                      spec.AccessMode,
			Migratable:                      spec.Migratable,
			Encrypted:                       spec.Encrypted,
			Frontend:                        spec.Frontend,
			Image:                           "",
			FromBackup:                      spec.FromBackup,
			RestoreVolumeRecurringJob:       spec.RestoreVolumeRecurringJob,
			DataSource:                      spec.DataSource,
			CloneMode:                       spec.CloneMode,
			NumberOfReplicas:                spec.NumberOfReplicas,
			ReplicaAutoBalance:              spec.ReplicaAutoBalance,
			DataLocality:                    spec.DataLocality,
			StaleReplicaTimeout:             spec.StaleReplicaTimeout,
			BackingImage:                    spec.BackingImage,
			Standby:                         spec.Standby,
			DiskSelector:                    spec.DiskSelector,
			NodeSelector:                    spec.NodeSelector,
			TopologyRequirement:             spec.TopologyRequirement,
			VolumeAntiAffinity:              spec.VolumeAntiAffinity,
			InheritedVolumeAntiAffinity:     spec.InheritedVolumeAntiAffinity,
			RevisionCounterDisabled:         spec.RevisionCounterDisabled,
			SnapshotDataIntegrity:           spec.SnapshotDataIntegrity,
			SnapshotMaxCount:                spec.SnapshotMaxCount,
			SnapshotMaxSize:                 spec.SnapshotMaxSize,
			BackupCompressionMethod:         spec.BackupCompressionMethod,
			BackupBlockSize:                 spec.BackupBlockSize,
			UnmapMarkSnapChainRemoved:       spec.UnmapMarkSnapChainRemoved,
			ReplicaSoftAntiAffinity:         spec.ReplicaSoftAntiAffinity,
			ReplicaZoneSoftAntiAffinity:     spec.ReplicaZoneSoftAntiAffinity,
			ReplicaDiskSoftAntiAffinity:     spec.ReplicaDiskSoftAntiAffinity,
			DataEngine:                      spec.DataEngine,
			DataLayout:                      spec.DataLayout,
			FreezeFilesystemForSnapshot:     spec.FreezeFilesystemForSnapshot,
			BackupTargetName:                backupTargetName,
			OfflineRebuilding:               spec.OfflineRebuilding,
			ReplicaRebuildingBandwidthLimit: spec.ReplicaRebuildingBandwidthLimit,
			RebuildConcurrentSyncLimit:      spec.RebuildConcurrentSyncLimit,
			UblkQueueDepth:                  spec.UblkQueueDepth,
			UblkNumberOfQueue:               spec.UblkNumberOfQueue,
			NvmeTcpNrIoQueues:               spec.NvmeTcpNrIoQueues,
		},
	}

	v, err = m.ds.CreateVolume(v)
	if err != nil {
		return nil, err
	}
	logrus.Infof("Created volume %v: %+v", v.Name, v.Spec)
	return v, nil
}

func (m *VolumeManager) Delete(name string) error {
	if err := m.ds.DeleteVolume(name); err != nil {
		return err
	}
	logrus.Infof("Deleted volume %v", name)
	return nil
}

// validateVolumeHasScheduledReplica rejects attaching a volume that has no
// scheduled replicas, since such a volume can never start.
func (m *VolumeManager) validateVolumeHasScheduledReplica(v *longhorn.Volume) error {
	// Sharded volumes place shards instead of replicas.
	if v.Spec.DataLayout.Type == longhorn.VolumeDataLayoutTypeSharded {
		return nil
	}
	// Strict-local and best-effort data locality want a replica on the node the
	// volume attaches to, so replicas stay unscheduled until the volume is attached.
	if v.Spec.DataLocality == longhorn.DataLocalityStrictLocal ||
		v.Spec.DataLocality == longhorn.DataLocalityBestEffort {
		return nil
	}
	// One scheduled replica is enough to keep a degraded volume attachable.
	hasScheduledReplica, err := m.ds.HasVolumeScheduledReplica(v.Name)
	if err != nil {
		return err
	}
	if !hasScheduledReplica {
		return fmt.Errorf("volume %v has no scheduled replicas", v.Name)
	}
	return nil
}

func (m *VolumeManager) Attach(name, nodeID string, disableFrontend bool, attachedBy, attacherType, attachmentID string) (v *longhorn.Volume, err error) {
	defer func() {
		err = errors.Wrapf(err, "unable to attach volume %v to %v", name, nodeID)
	}()

	node, err := m.ds.GetNode(nodeID)
	if err != nil {
		return nil, err
	}
	readyCondition := types.GetCondition(node.Status.Conditions, longhorn.NodeConditionTypeReady)
	if readyCondition.Status != longhorn.ConditionStatusTrue {
		return nil, fmt.Errorf("node %v is not ready, couldn't attach volume %v to it", node.Name, name)
	}

	v, err = m.ds.GetVolume(name)
	if err != nil {
		return nil, err
	}

	if err := m.validateVolumeHasScheduledReplica(v); err != nil {
		return nil, err
	}

	if isReady, err := m.ds.IsDataEngineImageReady(v.Spec.Image, v.Name, node.Name, v.Spec.DataLocality, v.Spec.DataEngine); !isReady {
		if err != nil {
			return nil, errors.Wrapf(err, "cannot attach volume %v with image %v", v.Name, v.Spec.Image)
		}
		return nil, fmt.Errorf("cannot attach volume %v because the data engine image %v is not deployed on at least one of the the replicas' nodes or the node that the volume is going to attach to", v.Name, v.Spec.Image)
	}

	restoreCondition := types.GetCondition(v.Status.Conditions, longhorn.VolumeConditionTypeRestore)
	if restoreCondition.Status == longhorn.ConditionStatusTrue {
		return nil, fmt.Errorf("volume %v is restoring data", name)
	}

	if v.Status.RestoreRequired {
		return nil, fmt.Errorf("volume %v is pending restoring", name)
	}

	if v.Spec.MigrationNodeID == node.Name {
		logrus.Infof("Volume %v is already migrating to node %v from node %v", v.Name, node.Name, v.Spec.NodeID)
		return v, nil
	}

	// TODO: special case for attachment by UI
	if attacherType == "" {
		attacherType = string(longhorn.AttacherTypeLonghornAPI)
	}

	va, err := m.ds.GetLHVolumeAttachmentByVolumeName(v.Name)
	if err != nil {
		return nil, err
	}

	va.Spec.AttachmentTickets[attachmentID] = &longhorn.AttachmentTicket{
		ID: attachmentID,
		// TODO: validate attacher type
		Type:   longhorn.AttacherType(attacherType),
		NodeID: node.Name,
		Parameters: map[string]string{
			longhorn.AttachmentParameterDisableFrontend: strconv.FormatBool(disableFrontend),
			longhorn.AttachmentParameterLastAttachedBy:  attachedBy,
		},
	}

	if _, err := m.ds.UpdateLHVolumeAttachment(va); err != nil {
		return nil, err
	}

	return v, nil
}

// Detach will handle regular detachment as well as cleaning up attachment Ticket created by upgrade path
func (m *VolumeManager) Detach(name, attachmentID, hostID string, forceDetach bool) (v *longhorn.Volume, err error) {
	defer func() {
		err = errors.Wrapf(err, "unable to detach volume %v", name)
	}()

	v, err = m.ds.GetVolume(name)
	if err != nil {
		return nil, err
	}

	if v.Status.IsStandby {
		return nil, fmt.Errorf("cannot detach standby volume %v", v.Name)
	}

	va, err := m.ds.GetLHVolumeAttachmentByVolumeName(v.Name)
	if err != nil {
		return nil, err
	}

	// if force detach, detach from all nodes by clearing the volumeattachment spec
	if forceDetach {
		va.Spec.AttachmentTickets = make(map[string]*longhorn.AttachmentTicket)
		if _, err := m.ds.UpdateLHVolumeAttachment(va); err != nil {
			return nil, err
		}
		return v, nil
	}

	delete(va.Spec.AttachmentTickets, attachmentID)

	if _, err := m.ds.UpdateLHVolumeAttachment(va); err != nil {
		return nil, err
	}

	return v, nil
}

func (m *VolumeManager) Salvage(volumeName string, replicaNames []string) (v *longhorn.Volume, err error) {
	defer func() {
		err = errors.Wrapf(err, "unable to salvage volume %v", volumeName)
	}()

	v, err = m.ds.GetVolume(volumeName)
	if err != nil {
		return nil, err
	}
	if v.Status.State != longhorn.VolumeStateDetached {
		return nil, fmt.Errorf("invalid volume state to salvage: %v", v.Status.State)
	}
	if v.Status.Robustness != longhorn.VolumeRobustnessFaulted {
		return nil, fmt.Errorf("invalid robustness state to salvage: %v", v.Status.Robustness)
	}
	v.Spec.NodeID = ""
	v, err = m.ds.UpdateVolume(v)
	if err != nil {
		return nil, err
	}

	for _, name := range replicaNames {
		r, err := m.ds.GetReplica(name)
		if err != nil {
			return nil, err
		}
		if r.Spec.VolumeName != v.Name {
			return nil, fmt.Errorf("replica %v doesn't belong to volume %v", r.Name, v.Name)
		}
		isDownOrDeleted, err := m.ds.IsNodeDownOrDeletedOrDelinquent(r.Spec.NodeID, v.Name)
		if err != nil {
			return nil, fmt.Errorf("failed to check if the related node %v is still running for replica %v", r.Spec.NodeID, name)
		}
		if isDownOrDeleted {
			return nil, fmt.Errorf("unable to check if the related node %v is down or deleted for replica %v", r.Spec.NodeID, name)
		}
		node, err := m.ds.GetNode(r.Spec.NodeID)
		if err != nil {
			return nil, fmt.Errorf("failed to get the related node %v for replica %v", r.Spec.NodeID, name)
		}
		diskSchedulable := false
		for _, diskStatus := range node.Status.DiskStatus {
			if diskStatus.DiskUUID == r.Spec.DiskID {
				if types.GetCondition(diskStatus.Conditions, longhorn.DiskConditionTypeSchedulable).Status == longhorn.ConditionStatusTrue {
					diskSchedulable = true
					break
				}
			}
		}
		if !diskSchedulable {
			return nil, fmt.Errorf("disk with UUID %v on node %v is unschedulable for replica %v", r.Spec.DiskID, r.Spec.NodeID, name)
		}
		if r.Spec.FailedAt == "" {
			// already updated, ignore it for idempotency
			continue
		}
		r.Spec.FailedAt = ""
		if _, err := m.ds.UpdateReplica(r); err != nil {
			return nil, err
		}
	}

	logrus.Infof("Salvaged replica %+v for volume %v", replicaNames, v.Name)
	return v, nil
}

func (m *VolumeManager) Activate(volumeName string, frontend string) (v *longhorn.Volume, err error) {
	defer func() {
		err = errors.Wrapf(err, "unable to activate volume %v", volumeName)
	}()

	v, err = m.ds.GetVolume(volumeName)
	if err != nil {
		return nil, err
	}

	if !v.Status.IsStandby {
		return nil, fmt.Errorf("volume %v is already in active mode", v.Name)
	}
	if !v.Spec.Standby {
		return nil, fmt.Errorf("volume %v is being activated", v.Name)
	}

	if frontend != string(longhorn.VolumeFrontendBlockDev) && frontend != string(longhorn.VolumeFrontendISCSI) {
		return nil, fmt.Errorf("invalid frontend %v", frontend)
	}

	v, err = m.ds.GetVolume(volumeName)
	if err != nil {
		return nil, err
	}

	// Trigger a backup volume update to get the latest backup
	// and will confirm recovery completion in volume state reconciliation
	if err := m.triggerBackupVolumeToSync(v); err != nil {
		return nil, err
	}

	v.Spec.Frontend = longhorn.VolumeFrontend(frontend)
	v.Spec.Standby = false
	v, err = m.ds.UpdateVolume(v)
	if err != nil {
		return nil, err
	}

	logrus.Infof("Activating volume %v with frontend %v", v.Name, frontend)
	return v, nil
}

func (m *VolumeManager) triggerBackupVolumeToSync(volume *longhorn.Volume) error {
	if volume.Spec.BackupTargetName == "" {
		return errors.Errorf("failed to find the backup target label for volume: %v", volume.Name)
	}
	backupTargetName := volume.Spec.BackupTargetName

	volumeName, isExist := volume.Labels[types.LonghornLabelBackupVolume]
	if !isExist || volumeName == "" {
		return errors.Errorf("failed to find the backup volume label for volume: %v", volume.Name)
	}

	backupVolume, err := m.ds.GetBackupVolumeByBackupTargetAndVolume(backupTargetName, volumeName)
	if err != nil {
		// The backup volume may be deleted already.
		// hence it's better not to block the caller to continue the handlings like DR volume activation.
		if apierrors.IsNotFound(err) {
			logrus.Infof("failed to find backup volume %v of backup target %s to trigger the sync-up, will skip it", volumeName, backupTargetName)
			return nil
		}
		return errors.Wrapf(err, "failed to get backup volume: %v", volumeName)
	}
	requestSyncTime := metav1.Time{Time: time.Now().UTC()}
	backupVolume.Spec.SyncRequestedAt = requestSyncTime
	if _, err = m.ds.UpdateBackupVolume(backupVolume); err != nil {
		return errors.Wrapf(err, "failed to update backup volume: %v", backupVolume.Name)
	}

	return nil
}

func (m *VolumeManager) Expand(volumeName string, size int64) (v *longhorn.Volume, err error) {
	defer func() {
		err = errors.Wrapf(err, "unable to expand volume %v", volumeName)
	}()

	v, err = m.ds.GetVolume(volumeName)
	if err != nil {
		return nil, err
	}

	if v.Status.State != longhorn.VolumeStateDetached && v.Status.State != longhorn.VolumeStateAttached {
		return nil, fmt.Errorf("invalid volume state to expand: %v", v.Status.State)
	}

	size = util.RoundUpSize(size)

	if v.Spec.Size >= size {
		logrus.Infof("Volume %v expansion is not allowable since current size %v >= %v", v.Name, v.Spec.Size, size)
		return v, nil
	}

	// Defer to the same readiness check the webhook enforces rather than spot-checking a
	// single clone state here. The webhook rejects this update anyway, so reusing the check
	// cannot refuse anything it would have allowed; it only reports the reason before the
	// round trip instead of as an admission error, and it stops the two from drifting.
	replicaMap, err := m.ds.ListVolumeReplicasRO(volumeName)
	if err != nil {
		return nil, err
	}
	replicas := make([]*longhorn.Replica, 0, len(replicaMap))
	for _, r := range replicaMap {
		replicas = append(replicas, r)
	}
	if ready, msg := types.IsVolumeReady(v, replicas, types.VolumeOperationSizeExpansion); !ready {
		return nil, fmt.Errorf("volume is not ready to expand: %v", msg)
	}

	blocked, err := m.isV2VolumeExpansionBlockedByLiveUpgrade(v)
	if err != nil {
		return nil, err
	}
	if blocked {
		return nil, fmt.Errorf("cannot expand V2 volume %v while its instance manager is being live upgraded; retry after the upgrade completes", v.Name)
	}

	if _, err := m.scheduler.CheckReplicasSizeExpansion(v, v.Spec.Size, size); err != nil {
		return nil, err
	}

	kubernetesStatus := &v.Status.KubernetesStatus
	if kubernetesStatus.PVCName != "" && kubernetesStatus.LastPVCRefAt == "" {
		waitForPVCExpansion, size, err := m.checkAndExpandPVC(kubernetesStatus.Namespace, kubernetesStatus.PVCName, size)
		if err != nil {
			return nil, err
		}

		// PVC Expand call
		if waitForPVCExpansion {
			return v, nil
		}

		logrus.Infof("CSI plugin call to expand volume %v to size %v", v.Name, size)
	}

	previousSize := v.Spec.Size
	v.Spec.Size = size

	v, err = m.ds.UpdateVolume(v)
	if err != nil {
		return nil, err
	}

	logrus.Infof("Expanding volume %v from %v to %v requested", v.Name, previousSize, size)

	return v, nil
}

// isV2VolumeExpansionBlockedByLiveUpgrade reports whether an active live
// upgrade can move this volume's engine or restart one of its replicas. The
// expansion request must not update Volume.Spec.Size in that case: replica
// replenishment is intentionally paused while an online expansion is pending,
// whereas the live upgrade waits for the volume to become healthy.
func (m *VolumeManager) isV2VolumeExpansionBlockedByLiveUpgrade(v *longhorn.Volume) (bool, error) {
	if !types.IsDataEngineV2(v.Spec.DataEngine) {
		return false, nil
	}

	upgrades, err := m.ds.ListInstanceManagerUpgradesRO()
	if err != nil {
		return false, err
	}

	blockingUpgrades := make([]*longhorn.InstanceManagerUpgrade, 0, len(upgrades))
	var control *longhorn.InstanceManagerUpgradeControl
	controlLoaded := false
	for _, upgrade := range upgrades {
		if upgrade.Status.State == longhorn.InstanceManagerUpgradeStateCompleted ||
			upgrade.Status.State == longhorn.InstanceManagerUpgradeStateFailed {
			continue
		}
		if types.IsActiveInstanceManagerUpgradeState(upgrade.Status.State) ||
			upgrade.Status.StartedAt != "" || upgrade.Status.AbortRequested {
			blockingUpgrades = append(blockingUpgrades, upgrade)
			continue
		}
		if upgrade.Status.State != "" && upgrade.Status.State != longhorn.InstanceManagerUpgradeStatePending {
			continue
		}

		if !controlLoaded {
			control, err = m.ds.GetInstanceManagerUpgradeControlRO(types.InstanceManagerUpgradeControlName)
			if err != nil {
				if !datastore.ErrorIsNotFound(err) && !types.ErrorIsNotFound(err) {
					return false, err
				}
				control = nil
			}
			controlLoaded = true
		}
		if types.IsInstanceManagerUpgradeAuthorizedByControl(upgrade, control) {
			blockingUpgrades = append(blockingUpgrades, upgrade)
		}
	}
	if len(blockingUpgrades) == 0 {
		return false, nil
	}

	replicas, err := m.ds.ListVolumeReplicasRO(v.Name)
	if err != nil {
		return false, err
	}
	frontends, err := m.ds.ListVolumeEngineFrontendsRO(v.Name)
	if err != nil {
		return false, err
	}
	for _, upgrade := range blockingUpgrades {
		if types.IsVolumeAffectedByInstanceManagerUpgrade(v, replicas, frontends, upgrade) {
			return true, nil
		}
	}

	return false, nil
}

func (m *VolumeManager) checkAndExpandPVC(namespace string, pvcName string, size int64) (waitForPVCExpansion bool, s int64, err error) {
	pvc, err := m.ds.GetPersistentVolumeClaim(namespace, pvcName)
	if err != nil {
		return false, -1, err
	}

	// TODO: Should check for pvc.Spec.Resources.Requests.Storage() here, once upgrade API to v0.18.x.
	pvcSpecValue, ok := pvc.Spec.Resources.Requests[corev1.ResourceStorage]
	if !ok {
		return false, -1, fmt.Errorf("cannot get request storage")
	}

	requestedSize := resource.MustParse(strconv.FormatInt(size, 10))

	if pvcSpecValue.Cmp(requestedSize) < 0 {
		pvc.Spec.Resources = corev1.VolumeResourceRequirements{
			Requests: corev1.ResourceList{
				corev1.ResourceStorage: requestedSize,
			},
		}

		logrus.Infof("Persistent Volume Claim %v expand to %v requested", pvcName, requestedSize)
		_, err = m.ds.UpdatePersistentVolumeClaim(namespace, pvc)
		if err != nil {
			return false, -1, err
		}

		// return and CSI plugin call this API later for Longhorn volume expansion
		return true, 0, nil
	}

	// all other case belong to the CSI plugin call
	if pvcSpecValue.Cmp(requestedSize) > 0 {
		size = util.RoundUpSize(pvcSpecValue.Value())
	}
	return false, size, nil
}

// CancelExpansion rolls back an expansion request. Only a v1 expansion that
// failed on every replica, with every replica rolled back, can be canceled: the
// engine and the replicas still have the original size. Any other expansion may
// already have grown the engine or some replicas, and rolling it back would
// leave them larger than the volume.
func (m *VolumeManager) CancelExpansion(volumeName string) (v *longhorn.Volume, err error) {
	defer func() {
		err = errors.Wrapf(err, "unable to cancel expansion for volume %v", volumeName)
	}()

	v, err = m.ds.GetVolume(volumeName)
	if err != nil {
		return nil, err
	}

	// Read the engine from the API server rather than the cache, so the spec
	// matches what the engine monitor acts on.
	es, err := m.ds.ListVolumeEnginesUncached(v.Name)
	if err != nil {
		return nil, fmt.Errorf("failed to list engines for volume %v: %v", v.Name, err)
	}
	if len(es) != 1 {
		return nil, fmt.Errorf("found %v engines for volume %v, expected 1", len(es), v.Name)
	}
	engine := &es[0]

	if err := checkExpansionCancelable(v, engine); err != nil {
		return nil, err
	}

	// The engine status in the CR can lag behind by a poll interval, so query
	// the engine directly to make sure no retry is in progress.
	engineCliClient, err := engineapi.GetEngineBinaryClient(m.ds, v.Name, m.currentNodeID)
	if err != nil {
		return nil, err
	}
	engineClientProxy, err := engineapi.GetCompatibleClient(engine, engineCliClient, m.ds, nil, m.proxyConnCounter)
	if err != nil {
		return nil, err
	}
	defer engineClientProxy.Close()

	volumeInfo, err := engineClientProxy.VolumeGet(engine)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to get engine %v volume info", engine.Name)
	}
	replicas, err := engineClientProxy.ReplicaList(engine)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to list engine %v replicas", engine.Name)
	}
	snapshots, err := engineClientProxy.SnapshotList(engine)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to list engine %v snapshots", engine.Name)
	}

	return m.cancelFailedExpansion(v, engine, volumeInfo, replicas, snapshots)
}

// cancelFailedExpansion cancels the expansion with the live engine state
// queried after the engine CR was read.
func (m *VolumeManager) cancelFailedExpansion(v *longhorn.Volume, engine *longhorn.Engine, volumeInfo *engineapi.Volume, replicas map[string]*engineapi.Replica, snapshots map[string]*longhorn.SnapshotInfo) (*longhorn.Volume, error) {
	if err := checkEngineExpansionFailed(v, volumeInfo, replicas, snapshots); err != nil {
		return nil, err
	}

	// Record the cancellation on the engine CR read above before rolling back
	// the volume. If the engine monitor has claimed a retry since then, the
	// update fails with a conflict. Once it succeeds, the engine monitor does
	// not retry the expansion until a newer volume spec requests the size
	// again. The cancellation is never removed here: a failed rollback may
	// still have been applied.
	if _, err := m.ds.RecordEngineExpansionCancellation(engine, v.Generation); err != nil {
		return nil, errors.Wrapf(err, "failed to record the expansion cancellation on engine %v", engine.Name)
	}

	// Roll back to the size the engine still serves.
	previousSize := v.Spec.Size
	v, err := m.rollBackVolumeSize(v, volumeInfo.Size)
	if err != nil {
		return nil, err
	}

	logrus.Infof("Canceling volume %v expansion from %v to %v requested", v.Name, previousSize, v.Spec.Size)
	return v, nil
}

// rollBackVolumeSize sets the volume size for a cancellation recorded with the
// volume generation. A conflict means the update was not applied, so it is
// retried while the volume spec is unchanged. Once the volume spec changes, by
// another cancellation or a new request, the recorded cancellation resolves
// itself and the rollback stops.
func (m *VolumeManager) rollBackVolumeSize(v *longhorn.Volume, size int64) (*longhorn.Volume, error) {
	generation := v.Generation
	var updated *longhorn.Volume
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		v.Spec.Size = size
		var err error
		if updated, err = m.ds.UpdateVolume(v); err == nil || !apierrors.IsConflict(err) {
			return err
		}
		latest, getErr := m.ds.GetVolumeUncached(v.Name)
		if getErr != nil {
			return getErr
		}
		if latest.Generation != generation {
			return fmt.Errorf("the volume spec changed during the cancellation")
		}
		v = latest
		return err
	})
	if err != nil {
		return nil, errors.Wrapf(err, "failed to roll back the volume size to %v", size)
	}
	return updated, nil
}

// checkExpansionCancelable checks the volume and engine CRs before querying the
// engine.
func checkExpansionCancelable(v *longhorn.Volume, engine *longhorn.Engine) error {
	if !v.Status.ExpansionRequired {
		return fmt.Errorf("volume expansion is not started")
	}
	if v.Status.IsStandby {
		return fmt.Errorf("canceling expansion for standby volume is not supported")
	}
	// V2 does not support rolling back the size of a failed expansion yet: a
	// replica counted as failed may already have a larger lvol, and the engine
	// enters the error state once all replicas fail. So a v2 expansion cannot
	// be canceled once it starts.
	if !types.IsDataEngineV1(v.Spec.DataEngine) {
		return fmt.Errorf("the expansion has already started")
	}
	// The engine of an encrypted volume reports a backend size that includes
	// the LUKS header while the expansion is pending, so the original volume
	// size cannot be derived from it.
	if v.Spec.Encrypted {
		return fmt.Errorf("canceling expansion of encrypted volume is not supported")
	}
	if v.Status.Robustness != longhorn.VolumeRobustnessHealthy {
		return fmt.Errorf("cannot cancel expansion of volume in robustness %v", v.Status.Robustness)
	}
	// The failed expansion must be for the current request. Otherwise a larger
	// size was requested afterwards and may be propagating to the engine.
	if engine.Spec.VolumeSize != v.Spec.Size {
		return fmt.Errorf("cannot cancel expansion since the engine spec size %v does not match the requested size %v", engine.Spec.VolumeSize, v.Spec.Size)
	}
	if engine.Status.CurrentSize <= 0 || engine.Status.CurrentSize >= v.Spec.Size {
		return fmt.Errorf("cannot cancel expansion since the engine current size is %v", engine.Status.CurrentSize)
	}
	// The engine monitor clears the recorded failure before it retries the
	// expansion. If only some replicas failed, the others have grown and stay
	// RW, even when the frontend expansion then failed and the engine still
	// reports the original size.
	if !strings.HasPrefix(engine.Status.LastExpansionError, allReplicaExpansionFailedError) {
		return fmt.Errorf("only an expansion that failed on every replica can be canceled")
	}
	return nil
}

// checkEngineExpansionFailed checks the live engine state: no retry is in
// progress, the engine has not grown, and every replica is still RW, so the
// failure rolled back every replica. The failure on every replica is checked on
// the engine CR, which the engine monitor clears before it retries.
// The replicas may still be larger than the engine: an earlier expansion can
// grow every replica but fail on the frontend without recording an error. The
// snapshot of that replica expansion is checked, since rolling the volume back
// below the replica size makes a later smaller expansion fail every replica.
func checkEngineExpansionFailed(v *longhorn.Volume, volumeInfo *engineapi.Volume, replicas map[string]*engineapi.Replica, snapshots map[string]*longhorn.SnapshotInfo) error {
	if volumeInfo.IsExpanding {
		return fmt.Errorf("the engine expansion is in progress")
	}
	if volumeInfo.Size <= 0 || volumeInfo.Size >= v.Spec.Size {
		return fmt.Errorf("the engine has already been expanded to %v", volumeInfo.Size)
	}
	if len(replicas) == 0 {
		return fmt.Errorf("the engine has no replicas")
	}
	for url, r := range replicas {
		if r.Mode != longhorn.ReplicaModeRW {
			return fmt.Errorf("replica %v is in mode %v after the failed expansion", url, r.Mode)
		}
	}
	// Only the v1 replica creates a snapshot when it is expanded. This check is
	// best effort: once the expansion snapshot is deleted or purged, its label
	// is lost and replicas larger than the engine are not detected. The
	// cancellation then leaves the volume smaller than the replicas, and a
	// later expansion to a size between them fails on every replica.
	if types.IsDataEngineV1(v.Spec.DataEngine) {
		for name, snapshot := range snapshots {
			value, exists := snapshot.Labels[replicaExpansionSnapshotLabel]
			if !exists {
				continue
			}
			size, err := strconv.ParseInt(value, 10, 64)
			if err != nil {
				return errors.Wrapf(err, "invalid replica expansion size %q of snapshot %v", value, name)
			}
			if size > volumeInfo.Size {
				return fmt.Errorf("the replicas have been expanded to %v by snapshot %v", size, name)
			}
		}
	}
	return nil
}

func (m *VolumeManager) UpdateOfflineRebuilding(volumeName string, offlineRebuildMode longhorn.VolumeOfflineRebuilding) (v *longhorn.Volume, err error) {
	defer func() {
		err = errors.Wrapf(err, "unable to rebuild the offline volume %v", volumeName)
	}()

	v, err = m.ds.GetVolume(volumeName)
	if err != nil {
		return nil, err
	}

	if v.Spec.OfflineRebuilding == offlineRebuildMode {
		return v, nil
	}

	v.Spec.OfflineRebuilding = offlineRebuildMode
	v, err = m.ds.UpdateVolume(v)
	if err != nil {
		return nil, err
	}

	logrus.Infof("Updated volume %v offline rebuilding to %v", volumeName, v.Spec.OfflineRebuilding)
	return v, nil
}

func (m *VolumeManager) TrimFilesystem(name string) (v *longhorn.Volume, err error) {
	defer func() {
		err = errors.Wrapf(err, "unable to trim filesystem for volume %v", name)
	}()

	v, err = m.ds.GetVolume(name)
	if err != nil {
		return nil, err
	}

	// Block mode volume does not support filesystem trim because Longhorn trims volume by fstrim command.
	// The fstrim command applies to the mounted filesystem.
	// If the volume is in block mode, Longhorn is unable to know where the filesystem is and cannot execute the fstrim command.
	pvc, err := m.ds.GetPersistentVolumeClaimRO(v.Status.KubernetesStatus.Namespace, v.Status.KubernetesStatus.PVCName)
	if err != nil {
		if !apierrors.IsNotFound(err) {
			return nil, err
		}
	} else {
		if pvc.Spec.VolumeMode != nil && *pvc.Spec.VolumeMode == corev1.PersistentVolumeBlock {
			return nil, fmt.Errorf("filesystem trim is not supported on PVC %v in namespace %v with Block VolumeMode",
				v.Status.KubernetesStatus.PVCName, v.Status.KubernetesStatus.Namespace)
		}
	}

	if v.Status.State != longhorn.VolumeStateAttached {
		return nil, fmt.Errorf("volume is not attached")
	}
	if v.Status.FrontendDisabled {
		return nil, fmt.Errorf("volume frontend is disabled")
	}

	// Blocks degraded v2 volume from being trimmed to maintain reliable volume
	// head size for failed usable replica candidate selection.
	if types.IsDataEngineV2(v.Spec.DataEngine) {
		if v.Status.Robustness == longhorn.VolumeRobustnessDegraded {
			return nil, fmt.Errorf("volume is degraded")
		}
	}

	if v.Spec.AccessMode == longhorn.AccessModeReadWriteMany {
		return v, m.trimRWXVolumeFilesystem(name, v.Spec.Encrypted)
	}
	return v, m.trimNonRWXVolumeFilesystem(name, v.Spec.Encrypted)
}

func (m *VolumeManager) trimNonRWXVolumeFilesystem(volumeName string, encryptedDevice bool) error {
	return util.TrimFilesystem(volumeName, encryptedDevice)
}

func (m *VolumeManager) trimRWXVolumeFilesystem(volumeName string, encryptedDevice bool) error {
	sm, err := m.ds.GetShareManager(volumeName)
	if err != nil {
		return errors.Wrapf(err, "failed to get share manager for trimming volume %v", volumeName)
	}
	pod, err := m.ds.GetPodRO(sm.Namespace, types.GetShareManagerPodNameFromShareManagerName(sm.Name))
	if err != nil {
		return errors.Wrapf(err, "failed to get share manager pod for trimming volume %v in namespace", volumeName)
	}
	if pod == nil {
		return fmt.Errorf("share manager pod is not found for trimming volume %v in namespace", volumeName)
	}

	if sm.Status.State != longhorn.ShareManagerStateRunning {
		return fmt.Errorf("share manager %v is not running", sm.Name)
	}

	client, err := engineapi.NewShareManagerClient(sm, pod)
	if err != nil {
		return errors.Wrapf(err, "failed to launch gRPC client for share manager before trimming volume %v", volumeName)
	}
	defer func(client io.Closer) {
		if closeErr := client.Close(); closeErr != nil {
			logrus.WithError(closeErr).Warn("Failed to close share manager client")
		}
	}(client)

	return client.FilesystemTrim(encryptedDevice)
}

func (m *VolumeManager) AddVolumeRecurringJob(volumeName string, name string, isGroup bool) (volumeRecurringJob map[string]*longhorn.VolumeRecurringJob, err error) {
	defer func() {
		err = errors.Wrapf(err, "failed to add volume recurring jobs for %v", volumeName)
	}()

	volume, err := m.ds.GetVolume(volumeName)
	if err != nil {
		return nil, err
	}

	key := types.GetRecurringJobLabelKeyByType(name, isGroup)
	volume, err = m.ds.AddRecurringJobLabelToVolume(volume, key)
	if err != nil {
		return nil, err
	}

	volumeRecurringJob, err = m.ListVolumeRecurringJob(volume.Name)
	if err != nil {
		return nil, err
	}
	return volumeRecurringJob, nil
}

func (m *VolumeManager) ListVolumeRecurringJob(volumeName string) (map[string]*longhorn.VolumeRecurringJob, error) {
	var err error
	defer func() {
		err = errors.Wrapf(err, "failed to list volume recurring jobs for %v", volumeName)
	}()

	v, err := m.ds.GetVolume(volumeName)
	if err != nil {
		return nil, err
	}
	return datastore.MarshalLabelToVolumeRecurringJob(v.Labels), nil
}

func (m *VolumeManager) DeleteVolumeRecurringJob(volumeName string, name string, isGroup bool) (v *longhorn.Volume, err error) {
	defer func() {
		err = errors.Wrapf(err, "failed to delete recurring job %v from Volume %v", name, volumeName)
	}()

	volume, err := m.ds.GetVolumeRO(volumeName)
	if err != nil {
		return nil, err
	}

	key := types.GetRecurringJobLabelKeyByType(name, isGroup)
	return m.ds.RemoveRecurringJobLabelFromVolume(volume, key)
}

func (m *VolumeManager) DeleteReplica(volumeName, replicaName string) error {
	if err := m.ds.DeleteReplica(replicaName); err != nil {
		return err
	}
	logrus.Infof("Deleted replica %v of volume %v", replicaName, volumeName)
	return nil
}

func (m *VolumeManager) GetManagerNodeIPMap() (map[string]string, error) {
	podList, err := m.ds.ListManagerPods()
	if err != nil {
		return nil, err
	}

	nodeIPMap := map[string]string{}
	for _, pod := range podList {
		if nodeIPMap[pod.Spec.NodeName] != "" {
			return nil, fmt.Errorf("multiple managers on the node %v", pod.Spec.NodeName)
		}
		nodeIPMap[pod.Spec.NodeName] = pod.Status.PodIP
	}
	return nodeIPMap, nil
}

func (m *VolumeManager) EngineUpgrade(volumeName, image string) (v *longhorn.Volume, err error) {
	defer func() {
		err = errors.Wrapf(err, "cannot upgrade engine for volume %v using image %v", volumeName, image)
	}()

	// Only allow to upgrade to the default engine image if the setting `Automatically upgrade volumes' engine to the default engine image` is enabled
	concurrentAutomaticEngineUpgradePerNodeLimit, err := m.ds.GetSettingAsInt(types.SettingNameConcurrentAutomaticEngineUpgradePerNodeLimit)
	if err != nil {
		return nil, err
	}
	if concurrentAutomaticEngineUpgradePerNodeLimit > 0 {
		defaultEngineImage, err := m.ds.GetSettingValueExisted(types.SettingNameDefaultEngineImage)
		if err != nil {
			return nil, err
		}
		if image != defaultEngineImage {
			return nil, fmt.Errorf("upgrading to %v is not allowed. "+
				"Only allow to upgrade to the default engine image %v because the setting "+
				"`Concurrent Automatic Engine Upgrade Per Node Limit` is greater than 0",
				image, defaultEngineImage)
		}
	}

	v, err = m.ds.GetVolume(volumeName)
	if err != nil {
		return nil, err
	}

	if types.IsDataEngineV2(v.Spec.DataEngine) {
		return nil, fmt.Errorf("cannot upgrade engine for volume %v using image %v because the volume is using data engine v2", volumeName, image)
	}

	if v.Spec.Image == image {
		return nil, fmt.Errorf("upgrading in process for volume %v engine image from %v to %v already",
			v.Name, v.Status.CurrentImage, v.Spec.Image)
	}

	if v.Spec.Image != v.Status.CurrentImage && image != v.Status.CurrentImage {
		return nil, fmt.Errorf("upgrading in process for volume %v engine image from %v to %v, cannot upgrade to another engine image",
			v.Name, v.Status.CurrentImage, v.Spec.Image)
	}

	if isReady, err := m.ds.CheckImageReadyOnAllVolumeReplicas(image, v.Name, v.Status.CurrentNodeID, v.Spec.DataEngine); !isReady {
		if err != nil {
			return nil, fmt.Errorf("cannot upgrade engine image for volume %v from image %v to image %v: %v", v.Name, v.Spec.Image, image, err)
		}
		return nil, fmt.Errorf("cannot upgrade engine image for volume %v from image %v to image %v because the engine image %v is not deployed on the replicas' nodes or the node that the volume is attached to", v.Name, v.Spec.Image, image, image)
	}

	if isReady, err := m.ds.CheckImageReadyOnAllVolumeReplicas(v.Status.CurrentImage, v.Name, v.Status.CurrentNodeID, v.Spec.DataEngine); !isReady {
		if err != nil {
			return nil, fmt.Errorf("cannot upgrade engine image for volume %v from image %v to image %v: %v", v.Name, v.Spec.Image, image, err)
		}
		return nil, fmt.Errorf("cannot upgrade engine image for volume %v from image %v to image %v because the volume's current engine image %v is not deployed on the replicas' nodes or the node that the volume is attached to", v.Name, v.Spec.Image, image, v.Status.CurrentImage)
	}

	if util.IsVolumeMigrating(v) {
		return nil, fmt.Errorf("cannot upgrade during migration")
	}

	// Note: Rebuild is not supported for old DR volumes and the handling of a degraded DR volume live upgrade will get stuck.
	//  Hence if you modify this part, the live upgrade should be prevented in API level for all old DR volumes.
	if v.Status.State == longhorn.VolumeStateAttached && v.Status.Robustness != longhorn.VolumeRobustnessHealthy {
		return nil, fmt.Errorf("cannot do live upgrade for a unhealthy volume %v", v.Name)
	}

	if v.Status.State == longhorn.VolumeStateAttached && v.Spec.DataLocality == longhorn.DataLocalityStrictLocal {
		return nil, fmt.Errorf("cannot do live upgrade for an attached strict-local volume %v", v.Name)
	}

	oldImage := v.Spec.Image
	v.Spec.Image = image

	v, err = m.ds.UpdateVolume(v)
	if err != nil {
		return nil, err
	}
	if image != v.Status.CurrentImage {
		logrus.Infof("Upgrading volume %v engine image from %v to %v", v.Name, oldImage, v.Spec.Image)
	} else {
		logrus.Infof("Rolling back volume %v engine image to %v", v.Name, v.Status.CurrentImage)
	}

	return v, nil
}

func (m *VolumeManager) UpdateReplicaCount(name string, count int) (v *longhorn.Volume, err error) {
	defer func() {
		err = errors.Wrapf(err, "unable to update replica count for volume %v", name)
	}()

	v, err = m.ds.GetVolume(name)
	if err != nil {
		return nil, err
	}

	if v.Spec.NodeID == "" || v.Status.State != longhorn.VolumeStateAttached {
		return nil, fmt.Errorf("invalid volume state to update replica count%v", v.Status.State)
	}
	// A V2 image does not drive an upgrade, see controller.syncV2VolumeImage.
	if types.IsDataEngineV1(v.Spec.DataEngine) && v.Spec.Image != v.Status.CurrentImage {
		return nil, fmt.Errorf("upgrading in process, cannot update replica count")
	}
	if v.Spec.MigrationNodeID != "" {
		return nil, fmt.Errorf("migration in process, cannot update replica count")
	}

	oldCount := v.Spec.NumberOfReplicas
	v.Spec.NumberOfReplicas = count

	v, err = m.ds.UpdateVolume(v)
	if err != nil {
		return nil, err
	}
	logrus.Infof("Updated volume %v replica count from %v to %v", v.Name, oldCount, v.Spec.NumberOfReplicas)
	return v, nil
}

func (m *VolumeManager) UpdateSnapshotDataIntegrity(name string, value string) (v *longhorn.Volume, err error) {
	defer func() {
		err = errors.Wrapf(err, "unable to update snapshot data integrity for volume %v", name)
	}()

	v, err = m.ds.GetVolume(name)
	if err != nil {
		return nil, err
	}

	oldValue := v.Spec.SnapshotDataIntegrity
	v.Spec.SnapshotDataIntegrity = longhorn.SnapshotDataIntegrity(value)

	v, err = m.ds.UpdateVolume(v)
	if err != nil {
		return nil, err
	}
	logrus.Infof("Updated volume %v snapshot data integrity from %v to %v", v.Name, oldValue, v.Spec.SnapshotDataIntegrity)
	return v, nil
}

func (m *VolumeManager) UpdateBackupCompressionMethod(name string, value string) (v *longhorn.Volume, err error) {
	defer func() {
		err = errors.Wrapf(err, "unable to update backup compression method for volume %v", name)
	}()

	v, err = m.ds.GetVolume(name)
	if err != nil {
		return nil, err
	}

	if v.Spec.BackupCompressionMethod == longhorn.BackupCompressionMethod(value) {
		logrus.Debugf("Volume %v already has backup compression method set to %v", v.Name, value)
		return v, nil
	}

	oldValue := v.Spec.BackupCompressionMethod
	v.Spec.BackupCompressionMethod = longhorn.BackupCompressionMethod(value)

	v, err = m.ds.UpdateVolume(v)
	if err != nil {
		return nil, err
	}
	logrus.Infof("Updated volume %v backup compression method from %v to %v", v.Name, oldValue, v.Spec.BackupCompressionMethod)
	return v, nil
}

func (m *VolumeManager) UpdateReplicaAutoBalance(name string, inputSpec longhorn.ReplicaAutoBalance) (v *longhorn.Volume, err error) {
	defer func() {
		err = errors.Wrapf(err, "unable to update replica auto-balance for volume %v", name)
	}()

	v, err = m.ds.GetVolume(name)
	if err != nil {
		return nil, err
	}

	if v.Spec.ReplicaAutoBalance == inputSpec {
		logrus.Debugf("Volume %v already has replica auto-balance set to %v", v.Name, inputSpec)
		return v, nil
	}

	oldSpec := v.Spec.ReplicaAutoBalance
	v.Spec.ReplicaAutoBalance = inputSpec
	v, err = m.ds.UpdateVolume(v)
	if err != nil {
		return nil, err
	}

	logrus.Infof("Updated volume %v replica auto-balance spec from %v to %v", v.Name, oldSpec, v.Spec.ReplicaAutoBalance)
	return v, nil
}

func (m *VolumeManager) UpdateRebuildConcurrentSyncLimit(name string, value int) (v *longhorn.Volume, err error) {
	defer func() {
		err = errors.Wrapf(err, "unable to update rebuild concurrent sync limit for volume %v", name)
	}()

	v, err = m.ds.GetVolume(name)
	if err != nil {
		return nil, err
	}

	if v.Spec.RebuildConcurrentSyncLimit == value {
		logrus.Debugf("Volume %v already has rebuild concurrent sync limit set to %v", v.Name, value)
		return v, nil
	}

	oldSpec := v.Spec.RebuildConcurrentSyncLimit
	v.Spec.RebuildConcurrentSyncLimit = value
	v, err = m.ds.UpdateVolume(v)
	if err != nil {
		return nil, err
	}

	logrus.Infof("Updated volume %v rebuild concurrent sync limit spec from %v to %v", v.Name, oldSpec, v.Spec.RebuildConcurrentSyncLimit)
	return v, nil
}

func (m *VolumeManager) UpdateDataLocality(name string, dataLocality longhorn.DataLocality) (v *longhorn.Volume, err error) {
	defer func() {
		err = errors.Wrapf(err, "unable to update data locality for volume %v", name)
	}()

	v, err = m.ds.GetVolume(name)
	if err != nil {
		return nil, err
	}

	if v.Spec.DataLocality == dataLocality {
		logrus.Debugf("Volume %v already has data locality %v", v.Name, dataLocality)
		return v, nil
	}

	oldDataLocality := v.Spec.DataLocality
	v.Spec.DataLocality = dataLocality
	v, err = m.ds.UpdateVolume(v)
	if err != nil {
		return nil, err
	}

	logrus.Infof("Updated volume %v data locality from %v to %v", v.Name, oldDataLocality, v.Spec.DataLocality)
	return v, nil
}

func (m *VolumeManager) UpdateAccessMode(name string, accessMode longhorn.AccessMode) (v *longhorn.Volume, err error) {
	defer func() {
		err = errors.Wrapf(err, "unable to update access mode for volume %v", name)
	}()

	v, err = m.ds.GetVolume(name)
	if err != nil {
		return nil, err
	}

	if v.Spec.AccessMode == accessMode {
		logrus.Debugf("Volume %v already has access mode %v", v.Name, accessMode)
		return v, nil
	}

	if v.Spec.NodeID != "" || v.Status.State != longhorn.VolumeStateDetached {
		return nil, fmt.Errorf("can only update volume access mode while volume is detached")
	}

	oldAccessMode := v.Spec.AccessMode
	v.Spec.AccessMode = accessMode
	v, err = m.ds.UpdateVolume(v)
	if err != nil {
		return nil, err
	}

	logrus.Infof("Updated volume %v access mode from %v to %v", v.Name, oldAccessMode, accessMode)
	return v, nil
}

func (m *VolumeManager) UpdateUnmapMarkSnapChainRemoved(name string, unmapMarkSnapChainRemoved longhorn.UnmapMarkSnapChainRemoved) (v *longhorn.Volume, err error) {
	defer func() {
		err = errors.Wrapf(err, "unable to update field UnmapMarkSnapChainRemoved for volume %v", name)
	}()

	v, err = m.ds.GetVolume(name)
	if err != nil {
		return nil, err
	}

	if v.Spec.UnmapMarkSnapChainRemoved == unmapMarkSnapChainRemoved {
		logrus.Debugf("Volume %v already set field UnmapMarkSnapChainRemoved to %v", v.Name, unmapMarkSnapChainRemoved)
		return v, nil
	}

	oldUnmapMarkSnapChainRemoved := v.Spec.UnmapMarkSnapChainRemoved
	v.Spec.UnmapMarkSnapChainRemoved = unmapMarkSnapChainRemoved
	v, err = m.ds.UpdateVolume(v)
	if err != nil {
		return nil, err
	}

	logrus.Infof("Updated volume %v field UnmapMarkSnapChainRemoved from %v to %v", v.Name, oldUnmapMarkSnapChainRemoved, unmapMarkSnapChainRemoved)
	return v, nil
}

func (m *VolumeManager) UpdateReplicaSoftAntiAffinity(name string, replicaSoftAntiAffinity longhorn.ReplicaSoftAntiAffinity) (v *longhorn.Volume, err error) {
	defer func() {
		err = errors.Wrapf(err, "unable to update field ReplicaSoftAntiAffinity for volume %v", name)
	}()

	v, err = m.ds.GetVolume(name)
	if err != nil {
		return nil, err
	}

	if v.Spec.ReplicaSoftAntiAffinity == replicaSoftAntiAffinity {
		logrus.Debugf("Volume %v already set field ReplicaSoftAntiAffinity to %v", v.Name, replicaSoftAntiAffinity)
		return v, nil
	}

	oldReplicaSoftAntiAffinity := v.Spec.ReplicaSoftAntiAffinity
	v.Spec.ReplicaSoftAntiAffinity = replicaSoftAntiAffinity
	v, err = m.ds.UpdateVolume(v)
	if err != nil {
		return nil, err
	}

	logrus.Infof("Updated volume %v field ReplicaSoftAntiAffinity from %v to %v", v.Name, oldReplicaSoftAntiAffinity, replicaSoftAntiAffinity)
	return v, nil
}

func (m *VolumeManager) UpdateReplicaZoneSoftAntiAffinity(name string, replicaZoneSoftAntiAffinity longhorn.ReplicaZoneSoftAntiAffinity) (v *longhorn.Volume, err error) {
	defer func() {
		err = errors.Wrapf(err, "unable to update field ReplicaZoneSoftAntiAffinity for volume %v", name)
	}()

	v, err = m.ds.GetVolume(name)
	if err != nil {
		return nil, err
	}

	if v.Spec.ReplicaZoneSoftAntiAffinity == replicaZoneSoftAntiAffinity {
		logrus.Debugf("Volume %v already set field ReplicaZoneSoftAntiAffinity to %v", v.Name, replicaZoneSoftAntiAffinity)
		return v, nil
	}

	oldReplicaZoneSoftAntiAffinity := v.Spec.ReplicaZoneSoftAntiAffinity
	v.Spec.ReplicaZoneSoftAntiAffinity = replicaZoneSoftAntiAffinity
	v, err = m.ds.UpdateVolume(v)
	if err != nil {
		return nil, err
	}

	logrus.Infof("Updated volume %v field ReplicaZoneSoftAntiAffinity from %v to %v", v.Name, oldReplicaZoneSoftAntiAffinity, replicaZoneSoftAntiAffinity)
	return v, nil
}

func (m *VolumeManager) UpdateReplicaDiskSoftAntiAffinity(name string, replicaDiskSoftAntiAffinity longhorn.ReplicaDiskSoftAntiAffinity) (v *longhorn.Volume, err error) {
	defer func() {
		err = errors.Wrapf(err, "unable to update field ReplicaDiskSoftAntiAffinity for volume %v", name)
	}()

	v, err = m.ds.GetVolume(name)
	if err != nil {
		return nil, err
	}

	if v.Spec.ReplicaDiskSoftAntiAffinity == replicaDiskSoftAntiAffinity {
		logrus.Debugf("Volume %v already set field ReplicaDiskSoftAntiAffinity to %v", v.Name, replicaDiskSoftAntiAffinity)
		return v, nil
	}

	oldReplicaDiskSoftAntiAffinity := v.Spec.ReplicaDiskSoftAntiAffinity
	v.Spec.ReplicaDiskSoftAntiAffinity = replicaDiskSoftAntiAffinity
	v, err = m.ds.UpdateVolume(v)
	if err != nil {
		return nil, err
	}

	logrus.Infof("Updated volume %v field ReplicaDiskSoftAntiAffinity from %v to %v", v.Name, oldReplicaDiskSoftAntiAffinity, replicaDiskSoftAntiAffinity)
	return v, nil
}

func (m *VolumeManager) verifyDataSourceForVolumeCreation(dataSource longhorn.VolumeDataSource, requestSize int64, fromBackup string) (err error) {
	defer func() {
		err = errors.Wrapf(err, "failed to verify data source")
	}()

	if !types.IsValidVolumeDataSource(dataSource) {
		return fmt.Errorf("invalid value for data source: %v", dataSource)
	}

	if types.IsDataFromVolume(dataSource) {
		srcVolName := types.GetVolumeName(dataSource)
		srcVol, err := m.ds.GetVolume(srcVolName)
		if err != nil {
			return err
		}
		// A volume restored from a backup takes its size from that backup, which the
		// volume mutator applies after this point, so there is no size to compare here
		// yet. The source is only a lower bound for such a volume anyway, since a
		// linked clone may have been expanded before it was backed up; the size is
		// checked against the backup in the volume webhook instead.
		if fromBackup == "" && requestSize != srcVol.Spec.Size {
			return fmt.Errorf("size of target volume (%v bytes) is different than size of source volume (%v bytes)", requestSize, srcVol.Spec.Size)
		}

		if snapName := types.GetSnapshotName(dataSource); snapName != "" {
			snapshotCR, err := m.GetSnapshotCR(snapName)
			if err != nil {
				return err
			}
			if !snapshotCR.Status.ReadyToUse {
				return fmt.Errorf("snapshot %v is not ready to use", snapshotCR.Name)
			}
		}
	}
	return nil
}

func (m *VolumeManager) UpdateSnapshotMaxCount(name string, snapshotMaxCount int) (v *longhorn.Volume, err error) {
	defer func() {
		err = errors.Wrapf(err, "unable to update field SnapshotMaxCount for volume %s", name)
	}()

	v, err = m.ds.GetVolume(name)
	if err != nil {
		return nil, err
	}

	if v.Spec.SnapshotMaxCount == snapshotMaxCount {
		logrus.Debugf("Volume %s already set field SnapshotMaxCount to %d", v.Name, snapshotMaxCount)
		return v, nil
	}

	oldSnapshotMaxCount := v.Spec.SnapshotMaxCount
	v.Spec.SnapshotMaxCount = snapshotMaxCount
	v, err = m.ds.UpdateVolume(v)
	if err != nil {
		return nil, err
	}

	logrus.Infof("Updated volume %s field SnapshotMaxCount from %d to %d", v.Name, oldSnapshotMaxCount, snapshotMaxCount)
	return v, nil
}

func (m *VolumeManager) UpdateSnapshotMaxSize(name string, snapshotMaxSize int64) (v *longhorn.Volume, err error) {
	defer func() {
		err = errors.Wrapf(err, "unable to update field SnapshotMaxSize for volume %s", name)
	}()

	v, err = m.ds.GetVolume(name)
	if err != nil {
		return nil, err
	}

	if v.Spec.SnapshotMaxSize == snapshotMaxSize {
		logrus.Debugf("Volume %s already set field SnapshotMaxSize to %d", v.Name, snapshotMaxSize)
		return v, nil
	}

	oldSnapshotMaxSize := v.Spec.SnapshotMaxSize
	v.Spec.SnapshotMaxSize = snapshotMaxSize
	v, err = m.ds.UpdateVolume(v)
	if err != nil {
		return nil, err
	}

	logrus.Infof("Updated volume %s field SnapshotMaxSize from %d to %d", v.Name, oldSnapshotMaxSize, snapshotMaxSize)
	return v, nil
}

func (m *VolumeManager) UpdateReplicaRebuildingBandwidthLimit(name string, replicaRebuildingBandwidthLimit int64) (v *longhorn.Volume, err error) {
	defer func() {
		err = errors.Wrapf(err, "unable to update field ReplicaRebuildingBandwidthLimit for volume %s", name)
	}()

	v, err = m.ds.GetVolume(name)
	if err != nil {
		return nil, err
	}

	if v.Spec.ReplicaRebuildingBandwidthLimit == replicaRebuildingBandwidthLimit {
		logrus.Debugf("Volume %s already set field ReplicaRebuildingBandwidthLimit to %d", v.Name, replicaRebuildingBandwidthLimit)
		return v, nil
	}

	oldReplicaRebuildingBandwidthLimit := v.Spec.ReplicaRebuildingBandwidthLimit
	v.Spec.ReplicaRebuildingBandwidthLimit = replicaRebuildingBandwidthLimit
	v, err = m.ds.UpdateVolume(v)
	if err != nil {
		return nil, err
	}

	logrus.Infof("Updated volume %s field ReplicaRebuildingBandwidthLimit from %d to %d", v.Name, oldReplicaRebuildingBandwidthLimit, replicaRebuildingBandwidthLimit)
	return v, nil
}

func (m *VolumeManager) UpdateUpdateUblkQueueDepth(name string, ublkQueueDepth int) (v *longhorn.Volume, err error) {
	defer func() {
		err = errors.Wrapf(err, "unable to update field UblkQueueDepth for volume %s", name)
	}()

	v, err = m.ds.GetVolume(name)
	if err != nil {
		return nil, err
	}

	if v.Spec.UblkQueueDepth == ublkQueueDepth {
		logrus.Debugf("Volume %s already set field UblkQueueDepth to %d", v.Name, ublkQueueDepth)
		return v, nil
	}

	oldUblkQueueDepth := v.Spec.UblkQueueDepth
	v.Spec.UblkQueueDepth = ublkQueueDepth
	v, err = m.ds.UpdateVolume(v)
	if err != nil {
		return nil, err
	}

	logrus.Infof("Updated volume %s field UblkQueueDepth from %d to %d", v.Name, oldUblkQueueDepth, ublkQueueDepth)
	return v, nil
}

func (m *VolumeManager) UpdateUpdateUblkNumberOfQueue(name string, ublkNumberOfQueue int) (v *longhorn.Volume, err error) {
	defer func() {
		err = errors.Wrapf(err, "unable to update field UblkNumberOfQueue for volume %s", name)
	}()

	v, err = m.ds.GetVolume(name)
	if err != nil {
		return nil, err
	}

	if v.Spec.UblkNumberOfQueue == ublkNumberOfQueue {
		logrus.Debugf("Volume %s already set field UblkNumberOfQueue to %d", v.Name, ublkNumberOfQueue)
		return v, nil
	}

	oldUblkNumberOfQueue := v.Spec.UblkNumberOfQueue
	v.Spec.UblkNumberOfQueue = ublkNumberOfQueue
	v, err = m.ds.UpdateVolume(v)
	if err != nil {
		return nil, err
	}

	logrus.Infof("Updated volume %s field UblkNumberOfQueue from %d to %d", v.Name, oldUblkNumberOfQueue, ublkNumberOfQueue)
	return v, nil
}

func (m *VolumeManager) restoreBackingImage(backupTargetName, biName, secret, secretNamespace, dataEngine string) error {
	if secret != "" || secretNamespace != "" {
		_, err := m.ds.GetSecretRO(secretNamespace, secret)
		if err != nil {
			return errors.Wrapf(err, "failed to get secret %v in namespace %v for the backing image %v", secret, secretNamespace, biName)
		}
	}

	if dataEngine == "" {
		dataEngine = string(longhorn.DataEngineTypeV1)
	}

	if longhorn.DataEngineType(dataEngine) != longhorn.DataEngineTypeV1 && longhorn.DataEngineType(dataEngine) != longhorn.DataEngineTypeV2 {
		return fmt.Errorf("invalid data engine type %v", dataEngine)
	}

	if biName == "" {
		return nil
	}
	bi, err := m.ds.GetBackingImageRO(biName)
	if err != nil {
		if !apierrors.IsNotFound(err) {
			return errors.Wrapf(err, "failed to get backing image %v", biName)
		}
	}
	// backing image already exists
	if bi != nil {
		if bi.Spec.DataEngine != longhorn.DataEngineType(dataEngine) {
			return fmt.Errorf("backing image %v already exists with different data engine type %v", biName, bi.Spec.DataEngine)
		}
		return nil
	}

	// try to find the backup backing image
	bbi, err := m.ds.GetBackupBackingImagesWithBackupTargetNameRO(backupTargetName, biName)
	if err != nil {
		return errors.Wrapf(err, "failed to get backup backing image %v", biName)
	}

	// restore by creating backing image with type restore
	concurrentLimit, err := m.ds.GetSettingAsInt(types.SettingNameBackupConcurrentLimit)
	if err != nil {
		return errors.Wrapf(err, "failed to get %v value", types.SettingNameBackupConcurrentLimit)
	}

	restoreBi := &longhorn.BackingImage{
		ObjectMeta: metav1.ObjectMeta{
			Name: biName,
		},
		Spec: longhorn.BackingImageSpec{
			DataEngine: longhorn.DataEngineType(dataEngine),
			Checksum:   bbi.Status.Checksum,
			SourceType: longhorn.BackingImageDataSourceTypeRestore,
			SourceParameters: map[string]string{
				longhorn.DataSourceTypeRestoreParameterBackupTargetName: backupTargetName,
				longhorn.DataSourceTypeRestoreParameterBackupURL:        bbi.Status.URL,
				longhorn.DataSourceTypeRestoreParameterConcurrentLimit:  strconv.FormatInt(concurrentLimit, 10),
			},
			Secret:          secret,
			SecretNamespace: secretNamespace,
		},
	}
	if _, err = m.ds.CreateBackingImage(restoreBi); err != nil && !apierrors.IsAlreadyExists(err) {
		return errors.Wrapf(err, "failed to create backing image %v", biName)
	}

	return nil
}

func (m *VolumeManager) UpdateFreezeFilesystemForSnapshot(name string,
	freezeFilesystemForSnapshot longhorn.FreezeFilesystemForSnapshot) (v *longhorn.Volume, err error) {
	defer func() {
		err = errors.Wrapf(err, "unable to update field FreezeFilesystemForSnapshot for volume %v", name)
	}()

	v, err = m.ds.GetVolume(name)
	if err != nil {
		return nil, err
	}

	if v.Spec.FreezeFilesystemForSnapshot == freezeFilesystemForSnapshot {
		logrus.Debugf("Volume %v already set field FreezeFilesystemForSnapshot to %v", v.Name, freezeFilesystemForSnapshot)
		return v, nil
	}

	oldFreezeFilesystemForSnapshot := v.Spec.FreezeFilesystemForSnapshot
	v.Spec.FreezeFilesystemForSnapshot = freezeFilesystemForSnapshot
	v, err = m.ds.UpdateVolume(v)
	if err != nil {
		return nil, err
	}

	logrus.Infof("Updated volume %v field FreezeFilesystemForSnapshot from %v to %v", v.Name,
		oldFreezeFilesystemForSnapshot, freezeFilesystemForSnapshot)
	return v, nil
}

func (m *VolumeManager) UpdateVolumeBackupTarget(name string, backupTargetName string) (v *longhorn.Volume, err error) {
	defer func() {
		err = errors.Wrapf(err, "unable to update field BackupTargetName for volume %v", name)
	}()

	v, err = m.ds.GetVolume(name)
	if err != nil {
		return nil, err
	}

	if v.Spec.BackupTargetName == backupTargetName {
		logrus.Debugf("Volume %v already set field BackupTargetName to %v", v.Name, backupTargetName)
		return v, nil
	}

	oldBackupTargetName := v.Spec.BackupTargetName
	v.Spec.BackupTargetName = backupTargetName
	v, err = m.ds.UpdateVolume(v)
	if err != nil {
		return nil, err
	}

	logrus.Infof("Updated volume %v field BackupTargetName from %v to %v", v.Name, oldBackupTargetName, backupTargetName)
	return v, nil
}
