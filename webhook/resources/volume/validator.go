package volume

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"

	admissionregv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"

	"github.com/longhorn/backupstore"

	lhtypes "github.com/longhorn/go-common-libs/types"
	spdktypes "github.com/longhorn/go-spdk-helper/pkg/spdk/types"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/engineapi"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"
	"github.com/longhorn/longhorn-manager/webhook/admission"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	wcommon "github.com/longhorn/longhorn-manager/webhook/common"
	werror "github.com/longhorn/longhorn-manager/webhook/error"
)

type volumeValidator struct {
	admission.DefaultValidator
	ds            *datastore.DataStore
	currentNodeID string
}

func NewValidator(ds *datastore.DataStore, currentNodeID string) admission.Validator {
	return &volumeValidator{ds: ds, currentNodeID: currentNodeID}
}

func (v *volumeValidator) Resource() admission.Resource {
	return admission.Resource{
		Name:       "volumes",
		Scope:      admissionregv1.NamespacedScope,
		APIGroup:   longhorn.SchemeGroupVersion.Group,
		APIVersion: longhorn.SchemeGroupVersion.Version,
		ObjectType: &longhorn.Volume{},
		OperationTypes: []admissionregv1.OperationType{
			admissionregv1.Create,
			admissionregv1.Update,
			admissionregv1.Delete,
		},
	}
}

func (v *volumeValidator) Create(request *admission.Request, newObj runtime.Object) error {
	volume, ok := newObj.(*longhorn.Volume)
	if !ok {
		return werror.NewInvalidError(fmt.Sprintf("%v is not a *longhorn.Volume", newObj), "")
	}
	if err := validateLocalVolume(volume); err != nil {
		return err
	}
	if err := v.validateProvisioningMode(volume); err != nil {
		return err
	}

	if !util.ValidateName(volume.Name) {
		return werror.NewInvalidError(fmt.Sprintf("invalid name %v", volume.Name), "")
	}

	if err := types.ValidateDataLocality(volume.Spec.DataLocality); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.dataLocality")
	}

	if err := types.ValidateAccessMode(volume.Spec.AccessMode); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.accessMode")
	}

	if err := validateReplicaCount(volume.Spec.CloneMode, volume.Spec.DataLocality, volume.Spec.NumberOfReplicas); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.numberOfReplicas")
	}

	if err := validateUblkQueueDepth(volume.Spec.UblkQueueDepth); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.ublkQueueDepth")
	}

	if err := validateNvmeTcpNrIoQueues(volume.Spec.NvmeTcpNrIoQueues, volume.Spec.DataEngine); err != nil {
		return werror.NewInvalidError(err.Error(), "")
	}
	if err := validateUblkNumberOfQueue(volume.Spec.UblkNumberOfQueue); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.ublkNumberOfQueue")
	}

	if err := types.ValidateDataLocalityAndReplicaCount(volume.Spec.DataLocality, volume.Spec.NumberOfReplicas); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.dataLocality and spec.numberOfReplicas")
	}

	if err := validateVolumeAntiAffinity(volume); err != nil {
		return err
	}

	if err := types.ValidateDataLocalityAndAccessMode(volume.Spec.DataLocality, volume.Spec.Migratable, volume.Spec.AccessMode); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.dataLocality and spec.migratable and spec.accessMode")
	}

	if err := types.ValidateReplicaAutoBalance(volume.Spec.ReplicaAutoBalance); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.replicaAutoBalance")
	}

	if err := types.ValidateUnmapMarkSnapChainRemoved(volume.Spec.DataEngine, volume.Spec.UnmapMarkSnapChainRemoved); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.unmapMarkSnapChainRemoved")
	}

	if err := types.ValidateReplicaSoftAntiAffinity(volume.Spec.ReplicaSoftAntiAffinity); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.replicaSoftAntiAffinity")
	}

	if err := types.ValidateReplicaZoneSoftAntiAffinity(volume.Spec.ReplicaZoneSoftAntiAffinity); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.replicaZoneSoftAntiAffinity")
	}

	if err := validateTopologyZonePin(volume); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.replicaZoneSoftAntiAffinity")
	}

	if err := types.ValidateReplicaDiskSoftAntiAffinity(volume.Spec.ReplicaDiskSoftAntiAffinity); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.replicaDiskSoftAntiAffinity")
	}

	if err := types.ValidateOfflineRebuild(volume.Spec.OfflineRebuilding); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.offlineRebuilding")
	}

	if err := types.ValidateBackupBlockSize(volume.Spec.Size, volume.Spec.BackupBlockSize); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.backupBlockSize")
	}

	if err := types.ValidateReplicaRebuildingBandwidthLimit(volume.Spec.DataEngine, volume.Spec.ReplicaRebuildingBandwidthLimit); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.replicaRebuildingBandwidthLimit")
	}

	if volume.Spec.BackingImage != "" {
		backingImage, err := v.ds.GetBackingImage(volume.Spec.BackingImage)
		if err != nil {
			return werror.NewInvalidError(err.Error(), "")
		}
		if backingImage != nil {
			if backingImage.Spec.DataEngine != volume.Spec.DataEngine {
				return werror.NewInvalidError("volume should have the same data engine as the backing image", "")
			}
		}
		// For qcow2 files, VirtualSize may be larger than the physical image size on disk.
		// For raw files, `qemu-img info` will report VirtualSize as being the same as the physical file size.
		// Volume size should not be smaller than the backing image size.
		if volume.Spec.Size < backingImage.Status.VirtualSize {
			return werror.NewInvalidError("volume size should be larger than the backing image size", "")
		}
	}

	if volume.Spec.Image == "" {
		return werror.NewInvalidError("BUG: Invalid empty Setting.EngineImage", "")
	}

	if volume.Spec.DataSource == "" && volume.Spec.CloneMode != longhorn.CloneModeNone {
		return werror.NewInvalidError("BUG: CloneMode is non-empty while DataSource is empty", ".spec.cloneMode")
	}
	if types.IsDataEngineV1(volume.Spec.DataEngine) && volume.Spec.CloneMode == longhorn.CloneModeLinkedClone {
		return werror.NewInvalidError(fmt.Sprintf("BUG: v1 data engine does not support clone mode %v", longhorn.CloneModeLinkedClone), ".spec.cloneMode")
	}
	if volume.Spec.CloneMode == longhorn.CloneModeLinkedClone {
		if err := v.validateLinkedCloneInstanceManagerVersion(volume); err != nil {
			return err
		}
		if err := v.validateLinkedCloneSize(volume); err != nil {
			return err
		}
	}

	if err := verifyVolumeDataSource(v.ds, volume); err != nil {
		return err
	}

	if err := v.validateRestoreEncryption(volume); err != nil {
		return err
	}

	if !volume.Spec.Standby {
		if types.IsDataEngineV1(volume.Spec.DataEngine) &&
			volume.Spec.Frontend != longhorn.VolumeFrontendBlockDev &&
			volume.Spec.Frontend != longhorn.VolumeFrontendISCSI {
			return werror.NewInvalidError(fmt.Sprintf("invalid volume frontend specified: %v for data engine %v ", volume.Spec.Frontend, volume.Spec.DataEngine), "")
		}
		if types.IsDataEngineV2(volume.Spec.DataEngine) &&
			volume.Spec.Frontend != longhorn.VolumeFrontendBlockDev &&
			volume.Spec.Frontend != longhorn.VolumeFrontendNvmf &&
			volume.Spec.Frontend != longhorn.VolumeFrontendUblk {
			return werror.NewInvalidError(fmt.Sprintf("invalid volume frontend specified: %v for data engine %v ", volume.Spec.Frontend, volume.Spec.DataEngine), "")
		}
	}

	if volume.Spec.Migratable && volume.Spec.AccessMode != longhorn.AccessModeReadWriteMany {
		return werror.NewInvalidError("migratable volumes are only supported in ReadWriteMany (rwx) access mode", "")
	}

	if err := validateEndpointNetwork(volume); err != nil {
		return err
	}

	// Check engine version before disable revision counter
	if volume.Spec.RevisionCounterDisabled {
		if ok, err := v.canDisableRevisionCounter(volume.Spec.Image, volume.Spec.DataEngine); !ok {
			err := errors.Wrapf(err, "can not create volume with current engine image that doesn't support disable revision counter")
			return werror.NewInvalidError(err.Error(), "")
		}
	}

	if err := validateDataLayout(volume.Spec.DataEngine, volume.Spec.DataLayout); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.dataLayout")
	}

	if err := validateShardedConstraints(volume); err != nil {
		return err
	}

	if err := checkECCreationSizeCap(volume, volume.Spec.Size); err != nil {
		return err
	}

	if err := datastore.CheckVolume(volume); err != nil {
		return werror.NewInvalidError(err.Error(), "")
	}

	err := wcommon.ValidateRequiredDataEngineEnabled(v.ds, volume.Spec.DataEngine)
	if err != nil {
		return err
	}

	if err := validateSnapshotMaxCount(volume.Spec.SnapshotMaxCount); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.snapshotMaxCount")
	}

	if err := validateSnapshotMaxSize(volume.Spec.Size, volume.Spec.SnapshotMaxSize); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.snapshotMaxSize")
	}

	if err := v.ds.CheckDataEngineImageCompatiblityByImage(volume.Spec.Image, volume.Spec.DataEngine); err != nil {
		return werror.NewInvalidError(err.Error(), "volume.spec.image")
	}

	if err := v.validateBackupTarget("", volume.Spec.BackupTargetName); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.backupTargetName")
	}

	return nil
}

func (v *volumeValidator) Update(request *admission.Request, oldObj runtime.Object, newObj runtime.Object) error {
	oldVolume, ok := oldObj.(*longhorn.Volume)
	if !ok {
		return werror.NewInvalidError(fmt.Sprintf("oldObj %v is not a longhorn.Volume", oldObj), "")
	}
	newVolume, ok := newObj.(*longhorn.Volume)
	if !ok {
		return werror.NewInvalidError(fmt.Sprintf("newObj %v is not a longhorn.Volume", newObj), "")
	}

	if err := validateLocalVolume(newVolume); err != nil {
		return err
	}
	if err := v.validateProvisioningMode(newVolume); err != nil {
		return err
	}
	// The mode is informational and unstamped for the other engines, so it is
	// only pinned for local volumes, whose replicas allocate by it.
	if types.IsDataEngineLocal(newVolume.Spec.DataEngine) &&
		oldVolume.Spec.ProvisioningMode != "" && newVolume.Spec.ProvisioningMode != oldVolume.Spec.ProvisioningMode {
		return werror.NewInvalidError("provisioning mode is immutable", "spec.provisioningMode")
	}

	if err := v.validateExpansionSize(oldVolume, newVolume); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.size")
	}

	if err := validateDataLocalityUpdate(oldVolume, newVolume); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.dataLocality")
	}

	if err := validateReplicaCount(newVolume.Spec.CloneMode, newVolume.Spec.DataLocality, newVolume.Spec.NumberOfReplicas); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.numberOfReplicas")
	}

	if err := validateVolumeAntiAffinity(newVolume); err != nil {
		return err
	}

	// spec.numberOfReplicas and spec.dataLocality stay mutable after create, so
	// re-check the EC (sharded) constraints here to keep an update from breaking
	// the invariants Create established.
	if err := validateShardedConstraints(newVolume); err != nil {
		return err
	}

	// The access mode can still be changed after the volume is created, so check
	// again that a volume with an endpoint network is still a regular RWX volume.
	if err := validateEndpointNetworkVolumeType(newVolume); err != nil {
		return err
	}

	if err := validateUblkQueueDepth(newVolume.Spec.UblkQueueDepth); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.ublkQueueDepth")
	}

	if err := validateNvmeTcpNrIoQueues(newVolume.Spec.NvmeTcpNrIoQueues, newVolume.Spec.DataEngine); err != nil {
		return werror.NewInvalidError(err.Error(), "")
	}
	if err := validateUblkNumberOfQueue(newVolume.Spec.UblkNumberOfQueue); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.ublkNumberOfQueue")
	}

	if err := types.ValidateAccessMode(newVolume.Spec.AccessMode); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.accessMode")
	}

	if err := types.ValidateReplicaAutoBalance(newVolume.Spec.ReplicaAutoBalance); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.replicaAutoBalance")
	}

	if err := types.ValidateUnmapMarkSnapChainRemoved(newVolume.Spec.DataEngine, newVolume.Spec.UnmapMarkSnapChainRemoved); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.unmapMarkSnapChainRemoved")
	}

	if err := types.ValidateReplicaSoftAntiAffinity(newVolume.Spec.ReplicaSoftAntiAffinity); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.replicaSoftAntiAffinity")
	}

	if err := types.ValidateReplicaZoneSoftAntiAffinity(newVolume.Spec.ReplicaZoneSoftAntiAffinity); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.replicaZoneSoftAntiAffinity")
	}

	if err := validateTopologyZonePin(newVolume); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.replicaZoneSoftAntiAffinity")
	}

	if err := types.ValidateReplicaDiskSoftAntiAffinity(newVolume.Spec.ReplicaDiskSoftAntiAffinity); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.replicaDiskSoftAntiAffinity")
	}

	if err := types.ValidateOfflineRebuild(newVolume.Spec.OfflineRebuilding); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.offlineRebuilding")
	}

	if err := validateImmutable(".spec.dataSource", oldVolume.Spec.DataSource, newVolume.Spec.DataSource); err != nil {
		return werror.NewInvalidError(err.Error(), ".spec.dataSource")
	}

	if err := validateImmutable(".spec.topologyRequirement", oldVolume.Spec.TopologyRequirement, newVolume.Spec.TopologyRequirement); err != nil {
		return werror.NewInvalidError(err.Error(), ".spec.topologyRequirement")
	}

	if err := validateImmutable(".spec.endpointNetwork", oldVolume.Spec.EndpointNetwork, newVolume.Spec.EndpointNetwork); err != nil {
		return werror.NewInvalidError(err.Error(), ".spec.endpointNetwork")
	}

	if oldVolume.Spec.CloneMode != longhorn.CloneModeNone {
		if err := validateImmutable(".spec.cloneMode", oldVolume.Spec.CloneMode, newVolume.Spec.CloneMode); err != nil {
			return werror.NewInvalidError(err.Error(), ".spec.cloneMode")
		}
	}

	// Legacy linked-clone volumes only support attach, detach, and deletion.
	// Block spec changes that would trigger incompatible operations.
	if types.IsLegacyLinkedCloneVolume(oldVolume) {
		if newVolume.Spec.NumberOfReplicas != oldVolume.Spec.NumberOfReplicas {
			return werror.NewInvalidError("cannot change replica count for legacy linked-clone volumes", "spec.numberOfReplicas")
		}
		if newVolume.Spec.Size > oldVolume.Spec.Size {
			return werror.NewInvalidError("cannot expand legacy linked-clone volumes", "spec.size")
		}
		if newVolume.Spec.MigrationNodeID != oldVolume.Spec.MigrationNodeID {
			return werror.NewInvalidError("cannot migrate legacy linked-clone volumes", "spec.migrationNodeID")
		}
		if err := validateNoNewRecurringJobLabels(oldVolume, newVolume); err != nil {
			return err
		}
	}

	if oldVolume.Spec.Image != newVolume.Spec.Image {
		if err := v.ds.CheckDataEngineImageCompatiblityByImage(newVolume.Spec.Image, newVolume.Spec.DataEngine); err != nil {
			return werror.NewInvalidError(err.Error(), "volume.spec.image")
		}
	}

	if newVolume.Spec.DataLocality == longhorn.DataLocalityStrictLocal {
		// Check if the strict-local volume can attach to newVolume.Spec.NodeID
		if oldVolume.Spec.NodeID != newVolume.Spec.NodeID && newVolume.Spec.NodeID != "" {
			ok, err := v.hasLocalReplicaOnSameNodeAsStrictLocalVolume(newVolume)
			if !ok {
				err = errors.Wrapf(err, "failed to check if %v volume %v and its replica are on the same node",
					longhorn.DataLocalityStrictLocal, newVolume.Name)
				return werror.NewInvalidError(err.Error(), "")
			}
		}
	}

	if err := datastore.CheckVolume(newVolume); err != nil {
		return werror.NewInvalidError(err.Error(), "")
	}

	if oldVolume.Spec.BackupCompressionMethod != "" {
		if oldVolume.Spec.BackupCompressionMethod != newVolume.Spec.BackupCompressionMethod {
			err := fmt.Errorf("changing backup compression method for volume %v is not supported", oldVolume.Name)
			return werror.NewInvalidError(err.Error(), "spec.backupCompressionMethod")
		}
	}

	// Allow backup block size mutation only when the existing obj is not set, or correcting the existed invalid value
	isValidOldBackupBlockSize := types.ValidateBackupBlockSize(oldVolume.Spec.Size, oldVolume.Spec.BackupBlockSize) == nil
	if isValidOldBackupBlockSize && oldVolume.Spec.BackupBlockSize != newVolume.Spec.BackupBlockSize {
		err := fmt.Errorf("changing backup block size for volume %v is not supported", oldVolume.Name)
		return werror.NewInvalidError(err.Error(), "spec.backupBlockSize")
	}
	if err := types.ValidateBackupBlockSize(newVolume.Spec.Size, newVolume.Spec.BackupBlockSize); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.backupBlockSize")
	}

	if err := types.ValidateReplicaRebuildingBandwidthLimit(newVolume.Spec.DataEngine, newVolume.Spec.ReplicaRebuildingBandwidthLimit); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.replicaRebuildingBandwidthLimit")
	}

	if oldVolume.Spec.DataEngine != "" {
		if oldVolume.Spec.DataEngine != newVolume.Spec.DataEngine {
			err := fmt.Errorf("changing data engine for volume %v is not supported", oldVolume.Name)
			return werror.NewInvalidError(err.Error(), "")
		}
	}

	if types.IsDataEngineV2(newVolume.Spec.DataEngine) {
		if newVolume.Spec.Frontend == longhorn.VolumeFrontendUblk {
			if oldVolume.Spec.Size != newVolume.Spec.Size {
				err := fmt.Errorf("changing volume size for ublk volume %v is not supported for data engine %v",
					newVolume.Name, newVolume.Spec.DataEngine)
				return werror.NewInvalidError(err.Error(), "")
			}
		}

		// Label LonghornLabelV2EncryptedVolumeWithLuksHeader is only supported for v2 encrypted volumes and immutable after creation.
		// It is used to indicate that the LUKS2 header size is extended.
		if oldVolume.Spec.Encrypted {
			oldV2EncryptedVolumeWithLuksHeaderLabel := ""
			newV2EncryptedVolumeWithLuksHeaderLabel := ""
			if oldVolume.Labels != nil {
				oldV2EncryptedVolumeWithLuksHeaderLabel = oldVolume.Labels[types.LonghornLabelV2EncryptedVolumeWithLuksHeader]
			}
			if newVolume.Labels != nil {
				newV2EncryptedVolumeWithLuksHeaderLabel = newVolume.Labels[types.LonghornLabelV2EncryptedVolumeWithLuksHeader]
			}
			if oldV2EncryptedVolumeWithLuksHeaderLabel != newV2EncryptedVolumeWithLuksHeaderLabel {
				err := fmt.Errorf("changing %v label for volume %v is not supported", types.LonghornLabelV2EncryptedVolumeWithLuksHeader, oldVolume.Name)
				return werror.NewInvalidError(err.Error(), "")
			}
		}
	}

	// Clone-related labels must be immutable once set, and must match spec.dataSource.
	// Without this, removing or changing these labels would break the source-volume
	// deletion guard (which relies on label-based lookups to find dependents).
	if oldVolume.Spec.DataSource != "" {
		cloneSrcVolLabelKey := types.GetLonghornLabelKey(types.LonghornLabelCloneSourceVolume)
		cloneSrcSnapLabelKey := types.GetLonghornLabelKey(types.LonghornLabelLinkedCloneSourceSnapshot)

		oldCloneSrcVol := ""
		newCloneSrcVol := ""
		if oldVolume.Labels != nil {
			oldCloneSrcVol = oldVolume.Labels[cloneSrcVolLabelKey]
		}
		if newVolume.Labels != nil {
			newCloneSrcVol = newVolume.Labels[cloneSrcVolLabelKey]
		}
		if oldCloneSrcVol != "" && newCloneSrcVol != oldCloneSrcVol {
			return werror.NewInvalidError(
				fmt.Sprintf("cannot change or remove label %v for volume %v: it must match spec.dataSource", cloneSrcVolLabelKey, oldVolume.Name), "")
		}

		oldCloneSrcSnap := ""
		newCloneSrcSnap := ""
		if oldVolume.Labels != nil {
			oldCloneSrcSnap = oldVolume.Labels[cloneSrcSnapLabelKey]
		}
		if newVolume.Labels != nil {
			newCloneSrcSnap = newVolume.Labels[cloneSrcSnapLabelKey]
		}
		if oldCloneSrcSnap != "" && newCloneSrcSnap != oldCloneSrcSnap {
			return werror.NewInvalidError(
				fmt.Sprintf("cannot change or remove label %v for volume %v: it must match spec.dataSource", cloneSrcSnapLabelKey, oldVolume.Name), "")
		}
	}

	// The legacy-linked-clone label is immutable once set. Removing it would
	// bypass the recurring-job and expansion guards for pre-entrypoint volumes.
	legacyLabelKey := types.GetLonghornLabelKey(types.LonghornLabelLegacyLinkedClone)
	if oldVolume.Labels != nil && oldVolume.Labels[legacyLabelKey] != "" {
		newVal := ""
		if newVolume.Labels != nil {
			newVal = newVolume.Labels[legacyLabelKey]
		}
		if newVal != oldVolume.Labels[legacyLabelKey] {
			return werror.NewInvalidError(
				fmt.Sprintf("cannot change or remove label %v once set", legacyLabelKey), "metadata.labels")
		}
	}

	// prevent the changing v.Spec.MigrationNodeID to different node when the volume is doing live migration (when v.Status.CurrentMigrationNodeID != "")
	if newVolume.Status.CurrentMigrationNodeID != "" &&
		newVolume.Spec.MigrationNodeID != oldVolume.Spec.MigrationNodeID &&
		newVolume.Spec.MigrationNodeID != newVolume.Status.CurrentMigrationNodeID &&
		newVolume.Spec.MigrationNodeID != "" {
		err := fmt.Errorf("cannot change v.Spec.MigrationNodeID to node %v when the volume is doing live migration to node %v ", newVolume.Spec.MigrationNodeID, newVolume.Status.CurrentMigrationNodeID)
		return werror.NewInvalidError(err.Error(), "")
	}

	if err := validateSnapshotMaxCount(newVolume.Spec.SnapshotMaxCount); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.snapshotMaxCount")
	}

	if err := validateSnapshotMaxSize(newVolume.Spec.Size, newVolume.Spec.SnapshotMaxSize); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.snapshotMaxSize")
	}

	if err := v.validateBackupTarget(oldVolume.Spec.BackupTargetName, newVolume.Spec.BackupTargetName); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.backupTargetName")
	}

	if (oldVolume.Spec.SnapshotMaxCount != newVolume.Spec.SnapshotMaxCount) ||
		(oldVolume.Spec.SnapshotMaxSize != newVolume.Spec.SnapshotMaxSize) {
		if err := v.validateUpdatingSnapshotMaxCountAndSize(oldVolume, newVolume); err != nil {
			return err
		}
	}

	if err := validateSnapshotHashingRequestTime(oldVolume, newVolume); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.snapshotHashingRequestedAt")
	}

	if err := v.validateEncryptedVolMigrationEngineImage(oldVolume, newVolume); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.migrationNodeID")
	}

	if newVolume.Spec.NumberOfReplicas != oldVolume.Spec.NumberOfReplicas {
		if err := v.validateLinkedCloneReplicaCountIncrease(newVolume); err != nil {
			return err
		}
		if err := v.validateSourceVolumeReplicaCountDecrease(oldVolume, newVolume); err != nil {
			return err
		}
	}

	return nil
}

// validateShardedConstraints enforces the invariants that must hold for an EC
// (sharded) volume for its whole lifetime. Both Create and Update call it so a
// later update to a mutable field cannot slip past the create-time guards.
func validateShardedConstraints(volume *longhorn.Volume) error {
	if volume.Spec.DataLayout.Type != longhorn.VolumeDataLayoutTypeSharded {
		return nil
	}

	if volume.Spec.NumberOfReplicas != 1 {
		return werror.NewInvalidError("spec.numberOfReplicas must be 1 for EC (sharded) volumes; fault tolerance is provided by spec.dataLayout.parityChunks", "spec.numberOfReplicas")
	}
	if volume.Spec.DataLocality != longhorn.DataLocalityDisabled {
		return werror.NewInvalidError("spec.dataLocality must be \"disabled\" for EC (sharded) volumes; data chunks are distributed across k+m nodes by design", "spec.dataLocality")
	}
	// The following features have no EC implementation in the initial release.
	// Each is undefined behavior at runtime if allowed through, so reject at
	// admission to turn silent breakage into a clear error.
	if volume.Spec.Standby {
		return werror.NewInvalidError("spec.standby is not supported for EC (sharded) volumes", "spec.standby")
	}
	if volume.Spec.DataSource != "" {
		return werror.NewInvalidError("spec.dataSource is not supported for EC (sharded) volumes", "spec.dataSource")
	}
	if volume.Spec.FromBackup != "" {
		return werror.NewInvalidError("spec.fromBackup is not supported for EC (sharded) volumes", "spec.fromBackup")
	}
	if volume.Spec.BackingImage != "" {
		return werror.NewInvalidError("spec.backingImage is not supported for EC (sharded) volumes", "spec.backingImage")
	}
	if volume.Spec.Migratable {
		return werror.NewInvalidError("spec.migratable is not supported for EC (sharded) volumes", "spec.migratable")
	}
	if volume.Spec.VolumeAntiAffinity == longhorn.VolumeAntiAffinityEnabled {
		return werror.NewInvalidError("spec.volumeAntiAffinity is not supported for EC (sharded) volumes", "spec.volumeAntiAffinity")
	}

	return nil
}

// validateEndpointNetwork checks the endpoint network of a new volume.
func validateEndpointNetwork(volume *longhorn.Volume) error {
	if volume.Spec.EndpointNetwork == "" {
		return nil
	}

	if err := types.ValidateCNINetwork(volume.Spec.EndpointNetwork); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.endpointNetwork")
	}
	// The field is immutable, so a malformed name could never be corrected.
	namespace, name, _ := strings.Cut(volume.Spec.EndpointNetwork, "/")
	if errs := validation.IsDNS1123Label(namespace); len(errs) > 0 {
		return werror.NewInvalidError(fmt.Sprintf("spec.endpointNetwork has an invalid namespace %q: %v", namespace, strings.Join(errs, "; ")), "spec.endpointNetwork")
	}
	if errs := validation.IsDNS1123Subdomain(name); len(errs) > 0 {
		return werror.NewInvalidError(fmt.Sprintf("spec.endpointNetwork has an invalid network attachment definition name %q: %v", name, strings.Join(errs, "; ")), "spec.endpointNetwork")
	}

	return validateEndpointNetworkVolumeType(volume)
}

// validateEndpointNetworkVolumeType checks that a volume with an endpoint network
// is a regular RWX volume.
func validateEndpointNetworkVolumeType(volume *longhorn.Volume) error {
	if volume.Spec.EndpointNetwork == "" {
		return nil
	}

	if volume.Spec.AccessMode != longhorn.AccessModeReadWriteMany {
		return werror.NewInvalidError("spec.endpointNetwork is only supported in ReadWriteMany (rwx) access mode", "spec.endpointNetwork")
	}
	// A migratable RWX volume is a block device and has no share manager.
	if volume.Spec.Migratable {
		return werror.NewInvalidError("spec.endpointNetwork is not supported for migratable volumes", "spec.endpointNetwork")
	}

	return nil
}

func (v *volumeValidator) validateExpansionSize(oldVolume *longhorn.Volume, newVolume *longhorn.Volume) error {
	oldSize := oldVolume.Spec.Size
	newSize := newVolume.Spec.Size
	if newSize == oldSize {
		return nil
	}
	if newSize < oldSize && !newVolume.Status.ExpansionRequired {
		return fmt.Errorf("shrinking volume %v size from %v to %v is not supported", newVolume.Name, oldSize, newSize)
	}

	if newVolume.Spec.DataLayout.Type == longhorn.VolumeDataLayoutTypeSharded && newSize > oldSize {
		if err := v.validateECExpansionCeiling(newVolume, newSize); err != nil {
			return err
		}
	}

	// The engine reports the backend size, including the LUKS2 header, until it reaches
	// the expected size. Growing by no more than the header leaves the old backend size
	// at or above the new size, so the expansion cannot be tracked correctly.
	if types.IsVolumeV2EncryptedVolumeWithLuksHeaderLabelTrue(newVolume) {
		if newSize > oldSize && newSize-oldSize <= lhtypes.Luks2EncryptionHeaderSize {
			return fmt.Errorf("expanding v2 encrypted volume %v from %v to %v is not supported: the size must grow by more than the LUKS2 header size %v",
				newVolume.Name, oldSize, newSize, lhtypes.Luks2EncryptionHeaderSize)
		}
	}

	replicaMap, err := v.ds.ListVolumeReplicasRO(newVolume.Name)
	if err != nil {
		return err
	}

	replicaList := make([]*longhorn.Replica, 0, len(replicaMap))
	for _, r := range replicaMap {
		replicaList = append(replicaList, r)
	}
	ready, msg := types.IsVolumeReady(oldVolume, replicaList, types.VolumeOperationSizeExpansion)
	if !ready {
		return fmt.Errorf("volume %v is not ready: %v", oldVolume.Name, msg)
	}

	for _, replica := range replicaMap {
		// An empty DiskID means the replica has not been scheduled to a disk yet.
		// This can happen for newly created volumes that have never been attached.
		// Since there is no underlying disk filesystem to check for size compatibility,
		// it is safe to skip the validation for these unscheduled replicas.
		if replica.Spec.DiskID == "" {
			continue
		}
		diskUUID := replica.Spec.DiskID
		node, diskName, err := v.ds.GetReadyDiskNode(diskUUID)
		if err != nil {
			return err
		}
		diskStatus := node.Status.DiskStatus[diskName]
		if !datastore.IsSupportedVolumeSize(replica.Spec.DataEngine, diskStatus.FSType, newSize) {
			return fmt.Errorf("file system %s does not support volume size %v", diskStatus.Type, newSize)
		}
		break
	}

	newKubernetesStatus := &newVolume.Status.KubernetesStatus
	namespace := newKubernetesStatus.Namespace
	pvcName := newKubernetesStatus.PVCName
	if pvcName == "" || newKubernetesStatus.LastPVCRefAt != "" {
		return nil
	}

	pvc, err := v.ds.GetPersistentVolumeClaim(namespace, pvcName)
	if err != nil {
		return err
	}

	pvcSCName := *pvc.Spec.StorageClassName
	pvcStorageClass, err := v.ds.GetStorageClassRO(pvcSCName)
	if err != nil {
		return err
	}
	if pvcStorageClass.AllowVolumeExpansion != nil && !*pvcStorageClass.AllowVolumeExpansion {
		return fmt.Errorf("storage class %v of PVC %v does not allow the volume expansion", pvcSCName, pvcName)
	}

	pvcSpecValue, ok := pvc.Spec.Resources.Requests[corev1.ResourceStorage]
	if !ok {
		return fmt.Errorf("cannot get request storage of PVC %v", pvcName)
	}

	requestedSize := resource.MustParse(strconv.FormatInt(newSize, 10))
	if pvcSpecValue.Cmp(requestedSize) < 0 {
		return fmt.Errorf("PVC %v size should be expanded from %v to %v first", pvcName, pvcSpecValue.Value(), requestedSize.Value())
	}

	return nil
}

// validateECExpansionCeiling limits EC volume expansion to
// EcLvstoreMaxGrowthFactor (10x) of ShardGroup.Spec.CreationSize, because the
// lvstore metadata region is sized at creation and never grows. A zero
// CreationSize (or missing CR) with no lvstore means the new size becomes the
// creation size, so the creation cap applies instead. A zero CreationSize
// with an existing lvstore is rejected: the ceiling cannot be checked.
func (v *volumeValidator) validateECExpansionCeiling(volume *longhorn.Volume, newSize int64) error {
	sg, err := v.ds.GetShardGroupRO(volume.Name)
	if err != nil {
		if datastore.ErrorIsNotFound(err) {
			return checkECCreationSizeCap(volume, newSize)
		}
		return err
	}
	if sg.Spec.CreationSize == 0 {
		// HeadLvolUUID set means the lvstore exists but its creation size was
		// never recorded, so the growth ceiling cannot be checked. Fail
		// closed rather than admit an expansion the metadata region may not
		// support.
		if sg.Status.HeadLvolUUID != "" {
			return werror.NewInvalidError(fmt.Sprintf(
				"volume %v cannot be expanded: its lvstore exists but the creation size is unknown; recreate the volume",
				volume.Name), "spec.size")
		}
		return checkECCreationSizeCap(volume, newSize)
	}
	return checkECExpansionCeiling(volume.Name, sg.Spec.CreationSize, newSize)
}

// checkECCreationSizeCap rejects an EC (sharded) volume size larger than the
// maximum size SPDK can create an lvstore for. Applies at creation and to
// expansion before the ShardGroup exists; growth after that reuses the
// metadata region sized at creation.
func checkECCreationSizeCap(volume *longhorn.Volume, size int64) error {
	if volume.Spec.DataLayout.Type != longhorn.VolumeDataLayoutTypeSharded {
		return nil
	}
	if err := spdktypes.ValidateECCreationSize(size, volume.Spec.DataLayout.DataChunks, volume.Spec.DataLayout.StripSizeKB); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.size")
	}
	return nil
}

// checkECExpansionCeiling rejects newSize beyond
// EcLvstoreMaxGrowthFactor * creationSize. Exactly the ceiling is allowed;
// creationSize <= 0 means unknown and passes.
func checkECExpansionCeiling(volumeName string, creationSize, newSize int64) error {
	if creationSize <= 0 {
		return nil
	}
	// Guard the multiply below; unreachable in practice since creation is
	// capped at EcLvstoreMaxCreationSize.
	if creationSize > math.MaxInt64/spdktypes.EcLvstoreMaxGrowthFactor {
		return fmt.Errorf("volume %v ShardGroup creation size %v is invalid", volumeName, creationSize)
	}
	maxSize := creationSize * spdktypes.EcLvstoreMaxGrowthFactor
	if newSize > maxSize {
		return fmt.Errorf("volume %v expansion to %v exceeds the %vx in-place growth ceiling (creation size %v, max expandable size %v); recreate the volume with a larger size, as shard-group rebuild is not yet supported",
			volumeName, newSize, spdktypes.EcLvstoreMaxGrowthFactor, creationSize, maxSize)
	}
	return nil
}

func (v *volumeValidator) hasLocalReplicaOnSameNodeAsStrictLocalVolume(volume *longhorn.Volume) (bool, error) {
	replicas, err := v.ds.ListVolumeReplicas(volume.Name)
	if err != nil {
		return false, errors.Wrapf(err, "failed to get replicas for volume %v", volume.Name)
	}

	if len(replicas) != 1 {
		return false, fmt.Errorf("BUG: replica should be 1 for %v volume %v", longhorn.DataLocalityStrictLocal, volume.Name)
	}

	var replica *longhorn.Replica
	for _, r := range replicas {
		replica = r
	}

	// For a newly created volume, the replica.Status.OwnerID should be ""
	// The attach should be successful.
	if replica.Spec.NodeID == "" {
		return true, nil
	}

	if replica.Spec.NodeID == volume.Spec.NodeID {
		return true, nil
	}

	return false, fmt.Errorf("moving a %v volume %v to another node is not supported", longhorn.DataLocalityStrictLocal, volume.Name)
}

func validateVolumeAntiAffinity(volume *longhorn.Volume) error {
	if err := types.ValidateVolumeAntiAffinity(volume.Spec.VolumeAntiAffinity); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.volumeAntiAffinity")
	}
	// Also checked on update, so the replica count of an enabled volume cannot
	// be changed until the feature is disabled on it.
	if err := types.ValidateVolumeAntiAffinityAndReplicaCount(volume.Spec.VolumeAntiAffinity, volume.Spec.NumberOfReplicas); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.volumeAntiAffinity and spec.numberOfReplicas")
	}
	// A linked-clone replica has to stay on a node of the source volume, so it
	// cannot be kept apart from the source or from the other clones of it.
	if types.IsVolumeAntiAffinityEnabled(volume) && volume.Spec.CloneMode == longhorn.CloneModeLinkedClone {
		return werror.NewInvalidError("spec.volumeAntiAffinity is not supported for linked-clone volumes", "spec.volumeAntiAffinity and spec.cloneMode")
	}
	if err := types.ValidateInheritedVolumeAntiAffinity(volume.Spec.InheritedVolumeAntiAffinity); err != nil {
		return werror.NewInvalidError(err.Error(), "spec.inheritedVolumeAntiAffinity")
	}
	return nil
}

func validateDataLocalityUpdate(oldVolume *longhorn.Volume, newVolume *longhorn.Volume) error {
	if err := types.ValidateDataLocality(newVolume.Spec.DataLocality); err != nil {
		return err
	}

	if oldVolume.Status.State == longhorn.VolumeStateDetached {
		return nil
	}

	if oldVolume.Spec.DataLocality != newVolume.Spec.DataLocality &&
		(oldVolume.Spec.DataLocality == longhorn.DataLocalityStrictLocal || newVolume.Spec.DataLocality == longhorn.DataLocalityStrictLocal) {
		return werror.NewInvalidError(fmt.Sprintf("data locality cannot be converted between %v and other modes when volume is not detached",
			longhorn.DataLocalityStrictLocal), "")
	}
	return nil
}

// validateLocalVolume enforces the local data engine constraints: one replica,
// strict-local placement, and none of the features later phases will add.
func validateLocalVolume(volume *longhorn.Volume) error {
	if !types.IsDataEngineLocal(volume.Spec.DataEngine) {
		// v1 and v2 volumes allocate thin; the field is informational for them
		// and must not record a mode the engine cannot honor.
		if volume.Spec.ProvisioningMode == longhorn.ProvisioningModeThick {
			return werror.NewInvalidError("only local data engine volumes can be thick provisioned", "spec.provisioningMode")
		}
		return nil
	}
	if volume.Spec.NumberOfReplicas != 1 {
		return werror.NewInvalidError("local data engine volumes must have exactly one replica", "spec.numberOfReplicas")
	}
	if volume.Spec.DataLocality != longhorn.DataLocalityStrictLocal {
		return werror.NewInvalidError(fmt.Sprintf("local data engine volumes require %v data locality", longhorn.DataLocalityStrictLocal), "spec.dataLocality")
	}
	if volume.Spec.AccessMode == longhorn.AccessModeReadWriteMany || volume.Spec.Migratable {
		return werror.NewInvalidError("local data engine volumes do not support shared access or migration", "spec.accessMode")
	}
	if volume.Spec.Encrypted {
		return werror.NewInvalidError("local data engine volumes do not support encryption yet", "spec.encrypted")
	}
	if volume.Spec.BackingImage != "" {
		return werror.NewInvalidError("local data engine volumes do not support backing images", "spec.backingImage")
	}
	if volume.Spec.FromBackup != "" || volume.Spec.DataSource != "" {
		return werror.NewInvalidError("local data engine volumes do not support restore or clone yet", "spec.dataEngine")
	}
	if volume.Spec.Frontend != "" && volume.Spec.Frontend != longhorn.VolumeFrontendBlockDev {
		return werror.NewInvalidError(fmt.Sprintf("local data engine volumes only support the %v frontend", longhorn.VolumeFrontendBlockDev), "spec.frontend")
	}
	return nil
}

func (v *volumeValidator) validateProvisioningMode(volume *longhorn.Volume) error {
	mode := volume.Spec.ProvisioningMode
	if mode == "" && !types.IsDataEngineLocal(volume.Spec.DataEngine) {
		// Only local volumes get a mode stamped; for the other engines the
		// field stays empty.
		return nil
	}

	switch mode {
	case longhorn.ProvisioningModeThick,
		longhorn.ProvisioningModeThin:
	default:
		return werror.NewInvalidError(fmt.Sprintf("invalid provisioning mode %q", mode), "spec.provisioningMode")
	}
	return nil
}

func validateReplicaCount(cloneMode longhorn.CloneMode, dataLocality longhorn.DataLocality, replicaCount int) error {
	if err := types.ValidateReplicaCount(replicaCount); err != nil {
		return werror.NewInvalidError(err.Error(), "")
	}
	if dataLocality == longhorn.DataLocalityStrictLocal {
		if replicaCount != 1 {
			return werror.NewInvalidError(fmt.Sprintf("number of replica count should be 1 when data locality is %v", longhorn.DataLocalityStrictLocal), "")
		}
	}
	return nil
}

func validateNvmeTcpNrIoQueues(n int, dataEngine longhorn.DataEngineType) error {
	if n == 0 {
		return nil
	}
	if n < 1 || n > 128 {
		return fmt.Errorf("NVMe-TCP number of I/O queues must be either 0 (meaning unspecified) or between 1 and 128. Got %d", n)
	}
	if !types.IsDataEngineV2(dataEngine) {
		return fmt.Errorf("NVMe-TCP number of I/O queues is only supported by data engine v2. Got data engine %v", dataEngine)
	}
	return nil
}

func validateUblkQueueDepth(d int) error {
	if d != 0 && d < 32 {
		return fmt.Errorf("ublk queue depth must be either 0 (meaning unspecified) or at least 32. Got %d", d)
	}
	return nil
}

func validateUblkNumberOfQueue(n int) error {
	if n != 0 && n < 1 {
		return fmt.Errorf("ublk number of queues must be either 0 (meaning unspecified) or at least 1. Got %d", n)
	}
	return nil
}

func (v *volumeValidator) canDisableRevisionCounter(image string, dataEngine longhorn.DataEngineType) (bool, error) {
	if types.IsDataEngineV2(dataEngine) || types.IsDataEngineLocal(dataEngine) {
		// v2 and local volumes do not have a revision counter
		return true, nil
	}

	cliAPIVersion, err := v.ds.GetEngineImageCLIAPIVersion(image)
	if err != nil {
		return false, err
	}
	if cliAPIVersion < engineapi.CLIVersionFour {
		return false, fmt.Errorf("current engine image version %v doesn't support disable revision counter", cliAPIVersion)
	}

	return true, nil
}

func validateSnapshotMaxCount(snapshotMaxCount int) error {
	if snapshotMaxCount < 2 || snapshotMaxCount > 250 {
		return fmt.Errorf("snapshot max count should be between 2 to 250")
	}
	return nil
}

func validateSnapshotMaxSize(size, snapshotMaxSize int64) error {
	if snapshotMaxSize != 0 && snapshotMaxSize < size*2 {
		return fmt.Errorf("snapshot max size can not be 0 and at least twice of volume size")
	}
	return nil
}

func (v *volumeValidator) validateBackupTarget(oldBackupTarget, newBackupTarget string) error {
	if newBackupTarget == "" {
		return fmt.Errorf("backup target name cannot be empty when creating a volume or updating from an existing backup target")
	}
	if oldBackupTarget == newBackupTarget {
		return nil
	}
	if _, err := v.ds.GetBackupTargetRO(newBackupTarget); err != nil {
		return errors.Wrapf(err, "failed to get backup target %v", newBackupTarget)
	}
	return nil
}

func (v *volumeValidator) validateUpdatingSnapshotMaxCountAndSize(oldVolume, newVolume *longhorn.Volume) error {
	var (
		currentSnapshotCount     int
		currentTotalSnapshotSize int64
		engine                   *longhorn.Engine
	)
	engines, err := v.ds.ListVolumeEngines(newVolume.Name)
	if err != nil && !datastore.ErrorIsNotFound(err) {
		return werror.NewInternalError(fmt.Sprintf("can't list engines for volume %s, err %v", newVolume.Name, err))
	} else if len(engines) == 0 {
		return nil
	}

	// It is dangerous to update snapshotMaxCount and snapshotMaxSize while  migrating. However, when upgrading to a
	// Longhorn version that includes these fields from one that does not, we automatically set snapshotMaxCount = 250,
	// and we do not want a validation failure here to stop the upgrade. We accept the change, but do not propagate it
	// to engines or replicas until the migration is complete.
	if len(engines) >= 2 {
		if oldVolume.Spec.SnapshotMaxCount == 0 &&
			newVolume.Spec.SnapshotMaxCount == types.MaxSnapshotNum &&
			oldVolume.Spec.SnapshotMaxSize == newVolume.Spec.SnapshotMaxSize {
			logrus.WithField("volumeName", newVolume.Name).Debugf("Allowing snapshotMaxCount of a migrating volume to change from 0 to %v during upgrade", types.MaxSnapshotNum)
		} else {
			return werror.NewInvalidError("can't update snapshotMaxCount or snapshotMaxSize during migration", "")
		}
	}

	for _, e := range engines {
		engine = e
	}

	for _, snapshotInfo := range engine.Status.Snapshots {
		if snapshotInfo == nil || snapshotInfo.Removed || snapshotInfo.Name == "volume-head" {
			continue
		}
		currentSnapshotCount++
		snapshotSize, err := strconv.ParseInt(snapshotInfo.Size, 10, 64)
		if err != nil {
			return werror.NewInternalError(fmt.Sprintf("can't parse size %s from snapshot %s in volume %s, err %v", snapshotInfo.Size, snapshotInfo.Name, newVolume.Name, err))
		}
		currentTotalSnapshotSize += snapshotSize
	}

	if currentSnapshotCount > newVolume.Spec.SnapshotMaxCount || (newVolume.Spec.SnapshotMaxSize != 0 && currentTotalSnapshotSize > newVolume.Spec.SnapshotMaxSize) {
		return werror.NewInvalidError("can't make snapshotMaxCount or snapshotMaxSize be smaller than current usage, please remove snapshots first", "")
	}
	return nil
}

// validateTopologyZonePin enforces the invariant that a volume pinned to a
// single zone by its topology requirement has replicaZoneSoftAntiAffinity
// enabled. Zone anti-affinity can never be satisfied within one zone, so any
// other value would leave every replica beyond the first unschedulable
// forever. The volume mutator fills enabled when the field is empty or
// ignored, so this only rejects an explicit disabled.
func validateTopologyZonePin(volume *longhorn.Volume) error {
	if !types.IsTopologyZonePinned(volume.Spec.TopologyRequirement) {
		return nil
	}
	if volume.Spec.ReplicaZoneSoftAntiAffinity != longhorn.ReplicaZoneSoftAntiAffinityEnabled {
		return fmt.Errorf("spec.replicaZoneSoftAntiAffinity must be %v for a volume pinned to a single zone by spec.topologyRequirement: zone anti-affinity cannot be satisfied within one zone (got %v)",
			longhorn.ReplicaZoneSoftAntiAffinityEnabled, volume.Spec.ReplicaZoneSoftAntiAffinity)
	}
	return nil
}

func validateImmutable(field string, oldVal, newVal any) error {
	if !apiequality.Semantic.DeepEqual(oldVal, newVal) {
		return fmt.Errorf("%s is immutable (old=%+v, new=%+v)", field, oldVal, newVal)
	}
	return nil
}

// validateLinkedCloneInstanceManagerVersion rejects linked-clone volume creation
// when any running V2 instance manager has a proxy API version below the
// required minimum. This rejects creation during mixed-version rollouts.
func (v *volumeValidator) validateLinkedCloneInstanceManagerVersion(vol *longhorn.Volume) error {
	ims, err := v.ds.ListInstanceManagersBySelectorRO("", "", longhorn.InstanceManagerTypeAllInOne, longhorn.DataEngineTypeV2)
	if err != nil {
		return errors.Wrapf(err, "failed to list instance managers while validating linked-clone volume %v", vol.Name)
	}
	hasRunning := false
	for _, im := range ims {
		if im.Status.CurrentState != longhorn.InstanceManagerStateRunning {
			continue
		}
		hasRunning = true
		if im.Status.ProxyAPIVersion < engineapi.MinProxyAPIVersionForNReplicaLinkedClone {
			return werror.NewForbiddenError(fmt.Sprintf(
				"cannot create linked-clone volume %v: instance manager %v has proxy API version %d (need >= %d); upgrade all instance managers first",
				vol.Name, im.Name, im.Status.ProxyAPIVersion, engineapi.MinProxyAPIVersionForNReplicaLinkedClone))
		}
	}
	if !hasRunning {
		return werror.NewForbiddenError(fmt.Sprintf(
			"cannot create linked-clone volume %v: no running instance manager found", vol.Name))
	}
	return nil
}

// linkedCloneSourceSize returns the size a linked clone inherits from its source:
// the source snapshot's RestoreSize, or the source volume's spec.size when no
// snapshot is named. It fails when the size is not known yet, since the source
// volume's current size is not a stand-in for an unsynced RestoreSize: the source
// may have been expanded after the snapshot was taken.
func linkedCloneSourceSize(ds *datastore.DataStore, dataSource longhorn.VolumeDataSource) (int64, error) {
	srcVolName := types.GetVolumeName(dataSource)
	if srcVolName == "" {
		return 0, werror.NewInvalidError(fmt.Sprintf("cannot parse source volume name from dataSource %v", dataSource), ".spec.dataSource")
	}

	snapName := types.GetSnapshotName(dataSource)
	if snapName == "" {
		// The entrypoint snapshot is taken from the source volume as it stands now.
		srcVol, err := ds.GetVolumeRO(srcVolName)
		if err != nil {
			return 0, werror.NewInvalidError(errors.Wrapf(err, "failed to get source volume %v", srcVolName).Error(), ".spec.dataSource")
		}
		return srcVol.Spec.Size, nil
	}

	snap, err := ds.GetSnapshotRO(snapName)
	if err != nil {
		return 0, werror.NewInvalidError(errors.Wrapf(err, "failed to get source snapshot %v", snapName).Error(), ".spec.dataSource")
	}
	if snap.Status.RestoreSize == 0 {
		return 0, werror.NewInvalidError(fmt.Sprintf(
			"source snapshot %v of volume %v has no restore size yet, please retry once it is synced",
			snapName, srcVolName), ".spec.dataSource")
	}
	return snap.Status.RestoreSize, nil
}

// validateLinkedCloneSize rejects a linked-clone volume whose spec.size does not
// match the size it will inherit from its source.
func (v *volumeValidator) validateLinkedCloneSize(vol *longhorn.Volume) error {
	// A restored volume's size is set from the backup by the mutator, so there is no
	// user input left to check here.
	if vol.Spec.FromBackup != "" {
		return nil
	}

	expectedSize, err := linkedCloneSourceSize(v.ds, vol.Spec.DataSource)
	if err != nil {
		return err
	}
	if expectedSize > 0 && vol.Spec.Size != expectedSize {
		return werror.NewInvalidError(fmt.Sprintf(
			"spec.size %d does not match source size %d; leave spec.size unset to inherit the correct size automatically",
			vol.Spec.Size, expectedSize), ".spec.size")
	}
	return nil
}

// validateLinkedCloneReplicaCountIncrease rejects an attempt to raise the
// replica count of a linked-clone volume above its source volume's replica count.
func (v *volumeValidator) validateLinkedCloneReplicaCountIncrease(newVolume *longhorn.Volume) error {
	if newVolume.Spec.CloneMode != longhorn.CloneModeLinkedClone {
		return nil
	}
	srcVolName := types.GetVolumeName(newVolume.Spec.DataSource)
	if srcVolName == "" {
		return nil
	}
	srcVolume, err := v.ds.GetVolumeRO(srcVolName)
	if err != nil {
		return werror.NewInternalError(errors.Wrapf(err, "failed to get source volume %v", srcVolName).Error())
	}
	if newVolume.Spec.NumberOfReplicas > srcVolume.Spec.NumberOfReplicas {
		return werror.NewInvalidError(fmt.Sprintf(
			"cannot increase replica count of linked-clone volume %v to %v: exceeds source volume %v replica count %v",
			newVolume.Name, newVolume.Spec.NumberOfReplicas, srcVolName, srcVolume.Spec.NumberOfReplicas,
		), "spec.numberOfReplicas")
	}
	return nil
}

// validateSourceVolumeReplicaCountDecrease rejects an attempt to reduce the
// replica count of a source volume when there are not enough free source
// replicas to satisfy the requested decrease.
func (v *volumeValidator) validateSourceVolumeReplicaCountDecrease(oldVolume, newVolume *longhorn.Volume) error {
	decreaseBy := oldVolume.Spec.NumberOfReplicas - newVolume.Spec.NumberOfReplicas
	if decreaseBy <= 0 {
		return nil
	}

	cloneVolumes, err := v.ds.ListLinkedCloneVolumesBySourceVolumeRO(newVolume.Name)
	if err != nil {
		return werror.NewInternalError(fmt.Sprintf("failed to list linked-clone volumes for volume %v: %v", newVolume.Name, err))
	}
	if len(cloneVolumes) == 0 {
		return nil
	}

	srcReplicas, err := v.ds.ListVolumeReplicasRO(newVolume.Name)
	if err != nil {
		return werror.NewInternalError(fmt.Sprintf("failed to list replicas for volume %v: %v", newVolume.Name, err))
	}

	freeCount := 0
	for _, srcReplica := range srcReplicas {
		cloneReplicas, err := v.ds.ListLinkedCloneReplicasBySrcReplicaRO(srcReplica.Name)
		if err != nil {
			return werror.NewInternalError(fmt.Sprintf("failed to list linked-clone replicas for replica %v: %v", srcReplica.Name, err))
		}
		if len(cloneReplicas) == 0 {
			freeCount++
		}
	}

	if freeCount < decreaseBy {
		return werror.NewForbiddenError(fmt.Sprintf(
			"cannot decrease replica count of linked-clone source volume %v by %d: only %d of %d linked-clone source replicas are not backing linked-clone replicas",
			newVolume.Name, decreaseBy, freeCount, len(srcReplicas),
		))
	}

	for _, cloneVolume := range cloneVolumes {
		if cloneVolume.Spec.NumberOfReplicas > newVolume.Spec.NumberOfReplicas {
			return werror.NewInvalidError(fmt.Sprintf(
				"cannot decrease linked-clone source volume %v to %d replicas: linked-clone volume %v requires %d replicas",
				newVolume.Name, newVolume.Spec.NumberOfReplicas, cloneVolume.Name, cloneVolume.Spec.NumberOfReplicas),
				"spec.numberOfReplicas")
		}
	}

	return nil
}

func validateNoNewRecurringJobLabels(oldVolume, newVolume *longhorn.Volume) error {
	for key := range newVolume.Labels {
		if types.IsRecurringJobLabel(key) {
			if oldVolume.Labels == nil || oldVolume.Labels[key] == "" {
				return werror.NewInvalidError("cannot add recurring jobs to legacy linked-clone volumes (pre-entrypoint architecture)", "metadata.labels")
			}
		}
	}
	return nil
}

// validateRestoreEncryption rejects restoring a backup of an encrypted volume to an
// unencrypted volume. The backup data contains the LUKS2 header, so it is larger than
// the restored volume and cannot be decrypted without the key, and the restoration
// would never complete.
func (v *volumeValidator) validateRestoreEncryption(vol *longhorn.Volume) error {
	if vol.Spec.FromBackup == "" || vol.Spec.Encrypted {
		return nil
	}

	bName, _, _, err := backupstore.DecodeBackupURL(vol.Spec.FromBackup)
	if err != nil {
		return werror.NewInvalidError(errors.Wrapf(err, "failed to get backup name from backup URL %v", vol.Spec.FromBackup).Error(), "spec.fromBackup")
	}
	backup, err := v.ds.GetBackupRO(bName)
	if err != nil {
		return werror.NewInvalidError(errors.Wrapf(err, "failed to get backup %v", bName).Error(), "spec.fromBackup")
	}

	if backup.Status.Labels[types.LonghornLabelVolumeEncrypted] == types.LonghornLabelValueEnabled {
		return werror.NewInvalidError(fmt.Sprintf(
			"cannot restore backup %v of an encrypted volume to unencrypted volume %v: the restored volume must be encrypted",
			bName, vol.Name), "spec.encrypted")
	}
	return nil
}

func verifyVolumeDataSource(ds *datastore.DataStore, vol *longhorn.Volume) error {
	if vol.Spec.DataSource == "" {
		return nil
	}
	if !types.IsValidVolumeDataSource(vol.Spec.DataSource) {
		return werror.NewInvalidError(fmt.Sprintf("invalid volume data source %v", vol.Spec.DataSource), ".spec.dataSource")
	}
	srcVolName := types.GetVolumeName(vol.Spec.DataSource) // Note that srcVolName is non empty
	srcVol, err := ds.GetVolumeRO(srcVolName)
	if err != nil {
		return err
	}
	if vol.Spec.DataEngine != srcVol.Spec.DataEngine {
		return werror.NewInvalidError(fmt.Sprintf("cannot clone volume with data engine %v into a volume with data engine %v", srcVol.Spec.DataEngine, vol.Spec.DataEngine), ".spec.dataSource")
	}

	// Clones copy raw blocks, so a LUKS header cannot be added or stripped on the way.
	if srcVol.Spec.Encrypted != vol.Spec.Encrypted {
		return werror.NewInvalidError(fmt.Sprintf(
			"failed to clone volume %v to volume %v because encryption settings must match (source: %v, destination: %v)",
			srcVol.Name, vol.Name, srcVol.Spec.Encrypted, vol.Spec.Encrypted), "spec.encrypted")
	}

	// If the source volume is itself a linked-clone, it must have completed cloning
	// before it can serve as the source for another linked-clone volume.
	if srcVol.Spec.CloneMode == longhorn.CloneModeLinkedClone &&
		srcVol.Status.CloneStatus.State != longhorn.VolumeCloneStateCompleted {
		return werror.NewInvalidError(
			fmt.Sprintf("cannot use volume %v as linked-clone source: its own cloning is not yet completed (state: %v)",
				srcVol.Name, srcVol.Status.CloneStatus.State), "spec.dataSource")
	}
	if vol.Spec.CloneMode != longhorn.CloneModeLinkedClone {
		return nil
	}
	if vol.Spec.NumberOfReplicas > srcVol.Spec.NumberOfReplicas {
		return werror.NewInvalidError(
			fmt.Sprintf("linked-clone volume cannot have more replicas (%d) than its source volume (%d)",
				vol.Spec.NumberOfReplicas, srcVol.Spec.NumberOfReplicas), "spec.numberOfReplicas")
	}

	return nil
}

func validateDataLayout(dataEngine longhorn.DataEngineType, layout longhorn.VolumeDataLayout) error {
	switch layout.Type {
	case "", longhorn.VolumeDataLayoutTypeReplicated:
		if layout.DataChunks != 0 || layout.ParityChunks != 0 || layout.StripSizeKB != 0 {
			return fmt.Errorf("EC params (dataChunks, parityChunks, stripSizeKB) must be 0 for non-sharded volumes")
		}
		if layout.Mode != "" && layout.Mode != longhorn.VolumeDataLayoutModeRaid1 {
			return fmt.Errorf("spec.dataLayout.mode %v is not valid for non-sharded volumes", layout.Mode)
		}
	case longhorn.VolumeDataLayoutTypeSharded:
		if !types.IsDataEngineV2(dataEngine) {
			return fmt.Errorf("sharded data layout requires V2 data engine")
		}
		if layout.Mode != longhorn.VolumeDataLayoutModeErasureCoding {
			return fmt.Errorf("spec.dataLayout.mode must be %v when type is %v", longhorn.VolumeDataLayoutModeErasureCoding, longhorn.VolumeDataLayoutTypeSharded)
		}
		if err := types.ValidateECParameters(layout.DataChunks, layout.ParityChunks, layout.StripSizeKB); err != nil {
			return fmt.Errorf("spec.dataLayout: %v", err)
		}
	default:
		return fmt.Errorf("invalid spec.dataLayout.type %v", layout.Type)
	}
	return nil
}

func validateSnapshotHashingRequestTime(oldVolume *longhorn.Volume, newVolume *longhorn.Volume) error {
	oldReq := oldVolume.Spec.SnapshotHashingRequestedAt
	oldDone := oldVolume.Status.LastOnDemandSnapshotHashingCompleteAt

	newReq := newVolume.Spec.SnapshotHashingRequestedAt

	// no change
	if newReq == oldReq {
		return nil
	}

	// Allow clearing or other non-request transitions if needed.
	if newReq == "" {
		return nil
	}

	// Reject only a new request while the previous one is still in progress.
	if oldReq != "" && oldReq != oldDone {
		return werror.NewInvalidError("previous snapshot hashing request is still in progress", ".spec.snapshotHashingRequestedAt")
	}

	return nil
}

func (v *volumeValidator) validateEncryptedVolMigrationEngineImage(oldVolume *longhorn.Volume, newVolume *longhorn.Volume) error {
	if !newVolume.Spec.Encrypted {
		return nil
	}

	if oldVolume.Spec.MigrationNodeID != "" || oldVolume.Spec.MigrationNodeID == newVolume.Spec.MigrationNodeID {
		return nil
	}

	engineImage := newVolume.Status.CurrentImage
	if engineImage == "" {
		engineImage = newVolume.Spec.Image
	}

	cliAPIVersion, err := v.ds.GetDataEngineImageCLIAPIVersion(engineImage, newVolume.Spec.DataEngine)
	if err != nil {
		return errors.Wrapf(err, "failed to get CLI API version for validating volume update for volume %v", newVolume.Name)
	}
	if cliAPIVersion < lhtypes.CliAPIVersionForSupportingExtendLuks2HeaderSize {
		return fmt.Errorf("cannot migratable volume %v with engine image %v that has CLI API version %v less than %v for encrypted volumes", newVolume.Name, engineImage, cliAPIVersion, lhtypes.CliAPIVersionForSupportingExtendLuks2HeaderSize)
	}

	return nil
}

func (v *volumeValidator) Delete(request *admission.Request, oldObj runtime.Object) error {
	oldVolume, ok := oldObj.(*longhorn.Volume)
	if !ok {
		return werror.NewInvalidError("unexpected object type", "")
	}

	clones, err := v.ds.ListLinkedCloneVolumesBySourceVolumeRO(oldVolume.Name)
	if err != nil {
		return werror.NewInternalError(fmt.Sprintf("failed to list linked-clone volumes for volume %v: %v",
			oldVolume.Name, err))
	}
	// Block deletion regardless of clone status: linked-clone replicas
	// always co-locate with source replicas on the same disk and share
	// parent snapshot data, so the source volume cannot be deleted
	// independently even after cloning has completed.
	if len(clones) > 0 {
		cloneNames := make([]string, 0, len(clones))
		for _, clone := range clones {
			cloneNames = append(cloneNames, clone.Name)
		}
		sort.Strings(cloneNames)
		return werror.NewForbiddenError(
			fmt.Sprintf("cannot delete volume %v: it is the source of linked-clone volume(s) %v",
				oldVolume.Name, cloneNames))
	}
	return nil
}
