package types

import (
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"

	lhns "github.com/longhorn/go-common-libs/ns"

	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

const (
	LonghornKindNode                          = "Node"
	LonghornKindVolume                        = "Volume"
	LonghornKindVolumeAttachment              = "VolumeAttachment"
	LonghornKindEngine                        = "Engine"
	LonghornKindEngineFrontend                = "EngineFrontend"
	LonghornKindReplica                       = "Replica"
	LonghornKindBackupTarget                  = "BackupTarget"
	LonghornKindBackupVolume                  = "BackupVolume"
	LonghornKindBackup                        = "Backup"
	LonghornKindBackupBackingImage            = "BackupBackingImage"
	LonghornKindSnapshot                      = "Snapshot"
	LonghornKindEngineImage                   = "EngineImage"
	LonghornKindInstanceManager               = "InstanceManager"
	LonghornKindShareManager                  = "ShareManager"
	LonghornKindBackingImage                  = "BackingImage"
	LonghornKindBackingImageManager           = "BackingImageManager"
	LonghornKindRecurringJob                  = "RecurringJob"
	LonghornKindSetting                       = "Setting"
	LonghornKindSupportBundle                 = "SupportBundle"
	LonghornKindSystemBackup                  = "SystemBackup"
	LonghornKindSystemRestore                 = "SystemRestore"
	LonghornKindOrphan                        = "Orphan"
	LonghornKindShardGroup                    = "ShardGroup"
	LonghornKindShard                         = "Shard"
	LonghornKindSnapshotGroup                 = "SnapshotGroup"
	LonghornKindInstanceManagerUpgrade        = "InstanceManagerUpgrade"
	LonghornKindInstanceManagerUpgradeControl = "InstanceManagerUpgradeControl"

	LonghornKindBackingImageDataSource = "BackingImageDataSource"

	LonghornKindEngineImageList  = "EngineImageList"
	LonghornKindRecurringJobList = "RecurringJobList"
	LonghornKindSettingList      = "SettingList"
	LonghornKindVolumeList       = "VolumeList"
	LonghornKindBackingImageList = "BackingImageList"
	LonghornKindBackupTargetList = "BackupTargetList"

	KubernetesKindClusterRole           = "ClusterRole"
	KubernetesKindClusterRoleBinding    = "ClusterRoleBinding"
	KubernetesKindConfigMap             = "ConfigMap"
	KubernetesKindDaemonSet             = "DaemonSet"
	KubernetesKindDeployment            = "Deployment"
	KubernetesKindReplicaSet            = "ReplicaSet"
	KubernetesKindReplicationController = "ReplicationController"
	KubernetesKindStatefulSet           = "StatefulSet"
	KubernetesKindCronJob               = "CronJob"
	KubernetesKindJob                   = "Job"
	KubernetesKindPersistentVolume      = "PersistentVolume"
	KubernetesKindPersistentVolumeClaim = "PersistentVolumeClaim"
	KubernetesKindRole                  = "Role"
	KubernetesKindRoleBinding           = "RoleBinding"
	KubernetesKindService               = "Service"
	KubernetesKindServiceAccount        = "ServiceAccount"
	KubernetesKindStorageClass          = "StorageClass"

	KubernetesKindClusterRoleList           = "ClusterRoleList"
	KubernetesKindClusterRoleBindingList    = "ClusterRoleBindingList"
	KubernetesKindConfigMapList             = "ConfigMapList"
	KubernetesKindDaemonSetList             = "DaemonSetList"
	KubernetesKindDeploymentList            = "DeploymentList"
	KubernetesKindPod                       = "Pod"
	KubernetesKindPersistentVolumeList      = "PersistentVolumeList"
	KubernetesKindPersistentVolumeClaimList = "PersistentVolumeClaimList"
	KubernetesKindRoleList                  = "RoleList"
	KubernetesKindRoleBindingList           = "RoleBindingList"
	KubernetesKindServiceList               = "ServiceList"
	KubernetesKindServiceAccountList        = "ServiceAccountList"
	KubernetesKindStorageClassList          = "StorageClassList"

	APIExtensionsKindCustomResourceDefinition = "CustomResourceDefinition"

	APIExtensionsKindCustomResourceDefinitionList = "CustomResourceDefinitionList"

	CRDAPIVersionV1alpha1 = "longhorn.rancher.io/v1alpha1"
	CRDAPIVersionV1beta1  = "longhorn.io/v1beta1"
	CRDAPIVersionV1beta2  = "longhorn.io/v1beta2"
	CurrentCRDAPIVersion  = CRDAPIVersionV1beta2

	InstanceManagerUpgradeControlName = "longhorn-instance-manager-upgrade-control"

	// MinimumLonghornVersionForV2InstanceManagerLiveUpgrade is the oldest
	// Longhorn version that supports upgrading into the V2 instance manager
	// live upgrade feature.
	MinimumLonghornVersionForV2InstanceManagerLiveUpgrade = "v1.12.2"
)

// ECMaxBaseBdevs is the maximum number of base bdevs (k+m) an EC array may have.
// Matches the SPDK bdev_ec compile-time constant EC_MAX_BASE_BDEVS (ISA-L Reed-Solomon
// requires n = k+m <= 255; Longhorn caps it at 32 for operational sanity).
const ECMaxBaseBdevs = 32

// ValidateECParameters validates the erasure-coding parameters shared by sharded
// Volumes (spec.dataLayout) and ShardGroups (spec): k=dataChunks, m=parityChunks,
// and the EC chunk size. Kept in one place so the bounds cannot drift between the
// Volume and ShardGroup admission webhooks.
func ValidateECParameters(dataChunks, parityChunks, stripSizeKB int) error {
	if dataChunks < 1 {
		return fmt.Errorf("dataChunks must be >= 1, got %v", dataChunks)
	}
	if parityChunks < 1 {
		return fmt.Errorf("parityChunks must be >= 1, got %v", parityChunks)
	}
	if dataChunks+parityChunks > ECMaxBaseBdevs {
		return fmt.Errorf("dataChunks (%v) + parityChunks (%v) must be <= %v (Longhorn EC base bdev cap)", dataChunks, parityChunks, ECMaxBaseBdevs)
	}
	if stripSizeKB < 4 || stripSizeKB > 1024 || !isPowerOfTwo(stripSizeKB) {
		return fmt.Errorf("stripSizeKB must be a power of two in [4, 1024], got %v", stripSizeKB)
	}
	return nil
}

// isPowerOfTwo reports whether n is a positive power of two.
func isPowerOfTwo(n int) bool {
	return n > 0 && n&(n-1) == 0
}

const (
	DefaultAPIPort                   = 9500
	DefaultConversionWebhookPort     = 9501
	DefaultAdmissionWebhookPort      = 9502
	DefaultRecoveryBackendServerPort = 9503

	EngineBinaryDirectoryInContainer = "/engine-binaries/"
	EngineBinaryDirectoryOnHost      = "/var/lib/longhorn/engine-binaries/"
	MetadataDirectoryInContainer     = "/metadata/"
	MetadataDirectoryOnHost          = "/var/lib/longhorn/metadata/"
	LVMDevicesDirectoryInContainer   = "/etc/lvm/devices/"
	LVMDevicesDirectoryOnHost        = "/var/lib/longhorn/lvm/devices/"
	ReplicaHostPrefix                = "/host"
	EngineBinaryName                 = "longhorn"

	UnixDomainSocketDirectoryInContainer = "/host/var/lib/longhorn/unix-domain-socket/"
	UnixDomainSocketDirectoryOnHost      = "/var/lib/longhorn/unix-domain-socket/"

	DefaultLogDirectoryOnHost = "/var/lib/longhorn/logs/"

	DefaultControlPath = "/var/lib/longhorn"

	BackingImageManagerDirectory = "/backing-images/"
	BackingImageFileName         = "backing"

	TLSDirectoryInContainer = "/tls-files/"
	TLSSecretName           = "longhorn-grpc-tls"
	TLSCAFile               = "ca.crt"
	TLSCertFile             = "tls.crt"
	TLSKeyFile              = "tls.key"
	TLSPeerName             = "longhorn-backend.longhorn-system"

	DefaultBackupTargetName = "default"

	LonghornNodeKey            = "longhornnode"
	LonghornInstanceManagerKey = "longhorninstancemanager"
	LonghornEngineKey          = "longhornengine"
	LonghornReplicaKey         = "longhornreplica"
	LonghornShardKey           = "longhornshard"
	LonghornShardGroupKey      = "longhornshardgroup"
	LonghornDiskUUIDKey        = "longhorndiskuuid"

	NodeCreateDefaultDiskLabelKey             = "node.longhorn.io/create-default-disk"
	NodeCreateDefaultDiskLabelValueTrue       = "true"
	NodeCreateDefaultDiskLabelValueConfig     = "config"
	NodeDisableV2DataEngineLabelKey           = "node.longhorn.io/disable-v2-data-engine"
	NodeDisableV2DataEngineLabelKeyTrue       = "true"
	NodeV2DataEngineInitiatorOnlyLabelKey     = "node.longhorn.io/v2-data-engine-initiator-only"
	NodeV2DataEngineInitiatorOnlyLabelTrue    = "true"
	KubeNodeDefaultDiskConfigAnnotationKey    = "node.longhorn.io/default-disks-config"
	KubeNodeDefaultNodeTagConfigAnnotationKey = "node.longhorn.io/default-node-tags"

	LastAppliedTolerationAnnotationKeySuffix        = "last-applied-tolerations"
	BackingImageManagerStartedAtAnnotationKeySuffix = "backing-image-manager-started-at"

	ConfigMapResourceVersionKey = "configmap-resource-version"
	UpdateSettingFromLonghorn   = "update-setting-from-longhorn"

	V2InstanceManagerLiveUpgradeUnsupported = "v2-instance-manager-live-upgrade-unsupported"

	DeleteCustomResourceOnly = "delete-custom-resource-only"

	// annotations to note that deleting backup target is by Longhorn during uninstalling.
	DeleteBackupTargetFromLonghorn = "delete-backup-target-from-longhorn"
	DeleteEngineImageFromLonghorn  = "delete-engine-image-from-longhorn"
	DeleteNodeFromLonghorn         = "delete-node-from-longhorn"

	KubernetesStatusLabel = "KubernetesStatus"

	RecurringJobLabel = "RecurringJob"

	VolumeRecurringJobInfoLabel     = "VolumeRecurringJobInfo"
	VolumeRecurringJobRestorePrefix = "restored-recurring-job-"

	LonghornLabelKeyPrefix = "longhorn.io"

	LonghornLabelRecurringJobKeyPrefixFmt = "recurring-%s.longhorn.io"
	LonghornLabelVolumeSettingKeyPrefix   = "setting.longhorn.io"

	LonghornLabelEngineImage                     = "engine-image"
	LonghornLabelInstanceManager                 = "instance-manager"
	LonghornLabelInstanceManagerUpgrade          = "instance-manager-upgrade"
	LonghornLabelNode                            = "node"
	LonghornLabelDiskUUID                        = "disk-uuid"
	LonghornLabelInstanceManagerType             = "instance-manager-type"
	LonghornLabelInstanceManagerImage            = "instance-manager-image"
	LonghornLabelVolume                          = "longhornvolume"
	LonghornLabelVolumeEncrypted                 = "volume-encrypted"
	LonghornLabelV2EncryptedVolumeWithLuksHeader = "v2-encrypted-volume-with-luks-header"
	LonghornLabelShardGroup                      = "shardgroup"
	LonghornLabelShareManager                    = "share-manager"
	LonghornLabelShareManagerImage               = "share-manager-image"
	LonghornLabelShareManagerConfigMap           = "share-manager-configmap"
	LonghornLabelBackingImage                    = "backing-image"
	LonghornLabelBackingImageManager             = "backing-image-manager"
	LonghornLabelManagedBy                       = "managed-by"
	LonghornLabelSnapshotForCloningVolume        = "for-cloning-volume"
	LonghornLabelSnapshotGroup                   = "snapshot-group"
	LonghornLabelSnapshotGroupHooked             = "snapshot-group-hooked"
	LonghornLabelSnapshotGroupCSIType            = "snapshot-group-csi-type"
	LonghornLabelSnapshotGroupUID                = "snapshot-group-uid"
	LonghornLabelBackingImageDataSource          = "backing-image-data-source"
	LonghornLabelBackupTarget                    = "backup-target"
	LonghornLabelBackupVolume                    = "backup-volume"
	LonghornLabelRecurringJob                    = "job"
	LonghornLabelRecurringJobGroup               = "job-group"
	LonghornLabelRecurringJobSource              = "source"
	LonghornLabelRecurringJobRunName             = "run-name"
	LonghornLabelOrphan                          = "orphan"
	LonghornLabelOrphanType                      = "orphan-type"
	LonghornLabelRecoveryBackend                 = "recovery-backend"
	LonghornLabelCRDAPIVersion                   = "crd-api-version"
	LonghornLabelVolumeAccessMode                = "volume-access-mode"
	LonghornLabelFollowGlobalSetting             = "follow-global-setting"
	LonghornLabelSystemRestore                   = "system-restore"
	LonghornLabelLastSkippedSystemRestore        = "last-skipped-system-restored"
	LonghornLabelLastSkippedSystemRestoreAt      = "last-skipped-system-restored-at"
	LonghornLabelLastSystemRestore               = "last-system-restored"
	LonghornLabelLastSystemRestoreAt             = "last-system-restored-at"
	LonghornLabelLastSystemRestoreBackup         = "last-system-restored-backup"
	LonghornLabelDataEngine                      = "data-engine"
	LonghornLabelVersion                         = "version"
	LonghornLabelAdmissionWebhook                = "admission-webhook"
	LonghornLabelConversionWebhook               = "conversion-webhook"

	LonghornRecoveryBackendServiceName = "longhorn-recovery-backend"

	LonghornLabelValueEnabled = "enabled"
	LonghornLabelValueIgnored = "ignored"

	LonghornLabelExportFromVolume                 = "export-from-volume"
	LonghornLabelSnapshotForExportingBackingImage = "for-exporting-backing-image"

	// LonghornLabelCloneSourceVolume is stamped on all clone target volumes
	// (both full-copy and linked-clone) to enable efficient lookups by source volume name.
	LonghornLabelCloneSourceVolume = "clone-source-volume"

	// LonghornLabelLinkedCloneSourceSnapshot is stamped on linked-clone volumes to
	// enable efficient index-based lookups by source snapshot name.
	LonghornLabelLinkedCloneSourceSnapshot = "linked-clone-source-snapshot"
	// LonghornLabelLinkedCloneSrcReplica is stamped on linked-clone replicas to
	// enable efficient index-based lookups by source replica name.
	LonghornLabelLinkedCloneSrcReplica = "linked-clone-src-replica"
	// LonghornLabelLegacyLinkedClone marks linked-clone volumes created with
	// the old (pre-entrypoint) architecture. These volumes only support
	// attach, detach, deletion, and backup creation.
	LonghornLabelLegacyLinkedClone = "legacy-linked-clone"

	KubernetesFailureDomainRegionLabelKey = "failure-domain.beta.kubernetes.io/region"
	KubernetesFailureDomainZoneLabelKey   = "failure-domain.beta.kubernetes.io/zone"
	KubernetesTopologyRegionLabelKey      = "topology.kubernetes.io/region"
	KubernetesTopologyZoneLabelKey        = "topology.kubernetes.io/zone"

	KubernetesCSINodeStageSecretNameKey      = "csi.storage.k8s.io/node-stage-secret-name"
	KubernetesCSINodeStageSecretNamespaceKey = "csi.storage.k8s.io/node-stage-secret-namespace"

	KubernetesClusterAutoscalerSafeToEvictKey = "cluster-autoscaler.kubernetes.io/safe-to-evict"

	LonghornDriverName = "driver.longhorn.io"

	DefaultDiskPrefix = "default-disk-"

	DeprecatedProvisionerName           = "rancher.io/longhorn"
	DepracatedDriverName                = "io.rancher.longhorn"
	DefaultStorageClassConfigMapName    = "longhorn-storageclass"
	DefaultDefaultSettingConfigMapName  = "longhorn-default-setting"
	DefaultDefaultResourceConfigMapName = "longhorn-default-resource"
	DefaultStorageClassName             = "longhorn"
	ControlPlaneName                    = "longhorn-manager"

	DefaultRecurringJobConcurrency = 10

	PVAnnotationLonghornVolumeSchedulingError = "longhorn.io/volume-scheduling-error"

	// ShardAnnotationIntentionalDelete marks a Shard CR whose deletion is admin-driven
	// (kubectl delete, eviction, drain) rather than caused by a real failure. The
	// ShardGroup controller force-fails the slot via ShardGroupShardForceFail and
	// records the slot in ShardGroup.Status.IntentionalDeleteSlots so the replacement
	// Shard CR bypasses the failure-recovery debounce.
	ShardAnnotationIntentionalDelete = "longhorn.io/intentional-delete"

	// SnapshotGroupAnnotationTerminalPhase records the outcome (Ready or
	// Failed) when a SnapshotGroup reaches a terminal phase. It is the restore
	// guard: restores that strip status still preserve annotations, so when
	// the annotation records an outcome the phase does not show, the
	// controller restores the annotated phase instead of taking new snapshots.
	SnapshotGroupAnnotationTerminalPhase = "longhorn.io/snapshot-group-terminal-phase"
	// SnapshotGroupAnnotationTerminalError records why a SnapshotGroup
	// failed. It is written in the same update as the terminal-phase
	// annotation, so the reason survives whenever the phase does: a status
	// write lost to a conflict or a crash, and a restore that strips status.
	SnapshotGroupAnnotationTerminalError = "longhorn.io/snapshot-group-terminal-error"

	// SnapshotGroupAnnotationBackupsCompleted freezes the outcome of a
	// bak-type CSI volume group snapshot. The CSI handler stamps it the first
	// time it observes every member backup Completed; from then on the group
	// is reported ready without reading live backup state. The value is a
	// JSON map of member snapshot name to backup name; member snapshot
	// handles fall back to it, so a backup deleted after completion does not
	// change them.
	SnapshotGroupAnnotationBackupsCompleted = "longhorn.io/snapshot-group-backups-completed"

	// SnapshotGroupAnnotationCSIParameters records the class parameters a
	// CSI-created group was created with. A create retry for the existing
	// name compares against it and rejects different parameters, as the CSI
	// spec requires.
	SnapshotGroupAnnotationCSIParameters = "longhorn.io/snapshot-group-csi-parameters"

	// SnapshotGroupCSITypeBackup is the LonghornLabelSnapshotGroupCSIType
	// value the CSI driver stamps on a group it backs up after the snapshots;
	// it matches the CSI driver's "bak" snapshot type.
	SnapshotGroupCSITypeBackup = "bak"

	// SnapshotGroupCSIParameterHooks and SnapshotGroupCSIParameterDeadlineSeconds
	// are the VolumeGroupSnapshotClass parameter keys the CSI plugin maps to
	// spec.hooks and spec.deadlineSeconds.
	SnapshotGroupCSIParameterHooks           = "hooks"
	SnapshotGroupCSIParameterDeadlineSeconds = "deadlineSeconds"

	// SnapshotGroupMaxMemberCount caps the members of one SnapshotGroup, which
	// also keeps the auto-attach of detached member volumes bounded.
	SnapshotGroupMaxMemberCount = 64

	// SnapshotGroupDefaultDeadlineSeconds is set by the mutating webhook when
	// spec.deadlineSeconds is omitted or 0. The CRD schema declares no default
	// because the default depends on whether the group has hooks; this is the
	// value for groups without hooks.
	SnapshotGroupDefaultDeadlineSeconds = 300
	// SnapshotGroupHookedDefaultDeadlineSeconds is the default for a hooked
	// group. It is shorter than SnapshotGroupDefaultDeadlineSeconds because a
	// hooked group never waits for auto-attach (admission requires running
	// pods, so member volumes are already attached), and the deadline also
	// bounds how long the application stays paused, so failing fast is
	// preferable to a long freeze.
	SnapshotGroupHookedDefaultDeadlineSeconds = 60
	// SnapshotGroupMinDeadlineSeconds and SnapshotGroupMaxDeadlineSeconds
	// mirror the CRD schema bounds on spec.deadlineSeconds.
	SnapshotGroupMinDeadlineSeconds = 10
	SnapshotGroupMaxDeadlineSeconds = 3600

	// Longhorn ships the hook executor's ClusterRole but never binds it. A
	// namespace admin grants exec access by applying a RoleBinding in the
	// application namespace that binds the ClusterRole to the executor's
	// ServiceAccount in the Longhorn namespace. SnapshotGroup admission
	// checks the grant and prints the manifest when it is missing.
	HookExecutorClusterRoleName    = "longhorn-hook-executor"
	HookExecutorRoleBindingName    = "longhorn-hook-executor"
	HookExecutorServiceAccountName = "longhorn-hook-executor"

	CniNetworkNone           = ""
	StorageNetworkInterface  = "lhnet1" // Data plane network
	EndpointNetworkInterface = "lhnet2" // RWX volume nfs server endpoint

	KubeAPIQPS   = 50
	KubeAPIBurst = 100

	CSISidecarMetricsPort         = 8000
	CSISidecarPortNameAttacher    = "csi-attacher"
	CSISidecarPortNameProvisioner = "csi-provisioner"
	CSISidecarPortNameResizer     = "csi-resizer"
	CSISidecarPortNameSnapshotter = "csi-snapshotter"
)

const (
	RecurringJobParameterFullBackupInterval = "full-backup-interval"
	RecurringJobParameterVolumeBackupPolicy = "volume-backup-policy"
)

const (
	KubernetesMinVersion = "v1.18.0"
)

const (
	EnvNodeName            = "NODE_NAME"
	EnvPodName             = "POD_NAME"
	EnvPodNamespace        = "POD_NAMESPACE"
	EnvPodIP               = "POD_IP"
	EnvServiceAccount      = "SERVICE_ACCOUNT"
	EnvDataEngine          = "DATA_ENGINE"
	EnvTZ                  = "TZ"
	EnvDistro              = "LONGHORN_DISTRO"
	EnvKubeletRootDir      = "KUBELET_ROOT_DIR"
	EnvRecurringJobRunName = "JOB_NAME"

	BackupStoreTypeS3     = "s3"
	BackupStoreTypeCIFS   = "cifs"
	BackupStoreTypeNFS    = "nfs"
	BackupStoreTypeAZBlob = "azblob"

	AWSIAMRoleAnnotation = "iam.amazonaws.com/role"
	AWSIAMRoleArn        = "AWS_IAM_ROLE_ARN"
	AWSAccessKey         = "AWS_ACCESS_KEY_ID"
	AWSSecretKey         = "AWS_SECRET_ACCESS_KEY"
	AWSEndPoint          = "AWS_ENDPOINTS"
	AWSCert              = "AWS_CERT"

	CIFSUsername = "CIFS_USERNAME"
	CIFSPassword = "CIFS_PASSWORD"

	AZBlobAccountName = "AZBLOB_ACCOUNT_NAME"
	AZBlobAccountKey  = "AZBLOB_ACCOUNT_KEY"
	AZBlobEndpoint    = "AZBLOB_ENDPOINT"
	AZBlobCert        = "AZBLOB_CERT"

	HTTPSProxy = "HTTPS_PROXY"
	HTTPProxy  = "HTTP_PROXY"
	NOProxy    = "NO_PROXY"

	VirtualHostedStyle = "VIRTUAL_HOSTED_STYLE"

	// BackupEncryptionKeyField is the data field of the backup encryption Secret that holds the
	// base64-encoded 32-byte key.
	BackupEncryptionKeyField = "LONGHORN_BACKUP_ENCRYPTION_KEY"

	AWSSignAcceptEncoding = "AWS_SIGN_ACCEPT_ENCODING"

	OptionFromBackup          = "fromBackup"
	OptionNumberOfReplicas    = "numberOfReplicas"
	OptionStaleReplicaTimeout = "staleReplicaTimeout"
	OptionBaseImage           = "baseImage"
	OptionFrontend            = "frontend"
	OptionDiskSelector        = "diskSelector"
	OptionNodeSelector        = "nodeSelector"

	// DefaultStaleReplicaTimeout in minutes. 48h by default
	DefaultStaleReplicaTimeout = "2880"

	ImageChecksumNameLength             = 8
	InstanceManagerSuffixChecksumLength = 32
)

const (
	DataPlaneIPFamilyDefault = ""
	DataPlaneIPFamilyIPv4    = "ipv4"
	DataPlaneIPFamilyIPv6    = "ipv6"
)

// SettingsRelatedToVolume should match the items in datastore.GetLabelsForVolumesFollowsGlobalSettings
//
//	TODO: May need to add the data locality check
var SettingsRelatedToVolume = map[string]string{
	string(SettingNameReplicaAutoBalance):                  LonghornLabelValueIgnored,
	string(SettingNameSnapshotDataIntegrity):               LonghornLabelValueIgnored,
	string(SettingNameRemoveSnapshotsDuringFilesystemTrim): LonghornLabelValueIgnored,
}

type NotFoundError struct {
	Name string
}

func (e *NotFoundError) Error() string {
	return fmt.Sprintf("cannot find %v", e.Name)
}

type ErrorInvalidState struct {
	Reason string
}

func (e *ErrorInvalidState) Error() string {
	return fmt.Sprintf("current state prevents this: %v", e.Reason)
}

const (
	engineSuffix    = "-e"
	replicaSuffix   = "-r"
	recurringSuffix = "-c"

	engineImagePrefix          = "ei-"
	instanceManagerImagePrefix = "imi-"
	shareManagerImagePrefix    = "smi-"
	backingImageManagerPrefix  = "bim-"
	orphanPrefix               = "orphan-"

	BackingImageDataSourcePodNamePrefix = "backing-image-ds-"

	shareManagerPrefix    = "share-manager-"
	recoveryBackendPrefix = "recovery-backend-"
	instanceManagerPrefix = "instance-manager-"
	engineManagerPrefix   = instanceManagerPrefix + "e-"
	replicaManagerPrefix  = instanceManagerPrefix + "r-"
)

func GenerateEngineNameForVolume(vName, currentEngineName string) string {
	if currentEngineName == "" {
		return vName + engineSuffix + "-" + "0"
	}
	parts := strings.Split(currentEngineName, "-")
	suffix, err := strconv.Atoi(parts[len(parts)-1])
	if err != nil {
		return vName + engineSuffix + "-" + "1"
	}
	return vName + engineSuffix + "-" + strconv.Itoa(suffix+1)
}

func GenerateEngineFrontendNameForVolume(vName, currentEngineFrontendName string) string {
	if currentEngineFrontendName == "" {
		return vName + "-ef-0"
	}
	parts := strings.Split(currentEngineFrontendName, "-")
	suffix, err := strconv.Atoi(parts[len(parts)-1])
	if err != nil {
		return vName + "-ef-1"
	}
	return vName + "-ef-" + strconv.Itoa(suffix+1)
}

func GenerateReplicaNameForVolume(vName string) string {
	return vName + replicaSuffix + "-" + util.RandomID()
}

func GetCronJobNameForRecurringJob(name string) string {
	return name + recurringSuffix
}

func GetCronJobNameForVolumeAndJob(vName, job string) string {
	return vName + "-" + job + recurringSuffix
}

func GetAPIServerAddressFromIP(ip string) string {
	return net.JoinHostPort(ip, strconv.Itoa(DefaultAPIPort))
}

func GetDefaultManagerURL() string {
	return "http://longhorn-backend:" + strconv.Itoa(DefaultAPIPort) + "/v1"
}

func GetImageCanonicalName(image string) string {
	return strings.ReplaceAll(strings.ReplaceAll(image, ":", "-"), "/", "-")
}

func GetEngineBinaryDirectoryOnHostForImage(image string) string {
	cname := GetImageCanonicalName(image)
	return filepath.Join(EngineBinaryDirectoryOnHost, cname)
}

func GetEngineBinaryDirectoryForEngineManagerContainer(image string) string {
	cname := GetImageCanonicalName(image)
	return filepath.Join(EngineBinaryDirectoryInContainer, cname)
}

func GetEngineBinaryDirectoryForReplicaManagerContainer(image string) string {
	cname := GetImageCanonicalName(image)
	return filepath.Join(filepath.Join(ReplicaHostPrefix, EngineBinaryDirectoryOnHost), cname)
}

func EngineBinaryExistOnHostForImage(image string) (bool, error) {
	engineBinaryPath := filepath.Join(GetEngineBinaryDirectoryOnHostForImage(image), "longhorn")
	st, err := os.Stat(engineBinaryPath)
	if err != nil {
		return false, err
	}
	if st.IsDir() {
		return false, errors.Errorf("expected %s to be a file, but it is a directory", engineBinaryPath)
	}
	return true, nil
}

func GetBackingImageManagerName(image, diskUUID string) string {
	return backingImageManagerPrefix + util.GetStringChecksumSHA224(strings.TrimSpace(fmt.Sprintf("%s-%s", image, diskUUID)))
}

func GetBackingImageDirectoryName(backingImageName, backingImageUUID string) string {
	return fmt.Sprintf("%s-%s", backingImageName, backingImageUUID)
}

func GetBackingImageManagerDirectoryOnHost(diskPath string) string {
	return filepath.Join(diskPath, BackingImageManagerDirectory)
}

func GetBackingImageDirectoryOnHost(diskPath, backingImageName, backingImageUUID string) string {
	return filepath.Join(GetBackingImageManagerDirectoryOnHost(diskPath), GetBackingImageDirectoryName(backingImageName, backingImageUUID))
}

func GetBackingImagePathForReplicaManagerContainer(diskPath, backingImageName, backingImageUUID string) string {
	return filepath.Join(ReplicaHostPrefix, GetBackingImageDirectoryOnHost(diskPath, backingImageName, backingImageUUID), BackingImageFileName)
}

var (
	LonghornSystemKey = "longhorn"
)

func GetLonghornLabelKey(name string) string {
	return fmt.Sprintf("%s/%s", LonghornLabelKeyPrefix, name)
}

func GetBaseLabelsForSystemManagedComponent() map[string]string {
	return map[string]string{GetLonghornLabelKey(LonghornLabelManagedBy): ControlPlaneName}
}

func GetLonghornLabelComponentKey() string {
	return GetLonghornLabelKey("component")
}

func GetLonghornLabelCRDAPIVersionKey() string {
	return GetLonghornLabelKey(LonghornLabelCRDAPIVersion)
}

func GetManagerLabels() map[string]string {
	return map[string]string{
		"app": LonghornManagerDaemonSetName,
	}
}

func GetAdmissionWebhookLabel() map[string]string {
	return map[string]string{
		GetLonghornLabelKey(LonghornLabelAdmissionWebhook): AdmissionWebhookServiceName,
	}
}

func GetRecoveryBackendLabel() map[string]string {
	return map[string]string{
		GetLonghornLabelKey(LonghornLabelRecoveryBackend): LonghornRecoveryBackendServiceName,
	}
}

func GetConversionWebhookLabel() map[string]string {
	return map[string]string{
		GetLonghornLabelKey(LonghornLabelConversionWebhook): ConversionWebhookServiceName,
	}
}

func GetEngineImageLabels(engineImageName string) map[string]string {
	labels := GetBaseLabelsForSystemManagedComponent()
	labels[GetLonghornLabelComponentKey()] = LonghornLabelEngineImage
	labels[GetLonghornLabelKey(LonghornLabelEngineImage)] = engineImageName
	return labels
}

// GetEIDaemonSetLabelSelector returns labels for engine image daemonset's Spec.Selector.MatchLabels
func GetEIDaemonSetLabelSelector(engineImageName string) map[string]string {
	labels := make(map[string]string)
	labels[GetLonghornLabelComponentKey()] = LonghornLabelEngineImage
	labels[GetLonghornLabelKey(LonghornLabelEngineImage)] = engineImageName
	return labels
}

func GetInstanceManagerLabels(node, imImage string, imType longhorn.InstanceManagerType, dataEngine longhorn.DataEngineType) map[string]string {
	labels := GetBaseLabelsForSystemManagedComponent()
	labels[GetLonghornLabelComponentKey()] = LonghornLabelInstanceManager
	labels[GetLonghornLabelKey(LonghornLabelInstanceManagerType)] = string(imType)

	if node != "" {
		labels[GetLonghornLabelKey(LonghornLabelNode)] = node
	}
	if imImage != "" {
		labels[GetLonghornLabelKey(LonghornLabelInstanceManagerImage)] = GetInstanceManagerImageChecksumName(GetImageCanonicalName(imImage))
	}
	if dataEngine != "" && dataEngine != longhorn.DataEngineTypeAll {
		labels[GetLonghornLabelKey(LonghornLabelDataEngine)] = string(dataEngine)
	}

	return labels
}

func GetInstanceManagerUpgradeLabels(node string) map[string]string {
	labels := GetBaseLabelsForSystemManagedComponent()
	labels[GetLonghornLabelComponentKey()] = LonghornLabelInstanceManagerUpgrade
	if node != "" {
		labels[GetLonghornLabelKey(LonghornLabelNode)] = node
	}
	return labels
}

func GetInstanceManagerComponentLabel() map[string]string {
	return map[string]string{
		GetLonghornLabelComponentKey(): LonghornLabelInstanceManager,
	}
}

func GetShareManagerComponentLabel() map[string]string {
	return map[string]string{
		GetLonghornLabelComponentKey(): LonghornLabelShareManager,
	}
}

func GetShareManagerInstanceLabel(name string) map[string]string {
	labels := GetBaseLabelsForSystemManagedComponent()
	labels[GetLonghornLabelKey(LonghornLabelShareManager)] = name
	return labels
}

func GetShareManagerLabels(name, image string) map[string]string {
	labels := GetBaseLabelsForSystemManagedComponent()
	labels[GetLonghornLabelComponentKey()] = LonghornLabelShareManager

	if name != "" {
		labels[GetLonghornLabelKey(LonghornLabelShareManager)] = name
	}

	if image != "" {
		labels[GetLonghornLabelKey(LonghornLabelShareManagerImage)] = GetShareManagerImageChecksumName(GetImageCanonicalName(image))
	}

	return labels
}

func GetShareManagerConfigMapLabels(name string) map[string]string {
	labels := GetBaseLabelsForSystemManagedComponent()
	labels[GetLonghornLabelKey(LonghornLabelShareManager)] = name
	labels[GetLonghornLabelComponentKey()] = LonghornLabelShareManagerConfigMap
	return labels
}

func GetCronJobLabels(job *longhorn.RecurringJobSpec) map[string]string {
	labels := GetBaseLabelsForSystemManagedComponent()
	labels[fmt.Sprintf(LonghornLabelRecurringJobKeyPrefixFmt, LonghornLabelRecurringJob)] = job.Name
	return labels
}

func GetBackingImageLabels() map[string]string {
	labels := GetBaseLabelsForSystemManagedComponent()
	labels[GetLonghornLabelComponentKey()] = LonghornLabelBackingImage
	return labels
}

func GetBackingImageWithBackupTargetLabels(backupTargetName, backingImageName string) map[string]string {
	return map[string]string{
		LonghornLabelBackingImage: backingImageName,
		LonghornLabelBackupTarget: backupTargetName,
	}
}

func GetBackingImageManagerLabels(nodeID, diskUUID string) map[string]string {
	labels := GetBaseLabelsForSystemManagedComponent()
	labels[GetLonghornLabelComponentKey()] = LonghornLabelBackingImageManager
	if diskUUID != "" {
		labels[GetLonghornLabelKey(LonghornLabelDiskUUID)] = diskUUID
	}
	if nodeID != "" {
		labels[GetLonghornLabelKey(LonghornLabelNode)] = nodeID
	}
	return labels
}

func GetBackingImageDataSourceLabels(name, nodeID, diskUUID string) map[string]string {
	labels := GetBaseLabelsForSystemManagedComponent()
	labels[GetLonghornLabelComponentKey()] = LonghornLabelBackingImageDataSource
	if name != "" {
		labels[GetLonghornLabelKey(LonghornLabelBackingImageDataSource)] = name
	}
	if diskUUID != "" {
		labels[GetLonghornLabelKey(LonghornLabelDiskUUID)] = diskUUID
	}
	if nodeID != "" {
		labels[GetLonghornLabelKey(LonghornLabelNode)] = nodeID
	}
	return labels
}

func GetBackupVolumeWithBackupTargetLabels(backupTargetName, volumeName string) map[string]string {
	return map[string]string{
		LonghornLabelBackupVolume: volumeName,
		LonghornLabelBackupTarget: backupTargetName,
	}
}

func GetBackupTargetLabels(backupTargetName string) map[string]string {
	return map[string]string{
		LonghornLabelBackupTarget: backupTargetName,
	}
}

func GetBackupVolumeLabels(volumeName string) map[string]string {
	return map[string]string{
		LonghornLabelBackupVolume: volumeName,
	}
}

func GetVolumeLabels(volumeName string) map[string]string {
	return map[string]string{
		LonghornLabelVolume: volumeName,
	}
}

func GetShardGroupLabels(shardGroupName string) map[string]string {
	return map[string]string{
		LonghornLabelShardGroup: shardGroupName,
	}
}

// GetCloneSourceVolumeLabel returns the label map used to stamp any clone target
// volume (both full-copy and linked-clone) with its source volume name.
func GetCloneSourceVolumeLabel(srcVolumeName string) map[string]string {
	return map[string]string{
		GetLonghornLabelKey(LonghornLabelCloneSourceVolume): srcVolumeName,
	}
}

// GetLinkedCloneSourceSnapshotLabel returns the label map used to stamp a linked-clone
// volume with its source snapshot name, enabling efficient index-based lookups.
func GetLinkedCloneSourceSnapshotLabel(srcSnapshotName string) map[string]string {
	return map[string]string{
		GetLonghornLabelKey(LonghornLabelLinkedCloneSourceSnapshot): srcSnapshotName,
	}
}

// GetLinkedCloneSrcReplicaLabel returns the label map used to stamp a linked-clone
// replica with its source replica name, enabling efficient index-based lookups.
func GetLinkedCloneSrcReplicaLabel(srcReplicaName string) map[string]string {
	return map[string]string{
		GetLonghornLabelKey(LonghornLabelLinkedCloneSrcReplica): srcReplicaName,
	}
}

// GetLegacyLinkedCloneLabel returns the label map marking a volume as a legacy
// linked-clone (pre-entrypoint architecture).
func GetLegacyLinkedCloneLabel() map[string]string {
	return map[string]string{
		GetLonghornLabelKey(LonghornLabelLegacyLinkedClone): "true",
	}
}

// IsLegacyLinkedCloneVolume returns true if the volume is marked as a legacy linked-clone.
func IsLegacyLinkedCloneVolume(vol *longhorn.Volume) bool {
	return vol.Labels[GetLonghornLabelKey(LonghornLabelLegacyLinkedClone)] == "true"
}

func GetRecurringJobLabelKeyByType(name string, isGroup bool) string {
	if isGroup {
		return GetRecurringJobLabelKey(LonghornLabelRecurringJobGroup, name)
	}
	return GetRecurringJobLabelKey(LonghornLabelRecurringJob, name)
}

func GetRecurringJobLabelKey(labelType, recurringJobName string) string {
	prefix := fmt.Sprintf(LonghornLabelRecurringJobKeyPrefixFmt, labelType)
	return fmt.Sprintf("%s/%s", prefix, recurringJobName)
}

// GetRecurringJobSourceLabelKey returns "recurring-job.longhorn.io/source"
func GetRecurringJobSourceLabelKey() string {
	prefix := fmt.Sprintf(LonghornLabelRecurringJobKeyPrefixFmt, LonghornLabelRecurringJob)
	return fmt.Sprintf("%s/%s", prefix, LonghornLabelRecurringJobSource)
}

func GetRecurringJobLabelValueMap(labelType, recurringJobName string) map[string]string {
	return map[string]string{
		GetRecurringJobLabelKey(labelType, recurringJobName): LonghornLabelValueEnabled,
	}
}

// GetRecurringJobRunNameLabelKey returns "recurring-job.longhorn.io/run-name"
func GetRecurringJobRunNameLabelKey() string {
	prefix := fmt.Sprintf(LonghornLabelRecurringJobKeyPrefixFmt, LonghornLabelRecurringJob)
	return fmt.Sprintf("%s/%s", prefix, LonghornLabelRecurringJobRunName)
}

// IsRecurringJobLabel checks if the given key is a recurring job label.
func IsRecurringJobLabel(key string) bool {
	if IsRecurringJobSourceLabel(key) {
		return false
	}

	jobPrefix := fmt.Sprintf(LonghornLabelRecurringJobKeyPrefixFmt, LonghornLabelRecurringJob)
	groupPrefix := fmt.Sprintf(LonghornLabelRecurringJobKeyPrefixFmt, LonghornLabelRecurringJobGroup)
	return strings.HasPrefix(key, jobPrefix) || strings.HasPrefix(key, groupPrefix)
}

// IsRecurringJobSourceLabel checks if the given key is the recurring job source label.
func IsRecurringJobSourceLabel(key string) bool {
	return key == GetRecurringJobSourceLabelKey()
}

func GetOrphanLabelsForOrphanedDirectory(nodeID, diskUUID string) map[string]string {
	labels := GetBaseLabelsForSystemManagedComponent()
	labels[GetLonghornLabelComponentKey()] = LonghornLabelOrphan
	labels[LonghornNodeKey] = nodeID
	labels[GetLonghornLabelKey(LonghornLabelOrphanType)] = string(longhorn.OrphanTypeReplicaData)
	return labels
}

func GetOrphanLabelsForOrphanedEngineInstance(nodeID, instanceManager, engineName string) map[string]string {
	labels := GetBaseLabelsForSystemManagedComponent()
	labels[GetLonghornLabelComponentKey()] = LonghornLabelOrphan
	labels[LonghornNodeKey] = nodeID
	labels[LonghornInstanceManagerKey] = instanceManager
	labels[LonghornEngineKey] = engineName
	labels[GetLonghornLabelKey(LonghornLabelOrphanType)] = string(longhorn.OrphanTypeEngineInstance)
	return labels
}

func GetOrphanLabelsForOrphanedReplicaInstance(nodeID, instanceManager, replicaName string) map[string]string {
	labels := GetBaseLabelsForSystemManagedComponent()
	labels[GetLonghornLabelComponentKey()] = LonghornLabelOrphan
	labels[LonghornNodeKey] = nodeID
	labels[LonghornInstanceManagerKey] = instanceManager
	labels[LonghornReplicaKey] = replicaName
	labels[GetLonghornLabelKey(LonghornLabelOrphanType)] = string(longhorn.OrphanTypeReplicaInstance)
	return labels
}

func GetOrphanLabelsForOrphanedShardInstance(nodeID, instanceManager, shardName string) map[string]string {
	labels := GetBaseLabelsForSystemManagedComponent()
	labels[GetLonghornLabelComponentKey()] = LonghornLabelOrphan
	labels[LonghornNodeKey] = nodeID
	labels[LonghornInstanceManagerKey] = instanceManager
	labels[LonghornShardKey] = shardName
	labels[GetLonghornLabelKey(LonghornLabelOrphanType)] = string(longhorn.OrphanTypeShardInstance)
	return labels
}

func GetOrphanLabelsForOrphanedShardGroupInstance(nodeID, instanceManager, shardGroupName string) map[string]string {
	labels := GetBaseLabelsForSystemManagedComponent()
	labels[GetLonghornLabelComponentKey()] = LonghornLabelOrphan
	labels[LonghornNodeKey] = nodeID
	labels[LonghornInstanceManagerKey] = instanceManager
	labels[LonghornShardGroupKey] = shardGroupName
	labels[GetLonghornLabelKey(LonghornLabelOrphanType)] = string(longhorn.OrphanTypeShardGroupInstance)
	return labels
}

func GetRecoveryBackendConfigMapLabels() map[string]string {
	labels := GetBaseLabelsForSystemManagedComponent()
	labels[GetLonghornLabelComponentKey()] = LonghornLabelRecoveryBackend
	return labels
}

func GetSystemRestoreInProgressLabel() map[string]string {
	return map[string]string{
		GetSystemRestoreLabelKey(): string(longhorn.SystemRestoreStateInProgress),
	}
}

func GetSystemRestoreLabelKey() string {
	return GetLonghornLabelKey(LonghornLabelSystemRestore)
}

func GetLastSystemRestoreLabelKey() string {
	return GetLonghornLabelKey(LonghornLabelLastSystemRestore)
}

func GetLastSystemRestoreAtLabelKey() string {
	return GetLonghornLabelKey(LonghornLabelLastSystemRestoreAt)
}

func GetLastSkippedSystemRestoreLabelKey() string {
	return GetLonghornLabelKey(LonghornLabelLastSkippedSystemRestore)
}

func GetLastSkippedSystemRestoreAtLabelKey() string {
	return GetLonghornLabelKey(LonghornLabelLastSkippedSystemRestoreAt)
}

func GetLastSystemRestoreBackupLabelKey() string {
	return GetLonghornLabelKey(LonghornLabelLastSystemRestoreBackup)
}

func GetVersionLabelKey() string {
	return GetLonghornLabelKey(LonghornLabelVersion)
}

func GetRegionAndZone(labels map[string]string) (string, string) {
	region := ""
	zone := ""
	if v, ok := labels[KubernetesTopologyRegionLabelKey]; ok {
		region = v
	}
	if v, ok := labels[KubernetesTopologyZoneLabelKey]; ok {
		zone = v
	}
	return region, zone
}

func GetEngineImageChecksumName(image string) string {
	return engineImagePrefix + util.GetStringChecksum(strings.TrimSpace(image))[:ImageChecksumNameLength]
}

func GetInstanceManagerImageChecksumName(image string) string {
	return instanceManagerImagePrefix + util.GetStringChecksum(strings.TrimSpace(image))[:ImageChecksumNameLength]
}

func GetShareManagerImageChecksumName(image string) string {
	return shareManagerImagePrefix + util.GetStringChecksum(strings.TrimSpace(image))[:ImageChecksumNameLength]
}

const (
	// SnapshotGroupMemberSnapshotNameSuffixLength is the number of random
	// characters after the group name in a member snapshot name.
	SnapshotGroupMemberSnapshotNameSuffixLength = 8

	// SnapshotGroupNameMaxLength bounds the group name at admission so every
	// member name fits 63 characters by construction - the label-value
	// bound (the group name is stamped verbatim as the value of the
	// longhorn.io/snapshot-group label on every member), minus the 1-character
	// separator and the random suffix. No truncation happens anywhere.
	SnapshotGroupNameMaxLength = 63 - 1 - SnapshotGroupMemberSnapshotNameSuffixLength
)

// GenerateSnapshotGroupMemberSnapshotName generates a member Snapshot name:
// the group name plus a random suffix, stamped into spec.members once at
// admission. The name must not repeat when a group name is reused, or a new
// group could adopt a leftover member of an earlier deleted group with the
// same name; a random name per group prevents that in practice, the same
// way member backups are named, and the Ready transition also rejects
// members created before the group.
func GenerateSnapshotGroupMemberSnapshotName(groupName string) string {
	return groupName + "-" + util.UUID()[:SnapshotGroupMemberSnapshotNameSuffixLength]
}

// GetSnapshotGroupTerminalPhase returns the phase the terminal-phase
// annotation records, if it carries a valid outcome. The controller and the
// admission webhook share this: a group the webhook admits as a restore must
// be one the controller will not take snapshots for.
func GetSnapshotGroupTerminalPhase(snapshotGroup *longhorn.SnapshotGroup) (longhorn.SnapshotGroupPhase, bool) {
	switch snapshotGroup.Annotations[SnapshotGroupAnnotationTerminalPhase] {
	case string(longhorn.SnapshotGroupPhaseReady):
		return longhorn.SnapshotGroupPhaseReady, true
	case string(longhorn.SnapshotGroupPhaseFailed):
		return longhorn.SnapshotGroupPhaseFailed, true
	}
	return "", false
}

func GetOrphanChecksumNameForOrphanedDataStore(nodeID, diskName, diskPath, diskUUID, dataStore string) string {
	return orphanPrefix + util.GetStringChecksumSHA256(strings.TrimSpace(fmt.Sprintf("%s-%s-%s-%s-%s", nodeID, diskName, diskPath, diskUUID, dataStore)))
}

func GetOrphanChecksumNameForOrphanedInstance(instanceName, instanceUUID, instanceManager, dataEngine string) string {
	return orphanPrefix + util.GetStringChecksumSHA256(strings.TrimSpace(fmt.Sprintf("%s-%s-%s-%s", instanceName, instanceUUID, instanceManager, dataEngine)))
}

func GetShareManagerPodNameFromShareManagerName(smName string) string {
	return shareManagerPrefix + smName
}

func GetConfigMapNameFromShareManagerName(smName string) string {
	return recoveryBackendPrefix + shareManagerPrefix + smName
}

func GetConfigMapNameFromHostname(hostname string) string {
	return recoveryBackendPrefix + hostname
}

func GetShareManagerNameFromShareManagerPodName(podName string) string {
	return strings.TrimPrefix(podName, shareManagerPrefix)
}

func GetBackupVolumeNameFromVolumeName(volumeName, backupTargetName string) string {
	// Generate a unique backup volume name based on the volume name and backup target name to prevent re-creation from a split-brain scenario.
	return volumeName + "-" + util.GetStringChecksumSHA256(strings.TrimSpace(fmt.Sprintf("%s-%s", volumeName, backupTargetName)))[:util.RandomIDLength]
}

func GetBackupBackingImageNameFromBIName(backingImageName string) string {
	return backingImageName + "-" + util.RandomID()
}

func ValidateEngineImageChecksumName(name string) bool {
	matched, _ := regexp.MatchString(fmt.Sprintf("^%s[a-fA-F0-9]{%d}$", engineImagePrefix, ImageChecksumNameLength), name)
	return matched
}

func GetInstanceManagerName(imType longhorn.InstanceManagerType, nodeName, image, dataEngine string) (string, error) {
	hashedSuffix := util.GetStringChecksum(nodeName + image + dataEngine)[:InstanceManagerSuffixChecksumLength]
	switch imType {
	case longhorn.InstanceManagerTypeEngine:
		return engineManagerPrefix + hashedSuffix, nil
	case longhorn.InstanceManagerTypeReplica:
		return replicaManagerPrefix + hashedSuffix, nil
	case longhorn.InstanceManagerTypeAllInOne:
		return instanceManagerPrefix + hashedSuffix, nil
	}
	return "", fmt.Errorf("cannot generate name for unknown instance manager type %v", imType)
}

func GetInstanceManagerPrefix(imType longhorn.InstanceManagerType) string {
	switch imType {
	case longhorn.InstanceManagerTypeAllInOne:
		return instanceManagerPrefix
	case longhorn.InstanceManagerTypeEngine:
		return engineManagerPrefix
	case longhorn.InstanceManagerTypeReplica:
		return replicaManagerPrefix
	}
	return ""
}

func GetBackingImageDataSourcePodName(bidsName string) string {
	return fmt.Sprintf("%s%s", BackingImageDataSourcePodNamePrefix, bidsName)
}

func GetReplicaDataPath(diskPath, dataDirectoryName string) string {
	return filepath.Join(diskPath, "replicas", dataDirectoryName)
}

func GetReplicaMountedDataPath(dataPath string) string {
	if !strings.HasPrefix(dataPath, ReplicaHostPrefix) {
		return filepath.Join(ReplicaHostPrefix, dataPath)
	}
	return dataPath
}

func ErrorRecordNotFoundButLvolFound(err error) bool {
	return strings.Contains(err.Error(), "lvol found")
}

func ErrorIsNotFound(err error) bool {
	return strings.Contains(err.Error(), "cannot find")
}

func ErrorIsInProgress(err error) bool {
	return strings.Contains(err.Error(), "in progress")
}

func ErrorIsStopped(err error) bool {
	return strings.Contains(err.Error(), "is stopped")
}

func ErrorIsNotSupport(err error) bool {
	return strings.Contains(err.Error(), "not support")
}

func ErrorAlreadyExists(err error) bool {
	return strings.Contains(err.Error(), "already exists")
}

func ErrorIsInvalidState(err error) bool {
	var dummy *ErrorInvalidState
	return errors.As(err, &dummy)
}

func ValidateReplicaCount(count int) error {

	definition, _ := GetSettingDefinition(SettingNameDefaultReplicaCount)
	valueIntRange := definition.ValueIntRange

	if count < valueIntRange[ValueIntRangeMinimum] || count > valueIntRange[ValueIntRangeMaximum] {
		return fmt.Errorf("replica count value %v must between %v to %v", count, valueIntRange[ValueIntRangeMinimum], valueIntRange[ValueIntRangeMaximum])
	}
	return nil
}

func ValidateMinNumberOfBackingIamgeCopies(number int) error {
	definition, exists := GetSettingDefinition(SettingNameDefaultMinNumberOfBackingImageCopies)
	if !exists {
		return fmt.Errorf("setting %v definition does not exists", SettingNameDefaultMinNumberOfBackingImageCopies)
	}
	valueIntRange := definition.ValueIntRange

	if number < valueIntRange[ValueIntRangeMinimum] {
		return fmt.Errorf("minimum number of backing image copies %v must larger than %v", number, valueIntRange[ValueIntRangeMaximum])
	}
	return nil
}

func ValidateDataEngineLogFlags(flags string) error {
	if flags == "" {
		return nil
	}

	// A valid string is like "all,bdev_raid,vbdev_zone_block"
	pattern := "^(([a-zA-Z]+_?)+[a-zA-Z]+,?)+$"
	reg := regexp.MustCompile(pattern)

	if !reg.MatchString(flags) {
		return fmt.Errorf("log flags %s is invalid", flags)
	}

	return nil
}

func ValidateDataLocalityAndReplicaCount(mode longhorn.DataLocality, count int) error {
	if mode == longhorn.DataLocalityStrictLocal && count != 1 {
		return fmt.Errorf("replica count should be 1 in data locality %v mode", longhorn.DataLocalityStrictLocal)
	}
	return nil
}

func ValidateDefaultDataPath(dataEngine longhorn.DataEngineType, path string) error {
	path = strings.TrimSpace(path)
	switch dataEngine {
	case longhorn.DataEngineTypeV1:
		if IsBlockDevicePathFormat(path) {
			return fmt.Errorf("path %q for data engine %v must be a directory, not a block device", path, dataEngine)
		}

	case longhorn.DataEngineTypeV2:
		if path != "" && !IsBlockDevicePathFormat(path) {
			return fmt.Errorf("path %q for data engine %v must be empty or a block device (/dev/... or PCI BDF)", path, dataEngine)
		}
	}
	return nil
}

func ValidateDataLocalityAndAccessMode(locality longhorn.DataLocality, migratable bool, mode longhorn.AccessMode) error {
	if mode == longhorn.AccessModeReadWriteMany && !migratable && locality == longhorn.DataLocalityStrictLocal {
		return fmt.Errorf("access mode %v (migratable: %v) is incompatible with data locality %v mode", mode, migratable, longhorn.DataLocalityStrictLocal)
	}
	return nil
}

func ValidateReplicaAutoBalance(option longhorn.ReplicaAutoBalance) error {
	switch option {
	case longhorn.ReplicaAutoBalanceIgnored,
		longhorn.ReplicaAutoBalanceDisabled,
		longhorn.ReplicaAutoBalanceLeastEffort,
		longhorn.ReplicaAutoBalanceBestEffort:
		return nil
	default:
		return fmt.Errorf("invalid replica auto-balance option: %v", option)
	}
}

func ValidateDataLocality(mode longhorn.DataLocality) error {
	if mode != longhorn.DataLocalityDisabled && mode != longhorn.DataLocalityBestEffort && mode != longhorn.DataLocalityStrictLocal {
		return fmt.Errorf("invalid data locality mode: %v", mode)
	}
	return nil
}

func ValidateAccessMode(mode longhorn.AccessMode) error {
	if mode != longhorn.AccessModeReadWriteMany && mode != longhorn.AccessModeReadWriteOnce && mode != longhorn.AccessModeReadWriteOncePod {
		return fmt.Errorf("invalid access mode: %v", mode)
	}
	return nil
}

func ValidateCNINetwork(value string) (err error) {
	if value == CniNetworkNone {
		return nil
	}

	parts := strings.Split(value, "/")
	if len(parts) != 2 {
		return errors.Errorf("cni network must be in <NAMESPACE>/<NETWORK-ATTACHMENT-DEFINITION> format: %v", value)
	}
	return nil
}

func ValidateManagerURL(value string) error {
	if value == "" {
		return nil // Empty is valid (disabled)
	}

	u, err := url.Parse(value)
	if err != nil {
		return errors.Wrapf(err, "invalid URL format")
	}

	if u.Scheme != "http" && u.Scheme != "https" {
		return errors.Errorf("scheme must be http or https, got: %s", u.Scheme)
	}

	if u.Host == "" {
		return errors.New("host is required")
	}

	if u.Path != "" && u.Path != "/" {
		return errors.New("URL must not contain path")
	}

	if u.RawQuery != "" || u.Fragment != "" {
		return errors.New("URL must not contain query or fragment")
	}

	return nil
}

func ValidateSnapshotDataIntegrity(mode string) error {
	if mode != string(longhorn.SnapshotDataIntegrityDisabled) &&
		mode != string(longhorn.SnapshotDataIntegrityEnabled) &&
		mode != string(longhorn.SnapshotDataIntegrityFastCheck) {
		return fmt.Errorf("invalid snapshot data integrity mode: %v", mode)
	}
	return nil
}

func ValidateBackupCompressionMethod(method string) error {
	if method != string(longhorn.BackupCompressionMethodNone) &&
		method != string(longhorn.BackupCompressionMethodLz4) &&
		method != string(longhorn.BackupCompressionMethodGzip) {
		return fmt.Errorf("invalid backup compression method: %v", method)
	}
	return nil
}

func ValidateUnmapMarkSnapChainRemoved(dataEngine longhorn.DataEngineType, unmapValue longhorn.UnmapMarkSnapChainRemoved) error {
	if IsDataEngineV2(dataEngine) {
		if unmapValue != longhorn.UnmapMarkSnapChainRemovedDisabled {
			return fmt.Errorf("invalid UnmapMarkSnapChainRemoved setting: %v", unmapValue)
		}
	}

	if unmapValue != longhorn.UnmapMarkSnapChainRemovedIgnored &&
		unmapValue != longhorn.UnmapMarkSnapChainRemovedEnabled &&
		unmapValue != longhorn.UnmapMarkSnapChainRemovedDisabled {
		return fmt.Errorf("invalid UnmapMarkSnapChainRemoved setting: %v", unmapValue)
	}
	return nil
}

func ValidateReplicaSoftAntiAffinity(value longhorn.ReplicaSoftAntiAffinity) error {
	if value != longhorn.ReplicaSoftAntiAffinityDefault &&
		value != longhorn.ReplicaSoftAntiAffinityEnabled &&
		value != longhorn.ReplicaSoftAntiAffinityDisabled {
		return fmt.Errorf("invalid ReplicaSoftAntiAffinity setting: %v", value)
	}
	return nil
}

func ValidateReplicaZoneSoftAntiAffinity(value longhorn.ReplicaZoneSoftAntiAffinity) error {
	if value != longhorn.ReplicaZoneSoftAntiAffinityDefault &&
		value != longhorn.ReplicaZoneSoftAntiAffinityEnabled &&
		value != longhorn.ReplicaZoneSoftAntiAffinityDisabled {
		return fmt.Errorf("invalid ReplicaZoneSoftAntiAffinity setting: %v", value)
	}
	return nil
}

// The values of the volumeTopology volume parameter, which pins a volume to a
// single failure domain resolved at provisioning time.
const (
	VolumeTopologyAny      = "any"
	VolumeTopologyZonal    = "zonal"
	VolumeTopologyRegional = "regional"
)

// NodeMatchesTopologyRequirement reports whether a node is in one of the
// failure domains a volume's replicas may be scheduled in. A node satisfies a
// term when it matches the non-empty fields of that term, and it only has to
// satisfy one of them, like the PV node affinity terms the requirement is
// derived from. An empty requirement leaves the volume unconstrained, so every
// node matches.
func NodeMatchesTopologyRequirement(node *longhorn.Node, terms []longhorn.VolumeTopologyTerm) bool {
	if len(terms) == 0 {
		return true
	}
	for _, term := range terms {
		if (term.Zone == "" || node.Status.Zone == term.Zone) &&
			(term.Region == "" || node.Status.Region == term.Region) {
			return true
		}
	}
	return false
}

// IsTopologyZonePinned reports whether a volume topology requirement confines
// replica candidates to exactly one zone. A term without a zone (region-only)
// allows any zone in the region, so it does not pin; terms naming different
// zones allow spreading across those zones.
func IsTopologyZonePinned(terms []longhorn.VolumeTopologyTerm) bool {
	if len(terms) == 0 {
		return false
	}
	zone := ""
	for _, term := range terms {
		if term.Zone == "" {
			return false
		}
		if zone == "" {
			zone = term.Zone
		} else if term.Zone != zone {
			return false
		}
	}
	return true
}

func ValidateReplicaDiskSoftAntiAffinity(value longhorn.ReplicaDiskSoftAntiAffinity) error {
	if value != longhorn.ReplicaDiskSoftAntiAffinityDefault &&
		value != longhorn.ReplicaDiskSoftAntiAffinityEnabled &&
		value != longhorn.ReplicaDiskSoftAntiAffinityDisabled {
		return fmt.Errorf("invalid ReplicaDiskSoftAntiAffinity setting: %v", value)
	}
	return nil
}

func ValidateFreezeFilesystemForSnapshot(value longhorn.FreezeFilesystemForSnapshot) error {
	if value != longhorn.FreezeFilesystemForSnapshotDefault &&
		value != longhorn.FreezeFilesystemForSnapshotEnabled &&
		value != longhorn.FreezeFilesystemForSnapshotDisabled {
		return fmt.Errorf("invalid FreezeFilesystemForSnapshot setting: %v", value)
	}
	return nil
}

func ValidateOfflineRebuild(value longhorn.VolumeOfflineRebuilding) error {
	if value != longhorn.VolumeOfflineRebuildingDisabled &&
		value != longhorn.VolumeOfflineRebuildingEnabled &&
		value != longhorn.VolumeOfflineRebuildingIgnored {
		return fmt.Errorf("invalid OfflineRebuilding setting: %v", value)
	}
	return nil
}

// ValidateBackupBlockSize skips the volume size check if volSize set to negative.
func ValidateBackupBlockSize(volSize int64, backupBlockSize int64) error {
	if backupBlockSize != BackupBlockSize2Mi && backupBlockSize != BackupBlockSize16Mi {
		return fmt.Errorf("unsupported BackupBlockSize: %v", backupBlockSize)
	}
	if volSize >= 0 && volSize%backupBlockSize != 0 {
		return fmt.Errorf("volume size %v must be an integer multiple of the backup block size %v", volSize, backupBlockSize)
	}
	return nil
}

func ValidateReplicaRebuildingBandwidthLimit(dataEengine longhorn.DataEngineType, replicaRebuildingBandwidthLimit int64) error {
	if replicaRebuildingBandwidthLimit == 0 {
		return nil
	}

	if IsDataEngineV2(dataEengine) {
		return nil
	}

	return fmt.Errorf("replicaRebuildingBandwidthLimit is not supported for data engine %v", dataEengine)
}

func GetDaemonSetNameFromEngineImageName(engineImageName string) string {
	return "engine-image-" + engineImageName
}

func GetEngineImageNameFromDaemonSetName(dsName string) string {
	return strings.TrimPrefix(dsName, "engine-image-")
}

func GetVolumeSettingLabelKey(settingName string) string {
	return fmt.Sprintf("%s/%s", LonghornLabelVolumeSettingKeyPrefix, settingName)
}

func LabelsToString(labels map[string]string) string {
	res := ""
	for k, v := range labels {
		res += fmt.Sprintf("%s=%s,", k, v)
	}
	res = strings.TrimSuffix(res, ",")
	return res
}

func CreateDisksFromAnnotation(annotation string, storageReservedPercentage int64) (map[string]longhorn.DiskSpec, error) {
	validDisks := map[string]longhorn.DiskSpec{}
	existDiskID := map[string]string{}

	disks, err := UnmarshalToDisks(annotation)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to unmarshal the default disks annotation")
	}
	for _, disk := range disks {
		if disk.Path == "" {
			return nil, fmt.Errorf("invalid disk %+v", disk)
		}

		// The filesystem branch below would stat an lvm disk's device list as
		// a mount point, so lvm disks must be added through the node spec
		// instead.
		if disk.Type == longhorn.DiskTypeLVM {
			return nil, fmt.Errorf("disk %v is an lvm disk, which the default disks annotation does not support; add it to the node spec instead", disk.Path)
		}

		for _, vDisk := range validDisks {
			if vDisk.Path == disk.Path {
				return nil, fmt.Errorf("duplicate disk path %v", disk.Path)
			}
		}

		if disk.StorageReserved < 0 {
			return nil, fmt.Errorf("the storageReserved setting of disk %v is not valid, should be positive and no more than storageMaximum and storageAvailable", disk.Path)
		}

		if disk.Type == longhorn.DiskTypeBlock {
			if disk.Name == "" {
				disk.Name = DefaultDiskPrefix + util.RandomID()
			}
			if disk.DiskDriver == "" {
				disk.DiskDriver = longhorn.DiskDriverAuto
			}
		} else {
			diskStat, err := lhns.GetDiskStat(disk.Path)
			if err != nil {
				return nil, err
			}

			// Set to default disk name
			if disk.Name == "" {
				disk.Name = DefaultDiskPrefix + diskStat.DiskID
			}

			if _, exist := existDiskID[diskStat.DiskID]; exist {
				return nil, fmt.Errorf(
					"the disk %v is the same"+
						"file system with %v, diskID %v",
					disk.Path, existDiskID[diskStat.DiskID],
					diskStat.DiskID)
			}

			existDiskID[diskStat.DiskID] = disk.Path

			if disk.StorageReserved > diskStat.StorageMaximum {
				return nil, fmt.Errorf("the storageReserved setting of disk %v is not valid, should be positive and no more than storageMaximum and storageAvailable", disk.Path)
			}
			if disk.StorageReserved == 0 {
				disk.StorageReserved = diskStat.StorageMaximum * storageReservedPercentage / 100
			}
		}

		tags, err := util.ValidateTags(disk.Tags)
		if err != nil {
			return nil, err
		}
		disk.Tags = tags
		_, exists := validDisks[disk.Name]
		if exists {
			return nil, fmt.Errorf("the disk name %v has duplicated", disk.Name)
		}
		validDisks[disk.Name] = disk.DiskSpec
	}

	return validDisks, nil
}

func GetNodeTagsFromAnnotation(annotation string) ([]string, error) {
	nodeTags, err := UnmarshalToNodeTags(annotation)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to unmarshal the node tag annotation")
	}
	validNodeTags, err := util.ValidateTags(nodeTags)
	if err != nil {
		return nil, err
	}

	return validNodeTags, nil
}

type DiskSpecWithName struct {
	longhorn.DiskSpec
	Name string `json:"name"`
}

// UnmarshalToDisks input format should be:
// `[{"path":"/mnt/disk1","allowScheduling":false},
//
//	{"path":"/mnt/disk2","allowScheduling":false,"storageReserved":1024,"tags":["ssd","fast"]}]`
func UnmarshalToDisks(s string) (ret []DiskSpecWithName, err error) {
	if err := json.Unmarshal([]byte(s), &ret); err != nil {
		return nil, err
	}
	return ret, nil
}

// UnmarshalToNodeTags input format should be:
// `["worker1","enabled"]`
func UnmarshalToNodeTags(s string) ([]string, error) {
	var res []string
	if err := json.Unmarshal([]byte(s), &res); err != nil {
		return nil, err
	}
	return res, nil
}

func IsBDF(addr string) bool {
	bdfFormat := "^[a-f0-9]{4}:[a-f0-9]{2}:[a-f0-9]{2}\\.[a-f0-9]{1}$"
	bdfPattern := regexp.MustCompile(bdfFormat)
	return bdfPattern.MatchString(addr)
}

func IsBlockDevicePathFormat(path string) bool {
	return IsBDF(path) || strings.HasPrefix(filepath.Clean(path), "/dev/")
}

// CreateDefaultFilesystemDisk prepares a filesystem-type disk at dataPath and returns its name and diskSpec.
func CreateDefaultFilesystemDisk(dataPath string, storageReservedPercentage int64) (string, longhorn.DiskSpec, error) {
	if _, err := lhns.CreateDirectory(filepath.Join(dataPath, util.ReplicaDirectory), time.Now()); err != nil {
		return "", longhorn.DiskSpec{}, errors.Wrapf(err, "failed to create filesystem-type disk %v", dataPath)
	}

	diskStat, err := lhns.GetDiskStat(dataPath)
	if err != nil {
		return "", longhorn.DiskSpec{}, errors.Wrapf(err, "failed to get disk stat for creating default disk %v", dataPath)
	}

	diskName := DefaultDiskPrefix + diskStat.DiskID
	return diskName, longhorn.DiskSpec{
		Type:              longhorn.DiskTypeFilesystem,
		Path:              diskStat.Path,
		DiskDriver:        longhorn.DiskDriverNone,
		AllowScheduling:   true,
		EvictionRequested: false,
		StorageReserved:   diskStat.StorageMaximum * storageReservedPercentage / 100,
		Tags:              []string{},
	}, nil
}

// CreateDefaultBlockDisk returns the name and spec of a block-type disk at
// dataPath, which is expected to be a block device path (e.g. under /dev/).
func CreateDefaultBlockDisk(dataPath string) (string, longhorn.DiskSpec) {
	diskName := DefaultDiskPrefix + util.RandomID()
	return diskName, longhorn.DiskSpec{
		Type:              longhorn.DiskTypeBlock,
		Path:              dataPath,
		DiskDriver:        longhorn.DiskDriverAuto,
		AllowScheduling:   true,
		EvictionRequested: false,
		StorageReserved:   0,
		Tags:              []string{},
	}
}

type CniNetwork struct {
	Name      string   `json:"name"`
	Interface string   `json:"interface,omitempty"`
	IPs       []string `json:"ips,omitempty"`
}

func CreateCniAnnotation(networks ...CniNetwork) string {
	var annotations []string

	// Helper to convert "namespace/name" into JSON object
	toJSON := func(network CniNetwork) string {
		parts := strings.SplitN(network.Name, "/", 2)
		if len(parts) != 2 {
			return ""
		}
		return fmt.Sprintf(`{"namespace": "%s", "name": "%s", "interface": "%s"}`, parts[0], parts[1], network.Interface)
	}

	for _, network := range networks {
		if json := toJSON(network); json != "" {
			annotations = append(annotations, json)
		}
	}

	if len(annotations) == 0 {
		return ""
	}

	return fmt.Sprintf("[%s]", strings.Join(annotations, ", "))
}

func CreateCniAnnotationFromSetting(setting *longhorn.Setting, interfaceName string) string {
	endpointNetworks := CniNetwork{
		Name:      setting.Value,
		Interface: interfaceName,
	}
	return CreateCniAnnotation(endpointNetworks)
}

// PrepareSettingValue converts legacy single values that cannot be broadcast
// to every data engine. Call it before GetSettingValidValue.
func PrepareSettingValue(name SettingName, value string) (string, error) {
	switch name {
	case SettingNameDefaultDataPath:
		return ConvertDefaultDataPathSingleValue(value)
	case SettingNameDefaultReplicaCount:
		return convertDefaultReplicaCountSingleValue(value)
	}
	return value, nil
}

// convertDefaultReplicaCountSingleValue applies a plain count to the v1 and v2
// data engines only, since local volumes always have exactly one replica. JSON
// values are returned as is.
func convertDefaultReplicaCountSingleValue(value string) (string, error) {
	count := strings.TrimSpace(value)
	if IsJSONFormat(count) {
		return count, nil
	}

	if _, err := strconv.ParseInt(count, 10, 64); err != nil {
		return "", errors.Wrapf(err, "failed to parse default replica count %q", value)
	}

	jsonBytes, err := json.Marshal(map[longhorn.DataEngineType]string{
		longhorn.DataEngineTypeV1:    count,
		longhorn.DataEngineTypeV2:    count,
		longhorn.DataEngineTypeLocal: "1",
	})
	if err != nil {
		return "", errors.Wrapf(err, "failed to marshal default replica count %v", value)
	}

	return string(jsonBytes), nil
}

// ConvertDefaultDataPathSingleValue converts a pre-data-engine-specific
// default-data-path value into its JSON form. A block device path becomes the
// V2 path; any other non-empty path becomes the V1 path. Empty paths are kept
// empty: an empty V1 path means DefaultDiskDataPathV1 when default disks are
// created, and an empty V2 path means no block-type disk. JSON values are
// returned as is.
func ConvertDefaultDataPathSingleValue(value string) (string, error) {
	value = strings.TrimSpace(value)
	if IsJSONFormat(value) {
		return value, nil
	}

	if strings.HasPrefix(value, "{") {
		return "", fmt.Errorf("invalid JSON value %q for default-data-path", value)
	}

	v1Path, v2Path := "", ""
	switch {
	case value == "":
	case IsBlockDevicePathFormat(value):
		v2Path = value
	default:
		v1Path = value
	}

	jsonBytes, err := json.Marshal(map[longhorn.DataEngineType]string{
		longhorn.DataEngineTypeV1: v1Path,
		longhorn.DataEngineTypeV2: v2Path,
	})
	if err != nil {
		return "", err
	}

	return string(jsonBytes), nil
}

// GetCNINetworkFromAnnotation returns the <namespace>/<name> of the network requested
// on the given interface in a k8s.v1.cni.cncf.io/networks annotation written by
// CreateCniAnnotation. It returns CniNetworkNone when the annotation is empty or has no
// entry for the interface.
func GetCNINetworkFromAnnotation(annotation, interfaceName string) (string, error) {
	if annotation == "" {
		return CniNetworkNone, nil
	}

	var networks []struct {
		Namespace string `json:"namespace"`
		Name      string `json:"name"`
		Interface string `json:"interface"`
	}
	if err := json.Unmarshal([]byte(annotation), &networks); err != nil {
		return "", errors.Wrapf(err, "failed to unmarshal the %v annotation %q", CNIAnnotationNetworks, annotation)
	}

	for _, network := range networks {
		if network.Interface == interfaceName {
			return network.Namespace + "/" + network.Name, nil
		}
	}
	return CniNetworkNone, nil
}

func BackupStoreRequireCredential(backupType string) bool {
	return backupType == BackupStoreTypeS3 || backupType == BackupStoreTypeCIFS || backupType == BackupStoreTypeAZBlob
}

func ConsolidateInstances(instancesMaps ...map[string]longhorn.InstanceProcess) map[string]longhorn.InstanceProcess {
	consolidated := make(map[string]longhorn.InstanceProcess)
	for _, instances := range instancesMaps {
		for name, instance := range instances {
			consolidated[name] = instance
		}
	}
	return consolidated
}

func ConsolidateInstanceManagers(instanceManagerMaps ...map[string]*longhorn.InstanceManager) map[string]*longhorn.InstanceManager {
	consolidated := make(map[string]*longhorn.InstanceManager)
	for _, instanceManagers := range instanceManagerMaps {
		for name, instanceManager := range instanceManagers {
			consolidated[name] = instanceManager
		}
	}
	return consolidated
}

func GetLHVolumeAttachmentNameFromVolumeName(volName string) string {
	return volName
}

// IsSelectorsInTags checks if all the selectors are present in the tags slice.
// It returns true if all selectors are found, false otherwise.
func IsSelectorsInTags(tags, selectors []string, allowEmptySelector bool) bool {
	if !sort.StringsAreSorted(tags) {
		logrus.Debug("BUG: Tags are not sorted, sorting now")
		sort.Strings(tags)
	}

	if len(selectors) == 0 {
		if !allowEmptySelector && len(tags) != 0 {
			return false
		}
	}

	for _, selector := range selectors {
		index := sort.SearchStrings(tags, selector)
		// If the selector is not found or the index is out of bounds, return false.
		if index >= len(tags) || tags[index] != selector {
			return false
		}
	}

	return true
}

func GetKubernetesProviderNameFromURL(providerURL string) string {
	if providerURL == "" {
		return ValueEmpty
	}

	scheme := util.GetSchemeFromURL(providerURL)
	if scheme == "" {
		scheme = ValueUnknown
	}
	return scheme
}

func GetBackupTargetSchemeFromURL(backupTargetURL string) string {
	if backupTargetURL == "" {
		return ValueEmpty
	}

	scheme := util.GetSchemeFromURL(backupTargetURL)
	switch scheme {
	case "azblob", "cifs", "nfs", "s3":
		return scheme
	default:
		return ValueUnknown
	}
}

func GetPDBName(im *longhorn.InstanceManager) string {
	return GetPDBNameFromIMName(im.Name)
}

func GetPDBNameFromIMName(imName string) string {
	return imName
}

func GetIMNameFromPDBName(pdbName string) string {
	return pdbName
}

// IsDataEngineV1 returns true if the given dataEngine is v1
func IsDataEngineV1(dataEngine longhorn.DataEngineType) bool {
	// An unset data engine is v1 for objects created before the field existed.
	return dataEngine == longhorn.DataEngineTypeV1 || dataEngine == ""
}

// IsDataEngineV2 returns true if the given dataEngine is v2
func IsDataEngineV2(dataEngine longhorn.DataEngineType) bool {
	return dataEngine == longhorn.DataEngineTypeV2
}

// IsDataEngineLocal returns true if the given dataEngine is local.
func IsDataEngineLocal(dataEngine longhorn.DataEngineType) bool {
	return dataEngine == longhorn.DataEngineTypeLocal
}

// IsDiskManagedByDiskService reports whether disks of the given type are
// managed through the instance manager disk service (v2 block disks and local
// LVM disks) instead of being read directly from the node filesystem.
func IsDiskManagedByDiskService(diskType longhorn.DiskType) bool {
	return diskType == longhorn.DiskTypeBlock || diskType == longhorn.DiskTypeLVM
}

// DefaultLocalDataEngineProvisioningMode is the provisioning mode the
// mutating webhooks stamp on local volumes and LVM disks when the field is
// empty; thick is what gives the local data engine its near direct disk
// performance.
const DefaultLocalDataEngineProvisioningMode = longhorn.ProvisioningModeThick

// FrontendLocal is the instance frontend name of the local data engine,
// aligned with the frontend names of the other engines. The replica LV is
// exposed directly as a kernel block device, so no frontend process runs
// behind it and the endpoint is the device path the instance manager reports.
const FrontendLocal = "local-blockdev"

func IsV2DataEngineInitiatorOnlyNode(nodeLabels map[string]string) bool {
	return nodeLabels[NodeV2DataEngineInitiatorOnlyLabelKey] == NodeV2DataEngineInitiatorOnlyLabelTrue
}

// V2InitiatorOnlyUnsupportedReason returns why a v2 volume can never attach to an initiator-only node,
// or "": an EC volume has no replica node for the engine, and ublk needs spdk_tgt on the attach node.
func V2InitiatorOnlyUnsupportedReason(vol *longhorn.Volume, frontendDisabled bool) string {
	if vol.Spec.DataLayout.Type == longhorn.VolumeDataLayoutTypeSharded {
		return fmt.Sprintf("a %v volume has no replica node to run the engine on", vol.Spec.DataLayout.Type)
	}
	if !frontendDisabled && vol.Spec.Frontend == longhorn.VolumeFrontendUblk {
		return fmt.Sprintf("frontend %v needs spdk_tgt on the attach node", vol.Spec.Frontend)
	}
	return ""
}

// AttachmentDisablesFrontend returns whether an attachment with the ticket parameters runs without a
// frontend. A ticket that accepts any frontend keeps the frontend state of the volume.
func AttachmentDisablesFrontend(vol *longhorn.Volume, parameters map[string]string) bool {
	disableFrontend, ok := parameters[longhorn.AttachmentParameterDisableFrontend]
	if !ok || disableFrontend == longhorn.FalseValue {
		return false
	}
	if disableFrontend == longhorn.TrueValue {
		return true
	}
	return vol.Spec.DisableFrontend
}

func MergeStringMaps(baseMap, overwriteMap map[string]string) map[string]string {
	result := map[string]string{}
	for k, v := range baseMap {
		result[k] = v
	}
	for k, v := range overwriteMap {
		result[k] = v
	}
	return result
}

func GetBackingImageMonitorName(imName string) string {
	return fmt.Sprintf("backing-image-monitor-%s", imName)
}

func GetV2BackingImageWithDiskUUIDName(biName, v2DiskUUID string) string {
	return fmt.Sprintf("%v-%v", biName, v2DiskUUID)
}

func IsActiveInstanceManagerUpgradeState(state longhorn.InstanceManagerUpgradeState) bool {
	switch state {
	case longhorn.InstanceManagerUpgradeStateRelocatingEngines,
		longhorn.InstanceManagerUpgradeStateWaitingForSourceIM,
		longhorn.InstanceManagerUpgradeStateRestoringEngines,
		longhorn.InstanceManagerUpgradeStateWaitingForHealthyVolumes:
		return true
	default:
		return false
	}
}

// IsPendingV2VolumeExpansion reports whether a V2 volume has an admitted
// expansion that has not completed yet.
func IsPendingV2VolumeExpansion(volume *longhorn.Volume) bool {
	return volume != nil && volume.DeletionTimestamp == nil &&
		IsDataEngineV2(volume.Spec.DataEngine) &&
		volume.Status.ExpansionRequired
}

// IsVolumeAffectedByInstanceManagerUpgrade reports whether an IMU can move a
// volume's engine frontend or restart one of its replicas.
func IsVolumeAffectedByInstanceManagerUpgrade(volume *longhorn.Volume, replicas map[string]*longhorn.Replica, frontends map[string]*longhorn.EngineFrontend, imu *longhorn.InstanceManagerUpgrade) bool {
	if volume == nil || imu == nil {
		return false
	}
	if _, ok := imu.Status.Engines[volume.Name]; ok {
		return true
	}
	if _, ok := imu.Status.PlannedDetachedReplicas[volume.Name]; ok {
		return true
	}

	nodeID := imu.Spec.NodeID
	if nodeID == "" {
		return false
	}
	if volume.Status.CurrentNodeID == nodeID ||
		volume.Status.CurrentEngineNodeID == nodeID ||
		volume.Status.CurrentMigrationNodeID == nodeID ||
		volume.Spec.NodeID == nodeID ||
		volume.Spec.EngineNodeID == nodeID ||
		volume.Spec.MigrationNodeID == nodeID {
		return true
	}

	for _, replica := range replicas {
		if replica.DeletionTimestamp == nil && replica.Spec.NodeID == nodeID {
			return true
		}
	}
	for _, frontend := range frontends {
		if frontend.DeletionTimestamp == nil && frontend.Spec.NodeID == nodeID {
			return true
		}
	}

	return false
}

func IsInstanceManagerUpgradeAuthorizedByControl(imu *longhorn.InstanceManagerUpgrade, control *longhorn.InstanceManagerUpgradeControl) bool {
	if imu == nil || control == nil {
		return false
	}

	nodeInfo, ok := control.Status.Nodes[imu.Spec.NodeID]
	return ok && control.Status.CurrentNode == imu.Spec.NodeID &&
		nodeInfo.State == longhorn.NodeUpgradeStateInProgress && nodeInfo.IMUName == imu.Name
}

// lvmDiskPathSeparator separates the block devices of a local data engine
// disk path: `dev[;dev...]`.
const lvmDiskPathSeparator = ";"

// SplitLVMDiskPath returns the cleaned, non-empty elements of a local data
// engine disk path: its block devices.
func SplitLVMDiskPath(diskPath string) []string {
	var elements []string
	for _, element := range strings.Split(diskPath, lvmDiskPathSeparator) {
		if element = strings.TrimSpace(element); element != "" {
			elements = append(elements, filepath.Clean(element))
		}
	}
	return elements
}

// LVMDiskPathHasEmptyElement reports whether the path lists an empty block
// device, such as a trailing separator. SplitLVMDiskPath drops the empty
// element silently, so the webhook uses this to reject the path instead of
// storing the typo in the immutable field.
func LVMDiskPathHasEmptyElement(diskPath string) bool {
	for _, element := range strings.Split(diskPath, lvmDiskPathSeparator) {
		if strings.TrimSpace(element) == "" {
			return true
		}
	}
	return false
}
