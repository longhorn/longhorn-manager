package types

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/robfig/cron"
	"github.com/sirupsen/logrus"

	jsonpatch "gopkg.in/evanphx/json-patch.v4"

	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/validation"

	corev1 "k8s.io/api/core/v1"

	"github.com/longhorn/longhorn-manager/meta"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

const (
	DefaultSettingYAMLFileName  = "default-setting.yaml"
	DefaultResourceYAMLFileName = "default-resource.yaml"

	ValueEmpty   = "none"
	ValueUnknown = "unknown"

	// From `maximumChainLength` in longhorn-engine/pkg/replica/replica.go
	MaxSnapshotNum = 250

	DefaultMinNumberOfCopies            = 3
	DefaultRWXVolumeNumberOfConnections = 4

	// DefaultDiskDataPathV1 is the V1 default disk path, also used when the V1 value of default-data-path is empty.
	DefaultDiskDataPathV1 = "/var/lib/longhorn/"

	DefaultBackupstorePollInterval = 300 * time.Second

	BackupBlockSizeMi      int64 = 1 * 1024 * 1024
	BackupBlockSize2Mi           = 2 * BackupBlockSizeMi
	BackupBlockSize16Mi          = 16 * BackupBlockSizeMi
	BackupBlockSizeInvalid int64 = -1

	// maxCPU is the maximum supported CPU number.
	// This is a reasonable upper bound to prevent resource exhaustion from malicious input
	// while supporting modern high-core-count servers.
	maxCPU = 1023
)

type SettingType string

const (
	SettingTypeString     = SettingType("string")
	SettingTypeInt        = SettingType("int")
	SettingTypeFloat      = SettingType("float")
	SettingTypeBool       = SettingType("bool")
	SettingTypeDeprecated = SettingType("deprecated")

	ValueIntRangeMinimum = "minimum"
	ValueIntRangeMaximum = "maximum"

	ValueFloatRangeMinimum = "minimum"
	ValueFloatRangeMaximum = "maximum"

	// DefaultIobufLargePoolSize is Longhorn's default data-engine-iobuf-large-pool-size.
	// BuiltinIobufLargePoolSize is SPDK's built-in default large_pool_count; a
	// value not greater than it is a no-op (SPDK keeps its default), so only a larger
	// value is passed through to override it.
	DefaultIobufLargePoolSize = 6144
	BuiltinIobufLargePoolSize = 1024

	// DefaultIobufSmallPoolSize is Longhorn's default data-engine-iobuf-small-pool-size.
	// BuiltinIobufSmallPoolSize is SPDK's built-in default small_pool_count; a
	// value not greater than it is a no-op.
	DefaultIobufSmallPoolSize = 8192
	BuiltinIobufSmallPoolSize = 8192
)

type SettingName string

const (
	SettingNameAllowRecurringJobWhileVolumeDetached                     = SettingName("allow-recurring-job-while-volume-detached")
	SettingNameCreateDefaultDiskLabeledNodes                            = SettingName("create-default-disk-labeled-nodes")
	SettingNameDefaultDataPath                                          = SettingName("default-data-path")
	SettingNameDefaultEngineImage                                       = SettingName("default-engine-image")
	SettingNameDefaultInstanceManagerImage                              = SettingName("default-instance-manager-image")
	SettingNameDefaultBackingImageManagerImage                          = SettingName("default-backing-image-manager-image")
	SettingNameSupportBundleManagerImage                                = SettingName("support-bundle-manager-image")
	SettingNameReplicaSoftAntiAffinity                                  = SettingName("replica-soft-anti-affinity")
	SettingNameReplicaAutoBalance                                       = SettingName("replica-auto-balance")
	SettingNameReplicaAutoBalanceDiskPressurePercentage                 = SettingName("replica-auto-balance-disk-pressure-percentage")
	SettingNameStorageOverProvisioningPercentage                        = SettingName("storage-over-provisioning-percentage")
	SettingNameStorageMinimalAvailablePercentage                        = SettingName("storage-minimal-available-percentage")
	SettingNameStorageReservedPercentageForDefaultDisk                  = SettingName("storage-reserved-percentage-for-default-disk")
	SettingNameUpgradeChecker                                           = SettingName("upgrade-checker")
	SettingNameUpgradeResponderURL                                      = SettingName("upgrade-responder-url")
	SettingNameManagerURL                                               = SettingName("manager-url")
	SettingNameAllowCollectingLonghornUsage                             = SettingName("allow-collecting-longhorn-usage-metrics")
	SettingNameKubernetesMetricsServerMetricsEnabled                    = SettingName("kubernetes-metrics-server-metrics-enabled")
	SettingNameCurrentLonghornVersion                                   = SettingName("current-longhorn-version")
	SettingNameLatestLonghornVersion                                    = SettingName("latest-longhorn-version")
	SettingNameStableLonghornVersions                                   = SettingName("stable-longhorn-versions")
	SettingNameDefaultReplicaCount                                      = SettingName("default-replica-count")
	SettingNameDefaultDataLocality                                      = SettingName("default-data-locality")
	SettingNameDefaultLonghornStaticStorageClass                        = SettingName("default-longhorn-static-storage-class")
	SettingNameTaintToleration                                          = SettingName("taint-toleration")
	SettingNameSystemManagedComponentsNodeSelector                      = SettingName("system-managed-components-node-selector")
	SettingNameSystemManagedCSIComponentsResourceLimits                 = SettingName("system-managed-csi-components-resource-limits")
	SettingNameSystemManagedNodeComponentsResourceRequirements          = SettingName("system-managed-node-components-resource-requirements")
	SettingNameCRDAPIVersion                                            = SettingName("crd-api-version")
	SettingNameAutoSalvage                                              = SettingName("auto-salvage")
	SettingNameAutoDeletePodWhenVolumeDetachedUnexpectedly              = SettingName("auto-delete-pod-when-volume-detached-unexpectedly")
	SettingNameBlacklistForAutoDeletePodWhenVolumeDetachedUnexpectedly  = SettingName("blacklist-for-auto-delete-pod-when-volume-detached-unexpectedly")
	SettingNameRegistrySecret                                           = SettingName("registry-secret")
	SettingNameDisableSchedulingOnCordonedNode                          = SettingName("disable-scheduling-on-cordoned-node")
	SettingNameReplicaZoneSoftAntiAffinity                              = SettingName("replica-zone-soft-anti-affinity")
	SettingNameNodeDownPodDeletionPolicy                                = SettingName("node-down-pod-deletion-policy")
	SettingNameNodeDrainPolicy                                          = SettingName("node-drain-policy")
	SettingNameSkipStrictLocalVolumeEvictionOnNodeDrain                 = SettingName("skip-strict-local-volume-eviction-on-node-drain")
	SettingNameDetachManuallyAttachedVolumesWhenCordoned                = SettingName("detach-manually-attached-volumes-when-cordoned")
	SettingNamePriorityClass                                            = SettingName("priority-class")
	SettingNameDisableRevisionCounter                                   = SettingName("disable-revision-counter")
	SettingNameReplicaReplenishmentWaitInterval                         = SettingName("replica-replenishment-wait-interval")
	SettingNameConcurrentReplicaRebuildPerNodeLimit                     = SettingName("concurrent-replica-rebuild-per-node-limit")
	SettingNameReplicaRebuildConcurrentSyncLimit                        = SettingName("replica-rebuild-concurrent-sync-limit")
	SettingNameConcurrentBackingImageCopyReplenishPerNodeLimit          = SettingName("concurrent-backing-image-replenish-per-node-limit")
	SettingNameConcurrentBackupRestorePerNodeLimit                      = SettingName("concurrent-volume-backup-restore-per-node-limit")
	SettingNameSystemManagedPodsImagePullPolicy                         = SettingName("system-managed-pods-image-pull-policy")
	SettingNameAllowVolumeCreationWithDegradedAvailability              = SettingName("allow-volume-creation-with-degraded-availability")
	SettingNameAutoCleanupSystemGeneratedSnapshot                       = SettingName("auto-cleanup-system-generated-snapshot")
	SettingNameAutoCleanupRecurringJobBackupSnapshot                    = SettingName("auto-cleanup-recurring-job-backup-snapshot")
	SettingNameConcurrentAutomaticEngineUpgradePerNodeLimit             = SettingName("concurrent-automatic-engine-upgrade-per-node-limit")
	SettingNameBackingImageCleanupWaitInterval                          = SettingName("backing-image-cleanup-wait-interval")
	SettingNameBackingImageRecoveryWaitInterval                         = SettingName("backing-image-recovery-wait-interval")
	SettingNameGuaranteedInstanceManagerCPU                             = SettingName("guaranteed-instance-manager-cpu")
	SettingNameKubernetesClusterAutoscalerEnabled                       = SettingName("kubernetes-cluster-autoscaler-enabled")
	SettingNameOrphanAutoDeletion                                       = SettingName("orphan-auto-deletion") // replaced by SettingNameOrphanResourceAutoDeletion
	SettingNameOrphanResourceAutoDeletion                               = SettingName("orphan-resource-auto-deletion")
	SettingNameOrphanResourceAutoDeletionGracePeriod                    = SettingName("orphan-resource-auto-deletion-grace-period")
	SettingNameStorageNetwork                                           = SettingName("storage-network")
	SettingNameEndpointNetworkForRWXVolume                              = SettingName("endpoint-network-for-rwx-volume")
	SettingNameFailedBackupTTL                                          = SettingName("failed-backup-ttl")
	SettingNameRecurringSuccessfulJobsHistoryLimit                      = SettingName("recurring-successful-jobs-history-limit")
	SettingNameRecurringFailedJobsHistoryLimit                          = SettingName("recurring-failed-jobs-history-limit")
	SettingNameRecurringJobMaxRetention                                 = SettingName("recurring-job-max-retention")
	SettingNameSupportBundleFailedHistoryLimit                          = SettingName("support-bundle-failed-history-limit")
	SettingNameSupportBundleNodeCollectionTimeout                       = SettingName("support-bundle-node-collection-timeout")
	SettingNameDeletingConfirmationFlag                                 = SettingName("deleting-confirmation-flag")
	SettingNameEngineReplicaTimeout                                     = SettingName("engine-replica-timeout")
	SettingNameSnapshotDataIntegrity                                    = SettingName("snapshot-data-integrity")
	SettingNameSnapshotDataIntegrityImmediateCheckAfterSnapshotCreation = SettingName("snapshot-data-integrity-immediate-check-after-snapshot-creation")
	SettingNameSnapshotDataIntegrityCronJob                             = SettingName("snapshot-data-integrity-cronjob")
	SettingNameSnapshotMaxCount                                         = SettingName("snapshot-max-count")
	SettingNameSnapshotCountWarningThreshold                            = SettingName("snapshot-count-warning-threshold")
	SettingNameRestoreVolumeRecurringJobs                               = SettingName("restore-volume-recurring-jobs")
	SettingNameRemoveSnapshotsDuringFilesystemTrim                      = SettingName("remove-snapshots-during-filesystem-trim")
	SettingNameFastReplicaRebuildEnabled                                = SettingName("fast-replica-rebuild-enabled")
	SettingNameReplicaFileSyncHTTPClientTimeout                         = SettingName("replica-file-sync-http-client-timeout")
	SettingNameLongGRPCTimeOut                                          = SettingName("long-grpc-timeout")
	SettingNameBackupCompressionMethod                                  = SettingName("backup-compression-method")
	SettingNameBackupConcurrentLimit                                    = SettingName("backup-concurrent-limit")
	SettingNameRestoreConcurrentLimit                                   = SettingName("restore-concurrent-limit")
	SettingNameLogLevel                                                 = SettingName("log-level")
	SettingNameReplicaDiskSoftAntiAffinity                              = SettingName("replica-disk-soft-anti-affinity")
	SettingNameAllowEmptyNodeSelectorVolume                             = SettingName("allow-empty-node-selector-volume")
	SettingNameAllowEmptyDiskSelectorVolume                             = SettingName("allow-empty-disk-selector-volume")
	SettingNameDisableSnapshotPurge                                     = SettingName("disable-snapshot-purge")
	SettingNameV1DataEngine                                             = SettingName("v1-data-engine")
	SettingNameV2DataEngine                                             = SettingName("v2-data-engine")
	SettingNameDataEngineHugepageEnabled                                = SettingName("data-engine-hugepage-enabled")
	SettingNameDataEngineMemorySize                                     = SettingName("data-engine-memory-size")
	SettingNameDataEngineIobufLargePoolSize                             = SettingName("data-engine-iobuf-large-pool-size")
	SettingNameDataEngineIobufSmallPoolSize                             = SettingName("data-engine-iobuf-small-pool-size")
	SettingNameDataEngineCPUMask                                        = SettingName("data-engine-cpu-mask")
	SettingNameDataEngineSPDKStartupOptions                             = SettingName("data-engine-spdk-startup-options")
	SettingNameDataEngineNumberOfCPUCores                               = SettingName("data-engine-number-of-cpu-cores")
	SettingNameDataEngineLogLevel                                       = SettingName("data-engine-log-level")
	SettingNameDataEngineLogFlags                                       = SettingName("data-engine-log-flags")
	SettingNameDataEngineInterruptModeEnabled                           = SettingName("data-engine-interrupt-mode-enabled")
	SettingNameDataEngineCPUIsolationEnabled                            = SettingName("data-engine-cpu-isolation-enabled")
	SettingNameDataEngineDedicatedMainCoreEnabled                       = SettingName("data-engine-dedicated-main-core-enabled")
	SettingNameFreezeFilesystemForSnapshot                              = SettingName("freeze-filesystem-for-snapshot")
	SettingNameAutoCleanupSnapshotWhenDeleteBackup                      = SettingName("auto-cleanup-when-delete-backup")
	SettingNameAutoCleanupSnapshotAfterOnDemandBackupCompleted          = SettingName("auto-cleanup-snapshot-after-on-demand-backup-completed")
	SettingNameDefaultMinNumberOfBackingImageCopies                     = SettingName("default-min-number-of-backing-image-copies")
	SettingNameBackupExecutionTimeout                                   = SettingName("backup-execution-timeout")
	SettingNameRWXVolumeFastFailover                                    = SettingName("rwx-volume-fast-failover")
	SettingNameRWXVolumeNumberOfConnections                             = SettingName("rwx-volume-number-of-connections")
	SettingNameOfflineReplicaRebuilding                                 = SettingName("offline-replica-rebuilding")
	SettingNameReplicaRebuildingBandwidthLimit                          = SettingName("replica-rebuilding-bandwidth-limit")
	SettingNameDefaultUblkQueueDepth                                    = SettingName("default-ublk-queue-depth")
	SettingNameDefaultNvmeTcpNrIoQueues                                 = SettingName("default-nvme-tcp-nr-io-queues")
	SettingNameDefaultUblkNumberOfQueue                                 = SettingName("default-ublk-number-of-queue")
	SettingNameDefaultBackupBlockSize                                   = SettingName("default-backup-block-size")
	SettingNameEngineImagePodLivenessProbePeriod                        = SettingName("engine-image-pod-liveness-probe-period")
	SettingNameEngineImagePodLivenessProbeTimeout                       = SettingName("engine-image-pod-liveness-probe-timeout")
	SettingNameEngineImagePodLivenessProbeFailureThreshold              = SettingName("engine-image-pod-liveness-probe-failure-threshold")
	SettingNameInstanceManagerPodLivenessProbeTimeout                   = SettingName("instance-manager-pod-liveness-probe-timeout")
	SettingNameAllowInstanceManagerAutomaticUpgrade                     = SettingName("allow-instance-manager-automatic-upgrade")
	SettingNameInstanceManagerUpgradeStartTime                          = SettingName("instance-manager-upgrade-start-time")
	SettingNameInstanceManagerUpgradeTimeout                            = SettingName("instance-manager-upgrade-timeout")
	SettingNameLogPath                                                  = SettingName("log-path")
	SettingNameSnapshotHeavyTaskConcurrentLimit                         = SettingName("snapshot-heavy-task-concurrent-limit")
	SettingNameNodeDiskHealthMonitoring                                 = SettingName("node-disk-health-monitoring")
	SettingNameCSIAllowedTopologyKeys                                   = SettingName("csi-allowed-topology-keys")
	SettingNameCSIStorageCapacityTracking                               = SettingName("csi-storage-capacity-tracking")
	SettingNameAllowLiveEngineUpgradeOnSameImageCommit                  = SettingName("allow-live-engine-upgrade-on-same-image-commit")
	SettingNameHookReleaseAttempts                                      = SettingName("hook-release-attempts")
	SettingNameHookReleaseTimeout                                       = SettingName("hook-release-timeout")

	// The settings are deprecated and Longhorn won't create Setting Resources for these parameters.
	// TODO: Remove these settings in the future releases.
	SettingNameStorageNetworkForRWXVolumeEnabled        = SettingName("storage-network-for-rwx-volume-enabled")
	SettingNameV2DataEngineHugepageLimit                = SettingName("v2-data-engine-hugepage-limit")
	SettingNameV2DataEngineGuaranteedInstanceManagerCPU = SettingName("v2-data-engine-guaranteed-instance-manager-cpu")
	SettingNameV2DataEngineCPUMask                      = SettingName("v2-data-engine-cpu-mask")
	SettingNameV2DataEngineLogLevel                     = SettingName("v2-data-engine-log-level")
	SettingNameV2DataEngineLogFlags                     = SettingName("v2-data-engine-log-flags")
	SettingNameV2DataEngineFastReplicaRebuilding        = SettingName("v2-data-engine-fast-replica-rebuilding")
	SettingNameV2DataEngineSnapshotDataIntegrity        = SettingName("v2-data-engine-snapshot-data-integrity")
)

var (
	SettingNameList = []SettingName{
		SettingNameAllowRecurringJobWhileVolumeDetached,
		SettingNameCreateDefaultDiskLabeledNodes,
		SettingNameDefaultDataPath,
		SettingNameDefaultEngineImage,
		SettingNameDefaultInstanceManagerImage,
		SettingNameDefaultBackingImageManagerImage,
		SettingNameSupportBundleManagerImage,
		SettingNameReplicaSoftAntiAffinity,
		SettingNameReplicaAutoBalance,
		SettingNameReplicaAutoBalanceDiskPressurePercentage,
		SettingNameStorageOverProvisioningPercentage,
		SettingNameStorageMinimalAvailablePercentage,
		SettingNameStorageReservedPercentageForDefaultDisk,
		SettingNameUpgradeChecker,
		SettingNameUpgradeResponderURL,
		SettingNameManagerURL,
		SettingNameAllowCollectingLonghornUsage,
		SettingNameKubernetesMetricsServerMetricsEnabled,
		SettingNameCurrentLonghornVersion,
		SettingNameLatestLonghornVersion,
		SettingNameStableLonghornVersions,
		SettingNameDefaultReplicaCount,
		SettingNameDefaultDataLocality,
		SettingNameDefaultLonghornStaticStorageClass,
		SettingNameTaintToleration,
		SettingNameSystemManagedComponentsNodeSelector,
		SettingNameSystemManagedCSIComponentsResourceLimits,
		SettingNameSystemManagedNodeComponentsResourceRequirements,
		SettingNameCRDAPIVersion,
		SettingNameAutoSalvage,
		SettingNameAutoDeletePodWhenVolumeDetachedUnexpectedly,
		SettingNameBlacklistForAutoDeletePodWhenVolumeDetachedUnexpectedly,
		SettingNameRegistrySecret,
		SettingNameDisableSchedulingOnCordonedNode,
		SettingNameReplicaZoneSoftAntiAffinity,
		SettingNameNodeDownPodDeletionPolicy,
		SettingNameNodeDrainPolicy,
		SettingNameSkipStrictLocalVolumeEvictionOnNodeDrain,
		SettingNameDetachManuallyAttachedVolumesWhenCordoned,
		SettingNamePriorityClass,
		SettingNameDisableRevisionCounter,
		SettingNameReplicaReplenishmentWaitInterval,
		SettingNameConcurrentReplicaRebuildPerNodeLimit,
		SettingNameReplicaRebuildConcurrentSyncLimit,
		SettingNameConcurrentBackingImageCopyReplenishPerNodeLimit,
		SettingNameConcurrentBackupRestorePerNodeLimit,
		SettingNameSystemManagedPodsImagePullPolicy,
		SettingNameAllowVolumeCreationWithDegradedAvailability,
		SettingNameAutoCleanupSystemGeneratedSnapshot,
		SettingNameAutoCleanupRecurringJobBackupSnapshot,
		SettingNameConcurrentAutomaticEngineUpgradePerNodeLimit,
		SettingNameBackingImageCleanupWaitInterval,
		SettingNameBackingImageRecoveryWaitInterval,
		SettingNameGuaranteedInstanceManagerCPU,
		SettingNameKubernetesClusterAutoscalerEnabled,
		SettingNameOrphanResourceAutoDeletion,
		SettingNameOrphanResourceAutoDeletionGracePeriod,
		SettingNameStorageNetwork,
		SettingNameEndpointNetworkForRWXVolume,
		SettingNameFailedBackupTTL,
		SettingNameRecurringSuccessfulJobsHistoryLimit,
		SettingNameRecurringFailedJobsHistoryLimit,
		SettingNameRecurringJobMaxRetention,
		SettingNameSupportBundleFailedHistoryLimit,
		SettingNameSupportBundleNodeCollectionTimeout,
		SettingNameDeletingConfirmationFlag,
		SettingNameEngineReplicaTimeout,
		SettingNameSnapshotDataIntegrity,
		SettingNameSnapshotDataIntegrityCronJob,
		SettingNameSnapshotDataIntegrityImmediateCheckAfterSnapshotCreation,
		SettingNameSnapshotMaxCount,
		SettingNameSnapshotCountWarningThreshold,
		SettingNameRestoreVolumeRecurringJobs,
		SettingNameRemoveSnapshotsDuringFilesystemTrim,
		SettingNameFastReplicaRebuildEnabled,
		SettingNameReplicaFileSyncHTTPClientTimeout,
		SettingNameLongGRPCTimeOut,
		SettingNameBackupCompressionMethod,
		SettingNameBackupConcurrentLimit,
		SettingNameRestoreConcurrentLimit,
		SettingNameLogLevel,
		SettingNameV1DataEngine,
		SettingNameV2DataEngine,
		SettingNameDataEngineHugepageEnabled,
		SettingNameDataEngineMemorySize,
		SettingNameDataEngineIobufLargePoolSize,
		SettingNameDataEngineIobufSmallPoolSize,
		SettingNameDataEngineSPDKStartupOptions,
		SettingNameDataEngineCPUMask,
		SettingNameDataEngineNumberOfCPUCores,
		SettingNameDataEngineLogLevel,
		SettingNameDataEngineLogFlags,
		SettingNameSnapshotDataIntegrity,
		SettingNameDataEngineInterruptModeEnabled,
		SettingNameDataEngineCPUIsolationEnabled,
		SettingNameDataEngineDedicatedMainCoreEnabled,
		SettingNameReplicaDiskSoftAntiAffinity,
		SettingNameAllowEmptyNodeSelectorVolume,
		SettingNameAllowEmptyDiskSelectorVolume,
		SettingNameDisableSnapshotPurge,
		SettingNameFreezeFilesystemForSnapshot,
		SettingNameAutoCleanupSnapshotWhenDeleteBackup,
		SettingNameAutoCleanupSnapshotAfterOnDemandBackupCompleted,
		SettingNameDefaultMinNumberOfBackingImageCopies,
		SettingNameBackupExecutionTimeout,
		SettingNameRWXVolumeFastFailover,
		SettingNameRWXVolumeNumberOfConnections,
		SettingNameOfflineReplicaRebuilding,
		SettingNameReplicaRebuildingBandwidthLimit,
		SettingNameDefaultUblkQueueDepth,
		SettingNameDefaultNvmeTcpNrIoQueues,
		SettingNameDefaultUblkNumberOfQueue,
		SettingNameDefaultBackupBlockSize,
		SettingNameEngineImagePodLivenessProbePeriod,
		SettingNameEngineImagePodLivenessProbeTimeout,
		SettingNameEngineImagePodLivenessProbeFailureThreshold,
		SettingNameInstanceManagerPodLivenessProbeTimeout,
		SettingNameAllowInstanceManagerAutomaticUpgrade,
		SettingNameInstanceManagerUpgradeStartTime,
		SettingNameInstanceManagerUpgradeTimeout,
		SettingNameLogPath,
		SettingNameNodeDiskHealthMonitoring,
		SettingNameSnapshotHeavyTaskConcurrentLimit,
		SettingNameCSIAllowedTopologyKeys,
		SettingNameCSIStorageCapacityTracking,
		SettingNameAllowLiveEngineUpgradeOnSameImageCommit,
		SettingNameHookReleaseAttempts,
		SettingNameHookReleaseTimeout,
	}
)

var replacedSettingNames = map[SettingName]bool{
	SettingNameOrphanAutoDeletion:                       true, // SettingNameOrphanResourceAutoDeletion
	SettingNameStorageNetworkForRWXVolumeEnabled:        true, // SettingNameEndpointNetworkForRWXVolume
	SettingNameV2DataEngineHugepageLimit:                true, // SettingNameHugepageLimit
	SettingNameV2DataEngineGuaranteedInstanceManagerCPU: true, // SettingNameGuaranteedInstanceManagerCPU
	SettingNameV2DataEngineCPUMask:                      true, // SettingNameDataEngineCPUMask
	SettingNameV2DataEngineLogLevel:                     true, // SettingNameDataEngineLogLevel
	SettingNameV2DataEngineLogFlags:                     true, // SettingNameDataEngineLogFlags
	SettingNameV2DataEngineFastReplicaRebuilding:        true, // SettingNameFastReplicaRebuildEnabled
	SettingNameV2DataEngineSnapshotDataIntegrity:        true, // SettingNameSnapshotDataIntegrity
}

type SettingCategory string

const (
	SettingCategorySystemInfo = SettingCategory("system info")
	SettingCategoryGeneral    = SettingCategory("general")
	SettingCategoryUpgrade    = SettingCategory("upgrade")
	SettingCategoryBackup     = SettingCategory("backup")
	SettingCategoryOrphan     = SettingCategory("orphan")
	SettingCategoryScheduling = SettingCategory("scheduling")
	SettingCategoryDangerZone = SettingCategory("danger Zone")
	SettingCategorySnapshot   = SettingCategory("snapshot")
)

type SettingDefinition struct {
	DisplayName string          `json:"displayName"`
	Description string          `json:"description"`
	Category    SettingCategory `json:"category"`
	Type        SettingType     `json:"type"`
	Required    bool            `json:"required"`
	ReadOnly    bool            `json:"readOnly"`
	Default     string          `json:"default"`
	Choices     []any           `json:"options,omitempty"` // +optional

	// Use map to present minimum and maximum value instead of using int directly, so we can omitempy and distinguish 0 or nil at the same time.
	ValueIntRange   map[string]int     `json:"range,omitempty"`      // +optional
	ValueFloatRange map[string]float64 `json:"floatRange,omitempty"` // +optional

	// If DataEngineSpecific is false, the setting is applicable to both V1 and V2 Data Engine, and Default is a non-JSON string.
	// If DataEngineSpecific is true, the setting is only applicable to V1 or V2 Data Engine, and Default is a JSON string.
	DataEngineSpecific bool `json:"dataEngineSpecific,omitempty"` // +optional

	// If NodeSpecific is true, the setting accepts per-node-group overrides in Setting.NodeGroupOverrides,
	// keyed by the group a Kubernetes Node declares with the label node.longhorn.io/setting-group.
	// The effective value on a node is resolved by GetSettingValueForNodeGroup.
	NodeSpecific bool `json:"nodeSpecific,omitempty"` // +optional
}

var settingDefinitionsLock sync.RWMutex

var (
	settingDefinitions = map[SettingName]SettingDefinition{
		SettingNameAllowRecurringJobWhileVolumeDetached:                     SettingDefinitionAllowRecurringJobWhileVolumeDetached,
		SettingNameCreateDefaultDiskLabeledNodes:                            SettingDefinitionCreateDefaultDiskLabeledNodes,
		SettingNameDefaultDataPath:                                          SettingDefinitionDefaultDataPath,
		SettingNameDefaultEngineImage:                                       SettingDefinitionDefaultEngineImage,
		SettingNameDefaultInstanceManagerImage:                              SettingDefinitionDefaultInstanceManagerImage,
		SettingNameDefaultBackingImageManagerImage:                          SettingDefinitionDefaultBackingImageManagerImage,
		SettingNameSupportBundleManagerImage:                                SettingDefinitionSupportBundleManagerImage,
		SettingNameReplicaSoftAntiAffinity:                                  SettingDefinitionReplicaSoftAntiAffinity,
		SettingNameReplicaAutoBalance:                                       SettingDefinitionReplicaAutoBalance,
		SettingNameReplicaAutoBalanceDiskPressurePercentage:                 SettingDefinitionReplicaAutoBalanceDiskPressurePercentage,
		SettingNameStorageOverProvisioningPercentage:                        SettingDefinitionStorageOverProvisioningPercentage,
		SettingNameStorageMinimalAvailablePercentage:                        SettingDefinitionStorageMinimalAvailablePercentage,
		SettingNameStorageReservedPercentageForDefaultDisk:                  SettingDefinitionStorageReservedPercentageForDefaultDisk,
		SettingNameUpgradeChecker:                                           SettingDefinitionUpgradeChecker,
		SettingNameUpgradeResponderURL:                                      SettingDefinitionUpgradeResponderURL,
		SettingNameManagerURL:                                               SettingDefinitionManagerURL,
		SettingNameAllowCollectingLonghornUsage:                             SettingDefinitionAllowCollectingLonghornUsageMetrics,
		SettingNameKubernetesMetricsServerMetricsEnabled:                    SettingDefinitionKubernetesMetricsServerMetricsEnabled,
		SettingNameCurrentLonghornVersion:                                   SettingDefinitionCurrentLonghornVersion,
		SettingNameLatestLonghornVersion:                                    SettingDefinitionLatestLonghornVersion,
		SettingNameStableLonghornVersions:                                   SettingDefinitionStableLonghornVersions,
		SettingNameDefaultReplicaCount:                                      SettingDefinitionDefaultReplicaCount,
		SettingNameDefaultDataLocality:                                      SettingDefinitionDefaultDataLocality,
		SettingNameDefaultLonghornStaticStorageClass:                        SettingDefinitionDefaultLonghornStaticStorageClass,
		SettingNameTaintToleration:                                          SettingDefinitionTaintToleration,
		SettingNameSystemManagedComponentsNodeSelector:                      SettingDefinitionSystemManagedComponentsNodeSelector,
		SettingNameSystemManagedCSIComponentsResourceLimits:                 SettingDefinitionSystemManagedCSIComponentsResourceLimits,
		SettingNameSystemManagedNodeComponentsResourceRequirements:          SettingDefinitionSystemManagedNodeComponentsResourceRequirements,
		SettingNameCRDAPIVersion:                                            SettingDefinitionCRDAPIVersion,
		SettingNameAutoSalvage:                                              SettingDefinitionAutoSalvage,
		SettingNameAutoDeletePodWhenVolumeDetachedUnexpectedly:              SettingDefinitionAutoDeletePodWhenVolumeDetachedUnexpectedly,
		SettingNameBlacklistForAutoDeletePodWhenVolumeDetachedUnexpectedly:  SettingDefinitionBlacklistForAutoDeletePodWhenVolumeDetachedUnexpectedly,
		SettingNameRegistrySecret:                                           SettingDefinitionRegistrySecret,
		SettingNameDisableSchedulingOnCordonedNode:                          SettingDefinitionDisableSchedulingOnCordonedNode,
		SettingNameReplicaZoneSoftAntiAffinity:                              SettingDefinitionReplicaZoneSoftAntiAffinity,
		SettingNameNodeDownPodDeletionPolicy:                                SettingDefinitionNodeDownPodDeletionPolicy,
		SettingNameNodeDrainPolicy:                                          SettingDefinitionNodeDrainPolicy,
		SettingNameSkipStrictLocalVolumeEvictionOnNodeDrain:                 SettingDefinitionSkipStrictLocalVolumeEvictionOnNodeDrain,
		SettingNameDetachManuallyAttachedVolumesWhenCordoned:                SettingDefinitionDetachManuallyAttachedVolumesWhenCordoned,
		SettingNamePriorityClass:                                            SettingDefinitionPriorityClass,
		SettingNameDisableRevisionCounter:                                   SettingDefinitionDisableRevisionCounter,
		SettingNameReplicaReplenishmentWaitInterval:                         SettingDefinitionReplicaReplenishmentWaitInterval,
		SettingNameConcurrentReplicaRebuildPerNodeLimit:                     SettingDefinitionConcurrentReplicaRebuildPerNodeLimit,
		SettingNameReplicaRebuildConcurrentSyncLimit:                        SettingDefinitionReplicaRebuildConcurrentSyncLimit,
		SettingNameConcurrentBackingImageCopyReplenishPerNodeLimit:          SettingDefinitionConcurrentBackingImageCopyReplenishPerNodeLimit,
		SettingNameConcurrentBackupRestorePerNodeLimit:                      SettingDefinitionConcurrentVolumeBackupRestorePerNodeLimit,
		SettingNameSystemManagedPodsImagePullPolicy:                         SettingDefinitionSystemManagedPodsImagePullPolicy,
		SettingNameAllowVolumeCreationWithDegradedAvailability:              SettingDefinitionAllowVolumeCreationWithDegradedAvailability,
		SettingNameAutoCleanupSystemGeneratedSnapshot:                       SettingDefinitionAutoCleanupSystemGeneratedSnapshot,
		SettingNameAutoCleanupRecurringJobBackupSnapshot:                    SettingDefinitionAutoCleanupRecurringJobBackupSnapshot,
		SettingNameConcurrentAutomaticEngineUpgradePerNodeLimit:             SettingDefinitionConcurrentAutomaticEngineUpgradePerNodeLimit,
		SettingNameBackingImageCleanupWaitInterval:                          SettingDefinitionBackingImageCleanupWaitInterval,
		SettingNameBackingImageRecoveryWaitInterval:                         SettingDefinitionBackingImageRecoveryWaitInterval,
		SettingNameGuaranteedInstanceManagerCPU:                             SettingDefinitionGuaranteedInstanceManagerCPU,
		SettingNameKubernetesClusterAutoscalerEnabled:                       SettingDefinitionKubernetesClusterAutoscalerEnabled,
		SettingNameOrphanResourceAutoDeletion:                               SettingDefinitionOrphanResourceAutoDeletion,
		SettingNameOrphanResourceAutoDeletionGracePeriod:                    SettingDefinitionOrphanResourceAutoDeletionGracePeriod,
		SettingNameStorageNetwork:                                           SettingDefinitionStorageNetwork,
		SettingNameEndpointNetworkForRWXVolume:                              SettingDefinitionEndpointNetworkForRWXVolume,
		SettingNameFailedBackupTTL:                                          SettingDefinitionFailedBackupTTL,
		SettingNameRecurringSuccessfulJobsHistoryLimit:                      SettingDefinitionRecurringSuccessfulJobsHistoryLimit,
		SettingNameRecurringFailedJobsHistoryLimit:                          SettingDefinitionRecurringFailedJobsHistoryLimit,
		SettingNameRecurringJobMaxRetention:                                 SettingDefinitionRecurringJobMaxRetention,
		SettingNameSupportBundleFailedHistoryLimit:                          SettingDefinitionSupportBundleFailedHistoryLimit,
		SettingNameSupportBundleNodeCollectionTimeout:                       SettingDefinitionSupportBundleNodeCollectionTimeout,
		SettingNameDeletingConfirmationFlag:                                 SettingDefinitionDeletingConfirmationFlag,
		SettingNameEngineReplicaTimeout:                                     SettingDefinitionEngineReplicaTimeout,
		SettingNameSnapshotDataIntegrity:                                    SettingDefinitionSnapshotDataIntegrity,
		SettingNameSnapshotDataIntegrityImmediateCheckAfterSnapshotCreation: SettingDefinitionSnapshotDataIntegrityImmediateCheckAfterSnapshotCreation,
		SettingNameSnapshotDataIntegrityCronJob:                             SettingDefinitionSnapshotDataIntegrityCronJob,
		SettingNameSnapshotMaxCount:                                         SettingDefinitionSnapshotMaxCount,
		SettingNameSnapshotCountWarningThreshold:                            SettingDefinitionSnapshotCountWarningThreshold,
		SettingNameRestoreVolumeRecurringJobs:                               SettingDefinitionRestoreVolumeRecurringJobs,
		SettingNameRemoveSnapshotsDuringFilesystemTrim:                      SettingDefinitionRemoveSnapshotsDuringFilesystemTrim,
		SettingNameFastReplicaRebuildEnabled:                                SettingDefinitionFastReplicaRebuildEnabled,
		SettingNameReplicaFileSyncHTTPClientTimeout:                         SettingDefinitionReplicaFileSyncHTTPClientTimeout,
		SettingNameLongGRPCTimeOut:                                          SettingDefinitionLongGRPCTimeOut,
		SettingNameBackupCompressionMethod:                                  SettingDefinitionBackupCompressionMethod,
		SettingNameBackupConcurrentLimit:                                    SettingDefinitionBackupConcurrentLimit,
		SettingNameRestoreConcurrentLimit:                                   SettingDefinitionRestoreConcurrentLimit,
		SettingNameLogLevel:                                                 SettingDefinitionLogLevel,
		SettingNameV1DataEngine:                                             SettingDefinitionV1DataEngine,
		SettingNameV2DataEngine:                                             SettingDefinitionV2DataEngine,
		SettingNameDataEngineHugepageEnabled:                                SettingDefinitionDataEngineHugepageEnabled,
		SettingNameDataEngineMemorySize:                                     SettingDefinitionDataEngineMemorySize,
		SettingNameDataEngineIobufLargePoolSize:                             SettingDefinitionDataEngineIobufLargePoolSize,
		SettingNameDataEngineIobufSmallPoolSize:                             SettingDefinitionDataEngineIobufSmallPoolSize,
		SettingNameDataEngineSPDKStartupOptions:                             SettingDefinitionDataEngineSPDKStartupOptions,
		SettingNameDataEngineCPUMask:                                        SettingDefinitionDataEngineCPUMask,
		SettingNameDataEngineNumberOfCPUCores:                               SettingDefinitionDataEngineNumberOfCPUCores,
		SettingNameDataEngineLogLevel:                                       SettingDefinitionDataEngineLogLevel,
		SettingNameDataEngineLogFlags:                                       SettingDefinitionDataEngineLogFlags,
		SettingNameDataEngineInterruptModeEnabled:                           SettingDefinitionDataEngineInterruptModeEnabled,
		SettingNameDataEngineCPUIsolationEnabled:                            SettingDefinitionDataEngineCPUIsolationEnabled,
		SettingNameDataEngineDedicatedMainCoreEnabled:                       SettingDefinitionDataEngineDedicatedMainCoreEnabled,
		SettingNameReplicaDiskSoftAntiAffinity:                              SettingDefinitionReplicaDiskSoftAntiAffinity,
		SettingNameAllowEmptyNodeSelectorVolume:                             SettingDefinitionAllowEmptyNodeSelectorVolume,
		SettingNameAllowEmptyDiskSelectorVolume:                             SettingDefinitionAllowEmptyDiskSelectorVolume,
		SettingNameDisableSnapshotPurge:                                     SettingDefinitionDisableSnapshotPurge,
		SettingNameFreezeFilesystemForSnapshot:                              SettingDefinitionFreezeFilesystemForSnapshot,
		SettingNameAutoCleanupSnapshotWhenDeleteBackup:                      SettingDefinitionAutoCleanupSnapshotWhenDeleteBackup,
		SettingNameAutoCleanupSnapshotAfterOnDemandBackupCompleted:          SettingDefinitionAutoCleanupSnapshotAfterOnDemandBackupCompleted,
		SettingNameDefaultMinNumberOfBackingImageCopies:                     SettingDefinitionDefaultMinNumberOfBackingImageCopies,
		SettingNameBackupExecutionTimeout:                                   SettingDefinitionBackupExecutionTimeout,
		SettingNameRWXVolumeFastFailover:                                    SettingDefinitionRWXVolumeFastFailover,
		SettingNameRWXVolumeNumberOfConnections:                             SettingDefinitionRWXVolumeNumberOfConnections,
		SettingNameOfflineReplicaRebuilding:                                 SettingDefinitionOfflineReplicaRebuilding,
		SettingNameReplicaRebuildingBandwidthLimit:                          SettingDefinitionReplicaRebuildingBandwidthLimit,
		SettingNameDefaultUblkQueueDepth:                                    SettingDefinitionDefaultUblkQueueDepth,
		SettingNameDefaultNvmeTcpNrIoQueues:                                 SettingDefinitionDefaultNvmeTcpNrIoQueues,
		SettingNameDefaultUblkNumberOfQueue:                                 SettingDefinitionDefaultUblkNumberOfQueue,
		SettingNameDefaultBackupBlockSize:                                   SettingDefinitionDefaultBackupBlockSize,
		SettingNameEngineImagePodLivenessProbePeriod:                        SettingDefinitionEngineImagePodLivenessProbePeriod,
		SettingNameEngineImagePodLivenessProbeTimeout:                       SettingDefinitionEngineImagePodLivenessProbeTimeout,
		SettingNameEngineImagePodLivenessProbeFailureThreshold:              SettingDefinitionEngineImagePodLivenessProbeFailureThreshold,
		SettingNameInstanceManagerPodLivenessProbeTimeout:                   SettingDefinitionInstanceManagerPodLivenessProbeTimeout,
		SettingNameAllowInstanceManagerAutomaticUpgrade:                     SettingDefinitionAllowInstanceManagerAutomaticUpgrade,
		SettingNameInstanceManagerUpgradeStartTime:                          SettingDefinitionInstanceManagerUpgradeStartTime,
		SettingNameInstanceManagerUpgradeTimeout:                            SettingDefinitionInstanceManagerUpgradeTimeout, SettingNameLogPath: SettingDefinitionLogPath,
		SettingNameNodeDiskHealthMonitoring:                SettingDefinitionNodeDiskHealthMonitoring,
		SettingNameSnapshotHeavyTaskConcurrentLimit:        SettingDefinitionSnapshotHeavyTaskConcurrentLimit,
		SettingNameCSIAllowedTopologyKeys:                  SettingDefinitionCSIAllowedTopologyKeys,
		SettingNameCSIStorageCapacityTracking:              SettingDefinitionCSIStorageCapacityTracking,
		SettingNameAllowLiveEngineUpgradeOnSameImageCommit: SettingDefinitionAllowLiveEngineUpgradeOnSameImageCommit,
		SettingNameHookReleaseAttempts:                     SettingDefinitionHookReleaseAttempts,
		SettingNameHookReleaseTimeout:                      SettingDefinitionHookReleaseTimeout,
	}

	SettingDefinitionAllowRecurringJobWhileVolumeDetached = SettingDefinition{
		DisplayName: "Allow Recurring Job While Volume Is Detached",
		Description: "If this setting is enabled, Longhorn will automatically attaches the volume and takes snapshot/backup when it is the time to do recurring snapshot/backup. \n\n" +
			"Note that the volume is not ready for workload during the period when the volume was automatically attached. " +
			"Workload will have to wait until the recurring job finishes.",
		Category:           SettingCategoryBackup,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "false",
	}

	SettingDefinitionFailedBackupTTL = SettingDefinition{
		DisplayName: "Failed Backup Time to Live",
		Description: "In minutes. This setting determines how long Longhorn will keep the backup resource that was failed. Set to 0 to disable the auto-deletion.\n" +
			"Failed backups will be checked and cleaned up during backupstore polling which is controlled by **Backupstore Poll Interval** setting.\n" +
			"Hence this value determines the minimal wait interval of the cleanup. And the actual cleanup interval is multiple of **Backupstore Poll Interval**.\n" +
			"Disabling **Backupstore Poll Interval** also means to disable failed backup auto-deletion.\n\n",
		Category:           SettingCategoryBackup,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "1440",
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 0,
		},
	}

	SettingDefinitionBackupExecutionTimeout = SettingDefinition{
		DisplayName:        "Backup Execution Timeout",
		Description:        "Number of minutes that Longhorn allows for the backup execution. The default value is 1.",
		Category:           SettingCategoryBackup,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "1",
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 1,
		},
	}

	SettingDefinitionRestoreVolumeRecurringJobs = SettingDefinition{
		DisplayName: "Restore Volume Recurring Jobs",
		Description: "Restore recurring jobs from the backup volume on the backup target and create recurring jobs if not exist during a backup restoration.\n\n" +
			"Longhorn also supports individual volume setting. The setting can be specified on Backup page when making a backup restoration, this overrules the global setting.\n\n" +
			"The available volume setting options are: \n\n" +
			"- **ignored**. This is the default option that instructs Longhorn to inherit from the global setting.\n" +
			"- **enabled**. This option instructs Longhorn to restore recurring jobs/groups from the backup target forcibly.\n" +
			"- **disabled**. This option instructs Longhorn no restoring recurring jobs/groups should be done.\n",
		Category:           SettingCategoryBackup,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "false",
	}

	SettingDefinitionCreateDefaultDiskLabeledNodes = SettingDefinition{
		DisplayName: "Create Default Disk on Labeled Nodes",
		Description: "Create default Disk automatically only on Nodes with the label " +
			"\"node.longhorn.io/create-default-disk=true\" if no other disks exist. If disabled, the default disk will " +
			"be created on all new nodes when each node is first added.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "false",
	}

	SettingDefinitionDefaultDataPath = SettingDefinition{
		DisplayName: "Default Data Path",
		Description: "Default path to use for storing data on a host, specified per data engine. " +
			"The V1 value is an absolute directory path for a filesystem-type disk; if empty, /var/lib/longhorn/ is used. " +
			"The V2 value is a block device path or a PCI BDF address for a block-type disk; if empty, no block-type disk is created, and V2 volumes require a block-type disk to be added manually.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeString,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: true,
		Default:            fmt.Sprintf("{%q:%q,%q:%q}", longhorn.DataEngineTypeV1, DefaultDiskDataPathV1, longhorn.DataEngineTypeV2, ""),
	}

	SettingDefinitionDefaultEngineImage = SettingDefinition{
		DisplayName: "Default Engine Image",
		Description: "The default engine image used by the manager. Can be changed on the manager starting command line only.\n\n" +
			"**Note:** This engine image is required only for the V1 Data Engine and is not used by the V2 Data Engine.",
		Category:           SettingCategorySystemInfo,
		Type:               SettingTypeString,
		Required:           true,
		ReadOnly:           true,
		DataEngineSpecific: false,
	}

	SettingDefinitionDefaultInstanceManagerImage = SettingDefinition{
		DisplayName:        "Default Instance Manager Image",
		Description:        "The default instance manager image used by the manager. Can be changed on the manager starting command line only",
		Category:           SettingCategorySystemInfo,
		Type:               SettingTypeDeprecated,
		Required:           true,
		ReadOnly:           true,
		DataEngineSpecific: false,
	}

	SettingDefinitionDefaultBackingImageManagerImage = SettingDefinition{
		DisplayName:        "Default Backing Image Manager Image",
		Description:        "The default backing image manager image used by the manager. Can be changed on the manager starting command line only",
		Category:           SettingCategorySystemInfo,
		Type:               SettingTypeDeprecated,
		Required:           true,
		ReadOnly:           true,
		DataEngineSpecific: false,
	}

	SettingDefinitionSupportBundleManagerImage = SettingDefinition{
		DisplayName:        "Support Bundle Manager Image",
		Description:        "The support bundle manager image for the support bundle generation.",
		Category:           SettingCategorySystemInfo,
		Type:               SettingTypeString,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
	}

	SettingDefinitionReplicaSoftAntiAffinity = SettingDefinition{
		DisplayName:        "Replica Node Level Soft Anti-Affinity",
		Description:        "Allow scheduling on nodes with existing healthy replicas of the same volume",
		Category:           SettingCategoryScheduling,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "false",
	}

	SettingDefinitionFreezeFilesystemForSnapshot = SettingDefinition{
		DisplayName: "Freeze Filesystem For Snapshot",
		Description: "This setting only applies to volumes with the Kubernetes volume mode `Filesystem`. When enabled, Longhorn freezes the volume's filesystem immediately before creating a user-initiated snapshot. When disabled or when the Kubernetes volume mode is `Block`, Longhorn instead attempts a system sync before creating a user-initiated snapshot. \n\n" +
			"When this setting is disabled, all data is flushed to disk just before the snapshot is created, but Longhorn cannot completely block write attempts during the brief interval between the system sync and snapshot creation. I/O is not paused during the system sync, so workloads likely do not notice that a snapshot is being created.\n\n" +
			"The default option for this setting is `false` because kernels with version `v5.17` or earlier may not respond correctly when a volume crashes while a freeze is ongoing. This is not likely to happen but if it does, an affected kernel will not allow you to unmount the filesystem or stop processes using the filesystem without rebooting the node. Only enable this setting if you plan to use kernels with version `5.17` or later, and ext4 or XFS filesystems.\n\n" +
			"You can override this setting (using the field freezeFilesystemForSnapshot) for specific volumes through the Longhorn UI, a StorageClass, or direct changes to an existing volume.",
		Category:           SettingCategorySnapshot,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: true,
		Default:            fmt.Sprintf("{%q:\"false\"}", longhorn.DataEngineTypeV1),
	}

	SettingDefinitionReplicaAutoBalance = SettingDefinition{
		DisplayName: "Replica Auto Balance",
		Description: "Enable this setting automatically rebalances replicas when discovered an available node.\n\n" +
			"The available global options are: \n\n" +
			"- **disabled**. This is the default option. No replica auto-balance will be done.\n" +
			"- **least-effort**. This option instructs Longhorn to balance replicas for minimal redundancy.\n" +
			"- **best-effort**. This option instructs Longhorn to balance replicas for even redundancy.\n\n" +
			"Longhorn also support individual volume setting. The setting can be specified on Volume page, this overrules the global setting.\n\n" +
			"The available volume setting options are: \n\n" +
			"- **ignored**. This is the default option that instructs Longhorn to inherit from the global setting.\n" +
			"- **disabled**. This option instructs Longhorn no replica auto-balance should be done.\n" +
			"- **least-effort**. This option instructs Longhorn to balance replicas for minimal redundancy.\n" +
			"- **best-effort**. This option instructs Longhorn to balance replicas for even redundancy.\n",
		Category:           SettingCategoryScheduling,
		Type:               SettingTypeString,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            string(longhorn.ReplicaAutoBalanceDisabled),
		Choices: []any{
			string(longhorn.ReplicaAutoBalanceDisabled),
			string(longhorn.ReplicaAutoBalanceLeastEffort),
			string(longhorn.ReplicaAutoBalanceBestEffort),
		},
	}

	SettingDefinitionReplicaAutoBalanceDiskPressurePercentage = SettingDefinition{
		DisplayName: "Replica Auto Balance Disk Pressure Threshold (%)",
		Description: "Percentage of currently used storage that triggers automatic replica rebalancing.\n\n" +
			"When the threshold is reached, Longhorn automatically rebuilds replicas that are under disk pressure on another disk within the same node.\n\n" +
			"To disable this feature, set the value to 0.\n\n" +
			"**Note:** This setting takes effect only when the following conditions are met:\n" +
			"- **Replica Auto Balance** is set to **best-effort**.\n" +
			"- At least one other disk on the node has sufficient available space.\n\n" +
			"**Note:** This feature is not affected by the **Replica Node Level Soft Anti-Affinity** setting.",
		Category:           SettingCategoryScheduling,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "90",
	}

	SettingDefinitionStorageOverProvisioningPercentage = SettingDefinition{
		DisplayName:        "Storage Over Provisioning Percentage",
		Description:        "The over-provisioning percentage defines how much storage can be allocated relative to the hard drive's capacity",
		Category:           SettingCategoryScheduling,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "100",
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 0,
		},
	}

	SettingDefinitionStorageMinimalAvailablePercentage = SettingDefinition{
		DisplayName:        "Storage Minimal Available Percentage",
		Description:        "If the minimum available disk capacity exceeds the actual percentage of available disk capacity, the disk becomes unschedulable until more space is freed up.",
		Category:           SettingCategoryScheduling,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "25",
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 0,
			ValueIntRangeMaximum: 100,
		},
	}

	SettingDefinitionStorageReservedPercentageForDefaultDisk = SettingDefinition{
		DisplayName:        "Storage Reserved Percentage For Default Disk",
		Description:        "The reserved percentage specifies the percentage of disk space that will not be allocated to the default disk on each new Longhorn node",
		Category:           SettingCategoryScheduling,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "30",
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 0,
			ValueIntRangeMaximum: 100,
		},
	}

	SettingDefinitionUpgradeChecker = SettingDefinition{
		DisplayName:        "Enable Upgrade Checker",
		Description:        "Upgrade Checker will check for new Longhorn version periodically. When there is a new version available, a notification will appear in the UI",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "true",
	}

	SettingDefinitionUpgradeResponderURL = SettingDefinition{
		DisplayName:        "Upgrade Responder URL",
		Description:        "The Upgrade Responder sends a notification whenever a new Longhorn version that you can upgrade to becomes available",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeString,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "https://longhorn-upgrade-responder.rancher.io/v1/checkupgrade",
	}

	SettingDefinitionManagerURL = SettingDefinition{
		DisplayName:        "Manager URL",
		Description:        "The external URL used to access the Longhorn Manager API. When set, this URL is returned in API responses (the actions and links fields) instead of the internal pod IP. This is useful when accessing the API through Ingress or Gateway API HTTPRoute. Format: scheme://host[:port] (for example, https://longhorn.example.com or https://longhorn.example.com:8443). Leave it empty to use the default behavior. Warning: Internal components (including longhorn-driver-deployer and longhorn-csi-plugin) follow the links returned in API responses. If this URL passes through proxy middleware (such as an OAuth2 proxy, ingress auth, or any other HTTP-intercepting layer), those components may receive an unexpected response (such as an HTML redirect) instead of JSON, causing errors such as \"invalid character '<' looking for beginning of value\" and CSI driver deployment failure.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeString,
		Required:           false,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "",
	}

	SettingDefinitionAllowCollectingLonghornUsageMetrics = SettingDefinition{
		DisplayName: "Allow Collecting Longhorn Usage Metrics",
		Description: "Enabling this setting will allow Longhorn to provide additional usage metrics to https://metrics.longhorn.io/.\n" +
			"This information will help us better understand how Longhorn is being used, which will ultimately contribute to future improvements.\n",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "true",
	}

	SettingDefinitionKubernetesMetricsServerMetricsEnabled = SettingDefinition{
		DisplayName: "Kubernetes Metrics Server Metrics Enabled",
		Description: "Enabling this setting allows Longhorn to query the Kubernetes Metrics Server ('metrics.k8s.io') for pod and node resource usage. " +
			"Disable if Metrics Server is not installed to prevent repeated scrape errors and unnecessary API traffic. " +
			"Disabling hides metrics for: longhorn_node_cpu_usage_millicpu, longhorn_node_memory_usage_bytes, " +
			"longhorn_instance_manager_cpu_usage_millicpu, longhorn_instance_manager_memory_usage_bytes, " +
			"longhorn_manager_cpu_usage_millicpu, longhorn_manager_memory_usage_bytes.\n",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "true",
	}

	SettingDefinitionCurrentLonghornVersion = SettingDefinition{
		DisplayName:        "Current Longhorn Version",
		Description:        "The current Longhorn version.",
		Category:           SettingCategorySystemInfo,
		Type:               SettingTypeString,
		Required:           false,
		ReadOnly:           true,
		DataEngineSpecific: false,
		Default:            meta.Version,
	}

	SettingDefinitionLatestLonghornVersion = SettingDefinition{
		DisplayName:        "Latest Longhorn Version",
		Description:        "The latest version of Longhorn available. Updated by Upgrade Checker automatically",
		Category:           SettingCategorySystemInfo,
		Type:               SettingTypeString,
		Required:           false,
		ReadOnly:           true,
		DataEngineSpecific: false,
	}

	SettingDefinitionStableLonghornVersions = SettingDefinition{
		DisplayName:        "Stable Longhorn Versions",
		Description:        "The latest stable version of every minor release line. Updated by Upgrade Checker automatically",
		Category:           SettingCategorySystemInfo,
		Type:               SettingTypeString,
		Required:           false,
		ReadOnly:           true,
		DataEngineSpecific: false,
	}

	SettingDefinitionDefaultReplicaCount = SettingDefinition{
		DisplayName:        "Default Replica Count",
		Description:        "The default number of replicas when a volume is created from the Longhorn UI. For Kubernetes configuration, update the `numberOfReplicas` in the StorageClass",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: true,
		Default:            fmt.Sprintf("{%q:\"3\",%q:\"3\"}", longhorn.DataEngineTypeV1, longhorn.DataEngineTypeV2),
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 1,
			ValueIntRangeMaximum: 20,
		},
	}

	SettingDefinitionDefaultDataLocality = SettingDefinition{
		DisplayName: "Default Data Locality",
		Description: "We say a Longhorn volume has data locality if there is a local replica of the volume on the same node as the pod which is using the volume.\n\n" +
			"This setting specifies the default data locality when a volume is created from the Longhorn UI. For Kubernetes configuration, update the `dataLocality` in the StorageClass\n\n" +
			"The available modes are: \n\n" +
			"- **disabled**. This is the default option. There may or may not be a replica on the same node as the attached volume (workload)\n" +
			"- **best-effort**. This option instructs Longhorn to try to keep a replica on the same node as the attached volume (workload). Longhorn will not stop the volume, even if it cannot keep a replica local to the attached volume (workload) due to environment limitation, e.g. not enough disk space, incompatible disk tags, etc.\n" +
			"- **strict-local**. This option enforces Longhorn keep the only one replica on the same node as the attached volume.\n",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeString,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            string(longhorn.DataLocalityDisabled),
		Choices: []any{
			string(longhorn.DataLocalityDisabled),
			string(longhorn.DataLocalityBestEffort),
			string(longhorn.DataLocalityStrictLocal),
		},
	}

	SettingDefinitionDefaultLonghornStaticStorageClass = SettingDefinition{
		DisplayName:        "Default Longhorn Static StorageClass Name",
		Description:        "The 'storageClassName' is given to PVs and PVCs that are created for an existing Longhorn volume. The StorageClass name can also be used as a label, so it is possible to use a Longhorn StorageClass to bind a workload to an existing PV without creating a Kubernetes StorageClass object.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeString,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "longhorn-static",
	}

	SettingDefinitionTaintToleration = SettingDefinition{
		DisplayName: "Kubernetes Taint Toleration",
		Description: "If you want to dedicate nodes to just store Longhorn replicas and reject other general workloads, you can set tolerations for **all** Longhorn components and add taints to the nodes dedicated for storage. " +
			"Longhorn system contains user deployed components (e.g, Longhorn manager, Longhorn driver, Longhorn UI) and system managed components (e.g, instance manager, engine image, CSI driver, etc.) " +
			"This setting only sets taint tolerations for system managed components. " +
			"Depending on how you deployed Longhorn, you need to set taint tolerations for user deployed components in Helm chart or deployment YAML file. " +
			"All Longhorn volumes should be detached before modifying toleration settings. " +
			"We recommend setting tolerations during Longhorn deployment because the Longhorn system cannot be operated during the update. " +
			"Multiple tolerations can be set here, and these tolerations are separated by semicolon. For example: \n\n" +
			"* `key1=value1:NoSchedule; key2:NoExecute:` this toleration tolerates everything because an empty key with operator `Exists` matches all keys, values and effects \n\n" +
			"* `key1=value1:`  this toleration has empty effect. It matches all effects with key `key1` \n\n" +
			"Because `kubernetes.io` is used as the key of all Kubernetes default tolerations, it should not be used in the toleration settings.\n\n",
		Category:           SettingCategoryDangerZone,
		Type:               SettingTypeString,
		Required:           false,
		ReadOnly:           false,
		DataEngineSpecific: false,
	}

	SettingDefinitionSystemManagedComponentsNodeSelector = SettingDefinition{
		DisplayName: "System Managed Components Node Selector",
		Description: "If you want to restrict Longhorn components to only run on particular set of nodes, you can set node selector for **all** Longhorn components. " +
			"Longhorn system contains user deployed components (e.g, Longhorn manager, Longhorn driver, Longhorn UI) and system managed components (e.g, instance manager, engine image, CSI driver, etc.) " +
			"You must follow the below order when set the node selector:\n\n" +
			"1. Set node selector for user deployed components in Helm chart or deployment YAML file depending on how you deployed Longhorn.\n\n" +
			"2. Set node selector for system managed components in here.\n\n" +
			"All Longhorn volumes should be detached before modifying node selector settings. " +
			"We recommend setting node selector during Longhorn deployment because the Longhorn system cannot be operated during the update. " +
			"Multiple label key-value pairs are separated by semicolon. For example: \n\n" +
			"* `label-key1=label-value1; label-key2=label-value2` \n\n" +
			"Please see the documentation at https://longhorn.io for more detailed instructions about changing node selector",
		Category:           SettingCategoryDangerZone,
		Type:               SettingTypeString,
		Required:           false,
		ReadOnly:           false,
		DataEngineSpecific: false,
	}

	SettingDefinitionSystemManagedNodeComponentsResourceRequirements = SettingDefinition{
		DisplayName: "System Managed Node Components Resource Requirements",
		Description: "Pod resource requirements (requests and limits) of the system-managed components that run on a specific node, " +
			"as a JSON object keyed by component with Kubernetes ResourceRequirements as values. " +
			"Supported components: instance-manager-v1, instance-manager-v2, share-manager, backing-image-manager, backing-image-data-source. " +
			"A component missing from the object keeps Longhorn's built-in resources. \n\n" +
			"This setting is node specific: a node group override (selected by the node label node.longhorn.io/setting-group) is applied as a JSON merge patch (a group may set one field of one component). " +
			"For instance managers the configured block takes precedence over the Guaranteed Instance Manager CPU setting and the deprecated node field " +
			"instanceManagerCPURequest; the V2 Data Engine hugepage limit and, with Data Engine Number of CPU Cores set, the whole-core CPU request and " +
			"Guaranteed QoS limits are added on top and only raise or fill values. Instance manager pods are recreated once no instance runs in them; " +
			"share manager and backing image pods pick a change up at their next creation. Share manager pods are placed by the Kubernetes scheduler, so only " +
			"the global share-manager block applies to them. WARNING: a memory limit on an instance manager is dangerous, because an OOM kill takes down " +
			"every volume instance on the node. \n\n" +
			"Example:\n\n" +
			"```json\n" +
			"{\n" +
			"  \"instance-manager-v2\": {\"requests\": {\"cpu\": \"2\", \"memory\": \"2Gi\"}, \"limits\": {\"cpu\": \"2\"}},\n" +
			"  \"share-manager\": {\"requests\": {\"cpu\": \"50m\", \"memory\": \"64Mi\"}}\n" +
			"}\n" +
			"```",
		Category:           SettingCategoryDangerZone,
		Type:               SettingTypeString,
		Required:           false,
		ReadOnly:           false,
		DataEngineSpecific: false,
		NodeSpecific:       true,
		Default:            "",
	}

	SettingDefinitionSystemManagedCSIComponentsResourceLimits = SettingDefinition{
		DisplayName: "System Managed CSI Components Resource Limits",
		Description: "This setting allows you to configure CPU and memory requests/limits for system-managed CSI components. " +
			"Supported components include: csi-attacher, csi-provisioner, csi-resizer, csi-snapshotter, " +
			"longhorn-csi-plugin, node-driver-registrar, and longhorn-liveness-probe. " +
			"The value must be a JSON object with component names as keys and Kubernetes ResourceRequirements " +
			"(requests and limits) as values. Only the components defined in the JSON object will have their " +
			"resource requirements overridden; all others will continue using Longhorn's defaults. " +
			"Updating resource limits will restart the affected CSI components. During this period, new volume " +
			"provisioning, expansion, snapshot, or attach/detach operations may be temporarily delayed. Existing " +
			"mounted volumes remain usable.\n\n" +
			"Example:\n\n" +
			"```json\n" +
			"{\n" +
			"  \"csi-attacher\": {\n" +
			"    \"requests\": {\"cpu\": \"100m\", \"memory\": \"128Mi\"},\n" +
			"    \"limits\": {\"cpu\": \"200m\", \"memory\": \"256Mi\"}\n" +
			"  },\n" +
			"  \"csi-provisioner\": {\n" +
			"    \"requests\": {\"cpu\": \"100m\", \"memory\": \"128Mi\"},\n" +
			"    \"limits\": {\"cpu\": \"200m\", \"memory\": \"256Mi\"}\n" +
			"  },\n" +
			"  \"longhorn-csi-plugin\": {\n" +
			"    \"requests\": {\"cpu\": \"100m\", \"memory\": \"128Mi\"},\n" +
			"    \"limits\": {\"cpu\": \"200m\", \"memory\": \"256Mi\"}\n" +
			"  },\n" +
			"  \"node-driver-registrar\": {\n" +
			"    \"requests\": {\"cpu\": \"50m\", \"memory\": \"64Mi\"},\n" +
			"    \"limits\": {\"cpu\": \"100m\", \"memory\": \"128Mi\"}\n" +
			"  }\n" +
			"}\n" +
			"```\n\n" +
			"Supported components: csi-attacher, csi-provisioner, csi-resizer, csi-snapshotter, longhorn-csi-plugin, node-driver-registrar, longhorn-liveness-probe",
		Category:           SettingCategoryDangerZone,
		Type:               SettingTypeString,
		Required:           false,
		ReadOnly:           false,
		DataEngineSpecific: false,
	}

	SettingDefinitionCRDAPIVersion = SettingDefinition{
		DisplayName:        "Custom Resource API Version",
		Description:        "The current customer resource's API version, e.g. longhorn.io/v1beta2. Set by manager automatically",
		Category:           SettingCategorySystemInfo,
		Type:               SettingTypeString,
		Required:           true,
		ReadOnly:           true,
		DataEngineSpecific: false,
	}

	SettingDefinitionAutoSalvage = SettingDefinition{
		DisplayName:        "Automatic salvage",
		Description:        "If enabled, volumes will be automatically salvaged when all the replicas become faulty e.g. due to network disconnection. Longhorn will try to figure out which replica(s) are usable, then use them for the volume.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "true",
	}

	SettingDefinitionAutoDeletePodWhenVolumeDetachedUnexpectedly = SettingDefinition{
		DisplayName: "Automatically Delete Workload Pod when The Volume Is Detached Unexpectedly",
		Description: "If enabled, Longhorn will automatically delete the workload pod that is managed by a controller (e.g. deployment, statefulset, daemonset, etc...) when Longhorn volume is detached unexpectedly (e.g. during Kubernetes upgrade, Docker reboot, or network disconnect). " +
			"By deleting the pod, its controller restarts the pod and Kubernetes handles volume reattachment and remount. \n\n" +
			"If disabled, Longhorn will not delete the workload pod that is managed by a controller. You will have to manually restart the pod to reattach and remount the volume. \n\n" +
			"**Note:** This setting doesn't apply to the workload pods that don't have a controller. Longhorn never deletes them.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "true",
	}

	SettingDefinitionBlacklistForAutoDeletePodWhenVolumeDetachedUnexpectedly = SettingDefinition{
		DisplayName: "Blacklist for Automatically Delete Workload Pod when The Volume Is Detached Unexpectedly",
		Description: "Blacklist of controller api/kind values for the setting Automatically Delete Workload Pod when the Volume Is Detached Unexpectedly" +
			"If a workload pod is managed by a controller whose api/kind is listed in this blacklist, Longhorn will not automatically delete the pod when its volume is unexpectedly detached.\n\n" +
			"Multiple controller apiVersion/kind entries can be specified, separated by semicolons. For example: `apps/StatefulSet;apps/DaemonSet`.\n\n" +
			"**Note:** The controller api/kind is case sensitive and must exactly match the api/kind in the workload pod's owner reference.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeString,
		Required:           false,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "",
	}

	SettingDefinitionRegistrySecret = SettingDefinition{
		DisplayName:        "Registry secret",
		Description:        "The Kubernetes Secret name",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeString,
		Required:           false,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "",
	}

	SettingDefinitionDisableSchedulingOnCordonedNode = SettingDefinition{
		DisplayName:        "Disable Scheduling On Cordoned Node",
		Description:        `Disable Longhorn manager to schedule replica on Kubernetes cordoned node`,
		Category:           SettingCategoryScheduling,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "true",
	}

	SettingDefinitionReplicaZoneSoftAntiAffinity = SettingDefinition{
		DisplayName:        "Replica Zone Level Soft Anti-Affinity",
		Description:        "Allow scheduling new Replicas of Volume to the Nodes in the same Zone as existing healthy Replicas. Nodes don't belong to any Zone will be treated as in the same Zone. Notice that Longhorn relies on label `topology.kubernetes.io/zone=<Zone name of the node>` in the Kubernetes node object to identify the zone.",
		Category:           SettingCategoryScheduling,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "true",
	}

	SettingDefinitionNodeDownPodDeletionPolicy = SettingDefinition{
		DisplayName: "Pod Deletion Policy When Node is Down",
		Description: "Defines the Longhorn action when a Volume is stuck with a StatefulSet/Deployment Pod on a node that is down.\n" +
			"- **do-nothing** is the default Kubernetes behavior of never force deleting StatefulSet/Deployment terminating pods. Since the pod on the node that is down isn't removed, Longhorn volumes are stuck on nodes that are down.\n" +
			"- **delete-statefulset-pod** Longhorn will force delete StatefulSet terminating pods on nodes that are down to release Longhorn volumes so that Kubernetes can spin up replacement pods.\n" +
			"- **delete-deployment-pod** Longhorn will force delete Deployment terminating pods on nodes that are down to release Longhorn volumes so that Kubernetes can spin up replacement pods.\n" +
			"- **delete-both-statefulset-and-deployment-pod** Longhorn will force delete StatefulSet/Deployment terminating pods on nodes that are down to release Longhorn volumes so that Kubernetes can spin up replacement pods.\n",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeString,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            string(NodeDownPodDeletionPolicyDoNothing),
		Choices: []any{
			string(NodeDownPodDeletionPolicyDoNothing),
			string(NodeDownPodDeletionPolicyDeleteStatefulSetPod),
			string(NodeDownPodDeletionPolicyDeleteDeploymentPod),
			string(NodeDownPodDeletionPolicyDeleteBothStatefulsetAndDeploymentPod),
		},
	}

	SettingDefinitionNodeDrainPolicy = SettingDefinition{
		DisplayName: "Node Drain Policy",
		Description: "Define the policy to use when a node with the last healthy replica of a volume is drained.\n" +
			"- **block-for-eviction** Longhorn will automatically evict all replicas and block the drain until eviction is complete.\n" +
			"- **block-for-eviction-if-contains-last-replica** Longhorn will automatically evict any replicas that don't have a healthy counterpart and block the drain until eviction is complete.\n" +
			"- **block-if-contains-last-replica** Longhorn will block the drain when the node contains the last healthy replica of a volume.\n" +
			"- **allow-if-replica-is-stopped** Longhorn will allow the drain when the node contains the last healthy replica of a volume but the replica is stopped. WARNING: possible data loss if the node is removed after draining. Select this option if you want to drain the node and do in-place upgrade/maintenance.\n" +
			"- **always-allow** Longhorn will allow the drain even though the node contains the last healthy replica of a volume. WARNING: possible data loss if the node is removed after draining. Also possible data corruption if the last replica was running during the draining.\n" +
			"\nReplicas of strict-local volumes cannot be evicted. See the **Skip Strict-Local Volume Eviction on Node Drain** setting for how the blocking policies handle them.\n",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeString,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            string(NodeDrainPolicyBlockIfContainsLastReplica),
		Choices: []any{
			string(NodeDrainPolicyBlockForEviction),
			string(NodeDrainPolicyBlockForEvictionIfContainsLastReplica),
			string(NodeDrainPolicyBlockIfContainsLastReplica),
			string(NodeDrainPolicyAllowIfReplicaIsStopped),
			string(NodeDrainPolicyAlwaysAllow),
		},
	}

	SettingDefinitionSkipStrictLocalVolumeEvictionOnNodeDrain = SettingDefinition{
		DisplayName: "Skip Strict-Local Volume Eviction on Node Drain",
		Description: "Only takes effect when the **Node Drain Policy** is **block-for-eviction**, **block-for-eviction-if-contains-last-replica** or **block-if-contains-last-replica**. " +
			"The replica of a strict-local volume is pinned to its node and cannot be evicted, so these policies block the drain for as long as the volume exists.\n" +
			"When enabled, Longhorn does not request eviction for replicas of strict-local volumes on a draining node, and allows the drain once every volume on the node is detached and these replicas are stopped. " +
			"A warning event is recorded on each strict-local volume left on the drained node.\n" +
			"WARNING: The drained node holds the only copy of the data of these volumes. Removing the node after the drain results in data loss.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "false",
	}

	SettingDefinitionDetachManuallyAttachedVolumesWhenCordoned = SettingDefinition{
		DisplayName:        "Detach Manually Attached Volumes When Cordoned",
		Description:        "Automatically detach volumes that are attached manually when node is cordoned.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "false",
	}

	SettingDefinitionPriorityClass = SettingDefinition{
		DisplayName: "Priority Class",
		Description: "The name of the Priority Class to set on the Longhorn components. This can help prevent Longhorn components from being evicted under Node Pressure. \n" +
			"Longhorn system contains user deployed components (e.g, Longhorn manager, Longhorn driver, Longhorn UI) and system managed components (e.g, instance manager, engine image, CSI driver, etc.) " +
			"Note that this setting only sets Priority Class for system managed components. " +
			"Depending on how you deployed Longhorn, you need to set Priority Class for user deployed components in Helm chart or deployment YAML file. \n",
		Category:           SettingCategoryDangerZone,
		Required:           false,
		ReadOnly:           false,
		DataEngineSpecific: false,
	}

	SettingDefinitionDisableRevisionCounter = SettingDefinition{
		DisplayName:        "Disable Revision Counter",
		Description:        "This setting is only for volumes created by UI. By default, this is true meaning Longhorn will not have revision counter file to track every write to the volume. During the salvage recovering, Longhorn will use the 'volume-head-xxx.img' file last modification time and file size to pick the replica candidate to recover the whole volume. If this setting is false, there will be a revision counter file to track every write to the volume. During salvage recovering Longhorn will pick the replica with largest revision counter as candidate to recover the whole volume.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: true,
		Default:            fmt.Sprintf("{%q:\"true\"}", longhorn.DataEngineTypeV1),
	}

	SettingDefinitionReplicaReplenishmentWaitInterval = SettingDefinition{
		DisplayName: "Replica Replenishment Wait Interval",
		Description: "In seconds. The interval determines how long Longhorn will wait at least in order to reuse the existing data on a failed replica rather than directly creating a new replica for a degraded volume.\n" +
			"Warning: This option works only when there is a failed replica in the volume. And this option may block the rebuilding for a while in the case.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "600",
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 0,
		},
	}

	SettingDefinitionConcurrentReplicaRebuildPerNodeLimit = SettingDefinition{
		DisplayName: "Concurrent Replica Rebuild Per Node Limit",
		Description: "This setting controls how many replicas on a node can be rebuilt simultaneously. \n\n" +
			"Typically, Longhorn can block the replica starting once the current rebuilding count on a node exceeds the limit. But when the value is 0, it means disabling the replica rebuilding. \n\n" +
			"WARNING: \n\n" +
			"  - The old setting \"Disable Replica Rebuild\" is replaced by this setting. \n\n" +
			"  - Different from relying on replica starting delay to limit the concurrent rebuilding, if the rebuilding is disabled, replica object replenishment will be directly skipped. \n\n" +
			"  - When the value is 0, the eviction and data locality feature won't work. But this shouldn't have any impact to any current replica rebuild and backup restore.",
		Category:           SettingCategoryDangerZone,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "5",
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 0,
		},
	}

	SettingDefinitionReplicaRebuildConcurrentSyncLimit = SettingDefinition{
		DisplayName: "Replica Rebuild Concurrent Sync Limit",
		Description: "This setting controls the maximum number of file synchronization operations that can run concurrently during a single replica rebuild. \n\n" +
			"Right now, it's for v1 data engine only.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: true,
		Default:            fmt.Sprintf("{%q:\"1\"}", longhorn.DataEngineTypeV1),
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 1,
			ValueIntRangeMaximum: 5,
		},
	}

	SettingDefinitionConcurrentBackingImageCopyReplenishPerNodeLimit = SettingDefinition{
		DisplayName: "Concurrent Backing Image Replenish Per Node Limit",
		Description: "This setting controls how many backing images copy on a node can be replenished simultaneously. \n\n" +
			"Typically, Longhorn can block the backing image copy starting once the current replenishing count on a node exceeds the limit. But when the value is 0, it means disabling the backing image replenish.",
		Category:           SettingCategoryDangerZone,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "5",
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 0,
		},
	}

	SettingDefinitionConcurrentVolumeBackupRestorePerNodeLimit = SettingDefinition{
		DisplayName: "Concurrent Volume Backup Restore Per Node Limit",
		Description: "This setting controls how many volumes on a node can restore the backup concurrently.\n\n" +
			"Longhorn blocks the backup restore once the restoring volume count exceeds the limit.\n\n" +
			"Set the value to **0** to disable backup restore.\n\n",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "5",
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 0,
		},
	}

	SettingDefinitionSystemManagedPodsImagePullPolicy = SettingDefinition{
		DisplayName: "System Managed Pod Image Pull Policy",
		Description: "This setting defines the Image Pull Policy of Longhorn system managed pods, e.g. instance manager, engine image, CSI driver, etc. " +
			"The new Image Pull Policy will only apply after the system managed pods restart.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeString,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            string(SystemManagedPodsImagePullPolicyIfNotPresent),
		Choices: []any{
			string(SystemManagedPodsImagePullPolicyIfNotPresent),
			string(SystemManagedPodsImagePullPolicyNever),
			string(SystemManagedPodsImagePullPolicyAlways),
		},
	}

	SettingDefinitionAllowVolumeCreationWithDegradedAvailability = SettingDefinition{
		DisplayName:        "Allow Volume Creation with Degraded Availability",
		Description:        "This setting allows user to create and attach a volume that doesn't have all the replicas scheduled at the time of creation.",
		Category:           SettingCategoryScheduling,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "true",
	}

	SettingDefinitionAutoCleanupSystemGeneratedSnapshot = SettingDefinition{
		DisplayName:        "Automatically Cleanup System Generated Snapshot",
		Description:        "This setting enables Longhorn to automatically cleanup the system generated snapshot before and after replica rebuilding.",
		Category:           SettingCategorySnapshot,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "true",
	}

	SettingDefinitionAutoCleanupRecurringJobBackupSnapshot = SettingDefinition{
		DisplayName:        "Automatically Cleanup Recurring Job Backup Snapshot",
		Description:        "This setting enables Longhorn to automatically cleanup the snapshot generated by a recurring backup job.",
		Category:           SettingCategorySnapshot,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "true",
	}

	SettingDefinitionConcurrentAutomaticEngineUpgradePerNodeLimit = SettingDefinition{
		DisplayName: "Concurrent Automatic Engine Upgrade Per Node Limit",
		Description: "This setting controls how Longhorn automatically upgrades volumes' engines after upgrading Longhorn manager. " +
			"The value of this setting specifies the maximum number of engines per node that are allowed to upgrade to the default engine image at the same time. " +
			"If the value is 0, Longhorn will not automatically upgrade volumes' engines to default version. " +
			"This setting applies only to the V1 Data Engine. V2 Data Engine volumes are upgraded per node through the instance manager upgrade.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "0",
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 0,
		},
	}

	SettingDefinitionBackingImageCleanupWaitInterval = SettingDefinition{
		DisplayName:        "Backing Image Cleanup Wait Interval",
		Description:        "In minutes. The interval determines how long Longhorn will wait before cleaning up the backing image file when there is no replica in the disk using it.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "60",
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 0,
		},
	}

	SettingDefinitionBackingImageRecoveryWaitInterval = SettingDefinition{
		DisplayName: "Backing Image Recovery Wait Interval",
		Description: "In seconds. The interval determines how long Longhorn will wait before re-downloading the backing image file when all disk files of this backing image become failed or unknown. \n\n" +
			"WARNING: \n\n" +
			"  - This recovery only works for the backing image of which the creation type is \"download\". \n\n" +
			"  - File state \"unknown\" means the related manager pods on the pod is not running or the node itself is down/disconnected.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "300",
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 0,
		},
	}

	SettingDefinitionGuaranteedInstanceManagerCPU = SettingDefinition{
		DisplayName: "Guaranteed Instance Manager CPU",
		Description: "Percentage of the total allocatable CPU resources on each node to be reserved for each instance manager pod. For example, 10 means 10% of the total CPU on a node will be allocated to each instance manager pod on this node. This will help maintain engine and replica stability during high node workload. \n\n" +
			"In order to prevent unexpected volume instance (engine/replica) crash as well as guarantee a relative acceptable IO performance, you can use the following formula to calculate a value for this setting: \n\n" +
			"`Guaranteed Instance Manager CPU = The estimated max Longhorn volume engine and replica count on a node * 0.1 / The total allocatable CPUs on the node * 100` \n\n" +
			"The result of above calculation doesn't mean that's the maximum CPU resources the Longhorn workloads require. To fully exploit the Longhorn volume I/O performance, you can allocate/guarantee more CPU resources via this setting. \n\n" +
			"If it's hard to estimate the usage now, you can leave it with the default value, which is 12%. Then you can tune it when there is no running workload using Longhorn volumes. \n\n" +
			"WARNING: \n\n" +
			"  - Value 0 means unsetting CPU requests for instance manager pods. \n\n" +
			"  - Considering the possible new instance manager pods in the further system upgrade, this float value ranges from 0 to 50. \n\n" +
			"  - One more set of instance manager pods may need to be deployed when the Longhorn system is upgraded. If current available CPUs of the nodes are not enough for the new instance manager pods, you need to detach the volumes using the oldest instance manager pods so that Longhorn can clean up the old pods automatically and release the CPU resources. And the new pods with the latest instance manager image will be launched then. \n\n" +
			"  - This setting is ignored for an instance manager configured by the System Managed Node Components Resource Requirements setting, or on a node whose deprecated field \"InstanceManagerCPURequest\" is set. \n\n" +
			"  - After this setting is changed, the instance manager pod using this global setting will be automatically restarted without instances running on the instance manager. " +
			"For the V1 Data Engine on nodes running Kubernetes v1.35 or later, the CPU request of a running instance manager pod is resized in place instead, without restarting the pod or interrupting its instances. " +
			"The pod is still restarted when the change sets or removes the CPU request (changing the value from or to 0), or when the resize cannot be performed. \n\n" +
			"  - For the V2 Data Engine, the Storage Performance Development Kit (SPDK) target daemon inside each instance manager pod uses one or more dedicated CPU cores. " +
			"It is necessary that the effective instance manager pod CPU request reserve at least as many CPU cores as configured by the V2 Data Engine CPU Mask based on the node's allocatable CPU capacity. " +
			"For example, reserving 2 CPU cores on a node with 8 allocatable CPUs requires an effective CPU request of at least 25% or 2 CPU cores. " +
			"If the V2 Data Engine Number of CPU Cores setting is specified, Longhorn automatically raises the pod CPU request to at least that many CPU cores. " +
			"Setting a minimum CPU usage is critical to maintaining stability during periods of high node load.",
		Category:           SettingCategoryDangerZone,
		Type:               SettingTypeFloat,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: true,
		NodeSpecific:       true,
		Default:            fmt.Sprintf("{%q:\"12\",%q:\"12\"}", longhorn.DataEngineTypeV1, longhorn.DataEngineTypeV2),
		ValueFloatRange: map[string]float64{
			ValueFloatRangeMinimum: 0,
			ValueFloatRangeMaximum: 50,
		},
	}

	SettingDefinitionKubernetesClusterAutoscalerEnabled = SettingDefinition{
		DisplayName: "Kubernetes Cluster Autoscaler Enabled (Experimental)",
		Description: "Setting that notifies Longhorn that the cluster is using the Kubernetes Cluster Autoscaler. \n\n" +
			"Longhorn prevents data loss by only allowing the Cluster Autoscaler to scale down a node that met all conditions: \n\n" +
			"  - No volume attached to the node \n\n" +
			"  - Is not the last node containing the replica of any volume. \n\n" +
			"  - Is not running backing image components pod. \n\n" +
			"  - Is not running share manager components pod. \n\n",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "false",
	}

	SettingDefinitionOrphanResourceAutoDeletion = SettingDefinition{
		DisplayName: "Orphan Resource Auto-Deletion",
		Description: "This setting allows Longhorn to automatically delete orphan resources and their corresponding orphaned resources. \n\n" +
			"Orphan resources located on nodes that are in down or unknown state will not be cleaned up automatically. \n\n" +
			"List the enabled resource types in a semicolon-separated list. \n\n" +
			"Available items are: \n\n" +
			"- **replica-data**: replica data store \n\n" +
			"- **instance**: engine and replica runtime instance \n\n",
		Category:           SettingCategoryOrphan,
		Type:               SettingTypeString,
		Required:           false,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "",
	}

	SettingDefinitionOrphanResourceAutoDeletionGracePeriod = SettingDefinition{
		DisplayName: "Orphan Resource Auto-Deletion Grace Period",
		Description: "Specifies the wait time, in seconds, before Longhorn automatically deletes an orphaned Custom Resource (CR) and its associated resources. \n\n" +
			"**Note:** If a user manually deletes an orphaned CR, the deletion occurs immediately and does not respect this grace period. \n\n",
		Category:           SettingCategoryOrphan,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "300",
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 0,
		},
	}

	SettingDefinitionStorageNetwork = SettingDefinition{
		DisplayName: "Storage Network",
		Description: "Longhorn uses the storage network for in-cluster data traffic. Leave this blank to use the Kubernetes cluster network. \n\n" +
			"To segregate the storage network, input the pre-existing NetworkAttachmentDefinition in **<namespace>/<name>** format. \n\n" +
			"This setting applies only to Longhorn's data-plan traffic. For RWX (Read-Write-Many) volume endpoint traffic, use the 'Endpoint Network for RWX Volume' setting.\n\n" +
			"WARNING: \n\n" +
			"  - The cluster must have pre-existing Multus installed, and NetworkAttachmentDefinition IPs are reachable between nodes. \n\n" +
			"  - When applying the setting, Longhorn will try to restart all instance-manager, and backing-image-manager pods if all volumes are detached and eventually restart the instance manager pod without instances running on the instance manager. \n\n",
		Category:           SettingCategoryDangerZone,
		Type:               SettingTypeString,
		Required:           false,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            CniNetworkNone,
	}

	SettingDefinitionEndpointNetworkForRWXVolume = SettingDefinition{
		DisplayName: "Endpoint Network for RWX Volume",
		Description: "Specifies a dedicated network for mounting RWX (ReadWriteMany) volumes. Leave this blank to use the default Kubernetes cluster network. \n\n" +
			"To segregate the endpoint network for RWX volume, input the pre-existing NetworkAttachmentDefinition in **<namespace>/<name>** format. \n\n" +
			"WARNING: \n\n" +
			"  - The cluster must have pre-existing Multus installed, and NetworkAttachmentDefinition IPs are reachable between nodes. \n\n" +
			"  - This setting should change after all Longhorn RWX volumes are detached because some Longhorn component pods will be recreated to apply the setting. \n\n" +
			"  - When this setting is defined, RWX volumes are mounted using the specified network inside the CSI plugin pod's containernetwork namespace. As a result, restarting the CSI plugin pod when there are attached RWX volumes may lead to its data path become unresponsive. When this occurs, you must restart the workload pod to re-establish the mount connection. Alternatively, you can enable the 'Automatically Delete Workload Pod when The Volume Is Detached Unexpectedly' setting to allow Longhorn to automatically delete the workload pod.\n\n",
		Category:           SettingCategoryDangerZone,
		Type:               SettingTypeString,
		Required:           false,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            CniNetworkNone,
	}

	SettingDefinitionRecurringSuccessfulJobsHistoryLimit = SettingDefinition{
		DisplayName: "Cronjob Successful Jobs History Limit",
		Description: "This setting specifies how many successful backup or snapshot job histories should be retained. \n\n" +
			"History will not be retained if the value is 0.",
		Category:           SettingCategoryBackup,
		Type:               SettingTypeInt,
		Required:           false,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "1",
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 0,
		},
	}

	SettingDefinitionRecurringFailedJobsHistoryLimit = SettingDefinition{
		DisplayName: "Cronjob Failed Jobs History Limit",
		Description: "This setting specifies how many failed backup or snapshot job histories should be retained.\n\n" +
			"History will not be retained if the value is 0.",
		Category:           SettingCategoryBackup,
		Type:               SettingTypeInt,
		Required:           false,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "1",
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 0,
		},
	}

	SettingDefinitionRecurringJobMaxRetention = SettingDefinition{
		DisplayName:        "Maximum Retention Number for Recurring Job",
		Description:        "This setting specifies how many snapshots or backups should be retained.",
		Category:           SettingCategoryBackup,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "100",
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 1,
			ValueIntRangeMaximum: MaxSnapshotNum,
		},
	}

	SettingDefinitionSupportBundleFailedHistoryLimit = SettingDefinition{
		DisplayName: "SupportBundle Failed History Limit",
		Description: "This setting specifies how many failed support bundles can exist in the cluster.\n\n" +
			"The retained failed support bundle is for analysis purposes and needs to clean up manually.\n\n" +
			"Set this value to **0** to have Longhorn automatically purge all failed support bundles.\n\n",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeInt,
		Required:           false,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "1",
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 0,
		},
	}

	SettingDefinitionSupportBundleNodeCollectionTimeout = SettingDefinition{
		DisplayName: "Timeout for Support Bundle Node Collection",
		Description: "In minutes. The timeout for collecting node bundles for support bundle generation. The default value is 30.\n\n" +
			"When the timeout is reached, the support bundle generation will proceed without requiring the collection of node bundles. \n\n",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "30",
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 0,
		},
	}

	SettingDefinitionDeletingConfirmationFlag = SettingDefinition{
		DisplayName: "Deleting Confirmation Flag",
		Description: "This flag is designed to prevent Longhorn from being accidentally uninstalled which will lead to data lost. \n\n" +
			"Set this flag to **true** to allow Longhorn uninstallation. " +
			"If this flag **false**, Longhorn uninstallation job will fail.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "false",
	}

	SettingDefinitionEngineReplicaTimeout = SettingDefinition{
		DisplayName: "Engine Replica Timeout",
		Description: "The time in seconds will wait for a response from a replica before marking it as failed. Values between 8 and 30 are allowed. The engine replica timeout is only in effect while there are I/O requests outstanding.\n\n" +
			"This setting only applies to additional replicas. A V1 engine marks the last active replica as failed only after twice the configured number of seconds (timeout value x 2) have passed. This behavior is intended to balance volume responsiveness with volume availability.\n\n" +
			"- The engine can quickly (after the configured timeout) ignore individual replicas that become unresponsive in favor of other available ones. This ensures future I/O will not be held up. \n\n" +
			"- The engine waits on the last replica (until twice the configured timeout) to prevent unnecessarily crashing as a result of having no available backends. \n\n",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: true,
		Default:            fmt.Sprintf("{%q:\"8\",%q:\"8\"}", longhorn.DataEngineTypeV1, longhorn.DataEngineTypeV2),
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 8,
			ValueIntRangeMaximum: 30,
		},
	}

	SettingDefinitionSnapshotDataIntegrity = SettingDefinition{
		DisplayName: "Snapshot Data Integrity",
		Description: "This setting allows users to enable or disable snapshot hashing and data integrity checking. \n\n" +
			"Available options are: \n\n" +
			"- **disabled**: Disable snapshot disk file hashing and data integrity checking. \n\n" +
			"- **enabled**: Enables periodic snapshot disk file hashing and data integrity checking. To detect the filesystem-unaware corruption caused by bit rot or other issues in snapshot disk files, Longhorn system periodically hashes files and finds corrupted ones. Hence, the system performance will be impacted during the periodical checking. \n\n" +
			"- **fast-check**: Enable snapshot disk file hashing and fast data integrity checking. Longhorn system only hashes snapshot disk files if their are not hashed or the modification time are changed. In this mode, filesystem-unaware corruption cannot be detected, but the impact on system performance can be minimized.",
		Category:           SettingCategorySnapshot,
		Type:               SettingTypeString,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: true,
		Default: fmt.Sprintf("{%q:%q,%q:%q}", longhorn.DataEngineTypeV1, string(longhorn.SnapshotDataIntegrityFastCheck),
			longhorn.DataEngineTypeV2, string(longhorn.SnapshotDataIntegrityFastCheck)),
		Choices: []any{
			string(longhorn.SnapshotDataIntegrityDisabled),
			string(longhorn.SnapshotDataIntegrityEnabled),
			string(longhorn.SnapshotDataIntegrityFastCheck),
		},
	}

	SettingDefinitionSnapshotDataIntegrityImmediateCheckAfterSnapshotCreation = SettingDefinition{
		DisplayName:        "Immediate Snapshot Data Integrity Check After Creating a Snapshot",
		Description:        "Hashing snapshot disk files impacts the performance of the system. The immediate snapshot hashing and checking can be disabled to minimize the impact after creating a snapshot.",
		Category:           SettingCategorySnapshot,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: true,
		Default:            fmt.Sprintf("{%q:\"false\",%q:\"false\"}", longhorn.DataEngineTypeV1, longhorn.DataEngineTypeV2),
	}

	SettingDefinitionSnapshotDataIntegrityCronJob = SettingDefinition{
		DisplayName: "Snapshot Data Integrity Check CronJob",
		Description: "Unix-cron string format. The setting specifies when Longhorn checks the data integrity of snapshot disk files. \n\n" +
			"Warning: Hashing snapshot disk files impacts the performance of the system. It is recommended to run data integrity checks during off-peak times and to reduce the frequency of checks.",
		Category:           SettingCategorySnapshot,
		Type:               SettingTypeString,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: true,
		Default:            fmt.Sprintf("{%q:%q,%q:%q}", longhorn.DataEngineTypeV1, string("0 0 */7 * *"), longhorn.DataEngineTypeV2, string("0 0 */7 * *")),
	}

	SettingDefinitionSnapshotMaxCount = SettingDefinition{
		DisplayName:        "Snapshot Maximum Count",
		Description:        "Maximum snapshot count for a volume. The value should be between 2 to 250",
		Category:           SettingCategorySnapshot,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            strconv.Itoa(MaxSnapshotNum),
	}

	SettingDefinitionSnapshotCountWarningThreshold = SettingDefinition{
		DisplayName: "Snapshot Count Warning Threshold",
		Description: "Warning threshold for the TooManySnapshots volume condition. " +
			"The condition is triggered when the snapshot count exceeds the smaller of this value and snapshot-max-count." +
			"Valid range: 2–250.",
		Category:           SettingCategorySnapshot,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "100",
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 2,
			ValueIntRangeMaximum: MaxSnapshotNum,
		},
	}

	SettingDefinitionRemoveSnapshotsDuringFilesystemTrim = SettingDefinition{
		DisplayName: "Remove Snapshots During Filesystem Trim",
		Description: "This setting allows Longhorn filesystem trim feature to automatically mark the latest snapshot and its ancestors as removed and stops at the snapshot containing multiple children.\n\n" +
			"Since Longhorn filesystem trim feature can be applied to the volume head and the followed continuous removed or system snapshots only, trying to trim a removed file from a valid snapshot will do nothing but the filesystem will discard this kind of in-memory trimmable file info. " +
			"Later on if you mark the snapshot as removed and want to retry the trim, you may need to unmount and remount the filesystem so that the filesystem can recollect the trimmable file info.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "false",
	}

	SettingDefinitionFastReplicaRebuildEnabled = SettingDefinition{
		DisplayName:        "Fast Replica Rebuild Enabled",
		Description:        "This setting enables the fast replica rebuilding feature. It relies on the checksums of snapshot disk files, so setting the snapshot-data-integrity to **enable** or **fast-check** is a prerequisite.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: true,
		Default:            fmt.Sprintf("{%q:\"true\",%q:\"true\"}", longhorn.DataEngineTypeV1, longhorn.DataEngineTypeV2),
	}

	SettingDefinitionReplicaFileSyncHTTPClientTimeout = SettingDefinition{
		DisplayName:        "Timeout of HTTP Client to Replica File Sync Server",
		Description:        "In seconds. The setting specifies the HTTP client timeout to the file sync server.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "30",
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 5,
			ValueIntRangeMaximum: 120,
		},
	}

	SettingDefinitionLongGRPCTimeOut = SettingDefinition{
		DisplayName:        "Long gRPC Timeout",
		Description:        "Number of seconds that Longhorn allows for the completion of replica rebuilding and snapshot cloning operations.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "86400",
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 1,
			ValueIntRangeMaximum: 604800,
		},
	}

	SettingDefinitionBackupCompressionMethod = SettingDefinition{
		DisplayName: "Backup Compression Method",
		Description: "This setting allows users to specify backup compression method.\n\n" +
			"Available options are: \n\n" +
			"- **none**: Disable the compression method. Suitable for multimedia data such as encoded images and videos. \n\n" +
			"- **lz4**: Fast compression method. Suitable for flat files. \n\n" +
			"- **gzip**: A bit of higher compression ratio but relatively slow.",
		Category:           SettingCategoryBackup,
		Type:               SettingTypeString,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            string(longhorn.BackupCompressionMethodLz4),
		Choices: []any{
			string(longhorn.BackupCompressionMethodNone),
			string(longhorn.BackupCompressionMethodLz4),
			string(longhorn.BackupCompressionMethodGzip),
		},
	}

	SettingDefinitionBackupConcurrentLimit = SettingDefinition{
		DisplayName:        "Backup Concurrent Limit Per Backup",
		Description:        "This setting controls how many worker threads per backup concurrently.",
		Category:           SettingCategoryBackup,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "2",
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 1,
		},
	}

	SettingDefinitionRestoreConcurrentLimit = SettingDefinition{
		DisplayName:        "Restore Concurrent Limit Per Backup",
		Description:        "This setting controls how many worker threads per restore concurrently.",
		Category:           SettingCategoryBackup,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "2",
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 1,
		},
	}

	SettingDefinitionDefaultBackupBlockSize = SettingDefinition{
		DisplayName:        "Default Backup Block Size",
		Description:        "Specifies the default backup block size, in MiB, used when creating a new volume. Supported values are 2 or 16.",
		Category:           SettingCategoryBackup,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Choices:            []any{int64(2), int64(16)},
		Default:            "2",
	}

	SettingDefinitionEngineImagePodLivenessProbePeriod = SettingDefinition{
		DisplayName: "Engine Image Pod Liveness Probe Period",
		Description: "In seconds. The setting specifies the interval between liveness probes for engine image pods. The default value is 5 seconds.\n\n" +
			"WARNING: \n\n" +
			"  - Applying this setting causes Longhorn to update existing engine image DaemonSets immediately.\n\n",
		Category:           SettingCategoryDangerZone,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "5",
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 1,
			ValueIntRangeMaximum: 60,
		},
	}

	SettingDefinitionEngineImagePodLivenessProbeTimeout = SettingDefinition{
		DisplayName: "Engine Image Pod Liveness Probe Timeout",
		Description: "In seconds. The setting specifies the timeout for the engine image pod liveness probe. The default value is 4 seconds.\n\n" +
			"WARNING: \n\n" +
			"  - Applying this setting causes Longhorn to update existing engine image DaemonSets immediately.\n\n",
		Category:           SettingCategoryDangerZone,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "4",
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 1,
			ValueIntRangeMaximum: 60,
		},
	}

	SettingDefinitionEngineImagePodLivenessProbeFailureThreshold = SettingDefinition{
		DisplayName: "Engine Image Pod Liveness Probe Failure Threshold",
		Description: "The setting specifies the number of consecutive failed liveness probes before an engine image pod is restarted. The default value is 3.\n\n" +
			"WARNING: \n\n" +
			"  - Applying this setting causes Longhorn to update existing engine image DaemonSets immediately.\n\n",
		Category:           SettingCategoryDangerZone,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "3",
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 1,
			ValueIntRangeMaximum: 60,
		},
	}

	SettingDefinitionInstanceManagerPodLivenessProbeTimeout = SettingDefinition{
		DisplayName: "Instance Manager Pod Liveness Probe Timeout",
		Description: "In seconds. The setting specifies the timeout for the instance manager pod liveness probe. The default value is 10 seconds.\n\n" +
			"WARNING: \n\n" +
			"  - When applying the setting, Longhorn will try to restart all instance-manager pods if all volumes are detached and eventually restart the instance manager pod without instances running on the instance manager. \n\n",
		Category:           SettingCategoryDangerZone,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "10",
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 1,
			ValueIntRangeMaximum: 60,
		},
	}

	SettingDefinitionAllowInstanceManagerAutomaticUpgrade = SettingDefinition{
		DisplayName: "Allow Instance Manager Automatic Upgrade",
		Description: "This setting allows Longhorn to automatically upgrade instance managers after Longhorn manager is upgraded. " +
			"During the live upgrade, Longhorn may temporarily relocate engines, detach replicas from engines, and trigger replica rebuilding. " +
			"When disabled, Longhorn does not automatically upgrade instance managers, and existing instance managers remain on the current image. " +
			"If this setting is disabled while an automatic instance manager upgrade is in progress, Longhorn allows the current node upgrade to finish but does not start upgrades on additional nodes. " +
			"This setting currently only supports the V2 Data Engine.",
		Category:           SettingCategoryUpgrade,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: true,
		Default:            fmt.Sprintf("{%q:\"false\"}", longhorn.DataEngineTypeV2),
	}

	SettingDefinitionInstanceManagerUpgradeStartTime = SettingDefinition{
		DisplayName: "Instance Manager Upgrade Start Time",
		Description: "Specifies when the rolling upgrade of instance managers should begin, in RFC3339 format. " +
			"This setting allows the upgrade to be scheduled at a preferred time. If empty, the upgrade starts immediately. " +
			"Updates to this setting are rejected while an upgrade is in progress. " +
			"This setting currently only applies to the V2 Data Engine.\n\n" +
			"Example: 2026-04-20T15:00:00Z",
		Category:           SettingCategoryUpgrade,
		Type:               SettingTypeString,
		Required:           false,
		ReadOnly:           false,
		DataEngineSpecific: true,
		Default:            fmt.Sprintf(`{%q:""}`, longhorn.DataEngineTypeV2),
	}

	SettingDefinitionInstanceManagerUpgradeTimeout = SettingDefinition{
		DisplayName: "Instance Manager Upgrade Timeout",
		Description: "In minutes. The instance manager is upgraded one node at a time, so an unexpected issue on one node could block upgrades on the remaining nodes. " +
			"This timeout specifies how long a single-node upgrade can remain in the upgrade phases before it is aborted, allowing the upgrade process to continue with other nodes. " +
			"It applies while the upgrade is pending, relocating engines, waiting for the source instance manager, or restoring engines, but does not apply while waiting for post-restore volume health. " +
			"The default value is 60 minutes. " +
			"This setting currently only applies to the V2 Data Engine.\n\n" +
			"Important: Changes to this setting take effect immediately and apply to all in-flight upgrade operations. " +
			"Increasing the timeout gives struggling upgrades more time to complete; decreasing it may cause currently running upgrades to abort if they exceed the new timeout.\n\n",
		Category:           SettingCategoryUpgrade,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: true,
		Default:            fmt.Sprintf(`{%q:"60"}`, longhorn.DataEngineTypeV2),
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 1,
		},
	}

	SettingDefinitionLogLevel = SettingDefinition{
		DisplayName:        "Log Level",
		Description:        "The log level Panic, Fatal, Error, Warn, Info, Debug, Trace used in longhorn manager. By default Info.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeString,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "Info",
		Choices:            []any{"Panic", "Fatal", "Error", "Warn", "Info", "Debug", "Trace"},
	}

	SettingDefinitionV1DataEngine = SettingDefinition{
		DisplayName: "V1 Data Engine",
		Description: "Setting that allows you to enable the V1 Data Engine. \n\n" +
			"  - DO NOT CHANGE THIS SETTING WITH ATTACHED VOLUMES. Longhorn will block this setting update when there are attached v1 volumes. \n\n",
		Category:           SettingCategoryDangerZone,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "true",
	}

	SettingDefinitionV2DataEngine = SettingDefinition{
		DisplayName: "V2 Data Engine",
		Description: "This setting allows users to activate V2 Data Engine which is based on SPDK.\n\n" +
			"  - DO NOT CHANGE THIS SETTING WITH ATTACHED VOLUMES. Longhorn will block this setting update when there are attached V2 volumes. \n\n" +
			"  - When the V2 Data Engine is enabled, each instance-manager pod utilizes 1 CPU core. This high CPU usage is attributed to the Storage Performance Development Kit (SPDK) target daemon running within each instance-manager pod. The the SPDK target daemon is responsible for handling input/output (IO) operations and requires intensive polling. As a result, it consumes 100% of a dedicated CPU core to efficiently manage and process the IO requests, ensuring optimal performance and responsiveness for storage operations. \n\n",
		Category:           SettingCategoryDangerZone,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "false",
	}

	SettingDefinitionDataEngineHugepageEnabled = SettingDefinition{
		DisplayName:        "Data Engine Hugepage Enabled",
		Description:        "Applies only to the V2 Data Engine. Enables hugepages for the Storage Performance Development Kit (SPDK) target daemon. If disabled, legacy memory is used. Allocation size is set via the Data Engine Memory Size setting.",
		Category:           SettingCategoryDangerZone,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: true,
		NodeSpecific:       true,
		Default:            fmt.Sprintf("{%q:\"true\"}", longhorn.DataEngineTypeV2),
	}

	SettingDefinitionDataEngineMemorySize = SettingDefinition{
		DisplayName:        "Data Engine Memory Size",
		Description:        "Applies only to the V2 Data Engine. Specifies the memory size, in MiB, allocated to the Storage Performance Development Kit (SPDK) target daemon. When hugepage is enabled, this defines the hugepage size; when legacy memory is used, hugepage is disabled.",
		Category:           SettingCategoryDangerZone,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: true,
		NodeSpecific:       true,
		Default:            fmt.Sprintf("{%q:\"2048\"}", longhorn.DataEngineTypeV2),
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 0,
		},
	}

	SettingDefinitionDataEngineIobufLargePoolSize = SettingDefinition{
		DisplayName: "Data Engine iobuf Large Pool Size",
		Description: "DEPRECATED: use the Data Engine SPDK Startup Options setting (iobuf_set_options) instead; this setting still fills the parameter when that setting does not set it. Applies only to the V2 Data Engine. Sets the SPDK iobuf large buffer pool size (`large_pool_count`) on the Instance Manager's SPDK target. The Instance Manager passes the value to spdk_tgt at startup through a generated JSON configuration file (`--json`); the iobuf pool can only be sized at startup, not changed at runtime. \n\n" +
			"  - `6144` (default): allocates 792 MiB (`6144 x 132 KiB`) from the default `2048` MiB `Data Engine Memory Size` budget, relieving NVMe-oF TCP large-buffer exhaustion (`large_pool` `retry` / `NEED_BUFFER` stalls) on 1-NUMA and 2-NUMA nodes under heavy workloads (> 8 KiB I/O) and concurrent replica rebuilds. \n\n" +
			"  - `1024` (minimum): SPDK's built-in default `large_pool_count` (132 MiB). \n\n" +
			"  - Each large buffer consumes 132 KiB (`1024` -> 132 MiB, `4096` -> 528 MiB, `6144` -> 792 MiB, `16384` -> ~2 GiB) from `Data Engine Memory Size`. Because SPDK allocates `large_pool` as one contiguous block within a single NUMA node while Linux divides system-wide huge pages evenly across NUMA nodes, hosts with 4 or more NUMA nodes (for example, `2048` MiB split into `512` MiB per NUMA node) or a reduced `Data Engine Memory Size` must either increase `Data Engine Memory Size` and host huge pages or lower this setting toward `1024` so `spdk_tgt` can start. \n\n" +
			"  - Changing this setting recreates Instance Manager pods that have no running instances, so the new pool size takes effect.",
		Category:           SettingCategoryDangerZone,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: true,
		Default:            fmt.Sprintf("{%q:\"%v\"}", longhorn.DataEngineTypeV2, DefaultIobufLargePoolSize),
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: BuiltinIobufLargePoolSize,
		},
	}

	SettingDefinitionDataEngineIobufSmallPoolSize = SettingDefinition{
		DisplayName: "Data Engine iobuf Small Pool Size",
		Description: "DEPRECATED: use the Data Engine SPDK Startup Options setting (iobuf_set_options) instead; this setting still fills the parameter when that setting does not set it. Applies only to the V2 Data Engine. Sets the SPDK iobuf small buffer pool size (`small_pool_count`) on the Instance Manager's SPDK target. The Instance Manager passes the value to spdk_tgt at startup through a generated JSON configuration file (`--json`); the iobuf pool can only be sized at startup, not changed at runtime. \n\n" +
			"  - `8192` (default): SPDK's built-in default `small_pool_count`; behavior is unchanged. \n\n" +
			"  - A larger value relieves NVMe-oF TCP small-buffer exhaustion (the `small_pool` `retry` / `NEED_BUFFER` stalls) under workloads whose I/O size fits within the iobuf small buffer size (8 KiB), e.g. 4 KiB random reads at high queue depth across many volumes. Values not greater than 8192 keep the SPDK default. \n\n" +
			"  - Larger values consume more hugepage memory: each small buffer is 8 KiB, so the small pool uses `small_pool_count x 8 KiB` (8192 -> 64 MiB, 16384 -> 128 MiB, 65536 -> 512 MiB). This comes out of the SPDK target's fixed `Data Engine Memory Size` budget, so raise that setting accordingly or fewer volumes will fit per node. \n\n" +
			"  - Changing this setting recreates Instance Manager pods that have no running instances, so the new pool size takes effect.",
		Category:           SettingCategoryDangerZone,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: true,
		Default:            fmt.Sprintf("{%q:\"%v\"}", longhorn.DataEngineTypeV2, DefaultIobufSmallPoolSize),
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: BuiltinIobufSmallPoolSize,
		},
	}

	SettingDefinitionDataEngineSPDKStartupOptions = SettingDefinition{
		DisplayName: "Data Engine SPDK Startup Options",
		Description: "Applies only to the V2 Data Engine. Options of the SPDK target daemon in each V2 Instance Manager pod that can only be set " +
			"before spdk_tgt starts, as a JSON object keyed by SPDK RPC method with the method parameters as values, for example iobuf_set_options " +
			"or bdev_set_options (see https://spdk.io/doc/jsonrpc.html). Longhorn renders the object into the --json startup configuration of spdk_tgt " +
			"without checking the methods or parameters: an option SPDK rejects makes spdk_tgt exit at startup and the Instance Manager pod restart " +
			"until the setting is fixed. \n\n" +
			"This setting is node specific: a node group override (selected by the node label node.longhorn.io/setting-group) is applied as a JSON merge patch. " +
			"Changing the effective options of a node recreates its V2 Instance Manager pod once no instance runs in it. " +
			"It supersedes the deprecated Data Engine iobuf Large/Small Pool Size settings, which still fill large_pool_count and small_pool_count when not set here. \n\n" +
			"Example:\n\n" +
			"```json\n" +
			"{\"iobuf_set_options\": {\"small_pool_count\": 16384, \"large_pool_count\": 2048}, \"bdev_set_options\": {\"bdev_io_pool_size\": 65536}}\n" +
			"```",
		Category:           SettingCategoryDangerZone,
		Type:               SettingTypeString,
		Required:           false,
		ReadOnly:           false,
		DataEngineSpecific: false,
		NodeSpecific:       true,
		Default:            "",
	}

	SettingDefinitionDataEngineCPUMask = SettingDefinition{
		DisplayName: "Data Engine CPU Mask",
		Description: "Applies only to the V2 Data Engine. If the Data Engine CPU Core Number setting is specified, this setting is ignored. " +
			"It specifies the CPU cores used by the Storage Performance Development Kit (SPDK) target daemon, which runs in each Instance Manager pod. \n\n" +
			"It is necessary that the effective V2 Instance Manager pod CPU request reserves at least the same number of CPU cores configured here, based on the node's allocatable CPU capacity. " +
			"If the InstanceManagerCPURequest field is set on the node, it overrides the global Guaranteed Instance Manager CPU setting. " +
			"If the effective CPU request is lower than the assigned CPU cores, the V2 Instance Manager may experience CPU contention and become unstable under heavy workloads. \n\n" +
			"A minimum of 2 CPU cores is recommended. SPDK uses a busy-polling reactor model. The first (lowest-numbered) core of the mask runs only the admin (main) reactor, which handles management RPCs, " +
			"and the other cores run the I/O pollers (the NVMe-oF target poll groups and the ublk target). " +
			"With only a single core, the admin reactor and the I/O pollers share that core, so heavy I/O workloads can delay RPC processing, causing increased latency, timeout events, and operational instability. " +
			"Assigning 2 or more cores allows I/O and management tasks to run on separate cores, improving responsiveness and storage stability. \n\n" +
			"Accepts either hexadecimal CPU masks (for example, 0x3 or 0xff) or CPU list format (for example, 0-1,2,5). " +
			"CPU lists are automatically converted to hexadecimal masks. The default value is 0x3.",
		Category:           SettingCategoryDangerZone,
		Type:               SettingTypeString,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: true,
		NodeSpecific:       true,
		Default:            fmt.Sprintf("{%q:\"0x3\"}", longhorn.DataEngineTypeV2),
	}

	SettingDefinitionDataEngineNumberOfCPUCores = SettingDefinition{
		DisplayName: "Data Engine Number of CPU Cores",
		Description: "Applies only to the V2 Data Engine. It can be applied only when the kubelet CPU policy is set to static. It has higher priority than the Data Engine CPU Mask setting. Therefore, when specified, the CPU Mask setting will be ignored. " +
			"Specifies the number of CPU cores allocated to the Storage Performance Development Kit (SPDK) target daemon. The daemon is deployed in each Instance Manager pod. When this setting is specified, Longhorn automatically raises the V2 instance manager pod CPU request to at least the configured number of CPU cores. If the field `InstanceManagerCPURequest` on the node or the Guaranteed Instance Manager CPU setting already results in a higher CPU request, the higher value is used. A minimum of 2 CPU cores is recommended. SPDK uses a busy-polling reactor model. The first (lowest-numbered) assigned core runs only the admin (main) reactor, which handles management RPCs, and the other cores run the I/O pollers (the NVMe-oF target poll groups and the ublk target). When only a single core is assigned, the admin reactor and the I/O pollers share that core, so heavy I/O workloads can delay or starve RPC processing, resulting in increased latency, timeout events, and operational instability. Assigning 2 or more cores allows I/O and management tasks to run on separate cores, improving responsiveness and operational stability.",
		Category:           SettingCategoryDangerZone,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: true,
		NodeSpecific:       true,
		Default:            fmt.Sprintf("{%q:\"0\"}", longhorn.DataEngineTypeV2),
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 0,
		},
	}

	SettingDefinitionDataEngineInterruptModeEnabled = SettingDefinition{
		DisplayName: "Enable Interrupt Mode for Data Engine",
		Description: "Specifies whether the Storage Performance Development Kit (SPDK) target daemon should run in interrupt mode. " +
			"This setting is applicable only when the V2 Data Engine is enabled. \n\n" +
			"  - DO NOT CHANGE THIS SETTING WITH ATTACHED VOLUMES. Longhorn will block this setting update when there are attached V2 volumes. \n\n" +
			"  - `true`: Enables interrupt mode, which may reduce CPU usage. \n\n" +
			"  - `false`: Uses polling mode for maximum performance. \n\n" +
			"  - When interrupt mode is enabled, **Enable Host CPU Isolation for Data Engine** is always disabled, because the SPDK reactors no longer busy-poll and do not need to be protected from host interrupt handling, deferred kernel work, or network softirq processing. " +
			"This applies regardless of the **Enable Host CPU Isolation for Data Engine** value and of any per-Instance-Manager override. \n\n",
		Category:           SettingCategoryDangerZone,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: true,
		Default:            fmt.Sprintf("{%q:\"false\"}", longhorn.DataEngineTypeV2),
	}

	SettingDefinitionDataEngineCPUIsolationEnabled = SettingDefinition{
		DisplayName: "Enable Host CPU Isolation for Data Engine",
		Description: "Applies only to the V2 Data Engine. Steers host hardware IRQs, unbound kernel workqueue workers, *and* network Receive Packet Steering (RPS) away from the CPUs used by the Storage Performance Development Kit (SPDK) target daemon, " +
			"so that interrupt handling, deferred kernel work, and network softirq processing do not preempt SPDK polling reactors. \n\n" +
			"  - This setting only takes effect in polling mode. When **Enable Interrupt Mode for Data Engine** is enabled, CPU isolation is always disabled, regardless of this setting and of any per-Instance-Manager override. \n\n" +
			"  - In polling mode, CPU isolation is enabled whenever this setting is `true`. \n\n" +
			"  - When applying the setting, Longhorn will try to restart all V2 instance-manager pods if all volumes are detached and eventually restart the instance manager pod without instances running on the instance manager. \n\n" +
			"  - In polling mode, this value can be overridden per Instance Manager via `Spec.DataEngineSpec.V2.CPUIsolationEnabled` " +
			"(set to `\"true\"` or `\"false\"` on a specific instance manager to force the value on that node; leave empty to inherit this setting). \n\n",
		Category:           SettingCategoryDangerZone,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: true,
		Default:            fmt.Sprintf("{%q:\"true\"}", longhorn.DataEngineTypeV2),
	}

	SettingDefinitionDataEngineDedicatedMainCoreEnabled = SettingDefinition{
		DisplayName: "Enable Dedicated Main Core for Data Engine",
		Description: "Applies only to the V2 Data Engine. Specifies whether the first (lowest-numbered) core of the Storage Performance Development Kit (SPDK) target daemon's CPU cores is dedicated to the admin (main) reactor, which handles management RPCs. \n\n" +
			"  - `true` (default): The admin reactor runs alone on the first core, and the I/O pollers (the NVMe-oF target poll groups and the ublk target) run on the other cores. \n\n" +
			"  - `false`: The I/O pollers run on every assigned core, and the admin reactor shares the first core with them. In polling mode, every assigned core spins at 100% regardless of load, so dedicating a core reserves a full CPU core that serves no I/O. Disabling this setting keeps that core available for I/O (for example, when 2 cores are assigned). \n\n" +
			"  - With a single assigned core, the admin reactor always shares the core, regardless of this setting. \n\n" +
			"  - Changing this setting recreates Instance Manager pods that have no running instances so the change can take effect.",
		Category:           SettingCategoryDangerZone,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: true,
		Default:            fmt.Sprintf("{%q:\"true\"}", longhorn.DataEngineTypeV2),
	}

	SettingDefinitionReplicaDiskSoftAntiAffinity = SettingDefinition{
		DisplayName:        "Replica Disk Level Soft Anti-Affinity",
		Description:        "Allow scheduling on disks with existing healthy replicas of the same volume",
		Category:           SettingCategoryScheduling,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "true",
	}

	SettingDefinitionAllowEmptyNodeSelectorVolume = SettingDefinition{
		DisplayName:        "Allow Scheduling Empty Node Selector Volumes To Any Node",
		Description:        "Allow replica of the volume without node selector to be scheduled on node with tags, default true",
		Category:           SettingCategoryScheduling,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "true",
	}

	SettingDefinitionAllowEmptyDiskSelectorVolume = SettingDefinition{
		DisplayName:        "Allow Scheduling Empty Disk Selector Volumes To Any Disk",
		Description:        "Allow replica of the volume without disk selector to be scheduled on disk with tags, default true",
		Category:           SettingCategoryScheduling,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "true",
	}

	SettingDefinitionDisableSnapshotPurge = SettingDefinition{
		DisplayName:        "Disable Snapshot Purge",
		Description:        "Temporarily prevent all attempts to purge volume snapshots",
		Category:           SettingCategoryDangerZone,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "false",
	}

	SettingDefinitionDataEngineLogLevel = SettingDefinition{
		DisplayName:        "Data Engine Log Level",
		Description:        "Applies only to the V2 Data Engine. Specifies the log level for the Storage Performance Development Kit (SPDK) target daemon. Supported values are: Error, Warning, Notice, Info, and Debug. The default is Notice.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeString,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: true,
		Choices:            []any{"Error", "Warning", "Notice", "Info", "Debug"},
		Default:            fmt.Sprintf("{%q:\"Notice\"}", longhorn.DataEngineTypeV2),
	}

	SettingDefinitionDataEngineLogFlags = SettingDefinition{
		DisplayName:        "Data Engine Log Flags",
		Description:        "Applies only to the V2 Data Engine. Specifies the log flags for the Storage Performance Development Kit (SPDK) target daemon.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeString,
		Required:           false,
		ReadOnly:           false,
		DataEngineSpecific: true,
		Default:            fmt.Sprintf("{%q:\"\"}", longhorn.DataEngineTypeV2),
	}

	SettingDefinitionReplicaRebuildingBandwidthLimit = SettingDefinition{
		DisplayName: "Replica Rebuilding Bandwidth Limit",
		Description: "Applies only to the V2 Data Engine. Specifies the default write bandwidth limit, in megabytes per second (MB/s), for volume replica rebuilding." +
			"If this value is set to 0, there will be no write bandwidth limitation. " +
			"Individual volumes can override this setting by specifying their own rebuilding bandwidth limit.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeInt,
		Required:           false,
		ReadOnly:           false,
		DataEngineSpecific: true,
		Default:            fmt.Sprintf("{%q:\"0\"}", longhorn.DataEngineTypeV2),
	}

	SettingDefinitionDefaultNvmeTcpNrIoQueues = SettingDefinition{
		DisplayName:        "Default NVMe-TCP Number Of IO Queues",
		Description:        "The default number of I/O queues the kernel initiator creates when connecting a volume frontend over NVMe-TCP. This caps the per-volume in-flight commands to the number of I/O queues multiplied by the negotiated queue size (128). This setting applies to volumes using the V2 Data Engine with the block device front end, takes effect on (re)attach, and can be overridden per volume. 0 means unspecified (kernel default, one queue per online core).",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: true,
		Default:            fmt.Sprintf("{%q:\"2\"}", longhorn.DataEngineTypeV2),
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 0,
			ValueIntRangeMaximum: 128,
		},
	}

	SettingDefinitionDefaultUblkQueueDepth = SettingDefinition{
		DisplayName:        "Default Ublk Queue Depth",
		Description:        "The default depth of each queue for Ublk frontend. This setting applies to volumes using the V2 Data Engine with Ublk front end.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: true,
		Default:            fmt.Sprintf("{%q:\"128\"}", longhorn.DataEngineTypeV2),
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 32,
		},
	}

	SettingDefinitionDefaultUblkNumberOfQueue = SettingDefinition{
		DisplayName:        "Default Ublk Number Of Queue",
		Description:        "The default the number of queues for ublk frontend. This setting applies to volumes using the V2 Data Engine with Ublk front end.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: true,
		Default:            fmt.Sprintf("{%q:\"1\"}", longhorn.DataEngineTypeV2),
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 1,
		},
	}

	SettingDefinitionAutoCleanupSnapshotWhenDeleteBackup = SettingDefinition{
		DisplayName:        "Automatically Cleanup Snapshot When Deleting Backup",
		Description:        "This setting enables Longhorn to automatically cleanup snapshots when removing backup.",
		Category:           SettingCategorySnapshot,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "false",
	}

	SettingDefinitionAutoCleanupSnapshotAfterOnDemandBackupCompleted = SettingDefinition{
		DisplayName:        "Automatically Cleanup Snapshot After On-Demand Backup Completed",
		Description:        "This setting allows users to trigger automatically delete the backup snapshot after the on-demand backup is completed.",
		Category:           SettingCategorySnapshot,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "false",
	}

	SettingDefinitionDefaultMinNumberOfBackingImageCopies = SettingDefinition{
		DisplayName:        "Default Minimum Number of BackingImage Copies",
		Description:        "The default minimum number of backing image copies Longhorn maintains",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            strconv.Itoa(DefaultMinNumberOfCopies),
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 1,
		},
	}

	SettingDefinitionRWXVolumeFastFailover = SettingDefinition{
		DisplayName:        "RWX Volume Fast Failover",
		Description:        "Turn on logic to detect and move stale RWX volumes quickly (Experimental)",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "false",
	}

	SettingDefinitionRWXVolumeNumberOfConnections = SettingDefinition{
		DisplayName: "RWX Volume Number Of Connections",
		Description: "The number of connections a node opens to the share manager of a RWX volume when it mounts the volume. " +
			"More connections can improve RWX volume throughput. Set to 0 to use a single connection (the system default). \n\n" +
			"The value applies only to new mounts; a mounted RWX volume keeps its value until it is remounted. " +
			"It does not apply to a RWX volume whose StorageClass sets the `nfsOptions` parameter: those mount options are used as they are. \n\n" +
			"**Note:** The value is passed as the NFS mount option `nconnect`.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            strconv.Itoa(DefaultRWXVolumeNumberOfConnections),
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 0,
		},
	}

	SettingDefinitionOfflineReplicaRebuilding = SettingDefinition{
		DisplayName: "Offline Replica Rebuilding",
		Description: "Enables automatic rebuilding of degraded replicas while the volume is detached. This setting only takes effect if the individual volume setting is set to `ignored` or `enabled`. \n\n" +
			"Available options: \n\n" +
			"- **true**: Enables offline replica rebuilding for all detached volumes, unless overridden by individual volume settings. \n\n" +
			"- **false**: Disables offline replica rebuilding globally, unless overridden by individual volume settings. \n\n" +
			"**Note:** Offline rebuilding applies only when a volume is detached. Volumes in a faulted state will not trigger offline rebuilding.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "false",
	}

	SettingDefinitionLogPath = SettingDefinition{
		DisplayName:        "Log Path",
		Description:        "Specifies the directory on the host where Longhorn stores log files for the instance manager pod. Currently, it is only used for instance manager pods in the V2 Data Engine.",
		Category:           SettingCategoryDangerZone,
		Type:               SettingTypeString,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            DefaultLogDirectoryOnHost,
	}

	SettingDefinitionNodeDiskHealthMonitoring = SettingDefinition{
		DisplayName: "Node Disk Health Monitoring",
		Description: "Controls whether Longhorn monitors and records health information (SMART or SPDK health data) for node disks. \n\n" +
			"- **true**: Longhorn collects disk health data, and the replica scheduler does not place replicas on a disk whose health data reports `FAILED`. " +
			"This applies to new replicas, failed replica reuse, and disk pressure rebalancing. Existing replicas on such a disk are not evicted. \n\n" +
			"- **false**: Longhorn skips disk health checks and clears the collected health data, so disk health no longer affects replica scheduling.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "true",
	}

	SettingDefinitionSnapshotHeavyTaskConcurrentLimit = SettingDefinition{
		DisplayName: "Snapshot Heavy Task Concurrent Limit",
		Description: "This setting controls how many snapshot heavy task operations (such as purge and clone) can run concurrently per node. " +
			"This is a best-effort mechanism: due to the distributed nature of the system, temporary oversubscription may occur. " +
			"The limiter reduces worst-case overload but does not guarantee perfect enforcement.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "5",
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 0,
		},
	}

	SettingDefinitionCSIAllowedTopologyKeys = SettingDefinition{
		DisplayName: "CSI Allowed Topology Keys",
		Description: "Comma-separated list of topology keys to keep in CreateVolumeResponse AccessibleTopology. " +
			"Only the specified keys remain in topology segments and are used for PV nodeAffinity " +
			"(e.g., \"topology.kubernetes.io/zone,topology.kubernetes.io/region\"). " +
			"When empty (default), no topology keys are allowed and AccessibleTopology will be empty. " +
			"Note: The longhorn-csi-plugin daemonset must be restarted for changes to take effect.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeString,
		Required:           false,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "",
	}

	SettingDefinitionCSIStorageCapacityTracking = SettingDefinition{
		DisplayName: "CSI Storage Capacity Tracking",
		Description: "Controls CSI storage capacity tracking, which allows the kube-scheduler to filter " +
			"nodes that cannot fit the requested volume.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "false",
	}

	SettingDefinitionAllowLiveEngineUpgradeOnSameImageCommit = SettingDefinition{
		DisplayName: "Allow Live Engine Upgrade On Same Image Commit",
		Description: "This setting allows live engine upgrades between engine images that share the same git commit but differ in image tag " +
			"(e.g. 1.10.2 to 1.10.2-4.12 or 1.10.2-4.12 to 1.10.2-4.20). " +
			"Normally, when the image tag differs the automatic upgrade path governed by concurrent-automatic-engine-upgrade-per-node-limit handles the live upgrade. " +
			"This setting covers the edge case where the git commit is identical across both images. " +
			"When disabled, such upgrades are delayed until the volume is detached.",
		Category:           SettingCategoryGeneral,
		Type:               SettingTypeBool,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "false",
	}

	SettingDefinitionHookReleaseAttempts = SettingDefinition{
		DisplayName: "Hook Release Attempts",
		Description: "The number of times Longhorn retries a failed or timed-out post-hook command in a pod before giving up on that pod. " +
			"Together with the Hook Release Timeout setting, this limits how long a snapshot group being deleted waits for its hooks to finish.",
		Category:           SettingCategorySnapshot,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "3",
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 1,
			ValueIntRangeMaximum: 20,
		},
	}

	SettingDefinitionHookReleaseTimeout = SettingDefinition{
		DisplayName: "Hook Release Timeout",
		Description: "The number of seconds a post-hook command can run before Longhorn cancels the attempt and counts it as timed out. The command itself keeps running in the pod. " +
			"Together with the Hook Release Attempts setting, this limits how long a snapshot group being deleted waits for its hooks to finish. The wait grows with the number of members that have recorded hook pods.",
		Category:           SettingCategorySnapshot,
		Type:               SettingTypeInt,
		Required:           true,
		ReadOnly:           false,
		DataEngineSpecific: false,
		Default:            "60",
		ValueIntRange: map[string]int{
			ValueIntRangeMinimum: 5,
			ValueIntRangeMaximum: 600,
		},
	}
)

type CSIStorageCapacityTrackingMode string

const (
	CSIStorageCapacityTrackingModeNode = CSIStorageCapacityTrackingMode("node")
	CSIStorageCapacityTrackingModeZone = CSIStorageCapacityTrackingMode("zone")
)

type NodeDownPodDeletionPolicy string

const (
	NodeDownPodDeletionPolicyDoNothing                             = NodeDownPodDeletionPolicy("do-nothing") // Kubernetes default behavior
	NodeDownPodDeletionPolicyDeleteStatefulSetPod                  = NodeDownPodDeletionPolicy("delete-statefulset-pod")
	NodeDownPodDeletionPolicyDeleteDeploymentPod                   = NodeDownPodDeletionPolicy("delete-deployment-pod")
	NodeDownPodDeletionPolicyDeleteBothStatefulsetAndDeploymentPod = NodeDownPodDeletionPolicy("delete-both-statefulset-and-deployment-pod")
)

type NodeDrainPolicy string

const (
	NodeDrainPolicyBlockForEviction                      = NodeDrainPolicy("block-for-eviction")
	NodeDrainPolicyBlockForEvictionIfContainsLastReplica = NodeDrainPolicy("block-for-eviction-if-contains-last-replica")
	NodeDrainPolicyBlockIfContainsLastReplica            = NodeDrainPolicy("block-if-contains-last-replica")
	NodeDrainPolicyAllowIfReplicaIsStopped               = NodeDrainPolicy("allow-if-replica-is-stopped")
	NodeDrainPolicyAlwaysAllow                           = NodeDrainPolicy("always-allow")
)

type SystemManagedPodsImagePullPolicy string

const (
	SystemManagedPodsImagePullPolicyNever        = SystemManagedPodsImagePullPolicy("never")
	SystemManagedPodsImagePullPolicyIfNotPresent = SystemManagedPodsImagePullPolicy("if-not-present")
	SystemManagedPodsImagePullPolicyAlways       = SystemManagedPodsImagePullPolicy("always")
)

type CNIAnnotation string

const (
	CNIAnnotationNetworks      = CNIAnnotation("k8s.v1.cni.cncf.io/networks")
	CNIAnnotationNetworkStatus = CNIAnnotation("k8s.v1.cni.cncf.io/network-status")

	// CNIAnnotationNetworksStatus is deprecated since Multus v3.6 and completely removed in v4.0.0.
	// This exists to support older Multus versions.
	// Ref: https://github.com/longhorn/longhorn/issues/6953
	CNIAnnotationNetworksStatus = CNIAnnotation("k8s.v1.cni.cncf.io/networks-status")
)

type OrphanResourceType string

const (
	OrphanResourceTypeReplicaData = OrphanResourceType("replica-data")
	OrphanResourceTypeInstance    = OrphanResourceType("instance")
)

// ValidateSetting checks if the given value is valid for the given setting name.
func ValidateSetting(name, value string) (err error) {
	defer func() {
		err = errors.Wrapf(err, "value %v of settings %v is invalid", value, name)
	}()

	definition, ok := GetSettingDefinition(SettingName(name))
	if !ok {
		return fmt.Errorf("setting %v is not supported", name)
	}

	if definition.Required && value == "" {
		return fmt.Errorf("required setting %v shouldn't be empty", name)
	}

	switch definition.Type {
	case SettingTypeBool:
		err = validateSettingBool(definition, value)
	case SettingTypeInt:
		err = validateSettingInt(definition, value)
	case SettingTypeFloat:
		err = validateSettingFloat(definition, value)
	case SettingTypeString:
		err = validateSettingString(SettingName(name), definition, value)
	}

	return err
}

// isValidChoice checks if the passed value is part of the choices array,
// an empty choices array allows for all values
func isValidChoice(choices []any, value any) bool {
	if slices.Contains(choices, value) {
		return true
	}
	return len(choices) == 0
}

// GetCustomizedDefaultSettings retrieves the customized default settings from the provided
// ConfigMap: the value of every valid entry, and the node group overrides of the entries written
// in the nested form {"value": ..., "nodeGroupOverrides": {"<group>": ...}}. A nested entry owns
// its overrides (an empty map clears them); a plain entry leaves the stored overrides untouched
// and is absent from the overrides result.
func GetCustomizedDefaultSettings(defaultSettingCM *corev1.ConfigMap) (defaultSettings map[string]string, nodeGroupOverrides map[string]map[string]string, err error) {
	defaultSettingYAMLData := []byte(defaultSettingCM.Data[DefaultSettingYAMLFileName])

	entries, err := util.GetDataContentFromYAML(defaultSettingYAMLData)
	if err != nil {
		return nil, nil, err
	}

	defaultSettings = map[string]string{}
	nodeGroupOverrides = map[string]map[string]string{}
	// won't accept partially valid result
	for name, raw := range entries {
		definition, exist := GetSettingDefinition(SettingName(name))
		if !exist {
			logrus.Errorf("Customized settings are invalid, will give up using them: undefined setting %v", name)
			continue
		}
		value, overrides, err := parseCustomizedDefaultSettingEntry(raw)
		if err != nil {
			logrus.WithError(err).Warnf("Customized setting %v has an invalid nested entry, will skip using it", name)
			continue
		}
		// A plain empty entry is ignored; a nested entry may be empty and still carry overrides
		// (the natural form for a setting whose default is empty).
		if value == "" && (overrides == nil || definition.Required) {
			if overrides != nil {
				logrus.Warnf("Customized setting %v is required and its nested entry has no value, will skip it and its node group overrides", name)
			}
			continue
		}
		// Make sure the value of boolean setting is always "true" or "false" in Longhorn.
		// Otherwise the Longhorn UI cannot display the boolean setting correctly.
		if definition.Type == SettingTypeBool && value != "" {
			if IsJSONFormat(value) {
				values, err := ParseDataEngineSpecificSetting(definition, value)
				if err != nil {
					logrus.WithError(err).Warnf("Failed to parse the data engine specific boolean setting %v with value %v, will skip using the customized default settings", name, value)
					continue
				}
				for engineType, engineValue := range values {
					values[engineType] = strconv.FormatBool(engineValue.(bool))
				}
				valueBytes, err := json.Marshal(values)
				if err != nil {
					logrus.WithError(err).Warnf("Failed to marshal the data engine specific boolean setting %v with value %v, will skip using the customized default settings", name, values)
					continue
				}
				value = string(valueBytes)
			} else {
				result, err := strconv.ParseBool(value)
				if err != nil {
					logrus.WithError(err).Warnf("Failed to parse the boolean setting %v with value %v, will skip using the customized default settings", name, value)
					continue
				}
				value = strconv.FormatBool(result)
			}
		}
		if err := ValidateSetting(name, value); err != nil {
			logrus.WithError(err).Warnf("Customized setting %v is invalid with value %v, will skip using the customized default settings", name, value)
			continue
		}
		defaultSettings[name] = value
		if overrides != nil {
			nodeGroupOverrides[name] = overrides
		}
	}

	return defaultSettings, nodeGroupOverrides, nil
}

// jsonMemberString renders one JSON member of a nested ConfigMap entry as the string Longhorn
// stores: a string as is, a number or boolean as its literal, and an object (a per data engine
// map) as compact JSON with its scalar members rendered as strings, so {"v2": 2048} as the Helm
// chart emits it reads like {"v2": "2048"}.
func jsonMemberString(raw json.RawMessage) (string, error) {
	var loose interface{}
	if err := json.Unmarshal(raw, &loose); err != nil {
		return "", err
	}
	switch value := loose.(type) {
	case nil:
		return "", nil
	case string:
		return strings.TrimSpace(value), nil
	case bool:
		return strconv.FormatBool(value), nil
	case float64:
		return strconv.FormatFloat(value, 'f', -1, 64), nil
	case map[string]interface{}:
		for key, member := range value {
			switch leaf := member.(type) {
			case bool:
				value[key] = strconv.FormatBool(leaf)
			case float64:
				value[key] = strconv.FormatFloat(leaf, 'f', -1, 64)
			}
		}
		encoded, err := json.Marshal(value)
		return string(encoded), err
	default:
		return "", fmt.Errorf("unsupported JSON member %s", string(raw))
	}
}

// parseCustomizedDefaultSettingEntry splits one default-setting ConfigMap entry into its value
// and, for the nested form {"value": ..., "nodeGroupOverrides": {...}}, its node group
// overrides (nil for a plain entry). Members may be strings, per data engine maps, numbers or
// booleans, as the Helm chart renders them.
func parseCustomizedDefaultSettingEntry(raw string) (value string, overrides map[string]string, err error) {
	raw = strings.TrimSpace(raw)
	entry := map[string]json.RawMessage{}
	if !IsJSONFormat(raw) || json.Unmarshal([]byte(raw), &entry) != nil {
		return raw, nil, nil
	}
	rawValue, hasValue := entry["value"]
	rawOverrides, hasOverrides := entry["nodeGroupOverrides"]
	if !hasValue && !hasOverrides {
		return raw, nil, nil
	}
	for key := range entry {
		if key != "value" && key != "nodeGroupOverrides" {
			return "", nil, fmt.Errorf("nested default setting entry %v may only have the keys value and nodeGroupOverrides", raw)
		}
	}

	if hasValue {
		if value, err = jsonMemberString(rawValue); err != nil {
			return "", nil, errors.Wrapf(err, "invalid value in nested default setting entry %v", raw)
		}
	}
	overrides = map[string]string{}
	rawOverrideMap := map[string]json.RawMessage{}
	if hasOverrides && string(rawOverrides) != "null" {
		if err := json.Unmarshal(rawOverrides, &rawOverrideMap); err != nil {
			return "", nil, errors.Wrapf(err, "invalid node group overrides in nested default setting entry %v", raw)
		}
	}
	for group, rawOverride := range rawOverrideMap {
		if overrides[group], err = jsonMemberString(rawOverride); err != nil {
			return "", nil, errors.Wrapf(err, "invalid node group %q override in nested default setting entry %v", group, raw)
		}
	}
	return value, overrides, nil
}

// ParseCSIAllowedTopologyKeys parses a comma-separated topology key list into a set.
func ParseCSIAllowedTopologyKeys(value string) map[string]bool {
	allowedKeys := make(map[string]bool)
	for _, key := range strings.Split(value, ",") {
		key = strings.TrimSpace(key)
		if key != "" {
			allowedKeys[key] = true
		}
	}
	return allowedKeys
}

// UnmarshalTolerations unmarshals the given toleration setting string into a slice of Toleration.
func UnmarshalTolerations(tolerationSetting string) ([]corev1.Toleration, error) {
	tolerations := []corev1.Toleration{}

	tolerationSetting = strings.ReplaceAll(tolerationSetting, " ", "")
	if tolerationSetting == "" {
		return tolerations, nil
	}

	tolerationList := strings.Split(tolerationSetting, ";")
	for _, toleration := range tolerationList {
		toleration, err := parseToleration(toleration)
		if err != nil {
			return nil, errors.Wrapf(err, "failed to parse toleration: %s", toleration)
		}
		tolerations = append(tolerations, *toleration)
	}
	return tolerations, nil
}

func parseToleration(taintToleration string) (*corev1.Toleration, error) {
	// The schema should be `key=value:effect` or `key:effect`
	parts := strings.Split(taintToleration, ":")
	if len(parts) != 2 {
		return nil, fmt.Errorf("missing key/value and effect pair")
	}

	// parse `key=value` or `key`
	key, value, operator := "", "", corev1.TolerationOperator("")
	pair := strings.Split(parts[0], "=")
	switch len(pair) {
	case 1:
		key, value, operator = parts[0], "", corev1.TolerationOpExists
	case 2:
		key, value, operator = pair[0], pair[1], corev1.TolerationOpEqual
	}

	effect := corev1.TaintEffect(parts[1])
	switch effect {
	case "", corev1.TaintEffectNoExecute, corev1.TaintEffectNoSchedule, corev1.TaintEffectPreferNoSchedule:
	default:
		return nil, fmt.Errorf("invalid effect: %v", parts[1])
	}

	return &corev1.Toleration{
		Key:      key,
		Value:    value,
		Operator: operator,
		Effect:   effect,
	}, nil
}

func validateAndUnmarshalLabel(label string) (key, value string, err error) {
	label = strings.Trim(label, " ")
	parts := strings.Split(label, ":")
	if len(parts) != 2 {
		return "", "", fmt.Errorf("invalid label %v: should contain the separator ':'", label)
	}
	return strings.Trim(parts[0], " "), strings.Trim(parts[1], " "), nil
}

func UnmarshalNodeSelector(nodeSelectorSetting string) (map[string]string, error) {
	nodeSelector := map[string]string{}

	nodeSelectorSetting = strings.Trim(nodeSelectorSetting, " ")
	if nodeSelectorSetting != "" {
		labelList := strings.Split(nodeSelectorSetting, ";")
		for _, label := range labelList {
			key, value, err := validateAndUnmarshalLabel(label)
			if err != nil {
				return nil, errors.Wrap(err, "Error while unmarshal node selector")
			}
			nodeSelector[key] = value
		}
	}
	return nodeSelector, nil
}

type ComponentResourceLimits struct {
	CSIAttacher            *corev1.ResourceRequirements `json:"csi-attacher,omitempty"`
	CSIProvisioner         *corev1.ResourceRequirements `json:"csi-provisioner,omitempty"`
	CSIResizer             *corev1.ResourceRequirements `json:"csi-resizer,omitempty"`
	CSISnapshotter         *corev1.ResourceRequirements `json:"csi-snapshotter,omitempty"`
	CSIPlugin              *corev1.ResourceRequirements `json:"longhorn-csi-plugin,omitempty"`
	CSINodeDriverRegistrar *corev1.ResourceRequirements `json:"node-driver-registrar,omitempty"`
	CSILivenessProbe       *corev1.ResourceRequirements `json:"longhorn-liveness-probe,omitempty"`
}

func UnmarshalCSIComponentResourceLimits(resourceLimitsSetting string) (*ComponentResourceLimits, error) {
	resourceLimitsSetting = strings.Trim(resourceLimitsSetting, " ")
	if resourceLimitsSetting == "" {
		// Return empty struct instead of nil to avoid nil checks in callers
		return &ComponentResourceLimits{}, nil
	}

	var limits ComponentResourceLimits
	if err := json.Unmarshal([]byte(resourceLimitsSetting), &limits); err != nil {
		return nil, errors.Wrapf(err, "failed to unmarshal CSI component resource limits %v", resourceLimitsSetting)
	}

	return &limits, nil
}

func UnmarshalOrphanResourceTypes(resourceTypesSetting string) (map[OrphanResourceType]bool, error) {
	resourceTypes := map[OrphanResourceType]bool{
		OrphanResourceTypeReplicaData: false,
		OrphanResourceTypeInstance:    false,
	}

	resourceTypesSetting = strings.Trim(resourceTypesSetting, " ")
	invalidItems := make([]string, 0, len(resourceTypesSetting))
	if resourceTypesSetting != "" {
		resourceTypeList := strings.Split(resourceTypesSetting, ";")
		for _, item := range resourceTypeList {
			resourceType := OrphanResourceType(strings.Trim(item, " "))
			if _, ok := resourceTypes[resourceType]; ok {
				resourceTypes[resourceType] = true
			} else {
				invalidItems = append(invalidItems, item)
			}
		}
	}
	if len(invalidItems) > 0 {
		return nil, fmt.Errorf("invalid orphan resource types: %s", strings.Join(invalidItems, ", "))
	}
	return resourceTypes, nil
}

func IsSettingReplaced(name SettingName) bool {
	return replacedSettingNames[name]
}

// GetSettingDefinition gets the setting definition in `settingDefinitions` by the parameter `name`
func GetSettingDefinition(name SettingName) (SettingDefinition, bool) {
	settingDefinitionsLock.RLock()
	defer settingDefinitionsLock.RUnlock()
	setting, ok := settingDefinitions[name]
	return setting, ok
}

// SetSettingDefinition sets the setting definition in `settingDefinitions` by the parameter `name` and `definition`
func SetSettingDefinition(name SettingName, definition SettingDefinition) {
	settingDefinitionsLock.Lock()
	defer settingDefinitionsLock.Unlock()
	settingDefinitions[name] = definition
}

func GetDangerZoneSettings() sets.Set[SettingName] {
	settingList := sets.New[SettingName]()
	for settingName, setting := range settingDefinitions {
		if setting.Category == SettingCategoryDangerZone {
			settingList = settingList.Insert(settingName)
		}
	}

	return settingList
}

// IsJSONFormat checks if the input string starts with '{' indicating JSON format.
func IsJSONFormat(value string) bool {
	var js map[string]interface{}
	return json.Unmarshal([]byte(value), &js) == nil
}

// validateSettingBool validates a boolean setting value based on the provided definition.
// It supports both single boolean values and JSON-formatted data-engine-specific values.
func validateSettingBool(definition SettingDefinition, value string) (err error) {
	var values map[longhorn.DataEngineType]any
	var defaultValues map[longhorn.DataEngineType]any

	if definition.DataEngineSpecific && IsJSONFormat(strings.TrimSpace(value)) {
		values, err = ParseDataEngineSpecificSetting(definition, value)
	} else {
		values, err = parseSettingSingleBool(definition, value)
	}
	if err != nil {
		return errors.Wrapf(err, "failed to parse value %s for setting %s", value, definition.DisplayName)
	}

	if len(values) == 0 {
		return fmt.Errorf("failed to parse value %s for setting %s, value cannot be empty", value, definition.DisplayName)
	}

	if definition.DataEngineSpecific && IsJSONFormat(strings.TrimSpace(definition.Default)) {
		defaultValues, err = ParseDataEngineSpecificSetting(definition, definition.Default)
	} else {
		defaultValues, err = parseSettingSingleBool(definition, definition.Default)
	}
	if err != nil {
		return errors.Wrapf(err, "failed to parse default value %s for setting %s", definition.Default, definition.DisplayName)
	}

	if len(values) != len(defaultValues) {
		return fmt.Errorf("mismatched data engines for setting %s", definition.DisplayName)
	}

	for dataEngine := range values {
		if _, ok := defaultValues[dataEngine]; !ok {
			return fmt.Errorf("data engine %s is not supported for setting %s", dataEngine, definition.DisplayName)
		}
	}

	return err
}

func ParseDataEngineSpecificSetting(definition SettingDefinition, value string) (map[longhorn.DataEngineType]any, error) {
	if !definition.DataEngineSpecific {
		return map[longhorn.DataEngineType]any{}, fmt.Errorf("JSON-formatted value is not supported for non-data-engine-specific setting")
	}

	var jsonValues map[longhorn.DataEngineType]string
	if err := json.Unmarshal([]byte(value), &jsonValues); err != nil {
		return map[longhorn.DataEngineType]any{}, errors.Wrapf(err, "failed to parse JSON-formatted value %v", value)
	}

	switch definition.Type {
	case SettingTypeBool:
		return parseDataEngineSpecificSettingBools(jsonValues)
	case SettingTypeInt:
		return parseDataEngineSpecificSettingInts(jsonValues)
	case SettingTypeFloat:
		return parseDataEngineSpecificSettingFloats(jsonValues)
	case SettingTypeString:
		return parseDataEngineSpecificSettingStrings(jsonValues)
	default:
		return nil, fmt.Errorf("unsupported setting type %s for data-engine-specific settings", definition.Type)
	}
}

func parseDataEngineSpecificSettingBools(jsonValues map[longhorn.DataEngineType]string) (map[longhorn.DataEngineType]any, error) {
	values := make(map[longhorn.DataEngineType]any)

	var errs []error
	for dataEngine, valueStr := range jsonValues {
		boolValue, err := strconv.ParseBool(valueStr)
		if err != nil {
			errs = append(errs, errors.Wrapf(err, "failed to parse bool value %s for data engine %s", valueStr, dataEngine))
			continue
		}
		values[dataEngine] = boolValue
	}

	return values, errors.Join(errs...)
}

// ParseSettingSingleValue parses a single value for a setting based on its definition.
func ParseSettingSingleValue(definition SettingDefinition, value string) (map[longhorn.DataEngineType]any, error) {
	switch definition.Type {
	case SettingTypeBool:
		return parseSettingSingleBool(definition, value)
	case SettingTypeInt:
		return parseSettingSingleInt(definition, value)
	case SettingTypeFloat:
		return parseSettingSingleFloat(definition, value)
	case SettingTypeString:
		return parseSettingSingleString(definition, value)
	default:
		return nil, fmt.Errorf("unsupported setting type %s for single value parsing", definition.Type)
	}
}

// parseSettingSingleBool processes a single boolean value for both general and data-engine-specific settings.
func parseSettingSingleBool(definition SettingDefinition, value string) (map[longhorn.DataEngineType]any, error) {
	trimmedValue := strings.TrimSpace(value)

	values := make(map[longhorn.DataEngineType]any)

	boolValue, err := strconv.ParseBool(trimmedValue)
	if err != nil {
		return values, errors.Wrapf(err, "failed to parse single bool value %s", value)
	}

	if definition.DataEngineSpecific {
		var jsonValues map[longhorn.DataEngineType]string
		if err := json.Unmarshal([]byte(definition.Default), &jsonValues); err != nil {
			return values, errors.Wrapf(err, "failed to parse JSON-formatted default value %v for setting %s", definition.Default, definition.DisplayName)
		}
		for dataEngine := range jsonValues {
			values[dataEngine] = boolValue
		}
	} else {
		values[longhorn.DataEngineTypeAll] = boolValue
	}

	return values, nil
}

// validateSettingInt validates an integer setting value based on the provided definition.
// It supports both single integer values and JSON-formatted data-engine-specific values.
func validateSettingInt(definition SettingDefinition, value string) (err error) {
	var values map[longhorn.DataEngineType]any
	var defaultValues map[longhorn.DataEngineType]any

	if definition.DataEngineSpecific && IsJSONFormat(strings.TrimSpace(value)) {
		values, err = ParseDataEngineSpecificSetting(definition, value)
	} else {
		values, err = ParseSettingSingleValue(definition, value)
	}
	if err != nil {
		return errors.Wrapf(err, "failed to parse value %s for setting %s", value, definition.DisplayName)
	}

	if len(values) == 0 {
		return fmt.Errorf("failed to parse value %s for setting %s, value cannot be empty", value, definition.DisplayName)
	}

	if definition.DataEngineSpecific && IsJSONFormat(strings.TrimSpace(definition.Default)) {
		defaultValues, err = ParseDataEngineSpecificSetting(definition, definition.Default)
	} else {
		defaultValues, err = ParseSettingSingleValue(definition, definition.Default)
	}
	if err != nil {
		return errors.Wrapf(err, "failed to parse default value %s for setting %s", definition.Default, definition.DisplayName)
	}

	if len(values) != len(defaultValues) {
		return fmt.Errorf("mismatched data engines for setting %s", definition.DisplayName)
	}

	for dataEngine := range values {
		if _, ok := defaultValues[dataEngine]; !ok {
			return fmt.Errorf("data engine %s is not supported for setting %s", dataEngine, definition.DisplayName)
		}
	}

	return validateSettingIntValues(definition, values)
}

func parseDataEngineSpecificSettingInts(jsonValues map[longhorn.DataEngineType]string) (map[longhorn.DataEngineType]any, error) {
	values := make(map[longhorn.DataEngineType]any)

	var errs []error
	for dataEngine, valueStr := range jsonValues {
		intValue, err := strconv.ParseInt(valueStr, 10, 64)
		if err != nil {
			errs = append(errs, errors.Wrapf(err, "failed to parse int value %s for data engine %s", valueStr, dataEngine))
			continue
		}
		values[dataEngine] = int64(intValue)
	}

	return values, errors.Join(errs...)
}

// parseSettingSingleInt processes a single integer value for both general and data-engine-specific settings.
func parseSettingSingleInt(definition SettingDefinition, value string) (map[longhorn.DataEngineType]any, error) {
	trimmedValue := strings.TrimSpace(value)

	values := make(map[longhorn.DataEngineType]any)

	intValue, err := strconv.ParseInt(trimmedValue, 10, 64)
	if err != nil {
		return values, errors.Wrapf(err, "failed to parse single int value %s", value)
	}

	if definition.DataEngineSpecific {
		var jsonValues map[longhorn.DataEngineType]string
		if err := json.Unmarshal([]byte(definition.Default), &jsonValues); err != nil {
			return values, errors.Wrapf(err, "failed to parse JSON-formatted default value %q for setting %s", definition.Default, definition.DisplayName)
		}
		for dataEngine := range jsonValues {
			values[dataEngine] = int64(intValue)
		}
	} else {
		values[longhorn.DataEngineTypeAll] = int64(intValue)
	}

	return values, nil
}

// validateSettingIntValues ensures all integer values are within the defined range.
func validateSettingIntValues(definition SettingDefinition, values map[longhorn.DataEngineType]any) error {
	var errs []error
	for dataEngine, value := range values {
		intValue, ok := value.(int64)
		if !ok {
			errs = append(errs, fmt.Errorf("value for data engine %v is not an int64: %v", dataEngine, value))
			continue
		}

		valueIntRange := definition.ValueIntRange
		if minValue, exists := valueIntRange[ValueIntRangeMinimum]; exists {
			if int(intValue) < minValue {
				errs = append(errs, fmt.Errorf("value %v for data engine %v should be larger than or equal to %v", intValue, dataEngine, minValue))
				continue
			}
		}

		if maxValue, exists := valueIntRange[ValueIntRangeMaximum]; exists {
			if int(intValue) > maxValue {
				errs = append(errs, fmt.Errorf("value %v for data engine %v should be less than or equal to %v", intValue, dataEngine, maxValue))
				continue
			}
		}

		if len(definition.Choices) > 0 {
			if !isValidChoice(definition.Choices, value) {
				return fmt.Errorf("value %v is not a valid choice, available choices %v", value, definition.Choices)
			}
			return nil
		}
	}

	return errors.Join(errs...)
}

// validateSettingFloat validates a float64 setting value based on the provided definition.
// It supports both single float64 values and JSON-formatted data-engine-specific values.
func validateSettingFloat(definition SettingDefinition, value string) (err error) {
	var values map[longhorn.DataEngineType]any
	var defaultValues map[longhorn.DataEngineType]any

	if definition.DataEngineSpecific && IsJSONFormat(strings.TrimSpace(value)) {
		values, err = ParseDataEngineSpecificSetting(definition, value)
	} else {
		values, err = ParseSettingSingleValue(definition, value)
	}
	if err != nil {
		return errors.Wrapf(err, "failed to parse value %s for setting %s", value, definition.DisplayName)
	}

	if len(values) == 0 {
		return fmt.Errorf("failed to parse value %s for setting %s, value cannot be empty", value, definition.DisplayName)
	}

	if definition.DataEngineSpecific && IsJSONFormat(strings.TrimSpace(definition.Default)) {
		defaultValues, err = ParseDataEngineSpecificSetting(definition, definition.Default)
	} else {
		defaultValues, err = parseSettingSingleFloat(definition, definition.Default)
	}
	if err != nil {
		return errors.Wrapf(err, "failed to parse default value %s for setting %s", definition.Default, definition.DisplayName)
	}

	if len(values) != len(defaultValues) {
		return fmt.Errorf("mismatched data engines for setting %s", definition.DisplayName)
	}

	for dataEngine := range values {
		if _, ok := defaultValues[dataEngine]; !ok {
			return fmt.Errorf("data engine %s is not supported for setting %s", dataEngine, definition.DisplayName)
		}
	}

	return validateSettingFloatValues(definition, values)
}

func parseDataEngineSpecificSettingFloats(jsonValues map[longhorn.DataEngineType]string) (map[longhorn.DataEngineType]any, error) {
	values := make(map[longhorn.DataEngineType]any)

	var errs []error
	for dataEngine, valueStr := range jsonValues {
		floatValue, err := strconv.ParseFloat(valueStr, 64)
		if err != nil {
			errs = append(errs, errors.Wrapf(err, "failed to parse float value %s for data engine %s", valueStr, dataEngine))
			continue
		}
		values[dataEngine] = floatValue
	}

	return values, errors.Join(errs...)
}

// parseSettingSingleFloat processes a single float64 value for both general and data-engine-specific settings.
func parseSettingSingleFloat(definition SettingDefinition, value string) (map[longhorn.DataEngineType]any, error) {
	trimmedValue := strings.TrimSpace(value)

	values := make(map[longhorn.DataEngineType]any)

	floatValue, err := strconv.ParseFloat(trimmedValue, 64)
	if err != nil {
		return values, errors.Wrapf(err, "failed to parse single float value %s", value)
	}

	if definition.DataEngineSpecific {
		var jsonValues map[longhorn.DataEngineType]string
		if err := json.Unmarshal([]byte(definition.Default), &jsonValues); err != nil {
			return values, errors.Wrapf(err, "failed to parse JSON-formatted default value %q for setting %s", definition.Default, definition.DisplayName)
		}
		for dataEngine := range jsonValues {
			values[dataEngine] = floatValue
		}
	} else {
		values[longhorn.DataEngineTypeAll] = floatValue
	}

	return values, nil
}

// validateSettingFloatValues ensures all float64 values are within the defined range.
func validateSettingFloatValues(definition SettingDefinition, values map[longhorn.DataEngineType]any) error {
	var errs []error

	for dataEngine, value := range values {
		floatValue, ok := value.(float64)
		if !ok {
			errs = append(errs, fmt.Errorf("value for data engine %v is not a float64: %v", dataEngine, value))
			continue
		}

		valueFloatRange := definition.ValueFloatRange
		if minValue, exists := valueFloatRange[ValueFloatRangeMinimum]; exists {
			if floatValue < minValue {
				errs = append(errs, fmt.Errorf("value %v for data engine %v should be larger than or equal to %v", floatValue, dataEngine, minValue))
				continue
			}
		}

		if maxValue, exists := valueFloatRange[ValueFloatRangeMaximum]; exists {
			if floatValue > maxValue {
				errs = append(errs, fmt.Errorf("value %v for data engine %v should be less than or equal to %v", floatValue, dataEngine, maxValue))
				continue
			}
		}
	}

	return errors.Join(errs...)
}

// validateSettingString validates a string setting value based on the provided definition.
// It supports both single string values and JSON-formatted data-engine-specific values.
func validateSettingString(name SettingName, definition SettingDefinition, value string) (err error) {
	var values map[longhorn.DataEngineType]any
	var defaultValues map[longhorn.DataEngineType]any

	value, err = PrepareSettingValue(name, value)
	if err != nil {
		return errors.Wrapf(err, "failed to prepare values for setting %s", definition.DisplayName)
	}

	if definition.DataEngineSpecific && IsJSONFormat(strings.TrimSpace(value)) {
		values, err = ParseDataEngineSpecificSetting(definition, value)
	} else {
		values, err = ParseSettingSingleValue(definition, value)
	}
	if err != nil {
		return errors.Wrapf(err, "failed to parse value %s for setting %s", value, definition.DisplayName)
	}

	if len(values) == 0 {
		return fmt.Errorf("failed to parse value %s for setting %s, value cannot be empty", value, definition.DisplayName)
	}

	if definition.DataEngineSpecific && IsJSONFormat(strings.TrimSpace(definition.Default)) {
		defaultValues, err = ParseDataEngineSpecificSetting(definition, definition.Default)
	} else {
		defaultValues, err = ParseSettingSingleValue(definition, definition.Default)
	}
	if err != nil {
		return errors.Wrapf(err, "failed to parse default value %s for setting %s", definition.Default, definition.DisplayName)
	}

	if len(values) != len(defaultValues) {
		return fmt.Errorf("mismatched data engines for setting %s", definition.DisplayName)
	}

	for dataEngine := range values {
		if _, ok := defaultValues[dataEngine]; !ok {
			return fmt.Errorf("data engine %s is not supported for setting %s", dataEngine, definition.DisplayName)
		}
	}

	for dataEngine, raw := range values {
		strValue, ok := raw.(string)
		if !ok {
			return fmt.Errorf("expected string value but got %T", raw)
		}

		// multi-choices
		if len(definition.Choices) > 0 {
			if !isValidChoice(definition.Choices, strValue) {
				return fmt.Errorf("value %v is not a valid choice, available choices %v", strValue, definition.Choices)
			}
		}

		switch name {
		case SettingNameSnapshotDataIntegrityCronJob:
			schedule, err := cron.ParseStandard(strValue)
			if err != nil {
				return errors.Wrapf(err, "invalid cron job format: %v", strValue)
			}

			runAt := schedule.Next(time.Unix(0, 0))
			nextRunAt := schedule.Next(runAt)

			logrus.Infof("The interval between two data integrity checks is %v seconds", nextRunAt.Sub(runAt).Seconds())

		case SettingNameTaintToleration:
			if _, err := UnmarshalTolerations(strValue); err != nil {
				return errors.Wrapf(err, "the value of %v is invalid", name)
			}
		case SettingNameSystemManagedComponentsNodeSelector:
			if _, err := UnmarshalNodeSelector(strValue); err != nil {
				return errors.Wrapf(err, "the value of %v is invalid", name)
			}

		case SettingNameSystemManagedCSIComponentsResourceLimits:
			if _, err := UnmarshalCSIComponentResourceLimits(strValue); err != nil {
				return errors.Wrapf(err, "the value of %v is invalid", name)
			}

		case SettingNameSystemManagedNodeComponentsResourceRequirements:
			if _, err := UnmarshalNodeComponentResourceRequirements(strValue); err != nil {
				return errors.Wrapf(err, "the value of %v is invalid", name)
			}

		case SettingNameDataEngineSPDKStartupOptions:
			if _, err := UnmarshalSPDKStartupOptions(strValue); err != nil {
				return errors.Wrapf(err, "the value of %v is invalid", name)
			}

		case SettingNameStorageNetwork:
			fallthrough
		case SettingNameEndpointNetworkForRWXVolume:
			if err := ValidateCNINetwork(strValue); err != nil {
				return errors.Wrapf(err, "the value of %v is invalid", name)
			}

		case SettingNameManagerURL:
			if err := ValidateManagerURL(strValue); err != nil {
				return errors.Wrapf(err, "the value of %v is invalid", name)
			}

		case SettingNameDataEngineLogFlags:
			if err := ValidateDataEngineLogFlags(strValue); err != nil {
				return errors.Wrapf(err, "failed to validate data engine log flags %v", strValue)
			}

		case SettingNameOrphanResourceAutoDeletion:
			if _, err := UnmarshalOrphanResourceTypes(strValue); err != nil {
				return errors.Wrapf(err, "the value of %v is invalid", name)
			}

		case SettingNameDataEngineCPUMask:
			if _, err := NormalizeCPUMask(strValue); err != nil {
				return errors.Wrapf(err, "the value of %v is invalid", name)
			}
		case SettingNameDefaultDataPath:
			if err := ValidateDefaultDataPath(dataEngine, strValue); err != nil {
				return errors.Wrapf(err, "the value of %v is invalid", name)
			}
		}
	}

	return nil
}

func parseDataEngineSpecificSettingStrings(jsonValues map[longhorn.DataEngineType]string) (map[longhorn.DataEngineType]any, error) {
	values := make(map[longhorn.DataEngineType]any)

	for dataEngine, valueStr := range jsonValues {
		values[dataEngine] = valueStr
	}

	return values, nil
}

// parseSettingSingleString processes a single string value for both general and data-engine-specific settings.
func parseSettingSingleString(definition SettingDefinition, value string) (map[longhorn.DataEngineType]any, error) {
	trimmedValue := strings.TrimSpace(value)

	values := make(map[longhorn.DataEngineType]any)

	if definition.DataEngineSpecific {
		var jsonValues map[longhorn.DataEngineType]string
		if err := json.Unmarshal([]byte(definition.Default), &jsonValues); err != nil {
			return values, errors.Wrapf(err, "failed to parse JSON-formatted default value %q for setting %s", definition.Default, definition.DisplayName)
		}
		for dataEngine := range jsonValues {
			values[dataEngine] = trimmedValue
		}
	} else {
		values[longhorn.DataEngineTypeAll] = trimmedValue
	}

	return values, nil
}

// CPUListToHexMask converts a CPU list format string (e.g., "1-3,5,7") to a hex mask (e.g., "0xae").
// Supported formats:
//   - Individual CPUs: "1,2,3"
//   - Ranges: "0-3"
//   - Mixed: "1-3,5,7"
//   - Parenthesized groups: "(1-3),(5)"
func CPUListToHexMask(cpuList string) (string, error) {
	mask, err := parseCPUListToMask(cpuList)
	if err != nil {
		return "", err
	}
	if mask.Sign() == 0 {
		return "", fmt.Errorf("CPU list is empty")
	}

	return "0x" + mask.Text(16), nil
}

// parseCPUListToMask parses a CPU list string and builds the bitmask directly
// using math/big.Int to support arbitrary CPU counts. Each CPU number is
// validated immediately against the valid range (0-maxCPU), so malicious inputs
// like "0-1000000000" fail fast without large allocations.
func parseCPUListToMask(cpuList string) (*big.Int, error) {
	// Remove parentheses — they are optional grouping in DPDK lcores format
	cpuList = strings.ReplaceAll(cpuList, "(", "")
	cpuList = strings.ReplaceAll(cpuList, ")", "")
	cpuList = strings.TrimSpace(cpuList)

	if cpuList == "" {
		return nil, fmt.Errorf("CPU list is empty")
	}

	mask := new(big.Int)
	parts := strings.Split(cpuList, ",")
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			return nil, fmt.Errorf("invalid CPU list %q: empty CPU entry", cpuList)
		}

		if strings.Contains(part, "-") {
			rangeParts := strings.SplitN(part, "-", 2)
			start, err := strconv.Atoi(strings.TrimSpace(rangeParts[0]))
			if err != nil {
				return nil, fmt.Errorf("invalid CPU number %q in range %q", rangeParts[0], part)
			}
			end, err := strconv.Atoi(strings.TrimSpace(rangeParts[1]))
			if err != nil {
				return nil, fmt.Errorf("invalid CPU number %q in range %q", rangeParts[1], part)
			}
			if start < 0 || start > maxCPU {
				return nil, fmt.Errorf("CPU number %d is out of valid range (0-%d)", start, maxCPU)
			}
			if end < 0 || end > maxCPU {
				return nil, fmt.Errorf("CPU number %d is out of valid range (0-%d)", end, maxCPU)
			}
			if start > end {
				return nil, fmt.Errorf("invalid CPU range %q: start (%d) > end (%d)", part, start, end)
			}
			for i := start; i <= end; i++ {
				mask.SetBit(mask, i, 1)
			}
		} else {
			cpu, err := strconv.Atoi(part)
			if err != nil {
				return nil, fmt.Errorf("invalid CPU number %q", part)
			}
			if cpu < 0 || cpu > maxCPU {
				return nil, fmt.Errorf("CPU number %d is out of valid range (0-%d)", cpu, maxCPU)
			}
			mask.SetBit(mask, cpu, 1)
		}
	}

	return mask, nil
}

func isHexDigit(c rune) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

// IsHexCPUMask checks if the value is a hex CPU mask format (e.g., "0x1", "0xff").
func IsHexCPUMask(value string) bool {
	value = strings.TrimSpace(value)
	if !strings.HasPrefix(value, "0x") && !strings.HasPrefix(value, "0X") {
		return false
	}
	hexPart := value[2:]
	if hexPart == "" {
		return false
	}
	for _, c := range hexPart {
		if !isHexDigit(c) {
			return false
		}
	}
	return true
}

// NormalizeCPUMask normalizes the CPU mask value. If it's already a hex mask, it is
// validated to be non-zero and returned as-is. If it's a CPU list format (e.g., "1-3,5"),
// it's converted to a hex mask.
func NormalizeCPUMask(value string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", fmt.Errorf("CPU mask value is empty")
	}

	// Handle values with 0x/0X prefix explicitly as hex masks
	if strings.HasPrefix(value, "0x") || strings.HasPrefix(value, "0X") {
		hexPart := value[2:]
		if hexPart == "" {
			return "", fmt.Errorf("invalid hex CPU mask %q: missing hex digits after prefix", value)
		}
		// Each hex digit represents 4 bits; maxCPU+1 bits requires at most (maxCPU+1)/4 hex digits.
		// Reject overly long inputs early to avoid expensive big.Int parsing.
		maxHexDigits := (maxCPU + 1) / 4
		if len(hexPart) > maxHexDigits {
			return "", fmt.Errorf("CPU mask %q exceeds maximum supported CPU %d", value, maxCPU)
		}
		for _, c := range hexPart {
			if !isHexDigit(c) {
				return "", fmt.Errorf("invalid hex CPU mask %q: contains non-hex character %q", value, string(c))
			}
		}
		mask := new(big.Int)
		_, ok := mask.SetString(hexPart, 16)
		if !ok {
			return "", fmt.Errorf("invalid hex CPU mask %q", value)
		}
		if mask.Sign() == 0 {
			return "", fmt.Errorf("CPU mask %q is zero, at least one CPU must be selected", value)
		}
		if mask.BitLen() > maxCPU+1 {
			return "", fmt.Errorf("CPU mask %q exceeds maximum supported CPU %d", value, maxCPU)
		}
		return value, nil
	}

	// Try to parse as CPU list and convert to hex mask
	return CPUListToHexMask(value)
}

// GetSettingValueForNodeGroup resolves the effective value of a setting for a node group:
// the group's override merged over the global value, or the global value when the group
// is empty or has no override.
func GetSettingValueForNodeGroup(globalValue string, overrides map[string]string, group string) (string, error) {
	override, ok := overrides[group]
	if group == "" || !ok {
		return globalValue, nil
	}
	return MergeNodeGroupOverride(globalValue, override)
}

// MergeNodeGroupOverride applies one node group override to the global value as a JSON merge
// patch (RFC 7386): objects merge recursively, other values are replaced, null removes a key.
// A value that is not JSON replaces the global value. Values reach here normalized by the
// setting mutator, so a data-engine-specific value is already its per-engine map.
func MergeNodeGroupOverride(globalValue, override string) (string, error) {
	if IsJSONFormat(override) && (IsJSONFormat(globalValue) || strings.TrimSpace(globalValue) == "") {
		base := globalValue
		if strings.TrimSpace(base) == "" {
			base = "{}"
		}
		merged, err := jsonpatch.MergePatch([]byte(base), []byte(override))
		return string(merged), err
	}
	return override, nil
}

// ValidateSettingNodeGroupOverrides checks the node group overrides of a setting: the setting
// must be node specific, group names must be valid label values, and every effective value
// (override merged over the global value) must pass the setting's own validation. It returns
// the effective value per group so callers can run further checks without merging again.
func ValidateSettingNodeGroupOverrides(name, value string, overrides map[string]string) (map[string]string, error) {
	if len(overrides) == 0 {
		return nil, nil
	}
	definition, ok := GetSettingDefinition(SettingName(name))
	if !ok {
		return nil, fmt.Errorf("setting %v is not supported", name)
	}
	if !definition.NodeSpecific {
		return nil, fmt.Errorf("setting %v is not node specific and does not accept node group overrides", name)
	}

	merged := make(map[string]string, len(overrides))
	for group, override := range overrides {
		if errs := validation.IsValidLabelValue(group); group == "" || len(errs) > 0 {
			return nil, fmt.Errorf("node group name %q of a %v override is not a valid label value: %v", group, name, strings.Join(errs, "; "))
		}
		effective, err := MergeNodeGroupOverride(value, override)
		if err != nil {
			return nil, errors.Wrapf(err, "node group %q override of setting %v is invalid", group, name)
		}
		if err := ValidateSetting(name, effective); err != nil {
			return nil, errors.Wrapf(err, "node group %q override of setting %v yields an invalid effective value", group, name)
		}
		merged[group] = effective
	}
	return merged, nil
}

// Component keys of the system-managed-node-components-resource-requirements setting.
// The data engine of the instance manager lives in the key, because the other components
// have no data engine and a new engine is just a new key.
const (
	NodeComponentInstanceManagerV1      = "instance-manager-v1"
	NodeComponentInstanceManagerV2      = "instance-manager-v2"
	NodeComponentShareManager           = "share-manager"
	NodeComponentBackingImageManager    = "backing-image-manager"
	NodeComponentBackingImageDataSource = "backing-image-data-source"
)

// NodeComponentResourceRequirements is the parsed value of the
// system-managed-node-components-resource-requirements setting: one Kubernetes
// ResourceRequirements per node-pinned component.
type NodeComponentResourceRequirements map[string]*corev1.ResourceRequirements

// NodeComponentKeys lists the component keys the resource requirements setting accepts.
var NodeComponentKeys = []string{
	NodeComponentInstanceManagerV1,
	NodeComponentInstanceManagerV2,
	NodeComponentShareManager,
	NodeComponentBackingImageManager,
	NodeComponentBackingImageDataSource,
}

// NodeComponentInstanceManagerKey returns the component key of the instance manager of a data engine.
func NodeComponentInstanceManagerKey(dataEngine longhorn.DataEngineType) string {
	return fmt.Sprintf("instance-manager-%s", dataEngine)
}

// UnmarshalNodeComponentResourceRequirements parses the setting value. An empty value is an
// empty map. Unknown component keys and unknown fields are rejected, every quantity must
// parse, and a request must not exceed the limit of the same resource.
func UnmarshalNodeComponentResourceRequirements(value string) (NodeComponentResourceRequirements, error) {
	result := NodeComponentResourceRequirements{}
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return result, nil
	}

	decoder := json.NewDecoder(bytes.NewReader([]byte(trimmed)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&result); err != nil {
		return nil, errors.Wrapf(err, "failed to parse node component resource requirements %v", trimmed)
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return nil, fmt.Errorf("unexpected trailing data in node component resource requirements %v", trimmed)
	}
	if result == nil {
		return nil, fmt.Errorf("node component resource requirements must be a JSON object, got %v", trimmed)
	}

	for key, requirements := range result {
		if !slices.Contains(NodeComponentKeys, key) {
			return nil, fmt.Errorf("unknown component %q in node component resource requirements; supported components are %v", key, strings.Join(NodeComponentKeys, ", "))
		}
		if err := validateResourceRequirements(requirements); err != nil {
			return nil, errors.Wrapf(err, "invalid resource requirements of component %q", key)
		}
	}

	return result, nil
}

func validateResourceRequirements(requirements *corev1.ResourceRequirements) error {
	if requirements == nil {
		return nil
	}
	for name, request := range requirements.Requests {
		if request.Sign() < 0 {
			return fmt.Errorf("request of %v must not be negative", name)
		}
		if limit, ok := requirements.Limits[name]; ok && request.Cmp(limit) > 0 {
			return fmt.Errorf("request %v of %v exceeds its limit %v", request.String(), name, limit.String())
		}
	}
	for name, limit := range requirements.Limits {
		if limit.Sign() < 0 {
			return fmt.Errorf("limit of %v must not be negative", name)
		}
	}
	return nil
}

// SPDKStartupConfigEnvName is the instance manager pod env var that carries the rendered
// spdk_tgt --json startup config; the launch wrapper writes it to a file for spdk_tgt.
const SPDKStartupConfigEnvName = "SPDK_STARTUP_CONFIG"

// SPDKStartupOptions is the parsed value of the data-engine-spdk-startup-options setting:
// the params of each SPDK RPC method, keyed by method name. The methods and params are not
// checked against SPDK; spdk_tgt rejects what it does not know and exits at startup.
type SPDKStartupOptions map[string]map[string]interface{}

// UnmarshalSPDKStartupOptions parses the setting value: a JSON object of method name to
// parameter object. An empty value is an empty map.
func UnmarshalSPDKStartupOptions(value string) (SPDKStartupOptions, error) {
	options := SPDKStartupOptions{}
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return options, nil
	}
	if err := json.Unmarshal([]byte(trimmed), &options); err != nil {
		return nil, errors.Wrapf(err, "SPDK startup options must be a JSON object of method name to parameter object, got %v", trimmed)
	}
	if options == nil {
		return nil, fmt.Errorf("SPDK startup options must be a JSON object of method name to parameter object, got %v", trimmed)
	}
	// A null parameter only means "remove" in a merge patch; it is not a value for spdk_tgt.
	for _, params := range options {
		maps.DeleteFunc(params, func(_ string, value interface{}) bool { return value == nil })
	}
	return options, nil
}

// RenderSPDKStartupConfig renders the options as the spdk_tgt --json startup config:
//
//	{"subsystems": [{"subsystem": "iobuf", "config": [{"method": "iobuf_set_options", "params": {...}}]}, ...]}
//
// The subsystem is the method name up to its first underscore; spdk_tgt only uses it to skip
// methods of subsystems that are not linked in. Methods without parameters are left out; an
// empty result is the empty string, meaning no startup config is needed. Methods are sorted so
// the output can be compared with a pod env.
func RenderSPDKStartupConfig(options SPDKStartupOptions) (string, error) {
	type configEntry struct {
		Method string                 `json:"method"`
		Params map[string]interface{} `json:"params"`
	}
	type subsystemEntry struct {
		Subsystem string        `json:"subsystem"`
		Config    []configEntry `json:"config"`
	}

	subsystems := []subsystemEntry{}
	for _, method := range slices.Sorted(maps.Keys(options)) {
		if len(options[method]) == 0 {
			continue
		}
		subsystem, _, _ := strings.Cut(method, "_")
		subsystems = append(subsystems, subsystemEntry{
			Subsystem: subsystem,
			Config:    []configEntry{{Method: method, Params: options[method]}},
		})
	}
	if len(subsystems) == 0 {
		return "", nil
	}

	configBytes, err := json.Marshal(map[string]interface{}{"subsystems": subsystems})
	if err != nil {
		return "", err
	}
	return string(configBytes), nil
}
