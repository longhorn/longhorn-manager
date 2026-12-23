package v1beta2

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type VolumeState string

const (
	VolumeStateCreating  = VolumeState("creating")
	VolumeStateAttached  = VolumeState("attached")
	VolumeStateDetached  = VolumeState("detached")
	VolumeStateAttaching = VolumeState("attaching")
	VolumeStateDetaching = VolumeState("detaching")
	VolumeStateDeleting  = VolumeState("deleting")
)

type VolumeRobustness string

const (
	VolumeRobustnessHealthy  = VolumeRobustness("healthy")  // during attached
	VolumeRobustnessDegraded = VolumeRobustness("degraded") // during attached
	VolumeRobustnessFaulted  = VolumeRobustness("faulted")  // during detached
	VolumeRobustnessUnknown  = VolumeRobustness("unknown")
)

// VolumeDataLayoutType describes how volume data is distributed across nodes.
// +kubebuilder:validation:Enum=replicated;sharded;""
type VolumeDataLayoutType string

const (
	// VolumeDataLayoutTypeReplicated means each node holds a full copy of the data (RAID1).
	VolumeDataLayoutTypeReplicated = VolumeDataLayoutType("replicated")
	// VolumeDataLayoutTypeSharded means data chunks are distributed across k+m nodes via erasure
	// coding, breaking the physical node boundary. No single node holds a complete copy.
	VolumeDataLayoutTypeSharded = VolumeDataLayoutType("sharded")
)

// VolumeDataLayoutMode describes the specific data protection mechanism in use.
// +kubebuilder:validation:Enum=raid1;erasureCoding;""
type VolumeDataLayoutMode string

const (
	// VolumeDataLayoutModeRaid1 means V2 RAID1 replication via SPDK bdev_raid_create.
	VolumeDataLayoutModeRaid1 = VolumeDataLayoutMode("raid1")
	// VolumeDataLayoutModeErasureCoding means Reed-Solomon erasure coding via SPDK bdev_ec_create.
	VolumeDataLayoutModeErasureCoding = VolumeDataLayoutMode("erasureCoding")
)

// VolumeDataLayout declares the user's intended data layout for the volume. The entire struct is
// immutable after creation. EC sub-fields are only meaningful when Type is VolumeDataLayoutTypeSharded.
type VolumeDataLayout struct {
	// Type describes how volume data is distributed across nodes.
	// +optional
	Type VolumeDataLayoutType `json:"type"`
	// Mode describes the specific data protection mechanism in use.
	// Empty for V1 volumes where no SPDK-level mode applies.
	// +optional
	Mode VolumeDataLayoutMode `json:"mode"`
	// DataChunks is the number of data chunks (k) in the EC array.
	// Required when Type is sharded; must be 0 for replicated volumes.
	// +kubebuilder:validation:Minimum=0
	// +optional
	DataChunks int `json:"dataChunks,omitempty"`
	// ParityChunks is the number of parity chunks (m) in the EC array.
	// The volume tolerates up to m simultaneous disk failures.
	// Required when Type is sharded; must be 0 for replicated volumes.
	// +kubebuilder:validation:Minimum=0
	// +optional
	ParityChunks int `json:"parityChunks,omitempty"`
	// StripSizeKB is the chunk size in KiB used by the EC bdev.
	// Must be a power of two in the range [4, 1024].
	// Required when Type is sharded; must be 0 for replicated volumes.
	// +kubebuilder:validation:Minimum=0
	// +optional
	StripSizeKB int `json:"stripSizeKB,omitempty"`
}

const (
	DataLayoutParameterPrefix       = "dataLayout"
	DataLayoutParameterType         = DataLayoutParameterPrefix + ".type"
	DataLayoutParameterMode         = DataLayoutParameterPrefix + ".mode"
	DataLayoutParameterDataChunks   = DataLayoutParameterPrefix + ".dataChunks"
	DataLayoutParameterParityChunks = DataLayoutParameterPrefix + ".parityChunks"
	DataLayoutParameterStripSizeKB  = DataLayoutParameterPrefix + ".stripSizeKB"
)

// +kubebuilder:validation:Enum=blockdev;iscsi;nvmf;ublk;""
type VolumeFrontend string

const (
	VolumeFrontendBlockDev = VolumeFrontend("blockdev")
	VolumeFrontendISCSI    = VolumeFrontend("iscsi")
	VolumeFrontendNvmf     = VolumeFrontend("nvmf")
	VolumeFrontendUblk     = VolumeFrontend("ublk")
	VolumeFrontendEmpty    = VolumeFrontend("")
)

type VolumeDataSource string

type VolumeDataSourceType string

const (
	VolumeDataSourceTypeBackup   = VolumeDataSourceType("backup") // Planing to move FromBackup field into DataSource field
	VolumeDataSourceTypeSnapshot = VolumeDataSourceType("snapshot")
	VolumeDataSourceTypeVolume   = VolumeDataSourceType("volume")
)

// +kubebuilder:validation:Enum="";full-copy;linked-clone
type CloneMode string

const (
	CloneModeNone        = CloneMode("")
	CloneModeFullCopy    = CloneMode("full-copy")
	CloneModeLinkedClone = CloneMode("linked-clone")
)

// +kubebuilder:validation:Enum=disabled;best-effort;strict-local
type DataLocality string

const (
	DataLocalityDisabled    = DataLocality("disabled")
	DataLocalityBestEffort  = DataLocality("best-effort")
	DataLocalityStrictLocal = DataLocality("strict-local")
)

// +kubebuilder:validation:Enum=rwo;rwop;rwx
type AccessMode string

const (
	AccessModeReadWriteOnce    = AccessMode("rwo")
	AccessModeReadWriteOncePod = AccessMode("rwop")
	AccessModeReadWriteMany    = AccessMode("rwx")
)

// +kubebuilder:validation:Enum=ignored;disabled;least-effort;best-effort
type ReplicaAutoBalance string

const (
	ReplicaAutoBalanceIgnored     = ReplicaAutoBalance("ignored")
	ReplicaAutoBalanceDisabled    = ReplicaAutoBalance("disabled")
	ReplicaAutoBalanceLeastEffort = ReplicaAutoBalance("least-effort")
	ReplicaAutoBalanceBestEffort  = ReplicaAutoBalance("best-effort")
)

// +kubebuilder:validation:Enum=ignored;disabled;enabled
type UnmapMarkSnapChainRemoved string

const (
	UnmapMarkSnapChainRemovedIgnored  = UnmapMarkSnapChainRemoved("ignored")
	UnmapMarkSnapChainRemovedDisabled = UnmapMarkSnapChainRemoved("disabled")
	UnmapMarkSnapChainRemovedEnabled  = UnmapMarkSnapChainRemoved("enabled")
)

type VolumeOfflineRebuilding string

const (
	VolumeOfflineRebuildingEnabled  = VolumeOfflineRebuilding("enabled")
	VolumeOfflineRebuildingDisabled = VolumeOfflineRebuilding("disabled")
	VolumeOfflineRebuildingIgnored  = VolumeOfflineRebuilding("ignored")
)

type VolumeCloneState string

const (
	VolumeCloneStateEmpty                        = VolumeCloneState("")
	VolumeCloneStateInitiated                    = VolumeCloneState("initiated")
	VolumeCloneStateCopyCompletedAwaitingHealthy = VolumeCloneState("copy-completed-awaiting-healthy")
	VolumeCloneStateCompleted                    = VolumeCloneState("completed")
	VolumeCloneStateFailed                       = VolumeCloneState("failed")
)

// VolumeSwitchoverState describes the progress of a v2 engine live switchover.
type VolumeSwitchoverState string

const (
	VolumeSwitchoverStateEmpty         = VolumeSwitchoverState("")
	VolumeSwitchoverStatePreparing     = VolumeSwitchoverState("preparing")
	VolumeSwitchoverStateSwitchingOver = VolumeSwitchoverState("switching-over")
	VolumeSwitchoverStateFinalizing    = VolumeSwitchoverState("finalizing")
	VolumeSwitchoverStateReverting     = VolumeSwitchoverState("reverting")
)

type VolumeCloneStatus struct {
	// +optional
	SourceVolume string `json:"sourceVolume"`
	// +optional
	Snapshot string `json:"snapshot"`
	// +optional
	State VolumeCloneState `json:"state"`
	// +optional
	AttemptCount int `json:"attemptCount"`
	// +optional
	NextAllowedAttemptAt string `json:"nextAllowedAttemptAt"`
}

const (
	VolumeConditionTypeScheduled                = "Scheduled"
	VolumeConditionTypeRestore                  = "Restore"
	VolumeConditionTypeTooManySnapshots         = "TooManySnapshots"
	VolumeConditionTypeWaitForBackingImage      = "WaitForBackingImage"
	VolumeConditionTypeBackingImageIncompatible = "BackingImageIncompatible"
	VolumeConditionTypeOfflineRebuilding        = "OfflineRebuilding"
	VolumeConditionTypeEndpointNetworkReady     = "EndpointNetworkReady"
	// VolumeConditionTypeUnreservedSharedAccess is true if a shared block
	// volume is available on multiple nodes without an NVMe reservation held.
	VolumeConditionTypeUnreservedSharedAccess = "UnreservedSharedAccess"
)

const (
	VolumeConditionReasonReplicaSchedulingFailure            = "ReplicaSchedulingFailure"
	VolumeConditionReasonLocalReplicaSchedulingFailure       = "LocalReplicaSchedulingFailure"
	VolumeConditionReasonWaitingForVolumeAntiAffinityFromPod = "WaitingForVolumeAntiAffinityFromPod"
	VolumeConditionReasonShardSchedulingFailure              = "ShardSchedulingFailure"
	VolumeConditionReasonRestoreInProgress                   = "RestoreInProgress"
	VolumeConditionReasonRestoreFailure                      = "RestoreFailure"
	VolumeConditionReasonTooManySnapshots                    = "TooManySnapshots"
	VolumeConditionReasonWaitForBackingImageFailed           = "GetBackingImageFailed"
	VolumeConditionReasonWaitForBackingImageWaiting          = "Waiting"
	VolumeConditionReasonBackingImageVirtualSizeTooLarge     = "BackingImageVirtualSizeTooLarge"
	VolumeConditionReasonOfflineRebuildingInProgress         = "OfflineRebuildingInProgress"
	VolumeConditionReasonNetworkAttachmentFailed             = "NetworkAttachmentFailed"
	VolumeConditionReasonShareManagerNotRunning              = "ShareManagerNotRunning"
	VolumeConditionReasonEndpointNetworkSettingNotApplied    = "EndpointNetworkSettingNotApplied"
	VolumeConditionReasonNoReservation                       = "NoReservation"
)

type SnapshotDataIntegrity string

const (
	SnapshotDataIntegrityIgnored   = SnapshotDataIntegrity("ignored")
	SnapshotDataIntegrityDisabled  = SnapshotDataIntegrity("disabled")
	SnapshotDataIntegrityEnabled   = SnapshotDataIntegrity("enabled")
	SnapshotDataIntegrityFastCheck = SnapshotDataIntegrity("fast-check")
)

// +kubebuilder:validation:Enum=ignored;enabled;disabled
type RestoreVolumeRecurringJobType string

const (
	RestoreVolumeRecurringJobDefault  = RestoreVolumeRecurringJobType("ignored")
	RestoreVolumeRecurringJobEnabled  = RestoreVolumeRecurringJobType("enabled")
	RestoreVolumeRecurringJobDisabled = RestoreVolumeRecurringJobType("disabled")
)

// +kubebuilder:validation:Enum=ignored;enabled;disabled
type ReplicaSoftAntiAffinity string

const (
	ReplicaSoftAntiAffinityDefault  = ReplicaSoftAntiAffinity("ignored")
	ReplicaSoftAntiAffinityEnabled  = ReplicaSoftAntiAffinity("enabled")
	ReplicaSoftAntiAffinityDisabled = ReplicaSoftAntiAffinity("disabled")
)

// +kubebuilder:validation:Enum=ignored;enabled;disabled
type ReplicaZoneSoftAntiAffinity string

const (
	ReplicaZoneSoftAntiAffinityDefault  = ReplicaZoneSoftAntiAffinity("ignored")
	ReplicaZoneSoftAntiAffinityEnabled  = ReplicaZoneSoftAntiAffinity("enabled")
	ReplicaZoneSoftAntiAffinityDisabled = ReplicaZoneSoftAntiAffinity("disabled")
)

// +kubebuilder:validation:Enum=ignored;enabled;disabled
type ReplicaDiskSoftAntiAffinity string

const (
	ReplicaDiskSoftAntiAffinityDefault  = ReplicaDiskSoftAntiAffinity("ignored")
	ReplicaDiskSoftAntiAffinityEnabled  = ReplicaDiskSoftAntiAffinity("enabled")
	ReplicaDiskSoftAntiAffinityDisabled = ReplicaDiskSoftAntiAffinity("disabled")
)

// +kubebuilder:validation:Enum=ignored;enabled;disabled
type FreezeFilesystemForSnapshot string

const (
	FreezeFilesystemForSnapshotDefault  = FreezeFilesystemForSnapshot("ignored")
	FreezeFilesystemForSnapshotEnabled  = FreezeFilesystemForSnapshot("enabled")
	FreezeFilesystemForSnapshotDisabled = FreezeFilesystemForSnapshot("disabled")
)

// +kubebuilder:validation:Enum="";enabled;disabled
type VolumeAntiAffinity string

const (
	VolumeAntiAffinityEnabled  = VolumeAntiAffinity("enabled")
	VolumeAntiAffinityDisabled = VolumeAntiAffinity("disabled")
)

type DataEngineType string

const (
	DataEngineTypeV1    = DataEngineType("v1")
	DataEngineTypeV2    = DataEngineType("v2")
	DataEngineTypeLocal = DataEngineType("local")
	DataEngineTypeAll   = DataEngineType("all")
)

// +kubebuilder:validation:Enum=thick;thin
type ProvisioningMode string

const (
	ProvisioningModeThick = ProvisioningMode("thick")
	ProvisioningModeThin  = ProvisioningMode("thin")
)

type KubernetesStatus struct {
	// +optional
	PVName string `json:"pvName"`
	// +optional
	PVStatus string `json:"pvStatus"`
	// determine if PVC/Namespace is history or not
	// +optional
	Namespace string `json:"namespace"`
	// +optional
	PVCName string `json:"pvcName"`
	// +optional
	LastPVCRefAt string `json:"lastPVCRefAt"`
	// determine if Pod/Workload is history or not
	// +optional
	// +nullable
	WorkloadsStatus []WorkloadStatus `json:"workloadsStatus"`
	// +optional
	LastPodRefAt string `json:"lastPodRefAt"`
}

type WorkloadStatus struct {
	// +optional
	PodName string `json:"podName"`
	// +optional
	PodStatus string `json:"podStatus"`
	// +optional
	WorkloadName string `json:"workloadName"`
	// +optional
	WorkloadType string `json:"workloadType"`
}

// VolumeTopologyTerm is one failure domain a volume's replicas may be
// scheduled in. A node satisfies the term when its zone and region match the
// non-empty fields.
type VolumeTopologyTerm struct {
	// +optional
	Zone string `json:"zone"`
	// +optional
	Region string `json:"region"`
}

// VolumeAntiAffinityTerm is a node-level spreading rule inherited from a pod.
// Volumes of different pods that carry the same term are related.
type VolumeAntiAffinityTerm struct {
	// Namespaces the rule applies to, sorted.
	// +optional
	Namespaces []string `json:"namespaces,omitempty"`
	// LabelSelector of the rule, with matchLabelKeys and mismatchLabelKeys
	// merged.
	// +optional
	LabelSelector *metav1.LabelSelector `json:"labelSelector,omitempty"`
}

// InheritedVolumeAntiAffinity holds the terms inherited from the pod that uses
// the volume. Longhorn maintains it and replaces it as a whole whenever it
// inherits from the pod.
type InheritedVolumeAntiAffinity struct {
	// Pod is the namespace/name of the pod the terms are inherited from.
	// +optional
	Pod string `json:"pod,omitempty"`
	// RequiredTerms exclude the nodes that hold a replica of a related volume.
	// +optional
	RequiredTerms []VolumeAntiAffinityTerm `json:"requiredTerms,omitempty"`
	// PreferredTerms rank first the nodes that hold the fewest replicas of
	// related volumes.
	// +optional
	PreferredTerms []VolumeAntiAffinityTerm `json:"preferredTerms,omitempty"`
	// PendingInheritance holds replica scheduling until the terms are
	// inherited from the pod. It is internal: only the CSI driver sets it, at
	// creation. Setting volumeAntiAffinity to disabled ends the hold.
	// +optional
	PendingInheritance bool `json:"pendingInheritance,omitempty"`
}

// VolumeSpec defines the desired state of the Longhorn volume
type VolumeSpec struct {
	// +kubebuilder:validation:Type=string
	// +optional
	Size int64 `json:"size,string"`
	// +optional
	Frontend VolumeFrontend `json:"frontend"`
	// ublkQueueDepth controls the depth of each queue for ublk frontend.
	// +optional
	UblkQueueDepth int `json:"ublkQueueDepth,omitempty"`
	// ublkNumberOfQueue controls the number of queues for ublk frontend.
	// +optional
	UblkNumberOfQueue int `json:"ublkNumberOfQueue,omitempty"`
	// nvmeTcpNrIoQueues limits the number of I/O queues the kernel initiator
	// creates when connecting the blockdev frontend over NVMe-TCP.
	// 0 means inheriting the global setting default-nvme-tcp-nr-io-queues.
	// Takes effect on (re)attach.
	// +optional
	NvmeTcpNrIoQueues int `json:"nvmeTcpNrIoQueues,omitempty"`
	// +optional
	FromBackup string `json:"fromBackup"`
	// +optional
	RestoreVolumeRecurringJob RestoreVolumeRecurringJobType `json:"restoreVolumeRecurringJob"`
	// +optional
	DataSource VolumeDataSource `json:"dataSource"`
	// +optional
	CloneMode CloneMode `json:"cloneMode,omitempty"`
	// +optional
	DataLocality DataLocality `json:"dataLocality"`
	// +optional
	StaleReplicaTimeout int `json:"staleReplicaTimeout"`
	// nodeID defines the node where the volume is attached (where the frontend initiator runs).
	// +optional
	NodeID string `json:"nodeID"`
	// engineNodeID defines the node where the backend engine (target) runs.
	// If empty, falls back to NodeID.
	// +optional
	EngineNodeID string `json:"engineNodeID"`
	// +optional
	MigrationNodeID string `json:"migrationNodeID"`
	// +optional
	Image string `json:"image"`
	// +optional
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="BackingImage is immutable"
	BackingImage string `json:"backingImage"`
	// +optional
	Standby bool `json:"Standby"`
	// +optional
	DiskSelector []string `json:"diskSelector"`
	// +optional
	NodeSelector []string `json:"nodeSelector"`
	// TopologyRequirement lists the failure domains the volume's replicas must
	// be scheduled in, derived from the CSI accessible topology at creation -
	// the same failure domains as the PV nodeAffinity terms (a node must match
	// at least one term). Empty means unconstrained.
	// +optional
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="TopologyRequirement is immutable"
	TopologyRequirement []VolumeTopologyTerm `json:"topologyRequirement"`
	// VolumeAntiAffinity keeps the replicas of this volume off the nodes that
	// hold replicas of related volumes, using the terms inherited from the pod.
	// Empty means disabled.
	// +optional
	VolumeAntiAffinity VolumeAntiAffinity `json:"volumeAntiAffinity"`
	// InheritedVolumeAntiAffinity is maintained by Longhorn and is not meant to
	// be set by users. Longhorn replaces it with the terms of the pod while the
	// volume's PVC is bound and used by one pod. On a volume without a PVC,
	// Longhorn never writes or clears it, so a value set by hand still takes
	// part in replica scheduling.
	// +optional
	// +nullable
	InheritedVolumeAntiAffinity *InheritedVolumeAntiAffinity `json:"inheritedVolumeAntiAffinity,omitempty"`
	// +optional
	DisableFrontend bool `json:"disableFrontend"`
	// +optional
	RevisionCounterDisabled bool `json:"revisionCounterDisabled"`
	// +optional
	UnmapMarkSnapChainRemoved UnmapMarkSnapChainRemoved `json:"unmapMarkSnapChainRemoved"`
	// Replica soft anti affinity of the volume. Set enabled to allow replicas to be scheduled on the same node.
	// +optional
	ReplicaSoftAntiAffinity ReplicaSoftAntiAffinity `json:"replicaSoftAntiAffinity"`
	// Replica zone soft anti affinity of the volume. Set enabled to allow replicas to be scheduled in the same zone.
	// +optional
	ReplicaZoneSoftAntiAffinity ReplicaZoneSoftAntiAffinity `json:"replicaZoneSoftAntiAffinity"`
	// Replica disk soft anti affinity of the volume. Set enabled to allow replicas to be scheduled in the same disk.
	// +optional
	ReplicaDiskSoftAntiAffinity ReplicaDiskSoftAntiAffinity `json:"replicaDiskSoftAntiAffinity"`
	// +optional
	LastAttachedBy string `json:"lastAttachedBy"`
	// +optional
	AccessMode AccessMode `json:"accessMode"`
	// +optional
	Migratable bool `json:"migratable"`
	// EndpointNetwork is the NAD (<namespace>/<name>) the share manager of this RWX volume serves NFS on.
	// Empty means the endpoint-network-for-rwx-volume setting applies.
	// +optional
	EndpointNetwork string `json:"endpointNetwork"`
	// +optional
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="Encrypted is immutable"
	Encrypted bool `json:"encrypted"`
	// sharedBlock allows the RWX block volume to be attached to multiple nodes at
	// the same time. A single engine serves the engine frontends on all attached
	// nodes, so they share one NVMe reservation state. Only supported by the v2
	// data engine.
	// +optional
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="SharedBlock is immutable"
	SharedBlock bool `json:"sharedBlock"`
	// +optional
	NumberOfReplicas int `json:"numberOfReplicas"`
	// +optional
	ReplicaAutoBalance ReplicaAutoBalance `json:"replicaAutoBalance"`
	// +kubebuilder:validation:Enum=ignored;disabled;enabled;fast-check
	// +optional
	SnapshotDataIntegrity SnapshotDataIntegrity `json:"snapshotDataIntegrity"`
	// +kubebuilder:validation:Enum=none;lz4;gzip
	// +optional
	BackupCompressionMethod BackupCompressionMethod `json:"backupCompressionMethod"`
	// BackupBlockSize indicate the block size to create backups. The block size is immutable.
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:Enum="2097152";"16777216"
	// +optional
	BackupBlockSize int64 `json:"backupBlockSize,string"`
	// +kubebuilder:validation:Enum=v1;v2;local
	// +optional
	DataEngine DataEngineType `json:"dataEngine"`
	// ProvisioningMode records the immutable allocation mode of the volume's storage. Only the local data engine uses it today, where it selects a thick or thin LVM logical volume.
	// It is empty for v1 and v2 volumes.
	// +optional
	ProvisioningMode ProvisioningMode `json:"provisioningMode,omitempty"`
	// +optional
	SnapshotMaxCount int `json:"snapshotMaxCount"`
	// +kubebuilder:validation:Type=string
	// +optional
	SnapshotMaxSize int64 `json:"snapshotMaxSize,string"`
	// Setting that freezes the filesystem on the root partition before a snapshot is created.
	// +optional
	FreezeFilesystemForSnapshot FreezeFilesystemForSnapshot `json:"freezeFilesystemForSnapshot"`
	// The backup target name that the volume will be backed up to or is synced.
	// +optional
	BackupTargetName string `json:"backupTargetName"`
	// +kubebuilder:validation:Enum=ignored;disabled;enabled
	// Specifies whether Longhorn should rebuild replicas while the detached volume is degraded.
	// - ignored: Use the global setting for offline replica rebuilding.
	// - enabled: Enable offline rebuilding for this volume, regardless of the global setting.
	// - disabled: Disable offline rebuilding for this volume, regardless of the global setting
	// +optional
	OfflineRebuilding VolumeOfflineRebuilding `json:"offlineRebuilding"`
	// ReplicaRebuildingBandwidthLimit controls the maximum write bandwidth (in megabytes per second) allowed on the destination replica during the rebuilding process. Set this value to 0 to disable bandwidth limiting.
	// +kubebuilder:validation:Minimum=0
	// +optional
	ReplicaRebuildingBandwidthLimit int64 `json:"replicaRebuildingBandwidthLimit"`
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=5
	// RebuildConcurrentSyncLimit controls the maximum number of file synchronization operations that can run
	// concurrently during a single replica rebuild.
	// When set to 0, it means following the global setting.
	RebuildConcurrentSyncLimit int `json:"rebuildConcurrentSyncLimit"`

	// +optional
	// SnapshotHashingRequestedAt is the RFC3339 timestamp (e.g., "2026-03-16T10:30:00Z") when an on-demand snapshot checksum calculation is requested.
	// When this value is set and is later than LastOnDemandSnapshotHashingCompleteAt, the system will calculate checksums
	// for all user snapshots.
	//
	// If SnapshotHashingRequestedAt differs from LastOnDemandSnapshotHashingCompleteAt, it indicates that a hashing request
	// is still in progress, and a new request will be rejected.
	SnapshotHashingRequestedAt string `json:"snapshotHashingRequestedAt,omitempty"` // +optional

	// DataLayout declares the user's intended data layout (topology type, protection mode, and EC parameters).
	// The entire struct is immutable after creation.
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="DataLayout is immutable"
	// +optional
	DataLayout VolumeDataLayout `json:"dataLayout,omitempty"`
}

// VolumeStatus defines the observed state of the Longhorn volume
type VolumeStatus struct {
	// +optional
	OwnerID string `json:"ownerID"`
	// +optional
	State VolumeState `json:"state"`
	// +optional
	Robustness VolumeRobustness `json:"robustness"`
	// +optional
	CurrentNodeID string `json:"currentNodeID"`
	// the node that the engine (target) is currently running on.
	// +optional
	CurrentEngineNodeID string `json:"currentEngineNodeID"`
	// frontendNodeIDs lists the nodes a shared block volume is currently
	// available on, i.e., the nodes with a running engine frontend.
	// +optional
	// +nullable
	FrontendNodeIDs []string `json:"frontendNodeIDs"`
	// reservation is the NVMe reservation state of a shared block volume that
	// persists through power loss. It is synced from the engine, and restored
	// to the engine when the engine moves to another node.
	// +optional
	// +nullable
	Reservation *VolumeReservation `json:"reservation"`
	// +optional
	CurrentImage string `json:"currentImage"`
	// +optional
	KubernetesStatus KubernetesStatus `json:"kubernetesStatus"`
	// +optional
	// +nullable
	Conditions []Condition `json:"conditions"`
	// +optional
	LastBackup string `json:"lastBackup"`
	// +optional
	LastBackupAt string `json:"lastBackupAt"`
	// the node that this volume is currently migrating to
	// +optional
	CurrentMigrationNodeID string `json:"currentMigrationNodeID"`
	// +optional
	FrontendDisabled bool `json:"frontendDisabled"`
	// +optional
	RestoreRequired bool `json:"restoreRequired"`
	// +optional
	RestoreInitiated bool `json:"restoreInitiated"`
	// +optional
	CloneStatus VolumeCloneStatus `json:"cloneStatus"`
	// +optional
	RemountRequestedAt string `json:"remountRequestedAt"`
	// +optional
	ExpansionRequired bool `json:"expansionRequired"`
	// +optional
	IsStandby bool `json:"isStandby"`
	// +optional
	ActualSize int64 `json:"actualSize"`
	// +optional
	LastDegradedAt string `json:"lastDegradedAt"`
	// +optional
	LastAutoSalvagedAt string `json:"lastAutoSalvagedAt"`
	// +optional
	ShareEndpoint string `json:"shareEndpoint"`
	// +optional
	ShareState ShareManagerState `json:"shareState"`
	// EndpointNetwork is the NAD (<namespace>/<name>) the share manager pod of this RWX volume is on,
	// or will be on when it starts. Empty means the cluster network.
	// +optional
	EndpointNetwork string `json:"endpointNetwork"`
	// +optional
	// LastOnDemandSnapshotHashingCompleteAt is the RFC3339 timestamp (e.g., "2026-03-16T10:30:00Z") when the
	// most recent on-demand snapshot checksum calculation completed.
	// When this value matches SnapshotHashingRequestedAt, the requested on-demand checksum calculation is considered complete.
	LastOnDemandSnapshotHashingCompleteAt string `json:"lastOnDemandSnapshotHashingCompleteAt,omitempty"`
	// SwitchoverState describes the current progress of a v2 engine live switchover.
	// Empty when no switchover is in progress.
	// +optional
	SwitchoverState VolumeSwitchoverState `json:"switchoverState"`
}

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
// +kubebuilder:resource:shortName=lhv
// +kubebuilder:subresource:status
// +kubebuilder:storageversion
// +kubebuilder:printcolumn:name="Data Engine",type=string,JSONPath=`.spec.dataEngine`,description="The data engine of the volume"
// +kubebuilder:printcolumn:name="State",type=string,JSONPath=`.status.state`,description="The state of the volume"
// +kubebuilder:printcolumn:name="Robustness",type=string,JSONPath=`.status.robustness`,description="The robustness of the volume"
// +kubebuilder:printcolumn:name="Scheduled",type=string,JSONPath=`.status.conditions[?(@.type=='Schedulable')].status`,description="The scheduled condition of the volume"
// +kubebuilder:printcolumn:name="Size",type=string,JSONPath=`.spec.size`,description="The size of the volume"
// +kubebuilder:printcolumn:name="Node",type=string,JSONPath=`.status.currentNodeID`,description="The node that the volume is currently attaching to"
// +kubebuilder:printcolumn:name="Switchover",type=string,JSONPath=`.status.switchoverState`,description="The engine switchover state",priority=1
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// Volume is where Longhorn stores volume object.
type Volume struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   VolumeSpec   `json:"spec,omitempty"`
	Status VolumeStatus `json:"status,omitempty"`
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// VolumeList is a list of Volumes.
type VolumeList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Volume `json:"items"`
}

// Hub defines the current version (v1beta2) is the storage version
// so mark this as Hub
func (v *Volume) Hub() {}

// VolumeReservationType is the NVMe reservation type held on a shared block
// volume. The values follow the NVMe specification, and
// VolumeReservationTypeNone means no reservation is held.
type VolumeReservationType int

const (
	VolumeReservationTypeNone                           = VolumeReservationType(0)
	VolumeReservationTypeWriteExclusive                 = VolumeReservationType(1)
	VolumeReservationTypeExclusiveAccess                = VolumeReservationType(2)
	VolumeReservationTypeWriteExclusiveRegistrantsOnly  = VolumeReservationType(3)
	VolumeReservationTypeExclusiveAccessRegistrantsOnly = VolumeReservationType(4)
	VolumeReservationTypeWriteExclusiveAllRegistrants   = VolumeReservationType(5)
	VolumeReservationTypeExclusiveAccessAllRegistrants  = VolumeReservationType(6)
)

// VolumeReservation is the NVMe reservation state of a shared block volume that
// persists through power loss.
type VolumeReservation struct {
	// epoch identifies the generation of the state. It increases when the
	// engine moves to another node.
	// +optional
	Epoch int64 `json:"epoch"`
	// nodeID is the node of the engine of this epoch.
	// +optional
	NodeID string `json:"nodeID"`
	// type is the reservation type (1 to 6), or 0 if there is no reservation.
	// +optional
	Type VolumeReservationType `json:"type"`
	// holderKey is the reservation key of the holder in hexadecimal.
	// +optional
	HolderKey string `json:"holderKey"`
	// holderHostID is the NVMe host identifier of the holder.
	// +optional
	HolderHostID string `json:"holderHostID"`
	// registrants are the hosts registered to the reservation. It is empty if
	// no host requested persistence.
	// +optional
	// +nullable
	Registrants []VolumeReservationRegistrant `json:"registrants"`
}

type VolumeReservationRegistrant struct {
	// key is the reservation key of the registrant in hexadecimal.
	// +optional
	Key string `json:"key"`
	// hostID is the NVMe host identifier of the registrant.
	// +optional
	HostID string `json:"hostID"`
}
