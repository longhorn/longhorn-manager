package v1beta2

import metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

const (
	NodeConditionTypeReady               = "Ready"
	NodeConditionTypeMountPropagation    = "MountPropagation"
	NodeConditionTypeMultipathd          = "Multipathd"
	NodeConditionTypeKernelModulesLoaded = "KernelModulesLoaded"
	NodeConditionTypeRequiredPackages    = "RequiredPackages"
	NodeConditionTypeNFSClientInstalled  = "NFSClientInstalled"
	NodeConditionTypeSchedulable         = "Schedulable"
	NodeConditionTypeHugePagesAvailable  = "HugePagesAvailable"
	NodeConditionTypeV2InitiatorOnly     = "V2InitiatorOnly"
)

const (
	NodeConditionReasonManagerPodDown            = "ManagerPodDown"
	NodeConditionReasonManagerPodMissing         = "ManagerPodMissing"
	NodeConditionReasonKubernetesNodeGone        = "KubernetesNodeGone"
	NodeConditionReasonKubernetesNodeNotReady    = "KubernetesNodeNotReady"
	NodeConditionReasonKubernetesNodePressure    = "KubernetesNodePressure"
	NodeConditionReasonUnknownNodeConditionTrue  = "UnknownNodeConditionTrue"
	NodeConditionReasonNoMountPropagationSupport = "NoMountPropagationSupport"
	NodeConditionReasonMultipathdIsRunning       = "MultipathdIsRunning"
	NodeConditionReasonUnknownOS                 = "UnknownOS"
	NodeConditionReasonNamespaceExecutorErr      = "NamespaceExecutorErr"
	NodeConditionReasonKernelModulesNotLoaded    = "KernelModulesNotLoaded"
	NodeConditionReasonPackagesNotInstalled      = "PackagesNotInstalled"
	NodeConditionReasonCheckKernelConfigFailed   = "CheckKernelConfigFailed"
	NodeConditionReasonNFSClientIsNotFound       = "NFSClientIsNotFound"
	NodeConditionReasonNFSClientIsMisconfigured  = "NFSClientIsMisconfigured"
	NodeConditionReasonKubernetesNodeCordoned    = "KubernetesNodeCordoned"
	NodeConditionReasonHugePagesNotConfigured    = "HugePagesNotConfigured"
	NodeConditionReasonInsufficientHugePages     = "InsufficientHugePages"
	NodeConditionReasonV2TargetsRemaining        = "V2TargetsRemaining"
)

const (
	DiskConditionTypeSchedulable         = "Schedulable"
	DiskConditionTypeReady               = "Ready"
	DiskConditionTypeError               = "Error"
	DiskConditionTypeHealthDataCollected = "HealthDataCollected"
)

const (
	DiskConditionReasonDiskPressure           = "DiskPressure"
	DiskConditionReasonDiskFilesystemChanged  = "DiskFilesystemChanged"
	DiskConditionReasonNoDiskInfo             = "NoDiskInfo"
	DiskConditionReasonDiskNotReady           = "DiskNotReady"
	DiskConditionReasonDiskServiceUnreachable = "DiskServiceUnreachable"
	DiskConditionReasonNodeNotReady           = "NodeNotReady"

	DiskConditionReasonHealthDataCollectionFailed = "HealthDataCollectionFailed"
)

const (
	ErrorReplicaScheduleInsufficientStorage               = "insufficient storage"
	ErrorReplicaScheduleDiskNotFound                      = "disk not found"
	ErrorReplicaScheduleDiskUnavailable                   = "disks are unavailable"
	ErrorReplicaScheduleDiskUnhealthy                     = "disks are reported as failed by disk health monitoring"
	ErrorReplicaScheduleTagsNotFulfilled                  = "tags not fulfilled"
	ErrorReplicaScheduleNodeNotFound                      = "node not found"
	ErrorReplicaScheduleNodeUnavailable                   = "nodes are unavailable"
	ErrorReplicaScheduleEngineImageNotReady               = "none of the node candidates contains a ready engine image"
	ErrorReplicaScheduleLocalInstanceManagerNotReady      = "none of the node candidates runs a ready local instance manager; the local data engine serves volumes only on nodes with an lvm disk"
	ErrorReplicaScheduleHardNodeAffinityNotSatisfied      = "hard affinity cannot be satisfied"
	ErrorReplicaScheduleTopologyNotSatisfied              = "topology requirement cannot be satisfied"
	ErrorReplicaScheduleVolumeAntiAffinityNotSatisfied    = "volume anti-affinity cannot be satisfied"
	ErrorReplicaScheduleVolumeAntiAffinityPending         = "waiting for volume anti-affinity terms from the pod"
	ErrorReplicaScheduleLinkedCloneNotSatisfied           = "linked clone replica cannot be satisfied"
	ErrorReplicaScheduleSchedulingFailed                  = "replica scheduling failed"
	ErrorReplicaScheduleUnusedFailedReplicaIsNotSupported = "unused failed replica is not supported"
	ErrorReplicaScheduleReplicaAlreadyScheduled           = "replica already scheduled"
	ErrorReplicaScheduleLonghornClientOperationFailed     = "longhorn client operation failed"
	ErrorReplicaScheduleIncompatibleVolumeSize            = "incompatible volume size"
)

type CPUManagerPolicy string

const (
	CPUManagerPolicyStatic  CPUManagerPolicy = "static"
	CPUManagerPolicyNone    CPUManagerPolicy = "none"
	CPUManagerPolicyUnknown CPUManagerPolicy = "unknown"
)

type DiskType string

const (
	// DiskTypeFilesystem is the disk type for storing v1 replica directories
	DiskTypeFilesystem = DiskType("filesystem")
	// DiskTypeBlock is the disk type for storing v2 replica logical volumes
	DiskTypeBlock = DiskType("block")
	// DiskTypeLVM is the disk type for storing local data engine logical volumes
	DiskTypeLVM = DiskType("lvm")
)

type DiskDriver string

const (
	DiskDriverNone = DiskDriver("")
	DiskDriverAuto = DiskDriver("auto")
	DiskDriverAio  = DiskDriver("aio")
	DiskDriverNvme = DiskDriver("nvme")
)

type SnapshotCheckStatus struct {
	// +optional
	LastPeriodicCheckedAt metav1.Time `json:"lastPeriodicCheckedAt"`
}

type HealthDataSource string

const (
	HealthDataSourceSMART HealthDataSource = "SMART"
	HealthDataSourceSPDK  HealthDataSource = "SPDK"
)

type HealthDataHealthStatus string

const (
	HealthDataStatusFailed  HealthDataHealthStatus = "FAILED"
	HealthDataStatusPassed  HealthDataHealthStatus = "PASSED"
	HealthDataStatusUnknown HealthDataHealthStatus = "UNKNOWN"
	HealthDataStatusWarning HealthDataHealthStatus = "WARNING"
)

type HealthData struct {
	// +kubebuilder:validation:Enum=SMART;SPDK
	// +optional
	Source HealthDataSource `json:"source,omitempty"`
	// +optional
	ModelName string `json:"modelName,omitempty"`
	// +optional
	SerialNumber string `json:"serialNumber,omitempty"`
	// +optional
	FirmwareVersion string `json:"firmwareVersion,omitempty"`
	// +optional
	Capacity uint64 `json:"capacity,omitempty"`
	// +kubebuilder:validation:Enum=FAILED;PASSED;UNKNOWN;WARNING
	// +optional
	HealthStatus HealthDataHealthStatus `json:"healthStatus,omitempty"`
	// +optional
	DiskName string `json:"diskName,omitempty"`
	// +optional
	DiskType string `json:"diskType,omitempty"`
	// +optional
	Temperature uint8 `json:"temperature,omitempty"`
	// +optional
	Attributes []*HealthAttribute `json:"attributes,omitempty"`
}

type HealthAttribute struct {
	// +optional
	ID uint16 `json:"id,omitempty"`
	// +optional
	Name string `json:"name"`
	// +optional
	Value uint16 `json:"value,omitempty"`
	// +optional
	Worst uint16 `json:"worst,omitempty"`
	// +optional
	Threshold uint16 `json:"threshold,omitempty"`
	// +optional
	RawValue uint64 `json:"rawValue"`
	// +optional
	RawString string `json:"rawString,omitempty"`
	// +optional
	WhenFailed string `json:"whenFailed,omitempty"`
}

type DiskSpec struct {
	// +kubebuilder:validation:Enum=filesystem;block;lvm
	// +optional
	Type DiskType `json:"diskType"`
	// Path is the mount point of a filesystem disk, the block device of a
	// block disk, or, for an lvm disk, the block devices to make a volume
	// group from (separated by ";"). The path of an lvm disk cannot change
	// once set.
	// +optional
	Path string `json:"path"`
	// +kubebuilder:validation:Enum="";auto;aio;nvme
	// +optional
	DiskDriver DiskDriver `json:"diskDriver"`
	// ProvisioningMode is the immutable allocation mode of an lvm disk's
	// storage: thick (the default) or thin. A thin lvm disk's volume group
	// carries the thin pool its replicas allocate from, and local volumes
	// are scheduled onto disks of their own mode.
	// It is empty for filesystem and block disks.
	// +optional
	ProvisioningMode ProvisioningMode `json:"provisioningMode,omitempty"`
	// +optional
	AllowScheduling bool `json:"allowScheduling"`
	// +optional
	EvictionRequested bool `json:"evictionRequested"`
	// +optional
	StorageReserved int64 `json:"storageReserved"`
	// +optional
	Tags []string `json:"tags"`
}

type DiskStatus struct {
	// +optional
	// +nullable
	Conditions []Condition `json:"conditions"`
	// +optional
	StorageAvailable int64 `json:"storageAvailable"`
	// +optional
	StorageScheduled int64 `json:"storageScheduled"`
	// +optional
	StorageMaximum int64 `json:"storageMaximum"`
	// +optional
	// +nullable
	ScheduledReplica map[string]int64 `json:"scheduledReplica"`
	// +optional
	// +nullable
	ScheduledBackingImage map[string]int64 `json:"scheduledBackingImage"`
	// +optional
	DiskUUID string `json:"diskUUID"`
	// +optional
	DiskName string `json:"diskName"`
	// +optional
	DiskPath string `json:"diskPath"`
	// +optional
	Type DiskType `json:"diskType"`
	// +optional
	DiskDriver DiskDriver `json:"diskDriver"`
	// +optional
	FSType string `json:"filesystemType"`
	// +optional
	InstanceManagerName string `json:"instanceManagerName"`
	// +optional
	HealthData map[string]HealthData `json:"healthData,omitempty"`
	// +optional
	HealthDataLastCollectedAt metav1.Time `json:"healthDataLastCollectedAt,omitempty"`
}

// NodeSpec defines the desired state of the Longhorn node
type NodeSpec struct {
	// +optional
	Name string `json:"name"`
	// +optional
	Disks map[string]DiskSpec `json:"disks"`
	// +optional
	AllowScheduling bool `json:"allowScheduling"`
	// +optional
	EvictionRequested bool `json:"evictionRequested"`
	// +optional
	Tags []string `json:"tags"`
	// +optional
	InstanceManagerCPURequest int `json:"instanceManagerCPURequest"`
}

// NodeStatus defines the observed state of the Longhorn node
type NodeStatus struct {
	// +optional
	// +nullable
	Conditions []Condition `json:"conditions"`
	// +optional
	// +nullable
	DiskStatus map[string]*DiskStatus `json:"diskStatus"`
	// +optional
	Region string `json:"region"`
	// +optional
	Zone string `json:"zone"`
	// +optional
	SnapshotCheckStatus SnapshotCheckStatus `json:"snapshotCheckStatus"`
	// +optional
	AutoEvicting bool `json:"autoEvicting"`
	// +optional
	CPUPolicy CPUManagerPolicy `json:"cpuPolicy"`
}

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
// +kubebuilder:resource:shortName=lhn
// +kubebuilder:subresource:status
// +kubebuilder:storageversion
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=='Ready')].status`,description="Indicate whether the node is ready"
// +kubebuilder:printcolumn:name="AllowScheduling",type=boolean,JSONPath=`.spec.allowScheduling`,description="Indicate whether the user disabled/enabled replica scheduling for the node"
// +kubebuilder:printcolumn:name="Schedulable",type=string,JSONPath=`.status.conditions[?(@.type=='Schedulable')].status`,description="Indicate whether Longhorn can schedule replicas on the node"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// Node is where Longhorn stores Longhorn node object.
type Node struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   NodeSpec   `json:"spec,omitempty"`
	Status NodeStatus `json:"status,omitempty"`
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// NodeList is a list of Nodes.
type NodeList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Node `json:"items"`
}

// Hub defines the current version (v1beta2) is the storage version
// so mark this as Hub
func (n *Node) Hub() {}
