package v1beta2

import metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

type InstanceType string

const (
	InstanceTypeEngine         = InstanceType("engine")
	InstanceTypeReplica        = InstanceType("replica")
	InstanceTypeEngineFrontend = InstanceType("engine-frontend") // v2 initiator
	InstanceTypeNone           = InstanceType("")
)

type InstanceManagerState string

const (
	InstanceManagerStateError     = InstanceManagerState("error")
	InstanceManagerStateRunning   = InstanceManagerState("running")
	InstanceManagerStateStopped   = InstanceManagerState("stopped")
	InstanceManagerStateStarting  = InstanceManagerState("starting")
	InstanceManagerStateUpgrading = InstanceManagerState("upgrading")
	InstanceManagerStateUnknown   = InstanceManagerState("unknown")
)

const (
	InstanceManagerConditionTypeNodeReady              = "NodeReady"
	InstanceManagerConditionTypePodReady               = "PodReady"
	InstanceManagerConditionTypeSettingSynced          = "SettingSynced"
	InstanceManagerConditionTypeStorageNetworkAttached = "StorageNetworkAttached"

	InstanceManagerConditionReasonNodeDown          = "Down"
	InstanceManagerConditionReasonNodeUnschedulable = "Unschedulable"

	InstanceManagerConditionReasonPodDeleting  = "Deleting"
	InstanceManagerConditionReasonPodFailed    = "Failed"
	InstanceManagerConditionReasonPodNotFound  = "NotFound"
	InstanceManagerConditionReasonPodRunning   = "Running"
	InstanceManagerConditionReasonPodStarting  = "Starting"
	InstanceManagerConditionReasonPodUpgrading = "Upgrading"

	InstanceManagerConditionReasonSettingNotSynced = "SettingNotSynced"

	InstanceManagerConditionReasonNetworkAttachmentFailed = "NetworkAttachmentFailed"
)

// +kubebuilder:validation:Enum=aio;engine;replica
type InstanceManagerType string

const (
	InstanceManagerTypeAllInOne = InstanceManagerType("aio")
	// Deprecate
	InstanceManagerTypeEngine  = InstanceManagerType("engine")
	InstanceManagerTypeReplica = InstanceManagerType("replica")
)

const (
	InstanceConditionTypeInstanceCreation = "InstanceCreation"
	// InstanceConditionTypeWaitingForInstanceManager is true on an engine frontend left unknown while
	// its initiator-only instance manager is away.
	InstanceConditionTypeWaitingForInstanceManager = "WaitingForInstanceManager"
)

const (
	InstanceConditionReasonInstanceCreationFailure = "InstanceCreationFailure"
)

type InstanceProcess struct {
	// +optional
	Spec InstanceProcessSpec `json:"spec"`
	// +optional
	Status InstanceProcessStatus `json:"status"`
}

type InstanceProcessSpec struct {
	// +optional
	Name string `json:"name"`
	// +optional
	DataEngine DataEngineType `json:"dataEngine"`
}

type InstanceState string

const (
	InstanceStateRunning   = InstanceState("running")
	InstanceStateSuspended = InstanceState("suspended")
	InstanceStateStopped   = InstanceState("stopped")
	InstanceStateError     = InstanceState("error")
	InstanceStateStarting  = InstanceState("starting")
	InstanceStateStopping  = InstanceState("stopping")
	InstanceStateUnknown   = InstanceState("unknown")
	// InstanceStateTerminated indicates the instance is deleted and not found
	InstanceStateTerminated = InstanceState("terminated")
	// InstanceStatePending indicates the V2 instance is known to the instance manager but is not created yet
	InstanceStatePending = InstanceState("pending")
)

type InstanceSpec struct {
	// +optional
	VolumeName string `json:"volumeName"`
	// +kubebuilder:validation:Type=string
	// +optional
	VolumeSize int64 `json:"volumeSize,string"`
	// +optional
	NodeID string `json:"nodeID"`
	// +optional
	Image string `json:"image"`
	// +optional
	DesireState InstanceState `json:"desireState"`
	// +optional
	LogRequested bool `json:"logRequested"`
	// +optional
	SalvageRequested bool `json:"salvageRequested"`
	// +kubebuilder:validation:Enum=v1;v2;local
	// +optional
	DataEngine DataEngineType `json:"dataEngine"`
}

type InstanceStatus struct {
	// +optional
	OwnerID string `json:"ownerID"`
	// +optional
	InstanceManagerName string `json:"instanceManagerName"`
	// +optional
	CurrentState InstanceState `json:"currentState"`
	// +optional
	CurrentImage string `json:"currentImage"`
	// +optional
	IP string `json:"ip"`
	// +optional
	StorageIP string `json:"storageIP"`
	// +optional
	Port int `json:"port"`
	// +optional
	Starting bool `json:"starting"`
	// +optional
	Started bool `json:"started"`
	// +optional
	LogFetched bool `json:"logFetched"`
	// +optional
	SalvageExecuted bool `json:"salvageExecuted"`
	// +optional
	// +nullable
	Conditions []Condition `json:"conditions"`
	// +optional
	UblkID int32 `json:"ublkID,omitempty"`
	// +optional
	UUID string `json:"uuid,omitempty"`
}

type InstanceProcessStatus struct {
	// +optional
	Endpoint string `json:"endpoint"`
	// +optional
	Frontend string `json:"frontend"`
	// +optional
	ActivePath string `json:"activePath,omitempty"`
	// +optional
	PreferredPath string `json:"preferredPath,omitempty"`
	// +optional
	Paths []EngineFrontendNvmeTCPPath `json:"paths,omitempty"`
	// +optional
	ErrorMsg string `json:"errorMsg"`
	//+optional
	//+nullable
	Conditions map[string]bool `json:"conditions"`
	// +optional
	Listen string `json:"listen"`
	// +optional
	PortEnd int32 `json:"portEnd"`
	// +optional
	PortStart int32 `json:"portStart"`
	// +optional
	TargetPortEnd int32 `json:"targetPortEnd"`
	// +optional
	TargetPortStart int32 `json:"targetPortStart"`
	// +optional
	State InstanceState `json:"state"`
	// +optional
	Type InstanceType `json:"type"`
	// +optional
	ResourceVersion int64 `json:"resourceVersion"`
	// +optional
	UblkID int32 `json:"ublkID,omitempty"`
	// +optional
	UUID string `json:"uuid,omitempty"`
}

type V2DataEngineSpec struct {
	// +optional
	CPUMask string `json:"cpuMask"`

	// CPUIsolationEnabled overrides the cluster-wide
	// data-engine-cpu-isolation-enabled setting for this instance manager.
	// "true"  -> pass --enable-irq-affinity and --enable-workqueue-affinity
	//            to start-spdk-tgt (steer host IRQs and unbound kernel
	//            workqueues away from the SPDK reactor CPUs).
	// "false" -> do not pass the flags.
	// ""      -> inherit the global setting value.
	// This field is ignored when interrupt mode is enabled, since the SPDK
	// reactors no longer busy-poll and CPU isolation is always disabled.
	// +optional
	// +kubebuilder:validation:Enum="";"true";"false"
	CPUIsolationEnabled string `json:"cpuIsolationEnabled"`

	// InitiatorOnly runs the instance manager as the v2 initiator of an initiator-only node: its
	// engine frontends connect to engines on other nodes from the host network namespace.
	// The node controller sets it from the node label node.longhorn.io/v2-data-engine-initiator-only
	// while the instance manager has no instance, and the instance manager pod is then recreated.
	// +optional
	InitiatorOnly bool `json:"initiatorOnly"`
}

type DataEngineSpec struct {
	// +optional
	V2 V2DataEngineSpec `json:"v2"`
}

// InstanceManagerSpec defines the desired state of the Longhorn instance manager
type InstanceManagerSpec struct {
	// +optional
	Image string `json:"image"`
	// +optional
	NodeID string `json:"nodeID"`
	// +optional
	Type InstanceManagerType `json:"type"`
	// +optional
	DataEngine DataEngineType `json:"dataEngine"`
	// +optional
	DataEngineSpec DataEngineSpec `json:"dataEngineSpec"`
}

type V2DataEngineStatus struct {
	// +optional
	CPUMask string `json:"cpuMask"`
	// +optional
	CPUCoreNumber int64 `json:"cpuCoreNumber"`

	// InterruptModeEnabled indicates whether the V2 data engine is running in
	// interrupt mode (true) or polling mode (false). Set by Longhorn manager;
	// read-only to users.
	// +optional
	// +kubebuilder:validation:Enum="";"true";"false"
	InterruptModeEnabled string `json:"interruptModeEnabled"`

	// InitiatorOnly is the mode the instance manager pod runs in. It differs from
	// spec.dataEngineSpec.v2.initiatorOnly until the pod is recreated.
	// +optional
	InitiatorOnly bool `json:"initiatorOnly"`
}

type DataEngineStatus struct {
	// +optional
	V2 V2DataEngineStatus `json:"v2"`
}

// InstanceManagerStatus defines the observed state of the Longhorn instance manager
type InstanceManagerStatus struct {
	// +optional
	OwnerID string `json:"ownerID"`
	// +optional
	CurrentState InstanceManagerState `json:"currentState"`
	// +optional
	// +nullable
	Conditions []Condition `json:"conditions"`
	// +optional
	// +nullable
	InstanceEngines map[string]InstanceProcess `json:"instanceEngines,omitempty"`
	// +optional
	// +nullable
	InstanceEngineFrontends map[string]InstanceProcess `json:"instanceEngineFrontends,omitempty"`
	// +optional
	// +nullable
	InstanceReplicas map[string]InstanceProcess `json:"instanceReplicas,omitempty"`
	// +optional
	// +nullable
	InstanceShards map[string]InstanceProcess `json:"instanceShards,omitempty"`
	// +optional
	// +nullable
	InstanceShardGroups map[string]InstanceProcess `json:"instanceShardGroups,omitempty"`
	// +optional
	// +nullable
	BackingImages map[string]BackingImageV2CopyInfo `json:"backingImages"`
	// +optional
	IP string `json:"ip"`
	// +optional
	IPFamily string `json:"ipFamily"`
	// +optional
	APIMinVersion int `json:"apiMinVersion"`
	// +optional
	APIVersion int `json:"apiVersion"`
	// +optional
	ProxyAPIMinVersion int `json:"proxyApiMinVersion"`
	// +optional
	ProxyAPIVersion int `json:"proxyApiVersion"`
	// +optional
	DataEngineStatus DataEngineStatus `json:"dataEngineStatus"`
}

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
// +kubebuilder:resource:shortName=lhim
// +kubebuilder:subresource:status
// +kubebuilder:storageversion
// +kubebuilder:printcolumn:name="Data Engine",type=string,JSONPath=`.spec.dataEngine`,description="The data engine of the instance manager"
// +kubebuilder:printcolumn:name="State",type=string,JSONPath=`.status.currentState`,description="The state of the instance manager"
// +kubebuilder:printcolumn:name="Type",type=string,JSONPath=`.spec.type`,description="The type of the instance manager (engine or replica)"
// +kubebuilder:printcolumn:name="Node",type=string,JSONPath=`.spec.nodeID`,description="The node that the instance manager is running on"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// InstanceManager is where Longhorn stores instance manager object.
type InstanceManager struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   InstanceManagerSpec   `json:"spec,omitempty"`
	Status InstanceManagerStatus `json:"status,omitempty"`
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// InstanceManagerList is a list of InstanceManagers.
type InstanceManagerList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []InstanceManager `json:"items"`
}
