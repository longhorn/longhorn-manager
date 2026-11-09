package api

import (
	"fmt"
	"sort"
	"strconv"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/rancher/go-rancher/api"
	"github.com/rancher/go-rancher/client"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/longhorn/longhorn-manager/controller"
	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/engineapi"
	"github.com/longhorn/longhorn-manager/hookexecutor/snapshothook"
	"github.com/longhorn/longhorn-manager/manager"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

type Empty struct {
	client.Resource
}

type Volume struct {
	client.Resource

	Name                            string                                 `json:"name"`
	Size                            string                                 `json:"size"`
	Frontend                        longhorn.VolumeFrontend                `json:"frontend"`
	DisableFrontend                 bool                                   `json:"disableFrontend"`
	FromBackup                      string                                 `json:"fromBackup"`
	RestoreVolumeRecurringJob       longhorn.RestoreVolumeRecurringJobType `json:"restoreVolumeRecurringJob"`
	DataSource                      longhorn.VolumeDataSource              `json:"dataSource"`
	CloneMode                       longhorn.CloneMode                     `json:"cloneMode"`
	DataLocality                    longhorn.DataLocality                  `json:"dataLocality"`
	StaleReplicaTimeout             int                                    `json:"staleReplicaTimeout"`
	State                           longhorn.VolumeState                   `json:"state"`
	Robustness                      longhorn.VolumeRobustness              `json:"robustness"`
	Image                           string                                 `json:"image"`
	CurrentImage                    string                                 `json:"currentImage"`
	BackingImage                    string                                 `json:"backingImage"`
	Created                         string                                 `json:"created"`
	LastBackup                      string                                 `json:"lastBackup"`
	LastBackupAt                    string                                 `json:"lastBackupAt"`
	LastAttachedBy                  string                                 `json:"lastAttachedBy"`
	Standby                         bool                                   `json:"standby"`
	RestoreRequired                 bool                                   `json:"restoreRequired"`
	RestoreInitiated                bool                                   `json:"restoreInitiated"`
	RevisionCounterDisabled         bool                                   `json:"revisionCounterDisabled"`
	SnapshotDataIntegrity           longhorn.SnapshotDataIntegrity         `json:"snapshotDataIntegrity"`
	UnmapMarkSnapChainRemoved       longhorn.UnmapMarkSnapChainRemoved     `json:"unmapMarkSnapChainRemoved"`
	BackupCompressionMethod         longhorn.BackupCompressionMethod       `json:"backupCompressionMethod"`
	BackupBlockSize                 string                                 `json:"backupBlockSize"`
	ReplicaSoftAntiAffinity         longhorn.ReplicaSoftAntiAffinity       `json:"replicaSoftAntiAffinity"`
	ReplicaZoneSoftAntiAffinity     longhorn.ReplicaZoneSoftAntiAffinity   `json:"replicaZoneSoftAntiAffinity"`
	ReplicaDiskSoftAntiAffinity     longhorn.ReplicaDiskSoftAntiAffinity   `json:"replicaDiskSoftAntiAffinity"`
	DataEngine                      longhorn.DataEngineType                `json:"dataEngine"`
	ProvisioningMode                longhorn.ProvisioningMode              `json:"provisioningMode"`
	SnapshotMaxCount                int                                    `json:"snapshotMaxCount"`
	SnapshotMaxSize                 string                                 `json:"snapshotMaxSize"`
	ReplicaRebuildingBandwidthLimit int64                                  `json:"replicaRebuildingBandwidthLimit"`
	UblkQueueDepth                  int                                    `json:"ublkQueueDepth"`
	UblkNumberOfQueue               int                                    `json:"ublkNumberOfQueue"`
	NvmeTcpNrIoQueues               int                                    `json:"nvmeTcpNrIoQueues"`
	FreezeFilesystemForSnapshot     longhorn.FreezeFilesystemForSnapshot   `json:"freezeFilesystemForSnapshot"`
	BackupTargetName                string                                 `json:"backupTargetName"`
	DataLayout                      longhorn.VolumeDataLayout              `json:"dataLayout"`

	DiskSelector                []string                              `json:"diskSelector"`
	NodeSelector                []string                              `json:"nodeSelector"`
	TopologyRequirement         []longhorn.VolumeTopologyTerm         `json:"topologyRequirement"`
	VolumeAntiAffinity          longhorn.VolumeAntiAffinity           `json:"volumeAntiAffinity"`
	InheritedVolumeAntiAffinity *longhorn.InheritedVolumeAntiAffinity `json:"inheritedVolumeAntiAffinity"`
	RecurringJobSelector        []longhorn.VolumeRecurringJob         `json:"recurringJobSelector"`

	NumberOfReplicas           int                         `json:"numberOfReplicas"`
	ReplicaAutoBalance         longhorn.ReplicaAutoBalance `json:"replicaAutoBalance"`
	RebuildConcurrentSyncLimit int                         `json:"rebuildConcurrentSyncLimit"`

	Conditions       map[string]longhorn.Condition `json:"conditions"`
	KubernetesStatus longhorn.KubernetesStatus     `json:"kubernetesStatus"`
	CloneStatus      longhorn.VolumeCloneStatus    `json:"cloneStatus"`
	Ready            bool                          `json:"ready"`
	NotReadyMessage  string                        `json:"notReadyMessage"`

	AccessMode        longhorn.AccessMode              `json:"accessMode"`
	ShareEndpoint     string                           `json:"shareEndpoint"`
	ShareState        longhorn.ShareManagerState       `json:"shareState"`
	OfflineRebuilding longhorn.VolumeOfflineRebuilding `json:"offlineRebuilding"`

	Migratable bool `json:"migratable"`

	EndpointNetwork        string   `json:"endpointNetwork"`
	CurrentEndpointNetwork string   `json:"currentEndpointNetwork"`
	SharedBlock            bool     `json:"sharedBlock"`
	FrontendNodeIDs        []string `json:"frontendNodeIDs"`

	Encrypted bool `json:"encrypted"`

	Replicas         []Replica        `json:"replicas"`
	Controllers      []Controller     `json:"controllers"`
	BackupStatus     []BackupStatus   `json:"backupStatus"`
	RestoreStatus    []RestoreStatus  `json:"restoreStatus"`
	PurgeStatus      []PurgeStatus    `json:"purgeStatus"`
	RebuildStatus    []RebuildStatus  `json:"rebuildStatus"`
	VolumeAttachment VolumeAttachment `json:"volumeAttachment"`
}

// Snapshot struct is used for the snapshot* actions
type Snapshot struct {
	client.Resource
	longhorn.SnapshotInfo
	Checksum string `json:"checksum"`
	// SnapshotGroup is the owning snapshot group name, empty for standalone
	// snapshots.
	SnapshotGroup string `json:"snapshotGroup"`
}

// SnapshotCR struct is used for the snapshotCR* actions
type SnapshotCR struct {
	client.Resource
	Name           string `json:"name"`
	CRCreationTime string `json:"crCreationTime"`
	Volume         string `json:"volume"`
	CreateSnapshot bool   `json:"createSnapshot"`

	Parent       string            `json:"parent"`
	Children     map[string]bool   `json:"children"`
	MarkRemoved  bool              `json:"markRemoved"`
	UserCreated  bool              `json:"userCreated"`
	CreationTime string            `json:"creationTime"`
	Size         int64             `json:"size"`
	Labels       map[string]string `json:"labels"`
	OwnerID      string            `json:"ownerID"`
	Error        string            `json:"error,omitempty"`
	RestoreSize  int64             `json:"restoreSize"`
	ReadyToUse   bool              `json:"readyToUse"`
	Checksum     string            `json:"checksum"`
	// SnapshotGroup is the owning snapshot group name, empty for standalone
	// snapshots.
	SnapshotGroup string `json:"snapshotGroup"`
}

type BackupTarget struct {
	client.Resource
	engineapi.BackupTarget
}

type BackupVolume struct {
	client.Resource

	Name                 string            `json:"name"`
	Size                 string            `json:"size"`
	Labels               map[string]string `json:"labels"`
	Created              string            `json:"created"`
	LastBackupName       string            `json:"lastBackupName"`
	LastBackupAt         string            `json:"lastBackupAt"`
	DataStored           string            `json:"dataStored"`
	Messages             map[string]string `json:"messages"`
	BackingImageName     string            `json:"backingImageName"`
	BackingImageChecksum string            `json:"backingImageChecksum"`
	StorageClassName     string            `json:"storageClassName"`
	BackupTargetName     string            `json:"backupTargetName"`
	VolumeName           string            `json:"volumeName"`

	// LinkedCloneSourceVolume and LinkedCloneSourceSnapshot are set when the backed
	// up volume was a linked clone. Such a backup only holds the data the clone wrote
	// itself, so restoring it requires the source below to still exist; a restore is
	// rejected otherwise. Both are empty for an ordinary, self-contained backup.
	LinkedCloneSourceVolume   string `json:"linkedCloneSourceVolume"`
	LinkedCloneSourceSnapshot string `json:"linkedCloneSourceSnapshot"`
}

// SyncBackupResource is used for the Backup*Sync* actions
type SyncBackupResource struct {
	SyncAllBackupTargets bool `json:"syncAllBackupTargets"`
	SyncBackupTarget     bool `json:"syncBackupTarget"`
	SyncAllBackupVolumes bool `json:"syncAllBackupVolumes"`
	SyncBackupVolume     bool `json:"syncBackupVolume"`
}

type Backup struct {
	client.Resource

	Name                   string               `json:"name"`
	State                  longhorn.BackupState `json:"state"`
	Progress               int                  `json:"progress"`
	Error                  string               `json:"error"`
	URL                    string               `json:"url"`
	SnapshotName           string               `json:"snapshotName"`
	SnapshotCreated        string               `json:"snapshotCreated"`
	Created                string               `json:"created"`
	Size                   string               `json:"size"`
	Labels                 map[string]string    `json:"labels"`
	BackupMode             longhorn.BackupMode  `json:"backupMode"`
	Messages               map[string]string    `json:"messages"`
	VolumeName             string               `json:"volumeName"`
	VolumeSize             string               `json:"volumeSize"`
	VolumeCreated          string               `json:"volumeCreated"`
	VolumeBackingImageName string               `json:"volumeBackingImageName"`
	CompressionMethod      string               `json:"compressionMethod"`
	NewlyUploadedDataSize  string               `json:"newlyUploadDataSize"`
	ReUploadedDataSize     string               `json:"reUploadedDataSize"`
	BackupTargetName       string               `json:"backupTargetName"`
	BlockSize              string               `json:"blockSize"`
}

type BackupBackingImage struct {
	client.Resource
	Name              string               `json:"name"`
	State             longhorn.BackupState `json:"state"`
	Progress          int                  `json:"progress"`
	Error             string               `json:"error"`
	URL               string               `json:"url"`
	Created           string               `json:"created"`
	Size              int64                `json:"size"`
	Labels            map[string]string    `json:"labels"`
	Messages          map[string]string    `json:"messages"`
	CompressionMethod string               `json:"compressionMethod"`
	Secret            string               `json:"secret"`
	SecretNamespace   string               `json:"secretNamespace"`
	BackingImageName  string               `json:"backingImageName"`
	BackupTargetName  string               `json:"backupTargetName"`
}

type Setting struct {
	client.Resource
	Applied    bool                    `json:"applied"`
	Name       string                  `json:"name"`
	Value      string                  `json:"value"`
	Definition types.SettingDefinition `json:"definition"`
}

type Instance struct {
	Name                string `json:"name"`
	NodeID              string `json:"hostId"`
	Address             string `json:"address"`
	Running             bool   `json:"running"`
	Image               string `json:"image"`
	CurrentImage        string `json:"currentImage"`
	InstanceManagerName string `json:"instanceManagerName"`
}

type Controller struct {
	Instance
	Size                             string `json:"size"`
	ActualSize                       string `json:"actualSize"`
	Endpoint                         string `json:"endpoint"`
	LastRestoredBackup               string `json:"lastRestoredBackup"`
	RequestedBackupRestore           string `json:"requestedBackupRestore"`
	IsExpanding                      bool   `json:"isExpanding"`
	LastExpansionError               string `json:"lastExpansionError"`
	LastExpansionFailedAt            string `json:"lastExpansionFailedAt"`
	UnmapMarkSnapChainRemovedEnabled bool   `json:"unmapMarkSnapChainRemovedEnabled"`
}

type Replica struct {
	Instance

	DiskID     string `json:"diskID"`
	DiskPath   string `json:"diskPath"`
	DataPath   string `json:"dataPath"`
	Mode       string `json:"mode"`
	FailedAt   string `json:"failedAt"`
	DataEngine string `json:"dataEngine"`
}

type Attachment struct {
	AttachmentID   string            `json:"attachmentID"`
	AttachmentType string            `json:"attachmentType"`
	NodeID         string            `json:"nodeID"`
	Parameters     map[string]string `json:"parameters"`
	// Indicate whether this attachment ticket has been satisfied
	Satisfied  bool                 `json:"satisfied"`
	Conditions []longhorn.Condition `json:"conditions"`
}

type VolumeAttachment struct {
	client.Resource

	Attachments map[string]Attachment `json:"attachments"`
	Volume      string                `json:"volume"`
}

type EngineImage struct {
	client.Resource

	Name    string `json:"name"`
	Image   string `json:"image"`
	Default bool   `json:"default"`
	longhorn.EngineImageStatus
}

type BackingImage struct {
	client.Resource

	Name              string            `json:"name"`
	UUID              string            `json:"uuid"`
	SourceType        string            `json:"sourceType"`
	Parameters        map[string]string `json:"parameters"`
	DiskSelector      []string          `json:"diskSelector"`
	NodeSelector      []string          `json:"nodeSelector"`
	MinNumberOfCopies int               `json:"minNumberOfCopies"`
	ExpectedChecksum  string            `json:"expectedChecksum"`
	DataEngine        string            `json:"dataEngine"`

	DiskFileStatusMap map[string]longhorn.BackingImageDiskFileStatus `json:"diskFileStatusMap"`
	Size              int64                                          `json:"size"`
	VirtualSize       int64                                          `json:"virtualSize"`
	CurrentChecksum   string                                         `json:"currentChecksum"`
	Conditions        map[string]longhorn.Condition                  `json:"conditions"`

	Secret          string `json:"secret"`
	SecretNamespace string `json:"secretNamespace"`

	DeletionTimestamp string `json:"deletionTimestamp"`
}

type BackingImageCleanupInput struct {
	Disks []string `json:"disks"`
}

type UpdateMinNumberOfCopiesInput struct {
	MinNumberOfCopies int `json:"minNumberOfCopies"`
}

type BackingImageRestoreInput struct {
	Secret          string `json:"secret"`
	SecretNamespace string `json:"secretNamespace"`
	DataEngine      string `json:"dataEngine"`
}

type AttachInput struct {
	HostID          string `json:"hostId"`
	DisableFrontend bool   `json:"disableFrontend"`
	AttachedBy      string `json:"attachedBy"`
	AttacherType    string `json:"attacherType"`
	AttachmentID    string `json:"attachmentID"`
}

type DetachInput struct {
	AttachmentID string `json:"attachmentID"`
	HostID       string `json:"hostId"`
	ForceDetach  bool   `json:"forceDetach"`
}

type SnapshotInput struct {
	Name       string            `json:"name"`
	Labels     map[string]string `json:"labels"`
	BackupMode string            `json:"backupMode"`
}

type SnapshotCRInput struct {
	Name   string            `json:"name"`
	Labels map[string]string `json:"labels"`
}

type BackupInput struct {
	Name string `json:"name"`
}

type ReplicaRemoveInput struct {
	Name string `json:"name"`
}

type SalvageInput struct {
	Names []string `json:"names"`
}

type EngineUpgradeInput struct {
	Image string `json:"image"`
}

type UpdateReplicaCountInput struct {
	ReplicaCount int `json:"replicaCount"`
}

type UpdateReplicaAutoBalanceInput struct {
	ReplicaAutoBalance string `json:"replicaAutoBalance"`
}

type UpdateRebuildConcurrentSyncLimitInput struct {
	RebuildConcurrentSyncLimit int `json:"rebuildConcurrentSyncLimit"`
}

type UpdateDataLocalityInput struct {
	DataLocality string `json:"dataLocality"`
}

type UpdateAccessModeInput struct {
	AccessMode string `json:"accessMode"`
}

type UpdateSnapshotDataIntegrityInput struct {
	SnapshotDataIntegrity string `json:"snapshotDataIntegrity"`
}

type UpdateSnapshotMaxCountInput struct {
	SnapshotMaxCount int `json:"snapshotMaxCount"`
}

type UpdateSnapshotMaxSizeInput struct {
	SnapshotMaxSize string `json:"snapshotMaxSize"`
}

type UpdateReplicaRebuildingBandwidthLimitInput struct {
	ReplicaRebuildingBandwidthLimit string `json:"replicaRebuildingBandwidthLimit"`
}

type UpdateUblkQueueDepthInput struct {
	UblkQueueDepth int `json:"ublkQueueDepth"`
}

type UpdateUblkNumberOfQueueInput struct {
	UblkNumberOfQueue int `json:"ublkNumberOfQueue"`
}

type UpdateBackupCompressionMethodInput struct {
	BackupCompressionMethod string `json:"backupCompressionMethod"`
}

type UpdateUnmapMarkSnapChainRemovedInput struct {
	UnmapMarkSnapChainRemoved string `json:"unmapMarkSnapChainRemoved"`
}

type UpdateReplicaSoftAntiAffinityInput struct {
	ReplicaSoftAntiAffinity string `json:"replicaSoftAntiAffinity"`
}

type UpdateReplicaZoneSoftAntiAffinityInput struct {
	ReplicaZoneSoftAntiAffinity string `json:"replicaZoneSoftAntiAffinity"`
}

type UpdateReplicaDiskSoftAntiAffinityInput struct {
	ReplicaDiskSoftAntiAffinity string `json:"replicaDiskSoftAntiAffinity"`
}

type UpdateSnapshotMaxCount struct {
	SnapshotMaxCount int `json:"snapshotMaxCount"`
}

type UpdateSnapshotMaxSize struct {
	SnapshotMaxSize string `json:"snapshotMaxSize"`
}

type UpdateReplicaRebuildingBandwidthLimit struct {
	ReplicaRebuildingBandwidthLimit string `json:"replicaRebuildingBandwidthLimit"`
}

type UpdateUblkQueueDepth struct {
	UblkQueueDepth int `json:"ublkQueueDepth"`
}

type UpdateUblkNumberOfQueue struct {
	UblkNumberOfQueue int `json:"ublkNumberOfQueue"`
}

type UpdateFreezeFilesystemForSnapshotInput struct {
	FreezeFilesystemForSnapshot string `json:"freezeFilesystemForSnapshot"`
}

type UpdateBackupTargetInput struct {
	BackupTargetName string `json:"backupTargetName"`
}

type UpdateOfflineRebuildingInput struct {
	OfflineRebuilding string `json:"offlineRebuilding"`
}

type PVCreateInput struct {
	PVName string `json:"pvName"`
	FSType string `json:"fsType"`

	SecretName      string `json:"secretName"`
	SecretNamespace string `json:"secretNamespace"`

	StorageClassName string `json:"storageClassName"`
}

type PVCCreateInput struct {
	Namespace string `json:"namespace"`
	PVCName   string `json:"pvcName"`
}

type ActivateInput struct {
	Frontend string `json:"frontend"`
}

type ExpandInput struct {
	Size string `json:"size"`
}

type Node struct {
	client.Resource
	Name                      string                        `json:"name"`
	Address                   string                        `json:"address"`
	AllowScheduling           bool                          `json:"allowScheduling"`
	EvictionRequested         bool                          `json:"evictionRequested"`
	Disks                     map[string]DiskInfo           `json:"disks"`
	Conditions                map[string]longhorn.Condition `json:"conditions"`
	Tags                      []string                      `json:"tags"`
	Region                    string                        `json:"region"`
	Zone                      string                        `json:"zone"`
	InstanceManagerCPURequest int                           `json:"instanceManagerCPURequest"`
	AutoEvicting              bool                          `json:"autoEvicting"`
}

type DiskStatus struct {
	Conditions            map[string]longhorn.Condition `json:"conditions"`
	StorageAvailable      int64                         `json:"storageAvailable"`
	StorageScheduled      int64                         `json:"storageScheduled"`
	StorageMaximum        int64                         `json:"storageMaximum"`
	ScheduledReplica      map[string]int64              `json:"scheduledReplica"`
	ScheduledBackingImage map[string]int64              `json:"scheduledBackingImage"`
	DiskUUID              string                        `json:"diskUUID"`

	// Disk health monitoring data
	HealthData                map[string]longhorn.HealthData `json:"healthData,omitempty"`
	HealthDataLastCollectedAt string                         `json:"healthDataLastCollectedAt,omitempty"`
}

type DiskInfo struct {
	longhorn.DiskSpec
	// To convert CR status.Conditions from datatype map to slice, replace longhorn.DiskStatus with DiskStatus to keep it use datatype map.
	// Therefore, the UI (RESTful endpoint) does not need to do any changes.
	DiskStatus
}

type DiskUpdateInput struct {
	Disks map[string]longhorn.DiskSpec `json:"disks"`
}

type Event struct {
	client.Resource
	Event     corev1.Event `json:"event"`
	EventType string       `json:"eventType"`
}

type SupportBundle struct {
	client.Resource
	NodeID             string                      `json:"nodeID"`
	State              longhorn.SupportBundleState `json:"state"`
	Name               string                      `json:"name"`
	ErrorMessage       string                      `json:"errorMessage"`
	ProgressPercentage int                         `json:"progressPercentage"`
}

type SupportBundleInitateInput struct {
	IssueURL    string `json:"issueURL"`
	Description string `json:"description"`
}

type SystemBackup struct {
	client.Resource

	Name               string                                        `json:"name"`
	VolumeBackupPolicy longhorn.SystemBackupCreateVolumeBackupPolicy `json:"volumeBackupPolicy"`

	Version      string                     `json:"version,omitempty"`
	ManagerImage string                     `json:"managerImage,omitempty"`
	State        longhorn.SystemBackupState `json:"state,omitempty"`
	CreatedAt    string                     `json:"createdAt,omitempty"`
	Error        string                     `json:"error,omitempty"`
}

type SystemBackupInput struct {
	Name               string                                        `json:"name"`
	VolumeBackupPolicy longhorn.SystemBackupCreateVolumeBackupPolicy `json:"volumeBackupPolicy"`
}

type SystemRestore struct {
	client.Resource
	Name         string                      `json:"name"`
	SystemBackup string                      `json:"systemBackup"`
	State        longhorn.SystemRestoreState `json:"state,omitempty"`
	CreatedAt    string                      `json:"createdAt,omitempty"`
	Error        string                      `json:"error,omitempty"`
}

type SystemRestoreInput struct {
	Name         string `json:"name"`
	SystemBackup string `json:"systemBackup"`
}

type Tag struct {
	client.Resource
	Name    string `json:"name"`
	TagType string `json:"tagType"`
}

type BackupStatus struct {
	client.Resource
	Name      string `json:"id"`
	Snapshot  string `json:"snapshot"`
	Progress  int    `json:"progress"`
	BackupURL string `json:"backupURL"`
	Error     string `json:"error"`
	State     string `json:"state"`
	Replica   string `json:"replica"`
	Size      string `json:"size"`
}

type RestoreStatus struct {
	client.Resource
	Replica      string `json:"replica"`
	IsRestoring  bool   `json:"isRestoring"`
	LastRestored string `json:"lastRestored"`
	Progress     int    `json:"progress"`
	Error        string `json:"error"`
	Filename     string `json:"filename"`
	State        string `json:"state"`
	BackupURL    string `json:"backupURL"`
}

type PurgeStatus struct {
	client.Resource
	Error     string `json:"error"`
	IsPurging bool   `json:"isPurging"`
	Progress  int    `json:"progress"`
	Replica   string `json:"replica"`
	State     string `json:"state"`
}

type RebuildStatus struct {
	client.Resource
	Error           string   `json:"error"`
	IsRebuilding    bool     `json:"isRebuilding"`
	Progress        int      `json:"progress"`
	Replica         string   `json:"replica"`
	State           string   `json:"state"`
	FromReplicaList []string `json:"fromReplicaList"`
}

type InstanceManager struct {
	client.Resource
	CurrentState longhorn.InstanceManagerState `json:"currentState"`
	Image        string                        `json:"image"`
	Name         string                        `json:"name"`
	NodeID       string                        `json:"nodeID"`
	ManagerType  string                        `json:"managerType"`
	DataEngine   string                        `json:"dataEngine"`

	InstanceEngines         map[string]longhorn.InstanceProcess `json:"instanceEngines"`
	InstanceEngineFrontends map[string]longhorn.InstanceProcess `json:"instanceEngineFrontends"`
	InstanceReplicas        map[string]longhorn.InstanceProcess `json:"instanceReplicas"`

	Instances map[string]longhorn.InstanceProcess `json:"instances"`
}

type RecurringJob struct {
	client.Resource
	longhorn.RecurringJobSpec
	longhorn.RecurringJobStatus
}

type Orphan struct {
	client.Resource
	Name string `json:"name"`
	longhorn.OrphanSpec
}

type SnapshotGroup struct {
	client.Resource
	Name            string                      `json:"name"`
	Created         string                      `json:"created"`
	Volumes         []string                    `json:"volumes"`
	VolumeSelector  *metav1.LabelSelector       `json:"volumeSelector"`
	Labels          map[string]string           `json:"labels"`
	DeadlineSeconds int64                       `json:"deadlineSeconds"`
	Hooks           longhorn.SnapshotGroupHooks `json:"hooks"`
	HookOperation   longhorn.HookOperation      `json:"hookOperation,omitempty"`
	Phase           longhorn.SnapshotGroupPhase `json:"phase"`
	Members         []SnapshotGroupMember       `json:"members"`
	ReadyToUse      bool                        `json:"readyToUse"`
	CreationTime    string                      `json:"creationTime"`
	Error           string                      `json:"error,omitempty"`
	Degraded        bool                        `json:"degraded"`
	Conditions      []longhorn.Condition        `json:"conditions"`
	// HookStatuses mirrors status.hooks: one entry per member, owned by the
	// executor. Commands are never part of it.
	HookStatuses    []longhorn.HookStatus `json:"hookStatuses"`
	HookProgress    string                `json:"hookProgress,omitempty"`
	PreHooksDone    bool                  `json:"preHooksDone"`
	HooksStartedAt  string                `json:"hooksStartedAt,omitempty"`
	PreHooksDoneAt  string                `json:"preHooksDoneAt,omitempty"`
	PostHooksDoneAt string                `json:"postHooksDoneAt,omitempty"`
}

// SnapshotGroupMember is one member as the REST API reports it: the state
// mirrored from its Snapshot, plus the hook policy admission set on the spec
// member.
type SnapshotGroupMember struct {
	VolumeName    string                        `json:"volumeName"`
	SnapshotName  string                        `json:"snapshotName"`
	ReadyToUse    bool                          `json:"readyToUse"`
	CreationTime  string                        `json:"creationTime"`
	Error         string                        `json:"error,omitempty"`
	HookPolicyRef *longhorn.VolumeHookPolicyRef `json:"hookPolicyRef,omitempty"`
}

// SnapshotGroupPreviewInput is the payload of the preview collection action.
// Member snapshot names are generated at creation, so the preview neither
// takes a group name nor returns names. With hooks command, each member
// also previews the policy that would apply and its running pods, checked
// for HookOperation. An empty HookOperation means snapshot, as at admission.
type SnapshotGroupPreviewInput struct {
	Volumes        []string                    `json:"volumes"`
	VolumeSelector *metav1.LabelSelector       `json:"volumeSelector"`
	Hooks          longhorn.SnapshotGroupHooks `json:"hooks"`
	HookOperation  longhorn.HookOperation      `json:"hookOperation,omitempty"`
}

// SnapshotGroupPreviewMember is one member as admission would check it.
type SnapshotGroupPreviewMember struct {
	VolumeName string `json:"volumeName"`
	// ValidationFailure is the message validation would reject the member
	// with, empty when it would be accepted.
	ValidationFailure string `json:"validationFailure,omitempty"`
	// ValidationFailureReason names the hook check that failed. Failures of
	// the volume itself, such as a volume that is not ready, are not hook
	// checks and have no reason.
	ValidationFailureReason snapshothook.AdmissionFailureReason `json:"validationFailureReason,omitempty"`
	// PVCRef, HookPolicyRef and WorkloadPods are set only when the preview
	// requests hooks. Each workload pod carries the hook the policy would
	// pick for it.
	PVCRef        *longhorn.PVCRef              `json:"pvcRef,omitempty"`
	HookPolicyRef *longhorn.VolumeHookPolicyRef `json:"hookPolicyRef,omitempty"`
	WorkloadPods  []SnapshotGroupPreviewPod     `json:"workloadPods,omitempty"`
	// AccessFailure is set when the hook executor lacks access to the PVC's
	// namespace, or when the access check itself failed; empty when access
	// is granted. The check runs even when the namespace has no hook policy
	// yet, so missing permissions surface before a policy is created.
	AccessFailure string `json:"accessFailure,omitempty"`
	// AccessFailureManifest is a RoleBinding manifest that grants the
	// missing access. It is set only when access was denied.
	AccessFailureManifest string `json:"accessFailureManifest,omitempty"`
}

// SnapshotGroupPreviewPod is one running pod of a previewed member, in the
// member's PVC namespace.
type SnapshotGroupPreviewPod struct {
	Name string `json:"name"`
	// Labels and Containers let the user check a policy's podSelector and
	// container against the pod. Containers is the set the run picks a hook
	// container from.
	Labels     map[string]string `json:"labels,omitempty"`
	Containers []string          `json:"containers,omitempty"`
	// ReadFailure is set when the pod could not be read; the other fields
	// are then empty.
	ReadFailure string `json:"readFailure,omitempty"`
	// HookName and Container are the hook the member's policy picks for the
	// pod and the container its commands would run in, decided as the run
	// decides it. Both are empty when no policy covers the operation.
	HookName  string `json:"hookName,omitempty"`
	Container string `json:"container,omitempty"`
	// MatchFailure is set instead of HookName when no single hook matches
	// the pod.
	MatchFailure string `json:"matchFailure,omitempty"`
}

// VolumeHookPolicyHook describes one policy hook without its commands. An
// unnamed hook is listed under its default name, as in the group status.
//
// The hook's commands are deliberately left out: they are the one policy
// field that may carry an application secret. A client that needs them reads
// the policy with kubectl, under the namespace's own RBAC.
type VolumeHookPolicyHook struct {
	Name        string                   `json:"name"`
	Operations  []longhorn.HookOperation `json:"operations,omitempty"`
	PodSelector *metav1.LabelSelector    `json:"podSelector,omitempty"`
	Container   string                   `json:"container,omitempty"`
}

// VolumeHookPolicy is the read-only view of a policy, served by the
// volumehookpolicies collection and embedded in the snapshot group preview.
// Exactly one of PVCNames and PVCSelector is set, as in the policy spec.
type VolumeHookPolicy struct {
	client.Resource
	Name      string `json:"name"`
	Namespace string `json:"namespace"`
	// Generation is what a group's hookPolicyRef records, so a client can
	// tell whether the policy changed since a group ran.
	Generation  int64                  `json:"generation"`
	PVCNames    []string               `json:"pvcNames,omitempty"`
	PVCSelector *metav1.LabelSelector  `json:"pvcSelector,omitempty"`
	Hooks       []VolumeHookPolicyHook `json:"hooks"`
}

// SnapshotGroupPreviewNamespace lists all hook policies in one member PVC
// namespace, including ones that match no member, so a user can pick a
// policy to extend over an uncovered member.
type SnapshotGroupPreviewNamespace struct {
	Namespace string `json:"namespace"`
	// HookPolicies is [] for a namespace with no policy, never omitted.
	HookPolicies []VolumeHookPolicy `json:"hookPolicies"`
}

// SnapshotGroupPreviewOutput previews which volumes a snapshot group spec
// would select, without creating the group. Members are listed in the order
// the executor would pause them.
type SnapshotGroupPreviewOutput struct {
	client.Resource
	Members []SnapshotGroupPreviewMember `json:"members"`
	// Namespaces lists the hook policies of every member PVC namespace,
	// sorted by namespace. It is null when the preview did not request
	// hooks.
	Namespaces []SnapshotGroupPreviewNamespace `json:"namespaces"`
	// Warnings carry conditions that admission accepts but the user should
	// know about, such as one pod mounting several member volumes.
	Warnings []string `json:"warnings,omitempty"`
	// Error reports failures of the selection itself, such as an invalid
	// volume selector. Per-volume failures are reported in each member's
	// ValidationFailure and AccessFailure instead.
	Error string `json:"error,omitempty"`
}

type ShardGroup struct {
	client.Resource
	Name                string                   `json:"name"`
	VolumeName          string                   `json:"volumeName"`
	DataChunks          int                      `json:"dataChunks"`
	ParityChunks        int                      `json:"parityChunks"`
	StripSizeKB         int                      `json:"stripSizeKB"`
	NodeID              string                   `json:"nodeID"`
	InstanceManagerName string                   `json:"instanceManagerName"`
	OwnerID             string                   `json:"ownerID"`
	State               longhorn.ShardGroupState `json:"state"`
	FailedCount         int                      `json:"failedCount"`
	ShardRefs           []string                 `json:"shardRefs"`
	ECShardAddressMap   map[string]string        `json:"ecShardAddressMap"`
	ScrubInProgress     bool                     `json:"scrubInProgress"`
	RebuildInProgress   bool                     `json:"rebuildInProgress"`
	GrowInProgress      bool                     `json:"growInProgress"`
	ProcessState        longhorn.InstanceState   `json:"processState"`
	StorageIP           string                   `json:"storageIP"`
	Port                int32                    `json:"port"`
	NQN                 string                   `json:"nqn"`
	LvstoreUUID         string                   `json:"lvstoreUUID"`
	HeadLvolUUID        string                   `json:"headLvolUUID"`
}

type Shard struct {
	client.Resource
	Name                 string              `json:"name"`
	ShardGroupName       string              `json:"shardGroupName"`
	SlotIndex            int                 `json:"slotIndex"`
	Size                 string              `json:"size"`
	NodeID               string              `json:"nodeID"`
	DiskPath             string              `json:"diskPath"`
	DiskUUID             string              `json:"diskUUID"`
	EvictionRequested    bool                `json:"evictionRequested"`
	OwnerID              string              `json:"ownerID"`
	State                longhorn.ShardState `json:"state"`
	Role                 longhorn.ShardRole  `json:"role"`
	StorageIP            string              `json:"storageIP"`
	Port                 int32               `json:"port"`
	RebuildProgress      int                 `json:"rebuildProgress"`
	LastFailureTimestamp string              `json:"lastFailureTimestamp"`
}

type VolumeRecurringJob struct {
	client.Resource
	longhorn.VolumeRecurringJob
}

type VolumeRecurringJobInput struct {
	longhorn.VolumeRecurringJob
}

type BackupTargetListOutput struct {
	Data []BackupTarget `json:"data"`
	Type string         `json:"type"`
}

type BackupVolumeListOutput struct {
	Data []BackupVolume `json:"data"`
	Type string         `json:"type"`
}

type BackupListOutput struct {
	Data []Backup `json:"data"`
	Type string   `json:"type"`
}

type SnapshotListOutput struct {
	Data []Snapshot `json:"data"`
	Type string     `json:"type"`
}

type SnapshotCRListOutput struct {
	Data []SnapshotCR `json:"data"`
	Type string       `json:"type"`
}

func NewSchema() *client.Schemas {
	schemas := &client.Schemas{}

	schemas.AddType("apiVersion", client.Resource{})
	schemas.AddType("schema", client.Schema{})
	schemas.AddType("error", client.ServerApiError{})
	schemas.AddType("attachInput", AttachInput{})
	schemas.AddType("detachInput", DetachInput{})
	schemas.AddType("snapshotInput", SnapshotInput{})
	schemas.AddType("snapshotCRInput", SnapshotCRInput{})
	schemas.AddType("backup", Backup{})
	schemas.AddType("backupInput", BackupInput{})
	schemas.AddType("backupStatus", BackupStatus{})
	schemas.AddType("syncBackupResource", SyncBackupResource{})
	schemas.AddType("orphan", Orphan{})
	schemas.AddType("restoreStatus", RestoreStatus{})
	schemas.AddType("purgeStatus", PurgeStatus{})
	schemas.AddType("rebuildStatus", RebuildStatus{})
	schemas.AddType("replicaRemoveInput", ReplicaRemoveInput{})
	schemas.AddType("salvageInput", SalvageInput{})
	schemas.AddType("activateInput", ActivateInput{})
	schemas.AddType("expandInput", ExpandInput{})
	schemas.AddType("engineUpgradeInput", EngineUpgradeInput{})
	schemas.AddType("replica", Replica{})
	schemas.AddType("controller", Controller{})
	schemas.AddType("diskUpdate", longhorn.DiskSpec{})
	schemas.AddType("UpdateReplicaCountInput", UpdateReplicaCountInput{})
	schemas.AddType("UpdateReplicaAutoBalanceInput", UpdateReplicaAutoBalanceInput{})
	schemas.AddType("UpdateRebuildConcurrentSyncLimitInput", UpdateRebuildConcurrentSyncLimitInput{})
	schemas.AddType("UpdateDataLocalityInput", UpdateDataLocalityInput{})
	schemas.AddType("UpdateAccessModeInput", UpdateAccessModeInput{})
	schemas.AddType("UpdateSnapshotDataIntegrityInput", UpdateSnapshotDataIntegrityInput{})
	schemas.AddType("UpdateSnapshotMaxCountInput", UpdateSnapshotMaxCountInput{})
	schemas.AddType("UpdateSnapshotMaxSizeInput", UpdateSnapshotMaxSizeInput{})
	schemas.AddType("UpdateReplicaRebuildingBandwidthLimitInput", UpdateReplicaRebuildingBandwidthLimitInput{})
	schemas.AddType("UpdateUblkQueueDepthInput", UpdateUblkQueueDepthInput{})
	schemas.AddType("UpdateUblkNumberOfQueueInput", UpdateUblkNumberOfQueueInput{})
	schemas.AddType("UpdateBackupCompressionInput", UpdateBackupCompressionMethodInput{})
	schemas.AddType("UpdateUnmapMarkSnapChainRemovedInput", UpdateUnmapMarkSnapChainRemovedInput{})
	schemas.AddType("UpdateReplicaSoftAntiAffinityInput", UpdateReplicaSoftAntiAffinityInput{})
	schemas.AddType("UpdateReplicaZoneSoftAntiAffinityInput", UpdateReplicaZoneSoftAntiAffinityInput{})
	schemas.AddType("UpdateReplicaDiskSoftAntiAffinityInput", UpdateReplicaDiskSoftAntiAffinityInput{})
	schemas.AddType("UpdateFreezeFilesystemForSnapshotInput", UpdateFreezeFilesystemForSnapshotInput{})
	schemas.AddType("UpdateBackupTargetInput", UpdateBackupTargetInput{})
	schemas.AddType("UpdateOfflineRebuildingInput", UpdateOfflineRebuildingInput{})
	schemas.AddType("workloadStatus", longhorn.WorkloadStatus{})
	schemas.AddType("cloneStatus", longhorn.VolumeCloneStatus{})
	schemas.AddType("volumeDataLayout", longhorn.VolumeDataLayout{})
	schemas.AddType("empty", Empty{})

	schemas.AddType("volumeRecurringJob", VolumeRecurringJob{})
	schemas.AddType("volumeRecurringJobInput", VolumeRecurringJobInput{})

	schemas.AddType("PVCreateInput", PVCreateInput{})
	schemas.AddType("PVCCreateInput", PVCCreateInput{})

	schemas.AddType("settingDefinition", types.SettingDefinition{})
	// to avoid duplicate name with built-in type condition
	schemas.AddType("volumeCondition", longhorn.Condition{})
	schemas.AddType("nodeCondition", longhorn.Condition{})
	schemas.AddType("diskCondition", longhorn.Condition{})
	schemas.AddType("longhornCondition", longhorn.Condition{})

	schemas.AddType("event", Event{})
	schemas.AddType("supportBundle", SupportBundle{})
	schemas.AddType("supportBundleInitateInput", SupportBundleInitateInput{})

	schemas.AddType("tag", Tag{})

	schemas.AddType("instanceManager", InstanceManager{})
	schemas.AddType("instanceProcess", longhorn.InstanceProcess{})

	schemas.AddType("backingImageDiskFileStatus", longhorn.BackingImageDiskFileStatus{})
	schemas.AddType("backingImageCleanupInput", BackingImageCleanupInput{})
	schemas.AddType("updateMinNumberOfCopiesInput", UpdateMinNumberOfCopiesInput{})
	schemas.AddType("backingImageRestoreInput", BackingImageRestoreInput{})

	attachmentSchema(schemas.AddType("attachment", Attachment{}))
	volumeAttachmentSchema(schemas.AddType("volumeAttachment", VolumeAttachment{}))
	volumeSchema(schemas.AddType("volume", Volume{}))
	snapshotSchema(schemas.AddType("snapshot", Snapshot{}))
	snapshotCRSchema(schemas.AddType("snapshotCR", SnapshotCR{}))
	backupTargetSchema(schemas.AddType("backupTarget", BackupTarget{}))
	backupVolumeSchema(schemas.AddType("backupVolume", BackupVolume{}))
	backupBackingImageSchema(schemas.AddType("backupBackingImage", BackupBackingImage{}))
	settingSchema(schemas.AddType("setting", Setting{}))
	recurringJobSchema(schemas.AddType("recurringJob", RecurringJob{}))
	schemas.AddType("labelSelectorRequirement", metav1.LabelSelectorRequirement{})
	labelSelectorSchema(schemas.AddType("labelSelector", metav1.LabelSelector{}))
	volumeAntiAffinityTermSchema(schemas.AddType("volumeAntiAffinityTerm", longhorn.VolumeAntiAffinityTerm{}))
	inheritedVolumeAntiAffinitySchema(schemas.AddType("inheritedVolumeAntiAffinity", longhorn.InheritedVolumeAntiAffinity{}))
	snapshotGroupPreviewInputSchema(schemas.AddType("snapshotGroupPreviewInput", SnapshotGroupPreviewInput{}))
	schemas.AddType("pvcRef", longhorn.PVCRef{})
	schemas.AddType("volumeHookPolicyRef", longhorn.VolumeHookPolicyRef{})
	snapshotGroupPreviewPodSchema(schemas.AddType("snapshotGroupPreviewPod", SnapshotGroupPreviewPod{}))
	snapshotGroupPreviewMemberSchema(schemas.AddType("snapshotGroupPreviewMember", SnapshotGroupPreviewMember{}))
	volumeHookPolicyHookSchema(schemas.AddType("volumeHookPolicyHook", VolumeHookPolicyHook{}))
	volumeHookPolicySchema(schemas.AddType("volumeHookPolicy", VolumeHookPolicy{}))
	snapshotGroupPreviewNamespaceSchema(schemas.AddType("snapshotGroupPreviewNamespace", SnapshotGroupPreviewNamespace{}))
	snapshotGroupPreviewOutputSchema(schemas.AddType("snapshotGroupPreviewOutput", SnapshotGroupPreviewOutput{}))
	snapshotGroupMemberSchema(schemas.AddType("snapshotGroupMember", SnapshotGroupMember{}))
	hookPodStatusSchema(schemas.AddType("hookPodStatus", longhorn.HookPodStatus{}))
	hookStatusSchema(schemas.AddType("hookStatus", longhorn.HookStatus{}))
	snapshotGroupSchema(schemas.AddType("snapshotGroup", SnapshotGroup{}))
	engineImageSchema(schemas.AddType("engineImage", EngineImage{}))
	backingImageSchema(schemas.AddType("backingImage", BackingImage{}))
	nodeSchema(schemas.AddType("node", Node{}))
	diskSchema(schemas.AddType("diskUpdateInput", DiskUpdateInput{}))
	diskInfoSchema(schemas.AddType("diskInfo", DiskInfo{}))
	kubernetesStatusSchema(schemas.AddType("kubernetesStatus", longhorn.KubernetesStatus{}))
	backupTargetListOutputSchema(schemas.AddType("backupTargetListOutput", BackupTargetListOutput{}))
	backupVolumeListOutputSchema(schemas.AddType("backupVolumeListOutput", BackupVolumeListOutput{}))
	backupListOutputSchema(schemas.AddType("backupListOutput", BackupListOutput{}))
	snapshotListOutputSchema(schemas.AddType("snapshotListOutput", SnapshotListOutput{}))
	systemBackupSchema(schemas.AddType("systemBackup", SystemBackup{}))
	systemRestoreSchema(schemas.AddType("systemRestore", SystemRestore{}))
	snapshotCRListOutputSchema(schemas.AddType("snapshotCRListOutput", SnapshotCRListOutput{}))

	schemas.AddType("shardGroup", ShardGroup{})
	schemas.AddType("shard", Shard{})

	return schemas
}

func nodeSchema(node *client.Schema) {
	node.CollectionMethods = []string{"GET"}
	node.ResourceMethods = []string{"GET", "PUT"}

	node.ResourceActions = map[string]client.Action{
		"diskUpdate": {
			Input:  "diskUpdateInput",
			Output: "node",
		},
	}

	allowScheduling := node.ResourceFields["allowScheduling"]
	allowScheduling.Required = true
	allowScheduling.Unique = false
	node.ResourceFields["allowScheduling"] = allowScheduling

	evictionRequested := node.ResourceFields["evictionRequested"]
	evictionRequested.Required = true
	evictionRequested.Unique = false
	node.ResourceFields["evictionRequested"] = evictionRequested

	node.ResourceFields["disks"] = client.Field{
		Type:     "map[diskInfo]",
		Nullable: true,
	}

	conditions := node.ResourceFields["conditions"]
	conditions.Type = "map[nodeCondition]"
	node.ResourceFields["conditions"] = conditions

	tags := node.ResourceFields["tags"]
	tags.Create = true
	node.ResourceFields["tags"] = tags
}

func diskSchema(diskUpdateInput *client.Schema) {
	disks := diskUpdateInput.ResourceFields["disks"]
	disks.Type = "array[diskUpdate]"
	diskUpdateInput.ResourceFields["disks"] = disks
}

func diskInfoSchema(diskInfo *client.Schema) {
	conditions := diskInfo.ResourceFields["conditions"]
	conditions.Type = "map[diskCondition]"
	diskInfo.ResourceFields["conditions"] = conditions
}

func engineImageSchema(engineImage *client.Schema) {
	engineImage.CollectionMethods = []string{"GET", "POST"}
	engineImage.ResourceMethods = []string{"GET", "DELETE"}

	image := engineImage.ResourceFields["image"]
	image.Create = true
	image.Required = true
	image.Unique = true
	engineImage.ResourceFields["image"] = image
}

func backingImageSchema(backingImage *client.Schema) {
	backingImage.CollectionMethods = []string{"GET", "POST"}
	backingImage.ResourceMethods = []string{"GET", "DELETE"}

	backingImage.ResourceActions = map[string]client.Action{
		"backingImageCleanup": {
			Input:  "backingImageCleanupInput",
			Output: "backingImage",
		},
		BackingImageUpload:         {},
		"backupBackingImageCreate": {},
		"updateMinNumberOfCopies": {
			Input:  "updateMinNumberOfCopiesInput",
			Output: "backingImage",
		},
	}

	name := backingImage.ResourceFields["name"]
	name.Required = true
	name.Unique = true
	name.Create = true
	backingImage.ResourceFields["name"] = name

	expectedChecksum := backingImage.ResourceFields["expectedChecksum"]
	expectedChecksum.Create = true
	backingImage.ResourceFields["expectedChecksum"] = expectedChecksum

	sourceType := backingImage.ResourceFields["sourceType"]
	sourceType.Required = true
	sourceType.Create = true
	backingImage.ResourceFields["sourceType"] = sourceType

	parameters := backingImage.ResourceFields["parameters"]
	parameters.Type = "map[string]"
	parameters.Required = true
	parameters.Create = true
	backingImage.ResourceFields["parameters"] = parameters

	diskFileStatusMap := backingImage.ResourceFields["diskFileStatusMap"]
	diskFileStatusMap.Type = "map[backingImageDiskFileStatus]"
	backingImage.ResourceFields["diskFileStatusMap"] = diskFileStatusMap

	conditions := backingImage.ResourceFields["conditions"]
	conditions.Type = "map[longhornCondition]"
	backingImage.ResourceFields["conditions"] = conditions
}

func backupBackingImageSchema(backupBackingImage *client.Schema) {
	backupBackingImage.CollectionMethods = []string{"GET"}
	backupBackingImage.ResourceMethods = []string{"GET", "DELETE"}

	backupBackingImage.ResourceActions = map[string]client.Action{
		"backupBackingImageRestore": {
			Input: "backingImageRestoreInput",
		},
	}
}

func recurringJobSchema(job *client.Schema) {
	job.CollectionMethods = []string{"GET", "POST"}
	job.ResourceMethods = []string{"GET", "PUT", "DELETE"}

	name := job.ResourceFields["name"]
	name.Required = true
	name.Unique = true
	name.Create = true
	job.ResourceFields["name"] = name

	groups := job.ResourceFields["groups"]
	groups.Type = "array[string]"
	groups.Nullable = true
	job.ResourceFields["groups"] = groups

	cron := job.ResourceFields["cron"]
	cron.Required = true
	cron.Unique = false
	cron.Create = true
	job.ResourceFields["cron"] = cron

	retain := job.ResourceFields["retain"]
	retain.Required = true
	retain.Unique = false
	retain.Create = true
	job.ResourceFields["retain"] = retain

	retainAge := job.ResourceFields["retainAge"]
	// metav1.Duration reflects to the "v1.Duration" struct type, but it is a Go
	// duration string on the wire. Describe it as such so the schema stays
	// resolvable.
	retainAge.Type = "string"
	retainAge.Required = false
	retainAge.Unique = false
	retainAge.Create = true
	job.ResourceFields["retainAge"] = retainAge

	retentionPolicy := job.ResourceFields["retentionPolicy"]
	retentionPolicy.Required = false
	retentionPolicy.Unique = false
	retentionPolicy.Create = true
	job.ResourceFields["retentionPolicy"] = retentionPolicy

	concurrency := job.ResourceFields["concurrency"]
	concurrency.Required = true
	concurrency.Unique = false
	concurrency.Create = true
	job.ResourceFields["concurrency"] = concurrency

	labels := job.ResourceFields["labels"]
	labels.Type = "map[string]"
	labels.Nullable = true
	job.ResourceFields["labels"] = labels

	parameters := job.ResourceFields["parameters"]
	parameters.Type = "map[string]"
	parameters.Nullable = true
	job.ResourceFields["parameters"] = parameters
}

func snapshotGroupSchema(snapshotGroup *client.Schema) {
	snapshotGroup.CollectionMethods = []string{"GET", "POST"}
	// The spec is immutable after creation, so there is no PUT.
	snapshotGroup.ResourceMethods = []string{"GET", "DELETE"}

	snapshotGroup.CollectionActions = map[string]client.Action{
		"preview": {
			Input:  "snapshotGroupPreviewInput",
			Output: "snapshotGroupPreviewOutput",
		},
	}

	name := snapshotGroup.ResourceFields["name"]
	name.Required = true
	name.Unique = true
	name.Create = true
	snapshotGroup.ResourceFields["name"] = name

	volumes := snapshotGroup.ResourceFields["volumes"]
	volumes.Type = "array[string]"
	volumes.Nullable = true
	volumes.Create = true
	snapshotGroup.ResourceFields["volumes"] = volumes

	volumeSelector := snapshotGroup.ResourceFields["volumeSelector"]
	// The schema reflector drops pointer fields, so the type must be set
	// here for the field to appear in the published schema at all.
	volumeSelector.Type = "labelSelector"
	volumeSelector.Nullable = true
	volumeSelector.Create = true
	snapshotGroup.ResourceFields["volumeSelector"] = volumeSelector

	labels := snapshotGroup.ResourceFields["labels"]
	labels.Type = "map[string]"
	labels.Nullable = true
	labels.Create = true
	snapshotGroup.ResourceFields["labels"] = labels

	deadlineSeconds := snapshotGroup.ResourceFields["deadlineSeconds"]
	deadlineSeconds.Create = true
	snapshotGroup.ResourceFields["deadlineSeconds"] = deadlineSeconds

	hooks := snapshotGroup.ResourceFields["hooks"]
	hooks.Type = "enum"
	hooks.Options = []string{string(longhorn.SnapshotGroupHooksNone), string(longhorn.SnapshotGroupHooksCommand)}
	hooks.Default = string(longhorn.SnapshotGroupHooksNone)
	hooks.Create = true
	snapshotGroup.ResourceFields["hooks"] = hooks

	// No default. The mutating webhook sets snapshot only on a hooked group,
	// and the validator rejects any value on an unhooked one.
	hookOperation := snapshotGroup.ResourceFields["hookOperation"]
	hookOperation.Type = "enum"
	hookOperation.Options = []string{string(longhorn.HookOperationSnapshot), string(longhorn.HookOperationBackup)}
	hookOperation.Create = true
	snapshotGroup.ResourceFields["hookOperation"] = hookOperation

	members := snapshotGroup.ResourceFields["members"]
	members.Type = "array[snapshotGroupMember]"
	snapshotGroup.ResourceFields["members"] = members

	hookStatuses := snapshotGroup.ResourceFields["hookStatuses"]
	hookStatuses.Type = "array[hookStatus]"
	snapshotGroup.ResourceFields["hookStatuses"] = hookStatuses

	conditions := snapshotGroup.ResourceFields["conditions"]
	conditions.Type = "array[longhornCondition]"
	snapshotGroup.ResourceFields["conditions"] = conditions
}

func snapshotGroupPreviewInputSchema(input *client.Schema) {
	// The schema reflector drops pointer fields, so the type must be set
	// here for the field to appear in the published schema at all.
	volumeSelector := input.ResourceFields["volumeSelector"]
	volumeSelector.Type = "labelSelector"
	volumeSelector.Nullable = true
	input.ResourceFields["volumeSelector"] = volumeSelector

	hooks := input.ResourceFields["hooks"]
	hooks.Type = "enum"
	hooks.Options = []string{string(longhorn.SnapshotGroupHooksNone), string(longhorn.SnapshotGroupHooksCommand)}
	hooks.Default = string(longhorn.SnapshotGroupHooksNone)
	input.ResourceFields["hooks"] = hooks

	hookOperation := input.ResourceFields["hookOperation"]
	hookOperation.Type = "enum"
	hookOperation.Options = []string{string(longhorn.HookOperationSnapshot), string(longhorn.HookOperationBackup)}
	input.ResourceFields["hookOperation"] = hookOperation
}

func snapshotGroupPreviewMemberSchema(member *client.Schema) {
	validationFailureReason := member.ResourceFields["validationFailureReason"]
	validationFailureReason.Type = "enum"
	for _, reason := range snapshothook.AdmissionFailureReasons() {
		validationFailureReason.Options = append(validationFailureReason.Options, string(reason))
	}
	validationFailureReason.Nullable = true
	member.ResourceFields["validationFailureReason"] = validationFailureReason

	workloadPods := member.ResourceFields["workloadPods"]
	workloadPods.Type = "array[snapshotGroupPreviewPod]"
	workloadPods.Nullable = true
	member.ResourceFields["workloadPods"] = workloadPods

	// The schema reflector drops pointer fields, so the type must be set
	// here for the field to appear in the published schema at all.
	pvcRef := member.ResourceFields["pvcRef"]
	pvcRef.Type = "pvcRef"
	pvcRef.Nullable = true
	member.ResourceFields["pvcRef"] = pvcRef

	hookPolicyRef := member.ResourceFields["hookPolicyRef"]
	hookPolicyRef.Type = "volumeHookPolicyRef"
	hookPolicyRef.Nullable = true
	member.ResourceFields["hookPolicyRef"] = hookPolicyRef
}

func snapshotGroupMemberSchema(member *client.Schema) {
	// The schema reflector drops pointer fields, so the type must be set
	// here for the field to appear in the published schema at all.
	hookPolicyRef := member.ResourceFields["hookPolicyRef"]
	hookPolicyRef.Type = "volumeHookPolicyRef"
	hookPolicyRef.Nullable = true
	member.ResourceFields["hookPolicyRef"] = hookPolicyRef
}

func snapshotGroupPreviewPodSchema(pod *client.Schema) {
	labels := pod.ResourceFields["labels"]
	labels.Type = "map[string]"
	labels.Nullable = true
	pod.ResourceFields["labels"] = labels

	containers := pod.ResourceFields["containers"]
	containers.Type = "array[string]"
	containers.Nullable = true
	pod.ResourceFields["containers"] = containers
}

func hookPodStatusSchema(pod *client.Schema) {
	containerIDs := pod.ResourceFields["containerIDs"]
	containerIDs.Type = "array[string]"
	pod.ResourceFields["containerIDs"] = containerIDs

	// The schema reflector drops pointer fields, so the type must be set
	// here for the field to appear in the published schema at all.
	exitCode := pod.ResourceFields["exitCode"]
	exitCode.Type = "int"
	exitCode.Nullable = true
	pod.ResourceFields["exitCode"] = exitCode
}

func hookStatusSchema(hook *client.Schema) {
	pods := hook.ResourceFields["pods"]
	pods.Type = "array[hookPodStatus]"
	hook.ResourceFields["pods"] = pods

	// The schema reflector drops pointer fields, so the type must be set
	// here for the field to appear in the published schema at all.
	pvcRef := hook.ResourceFields["pvcRef"]
	pvcRef.Type = "pvcRef"
	pvcRef.Nullable = true
	hook.ResourceFields["pvcRef"] = pvcRef
}

func volumeHookPolicyHookSchema(hook *client.Schema) {
	operations := hook.ResourceFields["operations"]
	operations.Type = "array[string]"
	operations.Nullable = true
	hook.ResourceFields["operations"] = operations

	// The schema reflector drops pointer fields, so the type must be set
	// here for the field to appear in the published schema at all.
	podSelector := hook.ResourceFields["podSelector"]
	podSelector.Type = "labelSelector"
	podSelector.Nullable = true
	hook.ResourceFields["podSelector"] = podSelector
}

func volumeHookPolicySchema(policy *client.Schema) {
	policy.CollectionMethods = []string{"GET"}
	policy.ResourceMethods = []string{"GET"}

	pvcNames := policy.ResourceFields["pvcNames"]
	pvcNames.Type = "array[string]"
	pvcNames.Nullable = true
	policy.ResourceFields["pvcNames"] = pvcNames

	// The schema reflector drops pointer fields, so the type must be set
	// here for the field to appear in the published schema at all.
	pvcSelector := policy.ResourceFields["pvcSelector"]
	pvcSelector.Type = "labelSelector"
	pvcSelector.Nullable = true
	policy.ResourceFields["pvcSelector"] = pvcSelector

	hooks := policy.ResourceFields["hooks"]
	hooks.Type = "array[volumeHookPolicyHook]"
	policy.ResourceFields["hooks"] = hooks
}

func snapshotGroupPreviewNamespaceSchema(namespace *client.Schema) {
	hookPolicies := namespace.ResourceFields["hookPolicies"]
	hookPolicies.Type = "array[volumeHookPolicy]"
	namespace.ResourceFields["hookPolicies"] = hookPolicies
}

func snapshotGroupPreviewOutputSchema(output *client.Schema) {
	members := output.ResourceFields["members"]
	members.Type = "array[snapshotGroupPreviewMember]"
	output.ResourceFields["members"] = members

	namespaces := output.ResourceFields["namespaces"]
	namespaces.Type = "array[snapshotGroupPreviewNamespace]"
	namespaces.Nullable = true
	output.ResourceFields["namespaces"] = namespaces

	warnings := output.ResourceFields["warnings"]
	warnings.Type = "array[string]"
	warnings.Nullable = true
	output.ResourceFields["warnings"] = warnings
}

func labelSelectorSchema(labelSelector *client.Schema) {
	matchExpressions := labelSelector.ResourceFields["matchExpressions"]
	matchExpressions.Type = "array[labelSelectorRequirement]"
	labelSelector.ResourceFields["matchExpressions"] = matchExpressions
}

func volumeAntiAffinityTermSchema(term *client.Schema) {
	// The schema reflector drops pointer fields, so the type must be set here
	// for the field to appear in the published schema at all.
	labelSelector := term.ResourceFields["labelSelector"]
	labelSelector.Type = "labelSelector"
	labelSelector.Nullable = true
	labelSelector.Create = true
	term.ResourceFields["labelSelector"] = labelSelector
}

func inheritedVolumeAntiAffinitySchema(fromPod *client.Schema) {
	for _, name := range []string{"requiredTerms", "preferredTerms"} {
		terms := fromPod.ResourceFields[name]
		terms.Type = "array[volumeAntiAffinityTerm]"
		fromPod.ResourceFields[name] = terms
	}
}

func kubernetesStatusSchema(status *client.Schema) {
	workloadsStatus := status.ResourceFields["workloadsStatus"]
	workloadsStatus.Type = "array[workloadStatus]"
	status.ResourceFields["workloadsStatus"] = workloadsStatus
}

func backupTargetSchema(backupTarget *client.Schema) {
	backupTarget.CollectionMethods = []string{"GET", "POST"}
	backupTarget.ResourceMethods = []string{"GET", "PUT", "DELETE"}

	backupTargetName := backupTarget.ResourceFields["name"]
	backupTargetName.Required = true
	backupTargetName.Unique = true
	backupTargetName.Create = true
	backupTarget.ResourceFields["name"] = backupTargetName

	backupTargetURL := backupTarget.ResourceFields["backupTargetURL"]
	backupTargetURL.Create = true
	backupTargetURL.Default = ""
	backupTarget.ResourceFields["backupTargetURL"] = backupTargetURL

	credentialSecret := backupTarget.ResourceFields["credentialSecret"]
	credentialSecret.Create = true
	credentialSecret.Default = ""
	backupTarget.ResourceFields["credentialSecret"] = credentialSecret

	backupTargetPollInterval := backupTarget.ResourceFields["pollInterval"]
	backupTargetPollInterval.Create = true
	backupTargetPollInterval.Default = "300"
	backupTarget.ResourceFields["pollInterval"] = backupTargetPollInterval

	backupTarget.ResourceActions = map[string]client.Action{
		"backupTargetSync": {
			Input:  "syncBackupResource",
			Output: "backupTargetListOutput",
		},
		"backupTargetUpdate": {
			Input:  "BackupTarget",
			Output: "backupTargetListOutput",
		},
	}
}

func backupVolumeSchema(backupVolume *client.Schema) {
	backupVolume.CollectionMethods = []string{"GET"}
	backupVolume.ResourceMethods = []string{"GET", "PUT", "DELETE"}
	backupVolume.ResourceActions = map[string]client.Action{
		"backupList": {
			Output: "backupListOutput",
		},
		"backupListByVolume": {
			Input:  "volume",
			Output: "backupListOutput",
		},
		"backupGet": {
			Input:  "backupInput",
			Output: "backup",
		},
		"backupDelete": {
			Input:  "backupInput",
			Output: "backupVolume",
		},
		"backupVolumeSync": {
			Input:  "syncBackupResource",
			Output: "backupVolumeListOutput",
		},
	}
}

func settingSchema(setting *client.Schema) {
	setting.CollectionMethods = []string{"GET"}
	setting.ResourceMethods = []string{"GET", "PUT"}

	settingName := setting.ResourceFields["name"]
	settingName.Required = true
	settingName.Unique = true
	setting.ResourceFields["name"] = settingName

	settingValue := setting.ResourceFields["value"]
	settingValue.Required = true
	settingValue.Update = true
	setting.ResourceFields["value"] = settingValue

	setting.ResourceFields["definition"] = client.Field{
		Type:     "settingDefinition",
		Nullable: false,
	}
}

func volumeSchema(volume *client.Schema) {
	volume.CollectionMethods = []string{"GET", "POST"}
	volume.ResourceMethods = []string{"GET", "DELETE"}

	volumeAntiAffinity := volume.ResourceFields["volumeAntiAffinity"]
	volumeAntiAffinity.Create = true
	volume.ResourceFields["volumeAntiAffinity"] = volumeAntiAffinity

	inheritedVolumeAntiAffinity := volume.ResourceFields["inheritedVolumeAntiAffinity"]
	inheritedVolumeAntiAffinity.Type = "inheritedVolumeAntiAffinity"
	inheritedVolumeAntiAffinity.Nullable = true
	inheritedVolumeAntiAffinity.Create = true
	volume.ResourceFields["inheritedVolumeAntiAffinity"] = inheritedVolumeAntiAffinity

	volume.ResourceActions = map[string]client.Action{
		"attach": {
			Input:  "attachInput",
			Output: "volume",
		},
		"detach": {
			Input:  "detachInput",
			Output: "volume",
		},
		"salvage": {
			Input:  "salvageInput",
			Output: "volume",
		},
		"activate": {
			Input:  "activateInput",
			Output: "volume",
		},
		"expand": {
			Input:  "expandInput",
			Output: "volume",
		},
		"cancelExpansion": {
			Output: "volume",
		},
		"offlineReplicaRebuilding": {
			Input:  "UpdateOfflineRebuildingInput",
			Output: "volume",
		},
		"trimFilesystem": {
			Output: "volume",
		},
		"snapshotPurge": {
			Output: "volume",
		},
		"snapshotCreate": {
			Input:  "snapshotInput",
			Output: "snapshot",
		},
		"snapshotGet": {
			Input:  "snapshotInput",
			Output: "snapshot",
		},
		"snapshotList": {
			Output: "snapshotListOutput",
		},
		"snapshotDelete": {
			Input:  "snapshotInput",
			Output: "volume",
		},
		"snapshotRevert": {
			Input:  "snapshotInput",
			Output: "snapshot",
		},
		"snapshotBackup": {
			Input:  "snapshotInput",
			Output: "volume",
		},

		"snapshotCRCreate": {
			Input:  "snapshotCRInput",
			Output: "snapshotCR",
		},
		"snapshotCRGet": {
			Input:  "snapshotCRInput",
			Output: "snapshotCR",
		},
		"snapshotCRList": {
			Output: "snapshotCRListOutput",
		},
		"snapshotCRDelete": {
			Input:  "snapshotCRInput",
			Output: "empty",
		},

		"recurringJobAdd": {
			Input:  "volumeRecurringJobInput",
			Output: "volumeRecurringJob",
		},

		"recurringJobList": {
			Output: "volumeRecurringJob",
		},

		"recurringJobDelete": {
			Input:  "volumeRecurringJobInput",
			Output: "volumeRecurringJob",
		},

		"updateReplicaCount": {
			Input: "UpdateReplicaCountInput",
		},

		"updateReplicaAutoBalance": {
			Input: "ReplicaAutoBalance",
		},

		"updateRebuildConcurrentSyncLimit": {
			Input: "UpdateRebuildConcurrentSyncLimitInput",
		},

		"updateDataLocality": {
			Input: "UpdateDataLocalityInput",
		},

		"updateAccessMode": {
			Input:  "UpdateAccessModeInput",
			Output: "volume",
		},

		"updateSnapshotDataIntegrity": {
			Input: "UpdateSnapshotDataIntegrityInput",
		},

		"updateSnapshotMaxCount": {
			Input: "UpdateSnapshotMaxCountInput",
		},

		"updateSnapshotMaxSize": {
			Input: "UpdateSnapshotMaxSizeInput",
		},

		"updateReplicaRebuildingBandwidthLimit": {
			Input: "UpdateReplicaRebuildingBandwidthLimitInput",
		},

		"updateUblkQueueDepth": {
			Input: "UpdateUblkQueueDepthInput",
		},

		"updateUblkNumberOfQueue": {
			Input: "UpdateUblkNumberOfQueueInput",
		},

		"updateBackupCompressionMethod": {
			Input: "UpdateBackupCompressionMethodInput",
		},

		"updateUnmapMarkSnapChainRemoved": {
			Input: "UpdateUnmapMarkSnapChainRemovedInput",
		},

		"updateReplicaSoftAntiAffinity": {
			Input: "UpdateReplicaSoftAntiAffinityInput",
		},

		"updateReplicaZoneSoftAntiAffinity": {
			Input: "UpdateReplicaZoneSoftAntiAffinityInput",
		},

		"updateReplicaDiskSoftAntiAffinity": {
			Input: "UpdateReplicaDiskSoftAntiAffinityInput",
		},

		"updateFreezeFilesystemForSnapshot": {
			Input: "UpdateFreezeFilesystemForSnapshotInput",
		},

		"updateBackupTargetName": {
			Input: "UpdateBackupTargetInput",
		},

		"pvCreate": {
			Input:  "PVCreateInput",
			Output: "volume",
		},

		"pvcCreate": {
			Input:  "PVCCreateInput",
			Output: "volume",
		},

		"jobList": {},

		"replicaRemove": {
			Input:  "replicaRemoveInput",
			Output: "volume",
		},

		"engineUpgrade": {
			Input: "engineUpgradeInput",
		},
	}
	volume.ResourceFields["controllers"] = client.Field{
		Type:     "array[controller]",
		Nullable: true,
	}
	volumeName := volume.ResourceFields["name"]
	volumeName.Create = true
	volumeName.Required = true
	volumeName.Unique = true
	volume.ResourceFields["name"] = volumeName

	volumeSize := volume.ResourceFields["size"]
	volumeSize.Create = true
	volumeSize.Required = true
	volumeSize.Default = "100G"
	volume.ResourceFields["size"] = volumeSize

	volumeFrontend := volume.ResourceFields["frontend"]
	volumeFrontend.Create = true
	volume.ResourceFields["frontend"] = volumeFrontend

	volumeFromBackup := volume.ResourceFields["fromBackup"]
	volumeFromBackup.Create = true
	volume.ResourceFields["fromBackup"] = volumeFromBackup

	volumeDataSource := volume.ResourceFields["dataSource"]
	volumeDataSource.Create = true
	volume.ResourceFields["dataSource"] = volumeDataSource

	volumeCloneMode := volume.ResourceFields["cloneMode"]
	volumeCloneMode.Create = true
	volume.ResourceFields["cloneMode"] = volumeCloneMode

	volumeNumberOfReplicas := volume.ResourceFields["numberOfReplicas"]
	volumeNumberOfReplicas.Create = true
	volumeNumberOfReplicas.Required = true
	volumeNumberOfReplicas.Default = 2
	volume.ResourceFields["numberOfReplicas"] = volumeNumberOfReplicas

	volumeDataLocality := volume.ResourceFields["dataLocality"]
	volumeDataLocality.Create = true
	volumeDataLocality.Default = longhorn.DataLocalityDisabled
	volume.ResourceFields["dataLocality"] = volumeDataLocality

	volumeSnapshotDataIntegrity := volume.ResourceFields["snapshotDataIntegrity"]
	volumeSnapshotDataIntegrity.Create = true
	volumeSnapshotDataIntegrity.Default = longhorn.SnapshotDataIntegrityIgnored
	volume.ResourceFields["snapshotDataIntegrity"] = volumeSnapshotDataIntegrity

	volumeBackupCompressionMethod := volume.ResourceFields["backupCompressionMethod"]
	volumeBackupCompressionMethod.Create = true
	volumeBackupCompressionMethod.Default = longhorn.BackupCompressionMethodLz4
	volume.ResourceFields["backupCompressionMethod"] = volumeBackupCompressionMethod

	volumeAccessMode := volume.ResourceFields["accessMode"]
	volumeAccessMode.Create = true
	volumeAccessMode.Default = longhorn.AccessModeReadWriteOnce
	volume.ResourceFields["accessMode"] = volumeAccessMode

	volumeEndpointNetwork := volume.ResourceFields["endpointNetwork"]
	volumeEndpointNetwork.Create = true
	volume.ResourceFields["endpointNetwork"] = volumeEndpointNetwork

	volumeStaleReplicaTimeout := volume.ResourceFields["staleReplicaTimeout"]
	volumeStaleReplicaTimeout.Create = true
	volumeStaleReplicaTimeout.Default = 2880
	volume.ResourceFields["staleReplicaTimeout"] = volumeStaleReplicaTimeout

	volumeBackingImage := volume.ResourceFields["backingImage"]
	volumeBackingImage.Create = true
	volume.ResourceFields["backingImage"] = volumeBackingImage

	replicas := volume.ResourceFields["replicas"]
	replicas.Type = "array[replica]"
	volume.ResourceFields["replicas"] = replicas

	recurringJobSelector := volume.ResourceFields["recurringJobSelector"]
	recurringJobSelector.Create = true
	recurringJobSelector.Default = nil
	recurringJobSelector.Type = "array[volumeRecurringJob]"
	volume.ResourceFields["recurringJobSelector"] = recurringJobSelector

	standby := volume.ResourceFields["standby"]
	standby.Create = true
	standby.Default = false
	volume.ResourceFields["standby"] = standby

	revisionCounterDisabled := volume.ResourceFields["revisionCounterDisabled"]
	revisionCounterDisabled.Required = true
	revisionCounterDisabled.Create = true
	revisionCounterDisabled.Default = false
	volume.ResourceFields["revisionCounterDisabled"] = revisionCounterDisabled

	unmapMarkSnapChainRemoved := volume.ResourceFields["unmapMarkSnapChainRemoved"]
	unmapMarkSnapChainRemoved.Required = true
	unmapMarkSnapChainRemoved.Create = true
	unmapMarkSnapChainRemoved.Default = longhorn.UnmapMarkSnapChainRemovedIgnored
	volume.ResourceFields["unmapMarkSnapChainRemoved"] = unmapMarkSnapChainRemoved

	replicaSoftAntiAffinity := volume.ResourceFields["replicaSoftAntiAffinity"]
	replicaSoftAntiAffinity.Required = true
	replicaSoftAntiAffinity.Create = true
	replicaSoftAntiAffinity.Default = longhorn.ReplicaSoftAntiAffinityDefault
	volume.ResourceFields["replicaSoftAntiAffinity"] = replicaSoftAntiAffinity

	replicaZoneSoftAntiAffinity := volume.ResourceFields["replicaZoneSoftAntiAffinity"]
	replicaZoneSoftAntiAffinity.Required = true
	replicaZoneSoftAntiAffinity.Create = true
	replicaZoneSoftAntiAffinity.Default = longhorn.ReplicaZoneSoftAntiAffinityDefault
	volume.ResourceFields["replicaZoneSoftAntiAffinity"] = replicaZoneSoftAntiAffinity

	replicaDiskSoftAntiAffinity := volume.ResourceFields["replicaDiskSoftAntiAffinity"]
	replicaDiskSoftAntiAffinity.Required = true
	replicaDiskSoftAntiAffinity.Create = true
	replicaDiskSoftAntiAffinity.Default = longhorn.ReplicaDiskSoftAntiAffinityDefault
	volume.ResourceFields["replicaDiskSoftAntiAffinity"] = replicaDiskSoftAntiAffinity

	rebuildConcurrentSyncLimit := volume.ResourceFields["rebuildConcurrentSyncLimit"]
	rebuildConcurrentSyncLimit.Create = true
	rebuildConcurrentSyncLimit.Default = 0
	volume.ResourceFields["rebuildConcurrentSyncLimit"] = rebuildConcurrentSyncLimit

	dataEngine := volume.ResourceFields["dataEngine"]
	dataEngine.Required = true
	dataEngine.Create = true
	dataEngine.Default = longhorn.DataEngineTypeV1
	volume.ResourceFields["dataEngine"] = dataEngine

	dataLayout := volume.ResourceFields["dataLayout"]
	dataLayout.Create = true
	volume.ResourceFields["dataLayout"] = dataLayout
	provisioningMode := volume.ResourceFields["provisioningMode"]
	provisioningMode.Create = true
	volume.ResourceFields["provisioningMode"] = provisioningMode

	conditions := volume.ResourceFields["conditions"]
	conditions.Type = "map[volumeCondition]"
	volume.ResourceFields["conditions"] = conditions

	diskSelector := volume.ResourceFields["diskSelector"]
	diskSelector.Create = true
	volume.ResourceFields["diskSelector"] = diskSelector

	nodeSelector := volume.ResourceFields["nodeSelector"]
	nodeSelector.Create = true
	volume.ResourceFields["nodeSelector"] = nodeSelector

	kubernetesStatus := volume.ResourceFields["kubernetesStatus"]
	kubernetesStatus.Type = "kubernetesStatus"
	volume.ResourceFields["kubernetesStatus"] = kubernetesStatus

	cloneStatus := volume.ResourceFields["cloneStatus"]
	cloneStatus.Type = "cloneStatus"
	volume.ResourceFields["cloneStatus"] = cloneStatus

	backupStatus := volume.ResourceFields["backupStatus"]
	backupStatus.Type = "array[backupStatus]"
	volume.ResourceFields["backupStatus"] = backupStatus

	restoreStatus := volume.ResourceFields["restoreStatus"]
	restoreStatus.Type = "array[restoreStatus]"
	volume.ResourceFields["restoreStatus"] = restoreStatus

	purgeStatus := volume.ResourceFields["purgeStatus"]
	purgeStatus.Type = "array[purgeStatus]"
	volume.ResourceFields["purgeStatus"] = purgeStatus

	rebuildStatus := volume.ResourceFields["rebuildStatus"]
	rebuildStatus.Type = "array[rebuildStatus]"
	volume.ResourceFields["rebuildStatus"] = rebuildStatus

	volumeAttachment := volume.ResourceFields["volumeAttachment"]
	volumeAttachment.Type = "volumeAttachment"
	volume.ResourceFields["volumeAttachment"] = volumeAttachment
}

func snapshotSchema(snapshot *client.Schema) {
	children := snapshot.ResourceFields["children"]
	children.Type = "map[bool]"
	snapshot.ResourceFields["children"] = children
}

func snapshotCRSchema(snapshotCR *client.Schema) {
	children := snapshotCR.ResourceFields["children"]
	children.Type = "map[bool]"
	snapshotCR.ResourceFields["children"] = children
}

func backupTargetListOutputSchema(backupTargetList *client.Schema) {
	data := backupTargetList.ResourceFields["data"]
	data.Type = "array[backupTarget]"
	backupTargetList.ResourceFields["data"] = data
}

func backupVolumeListOutputSchema(backupVolumeList *client.Schema) {
	data := backupVolumeList.ResourceFields["data"]
	data.Type = "array[backupVolume]"
	backupVolumeList.ResourceFields["data"] = data
}

func backupListOutputSchema(backupList *client.Schema) {
	data := backupList.ResourceFields["data"]
	data.Type = "array[backup]"
	backupList.ResourceFields["data"] = data
}

func snapshotListOutputSchema(snapshotList *client.Schema) {
	data := snapshotList.ResourceFields["data"]
	data.Type = "array[snapshot]"
	snapshotList.ResourceFields["data"] = data
}

func systemBackupSchema(systemBackup *client.Schema) {
	systemBackup.CollectionMethods = []string{"GET", "POST"}
	systemBackup.ResourceMethods = []string{"GET", "DELETE"}

	name := systemBackup.ResourceFields["name"]
	name.Required = true
	name.Unique = true
	name.Create = true
	systemBackup.ResourceFields["name"] = name
}

func systemRestoreSchema(systemRestore *client.Schema) {
	systemRestore.CollectionMethods = []string{"GET", "POST"}
	systemRestore.ResourceMethods = []string{"GET", "DELETE"}

	name := systemRestore.ResourceFields["name"]
	name.Required = true
	name.Unique = true
	name.Create = true
	systemRestore.ResourceFields["name"] = name

	systemBackup := systemRestore.ResourceFields["systemBackup"]
	systemBackup.Required = true
	systemBackup.Unique = true
	systemRestore.ResourceFields["systemBackup"] = systemBackup
}

func snapshotCRListOutputSchema(snapshotList *client.Schema) {
	data := snapshotList.ResourceFields["data"]
	data.Type = "array[snapshotCR]"
	snapshotList.ResourceFields["data"] = data
}

func attachmentSchema(attachment *client.Schema) {
	conditions := attachment.ResourceFields["conditions"]
	conditions.Type = "array[longhornCondition]"
	attachment.ResourceFields["conditions"] = conditions
}

func volumeAttachmentSchema(volumeAttachment *client.Schema) {
	attachments := volumeAttachment.ResourceFields["attachments"]
	attachments.Type = "map[attachment]"
	volumeAttachment.ResourceFields["attachments"] = attachments
}

func toEmptyResource() *Empty {
	return &Empty{
		Resource: client.Resource{
			Type: "empty",
		},
	}
}

func toSettingResource(setting *longhorn.Setting) *Setting {
	definition, _ := types.GetSettingDefinition(types.SettingName(setting.Name))

	return &Setting{
		Resource: client.Resource{
			Id:    setting.Name,
			Type:  "setting",
			Links: map[string]string{},
		},
		Applied: setting.Status.Applied,
		Name:    setting.Name,
		Value:   setting.Value,

		Definition: definition,
	}
}

func toSettingCollection(settings []*longhorn.Setting) *client.GenericCollection {
	data := []interface{}{}
	for _, setting := range settings {
		data = append(data, toSettingResource(setting))
	}
	return &client.GenericCollection{Data: data, Collection: client.Collection{ResourceType: "setting"}}
}

func toVolumeResource(v *longhorn.Volume, vefs []*longhorn.EngineFrontend, ves []*longhorn.Engine, vrs []*longhorn.Replica, backups []*longhorn.Backup, lhVolumeAttachment *longhorn.VolumeAttachment, apiContext *api.ApiContext) *Volume {
	var ve *longhorn.Engine
	controllers := []Controller{}
	backupStatus := []BackupStatus{}
	restoreStatus := []RestoreStatus{}
	var purgeStatuses []PurgeStatus
	rebuildStatuses := []RebuildStatus{}
	volumeAttachment := VolumeAttachment{
		Attachments: make(map[string]Attachment),
		Volume:      v.Name,
	}
	// Build engine-name -> EFs map so we can merge EF endpoint into Controller.
	// For v2, the engine itself has no endpoint; the EF provides it. A shared
	// block volume has an EF on every attached node for the same engine.
	efsByEngine := map[string][]*longhorn.EngineFrontend{}
	for _, ef := range vefs {
		if ef.Spec.EngineName != "" {
			efsByEngine[ef.Spec.EngineName] = append(efsByEngine[ef.Spec.EngineName], ef)
		}
	}
	if util.IsSharedBlockVolume(v) {
		for _, efs := range efsByEngine {
			// The current (active) EF of the engine comes first.
			sort.Slice(efs, func(i, j int) bool {
				if efs[i].Spec.Active != efs[j].Spec.Active {
					return efs[i].Spec.Active
				}
				return efs[i].Name < efs[j].Name
			})
		}
	}
	for _, e := range ves {
		actualSize := int64(0)
		snapshots := e.Status.Snapshots
		for _, snapshot := range snapshots {
			snapshotSize, err := util.ConvertSize(snapshot.Size)
			if err != nil {
				logrus.WithError(err).Warnf("api: failed to convert snapshot size %v for volume %v", snapshot.Size, v.Name)
				continue
			}
			actualSize += snapshotSize
		}
		newController := func(ef *longhorn.EngineFrontend) Controller {
			endpoint := e.Status.Endpoint
			controllerNodeID := e.Spec.NodeID
			controllerSize := e.Status.CurrentSize
			// For v2, the engine has no endpoint; use the matching EF's endpoint.
			// Keep engine size as the source of truth, but for an attached volume
			// do not expose a newer size until the frontend is also serving it.
			if ef != nil {
				controllerNodeID = ef.Spec.NodeID
				if ef.Status.Endpoint != "" {
					endpoint = ef.Status.Endpoint
				}
				// For an attached volume, also use the frontend size as a source
				// of truth. If the frontend lags the backend engine, keep
				// returning the older size until the frontend catches up.
				if v.Status.State == longhorn.VolumeStateAttached &&
					ef.Status.Endpoint != "" &&
					ef.Status.CurrentSize > 0 &&
					ef.Status.CurrentSize < controllerSize {
					controllerSize = ef.Status.CurrentSize
				}
			}
			return Controller{
				Instance: Instance{
					Name:                e.Name,
					Running:             e.Status.CurrentState == longhorn.InstanceStateRunning,
					NodeID:              controllerNodeID,
					Address:             e.Status.IP,
					Image:               e.Spec.Image,
					CurrentImage:        e.Status.CurrentImage,
					InstanceManagerName: e.Status.InstanceManagerName,
				},
				Size:                             strconv.FormatInt(controllerSize, 10),
				ActualSize:                       strconv.FormatInt(actualSize, 10),
				Endpoint:                         endpoint,
				LastRestoredBackup:               e.Status.LastRestoredBackup,
				RequestedBackupRestore:           e.Spec.RequestedBackupRestore,
				IsExpanding:                      e.Status.IsExpanding,
				LastExpansionError:               e.Status.LastExpansionError,
				LastExpansionFailedAt:            e.Status.LastExpansionFailedAt,
				UnmapMarkSnapChainRemovedEnabled: e.Status.UnmapMarkSnapChainRemovedEnabled,
			}
		}

		var ef *longhorn.EngineFrontend
		if efs := efsByEngine[e.Name]; len(efs) > 0 {
			// Other volumes keep using the last EF of the engine.
			ef = efs[len(efs)-1]
			if util.IsSharedBlockVolume(v) {
				ef = efs[0]
			}
		}
		controller := newController(ef)
		controllerNodeID := controller.NodeID
		controllers = append(controllers, controller)
		// Report the EFs of a shared block volume on the other attached nodes
		// as well, so that each node finds the endpoint of its own EF.
		if util.IsSharedBlockVolume(v) && ef != nil {
			for _, otherEF := range efsByEngine[e.Name][1:] {
				if otherEF.DeletionTimestamp == nil {
					controllers = append(controllers, newController(otherEF))
				}
			}
		}

		if controllerNodeID == v.Status.CurrentNodeID {
			ve = e
		}
		rs := e.Status.RestoreStatus
		if rs != nil {
			replicas := util.GetSortedKeysFromMap(rs)
			for _, replica := range replicas {
				restoreStatus = append(restoreStatus, RestoreStatus{
					Resource:     client.Resource{},
					Replica:      datastore.ReplicaAddressToReplicaName(replica, vrs),
					IsRestoring:  rs[replica].IsRestoring,
					LastRestored: rs[replica].LastRestored,
					Progress:     rs[replica].Progress,
					Error:        rs[replica].Error,
					Filename:     rs[replica].Filename,
					State:        rs[replica].State,
					BackupURL:    rs[replica].BackupURL,
				})
			}
		}
		purgeStatus := e.Status.PurgeStatus
		if purgeStatus != nil {
			replicas := util.GetSortedKeysFromMap(purgeStatus)
			for _, replica := range replicas {
				purgeStatuses = append(purgeStatuses, PurgeStatus{
					Resource:  client.Resource{},
					Replica:   datastore.ReplicaAddressToReplicaName(replica, vrs),
					Error:     purgeStatus[replica].Error,
					IsPurging: purgeStatus[replica].IsPurging,
					Progress:  purgeStatus[replica].Progress,
					State:     purgeStatus[replica].State,
				})
			}
		}
		rebuildStatus := e.Status.RebuildStatus
		if rebuildStatus != nil {
			replicas := util.GetSortedKeysFromMap(rebuildStatus)
			for _, replica := range replicas {
				status := RebuildStatus{
					Resource:        client.Resource{},
					Replica:         datastore.ReplicaAddressToReplicaName(replica, vrs),
					Error:           rebuildStatus[replica].Error,
					IsRebuilding:    rebuildStatus[replica].IsRebuilding,
					Progress:        rebuildStatus[replica].Progress,
					State:           rebuildStatus[replica].State,
					FromReplicaList: datastore.ReplicaAddressListToReplicaNameList(rebuildStatus[replica].FromReplicaAddressList, vrs),
				}
				// For backward compatibility
				if len(rebuildStatus[replica].FromReplicaAddressList) == 0 && rebuildStatus[replica].FromReplicaAddress != "" {
					status.FromReplicaList = []string{datastore.ReplicaAddressToReplicaName(rebuildStatus[replica].FromReplicaAddress, vrs)}
				}
				rebuildStatuses = append(rebuildStatuses, status)
			}
		}
	}

	replicas := []Replica{}
	for _, r := range vrs {
		mode := ""
		if ve != nil && ve.Status.ReplicaModeMap != nil {
			mode = string(ve.Status.ReplicaModeMap[r.Name])
		}
		replicas = append(replicas, Replica{
			Instance: Instance{
				Name:                r.Name,
				Running:             r.Status.CurrentState == longhorn.InstanceStateRunning,
				Address:             r.Status.IP,
				NodeID:              r.Spec.NodeID,
				Image:               r.Spec.Image,
				CurrentImage:        r.Status.CurrentImage,
				InstanceManagerName: r.Status.InstanceManagerName,
			},
			DiskID:     r.Spec.DiskID,
			DiskPath:   r.Spec.DiskPath,
			DataPath:   types.GetReplicaDataPath(r.Spec.DiskPath, r.Spec.DataDirectoryName),
			Mode:       mode,
			FailedAt:   r.Spec.FailedAt,
			DataEngine: string(r.Spec.DataEngine),
		})
	}

	for _, b := range backups {
		backupStatus = append(backupStatus, BackupStatus{
			Resource:  client.Resource{},
			Name:      b.Name,
			Snapshot:  b.Status.SnapshotName,
			Progress:  b.Status.Progress,
			BackupURL: b.Status.URL,
			Error:     b.Status.Error,
			State:     string(b.Status.State),
			Replica:   datastore.ReplicaAddressToReplicaName(b.Status.ReplicaAddress, vrs),
			Size:      b.Status.Size,
		})
	}

	if lhVolumeAttachment != nil {
		for k, v := range lhVolumeAttachment.Spec.AttachmentTickets {
			if v != nil {
				volumeAttachment.Attachments[k] = Attachment{
					AttachmentID:   v.ID,
					AttachmentType: string(v.Type),
					NodeID:         v.NodeID,
					Parameters:     v.Parameters,
				}
			}
		}
		for k, v := range lhVolumeAttachment.Status.AttachmentTicketStatuses {
			if v == nil {
				continue
			}
			attachment, ok := volumeAttachment.Attachments[k]
			if !ok {
				continue
			}
			attachment.Satisfied = longhorn.IsAttachmentTicketSatisfied(attachment.AttachmentID, lhVolumeAttachment)
			attachment.Conditions = v.Conditions
			volumeAttachment.Attachments[k] = attachment
		}
	}

	// The volume is not ready for workloads if:
	//   1. It's auto attached.
	//   2. It fails to schedule replicas during the volume creation,
	//      in which case scheduling failure will happen when the volume is detached.
	//      In other cases, scheduling failure only happens when the volume is attached.
	//   3. It's faulted.
	//   4. It's restore pending.
	//   5. It's failed to clone
	ready, notReadyMessage := types.IsVolumeReady(v, vrs, types.VolumeOperationGeneric)

	r := &Volume{
		Resource: client.Resource{
			Id:      v.Name,
			Type:    "volume",
			Actions: map[string]string{},
			Links:   map[string]string{},
		},
		Name:                            v.Name,
		Size:                            strconv.FormatInt(v.Spec.Size, 10),
		Frontend:                        v.Spec.Frontend,
		DisableFrontend:                 v.Spec.DisableFrontend,
		LastAttachedBy:                  v.Spec.LastAttachedBy,
		FromBackup:                      v.Spec.FromBackup,
		DataSource:                      v.Spec.DataSource,
		CloneMode:                       v.Spec.CloneMode,
		NumberOfReplicas:                v.Spec.NumberOfReplicas,
		ReplicaAutoBalance:              v.Spec.ReplicaAutoBalance,
		RebuildConcurrentSyncLimit:      v.Spec.RebuildConcurrentSyncLimit,
		DataLocality:                    v.Spec.DataLocality,
		SnapshotDataIntegrity:           v.Spec.SnapshotDataIntegrity,
		SnapshotMaxCount:                v.Spec.SnapshotMaxCount,
		SnapshotMaxSize:                 strconv.FormatInt(v.Spec.SnapshotMaxSize, 10),
		ReplicaRebuildingBandwidthLimit: v.Spec.ReplicaRebuildingBandwidthLimit,
		UblkQueueDepth:                  v.Spec.UblkQueueDepth,
		UblkNumberOfQueue:               v.Spec.UblkNumberOfQueue,
		NvmeTcpNrIoQueues:               v.Spec.NvmeTcpNrIoQueues,
		BackupCompressionMethod:         v.Spec.BackupCompressionMethod,
		BackupBlockSize:                 strconv.FormatInt(v.Spec.BackupBlockSize, 10),
		StaleReplicaTimeout:             v.Spec.StaleReplicaTimeout,
		Created:                         v.CreationTimestamp.String(),
		Image:                           v.Spec.Image,
		BackingImage:                    v.Spec.BackingImage,
		Standby:                         v.Spec.Standby,
		DiskSelector:                    v.Spec.DiskSelector,
		NodeSelector:                    v.Spec.NodeSelector,
		TopologyRequirement:             v.Spec.TopologyRequirement,
		VolumeAntiAffinity:              v.Spec.VolumeAntiAffinity,
		InheritedVolumeAntiAffinity:     v.Spec.InheritedVolumeAntiAffinity,
		RestoreVolumeRecurringJob:       v.Spec.RestoreVolumeRecurringJob,
		FreezeFilesystemForSnapshot:     v.Spec.FreezeFilesystemForSnapshot,
		BackupTargetName:                v.Spec.BackupTargetName,
		DataLayout:                      v.Spec.DataLayout,

		State:                       v.Status.State,
		Robustness:                  v.Status.Robustness,
		CurrentImage:                v.Status.CurrentImage,
		LastBackup:                  v.Status.LastBackup,
		LastBackupAt:                v.Status.LastBackupAt,
		RestoreRequired:             v.Status.RestoreRequired,
		RestoreInitiated:            v.Status.RestoreInitiated,
		RevisionCounterDisabled:     v.Spec.RevisionCounterDisabled,
		UnmapMarkSnapChainRemoved:   v.Spec.UnmapMarkSnapChainRemoved,
		ReplicaSoftAntiAffinity:     v.Spec.ReplicaSoftAntiAffinity,
		ReplicaZoneSoftAntiAffinity: v.Spec.ReplicaZoneSoftAntiAffinity,
		ReplicaDiskSoftAntiAffinity: v.Spec.ReplicaDiskSoftAntiAffinity,
		DataEngine:                  v.Spec.DataEngine,
		ProvisioningMode:            v.Spec.ProvisioningMode,
		Ready:                       ready,
		NotReadyMessage:             notReadyMessage,

		AccessMode:        v.Spec.AccessMode,
		ShareEndpoint:     v.Status.ShareEndpoint,
		ShareState:        v.Status.ShareState,
		OfflineRebuilding: v.Spec.OfflineRebuilding,

		Migratable: v.Spec.Migratable,

		EndpointNetwork:        v.Spec.EndpointNetwork,
		CurrentEndpointNetwork: v.Status.EndpointNetwork,
		SharedBlock:            v.Spec.SharedBlock,
		FrontendNodeIDs:        v.Status.FrontendNodeIDs,

		Encrypted: v.Spec.Encrypted,

		Conditions:       sliceToMap(v.Status.Conditions),
		KubernetesStatus: v.Status.KubernetesStatus,
		CloneStatus:      v.Status.CloneStatus,

		Controllers:      controllers,
		Replicas:         replicas,
		BackupStatus:     backupStatus,
		RestoreStatus:    restoreStatus,
		PurgeStatus:      purgeStatuses,
		RebuildStatus:    rebuildStatuses,
		VolumeAttachment: volumeAttachment,
	}

	// api attach & detach calls are always allowed
	// the volume manager is responsible for handling them appropriately
	actions := map[string]struct{}{
		"attach": {},
		"detach": {},
	}

	if v.Status.Robustness == longhorn.VolumeRobustnessFaulted {
		actions["salvage"] = struct{}{}
	} else {

		actions["snapshotCRCreate"] = struct{}{}
		actions["snapshotCRGet"] = struct{}{}
		actions["snapshotCRList"] = struct{}{}
		actions["snapshotCRDelete"] = struct{}{}
		actions["snapshotBackup"] = struct{}{}

		switch v.Status.State {
		case longhorn.VolumeStateDetached:
			actions["activate"] = struct{}{}
			actions["expand"] = struct{}{}
			actions["cancelExpansion"] = struct{}{}
			actions["offlineReplicaRebuilding"] = struct{}{}
			actions["replicaRemove"] = struct{}{}
			actions["engineUpgrade"] = struct{}{}
			actions["pvCreate"] = struct{}{}
			actions["pvcCreate"] = struct{}{}
			actions["updateDataLocality"] = struct{}{}
			actions["updateAccessMode"] = struct{}{}
			actions["updateReplicaAutoBalance"] = struct{}{}
			actions["updateRebuildConcurrentSyncLimit"] = struct{}{}
			actions["updateUnmapMarkSnapChainRemoved"] = struct{}{}
			actions["updateSnapshotDataIntegrity"] = struct{}{}
			actions["updateSnapshotMaxCount"] = struct{}{}
			actions["updateSnapshotMaxSize"] = struct{}{}
			actions["updateReplicaRebuildingBandwidthLimit"] = struct{}{}
			actions["updateUblkQueueDepth"] = struct{}{}
			actions["updateUblkNumberOfQueue"] = struct{}{}
			actions["updateBackupCompressionMethod"] = struct{}{}
			actions["updateReplicaSoftAntiAffinity"] = struct{}{}
			actions["updateReplicaZoneSoftAntiAffinity"] = struct{}{}
			actions["updateReplicaDiskSoftAntiAffinity"] = struct{}{}
			actions["updateFreezeFilesystemForSnapshot"] = struct{}{}
			actions["updateBackupTargetName"] = struct{}{}
			actions["recurringJobAdd"] = struct{}{}
			actions["recurringJobDelete"] = struct{}{}
			actions["recurringJobList"] = struct{}{}
		case longhorn.VolumeStateAttaching:
			actions["cancelExpansion"] = struct{}{}
			actions["offlineReplicaRebuilding"] = struct{}{}
			actions["recurringJobAdd"] = struct{}{}
			actions["recurringJobDelete"] = struct{}{}
			actions["recurringJobList"] = struct{}{}
		case longhorn.VolumeStateAttached:
			actions["activate"] = struct{}{}
			actions["expand"] = struct{}{}
			actions["snapshotPurge"] = struct{}{}
			// Deprecated, replaced by snapshotCRCreate
			actions["snapshotCreate"] = struct{}{}
			actions["snapshotList"] = struct{}{}
			actions["snapshotGet"] = struct{}{}
			actions["snapshotDelete"] = struct{}{}
			actions["snapshotRevert"] = struct{}{}
			actions["replicaRemove"] = struct{}{}
			actions["engineUpgrade"] = struct{}{}
			actions["updateReplicaCount"] = struct{}{}
			actions["updateDataLocality"] = struct{}{}
			actions["updateReplicaAutoBalance"] = struct{}{}
			actions["updateRebuildConcurrentSyncLimit"] = struct{}{}
			actions["updateUnmapMarkSnapChainRemoved"] = struct{}{}
			actions["updateSnapshotDataIntegrity"] = struct{}{}
			actions["updateSnapshotMaxCount"] = struct{}{}
			actions["updateSnapshotMaxSize"] = struct{}{}
			actions["updateReplicaRebuildingBandwidthLimit"] = struct{}{}
			actions["updateBackupCompressionMethod"] = struct{}{}
			actions["updateReplicaSoftAntiAffinity"] = struct{}{}
			actions["updateReplicaZoneSoftAntiAffinity"] = struct{}{}
			actions["updateReplicaDiskSoftAntiAffinity"] = struct{}{}
			actions["updateFreezeFilesystemForSnapshot"] = struct{}{}
			actions["updateBackupTargetName"] = struct{}{}
			actions["pvCreate"] = struct{}{}
			actions["pvcCreate"] = struct{}{}
			actions["cancelExpansion"] = struct{}{}
			actions["offlineReplicaRebuilding"] = struct{}{}
			actions["trimFilesystem"] = struct{}{}
			actions["recurringJobAdd"] = struct{}{}
			actions["recurringJobDelete"] = struct{}{}
			actions["recurringJobList"] = struct{}{}
		}
	}

	for action := range actions {
		r.Actions[action] = apiContext.UrlBuilder.ActionLink(r.Resource, action)
	}

	return r
}

func toSnapshotCRResource(s *longhorn.Snapshot) *SnapshotCR {
	if s == nil {
		return nil
	}

	getLabels := func() map[string]string {
		if len(s.Spec.Labels) > 0 {
			return s.Spec.Labels
		}
		return s.Status.Labels
	}

	return &SnapshotCR{
		Resource: client.Resource{
			Id:   s.Name,
			Type: "snapshotCR",
		},
		Name:           s.Name,
		CRCreationTime: s.CreationTimestamp.Format(time.RFC3339),
		Volume:         s.Spec.Volume,
		CreateSnapshot: s.Spec.CreateSnapshot,
		Parent:         s.Status.Parent,
		Children:       s.Status.Children,
		MarkRemoved:    s.Status.MarkRemoved,
		UserCreated:    s.Status.UserCreated,
		CreationTime:   s.Status.CreationTime,
		Size:           s.Status.Size,
		Labels:         getLabels(),
		OwnerID:        s.Status.OwnerID,
		Error:          s.Status.Error,
		RestoreSize:    s.Status.RestoreSize,
		ReadyToUse:     s.Status.ReadyToUse,
		Checksum:       s.Status.Checksum,
		SnapshotGroup:  s.Labels[types.GetLonghornLabelKey(types.LonghornLabelSnapshotGroup)],
	}
}

func toSnapshotCRCollection(snapCRs map[string]*longhorn.Snapshot) *client.GenericCollection {
	data := []interface{}{}

	for _, v := range snapCRs {
		data = append(data, toSnapshotCRResource(v))
	}
	return &client.GenericCollection{Data: data, Collection: client.Collection{ResourceType: "snapshotCR"}}
}

func toSnapshotResource(s *longhorn.SnapshotInfo, checksum, snapshotGroup string) *Snapshot {
	if s == nil {
		return nil
	}
	return &Snapshot{
		Resource: client.Resource{
			Id:   s.Name,
			Type: "snapshot",
		},
		SnapshotInfo:  *s,
		Checksum:      checksum,
		SnapshotGroup: snapshotGroup,
	}
}

func toSnapshotCollection(ssList map[string]*longhorn.SnapshotInfo, ssListRO map[string]*longhorn.Snapshot) *client.GenericCollection {
	data := []interface{}{}

	for name, v := range ssList {
		checksum := ""
		snapshotGroup := ""
		if ssListRO != nil {
			if ssRO, ok := ssListRO[name]; ok {
				checksum = ssRO.Status.Checksum
				snapshotGroup = ssRO.Labels[types.GetLonghornLabelKey(types.LonghornLabelSnapshotGroup)]
			}
		}
		data = append(data, toSnapshotResource(v, checksum, snapshotGroup))
	}
	return &client.GenericCollection{Data: data, Collection: client.Collection{ResourceType: "snapshot"}}
}

func toVolumeRecurringJobResource(obj *longhorn.VolumeRecurringJob) *VolumeRecurringJob {
	if obj == nil {
		return nil
	}
	return &VolumeRecurringJob{
		Resource: client.Resource{
			Id:   obj.Name,
			Type: "volumeRecurringJob",
		},
		VolumeRecurringJob: *obj,
	}
}

func toVolumeRecurringJobCollection(recurringJobs map[string]*longhorn.VolumeRecurringJob) *client.GenericCollection {
	data := []interface{}{}
	for _, recurringJob := range recurringJobs {
		data = append(data, toVolumeRecurringJobResource(recurringJob))
	}
	return &client.GenericCollection{Data: data, Collection: client.Collection{ResourceType: "volumeRecurringJob"}}
}

func toBackupTargetResource(bt *longhorn.BackupTarget, apiContext *api.ApiContext) *BackupTarget {
	if bt == nil {
		return nil
	}

	res := &BackupTarget{
		Resource: client.Resource{
			Id:    bt.Name,
			Type:  "backupTarget",
			Links: map[string]string{},
		},
		BackupTarget: engineapi.BackupTarget{
			Name:             bt.Name,
			BackupTargetURL:  bt.Spec.BackupTargetURL,
			CredentialSecret: bt.Spec.CredentialSecret,
			PollInterval:     bt.Spec.PollInterval.Duration.String(),
			Available:        bt.Status.Available,
			Message:          types.GetCondition(bt.Status.Conditions, longhorn.BackupTargetConditionTypeUnavailable).Message,
		},
	}
	res.Actions = map[string]string{
		"backupTargetSync":   apiContext.UrlBuilder.ActionLink(res.Resource, "backupTargetSync"),
		"backupTargetUpdate": apiContext.UrlBuilder.ActionLink(res.Resource, "backupTargetUpdate"),
	}

	return res
}

func toBackupVolumeResource(bv *longhorn.BackupVolume, apiContext *api.ApiContext) *BackupVolume {
	if bv == nil {
		return nil
	}
	b := &BackupVolume{
		Resource: client.Resource{
			Id:    bv.Name,
			Type:  "backupVolume",
			Links: map[string]string{},
		},
		Name:                 bv.Name,
		Size:                 bv.Status.Size,
		Labels:               bv.Status.Labels,
		Created:              bv.Status.CreatedAt,
		LastBackupName:       bv.Status.LastBackupName,
		LastBackupAt:         bv.Status.LastBackupAt,
		DataStored:           bv.Status.DataStored,
		Messages:             bv.Status.Messages,
		BackingImageName:     bv.Status.BackingImageName,
		BackingImageChecksum: bv.Status.BackingImageChecksum,
		StorageClassName:     bv.Status.StorageClassName,
		BackupTargetName:     bv.Spec.BackupTargetName,
		VolumeName:           bv.Spec.VolumeName,

		LinkedCloneSourceVolume:   bv.Status.LinkedCloneSourceVolume,
		LinkedCloneSourceSnapshot: bv.Status.LinkedCloneSourceSnapshot,
	}
	b.Actions = map[string]string{
		"backupList":         apiContext.UrlBuilder.ActionLink(b.Resource, "backupList"),
		"backupListByVolume": apiContext.UrlBuilder.ActionLink(b.Resource, "backupListByVolume"),
		"backupGet":          apiContext.UrlBuilder.ActionLink(b.Resource, "backupGet"),
		"backupDelete":       apiContext.UrlBuilder.ActionLink(b.Resource, "backupDelete"),
		"backupVolumeSync":   apiContext.UrlBuilder.ActionLink(b.Resource, "backupVolumeSync"),
	}
	return b
}

func toBackupTargetCollection(bts []*longhorn.BackupTarget, apiContext *api.ApiContext) *client.GenericCollection {
	data := []interface{}{}
	for _, bt := range bts {
		data = append(data, toBackupTargetResource(bt, apiContext))
	}
	return &client.GenericCollection{Data: data, Collection: client.Collection{ResourceType: "backupTarget"}}
}

func toBackupVolumeCollection(bvs []*longhorn.BackupVolume, apiContext *api.ApiContext) *client.GenericCollection {
	data := []interface{}{}
	for _, bv := range bvs {
		data = append(data, toBackupVolumeResource(bv, apiContext))
	}
	return &client.GenericCollection{Data: data, Collection: client.Collection{ResourceType: "backupVolume"}}
}

func toBackupBackingImageResource(bbi *longhorn.BackupBackingImage, apiContext *api.ApiContext) *BackupBackingImage {
	if bbi == nil {
		return nil
	}

	backupBackingImage := &BackupBackingImage{
		Resource: client.Resource{
			Id:    bbi.Name,
			Type:  "backupBackingImage",
			Links: map[string]string{},
		},
		Name:              bbi.Name,
		State:             bbi.Status.State,
		Progress:          bbi.Status.Progress,
		Error:             bbi.Status.Error,
		URL:               bbi.Status.URL,
		Created:           bbi.Status.BackupCreatedAt,
		Size:              bbi.Status.Size,
		Labels:            bbi.Status.Labels,
		Messages:          bbi.Status.Messages,
		CompressionMethod: string(bbi.Status.CompressionMethod),
		Secret:            bbi.Status.Secret,
		SecretNamespace:   bbi.Status.SecretNamespace,
		BackingImageName:  bbi.Spec.BackingImage,
		BackupTargetName:  bbi.Spec.BackupTargetName,
	}

	backupBackingImage.Actions = map[string]string{
		"backupBackingImageRestore": apiContext.UrlBuilder.ActionLink(backupBackingImage.Resource, "backupBackingImageRestore"),
	}

	return backupBackingImage
}

func toBackupBackingImageCollection(bbis []*longhorn.BackupBackingImage, apiContext *api.ApiContext) *client.GenericCollection {
	data := []interface{}{}
	for _, bbi := range bbis {
		data = append(data, toBackupBackingImageResource(bbi, apiContext))
	}

	return &client.GenericCollection{Data: data, Collection: client.Collection{ResourceType: "backupBackingImage"}}
}

func toBackupResource(b *longhorn.Backup) *Backup {
	if b == nil {
		return nil
	}

	// For frontend, it will use the backup target name and volume name to tell this backup is belong to which backup volume.
	// The backup not in `completed` state will not have the backup target name and volume name in `Status`.
	backupTargetName := b.Status.BackupTargetName
	volumeName := b.Status.VolumeName
	if b.Labels != nil {
		if backupTargetName == "" {
			backupTargetName = b.Labels[types.LonghornLabelBackupTarget]
		}
		if volumeName == "" {
			volumeName = b.Labels[types.LonghornLabelBackupVolume]
		}
	}

	getSnapshotNameFromBackup := func(b *longhorn.Backup) string {
		if b.Spec.SnapshotName != "" {
			return b.Spec.SnapshotName
		}
		return b.Status.SnapshotName
	}

	ret := &Backup{
		Resource: client.Resource{
			Id:    b.Name,
			Type:  "backup",
			Links: map[string]string{},
		},
		Name:                   b.Name,
		State:                  b.Status.State,
		Progress:               b.Status.Progress,
		Error:                  b.Status.Error,
		URL:                    b.Status.URL,
		SnapshotName:           getSnapshotNameFromBackup(b),
		SnapshotCreated:        b.Status.SnapshotCreatedAt,
		Created:                b.Status.BackupCreatedAt,
		Size:                   b.Status.Size,
		Labels:                 b.Status.Labels,
		BackupMode:             b.Spec.BackupMode,
		Messages:               b.Status.Messages,
		VolumeName:             volumeName,
		VolumeSize:             b.Status.VolumeSize,
		VolumeCreated:          b.Status.VolumeCreated,
		VolumeBackingImageName: b.Status.VolumeBackingImageName,
		CompressionMethod:      string(b.Status.CompressionMethod),
		NewlyUploadedDataSize:  b.Status.NewlyUploadedDataSize,
		ReUploadedDataSize:     b.Status.ReUploadedDataSize,
		BackupTargetName:       backupTargetName,
		BlockSize:              strconv.FormatInt(b.Spec.BackupBlockSize, 10),
	}
	// Set the volume name from backup CR's label if it's empty.
	// This field is empty probably because the backup state is not Ready
	// or the content of the backup config is empty.
	if ret.VolumeName == "" {
		volumeName, ok := b.Labels[types.LonghornLabelBackupVolume]
		if ok {
			ret.VolumeName = volumeName
		}
	}
	return ret
}

func toBackupCollection(bs []*longhorn.Backup) *client.GenericCollection {
	data := []interface{}{}
	for _, v := range bs {
		data = append(data, toBackupResource(v))
	}
	return &client.GenericCollection{Data: data, Collection: client.Collection{ResourceType: "backup"}}
}

func toEngineImageResource(ei *longhorn.EngineImage, isDefault bool) *EngineImage {
	return &EngineImage{
		Resource: client.Resource{
			Id:    ei.Name,
			Type:  "engineImage",
			Links: map[string]string{},
		},
		Name:              ei.Name,
		Image:             ei.Spec.Image,
		Default:           isDefault,
		EngineImageStatus: ei.Status,
	}
}

func toEngineImageCollection(eis []*longhorn.EngineImage, defaultImage string) *client.GenericCollection {
	data := []interface{}{}
	for _, ei := range eis {
		isDefault := (ei.Spec.Image == defaultImage)
		data = append(data, toEngineImageResource(ei, isDefault))
	}
	return &client.GenericCollection{Data: data, Collection: client.Collection{ResourceType: "engineImage"}}
}

func toBackingImageResource(bi *longhorn.BackingImage, apiContext *api.ApiContext) *BackingImage {
	deletionTimestamp := ""
	if bi.DeletionTimestamp != nil {
		deletionTimestamp = bi.DeletionTimestamp.String()
	}
	diskFileStatusMap := make(map[string]longhorn.BackingImageDiskFileStatus)
	if bi.Status.DiskFileStatusMap != nil {
		for diskUUID, diskStatus := range bi.Status.DiskFileStatusMap {
			diskFileStatusMap[diskUUID] = *diskStatus
		}
	}
	if bi.Spec.DiskFileSpecMap != nil {
		for diskUUID := range bi.Spec.DiskFileSpecMap {
			if _, exists := bi.Status.DiskFileStatusMap[diskUUID]; !exists {
				diskFileStatusMap[diskUUID] = longhorn.BackingImageDiskFileStatus{
					Message: "File processing is not started",
				}
			}
		}
	}
	res := &BackingImage{
		Resource: client.Resource{
			Id:    bi.Name,
			Type:  "backingImage",
			Links: map[string]string{},
		},

		Name:              bi.Name,
		UUID:              bi.Status.UUID,
		ExpectedChecksum:  bi.Spec.Checksum,
		SourceType:        string(bi.Spec.SourceType),
		Parameters:        bi.Spec.SourceParameters,
		MinNumberOfCopies: bi.Spec.MinNumberOfCopies,
		NodeSelector:      bi.Spec.NodeSelector,
		DiskSelector:      bi.Spec.DiskSelector,
		DataEngine:        string(bi.Spec.DataEngine),

		DiskFileStatusMap: diskFileStatusMap,
		Size:              bi.Status.Size,
		VirtualSize:       bi.Status.VirtualSize,
		CurrentChecksum:   bi.Status.Checksum,
		Conditions:        sliceToMap(bi.Status.Conditions),

		Secret:          bi.Spec.Secret,
		SecretNamespace: bi.Spec.SecretNamespace,

		DeletionTimestamp: deletionTimestamp,
	}
	res.Actions = map[string]string{
		"backingImageCleanup":      apiContext.UrlBuilder.ActionLink(res.Resource, "backingImageCleanup"),
		BackingImageUpload:         apiContext.UrlBuilder.ActionLink(res.Resource, BackingImageUpload),
		"backupBackingImageCreate": apiContext.UrlBuilder.ActionLink(res.Resource, "backupBackingImageCreate"),
		"updateMinNumberOfCopies":  apiContext.UrlBuilder.ActionLink(res.Resource, "updateMinNumberOfCopies"),
	}
	return res
}

func toBackingImageCollection(bis []*longhorn.BackingImage, apiContext *api.ApiContext) *client.GenericCollection {
	data := []interface{}{}
	for _, bi := range bis {
		data = append(data, toBackingImageResource(bi, apiContext))
	}
	return &client.GenericCollection{Data: data, Collection: client.Collection{ResourceType: "backingImage"}}
}

type Server struct {
	m   *manager.VolumeManager
	wsc *controller.WebsocketController
	fwd *Fwd
}

func NewServer(m *manager.VolumeManager, wsc *controller.WebsocketController) *Server {
	s := &Server{
		m:   m,
		wsc: wsc,
		fwd: NewFwd(m),
	}
	return s
}

func toNodeResource(node *longhorn.Node, address string, apiContext *api.ApiContext) *Node {
	n := &Node{
		Resource: client.Resource{
			Id:      node.Name,
			Type:    "node",
			Actions: map[string]string{},
			Links:   map[string]string{},
		},
		Name:                      node.Name,
		Address:                   address,
		AllowScheduling:           node.Spec.AllowScheduling,
		EvictionRequested:         node.Spec.EvictionRequested,
		Conditions:                sliceToMap(node.Status.Conditions),
		Tags:                      node.Spec.Tags,
		Region:                    node.Status.Region,
		Zone:                      node.Status.Zone,
		InstanceManagerCPURequest: node.Spec.InstanceManagerCPURequest,
		AutoEvicting:              node.Status.AutoEvicting,
	}

	disks := map[string]DiskInfo{}
	for name, disk := range node.Spec.Disks {
		di := DiskInfo{
			DiskSpec: disk,
		}
		if node.Status.DiskStatus != nil && node.Status.DiskStatus[name] != nil {
			di.DiskStatus = DiskStatus{
				Conditions:                sliceToMap(node.Status.DiskStatus[name].Conditions),
				StorageAvailable:          node.Status.DiskStatus[name].StorageAvailable,
				StorageScheduled:          node.Status.DiskStatus[name].StorageScheduled,
				StorageMaximum:            node.Status.DiskStatus[name].StorageMaximum,
				ScheduledReplica:          node.Status.DiskStatus[name].ScheduledReplica,
				ScheduledBackingImage:     node.Status.DiskStatus[name].ScheduledBackingImage,
				DiskUUID:                  node.Status.DiskStatus[name].DiskUUID,
				HealthData:                node.Status.DiskStatus[name].HealthData,
				HealthDataLastCollectedAt: node.Status.DiskStatus[name].HealthDataLastCollectedAt.String(),
			}
		}
		disks[name] = di
	}
	n.Disks = disks

	n.Actions = map[string]string{
		"diskUpdate": apiContext.UrlBuilder.ActionLink(n.Resource, "diskUpdate"),
	}

	return n
}

func toNodeCollection(nodeList []*longhorn.Node, nodeIPMap map[string]string, apiContext *api.ApiContext) *client.GenericCollection {
	data := []interface{}{}
	for _, node := range nodeList {
		data = append(data, toNodeResource(node, nodeIPMap[node.Name], apiContext))
	}
	return &client.GenericCollection{Data: data, Collection: client.Collection{ResourceType: "node"}}
}

func toEventResource(event corev1.Event) *Event {
	e := &Event{
		Resource: client.Resource{
			Id:    event.Name,
			Type:  "event",
			Links: map[string]string{},
		},
		Event:     event,
		EventType: event.Type,
	}
	return e
}

func toEventCollection(eventList *corev1.EventList) *client.GenericCollection {
	data := []interface{}{}
	for _, event := range eventList.Items {
		data = append(data, toEventResource(event))
	}
	return &client.GenericCollection{Data: data, Collection: client.Collection{ResourceType: "event"}}
}

func toSupportBundleCollection(supportBundles []*longhorn.SupportBundle, apiContext *api.ApiContext) *client.GenericCollection {
	data := []interface{}{}
	for _, supportBundle := range supportBundles {
		supportBundleError := types.GetCondition(supportBundle.Status.Conditions, longhorn.SupportBundleConditionTypeError)
		data = append(data, toSupportBundleResource(supportBundle.Status.OwnerID, &manager.SupportBundle{
			Name:               supportBundle.Name,
			State:              supportBundle.Status.State,
			Filename:           supportBundle.Status.Filename,
			Size:               supportBundle.Status.Filesize,
			ProgressPercentage: supportBundle.Status.Progress,
			Error:              fmt.Sprintf("%v: %v", supportBundleError.Reason, supportBundleError.Message),
		}))
	}
	return &client.GenericCollection{Data: data, Collection: client.Collection{ResourceType: "supportBundle"}}
}

func toSupportBundleResource(nodeID string, supportBundle *manager.SupportBundle) *SupportBundle {
	return &SupportBundle{
		Resource: client.Resource{
			Id:   nodeID,
			Type: "supportBundle",
		},
		NodeID:             nodeID,
		State:              supportBundle.State,
		Name:               supportBundle.Name,
		ErrorMessage:       supportBundle.Error,
		ProgressPercentage: supportBundle.ProgressPercentage,
	}
}

func toSystemBackupCollection(systemBackups []*longhorn.SystemBackup) *client.GenericCollection {
	data := []interface{}{}
	for _, systemBackup := range systemBackups {
		data = append(data, toSystemBackupResource(systemBackup))
	}
	return &client.GenericCollection{Data: data, Collection: client.Collection{ResourceType: "systemBackup"}}
}

func toSystemBackupResource(systemBackup *longhorn.SystemBackup) *SystemBackup {
	err := ""
	if systemBackup.Status.State == longhorn.SystemBackupStateError {
		errCondition := types.GetCondition(systemBackup.Status.Conditions, longhorn.SystemBackupConditionTypeError)
		if errCondition.Status == longhorn.ConditionStatusTrue {
			err = fmt.Sprintf("%v: %v", errCondition.Reason, errCondition.Message)
		}
	}
	return &SystemBackup{
		Resource: client.Resource{
			Id:   systemBackup.Name,
			Type: "systemBackup",
		},
		Name:               systemBackup.Name,
		VolumeBackupPolicy: systemBackup.Spec.VolumeBackupPolicy,

		Version:      systemBackup.Status.Version,
		ManagerImage: systemBackup.Status.ManagerImage,
		State:        systemBackup.Status.State,
		CreatedAt:    systemBackup.Status.CreatedAt.String(),
		Error:        err,
	}
}

func toSystemRestoreCollection(systemRestores []*longhorn.SystemRestore) *client.GenericCollection {
	data := []interface{}{}
	for _, systemRestore := range systemRestores {
		data = append(data, toSystemRestoreResource(systemRestore))
	}
	return &client.GenericCollection{Data: data, Collection: client.Collection{ResourceType: "systemRestore"}}
}

func toSystemRestoreResource(systemRestore *longhorn.SystemRestore) *SystemRestore {
	err := ""
	if systemRestore.Status.State == longhorn.SystemRestoreStateError {
		errCondition := types.GetCondition(systemRestore.Status.Conditions, longhorn.SystemRestoreConditionTypeError)
		if errCondition.Status == longhorn.ConditionStatusTrue {
			err = fmt.Sprintf("%v: %v", errCondition.Reason, errCondition.Message)
		}
	}
	return &SystemRestore{
		Resource: client.Resource{
			Id:   systemRestore.Name,
			Type: "systemRestore",
		},
		Name:         systemRestore.Name,
		SystemBackup: systemRestore.Spec.SystemBackup,
		State:        systemRestore.Status.State,
		CreatedAt:    systemRestore.CreationTimestamp.String(),
		Error:        err,
	}
}

func toTagResource(tag string, tagType string, apiContext *api.ApiContext) *Tag {
	t := &Tag{
		Resource: client.Resource{
			Id:    tag,
			Links: map[string]string{},
			Type:  "tag",
		},
		Name:    tag,
		TagType: tagType,
	}
	t.Links["self"] = apiContext.UrlBuilder.Current()
	return t
}

func toTagCollection(tags []string, tagType string, apiContext *api.ApiContext) *client.GenericCollection {
	var data []interface{}
	for _, tag := range tags {
		data = append(data, toTagResource(tag, tagType, apiContext))
	}
	return &client.GenericCollection{Data: data, Collection: client.Collection{ResourceType: "tag"}}
}

func toInstanceManagerResource(im *longhorn.InstanceManager) *InstanceManager {
	return &InstanceManager{
		Resource: client.Resource{
			Id:   im.Name,
			Type: "instanceManager",
		},
		CurrentState:            im.Status.CurrentState,
		Image:                   im.Spec.Image,
		Name:                    im.Name,
		NodeID:                  im.Spec.NodeID,
		ManagerType:             string(im.Spec.Type),
		DataEngine:              string(im.Spec.DataEngine),
		InstanceEngines:         im.Status.InstanceEngines,
		InstanceEngineFrontends: im.Status.InstanceEngineFrontends,
		InstanceReplicas:        im.Status.InstanceReplicas,
	}
}

func toInstanceManagerCollection(instanceManagers map[string]*longhorn.InstanceManager) *client.GenericCollection {
	var data []interface{}
	for _, im := range instanceManagers {
		data = append(data, toInstanceManagerResource(im))
	}
	return &client.GenericCollection{Data: data, Collection: client.Collection{ResourceType: "instanceManager"}}
}

func toRecurringJobResource(recurringJob *longhorn.RecurringJob, apiContext *api.ApiContext) *RecurringJob {
	return &RecurringJob{
		Resource: client.Resource{
			Id:   recurringJob.Name,
			Type: "recurringJob",
		},
		RecurringJobSpec: longhorn.RecurringJobSpec{
			Name:            recurringJob.Name,
			Groups:          recurringJob.Spec.Groups,
			Task:            recurringJob.Spec.Task,
			Cron:            recurringJob.Spec.Cron,
			Retain:          recurringJob.Spec.Retain,
			RetainAge:       recurringJob.Spec.RetainAge,
			RetentionPolicy: recurringJob.Spec.RetentionPolicy,
			Concurrency:     recurringJob.Spec.Concurrency,
			Labels:          recurringJob.Spec.Labels,
			Parameters:      recurringJob.Spec.Parameters,
		},
		RecurringJobStatus: longhorn.RecurringJobStatus{
			ExecutionCount: recurringJob.Status.ExecutionCount,
		},
	}
}

func toRecurringJobCollection(jobs []*longhorn.RecurringJob, apiContext *api.ApiContext) *client.GenericCollection {
	data := []interface{}{}
	for _, job := range jobs {
		data = append(data, toRecurringJobResource(job, apiContext))
	}
	return &client.GenericCollection{Data: data, Collection: client.Collection{ResourceType: "recurringJob"}}
}

func toSnapshotGroupResource(snapshotGroup *longhorn.SnapshotGroup, apiContext *api.ApiContext) *SnapshotGroup {
	hooks := snapshotGroup.Spec.Hooks
	if hooks == "" {
		hooks = longhorn.SnapshotGroupHooksNone
	}
	return &SnapshotGroup{
		Resource: client.Resource{
			Id:   snapshotGroup.Name,
			Type: "snapshotGroup",
		},
		Name:            snapshotGroup.Name,
		Created:         snapshotGroup.CreationTimestamp.Format(time.RFC3339),
		Volumes:         snapshotGroup.Spec.Volumes,
		VolumeSelector:  snapshotGroup.Spec.VolumeSelector,
		Labels:          snapshotGroup.Spec.Labels,
		DeadlineSeconds: snapshotGroup.Spec.DeadlineSeconds,
		Hooks:           hooks,
		HookOperation:   snapshotGroup.Spec.HookOperation,
		Phase:           snapshotGroup.Status.Phase,
		Members:         toSnapshotGroupMembers(snapshotGroup),
		ReadyToUse:      snapshotGroup.Status.ReadyToUse,
		CreationTime:    snapshotGroup.Status.CreationTime,
		Error:           snapshotGroup.Status.Error,
		Degraded: types.GetCondition(snapshotGroup.Status.Conditions,
			longhorn.SnapshotGroupConditionTypeDegraded).Status == longhorn.ConditionStatusTrue,
		Conditions:      snapshotGroup.Status.Conditions,
		HookStatuses:    snapshotGroup.Status.Hooks,
		HookProgress:    snapshotGroup.Status.HookProgress,
		PreHooksDone:    snapshotGroup.Status.PreHooksDone,
		HooksStartedAt:  formatMetaTime(snapshotGroup.Status.HooksStartedAt),
		PreHooksDoneAt:  formatMetaTime(snapshotGroup.Status.PreHooksDoneAt),
		PostHooksDoneAt: formatMetaTime(snapshotGroup.Status.PostHooksDoneAt),
	}
}

// toSnapshotGroupMembers joins status.members with the policy set on the
// same volume's spec member. Both lists are keyed by volume name.
func toSnapshotGroupMembers(snapshotGroup *longhorn.SnapshotGroup) []SnapshotGroupMember {
	policies := make(map[string]longhorn.SnapshotGroupMember, len(snapshotGroup.Spec.Members))
	for _, member := range snapshotGroup.Spec.Members {
		policies[member.VolumeName] = member
	}
	members := make([]SnapshotGroupMember, 0, len(snapshotGroup.Status.Members))
	for _, status := range snapshotGroup.Status.Members {
		spec := policies[status.VolumeName]
		members = append(members, SnapshotGroupMember{
			VolumeName:    status.VolumeName,
			SnapshotName:  status.SnapshotName,
			ReadyToUse:    status.ReadyToUse,
			CreationTime:  status.CreationTime,
			Error:         status.Error,
			HookPolicyRef: spec.HookPolicyRef,
		})
	}
	return members
}

func formatMetaTime(t *metav1.Time) string {
	if t == nil {
		return ""
	}
	return t.Format(time.RFC3339)
}

func toSnapshotGroupCollection(snapshotGroups []*longhorn.SnapshotGroup, apiContext *api.ApiContext) *client.GenericCollection {
	data := []interface{}{}
	for _, snapshotGroup := range snapshotGroups {
		data = append(data, toSnapshotGroupResource(snapshotGroup, apiContext))
	}
	return &client.GenericCollection{Data: data, Collection: client.Collection{ResourceType: "snapshotGroup"}}
}

// toVolumeHookPolicyResource converts a policy to its read-only API view,
// leaving out the commands and status. The resource id is namespace/name
// because the GET URL identifies a policy by both namespace and name.
func toVolumeHookPolicyResource(policy *longhorn.VolumeHookPolicy) *VolumeHookPolicy {
	resource := &VolumeHookPolicy{
		Resource: client.Resource{
			Id:   policy.Namespace + "/" + policy.Name,
			Type: "volumeHookPolicy",
		},
		Name:        policy.Name,
		Namespace:   policy.Namespace,
		Generation:  policy.Generation,
		PVCNames:    policy.Spec.PVCNames,
		PVCSelector: policy.Spec.PVCSelector,
		Hooks:       make([]VolumeHookPolicyHook, 0, len(policy.Spec.Hooks)),
	}
	for i := range policy.Spec.Hooks {
		hook := &policy.Spec.Hooks[i]
		resource.Hooks = append(resource.Hooks, VolumeHookPolicyHook{
			Name:        snapshothook.HookName(hook),
			Operations:  hook.Operations,
			PodSelector: hook.Exec.PodSelector,
			Container:   hook.Exec.Container,
		})
	}
	return resource
}

// toVolumeHookPolicyResources converts the policies, sorted by namespace,
// then name, so the one-namespace and cluster-wide lists share one order.
// The result is never nil, so it serialises as [].
func toVolumeHookPolicyResources(policies []*longhorn.VolumeHookPolicy) []VolumeHookPolicy {
	resources := make([]VolumeHookPolicy, 0, len(policies))
	for _, policy := range policies {
		resources = append(resources, *toVolumeHookPolicyResource(policy))
	}
	sort.Slice(resources, func(i, j int) bool {
		if resources[i].Namespace != resources[j].Namespace {
			return resources[i].Namespace < resources[j].Namespace
		}
		return resources[i].Name < resources[j].Name
	})
	return resources
}

func toVolumeHookPolicyCollection(policies []*longhorn.VolumeHookPolicy) *client.GenericCollection {
	resources := toVolumeHookPolicyResources(policies)
	data := make([]interface{}, 0, len(resources))
	for i := range resources {
		data = append(data, &resources[i])
	}
	return &client.GenericCollection{Data: data, Collection: client.Collection{ResourceType: "volumeHookPolicy"}}
}

func toOrphanResource(orphan *longhorn.Orphan) *Orphan {
	return &Orphan{
		Resource: client.Resource{
			Id:   orphan.Name,
			Type: "orphan",
		},
		Name: orphan.Name,
		OrphanSpec: longhorn.OrphanSpec{
			NodeID:     orphan.Spec.NodeID,
			Type:       orphan.Spec.Type,
			DataEngine: orphan.Spec.DataEngine,
			Parameters: orphan.Spec.Parameters,
		},
	}
}

func toOrphanCollection(orphans map[string]*longhorn.Orphan) *client.GenericCollection {
	var data []interface{}
	for _, orphan := range orphans {
		data = append(data, toOrphanResource(orphan))
	}
	return &client.GenericCollection{Data: data, Collection: client.Collection{ResourceType: "orphan"}}
}

func toShardGroupResource(sg *longhorn.ShardGroup) *ShardGroup {
	return &ShardGroup{
		Resource: client.Resource{
			Id:   sg.Name,
			Type: "shardGroup",
		},
		Name:                sg.Name,
		VolumeName:          sg.Spec.VolumeName,
		DataChunks:          sg.Spec.DataChunks,
		ParityChunks:        sg.Spec.ParityChunks,
		StripSizeKB:         sg.Spec.StripSizeKB,
		NodeID:              sg.Spec.NodeID,
		InstanceManagerName: sg.Status.InstanceManagerName,
		OwnerID:             sg.Status.OwnerID,
		State:               sg.Status.State,
		FailedCount:         sg.Status.FailedCount,
		ShardRefs:           sg.Status.ShardRefs,
		ECShardAddressMap:   sg.Status.ECShardAddressMap,
		ScrubInProgress:     sg.Status.ScrubInProgress,
		RebuildInProgress:   sg.Status.RebuildInProgress,
		GrowInProgress:      sg.Status.GrowInProgress,
		ProcessState:        sg.Status.ProcessState,
		StorageIP:           sg.Status.StorageIP,
		Port:                sg.Status.Port,
		NQN:                 sg.Status.NQN,
		LvstoreUUID:         sg.Status.LvstoreUUID,
		HeadLvolUUID:        sg.Status.HeadLvolUUID,
	}
}

func toShardGroupCollection(sgs map[string]*longhorn.ShardGroup) *client.GenericCollection {
	var data []interface{}
	for _, sg := range sgs {
		data = append(data, toShardGroupResource(sg))
	}
	return &client.GenericCollection{Data: data, Collection: client.Collection{ResourceType: "shardGroup"}}
}

func toShardResource(s *longhorn.Shard) *Shard {
	return &Shard{
		Resource: client.Resource{
			Id:   s.Name,
			Type: "shard",
		},
		Name:                 s.Name,
		ShardGroupName:       s.Spec.ShardGroupName,
		SlotIndex:            s.Spec.SlotIndex,
		Size:                 strconv.FormatInt(s.Spec.Size, 10),
		NodeID:               s.Spec.NodeID,
		DiskPath:             s.Spec.DiskPath,
		DiskUUID:             s.Spec.DiskUUID,
		EvictionRequested:    s.Spec.EvictionRequested,
		OwnerID:              s.Status.OwnerID,
		State:                s.Status.State,
		Role:                 s.Status.Role,
		StorageIP:            s.Status.StorageIP,
		Port:                 s.Status.Port,
		RebuildProgress:      s.Status.RebuildProgress,
		LastFailureTimestamp: s.Status.LastFailureTimestamp,
	}
}

func toShardCollection(shards map[string]*longhorn.Shard) *client.GenericCollection {
	var data []interface{}
	for _, s := range shards {
		data = append(data, toShardResource(s))
	}
	return &client.GenericCollection{Data: data, Collection: client.Collection{ResourceType: "shard"}}
}

func toVolumeAttachmentResource(volumeAttachment *longhorn.VolumeAttachment) *VolumeAttachment {
	attachments := make(map[string]Attachment)

	for ticketName, ticket := range volumeAttachment.Spec.AttachmentTickets {
		status := volumeAttachment.Status.AttachmentTicketStatuses[ticketName]

		attachment := Attachment{
			AttachmentID:   ticket.ID,
			AttachmentType: string(ticket.Type),
			NodeID:         ticket.NodeID,
			Parameters:     ticket.Parameters,
			Satisfied:      false,
			Conditions:     nil,
		}

		if status != nil {
			attachment.Satisfied = status.Satisfied
			attachment.Conditions = status.Conditions
		}

		attachments[ticketName] = attachment
	}

	return &VolumeAttachment{
		Resource: client.Resource{
			Id:   volumeAttachment.Name,
			Type: "volumeAttachment",
		},
		Volume:      volumeAttachment.Spec.Volume,
		Attachments: attachments,
	}
}

func toVolumeAttachmentCollection(attachments []*longhorn.VolumeAttachment, apiContext *api.ApiContext) *client.GenericCollection {
	data := []interface{}{}
	for _, attachment := range attachments {
		data = append(data, toVolumeAttachmentResource(attachment))
	}
	return &client.GenericCollection{Data: data, Collection: client.Collection{ResourceType: "volumeAttachment"}}
}

func sliceToMap(conditions []longhorn.Condition) map[string]longhorn.Condition {
	converted := map[string]longhorn.Condition{}
	for _, c := range conditions {
		converted[c.Type] = c
	}
	return converted
}
