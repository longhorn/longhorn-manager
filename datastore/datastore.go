package datastore

import (
	"errors"
	"time"

	"k8s.io/client-go/tools/cache"

	apiextensionsclientset "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	clientset "k8s.io/client-go/kubernetes"
	appslisters "k8s.io/client-go/listers/apps/v1"
	batchlisters_v1 "k8s.io/client-go/listers/batch/v1"
	coordinationlisters "k8s.io/client-go/listers/coordination/v1"
	corelisters "k8s.io/client-go/listers/core/v1"
	discovery_v1 "k8s.io/client-go/listers/discovery/v1"
	policylisters "k8s.io/client-go/listers/policy/v1"
	schedulinglisters "k8s.io/client-go/listers/scheduling/v1"
	storagelisters_v1 "k8s.io/client-go/listers/storage/v1"

	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	lhclientset "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned"
	lhlisters "github.com/longhorn/longhorn-manager/k8s/pkg/client/listers/longhorn/v1beta2"
)

var (
	// SkipListerCheck bypass the created longhorn resource validation
	SkipListerCheck = false

	// SystemBackupTimeout is the timeout for system backup
	SystemBackupTimeout = time.Hour

	// SystemRestoreTimeout is the timeout for system restore
	SystemRestoreTimeout = 24 * time.Hour

	// VolumeBackupTimeout is the timeout for volume backups
	VolumeBackupTimeout = 24 * time.Hour

	// BackingImageBackupTimeout is the timeout for backing image backups
	BackingImageBackupTimeout = 24 * time.Hour

	// ErrNoReadyNodeDisk indicates no eligible ready and schedulable node disk was found.
	ErrNoReadyNodeDisk = errors.New("unable to get a ready node disk")
)

// DataStore object
type DataStore struct {
	namespace string

	cacheSyncs []cache.InformerSynced

	lhClient                              lhclientset.Interface
	volumeLister                          lhlisters.VolumeLister
	VolumeInformer                        cache.SharedInformer
	engineLister                          lhlisters.EngineLister
	EngineInformer                        cache.SharedInformer
	engineFrontendLister                  lhlisters.EngineFrontendLister
	EngineFrontendInformer                cache.SharedInformer
	replicaLister                         lhlisters.ReplicaLister
	ReplicaInformer                       cache.SharedInformer
	engineImageLister                     lhlisters.EngineImageLister
	EngineImageInformer                   cache.SharedInformer
	nodeLister                            lhlisters.NodeLister
	NodeInformer                          cache.SharedInformer
	settingLister                         lhlisters.SettingLister
	SettingInformer                       cache.SharedInformer
	instanceManagerLister                 lhlisters.InstanceManagerLister
	InstanceManagerInformer               cache.SharedInformer
	instanceManagerUpgradeLister          lhlisters.InstanceManagerUpgradeLister
	InstanceManagerUpgradeInformer        cache.SharedInformer
	instanceManagerUpgradeControlLister   lhlisters.InstanceManagerUpgradeControlLister
	InstanceManagerUpgradeControlInformer cache.SharedInformer
	shareManagerLister                    lhlisters.ShareManagerLister
	ShareManagerInformer                  cache.SharedInformer
	backingImageLister                    lhlisters.BackingImageLister
	BackingImageInformer                  cache.SharedInformer
	backingImageManagerLister             lhlisters.BackingImageManagerLister
	BackingImageManagerInformer           cache.SharedInformer
	backingImageDataSourceLister          lhlisters.BackingImageDataSourceLister
	BackingImageDataSourceInformer        cache.SharedInformer
	backupBackingImageLister              lhlisters.BackupBackingImageLister
	BackupBackingImageInformer            cache.SharedInformer
	backupTargetLister                    lhlisters.BackupTargetLister
	BackupTargetInformer                  cache.SharedInformer
	backupVolumeLister                    lhlisters.BackupVolumeLister
	BackupVolumeInformer                  cache.SharedInformer
	backupLister                          lhlisters.BackupLister
	BackupInformer                        cache.SharedInformer
	recurringJobLister                    lhlisters.RecurringJobLister
	RecurringJobInformer                  cache.SharedInformer
	orphanLister                          lhlisters.OrphanLister
	OrphanInformer                        cache.SharedInformer
	snapshotLister                        lhlisters.SnapshotLister
	SnapshotInformer                      cache.SharedInformer
	snapshotGroupLister                   lhlisters.SnapshotGroupLister
	SnapshotGroupInformer                 cache.SharedInformer
	volumeHookPolicyLister                lhlisters.VolumeHookPolicyLister
	VolumeHookPolicyInformer              cache.SharedInformer
	supportBundleLister                   lhlisters.SupportBundleLister
	SupportBundleInformer                 cache.SharedInformer
	systemBackupLister                    lhlisters.SystemBackupLister
	SystemBackupInformer                  cache.SharedInformer
	systemRestoreLister                   lhlisters.SystemRestoreLister
	SystemRestoreInformer                 cache.SharedInformer
	lhVolumeAttachmentLister              lhlisters.VolumeAttachmentLister
	LHVolumeAttachmentInformer            cache.SharedInformer
	shardGroupLister                      lhlisters.ShardGroupLister
	ShardGroupInformer                    cache.SharedInformer
	shardLister                           lhlisters.ShardLister
	ShardInformer                         cache.SharedInformer

	kubeClient                    clientset.Interface
	podLister                     corelisters.PodLister
	PodInformer                   cache.SharedInformer
	cronJobLister                 batchlisters_v1.CronJobLister
	CronJobInformer               cache.SharedInformer
	daemonSetLister               appslisters.DaemonSetLister
	DaemonSetInformer             cache.SharedInformer
	deploymentLister              appslisters.DeploymentLister
	DeploymentInformer            cache.SharedInformer
	persistentVolumeLister        corelisters.PersistentVolumeLister
	PersistentVolumeInformer      cache.SharedInformer
	persistentVolumeClaimLister   corelisters.PersistentVolumeClaimLister
	PersistentVolumeClaimInformer cache.SharedInformer
	volumeAttachmentLister        storagelisters_v1.VolumeAttachmentLister
	VolumeAttachmentInformer      cache.SharedInformer
	configMapLister               corelisters.ConfigMapLister
	ConfigMapInformer             cache.SharedInformer
	secretLister                  corelisters.SecretLister
	SecretInformer                cache.SharedInformer
	kubeNodeLister                corelisters.NodeLister
	KubeNodeInformer              cache.SharedInformer
	priorityClassLister           schedulinglisters.PriorityClassLister
	PriorityClassInformer         cache.SharedInformer
	csiDriverLister               storagelisters_v1.CSIDriverLister
	CSIDriverInformer             cache.SharedInformer
	storageclassLister            storagelisters_v1.StorageClassLister
	StorageClassInformer          cache.SharedInformer
	podDisruptionBudgetLister     policylisters.PodDisruptionBudgetLister
	PodDisruptionBudgetInformer   cache.SharedInformer
	serviceLister                 corelisters.ServiceLister
	ServiceInformer               cache.SharedInformer
	endpointLister                corelisters.EndpointsLister
	EndpointInformer              cache.SharedInformer
	endpointSlicesLister          discovery_v1.EndpointSliceLister
	EndpointSlicesInformer        cache.SharedInformer
	leaseLister                   coordinationlisters.LeaseLister
	LeaseInformer                 cache.SharedInformer

	extensionsClient apiextensionsclientset.Interface
}

// NewDataStoreForGlobal creates a DataStore whose Pod informer watches
// cluster-wide. It is used by the longhorn-global-manager process and by the
// uninstall and system-rollout entry points.
func NewDataStoreForGlobal(namespace string, lhClient lhclientset.Interface, kubeClient clientset.Interface, extensionsClient apiextensionsclientset.Interface, informerFactories *util.InformerFactories) *DataStore {
	ds := newDataStoreCommon(namespace, lhClient, kubeClient, extensionsClient, informerFactories)
	pi := informerFactories.KubeInformerFactory.Core().V1().Pods()
	attachPodInformer(ds, pi.Lister(), pi.Informer())
	return ds
}

// NewDataStoreForNodeLocal creates a DataStore whose Pod informer is
// namespace-filtered (longhorn-system), which suffices for every Pod consumer
// in the longhorn-manager DaemonSet.
func NewDataStoreForNodeLocal(namespace string, lhClient lhclientset.Interface, kubeClient clientset.Interface, extensionsClient apiextensionsclientset.Interface, informerFactories *util.InformerFactories) *DataStore {
	ds := newDataStoreCommon(namespace, lhClient, kubeClient, extensionsClient, informerFactories)
	pi := informerFactories.KubeNamespaceFilteredInformerFactory.Core().V1().Pods()
	attachPodInformer(ds, pi.Lister(), pi.Informer())
	return ds
}

// attachPodInformer wires the chosen Pod informer into a DataStore built by
// newDataStoreCommon (which leaves Pod fields unset).
func attachPodInformer(ds *DataStore, podLister corelisters.PodLister, podSharedInformer cache.SharedInformer) {
	ds.podLister = podLister
	ds.PodInformer = podSharedInformer
	ds.cacheSyncs = append(ds.cacheSyncs, podSharedInformer.HasSynced)
}

// newDataStoreCommon builds the DataStore with every informer except
// PodInformer, which the public wrappers attach afterward.
func newDataStoreCommon(namespace string, lhClient lhclientset.Interface, kubeClient clientset.Interface, extensionsClient apiextensionsclientset.Interface, informerFactories *util.InformerFactories) *DataStore {
	cacheSyncs := []cache.InformerSynced{}

	// Longhorn Informers
	replicaInformer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Replicas()
	cacheSyncs = append(cacheSyncs, replicaInformer.Informer().HasSynced)
	engineInformer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Engines()
	cacheSyncs = append(cacheSyncs, engineInformer.Informer().HasSynced)
	engineFrontendInformer := informerFactories.LhInformerFactory.Longhorn().V1beta2().EngineFrontends()
	cacheSyncs = append(cacheSyncs, engineFrontendInformer.Informer().HasSynced)
	volumeInformer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes()
	cacheSyncs = append(cacheSyncs, volumeInformer.Informer().HasSynced)
	engineImageInformer := informerFactories.LhInformerFactory.Longhorn().V1beta2().EngineImages()
	cacheSyncs = append(cacheSyncs, engineImageInformer.Informer().HasSynced)
	nodeInformer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes()
	cacheSyncs = append(cacheSyncs, nodeInformer.Informer().HasSynced)
	settingInformer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings()
	cacheSyncs = append(cacheSyncs, settingInformer.Informer().HasSynced)
	instanceManagerInformer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers()
	cacheSyncs = append(cacheSyncs, instanceManagerInformer.Informer().HasSynced)
	instanceManagerUpgradeInformer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagerUpgrades()
	cacheSyncs = append(cacheSyncs, instanceManagerUpgradeInformer.Informer().HasSynced)
	instanceManagerUpgradeControlInformer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagerUpgradeControls()
	cacheSyncs = append(cacheSyncs, instanceManagerUpgradeControlInformer.Informer().HasSynced)
	shareManagerInformer := informerFactories.LhInformerFactory.Longhorn().V1beta2().ShareManagers()
	cacheSyncs = append(cacheSyncs, shareManagerInformer.Informer().HasSynced)
	backingImageInformer := informerFactories.LhInformerFactory.Longhorn().V1beta2().BackingImages()
	cacheSyncs = append(cacheSyncs, backingImageInformer.Informer().HasSynced)
	backingImageManagerInformer := informerFactories.LhInformerFactory.Longhorn().V1beta2().BackingImageManagers()
	cacheSyncs = append(cacheSyncs, backingImageManagerInformer.Informer().HasSynced)
	backingImageDataSourceInformer := informerFactories.LhInformerFactory.Longhorn().V1beta2().BackingImageDataSources()
	cacheSyncs = append(cacheSyncs, backingImageDataSourceInformer.Informer().HasSynced)
	backupBackingImageInformer := informerFactories.LhInformerFactory.Longhorn().V1beta2().BackupBackingImages()
	cacheSyncs = append(cacheSyncs, backupBackingImageInformer.Informer().HasSynced)
	backupTargetInformer := informerFactories.LhInformerFactory.Longhorn().V1beta2().BackupTargets()
	cacheSyncs = append(cacheSyncs, backupTargetInformer.Informer().HasSynced)
	backupVolumeInformer := informerFactories.LhInformerFactory.Longhorn().V1beta2().BackupVolumes()
	cacheSyncs = append(cacheSyncs, backupVolumeInformer.Informer().HasSynced)
	backupInformer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Backups()
	cacheSyncs = append(cacheSyncs, backupInformer.Informer().HasSynced)
	recurringJobInformer := informerFactories.LhInformerFactory.Longhorn().V1beta2().RecurringJobs()
	cacheSyncs = append(cacheSyncs, recurringJobInformer.Informer().HasSynced)
	orphanInformer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Orphans()
	cacheSyncs = append(cacheSyncs, orphanInformer.Informer().HasSynced)
	snapshotInformer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Snapshots()
	cacheSyncs = append(cacheSyncs, snapshotInformer.Informer().HasSynced)
	snapshotGroupInformer := informerFactories.LhInformerFactory.Longhorn().V1beta2().SnapshotGroups()
	cacheSyncs = append(cacheSyncs, snapshotGroupInformer.Informer().HasSynced)
	volumeHookPolicyInformer := informerFactories.LhInformerFactory.Longhorn().V1beta2().VolumeHookPolicies()
	cacheSyncs = append(cacheSyncs, volumeHookPolicyInformer.Informer().HasSynced)
	supportBundleInformer := informerFactories.LhInformerFactory.Longhorn().V1beta2().SupportBundles()
	cacheSyncs = append(cacheSyncs, supportBundleInformer.Informer().HasSynced)
	systemBackupInformer := informerFactories.LhInformerFactory.Longhorn().V1beta2().SystemBackups()
	cacheSyncs = append(cacheSyncs, systemBackupInformer.Informer().HasSynced)
	systemRestoreInformer := informerFactories.LhInformerFactory.Longhorn().V1beta2().SystemRestores()
	cacheSyncs = append(cacheSyncs, systemRestoreInformer.Informer().HasSynced)
	lhVolumeAttachmentInformer := informerFactories.LhInformerFactory.Longhorn().V1beta2().VolumeAttachments()
	cacheSyncs = append(cacheSyncs, lhVolumeAttachmentInformer.Informer().HasSynced)
	shardGroupInformer := informerFactories.LhInformerFactory.Longhorn().V1beta2().ShardGroups()
	cacheSyncs = append(cacheSyncs, shardGroupInformer.Informer().HasSynced)
	shardInformer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Shards()
	cacheSyncs = append(cacheSyncs, shardInformer.Informer().HasSynced)

	// Kube Informers
	kubeNodeInformer := informerFactories.KubeInformerFactory.Core().V1().Nodes()
	cacheSyncs = append(cacheSyncs, kubeNodeInformer.Informer().HasSynced)
	persistentVolumeInformer := informerFactories.KubeInformerFactory.Core().V1().PersistentVolumes()
	cacheSyncs = append(cacheSyncs, persistentVolumeInformer.Informer().HasSynced)
	persistentVolumeClaimInformer := informerFactories.KubeInformerFactory.Core().V1().PersistentVolumeClaims()
	cacheSyncs = append(cacheSyncs, persistentVolumeClaimInformer.Informer().HasSynced)
	volumeAttachmentInformer := informerFactories.KubeInformerFactory.Storage().V1().VolumeAttachments()
	cacheSyncs = append(cacheSyncs, volumeAttachmentInformer.Informer().HasSynced)
	csiDriverInformer := informerFactories.KubeInformerFactory.Storage().V1().CSIDrivers()
	cacheSyncs = append(cacheSyncs, csiDriverInformer.Informer().HasSynced)
	storageclassInformer := informerFactories.KubeInformerFactory.Storage().V1().StorageClasses()
	cacheSyncs = append(cacheSyncs, storageclassInformer.Informer().HasSynced)
	priorityClassInformer := informerFactories.KubeInformerFactory.Scheduling().V1().PriorityClasses()
	cacheSyncs = append(cacheSyncs, priorityClassInformer.Informer().HasSynced)

	// Filtered kube Informers by longhorn-system namespace
	cronJobInformer := informerFactories.KubeNamespaceFilteredInformerFactory.Batch().V1().CronJobs()
	cacheSyncs = append(cacheSyncs, cronJobInformer.Informer().HasSynced)
	configMapInformer := informerFactories.KubeNamespaceFilteredInformerFactory.Core().V1().ConfigMaps()
	cacheSyncs = append(cacheSyncs, configMapInformer.Informer().HasSynced)
	secretInformer := informerFactories.KubeNamespaceFilteredInformerFactory.Core().V1().Secrets()
	cacheSyncs = append(cacheSyncs, secretInformer.Informer().HasSynced)
	serviceInformer := informerFactories.KubeNamespaceFilteredInformerFactory.Core().V1().Services()
	cacheSyncs = append(cacheSyncs, serviceInformer.Informer().HasSynced)
	endpointInformer := informerFactories.KubeNamespaceFilteredInformerFactory.Core().V1().Endpoints()
	cacheSyncs = append(cacheSyncs, endpointInformer.Informer().HasSynced)
	endpointSlicesInformer := informerFactories.KubeNamespaceFilteredInformerFactory.Discovery().V1().EndpointSlices()
	cacheSyncs = append(cacheSyncs, endpointSlicesInformer.Informer().HasSynced)
	podDisruptionBudgetInformer := informerFactories.KubeNamespaceFilteredInformerFactory.Policy().V1().PodDisruptionBudgets()
	cacheSyncs = append(cacheSyncs, podDisruptionBudgetInformer.Informer().HasSynced)
	daemonSetInformer := informerFactories.KubeNamespaceFilteredInformerFactory.Apps().V1().DaemonSets()
	cacheSyncs = append(cacheSyncs, daemonSetInformer.Informer().HasSynced)
	deploymentInformer := informerFactories.KubeNamespaceFilteredInformerFactory.Apps().V1().Deployments()
	cacheSyncs = append(cacheSyncs, deploymentInformer.Informer().HasSynced)
	leaseInformer := informerFactories.KubeNamespaceFilteredInformerFactory.Coordination().V1().Leases()
	cacheSyncs = append(cacheSyncs, leaseInformer.Informer().HasSynced)

	return &DataStore{
		namespace: namespace,

		cacheSyncs: cacheSyncs,

		lhClient:                              lhClient,
		volumeLister:                          volumeInformer.Lister(),
		VolumeInformer:                        volumeInformer.Informer(),
		engineLister:                          engineInformer.Lister(),
		EngineInformer:                        engineInformer.Informer(),
		engineFrontendLister:                  engineFrontendInformer.Lister(),
		EngineFrontendInformer:                engineFrontendInformer.Informer(),
		replicaLister:                         replicaInformer.Lister(),
		ReplicaInformer:                       replicaInformer.Informer(),
		engineImageLister:                     engineImageInformer.Lister(),
		EngineImageInformer:                   engineImageInformer.Informer(),
		nodeLister:                            nodeInformer.Lister(),
		NodeInformer:                          nodeInformer.Informer(),
		settingLister:                         settingInformer.Lister(),
		SettingInformer:                       settingInformer.Informer(),
		instanceManagerLister:                 instanceManagerInformer.Lister(),
		InstanceManagerInformer:               instanceManagerInformer.Informer(),
		instanceManagerUpgradeLister:          instanceManagerUpgradeInformer.Lister(),
		InstanceManagerUpgradeInformer:        instanceManagerUpgradeInformer.Informer(),
		instanceManagerUpgradeControlLister:   instanceManagerUpgradeControlInformer.Lister(),
		InstanceManagerUpgradeControlInformer: instanceManagerUpgradeControlInformer.Informer(),
		shareManagerLister:                    shareManagerInformer.Lister(),
		ShareManagerInformer:                  shareManagerInformer.Informer(),
		backingImageLister:                    backingImageInformer.Lister(),
		BackingImageInformer:                  backingImageInformer.Informer(),
		backingImageManagerLister:             backingImageManagerInformer.Lister(),
		BackingImageManagerInformer:           backingImageManagerInformer.Informer(),
		backingImageDataSourceLister:          backingImageDataSourceInformer.Lister(),
		BackingImageDataSourceInformer:        backingImageDataSourceInformer.Informer(),
		backupBackingImageLister:              backupBackingImageInformer.Lister(),
		BackupBackingImageInformer:            backupBackingImageInformer.Informer(),
		backupTargetLister:                    backupTargetInformer.Lister(),
		BackupTargetInformer:                  backupTargetInformer.Informer(),
		backupVolumeLister:                    backupVolumeInformer.Lister(),
		BackupVolumeInformer:                  backupVolumeInformer.Informer(),
		backupLister:                          backupInformer.Lister(),
		BackupInformer:                        backupInformer.Informer(),
		recurringJobLister:                    recurringJobInformer.Lister(),
		RecurringJobInformer:                  recurringJobInformer.Informer(),
		orphanLister:                          orphanInformer.Lister(),
		OrphanInformer:                        orphanInformer.Informer(),
		snapshotLister:                        snapshotInformer.Lister(),
		SnapshotInformer:                      snapshotInformer.Informer(),
		snapshotGroupLister:                   snapshotGroupInformer.Lister(),
		SnapshotGroupInformer:                 snapshotGroupInformer.Informer(),
		volumeHookPolicyLister:                volumeHookPolicyInformer.Lister(),
		VolumeHookPolicyInformer:              volumeHookPolicyInformer.Informer(),
		supportBundleLister:                   supportBundleInformer.Lister(),
		SupportBundleInformer:                 supportBundleInformer.Informer(),
		systemBackupLister:                    systemBackupInformer.Lister(),
		SystemBackupInformer:                  systemBackupInformer.Informer(),
		systemRestoreLister:                   systemRestoreInformer.Lister(),
		SystemRestoreInformer:                 systemRestoreInformer.Informer(),
		lhVolumeAttachmentLister:              lhVolumeAttachmentInformer.Lister(),
		LHVolumeAttachmentInformer:            lhVolumeAttachmentInformer.Informer(),
		shardGroupLister:                      shardGroupInformer.Lister(),
		ShardGroupInformer:                    shardGroupInformer.Informer(),
		shardLister:                           shardInformer.Lister(),
		ShardInformer:                         shardInformer.Informer(),

		kubeClient: kubeClient,

		persistentVolumeLister:        persistentVolumeInformer.Lister(),
		PersistentVolumeInformer:      persistentVolumeInformer.Informer(),
		persistentVolumeClaimLister:   persistentVolumeClaimInformer.Lister(),
		PersistentVolumeClaimInformer: persistentVolumeClaimInformer.Informer(),
		volumeAttachmentLister:        volumeAttachmentInformer.Lister(),
		VolumeAttachmentInformer:      volumeAttachmentInformer.Informer(),
		kubeNodeLister:                kubeNodeInformer.Lister(),
		KubeNodeInformer:              kubeNodeInformer.Informer(),
		csiDriverLister:               csiDriverInformer.Lister(),
		CSIDriverInformer:             csiDriverInformer.Informer(),
		storageclassLister:            storageclassInformer.Lister(),
		StorageClassInformer:          storageclassInformer.Informer(),
		priorityClassLister:           priorityClassInformer.Lister(),
		PriorityClassInformer:         priorityClassInformer.Informer(),
		leaseLister:                   leaseInformer.Lister(),
		LeaseInformer:                 leaseInformer.Informer(),

		cronJobLister:               cronJobInformer.Lister(),
		CronJobInformer:             cronJobInformer.Informer(),
		configMapLister:             configMapInformer.Lister(),
		ConfigMapInformer:           configMapInformer.Informer(),
		secretLister:                secretInformer.Lister(),
		SecretInformer:              secretInformer.Informer(),
		serviceLister:               serviceInformer.Lister(),
		ServiceInformer:             serviceInformer.Informer(),
		endpointLister:              endpointInformer.Lister(),
		EndpointInformer:            endpointInformer.Informer(),
		endpointSlicesLister:        endpointSlicesInformer.Lister(),
		EndpointSlicesInformer:      endpointSlicesInformer.Informer(),
		podDisruptionBudgetLister:   podDisruptionBudgetInformer.Lister(),
		PodDisruptionBudgetInformer: podDisruptionBudgetInformer.Informer(),
		daemonSetLister:             daemonSetInformer.Lister(),
		DaemonSetInformer:           daemonSetInformer.Informer(),
		deploymentLister:            deploymentInformer.Lister(),
		DeploymentInformer:          deploymentInformer.Informer(),

		extensionsClient: extensionsClient,
	}
}

// Sync returns WaitForCacheSync for Longhorn DataStore
func (s *DataStore) Sync(stopCh <-chan struct{}) bool {
	return cache.WaitForNamedCacheSync("longhorn datastore", stopCh, s.cacheSyncs...)
}

// Namespace returns the Longhorn namespace this DataStore serves.
func (s *DataStore) Namespace() string {
	return s.namespace
}

// ErrorIsNotFound checks if given error match
// metav1.StatusReasonNotFound
func ErrorIsNotFound(err error) bool {
	return errors.Is(err, &types.NotFoundError{}) || apierrors.IsNotFound(err)
}

// ErrorIsConflict checks if given error match
// metav1.StatusReasonConflict
func ErrorIsConflict(err error) bool {
	return apierrors.IsConflict(err)
}
