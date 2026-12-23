package controller

import (
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/flowcontrol"
	"k8s.io/kubernetes/pkg/controller"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientset "k8s.io/client-go/kubernetes"
	v1core "k8s.io/client-go/kubernetes/typed/core/v1"
	podutil "k8s.io/kubernetes/pkg/api/v1/pod"

	"github.com/longhorn/backupstore"
	"github.com/longhorn/go-common-libs/multierr"

	imtypes "github.com/longhorn/longhorn-instance-manager/pkg/types"
	imutil "github.com/longhorn/longhorn-instance-manager/pkg/util"

	"github.com/longhorn/longhorn-manager/constant"
	"github.com/longhorn/longhorn-manager/csi/crypto"
	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/engineapi"
	"github.com/longhorn/longhorn-manager/scheduler"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

var (
	ownerKindVolume = longhorn.SchemeGroupVersion.WithKind("Volume").String()

	RetryInterval = 100 * time.Millisecond
	RetryCounts   = 20

	AutoSalvageTimeLimit = 1 * time.Minute

	UnstableNodeReadyTimeThreshold = 30 * time.Minute

	// AutoBalanceManagerUnavailableTolerance is how long replica auto-balance
	// waits for the longhorn-manager pod of a node with running replicas to
	// become ready again, e.g. during a restart or a DaemonSet rollout, before
	// it rebalances the replicas to other nodes.
	AutoBalanceManagerUnavailableTolerance = 3 * time.Minute
)

const (
	CronJobBackoffLimit = 3

	LastAppliedCronJobSpecAnnotationKeySuffix = "last-applied-cronjob-spec"

	initialCloneRetryInterval = 30 * time.Second
	maxCloneRetry             = 10
)

type VolumeController struct {
	*baseController

	// which namespace controller is running with
	namespace string
	// use as the OwnerID of the controller
	controllerID string
	// use as the default image of the share manager
	smImage string

	kubeClient    clientset.Interface
	eventRecorder record.EventRecorder

	ds *datastore.DataStore

	cacheSyncs []cache.InformerSynced

	scheduler *scheduler.ReplicaScheduler

	backoff *flowcontrol.Backoff

	// for unit test
	nowHandler func() string

	proxyConnCounter util.Counter
}

func NewVolumeController(
	logger logrus.FieldLogger,
	ds *datastore.DataStore,
	scheme *runtime.Scheme,
	kubeClient clientset.Interface,
	namespace,
	controllerID, shareManagerImage string,
	proxyConnCounter util.Counter,
) (*VolumeController, error) {

	eventBroadcaster := record.NewBroadcaster()
	eventBroadcaster.StartLogging(logrus.Infof)
	// TODO: remove the wrapper when every clients have moved to use the clientset.
	eventBroadcaster.StartRecordingToSink(&v1core.EventSinkImpl{Interface: v1core.New(kubeClient.CoreV1().RESTClient()).Events("")})

	c := &VolumeController{
		baseController: newBaseController("longhorn-volume", logger),

		ds:           ds,
		namespace:    namespace,
		controllerID: controllerID,
		smImage:      shareManagerImage,

		kubeClient:    kubeClient,
		eventRecorder: eventBroadcaster.NewRecorder(scheme, corev1.EventSource{Component: "longhorn-volume-controller"}),

		backoff: flowcontrol.NewBackOff(time.Minute, time.Minute*3),

		nowHandler: util.Now,

		proxyConnCounter: proxyConnCounter,
	}

	c.scheduler = scheduler.NewReplicaScheduler(ds)

	var err error
	if _, err = ds.VolumeInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    c.enqueueVolume,
		UpdateFunc: func(old, cur interface{}) { c.enqueueVolumeChange(old, cur) },
		DeleteFunc: c.enqueueVolume,
	}); err != nil {
		return nil, err
	}
	c.cacheSyncs = append(c.cacheSyncs, ds.VolumeInformer.HasSynced)

	if _, err = ds.EngineInformer.AddEventHandlerWithResyncPeriod(cache.ResourceEventHandlerFuncs{
		AddFunc:    c.enqueueControlleeChange,
		UpdateFunc: func(old, cur interface{}) { c.enqueueControlleeChange(cur) },
		DeleteFunc: c.enqueueControlleeChange,
	}, 0); err != nil {
		return nil, err
	}
	c.cacheSyncs = append(c.cacheSyncs, ds.EngineInformer.HasSynced)

	if _, err = ds.ReplicaInformer.AddEventHandlerWithResyncPeriod(cache.ResourceEventHandlerFuncs{
		AddFunc:    c.enqueueControlleeChange,
		UpdateFunc: func(old, cur interface{}) { c.enqueueControlleeChange(cur) },
		DeleteFunc: c.enqueueControlleeChange,
	}, 0); err != nil {
		return nil, err
	}
	c.cacheSyncs = append(c.cacheSyncs, ds.ReplicaInformer.HasSynced)

	if _, err = ds.EngineFrontendInformer.AddEventHandlerWithResyncPeriod(cache.ResourceEventHandlerFuncs{
		AddFunc: c.enqueueControlleeChange,
		UpdateFunc: func(old, cur interface{}) {
			oldEF, ok1 := old.(*longhorn.EngineFrontend)
			curEF, ok2 := cur.(*longhorn.EngineFrontend)
			if ok1 && ok2 &&
				oldEF.Status.CurrentState == curEF.Status.CurrentState &&
				oldEF.Status.Starting == curEF.Status.Starting &&
				oldEF.Status.Endpoint == curEF.Status.Endpoint &&
				oldEF.Status.TargetIP == curEF.Status.TargetIP &&
				oldEF.Status.TargetPort == curEF.Status.TargetPort &&
				oldEF.Status.CurrentImage == curEF.Status.CurrentImage &&
				oldEF.Status.CurrentSize == curEF.Status.CurrentSize &&
				reflect.DeepEqual(oldEF.Spec, curEF.Spec) {
				return
			}
			c.enqueueControlleeChange(cur)
		},
		DeleteFunc: c.enqueueControlleeChange,
	}, 0); err != nil {
		return nil, err
	}
	c.cacheSyncs = append(c.cacheSyncs, ds.EngineFrontendInformer.HasSynced)

	if _, err = ds.InstanceManagerUpgradeInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: c.enqueueVolumesForInstanceManagerUpgrade,
		UpdateFunc: func(old, cur interface{}) {
			c.enqueueVolumesForInstanceManagerUpgrade(old)
			c.enqueueVolumesForInstanceManagerUpgrade(cur)
		},
		DeleteFunc: c.enqueueVolumesForInstanceManagerUpgrade,
	}); err != nil {
		return nil, err
	}
	c.cacheSyncs = append(c.cacheSyncs, ds.InstanceManagerUpgradeInformer.HasSynced)

	// A shared block volume creates and deletes the engine frontends of the
	// nodes other than the engine node by their attachment tickets, which do
	// not update the volume.
	if _, err = ds.LHVolumeAttachmentInformer.AddEventHandlerWithResyncPeriod(cache.ResourceEventHandlerFuncs{
		UpdateFunc: c.enqueueVolumeForAttachmentTicketsChange,
	}, 0); err != nil {
		return nil, err
	}
	c.cacheSyncs = append(c.cacheSyncs, ds.LHVolumeAttachmentInformer.HasSynced)

	if _, err = ds.ShareManagerInformer.AddEventHandlerWithResyncPeriod(cache.ResourceEventHandlerFuncs{
		AddFunc:    c.enqueueVolumesForShareManager,
		UpdateFunc: func(old, cur interface{}) { c.enqueueVolumesForShareManager(cur) },
		DeleteFunc: c.enqueueVolumesForShareManager,
	}, 0); err != nil {
		return nil, err
	}
	c.cacheSyncs = append(c.cacheSyncs, ds.ShareManagerInformer.HasSynced)

	if _, err = ds.BackupVolumeInformer.AddEventHandlerWithResyncPeriod(cache.ResourceEventHandlerFuncs{
		UpdateFunc: func(old, cur interface{}) { c.enqueueVolumesForBackupVolume(cur) },
		DeleteFunc: c.enqueueVolumesForBackupVolume,
	}, 0); err != nil {
		return nil, err
	}
	c.cacheSyncs = append(c.cacheSyncs, ds.BackupVolumeInformer.HasSynced)

	if _, err = ds.BackingImageDataSourceInformer.AddEventHandlerWithResyncPeriod(cache.ResourceEventHandlerFuncs{
		AddFunc:    c.enqueueVolumesForBackingImageDataSource,
		UpdateFunc: func(old, cur interface{}) { c.enqueueVolumesForBackingImageDataSource(cur) },
		DeleteFunc: c.enqueueVolumesForBackingImageDataSource,
	}, 0); err != nil {
		return nil, err
	}
	c.cacheSyncs = append(c.cacheSyncs, ds.BackingImageDataSourceInformer.HasSynced)

	if _, err = ds.NodeInformer.AddEventHandlerWithResyncPeriod(cache.ResourceEventHandlerFuncs{
		AddFunc:    c.enqueueNodeChange,
		UpdateFunc: func(old, cur interface{}) { c.enqueueNodeChange(cur) },
		DeleteFunc: c.enqueueNodeChange,
	}, 0); err != nil {
		return nil, err
	}
	c.cacheSyncs = append(c.cacheSyncs, ds.NodeInformer.HasSynced)

	if _, err = ds.SettingInformer.AddEventHandlerWithResyncPeriod(cache.FilteringResourceEventHandler{
		FilterFunc: isSettingRelatedToVolume,
		Handler: cache.ResourceEventHandlerFuncs{
			AddFunc:    c.enqueueSettingChange,
			UpdateFunc: func(old, cur interface{}) { c.enqueueSettingChange(cur) },
		},
	}, 0); err != nil {
		return nil, err
	}
	c.cacheSyncs = append(c.cacheSyncs, ds.SettingInformer.HasSynced)

	// EC attach waits on ShardGroup readiness in openVolumeDependentResourcesEC.
	// Watch the ShardGroup so the volume re-reconciles the moment its shards come
	// up, instead of waiting for the periodic resync.
	if _, err = ds.ShardGroupInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    c.enqueueVolumeForShardGroup,
		UpdateFunc: func(old, cur interface{}) { c.enqueueVolumeForShardGroup(cur) },
		DeleteFunc: c.enqueueVolumeForShardGroup,
	}); err != nil {
		return nil, err
	}
	c.cacheSyncs = append(c.cacheSyncs, ds.ShardGroupInformer.HasSynced)

	return c, nil
}

func (c *VolumeController) Run(workers int, stopCh <-chan struct{}) {
	defer utilruntime.HandleCrash()
	defer c.queue.ShutDown()

	c.logger.Info("Starting Longhorn volume controller")
	defer c.logger.Info("Shut down Longhorn volume controller")

	if !cache.WaitForNamedCacheSync("longhorn engines", stopCh, c.cacheSyncs...) {
		return
	}

	c.initReconcileMetrics(workers)
	for i := 0; i < workers; i++ {
		go wait.Until(c.worker, time.Second, stopCh)
	}

	<-stopCh
}

func (c *VolumeController) worker() {
	for c.processNextWorkItem() {
	}
}

func (c *VolumeController) processNextWorkItem() bool {
	key, quit := c.queue.Get()

	if quit {
		return false
	}
	defer c.queue.Done(key)

	err := c.syncWithMetrics(func() error { return c.syncVolume(key.(string)) })
	c.handleErr(err, key)

	return true
}

func (c *VolumeController) handleErr(err error, key interface{}) {
	if err == nil {
		c.queue.Forget(key)
		return
	}

	log := c.logger.WithField("Volume", key)
	if c.queue.NumRequeues(key) < maxRetries {
		handleReconcileErrorLogging(log, err, "Failed to sync Longhorn volume")
		c.queue.AddRateLimited(key)
		return
	}

	utilruntime.HandleError(err)
	handleReconcileErrorLogging(log, err, "Dropping Longhorn volume out of the queue")
	c.queue.Forget(key)
}

func getLoggerForVolume(logger logrus.FieldLogger, v *longhorn.Volume) *logrus.Entry {
	log := logger.WithFields(
		logrus.Fields{
			"volume":     v.Name,
			"frontend":   v.Spec.Frontend,
			"state":      v.Status.State,
			"owner":      v.Status.OwnerID,
			"accessMode": v.Spec.AccessMode,
			"migratable": v.Spec.Migratable,
		},
	)

	if v.Spec.AccessMode == longhorn.AccessModeReadWriteMany {
		log = log.WithFields(
			logrus.Fields{
				"shareState":    v.Status.ShareState,
				"shareEndpoint": v.Status.ShareEndpoint,
			})
	}

	return log
}

func (c *VolumeController) syncVolume(key string) (err error) {
	defer func() {
		err = errors.Wrapf(err, "failed to sync %v", key)
	}()
	namespace, name, err := cache.SplitMetaNamespaceKey(key)
	if err != nil {
		return err
	}
	if namespace != c.namespace {
		// Not ours, don't do anything
		return nil
	}

	volume, err := c.ds.GetVolume(name)
	if err != nil {
		if datastore.ErrorIsNotFound(err) {
			return nil
		}
		return err
	}

	log := getLoggerForVolume(c.logger, volume)

	defaultEngineImage, err := c.ds.GetSettingValueExisted(types.SettingNameDefaultEngineImage)
	if err != nil {
		return err
	}
	isResponsible, err := c.isResponsibleFor(volume, defaultEngineImage)
	if err != nil {
		return err
	}
	if !isResponsible {
		return nil
	}

	if volume.Status.OwnerID != c.controllerID {
		volume.Status.OwnerID = c.controllerID
		volume, err = c.ds.UpdateVolumeStatus(volume)
		if err != nil {
			// we don't mind others coming first
			if apierrors.IsConflict(errors.Cause(err)) {
				return nil
			}
			return err
		}
		log.Infof("Volume got new owner %v", c.controllerID)
	}

	engines, err := c.ds.ListVolumeEngines(volume.Name)
	if err != nil {
		return err
	}
	replicas, err := c.ds.ListVolumeReplicas(volume.Name)
	if err != nil {
		return err
	}
	// Only list EngineFrontends for v2 data engine (v1 doesn't use EngineFrontend)
	var engineFrontends map[string]*longhorn.EngineFrontend
	if types.IsDataEngineV2(volume.Spec.DataEngine) {
		engineFrontends, err = c.ds.ListVolumeEngineFrontends(volume.Name)
		if err != nil {
			return err
		}
	}
	snapshots, err := c.ds.ListVolumeSnapshotsRO(volume.Name)
	if err != nil {
		return err
	}

	if volume.DeletionTimestamp != nil {
		if volume.Status.State != longhorn.VolumeStateDeleting {
			volume.Status.State = longhorn.VolumeStateDeleting
			volume, err = c.ds.UpdateVolumeStatus(volume)
			if err != nil {
				return err
			}
			c.eventRecorder.Eventf(volume, corev1.EventTypeNormal, constant.EventReasonDelete, "Deleting volume %v", volume.Name)
		}

		// Record the reservation state the engine reports until it is deleted,
		// so the state is cleaned up on the node of the latest epoch.
		recordedReservation := volume.Status.Reservation.DeepCopy()
		if err := c.syncSharedBlockReservation(volume, engines); err != nil {
			log.WithError(err).Warn("Failed to sync the reservation state of the deleted volume")
		} else if !reflect.DeepEqual(recordedReservation, volume.Status.Reservation) {
			if volume, err = c.ds.UpdateVolumeStatus(volume); err != nil {
				return err
			}
		}

		if util.IsRegularRWXVolume(volume) {
			log.Info("Removing share manager for deleted volume")
			if err := c.ds.DeleteShareManager(volume.Name); err != nil && !datastore.ErrorIsNotFound(err) {
				return err
			}
		}

		for _, snap := range snapshots {
			if snap.DeletionTimestamp == nil {
				if err := c.ds.DeleteSnapshot(snap.Name); err != nil {
					return err
				}
			}
		}
		if types.IsDataEngineV2(volume.Spec.DataEngine) {
			// For v2 data engine, the teardown order must be:
			//   engine frontends (ublk/virtio) -> engines (raid bdev) -> replicas (replica bdevs)
			// Each layer must be fully removed before tearing down the next,
			// to prevent "no such device" errors in spdk_tgt.

			// Step 1: Stop all EngineFrontends and mark for deletion.
			// Setting DesireState=Stopped before deletion ensures the EF
			// controller's deletion handler (which calls ReconcileInstanceState)
			// will not try to re-create the instance. Without this, if the
			// volume is deleted while still attached, ReconcileInstanceState
			// sees DesireState=Running + CurrentState=Stopped and creates a
			// new instance instead of allowing the finalizer to be removed.
			for _, ef := range engineFrontends {
				if ef.DeletionTimestamp == nil {
					ef.Spec.DesireState = longhorn.InstanceStateStopped
					if err := c.deleteEngineFrontend(ef, engineFrontends); err != nil {
						return err
					}
				}
			}

			// Step 2: Wait for all EngineFrontends to be fully removed
			// before deleting engines
			efs, err := c.ds.ListVolumeEngineFrontendsRO(volume.Name)
			if err != nil {
				return err
			}
			if len(efs) > 0 {
				c.logger.Infof("Volume (%s) %v still has engine frontends, so skip deleting its engines until the engine frontends have been deleted",
					volume.Spec.DataEngine, volume.Name)
				return nil
			}
		}

		// Step 3: Mark all engines for deletion.
		// For v2, set DesireState=Stopped so the engine controller's deletion
		// handler (ReconcileInstanceState) does not re-create the SPDK instance.
		for _, e := range engines {
			if e.DeletionTimestamp == nil {
				if types.IsDataEngineV2(volume.Spec.DataEngine) {
					e.Spec.DesireState = longhorn.InstanceStateStopped
					if err := c.deleteEngine(e, engines); err != nil {
						return err
					}
				} else {
					if err := c.ds.DeleteEngine(e.Name); err != nil {
						return err
					}
				}
			}
		}
		if types.IsDataEngineV2(volume.Spec.DataEngine) {
			// Step 4: Wait for engines (raid bdev) to be fully removed
			// before tearing down replicas
			engines, err := c.ds.ListVolumeEnginesRO(volume.Name)
			if err != nil {
				return err
			}
			if len(engines) > 0 {
				replicaDeleted := false
				for _, r := range replicas {
					if r.DeletionTimestamp != nil {
						replicaDeleted = true
						break
					}
				}
				if !replicaDeleted {
					c.logger.Infof("Volume (%s) %v still has engines %v, so skip deleting its replicas until the engines have been deleted",
						volume.Spec.DataEngine, volume.Name, engines)
					return nil
				}
			}
		}

		for _, r := range replicas {
			if r.DeletionTimestamp == nil {
				if types.IsDataEngineV2(volume.Spec.DataEngine) {
					r.Spec.DesireState = longhorn.InstanceStateStopped
					if err := c.deleteReplica(r, replicas); err != nil {
						return err
					}
				} else {
					if err := c.ds.DeleteReplica(r.Name); err != nil {
						return err
					}
				}
			}
		}

		kubeStatus := volume.Status.KubernetesStatus

		if kubeStatus.PVName != "" {
			if err := c.ds.DeletePersistentVolume(kubeStatus.PVName); err != nil {
				if !datastore.ErrorIsNotFound(err) {
					return err
				}
			}
		}

		if kubeStatus.PVCName != "" && kubeStatus.LastPVCRefAt == "" {
			if err := c.ds.DeletePersistentVolumeClaim(kubeStatus.Namespace, kubeStatus.PVCName); err != nil {
				if !datastore.ErrorIsNotFound(err) {
					return err
				}
			}
		}
		vaName := types.GetLHVolumeAttachmentNameFromVolumeName(volume.Name)
		if err := c.ds.DeleteLHVolumeAttachment(vaName); err != nil && !apierrors.IsNotFound(err) {
			return err
		}

		// now volumeattachment, snapshots, replicas, engines, and engine frontends have been marked for deletion
		if types.IsDataEngineV2(volume.Spec.DataEngine) {
			if efs, err := c.ds.ListVolumeEngineFrontendsRO(volume.Name); err != nil {
				return err
			} else if len(efs) > 0 {
				return nil
			}
		}
		if engines, err := c.ds.ListVolumeEnginesRO(volume.Name); err != nil {
			return err
		} else if len(engines) > 0 {
			return nil
		}
		if replicas, err := c.ds.ListVolumeReplicasRO(volume.Name); err != nil {
			return err
		} else if len(replicas) > 0 {
			return nil
		}

		// now snapshots, replicas, engines, and engine frontends are deleted
		c.cleanupSharedBlockReservation(volume)
		return c.ds.RemoveFinalizerForVolume(volume)
	}

	existingVolume := volume.DeepCopy()
	existingEngines := map[string]*longhorn.Engine{}
	for k, e := range engines {
		existingEngines[k] = e.DeepCopy()
	}
	existingReplicas := map[string]*longhorn.Replica{}
	for k, r := range replicas {
		existingReplicas[k] = r.DeepCopy()
	}
	existingEngineFrontends := map[string]*longhorn.EngineFrontend{}
	if types.IsDataEngineV2(volume.Spec.DataEngine) {
		for k, ef := range engineFrontends {
			existingEngineFrontends[k] = ef.DeepCopy()
		}
	}
	defer func() {
		var lastErr error
		// create/delete engine/replica has been handled already
		// so we only need to worry about entries in the current list
		for k, r := range replicas {
			if existingReplicas[k] == nil ||
				!reflect.DeepEqual(existingReplicas[k].Spec, r.Spec) {
				if _, err := c.ds.UpdateReplica(r); err != nil {
					lastErr = err
				}
			}
		}
		// stop updating if replicas weren't fully updated
		if lastErr == nil {
			for k, e := range engines {
				if existingEngines[k] == nil ||
					!reflect.DeepEqual(existingEngines[k].Spec, e.Spec) {
					if _, err := c.ds.UpdateEngine(e); err != nil {
						lastErr = err
					}
				}
			}
		}
		// stop updating if engines and replicas weren't fully updated
		if lastErr == nil && types.IsDataEngineV2(volume.Spec.DataEngine) {
			for k, ef := range engineFrontends {
				if existingEngineFrontends[k] == nil ||
					!reflect.DeepEqual(existingEngineFrontends[k].Spec, ef.Spec) {
					if _, err := c.ds.UpdateEngineFrontend(ef); err != nil {
						lastErr = err
					}
				}
			}
		}
		// stop updating if engines, replicas and engineFrontends weren't fully updated
		if lastErr == nil {
			// Make sure that we don't update condition's LastTransitionTime if the condition's values hasn't changed
			handleConditionLastTransitionTime(&existingVolume.Status, &volume.Status)
			if !reflect.DeepEqual(existingVolume.Status, volume.Status) {
				_, lastErr = c.ds.UpdateVolumeStatus(volume)
			}
		}
		if err == nil {
			err = lastErr
		}
		// requeue if it's conflict
		if apierrors.IsConflict(errors.Cause(err)) {
			log.Debugf("Requeue volume due to error %v", err)
			c.enqueueVolume(volume)
			err = nil
		}
	}()

	if updated, err := c.syncV2VolumeImage(volume, engines, replicas, engineFrontends); err != nil || updated {
		return err
	}

	if err := c.handleVolumeAttachmentCreation(volume); err != nil {
		return err
	}

	if err := c.ReconcileEngineReplicaState(volume, engines, replicas); err != nil {
		return err
	}

	if err := c.syncVolumeUnmapMarkSnapChainRemovedSetting(volume, engines, replicas); err != nil {
		return err
	}

	if err := c.syncVolumeRebuildConcurrentSyncLimitSetting(volume, engines); err != nil {
		return err
	}

	if err := c.syncVolumeSnapshotSetting(volume, engines, replicas); err != nil {
		return err
	}

	if err := c.syncVolumeOnDemandSnapshotStatus(volume, snapshots); err != nil {
		return err
	}

	if err := c.updateRecurringJobs(volume); err != nil {
		return err
	}

	if err := c.upgradeEngineForVolume(volume, engines, replicas); err != nil {
		return err
	}

	if waiting, err := c.processMigration(volume, engines, replicas, engineFrontends); err != nil || waiting {
		return err
	}

	if err := c.processEngineSwitchover(volume, engines, replicas, engineFrontends); err != nil {
		return err
	}

	if err := c.processSharedBlockPrimaryHandover(volume, engineFrontends); err != nil {
		return err
	}

	if err := c.ReconcilePersistentVolume(volume); err != nil {
		return err
	}

	if err := c.ReconcileShareManagerState(volume); err != nil {
		return err
	}

	if err := c.ReconcileBackupVolumeState(volume); err != nil {
		return err
	}

	if err := c.ReconcileVolumeState(volume, engines, replicas, engineFrontends); err != nil {
		return err
	}

	if err := c.syncSharedBlockReservation(volume, engines); err != nil {
		return err
	}

	if err := c.reconcileSharedBlockEngineFrontends(volume, engines, engineFrontends); err != nil {
		return err
	}

	c.syncUnreservedSharedAccessCondition(volume)

	if err := c.cleanupReplicas(volume, engines, replicas, engineFrontends); err != nil {
		return err
	}

	return nil
}

// handleConditionLastTransitionTime rollback to the existing condition object if condition's values hasn't changed
func handleConditionLastTransitionTime(existingStatus, newStatus *longhorn.VolumeStatus) {
	for i, newCondition := range newStatus.Conditions {
		for _, existingCondition := range existingStatus.Conditions {
			if existingCondition.Type == newCondition.Type &&
				existingCondition.Status == newCondition.Status &&
				existingCondition.Reason == newCondition.Reason &&
				existingCondition.Message == newCondition.Message {
				newStatus.Conditions[i] = existingCondition
			}
		}
	}
}

// EvictReplicas do creating one more replica for eviction, if requested
func (c *VolumeController) EvictReplicas(v *longhorn.Volume,
	e *longhorn.Engine, rs map[string]*longhorn.Replica, healthyCount int) (err error) {
	// A local volume keeps its single replica for life: the LV is the data,
	// and there is no second copy to evict to. Node eviction still propagates
	// the request to the replica, so surface the stall instead of ignoring it.
	if types.IsDataEngineLocal(v.Spec.DataEngine) {
		for _, replica := range rs {
			if replica.Spec.EvictionRequested {
				c.eventRecorder.Eventf(v, corev1.EventTypeWarning, constant.EventReasonEvictionFailed,
					"local volume %v cannot be evicted because its replica cannot move off its logical volume; delete the volume instead", v.Name)
				break
			}
		}
		return nil
	}

	log := getLoggerForVolume(c.logger, v)

	// strict-local volumes must keep exactly one local replica. Trying to
	// replenish a second replica during eviction creates an invalid
	// intermediate state that later blocks VolumeAttachment updates.
	if types.IsDataEngineV2(v.Spec.DataEngine) && isDataLocalityStrictLocal(v) {
		return nil
	}

	hasNewReplica := false
	healthyNonEvictingCount := healthyCount
	for _, replica := range rs {
		if replica.Spec.EvictionRequested &&
			e.Status.ReplicaModeMap[replica.Name] == longhorn.ReplicaModeRW {
			healthyNonEvictingCount--
		}
		if replica.Spec.HealthyAt == "" && replica.Spec.FailedAt == "" {
			hasNewReplica = true
			break
		}
	}

	if healthyNonEvictingCount < v.Spec.NumberOfReplicas && !hasNewReplica {
		log.Info("Creating one more replica for eviction")
		if err := c.replenishReplicas(v, e, rs, ""); err != nil {
			c.eventRecorder.Eventf(v, corev1.EventTypeWarning,
				constant.EventReasonEvictionFailed,
				"volume %v failed to create one more replica", v.Name)
			return errors.Wrap(err, "failed to create new replica for replica eviction")
		}
	}

	return nil
}

func (c *VolumeController) handleVolumeAttachmentCreation(v *longhorn.Volume) error {
	vaName := types.GetLHVolumeAttachmentNameFromVolumeName(v.Name)
	_, err := c.ds.GetLHVolumeAttachmentRO(vaName)
	if err != nil {
		if !apierrors.IsNotFound(err) {
			return err
		}
		va := longhorn.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{
				Name:   vaName,
				Labels: types.GetVolumeLabels(v.Name),
			},
			Spec: longhorn.VolumeAttachmentSpec{
				AttachmentTickets: make(map[string]*longhorn.AttachmentTicket),
				Volume:            v.Name,
			},
		}
		if _, err := c.ds.CreateLHVolumeAttachment(&va); err != nil {
			return err
		}
	}
	return nil
}

// ReconcileEngineReplicaState will get the current main engine e.Status.ReplicaModeMap, e.Status.RestoreStatus,
// e.Status.purgeStatus, and e.Status.SnapshotCloneStatus then update v and rs accordingly.
func (c *VolumeController) ReconcileEngineReplicaState(v *longhorn.Volume, es map[string]*longhorn.Engine, rs map[string]*longhorn.Replica) (err error) {
	defer func() {
		err = errors.Wrapf(err, "failed to reconcile engine/replica state for %v", v.Name)
		if v.Status.Robustness != longhorn.VolumeRobustnessDegraded {
			v.Status.LastDegradedAt = ""
		}
	}()

	if isECVolume(v) {
		return c.reconcileECVolumeRobustness(v)
	}

	// Aggregate replica wait for backing image condition
	aggregatedReplicaWaitForBackingImageError := multierr.NewMultiError()
	waitForBackingImage := false
	for _, r := range rs {
		waitForBackingImageCondition := types.GetCondition(r.Status.Conditions, longhorn.ReplicaConditionTypeWaitForBackingImage)
		if waitForBackingImageCondition.Status == longhorn.ConditionStatusTrue {
			waitForBackingImage = true
			if waitForBackingImageCondition.Reason == longhorn.ReplicaConditionReasonWaitForBackingImageFailed {
				aggregatedReplicaWaitForBackingImageError.Append("errors", fmt.Errorf("%v", waitForBackingImageCondition.Message))
			}
		}
	}
	if waitForBackingImage {
		if len(aggregatedReplicaWaitForBackingImageError) > 0 {
			failureMessage := aggregatedReplicaWaitForBackingImageError.ErrorByReason("errors")
			v.Status.Conditions = types.SetCondition(v.Status.Conditions, longhorn.VolumeConditionTypeWaitForBackingImage,
				longhorn.ConditionStatusTrue, longhorn.VolumeConditionReasonWaitForBackingImageFailed, failureMessage)
		} else {
			v.Status.Conditions = types.SetCondition(v.Status.Conditions, longhorn.VolumeConditionTypeWaitForBackingImage,
				longhorn.ConditionStatusTrue, longhorn.VolumeConditionReasonWaitForBackingImageWaiting, "")
		}
	} else {
		v.Status.Conditions = types.SetCondition(v.Status.Conditions, longhorn.VolumeConditionTypeWaitForBackingImage,
			longhorn.ConditionStatusFalse, "", "")
		if err := c.reconcileBackingImageCompatibilityCondition(v); err != nil {
			return err
		}
	}

	e, err := c.ds.PickVolumeCurrentEngine(v, es)
	if err != nil {
		return err
	}
	if e == nil {
		return nil
	}

	// Selection is read-only. Persist recovery promotion here on the engine
	// copy owned by volume reconciliation, never on an informer object.
	e.Spec.Active = true

	log := getLoggerForVolume(c.logger, v).WithField("currentEngine", e.Name)
	plannedDetachedReplicas, err := c.getPlannedDetachedReplicasForVolume(v)
	if err != nil {
		return err
	}

	// A local volume has exactly one replica and no engine replica mode map.
	// Derive robustness directly from that replica's instance state.
	if types.IsDataEngineLocal(v.Spec.DataEngine) {
		if len(rs) > 1 {
			return fmt.Errorf("local volume %v has more than one replica", v.Name)
		}

		oldRobustness := v.Status.Robustness
		v.Status.Robustness = longhorn.VolumeRobustnessUnknown
		for _, r := range rs {
			switch {
			case r.Spec.FailedAt != "" || r.Status.CurrentState == longhorn.InstanceStateError:
				v.Status.Robustness = longhorn.VolumeRobustnessFaulted
			case r.Status.CurrentState == longhorn.InstanceStateRunning:
				v.Status.Robustness = longhorn.VolumeRobustnessHealthy
				now := c.nowHandler()
				if r.Spec.HealthyAt == "" {
					r.Spec.HealthyAt = now
				}
				if r.Spec.LastHealthyAt == "" {
					r.Spec.LastHealthyAt = now
				}
			}
		}

		if oldRobustness != v.Status.Robustness {
			switch v.Status.Robustness {
			case longhorn.VolumeRobustnessHealthy:
				c.eventRecorder.Eventf(v, corev1.EventTypeNormal, constant.EventReasonHealthy, "volume %v became healthy", v.Name)
			case longhorn.VolumeRobustnessFaulted:
				c.eventRecorder.Eventf(v, corev1.EventTypeWarning, constant.EventReasonFaulted, "volume %v became faulted", v.Name)
			case longhorn.VolumeRobustnessUnknown:
				// A detached or still unscheduled local volume sits at
				// unknown by construction; only losing sight of a healthy
				// volume, e.g. during an instance manager restart, is
				// worth an event.
				if oldRobustness == longhorn.VolumeRobustnessHealthy {
					c.eventRecorder.Eventf(v, corev1.EventTypeWarning, constant.EventReasonUnknown, "volume %v robustness is unknown", v.Name)
				}
			}
		}
		return nil
	}

	if e.Status.CurrentState == longhorn.InstanceStateUnknown {
		if v.Status.Robustness != longhorn.VolumeRobustnessUnknown {
			v.Status.Robustness = longhorn.VolumeRobustnessUnknown
			c.eventRecorder.Eventf(v, corev1.EventTypeWarning, constant.EventReasonUnknown, "volume %v robustness is unknown", v.Name)
		}
		return nil
	}

	if e.Status.CurrentState != longhorn.InstanceStateRunning {
		// If a replica failed at attaching stage before engine become running,
		// there is no record in e.Status.ReplicaModeMap
		engineInstanceCreationCondition := types.GetCondition(e.Status.Conditions, longhorn.InstanceConditionTypeInstanceCreation)
		isNoAvailableBackend := strings.Contains(engineInstanceCreationCondition.Message, fmt.Sprintf("exit status %v", int(syscall.ENODATA)))
		for _, r := range rs {
			if _, ok := plannedDetachedReplicas[r.Name]; ok {
				continue
			}
			if isNoAvailableBackend || (r.Spec.FailedAt == "" && r.Status.CurrentState == longhorn.InstanceStateError) {
				log.Warnf("Replica %v that not in the engine mode map is marked as failed, current state %v, engine name %v, active %v, no available backend %v",
					r.Name, r.Status.CurrentState, r.Spec.EngineName, r.Spec.Active, isNoAvailableBackend)
				e.Spec.LogRequested = true
				r.Spec.LogRequested = true
				setReplicaFailedAt(r, c.nowHandler())
				r.Spec.DesireState = longhorn.InstanceStateStopped
			}
		}
		return nil
	}

	// wait for monitoring to start
	if e.Status.ReplicaModeMap == nil {
		return nil
	}

	replicaList := []*longhorn.Replica{}
	for _, r := range rs {
		replicaList = append(replicaList, r)
	}

	restoreStatusMap := map[string]*longhorn.RestoreStatus{}
	for addr, status := range e.Status.RestoreStatus {
		rName := datastore.ReplicaAddressToReplicaName(addr, replicaList)
		if _, exists := rs[rName]; exists {
			restoreStatusMap[rName] = status
		}
	}

	purgeStatusMap := map[string]*longhorn.PurgeStatus{}
	for addr, status := range e.Status.PurgeStatus {
		rName := datastore.ReplicaAddressToReplicaName(addr, replicaList)
		if _, exists := rs[rName]; exists {
			purgeStatusMap[rName] = status
		}
	}

	// 1. remove ERR replicas
	// 2. count RW replicas
	healthyCount := 0
	for rName, mode := range e.Status.ReplicaModeMap {
		r := rs[rName]
		if r == nil {
			continue
		}
		restoreStatus := restoreStatusMap[rName]
		purgeStatus := purgeStatusMap[rName]
		if mode == longhorn.ReplicaModeERR ||
			(restoreStatus != nil && restoreStatus.Error != "") ||
			(purgeStatus != nil && purgeStatus.Error != "") {
			if _, ok := plannedDetachedReplicas[rName]; ok {
				continue
			}
			if restoreStatus != nil && restoreStatus.Error != "" {
				c.eventRecorder.Eventf(v, corev1.EventTypeWarning, constant.EventReasonFailedRestore, "replica %v failed the restore: %s", r.Name, restoreStatus.Error)
			}
			if purgeStatus != nil && purgeStatus.Error != "" {
				c.eventRecorder.Eventf(v, corev1.EventTypeWarning, constant.EventReasonFailedSnapshotPurge, "replica %v failed the snapshot purge: %s", r.Name, purgeStatus.Error)
			}
			if r.Spec.FailedAt == "" {
				log.Warnf("Replica %v is marked as failed, current state %v, mode %v, engine name %v, active %v", r.Name, r.Status.CurrentState, mode, r.Spec.EngineName, r.Spec.Active)
				setReplicaFailedAt(r, c.nowHandler())
				e.Spec.LogRequested = true
				r.Spec.LogRequested = true
			}
			r.Spec.DesireState = longhorn.InstanceStateStopped
		} else if mode == longhorn.ReplicaModeRW {
			now := c.nowHandler()
			if r.Spec.HealthyAt == "" {
				c.backoff.DeleteEntry(r.Name)
				// Set HealthyAt to distinguish this replica from one that has never been rebuilt.
				r.Spec.HealthyAt = now
				r.Spec.RebuildRetryCount = 0
			}
			// Set LastHealthyAt to record the last time this replica became RW in an engine.
			if transitionTime, ok := e.Status.ReplicaTransitionTimeMap[rName]; !ok {
				log.Errorf("BUG: Replica %v is in mode %v but transition time was not recorded", r.Name, mode)
				r.Spec.LastHealthyAt = now
			} else {
				after, err := util.TimestampAfterTimestamp(transitionTime, r.Spec.LastHealthyAt)
				if err != nil {
					log.WithError(err).Warnf("Failed to check if replica %v transitioned to mode %v after it was last healthy", r.Name, mode)
				}
				if after || err != nil {
					r.Spec.LastHealthyAt = now
				}
			}
			healthyCount++
		}
	}

	if areAllReplicaUnknownAndErrored(e.Status.ReplicaModeMap) {
		shouldLogWarning := false
		for _, r := range rs {
			if _, ok := plannedDetachedReplicas[r.Name]; ok {
				continue
			}
			if r.Spec.EngineName != e.Name {
				continue
			}
			if r.Spec.FailedAt == "" {
				setReplicaFailedAt(r, c.nowHandler())
				e.Spec.LogRequested = true
				r.Spec.LogRequested = true
				shouldLogWarning = true
			}
			r.Spec.DesireState = longhorn.InstanceStateStopped
		}
		if shouldLogWarning {
			log.Warn("All replica in engine's ReplicaModeMap are unknown and errored. Marking all replicas of the engine as failed")
		}
	}

	// If a replica failed at attaching/migrating stage,
	// there is no record in e.Status.ReplicaModeMap
	for _, r := range rs {
		if _, ok := plannedDetachedReplicas[r.Name]; ok {
			continue
		}
		if r.Spec.FailedAt == "" && r.Status.CurrentState == longhorn.InstanceStateError {
			log.Warnf("Replica %v that not in the engine mode map is marked as failed, current state %v, engine name %v, active %v",
				r.Name, r.Status.CurrentState, r.Spec.EngineName, r.Spec.Active)
			e.Spec.LogRequested = true
			r.Spec.LogRequested = true
			setReplicaFailedAt(r, c.nowHandler())
			r.Spec.DesireState = longhorn.InstanceStateStopped
		}
	}

	// Cannot continue evicting or replenishing replicas during engine migration.
	isMigratingDone := !util.IsVolumeMigrating(v) && len(es) == 1

	oldRobustness := v.Status.Robustness
	if healthyCount == 0 { // no healthy replica exists, going to faulted
		// ReconcileVolumeState() will deal with the faulted case
		return nil
	}

	if healthyCount >= v.Spec.NumberOfReplicas {
		v.Status.Robustness = longhorn.VolumeRobustnessHealthy
		if oldRobustness == longhorn.VolumeRobustnessDegraded {
			c.eventRecorder.Eventf(v, corev1.EventTypeNormal, constant.EventReasonHealthy, "volume %v became healthy", v.Name)
		}

		if isMigratingDone {
			// Evict replicas for the volume
			if err := c.EvictReplicas(v, e, rs, healthyCount); err != nil {
				return err
			}

			// Migrate local replica when Data Locality is on
			// We turn off data locality while doing auto-attaching or restoring (e.g. frontend is disabled)
			if v.Status.State == longhorn.VolumeStateAttached && !v.Status.FrontendDisabled &&
				isDataLocalityBestEffort(v) && !hasLocalReplicaOnSameNodeAsEngine(e, rs) {
				if err := c.replenishReplicas(v, e, rs, e.Spec.NodeID); err != nil {
					return err
				}
			}

			setting := c.ds.GetAutoBalancedReplicasSetting(v, log)
			if setting != longhorn.ReplicaAutoBalanceDisabled {
				if err := c.replenishReplicas(v, e, rs, ""); err != nil {
					return err
				}
			}
		}
	} else { // healthyCount < v.Spec.NumberOfReplicas
		v.Status.Robustness = longhorn.VolumeRobustnessDegraded
		if oldRobustness != longhorn.VolumeRobustnessDegraded {
			v.Status.LastDegradedAt = c.nowHandler()
			c.eventRecorder.Eventf(v, corev1.EventTypeNormal, constant.EventReasonDegraded, "volume %v became degraded", v.Name)
		}

		cliAPIVersion, err := c.ds.GetDataEngineImageCLIAPIVersion(e.Status.CurrentImage, e.Spec.DataEngine)
		if err != nil {
			return err
		}

		// Rebuild is not supported when:
		//   1. the volume is being migrating to another node.
		//   2. the volume is old restore/DR volumes.
		//   3. the volume is expanding size.
		isOldRestoreVolume := (v.Status.IsStandby || v.Status.RestoreRequired) &&
			(types.IsDataEngineV1(e.Spec.DataEngine) && cliAPIVersion < engineapi.CLIVersionFour)
		isInExpansion := v.Spec.Size != e.Status.CurrentSize
		if isMigratingDone && !isOldRestoreVolume && !isInExpansion {
			if err := c.replenishReplicas(v, e, rs, ""); err != nil {
				return err
			}
		}
		// replicas will be started by ReconcileVolumeState() later
	}

	// Aggregate clone statuses across all replicas. For linked-clone volumes
	// all N replicas perform SnapshotCloneDst in parallel; for deep-copy clone
	// there is exactly 1 replica at this stage.
	if isCloneTargetCopyInProgress(v) {
		total, complete, errored := 0, 0, 0
		var firstError string
		for _, status := range e.Status.CloneStatus {
			if status == nil {
				continue
			}
			total++
			switch status.State {
			case engineapi.ProcessStateComplete:
				complete++
			case engineapi.ProcessStateError:
				errored++
				if firstError == "" {
					firstError = status.Error
				}
			}
		}

		if errored > 0 {
			if v.Spec.CloneMode != longhorn.CloneModeLinkedClone || complete == 0 {
				v.Status.CloneStatus.State = longhorn.VolumeCloneStateFailed
				c.eventRecorder.Eventf(
					v, corev1.EventTypeWarning, constant.EventReasonVolumeCloneFailed,
					"failed to clone snapshot %v with clone mode %v from source volume %v: %v",
					v.Status.CloneStatus.Snapshot, v.Spec.CloneMode, v.Status.CloneStatus.SourceVolume, firstError,
				)
			} else {
				// For linked-clone: at least one replica completed the clone; failed replicas
				// can be rebuilt from the successful ones via normal Longhorn replica rebuild.
				v.Status.CloneStatus.State = longhorn.VolumeCloneStateCopyCompletedAwaitingHealthy
				c.eventRecorder.Eventf(
					v, corev1.EventTypeWarning, constant.EventReasonVolumeCloneCopyCompleteAwaitingHealthy,
					"partially cloned snapshot %v with clone mode %v from source volume %v (%v/%v replicas succeeded); failed replicas will be rebuilt",
					v.Status.CloneStatus.Snapshot, v.Spec.CloneMode, v.Status.CloneStatus.SourceVolume, complete, total)
			}
		} else if total > 0 && complete == total {
			v.Status.CloneStatus.State = longhorn.VolumeCloneStateCopyCompletedAwaitingHealthy
			c.eventRecorder.Eventf(
				v, corev1.EventTypeWarning, constant.EventReasonVolumeCloneCopyCompleteAwaitingHealthy,
				"copied the data from snapshot %v of the source volume %v. Waiting for volume to be fully HA before marking the clone as completed",
				v.Status.CloneStatus.Snapshot, v.Status.CloneStatus.SourceVolume)
		}
	}

	if v.Status.CloneStatus.State == longhorn.VolumeCloneStateCopyCompletedAwaitingHealthy {
		if v.Status.Robustness == longhorn.VolumeRobustnessHealthy {
			v.Status.CloneStatus.State = longhorn.VolumeCloneStateCompleted
			c.eventRecorder.Eventf(v, corev1.EventTypeNormal, constant.EventReasonVolumeCloneCompleted,
				"finished cloning snapshot %v from source volume %v",
				v.Status.CloneStatus.Snapshot, v.Status.CloneStatus.SourceVolume)
		} else if v.Spec.CloneMode == longhorn.CloneModeLinkedClone && c.shouldCompleteLinkedCloneDespiteDegraded(v, rs) {
			v.Status.CloneStatus.State = longhorn.VolumeCloneStateCompleted
			c.eventRecorder.Eventf(v, corev1.EventTypeWarning, constant.EventReasonVolumeCloneCompleted,
				"marking clone of snapshot %v from source volume %v as completed despite degraded state: "+
					"rebuild retries exhausted or stale timeout reached",
				v.Status.CloneStatus.Snapshot, v.Status.CloneStatus.SourceVolume)
		}
	}

	return nil
}

func areAllReplicaUnknownAndErrored(replicaModeMap map[string]longhorn.ReplicaMode) bool {
	for rName, mode := range replicaModeMap {
		if !strings.HasPrefix(rName, unknownReplicaPrefix) {
			return false
		}
		if mode != longhorn.ReplicaModeERR {
			return false
		}
	}
	return true
}

func isAutoSalvageNeeded(rs map[string]*longhorn.Replica) bool {
	if isFirstAttachment(rs) {
		return areAllReplicasFailed(rs)
	}
	// We need to auto-salvage if there are no healthy and active replicas including those marked for deletion,
	return getHealthyAndActiveReplicaCount(rs, true) == 0 && getFailedReplicaCount(rs) > 0
}

func areAllReplicasFailed(rs map[string]*longhorn.Replica) bool {
	for _, r := range rs {
		if r.Spec.FailedAt == "" {
			return false
		}
	}
	return true
}

// isFirstAttachment returns true if this is the first time the volume is attached.
// I.e., all replicas have empty Spec.HealthyAt
func isFirstAttachment(rs map[string]*longhorn.Replica) bool {
	for _, r := range rs {
		if r.Spec.HealthyAt != "" {
			return false
		}
	}
	return true
}

func isHealthyAndActiveReplica(r *longhorn.Replica, includeMarkedForDeletion bool) bool {
	if r.Spec.FailedAt != "" {
		return false
	}
	if r.Spec.HealthyAt == "" {
		return false
	}
	if !r.Spec.Active {
		return false
	}
	if !includeMarkedForDeletion {
		if !r.DeletionTimestamp.IsZero() {
			return false
		}
	}
	return true
}

// Usually, we consider a replica to be healthy if its spec.HealthyAt != "". However, a corrupted replica can also have
// spec.HealthyAt != "". In the normal flow of events, such a replica will eventually fail and be rebuilt when the
// corruption is detected. However, in rare cases, all replicas may fail and the corrupted replica may temporarily be
// the only one available for autosalvage. When this happens, we clear spec.FailedAt from the corrupted replica and
// repeatedly fail to run an engine with it. We can likely manually recover from this situation, but only if we avoid
// cleaning up the other, non-corrupted replicas. This function provides a extra check in addition to
// isHealthyAndActiveReplica. If we see a replica with spec.LastFailedAt (indicating it has failed sometime in the past,
// even if we are currently attempting to use it), we confirm that it has spec.LastHealthyAt (indicating the last time
// it successfully became read/write in an engine) after spec.LastFailedAt. If the replica does not meet this condition,
// it is not "safe as last replica", and we should not clean up the other replicas for its volume.
func isSafeAsLastReplica(r *longhorn.Replica) bool {
	if !isHealthyAndActiveReplica(r, false) {
		return false
	}
	// We know r.Spec.LastHealthyAt != "" because r.Spec.HealthyAt != "" from isHealthyAndActiveReplica.
	if r.Spec.LastFailedAt != "" {
		healthyAfterFailed, err := util.TimestampAfterTimestamp(r.Spec.LastHealthyAt, r.Spec.LastFailedAt)
		if err != nil {
			logrus.WithField("replica", r.Name).Errorf("Failed to verify if safe as last replica: %v", err)
		}
		if !healthyAfterFailed || err != nil {
			return false
		}
	}
	return true
}

func getHealthyAndActiveReplicaCount(rs map[string]*longhorn.Replica, includeMarkedForDeletion bool) int {
	count := 0
	for _, r := range rs {
		if isHealthyAndActiveReplica(r, includeMarkedForDeletion) {
			count++
		}
	}
	return count
}

// See comments for isSafeAsLastReplica for an explanation of why we need this.
func getSafeAsLastReplicaCount(rs map[string]*longhorn.Replica) int {
	count := 0
	for _, r := range rs {
		if isSafeAsLastReplica(r) {
			count++
		}
	}
	return count
}

func getFailedReplicaCount(rs map[string]*longhorn.Replica) int {
	count := 0
	for _, r := range rs {
		if r.Spec.FailedAt != "" {
			count++
		}
	}
	return count
}

func (c *VolumeController) cleanupReplicas(v *longhorn.Volume, es map[string]*longhorn.Engine, rs map[string]*longhorn.Replica, efs map[string]*longhorn.EngineFrontend) error {
	// TODO: I don't think it's a good idea to cleanup replicas during a migration or engine image update
	// 	since the getHealthyReplicaCount function doesn't differentiate between replicas of different engines
	// 	then during cleanupExtraHealthyReplicas the condition `healthyCount > v.Spec.NumberOfReplicas` will be true
	//  which can lead to incorrect deletion of replicas.
	//  Allow to delete replicas in `cleanupCorruptedOrStaleReplicas` marked as failed before IM-r started during engine image update.
	if util.IsVolumeMigrating(v) {
		return nil
	}

	plannedDetachedReplicas, err := c.getPlannedDetachedReplicasForVolume(v)
	if err != nil {
		return err
	}
	if len(plannedDetachedReplicas) > 0 {
		return nil
	}

	e, err := c.ds.PickVolumeCurrentEngine(v, es)
	if err != nil {
		return err
	}

	if err := c.cleanupCorruptedOrStaleReplicas(v, rs); err != nil {
		return err
	}

	// give a chance to delete new replicas failed when upgrading volume and waiting for IM-r starting
	if isV1VolumeUpgrading(v) {
		return nil
	}

	if err := c.cleanupFailedToScheduleReplicas(v, rs); err != nil {
		return err
	}

	// Delay extra healthy replica cleanup until the attached volume is fully opened.
	// This protection is only needed for v2 engine switchover/revert, where the
	// engine can already report enough healthy replicas while the frontend is still
	// suspended or missing its endpoint.
	if types.IsDataEngineV2(v.Spec.DataEngine) &&
		v.Status.State == longhorn.VolumeStateAttached &&
		!c.areVolumeDependentResourcesOpened(v, e, rs, efs) {
		return nil
	}

	if err := c.cleanupExtraHealthyReplicas(v, e, rs); err != nil {
		return err
	}

	return nil
}

// getPlannedDetachedReplicasForVolume returns replicas an active IMU plans to
// detach from a volume's current engine. Plans are created only for attached
// volumes, but remain protected during attachment transitions so volume
// reconciliation does not mark the replicas failed, rebuild them, or reuse them.
func (c *VolumeController) getPlannedDetachedReplicasForVolume(v *longhorn.Volume) (map[string]struct{}, error) {
	plannedDetachedReplicas := map[string]struct{}{}
	if !types.IsDataEngineV2(v.Spec.DataEngine) {
		return plannedDetachedReplicas, nil
	}
	if v.Status.State != longhorn.VolumeStateAttached &&
		v.Status.State != longhorn.VolumeStateAttaching &&
		v.Status.State != longhorn.VolumeStateDetaching {
		return plannedDetachedReplicas, nil
	}

	imus, err := c.ds.ListInstanceManagerUpgradesRO()
	if err != nil {
		return nil, err
	}
	for _, imu := range imus {
		switch imu.Status.State {
		case longhorn.InstanceManagerUpgradeStatePending:
			if len(imu.Status.Engines) != 0 {
				continue
			}
		case longhorn.InstanceManagerUpgradeStateRelocatingEngines:
		case longhorn.InstanceManagerUpgradeStateWaitingForSourceIM,
			longhorn.InstanceManagerUpgradeStateRestoringEngines:
		default:
			continue
		}

		for _, plannedReplica := range imu.Status.PlannedDetachedReplicas[v.Name] {
			plannedDetachedReplicas[plannedReplica.Name] = struct{}{}
		}
	}

	return plannedDetachedReplicas, nil
}

// cleanupEngineFrontends cleans up EngineFrontends during volume deletion
func (c *VolumeController) cleanupCorruptedOrStaleReplicas(v *longhorn.Volume, rs map[string]*longhorn.Replica) error {
	// See comments for isSafeAsLastReplica for an explanation of why we call getSafeAsLastReplicaCount instead of
	// getHealthyAndActiveReplicaCount here.
	safeAsLastReplicaCount := getSafeAsLastReplicaCount(rs)
	cleanupLeftoverReplicas := !isV1VolumeUpgrading(v) && !util.IsVolumeMigrating(v)
	log := getLoggerForVolume(c.logger, v)

	for _, r := range rs {
		if cleanupLeftoverReplicas {
			if !r.Spec.Active {
				// Leftover by live upgrade or migration. Successful or not, there are replicas left to clean up
				log.Infof("Removing inactive replica %v", r.Name)
				if err := c.deleteReplica(r, rs); err != nil {
					return err
				}
				continue
			} else if r.Spec.Image != v.Spec.Image {
				// r.Spec.Active shouldn't be set for the leftover replicas, something must wrong
				log.WithField("replica", r.Name).Warnf("Replica engine image %v is different from volume engine image %v, "+
					"but replica spec.Active has been set", r.Spec.Image, v.Spec.Image)
			}
		}

		if r.Spec.FailedAt == "" {
			continue
		}

		if r.DeletionTimestamp != nil {
			continue
		}

		// Do not clean up a replica that is still referenced by linked-clone replicas.
		// The clone replica depends on this replica's data remaining intact until the
		// clone replica itself is removed or rebuilt.
		cloneReplicas, err := c.ds.ListLinkedCloneReplicasBySrcReplicaRO(r.Name)
		if err != nil {
			return errors.Wrapf(err, "failed to list linked-clone replicas for replica %v", r.Name)
		}
		if len(cloneReplicas) > 0 {
			log.WithField("replica", r.Name).Debug("Skipping cleanup: replica is the source of linked-clone replica(s)")
			continue
		}

		if c.shouldCleanUpFailedReplica(v, r, safeAsLastReplicaCount) {
			log.WithField("replica", r.Name).Info("Cleaning up corrupted, staled replica")
			if err := c.deleteReplica(r, rs); err != nil {
				return errors.Wrapf(err, "failed to clean up staled replica %v", r.Name)
			}
		}
	}

	return nil
}

func (c *VolumeController) cleanupFailedToScheduleReplicas(v *longhorn.Volume, rs map[string]*longhorn.Replica) (err error) {
	healthyCount := getHealthyAndActiveReplicaCount(rs, false)
	var replicasToCleanUp []*longhorn.Replica

	if hasReplicaEvictionRequested(rs) {
		return nil
	}

	for _, r := range rs {
		if r.Spec.HealthyAt == "" && r.Spec.NodeID == "" {
			// It is pinned to the current node, so the generic rule below would keep it forever.
			if isDataLocalityStrictLocal(v) {
				if healthyCount >= v.Spec.NumberOfReplicas {
					replicasToCleanUp = append(replicasToCleanUp, r)
				}
				continue
			}
			// If this unscheduled replica has HardNodeAffinity when DataLocality is disabled, we can delete it
			// immediately. It is better to replenish a new replica without HardNodeAffinity so we can avoid corner
			// cases like https://github.com/longhorn/longhorn/issues/8522.
			if isDataLocalityDisabled(v) && r.Spec.HardNodeAffinity != "" {
				replicasToCleanUp = append(replicasToCleanUp, r)
			}
			// Otherwise, only clean up failed to schedule replicas when there are enough existing healthy ones.
			if healthyCount >= v.Spec.NumberOfReplicas && r.Spec.HardNodeAffinity != v.Status.CurrentNodeID {
				replicasToCleanUp = append(replicasToCleanUp, r)
			}
		}
	}

	for _, r := range replicasToCleanUp {
		logrus.Infof("Cleaning up failed-to-schedule replica %v", r.Name)
		if err := c.deleteReplica(r, rs); err != nil {
			return errors.Wrapf(err, "failed to clean up failed-to-schedule replica %v", r.Name)
		}
	}

	return nil
}

func (c *VolumeController) cleanupExtraHealthyReplicas(v *longhorn.Volume, e *longhorn.Engine, rs map[string]*longhorn.Replica) (err error) {
	healthyCount := getHealthyAndActiveReplicaCount(rs, false)
	if healthyCount <= v.Spec.NumberOfReplicas {
		return nil
	}

	c.logger.Info("Cleaning up extra healthy replicas")

	// Exclude replicas that are referenced as a source by linked-clone replicas.
	// Deleting such replicas would be rejected by the webhook, causing an
	// endless retry loop.
	deletableRs, err := c.filterOutLinkedCloneSrcReplicas(rs)
	if err != nil {
		return err
	}

	var cleaned bool
	if cleaned, err = c.cleanupEvictionRequestedReplicas(v, rs, deletableRs); err != nil || cleaned {
		return err
	}

	if cleaned, err = c.cleanupDataLocalityReplicas(v, e, rs, deletableRs); err != nil || cleaned {
		return err
	}

	// Auto-balanced replicas get cleaned based on the sorted order. Hence,
	// cleaning up for data locality replica needs to go first. Or else, a
	// new replica could have a name alphabetically smaller than all the
	// existing replicas. And this causes a rebuilding loop if this new
	// replica is for data locality.
	// Ref: https://github.com/longhorn/longhorn/issues/4761
	if cleaned, err = c.cleanupAutoBalancedReplicas(v, e, rs, deletableRs); err != nil || cleaned {
		return err
	}

	return nil
}

// filterOutLinkedCloneSrcReplicas returns a copy of rs excluding replicas that
// are currently referenced as a source by linked-clone replicas. This prevents
// cleanup loops where the controller keeps trying to delete a src replica and
// the webhook keeps rejecting it.
func (c *VolumeController) filterOutLinkedCloneSrcReplicas(rs map[string]*longhorn.Replica) (map[string]*longhorn.Replica, error) {
	filtered := make(map[string]*longhorn.Replica, len(rs))
	for name, r := range rs {
		clones, err := c.ds.ListLinkedCloneReplicasBySrcReplicaRO(name)
		if err != nil {
			return nil, err
		}
		if len(clones) > 0 {
			continue
		}
		filtered[name] = r
	}
	return filtered, nil
}

// isDeletionCandidateNeededForBalance returns true when there is exactly
// one deletion candidate and removing it would leave the volume in an
// unbalanced state that auto-balance would immediately try to fix by creating
// a new replica. Skipping cleanup in this case prevents an infinite
// create/delete loop where auto-balance creates a replica on a new node and
// cleanup immediately removes it.
func (c *VolumeController) isDeletionCandidateNeededForBalance(v *longhorn.Volume, e *longhorn.Engine, rs map[string]*longhorn.Replica, candidateRNames []string) bool {
	log := getLoggerForVolume(c.logger, v)

	// Only applies when exactly 1 candidate remains. Auto-balance creates
	// one extra at a time, so 2+ candidates means at least one is on an
	// over-populated node and safe to remove.
	if len(candidateRNames) != 1 {
		return false
	}

	// Build replica map without the sole candidate to simulate removal.
	candidateName := candidateRNames[0]
	rsWithout := make(map[string]*longhorn.Replica, len(rs)-1)
	for name, r := range rs {
		if name == candidateName {
			continue
		}
		rsWithout[name] = r
	}

	// Check node-level balance.
	nodeAdjust, _, err := c.getReplicaCountForAutoBalanceNode(v, e, rsWithout)
	if err != nil {
		log.WithError(err).Warnf("Failed to check node balance for deletion candidate %s protection, avoid the cleanup for now", candidateName)
		return true
	}
	if nodeAdjust > 0 {
		log.Debugf("Skipping cleanup of sole deletion candidate %v: removing it would require node-level rebalancing", candidateName)
		return true
	}

	// Check zone-level balance.
	zoneAdjust, _, err := c.getReplicaCountForAutoBalanceZone(v, e, rsWithout)
	if err != nil {
		log.WithError(err).Warnf("Failed to check zone balance for deletion candidate %s protection, avoid the cleanup for now", candidateName)
		return true
	}
	if zoneAdjust > 0 {
		log.Debugf("Skipping cleanup of sole deletion candidate %v: removing it would require zone-level rebalancing", candidateName)
		return true
	}

	return false
}

func (c *VolumeController) cleanupEvictionRequestedReplicas(v *longhorn.Volume, rs, deletableRs map[string]*longhorn.Replica) (bool, error) {
	log := getLoggerForVolume(c.logger, v)

	// If there is no non-evicting healthy replica,
	// Longhorn should retain one evicting healthy replica.
	hasNonEvictingHealthyReplica := false
	evictingHealthyReplica := ""
	for _, r := range deletableRs {
		if !datastore.IsAvailableHealthyReplica(r) {
			continue
		}
		if !r.Spec.EvictionRequested {
			hasNonEvictingHealthyReplica = true
			break
		}
		evictingHealthyReplica = r.Name
	}

	for _, r := range deletableRs {
		if !r.Spec.EvictionRequested {
			continue
		}
		if !hasNonEvictingHealthyReplica && r.Name == evictingHealthyReplica {
			log.Warnf("Failed to evict replica %v for now since there is no other healthy replica", r.Name)
			continue
		}
		if err := c.deleteReplica(r, rs); err != nil {
			if !apierrors.IsConflict(err) && !apierrors.IsNotFound(err) {
				c.eventRecorder.Eventf(v, corev1.EventTypeWarning,
					constant.EventReasonEvictionFailed,
					"volume %v failed to evict replica %v",
					v.Name, r.Name)
				return false, err
			}
			return false, err
		}
		log.Infof("Evicted replica %v in disk %v of node %v ", r.Name, r.Spec.DiskID, r.Spec.NodeID)
		return true, nil
	}
	return false, nil
}

func (c *VolumeController) cleanupReplicaInNotReadyEnv(v *longhorn.Volume, rs map[string]*longhorn.Replica) (bool, error) {
	log := getLoggerForVolume(c.logger, v)

	// Pick up the replicas in not-ready nodes or in not-running instance manager first
	var chosenReplica *longhorn.Replica
	for _, r := range rs {
		if r.Spec.NodeID == "" {
			continue
		}
		isNotReady, err := c.ds.IsNodeDownOrDeleted(r.Spec.NodeID)
		if err != nil {
			return false, errors.Wrapf(err, "failed to check if node %v is down or deleted during replica cleanup in not-ready env", r.Spec.NodeID)
		}
		if isNotReady {
			log.Infof("Deleting replica %v on down or deleted node %v", r.Name, r.Spec.NodeID)
			chosenReplica = rs[r.Name]
			break
		}
		// A replica without an instance manager (e.g. a stopped or failed replica) cannot be
		// checked here. Skip it instead of failing the whole reconcile.
		if r.Status.InstanceManagerName == "" {
			continue
		}
		im, err := c.ds.GetInstanceManagerRO(r.Status.InstanceManagerName)
		if err != nil {
			return false, err
		}
		if im == nil || im.Status.CurrentState != longhorn.InstanceManagerStateRunning {
			log.Infof("Deleting replica %v in not-running instance manager %v", r.Name, r.Status.InstanceManagerName)
			chosenReplica = rs[r.Name]
			break
		}
	}

	if chosenReplica != nil {
		if err := c.deleteReplica(chosenReplica, rs); err != nil {
			return false, err
		}
		return true, nil
	}
	return false, nil
}

// getReplicaCandidateInUnstableEnv uses kube node Ready transition time as a heuristic to identify replicas on recently recovered nodes, assuming the disk or node was unstable before recovery.
func (c *VolumeController) getReplicaCandidateInUnstableEnv(v *longhorn.Volume, rs map[string]*longhorn.Replica) (*longhorn.Replica, error) {
	log := getLoggerForVolume(c.logger, v)

	// Pick up the replicas on the node that becomes ready most recently.
	// Here we use kube node rather than Longhorn node because Longhorn node's ready condition will be affected by
	// the corresponding longhorn-manager pod.
	var chosenReplica *longhorn.Replica
	var lastReadyReplicas []*longhorn.Replica
	var lastReadyTransitionTime, secondLastReadyTransitionTime metav1.Time
	nodeReplicasMap := make(map[string][]*longhorn.Replica, len(rs))
	for _, r := range rs {
		if isHealthyAndActiveReplica(r, false) {
			if nodeReplicasMap[r.Spec.NodeID] == nil {
				nodeReplicasMap[r.Spec.NodeID] = []*longhorn.Replica{r}
			} else {
				nodeReplicasMap[r.Spec.NodeID] = append(nodeReplicasMap[r.Spec.NodeID], r)
			}
		}
	}
	nodes, err := c.ds.ListKubeNodesRO()
	if err != nil {
		return nil, err
	}
	for _, node := range nodes {
		if nodeReplicasMap[node.Name] == nil {
			continue
		}
		var readyCondition corev1.NodeCondition
		found := false
		for _, condition := range node.Status.Conditions {
			if condition.Type == corev1.NodeReady {
				readyCondition = condition
				found = true
				break
			}
		}
		if !found {
			log.Warnf("Failed to find ready condition for node %v during the replica cleanup, will skip it", node.Name)
			continue
		}
		// In case of a replica being on not-ready node, chose it first.
		if readyCondition.Status != corev1.ConditionTrue {
			if len(nodeReplicasMap[node.Name]) > 0 {
				chosenReplica = nodeReplicasMap[node.Name][0]
				log.Infof("Deleting replica %v on unstable node %s as its kube node ready condition is false", chosenReplica.Name, chosenReplica.Spec.NodeID)
				break
			}
		}

		if readyCondition.LastTransitionTime.After(lastReadyTransitionTime.Time) {
			lastReadyReplicas = nodeReplicasMap[node.Name]
			secondLastReadyTransitionTime = lastReadyTransitionTime
			lastReadyTransitionTime = readyCondition.LastTransitionTime
		} else if readyCondition.LastTransitionTime.After(secondLastReadyTransitionTime.Time) {
			secondLastReadyTransitionTime = readyCondition.LastTransitionTime
		}
	}

	// If there is a node being ready recently and the transition time is 30 minutes later than others,
	// it is likely that the disk was having issues before and just got recovered.
	// So choose the replica in that disk for deletion.
	if chosenReplica == nil && !lastReadyTransitionTime.IsZero() && !secondLastReadyTransitionTime.IsZero() &&
		lastReadyTransitionTime.After(secondLastReadyTransitionTime.Add(UnstableNodeReadyTimeThreshold)) {
		// We only pick up one of the replicas whose spec.HealthyAt is earlier than the node ready transition time,
		// which means the replica has been healthy before the node becomes ready or stable.
		// If all replicas on that node have spec.HealthyAt later than the node ready transition time,
		// to avoid false deletion,the cleanup will be skipped
		// https://github.com/longhorn/longhorn/issues/12926
		for _, r := range lastReadyReplicas {
			if r.Spec.HealthyAt == "" {
				continue
			}
			healthyAtTime, err := util.ParseTime(r.Spec.HealthyAt)
			if err != nil {
				log.WithError(err).Warnf("Failed to parse HealthyAt %v of replica %v, skipping unstable replica cleanup evaluation for this replica", r.Spec.HealthyAt, r.Name)
			}
			if healthyAtTime.Before(lastReadyTransitionTime.Time) {
				chosenReplica = r
				log.Infof("Deleting replica %v on unstable node %s disk %v (whose kube node ready transition time %v is over %v minutes later than others), since its healthy transition time %v is before the node ready transition time %v",
					chosenReplica.Name, chosenReplica.Spec.NodeID, chosenReplica.Spec.DiskID, lastReadyTransitionTime.Format(time.RFC3339), UnstableNodeReadyTimeThreshold.Minutes(),
					healthyAtTime.Format(time.RFC3339), lastReadyTransitionTime.Format(time.RFC3339))
				break
			}
		}
	}

	return chosenReplica, nil
}

func (c *VolumeController) cleanupReplicaInUnstableEnv(v *longhorn.Volume, rs map[string]*longhorn.Replica) (bool, error) {
	chosenReplica, err := c.getReplicaCandidateInUnstableEnv(v, rs)
	if err != nil {
		return false, err
	}

	if chosenReplica != nil {
		// Count healthy replicas per node so we can check whether deleting
		// from the unstable node would worsen the balance.
		nodeCounts := map[string]int{}
		nodeReplicas := map[string]*longhorn.Replica{}
		for _, r := range rs {
			if isHealthyAndActiveReplica(r, false) {
				nodeCounts[r.Spec.NodeID]++
				nodeReplicas[r.Spec.NodeID] = r
			}
		}
		chosenCount := nodeCounts[chosenReplica.Spec.NodeID]
		maxCount := 0
		maxNode := ""
		for nodeID, cnt := range nodeCounts {
			if cnt > maxCount {
				maxCount = cnt
				maxNode = nodeID
			}
		}
		// If the unstable node has fewer replicas than the most-loaded node,
		// deleting from it would worsen the imbalance.  Redirect the deletion
		// to the most-loaded node instead.
		if chosenCount < maxCount && maxNode != "" && maxNode != chosenReplica.Spec.NodeID {
			chosenReplica = nodeReplicas[maxNode]
		}

		if err := c.deleteReplica(chosenReplica, rs); err != nil {
			return false, err
		}
		return true, nil
	}
	return false, nil
}

func (c *VolumeController) cleanupAutoBalancedReplicas(v *longhorn.Volume, e *longhorn.Engine, rs, deletableRs map[string]*longhorn.Replica) (bool, error) {
	log := getLoggerForVolume(c.logger, v).WithField("replicaAutoBalanceType", "delete")

	setting := c.ds.GetAutoBalancedReplicasSetting(v, log)
	if setting == longhorn.ReplicaAutoBalanceDisabled {
		return false, nil
	}

	// In case of potential regressions or unexpected behavior changes, these cleanups are available only when
	// the auto balance setting is enabled.
	// See https://github.com/longhorn/longhorn/issues/11730 and https://github.com/longhorn/longhorn/issues/12511
	if cleaned, err := c.cleanupReplicaInNotReadyEnv(v, deletableRs); err != nil || cleaned {
		return cleaned, err
	}

	if cleaned, err := c.cleanupReplicaInUnstableEnv(v, deletableRs); err != nil || cleaned {
		return cleaned, err
	}

	var rNames []string
	if setting == longhorn.ReplicaAutoBalanceBestEffort {
		_, rNames, _ = c.getReplicaCountForAutoBalanceBestEffort(v, e, deletableRs, c.getReplicaCountForAutoBalanceNode)
		if len(rNames) == 0 {
			_, rNames, _ = c.getReplicaCountForAutoBalanceBestEffort(v, e, deletableRs, c.getReplicaCountForAutoBalanceZone)
		}
	}

	var err error
	if len(rNames) == 0 {
		rNames, err = c.getPreferredReplicaCandidatesForDeletion(deletableRs)
		if err != nil {
			return false, err
		}

		log.Infof("Found replica deletion candidates %v", rNames)
	} else {
		log.Infof("Found replica deletion candidates %v with best-effort", rNames)
	}

	if len(rNames) == 0 {
		return false, nil
	}

	rNames, err = c.getSortedReplicasByAscendingStorageAvailable(rNames, deletableRs)
	if err != nil {
		return false, err
	}

	// If there's only one deletion candidate and removing it would leave
	// the volume unbalanced (auto-balance would immediately recreate it),
	// skip cleanup to avoid an infinite create/delete loop.
	if c.isDeletionCandidateNeededForBalance(v, e, rs, rNames) {
		return false, nil
	}

	r := deletableRs[rNames[0]]
	log.Infof("Deleting replica %v", r.Name)
	if err := c.deleteReplica(r, rs); err != nil {
		return false, err
	}
	return true, nil
}

func (c *VolumeController) cleanupDataLocalityReplicas(v *longhorn.Volume, e *longhorn.Engine, rs, deletableRs map[string]*longhorn.Replica) (bool, error) {
	if types.IsDataEngineV2(v.Spec.DataEngine) {
		// Skip data locality cleanup when the engine is not running. If the engine crashed or stopped,
		// we cannot verify replica data integrity through the engine's mode map, and data locality is
		// irrelevant for a non-serving volume. Preserving all healthy replicas avoids discarding a
		// known-good older replica in favor of a recently rebuilt local one whose data may be suspect.
		if e == nil || e.Status.CurrentState != longhorn.InstanceStateRunning {
			return false, nil
		}
	}
	if !isDataLocalityDisabled(v) &&
		hasLocalReplicaOnSameNodeAsEngine(e, deletableRs) {

		rNames, err := c.getPreferredReplicaCandidatesForDeletion(deletableRs)
		if err != nil {
			return false, err
		}

		// Randomly delete extra non-local healthy replicas in the preferred candidate list rNames
		// Sometime cleanupExtraHealthyReplicas() is called more than once with the same input (v,e,rs).
		// To make the deleting operation idempotent and prevent deleting more replica than needed,
		// we always delete the replica with the smallest name.
		sort.Strings(rNames)
		for _, rName := range rNames {
			r := deletableRs[rName]
			if r.Spec.NodeID != e.Spec.NodeID {
				if err := c.deleteReplica(r, rs); err != nil {
					return false, err
				}
				return true, nil
			}
		}
	}
	return false, nil
}

func (c *VolumeController) isUnmapMarkSnapChainRemovedEnabled(v *longhorn.Volume) (bool, error) {
	if v.Spec.UnmapMarkSnapChainRemoved != longhorn.UnmapMarkSnapChainRemovedIgnored {
		return v.Spec.UnmapMarkSnapChainRemoved == longhorn.UnmapMarkSnapChainRemovedEnabled, nil
	}

	return c.ds.GetSettingAsBool(types.SettingNameRemoveSnapshotsDuringFilesystemTrim)
}

func (c *VolumeController) syncVolumeUnmapMarkSnapChainRemovedSetting(v *longhorn.Volume, es map[string]*longhorn.Engine, rs map[string]*longhorn.Replica) error {
	if es == nil && rs == nil {
		return nil
	}

	unmapMarkEnabled, err := c.isUnmapMarkSnapChainRemovedEnabled(v)
	if err != nil {
		return err
	}

	for _, e := range es {
		e.Spec.UnmapMarkSnapChainRemovedEnabled = unmapMarkEnabled
	}
	for _, r := range rs {
		r.Spec.UnmapMarkDiskChainRemovedEnabled = unmapMarkEnabled
	}

	return nil
}

func (c *VolumeController) syncVolumeRebuildConcurrentSyncLimitSetting(v *longhorn.Volume, es map[string]*longhorn.Engine) error {
	if es == nil {
		return nil
	}
	if !types.IsDataEngineV1(v.Spec.DataEngine) {
		return nil
	}

	limit := v.Spec.RebuildConcurrentSyncLimit
	if limit < 1 {
		val, err := c.ds.GetSettingAsIntByDataEngine(types.SettingNameReplicaRebuildConcurrentSyncLimit, v.Spec.DataEngine)
		if err != nil {
			return err
		}
		limit = int(val)
	}

	for _, e := range es {
		e.Spec.RebuildConcurrentSyncLimit = limit
	}

	return nil
}

func (c *VolumeController) syncVolumeSnapshotSetting(v *longhorn.Volume, es map[string]*longhorn.Engine, rs map[string]*longhorn.Replica) error {
	if es == nil && rs == nil {
		return nil
	}
	// The webhook ONLY allows volume.spec.snapshotMaxCount to be modified during a migration if a Longhorn upgrade is
	// changing the value from 0 (unset) to 250 (the maximum). To be safe, don't apply the change to engines or replicas
	// until the migration is complete.
	if util.IsVolumeMigrating(v) {
		return nil
	}

	for _, e := range es {
		e.Spec.SnapshotMaxCount = v.Spec.SnapshotMaxCount
		e.Spec.SnapshotMaxSize = v.Spec.SnapshotMaxSize
	}
	for _, r := range rs {
		r.Spec.SnapshotMaxCount = v.Spec.SnapshotMaxCount
		r.Spec.SnapshotMaxSize = v.Spec.SnapshotMaxSize
	}

	return nil
}

func (c *VolumeController) reconcileBackingImageCompatibilityCondition(v *longhorn.Volume) error {
	if v.Spec.BackingImage == "" {
		return nil
	}

	backingImage, err := c.ds.GetBackingImageRO(v.Spec.BackingImage)
	if err != nil {
		return err
	}

	virtualSize := backingImage.Status.VirtualSize
	if virtualSize == 0 {
		v.Status.Conditions = types.SetCondition(v.Status.Conditions,
			longhorn.VolumeConditionTypeBackingImageIncompatible,
			longhorn.ConditionStatusFalse, "", "")
		return nil
	}

	if v.Spec.Size < virtualSize {
		message := fmt.Sprintf("backing image virtual size %v is larger than volume size %v", virtualSize, v.Spec.Size)
		v.Status.Conditions = types.SetCondition(v.Status.Conditions, longhorn.VolumeConditionTypeBackingImageIncompatible,
			longhorn.ConditionStatusTrue, longhorn.VolumeConditionReasonBackingImageVirtualSizeTooLarge, message)
		return nil
	}

	v.Status.Conditions = types.SetCondition(v.Status.Conditions,
		longhorn.VolumeConditionTypeBackingImageIncompatible,
		longhorn.ConditionStatusFalse, "", "")

	return nil
}

// ReconcileVolumeState handles the attaching and detaching of volume
func (c *VolumeController) ReconcileVolumeState(v *longhorn.Volume, es map[string]*longhorn.Engine, rs map[string]*longhorn.Replica, efs map[string]*longhorn.EngineFrontend) (err error) {
	defer func() {
		err = errors.Wrapf(err, "failed to reconcile volume state for %v", v.Name)
	}()

	log := getLoggerForVolume(c.logger, v)

	e, err := c.ds.PickVolumeCurrentEngine(v, es)
	if err != nil {
		return err
	}

	if v.Status.CurrentImage == "" {
		v.Status.CurrentImage = v.Spec.Image
	}

	if err := c.checkAndInitVolumeRestore(v); err != nil {
		return err
	}

	if err := c.updateRequestedBackupForVolumeRestore(v, e); err != nil {
		return err
	}

	if err := c.checkAndInitVolumeClone(v, e, log); err != nil {
		return err
	}

	if err := c.syncLinkedCloneReplicaSourceFields(v, rs); err != nil {
		return err
	}

	if err := c.updateRequestedDataSourceForVolumeCloning(v, e); err != nil {
		return err
	}

	isNewVolume, e, err := c.reconcileVolumeCreation(v, e, es, rs, efs)
	if err != nil {
		return err
	}
	if e == nil {
		log.Warnf("Engine is nil while reconcile volume creation")
		return nil
	}

	c.reconcileLogRequest(e, rs)

	if err := c.reconcileVolumeCondition(v, e, rs, log); err != nil {
		return err
	}

	if err := c.reconcileVolumeSize(v, e, rs, efs); err != nil {
		return err
	}

	v.Status.FrontendDisabled = v.Spec.DisableFrontend

	// Clear SalvageRequested flag if SalvageExecuted flag has been set.
	// SalvageRequested is RAID1-only (the engine uses it to filter replicas at
	// startup); EC volumes do not use this flag.
	if e.Spec.SalvageRequested && e.Status.SalvageExecuted {
		e.Spec.SalvageRequested = false
	}

	if isECVolume(v) {
		if err := c.handleECAutoSalvage(v); err != nil {
			return err
		}
	} else if isAutoSalvageNeeded(rs) {
		v.Status.Robustness = longhorn.VolumeRobustnessFaulted
		// If the volume is faulted, we don't need to have RWX fast failover.
		// If shareManager is delinquent, clear both delinquent and stale state.
		// If we don't do that volume will stuck in auto-savage loop.
		// See https://github.com/longhorn/longhorn/issues/9089
		if err := c.handleDelinquentAndStaleStateForFaultedRWXVolume(v); err != nil {
			return err
		}

		autoSalvage, err := c.ds.GetSettingAsBool(types.SettingNameAutoSalvage)
		if err != nil {
			return err
		}
		// To make sure that we don't miss the `isAutoSalvageNeeded` event, This IF statement makes sure the `e.Spec.SalvageRequested=true`
		// persist in ETCD before Longhorn salvages the failed replicas in the IF statement below it.
		// More explanation: when all replicas fails, Longhorn tries to set `e.Spec.SalvageRequested=true`
		// and try to detach the volume by setting `v.Status.CurrentNodeID = ""`.
		// Because at the end of volume syncVolume(), Longhorn updates CRs in the order: replicas, engine, volume,
		// when volume changes from v.Status.State == longhorn.VolumeStateAttached to v.Status.State == longhorn.VolumeStateDetached,
		// we know that volume RS has been updated and therefore the engine RS also has been updated and persisted in ETCD.
		// At this moment, Longhorn goes into the IF statement below this IF statement and salvage all replicas.
		if autoSalvage && !v.Status.IsStandby && !v.Status.RestoreRequired {
			// Since all replica failed and autoSalvage is enable, mark engine controller salvage requested
			e.Spec.SalvageRequested = true
			log.Infof("All replicas are failed, set engine salvageRequested to %v", e.Spec.SalvageRequested)
		}
		// make sure the volume is detached before automatically salvage replicas
		if autoSalvage && v.Status.State == longhorn.VolumeStateDetached && !v.Status.IsStandby && !v.Status.RestoreRequired {
			log.Info("All replicas are failed, auto-salvaging volume")

			lastFailedAt := time.Time{}
			failedUsableReplicas := map[string]*longhorn.Replica{}
			dataExists := false

			// For linked-clone volumes, verify the source volume still exists before
			// considering any replica as a salvage candidate. SPDK prevents deletion
			// of a parent lvol while child lvols reference it, so the CoW chain on
			// disk is intact as long as the source volume has not been removed.
			// Use the immutable label (stamped at admission) rather than
			// CloneStatus.SourceVolume which may not be populated yet when salvage runs.
			srcVolumeGone := false
			if v.Spec.CloneMode == longhorn.CloneModeLinkedClone {
				srcVolName := v.Labels[types.GetLonghornLabelKey(types.LonghornLabelCloneSourceVolume)]
				if srcVolName != "" {
					if _, srcVolErr := c.ds.GetVolumeRO(srcVolName); srcVolErr != nil {
						if apierrors.IsNotFound(srcVolErr) {
							log.Warnf("Skipping salvage: source volume %v no longer exists", srcVolName)
							srcVolumeGone = true
						} else {
							log.WithError(srcVolErr).Warnf("Failed to get source volume %v for linked-clone salvage check", srcVolName)
						}
					}
				}
			}

			for _, r := range rs {
				if r.Spec.HealthyAt == "" {
					continue
				}
				dataExists = true
				if r.Spec.NodeID == "" || r.Spec.DiskID == "" {
					continue
				}
				// Skip salvage of linked-clone replicas when the source volume is gone.
				if srcVolumeGone {
					continue
				}
				// For a linked-clone replica, also verify its source replica is healthy.
				// If it is still rebuilding or failed, the CoW chain may not be accessible
				// yet - skip this candidate and retry on the next reconcile.
				if r.Spec.LinkedCloneSrcReplicaName != "" {
					srcReplica, srcRepErr := c.ds.GetReplicaRO(r.Spec.LinkedCloneSrcReplicaName)
					if srcRepErr != nil {
						log.WithField("replica", r.Name).WithError(srcRepErr).Warnf("Failed to get source replica %v for linked-clone salvage check", r.Spec.LinkedCloneSrcReplicaName)
						continue
					}
					if !isHealthyAndActiveReplica(srcReplica, false) {
						log.WithField("replica", r.Name).Debugf("Skipping salvage: source replica %v is not healthy yet", r.Spec.LinkedCloneSrcReplicaName)
						continue
					}
				}
				if isDownOrDeleted, err := c.ds.IsNodeDownOrDeleted(r.Spec.NodeID); err != nil {
					log.WithField("replica", r.Name).WithError(err).Warnf("Failed to check if node %v is still running for failed replica", r.Spec.NodeID)
					continue
				} else if isDownOrDeleted {
					continue
				}
				node, err := c.ds.GetNodeRO(r.Spec.NodeID)
				if err != nil {
					log.WithField("replica", r.Name).WithError(err).Warnf("Failed to get node %v for failed replica", r.Spec.NodeID)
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
					continue
				}
				failedAt, err := util.ParseTime(r.Spec.FailedAt)
				if err != nil {
					log.WithField("replica", r.Name).WithError(err).Warn("Failed to parse FailedAt timestamp for replica")
					continue
				}
				if failedAt.After(lastFailedAt) {
					lastFailedAt = failedAt
				}
				// all failedUsableReplica contains data
				failedUsableReplicas[r.Name] = r
			}
			if !dataExists {
				log.Warn("Failed to auto salvage volume: no data exists")
			} else {
				log.Infof("Bringing up %v replicas for auto-salvage", len(failedUsableReplicas))

				// This salvage is for revision counter enabled case
				salvaged := false
				// Bring up the replicas for auto-salvage
				for _, r := range failedUsableReplicas {
					if util.TimestampWithinLimit(lastFailedAt, r.Spec.FailedAt, AutoSalvageTimeLimit) {
						setReplicaFailedAt(r, "")
						log.WithField("replica", r.Name).Warn("Automatically salvaging volume replica")
						msg := fmt.Sprintf("Replica %v of volume %v will be automatically salvaged", r.Name, v.Name)
						c.eventRecorder.Event(v, corev1.EventTypeWarning, constant.EventReasonAutoSalvaged, msg)
						salvaged = true
					}
				}
				if salvaged {
					// remount the reattached volume later if possible
					now := c.nowHandler()
					v.Status.LastAutoSalvagedAt = now
					v.Status.RemountRequestedAt = now
					msg := fmt.Sprintf("Volume %v requested remount at %v after automatically salvaging replicas", v.Name, v.Status.RemountRequestedAt)
					c.eventRecorder.Event(v, corev1.EventTypeNormal, constant.EventReasonRemount, msg)
					v.Status.Robustness = longhorn.VolumeRobustnessUnknown
					return nil
				}
			}
		}
	} else { // !isAutoSalvageNeeded
		if v.Status.Robustness == longhorn.VolumeRobustnessFaulted && v.Status.State == longhorn.VolumeStateDetached {
			v.Status.Robustness = longhorn.VolumeRobustnessUnknown
			// The volume was faulty and there are usable replicas.
			// Therefore, we set RemountRequestedAt so that KubernetesPodController restarts the workload pod
			v.Status.RemountRequestedAt = c.nowHandler()
			msg := fmt.Sprintf("Volume %v requested remount at %v", v.Name, v.Status.RemountRequestedAt)
			c.eventRecorder.Event(v, corev1.EventTypeNormal, constant.EventReasonRemount, msg)
			return nil
		}

		if e.Status.CurrentState == longhorn.InstanceStateError {
			if v.Status.CurrentNodeID != "" || (v.Spec.NodeID != "" && v.Status.CurrentNodeID == "" && v.Status.State != longhorn.VolumeStateAttached) {
				log.Warn("Engine of volume dead unexpectedly, setting v.Status.Robustness to faulted")
				msg := fmt.Sprintf("Engine of volume %v dead unexpectedly, setting v.Status.Robustness to faulted", v.Name)
				c.eventRecorder.Event(v, corev1.EventTypeWarning, constant.EventReasonDetachedUnexpectedly, msg)
				e.Spec.LogRequested = true
				for _, r := range rs {
					if r.Status.CurrentState == longhorn.InstanceStateRunning {
						r.Spec.LogRequested = true
						rs[r.Name] = r
					}
				}
				v.Status.Robustness = longhorn.VolumeRobustnessFaulted
				// If the volume is faulted, we don't need to have RWX fast failover.
				// If shareManager is delinquent, clear both delinquent and stale state.
				// If we don't do that volume will stuck in auto-savage loop.
				// See https://github.com/longhorn/longhorn/issues/9089
				if err := c.handleDelinquentAndStaleStateForFaultedRWXVolume(v); err != nil {
					return err
				}
				// When the engine crashed unexpectedly, the LUKS device might still be mounted and the underlayer device is gone if the volume is encrypted.
				// This can cause the subsequent attach to fail because the LUKS device is stale in use and ISCSI target can not be logged out.
				// We can not lazy unmount the LUKS device at the CSI plugin level before sending an attaching volume request
				// to the Longhorn server in ControllerPublishVolume because the CSI request might be received
				// by a CSI plugin pod on the node (maybe node A) where the LUKS device is not present (maybe node B).
				// After an unexpected engine crash, a stale LUKS device mount may still be present.
				// Lazy unmount it here to clear stale mount state before re-attaching the volume.
				if v.Spec.Encrypted {
					log.Infof("Volume is encrypted, lazy unmounting crypto device for volume %v if it is still mounted", v.Name)
					cryptoDevice := crypto.VolumeMapper(v.Name, string(v.Spec.DataEngine))
					if err := util.LazyUnmount(cryptoDevice); err != nil {
						return errors.Wrapf(err, "failed to lazy unmount crypto device %v for volume %v", cryptoDevice, v.Name)
					}
					if types.IsDataEngineV2(longhorn.DataEngineType(v.Spec.DataEngine)) {
						// For v2 data engine, the dm-encrypted device will block the removing of the linear dm device that Longhorn creates for the volume on SPDK engine side.
						// so we remove the encrypted dm device directly here to clear the stale state.
						// And linear dm device will be removed on SPDK engine side when restarting the initiator.
						if err := util.RemoveDMDevice(cryptoDevice); err != nil {
							return errors.Wrapf(err, "failed to remove dm-crypt device %v for volume %v", cryptoDevice, v.Name)
						}
					}
				}
			}
		}

		// For v2 data engine, the EngineFrontend (NVMe-TCP initiator + block device)
		// is a separate instance from the Engine (SPDK RAID target). The EF can enter
		// Error independently when the block device disappears (e.g., during a replica
		// instance manager restart), even while the engine and replicas remain running.
		// The control plane treats this the same as a v1 engine error: mark the volume
		// as faulted so the detach/reattach/remount cycle restores access.
		if types.IsDataEngineV2(v.Spec.DataEngine) {
			ef, err := pickCurrentEngineFrontend(v, efs)
			if err == nil && ef != nil && ef.Status.CurrentState == longhorn.InstanceStateError {
				if v.Status.CurrentNodeID != "" || (v.Spec.NodeID != "" && v.Status.CurrentNodeID == "" && v.Status.State != longhorn.VolumeStateAttached) {
					log.Warn("EngineFrontend of volume dead unexpectedly, setting v.Status.Robustness to faulted")
					msg := fmt.Sprintf("EngineFrontend of volume %v dead unexpectedly, setting v.Status.Robustness to faulted", v.Name)
					c.eventRecorder.Event(v, corev1.EventTypeWarning, constant.EventReasonDetachedUnexpectedly, msg)
					e.Spec.LogRequested = true
					for _, r := range rs {
						if r.Status.CurrentState == longhorn.InstanceStateRunning {
							r.Spec.LogRequested = true
							rs[r.Name] = r
						}
					}
					v.Status.Robustness = longhorn.VolumeRobustnessFaulted
					if err := c.handleDelinquentAndStaleStateForFaultedRWXVolume(v); err != nil {
						return err
					}
				}
			}
		}
	}

	// check volume mount status
	c.requestRemountIfFileSystemReadOnly(v, e)

	if err := c.reconcileAttachDetachStateMachine(v, e, rs, efs, isNewVolume, log); err != nil {
		return err
	}

	if v.Status.CurrentNodeID != "" &&
		v.Status.State == longhorn.VolumeStateAttached &&
		e.Status.CurrentState == longhorn.InstanceStateRunning {
		if e.Spec.RequestedBackupRestore != "" {
			// The engine monitor keeps retrying after an engine-level restore
			// error. Show the error here so the retry loop stays visible on the
			// volume after the events and manager logs have rotated away.
			restoreMessage := ""
			if e.Status.EngineRestoreError != "" {
				restoreMessage = fmt.Sprintf("Restore is being retried after an engine-level error: %s", e.Status.EngineRestoreError)
			}
			v.Status.Conditions = types.SetCondition(v.Status.Conditions,
				longhorn.VolumeConditionTypeRestore, longhorn.ConditionStatusTrue, longhorn.VolumeConditionReasonRestoreInProgress, restoreMessage)
		}

		// TODO: reconcileVolumeSize
		// The engine expansion is complete
		expansionComplete := v.Status.ExpansionRequired && v.Spec.Size == e.Status.CurrentSize
		if types.IsDataEngineV2(v.Spec.DataEngine) {
			// For V2, also require no active expansion.
			// Do NOT require LastExpansionError == "": partial replica
			// failures set stale errors even though the RAID already
			// operates at the new size, causing a deadlock where
			// expansion can never complete.
			expansionComplete = expansionComplete &&
				!e.Status.IsExpanding
			// Also require the EngineFrontend to confirm the new size, so
			// we do not clear ExpansionRequired before the frontend device
			// is actually serving the new size. EF.Status.CurrentSize is 0
			// while the frontend is not yet running.
			if expansionComplete {
				served, err := isEngineFrontendServingVolumeSize(v, efs)
				if err != nil {
					return err
				}
				expansionComplete = served
			}
		}
		if expansionComplete {
			v.Status.ExpansionRequired = false
			v.Status.FrontendDisabled = false
		}
	}

	return c.checkAndFinishVolumeRestore(v, e, rs)
}

func (c *VolumeController) handleDelinquentAndStaleStateForFaultedRWXVolume(v *longhorn.Volume) error {
	if !isRegularRWXVolume(v) {
		return nil
	}
	return c.ds.ClearDelinquentAndStaleStateIfVolumeIsDelinquent(v.Name, "")
}

func (c *VolumeController) requestRemountIfFileSystemReadOnly(v *longhorn.Volume, e *longhorn.Engine) {
	log := getLoggerForVolume(c.logger, v)
	if v.Status.State == longhorn.VolumeStateAttached && e.Status.CurrentState == longhorn.InstanceStateRunning {
		fileSystemReadOnlyCondition := types.GetCondition(e.Status.Conditions, imtypes.EngineConditionFilesystemReadOnly)

		isPVMountOptionReadOnly, err := c.ds.IsPVMountOptionReadOnly(v)
		if err != nil {
			log.WithError(err).Warn("Failed to check if volume's PV mount option is read only")
			return
		}

		if fileSystemReadOnlyCondition.Status == longhorn.ConditionStatusTrue && !isPVMountOptionReadOnly {
			log.Infof("Auto remount volume to read write at due to engine detected read-only filesystem")
			engineCliClient, err := engineapi.GetEngineBinaryClient(c.ds, v.Name, c.controllerID)
			if err != nil {
				log.WithError(err).Warnf("Failed to get engineCliClient when remounting read only volume")
				return
			}

			engineClientProxy, err := engineapi.GetCompatibleClient(e, engineCliClient, c.ds, c.logger, c.proxyConnCounter)
			if err != nil {
				log.WithError(err).Warnf("Failed to get engineClientProxy when remounting read only volume")
				return
			}
			defer engineClientProxy.Close()

			if err := engineClientProxy.RemountReadOnlyVolume(e); err != nil {
				log.WithError(err).Warnf("Failed to remount read only volume")
				return
			}

		}
	}
}

func (c *VolumeController) reconcileAttachDetachStateMachine(v *longhorn.Volume, e *longhorn.Engine, rs map[string]*longhorn.Replica, efs map[string]*longhorn.EngineFrontend, isNewVolume bool, log *logrus.Entry) error {
	// Here is the AD state machine graph
	// https://github.com/longhorn/longhorn/blob/master/enhancements/assets/images/longhorn-volumeattachment/volume-controller-ad-logic.png

	if isNewVolume || v.Status.State == "" {
		v.Status.State = longhorn.VolumeStateCreating
		return nil
	}

	if v.Spec.NodeID == "" {
		if v.Status.CurrentNodeID == "" {
			switch v.Status.State {
			case longhorn.VolumeStateAttached, longhorn.VolumeStateAttaching, longhorn.VolumeStateCreating:
				c.closeVolumeDependentResources(v, e, rs, efs)
				v.Status.State = longhorn.VolumeStateDetaching
			case longhorn.VolumeStateDetaching:
				c.closeVolumeDependentResources(v, e, rs, efs)
				if c.verifyVolumeDependentResourcesClosed(v, e, rs, efs) {
					v.Status.State = longhorn.VolumeStateDetached
					c.eventRecorder.Eventf(v, corev1.EventTypeNormal, constant.EventReasonDetached, "volume %v has been detached", v.Name)
				}
			case longhorn.VolumeStateDetached:
				// This is a stable state.
				// We attempt to close the resources anyway to make sure that they are closed
				c.closeVolumeDependentResources(v, e, rs, efs)
			}
			return nil
		}
		if v.Status.CurrentNodeID != "" {
			switch v.Status.State {
			case longhorn.VolumeStateAttaching, longhorn.VolumeStateAttached, longhorn.VolumeStateDetached:
				c.closeVolumeDependentResources(v, e, rs, efs)
				v.Status.State = longhorn.VolumeStateDetaching
			case longhorn.VolumeStateDetaching:
				c.closeVolumeDependentResources(v, e, rs, efs)
				if c.verifyVolumeDependentResourcesClosed(v, e, rs, efs) {
					v.Status.CurrentNodeID = ""
					if types.IsDataEngineV2(v.Spec.DataEngine) {
						v.Status.CurrentEngineNodeID = ""
					}
					v.Status.State = longhorn.VolumeStateDetached
					c.eventRecorder.Eventf(v, corev1.EventTypeNormal, constant.EventReasonDetached, "volume %v has been detached", v.Name)
				}
			}
			return nil
		}
	}

	if v.Spec.NodeID != "" {
		if v.Status.CurrentNodeID == "" {
			switch v.Status.State {
			case longhorn.VolumeStateAttached:
				c.closeVolumeDependentResources(v, e, rs, efs)
				v.Status.State = longhorn.VolumeStateDetaching
			case longhorn.VolumeStateDetaching:
				c.closeVolumeDependentResources(v, e, rs, efs)
				if c.verifyVolumeDependentResourcesClosed(v, e, rs, efs) {
					v.Status.State = longhorn.VolumeStateDetached
					c.eventRecorder.Eventf(v, corev1.EventTypeNormal, constant.EventReasonDetached, "volume %v has been detached", v.Name)
				}
			case longhorn.VolumeStateDetached:
				if err := c.openVolumeDependentResources(v, e, rs, efs, log); err != nil {
					return err
				}
				v.Status.State = longhorn.VolumeStateAttaching
			case longhorn.VolumeStateAttaching:
				if err := c.openVolumeDependentResources(v, e, rs, efs, log); err != nil {
					return err
				}
				if c.areVolumeDependentResourcesOpened(v, e, rs, efs) {
					v.Status.CurrentNodeID = v.Spec.NodeID
					v.Status.State = longhorn.VolumeStateAttached
					c.eventRecorder.Eventf(v, corev1.EventTypeNormal, constant.EventReasonAttached, "volume %v has been attached to %v", v.Name, v.Status.CurrentNodeID)
				}
			}
			return nil
		}

		if v.Status.CurrentNodeID != "" {
			if v.Spec.NodeID == v.Status.CurrentNodeID {
				switch v.Status.State {
				case longhorn.VolumeStateAttaching, longhorn.VolumeStateDetached:
					c.closeVolumeDependentResources(v, e, rs, efs)
					v.Status.State = longhorn.VolumeStateDetaching
				case longhorn.VolumeStateDetaching:
					c.closeVolumeDependentResources(v, e, rs, efs)
					if c.verifyVolumeDependentResourcesClosed(v, e, rs, efs) {
						v.Status.CurrentNodeID = ""
						if types.IsDataEngineV2(v.Spec.DataEngine) {
							v.Status.CurrentEngineNodeID = ""
						}
						v.Status.State = longhorn.VolumeStateDetached
						c.eventRecorder.Eventf(v, corev1.EventTypeNormal, constant.EventReasonDetached, "volume %v has been detached", v.Name)
					}
				case longhorn.VolumeStateAttached:
					// Local engine I/O does not pass through the IM, so an IM restart
					// must not detach the volume. The replica is temporarily unknown
					// while the IM is unavailable and recovers after the new IM starts.
					if types.IsDataEngineLocal(v.Spec.DataEngine) {
						for _, r := range rs {
							if r.Spec.DesireState == longhorn.InstanceStateRunning && r.Spec.FailedAt == "" && r.Status.CurrentState == longhorn.InstanceStateUnknown {
								return nil
							}
						}
					}

					// Try to openVolumeDependentResources so that we start the newly added replicas if they exist
					if err := c.openVolumeDependentResources(v, e, rs, efs, log); err != nil {
						return err
					}
					if !c.areVolumeDependentResourcesOpened(v, e, rs, efs) {
						log.Warnf("Volume is attached but dependent resources are not opened")
					}
				}
				return nil
			}
			if v.Spec.NodeID != v.Status.CurrentNodeID {
				switch v.Status.State {
				case longhorn.VolumeStateDetached, longhorn.VolumeStateAttaching:
					c.closeVolumeDependentResources(v, e, rs, efs)
					v.Status.State = longhorn.VolumeStateDetaching
				case longhorn.VolumeStateDetaching:
					c.closeVolumeDependentResources(v, e, rs, efs)
					if c.verifyVolumeDependentResourcesClosed(v, e, rs, efs) {
						v.Status.CurrentNodeID = ""
						if types.IsDataEngineV2(v.Spec.DataEngine) {
							v.Status.CurrentEngineNodeID = ""
						}
						v.Status.State = longhorn.VolumeStateDetached
						c.eventRecorder.Eventf(v, corev1.EventTypeNormal, constant.EventReasonDetached, "volume %v has been detached", v.Name)
					}
				case longhorn.VolumeStateAttached:
					if util.IsMigratableVolume(v) && v.Status.CurrentMigrationNodeID != "" {
						if err := c.openVolumeDependentResources(v, e, rs, efs, log); err != nil {
							return err
						}
						if !c.areVolumeDependentResourcesOpened(v, e, rs, efs) {
							log.Warnf("Volume is attached but dependent resources are not opened")
						}
					} else if isSharedBlockPrimaryHandoverPending(v) {
						// processSharedBlockPrimaryHandover completes it without
						// touching the engine.
						log.Debugf("Waiting for the shared block volume to be handed over to node %v", v.Spec.NodeID)
					} else {
						c.closeVolumeDependentResources(v, e, rs, efs)
						v.Status.State = longhorn.VolumeStateDetaching
					}
				}
				return nil
			}
		}
	}

	return nil
}

func (c *VolumeController) reconcileVolumeCreation(v *longhorn.Volume, e *longhorn.Engine, es map[string]*longhorn.Engine, rs map[string]*longhorn.Replica, efs map[string]*longhorn.EngineFrontend) (bool, *longhorn.Engine, error) {
	// first time engine creation etc

	var isNewVolume bool
	var err error

	if len(es) == 0 {
		// first time creation
		e, err = c.createEngine(v, "")
		if err != nil {
			return false, e, err
		}
		isNewVolume = true
		es[e.Name] = e
	}

	// For v2 data engine, create EngineFrontend CR if not exists
	if types.IsDataEngineV2(v.Spec.DataEngine) && len(efs) == 0 {
		ef, err := c.createEngineFrontend(v, e, "", e.Name, v.Status.CurrentNodeID)
		if err != nil {
			return false, e, err
		}
		efs[ef.Name] = ef
	}

	if isECVolume(v) {
		// For EC volumes, the ShardGroup CR (and its child Shard CRs) replace the
		// Replica CRs of a RAID1 volume. The ShardGroup controller drives shard
		// placement, instance provisioning, and ShardGroup-process lifecycle.
		if err := c.reconcileShardGroup(v); err != nil {
			return false, e, err
		}
	} else if len(rs) == 0 {
		// first time creation
		if err = c.replenishReplicas(v, e, rs, ""); err != nil {
			return false, e, err
		}
	}

	return isNewVolume, e, nil
}

// isECVolume returns true when the Volume has DataLayout.Type=sharded.
// EC volumes bypass replica-related reconcile paths and use ShardGroup/Shard
// CRs instead.
func isECVolume(v *longhorn.Volume) bool {
	return v.Spec.DataLayout.Type == longhorn.VolumeDataLayoutTypeSharded
}

// handleECAutoSalvage handles an EC volume whose ShardGroup is offline: it clears any
// RWX delinquent/stale state so a faulted RWX volume does not get stuck waiting on the
// share manager. Volume.Status.Robustness and the offline->recovered remount are owned
// by reconcileECVolumeRobustness, which runs earlier in the same reconcile pass.
func (c *VolumeController) handleECAutoSalvage(v *longhorn.Volume) error {
	sg, err := c.ds.GetShardGroupRO(v.Name)
	if err != nil {
		if datastore.ErrorIsNotFound(err) {
			// ShardGroup not yet created - nothing to handle.
			return nil
		}
		return err
	}

	if sg.Status.State != longhorn.ShardGroupStateOffline {
		return nil
	}

	return c.handleDelinquentAndStaleStateForFaultedRWXVolume(v)
}

// reconcileECVolumeRobustness sets Volume.Status.Robustness from the ShardGroup
// CR's overall State. It is the EC version of what ReconcileEngineReplicaState
// does for RAID1, which sets robustness from the per-replica states.
//
// Mapping:
//
//	ShardGroup.Status.State    -> Volume.Status.Robustness
//	healthy                       Healthy
//	degraded                      Degraded   (1..m slots failed, still serving)
//	rebuilding                    Degraded   (slot REPLACING, fault tolerance reduced)
//	growing                       Healthy    (expansion in progress; no health impact)
//	offline                       Faulted    (>m slots failed, I/O rejected)
//	"" (uninitialised)            Unknown
//
// It also requests the offline->recovered remount here rather than in
// handleECAutoSalvage: this runs first in the reconcile pass and overwrites Robustness,
// so the prior Faulted value is only observable at this point.
func (c *VolumeController) reconcileECVolumeRobustness(v *longhorn.Volume) error {
	sg, err := c.ds.GetShardGroupRO(v.Name)
	if err != nil {
		if datastore.ErrorIsNotFound(err) {
			// ShardGroup not yet created (very early in volume lifecycle).
			v.Status.Robustness = longhorn.VolumeRobustnessUnknown
			return nil
		}
		return err
	}

	previousRobustness := v.Status.Robustness
	switch sg.Status.State {
	case longhorn.ShardGroupStateHealthy, longhorn.ShardGroupStateGrowing:
		v.Status.Robustness = longhorn.VolumeRobustnessHealthy
	case longhorn.ShardGroupStateDegraded, longhorn.ShardGroupStateRebuilding:
		v.Status.Robustness = longhorn.VolumeRobustnessDegraded
	case longhorn.ShardGroupStateOffline:
		v.Status.Robustness = longhorn.VolumeRobustnessFaulted
	default:
		v.Status.Robustness = longhorn.VolumeRobustnessUnknown
	}

	// The ShardGroup just left offline. If the volume faulted during that offline
	// window and has since detached, request a remount so KubernetesPodController
	// restarts the workload pod and it re-attaches to the recovered volume.
	if previousRobustness == longhorn.VolumeRobustnessFaulted &&
		v.Status.Robustness != longhorn.VolumeRobustnessFaulted &&
		v.Status.State == longhorn.VolumeStateDetached {
		v.Status.RemountRequestedAt = c.nowHandler()
		c.eventRecorder.Eventf(v, corev1.EventTypeNormal, constant.EventReasonRemount,
			"Volume %v requested remount at %v after its EC ShardGroup recovered", v.Name, v.Status.RemountRequestedAt)
	}
	return nil
}

// reconcileShardGroup ensures a ShardGroup CR exists for the volume and that
// Spec.NodeID tracks Volume.Spec.NodeID. The ShardGroup process must be
// provisioned BEFORE the engine can start (the engine consumes the ShardGroup
// endpoint as its single upstream), so we cannot wait for Engine.Spec.NodeID -
// that field is only set after the engine is being started, which is after
// openVolumeDependentResources has gated on ShardGroup.Status.ProcessState.
// Volume.Spec.NodeID is set earlier in the attach flow (by VolumeAttachment
// processing), giving the ShardGroup process time to come up before the
// engine reads its endpoint.
//
// Spec.NodeID is set on first attach and NOT cleared on detach - the
// ShardGroup process keeps running across detach to preserve the lvstore +
// head lvol on the encoded shard blocks for fast re-attach. It only changes
// on engine-node failover (when v.Spec.NodeID changes to a new node).
//
// The Volume controller is the sole writer of Spec.NodeID; the ShardGroup
// controller reads it but never modifies it.
func (c *VolumeController) reconcileShardGroup(v *longhorn.Volume) error {
	sg, err := c.ds.GetShardGroupRO(v.Name)
	if err != nil && !datastore.ErrorIsNotFound(err) {
		return err
	}

	if sg == nil {
		sg = &longhorn.ShardGroup{
			ObjectMeta: metav1.ObjectMeta{
				Name: v.Name,
				Labels: map[string]string{
					types.LonghornLabelVolume: v.Name,
				},
				OwnerReferences: datastore.GetOwnerReferencesForVolume(v),
			},
			Spec: longhorn.ShardGroupSpec{
				VolumeName:   v.Name,
				DataChunks:   v.Spec.DataLayout.DataChunks,
				ParityChunks: v.Spec.DataLayout.ParityChunks,
				StripSizeKB:  v.Spec.DataLayout.StripSizeKB,
				NodeID:       v.Spec.NodeID,
				// CreationSize is left zero here; the ShardGroup controller sets
				// it when the lvstore is first created, since a detached volume
				// can grow between CR creation and first attach.
			},
		}
		if _, err := c.ds.CreateShardGroup(sg); err != nil && !apierrors.IsAlreadyExists(err) {
			return errors.Wrapf(err, "failed to create ShardGroup for volume %v", v.Name)
		}
		return nil
	}

	if sg.Spec.NodeID != v.Spec.NodeID && v.Spec.NodeID != "" {
		fresh := sg.DeepCopy()
		fresh.Spec.NodeID = v.Spec.NodeID
		if _, err := c.ds.UpdateShardGroup(fresh); err != nil {
			return errors.Wrapf(err, "failed to update ShardGroup.Spec.NodeID for volume %v", v.Name)
		}
	}
	return nil
}

func (c *VolumeController) reconcileLogRequest(e *longhorn.Engine, rs map[string]*longhorn.Replica) {
	needReplicaLogs := false
	for _, r := range rs {
		if r.Spec.LogRequested && r.Status.LogFetched {
			r.Spec.LogRequested = false
		}
		needReplicaLogs = needReplicaLogs || r.Spec.LogRequested
		rs[r.Name] = r
	}
	if e.Spec.LogRequested && e.Status.LogFetched && !needReplicaLogs {
		e.Spec.LogRequested = false
	}
}

// reconcileECScheduledCondition sets the Scheduled condition from shard placement:
// the volume is Scheduled only once all k+m shards exist and each has a node.
// Shards are placed asynchronously by the ShardGroup controller, so an incomplete
// volume is Scheduled=False and requeued.
func (c *VolumeController) reconcileECScheduledCondition(v *longhorn.Volume, log *logrus.Entry) error {
	shards, err := c.ds.ListShardsByShardGroup(v.Name)
	if err != nil {
		return err
	}

	totalSlots := v.Spec.DataLayout.DataChunks + v.Spec.DataLayout.ParityChunks
	placedShards := 0
	for _, shard := range shards {
		if shard.Spec.NodeID != "" {
			placedShards++
		}
	}

	failureMessage := ""
	if placedShards < totalSlots {
		failureMessage = "not all EC shards are scheduled to a node yet"
		log.Debugf("EC volume has %v/%v shards placed; marking Scheduled=False", placedShards, totalSlots)
		v.Status.Conditions = types.SetCondition(v.Status.Conditions,
			longhorn.VolumeConditionTypeScheduled, longhorn.ConditionStatusFalse,
			longhorn.VolumeConditionReasonShardSchedulingFailure, failureMessage)
		c.enqueueVolumeAfter(v, 30*time.Second)
	} else {
		v.Status.Conditions = types.SetCondition(v.Status.Conditions,
			longhorn.VolumeConditionTypeScheduled, longhorn.ConditionStatusTrue, "", "")
	}

	// Mirror the RAID1 path: reflect the scheduling result onto the PV annotation
	// (empty clears it), so kubectl describe pv shows the same signal for EC volumes.
	if err := c.ds.UpdatePVAnnotation(v, types.PVAnnotationLonghornVolumeSchedulingError, failureMessage); err != nil {
		log.WithError(err).Warnf("Failed to update PV annotation for volume %v", v.Name)
	}

	return nil
}

func (c *VolumeController) reconcileVolumeCondition(v *longhorn.Volume, e *longhorn.Engine,
	rs map[string]*longhorn.Replica, log *logrus.Entry) error {
	// EC volumes have no Replica CRs, so replica scheduling does not apply. Derive
	// Scheduled from shard placement instead, then fall through to snapshot conditions.
	if isECVolume(v) {
		if err := c.reconcileECScheduledCondition(v, log); err != nil {
			return err
		}
		return c.reconcileTooManySnapshotsCondition(v, e, log)
	}

	if err := c.reconcileTooManySnapshotsCondition(v, e, log); err != nil {
		return err
	}

	scheduled := true
	aggregatedScheduledErrs := multierr.NewMultiError()
	for _, r := range rs {
		// check whether the replica need to be scheduled
		if r.Spec.NodeID != "" {
			continue
		}
		if types.IsVolumeAntiAffinityPending(v) {
			// The terms are inherited from the pod once the PV is bound.
			// Placing the replica before that would ignore them.
			aggregatedScheduledErrs.Append(longhorn.ErrorReplicaScheduleVolumeAntiAffinityPending,
				fmt.Errorf("volume %v waits for its volume anti-affinity terms", v.Name))
			v.Status.Conditions = types.SetCondition(v.Status.Conditions,
				longhorn.VolumeConditionTypeScheduled, longhorn.ConditionStatusFalse,
				longhorn.VolumeConditionReasonWaitingForVolumeAntiAffinityFromPod, "")
			scheduled = false
			continue
		}
		switch v.Spec.DataLocality {
		case longhorn.DataLocalityStrictLocal:
			if v.Spec.NodeID == "" {
				continue
			}
			r.Spec.HardNodeAffinity = v.Spec.NodeID
		case longhorn.DataLocalityBestEffort:
			// For best-effort locality, wait until the volume is attached to a node before scheduling the replica.
			if v.Spec.NodeID == "" {
				continue
			}
		}

		scheduledReplica, scheduleErrs := c.scheduler.ScheduleReplica(r, rs, v)
		if scheduleErrs != nil {
			aggregatedScheduledErrs.AppendMultiError(scheduleErrs)
		}

		if scheduledReplica == nil {
			if r.Spec.HardNodeAffinity == "" {
				log.WithField("replica", r.Name).Debug("Failed to schedule replica")
				v.Status.Conditions = types.SetCondition(v.Status.Conditions,
					longhorn.VolumeConditionTypeScheduled, longhorn.ConditionStatusFalse,
					longhorn.VolumeConditionReasonReplicaSchedulingFailure, "")
			} else {
				log.WithField("replica", r.Name).Debugf("Failed to schedule replica of volume with HardNodeAffinity = %v", r.Spec.HardNodeAffinity)
				v.Status.Conditions = types.SetCondition(v.Status.Conditions,
					longhorn.VolumeConditionTypeScheduled, longhorn.ConditionStatusFalse,
					longhorn.VolumeConditionReasonLocalReplicaSchedulingFailure, "")
			}
			scheduled = false
			// requeue the volume to retry to schedule the replica after 30s
			c.enqueueVolumeAfter(v, 30*time.Second)
		} else {
			rs[r.Name] = scheduledReplica
		}
	}

	failureMessage := ""

	if len(rs) != v.Spec.NumberOfReplicas {
		scheduled = false
	}

	replenishCount, _ := c.getReplenishReplicasCount(v, rs, e)
	if scheduled && replenishCount == 0 {
		v.Status.Conditions = types.SetCondition(v.Status.Conditions,
			longhorn.VolumeConditionTypeScheduled, longhorn.ConditionStatusTrue, "", "")
	} else if v.Status.CurrentNodeID == "" {
		allowCreateDegraded, err := c.ds.GetSettingAsBool(types.SettingNameAllowVolumeCreationWithDegradedAvailability)
		if err != nil {
			return err
		}
		if allowCreateDegraded {
			atLeastOneReplicaAvailable := false
			for _, r := range rs {
				if r.Spec.NodeID != "" && r.Spec.FailedAt == "" {
					atLeastOneReplicaAvailable = true
					break
				}
			}
			if atLeastOneReplicaAvailable {
				v.Status.Conditions = types.SetCondition(v.Status.Conditions,
					longhorn.VolumeConditionTypeScheduled, longhorn.ConditionStatusTrue, "",
					"Reset schedulable due to allow volume creation with degraded availability")
				scheduled = true
			}
		}
	}
	if !scheduled {
		if len(aggregatedScheduledErrs) == 0 {
			aggregatedScheduledErrs.Append(longhorn.ErrorReplicaScheduleSchedulingFailed,
				fmt.Errorf("failed to schedule volume %v, no replica scheduled", v.Name))
		}

		c.logger.WithFields(logrus.Fields{"volume": v.Name}).Debugf("Failed to schedule replica for volume %v: %v", v.Name, aggregatedScheduledErrs.Error())

		// Consolidate all the precheck errors and set the volume condition
		// We don't set the reasons to condition, because we want to avoid
		// spamming the condition with too lengthy messages.
		failureMessage = aggregatedScheduledErrs.JoinReasons()
		scheduledCondition := types.GetCondition(v.Status.Conditions, longhorn.VolumeConditionTypeScheduled)
		if scheduledCondition.Status == longhorn.ConditionStatusFalse {
			if scheduledCondition.Reason == longhorn.VolumeConditionReasonReplicaSchedulingFailure &&
				scheduledCondition.Message != "" {
				failureMessage = scheduledCondition.Message
			}
			v.Status.Conditions = types.SetCondition(v.Status.Conditions,
				longhorn.VolumeConditionTypeScheduled, longhorn.ConditionStatusFalse,
				scheduledCondition.Reason, failureMessage)
		}
	}

	if err := c.ds.UpdatePVAnnotation(v, types.PVAnnotationLonghornVolumeSchedulingError, failureMessage); err != nil {
		log.WithError(err).Warnf("Failed to update PV annotation for volume %v", v.Name)
	}

	return nil
}

// reconcileTooManySnapshotsCondition evaluates the snapshot count/size thresholds
// and sets the TooManySnapshots volume condition accordingly. It is shared by the
// normal reconcileVolumeCondition path and the EC early-return path, which skips
// the replica-scheduling logic but still needs the snapshot condition.
func (c *VolumeController) reconcileTooManySnapshotsCondition(v *longhorn.Volume, e *longhorn.Engine, log *logrus.Entry) error {
	numSnapshots := len(e.Status.Snapshots) - 1

	snapshotCountThreshold := c.getSnapshotCountThreshold(v, log)
	countExceededThreshold := numSnapshots >= snapshotCountThreshold

	var snapshotTotalSize int64
	if v.Spec.SnapshotMaxSize != 0 {
		var err error
		snapshotTotalSize, err = c.getSnapshotTotalSize(e, log)
		if err != nil {
			return err
		}
	}

	sizeExceededThreshold := v.Spec.SnapshotMaxSize != 0 && snapshotTotalSize >= v.Spec.SnapshotMaxSize

	if countExceededThreshold || sizeExceededThreshold {
		warningMessages := []string{}
		if countExceededThreshold {
			warningMessages = append(warningMessages, fmt.Sprintf("Snapshots count is %v at or over the warning threshold %v", numSnapshots, snapshotCountThreshold))
		}
		if sizeExceededThreshold {
			warningMessages = append(warningMessages, fmt.Sprintf("Snapshots total size is %v at or over the warning threshold %v", snapshotTotalSize, v.Spec.SnapshotMaxSize))
		}
		v.Status.Conditions = types.SetCondition(v.Status.Conditions,
			longhorn.VolumeConditionTypeTooManySnapshots, longhorn.ConditionStatusTrue,
			longhorn.VolumeConditionReasonTooManySnapshots,
			strings.Join(warningMessages, "; "))
	} else {
		v.Status.Conditions = types.SetCondition(v.Status.Conditions,
			longhorn.VolumeConditionTypeTooManySnapshots, longhorn.ConditionStatusFalse,
			"", "")
	}

	return nil
}

func (c *VolumeController) getSnapshotCountThreshold(v *longhorn.Volume, log *logrus.Entry) int {
	threshold, err := c.ds.GetSettingAsInt(types.SettingNameSnapshotCountWarningThreshold)
	if err != nil {
		log.WithError(err).Warnf("Failed to get %v setting, falling back to v.Spec.SnapshotMaxCount %v",
			types.SettingNameSnapshotCountWarningThreshold, v.Spec.SnapshotMaxCount)
		return v.Spec.SnapshotMaxCount
	}
	return min(int(threshold), v.Spec.SnapshotMaxCount)
}

func (c *VolumeController) getSnapshotTotalSize(e *longhorn.Engine, log *logrus.Entry) (int64, error) {
	snapshotTotalSize := int64(0)
	for _, snapshotInfo := range e.Status.Snapshots {
		if snapshotInfo == nil || snapshotInfo.Removed || snapshotInfo.Name == "volume-head" {
			continue
		}
		snapshotSize, err := strconv.ParseInt(snapshotInfo.Size, 10, 64)
		if err != nil {
			log.WithField("snapshot", snapshotInfo.Name).WithError(err).Errorf("Failed to parse snapshot size, raw value: %v", snapshotInfo.Size)
			return 0, fmt.Errorf("failed to parse snapshot %v size %v: %w", snapshotInfo.Name, snapshotInfo.Size, err)
		}
		snapshotTotalSize += snapshotSize
	}
	return snapshotTotalSize, nil
}

func isVolumeOfflineUpgrade(v *longhorn.Volume) bool {
	return v.Status.State == longhorn.VolumeStateDetached && isV1VolumeUpgrading(v)
}

func isReplicaNeverStarted(r *longhorn.Replica) bool {
	return (r.Status.Starting || r.Spec.DesireState == longhorn.InstanceStateRunning) &&
		!r.Status.Started &&
		r.Status.CurrentState == longhorn.InstanceStateStopped &&
		r.Spec.HealthyAt == "" &&
		r.Spec.LastHealthyAt == ""
}

func (c *VolumeController) openVolumeDependentResources(v *longhorn.Volume, e *longhorn.Engine, rs map[string]*longhorn.Replica, efs map[string]*longhorn.EngineFrontend, log *logrus.Entry) error {
	if isVolumeOfflineUpgrade(v) {
		log.Info("Waiting for offline volume upgrade to finish")
		return nil
	}

	if isECVolume(v) {
		return c.openVolumeDependentResourcesEC(v, e, efs, log)
	}

	plannedDetachedReplicas, err := c.getPlannedDetachedReplicasForVolume(v)
	if err != nil {
		return err
	}

	for _, r := range rs {
		// Don't attempt to start the replica or do anything else if it hasn't been scheduled.
		if r.Spec.NodeID == "" {
			continue
		}
		if _, ok := plannedDetachedReplicas[r.Name]; ok {
			continue
		}
		canIMLaunchReplica, err := c.canInstanceManagerLaunchReplica(r)
		if err != nil {
			return err
		}

		neverStarted := isReplicaNeverStarted(r)

		failedReason := ""
		if canIMLaunchReplica {
			if r.Spec.FailedAt == "" && (types.IsDataEngineV2(v.Spec.DataEngine) || r.Spec.Image == v.Status.CurrentImage) {
				if r.Status.CurrentState == longhorn.InstanceStateStopped {
					r.Spec.DesireState = longhorn.InstanceStateRunning
				}
			}
		} else {
			// wait for IM is starting when volume is upgrading
			if isV1VolumeUpgrading(v) {
				continue
			}

			// If the engine isn't attached or the node goes down, the replica can be marked as failed.
			// In the attached mode, we can determine whether the replica can fail by relying on the data plane's connectivity status.
			nodeDeleted, err := c.ds.IsNodeDeleted(r.Spec.NodeID)
			if err != nil {
				return err
			}

			nodeDownOrDeleted, err := c.ds.IsNodeDownOrDeleted(r.Spec.NodeID)
			if err != nil {
				return err
			}

			switch {
			case nodeDeleted:
				failedReason = fmt.Sprintf("the node %v is deleted", r.Spec.NodeID)
			case v.Status.State != longhorn.VolumeStateAttached:
				failedReason = fmt.Sprintf("the volume %v is not attached and the instance manager is unable to launch the replica", v.Name)
			case neverStarted && nodeDownOrDeleted:
				failedReason = fmt.Sprintf("the replica never started on node %v that is down or deleted", r.Spec.NodeID)
			}
		}
		if failedReason != "" {
			msg := fmt.Sprintf("Marked replica %v as failed because %v", r.Name, failedReason)
			log.WithField("replica", r.Name).Warn(msg)
			if r.Spec.FailedAt == "" {
				setReplicaFailedAt(r, c.nowHandler())
			}
			r.Spec.DesireState = longhorn.InstanceStateStopped
		}
		rs[r.Name] = r
	}

	replicaAddressMap := map[string]string{}
	for _, r := range rs {
		// Ignore unscheduled replicas
		if r.Spec.NodeID == "" {
			continue
		}
		if _, ok := plannedDetachedReplicas[r.Name]; ok {
			continue
		}
		// For v2, exclude a replica pending deletion from the engine's replica address map so the engine
		// removes its base bdev from the RAID before the replica instance is torn down. The replica
		// controller defers the instance deletion until that removal completes.
		if types.IsDataEngineV2(v.Spec.DataEngine) && r.DeletionTimestamp != nil {
			continue
		}
		if types.IsDataEngineV1(v.Spec.DataEngine) && r.Spec.Image != v.Status.CurrentImage {
			continue
		}
		if r.Spec.EngineName != e.Name {
			continue
		}
		if r.Spec.FailedAt != "" {
			continue
		}
		if r.Status.CurrentState == longhorn.InstanceStateError {
			continue
		}
		// wait for all potentially healthy replicas become running
		if r.Status.CurrentState != longhorn.InstanceStateRunning {
			if v.Status.State == longhorn.VolumeStateAttached && IsRebuildingReplica(r) && isReplicaNeverStarted(r) {
				continue
			}
			return nil
		}
		if types.IsDataEngineLocal(v.Spec.DataEngine) {
			// A local replica is a kernel block device without an address; the
			// engine only needs its name.
			replicaAddressMap[r.Name] = ""
			continue
		}
		if r.Status.IP == "" {
			log.WithField("replica", r.Name).Warn("Replica is running but IP is empty")
			continue
		}
		if r.Status.StorageIP == "" {
			log.WithField("replica", r.Name).Warn("Replica is running but storage IP is empty, need to wait for update")
			continue
		}
		if r.Status.Port == 0 {
			log.WithField("replica", r.Name).Warn("Replica is running but Port is empty")
			continue
		}
		if _, ok := e.Spec.ReplicaAddressMap[r.Name]; !ok && util.IsVolumeMigrating(v) &&
			e.Spec.NodeID == v.Spec.NodeID {
			// The volume is migrating from this engine. Don't allow new replicas to be added until migration is
			// complete per https://github.com/longhorn/longhorn/issues/6961.
			log.WithField("replica", r.Name).Warn("Replica is running, but can't be added while migration is ongoing")
			continue
		}
		replicaAddressMap[r.Name] = imutil.GetURL(r.Status.StorageIP, r.Status.Port)
	}
	if len(replicaAddressMap) == 0 {
		return fmt.Errorf("no healthy or scheduled replica for starting")
	}

	targetEngineNodeID := v.Spec.NodeID
	if types.IsDataEngineV2(v.Spec.DataEngine) && v.Spec.EngineNodeID != "" {
		targetEngineNodeID = v.Spec.EngineNodeID
	}

	switchoverInProgress := isV2EngineSwitchoverInProgress(v, e, targetEngineNodeID)
	if shouldRejectEngineNodeMismatch(v, e, switchoverInProgress) {
		return fmt.Errorf("engine is on node %v vs volume on %v, must detach first",
			e.Spec.NodeID, v.Status.CurrentNodeID)
	}

	if e.Spec.NodeID != "" && e.Spec.NodeID != targetEngineNodeID {
		if switchoverInProgress {
			log.WithFields(logrus.Fields{
				"engineNodeID":        e.Spec.NodeID,
				"targetEngineNodeID":  targetEngineNodeID,
				"currentEngineNodeID": v.Status.CurrentEngineNodeID,
			}).Debug("Skip forcing engine node during v2 engine switchover in progress")
		}
	} else {
		e.Spec.NodeID = targetEngineNodeID
	}
	e.Spec.ReplicaAddressMap = replicaAddressMap
	e.Spec.DesireState = longhorn.InstanceStateRunning
	// The volume may be activated
	e.Spec.DisableFrontend = v.Status.FrontendDisabled
	e.Spec.Frontend = v.Spec.Frontend
	e.Spec.UblkQueueDepth = v.Spec.UblkQueueDepth
	e.Spec.UblkNumberOfQueue = v.Spec.UblkNumberOfQueue

	// For v2 data engine, update EngineFrontend to start after Engine is running.
	// Skip the target update when an engine switchover is in progress, because
	// processEngineSwitchover manages the EF target during switchover.
	if types.IsDataEngineV2(v.Spec.DataEngine) {
		ef, err := pickCurrentEngineFrontend(v, efs)
		if err != nil {
			return err
		}
		if ef != nil {
			ef.Spec.VolumeSize = v.Spec.Size
			// Always propagate the target size to the EF so the EF
			// monitor can detect that expansion is needed and trigger
			// EngineFrontendExpand (which expands replicas -> engine ->
			// frontend). createEngineFrontend uses the pre-expansion size
			// only when it creates a new EF CR. An existing EF CR starts
			// its SPDK instance at ef.Spec.Size, which may already be the
			// target size while the backend is still smaller, so the EF
			// monitor also compares the engine's current size with its
			// spec before skipping expansion.
			ef.Spec.Size = v.Spec.Size
			// Only set EngineFrontend to running when Engine is actually running
			// so we have the TargetIP available.
			// For DR volumes (frontend disabled or empty), bypass the Port check
			// because the engine may not expose a port when the frontend is off.
			// For UBLK, also bypass the Port check: UBLK is a local block device
			// exposed via ublk_drv, so the engine never reports a TCP port and
			// e.Status.Port stays 0 even when the engine is healthy. Without this
			// the UBLK EngineFrontend would never start and the volume would hang
			// in attaching.
			if e.Status.CurrentState == longhorn.InstanceStateRunning && e.Status.IP != "" &&
				(e.Status.Port != 0 || v.Status.FrontendDisabled || v.Spec.Frontend == longhorn.VolumeFrontendEmpty || v.Spec.Frontend == longhorn.VolumeFrontendUblk) {
				ef.Spec.NodeID = v.Spec.NodeID
				ef.Spec.Frontend = v.Spec.Frontend
				ef.Spec.UblkQueueDepth = v.Spec.UblkQueueDepth
				ef.Spec.UblkNumberOfQueue = v.Spec.UblkNumberOfQueue
				ef.Spec.NvmeTcpNrIoQueues = v.Spec.NvmeTcpNrIoQueues
				ef.Spec.DisableFrontend = v.Status.FrontendDisabled
				ef.Spec.DesireState = longhorn.InstanceStateRunning
				// During an engine switchover, processEngineSwitchover drives
				// the EF target (IP/Port/EngineName) so that the EF controller
				// performs suspend -> switchover -> resume in the correct order.
				// The v2 engine exposes its NVMe-TCP target on StorageIP, so the
				// initiator must dial StorageIP.
				if !switchoverInProgress && e.Status.StorageIP != "" {
					ef.Spec.TargetIP = e.Status.StorageIP
					ef.Spec.TargetPort = e.Status.Port
					ef.Spec.EngineName = e.Name
				}
			}
		}
	}

	return nil
}

// openVolumeDependentResourcesEC is the EC-volume variant of openVolumeDependentResources.
// EC volumes do not have Replica CRs - the ShardGroup CR (and the long-lived
// ShardGroup process it owns) provides the single upstream NVMe-oF endpoint
// that the engine consumes. From the engine's perspective this is structurally
// identical to a single-replica RAID1 setup: one entry in ReplicaAddressMap,
// keyed by a stable name, pointing at "ip:port".
//
// Readiness gating: defers engine start until ShardGroup.Status.ProcessState ==
// Running and the full NVMe-oF endpoint (StorageIP, Port, NQN) is populated. The
// ShardGroup controller's syncProcess drives the process up; this function silently
// waits otherwise.
func (c *VolumeController) openVolumeDependentResourcesEC(v *longhorn.Volume, e *longhorn.Engine, efs map[string]*longhorn.EngineFrontend, log *logrus.Entry) error {
	sg, err := c.ds.GetShardGroupRO(v.Name)
	if err != nil {
		if datastore.ErrorIsNotFound(err) {
			log.Debugf("ShardGroup for volume %v not yet created; waiting", v.Name)
			return nil
		}
		return err
	}

	// Readiness gate: ProcessState=Running plus a complete NVMe-oF endpoint
	// (IP, Port, NQN). The endpoint fields are populated together by
	// refreshShardGroupProcessStatus once the SPDK service exposes the head
	// lvol; checking all three defends against partial-state races where
	// ProcessState advances ahead of the endpoint.
	if sg.Status.ProcessState != longhorn.InstanceStateRunning ||
		sg.Status.StorageIP == "" || sg.Status.Port == 0 || sg.Status.NQN == "" {
		log.Debugf("ShardGroup process for volume %v not yet ready (state=%v ip=%v port=%v nqn=%v); waiting",
			v.Name, sg.Status.ProcessState, sg.Status.StorageIP, sg.Status.Port, sg.Status.NQN)
		return nil
	}

	// Freshness gate: Status must reflect the current Spec.NodeID. On engine-
	// node re-bind, reconcileShardGroup writes the new Spec.NodeID in the
	// same volume reconcile pass that gets here, but Status (IP/Port/NQN/
	// InstanceManagerName) still references the old node until ShardGroup-
	// Controller.syncProcess runs clearShardGroupProcessStatus and re-
	// provisions. Consuming stale Status here would commit the old endpoint
	// to e.Spec.ReplicaAddressMap and point the engine at the about-to-be-
	// torn-down ShardGroup process. Resolve Status.InstanceManagerName ->
	// IM -> IM.Spec.NodeID and require a match. An empty InstanceManagerName
	// is already covered by the earlier gate (all endpoint fields would be
	// clear too), so the check is conditioned on it being set.
	if sg.Status.InstanceManagerName != "" {
		im, err := c.ds.GetInstanceManagerRO(sg.Status.InstanceManagerName)
		if err != nil && !datastore.ErrorIsNotFound(err) {
			return err
		}
		// im == nil: old IM already gone (drained / deleted). Status is
		// definitively stale; ShardGroupController will clear it on its
		// next reconcile (oldIM == nil branch in syncProcess).
		// im != nil but NodeID mismatch: re-bind in progress; wait for
		// ShardGroupController to tear down the old binding and re-
		// provision on Spec.NodeID.
		if im == nil || im.Spec.NodeID != sg.Spec.NodeID {
			boundNode := ""
			if im != nil {
				boundNode = im.Spec.NodeID
			}
			log.Debugf("ShardGroup for volume %v Status still bound to IM %v (node %v) while Spec.NodeID is %v; waiting for re-bind",
				v.Name, sg.Status.InstanceManagerName, boundNode, sg.Spec.NodeID)
			return nil
		}
	}

	targetEngineNodeID := v.Spec.NodeID
	if v.Spec.EngineNodeID != "" {
		targetEngineNodeID = v.Spec.EngineNodeID
	}

	switchoverInProgress := isV2EngineSwitchoverInProgress(v, e, targetEngineNodeID)
	if shouldRejectEngineNodeMismatch(v, e, switchoverInProgress) {
		return fmt.Errorf("engine is on node %v vs volume on %v, must detach first",
			e.Spec.NodeID, v.Status.CurrentNodeID)
	}

	if e.Spec.NodeID == "" || e.Spec.NodeID == targetEngineNodeID {
		e.Spec.NodeID = targetEngineNodeID
	}

	// Single-entry address map keyed by the ShardGroup name. The engine's
	// raid1 layer aggregates one base bdev for EC, exactly the same code path
	// it uses for a single-replica RAID1 volume.
	e.Spec.ReplicaAddressMap = map[string]string{
		sg.Name: imutil.GetURL(sg.Status.StorageIP, int(sg.Status.Port)),
	}
	e.Spec.DesireState = longhorn.InstanceStateRunning
	e.Spec.DisableFrontend = v.Status.FrontendDisabled
	e.Spec.Frontend = v.Spec.Frontend
	e.Spec.UblkQueueDepth = v.Spec.UblkQueueDepth
	e.Spec.UblkNumberOfQueue = v.Spec.UblkNumberOfQueue

	ef, err := pickCurrentEngineFrontend(v, efs)
	if err != nil {
		return err
	}
	if ef != nil {
		ef.Spec.VolumeSize = v.Spec.Size
		ef.Spec.Size = v.Spec.Size
		if e.Status.CurrentState == longhorn.InstanceStateRunning && e.Status.IP != "" &&
			(e.Status.Port != 0 || v.Status.FrontendDisabled || v.Spec.Frontend == longhorn.VolumeFrontendEmpty || v.Spec.Frontend == longhorn.VolumeFrontendUblk) {
			ef.Spec.NodeID = v.Spec.NodeID
			ef.Spec.Frontend = v.Spec.Frontend
			ef.Spec.UblkQueueDepth = v.Spec.UblkQueueDepth
			ef.Spec.UblkNumberOfQueue = v.Spec.UblkNumberOfQueue
			ef.Spec.NvmeTcpNrIoQueues = v.Spec.NvmeTcpNrIoQueues
			ef.Spec.DisableFrontend = v.Status.FrontendDisabled
			ef.Spec.DesireState = longhorn.InstanceStateRunning
			// The v2 engine exposes its NVMe-TCP target on StorageIP, so the initiator
			// must dial StorageIP, not the pod IP.
			if !switchoverInProgress && e.Status.StorageIP != "" {
				ef.Spec.TargetIP = e.Status.StorageIP
				ef.Spec.TargetPort = e.Status.Port
				ef.Spec.EngineName = e.Name
			}
		}
	}

	return nil
}

func isV2EngineSwitchoverInProgress(v *longhorn.Volume, e *longhorn.Engine, targetEngineNodeID string) bool {
	if v == nil || !types.IsDataEngineV2(v.Spec.DataEngine) {
		return false
	}
	if targetEngineNodeID == "" {
		targetEngineNodeID = v.Spec.EngineNodeID
	}
	if targetEngineNodeID == "" {
		targetEngineNodeID = v.Spec.NodeID
	}
	if targetEngineNodeID == "" || v.Status.CurrentEngineNodeID == "" || v.Status.CurrentNodeID == "" {
		return false
	}

	if targetEngineNodeID != v.Status.CurrentEngineNodeID {
		return true
	}

	// Transition window: CurrentEngineNodeID is switched already, but the active engine object
	// picked by ReconcileVolumeState can still be on the old node until the next cleanup round.
	if e != nil && e.Spec.NodeID != "" && e.Spec.NodeID != targetEngineNodeID {
		return true
	}

	return false
}

func shouldRejectEngineNodeMismatch(v *longhorn.Volume, e *longhorn.Engine, switchoverInProgress bool) bool {
	if v == nil || e == nil {
		return false
	}
	targetEngineNodeID := v.Spec.NodeID
	if types.IsDataEngineV2(v.Spec.DataEngine) && v.Spec.EngineNodeID != "" {
		targetEngineNodeID = v.Spec.EngineNodeID
	}
	if e.Spec.NodeID == "" || e.Spec.NodeID == targetEngineNodeID {
		return false
	}
	return !switchoverInProgress
}

func (c *VolumeController) areVolumeDependentResourcesOpened(v *longhorn.Volume, e *longhorn.Engine, rs map[string]*longhorn.Replica, efs map[string]*longhorn.EngineFrontend) bool {
	// EC volumes have no Replica CRs - only require engine (and EF for v2) running.
	if isECVolume(v) {
		if e.Status.CurrentState != longhorn.InstanceStateRunning {
			return false
		}
		ef, err := pickCurrentEngineFrontend(v, efs)
		if err != nil || ef == nil {
			return false
		}
		if ef.Status.CurrentState != longhorn.InstanceStateRunning {
			return false
		}
		if !ef.Spec.DisableFrontend &&
			ef.Spec.Frontend != longhorn.VolumeFrontendEmpty &&
			ef.Status.Endpoint == "" {
			return false
		}
		return true
	}

	// At least 1 replica should be running
	hasRunningReplica := false
	for _, r := range rs {
		if r.Status.CurrentState == longhorn.InstanceStateRunning {
			hasRunningReplica = true
			break
		}
	}

	if !hasRunningReplica || e.Status.CurrentState != longhorn.InstanceStateRunning {
		return false
	}

	// For v2 data engine, also check EngineFrontend is running
	if types.IsDataEngineV2(v.Spec.DataEngine) {
		ef, err := pickCurrentEngineFrontend(v, efs)
		if err != nil || ef == nil {
			return false
		}
		if ef.Status.CurrentState != longhorn.InstanceStateRunning {
			return false
		}
		if !ef.Spec.DisableFrontend &&
			ef.Spec.Frontend != longhorn.VolumeFrontendEmpty &&
			ef.Status.Endpoint == "" {
			return false
		}
	}

	return true
}

func (c *VolumeController) closeVolumeDependentResources(v *longhorn.Volume, e *longhorn.Engine, rs map[string]*longhorn.Replica, efs map[string]*longhorn.EngineFrontend) {
	v.Status.Conditions = types.SetCondition(v.Status.Conditions,
		longhorn.VolumeConditionTypeRestore, longhorn.ConditionStatusFalse, "", "")

	if v.Status.Robustness != longhorn.VolumeRobustnessFaulted {
		v.Status.Robustness = longhorn.VolumeRobustnessUnknown
	} else {
		if v.Status.RestoreRequired || v.Status.IsStandby {
			v.Status.Conditions = types.SetCondition(v.Status.Conditions,
				longhorn.VolumeConditionTypeRestore, longhorn.ConditionStatusFalse, longhorn.VolumeConditionReasonRestoreFailure, "All replica restore failed and the volume became Faulted")
		}
	}

	// For v2 data engine, stop EngineFrontend first before stopping Engine
	// Detach order: EngineFrontend -> Engine -> Replicas
	//
	// We iterate ALL EFs rather than using pickCurrentEngineFrontend
	// because the volume's NodeID/CurrentNodeID may both be empty during
	// detach-while-attaching scenarios, which makes the "current EF"
	// lookup fail. During detach, every EF should be stopped.
	if types.IsDataEngineV2(v.Spec.DataEngine) {
		for _, ef := range efs {
			// Do NOT skip deleting EFs: a deleting-but-running EF still has
			// an active NVMe initiator/device. We must ensure it is stopped
			// before tearing down the engine to avoid I/O errors.
			if ef.Spec.DesireState != longhorn.InstanceStateStopped {
				ef.Spec.DesireState = longhorn.InstanceStateStopped
				ef.Spec.NodeID = ""
			}
			// Wait for EngineFrontend to stop before stopping Engine
			if ef.Status.CurrentState != longhorn.InstanceStateStopped {
				return
			}
		}
	}

	if e.Spec.DesireState != longhorn.InstanceStateStopped || e.Spec.NodeID != "" {
		if v.Status.Robustness == longhorn.VolumeRobustnessFaulted {
			e.Spec.LogRequested = true
		}
		// Prevent this field from being unset when restore/DR volumes crash unexpectedly.
		if !v.Status.RestoreRequired && !v.Status.IsStandby {
			e.Spec.BackupVolume = ""
		}
		e.Spec.RequestedBackupRestore = ""
		e.Spec.NodeID = ""
		e.Spec.DesireState = longhorn.InstanceStateStopped
	}
	// must make sure engine stopped first before stopping replicas
	// otherwise we may corrupt the data
	if e.Status.CurrentState != longhorn.InstanceStateStopped {
		return
	}

	// check if any replica has been RW yet
	dataExists := false
	for _, r := range rs {
		if r.Spec.HealthyAt != "" {
			dataExists = true
			break
		}
	}
	for _, r := range rs {
		if r.Spec.HealthyAt == "" && r.Spec.FailedAt == "" && dataExists {
			// This replica must have been rebuilding. Mark it as failed.
			setReplicaFailedAt(r, c.nowHandler())
			// Unscheduled replicas are marked failed here when volume is detached.
			// Check if NodeId or DiskID is empty to avoid deleting reusableFailedReplica when replenished.
			if r.Spec.NodeID == "" || r.Spec.DiskID == "" {
				r.Spec.RebuildRetryCount = scheduler.FailedReplicaMaxRetryCount
			}
		}
	}

	// For v2 data engine, a fast SPDK rebuild may have completed just
	// before the engine crashed, leaving more healthy replicas than
	// numberOfReplicas.  Keep the replicas with the oldest HealthyAt
	// (they are the proven originals) and mark the rest as failed.
	// HealthyAt is set exactly once when a replica first becomes RW,
	// so comparing timestamps reliably identifies originals vs rebuilds
	// regardless of how much wall-clock time has elapsed.
	if types.IsDataEngineV2(v.Spec.DataEngine) && dataExists {
		var healthyReplicas []*longhorn.Replica
		for _, r := range rs {
			if r.Spec.HealthyAt != "" && r.Spec.FailedAt == "" {
				healthyReplicas = append(healthyReplicas, r)
			}
		}
		if len(healthyReplicas) > v.Spec.NumberOfReplicas {
			// Sort by HealthyAt ascending - oldest (most trusted) first.
			sort.Slice(healthyReplicas, func(i, j int) bool {
				ti, _ := time.Parse(time.RFC3339, healthyReplicas[i].Spec.HealthyAt)
				tj, _ := time.Parse(time.RFC3339, healthyReplicas[j].Spec.HealthyAt)
				return ti.Before(tj)
			})
			for i := v.Spec.NumberOfReplicas; i < len(healthyReplicas); i++ {
				setReplicaFailedAt(healthyReplicas[i], c.nowHandler())
				// Ensure the replica is cleaned up by shouldCleanUpFailedReplica
				// even when staleReplicaTimeout is 0.
				healthyReplicas[i].Spec.RebuildRetryCount = scheduler.FailedReplicaMaxRetryCount
			}
		}
	}

	for _, r := range rs {
		if r.Spec.DesireState != longhorn.InstanceStateStopped {
			if v.Status.Robustness == longhorn.VolumeRobustnessFaulted {
				r.Spec.LogRequested = true
			}
			r.Spec.DesireState = longhorn.InstanceStateStopped
			rs[r.Name] = r
		}
	}
}

func (c *VolumeController) verifyVolumeDependentResourcesClosed(v *longhorn.Volume, e *longhorn.Engine, rs map[string]*longhorn.Replica, efs map[string]*longhorn.EngineFrontend) bool {
	allReplicasStopped := func() bool {
		for _, r := range rs {
			if r.Status.CurrentState != longhorn.InstanceStateStopped {
				return false
			}
		}
		return true
	}

	allEngineFrontendsStopped := func() bool {
		for _, ef := range efs {
			// Do NOT skip deleting EFs: a deleting-but-running EF still has
			// an active NVMe initiator/device. The EF controller will stop it
			// as part of finalizer processing; we wait for that here.
			if ef.Status.CurrentState != longhorn.InstanceStateStopped {
				return false
			}
		}
		return true
	}

	// For v2 data engine, every EngineFrontend (including those being deleted)
	// must be stopped. Detach drives all EFs to Stopped, so checking only the
	// current EF can incorrectly mark the volume detached while an extra EF
	// still has an initiator/device open during migration or switchover cleanup.
	if types.IsDataEngineV2(v.Spec.DataEngine) {
		if !allEngineFrontendsStopped() {
			return false
		}
	}

	return e.Status.CurrentState == longhorn.InstanceStateStopped && allReplicasStopped()
}

func (c *VolumeController) reconcileVolumeSize(v *longhorn.Volume, e *longhorn.Engine, rs map[string]*longhorn.Replica, efs map[string]*longhorn.EngineFrontend) error {
	log := getLoggerForVolume(c.logger, v)

	if types.IsDataEngineLocal(v.Spec.DataEngine) {
		if v.Spec.ProvisioningMode == longhorn.ProvisioningModeThick {
			v.Status.ActualSize = v.Spec.Size
		} else {
			// TODO: Report the unique physical chunks used by the thin head and
			// its snapshots when local-engine snapshot support is implemented.
			// Per-LV Data% misses chunks retained only by snapshots, while
			// summing Data% across the chain double-counts shared chunks.
			v.Status.ActualSize = 0
		}
	} else if e != nil && e.Status.SnapshotsError == "" {
		actualSize := int64(0)
		for _, snapshot := range e.Status.Snapshots {
			size, err := util.ConvertSize(snapshot.Size)
			if err != nil {
				log.WithField("snapshot", snapshot.Name).WithError(err).Warnf("Failed to parse snapshot size %v", snapshot.Size)
				// continue checking for other snapshots
			}
			actualSize += size
		}
		v.Status.ActualSize = actualSize
	}

	if e == nil {
		return nil
	}

	// EC volumes have no Replica CRs - expansion is driven through engine
	// and EngineFrontend only.
	if isECVolume(v) {
		if e.Spec.VolumeSize == v.Spec.Size {
			return nil
		}
		log.Infof("Expanding EC volume from size %v to size %v", e.Spec.VolumeSize, v.Spec.Size)
		v.Status.ExpansionRequired = true
		e.Spec.VolumeSize = v.Spec.Size
		ef, err := pickCurrentEngineFrontend(v, efs)
		if err != nil {
			return err
		}
		if ef != nil {
			ef.Spec.VolumeSize = v.Spec.Size
			ef.Spec.Size = v.Spec.Size
		}
		return nil
	}

	if rs == nil {
		return nil
	}
	if e.Spec.VolumeSize == v.Spec.Size {
		// Reassert ExpansionRequired if the backend engine never reached the
		// requested size even though the target size already propagated to the
		// Engine spec. For V1, this does not change the existing behavior
		// because V1 only checks the engine size for expansion progress.
		// For V2, intentionally do not use EngineFrontend.CurrentSize here:
		// detached or reattaching frontends can legitimately report 0 or
		// temporarily lag the backend size, and treating that as
		// expansion-incomplete can spuriously trigger volume-expansion
		// attachment loops for otherwise idle volumes.
		if e.Status.CurrentSize > 0 {
			if e.Status.CurrentSize != v.Spec.Size {
				v.Status.ExpansionRequired = true
			}
		}
		return nil
	}

	// The expansion is canceled or hasn't been started
	expansionCanceledOrNotStarted := e.Status.CurrentSize == v.Spec.Size
	if types.IsDataEngineV2(v.Spec.DataEngine) {
		expansionCanceledOrNotStarted = expansionCanceledOrNotStarted &&
			!e.Status.IsExpanding && e.Status.LastExpansionError == ""
		// For v2, also require the EngineFrontend to confirm the size.
		// ef.Status.CurrentSize is 0 while the EF is not yet running,
		// which prevents prematurely clearing ExpansionRequired before
		// the frontend device is actually serving the new size.
		if expansionCanceledOrNotStarted {
			served, err := isEngineFrontendServingVolumeSize(v, efs)
			if err != nil {
				return err
			}
			expansionCanceledOrNotStarted = served
		}
	}
	if expansionCanceledOrNotStarted {
		v.Status.ExpansionRequired = false
		c.eventRecorder.Eventf(v, corev1.EventTypeNormal, constant.EventReasonCanceledExpansion,
			"Canceled expanding the volume %v, will automatically detach it", v.Name)
	} else {
		if diskScheduleMultiError, err := c.scheduler.CheckReplicasSizeExpansion(v, e.Spec.VolumeSize, v.Spec.Size); err != nil {
			log.WithError(err).Warnf("Failed to start volume expansion")
			if diskScheduleMultiError != nil {
				failureMessage := diskScheduleMultiError.JoinReasons()
				if err := c.ds.UpdatePVAnnotation(v, types.PVAnnotationLonghornVolumeSchedulingError, failureMessage); err != nil {
					log.WithError(err).Warnf("Cannot update PV annotation for volume %v", v.Name)
				}
			}
			return nil
		}
		log.Infof("Expanding volume from size %v to size %v", e.Spec.VolumeSize, v.Spec.Size)
		v.Status.ExpansionRequired = true
	}

	e.Spec.VolumeSize = v.Spec.Size
	for _, r := range rs {
		r.Spec.VolumeSize = v.Spec.Size
	}

	if types.IsDataEngineV2(v.Spec.DataEngine) {
		ef, err := pickCurrentEngineFrontend(v, efs)
		if err != nil {
			return err
		}
		if ef != nil {
			ef.Spec.VolumeSize = v.Spec.Size
			// Always propagate the target size to the EF so the EF
			// monitor can trigger expansion. If the SPDK EF instance is
			// started after this point, it is created at the target size
			// and ef.Status.CurrentSize reports that size before the
			// backend grows. The EF monitor then relies on the engine's
			// current size to trigger the expansion.
			ef.Spec.Size = v.Spec.Size
		}
	}

	return nil
}

func (c *VolumeController) canInstanceManagerLaunchReplica(r *longhorn.Replica) (bool, error) {
	isNodeDownOrDeletedOrDelinquent, err := c.ds.IsNodeDownOrDeletedOrDelinquent(r.Spec.NodeID, r.Spec.VolumeName)
	if err != nil {
		return false, errors.Wrapf(err, "fail to check IsNodeDownOrDeletedOrDelinquent %v", r.Spec.NodeID)
	}
	if isNodeDownOrDeletedOrDelinquent {
		return false, nil
	}
	// Replica already had IM
	if r.Status.InstanceManagerName != "" {
		replicaIM, err := c.ds.GetInstanceManagerRO(r.Status.InstanceManagerName)
		if err != nil {
			return false, errors.Wrapf(err, "failed to find instance manager %v for replica %v", r.Status.InstanceManagerName, r.Name)
		}
		return imInStartingOrRunningState(replicaIM), nil
	}
	defaultIM, err := c.ds.GetInstanceManagerByInstanceRO(r)
	if err != nil {
		return false, errors.Wrapf(err, "failed to find instance manager for replica %v", r.Name)
	}
	return imInStartingOrRunningState(defaultIM), nil
}

func imInStartingOrRunningState(im *longhorn.InstanceManager) bool {
	return im.Status.CurrentState == longhorn.InstanceManagerStateStarting ||
		im.Status.CurrentState == longhorn.InstanceManagerStateRunning
}

func (c *VolumeController) getPreferredReplicaCandidatesForDeletion(rs map[string]*longhorn.Replica) ([]string, error) {
	diskToReplicaMap := make(map[string][]string)
	nodeToReplicaMap := make(map[string][]string)
	zoneToReplicaMap := make(map[string][]string)

	nodeList, err := c.ds.ListNodesRO()
	if err != nil {
		return nil, err
	}
	nodeMap := make(map[string]*longhorn.Node, len(nodeList))
	for _, node := range nodeList {
		nodeMap[node.Name] = node
	}

	for _, r := range rs {
		diskToReplicaMap[r.Spec.NodeID+r.Spec.DiskID] = append(diskToReplicaMap[r.Spec.NodeID+r.Spec.DiskID], r.Name)
		nodeToReplicaMap[r.Spec.NodeID] = append(nodeToReplicaMap[r.Spec.NodeID], r.Name)
		if node, ok := nodeMap[r.Spec.NodeID]; ok {
			zoneToReplicaMap[node.Status.Zone] = append(zoneToReplicaMap[node.Status.Zone], r.Name)
		}
	}

	var deletionCandidates []string

	// prefer to delete replicas on the same disk
	deletionCandidates = findValueWithBiggestLength(diskToReplicaMap)
	if len(deletionCandidates) > 1 {
		return deletionCandidates, nil
	}

	// if all replicas are on different disks, prefer to delete replicas on the same node
	deletionCandidates = findValueWithBiggestLength(nodeToReplicaMap)
	if len(deletionCandidates) > 1 {
		return deletionCandidates, nil
	}

	// if all replicas are on different nodes, prefer to delete replicas on the same zone
	deletionCandidates = findValueWithBiggestLength(zoneToReplicaMap)
	if len(deletionCandidates) > 1 {
		return deletionCandidates, nil
	}

	// if all replicas are on different zones, return all replicas' names in the input RS
	deletionCandidates = make([]string, 0, len(rs))
	for rName := range rs {
		deletionCandidates = append(deletionCandidates, rName)
	}
	return deletionCandidates, nil
}

// getSortedReplicasByAscendingStorageAvailable retrieves a sorted list of replica names
// based on the storage available of the disk the replica is located.
// If any error occurs, the function wraps the error with additional information
// and returns it.
func (c *VolumeController) getSortedReplicasByAscendingStorageAvailable(replicaCandidates []string, replicas map[string]*longhorn.Replica) ([]string, error) {
	var err error
	defer func() {
		if err != nil {
			err = errors.Wrap(err, "failed to get replica with the least disk storage available")
		}
	}()

	nodeList, err := c.ds.ListNodesRO()
	if err != nil {
		return nil, err
	}

	// Build a map for quick lookup of nodes
	nodeMap := make(map[string]*longhorn.Node, len(nodeList))
	for _, node := range nodeList {
		nodeMap[node.Name] = node
	}

	// Build a map of replicas by storage available
	replicaMapByStorage := make(map[string][]string)
	for _, replicaName := range replicaCandidates {
		replica := replicas[replicaName]
		if replica.Spec.NodeID == "" {
			continue
		}

		node := nodeMap[replica.Spec.NodeID]
		for _, diskStatus := range node.Status.DiskStatus {
			if diskStatus.DiskUUID != replica.Spec.DiskID {
				continue
			}

			storageAvailable := fmt.Sprintf("%d", diskStatus.StorageAvailable)
			replicaMapByStorage[storageAvailable] = append(replicaMapByStorage[storageAvailable], replica.Name)
		}
	}

	// Sort the available storages
	availableStorages, err := util.SortKeys(replicaMapByStorage)
	if err != nil {
		return nil, err
	}

	// Build the final sorted list of replicas by storage available
	var sortedReplicas []string
	for _, storage := range availableStorages {
		sortedReplicas = append(sortedReplicas, sort.StringSlice(replicaMapByStorage[storage])...)
	}

	c.logger.Debugf("Replicas sorted by storage available: %v", sortedReplicas)
	return sortedReplicas, nil
}

func findValueWithBiggestLength(m map[string][]string) []string {
	targetKey, currentMax := "", 0
	for k, v := range m {
		if len(v) > currentMax {
			targetKey, currentMax = k, len(v)
		}
	}
	return m[targetKey]
}

func isDataLocalityBestEffort(v *longhorn.Volume) bool {
	return v.Spec.DataLocality == longhorn.DataLocalityBestEffort
}

func isDataLocalityDisabled(v *longhorn.Volume) bool {
	return string(v.Spec.DataLocality) == "" || v.Spec.DataLocality == longhorn.DataLocalityDisabled
}

func isDataLocalityStrictLocal(v *longhorn.Volume) bool {
	return v.Spec.DataLocality == longhorn.DataLocalityStrictLocal
}

// hasLocalReplicaOnSameNodeAsEngine returns true if one of the following condition is satisfied:
// 1. there exist a replica on the same node as engine
// 2. there exist a replica with HardNodeAffinity set to engine's NodeID
func hasLocalReplicaOnSameNodeAsEngine(e *longhorn.Engine, rs map[string]*longhorn.Replica) bool {
	for _, r := range rs {
		if e.Spec.NodeID != "" && (r.Spec.NodeID == e.Spec.NodeID || r.Spec.HardNodeAffinity == e.Spec.NodeID) {
			return true
		}
	}
	return false
}

// replenishReplicas will keep replicas count to v.Spec.NumberOfReplicas
// It will count all the potentially usable replicas, since some replicas maybe
// blank or in rebuilding state
func (c *VolumeController) replenishReplicas(v *longhorn.Volume, e *longhorn.Engine, rs map[string]*longhorn.Replica, hardNodeAffinity string) error {
	// A local volume never replaces its replica: a replacement would be an
	// empty LV and the failed one a cleanup candidate. Only the first-time
	// creation of its single replica passes.
	if types.IsDataEngineLocal(v.Spec.DataEngine) && len(rs) != 0 {
		return nil
	}

	// EC volumes use ShardGroup/Shard CRs for fault tolerance - the ShardGroup
	// controller manages shard placement and rebuild internally. There is no
	// per-replica replenishment for EC; m parity chunks already absorb up to m
	// shard failures before any rebuild is even needed.
	if isECVolume(v) {
		return nil
	}

	// Legacy linked-clone volumes (pre-entrypoint architecture) cannot be rebuilt
	// because the new rebuild path expects entrypoint lvols that don't exist.
	if types.IsLegacyLinkedCloneVolume(v) {
		return nil
	}

	plannedDetachedReplicas, err := c.getPlannedDetachedReplicasForVolume(v)
	if err != nil {
		return err
	}
	if len(rs) != 0 && len(plannedDetachedReplicas) > 0 {
		return nil
	}

	concurrentRebuildingLimit, err := c.ds.GetSettingAsInt(types.SettingNameConcurrentReplicaRebuildPerNodeLimit)
	if err != nil {
		return err
	}
	disableReplicaRebuild := concurrentRebuildingLimit == 0

	// If disabled replica rebuild, skip all the rebuild except first time creation.
	if (len(rs) != 0) && disableReplicaRebuild {
		return nil
	}

	if util.IsVolumeMigrating(v) {
		return nil
	}

	if (len(rs) != 0) && v.Status.State != longhorn.VolumeStateAttached {
		return nil
	}

	if e == nil {
		return fmt.Errorf("replenishReplica needs a valid engine")
	}

	// To prevent duplicate IP for different replicas cause problem
	// Wait for engine to:
	// 1. make sure the existing healthy replicas have shown up in engine.spec.ReplicaAddressMap
	// 2. has recognized all the replicas from the spec.ReplicaAddressMap in the status.ReplicaModeMap
	// 3. has cleaned up the extra entries in the status.ReplicaModeMap
	// https://github.com/longhorn/longhorn/issues/687
	if !c.hasEngineStatusSynced(e, rs) {
		return nil
	}

	if currentRebuilding := getRebuildingReplicaCount(e); currentRebuilding != 0 {
		return nil
	}

	log := getLoggerForVolume(c.logger, v)

	replenishCount, updateNodeAffinity := c.getReplenishReplicasCount(v, rs, e)
	if hardNodeAffinity == "" && updateNodeAffinity != "" {
		hardNodeAffinity = updateNodeAffinity
	}

	newVolume := len(rs) == 0

	// For regular rebuild case or data locality case, rebuild one replica at a time
	if (!newVolume && replenishCount > 0) || hardNodeAffinity != "" {
		replenishCount = 1
	}
	for i := 0; i < replenishCount; i++ {
		reusableFailedReplica, err := c.scheduler.CheckAndReuseFailedReplica(rs, v, hardNodeAffinity)
		if err != nil {
			return errors.Wrapf(err, "failed to reuse a failed replica during replica replenishment")
		}

		if reusableFailedReplica != nil {
			if !c.backoff.IsInBackOffSinceUpdate(reusableFailedReplica.Name, time.Now()) {
				log.Infof("Failed replica %v will be reused during rebuilding", reusableFailedReplica.Name)
				setReplicaFailedAt(reusableFailedReplica, "")
				reusableFailedReplica.Spec.HealthyAt = ""

				// Connectivity failures are counted as well, otherwise a replica whose data path keeps breaking
				// on a node that stays ready would be reused forever instead of being replaced.
				reusableFailedReplica.Spec.RebuildRetryCount++
				c.backoff.Next(reusableFailedReplica.Name, time.Now())

				rs[reusableFailedReplica.Name] = reusableFailedReplica
				continue
			}
			log.Warnf("Failed to reuse failed replica %v immediately, backoff period is %v now",
				reusableFailedReplica.Name, c.backoff.Get(reusableFailedReplica.Name).Seconds())
			// Couldn't reuse the replica. Add the volume back to the workqueue to check it later
			c.enqueueVolumeAfter(v, c.backoff.Get(reusableFailedReplica.Name))
			continue
		}
		if checkBackDuration := c.scheduler.RequireNewReplica(rs, v, hardNodeAffinity); checkBackDuration == 0 {
			newReplica := newReplicaCR(v, e, hardNodeAffinity)

			// Bypassing the precheck when hardNodeAffinity is provided, because
			// we expect the new replica to be relocated to a specific node.
			if hardNodeAffinity == "" {
				if precheckErrs := c.precheckCreateReplica(newReplica, rs, v); len(precheckErrs) > 0 {
					log.Warnf("Precheck failed for creating new replica %v: %v", newReplica.Name, precheckErrs.Error())

					v.Status.Conditions = types.SetCondition(v.Status.Conditions,
						longhorn.VolumeConditionTypeScheduled, longhorn.ConditionStatusFalse,
						longhorn.VolumeConditionReasonReplicaSchedulingFailure,
						fmt.Sprintf("%v: %v", "precheck new replica failed", precheckErrs.JoinReasons()))
					continue
				}
			}

			if err := c.createReplica(newReplica, v, rs, !newVolume); err != nil {
				return err
			}
		} else {
			// Couldn't create new replica. Add the volume back to the workqueue to check it later
			c.enqueueVolumeAfter(v, checkBackDuration)
		}
	}
	return nil
}

func getRebuildingReplicaCount(e *longhorn.Engine) int {
	rebuilding := 0
	replicaExists := make(map[string]bool)
	// replicas are currently rebuilding
	for replica, mode := range e.Status.ReplicaModeMap {
		replicaExists[replica] = true
		if mode == longhorn.ReplicaModeWO {
			rebuilding++
		}
	}
	// replicas are to be rebuilt
	for replica := range e.Status.CurrentReplicaAddressMap {
		if !replicaExists[replica] {
			rebuilding++
		}
	}
	return rebuilding
}

type replicaAutoBalanceCount func(*longhorn.Volume, *longhorn.Engine, map[string]*longhorn.Replica) (int, map[string][]string, error)

func (c *VolumeController) getReplicaCountForAutoBalanceLeastEffort(v *longhorn.Volume, e *longhorn.Engine,
	rs map[string]*longhorn.Replica, fnCount replicaAutoBalanceCount) int {
	log := getLoggerForVolume(c.logger, v).WithField("replicaAutoBalanceOption", longhorn.ReplicaAutoBalanceLeastEffort)

	var err error
	defer func() {
		if err != nil {
			log.WithError(err).Warn("Skip replica auto-balance")
		}
	}()

	setting := c.ds.GetAutoBalancedReplicasSetting(v, log)
	// Verifying `least-effort` and `best-effort` here because we've set
	// replica auto-balance to always try adjusting replica count with
	// `least-effort` first to achieve minimal redundancy.
	enabled := []string{
		string(longhorn.ReplicaAutoBalanceLeastEffort),
		string(longhorn.ReplicaAutoBalanceBestEffort),
	}
	if !util.Contains(enabled, string(setting)) {
		return 0
	}

	if v.Status.Robustness != longhorn.VolumeRobustnessHealthy {
		if v.Status.State != longhorn.VolumeStateDetached {
			log.Warnf("Failed to auto-balance volume in %s state", v.Status.Robustness)
		}
		return 0
	}

	var adjustCount int
	adjustCount, _, err = fnCount(v, e, rs)
	if err != nil {
		return 0
	}
	log.Debugf("Found %v replica candidate for auto-balance", adjustCount)
	return adjustCount
}

func (c *VolumeController) getReplicaCountForAutoBalanceBestEffort(v *longhorn.Volume, e *longhorn.Engine,
	rs map[string]*longhorn.Replica,
	fnCount replicaAutoBalanceCount) (int, []string, []string) {

	log := getLoggerForVolume(c.logger, v).WithField("replicaAutoBalanceOption", longhorn.ReplicaAutoBalanceBestEffort)

	var err error
	defer func() {
		if err != nil {
			log.WithError(err).Warn("Skip replica auto-balance")
		}
	}()

	setting := c.ds.GetAutoBalancedReplicasSetting(v, log)
	if setting != longhorn.ReplicaAutoBalanceBestEffort {
		return 0, nil, []string{}
	}

	if v.Status.Robustness != longhorn.VolumeRobustnessHealthy {
		if v.Status.State != longhorn.VolumeStateDetached {
			log.Warnf("Cannot auto-balance volume in %s state", v.Status.Robustness)
		}
		return 0, nil, []string{}
	}

	adjustCount := 0

	var unusedCount int
	unusedCount, extraRNames, err := fnCount(v, e, rs)
	if unusedCount == 0 && len(extraRNames) <= 1 {
		extraRNames = nil
	}

	var mostExtraRList []string
	var mostExtraRCount int
	var leastExtraROwners []string
	leastExtraRCount := -1
	for owner, rNames := range extraRNames {
		rNameCount := len(rNames)
		if leastExtraRCount == -1 || rNameCount < leastExtraRCount {
			leastExtraRCount = rNameCount
			leastExtraROwners = []string{}
			leastExtraROwners = append(leastExtraROwners, owner)
		} else if rNameCount == leastExtraRCount {
			leastExtraROwners = append(leastExtraROwners, owner)
		}
		if rNameCount > mostExtraRCount {
			mostExtraRList = rNames
			mostExtraRCount = rNameCount
		}
	}

	if mostExtraRCount == 0 || mostExtraRCount == leastExtraRCount {
		mostExtraRList = nil
		leastExtraROwners = []string{}
	} else {
		adjustCount = mostExtraRCount - leastExtraRCount - 1
		log.Infof("Found %v replicas from %v to balance to one of node in %v", adjustCount, mostExtraRList, leastExtraROwners)
	}

	if adjustCount == 0 {
		replicasUnderDiskPressure, err := c.getReplicasUnderDiskPressure()
		if err != nil {
			log.WithError(err).Warn("Failed to get replicas in disk pressure")
			return 0, nil, []string{}
		}

		for replicaName, replica := range rs {
			if !replicasUnderDiskPressure[replicaName] {
				continue
			}

			err := c.checkReplicaDiskPressuredSchedulableCandidates(v, replica)
			if err != nil {
				log.WithError(err).Tracef("Cannot find replica %v disk pressure candidates", replicaName)
				continue
			}

			adjustCount++
			mostExtraRList = append(mostExtraRList, replicaName)
			leastExtraROwners = append(leastExtraROwners, replica.Spec.NodeID)
		}

		if adjustCount == 0 {
			log.Trace("No replicas in disk pressure")
		} else {
			log.Infof("Found %v replicas in disk pressure with schedulable candidates", adjustCount)
		}
	}

	return adjustCount, mostExtraRList, leastExtraROwners
}

func (c *VolumeController) getReplicasUnderDiskPressure() (map[string]bool, error) {

	settingDiskPressurePercentage, err := c.ds.GetSettingAsInt(types.SettingNameReplicaAutoBalanceDiskPressurePercentage)
	if err != nil {
		return nil, err
	}

	if settingDiskPressurePercentage == 0 {
		return nil, nil
	}

	nodes, err := c.ds.ListNodesRO()
	if err != nil {
		return nil, err
	}

	replicasInPressure := make(map[string]bool)

	for _, node := range nodes {
		if !c.ds.IsNodeSchedulable(node.Name) {
			continue
		}

		for diskName, diskStatus := range node.Status.DiskStatus {
			diskSpec := node.Spec.Disks[diskName]

			diskInfo, err := c.scheduler.GetDiskSchedulingInfo(diskSpec, diskStatus)
			if err != nil {
				return nil, err
			}

			if c.scheduler.IsDiskUnderPressure(settingDiskPressurePercentage, diskInfo) {
				for replicaName := range diskStatus.ScheduledReplica {
					replicasInPressure[replicaName] = true
				}
			}
		}
	}
	return replicasInPressure, nil
}

func (c *VolumeController) checkDiskPressuredReplicaIsFirstCandidate(replica *longhorn.Replica, node *longhorn.Node) error {
	if node == nil {
		return errors.New("node is nil in checkDiskPressuredReplicaIsFirstCandidate")
	}

	var replicaScheduledDiskStatus *longhorn.DiskStatus
	for _, diskStatus := range node.Status.DiskStatus {
		if _, exist := diskStatus.ScheduledReplica[replica.Name]; exist {
			replicaScheduledDiskStatus = diskStatus
			break
		}
	}

	if replicaScheduledDiskStatus == nil {
		return errors.Errorf("replica %v is not scheduled on any disk", replica.Name)
	}

	log := getLoggerForReplica(c.logger, replica)

	logSkip := func(replicaName string, err error) {
		log.WithError(err).Tracef(
			"Skipping replica %q during disk-pressure first-candidate check", replicaName,
		)
	}

	// isVolumeHealthy checks if the volume associated with the replica is healthy.
	isVolumeHealthy := func(replicaName string) bool {
		scheduledReplica, err := c.ds.GetReplicaRO(replicaName)
		if err != nil {
			logSkip(replicaName, err)
			return false
		}

		replicaVolume, err := c.ds.GetVolumeRO(scheduledReplica.Spec.VolumeName)
		if err != nil {
			logSkip(replicaName, err)
			return false
		}

		return replicaVolume.Status.Robustness == longhorn.VolumeRobustnessHealthy
	}

	healthyVolumeReplicas := make(map[string]struct{})
	for replicaName := range replicaScheduledDiskStatus.ScheduledReplica {
		if isVolumeHealthy(replicaName) {
			healthyVolumeReplicas[replicaName] = struct{}{}
		}
	}

	scheduledReplicasSorted, err := util.SortKeys(healthyVolumeReplicas)
	if err != nil {
		return err
	}

	if len(scheduledReplicasSorted) > 0 && scheduledReplicasSorted[0] != replica.Name {
		return errors.Errorf("replica %v is not the first candidate for disk pressure rescheduling: %v", replica.Name, scheduledReplicasSorted)
	}

	log.Tracef("Replica %v is the first candidate for disk pressure rescheduling: %v", replica.Name, scheduledReplicasSorted)

	return nil
}

func (c *VolumeController) checkReplicaDiskPressuredSchedulableCandidates(volume *longhorn.Volume, replica *longhorn.Replica) error {
	log := c.logger.WithFields(logrus.Fields{
		"replica": replica.Name,
	})

	diskPressurePercentage, err := c.ds.GetSettingAsInt(types.SettingNameReplicaAutoBalanceDiskPressurePercentage)
	if err != nil {
		return err
	}

	if diskPressurePercentage == 0 {
		return errors.Errorf("%v setting is 0, skip auto-balance replicas in disk pressure", types.SettingNameReplicaAutoBalanceDiskPressurePercentage)
	}

	allowEmptyDiskSelectorVolume, err := c.ds.GetSettingAsBool(types.SettingNameAllowEmptyDiskSelectorVolume)
	if err != nil {
		return err
	}

	var biDiskSelector []string
	if volume.Spec.BackingImage != "" {
		bi, err := c.ds.GetBackingImageRO(volume.Spec.BackingImage)
		if err != nil {
			return err
		}
		biDiskSelector = bi.Spec.DiskSelector
	}

	nodes, err := c.ds.ListNodesRO()
	if err != nil {
		return err
	}

	var nodeCandidate *longhorn.Node
	for _, node := range nodes {
		if node.Name != replica.Spec.NodeID {
			continue
		}

		nodeCandidate = node
		break
	}

	// Known issue: There can be a delay up to 30 seconds for the disk storage
	// usage to reflect after a replica is removed from the disk. This can
	// cause additional replica to be rebuilt before the node controller's disk
	// monitor detects the space change.
	err = c.checkDiskPressuredReplicaIsFirstCandidate(replica, nodeCandidate)
	if err != nil {
		return err
	}

	schedulableDisks := make(map[string]bool)
	for diskName, diskStatus := range nodeCandidate.Status.DiskStatus {
		if _, exist := diskStatus.ScheduledReplica[replica.Name]; exist {
			continue
		}

		diskSpec, exist := nodeCandidate.Spec.Disks[diskName]
		if !exist {
			continue
		}

		if eligible, _, _ := c.scheduler.IsDiskEligibleForVolume(diskSpec, diskStatus, volume, allowEmptyDiskSelectorVolume, biDiskSelector); !eligible {
			continue
		}

		if types.GetCondition(diskStatus.Conditions, longhorn.DiskConditionTypeSchedulable).Status != longhorn.ConditionStatusTrue {
			continue
		}

		diskInfo, err := c.scheduler.GetDiskSchedulingInfo(diskSpec, diskStatus)
		if err != nil {
			log.WithError(err).Debugf("Failed to get disk scheduling info for disk %v on node %v", diskName, nodeCandidate.Name)
			continue
		}

		if c.scheduler.IsSchedulableToDiskConsiderDiskPressure(diskPressurePercentage, volume.Spec.Size, volume.Status.ActualSize, diskInfo) {
			schedulableDisks[diskName] = true
		}
	}

	if len(schedulableDisks) == 0 {
		return errors.New("no reschedulable candidates found for replica in disk pressure")
	}

	return nil
}

func (c *VolumeController) getReplicaCountForAutoBalanceZone(v *longhorn.Volume, e *longhorn.Engine, rs map[string]*longhorn.Replica) (int, map[string][]string, error) {
	log := getLoggerForVolume(c.logger, v).WithField("replicaAutoBalanceType", "zone")

	readyNodes, err := c.listReadySchedulableAndScheduledNodesRO(v, rs, log)
	if err != nil {
		return 0, nil, err
	}

	var usedZones []string
	var usedNodes []string
	zoneExtraRs := make(map[string][]string)
	// Count the engine node replica first so it doesn't get included in the
	// duplicates list.
	for _, r := range rs {
		node, exist := readyNodes[r.Spec.NodeID]
		if !exist {
			continue
		}
		if r.Spec.NodeID == e.Spec.NodeID {
			nZone := node.Status.Zone
			zoneExtraRs[nZone] = []string{}
			usedZones = append(usedZones, nZone)
			break
		}
	}
	for _, r := range rs {
		if r.Status.CurrentState != longhorn.InstanceStateRunning {
			continue
		}

		node, exist := readyNodes[r.Spec.NodeID]
		if !exist {
			// replica on node not count for auto-balance, could get evicted
			continue
		}

		if r.Spec.NodeID == e.Spec.NodeID {
			// replica on engine node not count for auto-balance
			continue
		}

		nZone := node.Status.Zone
		_, exist = zoneExtraRs[nZone]
		if exist {
			zoneExtraRs[nZone] = append(zoneExtraRs[nZone], r.Name)
		} else {
			zoneExtraRs[nZone] = []string{}
			usedZones = append(usedZones, nZone)
		}
		if !util.Contains(usedNodes, r.Spec.NodeID) {
			usedNodes = append(usedNodes, r.Spec.NodeID)
		}
	}
	log.Debugf("Found %v use zones %v", len(usedZones), usedZones)
	log.Debugf("Found %v use nodes %v", len(usedNodes), usedNodes)
	if v.Spec.NumberOfReplicas == len(zoneExtraRs) {
		log.Debugf("Balanced, %v volume replicas are running on different zones", v.Spec.NumberOfReplicas)
		return 0, zoneExtraRs, nil
	}

	ei := &longhorn.EngineImage{}
	if types.IsDataEngineV1(v.Spec.DataEngine) {
		ei, err = c.getEngineImageRO(v.Status.CurrentImage)
		if err != nil {
			return 0, nil, err
		}
	}

	// For linked-clone volumes, only nodes with a healthy src replica are valid
	// candidates. Clone replicas can only be scheduled where a src replica exists.
	linkedCloneSrcNodes := c.getLinkedCloneSrcNodes(v)

	unusedZone := make(map[string][]string)
	for nodeName, node := range readyNodes {
		if util.Contains(usedZones, node.Status.Zone) {
			// cannot use node in zone because have running replica
			continue
		}

		if util.Contains(usedNodes, nodeName) {
			// cannot use node because have running replica
			continue
		}

		if !node.Spec.AllowScheduling {
			log.Warnf("Failed to use node %v, does not allow scheduling", nodeName)
			continue
		}

		if isReady, _ := c.ds.CheckDataEngineImageReadiness(ei.Spec.Image, v.Spec.DataEngine, nodeName); !isReady {
			log.Warnf("Failed to use node %v, image %v is not ready", nodeName, ei.Spec.Image)
			continue
		}

		if linkedCloneSrcNodes != nil {
			if _, hasSrc := linkedCloneSrcNodes[nodeName]; !hasSrc {
				log.Debugf("Failed to use node %v for linked-clone auto-balance: no healthy src replica exists there yet", nodeName)
				continue
			}
		}

		unusedZone[node.Status.Zone] = append(unusedZone[node.Status.Zone], nodeName)
	}
	if len(unusedZone) == 0 {
		log.Debugf("Balanced, all ready zones are used by this volume")
		return 0, zoneExtraRs, err
	}

	unevenCount := v.Spec.NumberOfReplicas - len(zoneExtraRs)
	unusedCount := len(unusedZone)
	adjustCount := 0
	if unusedCount < unevenCount {
		adjustCount = unusedCount
	} else {
		adjustCount = unevenCount
	}
	log.Infof("Found %v zone available for auto-balance duplicates in %v", adjustCount, zoneExtraRs)

	return adjustCount, zoneExtraRs, err
}

func (c *VolumeController) listReadySchedulableAndScheduledNodesRO(volume *longhorn.Volume, rs map[string]*longhorn.Replica, log logrus.FieldLogger) (map[string]*longhorn.Node, error) {
	readyNodes, err := c.ds.ListReadyAndSchedulableNodesRO()
	if err != nil {
		return nil, err
	}

	readyNodes = c.scheduler.FilterNodesSchedulableForVolume(readyNodes, volume)

	allowEmptyNodeSelectorVolume, err := c.ds.GetSettingAsBool(types.SettingNameAllowEmptyNodeSelectorVolume)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to get %v setting", types.SettingNameAllowEmptyNodeSelectorVolume)
	}

	filteredReadyNodes := readyNodes
	if len(volume.Spec.NodeSelector) != 0 {
		for nodeName, node := range readyNodes {
			if !types.IsSelectorsInTags(node.Spec.Tags, volume.Spec.NodeSelector, allowEmptyNodeSelectorVolume) {
				delete(filteredReadyNodes, nodeName)
			}
		}
	}

	// Auto-balance must stay inside the failure domains of a volume that
	// resolved a topology requirement. A candidate outside them is replenished
	// with a hard node affinity the replica scheduler then rejects, and the
	// unschedulable replica is cleaned up and proposed again on the next sync.
	if len(volume.Spec.TopologyRequirement) != 0 {
		for nodeName, node := range readyNodes {
			if !types.NodeMatchesTopologyRequirement(node, volume.Spec.TopologyRequirement) {
				delete(filteredReadyNodes, nodeName)
			}
		}
	}

	log.WithField("volume", volume.Name).Tracef("Found %v ready and schedulable nodes", len(filteredReadyNodes))

	// Including unschedulable node because the replica is already scheduled and running
	// Ref: https://github.com/longhorn/longhorn/issues/4502
	for _, r := range rs {
		if r.Status.CurrentState != longhorn.InstanceStateRunning {
			continue
		}

		_, exist := filteredReadyNodes[r.Spec.NodeID]
		if exist {
			continue
		}

		node, err := c.ds.GetNodeRO(r.Spec.NodeID)
		if err != nil && !datastore.ErrorIsNotFound(err) {
			return nil, err
		}

		if node == nil {
			continue
		}

		nodeReadyCondition := types.GetCondition(node.Status.Conditions, longhorn.NodeConditionTypeReady)
		if nodeReadyCondition.Status != longhorn.ConditionStatusTrue {
			continue
		}

		filteredReadyNodes[r.Spec.NodeID] = node
		log.WithFields(logrus.Fields{
			"replica": r.Name,
			"node":    node.Name,
			"reason":  "replica is scheduled and running",
		}).Trace("Including unschedulable node")
	}

	return filteredReadyNodes, nil
}

// isReplicaOnNodeWithUnavailableManager returns true if a replica of the volume
// that the engine reports as RW runs on a node that is not ready only because
// its longhorn-manager pod is down or missing, and not for longer than
// AutoBalanceManagerUnavailableTolerance. Auto-balance would count such a
// replica as gone and rebuild it on another node, although it keeps serving
// the volume. Ref: https://github.com/longhorn/longhorn/issues/13941
func (c *VolumeController) isReplicaOnNodeWithUnavailableManager(e *longhorn.Engine, rs map[string]*longhorn.Replica, log logrus.FieldLogger) bool {
	if e == nil {
		return false
	}

	now, err := util.ParseTime(c.nowHandler())
	if err != nil {
		log.WithError(err).Warn("Failed to parse the current time")
		return false
	}

	for _, r := range rs {
		if r.Status.CurrentState != longhorn.InstanceStateRunning || e.Status.ReplicaModeMap[r.Name] != longhorn.ReplicaModeRW {
			continue
		}

		node, err := c.ds.GetNodeRO(r.Spec.NodeID)
		if err != nil {
			if !datastore.ErrorIsNotFound(err) {
				log.WithError(err).Warnf("Failed to get node %v of replica %v, not waiting for its manager pod", r.Spec.NodeID, r.Name)
			}
			continue
		}

		condition := types.GetCondition(node.Status.Conditions, longhorn.NodeConditionTypeReady)
		if condition.Status == longhorn.ConditionStatusTrue {
			continue
		}
		if condition.Reason != string(longhorn.NodeConditionReasonManagerPodDown) &&
			condition.Reason != string(longhorn.NodeConditionReasonManagerPodMissing) {
			continue
		}

		notReadySince, err := util.ParseTime(condition.LastTransitionTime)
		if err != nil {
			log.WithError(err).Warnf("Failed to parse the ready condition transition time of node %v", node.Name)
			continue
		}
		if now.Sub(notReadySince) > AutoBalanceManagerUnavailableTolerance {
			continue
		}

		log.Debugf("Skipping replica auto-balance: replica %v runs on node %v, which is not ready since %v because of %v, waiting up to %v",
			r.Name, node.Name, condition.LastTransitionTime, condition.Reason, AutoBalanceManagerUnavailableTolerance)
		return true
	}

	return false
}

func (c *VolumeController) getReplicaCountForAutoBalanceNode(v *longhorn.Volume, e *longhorn.Engine, rs map[string]*longhorn.Replica) (int, map[string][]string, error) {
	log := getLoggerForVolume(c.logger, v).WithField("replicaAutoBalanceType", "node")

	readyNodes, err := c.listReadySchedulableAndScheduledNodesRO(v, rs, log)
	if err != nil {
		return 0, nil, err
	}

	nodeExtraRs := make(map[string][]string)
	for _, r := range rs {
		if r.Status.CurrentState != longhorn.InstanceStateRunning {
			continue
		}

		_, exist := readyNodes[r.Spec.NodeID]
		if !exist {
			log.Warnf("Node %v is not ready or schedulable, replica %v could get evicted", r.Spec.NodeID, r.Name)
			continue
		}

		nodeID := r.Spec.NodeID
		_, isDuplicate := nodeExtraRs[nodeID]
		if isDuplicate {
			nodeExtraRs[nodeID] = append(nodeExtraRs[nodeID], r.Name)
		} else {
			nodeExtraRs[nodeID] = []string{}
		}

		if len(nodeExtraRs[nodeID]) > v.Spec.NumberOfReplicas {
			msg := fmt.Sprintf("Too many replicas running on node %v", nodeExtraRs[nodeID])
			log.WithField("nodeID", nodeID).Warn(msg)
			return 0, nil, nil
		}
	}

	if v.Spec.NumberOfReplicas == len(nodeExtraRs) {
		log.Debugf("Balanced, volume replicas are running on different nodes")
		return 0, nodeExtraRs, nil
	}

	ei := &longhorn.EngineImage{}
	if types.IsDataEngineV1(v.Spec.DataEngine) {
		ei, err = c.getEngineImageRO(v.Status.CurrentImage)
		if err != nil {
			return 0, nodeExtraRs, err
		}
	}

	// For linked-clone volumes, only nodes with a healthy src replica are valid
	// candidates. Clone replicas can only be scheduled where a src replica exists.
	linkedCloneSrcNodes := c.getLinkedCloneSrcNodes(v)

	for nodeName, node := range readyNodes {
		_, exist := nodeExtraRs[nodeName]
		if exist {
			continue
		}

		if !node.Spec.AllowScheduling {
			log.Warnf("Failed to use node %v, does not allow scheduling", nodeName)
			delete(readyNodes, nodeName)
			continue
		}

		if isReady, _ := c.ds.CheckDataEngineImageReadiness(ei.Spec.Image, v.Spec.DataEngine, node.Name); !isReady {
			log.Warnf("Failed to use node %v, image %v is not ready", nodeName, ei.Spec.Image)
			delete(readyNodes, nodeName)
			continue
		}

		if linkedCloneSrcNodes != nil {
			if _, hasSrc := linkedCloneSrcNodes[nodeName]; !hasSrc {
				log.Debugf("Failed to use node %v for linked-clone auto-balance: no healthy src replica exists there yet", nodeName)
				delete(readyNodes, nodeName)
				continue
			}
		}
	}

	if len(nodeExtraRs) == len(readyNodes) {
		log.Debugf("Balanced, all ready nodes are used by this volume")
		return 0, nodeExtraRs, nil
	}

	unevenCount := v.Spec.NumberOfReplicas - len(nodeExtraRs)
	unusedCount := len(readyNodes) - len(nodeExtraRs)
	adjustCount := 0
	if unusedCount < unevenCount {
		adjustCount = unusedCount
	} else {
		adjustCount = unevenCount
	}
	if adjustCount < 0 {
		adjustCount = 0
	}
	log.Infof("Found %v node available for auto-balance duplicates in %v", adjustCount, nodeExtraRs)

	return adjustCount, nodeExtraRs, err
}

// getLinkedCloneSrcNodes returns a set of node IDs that have a healthy src
// replica for the given linked-clone volume. Returns nil if the volume is not
// a linked-clone, indicating no filtering is needed.
func (c *VolumeController) getLinkedCloneSrcNodes(v *longhorn.Volume) map[string]struct{} {
	if v.Spec.CloneMode != longhorn.CloneModeLinkedClone {
		return nil
	}

	srcVolName := types.GetVolumeName(v.Spec.DataSource)
	if srcVolName == "" {
		return nil
	}

	srcReplicas, err := c.ds.ListVolumeReplicasRO(srcVolName)
	if err != nil {
		getLoggerForVolume(c.logger, v).WithError(err).Warn("Failed to list src volume replicas for linked-clone auto-balance")
		return map[string]struct{}{} // empty set blocks all nodes, safe fallback
	}

	srcNodes := map[string]struct{}{}
	for _, r := range srcReplicas {
		if r.Spec.NodeID != "" && r.Spec.FailedAt == "" && r.Spec.HealthyAt != "" && !r.Spec.EvictionRequested && r.DeletionTimestamp == nil {
			srcNodes[r.Spec.NodeID] = struct{}{}
		}
	}
	return srcNodes
}

func (c *VolumeController) getReplenishReplicasCount(v *longhorn.Volume, rs map[string]*longhorn.Replica, e *longhorn.Engine) (int, string) {
	usableCount := 0
	for _, r := range rs {
		// The failed to schedule local replica shouldn't be counted
		if isDataLocalityBestEffort(v) && r.Spec.HealthyAt == "" && r.Spec.FailedAt == "" && r.Spec.NodeID == "" &&
			v.Status.CurrentNodeID != "" && r.Spec.HardNodeAffinity == v.Status.CurrentNodeID {
			continue
		}
		// Skip the replica has been requested eviction.
		if r.Spec.FailedAt == "" && (!r.Spec.EvictionRequested) && r.Spec.Active {
			usableCount++
		}
	}

	// Only create 1 replica during deep-copy clone to prevent data inconsistency.
	// Linked-clone creates all N replicas upfront since the webhook guarantees that
	// all running instance managers support the N-replica simultaneous clone API.
	if isCloneTargetNotCompletedAndNotCopyCompleted(v) && v.Spec.CloneMode != longhorn.CloneModeLinkedClone {
		if usableCount == 0 {
			return 1, ""
		}
		return 0, ""
	}
	switch {
	case v.Spec.NumberOfReplicas < usableCount:
		return 0, ""
	case v.Spec.NumberOfReplicas > usableCount:
		return v.Spec.NumberOfReplicas - usableCount, ""
	case v.Spec.NumberOfReplicas == usableCount:
		// Only guard adding replicas. The auto-balance count functions also pick the deletion
		// candidates in cleanupAutoBalancedReplicas, which must stay unchanged.
		log := getLoggerForVolume(c.logger, v)
		if c.ds.GetAutoBalancedReplicasSetting(v, log) != longhorn.ReplicaAutoBalanceDisabled &&
			c.isReplicaOnNodeWithUnavailableManager(e, rs, log) {
			// The node condition does not change when the tolerance expires, so check again.
			c.enqueueVolumeAfter(v, 30*time.Second)
			return 0, ""
		}

		// A strict-local replica can only be replaced on its own node, e.g. by moving it off a disk under
		// pressure. Other targets, such as for a replica on a cordoned node that auto-balance does not
		// count, would add a second replica that can never be scheduled.
		if isDataLocalityStrictLocal(v) {
			adjustCount, _, nCandidates := c.getReplicaCountForAutoBalanceBestEffort(v, e, rs, c.getReplicaCountForAutoBalanceNode)
			if adjustCount == 0 || len(nCandidates) == 0 || nCandidates[0] != v.Spec.NodeID {
				return 0, ""
			}
			return adjustCount, nCandidates[0]
		}

		if adjustCount := c.getReplicaCountForAutoBalanceLeastEffort(v, e, rs, c.getReplicaCountForAutoBalanceZone); adjustCount != 0 {
			return adjustCount, ""
		}
		if adjustCount := c.getReplicaCountForAutoBalanceLeastEffort(v, e, rs, c.getReplicaCountForAutoBalanceNode); adjustCount != 0 {
			return adjustCount, ""
		}

		var nCandidates []string
		adjustCount, _, nCandidates := c.getReplicaCountForAutoBalanceBestEffort(v, e, rs, c.getReplicaCountForAutoBalanceNode)
		if adjustCount == 0 {
			var zCandidates []string
			adjustCount, _, zCandidates = c.getReplicaCountForAutoBalanceBestEffort(v, e, rs, c.getReplicaCountForAutoBalanceZone)
			if adjustCount != 0 {
				nCandidates = c.getNodeCandidatesForAutoBalanceZone(v, e, rs, zCandidates)
				if len(nCandidates) == 0 {
					// No free node in the zone that needs a replica. A failed replica
					// still sitting on a node there can be rebuilt in place, so try that
					// before giving up.
					if nodeID := c.getReusableFailedReplicaNodeInZones(v, rs, zCandidates); nodeID != "" {
						return adjustCount, nodeID
					}
					// Left to the scheduler, a new replica would land in the zone that
					// already has too many and be cleaned up next sync, so wait instead.
					return 0, ""
				}
			}
		}
		if adjustCount != 0 && len(nCandidates) != 0 {
			// TODO: https://github.com/longhorn/longhorn/issues/2667
			return adjustCount, nCandidates[0]
		}

		return adjustCount, ""
	}
	return 0, ""
}

func (c *VolumeController) getNodeCandidatesForAutoBalanceZone(v *longhorn.Volume, e *longhorn.Engine, rs map[string]*longhorn.Replica, zones []string) (candidateNames []string) {
	log := getLoggerForVolume(c.logger, v).WithFields(
		logrus.Fields{
			"replicaAutoBalanceOption": longhorn.ReplicaAutoBalanceBestEffort,
			"replicaAutoBalanceType":   "zone",
		},
	)

	var err error
	defer func() {
		if err != nil {
			log.WithError(err).Warn("Skip replica zone auto-balance")
		}
	}()

	if len(zones) == 0 {
		return candidateNames
	}

	if v.Status.Robustness != longhorn.VolumeRobustnessHealthy {
		if v.Status.State != longhorn.VolumeStateDetached { // Detached volumes are not "healthy". Hence, it would cause excessive logging periodically for detached volumes
			log.Warnf("Failed to auto-balance volume in %s robustness and %s state", v.Status.Robustness, v.Status.State)
		}
		return candidateNames
	}

	// Apply the same volume-level constraints (schedulable-for-volume, node
	// selector, topology requirement) the node pass uses, so a candidate here
	// is one the replica scheduler can actually accept.
	readyNodes, err := c.listReadySchedulableAndScheduledNodesRO(v, rs, log)
	if err != nil {
		return candidateNames
	}

	ei := &longhorn.EngineImage{}
	if types.IsDataEngineV1(v.Spec.DataEngine) {
		ei, err = c.getEngineImageRO(v.Status.CurrentImage)
		if err != nil {
			return candidateNames
		}
	}
	for nName, n := range readyNodes {
		if !util.Contains(zones, n.Status.Zone) {
			// cannot use node, not in a zone that needs a replica.
			delete(readyNodes, nName)
			continue
		}

		if !n.Spec.AllowScheduling {
			// cannot use node, does not allow scheduling.
			delete(readyNodes, nName)
			continue
		}

		if isReady, _ := c.ds.CheckDataEngineImageReadiness(ei.Spec.Image, v.Spec.DataEngine, nName); !isReady {
			// cannot use node, engine image is not ready
			delete(readyNodes, nName)
			continue
		}

		for _, r := range rs {
			// A failed replica does not make the node unusable; the precheck
			// below applies the scheduler's own anti-affinity view, and if the
			// replica is reusable the replenish step reuses it.
			if r.Spec.NodeID == nName && r.Spec.FailedAt == "" {
				delete(readyNodes, nName)
				break
			}
		}
	}

	for nName := range readyNodes {
		// The replica is replenished with a hard node affinity that bypasses the
		// usual precheck, so run it here: a node without an eligible disk (disk
		// selector, disk schedulability, space) would produce an unschedulable
		// replica that is cleaned up and proposed again every sync.
		if precheckErrs := c.precheckCreateReplica(newReplicaCR(v, e, nName), rs, v); len(precheckErrs) > 0 {
			log.WithField("node", nName).Debugf("Skip node candidate, replica precheck failed: %v", precheckErrs.Error())
			continue
		}
		candidateNames = append(candidateNames, nName)
		// The caller uses one candidate and each precheck lists every node in
		// the cluster, so stop at the first node that passes.
		break
	}
	if len(candidateNames) != 0 {
		log.Infof("Found node candidates: %v ", candidateNames)
	}
	return candidateNames
}

// getReusableFailedReplicaNodeInZones returns the node of a failed replica in one
// of the given zones that the scheduler would reuse right now, or "" if none.
func (c *VolumeController) getReusableFailedReplicaNodeInZones(v *longhorn.Volume, rs map[string]*longhorn.Replica, zones []string) string {
	log := getLoggerForVolume(c.logger, v)
	runningReplicaNodes := map[string]struct{}{}
	for _, r := range rs {
		if r.Status.CurrentState == longhorn.InstanceStateRunning {
			runningReplicaNodes[r.Spec.NodeID] = struct{}{}
		}
	}
	for _, r := range rs {
		if !scheduler.IsPotentiallyReusableReplica(r) {
			continue
		}
		// Rebuilding next to a running replica stacks two replicas on one node,
		// which the node pass removes again, so it does not improve zone balance.
		if _, hasRunning := runningReplicaNodes[r.Spec.NodeID]; hasRunning {
			continue
		}
		node, err := c.ds.GetNodeRO(r.Spec.NodeID)
		if err != nil {
			log.WithError(err).Warnf("Failed to get node %v of failed replica %v for zone auto-balance", r.Spec.NodeID, r.Name)
			continue
		}
		if !util.Contains(zones, node.Status.Zone) {
			continue
		}
		// The scheduler reuse check does not apply the topology requirement.
		if !types.NodeMatchesTopologyRequirement(node, v.Spec.TopologyRequirement) {
			continue
		}
		reusable, err := c.scheduler.CheckAndReuseFailedReplica(rs, v, r.Spec.NodeID)
		if err != nil {
			log.WithError(err).Warnf("Failed to check whether failed replica %v is reusable for zone auto-balance", r.Name)
			continue
		}
		if reusable != nil {
			return r.Spec.NodeID
		}
	}
	return ""
}

func (c *VolumeController) hasEngineStatusSynced(e *longhorn.Engine, rs map[string]*longhorn.Replica) bool {
	connectedReplicaCount := 0
	for _, r := range rs {
		if r.Spec.FailedAt == "" && r.Spec.NodeID != "" && r.Spec.Active {
			connectedReplicaCount++
		}
	}

	if len(e.Spec.ReplicaAddressMap) != connectedReplicaCount {
		return false
	}
	if len(e.Spec.ReplicaAddressMap) != len(e.Status.ReplicaModeMap) {
		return false
	}
	for rName := range e.Spec.ReplicaAddressMap {
		mode, exists := e.Status.ReplicaModeMap[rName]
		if !exists {
			return false
		}
		if mode == longhorn.ReplicaModeERR {
			return false
		}
	}
	return true
}

// syncV2VolumeImage syncs the image fields of a replicated V2 volume. They record
// the instance manager image and do not drive an upgrade: the instance manager
// upgrade moves the instances, whether it is live or offline.
//
//   - volume.spec.image follows the default instance manager image when automatic
//     upgrade is enabled or the serving instances already run that image. The
//     existing or last confirmed image is used while automatic upgrade is
//     disabled. Engines, replicas and engine frontends follow the volume.
//   - volume.status.currentImage is the image that every serving instance runs.
//     It is kept while they do not run the same image, such as during the
//     upgrade or while the volume is detached.
//
// It returns true when it updated volume.spec.image, and the caller must skip the
// rest of this reconciliation because the cached volume is stale.
func (c *VolumeController) syncV2VolumeImage(v *longhorn.Volume, es map[string]*longhorn.Engine,
	rs map[string]*longhorn.Replica, efs map[string]*longhorn.EngineFrontend) (bool, error) {
	// EC volumes require the ShardGroup and Shard instances to be synced as
	// well. Local volumes have no v2 upgrade flow, and the automatic-upgrade
	// setting supports only the v2 data engine.
	if types.IsDataEngineV1(v.Spec.DataEngine) || types.IsDataEngineLocal(v.Spec.DataEngine) || isECVolume(v) {
		return false, nil
	}

	log := getLoggerForVolume(c.logger, v)

	defaultImage, err := c.ds.GetSettingValueExisted(types.SettingNameDefaultInstanceManagerImage)
	if err != nil {
		return false, err
	}
	runningImage := getV2VolumeRunningImage(es, rs, efs)

	image := defaultImage
	if image != v.Spec.Image || v.Status.CurrentImage != image || (runningImage != "" && runningImage != image) {
		allowAutoUpgrade, err := c.ds.GetSettingAsBoolByDataEngine(types.SettingNameAllowInstanceManagerAutomaticUpgrade, v.Spec.DataEngine)
		if err != nil {
			return false, errors.Wrap(err, "failed to get V2 instance manager automatic upgrade setting")
		}
		if !allowAutoUpgrade && runningImage != defaultImage {
			switch {
			case v.Spec.Image != defaultImage:
				image = v.Spec.Image
			case runningImage != "":
				image = runningImage
			case v.Status.CurrentImage != "":
				image = v.Status.CurrentImage
			}
		}
	}
	if image != v.Spec.Image {
		log.Infof("Updating V2 volume image from %v to %v", v.Spec.Image, image)
		updated := v.DeepCopy()
		updated.Spec.Image = image
		if _, err := c.ds.UpdateVolume(updated); err != nil {
			return false, errors.Wrapf(err, "failed to update V2 volume image to %v", image)
		}
		return true, nil
	}

	// The deferred commit in syncVolume persists the changes below.
	for _, e := range es {
		e.Spec.Image = v.Spec.Image
	}
	for _, r := range rs {
		r.Spec.Image = v.Spec.Image
	}
	for _, ef := range efs {
		ef.Spec.Image = v.Spec.Image
	}

	if runningImage != "" && runningImage != v.Status.CurrentImage {
		log.Infof("Updating V2 volume current image from %v to %v", v.Status.CurrentImage, runningImage)
		v.Status.CurrentImage = runningImage
	}
	return false, nil
}

// getV2VolumeRunningImage returns the image that every serving instance of a V2
// volume runs. It returns an empty string if no instance is serving, or if the
// serving instances do not report the same image, such as in the middle of an
// instance manager upgrade.
func getV2VolumeRunningImage(es map[string]*longhorn.Engine, rs map[string]*longhorn.Replica,
	efs map[string]*longhorn.EngineFrontend) string {
	// Deleting instances are included because they may keep serving I/O until they
	// stop, such as a replica still held by a running engine. Non-running instances
	// are skipped below.
	statuses := []*longhorn.InstanceStatus{}
	for _, e := range es {
		statuses = append(statuses, &e.Status.InstanceStatus)
	}
	for _, r := range rs {
		// Inactive or failed replicas do not serve I/O.
		if r.Spec.Active && r.Spec.FailedAt == "" {
			statuses = append(statuses, &r.Status.InstanceStatus)
		}
	}
	for _, ef := range efs {
		statuses = append(statuses, &ef.Status.InstanceStatus)
	}

	image := ""
	for _, status := range statuses {
		if status.CurrentState != longhorn.InstanceStateRunning {
			continue
		}
		if status.CurrentImage == "" || (image != "" && status.CurrentImage != image) {
			return ""
		}
		image = status.CurrentImage
	}
	return image
}

func (c *VolumeController) upgradeEngineForVolume(v *longhorn.Volume, es map[string]*longhorn.Engine, rs map[string]*longhorn.Replica) (err error) {
	if len(es) > 1 {
		return nil
	}

	e, err := c.ds.PickVolumeCurrentEngine(v, es)
	if err != nil {
		return err
	}
	if e == nil {
		return nil
	}

	log := getLoggerForVolume(c.logger, v).WithFields(logrus.Fields{
		"engine":                   e.Name,
		"volumeDesiredEngineImage": v.Spec.Image,
	})

	if !isV1VolumeUpgrading(v) {
		// it must be a rollback
		if e.Spec.Image != v.Spec.Image {
			e.Spec.Image = v.Spec.Image
			e.Spec.UpgradedReplicaAddressMap = map[string]string{}
			return nil
		}
		// If the engine already has new engine image or it has been stopped,
		// live upgrade is not needed, there is no point to keep e.Spec.UpgradedReplicaAddressMap
		if e.Spec.Image == e.Status.CurrentImage || e.Status.CurrentImage == "" {
			e.Spec.UpgradedReplicaAddressMap = map[string]string{}
		}
		return nil
	}

	// If volume is detached accidentally during the live upgrade,
	// the live upgrade info and the inactive replicas are meaningless.
	if v.Status.State == longhorn.VolumeStateDetached {
		if e.Spec.Image != v.Spec.Image {
			e.Spec.Image = v.Spec.Image
			e.Spec.UpgradedReplicaAddressMap = map[string]string{}
		}
		for _, r := range rs {
			if r.Spec.Image != v.Spec.Image {
				r.Spec.Image = v.Spec.Image
				rs[r.Name] = r
			}
			if !r.Spec.Active {
				log.Infof("Removing inactive replica %v when the volume is detached accidentally during the live upgrade", r.Name)
				if err := c.deleteReplica(r, rs); err != nil {
					return err
				}
			}
		}
		// TODO current replicas should be calculated by checking if there is
		// any other image exists except for the v.Spec.Image
		v.Status.CurrentImage = v.Spec.Image
		return nil
	}

	// Only start live upgrade if volume is healthy
	if v.Status.State != longhorn.VolumeStateAttached || v.Status.Robustness != longhorn.VolumeRobustnessHealthy {
		if v.Status.State != longhorn.VolumeStateAttached || v.Status.Robustness != longhorn.VolumeRobustnessDegraded {
			return nil
		}
		// Clean up inactive replica which doesn't have any matching replica.
		// This will allow volume controller to schedule and rebuild a new active replica
		// and make the volume healthy again for the live upgrade to be able to continue.
		// https://github.com/longhorn/longhorn/issues/7012

		// sort the replica by name so that we don't select multiple replicas when running this logic repeatedly quickly
		var sortedReplicaNames []string
		for rName := range rs {
			sortedReplicaNames = append(sortedReplicaNames, rName)
		}
		sort.Strings(sortedReplicaNames)

		var inactiveReplicaToCleanup *longhorn.Replica
		for _, rName := range sortedReplicaNames {
			r := rs[rName]
			if !r.Spec.Active && !hasMatchingReplica(r, rs) {
				inactiveReplicaToCleanup = r
				break
			}
		}
		if inactiveReplicaToCleanup != nil {
			log.Infof("Cleaning up inactive replica %v which doesn't have any matching replica", inactiveReplicaToCleanup.Name)
			if err := c.deleteReplica(inactiveReplicaToCleanup, rs); err != nil {
				return errors.Wrapf(err, "failed to cleanup inactive replica %v", inactiveReplicaToCleanup.Name)
			}
			return nil
		}

		// When the volume is degraded, even though we don't start the live engine upgrade, try to mark it as finished if it already started
		c.finishLiveEngineUpgrade(v, e, rs, log)

		return nil
	}

	volumeAndReplicaNodes := []string{v.Status.CurrentNodeID}
	for _, r := range rs {
		if r.Spec.NodeID == "" {
			continue
		}
		volumeAndReplicaNodes = append(volumeAndReplicaNodes, r.Spec.NodeID)
	}

	if types.IsDataEngineV1(v.Spec.DataEngine) {
		if err := c.checkOldAndNewEngineImagesForLiveUpgrade(v, volumeAndReplicaNodes...); err != nil {
			log.Warnf("%v", err)
			return nil
		}

		_, dataPathToOldRunningReplica, dataPathToNewReplica := c.groupReplicasByImageAndState(v, e, rs)

		// Skip checking and creating new replicas for the 2 cases:
		//   1. Volume is degraded.
		//   2. The new replicas is activated and all old replicas are already purged.
		if len(dataPathToOldRunningReplica) >= v.Spec.NumberOfReplicas {
			if err := c.createAndStartMatchingReplicas(v, rs, dataPathToOldRunningReplica, dataPathToNewReplica,
				func(r *longhorn.Replica, engineImage string) {
					r.Spec.Image = engineImage
				},
				v.Spec.Image); err != nil {
				return err
			}
		}

		if e.Spec.Image != v.Spec.Image {
			replicaAddressMap, err := c.constructReplicaAddressMap(v, e, dataPathToNewReplica)
			if err != nil {
				return nil
			}

			// Only upgrade e.Spec.Image if there are enough new upgraded replica.
			// This prevent the deadlock in the case that an upgrade from engine image
			// is followed immediately by an other upgrade.
			// More specifically, after the 1st upgrade, e.Status.ReplicaModeMap empty.
			// Therefore, dataPathToOldRunningReplica, dataPathToOldRunningReplica, and replicaAddressMap are also empty.
			// Now, if we set e.Spec.UpgradedReplicaAddressMap to an empty map in the second upgrade,
			// the second engine upgrade will be blocked since len(e.Spec.UpgradedReplicaAddressMap) == 0.
			// On the other hand, the engine controller blocks the engine's status from being refreshed
			// and keep the e.Status.ReplicaModeMap to be empty map. The system enter a deadlock for the volume.
			if len(replicaAddressMap) >= v.Spec.NumberOfReplicas {
				e.Spec.UpgradedReplicaAddressMap = replicaAddressMap
				e.Spec.Image = v.Spec.Image
			}
		}
		c.finishLiveEngineUpgrade(v, e, rs, log)
	} else {
		// TODO: Implement the logic for data engine v2
		return nil
	}
	return nil
}

func (c *VolumeController) constructReplicaAddressMap(v *longhorn.Volume, e *longhorn.Engine, dataPathToNewReplica map[string]*longhorn.Replica) (map[string]string, error) {
	log := getLoggerForVolume(c.logger, v).WithFields(logrus.Fields{
		"engine":                   e.Name,
		"volumeDesiredEngineImage": v.Spec.Image,
	})

	replicaAddressMap := map[string]string{}

	for _, r := range dataPathToNewReplica {
		// wait for all potentially healthy replicas become running
		if r.Status.CurrentState != longhorn.InstanceStateRunning {
			return replicaAddressMap, fmt.Errorf("replica %v is not running", r.Name)
		}
		if r.Status.IP == "" {
			log.WithField("replica", r.Name).Warn("replica is running but IP is empty")
			continue
		}
		if r.Status.StorageIP == "" {
			log.WithField("replica", r.Name).Warn("Replica is running but storage IP is empty, need to wait for update")
			continue
		}
		if r.Status.Port == 0 {
			log.WithField("replica", r.Name).Warn("Replica is running but port is 0")
			continue
		}
		replicaAddressMap[r.Name] = imutil.GetURL(r.Status.StorageIP, r.Status.Port)
	}

	return replicaAddressMap, nil
}

func (c *VolumeController) groupReplicasByImageAndState(v *longhorn.Volume, e *longhorn.Engine, rs map[string]*longhorn.Replica) (unknownReplicas, dataPathToOldRunningReplica, dataPathToNewReplica map[string]*longhorn.Replica) {
	log := getLoggerForVolume(c.logger, v).WithFields(logrus.Fields{
		"engine":                   e.Name,
		"volumeDesiredEngineImage": v.Spec.Image,
	})

	unknownReplicas = map[string]*longhorn.Replica{}
	dataPathToOldRunningReplica = map[string]*longhorn.Replica{}
	dataPathToNewReplica = map[string]*longhorn.Replica{}

	for _, r := range rs {
		dataPath := types.GetReplicaDataPath(r.Spec.DiskPath, r.Spec.DataDirectoryName)
		if r.Spec.Image == v.Status.CurrentImage && r.Status.CurrentState == longhorn.InstanceStateRunning && r.Spec.HealthyAt != "" {
			dataPathToOldRunningReplica[dataPath] = r
		} else if r.Spec.Image == v.Spec.Image {
			dataPathToNewReplica[dataPath] = r
		} else {
			log.Warnf("Found unknown replica with image %v for live upgrade", r.Spec.Image)
			unknownReplicas[r.Name] = r
		}
	}

	return unknownReplicas, dataPathToOldRunningReplica, dataPathToNewReplica
}

func (c *VolumeController) checkOldAndNewEngineImagesForLiveUpgrade(v *longhorn.Volume, nodes ...string) error {
	oldImage, err := c.getEngineImageRO(v.Status.CurrentImage)
	if err != nil {
		return errors.Wrapf(err, "failed to get engine image %v for live upgrade", v.Status.CurrentImage)
	}

	if isReady, err := c.ds.CheckEngineImageReadiness(oldImage.Spec.Image, nodes...); !isReady {
		return errors.Wrapf(err, "engine live upgrade from %v, but the image wasn't ready", oldImage.Spec.Image)
	}
	newImage, err := c.getEngineImageRO(v.Spec.Image)
	if err != nil {
		return errors.Wrapf(err, "failed to get engine image %v for live upgrade", v.Spec.Image)
	}
	if isReady, err := c.ds.CheckEngineImageReadiness(newImage.Spec.Image, nodes...); !isReady {
		return errors.Wrapf(err, "engine live upgrade to %v, but the image wasn't ready", newImage.Spec.Image)
	}

	if oldImage.Status.GitCommit == newImage.Status.GitCommit {
		allowSameCommitUpgrade, err := c.ds.GetSettingAsBool(types.SettingNameAllowLiveEngineUpgradeOnSameImageCommit)
		if err != nil {
			return errors.Wrapf(err, "failed to get setting %v", types.SettingNameAllowLiveEngineUpgradeOnSameImageCommit)
		}
		if !allowSameCommitUpgrade || !isRevisionedEngineImage(newImage.Spec.Image) {
			return fmt.Errorf("engine images %v and %v share the same git commit (setting %v=%v, revisioned=%v), delay upgrade until detach for volume",
				oldImage.Spec.Image, newImage.Spec.Image, types.SettingNameAllowLiveEngineUpgradeOnSameImageCommit, allowSameCommitUpgrade, isRevisionedEngineImage(newImage.Spec.Image))
		}
	}

	if oldImage.Status.ControllerAPIVersion > newImage.Status.ControllerAPIVersion ||
		oldImage.Status.ControllerAPIVersion < newImage.Status.ControllerAPIMinVersion {
		return fmt.Errorf("failed to live upgrade from %v to %v: the old controller version %v "+
			"is not compatible with the new controller version %v and the new controller minimal version %v",
			oldImage.Spec.Image, newImage.Spec.Image,
			oldImage.Status.ControllerAPIVersion, newImage.Status.ControllerAPIVersion, newImage.Status.ControllerAPIMinVersion)
	}

	return nil
}

func (c *VolumeController) finishLiveEngineUpgrade(v *longhorn.Volume, e *longhorn.Engine, rs map[string]*longhorn.Replica, log *logrus.Entry) {
	if e.Status.CurrentImage != v.Spec.Image ||
		e.Status.CurrentState != longhorn.InstanceStateRunning {
		return
	}

	c.switchActiveReplicas(rs, func(r *longhorn.Replica, image string) bool {
		return r.Spec.Image == image && r.DeletionTimestamp.IsZero()
	}, v.Spec.Image)

	e.Spec.ReplicaAddressMap = e.Spec.UpgradedReplicaAddressMap
	e.Spec.UpgradedReplicaAddressMap = map[string]string{}
	// cleanupCorruptedOrStaleReplicas() will take care of old replicas
	log.Infof("Engine %v has been upgraded from %v to %v", e.Name, v.Status.CurrentImage, v.Spec.Image)
	v.Status.CurrentImage = v.Spec.Image
}

func (c *VolumeController) updateRequestedBackupForVolumeRestore(v *longhorn.Volume, e *longhorn.Engine) (err error) {
	if e == nil {
		return nil
	}

	if v.Spec.FromBackup == "" {
		return nil
	}

	// If the volume is not restoring, skip setting e.Spec.RequestedBackupRestore
	if !v.Status.RestoreRequired {
		return nil
	}

	// For DR volume, we set RequestedBackupRestore to the LastBackup
	if v.Status.IsStandby {
		if v.Status.LastBackup != "" && v.Status.LastBackup != e.Spec.RequestedBackupRestore {
			e.Spec.RequestedBackupRestore = v.Status.LastBackup
		}
		return nil
	}

	// For non-DR restoring volume, we set RequestedBackupRestore to the backup in v.Spec.FromBackup
	if _, backupName, err := c.getInfoFromBackupURL(v); err == nil && backupName != "" {
		e.Spec.RequestedBackupRestore = backupName
		return nil
	}

	return nil
}

func (c *VolumeController) checkAndInitVolumeRestore(v *longhorn.Volume) error {
	log := getLoggerForVolume(c.logger, v)

	if v.Spec.FromBackup == "" || v.Status.RestoreInitiated {
		return nil
	}

	bName, _, _, err := backupstore.DecodeBackupURL(v.Spec.FromBackup)
	if err != nil {
		return fmt.Errorf("failed to get backup name from backup URL %v: %v", v.Spec.FromBackup, err)
	}

	backup, err := c.ds.GetBackupRO(bName)
	if err != nil {
		return fmt.Errorf("failed to inspect the backup config %v: %v", v.Spec.FromBackup, err)
	}

	size, err := util.ConvertSize(backup.Status.Size)
	if err != nil {
		return fmt.Errorf("failed to get the size of backup %v: %v", v.Spec.FromBackup, err)
	}
	v.Status.ActualSize = size

	// If KubernetesStatus is set on Backup, restore it.
	kubeStatus := &longhorn.KubernetesStatus{}
	if statusJSON, ok := backup.Status.Labels[types.KubernetesStatusLabel]; ok {
		if err := json.Unmarshal([]byte(statusJSON), kubeStatus); err != nil {
			log.WithError(err).Warnf("Ignore KubernetesStatus JSON for backup %v", backup.Name)
		} else {
			// We were able to unmarshal KubernetesStatus. Set the Ref fields.
			if kubeStatus.PVCName != "" && kubeStatus.LastPVCRefAt == "" {
				kubeStatus.LastPVCRefAt = backup.Status.SnapshotCreatedAt
			}
			if len(kubeStatus.WorkloadsStatus) != 0 && kubeStatus.LastPodRefAt == "" {
				kubeStatus.LastPodRefAt = backup.Status.SnapshotCreatedAt
			}

			// Do not restore the PersistentVolume fields.
			kubeStatus.PVName = ""
			kubeStatus.PVStatus = ""
		}
	}
	v.Status.KubernetesStatus = *kubeStatus

	if v.Spec.Standby {
		v.Status.IsStandby = true
	}

	v.Status.RestoreRequired = true
	v.Status.RestoreInitiated = true

	return nil
}

func (c *VolumeController) checkAndFinishVolumeRestore(v *longhorn.Volume, e *longhorn.Engine, rs map[string]*longhorn.Replica) error {
	log := getLoggerForVolume(c.logger, v)

	if e == nil {
		return nil
	}
	// a restore/DR volume is considered as finished if the following conditions are satisfied:
	// 1) The restored backup is up-to-date;
	// 2) The volume is no longer a DR volume;
	// 3) The restore/DR volume is
	//   3.1) it's state `Healthy`;
	//   3.2) or it's state `Degraded` with all the scheduled replica included in the engine
	if v.Spec.FromBackup == "" {
		return nil
	}
	isPurging := false
	for _, status := range e.Status.PurgeStatus {
		if status.IsPurging {
			isPurging = true
			break
		}
	}
	if e.Spec.RequestedBackupRestore == "" || e.Spec.RequestedBackupRestore != e.Status.LastRestoredBackup || v.Spec.Standby {
		return nil
	}

	if v.Status.IsStandby {
		// For DR volume, make sure the backup volume is up-to-date and the latest backup is restored
		_, bvName, _, err := backupstore.DecodeBackupURL(v.Spec.FromBackup)
		if err != nil {
			return errors.Wrapf(err, "failed to get backup name from volume %s backup URL %v", v.Name, v.Spec.FromBackup)
		}
		bv, err := c.ds.GetBackupVolumeByBackupTargetAndVolumeRO(v.Spec.BackupTargetName, bvName)
		if err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		if bv != nil {
			if !bv.Status.LastSyncedAt.IsZero() &&
				bv.Spec.SyncRequestedAt.After(bv.Status.LastSyncedAt.Time) {
				log.Infof("Restore/DR volume needs to wait for backup volume %s update", bvName)
				return nil
			}
			if bv.Status.LastBackupName != "" {
				// If the backup CR does not exist, the Longhorn system may be still syncing up the info with the remote backup target.
				// If the backup is removed already, the backup volume should receive the notification and update bv.Status.LastBackupName.
				// Hence we cannot continue the activation when the backup get call returns error IsNotFound.
				b, err := c.ds.GetBackup(bv.Status.LastBackupName)
				if err != nil {
					return err
				}
				if b.Name != e.Status.LastRestoredBackup {
					log.Infof("Restore/DR volume needs to restore the latest backup %s, and the current restored backup is %s", b.Name, e.Status.LastRestoredBackup)
					c.enqueueVolume(v)
					return nil
				}
			}
		}
	}

	allScheduledReplicasIncluded, err := c.checkAllScheduledReplicasIncluded(v, e, rs)
	if err != nil {
		return err
	}

	degradedVolumeSupported, err := c.ds.GetSettingAsBool(types.SettingNameAllowVolumeCreationWithDegradedAvailability)
	if err != nil {
		return err
	}

	if !isPurging && ((v.Status.Robustness == longhorn.VolumeRobustnessHealthy && allScheduledReplicasIncluded) || (v.Status.Robustness == longhorn.VolumeRobustnessDegraded && degradedVolumeSupported)) {
		log.Infof("Restore/DR volume finished with the last restored backup %s", e.Status.LastRestoredBackup)
		v.Status.IsStandby = false
		v.Status.RestoreRequired = false
	}

	return nil
}

func (c *VolumeController) checkAllScheduledReplicasIncluded(v *longhorn.Volume, e *longhorn.Engine, rs map[string]*longhorn.Replica) (bool, error) {
	healthReplicaCount := 0
	hasReplicaNotIncluded := false

	for _, r := range rs {
		// skip unscheduled replicas
		if r.Spec.NodeID == "" {
			continue
		}
		if isDownOrDeleted, err := c.ds.IsNodeDownOrDeleted(r.Spec.NodeID); err != nil {
			return false, err
		} else if isDownOrDeleted {
			continue
		}
		if mode := e.Status.ReplicaModeMap[r.Name]; mode == longhorn.ReplicaModeRW {
			healthReplicaCount++
		} else {
			hasReplicaNotIncluded = true
		}
	}

	return healthReplicaCount > 0 && (healthReplicaCount >= v.Spec.NumberOfReplicas || !hasReplicaNotIncluded), nil
}

func (c *VolumeController) updateRequestedDataSourceForVolumeCloning(v *longhorn.Volume, e *longhorn.Engine) (err error) {
	defer func() {
		err = errors.Wrap(err, "failed to updateRequestedDataSourceForVolumeCloning")
	}()

	if e == nil {
		return nil
	}

	if !isCloneTargetNotCompletedAndNotCopyCompleted(v) {
		e.Spec.RequestedDataSource = ""
	}

	if isCloneTargetCopyInProgress(v) && v.Status.CloneStatus.State == longhorn.VolumeCloneStateInitiated {
		ds, err := types.NewVolumeDataSource(longhorn.VolumeDataSourceTypeSnapshot, map[string]string{
			types.VolumeNameKey:   v.Status.CloneStatus.SourceVolume,
			types.SnapshotNameKey: v.Status.CloneStatus.Snapshot,
		})
		if err != nil {
			return err
		}
		e.Spec.RequestedDataSource = ds
		return nil
	}
	return nil
}

// getCloneRetryDelay reports whether the failed clone of v will be retried, and how long until
// that retry is allowed. A zero delay means the retry is due now.
func getCloneRetryDelay(v *longhorn.Volume, now time.Time) (retryPending bool, delay time.Duration, err error) {
	if !types.IsDataFromVolume(v.Spec.DataSource) ||
		v.Status.CloneStatus.State != longhorn.VolumeCloneStateFailed ||
		v.Status.CloneStatus.AttemptCount >= maxCloneRetry {
		return false, 0, nil
	}
	if v.Status.CloneStatus.NextAllowedAttemptAt == "" {
		return true, 0, nil
	}
	nextAttemptAt, err := util.ParseTime(v.Status.CloneStatus.NextAllowedAttemptAt)
	if err != nil {
		return false, 0, errors.Wrapf(err, "failed to parse the next clone attempt time of volume %v", v.Name)
	}
	if now.Before(nextAttemptAt) {
		return true, nextAttemptAt.Sub(now), nil
	}
	return true, 0, nil
}

// isCloneRetryDue returns true if the failed clone of v can be retried now.
func isCloneRetryDue(v *longhorn.Volume) bool {
	retryPending, delay, err := getCloneRetryDelay(v, time.Now())
	return err == nil && retryPending && delay == 0
}

func shouldInitVolumeClone(v *longhorn.Volume, log *logrus.Entry) bool {
	if !types.IsDataFromVolume(v.Spec.DataSource) {
		return false
	}
	if v.Status.CloneStatus.State == longhorn.VolumeCloneStateEmpty {
		return true
	}
	retryPending, delay, err := getCloneRetryDelay(v, time.Now())
	if err != nil {
		log.Warnf("Failed to check shouldInitVolumeClone %v", err)
		return false
	}
	return retryPending && delay == 0
}

func (c *VolumeController) syncLinkedCloneReplicaSourceFields(v *longhorn.Volume, rs map[string]*longhorn.Replica) error {
	if v.Spec.CloneMode != longhorn.CloneModeLinkedClone {
		return nil
	}
	if types.IsLegacyLinkedCloneVolume(v) {
		return nil
	}
	// Snapshot must be resolved before we can assign src replica fields.
	if v.Status.CloneStatus.Snapshot == "" {
		return nil
	}

	srcVolName := types.GetVolumeName(v.Spec.DataSource)
	srcReplicas, err := c.ds.ListVolumeReplicasRO(srcVolName)
	if err != nil {
		return errors.Wrapf(err, "failed to list replicas for source volume %v", srcVolName)
	}

	// Count how many clone replicas already reference each src replica (for load balancing)
	srcReplicaCloneCount := map[string]int{}
	for _, r := range rs {
		if r.Spec.LinkedCloneSrcReplicaName != "" {
			srcReplicaCloneCount[r.Spec.LinkedCloneSrcReplicaName]++
		}
	}

	for _, r := range rs {
		if r.Spec.NodeID == "" || r.Spec.DiskID == "" {
			continue // not scheduled yet
		}
		if r.Spec.LinkedCloneSrcReplicaName != "" {
			continue // already set, immutable
		}
		if r.Spec.FailedAt != "" {
			continue // already failed, skip to avoid redundant updates and duplicate events
		}

		// Find healthy src replicas on the same node+disk
		var candidates []*longhorn.Replica
		for _, sr := range srcReplicas {
			if sr.DeletionTimestamp == nil &&
				sr.Spec.NodeID == r.Spec.NodeID &&
				sr.Spec.DiskID == r.Spec.DiskID &&
				sr.Spec.FailedAt == "" &&
				sr.Spec.HealthyAt != "" &&
				!sr.Spec.EvictionRequested {
				candidates = append(candidates, sr)
			}
		}
		if len(candidates) == 0 {
			// Check if any non-deleted src replica exists on this disk (even unhealthy ones).
			hasSrcOnDisk := false
			for _, sr := range srcReplicas {
				if sr.DeletionTimestamp == nil &&
					sr.Spec.NodeID == r.Spec.NodeID && sr.Spec.DiskID == r.Spec.DiskID {
					hasSrcOnDisk = true
					break
				}
			}
			if !hasSrcOnDisk {
				// The src replica was deleted during the scheduling window.
				// Delete (not fail) the clone replica so replenishment creates
				// a replacement on a disk that actually has a src replica.
				// Failing it would leave a replica with no healthyAt, making
				// salvage impossible if the volume faults.
				if err := c.deleteReplica(r, rs); err != nil {
					return errors.Wrapf(err, "failed to delete stranded clone replica %v", r.Name)
				}
				c.eventRecorder.Eventf(v, corev1.EventTypeWarning, constant.EventReasonFailed,
					"clone replica %v deleted: source replica on disk %v node %v was removed during scheduling window",
					r.Name, r.Spec.DiskID, r.Spec.NodeID)
			}
			// else: src exists but is temporarily unhealthy; will retry on next reconcile
			continue
		}

		// Pick the src replica with the fewest existing clone replicas (load balancing).
		// Sort by clone count ascending, then by name for determinism when counts are equal.
		sort.Slice(candidates, func(i, j int) bool {
			ci, cj := srcReplicaCloneCount[candidates[i].Name], srcReplicaCloneCount[candidates[j].Name]
			if ci != cj {
				return ci < cj
			}
			return candidates[i].Name < candidates[j].Name
		})
		best := candidates[0]

		// Set fields and label
		existingReplica := r.DeepCopy()
		r.Spec.LinkedCloneSrcReplicaName = best.Name

		// Update the linked-clone-src-replica label
		if r.Labels == nil {
			r.Labels = map[string]string{}
		}
		r.Labels[types.GetLonghornLabelKey(types.LonghornLabelLinkedCloneSrcReplica)] = best.Name

		if !reflect.DeepEqual(existingReplica.Spec, r.Spec) || !reflect.DeepEqual(existingReplica.Labels, r.Labels) {
			if _, err := c.ds.UpdateReplica(r); err != nil {
				return errors.Wrapf(err, "failed to update replica %v with linked-clone source fields", r.Name)
			}
			// Update local count so subsequent loop iterations use updated counts
			srcReplicaCloneCount[best.Name]++
		}
	}
	return nil
}

// shouldCompleteLinkedCloneDespiteDegraded decides whether a linked-clone
// volume stuck in CopyCompletedAwaitingHealthy should be marked Completed
// even though it is degraded. For each non-healthy replica it checks whether
// at least one of the following conditions is met (mirroring shouldCleanUpFailedReplica):
//  1. Rebuild retry count exhausted (RebuildRetryCount >= FailedReplicaMaxRetryCount)
//  2. Stale timeout exceeded (FailedAt older than StaleReplicaTimeout)
//  3. The replica was created more than StaleReplicaTimeout after the earliest
//     healthy replica's HealthyAt - indicating the system has been stuck in the
//     replenish-and-fail loop for too long.
//
// If ALL non-healthy replicas satisfy at least one condition, the clone should
// complete so the volume becomes usable.
func (c *VolumeController) shouldCompleteLinkedCloneDespiteDegraded(v *longhorn.Volume, rs map[string]*longhorn.Replica) bool {
	staleTimeout := time.Duration(v.Spec.StaleReplicaTimeout) * time.Minute

	// Find the earliest HealthyAt among healthy replicas as the reference point.
	var earliestHealthyAt time.Time
	for _, r := range rs {
		if r.Spec.VolumeName != v.Name {
			continue
		}
		if r.Spec.HealthyAt == "" || r.Spec.FailedAt != "" {
			continue
		}
		t, err := util.ParseTime(r.Spec.HealthyAt)
		if err != nil {
			continue
		}
		if earliestHealthyAt.IsZero() || t.Before(earliestHealthyAt) {
			earliestHealthyAt = t
		}
	}

	hasNonHealthyReplica := false
	for _, r := range rs {
		if r.Spec.VolumeName != v.Name {
			continue
		}
		if r.Spec.HealthyAt != "" && r.Spec.FailedAt == "" {
			// Healthy replica - skip.
			continue
		}
		hasNonHealthyReplica = true

		// Condition 1: rebuild retries exhausted.
		// This also covers newly created replicas that start with
		// RebuildRetryCount == FailedReplicaMaxRetryCount (to prevent
		// reuse). By that point the system has already exhausted retries
		// on the original failed replica, so completing despite degraded
		// state is correct.
		if r.Spec.RebuildRetryCount >= scheduler.FailedReplicaMaxRetryCount {
			continue
		}

		// Condition 2: failed longer than stale timeout.
		if v.Spec.StaleReplicaTimeout > 0 && r.Spec.FailedAt != "" &&
			util.TimestampAfterTimeout(r.Spec.FailedAt, staleTimeout) {
			continue
		}

		// Condition 3: created much later than the healthy replicas became healthy,
		// indicating the system has been stuck in the replenish-and-fail loop.
		if v.Spec.StaleReplicaTimeout > 0 && !earliestHealthyAt.IsZero() &&
			r.CreationTimestamp.After(earliestHealthyAt.Add(staleTimeout)) {
			continue
		}

		// This replica does not meet any condition - not ready to give up.
		return false
	}
	return hasNonHealthyReplica
}

func (c *VolumeController) checkAndInitVolumeClone(v *longhorn.Volume, e *longhorn.Engine, log *logrus.Entry) (err error) {
	defer func() {
		err = errors.Wrapf(err, "failed to checkAndInitVolumeClone for volume %v", v.Name)
	}()

	if e == nil {
		return nil
	}

	dataSource := v.Spec.DataSource
	if !shouldInitVolumeClone(v, log) {
		return nil
	}

	sourceVolName := types.GetVolumeName(dataSource)
	snapshotName := types.GetSnapshotName(dataSource)
	sourceVol, err := c.ds.GetVolume(sourceVolName)
	if err != nil {
		if datastore.ErrorIsNotFound(err) {
			v.Status.CloneStatus.State = longhorn.VolumeCloneStateFailed
			c.eventRecorder.Eventf(v, corev1.EventTypeWarning, constant.EventReasonVolumeCloneFailed, "cannot find the source volume %v", sourceVolName)
			return nil
		}
		return err
	}
	// Wait for the source volume to be attach
	// TODO: do we need to check the status of volume-clone AD ticket ???
	if sourceVol.Status.State != longhorn.VolumeStateAttached {
		return nil
	}

	// Prepare engine for new a clone or a cloning retry
	if e.Spec.RequestedDataSource != "" {
		e.Spec.RequestedDataSource = ""
	}

	for _, status := range e.Status.CloneStatus {
		// Already "in_progress"/"complete"/"error" cloning the snapshot.
		// For "complete" state, we never re-initiate the cloning.
		// For "in_progress" state, we wait for the result.
		// For "error" state, we wait for engine controller to clear it before re-initiate the cloning.
		if status != nil && status.State != "" {
			return nil
		}
	}

	sourceEngine, err := c.ds.GetVolumeCurrentEngine(sourceVolName)
	if err != nil {
		return err
	}

	if snapshotName == "" {
		// Use a deterministic UUID for snapshotName in case this reconciliation fails and we hit this code block again
		// in the next reconciliation. We don't want to generate multiple snapshots. Create the UUID by hashing the UIDs
		// of the source and destination volume to avoid problems with reused volume names.
		snapshotName = util.DeterministicUUID(string(sourceVol.GetUID()) + string(v.GetUID()))
		labels := map[string]string{types.GetLonghornLabelKey(types.LonghornLabelSnapshotForCloningVolume): v.Name}

		var sourceObj engineapi.DataEngineObject = sourceEngine
		if types.IsDataEngineV2(sourceVol.Spec.DataEngine) {
			sourceEngineFrontend, err := c.ds.GetVolumeCurrentEngineFrontend(sourceVolName)
			if err != nil {
				return err
			}
			sourceObj = sourceEngineFrontend
		}

		snapshot, err := c.createSnapshot(snapshotName, labels, sourceVol, sourceObj)
		if err != nil {
			return errors.Wrapf(err, "failed to create snapshot of source volume %v", sourceVol.Name)
		}
		snapshotName = snapshot.Name
	}

	// TODO: There is a race between webhook size validation and snapshot creation:
	// the source volume may be expanded after the clone volume passes webhook
	// validation but before the clone snapshot is actually created. In that case
	// the snapshot data would be larger than the clone volume's spec.size.
	// Further handling is required to avoid triggering unexpected expansion side effects:
	//   - A safe auto-expand mechanism for the clone volume,
	//   - Or blocking the expansion of the src volume

	// Persist the entrypoint snapshot label to enable webhook protection (linked-clone only).
	// UpdateVolume is required because syncVolume only saves status.
	if v.Spec.CloneMode == longhorn.CloneModeLinkedClone {
		labelKey := types.GetLonghornLabelKey(types.LonghornLabelLinkedCloneSourceSnapshot)
		if v.Labels == nil {
			v.Labels = map[string]string{}
		}
		if v.Labels[labelKey] == "" {
			v.Labels[labelKey] = snapshotName
			if _, err := c.ds.UpdateVolume(v); err != nil {
				return errors.Wrapf(err, "failed to persist linked-clone source snapshot label on volume %v", v.Name)
			}
		}
	}

	// Store data into the volume clone status. Make sure that the created snapshot
	// persit in the volume spec before continue
	v.Status.CloneStatus.SourceVolume = sourceVolName
	v.Status.CloneStatus.Snapshot = snapshotName
	v.Status.CloneStatus.State = longhorn.VolumeCloneStateInitiated
	d := time.Duration(math.Exp2(float64(v.Status.CloneStatus.AttemptCount))) * initialCloneRetryInterval
	v.Status.CloneStatus.NextAllowedAttemptAt = util.TimestampAfterDuration(d)
	v.Status.CloneStatus.AttemptCount += 1
	c.eventRecorder.Eventf(v, corev1.EventTypeNormal, constant.EventReasonVolumeCloneInitiated, "source volume %v, snapshot %v", sourceVolName, snapshotName)

	return nil
}

func (c *VolumeController) getInfoFromBackupURL(v *longhorn.Volume) (string, string, error) {
	if v.Spec.FromBackup == "" {
		return "", "", nil
	}

	backupName, backupVolumeName, _, err := backupstore.DecodeBackupURL(v.Spec.FromBackup)
	return backupVolumeName, backupName, err
}

func (c *VolumeController) createEngine(v *longhorn.Volume, currentEngineName string) (*longhorn.Engine, error) {
	log := getLoggerForVolume(c.logger, v)

	engine := &longhorn.Engine{
		ObjectMeta: metav1.ObjectMeta{
			Name:            types.GenerateEngineNameForVolume(v.Name, currentEngineName),
			OwnerReferences: datastore.GetOwnerReferencesForVolume(v),
		},
		Spec: longhorn.EngineSpec{
			InstanceSpec: longhorn.InstanceSpec{
				VolumeName:  v.Name,
				VolumeSize:  v.Spec.Size,
				Image:       v.Status.CurrentImage,
				DataEngine:  v.Spec.DataEngine,
				DesireState: longhorn.InstanceStateStopped,
			},
			Frontend:                  v.Spec.Frontend,
			ReplicaAddressMap:         map[string]string{},
			UpgradedReplicaAddressMap: map[string]string{},
			RevisionCounterDisabled:   v.Spec.RevisionCounterDisabled,
			SnapshotMaxCount:          v.Spec.SnapshotMaxCount,
			SnapshotMaxSize:           v.Spec.SnapshotMaxSize,
		},
	}

	if v.Spec.FromBackup != "" && v.Status.RestoreRequired {
		canonicalBVName, backupVolumeName, backupName, err := c.getBackupVolumeInfo(v)
		if err != nil {
			return nil, errors.Wrapf(err, "failed to get backup volume information for restoring volume %v", v.Name)
		}

		engine.Spec.BackupVolume = backupVolumeName
		engine.Spec.RequestedBackupRestore = backupName

		log.WithFields(logrus.Fields{
			"backupVolume":       engine.Spec.BackupVolume,
			"backupVolumeRemote": canonicalBVName,
			"engine":             engine.Name,
			"restoreBackup":      engine.Spec.RequestedBackupRestore,
		}).Info("Creating engine for restored volume")
	}

	unmapMarkEnabled, err := c.isUnmapMarkSnapChainRemovedEnabled(v)
	if err != nil {
		return nil, err
	}
	engine.Spec.UnmapMarkSnapChainRemovedEnabled = unmapMarkEnabled

	if currentEngineName == "" {
		engine.Spec.Active = true
	}

	return c.ds.CreateEngine(engine)
}

func pickCurrentEngineFrontend(v *longhorn.Volume, efs map[string]*longhorn.EngineFrontend) (*longhorn.EngineFrontend, error) {
	if len(efs) == 0 {
		return nil, nil
	}

	ef, _, err := datastore.GetCurrentEngineFrontendAndExtras(v, efs)
	return ef, err
}

func getEngineFrontendForNode(efs map[string]*longhorn.EngineFrontend, nodeID string) (*longhorn.EngineFrontend, error) {
	if len(efs) == 0 || nodeID == "" {
		return nil, nil
	}

	var efForNode *longhorn.EngineFrontend
	for _, ef := range efs {
		if ef.DeletionTimestamp != nil || ef.Spec.NodeID != nodeID {
			continue
		}
		if efForNode != nil {
			return nil, fmt.Errorf("BUG: found the second engine frontend %v besides %v for node %v", ef.Name, efForNode.Name, nodeID)
		}
		efForNode = ef
	}

	return efForNode, nil
}

func isEngineFrontendReadyForNode(efs map[string]*longhorn.EngineFrontend, nodeID string) bool {
	ef, err := getEngineFrontendForNode(efs, nodeID)
	if err != nil || ef == nil {
		return false
	}

	return isEngineFrontendReady(ef)
}

func isEngineFrontendReady(ef *longhorn.EngineFrontend) bool {
	if ef == nil {
		return false
	}

	if ef.Spec.DesireState != longhorn.InstanceStateRunning || ef.Status.CurrentState != longhorn.InstanceStateRunning {
		return false
	}

	if ef.Spec.DisableFrontend || ef.Spec.Frontend == longhorn.VolumeFrontendEmpty {
		return true
	}

	return ef.Status.Endpoint != ""
}

// isEngineFrontendServingVolumeSize reports whether the current engine frontend
// serves the volume size. For a shared block volume, the other engine frontends
// desired to run must serve it as well, since each one reloads its own device
// and stops expanding once the volume no longer requires expansion. This
// includes the ones still starting at the old size, and the suspended ones,
// e.g., during a snapshot, which resize their devices after they resume.
func isEngineFrontendServingVolumeSize(v *longhorn.Volume, efs map[string]*longhorn.EngineFrontend) (bool, error) {
	ef, err := pickCurrentEngineFrontend(v, efs)
	if err != nil {
		return false, err
	}
	if ef == nil || ef.Status.CurrentSize != v.Spec.Size {
		return false, nil
	}
	if util.IsSharedBlockVolume(v) {
		for _, ef := range efs {
			if ef.DeletionTimestamp == nil && ef.Spec.DesireState == longhorn.InstanceStateRunning && ef.Status.CurrentSize != v.Spec.Size {
				return false, nil
			}
		}
	}
	return true, nil
}

// createEngineFrontend creates an EngineFrontend CR for v2 data engine
// The EngineFrontend is created in stopped state and will be started when
// the Engine is running.
//
// During offline expansion the SPDK EngineFrontend must be created at the
// pre-expansion size so that the EF controller later triggers a real
// EF-level expansion (dm-device resize). If the EF were created at the
// target size, it would report the target size immediately and the
// expansion gate in the volume controller would pass before the frontend
// device is actually resized, causing premature auto-detach.
func (c *VolumeController) createEngineFrontend(v *longhorn.Volume, e *longhorn.Engine, currentEngineFrontendName, engineName, nodeID string) (*longhorn.EngineFrontend, error) {
	name := types.GenerateEngineFrontendNameForVolume(v.Name, currentEngineFrontendName)
	return c.createEngineFrontendWithName(v, e, name, engineName, nodeID, currentEngineFrontendName == "")
}

func (c *VolumeController) createEngineFrontendWithName(v *longhorn.Volume, e *longhorn.Engine, name, engineName, nodeID string, active bool) (*longhorn.EngineFrontend, error) {
	log := getLoggerForVolume(c.logger, v)

	// Determine the initial EF size.  During an active expansion the engine
	// still reports the old (pre-expansion) size; use that so the SPDK
	// process is created at the real device size.
	efSize := v.Spec.Size
	if v.Status.ExpansionRequired && e != nil &&
		e.Status.CurrentSize > 0 && e.Status.CurrentSize < v.Spec.Size {
		efSize = e.Status.CurrentSize
	}

	ef := &longhorn.EngineFrontend{
		ObjectMeta: metav1.ObjectMeta{
			Name:            name,
			OwnerReferences: datastore.GetOwnerReferencesForVolume(v),
		},
		Spec: longhorn.EngineFrontendSpec{
			InstanceSpec: longhorn.InstanceSpec{
				VolumeName:  v.Name,
				VolumeSize:  v.Spec.Size,
				NodeID:      nodeID,
				Image:       v.Status.CurrentImage,
				DataEngine:  v.Spec.DataEngine,
				DesireState: longhorn.InstanceStateStopped,
			},
			Size:              efSize,
			Frontend:          v.Spec.Frontend,
			UblkQueueDepth:    v.Spec.UblkQueueDepth,
			UblkNumberOfQueue: v.Spec.UblkNumberOfQueue,
			NvmeTcpNrIoQueues: v.Spec.NvmeTcpNrIoQueues,
			EngineName:        engineName,
			DisableFrontend:   v.Status.FrontendDisabled,
		},
	}

	ef.Spec.Active = active

	log.WithField("engineFrontend", ef.Name).Info("Creating EngineFrontend CR for v2 data engine")

	return c.ds.CreateEngineFrontend(ef)
}

// reconcileSharedBlockEngineFrontends keeps an engine frontend running on every
// node that requests a shared block volume. The current engine frontend runs on
// v.Status.CurrentNodeID, which is the engine node until the first handover,
// and is managed by the attach/detach state machine like the one of any v2
// volume. This function manages the secondary engine frontends on the other
// requesting nodes, which connect to the same engine target, and reports the
// nodes the volume is available on.
func (c *VolumeController) reconcileSharedBlockEngineFrontends(v *longhorn.Volume, es map[string]*longhorn.Engine, efs map[string]*longhorn.EngineFrontend) error {
	if !util.IsSharedBlockVolume(v) {
		return nil
	}

	log := getLoggerForVolume(c.logger, v)

	secondaryNodes, err := c.getSharedBlockSecondaryFrontendNodes(v)
	if err != nil {
		return err
	}

	var e *longhorn.Engine
	if len(es) > 0 {
		if e, err = c.ds.PickVolumeCurrentEngine(v, es); err != nil {
			return err
		}
	}
	// Secondary engine frontends only connect to an attached volume whose
	// engine target is exposed.
	engineReady := v.Status.State == longhorn.VolumeStateAttached && !v.Status.FrontendDisabled &&
		e != nil && e.Status.CurrentState == longhorn.InstanceStateRunning && e.Status.StorageIP != "" && e.Status.Port != 0

	existing := map[string]*longhorn.EngineFrontend{}
	// A new secondary engine frontend on a node is only created after the old
	// one there is removed, since both would expose the same device.
	removing := map[string]bool{}
	for _, ef := range efs {
		if ef.Spec.Active {
			continue
		}
		nodeID := ef.Spec.NodeID
		if ef.DeletionTimestamp != nil {
			removing[nodeID] = true
			continue
		}
		// A failed engine frontend is recreated after it is removed.
		if !engineReady || !secondaryNodes[nodeID] || existing[nodeID] != nil || ef.Status.CurrentState == longhorn.InstanceStateError {
			log.WithField("engineFrontend", ef.Name).Infof("Deleting secondary engine frontend on node %v", nodeID)
			ef.Spec.DesireState = longhorn.InstanceStateStopped
			if err := c.deleteEngineFrontend(ef, efs); err != nil {
				return err
			}
			removing[nodeID] = true
			continue
		}
		existing[nodeID] = ef
	}

	if engineReady {
		for nodeID := range secondaryNodes {
			ef := existing[nodeID]
			if ef == nil {
				// A new engine frontend waits for the expansion to complete, so
				// the expansion does not have to catch up with a joining node.
				if removing[nodeID] || v.Status.ExpansionRequired {
					continue
				}
				// An engine frontend handed over as the current one keeps its
				// name, so pick the first free name for the node.
				baseName := types.GenerateSharedBlockEngineFrontendNameForVolume(v.Name, nodeID)
				name := baseName
				for i := 1; efs[name] != nil; i++ {
					name = fmt.Sprintf("%v-%d", baseName, i)
				}
				if ef, err = c.createEngineFrontendWithName(v, e, name, e.Name, nodeID, false); err != nil {
					return err
				}
				efs[ef.Name] = ef
			}
			ef.Spec.NodeID = nodeID
			ef.Spec.VolumeSize = v.Spec.Size
			ef.Spec.Size = v.Spec.Size
			ef.Spec.Frontend = v.Spec.Frontend
			ef.Spec.NvmeTcpNrIoQueues = v.Spec.NvmeTcpNrIoQueues
			ef.Spec.DisableFrontend = false
			ef.Spec.TargetIP = e.Status.StorageIP
			ef.Spec.TargetPort = e.Status.Port
			ef.Spec.EngineName = e.Name
			ef.Spec.DesireState = longhorn.InstanceStateRunning
		}
	}

	var frontendNodeIDs []string
	for _, ef := range efs {
		if ef.DeletionTimestamp == nil && ef.Spec.NodeID != "" && isEngineFrontendReady(ef) {
			frontendNodeIDs = append(frontendNodeIDs, ef.Spec.NodeID)
		}
	}
	sort.Strings(frontendNodeIDs)
	v.Status.FrontendNodeIDs = frontendNodeIDs

	return nil
}

// isSharedBlockPrimaryHandoverPending returns true if the volume attachment
// controller has moved v.Spec.NodeID of an attached shared block volume to
// another node, with the engine pinned to its node by v.Spec.EngineNodeID.
func isSharedBlockPrimaryHandoverPending(v *longhorn.Volume) bool {
	return util.IsSharedBlockVolume(v) && v.Status.State == longhorn.VolumeStateAttached &&
		v.Spec.EngineNodeID != "" && v.Spec.NodeID != "" &&
		v.Status.CurrentNodeID != "" && v.Spec.NodeID != v.Status.CurrentNodeID
}

// processSharedBlockPrimaryHandover makes the secondary engine frontend on
// v.Spec.NodeID the current one once it is ready. Only the Active flags and
// v.Status.CurrentNodeID change, so the engine and the engine frontends keep
// serving IO. It runs before anything picks the current engine frontend and
// always aligns the Active flags with v.Status.CurrentNodeID, so a partially
// persisted handover is completed or reverted on the next sync, even if the
// handover is canceled in between.
func (c *VolumeController) processSharedBlockPrimaryHandover(v *longhorn.Volume, efs map[string]*longhorn.EngineFrontend) error {
	if !util.IsSharedBlockVolume(v) || v.Status.State != longhorn.VolumeStateAttached || v.Status.CurrentNodeID == "" {
		return nil
	}

	if isSharedBlockPrimaryHandoverPending(v) {
		newEF, err := getEngineFrontendForNode(efs, v.Spec.NodeID)
		if err != nil {
			return err
		}
		// An expansion in progress expands the current engine frontend.
		if !v.Status.ExpansionRequired && isEngineFrontendReady(newEF) {
			log := getLoggerForVolume(c.logger, v).WithField("engineFrontend", newEF.Name)
			log.Infof("Handing over shared block volume from node %v to node %v", v.Status.CurrentNodeID, v.Spec.NodeID)
			c.eventRecorder.Eventf(v, corev1.EventTypeNormal, constant.EventReasonSwitchover,
				"shared block volume %v has been handed over from node %v to node %v", v.Name, v.Status.CurrentNodeID, v.Spec.NodeID)
			v.Status.CurrentNodeID = v.Spec.NodeID
		}
	}

	currentEF, err := getEngineFrontendForNode(efs, v.Status.CurrentNodeID)
	if err != nil || currentEF == nil {
		return err
	}
	for _, ef := range efs {
		if ef.DeletionTimestamp == nil {
			ef.Spec.Active = ef == currentEF
		}
	}
	return nil
}

// syncSharedBlockReservation records the NVMe reservation state the engine of a
// shared block volume reports, so the state survives the engine moving to
// another node. A state of an older epoch is from a stale engine and ignored.
func (c *VolumeController) syncSharedBlockReservation(v *longhorn.Volume, es map[string]*longhorn.Engine) error {
	if !util.IsSharedBlockVolume(v) || len(es) == 0 {
		return nil
	}
	e, err := c.ds.PickVolumeCurrentEngine(v, es)
	if err != nil {
		return err
	}
	if e == nil || e.Status.Reservation == nil {
		return nil
	}

	reported := e.Status.Reservation
	recorded := v.Status.Reservation
	if recorded != nil && reported.Epoch < recorded.Epoch {
		return nil
	}

	v.Status.Reservation = reported.DeepCopy()
	return nil
}

// cleanupSharedBlockReservation removes the NVMe reservation state the engine
// of a deleted shared block volume persisted on the node of the latest state.
// It is best effort, since each lifetime of the volume has its own state, so a
// state left behind is never restored to a new volume with the same name, e.g.,
// on a node whose instance manager is not running, or on another node an engine
// ran on before.
func (c *VolumeController) cleanupSharedBlockReservation(v *longhorn.Volume) {
	if !types.IsDataEngineV2(v.Spec.DataEngine) || !util.IsSharedBlockVolume(v) ||
		v.Status.Reservation == nil || v.Status.Reservation.NodeID == "" {
		return
	}
	nodeID := v.Status.Reservation.NodeID
	log := getLoggerForVolume(c.logger, v).WithField("node", nodeID)

	if err := c.cleanupSharedBlockReservationOnNode(v, nodeID); err != nil {
		log.WithError(err).Warn("Failed to clean up the reservation state of the deleted volume")
		return
	}
	log.Info("Cleaned up the reservation state of the deleted volume")
}

func (c *VolumeController) cleanupSharedBlockReservationOnNode(v *longhorn.Volume, nodeID string) error {
	im, err := c.ds.GetRunningInstanceManagerByNodeRO(nodeID, v.Spec.DataEngine)
	if err != nil {
		return err
	}
	client, err := engineapi.NewInstanceManagerClient(im, false)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := client.Close(); closeErr != nil {
			c.logger.WithError(closeErr).Warn("Failed to close instance manager client")
		}
	}()
	return client.EngineInstanceReservationCleanup(v.Spec.DataEngine, v.Name)
}

// syncUnreservedSharedAccessCondition warns that a shared block volume is
// available on multiple nodes without an NVMe reservation held. Longhorn does
// not block the IO then, since applications such as GFS2 and OCFS2 coordinate
// the access through their own lock manager instead. Only the reservations
// persisted through power loss are reported by the engine, which include all
// registered through the kernel block layer.
func (c *VolumeController) syncUnreservedSharedAccessCondition(v *longhorn.Volume) {
	if !util.IsSharedBlockVolume(v) {
		return
	}

	if len(v.Status.FrontendNodeIDs) > 1 && (v.Status.Reservation == nil || v.Status.Reservation.Type == longhorn.VolumeReservationTypeNone) {
		v.Status.Conditions = types.SetConditionAndRecord(v.Status.Conditions,
			longhorn.VolumeConditionTypeUnreservedSharedAccess, longhorn.ConditionStatusTrue,
			longhorn.VolumeConditionReasonNoReservation,
			fmt.Sprintf("Volume is available on nodes %v without an NVMe reservation held, "+
				"so concurrent writes are not protected unless the application coordinates them", v.Status.FrontendNodeIDs),
			c.eventRecorder, v, corev1.EventTypeWarning)
		return
	}
	v.Status.Conditions = types.SetCondition(v.Status.Conditions,
		longhorn.VolumeConditionTypeUnreservedSharedAccess, longhorn.ConditionStatusFalse, "", "")
}

// getSharedBlockSecondaryFrontendNodes returns the nodes other than the node
// of the current engine frontend that request a shared block volume with its
// frontend enabled. The node a pending handover moves to keeps its secondary
// engine frontend until it takes over.
func (c *VolumeController) getSharedBlockSecondaryFrontendNodes(v *longhorn.Volume) (map[string]bool, error) {
	nodes := map[string]bool{}
	if v.Spec.NodeID == "" {
		return nodes, nil
	}
	currentNodeID := v.Status.CurrentNodeID
	if currentNodeID == "" {
		currentNodeID = v.Spec.NodeID
	}

	va, err := c.ds.GetLHVolumeAttachmentByVolumeName(v.Name)
	if err != nil {
		if datastore.ErrorIsNotFound(err) {
			return nodes, nil
		}
		return nil, err
	}

	for _, ticket := range va.Spec.AttachmentTickets {
		if !isWorkloadTicketOfSharedBlockVolume(ticket, v) || ticket.NodeID == "" || ticket.NodeID == currentNodeID {
			continue
		}
		if ticket.Parameters[longhorn.AttachmentParameterDisableFrontend] == longhorn.TrueValue {
			continue
		}
		nodes[ticket.NodeID] = true
	}
	return nodes, nil
}

func (c *VolumeController) getBackupVolumeInfo(v *longhorn.Volume) (string, string, string, error) {
	canonicalBVName, backupName, err := c.getInfoFromBackupURL(v)
	if err != nil {
		return "", "", "", errors.Wrapf(err, "failed to parse backup URL %v for restoring volume %v", v.Spec.FromBackup, v.Name)
	}

	backup, err := c.ds.GetBackupRO(backupName)
	if err != nil {
		return "", "", "", errors.Wrapf(err, "failed to get backup %v for restoring volume %v", backupName, v.Name)
	}

	backupVolume, err := c.ds.GetBackupVolumeByBackupTargetAndVolumeRO(backup.Status.BackupTargetName, canonicalBVName)
	if err != nil {
		return "", "", "", errors.Wrapf(err, "failed to get backup volume %v with backup target %v for restoring volume %v", canonicalBVName, backup.Status.BackupTargetName, v.Name)
	}

	return canonicalBVName, backupVolume.Name, backupName, nil
}

func (c *VolumeController) precheckCreateReplica(replica *longhorn.Replica, replicas map[string]*longhorn.Replica, volume *longhorn.Volume) multierr.MultiError {
	diskCandidates, errs := c.scheduler.FindDiskCandidates(replica, replicas, volume)
	if len(diskCandidates) == 0 {
		if errs == nil {
			errs = multierr.NewMultiError()
		}
		if len(errs) == 0 {
			// If there are no disk candidates and no errors, it means that the scheduler
			// didn't find any disks which might be due to the anti-affinity rules
			errs.Append(longhorn.ErrorReplicaScheduleDiskUnavailable,
				fmt.Errorf("no disk candidates found for replica %v", replica.Name))
		}
		return errs
	}
	// If there are disk candidates, we can create the replica
	return nil
}

func (c *VolumeController) createReplica(replica *longhorn.Replica, v *longhorn.Volume, rs map[string]*longhorn.Replica, isRebuildingReplica bool) error {
	log := getLoggerForVolume(c.logger, v)

	if isRebuildingReplica {
		log.Infof("A new replica %v will be replenished during rebuilding", replica.Name)
		// Prevent this new replica from being reused after rebuilding failure.
		replica.Spec.RebuildRetryCount = scheduler.FailedReplicaMaxRetryCount
	}

	log.WithFields(logrus.Fields{
		"replica":          replica.Name,
		"hardNodeAffinity": replica.Spec.HardNodeAffinity,
	}).Info("Creating new Replica")

	replica, err := c.ds.CreateReplica(replica)
	if err != nil {
		return err
	}
	rs[replica.Name] = replica

	return nil
}

func (c *VolumeController) duplicateReplica(r *longhorn.Replica, v *longhorn.Volume) *longhorn.Replica {
	replica := &longhorn.Replica{
		ObjectMeta: metav1.ObjectMeta{
			Name:            types.GenerateReplicaNameForVolume(r.Spec.VolumeName),
			OwnerReferences: datastore.GetOwnerReferencesForVolume(v),
		},
		Spec: r.DeepCopy().Spec,
	}
	return replica
}

func (c *VolumeController) enqueueVolume(obj interface{}) {
	key, err := controller.KeyFunc(obj)
	if err != nil {
		utilruntime.HandleError(fmt.Errorf("failed to get key for object %#v: %v", obj, err))
		return
	}

	c.queue.Add(key)
}

func (c *VolumeController) enqueueVolumeChange(old, cur interface{}) {
	curV, ok := cur.(*longhorn.Volume)
	if !ok {
		return
	}
	c.enqueueVolume(cur)

	oldV, ok := old.(*longhorn.Volume)
	if !ok {
		return
	}

	// When a source volume becomes attached, enqueue its clone target volumes
	// so they can immediately start the clone operation, or a due clone retry,
	// without waiting for their own periodic reconcile.
	if oldV.Status.State != longhorn.VolumeStateAttached && curV.Status.State == longhorn.VolumeStateAttached {
		cloneVolumes, err := c.ds.ListCloneVolumesBySourceVolumeRO(curV.Name)
		if err == nil {
			for _, v := range cloneVolumes {
				if isCloneTargetCopyInProgress(v) || isCloneRetryDue(v) {
					c.enqueueVolume(v)
				}
			}
		}
	}
}

func (c *VolumeController) enqueueVolumesForInstanceManagerUpgrade(obj interface{}) {
	imu, ok := obj.(*longhorn.InstanceManagerUpgrade)
	if !ok {
		deletedState, ok := obj.(cache.DeletedFinalStateUnknown)
		if !ok {
			return
		}
		imu, ok = deletedState.Obj.(*longhorn.InstanceManagerUpgrade)
		if !ok {
			return
		}
	}

	for volumeName := range imu.Status.PlannedDetachedReplicas {
		volume, err := c.ds.GetVolumeRO(volumeName)
		if err != nil {
			if !datastore.ErrorIsNotFound(err) && !types.ErrorIsNotFound(err) {
				utilruntime.HandleError(errors.Wrapf(err, "failed to get volume %v for instance manager upgrade enqueue", volumeName))
			}
			continue
		}
		c.enqueueVolume(volume)
	}
}

func (c *VolumeController) enqueueVolumeAfter(obj interface{}, duration time.Duration) {
	key, err := controller.KeyFunc(obj)
	if err != nil {
		utilruntime.HandleError(fmt.Errorf("enqueueVolumeAfter: failed to get key for object %#v: %v", obj, err))
		return
	}

	c.queue.AddAfter(key, duration)
}

// enqueueVolumeForShardGroup enqueues the volume that owns the given ShardGroup.
// A ShardGroup maps to exactly one volume, so there is no fan-out.
func (c *VolumeController) enqueueVolumeForShardGroup(obj interface{}) {
	sg, ok := obj.(*longhorn.ShardGroup)
	if !ok {
		deletedState, ok := obj.(cache.DeletedFinalStateUnknown)
		if !ok {
			utilruntime.HandleError(fmt.Errorf("received unexpected obj: %#v", obj))
			return
		}
		sg, ok = deletedState.Obj.(*longhorn.ShardGroup)
		if !ok {
			utilruntime.HandleError(fmt.Errorf("DeletedFinalStateUnknown contained non ShardGroup object: %#v", deletedState.Obj))
			return
		}
	}
	if sg.Spec.VolumeName == "" {
		return
	}
	c.queue.Add(sg.Namespace + "/" + sg.Spec.VolumeName)
}

func (c *VolumeController) enqueueControlleeChange(obj interface{}) {
	if deletedState, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = deletedState.Obj
	}

	metaObj, err := meta.Accessor(obj)
	if err != nil {
		c.logger.WithError(err).Warnf("failed to convert obj %v to metav1.Object", obj)
		return
	}
	ownerRefs := metaObj.GetOwnerReferences()
	for _, ref := range ownerRefs {
		namespace := metaObj.GetNamespace()
		c.ResolveRefAndEnqueue(namespace, &ref)
		return
	}
}

func (c *VolumeController) ResolveRefAndEnqueue(namespace string, ref *metav1.OwnerReference) {
	if ref.Kind != types.LonghornKindVolume {
		// TODO: Will stop checking this wrong reference kind after all Longhorn components having used the new kinds
		if ref.Kind != ownerKindVolume {
			return
		}
	}
	volume, err := c.ds.GetVolumeRO(ref.Name)
	if err != nil {
		return
	}
	if volume.UID != ref.UID {
		// The controller we found with this Name is not the same one that the
		// OwnerRef points to.
		return
	}
	c.enqueueVolume(volume)
}

// generateRecurringJobName uses a new name to create a new recurring job that original name exists but configuration is different
// or find a recreated recurring job name that had been restored and configuration is the same
func generateRecurringJobName(log *logrus.Entry, ds *datastore.DataStore, job *longhorn.VolumeRecurringJobInfo) (string, string, error) {
	// reuse restored recurring job that RecurringJobSpec is the same.
	allRecurringJobs, err := ds.ListRecurringJobsRO()
	if err != nil {
		log.WithError(err).Warn("Failed to list all recurring jobs")
		return "", "", err
	}
	for existJobName, existJob := range allRecurringJobs {
		if !strings.HasPrefix(existJobName, types.VolumeRecurringJobRestorePrefix) {
			continue
		}
		job.JobSpec.Name = existJob.Spec.Name
		if reflect.DeepEqual(existJob.Spec, job.JobSpec) {
			return "", existJobName, nil
		}
	}

	// generateJobName returns a name that contains prefix and 16 random characters
	generateJobName := func(prefix string) string {
		return prefix + util.RandomID() + util.RandomID()
	}

	newJobName := generateJobName(types.VolumeRecurringJobRestorePrefix)
	job.JobSpec.Name = newJobName

	return newJobName, "", nil
}

// restoreVolumeRecurringJobLabel label restored recurring jobs/groups from the backup target when doing a backup restoration
func restoreVolumeRecurringJobLabel(v *longhorn.Volume, jobName string, job *longhorn.VolumeRecurringJobInfo) error {
	// set Volume recurring jobs/groups
	if job.FromJob {
		labelKey := types.GetRecurringJobLabelKey(types.LonghornLabelRecurringJob, jobName)
		// enable recurring jobs
		v.Labels[labelKey] = types.LonghornLabelValueEnabled
	}
	for _, groupName := range job.FromGroup {
		groupLabelKey := types.GetRecurringJobLabelKey(types.LonghornLabelRecurringJobGroup, groupName)
		// enable recurring groups
		v.Labels[groupLabelKey] = types.LonghornLabelValueEnabled
	}

	return nil
}

// createRecurringJobNotExist add recurring jobs and group back to a restoring volume and create recurring jobs if not exist
func createRecurringJobNotExist(log *logrus.Entry, ds *datastore.DataStore, v *longhorn.Volume, jobName string, job *longhorn.VolumeRecurringJobInfo) (string, error) {
	if existingJob, err := ds.GetRecurringJobRO(jobName); err != nil {
		if !apierrors.IsNotFound(err) {
			return "", errors.Wrapf(err, "failed to get the recurring job %v", jobName)
		}
	} else if !reflect.DeepEqual(existingJob.Spec, job.JobSpec) {
		// create a new recurring job if job name is used and configuration is different.
		newJobName, existJobName, err := generateRecurringJobName(log, ds, job)
		if err != nil {
			return "", errors.Wrapf(err, "failed to create a new recurring job %v", jobName)
		}
		if existJobName != "" {
			return existJobName, nil
		}
		jobName = newJobName
	} else {
		return jobName, nil
	}

	// create the recurring job if not exist
	log.Infof("Creating the recurring job %v when restoring recurring jobs", jobName)
	if _, err := ds.CreateRecurringJob(&longhorn.RecurringJob{ObjectMeta: metav1.ObjectMeta{Name: jobName}, Spec: job.JobSpec}); err != nil {
		return "", errors.Wrapf(err, "failed to create a recurring job %v", jobName)
	}

	return jobName, nil
}

// restoreVolumeRecurringJobs create recurring jobs/groups from the backup volume when restoring from a backup, except for the DR volume
func (c *VolumeController) restoreVolumeRecurringJobs(v *longhorn.Volume) error {
	log := getLoggerForVolume(c.logger, v)

	backupVolumeRecurringJobsInfo := make(map[string]longhorn.VolumeRecurringJobInfo)
	btName := v.Spec.BackupTargetName

	volName, exist := v.Labels[types.LonghornLabelBackupVolume]
	if !exist {
		log.Warn("Failed to find the backup volume label")
		return nil
	}

	bv, err := c.ds.GetBackupVolumeByBackupTargetAndVolumeRO(btName, volName)
	if err != nil {
		return errors.Wrapf(err, "failed to get the backup volume %v of the backup target %s info", volName, btName)
	}

	volumeRecurringJobInfoStr, exist := bv.Status.Labels[types.VolumeRecurringJobInfoLabel]
	if !exist {
		return nil
	}

	if err := json.Unmarshal([]byte(volumeRecurringJobInfoStr), &backupVolumeRecurringJobsInfo); err != nil {
		return errors.Wrapf(err, "failed to unmarshal information of volume recurring jobs, backup volume %v of the backup target %s", volName, btName)
	}

	for jobName, job := range backupVolumeRecurringJobsInfo {
		if job.JobSpec.Groups == nil {
			job.JobSpec.Groups = []string{}
		}
		if job.JobSpec.Labels == nil {
			job.JobSpec.Labels = map[string]string{}
		}
		if job.JobSpec.Parameters == nil {
			job.JobSpec.Parameters = map[string]string{}
		}
		if jobName, err = createRecurringJobNotExist(log, c.ds, v, jobName, &job); err != nil {
			return err
		}
		if err = restoreVolumeRecurringJobLabel(v, jobName, &job); err != nil {
			return err
		}
	}

	return nil
}

// shouldRestoreRecurringJobs check if it needs to restore recurring jobs/groups before a backup restoration
func (c *VolumeController) shouldRestoreRecurringJobs(v *longhorn.Volume) bool {
	if v.Spec.FromBackup == "" || v.Spec.Standby || v.Status.RestoreInitiated {
		return false
	}

	if v.Spec.RestoreVolumeRecurringJob == longhorn.RestoreVolumeRecurringJobEnabled {
		return true
	}

	if v.Spec.RestoreVolumeRecurringJob == longhorn.RestoreVolumeRecurringJobDisabled {
		return false
	}

	// Avoid recurring job restoration overrides the new recurring jobs added by users.
	existingJobs := datastore.MarshalLabelToVolumeRecurringJob(v.Labels)
	for jobName, job := range existingJobs {
		if !job.IsGroup || jobName != longhorn.RecurringJobGroupDefault {
			c.logger.Warn("User already specified recurring jobs for this volume, cannot continue restoring recurring jobs from the backup volume labels")
			return false
		}
	}

	restoringRecurringJobs, err := c.ds.GetSettingAsBool(types.SettingNameRestoreVolumeRecurringJobs)
	if err != nil {
		c.logger.WithError(err).Warnf("Failed to get %v setting", types.SettingNameRestoreVolumeRecurringJobs)
	}

	return restoringRecurringJobs
}

func (c *VolumeController) updateRecurringJobs(v *longhorn.Volume) (err error) {
	defer func() {
		err = errors.Wrapf(err, "failed to update recurring jobs for %v", v.Name)
	}()

	existingVolume := v.DeepCopy()

	if err := c.syncPVCRecurringJobLabels(v); err != nil {
		return errors.Wrapf(err, "failed attempting to sync PVC recurring job labels from Volume %v", v.Name)
	}

	if err = datastore.FixupRecurringJob(v); err != nil {
		return err
	}

	// DR volume will not restore volume recurring jobs/groups configuration.
	if c.shouldRestoreRecurringJobs(v) {
		if err := c.restoreVolumeRecurringJobs(v); err != nil {
			c.logger.WithError(err).Warn("Failed to restore the volume recurring jobs/groups")
		}
	}

	if err == nil && !reflect.DeepEqual(existingVolume.Labels, v.Labels) {
		_, err = c.ds.UpdateVolume(v)
	}

	return nil
}

func (c *VolumeController) syncPVCRecurringJobLabels(volume *longhorn.Volume) error {
	kubeStatus := volume.Status.KubernetesStatus
	if kubeStatus.PVCName == "" || kubeStatus.LastPVCRefAt != "" {
		return nil
	}

	pvc, err := c.ds.GetPersistentVolumeClaim(kubeStatus.Namespace, kubeStatus.PVCName)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	}

	hasSourceLabel, err := hasRecurringJobSourceLabel(pvc)
	if err != nil {
		return errors.Wrapf(err, "failed to check recurring job source")
	}

	if !hasSourceLabel {
		c.logger.Debugf("Ignoring recurring job labels on Volume %v PVC %v due to missing source label", volume.Name, pvc.Name)

		return nil
	}

	if err := syncRecurringJobLabelsToTargetResource(types.LonghornKindVolume, volume, pvc, c.logger); err != nil {
		return errors.Wrapf(err, "failed to sync recurring job labels from PVC %v to Volume %v", pvc.Name, volume.Name)
	}
	return nil
}

func (c *VolumeController) getEngineImageRO(image string) (*longhorn.EngineImage, error) {
	name := types.GetEngineImageChecksumName(image)
	ei, err := c.ds.GetEngineImageRO(name)
	if err != nil {
		return nil, errors.Wrapf(err, "unable to get engine image %v", image)
	}
	return ei, nil
}

func (c *VolumeController) getCurrentEngineAndCleanupOthers(v *longhorn.Volume, es map[string]*longhorn.Engine) (current *longhorn.Engine, err error) {
	defer func() {
		err = errors.Wrapf(err, "failed to clean up the extra engines for %v", v.Name)
	}()
	current, extras, err := datastore.GetCurrentEngineAndExtras(v, es)
	if err != nil {
		return nil, err
	}

	for _, extra := range extras {
		if extra.DeletionTimestamp == nil {
			// For v2, set DesireState=Stopped before deletion so the engine
			// controller's deletion handler (ReconcileInstanceState) does not
			// re-create the SPDK instance while it is being torn down.
			if types.IsDataEngineV2(v.Spec.DataEngine) {
				extra.Spec.DesireState = longhorn.InstanceStateStopped
				extra.Spec.NodeID = ""
			}
			if err := c.deleteEngine(extra, es); err != nil {
				return nil, err
			}
		}
	}
	current.Spec.Active = true
	return current, nil
}

func (c *VolumeController) createAndStartMatchingReplicas(v *longhorn.Volume,
	rs, pathToOldRs, pathToNewRs map[string]*longhorn.Replica,
	fixupFunc func(r *longhorn.Replica, obj string), obj string) error {
	log := getLoggerForVolume(c.logger, v)
	if types.IsDataEngineV2(v.Spec.DataEngine) {
		for path, r := range pathToOldRs {
			if pathToNewRs[path] != nil {
				continue
			}
			fixupFunc(r, obj)
			rs[r.Name] = r
			pathToNewRs[path] = r
		}
		return nil
	}

	for path, r := range pathToOldRs {
		if pathToNewRs[path] != nil {
			continue
		}
		if r.Spec.FailedAt != "" {
			log.Infof("skip duplicating failed replica %v for migration", r.Name)
			continue
		}
		clone := c.duplicateReplica(r, v)

		// the chosen old replicas are confirmed to be healthy, hence reset the failure timestamps
		clone.Spec.FailedAt = ""
		clone.Spec.LastFailedAt = ""

		clone.Spec.DesireState = longhorn.InstanceStateRunning
		clone.Spec.Active = false
		fixupFunc(clone, obj)
		newReplica, err := c.ds.CreateReplica(clone)
		if err != nil {
			return errors.Wrapf(err, "failed to create matching replica %v for volume %v", clone.Name, v.Name)
		}
		log.Infof("Cloned a new matching replica %v from %v", newReplica.Name, r.Name)
		pathToNewRs[path] = newReplica
		rs[newReplica.Name] = newReplica
	}
	return nil
}

// deleteExtraInvalidMigrationReplicas selects one replica for each path and delete the rests.
//
//	Notice that the selected replica may not be valid.
//	Returning invalid replicas (with deletion timestamp set) for some paths helps inform the caller that it should wait for the existing invalid replicas completely disappearing before creating a new one.
func (c *VolumeController) deleteExtraInvalidMigrationReplicas(rs, pathToOldRs map[string]*longhorn.Replica, pathToNewRLists map[string][]*longhorn.Replica, v *longhorn.Volume) (map[string]*longhorn.Replica, error) {
	migrationReplicas := make(map[string]*longhorn.Replica)
	for path, rList := range pathToNewRLists {
		sort.Slice(rList, func(i, j int) bool {
			return rList[i].Name < rList[j].Name
		})
		var chosenReplica *longhorn.Replica
		isChosenReplicaValid, isChosenReplicaRunning := false, false
		removedReplicaMap := make(map[string]bool)
		for _, r := range rList {
			isReplicaValid := isReplicaValidForMigration(pathToOldRs[path], r)
			if chosenReplica == nil {
				chosenReplica = r
				isChosenReplicaValid = isReplicaValid
				isChosenReplicaRunning = r.Status.CurrentState == longhorn.InstanceStateRunning
			}

			if isReplicaValid {
				if !isChosenReplicaValid { // prefer a valid new replica
					chosenReplica = r
					isChosenReplicaValid = true
					isChosenReplicaRunning = r.Status.CurrentState == longhorn.InstanceStateRunning
				} else {
					if !isChosenReplicaRunning && r.Status.CurrentState == longhorn.InstanceStateRunning { // when both are valid, prefer a running replica
						chosenReplica = r
						isChosenReplicaValid = true
						isChosenReplicaRunning = true
					}
				}
			} else { // for invalid replicas, do cleanup immediately
				c.logger.Infof("Cleaning up the invalid migration replica %v (data engine %v) since it is state %s, or it is last failed at %s, or there is no matching old replica in path %v", r.Name, v.Spec.DataEngine, r.Status.CurrentState, r.Spec.LastFailedAt, path)
				if err := c.migrationReplicaCleanup(r, rs, v.Spec.DataEngine); err != nil {
					return nil, err
				}
				removedReplicaMap[r.Name] = true
			}
		}

		// Even if there are multiple valid or running migration replicas, we still need to clean up the extra ones.
		// Otherwise, those extra replicas for the same path would lead to the mismatching between migration replica list and the old replica list, then cause the migration engine restart.
		for _, r := range rList {
			if !removedReplicaMap[r.Name] && r.Name != chosenReplica.Name {
				c.logger.Infof("Cleaning up the extra migration replica %v (data engine %v) since another migration replica %v is chosen for path %v", r.Name, v.Spec.DataEngine, chosenReplica.Name, path)
				if err := c.migrationReplicaCleanup(r, rs, v.Spec.DataEngine); err != nil {
					return nil, err
				}
			}
		}

		if chosenReplica != nil {
			migrationReplicas[path] = chosenReplica
		}
	}

	return migrationReplicas, nil
}

// isReplicaValidForMigration checks whether a new replica is considered valid if:
//  1. it is not being deleted;
//  2. its desired state is `running`;
//  3. it has not failed to start. During migration, we always delete failed replicas and create new ones, rather than rebuilding them.
func isReplicaValidForMigration(oldR, newR *longhorn.Replica) bool {
	matchTheOldReplica := oldR != nil && newR.Spec.DesireState == oldR.Spec.DesireState
	return matchTheOldReplica &&
		newR.DeletionTimestamp == nil && newR.Spec.DesireState == longhorn.InstanceStateRunning &&
		newR.Status.CurrentState != longhorn.InstanceStateError && newR.Status.CurrentState != longhorn.InstanceStateUnknown && newR.Status.CurrentState != longhorn.InstanceStateStopping &&
		newR.Spec.FailedAt == ""
}

func (c *VolumeController) migrationReplicaCleanup(r *longhorn.Replica, rs map[string]*longhorn.Replica, dataEngineType longhorn.DataEngineType) error {
	if types.IsDataEngineV1(dataEngineType) {
		if err := c.deleteReplica(r, rs); err != nil {
			return errors.Wrapf(err, "failed to delete migration replica %v", r.Name)
		}
	} else {
		r.Spec.MigrationEngineName = ""
	}
	return nil
}

func (c *VolumeController) switchActiveReplicas(rs map[string]*longhorn.Replica,
	activeCondFunc func(r *longhorn.Replica, obj string) bool, obj string) {

	// Deletion of an active replica will trigger the cleanup process to
	// delete the volume data on the disk.
	// Set `active` at last to prevent data loss
	for _, r := range rs {
		if r.Spec.Active != activeCondFunc(r, obj) {
			logrus.Infof("Switching replica %v active state from %v to %v due to %v", r.Name, r.Spec.Active, !r.Spec.Active, obj)
			r.Spec.Active = !r.Spec.Active
		}
	}
}

// cleanupMigrationEngineFrontends deletes the extra engine frontends of a v2 volume when its migration is confirmed or
// rolled back, and returns true until they are gone. Deleting the extra engine first removes the NVMe-oF target under a
// connected initiator, and the kernel then retries the connection until ctrl_loss_tmo.
// Ref: https://github.com/longhorn/longhorn/issues/14817
func (c *VolumeController) cleanupMigrationEngineFrontends(v *longhorn.Volume, efs map[string]*longhorn.EngineFrontend, log *logrus.Entry) (waiting bool, err error) {
	if !types.IsDataEngineV2(v.Spec.DataEngine) || len(efs) < 2 {
		return false, nil
	}

	for _, ef := range efs {
		if ef.DeletionTimestamp != nil {
			waiting = true
		}
	}
	// Spec.NodeID is the target node after a confirmation and the source node after a rollback.
	// v.Status.CurrentNodeID is not switched yet at this point.
	nodeID := v.Spec.NodeID
	if nodeID == "" {
		nodeID = v.Status.CurrentNodeID
	}
	current, err := getEngineFrontendForNode(efs, nodeID)
	if err != nil || current == nil {
		return waiting, err
	}

	for _, ef := range efs {
		if ef == current || ef.DeletionTimestamp != nil {
			continue
		}
		ef.Spec.Active = false
		ef.Spec.DesireState = longhorn.InstanceStateStopped
		ef.Spec.NodeID = ""
		if err := c.deleteEngineFrontend(ef, efs); err != nil {
			return false, err
		}
		log.Infof("Removing extra engine frontend %v before the extra engine, the current engine frontend is %v", ef.Name, current.Name)
		waiting = true
	}
	return waiting, nil
}

// processMigration returns waiting=true while the extra engine frontends of a finished migration are being removed. The
// caller must stop the sync then: the volume status and the active engine are not switched yet, so the rest of the sync
// would point the remaining engine frontend to the engine that is about to be deleted.
func (c *VolumeController) processMigration(v *longhorn.Volume, es map[string]*longhorn.Engine, rs map[string]*longhorn.Replica, efs map[string]*longhorn.EngineFrontend) (waiting bool, err error) {
	defer func() {
		err = errors.Wrapf(err, "failed to process migration for %v", v.Name)
	}()

	if !util.IsMigratableVolume(v) {
		return false, nil
	}

	log := getLoggerForVolume(c.logger, v).WithField("migrationNodeID", v.Spec.MigrationNodeID)

	// cannot process migrate when upgrading
	if isV1VolumeUpgrading(v) {
		log.Warn("Skip the migration processing since the volume is being upgraded")
		return false, nil
	}

	if v.Spec.MigrationNodeID == "" {
		// The volume attachment controller has stopped the migration (if one was ever started). We must clean up any
		// extra engines/replicas and leave the volume in a "good" state.

		// The only time there should be more then one engines is when we are migrating. If there are more then one and
		// we no longer have a MigrationNodeID set we can cleanup the extra engine.
		if len(es) < 2 && len(efs) < 2 && v.Status.CurrentMigrationNodeID == "" {
			return false, nil // There is nothing to do.
		}

		if waiting, err := c.cleanupMigrationEngineFrontends(v, efs, log); err != nil || waiting {
			return waiting, err
		}

		// The volume is no longer attached or should no longer be attached. We will clean up the migration below by
		// removing the extra engine and replicas. Warn the user.
		if v.Spec.NodeID == "" || v.Status.CurrentNodeID == "" {
			msg := ("Volume migration failed unexpectedly; detach volume from extra node to resume")
			c.eventRecorder.Event(v, corev1.EventTypeWarning, constant.EventReasonMigrationFailed, msg)
		}

		// This is a migration confirmation. We need to switch the CurrentNodeID to NodeID so that currentEngine becomes
		// the migration engine.
		if v.Spec.NodeID != "" && v.Status.CurrentNodeID != v.Spec.NodeID {
			log.Infof("Volume migration complete switching current node id from %v to %v", v.Status.CurrentNodeID, v.Spec.NodeID)
			v.Status.CurrentNodeID = v.Spec.NodeID
			// For v2, also update CurrentEngineNodeID so that
			// GetNewCurrentEngineAndExtras does not match both old and new
			// engines (old matches CurrentEngineNodeID, new matches NodeID).
			if types.IsDataEngineV2(v.Spec.DataEngine) {
				v.Status.CurrentEngineNodeID = v.Spec.NodeID
			}
		}

		// The latest current engine is based on the multiple node related fields of the volume and the NodeID of all
		// engines. If the new engine matches, it means a migration confirmation then it's time to remove the old
		// engine. If the old engine matches, it means a migration rollback hence cleaning up the migration engine is
		// required.
		currentEngine, extras, err := datastore.GetNewCurrentEngineAndExtras(v, es)
		if err != nil {
			log.WithError(err).Warn("Failed to finalize the migration")
			return false, nil
		}
		// The cleanup can be done only after the new current engine is found.
		for i := range extras {
			e := extras[i]
			if e.DeletionTimestamp == nil {
				// For v2, set DesireState=Stopped before deletion so the engine
				// controller's deletion handler (ReconcileInstanceState) does not
				// re-create the SPDK instance while it is being torn down.
				if types.IsDataEngineV2(v.Spec.DataEngine) {
					e.Spec.DesireState = longhorn.InstanceStateStopped
					e.Spec.NodeID = ""
				}
				if err := c.deleteEngine(e, es); err != nil {
					return false, err
				}
				log.Infof("Removing extra engine %v after switching the current engine to %v", e.Name, currentEngine.Name)
			}
		}

		currentEngine.Spec.Active = true

		if types.IsDataEngineV2(v.Spec.DataEngine) && len(efs) > 0 {
			// Use node-based detection (not Active-flag based) because the
			// Active flag of the migration EF is still false at this point.
			// v.Status.CurrentNodeID was already switched to the migration
			// node above, so GetNewCurrentEngineFrontendAndExtras correctly
			// picks the migration EF on the new node as the current one.
			// The extra EFs are already gone, see cleanupMigrationEngineFrontends.
			currentEngineFrontend, _, err := datastore.GetNewCurrentEngineFrontendAndExtras(v, efs)
			if err != nil {
				log.WithError(err).Warn("Failed to finalize the migration engine frontend state")
			} else {
				currentEngineFrontend.Spec.Active = true
			}
		}

		// cleanupCorruptedOrStaleReplicas() will take care of old replicas
		if types.IsDataEngineV1(v.Spec.DataEngine) {
			c.switchActiveReplicas(rs, func(r *longhorn.Replica, engineName string) bool {
				return r.Spec.EngineName == engineName && r.Spec.HealthyAt != ""
			}, currentEngine.Name)
		} else {
			for _, r := range rs {
				r.Spec.MigrationEngineName = ""
				r.Spec.EngineName = currentEngine.Name
			}
		}

		// migration rollback or confirmation finished
		v.Status.CurrentMigrationNodeID = ""

		return false, nil
	}

	// Only enter the migration flow when the volume is attached and running. Otherwise, the volume attachment
	// controller will detach the volume soon and not reattach it until we resolve the migration above.
	if v.Spec.NodeID == "" || v.Status.CurrentNodeID == "" || len(es) == 0 {
		return false, nil
	}
	if v.Status.Robustness != longhorn.VolumeRobustnessDegraded && v.Status.Robustness != longhorn.VolumeRobustnessHealthy {
		log.Warnf("Skip the migration processing since the volume current robustness is %v", v.Status.Robustness)
		return false, nil
	}

	// init the volume migration
	if v.Status.CurrentMigrationNodeID == "" {
		v.Status.CurrentMigrationNodeID = v.Spec.MigrationNodeID
	}

	revertRequired := false
	defer func() {
		if !revertRequired {
			return
		}

		log.Warnf("Cleaning up the migration engine and all migration replicas to revert migration")

		currentEngine, err2 := c.getCurrentEngineAndCleanupOthers(v, es)
		if err2 != nil {
			err = errors.Wrapf(err, "failed to get the current engine and clean up others during the migration revert: %v", err2)
			return
		}

		if types.IsDataEngineV1(v.Spec.DataEngine) {
			for _, r := range rs {
				if r.Spec.EngineName == currentEngine.Name {
					continue
				}
				if err2 := c.deleteReplica(r, rs); err2 != nil {
					err = errors.Wrapf(err, "failed to delete the migration replica %v during the migration revert: %v", r.Name, err2)
					return
				}
			}
		} else {
			for _, r := range rs {
				r.Spec.MigrationEngineName = ""
			}
		}

		if types.IsDataEngineV2(v.Spec.DataEngine) && len(efs) > 0 {
			currentEF, extraEngineFrontends, err2 := datastore.GetCurrentEngineFrontendAndExtras(v, efs)
			if err2 != nil {
				err = errors.Wrapf(err, "failed to get current engine frontend during the migration revert: %v", err2)
				return
			}
			currentEF.Spec.Active = true
			for _, ef := range extraEngineFrontends {
				if ef.DeletionTimestamp != nil {
					continue
				}
				// Stop the migration EF before deleting so the EF controller's
				// deletion path does not race with DesireState=Running:
				// without this, ReconcileInstanceState in the deletion path
				// could see DesireState=Running + CurrentState=Stopped and
				// re-create the instance instead of removing the finalizer.
				ef.Spec.Active = false
				ef.Spec.DesireState = longhorn.InstanceStateStopped
				ef.Spec.NodeID = ""
				if err2 := c.deleteEngineFrontend(ef, efs); err2 != nil {
					err = errors.Wrapf(err, "failed to delete the migration engine frontend %v during the migration revert: %v", ef.Name, err2)
					return
				}
			}
		}
	}()

	currentEngine, extras, err := datastore.PickAndPromoteCurrentEngine(v, es)
	if err != nil {
		return false, err
	}

	if currentEngine.Status.CurrentState != longhorn.InstanceStateRunning {
		revertRequired = true
		log.Warnf("Need to revert the migration since the current engine %v is state %v", currentEngine.Name, currentEngine.Status.CurrentState)
		return false, nil
	}

	var availableEngines int
	var migrationEngine *longhorn.Engine
	for _, extra := range extras {
		if extra.DeletionTimestamp != nil {
			continue
		}

		// a valid migration engine is either a newly created engine that hasn't been assigned a node yet
		// or an existing engine that is running on the migration node, any additional extra engines would be unexpected.
		availableEngines++
		isValidMigrationEngine := extra.Spec.NodeID == "" || extra.Spec.NodeID == v.Spec.MigrationNodeID
		if isValidMigrationEngine {
			migrationEngine = extra
		}
	}

	// verify that we are in a valid state for migration
	// we only consider engines without a deletion timestamp as candidates for the migration engine
	unexpectedEngineCount := availableEngines > 1
	invalidMigrationEngine := availableEngines > 0 && migrationEngine == nil
	if unexpectedEngineCount || invalidMigrationEngine {
		revertRequired = true
		log.Warnf("Unexpected state for migration, current engine count %v has invalid migration engine %v",
			len(es), invalidMigrationEngine)
		return false, nil
	}

	if migrationEngine == nil {
		migrationEngine, err = c.createEngine(v, currentEngine.Name)
		if err != nil {
			return false, err
		}
		es[migrationEngine.Name] = migrationEngine
	}

	log = log.WithField("migrationEngine", migrationEngine.Name)

	var migrationEngineFrontend *longhorn.EngineFrontend
	if types.IsDataEngineV2(v.Spec.DataEngine) {
		if migrationEngineFrontend, err = getEngineFrontendForNode(efs, v.Spec.MigrationNodeID); err != nil {
			return false, err
		}
	}

	ready := false
	if ready, revertRequired, err = c.prepareReplicasAndEngineForTargetNode(v, v.Spec.MigrationNodeID, currentEngine, migrationEngine, migrationEngineFrontend, rs); err != nil {
		return false, err
	}
	if !ready || revertRequired {
		return false, nil
	}

	if types.IsDataEngineV2(v.Spec.DataEngine) {
		if migrationEngineFrontend == nil {
			currentEngineFrontend, err := pickCurrentEngineFrontend(v, efs)
			if err != nil {
				return false, err
			}
			currentEngineFrontendName := ""
			if currentEngineFrontend != nil {
				currentEngineFrontendName = currentEngineFrontend.Name
			}
			migrationEngineFrontend, err = c.createEngineFrontend(v, migrationEngine, currentEngineFrontendName, migrationEngine.Name, v.Spec.MigrationNodeID)
			if err != nil {
				return false, err
			}
			efs[migrationEngineFrontend.Name] = migrationEngineFrontend
		}

		migrationEngineFrontend.Spec.VolumeSize = v.Spec.Size
		migrationEngineFrontend.Spec.Size = v.Spec.Size
		migrationEngineFrontend.Spec.NodeID = v.Spec.MigrationNodeID
		migrationEngineFrontend.Spec.Frontend = v.Spec.Frontend
		migrationEngineFrontend.Spec.UblkQueueDepth = v.Spec.UblkQueueDepth
		migrationEngineFrontend.Spec.UblkNumberOfQueue = v.Spec.UblkNumberOfQueue
		migrationEngineFrontend.Spec.DisableFrontend = v.Status.FrontendDisabled
		migrationEngineFrontend.Spec.EngineName = migrationEngine.Name
		if migrationEngine.Status.CurrentState == longhorn.InstanceStateRunning && migrationEngine.Status.IP != "" {
			if migrationEngine.Status.Port != 0 && migrationEngine.Status.StorageIP != "" {
				migrationEngineFrontend.Spec.TargetIP = migrationEngine.Status.StorageIP
				migrationEngineFrontend.Spec.TargetPort = migrationEngine.Status.Port
			}
			migrationEngineFrontend.Spec.DesireState = longhorn.InstanceStateRunning
		}
		if migrationEngineFrontend.Spec.DesireState != longhorn.InstanceStateRunning ||
			!isEngineFrontendReady(migrationEngineFrontend) ||
			(isEngineFrontendTargetInitialized(migrationEngineFrontend.Spec.TargetIP, migrationEngineFrontend.Spec.TargetPort) &&
				(migrationEngineFrontend.Status.TargetIP != migrationEngineFrontend.Spec.TargetIP ||
					migrationEngineFrontend.Status.TargetPort != migrationEngineFrontend.Spec.TargetPort)) {
			log.WithField("migrationEngineFrontend", migrationEngineFrontend.Name).
				Info("Volume migration engine frontend is not ready yet")
			return false, nil
		}
	}

	log.Info("Volume migration engine is ready")
	return false, nil
}

func (c *VolumeController) processEngineSwitchover(v *longhorn.Volume, es map[string]*longhorn.Engine, rs map[string]*longhorn.Replica, efs map[string]*longhorn.EngineFrontend) (err error) {
	defer func() {
		err = errors.Wrapf(err, "failed to process engine switchover for %v", v.Name)
	}()

	if !types.IsDataEngineV2(v.Spec.DataEngine) {
		v.Status.SwitchoverState = longhorn.VolumeSwitchoverStateEmpty
		return nil
	}

	// A shared block volume keeps its single engine on the node it was first
	// attached to: the engine frontends on the other nodes would all have to
	// switch over together, which is not supported yet. The engine node is
	// still recorded, since v.Status.CurrentNodeID moves away from it on a
	// primary frontend handover.
	if util.IsSharedBlockVolume(v) {
		v.Status.SwitchoverState = longhorn.VolumeSwitchoverStateEmpty
		currentEngine, err := c.ds.PickVolumeCurrentEngine(v, es)
		if err != nil {
			return err
		}
		if currentEngine != nil && currentEngine.Spec.NodeID != "" {
			v.Status.CurrentEngineNodeID = currentEngine.Spec.NodeID
		}
		return nil
	}

	// Skip engine switchover when a migration is in progress.
	// processMigration manages the extra (migration) engine in that case;
	// processEngineSwitchover's cleanup branch would incorrectly delete it.
	if util.IsMigratableVolume(v) && (v.Spec.MigrationNodeID != "" || v.Status.CurrentMigrationNodeID != "") {
		return nil
	}

	targetNodeID := v.Spec.EngineNodeID
	if targetNodeID == "" {
		targetNodeID = v.Spec.NodeID
	}

	if targetNodeID == "" || v.Status.CurrentNodeID == "" || len(es) == 0 {
		return nil
	}

	// Re-sync from the selected current engine, including an inactive target
	// recovered after the old engine was deleted. The deferred engine update
	// can conflict after deletion succeeds, leaving both Active and the volume
	// status stale. Resume finalization of that target instead of treating it
	// as the source of another switchover.
	currentEngine, extras, err := datastore.GetCurrentEngineAndExtras(v, es)
	if err != nil {
		return err
	}
	if currentEngine.Spec.NodeID != "" {
		v.Status.CurrentEngineNodeID = currentEngine.Spec.NodeID
	}
	if v.Status.CurrentEngineNodeID == "" {
		v.Status.CurrentEngineNodeID = targetNodeID
	}

	log := getLoggerForVolume(c.logger, v).WithFields(logrus.Fields{"engineNodeID": targetNodeID, "currentEngineNodeID": v.Status.CurrentEngineNodeID})

	if targetNodeID == v.Status.CurrentEngineNodeID {
		// No switchover in progress (or switchover already completed).
		// Only need to cleanup extra engines from a previous engine switchover.
		// Finish promotion even if the old engine has already disappeared.
		// Replica updates may also need retrying after a partial finalization.
		hasExtraEngines := len(es) > 1
		for i := range extras {
			e := extras[i]
			if e.DeletionTimestamp == nil {
				e.Spec.DesireState = longhorn.InstanceStateStopped
				e.Spec.NodeID = ""
				if err := c.deleteEngine(e, es); err != nil {
					return err
				}
				log.Infof("Removing extra engine %v after switching the current engine to %v", e.Name, currentEngine.Name)
			}
		}

		currentEngine.Spec.Active = true

		for _, r := range rs {
			r.Spec.MigrationEngineName = ""
			r.Spec.EngineName = currentEngine.Name
		}

		v.Status.SwitchoverState = longhorn.VolumeSwitchoverStateFinalizing
		if !hasExtraEngines {
			v.Status.SwitchoverState = longhorn.VolumeSwitchoverStateEmpty
		}
		return nil
	}

	if v.Status.Robustness != longhorn.VolumeRobustnessDegraded && v.Status.Robustness != longhorn.VolumeRobustnessHealthy {
		log.Warnf("Skip the engine switchover processing since the volume current robustness is %v", v.Status.Robustness)
		return nil
	}

	revertRequired := false
	defer func() {
		if !revertRequired {
			return
		}

		v.Status.SwitchoverState = longhorn.VolumeSwitchoverStateReverting
		log.Warnf("Cleaning up the migration engine and all migration replicas to revert engine switchover")

		currentEngine, err2 := c.getCurrentEngineAndCleanupOthers(v, es)
		if err2 != nil {
			err = errors.Wrapf(err, "failed to get the current engine and clean up others during the engine switchover revert: %v", err2)
			return
		}

		// Restore the current EngineFrontend to point back to the current
		// (old) engine so the EF controller can switch the data path back.
		// Also stop any extra (migration) EFs that may still be running.
		currentEF, extraEFs, err3 := datastore.GetCurrentEngineFrontendAndExtras(v, efs)
		if err3 != nil {
			log.WithError(err3).Warn("Failed to pick current engine frontend during switchover revert")
		}
		for _, ef := range extraEFs {
			// Stop non-current EFs so the EF controller's deletion path
			// does not race with DesireState=Running when
			// getCurrentEngineAndCleanupOthers deletes the migration engine.
			if ef.DeletionTimestamp == nil {
				ef.Spec.DesireState = longhorn.InstanceStateStopped
				ef.Spec.NodeID = ""
			}
		}
		if currentEF != nil && currentEngine.Status.StorageIP != "" {
			currentEF.Spec.TargetIP = currentEngine.Status.StorageIP
			currentEF.Spec.TargetPort = currentEngine.Status.Port
			currentEF.Spec.EngineName = currentEngine.Name
		}

		for _, r := range rs {
			r.Spec.MigrationEngineName = ""
			r.Spec.EngineName = currentEngine.Name
		}
	}()

	if currentEngine.Status.CurrentState != longhorn.InstanceStateRunning {
		revertRequired = true
		log.Warnf("Need to revert the engine switchover since the current engine %v is state %v", currentEngine.Name, currentEngine.Status.CurrentState)
		return nil
	}

	var availableEngines int
	var migrationEngine *longhorn.Engine
	for _, extra := range extras {
		if extra.DeletionTimestamp != nil {
			continue
		}

		availableEngines++
		isValidMigrationEngine := extra.Spec.NodeID == "" || extra.Spec.NodeID == targetNodeID
		if isValidMigrationEngine {
			migrationEngine = extra
		}
	}

	unexpectedEngineCount := availableEngines > 1
	invalidMigrationEngine := availableEngines > 0 && migrationEngine == nil
	if unexpectedEngineCount || invalidMigrationEngine {
		revertRequired = true
		log.Warnf("Unexpected state for engine switchover, current engine count %v has invalid migration engine %v",
			len(es), invalidMigrationEngine)
		return nil
	}

	v.Status.SwitchoverState = longhorn.VolumeSwitchoverStatePreparing

	// Step 1: Create the new engine CR and wait for it to be running.
	if migrationEngine == nil {
		migrationEngine, err = c.createEngine(v, currentEngine.Name)
		if err != nil {
			return err
		}
		es[migrationEngine.Name] = migrationEngine
	}

	log = log.WithField("migrationEngine", migrationEngine.Name)

	migrationEngine.Spec.NodeID = targetNodeID

	ready := false
	if ready, revertRequired, err = c.prepareReplicasAndEngineForTargetNode(v, targetNodeID, currentEngine, migrationEngine, nil, rs); err != nil {
		return err
	}
	if !ready || revertRequired {
		log.Infof("processEngineSwitchover: prepareReplicasAndEngine returned ready=%v revertRequired=%v, migrationEngine.Status.State=%v",
			ready, revertRequired, migrationEngine.Status.CurrentState)
		return nil
	}

	v.Status.SwitchoverState = longhorn.VolumeSwitchoverStateSwitchingOver

	// Step 2-4: Update EngineFrontend to point to the migration engine.
	// The EngineFrontend controller performs the actual NVMe/TCP multipath
	// switchover and waits for ANA state convergence before reporting success.
	// Keep the old engine running until the EngineFrontend status confirms the
	// new target so I/O can continue on the existing path if the switch fails.
	if migrationEngine.Status.StorageIP == "" {
		log.Info("Migration engine is running but storage IP is not yet available, waiting")
		return nil
	}

	ef, err := pickCurrentEngineFrontend(v, efs)
	if err != nil {
		return err
	}
	if ef == nil {
		log.Warn("EngineFrontend not found for volume, cannot perform switchover")
		return nil
	}

	newTargetIP := migrationEngine.Status.StorageIP
	newTargetPort := migrationEngine.Status.Port

	log.Infof("processEngineSwitchover EF check: ef.Spec.TargetIP=%v newTargetIP=%v ef.Spec.TargetPort=%v newTargetPort=%v ef.Spec.EngineName=%v migrationEngine=%v ef.Status.CurrentState=%v ef.Status.TargetIP=%v ef.Status.TargetPort=%v",
		ef.Spec.TargetIP, newTargetIP, ef.Spec.TargetPort, newTargetPort, ef.Spec.EngineName, migrationEngine.Name, ef.Status.CurrentState, ef.Status.TargetIP, ef.Status.TargetPort)

	// Point the EngineFrontend spec to the new engine if not already done.
	if ef.Spec.TargetIP != newTargetIP || ef.Spec.TargetPort != newTargetPort || ef.Spec.EngineName != migrationEngine.Name {
		log.Infof("Updating EngineFrontend target to migration engine %v (%v:%v)", migrationEngine.Name, newTargetIP, newTargetPort)
		ef.Spec.TargetIP = newTargetIP
		ef.Spec.TargetPort = newTargetPort
		ef.Spec.EngineName = migrationEngine.Name
		// Return and wait for the EF controller to complete the direct switchover.
		return nil
	}

	// Step 3: Wait for the EF controller to finish the multipath/ANA switchover.
	// The old engine is intentionally kept running until the EngineFrontend
	// status moves to the new target.
	if ef.Status.TargetIP != newTargetIP || ef.Status.TargetPort != newTargetPort {
		log.Info("Waiting for EngineFrontend controller to complete the switchover to migration engine")
		return nil
	}

	// The EF target address matches, but if the EF is not running (e.g. in
	// error state because the data-plane switchover failed), we must NOT
	// finalize. Killing the old engine while the new path is broken would
	// cause a total data-path loss. Revert so the old engine stays alive.
	if ef.Status.CurrentState != longhorn.InstanceStateRunning {
		log.Warnf("EngineFrontend target matches migration engine but state is %v, reverting switchover to preserve data path",
			ef.Status.CurrentState)
		revertRequired = true
		return nil
	}

	v.Status.SwitchoverState = longhorn.VolumeSwitchoverStateFinalizing

	// Step 5: Switchover complete. Delete the old engine before promoting the
	// migration engine.
	log.Info("Volume engine switchover completed. EngineFrontend has switched to migration engine.")

	// Do not touch the old engine's spec before the delete request: a failed delete
	// after a successful update could leave both engines inactive. Unlike the other
	// v2 engine deletions, DesireState=Stopped is not needed first here because the
	// engine is still Running and the engine controller serializes syncs per engine,
	// so no sync can see CurrentState=Stopped without also seeing the DeletionTimestamp.
	if currentEngine.DeletionTimestamp == nil {
		log.Infof("Deleting old engine %v after successful switchover", currentEngine.Name)
		if err := c.ds.DeleteEngine(currentEngine.Name); err != nil {
			return err
		}
		delete(es, currentEngine.Name)
	}

	migrationEngine.Spec.Active = true
	for _, r := range rs {
		r.Spec.MigrationEngineName = ""
		r.Spec.EngineName = migrationEngine.Name
	}
	v.Status.CurrentEngineNodeID = targetNodeID

	return nil
}

func (c *VolumeController) prepareReplicasAndEngineForTargetNode(v *longhorn.Volume, targetNodeID string, currentEngine, migrationEngine *longhorn.Engine, migrationEngineFrontend *longhorn.EngineFrontend, rs map[string]*longhorn.Replica) (ready, revertRequired bool, err error) {
	log := getLoggerForVolume(c.logger, v).WithFields(logrus.Fields{"migrationNodeID": targetNodeID, "migrationEngine": migrationEngine.Name})

	// Check the migration engine current status
	if migrationEngine.Spec.NodeID != "" && migrationEngine.Spec.NodeID != targetNodeID {
		log.Warnf("Migration engine is on node %v but volume is somehow required to be migrated to %v, will do revert then restart the migration",
			migrationEngine.Spec.NodeID, targetNodeID)
		return false, true, nil
	}
	if migrationEngine.DeletionTimestamp != nil {
		log.Warn("Migration engine is in deletion, will start or continue migration revert")
		return false, true, nil
	}
	if migrationEngine.Spec.DesireState != longhorn.InstanceStateStopped && migrationEngine.Spec.DesireState != longhorn.InstanceStateRunning {
		log.Warnf("Need to do revert since the migration engine contains an invalid desire state %v", migrationEngine.Spec.DesireState)
		return false, true, nil
	}
	if migrationEngine.Status.CurrentState == longhorn.InstanceStateError {
		log.Errorf("The migration engine is state %v, need to do revert then retry the migration", migrationEngine.Status.CurrentState)
		return false, true, nil
	}

	// Sync migration replicas with old replicas
	currentAvailableReplicas := map[string]*longhorn.Replica{}
	migrationReplicaLists := map[string][]*longhorn.Replica{}
	for _, r := range rs {
		isUnavailable, err := c.IsReplicaUnavailable(r)
		if err != nil {
			return false, false, err
		}
		if isUnavailable {
			continue
		}
		dataPath := types.GetReplicaDataPath(r.Spec.DiskPath, r.Spec.DataDirectoryName)
		if r.Spec.EngineName == currentEngine.Name {
			switch currentEngine.Status.ReplicaModeMap[r.Name] {
			case longhorn.ReplicaModeWO:
				log.Infof("Need to revert rather than starting migration since the current replica %v is mode WriteOnly, which means the rebuilding is in progress", r.Name)
				return false, true, nil
			case longhorn.ReplicaModeRW:
				currentAvailableReplicas[dataPath] = r
			case "":
				if _, ok := currentEngine.Spec.ReplicaAddressMap[r.Name]; ok {
					log.Infof("Need to revert rather than starting migration since the current replica %v is already in the engine spec, which means it may start rebuilding", r.Name)
					return false, true, nil
				}
				log.Warnf("Running replica %v wasn't added to engine, will ignore it and continue migration", r.Name)
			default:
				log.Warnf("Unexpected mode %v for the current replica %v, will ignore it and continue migration", currentEngine.Status.ReplicaModeMap[r.Name], r.Name)
			}
		} else if r.Spec.EngineName == migrationEngine.Name || r.Spec.MigrationEngineName == migrationEngine.Name {
			if migrationReplicaLists[dataPath] == nil {
				migrationReplicaLists[dataPath] = []*longhorn.Replica{}
			}
			migrationReplicaLists[dataPath] = append(migrationReplicaLists[dataPath], r)
		} else {
			log.Warnf("During migration found unknown replica with engine %v, will directly remove it", r.Spec.EngineName)
			if err := c.deleteReplica(r, rs); err != nil {
				return false, false, err
			}
		}
	}

	migrationReplicas, err := c.deleteExtraInvalidMigrationReplicas(rs, currentAvailableReplicas, migrationReplicaLists, v)
	if err != nil {
		return false, false, err
	}

	if err := c.createAndStartMatchingReplicas(v, rs, currentAvailableReplicas, migrationReplicas, func(r *longhorn.Replica, engineName string) {
		if types.IsDataEngineV1(v.Spec.DataEngine) {
			r.Spec.EngineName = engineName
		} else {
			r.Spec.MigrationEngineName = engineName
		}
	}, migrationEngine.Name); err != nil {
		return false, false, err
	}

	if len(migrationReplicas) == 0 {
		log.Warnf("Volume %v: no valid migration replica during the migration, need to do revert first", v.Name)
		return false, true, nil
	}

	// Sync the migration engine with migration replicas
	replicaAddressMap := map[string]string{}
	allMigrationReplicasReady := true
	for _, r := range migrationReplicas {
		if r.Status.CurrentState != longhorn.InstanceStateRunning {
			allMigrationReplicasReady = false
			continue
		}
		if r.Status.IP == "" {
			log.Warnf("Replica %v is running but IP is empty", r.Name)
			continue
		}
		if r.Status.StorageIP == "" {
			log.Warnf("Replica %v is running but storage IP is empty", r.Name)
			continue
		}
		if r.Status.Port == 0 {
			log.Warnf("Replica %v is running but Port is empty", r.Name)
			continue
		}
		replicaAddressMap[r.Name] = imutil.GetURL(r.Status.StorageIP, r.Status.Port)
	}
	if migrationEngine.Spec.DesireState != longhorn.InstanceStateStopped {
		if len(replicaAddressMap) == 0 {
			log.Warn("No available migration replica for the current running engine, will direct do revert")
			return false, true, nil
		}
		// If there are some migration replicas not ready yet or not in the engine, need to restart the engine so that
		// the missed replicas can be added to the engine without rebuilding.
		if !allMigrationReplicasReady || !reflect.DeepEqual(migrationEngine.Spec.ReplicaAddressMap, replicaAddressMap) {
			// Stop the migration engine frontend before restarting the migration
			// engine. The engine may come back on a different port, and the
			// frontend would stay connected to the old one.
			// Ref: https://github.com/longhorn/longhorn/issues/14578
			if migrationEngineFrontend != nil {
				// Stop the frontend in its own reconcile. Engines are persisted before
				// engine frontends, so stopping both in one pass could commit the engine
				// stop and lose the frontend stop on a write conflict.
				if migrationEngineFrontend.Spec.DesireState != longhorn.InstanceStateStopped {
					log.Warnf("Stopping the migration engine frontend %v before restarting the migration engine", migrationEngineFrontend.Name)
					migrationEngineFrontend.Spec.DesireState = longhorn.InstanceStateStopped
					return false, false, nil
				}
				// Wait until the frontend is fully stopped. A create request in flight could
				// still report CurrentState Stopped, so check both.
				if migrationEngineFrontend.Status.CurrentState != longhorn.InstanceStateStopped || migrationEngineFrontend.Status.Starting {
					return false, false, nil
				}
			}
			log.Warn("The current available migration replicas do not match the record in the migration engine status, will restart the migration engine then update the replica map")
			migrationEngine.Spec.NodeID = ""
			migrationEngine.Spec.ReplicaAddressMap = map[string]string{}
			migrationEngine.Spec.DesireState = longhorn.InstanceStateStopped
			return false, false, nil
		}
	} else { // migrationEngine.Spec.DesireState == longhorn.InstanceStateStopped
		if migrationEngine.Status.CurrentState != longhorn.InstanceStateStopped || !allMigrationReplicasReady {
			return false, false, nil
		}
	}

	migrationEngine.Spec.NodeID = targetNodeID
	migrationEngine.Spec.ReplicaAddressMap = replicaAddressMap
	migrationEngine.Spec.DesireState = longhorn.InstanceStateRunning

	if migrationEngine.Status.CurrentState != longhorn.InstanceStateRunning {
		return false, false, nil
	}

	return true, false, nil
}

func (c *VolumeController) IsReplicaUnavailable(r *longhorn.Replica) (bool, error) {
	if r.Spec.NodeID == "" || r.Spec.DiskID == "" || r.Spec.DiskPath == "" || r.Spec.DataDirectoryName == "" {
		return true, nil
	}

	isDownOrDeleted, err := c.ds.IsNodeDownOrDeleted(r.Spec.NodeID)
	if err != nil {
		return true, errors.Wrapf(err, "failed  to check if node %v is still running for failed replica %v", r.Spec.NodeID, r.Name)
	}
	if isDownOrDeleted {
		return true, nil
	}

	node, err := c.ds.GetNodeRO(r.Spec.NodeID)
	if err != nil {
		return true, errors.Wrapf(err, "failed to get node %v for failed replica %v", r.Spec.NodeID, r.Name)
	}
	for _, diskStatus := range node.Status.DiskStatus {
		if diskStatus.DiskUUID != r.Spec.DiskID {
			continue
		}
		if types.GetCondition(diskStatus.Conditions, longhorn.DiskConditionTypeReady).Status != longhorn.ConditionStatusTrue {
			return true, nil
		}
	}

	return false, nil
}

// isResponsibleFor picks a running node that has the default engine image deployed.
// We need the default engine image deployed on the node to perform operation like backup operations.
// Prefer picking the node v.Spec.NodeID if it meet the above requirement.
func (c *VolumeController) isResponsibleFor(v *longhorn.Volume, defaultEngineImage string) (bool, error) {
	var err error
	defer func() {
		err = errors.Wrap(err, "error while checking isResponsibleFor")
	}()

	if types.IsDataEngineV2(v.Spec.DataEngine) {
		if isV2DisabledForNode, err := c.ds.IsV2DataEngineDisabledForNode(c.controllerID); err != nil || isV2DisabledForNode {
			return false, err
		}
	}

	// If a regular RWX is delinquent, try to switch ownership quickly to the owner node of the share manager CR
	isOwnerNodeDelinquent, err := c.ds.IsNodeDelinquent(v.Status.OwnerID, v.Name)
	if err != nil {
		return false, err
	}
	isSpecNodeDelinquent, err := c.ds.IsNodeDelinquent(v.Spec.NodeID, v.Name)
	if err != nil {
		return false, err
	}
	preferredOwnerID := v.Spec.NodeID
	if isOwnerNodeDelinquent || isSpecNodeDelinquent {
		sm, err := c.ds.GetShareManager(v.Name)
		if err != nil && !apierrors.IsNotFound(err) {
			return false, err
		}
		if sm != nil {
			preferredOwnerID = sm.Status.OwnerID
		}
	}

	isResponsible := isControllerResponsibleFor(c.controllerID, c.ds, v.Name, preferredOwnerID, v.Status.OwnerID)

	if types.IsDataEngineV1(v.Spec.DataEngine) {
		readyNodesWithDefaultEI, err := c.ds.ListReadyNodesContainingEngineImageRO(defaultEngineImage)
		if err != nil {
			return false, err
		}
		// No node in the system has the default engine image,
		// Fall back to the default logic where we pick a running node to be the owner
		if len(readyNodesWithDefaultEI) == 0 {
			return isResponsible, nil
		}
	}

	preferredOwnerDataEngineAvailable, err := c.ds.CheckDataEngineImageReadiness(defaultEngineImage, v.Spec.DataEngine, v.Spec.NodeID)
	if err != nil {
		return false, err
	}
	currentOwnerDataEngineAvailable, err := c.ds.CheckDataEngineImageReadiness(defaultEngineImage, v.Spec.DataEngine, v.Status.OwnerID)
	if err != nil {
		return false, err
	}
	currentNodeDataEngineAvailable, err := c.ds.CheckDataEngineImageReadiness(defaultEngineImage, v.Spec.DataEngine, c.controllerID)
	if err != nil {
		return false, err
	}

	isPreferredOwner := currentNodeDataEngineAvailable && isResponsible
	continueToBeOwner := currentNodeDataEngineAvailable && !preferredOwnerDataEngineAvailable && c.controllerID == v.Status.OwnerID
	requiresNewOwner := currentNodeDataEngineAvailable && !preferredOwnerDataEngineAvailable && !currentOwnerDataEngineAvailable

	return isPreferredOwner || continueToBeOwner || requiresNewOwner, nil
}

func (c *VolumeController) deleteReplica(r *longhorn.Replica, rs map[string]*longhorn.Replica) error {
	// Must call Update before removal to keep the fields up to date
	if _, err := c.ds.UpdateReplica(r); err != nil && !apierrors.IsConflict(err) {
		logrus.WithError(err).Warnf("Failed to update replica %v before deletion, proceeding with delete", r.Name)
	}
	if err := c.ds.DeleteReplica(r.Name); err != nil {
		return err
	}
	delete(rs, r.Name)
	return nil
}

func (c *VolumeController) deleteEngine(e *longhorn.Engine, es map[string]*longhorn.Engine) error {
	// Must call Update before removal to keep the fields up to date
	if _, err := c.ds.UpdateEngine(e); err != nil {
		return err
	}
	if err := c.ds.DeleteEngine(e.Name); err != nil {
		return err
	}
	delete(es, e.Name)
	return nil
}

func (c *VolumeController) deleteEngineFrontend(ef *longhorn.EngineFrontend, efs map[string]*longhorn.EngineFrontend) error {
	// Must call Update before removal to keep the fields up to date
	if _, err := c.ds.UpdateEngineFrontend(ef); err != nil {
		return err
	}
	if err := c.ds.DeleteEngineFrontend(ef.Name); err != nil {
		return err
	}
	delete(efs, ef.Name)
	return nil
}

// enqueueVolumeForAttachmentTicketsChange enqueues the volume of the volume
// attachment if its attachment tickets change.
func (c *VolumeController) enqueueVolumeForAttachmentTicketsChange(old, cur interface{}) {
	oldVA, oldOK := old.(*longhorn.VolumeAttachment)
	curVA, curOK := cur.(*longhorn.VolumeAttachment)
	if !oldOK || !curOK {
		utilruntime.HandleError(fmt.Errorf("received unexpected obj: %#v", cur))
		return
	}
	if reflect.DeepEqual(oldVA.Spec.AttachmentTickets, curVA.Spec.AttachmentTickets) {
		return
	}

	// The volume attachment is in the namespace of its volume.
	c.queue.Add(curVA.Namespace + "/" + curVA.Spec.Volume)
}

// enqueueVolumesForShareManager enqueues all volumes that are currently claimed by this share manager
func (c *VolumeController) enqueueVolumesForShareManager(obj interface{}) {
	sm, isShareManager := obj.(*longhorn.ShareManager)
	if !isShareManager {
		deletedState, ok := obj.(cache.DeletedFinalStateUnknown)
		if !ok {
			utilruntime.HandleError(fmt.Errorf("received unexpected obj: %#v", obj))
			return
		}

		// use the last known state, to requeue the claimed volumes
		sm, ok = deletedState.Obj.(*longhorn.ShareManager)
		if !ok {
			utilruntime.HandleError(fmt.Errorf("DeletedFinalStateUnknown contained non ShareManager object: %#v", deletedState.Obj))
			return
		}
	}

	// we can queue the key directly since a share manager only manages a single volume from it's own namespace
	// and there is no need for us to retrieve the whole object, since we already know the volume name
	key := sm.Namespace + "/" + sm.Name
	c.queue.Add(key)
}

// ReconcileShareManagerState is responsible for syncing the state of shared volumes with their share manager
func (c *VolumeController) ReconcileShareManagerState(volume *longhorn.Volume) error {
	log := getLoggerForVolume(c.logger, volume)
	sm, err := c.ds.GetShareManager(volume.Name)
	if err != nil && !apierrors.IsNotFound(err) {
		return errors.Wrapf(err, "failed to get share manager for volume %v", volume.Name)
	}

	if !util.IsRegularRWXVolume(volume) {
		if sm != nil {
			log.Info("Removing share manager for non shared volume")
			if err := c.ds.DeleteShareManager(volume.Name); err != nil && !datastore.ErrorIsNotFound(err) {
				return err
			}
		}
		volume.Status.EndpointNetwork = ""
		volume.Status.Conditions = types.RemoveCondition(volume.Status.Conditions, longhorn.VolumeConditionTypeEndpointNetworkReady)
		return nil
	}

	// no ShareManager create a new one
	if sm == nil {
		sm, err = c.createShareManagerForVolume(volume, c.smImage)
		if err != nil {
			return errors.Wrapf(err, "failed to create share manager %v", volume.Name)
		}
	}

	if sm.Spec.Image != c.smImage {
		sm.Spec.Image = c.smImage
		sm.Labels = types.GetShareManagerLabels(volume.Name, c.smImage)
		if sm, err = c.ds.UpdateShareManager(sm); err != nil {
			return err
		}

		log.Infof("Updated image for share manager from %v to %v", sm.Spec.Image, c.smImage)
	}

	// Give the workload pods a chance to restart when the share manager goes into error state.
	// Easiest approach is to set the RemountRequestedAt variable.  Pods will make that decision
	// in the kubernetes_pod_controller.
	if sm.Status.State == longhorn.ShareManagerStateError || sm.Status.State == longhorn.ShareManagerStateUnknown {
		volume.Status.RemountRequestedAt = c.nowHandler()
		msg := fmt.Sprintf("Volume %v requested remount at %v", volume.Name, volume.Status.RemountRequestedAt)
		c.eventRecorder.Event(volume, corev1.EventTypeNormal, constant.EventReasonRemount, msg)
	}

	// sync the share state and endpoint
	volume.Status.ShareState = sm.Status.State
	volume.Status.ShareEndpoint = sm.Status.Endpoint

	return c.reconcileEndpointNetworkStatus(volume, sm)
}

// reconcileEndpointNetworkStatus reports the endpoint network of a regular RWX volume
// and whether its share manager pod has an IP on that network.
func (c *VolumeController) reconcileEndpointNetworkStatus(volume *longhorn.Volume, sm *longhorn.ShareManager) error {
	podName := types.GetShareManagerPodNameFromShareManagerName(sm.Name)
	pod, err := c.ds.GetPodRO(c.namespace, podName)
	if err != nil {
		return errors.Wrapf(err, "failed to get share manager pod %v", podName)
	}

	endpointNetwork := volume.Spec.EndpointNetwork
	if endpointNetwork == types.CniNetworkNone {
		setting, err := c.ds.GetSettingExactRO(types.SettingNameEndpointNetworkForRWXVolume)
		if err != nil && !datastore.ErrorIsNotFound(err) {
			return errors.Wrapf(err, "failed to get setting %v", types.SettingNameEndpointNetworkForRWXVolume)
		}
		// A missing setting means the default, which needs no applying.
		if setting != nil {
			endpointNetwork = setting.Value
		}
		if setting != nil && !setting.Status.Applied {
			// The setting controller applies a change only once the RWX volumes on the
			// setting are detached. Until then a pod stays on the network it was created
			// with, so that is the network to report. If there is no pod, report the
			// setting value, because the next pod will be created with it.
			message := fmt.Sprintf("setting %v was changed to %v but is not applied yet", types.SettingNameEndpointNetworkForRWXVolume, describeEndpointNetwork(setting.Value))
			if pod != nil {
				podNetwork, err := types.GetCNINetworkFromAnnotation(pod.Annotations[string(types.CNIAnnotationNetworks)], types.EndpointNetworkInterface)
				if err != nil {
					// Keep the setting value and say why.
					message = fmt.Sprintf("%v, and the network of share manager pod %v cannot be read: %v", message, podName, err)
				} else if podNetwork != setting.Value {
					endpointNetwork = podNetwork
					message = fmt.Sprintf("%v, share manager pod %v stays on %v until all RWX volumes on the setting are detached", message, podName, describeEndpointNetwork(podNetwork))
				}
			}
			volume.Status.EndpointNetwork = endpointNetwork
			volume.Status.Conditions = types.SetCondition(volume.Status.Conditions,
				longhorn.VolumeConditionTypeEndpointNetworkReady, longhorn.ConditionStatusUnknown,
				longhorn.VolumeConditionReasonEndpointNetworkSettingNotApplied, message)
			return nil
		}
	}

	volume.Status.EndpointNetwork = endpointNetwork
	if endpointNetwork == types.CniNetworkNone {
		volume.Status.Conditions = types.RemoveCondition(volume.Status.Conditions, longhorn.VolumeConditionTypeEndpointNetworkReady)
		return nil
	}

	status, reason := longhorn.ConditionStatusUnknown, ""
	message := fmt.Sprintf("share manager is in state %q", sm.Status.State)
	switch sm.Status.State {
	case longhorn.ShareManagerStateStarting:
		// A pod that cannot join the network stays pending, and the cause is only in its events.
		status = longhorn.ConditionStatusFalse
		reason = longhorn.VolumeConditionReasonShareManagerNotRunning
		message = fmt.Sprintf("share manager pod %v is not running on network %v yet, check the pod events if this persists", podName, endpointNetwork)
	case longhorn.ShareManagerStateRunning:
		if pod == nil {
			message = fmt.Sprintf("share manager pod %v is not found", podName)
			break
		}
		if _, err := datastore.GetPodIPOnNetwork(pod, endpointNetwork); err != nil {
			status = longhorn.ConditionStatusFalse
			reason = longhorn.VolumeConditionReasonNetworkAttachmentFailed
			message = err.Error()
		} else if !podutil.IsPodReady(pod) {
			// The share manager state stays running while the readiness probe fails,
			// so the pod itself has to say whether the NFS server is still serving.
			status = longhorn.ConditionStatusFalse
			reason = longhorn.VolumeConditionReasonShareManagerNotRunning
			message = fmt.Sprintf("share manager pod %v is on network %v but is not ready", podName, endpointNetwork)
		} else {
			status = longhorn.ConditionStatusTrue
			message = ""
		}
	}

	volume.Status.Conditions = types.SetCondition(volume.Status.Conditions,
		longhorn.VolumeConditionTypeEndpointNetworkReady, status, reason, message)
	return nil
}

// describeEndpointNetwork names a NAD for a condition message, or the cluster network when there is none.
func describeEndpointNetwork(network string) string {
	if network == types.CniNetworkNone {
		return "the cluster network"
	}
	return fmt.Sprintf("network %v", network)
}

func (c *VolumeController) createShareManagerForVolume(volume *longhorn.Volume, image string) (*longhorn.ShareManager, error) {
	sm := &longhorn.ShareManager{
		ObjectMeta: metav1.ObjectMeta{
			Name:            volume.Name,
			Namespace:       c.namespace,
			Labels:          types.GetShareManagerLabels(volume.Name, image),
			OwnerReferences: datastore.GetOwnerReferencesForVolume(volume),
		},
		Spec: longhorn.ShareManagerSpec{
			Image: image,
		},
	}

	return c.ds.CreateShareManager(sm)
}

// enqueueVolumesForBackupVolume enqueues the volumes which is/are DR volumes or
// the volume name matches backup volume name
func (c *VolumeController) enqueueVolumesForBackupVolume(obj interface{}) {
	bv, isBackupVolume := obj.(*longhorn.BackupVolume)
	if !isBackupVolume {
		deletedState, ok := obj.(cache.DeletedFinalStateUnknown)
		if !ok {
			utilruntime.HandleError(fmt.Errorf("received unexpected obj: %#v", obj))
			return
		}

		// use the last known state, to requeue the claimed volumes
		bv, ok = deletedState.Obj.(*longhorn.BackupVolume)
		if !ok {
			utilruntime.HandleError(fmt.Errorf("DeletedFinalStateUnknown contained non BackupVolume object: %#v", deletedState.Obj))
			return
		}
	}

	// Update last backup for the volume name matches backup volume name
	var matchedVolumeName string
	canonicalBackupVolumeName := bv.Spec.VolumeName
	backupTargetName := bv.Spec.BackupTargetName
	_, err := c.ds.GetVolumeRO(canonicalBackupVolumeName)
	if err == nil {
		matchedVolumeName = canonicalBackupVolumeName
		key := bv.Namespace + "/" + canonicalBackupVolumeName
		c.queue.Add(key)
	}

	// Update last backup for DR volumes
	volumes, err := c.ds.ListDRVolumesWithBackupVolumeNameRO(canonicalBackupVolumeName)
	if err != nil {
		return
	}
	for volumeName, volume := range volumes {
		if volumeName == matchedVolumeName {
			// Skip the volume which be enqueued already
			continue
		}
		if backupTargetName != volume.Spec.BackupTargetName {
			continue
		}

		key := bv.Namespace + "/" + volumeName
		c.queue.Add(key)
	}
}

func (c *VolumeController) enqueueVolumesForBackingImageDataSource(obj interface{}) {
	bids, isBackingImageDataSource := obj.(*longhorn.BackingImageDataSource)
	if !isBackingImageDataSource {
		deletedState, ok := obj.(cache.DeletedFinalStateUnknown)
		if !ok {
			utilruntime.HandleError(fmt.Errorf("received unexpected obj: %#v", obj))
			return
		}

		// use the last known state, to requeue the claimed volumes
		bids, ok = deletedState.Obj.(*longhorn.BackingImageDataSource)
		if !ok {
			utilruntime.HandleError(fmt.Errorf("DeletedFinalStateUnknown contained non BackingImageDataSource object: %#v", deletedState.Obj))
			return
		}
	}

	if volumeName := bids.Labels[types.GetLonghornLabelKey(types.LonghornLabelExportFromVolume)]; volumeName != "" {
		key := bids.Namespace + "/" + volumeName
		c.queue.Add(key)
	}
}

func (c *VolumeController) enqueueNodeChange(obj interface{}) {
	node, ok := obj.(*longhorn.Node)
	if !ok {
		deletedState, ok := obj.(cache.DeletedFinalStateUnknown)
		if !ok {
			utilruntime.HandleError(fmt.Errorf("received unexpected obj: %#v", obj))
			return
		}

		// use the last known state, to enqueue, dependent objects
		node, ok = deletedState.Obj.(*longhorn.Node)
		if !ok {
			utilruntime.HandleError(fmt.Errorf("DeletedFinalStateUnknown contained invalid object: %#v", deletedState.Obj))
			return
		}
	}

	replicas, err := c.ds.ListReplicasRO()
	if err != nil {
		utilruntime.HandleError(fmt.Errorf("failed to list replicas when enqueuing node %v: %v", node.Name, err))
		return
	}
	for _, r := range replicas {
		vol, err := c.ds.GetVolumeRO(r.Spec.VolumeName)
		if err != nil {
			utilruntime.HandleError(fmt.Errorf("failed to get volume %v of replica %v when enqueuing node %v: %v", r.Spec.VolumeName, r.Name, node.Name, err))
			continue
		}

		log := getLoggerForVolume(c.logger, vol)

		replicaAutoBalance := c.ds.GetAutoBalancedReplicasSetting(vol, log)
		if r.Spec.NodeID == "" || r.Spec.FailedAt != "" || replicaAutoBalance != longhorn.ReplicaAutoBalanceDisabled {
			c.enqueueVolume(vol)
		}
	}
}

func isSettingRelatedToVolume(obj interface{}) bool {
	setting, ok := obj.(*longhorn.Setting)
	if !ok {
		deletedState, ok := obj.(cache.DeletedFinalStateUnknown)
		if !ok {
			return false
		}

		// use the last known state, to enqueue, dependent objects
		setting, ok = deletedState.Obj.(*longhorn.Setting)
		if !ok {
			return false
		}
	}

	return types.SettingsRelatedToVolume[setting.Name] == types.LonghornLabelValueIgnored
}

func (c *VolumeController) enqueueSettingChange(obj interface{}) {
	setting, ok := obj.(*longhorn.Setting)
	if !ok {
		deletedState, ok := obj.(cache.DeletedFinalStateUnknown)
		if !ok {
			utilruntime.HandleError(fmt.Errorf("received unexpected obj: %#v", obj))
			return
		}

		// use the last known state, to requeue the claimed volumes
		setting, ok = deletedState.Obj.(*longhorn.Setting)
		if !ok {
			utilruntime.HandleError(fmt.Errorf("DeletedFinalStateUnknown contained non Setting object: %#v", deletedState.Obj))
			return
		}
	}

	vs, err := c.ds.ListVolumesFollowsGlobalSettingsRO(map[string]bool{setting.Name: true})
	if err != nil {
		utilruntime.HandleError(fmt.Errorf("failed to list volumes when enqueuing setting %v: %v", types.SettingNameRemoveSnapshotsDuringFilesystemTrim, err))
		return
	}
	for _, v := range vs {
		c.enqueueVolume(v)
	}
}

// ReconcileBackupVolumeState is responsible for syncing the state of backup volumes to volume.status
func (c *VolumeController) ReconcileBackupVolumeState(volume *longhorn.Volume) error {
	log := getLoggerForVolume(c.logger, volume)

	// Update last backup for the DR/restore volume or
	// update last backup for the volume name matches backup volume name
	var backupVolumeName string
	if volume.Status.RestoreRequired {
		name, ok := volume.Labels[types.LonghornLabelBackupVolume]
		if !ok {
			log.Warn("Failed to find the backup volume label")
			return nil
		}
		backupVolumeName = name
	} else {
		backupVolumeName = volume.Name
	}

	bv, err := c.ds.GetBackupVolumeByBackupTargetAndVolumeRO(volume.Spec.BackupTargetName, backupVolumeName)
	if err != nil && !apierrors.IsNotFound(err) {
		return errors.Wrapf(err, "failed to get backup volume %s for backup target %v and volume %v", backupVolumeName, volume.Spec.BackupTargetName, volume.Name)
	}

	// Clean up last backup if the BackupVolume CR gone
	if bv == nil || !bv.DeletionTimestamp.IsZero() {
		volume.Status.LastBackup = ""
		volume.Status.LastBackupAt = ""
		return nil
	}
	// Set last backup
	volume.Status.LastBackup = bv.Status.LastBackupName
	volume.Status.LastBackupAt = bv.Status.LastBackupAt
	return nil
}

// TODO: this block of code is duplicated of CreateSnapshot in MANAGER package.
// Once we have Snapshot CR, we should refactor this

func (c *VolumeController) createSnapshot(snapshotName string, labels map[string]string, volume *longhorn.Volume, dataEngineObj engineapi.DataEngineObject) (*longhorn.SnapshotInfo, error) {
	if volume.Name == "" {
		return nil, fmt.Errorf("volume name required")
	}

	if err := util.VerifySnapshotLabels(labels); err != nil {
		return nil, err
	}

	if err := c.checkVolumeNotInMigration(volume); err != nil {
		return nil, err
	}

	freezeFilesystem, err := c.ds.GetFreezeFilesystemForSnapshotSetting(volume.Name, volume.Spec.DataEngine)
	if err != nil {
		return nil, err
	}

	engineCliClient, err := engineapi.GetEngineBinaryClient(c.ds, volume.Name, c.controllerID)
	if err != nil {
		return nil, err
	}

	engineClientProxy, err := engineapi.GetCompatibleClient(dataEngineObj, engineCliClient, c.ds, c.logger, c.proxyConnCounter)
	if err != nil {
		return nil, err
	}
	defer engineClientProxy.Close()

	// Check if we have already created a snapshot with this name.
	// TODO: Update longhorn-engine and longhorn-instance-manager so that SnapshotCreate returns an identifiable
	// error/code when a snapshot exists so that this check isn't necessary.
	if snapshotName != "" {
		snap, err := engineClientProxy.SnapshotGet(dataEngineObj, snapshotName)
		if err != nil {
			return nil, err
		}
		if snap != nil {
			return snap, nil
		}
	}

	snapshotName, err = engineClientProxy.SnapshotCreate(dataEngineObj, snapshotName, labels, freezeFilesystem)
	if err != nil {
		return nil, err
	}

	snap, err := engineClientProxy.SnapshotGet(dataEngineObj, snapshotName)
	if err != nil {
		return nil, err
	}

	if snap == nil {
		return nil, fmt.Errorf("failed to found just created snapshot '%s', for volume '%s'", snapshotName, volume.Name)
	}

	logrus.Infof("Created snapshot %v with labels %+v for volume %v", snapshotName, labels, volume.Name)
	return snap, nil
}

func (c *VolumeController) checkVolumeNotInMigration(volume *longhorn.Volume) error {
	if volume.Spec.MigrationNodeID != "" {
		return fmt.Errorf("cannot operate during migration")
	}
	return nil
}

// ReconcilePersistentVolume is responsible for syncing the state with the PersistentVolume
func (c *VolumeController) ReconcilePersistentVolume(volume *longhorn.Volume) error {
	log := getLoggerForVolume(c.logger, volume)

	kubeStatus := volume.Status.KubernetesStatus
	if kubeStatus.PVName == "" {
		return nil
	}

	pv, err := c.ds.GetPersistentVolume(kubeStatus.PVName)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	}

	existingPV := pv.DeepCopy()
	defer func() {
		if !reflect.DeepEqual(existingPV.Spec, pv.Spec) {
			logrus.Infof("Updating PersistentVolume %v", pv.Name)
			_, err = c.ds.UpdatePersistentVolume(pv)

			// requeue if it's conflict
			if apierrors.IsConflict(errors.Cause(err)) {
				log.WithError(err).Debugf("Requeue volume due to error")
				c.enqueueVolume(volume)
			}
		}
	}()

	if volume.Spec.DataLocality == longhorn.DataLocalityStrictLocal && volume.Spec.NodeID != "" {
		// A local volume can land on a node that cannot hold it, e.g. one
		// without an lvm disk, when capacity tracking is off. Pinning the PV
		// to that node would trap the workload there forever; hold off until
		// the replica really sits on the attachment node, so deleting the pod
		// still lets the scheduler pick a usable node.
		if types.IsDataEngineLocal(volume.Spec.DataEngine) {
			replicas, err := c.ds.ListVolumeReplicas(volume.Name)
			if err != nil {
				return err
			}
			placed := false
			for _, r := range replicas {
				if r.Spec.NodeID == volume.Spec.NodeID {
					placed = true
					break
				}
			}
			if !placed {
				return nil
			}
		}
		// PV nodeAffinity may already be set via CSI accessibleTopology and is immutable.
		// Ref: https://github.com/longhorn/longhorn/issues/12261
		pv.Spec.NodeAffinity = &corev1.VolumeNodeAffinity{
			Required: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{
				util.GetNodeSelectorTermMatchExpressionNodeName(volume.Spec.NodeID),
			}},
		}
	}
	return nil
}

func (c *VolumeController) shouldCleanUpFailedReplica(v *longhorn.Volume, r *longhorn.Replica, safeAsLastReplicaCount int) bool {
	log := getLoggerForVolume(c.logger, v).WithField("replica", r.Name)

	// Even if healthyAt == "", lastHealthyAt != "" indicates this replica has some (potentially invalid) data. We MUST
	// NOT delete it until we're sure the engine can start with another replica. In the worst case scenario, maybe we
	// can recover data from this replica.
	if r.Spec.LastHealthyAt != "" && safeAsLastReplicaCount == 0 {
		return false
	}
	// Failed to rebuild too many times.
	if r.Spec.RebuildRetryCount >= scheduler.FailedReplicaMaxRetryCount {
		log.Warnf("Replica %v failed to rebuild too many times", r.Name)
		return true
	}

	// Failed too long ago to be useful during a rebuild.
	if v.Spec.StaleReplicaTimeout > 0 &&
		util.TimestampAfterTimeout(r.Spec.FailedAt, time.Duration(v.Spec.StaleReplicaTimeout)*time.Minute) {
		log.Warnf("Replica %v failed too long ago to be useful during a rebuild", r.Name)
		return true
	}
	// Failed for race condition at upgrading when waiting for instance-manager-r to start. Can never become healthy.
	if r.Spec.Image != v.Spec.Image {
		log.Warnf("Replica %v image %v is different from volume image %v", r.Name, r.Spec.Image, v.Spec.Image)
		return true
	}
	return false
}

// syncVolumeOnDemandSnapshotStatus marks an on-demand checksum request as completed once all relevant user-created snapshots have a checksum.
func (c *VolumeController) syncVolumeOnDemandSnapshotStatus(v *longhorn.Volume, snapshots map[string]*longhorn.Snapshot) error {
	dataIntegrity, err := c.ds.GetVolumeSnapshotDataIntegrity(v.Name)
	if err != nil {
		return errors.Wrapf(err, "failed to get snapshot data integrity for volume %s", v.Name)
	}
	if dataIntegrity == longhorn.SnapshotDataIntegrityDisabled {
		// No checksum is expected under this policy; ignore on-demand requests.
		return nil
	}

	considerOnDemandChecksum, err := shouldConsiderOnDemandRequest(v)
	if err != nil {
		return errors.Wrapf(err, "failed to determine volume %s for on-demand snapshot checksum calculation", v.Name)
	}
	if !considerOnDemandChecksum {
		return nil
	}

	requestedAt, err := util.ParseTime(v.Spec.SnapshotHashingRequestedAt)
	if err != nil {
		return errors.Wrapf(err, "failed to parse time for SnapshotHashingRequestedAt of volume %s", v.Name)
	}

	for _, snap := range snapshots {
		// Only consider user-created snapshots that existed when the request was issued.
		if snap.CreationTimestamp.After(requestedAt) {
			continue
		}
		if !snap.Status.UserCreated {
			continue
		}

		// Snapshot must have at least one checksum.
		if snap.Status.Checksum == "" {
			return nil
		}
	}

	// All relevant snapshots have at least one checksum, and we have fresh results where possible. Acknowledge this request.
	v.Status.LastOnDemandSnapshotHashingCompleteAt = v.Spec.SnapshotHashingRequestedAt
	return nil
}
