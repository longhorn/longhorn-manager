package controller

import (
	"fmt"
	"reflect"
	"sort"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	"k8s.io/kubernetes/pkg/controller"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientset "k8s.io/client-go/kubernetes"
	v1core "k8s.io/client-go/kubernetes/typed/core/v1"

	"github.com/longhorn/longhorn-manager/constant"
	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

type VolumeAttachmentController struct {
	*baseController

	// which namespace controller is running with
	namespace string
	// use as the OwnerID of the controller
	controllerID string

	kubeClient    clientset.Interface
	eventRecorder record.EventRecorder

	ds *datastore.DataStore

	cacheSyncs []cache.InformerSynced
}

func NewLonghornVolumeAttachmentController(
	logger logrus.FieldLogger,
	ds *datastore.DataStore,
	scheme *runtime.Scheme,
	kubeClient clientset.Interface,
	controllerID string,
	namespace string) (*VolumeAttachmentController, error) {

	eventBroadcaster := record.NewBroadcaster()
	eventBroadcaster.StartLogging(logrus.Infof)

	// TODO: remove the wrapper when every clients have moved to use the clientset.
	eventBroadcaster.StartRecordingToSink(&v1core.EventSinkImpl{
		Interface: v1core.New(kubeClient.CoreV1().RESTClient()).Events(""),
	})

	vac := &VolumeAttachmentController{
		baseController: newBaseController("longhorn-volume-attachment", logger),

		namespace:    namespace,
		controllerID: controllerID,

		ds: ds,

		kubeClient:    kubeClient,
		eventRecorder: eventBroadcaster.NewRecorder(scheme, corev1.EventSource{Component: "longhorn-volume-attachment-controller"}),
	}

	var err error
	if _, err = ds.LHVolumeAttachmentInformer.AddEventHandlerWithResyncPeriod(cache.ResourceEventHandlerFuncs{
		AddFunc:    vac.enqueueVolumeAttachment,
		UpdateFunc: func(old, cur interface{}) { vac.enqueueVolumeAttachment(cur) },
		DeleteFunc: vac.enqueueVolumeAttachment,
	}, 0); err != nil {
		return nil, err
	}
	vac.cacheSyncs = append(vac.cacheSyncs, ds.LHVolumeAttachmentInformer.HasSynced)

	if _, err = ds.VolumeInformer.AddEventHandlerWithResyncPeriod(cache.ResourceEventHandlerFuncs{
		AddFunc:    vac.enqueueForLonghornVolume,
		UpdateFunc: func(old, cur interface{}) { vac.enqueueForLonghornVolume(cur) },
		DeleteFunc: vac.enqueueForLonghornVolume,
	}, 0); err != nil {
		return nil, err
	}
	vac.cacheSyncs = append(vac.cacheSyncs, ds.VolumeInformer.HasSynced)

	if _, err = ds.EngineInformer.AddEventHandlerWithResyncPeriod(cache.ResourceEventHandlerFuncs{
		AddFunc:    vac.enqueueEngineChange,
		UpdateFunc: func(old, cur interface{}) { vac.enqueueEngineChange(cur) },
		DeleteFunc: vac.enqueueEngineChange,
	}, 0); err != nil {
		return nil, err
	}
	vac.cacheSyncs = append(vac.cacheSyncs, ds.EngineInformer.HasSynced)

	if _, err = ds.EngineFrontendInformer.AddEventHandlerWithResyncPeriod(cache.ResourceEventHandlerFuncs{
		AddFunc:    vac.enqueueEngineFrontendChange,
		UpdateFunc: func(old, cur interface{}) { vac.enqueueEngineFrontendChange(cur) },
		DeleteFunc: vac.enqueueEngineFrontendChange,
	}, 0); err != nil {
		return nil, err
	}
	vac.cacheSyncs = append(vac.cacheSyncs, ds.EngineFrontendInformer.HasSynced)

	if _, err = ds.KubeNodeInformer.AddEventHandlerWithResyncPeriod(cache.ResourceEventHandlerFuncs{
		UpdateFunc: func(old, cur interface{}) { vac.enqueueNodeChange(cur) },
	}, 0); err != nil {
		return nil, err
	}
	vac.cacheSyncs = append(vac.cacheSyncs, ds.KubeNodeInformer.HasSynced)

	return vac, nil
}

func (vac *VolumeAttachmentController) enqueueVolumeAttachment(obj interface{}) {
	key, err := controller.KeyFunc(obj)
	if err != nil {
		utilruntime.HandleError(fmt.Errorf("couldn't get key for object %#v: %v", obj, err))
		return
	}
	vac.queue.Add(key)
}

func (vac *VolumeAttachmentController) enqueueVolumeAttachmentAfter(obj interface{}, duration time.Duration) {
	key, err := controller.KeyFunc(obj)
	if err != nil {
		utilruntime.HandleError(fmt.Errorf("enqueueVolumeAttachmentAfter: couldn't get key for object %#v: %v", obj, err))
		return
	}

	vac.queue.AddAfter(key, duration)
}

func (vac *VolumeAttachmentController) enqueueForLonghornVolume(obj interface{}) {
	vol, ok := obj.(*longhorn.Volume)
	if !ok {
		deletedState, ok := obj.(cache.DeletedFinalStateUnknown)
		if !ok {
			utilruntime.HandleError(fmt.Errorf("received unexpected obj: %#v", obj))
			return
		}
		// use the last known state, to enqueue, dependent objects
		vol, ok = deletedState.Obj.(*longhorn.Volume)
		if !ok {
			utilruntime.HandleError(fmt.Errorf("DeletedFinalStateUnknown contained invalid object: %#v", deletedState.Obj))
			return
		}
	}

	volumeAttachments, err := vac.ds.ListLonghornVolumeAttachmentByVolumeRO(vol.Name)
	if err != nil {
		utilruntime.HandleError(fmt.Errorf("failed to list Longhorn VolumeAttachment of volume %v: %v", vol.Name, err))
		return
	}

	for _, va := range volumeAttachments {
		vac.enqueueVolumeAttachment(va)
	}
}

func (vac *VolumeAttachmentController) enqueueEngineChange(obj interface{}) {
	e, ok := obj.(*longhorn.Engine)

	if !ok {
		deletedState, ok := obj.(cache.DeletedFinalStateUnknown)
		if !ok {
			utilruntime.HandleError(fmt.Errorf("received unexpected obj: %#v", obj))
			return
		}
		// use the last known state, to enqueue, dependent objects
		e, ok = deletedState.Obj.(*longhorn.Engine)
		if !ok {
			utilruntime.HandleError(fmt.Errorf("DeletedFinalStateUnknown contained invalid object: %#v", deletedState.Obj))
			return
		}
	}

	volumeAttachments, err := vac.ds.ListLonghornVolumeAttachmentByVolumeRO(e.Spec.VolumeName)
	if err != nil {
		utilruntime.HandleError(fmt.Errorf("failed to list Longhorn VolumeAttachment of volume %v: %v", e.Name, err))
		return
	}

	for _, va := range volumeAttachments {
		vac.enqueueVolumeAttachment(va)
	}

}

func (vac *VolumeAttachmentController) enqueueEngineFrontendChange(obj interface{}) {
	ef, ok := obj.(*longhorn.EngineFrontend)

	if !ok {
		deletedState, ok := obj.(cache.DeletedFinalStateUnknown)
		if !ok {
			utilruntime.HandleError(fmt.Errorf("received unexpected obj: %#v", obj))
			return
		}
		// use the last known state, to enqueue, dependent objects
		ef, ok = deletedState.Obj.(*longhorn.EngineFrontend)
		if !ok {
			utilruntime.HandleError(fmt.Errorf("DeletedFinalStateUnknown contained invalid object: %#v", deletedState.Obj))
			return
		}
	}

	volumeAttachments, err := vac.ds.ListLonghornVolumeAttachmentByVolumeRO(ef.Spec.VolumeName)
	if err != nil {
		utilruntime.HandleError(fmt.Errorf("failed to list Longhorn VolumeAttachment of volume %v: %v", ef.Spec.VolumeName, err))
		return
	}

	for _, va := range volumeAttachments {
		vac.enqueueVolumeAttachment(va)
	}
}

func (vac *VolumeAttachmentController) enqueueNodeChange(obj interface{}) {
	kubernetesNode, ok := obj.(*corev1.Node)
	if !ok {
		deletedState, ok := obj.(cache.DeletedFinalStateUnknown)
		if !ok {
			utilruntime.HandleError(fmt.Errorf("received unexpected obj: %#v", obj))
			return
		}

		// use the last known state, to enqueue, dependent objects
		kubernetesNode, ok = deletedState.Obj.(*corev1.Node)
		if !ok {
			utilruntime.HandleError(fmt.Errorf("DeletedFinalStateUnknown contained invalid object: %#v", deletedState.Obj))
			return
		}
	}

	volumeAttachments, err := vac.ds.ListLHVolumeAttachmentsRO()
	if err != nil {
		utilruntime.HandleError(fmt.Errorf("failed to list VolumeAttachments when enqueuing node %v: %v", kubernetesNode.Name, err))
		return
	}

	for _, va := range volumeAttachments {
		vac.enqueueVolumeAttachment(va)
	}
}

func (vac *VolumeAttachmentController) Run(workers int, stopCh <-chan struct{}) {
	defer utilruntime.HandleCrash()
	defer vac.queue.ShutDown()

	vac.logger.Info("Start Longhorn VolumeAttachment controller")
	defer vac.logger.Info("Shutting down Longhorn VolumeAttachment controller")

	if !cache.WaitForNamedCacheSync(vac.name, stopCh, vac.cacheSyncs...) {
		return
	}

	vac.initReconcileMetrics(workers)
	for i := 0; i < workers; i++ {
		go wait.Until(vac.worker, time.Second, stopCh)
	}

	<-stopCh
}

func (vac *VolumeAttachmentController) worker() {
	for vac.processNextWorkItem() {
	}
}

func (vac *VolumeAttachmentController) processNextWorkItem() bool {
	key, quit := vac.queue.Get()
	if quit {
		return false
	}
	defer vac.queue.Done(key)
	err := vac.syncWithMetrics(func() error { return vac.syncHandler(key.(string)) })
	vac.handleErr(err, key)
	return true
}

func (vac *VolumeAttachmentController) handleErr(err error, key interface{}) {
	if err == nil {
		vac.queue.Forget(key)
		return
	}

	log := vac.logger.WithField("LonghornVolumeAttachment", key)
	handleReconcileErrorLogging(log, err, "Failed to sync Longhorn VolumeAttachment")
	vac.queue.AddRateLimited(key)
}

func (vac *VolumeAttachmentController) syncHandler(key string) (err error) {
	defer func() {
		err = errors.Wrapf(err, "%v: failed to sync VolumeAttachment %v", vac.name, key)
	}()

	namespace, name, err := cache.SplitMetaNamespaceKey(key)
	if err != nil {
		return err
	}
	if namespace != vac.namespace {
		return nil
	}
	return vac.reconcile(name)
}

func (vac *VolumeAttachmentController) reconcile(vaName string) (err error) {
	va, err := vac.ds.GetLHVolumeAttachment(vaName)
	if err != nil {
		if !apierrors.IsNotFound(err) {
			return err
		}
		return nil
	}

	isResponsible, err := vac.isResponsibleFor(va)
	if err != nil {
		return err
	}
	if !isResponsible {
		return nil
	}

	vol, err := vac.ds.GetVolume(va.Spec.Volume)
	if err != nil {
		if apierrors.IsNotFound(err) {
			if !va.DeletionTimestamp.IsZero() {
				return vac.ds.RemoveFinalizerForLHVolumeAttachment(va)
			}
			return nil
		}
		return err
	}

	existingVA := va.DeepCopy()
	existingVol := vol.DeepCopy()
	defer func() {
		if err != nil {
			return
		}
		if !reflect.DeepEqual(existingVol.Spec, vol.Spec) {
			if _, err = vac.ds.UpdateVolume(vol); err != nil {
				return
			}

		}
		if !reflect.DeepEqual(existingVA.Spec, va.Spec) {
			if _, err = vac.ds.UpdateLHVolumeAttachment(va); err != nil {
				return
			}
		}
		if !reflect.DeepEqual(existingVA.Status, va.Status) {
			if _, err = vac.ds.UpdateLHVolumeAttachmentStatus(va); err != nil {
				return
			}
		}
	}()

	// Note that in this controller the desire state is recorded in VA.Spec
	// and the current state of the world is recorded inside volume CR

	vac.handleNodeCordoned(va, vol)

	vac.handleVolumeDetachment(va, vol)

	if err := vac.handleVolumeAttachment(va, vol); err != nil {
		return err
	}

	vac.handleVolumeMigration(va, vol)

	return vac.handleVAStatusUpdate(va, vol)
}

// handleNodeCordoned delete ui attachment ticket from the va when the target node is cordened
func (vac *VolumeAttachmentController) handleNodeCordoned(va *longhorn.VolumeAttachment, vol *longhorn.Volume) {
	log := getLoggerForLHVolumeAttachment(vac.logger, va)

	detachManuallyAttachedVolumesWhenCordoned, err := vac.ds.GetSettingAsBool(types.SettingNameDetachManuallyAttachedVolumesWhenCordoned)
	if err != nil {
		log.WithError(err).Warnf("Failed to get %v setting", types.SettingNameDetachManuallyAttachedVolumesWhenCordoned)
		return
	}

	var manualAttachmentTicket *longhorn.AttachmentTicket
	for _, attachmentTicket := range va.Spec.AttachmentTickets {
		if attachmentTicket.Type == longhorn.AttacherTypeLonghornAPI {
			manualAttachmentTicket = attachmentTicket
			break
		}
	}

	if manualAttachmentTicket != nil {
		unschedulable, err := vac.ds.IsKubeNodeUnschedulable(manualAttachmentTicket.NodeID)
		if err != nil {
			log.WithError(err).Warnf("Failed to check if node %v schedulable", manualAttachmentTicket.NodeID)
			return
		}
		if unschedulable {
			if !detachManuallyAttachedVolumesWhenCordoned {
				msg := fmt.Sprintf("Failed to detach manually attached volume due to %v is set to false", types.SettingNameDetachManuallyAttachedVolumesWhenCordoned)
				vac.eventRecorder.Event(va, corev1.EventTypeWarning, constant.EventReasonDetachedUnexpectedly, msg)
				return
			}

			log.Infof("Deleting manual attachment ticket %v due to node is unschedulable", manualAttachmentTicket.ID)
			delete(va.Spec.AttachmentTickets, manualAttachmentTicket.ID)
		}
	}
}

func (vac *VolumeAttachmentController) handleVolumeMigration(va *longhorn.VolumeAttachment, vol *longhorn.Volume) {
	if !util.IsMigratableVolume(vol) {
		return
	}

	// If a volume was migrating and became detached (or is being detached):
	// - We no longer know which node it was migrating from or to.
	// - We cannot do an "online" migration anyways, because the volume already crashed.
	// Now, we cancel the migration and wait to proceed until the volume is again exclusively attached.
	if vol.Spec.NodeID == "" {
		if vol.Spec.MigrationNodeID != "" {
			vol.Spec.MigrationNodeID = ""
			log := getLoggerForMigratingLHVolumeAttachment(vac.logger, va, vol)
			log.Warn("Cancelling migration for detached volume")
		}
		return
	}

	vac.handleVolumeMigrationStart(va, vol)
	vac.handleVolumeMigrationConfirmation(va, vol)
	vac.handleVolumeMigrationRollback(va, vol)
}

func (vac *VolumeAttachmentController) handleVolumeMigrationStart(va *longhorn.VolumeAttachment, vol *longhorn.Volume) {
	if util.IsVolumeMigrating(vol) {
		return
	}
	// migration start
	// if the volume is currently attached by a csi attachment ticket and there is another
	// csi attachment ticket requesting a different node
	if vol.Status.State != longhorn.VolumeStateAttached ||
		vol.Status.CurrentNodeID != vol.Spec.NodeID {
		return
	}

	if !hasCSIAttachmentTicketRequestingNode(vol.Spec.NodeID, va, vol) {
		return
	}
	// Found one csi attachmentTicket that is requesting volume to attach to the current node

	if attachmentTicket := getCSIAttachmentTicketNotRequestingNode(vol.Spec.NodeID, va, vol); attachmentTicket != nil {
		log := getLoggerForMigratingLHVolumeAttachment(vac.logger, va, vol)

		// Require the target node to be fully Ready before starting migration.
		// If migration is initiated while the target node is still recovering (e.g.,
		// after a node restart), controllers across the cluster may transiently observe
		// inconsistent node readiness, causing rapid engine CR ownership flapping.
		// During that window, the volume controller's cleanup logic can misidentify the
		// engine actively serving I/O as an "extra" and delete it, causing immediate I/O
		// failure for the workload. Deferring migration until Ready=True ensures the
		// node's controllers are stable before a migration engine is created.
		targetNode, err := vac.ds.GetNodeRO(attachmentTicket.NodeID)
		if err != nil {
			log.WithError(err).Warnf("Failed to get node %v for migration readiness check", attachmentTicket.NodeID)
			vac.enqueueVolumeAttachmentAfter(va, 10*time.Second)
			return
		}
		readyCond := types.GetCondition(targetNode.Status.Conditions, longhorn.NodeConditionTypeReady)
		if readyCond.Status != longhorn.ConditionStatusTrue {
			log.Infof("Pending migration attachment ticket %v: target node %v not ready (reason: %v)", attachmentTicket.ID, attachmentTicket.NodeID, readyCond.Reason)
			vac.enqueueVolumeAttachmentAfter(va, 10*time.Second)
			return
		}

		// Do not start migration while the current engine is rebuilding replicas or purging snapshots.
		blocked, reason, err := vac.isMigrationBlockedByActiveEngine(vol, attachmentTicket.NodeID)
		if err != nil {
			log.WithError(err).Warn("Failed to check the current engine before starting migration")
			vac.enqueueVolumeAttachmentAfter(va, 10*time.Second)
			return
		}
		if blocked {
			log.Infof("Pending migration attachment ticket %v: %v", attachmentTicket.ID, reason)
			return
		}

		// Found one csi attachmentTicket that is requesting volume to attach to a different node
		vol.Spec.MigrationNodeID = attachmentTicket.NodeID
		log.Info("Starting migration")
	}
}

func (vac *VolumeAttachmentController) handleVolumeMigrationConfirmation(va *longhorn.VolumeAttachment, vol *longhorn.Volume) {
	// Migration has not been started yet
	if vol.Status.CurrentMigrationNodeID == "" {
		return
	}

	log := getLoggerForMigratingLHVolumeAttachment(vac.logger, va, vol)

	if hasCSIAttachmentTicketRequestingNode(vol.Spec.NodeID, va, vol) {
		return
	}

	// This is not technically a confirmation. However, there is no good reason to allow the volume to remain attached
	// under these conditions.
	// - Kubernetes does not want it attached to the old node.
	// - We can't get a migration engine up on the new down node.
	// Stop the migration and detach from the old node. If the upper layer changes nothing and the new node comes back,
	// the volume can exclusively attach to it.
	if downOrDeleted, err := vac.ds.IsNodeDownOrDeleted(vol.Status.CurrentMigrationNodeID); err != nil {
		log.WithError(err).Warn("Failed to check if node is down")
	} else if downOrDeleted {
		vol.Spec.NodeID = ""
		vol.Spec.MigrationNodeID = ""
		log = getLoggerForMigratingLHVolumeAttachment(vac.logger, va, vol)
		log.Warn("Detaching volume for attempted migration to down node")
		return
	}
	// We can consider a similar optimization for the case in which the old node is down. However, in that case, the
	// situation is eventually resolved when Longhorn realizes the old engine is no longer running (we have to wait
	// until Kubernetes tries to evict its instance-manager). Then, the volume becomes detached automatically and the
	// migration ends. For now, the existing behavior seems safest.

	if !vac.isVolumeAvailableOnNode(vol.Name, vol.Status.CurrentMigrationNodeID) {
		log.Warn("Waiting to confirm migration until migration engine is ready")
		return
	}

	migratingEngineSnapSynced, err := vac.checkMigratingEngineSyncSnapshots(va, vol)
	if err != nil {
		log.WithError(err).Warn("Failed to check migrating engine snapshot status")
	}
	if !migratingEngineSnapSynced {
		log.Warn("Waiting to confirm migration until snapshots have synced")
		return
	}

	vol.Spec.NodeID = vol.Status.CurrentMigrationNodeID
	vol.Spec.MigrationNodeID = ""
	if types.IsDataEngineV2(vol.Spec.DataEngine) {
		// The migration engine runs on the new node, so keep it there instead of on the engine node chosen for
		// the old one.
		vol.Spec.EngineNodeID = ""
	}
	log = getLoggerForMigratingLHVolumeAttachment(vac.logger, va, vol)
	log.Info("Confirming migration")
}

func (vac *VolumeAttachmentController) checkMigratingEngineSyncSnapshots(va *longhorn.VolumeAttachment, vol *longhorn.Volume) (bool, error) {
	engines, err := vac.ds.ListVolumeEnginesRO(vol.Name)
	if err != nil {
		return false, err
	}

	var migratingEngine *longhorn.Engine
	var oldEngine *longhorn.Engine
	for _, e := range engines {
		if e.Spec.Active {
			oldEngine = e
			continue
		}
		if e.Spec.NodeID == vol.Spec.MigrationNodeID {
			migratingEngine = e
		}
	}

	if oldEngine == nil {
		return false, fmt.Errorf("failed to find the active engine for volume %v", vol.Name)
	}

	if migratingEngine == nil {
		return false, fmt.Errorf("failed to find the migrating engine for volume %v", vol.Name)
	}

	if !hasSameKeys(oldEngine.Status.Snapshots, migratingEngine.Status.Snapshots) {
		vac.logger.Infof("Volume migration (%v) is in progress for synchronizing snapshots", vol.Name)
		// there is a chance that synchronizing engine snapshots does not finish and volume attachment controller will not receive changes anymore
		// check volumeAttachments again  to ensure that migration will be finished
		vac.enqueueVolumeAttachmentAfter(va, 10*time.Second)
		return false, nil
	}

	return true, nil
}

func hasSameKeys(map1, map2 map[string]*longhorn.SnapshotInfo) bool {
	if len(map1) != len(map2) {
		return false
	}

	for key := range map1 {
		if _, ok := map2[key]; !ok {
			return false
		}
	}

	return true
}

func (vac *VolumeAttachmentController) handleVolumeMigrationRollback(va *longhorn.VolumeAttachment, vol *longhorn.Volume) {
	// Nothing to rollback
	if vol.Spec.MigrationNodeID == "" {
		return
	}

	if !hasCSIAttachmentTicketRequestingNode(vol.Spec.MigrationNodeID, va, vol) {
		vol.Spec.MigrationNodeID = ""
		log := getLoggerForMigratingLHVolumeAttachment(vac.logger, va, vol)
		log.Info("Rolling back migration")
	}
}

func (vac *VolumeAttachmentController) handleVolumeDetachment(va *longhorn.VolumeAttachment, vol *longhorn.Volume) {
	log := getLoggerForLHVolumeAttachment(vac.logger, va)

	// Volume is already trying to detach
	if vol.Spec.NodeID == "" {
		return
	}

	if !vac.shouldDoDetach(va, vol) {
		return
	}

	log.Infof("Volume %v is selected to detach from node %v", vol.Name, vol.Spec.NodeID)

	// There is no attachment ticket that request the current vol.Spec.NodeID.
	// Therefore, set desire state of volume to empty
	vol.Spec.NodeID = ""
	// reset the attachment parameter for vol
	setAttachmentParameter(map[string]string{}, vol)
}

func (vac *VolumeAttachmentController) shouldDoDetach(va *longhorn.VolumeAttachment, vol *longhorn.Volume) bool {
	log := getLoggerForLHVolumeAttachment(vac.logger, va)
	// For auto salvage logic
	// TODO: create Auto Salvage controller to handle this logic instead of AD controller
	if vol.Status.Robustness == longhorn.VolumeRobustnessFaulted {
		return true
	}
	if util.IsMigratableVolume(vol) && util.IsVolumeMigrating(vol) {
		// if the volume is migrating, the detachment will be handled by handleVolumeMigration()
		return false
	}

	currentAttachmentTickets := map[string]*longhorn.AttachmentTicket{}
	attachmentTicketsOnOtherNodes := map[string]*longhorn.AttachmentTicket{}
	for _, attachmentTicket := range va.Spec.AttachmentTickets {
		// For the RWX volume attachment, VolumeAttachment controller will not directly handle
		// the tickets from the CSI plugin. Instead, ShareManager controller will add a
		// AttacherTypeShareManagerController ticket (as the summarization of CSI tickets) then
		// the VolumeAttachment controller is responsible for handling the AttacherTypeShareManagerController
		// tickets only. See more at https://github.com/longhorn/longhorn-manager/pull/1541#issuecomment-1429044946
		if isCSIAttacherTicketOfRegularRWXVolume(attachmentTicket, vol) {
			continue
		}
		if attachmentTicket.NodeID == vol.Spec.NodeID && verifyAttachmentParameters(attachmentTicket.Parameters, vol) {
			currentAttachmentTickets[attachmentTicket.ID] = attachmentTicket
		}
		if attachmentTicket.NodeID != vol.Spec.NodeID {
			attachmentTicketsOnOtherNodes[attachmentTicket.ID] = attachmentTicket
		}
	}

	if len(currentAttachmentTickets) == 0 {
		log.Infof("Should detach volume %v because there is no matching attachment ticket", vol.Spec.NodeID)
		return true
	}

	// Check if there is any workload ticket regardless of frontend on other nodes
	// If exist, detach and interrupt the current ticket.
	if !hasUninterruptibleTicket(currentAttachmentTickets, vol) && hasWorkloadTicket(attachmentTicketsOnOtherNodes, longhorn.AnyValue) {
		log.Info("Workload attachment ticket interrupted snapshot/backup attachment tickets")
		return true
	}

	return false
}

func hasUninterruptibleTicket(attachmentTickets map[string]*longhorn.AttachmentTicket, vol *longhorn.Volume) bool {
	isInterruptibleTicket := func(ticket *longhorn.AttachmentTicket) bool {
		if ticket.Type == longhorn.AttacherTypeSnapshotController ||
			ticket.Type == longhorn.AttacherTypeBackupController ||
			// Allow interrupting clone copy-completed-awaiting-healthy state
			(ticket.Type == longhorn.AttacherTypeVolumeCloneController && vol.Status.CloneStatus.State == longhorn.VolumeCloneStateCopyCompletedAwaitingHealthy) {
			return true
		}
		return false
	}
	for _, ticket := range attachmentTickets {
		if !isInterruptibleTicket(ticket) {
			return true
		}
	}
	return false
}

func hasWorkloadTicket(attachmentTickets map[string]*longhorn.AttachmentTicket, disableFrontend string) bool {
	for _, ticket := range attachmentTickets {
		if ticket.Type == longhorn.AttacherTypeCSIAttacher ||
			ticket.Type == longhorn.AttacherTypeLonghornAPI ||
			ticket.Type == longhorn.AttacherTypeShareManagerController {
			if disableFrontend == longhorn.AnyValue {
				return true
			}
			if ticket.Parameters != nil {
				value, ok := ticket.Parameters[longhorn.AttachmentParameterDisableFrontend]
				if ok && value == disableFrontend {
					return true
				}
			}
		}
	}
	return false
}

func (vac *VolumeAttachmentController) handleVolumeAttachment(va *longhorn.VolumeAttachment, vol *longhorn.Volume) error {
	log := getLoggerForLHVolumeAttachment(vac.logger, va)

	// Wait for volume to be fully detached
	if !isVolumeFullyDetached(vol) {
		return nil
	}

	// For auto salvage logic
	// TODO: create Auto Salvage controller to handle this logic instead of AD controller
	if vol.Status.Robustness == longhorn.VolumeRobustnessFaulted {
		return nil
	}

	attachmentTicket := vac.selectAttachmentTicketToAttach(va, vol)
	if attachmentTicket == nil {
		return nil
	}

	engineNodeID := ""
	if types.IsDataEngineV2(vol.Spec.DataEngine) {
		var found bool
		var waitReason string
		var err error
		engineNodeID, found, waitReason, err = vac.selectV2EngineNode(vol, attachmentTicket)
		if err != nil {
			return errors.Wrapf(err, "failed to select the engine node for volume %v attaching to node %v", vol.Name, attachmentTicket.NodeID)
		}
		if !found {
			if waitReason != "" {
				vac.eventRecorder.Eventf(vol, corev1.EventTypeWarning, constant.EventReasonWaitForEngineNode,
					"Cannot attach to v2 initiator-only node %v: %v", attachmentTicket.NodeID, waitReason)
			}
			log.Debugf("Waiting for a node that can run the engine of volume %v before attaching it to initiator-only node %v", vol.Name, attachmentTicket.NodeID)
			vac.enqueueVolumeAttachmentAfter(va, 10*time.Second)
			return nil
		}
	}

	log.Infof("Volume %v is selected to attach to node %v, ticket %+v", vol.Name, attachmentTicket.NodeID, attachmentTicket)

	vol.Spec.NodeID = attachmentTicket.NodeID
	if types.IsDataEngineV2(vol.Spec.DataEngine) {
		vol.Spec.EngineNodeID = engineNodeID
	}
	setAttachmentParameter(attachmentTicket.Parameters, vol)
	return nil
}

// selectV2EngineNode picks where the engine of a v2 volume runs for an attachment with the given
// ticket: an empty result means the attach node, and found is false while no replica is usable yet.
// waitReason tells what has to change first. A node being upgraded is not chosen, since it looks idle
// only because the upgrade moved its engines away.
func (vac *VolumeAttachmentController) selectV2EngineNode(vol *longhorn.Volume, ticket *longhorn.AttachmentTicket) (engineNodeID string, found bool, waitReason string, err error) {
	initiatorOnly, err := vac.ds.IsV2DataEngineInitiatorOnlyForNode(ticket.NodeID)
	if err != nil && !apierrors.IsNotFound(err) {
		return "", false, "", err
	}
	temporaryNodeID, err := vac.getLiveUpgradeTemporaryNode(vol)
	if err != nil {
		return "", false, "", err
	}
	if !initiatorOnly {
		return temporaryNodeID, true, "", nil
	}
	// The webhook does not catch a ticket created before the node became initiator-only.
	if reason := types.V2InitiatorOnlyUnsupportedReason(vol, types.AttachmentDisablesFrontend(vol, ticket.Parameters)); reason != "" {
		return "", false, reason, nil
	}
	if temporaryNodeID != "" {
		return temporaryNodeID, true, "", nil
	}

	replicas, err := vac.ds.ListVolumeReplicasRO(vol.Name)
	if err != nil {
		return "", false, "", err
	}
	upgradingNodes, err := vac.getNodesInLiveUpgrade()
	if err != nil {
		return "", false, "", err
	}
	var healthyNodes, scheduledNodes, nonTargetReplicaNodes, unavailableReplicaNodes, upgradingReplicaNodes []string
	for _, r := range replicas {
		if r.DeletionTimestamp != nil || r.Spec.NodeID == "" || r.Spec.FailedAt != "" {
			continue
		}
		canHost, err := vac.ds.CanHostV2Target(r.Spec.NodeID)
		if err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return "", false, "", err
		}
		if !canHost {
			nonTargetReplicaNodes = append(nonTargetReplicaNodes, r.Spec.NodeID)
			continue
		}
		unavailable, err := vac.ds.IsNodeDownOrDeletedOrMissingManager(r.Spec.NodeID)
		if err != nil {
			return "", false, "", err
		}
		if unavailable {
			unavailableReplicaNodes = append(unavailableReplicaNodes, r.Spec.NodeID)
			continue
		}
		if upgradingNodes[r.Spec.NodeID] {
			upgradingReplicaNodes = append(upgradingReplicaNodes, r.Spec.NodeID)
			continue
		}
		if r.Spec.HealthyAt != "" {
			healthyNodes = append(healthyNodes, r.Spec.NodeID)
		} else {
			scheduledNodes = append(scheduledNodes, r.Spec.NodeID)
		}
	}
	candidates := healthyNodes
	if len(candidates) == 0 {
		candidates = scheduledNodes
	}
	if len(candidates) == 0 {
		if len(upgradingReplicaNodes) > 0 {
			sort.Strings(upgradingReplicaNodes)
			return "", false, fmt.Sprintf("the instance managers of the replica nodes %v are being upgraded", upgradingReplicaNodes), nil
		}
		if len(nonTargetReplicaNodes) > 0 {
			sort.Strings(nonTargetReplicaNodes)
			return "", false, fmt.Sprintf("the replicas are on nodes %v that cannot run the engine. Move the replicas to nodes that can run v2 targets", nonTargetReplicaNodes), nil
		}
		if len(unavailableReplicaNodes) > 0 {
			sort.Strings(unavailableReplicaNodes)
			return "", false, fmt.Sprintf("the replica nodes %v are down", unavailableReplicaNodes), nil
		}
		return "", false, "", nil
	}

	// The engine stays there for the whole attachment, and an instance manager can stay away for a while,
	// for example on a cordoned node.
	var running []string
	for _, nodeID := range candidates {
		if _, err := vac.ds.GetRunningInstanceManagerByNodeRO(nodeID, longhorn.DataEngineTypeV2); err != nil {
			if types.ErrorIsNotFound(err) {
				continue
			}
			return "", false, "", err
		}
		running = append(running, nodeID)
	}
	if len(running) > 0 {
		candidates = running
	}

	sort.Strings(candidates)
	chosen, minEngines := "", 0
	for _, nodeID := range candidates {
		engines, err := vac.ds.ListEnginesByNodeRO(nodeID)
		if err != nil {
			return "", false, "", err
		}
		if chosen == "" || len(engines) < minEngines {
			chosen, minEngines = nodeID, len(engines)
		}
	}
	return chosen, true, "", nil
}

// getLiveUpgradeTemporaryNode returns the node a running live upgrade moved the engine to, or an empty
// string if there is none or that node cannot run the engine now.
func (vac *VolumeAttachmentController) getLiveUpgradeTemporaryNode(vol *longhorn.Volume) (string, error) {
	if vol.Spec.EngineNodeID == "" {
		return "", nil
	}
	imus, err := vac.ds.ListInstanceManagerUpgradesRO()
	if err != nil {
		return "", err
	}
	for _, imu := range imus {
		switch imu.Status.State {
		case longhorn.InstanceManagerUpgradeStateRelocatingEngines,
			longhorn.InstanceManagerUpgradeStateWaitingForSourceIM,
			longhorn.InstanceManagerUpgradeStateRestoringEngines:
		default:
			continue
		}
		if reloc, ok := imu.Status.Engines[vol.Name]; ok && reloc.TemporaryNodeID == vol.Spec.EngineNodeID {
			usable, err := vac.canRunV2EngineNow(reloc.TemporaryNodeID)
			if err != nil || !usable {
				return "", err
			}
			return reloc.TemporaryNodeID, nil
		}
	}
	return "", nil
}

func (vac *VolumeAttachmentController) getNodesInLiveUpgrade() (map[string]bool, error) {
	imus, err := vac.ds.ListInstanceManagerUpgradesRO()
	if err != nil {
		return nil, err
	}
	nodes := map[string]bool{}
	for _, imu := range imus {
		if imu.Status.State == longhorn.InstanceManagerUpgradeStateRelocatingEngines ||
			imu.Status.State == longhorn.InstanceManagerUpgradeStateWaitingForSourceIM {
			nodes[imu.Spec.NodeID] = true
		}
	}
	return nodes, nil
}

func (vac *VolumeAttachmentController) canRunV2EngineNow(nodeID string) (bool, error) {
	canHost, err := vac.ds.CanHostV2Target(nodeID)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	if !canHost {
		return false, nil
	}
	unavailable, err := vac.ds.IsNodeDownOrDeletedOrMissingManager(nodeID)
	if err != nil || unavailable {
		return false, err
	}
	if _, err := vac.ds.GetRunningInstanceManagerByNodeRO(nodeID, longhorn.DataEngineTypeV2); err != nil {
		if types.ErrorIsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (vac *VolumeAttachmentController) selectAttachmentTicketToAttach(va *longhorn.VolumeAttachment,
	vol *longhorn.Volume) *longhorn.AttachmentTicket {
	log := getLoggerForLHVolumeAttachment(vac.logger, va)

	ticketCandidates := []*longhorn.AttachmentTicket{}
	for _, attachmentTicket := range va.Spec.AttachmentTickets {
		if isCSIAttacherTicketOfRegularRWXVolume(attachmentTicket, vol) {
			continue
		}
		ticketCandidates = append(ticketCandidates, attachmentTicket)
	}

	maxAttacherPriorityLevel := 0
	for _, attachmentTicket := range ticketCandidates {
		priorityLevel := longhorn.GetAttacherPriorityLevel(attachmentTicket.Type)
		if priorityLevel > maxAttacherPriorityLevel {
			maxAttacherPriorityLevel = priorityLevel
		}
	}

	highPriorityTicketCandidates := []*longhorn.AttachmentTicket{}
	for _, attachmentTicket := range ticketCandidates {
		priorityLevel := longhorn.GetAttacherPriorityLevel(attachmentTicket.Type)
		if priorityLevel == maxAttacherPriorityLevel {
			highPriorityTicketCandidates = append(highPriorityTicketCandidates, attachmentTicket)
		}
	}

	// If a volume was migrating and became detached:
	// - We no longer know which node it was migrating from or to.
	// - We cannot do an "online" migration anyways, because the volume already crashed.
	// Now, we refuse to attach the volume again until the caller resolves the situation by reducing the number of
	// attachment tickets to one.
	if util.IsMigratableVolume(vol) &&
		maxAttacherPriorityLevel == longhorn.AttacherPriorityLevelCSIAttacher &&
		len(highPriorityTicketCandidates) > 1 {
		// The check uses > 1, but there should be only two tickets, so log two NodeIDs.
		log.Warnf("Volume migration between %v and %v failed; detach volume from extra node to resume",
			highPriorityTicketCandidates[0].NodeID, highPriorityTicketCandidates[1].NodeID)
		return nil
	}

	// TODO: sort by time

	// sort by name
	if len(highPriorityTicketCandidates) == 0 {
		return nil
	}
	shortestNameAttachmentTicket := highPriorityTicketCandidates[0]
	for _, attachmentTicket := range highPriorityTicketCandidates {
		if attachmentTicket.ID < shortestNameAttachmentTicket.ID {
			shortestNameAttachmentTicket = attachmentTicket
		}
	}

	return shortestNameAttachmentTicket
}

func (vac *VolumeAttachmentController) handleVAStatusUpdate(va *longhorn.VolumeAttachment, vol *longhorn.Volume) error {
	if va.Status.AttachmentTicketStatuses == nil {
		va.Status.AttachmentTicketStatuses = make(map[string]*longhorn.AttachmentTicketStatus)
	}

	// Attachment ticket that desires detaching
	for _, attachmentTicketStatus := range va.Status.AttachmentTicketStatuses {
		if _, ok := va.Spec.AttachmentTickets[attachmentTicketStatus.ID]; !ok {
			vac.updateStatusForDesiredDetachingAttachmentTicket(attachmentTicketStatus.ID, va)
		}
	}

	// Attachment that requests to attach
	for _, attachmentTicket := range va.Spec.AttachmentTickets {
		vac.updateStatusForDesiredAttachingAttachmentTicket(attachmentTicket.ID, va, vol)
	}
	return nil
}

func (vac *VolumeAttachmentController) updateStatusForDesiredDetachingAttachmentTicket(attachmentTicketID string, va *longhorn.VolumeAttachment) {
	delete(va.Status.AttachmentTicketStatuses, attachmentTicketID)
}

func (vac *VolumeAttachmentController) updateStatusForDesiredAttachingAttachmentTicket(attachmentTicketID string, va *longhorn.VolumeAttachment, vol *longhorn.Volume) {
	log := getLoggerForLHVolumeAttachment(vac.logger, va)

	if _, ok := va.Status.AttachmentTicketStatuses[attachmentTicketID]; !ok {
		va.Status.AttachmentTicketStatuses[attachmentTicketID] = &longhorn.AttachmentTicketStatus{
			ID: attachmentTicketID,
			// TODO: handle condition initialization here
		}
	}

	attachmentTicket := va.Spec.AttachmentTickets[attachmentTicketID]
	attachmentTicketStatus := va.Status.AttachmentTicketStatuses[attachmentTicketID]

	defer func() {
		attachmentTicketStatus.Generation = attachmentTicket.Generation
	}()

	if isCSIAttacherTicketOfRegularRWXVolume(attachmentTicket, vol) {
		if isVolumeShareAvailable(vol) {
			attachmentTicketStatus.Satisfied = true
			attachmentTicketStatus.Conditions = types.SetCondition(
				attachmentTicketStatus.Conditions,
				longhorn.AttachmentStatusConditionTypeSatisfied,
				longhorn.ConditionStatusTrue,
				"",
				"The attachment ticket is satisfied",
			)
			return
		}
		attachmentTicketStatus.Satisfied = false
		attachmentTicketStatus.Conditions = types.SetCondition(
			attachmentTicketStatus.Conditions,
			longhorn.AttachmentStatusConditionTypeSatisfied,
			longhorn.ConditionStatusFalse,
			"",
			"Waiting for volume share to be available",
		)

		return
	}

	if isMigratingCSIAttacherTicket(attachmentTicket, vol) {
		if vac.isVolumeAvailableOnNode(vol.Name, attachmentTicket.NodeID) {
			attachmentTicketStatus.Satisfied = true
			attachmentTicketStatus.Conditions = types.SetCondition(
				attachmentTicketStatus.Conditions,
				longhorn.AttachmentStatusConditionTypeSatisfied,
				longhorn.ConditionStatusTrue,
				"",
				"The migrating attachment ticket is satisfied",
			)
			return
		}
		attachmentTicketStatus.Satisfied = false
		attachmentTicketStatus.Conditions = types.SetCondition(
			attachmentTicketStatus.Conditions,
			longhorn.AttachmentStatusConditionTypeSatisfied,
			longhorn.ConditionStatusFalse,
			"",
			fmt.Sprintf("waiting for volume to migrate to node %v", attachmentTicket.NodeID),
		)

		return
	}

	if vol.Status.CurrentNodeID == "" || vol.Status.State != longhorn.VolumeStateAttached {
		attachmentTicketStatus.Satisfied = false
		attachmentTicketStatus.Conditions = types.SetCondition(
			attachmentTicketStatus.Conditions,
			longhorn.AttachmentStatusConditionTypeSatisfied,
			longhorn.ConditionStatusFalse,
			"",
			"",
		)

		// TODO: check if the engine image is ready on the node
		// check if the node is down
		// to set the condition for the client to consume
		return
	}

	if attachmentTicket.NodeID != vol.Status.CurrentNodeID {
		attachmentTicketStatus.Satisfied = false

		reason, message, err := vac.migrationWaitCondition(attachmentTicket, vol)
		if err != nil {
			log.WithError(err).Warn("Failed to check the current engine for the migration attachment ticket")
		}
		if message == "" {
			message = fmt.Sprintf("the volume is currently attached to different node %v ", vol.Status.CurrentNodeID)
		}

		attachmentTicketStatus.Conditions = types.SetCondition(
			attachmentTicketStatus.Conditions,
			longhorn.AttachmentStatusConditionTypeSatisfied,
			longhorn.ConditionStatusFalse,
			reason,
			message,
		)
		return
	}

	if vol.Status.CurrentNodeID == attachmentTicket.NodeID && vol.Status.State == longhorn.VolumeStateAttached {
		if !verifyAttachmentParameters(attachmentTicket.Parameters, vol) {
			attachmentTicketStatus.Satisfied = false
			cond := types.GetCondition(attachmentTicketStatus.Conditions, longhorn.AttachmentStatusConditionTypeSatisfied)
			if cond.Reason != longhorn.AttachmentStatusConditionReasonAttachedWithIncompatibleParameters {
				log.Warnf("Volume %v has already attached to node %v with incompatible parameters", vol.Name, vol.Status.CurrentNodeID)
			}
			attachmentTicketStatus.Conditions = types.SetCondition(
				attachmentTicketStatus.Conditions,
				longhorn.AttachmentStatusConditionTypeSatisfied,
				longhorn.ConditionStatusFalse,
				longhorn.AttachmentStatusConditionReasonAttachedWithIncompatibleParameters,
				fmt.Sprintf("volume %v has already attached to node %v with incompatible parameters", vol.Name, vol.Status.CurrentNodeID),
			)
			return
		}
		attachmentTicketStatus.Satisfied = true
		attachmentTicketStatus.Conditions = types.SetCondition(
			attachmentTicketStatus.Conditions,
			longhorn.AttachmentStatusConditionTypeSatisfied,
			longhorn.ConditionStatusTrue,
			"",
			"",
		)
	}
}

func verifyAttachmentParameters(parameters map[string]string, vol *longhorn.Volume) bool {
	disableFrontendString, ok := parameters["disableFrontend"]
	if !ok || disableFrontendString == longhorn.FalseValue {
		return !vol.Spec.DisableFrontend
	} else if disableFrontendString == longhorn.TrueValue {
		return vol.Spec.DisableFrontend
	}
	return true
}

func setAttachmentParameter(parameters map[string]string, vol *longhorn.Volume) {
	disableFrontendString, ok := parameters["disableFrontend"]
	if !ok || disableFrontendString == longhorn.FalseValue {
		vol.Spec.DisableFrontend = false
	} else if disableFrontendString == longhorn.TrueValue {
		vol.Spec.DisableFrontend = true
	}
	vol.Spec.LastAttachedBy = parameters["lastAttachedBy"]
}

func (vac *VolumeAttachmentController) isResponsibleFor(va *longhorn.VolumeAttachment) (bool, error) {
	var err error
	defer func() {
		err = errors.Wrap(err, "error while checking isResponsibleFor")
	}()

	volume, err := vac.ds.GetVolumeRO(va.Spec.Volume)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, err
	}
	return vac.controllerID == volume.Status.OwnerID, nil
}

func getLoggerForLHVolumeAttachment(logger logrus.FieldLogger, va *longhorn.VolumeAttachment) *logrus.Entry {
	return logger.WithFields(
		logrus.Fields{
			"longhornVolumeAttachment": va.Name,
		},
	)
}

func getLoggerForMigratingLHVolumeAttachment(logger logrus.FieldLogger, va *longhorn.VolumeAttachment,
	vol *longhorn.Volume) *logrus.Entry {
	return getLoggerForLHVolumeAttachment(logger, va).WithFields(
		logrus.Fields{
			"nodeID":                 vol.Spec.NodeID,
			"currentNodeID":          vol.Status.CurrentNodeID,
			"migrationNodeID":        vol.Spec.MigrationNodeID,
			"currentMigrationNodeID": vol.Status.CurrentMigrationNodeID,
		},
	)
}

func isCSIAttacherTicketOfRegularRWXVolume(attachmentTicket *longhorn.AttachmentTicket, v *longhorn.Volume) bool {
	return isRegularRWXVolume(v) && isCSIAttacherTicket(attachmentTicket)
}

func isCSIAttacherTicket(ticket *longhorn.AttachmentTicket) bool {
	if ticket == nil {
		return false
	}
	return ticket.Type == longhorn.AttacherTypeCSIAttacher
}

func isMigratingCSIAttacherTicket(attachmentTicket *longhorn.AttachmentTicket, vol *longhorn.Volume) bool {
	if attachmentTicket == nil || vol == nil {
		return false
	}
	isCSIAttacherTicket := attachmentTicket.Type == longhorn.AttacherTypeCSIAttacher
	isMigratingTicket := attachmentTicket.NodeID == vol.Status.CurrentMigrationNodeID
	return util.IsMigratableVolume(vol) && util.IsVolumeMigrating(vol) && isCSIAttacherTicket && isMigratingTicket
}

func isVolumeShareAvailable(vol *longhorn.Volume) bool {
	return vol.Spec.AccessMode == longhorn.AccessModeReadWriteMany &&
		vol.Status.ShareState == longhorn.ShareManagerStateRunning &&
		vol.Status.ShareEndpoint != ""
}

func (vac *VolumeAttachmentController) isVolumeAvailableOnNode(volumeName, node string) bool {
	es, _ := vac.ds.ListVolumeEnginesRO(volumeName)
	volume, err := vac.ds.GetVolumeRO(volumeName)
	if err != nil {
		return false
	}

	var efs map[string]*longhorn.EngineFrontend
	var efForNode *longhorn.EngineFrontend
	if types.IsDataEngineV2(volume.Spec.DataEngine) {
		efs, err = vac.ds.ListVolumeEngineFrontendsRO(volumeName)
		if err != nil {
			return false
		}
		efForNode, err = getEngineFrontendForNode(efs, node)
		if err != nil || !isEngineFrontendReady(efForNode) {
			return false
		}
	}

	for _, e := range es {
		if types.IsDataEngineV1(volume.Spec.DataEngine) && e.Spec.NodeID != node {
			continue
		}
		if types.IsDataEngineV2(volume.Spec.DataEngine) && (efForNode == nil || efForNode.Spec.EngineName != e.Name) {
			continue
		}
		if e.DeletionTimestamp != nil {
			continue
		}
		if e.Spec.DesireState != longhorn.InstanceStateRunning || e.Status.CurrentState != longhorn.InstanceStateRunning {
			continue
		}
		hasAvailableReplica := false
		for _, mode := range e.Status.ReplicaModeMap {
			hasAvailableReplica = hasAvailableReplica || mode == longhorn.ReplicaModeRW
		}
		if !hasAvailableReplica {
			continue
		}
		return true
	}

	return false
}

func hasCSIAttachmentTicketRequestingNode(nodeID string, va *longhorn.VolumeAttachment, vol *longhorn.Volume) bool {
	for _, attachmentTicket := range va.Spec.AttachmentTickets {
		if attachmentTicket.Type != longhorn.AttacherTypeCSIAttacher {
			continue
		}
		if attachmentTicket.NodeID == nodeID && verifyAttachmentParameters(attachmentTicket.Parameters, vol) {
			return true
		}
	}
	return false
}

func getCSIAttachmentTicketNotRequestingNode(nodeID string, va *longhorn.VolumeAttachment, vol *longhorn.Volume) *longhorn.AttachmentTicket {
	for _, attachmentTicket := range va.Spec.AttachmentTickets {
		if attachmentTicket.Type != longhorn.AttacherTypeCSIAttacher {
			continue
		}
		if attachmentTicket.NodeID != nodeID && verifyAttachmentParameters(attachmentTicket.Parameters, vol) {
			return attachmentTicket
		}
	}
	return nil
}

// isMigrationBlockedByActiveEngine checks whether a live migration of the volume is blocked by its active engine, and
// returns the reason. The migration engine is never active before the migration is confirmed, so only the source
// engine is checked.
func (vac *VolumeAttachmentController) isMigrationBlockedByActiveEngine(vol *longhorn.Volume, migrationNodeID string) (blocked bool, reason string, err error) {
	es, err := vac.ds.ListVolumeEnginesRO(vol.Name)
	if err != nil {
		return false, "", err
	}

	if types.IsDataEngineV2(vol.Spec.DataEngine) && isV2EngineOnNode(vol, es, migrationNodeID) {
		return true, "an engine of the volume is on the node, so migrate to another node or move the engine first with spec.engineNodeID", nil
	}

	currentEngine, _, err := datastore.GetCurrentEngineAndExtras(vol, es)
	if err != nil {
		return false, "", err
	}

	blocked, reason = isMigrationBlockedByEngine(currentEngine)
	return blocked, reason, nil
}

// isV2EngineOnNode returns whether an engine of the volume is on the node, is being deleted there, or is to move there.
// The engines of a volume use the same replica connections and target name, so a second one on the node would cut the
// I/O of the first.
func isV2EngineOnNode(vol *longhorn.Volume, es map[string]*longhorn.Engine, nodeID string) bool {
	if vol.Spec.EngineNodeID == nodeID {
		return true
	}
	for _, e := range es {
		if e.Spec.NodeID == nodeID {
			return true
		}
	}
	return false
}

// migrationWaitCondition returns the MigrationPending reason and message for a CSI ticket of a migratable volume that
// is waiting for a migration that has not started yet because the current engine is blocked. It returns empty values
// when the ticket is not such a ticket or the migration is not blocked.
func (vac *VolumeAttachmentController) migrationWaitCondition(attachmentTicket *longhorn.AttachmentTicket, vol *longhorn.Volume) (reason, message string, err error) {
	if !isCSIAttacherTicket(attachmentTicket) || !verifyAttachmentParameters(attachmentTicket.Parameters, vol) {
		return "", "", nil
	}
	if !util.IsMigratableVolume(vol) || util.IsVolumeMigrating(vol) {
		return "", "", nil
	}

	blocked, blockingReason, err := vac.isMigrationBlockedByActiveEngine(vol, attachmentTicket.NodeID)
	if err != nil || !blocked {
		return "", "", err
	}

	message = fmt.Sprintf("waiting to migrate the volume to node %v: %v", attachmentTicket.NodeID, blockingReason)
	return longhorn.AttachmentStatusConditionReasonMigrationPending, message, nil
}
