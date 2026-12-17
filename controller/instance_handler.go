package controller

import (
	"context"
	"fmt"
	"io"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"

	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"

	corev1 "k8s.io/api/core/v1"

	imapi "github.com/longhorn/longhorn-instance-manager/pkg/api"
	imtypes "github.com/longhorn/longhorn-instance-manager/pkg/types"

	"github.com/longhorn/longhorn-manager/constant"
	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/engineapi"
	"github.com/longhorn/longhorn-manager/types"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

// errStaleInstanceReaped signals that createInstance only reaped a stale stopped
// record instead of creating an instance, so the caller must not treat it as a
// successful create (e.g. must not set SalvageExecuted).
var errStaleInstanceReaped = errors.New("stale stopped instance reaped")

// InstanceHandler can handle the state transition of correlated instance and
// engine/replica object. It assumed the instance it's going to operate with is using
// the SAME NAME from the engine/replica object
type InstanceHandler struct {
	ds                     *datastore.DataStore
	instanceManagerHandler InstanceManagerHandler
	eventRecorder          record.EventRecorder
	instanceGetter         func(*longhorn.InstanceManager, longhorn.DataEngineType, string, runtime.Object) (*longhorn.InstanceProcess, error)
}

type InstanceManagerHandler interface {
	GetInstance(obj interface{}) (*longhorn.InstanceProcess, error)
	CreateInstance(obj interface{}) (*longhorn.InstanceProcess, error)
	DeleteInstance(obj interface{}) error
	LogInstance(ctx context.Context, obj interface{}) (*engineapi.InstanceManagerClient, *imapi.LogStream, error)
}

func NewInstanceHandler(ds *datastore.DataStore, instanceManagerHandler InstanceManagerHandler, eventRecorder record.EventRecorder) *InstanceHandler {
	return &InstanceHandler{
		ds:                     ds,
		instanceManagerHandler: instanceManagerHandler,
		eventRecorder:          eventRecorder,
		instanceGetter:         getInstanceFromInstanceManager,
	}
}

func (h *InstanceHandler) setInstanceUnknown(status *longhorn.InstanceStatus) {
	status.CurrentState = longhorn.InstanceStateUnknown
	status.IP = ""
	status.StorageIP = ""
	status.Port = 0
	status.UblkID = 0
	status.UUID = ""
	h.resetInstanceErrorCondition(status)
}

func (h *InstanceHandler) syncStatusWithInstanceManager(log *logrus.Entry, im *longhorn.InstanceManager, instanceName string, spec *longhorn.InstanceSpec, status *longhorn.InstanceStatus, instances map[string]longhorn.InstanceProcess) {
	defer func() {
		if status.CurrentState == longhorn.InstanceStateStopped && !status.Starting {
			status.InstanceManagerName = ""
		}
	}()

	isDelinquent := false
	if im != nil {
		isDelinquent, _ = h.ds.IsNodeDelinquent(im.Spec.NodeID, spec.VolumeName)
	}

	if im == nil || im.Status.CurrentState == longhorn.InstanceManagerStateUnknown || isDelinquent {
		if status.Started {
			if status.CurrentState != longhorn.InstanceStateUnknown {
				log.Warnf("Marking the instance as state UNKNOWN since the related node %v of instance %v is down or deleted", spec.NodeID, instanceName)
			}
			status.CurrentState = longhorn.InstanceStateUnknown
		} else {
			status.CurrentState = longhorn.InstanceStateStopped
			status.CurrentImage = ""
		}
		status.IP = ""
		status.StorageIP = ""
		status.Port = 0
		status.UblkID = 0
		status.UUID = ""
		h.resetInstanceErrorCondition(status)
		return
	}

	if im.Status.CurrentState == longhorn.InstanceManagerStateStopped ||
		im.Status.CurrentState == longhorn.InstanceManagerStateError ||
		im.DeletionTimestamp != nil {
		if status.Started {
			if status.CurrentState != longhorn.InstanceStateError {
				logrus.Warnf("Marking the instance as state ERROR since failed to find the instance manager for the running instance %v", instanceName)
			}
			status.CurrentState = longhorn.InstanceStateError
		} else {
			status.CurrentState = longhorn.InstanceStateStopped
		}
		status.CurrentImage = ""
		status.IP = ""
		status.StorageIP = ""
		status.Port = 0
		status.UblkID = 0
		status.UUID = ""
		h.resetInstanceErrorCondition(status)
		return
	}

	if im.Status.CurrentState == longhorn.InstanceManagerStateStarting {
		if status.Started {
			if status.CurrentState != longhorn.InstanceStateError {
				logrus.Warnf("Marking the instance as state ERROR since the starting instance manager %v shouldn't contain the running instance %v", im.Name, instanceName)
			}
			status.CurrentState = longhorn.InstanceStateError
			status.CurrentImage = ""
			status.IP = ""
			status.StorageIP = ""
			status.Port = 0
			status.UblkID = 0
			status.UUID = ""
			h.resetInstanceErrorCondition(status)
		}
		return
	}

	instance, exists := instances[instanceName]
	if !exists {
		if status.Started {
			if status.CurrentState != longhorn.InstanceStateError {
				log.Warnf("Marking the instance as state ERROR since failed to find the instance status in instance manager %v for the running instance %v", im.Name, instanceName)
			}
			status.CurrentState = longhorn.InstanceStateError
		} else {
			status.CurrentState = longhorn.InstanceStateStopped
		}
		status.CurrentImage = ""
		status.IP = ""
		status.StorageIP = ""
		status.Port = 0
		status.UblkID = 0
		status.UUID = ""
		h.resetInstanceErrorCondition(status)
		return
	}

	if status.InstanceManagerName != "" && status.InstanceManagerName != im.Name {
		if types.IsDataEngineLocal(spec.DataEngine) {
			log.Infof("Rebinding local instance %v from instance manager %v to %v after rediscovery",
				instanceName, status.InstanceManagerName, im.Name)
		} else {
			log.Errorf("The related process of instance %v is found in the instance manager %v, but the instance manager name in the instance status is %v. "+
				"The instance manager name shouldn't change except for cleanup",
				instanceName, im.Name, status.InstanceManagerName)
		}
	}
	// `status.InstanceManagerName` should be set when the related instance process status
	// exists in the instance manager.
	// `status.InstanceManagerName` can be used to clean up the process in instance manager
	// and fetch log even if the instance status becomes `error` or `stopped`
	status.InstanceManagerName = im.Name

	switch instance.Status.State {
	case longhorn.InstanceStateStarting:
		status.CurrentState = longhorn.InstanceStateStarting
		status.CurrentImage = ""
		status.IP = ""
		status.StorageIP = ""
		status.Port = 0
		status.UblkID = 0
		status.UUID = ""
		h.resetInstanceErrorCondition(status)
	case longhorn.InstanceStateRunning:
		imPod, err := h.ds.GetPodRO(im.Namespace, im.Name)
		if err != nil {
			log.WithError(err).Errorf("Failed to get instance manager pod from %v", im.Name)
			return
		}

		if imPod == nil {
			log.Warnf("Instance manager pod from %v not exist in datastore", im.Name)
			return
		}

		storageIP, err := h.ds.GetStorageIPFromPodForIPFamily(imPod, im.Status.IPFamily)
		if err != nil {
			log.WithError(err).Warnf("Failed to get storage IP from instance manager pod %v", im.Name)
			return
		}
		// Change the state only when the addresses are usable.
		status.CurrentState = longhorn.InstanceStateRunning
		if status.StorageIP != storageIP {
			if status.StorageIP != "" {
				log.Warnf("Instance %v is state running in instance manager %s, but its status Storage IP %s does not match the instance manager recorded Storage IP %s", instanceName, im.Name, status.StorageIP, storageIP)
			}
			status.StorageIP = storageIP
		}

		if status.IP != im.Status.IP {
			if status.IP != "" {
				log.Warnf("Instance %v is state running in instance manager %s, but its status IP %s does not match the instance manager recorded IP %s", instanceName, im.Name, status.IP, im.Status.IP)
			}
			status.IP = im.Status.IP
		}
		if status.Port != int(instance.Status.PortStart) {
			if status.Port != 0 {
				log.Warnf("Instance %v is state running in instance manager %s, but its status Port %d does not match the instance manager recorded Port %d", instanceName, im.Name, status.Port, instance.Status.PortStart)
			}
			status.Port = int(instance.Status.PortStart)
		}
		if status.UblkID != instance.Status.UblkID {
			status.UblkID = instance.Status.UblkID
		}
		status.CurrentImage = h.getInstanceCurrentImage(log, im, spec, status.CurrentImage)

		if status.UUID != instance.Status.UUID {
			status.UUID = instance.Status.UUID
		}

		h.syncInstanceCondition(instance, status)
	case longhorn.InstanceStateSuspended:
		status.CurrentState = longhorn.InstanceStateSuspended

		imPod, err := h.ds.GetPodRO(im.Namespace, im.Name)
		if err != nil {
			log.WithError(err).Errorf("Failed to get instance manager pod from %v", im.Name)
			return
		}

		if imPod == nil {
			log.Warnf("Instance manager pod from %v not exist in datastore", im.Name)
			return
		}

		storageIP, err := h.ds.GetStorageIPFromPodForIPFamily(imPod, im.Status.IPFamily)
		if err != nil {
			log.WithError(err).Warnf("Failed to get storage IP from instance manager pod %v", im.Name)
			return
		}
		if status.StorageIP != storageIP {
			if status.StorageIP != "" {
				log.Warnf("Instance %v is state suspended in instance manager %s, but its status Storage IP %s does not match the instance manager recorded Storage IP %s", instanceName, im.Name, status.StorageIP, storageIP)
			}
			status.StorageIP = storageIP
		}

		if status.IP != im.Status.IP {
			if status.IP != "" {
				log.Warnf("Instance %v is state suspended in instance manager %s, but its status IP %s does not match the instance manager recorded IP %s", instanceName, im.Name, status.IP, im.Status.IP)
			}
			status.IP = im.Status.IP
		}
		if status.Port != int(instance.Status.PortStart) {
			if status.Port != 0 {
				log.Warnf("Instance %v is state suspended in instance manager %s, but its status Port %d does not match the instance manager recorded Port %d", instanceName, im.Name, status.Port, instance.Status.PortStart)
			}
			status.Port = int(instance.Status.PortStart)
		}
		if status.UblkID != instance.Status.UblkID {
			status.UblkID = instance.Status.UblkID
		}

		status.CurrentImage = h.getInstanceCurrentImage(log, im, spec, status.CurrentImage)

		if status.UUID != instance.Status.UUID {
			status.UUID = instance.Status.UUID
		}

		h.syncInstanceCondition(instance, status)

	case longhorn.InstanceStateStopping:
		if status.Started {
			status.CurrentState = longhorn.InstanceStateError
		} else {
			status.CurrentState = longhorn.InstanceStateStopping
		}
		status.CurrentImage = ""
		status.IP = ""
		status.StorageIP = ""
		status.Port = 0
		status.UblkID = 0
		status.UUID = ""
		h.resetInstanceErrorCondition(status)
	case longhorn.InstanceStateStopped:
		if status.Started {
			status.CurrentState = longhorn.InstanceStateError
		} else {
			status.CurrentState = longhorn.InstanceStateStopped
		}
		status.CurrentImage = ""
		status.IP = ""
		status.StorageIP = ""
		status.Port = 0
		status.UblkID = 0
		status.UUID = ""
		h.resetInstanceErrorCondition(status)
	case longhorn.InstanceStatePending:
		// A V2 instance manager knows the instance, but has not created it yet.
		//
		// A replica can be pending for a short time while the instance manager
		// creates it, or right after the instance manager finds its lvols. The
		// replica has not failed, so it is stopped. Otherwise the replica is
		// marked as failed, and a new volume with one replica stays faulted.
		// See https://github.com/longhorn/longhorn/issues/14899
		//
		// An engine frontend is pending while a restarted instance manager
		// recovers it from its persisted record. Its device keeps serving I/O,
		// so it is starting. Otherwise the volume is faulted during a live
		// instance manager upgrade. If the recovery fails, the instance manager
		// removes the frontend, and the missing instance becomes an error.
		// See https://github.com/longhorn/longhorn/issues/14809
		//
		// An engine stays pending only when its creation failed, so it is an
		// error.
		if instance.Status.Type == longhorn.InstanceTypeEngineFrontend {
			status.CurrentState = longhorn.InstanceStateStarting
		} else if status.Started || instance.Status.Type != longhorn.InstanceTypeReplica {
			if status.CurrentState != longhorn.InstanceStateError {
				log.Warnf("Instance %v is state %v, error message: %v", instanceName, instance.Status.State, instance.Status.ErrorMsg)
			}
			status.CurrentState = longhorn.InstanceStateError
		} else {
			status.CurrentState = longhorn.InstanceStateStopped
		}
		status.CurrentImage = ""
		status.IP = ""
		status.StorageIP = ""
		status.Port = 0
		status.UblkID = 0
		status.UUID = ""
		h.resetInstanceErrorCondition(status)
	default:
		if status.CurrentState != longhorn.InstanceStateError {
			log.Warnf("Instance %v is state %v, error message: %v", instanceName, instance.Status.State, instance.Status.ErrorMsg)
		}
		status.CurrentState = longhorn.InstanceStateError
		status.CurrentImage = ""
		status.IP = ""
		status.StorageIP = ""
		status.Port = 0
		status.UblkID = 0
		status.UUID = ""
		h.resetInstanceErrorCondition(status)
	}
}

// getInstanceCurrentImage returns the image that a running or suspended instance runs.
//
// A V1 instance runs the engine binary of spec.Image. Only record it when first
// started, since a later spec.Image change means a live upgrade, which updates
// CurrentImage on completion.
//
// A V2 instance runs inside its instance manager regardless of spec.Image, so record
// the instance manager image once its container is confirmed to run it. Keep the
// last known image until then, which is empty for a newly started instance.
func (h *InstanceHandler) getInstanceCurrentImage(log *logrus.Entry, im *longhorn.InstanceManager, spec *longhorn.InstanceSpec, currentImage string) string {
	if types.IsDataEngineV1(spec.DataEngine) {
		if currentImage == "" {
			return spec.Image
		}
		return currentImage
	}

	image, err := h.ds.GetInstanceManagerRunningImage(im)
	if err != nil {
		log.WithError(err).Warnf("Failed to get running image of instance manager %v", im.Name)
	}
	if image != "" {
		return image
	}
	return currentImage
}

func (h *InstanceHandler) syncInstanceCondition(instance longhorn.InstanceProcess, status *longhorn.InstanceStatus) {
	for condition, flag := range instance.Status.Conditions {
		conditionStatus := longhorn.ConditionStatusFalse
		if flag {
			conditionStatus = longhorn.ConditionStatusTrue
		}
		status.Conditions = types.SetCondition(status.Conditions, condition, conditionStatus, "", "")
	}
}

// resetInstanceErrorCondition resets the error condition to false when the instance is not running
func (h *InstanceHandler) resetInstanceErrorCondition(status *longhorn.InstanceStatus) {
	status.Conditions = types.SetCondition(status.Conditions, imtypes.EngineConditionFilesystemReadOnly, longhorn.ConditionStatusFalse, "", "")
}

// getNameFromObj will get the name from the object metadata, which will be used
// as podName later
func (h *InstanceHandler) getNameFromObj(obj runtime.Object) (string, error) {
	metadata, err := meta.Accessor(obj)
	if err != nil {
		return "", err
	}
	return metadata.GetName(), nil
}

func (h *InstanceHandler) ReconcileInstanceState(obj interface{}, spec *longhorn.InstanceSpec, status *longhorn.InstanceStatus) (err error) {
	runtimeObj, ok := obj.(runtime.Object)
	if !ok {
		return fmt.Errorf("obj is not a runtime.Object: %v", obj)
	}
	instanceName, err := h.getNameFromObj(runtimeObj)
	if err != nil {
		return err
	}

	log := logrus.WithFields(logrus.Fields{"instance": instanceName, "volumeName": spec.VolumeName, "dataEngine": spec.DataEngine, "specNodeID": spec.NodeID})
	isStartedLocalInstance := types.IsDataEngineLocal(spec.DataEngine) &&
		status.Started && spec.DesireState == longhorn.InstanceStateRunning
	isNodeUnavailable := false
	if isStartedLocalInstance {
		isNodeUnavailable, err = h.ds.IsNodeDownOrDeletedOrDelinquent(spec.NodeID, spec.VolumeName)
		if err != nil {
			return err
		}
	}

	stateBeforeReconcile := status.CurrentState
	defer func() {
		if stateBeforeReconcile != status.CurrentState {
			log.Infof("Instance %v state is updated from %v to %v", instanceName, stateBeforeReconcile, status.CurrentState)
		}
	}()

	var im *longhorn.InstanceManager
	if status.InstanceManagerName != "" {
		im, err = h.ds.GetInstanceManagerRO(status.InstanceManagerName)
		if err != nil {
			if !datastore.ErrorIsNotFound(err) {
				return err
			}
			if types.IsDataEngineV2(spec.DataEngine) &&
				status.CurrentState == longhorn.InstanceStateStopped && !status.Started {
				log.Infof("Clearing stale instance manager %v for stopped V2 instance", status.InstanceManagerName)
				status.InstanceManagerName = ""
			}
		}
	}
	// A local instance outlives the IM that created it. During an IM restart or
	// upgrade, prefer the replacement running IM over the stale recorded one.
	if isStartedLocalInstance && !isNodeUnavailable &&
		(im == nil || im.DeletionTimestamp != nil || im.Status.CurrentState != longhorn.InstanceManagerStateRunning) {
		im, err = h.ds.GetRunningInstanceManagerByNodeRO(spec.NodeID, spec.DataEngine)
		if err != nil {
			// No running IM on the node is expected here; errors.As keeps the
			// shared NotFoundError type free of an Is method that would change
			// how every other caller's errors.Is behaves.
			notFoundErr := &types.NotFoundError{}
			if !errors.As(err, &notFoundErr) {
				return err
			}
			im = nil
		}
	}
	// There should be an available instance manager for a scheduled instance when its related engine image is compatible
	if im == nil && !isStartedLocalInstance && spec.Image != "" && spec.NodeID != "" {
		dataEngineEnabled, err := h.ds.IsDataEngineEnabled(spec.DataEngine)
		if err != nil {
			return err
		}
		if !dataEngineEnabled {
			return nil
		}
		// The related node maybe cleaned up then there is no available instance manager for this instance (typically it's replica).
		isNodeDownOrDeleted, err := h.ds.IsNodeDownOrDeletedOrDelinquent(spec.NodeID, spec.VolumeName)
		if err != nil {
			return err
		}
		if !isNodeDownOrDeleted {
			im, err = h.ds.GetInstanceManagerByInstanceRO(obj)
			if err != nil {
				return errors.Wrapf(err, "failed to get instance manager for instance %v", instanceName)
			}
		}
	}
	if im != nil {
		log = log.WithFields(logrus.Fields{"instanceManager": im.Name})
	}
	if im != nil && im.Status.CurrentState == longhorn.InstanceManagerStateUpgrading {
		if _, ok := obj.(*longhorn.EngineFrontend); ok && spec.DesireState == longhorn.InstanceStateRunning { // A v2 EngineFrontend is kernel-hosted on the source node and remains
			// active while its instance manager pod is restarted for live upgrade.
			// Do not reconcile it against transient IM process status.
			return nil
		}
	}

	if spec.LogRequested {
		if !status.LogFetched {
			// No need to get the log for instance manager if the data engine is not "longhorn"
			if types.IsDataEngineV1(spec.DataEngine) {
				log.Warnf("Getting requested log for %v in instance manager %v", instanceName, status.InstanceManagerName)
				if im == nil {
					log.Warnf("Failed to get the log for %v due to Instance Manager is already gone", status.InstanceManagerName)
				} else if err := h.printInstanceLogs(instanceName, runtimeObj); err != nil {
					log.WithError(err).Warnf("Failed to get requested log for instance %v on node %v", instanceName, im.Spec.NodeID)
				}
			}
			status.LogFetched = true
		}
	} else { // spec.LogRequested = false
		status.LogFetched = false
	}

	if status.SalvageExecuted && !spec.SalvageRequested {
		status.SalvageExecuted = false
	}

	// The condition is reset to True here and may be set back to False below.
	// Keep the original LastTransitionTime if it ends up unchanged. Otherwise
	// every reconcile of an errored instance rewrites the status, requeues itself,
	// and keeps other writers of the object failing with conflicts.
	existingCreationCondition := types.GetCondition(status.Conditions, longhorn.InstanceConditionTypeInstanceCreation)
	defer func() {
		for i, condition := range status.Conditions {
			if condition.Type == existingCreationCondition.Type &&
				condition.Status == existingCreationCondition.Status &&
				condition.Reason == existingCreationCondition.Reason &&
				condition.Message == existingCreationCondition.Message {
				status.Conditions[i].LastTransitionTime = existingCreationCondition.LastTransitionTime
			}
		}
	}()
	status.Conditions = types.SetCondition(status.Conditions,
		longhorn.InstanceConditionTypeInstanceCreation, longhorn.ConditionStatusTrue,
		"", "")

	instances := map[string]longhorn.InstanceProcess{}
	if im != nil {
		instances, err = h.getInstancesFromInstanceManager(runtimeObj, im)
		if err != nil {
			return err
		}
	}
	if isStartedLocalInstance && isNodeUnavailable {
		if status.CurrentState != longhorn.InstanceStateUnknown {
			log.Info("Marking local instance unknown because its node is unavailable")
		}
		h.setInstanceUnknown(status)
		return nil
	}
	if isStartedLocalInstance {
		if im == nil || im.Status.CurrentState != longhorn.InstanceManagerStateRunning || im.DeletionTimestamp != nil {
			if status.CurrentState != longhorn.InstanceStateUnknown {
				log.Info("Marking local instance unknown while its instance manager is unavailable")
			}
			h.setInstanceUnknown(status)
			return nil
		}
		if _, exists := instances[instanceName]; !exists {
			// A running IM may not have its first InstanceList result reflected in the CR
			// yet. Ask the IM directly on this miss before treating the instance as gone.
			instance, getErr := h.instanceGetter(im, spec.DataEngine, instanceName, runtimeObj)
			if getErr == nil {
				instances[instanceName] = *instance
			} else if grpcstatus.Code(getErr) != grpccodes.NotFound && !types.ErrorIsNotFound(getErr) {
				// A replacement IM may not be running yet, temporarily set status to unknown until next InstanceList succeeds.
				log.WithError(getErr).Warn("Failed to query local instance directly from the instance manager")
				h.setInstanceUnknown(status)
				return nil
			}
		}
	}
	if ef, ok := obj.(*longhorn.EngineFrontend); ok {
		awaiting, err := h.isEngineFrontendAwaitingInitiatorOnlyInstanceManager(log, ef, im, instances)
		if err != nil {
			return err
		}
		if awaiting {
			if status.CurrentState != longhorn.InstanceStateUnknown {
				log.Info("Marking engine frontend unknown until its initiator-only instance manager reports it")
			}
			h.setInstanceUnknown(status)
			status.Conditions = types.SetCondition(status.Conditions, longhorn.InstanceConditionTypeWaitingForInstanceManager,
				longhorn.ConditionStatusTrue, "", "")
			return nil
		}
		status.Conditions = types.RemoveCondition(status.Conditions, longhorn.InstanceConditionTypeWaitingForInstanceManager)
	}
	// do nothing for incompatible instance except for deleting
	switch spec.DesireState {
	case longhorn.InstanceStateRunning:
		if im == nil {
			break
		}

		if i, exists := instances[instanceName]; exists && i.Status.State == longhorn.InstanceStateRunning {
			status.Started = true
			status.Starting = false
			break
		}

		// there is a delay between createInstance() invocation and InstanceManager update,
		// createInstance() may be called multiple times.
		if status.CurrentState != longhorn.InstanceStateStopped {
			break
		}

		err = h.createInstance(instanceName, spec.DataEngine, runtimeObj)
		if err != nil {
			// A stale stopped record was only reaped, not created. Wait for the next
			// reconcile to recreate and don't set SalvageExecuted, otherwise SalvageRequested
			// would be cleared before the salvaged instance is actually created.
			if errors.Is(err, errStaleInstanceReaped) {
				break
			}
			return err
		}

		// Set the SalvageExecuted flag to clear the SalvageRequested flag.
		if spec.SalvageRequested {
			status.SalvageExecuted = true
		}

	case longhorn.InstanceStateStopped:
		shouldDelete := false
		if im != nil && im.DeletionTimestamp == nil {
			if instance, exists := instances[instanceName]; exists {
				shouldDelete = true
				if types.IsDataEngineV2(instance.Spec.DataEngine) {
					if instance.Status.State == longhorn.InstanceStateStopped {
						shouldDelete = false
					}
				}
			}
		}
		if status.Starting {
			shouldDelete = true
		}
		if shouldDelete {
			// there is a delay between deleteInstance() invocation and state/InstanceManager update,
			// deleteInstance() may be called multiple times.
			if err := h.deleteInstance(instanceName, runtimeObj); err != nil {
				return err
			}
		}
		status.Started = false
		status.Starting = false
	default:
		return fmt.Errorf("unknown instance desire state: desire %v", spec.DesireState)
	}

	h.syncStatusWithInstanceManager(log, im, instanceName, spec, status, instances)

	switch status.CurrentState {
	case longhorn.InstanceStateRunning:
		// If `spec.DesireState` is `longhorn.InstanceStateStopped`, `spec.NodeID` has been unset by volume controller.
		if spec.DesireState != longhorn.InstanceStateStopped {
			if spec.NodeID != im.Spec.NodeID {
				status.CurrentState = longhorn.InstanceStateError
				status.IP = ""
				status.StorageIP = ""
				err := fmt.Errorf("instance %v NodeID %v is not the same as the instance manager %v NodeID %v",
					instanceName, spec.NodeID, im.Name, im.Spec.NodeID)
				return err
			}
		}
	case longhorn.InstanceStateError:
		if im == nil {
			break
		}
		if instance, exists := instances[instanceName]; exists {
			// If instance is in error state and the ErrorMsg contains 61 (ENODATA) error code, then it indicates
			// the creation of engine process failed because there is no available backend (replica).
			if spec.DesireState == longhorn.InstanceStateRunning {
				status.Conditions = types.SetCondition(status.Conditions,
					longhorn.InstanceConditionTypeInstanceCreation, longhorn.ConditionStatusFalse,
					longhorn.InstanceConditionReasonInstanceCreationFailure, instance.Status.ErrorMsg)
			}

			if types.IsDataEngineV1(instance.Spec.DataEngine) {
				log.Warnf("Instance %v crashed on Instance Manager %v at %v, getting log",
					instanceName, im.Name, im.Spec.NodeID)
				if err := h.printInstanceLogs(instanceName, runtimeObj); err != nil {
					log.WithError(err).Warnf("failed to get crash log for instance %v on Instance Manager %v at %v",
						instanceName, im.Name, im.Spec.NodeID)
				}
			}
		}
	}
	return nil
}

func (h *InstanceHandler) getInstancesFromInstanceManager(obj runtime.Object, instanceManager *longhorn.InstanceManager) (map[string]longhorn.InstanceProcess, error) {
	switch obj.(type) {
	case *longhorn.Engine:
		return types.ConsolidateInstances(instanceManager.Status.InstanceEngines), nil
	case *longhorn.EngineFrontend:
		return types.ConsolidateInstances(instanceManager.Status.InstanceEngineFrontends), nil
	case *longhorn.Replica:
		return types.ConsolidateInstances(instanceManager.Status.InstanceReplicas), nil
	}
	return nil, fmt.Errorf("unknown type for getInstancesFromInstanceManager: %+v", obj)
}

func getInstanceFromInstanceManager(im *longhorn.InstanceManager, dataEngine longhorn.DataEngineType, instanceName string, obj runtime.Object) (*longhorn.InstanceProcess, error) {
	var kind string
	switch obj.(type) {
	case *longhorn.Engine:
		kind = string(longhorn.InstanceManagerTypeEngine)
	case *longhorn.Replica:
		kind = string(longhorn.InstanceManagerTypeReplica)
	case *longhorn.EngineFrontend:
		kind = string(longhorn.InstanceTypeEngineFrontend)
	default:
		return nil, fmt.Errorf("unknown type for instance get: %T", obj)
	}

	client, err := engineapi.NewInstanceManagerClient(im, false)
	if err != nil {
		return nil, err
	}
	defer func(client io.Closer) {
		if closeErr := client.Close(); closeErr != nil {
			logrus.WithError(closeErr).Warn("Failed to close instance manager client")
		}
	}(client)

	return client.InstanceGet(dataEngine, instanceName, kind)
}

// isEngineFrontendAwaitingInitiatorOnlyInstanceManager reports whether a started engine frontend
// waits for its initiator-only instance manager. The kernel path does not depend on the pod, so
// failing the frontend would cut working I/O. It is reconciled as usual when its node is down, since
// the volume can then be attached elsewhere.
func (h *InstanceHandler) isEngineFrontendAwaitingInitiatorOnlyInstanceManager(log *logrus.Entry, ef *longhorn.EngineFrontend, im *longhorn.InstanceManager, instances map[string]longhorn.InstanceProcess) (bool, error) {
	if ef.Spec.DesireState != longhorn.InstanceStateRunning || !ef.Status.Started {
		return false, nil
	}
	switch ef.Status.CurrentState {
	case longhorn.InstanceStateRunning:
	case longhorn.InstanceStateUnknown:
		// A node that was down may have rebooted, which takes the path away.
		if types.GetCondition(ef.Status.Conditions, longhorn.InstanceConditionTypeWaitingForInstanceManager).Status != longhorn.ConditionStatusTrue {
			return false, nil
		}
	default:
		return false, nil
	}
	if im == nil || im.Name != ef.Status.InstanceManagerName || im.DeletionTimestamp != nil || !im.Status.DataEngineStatus.V2.InitiatorOnly {
		return false, nil
	}

	switch im.Status.CurrentState {
	case longhorn.InstanceManagerStateError, longhorn.InstanceManagerStateStarting, longhorn.InstanceManagerStateStopped:
		// An instance manager already in Error stays so when its node goes down.
		isDown, err := h.ds.IsNodeDownOrDeleted(im.Spec.NodeID)
		if err != nil {
			return false, err
		}
		return !isDown, nil
	case longhorn.InstanceManagerStateRunning:
	default:
		return false, nil
	}

	instance, exists := instances[ef.Name]
	if !exists {
		// The status of the instance manager may not list the recovered frontends yet.
		found, err := h.instanceGetter(im, ef.Spec.DataEngine, ef.Name, ef)
		if err != nil {
			if grpcstatus.Code(err) == grpccodes.NotFound || types.ErrorIsNotFound(err) {
				return false, nil
			}
			log.WithError(err).Warn("Failed to query engine frontend directly from its initiator-only instance manager")
			return true, nil
		}
		instance = *found
		instances[ef.Name] = instance
	}
	return instance.Status.State == longhorn.InstanceStatePending, nil
}

func (h *InstanceHandler) printInstanceLogs(instanceName string, obj runtime.Object) error {
	ctx, cancel := context.WithCancel(context.TODO())
	defer cancel()
	client, stream, err := h.instanceManagerHandler.LogInstance(ctx, obj)
	if err != nil {
		return err
	}
	defer func(client io.Closer) {
		if closeErr := client.Close(); closeErr != nil {
			logrus.WithError(closeErr).Warn("Failed to close instance manager client")
		}
	}(client)
	for {
		line, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		logrus.Warnf("%s: %s", instanceName, line)
	}
	return nil
}

func (h *InstanceHandler) createInstance(instanceName string, dataEngine longhorn.DataEngineType, obj runtime.Object) error {
	instance, err := h.instanceManagerHandler.GetInstance(obj)
	if err == nil {
		// For a v1 data engine, a stale `stopped` process record still answers GetInstance
		// successfully, so create would short-circuit into a silent no-op forever and the
		// volume stays stuck in attaching (longhorn/longhorn#13687). Reap the stale record
		// here so the next reconcile can recreate the instance from a clean state.
		if types.IsDataEngineV1(dataEngine) && instance != nil && instance.Status.State == longhorn.InstanceStateStopped {
			logrus.Warnf("Reaping stale stopped instance %v before recreating it", instanceName)
			if err := h.deleteInstance(instanceName, obj); err != nil {
				return err
			}
			return errStaleInstanceReaped
		}
		return nil
	}
	isStoppedV2Engine := types.IsDataEngineV2(dataEngine) && types.ErrorIsStopped(err)
	if !types.ErrorIsNotFound(err) && !isStoppedV2Engine {
		return errors.Wrapf(err, "Failed to get instance process %v", instanceName)
	}

	logrus.Infof("Creating instance %v", instanceName)
	if _, err := h.instanceManagerHandler.CreateInstance(obj); err != nil {
		if !types.ErrorAlreadyExists(err) {
			h.eventRecorder.Eventf(obj, corev1.EventTypeWarning, constant.EventReasonFailedStarting, "Error starting %v: %v", instanceName, err)
			return err
		}
		// Already exists, lost track may due to previous datastore conflict
		return nil
	}
	h.eventRecorder.Eventf(obj, corev1.EventTypeNormal, constant.EventReasonStart, "Starts %v", instanceName)

	return nil
}

func (h *InstanceHandler) deleteInstance(instanceName string, obj runtime.Object) error {
	// May try to force deleting instances on lost node. Don't need to check the instance
	logrus.Infof("Deleting instance %v", instanceName)
	if err := h.instanceManagerHandler.DeleteInstance(obj); err != nil {
		h.eventRecorder.Eventf(obj, corev1.EventTypeWarning, constant.EventReasonFailedStopping, "Error stopping %v: %v", instanceName, err)
		return err
	}
	h.eventRecorder.Eventf(obj, corev1.EventTypeNormal, constant.EventReasonStop, "Stops %v", instanceName)

	return nil
}
