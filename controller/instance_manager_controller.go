package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/flowcontrol"
	"k8s.io/kubernetes/pkg/controller"
	"k8s.io/utils/ptr"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientset "k8s.io/client-go/kubernetes"
	v1core "k8s.io/client-go/kubernetes/typed/core/v1"

	"github.com/longhorn/go-common-libs/multierr"

	lhns "github.com/longhorn/go-common-libs/ns"
	lhtypes "github.com/longhorn/go-common-libs/types"
	imapi "github.com/longhorn/longhorn-instance-manager/pkg/api"
	imtypes "github.com/longhorn/longhorn-instance-manager/pkg/types"

	"github.com/longhorn/longhorn-manager/constant"
	"github.com/longhorn/longhorn-manager/csi/crypto"
	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/engineapi"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

const (
	livenessProbeScript                  = "/usr/local/bin/instance-manager-liveness-probe"
	staleCryptoCleanupRecheckInterval    = 10 * time.Second
	staleCryptoCleanupMaxPendingDuration = 5 * time.Minute
)

var (
	mountPropagationHostToContainer = corev1.MountPropagationHostToContainer
)

type InstanceManagerController struct {
	*baseController

	namespace      string
	controllerID   string
	serviceAccount string

	kubeClient    clientset.Interface
	eventRecorder record.EventRecorder

	ds *datastore.DataStore

	cacheSyncs []cache.InformerSynced

	instanceManagerMonitorMutex *sync.Mutex
	instanceManagerMonitorMap   map[string]chan struct{}

	proxyConnCounter util.Counter

	backoff *flowcontrol.Backoff

	staleCryptoCleanupPendingMutex sync.Mutex
	staleCryptoCleanupPendingSince map[string]time.Time

	// nodeCleanupMutexes serializes stale-crypto cleanup and IM pod recreation for
	// all instance managers on the same node so one worker cannot remove a crypto
	// mapping that another worker just allowed a replacement pod to open.
	nodeCleanupMutexes sync.Map // map[string]*sync.Mutex

	// v2CleanupIdentities remembers the node of a v2 instance manager so stale
	// crypto cleanup still runs after the InstanceManager CR itself is gone.
	v2CleanupIdentities sync.Map // map[string]v2CleanupIdentity

	// for unit test
	versionUpdater func(*longhorn.InstanceManager) error
}

type InstanceManagerMonitor struct {
	logger logrus.FieldLogger

	Name         string
	controllerID string

	ds                 *datastore.DataStore
	lock               *sync.RWMutex
	updateNotification bool
	stopCh             chan struct{}
	done               bool
	// used to notify the controller that monitoring has stopped
	monitorVoluntaryStopCh chan struct{}

	nodeCallback func(nodeName string)

	client *engineapi.InstanceManagerClient
}

type instanceProcessMap map[string]longhorn.InstanceProcess

// errInstanceManagerNotServing marks a sync error of a running instance manager
// whose services cannot be reached yet.
var errInstanceManagerNotServing = errors.New("instance manager services are not reachable")

// isTransientGRPCError reports whether err carries a gRPC code that a later retry
// can clear, such as services that do not listen yet.
func isTransientGRPCError(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded:
		return true
	}
	return false
}

func updateInstanceManagerVersion(im *longhorn.InstanceManager) error {
	cli, err := engineapi.NewInstanceManagerClient(im, false)
	if err != nil {
		return err
	}
	defer func(cli io.Closer) {
		if closeErr := cli.Close(); closeErr != nil {
			logrus.WithError(closeErr).Warn("Failed to close instance manager client")
		}
	}(cli)
	apiMinVersion, apiVersion, proxyAPIMinVersion, proxyAPIVersion, err := cli.VersionGet()
	if err != nil {
		return err
	}
	im.Status.APIMinVersion = apiMinVersion
	im.Status.APIVersion = apiVersion
	im.Status.ProxyAPIMinVersion = proxyAPIMinVersion
	im.Status.ProxyAPIVersion = proxyAPIVersion
	return nil
}

func NewInstanceManagerController(
	logger logrus.FieldLogger,
	ds *datastore.DataStore,
	scheme *runtime.Scheme,
	kubeClient clientset.Interface,
	namespace, controllerID, serviceAccount string, proxyConnCounter util.Counter,
) (*InstanceManagerController, error) {

	eventBroadcaster := record.NewBroadcaster()
	eventBroadcaster.StartLogging(logrus.Infof)
	eventBroadcaster.StartRecordingToSink(&v1core.EventSinkImpl{Interface: v1core.New(kubeClient.CoreV1().RESTClient()).Events("")})

	imc := &InstanceManagerController{
		baseController: newBaseController("longhorn-instance-manager", logger),

		namespace:      namespace,
		controllerID:   controllerID,
		serviceAccount: serviceAccount,

		kubeClient:    kubeClient,
		eventRecorder: eventBroadcaster.NewRecorder(scheme, corev1.EventSource{Component: "longhorn-instance-manager-controller"}),

		ds: ds,

		instanceManagerMonitorMutex: &sync.Mutex{},
		instanceManagerMonitorMap:   map[string]chan struct{}{},

		proxyConnCounter: proxyConnCounter,

		versionUpdater: updateInstanceManagerVersion,

		backoff: newBackoff(context.TODO()),

		staleCryptoCleanupPendingSince: map[string]time.Time{},
	}

	var err error
	if _, err = ds.InstanceManagerInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    imc.enqueueInstanceManager,
		UpdateFunc: func(old, cur interface{}) { imc.enqueueInstanceManager(cur) },
		DeleteFunc: imc.enqueueInstanceManager,
	}); err != nil {
		return nil, err
	}
	imc.cacheSyncs = append(imc.cacheSyncs, ds.InstanceManagerInformer.HasSynced)

	if _, err = ds.PodInformer.AddEventHandlerWithResyncPeriod(cache.FilteringResourceEventHandler{
		FilterFunc: isInstanceManagerPod,
		Handler: cache.ResourceEventHandlerFuncs{
			AddFunc:    imc.enqueueInstanceManagerPod,
			UpdateFunc: func(old, cur interface{}) { imc.enqueueInstanceManagerPod(cur) },
			DeleteFunc: imc.enqueueInstanceManagerPod,
		},
	}, 0); err != nil {
		return nil, err
	}
	imc.cacheSyncs = append(imc.cacheSyncs, ds.PodInformer.HasSynced)

	if _, err = ds.KubeNodeInformer.AddEventHandlerWithResyncPeriod(cache.ResourceEventHandlerFuncs{
		UpdateFunc: func(oldObj, cur interface{}) { imc.enqueueKubernetesNode(cur) },
		DeleteFunc: imc.enqueueKubernetesNode,
	}, 0); err != nil {
		return nil, err
	}
	imc.cacheSyncs = append(imc.cacheSyncs, ds.KubeNodeInformer.HasSynced)

	if _, err = ds.NodeInformer.AddEventHandlerWithResyncPeriod(cache.ResourceEventHandlerFuncs{
		AddFunc: imc.enqueueLonghornNode,
		UpdateFunc: func(oldObj, cur any) {
			oldNode, oldOK := oldObj.(*longhorn.Node)
			curNode, curOK := cur.(*longhorn.Node)
			if oldOK && curOK && oldNode.Spec.InstanceManagerCPURequest == curNode.Spec.InstanceManagerCPURequest {
				return
			}
			imc.enqueueLonghornNode(cur)
		},
	}, 0); err != nil {
		return nil, err
	}
	imc.cacheSyncs = append(imc.cacheSyncs, ds.NodeInformer.HasSynced)

	if _, err = ds.OrphanInformer.AddEventHandlerWithResyncPeriod(cache.ResourceEventHandlerFuncs{
		AddFunc: imc.enqueueInstanceManagerOrphan,
	}, 0); err != nil {
		return nil, err
	}
	imc.cacheSyncs = append(imc.cacheSyncs, ds.OrphanInformer.HasSynced)

	if _, err = ds.SettingInformer.AddEventHandlerWithResyncPeriod(
		cache.FilteringResourceEventHandler{
			FilterFunc: imc.isResponsibleForSetting,
			Handler: cache.ResourceEventHandlerFuncs{
				AddFunc:    imc.enqueueSettingChange,
				UpdateFunc: func(old, cur interface{}) { imc.enqueueSettingChange(cur) },
				DeleteFunc: imc.enqueueSettingChange,
			},
		}, 0); err != nil {
		return nil, err
	}
	imc.cacheSyncs = append(imc.cacheSyncs, ds.SettingInformer.HasSynced)
	imc.cacheSyncs = append(imc.cacheSyncs, ds.InstanceManagerUpgradeInformer.HasSynced)
	imc.cacheSyncs = append(imc.cacheSyncs, ds.InstanceManagerUpgradeControlInformer.HasSynced)
	imc.cacheSyncs = append(imc.cacheSyncs, ds.VolumeInformer.HasSynced)

	return imc, nil
}

func (imc *InstanceManagerController) isResponsibleForSetting(obj interface{}) bool {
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

	return types.SettingName(setting.Name) == types.SettingNameKubernetesClusterAutoscalerEnabled ||
		types.SettingName(setting.Name) == types.SettingNameAllowInstanceManagerAutomaticUpgrade ||
		types.SettingName(setting.Name) == types.SettingNameInstanceManagerUpgradeStartTime ||
		types.SettingName(setting.Name) == types.SettingNameGuaranteedInstanceManagerCPU ||
		types.SettingName(setting.Name) == types.SettingNameDataEngineCPUMask ||
		types.SettingName(setting.Name) == types.SettingNameDataEngineIobufLargePoolSize ||
		types.SettingName(setting.Name) == types.SettingNameDataEngineIobufSmallPoolSize ||
		types.SettingName(setting.Name) == types.SettingNameOrphanResourceAutoDeletion ||
		types.SettingName(setting.Name) == types.SettingNameDataEngineHugepageEnabled ||
		types.SettingName(setting.Name) == types.SettingNameDataEngineMemorySize ||
		types.SettingName(setting.Name) == types.SettingNameDataEngineInterruptModeEnabled ||
		types.SettingName(setting.Name) == types.SettingNameDataEngineCPUIsolationEnabled ||
		types.SettingName(setting.Name) == types.SettingNameDataEngineDedicatedMainCoreEnabled
}

func isInstanceManagerPod(obj interface{}) bool {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		deletedState, ok := obj.(cache.DeletedFinalStateUnknown)
		if !ok {
			return false
		}

		// use the last known state, to enqueue, dependent objects
		pod, ok = deletedState.Obj.(*corev1.Pod)
		if !ok {
			return false
		}
	}

	for _, container := range pod.Spec.Containers {
		switch container.Name {
		case "engine-manager", "replica-manager", "instance-manager":
			return true
		}
	}
	return false
}

func (imc *InstanceManagerController) Run(workers int, stopCh <-chan struct{}) {
	defer utilruntime.HandleCrash()
	defer imc.queue.ShutDown()

	imc.logger.Info("Starting Longhorn instance manager controller")
	defer imc.logger.Info("Shut down Longhorn instance manager controller")

	if !cache.WaitForNamedCacheSync("longhorn instance manager", stopCh, imc.cacheSyncs...) {
		return
	}

	imc.initReconcileMetrics(workers)
	for i := 0; i < workers; i++ {
		go wait.Until(imc.worker, time.Second, stopCh)
	}

	<-stopCh
}

func (imc *InstanceManagerController) worker() {
	for imc.processNextWorkItem() {
	}
}

func (imc *InstanceManagerController) processNextWorkItem() bool {
	key, quit := imc.queue.Get()

	if quit {
		return false
	}
	defer imc.queue.Done(key)

	err := imc.syncWithMetrics(func() error { return imc.syncInstanceManager(key.(string)) })
	imc.handleErr(err, key)

	return true
}

func (imc *InstanceManagerController) handleErr(err error, key interface{}) {
	if err == nil {
		imc.queue.Forget(key)
		return
	}

	log := imc.logger.WithField("InstanceManager", key)
	// The pod can turn ready before the instance manager services listen. Keep
	// retrying with backoff rather than dropping the key, which would leave the
	// instance manager starting until the next informer resync.
	if imc.queue.NumRequeues(key) < maxRetries || errors.Is(err, errInstanceManagerNotServing) {
		handleReconcileErrorLogging(log, err, "Failed to sync Longhorn instance manager")
		imc.queue.AddRateLimited(key)
		return
	}

	utilruntime.HandleError(err)
	handleReconcileErrorLogging(log, err, "Dropping Longhorn instance manager out of the queue")
	imc.queue.Forget(key)
}

func getLoggerForInstanceManager(logger logrus.FieldLogger, im *longhorn.InstanceManager) *logrus.Entry {
	return logger.WithFields(
		logrus.Fields{
			"instanceManager": im.Name,
			"nodeID":          im.Spec.NodeID,
		},
	)
}

func (imc *InstanceManagerController) syncInstanceManager(key string) (err error) {
	defer func() {
		err = errors.Wrapf(err, "failed to sync instance manager for %v", key)
	}()
	namespace, name, err := cache.SplitMetaNamespaceKey(key)
	if err != nil {
		return err
	}
	if namespace != imc.namespace {
		return nil
	}

	im, err := imc.ds.GetInstanceManager(name)
	if err != nil {
		if datastore.ErrorIsNotFound(err) {
			imc.logger.Warnf("Deleting instance manager pod %v since the instance manager is not found", name)
			return imc.cleanupDeletedInstanceManagerByName(key, name)
		}
		return errors.Wrap(err, "failed to get instance manager")
	}

	log := getLoggerForInstanceManager(imc.logger, im)
	imc.rememberV2CleanupIdentity(im)

	if !imc.isResponsibleFor(im) {
		return nil
	}

	if im.Status.OwnerID != imc.controllerID {
		im.Status.OwnerID = imc.controllerID
		im, err = imc.ds.UpdateInstanceManagerStatus(im)
		if err != nil {
			// we don't mind others coming first
			if apierrors.IsConflict(errors.Cause(err)) {
				return nil
			}
			return err
		}
		log.Infof("Instance Manager got new owner %v", imc.controllerID)
	}

	if im.DeletionTimestamp != nil {
		log.Warnf("Deleting instance manager pod %v since the instance manager is being deleted", name)
		// the orphan instance CRs will be also deleted because of owner reference
		return imc.cleanupDeletedInstanceManager(key, im)
	}

	existingIM := im.DeepCopy()
	defer func() {
		if err == nil && !reflect.DeepEqual(existingIM.Status, im.Status) {
			_, err = imc.ds.UpdateInstanceManagerStatus(im)
		}
		if apierrors.IsConflict(errors.Cause(err)) {
			log.WithError(err).Debugf("Requeue %v due to conflict", key)
			imc.enqueueInstanceManager(im)
			err = nil
		}
	}()

	if err := imc.syncStatusWithPod(im); err != nil {
		return err
	}

	unlockNodeCleanup := imc.lockNodeDeviceCleanup(im.Spec.NodeID)
	cleanupPending, err := imc.cleanupStaleEngineFrontendCryptoDevices(im)
	if err != nil {
		if imc.queue.NumRequeues(key) < maxRetries {
			unlockNodeCleanup()
			return errors.Wrap(err, "failed to clean up stale engine frontend crypto devices")
		}
		log.WithError(err).Warn("Failed to clean up stale engine frontend crypto devices after retries, continuing to sync the instance manager")
	}
	deferPodRecreation := imc.shouldDeferPodRecreationForStaleCryptoCleanup(log, im.Name, cleanupPending)
	if cleanupPending {
		imc.queue.AddAfter(key, staleCryptoCleanupRecheckInterval)
	}

	// An instance manager pod for v2 volume need to consume huge pages, and disks managed by the
	// pod is unable to managed by another pod. Therefore, if an instance manager pod is running on a node,
	// an extra instance manager pod for v2 volume should not be created.
	if types.IsDataEngineV2(im.Spec.DataEngine) {
		syncable, syncErr := imc.canProceedWithInstanceManagerSync(im)
		if syncErr != nil {
			unlockNodeCleanup()
			return syncErr
		}
		if !syncable {
			unlockNodeCleanup()
			return nil
		}
	}

	if err := imc.syncStatusWithNode(im); err != nil {
		unlockNodeCleanup()
		return err
	}

	if err := imc.syncInstanceStatus(im); err != nil {
		unlockNodeCleanup()
		return err
	}

	if !deferPodRecreation {
		if err := imc.handlePod(im); err != nil {
			unlockNodeCleanup()
			return err
		}
	}
	unlockNodeCleanup()

	if err := imc.syncInstanceManagerPDB(im); err != nil {
		return err
	}

	if err := imc.syncInstanceManagerUpgrade(im); err != nil {
		return err
	}

	if err := imc.syncInstanceManagerAPIVersion(im); err != nil {
		return err
	}

	if err := imc.syncMonitor(im); err != nil {
		return err
	}

	if err := imc.syncOrphans(im); err != nil {
		return err
	}

	return nil
}

func (imc *InstanceManagerController) canProceedWithInstanceManagerSync(currentIm *longhorn.InstanceManager) (bool, error) {
	// If the instance manager is not stopped, proceed with the sync.
	if currentIm.Status.CurrentState != longhorn.InstanceManagerStateStopped {
		return true, nil
	}

	ims, err := imc.ds.ListInstanceManagersByNodeRO(currentIm.Spec.NodeID, longhorn.InstanceManagerTypeAllInOne, longhorn.DataEngineTypeV2)
	if err != nil {
		return false, err
	}
	// If there is another non-stopped instance manager pod for v2 volume, do not proceed with the sync.
	for _, im := range ims {
		if im.Name == currentIm.Name {
			continue
		}

		if im.Status.CurrentState != longhorn.InstanceManagerStateStopped {
			return false, nil
		}
	}

	defaultInstanceManagerImage, err := imc.ds.GetSettingValueExisted(types.SettingNameDefaultInstanceManagerImage)
	if err != nil {
		return false, err
	}

	// Only active the sync when the default instance manager image is used.
	return currentIm.Spec.Image == defaultInstanceManagerImage, nil
}

func (imc *InstanceManagerController) syncInPlaceUpgradedInstanceManagerPod(im *longhorn.InstanceManager, imu *longhorn.InstanceManagerUpgrade) (bool, error) {
	if !types.IsDataEngineV2(im.Spec.DataEngine) || im.Spec.Type != longhorn.InstanceManagerTypeAllInOne {
		return false, nil
	}
	if imu == nil {
		return false, nil
	}

	pod, err := imc.ds.GetPod(im.Name)
	if err != nil {
		return true, err
	}
	if pod == nil {
		return false, nil
	}

	currentImage := getInstanceManagerPodImage(pod, "instance-manager")
	if currentImage == "" || currentImage == im.Spec.Image {
		return true, nil
	}

	patch := []byte(fmt.Sprintf(`{"spec":{"containers":[{"name":%q,"image":%q}]}}`, "instance-manager", im.Spec.Image))
	if _, err := imc.ds.PatchPod(pod.Name, patch); err != nil {
		return true, errors.Wrapf(err, "failed to patch instance manager pod %v image from %v to %v", pod.Name, currentImage, im.Spec.Image)
	}

	getLoggerForInstanceManager(imc.logger, im).Infof("Patched instance manager pod %v image from %v to %v for instance manager upgrade %v",
		pod.Name, currentImage, im.Spec.Image, imu.Name)
	return true, nil
}

func isInstanceManagerUpgradeTransientPodState(pod *corev1.Pod) bool {
	if pod == nil || pod.DeletionTimestamp != nil {
		return false
	}

	switch pod.Status.Phase {
	case corev1.PodPending:
		return true
	case corev1.PodRunning:
		return true
	default:
		return false
	}
}

func shouldRecreateInstanceManagerPodDuringInstanceManagerUpgrade(pod *corev1.Pod) bool {
	return !isInstanceManagerUpgradeTransientPodState(pod)
}

// syncStatusWithPod updates the InstanceManager based on the pod current phase and, for a
// ready pod, its storage network attachment, regardless of the InstanceManager previous status.
func (imc *InstanceManagerController) syncStatusWithPod(im *longhorn.InstanceManager) error {
	log := getLoggerForInstanceManager(imc.logger, im)

	previousState := im.Status.CurrentState
	isReady := false
	defer func() {
		if previousState != im.Status.CurrentState {
			log.Infof("Instance manager state is updated from %v to %v after syncing with the pod", previousState, im.Status.CurrentState)
		}
		if !isReady {
			// The condition describes a ready pod only. Drop it so that it is not
			// carried over to the next pod.
			im.Status.Conditions = types.RemoveCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypeStorageNetworkAttached)
		}
	}()

	pod, err := imc.ds.GetPodRO(imc.namespace, im.Name)
	if err != nil {
		return errors.Wrapf(err, "failed get pod for instance manager %v", im.Name)
	}
	imu, err := imc.ds.GetPendingOrActiveInstanceManagerUpgradeByNodeAndImageRO(im.Spec.NodeID, im.Spec.Image)
	if err != nil {
		return err
	}

	if pod == nil {
		if imu != nil {
			im.Status.CurrentState = longhorn.InstanceManagerStateUpgrading
			im.Status.Conditions = types.SetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypePodReady,
				longhorn.ConditionStatusFalse, longhorn.InstanceManagerConditionReasonPodUpgrading, "")
			return nil
		}
		im.Status.Conditions = types.SetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypePodReady,
			longhorn.ConditionStatusFalse, longhorn.InstanceManagerConditionReasonPodNotFound, "")
		if im.Status.CurrentState == "" || im.Status.CurrentState == longhorn.InstanceManagerStateStopped {
			// This state is for newly created InstanceManagers only.
			im.Status.CurrentState = longhorn.InstanceManagerStateStopped
			return nil
		}
		imc.logger.Warnf("Instance manager pod %v is not found, updating the instance manager state from %s to error", im.Name, im.Status.CurrentState)
		im.Status.CurrentState = longhorn.InstanceManagerStateError
		return nil
	}

	// By design instance manager pods should not be terminated.
	if pod.DeletionTimestamp != nil {
		if imu != nil {
			im.Status.CurrentState = longhorn.InstanceManagerStateUpgrading
			im.Status.Conditions = types.SetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypePodReady,
				longhorn.ConditionStatusFalse, longhorn.InstanceManagerConditionReasonPodUpgrading, "")
			return nil
		}
		imc.logger.Warnf("Instance manager pod %v is being deleted, updating the instance manager state from %s to error", im.Name, im.Status.CurrentState)
		im.Status.CurrentState = longhorn.InstanceManagerStateError
		im.Status.Conditions = types.SetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypePodReady,
			longhorn.ConditionStatusFalse, longhorn.InstanceManagerConditionReasonPodDeleting, "")
		return nil
	}

	// Blindly update the state based on the pod phase.
	switch pod.Status.Phase {
	case corev1.PodPending:
		if imu != nil {
			im.Status.CurrentState = longhorn.InstanceManagerStateUpgrading
			im.Status.Conditions = types.SetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypePodReady,
				longhorn.ConditionStatusFalse, longhorn.InstanceManagerConditionReasonPodUpgrading, "")
		} else {
			im.Status.CurrentState = longhorn.InstanceManagerStateStarting
		}
	case corev1.PodRunning:
		isReady = true
		// Make sure readiness probe has passed.
		for _, st := range pod.Status.ContainerStatuses {
			isReady = isReady && st.Ready
		}

		if isReady {
			im.Status.IP = pod.Status.PodIP

			needsReplacement, err := imc.syncStorageNetworkAttachment(im, pod)
			if err != nil {
				return err
			}
			switch {
			case !needsReplacement:
				im.Status.CurrentState = longhorn.InstanceManagerStateRunning
				im.Status.Conditions = types.SetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypePodReady,
					longhorn.ConditionStatusTrue, longhorn.InstanceManagerConditionReasonPodRunning, "")
			case imu != nil:
				// Report Upgrading like the other pod states seen during an upgrade. The pod
				// serves no instances, so it is safe to replace.
				im.Status.CurrentState = longhorn.InstanceManagerStateUpgrading
				im.Status.Conditions = types.SetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypePodReady,
					longhorn.ConditionStatusFalse, longhorn.InstanceManagerConditionReasonPodUpgrading, "")
			default:
				im.Status.CurrentState = longhorn.InstanceManagerStateError
				im.Status.Conditions = types.SetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypePodReady,
					longhorn.ConditionStatusFalse, longhorn.InstanceManagerConditionReasonNetworkAttachmentFailed, "Instance manager pod has no IP on the storage network")
			}
		} else {
			if imu != nil {
				im.Status.CurrentState = longhorn.InstanceManagerStateUpgrading
				im.Status.Conditions = types.SetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypePodReady,
					longhorn.ConditionStatusFalse, longhorn.InstanceManagerConditionReasonPodUpgrading, "")
			} else {
				im.Status.CurrentState = longhorn.InstanceManagerStateStarting
				im.Status.Conditions = types.SetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypePodReady,
					longhorn.ConditionStatusFalse, longhorn.InstanceManagerConditionReasonPodStarting, "")
			}
		}
	default:
		if imu != nil {
			im.Status.CurrentState = longhorn.InstanceManagerStateUpgrading
			im.Status.Conditions = types.SetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypePodReady,
				longhorn.ConditionStatusFalse, longhorn.InstanceManagerConditionReasonPodUpgrading, "")
			return nil
		}
		imc.logger.Warnf("Instance manager pod %v is in phase %s, updating the instance manager state from %s to error", im.Name, pod.Status.Phase, im.Status.CurrentState)
		im.Status.CurrentState = longhorn.InstanceManagerStateError
		im.Status.Conditions = types.SetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypePodReady,
			longhorn.ConditionStatusFalse, longhorn.InstanceManagerConditionReasonPodFailed, fmt.Sprintf("Instance manager pod is in phase %s", pod.Status.Phase))
	}

	return nil
}

// syncStorageNetworkAttachment checks whether a ready pod has an IP on the storage network
// and records the result in the StorageNetworkAttached condition. It returns true when the
// pod has no such IP and no running, starting or suspended instances, which means the pod
// must be replaced. The storage network is attached only when the pod is created, so a pod
// that started without it never gets it.
func (imc *InstanceManagerController) syncStorageNetworkAttachment(im *longhorn.InstanceManager, pod *corev1.Pod) (needsReplacement bool, err error) {
	setting, err := imc.ds.GetSettingWithAutoFillingRO(types.SettingNameStorageNetwork)
	if err != nil {
		return false, errors.Wrapf(err, "failed to get %v setting", types.SettingNameStorageNetwork)
	}

	// A pod that did not request the configured network is replaced by the danger zone
	// setting sync, not here.
	isRequested, err := imc.isSettingStorageNetworkSynced(setting, pod)
	if err != nil {
		return false, err
	}
	if setting.Value == types.CniNetworkNone || !isRequested {
		im.Status.Conditions = types.RemoveCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypeStorageNetworkAttached)
		return false, nil
	}

	_, attachErr := datastore.GetPodIPOnNetwork(pod, setting.Value)
	if attachErr == nil {
		im.Status.Conditions = types.SetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypeStorageNetworkAttached,
			longhorn.ConditionStatusTrue, "", "")
		return false, nil
	}

	message := fmt.Sprintf("Instance manager pod has no IP on storage network %v: %v", setting.Value, attachErr)
	if types.GetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypeStorageNetworkAttached).Status != longhorn.ConditionStatusFalse {
		getLoggerForInstanceManager(imc.logger, im).Warn(message)
		imc.eventRecorder.Event(im, corev1.EventTypeWarning, longhorn.InstanceManagerConditionReasonNetworkAttachmentFailed, message)
	}
	im.Status.Conditions = types.SetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypeStorageNetworkAttached,
		longhorn.ConditionStatusFalse, longhorn.InstanceManagerConditionReasonNetworkAttachmentFailed, message)

	// Replacing the pod stops its instances, so wait until it is idle.
	return !hasActiveInstances(im), nil
}

// hasActiveInstances reports whether the instance manager status lists a running, starting
// or suspended instance that replacing the pod would disrupt. A v2 engine frontend counts
// too: its NVMe/TCP connection is opened from the pod network namespace, so it survives a
// container restart but not the pod.
func hasActiveInstances(im *longhorn.InstanceManager) bool {
	for _, instances := range []map[string]longhorn.InstanceProcess{
		im.Status.InstanceEngines,
		im.Status.InstanceEngineFrontends,
		im.Status.InstanceReplicas,
		im.Status.InstanceShards,
		im.Status.InstanceShardGroups,
	} {
		for _, instance := range instances {
			switch instance.Status.State {
			case longhorn.InstanceStateRunning, longhorn.InstanceStateStarting, longhorn.InstanceStateSuspended:
				return true
			}
		}
	}
	return false
}

// isStorageNetworkAttachmentMissing reports whether the pod has to be replaced because it
// has no IP on the storage network.
func isStorageNetworkAttachmentMissing(im *longhorn.InstanceManager) bool {
	condition := types.GetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypeStorageNetworkAttached)
	return condition.Status == longhorn.ConditionStatusFalse && !hasActiveInstances(im)
}

func (imc *InstanceManagerController) syncStatusWithNode(im *longhorn.InstanceManager) error {
	log := getLoggerForInstanceManager(imc.logger, im).WithField("node", im.Spec.NodeID)

	isDown, err := imc.ds.IsNodeDownOrDeleted(im.Spec.NodeID)
	if err != nil {
		return err
	}
	if isDown {
		if im.Status.CurrentState != longhorn.InstanceManagerStateError && im.Status.CurrentState != longhorn.InstanceManagerStateUnknown {
			im.Status.CurrentState = longhorn.InstanceManagerStateUnknown
			log.Infof("Updated the non-error instance manager to state %v due to node down or deleted", longhorn.InstanceManagerStateUnknown)
			im.Status.Conditions = types.SetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypeNodeReady,
				longhorn.ConditionStatusFalse, longhorn.InstanceManagerConditionReasonNodeDown, "Instance manager node is down or deleted")
		}
	} else {
		im.Status.Conditions = types.SetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypeNodeReady,
			longhorn.ConditionStatusTrue, "", "")
	}

	return nil
}

// syncInstanceStatus sets the status of instances in special cases independent of InstanceManagerMonitor (e.g. when
// InstanceManagerMonitor isn't running yet).
func (imc *InstanceManagerController) syncInstanceStatus(im *longhorn.InstanceManager) error {
	switch im.Status.CurrentState {
	case longhorn.InstanceManagerStateStopped,
		longhorn.InstanceManagerStateError,
		longhorn.InstanceManagerStateStarting:
		// In these states, instance processes either are not running or will soon not be running.
		// This step prevents other controllers from being confused by stale information.
		// InstanceManagerMonitor will change this when/if it polls.
		im.Status.InstanceEngines = nil
		im.Status.InstanceEngineFrontends = nil
		im.Status.InstanceReplicas = nil
		im.Status.InstanceShards = nil
		im.Status.InstanceShardGroups = nil
		im.Status.BackingImages = nil
	case longhorn.InstanceManagerStateUpgrading:
		// A v2 EngineFrontend runs in the kernel on the source node and survives
		// the instance manager pod restart. Keep its last observed process status
		// so the EngineFrontend controller does not mistake this upgrade window for
		// a missing frontend process.
		im.Status.InstanceEngines = nil
		im.Status.InstanceReplicas = nil
		im.Status.InstanceShards = nil
		im.Status.InstanceShardGroups = nil
		im.Status.BackingImages = nil
	}
	return nil
}

func (imc *InstanceManagerController) isDateEngineCPUMaskCoreNumberApplied(im *longhorn.InstanceManager) (bool, error) {
	if !types.IsDataEngineV2(im.Spec.DataEngine) {
		return true, nil
	}

	if im.Status.CurrentState != longhorn.InstanceManagerStateRunning {
		return true, nil
	}

	spdkCoreNumber, err := imc.ds.GetSettingAsIntByDataEngine(types.SettingNameDataEngineNumberOfCPUCores, im.Spec.DataEngine)
	if err != nil {
		return false, errors.Wrapf(err, "failed to get %v setting for checking data engine CPU mask", types.SettingNameDataEngineNumberOfCPUCores)
	}

	if spdkCoreNumber > 0 {
		return im.Status.DataEngineStatus.V2.CPUCoreNumber == spdkCoreNumber, nil
	}

	if im.Spec.DataEngineSpec.V2.CPUMask != "" {
		return im.Spec.DataEngineSpec.V2.CPUMask == im.Status.DataEngineStatus.V2.CPUMask, nil
	}

	value, err := imc.ds.GetSettingValueExistedByDataEngine(types.SettingNameDataEngineCPUMask, im.Spec.DataEngine)
	if err != nil {
		return true, errors.Wrapf(err, "failed to get %v setting for updating data engine CPU mask", types.SettingNameDataEngineCPUMask)
	}

	return value == im.Status.DataEngineStatus.V2.CPUMask, nil
}

func (imc *InstanceManagerController) syncLogSettingsToInstanceManagerPod(im *longhorn.InstanceManager) error {
	if im.Status.CurrentState != longhorn.InstanceManagerStateRunning {
		return nil
	}

	client, err := engineapi.NewInstanceManagerClient(im, false)
	if err != nil {
		return errors.Wrapf(err, "failed to create instance manager client for %v", im.Name)
	}
	defer func(client io.Closer) {
		if closeErr := client.Close(); closeErr != nil {
			imc.logger.WithError(closeErr).Warn("Failed to close instance manager client")
		}
	}(client)

	settingNames := []types.SettingName{
		types.SettingNameLogLevel,
		types.SettingNameDataEngineLogLevel,
		types.SettingNameDataEngineLogFlags,
	}

	for _, settingName := range settingNames {
		switch settingName {
		case types.SettingNameLogLevel:
			value, err := imc.ds.GetSettingValueExisted(settingName)
			if err != nil {
				return err
			}
			// We use this to set the instance-manager log level, for either engine type.
			err = client.LogSetLevel("", "", value)
			if err != nil {
				return errors.Wrapf(err, "failed to set instance-manager log level to setting %v value: %v", settingName, value)
			}
		case types.SettingNameDataEngineLogLevel:
			// We use this to set the data engine (such as spdk_tgt for v2 data engine) log level independently of the instance-manager's.
			if types.IsDataEngineV2(im.Spec.DataEngine) {
				value, err := imc.ds.GetSettingValueExistedByDataEngine(settingName, im.Spec.DataEngine)
				if err != nil {
					return err
				}
				if err := client.LogSetLevel(longhorn.DataEngineTypeV2, "", value); err != nil {
					return errors.Wrapf(err, "failed to set data engine log level to setting %v value: %v", settingName, value)
				}
			}
		case types.SettingNameDataEngineLogFlags:
			if types.IsDataEngineV2(im.Spec.DataEngine) {
				value, err := imc.ds.GetSettingValueExistedByDataEngine(settingName, im.Spec.DataEngine)
				if err != nil {
					return err
				}
				if err := client.LogSetFlags(longhorn.DataEngineTypeV2, "spdk_tgt", value); err != nil {
					return errors.Wrapf(err, "failed to set data engine log flags to setting %v value: %v", settingName, value)
				}
			}
		}
	}

	return nil
}

func (imc *InstanceManagerController) handlePod(im *longhorn.InstanceManager) error {
	log := getLoggerForInstanceManager(imc.logger, im)

	imu, err := imc.ds.GetPendingOrActiveInstanceManagerUpgradeByNodeAndImageRO(im.Spec.NodeID, im.Spec.Image)
	if err != nil {
		return err
	}

	err = imc.syncLogSettingsToInstanceManagerPod(im)
	if err != nil {
		log.WithError(err).Warnf("Failed to sync log settings to instance manager pod %v", im.Name)
	}

	instanceManagerUpgradeInProgress, err := imc.syncInPlaceUpgradedInstanceManagerPod(im, imu)
	if err != nil {
		return err
	}
	instanceManagerUpgradeInProgress = instanceManagerUpgradeInProgress || imu != nil

	pod, err := imc.ds.GetPodRO(im.Namespace, im.Name)
	if err != nil {
		return errors.Wrapf(err, "failed to get pod for instance manager %v", im.Name)
	}
	replacePodForStorageNetwork := isStorageNetworkAttachmentMissing(im)
	if instanceManagerUpgradeInProgress && isInstanceManagerUpgradeTransientPodState(pod) && !replacePodForStorageNetwork {
		return nil
	}

	cpuResizeRequested, err := imc.syncGuaranteedInstanceManagerCPU(im, pod)
	if err != nil {
		return err
	}
	if cpuResizeRequested {
		return nil
	}

	err = imc.annotateCASafeToEvict(im)
	if err != nil {
		return err
	}

	dataEngineCPUMaskIsApplied, err := imc.isDateEngineCPUMaskCoreNumberApplied(im)
	if err != nil {
		log.WithError(err).Warnf("Failed to sync date engine CPU mask to instance manager pod %v", im.Name)
	}

	// hugepageSettingApplied: true means the pod is safe to keep (either settings
	// are synced, or node lacks capacity making deletion unsafe). false means settings
	// are not synced AND node has enough capacity, so deletion is safe to proceed.
	// hugepageSettingsSynced: true means the pod's hugepage limit and --spdk-memory-size
	// arg match the current settings. false means they differ or could not be verified.
	hugepageSettingApplied, hugepageSettingsSynced, err := imc.isHugepageSettingApplied(im)
	if err != nil {
		// Fail safe on verification errors: keep the pod deletion-blocked, but do not
		// claim the hugepage settings are synced when capacity/sync could not be verified.
		hugepageSettingApplied = true
		hugepageSettingsSynced = false
		log.WithError(err).Warnf("Failed to check hugepage setting applied state for instance manager pod %v", im.Name)
	}

	isSettingSynced, unSyncedSettings, isPodDeletedOrNotRunning, areInstancesRunningInPod, err := imc.areDangerZoneSettingsSyncedToIMPod(im)
	if err != nil {
		return err
	}

	recreatePodDuringInstanceManagerUpgrade := instanceManagerUpgradeInProgress &&
		(shouldRecreateInstanceManagerPodDuringInstanceManagerUpgrade(pod) || replacePodForStorageNetwork)

	// When hugepage settings are not synced and the pod is eligible for deletion,
	// decide whether to block or allow based on node hugepage capacity.
	if !hugepageSettingsSynced && !isPodDeletedOrNotRunning && !areInstancesRunningInPod {
		unSyncedSettings = append(unSyncedSettings, types.SettingNameDataEngineHugepageEnabled, types.SettingNameDataEngineMemorySize)

		if hugepageSettingApplied {
			// Node lacks sufficient hugepage capacity or capacity could not be verified.
			// Block ALL pod deletion to avoid leaving the replacement pod unschedulable (Pending).
			im.Status.Conditions = types.SetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypeSettingSynced,
				longhorn.ConditionStatusFalse, longhorn.InstanceManagerConditionReasonSettingNotSynced,
				fmt.Sprintf("Settings %v are not synced; skipping pod deletion because sufficient hugepage capacity for rescheduling cannot be confirmed", unSyncedSettings))
			log.Warnf("Skipping deletion of instance manager pod %v because sufficient hugepage capacity for rescheduling cannot be confirmed", im.Name)
			return nil
		}

		im.Status.Conditions = types.SetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypeSettingSynced,
			longhorn.ConditionStatusFalse, longhorn.InstanceManagerConditionReasonSettingNotSynced, fmt.Sprintf("Settings %v are not synced", unSyncedSettings))
	}

	isPodDeletionNotRequired := !recreatePodDuringInstanceManagerUpgrade &&
		((isSettingSynced && dataEngineCPUMaskIsApplied && hugepageSettingApplied) || areInstancesRunningInPod || isPodDeletedOrNotRunning)
	if im.Status.CurrentState != longhorn.InstanceManagerStateError &&
		im.Status.CurrentState != longhorn.InstanceManagerStateStopped &&
		isPodDeletionNotRequired {
		return nil
	}

	if replacePodForStorageNetwork {
		log.Warnf("Deleting instance manager pod %v because it has no IP on the storage network", im.Name)
	} else if isPodDeletedOrNotRunning {
		log.Warnf("Instance manager pod %v is deleted or not running, recreating the pod", im.Name)
	} else {
		log.Warnf("Deleting instance manager pod %v because some danger zone settings are not synced since no instances are running and the following conditions are met: "+
			"setting is not synced (%v) or data engine CPU mask is not applied (%v) or hugepage setting is not applied (%v)", im.Name, !isSettingSynced, !dataEngineCPUMaskIsApplied, !hugepageSettingApplied)
	}

	if err := imc.cleanupInstanceManagerPod(im.Name); err != nil {
		return err
	}

	// The instance manager pod should be created on the preferred node only.
	if imc.controllerID != im.Spec.NodeID {
		return nil
	}

	// Since `spec.nodeName` is specified during the pod creation,
	// the node cordon cannot prevent the pod being launched.
	if unscheduled, err := imc.ds.IsKubeNodeUnschedulable(im.Spec.NodeID); unscheduled || err != nil {
		if unscheduled {
			im.Status.Conditions = types.SetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypeNodeReady,
				longhorn.ConditionStatusFalse, longhorn.InstanceManagerConditionReasonNodeUnschedulable, fmt.Sprintf("Instance manager node %v is unschedulable", im.Spec.NodeID))
		}
		return err
	}

	backoffID := im.Name
	if imc.backoff.IsInBackOffSinceUpdate(backoffID, time.Now()) {
		backoffDuration := imc.backoff.Get(backoffID)
		log.Infof("Skipping pod creation for instance manager %s, will retry after backoff of %s", im.Name, backoffDuration)
		return enqueueAfterDelay(imc.queue, im, backoffDuration)
	}
	log.Infof("Creating pod for instance manager %s", im.Name)
	imc.backoff.Next(backoffID, time.Now())
	if err := imc.createInstanceManagerPod(im); err != nil {
		return errors.Wrap(err, "failed to create pod for instance manager")
	}

	return nil
}

func (imc *InstanceManagerController) annotateCASafeToEvict(im *longhorn.InstanceManager) error {
	pod, err := imc.ds.GetPod(im.Name)
	if err != nil {
		return errors.Wrapf(err, "cannot get pod for instance manager %v", im.Name)
	}
	if pod == nil {
		return nil
	}

	clusterAutoscalerEnabled, err := imc.ds.GetSettingAsBool(types.SettingNameKubernetesClusterAutoscalerEnabled)
	if err != nil {
		return err
	}

	if pod.Annotations == nil {
		pod.Annotations = make(map[string]string)
	}
	val, exist := pod.Annotations[types.KubernetesClusterAutoscalerSafeToEvictKey]
	updateAnnotation := clusterAutoscalerEnabled && (!exist || val != "true")
	deleteAnnotation := !clusterAutoscalerEnabled && exist
	if updateAnnotation {
		pod.Annotations[types.KubernetesClusterAutoscalerSafeToEvictKey] = "true"
	} else if deleteAnnotation {
		delete(pod.Annotations, types.KubernetesClusterAutoscalerSafeToEvictKey)
	} else {
		return nil
	}

	imc.logger.Infof("Updating annotation %v for pod %v/%v", types.KubernetesClusterAutoscalerSafeToEvictKey, pod.Namespace, pod.Name)
	if _, err := imc.kubeClient.CoreV1().Pods(pod.Namespace).Update(context.TODO(), pod, metav1.UpdateOptions{}); err != nil {
		return err
	}

	return nil
}

func (imc *InstanceManagerController) areDangerZoneSettingsSyncedToIMPod(im *longhorn.InstanceManager) (isSynced bool, unSyncedDangerSettings []types.SettingName, isPodDeletedOrNotRunning, areInstancesRunningInPod bool, err error) {
	if im.Status.CurrentState == longhorn.InstanceManagerStateUpgrading {
		return true, nil, true, false, nil
	}
	if im.Status.CurrentState != longhorn.InstanceManagerStateRunning {
		return false, nil, true, false, nil
	}

	for _, instance := range types.ConsolidateInstances(im.Status.InstanceEngines, im.Status.InstanceEngineFrontends, im.Status.InstanceReplicas) {
		if instance.Status.State == longhorn.InstanceStateRunning || instance.Status.State == longhorn.InstanceStateStarting {
			return false, nil, false, true, nil
		}
	}

	pod, err := imc.ds.GetPodRO(im.Namespace, im.Name)
	if err != nil {
		return false, nil, false, false, errors.Wrapf(err, "cannot get pod for instance manager %v", im.Name)
	}
	if pod == nil {
		return false, nil, true, false, nil
	}

	unSyncedDangerSettings = []types.SettingName{}
	for settingName := range types.GetDangerZoneSettings() {
		isSettingSynced := true
		setting, err := imc.ds.GetSettingWithAutoFillingRO(settingName)
		if err != nil {
			return false, nil, false, false, err
		}
		switch settingName {
		case types.SettingNameTaintToleration:
			isSettingSynced, err = imc.isSettingTaintTolerationSynced(setting, pod)
		case types.SettingNameSystemManagedComponentsNodeSelector:
			isSettingSynced, err = imc.isSettingNodeSelectorSynced(setting, pod)
		case types.SettingNameGuaranteedInstanceManagerCPU:
			isSettingSynced, err = imc.isSettingGuaranteedInstanceManagerCPUSynced(setting, pod)
		case types.SettingNamePriorityClass:
			isSettingSynced, err = imc.isSettingPriorityClassSynced(setting, pod)
		case types.SettingNameStorageNetwork:
			isSettingSynced, err = imc.isSettingStorageNetworkSynced(setting, pod)
		case types.SettingNameV1DataEngine, types.SettingNameV2DataEngine, types.SettingNameLocalDataEngine:
			isSettingSynced, err = imc.isSettingDataEngineSynced(settingName, im)
		case types.SettingNameInstanceManagerPodLivenessProbeTimeout:
			isSettingSynced, err = imc.isSettingInstanceManagerPodLivenessProbeTimeoutSynced(setting, pod)
		case types.SettingNameLogPath:
			// TODO: Support log path for v1 data engine.
			if types.IsDataEngineV2(im.Spec.DataEngine) {
				isSettingSynced, err = imc.isSettingLogPathSynced(setting, pod)
			}
		case types.SettingNameDataEngineInterruptModeEnabled:
			isSettingSynced, err = imc.isSettingInterruptModeEnabledSynced(setting, im)
		case types.SettingNameDataEngineIobufLargePoolSize:
			isSettingSynced, err = imc.isSettingIobufLargePoolSizeSynced(im, pod)
		case types.SettingNameDataEngineIobufSmallPoolSize:
			isSettingSynced, err = imc.isSettingIobufSmallPoolSizeSynced(im, pod)
		case types.SettingNameDataEngineCPUIsolationEnabled:
			isSettingSynced, err = imc.isSettingCPUIsolationEnabledSynced(setting, im, pod)
		case types.SettingNameDataEngineDedicatedMainCoreEnabled:
			isSettingSynced, err = imc.isSettingDedicatedMainCoreEnabledSynced(im, pod)
		}
		if err != nil {
			return false, nil, false, false, err
		}
		if !isSettingSynced {
			unSyncedDangerSettings = append(unSyncedDangerSettings, settingName)
		}
	}
	if len(unSyncedDangerSettings) > 0 {
		im.Status.Conditions = types.SetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypeSettingSynced,
			longhorn.ConditionStatusFalse, longhorn.InstanceManagerConditionReasonSettingNotSynced, fmt.Sprintf("Settings %v are not synced", unSyncedDangerSettings))
		return false, unSyncedDangerSettings, false, false, nil
	}

	im.Status.Conditions = types.SetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypeSettingSynced,
		longhorn.ConditionStatusTrue, "", "")
	return true, nil, false, false, nil
}

func (imc *InstanceManagerController) isSettingTaintTolerationSynced(setting *longhorn.Setting, pod *corev1.Pod) (bool, error) {
	newTolerationsList, err := types.UnmarshalTolerations(setting.Value)
	if err != nil {
		return false, err
	}
	newTolerationsMap := util.TolerationListToMap(newTolerationsList)
	lastAppliedTolerations, err := getLastAppliedTolerationsList(pod)
	if err != nil {
		return false, err
	}

	return reflect.DeepEqual(util.TolerationListToMap(lastAppliedTolerations), newTolerationsMap), nil
}

func (imc *InstanceManagerController) isSettingNodeSelectorSynced(setting *longhorn.Setting, pod *corev1.Pod) (bool, error) {
	newNodeSelector, err := types.UnmarshalNodeSelector(setting.Value)
	if err != nil {
		return false, err
	}
	if pod.Spec.NodeSelector == nil && len(newNodeSelector) == 0 {
		return true, nil
	}

	return reflect.DeepEqual(pod.Spec.NodeSelector, newNodeSelector), nil
}

func (imc *InstanceManagerController) isSettingGuaranteedInstanceManagerCPUSynced(setting *longhorn.Setting, pod *corev1.Pod) (bool, error) {
	lhNode, err := imc.ds.GetNode(pod.Spec.NodeName)
	if err != nil {
		return false, err
	}
	if types.GetCondition(lhNode.Status.Conditions, longhorn.NodeConditionTypeReady).Status != longhorn.ConditionStatusTrue {
		return true, nil
	}

	resourceReq, err := GetInstanceManagerCPURequirement(imc.ds, pod.Name)
	if err != nil {
		return false, err
	}
	podResourceReq := pod.Spec.Containers[0].Resources
	return IsSameGuaranteedCPURequirement(resourceReq, &podResourceReq), nil
}

// syncGuaranteedInstanceManagerCPU resizes the CPU request of a running v1 instance manager pod in
// place. It returns true after requesting a resize, because the cached pod still has the previous
// request and the rest of the pod handling would treat it as unsynced in this sync. The kubelet
// applies the resize asynchronously and reports failures through pod events. It returns false
// otherwise; if the pod cannot be resized in place, the regular danger zone setting handling recreates
// it once no instances are running on it.
func (imc *InstanceManagerController) syncGuaranteedInstanceManagerCPU(im *longhorn.InstanceManager, pod *corev1.Pod) (bool, error) {
	if im.Spec.DataEngine != longhorn.DataEngineTypeV1 || pod == nil || len(pod.Spec.Containers) == 0 {
		return false, nil
	}
	if im.Status.CurrentState != longhorn.InstanceManagerStateRunning || pod.Status.Phase != corev1.PodRunning {
		return false, nil
	}

	lhNode, err := imc.ds.GetNodeRO(im.Spec.NodeID)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, errors.Wrapf(err, "failed to get node %v for instance manager %v", im.Spec.NodeID, im.Name)
	}
	if types.GetCondition(lhNode.Status.Conditions, longhorn.NodeConditionTypeReady).Status != longhorn.ConditionStatusTrue {
		return false, nil
	}

	resourceReq, err := GetInstanceManagerCPURequirement(imc.ds, im.Name)
	if err != nil {
		return false, errors.Wrapf(err, "failed to get CPU request for instance manager %v", im.Name)
	}
	currentResourceReq := &pod.Spec.Containers[0].Resources
	if IsSameGuaranteedCPURequirement(resourceReq, currentResourceReq) {
		return false, nil
	}

	if !canResizeInstanceManagerCPUInPlace(currentResourceReq, resourceReq) {
		return false, nil
	}
	resizeSupported, err := isInPlacePodResizeSupportedForNode(imc.ds, pod.Spec.NodeName)
	if err != nil {
		return false, err
	}
	if !resizeSupported {
		return false, nil
	}

	currentCPU := currentResourceReq.Requests[corev1.ResourceCPU]
	desiredCPU := resourceReq.Requests[corev1.ResourceCPU]
	resizedPod := pod.DeepCopy()
	resizedPod.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU] = desiredCPU

	if _, err := imc.ds.UpdatePodResize(resizedPod); err != nil {
		if isPodResizeRejectedError(err) {
			imc.eventRecorder.Eventf(im, corev1.EventTypeWarning, constant.EventReasonFailedResizing,
				"Failed to resize CPU request of instance manager pod %v in place, the pod will be recreated once no instances are running on it: %v", pod.Name, err)
			return false, nil
		}
		return false, errors.Wrapf(err, "failed to resize CPU request for instance manager pod %v", pod.Name)
	}

	getLoggerForInstanceManager(imc.logger, im).Infof("Requested in-place CPU request resize of instance manager pod %v from %v to %v", pod.Name, currentCPU.String(), desiredCPU.String())
	imc.eventRecorder.Eventf(im, corev1.EventTypeNormal, constant.EventReasonResizing,
		"Requested in-place CPU request resize of instance manager pod %v from %v to %v", pod.Name, currentCPU.String(), desiredCPU.String())
	return true, nil
}

// isPodResizeRejectedError returns true if the API server rejected the resize request, e.g. because of
// missing RBAC permission for the pods/resize subresource, an admission webhook or policy denial, a
// resource quota or validation. Conflicts, throttling, timeouts, server and connection errors are
// transient and return false, so the resize is retried.
func isPodResizeRejectedError(err error) bool {
	var statusErr *apierrors.StatusError
	if !errors.As(err, &statusErr) {
		return false
	}
	switch code := statusErr.Status().Code; code {
	case http.StatusConflict, http.StatusTooManyRequests, http.StatusRequestTimeout:
		return false
	default:
		return code >= http.StatusBadRequest && code < http.StatusInternalServerError
	}
}

func (imc *InstanceManagerController) isSettingPriorityClassSynced(setting *longhorn.Setting, pod *corev1.Pod) (bool, error) {
	return pod.Spec.PriorityClassName == setting.Value, nil
}

func (imc *InstanceManagerController) isSettingLogPathSynced(setting *longhorn.Setting, pod *corev1.Pod) (bool, error) {
	if pod.Spec.Containers[0].VolumeMounts == nil {
		// If there are no volume mounts, we consider it synced.
		return true, nil
	}

	logPath := setting.Value
	if logPath == "" {
		logPath = types.DefaultLogDirectoryOnHost
	}

	normalizedLogPath := filepath.Clean(logPath)
	for _, v := range pod.Spec.Volumes {
		if v.Name == "log" {
			if filepath.Clean(v.HostPath.Path) == normalizedLogPath {
				return true, nil
			}
			imc.logger.Warnf("Instance manager pod %v log path %v is not synced with setting %v value %v",
				pod.Name, filepath.Clean(v.HostPath.Path), types.SettingNameLogPath, normalizedLogPath)
			return false, nil
		}
	}

	// If the log volume is not found, we consider it is synced.
	return true, nil
}

func (imc *InstanceManagerController) isSettingInstanceManagerPodLivenessProbeTimeoutSynced(setting *longhorn.Setting, pod *corev1.Pod) (bool, error) {
	if pod.Spec.Containers[0].LivenessProbe == nil {
		// If the liveness probe is not set, we consider it synced.
		return true, nil
	}

	timeoutSeconds, err := strconv.Atoi(setting.Value)
	if err != nil {
		return false, errors.Wrapf(err, "failed to convert %v setting value %v to int",
			types.SettingNameInstanceManagerPodLivenessProbeTimeout, setting.Value)
	}

	return pod.Spec.Containers[0].LivenessProbe.TimeoutSeconds == int32(timeoutSeconds), nil
}

func (imc *InstanceManagerController) isSettingStorageNetworkSynced(setting *longhorn.Setting, pod *corev1.Pod) (bool, error) {
	nadAnnot := string(types.CNIAnnotationNetworks)
	nadAnnotValue := types.CreateCniAnnotationFromSetting(setting, types.StorageNetworkInterface)
	return pod.Annotations[nadAnnot] == nadAnnotValue, nil
}

// isSettingDataEngineSynced checks if the data engine setting is synced with the instance manager.
// If the data engine setting is disabled, it checks if the instance manager's data engine type is equal to the disabled data engine type.
// If YES, this instance manager pod should be removed if no running instances are found.
func (imc *InstanceManagerController) isSettingDataEngineSynced(settingName types.SettingName, im *longhorn.InstanceManager) (bool, error) {
	enabled, err := imc.ds.GetSettingAsBool(settingName)
	if err != nil {
		return false, errors.Wrapf(err, "failed to get %v setting for checking data engine sync", settingName)
	}
	var dataEngine longhorn.DataEngineType
	switch settingName {
	case types.SettingNameV1DataEngine:
		dataEngine = longhorn.DataEngineTypeV1
	case types.SettingNameV2DataEngine:
		dataEngine = longhorn.DataEngineTypeV2
	case types.SettingNameLocalDataEngine:
		dataEngine = longhorn.DataEngineTypeLocal
	}
	if !enabled && im.Spec.DataEngine == dataEngine {
		return false, nil
	}

	return true, nil
}

func (imc *InstanceManagerController) isSettingInterruptModeEnabledSynced(setting *longhorn.Setting, im *longhorn.InstanceManager) (bool, error) {
	if !types.IsDataEngineV2(im.Spec.DataEngine) {
		return true, nil
	}

	settingValue, err := imc.ds.GetSettingValueExistedByDataEngine(types.SettingNameDataEngineInterruptModeEnabled, im.Spec.DataEngine)
	if err != nil {
		return false, err
	}

	return im.Status.DataEngineStatus.V2.InterruptModeEnabled == settingValue, nil
}

// resolveCPUIsolationEnabled returns the effective CPU-isolation-enabled value
// for a V2 instance manager, in the following order of precedence:
//
//  1. Interrupt mode: CPU isolation only protects busy-polling SPDK reactors from
//     being preempted, so it is disabled whenever the SPDK target runs in
//     interrupt mode, regardless of any other input.
//  2. The per-IM Spec.DataEngineSpec.V2.CPUIsolationEnabled field:
//     "true" -> enabled, "false" -> disabled, "" -> fall through.
//  3. The cluster-wide data-engine-cpu-isolation-enabled setting.
func (imc *InstanceManagerController) resolveCPUIsolationEnabled(im *longhorn.InstanceManager) (bool, error) {
	interruptMode, err := imc.ds.GetSettingValueExistedByDataEngine(types.SettingNameDataEngineInterruptModeEnabled, im.Spec.DataEngine)
	if err != nil {
		return false, err
	}
	if interruptMode == longhorn.TrueValue {
		return false, nil
	}

	switch im.Spec.DataEngineSpec.V2.CPUIsolationEnabled {
	case longhorn.TrueValue:
		return true, nil
	case longhorn.FalseValue:
		return false, nil
	}

	val, err := imc.ds.GetSettingValueExistedByDataEngine(types.SettingNameDataEngineCPUIsolationEnabled, im.Spec.DataEngine)
	if err != nil {
		return false, err
	}
	return val == longhorn.TrueValue, nil
}

// isSettingCPUIsolationEnabledSynced returns true if the effective CPU-isolation
// value (see resolveCPUIsolationEnabled) matches what the V2 instance-manager
// pod was started with. The pod
// always receives --longhorn-control-path (so we can reconcile stale state
// across restarts even after toggling off); the actual toggle is the presence
// of --enable-irq-affinity, --enable-workqueue-affinity, AND --enable-rps in the
// pod's args. All flags are set together, so the effective state is "enabled"
// only when all are present.
func (imc *InstanceManagerController) isSettingCPUIsolationEnabledSynced(setting *longhorn.Setting, im *longhorn.InstanceManager, pod *corev1.Pod) (bool, error) {
	if !types.IsDataEngineV2(im.Spec.DataEngine) {
		return true, nil
	}
	if pod == nil || len(pod.Spec.Containers) == 0 {
		return true, nil
	}

	wantEnabled, err := imc.resolveCPUIsolationEnabled(im)
	if err != nil {
		return false, err
	}

	hasIRQFlag := false
	hasWorkqueueFlag := false
	hasRPSFlag := false
	for _, a := range pod.Spec.Containers[0].Args {
		switch a {
		case "--enable-irq-affinity":
			hasIRQFlag = true
		case "--enable-workqueue-affinity":
			hasWorkqueueFlag = true
		case "--enable-rps":
			hasRPSFlag = true
		}
	}
	hasEnabled := hasIRQFlag && hasWorkqueueFlag && hasRPSFlag
	return wantEnabled == hasEnabled, nil
}

// isHugepageSettingApplied checks whether hugepage-related settings are effectively
// applied to the IM pod. It returns:
//   - applied: true if the pod should be considered safe to keep (settings synced,
//     or node lacks capacity making deletion unsafe)
//   - synced: true if the pod's hugepage limit and --spdk-memory-size arg match
//     the current settings
//
// applied is true (consider safe to keep) if:
//   - The data engine is V1 (hugepages not used)
//   - The IM is not running
//   - The pod's hugepage limit and --spdk-memory-size arg match the current settings
//   - The settings are NOT synced but the node lacks sufficient total hugepage
//     capacity to reschedule the pod, making deletion unsafe
func (imc *InstanceManagerController) isHugepageSettingApplied(im *longhorn.InstanceManager) (applied, synced bool, err error) {
	if !types.IsDataEngineV2(im.Spec.DataEngine) {
		return true, true, nil
	}

	if im.Status.CurrentState != longhorn.InstanceManagerStateRunning {
		return true, true, nil
	}

	pod, err := imc.ds.GetPodRO(im.Namespace, im.Name)
	if err != nil {
		return false, false, errors.Wrapf(err, "cannot get pod for instance manager %v", im.Name)
	}
	if pod == nil {
		return true, true, nil
	}

	limitSynced, err := imc.isSettingHugepageLimitSynced(im, pod)
	if err != nil {
		return false, false, err
	}

	argSynced, err := imc.isSettingMemorySizeArgSynced(im, pod)
	if err != nil {
		return false, false, err
	}

	if limitSynced && argSynced {
		return true, true, nil
	}

	// Settings not synced - check if the node has enough total hugepage capacity
	// to safely reschedule the pod after deletion.
	nodeHasCapacity, err := imc.nodeHasEnoughHugepageTotalCapacity(im)
	if err != nil {
		return false, false, err
	}

	// If the node doesn't have enough total capacity, deletion would leave the
	// IM pod unschedulable (Pending). Return applied=true to prevent deletion,
	// but synced=false so the condition reflects the actual state.
	return !nodeHasCapacity, false, nil
}

// isSettingHugepageLimitSynced checks whether the pod's hugepages-2Mi resource limit
// matches the expected value derived from the hugepage-enabled and memory-size settings.
func (imc *InstanceManagerController) isSettingHugepageLimitSynced(im *longhorn.InstanceManager, pod *corev1.Pod) (bool, error) {
	if !types.IsDataEngineV2(im.Spec.DataEngine) {
		return true, nil
	}

	hugepageEnabled, err := imc.ds.GetSettingAsBoolByDataEngine(types.SettingNameDataEngineHugepageEnabled, im.Spec.DataEngine)
	if err != nil {
		return false, err
	}

	memorySize, err := imc.ds.GetSettingAsIntByDataEngine(types.SettingNameDataEngineMemorySize, im.Spec.DataEngine)
	if err != nil {
		return false, err
	}

	if len(pod.Spec.Containers) == 0 {
		return false, nil
	}

	expectedHugepage := int64(0)
	if hugepageEnabled {
		expectedHugepage = memorySize
	}
	expectedHugepageQuantity := fmt.Sprintf("%dMi", expectedHugepage)
	expectedQuantity, err := resource.ParseQuantity(expectedHugepageQuantity)
	if err != nil {
		return false, errors.Wrapf(err, "failed to parse expected hugepage quantity %q", expectedHugepageQuantity)
	}
	currentQuantity := pod.Spec.Containers[0].Resources.Limits[corev1.ResourceName("hugepages-2Mi")]
	return currentQuantity.Cmp(expectedQuantity) == 0, nil
}

// isSettingMemorySizeArgSynced checks whether the pod's --spdk-memory-size argument
// matches the current memory-size setting value.
func (imc *InstanceManagerController) isSettingMemorySizeArgSynced(im *longhorn.InstanceManager, pod *corev1.Pod) (bool, error) {
	if !types.IsDataEngineV2(im.Spec.DataEngine) {
		return true, nil
	}

	memorySize, err := imc.ds.GetSettingAsIntByDataEngine(types.SettingNameDataEngineMemorySize, im.Spec.DataEngine)
	if err != nil {
		return false, err
	}

	if len(pod.Spec.Containers) == 0 {
		return false, nil
	}

	currentMemorySize := getContainerArgValue(pod.Spec.Containers[0].Args, "--spdk-memory-size")
	expectedMemorySize := fmt.Sprintf("%d", memorySize)
	return currentMemorySize == expectedMemorySize, nil
}

// nodeHasEnoughHugepageTotalCapacity checks whether the node's total allocatable
// (or capacity) hugepages meet the required memory size. It does NOT account for
// hugepages already consumed by other pods on the node. This means a true result
// is necessary but not sufficient for the new IM pod to be schedulable. A false
// result, however, guarantees the pod cannot schedule and deletion should be skipped.
func (imc *InstanceManagerController) nodeHasEnoughHugepageTotalCapacity(im *longhorn.InstanceManager) (bool, error) {
	if !types.IsDataEngineV2(im.Spec.DataEngine) {
		return true, nil
	}

	hugepageEnabled, err := imc.ds.GetSettingAsBoolByDataEngine(types.SettingNameDataEngineHugepageEnabled, im.Spec.DataEngine)
	if err != nil {
		return false, err
	}

	if !hugepageEnabled {
		return true, nil
	}

	memorySize, err := imc.ds.GetSettingAsIntByDataEngine(types.SettingNameDataEngineMemorySize, im.Spec.DataEngine)
	if err != nil {
		return false, err
	}

	kubeNode, err := imc.ds.GetKubernetesNodeRO(im.Spec.NodeID)
	if err != nil {
		return false, errors.Wrapf(err, "failed to get kubernetes node %v for hugepage check", im.Spec.NodeID)
	}

	hugepagesResourceName := corev1.ResourceName("hugepages-2Mi")
	hugepages2MiAllocatable, exists := kubeNode.Status.Allocatable[hugepagesResourceName]
	if !exists {
		hugepages2MiAllocatable = kubeNode.Status.Capacity[hugepagesResourceName]
	}

	requiredHugePagesQuantity := fmt.Sprintf("%dMi", memorySize)
	requiredHugePages, err := resource.ParseQuantity(requiredHugePagesQuantity)
	if err != nil {
		return false, errors.Wrapf(err, "failed to parse required hugepages quantity for memory size %v", memorySize)
	}

	return hugepages2MiAllocatable.Cmp(requiredHugePages) >= 0, nil
}

// isSettingIobufLargePoolSizeSynced checks whether the pod's --spdk-iobuf-large-pool-size
// argument matches the current setting. A value not greater than SPDK's built-in default
// (types.BuiltinIobufLargePoolSize) means the flag is omitted from the pod args, so an
// absent flag is considered synced; this prevents recreating existing pods that predate the setting
// when the setting is at SPDK's built-in default.
func (imc *InstanceManagerController) isSettingIobufLargePoolSizeSynced(im *longhorn.InstanceManager, pod *corev1.Pod) (bool, error) {
	if !types.IsDataEngineV2(im.Spec.DataEngine) {
		return true, nil
	}

	if len(pod.Spec.Containers) == 0 {
		return false, nil
	}

	iobufLargePoolSize, err := imc.ds.GetSettingAsIntByDataEngine(types.SettingNameDataEngineIobufLargePoolSize, im.Spec.DataEngine)
	if err != nil {
		return false, err
	}

	expected := ""
	if iobufLargePoolSize > types.BuiltinIobufLargePoolSize {
		expected = fmt.Sprintf("%d", iobufLargePoolSize)
	}
	current := getContainerArgValue(pod.Spec.Containers[0].Args, "--spdk-iobuf-large-pool-size")
	return current == expected, nil
}

// isSettingIobufSmallPoolSizeSynced checks the pod's --spdk-iobuf-small-pool-size against the
// setting. At or below SPDK's built-in default (types.BuiltinIobufSmallPoolSize) the flag
// is omitted, so an absent flag is synced.
func (imc *InstanceManagerController) isSettingIobufSmallPoolSizeSynced(im *longhorn.InstanceManager, pod *corev1.Pod) (bool, error) {
	if !types.IsDataEngineV2(im.Spec.DataEngine) {
		return true, nil
	}

	if len(pod.Spec.Containers) == 0 {
		return false, nil
	}

	iobufSmallPoolSize, err := imc.ds.GetSettingAsIntByDataEngine(types.SettingNameDataEngineIobufSmallPoolSize, im.Spec.DataEngine)
	if err != nil {
		return false, err
	}

	expected := ""
	if iobufSmallPoolSize > types.BuiltinIobufSmallPoolSize {
		expected = fmt.Sprintf("%d", iobufSmallPoolSize)
	}
	current := getContainerArgValue(pod.Spec.Containers[0].Args, "--spdk-iobuf-small-pool-size")
	return current == expected, nil
}

func (imc *InstanceManagerController) isSettingDedicatedMainCoreEnabledSynced(im *longhorn.InstanceManager, pod *corev1.Pod) (bool, error) {
	if !types.IsDataEngineV2(im.Spec.DataEngine) {
		return true, nil
	}

	if len(pod.Spec.Containers) == 0 {
		return false, nil
	}

	dedicatedMainCoreEnabled, err := imc.ds.GetSettingAsBoolByDataEngine(types.SettingNameDataEngineDedicatedMainCoreEnabled, im.Spec.DataEngine)
	if err != nil {
		return false, err
	}

	hasFlag := slices.Contains(pod.Spec.Containers[0].Args, "--spdk-no-dedicated-main-core")
	return hasFlag == !dedicatedMainCoreEnabled, nil
}

func (imc *InstanceManagerController) syncInstanceManagerAPIVersion(im *longhorn.InstanceManager) error {
	// Avoid changing API versions when InstanceManagers are state Unknown.
	// Then once required (in the future), the monitor could still talk with the pod and update processes in some corner cases. e.g., kubelet restart.
	// But for now this controller will do nothing for Unknown InstanceManagers.
	if im.Status.CurrentState != longhorn.InstanceManagerStateRunning && im.Status.CurrentState != longhorn.InstanceManagerStateUnknown {
		im.Status.APIVersion = engineapi.UnknownInstanceManagerAPIVersion
		im.Status.APIMinVersion = engineapi.UnknownInstanceManagerAPIVersion
		return nil
	}

	shouldUpdateAPIVersion := im.Status.APIVersion == engineapi.UnknownInstanceManagerAPIVersion
	shouldUpdateProxyAPIVersion := im.Status.ProxyAPIVersion == engineapi.UnknownInstanceManagerProxyAPIVersion
	if im.Status.CurrentState == longhorn.InstanceManagerStateRunning && (shouldUpdateAPIVersion || shouldUpdateProxyAPIVersion) {
		if err := imc.versionUpdater(im); err != nil {
			if isTransientGRPCError(err) {
				return errors.Mark(err, errInstanceManagerNotServing)
			}
			return err
		}
	}
	return nil
}

func (imc *InstanceManagerController) syncMonitor(im *longhorn.InstanceManager) error {
	// For now Longhorn won't actively disable or enable monitoring when the InstanceManager is Unknown.
	if im.Status.CurrentState == longhorn.InstanceManagerStateUnknown {
		return nil
	}

	isMonitorRequired := im.Status.CurrentState == longhorn.InstanceManagerStateRunning &&
		engineapi.CheckInstanceManagerCompatibility(im.Status.APIMinVersion, im.Status.APIVersion) == nil

	if isMonitorRequired {
		imc.startMonitoring(im)
	} else {
		imc.stopMonitoring(im.Name)
	}

	return nil
}

func (imc *InstanceManagerController) syncInstanceManagerPDB(im *longhorn.InstanceManager) error {
	if err := imc.cleanUpPDBForNonExistingIM(); err != nil {
		return err
	}

	if im.Status.CurrentState != longhorn.InstanceManagerStateRunning {
		return nil
	}

	unschedulable, err := imc.ds.IsKubeNodeUnschedulable(im.Spec.NodeID)
	if err != nil {
		return err
	}

	imPDB, err := imc.ds.GetPDBRO(types.GetPDBName(im))
	if err != nil && !datastore.ErrorIsNotFound(err) {
		return err
	}

	// When current node is unschedulable, it is a signal that the node is being
	// cordoned/drained. The replica IM PDB can be delete when there is least one
	// IM PDB on another schedulable node to protect detached volume data.
	//
	// During Cluster Autoscaler scale down, when a node is marked unschedulable
	// means CA already decided that this node is not blocked by any pod PDB limit.
	// Hence there is no need to check when Cluster Autoscaler is enabled.
	if unschedulable {
		im.Status.Conditions = types.SetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypeNodeReady,
			longhorn.ConditionStatusFalse, longhorn.InstanceManagerConditionReasonNodeUnschedulable, fmt.Sprintf("Instance manager node %v is unschedulable", im.Spec.NodeID))

		if imPDB == nil {
			return nil
		}

		canDeletePDB, msg, err := imc.canDeleteInstanceManagerPDB(im, unschedulable)
		if err != nil {
			return err
		}

		if !canDeletePDB {
			imc.logger.Infof("Node %v is marked unschedulable but removing %v PDB is blocked: %v ", im.Name, imc.controllerID, msg)
			return nil
		}

		imc.logger.Infof("Removing %v PDB since Node %v is marked unschedulable", im.Name, imc.controllerID)
		if err := imc.deleteInstanceManagerPDB(im); err != nil {
			return err
		}
		imc.recordStrictLocalEvictionSkipped(im)
		return nil
	}
	im.Status.Conditions = types.SetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypeNodeReady,
		longhorn.ConditionStatusTrue, "", "")

	// If the setting is enabled, Longhorn needs to retain the least IM PDBs as
	// possible. Each volume will have at least one replica under the protection
	// of an IM PDB while no redundant PDB blocking the Cluster Autoscaler from
	// scale down.
	// CA considers a node is unremovable when there are strict PDB limits
	// protecting the pods on the node.
	//
	// If the setting is disabled, Longhorn will blindly create IM PDBs for all
	// engine and replica IMs.
	clusterAutoscalerEnabled, err := imc.ds.GetSettingAsBool(types.SettingNameKubernetesClusterAutoscalerEnabled)
	if err != nil {
		return err
	}

	if clusterAutoscalerEnabled {
		canDeletePDB, msg, err := imc.canDeleteInstanceManagerPDB(im, unschedulable)
		if err != nil {
			return err
		}

		if !canDeletePDB {
			imc.logger.Debugf("Autoscaler is enabled but removing %v PDB for node %v is blocked: %v", im.Name, imc.controllerID, msg)
			if imPDB == nil {
				return imc.createInstanceManagerPDB(im)
			}
			return nil
		}

		if imPDB != nil {
			return imc.deleteInstanceManagerPDB(im)
		}

		return nil
	}

	// Make sure that there is a PodDisruptionBudget to protect this instance manager in normal case.
	if imPDB == nil {
		return imc.createInstanceManagerPDB(im)
	}

	return nil
}

func (imc *InstanceManagerController) cleanUpPDBForNonExistingIM() error {
	ims, err := imc.ds.ListInstanceManagersRO()
	if err != nil {
		if !datastore.ErrorIsNotFound(err) {
			return err
		}
		ims = make(map[string]*longhorn.InstanceManager)
	}

	imPDBs, err := imc.ds.ListPDBsRO()
	if err != nil {
		if !datastore.ErrorIsNotFound(err) {
			return err
		}
		imPDBs = make(map[string]*policyv1.PodDisruptionBudget)
	}

	for pdbName, pdb := range imPDBs {
		if pdb.Spec.Selector == nil || pdb.Spec.Selector.MatchLabels == nil {
			continue
		}
		labelValue, ok := pdb.Spec.Selector.MatchLabels[types.GetLonghornLabelComponentKey()]
		if !ok {
			continue
		}
		if labelValue != types.LonghornLabelInstanceManager {
			continue
		}
		if _, ok := ims[types.GetIMNameFromPDBName(pdbName)]; ok {
			continue
		}
		if err := imc.ds.DeletePDB(pdbName); err != nil {
			if !datastore.ErrorIsNotFound(err) {
				return err
			}
		}
	}

	return nil
}

func (imc *InstanceManagerController) deleteInstanceManagerPDB(im *longhorn.InstanceManager) error {
	name := types.GetPDBName(im)
	imc.logger.Infof("Deleting %v PDB", name)
	err := imc.ds.DeletePDB(name)
	if err != nil && !datastore.ErrorIsNotFound(err) {
		return err
	}
	return nil
}

// isInstanceManagerDataPlaneStopped reports whether the spdk_tgt of the given instance
// manager is known to have stopped, based on its pod.
//
// The aggregate im.Status.CurrentState is not enough: syncStatusWithPod also reports Error
// for a running pod that merely has a deletion timestamp, and for the Unknown pod phase
// where the kubelet is out of contact and the container may still be serving IO. Only a
// missing pod or terminated containers prove that no initiator is left running.
func isInstanceManagerDataPlaneStopped(pod *corev1.Pod) bool {
	// The pod is gone, so the spdk_tgt that owned the initiators went with it.
	if pod == nil {
		return true
	}

	switch pod.Status.Phase {
	case corev1.PodFailed, corev1.PodSucceeded:
		return true
	case corev1.PodUnknown:
		// The kubelet cannot be reached, so the container statuses below are stale.
		return false
	}

	if pod.DeletionTimestamp == nil {
		return false
	}
	// The pod is terminating. Wait for the kubelet to report every container as terminated
	// rather than removing the devices while spdk_tgt is still draining its grace period.
	if len(pod.Status.ContainerStatuses) == 0 {
		return false
	}
	for _, containerStatus := range pod.Status.ContainerStatuses {
		if containerStatus.State.Terminated == nil {
			return false
		}
	}
	return true
}

// shouldCleanupStaleEngineFrontendCryptoDevices reports whether the engine frontend crypto
// devices of the given instance manager are known to be stale.
//
// A live upgrade deletes the pod too, but deliberately keeps the kernel initiator and its
// dm device up across the restart, so it is excluded by state before the pod is consulted.
func shouldCleanupStaleEngineFrontendCryptoDevices(im *longhorn.InstanceManager, pod *corev1.Pod, controllerID string) bool {
	if !types.IsDataEngineV2(im.Spec.DataEngine) {
		return false
	}
	if im.Status.CurrentState == longhorn.InstanceManagerStateUpgrading {
		return false
	}
	// The devices live on the instance manager's node, so only the manager running there can
	// remove them. CR ownership can be held by another node while this one is unavailable.
	if im.Spec.NodeID != controllerID {
		return false
	}
	return isInstanceManagerDataPlaneStopped(pod)
}

func (imc *InstanceManagerController) cleanupStaleEngineFrontendCryptoDevices(im *longhorn.InstanceManager) (pending bool, err error) {
	if !types.IsDataEngineV2(im.Spec.DataEngine) {
		return false, nil
	}

	log := getLoggerForInstanceManager(imc.logger, im)

	volumes, err := imc.ds.ListVolumesRO()
	if err != nil {
		return false, errors.Wrap(err, "failed to list volumes")
	}

	volumeNames := []string{}
	for _, v := range volumes {
		if types.IsDataEngineV2(v.Spec.DataEngine) && v.Spec.Encrypted {
			volumeNames = append(volumeNames, v.Name)
		}
	}
	if len(volumeNames) == 0 {
		return false, nil
	}

	// Revalidate under the node cleanup lock. Read the pod from the API server:
	// the informer cache can still miss a replacement pod another worker just created.
	pod, err := imc.getInstanceManagerPodLive(im.Name)
	if err != nil {
		return false, errors.Wrap(err, "failed to revalidate the instance manager pod before crypto cleanup")
	}
	if !shouldCleanupStaleEngineFrontendCryptoDevices(im, pod, imc.controllerID) {
		return false, nil
	}

	stopped, err := imc.isNodeV2DataPlaneStopped(im)
	if err != nil {
		return false, errors.Wrap(err, "failed to revalidate the v2 instance managers on the node")
	}
	if !stopped {
		return false, nil
	}

	// The API objects alone do not prove that the data plane is gone: a force-deleted pod is
	// removed from the API server while its containers may still be running on this node.
	// Confirm on the host that no spdk_tgt process is left before removing anything.
	running, err := isSPDKTgtRunningOnHost(lhtypes.HostProcDirectory)
	if err != nil {
		return false, errors.Wrap(err, "failed to recheck for spdk_tgt processes on the host")
	}
	if running {
		log.Info("Stale crypto device cleanup is pending until the spdk_tgt process left on the host exits")
		return true, nil
	}

	var errs []error
	for _, volumeName := range volumeNames {
		devicePending, removeErr := imc.removeStaleCryptoDevice(log, volumeName)
		if removeErr != nil {
			errs = append(errs, removeErr)
		}
		if devicePending {
			pending = true
		}
	}
	return pending, errors.Join(errs...)
}

func (imc *InstanceManagerController) shouldDeferPodRecreationForStaleCryptoCleanup(log logrus.FieldLogger, imName string, pending bool) bool {
	imc.staleCryptoCleanupPendingMutex.Lock()
	defer imc.staleCryptoCleanupPendingMutex.Unlock()

	if !pending {
		delete(imc.staleCryptoCleanupPendingSince, imName)
		return false
	}

	since, ok := imc.staleCryptoCleanupPendingSince[imName]
	if !ok {
		since = time.Now()
		imc.staleCryptoCleanupPendingSince[imName] = since
	}
	if waited := time.Since(since); waited >= staleCryptoCleanupMaxPendingDuration {
		log.Warnf("Stale crypto device cleanup has been pending for %v, recreating the instance manager pod without it", waited.Round(time.Second))
		return false
	}
	return true
}

func isSPDKTgtRunningOnHost(procDir string) (bool, error) {
	entries, err := os.ReadDir(procDir)
	if err != nil {
		return false, err
	}

	for _, entry := range entries {
		if _, err := strconv.Atoi(entry.Name()); err != nil {
			continue
		}
		cmdline, err := os.ReadFile(filepath.Join(procDir, entry.Name(), "cmdline"))
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return false, errors.Wrapf(err, "failed to read cmdline for process %v", entry.Name())
		}
		executable, _, _ := bytes.Cut(cmdline, []byte{0})
		if filepath.Base(string(executable)) == "spdk_tgt" {
			return true, nil
		}
	}
	return false, nil
}

func (imc *InstanceManagerController) isNodeV2DataPlaneStopped(im *longhorn.InstanceManager) (bool, error) {
	ims, err := imc.ds.ListInstanceManagersByNodeRO(im.Spec.NodeID, im.Spec.Type, longhorn.DataEngineTypeV2)
	if err != nil {
		return false, err
	}

	for _, other := range ims {
		if other.Name == im.Name {
			continue
		}
		if other.Status.CurrentState == longhorn.InstanceManagerStateUpgrading {
			return false, nil
		}
		pod, err := imc.getInstanceManagerPodLive(other.Name)
		if err != nil {
			return false, err
		}
		if !isInstanceManagerDataPlaneStopped(pod) {
			return false, nil
		}
	}
	return true, nil
}

func (imc *InstanceManagerController) removeStaleCryptoDevice(log logrus.FieldLogger, volumeName string) (pending bool, err error) {
	cryptoDevice := crypto.VolumeMapper(volumeName, string(longhorn.DataEngineTypeV2))
	linearDevice := filepath.Join(crypto.MapperFilePathPrefix, volumeName)

	// --noudevsync can leave /dev/mapper nodes out of sync with the kernel. Reconcile
	// both nodes before Stat/ownership checks so a missing node is not treated as "gone".
	if err := util.ReconcileDMDeviceNode(cryptoDevice); err != nil {
		return false, errors.Wrapf(err, "failed to reconcile crypto mapper node %v of volume %v", cryptoDevice, volumeName)
	}
	if err := util.ReconcileDMDeviceNode(linearDevice); err != nil {
		return false, errors.Wrapf(err, "failed to reconcile linear mapper node %v of volume %v", linearDevice, volumeName)
	}

	mapped, err := util.DMDeviceMapped(cryptoDevice)
	if err != nil {
		return false, errors.Wrapf(err, "failed to query crypto device %v of volume %v", cryptoDevice, volumeName)
	}
	if !mapped {
		return false, nil
	}

	if _, err := lhns.Stat(cryptoDevice); err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, errors.Wrapf(err, "failed to check crypto device %v of volume %v", cryptoDevice, volumeName)
	}

	linearDeviceInfo, err := lhns.Stat(linearDevice)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			log.Infof("Skipping device %v since the linear dm device %v of v2 volume %v does not exist after mapper reconcile", cryptoDevice, linearDevice, volumeName)
			return false, nil
		}
		return false, errors.Wrapf(err, "failed to check linear dm device %v of volume %v", linearDevice, volumeName)
	}
	linearDeviceNumber, ok := util.GetBlockDeviceNumber(linearDeviceInfo)
	if !ok {
		log.Infof("Skipping device %v since %v of v2 volume %v is not a block device", cryptoDevice, linearDevice, volumeName)
		return false, nil
	}

	backingDeviceNumber, isCrypt, err := util.GetDMCryptBackingDevice(filepath.Base(cryptoDevice))
	if err != nil {
		return false, errors.Wrapf(err, "failed to inspect crypto device %v of volume %v", cryptoDevice, volumeName)
	}
	if !isCrypt || backingDeviceNumber != linearDeviceNumber {
		log.Infof("Skipping device %v since it is not a crypto device on %v (%v) of v2 volume %v", cryptoDevice, linearDevice, linearDeviceNumber, volumeName)
		return false, nil
	}

	log.Warnf("Removing the stale crypto device %v of volume %v", cryptoDevice, volumeName)
	if err := util.LazyUnmount(cryptoDevice); err != nil {
		log.WithError(err).Warnf("Failed to lazy unmount crypto device %v of volume %v", cryptoDevice, volumeName)
	}
	if err := util.RemoveDMDevice(cryptoDevice); err != nil {
		return false, errors.Wrapf(err, "failed to remove crypto device %v of volume %v", cryptoDevice, volumeName)
	}

	// dmsetup remove --deferred can return success while open references keep the
	// kernel mapping alive. A leftover /dev/mapper node (--noudevsync) is not that
	// mapping: reconcile the node once device-mapper reports the device is gone.
	mapped, err = util.DMDeviceMapped(cryptoDevice)
	if err != nil {
		return false, errors.Wrapf(err, "failed to confirm removal of crypto device %v of volume %v", cryptoDevice, volumeName)
	}
	if mapped {
		log.Infof("Crypto device %v of volume %v is still mapped after deferred removal; cleanup remains pending", cryptoDevice, volumeName)
		return true, nil
	}
	if err := util.ReconcileDMDeviceNode(cryptoDevice); err != nil {
		return false, err
	}
	return false, nil
}

// v2CleanupIdentity is the node-local information required to remove stale crypto
// devices after the InstanceManager object has already been deleted.
type v2CleanupIdentity struct {
	nodeID string
	imType longhorn.InstanceManagerType
}

func (imc *InstanceManagerController) rememberV2CleanupIdentity(im *longhorn.InstanceManager) {
	if im == nil || !types.IsDataEngineV2(im.Spec.DataEngine) || im.Spec.NodeID != imc.controllerID ||
		im.Status.CurrentState == longhorn.InstanceManagerStateUpgrading {
		if im != nil {
			imc.v2CleanupIdentities.Delete(im.Name)
		}
		return
	}
	imc.v2CleanupIdentities.Store(im.Name, v2CleanupIdentity{
		nodeID: im.Spec.NodeID,
		imType: im.Spec.Type,
	})
}

func (imc *InstanceManagerController) rememberV2CleanupIdentityFromPod(pod *corev1.Pod) {
	if pod == nil {
		return
	}
	nodeID := pod.Labels[types.GetLonghornLabelKey(types.LonghornLabelNode)]
	dataEngine := longhorn.DataEngineType(pod.Labels[types.GetLonghornLabelKey(types.LonghornLabelDataEngine)])
	imType := longhorn.InstanceManagerType(pod.Labels[types.GetLonghornLabelKey(types.LonghornLabelInstanceManagerType)])
	if nodeID != imc.controllerID || !types.IsDataEngineV2(dataEngine) || imType == "" {
		return
	}
	imc.v2CleanupIdentities.Store(pod.Name, v2CleanupIdentity{
		nodeID: nodeID,
		imType: imType,
	})
}

func (imc *InstanceManagerController) recoverV2CleanupIdentity(name string) (v2CleanupIdentity, bool) {
	if val, ok := imc.v2CleanupIdentities.Load(name); ok {
		return val.(v2CleanupIdentity), true
	}

	pod, err := imc.getInstanceManagerPodLive(name)
	if err != nil || pod == nil {
		return v2CleanupIdentity{}, false
	}
	imc.rememberV2CleanupIdentityFromPod(pod)
	val, ok := imc.v2CleanupIdentities.Load(name)
	if !ok {
		return v2CleanupIdentity{}, false
	}
	return val.(v2CleanupIdentity), true
}

func (imc *InstanceManagerController) cleanupDeletedInstanceManagerByName(key, name string) error {
	id, ok := imc.recoverV2CleanupIdentity(name)
	if !ok {
		return imc.cleanupInstanceManagerPod(name)
	}
	im := &longhorn.InstanceManager{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: imc.namespace,
		},
		Spec: longhorn.InstanceManagerSpec{
			NodeID:     id.nodeID,
			Type:       id.imType,
			DataEngine: longhorn.DataEngineTypeV2,
		},
	}
	return imc.cleanupDeletedInstanceManager(key, im)
}

// cleanupDeletedInstanceManager removes the instance-manager pod and, for a v2
// manager on this node, the stale crypto devices it left behind. Cleanup stays
// pending until the data plane has stopped and deferred device-mapper removal finishes.
func (imc *InstanceManagerController) cleanupDeletedInstanceManager(key string, im *longhorn.InstanceManager) error {
	pending, err := imc.cleanupStaleCryptoDevicesForDeletedIM(im)
	if err != nil {
		// The IM CR and pod may already be gone, so nothing else will enqueue this key
		// after handleErr drops it. Keep retrying on the same interval as a pending cleanup.
		imc.queue.AddAfter(key, staleCryptoCleanupRecheckInterval)
		return err
	}
	if pending {
		imc.queue.AddAfter(key, staleCryptoCleanupRecheckInterval)
		return nil
	}
	imc.v2CleanupIdentities.Delete(im.Name)
	return nil
}

func (imc *InstanceManagerController) cleanupStaleCryptoDevicesForDeletedIM(im *longhorn.InstanceManager) (pending bool, err error) {
	cleanupDevices := types.IsDataEngineV2(im.Spec.DataEngine) &&
		im.Spec.NodeID == imc.controllerID &&
		im.Status.CurrentState != longhorn.InstanceManagerStateUpgrading

	if cleanupDevices {
		unlock := imc.lockNodeDeviceCleanup(im.Spec.NodeID)
		defer unlock()
	}
	if err := imc.cleanupInstanceManagerPod(im.Name); err != nil {
		return false, err
	}
	if !cleanupDevices {
		return false, nil
	}

	pending, err = imc.cleanupStaleEngineFrontendCryptoDevices(im)
	if err != nil || pending {
		return pending, err
	}

	// The cleanup predicate returns success without removing anything while the pod is
	// still running. Keep the deletion reconcile pending until that pod is actually gone.
	pod, err := imc.getInstanceManagerPodLive(im.Name)
	if err != nil {
		return false, err
	}
	if !isInstanceManagerDataPlaneStopped(pod) {
		return true, nil
	}
	return false, nil
}

// getInstanceManagerPodLive reads the pod from the API server. The informer cache can
// still report a just-created replacement pod as absent after the node cleanup lock is released.
func (imc *InstanceManagerController) getInstanceManagerPodLive(name string) (*corev1.Pod, error) {
	pod, err := imc.kubeClient.CoreV1().Pods(imc.namespace).Get(context.TODO(), name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, errors.Wrapf(err, "failed to get instance manager pod %v from the API server", name)
	}
	return pod, nil
}

func (imc *InstanceManagerController) lockNodeDeviceCleanup(nodeID string) func() {
	val, _ := imc.nodeCleanupMutexes.LoadOrStore(nodeID, &sync.Mutex{})
	mu := val.(*sync.Mutex)
	mu.Lock()
	return mu.Unlock
}

func (imc *InstanceManagerController) syncOrphans(im *longhorn.InstanceManager) error {
	// Instances are live inside the instance manager pod.
	// Remove the instance orphan CRs when the instance manager pod is deleted or not running.
	var isInstanceManagerPodDeletedOrNotRunning bool
	if im.Status.CurrentState != longhorn.InstanceManagerStateRunning {
		isInstanceManagerPodDeletedOrNotRunning = true
	} else {
		switch pod, err := imc.ds.GetPodRO(im.Namespace, im.Name); {
		case datastore.ErrorIsNotFound(err):
			isInstanceManagerPodDeletedOrNotRunning = true
		case err != nil:
			return errors.Wrapf(err, "failed to check instance manager %v pod state while sync orphans", im.Name)
		default:
			isInstanceManagerPodDeletedOrNotRunning = pod == nil
		}
	}

	// Once the original owner controller lost the ownership of the instance manager CR, it is no longer able to monitor the instance status.
	// This may be caused by network outage or Longhorn manager failure.
	// Remove the corresponding orphan CRs, and they will be resync after the owner instance manager gets back.
	instanceManagerOwnershipChanged := im.Spec.NodeID != imc.controllerID

	isInstanceManagerTerminating := isInstanceManagerPodDeletedOrNotRunning || instanceManagerOwnershipChanged
	return imc.deleteOrphans(im, isInstanceManagerTerminating)
}

const ITERATE_NAME_LIMIT = 5

func formatInstanceMessage(im *longhorn.InstanceManager) string {
	msg := ""
	if len(im.Status.InstanceEngines) > 0 {
		msg = fmt.Sprintf("InstanceEngines count %v", len(im.Status.InstanceEngines))
		i := 0
		// only fetch the key, format: pvc-546894e9-d41a-4e34-bfa8-a4442f8dce20-e-0
		for k := range im.Status.InstanceEngines {
			msg = msg + " " + k
			if i++; i >= ITERATE_NAME_LIMIT {
				break
			}
		}
	}

	return msg
}

func formatReplicaMessage(rep []*longhorn.Replica) string {
	limit := len(rep)
	msg := fmt.Sprintf("count %v", limit)
	if limit > ITERATE_NAME_LIMIT {
		limit = ITERATE_NAME_LIMIT
	}
	for i := 0; i < limit; i++ {
		msg = msg + " " + rep[i].Name
	}
	return msg
}

func (imc *InstanceManagerController) shouldSkipStrictLocalEviction(nodeDrainingPolicy string) (bool, error) {
	if !isStrictLocalEvictionSkipPolicy(nodeDrainingPolicy) {
		return false, nil
	}
	return imc.ds.GetSettingAsBool(types.SettingNameSkipStrictLocalVolumeEvictionOnNodeDrain)
}

// Best effort: the PDB is already deleted, so failures are logged and not retried.
func (imc *InstanceManagerController) recordStrictLocalEvictionSkipped(im *longhorn.InstanceManager) {
	if im.Spec.Type != longhorn.InstanceManagerTypeReplica && im.Spec.Type != longhorn.InstanceManagerTypeAllInOne {
		return
	}

	log := getLoggerForInstanceManager(imc.logger, im)

	nodeDrainingPolicy, err := imc.ds.GetSettingValueExisted(types.SettingNameNodeDrainPolicy)
	if err != nil {
		log.WithError(err).Warnf("Failed to get %v setting", types.SettingNameNodeDrainPolicy)
		return
	}
	skipStrictLocal, err := imc.shouldSkipStrictLocalEviction(nodeDrainingPolicy)
	if err != nil {
		log.WithError(err).Warnf("Failed to get %v setting", types.SettingNameSkipStrictLocalVolumeEvictionOnNodeDrain)
		return
	}
	if !skipStrictLocal {
		return
	}

	replicas, err := imc.ds.ListReplicasByNodeRO(im.Spec.NodeID)
	if err != nil {
		if !datastore.ErrorIsNotFound(err) {
			log.WithError(err).Warn("Failed to list replicas on node")
		}
		return
	}

	for _, replica := range replicas {
		volume, err := imc.ds.GetVolumeRO(replica.Spec.VolumeName)
		if err != nil {
			if !datastore.ErrorIsNotFound(err) {
				log.WithError(err).Warnf("Failed to get volume %v of replica %v", replica.Spec.VolumeName, replica.Name)
			}
			continue
		}
		if !isDataLocalityStrictLocal(volume) {
			continue
		}
		imc.eventRecorder.Eventf(volume, corev1.EventTypeWarning, constant.EventReasonEvictionSkipped,
			"Replica %v of strict-local volume %v was not evicted from drained node %v, removing the node will lose the volume data",
			replica.Name, volume.Name, im.Spec.NodeID)
	}
}

func (imc *InstanceManagerController) canDeleteInstanceManagerPDB(im *longhorn.InstanceManager, nodeUnschedulable bool) (bool, string, error) {
	// If there is no engine instance process inside the engine instance manager,
	// it means that all volumes are detached.
	// We can delete the PodDisruptionBudget for the engine instance manager.
	if im.Spec.Type == longhorn.InstanceManagerTypeEngine {
		if len(im.Status.InstanceEngines) == 0 {
			return true, "", nil
		}
		return false, fmt.Sprintf("some instances are still running %v", formatInstanceMessage(im)), nil
	}

	// Make sure that the instance manager is of type replica
	if im.Spec.Type != longhorn.InstanceManagerTypeReplica && im.Spec.Type != longhorn.InstanceManagerTypeAllInOne {
		return false, "", fmt.Errorf("the instance manager %v has invalid type: %v ", im.Name, im.Spec.Type)
	}

	// Must wait for all volumes detached from the current node first.
	// This also means that we must wait until the PDB of engine instance manager
	// on the current node is deleted
	allVolumeDetached, msg, err := imc.areAllVolumesDetachedFromNode(im.Spec.NodeID)
	if err != nil {
		return false, "", err
	}
	if !allVolumeDetached {
		return false, fmt.Sprintf("some volumes are still attached %v", msg), nil
	}

	nodeDrainingPolicy, err := imc.ds.GetSettingValueExisted(types.SettingNameNodeDrainPolicy)
	if err != nil {
		return false, "", err
	}
	if nodeDrainingPolicy == string(types.NodeDrainPolicyAlwaysAllow) {
		return true, "", nil
	}

	replicasOnCurrentNode, err := imc.ds.ListReplicasByNodeRO(im.Spec.NodeID)
	if err != nil {
		if datastore.ErrorIsNotFound(err) {
			return true, "", nil
		}
		return false, "", err
	}

	// Only on a cordoned node: on a schedulable one the PDB is what stops Cluster Autoscaler
	// from removing the node that holds the only copy.
	if nodeUnschedulable {
		skipStrictLocal, err := imc.shouldSkipStrictLocalEviction(nodeDrainingPolicy)
		if err != nil {
			return false, "", err
		}
		if skipStrictLocal {
			replicasOnCurrentNode, err = removeStoppedStrictLocalReplicas(imc.ds, replicasOnCurrentNode)
			if err != nil {
				return false, "", err
			}
		}
	}

	if nodeDrainingPolicy == string(types.NodeDrainPolicyBlockForEviction) && len(replicasOnCurrentNode) > 0 {
		// We must wait for ALL replicas to be evicted before removing the PDB.
		return false, fmt.Sprintf("some replicas block eviction %v", formatReplicaMessage(replicasOnCurrentNode)), nil
	}

	targetReplicas := []*longhorn.Replica{}
	if nodeDrainingPolicy == string(types.NodeDrainPolicyAllowIfReplicaIsStopped) {
		for _, replica := range replicasOnCurrentNode {
			if !isReplicaStopped(replica) {
				targetReplicas = append(targetReplicas, replica)
			}
		}
	} else {
		targetReplicas = replicasOnCurrentNode
	}

	// For each replica in the target replica list, find out whether there is a PDB protected healthy replica of the
	// same volume on another schedulable node.
	for _, replica := range targetReplicas {
		hasPDBOnAnotherNode := false
		isUnusedReplicaOnCurrentNode := false

		pdbProtectedHealthyReplicas, err := imc.ds.ListVolumePDBProtectedHealthyReplicasRO(replica.Spec.VolumeName)
		if err != nil {
			return false, "", err
		}
		for _, pdbProtectedHealthyReplica := range pdbProtectedHealthyReplicas {
			if pdbProtectedHealthyReplica.Spec.NodeID != im.Spec.NodeID {
				hasPDBOnAnotherNode = true
				break
			}
		}

		// If a replica has never been started, there is no data stored in this replica, and retaining it makes no sense
		// for HA. Hence Longhorn doesn't need to block the PDB removal for the replica. This case typically happens on
		// a newly created volume that hasn't been attached to any node.
		// https://github.com/longhorn/longhorn/issues/2673
		isUnusedReplicaOnCurrentNode = replica.Spec.HealthyAt == "" &&
			replica.Spec.FailedAt == "" &&
			replica.Spec.NodeID == im.Spec.NodeID

		if !hasPDBOnAnotherNode && !isUnusedReplicaOnCurrentNode {
			return false, fmt.Sprintf("replica %v has no pdb on another node", replica.Name), nil
		}
	}

	return true, "", nil
}

func (imc *InstanceManagerController) areAllVolumesDetachedFromNode(nodeName string) (bool, string, error) {
	detached, msg, err := imc.areAllInstanceRemovedFromNodeByType(nodeName, longhorn.InstanceManagerTypeEngine)
	if err != nil {
		return false, msg, err
	}
	if !detached {
		return false, msg, nil
	}

	detached, msg, err = imc.areAllInstanceRemovedFromNodeByType(nodeName, longhorn.InstanceManagerTypeAllInOne)
	if err != nil {
		return false, msg, err
	}
	return detached, msg, nil
}

func (imc *InstanceManagerController) areAllInstanceRemovedFromNodeByType(nodeName string, imType longhorn.InstanceManagerType) (bool, string, error) {
	ims, err := imc.ds.ListInstanceManagersByNodeRO(nodeName, imType, "")
	if err != nil {
		if datastore.ErrorIsNotFound(err) {
			return true, "", nil
		}
		return false, "", err
	}

	for _, im := range ims {
		if len(im.Status.InstanceEngines) > 0 || len(im.Status.InstanceEngineFrontends) > 0 {
			return false, formatInstanceMessage(im), nil
		}
	}

	return true, "", nil
}

func (imc *InstanceManagerController) createInstanceManagerPDB(im *longhorn.InstanceManager) error {
	instanceManagerPDB := imc.generateInstanceManagerPDBManifest(im)
	imc.logger.Infof("Creating %v PDB", instanceManagerPDB.Name)
	if _, err := imc.ds.CreatePDB(instanceManagerPDB); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return nil
		}
		return err
	}
	return nil
}

func (imc *InstanceManagerController) generateInstanceManagerPDBManifest(im *longhorn.InstanceManager) *policyv1.PodDisruptionBudget {
	return &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{
			Name:      types.GetPDBName(im),
			Namespace: imc.namespace,
		},
		Spec: policyv1.PodDisruptionBudgetSpec{
			Selector: &metav1.LabelSelector{
				MatchLabels: types.GetInstanceManagerLabels(im.Spec.NodeID, im.Spec.Image, im.Spec.Type, im.Spec.DataEngine),
			},
			MinAvailable: &intstr.IntOrString{IntVal: 1},
		},
	}
}

func (imc *InstanceManagerController) enqueueInstanceManager(obj interface{}) {
	im, ok := obj.(*longhorn.InstanceManager)
	if !ok {
		deletedState, ok := obj.(cache.DeletedFinalStateUnknown)
		if !ok {
			utilruntime.HandleError(fmt.Errorf("received unexpected obj: %#v", obj))
			return
		}
		im, ok = deletedState.Obj.(*longhorn.InstanceManager)
		if !ok {
			utilruntime.HandleError(fmt.Errorf("DeletedFinalStateUnknown contained invalid object: %#v", deletedState.Obj))
			return
		}
	}

	// Capture identity before the CR disappears so deleted-resource cleanup can still run.
	imc.rememberV2CleanupIdentity(im)

	key, err := controller.KeyFunc(im)
	if err != nil {
		utilruntime.HandleError(fmt.Errorf("failed to get key for object %#v: %v", im, err))
		return
	}
	imc.queue.Add(key)
}

func (imc *InstanceManagerController) enqueueInstanceManagerPod(obj interface{}) {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		deletedState, ok := obj.(cache.DeletedFinalStateUnknown)
		if !ok {
			utilruntime.HandleError(fmt.Errorf("received unexpected obj: %#v", obj))
			return
		}

		// use the last known state, to enqueue, dependent objects
		pod, ok = deletedState.Obj.(*corev1.Pod)
		if !ok {
			utilruntime.HandleError(fmt.Errorf("DeletedFinalStateUnknown contained invalid object: %#v", deletedState.Obj))
			return
		}
	}

	im, err := imc.ds.GetInstanceManagerRO(pod.Name)
	if err != nil {
		if apierrors.IsNotFound(err) {
			// The CR is already gone. Recover identity from the pod and still enqueue cleanup.
			imc.rememberV2CleanupIdentityFromPod(pod)
			key, keyErr := controller.KeyFunc(pod)
			if keyErr != nil {
				utilruntime.HandleError(fmt.Errorf("failed to get key for instance manager pod %#v: %v", pod, keyErr))
				return
			}
			imc.queue.Add(key)
			return
		}
		utilruntime.HandleError(fmt.Errorf("failed to get instance manager: %v", err))
		return
	}
	imc.enqueueInstanceManager(im)
}

func (imc *InstanceManagerController) enqueueKubernetesNode(obj interface{}) {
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

	imc.enqueueInstanceManagersForNode(kubernetesNode.Name)
}

func (imc *InstanceManagerController) enqueueLonghornNode(obj any) {
	node, ok := obj.(*longhorn.Node)
	if !ok {
		return
	}
	imc.enqueueInstanceManagersForNode(node.Name)
}

func (imc *InstanceManagerController) enqueueInstanceManagerOrphan(obj interface{}) {
	orphan, ok := obj.(*longhorn.Orphan)
	if !ok {
		return
	}

	imc.enqueueInstanceManagersForNode(orphan.Spec.NodeID)
}

func (imc *InstanceManagerController) enqueueInstanceManagersForNode(nodeName string) {
	node, err := imc.ds.GetNodeRO(nodeName)
	if err != nil {
		if apierrors.IsNotFound(err) {
			// there is no Longhorn node created for the Kubernetes
			// node (e.g. controller/etcd node). Skip it
			return
		}
		utilruntime.HandleError(fmt.Errorf("failed to get node %v: %v ", nodeName, err))
		return
	}

	for _, imType := range []longhorn.InstanceManagerType{longhorn.InstanceManagerTypeEngine, longhorn.InstanceManagerTypeReplica, longhorn.InstanceManagerTypeAllInOne} {
		ims, err := imc.ds.ListInstanceManagersByNodeRO(node.Name, imType, "")
		if err != nil {
			if apierrors.IsNotFound(err) {
				return
			}
			utilruntime.HandleError(fmt.Errorf("failed to get instance manager: %v", err))
			return
		}

		for _, im := range ims {
			imc.enqueueInstanceManager(im)
		}
	}
}

func (imc *InstanceManagerController) enqueueSettingChange(obj interface{}) {
	imc.enqueueInstanceManagersForNode(imc.controllerID)
}

func (imc *InstanceManagerController) cleanupInstanceManagerPod(imName string) error {
	imc.stopMonitoring(imName)
	imc.stopBackingImageMonitoring(imName)

	pod, err := imc.ds.GetPodRO(imc.namespace, imName)
	if err != nil {
		return err
	}
	if pod != nil && pod.DeletionTimestamp == nil {
		imc.logger.Infof("Deleting instance manager pod %v for instance manager %v", pod.Name, imName)
		if err := imc.ds.DeletePod(pod.Name); err != nil {
			return err
		}
	}

	return nil
}

func (imc *InstanceManagerController) createInstanceManagerPod(im *longhorn.InstanceManager) error {
	log := getLoggerForInstanceManager(imc.logger, im)

	tolerations, err := imc.ds.GetSettingTaintToleration()
	if err != nil {
		return errors.Wrap(err, "failed to get taint toleration setting before creating instance manager pod")
	}

	nodeSelector, err := imc.ds.GetSettingSystemManagedComponentsNodeSelector()
	if err != nil {
		return errors.Wrap(err, "failed to get node selector setting before creating instance manager pod")
	}

	registrySecretSetting, err := imc.ds.GetSettingWithAutoFillingRO(types.SettingNameRegistrySecret)
	if err != nil {
		return errors.Wrap(err, "failed to get registry secret setting before creating instance manager pod")
	}

	registrySecret := registrySecretSetting.Value

	var podSpec *corev1.Pod
	podSpec, err = imc.createInstanceManagerPodSpec(im, tolerations, registrySecret, nodeSelector, im.Spec.DataEngine)
	if err != nil {
		return err
	}

	log.Info("Creating instance manager pod")
	if _, err := imc.ds.CreatePod(podSpec); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return nil
		}
		return err
	}

	return nil
}

func (imc *InstanceManagerController) createGenericManagerPodSpec(im *longhorn.InstanceManager, tolerations []corev1.Toleration, registrySecret string, nodeSelector map[string]string, dataEngine longhorn.DataEngineType) (*corev1.Pod, error) {
	tolerationsByte, err := json.Marshal(tolerations)
	if err != nil {
		return nil, err
	}

	priorityClass, err := imc.ds.GetSettingWithAutoFillingRO(types.SettingNamePriorityClass)
	if err != nil {
		return nil, err
	}

	imagePullPolicy, err := imc.ds.GetSettingImagePullPolicy()
	if err != nil {
		return nil, err
	}

	podSpec := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            im.Name,
			Namespace:       imc.namespace,
			OwnerReferences: datastore.GetOwnerReferencesForInstanceManager(im),
			Annotations:     map[string]string{types.GetLonghornLabelKey(types.LastAppliedTolerationAnnotationKeySuffix): string(tolerationsByte)},
			Labels:          types.GetInstanceManagerLabels(imc.controllerID, im.Spec.Image, longhorn.InstanceManagerTypeAllInOne, dataEngine),
		},
		Spec: corev1.PodSpec{
			ServiceAccountName: imc.serviceAccount,
			Tolerations:        util.GetDistinctTolerations(tolerations),
			NodeSelector:       nodeSelector,
			PriorityClassName:  priorityClass.Value,
			Containers: []corev1.Container{
				{
					Name:            "instance-manager",
					Image:           im.Spec.Image,
					ImagePullPolicy: imagePullPolicy,
					SecurityContext: &corev1.SecurityContext{
						Privileged: ptr.To(true),
					},
				},
			},
			NodeName:      im.Spec.NodeID,
			RestartPolicy: corev1.RestartPolicyNever,
		},
	}

	err = imc.setPodExtraAnnotations(podSpec)
	if err != nil {
		return nil, err
	}

	if registrySecret != "" {
		podSpec.Spec.ImagePullSecrets = []corev1.LocalObjectReference{
			{
				Name: registrySecret,
			},
		}
	}

	// Apply resource requirements to newly created Instance Manager Pods.
	cpuResourceReq, err := GetInstanceManagerCPURequirement(imc.ds, im.Name)
	if err != nil {
		return nil, err
	}
	// Do nothing for the CPU requests if the value is 0.
	if cpuResourceReq != nil {
		podSpec.Spec.Containers[0].Resources = *cpuResourceReq
	}

	return podSpec, nil
}

func (imc *InstanceManagerController) setPodExtraAnnotations(podSpec *corev1.Pod) error {
	storageNetwork, err := imc.ds.GetSettingWithAutoFillingRO(types.SettingNameStorageNetwork)
	if err != nil {
		return err
	}

	nadAnnot := string(types.CNIAnnotationNetworks)
	if storageNetwork.Value != types.CniNetworkNone {
		podSpec.Annotations[nadAnnot] = types.CreateCniAnnotationFromSetting(storageNetwork, types.StorageNetworkInterface)
	}

	// Get default backup target
	backupTarget, err := imc.ds.GetBackupTargetRO(types.DefaultBackupTargetName)
	if err != nil {
		if !apierrors.IsNotFound(err) {
			return err
		}
		imc.logger.WithError(err).Warnf("Failed to find the %s backup target", types.DefaultBackupTargetName)
		return nil
	}

	awsIAMRoleArn, err := getAwsIAMRoleArnFromSecret(imc.ds, imc.namespace, backupTarget.Spec.CredentialSecret)
	if err != nil {
		return err
	}
	if awsIAMRoleArn != "" {
		imc.logger.Infof("Setting AWS IAM Role ARN annotation for instance manager pod %s: %s", podSpec.Name, awsIAMRoleArn)
		podSpec.Annotations[types.AWSIAMRoleAnnotation] = awsIAMRoleArn
	}

	return nil
}

// getLivenessProbeCommand returns the command string for the liveness probe of the instance manager pod.
//
// podProbeTimeout is used to set the timeout for the probe command (nc) and it should be between TimeoutSeconds and PeriodSeconds to avoid false alarms and accumulate pending nc processes.
func getLivenessProbeCommand(dataEngine longhorn.DataEngineType, podProbeTimeout int64) string {
	var livenessProbes = []string{livenessProbeScript}

	livenessProbes = append(livenessProbes, "--timeout", fmt.Sprintf("%d", podProbeTimeout))
	if types.IsDataEngineV2(dataEngine) {
		livenessProbes = append(livenessProbes, "--data-engine", "v2")
	}

	return strings.Join(livenessProbes, " ")
}

func (imc *InstanceManagerController) getLogPath() (string, error) {
	logPath, err := imc.ds.GetSettingValueExisted(types.SettingNameLogPath)
	if err != nil {
		return "", err
	}

	if logPath == "" || logPath == string(filepath.Separator) {
		logPath = types.DefaultLogDirectoryOnHost
	} else {
		logPath = filepath.Clean(logPath)
	}

	parent := filepath.Dir(logPath)
	if parent == "." || parent == string(filepath.Separator) {
		imc.logger.Warnf("Log path %q is not a valid directory, using default log directory", logPath)
		logPath = types.DefaultLogDirectoryOnHost
	}

	if st, err := lhns.Stat(parent); err != nil {
		imc.logger.WithError(err).Warnf("Failed to stat parent of log path %q, using default log directory", logPath)
		logPath = types.DefaultLogDirectoryOnHost
	} else {
		if !st.IsDir() {
			imc.logger.Warnf("Parent of log path %q is not a directory, using default log directory", logPath)
			logPath = types.DefaultLogDirectoryOnHost
		}
		imc.logger.Infof("Using log path %q", logPath)
	}

	return logPath, nil
}

func (imc *InstanceManagerController) createInstanceManagerPodSpec(im *longhorn.InstanceManager, tolerations []corev1.Toleration, registrySecret string, nodeSelector map[string]string, dataEngine longhorn.DataEngineType) (*corev1.Pod, error) {
	var err error

	logPath, err := imc.getLogPath()
	if err != nil {
		return nil, errors.Wrap(err, "failed to get log path for instance manager pod")
	}

	podSpec, err := imc.createGenericManagerPodSpec(im, tolerations, registrySecret, nodeSelector, dataEngine)
	if err != nil {
		return nil, err
	}

	if types.IsDataEngineV2(dataEngine) {
		// spdk_tgt doesn't support log level option, so we don't need to pass the log level to the instance manager.
		// The log level will be applied in the reconciliation of instance manager controller.
		logFlagsSetting, err := imc.ds.GetSettingValueExistedByDataEngine(types.SettingNameDataEngineLogFlags, dataEngine)
		if err != nil {
			return nil, err
		}

		logFlags := "all"
		if logFlagsSetting != "" {
			logFlags = strings.ToLower(logFlagsSetting)
		}

		spdkCoreNumber, err := imc.ds.GetSettingAsIntByDataEngine(types.SettingNameDataEngineNumberOfCPUCores, im.Spec.DataEngine)
		if err != nil {
			return nil, err
		}
		dynamicCPUPinningEnabled := spdkCoreNumber != 0

		// CPU mask is required for SPDK.
		cpuMask := ""
		if !dynamicCPUPinningEnabled {
			cpuMask = im.Spec.DataEngineSpec.V2.CPUMask
			if cpuMask == "" {
				value, err := imc.ds.GetSettingValueExistedByDataEngine(types.SettingNameDataEngineCPUMask, dataEngine)
				if err != nil {
					return nil, err
				}

				cpuMask = value
				if cpuMask == "" {
					return nil, fmt.Errorf("failed to get CPU mask setting for data engine %v", dataEngine)
				}
			}
		}
		// When CPU-manager-based pinning is enabled, SPDK CPUs are determined at runtime inside the IM pod (cpuMask may be empty here).
		im.Status.DataEngineStatus.V2.CPUMask = cpuMask
		im.Status.DataEngineStatus.V2.CPUCoreNumber = spdkCoreNumber

		// Hugepage or legacy memory preallocation is required for SPDK.
		hugepageEnabled, err := imc.ds.GetSettingAsBoolByDataEngine(types.SettingNameDataEngineHugepageEnabled, im.Spec.DataEngine)
		if err != nil {
			return nil, err
		}

		memory := int64(0)
		memory, err = imc.ds.GetSettingAsIntByDataEngine(types.SettingNameDataEngineMemorySize, im.Spec.DataEngine)
		if err != nil {
			return nil, err
		}

		// Use the same memory size for hugepage limit if hugepage is enabled.
		// Otherwise, use legacy memory preallocation and don't set the hugepage limit.
		hugepage := int64(0)
		if hugepageEnabled {
			hugepage = memory
		}

		// iobuf large pool size (large_pool_count) for the SPDK target. A value not
		// greater than SPDK's built-in default (types.BuiltinIobufLargePoolSize) is
		// a no-op, so the flag is omitted and behavior is unchanged. A larger value is
		// consumed by the instance-manager launch wrapper, which generates an SPDK
		// startup JSON config (the iobuf pool can only be sized during spdk_tgt startup).
		iobufLargePoolSize, err := imc.ds.GetSettingAsIntByDataEngine(types.SettingNameDataEngineIobufLargePoolSize, dataEngine)
		if err != nil {
			return nil, errors.Wrapf(err, "failed to get %v setting", types.SettingNameDataEngineIobufLargePoolSize)
		}

		// iobuf small pool size (small_pool_count), handled the same way as the large pool above.
		iobufSmallPoolSize, err := imc.ds.GetSettingAsIntByDataEngine(types.SettingNameDataEngineIobufSmallPoolSize, dataEngine)
		if err != nil {
			return nil, errors.Wrapf(err, "failed to get %v setting", types.SettingNameDataEngineIobufSmallPoolSize)
		}

		dedicatedMainCoreEnabled, err := imc.ds.GetSettingAsBoolByDataEngine(types.SettingNameDataEngineDedicatedMainCoreEnabled, dataEngine)
		if err != nil {
			return nil, errors.Wrapf(err, "failed to get %v setting", types.SettingNameDataEngineDedicatedMainCoreEnabled)
		}

		args := []string{
			"start-spdk-tgt",
			"--spdk-log", logFlags,
			"--spdk-cpumask", cpuMask,
			"--spdk-core-number", fmt.Sprintf("%d", spdkCoreNumber),
			"--spdk-memory-size", fmt.Sprintf("%d", memory),
		}
		// Must precede "daemon" so the launch wrapper consumes it as an SPDK option.
		if iobufLargePoolSize > types.BuiltinIobufLargePoolSize {
			args = append(args, "--spdk-iobuf-large-pool-size", fmt.Sprintf("%d", iobufLargePoolSize))
		}
		if iobufSmallPoolSize > types.BuiltinIobufSmallPoolSize {
			args = append(args, "--spdk-iobuf-small-pool-size", fmt.Sprintf("%d", iobufSmallPoolSize))
		}
		if !dedicatedMainCoreEnabled {
			args = append(args, "--spdk-no-dedicated-main-core")
		}
		args = append(args,
			"--longhorn-control-path", types.DefaultControlPath,
			"--enable-spdk", "--debug",
			"daemon",
			"--spdk-enabled",
			"--listen", fmt.Sprintf("0.0.0.0:%d", engineapi.InstanceManagerProcessManagerServiceDefaultPort))

		interruptMode, err := imc.ds.GetSettingValueExistedByDataEngine(types.SettingNameDataEngineInterruptModeEnabled, dataEngine)
		if err != nil {
			return nil, err
		}

		im.Status.DataEngineStatus.V2.InterruptModeEnabled = interruptMode

		if im.Status.DataEngineStatus.V2.InterruptModeEnabled == "true" {
			args = append(args, "--spdk-interrupt-mode")
		}

		cpuIsolationEnabled, err := imc.resolveCPUIsolationEnabled(im)
		if err != nil {
			return nil, err
		}
		if cpuIsolationEnabled {
			// RPS steering shares the CPU-isolation toggle: the start-spdk-tgt script
			// steers host IRQ, workqueue, and RX softirq (RPS) away from the SPDK
			// reactor cores together.
			args = append(args, "--enable-irq-affinity", "--enable-workqueue-affinity", "--enable-rps")
		}

		if !hugepageEnabled {
			args = append(args, "--spdk-no-hugepage")
		}

		imc.logger.Infof("Creating instance manager pod %v with args %+v", podSpec.Name, args)

		podSpec.Spec.Containers[0].Args = args

		if podSpec.Spec.Containers[0].Resources.Requests == nil {
			podSpec.Spec.Containers[0].Resources.Requests = corev1.ResourceList{}
		}
		podSpec.Spec.Containers[0].Resources.Requests[corev1.ResourceMemory] = resource.MustParse("128Mi")

		if podSpec.Spec.Containers[0].Resources.Limits == nil {
			podSpec.Spec.Containers[0].Resources.Limits = corev1.ResourceList{}
		}

		podSpec.Spec.Containers[0].Resources.Limits[corev1.ResourceName("hugepages-2Mi")] = resource.MustParse(fmt.Sprintf("%vMi", hugepage))
		if dynamicCPUPinningEnabled {
			cpuQty, ok := podSpec.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU]
			if !ok {
				cpuQty = resource.MustParse(fmt.Sprintf("%d", spdkCoreNumber))
				podSpec.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU] = cpuQty
			}
			podSpec.Spec.Containers[0].Resources.Limits[corev1.ResourceCPU] = cpuQty
			podSpec.Spec.Containers[0].Resources.Limits[corev1.ResourceMemory] = resource.MustParse("128Mi")
		}

		podSpec.Spec.Containers[0].Lifecycle = &corev1.Lifecycle{
			PreStop: &corev1.LifecycleHandler{
				Exec: &corev1.ExecAction{
					Command: []string{"/bin/sh", "-c", fmt.Sprintf("instance-manager-v2-prestop >> /log/prestop-%v.log 2>&1", im.Spec.DataEngine)},
				},
			},
		}
	} else {
		podSpec.Spec.Containers[0].Args = []string{
			"instance-manager", "--debug", "daemon", "--listen", fmt.Sprintf(":%d", engineapi.InstanceManagerProcessManagerServiceDefaultPort),
		}
		if types.IsDataEngineLocal(dataEngine) {
			podSpec.Spec.Containers[0].Args = append(podSpec.Spec.Containers[0].Args, "--local-data-engine-enabled")
		}
	}

	podProbeTimeout, err := imc.ds.GetSettingAsInt(types.SettingNameInstanceManagerPodLivenessProbeTimeout)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to get %v setting", types.SettingNameInstanceManagerPodLivenessProbeTimeout)
	}

	podSpec.Spec.Containers[0].LivenessProbe = &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{
			Exec: &corev1.ExecAction{
				Command: []string{
					"/bin/sh",
					"-c",
					// timeout is used for the nc command to check the port availability
					// and it should be between TimeoutSeconds and PeriodSeconds to avoid false alarms and accumulate pending nc processes.
					getLivenessProbeCommand(dataEngine, podProbeTimeout+1),
				},
			},
		},
		InitialDelaySeconds: datastore.IMPodProbeInitialDelay,
		TimeoutSeconds:      int32(podProbeTimeout),
		PeriodSeconds:       int32(podProbeTimeout + 1),
		FailureThreshold:    datastore.IMPodLivenessProbeFailureThreshold,
	}

	// Set environment variables
	podEnv := []corev1.EnvVar{
		{
			Name:  "TLS_DIR",
			Value: imtypes.TLSDirectoryInContainer,
		},
		{
			Name: types.EnvPodIP,
			ValueFrom: &corev1.EnvVarSource{
				FieldRef: &corev1.ObjectFieldSelector{
					FieldPath: "status.podIP",
				},
			},
		},
		{
			Name:  types.EnvDataEngine,
			Value: string(dataEngine),
		},
	}
	if tz := os.Getenv(types.EnvTZ); tz != "" {
		podEnv = append(podEnv, corev1.EnvVar{
			Name:  types.EnvTZ,
			Value: tz,
		})
	}
	podSpec.Spec.Containers[0].Env = podEnv

	// Set volume mounts
	podSpec.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{
		{
			MountPath:        "/host",
			Name:             "host",
			MountPropagation: &mountPropagationHostToContainer,
		},
		{
			MountPath:        types.EngineBinaryDirectoryInContainer,
			Name:             "engine-binaries",
			MountPropagation: &mountPropagationHostToContainer,
		},
		{
			MountPath:        types.MetadataDirectoryInContainer,
			Name:             "metadata",
			MountPropagation: &mountPropagationHostToContainer,
		},
		{
			MountPath: types.UnixDomainSocketDirectoryInContainer,
			Name:      "unix-domain-socket",
		},
		{
			MountPath: imtypes.TLSDirectoryInContainer,
			Name:      "longhorn-grpc-tls",
		},
		{
			Name:             "log",
			MountPath:        "/log",
			MountPropagation: &mountPropagationHostToContainer,
		},
	}
	podSpec.Spec.Volumes = []corev1.Volume{
		{
			Name: "host",
			VolumeSource: corev1.VolumeSource{
				HostPath: &corev1.HostPathVolumeSource{
					Path: "/",
				},
			},
		},
		{
			Name: "engine-binaries",
			VolumeSource: corev1.VolumeSource{
				HostPath: &corev1.HostPathVolumeSource{
					Path: types.EngineBinaryDirectoryOnHost,
				},
			},
		},
		{
			Name: "metadata",
			VolumeSource: corev1.VolumeSource{
				HostPath: &corev1.HostPathVolumeSource{
					Path: types.MetadataDirectoryOnHost,
					Type: &[]corev1.HostPathType{corev1.HostPathDirectoryOrCreate}[0],
				},
			},
		},
		{
			Name: "unix-domain-socket",
			VolumeSource: corev1.VolumeSource{
				HostPath: &corev1.HostPathVolumeSource{
					Path: types.UnixDomainSocketDirectoryOnHost,
				},
			},
		},
		{
			Name: "longhorn-grpc-tls",
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{
					SecretName: types.TLSSecretName,
					Optional:   ptr.To(true),
				},
			},
		},
		{
			Name: "log",
			VolumeSource: corev1.VolumeSource{
				HostPath: &corev1.HostPathVolumeSource{
					Path: logPath,
					Type: &[]corev1.HostPathType{corev1.HostPathDirectoryOrCreate}[0],
				},
			},
		},
	}

	// Local LVM commands share persistent device discovery across IM upgrades.
	if types.IsDataEngineLocal(dataEngine) {
		podSpec.Spec.Containers[0].VolumeMounts = append(podSpec.Spec.Containers[0].VolumeMounts,
			corev1.VolumeMount{
				Name:      "lvm-devices",
				MountPath: types.LVMDevicesDirectoryInContainer,
			},
		)
		podSpec.Spec.Volumes = append(podSpec.Spec.Volumes,
			corev1.Volume{
				Name: "lvm-devices",
				VolumeSource: corev1.VolumeSource{
					HostPath: &corev1.HostPathVolumeSource{
						Path: types.LVMDevicesDirectoryOnHost,
						Type: ptr.To(corev1.HostPathDirectoryOrCreate),
					},
				},
			},
		)
	}

	if types.IsDataEngineV2(dataEngine) {
		podSpec.Spec.Containers[0].VolumeMounts = append(podSpec.Spec.Containers[0].VolumeMounts, corev1.VolumeMount{
			MountPath: "/hugepages",
			Name:      "hugepage",
		})

		podSpec.Spec.Volumes = append(podSpec.Spec.Volumes, corev1.Volume{
			Name: "hugepage",
			VolumeSource: corev1.VolumeSource{
				EmptyDir: &corev1.EmptyDirVolumeSource{
					Medium: corev1.StorageMediumHugePages,
				},
			},
		})
	}
	types.AddGoCoverDirToPod(podSpec)

	return podSpec, nil
}

// deleteOrphans examines existing instance orphan CRs, and initiates CR deletion if needed.
//
// Orphan CRs will be deleted under any of the following conditions:
//   - The instance manager is terminating or has terminated, which results in the removal of its managed instances.
//   - An instance is missing from the instance manager.
//   - An instance has been rescheduled to the instance manager and is no longer considered orphaned.
//   - Automatic deletion of orphan resources is enabled.
func (imc *InstanceManagerController) deleteOrphans(im *longhorn.InstanceManager, isInstanceManagerTerminating bool) error {
	autoDeletionTypes, err := imc.ds.GetSettingOrphanResourceAutoDeletion()
	if err != nil {
		return errors.Wrapf(err, "failed to get setting %v", types.SettingNameOrphanResourceAutoDeletion)
	}
	autoDeleteEnabled, ok := autoDeletionTypes[types.OrphanResourceTypeInstance]
	if !ok {
		autoDeleteEnabled = false
	}

	autoDeleteGracePeriod, err := imc.ds.GetSettingAsInt(types.SettingNameOrphanResourceAutoDeletionGracePeriod)
	if err != nil {
		return errors.Wrapf(err, "failed to get %v setting", types.SettingNameOrphanResourceAutoDeletionGracePeriod)
	}

	orphanList, err := imc.ds.ListInstanceOrphansByInstanceManagerRO(im.Name)
	if err != nil {
		return err
	}
	errs := multierr.NewMultiError()
	for _, orphan := range orphanList {
		if !orphan.DeletionTimestamp.IsZero() {
			continue
		}

		instanceManager := orphan.Spec.Parameters[longhorn.OrphanInstanceManager]
		instanceName := orphan.Spec.Parameters[longhorn.OrphanInstanceName]
		var instanceExist = false
		var instanceCRScheduledBack = false
		switch orphan.Spec.Type {
		case longhorn.OrphanTypeEngineInstance:
			_, instanceExist = im.Status.InstanceEngines[instanceName]
			instanceCRScheduledBack, err = imc.isEngineOnInstanceManager(instanceManager, instanceName)
		case longhorn.OrphanTypeReplicaInstance:
			_, instanceExist = im.Status.InstanceReplicas[instanceName]
			instanceCRScheduledBack, err = imc.isReplicaOnInstanceManager(instanceManager, instanceName)
		case longhorn.OrphanTypeShardInstance:
			_, instanceExist = im.Status.InstanceShards[instanceName]
			instanceCRScheduledBack, err = imc.isShardOnInstanceManager(instanceManager, instanceName)
		case longhorn.OrphanTypeShardGroupInstance:
			_, instanceExist = im.Status.InstanceShardGroups[instanceName]
			instanceCRScheduledBack, err = imc.isShardGroupCRPresent(instanceName)
		}
		if err != nil {
			errs.Append("errors", errors.Wrapf(err, "failed to check if instance %v is scheduled on instance manager %v", instanceName, instanceManager))
			continue
		}

		if imc.canDeleteOrphan(orphan, isInstanceManagerTerminating, autoDeleteEnabled, instanceExist, instanceCRScheduledBack, autoDeleteGracePeriod) {
			if err := imc.deleteOrphan(orphan); err != nil {
				if datastore.ErrorIsNotFound(err) {
					continue
				}
				errs.Append("errors", errors.Wrapf(err, "failed to delete orphan %v", orphan.Name))
			}
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("failed to delete orphans: %v", errs.ErrorByReason("errors"))
	}
	return nil
}

func (imc *InstanceManagerController) deleteOrphan(orphan *longhorn.Orphan) error {
	imc.logger.Infof("Deleting Orphan %v", orphan.Name)
	if err := imc.ds.DeleteOrphan(orphan.Name); err != nil {
		if datastore.ErrorIsNotFound(err) {
			return nil
		}
		return errors.Wrapf(err, "failed to delete orphan %q", orphan.Name)
	}
	return nil
}

func (imc *InstanceManagerController) canDeleteOrphan(orphan *longhorn.Orphan, imTerminating, autoDeleteEnabled, instanceExist, instanceCRScheduledBack bool, autoDeleteGracePeriod int64) bool {
	autoDeleteAllowed := false
	if autoDeleteEnabled {
		elapsedTime := time.Since(orphan.CreationTimestamp.Time).Seconds()
		if elapsedTime > float64(autoDeleteGracePeriod) {
			autoDeleteAllowed = true
		}
	}

	canDelete := imTerminating || autoDeleteAllowed || !instanceExist || instanceCRScheduledBack
	if !canDelete {
		imc.logger.Debugf("Orphan %v is not ready to be deleted, imTerminating: %v, autoDeleteAllowed: %v, instanceExist: %v, instanceCRScheduledBack: %v", orphan.Name, imTerminating, autoDeleteAllowed, instanceExist, instanceCRScheduledBack)
	}

	return canDelete
}

// isEngineOnInstanceManager returns true only when it is very certain that an engine is scheduled in a given instance manager
func (imc *InstanceManagerController) isEngineOnInstanceManager(instanceManager string, instance string) (bool, error) {
	existEngine, err := imc.ds.GetEngineRO(instance)
	if err != nil {
		if apierrors.IsNotFound(err) {
			// Engine CR not found - instance is orphaned
			return false, nil
		}
		return false, errors.Wrapf(err, "failed to check if engine instance %q is scheduled on instance manager %q", instance, instanceManager)
	}
	if isEngineInTransitionState(existEngine) {
		imc.logger.WithFields(logrus.Fields{
			"isDeleted":    !existEngine.DeletionTimestamp.IsZero(),
			"currentState": existEngine.Status.CurrentState,
			"desiredState": existEngine.Spec.DesireState,
			"currentNode":  existEngine.Status.OwnerID,
			"desiredNode":  existEngine.Spec.NodeID,
		}).Debugf("Skipping check if engine %q is scheduled on instance manager %q; instance is in state transition", existEngine.Name, instanceManager)
		return false, nil
	}
	return imc.isInstanceOnInstanceManager(instanceManager, &existEngine.Status.InstanceStatus), nil
}

// isReplicaOnInstanceManager returns true only when it is very certain that a replica is scheduled in a given instance manager
func (imc *InstanceManagerController) isReplicaOnInstanceManager(instanceManager string, instance string) (bool, error) {
	existReplica, err := imc.ds.GetReplicaRO(instance)
	if err != nil {
		if apierrors.IsNotFound(err) {
			// Replica CR not found - instance is orphaned
			return false, nil
		}
		return false, errors.Wrapf(err, "failed to check if replica instance %q is scheduled on instance manager %q", instance, instanceManager)
	}
	if isReplicaInTransitionState(existReplica) {
		imc.logger.WithFields(logrus.Fields{
			"isDeleted":    !existReplica.DeletionTimestamp.IsZero(),
			"currentState": existReplica.Status.CurrentState,
			"desiredState": existReplica.Spec.DesireState,
			"currentNode":  existReplica.Status.OwnerID,
			"desiredNode":  existReplica.Spec.NodeID,
		}).Debugf("Skipping check if replica %q is scheduled on instance manager %q; instance is in state transition", existReplica.Name, instanceManager)
		return false, nil
	}
	return imc.isInstanceOnInstanceManager(instanceManager, &existReplica.Status.InstanceStatus), nil
}

// isShardOnInstanceManager reports whether the shard is scheduled in the given instance manager.
// A Shard CR carries no instance-manager name, so the instance manager is resolved from the
// shard's scheduled node (Spec.NodeID), which is immutable once set.
func (imc *InstanceManagerController) isShardOnInstanceManager(instanceManager, instanceName string) (bool, error) {
	shard, err := imc.ds.GetShardRO(instanceName)
	if err != nil {
		if apierrors.IsNotFound(err) {
			// Shard CR not found - the instance is orphaned, not scheduled here.
			return false, nil
		}
		return false, errors.Wrapf(err, "failed to check if shard instance %q is scheduled on instance manager %q", instanceName, instanceManager)
	}
	if shard.Spec.NodeID == "" {
		// Not yet scheduled to a node; cannot be confirmed on this instance manager.
		return false, nil
	}
	scheduledInstanceManager, err := imc.ds.GetInstanceManagerByInstanceRO(shard)
	if err != nil {
		return false, errors.Wrapf(err, "failed to resolve instance manager for shard %q", instanceName)
	}
	return scheduledInstanceManager.Name == instanceManager, nil
}

// isShardGroupCRPresent returns true when a ShardGroup CR exists with the given
// name (which equals the volume name). Used by the orphan deletion path: a
// ShardGroup-instance Orphan can be removed once the ShardGroup CR is back,
// indicating the process has been re-adopted by the controller.
func (imc *InstanceManagerController) isShardGroupCRPresent(shardGroupName string) (bool, error) {
	_, err := imc.ds.GetShardGroupRO(shardGroupName)
	if err == nil {
		return true, nil
	}
	if datastore.ErrorIsNotFound(err) {
		return false, nil
	}
	return false, errors.Wrapf(err, "failed to check if ShardGroup CR %q is present", shardGroupName)
}

func (imc *InstanceManagerController) isInstanceOnInstanceManager(instanceManager string, status *longhorn.InstanceStatus) bool {
	switch status.CurrentState {
	case longhorn.InstanceStateRunning:
		return status.InstanceManagerName == instanceManager
	case longhorn.InstanceStateStopped:
		// Instance manager is not assigned in the stopped state. Instance is not expected to live in any instance manager.
		return false
	default:
		return false
	}
}

func (imc *InstanceManagerController) stopBackingImageMonitoring(imName string) {
	imc.instanceManagerMonitorMutex.Lock()
	defer imc.instanceManagerMonitorMutex.Unlock()

	backingImageMonitorName := types.GetBackingImageMonitorName(imName)
	stopCh, ok := imc.instanceManagerMonitorMap[backingImageMonitorName]
	if !ok {
		return
	}

	select {
	case <-stopCh:
		// stopCh channel is already closed
	default:
		close(stopCh)
	}
}

func (imc *InstanceManagerController) startMonitoring(im *longhorn.InstanceManager) {
	log := imc.logger.WithField("instance manager", im.Name)

	if im.Status.IP == "" {
		log.Errorf("IP is not set before monitoring")
		return
	}

	imc.instanceManagerMonitorMutex.Lock()
	defer imc.instanceManagerMonitorMutex.Unlock()

	if _, ok := imc.instanceManagerMonitorMap[im.Name]; ok {
		return
	}

	// TODO: #2441 refactor this when we do the resource monitoring refactor
	client, err := engineapi.NewInstanceManagerClient(im, false)
	if err != nil {
		log.WithError(err).Errorf("Failed to initialize im client to %v before monitoring", im.Name)
		return
	}

	stopCh := make(chan struct{}, 1)
	monitorVoluntaryStopCh := make(chan struct{})
	monitor := &InstanceManagerMonitor{
		logger:                 log,
		Name:                   im.Name,
		controllerID:           imc.controllerID,
		ds:                     imc.ds,
		lock:                   &sync.RWMutex{},
		stopCh:                 stopCh,
		done:                   false,
		monitorVoluntaryStopCh: monitorVoluntaryStopCh,
		// notify monitor to update the instance map
		updateNotification: true,
		client:             client,

		nodeCallback: imc.enqueueInstanceManagersForNode,
	}

	imc.instanceManagerMonitorMap[im.Name] = stopCh

	go monitor.Run()

	go func() {
		<-monitorVoluntaryStopCh
		if closeErr := client.Close(); closeErr != nil {
			imc.logger.WithError(closeErr).Warn("Failed to close instance manager client during stopping instance manager monitor")
		}
		imc.instanceManagerMonitorMutex.Lock()
		delete(imc.instanceManagerMonitorMap, im.Name)
		imc.instanceManagerMonitorMutex.Unlock()
	}()
}

func (imc *InstanceManagerController) stopMonitoring(imName string) {
	imc.instanceManagerMonitorMutex.Lock()
	defer imc.instanceManagerMonitorMutex.Unlock()

	stopCh, ok := imc.instanceManagerMonitorMap[imName]
	if !ok {
		return
	}

	select {
	case <-stopCh:
		// stopCh channel is already closed
	default:
		close(stopCh)
	}

}

func (m *InstanceManagerMonitor) Run() {
	m.logger.Infof("Start monitoring instance manager %v", m.Name)

	// TODO: this function will error out in unit tests. Need to find a way to skip this for unit tests.
	// TODO: #2441 refactor this when we do the resource monitoring refactor
	ctx, cancel := context.WithCancel(context.TODO())
	notifier, err := m.client.InstanceWatch(ctx)
	if err != nil {
		m.logger.WithError(err).Errorf("Failed to get the notifier for monitoring")
		cancel()
		close(m.monitorVoluntaryStopCh)
		return
	}

	defer func() {
		m.logger.Infof("Stop monitoring instance manager %v", m.Name)
		cancel()
		m.StopMonitorWithLock()
		close(m.monitorVoluntaryStopCh)
	}()

	go func() {
		continuousFailureCount := 0
		for {
			if continuousFailureCount >= engineapi.MaxMonitorRetryCount {
				m.logger.Errorf("Instance manager monitor streaming continuously errors receiving items for %v times, will stop the monitor itself", engineapi.MaxMonitorRetryCount)
				m.StopMonitorWithLock()
			}

			if m.CheckMonitorStoppedWithLock() {
				return
			}

			var err error
			if m.client.GetAPIVersion() < 4 {
				_, err = notifier.(*imapi.ProcessStream).Recv()
			} else {
				_, err = notifier.(*imapi.InstanceStream).Recv()
			}
			if err != nil {
				m.logger.WithError(err).Error("Failed to receive next item in instance watch")
				continuousFailureCount++
				time.Sleep(engineapi.MinPollCount * engineapi.PollInterval)
			} else {
				m.lock.Lock()
				m.updateNotification = true
				m.lock.Unlock()
			}
		}
	}()

	timer := 0
	ticker := time.NewTicker(engineapi.MinPollCount * engineapi.PollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if m.CheckMonitorStoppedWithLock() {
				return
			}

			needUpdate := false

			m.lock.Lock()
			timer++
			if timer >= engineapi.MaxPollCount || m.updateNotification {
				needUpdate = true
				m.updateNotification = false
				timer = 0
			}
			m.lock.Unlock()

			if !needUpdate {
				continue
			}
			instanceManager, instanceMap, needStop := m.pollInstanceMap()
			if needStop {
				return
			}
			if instanceManager != nil && instanceMap != nil {
				m.syncInstances(instanceManager, instanceMap)
				m.syncOrphans(instanceManager, instanceMap)
			}
		case <-m.stopCh:
			return
		}
	}
}

func (m *InstanceManagerMonitor) pollInstanceMap() (im *longhorn.InstanceManager, instanceMap instanceProcessMap, needStop bool) {
	im, err := m.ds.GetInstanceManager(m.Name)
	if err != nil {
		if datastore.ErrorIsNotFound(err) {
			m.logger.Warn("Stop monitoring because the instance manager no longer exists")
			return nil, nil, true
		}
		utilruntime.HandleError(errors.Wrapf(err, "failed to get instance manager %v for monitoring", m.Name))
		return nil, nil, false
	}

	if im.Status.OwnerID != m.controllerID {
		m.logger.Warnf("Stop monitoring the instance manager on this node (%v) because the instance manager has new ownerID %v", m.controllerID, im.Status.OwnerID)
		return nil, nil, true
	}

	resp, err := m.client.InstanceList()
	if err != nil {
		utilruntime.HandleError(errors.Wrapf(err, "failed to poll instance info to update instance manager %v", m.Name))
		return nil, nil, false
	}
	return im, resp, false
}

func (m *InstanceManagerMonitor) syncInstances(im *longhorn.InstanceManager, instanceMap instanceProcessMap) {
	if !m.updateInstanceMap(im, instanceMap) {
		return
	}
	if _, err := m.ds.UpdateInstanceManagerStatus(im); err != nil {
		utilruntime.HandleError(errors.Wrapf(err, "failed to update instance map for instance manager %v", m.Name))
		return
	}

	clusterAutoscalerEnabled, err := m.ds.GetSettingAsBool(types.SettingNameKubernetesClusterAutoscalerEnabled)
	if err != nil {
		utilruntime.HandleError(errors.Wrapf(err, "failed to get %v setting for instance manager %v", types.SettingNameKubernetesClusterAutoscalerEnabled, m.Name))
		return
	}

	// During volume attaching/detaching, it is likely both the engine and replica
	// IMs enqueue at the same time. If the replica IM queued before the engine IM,
	// then the instance in the engine manager possibly still not updated.
	// When ClusterAutoscaler is enabled, Longhorn cannot remove the redundant
	// replica IM PDB in this case. So enqueue the node IMs again to sync replica
	// IM PDB.
	if clusterAutoscalerEnabled && im.Spec.Type == longhorn.InstanceManagerTypeEngine {
		m.nodeCallback(m.controllerID)
	}
}

func (m *InstanceManagerMonitor) updateInstanceMap(im *longhorn.InstanceManager, instanceMap instanceProcessMap) bool {
	switch {
	default:
		engineProcesses, engineFrontendProcesses, replicaProcesses, shardProcesses, shardGroupProcesses := m.categorizeProcesses(instanceMap)

		// reflect.DeepEqual treats the two maps `var m1 map[string]process` and `m2 := map[string]process` as different maps.
		// Therefore, to prevent unnecessary updates, we must check both that the length of the maps is zero and that the maps are identical.
		if ((len(im.Status.InstanceEngines) == 0 && len(engineProcesses) == 0) || reflect.DeepEqual(im.Status.InstanceEngines, engineProcesses)) &&
			((len(im.Status.InstanceEngineFrontends) == 0 && len(engineFrontendProcesses) == 0) || reflect.DeepEqual(im.Status.InstanceEngineFrontends, engineFrontendProcesses)) &&
			((len(im.Status.InstanceReplicas) == 0 && len(replicaProcesses) == 0) || reflect.DeepEqual(im.Status.InstanceReplicas, replicaProcesses)) &&
			((len(im.Status.InstanceShards) == 0 && len(shardProcesses) == 0) || reflect.DeepEqual(im.Status.InstanceShards, shardProcesses)) &&
			((len(im.Status.InstanceShardGroups) == 0 && len(shardGroupProcesses) == 0) || reflect.DeepEqual(im.Status.InstanceShardGroups, shardGroupProcesses)) {
			return false
		}

		im.Status.InstanceEngines = engineProcesses
		im.Status.InstanceEngineFrontends = engineFrontendProcesses
		im.Status.InstanceReplicas = replicaProcesses
		im.Status.InstanceShards = shardProcesses
		im.Status.InstanceShardGroups = shardGroupProcesses
	}
	return true
}

func (m *InstanceManagerMonitor) CheckMonitorStoppedWithLock() bool {
	m.lock.RLock()
	defer m.lock.RUnlock()
	return m.done
}

func (m *InstanceManagerMonitor) StopMonitorWithLock() {
	m.lock.Lock()
	defer m.lock.Unlock()
	m.done = true
}

func (m *InstanceManagerMonitor) syncOrphans(im *longhorn.InstanceManager, instanceMap instanceProcessMap) {
	engineProcesses, _, replicaProcesses, shardProcesses, shardGroupProcesses := m.categorizeProcesses(instanceMap)
	existOrphansList, err := m.ds.ListInstanceOrphansByInstanceManagerRO(im.Name)
	if err != nil {
		m.logger.WithError(err).Errorf("Failed to list orphans on node %s", im.Spec.NodeID)
		return
	}
	existOrphans := make(map[string]bool)
	for _, orphan := range existOrphansList {
		existOrphans[orphan.Name] = true
	}

	// exam instances and create orphan CRs
	m.createOrphanForInstances(existOrphans, im, engineProcesses, longhorn.OrphanTypeEngineInstance, m.isEngineOrphaned, longhorn.DataEngineTypeV1)
	m.createOrphanForInstances(existOrphans, im, replicaProcesses, longhorn.OrphanTypeReplicaInstance, m.isReplicaOrphaned, longhorn.DataEngineTypeV1)
	m.createOrphanForInstances(existOrphans, im, shardProcesses, longhorn.OrphanTypeShardInstance, m.isShardOrphaned, longhorn.DataEngineTypeV2)
	m.createOrphanForInstances(existOrphans, im, shardGroupProcesses, longhorn.OrphanTypeShardGroupInstance, m.isShardGroupInstanceOrphaned, longhorn.DataEngineTypeV2)
}

// syncInstanceManagerUpgrade ensures an InstanceManagerUpgradeControl CR exists
// and tracks the current default instance manager image for v2 AllInOne IMs.
func (imc *InstanceManagerController) syncInstanceManagerUpgrade(im *longhorn.InstanceManager) error {
	if !types.IsDataEngineV2(im.Spec.DataEngine) || im.Spec.Type != longhorn.InstanceManagerTypeAllInOne {
		return nil
	}

	if im.Status.CurrentState != longhorn.InstanceManagerStateRunning {
		return nil
	}

	defaultIMImage, err := imc.ds.GetSettingValueExisted(types.SettingNameDefaultInstanceManagerImage)
	if err != nil {
		return err
	}
	if im.Spec.Image == defaultIMImage {
		return nil
	}

	log := getLoggerForInstanceManager(imc.logger, im)

	allowed, err := imc.ds.GetSettingAsBoolByDataEngine(types.SettingNameAllowInstanceManagerAutomaticUpgrade, im.Spec.DataEngine)
	if err != nil {
		return err
	}
	if !allowed {
		log.Debugf("Skipping automatic V2 instance manager upgrade because %v is disabled", types.SettingNameAllowInstanceManagerAutomaticUpgrade)
		return nil
	}

	imuc, existingErr := imc.ds.GetInstanceManagerUpgradeControl(types.InstanceManagerUpgradeControlName)
	if existingErr != nil && !datastore.ErrorIsNotFound(existingErr) {
		return existingErr
	}

	startTime, err := imc.ds.GetSettingValueExistedByDataEngine(types.SettingNameInstanceManagerUpgradeStartTime, im.Spec.DataEngine)
	if err != nil {
		return err
	}

	if datastore.ErrorIsNotFound(existingErr) {
		newIMUC := &longhorn.InstanceManagerUpgradeControl{
			ObjectMeta: metav1.ObjectMeta{
				Name: types.InstanceManagerUpgradeControlName,
			},
			Spec: longhorn.InstanceManagerUpgradeControlSpec{
				TargetImage: defaultIMImage,
				StartAt:     startTime,
			},
		}
		log.Infof("Creating InstanceManagerUpgradeControl for target image %v with start time %v", defaultIMImage, startTime)
		if _, err := imc.ds.CreateInstanceManagerUpgradeControl(newIMUC); err != nil {
			if apierrors.IsAlreadyExists(err) {
				return nil
			}
			return err
		}
		return nil
	}

	upgradeStarted, err := imc.hasStartedNodeUpgradeForTarget(imuc, defaultIMImage)
	if err != nil {
		return err
	}

	needsUpdate := false
	if imuc.Spec.TargetImage != defaultIMImage {
		log.Infof("Updating InstanceManagerUpgradeControl target image from %v to %v", imuc.Spec.TargetImage, defaultIMImage)
		imuc.Spec.TargetImage = defaultIMImage
		needsUpdate = true
	}

	if !upgradeStarted && imuc.Spec.StartAt != startTime {
		log.Infof("Updating InstanceManagerUpgradeControl start time from %v to %v", imuc.Spec.StartAt, startTime)
		imuc.Spec.StartAt = startTime
		needsUpdate = true
	}

	if needsUpdate {
		if _, err := imc.ds.UpdateInstanceManagerUpgradeControl(imuc); err != nil {
			return err
		}
	}
	return nil
}

// hasStartedNodeUpgradeForTarget reports whether the upgrade cycle for targetImage has already
// begun, which freezes Spec.StartAt so a scheduling change cannot disturb the active cycle.
// NodeUpgradeInfo does not record the target image, so a StartedAt entry is only conclusive
// after its IMU confirms the entry belongs to this cycle rather than an earlier one.
func (imc *InstanceManagerController) hasStartedNodeUpgradeForTarget(imuc *longhorn.InstanceManagerUpgradeControl, targetImage string) (bool, error) {
	if imuc.Status.CurrentNode != "" {
		return true, nil
	}
	for _, info := range imuc.Status.Nodes {
		if info.StartedAt == "" || info.IMUName == "" {
			continue
		}
		imu, err := imc.ds.GetInstanceManagerUpgrade(info.IMUName)
		if err != nil {
			if datastore.ErrorIsNotFound(err) {
				continue
			}
			return false, err
		}
		if imu.Spec.TargetImage == targetImage {
			return true, nil
		}
	}
	return false, nil
}

// isEngineOrphaned returns true only when it is very certain that an engine is scheduled on another instance manager
func (m *InstanceManagerMonitor) isEngineOrphaned(instanceName, instanceManager string) (bool, error) {
	existEngine, err := m.ds.GetEngineRO(instanceName)
	if err != nil {
		if apierrors.IsNotFound(err) {
			// Engine CR not found - instance is orphaned
			return true, nil
		}
		// Unexpected error - unable to check if engine instance is orphaned or not
		return false, err
	}
	// Engine CR still exists - check the ownership
	if isEngineInTransitionState(existEngine) {
		m.logger.WithFields(logrus.Fields{
			"isDeleted":    !existEngine.DeletionTimestamp.IsZero(),
			"currentState": existEngine.Status.CurrentState,
			"desiredState": existEngine.Spec.DesireState,
			"currentNode":  existEngine.Status.OwnerID,
			"desiredNode":  existEngine.Spec.NodeID,
		}).Debugf("Skipping orphan check; Engine %s is in state transition", existEngine.Name)
		return false, nil
	}
	return m.isInstanceOrphanedInInstanceManager(&existEngine.Status.InstanceStatus, instanceManager), nil
}

// isReplicaOrphaned returns true only when it is very certain that a replica is scheduled on another instance manager
func (m *InstanceManagerMonitor) isReplicaOrphaned(instanceName, instanceManager string) (bool, error) {
	existReplica, err := m.ds.GetReplicaRO(instanceName)
	if err != nil {
		if apierrors.IsNotFound(err) {
			// Replica CR not found - instance is orphaned
			return true, nil
		}
		// Unexpected error - unable to check if replica instance is orphaned or not
		return false, err
	}

	// Replica CR still exists - check the ownership
	if isReplicaInTransitionState(existReplica) {
		m.logger.WithFields(logrus.Fields{
			"isDeleted":    !existReplica.DeletionTimestamp.IsZero(),
			"currentState": existReplica.Status.CurrentState,
			"desiredState": existReplica.Spec.DesireState,
			"currentNode":  existReplica.Status.OwnerID,
			"desiredNode":  existReplica.Spec.NodeID,
		}).Debugf("Skipping orphan check; Replica %s is in state transition", existReplica.Name)
		return false, nil
	}
	return m.isInstanceOrphanedInInstanceManager(&existReplica.Status.InstanceStatus, instanceManager), nil
}

func (m *InstanceManagerMonitor) isInstanceOrphanedInInstanceManager(status *longhorn.InstanceStatus, instanceManager string) bool {
	switch status.CurrentState {
	case longhorn.InstanceStateRunning:
		return status.InstanceManagerName != instanceManager
	case longhorn.InstanceStateStopped:
		// Instance manager is not assigned in the stopped state. Instance is not expected to live in any instance manager.
		return true
	default:
		return false
	}
}

func (m *InstanceManagerMonitor) createOrphanForInstances(existOrphans map[string]bool, im *longhorn.InstanceManager, instanceMap instanceProcessMap, orphanType longhorn.OrphanType, orphanFilter func(instanceName, instanceManager string) (bool, error), expectedDataEngine longhorn.DataEngineType) {
	for instanceName, instance := range instanceMap {
		if instance.Status.State == longhorn.InstanceStateStarting ||
			instance.Status.State == longhorn.InstanceStateStopping ||
			instance.Status.State == longhorn.InstanceStateStopped {
			// Starting: Status transitioning. Will handle this after running.
			// Stopping, Stopped: Terminating. No orphan CR needed, and the orphaned instances will be cleanup by instance manager after stopped.
			continue
		}
		if instance.Spec.DataEngine != expectedDataEngine {
			m.logger.Debugf("Skipping orphan creation, instance %s is not data engine %s", instanceName, expectedDataEngine)
			continue
		}
		if instance.Status.UUID == "" {
			// skip the instance without UUID to prevent accidental deletion on processes
			continue
		}

		orphanName := types.GetOrphanChecksumNameForOrphanedInstance(instanceName, instance.Status.UUID, im.Name, string(instance.Spec.DataEngine))
		if _, isExist := existOrphans[orphanName]; isExist {
			continue
		}
		if isOrphaned, err := orphanFilter(instanceName, im.Name); err != nil {
			m.logger.WithError(err).Errorf("Failed to check %v orphan for instance %v", orphanType, instanceName)
		} else if isOrphaned {
			m.logger.WithFields(logrus.Fields{
				"instanceState": instance.Status.State,
				"instanceUUID":  instance.Status.UUID,
			}).Infof("Creating %s Orphan %v for orphaned instance %v", orphanType, orphanName, instanceName)
			newOrphan, err := m.createOrphan(orphanName, im, instanceName, instance.Status.UUID, orphanType, instance.Spec.DataEngine)
			if err != nil {
				m.logger.WithError(err).Errorf("Failed to create %v orphan for instance %v", orphanType, instanceName)
			} else if newOrphan != nil {
				existOrphans[newOrphan.Name] = true
			}
		}
	}
}

func (m *InstanceManagerMonitor) createOrphan(name string, im *longhorn.InstanceManager, instanceName, instanceUUID string, orphanType longhorn.OrphanType, dataEngineType longhorn.DataEngineType) (*longhorn.Orphan, error) {
	if _, err := m.ds.GetOrphanRO(name); err == nil || !apierrors.IsNotFound(err) {
		return nil, err
	}

	// labels will be attached by mutator webhook
	orphan := &longhorn.Orphan{
		ObjectMeta: metav1.ObjectMeta{
			Name: name,
		},
		Spec: longhorn.OrphanSpec{
			NodeID:     m.controllerID,
			Type:       orphanType,
			DataEngine: dataEngineType,
			Parameters: map[string]string{
				longhorn.OrphanInstanceName:    instanceName,
				longhorn.OrphanInstanceUUID:    instanceUUID,
				longhorn.OrphanInstanceManager: im.Name,
			},
		},
	}

	return m.ds.CreateOrphan(orphan)
}

func (m *InstanceManagerMonitor) categorizeProcesses(instanceMap instanceProcessMap) (instanceProcessMap, instanceProcessMap, instanceProcessMap, instanceProcessMap, instanceProcessMap) {
	engineProcesses := make(instanceProcessMap)
	engineFrontendProcesses := make(instanceProcessMap)
	replicaProcesses := make(instanceProcessMap)
	shardProcesses := make(instanceProcessMap)
	shardGroupProcesses := make(instanceProcessMap)
	for name, process := range instanceMap {
		switch process.Status.Type {
		case longhorn.InstanceTypeEngine:
			engineProcesses[name] = process
		case longhorn.InstanceTypeEngineFrontend:
			engineFrontendProcesses[name] = process
		case longhorn.InstanceTypeReplica:
			replicaProcesses[name] = process
		case longhorn.InstanceType(engineapi.InstanceTypeShard):
			shardProcesses[name] = process
		case longhorn.InstanceType(engineapi.InstanceTypeShardGroup):
			shardGroupProcesses[name] = process
		}
	}
	return engineProcesses, engineFrontendProcesses, replicaProcesses, shardProcesses, shardGroupProcesses
}

// isShardOrphaned reports whether a running shard process is stranded: its Shard CR is gone,
// or the CR is now on a different instance manager than the process runs in. A Shard CR carries
// no instance-manager name, so the instance manager is resolved from the shard's scheduled node
// (Spec.NodeID). Spec.NodeID is immutable (relocation deletes and recreates the Shard CR), so
// unlike the replica path it needs no transition guard.
func (m *InstanceManagerMonitor) isShardOrphaned(instanceName, instanceManager string) (bool, error) {
	shard, err := m.ds.GetShardRO(instanceName)
	if err != nil {
		if apierrors.IsNotFound(err) {
			// Shard CR not found - instance is orphaned.
			return true, nil
		}
		return false, err
	}
	if shard.Spec.NodeID == "" {
		// Not yet scheduled to a node; treat as not orphaned to avoid deleting a
		// process that is still being placed.
		return false, nil
	}
	scheduledInstanceManager, err := m.ds.GetInstanceManagerByInstanceRO(shard)
	if err != nil {
		return false, err
	}
	return scheduledInstanceManager.Name != instanceManager, nil
}

// isShardGroupInstanceOrphaned returns true when a running ShardGroup process
// has no matching ShardGroup CR. The ShardGroup process name equals the
// volume name (and the ShardGroup CR name), so a missing CR with the same
// name means the process is stranded - typically left behind by a manager
// crash mid-deletion or a manual CR delete.
func (m *InstanceManagerMonitor) isShardGroupInstanceOrphaned(instanceName, _ string) (bool, error) {
	_, err := m.ds.GetShardGroupRO(instanceName)
	if err == nil {
		return false, nil
	}
	if apierrors.IsNotFound(err) {
		return true, nil
	}
	return false, err
}

func (imc *InstanceManagerController) isResponsibleFor(im *longhorn.InstanceManager) bool {
	return isControllerResponsibleFor(imc.controllerID, imc.ds, im.Name, im.Spec.NodeID, im.Status.OwnerID)
}

func isEngineInTransitionState(engine *longhorn.Engine) bool {
	if !engine.DeletionTimestamp.IsZero() {
		return true
	}

	spec := &engine.Spec
	status := &engine.Status
	if status.OwnerID == "" || status.CurrentState == "" {
		// status has not been reconciled yet
		return true
	}

	if status.CurrentState != spec.DesireState {
		// not in desired state
		return true
	}

	requireAttach := spec.NodeID != ""
	isScheduledToOwner := spec.NodeID == status.OwnerID
	if requireAttach && !isScheduledToOwner {
		// The engine was previously detached from a node, and is required to attach to another node by the volume controller;
		// The ownership will be transferred to the new node.
		return true
	}

	return false
}

func isReplicaInTransitionState(replica *longhorn.Replica) bool {
	if !replica.DeletionTimestamp.IsZero() {
		return true
	}

	spec := &replica.Spec
	status := &replica.Status
	if status.OwnerID == "" || status.CurrentState == "" {
		// status has not been reconciled yet
		return true
	}

	if status.CurrentState != spec.DesireState {
		// not in desired state
		return true
	}

	if spec.NodeID != status.OwnerID {
		// not on desired node
		return true
	}

	return false
}

func getInstanceManagerPodImage(pod *corev1.Pod, containerName string) string {
	if pod == nil {
		return ""
	}
	for _, container := range pod.Spec.Containers {
		if container.Name == containerName {
			return container.Image
		}
	}
	return ""
}
