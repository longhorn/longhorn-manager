package controller

import (
	"fmt"
	"math"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"
	"golang.org/x/time/rate"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/client-go/util/workqueue"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	utilversion "k8s.io/apimachinery/pkg/util/version"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/engineapi"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"
	"github.com/longhorn/longhorn-manager/util/client"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

var (
	Workers              = 5
	longhornFinalizerKey = longhorn.SchemeGroupVersion.Group
)

// Kubernetes 1.35 is the first release where in-place pod resize is GA and its feature gate is
// locked on, so it cannot be disabled on either the kubelet or the API server. The version skew
// policy does not allow a kubelet newer than any kube-apiserver, so the kubelet version alone is
// checked. If that policy is violated, the resize request is rejected and the pod is recreated.
var minimumKubernetesVersionForInPlacePodResize = utilversion.MajorMinor(1, 35)

// StartNodeLocalControllers runs the DaemonSet's node-local controllers. The
// cluster-wide-Pod-informer controllers (KubernetesPV/Pod) run only in the
// longhorn-global-manager Deployment.
func StartNodeLocalControllers(logger logrus.FieldLogger, clients *client.Clients,
	controllerID, serviceAccount, managerImage, backingImageManagerImage, shareManagerImage, instanceManagerImage,
	kubeconfigPath, version string, proxyConnCounter util.Counter, snapshotConcurrentLimiter *SnapshotConcurrentLimiter) (*WebsocketController, error) {
	namespace := clients.Namespace
	kubeClient := clients.K8s
	metricsClient := clients.MetricsClient
	ds := clients.Datastore
	scheme := clients.Scheme
	stopCh := clients.StopCh

	// Longhorn controllers
	replicaController, err := NewReplicaController(logger, ds, scheme, kubeClient, namespace, controllerID)
	if err != nil {
		return nil, err
	}
	engineController, err := NewEngineController(logger, ds, scheme, kubeClient, &engineapi.EngineCollection{}, namespace, controllerID, proxyConnCounter, snapshotConcurrentLimiter)
	if err != nil {
		return nil, err
	}
	engineFrontendController, err := NewEngineFrontendController(logger, ds, scheme, kubeClient, namespace, controllerID, proxyConnCounter, snapshotConcurrentLimiter)
	if err != nil {
		return nil, err
	}
	volumeController, err := NewVolumeController(logger, ds, scheme, kubeClient, namespace, controllerID, shareManagerImage, proxyConnCounter)
	if err != nil {
		return nil, err
	}
	engineImageController, err := NewEngineImageController(logger, ds, scheme, kubeClient, namespace, controllerID, serviceAccount)
	if err != nil {
		return nil, err
	}
	nodeController, err := NewNodeController(logger, ds, scheme, kubeClient, namespace, controllerID, instanceManagerImage)
	if err != nil {
		return nil, err
	}
	websocketController, err := NewWebsocketController(logger, ds)
	if err != nil {
		return nil, err
	}
	settingController, err := NewSettingController(logger, ds, scheme, kubeClient, metricsClient, namespace, controllerID, version)
	if err != nil {
		return nil, err
	}
	backupTargetController, err := NewBackupTargetController(logger, ds, scheme, kubeClient, controllerID, namespace, proxyConnCounter)
	if err != nil {
		return nil, err
	}
	backupVolumeController, err := NewBackupVolumeController(logger, ds, scheme, kubeClient, controllerID, namespace, proxyConnCounter)
	if err != nil {
		return nil, err
	}
	backupController, err := NewBackupController(logger, ds, scheme, kubeClient, controllerID, namespace, proxyConnCounter)
	if err != nil {
		return nil, err
	}
	backupBackingImageController, err := NewBackupBackingImageController(logger, ds, scheme, kubeClient, controllerID, namespace, proxyConnCounter)
	if err != nil {
		return nil, err
	}
	instanceManagerController, err := NewInstanceManagerController(logger, ds, scheme, kubeClient, namespace, controllerID, serviceAccount, proxyConnCounter)
	if err != nil {
		return nil, err
	}
	shareManagerController, err := NewShareManagerController(logger, ds, scheme, kubeClient, namespace, controllerID, serviceAccount)
	if err != nil {
		return nil, err
	}
	backingImageController, err := NewBackingImageController(logger, ds, scheme, kubeClient, namespace, controllerID, serviceAccount, backingImageManagerImage, proxyConnCounter)
	if err != nil {
		return nil, err
	}
	backingImageManagerController, err := NewBackingImageManagerController(logger, ds, scheme, kubeClient, namespace, controllerID, serviceAccount, backingImageManagerImage)
	if err != nil {
		return nil, err
	}
	backingImageDataSourceController, err := NewBackingImageDataSourceController(logger, ds, scheme, kubeClient, namespace, controllerID, serviceAccount, backingImageManagerImage, proxyConnCounter)
	if err != nil {
		return nil, err
	}
	recurringJobController, err := NewRecurringJobController(logger, ds, scheme, kubeClient, namespace, controllerID, serviceAccount, managerImage)
	if err != nil {
		return nil, err
	}
	orphanController, err := NewOrphanController(logger, ds, scheme, kubeClient, controllerID, namespace)
	if err != nil {
		return nil, err
	}
	snapshotController, err := NewSnapshotController(logger, ds, scheme, kubeClient, namespace, controllerID, &engineapi.EngineCollection{}, proxyConnCounter, snapshotConcurrentLimiter)
	if err != nil {
		return nil, err
	}
	snapshotGroupController, err := NewSnapshotGroupController(logger, ds, scheme, kubeClient, namespace, controllerID)
	if err != nil {
		return nil, err
	}
	supportBundleController, err := NewSupportBundleController(logger, ds, scheme, kubeClient, controllerID, namespace, serviceAccount)
	if err != nil {
		return nil, err
	}
	systemBackupController, err := NewSystemBackupController(logger, ds, scheme, kubeClient, namespace, controllerID, managerImage)
	if err != nil {
		return nil, err
	}
	systemRestoreController, err := NewSystemRestoreController(logger, ds, scheme, kubeClient, namespace, controllerID)
	if err != nil {
		return nil, err
	}
	volumeAttachmentController, err := NewLonghornVolumeAttachmentController(logger, ds, scheme, kubeClient, controllerID, namespace)
	if err != nil {
		return nil, err
	}
	volumeRestoreController, err := NewVolumeRestoreController(logger, ds, scheme, kubeClient, controllerID, namespace)
	if err != nil {
		return nil, err
	}
	volumeRebuildingController, err := NewVolumeRebuildingController(logger, ds, scheme, kubeClient, controllerID, namespace)
	if err != nil {
		return nil, err
	}
	volumeEvictionController, err := NewVolumeEvictionController(logger, ds, scheme, kubeClient, controllerID, namespace)
	if err != nil {
		return nil, err
	}
	volumeCloneController, err := NewVolumeCloneController(logger, ds, scheme, kubeClient, controllerID, namespace)
	if err != nil {
		return nil, err
	}
	volumeExpansionController, err := NewVolumeExpansionController(logger, ds, scheme, kubeClient, controllerID, namespace)
	if err != nil {
		return nil, err
	}
	instanceManagerUpgradeController, err := NewInstanceManagerUpgradeController(logger, ds, scheme, kubeClient, namespace, controllerID, proxyConnCounter)
	if err != nil {
		return nil, err
	}
	instanceManagerUpgradeControlController, err := NewInstanceManagerUpgradeControlController(logger, ds, scheme, kubeClient, namespace, controllerID)
	if err != nil {
		return nil, err
	}
	shardGroupController, err := NewShardGroupController(logger, ds, scheme, kubeClient, controllerID, namespace)
	if err != nil {
		return nil, err
	}

	// Kubernetes controllers
	kubernetesNodeController, err := NewKubernetesNodeController(logger, ds, scheme, kubeClient, controllerID)
	if err != nil {
		return nil, err
	}
	kubernetesConfigMapController, err := NewKubernetesConfigMapController(logger, ds, scheme, kubeClient, controllerID, namespace)
	if err != nil {
		return nil, err
	}
	kubernetesSecretController, err := NewKubernetesSecretController(logger, ds, scheme, kubeClient, controllerID, namespace)
	if err != nil {
		return nil, err
	}
	kubernetesPDBController, err := NewKubernetesPDBController(logger, ds, kubeClient, controllerID, namespace)
	if err != nil {
		return nil, err
	}
	kubernetesEndpointController, err := NewKubernetesEndpointController(logger, ds, kubeClient, controllerID, namespace)
	if err != nil {
		return nil, err
	}

	// Start goroutines for Longhorn controllers
	go replicaController.Run(Workers, stopCh)
	go engineController.Run(Workers, stopCh)
	go engineFrontendController.Run(Workers, stopCh)
	go volumeController.Run(Workers, stopCh)
	go engineImageController.Run(Workers, stopCh)
	go nodeController.Run(Workers, stopCh)
	go websocketController.Run(stopCh)
	go settingController.Run(stopCh)
	go instanceManagerController.Run(Workers, stopCh)
	go shareManagerController.Run(Workers, stopCh)
	go backingImageController.Run(Workers, stopCh)
	go backingImageManagerController.Run(Workers, stopCh)
	go backingImageDataSourceController.Run(Workers, stopCh)
	go backupTargetController.Run(Workers, stopCh)
	go backupVolumeController.Run(Workers, stopCh)
	go backupController.Run(Workers, stopCh)
	go backupBackingImageController.Run(Workers, stopCh)
	go recurringJobController.Run(Workers, stopCh)
	go orphanController.Run(Workers, stopCh)
	go snapshotController.Run(Workers, stopCh)
	go snapshotGroupController.Run(Workers, stopCh)
	go supportBundleController.Run(Workers, stopCh)
	go systemBackupController.Run(Workers, stopCh)
	go systemRestoreController.Run(Workers, stopCh)
	go volumeAttachmentController.Run(Workers, stopCh)
	go volumeRestoreController.Run(Workers, stopCh)
	go volumeRebuildingController.Run(Workers, stopCh)
	go volumeEvictionController.Run(Workers, stopCh)
	go volumeCloneController.Run(Workers, stopCh)
	go volumeExpansionController.Run(Workers, stopCh)
	go instanceManagerUpgradeController.Run(Workers, stopCh)
	go instanceManagerUpgradeControlController.Run(Workers, stopCh)
	go shardGroupController.Run(Workers, stopCh)

	// Start goroutines for Kubernetes controllers
	go kubernetesNodeController.Run(Workers, stopCh)
	go kubernetesConfigMapController.Run(Workers, stopCh)
	go kubernetesSecretController.Run(Workers, stopCh)
	go kubernetesPDBController.Run(Workers, stopCh)
	go kubernetesEndpointController.Run(Workers, stopCh)

	return websocketController, nil
}

// StartGlobalControllers runs the cluster-wide-Pod-informer controllers
// (KubernetesPVController, KubernetesPodController) inside the leader-elected
// longhorn-global-manager Deployment. The leader is the single writer, so the
// controllers carry no per-node sharding guard. stopCh must be bound to the
// leadership lifetime so the workers stop as soon as leadership is lost.
func StartGlobalControllers(logger logrus.FieldLogger, clients *client.Clients,
	stopCh <-chan struct{}) error {
	kubeClient := clients.K8s
	ds := clients.Datastore
	scheme := clients.Scheme

	kubernetesPVController, err := NewKubernetesPVController(logger, ds, scheme, kubeClient)
	if err != nil {
		return err
	}
	kubernetesPodController, err := NewKubernetesPodController(logger, ds, scheme, kubeClient)
	if err != nil {
		return err
	}

	go kubernetesPVController.Run(Workers, stopCh)
	go kubernetesPodController.Run(Workers, stopCh)

	return nil
}

// GetInstanceManagerResourceRequirements returns the pod resources of an instance manager,
// resolved for its node. The base is the instance-manager-<engine> block of the
// system-managed-node-components-resource-requirements setting; without one, the CPU request
// of the deprecated node field InstanceManagerCPURequest or of the guaranteed-instance-manager-cpu
// percentage. The V2 Data Engine constraints are applied on top and only raise or fill values.
// nil means the pod needs no resources set.
func GetInstanceManagerResourceRequirements(ds *datastore.DataStore, im *longhorn.InstanceManager) (*corev1.ResourceRequirements, error) {
	if !types.IsDataEngineV1(im.Spec.DataEngine) && !types.IsDataEngineV2(im.Spec.DataEngine) {
		return nil, fmt.Errorf("unknown data engine %v", im.Spec.DataEngine)
	}

	requirements, err := ds.GetNodeComponentResourceRequirementsForNode(types.NodeComponentInstanceManagerKey(im.Spec.DataEngine), im.Spec.NodeID)
	if err != nil {
		return nil, err
	}
	if requirements == nil {
		requirements = &corev1.ResourceRequirements{}
		cpuRequest, err := legacyInstanceManagerCPURequest(ds, im)
		if err != nil {
			return nil, err
		}
		if cpuRequest > 0 {
			requirements.Requests = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(fmt.Sprintf("%dm", cpuRequest))}
		}
	}
	if requirements.Requests == nil {
		requirements.Requests = corev1.ResourceList{}
	}
	if requirements.Limits == nil {
		requirements.Limits = corev1.ResourceList{}
	}
	// The API server defaults a missing CPU request to the CPU limit.
	if cpuLimit, ok := requirements.Limits[corev1.ResourceCPU]; ok {
		if _, ok := requirements.Requests[corev1.ResourceCPU]; !ok {
			requirements.Requests[corev1.ResourceCPU] = cpuLimit
		}
	}

	if types.IsDataEngineV2(im.Spec.DataEngine) {
		if err := applyV2InstanceManagerResourceConstraints(ds, im, requirements); err != nil {
			return nil, err
		}
	}

	if len(requirements.Requests) == 0 && len(requirements.Limits) == 0 {
		return nil, nil
	}
	return requirements, nil
}

// legacyInstanceManagerCPURequest is the milli-CPU request used while the resource requirements
// setting has no block for the instance manager: the deprecated node field, else the
// guaranteed-instance-manager-cpu percentage of the node's allocatable CPU.
func legacyInstanceManagerCPURequest(ds *datastore.DataStore, im *longhorn.InstanceManager) (int, error) {
	lhNode, err := ds.GetNodeRO(im.Spec.NodeID)
	if err != nil {
		return 0, err
	}
	// TODO: Currently lhNode.Spec.InstanceManagerCPURequest is applied to both v1 and v2 data engines.
	if lhNode.Spec.InstanceManagerCPURequest != 0 { //nolint:staticcheck // the deprecated field is still honored
		return lhNode.Spec.InstanceManagerCPURequest, nil //nolint:staticcheck // the deprecated field is still honored
	}
	kubeNode, err := ds.GetKubernetesNodeRO(im.Spec.NodeID)
	if err != nil {
		return 0, err
	}
	percentage, err := ds.GetSettingAsFloatByDataEngineForNode(types.SettingNameGuaranteedInstanceManagerCPU, im.Spec.DataEngine, im.Spec.NodeID)
	if err != nil {
		return 0, err
	}
	return int(math.Round(float64(kubeNode.Status.Allocatable.Cpu().MilliValue()) * percentage / 100.0)), nil
}

// applyV2InstanceManagerResourceConstraints adds what the SPDK target needs on top of the
// configured base, never lowering a value: whole-core CPU request and limit under dynamic CPU
// pinning, a memory request, the hugepages-2Mi limit, and with dynamic CPU pinning a memory
// limit equal to the request so the pod is in the Guaranteed QoS class and gets exclusive CPUs.
func applyV2InstanceManagerResourceConstraints(ds *datastore.DataStore, im *longhorn.InstanceManager, requirements *corev1.ResourceRequirements) error {
	spdkCoreNumber, err := ds.GetSettingAsIntByDataEngineForNode(types.SettingNameDataEngineNumberOfCPUCores, im.Spec.DataEngine, im.Spec.NodeID)
	if err != nil {
		return err
	}
	dynamicCPUPinningEnabled := spdkCoreNumber > 0

	if dynamicCPUPinningEnabled {
		// Whole cores, never below the configured request or limit: the pod must stay in the
		// Guaranteed QoS class (request equal to limit) to get exclusive CPUs.
		cores := spdkCoreNumber
		for _, configured := range []corev1.ResourceList{requirements.Requests, requirements.Limits} {
			if cpu, ok := configured[corev1.ResourceCPU]; ok && cpu.MilliValue() > cores*1000 {
				cores = ((cpu.MilliValue() - 1) / 1000) + 1
			}
		}
		coresQuantity := resource.MustParse(fmt.Sprintf("%d", cores))
		requirements.Requests[corev1.ResourceCPU] = coresQuantity
		requirements.Limits[corev1.ResourceCPU] = coresQuantity
	}

	if _, ok := requirements.Requests[corev1.ResourceMemory]; !ok {
		requirements.Requests[corev1.ResourceMemory] = resource.MustParse(types.InstanceManagerV2DefaultMemoryRequest)
	}

	_, hugepageLimit, err := GetInstanceManagerHugepageLimit(ds, im)
	if err != nil {
		return err
	}
	requirements.Limits[types.HugepagesResourceName] = hugepageLimit
	// Kubernetes requires a hugepages request to equal its limit.
	if _, ok := requirements.Requests[types.HugepagesResourceName]; ok {
		requirements.Requests[types.HugepagesResourceName] = hugepageLimit
	}

	if dynamicCPUPinningEnabled {
		memoryRequest := requirements.Requests[corev1.ResourceMemory]
		if memoryLimit, ok := requirements.Limits[corev1.ResourceMemory]; ok && memoryLimit.Cmp(memoryRequest) > 0 {
			requirements.Requests[corev1.ResourceMemory] = memoryLimit
		} else {
			requirements.Limits[corev1.ResourceMemory] = memoryRequest
		}
	}

	return nil
}

// GetInstanceManagerHugepageLimit returns whether hugepages are enabled for the instance manager's
// node and the hugepages-2Mi limit its pod must carry: the reservation derived from the hugepage
// and memory size settings (0Mi when disabled), unless the resource requirements setting asks for more.
func GetInstanceManagerHugepageLimit(ds *datastore.DataStore, im *longhorn.InstanceManager) (bool, resource.Quantity, error) {
	enabled, err := ds.GetSettingAsBoolByDataEngineForNode(types.SettingNameDataEngineHugepageEnabled, im.Spec.DataEngine, im.Spec.NodeID)
	if err != nil {
		return false, resource.Quantity{}, err
	}
	memorySize := int64(0)
	if enabled {
		if memorySize, err = ds.GetSettingAsIntByDataEngineForNode(types.SettingNameDataEngineMemorySize, im.Spec.DataEngine, im.Spec.NodeID); err != nil {
			return false, resource.Quantity{}, err
		}
	}
	limit := resource.MustParse(fmt.Sprintf("%dMi", memorySize))
	configured, err := ds.GetNodeComponentResourceRequirementsForNode(types.NodeComponentInstanceManagerKey(im.Spec.DataEngine), im.Spec.NodeID)
	if err != nil {
		return false, resource.Quantity{}, err
	}
	if configured != nil {
		if configuredLimit, ok := configured.Limits[types.HugepagesResourceName]; ok && configuredLimit.Cmp(limit) > 0 {
			limit = configuredLimit
		}
	}
	return enabled, limit, nil
}

func isControllerResponsibleFor(controllerID string, ds *datastore.DataStore, name, preferredOwnerID, currentOwnerID string) bool {
	// we use this approach so that if there is an issue with the data store
	// we don't accidentally transfer ownership
	isOwnerUnavailable := func(node string) bool {
		isUnavailable, err := ds.IsNodeDownOrDeletedOrMissingManager(node)
		if node != "" && err != nil {
			logrus.Errorf("Error while checking IsNodeDownOrDeletedOrMissingManager for object %v, node %v: %v", name, node, err)
		}
		return node == "" || isUnavailable
	}

	isPreferredOwner := controllerID == preferredOwnerID
	continueToBeOwner := currentOwnerID == controllerID && isOwnerUnavailable(preferredOwnerID)
	requiresNewOwner := isOwnerUnavailable(currentOwnerID) && isOwnerUnavailable(preferredOwnerID)
	return isPreferredOwner || continueToBeOwner || requiresNewOwner
}

// EnhancedDefaultControllerRateLimiter is an enhanced version of workqueue.DefaultControllerRateLimiter()
// See https://github.com/longhorn/longhorn/issues/1058 for details
func EnhancedDefaultControllerRateLimiter() workqueue.TypedRateLimiter[any] {
	return workqueue.NewTypedMaxOfRateLimiter[any](
		workqueue.NewTypedItemExponentialFailureRateLimiter[any](5*time.Millisecond, 1000*time.Second),
		// 100 qps, 1000 bucket size
		&workqueue.TypedBucketRateLimiter[any]{Limiter: rate.NewLimiter(rate.Limit(100), 1000)},
	)
}

// IsSameInstanceManagerResources reports whether the pod carries every request and limit the
// instance manager requires, compared by value, and no CPU request the instance manager does
// not require (a CPU request set to 0 must take effect). Other resources the pod has on top (a
// LimitRange default, a mutating admission policy) are not held against it, so a limit removed
// from the setting takes effect at the pod's next recreation. The hugepages-2Mi limit is left to
// isHugepageSettingApplied, which also verifies the node can host a changed reservation.
func IsSameInstanceManagerResources(expected, actual *corev1.ResourceRequirements) bool {
	if expected == nil {
		expected = &corev1.ResourceRequirements{}
	}
	if actual == nil {
		actual = &corev1.ResourceRequirements{}
	}
	if _, want := expected.Requests[corev1.ResourceCPU]; !want {
		if have, ok := actual.Requests[corev1.ResourceCPU]; ok && !have.IsZero() {
			return false
		}
	}
	covers := func(want, have corev1.ResourceList) bool {
		for name, quantity := range want {
			if name == types.HugepagesResourceName {
				continue
			}
			if current, ok := have[name]; !ok || current.Cmp(quantity) != 0 {
				return false
			}
		}
		return true
	}
	return covers(expected.Requests, actual.Requests) && covers(expected.Limits, actual.Limits)
}

// isInPlacePodResizeSupportedForNode returns true if the kubelet on the node supports in-place
// pod resize. An unknown or unparsable kubelet version is treated as unsupported so that
// callers fall back to recreating the pod.
func isInPlacePodResizeSupportedForNode(ds *datastore.DataStore, nodeName string) (bool, error) {
	kubeNode, err := ds.GetKubernetesNodeRO(nodeName)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, errors.Wrapf(err, "failed to get Kubernetes node %v for in-place pod resize support check", nodeName)
	}
	kubeletVersion, err := utilversion.ParseGeneric(kubeNode.Status.NodeInfo.KubeletVersion)
	if err != nil {
		return false, nil
	}

	return kubeletVersion.AtLeast(minimumKubernetesVersionForInPlacePodResize), nil
}

func hasCPURequest(resourceReq *corev1.ResourceRequirements) bool {
	if resourceReq == nil || resourceReq.Requests == nil {
		return false
	}
	cpuRequest, exists := resourceReq.Requests[corev1.ResourceCPU]
	return exists && !cpuRequest.IsZero()
}

// canResizeInstanceManagerCPUInPlace returns true if the CPU request can be changed through the
// pod resize subresource. Adding or removing the only resource request of an instance manager
// pod changes its QoS class between BestEffort and Burstable, which Kubernetes rejects.
func canResizeInstanceManagerCPUInPlace(current, desired *corev1.ResourceRequirements) bool {
	return hasCPURequest(current) && hasCPURequest(desired)
}
