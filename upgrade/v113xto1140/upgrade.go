package v113xto1140

import (
	"context"

	"github.com/cockroachdb/errors"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clientset "k8s.io/client-go/kubernetes"

	"github.com/longhorn/longhorn-manager/types"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhclientset "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned"
	upgradeutil "github.com/longhorn/longhorn-manager/upgrade/util"
)

const (
	upgradeLogPrefix = "upgrade from v1.13.x to v1.14.0: "
)

func UpgradeResources(namespace string, lhClient *lhclientset.Clientset, kubeClient clientset.Interface, resourceMaps map[string]any) error {
	if resourceMaps == nil {
		return errors.New("resourceMaps cannot be nil")
	}

	if err := upgradeBackingImageManager(namespace, lhClient, kubeClient, resourceMaps); err != nil {
		return err
	}
	if err := upgradeDefaultDataPathSetting(namespace, lhClient, resourceMaps); err != nil {
		return err
	}
	if err := upgradeVolumeEngineNodeID(namespace, lhClient, resourceMaps); err != nil {
		return err
	}

	return nil
}

// upgradeVolumeEngineNodeID clears the spec.engineNodeID that a v1.13.x v2
// instance manager live upgrade leaves on a volume, so the engine follows
// spec.nodeID again. It is cleared only when this does not move the engine: the
// volume is detached, or spec.nodeID is that node and the engine runs there or
// has not started. Any other value means a switchover is in progress or the
// engine is on another node, and is kept.
func upgradeVolumeEngineNodeID(namespace string, lhClient *lhclientset.Clientset, resourceMaps map[string]any) (err error) {
	defer func() {
		err = errors.Wrapf(err, upgradeLogPrefix+"upgrade volume engine node ID failed")
	}()

	volumes, err := upgradeutil.ListAndUpdateVolumesInProvidedCache(namespace, lhClient, resourceMaps)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return errors.Wrap(err, "failed to list volumes")
	}

	for _, volume := range volumes {
		engineNodeID := volume.Spec.EngineNodeID
		if engineNodeID == "" {
			continue
		}
		detached := volume.Spec.NodeID == "" && volume.Status.CurrentEngineNodeID == ""
		onNode := volume.Spec.NodeID == engineNodeID &&
			(volume.Status.CurrentEngineNodeID == engineNodeID || volume.Status.CurrentEngineNodeID == "")
		if detached || onNode {
			volume.Spec.EngineNodeID = ""
		}
	}

	if err := updateSettings(namespace, lhClient, kubeClient, resourceMaps); err != nil {
		return err
	}

	return nil
}

func updateSettings(namespace string, lhClient *lhclientset.Clientset, kubeClient clientset.Interface, resourceMaps map[string]interface{}) (err error) {
	defer func() {
		err = errors.Wrapf(err, upgradeLogPrefix+"upgrade settings failed")
	}()

	settingMap, err := upgradeutil.ListAndUpdateSettingsInProvidedCache(namespace, lhClient, resourceMaps)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return errors.Wrapf(err, "failed to list all existing Longhorn settings during the settings upgrade")
	}

	pairs := [][2]types.SettingName{
		{
			types.SettingNameTaintToleration,
			types.SettingNameCSISidecarComponentTaintToleration,
		},
		{
			types.SettingNameSystemManagedComponentsNodeSelector,
			types.SettingNameSystemManagedCSISidecarComponentsNodeSelector,
		},
	}

	for _, pair := range pairs {
		oldName, newName := string(pair[0]), string(pair[1])
		if _, exists := settingMap[newName]; exists {
			continue
		}
		src, exists := settingMap[oldName]
		if !exists || src.Value == "" {
			continue
		}
		newSetting := &longhorn.Setting{
			ObjectMeta: metav1.ObjectMeta{
				Name:      newName,
				Namespace: namespace,
			},
			Value: src.Value,
		}
		created, err := lhClient.LonghornV1beta2().Settings(namespace).Create(context.TODO(), newSetting, metav1.CreateOptions{})
		if err != nil && !apierrors.IsAlreadyExists(err) {
			return errors.Wrapf(err, "failed to create setting %s", newName)
		}
		if created != nil {
			settingMap[newName] = created
		}
	}

	return nil
}

// upgradeBackingImageManager annotates existing running BIM pods with their disk's current
// Ready transition timestamp, so adding the recovery check does not restart healthy pods.
func upgradeBackingImageManager(namespace string, lhClient *lhclientset.Clientset, kubeClient clientset.Interface, resourceMaps map[string]any) (err error) {
	defer func() {
		err = errors.Wrapf(err, upgradeLogPrefix+"upgrade backing image manager pods failed")
	}()

	bims, err := upgradeutil.ListAndUpdateBackingImageManagersInProvidedCache(namespace, lhClient, resourceMaps)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return errors.Wrap(err, "failed to list backing image managers")
	}
	nodes, err := upgradeutil.ListAndUpdateNodesInProvidedCache(namespace, lhClient, resourceMaps)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return errors.Wrap(err, "failed to list nodes")
	}

	annotationKey := types.GetLonghornLabelKey(types.BackingImageManagerStartedAtAnnotationKeySuffix)
	for _, bim := range bims {
		node := nodes[bim.Spec.NodeID]
		if node == nil || bim.Spec.DiskUUID == "" {
			continue
		}
		var diskStatus *longhorn.DiskStatus
		for diskName, status := range node.Status.DiskStatus {
			diskSpec, exists := node.Spec.Disks[diskName]
			if status != nil && status.DiskUUID == bim.Spec.DiskUUID && exists && diskSpec.Path == bim.Spec.DiskPath {
				diskStatus = status
				break
			}
		}
		if diskStatus == nil {
			continue
		}

		pod, err := kubeClient.CoreV1().Pods(namespace).Get(context.TODO(), bim.Name, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return errors.Wrapf(err, "failed to get backing image manager pod %v", bim.Name)
		}
		if pod.Status.Phase != corev1.PodRunning || pod.DeletionTimestamp != nil || pod.Spec.NodeName != bim.Spec.NodeID {
			continue
		}
		// Preserve even a stale value: a retry must not mask a later disk recovery.
		if _, exists := pod.Annotations[annotationKey]; exists {
			continue
		}
		if pod.Annotations == nil {
			pod.Annotations = map[string]string{}
		}
		// Missing Ready conditions intentionally produce an empty annotation; a later
		// non-empty Ready timestamp still triggers the controller's normal pod replacement.
		pod.Annotations[annotationKey] = types.GetCondition(diskStatus.Conditions, longhorn.DiskConditionTypeReady).LastTransitionTime
		if _, err := kubeClient.CoreV1().Pods(namespace).Update(context.TODO(), pod, metav1.UpdateOptions{}); err != nil && !apierrors.IsNotFound(err) {
			return errors.Wrapf(err, "failed to annotate backing image manager pod %v", bim.Name)
		}
	}

	return nil
}

func upgradeDefaultDataPathSetting(namespace string, lhclient *lhclientset.Clientset, resourceMaps map[string]any) (err error) {
	defer func() {
		err = errors.Wrapf(err, upgradeLogPrefix+"upgrade default data path setting failed")
	}()

	settingMap, err := upgradeutil.ListAndUpdateSettingsInProvidedCache(namespace, lhclient, resourceMaps)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return errors.Wrap(err, "failed to list Longhorn settings")
	}

	setting, ok := settingMap[string(types.SettingNameDefaultDataPath)]
	if !ok {
		return nil
	}

	value, err := types.ConvertDefaultDataPathSingleValue(setting.Value)
	if err != nil {
		return err
	}

	setting.Value = value
	return nil
}

func UpgradeResourcesStatus(namespace string, lhClient *lhclientset.Clientset, kubeClient *clientset.Clientset, resourceMaps map[string]interface{}) error {
	if resourceMaps == nil {
		return errors.New("resourceMaps cannot be nil")
	}

	if err := updateExportBackingImageSnapshotsStatus(namespace, lhClient, resourceMaps); err != nil {
		return err
	}

	return nil
}

// updateExportBackingImageSnapshotsStatus marks the snapshots created for backing image exporting as
// system-generated. Both the Engine status and the Snapshot status are corrected; otherwise the snapshot
// controller would restore the stale value from the Engine status for detached volumes.
func updateExportBackingImageSnapshotsStatus(namespace string, lhClient *lhclientset.Clientset, resourceMaps map[string]interface{}) (err error) {
	defer func() {
		err = errors.Wrapf(err, upgradeLogPrefix+"upgrade export backing image snapshots status failed")
	}()

	exportLabelKey := types.GetLonghornLabelKey(types.LonghornLabelSnapshotForExportingBackingImage)

	engineMap, err := upgradeutil.ListAndUpdateEnginesInProvidedCache(namespace, lhClient, resourceMaps)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return errors.Wrapf(err, "failed to list all existing Longhorn engines during the snapshots upgrade")
	}
	for _, engine := range engineMap {
		for _, snapshotInfo := range engine.Status.Snapshots {
			if snapshotInfo == nil {
				continue
			}
			if _, ok := snapshotInfo.Labels[exportLabelKey]; ok {
				snapshotInfo.UserCreated = false
			}
		}
	}

	snapshotMap, err := upgradeutil.ListAndUpdateSnapshotsInProvidedCache(namespace, lhClient, resourceMaps)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return errors.Wrapf(err, "failed to list all existing Longhorn snapshots during the snapshots upgrade")
	}
	for _, snapshot := range snapshotMap {
		if _, ok := snapshot.Status.Labels[exportLabelKey]; ok {
			snapshot.Status.UserCreated = false
		}
	}

	return nil
}
