package v1131to1132

import (
	"github.com/cockroachdb/errors"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	clientset "k8s.io/client-go/kubernetes"

	lhclientset "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned"
	upgradeutil "github.com/longhorn/longhorn-manager/upgrade/util"
)

const (
	upgradeLogPrefix = "upgrade from v1.13.1 to v1.13.2: "
)

func UpgradeResources(namespace string, lhClient *lhclientset.Clientset, kubeClient clientset.Interface, resourceMaps map[string]any) error {
	if resourceMaps == nil {
		return errors.New("resourceMaps cannot be nil")
	}

	if err := upgradeVolumeEngineNodeID(namespace, lhClient, resourceMaps); err != nil {
		return err
	}

	return nil
}

// upgradeVolumeEngineNodeID clears the spec.engineNodeID that a v2 instance
// manager live upgrade before v1.13.2 leaves on a volume, so the engine follows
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

	return nil
}
