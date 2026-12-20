package snapshothook

import (
	"fmt"
	"slices"

	"github.com/cockroachdb/errors"

	"k8s.io/apimachinery/pkg/labels"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

// PolicyNamespacedName renders the policy as namespace/name.
func PolicyNamespacedName(policy *longhorn.VolumeHookPolicy) string {
	return policy.Namespace + "/" + policy.Name
}

// PolicyCoversPVC reports whether a volume hook policy covers a PVC.
func PolicyCoversPVC(policy *longhorn.VolumeHookPolicy, pvc *corev1.PersistentVolumeClaim) (bool, error) {
	if policy.Namespace != pvc.Namespace {
		return false, nil
	}
	if len(policy.Spec.PVCNames) > 0 {
		return slices.Contains(policy.Spec.PVCNames, pvc.Name), nil
	}
	if policy.Spec.PVCSelector == nil {
		return false, fmt.Errorf("volume hook policy %v has neither pvcSelector nor pvcNames", PolicyNamespacedName(policy))
	}
	selector, err := metav1.LabelSelectorAsSelector(policy.Spec.PVCSelector)
	if err != nil {
		return false, errors.Wrapf(err, "volume hook policy %v has an invalid pvcSelector", PolicyNamespacedName(policy))
	}
	return selector.Matches(labels.Set(pvc.Labels)), nil
}

// PolicyRef builds the hookPolicyRef that admission records on a
// SnapshotGroup member for a resolved policy.
func PolicyRef(policy *longhorn.VolumeHookPolicy) *longhorn.VolumeHookPolicyRef {
	return &longhorn.VolumeHookPolicyRef{
		Namespace:  policy.Namespace,
		Name:       policy.Name,
		UID:        policy.UID,
		Generation: policy.Generation,
	}
}

// PolicyRefNamespacedName renders a recorded policy reference as namespace/name, or
// "none" when unset.
func PolicyRefNamespacedName(ref *longhorn.VolumeHookPolicyRef) string {
	if ref == nil {
		return "none"
	}
	return ref.Namespace + "/" + ref.Name
}

// PVCRefNamespacedName renders a recorded claim as namespace/name, or "" when unset.
func PVCRefNamespacedName(ref *longhorn.PVCRef) string {
	if ref == nil {
		return ""
	}
	return ref.Namespace + "/" + ref.Name
}
