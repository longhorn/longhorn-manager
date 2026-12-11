package snapshothook

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

func TestPolicyCoversPVC(t *testing.T) {
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Namespace: "app", Name: "data", Labels: map[string]string{"app": "mongo"},
	}}
	byName := longhorn.VolumeHookPolicySpec{PVCNames: []string{"data"}}
	byLabel := longhorn.VolumeHookPolicySpec{PVCSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "mongo"}}}

	cases := []struct {
		name      string
		namespace string
		spec      longhorn.VolumeHookPolicySpec
		covers    bool
		wantErr   bool
	}{
		{name: "name listed", namespace: "app", spec: byName, covers: true},
		{name: "name not listed", namespace: "app", spec: longhorn.VolumeHookPolicySpec{PVCNames: []string{"logs"}}},
		{name: "labels match", namespace: "app", spec: byLabel, covers: true},
		{name: "labels do not match", namespace: "app", spec: longhorn.VolumeHookPolicySpec{PVCSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "redis"}}}},
		{name: "name listed in another namespace", namespace: "other", spec: byName},
		{name: "labels match in another namespace", namespace: "other", spec: byLabel},
		{name: "neither pvcNames nor pvcSelector", namespace: "app", wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			policy := &longhorn.VolumeHookPolicy{ObjectMeta: metav1.ObjectMeta{Namespace: tc.namespace, Name: "mongo"}, Spec: tc.spec}
			covers, err := PolicyCoversPVC(policy, pvc)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.covers, covers)
		})
	}
}

func TestPolicyRef(t *testing.T) {
	policy := &longhorn.VolumeHookPolicy{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "mongo", UID: "uid-mongo", Generation: 4}}
	assert.Equal(t, "default/mongo", PolicyNamespacedName(policy))

	ref := PolicyRef(policy)
	assert.Equal(t, &longhorn.VolumeHookPolicyRef{Namespace: "default", Name: "mongo", UID: "uid-mongo", Generation: 4}, ref)
	assert.Equal(t, "default/mongo", PolicyRefNamespacedName(ref))
	assert.Equal(t, "none", PolicyRefNamespacedName(nil))

	assert.Equal(t, "app/data", PVCRefNamespacedName(&longhorn.PVCRef{Namespace: "app", Name: "data"}))
	assert.Equal(t, "", PVCRefNamespacedName(nil))
}
