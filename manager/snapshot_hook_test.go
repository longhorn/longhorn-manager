package manager

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/record"

	corev1 "k8s.io/api/core/v1"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
)

// TestCreateSnapshotWarnsWhenHookPolicyBypassed covers the engine-direct
// snapshot path, which never creates a Snapshot CR with createSnapshot set
// and so never reaches the snapshot controller's warning. The manager must
// warn on the volume itself when a policy covers it, and stay quiet when no
// policy does or when the snapshot belongs to a SnapshotGroup.
func TestCreateSnapshotWarnsWhenHookPolicyBypassed(t *testing.T) {
	datastore.SkipListerCheck = true

	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories("longhorn-system", kubeClient, lhClient, 0)
	ds := datastore.NewDataStoreForGlobal("longhorn-system", lhClient, kubeClient, extensionsClient, informerFactories)

	pvcIndexer := informerFactories.KubeInformerFactory.Core().V1().PersistentVolumeClaims().Informer().GetIndexer()
	require.NoError(t, pvcIndexer.Add(&corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: "app", Name: "mongo-data", Labels: map[string]string{"app": "mongo"}}}))
	require.NoError(t, pvcIndexer.Add(&corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: "app", Name: "plain-data"}}))
	policyIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().VolumeHookPolicies().Informer().GetIndexer()
	require.NoError(t, policyIndexer.Add(&longhorn.VolumeHookPolicy{
		ObjectMeta: metav1.ObjectMeta{Namespace: "app", Name: "mongo"},
		Spec: longhorn.VolumeHookPolicySpec{
			PVCSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "mongo"}},
			Hooks:       []longhorn.VolumeHookPolicyHook{{}},
		},
	}))

	volumeBoundTo := func(pvcName string) *longhorn.Volume {
		return &longhorn.Volume{
			ObjectMeta: metav1.ObjectMeta{Name: "vol-" + pvcName, Namespace: "longhorn-system"},
			Status:     longhorn.VolumeStatus{KubernetesStatus: longhorn.KubernetesStatus{Namespace: "app", PVCName: pvcName}},
		}
	}
	groupLabels := map[string]string{types.GetLonghornLabelKey(types.LonghornLabelSnapshotGroup): "group-a"}

	cases := []struct {
		name      string
		volume    *longhorn.Volume
		labels    map[string]string
		wantEvent bool
	}{
		{"covered volume warns", volumeBoundTo("mongo-data"), nil, true},
		{"uncovered volume stays quiet", volumeBoundTo("plain-data"), nil, false},
		{"snapshot group member stays quiet", volumeBoundTo("mongo-data"), groupLabels, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			recorder := record.NewFakeRecorder(10)
			m := NewVolumeManager("test-node", ds, util.NewAtomicCounter(), nil, recorder)

			m.warnIfHookPolicyBypassed(tc.volume, "snap-1", tc.labels)

			select {
			case event := <-recorder.Events:
				require.True(t, tc.wantEvent, "unexpected event: %s", event)
				assert.Contains(t, event, "Warning")
				assert.Contains(t, event, "HookPolicyBypassed")
				assert.Contains(t, event, "snap-1")
				assert.Contains(t, event, "app/mongo")
			default:
				assert.False(t, tc.wantEvent, "expected a HookPolicyBypassed event")
			}
		})
	}
}
