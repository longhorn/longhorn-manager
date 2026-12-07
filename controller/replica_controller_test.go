package controller

import (
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"

	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/kubernetes/scheme"

	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
)

func newTestReplicaController(t *testing.T) (*ReplicaController, *datastore.DataStore, *util.InformerFactories) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, 0)
	ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)

	rc, err := NewReplicaController(logrus.StandardLogger(), ds, scheme.Scheme, kubeClient, TestNamespace, TestNode1)
	require.NoError(t, err)
	return rc, ds, informerFactories
}

func newDeletingReplica(dataEngine longhorn.DataEngineType, instanceManagerName string) *longhorn.Replica {
	now := metav1.NewTime(time.Now())
	return &longhorn.Replica{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "test-replica-1",
			Namespace:         TestNamespace,
			DeletionTimestamp: &now,
		},
		Spec: longhorn.ReplicaSpec{
			InstanceSpec: longhorn.InstanceSpec{
				VolumeName: "test-volume-1",
				NodeID:     TestNode1,
				DataEngine: dataEngine,
			},
			DiskID: "disk-uuid-1",
		},
		Status: longhorn.ReplicaStatus{
			InstanceStatus: longhorn.InstanceStatus{
				InstanceManagerName: instanceManagerName,
			},
		},
	}
}

// TestDeleteInstanceKeepsLocalReplicaUntilCleanupConfirmed pins the LV leak
// fix: for a local replica being deleted, DeleteInstance is the only thing
// that removes the LV from the volume group, so as long as the replica's
// node exists, the call must fail (keeping the finalizer) instead of
// skipping the deletion when no running instance manager can confirm it.
func TestDeleteInstanceKeepsLocalReplicaUntilCleanupConfirmed(t *testing.T) {
	node := &longhorn.Node{ObjectMeta: metav1.ObjectMeta{Name: TestNode1, Namespace: TestNamespace}}

	t.Run("no instance manager found", func(t *testing.T) {
		rc, _, factories := newTestReplicaController(t)
		require.NoError(t, factories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer().Add(node))

		err := rc.DeleteInstance(newDeletingReplica(longhorn.DataEngineTypeLocal, ""))
		require.Error(t, err, "the finalizer must be kept while no instance manager can remove the LV")
	})

	t.Run("recorded instance manager gone", func(t *testing.T) {
		rc, _, factories := newTestReplicaController(t)
		require.NoError(t, factories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer().Add(node))

		err := rc.DeleteInstance(newDeletingReplica(longhorn.DataEngineTypeLocal, "instance-manager-gone"))
		require.Error(t, err, "the finalizer must be kept while the node's instance manager cannot take over the cleanup")
	})

	t.Run("instance manager not running", func(t *testing.T) {
		rc, _, factories := newTestReplicaController(t)
		require.NoError(t, factories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer().Add(node))
		im := &longhorn.InstanceManager{
			ObjectMeta: metav1.ObjectMeta{Name: "instance-manager-1", Namespace: TestNamespace},
			Spec:       longhorn.InstanceManagerSpec{NodeID: TestNode1, DataEngine: longhorn.DataEngineTypeLocal},
			Status:     longhorn.InstanceManagerStatus{CurrentState: longhorn.InstanceManagerStateStopped},
		}
		require.NoError(t, factories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer().Add(im))

		err := rc.DeleteInstance(newDeletingReplica(longhorn.DataEngineTypeLocal, "instance-manager-1"))
		require.Error(t, err, "the finalizer must be kept until a running instance manager confirms the LV removal")
	})

	t.Run("node gone", func(t *testing.T) {
		// A deleted node took the LV away with its volume group, so there
		// is nothing left to wait for.
		rc, _, _ := newTestReplicaController(t)

		err := rc.DeleteInstance(newDeletingReplica(longhorn.DataEngineTypeLocal, "instance-manager-gone"))
		require.NoError(t, err)
	})

	t.Run("v1 replica skips as before", func(t *testing.T) {
		// v1 cleans up its data directory itself, so the best-effort skip
		// stays.
		rc, _, factories := newTestReplicaController(t)
		require.NoError(t, factories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer().Add(node))

		err := rc.DeleteInstance(newDeletingReplica(longhorn.DataEngineTypeV1, ""))
		require.NoError(t, err)
	})
}
