package controller

import (
	"sort"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"k8s.io/client-go/kubernetes/fake"

	corev1 "k8s.io/api/core/v1"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
)

func TestListNodesAbleToRunVolumeOnInitiatorOnlyNode(t *testing.T) {
	const (
		compute = "compute"
		storage = "storage"
	)
	testCases := []struct {
		name         string
		dataEngine   longhorn.DataEngineType
		dataLocality longhorn.DataLocality
		replicaNode  string
		// attachedNode is the node the volume is attached to, which is initiator-only here.
		attachedNode string
		expected     []string
	}{
		{name: "best-effort without a replica", dataEngine: longhorn.DataEngineTypeV2, dataLocality: longhorn.DataLocalityBestEffort, expected: []string{storage}},
		{name: "strict-local without a replica", dataEngine: longhorn.DataEngineTypeV2, dataLocality: longhorn.DataLocalityStrictLocal, expected: []string{storage}},
		{name: "best-effort with its replica on an initiator-only node", dataEngine: longhorn.DataEngineTypeV2, dataLocality: longhorn.DataLocalityBestEffort, replicaNode: compute, expected: []string{storage}},
		{name: "best-effort with a replica on a target node", dataEngine: longhorn.DataEngineTypeV2, dataLocality: longhorn.DataLocalityBestEffort, replicaNode: storage, expected: []string{compute, storage}},
		// Labeled after the volume attached there: the ticket that holds the volume must stay.
		{name: "best-effort attached to the initiator-only node of its replica", dataEngine: longhorn.DataEngineTypeV2, dataLocality: longhorn.DataLocalityBestEffort, replicaNode: compute, attachedNode: compute, expected: []string{compute, storage}},
		{name: "data locality disabled without a replica", dataEngine: longhorn.DataEngineTypeV2, dataLocality: longhorn.DataLocalityDisabled, expected: []string{compute, storage}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
			lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
			extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
			informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, 0)
			ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)

			require.NoError(t, ds.KubeNodeInformer.GetStore().Add(&corev1.Node{ObjectMeta: metav1.ObjectMeta{
				Name: compute, Labels: map[string]string{types.NodeV2DataEngineInitiatorOnlyLabelKey: types.NodeV2DataEngineInitiatorOnlyLabelTrue},
			}}))
			require.NoError(t, ds.KubeNodeInformer.GetStore().Add(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: storage}}))
			for _, nodeID := range []string{compute, storage} {
				require.NoError(t, ds.NodeInformer.GetStore().Add(&longhorn.Node{ObjectMeta: metav1.ObjectMeta{Name: nodeID, Namespace: TestNamespace}}))
				im := newInstanceManager("im-"+nodeID, longhorn.InstanceManagerStateRunning, nodeID, nodeID, TestIP1, nil, nil, nil, tc.dataEngine, TestInstanceManagerImage, false)
				require.NoError(t, ds.InstanceManagerInformer.GetStore().Add(im))
			}

			vol := &longhorn.Volume{
				ObjectMeta: metav1.ObjectMeta{Name: TestVolumeName, Namespace: TestNamespace},
				Spec:       longhorn.VolumeSpec{DataEngine: tc.dataEngine, DataLocality: tc.dataLocality, NodeID: tc.attachedNode},
			}
			replica := &longhorn.Replica{ObjectMeta: metav1.ObjectMeta{Name: TestVolumeName + "-r", Namespace: TestNamespace, Labels: types.GetVolumeLabels(vol.Name)}}
			replica.Spec.NodeID = tc.replicaNode
			require.NoError(t, ds.ReplicaInformer.GetStore().Add(replica))

			nodes, err := listNodesAbleToRunVolume(ds, vol)
			require.NoError(t, err)
			names := make([]string, 0, len(nodes))
			for name := range nodes {
				names = append(names, name)
			}
			sort.Strings(names)
			assert.Equal(t, tc.expected, names)
		})
	}
}
