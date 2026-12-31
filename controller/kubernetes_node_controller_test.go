package controller

import (
	"github.com/sirupsen/logrus"

	. "gopkg.in/check.v1"

	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/record"

	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
)

func (s *TestSuite) TestSyncDefaultDisksSkipsBlockDisksOnInitiatorOnlyNode(c *C) {
	for name, tc := range map[string]struct {
		initiatorOnly bool
		expectedDisks int
	}{
		"full node gets the default block disk":            {expectedDisks: 1},
		"initiator-only node skips the default block disk": {initiatorOnly: true},
	} {
		c.Logf("testing %v", name)
		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, 0)
		ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)
		c.Assert(ds.SettingInformer.GetStore().Add(&longhorn.Setting{
			ObjectMeta: metav1.ObjectMeta{Name: string(types.SettingNameCreateDefaultDiskLabeledNodes), Namespace: TestNamespace},
			Value:      "true",
		}), IsNil)

		kubeNode := newV2EngineNodeTestKubeNode(TestNode1, map[string]string{types.NodeCreateDefaultDiskLabelKey: types.NodeCreateDefaultDiskLabelValueConfig})
		if tc.initiatorOnly {
			kubeNode.Labels[types.NodeV2DataEngineInitiatorOnlyLabelKey] = types.NodeV2DataEngineInitiatorOnlyLabelTrue
		}
		kubeNode.Annotations = map[string]string{types.KubeNodeDefaultDiskConfigAnnotationKey: `[{"path":"/dev/nvme1n1","diskType":"block","allowScheduling":true}]`}
		c.Assert(ds.KubeNodeInformer.GetStore().Add(kubeNode), IsNil)

		knc := &KubernetesNodeController{baseController: newBaseController("test-kubernetes-node", logrus.StandardLogger()), ds: ds}
		node := &longhorn.Node{ObjectMeta: metav1.ObjectMeta{Name: TestNode1, Namespace: TestNamespace}}
		c.Assert(knc.syncDefaultDisks(node), IsNil)
		c.Assert(node.Spec.Disks, HasLen, tc.expectedDisks)
	}
}

func (s *TestSuite) TestSyncV2InitiatorOnlyCondition(c *C) {
	initiatorOnly := map[string]string{types.NodeV2DataEngineInitiatorOnlyLabelKey: types.NodeV2DataEngineInitiatorOnlyLabelTrue}
	vol := newVolume(TestVolumeName, 1)
	vol.Spec.DataEngine = longhorn.DataEngineTypeV2

	for name, tc := range map[string]struct {
		labels         map[string]string
		blockDisk      bool
		v2Replica      bool
		expectedStatus longhorn.ConditionStatus
		expectedReason string
	}{
		"unlabeled node has no condition":     {},
		"labeled node without targets":        {labels: initiatorOnly, expectedStatus: longhorn.ConditionStatusTrue},
		"labeled node with a block disk":      {labels: initiatorOnly, blockDisk: true, expectedStatus: longhorn.ConditionStatusFalse, expectedReason: string(longhorn.NodeConditionReasonV2TargetsRemaining)},
		"labeled node with a v2 replica left": {labels: initiatorOnly, v2Replica: true, expectedStatus: longhorn.ConditionStatusFalse, expectedReason: string(longhorn.NodeConditionReasonV2TargetsRemaining)},
	} {
		c.Logf("testing %v", name)
		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, 0)
		ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)
		if tc.v2Replica {
			r := newV2EngineNodeTestReplica(vol, TestNode1, true)
			c.Assert(informerFactories.LhInformerFactory.Longhorn().V1beta2().Replicas().Informer().GetIndexer().Add(r), IsNil)
		}

		nc := &NodeController{baseController: newBaseController("test-node", logrus.StandardLogger()), ds: ds, eventRecorder: record.NewFakeRecorder(10)}
		node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
		if tc.blockDisk {
			node.Spec.Disks["block"] = longhorn.DiskSpec{Type: longhorn.DiskTypeBlock, Path: "/dev/nvme1n1"}
		}
		kubeNode := newV2EngineNodeTestKubeNode(TestNode1, tc.labels)

		node.Status.Conditions = types.SetCondition(node.Status.Conditions, longhorn.NodeConditionTypeV2InitiatorOnly, longhorn.ConditionStatusTrue, "", "")

		c.Assert(nc.syncV2InitiatorOnlyCondition(node, kubeNode), IsNil)
		if tc.expectedStatus == "" {
			for _, condition := range node.Status.Conditions {
				c.Assert(condition.Type, Not(Equals), longhorn.NodeConditionTypeV2InitiatorOnly)
			}
			continue
		}
		condition := types.GetCondition(node.Status.Conditions, longhorn.NodeConditionTypeV2InitiatorOnly)
		c.Assert(condition.Status, Equals, tc.expectedStatus)
		c.Assert(condition.Reason, Equals, tc.expectedReason)
	}
}
