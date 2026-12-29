package controller

import (
	. "gopkg.in/check.v1"

	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/kubernetes/pkg/controller"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
)

func (s *TestSuite) TestIsControllerResponsibleFor(c *C) {
	const (
		up1     = "node-up-1"
		up2     = "node-up-2"
		down1   = "node-down-1"
		down2   = "node-down-2"
		deleted = "node-deleted"

		managerMissing = "node-manager-missing"
		managerDown    = "node-manager-down"
	)

	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
	nodeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()
	ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)

	for _, node := range []*longhorn.Node{
		newNode(up1, TestNamespace, true, longhorn.ConditionStatusTrue, ""),
		newNode(up2, TestNamespace, true, longhorn.ConditionStatusTrue, ""),
		newNode(down1, TestNamespace, true, longhorn.ConditionStatusFalse, string(longhorn.NodeConditionReasonKubernetesNodeNotReady)),
		newNode(down2, TestNamespace, true, longhorn.ConditionStatusFalse, string(longhorn.NodeConditionReasonKubernetesNodeNotReady)),
		newNode(managerMissing, TestNamespace, true, longhorn.ConditionStatusFalse, string(longhorn.NodeConditionReasonManagerPodMissing)),
		newNode(managerDown, TestNamespace, true, longhorn.ConditionStatusFalse, string(longhorn.NodeConditionReasonManagerPodDown)),
	} {
		c.Assert(nodeIndexer.Add(node), IsNil)
	}

	testCases := map[string]struct {
		controllerID string
		preferred    string
		current      string
		expected     bool
	}{
		"node down: an available node takes over":                       {up1, down1, down1, true},
		"node down: the down node does not reclaim":                     {down1, down1, up1, false},
		"node down: the interim owner keeps the object":                 {up1, down1, up1, true},
		"node down: other nodes leave the interim owner alone":          {up2, down1, up1, false},
		"node recovered: the preferred owner reclaims":                  {up1, up1, up2, true},
		"node recovered: the interim owner lets go":                     {up2, up1, up2, false},
		"new object: an available node adopts it":                       {up1, "", "", true},
		"new object: a down node does not adopt it":                     {down1, "", "", false},
		"all nodes down: the current owner keeps its object":            {down1, down1, down1, true},
		"all nodes down: the current owner keeps an object of no node":  {down1, "", down1, true},
		"all nodes down: a down node does not take over from another":   {down2, down1, down1, false},
		"node deleted: the manager left on it does not reclaim":         {deleted, deleted, up1, false},
		"node deleted: an available node takes over":                    {up1, deleted, deleted, true},
		"manager pod missing: the preferred owner does not reclaim":     {managerMissing, managerMissing, up1, false},
		"manager pod down: the node still counts as available":          {managerDown, managerDown, up1, true},
		"healthy cluster: the preferred owner keeps its object":         {up1, up1, up1, true},
		"healthy cluster: other nodes do not steal from the owner node": {up2, up1, up1, false},
	}
	for name, tc := range testCases {
		got := isControllerResponsibleFor(tc.controllerID, ds, "test-object", tc.preferred, tc.current)
		c.Assert(got, Equals, tc.expected, Commentf("test case: %s", name))
	}
}

// For v2 objects attached to a node that went down, the volume, engine and
// replica controllers must pass on the decision of isControllerResponsibleFor:
// an available node takes over and the down node does not reclaim.
func (s *TestSuite) TestNodeDownOwnershipOfAttachedV2Objects(c *C) {
	const (
		up   = "node-up"
		down = "node-down"
	)

	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
	ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)

	nodeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()
	c.Assert(nodeIndexer.Add(newNode(up, TestNamespace, true, longhorn.ConditionStatusTrue, "")), IsNil)
	c.Assert(nodeIndexer.Add(newNode(down, TestNamespace, true, longhorn.ConditionStatusFalse, string(longhorn.NodeConditionReasonKubernetesNodeNotReady))), IsNil)
	kubeNodeIndexer := informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer()
	for _, name := range []string{up, down} {
		c.Assert(kubeNodeIndexer.Add(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}), IsNil)
	}

	responsible := map[string]func(controllerID, ownerID string) (bool, error){
		"volume": func(controllerID, ownerID string) (bool, error) {
			v := &longhorn.Volume{ObjectMeta: metav1.ObjectMeta{Name: TestVolumeName, Namespace: TestNamespace}}
			v.Spec.DataEngine = longhorn.DataEngineTypeV2
			v.Spec.NodeID = down
			v.Status.OwnerID = ownerID
			return (&VolumeController{controllerID: controllerID, ds: ds}).isResponsibleFor(v, TestEngineImage)
		},
		"engine": func(controllerID, ownerID string) (bool, error) {
			e := &longhorn.Engine{ObjectMeta: metav1.ObjectMeta{Name: TestVolumeName + "-e-0", Namespace: TestNamespace}}
			e.Spec.DataEngine = longhorn.DataEngineTypeV2
			e.Spec.VolumeName = TestVolumeName
			e.Spec.NodeID = down
			e.Status.CurrentImage = TestEngineImage
			e.Status.OwnerID = ownerID
			return (&EngineController{controllerID: controllerID, ds: ds}).isResponsibleFor(e, TestEngineImage)
		},
		"replica": func(controllerID, ownerID string) (bool, error) {
			r := &longhorn.Replica{ObjectMeta: metav1.ObjectMeta{Name: TestVolumeName + "-r-0", Namespace: TestNamespace}}
			r.Spec.DataEngine = longhorn.DataEngineTypeV2
			r.Spec.VolumeName = TestVolumeName
			r.Spec.NodeID = down
			r.Status.OwnerID = ownerID
			return (&ReplicaController{controllerID: controllerID, ds: ds}).isResponsibleFor(r)
		},
	}
	testCases := []struct {
		controllerID string
		ownerID      string
		expected     bool
	}{
		{up, down, true},   // takes over
		{up, up, true},     // keeps
		{down, up, false},  // does not reclaim
		{down, down, true}, // keeps until taken over
	}
	for kind, isResponsible := range responsible {
		for _, tc := range testCases {
			got, err := isResponsible(tc.controllerID, tc.ownerID)
			c.Assert(err, IsNil)
			c.Assert(got, Equals, tc.expected, Commentf("%s: controller %s, owner %s", kind, tc.controllerID, tc.ownerID))
		}
	}
}
