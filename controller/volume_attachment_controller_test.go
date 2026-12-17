package controller

import (
	"context"
	"fmt"
	"strings"

	"github.com/sirupsen/logrus"

	. "gopkg.in/check.v1"

	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/kubernetes/scheme"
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

type volumeAttachmentTestCase struct {
	volAttachment *longhorn.VolumeAttachment
	vol           *longhorn.Volume
	nodes         []*longhorn.Node
	kubeNodes     []*corev1.Node
	engines       []*longhorn.Engine
	replicas      []*longhorn.Replica

	expectedVolAttachment *longhorn.VolumeAttachment
	expectedVol           *longhorn.Volume
}

func (tc *volumeAttachmentTestCase) copyCurrentToExpect() {
	tc.expectedVolAttachment = tc.volAttachment.DeepCopy()
	tc.expectedVol = tc.vol.DeepCopy()
}

func (s *TestSuite) TestVolumeAttachmentLifeCycle(c *C) {
	var tc *volumeAttachmentTestCase
	testCases := map[string]*volumeAttachmentTestCase{}

	///////////////////////////////////////////////////////////////////
	tc = generateVolumeAttachmentTestCaseTemplate(TestVolumeName)
	tc.volAttachment.Spec.AttachmentTickets = map[string]*longhorn.AttachmentTicket{
		"attachment-01": &longhorn.AttachmentTicket{
			ID:         "attachment-01",
			Type:       longhorn.AttacherTypeCSIAttacher,
			NodeID:     TestNode1,
			Parameters: map[string]string{},
			Generation: 0,
		},
	}
	tc.vol.Status.OwnerID = TestNode1
	tc.vol.Status.State = longhorn.VolumeStateDetached
	tc.copyCurrentToExpect()
	tc.expectedVolAttachment.Status.AttachmentTicketStatuses = map[string]*longhorn.AttachmentTicketStatus{
		"attachment-01": &longhorn.AttachmentTicketStatus{
			ID:        "attachment-01",
			Satisfied: false,
			Conditions: types.SetConditionWithoutTimestamp([]longhorn.Condition{},
				longhorn.AttachmentStatusConditionTypeSatisfied, longhorn.ConditionStatusFalse, "", ""),
			Generation: 0,
		},
	}
	tc.expectedVol.Spec.NodeID = TestNode1
	testCases["test case 1: attach: basic"] = tc
	///////////////////////////////////////////////////////////////////

	///////////////////////////////////////////////////////////////////
	newV2AttachTestCase := func(attachNode string, replicaNodes ...string) *volumeAttachmentTestCase {
		tc := generateVolumeAttachmentTestCaseTemplate(TestVolumeName)
		tc.vol.Spec.DataEngine = longhorn.DataEngineTypeV2
		tc.vol.Status.OwnerID = TestNode1
		tc.vol.Status.State = longhorn.VolumeStateDetached
		tc.volAttachment.Spec.AttachmentTickets = map[string]*longhorn.AttachmentTicket{
			"attachment-01": {ID: "attachment-01", Type: longhorn.AttacherTypeCSIAttacher, NodeID: attachNode, Parameters: map[string]string{}},
		}
		tc.nodes = []*longhorn.Node{
			newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, ""),
			newNode(TestNode2, TestNamespace, true, longhorn.ConditionStatusTrue, ""),
		}
		tc.kubeNodes = []*corev1.Node{
			newV2EngineNodeTestKubeNode(TestNode1, map[string]string{types.NodeV2DataEngineInitiatorOnlyLabelKey: types.NodeV2DataEngineInitiatorOnlyLabelTrue}),
			newV2EngineNodeTestKubeNode(TestNode2, nil),
		}
		for _, nodeID := range replicaNodes {
			tc.replicas = append(tc.replicas, newV2EngineNodeTestReplica(tc.vol, nodeID, true))
		}
		return tc
	}
	unsatisfied := map[string]*longhorn.AttachmentTicketStatus{
		"attachment-01": {
			ID: "attachment-01",
			Conditions: types.SetConditionWithoutTimestamp([]longhorn.Condition{},
				longhorn.AttachmentStatusConditionTypeSatisfied, longhorn.ConditionStatusFalse, "", ""),
		},
	}

	tc = newV2AttachTestCase(TestNode1, TestNode2)
	tc.copyCurrentToExpect()
	tc.expectedVolAttachment.Status.AttachmentTicketStatuses = unsatisfied
	tc.expectedVol.Spec.NodeID = TestNode1
	tc.expectedVol.Spec.EngineNodeID = TestNode2
	testCases["attach v2 to initiator-only node: engine goes to the replica node"] = tc

	tc = newV2AttachTestCase(TestNode1)
	tc.copyCurrentToExpect()
	tc.expectedVolAttachment.Status.AttachmentTicketStatuses = unsatisfied
	testCases["attach v2 to initiator-only node: wait for a replica"] = tc

	tc = newV2AttachTestCase(TestNode2, TestNode2)
	tc.vol.Spec.EngineNodeID = TestNode1
	tc.copyCurrentToExpect()
	tc.expectedVolAttachment.Status.AttachmentTicketStatuses = unsatisfied
	tc.expectedVol.Spec.NodeID = TestNode2
	tc.expectedVol.Spec.EngineNodeID = ""
	testCases["attach v2 to full node: clear engine node left by an earlier attachment"] = tc
	///////////////////////////////////////////////////////////////////

	///////////////////////////////////////////////////////////////////
	tc = generateVolumeAttachmentTestCaseTemplate(TestVolumeName)
	tc.volAttachment.Spec.AttachmentTickets = map[string]*longhorn.AttachmentTicket{
		"attachment-01": &longhorn.AttachmentTicket{
			ID:         "attachment-01",
			Type:       longhorn.AttacherTypeSnapshotController,
			NodeID:     TestNode1,
			Parameters: map[string]string{},
			Generation: 0,
		},
		"attachment-02": &longhorn.AttachmentTicket{
			ID:         "attachment-02",
			Type:       longhorn.AttacherTypeCSIAttacher,
			NodeID:     TestNode2,
			Parameters: map[string]string{},
			Generation: 0,
		},
	}
	tc.vol.Status.OwnerID = TestNode1
	tc.vol.Status.State = longhorn.VolumeStateDetached
	tc.copyCurrentToExpect()
	tc.expectedVolAttachment.Status.AttachmentTicketStatuses = map[string]*longhorn.AttachmentTicketStatus{
		"attachment-01": &longhorn.AttachmentTicketStatus{
			ID:        "attachment-01",
			Satisfied: false,
			Conditions: types.SetConditionWithoutTimestamp([]longhorn.Condition{},
				longhorn.AttachmentStatusConditionTypeSatisfied, longhorn.ConditionStatusFalse, "", ""),
			Generation: 0,
		},
		"attachment-02": &longhorn.AttachmentTicketStatus{
			ID:        "attachment-02",
			Satisfied: false,
			Conditions: types.SetConditionWithoutTimestamp([]longhorn.Condition{},
				longhorn.AttachmentStatusConditionTypeSatisfied, longhorn.ConditionStatusFalse, "", ""),
			Generation: 0,
		},
	}
	tc.expectedVol.Spec.NodeID = TestNode2
	testCases["test case 2: attach: multiple attachments"] = tc
	///////////////////////////////////////////////////////////////////

	///////////////////////////////////////////////////////////////////
	tc = generateVolumeAttachmentTestCaseTemplate(TestVolumeName)
	tc.volAttachment.Spec.AttachmentTickets = map[string]*longhorn.AttachmentTicket{
		"attachment-01": &longhorn.AttachmentTicket{
			ID:         "attachment-01",
			Type:       longhorn.AttacherTypeCSIAttacher,
			NodeID:     TestNode1,
			Parameters: map[string]string{},
			Generation: 0,
		},
		"attachment-02": &longhorn.AttachmentTicket{
			ID:         "attachment-02",
			Type:       longhorn.AttacherTypeCSIAttacher,
			NodeID:     TestNode2,
			Parameters: map[string]string{},
			Generation: 0,
		},
	}
	tc.vol.Status.OwnerID = TestNode1
	tc.vol.Status.State = longhorn.VolumeStateDetached
	tc.copyCurrentToExpect()
	tc.expectedVolAttachment.Status.AttachmentTicketStatuses = map[string]*longhorn.AttachmentTicketStatus{
		"attachment-01": &longhorn.AttachmentTicketStatus{
			ID:        "attachment-01",
			Satisfied: false,
			Conditions: types.SetConditionWithoutTimestamp([]longhorn.Condition{},
				longhorn.AttachmentStatusConditionTypeSatisfied, longhorn.ConditionStatusFalse, "", ""),
			Generation: 0,
		},
		"attachment-02": &longhorn.AttachmentTicketStatus{
			ID:        "attachment-02",
			Satisfied: false,
			Conditions: types.SetConditionWithoutTimestamp([]longhorn.Condition{},
				longhorn.AttachmentStatusConditionTypeSatisfied, longhorn.ConditionStatusFalse, "", ""),
			Generation: 0,
		},
	}
	// AD ticket is selected by priority then name.
	// Since tickets has same priority, we pick ticker with shorter name, attachment-01
	tc.expectedVol.Spec.NodeID = TestNode1
	testCases["test case 3: attach: multiple attachments with same priority level"] = tc
	///////////////////////////////////////////////////////////////////

	///////////////////////////////////////////////////////////////////
	tc = generateVolumeAttachmentTestCaseTemplate(TestVolumeName)
	tc.volAttachment.Spec.AttachmentTickets = map[string]*longhorn.AttachmentTicket{
		"attachment-01": &longhorn.AttachmentTicket{
			ID:         "attachment-01",
			Type:       longhorn.AttacherTypeCSIAttacher,
			NodeID:     TestNode1,
			Parameters: map[string]string{},
			Generation: 0,
		},
	}
	tc.vol.Status.OwnerID = TestNode1
	tc.vol.Spec.NodeID = TestNode1
	tc.vol.Status.CurrentNodeID = TestNode1
	tc.vol.Status.State = longhorn.VolumeStateAttached
	tc.copyCurrentToExpect()
	tc.expectedVolAttachment.Status.AttachmentTicketStatuses = map[string]*longhorn.AttachmentTicketStatus{
		"attachment-01": &longhorn.AttachmentTicketStatus{
			ID:        "attachment-01",
			Satisfied: true,
			Conditions: types.SetConditionWithoutTimestamp([]longhorn.Condition{},
				longhorn.AttachmentStatusConditionTypeSatisfied, longhorn.ConditionStatusTrue, "", ""),
			Generation: 0,
		},
	}
	testCases["test case 4: attach: successfully attached case"] = tc
	///////////////////////////////////////////////////////////////////

	///////////////////////////////////////////////////////////////////
	tc = generateVolumeAttachmentTestCaseTemplate(TestVolumeName)
	tc.volAttachment.Spec.AttachmentTickets = map[string]*longhorn.AttachmentTicket{
		"attachment-01": &longhorn.AttachmentTicket{
			ID:     "attachment-01",
			Type:   longhorn.AttacherTypeVolumeRestoreController,
			NodeID: TestNode1,
			Parameters: map[string]string{
				"disableFrontend": "true",
			},
			Generation: 0,
		},
		"attachment-02": &longhorn.AttachmentTicket{
			ID:         "attachment-02",
			Type:       longhorn.AttacherTypeCSIAttacher,
			NodeID:     TestNode1,
			Parameters: map[string]string{},
			Generation: 0,
		},
	}
	tc.vol.Status.OwnerID = TestNode1
	tc.vol.Spec.NodeID = TestNode1
	tc.vol.Status.CurrentNodeID = TestNode1
	tc.vol.Status.State = longhorn.VolumeStateAttached
	tc.copyCurrentToExpect()
	tc.expectedVolAttachment.Status.AttachmentTicketStatuses = map[string]*longhorn.AttachmentTicketStatus{
		"attachment-01": &longhorn.AttachmentTicketStatus{
			ID:        "attachment-01",
			Satisfied: false,
			Conditions: types.SetConditionWithoutTimestamp([]longhorn.Condition{},
				longhorn.AttachmentStatusConditionTypeSatisfied, longhorn.ConditionStatusFalse,
				longhorn.AttachmentStatusConditionReasonAttachedWithIncompatibleParameters,
				fmt.Sprintf("volume %v has already attached to node %v with incompatible parameters", tc.vol.Name, tc.vol.Status.CurrentNodeID)),
			Generation: 0,
		},
		"attachment-02": &longhorn.AttachmentTicketStatus{
			ID:        "attachment-02",
			Satisfied: true,
			Conditions: types.SetConditionWithoutTimestamp([]longhorn.Condition{},
				longhorn.AttachmentStatusConditionTypeSatisfied, longhorn.ConditionStatusTrue, "", ""),
			Generation: 0,
		},
	}
	testCases["test case 5: attach: fail to attach because the volume is already attached with incompatible parameters"] = tc
	///////////////////////////////////////////////////////////////////

	///////////////////////////////////////////////////////////////////
	tc = generateVolumeAttachmentTestCaseTemplate(TestVolumeName)
	tc.volAttachment.Spec.AttachmentTickets = map[string]*longhorn.AttachmentTicket{}
	tc.volAttachment.Status.AttachmentTicketStatuses = map[string]*longhorn.AttachmentTicketStatus{
		"attachment-01": &longhorn.AttachmentTicketStatus{
			ID:        "attachment-01",
			Satisfied: true,
			Conditions: types.SetConditionWithoutTimestamp([]longhorn.Condition{},
				longhorn.AttachmentStatusConditionTypeSatisfied, longhorn.ConditionStatusTrue, "", ""),
			Generation: 0,
		},
	}
	tc.vol.Status.OwnerID = TestNode1
	tc.vol.Spec.NodeID = TestNode1
	tc.vol.Status.CurrentNodeID = TestNode1
	tc.vol.Status.State = longhorn.VolumeStateAttached
	tc.copyCurrentToExpect()
	tc.expectedVolAttachment.Status.AttachmentTicketStatuses = map[string]*longhorn.AttachmentTicketStatus{}
	tc.expectedVol.Spec.NodeID = ""
	testCases["test case 6: detach: basic"] = tc
	///////////////////////////////////////////////////////////////////

	///////////////////////////////////////////////////////////////////
	tc = generateVolumeAttachmentTestCaseTemplate(TestVolumeName)
	tc.volAttachment.Spec.AttachmentTickets = map[string]*longhorn.AttachmentTicket{
		"attachment-01": &longhorn.AttachmentTicket{
			ID:         "attachment-01",
			Type:       longhorn.AttacherTypeCSIAttacher,
			NodeID:     TestNode1,
			Parameters: map[string]string{},
			Generation: 0,
		},
	}
	tc.volAttachment.Status.AttachmentTicketStatuses = map[string]*longhorn.AttachmentTicketStatus{
		"attachment-01": &longhorn.AttachmentTicketStatus{
			ID:        "attachment-01",
			Satisfied: true,
			Conditions: types.SetConditionWithoutTimestamp([]longhorn.Condition{},
				longhorn.AttachmentStatusConditionTypeSatisfied, longhorn.ConditionStatusTrue, "", ""),
			Generation: 0,
		},
		"attachment-02": &longhorn.AttachmentTicketStatus{
			ID:        "attachment-02",
			Satisfied: true,
			Conditions: types.SetConditionWithoutTimestamp([]longhorn.Condition{},
				longhorn.AttachmentStatusConditionTypeSatisfied, longhorn.ConditionStatusTrue, "", ""),
			Generation: 0,
		},
	}
	tc.vol.Status.OwnerID = TestNode1
	tc.vol.Spec.NodeID = TestNode1
	tc.vol.Status.CurrentNodeID = TestNode1
	tc.vol.Status.State = longhorn.VolumeStateAttached
	tc.copyCurrentToExpect()
	delete(tc.expectedVolAttachment.Status.AttachmentTicketStatuses, "attachment-02")
	testCases["test case 7: detach: detach while there are still other attachments requesting the same node"] = tc
	///////////////////////////////////////////////////////////////////

	///////////////////////////////////////////////////////////////////
	tc = generateVolumeAttachmentTestCaseTemplate(TestVolumeName)
	tc.volAttachment.Spec.AttachmentTickets = map[string]*longhorn.AttachmentTicket{
		"attachment-01": &longhorn.AttachmentTicket{
			ID:         "attachment-01",
			Type:       longhorn.AttacherTypeCSIAttacher,
			NodeID:     TestNode1,
			Parameters: map[string]string{},
			Generation: 0,
		},
	}
	tc.vol.Status.OwnerID = TestNode1
	tc.vol.Spec.NodeID = TestNode1
	tc.vol.Spec.DisableFrontend = true
	tc.vol.Status.CurrentNodeID = TestNode1
	tc.vol.Status.State = longhorn.VolumeStateAttached
	tc.copyCurrentToExpect()
	tc.expectedVolAttachment.Status.AttachmentTicketStatuses = map[string]*longhorn.AttachmentTicketStatus{
		"attachment-01": &longhorn.AttachmentTicketStatus{
			ID:        "attachment-01",
			Satisfied: true,
			Conditions: types.SetConditionWithoutTimestamp([]longhorn.Condition{},
				longhorn.AttachmentStatusConditionTypeSatisfied, longhorn.ConditionStatusTrue, "", ""),
			Generation: 0,
		},
	}
	tc.expectedVol.Spec.NodeID = ""
	tc.expectedVol.Spec.DisableFrontend = false
	testCases["test case 8: detach: the current attachment requesting the same node but with incompatible parameters"] = tc
	///////////////////////////////////////////////////////////////////

	///////////////////////////////////////////////////////////////////
	tc = generateVolumeAttachmentTestCaseTemplate(TestVolumeName)
	tc.volAttachment.Status.AttachmentTicketStatuses = map[string]*longhorn.AttachmentTicketStatus{
		"attachment-01": &longhorn.AttachmentTicketStatus{
			ID:        "attachment-01",
			Satisfied: true,
			Conditions: types.SetConditionWithoutTimestamp([]longhorn.Condition{},
				longhorn.AttachmentStatusConditionTypeSatisfied, longhorn.ConditionStatusTrue, "", ""),
			Generation: 0,
		},
	}
	tc.volAttachment.Spec.AttachmentTickets = map[string]*longhorn.AttachmentTicket{
		"attachment-01": &longhorn.AttachmentTicket{
			ID:         "attachment-01",
			Type:       longhorn.AttacherTypeCSIAttacher,
			NodeID:     TestNode2,
			Parameters: map[string]string{},
			Generation: 1,
		},
	}
	tc.vol.Status.OwnerID = TestNode1
	tc.vol.Spec.NodeID = TestNode1
	tc.vol.Spec.DisableFrontend = false
	tc.vol.Status.CurrentNodeID = TestNode1
	tc.vol.Status.State = longhorn.VolumeStateAttached
	tc.copyCurrentToExpect()
	tc.expectedVolAttachment.Status.AttachmentTicketStatuses = map[string]*longhorn.AttachmentTicketStatus{
		"attachment-01": &longhorn.AttachmentTicketStatus{
			ID:        "attachment-01",
			Satisfied: false,
			Conditions: types.SetConditionWithoutTimestamp([]longhorn.Condition{},
				longhorn.AttachmentStatusConditionTypeSatisfied, longhorn.ConditionStatusFalse, "",
				fmt.Sprintf("the volume is currently attached to different node %v ", TestNode1)),
			Generation: 1,
		},
	}
	tc.expectedVol.Spec.NodeID = ""
	tc.expectedVol.Spec.DisableFrontend = false
	testCases["test case 9: test ticket's generation: attachment ticket change its node ID"] = tc
	///////////////////////////////////////////////////////////////////

	///////////////////////////////////////////////////////////////////
	tc = generateVolumeAttachmentTestCaseTemplate(TestVolumeName)
	tc.volAttachment.Status.AttachmentTicketStatuses = map[string]*longhorn.AttachmentTicketStatus{
		"attachment-01": &longhorn.AttachmentTicketStatus{
			ID:        "attachment-01",
			Satisfied: true,
			Conditions: types.SetConditionWithoutTimestamp([]longhorn.Condition{},
				longhorn.AttachmentStatusConditionTypeSatisfied, longhorn.ConditionStatusTrue, "", ""),
			Generation: 0,
		},
	}
	tc.volAttachment.Spec.AttachmentTickets = map[string]*longhorn.AttachmentTicket{
		"attachment-01": &longhorn.AttachmentTicket{
			ID:         "attachment-01",
			Type:       longhorn.AttacherTypeSnapshotController,
			NodeID:     TestNode1,
			Parameters: map[string]string{},
			Generation: 0,
		},
		"attachment-02": &longhorn.AttachmentTicket{
			ID:         "attachment-02",
			Type:       longhorn.AttacherTypeCSIAttacher,
			NodeID:     TestNode2,
			Parameters: map[string]string{},
			Generation: 0,
		},
	}
	tc.vol.Status.OwnerID = TestNode1
	tc.vol.Spec.NodeID = TestNode1
	tc.vol.Spec.DisableFrontend = false
	tc.vol.Status.CurrentNodeID = TestNode1
	tc.vol.Status.State = longhorn.VolumeStateAttached
	tc.copyCurrentToExpect()
	tc.expectedVolAttachment.Status.AttachmentTicketStatuses = map[string]*longhorn.AttachmentTicketStatus{
		"attachment-01": &longhorn.AttachmentTicketStatus{
			ID:        "attachment-01",
			Satisfied: true,
			Conditions: types.SetConditionWithoutTimestamp([]longhorn.Condition{},
				longhorn.AttachmentStatusConditionTypeSatisfied, longhorn.ConditionStatusTrue, "", ""),
			Generation: 0,
		},
		"attachment-02": &longhorn.AttachmentTicketStatus{
			ID:        "attachment-02",
			Satisfied: false,
			Conditions: types.SetConditionWithoutTimestamp([]longhorn.Condition{},
				longhorn.AttachmentStatusConditionTypeSatisfied, longhorn.ConditionStatusFalse, "",
				fmt.Sprintf("the volume is currently attached to different node %v ", TestNode1)),
			Generation: 0,
		},
	}
	tc.expectedVol.Spec.NodeID = ""
	testCases["test case 10: ticket with higher priority interrupts ticket with lower priority"] = tc
	///////////////////////////////////////////////////////////////////

	for name, tc := range testCases {
		//uncomment this block to test individual test case
		//if name != "test case 10: ticket with higher priority interrupts ticket with lower priority" {
		//	continue
		//}
		fmt.Printf("testing %v\n", name)
		s.runVolumeAttachmentTestCase(c, tc)
	}

}

func (s *TestSuite) TestIsVolumeAvailableOnNodeV2RequiresReadyEngineFrontend(c *C) {
	datastore.SkipListerCheck = true

	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck

	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, 0)

	ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)
	logger := logrus.StandardLogger()

	volumeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
	engineIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Engines().Informer().GetIndexer()
	engineFrontendIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().EngineFrontends().Informer().GetIndexer()

	vac, err := NewLonghornVolumeAttachmentController(logger, ds, scheme.Scheme, kubeClient, TestOwnerID1, TestNamespace)
	c.Assert(err, IsNil)

	for index := range vac.cacheSyncs {
		vac.cacheSyncs[index] = alwaysReady
	}

	v := newVolume(TestVolumeName, 1)
	v.Spec.DataEngine = longhorn.DataEngineTypeV2

	createdVolume, err := lhClient.LonghornV1beta2().Volumes(TestNamespace).Create(context.TODO(), v, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = volumeIndexer.Add(createdVolume)
	c.Assert(err, IsNil)

	e := newEngineForVolume(v)
	e.Spec.DataEngine = longhorn.DataEngineTypeV2
	e.Spec.NodeID = TestNode2
	e.Spec.DesireState = longhorn.InstanceStateRunning
	e.Status.CurrentState = longhorn.InstanceStateRunning
	e.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{
		"replica-1": longhorn.ReplicaModeRW,
	}

	createdEngine, err := lhClient.LonghornV1beta2().Engines(TestNamespace).Create(context.TODO(), e, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = engineIndexer.Add(createdEngine)
	c.Assert(err, IsNil)

	c.Assert(vac.isVolumeAvailableOnNode(v.Name, TestNode1), Equals, false)
	c.Assert(vac.isVolumeAvailableOnNode(v.Name, TestNode2), Equals, false)

	ef := newEngineFrontendForVolume(v, e.Name, TestNode1, "")
	ef.Spec.DesireState = longhorn.InstanceStateRunning
	createdEngineFrontend, err := lhClient.LonghornV1beta2().EngineFrontends(TestNamespace).Create(context.TODO(), ef, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = engineFrontendIndexer.Add(createdEngineFrontend)
	c.Assert(err, IsNil)

	c.Assert(vac.isVolumeAvailableOnNode(v.Name, TestNode1), Equals, false)
	c.Assert(vac.isVolumeAvailableOnNode(v.Name, TestNode2), Equals, false)

	createdEngineFrontend.Status.CurrentState = longhorn.InstanceStateRunning
	createdEngineFrontend.Status.Endpoint = "/dev/longhorn/" + v.Name
	err = engineFrontendIndexer.Update(createdEngineFrontend)
	c.Assert(err, IsNil)

	c.Assert(vac.isVolumeAvailableOnNode(v.Name, TestNode1), Equals, true)
	c.Assert(vac.isVolumeAvailableOnNode(v.Name, TestNode2), Equals, false)

	createdEngineFrontend.Status.Endpoint = ""
	createdEngineFrontend.Spec.DisableFrontend = true
	err = engineFrontendIndexer.Update(createdEngineFrontend)
	c.Assert(err, IsNil)

	c.Assert(vac.isVolumeAvailableOnNode(v.Name, TestNode1), Equals, true)

	createdEngineFrontend.Spec.DisableFrontend = false
	createdEngineFrontend.Spec.Frontend = longhorn.VolumeFrontendEmpty
	err = engineFrontendIndexer.Update(createdEngineFrontend)
	c.Assert(err, IsNil)

	c.Assert(vac.isVolumeAvailableOnNode(v.Name, TestNode1), Equals, true)
}

func (s *TestSuite) runVolumeAttachmentTestCase(c *C, tc *volumeAttachmentTestCase) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck

	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, 0)

	ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)
	logger := logrus.StandardLogger()

	volumeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
	volumeAttachmentIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().VolumeAttachments().Informer().GetIndexer()
	nodeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()

	vac, err := NewLonghornVolumeAttachmentController(logger, ds, scheme.Scheme, kubeClient, TestOwnerID1, TestNamespace)
	c.Assert(err, IsNil)

	fakeRecorder := record.NewFakeRecorder(100)
	vac.eventRecorder = fakeRecorder
	for index := range vac.cacheSyncs {
		vac.cacheSyncs[index] = alwaysReady
	}

	// Seed the data.
	// Need to put it into both fakeclientset and Indexer because
	// the fake client doesn't work well with informers.
	// See details at https://github.com/kubernetes/kubernetes/issues/95372
	vol, err := lhClient.LonghornV1beta2().Volumes(TestNamespace).Create(context.TODO(), tc.vol, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = volumeIndexer.Add(vol)
	c.Assert(err, IsNil)

	volAttachment, err := lhClient.LonghornV1beta2().VolumeAttachments(TestNamespace).Create(context.TODO(), tc.volAttachment, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = volumeAttachmentIndexer.Add(volAttachment)
	c.Assert(err, IsNil)

	for _, n := range tc.nodes {
		createdNode, err := lhClient.LonghornV1beta2().Nodes(TestNamespace).Create(context.TODO(), n, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = nodeIndexer.Add(createdNode)
		c.Assert(err, IsNil)
	}

	engineIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Engines().Informer().GetIndexer()
	for _, e := range tc.engines {
		createdEngine, err := lhClient.LonghornV1beta2().Engines(TestNamespace).Create(context.TODO(), e, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = engineIndexer.Add(createdEngine)
		c.Assert(err, IsNil)
	}

	seedV2EngineNodeObjects(c, informerFactories, tc.kubeNodes, tc.replicas)

	////////////////////////////////////
	// main test func
	err = vac.syncHandler(getKey(volAttachment, c))
	c.Assert(err, IsNil)
	///////////////////////////////////

	retVol, err := lhClient.LonghornV1beta2().Volumes(TestNamespace).Get(context.TODO(), tc.vol.Name, metav1.GetOptions{})
	c.Assert(err, IsNil)
	c.Assert(retVol.Spec, DeepEquals, tc.expectedVol.Spec)

	retVolAttachment, err := lhClient.LonghornV1beta2().VolumeAttachments(TestNamespace).Get(context.TODO(), tc.volAttachment.Name, metav1.GetOptions{})
	c.Assert(err, IsNil)
	// mask timestamps
	for _, ticketStatus := range retVolAttachment.Status.AttachmentTicketStatuses {
		for ctype, condition := range ticketStatus.Conditions {
			condition.LastTransitionTime = ""
			ticketStatus.Conditions[ctype] = condition
		}
	}
	c.Assert(retVolAttachment.Status, DeepEquals, tc.expectedVolAttachment.Status)

}

func (s *TestSuite) TestVolumeMigrationStartNodeReadiness(c *C) {
	testCases := map[string]*volumeAttachmentTestCase{}

	// shared builder: migratable vol attached to TestNode1, CSI tickets for both nodes
	makeMigrationTC := func() *volumeAttachmentTestCase {
		tc := generateVolumeAttachmentTestCaseTemplate(TestVolumeName)
		tc.vol.Spec.Migratable = true
		tc.vol.Spec.AccessMode = longhorn.AccessModeReadWriteMany
		tc.vol.Spec.NodeID = TestNode1
		tc.vol.Status.State = longhorn.VolumeStateAttached
		tc.vol.Status.CurrentNodeID = TestNode1
		tc.volAttachment.Spec.AttachmentTickets = map[string]*longhorn.AttachmentTicket{
			"csi-node1": {
				ID:         "csi-node1",
				Type:       longhorn.AttacherTypeCSIAttacher,
				NodeID:     TestNode1,
				Parameters: map[string]string{},
			},
			"csi-node2": {
				ID:         "csi-node2",
				Type:       longhorn.AttacherTypeCSIAttacher,
				NodeID:     TestNode2,
				Parameters: map[string]string{},
			},
		}
		// healthy current engine on TestNode1 (no replicas pending, no purge), required by the migration start gate
		source := newEngineForVolume(tc.vol)
		source.Spec.NodeID = TestNode1
		source.Spec.DesireState = longhorn.InstanceStateRunning
		source.Status.CurrentState = longhorn.InstanceStateRunning
		tc.engines = []*longhorn.Engine{source}
		return tc
	}

	// shared expected ticket statuses: csi-node1 satisfied, csi-node2 not (migration not
	// confirmed by VolumeController yet, so CurrentMigrationNodeID is still "")
	expectedTicketStatuses := func() map[string]*longhorn.AttachmentTicketStatus {
		return map[string]*longhorn.AttachmentTicketStatus{
			"csi-node1": {
				ID:        "csi-node1",
				Satisfied: true,
				Conditions: types.SetConditionWithoutTimestamp([]longhorn.Condition{},
					longhorn.AttachmentStatusConditionTypeSatisfied, longhorn.ConditionStatusTrue, "", ""),
			},
			"csi-node2": {
				ID:        "csi-node2",
				Satisfied: false,
				Conditions: types.SetConditionWithoutTimestamp([]longhorn.Condition{},
					longhorn.AttachmentStatusConditionTypeSatisfied, longhorn.ConditionStatusFalse, "",
					fmt.Sprintf("the volume is currently attached to different node %v ", TestNode1)),
			},
		}
	}

	///////////////////////////////////////////////////////////////////
	// Case A: target node not found in etcd -> IsNodeDownOrDeletedOrMissingManager=true -> blocked
	tc := makeMigrationTC()
	tc.nodes = []*longhorn.Node{
		newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, ""),
		// TestNode2 intentionally absent
	}
	tc.copyCurrentToExpect()
	tc.expectedVol.Spec.MigrationNodeID = ""
	tc.expectedVolAttachment.Status.AttachmentTicketStatuses = expectedTicketStatuses()
	testCases["migration blocked: target node absent"] = tc
	///////////////////////////////////////////////////////////////////

	///////////////////////////////////////////////////////////////////
	// Case B: target node Ready=False, Reason=ManagerPodMissing -> blocked
	tc = makeMigrationTC()
	tc.nodes = []*longhorn.Node{
		newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, ""),
		newNode(TestNode2, TestNamespace, false, longhorn.ConditionStatusFalse,
			string(longhorn.NodeConditionReasonManagerPodMissing)),
	}
	tc.copyCurrentToExpect()
	tc.expectedVol.Spec.MigrationNodeID = ""
	tc.expectedVolAttachment.Status.AttachmentTicketStatuses = expectedTicketStatuses()
	testCases["migration blocked: target node ManagerPodMissing"] = tc
	///////////////////////////////////////////////////////////////////

	///////////////////////////////////////////////////////////////////
	// Case C: target node Ready=False, Reason=KubernetesNodeNotReady -> blocked
	tc = makeMigrationTC()
	tc.nodes = []*longhorn.Node{
		newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, ""),
		newNode(TestNode2, TestNamespace, false, longhorn.ConditionStatusFalse,
			string(longhorn.NodeConditionReasonKubernetesNodeNotReady)),
	}
	tc.copyCurrentToExpect()
	tc.expectedVol.Spec.MigrationNodeID = ""
	tc.expectedVolAttachment.Status.AttachmentTicketStatuses = expectedTicketStatuses()
	testCases["migration blocked: target node KubernetesNodeNotReady"] = tc
	///////////////////////////////////////////////////////////////////

	///////////////////////////////////////////////////////////////////
	// Case D: target node Ready=False, Reason=ManagerPodDown (not in IsNodeDownOrDeletedOrMissingManager).
	// IsNodeDownOrDeletedOrMissingManager returns false, so only the Ready=True gate blocks this.
	// This test will FAIL before the Ready=True gate is added and PASS after.
	tc = makeMigrationTC()
	tc.nodes = []*longhorn.Node{
		newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, ""),
		newNode(TestNode2, TestNamespace, false, longhorn.ConditionStatusFalse,
			string(longhorn.NodeConditionReasonManagerPodDown)),
	}
	tc.copyCurrentToExpect()
	tc.expectedVol.Spec.MigrationNodeID = ""
	tc.expectedVolAttachment.Status.AttachmentTicketStatuses = expectedTicketStatuses()
	testCases["migration blocked: target node Ready=False transitional (ManagerPodDown)"] = tc
	///////////////////////////////////////////////////////////////////

	///////////////////////////////////////////////////////////////////
	// Case E: target node Ready=True -> migration proceeds
	tc = makeMigrationTC()
	tc.nodes = []*longhorn.Node{
		newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, ""),
		newNode(TestNode2, TestNamespace, true, longhorn.ConditionStatusTrue, ""),
	}
	tc.copyCurrentToExpect()
	tc.expectedVol.Spec.MigrationNodeID = TestNode2
	tc.expectedVolAttachment.Status.AttachmentTicketStatuses = expectedTicketStatuses()
	testCases["migration proceeds: target node Ready=True"] = tc
	///////////////////////////////////////////////////////////////////

	for name, tc := range testCases {
		fmt.Printf("testing %v\n", name)
		s.runVolumeAttachmentTestCase(c, tc)
	}
}

// newMigrationTestCase builds a migratable volume attached to TestNode1 with CSI tickets for TestNode1 and TestNode2.
// The active (source) engine on TestNode1 has three replicas in its spec; modes and purge status are set by the caller.
func newMigrationTestCase(modes map[string]longhorn.ReplicaMode, purging bool) *volumeAttachmentTestCase {
	tc := generateVolumeAttachmentTestCaseTemplate(TestVolumeName)
	tc.vol.Spec.Migratable = true
	tc.vol.Spec.AccessMode = longhorn.AccessModeReadWriteMany
	tc.vol.Spec.NodeID = TestNode1
	tc.vol.Status.State = longhorn.VolumeStateAttached
	tc.vol.Status.CurrentNodeID = TestNode1
	tc.volAttachment.Spec.AttachmentTickets = map[string]*longhorn.AttachmentTicket{
		"csi-node1": {ID: "csi-node1", Type: longhorn.AttacherTypeCSIAttacher, NodeID: TestNode1, Parameters: map[string]string{}},
		"csi-node2": {ID: "csi-node2", Type: longhorn.AttacherTypeCSIAttacher, NodeID: TestNode2, Parameters: map[string]string{}},
	}
	tc.nodes = []*longhorn.Node{
		newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, ""),
		newNode(TestNode2, TestNamespace, true, longhorn.ConditionStatusTrue, ""),
	}

	source := newEngineForVolume(tc.vol)
	source.Spec.NodeID = TestNode1
	source.Spec.DesireState = longhorn.InstanceStateRunning
	source.Status.CurrentState = longhorn.InstanceStateRunning
	source.Spec.ReplicaAddressMap = map[string]string{
		"replica-1": "10.0.0.1:10000",
		"replica-2": "10.0.0.2:10000",
		"replica-3": "10.0.0.3:10000",
	}
	source.Status.ReplicaModeMap = modes
	if purging {
		source.Status.PurgeStatus = map[string]*longhorn.PurgeStatus{"tcp://10.0.0.1:10000": {IsPurging: true}}
	}
	tc.engines = []*longhorn.Engine{source}
	return tc
}

func allRWReplicaModes() map[string]longhorn.ReplicaMode {
	return map[string]longhorn.ReplicaMode{
		"replica-1": longhorn.ReplicaModeRW,
		"replica-2": longhorn.ReplicaModeRW,
		"replica-3": longhorn.ReplicaModeRW,
	}
}

// pendingReplicaModes returns modes where replica-3 is in the engine spec but has no mode yet (the state in #14153).
func pendingReplicaModes() map[string]longhorn.ReplicaMode {
	return map[string]longhorn.ReplicaMode{
		"replica-1": longhorn.ReplicaModeRW,
		"replica-2": longhorn.ReplicaModeRW,
	}
}

func migrationTicketStatus(id string, satisfied bool, reason, message string) *longhorn.AttachmentTicketStatus {
	conditionStatus := longhorn.ConditionStatusFalse
	if satisfied {
		conditionStatus = longhorn.ConditionStatusTrue
	}
	return &longhorn.AttachmentTicketStatus{
		ID:        id,
		Satisfied: satisfied,
		Conditions: types.SetConditionWithoutTimestamp([]longhorn.Condition{},
			longhorn.AttachmentStatusConditionTypeSatisfied, conditionStatus, reason, message),
	}
}

func sourceTicketSatisfied() *longhorn.AttachmentTicketStatus {
	return migrationTicketStatus("csi-node1", true, "", "")
}

// TestVolumeMigrationBlockedByActiveEngine verifies that a live migration does not start while the active engine has
// replicas pending or in rebuilding, or a snapshot purge in progress, and that the target ticket reports why.
func (s *TestSuite) TestVolumeMigrationBlockedByActiveEngine(c *C) {
	testCases := map[string]*volumeAttachmentTestCase{}

	rebuildingMsg := func(engineName string) string {
		return fmt.Sprintf("waiting to migrate the volume to node %v: replicas [replica-3] of engine %v are pending or in rebuilding", TestNode2, engineName)
	}

	// Replica in the engine spec without a mode -> deferred
	tc := newMigrationTestCase(pendingReplicaModes(), false)
	tc.copyCurrentToExpect()
	tc.expectedVolAttachment.Status.AttachmentTicketStatuses = map[string]*longhorn.AttachmentTicketStatus{
		"csi-node1": sourceTicketSatisfied(),
		"csi-node2": migrationTicketStatus("csi-node2", false, longhorn.AttachmentStatusConditionReasonMigrationPending, rebuildingMsg(tc.engines[0].Name)),
	}
	testCases["deferred: replica in engine spec without mode"] = tc

	// Replica WO -> deferred
	modes := allRWReplicaModes()
	modes["replica-3"] = longhorn.ReplicaModeWO
	tc = newMigrationTestCase(modes, false)
	tc.copyCurrentToExpect()
	tc.expectedVolAttachment.Status.AttachmentTicketStatuses = map[string]*longhorn.AttachmentTicketStatus{
		"csi-node1": sourceTicketSatisfied(),
		"csi-node2": migrationTicketStatus("csi-node2", false, longhorn.AttachmentStatusConditionReasonMigrationPending, rebuildingMsg(tc.engines[0].Name)),
	}
	testCases["deferred: replica WO"] = tc

	// All RW but a snapshot purge is in progress (e.g., right after a rebuild) -> deferred
	tc = newMigrationTestCase(allRWReplicaModes(), true)
	tc.copyCurrentToExpect()
	tc.expectedVolAttachment.Status.AttachmentTicketStatuses = map[string]*longhorn.AttachmentTicketStatus{
		"csi-node1": sourceTicketSatisfied(),
		"csi-node2": migrationTicketStatus("csi-node2", false, longhorn.AttachmentStatusConditionReasonMigrationPending,
			fmt.Sprintf("waiting to migrate the volume to node %v: snapshot purge is in progress for engine %v", TestNode2, tc.engines[0].Name)),
	}
	testCases["deferred: snapshot purge in progress"] = tc

	// All RW and no purge -> migration starts
	tc = newMigrationTestCase(allRWReplicaModes(), false)
	tc.copyCurrentToExpect()
	tc.expectedVol.Spec.MigrationNodeID = TestNode2
	tc.expectedVolAttachment.Status.AttachmentTicketStatuses = map[string]*longhorn.AttachmentTicketStatus{
		"csi-node1": sourceTicketSatisfied(),
		"csi-node2": migrationTicketStatus("csi-node2", false, "", fmt.Sprintf("the volume is currently attached to different node %v ", TestNode1)),
	}
	testCases["starts: all replicas RW and no purge"] = tc

	// Current engine temporarily has Spec.Active=false but matches the volume node -> still selected and deferred
	tc = newMigrationTestCase(pendingReplicaModes(), false)
	tc.engines[0].Spec.Active = false
	tc.copyCurrentToExpect()
	tc.expectedVolAttachment.Status.AttachmentTicketStatuses = map[string]*longhorn.AttachmentTicketStatus{
		"csi-node1": sourceTicketSatisfied(),
		"csi-node2": migrationTicketStatus("csi-node2", false, longhorn.AttachmentStatusConditionReasonMigrationPending, rebuildingMsg(tc.engines[0].Name)),
	}
	testCases["deferred: inactive but node-matched current engine with replica without mode"] = tc

	// No usable current engine -> error, migration not started (requeued), generic message
	tc = newMigrationTestCase(allRWReplicaModes(), false)
	tc.engines = nil
	tc.copyCurrentToExpect()
	tc.expectedVolAttachment.Status.AttachmentTicketStatuses = map[string]*longhorn.AttachmentTicketStatus{
		"csi-node1": sourceTicketSatisfied(),
		"csi-node2": migrationTicketStatus("csi-node2", false, "", fmt.Sprintf("the volume is currently attached to different node %v ", TestNode1)),
	}
	testCases["not started: no current engine"] = tc

	// Migration already in progress, target not ready -> existing "waiting for volume to migrate" condition is kept
	tc = newMigrationTestCase(allRWReplicaModes(), false)
	tc.vol.Spec.MigrationNodeID = TestNode2
	tc.vol.Status.CurrentMigrationNodeID = TestNode2
	tc.copyCurrentToExpect()
	tc.expectedVolAttachment.Status.AttachmentTicketStatuses = map[string]*longhorn.AttachmentTicketStatus{
		"csi-node1": sourceTicketSatisfied(),
		"csi-node2": migrationTicketStatus("csi-node2", false, "", fmt.Sprintf("waiting for volume to migrate to node %v", TestNode2)),
	}
	testCases["in progress: target not ready keeps waiting-for-migration message"] = tc

	// An engine of the volume is on the migration destination, or on its way to or from it -> deferred
	for name, setEngines := range map[string]func(tc *volumeAttachmentTestCase){
		"running there": func(tc *volumeAttachmentTestCase) {
			tc.vol.Spec.EngineNodeID = TestNode2
			tc.vol.Status.CurrentEngineNodeID = TestNode2
			tc.engines[0].Spec.NodeID = TestNode2
		},
		"switching over to it": func(tc *volumeAttachmentTestCase) {
			tc.vol.Spec.EngineNodeID = TestNode2
			tc.vol.Status.CurrentEngineNodeID = TestNode1
		},
		"being deleted there": func(tc *volumeAttachmentTestCase) {
			old := tc.engines[0].DeepCopy()
			old.Name += "-old"
			old.Spec.NodeID = TestNode2
			old.Spec.Active = false
			now := metav1.Now()
			old.DeletionTimestamp = &now
			tc.engines = append(tc.engines, old)
		},
	} {
		tc = newMigrationTestCase(allRWReplicaModes(), false)
		tc.vol.Spec.DataEngine = longhorn.DataEngineTypeV2
		tc.engines[0].Spec.DataEngine = longhorn.DataEngineTypeV2
		setEngines(tc)
		tc.copyCurrentToExpect()
		tc.expectedVolAttachment.Status.AttachmentTicketStatuses = map[string]*longhorn.AttachmentTicketStatus{
			"csi-node1": sourceTicketSatisfied(),
			"csi-node2": migrationTicketStatus("csi-node2", false, longhorn.AttachmentStatusConditionReasonMigrationPending,
				fmt.Sprintf("waiting to migrate the volume to node %v: an engine of the volume is on the node, so migrate to another node or move the engine first with spec.engineNodeID", TestNode2)),
		}
		testCases["deferred: engine on the migration destination, "+name] = tc
	}

	for name, tc := range testCases {
		fmt.Printf("testing %v\n", name)
		s.runVolumeAttachmentTestCase(c, tc)
	}
}

func newVolumeAttachment(name string) *longhorn.VolumeAttachment {
	return &longhorn.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: TestNamespace,
			Finalizers: []string{
				longhorn.SchemeGroupVersion.Group,
			},
			Labels: map[string]string{
				"longhornvolume": name,
			},
		},
		Spec: longhorn.VolumeAttachmentSpec{
			Volume: name,
		},
		Status: longhorn.VolumeAttachmentStatus{},
	}
}

func generateVolumeAttachmentTestCaseTemplate(name string) *volumeAttachmentTestCase {
	return &volumeAttachmentTestCase{
		volAttachment: newVolumeAttachment(name),
		vol:           newVolume(name, 1),
	}
}

func seedV2EngineNodeObjects(c *C, informerFactories *util.InformerFactories, kubeNodes []*corev1.Node, replicas []*longhorn.Replica) {
	kubeNodeIndexer := informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer()
	for _, n := range kubeNodes {
		c.Assert(kubeNodeIndexer.Add(n), IsNil)
	}
	replicaIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Replicas().Informer().GetIndexer()
	for _, r := range replicas {
		c.Assert(replicaIndexer.Add(r), IsNil)
	}
}

func newV2EngineNodeTestKubeNode(name string, labels map[string]string) *corev1.Node {
	n := newKubernetesNode(name, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
	n.Labels = labels
	return n
}

func newV2EngineNodeTestReplica(v *longhorn.Volume, nodeID string, healthy bool) *longhorn.Replica {
	r := newReplicaForVolume(v, &longhorn.Engine{ObjectMeta: metav1.ObjectMeta{Name: v.Name + "-e-0"}}, nodeID, TestDiskID1)
	r.Namespace = TestNamespace
	r.Spec.DataEngine = longhorn.DataEngineTypeV2
	if healthy {
		r.Spec.HealthyAt = "2026-12-03T00:00:00Z"
	}
	return r
}

func (s *TestSuite) TestSelectV2EngineNode(c *C) {
	const (
		compute  = "compute"
		storage1 = "storage-1"
		storage2 = "storage-2"
	)
	initiatorOnly := map[string]string{types.NodeV2DataEngineInitiatorOnlyLabelKey: types.NodeV2DataEngineInitiatorOnlyLabelTrue}
	v2Disabled := map[string]string{types.NodeDisableV2DataEngineLabelKey: types.NodeDisableV2DataEngineLabelKeyTrue}

	vol := newVolume(TestVolumeName, 2)
	vol.Spec.DataEngine = longhorn.DataEngineTypeV2
	failed := newV2EngineNodeTestReplica(vol, storage2, true)
	failed.Spec.FailedAt = "2026-12-03T00:00:00Z"
	deleting := newV2EngineNodeTestReplica(vol, storage2, true)
	deleting.DeletionTimestamp = &metav1.Time{}
	deleting.Finalizers = []string{longhorn.SchemeGroupVersion.Group}

	testCases := map[string]struct {
		attachNode     string
		storage2Labels map[string]string
		storage2Down   bool
		replicas       []*longhorn.Replica
		engines        []*longhorn.Engine
		runningIMNodes []string
		frontend       longhorn.VolumeFrontend
		sharded        bool
		ticketParams   map[string]string
		engineNodeID   string
		upgradeState   longhorn.InstanceManagerUpgradeState
		expectedNode   string
		expectedFound  bool
		expectedWait   string
	}{
		"full attach node keeps the engine on the attach node": {
			attachNode: storage1, replicas: []*longhorn.Replica{newV2EngineNodeTestReplica(vol, storage2, true)},
			expectedFound: true,
		},
		"attach node without a Kubernetes node keeps the engine on the attach node": {
			attachNode: "missing", expectedFound: true,
		},
		"initiator-only attach node uses the healthy replica node": {
			attachNode: compute, replicas: []*longhorn.Replica{newV2EngineNodeTestReplica(vol, storage2, true)},
			expectedNode: storage2, expectedFound: true,
		},
		"healthy replicas are preferred over scheduled ones": {
			attachNode:   compute,
			replicas:     []*longhorn.Replica{newV2EngineNodeTestReplica(vol, storage1, false), newV2EngineNodeTestReplica(vol, storage2, true)},
			expectedNode: storage2, expectedFound: true,
		},
		"first attach uses a scheduled replica": {
			attachNode: compute, replicas: []*longhorn.Replica{newV2EngineNodeTestReplica(vol, storage1, false)},
			expectedNode: storage1, expectedFound: true,
		},
		"node with fewer engines wins among healthy replicas": {
			attachNode: compute,
			replicas:   []*longhorn.Replica{newV2EngineNodeTestReplica(vol, storage1, true), newV2EngineNodeTestReplica(vol, storage2, true)},
			engines: []*longhorn.Engine{
				newEngine("other-e-1", TestEngineImage, "", storage1, "", 0, true, longhorn.InstanceStateRunning, longhorn.InstanceStateRunning),
			},
			expectedNode: storage2, expectedFound: true,
		},
		"no scheduled replica waits": {
			attachNode: compute, replicas: []*longhorn.Replica{newV2EngineNodeTestReplica(vol, "", false)},
		},
		"failed and deleting replicas are skipped": {
			attachNode: compute, replicas: []*longhorn.Replica{failed, deleting},
		},
		"replica on a node that cannot host targets is skipped": {
			attachNode: compute, storage2Labels: v2Disabled, replicas: []*longhorn.Replica{newV2EngineNodeTestReplica(vol, storage2, true)},
			expectedWait: "the replicas are on nodes [" + storage2 + "] that cannot run the engine",
		},
		"replica left on an initiator-only node is not used": {
			attachNode: compute, storage2Labels: initiatorOnly, replicas: []*longhorn.Replica{newV2EngineNodeTestReplica(vol, storage2, true)},
			expectedWait: "the replicas are on nodes [" + storage2 + "] that cannot run the engine",
		},
		"node with a running instance manager wins over one with fewer engines": {
			attachNode:     compute,
			replicas:       []*longhorn.Replica{newV2EngineNodeTestReplica(vol, storage1, true), newV2EngineNodeTestReplica(vol, storage2, true)},
			runningIMNodes: []string{storage2},
			engines: []*longhorn.Engine{
				newEngine("other-e-1", TestEngineImage, "", storage2, "", 0, true, longhorn.InstanceStateRunning, longhorn.InstanceStateRunning),
			},
			expectedNode: storage2, expectedFound: true,
		},
		"ublk volume waits on an initiator-only node": {
			attachNode: compute, frontend: longhorn.VolumeFrontendUblk, replicas: []*longhorn.Replica{newV2EngineNodeTestReplica(vol, storage2, true)},
			expectedWait: "frontend ublk needs spdk_tgt",
		},
		"ublk volume attached with the frontend disabled uses the replica node": {
			attachNode: compute, frontend: longhorn.VolumeFrontendUblk, replicas: []*longhorn.Replica{newV2EngineNodeTestReplica(vol, storage2, true)},
			ticketParams: map[string]string{longhorn.AttachmentParameterDisableFrontend: longhorn.TrueValue},
			expectedNode: storage2, expectedFound: true,
		},
		"ublk volume on a full node keeps the engine on the attach node": {
			attachNode: storage1, frontend: longhorn.VolumeFrontendUblk, expectedFound: true,
		},
		"sharded volume waits on an initiator-only node": {
			attachNode: compute, sharded: true, expectedWait: "has no replica node to run the engine on",
		},
		"replica on a down node is skipped": {
			attachNode: compute, storage2Down: true, replicas: []*longhorn.Replica{newV2EngineNodeTestReplica(vol, storage2, true)},
			expectedWait: "the replica nodes [" + storage2 + "] are down",
		},
		"value left by an earlier attachment is cleared on a full node": {
			attachNode: storage1, engineNodeID: storage2, expectedFound: true,
		},
		"running live upgrade keeps the temporary node on a full node": {
			attachNode: storage1, engineNodeID: storage2, upgradeState: longhorn.InstanceManagerUpgradeStateWaitingForSourceIM,
			runningIMNodes: []string{storage2},
			expectedNode:   storage2, expectedFound: true,
		},
		"running live upgrade keeps the temporary node on an initiator-only node": {
			attachNode: compute, engineNodeID: storage2, upgradeState: longhorn.InstanceManagerUpgradeStateRelocatingEngines,
			replicas:       []*longhorn.Replica{newV2EngineNodeTestReplica(vol, storage1, true)},
			runningIMNodes: []string{storage2},
			expectedNode:   storage2, expectedFound: true,
		},
		"temporary node that is down is not kept, and the node being upgraded is not chosen": {
			attachNode: compute, engineNodeID: storage2, upgradeState: longhorn.InstanceManagerUpgradeStateRelocatingEngines, storage2Down: true,
			replicas:       []*longhorn.Replica{newV2EngineNodeTestReplica(vol, storage1, true), newV2EngineNodeTestReplica(vol, storage2, true)},
			runningIMNodes: []string{storage1, storage2},
			expectedWait:   "the replica nodes [" + storage1 + "] are being upgraded",
		},
		"node being upgraded is not chosen for a volume outside the upgrade": {
			attachNode: compute, upgradeState: longhorn.InstanceManagerUpgradeStateRelocatingEngines,
			replicas:       []*longhorn.Replica{newV2EngineNodeTestReplica(vol, storage1, true), newV2EngineNodeTestReplica(vol, storage2, true)},
			runningIMNodes: []string{storage1, storage2},
			engines: []*longhorn.Engine{
				newEngine("other-e-1", TestEngineImage, "", storage2, "", 0, true, longhorn.InstanceStateRunning, longhorn.InstanceStateRunning),
			},
			expectedNode: storage2, expectedFound: true,
		},
		"temporary node without a running instance manager is not kept": {
			attachNode: storage1, engineNodeID: storage2, upgradeState: longhorn.InstanceManagerUpgradeStateRelocatingEngines, expectedFound: true,
		},
		"live upgrade that did not move the engine yet does not keep the value": {
			attachNode: storage1, engineNodeID: storage1, upgradeState: longhorn.InstanceManagerUpgradeStateRelocatingEngines, expectedFound: true,
		},
		"finished live upgrade does not keep the value": {
			attachNode: storage1, engineNodeID: storage2, upgradeState: longhorn.InstanceManagerUpgradeStateFailed, expectedFound: true,
		},
	}

	for name, tc := range testCases {
		c.Logf("testing %v", name)
		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, 0)
		ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)
		vac, err := NewLonghornVolumeAttachmentController(logrus.StandardLogger(), ds, scheme.Scheme, kubeClient, TestOwnerID1, TestNamespace)
		c.Assert(err, IsNil)

		storage2Status, storage2Reason := longhorn.ConditionStatusTrue, ""
		if tc.storage2Down {
			storage2Status, storage2Reason = longhorn.ConditionStatusFalse, string(longhorn.NodeConditionReasonKubernetesNodeNotReady)
		}
		nodeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()
		for _, n := range []*longhorn.Node{
			newNode(compute, TestNamespace, true, longhorn.ConditionStatusTrue, ""),
			newNode(storage1, TestNamespace, true, longhorn.ConditionStatusTrue, ""),
			newNode(storage2, TestNamespace, true, storage2Status, storage2Reason),
		} {
			c.Assert(nodeIndexer.Add(n), IsNil)
		}
		engineIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Engines().Informer().GetIndexer()
		for _, e := range tc.engines {
			e.Labels = types.MergeStringMaps(e.Labels, map[string]string{types.LonghornNodeKey: e.Spec.NodeID})
			c.Assert(engineIndexer.Add(e), IsNil)
		}
		seedV2EngineNodeObjects(c, informerFactories, []*corev1.Node{
			newV2EngineNodeTestKubeNode(compute, initiatorOnly),
			newV2EngineNodeTestKubeNode(storage1, nil),
			newV2EngineNodeTestKubeNode(storage2, tc.storage2Labels),
		}, tc.replicas)
		imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
		for _, nodeID := range tc.runningIMNodes {
			im := newInstanceManager("im-"+nodeID, longhorn.InstanceManagerStateRunning, TestOwnerID1, nodeID, "", nil, nil, nil,
				longhorn.DataEngineTypeV2, TestInstanceManagerImage, false)
			c.Assert(imIndexer.Add(im), IsNil)
		}

		if tc.upgradeState != "" {
			imu := newInstanceManagerUpgrade("imu-test", storage1, TestExtraInstanceManagerImage, tc.upgradeState)
			imu.Status.Engines = map[string]longhorn.EngineRelocation{vol.Name: {OriginalNodeID: storage1, TemporaryNodeID: storage2}}
			c.Assert(informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagerUpgrades().Informer().GetIndexer().Add(imu), IsNil)
		}

		v := vol.DeepCopy()
		v.Spec.Frontend = tc.frontend
		v.Spec.EngineNodeID = tc.engineNodeID
		if tc.sharded {
			v.Spec.DataLayout.Type = longhorn.VolumeDataLayoutTypeSharded
		}
		ticket := &longhorn.AttachmentTicket{ID: "t1", Type: longhorn.AttacherTypeCSIAttacher, NodeID: tc.attachNode, Parameters: tc.ticketParams}
		engineNodeID, found, waitReason, err := vac.selectV2EngineNode(v, ticket)
		c.Assert(err, IsNil)
		c.Assert(found, Equals, tc.expectedFound)
		c.Assert(engineNodeID, Equals, tc.expectedNode)
		if tc.expectedWait == "" {
			c.Assert(waitReason, Equals, "")
		} else {
			c.Assert(strings.Contains(waitReason, tc.expectedWait), Equals, true, Commentf("wait reason %q", waitReason))
		}
	}
}

func (s *TestSuite) TestV2MigrationConfirmationClearsEngineNode(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, 0)
	ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)
	vac, err := NewLonghornVolumeAttachmentController(logrus.StandardLogger(), ds, scheme.Scheme, kubeClient, TestOwnerID1, TestNamespace)
	c.Assert(err, IsNil)

	// Kubernetes has already dropped the ticket of the old node.
	vol := newVolume(TestVolumeName, 1)
	vol.Namespace = TestNamespace
	vol.Spec.DataEngine = longhorn.DataEngineTypeV2
	vol.Spec.Migratable = true
	vol.Spec.AccessMode = longhorn.AccessModeReadWriteMany
	vol.Spec.NodeID = TestNode1
	vol.Spec.EngineNodeID = "storage"
	vol.Spec.MigrationNodeID = TestNode2
	vol.Status.CurrentNodeID = TestNode1
	vol.Status.CurrentMigrationNodeID = TestNode2
	vol.Status.State = longhorn.VolumeStateAttached
	c.Assert(informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer().Add(vol), IsNil)

	c.Assert(informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer().Add(
		newNode(TestNode2, TestNamespace, true, longhorn.ConditionStatusTrue, "")), IsNil)

	engineIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Engines().Informer().GetIndexer()
	oldEngine := newEngineForVolume(vol)
	oldEngine.Name = TestVolumeName + "-e-old"
	oldEngine.Spec.NodeID = "storage"
	oldEngine.Spec.Active = true
	c.Assert(engineIndexer.Add(oldEngine), IsNil)
	migrationEngine := newEngineForVolume(vol)
	migrationEngine.Name = TestVolumeName + "-e-new"
	migrationEngine.Spec.NodeID = TestNode2
	migrationEngine.Spec.Active = false
	migrationEngine.Spec.DesireState = longhorn.InstanceStateRunning
	migrationEngine.Status.CurrentState = longhorn.InstanceStateRunning
	migrationEngine.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{"replica-1": longhorn.ReplicaModeRW}
	c.Assert(engineIndexer.Add(migrationEngine), IsNil)

	ef := newEngineFrontendForVolume(vol, migrationEngine.Name, TestNode2, "")
	ef.Spec.DesireState = longhorn.InstanceStateRunning
	ef.Status.CurrentState = longhorn.InstanceStateRunning
	ef.Status.Endpoint = "/dev/longhorn/" + vol.Name
	c.Assert(informerFactories.LhInformerFactory.Longhorn().V1beta2().EngineFrontends().Informer().GetIndexer().Add(ef), IsNil)

	va := newVolumeAttachment(TestVolumeName)
	va.Spec.AttachmentTickets = map[string]*longhorn.AttachmentTicket{
		"csi-node2": {ID: "csi-node2", Type: longhorn.AttacherTypeCSIAttacher, NodeID: TestNode2, Parameters: map[string]string{}},
	}

	c.Assert(vac.isVolumeAvailableOnNode(vol.Name, TestNode2), Equals, true)
	synced, err := vac.checkMigratingEngineSyncSnapshots(va, vol)
	c.Assert(err, IsNil)
	c.Assert(synced, Equals, true)

	vac.handleVolumeMigrationConfirmation(va, vol)
	c.Assert(vol.Spec.NodeID, Equals, TestNode2)
	c.Assert(vol.Spec.MigrationNodeID, Equals, "")
	c.Assert(vol.Spec.EngineNodeID, Equals, "")
}
