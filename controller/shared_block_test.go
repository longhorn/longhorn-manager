package controller

import (
	"context"
	"fmt"
	"time"

	"github.com/sirupsen/logrus"

	. "gopkg.in/check.v1"

	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/record"
	"k8s.io/kubernetes/pkg/controller"

	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
)

const testSharedBlockNode3 = "test-node-name-3"

func newSharedBlockVolume() *longhorn.Volume {
	v := newVolume(TestVolumeName, 3)
	v.Spec.DataEngine = longhorn.DataEngineTypeV2
	v.Spec.AccessMode = longhorn.AccessModeReadWriteMany
	v.Spec.SharedBlock = true
	v.Spec.NodeID = TestNode1
	v.Status.CurrentNodeID = TestNode1
	v.Status.State = longhorn.VolumeStateAttached
	return v
}

func newSharedBlockAttachmentTicket(id string, attacherType longhorn.AttacherType, nodeID string) *longhorn.AttachmentTicket {
	return &longhorn.AttachmentTicket{
		ID:     id,
		Type:   attacherType,
		NodeID: nodeID,
		Parameters: map[string]string{
			longhorn.AttachmentParameterDisableFrontend: longhorn.FalseValue,
		},
	}
}

func setEngineFrontendReady(ef *longhorn.EngineFrontend) {
	ef.Spec.DesireState = longhorn.InstanceStateRunning
	ef.Status.CurrentState = longhorn.InstanceStateRunning
	ef.Status.Endpoint = "/dev/longhorn/" + ef.Spec.VolumeName
}

func newSharedBlockTestVolumeController(c *C) (*VolumeController, *lhfake.Clientset, *util.InformerFactories) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	vc, err := newTestVolumeController(lhClient, kubeClient, extensionsClient, informerFactories, TestOwnerID1)
	c.Assert(err, IsNil)
	return vc, lhClient, informerFactories
}

func (s *TestSuite) TestReconcileSharedBlockEngineFrontends(c *C) {
	skipListerCheck := datastore.SkipListerCheck
	datastore.SkipListerCheck = true
	defer func() {
		datastore.SkipListerCheck = skipListerCheck
	}()

	vc, _, informerFactories := newSharedBlockTestVolumeController(c)
	vaIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().VolumeAttachments().Informer().GetIndexer()

	v := newSharedBlockVolume()

	e := newEngineForVolume(v)
	e.Spec.NodeID = TestNode1
	e.Status.CurrentState = longhorn.InstanceStateRunning
	e.Status.StorageIP = "10.0.0.1"
	e.Status.Port = 20001
	es := map[string]*longhorn.Engine{e.Name: e}

	primary := newEngineFrontendForVolume(v, e.Name, TestNode1, "")
	setEngineFrontendReady(primary)
	efs := map[string]*longhorn.EngineFrontend{primary.Name: primary}

	va := newVolumeAttachment(v.Name)
	disableFrontendTicket := newSharedBlockAttachmentTicket("ui-node-3", longhorn.AttacherTypeLonghornAPI, testSharedBlockNode3)
	disableFrontendTicket.Parameters[longhorn.AttachmentParameterDisableFrontend] = longhorn.TrueValue
	va.Spec.AttachmentTickets = map[string]*longhorn.AttachmentTicket{
		"csi-node-1":      newSharedBlockAttachmentTicket("csi-node-1", longhorn.AttacherTypeCSIAttacher, TestNode1),
		"csi-node-2":      newSharedBlockAttachmentTicket("csi-node-2", longhorn.AttacherTypeCSIAttacher, TestNode2),
		"snapshot-node-3": newSharedBlockAttachmentTicket("snapshot-node-3", longhorn.AttacherTypeSnapshotController, testSharedBlockNode3),
		"ui-node-3":       disableFrontendTicket,
	}
	c.Assert(vaIndexer.Add(va), IsNil)

	// A new secondary engine frontend waits for the expansion to complete.
	v.Status.ExpansionRequired = true
	c.Assert(vc.reconcileSharedBlockEngineFrontends(v, es, efs), IsNil)
	c.Assert(efs, HasLen, 1)
	v.Status.ExpansionRequired = false

	// Only the workload ticket on a node other than the engine node gets a
	// secondary engine frontend, connected to the same engine target.
	c.Assert(vc.reconcileSharedBlockEngineFrontends(v, es, efs), IsNil)
	c.Assert(efs, HasLen, 2)
	secondaryName := types.GenerateSharedBlockEngineFrontendNameForVolume(v.Name, TestNode2)
	secondary := efs[secondaryName]
	c.Assert(secondary, NotNil)
	c.Assert(secondary.Spec.Active, Equals, false)
	c.Assert(secondary.Spec.NodeID, Equals, TestNode2)
	c.Assert(secondary.Spec.EngineName, Equals, e.Name)
	c.Assert(secondary.Spec.TargetIP, Equals, e.Status.StorageIP)
	c.Assert(secondary.Spec.TargetPort, Equals, e.Status.Port)
	c.Assert(secondary.Spec.DesireState, Equals, longhorn.InstanceStateRunning)
	c.Assert(v.Status.FrontendNodeIDs, DeepEquals, []string{TestNode1})

	setEngineFrontendReady(secondary)
	c.Assert(vc.reconcileSharedBlockEngineFrontends(v, es, efs), IsNil)
	c.Assert(efs, HasLen, 2)
	c.Assert(v.Status.FrontendNodeIDs, DeepEquals, []string{TestNode1, TestNode2})

	// The secondary engine frontend is removed with its ticket, while the
	// current engine frontend stays on the engine node.
	delete(va.Spec.AttachmentTickets, "csi-node-2")
	c.Assert(vaIndexer.Update(va), IsNil)
	c.Assert(vc.reconcileSharedBlockEngineFrontends(v, es, efs), IsNil)
	c.Assert(efs, HasLen, 1)
	c.Assert(efs[primary.Name], NotNil)
	c.Assert(v.Status.FrontendNodeIDs, DeepEquals, []string{TestNode1})

	// Secondary engine frontends are removed while the engine target is not
	// exposed, e.g. when the volume is detaching.
	va.Spec.AttachmentTickets["csi-node-2"] = newSharedBlockAttachmentTicket("csi-node-2", longhorn.AttacherTypeCSIAttacher, TestNode2)
	c.Assert(vaIndexer.Update(va), IsNil)
	c.Assert(vc.reconcileSharedBlockEngineFrontends(v, es, efs), IsNil)
	c.Assert(efs, HasLen, 2)
	v.Status.State = longhorn.VolumeStateDetaching
	c.Assert(vc.reconcileSharedBlockEngineFrontends(v, es, efs), IsNil)
	c.Assert(efs, HasLen, 1)
	c.Assert(efs[primary.Name], NotNil)

	// A failed secondary engine frontend is removed, and a new one with the
	// same name is only created after the old one is gone.
	v.Status.State = longhorn.VolumeStateAttached
	c.Assert(vc.reconcileSharedBlockEngineFrontends(v, es, efs), IsNil)
	c.Assert(efs, HasLen, 2)
	efs[secondaryName].Status.CurrentState = longhorn.InstanceStateError
	c.Assert(vc.reconcileSharedBlockEngineFrontends(v, es, efs), IsNil)
	c.Assert(efs, HasLen, 1)
	removing := newEngineFrontendForVolume(v, e.Name, TestNode2, "")
	removing.Name = secondaryName
	removing.Spec.Active = false
	removing.DeletionTimestamp = &metav1.Time{Time: time.Now()}
	efs[removing.Name] = removing
	c.Assert(vc.reconcileSharedBlockEngineFrontends(v, es, efs), IsNil)
	c.Assert(efs, HasLen, 2)
	c.Assert(efs[secondaryName], Equals, removing)
}

func (s *TestSuite) TestIsEngineFrontendServingVolumeSize(c *C) {
	v := newSharedBlockVolume()
	e := newEngineForVolume(v)
	primary := newEngineFrontendForVolume(v, e.Name, TestNode1, "")
	setEngineFrontendReady(primary)
	primary.Status.CurrentSize = v.Spec.Size
	secondary := newEngineFrontendForVolume(v, e.Name, TestNode2, "")
	secondary.Name = types.GenerateSharedBlockEngineFrontendNameForVolume(v.Name, TestNode2)
	secondary.Spec.Active = false
	setEngineFrontendReady(secondary)
	efs := map[string]*longhorn.EngineFrontend{primary.Name: primary, secondary.Name: secondary}

	// A secondary engine frontend desired to run and still at the old size
	// holds the expansion, even if it is suspended or still starting, while a
	// stopping one does not.
	for _, state := range []longhorn.InstanceState{longhorn.InstanceStateRunning, longhorn.InstanceStateSuspended, longhorn.InstanceStateStarting} {
		secondary.Status.CurrentState = state
		served, err := isEngineFrontendServingVolumeSize(v, efs)
		c.Assert(err, IsNil)
		c.Assert(served, Equals, false, Commentf("state %v", state))
	}

	secondary.Spec.DesireState = longhorn.InstanceStateStopped
	served, err := isEngineFrontendServingVolumeSize(v, efs)
	c.Assert(err, IsNil)
	c.Assert(served, Equals, true)

	setEngineFrontendReady(secondary)
	secondary.Status.CurrentSize = v.Spec.Size
	served, err = isEngineFrontendServingVolumeSize(v, efs)
	c.Assert(err, IsNil)
	c.Assert(served, Equals, true)
}

func (s *TestSuite) TestShouldDoDetachSharedBlockVolume(c *C) {
	vac := &VolumeAttachmentController{baseController: newBaseController("test-va-controller", logrus.StandardLogger())}

	v := newSharedBlockVolume()
	va := newVolumeAttachment(v.Name)

	// Tickets on other nodes do not detach the engine from the engine node,
	// even if the engine node itself is no longer requested.
	va.Spec.AttachmentTickets = map[string]*longhorn.AttachmentTicket{
		"csi-node-2": newSharedBlockAttachmentTicket("csi-node-2", longhorn.AttacherTypeCSIAttacher, TestNode2),
	}
	c.Assert(vac.shouldDoDetach(va, v), Equals, false)

	va.Spec.AttachmentTickets = map[string]*longhorn.AttachmentTicket{}
	c.Assert(vac.shouldDoDetach(va, v), Equals, true)

	// A volume attached with the frontend disabled, e.g. for a restore,
	// detaches once only workload tickets remain, so it can be reattached with
	// the frontend enabled.
	v.Spec.DisableFrontend = true
	restoreTicket := newSharedBlockAttachmentTicket("restore", longhorn.AttacherTypeVolumeRestoreController, TestNode1)
	restoreTicket.Parameters[longhorn.AttachmentParameterDisableFrontend] = longhorn.TrueValue
	va.Spec.AttachmentTickets = map[string]*longhorn.AttachmentTicket{
		"restore":    restoreTicket,
		"csi-node-2": newSharedBlockAttachmentTicket("csi-node-2", longhorn.AttacherTypeCSIAttacher, TestNode2),
	}
	c.Assert(vac.shouldDoDetach(va, v), Equals, false)
	delete(va.Spec.AttachmentTickets, "restore")
	c.Assert(vac.shouldDoDetach(va, v), Equals, true)

	// Without the frontend, a ticket on another node with the same setting
	// detaches the volume to reattach it there, as there is no engine frontend
	// on that node to hand over to.
	apiTicket := newSharedBlockAttachmentTicket("api-node-2", longhorn.AttacherTypeLonghornAPI, TestNode2)
	apiTicket.Parameters[longhorn.AttachmentParameterDisableFrontend] = longhorn.TrueValue
	va.Spec.AttachmentTickets = map[string]*longhorn.AttachmentTicket{"api-node-2": apiTicket}
	c.Assert(vac.shouldDoDetach(va, v), Equals, true)

	// Like a regular volume, a workload ticket on another node interrupts the
	// snapshot and backup tickets, but one on the engine node waits for them.
	backupTicket := newSharedBlockAttachmentTicket("backup", longhorn.AttacherTypeBackupController, TestNode1)
	backupTicket.Parameters[longhorn.AttachmentParameterDisableFrontend] = longhorn.AnyValue
	va.Spec.AttachmentTickets = map[string]*longhorn.AttachmentTicket{
		"backup":     backupTicket,
		"csi-node-2": newSharedBlockAttachmentTicket("csi-node-2", longhorn.AttacherTypeCSIAttacher, TestNode2),
	}
	c.Assert(vac.shouldDoDetach(va, v), Equals, true)
	va.Spec.AttachmentTickets = map[string]*longhorn.AttachmentTicket{
		"backup":     backupTicket,
		"csi-node-1": newSharedBlockAttachmentTicket("csi-node-1", longhorn.AttacherTypeCSIAttacher, TestNode1),
	}
	c.Assert(vac.shouldDoDetach(va, v), Equals, false)
	v.Spec.DisableFrontend = false

	// A workload ticket on another node with the current frontend setting is
	// served by its own engine frontend, so it does not interrupt them.
	va.Spec.AttachmentTickets = map[string]*longhorn.AttachmentTicket{
		"backup":     backupTicket,
		"csi-node-2": newSharedBlockAttachmentTicket("csi-node-2", longhorn.AttacherTypeCSIAttacher, TestNode2),
	}
	c.Assert(vac.shouldDoDetach(va, v), Equals, false)
}

func (s *TestSuite) TestSharedBlockTicketWithIncompatibleParameters(c *C) {
	vac := &VolumeAttachmentController{baseController: newBaseController("test-va-controller", logrus.StandardLogger())}

	// A workload ticket on another node that needs the frontend while the
	// volume is attached with it disabled reports incompatible parameters,
	// instead of being served by an engine frontend.
	v := newSharedBlockVolume()
	v.Spec.DisableFrontend = true
	v.Status.State = longhorn.VolumeStateAttached
	va := newVolumeAttachment(v.Name)
	va.Spec.AttachmentTickets = map[string]*longhorn.AttachmentTicket{
		"csi-node-2": newSharedBlockAttachmentTicket("csi-node-2", longhorn.AttacherTypeCSIAttacher, TestNode2),
	}
	va.Status.AttachmentTicketStatuses = map[string]*longhorn.AttachmentTicketStatus{}

	vac.updateStatusForDesiredAttachingAttachmentTicket("csi-node-2", va, v)
	status := va.Status.AttachmentTicketStatuses["csi-node-2"]
	c.Assert(status.Satisfied, Equals, false)
	cond := types.GetCondition(status.Conditions, longhorn.AttachmentStatusConditionTypeSatisfied)
	c.Assert(cond.Reason, Equals, longhorn.AttachmentStatusConditionReasonAttachedWithIncompatibleParameters)
}

func newTestVolumeReservation(epoch int64, nodeID string, keys ...string) *longhorn.VolumeReservation {
	r := &longhorn.VolumeReservation{
		Epoch:       epoch,
		NodeID:      nodeID,
		Registrants: []longhorn.VolumeReservationRegistrant{},
	}
	for i, key := range keys {
		r.Registrants = append(r.Registrants, longhorn.VolumeReservationRegistrant{
			Key:    key,
			HostID: fmt.Sprintf("00000000-0000-0000-0000-00000000000%d", i),
		})
	}
	if len(keys) > 0 {
		r.Type = 3
		r.HolderKey = keys[0]
		r.HolderHostID = r.Registrants[0].HostID
	}
	return r
}

func (s *TestSuite) TestGetEngineReservationToRestore(c *C) {
	v := newSharedBlockVolume()
	e := newEngineForVolume(v)
	e.Spec.NodeID = TestNode1

	// The first engine starts the first epoch on its node.
	c.Assert(getEngineReservationToRestore(v, e), DeepEquals, &longhorn.VolumeReservation{Epoch: 1, NodeID: TestNode1})

	// An engine on the node of the latest state keeps the epoch, so it keeps a
	// newer local state if any.
	v.Status.Reservation = newTestVolumeReservation(2, TestNode1, "0xa")
	r := getEngineReservationToRestore(v, e)
	c.Assert(r.Epoch, Equals, int64(2))
	c.Assert(r.NodeID, Equals, TestNode1)
	c.Assert(r.Registrants, DeepEquals, v.Status.Reservation.Registrants)

	// An engine on another node starts a new epoch with the latest state.
	e.Spec.NodeID = TestNode2
	r = getEngineReservationToRestore(v, e)
	c.Assert(r.Epoch, Equals, int64(3))
	c.Assert(r.NodeID, Equals, TestNode2)
	c.Assert(r.Registrants, DeepEquals, v.Status.Reservation.Registrants)
	c.Assert(v.Status.Reservation.Epoch, Equals, int64(2))

	// The engine status may hold a newer state of the latest epoch.
	e.Status.Reservation = newTestVolumeReservation(2, TestNode1, "0xa", "0xb")
	r = getEngineReservationToRestore(v, e)
	c.Assert(r.Epoch, Equals, int64(3))
	c.Assert(r.Registrants, HasLen, 2)

	// But not a state of an older epoch.
	e.Status.Reservation = newTestVolumeReservation(1, TestNode2)
	r = getEngineReservationToRestore(v, e)
	c.Assert(r.Epoch, Equals, int64(3))
	c.Assert(r.Registrants, HasLen, 1)
}

func (s *TestSuite) TestSyncSharedBlockReservation(c *C) {
	vc, _, _ := newSharedBlockTestVolumeController(c)

	v := newSharedBlockVolume()
	e := newEngineForVolume(v)
	es := map[string]*longhorn.Engine{e.Name: e}

	// Nothing to sync before the engine reports.
	c.Assert(vc.syncSharedBlockReservation(v, es), IsNil)
	c.Assert(v.Status.Reservation, IsNil)

	e.Status.Reservation = newTestVolumeReservation(1, TestNode1, "0xa")
	c.Assert(vc.syncSharedBlockReservation(v, es), IsNil)
	c.Assert(v.Status.Reservation, DeepEquals, e.Status.Reservation)

	// A state of an older epoch is from a stale engine.
	v.Status.Reservation = newTestVolumeReservation(2, TestNode2, "0xa", "0xb")
	c.Assert(vc.syncSharedBlockReservation(v, es), IsNil)
	c.Assert(v.Status.Reservation.Epoch, Equals, int64(2))
	c.Assert(v.Status.Reservation.Registrants, HasLen, 2)

	// A state of a newer epoch is from the engine on another node.
	e.Status.Reservation = newTestVolumeReservation(3, TestNode1, "0xa", "0xb")
	c.Assert(vc.syncSharedBlockReservation(v, es), IsNil)
	c.Assert(v.Status.Reservation, DeepEquals, e.Status.Reservation)

	// Newer states of the same epoch are recorded.
	e.Status.Reservation = newTestVolumeReservation(3, TestNode1, "0xb")
	c.Assert(vc.syncSharedBlockReservation(v, es), IsNil)
	c.Assert(v.Status.Reservation.Registrants, HasLen, 1)
}

func (s *TestSuite) TestRefreshReservation(c *C) {
	vc, _, informerFactories := newSharedBlockTestVolumeController(c)
	imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	m := &EngineMonitor{ds: vc.ds, logger: logrus.StandardLogger()}

	v := newSharedBlockVolume()
	e := newEngineForVolume(v)
	e.Spec.DesireState = longhorn.InstanceStateRunning
	e.Status.InstanceManagerName = TestInstanceManagerName
	im := &longhorn.InstanceManager{
		ObjectMeta: metav1.ObjectMeta{Name: TestInstanceManagerName, Namespace: TestNamespace},
		Spec:       longhorn.InstanceManagerSpec{NodeID: TestNode1},
	}
	c.Assert(imIndexer.Add(im), IsNil)

	// An unknown state keeps the previous one.
	previous := newTestVolumeReservation(1, TestNode1, "0xa")
	e.Status.Reservation = previous
	m.refreshReservation(e)
	c.Assert(e.Status.Reservation, Equals, previous)

	// The state the instance manager reports is recorded with its node.
	im.Status.InstanceEngines = map[string]longhorn.InstanceProcess{
		e.Name: {Status: longhorn.InstanceProcessStatus{Reservation: newTestVolumeReservation(1, "", "0xa", "0xb")}},
	}
	c.Assert(imIndexer.Update(im), IsNil)
	m.refreshReservation(e)
	c.Assert(e.Status.Reservation, DeepEquals, newTestVolumeReservation(1, TestNode1, "0xa", "0xb"))
	c.Assert(im.Status.InstanceEngines[e.Name].Status.Reservation.NodeID, Equals, "")

	// A stopping engine keeps the final state read before its deletion.
	final := newTestVolumeReservation(1, TestNode1, "0xa")
	e.Status.Reservation = final
	e.Spec.DesireState = longhorn.InstanceStateStopped
	m.refreshReservation(e)
	c.Assert(e.Status.Reservation, Equals, final)
}

func (s *TestSuite) TestSyncUnreservedSharedAccessCondition(c *C) {
	vc, _, _ := newSharedBlockTestVolumeController(c)
	recorder := record.NewFakeRecorder(10)
	vc.eventRecorder = recorder

	conditionStatus := func(v *longhorn.Volume) longhorn.ConditionStatus {
		return types.GetCondition(v.Status.Conditions, longhorn.VolumeConditionTypeUnreservedSharedAccess).Status
	}

	v := newSharedBlockVolume()

	// A single node is not shared access.
	v.Status.FrontendNodeIDs = []string{TestNode1}
	vc.syncUnreservedSharedAccessCondition(v)
	c.Assert(conditionStatus(v), Equals, longhorn.ConditionStatusFalse)

	// Multiple nodes without a reservation held, even with registrants, warn once.
	v.Status.FrontendNodeIDs = []string{TestNode1, TestNode2}
	v.Status.Reservation = newTestVolumeReservation(1, TestNode1, "0xa", "0xb")
	v.Status.Reservation.Type = longhorn.VolumeReservationTypeNone
	vc.syncUnreservedSharedAccessCondition(v)
	vc.syncUnreservedSharedAccessCondition(v)
	c.Assert(conditionStatus(v), Equals, longhorn.ConditionStatusTrue)
	c.Assert(recorder.Events, HasLen, 1)
	c.Assert(<-recorder.Events, Matches, "Warning "+longhorn.VolumeConditionTypeUnreservedSharedAccess+" .*")

	// A reservation held clears the warning.
	v.Status.Reservation.Type = longhorn.VolumeReservationTypeWriteExclusiveAllRegistrants
	vc.syncUnreservedSharedAccessCondition(v)
	c.Assert(conditionStatus(v), Equals, longhorn.ConditionStatusFalse)
}

func newSharedBlockSecondaryEngineFrontend(v *longhorn.Volume, engineName, nodeID string) *longhorn.EngineFrontend {
	ef := newEngineFrontendForVolume(v, engineName, nodeID, "")
	ef.Name = types.GenerateSharedBlockEngineFrontendNameForVolume(v.Name, nodeID)
	ef.Spec.Active = false
	return ef
}

func (s *TestSuite) TestHandleSharedBlockPrimaryHandover(c *C) {
	skipListerCheck := datastore.SkipListerCheck
	datastore.SkipListerCheck = true
	defer func() {
		datastore.SkipListerCheck = skipListerCheck
	}()

	vc, _, informerFactories := newSharedBlockTestVolumeController(c)
	lhInformers := informerFactories.LhInformerFactory.Longhorn().V1beta2()
	vac := &VolumeAttachmentController{baseController: newBaseController("test-va-controller", logrus.StandardLogger()), ds: vc.ds}

	v := newSharedBlockVolume()
	v.Namespace = TestNamespace
	c.Assert(lhInformers.Volumes().Informer().GetIndexer().Add(v), IsNil)

	e := newEngineForVolume(v)
	e.Spec.NodeID = TestNode1
	e.Spec.Active = true
	e.Spec.DesireState = longhorn.InstanceStateRunning
	e.Status.CurrentState = longhorn.InstanceStateRunning
	e.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{"replica": longhorn.ReplicaModeRW}
	c.Assert(lhInformers.Engines().Informer().GetIndexer().Add(e), IsNil)

	primary := newEngineFrontendForVolume(v, e.Name, TestNode1, "")
	setEngineFrontendReady(primary)
	secondary := newSharedBlockSecondaryEngineFrontend(v, e.Name, TestNode2)
	efIndexer := lhInformers.EngineFrontends().Informer().GetIndexer()
	c.Assert(efIndexer.Add(primary), IsNil)
	c.Assert(efIndexer.Add(secondary), IsNil)

	va := newVolumeAttachment(v.Name)
	va.Spec.AttachmentTickets = map[string]*longhorn.AttachmentTicket{
		"csi-node-1": newSharedBlockAttachmentTicket("csi-node-1", longhorn.AttacherTypeCSIAttacher, TestNode1),
		"csi-node-2": newSharedBlockAttachmentTicket("csi-node-2", longhorn.AttacherTypeCSIAttacher, TestNode2),
	}

	// The volume stays on its node while the node requests it.
	vac.handleSharedBlockPrimaryHandover(va, v)
	c.Assert(v.Spec.NodeID, Equals, TestNode1)
	c.Assert(v.Spec.EngineNodeID, Equals, "")

	// Once the node is no longer requested, the volume waits for another
	// requesting node to have it available.
	delete(va.Spec.AttachmentTickets, "csi-node-1")
	vac.handleSharedBlockPrimaryHandover(va, v)
	c.Assert(v.Spec.NodeID, Equals, TestNode1)

	// An expansion in progress defers the handover.
	setEngineFrontendReady(secondary)
	c.Assert(efIndexer.Update(secondary), IsNil)
	v.Status.ExpansionRequired = true
	vac.handleSharedBlockPrimaryHandover(va, v)
	c.Assert(v.Spec.NodeID, Equals, TestNode1)
	v.Status.ExpansionRequired = false

	// The volume is handed over with the engine pinned to its node.
	vac.handleSharedBlockPrimaryHandover(va, v)
	c.Assert(v.Spec.NodeID, Equals, TestNode2)
	c.Assert(v.Spec.EngineNodeID, Equals, TestNode1)

	// A pending handover is canceled if the current node is requested again.
	va.Spec.AttachmentTickets["csi-node-1"] = newSharedBlockAttachmentTicket("csi-node-1", longhorn.AttacherTypeCSIAttacher, TestNode1)
	delete(va.Spec.AttachmentTickets, "csi-node-2")
	vac.handleSharedBlockPrimaryHandover(va, v)
	c.Assert(v.Spec.NodeID, Equals, TestNode1)
	c.Assert(v.Spec.EngineNodeID, Equals, TestNode1)

	// The engine is unpinned on detachment.
	va.Spec.AttachmentTickets = map[string]*longhorn.AttachmentTicket{}
	vac.handleVolumeDetachment(va, v)
	c.Assert(v.Spec.NodeID, Equals, "")
	c.Assert(v.Spec.EngineNodeID, Equals, "")
}

func (s *TestSuite) TestProcessSharedBlockPrimaryHandover(c *C) {
	vc, _, _ := newSharedBlockTestVolumeController(c)

	v := newSharedBlockVolume()
	v.Spec.NodeID = TestNode2
	v.Spec.EngineNodeID = TestNode1
	e := newEngineForVolume(v)
	e.Spec.NodeID = TestNode1
	primary := newEngineFrontendForVolume(v, e.Name, TestNode1, "")
	setEngineFrontendReady(primary)
	secondary := newSharedBlockSecondaryEngineFrontend(v, e.Name, TestNode2)
	efs := map[string]*longhorn.EngineFrontend{primary.Name: primary, secondary.Name: secondary}

	// The attach/detach state machine neither detaches the volume nor touches
	// the engine while the handover is pending.
	log := logrus.NewEntry(logrus.StandardLogger())
	c.Assert(vc.reconcileAttachDetachStateMachine(v, e, map[string]*longhorn.Replica{}, efs, false, log), IsNil)
	c.Assert(v.Status.State, Equals, longhorn.VolumeStateAttached)
	c.Assert(e.Spec.NodeID, Equals, TestNode1)

	// The handover waits for the engine frontend on the new node to be ready,
	// and for an expansion in progress to complete.
	c.Assert(vc.processSharedBlockPrimaryHandover(v, efs), IsNil)
	c.Assert(v.Status.CurrentNodeID, Equals, TestNode1)
	c.Assert(primary.Spec.Active, Equals, true)
	c.Assert(secondary.Spec.Active, Equals, false)

	setEngineFrontendReady(secondary)
	v.Status.ExpansionRequired = true
	c.Assert(vc.processSharedBlockPrimaryHandover(v, efs), IsNil)
	c.Assert(v.Status.CurrentNodeID, Equals, TestNode1)
	v.Status.ExpansionRequired = false

	c.Assert(vc.processSharedBlockPrimaryHandover(v, efs), IsNil)
	c.Assert(v.Status.CurrentNodeID, Equals, TestNode2)
	c.Assert(primary.Spec.Active, Equals, false)
	c.Assert(secondary.Spec.Active, Equals, true)
	c.Assert(primary.Spec.NodeID, Equals, TestNode1)

	// A partially persisted handover is completed once the new engine frontend
	// is ready, and is reverted to the current node until then.
	v.Status.CurrentNodeID = TestNode1
	secondary.Spec.Active = false
	secondary.Status.CurrentState = longhorn.InstanceStateStarting
	c.Assert(vc.processSharedBlockPrimaryHandover(v, efs), IsNil)
	c.Assert(v.Status.CurrentNodeID, Equals, TestNode1)
	c.Assert(primary.Spec.Active, Equals, true)
	c.Assert(secondary.Spec.Active, Equals, false)

	primary.Spec.Active = false
	setEngineFrontendReady(secondary)
	c.Assert(vc.processSharedBlockPrimaryHandover(v, efs), IsNil)
	c.Assert(v.Status.CurrentNodeID, Equals, TestNode2)
	c.Assert(primary.Spec.Active, Equals, false)
	c.Assert(secondary.Spec.Active, Equals, true)

	// A handover canceled after only its Active flags were persisted is
	// reverted, so the current engine frontend is not moved to another node.
	v.Spec.NodeID = TestNode2
	primary.Spec.Active = true
	secondary.Spec.Active = false
	c.Assert(vc.processSharedBlockPrimaryHandover(v, efs), IsNil)
	c.Assert(v.Status.CurrentNodeID, Equals, TestNode2)
	c.Assert(primary.Spec.Active, Equals, false)
	c.Assert(secondary.Spec.Active, Equals, true)
}

func (s *TestSuite) TestReconcileSharedBlockEngineFrontendsAfterHandover(c *C) {
	skipListerCheck := datastore.SkipListerCheck
	datastore.SkipListerCheck = true
	defer func() {
		datastore.SkipListerCheck = skipListerCheck
	}()

	vc, lhClient, informerFactories := newSharedBlockTestVolumeController(c)
	vaIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().VolumeAttachments().Informer().GetIndexer()

	v := newSharedBlockVolume()
	v.Spec.NodeID = TestNode2
	v.Spec.EngineNodeID = TestNode1

	e := newEngineForVolume(v)
	e.Spec.NodeID = TestNode1
	e.Spec.Active = true
	e.Status.CurrentState = longhorn.InstanceStateRunning
	e.Status.StorageIP = "10.0.0.1"
	e.Status.Port = 20001
	es := map[string]*longhorn.Engine{e.Name: e}

	primary := newEngineFrontendForVolume(v, e.Name, TestNode1, "")
	setEngineFrontendReady(primary)
	secondary := newSharedBlockSecondaryEngineFrontend(v, e.Name, TestNode2)
	setEngineFrontendReady(secondary)
	efs := map[string]*longhorn.EngineFrontend{primary.Name: primary, secondary.Name: secondary}
	for _, ef := range efs {
		_, err := lhClient.LonghornV1beta2().EngineFrontends(TestNamespace).Create(context.TODO(), ef, metav1.CreateOptions{})
		c.Assert(err, IsNil)
	}

	va := newVolumeAttachment(v.Name)
	va.Spec.AttachmentTickets = map[string]*longhorn.AttachmentTicket{
		"csi-node-2": newSharedBlockAttachmentTicket("csi-node-2", longhorn.AttacherTypeCSIAttacher, TestNode2),
	}
	c.Assert(vaIndexer.Add(va), IsNil)

	// The engine frontend on the node a pending handover moves to is kept.
	c.Assert(vc.reconcileSharedBlockEngineFrontends(v, es, efs), IsNil)
	c.Assert(efs, HasLen, 2)

	// After the handover, the engine frontend on the node no longer requested
	// is removed.
	c.Assert(vc.processSharedBlockPrimaryHandover(v, efs), IsNil)
	c.Assert(vc.reconcileSharedBlockEngineFrontends(v, es, efs), IsNil)
	c.Assert(efs, HasLen, 1)
	c.Assert(efs[secondary.Name], NotNil)
	c.Assert(v.Status.FrontendNodeIDs, DeepEquals, []string{TestNode2})

	// The handed over engine frontend keeps its name after it is reused on
	// another node, so a new secondary one on its original node gets another
	// name.
	secondary.Spec.NodeID = testSharedBlockNode3
	v.Spec.NodeID = testSharedBlockNode3
	v.Status.CurrentNodeID = testSharedBlockNode3
	c.Assert(vc.reconcileSharedBlockEngineFrontends(v, es, efs), IsNil)
	c.Assert(efs, HasLen, 2)
	newName := types.GenerateSharedBlockEngineFrontendNameForVolume(v.Name, TestNode2) + "-1"
	c.Assert(efs[newName], NotNil)
	c.Assert(efs[newName].Spec.NodeID, Equals, TestNode2)
	c.Assert(efs[newName].Spec.Active, Equals, false)
}

func (s *TestSuite) TestProcessEngineSwitchoverRecordsSharedBlockEngineNode(c *C) {
	vc, _, _ := newSharedBlockTestVolumeController(c)

	// After a handover, v.Status.CurrentNodeID no longer points to the engine
	// node, which the instance manager live upgrade check relies on.
	v := newSharedBlockVolume()
	v.Spec.NodeID = TestNode2
	v.Spec.EngineNodeID = TestNode1
	v.Status.CurrentNodeID = TestNode2

	e := newEngineForVolume(v)
	e.Spec.NodeID = TestNode1
	e.Spec.Active = true
	es := map[string]*longhorn.Engine{e.Name: e}

	c.Assert(vc.processEngineSwitchover(v, es, nil, nil), IsNil)
	c.Assert(v.Status.CurrentEngineNodeID, Equals, TestNode1)
	c.Assert(v.Status.SwitchoverState, Equals, longhorn.VolumeSwitchoverStateEmpty)
}
