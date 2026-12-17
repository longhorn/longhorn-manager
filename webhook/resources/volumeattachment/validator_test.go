package volumeattachment

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	corev1 "k8s.io/api/core/v1"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kubefake "k8s.io/client-go/kubernetes/fake"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
)

func TestVerifyAttachmentOnInitiatorOnlyNode(t *testing.T) {
	const (
		compute = "compute"
		storage = "storage"
	)
	ticket := func(nodeID string) map[string]*longhorn.AttachmentTicket {
		return map[string]*longhorn.AttachmentTicket{"t1": {ID: "t1", Type: longhorn.AttacherTypeCSIAttacher, NodeID: nodeID}}
	}
	migration := func(sourceNode, destinationNode string, destinationType longhorn.AttacherType) map[string]*longhorn.AttachmentTicket {
		return map[string]*longhorn.AttachmentTicket{
			"t1": {ID: "t1", Type: longhorn.AttacherTypeCSIAttacher, NodeID: sourceNode},
			"t2": {ID: "t2", Type: destinationType, NodeID: destinationNode},
		}
	}
	csi := longhorn.AttacherTypeCSIAttacher
	frontendDisabled := func(nodeID string) map[string]*longhorn.AttachmentTicket {
		return map[string]*longhorn.AttachmentTicket{"t1": {ID: "t1", Type: longhorn.AttacherTypeSnapshotController, NodeID: nodeID,
			Parameters: map[string]string{longhorn.AttachmentParameterDisableFrontend: longhorn.TrueValue}}}
	}

	frontendOff := func(nodeID string) map[string]*longhorn.AttachmentTicket {
		t := ticket(nodeID)
		t["t1"].Parameters = map[string]string{longhorn.AttachmentParameterDisableFrontend: longhorn.TrueValue}
		return t
	}
	shareManager := func(nodeID string) map[string]*longhorn.AttachmentTicket {
		return map[string]*longhorn.AttachmentTicket{"sm": {ID: "sm", Type: longhorn.AttacherTypeShareManagerController, NodeID: nodeID}}
	}
	nfsClient := func(shareManagerNode, clientNode string) map[string]*longhorn.AttachmentTicket {
		t := shareManager(shareManagerNode)
		t["csi"] = &longhorn.AttachmentTicket{ID: "csi", Type: longhorn.AttacherTypeCSIAttacher, NodeID: clientNode}
		return t
	}
	anyFrontend := func(nodeID string) map[string]*longhorn.AttachmentTicket {
		return map[string]*longhorn.AttachmentTicket{"t1": {ID: "t1", Type: longhorn.AttacherTypeSnapshotController, NodeID: nodeID,
			Parameters: map[string]string{longhorn.AttachmentParameterDisableFrontend: longhorn.AnyValue}}}
	}

	testCases := []struct {
		name             string
		dataEngine       longhorn.DataEngineType
		frontend         longhorn.VolumeFrontend
		migratable       bool
		dataLocality     longhorn.DataLocality
		sharded          bool
		scheduledReplica bool
		replicaNode      string
		oldTickets       map[string]*longhorn.AttachmentTicket
		newTickets       map[string]*longhorn.AttachmentTicket
		expectedErrorMsg string
		// volumeFrontendDisabled is spec.disableFrontend of the volume, which a ticket accepting any frontend keeps.
		volumeFrontendDisabled bool
		attachedNode           string
		// detaching leaves spec.nodeID empty while the volume is still attached, as right after the last
		// ticket of the node goes away.
		detaching  bool
		regularRWX bool
	}{
		{name: "regular RWX ublk NFS client on initiator-only node", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendUblk, regularRWX: true, attachedNode: storage, oldTickets: shareManager(storage), newTickets: nfsClient(storage, compute)},
		{name: "regular RWX sharded NFS client on initiator-only node", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendBlockDev, sharded: true, regularRWX: true, attachedNode: storage, oldTickets: shareManager(storage), newTickets: nfsClient(storage, compute)},
		{name: "regular RWX best-effort NFS client on initiator-only node", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendBlockDev, dataLocality: longhorn.DataLocalityBestEffort, regularRWX: true, attachedNode: storage, oldTickets: shareManager(storage), newTickets: nfsClient(storage, compute)},
		{name: "ublk snapshot ticket rides on an attachment made before the label", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendUblk, attachedNode: compute, newTickets: anyFrontend(compute)},
		{name: "sharded snapshot ticket rides on an attachment made before the label", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendBlockDev, sharded: true, attachedNode: compute, newTickets: anyFrontend(compute)},
		{name: "regular RWX ublk share manager on initiator-only node", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendUblk, regularRWX: true, newTickets: shareManager(compute), expectedErrorMsg: "frontend ublk"},
		{name: "v2 ublk to initiator-only node", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendUblk, newTickets: ticket(compute), expectedErrorMsg: "initiator-only"},
		{name: "v2 ublk to full node", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendUblk, newTickets: ticket(storage)},
		{name: "v2 blockdev to initiator-only node", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendBlockDev, newTickets: ticket(compute)},
		{name: "v1 ublk field to initiator-only node", dataEngine: longhorn.DataEngineTypeV1, frontend: longhorn.VolumeFrontendUblk, newTickets: ticket(compute)},
		{name: "existing ticket unchanged", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendUblk, oldTickets: ticket(compute), newTickets: ticket(compute)},
		{name: "ticket moved to initiator-only node", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendUblk, oldTickets: ticket(storage), newTickets: ticket(compute), expectedErrorMsg: "initiator-only"},
		{name: "ticket on an unknown node", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendUblk, newTickets: ticket("missing")},
		{name: "v2 migration to initiator-only node", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendBlockDev, migratable: true, oldTickets: ticket(storage), newTickets: migration(storage, compute, csi), expectedErrorMsg: "live migration destination"},
		{name: "v2 migration away from initiator-only node", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendBlockDev, migratable: true, oldTickets: ticket(compute), newTickets: migration(compute, storage, csi)},
		{name: "first attach of migratable volume to initiator-only node", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendBlockDev, migratable: true, newTickets: ticket(compute)},
		{name: "non-CSI ticket on initiator-only node is not a migration", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendBlockDev, migratable: true, oldTickets: ticket(storage), newTickets: migration(storage, compute, longhorn.AttacherTypeSnapshotController)},
		{name: "v2 best-effort to initiator-only node", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendBlockDev, dataLocality: longhorn.DataLocalityBestEffort, newTickets: ticket(compute), expectedErrorMsg: "data locality best-effort"},
		{name: "v2 best-effort with a scheduled replica to initiator-only node", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendBlockDev, dataLocality: longhorn.DataLocalityBestEffort, scheduledReplica: true, newTickets: ticket(compute)},
		{name: "v2 strict-local with a scheduled replica to initiator-only node", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendBlockDev, dataLocality: longhorn.DataLocalityStrictLocal, scheduledReplica: true, newTickets: ticket(compute)},
		{name: "v2 strict-local to initiator-only node", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendBlockDev, dataLocality: longhorn.DataLocalityStrictLocal, newTickets: ticket(compute), expectedErrorMsg: "data locality strict-local"},
		{name: "v2 best-effort to full node", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendBlockDev, dataLocality: longhorn.DataLocalityBestEffort, newTickets: ticket(storage)},
		{name: "v2 data locality disabled to initiator-only node", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendBlockDev, dataLocality: longhorn.DataLocalityDisabled, newTickets: ticket(compute)},
		{name: "v1 best-effort to initiator-only node", dataEngine: longhorn.DataEngineTypeV1, frontend: longhorn.VolumeFrontendBlockDev, dataLocality: longhorn.DataLocalityBestEffort, newTickets: ticket(compute)},
		{name: "v2 sharded to initiator-only node", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendBlockDev, sharded: true, newTickets: ticket(compute), expectedErrorMsg: "sharded volume"},
		{name: "v2 ublk with the frontend disabled", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendUblk, newTickets: frontendDisabled(compute)},
		{name: "v2 best-effort with the frontend disabled", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendBlockDev, dataLocality: longhorn.DataLocalityBestEffort, scheduledReplica: true, newTickets: frontendDisabled(compute)},
		{name: "v2 best-effort never scheduled with the frontend disabled", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendBlockDev, dataLocality: longhorn.DataLocalityBestEffort, newTickets: frontendDisabled(compute), expectedErrorMsg: "data locality best-effort"},
		{name: "v2 ublk best-effort never scheduled with the frontend disabled", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendUblk, dataLocality: longhorn.DataLocalityBestEffort, newTickets: frontendDisabled(compute), expectedErrorMsg: "data locality best-effort"},
		{name: "v2 strict-local with a scheduled replica and the frontend disabled", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendBlockDev, dataLocality: longhorn.DataLocalityStrictLocal, scheduledReplica: true, newTickets: frontendDisabled(compute)},
		{name: "v2 best-effort whose only replica is on an initiator-only node", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendBlockDev, dataLocality: longhorn.DataLocalityBestEffort, replicaNode: compute, newTickets: frontendDisabled(compute), expectedErrorMsg: "data locality best-effort"},
		{name: "v2 best-effort whose only replica is on an initiator-only node it is attached to", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendBlockDev, dataLocality: longhorn.DataLocalityBestEffort, replicaNode: compute, attachedNode: compute, newTickets: anyFrontend(compute)},
		{name: "v2 best-effort whose only replica is on an initiator-only node it is attached to, ticket turning the frontend off", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendBlockDev, dataLocality: longhorn.DataLocalityBestEffort, replicaNode: compute, attachedNode: compute, oldTickets: ticket(compute), newTickets: frontendOff(compute), expectedErrorMsg: "data locality best-effort"},
		{name: "v2 best-effort whose only replica is on an initiator-only node it is detaching from", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendBlockDev, dataLocality: longhorn.DataLocalityBestEffort, replicaNode: compute, attachedNode: compute, detaching: true, newTickets: anyFrontend(compute), expectedErrorMsg: "data locality best-effort"},
		{name: "v2 best-effort whose only replica is on an initiator-only node, attached to another node", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendBlockDev, dataLocality: longhorn.DataLocalityBestEffort, replicaNode: compute, attachedNode: storage, newTickets: anyFrontend(compute), expectedErrorMsg: "data locality best-effort"},
		{name: "v2 ublk ticket accepting any frontend on a volume with the frontend disabled", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendUblk, volumeFrontendDisabled: true, newTickets: anyFrontend(compute)},
		{name: "v2 ublk ticket accepting any frontend on a volume with the frontend on", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendUblk, newTickets: anyFrontend(compute), expectedErrorMsg: "initiator-only"},
		{name: "v2 ublk ticket turning the frontend on", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendUblk, oldTickets: frontendDisabled(compute), newTickets: ticket(compute), expectedErrorMsg: "initiator-only"},
		{name: "v2 sharded with the frontend disabled", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendBlockDev, sharded: true, newTickets: frontendDisabled(compute), expectedErrorMsg: "sharded volume"},
		{name: "v2 sharded to full node", dataEngine: longhorn.DataEngineTypeV2, frontend: longhorn.VolumeFrontendBlockDev, sharded: true, newTickets: ticket(storage)},
		{name: "v1 migration to initiator-only node", dataEngine: longhorn.DataEngineTypeV1, frontend: longhorn.VolumeFrontendBlockDev, migratable: true, oldTickets: ticket(storage), newTickets: migration(storage, compute, csi)},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			kubeClient := kubefake.NewSimpleClientset()                // nolint: staticcheck
			lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
			extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
			informerFactories := util.NewInformerFactories("longhorn-system", kubeClient, lhClient, 0)
			ds := datastore.NewDataStoreForGlobal("longhorn-system", lhClient, kubeClient, extensionsClient, informerFactories)
			require.NoError(t, ds.KubeNodeInformer.GetStore().Add(&corev1.Node{ObjectMeta: metav1.ObjectMeta{
				Name: compute, Labels: map[string]string{types.NodeV2DataEngineInitiatorOnlyLabelKey: types.NodeV2DataEngineInitiatorOnlyLabelTrue},
			}}))
			require.NoError(t, ds.KubeNodeInformer.GetStore().Add(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: storage}}))

			vol := &longhorn.Volume{
				ObjectMeta: metav1.ObjectMeta{Name: "vol"},
				Spec:       longhorn.VolumeSpec{DataEngine: tc.dataEngine, Frontend: tc.frontend, DataLocality: tc.dataLocality, DisableFrontend: tc.volumeFrontendDisabled},
			}
			if tc.sharded {
				vol.Spec.DataLayout.Type = longhorn.VolumeDataLayoutTypeSharded
			}
			if tc.attachedNode != "" {
				vol.Status.State = longhorn.VolumeStateAttached
				vol.Status.CurrentNodeID = tc.attachedNode
				if !tc.detaching {
					vol.Spec.NodeID = tc.attachedNode
				}
			}
			if tc.migratable {
				vol.Spec.Migratable = true
				vol.Spec.AccessMode = longhorn.AccessModeReadWriteMany
			}
			if tc.regularRWX {
				vol.Spec.AccessMode = longhorn.AccessModeReadWriteMany
			}
			replica := &longhorn.Replica{ObjectMeta: metav1.ObjectMeta{Name: "vol-r", Namespace: "longhorn-system", Labels: types.GetVolumeLabels(vol.Name)}}
			if tc.scheduledReplica {
				replica.Spec.NodeID = storage
			}
			if tc.replicaNode != "" {
				replica.Spec.NodeID = tc.replicaNode
			}
			require.NoError(t, ds.ReplicaInformer.GetStore().Add(replica))
			oldVA := &longhorn.VolumeAttachment{Spec: longhorn.VolumeAttachmentSpec{AttachmentTickets: tc.oldTickets}}
			newVA := &longhorn.VolumeAttachment{Spec: longhorn.VolumeAttachmentSpec{AttachmentTickets: tc.newTickets}}

			v := &volumeAttachmentValidator{ds: ds}
			err := v.verifyAttachmentOnInitiatorOnlyNode(oldVA, newVA, vol)
			if tc.expectedErrorMsg == "" {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.expectedErrorMsg)
		})
	}
}

func TestEncryptedMigrationTickets(t *testing.T) {
	vol := &longhorn.Volume{
		Spec: longhorn.VolumeSpec{
			DataEngine: longhorn.DataEngineTypeV2,
			AccessMode: longhorn.AccessModeReadWriteMany,
			Migratable: true,
			Encrypted:  true,
		},
		Status: longhorn.VolumeStatus{State: longhorn.VolumeStateAttached},
	}
	va := &longhorn.VolumeAttachment{}
	va.Spec.AttachmentTickets = map[string]*longhorn.AttachmentTicket{
		"source": {Type: longhorn.AttacherTypeCSIAttacher},
		"target": {Type: longhorn.AttacherTypeCSIAttacher},
	}
	v := &volumeAttachmentValidator{}
	require.NoError(t, v.verifyTicketCountForMigratableVolume(va, vol))

	vol.Spec.DataEngine = longhorn.DataEngineTypeV1
	require.ErrorContains(t, v.verifyTicketCountForMigratableVolume(va, vol), "empty image name")

	vol.Spec.DataEngine = longhorn.DataEngineTypeV2
	vol.Status.State = longhorn.VolumeStateDetached
	require.ErrorContains(t, v.verifyTicketCountForMigratableVolume(va, vol), "cannot have second CSI ticket")

	vol.Status.State = longhorn.VolumeStateAttached
	va.Spec.AttachmentTickets["third"] = &longhorn.AttachmentTicket{Type: longhorn.AttacherTypeCSIAttacher}
	require.ErrorContains(t, v.verifyTicketCountForMigratableVolume(va, vol), "more than 2 CSI tickets")
}
