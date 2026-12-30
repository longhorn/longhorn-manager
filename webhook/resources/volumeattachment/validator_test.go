package volumeattachment

import (
	"testing"

	"github.com/stretchr/testify/require"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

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
