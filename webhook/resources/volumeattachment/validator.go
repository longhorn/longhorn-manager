package volumeattachment

import (
	"encoding/json"
	"fmt"
	"reflect"

	"github.com/cockroachdb/errors"

	"k8s.io/apimachinery/pkg/runtime"

	admissionregv1 "k8s.io/api/admissionregistration/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	lhtypes "github.com/longhorn/go-common-libs/types"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"
	"github.com/longhorn/longhorn-manager/webhook/admission"
	"github.com/longhorn/longhorn-manager/webhook/common"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	werror "github.com/longhorn/longhorn-manager/webhook/error"
)

type volumeAttachmentValidator struct {
	admission.DefaultValidator
	ds *datastore.DataStore
}

func NewValidator(ds *datastore.DataStore) admission.Validator {
	return &volumeAttachmentValidator{ds: ds}
}

func (v *volumeAttachmentValidator) Resource() admission.Resource {
	return admission.Resource{
		Name:       "volumeattachments",
		Scope:      admissionregv1.NamespacedScope,
		APIGroup:   longhorn.SchemeGroupVersion.Group,
		APIVersion: longhorn.SchemeGroupVersion.Version,
		ObjectType: &longhorn.VolumeAttachment{},
		OperationTypes: []admissionregv1.OperationType{
			admissionregv1.Create,
			admissionregv1.Update,
		},
	}
}

func (v *volumeAttachmentValidator) Create(request *admission.Request, newObj runtime.Object) error {
	va, ok := newObj.(*longhorn.VolumeAttachment)
	if !ok {
		return werror.NewInvalidError(fmt.Sprintf("%v is not a *longhorn.VolumeAttachment", newObj), "")
	}

	return verifyAttachmentTicketIDConsistency(va.Spec.AttachmentTickets)
}

func (v *volumeAttachmentValidator) Update(request *admission.Request, oldObj runtime.Object, newObj runtime.Object) error {
	oldVA, ok := oldObj.(*longhorn.VolumeAttachment)
	if !ok {
		return werror.NewInvalidError(fmt.Sprintf("%v is not a *longhorn.VolumeAttachment", oldObj), "")
	}
	newVA, ok := newObj.(*longhorn.VolumeAttachment)
	if !ok {
		return werror.NewInvalidError(fmt.Sprintf("%v is not a *longhorn.VolumeAttachment", newObj), "")
	}
	isRemovingLonghornFinalizer, err := common.IsRemovingLonghornFinalizer(oldObj, newObj)
	if err != nil {
		err = errors.Wrap(err, "failed to check if removing longhorn.io finalizer from deleted object")
		return werror.NewInvalidError(err.Error(), "")
	} else if isRemovingLonghornFinalizer {
		// We always allow the removal of the longhorn.io finalizer while an object is being deleted. It is the
		// controller's responsibility to wait for the correct conditions to attempt to remove it.
		return nil
	}

	if newVA.Spec.Volume != oldVA.Spec.Volume {
		return werror.NewInvalidError("spec.volume field is immutable", "spec.volume")
	}

	if len(oldVA.OwnerReferences) != 0 && !reflect.DeepEqual(newVA.OwnerReferences, oldVA.OwnerReferences) {
		return werror.NewInvalidError("VolumeAttachment's OwnerReferences field is immutable", "metadata.ownerReferences")
	}

	if _, ok := oldVA.Labels[types.LonghornLabelVolume]; ok && newVA.Labels[types.LonghornLabelVolume] != oldVA.Labels[types.LonghornLabelVolume] {
		return werror.NewInvalidError(fmt.Sprintf("label %v is immutable", types.LonghornLabelVolume), "metadata.labels")
	}

	volume, err := v.ds.GetVolumeRO(newVA.Spec.Volume)
	if err != nil {
		err = errors.Wrapf(err, "failed to get volume %v for validating volumeattachment update", newVA.Spec.Volume)
		return werror.NewInvalidError(err.Error(), "spec.volume")
	}

	if err := v.verifyTicketCountForMigratableVolume(newVA, volume); err != nil {
		return err
	}

	if err := v.verifyStrictLocalVolumeAttachment(newVA, volume); err != nil {
		return err
	}

	if err := v.verifyAttachmentOnInitiatorOnlyNode(oldVA, newVA, volume); err != nil {
		return err
	}

	return verifyAttachmentTicketIDConsistency(newVA.Spec.AttachmentTickets)
}

// verifyAttachmentOnInitiatorOnlyNode rejects new tickets that an initiator-only node cannot serve. A
// ticket that the running attachment already serves passes, so the snapshots and backups of a volume
// whose node was labeled later keep working.
func (v *volumeAttachmentValidator) verifyAttachmentOnInitiatorOnlyNode(oldVA, newVA *longhorn.VolumeAttachment, vol *longhorn.Volume) error {
	if !types.IsDataEngineV2(vol.Spec.DataEngine) {
		return nil
	}
	placementReason := ""
	if vol.Spec.DataLayout.Type != longhorn.VolumeDataLayoutTypeSharded &&
		(vol.Spec.DataLocality == longhorn.DataLocalityBestEffort || vol.Spec.DataLocality == longhorn.DataLocalityStrictLocal) {
		// The first replica and the attach node wait for each other, so not even a ticket with the frontend
		// disabled gets through.
		scheduled, err := v.ds.HasVolumeReplicaOnV2TargetNode(vol.Name)
		if err != nil {
			return werror.NewInternalError(err.Error())
		}
		if !scheduled {
			placementReason = fmt.Sprintf("data locality %v keeps a replica on the attach node", vol.Spec.DataLocality)
		}
	}

	for id, ticket := range newVA.Spec.AttachmentTickets {
		disableFrontend := ticket.Parameters[longhorn.AttachmentParameterDisableFrontend]
		if oldTicket, ok := oldVA.Spec.AttachmentTickets[id]; ok && oldTicket.NodeID == ticket.NodeID &&
			oldTicket.Parameters[longhorn.AttachmentParameterDisableFrontend] == disableFrontend {
			continue
		}
		if ticket.NodeID == "" {
			continue
		}
		// The share manager attaches a regular RWX volume; a CSI ticket only mounts it over NFS.
		if util.IsRegularRWXVolume(vol) && ticket.Type == longhorn.AttacherTypeCSIAttacher {
			continue
		}
		if ridesOnAttachment(vol, ticket) {
			continue
		}
		reason := types.V2InitiatorOnlyUnsupportedReason(vol, types.AttachmentDisablesFrontend(vol, ticket.Parameters))
		if reason == "" {
			reason = placementReason
		}
		if reason == "" {
			if !util.IsMigratableVolume(vol) || ticket.Type != longhorn.AttacherTypeCSIAttacher || !hasCSITicketOnOtherNode(newVA, ticket.NodeID) {
				continue
			}
			reason = "a live migration destination runs the migration engine"
		}
		initiatorOnly, err := v.ds.IsV2DataEngineInitiatorOnlyForNode(ticket.NodeID)
		if err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return werror.NewInternalError(err.Error())
		}
		if initiatorOnly {
			return werror.NewInvalidError(fmt.Sprintf("cannot attach volume %v to node %v: the node is v2 initiator-only and %v", vol.Name, ticket.NodeID, reason), "spec.attachmentTickets")
		}
	}
	return nil
}

// ridesOnAttachment returns whether the volume already runs the attachment the ticket asks for, by the
// same rules as the volume attachment controller (shouldDoDetach, verifyAttachmentParameters).
func ridesOnAttachment(vol *longhorn.Volume, ticket *longhorn.AttachmentTicket) bool {
	if vol.Status.State != longhorn.VolumeStateAttached || vol.Status.CurrentNodeID != ticket.NodeID || vol.Spec.NodeID != ticket.NodeID {
		return false
	}
	switch ticket.Parameters[longhorn.AttachmentParameterDisableFrontend] {
	case "", longhorn.FalseValue:
		return !vol.Spec.DisableFrontend
	case longhorn.TrueValue:
		return vol.Spec.DisableFrontend
	}
	return true
}

func hasCSITicketOnOtherNode(va *longhorn.VolumeAttachment, nodeID string) bool {
	for _, ticket := range va.Spec.AttachmentTickets {
		if ticket.Type == longhorn.AttacherTypeCSIAttacher && ticket.NodeID != "" && ticket.NodeID != nodeID {
			return true
		}
	}
	return false
}

func verifyAttachmentTicketIDConsistency(attachmentTickets map[string]*longhorn.AttachmentTicket) error {
	for ticketID, ticket := range attachmentTickets {
		if ticketID != ticket.ID {
			return werror.NewInvalidError(fmt.Sprintf("the attachmentTickets map contains inconsistent attachment ticket ID: %v vs %v", ticketID, ticket.ID), "")
		}
	}
	return nil
}

func (v *volumeAttachmentValidator) verifyTicketCountForMigratableVolume(va *longhorn.VolumeAttachment, vol *longhorn.Volume) error {
	if !util.IsMigratableVolume(vol) {
		return nil
	}

	numCSITickets := 0
	for _, ticket := range va.Spec.AttachmentTickets {
		if ticket.Type == longhorn.AttacherTypeCSIAttacher {
			numCSITickets++
		}
	}

	switch {
	case numCSITickets < 2:
		return nil
	case numCSITickets == 2:
		if vol.Status.State != longhorn.VolumeStateAttached {
			msg := fmt.Sprintf("cannot have second CSI ticket for migratable volume %v while it is in state %v", vol.Name, vol.Status.State)
			return werror.NewInvalidError(msg, "spec.attachmentTickets")
		}

		if !vol.Spec.Encrypted {
			return nil
		}

		// The CLI API version is a property of a V1 engine image. A V2 volume has no engine image (GetDataEngineImageCLIAPIVersion returns 0 for it),
		// so the check does not apply to it and must not reject it.
		if !types.IsDataEngineV1(vol.Spec.DataEngine) {
			return nil
		}

		cliAPIVersion, err := v.ds.GetDataEngineImageCLIAPIVersion(vol.Status.CurrentImage, vol.Spec.DataEngine)
		if err != nil {
			err = errors.Wrapf(err, "failed to get CLI API version for validating volumeattachment update for volume %v", va.Spec.Volume)
			return werror.NewInvalidError(err.Error(), "spec.volume")
		}
		if cliAPIVersion < lhtypes.CliAPIVersionForSupportingExtendLuks2HeaderSize {
			msg := fmt.Sprintf("cannot migrate volume %v with engine image %v because its CLI API version %v is less than %v required for encrypted volumes", vol.Name, vol.Status.CurrentImage, cliAPIVersion, lhtypes.CliAPIVersionForSupportingExtendLuks2HeaderSize)
			return werror.NewInvalidError(msg, "spec.attachmentTickets")
		}

		return nil
	default:
		ticketsJson, _ := json.Marshal(va.Spec.AttachmentTickets)
		msg := fmt.Sprintf("cannot have more than 2 CSI tickets for migratable volume %v: %s", vol.Name, ticketsJson)
		return werror.NewInvalidError(msg, "spec.attachmentTickets")
	}
}

func (v *volumeAttachmentValidator) verifyStrictLocalVolumeAttachment(va *longhorn.VolumeAttachment, vol *longhorn.Volume) error {
	if vol.Spec.DataLocality != longhorn.DataLocalityStrictLocal {
		return nil
	}

	replicas, err := v.ds.ListVolumeReplicas(vol.Name)
	if err != nil {
		err = errors.Wrapf(err, "failed to get replicas for volume %v", vol.Name)
		return werror.NewInvalidError(err.Error(), "spec.volume")
	}

	if len(replicas) == 0 {
		// Nothing is placed yet, so there is no replica node to stay on.
		// Rejecting here would also block the detach of a volume whose
		// replica never scheduled, making the volume undeletable.
		return nil
	}

	if len(replicas) != 1 {
		err := fmt.Errorf("BUG: replica should be 1 for %v volume %v", longhorn.DataLocalityStrictLocal, vol.Name)
		return werror.NewInvalidError(err.Error(), "spec.volume")
	}

	var replica *longhorn.Replica
	for _, r := range replicas {
		replica = r
		break
	}

	// Allow initial attachment when replica is not yet bound to a node.
	if replica.Spec.NodeID == "" {
		return nil
	}

	if vol.Spec.NodeID != "" && replica.Spec.NodeID != vol.Spec.NodeID {
		err := fmt.Errorf("invalid VolumeAttachment update for volume %v: data locality %v requires the volume and replica to stay on the same node, but volume is on node %v and replica is on node %v",
			vol.Name, longhorn.DataLocalityStrictLocal, vol.Spec.NodeID, replica.Spec.NodeID)
		return werror.NewInvalidError(err.Error(), "spec.attachmentTickets")
	}

	for _, ticket := range va.Spec.AttachmentTickets {
		if ticket.NodeID != "" && ticket.NodeID != replica.Spec.NodeID {
			err := fmt.Errorf("invalid VolumeAttachment update for volume %v: data locality %v requires the volume and replica to stay on the same node, but ticket is on node %v and replica is on node %v",
				vol.Name, longhorn.DataLocalityStrictLocal, ticket.NodeID, replica.Spec.NodeID)
			return werror.NewInvalidError(err.Error(), "spec.attachmentTickets")
		}
	}

	return nil
}
