package snapshot

import (
	"fmt"
	"reflect"
	"sort"
	"strings"

	"k8s.io/apimachinery/pkg/runtime"

	admissionregv1 "k8s.io/api/admissionregistration/v1"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"
	"github.com/longhorn/longhorn-manager/webhook/admission"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	werror "github.com/longhorn/longhorn-manager/webhook/error"
)

type snapshotValidator struct {
	admission.DefaultValidator
	ds *datastore.DataStore
}

func NewValidator(ds *datastore.DataStore) admission.Validator {
	return &snapshotValidator{ds: ds}
}

func (o *snapshotValidator) Resource() admission.Resource {
	return admission.Resource{
		Name:       "snapshots",
		Scope:      admissionregv1.NamespacedScope,
		APIGroup:   longhorn.SchemeGroupVersion.Group,
		APIVersion: longhorn.SchemeGroupVersion.Version,
		ObjectType: &longhorn.Snapshot{},
		OperationTypes: []admissionregv1.OperationType{
			admissionregv1.Create,
			admissionregv1.Update,
			admissionregv1.Delete,
		},
	}
}

func (o *snapshotValidator) Create(request *admission.Request, newObj runtime.Object) error {
	snapshot, ok := newObj.(*longhorn.Snapshot)
	if !ok {
		return werror.NewInvalidError(fmt.Sprintf("%v is not a *longhorn.Snapshot", newObj), "")
	}

	if err := util.VerifySnapshotLabels(snapshot.Labels); err != nil {
		return werror.NewInvalidError(err.Error(), "")
	}

	if snapshot.Spec.Volume == "" {
		return werror.NewInvalidError("spec.volume is required", "spec.volume")
	}

	// A missing volume skips both volume checks instead of rejecting the
	// snapshot: the snapshot controller also creates Snapshot CRs for
	// engine-reported snapshots, e.g. while the volume is being deleted, and
	// those creations predate this validation. Any other lookup error still
	// rejects, so a transient one cannot admit a snapshot unchecked.
	volume, err := o.ds.GetVolumeRO(snapshot.Spec.Volume)
	if err != nil {
		if datastore.ErrorIsNotFound(err) {
			return nil
		}
		return werror.NewInternalError(fmt.Sprintf("failed to get volume %v: %v", snapshot.Spec.Volume, err))
	}
	if types.IsLegacyLinkedCloneVolume(volume) {
		return werror.NewInvalidError("cannot create snapshots for legacy linked-clone volumes", "spec.volume")
	}
	if err := validateLocalVolumeSnapshot(volume); err != nil {
		return err
	}

	return nil
}

// validateLocalVolumeSnapshot rejects snapshots of local data engine volumes
// until the engine implements them; otherwise the Snapshot CR would be created
// and retry against an instance manager that answers Unimplemented.
func validateLocalVolumeSnapshot(volume *longhorn.Volume) error {
	if !types.IsDataEngineLocal(volume.Spec.DataEngine) {
		return nil
	}
	return werror.NewInvalidError(fmt.Sprintf("snapshots are not supported for local data engine volume %v yet", volume.Name), "spec.volume")
}

func (o *snapshotValidator) Update(request *admission.Request, oldObj runtime.Object, newObj runtime.Object) error {
	oldSnapshot, ok := oldObj.(*longhorn.Snapshot)
	if !ok {
		return werror.NewInvalidError(fmt.Sprintf("%v is not a *longhorn.Snapshot", oldObj), "")
	}
	newSnapshot, ok := newObj.(*longhorn.Snapshot)
	if !ok {
		return werror.NewInvalidError(fmt.Sprintf("%v is not a *longhorn.Snapshot", newObj), "")
	}

	if newSnapshot.Spec.Volume != oldSnapshot.Spec.Volume {
		return werror.NewInvalidError("spec.volume field is immutable", "spec.volume")
	}

	if len(oldSnapshot.OwnerReferences) != 0 && !reflect.DeepEqual(newSnapshot.OwnerReferences, oldSnapshot.OwnerReferences) {
		return werror.NewInvalidError("snapshot OwnerReferences field is immutable", "metadata.ownerReferences")
	}

	if _, ok := oldSnapshot.Labels[types.LonghornLabelVolume]; ok && newSnapshot.Labels[types.LonghornLabelVolume] != oldSnapshot.Labels[types.LonghornLabelVolume] {
		return werror.NewInvalidError(fmt.Sprintf("label %v is immutable", types.LonghornLabelVolume), "metadata.labels")
	}

	// The label routes member snapshot events to the owning group and marks
	// membership; adding, changing, or removing it would detach the snapshot
	// from its group without the group ever seeing an event for it.
	snapshotGroupLabelKey := types.GetLonghornLabelKey(types.LonghornLabelSnapshotGroup)
	if oldSnapshot.Labels[snapshotGroupLabelKey] != newSnapshot.Labels[snapshotGroupLabelKey] {
		return werror.NewInvalidError(fmt.Sprintf("label %v is immutable", snapshotGroupLabelKey), "metadata.labels")
	}

	return nil
}

func (o *snapshotValidator) Delete(request *admission.Request, oldObj runtime.Object) error {
	snapshot, ok := oldObj.(*longhorn.Snapshot)
	if !ok {
		return werror.NewInvalidError(fmt.Sprintf("%v is not a *longhorn.Snapshot", oldObj), "")
	}

	isEntrypoint, cloneNames, err := o.ds.IsSnapshotLinkedCloneEntrypoint(snapshot.Name)
	if err != nil {
		return werror.NewInternalError(fmt.Sprintf(
			"failed to check if snapshot %v is a linked-clone entrypoint: %v",
			snapshot.Name, err))
	}
	if isEntrypoint {
		sort.Strings(cloneNames)
		return werror.NewForbiddenError(fmt.Sprintf(
			"cannot delete snapshot %v: it is the entrypoint for linked-clone volume(s): %v",
			snapshot.Name, strings.Join(cloneNames, ", ")))
	}

	return nil
}
