package api

import (
	"fmt"
	"net/http"

	"github.com/cockroachdb/errors"
	"github.com/gorilla/mux"
	"github.com/sirupsen/logrus"

	"github.com/rancher/go-rancher/api"
	"github.com/rancher/go-rancher/client"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/manager"
	"github.com/longhorn/longhorn-manager/metrics_collector/registry"
	"github.com/longhorn/longhorn-manager/types"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

type HandleFuncWithError func(http.ResponseWriter, *http.Request) error

func HandleError(s *client.Schemas, t HandleFuncWithError) http.Handler {
	return api.ApiHandler(s, http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		if err := t(rw, req); err != nil {
			logrus.WithError(err).Warnf("HTTP handling error")

			statusCode := http.StatusInternalServerError
			if datastore.ErrorIsNotFound(err) {
				statusCode = http.StatusNotFound
			}
			writeErr(rw, req, err, statusCode)
		}
	}))
}

func writeErr(rw http.ResponseWriter, req *http.Request, err error, statusCode int) {
	apiContext := api.GetApiContext(req)
	rw.WriteHeader(statusCode)
	writeErr := apiContext.WriteResource(&client.ServerApiError{
		Resource: client.Resource{
			Type: "error",
		},
		Status:  statusCode,
		Code:    http.StatusText(statusCode),
		Message: err.Error(),
	})
	if writeErr != nil {
		logrus.WithError(writeErr).Errorf("Failed to write error %v", err)
	}
}

func NewRouter(s *Server) *mux.Router {
	r, _ := newRouter(s)
	return r
}

// newRouter also returns the registry of the permissions the routes declare.
//
// Every route below is registered through the routeRegistrar with the
// Kubernetes permissions its caller needs, except the open routes, which are
// listed in openRoutes. The conventions:
//   - reading a collection needs "list", reading an object "get", a stream
//     "watch"; an action that only reads needs "get" or "list" as well;
//   - an action that changes an object needs "update" on the resource that
//     owns the action, or on the resource it writes when that is another one;
//   - "create" checks never carry an object name;
//   - a check without NameFromURL covers every object of the resource.
//   - a forwarded route is declared around its forwarder, so that the checks
//     pass before the target of the forwarding is looked up.
//   - a check on an object that only the request body or the cluster state
//     names is returned by a callback (withInput), which gets the decoded
//     body. The kinds of checks it may return are declared next to it, and
//     the handler gets the same decoded body instead of reading it again.
//     A route whose body names one object uses withBodyNamed, which
//     declares and asks for that check from one value.
//   - an object the body names may have to belong to the object the URL
//     names. That condition is declared with onlyIf next to the callback, and
//     is evaluated once the checks have passed.
func newRouter(s *Server) (*mux.Router, *routeRegistry) {
	schemas := NewSchema()
	r := mux.NewRouter().StrictSlash(true)
	declared := newRouteRegistry()
	rt := &routeRegistrar{router: r, schemas: schemas, auth: s.auth, registry: declared}

	versionsHandler := api.VersionsHandler(schemas, "v1")
	versionHandler := api.VersionHandler(schemas, "v1")
	r.Methods("GET").Path("/").Handler(versionsHandler)
	r.Methods("GET").Path("/metrics").Handler(registry.Handler())

	// Apply manager-url middleware to all API routes (including previously registered routes)
	r.Use(ManagerURLMiddleware(s))

	// Authenticate the caller on every route that is not an open route, and
	// refuse every other route that declares no permission.
	r.Use(s.auth.Middleware)
	r.Use(s.auth.requireDeclaration(declared))

	r.Methods("GET").Path("/v1").Handler(versionHandler)
	rt.handleHTTP("GET", "/v1/apiversions", authenticatedOnly, versionsHandler)
	rt.handleHTTP("GET", "/v1/apiversions/v1", authenticatedOnly, versionHandler)
	rt.handleHTTP("GET", "/v1/schemas", authenticatedOnly, api.SchemasHandler(schemas))
	rt.handleHTTP("GET", "/v1/schemas/{id}", authenticatedOnly, api.SchemaHandler(schemas))

	rt.handle("GET", "/v1/settings", checks{list("settings")}, s.SettingList)
	rt.handle("GET", "/v1/settings/{name}", checks{get("settings").NameFromURL("name")}, s.SettingGet)
	rt.handle("PUT", "/v1/settings/{name}", checks{update("settings").NameFromURL("name")}, s.SettingSet).
		administrationEquivalent("Settings choose the node selector, the tolerations, the priority class, and the registry Secret of the privileged pods Longhorn runs on the nodes.")

	forwardToVolumeOwner := func(h HandleFuncWithError) HandleFuncWithError {
		return s.fwd.Handler(s.fwd.HandleProxyRequestByNodeID, s.fwd.GetHTTPAddressByNodeID(OwnerIDFromVolume(s.m)), h)
	}
	forwardToDefaultEngineImageNode := func(h HandleFuncWithError) HandleFuncWithError {
		return s.fwd.Handler(s.fwd.HandleProxyRequestByNodeID, s.fwd.GetHTTPAddressByNodeID(NodeHasDefaultEngineImage(s.m)), h)
	}
	forwardToBackupTargetOwner := func(h HandleFuncWithError) HandleFuncWithError {
		return s.fwd.Handler(s.fwd.HandleProxyRequestByNodeID, s.fwd.GetHTTPAddressByNodeID(OwnerIDFromBackupTarget(s.m)), h)
	}
	forwardToNode := func(h HandleFuncWithError) HandleFuncWithError {
		return s.fwd.Handler(s.fwd.HandleProxyRequestByNodeID, s.fwd.GetHTTPAddressByNodeID(OwnerIDFromNode(s.m)), h)
	}

	rt.handle("GET", "/v1/volumes", checks{list("volumes")}, s.VolumeList)
	rt.handle("GET", "/v1/volumes/{name}", checks{get("volumes").NameFromURL("name")}, s.VolumeGet)
	rt.handle("DELETE", "/v1/volumes/{name}", checks{del("volumes").NameFromURL("name")}, s.VolumeDelete)
	// A volume that names a backing image which does not exist gets it
	// restored from its backup.
	rt.handleInput("POST", "/v1/volumes", checks{create("volumes")}, withInput(
		checks{
			create("backingimages").When("the body names a backing image that does not exist, which is then restored from its backup"),
		},
		func(_ *http.Request, input *Volume) (checks, error) {
			if input.BackingImage == "" {
				return nil, nil
			}
			if _, err := s.m.GetBackingImage(input.BackingImage); err == nil {
				return nil, nil
			} else if !datastore.ErrorIsNotFound(err) {
				return nil, errors.Wrapf(err, "failed to get backing image %v", input.BackingImage)
			}
			return checks{create("backingimages")}, nil
		}, s.VolumeCreate).forwardedBy(forwardToDefaultEngineImageNode))

	// Objects of Kubernetes itself that an endpoint reads or writes for its
	// caller. Which one is known only from the request body or the cluster
	// state, so these are the kinds of checks the input callbacks return.
	getSecret := get("secrets").InCoreGroup()
	createPV := create("persistentvolumes").InCoreGroup().ClusterScoped()
	updatePV := update("persistentvolumes").InCoreGroup().ClusterScoped()
	createPVC := create("persistentvolumeclaims").InCoreGroup()
	updatePVC := update("persistentvolumeclaims").InCoreGroup()
	// secretReference is the check on a Secret that a request refers to by
	// namespace and name, and none when it refers to no Secret.
	secretReference := func(namespace, name string) checks {
		if namespace == "" && name == "" {
			return nil
		}
		return checks{getSecret.InNamespace(namespace).Named(name)}
	}

	// volumeOfURL reads the volume of a volume action for an input callback.
	volumeOfURL := func(req *http.Request) (*longhorn.Volume, error) {
		volume, err := s.m.Get(mux.Vars(req)["name"])
		return volume, errors.Wrap(err, "failed to get volume")
	}

	getVolume := get("volumes").NameFromURL("name")
	updateVolume := update("volumes").NameFromURL("name")
	// Attaching and detaching write the attachment ticket, not the volume.
	updateVolumeAttachment := update("volumeattachments").NameFromURL("name")
	volumeAction := func(action string, required checks, h HandleFuncWithError) {
		rt.action("/v1/volumes/{name}", action, required, h)
	}
	volumeActionInput := func(action string, required checks, in inputRoute) {
		rt.actionInput("/v1/volumes/{name}", action, required, in)
	}
	// replicaOfURLVolume and snapshotOfURLVolume refuse an object of another
	// volume than the one in the URL. An action on a volume names its
	// replica or snapshot in the body, and acts on it whatever its volume.
	const (
		replicaOfURLVolumeRule  = "the replica the body names is a replica of the volume in the URL"
		snapshotOfURLVolumeRule = "the snapshot the body names, when it exists, is a snapshot of the volume in the URL"
	)
	replicaOfURLVolume := func(req *http.Request, input *ReplicaRemoveInput) (string, error) {
		volumeName := mux.Vars(req)["name"]
		replicas, err := s.m.GetReplicas(volumeName)
		if err != nil {
			return "", errors.Wrapf(err, "failed to list the replicas of volume %v", volumeName)
		}
		if _, ok := replicas[input.Name]; !ok {
			return fmt.Sprintf("replica %q is not a replica of volume %q", input.Name, volumeName), nil
		}
		return "", nil
	}
	snapshotOfURLVolume := func(req *http.Request, input *SnapshotCRInput) (string, error) {
		volumeName := mux.Vars(req)["name"]
		snapshot, err := s.m.GetSnapshotCR(input.Name)
		if err != nil {
			if datastore.ErrorIsNotFound(err) {
				// The handler answers for a snapshot that does not exist.
				return "", nil
			}
			return "", errors.Wrapf(err, "failed to get snapshot %v", input.Name)
		}
		if snapshot.Spec.Volume != volumeName {
			return fmt.Sprintf("snapshot %q is not a snapshot of volume %q", input.Name, volumeName), nil
		}
		return "", nil
	}

	volumeAction("attach", checks{updateVolumeAttachment, updateVolume}, s.VolumeAttach)
	volumeAction("detach", checks{updateVolumeAttachment, updateVolume}, s.VolumeDetach)
	// Salvaging updates the replicas it is given. The handler refuses a
	// replica of another volume itself.
	volumeActionInput("salvage", checks{updateVolume}, withInput(
		checks{update("replicas").NameFrom("body: each of names")},
		func(_ *http.Request, input *SalvageInput) (checks, error) {
			required := make(checks, 0, len(input.Names))
			for _, name := range input.Names {
				required = append(required, update("replicas").Named(name))
			}
			return required, nil
		}, s.VolumeSalvage))
	volumeAction("updateDataLocality", checks{updateVolume}, s.VolumeUpdateDataLocality)
	volumeAction("updateAccessMode", checks{updateVolume}, s.VolumeUpdateAccessMode)
	volumeAction("updateUnmapMarkSnapChainRemoved", checks{updateVolume}, s.VolumeUpdateUnmapMarkSnapChainRemoved)
	volumeAction("updateSnapshotMaxCount", checks{updateVolume}, s.VolumeUpdateSnapshotMaxCount)
	volumeAction("updateSnapshotMaxSize", checks{updateVolume}, s.VolumeUpdateSnapshotMaxSize)
	volumeAction("updateReplicaRebuildingBandwidthLimit", checks{updateVolume}, s.VolumeUpdateReplicaRebuildingBandwidthLimit)
	volumeAction("updateUblkQueueDepth", checks{updateVolume}, s.VolumeUpdateUblkQueueDepth)
	volumeAction("updateUblkNumberOfQueue", checks{updateVolume}, s.VolumeUpdateUpdateUblkNumberOfQueue)
	volumeAction("updateReplicaSoftAntiAffinity", checks{updateVolume}, s.VolumeUpdateReplicaSoftAntiAffinity)
	volumeAction("updateReplicaZoneSoftAntiAffinity", checks{updateVolume}, s.VolumeUpdateReplicaZoneSoftAntiAffinity)
	volumeAction("updateReplicaDiskSoftAntiAffinity", checks{updateVolume}, s.VolumeUpdateReplicaDiskSoftAntiAffinity)
	// Activating a standby volume asks for a synchronization of its backup
	// volume, which is an update of that backup volume.
	volumeActionInput("activate", checks{updateVolume}, withInput(
		checks{
			update("backupvolumes").NameFrom("cluster state: the backup volume of the volume on its backup target").
				When("that backup volume exists"),
		},
		func(req *http.Request, _ *ActivateInput) (checks, error) {
			volume, err := volumeOfURL(req)
			if err != nil {
				return nil, err
			}
			backupVolumeName, err := s.m.BackupVolumeSyncedOnActivation(volume)
			if err != nil || backupVolumeName == "" {
				return nil, err
			}
			return checks{update("backupvolumes").Named(backupVolumeName)}, nil
		}, s.VolumeActivate))
	// Expanding a volume in use by Kubernetes resizes its claim, which makes
	// Kubernetes ask for the expansion of the volume in turn.
	volumeActionInput("expand", checks{updateVolume}, withInput(
		checks{
			updatePVC.NamespaceFrom("volume status: namespace of the PVC").NameFrom("volume status: name of the PVC").
				When("a PVC is bound to the volume"),
		},
		func(req *http.Request, _ *ExpandInput) (checks, error) {
			volume, err := volumeOfURL(req)
			if err != nil {
				return nil, err
			}
			ks := volume.Status.KubernetesStatus
			if ks.PVCName == "" || ks.LastPVCRefAt != "" {
				return nil, nil
			}
			return checks{updatePVC.InNamespace(ks.Namespace).Named(ks.PVCName)}, nil
		}, s.VolumeExpand))
	volumeAction("cancelExpansion", checks{updateVolume}, s.VolumeCancelExpansion)
	volumeAction("offlineReplicaRebuilding", checks{updateVolume}, s.VolumeOfflineRebuilding)

	volumeAction("updateReplicaCount", checks{updateVolume}, s.VolumeUpdateReplicaCount)
	volumeAction("updateReplicaAutoBalance", checks{updateVolume}, s.VolumeUpdateReplicaAutoBalance)
	volumeAction("updateRebuildConcurrentSyncLimit", checks{updateVolume}, s.VolumeUpdateRebuildConcurrentSyncLimit)
	volumeAction("updateSnapshotDataIntegrity", checks{updateVolume}, s.VolumeUpdateSnapshotDataIntegrity)
	volumeAction("updateBackupCompressionMethod", checks{updateVolume}, s.VolumeUpdateBackupCompressionMethod)
	volumeAction("updateFreezeFilesystemForSnapshot", checks{updateVolume}, s.VolumeUpdateFreezeFilesystemForSnapshot)
	// The backups of the volume go to the backup target the body names,
	// with the credential of that target.
	volumeActionInput("updateBackupTargetName", checks{updateVolume}, withBodyNamed(
		get("backuptargets"), "backupTargetName", func(input *UpdateBackupTargetInput) string { return input.BackupTargetName },
		s.VolumeUpdateBackupTargetName))
	volumeActionInput("replicaRemove", checks{updateVolume}, withBodyNamed(
		del("replicas"), "name", func(input *ReplicaRemoveInput) string { return input.Name },
		s.ReplicaRemove).onlyIf(replicaOfURLVolumeRule, replicaOfURLVolume))

	volumeAction("engineUpgrade", checks{updateVolume}, s.EngineUpgrade)

	volumeAction("trimFilesystem", checks{updateVolume}, forwardToVolumeOwner(s.VolumeFilesystemTrim))

	volumeAction("snapshotPurge", checks{updateVolume}, forwardToVolumeOwner(s.SnapshotPurge))
	volumeAction("snapshotCreate", checks{updateVolume, create("snapshots")}, forwardToVolumeOwner(s.SnapshotCreate))
	volumeAction("snapshotList", checks{getVolume}, forwardToVolumeOwner(s.SnapshotList))
	volumeAction("snapshotGet", checks{getVolume}, forwardToVolumeOwner(s.SnapshotGet))
	// The snapshot is deleted in the engine of the volume in the URL, so it
	// is one of that volume.
	volumeActionInput("snapshotDelete", checks{updateVolume}, withBodyNamed(
		del("snapshots"), "name", func(input *SnapshotInput) string { return input.Name },
		s.SnapshotDelete).forwardedBy(forwardToVolumeOwner))
	volumeAction("snapshotRevert", checks{updateVolume}, forwardToVolumeOwner(s.SnapshotRevert))
	volumeAction("snapshotBackup", checks{updateVolume, create("backups")}, forwardToVolumeOwner(s.SnapshotBackup))

	volumeAction("snapshotCRCreate", checks{updateVolume, create("snapshots")}, s.SnapshotCRCreate)
	volumeAction("snapshotCRList", checks{list("snapshots")}, s.SnapshotCRList)
	snapshotCRName := func(input *SnapshotCRInput) string { return input.Name }
	// Reading a snapshot needs no permission on the volume, only on the
	// snapshot the body names.
	volumeActionInput("snapshotCRGet", authenticatedOnly, withBodyNamed(
		get("snapshots"), "name", snapshotCRName,
		s.SnapshotCRGet).onlyIf(snapshotOfURLVolumeRule, snapshotOfURLVolume))
	volumeActionInput("snapshotCRDelete", checks{updateVolume}, withBodyNamed(
		del("snapshots"), "name", snapshotCRName,
		s.SnapshotCRDelete).onlyIf(snapshotOfURLVolumeRule, snapshotOfURLVolume))

	volumeActionInput("pvCreate", checks{updateVolume}, withInput(
		checks{
			createPV,
			getSecret.NamespaceFrom("body: secretNamespace, or longhorn-system").NameFrom("body: secretName, or longhorn-crypto").
				When("the volume is encrypted"),
		},
		func(req *http.Request, input *PVCreateInput) (checks, error) {
			volume, err := volumeOfURL(req)
			if err != nil {
				return nil, err
			}
			required := checks{createPV}
			if volume.Spec.Encrypted {
				// The PV refers to this Secret, and the kubelet reads it
				// for whoever mounts the volume.
				namespace, name := manager.PVEncryptionSecret(input.SecretNamespace, input.SecretName)
				required = append(required, getSecret.InNamespace(namespace).Named(name))
			}
			return required, nil
		}, s.PVCreate))
	volumeActionInput("pvcCreate", checks{updateVolume}, withInput(
		checks{
			createPVC.NamespaceFrom("body: namespace"),
			// The claim reference of the PV is removed to bind the new PVC.
			// The handler waits for a PV that the volume status does not
			// name yet: until then the caller needs the permission on
			// every PV, because the PV is not known.
			updatePV.NameFrom("volume status: name of the PV, or every PV while the status names none"),
		},
		func(req *http.Request, input *PVCCreateInput) (checks, error) {
			volume, err := volumeOfURL(req)
			if err != nil {
				return nil, err
			}
			return checks{
				createPVC.InNamespace(input.Namespace),
				updatePV.Named(volume.Status.KubernetesStatus.PVName),
			}, nil
		}, s.PVCCreate))

	volumeAction("recurringJobAdd", checks{updateVolume}, s.VolumeRecurringAdd)
	volumeAction("recurringJobList", checks{getVolume}, s.VolumeRecurringList)
	volumeAction("recurringJobDelete", checks{updateVolume}, s.VolumeRecurringDelete)

	// The credential Secret of a backup target is in the Longhorn namespace.
	// Longhorn uses it against the URL the caller chooses.
	credentialSecret := getSecret.NameFrom("body: credentialSecret").When("the body names a credential Secret")
	credentialSecretOf := func(_ *http.Request, input *BackupTarget) (checks, error) {
		if input.CredentialSecret == "" {
			return nil, nil
		}
		return checks{getSecret.Named(input.CredentialSecret)}, nil
	}
	rt.handleInput("POST", "/v1/backuptargets", checks{create("backuptargets")},
		withInput(checks{credentialSecret}, credentialSecretOf, s.BackupTargetCreate))
	rt.handle("GET", "/v1/backuptargets/{backupTargetName}", checks{get("backuptargets").NameFromURL("backupTargetName")}, s.BackupTargetGet)
	rt.handle("GET", "/v1/backuptargets", checks{list("backuptargets")}, s.BackupTargetList)
	rt.handle("PUT", "/v1/backuptargets", checks{update("backuptargets"), list("backuptargets")}, s.BackupTargetSyncAll)
	rt.handle("DELETE", "/v1/backuptargets/{backupTargetName}", checks{del("backuptargets").NameFromURL("backupTargetName")}, s.BackupTargetDelete)
	rt.action("/v1/backuptargets/{backupTargetName}", "backupTargetSync", checks{update("backuptargets").NameFromURL("backupTargetName")},
		forwardToBackupTargetOwner(s.BackupTargetSync))
	// The backup target that is updated is the one named in the body, which
	// has to be the one in the URL. The permission on the one is then the
	// permission on the other.
	rt.actionInput("/v1/backuptargets/{backupTargetName}", "backupTargetUpdate", checks{update("backuptargets").NameFromURL("backupTargetName")},
		withInput(checks{credentialSecret}, credentialSecretOf, s.BackupTargetUpdate).
			onlyIf("the backup target the body names is the one in the URL", func(req *http.Request, input *BackupTarget) (string, error) {
				if urlName := mux.Vars(req)["backupTargetName"]; input.Name != urlName {
					return fmt.Sprintf("backup target %q in the body is not backup target %q of the URL", input.Name, urlName), nil
				}
				return "", nil
			}).
			forwardedBy(forwardToBackupTargetOwner))

	rt.handle("GET", "/v1/backupvolumes", checks{list("backupvolumes")}, forwardToDefaultEngineImageNode(s.BackupVolumeList))
	rt.handle("PUT", "/v1/backupvolumes", checks{update("backupvolumes"), list("backupvolumes")}, forwardToDefaultEngineImageNode(s.BackupVolumeSyncAll))
	rt.handle("GET", "/v1/backupvolumes/{backupVolumeName}", checks{get("backupvolumes").NameFromURL("backupVolumeName")}, forwardToDefaultEngineImageNode(s.BackupVolumeGet))
	rt.handle("DELETE", "/v1/backupvolumes/{backupVolumeName}", checks{del("backupvolumes").NameFromURL("backupVolumeName")}, forwardToDefaultEngineImageNode(s.BackupVolumeDelete))
	backupVolumeAction := func(action string, required checks, h HandleFuncWithError) {
		rt.action("/v1/backupvolumes/{backupVolumeName}", action, required, forwardToDefaultEngineImageNode(h))
	}
	// The backup actions return and delete backups, not the backup volume.
	backupVolumeAction("backupList", checks{list("backups")}, s.BackupListByBackupVolume)
	backupVolumeAction("backupListByVolume", checks{list("backups")}, s.BackupListByVolume)
	// backupOfURLBackupVolume refuses a backup of another backup volume than
	// the one in the URL: the handlers act on the backup the body names,
	// whatever its backup volume.
	const backupOfURLBackupVolumeRule = "the backup the body names, when it exists, is a backup of the backup volume in the URL"
	backupOfURLBackupVolume := func(req *http.Request, input *BackupInput) (string, error) {
		backupVolumeName := mux.Vars(req)["backupVolumeName"]
		backup, err := s.m.GetBackup(input.Name)
		if err != nil || backup == nil {
			if err == nil || datastore.ErrorIsNotFound(err) {
				// The handler answers for a backup that does not exist.
				return "", nil
			}
			return "", errors.Wrapf(err, "failed to get backup %v", input.Name)
		}
		// A backup volume that does not exist comes back without a volume
		// name, and has no backup.
		backupVolume, err := s.m.GetBackupVolume(backupVolumeName)
		if err != nil {
			return "", errors.Wrapf(err, "failed to get backup volume %v", backupVolumeName)
		}
		belongs := backupVolume.Spec.VolumeName != ""
		// The labels by which backupList selects the backups of a backup volume.
		for label, value := range types.GetBackupVolumeWithBackupTargetLabels(backupVolume.Spec.BackupTargetName, backupVolume.Spec.VolumeName) {
			belongs = belongs && backup.Labels[label] == value
		}
		if !belongs {
			return fmt.Sprintf("backup %q is not a backup of backup volume %q", input.Name, backupVolumeName), nil
		}
		return "", nil
	}
	backupAction := func(action string, required checks, onBackup check, h HandleFuncWithInput[BackupInput]) {
		rt.actionInput("/v1/backupvolumes/{backupVolumeName}", action, required, withBodyNamed(
			onBackup, "name", func(input *BackupInput) string { return input.Name },
			h).onlyIf(backupOfURLBackupVolumeRule, backupOfURLBackupVolume).forwardedBy(forwardToDefaultEngineImageNode))
	}
	backupAction("backupGet", authenticatedOnly, get("backups"), s.BackupGet)
	backupAction("backupDelete", checks{get("backupvolumes").NameFromURL("backupVolumeName")}, del("backups"), s.BackupDelete)
	backupVolumeAction("backupVolumeSync", checks{update("backupvolumes").NameFromURL("backupVolumeName")}, s.SyncBackupVolume)

	rt.handle("GET", "/v1/nodes", checks{list("nodes")}, s.NodeList)
	rt.handle("GET", "/v1/nodes/{name}", checks{get("nodes").NameFromURL("name")}, s.NodeGet)
	rt.handle("PUT", "/v1/nodes/{name}", checks{update("nodes").NameFromURL("name")}, s.NodeUpdate)
	rt.handle("DELETE", "/v1/nodes/{name}", checks{del("nodes").NameFromURL("name")}, s.NodeDelete)
	rt.action("/v1/nodes/{name}", "diskUpdate", checks{update("nodes").NameFromURL("name")}, s.DiskUpdate).
		administrationEquivalent("Any host path or block device of the node becomes a Longhorn disk, which Longhorn then writes to as root.")

	rt.handle("GET", "/v1/engineimages", checks{list("engineimages")}, s.EngineImageList)
	rt.handle("GET", "/v1/engineimages/{name}", checks{get("engineimages").NameFromURL("name")}, s.EngineImageGet)
	rt.handle("DELETE", "/v1/engineimages/{name}", checks{del("engineimages").NameFromURL("name")}, s.EngineImageDelete)
	rt.handle("POST", "/v1/engineimages", checks{create("engineimages")}, s.EngineImageCreate).
		administrationEquivalent("The container image the caller names runs privileged on every node.")

	rt.handle("GET", "/v1/events", checks{list("events").InCoreGroup()}, s.EventList)

	// Tags are read from the nodes.
	rt.handle("GET", "/v1/disktags", checks{list("nodes")}, s.DiskTagList)
	rt.handle("GET", "/v1/nodetags", checks{list("nodes")}, s.NodeTagList)

	rt.handle("GET", "/v1/instancemanagers", checks{list("instancemanagers")}, s.InstanceManagerList)
	rt.handle("GET", "/v1/instancemanagers/{name}", checks{get("instancemanagers").NameFromURL("name")}, s.InstanceManagerGet)

	rt.handle("GET", "/v1/backingimages", checks{list("backingimages")}, s.BackingImageList)
	rt.handle("GET", "/v1/backingimages/{name}", checks{get("backingimages").NameFromURL("name")}, s.BackingImageGet)
	rt.handle("GET", "/v1/backingimages/{name}/download", checks{get("backingimages").NameFromURL("name")},
		s.fwd.Handler(s.fwd.HandleProxyRequestForBackingImageDownload, DownloadParametersFromBackingImage(s.m), s.BackingImageProxyFallback))
	rt.handleInput("POST", "/v1/backingimages", checks{create("backingimages")}, withInput(
		checks{
			getSecret.NamespaceFrom("body: secretNamespace").NameFrom("body: secret").
				When("the body names a Secret or a Secret namespace"),
			getSecret.NamespaceFrom("body: parameters[secret-namespace]").NameFrom("body: parameters[secret]").
				When("the parameters name a Secret or a Secret namespace"),
			// The data of the source ends up in an image that can be
			// downloaded. Exporting also takes a snapshot of the volume.
			update("volumes").NameFrom("body: parameters[volume-name]").When("the source type is export-from-volume"),
			// A clone that keeps the encryption also inherits the Secret
			// reference of its source image.
			get("backingimages").NameFrom("body: parameters[backing-image]").When("the source type is clone"),
			// The backup to restore is given by its URL, not by name.
			list("backupbackingimages").When("the source type is restore"),
		},
		func(_ *http.Request, input *BackingImage) (checks, error) {
			required := append(
				secretReference(input.SecretNamespace, input.Secret),
				secretReference(input.Parameters[longhorn.DataSourceTypeCloneParameterSecretNamespace], input.Parameters[longhorn.DataSourceTypeCloneParameterSecret])...,
			)
			switch longhorn.BackingImageDataSourceType(input.SourceType) {
			case longhorn.BackingImageDataSourceTypeExportFromVolume:
				required = append(required, update("volumes").Named(input.Parameters[longhorn.DataSourceTypeExportFromVolumeParameterVolumeName]))
			case longhorn.BackingImageDataSourceTypeClone:
				required = append(required, get("backingimages").Named(input.Parameters[longhorn.DataSourceTypeCloneParameterBackingImage]))
			case longhorn.BackingImageDataSourceTypeRestore:
				required = append(required, list("backupbackingimages"))
			}
			return required, nil
		}, s.BackingImageCreate)).
		administrationEquivalent("Longhorn downloads the image from a URL the caller chooses, with its own network access, and an export copies the data of a volume into an image that every caller with \"get backingimages\" can download.")
	rt.handle("DELETE", "/v1/backingimages/{name}", checks{del("backingimages").NameFromURL("name")}, s.BackingImageDelete)
	updateBackingImage := update("backingimages").NameFromURL("name")
	rt.action("/v1/backingimages/{name}", "backingImageCleanup", checks{updateBackingImage}, s.BackingImageCleanup)
	rt.action("/v1/backingimages/{name}", BackingImageUpload, checks{updateBackingImage},
		s.fwd.Handler(s.fwd.HandleProxyRequestForBackingImageUpload, UploadParametersForBackingImage(s.m), s.BackingImageGet))
	rt.action("/v1/backingimages/{name}", "backupBackingImageCreate", checks{get("backingimages").NameFromURL("name"), create("backupbackingimages")}, s.BackupBackingImageCreate)
	rt.action("/v1/backingimages/{name}", "updateMinNumberOfCopies", checks{updateBackingImage}, s.UpdateMinNumberOfCopies)

	rt.handle("GET", "/v1/backupbackingimages", checks{list("backupbackingimages")}, s.BackupBackingImageList)
	rt.handle("GET", "/v1/backupbackingimages/{name}", checks{get("backupbackingimages").NameFromURL("name")}, s.BackupBackingImageGet)
	rt.handle("DELETE", "/v1/backupbackingimages/{name}", checks{del("backupbackingimages").NameFromURL("name")}, s.BackupBackingImageDelete)
	// Restoring does not change the backup: it creates a backing image.
	rt.actionInput("/v1/backupbackingimages/{name}", "backupBackingImageRestore", checks{get("backupbackingimages").NameFromURL("name"), create("backingimages")}, withInput(
		checks{
			getSecret.NamespaceFrom("body: secretNamespace").NameFrom("body: secret").
				When("the body names a Secret or a Secret namespace"),
		},
		func(_ *http.Request, input *BackingImageRestoreInput) (checks, error) {
			return secretReference(input.SecretNamespace, input.Secret), nil
		}, s.BackupBackingImageRestore))

	rt.handle("GET", "/v1/recurringjobs", checks{list("recurringjobs")}, s.RecurringJobList)
	rt.handle("GET", "/v1/recurringjobs/{name}", checks{get("recurringjobs").NameFromURL("name")}, s.RecurringJobGet)
	rt.handle("DELETE", "/v1/recurringjobs/{name}", checks{del("recurringjobs").NameFromURL("name")}, s.RecurringJobDelete)
	rt.handle("POST", "/v1/recurringjobs", checks{create("recurringjobs")}, s.RecurringJobCreate)
	rt.handle("PUT", "/v1/recurringjobs/{name}", checks{update("recurringjobs").NameFromURL("name")}, s.RecurringJobUpdate)

	rt.handle("GET", "/v1/snapshotgroups", checks{list("snapshotgroups")}, s.SnapshotGroupList)
	rt.handle("GET", "/v1/snapshotgroups/{name}", checks{get("snapshotgroups").NameFromURL("name")}, s.SnapshotGroupGet)
	rt.handle("DELETE", "/v1/snapshotgroups/{name}", checks{del("snapshotgroups").NameFromURL("name")}, s.SnapshotGroupDelete)
	rt.actionsInHandler("/v1/snapshotgroups", map[string]checks{
		"": {create("snapshotgroups")},
		// The preview lists the volumes a snapshot group would cover.
		"preview": {list("volumes")},
	}, s.SnapshotGroupAction)

	rt.handle("GET", "/v1/orphans", checks{list("orphans")}, s.OrphanList)
	rt.handle("GET", "/v1/orphans/{name}", checks{get("orphans").NameFromURL("name")}, s.OrphanGet)
	rt.handle("DELETE", "/v1/orphans/{name}", checks{del("orphans").NameFromURL("name")}, s.OrphanDelete)

	rt.handle("GET", "/v1/shardgroups", checks{list("shardgroups")}, s.ShardGroupList)
	rt.handle("GET", "/v1/shardgroups/{name}", checks{get("shardgroups").NameFromURL("name")}, s.ShardGroupGet)

	rt.handle("GET", "/v1/shards", checks{list("shards")}, s.ShardList)
	rt.handle("GET", "/v1/shards/{name}", checks{get("shards").NameFromURL("name")}, s.ShardGet)

	rt.handle("POST", "/v1/supportbundles", checks{create("supportbundles")}, s.SupportBundleCreate).
		administrationEquivalent("The bundle is collected by a pod that is bound to cluster-admin, from every namespace of the cluster.")
	rt.handle("GET", "/v1/supportbundles", checks{list("supportbundles")}, s.SupportBundleList)
	rt.handle("GET", "/v1/supportbundles/{name}/{bundleName}", checks{get("supportbundles").NameFromURL("bundleName")}, forwardToNode(s.SupportBundleGet))
	// Downloading a support bundle deletes it.
	rt.handle("GET", "/v1/supportbundles/{name}/{bundleName}/download", checks{get("supportbundles").NameFromURL("bundleName"), del("supportbundles").NameFromURL("bundleName")},
		forwardToNode(s.SupportBundleDownload)).
		administrationEquivalent("The bundle holds what a pod bound to cluster-admin collected from every namespace of the cluster.")
	rt.handle("DELETE", "/v1/supportbundles/{name}/{bundleName}", checks{del("supportbundles").NameFromURL("bundleName")}, forwardToNode(s.SupportBundleDelete))

	rt.handle("POST", "/v1/systembackups", checks{create("systembackups")}, s.SystemBackupCreate).
		administrationEquivalent("Longhorn, with its own permissions, backs up volumes and backing images whatever the caller may do with them, and uploads the Longhorn objects, PVs, PVCs, StorageClasses, and RBAC objects of the cluster to the default backup target.")
	rt.handle("GET", "/v1/systembackups", checks{list("systembackups")}, s.SystemBackupList)
	rt.handle("GET", "/v1/systembackups/{name}", checks{get("systembackups").NameFromURL("name")}, s.SystemBackupGet)
	rt.handle("DELETE", "/v1/systembackups/{name}", checks{del("systembackups").NameFromURL("name")}, s.SystemBackupDelete)

	rt.handleInput("POST", "/v1/systemrestores", checks{create("systemrestores")}, withBodyNamed(
		get("systembackups"), "systemBackup", func(input *SystemRestoreInput) string { return input.SystemBackup },
		s.SystemRestoreCreate)).
		administrationEquivalent("A job with the permissions of Longhorn creates or overwrites what the system backup holds: ClusterRoles, ClusterRoleBindings, CRDs, workloads, PVs, and PVCs.")
	rt.handle("GET", "/v1/systemrestores", checks{list("systemrestores")}, s.SystemRestoreList)
	rt.handle("GET", "/v1/systemrestores/{name}", checks{get("systemrestores").NameFromURL("name")}, s.SystemRestoreGet)
	rt.handle("DELETE", "/v1/systemrestores/{name}", checks{del("systemrestores").NameFromURL("name")}, s.SystemRestoreDelete)

	// stream registers the websocket of a resource under both of its paths.
	stream := func(resource string, required check, h HandleFuncWithError) {
		rt.websocket("/v1/ws/"+resource, checks{required}, h)
		rt.websocket("/v1/ws/{period}/"+resource, checks{required}, h)
	}

	stream("settings", watch("settings"), NewStreamHandlerFunc("settings", s.wsc.NewWatcher("setting"), s.settingList))
	stream("volumes", watch("volumes"), NewStreamHandlerFunc("volumes", s.wsc.NewWatcher("volume", "engine", "replica", "backup"), s.volumeList))
	stream("recurringjobs", watch("recurringjobs"), NewStreamHandlerFunc("recurringjobs", s.wsc.NewWatcher("recurringJob"), s.recurringJobList))
	stream("snapshotgroups", watch("snapshotgroups"), NewStreamHandlerFunc("snapshotgroups", s.wsc.NewWatcher("snapshotGroup"), s.snapshotGroupList))
	stream("orphans", watch("orphans"), NewStreamHandlerFunc("orphans", s.wsc.NewWatcher("orphan"), s.orphanList))
	stream("shardgroups", watch("shardgroups"), NewStreamHandlerFunc("shardgroups", s.wsc.NewWatcher("shardGroup"), s.shardGroupList))
	stream("shards", watch("shards"), NewStreamHandlerFunc("shards", s.wsc.NewWatcher("shard"), s.shardList))
	stream("nodes", watch("nodes"), NewStreamHandlerFunc("nodes", s.wsc.NewWatcher("node"), s.nodeList))
	stream("engineimages", watch("engineimages"), NewStreamHandlerFunc("engineimages", s.wsc.NewWatcher("engineImage"), s.engineImageList))
	stream("backingimages", watch("backingimages"), NewStreamHandlerFunc("backingimages", s.wsc.NewWatcher("backingImage"), s.backingImageList))
	stream("backupbackingimages", watch("backupbackingimages"), NewStreamHandlerFunc("backupbackingimages", s.wsc.NewWatcher("backupBackingImage"), s.backupBackingImageList))
	stream("backupvolumes", watch("backupvolumes"), NewStreamHandlerFunc("backupvolumes", s.wsc.NewWatcher("backupVolume"), s.backupVolumeList))
	stream("backuptargets", watch("backuptargets"), NewStreamHandlerFunc("backuptargets", s.wsc.NewWatcher("backupTarget"), s.backupTargetList))

	// TODO:
	// We haven't found a way to allow passing the volume name as a parameter to filter
	// per-backup volume's backups change thru. WebSocket endpoint. Either by:
	// - `/v1/ws/backups/{volName}`
	// - `/v1/ws/backups?volName=<volName>`
	// - `/v1/ws/backupvolumes/{backupName}`
	// Once we enhance this part, the WebSocket endpoint could only send the updates of specific
	// backup volume changes and decrease the traffic data it sends out.
	stream("backups", watch("backups"), NewStreamHandlerFunc("backups", s.wsc.NewWatcher("backup"), s.backupListAll))

	stream("systembackups", watch("systembackups"), NewStreamHandlerFunc("systembackups", s.wsc.NewWatcher("systemBackup"), s.systemBackupList))
	stream("systemrestores", watch("systemrestores"), NewStreamHandlerFunc("systemrestores", s.wsc.NewWatcher("systemRestore"), s.systemRestoreList))
	stream("events", watch("events").InCoreGroup(), NewStreamHandlerFunc("events", s.wsc.NewWatcher("event"), s.eventList))

	// VolumeAttachment routes
	rt.handle("GET", "/v1/volumeattachments", checks{list("volumeattachments")}, s.VolumeAttachmentList)
	rt.handle("GET", "/v1/volumeattachments/{name}", checks{get("volumeattachments").NameFromURL("name")}, s.VolumeAttachmentGet)
	stream("volumeattachments", watch("volumeattachments"), NewStreamHandlerFunc("volumeattachments", s.wsc.NewWatcher("volumeAttachment"), s.volumeAttachmentList))

	return r, declared
}
