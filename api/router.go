package api

import (
	"net/http"

	"github.com/gorilla/mux"
	"github.com/sirupsen/logrus"

	"github.com/rancher/go-rancher/api"
	"github.com/rancher/go-rancher/client"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/metrics_collector/registry"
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
func newRouter(s *Server) (*mux.Router, *routeRegistry) {
	schemas := NewSchema()
	r := mux.NewRouter().StrictSlash(true)
	f := HandleError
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
	r.Methods("POST").Path("/v1/volumes").Handler(f(schemas, s.fwd.Handler(s.fwd.HandleProxyRequestByNodeID, s.fwd.GetHTTPAddressByNodeID(NodeHasDefaultEngineImage(s.m)), s.VolumeCreate)))

	getVolume := get("volumes").NameFromURL("name")
	updateVolume := update("volumes").NameFromURL("name")
	// Attaching and detaching write the attachment ticket, not the volume.
	updateVolumeAttachment := update("volumeattachments").NameFromURL("name")
	volumeAction := func(action string, required checks, h HandleFuncWithError) {
		rt.action("/v1/volumes/{name}", action, required, h)
	}

	volumeAction("attach", checks{updateVolumeAttachment, updateVolume}, s.VolumeAttach)
	volumeAction("detach", checks{updateVolumeAttachment, updateVolume}, s.VolumeDetach)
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
	volumeAction("cancelExpansion", checks{updateVolume}, s.VolumeCancelExpansion)
	volumeAction("offlineReplicaRebuilding", checks{updateVolume}, s.VolumeOfflineRebuilding)

	volumeAction("updateReplicaCount", checks{updateVolume}, s.VolumeUpdateReplicaCount)
	volumeAction("updateReplicaAutoBalance", checks{updateVolume}, s.VolumeUpdateReplicaAutoBalance)
	volumeAction("updateRebuildConcurrentSyncLimit", checks{updateVolume}, s.VolumeUpdateRebuildConcurrentSyncLimit)
	volumeAction("updateSnapshotDataIntegrity", checks{updateVolume}, s.VolumeUpdateSnapshotDataIntegrity)
	volumeAction("updateBackupCompressionMethod", checks{updateVolume}, s.VolumeUpdateBackupCompressionMethod)
	volumeAction("updateFreezeFilesystemForSnapshot", checks{updateVolume}, s.VolumeUpdateFreezeFilesystemForSnapshot)

	volumeAction("engineUpgrade", checks{updateVolume}, s.EngineUpgrade)

	volumeAction("trimFilesystem", checks{updateVolume}, forwardToVolumeOwner(s.VolumeFilesystemTrim))

	volumeAction("snapshotPurge", checks{updateVolume}, forwardToVolumeOwner(s.SnapshotPurge))
	volumeAction("snapshotCreate", checks{updateVolume, create("snapshots")}, forwardToVolumeOwner(s.SnapshotCreate))
	volumeAction("snapshotList", checks{getVolume}, forwardToVolumeOwner(s.SnapshotList))
	volumeAction("snapshotGet", checks{getVolume}, forwardToVolumeOwner(s.SnapshotGet))
	volumeAction("snapshotRevert", checks{updateVolume}, forwardToVolumeOwner(s.SnapshotRevert))
	volumeAction("snapshotBackup", checks{updateVolume, create("backups")}, forwardToVolumeOwner(s.SnapshotBackup))

	volumeAction("snapshotCRCreate", checks{updateVolume, create("snapshots")}, s.SnapshotCRCreate)
	volumeAction("snapshotCRList", checks{list("snapshots")}, s.SnapshotCRList)

	volumeAction("recurringJobAdd", checks{updateVolume}, s.VolumeRecurringAdd)
	volumeAction("recurringJobList", checks{getVolume}, s.VolumeRecurringList)
	volumeAction("recurringJobDelete", checks{updateVolume}, s.VolumeRecurringDelete)
	volumeActions := map[string]func(http.ResponseWriter, *http.Request) error{
		"salvage":  s.VolumeSalvage,
		"activate": s.VolumeActivate,
		"expand":   s.VolumeExpand,

		"updateBackupTargetName": s.VolumeUpdateBackupTargetName,
		"replicaRemove":          s.ReplicaRemove,

		"snapshotDelete": s.fwd.Handler(s.fwd.HandleProxyRequestByNodeID, s.fwd.GetHTTPAddressByNodeID(OwnerIDFromVolume(s.m)), s.SnapshotDelete),

		"snapshotCRGet":    s.SnapshotCRGet,
		"snapshotCRDelete": s.SnapshotCRDelete,

		"pvCreate":  s.PVCreate,
		"pvcCreate": s.PVCCreate,
	}
	for name, action := range volumeActions {
		r.Methods("POST").Path("/v1/volumes/{name}").Queries("action", name).Handler(f(schemas, action))
	}

	r.Methods("POST").Path("/v1/backuptargets").Handler(f(schemas, s.BackupTargetCreate))
	rt.handle("GET", "/v1/backuptargets/{backupTargetName}", checks{get("backuptargets").NameFromURL("backupTargetName")}, s.BackupTargetGet)
	rt.handle("GET", "/v1/backuptargets", checks{list("backuptargets")}, s.BackupTargetList)
	rt.handle("PUT", "/v1/backuptargets", checks{update("backuptargets"), list("backuptargets")}, s.BackupTargetSyncAll)
	rt.handle("DELETE", "/v1/backuptargets/{backupTargetName}", checks{del("backuptargets").NameFromURL("backupTargetName")}, s.BackupTargetDelete)
	rt.action("/v1/backuptargets/{backupTargetName}", "backupTargetSync", checks{update("backuptargets").NameFromURL("backupTargetName")},
		forwardToBackupTargetOwner(s.BackupTargetSync))
	backupTargetActions := map[string]func(http.ResponseWriter, *http.Request) error{
		"backupTargetUpdate": s.fwd.Handler(s.fwd.HandleProxyRequestByNodeID, s.fwd.GetHTTPAddressByNodeID(OwnerIDFromBackupTarget(s.m)), s.BackupTargetUpdate),
	}
	for name, action := range backupTargetActions {
		r.Methods("POST").Path("/v1/backuptargets/{backupTargetName}").Queries("action", name).Handler(f(schemas, action))
	}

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
	backupVolumeAction("backupVolumeSync", checks{update("backupvolumes").NameFromURL("backupVolumeName")}, s.SyncBackupVolume)
	backupActions := map[string]func(http.ResponseWriter, *http.Request) error{
		"backupGet":    s.fwd.Handler(s.fwd.HandleProxyRequestByNodeID, s.fwd.GetHTTPAddressByNodeID(NodeHasDefaultEngineImage(s.m)), s.BackupGet),
		"backupDelete": s.fwd.Handler(s.fwd.HandleProxyRequestByNodeID, s.fwd.GetHTTPAddressByNodeID(NodeHasDefaultEngineImage(s.m)), s.BackupDelete),
	}
	for name, action := range backupActions {
		r.Methods("POST").Path("/v1/backupvolumes/{backupVolumeName}").Queries("action", name).Handler(f(schemas, action))
	}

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
	r.Methods("POST").Path("/v1/backingimages").Handler(f(schemas, s.BackingImageCreate))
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
	backupBackingImageActions := map[string]func(http.ResponseWriter, *http.Request) error{
		"backupBackingImageRestore": s.BackupBackingImageRestore,
	}
	for name, action := range backupBackingImageActions {
		r.Methods("POST").Path("/v1/backupbackingimages/{name}").Queries("action", name).Handler(f(schemas, action))
	}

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

	r.Methods("POST").Path("/v1/systemrestores").Handler(f(schemas, s.SystemRestoreCreate))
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
