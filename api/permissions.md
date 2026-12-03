# Longhorn REST API permissions

<!-- Generated from the route declarations in api/router.go. Do not edit.
     Regenerate: UPDATE_API_PERMISSIONS=1 go test ./api -run TestAuthPermissionDocumentIsUpToDate -->

longhorn-manager can authenticate the callers of its REST API with their
Kubernetes bearer token and authorize every request with the Kubernetes RBAC
permissions of the caller. This document lists what each endpoint asks for,
and describes the two ClusterRoles Longhorn installs to grant it.

## How a request is checked

- The mode is the argument `--api-auth-mode` of longhorn-manager (chart value
  `longhornManager.apiAuthMode`): `disabled` (default) serves every request as
  before, `audit` makes the checks and logs the verdict without refusing
  anything, `enforced` refuses.
- The caller sends `Authorization: Bearer <token>`, on the upgrade request of
  a websocket as well. The token is verified with a TokenReview. It may be
  issued for the audience `longhorn-manager` or for the audience of the
  Kubernetes API server (a plain `kubectl create token`).
- Every check in the table below is one SubjectAccessReview: a verb on a
  resource, in a namespace, on an object name. The caller needs every check
  of the endpoint.
- Unless a check says otherwise, its namespace is the Longhorn namespace. A
  RoleBinding in the Longhorn namespace is therefore enough for every check
  on a Longhorn object.
- Answers in `enforced` mode: `401` for a missing or rejected token, `403`
  naming the missing permission, `503` when the Kubernetes API server cannot
  be asked. A request body that cannot be decoded,
  and a failed read of the cluster state for a check, are errors of the
  endpoint itself: `500`, or `404` for an object that does not exist.
- `GET /`, `GET /v1`, and `GET /metrics` are open: they need no token in any
  mode. They are not in the table.
- A request that longhorn-manager forwards to the manager of another node
  is checked where it arrives (the entry), before the other node is looked
  up. In `disabled` mode it is forwarded as it came. In the other modes the
  entry forwards it with delegation: the request carries the token of
  longhorn-manager for the audience `longhorn-manager` (the projected volume
  `/var/run/secrets/longhorn.io/api/token`, read for every request) instead of the
  token of the caller, and the header `X-Longhorn-Delegation` with the verdict of the
  entry (`allow`, `deny`, or `error` with the refused check), its node and
  mode, the caller and its groups, and the source of the request. In
  `enforced` mode a refused request is not forwarded. Without the token file the
  request fails with `500` naming the file; it is never forwarded with the token
  of the caller.
- The manager that serves a forwarded request (the handler) trusts the
  delegation only from the ServiceAccount of longhorn-manager (`--service-account`).
  It then asks for no permission itself and applies its own mode to the
  verdict: `allow` is served; `deny` is served in `audit` mode and refused with `403`
  (`401` for a failed authentication) in `enforced` mode; `error` is served in `audit`
  mode and refused with `503` in `enforced` mode. When the token names the node of
  its pod, that node must be the node in the delegation. A holder of that
  ServiceAccount can already do more through the Kubernetes API than
  `longhorn-edit` allows here. The network between the nodes must be trusted, as
  the API port has no TLS. From any other caller, the delegation headers
  (every header whose name starts with `X-Longhorn-Delegation`) are dropped, the
  request is checked as any other, and the attempt is logged as check
  `delegation` with verdict `untrusted` and the names of the headers
  (`delegationHeaders`).
- Decisions are logged in `audit` and `enforced` mode, allows and refusals
  alike. The kind of a decision is the caller, the route, the check, the
  verdict, and the reason; for a request without an authenticated caller,
  also the host of the client address. The first decision of each kind is
  logged at Info as `API access decision` with `record=first-seen`. It tells
  where the request came from: the caller and its groups, the client
  address (`peer`), the `X-Forwarded-For` header, the user agent, and the node of
  the longhorn-manager that forwarded the request (`forwardedBy`). It tells what
  the request asked for: the method, the path with the action, the route,
  and the check. The client can set the user agent and `X-Forwarded-For` to
  any value. `forwardedBy` comes only from a trusted delegation. Each value from
  the request is cut to at most 512 bytes. No token or other credential
  is logged.
- The field `role` is `entry` on the manager the client reached, which decides
  before it knows whether it forwards the request (the log line "Forwarding
  request to" tells that it did), and `handler` on the manager that serves a
  delegated request. A forwarded request therefore has two records, one on
  each manager. The record of the handler has the check `delegation`, the
  verdict of the entry, and the caller and source the entry saw; it adds
  the address of the forwarding manager (`forwarderPeer`), its node
  (`forwardedBy`), whether the token proves that node (`forwardedByVerified`),
  and the mode of the entry (`entryMode`).
- Later decisions of the same kind are logged at Debug with
  `record=repeat`. Every 5 minutes, one line `API access decision summary` per kind
  that came again gives the count, the time of the first and the last
  repeat, and the fields of the last repeat. A kind that does not come for a
  whole window is first seen again when it comes back. At most
  4096 kinds are kept; the kind seen least recently is dropped first,
  after its summary. The summaries are also logged when longhorn-manager
  stops. The Longhorn setting `log-level` decides what is printed.

## Reading the endpoint table

- **Method** `WS` is a websocket stream. It is authorized once, when it is
  opened, whatever the HTTP method of the request.
- **Action** is the value of the query parameter `action` of a POST.
- **Class** is `read`, `read through POST` (an action that only reads), or
  `write`. An endpoint is a read when it asks for nothing but `get`,
  `list`, and `watch`.
- **Admin** marks an endpoint whose permissions amount to administering the
  cluster. See "Administration-equivalent endpoints".
- **Checks** lists the permissions, each followed by where its namespace and
  its object name come from:
  - "name from the URL" is a path variable; "name from body" is a field of
    the JSON request body; "volume status" and "cluster state" are read by
    longhorn-manager before the handler runs.
  - "every object" means the check carries no object name. A permission
    that is limited with `resourceNames` does not satisfy it.
  - A `create` check never carries an object name, because RBAC cannot limit
    creation by name. `list` and `watch` checks carry none either.
  - "namespace from body" is a field of the request body as well. When the
    body leaves that field empty, the check asks for the permission in
    every namespace.
  - "only when" marks a check that is asked for under that condition only.
  - **Rule** is a condition on the request body that no permission can
    express. It is evaluated after every check has passed, and the request
    is refused with `403` when it does not hold. Rules apply in `enforced`
    mode, are logged in `audit` mode, and are not evaluated in `disabled`
    mode, where these endpoints act on the object the body names whatever
    the URL says.

## Roles

The chart installs two ClusterRoles. Neither is aggregated into the built-in
`view`, `edit`, or `admin` roles: nobody gets access to the REST API without a
binding to one of them, or to a role written from the table below.

### longhorn-view

Reads everything the API serves: every `read` and `read through POST`
endpoint, websocket streams included. A RoleBinding in the Longhorn namespace
is enough.

- It can download the content of every backing image:
  `GET /v1/backingimages/{name}/download` asks for `get backingimages` only.
- It cannot download a support bundle, which also asks for `delete`. It can
  list the support bundles and read their state.
- It cannot read Secrets.

```yaml
rules:
- apiGroups: ["longhorn.io"]
  resources: ["backingimages", "backupbackingimages", "backups", "backuptargets", "backupvolumes", "engineimages", "instancemanagers", "nodes", "orphans", "recurringjobs", "settings", "shardgroups", "shards", "snapshotgroups", "snapshots", "supportbundles", "systembackups", "systemrestores", "volumeattachments", "volumes"]
  verbs: ["get", "list", "watch"]
- apiGroups: [""]
  resources: ["events"]
  verbs: ["get", "list", "watch"]
```

### longhorn-edit

May call every endpoint. **This role is equivalent to cluster administration.**
Its holder can change the settings that drive privileged pods, turn any host
path into a disk, run a chosen image privileged on every node, restore
cluster-scoped objects from a backup, and collect support bundles. Bind it
only to identities you would also make cluster administrators.

- A RoleBinding in the Longhorn namespace covers every check on a Longhorn
  object, and the Secrets and PVCs of the Longhorn namespace.
- PersistentVolumes are cluster-scoped, and the Secrets and PVCs an endpoint
  refers to may be in another namespace: `pvCreate`, `pvcCreate`, `expand` of a
  volume with a PVC, and the Secret references of backing images need a
  ClusterRoleBinding, or bindings in the namespaces concerned.
- A ClusterRoleBinding to this role also lets its holder read every Secret
  and create or update every PVC of the cluster through the Kubernetes API.

```yaml
rules:
- apiGroups: ["longhorn.io"]
  resources: ["backingimages", "backupbackingimages", "backups", "backuptargets", "backupvolumes", "engineimages", "instancemanagers", "nodes", "orphans", "recurringjobs", "settings", "shardgroups", "shards", "snapshotgroups", "snapshots", "supportbundles", "systembackups", "systemrestores", "volumeattachments", "volumes"]
  verbs: ["get", "list", "watch"]
- apiGroups: [""]
  resources: ["events"]
  verbs: ["get", "list", "watch"]
- apiGroups: ["longhorn.io"]
  resources: ["backingimages", "backuptargets", "recurringjobs", "volumes"]
  verbs: ["create", "update", "delete"]
- apiGroups: ["longhorn.io"]
  resources: ["backupbackingimages", "backups", "engineimages", "snapshotgroups", "snapshots", "supportbundles", "systembackups", "systemrestores"]
  verbs: ["create", "delete"]
- apiGroups: ["longhorn.io"]
  resources: ["backupvolumes", "nodes", "replicas"]
  verbs: ["update", "delete"]
- apiGroups: ["longhorn.io"]
  resources: ["settings", "volumeattachments"]
  verbs: ["update"]
- apiGroups: ["longhorn.io"]
  resources: ["orphans"]
  verbs: ["delete"]
- apiGroups: [""]
  resources: ["secrets"]
  verbs: ["get"]
- apiGroups: [""]
  resources: ["persistentvolumes", "persistentvolumeclaims"]
  verbs: ["create", "update"]
```

### Longhorn UI

In `audit` and `enforced` mode the chart binds the ServiceAccount of the
Longhorn UI to `longhorn-edit` with a ClusterRoleBinding, so that the UI can call
every endpoint. The binding is administration-equivalent and includes reading
every Secret of the cluster. The UI has no identity per user: everyone who can
reach the UI acts with this role. In `disabled` mode the chart binds nothing to
the UI.

## Administration-equivalent endpoints

The permissions of these endpoints give their holder the means to take over
nodes or the cluster, whatever else RBAC denies them. All of them are in
`longhorn-edit`. Leave them out of a role you write for an identity that is
not a cluster administrator.

| Endpoint | Why |
| --- | --- |
| `PUT /v1/settings/{name}` | Settings choose the node selector, the tolerations, the priority class, and the registry Secret of the privileged pods Longhorn runs on the nodes. |
| `POST /v1/nodes/{name}?action=diskUpdate` | Any host path or block device of the node becomes a Longhorn disk, which Longhorn then writes to as root. |
| `POST /v1/engineimages` | The container image the caller names runs privileged on every node. |
| `POST /v1/backingimages` | Longhorn downloads the image from a URL the caller chooses, with its own network access, and an export copies the data of a volume into an image that every caller with "get backingimages" can download. |
| `POST /v1/supportbundles` | The bundle is collected by a pod that is bound to cluster-admin, from every namespace of the cluster. |
| `GET /v1/supportbundles/{name}/{bundleName}/download` | The bundle holds what a pod bound to cluster-admin collected from every namespace of the cluster. |
| `POST /v1/systembackups` | Longhorn, with its own permissions, backs up volumes and backing images whatever the caller may do with them, and uploads the Longhorn objects, PVs, PVCs, StorageClasses, and RBAC objects of the cluster to the default backup target. |
| `POST /v1/systemrestores` | A job with the permissions of Longhorn creates or overwrites what the system backup holds: ClusterRoles, ClusterRoleBindings, CRDs, workloads, PVs, and PVCs. |

## Notes on single endpoints

- `/v1/schemas` and `/v1/apiversions` need a token and no permission.
- `pvcCreate`: while the volume status does not name the PV yet (the seconds
  after `pvCreate`), the endpoint asks for `update persistentvolumes` on every
  PV. A caller with the permission on one PV only is refused until then.
- `POST /v1/systembackups` and `POST /v1/systemrestores`: the backup and the
  restore are carried out by controllers with the permissions of Longhorn.
  The endpoints check only the objects they write themselves, like creating
  the same object with kubectl. Whoever may create a SystemRestore therefore
  controls every object a system backup can hold.
- `POST /v1/volumes` asks for `create backingimages` whenever the backing
  image the body names does not exist, also when no backup of it exists and
  the request then fails.
- `backupDelete` of an existing backup through a backup volume that does not
  exist is refused.
- `snapshotDelete` checks the Snapshot object by name only. The snapshot is
  deleted in the engine of the volume in the URL.
- `POST /v1/snapshotgroups` is one route: the handler chooses by the action,
  and an action that is not in the table is refused.
- The stream `/v1/ws/volumes` asks for `watch volumes` and also carries the
  engines, replicas, and backup state of the volumes.
- The checks that depend on the cluster state read it before the handler
  does. A change in between is not noticed.

## Endpoints

166 endpoints and actions, in the order longhorn-manager registers them.

| Method | Path | Action | Class | Admin | Checks |
| --- | --- | --- | --- | --- | --- |
| GET | `/v1/apiversions` | - | read |  | none: every authenticated caller |
| GET | `/v1/apiversions/v1` | - | read |  | none: every authenticated caller |
| GET | `/v1/schemas` | - | read |  | none: every authenticated caller |
| GET | `/v1/schemas/{id}` | - | read |  | none: every authenticated caller |
| GET | `/v1/settings` | - | read |  | `list settings.longhorn.io` |
| GET | `/v1/settings/{name}` | - | read |  | `get settings.longhorn.io` (name from the URL: `{name}`) |
| PUT | `/v1/settings/{name}` | - | write | yes | `update settings.longhorn.io` (name from the URL: `{name}`) |
| GET | `/v1/volumes` | - | read |  | `list volumes.longhorn.io` |
| GET | `/v1/volumes/{name}` | - | read |  | `get volumes.longhorn.io` (name from the URL: `{name}`) |
| DELETE | `/v1/volumes/{name}` | - | write |  | `delete volumes.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/volumes` | - | write |  | `create volumes.longhorn.io`<br>`create backingimages.longhorn.io` (only when the body names a backing image that does not exist, which is then restored from its backup) |
| POST | `/v1/volumes/{name}` | `attach` | write |  | `update volumeattachments.longhorn.io` (name from the URL: `{name}`)<br>`update volumes.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/volumes/{name}` | `detach` | write |  | `update volumeattachments.longhorn.io` (name from the URL: `{name}`)<br>`update volumes.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/volumes/{name}` | `salvage` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`)<br>`update replicas.longhorn.io` (name from body: each of names) |
| POST | `/v1/volumes/{name}` | `updateDataLocality` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/volumes/{name}` | `updateAccessMode` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/volumes/{name}` | `updateUnmapMarkSnapChainRemoved` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/volumes/{name}` | `updateSnapshotMaxCount` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/volumes/{name}` | `updateSnapshotMaxSize` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/volumes/{name}` | `updateReplicaRebuildingBandwidthLimit` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/volumes/{name}` | `updateUblkQueueDepth` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/volumes/{name}` | `updateUblkNumberOfQueue` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/volumes/{name}` | `updateReplicaSoftAntiAffinity` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/volumes/{name}` | `updateReplicaZoneSoftAntiAffinity` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/volumes/{name}` | `updateReplicaDiskSoftAntiAffinity` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/volumes/{name}` | `activate` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`)<br>`update backupvolumes.longhorn.io` (name from cluster state: the backup volume of the volume on its backup target; only when that backup volume exists) |
| POST | `/v1/volumes/{name}` | `expand` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`)<br>`update persistentvolumeclaims` (namespace from volume status: namespace of the PVC; name from volume status: name of the PVC; only when a PVC is bound to the volume) |
| POST | `/v1/volumes/{name}` | `cancelExpansion` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/volumes/{name}` | `offlineReplicaRebuilding` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/volumes/{name}` | `updateReplicaCount` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/volumes/{name}` | `updateReplicaAutoBalance` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/volumes/{name}` | `updateRebuildConcurrentSyncLimit` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/volumes/{name}` | `updateSnapshotDataIntegrity` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/volumes/{name}` | `updateBackupCompressionMethod` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/volumes/{name}` | `updateFreezeFilesystemForSnapshot` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/volumes/{name}` | `updateBackupTargetName` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`)<br>`get backuptargets.longhorn.io` (name from body: backupTargetName) |
| POST | `/v1/volumes/{name}` | `replicaRemove` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`)<br>`delete replicas.longhorn.io` (name from body: name)<br>Rule: the replica the body names is a replica of the volume in the URL |
| POST | `/v1/volumes/{name}` | `engineUpgrade` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/volumes/{name}` | `trimFilesystem` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/volumes/{name}` | `snapshotPurge` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/volumes/{name}` | `snapshotCreate` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`)<br>`create snapshots.longhorn.io` |
| POST | `/v1/volumes/{name}` | `snapshotList` | read through POST |  | `get volumes.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/volumes/{name}` | `snapshotGet` | read through POST |  | `get volumes.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/volumes/{name}` | `snapshotDelete` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`)<br>`delete snapshots.longhorn.io` (name from body: name) |
| POST | `/v1/volumes/{name}` | `snapshotRevert` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/volumes/{name}` | `snapshotBackup` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`)<br>`create backups.longhorn.io` |
| POST | `/v1/volumes/{name}` | `snapshotCRCreate` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`)<br>`create snapshots.longhorn.io` |
| POST | `/v1/volumes/{name}` | `snapshotCRList` | read through POST |  | `list snapshots.longhorn.io` |
| POST | `/v1/volumes/{name}` | `snapshotCRGet` | read through POST |  | `get snapshots.longhorn.io` (name from body: name)<br>Rule: the snapshot the body names, when it exists, is a snapshot of the volume in the URL |
| POST | `/v1/volumes/{name}` | `snapshotCRDelete` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`)<br>`delete snapshots.longhorn.io` (name from body: name)<br>Rule: the snapshot the body names, when it exists, is a snapshot of the volume in the URL |
| POST | `/v1/volumes/{name}` | `pvCreate` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`)<br>`create persistentvolumes` (cluster-scoped)<br>`get secrets` (namespace from body: secretNamespace, or longhorn-system; name from body: secretName, or longhorn-crypto; only when the volume is encrypted) |
| POST | `/v1/volumes/{name}` | `pvcCreate` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`)<br>`create persistentvolumeclaims` (namespace from body: namespace)<br>`update persistentvolumes` (cluster-scoped; name from volume status: name of the PV, or every PV while the status names none) |
| POST | `/v1/volumes/{name}` | `recurringJobAdd` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/volumes/{name}` | `recurringJobList` | read through POST |  | `get volumes.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/volumes/{name}` | `recurringJobDelete` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/backuptargets` | - | write |  | `create backuptargets.longhorn.io`<br>`get secrets` (name from body: credentialSecret; only when the body names a credential Secret) |
| GET | `/v1/backuptargets/{backupTargetName}` | - | read |  | `get backuptargets.longhorn.io` (name from the URL: `{backupTargetName}`) |
| GET | `/v1/backuptargets` | - | read |  | `list backuptargets.longhorn.io` |
| PUT | `/v1/backuptargets` | - | write |  | `update backuptargets.longhorn.io` (every object)<br>`list backuptargets.longhorn.io` |
| DELETE | `/v1/backuptargets/{backupTargetName}` | - | write |  | `delete backuptargets.longhorn.io` (name from the URL: `{backupTargetName}`) |
| POST | `/v1/backuptargets/{backupTargetName}` | `backupTargetSync` | write |  | `update backuptargets.longhorn.io` (name from the URL: `{backupTargetName}`) |
| POST | `/v1/backuptargets/{backupTargetName}` | `backupTargetUpdate` | write |  | `update backuptargets.longhorn.io` (name from the URL: `{backupTargetName}`)<br>`get secrets` (name from body: credentialSecret; only when the body names a credential Secret)<br>Rule: the backup target the body names is the one in the URL |
| GET | `/v1/backupvolumes` | - | read |  | `list backupvolumes.longhorn.io` |
| PUT | `/v1/backupvolumes` | - | write |  | `update backupvolumes.longhorn.io` (every object)<br>`list backupvolumes.longhorn.io` |
| GET | `/v1/backupvolumes/{backupVolumeName}` | - | read |  | `get backupvolumes.longhorn.io` (name from the URL: `{backupVolumeName}`) |
| DELETE | `/v1/backupvolumes/{backupVolumeName}` | - | write |  | `delete backupvolumes.longhorn.io` (name from the URL: `{backupVolumeName}`) |
| POST | `/v1/backupvolumes/{backupVolumeName}` | `backupList` | read through POST |  | `list backups.longhorn.io` |
| POST | `/v1/backupvolumes/{backupVolumeName}` | `backupListByVolume` | read through POST |  | `list backups.longhorn.io` |
| POST | `/v1/backupvolumes/{backupVolumeName}` | `backupGet` | read through POST |  | `get backups.longhorn.io` (name from body: name)<br>Rule: the backup the body names, when it exists, is a backup of the backup volume in the URL |
| POST | `/v1/backupvolumes/{backupVolumeName}` | `backupDelete` | write |  | `get backupvolumes.longhorn.io` (name from the URL: `{backupVolumeName}`)<br>`delete backups.longhorn.io` (name from body: name)<br>Rule: the backup the body names, when it exists, is a backup of the backup volume in the URL |
| POST | `/v1/backupvolumes/{backupVolumeName}` | `backupVolumeSync` | write |  | `update backupvolumes.longhorn.io` (name from the URL: `{backupVolumeName}`) |
| GET | `/v1/nodes` | - | read |  | `list nodes.longhorn.io` |
| GET | `/v1/nodes/{name}` | - | read |  | `get nodes.longhorn.io` (name from the URL: `{name}`) |
| PUT | `/v1/nodes/{name}` | - | write |  | `update nodes.longhorn.io` (name from the URL: `{name}`) |
| DELETE | `/v1/nodes/{name}` | - | write |  | `delete nodes.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/nodes/{name}` | `diskUpdate` | write | yes | `update nodes.longhorn.io` (name from the URL: `{name}`) |
| GET | `/v1/engineimages` | - | read |  | `list engineimages.longhorn.io` |
| GET | `/v1/engineimages/{name}` | - | read |  | `get engineimages.longhorn.io` (name from the URL: `{name}`) |
| DELETE | `/v1/engineimages/{name}` | - | write |  | `delete engineimages.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/engineimages` | - | write | yes | `create engineimages.longhorn.io` |
| GET | `/v1/events` | - | read |  | `list events` |
| GET | `/v1/disktags` | - | read |  | `list nodes.longhorn.io` |
| GET | `/v1/nodetags` | - | read |  | `list nodes.longhorn.io` |
| GET | `/v1/instancemanagers` | - | read |  | `list instancemanagers.longhorn.io` |
| GET | `/v1/instancemanagers/{name}` | - | read |  | `get instancemanagers.longhorn.io` (name from the URL: `{name}`) |
| GET | `/v1/backingimages` | - | read |  | `list backingimages.longhorn.io` |
| GET | `/v1/backingimages/{name}` | - | read |  | `get backingimages.longhorn.io` (name from the URL: `{name}`) |
| GET | `/v1/backingimages/{name}/download` | - | read |  | `get backingimages.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/backingimages` | - | write | yes | `create backingimages.longhorn.io`<br>`get secrets` (namespace from body: secretNamespace; name from body: secret; only when the body names a Secret or a Secret namespace)<br>`get secrets` (namespace from body: parameters[secret-namespace]; name from body: parameters[secret]; only when the parameters name a Secret or a Secret namespace)<br>`update volumes.longhorn.io` (name from body: parameters[volume-name]; only when the source type is export-from-volume)<br>`get backingimages.longhorn.io` (name from body: parameters[backing-image]; only when the source type is clone)<br>`list backupbackingimages.longhorn.io` (only when the source type is restore) |
| DELETE | `/v1/backingimages/{name}` | - | write |  | `delete backingimages.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/backingimages/{name}` | `backingImageCleanup` | write |  | `update backingimages.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/backingimages/{name}` | `upload` | write |  | `update backingimages.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/backingimages/{name}` | `backupBackingImageCreate` | write |  | `get backingimages.longhorn.io` (name from the URL: `{name}`)<br>`create backupbackingimages.longhorn.io` |
| POST | `/v1/backingimages/{name}` | `updateMinNumberOfCopies` | write |  | `update backingimages.longhorn.io` (name from the URL: `{name}`) |
| GET | `/v1/backupbackingimages` | - | read |  | `list backupbackingimages.longhorn.io` |
| GET | `/v1/backupbackingimages/{name}` | - | read |  | `get backupbackingimages.longhorn.io` (name from the URL: `{name}`) |
| DELETE | `/v1/backupbackingimages/{name}` | - | write |  | `delete backupbackingimages.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/backupbackingimages/{name}` | `backupBackingImageRestore` | write |  | `get backupbackingimages.longhorn.io` (name from the URL: `{name}`)<br>`create backingimages.longhorn.io`<br>`get secrets` (namespace from body: secretNamespace; name from body: secret; only when the body names a Secret or a Secret namespace) |
| GET | `/v1/recurringjobs` | - | read |  | `list recurringjobs.longhorn.io` |
| GET | `/v1/recurringjobs/{name}` | - | read |  | `get recurringjobs.longhorn.io` (name from the URL: `{name}`) |
| DELETE | `/v1/recurringjobs/{name}` | - | write |  | `delete recurringjobs.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/recurringjobs` | - | write |  | `create recurringjobs.longhorn.io` |
| PUT | `/v1/recurringjobs/{name}` | - | write |  | `update recurringjobs.longhorn.io` (name from the URL: `{name}`) |
| GET | `/v1/snapshotgroups` | - | read |  | `list snapshotgroups.longhorn.io` |
| GET | `/v1/snapshotgroups/{name}` | - | read |  | `get snapshotgroups.longhorn.io` (name from the URL: `{name}`) |
| DELETE | `/v1/snapshotgroups/{name}` | - | write |  | `delete snapshotgroups.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/snapshotgroups` | - | write |  | `create snapshotgroups.longhorn.io` |
| POST | `/v1/snapshotgroups` | `preview` | read through POST |  | `list volumes.longhorn.io` |
| GET | `/v1/orphans` | - | read |  | `list orphans.longhorn.io` |
| GET | `/v1/orphans/{name}` | - | read |  | `get orphans.longhorn.io` (name from the URL: `{name}`) |
| DELETE | `/v1/orphans/{name}` | - | write |  | `delete orphans.longhorn.io` (name from the URL: `{name}`) |
| GET | `/v1/shardgroups` | - | read |  | `list shardgroups.longhorn.io` |
| GET | `/v1/shardgroups/{name}` | - | read |  | `get shardgroups.longhorn.io` (name from the URL: `{name}`) |
| GET | `/v1/shards` | - | read |  | `list shards.longhorn.io` |
| GET | `/v1/shards/{name}` | - | read |  | `get shards.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/supportbundles` | - | write | yes | `create supportbundles.longhorn.io` |
| GET | `/v1/supportbundles` | - | read |  | `list supportbundles.longhorn.io` |
| GET | `/v1/supportbundles/{name}/{bundleName}` | - | read |  | `get supportbundles.longhorn.io` (name from the URL: `{bundleName}`) |
| GET | `/v1/supportbundles/{name}/{bundleName}/download` | - | write | yes | `get supportbundles.longhorn.io` (name from the URL: `{bundleName}`)<br>`delete supportbundles.longhorn.io` (name from the URL: `{bundleName}`) |
| DELETE | `/v1/supportbundles/{name}/{bundleName}` | - | write |  | `delete supportbundles.longhorn.io` (name from the URL: `{bundleName}`) |
| POST | `/v1/systembackups` | - | write | yes | `create systembackups.longhorn.io` |
| GET | `/v1/systembackups` | - | read |  | `list systembackups.longhorn.io` |
| GET | `/v1/systembackups/{name}` | - | read |  | `get systembackups.longhorn.io` (name from the URL: `{name}`) |
| DELETE | `/v1/systembackups/{name}` | - | write |  | `delete systembackups.longhorn.io` (name from the URL: `{name}`) |
| POST | `/v1/systemrestores` | - | write | yes | `create systemrestores.longhorn.io`<br>`get systembackups.longhorn.io` (name from body: systemBackup) |
| GET | `/v1/systemrestores` | - | read |  | `list systemrestores.longhorn.io` |
| GET | `/v1/systemrestores/{name}` | - | read |  | `get systemrestores.longhorn.io` (name from the URL: `{name}`) |
| DELETE | `/v1/systemrestores/{name}` | - | write |  | `delete systemrestores.longhorn.io` (name from the URL: `{name}`) |
| WS | `/v1/ws/settings` | - | read |  | `watch settings.longhorn.io` |
| WS | `/v1/ws/{period}/settings` | - | read |  | `watch settings.longhorn.io` |
| WS | `/v1/ws/volumes` | - | read |  | `watch volumes.longhorn.io` |
| WS | `/v1/ws/{period}/volumes` | - | read |  | `watch volumes.longhorn.io` |
| WS | `/v1/ws/recurringjobs` | - | read |  | `watch recurringjobs.longhorn.io` |
| WS | `/v1/ws/{period}/recurringjobs` | - | read |  | `watch recurringjobs.longhorn.io` |
| WS | `/v1/ws/snapshotgroups` | - | read |  | `watch snapshotgroups.longhorn.io` |
| WS | `/v1/ws/{period}/snapshotgroups` | - | read |  | `watch snapshotgroups.longhorn.io` |
| WS | `/v1/ws/orphans` | - | read |  | `watch orphans.longhorn.io` |
| WS | `/v1/ws/{period}/orphans` | - | read |  | `watch orphans.longhorn.io` |
| WS | `/v1/ws/shardgroups` | - | read |  | `watch shardgroups.longhorn.io` |
| WS | `/v1/ws/{period}/shardgroups` | - | read |  | `watch shardgroups.longhorn.io` |
| WS | `/v1/ws/shards` | - | read |  | `watch shards.longhorn.io` |
| WS | `/v1/ws/{period}/shards` | - | read |  | `watch shards.longhorn.io` |
| WS | `/v1/ws/nodes` | - | read |  | `watch nodes.longhorn.io` |
| WS | `/v1/ws/{period}/nodes` | - | read |  | `watch nodes.longhorn.io` |
| WS | `/v1/ws/engineimages` | - | read |  | `watch engineimages.longhorn.io` |
| WS | `/v1/ws/{period}/engineimages` | - | read |  | `watch engineimages.longhorn.io` |
| WS | `/v1/ws/backingimages` | - | read |  | `watch backingimages.longhorn.io` |
| WS | `/v1/ws/{period}/backingimages` | - | read |  | `watch backingimages.longhorn.io` |
| WS | `/v1/ws/backupbackingimages` | - | read |  | `watch backupbackingimages.longhorn.io` |
| WS | `/v1/ws/{period}/backupbackingimages` | - | read |  | `watch backupbackingimages.longhorn.io` |
| WS | `/v1/ws/backupvolumes` | - | read |  | `watch backupvolumes.longhorn.io` |
| WS | `/v1/ws/{period}/backupvolumes` | - | read |  | `watch backupvolumes.longhorn.io` |
| WS | `/v1/ws/backuptargets` | - | read |  | `watch backuptargets.longhorn.io` |
| WS | `/v1/ws/{period}/backuptargets` | - | read |  | `watch backuptargets.longhorn.io` |
| WS | `/v1/ws/backups` | - | read |  | `watch backups.longhorn.io` |
| WS | `/v1/ws/{period}/backups` | - | read |  | `watch backups.longhorn.io` |
| WS | `/v1/ws/systembackups` | - | read |  | `watch systembackups.longhorn.io` |
| WS | `/v1/ws/{period}/systembackups` | - | read |  | `watch systembackups.longhorn.io` |
| WS | `/v1/ws/systemrestores` | - | read |  | `watch systemrestores.longhorn.io` |
| WS | `/v1/ws/{period}/systemrestores` | - | read |  | `watch systemrestores.longhorn.io` |
| WS | `/v1/ws/events` | - | read |  | `watch events` |
| WS | `/v1/ws/{period}/events` | - | read |  | `watch events` |
| GET | `/v1/volumeattachments` | - | read |  | `list volumeattachments.longhorn.io` |
| GET | `/v1/volumeattachments/{name}` | - | read |  | `get volumeattachments.longhorn.io` (name from the URL: `{name}`) |
| WS | `/v1/ws/volumeattachments` | - | read |  | `watch volumeattachments.longhorn.io` |
| WS | `/v1/ws/{period}/volumeattachments` | - | read |  | `watch volumeattachments.longhorn.io` |
