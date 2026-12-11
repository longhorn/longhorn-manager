package api

import (
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/longhorn/longhorn-manager/types"
)

// The classes of the endpoints in the permission document.
const (
	routeClassRead            = "read"
	routeClassReadThroughPost = "read through POST"
	routeClassWrite           = "write"
)

// allChecks returns the checks the route requires and the kinds of checks
// its request input may add.
func (d *routeDeclaration) allChecks() checks {
	return slices.Concat(d.required, d.fromInput)
}

// classification tells an endpoint that only reads from one that writes, by
// the permissions it asks for: an endpoint that asks for nothing but read
// verbs is a read.
func (d *routeDeclaration) classification() string {
	for _, c := range d.allChecks() {
		if !slices.Contains(readVerbs, c.verb) {
			return routeClassWrite
		}
	}
	if d.method == http.MethodPost {
		return routeClassReadThroughPost
	}
	return routeClassRead
}

// endpoint names the route the way a caller writes the request.
func (d *routeDeclaration) endpoint() string {
	return withAction(d.method+" "+d.path, d.action)
}

// resourceName is the resource of the check with its API group, as kubectl
// names it.
func (c check) resourceName() string {
	if c.group == "" {
		return c.resource
	}
	return c.resource + "." + c.group
}

// document describes the check for the permission document: the permission,
// then where its namespace and its object name come from, then when it is
// asked for at all.
func (c check) document() string {
	var details []string
	switch {
	case c.clusterScoped:
		details = append(details, "cluster-scoped")
	case c.namespaceFrom != "":
		details = append(details, "namespace from "+c.namespaceFrom)
	}
	switch {
	case c.nameVar != "":
		details = append(details, "name from the URL: `{"+c.nameVar+"}`")
	case c.nameFrom != "":
		details = append(details, "name from "+c.nameFrom)
	case slices.Contains(objectVerbs, c.verb):
		details = append(details, "every object")
	}
	if c.condition != "" {
		details = append(details, "only when "+c.condition)
	}

	s := "`" + c.verb + " " + c.resourceName() + "`"
	if len(details) > 0 {
		s += " (" + strings.Join(details, "; ") + ")"
	}
	return s
}

// documentChecks is the cell of the permission document that lists what the
// route asks for.
func (d *routeDeclaration) documentChecks() string {
	var lines []string
	for _, c := range d.allChecks() {
		lines = append(lines, c.document())
	}
	if len(lines) == 0 {
		lines = append(lines, "none: every authenticated caller")
	}
	if d.inputRule != "" {
		lines = append(lines, "Rule: "+d.inputRule)
	}
	return strings.Join(lines, "<br>")
}

// documentRules prints the rules of a role as the rules of a ClusterRole
// manifest.
func (r shippedRole) documentRules() string {
	quoted := func(values []string) string {
		return `["` + strings.Join(values, `", "`) + `"]`
	}
	var b strings.Builder
	b.WriteString("rules:\n")
	for _, rule := range r.rules {
		fmt.Fprintf(&b, "- apiGroups: %v\n", quoted([]string{rule.group}))
		fmt.Fprintf(&b, "  resources: %v\n", quoted(rule.resources))
		fmt.Fprintf(&b, "  verbs: %v\n", quoted(rule.verbs))
	}
	return b.String()
}

// permissionDocument renders the API permission document: what every
// endpoint the registry holds asks of its caller, and the roles that grant
// it. The document in the repository is this text, and a test fails when the
// two differ.
func (g *routeRegistry) permissionDocument() string {
	var b strings.Builder
	b.WriteString(permissionDocumentIntroduction)

	b.WriteString("\n## Roles\n\n" + permissionDocumentRoles)
	for _, role := range shippedRoles {
		fmt.Fprintf(&b, "\n### %v\n\n%v\n```yaml\n%v```\n", role.name, role.notes, role.documentRules())
	}
	b.WriteString("\n### Longhorn UI\n\n" + permissionDocumentUI)

	b.WriteString("\n## Administration-equivalent endpoints\n\n" + permissionDocumentAdministration)
	b.WriteString("\n| Endpoint | Why |\n| --- | --- |\n")
	for _, d := range g.inOrder() {
		if d.administration != "" {
			fmt.Fprintf(&b, "| `%v` | %v |\n", d.endpoint(), d.administration)
		}
	}

	b.WriteString("\n## Notes on single endpoints\n\n" + permissionDocumentNotes)

	fmt.Fprintf(&b, "\n## Endpoints\n\n%v endpoints and actions, in the order longhorn-manager registers them.\n", len(g.keys))
	b.WriteString("\n| Method | Path | Action | Class | Admin | Checks |\n| --- | --- | --- | --- | --- | --- |\n")
	for _, d := range g.inOrder() {
		action := "-"
		if d.action != "" {
			action = "`" + d.action + "`"
		}
		administration := ""
		if d.administration != "" {
			administration = "yes"
		}
		fmt.Fprintf(&b, "| %v | `%v` | %v | %v | %v | %v |\n", d.method, d.path, action, d.classification(), administration, d.documentChecks())
	}
	return b.String()
}

const permissionDocumentIntroduction = `# Longhorn REST API permissions

<!-- Generated from the route declarations in api/router.go. Do not edit.
     Regenerate: UPDATE_API_PERMISSIONS=1 go test ./api -run TestAuthPermissionDocumentIsUpToDate -->

longhorn-manager can authenticate the callers of its REST API with their
Kubernetes bearer token and authorize every request with the Kubernetes RBAC
permissions of the caller. This document lists what each endpoint asks for,
and describes the two ClusterRoles Longhorn installs to grant it.

## How a request is checked

- The mode is the argument ` + "`--api-auth-mode`" + ` of longhorn-manager (chart value
  ` + "`longhornManager.apiAuthMode`" + `): ` + "`disabled`" + ` (default) serves every request as
  before, ` + "`audit`" + ` makes the checks and logs the verdict without refusing
  anything, ` + "`enforced`" + ` refuses.
- The caller sends ` + "`Authorization: Bearer <token>`" + `, on the upgrade request of
  a websocket as well. The token is verified with a TokenReview. It may be
  issued for the audience ` + "`" + types.LonghornAPIAudience + "`" + ` or for the audience of the
  Kubernetes API server (a plain ` + "`kubectl create token`" + `).
- Every check in the table below is one SubjectAccessReview: a verb on a
  resource, in a namespace, on an object name. The caller needs every check
  of the endpoint.
- Unless a check says otherwise, its namespace is the Longhorn namespace. A
  RoleBinding in the Longhorn namespace is therefore enough for every check
  on a Longhorn object.
- Answers in ` + "`enforced`" + ` mode: ` + "`401`" + ` for a missing or rejected token, ` + "`403`" + `
  naming the missing permission, ` + "`503`" + ` when the Kubernetes API server cannot
  be asked. A request body that cannot be decoded,
  and a failed read of the cluster state for a check, are errors of the
  endpoint itself: ` + "`500`" + `, or ` + "`404`" + ` for an object that does not exist.
- ` + "`GET /`" + `, ` + "`GET /v1`" + `, and ` + "`GET /metrics`" + ` are open: they need no token in any
  mode. They are not in the table.
- A request that longhorn-manager forwards to the manager of another node
  is checked where it arrives (the entry), before the other node is looked
  up. In ` + "`disabled`" + ` mode it is forwarded as it came. In the other modes the
  entry forwards it with delegation: the request carries the token of
  longhorn-manager for the audience ` + "`" + types.LonghornAPIAudience + "`" + ` (the projected volume
  ` + "`" + types.LonghornAPITokenFile + "`" + `, read for every request) instead of the
  token of the caller, and the header ` + "`" + headerDelegation + "`" + ` with the verdict of the
  entry (` + "`" + authVerdictAllow + "`" + `, ` + "`" + authVerdictDeny + "`" + `, or ` + "`" + authVerdictError + "`" + ` with the refused check), its node and
  mode, the caller and its groups, and the source of the request. In
  ` + "`enforced`" + ` mode a refused request is not forwarded. Without the token file the
  request fails with ` + "`500`" + ` naming the file; it is never forwarded with the token
  of the caller.
- The manager that serves a forwarded request (the handler) trusts the
  delegation only from the ServiceAccount of longhorn-manager (` + "`--service-account`" + `).
  It then asks for no permission itself and applies its own mode to the
  verdict: ` + "`" + authVerdictAllow + "`" + ` is served; ` + "`" + authVerdictDeny + "`" + ` is served in ` + "`audit`" + ` mode and refused with ` + "`403`" + `
  (` + "`401`" + ` for a failed authentication) in ` + "`enforced`" + ` mode; ` + "`" + authVerdictError + "`" + ` is served in ` + "`audit`" + `
  mode and refused with ` + "`503`" + ` in ` + "`enforced`" + ` mode. When the token names the node of
  its pod, that node must be the node in the delegation. A holder of that
  ServiceAccount can already do more through the Kubernetes API than
  ` + "`longhorn-edit`" + ` allows here. The network between the nodes must be trusted, as
  the API port has no TLS. From any other caller, the delegation headers
  (every header whose name starts with ` + "`" + delegationHeaderPrefix + "`" + `) are dropped, the
  request is checked as any other, and the attempt is logged as check
  ` + "`" + authCheckDelegation + "`" + ` with verdict ` + "`" + authVerdictUntrusted + "`" + ` and the names of the headers
  (` + "`delegationHeaders`" + `).
- Decisions are logged in ` + "`audit`" + ` and ` + "`enforced`" + ` mode, allows and refusals
  alike. The kind of a decision is the caller, the route, the check, the
  verdict, and the reason; for a request without an authenticated caller,
  also the host of the client address. The first decision of each kind is
  logged at Info as ` + "`" + decisionMessage + "`" + ` with ` + "`record=" + decisionRecordFirstSeen + "`" + `. It tells
  where the request came from: the caller and its groups, the client
  address (` + "`peer`" + `), the ` + "`X-Forwarded-For`" + ` header, the user agent, and the node of
  the longhorn-manager that forwarded the request (` + "`forwardedBy`" + `). It tells what
  the request asked for: the method, the path with the action, the route,
  and the check. The client can set the user agent and ` + "`X-Forwarded-For`" + ` to
  any value. ` + "`forwardedBy`" + ` comes only from a trusted delegation. Each value from
  the request is cut to at most ` + decisionMaxLengthText + ` bytes. No token or other credential
  is logged.
- The field ` + "`role`" + ` is ` + "`" + authRoleEntry + "`" + ` on the manager the client reached, which decides
  before it knows whether it forwards the request (the log line "Forwarding
  request to" tells that it did), and ` + "`" + authRoleHandler + "`" + ` on the manager that serves a
  delegated request. A forwarded request therefore has two records, one on
  each manager. The record of the handler has the check ` + "`" + authCheckDelegation + "`" + `, the
  verdict of the entry, and the caller and source the entry saw; it adds
  the address of the forwarding manager (` + "`forwarderPeer`" + `), its node
  (` + "`forwardedBy`" + `), whether the token proves that node (` + "`forwardedByVerified`" + `),
  and the mode of the entry (` + "`entryMode`" + `).
- Later decisions of the same kind are logged at Debug with
  ` + "`record=" + decisionRecordRepeat + "`" + `. Every ` + decisionRecordWindowText + `, one line ` + "`" + decisionSummaryMessage + "`" + ` per kind
  that came again gives the count, the time of the first and the last
  repeat, and the fields of the last repeat. A kind that does not come for a
  whole window is first seen again when it comes back. At most
  ` + decisionRecordCapacityText + ` kinds are kept; the kind seen least recently is dropped first,
  after its summary. The summaries are also logged when longhorn-manager
  stops. The Longhorn setting ` + "`log-level`" + ` decides what is printed.

## Reading the endpoint table

- **Method** ` + "`" + routeMethodWebsocket + "`" + ` is a websocket stream. It is authorized once, when it is
  opened, whatever the HTTP method of the request.
- **Action** is the value of the query parameter ` + "`" + routeActionQuery + "`" + ` of a POST.
- **Class** is ` + "`" + routeClassRead + "`" + `, ` + "`" + routeClassReadThroughPost + "`" + ` (an action that only reads), or
  ` + "`" + routeClassWrite + "`" + `. An endpoint is a read when it asks for nothing but ` + "`get`" + `,
  ` + "`list`" + `, and ` + "`watch`" + `.
- **Admin** marks an endpoint whose permissions amount to administering the
  cluster. See "Administration-equivalent endpoints".
- **Checks** lists the permissions, each followed by where its namespace and
  its object name come from:
  - "name from the URL" is a path variable; "name from body" is a field of
    the JSON request body; "volume status" and "cluster state" are read by
    longhorn-manager before the handler runs.
  - "every object" means the check carries no object name. A permission
    that is limited with ` + "`resourceNames`" + ` does not satisfy it.
  - A ` + "`create`" + ` check never carries an object name, because RBAC cannot limit
    creation by name. ` + "`list`" + ` and ` + "`watch`" + ` checks carry none either.
  - "namespace from body" is a field of the request body as well. When the
    body leaves that field empty, the check asks for the permission in
    every namespace.
  - "only when" marks a check that is asked for under that condition only.
  - **Rule** is a condition on the request body that no permission can
    express. It is evaluated after every check has passed, and the request
    is refused with ` + "`403`" + ` when it does not hold. Rules apply in ` + "`enforced`" + `
    mode, are logged in ` + "`audit`" + ` mode, and are not evaluated in ` + "`disabled`" + `
    mode, where these endpoints act on the object the body names whatever
    the URL says.
`

const permissionDocumentRoles = `The chart installs two ClusterRoles. Neither is aggregated into the built-in
` + "`view`" + `, ` + "`edit`" + `, or ` + "`admin`" + ` roles: nobody gets access to the REST API without a
binding to one of them, or to a role written from the table below.
`

const longhornViewNotes = `Reads everything the API serves: every ` + "`" + routeClassRead + "`" + ` and ` + "`" + routeClassReadThroughPost + "`" + `
endpoint, websocket streams included. A RoleBinding in the Longhorn namespace
is enough.

- It can download the content of every backing image:
  ` + "`GET /v1/backingimages/{name}/download`" + ` asks for ` + "`get backingimages`" + ` only.
- It cannot download a support bundle, which also asks for ` + "`delete`" + `. It can
  list the support bundles and read their state.
- It cannot read Secrets.
`

const longhornEditNotes = `May call every endpoint. **This role is equivalent to cluster administration.**
Its holder can change the settings that drive privileged pods, turn any host
path into a disk, run a chosen image privileged on every node, restore
cluster-scoped objects from a backup, and collect support bundles. Bind it
only to identities you would also make cluster administrators.

- A RoleBinding in the Longhorn namespace covers every check on a Longhorn
  object, and the Secrets and PVCs of the Longhorn namespace.
- PersistentVolumes are cluster-scoped, and the Secrets and PVCs an endpoint
  refers to may be in another namespace: ` + "`pvCreate`" + `, ` + "`pvcCreate`" + `, ` + "`expand`" + ` of a
  volume with a PVC, and the Secret references of backing images need a
  ClusterRoleBinding, or bindings in the namespaces concerned.
- A ClusterRoleBinding to this role also lets its holder read every Secret
  and create or update every PVC of the cluster through the Kubernetes API.
`

const permissionDocumentUI = `In ` + "`audit`" + ` and ` + "`enforced`" + ` mode the chart binds the ServiceAccount of the
Longhorn UI to ` + "`longhorn-edit`" + ` with a ClusterRoleBinding, so that the UI can call
every endpoint. The binding is administration-equivalent and includes reading
every Secret of the cluster. The UI has no identity per user: everyone who can
reach the UI acts with this role. In ` + "`disabled`" + ` mode the chart binds nothing to
the UI.
`

const permissionDocumentAdministration = `The permissions of these endpoints give their holder the means to take over
nodes or the cluster, whatever else RBAC denies them. All of them are in
` + "`longhorn-edit`" + `. Leave them out of a role you write for an identity that is
not a cluster administrator.
`

const permissionDocumentNotes = `- ` + "`/v1/schemas`" + ` and ` + "`/v1/apiversions`" + ` need a token and no permission.
- ` + "`pvcCreate`" + `: while the volume status does not name the PV yet (the seconds
  after ` + "`pvCreate`" + `), the endpoint asks for ` + "`update persistentvolumes`" + ` on every
  PV. A caller with the permission on one PV only is refused until then.
- ` + "`POST /v1/systembackups`" + ` and ` + "`POST /v1/systemrestores`" + `: the backup and the
  restore are carried out by controllers with the permissions of Longhorn.
  The endpoints check only the objects they write themselves, like creating
  the same object with kubectl. Whoever may create a SystemRestore therefore
  controls every object a system backup can hold.
- ` + "`POST /v1/volumes`" + ` asks for ` + "`create backingimages`" + ` whenever the backing
  image the body names does not exist, also when no backup of it exists and
  the request then fails.
- ` + "`backupDelete`" + ` of an existing backup through a backup volume that does not
  exist is refused.
- ` + "`snapshotDelete`" + ` checks the Snapshot object by name only. The snapshot is
  deleted in the engine of the volume in the URL.
- ` + "`POST /v1/snapshotgroups`" + ` is one route: the handler chooses by the action,
  and an action that is not in the table is refused.
- The stream ` + "`/v1/ws/volumes`" + ` asks for ` + "`watch volumes`" + ` and also carries the
  engines, replicas, and backup state of the volumes.
- The checks that depend on the cluster state read it before the handler
  does. A change in between is not noticed.
`
