package api

import (
	"fmt"
	"slices"
	"strings"

	lhgroup "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn"
)

// roleRule is one rule of a ClusterRole: the verbs it allows on the resources
// of one API group.
type roleRule struct {
	group     string
	resources []string
	verbs     []string
}

// shippedRole is a ClusterRole the Longhorn chart installs to grant access to
// the REST API. The rules here are the ones the tests hold against the route
// declarations; the permission document prints them, and k8s/rest-api-roles.yaml
// holds them as the chart template that longhorn/longhorn copies.
type shippedRole struct {
	name  string
	rules []roleRule
	// notes is what the permission document tells an administrator about
	// the role before its rules.
	notes string
}

// allows reports whether the role grants the verb on the resource. A role
// says nothing about namespaces: its binding decides where it applies.
func (r shippedRole) allows(verb, group, resource string) bool {
	return slices.ContainsFunc(r.rules, func(rule roleRule) bool {
		return rule.group == group && slices.Contains(rule.resources, resource) && slices.Contains(rule.verbs, verb)
	})
}

var (
	readVerbs = []string{"get", "list", "watch"}
	// objectVerbs act on one object, so a check with one of them and no
	// object name asks for the permission on every object.
	objectVerbs = []string{"get", "update", "delete"}
)

// viewRules lets a caller read everything the API serves. A resource is
// granted all three read verbs, also where the API asks for fewer.
var viewRules = []roleRule{
	{
		group: lhgroup.GroupName,
		resources: []string{
			"backingimages", "backupbackingimages", "backups", "backuptargets", "backupvolumes", "engineimages",
			"instancemanagers", "nodes", "orphans", "recurringjobs", "settings", "shardgroups", "shards",
			"snapshotgroups", "snapshots", "supportbundles", "systembackups", "systemrestores",
			"volumeattachments", "volumes",
		},
		verbs: readVerbs,
	},
	{group: "", resources: []string{"events"}, verbs: readVerbs},
}

// longhornViewRole reads every Longhorn object the API exposes and the events
// of the Longhorn namespace. It cannot download a support bundle, which also
// needs "delete".
var longhornViewRole = shippedRole{name: "longhorn-view", rules: viewRules, notes: longhornViewNotes}

// longhornEditRole may call every endpoint: what longhornViewRole reads, every
// write the routes declare, and the objects of Kubernetes itself that the
// endpoints read or write for their caller.
var longhornEditRole = shippedRole{name: "longhorn-edit", notes: longhornEditNotes, rules: slices.Concat(viewRules, []roleRule{
	{
		group:     lhgroup.GroupName,
		resources: []string{"backingimages", "backuptargets", "recurringjobs", "volumes"},
		verbs:     []string{"create", "update", "delete"},
	},
	{
		group: lhgroup.GroupName,
		resources: []string{
			"backupbackingimages", "backups", "engineimages", "snapshotgroups", "snapshots", "supportbundles",
			"systembackups", "systemrestores",
		},
		verbs: []string{"create", "delete"},
	},
	{
		group:     lhgroup.GroupName,
		resources: []string{"backupvolumes", "nodes", "replicas"},
		verbs:     []string{"update", "delete"},
	},
	{group: lhgroup.GroupName, resources: []string{"settings", "volumeattachments"}, verbs: []string{"update"}},
	{group: lhgroup.GroupName, resources: []string{"orphans"}, verbs: []string{"delete"}},
	{group: "", resources: []string{"secrets"}, verbs: []string{"get"}},
	{group: "", resources: []string{"persistentvolumes", "persistentvolumeclaims"}, verbs: []string{"create", "update"}},
})}

// shippedRoles are the roles of the permission document, in its order.
var shippedRoles = []shippedRole{longhornViewRole, longhornEditRole}

// shippedRolesChartTemplateHeader opens the generated chart template of the
// shipped roles.
const shippedRolesChartTemplateHeader = `# The ClusterRoles of the Longhorn REST API. Generated from shippedRoles in
# api/auth_roles.go of longhorn/longhorn-manager. Do not edit.
# Regenerate: UPDATE_API_PERMISSIONS=1 go test ./api -run TestAuthShippedRolesChartTemplateIsUpToDate
# The workflow create-crd-update-pr-in-longhorn-repo.yml of
# longhorn/longhorn-manager copies this file into chart/templates/ of
# longhorn/longhorn. It is a Helm template, and kubectl apply cannot use it.
#
# The roles grant access to the Longhorn REST API when
# longhornManager.apiAuthMode is "audit" or "enforced". Nothing is bound to
# them here, and they are not aggregated into the built-in view, edit, or
# admin roles. api/permissions.md of longhorn/longhorn-manager tells what each
# endpoint asks of its caller.
#
`

// chartLabelsLine gives a role of the chart template the labels of the
// chart, as k8s/crds.yaml gives them to a CRD. It is the only Helm action in
// the template.
const chartLabelsLine = `  labels: {{- include "longhorn.labels" . | nindent 4 }}`

// shippedRolesChartTemplate renders the shipped roles as a template of the
// Longhorn chart. The template in the repository is this text, and a test
// fails when the two differ.
func shippedRolesChartTemplate() string {
	var b strings.Builder
	b.WriteString(shippedRolesChartTemplateHeader)
	for i, role := range shippedRoles {
		if i > 0 {
			b.WriteString("---\n")
		}
		fmt.Fprintf(&b, "# %v\n#\n", role.name)
		for line := range strings.Lines(strings.TrimSpace(role.notes)) {
			b.WriteString(strings.TrimRight("# "+strings.TrimRight(line, "\n"), " ") + "\n")
		}
		fmt.Fprintf(&b, "apiVersion: rbac.authorization.k8s.io/v1\nkind: ClusterRole\nmetadata:\n  name: %v\n%v\n%v",
			role.name, chartLabelsLine, role.documentRules())
	}
	return b.String()
}
