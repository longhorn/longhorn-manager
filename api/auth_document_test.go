package api

import (
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	// permissionDocumentFile is the API permission document in the
	// repository, next to its generator.
	permissionDocumentFile = "permissions.md"
	// permissionDocumentUpdateEnv makes the test write the document instead
	// of comparing it.
	permissionDocumentUpdateEnv = "UPDATE_API_PERMISSIONS"
)

func testRegistry(t *testing.T) *routeRegistry {
	t.Helper()
	_, registry := newRouter(newAuthTestEnv(t, AuthModeEnforced).server)
	return registry
}

func TestAuthPermissionDocumentIsUpToDate(t *testing.T) {
	generated := testRegistry(t).permissionDocument()

	if os.Getenv(permissionDocumentUpdateEnv) != "" {
		require.NoError(t, os.WriteFile(permissionDocumentFile, []byte(generated), 0o644))
		return
	}

	committed, err := os.ReadFile(permissionDocumentFile)
	require.NoError(t, err)
	assert.Equal(t, string(committed), generated,
		"api/%v is out of date with the route declarations; regenerate it with %v=1 go test ./api -run %v",
		permissionDocumentFile, permissionDocumentUpdateEnv, t.Name())
}

// documentRow returns the row of the endpoint table for a route.
func documentRow(t *testing.T, document, method, path, action string) string {
	t.Helper()

	prefix := "| " + method + " | `" + path + "` | " + action + " |"
	_, endpoints, found := strings.Cut(document, "\n## Endpoints\n")
	require.True(t, found)
	var rows []string
	for line := range strings.SplitSeq(endpoints, "\n") {
		if strings.HasPrefix(line, prefix) {
			rows = append(rows, line)
		}
	}
	require.Len(t, rows, 1, "rows of %v %v %v", method, path, action)
	return rows[0]
}

func TestAuthPermissionDocumentRows(t *testing.T) {
	document := testRegistry(t).permissionDocument()

	testCases := []struct {
		name   string
		method string
		path   string
		action string
		expect string
	}{
		{
			name:   "a collection is read with list",
			method: "GET", path: "/v1/volumes", action: "-",
			expect: "| GET | `/v1/volumes` | - | read |  | `list volumes.longhorn.io` |",
		},
		{
			name:   "an object is named by the URL",
			method: "DELETE", path: "/v1/volumes/{name}", action: "-",
			expect: "| DELETE | `/v1/volumes/{name}` | - | write |  | `delete volumes.longhorn.io` (name from the URL: `{name}`) |",
		},
		{
			name:   "an action that only reads",
			method: "POST", path: "/v1/volumes/{name}", action: "`snapshotList`",
			expect: "| POST | `/v1/volumes/{name}` | `snapshotList` | read through POST |  | `get volumes.longhorn.io` (name from the URL: `{name}`) |",
		},
		{
			name:   "a stream",
			method: "WS", path: "/v1/ws/{period}/events", action: "-",
			expect: "| WS | `/v1/ws/{period}/events` | - | read |  | `watch events` |",
		},
		{
			name:   "a route that needs a token only",
			method: "GET", path: "/v1/schemas/{id}", action: "-",
			expect: "| GET | `/v1/schemas/{id}` | - | read |  | none: every authenticated caller |",
		},
		{
			name:   "a check without an object name",
			method: "PUT", path: "/v1/backuptargets", action: "-",
			expect: "| PUT | `/v1/backuptargets` | - | write |  | `update backuptargets.longhorn.io` (every object)<br>`list backuptargets.longhorn.io` |",
		},
		{
			name:   "checks in another namespace and on a cluster-scoped object, from the body and the cluster state",
			method: "POST", path: "/v1/volumes/{name}", action: "`pvcCreate`",
			expect: "| POST | `/v1/volumes/{name}` | `pvcCreate` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`)" +
				"<br>`create persistentvolumeclaims` (namespace from body: namespace)" +
				"<br>`update persistentvolumes` (cluster-scoped; name from volume status: name of the PV, or every PV while the status names none) |",
		},
		{
			name:   "a conditional check",
			method: "POST", path: "/v1/volumes/{name}", action: "`pvCreate`",
			expect: "| POST | `/v1/volumes/{name}` | `pvCreate` | write |  | `update volumes.longhorn.io` (name from the URL: `{name}`)" +
				"<br>`create persistentvolumes` (cluster-scoped)" +
				"<br>`get secrets` (namespace from body: secretNamespace, or longhorn-system; name from body: secretName, or longhorn-crypto; only when the volume is encrypted) |",
		},
		{
			name:   "a rule on the body, on an action that only reads",
			method: "POST", path: "/v1/backupvolumes/{backupVolumeName}", action: "`backupGet`",
			expect: "| POST | `/v1/backupvolumes/{backupVolumeName}` | `backupGet` | read through POST |  | `get backups.longhorn.io` (name from body: name)" +
				"<br>Rule: the backup the body names, when it exists, is a backup of the backup volume in the URL |",
		},
		{
			name:   "an action its handler dispatches on",
			method: "POST", path: "/v1/snapshotgroups", action: "`preview`",
			expect: "| POST | `/v1/snapshotgroups` | `preview` | read through POST |  | `list volumes.longhorn.io` |",
		},
		{
			name:   "a download that deletes is a write, and administration-equivalent",
			method: "GET", path: "/v1/supportbundles/{name}/{bundleName}/download", action: "-",
			expect: "| GET | `/v1/supportbundles/{name}/{bundleName}/download` | - | write | yes | `get supportbundles.longhorn.io` (name from the URL: `{bundleName}`)" +
				"<br>`delete supportbundles.longhorn.io` (name from the URL: `{bundleName}`) |",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expect, documentRow(t, document, tc.method, tc.path, tc.action))
		})
	}
}

func TestAuthPermissionDocumentListsEveryDeclaration(t *testing.T) {
	registry := testRegistry(t)
	_, endpoints, found := strings.Cut(registry.permissionDocument(), "\n## Endpoints\n")
	require.True(t, found)

	assert.Equal(t, len(registry.declarations), strings.Count(endpoints, "\n| ")-2, "one row per declaration, after the header and its separator")
}

func TestAuthAdministrationEquivalentEndpoints(t *testing.T) {
	registry := testRegistry(t)

	var marked []string
	for _, declaration := range registry.inOrder() {
		if declaration.administration != "" {
			marked = append(marked, declaration.endpoint())
		}
	}
	assert.Equal(t, []string{
		"PUT /v1/settings/{name}",
		"POST /v1/nodes/{name}?action=diskUpdate",
		"POST /v1/engineimages",
		"POST /v1/backingimages",
		"POST /v1/supportbundles",
		"GET /v1/supportbundles/{name}/{bundleName}/download",
		"POST /v1/systembackups",
		"POST /v1/systemrestores",
	}, marked)

	document := registry.permissionDocument()
	_, section, found := strings.Cut(document, "\n## Administration-equivalent endpoints\n")
	require.True(t, found)
	section, _, _ = strings.Cut(section, "\n## ")
	for _, endpoint := range marked {
		assert.Contains(t, section, "| `"+endpoint+"` | ", "the document says why the endpoint is administration-equivalent")
	}
	assert.Contains(t, document, "**This role is equivalent to cluster administration.**")
	assert.Contains(t, document, "It can download the content of every backing image")
}

func TestAuthClassifiesPutDeleteAsWriteAndStreamsAsRead(t *testing.T) {
	for _, declaration := range testRegistry(t).inOrder() {
		class := declaration.classification()
		switch declaration.method {
		case "PUT", "DELETE":
			assert.Equal(t, routeClassWrite, class, declaration.key())
		case routeMethodWebsocket:
			assert.Equal(t, routeClassRead, class, declaration.key())
		}
	}
}

// grant is one verb on one resource.
type grant struct {
	verb     string
	group    string
	resource string
}

func grantsOf(role shippedRole) []grant {
	var grants []grant
	for _, rule := range role.rules {
		for _, resource := range rule.resources {
			for _, verb := range rule.verbs {
				grants = append(grants, grant{verb: verb, group: rule.group, resource: resource})
			}
		}
	}
	return grants
}

func TestAuthShippedRolesMatchTheDeclarations(t *testing.T) {
	registry := testRegistry(t)
	view, edit := longhornViewRole, longhornEditRole

	asked := map[grant]bool{}
	read := map[grant]bool{}
	for _, declaration := range registry.inOrder() {
		for _, c := range declaration.allChecks() {
			g := grant{verb: c.verb, group: c.group, resource: c.resource}
			asked[g] = true

			assert.True(t, edit.allows(c.verb, c.group, c.resource),
				"%v does not grant %q on %q, which %v asks for", edit.name, c.verb, c.resourceName(), declaration.key())
			if declaration.classification() == routeClassWrite {
				continue
			}
			read[g] = true
			assert.True(t, view.allows(c.verb, c.group, c.resource),
				"%v does not grant %q on %q, which %v asks for", view.name, c.verb, c.resourceName(), declaration.key())
		}
	}

	t.Run("the view role only reads, and only what a read endpoint serves", func(t *testing.T) {
		for _, g := range grantsOf(view) {
			assert.Contains(t, readVerbs, g.verb, "%v", g)
			assert.True(t, slices.ContainsFunc(readVerbs, func(verb string) bool {
				return read[grant{verb: verb, group: g.group, resource: g.resource}]
			}), "no read endpoint asks for %v", g)
		}
		assert.False(t, view.allows("get", "", "secrets"))
	})

	t.Run("the edit role grants no write that no endpoint asks for", func(t *testing.T) {
		for _, g := range grantsOf(edit) {
			if view.allows(g.verb, g.group, g.resource) {
				continue
			}
			assert.True(t, asked[g], "no endpoint asks for %v", g)
		}
	})

	t.Run("the roles are in the document as they are tested", func(t *testing.T) {
		document := registry.permissionDocument()
		assert.Contains(t, document, "### longhorn-view\n")
		assert.Contains(t, document, "### longhorn-edit\n")
		assert.Contains(t, document, `- apiGroups: [""]
  resources: ["events"]
  verbs: ["get", "list", "watch"]
`)
		assert.Contains(t, document, `- apiGroups: ["longhorn.io"]
  resources: ["backupvolumes", "nodes", "replicas"]
  verbs: ["update", "delete"]
`)
		assert.Contains(t, document, `- apiGroups: [""]
  resources: ["persistentvolumes", "persistentvolumeclaims"]
  verbs: ["create", "update"]
`)
	})
}

// boundRole is the policy of a caller that holds a role: in one namespace
// through a RoleBinding, or in the whole cluster when namespace is empty.
func boundRole(role shippedRole, namespace string) func(askedCheck) bool {
	return func(question askedCheck) bool {
		if namespace != "" && question.namespace != namespace {
			return false
		}
		return role.allows(question.verb, question.group, question.resource)
	}
}

func TestAuthCallersBoundToTheShippedRoles(t *testing.T) {
	registry := testRegistry(t)
	routes := func(t *testing.T) []registeredRoute {
		router, _ := newRouter(newAuthTestEnv(t, AuthModeEnforced).server)
		return append(walkRoutes(t, router), registeredRoute{
			key: "POST /v1/snapshotgroups?action=preview", method: "POST", path: "/v1/snapshotgroups", action: "preview",
		})
	}

	t.Run("longhorn-view in the Longhorn namespace reads everything and writes nothing", func(t *testing.T) {
		env, _ := newPolicyTestEnv(t, AuthModeEnforced, boundRole(longhornViewRole, authTestNamespace))
		for _, route := range routes(t) {
			declaration := registry.declarations[route.key]
			if declaration == nil {
				require.Contains(t, openRoutes, route.key)
				continue
			}
			rec := httptest.NewRecorder()
			env.router.ServeHTTP(rec, route.request(tokenDedicatedAudience))
			if declaration.classification() == routeClassWrite {
				assert.Equal(t, http.StatusForbidden, rec.Code, route.key)
			} else {
				assert.NotContains(t, []int{http.StatusUnauthorized, http.StatusForbidden}, rec.Code, route.key)
			}
		}
	})

	// Calling every route as longhorn-edit would run every handler; that
	// the role covers every declaration is what
	// TestAuthShippedRolesMatchTheDeclarations holds. Here: the binding
	// decides where the role applies.
	pvCreate := func(t *testing.T, namespace string) (*authTestEnv, *httptest.ResponseRecorder) {
		env, _ := newPolicyTestEnv(t, AuthModeEnforced, boundRole(longhornEditRole, namespace))
		inputTestCluster{t: t, env: env}.volume(nil)
		return env, env.do("POST", "/v1/volumes/"+inputTestVolume+"?action=pvCreate", tokenDedicatedAudience, `{"pvName":"pv"}`)
	}

	t.Run("longhorn-edit in the cluster creates a PV", func(t *testing.T) {
		env, rec := pvCreate(t, "")
		assert.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		assert.True(t, wrote(env.kubeClient.Actions(), "create", "persistentvolumes"))
	})

	t.Run("longhorn-edit in the Longhorn namespace lacks the cluster-scoped PV", func(t *testing.T) {
		env, rec := pvCreate(t, authTestNamespace)
		assert.Equal(t, http.StatusForbidden, rec.Code)
		assert.Contains(t, rec.Body.String(), "create persistentvolumes")
		assert.False(t, wrote(env.kubeClient.Actions(), "create", "persistentvolumes"))
	})
}
