package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/gorilla/mux"
	"github.com/gorilla/websocket"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"k8s.io/apiserver/pkg/authorization/authorizer"
)

// askedCheck is one question to the authorizer.
type askedCheck struct {
	verb      string
	group     string
	resource  string
	namespace string
	name      string
}

// policyAuthorizer allows what its policy allows and records every question
// it is asked.
type policyAuthorizer struct {
	allow func(askedCheck) bool

	mu    sync.Mutex
	asked []askedCheck
}

func (f *policyAuthorizer) Authorize(_ context.Context, attrs authorizer.Attributes) (authorizer.Decision, string, error) {
	question := askedCheck{
		verb:      attrs.GetVerb(),
		group:     attrs.GetAPIGroup(),
		resource:  attrs.GetResource(),
		namespace: attrs.GetNamespace(),
		name:      attrs.GetName(),
	}
	f.mu.Lock()
	f.asked = append(f.asked, question)
	f.mu.Unlock()

	if attrs.IsResourceRequest() && f.allow(question) {
		return authorizer.DecisionAllow, "", nil
	}
	return authorizer.DecisionNoOpinion, "no RBAC rule matched", nil
}

func (f *policyAuthorizer) questions() []askedCheck {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.asked)
}

func allowEverything(askedCheck) bool { return true }

func allowNothing(askedCheck) bool { return false }

// allowReading is the policy of a read-only identity.
func allowReading(question askedCheck) bool {
	return slices.Contains([]string{"get", "list", "watch"}, question.verb)
}

// newPolicyTestEnv builds the real router with a caller that holds the
// permissions the policy allows.
func newPolicyTestEnv(t *testing.T, mode AuthMode, allow func(askedCheck) bool) (*authTestEnv, *policyAuthorizer) {
	t.Helper()

	authz := &policyAuthorizer{allow: allow}
	env := &authTestEnv{authn: &fakeAuthenticator{}}
	env.build(t, func(logger logrus.FieldLogger) *Auth {
		return NewAuth(mode, authTestNamespace, env.authn, authz, logger)
	})
	return env, authz
}

// registeredRoute is a route as the router serves it, whatever the way it was
// registered.
type registeredRoute struct {
	key    string
	method string
	path   string
	action string
}

// request returns a request that matches the route.
func (r registeredRoute) request(token string) *http.Request {
	method := r.method
	if method == "" {
		method = "GET"
	}
	target := regexp.MustCompile(`\{[^}]+\}`).ReplaceAllString(r.path, "x")
	if r.action != "" {
		target += "?action=" + r.action
	}
	req := httptest.NewRequest(method, target, strings.NewReader("{}"))
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	return req
}

func walkRoutes(t *testing.T, router *mux.Router) []registeredRoute {
	t.Helper()

	var routes []registeredRoute
	require.NoError(t, router.Walk(func(route *mux.Route, _ *mux.Router, _ []*mux.Route) error {
		registered := registeredRoute{key: muxRouteKey(route)}
		if methods, err := route.GetMethods(); err == nil {
			require.Len(t, methods, 1)
			registered.method = methods[0]
		}
		path, err := route.GetPathTemplate()
		require.NoError(t, err)
		registered.path = path
		if queries, _ := route.GetQueriesTemplates(); len(queries) > 0 {
			require.Len(t, queries, 1, "route %v", registered.key)
			action, ok := strings.CutPrefix(queries[0], "action=")
			require.True(t, ok, "route %v", registered.key)
			registered.action = action
		}
		routes = append(routes, registered)
		return nil
	}))
	return routes
}

// undeclaredRoutes returns the routes of the router that neither declare
// their permissions nor are open routes.
func undeclaredRoutes(t *testing.T, router *mux.Router, registry *routeRegistry) []string {
	t.Helper()

	var undeclared []string
	for _, route := range walkRoutes(t, router) {
		if _, declared := registry.declarations[route.key]; !declared && !slices.Contains(openRoutes, route.key) {
			undeclared = append(undeclared, route.key)
		}
	}
	return undeclared
}

func TestAuthEveryRouteIsDeclaredOrOpen(t *testing.T) {
	env := newAuthTestEnv(t, AuthModeEnforced)

	t.Run("the API", func(t *testing.T) {
		router, registry := newRouter(env.server)

		assert.Empty(t, undeclaredRoutes(t, router, registry),
			"declare the permissions of these routes where they are registered in NewRouter")

		var keys []string
		for _, route := range walkRoutes(t, router) {
			keys = append(keys, route.key)
		}
		assert.Len(t, keys, 168)
		sorted := slices.Sorted(slices.Values(keys))
		assert.Equal(t, sorted, slices.Compact(slices.Clone(sorted)), "two routes share a key")

		var unregistered []string
		for key := range registry.declarations {
			if !slices.Contains(keys, key) {
				unregistered = append(unregistered, key)
			}
		}
		assert.Equal(t, []string{"POST /v1/snapshotgroups?action=preview"}, unregistered,
			"only an action that is dispatched by its handler is declared without a route of its own")
	})

	t.Run("a route registered without a declaration is reported", func(t *testing.T) {
		router, registry := newRouter(env.server)
		router.Methods("PUT").Path("/v1/volumes/{name}/secret").HandlerFunc(func(http.ResponseWriter, *http.Request) {})
		router.Methods("POST").Path("/v1/volumes/{name}").Queries("action", "undeclared").HandlerFunc(func(http.ResponseWriter, *http.Request) {})
		router.Path("/v1/ws/secrets").HandlerFunc(func(http.ResponseWriter, *http.Request) {})

		assert.Equal(t, []string{
			"PUT /v1/volumes/{name}/secret",
			"POST /v1/volumes/{name}?action=undeclared",
			"WS /v1/ws/secrets",
		}, undeclaredRoutes(t, router, registry))
	})
}

func TestAuthRefusesRouteWithoutDeclaration(t *testing.T) {
	testCases := []struct {
		name            string
		mode            AuthMode
		token           string
		expectStatus    int
		expectRan       bool
		expectDecisions []string
	}{
		{
			name: "enforced", mode: AuthModeEnforced, token: tokenDedicatedAudience,
			expectStatus:    http.StatusForbidden,
			expectDecisions: []string{"declaration -> deny"},
		},
		{
			name: "enforced without token", mode: AuthModeEnforced,
			expectStatus:    http.StatusUnauthorized,
			expectDecisions: []string{"authentication -> deny"},
		},
		{
			name: "audit", mode: AuthModeAudit, token: tokenDedicatedAudience,
			expectStatus: http.StatusOK, expectRan: true,
			expectDecisions: []string{"declaration -> deny"},
		},
		{
			name: "disabled", mode: AuthModeDisabled,
			expectStatus: http.StatusOK, expectRan: true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			env, authz := newPolicyTestEnv(t, tc.mode, allowEverything)
			ran := false
			router, _ := newRouter(env.server)
			router.Methods("DELETE").Path("/v1/everything").HandlerFunc(func(http.ResponseWriter, *http.Request) { ran = true })

			req := httptest.NewRequest("DELETE", "/v1/everything", nil)
			if tc.token != "" {
				req.Header.Set("Authorization", "Bearer "+tc.token)
			}
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)

			assert.Equal(t, tc.expectStatus, rec.Code, rec.Body.String())
			assert.Equal(t, tc.expectRan, ran)
			assert.Equal(t, tc.expectDecisions, env.decisionLogs())
			assert.Empty(t, authz.questions(), "there is no permission to ask for")
		})
	}
}

func TestAuthRoutePermissions(t *testing.T) {
	const lh = "longhorn.io"
	testCases := []struct {
		name   string
		method string
		path   string
		expect []askedCheck
	}{
		{
			name:   "collection GET lists",
			method: "GET", path: "/v1/volumes",
			expect: []askedCheck{{verb: "list", group: lh, resource: "volumes"}},
		},
		{
			name:   "item GET gets the object in the URL",
			method: "GET", path: "/v1/volumes/vol-1",
			expect: []askedCheck{{verb: "get", group: lh, resource: "volumes", name: "vol-1"}},
		},
		{
			name:   "item GET with another URL variable",
			method: "GET", path: "/v1/backuptargets/default",
			expect: []askedCheck{{verb: "get", group: lh, resource: "backuptargets", name: "default"}},
		},
		{
			name:   "PUT updates",
			method: "PUT", path: "/v1/settings/backup-concurrent-limit",
			expect: []askedCheck{{verb: "update", group: lh, resource: "settings", name: "backup-concurrent-limit"}},
		},
		{
			name:   "DELETE deletes",
			method: "DELETE", path: "/v1/volumes/vol-1",
			expect: []askedCheck{{verb: "delete", group: lh, resource: "volumes", name: "vol-1"}},
		},
		{
			name:   "collection POST creates, without a name",
			method: "POST", path: "/v1/recurringjobs",
			expect: []askedCheck{{verb: "create", group: lh, resource: "recurringjobs"}},
		},
		{
			name:   "mutating action updates the owning resource",
			method: "POST", path: "/v1/volumes/vol-1?action=updateReplicaCount",
			expect: []askedCheck{{verb: "update", group: lh, resource: "volumes", name: "vol-1"}},
		},
		{
			name:   "read-only action gets",
			method: "POST", path: "/v1/volumes/vol-1?action=recurringJobList",
			expect: []askedCheck{{verb: "get", group: lh, resource: "volumes", name: "vol-1"}},
		},
		{
			name:   "read-only action lists",
			method: "POST", path: "/v1/volumes/vol-1?action=snapshotCRList",
			expect: []askedCheck{{verb: "list", group: lh, resource: "snapshots"}},
		},
		{
			name:   "attach writes the volume attachment",
			method: "POST", path: "/v1/volumes/vol-1?action=attach",
			expect: []askedCheck{
				{verb: "update", group: lh, resource: "volumeattachments", name: "vol-1"},
				{verb: "update", group: lh, resource: "volumes", name: "vol-1"},
			},
		},
		{
			name:   "detach writes the volume attachment",
			method: "POST", path: "/v1/volumes/vol-1?action=detach",
			expect: []askedCheck{
				{verb: "update", group: lh, resource: "volumeattachments", name: "vol-1"},
				{verb: "update", group: lh, resource: "volumes", name: "vol-1"},
			},
		},
		{
			name:   "backup list of a backup volume reads backups",
			method: "POST", path: "/v1/backupvolumes/bv-1?action=backupList",
			expect: []askedCheck{{verb: "list", group: lh, resource: "backups"}},
		},
		{
			name:   "backup list of a volume reads backups",
			method: "POST", path: "/v1/backupvolumes/bv-1?action=backupListByVolume",
			expect: []askedCheck{{verb: "list", group: lh, resource: "backups"}},
		},
		{
			name:   "backup get reads backups",
			method: "POST", path: "/v1/backupvolumes/bv-1?action=backupGet",
			expect: []askedCheck{{verb: "get", group: lh, resource: "backups"}},
		},
		{
			name:   "restoring a backup backing image creates a backing image",
			method: "POST", path: "/v1/backupbackingimages/bbi-1?action=backupBackingImageRestore",
			expect: []askedCheck{
				{verb: "get", group: lh, resource: "backupbackingimages", name: "bbi-1"},
				{verb: "create", group: lh, resource: "backingimages"},
			},
		},
		{
			name:   "downloading a support bundle deletes it",
			method: "GET", path: "/v1/supportbundles/node-1/bundle-1/download",
			expect: []askedCheck{
				{verb: "get", group: lh, resource: "supportbundles", name: "bundle-1"},
				{verb: "delete", group: lh, resource: "supportbundles", name: "bundle-1"},
			},
		},
		{
			name:   "events are in the core group",
			method: "GET", path: "/v1/events",
			expect: []askedCheck{{verb: "list", resource: "events"}},
		},
		{
			name:   "tags are read from the nodes",
			method: "GET", path: "/v1/disktags",
			expect: []askedCheck{{verb: "list", group: lh, resource: "nodes"}},
		},
		{
			name:   "websocket watches",
			method: "GET", path: "/v1/ws/volumes",
			expect: []askedCheck{{verb: "watch", group: lh, resource: "volumes"}},
		},
		{
			name:   "websocket watches whatever the method",
			method: "DELETE", path: "/v1/ws/volumes",
			expect: []askedCheck{{verb: "watch", group: lh, resource: "volumes"}},
		},
		{
			name:   "websocket watches the resource of the route, not of the period segment",
			method: "POST", path: "/v1/ws/settings/volumes",
			expect: []askedCheck{{verb: "watch", group: lh, resource: "volumes"}},
		},
		{
			name:   "websocket of events is in the core group",
			method: "GET", path: "/v1/ws/1s/events",
			expect: []askedCheck{{verb: "watch", resource: "events"}},
		},
		{
			name:   "snapshot group POST without action creates",
			method: "POST", path: "/v1/snapshotgroups",
			expect: []askedCheck{{verb: "create", group: lh, resource: "snapshotgroups"}},
		},
		{
			name:   "snapshot group preview lists volumes",
			method: "POST", path: "/v1/snapshotgroups?action=preview",
			expect: []askedCheck{{verb: "list", group: lh, resource: "volumes"}},
		},
	}
	for _, tc := range testCases {
		for i := range tc.expect {
			tc.expect[i].namespace = authTestNamespace
		}

		t.Run(tc.name+", denied", func(t *testing.T) {
			env, authz := newPolicyTestEnv(t, AuthModeEnforced, allowNothing)

			rec := env.do(tc.method, tc.path, tokenDedicatedAudience, "{}")

			assert.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
			assert.Equal(t, tc.expect[:1], authz.questions())
		})
		t.Run(tc.name+", allowed", func(t *testing.T) {
			env, authz := newPolicyTestEnv(t, AuthModeEnforced, allowEverything)

			rec := env.do(tc.method, tc.path, tokenDedicatedAudience, "{}")

			assert.NotContains(t, []int{http.StatusUnauthorized, http.StatusForbidden}, rec.Code, rec.Body.String())
			assert.Equal(t, tc.expect, authz.questions())
		})
	}
}

func TestAuthSnapshotGroupActionUnknownToItsHandler(t *testing.T) {
	const path = "/v1/snapshotgroups?action=delete"

	t.Run("enforced", func(t *testing.T) {
		env, authz := newPolicyTestEnv(t, AuthModeEnforced, allowEverything)

		rec := env.do("POST", path, tokenDedicatedAudience, "{}")

		assert.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
		assert.Empty(t, authz.questions())
	})
	t.Run("disabled", func(t *testing.T) {
		env, _ := newPolicyTestEnv(t, AuthModeDisabled, allowNothing)

		rec := env.do("POST", path, "", "{}")

		assert.Equal(t, http.StatusBadRequest, rec.Code, "the handler answers as before")
	})
}

// The expectations here are written down independently of the declarations:
// a read-only caller is served every GET and stream and the actions that only
// read, and nothing else.
func TestAuthReadOnlyCallerReadsEverythingAndWritesNothing(t *testing.T) {
	readOnlyActions := []string{
		"POST /v1/volumes/{name}?action=snapshotList",
		"POST /v1/volumes/{name}?action=snapshotGet",
		"POST /v1/volumes/{name}?action=snapshotCRList",
		"POST /v1/volumes/{name}?action=snapshotCRGet",
		"POST /v1/volumes/{name}?action=recurringJobList",
		"POST /v1/backupvolumes/{backupVolumeName}?action=backupList",
		"POST /v1/backupvolumes/{backupVolumeName}?action=backupListByVolume",
		"POST /v1/backupvolumes/{backupVolumeName}?action=backupGet",
		"POST /v1/snapshotgroups?action=preview",
	}
	// Downloading a support bundle deletes it.
	writingGets := []string{
		"GET /v1/supportbundles/{name}/{bundleName}/download",
	}
	needNoPermission := []string{
		"GET /v1/apiversions",
		"GET /v1/apiversions/v1",
		"GET /v1/schemas",
		"GET /v1/schemas/{id}",
	}

	env, _ := newPolicyTestEnv(t, AuthModeEnforced, allowReading)
	router, _ := newRouter(env.server)
	routes := append(walkRoutes(t, router), registeredRoute{
		key: "POST /v1/snapshotgroups?action=preview", method: "POST", path: "/v1/snapshotgroups", action: "preview",
	})

	status := func(policy func(askedCheck) bool) func(req *http.Request) int {
		env, _ := newPolicyTestEnv(t, AuthModeEnforced, policy)
		return func(req *http.Request) int {
			rec := httptest.NewRecorder()
			env.router.ServeHTTP(rec, req)
			return rec.Code
		}
	}
	statusWithEveryPermission, statusWithoutPermission, statusReadOnly := status(allowEverything), status(allowNothing), status(allowReading)

	for _, route := range routes {
		open := slices.Contains(openRoutes, route.key)
		reads := (route.method == "" || route.method == "GET") && !slices.Contains(writingGets, route.key) ||
			slices.Contains(readOnlyActions, route.key)

		t.Run(route.key, func(t *testing.T) {
			withoutToken := statusWithEveryPermission(route.request(""))
			withoutPermission := statusWithoutPermission(route.request(tokenDedicatedAudience))
			readOnly := statusReadOnly(route.request(tokenDedicatedAudience))

			switch {
			case open:
				assert.Equal(t, http.StatusOK, withoutToken)
			case slices.Contains(needNoPermission, route.key):
				assert.Equal(t, http.StatusUnauthorized, withoutToken)
				assert.Equal(t, http.StatusOK, withoutPermission)
			case reads:
				assert.Equal(t, http.StatusUnauthorized, withoutToken)
				assert.Equal(t, http.StatusForbidden, withoutPermission)
				assert.NotEqual(t, http.StatusForbidden, readOnly, "a read-only caller must be served")
			default:
				assert.Equal(t, http.StatusUnauthorized, withoutToken)
				assert.Equal(t, http.StatusForbidden, withoutPermission)
				assert.Equal(t, http.StatusForbidden, readOnly, "a read-only caller must not write")
			}
		})
	}
}

func TestAuthErrorResponseIsAnAPIError(t *testing.T) {
	env := newAuthTestEnv(t, AuthModeEnforced)

	rec := env.do("GET", nodeItemPath, tokenDedicatedAudience, "")

	assert.Equal(t, "application/json", rec.Header().Get("Content-Type"))
	var body map[string]any
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	assert.Equal(t, map[string]any{
		"type":    "error",
		"status":  float64(http.StatusForbidden),
		"code":    "Forbidden",
		"message": `user "alice" is not allowed to get nodes.longhorn.io "node-1" in namespace "longhorn-system"`,
	}, body)
}

func TestAuthWebsocketUpgrade(t *testing.T) {
	dial := func(t *testing.T, env *authTestEnv, token string) (*websocket.Conn, *http.Response) {
		server := httptest.NewServer(env.router)
		t.Cleanup(server.Close)

		header := http.Header{}
		if token != "" {
			header.Set("Authorization", "Bearer "+token)
		}
		conn, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/v1/ws/nodes", header)
		if err != nil {
			require.NotNil(t, resp, err)
			return nil, resp
		}
		t.Cleanup(func() { _ = conn.Close() })
		return conn, resp
	}

	for _, mode := range []AuthMode{AuthModeDisabled, AuthModeAudit, AuthModeEnforced} {
		t.Run("stream opens in mode "+string(mode), func(t *testing.T) {
			env := newAuthTestEnv(t, mode, "watch")

			conn, resp := dial(t, env, tokenDedicatedAudience)

			require.NotNil(t, conn, "status %v", resp.StatusCode)
			var nodes struct {
				Data []struct {
					ID string `json:"id"`
				} `json:"data"`
			}
			require.NoError(t, conn.ReadJSON(&nodes))
			require.Len(t, nodes.Data, 1)
			assert.Equal(t, authTestNode, nodes.Data[0].ID)
		})
	}

	t.Run("refused without the watch permission", func(t *testing.T) {
		env := newAuthTestEnv(t, AuthModeEnforced, "get", "list")

		conn, resp := dial(t, env, tokenDedicatedAudience)

		assert.Nil(t, conn)
		assert.Equal(t, http.StatusForbidden, resp.StatusCode)
	})
	t.Run("refused without a token", func(t *testing.T) {
		env := newAuthTestEnv(t, AuthModeEnforced, "watch")

		conn, resp := dial(t, env, "")

		assert.Nil(t, conn)
		assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)
	})
}
