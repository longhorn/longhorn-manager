package api

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// allowPermissions is the policy of a caller that holds the given
// "<verb> <resource>" permissions on every object.
func allowPermissions(permissions ...string) func(askedCheck) bool {
	return func(question askedCheck) bool {
		return slices.Contains(permissions, question.verb+" "+question.resource)
	}
}

// inputTestInput is the input type of the route that mountInputTestRoute
// registers.
type inputTestInput struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
}

// inputTestRoute records what the callback and the handler of a route with
// input checks were given.
type inputTestRoute struct {
	router *mux.Router

	// resolve replaces the callback, which by default asks for the Secret
	// the input names.
	resolve func(req *http.Request, input *inputTestInput) (checks, error)

	resolved []inputTestInput
	handled  []inputTestInput
}

const inputTestPath = "/v1/volumes/vol-1?action=inputTest"

// mountInputTestRoute registers an action on the real router that requires
// "update volumes" by its URL and "get secrets" on the Secret its input
// names.
func mountInputTestRoute(env *authTestEnv, forward func(HandleFuncWithError) HandleFuncWithError) *inputTestRoute {
	router, registry := newRouter(env.server)
	route := &inputTestRoute{router: router}
	getSecret := get("secrets").InCoreGroup()
	route.resolve = func(_ *http.Request, input *inputTestInput) (checks, error) {
		return checks{getSecret.InNamespace(input.Namespace).Named(input.Name)}, nil
	}

	in := withInput(
		checks{getSecret.NamespaceFrom("body: namespace").NameFrom("body: name")},
		func(req *http.Request, input *inputTestInput) (checks, error) {
			route.resolved = append(route.resolved, *input)
			return route.resolve(req, input)
		},
		func(rw http.ResponseWriter, _ *http.Request, input *inputTestInput) error {
			route.handled = append(route.handled, *input)
			rw.WriteHeader(http.StatusNoContent)
			return nil
		})
	if forward != nil {
		in = in.forwardedBy(forward)
	}
	rt := &routeRegistrar{router: router, schemas: NewSchema(), auth: env.server.auth, registry: registry}
	rt.actionInput("/v1/volumes/{name}", "inputTest", checks{update("volumes").NameFromURL("name")}, in)
	return route
}

func (r *inputTestRoute) do(token, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest("POST", inputTestPath, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	r.router.ServeHTTP(rec, req)
	return rec
}

const inputTestBody = `{"namespace":"tenant-a","name":"credentials"}`

var (
	inputTestDecoded = []inputTestInput{{Namespace: "tenant-a", Name: "credentials"}}

	inputTestURLCheck   = askedCheck{verb: "update", group: "longhorn.io", resource: "volumes", namespace: authTestNamespace, name: "vol-1"}
	inputTestInputCheck = askedCheck{verb: "get", resource: "secrets", namespace: "tenant-a", name: "credentials"}
)

func TestAuthInputHandlerReceivesDecodedInput(t *testing.T) {
	testCases := []struct {
		mode            AuthMode
		expectQuestions []askedCheck
		expectResolved  []inputTestInput
	}{
		{mode: AuthModeEnforced, expectQuestions: []askedCheck{inputTestURLCheck, inputTestInputCheck}, expectResolved: inputTestDecoded},
		{mode: AuthModeAudit, expectQuestions: []askedCheck{inputTestURLCheck, inputTestInputCheck}, expectResolved: inputTestDecoded},
		// The body is decoded for the handler all the same.
		{mode: AuthModeDisabled},
	}
	for _, tc := range testCases {
		t.Run(string(tc.mode), func(t *testing.T) {
			env, authz := newPolicyTestEnv(t, tc.mode, allowEverything)
			route := mountInputTestRoute(env, nil)

			rec := route.do(tokenDedicatedAudience, inputTestBody)

			assert.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
			assert.Equal(t, inputTestDecoded, route.handled)
			assert.Equal(t, tc.expectResolved, route.resolved)
			assert.Equal(t, tc.expectQuestions, authz.questions())
		})
	}
}

func TestAuthInputMalformedBodyIsRefusedBeforeHandler(t *testing.T) {
	for _, body := range []string{"", "{", `{"namespace":7}`, "not JSON"} {
		for _, mode := range []AuthMode{AuthModeDisabled, AuthModeAudit, AuthModeEnforced} {
			t.Run(fmt.Sprintf("%q %v", body, mode), func(t *testing.T) {
				env, _ := newPolicyTestEnv(t, mode, allowEverything)
				route := mountInputTestRoute(env, nil)

				rec := route.do(tokenDedicatedAudience, body)

				assert.Equal(t, http.StatusInternalServerError, rec.Code, rec.Body.String())
				assert.Contains(t, rec.Body.String(), "failed to decode the request body")
				assert.Empty(t, route.resolved, "the callback must not get an input that was not decoded")
				assert.Empty(t, route.handled, "the handler must not run")
			})
		}
	}
}

func TestAuthInputChecksDecideWhetherHandlerRuns(t *testing.T) {
	testCases := []struct {
		name            string
		mode            AuthMode
		permissions     []string
		expectStatus    int
		expectMessage   string
		expectQuestions []askedCheck
		expectResolved  bool
		expectHandled   bool
		expectDecisions []string
	}{
		{
			name: "both permissions", mode: AuthModeEnforced,
			permissions:     []string{"update volumes", "get secrets"},
			expectStatus:    http.StatusNoContent,
			expectQuestions: []askedCheck{inputTestURLCheck, inputTestInputCheck},
			expectResolved:  true, expectHandled: true,
			expectDecisions: []string{
				`update volumes.longhorn.io "vol-1" in namespace "longhorn-system" -> allow`,
				`get secrets "credentials" in namespace "tenant-a" -> allow`,
			},
		},
		{
			name: "only the permission of the URL", mode: AuthModeEnforced,
			permissions:     []string{"update volumes"},
			expectStatus:    http.StatusForbidden,
			expectMessage:   `user \"alice\" is not allowed to get secrets \"credentials\" in namespace \"tenant-a\"`,
			expectQuestions: []askedCheck{inputTestURLCheck, inputTestInputCheck},
			expectResolved:  true,
			expectDecisions: []string{
				`update volumes.longhorn.io "vol-1" in namespace "longhorn-system" -> allow`,
				`get secrets "credentials" in namespace "tenant-a" -> deny`,
			},
		},
		{
			// A caller without the permission of the URL learns nothing from
			// the callback, which may read cluster state.
			name: "only the permission of the input", mode: AuthModeEnforced,
			permissions:     []string{"get secrets"},
			expectStatus:    http.StatusForbidden,
			expectMessage:   `user \"alice\" is not allowed to update volumes.longhorn.io \"vol-1\"`,
			expectQuestions: []askedCheck{inputTestURLCheck},
			expectDecisions: []string{`update volumes.longhorn.io "vol-1" in namespace "longhorn-system" -> deny`},
		},
		{
			name: "audit mode logs the denial and runs the handler", mode: AuthModeAudit,
			permissions:     []string{"update volumes"},
			expectStatus:    http.StatusNoContent,
			expectQuestions: []askedCheck{inputTestURLCheck, inputTestInputCheck},
			expectResolved:  true, expectHandled: true,
			expectDecisions: []string{
				`update volumes.longhorn.io "vol-1" in namespace "longhorn-system" -> allow`,
				`get secrets "credentials" in namespace "tenant-a" -> deny`,
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			env, authz := newPolicyTestEnv(t, tc.mode, allowPermissions(tc.permissions...))
			route := mountInputTestRoute(env, nil)

			rec := route.do(tokenDedicatedAudience, inputTestBody)

			assert.Equal(t, tc.expectStatus, rec.Code, rec.Body.String())
			assert.Contains(t, rec.Body.String(), tc.expectMessage)
			assert.Equal(t, tc.expectQuestions, authz.questions())
			assert.Equal(t, tc.expectResolved, len(route.resolved) == 1)
			assert.Equal(t, tc.expectHandled, len(route.handled) == 1)
			assert.Equal(t, tc.expectDecisions, env.decisionLogs())
		})
	}
}

func TestAuthInputWithoutTokenIsRejectedBeforeBodyIsRead(t *testing.T) {
	env, authz := newPolicyTestEnv(t, AuthModeEnforced, allowEverything)
	route := mountInputTestRoute(env, nil)

	rec := route.do("", "not JSON")

	assert.Equal(t, http.StatusUnauthorized, rec.Code, rec.Body.String())
	assert.Empty(t, authz.questions())
	assert.Empty(t, route.resolved)
	assert.Empty(t, route.handled)
}

// In audit mode a request without an identity is served, and there is nobody
// to ask the permissions for.
func TestAuthInputInAuditModeWithoutIdentity(t *testing.T) {
	env, authz := newPolicyTestEnv(t, AuthModeAudit, allowNothing)
	route := mountInputTestRoute(env, nil)

	rec := route.do("", inputTestBody)

	assert.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
	assert.Empty(t, authz.questions())
	assert.Empty(t, route.resolved)
	assert.Equal(t, inputTestDecoded, route.handled)
}

func TestAuthInputCallbackMayReturnNoCheck(t *testing.T) {
	env, authz := newPolicyTestEnv(t, AuthModeEnforced, allowPermissions("update volumes"))
	route := mountInputTestRoute(env, nil)
	route.resolve = func(*http.Request, *inputTestInput) (checks, error) { return nil, nil }

	rec := route.do(tokenDedicatedAudience, inputTestBody)

	assert.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
	assert.Equal(t, []askedCheck{inputTestURLCheck}, authz.questions())
	assert.Equal(t, inputTestDecoded, route.handled)
}

func TestAuthInputCheckScopes(t *testing.T) {
	pv := update("persistentvolumes").InCoreGroup().ClusterScoped()
	testCases := []struct {
		name          string
		returned      check
		expect        askedCheck
		expectMessage string
	}{
		{
			name:          "the Longhorn namespace unless the callback names another",
			returned:      get("secrets").InCoreGroup().Named("credentials"),
			expect:        askedCheck{verb: "get", resource: "secrets", namespace: authTestNamespace, name: "credentials"},
			expectMessage: `get secrets \"credentials\" in namespace \"longhorn-system\"`,
		},
		{
			name:          "an empty namespace from the input is not the Longhorn namespace",
			returned:      get("secrets").InCoreGroup().InNamespace("").Named("credentials"),
			expect:        askedCheck{verb: "get", resource: "secrets", name: "credentials"},
			expectMessage: `get secrets \"credentials\" in every namespace`,
		},
		{
			name:          "an object without a name",
			returned:      get("secrets").InCoreGroup().InNamespace("tenant-a"),
			expect:        askedCheck{verb: "get", resource: "secrets", namespace: "tenant-a"},
			expectMessage: `get secrets in namespace \"tenant-a\"`,
		},
		{
			name:          "a cluster-scoped object",
			returned:      pv.Named("pv-1"),
			expect:        askedCheck{verb: "update", resource: "persistentvolumes", name: "pv-1"},
			expectMessage: `is not allowed to update persistentvolumes \"pv-1\""`,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			env, authz := newPolicyTestEnv(t, AuthModeEnforced, allowPermissions("update volumes"))
			router, registry := newRouter(env.server)
			rt := &routeRegistrar{router: router, schemas: NewSchema(), auth: env.server.auth, registry: registry}
			rt.actionInput("/v1/volumes/{name}", "inputTest", checks{update("volumes").NameFromURL("name")}, withInput(
				checks{get("secrets").InCoreGroup(), pv},
				func(*http.Request, *inputTestInput) (checks, error) { return checks{tc.returned}, nil },
				func(http.ResponseWriter, *http.Request, *inputTestInput) error { return nil }))

			req := httptest.NewRequest("POST", inputTestPath, strings.NewReader(inputTestBody))
			req.Header.Set("Authorization", "Bearer "+tokenDedicatedAudience)
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)

			assert.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
			assert.Contains(t, rec.Body.String(), tc.expectMessage)
			assert.Equal(t, []askedCheck{inputTestURLCheck, tc.expect}, authz.questions())
		})
	}
}

func TestAuthInputCheckThatIsNotDeclaredIsAnInternalError(t *testing.T) {
	undeclared := []struct {
		name     string
		returned checks
	}{
		{name: "another resource", returned: checks{get("configmaps").InCoreGroup().Named("credentials")}},
		{name: "another verb", returned: checks{update("secrets").InCoreGroup().Named("credentials")}},
		{name: "another group", returned: checks{get("secrets").Named("credentials")}},
		{name: "after a declared one", returned: checks{get("secrets").InCoreGroup().Named("credentials"), del("secrets").InCoreGroup()}},
	}
	for _, tc := range undeclared {
		t.Run(tc.name+", enforced", func(t *testing.T) {
			env, authz := newPolicyTestEnv(t, AuthModeEnforced, allowEverything)
			route := mountInputTestRoute(env, nil)
			route.resolve = func(*http.Request, *inputTestInput) (checks, error) { return tc.returned, nil }

			rec := route.do(tokenDedicatedAudience, inputTestBody)

			assert.Equal(t, http.StatusInternalServerError, rec.Code, rec.Body.String())
			assert.Contains(t, rec.Body.String(), "which it does not declare")
			assert.Equal(t, []askedCheck{inputTestURLCheck}, authz.questions(), "no check of the callback is trusted")
			assert.Empty(t, route.handled, "the handler must not run")
			assert.Contains(t, env.decisionLogs(), "input -> error")
		})
		t.Run(tc.name+", audit", func(t *testing.T) {
			env, _ := newPolicyTestEnv(t, AuthModeAudit, allowEverything)
			route := mountInputTestRoute(env, nil)
			route.resolve = func(*http.Request, *inputTestInput) (checks, error) { return tc.returned, nil }

			rec := route.do(tokenDedicatedAudience, inputTestBody)

			assert.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
			assert.Equal(t, inputTestDecoded, route.handled)
			assert.Contains(t, env.decisionLogs(), "input -> error")
		})
	}
}

func TestAuthInputCallbackErrorFailsClosed(t *testing.T) {
	failing := func(*http.Request, *inputTestInput) (checks, error) {
		return nil, fmt.Errorf("cannot read the cluster state")
	}

	t.Run("enforced", func(t *testing.T) {
		env, _ := newPolicyTestEnv(t, AuthModeEnforced, allowEverything)
		route := mountInputTestRoute(env, nil)
		route.resolve = failing

		rec := route.do(tokenDedicatedAudience, inputTestBody)

		assert.Equal(t, http.StatusInternalServerError, rec.Code, rec.Body.String())
		assert.Contains(t, rec.Body.String(), "cannot read the cluster state")
		assert.Empty(t, route.handled, "the handler must not run")
		assert.Contains(t, env.decisionLogs(), "input -> error")
	})
	t.Run("audit", func(t *testing.T) {
		env, _ := newPolicyTestEnv(t, AuthModeAudit, allowEverything)
		route := mountInputTestRoute(env, nil)
		route.resolve = failing

		rec := route.do(tokenDedicatedAudience, inputTestBody)

		assert.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
		assert.Equal(t, inputTestDecoded, route.handled)
		assert.Contains(t, env.decisionLogs(), "input -> error")
	})
}

// A body the way a client may send it: the manager it is forwarded to must
// get these bytes, not a copy that was decoded and encoded again.
const inputTestRawBody = "{\n  \"name\" : \"credentials\",\"namespace\":\"tenant-a\",\n  \"unknown\": [1, 2.50]\n}\n"

func TestAuthInputForwardedRequestCarriesOriginalBody(t *testing.T) {
	for _, mode := range []AuthMode{AuthModeDisabled, AuthModeAudit, AuthModeEnforced} {
		t.Run(string(mode), func(t *testing.T) {
			peer := newRecordingUpstream(t)
			env, _, authz := newForwardTestEnv(t, mode, map[string]string{forwardTestPeerNode: peer.address()}, "update volumes", "get secrets")
			route := mountInputTestRoute(env, func(h HandleFuncWithError) HandleFuncWithError {
				toPeer := func(*http.Request) (string, error) { return forwardTestPeerNode, nil }
				return env.server.fwd.Handler(env.server.fwd.HandleProxyRequestByNodeID, env.server.fwd.GetHTTPAddressByNodeID(toPeer), h)
			})

			rec := route.do(tokenDedicatedAudience, inputTestRawBody)

			assert.Equal(t, http.StatusNoContent, rec.Code, "the answer of the peer manager is passed on")
			received := peer.received()
			require.Len(t, received, 1)
			assert.Equal(t, inputTestRawBody, received[0].body)
			assert.Equal(t, forwardedCredential(mode, tokenDedicatedAudience), received[0].header.Get("Authorization"))
			assert.Empty(t, route.handled, "the manager that forwards does not run the handler")
			if mode != AuthModeDisabled {
				assert.Equal(t, []string{"update volumes vol-1", "get secrets credentials"}, authz.questions(),
					"the checks of the input pass before the request is forwarded")
			}
		})
	}
}

func TestAuthInputChecksCompleteBeforeForwardTargetIsResolved(t *testing.T) {
	peer := newRecordingUpstream(t)
	env, locator, authz := newForwardTestEnv(t, AuthModeEnforced, map[string]string{forwardTestPeerNode: peer.address()}, "update volumes")
	route := mountInputTestRoute(env, func(h HandleFuncWithError) HandleFuncWithError {
		toPeer := func(*http.Request) (string, error) { return forwardTestPeerNode, nil }
		return env.server.fwd.Handler(env.server.fwd.HandleProxyRequestByNodeID, env.server.fwd.GetHTTPAddressByNodeID(toPeer), h)
	})

	rec := route.do(tokenDedicatedAudience, inputTestBody)

	assert.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
	assert.Equal(t, []string{"update volumes vol-1", "get secrets credentials"}, authz.questions())
	assert.Zero(t, locator.lookupCount(), "the forward target must not be looked up")
	assert.Empty(t, peer.received(), "nothing must be forwarded")
}

// A forwarder that finds its target on this node hands the request to the
// handler, which gets the decoded input like any other.
func TestAuthInputForwarderRunsHandlerOnOwnNode(t *testing.T) {
	env, _, _ := newForwardTestEnv(t, AuthModeEnforced, map[string]string{authTestNode: "example.com"}, "update volumes", "get secrets")
	route := mountInputTestRoute(env, func(h HandleFuncWithError) HandleFuncWithError {
		toSelf := func(*http.Request) (string, error) { return authTestNode, nil }
		return env.server.fwd.Handler(env.server.fwd.HandleProxyRequestByNodeID, env.server.fwd.GetHTTPAddressByNodeID(toSelf), h)
	})

	rec := route.do(tokenDedicatedAudience, inputTestBody)

	assert.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
	assert.Equal(t, inputTestDecoded, route.handled)
}
