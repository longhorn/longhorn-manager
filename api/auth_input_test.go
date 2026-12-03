package api

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/runtime"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clienttesting "k8s.io/client-go/testing"

	"github.com/longhorn/longhorn-manager/types"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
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

const (
	inputTestVolume       = "vol-1"
	inputTestPV           = "pv-1"
	inputTestPVC          = "claim-1"
	inputTestTenant       = "tenant-a"
	inputTestBackupTarget = "target-1"
	inputTestBBI          = "bbi-1"

	lhGroup = "longhorn.io"
)

// inputTestCluster adds to the fake cluster what the endpoints with input
// checks act on.
type inputTestCluster struct {
	t   *testing.T
	env *authTestEnv
}

func (c inputTestCluster) volume(change func(*longhorn.Volume)) {
	c.t.Helper()
	volume := &longhorn.Volume{
		ObjectMeta: metav1.ObjectMeta{Name: inputTestVolume, Namespace: authTestNamespace},
		Spec:       longhorn.VolumeSpec{Size: 1 << 30, DataEngine: longhorn.DataEngineTypeV1},
		Status: longhorn.VolumeStatus{
			State:   longhorn.VolumeStateDetached,
			OwnerID: authTestNode,
			Conditions: []longhorn.Condition{
				{Type: longhorn.VolumeConditionTypeScheduled, Status: longhorn.ConditionStatusTrue},
			},
		},
	}
	if change != nil {
		change(volume)
	}
	_, err := c.env.lhClient.LonghornV1beta2().Volumes(authTestNamespace).Create(c.t.Context(), volume, metav1.CreateOptions{})
	require.NoError(c.t, err)
	require.NoError(c.t, c.env.informers.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer().Add(volume))
}

func (c inputTestCluster) pv() {
	c.t.Helper()
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: inputTestPV},
		Spec: corev1.PersistentVolumeSpec{
			StorageClassName: "longhorn-static",
			ClaimRef:         &corev1.ObjectReference{Namespace: "tenant-b", Name: "released-claim"},
		},
	}
	_, err := c.env.kubeClient.CoreV1().PersistentVolumes().Create(c.t.Context(), pv, metav1.CreateOptions{})
	require.NoError(c.t, err)
	require.NoError(c.t, c.env.informers.KubeInformerFactory.Core().V1().PersistentVolumes().Informer().GetIndexer().Add(pv))
}

func (c inputTestCluster) pvc() {
	c.t.Helper()
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: inputTestPVC, Namespace: inputTestTenant},
		Spec: corev1.PersistentVolumeClaimSpec{
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
			},
		},
	}
	_, err := c.env.kubeClient.CoreV1().PersistentVolumeClaims(inputTestTenant).Create(c.t.Context(), pvc, metav1.CreateOptions{})
	require.NoError(c.t, err)
	require.NoError(c.t, c.env.informers.KubeInformerFactory.Core().V1().PersistentVolumeClaims().Informer().GetIndexer().Add(pvc))
}

func (c inputTestCluster) secret(namespace, name string) {
	c.t.Helper()
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace}}
	_, err := c.env.kubeClient.CoreV1().Secrets(namespace).Create(c.t.Context(), secret, metav1.CreateOptions{})
	require.NoError(c.t, err)
}

func (c inputTestCluster) backupTarget() {
	c.t.Helper()
	backupTarget := &longhorn.BackupTarget{
		ObjectMeta: metav1.ObjectMeta{Name: inputTestBackupTarget, Namespace: authTestNamespace},
		Status:     longhorn.BackupTargetStatus{OwnerID: authTestNode},
	}
	_, err := c.env.lhClient.LonghornV1beta2().BackupTargets(authTestNamespace).Create(c.t.Context(), backupTarget, metav1.CreateOptions{})
	require.NoError(c.t, err)
	require.NoError(c.t, c.env.informers.LhInformerFactory.Longhorn().V1beta2().BackupTargets().Informer().GetIndexer().Add(backupTarget))
}

func (c inputTestCluster) backupBackingImage() {
	c.t.Helper()
	bbi := &longhorn.BackupBackingImage{
		ObjectMeta: metav1.ObjectMeta{
			Name:      inputTestBBI,
			Namespace: authTestNamespace,
			Labels:    types.GetBackingImageWithBackupTargetLabels(inputTestBackupTarget, "image-1"),
		},
		Spec: longhorn.BackupBackingImageSpec{BackingImage: "image-1", BackupTargetName: inputTestBackupTarget},
	}
	require.NoError(c.t, c.env.informers.LhInformerFactory.Longhorn().V1beta2().BackupBackingImages().Informer().GetIndexer().Add(bbi))
}

// cacheCreated makes an object of the resource visible to the datastore as
// soon as it is created, as the informers of a running manager do. Without
// it a create waits for the object to show up until it gives up.
func cacheCreated(env *authTestEnv, resource string, add func(obj any) error) {
	env.lhClient.PrependReactor("create", resource, func(action clienttesting.Action) (bool, runtime.Object, error) {
		obj := action.(clienttesting.CreateAction).GetObject().DeepCopyObject()
		accessor, err := meta.Accessor(obj)
		if err != nil {
			return true, nil, err
		}
		accessor.SetNamespace(action.GetNamespace())
		return false, nil, add(obj)
	})
}

// wrote reports whether the handler sent the write to the Kubernetes API
// after the fake cluster was set up.
func wrote(actions []clienttesting.Action, verb, resource string) bool {
	return slices.ContainsFunc(actions, func(action clienttesting.Action) bool {
		return action.Matches(verb, resource)
	})
}

// TestAuthEndpointsWithInputChecks covers every endpoint that needs a
// permission on a core object or a Secret which its body or the cluster state
// names: with the permissions of its URL alone the handler does not run, and
// with all of them it does.
func TestAuthEndpointsWithInputChecks(t *testing.T) {
	updateVolume := askedCheck{verb: "update", group: lhGroup, resource: "volumes", namespace: authTestNamespace, name: inputTestVolume}

	runInputCheckCases(t, []inputCheckCase{
		{
			name:        "PV create",
			setup:       func(c inputTestCluster) { c.volume(nil) },
			method:      "POST",
			path:        "/v1/volumes/vol-1?action=pvCreate",
			body:        `{"pvName":"pv-1","storageClassName":"longhorn-static","secretNamespace":"tenant-a","secretName":"key"}`,
			urlChecks:   []askedCheck{updateVolume},
			inputChecks: []askedCheck{{verb: "create", resource: "persistentvolumes"}},
			ran: func(env *authTestEnv) bool {
				return wrote(env.kubeClient.Actions(), "create", "persistentvolumes")
			},
			expectStatus: http.StatusOK,
		},
		{
			name:      "PV create for an encrypted volume",
			setup:     func(c inputTestCluster) { c.volume(func(v *longhorn.Volume) { v.Spec.Encrypted = true }) },
			method:    "POST",
			path:      "/v1/volumes/vol-1?action=pvCreate",
			body:      `{"pvName":"pv-1","storageClassName":"longhorn-static","secretNamespace":"tenant-a","secretName":"key"}`,
			urlChecks: []askedCheck{updateVolume},
			inputChecks: []askedCheck{
				{verb: "create", resource: "persistentvolumes"},
				{verb: "get", resource: "secrets", namespace: "tenant-a", name: "key"},
			},
			ran: func(env *authTestEnv) bool {
				return wrote(env.kubeClient.Actions(), "create", "persistentvolumes")
			},
			expectStatus: http.StatusOK,
		},
		{
			name:      "PV create for an encrypted volume with the default Secret",
			setup:     func(c inputTestCluster) { c.volume(func(v *longhorn.Volume) { v.Spec.Encrypted = true }) },
			method:    "POST",
			path:      "/v1/volumes/vol-1?action=pvCreate",
			body:      `{"pvName":"pv-1","storageClassName":"longhorn-static"}`,
			urlChecks: []askedCheck{updateVolume},
			inputChecks: []askedCheck{
				{verb: "create", resource: "persistentvolumes"},
				{verb: "get", resource: "secrets", namespace: "longhorn-system", name: "longhorn-crypto"},
			},
			ran: func(env *authTestEnv) bool {
				return wrote(env.kubeClient.Actions(), "create", "persistentvolumes")
			},
			expectStatus: http.StatusOK,
		},
		{
			name: "PVC create",
			setup: func(c inputTestCluster) {
				c.pv()
				c.volume(func(v *longhorn.Volume) {
					v.Status.KubernetesStatus = longhorn.KubernetesStatus{PVName: inputTestPV, PVStatus: string(corev1.VolumeReleased)}
				})
			},
			method:    "POST",
			path:      "/v1/volumes/vol-1?action=pvcCreate",
			body:      `{"namespace":"tenant-a","pvcName":"claim-1"}`,
			urlChecks: []askedCheck{updateVolume},
			inputChecks: []askedCheck{
				{verb: "create", resource: "persistentvolumeclaims", namespace: "tenant-a"},
				{verb: "update", resource: "persistentvolumes", name: inputTestPV},
			},
			ran: func(env *authTestEnv) bool {
				return wrote(env.kubeClient.Actions(), "update", "persistentvolumes") &&
					wrote(env.kubeClient.Actions(), "create", "persistentvolumeclaims")
			},
			expectStatus: http.StatusOK,
		},
		{
			name: "expand a volume with a bound PVC",
			setup: func(c inputTestCluster) {
				c.pvc()
				c.volume(func(v *longhorn.Volume) {
					v.Status.KubernetesStatus = longhorn.KubernetesStatus{Namespace: inputTestTenant, PVCName: inputTestPVC}
				})
			},
			method:    "POST",
			path:      "/v1/volumes/vol-1?action=expand",
			body:      `{"size":"2Gi"}`,
			urlChecks: []askedCheck{updateVolume},
			inputChecks: []askedCheck{
				{verb: "update", resource: "persistentvolumeclaims", namespace: "tenant-a", name: inputTestPVC},
			},
			ran: func(env *authTestEnv) bool {
				return wrote(env.kubeClient.Actions(), "update", "persistentvolumeclaims")
			},
			expectStatus: http.StatusOK,
		},
		{
			name: "expand a volume whose PVC is gone",
			setup: func(c inputTestCluster) {
				c.volume(func(v *longhorn.Volume) {
					v.Status.KubernetesStatus = longhorn.KubernetesStatus{Namespace: inputTestTenant, PVCName: inputTestPVC, LastPVCRefAt: "2026-11-30T00:00:00Z"}
				})
			},
			method:    "POST",
			path:      "/v1/volumes/vol-1?action=expand",
			body:      `{"size":"2Gi"}`,
			urlChecks: []askedCheck{updateVolume},
			ran: func(env *authTestEnv) bool {
				return wrote(env.lhClient.Actions(), "update", "volumes")
			},
			expectStatus: http.StatusOK,
		},
		{
			name: "backup target create",
			setup: func(c inputTestCluster) {
				cacheCreated(c.env, "backuptargets", c.env.informers.LhInformerFactory.Longhorn().V1beta2().BackupTargets().Informer().GetIndexer().Add)
			},
			method:    "POST",
			path:      "/v1/backuptargets",
			body:      `{"name":"target-2","backupTargetURL":"s3://bucket@region/","credentialSecret":"s3-credentials","pollInterval":"300"}`,
			urlChecks: []askedCheck{{verb: "create", group: lhGroup, resource: "backuptargets", namespace: authTestNamespace}},
			inputChecks: []askedCheck{
				{verb: "get", resource: "secrets", namespace: authTestNamespace, name: "s3-credentials"},
			},
			ran: func(env *authTestEnv) bool {
				return wrote(env.lhClient.Actions(), "create", "backuptargets")
			},
			expectStatus: http.StatusOK,
		},
		{
			name: "backup target create without a credential",
			setup: func(c inputTestCluster) {
				cacheCreated(c.env, "backuptargets", c.env.informers.LhInformerFactory.Longhorn().V1beta2().BackupTargets().Informer().GetIndexer().Add)
			},
			method:    "POST",
			path:      "/v1/backuptargets",
			body:      `{"name":"target-2","backupTargetURL":"nfs://server/path","pollInterval":"300"}`,
			urlChecks: []askedCheck{{verb: "create", group: lhGroup, resource: "backuptargets", namespace: authTestNamespace}},
			ran: func(env *authTestEnv) bool {
				return wrote(env.lhClient.Actions(), "create", "backuptargets")
			},
			expectStatus: http.StatusOK,
		},
		{
			name:      "backup target update",
			setup:     func(c inputTestCluster) { c.backupTarget() },
			method:    "POST",
			path:      "/v1/backuptargets/target-1?action=backupTargetUpdate",
			body:      `{"name":"target-1","backupTargetURL":"s3://bucket@region/","credentialSecret":"s3-credentials","pollInterval":"300"}`,
			urlChecks: []askedCheck{{verb: "update", group: lhGroup, resource: "backuptargets", namespace: authTestNamespace, name: inputTestBackupTarget}},
			inputChecks: []askedCheck{
				{verb: "get", resource: "secrets", namespace: authTestNamespace, name: "s3-credentials"},
			},
			ran: func(env *authTestEnv) bool {
				return wrote(env.lhClient.Actions(), "update", "backuptargets")
			},
			expectStatus: http.StatusOK,
		},
		{
			name: "backing image create with a Secret",
			setup: func(c inputTestCluster) {
				cacheCreated(c.env, "backingimages", c.env.informers.LhInformerFactory.Longhorn().V1beta2().BackingImages().Informer().GetIndexer().Add)
			},
			method:    "POST",
			path:      "/v1/backingimages",
			body:      `{"name":"image-1","sourceType":"download","parameters":{"url":"https://example.com/image.qcow2"},"secret":"key","secretNamespace":"tenant-a"}`,
			urlChecks: []askedCheck{{verb: "create", group: lhGroup, resource: "backingimages", namespace: authTestNamespace}},
			inputChecks: []askedCheck{
				{verb: "get", resource: "secrets", namespace: "tenant-a", name: "key"},
			},
			ran: func(env *authTestEnv) bool {
				return wrote(env.lhClient.Actions(), "create", "backingimages")
			},
			expectStatus: http.StatusOK,
		},
		{
			name: "backing image clone with a Secret in its parameters",
			setup: func(c inputTestCluster) {
				cacheCreated(c.env, "backingimages", c.env.informers.LhInformerFactory.Longhorn().V1beta2().BackingImages().Informer().GetIndexer().Add)
			},
			method:    "POST",
			path:      "/v1/backingimages",
			body:      `{"name":"image-2","sourceType":"clone","parameters":{"backing-image":"image-1","encryption":"decrypt","secret":"key","secret-namespace":"tenant-b"}}`,
			urlChecks: []askedCheck{{verb: "create", group: lhGroup, resource: "backingimages", namespace: authTestNamespace}},
			inputChecks: []askedCheck{
				{verb: "get", resource: "secrets", namespace: "tenant-b", name: "key"},
				{verb: "get", group: lhGroup, resource: "backingimages", namespace: authTestNamespace, name: "image-1"},
			},
			ran: func(env *authTestEnv) bool {
				return wrote(env.lhClient.Actions(), "create", "backingimages")
			},
			expectStatus: http.StatusOK,
		},
		{
			name: "backing image create without a Secret",
			setup: func(c inputTestCluster) {
				cacheCreated(c.env, "backingimages", c.env.informers.LhInformerFactory.Longhorn().V1beta2().BackingImages().Informer().GetIndexer().Add)
			},
			method:    "POST",
			path:      "/v1/backingimages",
			body:      `{"name":"image-1","sourceType":"download","parameters":{"url":"https://example.com/image.qcow2"}}`,
			urlChecks: []askedCheck{{verb: "create", group: lhGroup, resource: "backingimages", namespace: authTestNamespace}},
			ran: func(env *authTestEnv) bool {
				return wrote(env.lhClient.Actions(), "create", "backingimages")
			},
			expectStatus: http.StatusOK,
		},
		{
			name: "backup backing image restore with a Secret",
			setup: func(c inputTestCluster) {
				c.backupBackingImage()
				c.secret("tenant-a", "key")
				cacheCreated(c.env, "backingimages", c.env.informers.LhInformerFactory.Longhorn().V1beta2().BackingImages().Informer().GetIndexer().Add)
			},
			method: "POST",
			path:   "/v1/backupbackingimages/bbi-1?action=backupBackingImageRestore",
			body:   `{"secret":"key","secretNamespace":"tenant-a","dataEngine":"v1"}`,
			urlChecks: []askedCheck{
				{verb: "get", group: lhGroup, resource: "backupbackingimages", namespace: authTestNamespace, name: inputTestBBI},
				{verb: "create", group: lhGroup, resource: "backingimages", namespace: authTestNamespace},
			},
			inputChecks: []askedCheck{
				{verb: "get", resource: "secrets", namespace: "tenant-a", name: "key"},
			},
			ran: func(env *authTestEnv) bool {
				return wrote(env.lhClient.Actions(), "create", "backingimages")
			},
			expectStatus: http.StatusOK,
		},
		{
			name: "backup backing image restore without a Secret",
			setup: func(c inputTestCluster) {
				c.backupBackingImage()
				cacheCreated(c.env, "backingimages", c.env.informers.LhInformerFactory.Longhorn().V1beta2().BackingImages().Informer().GetIndexer().Add)
			},
			method: "POST",
			path:   "/v1/backupbackingimages/bbi-1?action=backupBackingImageRestore",
			body:   `{"dataEngine":"v1"}`,
			urlChecks: []askedCheck{
				{verb: "get", group: lhGroup, resource: "backupbackingimages", namespace: authTestNamespace, name: inputTestBBI},
				{verb: "create", group: lhGroup, resource: "backingimages", namespace: authTestNamespace},
			},
			ran: func(env *authTestEnv) bool {
				return wrote(env.lhClient.Actions(), "create", "backingimages")
			},
			expectStatus: http.StatusOK,
		},
	})
}

// inputCheckCase is an endpoint whose permissions depend on its request
// input, with a request that names the objects it acts on.
type inputCheckCase struct {
	name   string
	setup  func(c inputTestCluster)
	method string
	path   string
	body   string
	// urlChecks are the checks the route alone determines.
	urlChecks []askedCheck
	// inputChecks are the checks the request input adds.
	inputChecks []askedCheck
	// ran reports whether the handler has done its work. It is nil for a
	// handler that leaves no trace in the fake cluster: the status of the
	// answer then tells whether it ran.
	ran func(env *authTestEnv) bool
	// expectStatus is the answer to a caller that holds every permission.
	expectStatus int
}

func (tc inputCheckCase) assertRan(t *testing.T, env *authTestEnv, expect bool) {
	t.Helper()
	if tc.ran == nil {
		return
	}
	if expect {
		assert.True(t, tc.ran(env), "the handler must run")
	} else {
		assert.False(t, tc.ran(env), "the handler must not run")
	}
}

// buildInputCheckEnv returns a fake cluster with a caller that holds exactly
// the given permissions.
func buildInputCheckEnv(t *testing.T, mode AuthMode, setup func(inputTestCluster), granted []askedCheck) (*authTestEnv, *policyAuthorizer) {
	t.Helper()
	authz := &policyAuthorizer{allow: func(question askedCheck) bool { return slices.Contains(granted, question) }}
	env := &authTestEnv{
		authn: &fakeAuthenticator{},
		// The forwarders find their target on this node.
		locator: &fakeNodeLocator{addresses: map[string]string{authTestNode: "example.com"}},
	}
	env.build(t, func(logger logrus.FieldLogger) *Auth {
		return NewAuth(mode, authTestNamespace, env.authn, authz, logger)
	})
	setup(inputTestCluster{t: t, env: env})
	env.kubeClient.ClearActions()
	env.lhClient.ClearActions()
	return env, authz
}

// runInputCheckCases verifies for each endpoint that with the permissions of
// its URL alone the handler does not run, and with all of them it does.
func runInputCheckCases(t *testing.T, testCases []inputCheckCase) {
	build := buildInputCheckEnv

	for _, tc := range testCases {
		all := slices.Concat(tc.urlChecks, tc.inputChecks)

		t.Run(tc.name+", every permission", func(t *testing.T) {
			env, authz := build(t, AuthModeEnforced, tc.setup, all)

			rec := env.do(tc.method, tc.path, tokenDedicatedAudience, tc.body)

			assert.Equal(t, tc.expectStatus, rec.Code, rec.Body.String())
			assert.Equal(t, all, authz.questions())
			tc.assertRan(t, env, true)
		})
		// Each permission the input adds is needed on its own.
		for i, missing := range tc.inputChecks {
			t.Run(fmt.Sprintf("%v, without %v %v", tc.name, missing.verb, missing.resource), func(t *testing.T) {
				env, authz := build(t, AuthModeEnforced, tc.setup, slices.Delete(slices.Clone(all), len(tc.urlChecks)+i, len(tc.urlChecks)+i+1))

				rec := env.do(tc.method, tc.path, tokenDedicatedAudience, tc.body)

				assert.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
				assert.Contains(t, rec.Body.String(), `user \"alice\" is not allowed to `+missing.verb+" "+missing.resource)
				assert.Equal(t, all[:len(tc.urlChecks)+i+1], authz.questions())
				tc.assertRan(t, env, false)
			})
		}
		if len(tc.inputChecks) > 0 {
			t.Run(tc.name+", only the permissions of the URL", func(t *testing.T) {
				env, _ := build(t, AuthModeEnforced, tc.setup, tc.urlChecks)

				rec := env.do(tc.method, tc.path, tokenDedicatedAudience, tc.body)

				assert.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
				tc.assertRan(t, env, false)
			})
		}
		t.Run(tc.name+", disabled mode", func(t *testing.T) {
			env, authz := build(t, AuthModeDisabled, tc.setup, nil)

			rec := env.do(tc.method, tc.path, "", tc.body)

			assert.Equal(t, tc.expectStatus, rec.Code, rec.Body.String())
			assert.Empty(t, authz.questions())
			tc.assertRan(t, env, true)
		})
	}
}

// Right after its PV is created, the status of a volume does not name the PV
// yet, and the handler waits for it. The PV to check is not known then, so
// the permission on a single PV is not enough.
func TestAuthPVCCreateBeforeVolumeStatusNamesPV(t *testing.T) {
	granted := []askedCheck{
		{verb: "update", group: lhGroup, resource: "volumes", namespace: authTestNamespace, name: inputTestVolume},
		{verb: "create", resource: "persistentvolumeclaims", namespace: "tenant-a"},
		{verb: "update", resource: "persistentvolumes", name: inputTestPV},
	}
	env, authz := newPolicyTestEnv(t, AuthModeEnforced, func(question askedCheck) bool { return slices.Contains(granted, question) })
	inputTestCluster{t: t, env: env}.volume(nil)
	env.kubeClient.ClearActions()

	rec := env.do("POST", "/v1/volumes/vol-1?action=pvcCreate", tokenDedicatedAudience, `{"namespace":"tenant-a","pvcName":"claim-1"}`)

	assert.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
	assert.Contains(t, rec.Body.String(), `user \"alice\" is not allowed to update persistentvolumes"`)
	assert.Equal(t, askedCheck{verb: "update", resource: "persistentvolumes"}, authz.questions()[2])
	assert.Empty(t, env.kubeClient.Actions(), "the handler must not run")
}

// The handler of an endpoint acts on the input it was given, which is the
// input that was authorized.
func TestAuthEndpointActsOnDecodedInput(t *testing.T) {
	env, _ := newPolicyTestEnv(t, AuthModeEnforced, allowEverything)
	cluster := inputTestCluster{t: t, env: env}
	cluster.pv()
	cluster.volume(func(v *longhorn.Volume) {
		v.Status.KubernetesStatus = longhorn.KubernetesStatus{PVName: inputTestPV, PVStatus: string(corev1.VolumeAvailable)}
	})

	rec := env.do("POST", "/v1/volumes/vol-1?action=pvcCreate", tokenDedicatedAudience, `{"namespace":"tenant-a","pvcName":"claim-1"}`)

	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	pvc, err := env.kubeClient.CoreV1().PersistentVolumeClaims("tenant-a").Get(t.Context(), "claim-1", metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, inputTestPV, pvc.Spec.VolumeName)
}

func TestAuthEndpointWithInputChecksRefusesMalformedBody(t *testing.T) {
	for _, mode := range []AuthMode{AuthModeDisabled, AuthModeEnforced} {
		t.Run(string(mode), func(t *testing.T) {
			env, _ := newPolicyTestEnv(t, mode, allowEverything)
			inputTestCluster{t: t, env: env}.volume(nil)
			env.kubeClient.ClearActions()

			rec := env.do("POST", "/v1/volumes/vol-1?action=pvCreate", tokenDedicatedAudience, `{"pvName":`)

			assert.Equal(t, http.StatusInternalServerError, rec.Code, rec.Body.String())
			assert.False(t, wrote(env.kubeClient.Actions(), "create", "persistentvolumes"), "the handler must not run")
		})
	}
}

// A callback that reads cluster state reports a missing object the way the
// handler does.
func TestAuthEndpointWithInputChecksOnMissingVolume(t *testing.T) {
	env, _ := newPolicyTestEnv(t, AuthModeEnforced, allowEverything)

	rec := env.do("POST", "/v1/volumes/missing?action=pvcCreate", tokenDedicatedAudience, `{"namespace":"tenant-a"}`)

	assert.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
}

func TestAuthBackupTargetUpdateIsForwardedWithOriginalBody(t *testing.T) {
	const body = "{ \"name\":\"target-1\",\n \"backupTargetURL\":\"s3://bucket@region/\", \"credentialSecret\":\"s3-credentials\", \"pollInterval\":\"300\" }"

	seed := func(t *testing.T, env *authTestEnv) {
		backupTarget := &longhorn.BackupTarget{
			ObjectMeta: metav1.ObjectMeta{Name: inputTestBackupTarget, Namespace: authTestNamespace},
			Status:     longhorn.BackupTargetStatus{OwnerID: forwardTestPeerNode},
		}
		require.NoError(t, env.informers.LhInformerFactory.Longhorn().V1beta2().BackupTargets().Informer().GetIndexer().Add(backupTarget))
	}

	t.Run("allowed", func(t *testing.T) {
		peer := newRecordingUpstream(t)
		env, _, authz := newForwardTestEnv(t, AuthModeEnforced, map[string]string{forwardTestPeerNode: peer.address()}, "update backuptargets", "get secrets")
		seed(t, env)

		rec := env.do("POST", "/v1/backuptargets/target-1?action=backupTargetUpdate", tokenDedicatedAudience, body)

		assert.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
		assert.Equal(t, []string{"update backuptargets target-1", "get secrets s3-credentials"}, authz.questions())
		received := peer.received()
		require.Len(t, received, 1)
		assert.Equal(t, body, received[0].body)
		assert.Equal(t, forwardedCredential(AuthModeEnforced, tokenDedicatedAudience), received[0].header.Get("Authorization"))
	})
	t.Run("without the permission on the Secret", func(t *testing.T) {
		peer := newRecordingUpstream(t)
		env, locator, _ := newForwardTestEnv(t, AuthModeEnforced, map[string]string{forwardTestPeerNode: peer.address()}, "update backuptargets")
		seed(t, env)

		rec := env.do("POST", "/v1/backuptargets/target-1?action=backupTargetUpdate", tokenDedicatedAudience, body)

		assert.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
		assert.Zero(t, locator.lookupCount(), "the forward target must not be looked up")
		assert.Empty(t, peer.received(), "nothing must be forwarded")
	})
}

// The registry is what the permission document is generated from: it lists
// the checks an input may add with where their objects come from.
func TestAuthRegistryListsInputChecks(t *testing.T) {
	env := newAuthTestEnv(t, AuthModeEnforced)
	_, registry := newRouter(env.server)

	describe := func(key string) []string {
		declaration := registry.declarations[key]
		require.NotNil(t, declaration, key)
		var described []string
		for _, c := range declaration.fromInput {
			s := c.verb + " " + c.resource
			if c.clusterScoped {
				s += " (cluster)"
			}
			described = append(described, fmt.Sprintf("%v | namespace: %v | name: %v | when: %v", s, c.namespaceFrom, c.nameFrom, c.condition))
		}
		return described
	}

	assert.Equal(t, []string{
		"create persistentvolumes (cluster) | namespace:  | name:  | when: ",
		"get secrets | namespace: body: secretNamespace, or longhorn-system | name: body: secretName, or longhorn-crypto | when: the volume is encrypted",
	}, describe("POST /v1/volumes/{name}?action=pvCreate"))
	assert.Equal(t, []string{
		"create persistentvolumeclaims | namespace: body: namespace | name:  | when: ",
		"update persistentvolumes (cluster) | namespace:  | name: volume status: name of the PV, or every PV while the status names none | when: ",
	}, describe("POST /v1/volumes/{name}?action=pvcCreate"))
	assert.Equal(t, []string{
		"update persistentvolumeclaims | namespace: volume status: namespace of the PVC | name: volume status: name of the PVC | when: a PVC is bound to the volume",
	}, describe("POST /v1/volumes/{name}?action=expand"))
	for _, key := range []string{"POST /v1/backuptargets", "POST /v1/backuptargets/{backupTargetName}?action=backupTargetUpdate"} {
		assert.Equal(t, []string{
			"get secrets | namespace:  | name: body: credentialSecret | when: the body names a credential Secret",
		}, describe(key))
	}
	assert.Equal(t, []string{
		"get secrets | namespace: body: secretNamespace | name: body: secret | when: the body names a Secret or a Secret namespace",
		"get secrets | namespace: body: parameters[secret-namespace] | name: body: parameters[secret] | when: the parameters name a Secret or a Secret namespace",
		"update volumes | namespace:  | name: body: parameters[volume-name] | when: the source type is export-from-volume",
		"get backingimages | namespace:  | name: body: parameters[backing-image] | when: the source type is clone",
		"list backupbackingimages | namespace:  | name:  | when: the source type is restore",
	}, describe("POST /v1/backingimages"))
	assert.Equal(t, []string{
		"get secrets | namespace: body: secretNamespace | name: body: secret | when: the body names a Secret or a Secret namespace",
	}, describe("POST /v1/backupbackingimages/{name}?action=backupBackingImageRestore"))

	var withInputChecks []string
	for key, declaration := range registry.declarations {
		if len(declaration.fromInput) > 0 {
			withInputChecks = append(withInputChecks, key)
		}
	}
	assert.Len(t, withInputChecks, 18, "only the endpoints with input checks take the decoded input")
}
