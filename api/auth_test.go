package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"k8s.io/apiserver/pkg/authentication/authenticator"
	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/apiserver/pkg/authorization/authorizer"
	"k8s.io/client-go/kubernetes/fake"

	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/longhorn/longhorn-manager/controller"
	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/manager"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
)

const (
	authTestNamespace = "longhorn-system"
	authTestNode      = "node-1"

	// Tokens understood by fakeAuthenticator.
	tokenDedicatedAudience = "dedicated-audience-token"
	tokenDefaultAudience   = "default-audience-token"
	tokenForeignAudience   = "foreign-audience-token"
	tokenAPIServerDown     = "api-server-down-token"
	// tokenManager is the projected token of longhorn-manager, for the
	// dedicated audience.
	tokenManager = "manager-token"
)

// authTestManagerServiceAccount is the ServiceAccount longhorn-manager runs as
// in the tests, and authTestManagerUser the user its token authenticates as.
const (
	authTestManagerServiceAccount = "longhorn-service-account"
	authTestManagerUser           = "system:serviceaccount:" + authTestNamespace + ":" + authTestManagerServiceAccount
)

// fakeAuthenticator stands in for the Kubernetes API server's TokenReview. Like
// the real one, it only accepts a token for the audiences the request asks
// for, and removes the Authorization header once the token is accepted.
type fakeAuthenticator struct {
	// managerNodes, when set, are the nodes in the token of longhorn-manager,
	// as a projected token bound to a pod carries them.
	managerNodes []string
	// users are more tokens for the dedicated audience, and their users.
	users map[string]*user.DefaultInfo

	mu    sync.Mutex
	calls int
	// tokens are the tokens reviewed, in order.
	tokens []string
}

func (f *fakeAuthenticator) AuthenticateRequest(req *http.Request) (*authenticator.Response, bool, error) {
	token, ok := strings.CutPrefix(req.Header.Get("Authorization"), "Bearer ")
	f.mu.Lock()
	f.calls++
	if ok {
		f.tokens = append(f.tokens, token)
	}
	f.mu.Unlock()
	if !ok || token == "" {
		return nil, false, nil
	}
	requested, limited := authenticator.AudiencesFrom(req.Context())

	accepted := false
	caller := &user.DefaultInfo{Name: "alice", Groups: []string{"system:authenticated"}}
	switch token {
	case tokenManager:
		accepted = limited && slices.Contains(requested, types.LonghornAPIAudience)
		caller = &user.DefaultInfo{Name: authTestManagerUser, Groups: []string{"system:serviceaccounts", "system:authenticated"}}
		if len(f.managerNodes) > 0 {
			caller.Extra = map[string][]string{tokenExtraNodeName: f.managerNodes}
		}
	case tokenDedicatedAudience:
		accepted = limited && slices.Contains(requested, types.LonghornAPIAudience)
	case tokenDefaultAudience:
		accepted = !limited
	case tokenAPIServerDown:
		return nil, false, &kubeUnavailableError{}
	default:
		if other, ok := f.users[token]; ok {
			accepted = limited && slices.Contains(requested, types.LonghornAPIAudience)
			caller = other
		}
	}
	if !accepted {
		return nil, false, errors.New("invalid bearer token")
	}
	req.Header.Del("Authorization")
	return &authenticator.Response{User: caller}, true, nil
}

func (f *fakeAuthenticator) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *fakeAuthenticator) reviewedTokens() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.tokens)
}

// kubeUnavailableError mimics what client-go returns when the API server
// cannot be reached.
type kubeUnavailableError struct{}

func (*kubeUnavailableError) Error() string {
	return "dial tcp 10.0.0.1:443: connect: connection refused"
}
func (*kubeUnavailableError) Timeout() bool   { return false }
func (*kubeUnavailableError) Temporary() bool { return true }

// fakeAuthorizer allows the verbs it is given on Longhorn nodes in the
// Longhorn namespace and records every question it is asked.
type fakeAuthorizer struct {
	allowedVerbs []string
	err          error
	// hang makes every question wait until the caller gives up.
	hang bool

	mu    sync.Mutex
	asked []authorizer.AttributesRecord
}

func (f *fakeAuthorizer) Authorize(ctx context.Context, attrs authorizer.Attributes) (authorizer.Decision, string, error) {
	f.mu.Lock()
	f.asked = append(f.asked, authorizer.AttributesRecord{
		User:            attrs.GetUser(),
		Verb:            attrs.GetVerb(),
		Namespace:       attrs.GetNamespace(),
		APIGroup:        attrs.GetAPIGroup(),
		Resource:        attrs.GetResource(),
		Name:            attrs.GetName(),
		ResourceRequest: attrs.IsResourceRequest(),
	})
	f.mu.Unlock()

	if f.hang {
		<-ctx.Done()
		return authorizer.DecisionNoOpinion, "", ctx.Err()
	}
	if f.err != nil {
		return authorizer.DecisionNoOpinion, "", f.err
	}
	if attrs.IsResourceRequest() && attrs.GetAPIGroup() == "longhorn.io" && attrs.GetResource() == "nodes" &&
		attrs.GetNamespace() == authTestNamespace && slices.Contains(f.allowedVerbs, attrs.GetVerb()) {
		return authorizer.DecisionAllow, "", nil
	}
	return authorizer.DecisionNoOpinion, "no RBAC rule matched", nil
}

func (f *fakeAuthorizer) questions() []authorizer.AttributesRecord {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.asked)
}

type authTestEnv struct {
	// locator, when set before build, replaces the node locator of the
	// forwarder.
	locator NodeLocator

	server   *Server
	router   http.Handler
	lhClient *lhfake.Clientset
	// kubeClient and informers let a test add objects to the fake cluster.
	kubeClient *fake.Clientset
	informers  *util.InformerFactories
	authn      *fakeAuthenticator
	authz      *fakeAuthorizer
	logs       *test.Hook
}

// newAuthTestEnv builds the real router with the fake authenticator and
// authorizer.
func newAuthTestEnv(t *testing.T, mode AuthMode, allowedVerbs ...string) *authTestEnv {
	t.Helper()

	env := &authTestEnv{
		authn: &fakeAuthenticator{},
		authz: &fakeAuthorizer{allowedVerbs: allowedVerbs},
	}
	env.build(t, func(logger logrus.FieldLogger) *Auth {
		return NewAuth(mode, authTestNamespace, env.authn, env.authz, logger)
	})
	return env
}

// build creates the real router on a fake datastore that holds one Longhorn
// node.
func (e *authTestEnv) build(t *testing.T, newAuth func(logger logrus.FieldLogger) *Auth) {
	t.Helper()

	node := &longhorn.Node{
		ObjectMeta: metav1.ObjectMeta{Name: authTestNode, Namespace: authTestNamespace},
		Spec:       longhorn.NodeSpec{Name: authTestNode, AllowScheduling: true},
	}

	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset(node)                // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck

	informerFactories := util.NewInformerFactories(authTestNamespace, kubeClient, lhClient, 0)
	ds := datastore.NewDataStoreForNodeLocal(authTestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)
	require.NoError(t, informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer().Add(node))

	logger, logs := test.NewNullLogger()
	// Allowed requests are logged at Debug.
	logger.SetLevel(logrus.DebugLevel)
	wsc, err := controller.NewWebsocketController(logger, ds)
	require.NoError(t, err)

	m := manager.NewVolumeManager(authTestNode, ds, util.NewAtomicCounter(), controller.NewSnapshotConcurrentLimiter())
	e.lhClient = lhClient
	e.kubeClient = kubeClient
	e.informers = informerFactories
	e.logs = logs
	e.server = NewServer(m, wsc, newAuth(logger))
	if e.locator != nil {
		e.server.fwd = NewFwd(e.locator)
	}
	e.router = NewRouter(e.server)
}

func (e *authTestEnv) do(method, path, token, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	e.router.ServeHTTP(rec, req)
	return rec
}

func (e *authTestEnv) nodeAllowsScheduling(t *testing.T) bool {
	t.Helper()
	node, err := e.lhClient.LonghornV1beta2().Nodes(authTestNamespace).Get(t.Context(), authTestNode, metav1.GetOptions{})
	require.NoError(t, err)
	return node.Spec.AllowScheduling
}

// decisionLogs returns the "<check> <verdict>" pairs of the logged decisions.
func (e *authTestEnv) decisionLogs() []string {
	var decisions []string
	for _, entry := range e.logs.AllEntries() {
		if _, ok := entry.Data["verdict"]; ok {
			decisions = append(decisions, entry.Data["check"].(string)+" -> "+entry.Data["verdict"].(string))
		}
	}
	return decisions
}

const (
	nodeListPath = "/v1/nodes"
	nodeItemPath = "/v1/nodes/" + authTestNode

	disableSchedulingBody = `{"name":"` + authTestNode + `","allowScheduling":false}`
)

func TestAuthDisabledModeBehavesAsBefore(t *testing.T) {
	env := newAuthTestEnv(t, AuthModeDisabled)

	assert.Equal(t, http.StatusOK, env.do("GET", nodeListPath, "", "").Code)
	assert.Equal(t, http.StatusOK, env.do("GET", nodeItemPath, "", "").Code)
	assert.Equal(t, http.StatusOK, env.do("PUT", nodeItemPath, "", disableSchedulingBody).Code)
	assert.False(t, env.nodeAllowsScheduling(t), "the update handler must have run")

	assert.Zero(t, env.authn.callCount(), "no token review in disabled mode")
	assert.Empty(t, env.authz.questions(), "no access review in disabled mode")
	assert.Empty(t, env.decisionLogs())
}

func TestAuthEnforcedModeRejectsUnauthenticatedCallers(t *testing.T) {
	testCases := []struct {
		name          string
		authorization string
	}{
		{name: "missing token"},
		{name: "malformed header", authorization: "Basic dXNlcjpwYXNz"},
		{name: "expired or unknown token", authorization: "Bearer expired-token"},
		{name: "token for a foreign audience", authorization: "Bearer " + tokenForeignAudience},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			env := newAuthTestEnv(t, AuthModeEnforced, "list", "get", "update")

			req := httptest.NewRequest("PUT", nodeItemPath, strings.NewReader(disableSchedulingBody))
			req.Header.Set("Content-Type", "application/json")
			if tc.authorization != "" {
				req.Header.Set("Authorization", tc.authorization)
			}
			rec := httptest.NewRecorder()
			env.router.ServeHTTP(rec, req)

			assert.Equal(t, http.StatusUnauthorized, rec.Code)
			assert.Equal(t, "Bearer", rec.Header().Get("WWW-Authenticate"))
			assert.Contains(t, rec.Body.String(), "bearer token")
			assert.True(t, env.nodeAllowsScheduling(t), "the update handler must not run")
			assert.Empty(t, env.authz.questions(), "no access review without an identity")
		})
	}
}

func TestAuthEnforcedModeAuthenticatesRoutesWithoutDeclaration(t *testing.T) {
	env := newAuthTestEnv(t, AuthModeEnforced)

	assert.Equal(t, http.StatusUnauthorized, env.do("GET", "/v1/settings", "", "").Code)
	assert.Equal(t, http.StatusUnauthorized, env.do("GET", "/v1/schemas", "", "").Code)
	assert.Equal(t, http.StatusOK, env.do("GET", "/v1/schemas", tokenDedicatedAudience, "").Code)
}

func TestAuthAcceptsDedicatedAndDefaultAudience(t *testing.T) {
	for _, token := range []string{tokenDedicatedAudience, tokenDefaultAudience} {
		t.Run(token, func(t *testing.T) {
			env := newAuthTestEnv(t, AuthModeEnforced, "list")

			assert.Equal(t, http.StatusOK, env.do("GET", nodeListPath, token, "").Code)
		})
	}
}

func TestAuthOpenRoutesNeedNoTokenInAnyMode(t *testing.T) {
	for _, mode := range []AuthMode{AuthModeDisabled, AuthModeAudit, AuthModeEnforced} {
		for _, path := range []string{"/", "/v1", "/metrics"} {
			t.Run(string(mode)+" "+path, func(t *testing.T) {
				env := newAuthTestEnv(t, mode)

				assert.Equal(t, http.StatusOK, env.do("GET", path, "", "").Code)
				assert.Zero(t, env.authn.callCount(), "open routes are not authenticated")
				assert.Empty(t, env.decisionLogs())
			})
		}
	}
}

func TestAuthEnforcedModeChecksNodePermissions(t *testing.T) {
	testCases := []struct {
		name         string
		allowedVerbs []string
		method       string
		path         string
		body         string
		expectStatus int
		expectCheck  authorizer.AttributesRecord
	}{
		{
			name:         "list allowed",
			allowedVerbs: []string{"list"},
			method:       "GET", path: nodeListPath,
			expectStatus: http.StatusOK,
			expectCheck:  authorizer.AttributesRecord{Verb: "list"},
		},
		{
			name:         "list denied",
			allowedVerbs: []string{"get", "update"},
			method:       "GET", path: nodeListPath,
			expectStatus: http.StatusForbidden,
			expectCheck:  authorizer.AttributesRecord{Verb: "list"},
		},
		{
			name:         "get allowed",
			allowedVerbs: []string{"get"},
			method:       "GET", path: nodeItemPath,
			expectStatus: http.StatusOK,
			expectCheck:  authorizer.AttributesRecord{Verb: "get", Name: authTestNode},
		},
		{
			name:         "get denied",
			allowedVerbs: []string{"list", "update"},
			method:       "GET", path: nodeItemPath,
			expectStatus: http.StatusForbidden,
			expectCheck:  authorizer.AttributesRecord{Verb: "get", Name: authTestNode},
		},
		{
			name:         "update allowed",
			allowedVerbs: []string{"update"},
			method:       "PUT", path: nodeItemPath, body: disableSchedulingBody,
			expectStatus: http.StatusOK,
			expectCheck:  authorizer.AttributesRecord{Verb: "update", Name: authTestNode},
		},
		{
			name:         "update denied for a read-only caller",
			allowedVerbs: []string{"list", "get"},
			method:       "PUT", path: nodeItemPath, body: disableSchedulingBody,
			expectStatus: http.StatusForbidden,
			expectCheck:  authorizer.AttributesRecord{Verb: "update", Name: authTestNode},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			env := newAuthTestEnv(t, AuthModeEnforced, tc.allowedVerbs...)

			rec := env.do(tc.method, tc.path, tokenDedicatedAudience, tc.body)

			assert.Equal(t, tc.expectStatus, rec.Code, rec.Body.String())

			questions := env.authz.questions()
			require.Len(t, questions, 1)
			assert.Equal(t, "alice", questions[0].User.GetName())
			assert.True(t, questions[0].ResourceRequest)
			assert.Equal(t, "longhorn.io", questions[0].APIGroup)
			assert.Equal(t, "nodes", questions[0].Resource)
			assert.Equal(t, authTestNamespace, questions[0].Namespace)
			assert.Equal(t, tc.expectCheck.Verb, questions[0].Verb)
			assert.Equal(t, tc.expectCheck.Name, questions[0].Name)

			if tc.method == "PUT" {
				handlerRan := !env.nodeAllowsScheduling(t)
				assert.Equal(t, tc.expectStatus == http.StatusOK, handlerRan)
			}
			if tc.expectStatus == http.StatusForbidden {
				body := rec.Body.String()
				for _, part := range []string{"alice", tc.expectCheck.Verb, "nodes.longhorn.io", authTestNamespace} {
					assert.Contains(t, body, part)
				}
				if tc.expectCheck.Name != "" {
					assert.Contains(t, body, `\"`+tc.expectCheck.Name+`\"`)
				}
			}
		})
	}
}

func TestAuthEnforcedModeFailsClosedWhenKubernetesIsUnreachable(t *testing.T) {
	t.Run("token review", func(t *testing.T) {
		env := newAuthTestEnv(t, AuthModeEnforced, "list", "get", "update")

		rec := env.do("PUT", nodeItemPath, tokenAPIServerDown, disableSchedulingBody)

		assert.Equal(t, http.StatusServiceUnavailable, rec.Code)
		assert.True(t, env.nodeAllowsScheduling(t), "the update handler must not run")
	})
	t.Run("access review", func(t *testing.T) {
		env := newAuthTestEnv(t, AuthModeEnforced, "list", "get", "update")
		env.authz.err = &kubeUnavailableError{}

		rec := env.do("PUT", nodeItemPath, tokenDedicatedAudience, disableSchedulingBody)

		assert.Equal(t, http.StatusServiceUnavailable, rec.Code)
		assert.True(t, env.nodeAllowsScheduling(t), "the update handler must not run")
	})
}

func TestAuthEnforcedModeGivesUpOnAnAccessReviewThatHangs(t *testing.T) {
	authz := &fakeAuthorizer{hang: true}
	auth := NewAuth(AuthModeEnforced, authTestNamespace, &fakeAuthenticator{}, authz, logrus.New())
	auth.accessReviewTimeout = 20 * time.Millisecond

	env := &authTestEnv{}
	env.build(t, func(logrus.FieldLogger) *Auth { return auth })

	rec := env.do("PUT", nodeItemPath, tokenDedicatedAudience, disableSchedulingBody)

	assert.Equal(t, http.StatusServiceUnavailable, rec.Code)
	assert.True(t, env.nodeAllowsScheduling(t), "the update handler must not run")
}

func TestAuthAuditModeChecksAndLogsButNeverBlocks(t *testing.T) {
	testCases := []struct {
		name            string
		token           string
		authzErr        error
		expectDecisions []string
	}{
		{
			name:            "no token",
			expectDecisions: []string{"authentication -> deny"},
		},
		{
			name:            "token review unavailable",
			token:           tokenAPIServerDown,
			expectDecisions: []string{"authentication -> error"},
		},
		{
			name:            "no permission",
			token:           tokenDedicatedAudience,
			expectDecisions: []string{`update nodes.longhorn.io "node-1" in namespace "longhorn-system" -> deny`},
		},
		{
			name:            "access review unavailable",
			token:           tokenDedicatedAudience,
			authzErr:        &kubeUnavailableError{},
			expectDecisions: []string{`update nodes.longhorn.io "node-1" in namespace "longhorn-system" -> error`},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			env := newAuthTestEnv(t, AuthModeAudit)
			env.authz.err = tc.authzErr

			rec := env.do("PUT", nodeItemPath, tc.token, disableSchedulingBody)

			assert.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			assert.False(t, env.nodeAllowsScheduling(t), "the update handler must have run")
			assert.Equal(t, tc.expectDecisions, env.decisionLogs())
		})
	}
}

func TestAuthLogsOneLinePerDecision(t *testing.T) {
	env := newAuthTestEnv(t, AuthModeEnforced, "get")

	env.do("GET", nodeItemPath, tokenDedicatedAudience, "")
	env.do("PUT", nodeItemPath, tokenDedicatedAudience, disableSchedulingBody)

	var decisions []logrus.Fields
	for _, entry := range env.logs.AllEntries() {
		if _, ok := entry.Data["verdict"]; ok {
			decisions = append(decisions, entry.Data)
		}
	}
	assert.Equal(t, []logrus.Fields{
		{
			"mode": "enforced", "route": "GET /v1/nodes/{name}", "caller": "alice",
			"check": `get nodes.longhorn.io "node-1" in namespace "longhorn-system"`, "verdict": "allow",
			"groups": "system:authenticated", "method": "GET", "path": nodeItemPath, "peer": "192.0.2.1:1234",
			"record": "first-seen", "role": "entry",
		},
		{
			"mode": "enforced", "route": "PUT /v1/nodes/{name}", "caller": "alice",
			"check": `update nodes.longhorn.io "node-1" in namespace "longhorn-system"`, "verdict": "deny",
			"reason": "no RBAC rule matched",
			"groups": "system:authenticated", "method": "PUT", "path": nodeItemPath, "peer": "192.0.2.1:1234",
			"record": "first-seen", "role": "entry",
		},
	}, decisions)
}

func TestAuthPutsCallerIdentityInRequestContext(t *testing.T) {
	auth := NewAuth(AuthModeEnforced, authTestNamespace, &fakeAuthenticator{}, &fakeAuthorizer{}, logrus.New())

	var caller user.Info
	handler := auth.Middleware(http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
		caller, _ = UserFromContext(req.Context())
	}))
	req := httptest.NewRequest("GET", "/v1/volumes", nil)
	req.Header.Set("Authorization", "Bearer "+tokenDedicatedAudience)
	handler.ServeHTTP(httptest.NewRecorder(), req)

	require.NotNil(t, caller)
	assert.Equal(t, "alice", caller.GetName())
	assert.Equal(t, []string{"system:authenticated"}, caller.GetGroups())
}

func TestParseAuthMode(t *testing.T) {
	for _, valid := range []string{"disabled", "audit", "enforced"} {
		mode, err := ParseAuthMode(valid)
		assert.NoError(t, err)
		assert.Equal(t, AuthMode(valid), mode)
	}
	for _, invalid := range []string{"", "Enforced", "on"} {
		_, err := ParseAuthMode(invalid)
		assert.Error(t, err, invalid)
	}
}
