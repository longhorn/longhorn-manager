package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/apiserver/pkg/authorization/authorizer"
)

const (
	// Tokens of other callers that send delegation headers.
	tokenUIServiceAccount    = "ui-service-account-token"
	tokenOtherServiceAccount = "other-service-account-token"

	delegationTestUIUser    = "system:serviceaccount:" + authTestNamespace + ":longhorn-ui-service-account"
	delegationTestOtherUser = "system:serviceaccount:" + authTestNamespace + ":longhorn-share-manager"

	delegationTestClientPeer = "192.0.2.1:1234"
	delegationTestUserAgent  = "longhorn-ui-test"
)

// delegationTestAuthorizer allows the "<verb> <resource>" pairs it is given,
// fails the review of the pairs in failing, and records every question.
type delegationTestAuthorizer struct {
	allowed []string
	failing []string

	mu    sync.Mutex
	asked []string
}

func (f *delegationTestAuthorizer) Authorize(_ context.Context, attrs authorizer.Attributes) (authorizer.Decision, string, error) {
	pair := attrs.GetVerb() + " " + attrs.GetResource()
	f.mu.Lock()
	f.asked = append(f.asked, attrs.GetUser().GetName()+": "+pair+" "+attrs.GetName())
	f.mu.Unlock()

	switch {
	case slices.Contains(f.failing, pair):
		return authorizer.DecisionNoOpinion, "", errors.New("the access review failed")
	case slices.Contains(f.allowed, pair):
		return authorizer.DecisionAllow, "", nil
	}
	return authorizer.DecisionNoOpinion, "no RBAC rule matched", nil
}

func (f *delegationTestAuthorizer) questions() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.asked)
}

type delegationTestEnv struct {
	*authTestEnv
	locator   *fakeNodeLocator
	authz     *delegationTestAuthorizer
	tokenFile string
}

// newDelegationTestEnv builds the real router of one manager that forwards
// with delegation. Its token file holds tokenManager.
func newDelegationTestEnv(t *testing.T, mode AuthMode, nodeAddresses map[string]string, authz *delegationTestAuthorizer) *delegationTestEnv {
	t.Helper()

	env := &delegationTestEnv{
		authTestEnv: &authTestEnv{
			authn: &fakeAuthenticator{users: map[string]*user.DefaultInfo{
				tokenUIServiceAccount:    {Name: delegationTestUIUser, Groups: []string{"system:serviceaccounts", "system:authenticated"}},
				tokenOtherServiceAccount: {Name: delegationTestOtherUser, Groups: []string{"system:serviceaccounts", "system:authenticated"}},
			}},
		},
		locator:   &fakeNodeLocator{addresses: nodeAddresses},
		authz:     authz,
		tokenFile: writeManagerToken(t, tokenManager),
	}
	env.authTestEnv.locator = env.locator
	env.build(t, func(logger logrus.FieldLogger) *Auth {
		auth := NewAuth(mode, authTestNamespace, env.authn, authz, logger)
		auth.DelegateForwarding(authTestManagerServiceAccount, env.tokenFile)
		return auth
	})
	return env
}

// send serves one request with the given headers. Its peer is
// delegationTestClientPeer.
func (e *delegationTestEnv) send(method, path, body string, header http.Header) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.RemoteAddr = delegationTestClientPeer
	for name, values := range header {
		req.Header[name] = values
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	WithPeerAddress(e.router).ServeHTTP(rec, req)
	return rec
}

// records returns the decision records logged at Info.
func (e *delegationTestEnv) records() []logrus.Fields {
	var records []logrus.Fields
	for _, entry := range e.logs.AllEntries() {
		if entry.Message == decisionMessage && entry.Level <= logrus.InfoLevel {
			records = append(records, entry.Data)
		}
	}
	return records
}

func bearer(token string) http.Header {
	if token == "" {
		return http.Header{}
	}
	return http.Header{"Authorization": {"Bearer " + token}}
}

func withDelegation(token string, claim *delegationClaim) http.Header {
	header := bearer(token)
	encoded, err := claim.encode()
	if err != nil {
		panic(err)
	}
	header.Set(headerDelegation, encoded)
	return header
}

func decodeForwardedClaim(t *testing.T, received recordedRequest) *delegationClaim {
	t.Helper()
	encoded := received.header.Get(headerDelegation)
	require.NotEmpty(t, encoded, "the forwarded request carries a delegation")
	claim, err := decodeDelegationClaim(encoded)
	require.NoError(t, err)
	return claim
}

// assertNoHeaderCarries fails when any header of the request holds token.
func assertNoHeaderCarries(t *testing.T, received recordedRequest, token string) {
	t.Helper()
	for name, values := range received.header {
		for _, value := range values {
			assert.NotContains(t, value, token, "header %v", name)
		}
	}
}

func TestDelegationEntryForwardsWithItsVerdict(t *testing.T) {
	testCases := []struct {
		name        string
		mode        AuthMode
		token       string
		allowed     []string
		failing     []string
		expectCode  int
		expectClaim *delegationClaim
	}{
		{
			name: "disabled", mode: AuthModeDisabled, token: tokenDedicatedAudience,
			expectCode: http.StatusNoContent,
		},
		{
			name: "audit allow", mode: AuthModeAudit, token: tokenDedicatedAudience, allowed: []string{"get supportbundles"},
			expectCode:  http.StatusNoContent,
			expectClaim: &delegationClaim{Verdict: authVerdictAllow, Node: authTestNode, Mode: AuthModeAudit, User: "alice", Groups: []string{"system:authenticated"}},
		},
		{
			name: "audit deny", mode: AuthModeAudit, token: tokenDedicatedAudience,
			expectCode: http.StatusNoContent,
			expectClaim: &delegationClaim{Verdict: authVerdictDeny, Check: `get supportbundles.longhorn.io "bundle-1" in namespace "longhorn-system"`,
				Reason: "no RBAC rule matched", Node: authTestNode, Mode: AuthModeAudit, User: "alice", Groups: []string{"system:authenticated"}},
		},
		{
			name: "audit deny without token", mode: AuthModeAudit,
			expectCode:  http.StatusNoContent,
			expectClaim: &delegationClaim{Verdict: authVerdictDeny, Check: authCheckAuthentication, Reason: "no bearer token", Node: authTestNode, Mode: AuthModeAudit},
		},
		{
			name: "audit error", mode: AuthModeAudit, token: tokenDedicatedAudience, failing: []string{"get supportbundles"},
			expectCode: http.StatusNoContent,
			expectClaim: &delegationClaim{Verdict: authVerdictError, Check: `get supportbundles.longhorn.io "bundle-1" in namespace "longhorn-system"`,
				Reason: "the access review failed", Node: authTestNode, Mode: AuthModeAudit, User: "alice", Groups: []string{"system:authenticated"}},
		},
		{
			name: "enforced allow", mode: AuthModeEnforced, token: tokenDedicatedAudience, allowed: []string{"get supportbundles"},
			expectCode:  http.StatusNoContent,
			expectClaim: &delegationClaim{Verdict: authVerdictAllow, Node: authTestNode, Mode: AuthModeEnforced, User: "alice", Groups: []string{"system:authenticated"}},
		},
		{
			name: "enforced deny is not forwarded", mode: AuthModeEnforced, token: tokenDedicatedAudience,
			expectCode: http.StatusForbidden,
		},
		{
			name: "enforced error is not forwarded", mode: AuthModeEnforced, token: tokenDedicatedAudience, failing: []string{"get supportbundles"},
			expectCode: http.StatusServiceUnavailable,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			peer := newRecordingUpstream(t)
			env := newDelegationTestEnv(t, tc.mode, map[string]string{forwardTestPeerNode: peer.address()},
				&delegationTestAuthorizer{allowed: tc.allowed, failing: tc.failing})

			header := bearer(tc.token)
			header.Set("User-Agent", delegationTestUserAgent)
			header.Set("X-Forwarded-For", "203.0.113.9")
			rec := env.send("GET", supportBundleOnPeerPath, "", header)

			require.Equal(t, tc.expectCode, rec.Code, rec.Body.String())
			received := peer.received()
			if tc.expectCode != http.StatusNoContent {
				assert.Empty(t, received, "nothing must be forwarded")
				assert.Zero(t, env.locator.lookupCount(), "the forward target must not be looked up")
				return
			}
			require.Len(t, received, 1)

			if tc.expectClaim == nil {
				assert.Equal(t, "Bearer "+tc.token, received[0].header.Get("Authorization"), "forwarded as it came")
				assert.Empty(t, received[0].header.Get(headerDelegation))
				assert.Equal(t, authTestNode, received[0].header.Get(headerForwardedBy))
				return
			}
			assert.Equal(t, "Bearer "+tokenManager, received[0].header.Get("Authorization"))
			assert.Empty(t, received[0].header.Get(headerForwardedBy), "the node is in the delegation")
			if tc.token != "" {
				assertNoHeaderCarries(t, received[0], tc.token)
			}
			expect := *tc.expectClaim
			expect.Peer, expect.UserAgent, expect.ForwardedFor = delegationTestClientPeer, delegationTestUserAgent, "203.0.113.9"
			assert.Equal(t, &expect, decodeForwardedClaim(t, received[0]))
		})
	}
}

// A request that a caller who is no manager sends with a forged delegation
// reaches the entry with the same result.
func TestDelegationEntryReplacesForgedDelegation(t *testing.T) {
	peer := newRecordingUpstream(t)
	env := newDelegationTestEnv(t, AuthModeAudit, map[string]string{forwardTestPeerNode: peer.address()}, &delegationTestAuthorizer{})

	forged := &delegationClaim{Verdict: authVerdictAllow, Node: "node-9", Mode: AuthModeEnforced, User: "system:admin", Groups: []string{"system:masters"}}
	header := withDelegation(tokenDedicatedAudience, forged)
	header.Set(headerDelegation+"-Extra", "anything")
	rec := env.send("GET", supportBundleOnPeerPath, "", header)

	require.Equal(t, http.StatusNoContent, rec.Code)
	received := peer.received()
	require.Len(t, received, 1)
	assert.Empty(t, received[0].header.Get(headerDelegation+"-Extra"))
	claim := decodeForwardedClaim(t, received[0])
	assert.Equal(t, authVerdictDeny, claim.Verdict, "the verdict of the entry, not the forged one")
	assert.Equal(t, "alice", claim.User)
	assert.Equal(t, authTestNode, claim.Node)
}

func TestDelegationHandlerAppliesItsModeToTheVerdict(t *testing.T) {
	testCases := []struct {
		mode          AuthMode
		verdict       string
		expectCode    int
		expectHandled bool
	}{
		{mode: AuthModeAudit, verdict: authVerdictAllow, expectCode: http.StatusOK, expectHandled: true},
		{mode: AuthModeAudit, verdict: authVerdictDeny, expectCode: http.StatusOK, expectHandled: true},
		{mode: AuthModeAudit, verdict: authVerdictError, expectCode: http.StatusOK, expectHandled: true},
		{mode: AuthModeEnforced, verdict: authVerdictAllow, expectCode: http.StatusOK, expectHandled: true},
		{mode: AuthModeEnforced, verdict: authVerdictDeny, expectCode: http.StatusForbidden},
		{mode: AuthModeEnforced, verdict: authVerdictError, expectCode: http.StatusServiceUnavailable},
	}
	for _, tc := range testCases {
		t.Run(string(tc.mode)+" "+tc.verdict, func(t *testing.T) {
			// The caller holds no permission here: only the verdict decides.
			env := newDelegationTestEnv(t, tc.mode, nil, &delegationTestAuthorizer{})
			claim := &delegationClaim{
				Verdict: tc.verdict, Node: forwardTestPeerNode, Mode: AuthModeAudit,
				User: "alice", Groups: []string{"tenants", "system:authenticated"},
				Peer: "10.42.7.7:5555", ForwardedFor: "203.0.113.9", UserAgent: delegationTestUserAgent,
			}
			if tc.verdict != authVerdictAllow {
				claim.Check, claim.Reason = `update nodes.longhorn.io "node-1" in namespace "longhorn-system"`, "no RBAC rule matched"
			}

			rec := env.send("PUT", nodeItemPath, disableSchedulingBody, withDelegation(tokenManager, claim))

			assert.Equal(t, tc.expectCode, rec.Code, rec.Body.String())
			assert.Equal(t, tc.expectHandled, !env.nodeAllowsScheduling(t), "whether the handler ran")
			assert.Empty(t, env.authz.questions(), "the handler asks for no permission")
			assert.Equal(t, []string{tokenManager}, env.authn.reviewedTokens(), "only the token of longhorn-manager is reviewed")
			if tc.verdict != authVerdictAllow && tc.mode == AuthModeEnforced {
				assert.Contains(t, rec.Body.String(), `refused by the longhorn-manager on node \"node-2\" in audit mode: update nodes.longhorn.io`)
			}

			records := env.records()
			require.Len(t, records, 1)
			record := records[0]
			assert.Equal(t, authRoleHandler, record["role"])
			assert.Equal(t, authCheckDelegation, record["check"])
			assert.Equal(t, tc.verdict, record["verdict"])
			assert.Equal(t, "alice", record["caller"], "the original caller")
			assert.Equal(t, "tenants,system:authenticated", record["groups"])
			assert.Equal(t, "10.42.7.7:5555", record["peer"], "the original source")
			assert.Equal(t, "203.0.113.9", record["forwardedFor"])
			assert.Equal(t, delegationTestUserAgent, record["userAgent"])
			assert.Equal(t, forwardTestPeerNode, record["forwardedBy"])
			assert.Equal(t, false, record["forwardedByVerified"], "the token names no node")
			assert.Equal(t, delegationTestClientPeer, record["forwarderPeer"])
			assert.Equal(t, string(AuthModeAudit), record["entryMode"])
		})
	}
}

// A delegated request whose original caller was not authenticated is served
// without one in audit mode.
func TestDelegationHandlerServesUnauthenticatedCallerInAuditMode(t *testing.T) {
	env := newDelegationTestEnv(t, AuthModeAudit, nil, &delegationTestAuthorizer{})
	claim := &delegationClaim{Verdict: authVerdictDeny, Check: authCheckAuthentication, Reason: "no bearer token", Node: forwardTestPeerNode, Mode: AuthModeAudit, Peer: "10.42.7.7:5555"}

	rec := env.send("GET", nodeItemPath, "", withDelegation(tokenManager, claim))

	assert.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	records := env.records()
	require.Len(t, records, 1)
	assert.Nil(t, records[0]["caller"])
	assert.Equal(t, "10.42.7.7:5555", records[0]["peer"])
}

func TestDelegationHandlerAnswersUnauthorizedForUnauthenticatedCaller(t *testing.T) {
	env := newDelegationTestEnv(t, AuthModeEnforced, nil, &delegationTestAuthorizer{})
	claim := &delegationClaim{Verdict: authVerdictDeny, Check: authCheckAuthentication, Reason: "no bearer token", Node: forwardTestPeerNode, Mode: AuthModeAudit}

	rec := env.send("GET", nodeItemPath, "", withDelegation(tokenManager, claim))

	assert.Equal(t, http.StatusUnauthorized, rec.Code, rec.Body.String())
}

// The node in the token of a projected ServiceAccount token proves where the
// forwarding manager runs.
func TestDelegationHandlerVerifiesTheForwardingNode(t *testing.T) {
	claim := &delegationClaim{Verdict: authVerdictAllow, Node: forwardTestPeerNode, Mode: AuthModeEnforced, User: "alice"}

	t.Run("same node", func(t *testing.T) {
		env := newDelegationTestEnv(t, AuthModeEnforced, nil, &delegationTestAuthorizer{})
		env.authn.managerNodes = []string{forwardTestPeerNode}

		rec := env.send("GET", nodeItemPath, "", withDelegation(tokenManager, claim))

		assert.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		records := env.records()
		require.Len(t, records, 1)
		assert.Equal(t, true, records[0]["forwardedByVerified"])
	})
	t.Run("other node", func(t *testing.T) {
		env := newDelegationTestEnv(t, AuthModeEnforced, nil, &delegationTestAuthorizer{})
		env.authn.managerNodes = []string{"node-3"}

		rec := env.send("GET", nodeItemPath, "", withDelegation(tokenManager, claim))

		// The delegation is dropped, and longhorn-manager itself holds no
		// permission here.
		assert.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
		assert.Equal(t, []string{authTestManagerUser + `: get nodes node-1`}, env.authz.questions())
		records := env.records()
		require.NotEmpty(t, records)
		assert.Equal(t, authVerdictUntrusted, records[0]["verdict"])
		assert.Contains(t, records[0]["reason"], `issued to a pod on node "node-3", not on the forwarding node "node-2"`)
	})
}

func TestDelegationFromOtherCallersIsDroppedAndRecorded(t *testing.T) {
	allowAll := &delegationClaim{Verdict: authVerdictAllow, Node: forwardTestPeerNode, Mode: AuthModeEnforced, User: "system:admin", Groups: []string{"system:masters"}}
	testCases := []struct {
		name         string
		token        string
		expectCaller any
		expectReason string
		expectCode   int
	}{
		{
			name: "UI ServiceAccount", token: tokenUIServiceAccount, expectCaller: delegationTestUIUser,
			expectReason: "the caller is not the ServiceAccount of longhorn-manager (" + authTestManagerUser + ")", expectCode: http.StatusForbidden,
		},
		{
			name: "another ServiceAccount", token: tokenOtherServiceAccount, expectCaller: delegationTestOtherUser,
			expectReason: "the caller is not the ServiceAccount of longhorn-manager (" + authTestManagerUser + ")", expectCode: http.StatusForbidden,
		},
		{
			name: "no token", expectReason: "the request is not authenticated", expectCode: http.StatusUnauthorized,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			env := newDelegationTestEnv(t, AuthModeEnforced, nil, &delegationTestAuthorizer{})
			header := withDelegation(tc.token, allowAll)
			header.Set(headerDelegation+"-Verdict", "allow")
			header.Set("User-Agent", "pretends-to-be-a-manager")

			rec := env.send("PUT", nodeItemPath, disableSchedulingBody, header)

			assert.Equal(t, tc.expectCode, rec.Code, "the delegation grants nothing: %v", rec.Body.String())
			assert.True(t, env.nodeAllowsScheduling(t), "the handler must not run")
			if tc.token != "" {
				assert.Equal(t, []string{tc.expectCaller.(string) + ": update nodes node-1"}, env.authz.questions(),
					"the caller is checked as any other")
			}

			records := env.records()
			require.NotEmpty(t, records)
			attempt := records[0]
			assert.Equal(t, authCheckDelegation, attempt["check"])
			assert.Equal(t, authVerdictUntrusted, attempt["verdict"])
			assert.Equal(t, tc.expectReason, attempt["reason"])
			assert.Equal(t, tc.expectCaller, attempt["caller"])
			assert.Equal(t, delegationTestClientPeer, attempt["peer"])
			assert.Equal(t, "pretends-to-be-a-manager", attempt["userAgent"])
			assert.Equal(t, headerDelegation+","+headerDelegation+"-Verdict", attempt["delegationHeaders"])
			assert.Equal(t, authRoleEntry, attempt["role"])
			for _, record := range records {
				assert.NotEqual(t, authRoleHandler, record["role"])
			}
		})
	}
}

// longhorn-manager itself may send a request without delegation, or with one
// that cannot be read: it is then checked as any other caller.
func TestDelegationFromManagerThatCannotBeReadIsDropped(t *testing.T) {
	testCases := []struct {
		name         string
		header       http.Header
		expectReason string
	}{
		{
			name:         "not base64url",
			header:       http.Header{"Authorization": {"Bearer " + tokenManager}, headerDelegation: {"%%%"}},
			expectReason: "the delegation is not base64url",
		},
		{
			name:         "unknown verdict",
			header:       withDelegation(tokenManager, &delegationClaim{Verdict: "maybe", Node: forwardTestPeerNode}),
			expectReason: `the delegation has the unknown verdict "maybe"`,
		},
		{
			name:         "no node",
			header:       withDelegation(tokenManager, &delegationClaim{Verdict: authVerdictAllow}),
			expectReason: "the delegation names no node",
		},
		{
			name:         "only another delegation header",
			header:       http.Header{"Authorization": {"Bearer " + tokenManager}, headerDelegation + "-Verdict": {"allow"}},
			expectReason: "the request has no " + headerDelegation + " header",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			env := newDelegationTestEnv(t, AuthModeEnforced, nil, &delegationTestAuthorizer{})

			rec := env.send("GET", nodeItemPath, "", tc.header)

			assert.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
			records := env.records()
			require.NotEmpty(t, records)
			assert.Equal(t, authVerdictUntrusted, records[0]["verdict"])
			assert.Contains(t, records[0]["reason"], tc.expectReason)
		})
	}
}

func TestDelegationReadsTheManagerTokenForEveryForward(t *testing.T) {
	peer := newRecordingUpstream(t)
	env := newDelegationTestEnv(t, AuthModeEnforced, map[string]string{forwardTestPeerNode: peer.address()},
		&delegationTestAuthorizer{allowed: []string{"get supportbundles"}})

	require.Equal(t, http.StatusNoContent, env.send("GET", supportBundleOnPeerPath, "", bearer(tokenDedicatedAudience)).Code)
	// The kubelet replaces the file with a new token.
	require.NoError(t, os.WriteFile(env.tokenFile, []byte("rotated-manager-token\n"), 0o600))
	require.Equal(t, http.StatusNoContent, env.send("GET", supportBundleOnPeerPath, "", bearer(tokenDedicatedAudience)).Code)

	received := peer.received()
	require.Len(t, received, 2)
	assert.Equal(t, "Bearer "+tokenManager, received[0].header.Get("Authorization"))
	assert.Equal(t, "Bearer rotated-manager-token", received[1].header.Get("Authorization"))
}

func TestDelegationWithoutManagerTokenFailsTheForward(t *testing.T) {
	for _, mode := range []AuthMode{AuthModeAudit, AuthModeEnforced} {
		t.Run(string(mode), func(t *testing.T) {
			peer := newRecordingUpstream(t)
			env := newDelegationTestEnv(t, mode, map[string]string{forwardTestPeerNode: peer.address()},
				&delegationTestAuthorizer{allowed: []string{"get supportbundles"}})
			missing := filepath.Join(t.TempDir(), "missing", "token")
			env.server.auth.DelegateForwarding(authTestManagerServiceAccount, missing)

			rec := env.send("GET", supportBundleOnPeerPath, "", bearer(tokenDedicatedAudience))

			assert.Equal(t, http.StatusInternalServerError, rec.Code)
			assert.Contains(t, rec.Body.String(), "failed to read the token of longhorn-manager")
			assert.Contains(t, rec.Body.String(), missing)
			assert.Empty(t, peer.received(), "nothing is forwarded, in particular not with the token of the caller")
		})
	}
}

func TestDelegationEntryAndHandlerRecordTheirRoles(t *testing.T) {
	targetServer := httptest.NewUnstartedServer(nil)
	t.Cleanup(targetServer.Close)
	addresses := map[string]string{forwardTestPeerNode: targetServer.Listener.Addr().String()}

	// The target holds no permission for the caller: only the verdict of the
	// entry counts there.
	target := newDelegationTestEnv(t, AuthModeEnforced, addresses, &delegationTestAuthorizer{})
	targetServer.Config.Handler = WithPeerAddress(target.router)
	targetServer.Start()
	entry := newDelegationTestEnv(t, AuthModeAudit, addresses, &delegationTestAuthorizer{})

	header := bearer(tokenDedicatedAudience)
	header.Set("User-Agent", delegationTestUserAgent)
	rec := entry.send("GET", supportBundleOnPeerPath, "", header)

	assert.Equal(t, http.StatusForbidden, rec.Code, "the target is enforced and the entry denied: %v", rec.Body.String())
	assert.Empty(t, target.authz.questions(), "the target asks for no permission")
	assert.Equal(t, []string{tokenManager}, target.authn.reviewedTokens())

	entryRecords := entry.records()
	require.Len(t, entryRecords, 1)
	assert.Equal(t, authRoleEntry, entryRecords[0]["role"])
	assert.Equal(t, authVerdictDeny, entryRecords[0]["verdict"])
	assert.Equal(t, delegationTestClientPeer, entryRecords[0]["peer"])

	targetRecords := target.records()
	require.Len(t, targetRecords, 1)
	assert.Equal(t, authRoleHandler, targetRecords[0]["role"])
	assert.Equal(t, authVerdictDeny, targetRecords[0]["verdict"])
	assert.Equal(t, "alice", targetRecords[0]["caller"])
	assert.Equal(t, delegationTestClientPeer, targetRecords[0]["peer"])
	assert.Equal(t, delegationTestUserAgent, targetRecords[0]["userAgent"])
	assert.Equal(t, authTestNode, targetRecords[0]["forwardedBy"])
	assert.True(t, strings.HasPrefix(targetRecords[0]["forwarderPeer"].(string), "127.0.0.1:"), targetRecords[0]["forwarderPeer"])
}

// A target in disabled mode serves whatever it is sent; a delegation it gets
// is ignored.
func TestDelegationHandlerInDisabledModeServesAsBefore(t *testing.T) {
	env := newDelegationTestEnv(t, AuthModeDisabled, nil, &delegationTestAuthorizer{})
	claim := &delegationClaim{Verdict: authVerdictDeny, Check: "anything", Node: forwardTestPeerNode, Mode: AuthModeEnforced}

	rec := env.send("PUT", nodeItemPath, disableSchedulingBody, withDelegation(tokenManager, claim))

	assert.Equal(t, http.StatusOK, rec.Code)
	assert.False(t, env.nodeAllowsScheduling(t))
	assert.Empty(t, env.records())
}

// Only a trusted delegation names the forwarding node in a record.
func TestDelegationForwardedByFromClientIsNotRecorded(t *testing.T) {
	env := newDelegationTestEnv(t, AuthModeAudit, nil, &delegationTestAuthorizer{allowed: []string{"get nodes"}})
	header := bearer(tokenDedicatedAudience)
	header.Set(headerForwardedBy, "node-9")

	rec := env.send("GET", nodeItemPath, "", header)

	assert.Equal(t, http.StatusOK, rec.Code)
	records := env.records()
	require.Len(t, records, 1)
	assert.Nil(t, records[0]["forwardedBy"])
}

// A caller with many groups is forwarded with the first of them, never with
// a group that does not exist.
func TestDelegationEntryBoundsTheGroupsOfTheCaller(t *testing.T) {
	var groups []string
	for i := range 100 {
		groups = append(groups, "tenant-group-"+strings.Repeat("x", 10)+"-"+string(rune('a'+i%26)))
	}
	peer := newRecordingUpstream(t)
	env := newDelegationTestEnv(t, AuthModeEnforced, map[string]string{forwardTestPeerNode: peer.address()},
		&delegationTestAuthorizer{allowed: []string{"get supportbundles"}})
	env.authn.users["many-groups-token"] = &user.DefaultInfo{Name: "bob", Groups: groups}

	require.Equal(t, http.StatusNoContent, env.send("GET", supportBundleOnPeerPath, "", bearer("many-groups-token")).Code)

	received := peer.received()
	require.Len(t, received, 1)
	claim := decodeForwardedClaim(t, received[0])
	require.NotEmpty(t, claim.Groups)
	assert.Equal(t, groups[:len(claim.Groups)], claim.Groups)
	assert.Equal(t, len(groups)-len(claim.Groups), claim.GroupsOmitted)
	assert.LessOrEqual(t, len(strings.Join(claim.Groups, ",")), decisionMaxGroups)
}
