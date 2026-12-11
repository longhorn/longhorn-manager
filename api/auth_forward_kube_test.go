package api

import (
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"k8s.io/client-go/rest"
)

// These tests forward through the authenticator of the Kubernetes API server
// library itself, which is what removes the token from the request. The
// forwarded request carries the token of longhorn-manager, never the token of
// the caller.
func TestKubeAuthForwardToManagerCarriesManagerToken(t *testing.T) {
	websocketProtocols := "base64url.bearer.authorization.k8s.io." + base64.RawURLEncoding.EncodeToString([]byte(kubeTokenDefault)) + ", v4.channel.k8s.io"

	testCases := []struct {
		name          string
		header        http.Header
		expectForward http.Header
	}{
		{
			name:          "token in the Authorization header",
			header:        http.Header{"Authorization": {"Bearer " + kubeTokenDedicated}},
			expectForward: http.Header{"Authorization": {"Bearer " + kubeTokenManager}},
		},
		{
			// The websocket subprotocols are no credential: they are forwarded
			// as they came, next to the token of longhorn-manager.
			name: "token in the Authorization header of a websocket upgrade",
			header: http.Header{
				"Authorization":          {"Bearer " + kubeTokenDedicated},
				"Connection":             {"Upgrade"},
				"Upgrade":                {"websocket"},
				"Sec-Websocket-Protocol": {websocketProtocols},
			},
			expectForward: http.Header{
				"Authorization":          {"Bearer " + kubeTokenManager},
				"Sec-Websocket-Protocol": {websocketProtocols},
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			kube := httptest.NewServer(&fakeKubeAPIServer{allowedVerbs: []string{"get"}})
			t.Cleanup(kube.Close)
			peer := newRecordingUpstream(t)

			env := &authTestEnv{locator: &fakeNodeLocator{addresses: map[string]string{forwardTestPeerNode: peer.address()}}}
			tokenFile := writeManagerToken(t, kubeTokenManager)
			env.build(t, func(logger logrus.FieldLogger) *Auth {
				config := &rest.Config{Host: kube.URL}
				config.ContentType = "application/json"
				auth, err := NewKubeAuth(AuthModeEnforced, authTestNamespace, config, logger)
				require.NoError(t, err)
				auth.DelegateForwarding(authTestManagerServiceAccount, tokenFile)
				return auth
			})

			req := httptest.NewRequest("GET", supportBundleOnPeerPath, nil)
			req.Header = tc.header.Clone()
			rec := httptest.NewRecorder()
			env.router.ServeHTTP(rec, req)

			assert.Equal(t, http.StatusNoContent, rec.Code, "the answer of the peer manager is passed on")
			received := peer.received()
			require.Len(t, received, 1)
			for _, name := range []string{"Authorization", "Sec-Websocket-Protocol"} {
				assert.Equal(t, tc.expectForward[name], received[0].header[name], name)
			}
			assert.NotEmpty(t, received[0].header.Get(headerDelegation))
		})
	}
}

// The manager that serves a delegated request reviews the token of the
// manager that forwarded it, and asks for no permission of the caller.
func TestKubeAuthDelegatedRequestCostsOneTokenReviewAndNoAccessReview(t *testing.T) {
	targetKube := &fakeKubeAPIServer{allowedVerbs: []string{"get"}}
	targetKubeServer := httptest.NewServer(targetKube)
	t.Cleanup(targetKubeServer.Close)
	// The target manager owns the node, so it serves the request itself.
	targetServer := httptest.NewUnstartedServer(nil)
	t.Cleanup(targetServer.Close)
	target := &authTestEnv{locator: &fakeNodeLocator{addresses: map[string]string{forwardTestPeerNode: targetServer.Listener.Addr().String()}}}
	target.build(t, func(logger logrus.FieldLogger) *Auth {
		config := &rest.Config{Host: targetKubeServer.URL}
		config.ContentType = "application/json"
		auth, err := NewKubeAuth(AuthModeEnforced, authTestNamespace, config, logger)
		require.NoError(t, err)
		auth.DelegateForwarding(authTestManagerServiceAccount, writeManagerToken(t, kubeTokenManager))
		return auth
	})
	targetServer.Config.Handler = target.router
	targetServer.Start()

	entryKube := httptest.NewServer(&fakeKubeAPIServer{allowedVerbs: []string{"get"}})
	t.Cleanup(entryKube.Close)
	entry := &authTestEnv{locator: &fakeNodeLocator{addresses: map[string]string{forwardTestPeerNode: targetServer.Listener.Addr().String()}}}
	tokenFile := writeManagerToken(t, kubeTokenManager)
	entry.build(t, func(logger logrus.FieldLogger) *Auth {
		config := &rest.Config{Host: entryKube.URL}
		config.ContentType = "application/json"
		auth, err := NewKubeAuth(AuthModeEnforced, authTestNamespace, config, logger)
		require.NoError(t, err)
		auth.DelegateForwarding(authTestManagerServiceAccount, tokenFile)
		return auth
	})

	req := httptest.NewRequest("GET", supportBundleOnPeerPath, nil)
	req.Header.Set("Authorization", "Bearer "+kubeTokenDedicated)
	rec := httptest.NewRecorder()
	entry.router.ServeHTTP(rec, req)

	// The support bundle does not exist on the target: its handler ran.
	assert.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
	assert.Equal(t, 1, targetKube.callCount(tokenReviewPath), "one review of the token of longhorn-manager")
	assert.Zero(t, targetKube.callCount(subjectAccessReviewURL), "no access review on the manager that serves the request")
}
