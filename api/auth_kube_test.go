package api

import (
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"k8s.io/client-go/rest"

	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/longhorn/longhorn-manager/types"
)

const (
	tokenReviewPath        = "/apis/authentication.k8s.io/v1/tokenreviews"
	subjectAccessReviewURL = "/apis/authorization.k8s.io/v1/subjectaccessreviews"

	kubeTokenDedicated = "sa-token-for-longhorn"
	kubeTokenDefault   = "sa-token-for-kubernetes"
	kubeTokenExpired   = "sa-token-expired"
	// kubeTokenManager is the projected token of longhorn-manager.
	kubeTokenManager = "sa-token-of-longhorn-manager"
)

// fakeKubeAPIServer answers the two review calls the way the Kubernetes API
// server does, so that the tests below exercise the delegating authenticator
// and authorizer of the Kubernetes API server library themselves.
type fakeKubeAPIServer struct {
	// allowedVerbs are the verbs the caller holds on every resource.
	allowedVerbs []string
	// reviewsForbidden makes both review calls fail the way they do when
	// longhorn-manager is not bound to system:auth-delegator.
	reviewsForbidden bool

	mu    sync.Mutex
	calls map[string]int
}

func (f *fakeKubeAPIServer) callCount(path string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[path]
}

func (f *fakeKubeAPIServer) ServeHTTP(rw http.ResponseWriter, req *http.Request) {
	f.mu.Lock()
	if f.calls == nil {
		f.calls = map[string]int{}
	}
	f.calls[req.URL.Path]++
	f.mu.Unlock()

	rw.Header().Set("Content-Type", "application/json")
	if f.reviewsForbidden {
		rw.WriteHeader(http.StatusForbidden)
		_ = json.MarshalWrite(rw, metav1.Status{
			TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Status"},
			Status:   metav1.StatusFailure,
			Reason:   metav1.StatusReasonForbidden,
			Code:     http.StatusForbidden,
			Message:  "tokenreviews.authentication.k8s.io is forbidden",
		})
		return
	}

	switch req.URL.Path {
	case tokenReviewPath:
		review := authenticationv1.TokenReview{}
		if err := json.UnmarshalRead(req.Body, &review); err != nil {
			http.Error(rw, err.Error(), http.StatusBadRequest)
			return
		}
		review.Status = f.reviewToken(review.Spec)
		rw.WriteHeader(http.StatusCreated)
		_ = json.MarshalWrite(rw, review)
	case subjectAccessReviewURL:
		review := authorizationv1.SubjectAccessReview{}
		if err := json.UnmarshalRead(req.Body, &review); err != nil {
			http.Error(rw, err.Error(), http.StatusBadRequest)
			return
		}
		attrs := review.Spec.ResourceAttributes
		review.Status.Allowed = attrs != nil && slices.Contains(f.allowedVerbs, attrs.Verb)
		rw.WriteHeader(http.StatusCreated)
		_ = json.MarshalWrite(rw, review)
	default:
		http.NotFound(rw, req)
	}
}

func (f *fakeKubeAPIServer) reviewToken(spec authenticationv1.TokenReviewSpec) authenticationv1.TokenReviewStatus {
	const defaultAudience = "https://kubernetes.default.svc.cluster.local"

	var tokenAudience string
	username := "system:serviceaccount:longhorn-system:viewer"
	switch spec.Token {
	case kubeTokenManager:
		tokenAudience = types.LonghornAPIAudience
		username = authTestManagerUser
	case kubeTokenDedicated:
		tokenAudience = types.LonghornAPIAudience
	case kubeTokenDefault:
		tokenAudience = defaultAudience
	case kubeTokenExpired:
		return authenticationv1.TokenReviewStatus{Error: "[invalid bearer token, service account token has expired]"}
	default:
		return authenticationv1.TokenReviewStatus{Error: "[invalid bearer token]"}
	}

	// A review without audiences is for the API server's own audience.
	requested := spec.Audiences
	if len(requested) == 0 {
		requested = []string{defaultAudience}
	}
	if !slices.Contains(requested, tokenAudience) {
		return authenticationv1.TokenReviewStatus{Error: "[invalid bearer token, token audiences are invalid for the target audiences]"}
	}
	return authenticationv1.TokenReviewStatus{
		Authenticated: true,
		Audiences:     []string{tokenAudience},
		User: authenticationv1.UserInfo{
			Username: username,
			Groups:   []string{"system:serviceaccounts", "system:authenticated"},
		},
	}
}

func newKubeAuthTestEnv(t *testing.T, mode AuthMode, kube *fakeKubeAPIServer) (*authTestEnv, *httptest.Server) {
	t.Helper()

	server := httptest.NewServer(kube)
	t.Cleanup(server.Close)

	env := &authTestEnv{}
	env.build(t, func(logger logrus.FieldLogger) *Auth {
		config := &rest.Config{Host: server.URL}
		config.ContentType = "application/json"
		auth, err := NewKubeAuth(mode, authTestNamespace, config, logger)
		require.NoError(t, err)
		return auth
	})
	return env, server
}

func TestKubeAuthDisabledModeMakesNoReviewCall(t *testing.T) {
	kube := &fakeKubeAPIServer{}
	env, _ := newKubeAuthTestEnv(t, AuthModeDisabled, kube)

	assert.Equal(t, http.StatusOK, env.do("GET", nodeListPath, "", "").Code)
	assert.Equal(t, http.StatusOK, env.do("GET", nodeListPath, kubeTokenDedicated, "").Code)
	assert.Zero(t, kube.callCount(tokenReviewPath))
	assert.Zero(t, kube.callCount(subjectAccessReviewURL))
}

func TestKubeAuthStatusCodes(t *testing.T) {
	testCases := []struct {
		name         string
		token        string
		method       string
		path         string
		body         string
		expectStatus int
	}{
		{name: "no token", method: "GET", path: nodeListPath, expectStatus: http.StatusUnauthorized},
		{name: "unknown token", token: "garbage", method: "GET", path: nodeListPath, expectStatus: http.StatusUnauthorized},
		{name: "expired token", token: kubeTokenExpired, method: "GET", path: nodeListPath, expectStatus: http.StatusUnauthorized},
		{name: "dedicated audience", token: kubeTokenDedicated, method: "GET", path: nodeListPath, expectStatus: http.StatusOK},
		{name: "default audience", token: kubeTokenDefault, method: "GET", path: nodeListPath, expectStatus: http.StatusOK},
		{name: "read allowed", token: kubeTokenDedicated, method: "GET", path: nodeItemPath, expectStatus: http.StatusOK},
		{name: "write denied", token: kubeTokenDedicated, method: "PUT", path: nodeItemPath, body: disableSchedulingBody, expectStatus: http.StatusForbidden},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			kube := &fakeKubeAPIServer{allowedVerbs: []string{"list", "get"}}
			env, _ := newKubeAuthTestEnv(t, AuthModeEnforced, kube)

			rec := env.do(tc.method, tc.path, tc.token, tc.body)

			assert.Equal(t, tc.expectStatus, rec.Code, rec.Body.String())
			if tc.method == "PUT" {
				assert.True(t, env.nodeAllowsScheduling(t), "the update handler must not run")
			}
		})
	}
}

func TestKubeAuthFailsClosedWhenReviewsCannotBeMade(t *testing.T) {
	t.Run("not bound to system:auth-delegator", func(t *testing.T) {
		kube := &fakeKubeAPIServer{reviewsForbidden: true}
		env, _ := newKubeAuthTestEnv(t, AuthModeEnforced, kube)

		rec := env.do("PUT", nodeItemPath, kubeTokenDedicated, disableSchedulingBody)

		assert.Equal(t, http.StatusServiceUnavailable, rec.Code, rec.Body.String())
		assert.True(t, env.nodeAllowsScheduling(t), "the update handler must not run")
	})
	t.Run("API server unreachable", func(t *testing.T) {
		kube := &fakeKubeAPIServer{}
		env, server := newKubeAuthTestEnv(t, AuthModeEnforced, kube)
		server.Close()

		rec := env.do("PUT", nodeItemPath, kubeTokenDedicated, disableSchedulingBody)

		assert.Equal(t, http.StatusServiceUnavailable, rec.Code, rec.Body.String())
		assert.True(t, env.nodeAllowsScheduling(t), "the update handler must not run")
	})
	t.Run("API server unreachable in audit mode", func(t *testing.T) {
		kube := &fakeKubeAPIServer{}
		env, server := newKubeAuthTestEnv(t, AuthModeAudit, kube)
		server.Close()

		rec := env.do("PUT", nodeItemPath, kubeTokenDedicated, disableSchedulingBody)

		assert.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		assert.Equal(t, []string{"authentication -> error"}, env.decisionLogs())
	})
}

func TestKubeAuthCachesReviews(t *testing.T) {
	kube := &fakeKubeAPIServer{allowedVerbs: []string{"list"}}
	env, _ := newKubeAuthTestEnv(t, AuthModeEnforced, kube)

	for range 3 {
		assert.Equal(t, http.StatusOK, env.do("GET", nodeListPath, kubeTokenDedicated, "").Code)
	}

	assert.Equal(t, 1, kube.callCount(tokenReviewPath))
	assert.Equal(t, 1, kube.callCount(subjectAccessReviewURL))
}
