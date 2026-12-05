package api

import (
	"encoding/base64"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"k8s.io/client-go/rest"

	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"

	"github.com/longhorn/longhorn-manager/types"
)

// scriptedKubeAPIServer answers the two review calls with what a test tells
// it to and keeps the reviews it is asked for.
type scriptedKubeAPIServer struct {
	// reviewToken answers a token review. The default authenticates every
	// token for the audiences the review asks for.
	reviewToken func(spec authenticationv1.TokenReviewSpec) authenticationv1.TokenReviewStatus
	// allowedVerbs are the verbs the caller holds on every resource.
	allowedVerbs []string
	// reviewAccess answers an access review. The default allows allowedVerbs.
	reviewAccess func(spec authorizationv1.SubjectAccessReviewSpec) authorizationv1.SubjectAccessReviewStatus
	// holdPath is the review path whose reviews stay unanswered until
	// release is called.
	holdPath    string
	held        chan struct{}
	releaseOnce sync.Once

	mu sync.Mutex
	// failingPath is the review path that is answered with 500.
	failingPath   string
	tokenReviews  []authenticationv1.TokenReviewSpec
	accessReviews []authorizationv1.SubjectAccessReviewSpec
}

func (f *scriptedKubeAPIServer) fail(path string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failingPath = path
}

// newHoldingKubeAPIServer returns a server that keeps the reviews of one
// path unanswered until release is called.
func newHoldingKubeAPIServer(holdPath string, allowedVerbs ...string) *scriptedKubeAPIServer {
	return &scriptedKubeAPIServer{allowedVerbs: allowedVerbs, holdPath: holdPath, held: make(chan struct{})}
}

// release answers the reviews that are held.
func (f *scriptedKubeAPIServer) release() {
	f.releaseOnce.Do(func() { close(f.held) })
}

func (f *scriptedKubeAPIServer) writeFailure(rw http.ResponseWriter) {
	http.Error(rw, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"InternalError","code":500}`, http.StatusInternalServerError)
}

func (f *scriptedKubeAPIServer) tokenReviewSpecs() []authenticationv1.TokenReviewSpec {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.tokenReviews)
}

func (f *scriptedKubeAPIServer) accessReviewSpecs() []authorizationv1.SubjectAccessReviewSpec {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.accessReviews)
}

func (f *scriptedKubeAPIServer) ServeHTTP(rw http.ResponseWriter, req *http.Request) {
	f.mu.Lock()
	failing := f.failingPath == req.URL.Path
	f.mu.Unlock()

	rw.Header().Set("Content-Type", "application/json")
	if f.holdPath == req.URL.Path {
		defer func() { <-f.held }()
	}
	switch req.URL.Path {
	case tokenReviewPath:
		review := authenticationv1.TokenReview{}
		if err := json.UnmarshalRead(req.Body, &review); err != nil {
			http.Error(rw, err.Error(), http.StatusBadRequest)
			return
		}
		f.mu.Lock()
		f.tokenReviews = append(f.tokenReviews, review.Spec)
		f.mu.Unlock()

		if failing {
			f.writeFailure(rw)
			return
		}
		if f.reviewToken != nil {
			review.Status = f.reviewToken(review.Spec)
		} else {
			review.Status = authenticationv1.TokenReviewStatus{
				Authenticated: true,
				Audiences:     review.Spec.Audiences,
				User:          authenticationv1.UserInfo{Username: "alice"},
			}
		}
		rw.WriteHeader(http.StatusCreated)
		_ = json.MarshalWrite(rw, review)
	case subjectAccessReviewURL:
		review := authorizationv1.SubjectAccessReview{}
		if err := json.UnmarshalRead(req.Body, &review); err != nil {
			http.Error(rw, err.Error(), http.StatusBadRequest)
			return
		}
		f.mu.Lock()
		f.accessReviews = append(f.accessReviews, review.Spec)
		f.mu.Unlock()

		if failing {
			f.writeFailure(rw)
			return
		}
		if f.reviewAccess != nil {
			review.Status = f.reviewAccess(review.Spec)
		} else {
			attrs := review.Spec.ResourceAttributes
			review.Status.Allowed = attrs != nil && slices.Contains(f.allowedVerbs, attrs.Verb)
			if !review.Status.Allowed {
				review.Status.Reason = "no RBAC rule matched"
			}
		}
		rw.WriteHeader(http.StatusCreated)
		_ = json.MarshalWrite(rw, review)
	default:
		http.NotFound(rw, req)
	}
}

// newScriptedKubeAuthTestEnv builds the real router with the reviews made
// against kube. Every review gets reviewTimeout.
func newScriptedKubeAuthTestEnv(t *testing.T, kube *scriptedKubeAPIServer, reviewTimeout time.Duration) *authTestEnv {
	t.Helper()

	server := httptest.NewServer(kube)
	t.Cleanup(server.Close)
	if kube.held != nil {
		// Runs before the server is closed, which waits for its handlers.
		t.Cleanup(kube.release)
	}

	env := &authTestEnv{}
	env.build(t, func(logger logrus.FieldLogger) *Auth {
		config := &rest.Config{Host: server.URL}
		config.ContentType = "application/json"
		auth, err := newKubeAuth(AuthModeEnforced, authTestNamespace, config, logger, reviewTimeout)
		require.NoError(t, err)
		return auth
	})
	return env
}

const reviewTestTimeout = 10 * time.Second

func TestKubeAuthAcceptsTokenOnlyForAudienceTheReviewLists(t *testing.T) {
	const foreignAudience = "some-other-service"

	// The answers are to a review that asks for the Longhorn audience. A
	// review that asks for no audience is rejected, so that only the
	// Longhorn audience can get the caller in.
	testCases := []struct {
		name            string
		answerAudiences []string
		expectStatus    int
	}{
		{name: "the requested audience", answerAudiences: []string{types.LonghornAPIAudience}, expectStatus: http.StatusOK},
		{name: "the requested audience among others", answerAudiences: []string{foreignAudience, types.LonghornAPIAudience}, expectStatus: http.StatusOK},
		{name: "another audience", answerAudiences: []string{foreignAudience}, expectStatus: http.StatusUnauthorized},
		{name: "no audience", expectStatus: http.StatusUnauthorized},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			kube := &scriptedKubeAPIServer{
				allowedVerbs: []string{"list"},
				reviewToken: func(spec authenticationv1.TokenReviewSpec) authenticationv1.TokenReviewStatus {
					if len(spec.Audiences) == 0 {
						return authenticationv1.TokenReviewStatus{Error: "[invalid bearer token]"}
					}
					return authenticationv1.TokenReviewStatus{
						Authenticated: true,
						Audiences:     tc.answerAudiences,
						User:          authenticationv1.UserInfo{Username: "alice"},
					}
				},
			}
			env := newScriptedKubeAuthTestEnv(t, kube, reviewTestTimeout)

			rec := env.do("GET", nodeListPath, "some-token", "")

			assert.Equal(t, tc.expectStatus, rec.Code, rec.Body.String())
			require.NotEmpty(t, kube.tokenReviewSpecs())
			assert.Equal(t, []string{types.LonghornAPIAudience}, kube.tokenReviewSpecs()[0].Audiences)
		})
	}
}

func TestKubeAuthAccessReviewCarriesCallerIdentity(t *testing.T) {
	kube := &scriptedKubeAPIServer{
		allowedVerbs: []string{"get"},
		reviewToken: func(spec authenticationv1.TokenReviewSpec) authenticationv1.TokenReviewStatus {
			return authenticationv1.TokenReviewStatus{
				Authenticated: true,
				Audiences:     spec.Audiences,
				User: authenticationv1.UserInfo{
					Username: "system:serviceaccount:longhorn-system:viewer",
					UID:      "6f1d3c2a-0d5b-4a7e-9a55-1c2b3d4e5f60",
					Groups:   []string{"system:serviceaccounts", "system:authenticated"},
					Extra: map[string]authenticationv1.ExtraValue{
						"authentication.kubernetes.io/pod-name":       {"viewer-0"},
						"authentication.kubernetes.io/credential-id":  {"JTI=5a0c"},
						"example.org/tenants":                         {"blue", "green"},
						"authentication.kubernetes.io/node-name":      {"node-1"},
						"authentication.kubernetes.io/pod-uid":        {"0b8f"},
						"authentication.kubernetes.io/node-uid":       {"77aa"},
						"authentication.kubernetes.io/unused-example": nil,
					},
				},
			}
		},
	}
	env := newScriptedKubeAuthTestEnv(t, kube, reviewTestTimeout)

	rec := env.do("GET", nodeItemPath, "some-token", "")

	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	reviews := kube.accessReviewSpecs()
	require.Len(t, reviews, 1)
	assert.Equal(t, "system:serviceaccount:longhorn-system:viewer", reviews[0].User)
	assert.Equal(t, "6f1d3c2a-0d5b-4a7e-9a55-1c2b3d4e5f60", reviews[0].UID)
	assert.Equal(t, []string{"system:serviceaccounts", "system:authenticated"}, reviews[0].Groups)
	assert.Equal(t, authorizationv1.ExtraValue{"viewer-0"}, reviews[0].Extra["authentication.kubernetes.io/pod-name"])
	assert.Equal(t, authorizationv1.ExtraValue{"blue", "green"}, reviews[0].Extra["example.org/tenants"])
	assert.Len(t, reviews[0].Extra, 7)
	require.NotNil(t, reviews[0].ResourceAttributes)
	assert.Equal(t, authorizationv1.ResourceAttributes{
		Namespace: authTestNamespace,
		Verb:      "get",
		Group:     "longhorn.io",
		Version:   "*",
		Resource:  "nodes",
		Name:      authTestNode,
	}, *reviews[0].ResourceAttributes)
	assert.Nil(t, reviews[0].NonResourceAttributes)
}

func TestKubeAuthMergesConcurrentReviewsOfOneToken(t *testing.T) {
	const callers = 8

	kube := newHoldingKubeAPIServer(tokenReviewPath, "list")
	env := newScriptedKubeAuthTestEnv(t, kube, reviewTestTimeout)

	codes := make(chan int, callers)
	for range callers {
		go func() {
			codes <- env.do("GET", nodeListPath, "some-token", "").Code
		}()
	}
	require.Eventually(t, func() bool { return len(kube.tokenReviewSpecs()) > 0 },
		5*time.Second, 5*time.Millisecond, "no token review arrived")
	// Give the other callers the time to start a review of their own.
	time.Sleep(200 * time.Millisecond)
	kube.release()

	for range callers {
		assert.Equal(t, http.StatusOK, <-codes)
	}
	assert.Len(t, kube.tokenReviewSpecs(), 1)
}

func TestKubeAuthDoesNotCacheFailedReviews(t *testing.T) {
	testCases := []struct {
		name        string
		failingPath string
	}{
		{name: "token review", failingPath: tokenReviewPath},
		{name: "access review", failingPath: subjectAccessReviewURL},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			kube := &scriptedKubeAPIServer{allowedVerbs: []string{"list"}}
			// One second is enough for a failed review and too short for its
			// retries, which keeps the test fast.
			env := newScriptedKubeAuthTestEnv(t, kube, time.Second)

			kube.fail(tc.failingPath)
			rec := env.do("GET", nodeListPath, "some-token", "")
			assert.Equal(t, http.StatusServiceUnavailable, rec.Code, rec.Body.String())

			kube.fail("")
			rec = env.do("GET", nodeListPath, "some-token", "")
			assert.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		})
	}
}

func TestKubeAuthCachesDenials(t *testing.T) {
	kube := &scriptedKubeAPIServer{}
	env := newScriptedKubeAuthTestEnv(t, kube, reviewTestTimeout)

	for range 3 {
		rec := env.do("GET", nodeListPath, "some-token", "")
		assert.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
	}

	assert.Len(t, kube.accessReviewSpecs(), 1)
}

func TestKubeAuthBoundsReviewsThatAreNotAnswered(t *testing.T) {
	for _, path := range []string{tokenReviewPath, subjectAccessReviewURL} {
		t.Run(path, func(t *testing.T) {
			kube := newHoldingKubeAPIServer(path, "list")
			env := newScriptedKubeAuthTestEnv(t, kube, 300*time.Millisecond)

			start := time.Now()
			rec := env.do("GET", nodeListPath, "some-token", "")

			assert.Equal(t, http.StatusServiceUnavailable, rec.Code, rec.Body.String())
			assert.Less(t, time.Since(start), 5*time.Second)
		})
	}
}

// The API server lists the group of all authenticated callers itself. An
// answer without it must not cost the caller the permissions of that group.
func TestKubeAuthPutsCallerInGroupOfAuthenticatedCallers(t *testing.T) {
	kube := &scriptedKubeAPIServer{
		allowedVerbs: []string{"list"},
		reviewToken: func(spec authenticationv1.TokenReviewSpec) authenticationv1.TokenReviewStatus {
			return authenticationv1.TokenReviewStatus{
				Authenticated: true,
				Audiences:     spec.Audiences,
				User:          authenticationv1.UserInfo{Username: "alice", Groups: []string{"storage-admins"}},
			}
		},
	}
	env := newScriptedKubeAuthTestEnv(t, kube, reviewTestTimeout)

	rec := env.do("GET", nodeListPath, "some-token", "")

	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	reviews := kube.accessReviewSpecs()
	require.Len(t, reviews, 1)
	assert.Equal(t, []string{"storage-admins", "system:authenticated"}, reviews[0].Groups)
}

// An answer that both allows and denies is no verdict.
func TestKubeAuthFailsClosedOnContradictoryAccessReview(t *testing.T) {
	kube := &scriptedKubeAPIServer{
		reviewAccess: func(authorizationv1.SubjectAccessReviewSpec) authorizationv1.SubjectAccessReviewStatus {
			return authorizationv1.SubjectAccessReviewStatus{Allowed: true, Denied: true}
		},
	}
	env := newScriptedKubeAuthTestEnv(t, kube, reviewTestTimeout)

	rec := env.do("PUT", nodeItemPath, "some-token", disableSchedulingBody)

	assert.Equal(t, http.StatusServiceUnavailable, rec.Code, rec.Body.String())
	assert.True(t, env.nodeAllowsScheduling(t), "the update handler must not run")
}

// A token is read from the Authorization header only, also on a websocket
// upgrade.
func TestKubeAuthIgnoresTokenInWebsocketProtocol(t *testing.T) {
	kube := &scriptedKubeAPIServer{allowedVerbs: []string{"list", "watch"}}
	env := newScriptedKubeAuthTestEnv(t, kube, reviewTestTimeout)

	for _, path := range []string{nodeListPath, "/v1/ws/nodes"} {
		req := httptest.NewRequest("GET", path, nil)
		req.Header.Set("Connection", "Upgrade")
		req.Header.Set("Upgrade", "websocket")
		req.Header.Set("Sec-WebSocket-Protocol",
			"base64url.bearer.authorization.k8s.io."+base64.RawURLEncoding.EncodeToString([]byte("some-token"))+", v4.channel.k8s.io")
		rec := httptest.NewRecorder()
		env.router.ServeHTTP(rec, req)

		assert.Equal(t, http.StatusUnauthorized, rec.Code, path)
	}
	assert.Empty(t, kube.tokenReviewSpecs(), "the token must not be reviewed")
}

// A token for the audience of the Kubernetes API server is first reviewed for
// the Longhorn audience. That rejection is remembered, a rejection of the
// token itself is not.
func TestKubeAuthCachesAudienceRejections(t *testing.T) {
	kube := &fakeKubeAPIServer{allowedVerbs: []string{"list"}}
	env, _ := newKubeAuthTestEnv(t, AuthModeEnforced, kube)

	for range 3 {
		assert.Equal(t, http.StatusOK, env.do("GET", nodeListPath, kubeTokenDefault, "").Code)
	}
	assert.Equal(t, 2, kube.callCount(tokenReviewPath), "one review for each audience")

	for range 3 {
		assert.Equal(t, http.StatusUnauthorized, env.do("GET", nodeListPath, "garbage", "").Code)
	}
	assert.Equal(t, 2+4, kube.callCount(tokenReviewPath), "one review for the Longhorn audience, three for the other")
}
