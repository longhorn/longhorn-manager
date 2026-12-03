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
