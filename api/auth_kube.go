package api

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"runtime/debug"
	"slices"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"
	"golang.org/x/sync/singleflight"

	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apiserver/pkg/authentication/authenticator"
	"k8s.io/apiserver/pkg/authentication/request/bearertoken"
	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/apiserver/pkg/authorization/authorizer"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilcache "k8s.io/apimachinery/pkg/util/cache"
	utilnet "k8s.io/apimachinery/pkg/util/net"
	authenticationv1client "k8s.io/client-go/kubernetes/typed/authentication/v1"
	authorizationv1client "k8s.io/client-go/kubernetes/typed/authorization/v1"
)

const (
	// Every uncached request costs a TokenReview and a SubjectAccessReview.
	// The client-go defaults (5 QPS, burst 10) throttle after a handful of
	// them, so use the limits the Kubernetes API server library uses for its
	// own delegated authentication.
	authKubeAPIQPS   = 200
	authKubeAPIBurst = 400

	authReviewCacheTTL = 10 * time.Second
)

// authReviewBackoff spaces the attempts of a review call that fails with a
// transient error.
var authReviewBackoff = wait.Backoff{
	Duration: 500 * time.Millisecond,
	Factor:   1.5,
	Jitter:   0.2,
	Steps:    5,
}

// NewKubeAuth returns an Auth that delegates authentication (TokenReview) and
// authorization (SubjectAccessReview) to the Kubernetes API server, which
// requires the system:auth-delegator ClusterRole. Verdicts are cached, so a
// revoked token or permission stays valid for the cache lifetime.
func NewKubeAuth(mode AuthMode, namespace string, config *rest.Config, logger logrus.FieldLogger) (*Auth, error) {
	return newKubeAuth(mode, namespace, config, logger, authReviewTimeout)
}

// newKubeAuth gives every review reviewTimeout, retries included.
func newKubeAuth(mode AuthMode, namespace string, config *rest.Config, logger logrus.FieldLogger, reviewTimeout time.Duration) (*Auth, error) {
	if mode == AuthModeDisabled {
		return NewAuth(mode, namespace, nil, nil, logger), nil
	}

	config = rest.CopyConfig(config)
	config.QPS = authKubeAPIQPS
	config.Burst = authKubeAPIBurst
	config.Timeout = reviewTimeout

	kubeClient, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, errors.Wrap(err, "failed to create the client for API auth reviews")
	}

	tokens := &tokenReviewer{
		client:  kubeClient.AuthenticationV1().TokenReviews(),
		timeout: reviewTimeout,
	}
	// The request authenticator reads the token from the Authorization header
	// only.
	authn := bearertoken.New(newTokenCache(tokens, authReviewCacheTTL, logger))

	authz := &accessReviewer{
		client:   kubeClient.AuthorizationV1().SubjectAccessReviews(),
		verdicts: utilcache.NewExpiring(),
	}

	auth := NewAuth(mode, namespace, authn, authz, logger)
	auth.accessReviewTimeout = reviewTimeout
	return auth, nil
}

// tokenCache remembers the answers of a token authenticator for ttl. A review
// that fails is not remembered.
type tokenCache struct {
	reviewer authenticator.Token
	ttl      time.Duration
	logger   logrus.FieldLogger
	// hashKey keys the HMAC of the cache keys, so that no token is kept and
	// no key can be computed outside this process.
	hashKey []byte
	answers *utilcache.Expiring
	reviews singleflight.Group
}

type tokenAnswer struct {
	resp *authenticator.Response
	ok   bool
	err  error
}

func newTokenCache(reviewer authenticator.Token, ttl time.Duration, logger logrus.FieldLogger) *tokenCache {
	return &tokenCache{
		reviewer: reviewer,
		ttl:      ttl,
		logger:   logger,
		hashKey:  []byte(rand.Text()),
		answers:  utilcache.NewExpiring(),
	}
}

// AuthenticateToken merges concurrent reviews of one token for the same
// audiences into one review. The review gets only the audiences from the
// context of the caller that started it, so a caller that goes away does not
// fail the others; the reviewer bounds it in time.
func (c *tokenCache) AuthenticateToken(ctx context.Context, token string) (*authenticator.Response, bool, error) {
	audiences, limited := authenticator.AudiencesFrom(ctx)
	key := c.keyOf(token, audiences)
	if cached, ok := c.answers.Get(key); ok {
		answer := cached.(tokenAnswer)
		return answer.resp, answer.ok, nil
	}

	review := c.reviews.DoChan(key, func() (result any, _ error) {
		// A review that ended while this one waited to start has the answer.
		if cached, ok := c.answers.Get(key); ok {
			return cached, nil
		}
		// The review runs outside the request, where a panic would end the
		// process.
		defer func() {
			if r := recover(); r != nil {
				c.logger.Errorf("The token review panicked: %v\n%s", r, debug.Stack())
				result = tokenAnswer{err: errors.Newf("the token review failed unexpectedly: %v", r)}
			}
		}()
		reviewCtx := context.Background()
		if limited {
			reviewCtx = authenticator.WithAudiences(reviewCtx, audiences)
		}
		resp, ok, err := c.reviewer.AuthenticateToken(reviewCtx, token)
		answer := tokenAnswer{resp: resp, ok: ok, err: err}
		if err == nil {
			c.answers.Set(key, answer, c.ttl)
		}
		return answer, nil
	})
	select {
	case result := <-review:
		answer := result.Val.(tokenAnswer)
		return answer.resp, answer.ok, answer.err
	case <-ctx.Done():
		return nil, false, ctx.Err()
	}
}

// keyOf hashes the token and the audiences, each with its length in front,
// so that no two different inputs give the same bytes to hash.
func (c *tokenCache) keyOf(token string, audiences authenticator.Audiences) string {
	input := appendLengthPrefixed(nil, token)
	input = binary.BigEndian.AppendUint32(input, uint32(len(audiences)))
	for _, audience := range audiences {
		input = appendLengthPrefixed(input, audience)
	}
	h := hmac.New(sha256.New, c.hashKey)
	// The Write of a hash never returns an error.
	_, _ = h.Write(input)
	return string(h.Sum(nil))
}

func appendLengthPrefixed(b []byte, s string) []byte {
	return append(binary.BigEndian.AppendUint32(b, uint32(len(s))), s...)
}

// tokenReviewer asks the Kubernetes API server who the bearer of a token is.
type tokenReviewer struct {
	client  authenticationv1client.TokenReviewInterface
	timeout time.Duration
}

// AuthenticateToken reports a token the API server rejects as not
// authenticated, with the reason of the API server as the error, and a review
// that could not be made as the error of the call.
func (r *tokenReviewer) AuthenticateToken(ctx context.Context, token string) (*authenticator.Response, bool, error) {
	requested, limited := authenticator.AudiencesFrom(ctx)
	review := &authenticationv1.TokenReview{
		Spec: authenticationv1.TokenReviewSpec{
			Token:     token,
			Audiences: requested,
		},
	}

	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()

	var answer *authenticationv1.TokenReview
	if err := retryReview(ctx, func() (err error) {
		answer, err = r.client.Create(ctx, review, metav1.CreateOptions{})
		return err
	}); err != nil {
		return nil, false, errors.Wrap(err, "failed to review the token")
	}
	status := answer.Status

	// The token is valid for a requested audience only when the answer lists
	// that audience. An answer without audiences, as an API server that
	// ignores the requested ones gives, is not taken as valid for them.
	var audiences authenticator.Audiences
	if limited {
		audiences = requested.Intersect(status.Audiences)
		if len(audiences) == 0 {
			return nil, false, nil
		}
	}

	if !status.Authenticated {
		if status.Error != "" {
			return nil, false, errors.New(status.Error)
		}
		return nil, false, nil
	}

	var extra map[string][]string
	if status.User.Extra != nil {
		extra = make(map[string][]string, len(status.User.Extra))
		for key, values := range status.User.Extra {
			extra[key] = values
		}
	}
	// Every authenticated caller is in this group, whether or not the answer
	// says so.
	groups := status.User.Groups
	if !slices.Contains(groups, user.AllAuthenticated) {
		groups = append(slices.Clone(groups), user.AllAuthenticated)
	}
	return &authenticator.Response{
		Audiences: audiences,
		User: &user.DefaultInfo{
			Name:   status.User.Username,
			UID:    status.User.UID,
			Groups: groups,
			Extra:  extra,
		},
	}, true, nil
}

// accessReviewer asks the Kubernetes API server whether a caller holds a
// permission, and remembers the answers for authReviewCacheTTL.
type accessReviewer struct {
	client   authorizationv1client.SubjectAccessReviewInterface
	verdicts *utilcache.Expiring
}

// Authorize is bounded in time by the context of its caller.
func (r *accessReviewer) Authorize(ctx context.Context, attrs authorizer.Attributes) (authorizer.Decision, string, error) {
	review := &authorizationv1.SubjectAccessReview{Spec: accessReviewSpecOf(attrs)}

	// The spec holds the identity of the caller and no credential. The
	// encoding has to be the same for equal specs: encoding/json sorts the
	// keys of the extra fields.
	key, err := json.Marshal(review.Spec)
	if err != nil {
		return authorizer.DecisionNoOpinion, "", errors.Wrap(err, "failed to build the cache key of the access review")
	}

	var status authorizationv1.SubjectAccessReviewStatus
	if cached, ok := r.verdicts.Get(string(key)); ok {
		status = cached.(authorizationv1.SubjectAccessReviewStatus)
	} else {
		var answer *authorizationv1.SubjectAccessReview
		if err := retryReview(ctx, func() (err error) {
			answer, err = r.client.Create(ctx, review, metav1.CreateOptions{})
			return err
		}); err != nil {
			return authorizer.DecisionNoOpinion, "", errors.Wrap(err, "failed to review the access")
		}
		status = answer.Status
		r.verdicts.Set(string(key), status, authReviewCacheTTL)
	}

	switch {
	case status.Denied && status.Allowed:
		return authorizer.DecisionDeny, status.Reason, errors.New("the access review answered with both allow and deny")
	case status.Denied:
		return authorizer.DecisionDeny, status.Reason, nil
	case status.Allowed:
		return authorizer.DecisionAllow, status.Reason, nil
	}
	return authorizer.DecisionNoOpinion, status.Reason, nil
}

func accessReviewSpecOf(attrs authorizer.Attributes) authorizationv1.SubjectAccessReviewSpec {
	spec := authorizationv1.SubjectAccessReviewSpec{}
	if caller := attrs.GetUser(); caller != nil {
		spec.User = caller.GetName()
		spec.UID = caller.GetUID()
		spec.Groups = caller.GetGroups()
		if extra := caller.GetExtra(); extra != nil {
			spec.Extra = make(map[string]authorizationv1.ExtraValue, len(extra))
			for key, values := range extra {
				spec.Extra[key] = values
			}
		}
	}
	if !attrs.IsResourceRequest() {
		spec.NonResourceAttributes = &authorizationv1.NonResourceAttributes{
			Path: attrs.GetPath(),
			Verb: attrs.GetVerb(),
		}
		return spec
	}
	spec.ResourceAttributes = &authorizationv1.ResourceAttributes{
		Namespace:   attrs.GetNamespace(),
		Verb:        attrs.GetVerb(),
		Group:       attrs.GetAPIGroup(),
		Version:     attrs.GetAPIVersion(),
		Resource:    attrs.GetResource(),
		Subresource: attrs.GetSubresource(),
		Name:        attrs.GetName(),
	}
	return spec
}

// retryReview makes a review call again while it fails with a transient
// error, until ctx ends or authReviewBackoff is used up. It returns the error
// of the last attempt, so that the caller sees why the review failed.
func retryReview(ctx context.Context, review func() error) error {
	backoff := authReviewBackoff
	for {
		err := review()
		if err == nil || !isTransientReviewError(err) || backoff.Steps <= 1 {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(backoff.Step()):
		}
	}
}

func isTransientReviewError(err error) bool {
	if utilnet.IsConnectionReset(err) || utilnet.IsHTTP2ConnectionLost(err) ||
		apierrors.IsInternalError(err) || apierrors.IsTimeout(err) || apierrors.IsTooManyRequests(err) {
		return true
	}
	_, delay := apierrors.SuggestsClientDelay(err)
	return delay
}
