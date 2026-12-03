package api

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"slices"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/gorilla/mux"
	"github.com/sirupsen/logrus"

	"k8s.io/apiserver/pkg/authentication/authenticator"
	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/apiserver/pkg/authorization/authorizer"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	utilerrors "k8s.io/apimachinery/pkg/util/errors"

	"github.com/longhorn/longhorn-manager/types"
)

// AuthMode selects what the REST API does with the caller's Kubernetes
// identity. It is a start-up argument and not a Setting, because Settings are
// writable through the API it protects.
type AuthMode string

const (
	// AuthModeDisabled serves every request without looking at the caller.
	AuthModeDisabled AuthMode = "disabled"
	// AuthModeAudit runs the same checks as AuthModeEnforced and logs the
	// verdict, but never blocks a request.
	AuthModeAudit AuthMode = "audit"
	// AuthModeEnforced rejects callers that are not authenticated or lack the
	// permission a route declares.
	AuthModeEnforced AuthMode = "enforced"
)

func ParseAuthMode(value string) (AuthMode, error) {
	switch mode := AuthMode(value); mode {
	case AuthModeDisabled, AuthModeAudit, AuthModeEnforced:
		return mode, nil
	}
	return "", errors.Errorf("invalid API auth mode %q, must be one of %q, %q, %q",
		value, AuthModeDisabled, AuthModeAudit, AuthModeEnforced)
}

// openRoutes are served without authentication and without a permission
// declaration in every mode, keyed like the declared routes: the API root and
// version documents that Longhorn components probe for readiness, and the
// metrics endpoint.
var openRoutes = []string{
	"GET /",
	"GET /metrics",
	"GET /v1",
}

// authReviewTimeout is the time the Kubernetes API server gets to answer a
// token review or an access review before the request fails closed.
const authReviewTimeout = 10 * time.Second

const (
	authVerdictAllow = "allow"
	authVerdictDeny  = "deny"
	authVerdictError = "error"

	authCheckAuthentication = "authentication"
)

// Auth authenticates REST API callers with their Kubernetes bearer token and
// authorizes them against the permissions the routes declare.
type Auth struct {
	mode      AuthMode
	namespace string
	authn     authenticator.Request
	authz     authorizer.UnconditionalAuthorizer
	logger    logrus.FieldLogger
	records   *decisionRecorder

	// accessReviewTimeout bounds one permission check, retries included.
	accessReviewTimeout time.Duration
}

// NewAuth returns an Auth that asks authn who the caller is and authz what
// the caller may do. namespace is the Longhorn namespace. Neither authn nor
// authz is used in AuthModeDisabled.
func NewAuth(mode AuthMode, namespace string, authn authenticator.Request, authz authorizer.UnconditionalAuthorizer, logger logrus.FieldLogger) *Auth {
	return &Auth{
		mode:      mode,
		namespace: namespace,
		authn:     authn,
		authz:     authz,
		logger:    logger,
		records:   newDecisionRecorder(logger),

		accessReviewTimeout: authReviewTimeout,
	}
}

type authUserKey struct{}

// UserFromContext returns the authenticated caller of the request, if any.
func UserFromContext(ctx context.Context) (user.Info, bool) {
	caller, ok := ctx.Value(authUserKey{}).(user.Info)
	return caller, ok
}

// Middleware authenticates every request that is not for an open route and
// stores the caller in the request context.
func (a *Auth) Middleware(next http.Handler) http.Handler {
	if a.mode == AuthModeDisabled {
		return next
	}
	return http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		route := routeOf(req)
		if slices.Contains(openRoutes, route) {
			next.ServeHTTP(rw, req)
			return
		}

		// Only a manager in disabled mode sets it, and the records would show
		// what a client sets.
		req.Header.Del(headerForwardedBy)

		caller, failure := a.authenticate(req)
		if failure != nil {
			d := authDecision{req: req, route: route, check: authCheckAuthentication, verdict: failure.verdict, reason: failure.reason}
			if !a.refuse(rw, d, failure.status, failure.message) {
				next.ServeHTTP(rw, req)
			}
			return
		}
		next.ServeHTTP(rw, req.WithContext(context.WithValue(req.Context(), authUserKey{}, caller)))
	})
}

type authFailure struct {
	status  int
	message string
	verdict string
	reason  string
}

// authenticate asks for the dedicated Longhorn audience first and then for
// the audience of the Kubernetes API server itself, so that both a projected
// token and a plain "kubectl create token" are accepted. The audiences have
// to travel in the request context, or the token review does not carry them.
func (a *Auth) authenticate(req *http.Request) (user.Info, *authFailure) {
	var rejection error
	for _, audiences := range []authenticator.Audiences{{types.LonghornAPIAudience}, nil} {
		ctx := req.Context()
		if audiences != nil {
			ctx = authenticator.WithAudiences(ctx, audiences)
		}
		// The authenticator removes the token from the headers of the request
		// once it accepts it.
		resp, ok, err := a.authn.AuthenticateRequest(req.WithContext(ctx))
		if ok {
			return resp.User, nil
		}
		if isKubeUnavailable(err) {
			return nil, &authFailure{
				status:  http.StatusServiceUnavailable,
				message: "cannot verify the bearer token: the token review by the Kubernetes API server failed",
				verdict: authVerdictError,
				reason:  err.Error(),
			}
		}
		rejection = err
	}

	failure := &authFailure{
		status:  http.StatusUnauthorized,
		message: "missing bearer token",
		verdict: authVerdictDeny,
		reason:  "no bearer token",
	}
	if rejection != nil {
		failure.message = "invalid bearer token"
		failure.reason = rejection.Error()
	}
	return nil, failure
}

// isKubeUnavailable tells a review that could not be made from a token that
// was reviewed and rejected. The authenticator reports a rejected token as a
// plain error built from the review status, while a failed review call
// surfaces the client error: an API status or a network error.
func isKubeUnavailable(err error) bool {
	if err == nil {
		return false
	}
	if aggregate, ok := err.(utilerrors.Aggregate); ok {
		return slices.ContainsFunc(aggregate.Errors(), isKubeUnavailable)
	}
	var (
		apiStatus apierrors.APIStatus
		netErr    net.Error
	)
	return errors.As(err, &apiStatus) || errors.As(err, &netErr) ||
		errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)
}

// authDecision is one verdict on a request, as it is logged.
type authDecision struct {
	req     *http.Request
	route   string
	caller  user.Info
	check   string
	verdict string
	reason  string
}

// refuse logs a verdict against the request and reports whether the request
// stops there. Only enforced mode stops it, after writing the response; in
// audit mode the request goes on.
func (a *Auth) refuse(rw http.ResponseWriter, d authDecision, status int, message string) bool {
	a.logDecision(d)
	return a.stop(rw, status, message)
}

// stop is refuse for a verdict that has been logged already.
func (a *Auth) stop(rw http.ResponseWriter, status int, message string) bool {
	if a.mode != AuthModeEnforced {
		return false
	}
	writeAuthError(rw, status, message)
	return true
}

func (a *Auth) logDecision(d authDecision) {
	a.records.record(a.mode, d)
}

// RunDecisionSummaries logs a summary of the repeated decisions once per
// window until ctx is done. It does nothing in AuthModeDisabled.
func (a *Auth) RunDecisionSummaries(ctx context.Context) {
	if a.mode == AuthModeDisabled {
		return
	}
	a.records.run(ctx)
}

// FlushDecisionSummaries logs the summary of every decision repeated since
// the last summary. Call it when the server stops.
func (a *Auth) FlushDecisionSummaries() {
	a.records.flush(decisionFlushShutdown)
}

// routeOf identifies the matched route by the key its declaration is
// registered under. This and muxRouteKey are the only places where
// authentication depends on the router library.
func routeOf(req *http.Request) string {
	route := mux.CurrentRoute(req)
	if route == nil {
		return routeKey(req.Method, req.URL.Path, "")
	}
	return muxRouteKey(route)
}

type authErrorBody struct {
	Type    string `json:"type"`
	Status  int    `json:"status"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

// writeAuthError writes the error in the shape of the API's error resource.
// It cannot use the API context, which does not exist yet when the middleware
// runs.
func writeAuthError(rw http.ResponseWriter, status int, message string) {
	if status == http.StatusUnauthorized {
		rw.Header().Set("WWW-Authenticate", "Bearer")
	}
	rw.Header().Set("Content-Type", "application/json")
	rw.WriteHeader(status)
	body := authErrorBody{Type: "error", Status: status, Code: http.StatusText(status), Message: message}
	if err := json.NewEncoder(rw).Encode(body); err != nil {
		logrus.WithError(err).Warn("Failed to write the API auth error response")
	}
}
