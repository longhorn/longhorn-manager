package api

import (
	"context"
	"encoding/json"
	"fmt"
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

	lhgroup "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn"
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
	authCheckDeclaration    = "declaration"
	// authCheckInput is the step that works out the checks which depend on
	// the request input.
	authCheckInput = "input"
	// authCheckInputRule is the condition a route sets on its request input.
	authCheckInputRule = "input rule"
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
	// forwarding is set by DelegateForwarding.
	forwarding *forwardingIdentity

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

const headerAuthorization = "Authorization"

// dropCallerCredential removes the caller's credential from a request that is
// about to be forwarded to a data-plane pod, which must never see it.
func dropCallerCredential(req *http.Request) {
	req.Header.Del(headerAuthorization)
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

		state := &authRequest{auth: a}
		req = withAuthRequest(req, state)

		// A delegation is read once and never passed on: the request is
		// either trusted as delegated here, or checked as any other.
		claimed := delegationHeadersOf(req)
		encoded := req.Header.Get(headerDelegation)
		dropDelegationHeaders(req)
		// Only a manager in disabled mode sets it, and the records would show
		// what a client sets.
		req.Header.Del(headerForwardedBy)

		caller, failure := a.authenticate(req)
		if len(claimed) > 0 {
			trusted, distrust := a.acceptDelegation(caller, encoded)
			if trusted != nil {
				state.mu.Lock()
				state.delegated = trusted
				state.mu.Unlock()
				ctx := req.Context()
				if original := trusted.claim.originalCaller(); original != nil {
					ctx = context.WithValue(ctx, authUserKey{}, original)
				}
				next.ServeHTTP(rw, req.WithContext(ctx))
				return
			}
			a.logDecision(authDecision{req: req, route: route, caller: caller, check: authCheckDelegation,
				verdict: authVerdictUntrusted, reason: distrust, headers: claimed})
		}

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

// check is one Kubernetes permission a route requires of its caller. Unless
// it says otherwise, its namespace is the Longhorn namespace, so that a
// RoleBinding there is sufficient.
type check struct {
	verb     string
	group    string
	resource string
	// nameVar is the URL variable holding the object name. It is empty for
	// checks on a whole collection.
	nameVar string

	// clusterScoped is set for a resource that has no namespace.
	clusterScoped bool
	// inNamespace is set when namespace replaces the Longhorn namespace. An
	// empty namespace then stands for every namespace.
	inNamespace bool
	namespace   string
	// name is the object name of a check that an input callback returns.
	name string

	// namespaceFrom, nameFrom, and condition describe a check that is
	// declared for an input callback: where the callback takes the namespace
	// and the name from, and when it asks for the check at all. They are
	// documentation and never evaluated.
	namespaceFrom string
	nameFrom      string
	condition     string
}

// checks is the permission declaration of a route: the caller needs all of
// them.
type checks []check

func list(resource string) check {
	return check{verb: "list", group: lhgroup.GroupName, resource: resource}
}

func get(resource string) check {
	return check{verb: "get", group: lhgroup.GroupName, resource: resource}
}

func watch(resource string) check {
	return check{verb: "watch", group: lhgroup.GroupName, resource: resource}
}

// create never names its object: RBAC cannot limit creation by name.
func create(resource string) check {
	return check{verb: "create", group: lhgroup.GroupName, resource: resource}
}

func update(resource string) check {
	return check{verb: "update", group: lhgroup.GroupName, resource: resource}
}

func del(resource string) check {
	return check{verb: "delete", group: lhgroup.GroupName, resource: resource}
}

// InCoreGroup moves the check from the Longhorn API group to the core group
// of Kubernetes.
func (c check) InCoreGroup() check {
	c.group = ""
	return c
}

// NameFromURL limits the check to the object named by a URL variable.
func (c check) NameFromURL(variable string) check {
	c.nameVar = variable
	return c
}

// ClusterScoped marks the resource of the check as one without a namespace.
func (c check) ClusterScoped() check {
	c.clusterScoped = true
	return c
}

// InNamespace moves the check to a namespace an input callback has resolved.
// An empty namespace asks for the permission in every namespace.
func (c check) InNamespace(namespace string) check {
	c.inNamespace = true
	c.namespace = namespace
	return c
}

// Named limits the check to the object an input callback has resolved. An
// empty name asks for the permission on every object.
func (c check) Named(name string) check {
	c.name = name
	return c
}

// NamespaceFrom documents where the input callback of the route takes the
// namespace of the check from.
func (c check) NamespaceFrom(source string) check {
	c.namespaceFrom = source
	return c
}

// NameFrom documents where the input callback of the route takes the object
// name of the check from.
func (c check) NameFrom(source string) check {
	c.nameFrom = source
	return c
}

// When documents the condition under which the input callback of the route
// asks for the check. Without it the callback always does.
func (c check) When(condition string) check {
	c.condition = condition
	return c
}

// sameKind reports whether both checks ask for the same verb on the same
// resource, whatever the object.
func (c check) sameKind(other check) bool {
	return c.verb == other.verb && c.group == other.group && c.resource == other.resource &&
		c.clusterScoped == other.clusterScoped
}

// resolvedCheck is a check with the object of the current request filled in.
type resolvedCheck struct {
	check
	namespace string
	name      string
}

func (c resolvedCheck) String() string {
	s := c.verb + " " + c.resource
	if c.group != "" {
		s += "." + c.group
	}
	if c.name != "" {
		s += fmt.Sprintf(" %q", c.name)
	}
	switch {
	case c.clusterScoped:
		return s
	case c.namespace == "":
		return s + " in every namespace"
	}
	return s + fmt.Sprintf(" in namespace %q", c.namespace)
}

func (c resolvedCheck) attributes(caller user.Info) authorizer.Attributes {
	return authorizer.AttributesRecord{
		User:            caller,
		Verb:            c.verb,
		Namespace:       c.namespace,
		APIGroup:        c.group,
		APIVersion:      "*",
		Resource:        c.resource,
		Name:            c.name,
		ResourceRequest: true,
	}
}

// resolve fills in the object of the request.
func (a *Auth) resolve(req *http.Request, c check) resolvedCheck {
	resolved := resolvedCheck{check: c, name: c.name}
	switch {
	case c.clusterScoped:
	case c.inNamespace:
		resolved.namespace = c.namespace
	default:
		resolved.namespace = a.namespace
	}
	if c.nameVar != "" {
		resolved.name = mux.Vars(req)[c.nameVar]
	}
	return resolved
}

// guard returns a handler that runs h only when the caller holds every
// permission the route declares.
func (a *Auth) guard(declaration *routeDeclaration, h HandleFuncWithError) HandleFuncWithError {
	return func(rw http.ResponseWriter, req *http.Request) error {
		if !a.authorize(rw, req, declaration) {
			return nil
		}
		return h(rw, req)
	}
}

// requireDeclaration refuses every request whose route neither declares its
// permissions nor is an open route, so that a route registered without a
// declaration is not served by omission.
func (a *Auth) requireDeclaration(registry *routeRegistry) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		if a.mode == AuthModeDisabled {
			return next
		}
		return http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
			declaration, route := registry.find(req)
			if declaration != nil || slices.Contains(openRoutes, route) {
				next.ServeHTTP(rw, req)
				return
			}

			caller, _ := UserFromContext(req.Context())
			d := authDecision{req: req, route: route, caller: caller, check: authCheckDeclaration, verdict: authVerdictDeny, reason: "the route declares no permission"}
			if !a.refuse(rw, d, http.StatusForbidden, undeclaredRouteMessage) {
				next.ServeHTTP(rw, req)
			}
		})
	}
}

const undeclaredRouteMessage = "the route declares no permission and is not served"

// authorize reports whether the handler may run. When it returns false, the
// response has been written.
func (a *Auth) authorize(rw http.ResponseWriter, req *http.Request, declaration *routeDeclaration) bool {
	if a.mode == AuthModeDisabled {
		return true
	}
	if trusted := authRequestOf(req).delegation(); trusted != nil {
		return a.applyDelegation(rw, req, trusted)
	}

	if declaration == nil {
		// requireDeclaration has logged the decision, and refused the request
		// in enforced mode. Refusing here as well keeps the handler closed
		// should the router be built without it.
		return !a.stop(rw, http.StatusForbidden, undeclaredRouteMessage)
	}

	caller, ok := UserFromContext(req.Context())
	if !ok {
		// The middleware has logged the failed authentication. In audit mode
		// the request goes on without an identity, so there is nobody to
		// authorize.
		return !a.stop(rw, http.StatusUnauthorized, "missing bearer token")
	}

	return a.allowed(rw, req, declaration, caller, declaration.required)
}

// authorizeInput reports whether the handler may run with the request input
// it was given. resolve returns the checks that depend on that input; each
// must be of a kind the route declares for its input, so that the declaration
// stays the complete list of what the route may ask for. When it returns
// false without an error, the response has been written.
func (a *Auth) authorizeInput(rw http.ResponseWriter, req *http.Request, declaration *routeDeclaration, resolve func() (checks, error)) (bool, error) {
	caller, ok := a.inputCaller(req)
	if !ok {
		return true, nil
	}
	required, err := resolve()
	if err == nil {
		for _, c := range required {
			if !slices.ContainsFunc(declaration.fromInput, c.sameKind) {
				err = errors.Errorf("BUG: the route %v asks for %v, which it does not declare", declaration.key(), a.resolve(req, c))
				break
			}
		}
	}
	if err != nil {
		err = a.fail(authDecision{req: req, route: declaration.key(), caller: caller, check: authCheckInput}, err)
		return err == nil, err
	}
	return a.allowed(rw, req, declaration, caller, required), nil
}

// inputRuleHolds reports whether the handler may run with the request input
// it was given, as far as the condition the route sets on that input goes.
// verify returns why the input is refused, or nothing. It runs after every
// check has passed. When inputRuleHolds returns false without an error, the
// response has been written.
func (a *Auth) inputRuleHolds(rw http.ResponseWriter, req *http.Request, declaration *routeDeclaration, verify func() (string, error)) (bool, error) {
	caller, ok := a.inputCaller(req)
	if !ok {
		return true, nil
	}

	d := authDecision{req: req, route: declaration.key(), caller: caller, check: authCheckInputRule + ": " + declaration.inputRule}
	refusal, err := verify()
	switch {
	case err != nil:
		err = a.fail(d, err)
		return err == nil, err
	case refusal != "":
		d.verdict, d.reason = authVerdictDeny, refusal
		return !a.refuse(rw, d, http.StatusForbidden, refusal), nil
	}
	d.verdict = authVerdictAllow
	a.logDecision(d)
	return true, nil
}

// inputCaller returns the caller whose request input is to be authorized. It
// returns false when there is nothing to authorize: in disabled mode, for a
// delegated request, whose verdict authorize has applied, and in audit mode
// for a request without an identity, which authorize has refused in enforced
// mode.
func (a *Auth) inputCaller(req *http.Request) (user.Info, bool) {
	if a.mode == AuthModeDisabled || authRequestOf(req).delegation() != nil {
		return nil, false
	}
	return UserFromContext(req.Context())
}

// allowed asks for every check and reports whether the handler may run. When
// it returns false, the response has been written.
func (a *Auth) allowed(rw http.ResponseWriter, req *http.Request, declaration *routeDeclaration, caller user.Info, required checks) bool {
	route := declaration.key()
	for _, c := range required {
		resolved := a.resolve(req, c)

		ctx, cancel := context.WithTimeout(req.Context(), a.accessReviewTimeout)
		decision, reason, err := a.authz.Authorize(ctx, resolved.attributes(caller))
		cancel()
		d := authDecision{req: req, route: route, caller: caller, check: resolved.String(), verdict: authVerdictAllow}
		if decision == authorizer.DecisionAllow {
			a.logDecision(d)
			continue
		}

		status := http.StatusForbidden
		d.verdict, d.reason = authVerdictDeny, reason
		message := fmt.Sprintf("user %q is not allowed to %v", caller.GetName(), resolved)
		if err != nil {
			status = http.StatusServiceUnavailable
			d.verdict, d.reason = authVerdictError, err.Error()
			message = fmt.Sprintf("cannot verify that user %q is allowed to %v: the access review by the Kubernetes API server failed", caller.GetName(), resolved)
		}
		if a.refuse(rw, d, status, message) {
			return false
		}
	}
	return true
}

// authDecision is one verdict on a request, as it is logged.
type authDecision struct {
	req     *http.Request
	route   string
	caller  user.Info
	check   string
	verdict string
	reason  string

	// headers names the delegation headers of an untrusted attempt.
	headers []string
	// role and delegated are filled in by logDecision.
	role      string
	delegated *trustedDelegation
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

// fail logs a verdict that could not be reached because of err, and returns
// err when the request stops there: only in enforced mode, where the caller
// of the handler writes the error. In audit mode it returns nil.
func (a *Auth) fail(d authDecision, err error) error {
	d.verdict, d.reason = authVerdictError, err.Error()
	a.logDecision(d)
	if a.mode != AuthModeEnforced {
		return nil
	}
	return err
}

// logDecision records the verdict: see decisionRecorder. A refusal is kept as
// the verdict a forwarded request carries.
func (a *Auth) logDecision(d authDecision) {
	d.role = authRoleEntry
	if state := authRequestOf(d.req); state != nil {
		state.noteDecision(d)
		if d.delegated = state.delegation(); d.delegated != nil {
			d.role = authRoleHandler
		}
	}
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
