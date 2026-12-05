package api

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/textproto"
	"os"
	"slices"
	"strings"
	"sync"

	"github.com/cockroachdb/errors"

	"k8s.io/apiserver/pkg/authentication/user"
)

// Delegated forwarding. A longhorn-manager that forwards a request to the
// manager of another node (the entry) has made the checks of the request
// already. It sends its verdict along, authenticated with its own token, and
// the manager that serves the request (the handler) applies its own mode to
// that verdict instead of reviewing the caller again. The handler trusts the
// verdict only from the ServiceAccount of longhorn-manager, whose holder has
// more power through the Kubernetes API than any REST API permission gives.

const (
	// headerDelegation carries the delegation of a forwarded request: the
	// verdict of the entry, its node and mode, the original caller, and the
	// original source, as base64url-encoded JSON.
	headerDelegation = "X-Longhorn-Delegation"
	// delegationHeaderPrefix starts every header name that claims a
	// delegation. A request keeps none of them past the authentication.
	delegationHeaderPrefix = headerDelegation

	// delegationMaxEncoded bounds the encoded delegation a handler decodes.
	delegationMaxEncoded = 8192
	// delegationMaxHeaders bounds the header names an untrusted attempt logs.
	delegationMaxHeaders = 16

	// authCheckDelegation is the check of a delegated verdict, and of an
	// attempt to delegate that is not trusted.
	authCheckDelegation = "delegation"
	// authVerdictUntrusted is the verdict on delegation headers that come from
	// a caller other than longhorn-manager. They are dropped, and the request
	// is checked as any other.
	authVerdictUntrusted = "untrusted"

	// Values of the field "role" of a decision record. The entry is the
	// manager the client reached. It decides before it knows whether it
	// forwards the request, because the target is looked up only after the
	// checks. The handler is the manager that got a delegated request.
	authRoleEntry   = "entry"
	authRoleHandler = "handler"

	// tokenExtraNodeName is the extra field of a TokenReview answer that names
	// the node of the pod a projected token was issued to.
	tokenExtraNodeName = "authentication.kubernetes.io/node-name"
)

// delegationClaim is what an entry sends in headerDelegation.
type delegationClaim struct {
	// Verdict is authVerdictAllow, authVerdictDeny, or authVerdictError for a
	// check the entry could not complete.
	Verdict string `json:"verdict"`
	// Check and Reason name the first check that the entry refused.
	Check  string `json:"check,omitempty"`
	Reason string `json:"reason,omitempty"`
	// Node is the node of the manager that forwards the request, Mode the
	// mode the verdict was reached in.
	Node string   `json:"node"`
	Mode AuthMode `json:"mode"`
	// User and Groups are the original caller; empty for a request that was
	// not authenticated. GroupsOmitted counts the groups left out of Groups
	// to keep the header small.
	User          string   `json:"user,omitempty"`
	Groups        []string `json:"groups,omitempty"`
	GroupsOmitted int      `json:"groupsOmitted,omitempty"`
	// Peer, ForwardedFor, and UserAgent are the original source.
	Peer         string `json:"peer,omitempty"`
	ForwardedFor string `json:"forwardedFor,omitempty"`
	UserAgent    string `json:"userAgent,omitempty"`
}

func (c *delegationClaim) encode() (string, error) {
	data, err := json.Marshal(c)
	if err != nil {
		return "", errors.Wrap(err, "failed to encode the delegation")
	}
	return base64.RawURLEncoding.EncodeToString(data), nil
}

func decodeDelegationClaim(value string) (*delegationClaim, error) {
	if len(value) > delegationMaxEncoded {
		return nil, errors.Errorf("the delegation is longer than %d bytes", delegationMaxEncoded)
	}
	data, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil {
		return nil, errors.Wrap(err, "the delegation is not base64url")
	}
	claim := &delegationClaim{}
	if err := json.Unmarshal(data, claim); err != nil {
		return nil, errors.Wrap(err, "the delegation is not valid JSON")
	}
	switch {
	case claim.Verdict != authVerdictAllow && claim.Verdict != authVerdictDeny && claim.Verdict != authVerdictError:
		return nil, errors.Errorf("the delegation has the unknown verdict %q", truncateForLog(claim.Verdict, decisionMaxCheck))
	case claim.Node == "":
		return nil, errors.New("the delegation names no node")
	}
	return claim, nil
}

// originalCaller returns the caller the entry authenticated, or nil.
func (c *delegationClaim) originalCaller() user.Info {
	if c.User == "" {
		return nil
	}
	return &user.DefaultInfo{Name: c.User, Groups: c.Groups}
}

// trustedDelegation is a delegation the handler accepted.
type trustedDelegation struct {
	claim *delegationClaim
	// nodeVerified tells that the token of the forwarding manager was issued
	// to a pod on the node the claim names. Without the node in the token,
	// the node is the claim of a holder of the ServiceAccount.
	nodeVerified bool
}

// forwardingIdentity is what longhorn-manager needs to delegate its verdicts
// and to accept the verdicts of the other managers.
type forwardingIdentity struct {
	// user is the name the ServiceAccount of longhorn-manager authenticates
	// as.
	user string
	// tokenFile holds the projected token of the ServiceAccount for the
	// audience of the REST API. It is read for every forwarded request, as
	// the kubelet replaces it.
	tokenFile string
}

// DelegateForwarding makes the manager forward requests with its verdict,
// authenticated with the token in tokenFile, and accept the verdict of a
// forwarded request from serviceAccount in the Longhorn namespace. Without it,
// the manager forwards no request in audit and enforced mode. Call it before
// the router is built.
func (a *Auth) DelegateForwarding(serviceAccount, tokenFile string) {
	a.forwarding = &forwardingIdentity{
		user:      serviceAccountUserName(a.namespace, serviceAccount),
		tokenFile: tokenFile,
	}
}

// serviceAccountUserName is the user name a ServiceAccount token authenticates
// as.
func serviceAccountUserName(namespace, name string) string {
	return "system:serviceaccount:" + namespace + ":" + name
}

// token reads the token the manager forwards requests with.
func (m *forwardingIdentity) token() (string, error) {
	if m.tokenFile == "" {
		return "", errors.New("no token file is set")
	}
	data, err := os.ReadFile(m.tokenFile)
	if err != nil {
		return "", errors.Wrap(err, "failed to read the token of longhorn-manager")
	}
	token := strings.TrimSpace(string(data))
	if token == "" {
		return "", errors.Errorf("the token file %v of longhorn-manager is empty", m.tokenFile)
	}
	return token, nil
}

// isDelegationHeader reports whether a header name claims a delegation.
func isDelegationHeader(name string) bool {
	return strings.HasPrefix(textproto.CanonicalMIMEHeaderKey(name), delegationHeaderPrefix)
}

// delegationHeadersOf returns the names of the headers of the request that
// claim a delegation, sorted, at most delegationMaxHeaders of them.
func delegationHeadersOf(req *http.Request) []string {
	var names []string
	for name := range req.Header {
		if isDelegationHeader(name) {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	if len(names) > delegationMaxHeaders {
		names = names[:delegationMaxHeaders]
	}
	return names
}

// dropDelegationHeaders removes every header of the request that claims a
// delegation.
func dropDelegationHeaders(req *http.Request) {
	for name := range req.Header {
		if isDelegationHeader(name) {
			delete(req.Header, name)
		}
	}
}

// acceptDelegation returns the delegation of a request whose caller is
// longhorn-manager, or why it is not trusted.
func (a *Auth) acceptDelegation(caller user.Info, encoded string) (*trustedDelegation, string) {
	switch {
	case a.forwarding == nil:
		return nil, "this longhorn-manager does not accept delegated requests"
	case caller == nil:
		return nil, "the request is not authenticated"
	case caller.GetName() != a.forwarding.user:
		return nil, fmt.Sprintf("the caller is not the ServiceAccount of longhorn-manager (%v)", a.forwarding.user)
	case encoded == "":
		return nil, fmt.Sprintf("the request has no %v header", headerDelegation)
	}
	claim, err := decodeDelegationClaim(encoded)
	if err != nil {
		return nil, err.Error()
	}
	trusted := &trustedDelegation{claim: claim}
	if nodes := caller.GetExtra()[tokenExtraNodeName]; len(nodes) > 0 {
		if !slices.Contains(nodes, claim.Node) {
			return nil, fmt.Sprintf("the token was issued to a pod on node %q, not on the forwarding node %q",
				truncateForLog(strings.Join(nodes, ","), decisionMaxForwardedBy), truncateForLog(claim.Node, decisionMaxForwardedBy))
		}
		trusted.nodeVerified = true
	}
	return trusted, ""
}

// authRequest is the auth state of one request, from the authentication to
// the response.
type authRequest struct {
	auth *Auth

	mu sync.Mutex
	// refusal is the first decision that refused the request: in audit mode,
	// the verdict a forwarded request carries.
	refusal *authDecision
	// delegated is set when another manager forwarded the request with its
	// verdict and this manager trusts it.
	delegated *trustedDelegation
}

type authRequestKey struct{}

// authRequestOf returns the auth state of the request, or nil when the
// request did not go through Auth.Middleware.
func authRequestOf(req *http.Request) *authRequest {
	if req == nil {
		return nil
	}
	state, _ := req.Context().Value(authRequestKey{}).(*authRequest)
	return state
}

func withAuthRequest(req *http.Request, state *authRequest) *http.Request {
	return req.WithContext(context.WithValue(req.Context(), authRequestKey{}, state))
}

// delegation returns the delegation the request was accepted with, or nil.
func (s *authRequest) delegation() *trustedDelegation {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.delegated
}

// noteDecision keeps the first decision that refused the request.
func (s *authRequest) noteDecision(d authDecision) {
	if d.verdict != authVerdictDeny && d.verdict != authVerdictError {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.refusal == nil {
		refusal := d
		s.refusal = &refusal
	}
}

// claimFor returns the delegation a request forwarded from node carries.
func (s *authRequest) claimFor(req *http.Request, node string) *delegationClaim {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.delegated != nil {
		// The request is forwarded once more: it keeps the verdict and the
		// original caller and source, and names this node as the forwarder.
		claim := *s.delegated.claim
		claim.Node = node
		return &claim
	}

	claim := &delegationClaim{
		Verdict:      authVerdictAllow,
		Node:         node,
		Mode:         s.auth.mode,
		Peer:         truncateForLog(peerAddressOf(req), decisionMaxPath),
		ForwardedFor: truncateForLog(forwardedForOf(req), decisionMaxForwardedFor),
		UserAgent:    truncateForLog(req.UserAgent(), decisionMaxUserAgent),
	}
	if s.refusal != nil {
		claim.Verdict = s.refusal.verdict
		claim.Check = truncateForLog(s.refusal.check, decisionMaxCheck)
		claim.Reason = truncateForLog(s.refusal.reason, decisionMaxReason)
	}
	if caller, ok := UserFromContext(req.Context()); ok {
		claim.User = caller.GetName()
		claim.Groups, claim.GroupsOmitted = boundedGroups(caller.GetGroups())
	}
	return claim
}

// boundedGroups returns the first groups whose names, joined with commas, fit
// in decisionMaxGroups bytes, and the number of groups left out. The handler
// only logs the groups, and the log cuts them at that length.
func boundedGroups(groups []string) ([]string, int) {
	size := 0
	for i, group := range groups {
		if i > 0 {
			size++
		}
		size += len(group)
		if size > decisionMaxGroups {
			return slices.Clone(groups[:i]), len(groups) - i
		}
	}
	return slices.Clone(groups), 0
}

// prepareManagerForward sets the credential of a request that node forwards
// to the manager of another node. In disabled mode the request is forwarded as
// it came. Otherwise it carries the token of longhorn-manager and the verdict
// of this manager, and never the token of the caller. When the token of
// longhorn-manager cannot be read, the request is not forwarded: a deployment
// without the token must show, not fall back to another credential.
func prepareManagerForward(req *http.Request, node string) error {
	dropDelegationHeaders(req)
	state := authRequestOf(req)
	if state == nil {
		req.Header.Set(headerForwardedBy, node)
		return nil
	}

	a := state.auth
	if a.forwarding == nil {
		return errors.New("cannot forward the request to the longhorn-manager of another node: forwarding with delegation is not set up")
	}
	token, err := a.forwarding.token()
	if err != nil {
		return errors.Wrap(err, "cannot forward the request to the longhorn-manager of another node")
	}
	encoded, err := state.claimFor(req, node).encode()
	if err != nil {
		return err
	}
	req.Header.Del(headerForwardedBy)
	req.Header.Set(headerAuthorization, "Bearer "+token)
	req.Header.Set(headerDelegation, encoded)
	return nil
}

// applyDelegation decides a request another manager forwarded with its
// verdict: an allow is served, a deny is served in audit mode and refused in
// enforced mode. When it returns false, the response has been written.
func (a *Auth) applyDelegation(rw http.ResponseWriter, req *http.Request, trusted *trustedDelegation) bool {
	claim := trusted.claim
	d := authDecision{req: req, route: routeOf(req), caller: claim.originalCaller(), check: authCheckDelegation, verdict: claim.Verdict}
	if claim.Verdict == authVerdictAllow {
		a.logDecision(d)
		return true
	}

	refused := claim.Check
	if claim.Reason != "" {
		refused += ": " + claim.Reason
	}
	d.reason = fmt.Sprintf("refused by the longhorn-manager on node %q in %v mode: %v", claim.Node, claim.Mode, refused)
	status := http.StatusForbidden
	switch {
	case claim.Verdict == authVerdictError:
		status = http.StatusServiceUnavailable
	case claim.Check == authCheckAuthentication:
		status = http.StatusUnauthorized
	}
	return !a.refuse(rw, d, status, d.reason)
}
