package api

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// authDecisionsGolden holds what a caller and the log see of every kind of
// decision in every mode. Regenerate it with UPDATE_AUTH_DECISIONS=1 only when
// a change of the responses or the log lines is intended.
const authDecisionsGolden = "testdata/auth_decisions.golden"

type decisionTestInput struct {
	Name string `json:"name"`
	Mode string `json:"mode"`
}

// mountDecisionTestRoute registers, next to the real routes, an action on a
// node whose input decides which check it asks for and whether its rule
// holds, and a route without a declaration.
func mountDecisionTestRoute(env *authTestEnv) http.Handler {
	router, registry := newRouter(env.server)
	rt := &routeRegistrar{router: router, schemas: NewSchema(), auth: env.server.auth, registry: registry}
	rt.actionInput("/v1/nodes/{name}", "decisionTest", checks{get("nodes").NameFromURL("name")}, withInput(
		checks{get("nodes").NameFrom("body: name"), update("nodes").NameFrom("body: name")},
		func(_ *http.Request, input *decisionTestInput) (checks, error) {
			switch input.Mode {
			case "update":
				return checks{update("nodes").Named(input.Name)}, nil
			case "callback-error":
				return nil, errors.New("the callback failed")
			case "undeclared":
				return checks{del("nodes").Named(input.Name)}, nil
			}
			return checks{get("nodes").Named(input.Name)}, nil
		},
		func(rw http.ResponseWriter, _ *http.Request, _ *decisionTestInput) error {
			rw.WriteHeader(http.StatusNoContent)
			return nil
		}).onlyIf("the body asks for no refusal", func(_ *http.Request, input *decisionTestInput) (string, error) {
		switch input.Mode {
		case "rule-refusal":
			return "the body asks for a refusal", nil
		case "rule-error":
			return "", errors.New("the rule failed")
		}
		return "", nil
	}))
	router.Methods("DELETE").Path("/v1/everything").HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		rw.WriteHeader(http.StatusNoContent)
	})
	return router
}

// decisionTranscript writes what the caller got and what was logged, in a
// stable order. The body of a successful response is left out: it belongs to
// the handler, not to the decision.
func decisionTranscript(rec *httptest.ResponseRecorder, entries []*logrus.Entry) string {
	var b strings.Builder
	fmt.Fprintf(&b, "  status: %d\n", rec.Code)
	if value := rec.Header().Get("WWW-Authenticate"); value != "" {
		fmt.Fprintf(&b, "  WWW-Authenticate: %s\n", value)
	}
	if body := strings.TrimSpace(rec.Body.String()); body != "" && rec.Code >= http.StatusBadRequest {
		fmt.Fprintf(&b, "  body: %s\n", body)
	}
	for _, entry := range entries {
		if _, ok := entry.Data["verdict"]; !ok {
			continue
		}
		keys := make([]string, 0, len(entry.Data))
		for key := range entry.Data {
			keys = append(keys, key)
		}
		slices.Sort(keys)
		fields := make([]string, 0, len(keys))
		for _, key := range keys {
			fields = append(fields, fmt.Sprintf("%s=%q", key, fmt.Sprint(entry.Data[key])))
		}
		fmt.Fprintf(&b, "  log: %s %q %s\n", entry.Level, entry.Message, strings.Join(fields, " "))
	}
	return b.String()
}

// The cleanups of the mode handling must not change a response or a log
// line of an allow, a deny, an audit, or a failed review.
func TestAuthDecisionResponsesAndLogLines(t *testing.T) {
	nodeAction := "/v1/nodes/" + authTestNode + "?action=decisionTest"
	testCases := []struct {
		name     string
		method   string
		path     string
		token    string
		body     string
		authzErr error
	}{
		{name: "no token", method: "PUT", path: nodeItemPath, body: disableSchedulingBody},
		{name: "token for another audience", method: "PUT", path: nodeItemPath, token: tokenForeignAudience, body: disableSchedulingBody},
		{name: "token review unavailable", method: "PUT", path: nodeItemPath, token: tokenAPIServerDown, body: disableSchedulingBody},
		{name: "allowed", method: "GET", path: nodeItemPath, token: tokenDedicatedAudience},
		{name: "denied", method: "PUT", path: nodeItemPath, token: tokenDedicatedAudience, body: disableSchedulingBody},
		{name: "access review unavailable", method: "GET", path: nodeItemPath, token: tokenDedicatedAudience, authzErr: &kubeUnavailableError{}},
		{name: "route without declaration", method: "DELETE", path: "/v1/everything", token: tokenDedicatedAudience},
		{name: "input allowed", method: "POST", path: nodeAction, token: tokenDedicatedAudience, body: `{"name":"node-1"}`},
		{name: "input without token", method: "POST", path: nodeAction, body: `{"name":"node-1"}`},
		{name: "input denied", method: "POST", path: nodeAction, token: tokenDedicatedAudience, body: `{"name":"node-1","mode":"update"}`},
		{name: "input callback error", method: "POST", path: nodeAction, token: tokenDedicatedAudience, body: `{"name":"node-1","mode":"callback-error"}`},
		{name: "input check not declared", method: "POST", path: nodeAction, token: tokenDedicatedAudience, body: `{"name":"node-1","mode":"undeclared"}`},
		{name: "input rule refuses", method: "POST", path: nodeAction, token: tokenDedicatedAudience, body: `{"name":"node-1","mode":"rule-refusal"}`},
		{name: "input rule error", method: "POST", path: nodeAction, token: tokenDedicatedAudience, body: `{"name":"node-1","mode":"rule-error"}`},
	}

	var got strings.Builder
	for _, mode := range []AuthMode{AuthModeDisabled, AuthModeAudit, AuthModeEnforced} {
		for _, tc := range testCases {
			env := newAuthTestEnv(t, mode, "get")
			env.authz.err = tc.authzErr
			router := mountDecisionTestRoute(env)

			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			if tc.token != "" {
				req.Header.Set("Authorization", "Bearer "+tc.token)
			}
			if tc.body != "" {
				req.Header.Set("Content-Type", "application/json")
			}
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)

			fmt.Fprintf(&got, "%s, %s:\n%s", mode, tc.name, decisionTranscript(rec, env.logs.AllEntries()))
		}
	}

	if os.Getenv("UPDATE_AUTH_DECISIONS") != "" {
		require.NoError(t, os.MkdirAll(filepath.Dir(authDecisionsGolden), 0o755))
		require.NoError(t, os.WriteFile(authDecisionsGolden, []byte(got.String()), 0o644))
	}
	want, err := os.ReadFile(authDecisionsGolden)
	require.NoError(t, err)
	assert.Equal(t, string(want), got.String())
}
