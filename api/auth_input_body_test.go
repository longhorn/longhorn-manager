package api

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// inputTestLargeBody is a body of the input test route that is larger than
// the 1 MiB the input of a route was limited to, in its first JSON value.
var inputTestLargeBody = `{"namespace":"tenant-a","name":"credentials","padding":"` + strings.Repeat("x", 2<<20) + `"}`

func TestAuthInputLargeBodyReachesHandler(t *testing.T) {
	for _, mode := range []AuthMode{AuthModeDisabled, AuthModeAudit, AuthModeEnforced} {
		t.Run(string(mode), func(t *testing.T) {
			env, _ := newPolicyTestEnv(t, mode, allowEverything)
			route := mountInputTestRoute(env, nil)

			rec := route.do(tokenDedicatedAudience, inputTestLargeBody)

			assert.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
			assert.Equal(t, inputTestDecoded, route.handled)
		})
	}
}

func TestAuthInputForwardedRequestCarriesBytesAfterFirstValue(t *testing.T) {
	// The decoder stops after the first JSON value; whatever follows is the
	// business of the manager the request is forwarded to.
	body := inputTestLargeBody + "\n" + `{"second":"value"} and not JSON at all` + strings.Repeat("y", 1<<20)
	for _, mode := range []AuthMode{AuthModeDisabled, AuthModeAudit, AuthModeEnforced} {
		t.Run(string(mode), func(t *testing.T) {
			peer := newRecordingUpstream(t)
			env, _, _ := newForwardTestEnv(t, mode, map[string]string{forwardTestPeerNode: peer.address()}, "update volumes", "get secrets")
			route := mountInputTestRoute(env, func(h HandleFuncWithError) HandleFuncWithError {
				toPeer := func(*http.Request) (string, error) { return forwardTestPeerNode, nil }
				return env.server.fwd.Handler(env.server.fwd.HandleProxyRequestByNodeID, env.server.fwd.GetHTTPAddressByNodeID(toPeer), h)
			})

			rec := route.do(tokenDedicatedAudience, body)

			assert.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
			received := peer.received()
			require.Len(t, received, 1)
			assert.True(t, received[0].body == body, "the peer must receive the original body byte for byte: got %d bytes, sent %d", len(received[0].body), len(body))
		})
	}
}

// failingReader returns its data and then fails, like the body of a client
// that goes away.
type failingReader struct {
	data string
}

func (r *failingReader) Read(p []byte) (int, error) {
	if r.data == "" {
		return 0, errors.New("connection reset by peer")
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	return n, nil
}

func TestAuthInputBodyThatCannotBeReadIsRefused(t *testing.T) {
	for _, mode := range []AuthMode{AuthModeDisabled, AuthModeAudit, AuthModeEnforced} {
		t.Run(string(mode), func(t *testing.T) {
			env, _ := newPolicyTestEnv(t, mode, allowEverything)
			route := mountInputTestRoute(env, nil)

			req := httptest.NewRequest("POST", inputTestPath, &failingReader{data: `{"namespace":"tenant-a",`})
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer "+tokenDedicatedAudience)
			rec := httptest.NewRecorder()
			route.router.ServeHTTP(rec, req)

			assert.Equal(t, http.StatusInternalServerError, rec.Code, rec.Body.String())
			assert.Contains(t, rec.Body.String(), "failed to read the request body")
			assert.Contains(t, rec.Body.String(), "connection reset by peer")
			assert.Empty(t, route.resolved, "the callback must not get an input that was not read")
			assert.Empty(t, route.handled, "the handler must not run")
		})
	}
}

// A route whose body names its object declares the check once: the declared
// kind and the asked check come from the same value.
func TestAuthBodyNamedDeclaresAndAsksForOneCheck(t *testing.T) {
	in := withBodyNamed(get("secrets").InCoreGroup(), "name",
		func(input *inputTestInput) string { return input.Name },
		func(rw http.ResponseWriter, _ *http.Request, _ *inputTestInput) error {
			rw.WriteHeader(http.StatusNoContent)
			return nil
		})
	assert.Equal(t, checks{get("secrets").InCoreGroup().NameFrom("body: name")}, in.declares())

	env, authz := newPolicyTestEnv(t, AuthModeEnforced, allowEverything)
	router, registry := newRouter(env.server)
	rt := &routeRegistrar{router: router, schemas: NewSchema(), auth: env.server.auth, registry: registry}
	rt.actionInput("/v1/volumes/{name}", "inputTest", checks{update("volumes").NameFromURL("name")}, in)

	req := httptest.NewRequest("POST", inputTestPath, strings.NewReader(inputTestBody))
	req.Header.Set("Authorization", "Bearer "+tokenDedicatedAudience)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
	assert.Equal(t, []askedCheck{inputTestURLCheck, {verb: "get", resource: "secrets", namespace: authTestNamespace, name: "credentials"}}, authz.questions())
}
