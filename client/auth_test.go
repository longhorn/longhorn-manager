package client

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// seenRequest is what the fake API saw of one request.
type seenRequest struct {
	method        string
	path          string
	authorization []string
	subprotocol   []string
}

// fakeAPI is a Longhorn REST API that serves the schemas a client needs to
// start, one volume, and one websocket stream, and records every request.
type fakeAPI struct {
	server *httptest.Server

	mu   sync.Mutex
	seen []seenRequest
}

func newFakeAPI(t *testing.T) *fakeAPI {
	t.Helper()

	api := &fakeAPI{}
	mux := http.NewServeMux()
	api.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		api.mu.Lock()
		api.seen = append(api.seen, seenRequest{
			method:        r.Method,
			path:          r.URL.Path,
			authorization: r.Header.Values("Authorization"),
			subprotocol:   r.Header.Values("Sec-WebSocket-Protocol"),
		})
		api.mu.Unlock()
		mux.ServeHTTP(w, r)
	}))
	t.Cleanup(api.server.Close)

	base := api.server.URL
	volume := map[string]any{
		"id":      "vol-1",
		"type":    "volume",
		"links":   map[string]string{"self": base + "/v1/volumes/vol-1"},
		"actions": map[string]string{"attach": base + "/v1/volumes/vol-1?action=attach"},
	}
	writeJSON := func(w http.ResponseWriter, v any) {
		w.Header().Set("Content-Type", "application/json")
		assert.NoError(t, json.NewEncoder(w).Encode(v))
	}

	mux.HandleFunc("GET /v1", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-API-Schemas", base+"/v1/schemas")
		writeJSON(w, map[string]any{})
	})
	mux.HandleFunc("GET /v1/schemas", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]any{
			"data": []map[string]any{{
				"id":                "volume",
				"pluralName":        "volumes",
				"collectionMethods": []string{"GET", "POST"},
				"resourceMethods":   []string{"GET", "PUT", "DELETE"},
				"links": map[string]string{
					"self":       base + "/v1/schemas/volume",
					"collection": base + "/v1/volumes",
				},
			}},
		})
	})
	mux.HandleFunc("GET /v1/volumes", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]any{"data": []any{volume}})
	})
	mux.HandleFunc("POST /v1/volumes", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, volume)
	})
	mux.HandleFunc("GET /v1/volumes/vol-1", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, volume)
	})
	mux.HandleFunc("PUT /v1/volumes/vol-1", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, volume)
	})
	mux.HandleFunc("POST /v1/volumes/vol-1", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, volume)
	})
	mux.HandleFunc("DELETE /v1/volumes/vol-1", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /v1/ws/volumes", func(w http.ResponseWriter, r *http.Request) {
		upgrader := websocket.Upgrader{}
		conn, err := upgrader.Upgrade(w, r, nil)
		if assert.NoError(t, err) {
			assert.NoError(t, conn.Close())
		}
	})

	return api
}

func (a *fakeAPI) url() string {
	return a.server.URL + "/v1"
}

func (a *fakeAPI) websocketURL() string {
	return "ws" + strings.TrimPrefix(a.server.URL, "http") + "/v1/ws/volumes"
}

// requests returns the requests seen so far and forgets them.
func (a *fakeAPI) requests() []seenRequest {
	a.mu.Lock()
	defer a.mu.Unlock()
	seen := a.seen
	a.seen = nil
	return seen
}

func writeToken(t *testing.T, path, token string) {
	t.Helper()
	require.NoError(t, os.WriteFile(path, []byte(token), 0600))
}

// callEveryKind makes one request of every kind the client has: list, get,
// create, update, action, reload, delete, and a websocket dial.
func callEveryKind(t *testing.T, api *fakeAPI, c *RancherClient) {
	t.Helper()

	volumes, err := c.Volume.List(nil)
	require.NoError(t, err)
	require.Len(t, volumes.Data, 1)

	volume, err := c.Volume.ById("vol-1")
	require.NoError(t, err)

	_, err = c.Volume.Create(&Volume{Name: "vol-1"})
	require.NoError(t, err)
	_, err = c.Volume.Update(volume, &Volume{})
	require.NoError(t, err)
	_, err = c.Volume.ActionAttach(volume, &AttachInput{})
	require.NoError(t, err)
	require.NoError(t, c.Reload(&volume.Resource, &Volume{}))
	require.NoError(t, c.Volume.Delete(volume))

	conn, resp, err := c.Websocket(api.websocketURL(), nil)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.NoError(t, conn.Close())
}

func TestClientSendsBearerTokenFromFile(t *testing.T) {
	api := newFakeAPI(t)
	tokenFile := filepath.Join(t.TempDir(), "token")
	// The kubelet writes no trailing newline, but a hand-made file may.
	writeToken(t, tokenFile, "first-token\n")

	c, err := NewRancherClient(&ClientOpts{Url: api.url(), TokenFile: tokenFile})
	require.NoError(t, err)
	callEveryKind(t, api, c)

	seen := api.requests()
	// Two requests to start the client, then the eight of callEveryKind.
	require.Len(t, seen, 10)
	for _, r := range seen {
		assert.Equal(t, []string{"Bearer first-token"}, r.authorization, "%s %s", r.method, r.path)
		assert.Empty(t, r.subprotocol, "%s %s", r.method, r.path)
	}
}

func TestClientReadsRotatedToken(t *testing.T) {
	api := newFakeAPI(t)
	tokenFile := filepath.Join(t.TempDir(), "token")
	writeToken(t, tokenFile, "first-token")

	c, err := NewRancherClient(&ClientOpts{Url: api.url(), TokenFile: tokenFile})
	require.NoError(t, err)
	api.requests()

	writeToken(t, tokenFile, "second-token")
	callEveryKind(t, api, c)

	seen := api.requests()
	require.Len(t, seen, 8)
	for _, r := range seen {
		assert.Equal(t, []string{"Bearer second-token"}, r.authorization, "%s %s", r.method, r.path)
	}
}

func TestClientSendsNoCredentialWhenNoneIsConfigured(t *testing.T) {
	api := newFakeAPI(t)

	c, err := NewRancherClient(&ClientOpts{Url: api.url()})
	require.NoError(t, err)
	callEveryKind(t, api, c)

	seen := api.requests()
	require.Len(t, seen, 10)
	for _, r := range seen {
		assert.Empty(t, r.authorization, "%s %s", r.method, r.path)
	}
}

func TestClientSendsBasicCredentialWhenAccessKeyIsConfigured(t *testing.T) {
	api := newFakeAPI(t)

	c, err := NewRancherClient(&ClientOpts{Url: api.url(), AccessKey: "key", SecretKey: "secret"})
	require.NoError(t, err)
	callEveryKind(t, api, c)

	seen := api.requests()
	require.Len(t, seen, 10)
	for _, r := range seen {
		// base64("key:secret")
		assert.Equal(t, []string{"Basic a2V5OnNlY3JldA=="}, r.authorization, "%s %s", r.method, r.path)
	}
}

func TestClientFailsWhenTokenFileCannotBeRead(t *testing.T) {
	api := newFakeAPI(t)
	tokenFile := filepath.Join(t.TempDir(), "token")

	_, err := NewRancherClient(&ClientOpts{Url: api.url(), TokenFile: tokenFile})
	require.Error(t, err)
	assert.Empty(t, api.requests(), "no request may leave without the configured token")

	writeToken(t, tokenFile, "first-token")
	c, err := NewRancherClient(&ClientOpts{Url: api.url(), TokenFile: tokenFile})
	require.NoError(t, err)
	api.requests()

	require.NoError(t, os.Remove(tokenFile))
	_, err = c.Volume.ById("vol-1")
	require.Error(t, err)
	_, _, err = c.Websocket(api.websocketURL(), nil)
	require.Error(t, err)
	assert.Empty(t, api.requests(), "no request may leave without the configured token")

	// An empty file is no token either.
	writeToken(t, tokenFile, "\n")
	_, err = c.Volume.ById("vol-1")
	require.Error(t, err)
	assert.Empty(t, api.requests(), "no request may leave without the configured token")
}
