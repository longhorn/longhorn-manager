package api

import (
	"maps"
	"net/http"
	"slices"
	"strings"

	"github.com/gorilla/mux"

	"github.com/rancher/go-rancher/client"
)

const (
	// routeMethodWebsocket takes the place of the HTTP method in the key of a
	// websocket route. Such a route is registered without a method filter, so
	// its permission must not depend on the method of the request.
	routeMethodWebsocket = "WS"

	// routeActionQuery is the query parameter that selects the action of a
	// POST on a resource.
	routeActionQuery = "action"
)

// authenticatedOnly declares that a route serves every authenticated caller.
var authenticatedOnly = checks{}

// routeDeclaration is the permissions one route requires of its caller. A
// route is a method or routeMethodWebsocket, a path template, and the value
// of the action query, which is empty for a route without an action.
type routeDeclaration struct {
	method   string
	path     string
	action   string
	required checks
	// fromInput lists the kinds of checks the input callback of the route
	// may ask for on top of the required ones. Their objects are known only
	// once the request input is decoded.
	fromInput checks
	// inputRule describes the condition the request input must meet besides
	// the checks, in words, and is empty when there is none.
	inputRule string
	// administration says why holding the permissions of the route amounts
	// to administering the cluster, and is empty when it does not.
	administration string
}

// administrationEquivalent marks a route whose permissions give their holder
// the means to take over nodes or the cluster, whatever else RBAC denies
// them. reason says how, for the permission document.
func (d *routeDeclaration) administrationEquivalent(reason string) {
	d.administration = reason
}

func (d *routeDeclaration) key() string {
	return routeKey(d.method, d.path, d.action)
}

func routeKey(method, path, action string) string {
	return withAction(method+" "+path, action)
}

// withAction adds an action to the key of a route without one.
func withAction(key, action string) string {
	if action == "" {
		return key
	}
	return key + "?" + routeActionQuery + "=" + action
}

// muxRouteKey is the key of a route as the router knows it: an action is part
// of the key only when the route itself matches on it.
func muxRouteKey(route *mux.Route) string {
	method := routeMethodWebsocket
	if methods, err := route.GetMethods(); err == nil {
		method = strings.Join(methods, ",")
	}
	// A route without a path gets a key that nothing declares, and is refused.
	path, _ := route.GetPathTemplate()
	action := ""
	if queries, err := route.GetQueriesTemplates(); err == nil {
		for _, query := range queries {
			if value, ok := strings.CutPrefix(query, routeActionQuery+"="); ok {
				action = value
			}
		}
	}
	return routeKey(method, path, action)
}

// routeRegistry holds the declaration of every route registered through a
// routeRegistrar. It is what tells a declared route from one that was
// registered without a declaration, and what lists the permissions of the
// whole API.
type routeRegistry struct {
	declarations map[string]*routeDeclaration
	// keys holds the keys of the declarations in the order of registration,
	// which is the order of the permission document.
	keys []string
	// actionInHandler holds the keys of the routes that match every action,
	// because their handler dispatches on the action query itself.
	actionInHandler map[string]bool
}

func newRouteRegistry() *routeRegistry {
	return &routeRegistry{
		declarations:    map[string]*routeDeclaration{},
		actionInHandler: map[string]bool{},
	}
}

func (g *routeRegistry) declare(method, path, action string, required checks) *routeDeclaration {
	declaration := &routeDeclaration{method: method, path: path, action: action, required: required}
	if _, declared := g.declarations[declaration.key()]; declared {
		// The router would serve the first of two such routes, with the
		// permissions of the second.
		panic("BUG: the route " + declaration.key() + " is declared twice")
	}
	g.keys = append(g.keys, declaration.key())
	g.declarations[declaration.key()] = declaration
	return declaration
}

// declareByAction declares a route that matches every action, with the
// permissions of each action its handler knows.
func (g *routeRegistry) declareByAction(method, path string, requiredByAction map[string]checks) {
	g.actionInHandler[routeKey(method, path, "")] = true
	for _, action := range slices.Sorted(maps.Keys(requiredByAction)) {
		g.declare(method, path, action, requiredByAction[action])
	}
}

// inOrder returns the declarations in the order of registration.
func (g *routeRegistry) inOrder() []*routeDeclaration {
	declarations := make([]*routeDeclaration, 0, len(g.keys))
	for _, key := range g.keys {
		declarations = append(declarations, g.declarations[key])
	}
	return declarations
}

// find returns the declaration of the route the request matched, or nil, and
// the key of that route. For a route whose handler dispatches on the action
// query, the action is read the way that handler reads it.
func (g *routeRegistry) find(req *http.Request) (*routeDeclaration, string) {
	key := routeOf(req)
	if g.actionInHandler[key] {
		key = withAction(key, req.URL.Query().Get(routeActionQuery))
	}
	return g.declarations[key], key
}

// routeRegistrar registers routes together with the permissions they require,
// so that the permission of a route is on the line that registers it.
type routeRegistrar struct {
	router   *mux.Router
	schemas  *client.Schemas
	auth     *Auth
	registry *routeRegistry
}

func (g *routeRegistrar) handle(method, path string, required checks, h HandleFuncWithError) *routeDeclaration {
	declaration := g.registry.declare(method, path, "", required)
	g.router.Methods(method).Path(path).Handler(HandleError(g.schemas, g.auth.guard(declaration, h)))
	return declaration
}

// handleHTTP is handle for a handler that builds its own API context.
func (g *routeRegistrar) handleHTTP(method, path string, required checks, h http.Handler) {
	declaration := g.registry.declare(method, path, "", required)
	g.router.Methods(method).Path(path).Handler(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		if g.auth.authorize(rw, req, declaration) {
			h.ServeHTTP(rw, req)
		}
	}))
}

// handleInput is handle for a route whose permissions depend on its request
// input.
func (g *routeRegistrar) handleInput(method, path string, required checks, in inputRoute) *routeDeclaration {
	declaration := g.registry.declare(method, path, "", required)
	declaration.fromInput = in.declares()
	declaration.inputRule = in.ruleDescription()
	g.router.Methods(method).Path(path).Handler(HandleError(g.schemas, in.guard(g.auth, declaration)))
	return declaration
}

// actionInput is action for an action whose permissions depend on its
// request input.
func (g *routeRegistrar) actionInput(path, action string, required checks, in inputRoute) *routeDeclaration {
	declaration := g.registry.declare(http.MethodPost, path, action, required)
	declaration.fromInput = in.declares()
	declaration.inputRule = in.ruleDescription()
	g.router.Methods(http.MethodPost).Path(path).Queries(routeActionQuery, action).
		Handler(HandleError(g.schemas, in.guard(g.auth, declaration)))
	return declaration
}

// action registers one action of a POST on a resource.
func (g *routeRegistrar) action(path, action string, required checks, h HandleFuncWithError) *routeDeclaration {
	declaration := g.registry.declare(http.MethodPost, path, action, required)
	g.router.Methods(http.MethodPost).Path(path).Queries(routeActionQuery, action).
		Handler(HandleError(g.schemas, g.auth.guard(declaration, h)))
	return declaration
}

// actionsInHandler registers a POST whose handler dispatches on the action
// query itself. requiredByAction declares every action the handler knows,
// with "" for a request without an action; any other action is refused.
func (g *routeRegistrar) actionsInHandler(path string, requiredByAction map[string]checks, h HandleFuncWithError) {
	g.registry.declareByAction(http.MethodPost, path, requiredByAction)
	guarded := func(rw http.ResponseWriter, req *http.Request) error {
		declaration, _ := g.registry.find(req)
		if !g.auth.authorize(rw, req, declaration) {
			return nil
		}
		return h(rw, req)
	}
	g.router.Methods(http.MethodPost).Path(path).Handler(HandleError(g.schemas, guarded))
}

// websocket registers a stream. The route has no method filter and its path
// may hold a free period segment, so the permission is the one of the route
// that matched and never derived from the request.
func (g *routeRegistrar) websocket(path string, required checks, h HandleFuncWithError) {
	declaration := g.registry.declare(routeMethodWebsocket, path, "", required)
	g.router.Path(path).Handler(HandleError(g.schemas, g.auth.guard(declaration, h)))
}
