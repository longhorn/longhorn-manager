package api

import (
	"strings"

	"github.com/gorilla/mux"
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
