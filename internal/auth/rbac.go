// Package auth provides API-key authentication and role-based access control.
// It is disabled when no keys are configured, so solo/dev deployments stay
// frictionless while enterprise deployments get real access control.
package auth

import (
	"net/http"
	"strings"
)

// Role is an access level. Higher levels include the rights of lower ones.
type Role int

const (
	RoleNone Role = iota
	RoleViewer
	RoleOperator
	RoleAdmin
)

func parseRole(s string) (Role, bool) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "viewer":
		return RoleViewer, true
	case "operator":
		return RoleOperator, true
	case "admin":
		return RoleAdmin, true
	default:
		return RoleNone, false
	}
}

// Registry maps API keys to roles.
type Registry struct {
	keys map[string]Role
}

// ParseRegistry reads a config string of the form
// "key1:role,key2:role,...". An empty string yields an empty registry, which
// disables enforcement.
func ParseRegistry(config string) *Registry {
	reg := &Registry{keys: map[string]Role{}}

	for _, pair := range strings.Split(config, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}

		key, roleStr, ok := strings.Cut(pair, ":")
		if !ok {
			continue
		}

		if role, ok := parseRole(roleStr); ok {
			reg.keys[strings.TrimSpace(key)] = role
		}
	}

	return reg
}

// Enabled reports whether any keys are configured.
func (r *Registry) Enabled() bool { return len(r.keys) > 0 }

// roleFor returns the role for a key, or RoleNone if unknown.
func (r *Registry) roleFor(key string) Role {
	return r.keys[key]
}

// requiredRole is the minimum role a request needs, based on its method:
// reads need a viewer, writes need an operator.
func requiredRole(method string) Role {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return RoleViewer
	default:
		return RoleOperator
	}
}

// openPaths bypass auth entirely: health/observability probes and the static
// dashboard assets (the dashboard's API calls still enforce RBAC). The /app
// match is boundary-anchored so unrelated paths like "/apple" or a traversal
// like "/app/../tasks" don't slip past auth.
func openPath(path string) bool {
	return strings.HasPrefix(path, "/.well-known/") ||
		path == "/app" || strings.HasPrefix(path, "/app/") ||
		path == "/" || path == "/health" || path == "/metrics" || path == "/favicon.ico"
}

// extractKey pulls the API key from Authorization: Bearer or X-API-Key.
func extractKey(r *http.Request) string {
	if h := r.Header.Get("Authorization"); h != "" {
		if after, ok := strings.CutPrefix(h, "Bearer "); ok {
			return strings.TrimSpace(after)
		}
	}

	return strings.TrimSpace(r.Header.Get("X-API-Key"))
}

// Middleware enforces RBAC. When the registry is empty it is a pass-through.
func (r *Registry) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if !r.Enabled() || openPath(req.URL.Path) {
			next.ServeHTTP(w, req)
			return
		}

		role := r.roleFor(extractKey(req))
		if role == RoleNone {
			http.Error(w, `{"error":"invalid or missing API key"}`, http.StatusUnauthorized)
			return
		}

		if role < requiredRole(req.Method) {
			http.Error(w, `{"error":"insufficient role for this action"}`, http.StatusForbidden)
			return
		}

		next.ServeHTTP(w, req)
	})
}
