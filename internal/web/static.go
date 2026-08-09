// Package web serves the built React dashboard from the Go binary, so the whole
// product ships as a single deployable. It intercepts /app requests as
// middleware (before GoFr routing) to get correct directory-index behavior that
// GoFr's static file endpoint doesn't provide for a single-page app.
package web

import (
	"net/http"
	"os"
	"strings"

	gofrhttp "gofr.dev/pkg/gofr/http"
)

const mountPrefix = "/app"

// Dir resolves the dashboard dist directory: MARATHON_WEB_DIR or ./web/dist.
// Returns "" (and false) when no build is present, so callers can skip mounting.
func Dir(configured string) (string, bool) {
	dir := configured
	if dir == "" {
		dir = "./web/dist"
	}

	if info, err := os.Stat(dir); err != nil || !info.IsDir() {
		return "", false
	}

	return dir, true
}

// Middleware serves the dashboard at /app (and /app/… assets), mapping the
// mount root to index.html. Non-/app requests pass through untouched.
func Middleware(distDir string) gofrhttp.Middleware {
	fs := http.FileServer(http.Dir(distDir))

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != mountPrefix && !strings.HasPrefix(r.URL.Path, mountPrefix+"/") {
				next.ServeHTTP(w, r)
				return
			}

			// Map the mount root to "/" (not "/index.html"): http.FileServer
			// serves a directory's index.html content directly, but redirects a
			// literal "/index.html" back to "./", which would loop under /app.
			rel := strings.TrimPrefix(r.URL.Path, mountPrefix)
			if rel == "" {
				rel = "/"
			}

			// Hashed assets are immutable and safe to cache forever. The HTML
			// entry point must never be cached, or a browser can keep an old
			// index.html that points at a JS chunk we've since replaced — which
			// 404s and white-screens the app.
			if strings.HasPrefix(rel, "/assets/") {
				w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
			} else {
				w.Header().Set("Cache-Control", "no-cache")
			}

			r2 := r.Clone(r.Context())
			r2.URL.Path = rel
			fs.ServeHTTP(w, r2)
		})
	}
}
