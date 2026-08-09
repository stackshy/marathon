package auth

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestParseRegistry(t *testing.T) {
	reg := ParseRegistry("adminkey:admin, opkey:operator ,viewkey:viewer,bad,skip:nonsense")

	if !reg.Enabled() {
		t.Fatal("registry should be enabled")
	}

	cases := map[string]Role{
		"adminkey": RoleAdmin,
		"opkey":    RoleOperator,
		"viewkey":  RoleViewer,
		"bad":      RoleNone,
		"skip":     RoleNone,
		"unknown":  RoleNone,
	}
	for key, want := range cases {
		if got := reg.roleFor(key); got != want {
			t.Errorf("roleFor(%q) = %d, want %d", key, got, want)
		}
	}

	if ParseRegistry("").Enabled() {
		t.Error("empty config should be disabled")
	}
}

func serve(reg *Registry, method, key string) int {
	h := reg.Middleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(method, "/runs/1", nil)
	if key != "" {
		req.Header.Set("X-API-Key", key)
	}

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	return rec.Code
}

func TestRBACMatrix(t *testing.T) {
	reg := ParseRegistry("a:admin,o:operator,v:viewer")

	type tc struct {
		method, key string
		want        int
	}
	cases := []tc{
		// reads: any valid key passes
		{"GET", "v", 200}, {"GET", "o", 200}, {"GET", "a", 200},
		// writes: viewer denied, operator+ allowed
		{"POST", "v", 403}, {"POST", "o", 200}, {"POST", "a", 200},
		{"PATCH", "v", 403}, {"PATCH", "a", 200},
		// no / bad key: unauthorized
		{"GET", "", 401}, {"POST", "nope", 401},
	}
	for _, c := range cases {
		if got := serve(reg, c.method, c.key); got != c.want {
			t.Errorf("%s key=%q = %d, want %d", c.method, c.key, got, c.want)
		}
	}
}

func TestDisabledRegistryAllowsAll(t *testing.T) {
	reg := ParseRegistry("")
	for _, m := range []string{"GET", "POST", "DELETE"} {
		if got := serve(reg, m, ""); got != 200 {
			t.Errorf("disabled registry %s = %d, want 200", m, got)
		}
	}
}

func TestOpenPathsBypass(t *testing.T) {
	reg := ParseRegistry("a:admin")
	h := reg.Middleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest("GET", "/.well-known/alive", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != 200 {
		t.Errorf("health probe should bypass auth, got %d", rec.Code)
	}
}
