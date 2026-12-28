package control

import (
	"github.com/nguyen-vti/db-gateway/internal/gateway"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
)

func TestAdminAuthAndValidation(t *testing.T) {
	g, e := gateway.OpenGateway(filepath.Join(t.TempDir(), "test.db"))
	if e != nil {
		t.Fatal(e)
	}
	defer g.Close()
	h := NewHandler(g, "test-secret-token")
	req := httptest.NewRequest("GET", "/api/state", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != 401 {
		t.Fatalf("unauth %d", w.Code)
	}
	req = httptest.NewRequest("PUT", "/api/upstreams", strings.NewReader(`{"id":"r","name":"x","kind":"redis","environment":"stg","address":"no-port"}`))
	req.Header.Set("Authorization", "Bearer test-secret-token")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != 400 {
		t.Fatalf("bad address %d", w.Code)
	}
	req = httptest.NewRequest(http.MethodGet, "/api/state", nil)
	req.Header.Set("Authorization", "Bearer test-secret-token")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "routes") {
		t.Fatalf("state %d %s", w.Code, w.Body.String())
	}
}

func TestWriteOnlyPasswordAPI(t *testing.T) {
	t.Setenv("DB_GATEWAY_SECRET_KEY", "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=")
	g, e := gateway.OpenGateway(filepath.Join(t.TempDir(), "config.db"))
	if e != nil {
		t.Fatal(e)
	}
	defer g.Close()
	h := NewHandler(g, "test-secret-token")
	call := func(method, path, body string, auth bool) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		if auth {
			req.Header.Set("Authorization", "Bearer test-secret-token")
		}
		h.ServeHTTP(w, req)
		return w
	}
	const body = `{"id":"x","name":"Fixture","kind":"mongodb","environment":"stg","address":"127.0.0.1:27017","database":"admin","password":"secret-fixture-encoded"}`
	if w := call("PUT", "/api/upstreams", body, false); w.Code != 401 {
		t.Fatal(w.Code)
	}
	if w := call("PUT", "/api/upstreams", body, true); w.Code != 200 || strings.Contains(w.Body.String(), "secret-fixture") {
		t.Fatal(w.Code, w.Body.String())
	}
	if w := call("GET", "/api/state", "", true); w.Code != 200 || strings.Contains(w.Body.String(), "secret-fixture") || !strings.Contains(w.Body.String(), `"password_stored":true`) {
		t.Fatal(w.Code, w.Body.String())
	}
	bad := strings.Replace(body, `"password":"secret-fixture-encoded"`, `"password":"secret-fixture-encoded","password_env":"FIXTURE_ENV"`, 1)
	if w := call("PUT", "/api/upstreams", bad, true); w.Code != 400 || strings.Contains(w.Body.String(), "secret-fixture") {
		t.Fatal(w.Code, w.Body.String())
	}
	if w := call("GET", "/api/state", "", true); !strings.Contains(w.Body.String(), `"password_stored":true`) {
		t.Fatal("failed save erased credential")
	}
}
