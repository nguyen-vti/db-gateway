package control

import (
	"github.com/nguyen-vti/db-gateway/internal/gateway"
	"net"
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

func TestWritePolicyRequiresExplicitConfirmation(t *testing.T) {
	t.Setenv("DB_GATEWAY_SECRET_KEY", "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=")
	t.Setenv("DB_GATEWAY_EXPERIMENTAL_MANAGED", "1")
	g, e := gateway.OpenGateway(filepath.Join(t.TempDir(), "guard.db"))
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
	u := call("PUT", "/api/upstreams", `{"id":"x","name":"Fixture","kind":"mongodb","environment":"stg","address":"127.0.0.1:27017","user":"fixture","database":"admin","probe":"protocol","password":"fixture-only"}`, true)
	if u.Code != 200 {
		t.Fatal(u.Body.String())
	}
	l, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	listen := l.Addr().String()
	l.Close()
	body := `{"id":"m","name":"Fixture","group":"g","kind":"mongodb","listen":"` + listen + `","targets":{"stg":"x"},"active":"stg","mode":"managed","managed":{"gateway_user":"service","mappings":{"stg":{"logical_prefix":"app_prod_","physical_prefix":"app_stg_"}}},"managed_password":"fixture-long-password"}`
	if w := call("PUT", "/api/routes", body, true); w.Code != 200 {
		t.Fatal(w.Body.String())
	}
	for _, b := range []string{`{"environment":"stg"}`, `{"environment":"stg","allow_write":true}`, `{"environment":"other","allow_write":true,"confirmation":"ENABLE WRITE m other"}`} {
		if w := call("POST", "/api/routes/m/write-policy", b, true); w.Code != 400 {
			t.Fatal(w.Code, w.Body.String())
		}
	}
	if w := call("POST", "/api/routes/m/write-policy", `{"environment":"stg","allow_write":true,"confirmation":"ENABLE WRITE m stg"}`, false); w.Code != 401 {
		t.Fatal(w.Code)
	}
	if w := call("POST", "/api/routes/m/write-policy", `{"environment":"stg","allow_write":true,"confirmation":"ENABLE WRITE m stg"}`, true); w.Code != 200 {
		t.Fatal(w.Body.String())
	}
	if w := call("GET", "/api/state", "", true); !strings.Contains(w.Body.String(), `"read_only":{"stg":false}`) || !strings.Contains(w.Body.String(), "managed.write_policy") {
		t.Fatal(w.Body.String())
	}
	injected := strings.TrimSuffix(body, "}") + `,"read_only":{"stg":false}}`
	if w := call("PUT", "/api/routes", injected, true); w.Code != 400 {
		t.Fatal("policy injection accepted")
	}
}
