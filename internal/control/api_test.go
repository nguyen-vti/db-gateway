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
