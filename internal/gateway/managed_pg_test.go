package gateway

import (
	"encoding/json"
	"github.com/nguyen-vti/db-gateway/internal/proxy"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestManagedRouteConfig(t *testing.T) {
	t.Setenv("DB_GATEWAY_SECRET_KEY", fixtureKey(19))
	t.Setenv("DB_GATEWAY_EXPERIMENTAL_MANAGED", "1")
	path := filepath.Join(t.TempDir(), "managed.db")
	g, e := OpenGateway(path)
	if e != nil {
		t.Fatal(e)
	}
	defer func() { g.Close() }()
	u := fixtureUpstream()
	u.User = "backend"
	if e = g.PutUpstream(u); e != nil {
		t.Fatal(e)
	}
	r := Route{ID: "managed", Name: "Managed fixture", Group: "fixture", Kind: "postgresql", Listen: free(t), Targets: map[string]string{"stg": u.ID}, Active: "stg", Mode: "managed", Managed: &proxy.ManagedConfig{GatewayUser: "service", Mappings: map[string]proxy.Mapping{"stg": {LogicalPrefix: "app_prod_", PhysicalPrefix: "app_stg_"}}}}
	p := "fixture-route-secret!"
	if e = g.PutRoute(r); e == nil {
		t.Fatal("accepted managed route with no credential")
	}
	if e = g.PutRouteWithPassword(r, &p); e != nil {
		t.Fatal(e)
	}
	raw, _ := json.Marshal(g.State())
	if strings.Contains(string(raw), p) || strings.Contains(string(raw), g.cfg.RouteSecrets[r.ID]) || !strings.Contains(string(raw), `"password_stored":true`) {
		t.Fatal("unsafe route state")
	}
	if e = g.PutRoute(r); e != nil {
		t.Fatal("ordinary edit", e)
	}
	g.Close()
	g, e = OpenGateway(path)
	if e != nil {
		t.Fatal(e)
	}
	if g.State().Routes[0].Mode != "managed" {
		t.Fatal("mode not preserved")
	}
	if e = g.DeleteRoute(r.ID); e != nil {
		t.Fatal(e)
	}
	if len(g.cfg.RouteSecrets) != 0 {
		t.Fatal("orphan route credential")
	}
}

func TestManagedGuardAndImmutability(t *testing.T) {
	t.Setenv("DB_GATEWAY_SECRET_KEY", fixtureKey(25))
	t.Setenv("DB_GATEWAY_EXPERIMENTAL_MANAGED", "")
	g, e := OpenGateway(filepath.Join(t.TempDir(), "disabled.db"))
	if e != nil {
		t.Fatal(e)
	}
	defer g.Close()
	u := fixtureUpstream()
	u.User = "backend"
	if e = g.PutUpstream(u); e != nil {
		t.Fatal(e)
	}
	r := Route{ID: "managed", Name: "Managed fixture", Group: "fixture", Kind: "postgresql", Listen: free(t), Targets: map[string]string{"stg": u.ID}, Active: "stg", Mode: "managed", Managed: &proxy.ManagedConfig{GatewayUser: "service", Mappings: map[string]proxy.Mapping{"stg": {LogicalPrefix: "app_prod_", PhysicalPrefix: "app_stg_"}}}}
	p := "fixture-route-secret!"
	if e = g.PutRouteWithPassword(r, &p); e == nil {
		t.Fatal("managed accidentally enabled")
	}
	g.Close()
	t.Setenv("DB_GATEWAY_EXPERIMENTAL_MANAGED", "1")
	g, e = OpenGateway(filepath.Join(t.TempDir(), "enabled.db"))
	if e != nil {
		t.Fatal(e)
	}
	defer g.Close()
	if e = g.PutUpstream(u); e != nil {
		t.Fatal(e)
	}
	nonloop := r
	nonloop.Listen = "0.0.0.0:15432"
	if e = g.PutRouteWithPassword(nonloop, &p); e == nil {
		t.Fatal("nonloopback without TLS accepted")
	}
	if e = g.PutRouteWithPassword(r, &p); e != nil {
		t.Fatal(e)
	}
	change := r
	change.Mode = "transparent"
	change.Managed = nil
	if e = g.PutRoute(change); e == nil {
		t.Fatal("route mode changed in place")
	}
	// State/mapping objects are isolated snapshots, not shared mutable maps.
	state := g.State()
	state.Routes[0].Managed.Mappings["stg"] = proxy.Mapping{}
	if got, e := g.State().Routes[0].Managed.Mappings["stg"].Resolve("app_prod_users"); e != nil || got != "app_stg_users" {
		t.Fatal("state mutation changed route")
	}
}

func TestManagedCloseInterruptsIncompleteStartup(t *testing.T) {
	t.Setenv("DB_GATEWAY_SECRET_KEY", fixtureKey(26))
	t.Setenv("DB_GATEWAY_EXPERIMENTAL_MANAGED", "1")
	g, e := OpenGateway(filepath.Join(t.TempDir(), "close.db"))
	if e != nil {
		t.Fatal(e)
	}
	defer g.Close()
	u := fixtureUpstream()
	u.User = "backend"
	if e = g.PutUpstream(u); e != nil {
		t.Fatal(e)
	}
	r := Route{ID: "managed", Name: "Managed", Group: "fixture", Kind: "postgresql", Listen: free(t), Targets: map[string]string{"stg": u.ID}, Active: "stg", Mode: "managed", Managed: &proxy.ManagedConfig{GatewayUser: "service", Mappings: map[string]proxy.Mapping{"stg": {LogicalPrefix: "app_prod_", PhysicalPrefix: "app_stg_"}}}}
	p := "fixture-route-secret!"
	if e = g.PutRouteWithPassword(r, &p); e != nil {
		t.Fatal(e)
	}
	c, e := net.Dial("tcp", r.Listen)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	for i := 0; i < 100; i++ {
		if g.State().Routes[0].Pending > 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	done := make(chan struct{})
	go func() { g.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("close blocked on unauthenticated startup")
	}
}
