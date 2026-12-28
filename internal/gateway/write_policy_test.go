package gateway

import (
	"encoding/json"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nguyen-vti/db-gateway/internal/proxy"
)

func TestManagedWritePolicyDefaultsConfirmationPersistence(t *testing.T) {
	t.Setenv("DB_GATEWAY_SECRET_KEY", fixtureKey(32))
	t.Setenv("DB_GATEWAY_EXPERIMENTAL_MANAGED", "1")
	p := filepath.Join(t.TempDir(), "guard.db")
	g, e := OpenGateway(p)
	if e != nil {
		t.Fatal(e)
	}
	defer func() { g.Close() }()
	u := fixtureUpstream()
	u.User = "backend"
	u.Environment = "STG"
	if e = g.PutUpstream(u); e != nil {
		t.Fatal(e)
	}
	r := Route{ID: "m", Name: "Managed", Group: "fixture", Kind: "postgresql", Listen: free(t), Targets: map[string]string{"STG": u.ID}, Active: "STG", Mode: "managed", Managed: &proxy.ManagedConfig{GatewayUser: "service", Mappings: map[string]proxy.Mapping{"STG": {LogicalPrefix: "app_prod_", PhysicalPrefix: "app_stg_"}}}}
	pw := "fixture-only-password"
	if e = g.PutRouteWithPassword(r, &pw); e != nil {
		t.Fatal(e)
	}
	if !g.State().Routes[0].ReadOnly["STG"] {
		t.Fatal("STG must default read-only")
	}
	v := g.State().Version
	if e = g.SetWritePolicy(r.ID, "STG", true, "wrong"); e == nil || g.State().Version != v {
		t.Fatal("unconfirmed write enabled")
	}
	c, e := net.Dial("tcp", r.Listen)
	if e != nil {
		t.Fatal(e)
	}
	for i := 0; i < 100 && g.State().Routes[0].Pending == 0; i++ {
		time.Sleep(5 * time.Millisecond)
	}
	if e = g.SetWritePolicy(r.ID, "STG", true, "ENABLE WRITE m STG"); e == nil {
		t.Fatal("changed policy with pending session")
	}
	c.Close()
	for i := 0; i < 100 && g.State().Routes[0].Pending > 0; i++ {
		time.Sleep(5 * time.Millisecond)
	}
	if e = g.SetWritePolicy(r.ID, "STG", true, "ENABLE WRITE m STG"); e != nil {
		t.Fatal(e)
	}
	st := g.State()
	if st.Routes[0].ReadOnly["STG"] {
		t.Fatal("override not installed")
	}
	raw, _ := json.Marshal(st.Audit)
	if !strings.Contains(string(raw), "managed.write_policy") || !strings.Contains(string(raw), "STG → read-write") {
		t.Fatal("missing audit")
	}
	g.Close()
	g, e = OpenGateway(p)
	if e != nil {
		t.Fatal(e)
	}
	if g.State().Routes[0].ReadOnly["STG"] {
		t.Fatal("override did not persist")
	}
	if e = g.SetWritePolicy(r.ID, "STG", false, ""); e != nil {
		t.Fatal(e)
	}
	if !g.State().Routes[0].ReadOnly["STG"] {
		t.Fatal("disable failed")
	}
	if e = g.DeleteRoute(r.ID); e != nil {
		t.Fatal(e)
	}
	if _, ok := g.cfg.RouteReadOnly[r.ID]; ok {
		t.Fatal("orphan policy")
	}
}

func TestPolicyDoesNotTransferWriteOverrideAcrossMappingChange(t *testing.T) {
	old := Route{ID: "m", Mode: "managed", Targets: map[string]string{"stg": "s", "pre": "p"}, Managed: &proxy.ManagedConfig{GatewayUser: "service", Mappings: map[string]proxy.Mapping{"stg": {LogicalPrefix: "app_prod_", PhysicalPrefix: "app_stg_"}, "pre": {LogicalPrefix: "app_prod_", PhysicalPrefix: "app_pre_"}}}}
	c := config{RouteReadOnly: map[string]map[string]bool{"m": {"stg": false, "pre": true}}}
	next := cloneRoute(old)
	next.Managed.Mappings["stg"] = proxy.Mapping{LogicalPrefix: "app_prod_", PhysicalPrefix: "another_stg_"}
	next.Targets["pre"] = "p2"
	preservePolicies(&c, old, next)
	if !readOnly(c, next, "stg") {
		t.Fatal("write override transferred to changed logical mapping")
	}
	if !readOnly(c, next, "pre") {
		t.Fatal("explicit restriction lost on target change")
	}
	if !defaultReadOnly("STAGING") || defaultReadOnly("pre") {
		t.Fatal("default environment policy mismatch")
	}
}
