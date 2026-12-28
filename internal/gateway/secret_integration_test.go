package gateway

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// Opt-in; use only disposable local PostgreSQL/MongoDB instances with
// authentication enabled. This test changes only its own gateway config.
func TestRealStoredCredentials(t *testing.T) {
	if os.Getenv("DBGW_REAL_SECRET") != "1" {
		t.Skip("requires disposable password-protected DB fixtures")
	}
	password := os.Getenv("DBGW_FIXTURE_PASSWORD")
	if password == "" {
		t.Fatal("missing fixture password")
	}
	t.Setenv("DB_GATEWAY_SECRET_KEY", fixtureKey(12))
	path := filepath.Join(t.TempDir(), "config.db")
	g, e := OpenGateway(path)
	if e != nil {
		t.Fatal(e)
	}
	fixtures := []Upstream{
		{ID: "pg", Name: "Fixture PostgreSQL", Kind: "postgresql", Environment: "stg", Address: os.Getenv("DBGW_SECRET_PG"), User: "fixture", Database: "postgres", Probe: "protocol"},
		{ID: "mongo", Name: "Fixture MongoDB", Kind: "mongodb", Environment: "stg", Address: os.Getenv("DBGW_SECRET_MONGO"), User: "fixture", Database: "admin", Probe: "protocol"},
	}
	probe := func(id string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return g.ProbeUpstream(ctx, id)
	}
	for _, u := range fixtures {
		if u.Address == "" {
			g.Close()
			t.Fatal("missing fixture endpoint")
		}
		wrong := "fixture-invalid-password"
		if e = g.PutUpstreamWithPassword(u, &wrong); e != nil {
			g.Close()
			t.Fatal(e)
		}
		if e = probe(u.ID); e == nil {
			g.Close()
			t.Fatal("wrong password accepted", u.Kind)
		}
		if e = g.PutUpstreamWithPassword(u, &password); e != nil {
			g.Close()
			t.Fatal(e)
		}
		if e = probe(u.ID); e != nil {
			g.Close()
			t.Fatal(u.Kind, e)
		}
		t.Log("verified wrong and correct stored credentials:", u.Kind)
	}
	g.Close()
	g, e = OpenGateway(path)
	if e != nil {
		t.Fatal(e)
	}
	defer g.Close()
	for _, u := range fixtures {
		if e = probe(u.ID); e != nil {
			t.Fatal("after restart", u.Kind, e)
		}
	}
}
