package gateway

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/nguyen-vti/db-gateway/internal/adapter"
)

func fixtureKey(b byte) string { return base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{b}, 32)) }
func fixtureUpstream() Upstream {
	return Upstream{ID: "fixture-stg", Name: "Fixture", Kind: "postgresql", Environment: "stg", Address: "127.0.0.1:15432", User: "test", Database: "postgres", Probe: "protocol"}
}
func TestEncryptedPasswordLifecycle(t *testing.T) {
	t.Setenv("DB_GATEWAY_SECRET_KEY", fixtureKey(31))
	path := filepath.Join(t.TempDir(), "config.db")
	g, e := OpenGateway(path)
	if e != nil {
		t.Fatal(e)
	}
	u := fixtureUpstream()
	password := "fixture-password-!not-real"
	if e = g.PutUpstreamWithPassword(u, &password); e != nil {
		t.Fatal(e)
	}
	if !g.State().Upstreams[0].PasswordStored {
		t.Fatal("missing stored indicator")
	}
	first := g.cfg.UpstreamSecrets[u.ID]
	if first == "" || bytes.Contains([]byte(first), []byte(password)) {
		t.Fatal("not encrypted")
	}
	if e = g.PutUpstreamWithPassword(u, &password); e != nil {
		t.Fatal(e)
	}
	if g.cfg.UpstreamSecrets[u.ID] == first {
		t.Fatal("nonce reused")
	}
	if e = g.PutUpstream(u); e != nil {
		t.Fatal(e)
	}
	if !g.State().Upstreams[0].PasswordStored {
		t.Fatal("ordinary edit erased credentials")
	}
	view, _ := json.Marshal(g.State())
	if bytes.Contains(view, []byte(password)) || bytes.Contains(view, []byte(g.cfg.UpstreamSecrets[u.ID])) {
		t.Fatal("credential leaked")
	}
	resolved, e := g.resolveUpstream(u)
	if e != nil {
		t.Fatal(e)
	}
	p, _, e := adapter.Credentials(resolved)
	if e != nil || p != password {
		t.Fatal("resolved incorrect password")
	}
	g.Close()
	raw, e := os.ReadFile(path)
	if e != nil {
		t.Fatal(e)
	}
	if bytes.Contains(raw, []byte(password)) {
		t.Fatal("plaintext in SQLite")
	}
	t.Setenv("DB_GATEWAY_SECRET_KEY", "")
	if opened, e := OpenGateway(path); e == nil {
		opened.Close()
		t.Fatal("accepted missing key")
	}
	t.Setenv("DB_GATEWAY_SECRET_KEY", fixtureKey(32))
	if opened, e := OpenGateway(path); e == nil {
		opened.Close()
		t.Fatal("accepted wrong key")
	}
	t.Setenv("DB_GATEWAY_SECRET_KEY", fixtureKey(31))
	g, e = OpenGateway(path)
	if e != nil {
		t.Fatal(e)
	}
	defer g.Close()
	resolved, e = g.resolveUpstream(u)
	if e != nil {
		t.Fatal(e)
	}
	p, _, e = adapter.Credentials(resolved)
	if e != nil || p != password {
		t.Fatal("password did not persist")
	}
	u.PasswordEnv = "CI_FIXTURE_ENV"
	t.Setenv(u.PasswordEnv, "env-fixture")
	if e = g.PutUpstream(u); e == nil {
		t.Fatal("accepted env plus retained password")
	}
	empty := ""
	if e = g.PutUpstreamWithPassword(u, &empty); e != nil {
		t.Fatal(e)
	}
	if g.State().Upstreams[0].PasswordStored {
		t.Fatal("unable to clear password")
	}
	resolved, e = g.resolveUpstream(u)
	if e != nil {
		t.Fatal(e)
	}
	p, _, e = adapter.Credentials(resolved)
	if e != nil || p != "env-fixture" {
		t.Fatal("env compatibility failed")
	}
	u.PasswordEnv = ""
	if e = g.PutUpstreamWithPassword(u, &password); e != nil {
		t.Fatal(e)
	}
	if e = g.DeleteUpstream(u.ID); e != nil {
		t.Fatal(e)
	}
	if len(g.cfg.UpstreamSecrets) != 0 {
		t.Fatal("orphan credential")
	}
}

func TestCiphertextContextAndTampering(t *testing.T) {
	t.Setenv("DB_GATEWAY_SECRET_KEY", fixtureKey(31))
	g, e := OpenGateway(filepath.Join(t.TempDir(), "config.db"))
	if e != nil {
		t.Fatal(e)
	}
	defer g.Close()
	u := fixtureUpstream()
	password := "never-a-real-secret"
	if e = g.PutUpstreamWithPassword(u, &password); e != nil {
		t.Fatal(e)
	}
	ct := g.cfg.UpstreamSecrets[u.ID]
	if _, e = g.store.openPassword("other-id", ct); e == nil {
		t.Fatal("credential moved to other upstream")
	}
	data, e := base64.StdEncoding.DecodeString(ct)
	if e != nil {
		t.Fatal(e)
	}
	data[len(data)-1] ^= 1
	if _, e = g.store.openPassword(u.ID, base64.StdEncoding.EncodeToString(data)); e == nil {
		t.Fatal("tampered ciphertext accepted")
	}
}

func TestPasswordKeyAbsentDoesNotBreakLegacy(t *testing.T) {
	t.Setenv("DB_GATEWAY_SECRET_KEY", "")
	g, e := OpenGateway(filepath.Join(t.TempDir(), "config.db"))
	if e != nil {
		t.Fatal(e)
	}
	defer g.Close()
	u := fixtureUpstream()
	p := "fixture"
	if e = g.PutUpstreamWithPassword(u, &p); e == nil {
		t.Fatal("accepted encryption without key")
	}
	if len(g.State().Upstreams) != 0 {
		t.Fatal("failed write modified config")
	}
	if e = g.PutUpstream(u); e != nil {
		t.Fatal(e)
	}
	if g.State().Upstreams[0].PasswordStored {
		t.Fatal("unexpected secret")
	}
}
