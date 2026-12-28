package gateway

import (
	"context"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"testing"
	"time"
)

func fixture(t *testing.T, mark string) string {
	t.Helper()
	l, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, e := l.Accept()
			if e != nil {
				return
			}
			go func() {
				defer c.Close()
				b := make([]byte, 1)
				for {
					if _, e := io.ReadFull(c, b); e != nil {
						return
					}
					if _, e = c.Write([]byte(mark)); e != nil {
						return
					}
				}
			}()
		}
	}()
	return l.Addr().String()
}
func free(t *testing.T) string {
	l, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	a := l.Addr().String()
	l.Close()
	return a
}
func openCore(t *testing.T) (*Gateway, string) {
	p := filepath.Join(t.TempDir(), "state.db")
	g, e := OpenGateway(p)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { g.Close() })
	return g, p
}
func request(t *testing.T, addr string) string {
	t.Helper()
	c, e := net.DialTimeout("tcp", addr, time.Second)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(time.Second))
	c.Write([]byte("x"))
	b := make([]byte, 1)
	if _, e = io.ReadFull(c, b); e != nil {
		t.Fatal(e)
	}
	return string(b)
}
func setup(t *testing.T, g *Gateway, kind string, stg, pre string) Route {
	t.Helper()
	for _, u := range []Upstream{{ID: kind + "-stg", Name: "STG", Kind: kind, Environment: "stg", Address: stg, Probe: "tcp"}, {ID: kind + "-pre", Name: "PRE", Kind: kind, Environment: "pre", Address: pre, Probe: "tcp"}} {
		if e := g.PutUpstream(u); e != nil {
			t.Fatal(e)
		}
	}
	r := Route{ID: kind, Name: kind, Kind: kind, Group: "mes", Listen: free(t), Targets: map[string]string{"stg": kind + "-stg", "pre": kind + "-pre"}, Active: "stg"}
	if e := g.PutRoute(r); e != nil {
		t.Fatal(e)
	}
	return r
}
func TestGroupSwitchPersistAndNoMixedRouting(t *testing.T) {
	g, p := openCore(t)
	var routes []Route
	for _, k := range []string{"postgresql", "redis", "mongodb", "clickhouse", "clickhouse-http"} {
		r := setup(t, g, k, fixture(t, "S"), fixture(t, "P"))
		routes = append(routes, r)
		if got := request(t, r.Listen); got != "S" {
			t.Fatal(got)
		}
	}
	if e := g.Switch(context.Background(), "mes", "pre", time.Second, false); e != nil {
		t.Fatal(e)
	}
	for _, r := range routes {
		if got := request(t, r.Listen); got != "P" {
			t.Fatal(got)
		}
	}
	g.Close()
	g2, e := OpenGateway(p)
	if e != nil {
		t.Fatal(e)
	}
	defer g2.Close()
	for _, r := range routes {
		if got := request(t, r.Listen); got != "P" {
			t.Fatal("lost persistent route", got)
		}
	}
}
func TestDrainTimeoutDoesNotSwitchAndForceDisconnects(t *testing.T) {
	g, _ := openCore(t)
	r := setup(t, g, "redis", fixture(t, "S"), fixture(t, "P"))
	c, e := net.Dial("tcp", r.Listen)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	c.Write([]byte("x"))
	b := make([]byte, 1)
	io.ReadFull(c, b)
	if string(b) != "S" {
		t.Fatal("wrong initial target")
	}
	if e = g.Switch(context.Background(), "mes", "pre", 100*time.Millisecond, false); e == nil {
		t.Fatal("expected drain timeout")
	}
	if got := request(t, r.Listen); got != "S" {
		t.Fatal(got)
	}
	if e = g.Switch(context.Background(), "mes", "pre", time.Second, true); e != nil {
		t.Fatal(e)
	}
	c.SetReadDeadline(time.Now().Add(time.Second))
	if _, e = c.Read(b); e == nil {
		t.Fatal("old socket remains")
	}
	if got := request(t, r.Listen); got != "P" {
		t.Fatal(got)
	}
}
func TestPreflightFailureLeavesEveryRouteUnchanged(t *testing.T) {
	g, _ := openCore(t)
	r1 := setup(t, g, "postgresql", fixture(t, "S"), fixture(t, "P"))
	r2 := setup(t, g, "redis", fixture(t, "S"), free(t))
	if e := g.Switch(context.Background(), "mes", "pre", time.Second, true); e == nil {
		t.Fatal("unreachable target accepted")
	}
	for _, r := range []Route{r1, r2} {
		if got := request(t, r.Listen); got != "S" {
			t.Fatal(got)
		}
	}
}
func TestRouteRejectCrossProtocolAndDuplicateListener(t *testing.T) {
	g, _ := openCore(t)
	r := setup(t, g, "redis", fixture(t, "S"), fixture(t, "P"))
	bad := r
	bad.ID = "other"
	bad.Name = "duplicate"
	if e := g.PutRoute(bad); e == nil {
		t.Fatal("duplicate listener accepted")
	}
	bad = r
	bad.Kind = "mongodb"
	if e := g.PutRoute(bad); e == nil {
		t.Fatal("mismatched protocol accepted")
	}
	if got := request(t, r.Listen); got != "S" {
		t.Fatal(fmt.Sprint(got))
	}
}

func TestExclusiveStore(t *testing.T) {
	g, p := openCore(t)
	second, e := OpenGateway(p)
	if e == nil {
		second.Close()
		t.Fatal("second controller opened same config database")
	}
	g.Close()
	second, e = OpenGateway(p)
	if e != nil {
		t.Fatal("lock was not released", e)
	}
	second.Close()
}
func TestSafeSwitchWaitsForSocketToDrain(t *testing.T) {
	g, _ := openCore(t)
	r := setup(t, g, "redis", fixture(t, "S"), fixture(t, "P"))
	c, e := net.Dial("tcp", r.Listen)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	c.Write([]byte("x"))
	b := make([]byte, 1)
	io.ReadFull(c, b)
	out := make(chan error, 1)
	go func() { out <- g.Switch(context.Background(), "mes", "pre", 2*time.Second, false) }()
	deadline := time.Now().Add(time.Second)
	for !g.State().Routes[0].Paused && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !g.State().Routes[0].Paused {
		t.Fatal("never entered drain")
	}
	pending := make(chan string, 1)
	go func() {
		conn, e := net.Dial("tcp", r.Listen)
		if e != nil {
			pending <- "dial failure"
			return
		}
		defer conn.Close()
		conn.SetDeadline(time.Now().Add(time.Second))
		conn.Write([]byte("x"))
		b := make([]byte, 1)
		_, e = io.ReadFull(conn, b)
		if e != nil {
			pending <- e.Error()
			return
		}
		pending <- string(b)
	}()
	select {
	case v := <-pending:
		t.Fatal("traffic passed before drain", v)
	case <-time.After(50 * time.Millisecond):
	}
	c.Close()
	if e := <-out; e != nil {
		t.Fatal(e)
	}
	if v := <-pending; v != "P" {
		t.Fatal("pending socket routed incorrectly", v)
	}
}
func TestPersistenceFailureLeavesOldRoute(t *testing.T) {
	g, _ := openCore(t)
	r := setup(t, g, "redis", fixture(t, "S"), fixture(t, "P"))
	g.store.db.Close()
	if e := g.Switch(context.Background(), "mes", "pre", time.Second, true); e == nil {
		t.Fatal("expected persistence failure")
	}
	if got := request(t, r.Listen); got != "S" {
		t.Fatal(got)
	}
}
func TestTargetDiesDuringDrainAborts(t *testing.T) {
	g, _ := openCore(t)
	target, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	defer target.Close()
	r := setup(t, g, "redis", fixture(t, "S"), target.Addr().String())
	c, e := net.Dial("tcp", r.Listen)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	c.Write([]byte("x"))
	b := make([]byte, 1)
	io.ReadFull(c, b)
	finished := make(chan error, 1)
	go func() { finished <- g.Switch(context.Background(), "mes", "pre", 2*time.Second, false) }()
	deadline := time.Now().Add(time.Second)
	for !g.State().Routes[0].Paused && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond * 5)
	}
	if !g.State().Routes[0].Paused {
		t.Fatal("no drain")
	}
	target.Close()
	c.Close()
	if e := <-finished; e == nil {
		t.Fatal("committed dead target after drain")
	}
	if got := request(t, r.Listen); got != "S" {
		t.Fatal(got)
	}
}
func TestConnectionCapRejectsNewSocketsWithoutInterruptingExisting(t *testing.T) {
	g, _ := openCore(t)
	r := setup(t, g, "redis", fixture(t, "S"), fixture(t, "P"))
	r.MaxConnections = 1
	if e := g.PutRoute(r); e != nil {
		t.Fatal(e)
	}
	c, e := net.Dial("tcp", r.Listen)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	c.Write([]byte("x"))
	b := make([]byte, 1)
	if _, e = io.ReadFull(c, b); e != nil {
		t.Fatal(e)
	}
	second, e := net.Dial("tcp", r.Listen)
	if e != nil {
		t.Fatal(e)
	}
	defer second.Close()
	second.SetDeadline(time.Now().Add(time.Second))
	second.Write([]byte("x"))
	if _, e = second.Read(b); e == nil {
		t.Fatal("second connection bypassed configured cap")
	}
	if g.State().Routes[0].Rejected != 1 {
		t.Fatal("reject metric not incremented")
	}
	c.Write([]byte("x"))
	if _, e = io.ReadFull(c, b); e != nil || string(b) != "S" {
		t.Fatal("existing connection interrupted", e)
	}
}
