package gateway

import (
	"crypto/tls"
	"encoding/json"
	"errors"
	"net"
	"os"

	"github.com/nguyen-vti/db-gateway/internal/proxy"
	"github.com/nguyen-vti/db-gateway/internal/proxy/mongodb"
	"github.com/nguyen-vti/db-gateway/internal/proxy/postgresql"
)

func mode(r Route) string {
	if r.Mode == "" {
		return proxy.Transparent
	}
	return r.Mode
}
func cloneRoute(r Route) Route {
	r.Targets = cloneTargets(r.Targets)
	r.Managed = r.Managed.Clone()
	return r
}
func managedSettings() (bool, *tls.Config, error) {
	cert, key := os.Getenv("DB_GATEWAY_MANAGED_TLS_CERT"), os.Getenv("DB_GATEWAY_MANAGED_TLS_KEY")
	enabled := os.Getenv("DB_GATEWAY_EXPERIMENTAL_MANAGED") == "1"
	if (cert == "") != (key == "") {
		return false, nil, errors.New("managed TLS requires both certificate and key")
	}
	if cert == "" {
		return enabled, nil, nil
	}
	pair, e := tls.LoadX509KeyPair(cert, key)
	if e != nil {
		return false, nil, errors.New("managed TLS certificate or key invalid")
	}
	return enabled, &tls.Config{Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS12}, nil
}
func (g *Gateway) validateManaged(r Route) error {
	if mode(r) != proxy.Managed {
		return nil
	}
	if !g.managedEnabled {
		return errors.New("managed routes are experimental; explicitly enable DB_GATEWAY_EXPERIMENTAL_MANAGED=1")
	}
	h, _, _ := net.SplitHostPort(r.Listen)
	if g.managedTLS == nil && (net.ParseIP(h) == nil || !net.ParseIP(h).IsLoopback()) {
		return errors.New("non-loopback managed listener requires TLS")
	}
	return nil
}
func (g *Gateway) newRuntime(r Route, l net.Listener) *runtimeRoute {
	rt := &runtimeRoute{route: r, listener: l, sessions: map[*session]struct{}{}}
	if mode(r) == proxy.Managed {
		if r.Kind == "postgresql" {
			rt.pg = postgresql.New(g.managedTLS)
			rt.handshakes = map[net.Conn]struct{}{}
		}
		if r.Kind == "mongodb" {
			rt.mongo = mongodb.New(g.managedTLS)
		}
	}
	return rt
}
func (g *Gateway) routeVerifier(r Route) (proxy.Verifier, error) {
	ct, ok := g.cfg.RouteSecrets[r.ID]
	if !ok {
		return proxy.Verifier{}, errors.New("managed route missing gateway credential")
	}
	raw, e := g.store.openPassword("managed-route:"+r.ID, ct)
	if e != nil {
		return proxy.Verifier{}, e
	}
	var v proxy.Verifier
	if e = json.Unmarshal([]byte(raw), &v); e != nil {
		return proxy.Verifier{}, errors.New("invalid managed route credential")
	}
	return v, v.Validate()
}
func (g *Gateway) setRouteCredential(c *config, r Route, password *string) error {
	if mode(r) != proxy.Managed {
		if password != nil {
			return errors.New("transparent route cannot have a managed password")
		}
		return nil
	}
	if password == nil {
		if _, ok := c.RouteSecrets[r.ID]; !ok {
			return errors.New("managed route requires gateway password")
		}
		if old, ok := g.cfg.Routes[r.ID]; ok && old.Managed.GatewayUser != r.Managed.GatewayUser {
			return errors.New("changing gateway user requires a new password")
		}
		return nil
	}
	v, e := proxy.NewVerifier(r.Managed.GatewayUser, *password)
	if e != nil {
		return e
	}
	raw, e := json.Marshal(v)
	if e != nil {
		return e
	}
	ct, e := g.store.sealPassword("managed-route:"+r.ID, string(raw))
	if e != nil {
		return e
	}
	c.RouteSecrets[r.ID] = ct
	return nil
}

// Mongo's sequential frame relay counts delivered frontend transport bytes,
// including handshake, without inspecting application payload for analytics.
type countedConn struct {
	net.Conn
	in, out uint64
}

func (c *countedConn) Read(b []byte) (int, error) {
	n, e := c.Conn.Read(b)
	c.in += uint64(n)
	return n, e
}
func (c *countedConn) Write(b []byte) (int, error) {
	n, e := c.Conn.Write(b)
	c.out += uint64(n)
	return n, e
}

// managedBusy is called with the gateway mutex held.
func (rt *runtimeRoute) managedBusy() bool {
	return rt.pgUncertain || (rt.mongo != nil && rt.mongo.DrainBusy())
}
