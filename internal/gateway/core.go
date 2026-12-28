package gateway

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"github.com/nguyen-vti/db-gateway/internal/adapter"
	"github.com/nguyen-vti/db-gateway/internal/adapters"
	"github.com/nguyen-vti/db-gateway/internal/analytics"
	"github.com/nguyen-vti/db-gateway/internal/proxy"
	"github.com/nguyen-vti/db-gateway/internal/proxy/mongodb"
	"github.com/nguyen-vti/db-gateway/internal/proxy/postgresql"
	"io"
	"net"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type Upstream = adapter.Upstream
type Route struct {
	ID             string               `json:"id"`
	Name           string               `json:"name"`
	Kind           string               `json:"kind"`
	Group          string               `json:"group"`
	Listen         string               `json:"listen"`
	Targets        map[string]string    `json:"targets"`
	Active         string               `json:"active"`
	MaxConnections int                  `json:"max_connections"`
	Mode           string               `json:"mode,omitempty"`
	Managed        *proxy.ManagedConfig `json:"managed,omitempty"`
}
type Audit struct {
	Timestamp string `json:"timestamp"`
	Action    string `json:"action"`
	Subject   string `json:"subject"`
	Detail    string `json:"detail"`
	Outcome   string `json:"outcome"`
}
type RouteView struct {
	Route
	Connections      int             `json:"connections"`
	Pending          int             `json:"pending"`
	Rejected         uint64          `json:"rejected"`
	Accepted         uint64          `json:"accepted"`
	Errors           uint64          `json:"errors"`
	BytesIn          uint64          `json:"bytes_in"`
	BytesOut         uint64          `json:"bytes_out"`
	Paused           bool            `json:"paused"`
	ManagedWork      bool            `json:"managed_work,omitempty"`
	UncertainOutcome bool            `json:"uncertain_outcome,omitempty"`
	ReadOnly         map[string]bool `json:"read_only,omitempty"`
}
type State struct {
	Upstreams []Upstream  `json:"upstreams"`
	Routes    []RouteView `json:"routes"`
	Audit     []Audit     `json:"audit"`
	Version   int64       `json:"version"`
}
type config struct {
	Upstreams       map[string]Upstream        `json:"upstreams"`
	Routes          map[string]Route           `json:"routes"`
	Version         int64                      `json:"version"`
	UpstreamSecrets map[string]string          `json:"upstream_secrets,omitempty"`
	RouteSecrets    map[string]string          `json:"route_secrets,omitempty"`
	RouteReadOnly   map[string]map[string]bool `json:"route_read_only,omitempty"`
}
type runtimeRoute struct {
	route                                   Route
	pg                                      *postgresql.Proxy
	mongo                                   *mongodb.Proxy
	handshakes                              map[net.Conn]struct{}
	listener                                net.Listener
	sessions                                map[*session]struct{}
	paused, closed, forceDrain, pgUncertain bool
	inflight                                int
	rejected                                atomic.Uint64
	accepted, failures, bytesIn, bytesOut   atomic.Uint64
}
type session struct {
	client, backend net.Conn
	mu              sync.Mutex
	ctx             context.Context
	cancel          context.CancelFunc
	closed          bool
	pgDrain         *postgresql.DrainSession
}

func (s *session) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.closed = true
	s.cancel()
	s.client.Close()
	if s.backend != nil {
		s.backend.Close()
	}
}
func (s *session) attach(c net.Conn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		c.Close()
		return false
	}
	s.backend = c
	return true
}

type Gateway struct {
	ops            sync.Mutex
	mu             sync.Mutex
	cfg            config
	store          *Store
	Queries        *analytics.Manager
	runtime        map[string]*runtimeRoute
	changed        chan struct{}
	done           chan struct{}
	closed         bool
	workers        sync.WaitGroup
	managedEnabled bool
	managedTLS     *tls.Config
}

var slug = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,62}$`)
var envKey = regexp.MustCompile(`^[A-Z_][A-Z0-9_]{0,127}$`)

func validKind(k string) bool { return adapters.Supports(k) }
func validateAddr(a string, listen bool) error {
	h, p, e := net.SplitHostPort(a)
	if e != nil || h == "" || strings.ContainsAny(h, " \t\r\n/?#@%") {
		return fmt.Errorf("address must be host:port (IPv6 in brackets)")
	}
	n, e := strconv.Atoi(p)
	if e != nil || n < 1 || n > 65535 {
		return errors.New("invalid port")
	}
	if listen && net.ParseIP(h) == nil {
		return errors.New("listen must use explicit IP address")
	}
	return nil
}
func validateUpstream(u Upstream) error {
	if !slug.MatchString(u.ID) || !slug.MatchString(u.Environment) || !validKind(u.Kind) || len(u.Name) == 0 || len(u.Name) > 120 {
		return errors.New("invalid upstream ID, name, kind or environment")
	}
	if e := validateAddr(u.Address, false); e != nil {
		return e
	}
	if u.Probe != "tcp" && u.Probe != "protocol" {
		return errors.New("probe must be protocol or tcp")
	}
	if u.PasswordEnv != "" && !envKey.MatchString(u.PasswordEnv) {
		return errors.New("invalid password environment variable")
	}
	if len(u.User) > 100 || len(u.Database) > 100 {
		return errors.New("user/database too long")
	}
	return nil
}
func limit(r Route) int {
	if r.MaxConnections == 0 {
		return 1024
	}
	return r.MaxConnections
}
func validateRoute(c config, r Route) error {
	switch mode(r) {
	case proxy.Transparent:
		if r.Managed != nil {
			return errors.New("transparent route cannot have managed configuration")
		}
	case proxy.Managed:
		if r.Kind != "postgresql" && r.Kind != "mongodb" {
			return errors.New("managed mode currently supports PostgreSQL and MongoDB only")
		}
		if e := r.Managed.Validate(r.Targets); e != nil {
			return e
		}
		if r.Kind == "mongodb" {
			for _, m := range r.Managed.Mappings {
				if e := mongodb.ValidateMapping(m); e != nil {
					return e
				}
			}
		}
	default:
		return errors.New("invalid route mode")
	}
	if limit(r) < 1 || limit(r) > 100000 {
		return errors.New("max_connections must be between 1 and 100000")
	}
	if !slug.MatchString(r.ID) || !slug.MatchString(r.Group) || !validKind(r.Kind) || r.Name == "" || len(r.Name) > 120 {
		return errors.New("invalid route ID, name, group or kind")
	}
	if err := validateAddr(r.Listen, true); err != nil {
		return err
	}
	if len(r.Targets) == 0 || r.Targets[r.Active] == "" {
		return errors.New("active environment must have an upstream")
	}
	for env, id := range r.Targets {
		u, ok := c.Upstreams[id]
		if !ok || u.Kind != r.Kind || u.Environment != env {
			return errors.New("target missing or environment/protocol mismatch")
		}
		if mode(r) == proxy.Managed && (u.User == "" || u.Probe != "protocol") {
			return errors.New("managed upstream requires explicit authentication and protocol preflight")
		}
		if u.Address == r.Listen {
			return errors.New("route cannot target itself")
		}
	}
	for id, other := range c.Routes {
		if id == r.ID {
			continue
		}
		if other.Listen == r.Listen {
			return errors.New("duplicate listen address")
		}
		if other.Group == r.Group && other.Active != r.Active {
			return errors.New("routes in group must share active environment")
		}
		for _, target := range other.Targets {
			if c.Upstreams[target].Address == r.Listen {
				return errors.New("upstream cannot target a gateway listener")
			}
		}
		for _, target := range r.Targets {
			if c.Upstreams[target].Address == other.Listen {
				return errors.New("upstream cannot target a gateway listener")
			}
		}
	}
	return nil
}
func clone(c config) config {
	out := config{Upstreams: map[string]Upstream{}, Routes: map[string]Route{}, Version: c.Version, UpstreamSecrets: map[string]string{}, RouteSecrets: map[string]string{}, RouteReadOnly: map[string]map[string]bool{}}
	for id, envs := range c.RouteReadOnly {
		out.RouteReadOnly[id] = map[string]bool{}
		for env, ro := range envs {
			out.RouteReadOnly[id][env] = ro
		}
	}
	for k, v := range c.RouteSecrets {
		out.RouteSecrets[k] = v
	}
	for k, v := range c.UpstreamSecrets {
		out.UpstreamSecrets[k] = v
	}
	for k, v := range c.Upstreams {
		out.Upstreams[k] = v
	}
	for k, v := range c.Routes {
		out.Routes[k] = cloneRoute(v)
	}
	return out
}
func cloneTargets(m map[string]string) map[string]string {
	out := map[string]string{}
	for k, v := range m {
		out[k] = v
	}
	return out
}
func OpenGateway(path string) (*Gateway, error) {
	s, e := OpenStore(path)
	if e != nil {
		return nil, e
	}
	c, e := s.load()
	if e != nil {
		s.close()
		return nil, e
	}
	for id, encoded := range c.UpstreamSecrets {
		u, ok := c.Upstreams[id]
		if !ok || u.PasswordEnv != "" {
			s.close()
			return nil, errors.New("invalid stored credential association")
		}
		if _, e = s.openPassword(id, encoded); e != nil {
			s.close()
			return nil, e
		}
	}
	enabled, tlsConfig, e := managedSettings()
	if e != nil {
		s.close()
		return nil, e
	}
	qm, e := analytics.NewManager(s.db)
	if e != nil {
		s.close()
		return nil, e
	}
	g := &Gateway{managedEnabled: enabled, managedTLS: tlsConfig, Queries: qm, store: s, cfg: c, runtime: map[string]*runtimeRoute{}, changed: make(chan struct{}), done: make(chan struct{})}
	for _, u := range c.Upstreams {
		if e = validateUpstream(u); e != nil {
			g.Close()
			return nil, e
		}
	}
	for id, envs := range c.RouteReadOnly {
		r, ok := c.Routes[id]
		if !ok || mode(r) != proxy.Managed {
			g.Close()
			return nil, errors.New("invalid managed write policy association")
		}
		for env := range envs {
			if _, ok := r.Targets[env]; !ok {
				g.Close()
				return nil, errors.New("invalid managed write policy environment")
			}
		}
	}
	for id := range c.RouteSecrets {
		r, ok := c.Routes[id]
		if !ok || mode(r) != proxy.Managed {
			g.Close()
			return nil, errors.New("invalid managed credential association")
		}
	}
	for _, r := range c.Routes {
		if e = g.validateManaged(r); e != nil {
			g.Close()
			return nil, e
		}
		if mode(r) == proxy.Managed {
			if _, e = g.routeVerifier(r); e != nil {
				g.Close()
				return nil, e
			}
		}
		if e = validateRoute(c, r); e != nil {
			g.Close()
			return nil, e
		}
		l, err := net.Listen("tcp", r.Listen)
		if err != nil {
			g.Close()
			return nil, fmt.Errorf("listen %s: %w", r.ID, err)
		}
		rt := g.newRuntime(r, l)
		g.runtime[r.ID] = rt
	}
	for _, rt := range g.runtime {
		g.start(rt)
	}
	return g, nil
}
func (g *Gateway) signal() { close(g.changed); g.changed = make(chan struct{}) }
func (g *Gateway) start(rt *runtimeRoute) {
	g.workers.Add(1)
	go func() {
		defer g.workers.Done()
		for {
			c, e := rt.listener.Accept()
			if e != nil {
				return
			}
			g.mu.Lock()
			overLimit := rt.inflight >= limit(rt.route)
			// Reserve a small bounded handshake budget for authenticated
			// cancellation packets at the connection limit. Normal connections
			// in that reserve are rejected before backend auth.
			if g.closed || rt.closed || (overLimit && (rt.pg == nil || rt.inflight >= limit(rt.route)+8)) {
				rt.rejected.Add(1)
				g.mu.Unlock()
				c.Close()
				continue
			}
			rt.inflight++
			if rt.pg != nil {
				rt.handshakes[c] = struct{}{}
			}
			g.mu.Unlock()
			g.workers.Add(1)
			go func() {
				defer g.workers.Done()
				defer func() { g.mu.Lock(); rt.inflight--; g.signal(); g.mu.Unlock() }()
				g.forward(rt, c, overLimit)
			}()
		}
	}()
}
func (g *Gateway) forward(rt *runtimeRoute, c net.Conn, overLimit bool) {
	defer c.Close()
	// Parse managed startup before admission; cancel packets bypass the pause barrier.
	var front *postgresql.Client
	if rt.pg != nil {
		var e error
		front, e = rt.pg.Begin(c)
		g.mu.Lock()
		delete(rt.handshakes, c)
		g.mu.Unlock()
		if e != nil {
			rt.failures.Add(1)
			return
		}
		if front == nil {
			return
		}
		if overLimit {
			rt.rejected.Add(1)
			front.RejectLimit()
			return
		}

	}
	var route Route
	var ro bool
	var verifier proxy.Verifier
	var resolveErr error
	var s *session
	var unregisterMongo func()
	var u Upstream
	deadline := time.NewTimer(30 * time.Second)
	defer deadline.Stop()
	for {
		g.mu.Lock()
		if g.closed || rt.closed {
			g.mu.Unlock()
			return
		}
		if !rt.paused || (rt.mongo != nil && !rt.forceDrain && rt.mongo.DrainBusy()) {
			ctx, cancel := context.WithCancel(context.Background())
			s = &session{client: c, ctx: ctx, cancel: cancel}
			rt.sessions[s] = struct{}{}
			if rt.pg != nil {
				s.pgDrain = postgresql.NewDrainSession(s.close)
			}
			if rt.mongo != nil {
				unregisterMongo = rt.mongo.RegisterDrainSession(s.close)
			}
			route = cloneRoute(rt.route)
			ro = readOnly(g.cfg, route, route.Active)
			u = g.cfg.Upstreams[route.Targets[route.Active]]
			if rt.pg != nil || rt.mongo != nil {
				u, resolveErr = g.resolveUpstream(u)
				if resolveErr == nil {
					verifier, resolveErr = g.routeVerifier(route)
				}
			}
			rt.accepted.Add(1)
			g.mu.Unlock()
			break
		}
		wait := g.changed
		g.mu.Unlock()
		select {
		case <-wait:
		case <-g.done:
			return
		case <-deadline.C:
			return
		}
	}
	defer func() {
		s.close()
		if unregisterMongo != nil {
			unregisterMongo()
		}
		g.mu.Lock()
		delete(rt.sessions, s)
		if s.pgDrain != nil && s.pgDrain.UnknownOutcome() {
			rt.pgUncertain = true
		}
		g.signal()
		g.mu.Unlock()
	}()
	if rt.mongo != nil {
		if resolveErr != nil {
			rt.failures.Add(1)
			return
		}
		counter := &countedConn{Conn: c}
		defer func() { rt.bytesIn.Add(counter.in); rt.bytesOut.Add(counter.out) }()
		if e := rt.mongo.Serve(s.ctx, counter, route.Managed.GatewayUser, verifier, route.Managed.Mappings[route.Active], u, ro, s.attach); e != nil && s.ctx.Err() == nil {
			rt.failures.Add(1)
		}
		return
	}
	var b net.Conn
	var e error
	if rt.pg != nil {
		if resolveErr != nil {
			rt.failures.Add(1)
			return
		}
		var release func()
		b, release, e = rt.pg.Connect(s.ctx, front, route.Managed.GatewayUser, verifier, route.Managed.Mappings[route.Active], u, ro)
		if release != nil {
			defer release()
		}
		c = front.Conn
	} else {
		dialer := net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}
		b, e = dialer.DialContext(s.ctx, "tcp", u.Address)
	}
	if e != nil {
		if s.ctx.Err() == nil {
			rt.failures.Add(1)
		}
		return
	}
	if !s.attach(b) {
		return
	}
	if s.pgDrain != nil {
		s.pgDrain.Ready()
	}
	type result struct {
		n   int64
		err error
		out bool
	}
	ch := make(chan result, 2)
	copyOne := func(dst, src net.Conn, out bool) {
		var n int64
		var e error
		if s.pgDrain != nil {
			n, e = s.pgDrain.Relay(dst, src, !out)
		} else {
			n, e = io.Copy(dst, src)
		}
		if tcp, ok := dst.(*net.TCPConn); ok {
			tcp.CloseWrite()
		}
		ch <- result{n, e, out}
	}
	go copyOne(b, c, false)
	go copyOne(c, b, true)
	first := <-ch
	if rt.pg != nil || first.err != nil {
		s.close()
	}
	second := <-ch
	for _, x := range []result{first, second} {
		if x.out {
			rt.bytesOut.Add(uint64(x.n))
		} else {
			rt.bytesIn.Add(uint64(x.n))
		}
	}
}
func (g *Gateway) Close() {
	g.ops.Lock()
	defer g.ops.Unlock()
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return
	}
	g.closed = true
	close(g.done)
	for _, rt := range g.runtime {
		rt.closed = true
		rt.listener.Close()
		for c := range rt.handshakes {
			c.Close()
		}
		for s := range rt.sessions {
			s.close()
		}
	}
	g.signal()
	g.mu.Unlock()
	g.workers.Wait()
	g.Queries.Close()
	g.store.close()
}
func (g *Gateway) commit(c config, a Audit) error {
	c.Version = g.cfg.Version + 1
	if e := g.store.save(c, a); e != nil {
		return e
	}
	g.cfg = c
	return nil
}
func event(action, id, detail, outcome string) Audit {
	return Audit{time.Now().UTC().Format(time.RFC3339Nano), action, id, detail, outcome}
}
func (g *Gateway) PutUpstream(u Upstream) error {
	return g.PutUpstreamWithPassword(u, nil)
}

// A nil password preserves the stored credential; an explicit empty value
// removes it. The environment reference and stored secret are mutually exclusive.
func (g *Gateway) PutUpstreamWithPassword(u Upstream, password *string) error {
	u = u.WithoutResolvedPassword()
	u.PasswordStored = false
	if u.Probe == "" {
		u.Probe = "protocol"
	}
	if e := validateUpstream(u); e != nil {
		return e
	}
	g.ops.Lock()
	defer g.ops.Unlock()
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return errors.New("gateway closed")
	}
	if g.Queries.Running(u.ID) {
		return errors.New("stop query capture before editing upstream")
	}
	for _, r := range g.cfg.Routes {
		for _, id := range r.Targets {
			if id == u.ID {
				old := g.cfg.Upstreams[id]
				if rt := g.runtime[r.ID]; rt != nil && r.Active != "" && r.Targets[r.Active] == u.ID && mode(r) == proxy.Managed && (rt.inflight > 0 || rt.managedBusy()) {
					return errors.New("close active and pending connections and resolve managed work before editing active upstream")
				}
				if old.Kind != u.Kind || old.Environment != u.Environment || old.Address != u.Address {
					return errors.New("referenced upstream destination is immutable; create a new upstream")
				}
			}
		}
	}
	c := clone(g.cfg)
	if password != nil {
		if *password == "" {
			delete(c.UpstreamSecrets, u.ID)
		} else {
			if u.PasswordEnv != "" {
				return errors.New("choose stored password or password_env, not both")
			}
			encoded, e := g.store.sealPassword(u.ID, *password)
			if e != nil {
				return e
			}
			c.UpstreamSecrets[u.ID] = encoded
		}
	}
	if _, ok := c.UpstreamSecrets[u.ID]; ok && u.PasswordEnv != "" {
		return errors.New("clear the stored password before enabling password_env")
	}
	c.Upstreams[u.ID] = u
	return g.commit(c, event("upstream.save", u.ID, u.Environment, "ok"))
}
func (g *Gateway) DeleteUpstream(id string) error {
	g.ops.Lock()
	defer g.ops.Unlock()
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return errors.New("gateway closed")
	}
	if g.Queries.Running(id) {
		return errors.New("stop query capture before deleting upstream")
	}
	if _, ok := g.cfg.Upstreams[id]; !ok {
		return errors.New("unknown upstream")
	}
	for _, r := range g.cfg.Routes {
		for _, t := range r.Targets {
			if t == id {
				return errors.New("upstream is in use")
			}
		}
	}
	c := clone(g.cfg)
	delete(c.Upstreams, id)
	delete(c.UpstreamSecrets, id)
	return g.commit(c, event("upstream.delete", id, "", "ok"))
}
func (g *Gateway) PutRoute(r Route) error { return g.PutRouteWithPassword(r, nil) }
func (g *Gateway) PutRouteWithPassword(r Route, password *string) error {
	r = cloneRoute(r)
	r.Mode = mode(r)
	if r.Managed != nil {
		r.Managed.PasswordStored = false
	}
	g.ops.Lock()
	defer g.ops.Unlock()
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return errors.New("gateway closed")
	}
	if e := validateRoute(g.cfg, r); e != nil {
		return e
	}
	if e := g.validateManaged(r); e != nil {
		return e
	}
	c := clone(g.cfg)
	if e := g.setRouteCredential(&c, r, password); e != nil {
		return e
	}
	c.Routes[r.ID] = r
	if rt, ok := g.runtime[r.ID]; ok {
		old := rt.route
		if mode(old) == proxy.Managed && (rt.inflight > 0 || rt.managedBusy()) {
			return errors.New("close active and pending connections before editing a managed route")
		}
		preservePolicies(&c, old, r)
		if mode(old) != mode(r) || old.Active != r.Active || old.Targets[old.Active] != r.Targets[r.Active] || old.Kind != r.Kind || old.Listen != r.Listen || old.Group != r.Group {
			return errors.New("active destination, protocol, group and listener cannot be changed in-place; use switch or create a new route")
		}
		if e := g.commit(c, event("route.save", r.ID, r.Group, "ok")); e != nil {
			return e
		}
		if rt.mongo != nil {
			rt.mongo.ForgetReadTransactions("")
		}
		rt.route = r
		return nil
	}
	l, e := net.Listen("tcp", r.Listen)
	if e != nil {
		return fmt.Errorf("cannot bind listener: %w", e)
	}
	if e = g.commit(c, event("route.create", r.ID, r.Group, "ok")); e != nil {
		l.Close()
		return e
	}
	rt := g.newRuntime(r, l)
	g.runtime[r.ID] = rt
	g.start(rt)
	return nil
}
func (g *Gateway) DeleteRoute(id string) error {
	g.ops.Lock()
	defer g.ops.Unlock()
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return errors.New("gateway closed")
	}
	rt, ok := g.runtime[id]
	if !ok {
		return errors.New("unknown route")
	}
	if rt.inflight > 0 || rt.managedBusy() {
		return errors.New("route has active connections or unresolved managed work")
	}
	c := clone(g.cfg)
	delete(c.Routes, id)
	delete(c.RouteSecrets, id)
	delete(c.RouteReadOnly, id)
	if e := g.commit(c, event("route.delete", id, "", "ok")); e != nil {
		return e
	}
	rt.closed = true
	rt.listener.Close()
	delete(g.runtime, id)
	g.signal()
	return nil
}
func (g *Gateway) Switch(ctx context.Context, group, env string, timeout time.Duration, force bool) (err error) {
	if timeout < 10*time.Millisecond || timeout > 2*time.Minute {
		return errors.New("timeout must be 10ms to 120s")
	}
	g.ops.Lock()
	defer g.ops.Unlock()
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return errors.New("gateway closed")
	}
	var routes []*runtimeRoute
	var targets []Upstream
	var from string
	for _, rt := range g.runtime {
		if rt.route.Group != group {
			continue
		}
		from = rt.route.Active
		if id, ok := rt.route.Targets[env]; ok {
			routes = append(routes, rt)
			u, e := g.resolveUpstream(g.cfg.Upstreams[id])
			if e != nil {
				g.mu.Unlock()
				return e
			}
			targets = append(targets, u)
		} else {
			g.mu.Unlock()
			return errors.New("not every group route has target environment")
		}
	}
	g.mu.Unlock()
	if len(routes) == 0 {
		return errors.New("unknown group")
	}
	if from == env {
		return nil
	}
	detail := from + " → " + env
	defer func() {
		if err != nil {
			g.store.audit(event("group.switch", group, detail+": "+err.Error(), "failed"))
		}
	}()
	preCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	for _, u := range targets {
		if e := Probe(preCtx, u); e != nil {
			return fmt.Errorf("preflight %s: %w", u.ID, e)
		}
	}
	g.mu.Lock()
	for _, rt := range routes {
		rt.paused = true
		rt.forceDrain = force
		if !force {
			if rt.mongo != nil {
				rt.mongo.Drain(true, false)
			}
			for s := range rt.sessions {
				if s.pgDrain != nil {
					s.pgDrain.Drain(true)
				}
			}
		}
		if force {
			for s := range rt.sessions {
				s.close()
			}
		}
	}
	g.signal()
	defer func() {
		g.mu.Lock()
		for _, rt := range routes {
			rt.paused = false
			rt.forceDrain = false
			if rt.mongo != nil {
				rt.mongo.Drain(false, false)
			}
			for s := range rt.sessions {
				if s.pgDrain != nil {
					s.pgDrain.Drain(false)
				}
			}
		}
		g.signal()
		g.mu.Unlock()
	}()
	end := time.NewTimer(timeout)
	defer end.Stop()
	for {
		active := 0
		for _, rt := range routes {
			active += len(rt.sessions)
			if !force && rt.managedBusy() {
				active++
			}
		}
		if active == 0 {
			break
		}
		wait := g.changed
		g.mu.Unlock()
		select {
		case <-wait:
		case <-end.C:
			return errors.New("drain timeout; active bindings unchanged")
		case <-ctx.Done():
			return ctx.Err()
		}
		g.mu.Lock()
	}
	if force {
		for _, rt := range routes {
			rt.pgUncertain = false
			if rt.mongo != nil {
				rt.mongo.Drain(false, true)
				rt.mongo.ForgetReadTransactions("")
			}
		}
	}
	if ctx.Err() != nil {
		g.mu.Unlock()
		return ctx.Err()
	}
	// Target availability can change while existing clients drain. Recheck every
	// destination before the atomic commit; all group listeners remain paused.
	g.mu.Unlock()
	checkCtx, checkCancel := context.WithTimeout(ctx, 15*time.Second)
	defer checkCancel()
	for _, u := range targets {
		if e := Probe(checkCtx, u); e != nil {
			return fmt.Errorf("pre-commit %s: %w", u.ID, e)
		}
	}
	g.mu.Lock()
	if ctx.Err() != nil {
		g.mu.Unlock()
		return ctx.Err()
	}
	next := clone(g.cfg)
	for _, rt := range routes {
		r := next.Routes[rt.route.ID]
		r.Active = env
		next.Routes[r.ID] = r
	}
	if force {
		detail += " (force disconnect)"
	}
	if e := g.commit(next, event("group.switch", group, detail, "ok")); e != nil {
		g.mu.Unlock()
		return e
	}
	for _, rt := range routes {
		rt.route = next.Routes[rt.route.ID]
		if rt.mongo != nil {
			rt.mongo.ForgetReadTransactions("")
		}
	}
	g.mu.Unlock()
	return nil
}
func (g *Gateway) State() State {
	g.mu.Lock()
	defer g.mu.Unlock()
	s := State{Version: g.cfg.Version, Upstreams: []Upstream{}, Routes: []RouteView{}, Audit: []Audit{}}
	for _, u := range g.cfg.Upstreams {
		_, u.PasswordStored = g.cfg.UpstreamSecrets[u.ID]
		s.Upstreams = append(s.Upstreams, u.WithoutResolvedPassword())
	}
	sort.Slice(s.Upstreams, func(i, j int) bool { return s.Upstreams[i].ID < s.Upstreams[j].ID })
	for _, rt := range g.runtime {
		r := cloneRoute(rt.route)
		r.Mode = mode(r)
		if r.Managed != nil {
			_, r.Managed.PasswordStored = g.cfg.RouteSecrets[r.ID]
		}
		r.MaxConnections = limit(r)
		s.Routes = append(s.Routes, RouteView{Route: r, ReadOnly: visiblePolicy(g.cfg, r), Connections: len(rt.sessions), Pending: rt.inflight - len(rt.sessions), Rejected: rt.rejected.Load(), Paused: rt.paused, ManagedWork: rt.managedBusy(), UncertainOutcome: rt.pgUncertain || (rt.mongo != nil && rt.mongo.Uncertain()), Accepted: rt.accepted.Load(), Errors: rt.failures.Load(), BytesIn: rt.bytesIn.Load(), BytesOut: rt.bytesOut.Load()})
	}
	sort.Slice(s.Routes, func(i, j int) bool { return s.Routes[i].ID < s.Routes[j].ID })
	s.Audit = g.store.events()
	return s
}
func (g *Gateway) ProbeUpstream(ctx context.Context, id string) error {
	g.mu.Lock()
	u, ok := g.cfg.Upstreams[id]
	if !ok || g.closed {
		g.mu.Unlock()
		return errors.New("unknown upstream or gateway closed")
	}
	u, e := g.resolveUpstream(u)
	g.mu.Unlock()
	if e != nil {
		return e
	}
	return Probe(ctx, u)
}

func (g *Gateway) StartCapture(id, database string, interval time.Duration) error {
	g.ops.Lock()
	defer g.ops.Unlock()
	g.mu.Lock()
	u, ok := g.cfg.Upstreams[id]
	closed := g.closed
	var resolveErr error
	if ok && !closed {
		u, resolveErr = g.resolveUpstream(u)
	}
	g.mu.Unlock()
	if closed || !ok {
		return errors.New("unknown upstream or gateway closed")
	}
	if resolveErr != nil {
		return resolveErr
	}
	if e := g.Queries.Start(u, database, interval); e != nil {
		return e
	}
	g.store.audit(event("capture.start", id, "native query statistics", "ok"))
	return nil
}
func (g *Gateway) StopCapture(id string) error {
	g.ops.Lock()
	defer g.ops.Unlock()
	if g.closed {
		return errors.New("gateway closed")
	}
	if e := g.Queries.Stop(id); e != nil {
		return e
	}
	g.store.audit(event("capture.stop", id, "native query statistics", "ok"))
	return nil
}
