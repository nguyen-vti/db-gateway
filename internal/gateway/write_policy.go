package gateway

import (
	"errors"
	"github.com/nguyen-vti/db-gateway/internal/proxy"
	"reflect"
	"strings"
)

func defaultReadOnly(env string) bool {
	return strings.EqualFold(env, "stg") || strings.EqualFold(env, "staging")
}
func readOnly(c config, r Route, env string) bool {
	if mode(r) != proxy.Managed {
		return false
	}
	if ro, ok := c.RouteReadOnly[r.ID][env]; ok {
		return ro
	}
	return defaultReadOnly(env)
}
func visiblePolicy(c config, r Route) map[string]bool {
	if mode(r) != proxy.Managed {
		return nil
	}
	out := make(map[string]bool, len(r.Targets))
	for env := range r.Targets {
		out[env] = readOnly(c, r, env)
	}
	return out
}

// Changing a target or database mapping never silently inherits its old
// write-enable override. Only the separate audited endpoint may open writes.
func preservePolicies(c *config, old, r Route) {
	if mode(r) != proxy.Managed {
		delete(c.RouteReadOnly, r.ID)
		return
	}
	prior := c.RouteReadOnly[r.ID]
	if len(prior) == 0 {
		return
	}
	next := map[string]bool{}
	for env, ro := range prior {
		target, ok := r.Targets[env]
		if !ok {
			continue
		}
		// Restriction survives target/account edits. Explicit write enable
		// does not transfer to a changed backend or logical database mapping.
		if ro || (old.Managed != nil && old.Managed.GatewayUser == r.Managed.GatewayUser && target == old.Targets[env] && reflect.DeepEqual(r.Managed.Mappings[env], old.Managed.Mappings[env])) {
			next[env] = ro
		}
	}
	if len(next) == 0 {
		delete(c.RouteReadOnly, r.ID)
	} else {
		c.RouteReadOnly[r.ID] = next
	}
}

// SetWritePolicy is the only path to enabling managed writes. Active
// sessions use an immutable per-admission policy; a policy change on the
// active destination therefore requires every old socket to be released.
func (g *Gateway) SetWritePolicy(id, env string, allowWrite bool, confirmation string) error {
	g.ops.Lock()
	defer g.ops.Unlock()
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return errors.New("gateway closed")
	}
	rt, ok := g.runtime[id]
	if !ok || mode(rt.route) != proxy.Managed {
		return errors.New("write policy is available only on managed routes")
	}
	if _, ok := rt.route.Targets[env]; !ok {
		return errors.New("unknown route environment")
	}
	if allowWrite && confirmation != "ENABLE WRITE "+id+" "+env {
		return errors.New("explicit write-enable confirmation required")
	}
	if readOnly(g.cfg, rt.route, env) == !allowWrite {
		return nil
	}
	if rt.route.Active == env && (rt.inflight > 0 || rt.managedBusy()) {
		return errors.New("close active and pending connections before changing active environment write policy")
	}
	c := clone(g.cfg)
	if c.RouteReadOnly[id] == nil {
		c.RouteReadOnly[id] = map[string]bool{}
	}
	c.RouteReadOnly[id][env] = !allowWrite
	detail := env + " → read-only"
	if allowWrite {
		detail = env + " → read-write"
	}
	if e := g.commit(c, event("managed.write_policy", id, detail, "ok")); e != nil {
		return e
	}
	if rt.mongo != nil {
		rt.mongo.ForgetReadTransactions(rt.route.Targets[env])
	}
	return nil
}
