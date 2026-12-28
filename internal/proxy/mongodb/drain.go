package mongodb

import (
	"errors"
	"sync"

	"go.mongodb.org/mongo-driver/v2/bson"
)

type cursorKey struct {
	upstream, namespace string
	id                  int64
}
type drainOperation struct {
	tx           readTxKey
	hasTx, start bool
	cursor       cursorKey
	hasCursor    bool
	kills        []cursorKey
}

// drainTracker is shared by every socket (including monitors) of a route.
// A driver can continue a transaction or cursor on a different pooled socket.
type drainTracker struct {
	mu                  sync.Mutex
	draining, uncertain bool
	operations          int
	tx                  map[readTxKey]bool
	cursors             map[cursorKey]bool
	sessions            map[uint64]func()
	next                uint64
}

const maxDrainObjects = 10000

func (t *drainTracker) busy() bool {
	return t.operations > 0 || len(t.tx) > 0 || len(t.cursors) > 0 || t.uncertain
}
func (t *drainTracker) closeIdle() {
	if !t.draining || t.busy() {
		return
	}
	for _, close := range t.sessions {
		close()
	}
}
func (p *Proxy) RegisterDrainSession(close func()) func() {
	t := &p.drain
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.sessions == nil {
		t.sessions = map[uint64]func(){}
	}
	t.next++
	id := t.next
	t.sessions[id] = close
	t.closeIdle()
	return func() { t.mu.Lock(); delete(t.sessions, id); t.mu.Unlock() }
}
func (p *Proxy) Drain(on bool, force bool) {
	t := &p.drain
	t.mu.Lock()
	defer t.mu.Unlock()
	t.draining = on
	if force {
		t.tx = nil
		t.cursors = nil
		t.uncertain = false
	} // called after all forced sessions have exited
	t.closeIdle()
}
func (p *Proxy) Uncertain() bool { t := &p.drain; t.mu.Lock(); defer t.mu.Unlock(); return t.uncertain }
func (p *Proxy) DrainBusy() bool {
	t := &p.drain
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.busy()
}
func (t *drainTracker) admit(upstream, cmd, physical string, d bson.Raw) (drainOperation, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	var op drainOperation
	if ac, ok := d.Lookup("autocommit").BooleanOK(); ok && !ac {
		k, e := txIdentity(upstream, d)
		if e != nil {
			return op, e
		}
		op.tx = k
		op.hasTx = true
		op.start, _ = d.Lookup("startTransaction").BooleanOK()
		if op.start {
			if t.draining || t.tx[k] || len(t.tx) >= maxDrainObjects {
				return op, errors.New("new transaction unavailable")
			}
		} else if !t.tx[k] {
			return op, errors.New("unknown transaction")
		}
	}
	if (cmd == "commitTransaction" || cmd == "abortTransaction") && !op.hasTx {
		return op, errors.New("transaction identity required")
	}
	if cmd == "getMore" {
		id, ok := d.Lookup("getMore").Int64OK()
		coll, cok := d.Lookup("collection").StringValueOK()
		op.cursor = cursorKey{upstream, physical + "." + coll, id}
		op.hasCursor = true
		if !ok || !cok || !t.cursors[op.cursor] {
			return op, errors.New("unknown cursor")
		}
	}
	if cmd == "killCursors" {
		coll, ok := d.Lookup("killCursors").StringValueOK()
		a, aok := d.Lookup("cursors").ArrayOK()
		if !ok || !aok {
			return op, errors.New("invalid cursor cleanup")
		}
		vs, e := a.Values()
		if e != nil {
			return op, e
		}
		for _, v := range vs {
			id, ok := v.Int64OK()
			k := cursorKey{upstream, physical + "." + coll, id}
			if !ok || !t.cursors[k] {
				return op, errors.New("unknown cursor")
			}
			op.kills = append(op.kills, k)
		}
	}
	if t.draining && !op.hasTx && !op.hasCursor && len(op.kills) == 0 {
		return op, errors.New("gateway is draining")
	}
	if op.start {
		if t.tx == nil {
			t.tx = map[readTxKey]bool{}
		}
		t.tx[op.tx] = true
	}
	t.operations++
	return op, nil
}
func (t *drainTracker) complete(op drainOperation, upstream, cmd string, raw bson.Raw, known bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.operations--
	if !known {
		t.uncertain = true
		t.closeIdle()
		return
	}
	code, _ := raw.Lookup("code").AsInt64OK()
	if op.hasTx && ((cmd == "commitTransaction" && okDoc(raw) && raw.Lookup("writeConcernError").Type == 0) || (cmd == "abortTransaction" && okDoc(raw)) || code == 251) {
		delete(t.tx, op.tx)
	}
	if c, ok := raw.Lookup("cursor").DocumentOK(); ok {
		ns, nok := c.Lookup("ns").StringValueOK()
		id, iok := c.Lookup("id").Int64OK()
		if !nok || !iok {
			t.uncertain = true
		} else {
			if op.hasCursor {
				delete(t.cursors, op.cursor)
			}
			if id != 0 {
				if len(t.cursors) >= maxDrainObjects {
					t.uncertain = true
				} else {
					if t.cursors == nil {
						t.cursors = map[cursorKey]bool{}
					}
					t.cursors[cursorKey{upstream, ns, id}] = true
				}
			}
		}
	} else if op.hasCursor && code == 43 {
		delete(t.cursors, op.cursor)
	}
	if len(op.kills) > 0 && okDoc(raw) {
		for _, field := range []string{"cursorsKilled", "cursorsNotFound"} {
			if a, ok := raw.Lookup(field).ArrayOK(); ok {
				if vs, e := a.Values(); e == nil {
					for _, v := range vs {
						if id, ok := v.Int64OK(); ok {
							for _, k := range op.kills {
								if k.id == id {
									delete(t.cursors, k)
								}
							}
						}
					}
				}
			}
		}
	}
	t.closeIdle()
}
