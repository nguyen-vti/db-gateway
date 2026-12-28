package mongodb

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

type readTxKey struct {
	upstream, session string
	number            int64
}
type readTxTracker struct {
	mu   sync.Mutex
	live map[readTxKey]readTxState
}

type readTxState struct {
	until time.Time
	ready bool
}

const maxReadTransactions = 10000
const readTxLifetime = 10 * time.Minute

func txIdentity(upstream string, d bson.Raw) (readTxKey, error) {
	lsid, ok := d.Lookup("lsid").DocumentOK()
	if !ok {
		return readTxKey{}, errors.New("transaction identity missing")
	}
	n, ok := d.Lookup("txnNumber").Int64OK()
	if !ok {
		return readTxKey{}, errors.New("transaction number missing")
	}
	return readTxKey{upstream: upstream, session: fmt.Sprintf("%x", sha256.Sum256(lsid)), number: n}, nil
}
func (t *readTxTracker) prune(now time.Time) {
	for k, state := range t.live {
		if !now.Before(state.until) {
			delete(t.live, k)
		}
	}
}
func (t *readTxTracker) has(k readTxKey) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.prune(time.Now())
	state, ok := t.live[k]
	return ok && state.ready
}
func (t *readTxTracker) start(k readTxKey) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := time.Now()
	t.prune(now)
	if len(t.live) >= maxReadTransactions {
		return errors.New("read-only transaction tracking limit reached")
	}
	if _, ok := t.live[k]; ok {
		return errors.New("transaction identity already admitted")
	}
	t.live[k] = readTxState{until: now.Add(readTxLifetime)}
	return nil
}
func (t *readTxTracker) activate(k readTxKey) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if s, ok := t.live[k]; ok {
		s.ready = true
		t.live[k] = s
	}
}
func (t *readTxTracker) finish(k readTxKey) { t.mu.Lock(); delete(t.live, k); t.mu.Unlock() }
func (t *readTxTracker) clear(upstream string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for k := range t.live {
		if upstream == "" || k.upstream == upstream {
			delete(t.live, k)
		}
	}
}

// read-only transactions may span pooled frontend connections. Commit is
// permitted only for a transaction explicitly admitted under the current
// immutable read-only policy, never an unknown transaction left by writable
// sockets before the policy changed.
func (p *Proxy) admitReadTransaction(upstream, cmd string, d bson.Raw) (key readTxKey, started bool, e error) {
	autocommit, ok := d.Lookup("autocommit").BooleanOK()
	if !ok || autocommit {
		if cmd == "commitTransaction" {
			return key, false, errors.New("unknown read-only transaction commit")
		}
		return key, false, nil
	}
	key, e = txIdentity(upstream, d)
	if e != nil {
		return key, false, e
	}
	if cmd == "abortTransaction" {
		return key, false, nil
	} // cleanup cannot commit writes
	start, _ := d.Lookup("startTransaction").BooleanOK()
	if start && cmd != "commitTransaction" {
		if e = p.readTx.start(key); e != nil {
			return key, false, e
		}
		return key, true, nil
	}
	if !p.readTx.has(key) {
		return key, false, errors.New("transaction not admitted under read-only policy")
	}
	return key, false, nil
}

// ForgetReadTransactions is called after policy or route changes; no old
// transaction may inherit a new permission setting.
func (p *Proxy) ForgetReadTransactions(upstream string) { p.readTx.clear(upstream) }
