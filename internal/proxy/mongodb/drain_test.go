package mongodb

import (
	"go.mongodb.org/mongo-driver/v2/bson"
	"testing"
)

func TestDrainKeepsCursorAndBlocksNewWork(t *testing.T) {
	p := New(nil)
	closed := false
	defer p.RegisterDrainSession(func() { closed = true })()
	query := packed(bson.D{{Key: "find", Value: "items"}})
	op, e := p.drain.admit("one", "find", "db", query)
	if e != nil {
		t.Fatal(e)
	}
	p.Drain(true, false)
	if closed {
		t.Fatal("operation interrupted")
	}
	p.drain.complete(op, "one", "find", packed(bson.D{{Key: "ok", Value: 1.0}, {Key: "cursor", Value: bson.D{{Key: "id", Value: int64(9)}, {Key: "ns", Value: "db.items"}}}}), true)
	if closed || !p.DrainBusy() {
		t.Fatal("cursor lost")
	}
	if _, e = p.drain.admit("one", "find", "db", query); e == nil {
		t.Fatal("new work admitted")
	}
	get := packed(bson.D{{Key: "getMore", Value: int64(9)}, {Key: "collection", Value: "items"}})
	if _, e = p.drain.admit("two", "getMore", "db", get); e == nil {
		t.Fatal("cross-upstream cursor admitted")
	}
	op, e = p.drain.admit("one", "getMore", "db", get)
	if e != nil {
		t.Fatal(e)
	}
	p.drain.complete(op, "one", "getMore", packed(bson.D{{Key: "ok", Value: 1.0}, {Key: "cursor", Value: bson.D{{Key: "id", Value: int64(0)}, {Key: "ns", Value: "db.items"}}}}), true)
	if !closed || p.DrainBusy() {
		t.Fatal("idle sockets not closed")
	}
}
func TestUnknownOutcomeRequiresExplicitForce(t *testing.T) {
	p := New(nil)
	closed := false
	defer p.RegisterDrainSession(func() { closed = true })()
	op, e := p.drain.admit("one", "insert", "db", packed(bson.D{{Key: "insert", Value: "items"}}))
	if e != nil {
		t.Fatal(e)
	}
	p.drain.complete(op, "one", "insert", nil, false)
	p.Drain(true, false)
	if closed || !p.DrainBusy() {
		t.Fatal("unknown outcome treated as idle")
	}
	p.Drain(false, false)
	if !p.DrainBusy() {
		t.Fatal("timeout forgot uncertainty")
	}
	p.Drain(false, true)
	if p.DrainBusy() {
		t.Fatal("force did not clear tracker")
	}
}
