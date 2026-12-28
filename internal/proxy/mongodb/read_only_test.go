package mongodb

import (
	"go.mongodb.org/mongo-driver/v2/bson"
	"testing"
)

func TestReadOnlyStrictAllowlist(t *testing.T) {
	for _, cmd := range []string{"find", "getMore", "listDatabases", "commitTransaction", "abortTransaction", "killCursors", "count", "aggregate"} {
		d := mustDoc(t, bson.D{{Key: cmd, Value: "fixture"}, {Key: "$db", Value: "app_prod_users"}})
		if e := checkReadOnly(cmd, d); e != nil {
			t.Fatalf("read/cleanup command %s rejected", cmd)
		}
	}
	for _, cmd := range []string{"insert", "update", "delete", "create", "drop", "findAndModify", "findandmodify", "createIndexes", "bulkWrite", "renameCollection", "unknown"} {
		d := mustDoc(t, bson.D{{Key: cmd, Value: "fixture"}, {Key: "$db", Value: "app_prod_users"}})
		if e := checkReadOnly(cmd, d); e == nil {
			t.Fatalf("write/unknown command %s allowed", cmd)
		}
	}
	for _, op := range []string{"$out", "$merge", "$function", "$where"} {
		d := mustDoc(t, bson.D{{Key: "aggregate", Value: "x"}, {Key: "pipeline", Value: bson.A{bson.D{{Key: "$facet", Value: bson.D{{Key: "nested", Value: bson.A{bson.D{{Key: op, Value: "x"}}}}}}}}}, {Key: "$db", Value: "app_prod_users"}})
		if e := checkReadOnly("aggregate", d); e == nil {
			t.Fatalf("nested %s allowed", op)
		}
	}
}

func TestReadOnlyCommitRequiresReadyTransactionAndCurrentPolicy(t *testing.T) {
	p := New(nil)
	d := mustDoc(t, bson.D{{Key: "find", Value: "items"}, {Key: "lsid", Value: bson.D{{Key: "id", Value: bson.Binary{Subtype: 4, Data: make([]byte, 16)}}}}, {Key: "txnNumber", Value: int64(42)}, {Key: "autocommit", Value: false}, {Key: "startTransaction", Value: true}})
	commit := mustDoc(t, bson.D{{Key: "commitTransaction", Value: 1}, {Key: "lsid", Value: bson.D{{Key: "id", Value: bson.Binary{Subtype: 4, Data: make([]byte, 16)}}}}, {Key: "txnNumber", Value: int64(42)}, {Key: "autocommit", Value: false}})
	if _, _, e := p.admitReadTransaction("stg", "commitTransaction", commit); e == nil {
		t.Fatal("unknown writable transaction could commit")
	}
	k, started, e := p.admitReadTransaction("stg", "find", d)
	if e != nil || !started {
		t.Fatal(e)
	}
	if _, _, e = p.admitReadTransaction("stg", "commitTransaction", commit); e == nil {
		t.Fatal("pending transaction allowed to commit")
	}
	p.readTx.activate(k)
	if _, _, e = p.admitReadTransaction("stg", "commitTransaction", commit); e != nil {
		t.Fatal(e)
	}
	if _, _, e = p.admitReadTransaction("pre", "commitTransaction", commit); e == nil {
		t.Fatal("cross-environment commit")
	}
	p.ForgetReadTransactions("stg")
	if _, _, e = p.admitReadTransaction("stg", "commitTransaction", commit); e == nil {
		t.Fatal("old permission survived policy change")
	}
}
