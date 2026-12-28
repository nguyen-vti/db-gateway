package mongodb

import (
	"bytes"
	"encoding/binary"
	"github.com/nguyen-vti/db-gateway/internal/proxy"
	"go.mongodb.org/mongo-driver/v2/bson"
	"testing"
)

func mustDoc(t *testing.T, v bson.D) bson.Raw {
	t.Helper()
	b, e := bson.Marshal(v)
	if e != nil {
		t.Fatal(e)
	}
	return b
}
func TestMessageRewritePreservesDocumentSequence(t *testing.T) {
	m := proxy.Mapping{LogicalPrefix: "app_prod_", PhysicalPrefix: "app_stg_"}
	d := mustDoc(t, bson.D{{Key: "insert", Value: "items"}, {Key: "$db", Value: "app_prod_users"}, {Key: "lsid", Value: bson.D{{Key: "id", Value: bson.Binary{Subtype: 4, Data: make([]byte, 16)}}}}})
	row := mustDoc(t, bson.D{{Key: "$db", Value: "user data"}, {Key: "v", Value: bson.Decimal128{}}})
	seq := sequence("documents", row)
	wire := frame{ID: 72, Op: opMsg, Doc: d, Sequences: seq}
	b, e := wire.encode()
	if e != nil {
		t.Fatal(e)
	}
	r, e := readFrame(bytes.NewReader(b))
	if e != nil {
		t.Fatal(e)
	}
	cmd, logical, physical, e := rewriteRequest(&r, m)
	if e != nil {
		t.Fatal(e)
	}
	if cmd != "insert" || logical != "app_prod_users" || physical != "app_stg_users" || r.Doc.Lookup("$db").StringValue() != physical || !bytes.Equal(r.Sequences, seq) {
		t.Fatal("mapping rewrote payload")
	}
}
func TestCursorRewriteAndUnknownDB(t *testing.T) {
	m := proxy.Mapping{LogicalPrefix: "app_prod_", PhysicalPrefix: "app_stg_"}
	f := frame{Doc: mustDoc(t, bson.D{{Key: "find", Value: "items"}, {Key: "$db", Value: "other_db"}})}
	if _, _, _, e := rewriteRequest(&f, m); e == nil {
		t.Fatal("accepted unmapped db")
	}
	resp := mustDoc(t, bson.D{{Key: "cursor", Value: bson.D{{Key: "id", Value: int64(10)}, {Key: "ns", Value: "app_stg_users.items"}, {Key: "firstBatch", Value: bson.A{bson.D{{Key: "ns", Value: "app_stg_users.items"}}}}}}, {Key: "ok", Value: 1.0}})
	after, e := rewriteResponse(resp, "find", "app_prod_users", "app_stg_users", m)
	if e != nil {
		t.Fatal(e)
	}
	cursor := after.Lookup("cursor").Document()
	if cursor.Lookup("ns").StringValue() != "app_prod_users.items" {
		t.Fatal("cursor ns not reversed")
	}
	if cursor.Lookup("firstBatch").Array().Index(0).Document().Lookup("ns").StringValue() != "app_stg_users.items" {
		t.Fatal("user field rewritten")
	}
}
func TestDenyCrossDBAndCompression(t *testing.T) {
	m := proxy.Mapping{LogicalPrefix: "app_prod_", PhysicalPrefix: "app_stg_"}
	for _, d := range []bson.D{
		{{Key: "renameCollection", Value: "other.x"}, {Key: "to", Value: "app_prod_users.x"}, {Key: "$db", Value: "admin"}},
		{{Key: "aggregate", Value: "items"}, {Key: "pipeline", Value: bson.A{bson.D{{Key: "$lookup", Value: bson.D{{Key: "from", Value: bson.D{{Key: "db", Value: "other"}, {Key: "coll", Value: "x"}}}}}}}}, {Key: "$db", Value: "app_prod_users"}},
	} {
		f := frame{Op: opMsg, Doc: mustDoc(t, d)}
		if _, _, _, e := rewriteRequest(&f, m); e == nil {
			t.Fatal("accepted cross-db command")
		}
	}
}

func TestListDatabasesFiltersAndRenames(t *testing.T) {
	m := proxy.Mapping{LogicalPrefix: "app_prod_", PhysicalPrefix: "app_stg_", Overrides: map[string]string{"app_prod_special": "legacy"}}
	d := mustDoc(t, bson.D{{Key: "databases", Value: bson.A{bson.D{{Key: "name", Value: "app_stg_users"}, {Key: "sizeOnDisk", Value: int64(20)}}, bson.D{{Key: "name", Value: "legacy"}, {Key: "sizeOnDisk", Value: int64(30)}}, bson.D{{Key: "name", Value: "hidden"}, {Key: "sizeOnDisk", Value: int64(999)}}}}, {Key: "totalSize", Value: int64(1049)}, {Key: "ok", Value: 1.0}})
	after, e := rewriteResponse(d, "listDatabases", "admin", "admin", m)
	if e != nil {
		t.Fatal(e)
	}
	values, e := after.Lookup("databases").Array().Values()
	if e != nil || len(values) != 2 {
		t.Fatal("unmapped database exposed")
	}
	if values[0].Document().Lookup("name").StringValue() != "app_prod_users" || values[1].Document().Lookup("name").StringValue() != "app_prod_special" || after.Lookup("totalSize").Int64() != 50 {
		t.Fatal("wrong reverse names or total")
	}
}
func TestUnsupportedWireFormsDenied(t *testing.T) {
	b := make([]byte, 21)
	binary.LittleEndian.PutUint32(b, 21)
	binary.LittleEndian.PutUint32(b[12:], 2012)
	if _, e := readFrame(bytes.NewReader(b)); e == nil {
		t.Fatal("OP_COMPRESSED accepted")
	}
	m := proxy.Mapping{LogicalPrefix: "app_prod_", PhysicalPrefix: "app_stg_"}
	f := frame{Op: opMsg, Doc: mustDoc(t, bson.D{{Key: "insert", Value: "x"}, {Key: "$db", Value: "app_prod_users"}}), Sequences: sequence("$db", mustDoc(t, bson.D{{Key: "x", Value: 1}}))}
	if _, _, _, e := rewriteRequest(&f, m); e == nil {
		t.Fatal("sequence identifier could override database")
	}
}
