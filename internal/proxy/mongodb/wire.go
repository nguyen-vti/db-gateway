package mongodb

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/nguyen-vti/db-gateway/internal/proxy"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

const (
	opReply    int32 = 1
	opQuery    int32 = 2004
	opMsg      int32 = 2013
	maxMessage       = 48_000_000
	maxBSON          = 16 * 1024 * 1024
)

var nextID atomic.Int32

type frame struct {
	ID, ResponseTo, Op int32
	Flags              uint32
	Doc                bson.Raw
	Sequences          []byte
}

func int32at(b []byte) int32            { return int32(binary.LittleEndian.Uint32(b)) }
func append32(b []byte, v int32) []byte { return binary.LittleEndian.AppendUint32(b, uint32(v)) }
func readFrame(r io.Reader) (frame, error) {
	var f frame
	var h [16]byte
	if _, e := io.ReadFull(r, h[:]); e != nil {
		return f, e
	}
	n := int32at(h[:])
	if n < 21 || n > maxMessage {
		return f, errors.New("invalid MongoDB wire length")
	}
	f.ID = int32at(h[4:])
	f.ResponseTo = int32at(h[8:])
	f.Op = int32at(h[12:])
	b := make([]byte, int(n)-16)
	if _, e := io.ReadFull(r, b); e != nil {
		return f, e
	}
	switch f.Op {
	case opMsg:
		f.Flags = binary.LittleEndian.Uint32(b)
		// No checksum, compression, fire-and-forget or streaming/exhaust frames.
		if f.Flags & ^uint32(1<<16) != 0 {
			return f, errors.New("unsupported OP_MSG flags")
		}
		b = b[4:]
		if b[0] != 0 {
			return f, errors.New("OP_MSG missing body")
		}
		d, rest, ok := bsoncore.ReadDocument(b[1:])
		if !ok || len(d) > maxBSON || bson.Raw(d).Validate() != nil {
			return f, errors.New("invalid OP_MSG BSON")
		}
		f.Doc = bson.Raw(d)
		f.Sequences = rest
		// Validate sequence framing and documents without decoding their contents.
		for len(rest) > 0 {
			if len(rest) < 6 || rest[0] != 1 {
				return f, errors.New("unsupported OP_MSG section")
			}
			m := int(int32at(rest[1:]))
			if m < 6 || m > len(rest)-1 {
				return f, errors.New("invalid document sequence")
			}
			part := rest[5 : 1+m]
			idx := bytes.IndexByte(part, 0)
			if idx < 1 {
				return f, errors.New("invalid sequence identifier")
			}
			part = part[idx+1:]
			for len(part) > 0 {
				doc, rem, ok := bsoncore.ReadDocument(part)
				if !ok || len(doc) > maxBSON || bson.Raw(doc).Validate() != nil {
					return f, errors.New("invalid sequence document")
				}
				part = rem
			}
			rest = rest[1+m:]
		}
	case opQuery:
		// Legacy OP_QUERY is permitted solely for hello / isMaster handshake.
		if len(b) < 4 {
			return f, errors.New("invalid OP_QUERY")
		}
		idx := bytes.IndexByte(b[4:], 0)
		if idx < 0 {
			return f, errors.New("invalid query namespace")
		}
		ns := string(b[4 : 4+idx])
		if ns != "admin.$cmd" {
			return f, errors.New("legacy command namespace unsupported")
		}
		offset := 4 + idx + 1 + 8
		if offset >= len(b) {
			return f, errors.New("truncated query")
		}
		d, rest, ok := bsoncore.ReadDocument(b[offset:])
		if !ok || len(rest) != 0 || len(d) > maxBSON || bson.Raw(d).Validate() != nil {
			return f, errors.New("invalid legacy command")
		}
		f.Doc = bson.Raw(d)
	default:
		return f, errors.New("unsupported MongoDB opcode")
	}
	return f, nil
}
func (f frame) encode() ([]byte, error) {
	if len(f.Doc) > maxBSON || f.Doc.Validate() != nil {
		return nil, errors.New("invalid response BSON")
	}
	b := make([]byte, 16)
	binary.LittleEndian.PutUint32(b[4:], uint32(f.ID))
	binary.LittleEndian.PutUint32(b[8:], uint32(f.ResponseTo))
	binary.LittleEndian.PutUint32(b[12:], uint32(f.Op))
	switch f.Op {
	case opMsg:
		b = append32(b, int32(f.Flags))
		b = append(b, 0)
		b = append(b, f.Doc...)
		b = append(b, f.Sequences...)
	case opReply:
		b = append(b, make([]byte, 16)...)
		b = append32(b, 1)
		b = append(b, f.Doc...)
	default:
		return nil, errors.New("unsupported encoder opcode")
	}
	if len(b) > maxMessage {
		return nil, errors.New("rewritten message too large")
	}
	binary.LittleEndian.PutUint32(b, uint32(len(b)))
	return b, nil
}
func writeFrame(w io.Writer, f frame) error {
	b, e := f.encode()
	if e != nil {
		return e
	}
	for len(b) > 0 {
		n, e := w.Write(b)
		if e != nil {
			return e
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		b = b[n:]
	}
	return nil
}
func sequence(name string, d bson.Raw) []byte {
	b := []byte{1}
	b = append32(b, int32(4+len(name)+1+len(d)))
	b = append(b, name...)
	b = append(b, 0)
	return append(b, d...)
}
func command(d bson.Raw) (string, error) {
	e, err := d.Elements()
	if err != nil || len(e) == 0 {
		return "", errors.New("empty MongoDB command")
	}
	return e[0].Key(), nil
}
func checkedElements(d bson.Raw) ([]bson.RawElement, error) {
	els, e := d.Elements()
	if e != nil {
		return nil, e
	}
	seen := map[string]bool{}
	for _, el := range els {
		if seen[el.Key()] {
			return nil, errors.New("duplicate BSON command field")
		}
		seen[el.Key()] = true
	}
	return els, nil
}

type replacement func(dst []byte, v bson.RawValue) ([]byte, error)

func replace(d bson.Raw, changes map[string]replacement) (bson.Raw, error) {
	els, e := checkedElements(d)
	if e != nil {
		return nil, e
	}
	idx, out := bsoncore.AppendDocumentStart(nil)
	for _, el := range els {
		if fn, ok := changes[el.Key()]; ok {
			out, e = fn(out, el.Value())
			if e != nil {
				return nil, e
			}
		} else {
			out = append(out, el...)
		}
	}
	return bsoncore.AppendDocumentEnd(out, idx)
}
func replaceString(key, value string) replacement {
	return func(dst []byte, _ bson.RawValue) ([]byte, error) {
		return bsoncore.AppendStringElement(dst, key, value), nil
	}
}
func dbValid(db string) bool {
	return db != "" && !strings.ContainsAny(db, ". /\\\"$\x00") && len(db) <= 63
}
func resolve(m proxy.Mapping, logical string) (string, error) {
	if !dbValid(logical) || logical == "admin" || logical == "local" || logical == "config" {
		return "", errors.New("database has no configured mapping")
	}
	p, e := m.Resolve(logical)
	if e != nil || !dbValid(p) || p == "admin" || p == "local" || p == "config" {
		return "", errors.New("database has no configured mapping")
	}
	return p, nil
}

var dataCommands = map[string]bool{"find": true, "aggregate": true, "count": true, "distinct": true, "insert": true, "update": true, "delete": true, "findAndModify": true, "findandmodify": true, "getMore": true, "killCursors": true, "listCollections": true, "listIndexes": true, "create": true, "createIndexes": true, "dropIndexes": true, "drop": true, "collStats": true, "dbStats": true, "ping": true}
var adminCommands = map[string]bool{"ping": true, "endSessions": true, "commitTransaction": true, "abortTransaction": true, "listDatabases": true}

func validatePipeline(v bson.RawValue, depth int) error {
	if depth > 32 {
		return errors.New("aggregation nesting too deep")
	}
	if d, ok := v.DocumentOK(); ok {
		els, e := checkedElements(d)
		if e != nil {
			return e
		}
		for _, el := range els {
			k := el.Key()
			if k == "$out" || k == "$merge" || k == "$function" || k == "$accumulator" {
				return errors.New("aggregation stage unsupported in managed mode")
			}
			if k == "$lookup" || k == "$unionWith" || k == "$graphLookup" {
				if body, ok := el.Value().DocumentOK(); ok {
					if _, e := body.LookupErr("db"); e == nil {
						return errors.New("cross-database aggregation denied")
					}
					if _, ok := body.Lookup("from").DocumentOK(); ok {
						return errors.New("cross-database lookup denied")
					}
					if _, ok := body.Lookup("coll").DocumentOK(); ok {
						return errors.New("cross-database union denied")
					}
				}
			}
			if e = validatePipeline(el.Value(), depth+1); e != nil {
				return e
			}
		}
		return nil
	}
	if a, ok := v.ArrayOK(); ok {
		vs, e := a.Values()
		if e != nil {
			return e
		}
		for _, value := range vs {
			if e = validatePipeline(value, depth+1); e != nil {
				return e
			}
		}
	}
	return nil
}
func rewriteRequest(f *frame, m proxy.Mapping) (cmd, logical, physical string, err error) {
	if f.Op != opMsg || f.Flags != 0 {
		return "", "", "", errors.New("unsupported managed request")
	}
	if _, err = checkedElements(f.Doc); err != nil {
		return
	}
	if cmd, err = command(f.Doc); err != nil {
		return
	}
	var ok bool
	logical, ok = f.Doc.Lookup("$db").StringValueOK()
	if !ok {
		return "", "", "", errors.New("missing logical database")
	}
	if logical == "admin" && adminCommands[cmd] {
		if cmd == "listDatabases" {
			if _, e := f.Doc.LookupErr("filter"); e == nil {
				return "", "", "", errors.New("listDatabases filters unsupported")
			}
		}
		if len(f.Sequences) > 0 {
			return "", "", "", errors.New("unexpected administrative sequence")
		}
		return cmd, logical, logical, nil
	}
	if !dataCommands[cmd] {
		return "", "", "", errors.New("command unsupported by managed gateway")
	}
	if cmd == "create" {
		if _, e := f.Doc.LookupErr("viewOn"); e == nil {
			return "", "", "", errors.New("managed view creation unsupported")
		}
		if _, e := f.Doc.LookupErr("pipeline"); e == nil {
			return "", "", "", errors.New("managed view creation unsupported")
		}
	}
	if cmd == "aggregate" {
		if err = validatePipeline(f.Doc.Lookup("pipeline"), 0); err != nil {
			return
		}
	}
	if len(f.Sequences) > 0 {
		expected := map[string]string{"insert": "documents", "update": "updates", "delete": "deletes"}[cmd]
		if expected == "" || len(f.Sequences) < 6 {
			return "", "", "", errors.New("unexpected document sequence")
		}
		size := int(int32at(f.Sequences[1:]))
		if size != len(f.Sequences)-1 {
			return "", "", "", errors.New("multiple document sequences unsupported")
		}
		part := f.Sequences[5:]
		idx := bytes.IndexByte(part, 0)
		if idx < 0 || string(part[:idx]) != expected {
			return "", "", "", errors.New("unexpected document sequence name")
		}
		if _, e := f.Doc.LookupErr(expected); e == nil {
			return "", "", "", errors.New("duplicate document sequence field")
		}
	}
	if physical, err = resolve(m, logical); err != nil {
		return
	}
	f.Doc, err = replace(f.Doc, map[string]replacement{"$db": replaceString("$db", physical)})
	return
}
func reverse(m proxy.Mapping, physical string) (string, bool) {
	if !dbValid(physical) {
		return "", false
	}
	var hit string
	for logical, v := range m.Overrides {
		if v == physical {
			if hit != "" && hit != logical {
				return "", false
			}
			if _, e := resolve(m, logical); e != nil {
				return "", false
			}
			hit = logical
		}
	}
	if hit != "" {
		return hit, true
	}
	if m.PhysicalPrefix == "" || !strings.HasPrefix(physical, m.PhysicalPrefix) {
		return "", false
	}
	logical := m.LogicalPrefix + strings.TrimPrefix(physical, m.PhysicalPrefix)
	p, e := resolve(m, logical)
	return logical, e == nil && p == physical
}
func rewriteResponse(doc bson.Raw, cmd, logical, physical string, m proxy.Mapping) (bson.Raw, error) {
	if cmd == "listDatabases" {
		raw, ok := doc.Lookup("databases").ArrayOK()
		if !ok {
			return doc, nil
		} // preserve error response
		values, e := raw.Values()
		if e != nil {
			return nil, e
		}
		idx, arr := bsoncore.AppendDocumentStart(nil)
		n := 0
		var total int64
		for _, v := range values {
			d, ok := v.DocumentOK()
			if !ok {
				return nil, errors.New("invalid listDatabases response")
			}
			physical, ok := d.Lookup("name").StringValueOK()
			if !ok {
				return nil, errors.New("invalid database name")
			}
			name, ok := reverse(m, physical)
			if !ok {
				continue
			}
			out, e := replace(d, map[string]replacement{"name": replaceString("name", name)})
			if e != nil {
				return nil, e
			}
			arr = bsoncore.AppendDocumentElement(arr, strconv.Itoa(n), out)
			n++
			if sz, ok := d.Lookup("sizeOnDisk").AsInt64OK(); ok && sz >= 0 {
				total += sz
			}
		}
		arr, e = bsoncore.AppendDocumentEnd(arr, idx)
		if e != nil {
			return nil, e
		}
		return replace(doc, map[string]replacement{"databases": func(b []byte, _ bson.RawValue) ([]byte, error) {
			return bsoncore.AppendArrayElement(b, "databases", arr), nil
		}, "totalSize": func(b []byte, _ bson.RawValue) ([]byte, error) {
			return bsoncore.AppendInt64Element(b, "totalSize", total), nil
		}, "totalSizeMb": func(b []byte, _ bson.RawValue) ([]byte, error) {
			return bsoncore.AppendInt64Element(b, "totalSizeMb", total/(1024*1024)), nil
		}})
	}
	if c, ok := doc.Lookup("cursor").DocumentOK(); ok {
		ns, ok := c.Lookup("ns").StringValueOK()
		if !ok || !strings.HasPrefix(ns, physical+".") {
			return nil, fmt.Errorf("unexpected cursor namespace")
		}
		cur, e := replace(c, map[string]replacement{"ns": replaceString("ns", logical+strings.TrimPrefix(ns, physical))})
		if e != nil {
			return nil, e
		}
		return replace(doc, map[string]replacement{"cursor": func(dst []byte, _ bson.RawValue) ([]byte, error) {
			return bsoncore.AppendDocumentElement(dst, "cursor", cur), nil
		}})
	}
	return doc, nil
}

// ValidateMapping checks MongoDB-specific names and reverse override ambiguity.
func ValidateMapping(m proxy.Mapping) error {
	if m.LogicalPrefix != "" && (!dbValid(m.LogicalPrefix) || !dbValid(m.PhysicalPrefix)) {
		return errors.New("invalid MongoDB mapping prefix")
	}
	seen := map[string]bool{}
	for logical, physical := range m.Overrides {
		if !dbValid(logical) {
			return errors.New("invalid MongoDB logical database")
		}
		if physical == "" {
			continue
		}
		if _, e := resolve(m, logical); e != nil {
			return e
		}
		if seen[physical] {
			return errors.New("duplicate MongoDB physical database override")
		}
		seen[physical] = true
	}
	return nil
}
