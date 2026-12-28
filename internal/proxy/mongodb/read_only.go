package mongodb

import (
	"errors"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// These are reads or resource/session cleanup, not application writes.
// commitTransaction can finish a transaction started under this immutable
// read-only policy; all data-writing commands were denied before forwarding.
var readOnlyCommands = map[string]bool{
	"find": true, "aggregate": true, "count": true, "distinct": true, "getMore": true,
	"killCursors": true, "listCollections": true, "listIndexes": true, "listDatabases": true,
	"collStats": true, "dbStats": true, "ping": true, "endSessions": true,
	"commitTransaction": true, "abortTransaction": true,
}

func checkReadOnly(cmd string, doc bson.Raw) error {
	if !readOnlyCommands[cmd] {
		return errors.New("managed environment is read-only")
	}
	return rejectWriteStages(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: doc}, 0)
}
func rejectWriteStages(v bson.RawValue, depth int) error {
	if depth > 32 {
		return errors.New("managed read command nesting too deep")
	}
	if d, ok := v.DocumentOK(); ok {
		els, e := checkedElements(d)
		if e != nil {
			return e
		}
		for _, el := range els {
			switch el.Key() {
			case "$out", "$merge", "$function", "$accumulator", "$where":
				return errors.New("managed read-only stage denied")
			}
			if e = rejectWriteStages(el.Value(), depth+1); e != nil {
				return e
			}
		}
	}
	if a, ok := v.ArrayOK(); ok {
		vals, e := a.Values()
		if e != nil {
			return e
		}
		for _, value := range vals {
			if e = rejectWriteStages(value, depth+1); e != nil {
				return e
			}
		}
	}
	return nil
}
