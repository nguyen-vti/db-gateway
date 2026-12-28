package mongodb

import (
	"context"
	"errors"
	"fmt"
	"github.com/nguyen-vti/db-gateway/internal/adapter"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"strings"
	"time"
)

type Adapter struct{}

func connect(u adapter.Upstream) (*mongo.Client, error) {
	pw, tlsCfg, e := adapter.Credentials(u)
	if e != nil {
		return nil, e
	}
	o := options.Client().ApplyURI("mongodb://" + u.Address).SetDirect(true).SetConnectTimeout(3 * time.Second).SetServerSelectionTimeout(3 * time.Second).SetAppName("db_gateway_capture")
	if tlsCfg != nil {
		o.SetTLSConfig(tlsCfg)
	}
	if u.User != "" {
		source := u.Database
		if source == "" {
			source = "admin"
		}
		o.SetAuth(options.Credential{Username: u.User, Password: pw, AuthSource: source})
	}
	return mongo.Connect(o)
}
func closeClient(c *mongo.Client) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	c.Disconnect(ctx)
}
func (Adapter) Probe(ctx context.Context, u adapter.Upstream) error {
	c, e := connect(u)
	if e != nil {
		return errors.New("mongodb authentication or protocol check failed")
	}
	defer closeClient(c)
	if c.Ping(ctx, readpref.Primary()) != nil {
		return errors.New("mongodb authentication or protocol check failed")
	}
	return nil
}

var operations = map[string]bool{"find": true, "aggregate": true, "count": true, "distinct": true, "insert": true, "update": true, "delete": true, "findAndModify": true, "getMore": true, "query": true, "remove": true, "command": true}

func keys(raw bson.Raw, depth int) string {
	if depth > 3 {
		return "?"
	}
	els, e := raw.Elements()
	if e != nil {
		return "?"
	}
	out := []string{}
	for i, el := range els {
		if i >= 16 {
			out = append(out, "…")
			break
		}
		k := adapter.FieldName(el.Key())
		v := el.Value()
		if d, ok := v.DocumentOK(); ok {
			out = append(out, k+":"+keys(d, depth+1))
		} else {
			out = append(out, k+":?")
		}
	}
	return "{" + strings.Join(out, ",") + "}"
}
func commandShape(op string, raw bson.Raw) (string, string) {
	els, e := raw.Elements()
	if e == nil && len(els) > 0 && operations[els[0].Key()] {
		op = els[0].Key()
	}
	if !operations[op] {
		op = "other"
	}
	shape := op
	for _, field := range []string{"filter", "query", "sort", "projection"} {
		v := raw.Lookup(field)
		if d, ok := v.DocumentOK(); ok {
			shape += " " + field + "=" + keys(d, 0)
		}
	}
	return op, shape
}
func (Adapter) Capture(ctx context.Context, u adapter.Upstream, db string) (adapter.Snapshot, error) {
	s := adapter.Snapshot{Source: "MongoDB system.profile (sampled)"}
	if db == "" {
		return s, errors.New("select the profiled MongoDB database")
	}
	c, e := connect(u)
	if e != nil {
		return s, errors.New("MongoDB capture connection failed")
	}
	defer closeClient(c)
	d := c.Database(db)
	var profile bson.M
	if e = d.RunCommand(ctx, bson.D{{Key: "profile", Value: -1}}).Decode(&profile); e != nil {
		return s, errors.New("MongoDB profiler status not readable; grant read access")
	}
	level, ok := profile["was"]
	if !ok || fmt.Sprint(level) == "0" {
		return s, errors.New("MongoDB profiler is disabled; enable it separately according to your DB policy")
	}
	filter := bson.M{"appName": bson.M{"$ne": "db_gateway_capture"}}
	opts := options.Find().SetSort(bson.D{{Key: "$natural", Value: -1}}).SetLimit(512).SetProjection(bson.M{"ts": 1, "op": 1, "command": 1, "millis": 1, "queryHash": 1, "planCacheShapeHash": 1, "docsExamined": 1, "nreturned": 1, "planSummary": 1})
	rows, e := d.Collection("system.profile").Find(ctx, filter, opts)
	if e != nil {
		return s, errors.New("MongoDB system.profile unavailable; grant read access to profile collection")
	}
	defer rows.Close(ctx)
	for rows.Next(ctx) {
		var v struct {
			TS        time.Time `bson:"ts"`
			Op        string    `bson:"op"`
			Command   bson.Raw  `bson:"command"`
			Millis    int64     `bson:"millis"`
			QueryHash string    `bson:"queryHash"`
			ShapeHash string    `bson:"planCacheShapeHash"`
			Examined  int64     `bson:"docsExamined"`
			Returned  int64     `bson:"nreturned"`
			Plan      string    `bson:"planSummary"`
		}
		if e = rows.Decode(&v); e != nil {
			continue
		}
		op, shape := commandShape(v.Op, v.Command)
		native := v.ShapeHash
		if native == "" {
			native = v.QueryHash
		}
		plan := ""
		for _, k := range []string{"COLLSCAN", "IXSCAN", "IDHACK", "EXPRESS_IXSCAN"} {
			if strings.HasPrefix(v.Plan, k) {
				plan = k
				break
			}
		}
		s.Observations = append(s.Observations, adapter.Observation{Key: adapter.Fingerprint("mongo-event", string(rows.Current)), Fingerprint: adapter.Fingerprint("mongo-shape", native, shape), Operation: op, Shape: shape, At: v.TS.UTC(), Calls: 1, TotalMS: float64(v.Millis), Rows: v.Returned, Scanned: v.Examined, Plan: plan})
	}
	if rows.Err() != nil {
		return s, errors.New("MongoDB profile read interrupted")
	}
	s.Truncated = len(s.Observations) >= 512
	return s, nil
}
