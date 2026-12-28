package gateway

import (
	"context"
	"fmt"
	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"os"
	"testing"
	"time"
)

// The real test never connects unless explicitly enabled. Use only disposable local databases.
func TestRealDatabases(t *testing.T) {
	if os.Getenv("DBGW_REAL") != "1" {
		t.Skip("run opt-in real integration test against disposable fixtures")
	}
	g, _ := openCore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	type fixtureSpec struct{ kind, key, user, db, passwordEnv string }
	specs := []fixtureSpec{{"postgresql", "PG", "test", "postgres", ""}, {"redis", "REDIS", "", "", "DBGW_REDIS_PASSWORD"}, {"mongodb", "MONGO", "", "admin", ""}, {"clickhouse", "CH", "default", "default", ""}, {"clickhouse-http", "CH_HTTP", "default", "default", ""}}
	var routes []Route
	readers := map[string]func(context.Context) (string, error){}
	backend := map[string][2]string{}
	for _, s := range specs {
		stg, pre := os.Getenv("DBGW_"+s.key+"_STG"), os.Getenv("DBGW_"+s.key+"_PRE")
		if stg == "" || pre == "" {
			t.Logf("SKIPPING protocol %s (fixture unavailable)", s.kind)
			continue
		}
		for _, x := range []struct{ env, addr, marker string }{{"stg", stg, "STG"}, {"pre", pre, "PRE"}} {
			u := Upstream{ID: s.kind + "-" + x.env, Name: x.env, Kind: s.kind, Environment: x.env, Address: x.addr, Probe: "protocol", User: s.user, Database: s.db, PasswordEnv: s.passwordEnv}
			if e := Probe(ctx, u); e != nil {
				t.Fatalf("%s %s probe: %v", s.kind, x.env, e)
			}
			if e := g.PutUpstream(u); e != nil {
				t.Fatal(e)
			}
			if e := dbMarker(ctx, s.kind, x.addr, x.marker, true); e != nil {
				t.Fatalf("%s seed: %v", s.kind, e)
			}
		}
		r := Route{ID: s.kind, Name: s.kind, Kind: s.kind, Group: "real", Listen: free(t), Targets: map[string]string{"stg": s.kind + "-stg", "pre": s.kind + "-pre"}, Active: "stg"}
		if e := g.PutRoute(r); e != nil {
			t.Fatal(e)
		}
		routes = append(routes, r)
		backend[r.Kind] = [2]string{stg, pre}
		read, closeClient, err := persistentReader(ctx, r.Kind, r.Listen)
		if err != nil {
			t.Fatal(err)
		}
		defer closeClient()
		readers[r.ID] = read
		if got, e := read(ctx); e != nil || got != "STG" {
			t.Fatalf("persistent %s STG: %s %v", r.Kind, got, e)
		}
		if e := dbMarker(ctx, r.Kind, r.Listen, "STG", false); e != nil {
			t.Fatalf("%s STG through gateway: %v", r.Kind, e)
		}
		t.Logf("PASS %s client pool STG read, protocol preflight/seed", r.Kind)
	}
	if len(routes) == 0 {
		t.Fatal("no real fixtures available")
	}
	if e := g.Switch(ctx, "real", "pre", 4*time.Second, true); e != nil {
		t.Fatal(e)
	}
	for _, r := range routes {
		if e := dbMarker(ctx, r.Kind, r.Listen, "PRE", false); e != nil {
			t.Fatalf("%s PRE through gateway: %v", r.Kind, e)
		}
		if e := waitRead(ctx, readers[r.ID], "PRE"); e != nil {
			t.Fatalf("same client object for %s: %v", r.Kind, e)
		}
		t.Logf("PASS %s same endpoint and persistent client PRE read", r.Kind)
	}
	for _, r := range routes {
		if e := dbMarker(ctx, r.Kind, r.Listen, "PRE-WRITE", true); e != nil {
			t.Fatal(e)
		}
		a := backend[r.Kind]
		if e := dbMarker(ctx, r.Kind, a[0], "STG", false); e != nil {
			t.Fatal("STG isolation", e)
		}
		if e := dbMarker(ctx, r.Kind, a[1], "PRE-WRITE", false); e != nil {
			t.Fatal("PRE write", e)
		}
		if e := dbMarker(ctx, r.Kind, a[1], "PRE", true); e != nil {
			t.Fatal(e)
		}
		t.Logf("PASS %s write only reached PRE", r.Kind)
	}
	if e := g.Switch(ctx, "real", "stg", 4*time.Second, true); e != nil {
		t.Fatal(e)
	}
	for _, r := range routes {
		if e := dbMarker(ctx, r.Kind, r.Listen, "STG", false); e != nil {
			t.Fatal(e)
		}
	}
	for _, r := range routes {
		if e := waitRead(ctx, readers[r.ID], "STG"); e != nil {
			t.Fatal(e)
		}
	}
	t.Logf("PASS %d real routes STG → PRE → STG using unchanged client objects", len(routes))
}
func dbMarker(ctx context.Context, kind, addr, want string, seed bool) error {
	var got string
	var e error
	switch kind {
	case "postgresql":
		c, e := pgx.Connect(ctx, "postgresql://test@"+addr+"/postgres?sslmode=disable")
		if e != nil {
			return e
		}
		defer c.Close(ctx)
		if seed {
			_, e = c.Exec(ctx, "CREATE TABLE IF NOT EXISTS gateway_test_marker (marker text); TRUNCATE gateway_test_marker")
			if e != nil {
				return e
			}
			_, e = c.Exec(ctx, "INSERT INTO gateway_test_marker VALUES ($1)", want)
			return e
		}
		e = c.QueryRow(ctx, "SELECT marker FROM gateway_test_marker").Scan(&got)
		if e != nil {
			return e
		}
	case "redis":
		c := redis.NewClient(&redis.Options{Addr: addr, Password: os.Getenv("DBGW_REDIS_PASSWORD"), MaxRetries: -1})
		defer c.Close()
		if seed {
			return c.Set(ctx, "gateway-test-marker", want, 0).Err()
		}
		got, e = c.Get(ctx, "gateway-test-marker").Result()
	case "mongodb":
		c, e := mongo.Connect(options.Client().ApplyURI("mongodb://" + addr).SetDirect(true))
		if e != nil {
			return e
		}
		defer c.Disconnect(ctx)
		col := c.Database("gateway_test").Collection("marker")
		if seed {
			_, e = col.ReplaceOne(ctx, bson.M{"_id": "fixture"}, bson.M{"_id": "fixture", "marker": want}, options.Replace().SetUpsert(true))
			return e
		}
		var row struct {
			Marker string `bson:"marker"`
		}
		e = col.FindOne(ctx, bson.M{"_id": "fixture"}).Decode(&row)
		got = row.Marker
	case "clickhouse", "clickhouse-http":
		o := &clickhouse.Options{Addr: []string{addr}, Auth: clickhouse.Auth{Database: "default", Username: "default"}, DialTimeout: 3 * time.Second}
		if kind == "clickhouse-http" {
			o.Protocol = clickhouse.HTTP
		}
		c, e := clickhouse.Open(o)
		if e != nil {
			return e
		}
		defer c.Close()
		if seed {
			if e = c.Exec(ctx, "CREATE TABLE IF NOT EXISTS gateway_test_marker (marker String) ENGINE=Memory"); e != nil {
				return e
			}
			if e = c.Exec(ctx, "TRUNCATE TABLE gateway_test_marker"); e != nil {
				return e
			}
			return c.Exec(ctx, "INSERT INTO gateway_test_marker VALUES (?)", want)
		}
		e = c.QueryRow(ctx, "SELECT marker FROM gateway_test_marker LIMIT 1").Scan(&got)
		if e != nil {
			return e
		}
	}
	if e != nil {
		return e
	}
	if got != want {
		return fmt.Errorf("expected %s, got %s", want, got)
	}
	return nil
}

func waitRead(ctx context.Context, read func(context.Context) (string, error), want string) error {
	deadline := time.Now().Add(8 * time.Second)
	for {
		c, cancel := context.WithTimeout(ctx, 2*time.Second)
		got, e := read(c)
		cancel()
		if e == nil {
			if got != want {
				return fmt.Errorf("unexpected successful response from stale environment: %s", got)
			}
			return nil
		}
		if time.Now().After(deadline) {
			return e
		}
		time.Sleep(100 * time.Millisecond)
	}
}
func persistentReader(ctx context.Context, kind, addr string) (func(context.Context) (string, error), func(), error) {
	switch kind {
	case "postgresql":
		p, e := pgxpool.New(ctx, "postgresql://test@"+addr+"/postgres?sslmode=disable")
		if e != nil {
			return nil, nil, e
		}
		return func(ctx context.Context) (string, error) {
			var s string
			e := p.QueryRow(ctx, "SELECT marker FROM gateway_test_marker").Scan(&s)
			return s, e
		}, p.Close, nil
	case "redis":
		c := redis.NewClient(&redis.Options{Addr: addr, Password: os.Getenv("DBGW_REDIS_PASSWORD"), MaxRetries: -1})
		return func(ctx context.Context) (string, error) { return c.Get(ctx, "gateway-test-marker").Result() }, func() { c.Close() }, nil
	case "mongodb":
		c, e := mongo.Connect(options.Client().ApplyURI("mongodb://" + addr).SetDirect(true).SetServerSelectionTimeout(2 * time.Second))
		if e != nil {
			return nil, nil, e
		}
		return func(ctx context.Context) (string, error) {
			var row struct {
				Marker string `bson:"marker"`
			}
			e := c.Database("gateway_test").Collection("marker").FindOne(ctx, bson.M{"_id": "fixture"}).Decode(&row)
			return row.Marker, e
		}, func() { c.Disconnect(context.Background()) }, nil
	case "clickhouse", "clickhouse-http":
		o := &clickhouse.Options{Addr: []string{addr}, Auth: clickhouse.Auth{Database: "default", Username: "default"}, DialTimeout: 2 * time.Second}
		if kind == "clickhouse-http" {
			o.Protocol = clickhouse.HTTP
		}
		c, e := clickhouse.Open(o)
		if e != nil {
			return nil, nil, e
		}
		return func(ctx context.Context) (string, error) {
			var s string
			e := c.QueryRow(ctx, "SELECT marker FROM gateway_test_marker LIMIT 1").Scan(&s)
			return s, e
		}, func() { c.Close() }, nil
	}
	return nil, nil, fmt.Errorf("unsupported kind")
}
