package gateway

import (
	"context"
	"fmt"
	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"os"
	"strings"
	"testing"
	"time"
)

// Opt-in, disposable loopback fixtures only. Enabling instrumentation here is test setup,
// not application behavior. Never target any actual deployment.
func TestRealAnalytics(t *testing.T) {
	if os.Getenv("DBGW_REAL_ANALYTICS") != "1" {
		t.Skip("opt-in disposable real capture fixtures")
	}
	g, _ := openCore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	secret := "analytics_private_fixture_123"
	type spec struct{ k, key, user, db, pass, captureDB string }
	specs := []spec{{"postgresql", "PG", "test", "postgres", "", ""}, {"redis", "REDIS", "", "", "DBGW_REDIS_PASSWORD", ""}, {"mongodb", "MONGO", "", "admin", "", "gateway_analytics_fixture"}, {"clickhouse", "CH", "default", "default", "", ""}, {"clickhouse-http", "CH_HTTP", "default", "default", "", ""}}
	var runs []func() error
	for _, s := range specs {
		addr := os.Getenv("DBGW_" + s.key + "_STG")
		if !strings.HasPrefix(addr, "127.0.0.1:") {
			t.Fatalf("missing disposable loopback address: %s", s.key)
		}
		u := Upstream{ID: s.k, Name: s.k, Kind: s.k, Environment: "stg", Address: addr, Probe: "protocol", User: s.user, Database: s.db, PasswordEnv: s.pass}
		if e := g.PutUpstream(u); e != nil {
			t.Fatal(e)
		}
		switch s.k {
		case "postgresql":
			c, e := pgx.Connect(ctx, "postgresql://test@"+addr+"/postgres?sslmode=disable")
			if e != nil {
				t.Fatal(e)
			}
			defer c.Close(ctx)
			if _, e = c.Exec(ctx, "CREATE EXTENSION IF NOT EXISTS pg_stat_statements; CREATE TABLE IF NOT EXISTS gateway_analytics_fixture (key text); INSERT INTO gateway_analytics_fixture VALUES ('test')"); e != nil {
				t.Fatal(e)
			}
			runs = append(runs, func() error {
				var n int64
				return c.QueryRow(ctx, "SELECT count(*) FROM gateway_analytics_fixture WHERE key=$1", secret).Scan(&n)
			})
		case "redis":
			c := redis.NewClient(&redis.Options{Addr: addr, Password: os.Getenv("DBGW_REDIS_PASSWORD"), ClientName: "fixture_app"})
			defer c.Close()
			runs = append(runs, func() error {
				if e := c.Set(ctx, secret, "never persist value", time.Minute).Err(); e != nil {
					return e
				}
				return c.Get(ctx, secret).Err()
			})
		case "mongodb":
			c, e := mongo.Connect(options.Client().ApplyURI("mongodb://" + addr).SetDirect(true).SetAppName("fixture_app"))
			if e != nil {
				t.Fatal(e)
			}
			defer c.Disconnect(ctx)
			d := c.Database(s.captureDB)
			if e = d.RunCommand(ctx, bson.D{{Key: "profile", Value: 2}}).Err(); e != nil {
				t.Fatal(e)
			}
			runs = append(runs, func() error {
				_, e := d.Collection("orders").InsertOne(ctx, bson.M{"customer": secret})
				if e != nil {
					return e
				}
				var row bson.M
				return d.Collection("orders").FindOne(ctx, bson.M{"customer": secret}).Decode(&row)
			})
		case "clickhouse", "clickhouse-http":
			o := &clickhouse.Options{Addr: []string{addr}, Auth: clickhouse.Auth{Database: "default", Username: "default"}}
			if s.k == "clickhouse-http" {
				o.Protocol = clickhouse.HTTP
			}
			c, e := clickhouse.Open(o)
			if e != nil {
				t.Fatal(e)
			}
			defer c.Close()
			var baseline uint64
			if e := c.QueryRow(ctx, "SELECT toUInt64(1)").Scan(&baseline); e != nil {
				t.Fatal(e)
			}
			if e := c.Exec(ctx, "SYSTEM FLUSH LOGS"); e != nil {
				t.Fatal(e)
			}
			runs = append(runs, func() error {
				var n uint64
				if e := c.QueryRow(ctx, "SELECT count() FROM numbers(200) WHERE toString(number) = ?", secret).Scan(&n); e != nil {
					return e
				}
				return c.Exec(ctx, "SYSTEM FLUSH LOGS")
			})
		}
		if e := g.StartCapture(u.ID, s.captureDB, 5*time.Second); e != nil {
			t.Fatal(e)
		}
	}
	until := time.Now().Add(18 * time.Second)
	for {
		status := g.Queries.Status()
		ready := len(status) == len(specs)
		for _, s := range status {

			if s.Phase != "capturing" {
				ready = false
			}
		}
		if ready {
			break
		}
		if time.Now().After(until) {
			t.Fatal("capture baseline not ready", status)
		}
		time.Sleep(200 * time.Millisecond)
	}
	for _, run := range runs {
		if e := run(); e != nil {
			t.Fatal(e)
		}
	}
	until = time.Now().Add(25 * time.Second)
	for {
		ready := true
		for _, s := range specs {
			r, e := g.Queries.Report(ctx, s.k, 24*time.Hour, 100)
			if e != nil {
				t.Fatal(e)
			}
			found := false
			for _, q := range r.Top {
				if strings.Contains(q.Shape, secret) || strings.Contains(q.Shape, "never persist value") {
					t.Fatalf("secret persisted for %s: %s", s.k, q.Shape)
				}
				switch s.k {
				case "postgresql":
					found = found || strings.Contains(strings.ToLower(q.Shape), "gateway_analytics_fixture")
				case "redis":
					found = found || q.Operation == "GET"
				case "mongodb":
					found = found || q.Operation == "find" && strings.Contains(q.Shape, "customer")
				default:
					found = found || strings.Contains(strings.ToLower(q.Shape), "numbers")
				}
				if q.Calls <= 0 || q.TotalMS < 0 {
					t.Fatal(q)
				}
			}
			if !found {
				ready = false
			}
		}
		if ready {
			break
		}
		if time.Now().After(until) {
			for _, s := range specs {
				r, _ := g.Queries.Report(ctx, s.k, 24*time.Hour, 100)
				t.Logf("%s %v", s.k, r.Top)
			}
			t.Fatalf("missing query patterns; capture statuses %v", g.Queries.Status())
		}
		time.Sleep(250 * time.Millisecond)
	}
	for _, s := range specs {
		r, _ := g.Queries.Report(ctx, s.k, 24*time.Hour, 100)
		t.Logf("PASS %s: %d observed calls, %d normalized patterns", s.k, r.Calls, r.Unique)
		if e := g.StopCapture(s.k); e != nil {
			t.Fatal(e)
		}
	}
	for _, s := range g.Queries.Status() {
		if s.Running {
			t.Fatal(fmt.Sprint(s))
		}
	}
}
