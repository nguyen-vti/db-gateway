package analytics

import (
	"context"
	"database/sql"
	"github.com/nguyen-vti/db-gateway/internal/adapter"
	_ "modernc.org/sqlite"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func db(t *testing.T) *sql.DB {
	d, e := sql.Open("sqlite", filepath.Join(t.TempDir(), "test.db"))
	if e != nil {
		t.Fatal(e)
	}
	d.SetMaxOpenConns(1)
	t.Cleanup(func() { d.Close() })
	return d
}
func sample(id string, c int64, ms float64) adapter.Observation {
	return adapter.Observation{Key: id, Fingerprint: "fp", Operation: "SELECT", Shape: "SELECT * FROM orders WHERE id = ?", At: time.Now(), Calls: c, TotalMS: ms, Rows: c}
}
func TestCumulativeBaselineDeltaAndReset(t *testing.T) {
	d := newDelta()
	a := adapter.Snapshot{Cumulative: true, Reset: "1", Observations: []adapter.Observation{sample("a", 10, 100)}}
	if len(d.Take(a)) != 0 {
		t.Fatal("baseline counted")
	}
	a.Observations = []adapter.Observation{sample("a", 13, 160), sample("b", 2, 50)}
	r := d.Take(a)
	if len(r) != 2 || r[0].Calls != 3 || r[0].TotalMS != 60 || r[1].Calls != 2 {
		t.Fatal(r)
	}
	if len(d.Take(a)) != 0 {
		t.Fatal("duplicate count")
	}
	a.Reset = "2"
	a.Observations = []adapter.Observation{sample("a", 1, 3)}
	if len(d.Take(a)) != 0 {
		t.Fatal("reset counted stale calls")
	}
	a.Observations = []adapter.Observation{sample("a", 2, 5)}
	r = d.Take(a)
	if len(r) != 1 || r[0].TotalMS != 2 {
		t.Fatal(r)
	}
}
func TestEventBaselineAndOverlapDedup(t *testing.T) {
	d := newDelta()
	s := adapter.Snapshot{Observations: []adapter.Observation{sample("old", 1, 2)}}
	if len(d.Take(s)) != 0 {
		t.Fatal("old entry counted")
	}
	s.Observations = append(s.Observations, sample("new", 1, 8))
	if q := d.Take(s); len(q) != 1 || q[0].Key != "new" {
		t.Fatal(q)
	}
	if len(d.Take(s)) != 0 {
		t.Fatal("duplicated event")
	}
}
func TestPersistenceAndWeightedAnalytics(t *testing.T) {
	mgr, e := NewManager(db(t))
	if e != nil {
		t.Fatal(e)
	}
	defer mgr.Close()
	u := adapter.Upstream{ID: "pg-stg", Environment: "stg", Kind: "postgresql"}
	if e = mgr.record(u, "pg_stat_statements", []adapter.Observation{sample("secret-id", 2, 10), sample("different-id", 8, 90)}); e != nil {
		t.Fatal(e)
	}
	r, e := mgr.Report(context.Background(), "pg-stg", 24*time.Hour, 100)
	if e != nil {
		t.Fatal(e)
	}
	if len(r.Top) != 1 || r.Top[0].Calls != 10 || r.Top[0].AvgMS != 10 || r.Top[0].TotalMS != 100 {
		t.Fatalf("weighted mean %v", r.Top)
	}
	if len(r.Recent) != 2 || strings.Contains(r.Recent[0].Shape, "secret-id") {
		t.Fatal(r.Recent)
	}
	q, e := mgr.Report(context.Background(), "other", 24*time.Hour, 100)
	if e != nil || len(q.Top) != 0 {
		t.Fatal(q, e)
	}
}
func TestCaptureDoesNotRunUntilStarted(t *testing.T) {
	mgr, e := NewManager(db(t))
	if e != nil {
		t.Fatal(e)
	}
	defer mgr.Close()
	if len(mgr.Status()) != 0 {
		t.Fatal("capture enabled by default")
	}
	u := adapter.Upstream{ID: "x", Kind: "mongodb"}
	if e = mgr.Start(u, "", time.Second); e == nil {
		t.Fatal("missing database not rejected")
	}
}
