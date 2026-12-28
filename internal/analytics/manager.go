package analytics

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"github.com/nguyen-vti/db-gateway/internal/adapter"
	"github.com/nguyen-vti/db-gateway/internal/adapters"
	"math"
	"sort"
	"strings"
	"sync"
	"time"
)

const retention = 7 * 24 * time.Hour
const maxRows = 50000
const maxWorkers = 16

type CaptureStatus struct {
	Upstream        string `json:"upstream"`
	Kind            string `json:"kind"`
	Environment     string `json:"environment"`
	Database        string `json:"database,omitempty"`
	Source          string `json:"source"`
	Running         bool   `json:"running"`
	Phase           string `json:"phase"`
	Error           string `json:"error,omitempty"`
	LastPoll        string `json:"last_poll,omitempty"`
	IntervalSeconds int    `json:"interval_seconds"`
	Truncated       bool   `json:"truncated"`
	Samples         int64  `json:"samples"`
}
type worker struct {
	status CaptureStatus
	cancel context.CancelFunc
	done   chan struct{}
}
type Manager struct {
	db      *sql.DB
	mu      sync.Mutex
	workers map[string]*worker
	closing bool
}

func NewManager(db *sql.DB) (*Manager, error) {
	_, e := db.Exec(`CREATE TABLE IF NOT EXISTS query_samples(id INTEGER PRIMARY KEY AUTOINCREMENT, captured_at INTEGER NOT NULL, observed_at INTEGER NOT NULL, upstream TEXT NOT NULL, environment TEXT NOT NULL, kind TEXT NOT NULL, source TEXT NOT NULL, fingerprint TEXT NOT NULL, operation TEXT NOT NULL, shape TEXT NOT NULL, calls INTEGER NOT NULL, total_ms REAL NOT NULL, rows_count INTEGER NOT NULL, scanned INTEGER NOT NULL, plan TEXT NOT NULL); CREATE INDEX IF NOT EXISTS query_samples_upstream_time ON query_samples(upstream,captured_at); CREATE INDEX IF NOT EXISTS query_samples_time ON query_samples(captured_at);`)
	if e != nil {
		return nil, e
	}
	m := &Manager{db: db, workers: map[string]*worker{}}
	if e = m.prune(); e != nil {
		return nil, e
	}
	return m, nil
}
func (m *Manager) prune() error {
	_, e := m.db.Exec(`DELETE FROM query_samples WHERE captured_at < ? OR id IN (SELECT id FROM query_samples ORDER BY id DESC LIMIT -1 OFFSET ?)`, time.Now().Add(-retention).UnixMilli(), maxRows)
	return e
}
func (m *Manager) Start(u adapter.Upstream, database string, interval time.Duration) error {
	if !adapters.Supports(u.Kind) || u.ID == "" {
		return errors.New("unsupported or missing upstream")
	}
	if u.Kind == "mongodb" && (strings.TrimSpace(database) == "" || len(database) > 63 || strings.ContainsAny(database, "/\\. \"$\x00")) {
		return errors.New("MongoDB capture requires a valid profiled database name")
	}
	if u.Kind != "mongodb" {
		database = ""
	}
	if interval < 5*time.Second || interval > 5*time.Minute {
		return errors.New("capture interval must be 5–300 seconds")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closing {
		return errors.New("query capture is closing")
	}
	if w, ok := m.workers[u.ID]; ok && w.status.Running {
		return errors.New("capture already running for this upstream")
	}
	running := 0
	for _, w := range m.workers {
		if w.status.Running {
			running++
		}
	}
	if running >= maxWorkers {
		return errors.New("capture worker limit reached")
	}
	ctx, cancel := context.WithCancel(context.Background())
	w := &worker{status: CaptureStatus{Upstream: u.ID, Kind: u.Kind, Environment: u.Environment, Database: database, Running: true, Phase: "baselining", IntervalSeconds: int(interval / time.Second)}, cancel: cancel, done: make(chan struct{})}
	m.workers[u.ID] = w
	go m.run(ctx, w, u, database, interval)
	return nil
}
func (m *Manager) run(ctx context.Context, w *worker, u adapter.Upstream, database string, interval time.Duration) {
	defer func() {
		m.mu.Lock()
		w.status.Running = false
		w.status.Phase = "stopped"
		m.mu.Unlock()
		close(w.done)
	}()
	d := newDelta()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if ctx.Err() != nil {
			return
		}
		poll, cancel := context.WithTimeout(ctx, 8*time.Second)
		s, e := adapters.Capture(poll, u, database)
		cancel()
		if ctx.Err() != nil {
			return
		}
		var n int
		if e == nil {
			next := d.clone()
			samples := next.Take(s)
			if e = m.record(u, s.Source, samples); e == nil {
				n = len(samples)
				d = next
			}
		}
		m.mu.Lock()
		w.status.LastPoll = time.Now().UTC().Format(time.RFC3339)
		w.status.Source = s.Source
		w.status.Truncated = s.Truncated
		if e != nil {
			w.status.Phase = "error"
			w.status.Error = e.Error()
		} else {
			w.status.Phase = "capturing"
			w.status.Error = ""
			w.status.Samples += int64(n)
		}
		m.mu.Unlock()
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
func (m *Manager) Stop(id string) error {
	m.mu.Lock()
	w, ok := m.workers[id]
	if !ok || !w.status.Running {
		m.mu.Unlock()
		return nil
	}
	w.cancel()
	done := w.done
	m.mu.Unlock()
	<-done
	return nil
}
func (m *Manager) Running(id string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	w := m.workers[id]
	return w != nil && w.status.Running
}
func (m *Manager) Close() {
	m.mu.Lock()
	m.closing = true
	var done []chan struct{}
	for _, w := range m.workers {
		if w.status.Running {
			w.cancel()
			done = append(done, w.done)
		}
	}
	m.mu.Unlock()
	for _, ch := range done {
		<-ch
	}
}
func (m *Manager) Status() []CaptureStatus {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := []CaptureStatus{}
	for _, w := range m.workers {
		out = append(out, w.status)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Upstream < out[j].Upstream })
	return out
}
func (m *Manager) record(u adapter.Upstream, source string, rows []adapter.Observation) error {
	if len(rows) == 0 {
		return m.prune()
	}
	tx, e := m.db.Begin()
	if e != nil {
		return errors.New("query analytics storage unavailable")
	}
	defer tx.Rollback()
	stmt, e := tx.Prepare(`INSERT INTO query_samples(captured_at,observed_at,upstream,environment,kind,source,fingerprint,operation,shape,calls,total_ms,rows_count,scanned,plan) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)`)
	if e != nil {
		return errors.New("query analytics storage unavailable")
	}
	defer stmt.Close()
	now := time.Now()
	for _, r := range rows {
		if r.Calls <= 0 || r.Calls > 1e12 || r.TotalMS < 0 || r.TotalMS > 1e15 || math.IsNaN(r.TotalMS) || math.IsInf(r.TotalMS, 0) || r.Rows < 0 || r.Rows > 1e12 || r.Scanned < 0 || r.Scanned > 1e12 || r.Fingerprint == "" {
			continue
		}
		if r.At.IsZero() {
			r.At = now
		}
		if len(r.Shape) > 2048 {
			r.Shape = r.Shape[:2048] + " …"
		}
		if _, e = stmt.Exec(now.UnixMilli(), r.At.UnixMilli(), u.ID, u.Environment, u.Kind, source, r.Fingerprint, r.Operation, r.Shape, r.Calls, r.TotalMS, r.Rows, r.Scanned, r.Plan); e != nil {
			return errors.New("query analytics storage write failed")
		}
	}
	if _, e = tx.Exec(`DELETE FROM query_samples WHERE captured_at < ? OR id IN (SELECT id FROM query_samples ORDER BY id DESC LIMIT -1 OFFSET ?)`, now.Add(-retention).UnixMilli(), maxRows); e != nil {
		return errors.New("query analytics retention failed")
	}
	if tx.Commit() != nil {
		return errors.New("query analytics storage commit failed")
	}
	return nil
}

type QueryRecord struct {
	Upstream    string  `json:"upstream"`
	Environment string  `json:"environment"`
	Kind        string  `json:"kind"`
	Source      string  `json:"source"`
	Fingerprint string  `json:"fingerprint"`
	Operation   string  `json:"operation"`
	Shape       string  `json:"shape"`
	Calls       int64   `json:"calls"`
	TotalMS     float64 `json:"total_ms"`
	AvgMS       float64 `json:"avg_ms"`
	Rows        int64   `json:"rows"`
	Scanned     int64   `json:"scanned"`
	Plan        string  `json:"plan"`
	ObservedAt  int64   `json:"observed_at"`
	Advice      string  `json:"advice"`
}
type Report struct {
	Top           []QueryRecord   `json:"top"`
	Recent        []QueryRecord   `json:"recent"`
	Capture       []CaptureStatus `json:"capture"`
	Calls         int64           `json:"calls"`
	TotalMS       float64         `json:"total_ms"`
	Unique        int64           `json:"unique"`
	RetentionDays int             `json:"retention_days"`
	MaxRecords    int             `json:"max_records"`
}

func advice(q QueryRecord) string {
	switch q.Kind {
	case "postgresql":
		if q.AvgMS >= 100 || q.Scanned > 1000 {
			return "Review EXPLAIN (BUFFERS) on a safe test copy; inspect indexes and disk reads."
		}
		if q.Calls >= 100 {
			return "Frequent query: review batching and connection reuse."
		}
	case "redis":
		if q.Operation == "KEYS" {
			return "Use incremental SCAN instead of KEYS on large datasets."
		}
		if q.AvgMS >= 10 {
			return "Review command complexity, large keys and batching."
		}
	case "mongodb":
		if q.Plan == "COLLSCAN" || q.Scanned > 100 && q.Scanned > q.Rows*10 {
			return "Check filter indexes with explain; high document scan or COLLSCAN."
		}
		if q.AvgMS >= 100 {
			return "Inspect query plan and index selectivity on test data."
		}
	case "clickhouse", "clickhouse-http":
		if q.Scanned > 100000 || q.AvgMS >= 100 {
			return "Review ORDER BY, partition pruning, PREWHERE and read_rows with EXPLAIN."
		}
	}
	return "Review total execution time and frequency before optimizing."
}
func (m *Manager) Report(ctx context.Context, upstream string, window time.Duration, limit int) (Report, error) {
	return m.ReportSorted(ctx, upstream, window, limit, "total")
}
func (m *Manager) ReportSorted(ctx context.Context, upstream string, window time.Duration, limit int, sortBy string) (Report, error) {
	order := "SUM(total_ms) DESC, SUM(calls) DESC"
	switch sortBy {
	case "", "total":
	case "calls":
		order = "SUM(calls) DESC, SUM(total_ms) DESC"
	case "avg":
		order = "SUM(total_ms)/SUM(calls) DESC, SUM(calls) DESC"
	default:
		return Report{}, errors.New("invalid analytics sort")
	}
	out := Report{Top: []QueryRecord{}, Recent: []QueryRecord{}, Capture: m.Status(), RetentionDays: 7, MaxRecords: maxRows}
	if window < time.Hour || window > retention || limit < 1 || limit > 200 {
		return out, errors.New("window must be 1–168 hours and limit 1–200")
	}
	cutoff := time.Now().Add(-window).UnixMilli()
	where := " WHERE captured_at >= ?"
	args := []any{cutoff}
	if upstream != "" {
		where += " AND upstream=?"
		args = append(args, upstream)
	}
	if e := m.db.QueryRowContext(ctx, `SELECT COALESCE(SUM(calls),0),COALESCE(SUM(total_ms),0),COUNT(DISTINCT upstream||':'||fingerprint) FROM query_samples`+where, args...).Scan(&out.Calls, &out.TotalMS, &out.Unique); e != nil {
		return out, errors.New("query analytics summary unavailable")
	}
	col := `upstream,environment,kind,source,fingerprint,operation,shape`
	top := `SELECT ` + col + `,SUM(calls),SUM(total_ms),SUM(rows_count),SUM(scanned),MAX(plan),MAX(observed_at) FROM query_samples` + where + ` GROUP BY ` + col + ` ORDER BY ` + order + ` LIMIT ?`
	recent := `SELECT ` + col + `,calls,total_ms,rows_count,scanned,plan,observed_at FROM query_samples` + where + ` ORDER BY id DESC LIMIT ?`
	for _, x := range []struct {
		query string
		dest  *[]QueryRecord
	}{{top, &out.Top}, {recent, &out.Recent}} {
		rs, e := m.db.QueryContext(ctx, x.query, append(append([]any{}, args...), limit)...)
		if e != nil {
			return out, errors.New("query analytics lookup failed")
		}
		for rs.Next() {
			var r QueryRecord
			if e = rs.Scan(&r.Upstream, &r.Environment, &r.Kind, &r.Source, &r.Fingerprint, &r.Operation, &r.Shape, &r.Calls, &r.TotalMS, &r.Rows, &r.Scanned, &r.Plan, &r.ObservedAt); e != nil {
				rs.Close()
				return out, fmt.Errorf("query analytics row unavailable")
			}
			if r.Calls > 0 {
				r.AvgMS = r.TotalMS / float64(r.Calls)
			}
			r.Advice = advice(r)
			*x.dest = append(*x.dest, r)
		}
		e = rs.Err()
		rs.Close()
		if e != nil {
			return out, errors.New("query analytics read interrupted")
		}
	}
	return out, nil
}
