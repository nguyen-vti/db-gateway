package clickhouse

import (
	"context"
	"errors"
	ch "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/nguyen-vti/db-gateway/internal/adapter"
	"strconv"
	"time"
)

type Adapter struct{}

func connect(u adapter.Upstream, capture bool) (ch.Conn, error) {
	pw, tlsCfg, e := adapter.Credentials(u)
	if e != nil {
		return nil, e
	}
	o := &ch.Options{Addr: []string{u.Address}, Auth: ch.Auth{Database: u.Database, Username: u.User, Password: pw}, TLS: tlsCfg, DialTimeout: 3 * time.Second}
	if capture {
		o.Settings = ch.Settings{"log_comment": "db_gateway_capture"}
	}
	if u.Kind == "clickhouse-http" {
		o.Protocol = ch.HTTP
	}
	return ch.Open(o)
}
func (Adapter) Probe(ctx context.Context, u adapter.Upstream) error {
	c, e := connect(u, false)
	if e != nil {
		return errors.New("ClickHouse authentication or protocol check failed")
	}
	defer c.Close()
	if c.Ping(ctx) != nil {
		return errors.New("ClickHouse authentication or protocol check failed")
	}
	return nil
}
func (Adapter) Capture(ctx context.Context, u adapter.Upstream, _ string) (adapter.Snapshot, error) {
	s := adapter.Snapshot{Source: "ClickHouse system.query_log"}
	c, e := connect(u, true)
	if e != nil {
		return s, errors.New("ClickHouse capture connection failed")
	}
	defer c.Close()
	rows, e := c.Query(ctx, `SELECT event_time_microseconds,query_id,normalized_query_hash,left(normalizeQuery(query),4096),query_duration_ms,result_rows,read_rows FROM system.query_log WHERE type='QueryFinish' AND is_initial_query=1 AND event_time>=now()-INTERVAL 5 MINUTE AND log_comment!='db_gateway_capture' ORDER BY event_time_microseconds DESC,query_id DESC LIMIT 512`)
	if e != nil {
		return s, errors.New("ClickHouse system.query_log unavailable; enable server query log and grant SELECT access")
	}
	defer rows.Close()
	for rows.Next() {
		var at time.Time
		var id, q string
		var h, ms, rr, sr uint64
		if e = rows.Scan(&at, &id, &h, &q, &ms, &rr, &sr); e != nil {
			return s, errors.New("invalid ClickHouse query log row")
		}
		op, shape := adapter.SQLShape(q)
		s.Observations = append(s.Observations, adapter.Observation{Key: adapter.Fingerprint("ch-event", id, at.UTC().String()), Fingerprint: adapter.Fingerprint("ch-shape", strconv.FormatUint(h, 10), shape), Operation: op, Shape: shape, At: at.UTC(), Calls: 1, TotalMS: float64(ms), Rows: limitUint(rr), Scanned: limitUint(sr)})
	}
	if rows.Err() != nil {
		return s, errors.New("ClickHouse query log read interrupted")
	}
	s.Truncated = len(s.Observations) >= 512
	return s, nil
}
func limitUint(n uint64) int64 {
	if n > 1<<63-1 {
		return 1<<63 - 1
	}
	return int64(n)
}
