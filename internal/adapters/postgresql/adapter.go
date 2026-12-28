package postgresql

import (
	"context"
	"errors"
	"github.com/jackc/pgx/v5"
	"github.com/nguyen-vti/db-gateway/internal/adapter"
	"net/url"
	"time"
)

type Adapter struct{}

func connect(ctx context.Context, u adapter.Upstream) (*pgx.Conn, error) {
	pw, _, e := adapter.Credentials(u)
	if e != nil {
		return nil, e
	}
	p := url.URL{Scheme: "postgresql", Host: u.Address, Path: "/" + u.Database, User: url.UserPassword(u.User, pw)}
	q := p.Query()
	q.Set("application_name", "db_gateway_capture")
	if u.TLS {
		q.Set("sslmode", "verify-full")
	} else {
		q.Set("sslmode", "disable")
	}
	p.RawQuery = q.Encode()
	return pgx.Connect(ctx, p.String())
}
func (Adapter) Probe(ctx context.Context, u adapter.Upstream) error {
	c, e := connect(ctx, u)
	if e != nil {
		return errors.New("postgresql authentication or protocol check failed")
	}
	defer c.Close(context.Background())
	if c.Ping(ctx) != nil {
		return errors.New("postgresql protocol check failed")
	}
	return nil
}
func (Adapter) Capture(ctx context.Context, u adapter.Upstream, _ string) (adapter.Snapshot, error) {
	s := adapter.Snapshot{Cumulative: true, Source: "pg_stat_statements"}
	c, e := connect(ctx, u)
	if e != nil {
		return s, errors.New("PostgreSQL capture connection failed; check configured credentials")
	}
	defer c.Close(context.Background())
	if e = c.QueryRow(ctx, "SELECT stats_reset::text FROM pg_stat_statements_info").Scan(&s.Reset); e != nil {
		return s, errors.New("pg_stat_statements_info unavailable; enable extension and grant statistics read access")
	}
	rows, e := c.Query(ctx, `SELECT dbid::text || ':' || userid::text || ':' || queryid::text, queryid::text, left(query,4096), calls,total_exec_time,rows,shared_blks_read FROM pg_stat_statements WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database()) AND toplevel AND query IS NOT NULL AND queryid IS NOT NULL AND query NOT ILIKE '%pg_stat_statements%' ORDER BY queryid,userid LIMIT 5001`)
	if e != nil {
		return s, errors.New("pg_stat_statements unavailable; grant read access to query statistics")
	}
	defer rows.Close()
	for rows.Next() {
		var o adapter.Observation
		var q, id string
		if e = rows.Scan(&o.Key, &id, &q, &o.Calls, &o.TotalMS, &o.Rows, &o.Scanned); e != nil {
			return s, errors.New("invalid PostgreSQL statistics")
		}
		o.Operation, o.Shape = adapter.SQLShape(q)
		o.Fingerprint = adapter.Fingerprint("pg", id, o.Shape)
		o.At = time.Now().UTC()
		s.Observations = append(s.Observations, o)
	}
	if rows.Err() != nil {
		return s, errors.New("PostgreSQL statistics read interrupted")
	}
	if len(s.Observations) > 5000 {
		s.Observations = s.Observations[:5000]
		s.Truncated = true
	}
	return s, nil
}
