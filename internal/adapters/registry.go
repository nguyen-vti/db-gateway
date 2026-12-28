package adapters

import (
	"context"
	"errors"
	"github.com/nguyen-vti/db-gateway/internal/adapter"
	"github.com/nguyen-vti/db-gateway/internal/adapters/clickhouse"
	"github.com/nguyen-vti/db-gateway/internal/adapters/mongodb"
	"github.com/nguyen-vti/db-gateway/internal/adapters/postgresql"
	"github.com/nguyen-vti/db-gateway/internal/adapters/redis"
	"net"
	"time"
)

var registry = map[string]adapter.Adapter{"postgresql": postgresql.Adapter{}, "redis": redis.Adapter{}, "mongodb": mongodb.Adapter{}, "clickhouse": clickhouse.Adapter{}, "clickhouse-http": clickhouse.Adapter{}}

func Supports(kind string) bool { _, ok := registry[kind]; return ok }
func Probe(ctx context.Context, u adapter.Upstream) error {
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	if u.Probe == "tcp" {
		c, e := (&net.Dialer{}).DialContext(ctx, "tcp", u.Address)
		if e != nil {
			return errors.New("TCP unreachable")
		}
		c.Close()
		return nil
	}
	a, ok := registry[u.Kind]
	if !ok {
		return errors.New("unsupported protocol")
	}
	return a.Probe(ctx, u)
}
func Capture(ctx context.Context, u adapter.Upstream, db string) (adapter.Snapshot, error) {
	a, ok := registry[u.Kind]
	if !ok {
		return adapter.Snapshot{}, errors.New("unsupported protocol")
	}
	return a.Capture(ctx, u, db)
}
