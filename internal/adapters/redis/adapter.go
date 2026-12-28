package redis

import (
	"context"
	"errors"
	"github.com/nguyen-vti/db-gateway/internal/adapter"
	redis "github.com/redis/go-redis/v9"
	"strconv"
	"time"
)

type Adapter struct{}

func connect(u adapter.Upstream, capture bool) (*redis.Client, error) {
	pw, tlsCfg, e := adapter.Credentials(u)
	if e != nil {
		return nil, e
	}
	name := ""
	if capture {
		name = "db_gateway_capture"
	}
	return redis.NewClient(&redis.Options{Addr: u.Address, Username: u.User, Password: pw, TLSConfig: tlsCfg, MaxRetries: -1, DialTimeout: 3 * time.Second, ReadTimeout: 3 * time.Second, WriteTimeout: 3 * time.Second, ClientName: name}), nil
}
func (Adapter) Probe(ctx context.Context, u adapter.Upstream) error {
	c, e := connect(u, false)
	if e != nil {
		return errors.New("Redis credentials unavailable")
	}
	defer c.Close()
	if c.Ping(ctx).Err() != nil {
		return errors.New("redis authentication or protocol check failed")
	}
	return nil
}
func (Adapter) Capture(ctx context.Context, u adapter.Upstream, _ string) (adapter.Snapshot, error) {
	s := adapter.Snapshot{Source: "redis SLOWLOG"}
	c, e := connect(u, true)
	if e != nil {
		return s, errors.New("Redis capture credentials unavailable")
	}
	defer c.Close()
	items, e := c.SlowLogGet(ctx, 512).Result()
	if e != nil {
		return s, errors.New("Redis SLOWLOG GET unavailable; grant slowlog read access")
	}
	s.Truncated = len(items) >= 512
	for _, v := range items {
		if v.ClientName == "db_gateway_capture" {
			continue
		}
		op, shape := adapter.RedisShape(v.Args)
		if op == "SLOWLOG" {
			continue
		}
		s.Observations = append(s.Observations, adapter.Observation{Key: strconv.FormatInt(v.ID, 10) + ":" + strconv.FormatInt(v.Time.Unix(), 10), Fingerprint: adapter.Fingerprint("redis", op, shape), Operation: op, Shape: shape, At: v.Time.UTC(), Calls: 1, TotalMS: float64(v.Duration) / float64(time.Millisecond)})
	}
	return s, nil
}
