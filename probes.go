package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"net"
	"net/url"
	"os"
	"time"
)

func Probe(ctx context.Context, u Upstream) error {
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
	password := ""
	if u.PasswordEnv != "" {
		var ok bool
		password, ok = os.LookupEnv(u.PasswordEnv)
		if !ok {
			return errors.New("health credential environment variable is unset")
		}
	}
	host, _, _ := net.SplitHostPort(u.Address)
	var tlsCfg *tls.Config
	if u.TLS {
		tlsCfg = &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12}
	}
	var e error
	switch u.Kind {
	case "postgresql":
		p := url.URL{Scheme: "postgresql", Host: u.Address, Path: "/" + u.Database, User: url.UserPassword(u.User, password)}
		q := p.Query()
		if u.TLS {
			q.Set("sslmode", "verify-full")
		} else {
			q.Set("sslmode", "disable")
		}
		p.RawQuery = q.Encode()
		var c *pgx.Conn
		c, e = pgx.Connect(ctx, p.String())
		if e == nil {
			defer c.Close(context.Background())
			e = c.Ping(ctx)
		}
	case "redis":
		c := redis.NewClient(&redis.Options{Addr: u.Address, Username: u.User, Password: password, TLSConfig: tlsCfg, MaxRetries: -1, DialTimeout: 3 * time.Second, ReadTimeout: 3 * time.Second, WriteTimeout: 3 * time.Second})
		defer c.Close()
		e = c.Ping(ctx).Err()
	case "mongodb":
		o := options.Client().ApplyURI("mongodb://" + u.Address).SetDirect(true).SetConnectTimeout(3 * time.Second).SetServerSelectionTimeout(3 * time.Second)
		if tlsCfg != nil {
			o.SetTLSConfig(tlsCfg)
		}
		if u.User != "" {
			source := u.Database
			if source == "" {
				source = "admin"
			}
			o.SetAuth(options.Credential{Username: u.User, Password: password, AuthSource: source})
		}
		var c *mongo.Client
		c, e = mongo.Connect(o)
		if e == nil {
			defer func() {
				clean, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				c.Disconnect(clean)
			}()
			e = c.Ping(ctx, readpref.Primary())
		}
	case "clickhouse", "clickhouse-http":
		o := &clickhouse.Options{Addr: []string{u.Address}, Auth: clickhouse.Auth{Database: u.Database, Username: u.User, Password: password}, TLS: tlsCfg, DialTimeout: 3 * time.Second}
		if u.Kind == "clickhouse-http" {
			o.Protocol = clickhouse.HTTP
		}
		var c clickhouse.Conn
		c, e = clickhouse.Open(o)
		if e == nil {
			defer c.Close()
			e = c.Ping(ctx)
		}
	default:
		return errors.New("unsupported protocol")
	}
	if e != nil {
		return fmt.Errorf("%s authentication or protocol check failed", u.Kind)
	}
	return nil
}
