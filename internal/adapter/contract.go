package adapter

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"os"
	"time"
)

// Observation contains only already-sanitized display shapes and aggregate metrics.
// Keys and counter reset markers are private in-memory collector state, not stored.
type Observation struct {
	Key, Fingerprint, Operation, Shape string
	At                                 time.Time
	Calls                              int64
	TotalMS                            float64
	Rows, Scanned                      int64
	Plan                               string
}
type Snapshot struct {
	Cumulative   bool
	Reset        string
	Observations []Observation
	Truncated    bool
	Source       string
}
type Adapter interface {
	Probe(context.Context, Upstream) error
	Capture(context.Context, Upstream, string) (Snapshot, error)
}

func Credentials(u Upstream) (string, *tls.Config, error) {
	var password string
	if u.resolvedPassword != nil {
		if u.PasswordEnv != "" {
			return "", nil, errors.New("conflicting upstream credentials")
		}
		password = *u.resolvedPassword
	} else if u.PasswordEnv != "" {
		var ok bool
		password, ok = os.LookupEnv(u.PasswordEnv)
		if !ok {
			return "", nil, errors.New("configured credential environment variable is unset")
		}
	}
	var cfg *tls.Config
	if u.TLS {
		host, _, _ := net.SplitHostPort(u.Address)
		cfg = &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12}
	}
	return password, cfg, nil
}
