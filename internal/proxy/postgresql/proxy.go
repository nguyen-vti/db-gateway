// Package postgresql terminates the PostgreSQL v3.0 startup and authentication
// handshake. Established traffic is relayed without query rewriting.
package postgresql

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/nguyen-vti/db-gateway/internal/adapter"
	"github.com/nguyen-vti/db-gateway/internal/proxy"
	"github.com/xdg-go/scram"
)

const startupTimeout = 10 * time.Second

type Client struct {
	Conn    net.Conn
	startup pgproto3.StartupMessage
}
type cancelTarget struct {
	address     string
	peer        string
	pid         uint32
	secret      []byte
	localSecret [4]byte
	tls         *tls.Config
}
type Proxy struct {
	tlsConfig *tls.Config
	mu        sync.Mutex
	keys      map[uint32]cancelTarget
}

func New(tlsConfig *tls.Config) *Proxy {
	return &Proxy{tlsConfig: tlsConfig, keys: map[uint32]cancelTarget{}}
}

func writeAll(w io.Writer, b []byte) error {
	for len(b) > 0 {
		n, e := w.Write(b)
		if e != nil {
			return e
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		b = b[n:]
	}
	return nil
}
func send(w io.Writer, msg pgproto3.BackendMessage) error {
	data, e := msg.Encode(nil)
	if e != nil {
		return e
	}
	return writeAll(w, data)
}
func fail(w io.Writer, code, msg string) error {
	_ = send(w, &pgproto3.ErrorResponse{Severity: "FATAL", Code: code, Message: msg})
	return errors.New(msg)
}
func readStartup(c net.Conn) ([]byte, error) {
	var h [4]byte
	if _, e := io.ReadFull(c, h[:]); e != nil {
		return nil, e
	}
	n := binary.BigEndian.Uint32(h[:])
	if n < 8 || n > 10000 {
		return nil, errors.New("invalid PostgreSQL startup length")
	}
	b := make([]byte, n-4)
	_, e := io.ReadFull(c, b)
	return b, e
}
func readPassword(c net.Conn) ([]byte, error) {
	var h [5]byte
	if _, e := io.ReadFull(c, h[:]); e != nil {
		return nil, e
	}
	n := binary.BigEndian.Uint32(h[1:])
	if h[0] != 'p' || n < 4 || n > 8192 {
		return nil, errors.New("invalid SASL response")
	}
	b := make([]byte, n-4)
	_, e := io.ReadFull(c, b)
	return b, e
}

// Begin reads bounded startup packets before the admission barrier, so a valid
// CancelRequest can still reach an in-flight query while the group is draining.
func (p *Proxy) Begin(c net.Conn) (*Client, error) {
	_ = c.SetDeadline(time.Now().Add(startupTimeout))
	encrypted := false
	for i := 0; i < 3; i++ {
		b, e := readStartup(c)
		if e != nil {
			return nil, e
		}
		switch binary.BigEndian.Uint32(b[:4]) {
		case 80877103: // SSLRequest
			if len(b) != 4 || encrypted {
				return nil, errors.New("invalid SSLRequest")
			}
			if p.tlsConfig == nil {
				if e = writeAll(c, []byte{'N'}); e != nil {
					return nil, e
				}
				continue
			}
			if e = writeAll(c, []byte{'S'}); e != nil {
				return nil, e
			}
			t := tls.Server(c, p.tlsConfig)
			if e = t.Handshake(); e != nil {
				return nil, e
			}
			c = t
			encrypted = true
		case 80877104: // GSSENCRequest
			if len(b) != 4 || encrypted {
				return nil, errors.New("invalid GSS request")
			}
			if e = writeAll(c, []byte{'N'}); e != nil {
				return nil, e
			}
		case 80877102: // CancelRequest, local random key, no response.
			// Legacy PostgreSQL 3.0 clients may send the opaque cancel key
			// without TLS. Require the same peer plus exact gateway key.
			var req pgproto3.CancelRequest
			if e = req.Decode(b); e != nil {
				return nil, e
			}
			p.cancel(req, peerHost(c.RemoteAddr()))
			return nil, nil
		default:
			if p.tlsConfig != nil && !encrypted {
				return nil, fail(c, "28000", "TLS required by gateway")
			}
			var startup pgproto3.StartupMessage
			if e = startup.Decode(b); e != nil || startup.ProtocolVersion != pgproto3.ProtocolVersion30 {
				return nil, fail(c, "08P01", "unsupported PostgreSQL startup protocol")
			}
			if startup.Parameters["user"] == "" || startup.Parameters["database"] == "" {
				return nil, fail(c, "28000", "gateway user and logical database required")
			}
			// Reject arbitrary options rather than allow a startup parameter to mutate
			// authorization, session options or database identity.
			for k, v := range startup.Parameters {
				switch k {
				case "user", "database", "application_name", "client_encoding":
					if k == "client_encoding" && !strings.EqualFold(v, "UTF8") {
						return nil, fail(c, "0A000", "only UTF8 client encoding supported")
					}
				default:
					return nil, fail(c, "0A000", "unsupported managed startup parameter")
				}
			}
			_ = c.SetDeadline(time.Time{})
			return &Client{Conn: c, startup: startup}, nil
		}
	}
	return nil, errors.New("too many startup negotiations")
}
func authenticate(c *Client, user string, v proxy.Verifier) error {
	if c.startup.Parameters["user"] != user {
		return fail(c.Conn, "28P01", "gateway authentication failed")
	}
	if e := v.Validate(); e != nil {
		return fail(c.Conn, "28P01", "gateway authentication failed")
	}
	// PostgreSQL delegates identity to the StartupMessage username; SCRAM
	// clients may send an empty/string-placeholder n= attribute.
	server, e := scram.SHA256.NewServer(func(string) (scram.StoredCredentials, error) { return v.Credentials(), nil })
	if e != nil {
		return fail(c.Conn, "28P01", "gateway authentication failed")
	}
	if e = send(c.Conn, &pgproto3.AuthenticationSASL{AuthMechanisms: []string{"SCRAM-SHA-256"}}); e != nil {
		return e
	}
	raw, e := readPassword(c.Conn)
	if e != nil {
		return fail(c.Conn, "28P01", "gateway authentication failed")
	}
	var initial pgproto3.SASLInitialResponse
	if initial.Decode(raw) != nil || initial.AuthMechanism != "SCRAM-SHA-256" {
		return fail(c.Conn, "28P01", "gateway authentication failed")
	}
	conv := server.NewConversation()
	challenge, e := conv.Step(string(initial.Data))
	if e != nil {
		return fail(c.Conn, "28P01", "gateway authentication failed")
	}
	if e = send(c.Conn, &pgproto3.AuthenticationSASLContinue{Data: []byte(challenge)}); e != nil {
		return e
	}
	raw, e = readPassword(c.Conn)
	if e != nil {
		return fail(c.Conn, "28P01", "gateway authentication failed")
	}
	final, e := conv.Step(string(raw))
	if e != nil || !conv.Valid() || !conv.Done() || conv.AuthzID() != "" {
		return fail(c.Conn, "28P01", "gateway authentication failed")
	}
	return send(c.Conn, &pgproto3.AuthenticationSASLFinal{Data: []byte(final)})
}

// Connect authenticates service, resolves a logical database, authenticates an
// independent backend session, then returns its raw connection and release hook.
// Do not call with a password resolved from untrusted client input.
func (p *Proxy) Connect(ctx context.Context, c *Client, user string, v proxy.Verifier, m proxy.Mapping, u adapter.Upstream, readOnly bool) (net.Conn, func(), error) {
	_ = c.Conn.SetDeadline(time.Now().Add(startupTimeout))
	// Authenticate before disclosing database mapping.
	if e := authenticate(c, user, v); e != nil {
		return nil, nil, e
	}
	target, e := m.Resolve(c.startup.Parameters["database"])
	if e != nil {
		return nil, nil, fail(c.Conn, "3D000", "database has no configured mapping")
	}
	pw, tlsCfg, e := adapter.Credentials(u)
	if e != nil || u.User == "" || pw == "" {
		return nil, nil, fail(c.Conn, "08006", "backend credential unavailable")
	}
	uri := url.URL{Scheme: "postgresql", Host: u.Address, Path: "/" + target, User: url.UserPassword(u.User, pw)}
	q := url.Values{"sslmode": {"disable"}, "connect_timeout": {"5"}, "min_protocol_version": {"3.0"}, "max_protocol_version": {"3.0"}}
	if tlsCfg != nil {
		q.Set("sslmode", "verify-full")
		q.Set("sslrootcert", "system")
	}
	uri.RawQuery = q.Encode()
	cfg, e := pgconn.ParseConfig(uri.String())
	if e != nil {
		return nil, nil, fail(c.Conn, "08006", "backend configuration invalid")
	}
	cfg.Fallbacks = nil
	cfg.TLSConfig = tlsCfg
	cfg.RuntimeParams = map[string]string{"client_encoding": "UTF8"}
	if readOnly {
		cfg.RuntimeParams["default_transaction_read_only"] = "on"
	}
	if app := c.startup.Parameters["application_name"]; app != "" {
		cfg.RuntimeParams["application_name"] = app
	}
	dialCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	db, e := pgconn.ConnectConfig(dialCtx, cfg)
	if e != nil {
		return nil, nil, fail(c.Conn, "08006", "backend authentication or connection failed")
	}
	success := false
	defer func() {
		if !success {
			_ = db.Close(context.Background())
		}
	}()
	if e = db.SyncConn(dialCtx); e != nil {
		return nil, nil, fail(c.Conn, "08006", "backend not ready")
	}
	h, e := db.Hijack()
	if e != nil {
		return nil, nil, fail(c.Conn, "08006", "backend handoff failed")
	}
	// Once hijacked, close raw connection on any handshake failure.
	defer func() {
		if !success {
			_ = h.Conn.Close()
		}
	}()
	if len(h.SecretKey) != 4 || h.TxStatus != 'I' {
		return nil, nil, fail(c.Conn, "08006", "unsupported backend startup state")
	}
	pid, key, release, e := p.register(cancelTarget{address: h.Conn.RemoteAddr().String(), peer: peerHost(c.Conn.RemoteAddr()), pid: h.PID, secret: append([]byte(nil), h.SecretKey...), tls: tlsCfg})
	if e != nil {
		return nil, nil, fail(c.Conn, "08006", "could not allocate cancel key")
	}
	defer func() {
		if !success {
			release()
		}
	}()
	if e = send(c.Conn, &pgproto3.AuthenticationOk{}); e != nil {
		return nil, nil, e
	}
	// Sending actual server parameter statuses is needed by node-postgres and libpq.
	names := make([]string, 0, len(h.ParameterStatuses))
	for k := range h.ParameterStatuses {
		names = append(names, k)
	}
	sort.Strings(names)
	for _, k := range names {
		if e = send(c.Conn, &pgproto3.ParameterStatus{Name: k, Value: h.ParameterStatuses[k]}); e != nil {
			return nil, nil, e
		}
	}
	if e = send(c.Conn, &pgproto3.BackendKeyData{ProcessID: pid, SecretKey: key[:]}); e != nil {
		return nil, nil, e
	}
	if e = send(c.Conn, &pgproto3.ReadyForQuery{TxStatus: 'I'}); e != nil {
		return nil, nil, e
	}
	_ = c.Conn.SetDeadline(time.Time{})
	_ = h.Conn.SetDeadline(time.Time{})
	success = true
	return h.Conn, release, nil
}
func (p *Proxy) register(t cancelTarget) (uint32, [4]byte, func(), error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for i := 0; i < 16; i++ {
		var raw [8]byte
		if _, e := rand.Read(raw[:]); e != nil {
			return 0, [4]byte{}, nil, e
		}
		pid := binary.BigEndian.Uint32(raw[:4])
		if pid == 0 || pid > 0x7fffffff {
			pid &= 0x7fffffff
			if pid == 0 {
				continue
			}
		}
		if _, exists := p.keys[pid]; exists {
			continue
		}
		copy(t.localSecret[:], raw[4:])
		p.keys[pid] = t
		return pid, t.localSecret, func() { p.mu.Lock(); delete(p.keys, pid); p.mu.Unlock() }, nil
	}
	return 0, [4]byte{}, nil, errors.New("cancel key allocation failed")
}
func peerHost(a net.Addr) string {
	h, _, e := net.SplitHostPort(a.String())
	if e != nil {
		return ""
	}
	return h
}
func (p *Proxy) cancel(r pgproto3.CancelRequest, peer string) {
	p.mu.Lock()
	t, ok := p.keys[r.ProcessID]
	p.mu.Unlock()
	if !ok || peer == "" || peer != t.peer || len(r.SecretKey) != 4 || subtle.ConstantTimeCompare(t.localSecret[:], r.SecretKey) != 1 {
		return
	}
	ctx, stop := context.WithTimeout(context.Background(), 3*time.Second)
	defer stop()
	c, e := (&net.Dialer{}).DialContext(ctx, "tcp", t.address)
	if e != nil {
		return
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(3 * time.Second))
	if t.tls != nil {
		ssl, _ := (&pgproto3.SSLRequest{}).Encode(nil)
		if writeAll(c, ssl) != nil {
			return
		}
		var b [1]byte
		if _, e = io.ReadFull(c, b[:]); e != nil || b[0] != 'S' {
			return
		}
		tc := tls.Client(c, t.tls)
		if tc.HandshakeContext(ctx) != nil {
			return
		}
		c = tc
	}
	data, e := (&pgproto3.CancelRequest{ProcessID: t.pid, SecretKey: t.secret}).Encode(nil)
	if e == nil {
		_ = writeAll(c, data)
	}
}

// RejectLimit closes a normal startup admitted only to inspect cancellation packets.
func (c *Client) RejectLimit() {
	_ = c.Conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
	_ = fail(c.Conn, "53300", "gateway connection limit reached")
}
