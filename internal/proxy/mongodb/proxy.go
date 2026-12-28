// Package mongodb implements an experimental direct-only MongoDB managed
// protocol terminator. Each authenticated frontend owns a backend connection.
package mongodb

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"strings"
	"time"

	"github.com/nguyen-vti/db-gateway/internal/adapter"
	"github.com/nguyen-vti/db-gateway/internal/proxy"
	"github.com/xdg-go/scram"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type Proxy struct {
	tlsConfig *tls.Config
	readTx    readTxTracker
	drain     drainTracker
}

func New(tlsConfig *tls.Config) *Proxy {
	return &Proxy{tlsConfig: tlsConfig, readTx: readTxTracker{live: map[readTxKey]readTxState{}}}
}
func hello(name string) bson.Raw {
	// A synthetic single direct endpoint; never advertise physical server hosts.
	return packed(bson.D{
		{Key: "ok", Value: 1.0}, {Key: "isWritablePrimary", Value: true}, {Key: "ismaster", Value: true}, {Key: "helloOk", Value: true},
		{Key: "setName", Value: "db-gateway"}, {Key: "hosts", Value: bson.A{name}}, {Key: "primary", Value: name}, {Key: "me", Value: name},
		{Key: "minWireVersion", Value: int32(0)}, {Key: "maxWireVersion", Value: int32(8)},
		{Key: "maxBsonObjectSize", Value: int32(maxBSON)}, {Key: "maxMessageSizeBytes", Value: int32(maxMessage)}, {Key: "maxWriteBatchSize", Value: int32(100000)},
		{Key: "logicalSessionTimeoutMinutes", Value: int32(30)}, {Key: "connectionId", Value: nextID.Add(1)},
		{Key: "compression", Value: bson.A{}}, {Key: "saslSupportedMechs", Value: bson.A{"SCRAM-SHA-256"}},
	})
}
func isHello(cmd string) bool { return cmd == "hello" || strings.EqualFold(cmd, "ismaster") }
func response(w net.Conn, req frame, doc bson.Raw) error {
	op := opMsg
	if req.Op == opQuery {
		op = opReply
	}
	return writeFrame(w, frame{ID: nextID.Add(1), ResponseTo: req.ID, Op: op, Doc: doc})
}
func errorDoc(code int32, msg string) bson.Raw {
	return packed(bson.D{{Key: "ok", Value: 0.0}, {Key: "code", Value: code}, {Key: "errmsg", Value: msg}})
}
func authReply(done bool, data []byte) bson.Raw {
	return packed(bson.D{{Key: "ok", Value: 1.0}, {Key: "conversationId", Value: int32(1)}, {Key: "done", Value: done}, {Key: "payload", Value: bson.Binary{Subtype: 0, Data: data}}})
}
func authDB(m proxy.Mapping, db string) bool {
	if db == "admin" {
		return true
	}
	_, e := resolve(m, db)
	return e == nil
}

// Serve processes bounded MongoDB frames sequentially on a dedicated upstream
// socket. attach ties that socket to the owning gateway session for forced close.
func (p *Proxy) Serve(ctx context.Context, raw net.Conn, user string, v proxy.Verifier, m proxy.Mapping, u adapter.Upstream, readOnly bool, attach func(net.Conn) bool) error {
	c := raw
	_ = c.SetDeadline(time.Now().Add(10 * time.Second))
	if p.tlsConfig != nil {
		tc := tls.Server(c, p.tlsConfig)
		if e := tc.HandshakeContext(ctx); e != nil {
			return e
		}
		c = tc
	}
	// Idle monitor sockets may issue repeated hello without authentication.
	var upstream net.Conn
	defer func() {
		if upstream != nil {
			upstream.Close()
		}
	}()
	var conv *scram.ServerConversation
	var conversationDB string
	authenticated := false
	frontAddr := raw.LocalAddr().String()
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		f, e := readFrame(c)
		if e != nil {
			if errors.Is(e, io.EOF) || errors.Is(e, net.ErrClosed) {
				return nil
			}
			return e
		}
		if f.ResponseTo != 0 {
			return errors.New("invalid client responseTo")
		}
		cmd, e := command(f.Doc)
		if e != nil {
			return e
		}
		if _, e = checkedElements(f.Doc); e != nil {
			return e
		}
		if isHello(cmd) {
			if len(f.Sequences) != 0 {
				return errors.New("invalid hello message")
			}
			if f.Op != opQuery && f.Op != opMsg {
				return errors.New("invalid hello opcode")
			}
			// Do not respond to speculative SASL or agree to exhaust/compression;
			// drivers fall back to explicit SCRAM start and polling hello.
			if e = response(c, f, hello(frontAddr)); e != nil {
				return e
			}
			_ = c.SetDeadline(time.Time{})
			continue
		}
		if f.Op != opMsg || f.Flags != 0 {
			return errors.New("unsupported MongoDB wire form")
		}
		if !authenticated {
			db, ok := f.Doc.Lookup("$db").StringValueOK()
			if !ok || !authDB(m, db) || len(f.Sequences) != 0 {
				_ = response(c, f, errorDoc(18, "gateway authentication failed"))
				return errors.New("gateway auth failed")
			}
			_ = c.SetDeadline(time.Now().Add(10 * time.Second))
			switch cmd {
			case "saslStart":
				mechanism, _ := f.Doc.Lookup("mechanism").StringValueOK()
				data, pok := payload(f.Doc)
				if conv != nil || mechanism != "SCRAM-SHA-256" || !pok || v.Validate() != nil {
					_ = response(c, f, errorDoc(18, "gateway authentication failed"))
					return errors.New("invalid SCRAM start")
				}
				server, e := scram.SHA256.NewServer(func(name string) (scram.StoredCredentials, error) {
					if name != user {
						return scram.StoredCredentials{}, errors.New("invalid user")
					}
					return v.Credentials(), nil
				})
				if e != nil {
					return e
				}
				conv = server.NewConversation()
				challenge, e := conv.Step(string(data))
				if e != nil || conv.Username() != user || conv.AuthzID() != "" {
					_ = response(c, f, errorDoc(18, "gateway authentication failed"))
					return errors.New("gateway authentication failed")
				}
				conversationDB = db
				if e = response(c, f, authReply(false, []byte(challenge))); e != nil {
					return e
				}
			case "saslContinue":
				id, iok := f.Doc.Lookup("conversationId").Int32OK()
				data, pok := payload(f.Doc)
				if conv == nil || db != conversationDB || !iok || id != 1 || !pok {
					_ = response(c, f, errorDoc(18, "gateway authentication failed"))
					return errors.New("invalid SCRAM continuation")
				}
				final, e := conv.Step(string(data))
				if e != nil || !conv.Done() || !conv.Valid() {
					_ = response(c, f, errorDoc(18, "gateway authentication failed"))
					return errors.New("gateway authentication failed")
				}
				upstream, e = connectBackend(ctx, u)
				if e != nil {
					_ = response(c, f, errorDoc(18, "backend authentication or connection failed"))
					return e
				}
				if !attach(upstream) {
					return errors.New("gateway session closed")
				}
				authenticated = true
				if e = response(c, f, authReply(true, []byte(final))); e != nil {
					return e
				}
				_ = c.SetDeadline(time.Time{})
			default:
				_ = response(c, f, errorDoc(13, "gateway authentication required"))
				return errors.New("unauthenticated command")
			}
			continue
		}
		if readOnly {
			if e = checkReadOnly(cmd, f.Doc); e != nil {
				if e = response(c, f, errorDoc(13, "managed environment is read-only")); e != nil {
					return e
				}
				continue
			}
		}
		var tx readTxKey
		var txStarted bool
		cmd, logical, physical, e := rewriteRequest(&f, m)
		if e != nil {
			if e = response(c, f, errorDoc(13, "command or database mapping denied")); e != nil {
				return e
			}
			continue
		}
		if readOnly {
			tx, txStarted, e = p.admitReadTransaction(u.ID, cmd, f.Doc)
			if e != nil {
				if e = response(c, f, errorDoc(13, "read-only transaction not admitted")); e != nil {
					return e
				}
				continue
			}
		}
		op, e := p.drain.admit(u.ID, cmd, physical, f.Doc)
		if e != nil {
			if txStarted {
				p.readTx.finish(tx)
			}
			if e = response(c, f, errorDoc(13, "gateway draining or unknown transaction/cursor")); e != nil {
				return e
			}
			continue
		}
		// Forward one full uncompressed message and its correlated response, preserving
		// BSON types, document sequence payloads, lsid, txnNumber and write concern.
		_ = upstream.SetDeadline(time.Now().Add(120 * time.Second))
		if e = writeFrame(upstream, f); e != nil {
			p.drain.complete(op, u.ID, cmd, nil, false)
			if txStarted {
				p.readTx.finish(tx)
			}
			return e
		}
		r, e := readFrame(upstream)
		if e != nil {
			p.drain.complete(op, u.ID, cmd, nil, false)
			if txStarted {
				p.readTx.finish(tx)
			}
			return e
		}
		if r.Op != opMsg || r.Flags != 0 || r.ResponseTo != f.ID || len(r.Sequences) != 0 {
			p.drain.complete(op, u.ID, cmd, nil, false)
			if txStarted {
				p.readTx.finish(tx)
			}
			return errors.New("unexpected backend wire response")
		}
		_ = upstream.SetDeadline(time.Time{})
		if readOnly && txStarted && okDoc(r.Doc) {
			p.readTx.activate(tx)
		}
		if readOnly && ((txStarted && !okDoc(r.Doc)) || (cmd == "commitTransaction" && okDoc(r.Doc)) || cmd == "abortTransaction") {
			p.readTx.finish(tx)
		}
		physicalResponse := r.Doc
		r.Doc, e = rewriteResponse(r.Doc, cmd, logical, physical, m)
		if e != nil {
			p.drain.complete(op, u.ID, cmd, physicalResponse, true)
			return e
		}
		if e = writeFrame(c, r); e != nil {
			p.drain.complete(op, u.ID, cmd, physicalResponse, true)
			return e
		}
		p.drain.complete(op, u.ID, cmd, physicalResponse, true)
	}
}
