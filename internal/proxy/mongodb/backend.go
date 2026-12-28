package mongodb

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"time"

	"github.com/nguyen-vti/db-gateway/internal/adapter"
	"github.com/xdg-go/scram"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func packed(d bson.D) bson.Raw {
	b, e := bson.Marshal(d)
	if e != nil {
		panic("invalid internal command BSON")
	}
	return b
}
func okDoc(d bson.Raw) bool { n, ok := d.Lookup("ok").AsFloat64OK(); return ok && n == 1 }
func payload(d bson.Raw) ([]byte, bool) {
	sub, b, ok := d.Lookup("payload").BinaryOK()
	return b, ok && sub == 0 && len(b) <= 8192
}
func commandWire(c net.Conn, d bson.D) (bson.Raw, error) {
	id := nextID.Add(1)
	if e := writeFrame(c, frame{ID: id, Op: opMsg, Doc: packed(d)}); e != nil {
		return nil, e
	}
	r, e := readFrame(c)
	if e != nil || r.Op != opMsg || r.ResponseTo != id || r.Flags != 0 || len(r.Sequences) != 0 {
		return nil, errors.New("invalid MongoDB backend response")
	}
	if !okDoc(r.Doc) {
		return nil, errors.New("MongoDB backend command failed")
	}
	return r.Doc, nil
}
func connectBackend(ctx context.Context, u adapter.Upstream) (net.Conn, error) {
	pw, tc, e := adapter.Credentials(u)
	if e != nil || u.User == "" || pw == "" {
		return nil, errors.New("backend credential unavailable")
	}
	conn, e := (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, "tcp", u.Address)
	if e != nil {
		return nil, errors.New("backend connection failed")
	}
	success := false
	defer func() {
		if !success {
			conn.Close()
		}
	}()
	_ = conn.SetDeadline(time.Now().Add(8 * time.Second))
	if tc != nil {
		c := tls.Client(conn, tc)
		if e = c.HandshakeContext(ctx); e != nil {
			return nil, errors.New("backend TLS verification failed")
		}
		conn = c
	}
	// No compression, speculative credentials, or topology discovery.
	hello, e := commandWire(conn, bson.D{{Key: "hello", Value: 1}, {Key: "$db", Value: "admin"}})
	if e != nil {
		return nil, errors.New("backend hello failed")
	}
	max, ok := hello.Lookup("maxWireVersion").AsInt64OK()
	if !ok || max < 8 {
		return nil, errors.New("unsupported MongoDB backend wire version")
	}
	primary, ok := hello.Lookup("isWritablePrimary").BooleanOK()
	if !ok {
		primary, _ = hello.Lookup("ismaster").BooleanOK()
	}
	if !primary {
		return nil, errors.New("managed MongoDB requires a writable primary endpoint")
	}
	db := u.Database
	if db == "" {
		db = "admin"
	}
	client, e := scram.SHA256.NewClient(u.User, pw, "")
	if e != nil {
		return nil, errors.New("backend SCRAM setup failed")
	}
	conv := client.NewConversation()
	first, e := conv.Step("")
	if e != nil {
		return nil, errors.New("backend SCRAM setup failed")
	}
	r, e := commandWire(conn, bson.D{{Key: "saslStart", Value: 1}, {Key: "mechanism", Value: "SCRAM-SHA-256"}, {Key: "payload", Value: bson.Binary{Subtype: 0, Data: []byte(first)}}, {Key: "options", Value: bson.D{{Key: "skipEmptyExchange", Value: true}}}, {Key: "$db", Value: db}})
	if e != nil {
		return nil, errors.New("backend SCRAM start failed")
	}
	conversation, ok := r.Lookup("conversationId").Int32OK()
	data, pok := payload(r)
	if !ok || !pok {
		return nil, errors.New("invalid backend SCRAM response")
	}
	for i := 0; i < 3; i++ {
		response, e := conv.Step(string(data))
		if e != nil {
			return nil, errors.New("backend SCRAM proof failed")
		}
		done, _ := r.Lookup("done").BooleanOK()
		if conv.Done() && conv.Valid() && done {
			_ = conn.SetDeadline(time.Time{})
			success = true
			return conn, nil
		}
		r, e = commandWire(conn, bson.D{{Key: "saslContinue", Value: 1}, {Key: "conversationId", Value: conversation}, {Key: "payload", Value: bson.Binary{Subtype: 0, Data: []byte(response)}}, {Key: "$db", Value: db}})
		if e != nil {
			return nil, errors.New("backend SCRAM continue failed")
		}
		data, pok = payload(r)
		if !pok {
			return nil, errors.New("invalid backend SCRAM response")
		}
		// Servers may require an empty final acknowledgement.
		done, _ = r.Lookup("done").BooleanOK()
		if conv.Done() && conv.Valid() && done {
			_ = conn.SetDeadline(time.Time{})
			success = true
			return conn, nil
		}
	}
	return nil, errors.New("backend SCRAM incomplete")
}
