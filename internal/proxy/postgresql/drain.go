package postgresql

import (
	"encoding/binary"
	"errors"
	"io"
	"sync"
)

// DrainSession tracks PostgreSQL wire boundaries, not SQL text. A session
// remains busy through transaction ReadyForQuery statuses T/E and through
// every pipelined Query/Sync. A partial extended cycle is never idle.
type DrainSession struct {
	mu                                  sync.Mutex
	close                               func()
	pending                             uint64
	extended, startup, draining, closed bool
	status                              byte
}

func NewDrainSession(close func()) *DrainSession {
	return &DrainSession{close: close, startup: true, status: 'I'}
}
func (d *DrainSession) idleClose() {
	if d.draining && !d.closed && !d.startup && d.pending == 0 && !d.extended && d.status == 'I' {
		d.closed = true
		d.close()
	}
}
func (d *DrainSession) Drain(on bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.draining = on
	d.idleClose()
}
func (d *DrainSession) Ready() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.startup = false
	d.idleClose()
}

// UnknownOutcome is true if a client/server disappeared before a complete
// ReadyForQuery boundary. The route must not silently treat that as drained.
func (d *DrainSession) UnknownOutcome() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return !d.startup && (d.pending != 0 || d.extended)
}
func (d *DrainSession) sending(kind byte) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return false
	}
	switch kind {
	case 'Q', 'F':
		d.pending++
	case 'S':
		d.pending++
		d.extended = false
	case 'P', 'B', 'D', 'E', 'C', 'H':
		d.extended = true
	case 'd', 'c', 'f', 'X': // COPY data/done/fail and Terminate
	default:
		d.extended = true // conservative unknown protocol state
	}
	return true
}
func (d *DrainSession) readyForQuery(status byte) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.pending == 0 || (status != 'I' && status != 'T' && status != 'E') {
		return errors.New("unexpected PostgreSQL ReadyForQuery")
	}
	d.pending--
	d.status = status
	d.idleClose()
	return nil
}

// Relay preserves every frame byte. Only the five-byte header and the
// one-byte ReadyForQuery payload are inspected. Large payloads stream.
func (d *DrainSession) Relay(dst io.Writer, reader io.Reader, frontend bool) (int64, error) {
	var total int64
	var h [5]byte
	buf := make([]byte, 32*1024)
	for {
		if _, e := io.ReadFull(reader, h[:]); e != nil {
			return total, e
		}
		size := binary.BigEndian.Uint32(h[1:])
		if size < 4 || size > 1<<30 {
			return total, errors.New("invalid PostgreSQL frame size")
		}
		if frontend && !d.sending(h[0]) {
			return total, io.EOF
		}
		if !frontend && h[0] == 'Z' {
			if size != 5 {
				return total, errors.New("invalid ReadyForQuery length")
			}
			var state [1]byte
			if _, e := io.ReadFull(reader, state[:]); e != nil {
				return total, e
			}
			if e := writeAll(dst, h[:]); e != nil {
				return total, e
			}
			if e := writeAll(dst, state[:]); e != nil {
				return total, e
			}
			total += 6
			if e := d.readyForQuery(state[0]); e != nil {
				return total, e
			}
		} else {
			if e := writeAll(dst, h[:]); e != nil {
				return total, e
			}
			total += 5
			remaining := int64(size) - 4
			lim := &io.LimitedReader{R: reader, N: remaining}
			n, e := io.CopyBuffer(dst, lim, buf)
			if e == nil && n != remaining {
				e = io.ErrUnexpectedEOF
			}
			total += n
			if e != nil {
				return total, e
			}
		}
	}
}
