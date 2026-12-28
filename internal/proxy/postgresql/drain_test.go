package postgresql

import (
	"bytes"
	"testing"
)

func TestDrainPipelineAndOpenTransaction(t *testing.T) {
	closed := false
	d := NewDrainSession(func() { closed = true })
	d.Ready()
	if !d.sending('Q') || !d.sending('P') || !d.sending('S') {
		t.Fatal("admission failed")
	}
	d.Drain(true)
	if e := d.readyForQuery('I'); e != nil || closed {
		t.Fatal("closed with pipelined work")
	}
	if e := d.readyForQuery('T'); e != nil || closed {
		t.Fatal("closed open transaction")
	}
	if !d.sending('Q') {
		t.Fatal("cannot finish transaction")
	}
	if e := d.readyForQuery('I'); e != nil || !closed {
		t.Fatal("idle not closed")
	}
}
func TestDrainPartialExtendedAndErrorTransaction(t *testing.T) {
	closed := false
	d := NewDrainSession(func() { closed = true })
	d.Ready()
	d.sending('P')
	d.sending('E')
	d.Drain(true)
	if closed {
		t.Fatal("closed unsynced extended operation")
	}
	d.sending('S')
	if e := d.readyForQuery('E'); e != nil || closed {
		t.Fatal("closed failed transaction")
	}
	d.Drain(false)
	d.sending('Q')
	if e := d.readyForQuery('I'); e != nil || closed {
		t.Fatal("timeout did not resume")
	}
	d.Drain(true)
	if !closed {
		t.Fatal("idle not closed")
	}
}
func TestDrainRelayPreservesFrames(t *testing.T) {
	d := NewDrainSession(func() {})
	d.Ready()
	front := []byte{'Q', 0, 0, 0, 6, 'x', 0}
	var sent bytes.Buffer
	n, e := d.Relay(&sent, bytes.NewReader(front), true)
	if n != int64(len(front)) || e == nil || !bytes.Equal(front, sent.Bytes()) {
		t.Fatal("query changed")
	}
	back := []byte{'C', 0, 0, 0, 6, 'x', 0, 'Z', 0, 0, 0, 5, 'I'}
	var got bytes.Buffer
	n, e = d.Relay(&got, bytes.NewReader(back), false)
	if n != int64(len(back)) || e == nil || !bytes.Equal(back, got.Bytes()) {
		t.Fatal("response changed")
	}
}
