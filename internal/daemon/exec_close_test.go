package daemon

import (
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/dotfrankruan/CatSync/internal/daemon/protocol"
)

// TestExecSessionCloseUnblocksStalledStreams: when the consumer of one
// stream (stdout) has stopped reading, the frame reader blocks handing the
// next stdout frame to its pipe. Close must still release a reader waiting
// on the other stream (stderr) and end the frame reader. Before the fix the
// rsh agent hung forever at shutdown in exactly this state.
func TestExecSessionCloseUnblocksStalledStreams(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	// The server side drains whatever the client writes (the cancel frame).
	go func() { _, _ = io.Copy(io.Discard, server) }()
	s := newExecSession(client)

	frame := func(typ byte, payload []byte) []byte {
		b := make([]byte, 5+len(payload))
		b[0] = typ
		binary.BigEndian.PutUint32(b[1:], uint32(len(payload)))
		copy(b[5:], payload)
		return b
	}
	// One stdout frame nobody reads: the frame reader blocks in the pipe.
	sent := make(chan struct{})
	go func() {
		_, _ = server.Write(frame(protocol.ExecFrameStdout, []byte("out")))
		close(sent)
	}()
	select {
	case <-sent:
	case <-time.After(5 * time.Second):
		t.Fatal("stdout frame was not read off the stream")
	}

	stderrDone := make(chan error, 1)
	go func() {
		_, err := io.Copy(io.Discard, s.Stderr())
		stderrDone <- err
	}()
	time.Sleep(50 * time.Millisecond) // let the reader block on stderr

	closed := make(chan struct{})
	go func() { s.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not return")
	}
	select {
	case <-stderrDone:
	case <-time.After(5 * time.Second):
		t.Fatal("stderr reader still blocked after Close")
	}
	select {
	case <-s.exitCh:
	case <-time.After(5 * time.Second):
		t.Fatal("frame reader still blocked after Close")
	}
}
