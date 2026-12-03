package sshmux

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/dotfrankruan/CatSync/internal/process"
)

// The mux-client lines below are the exact texts OpenSSH prints (mux.c
// mux_client_request_session, muxclient; error_f prefixes the function
// name). "Session open refused by peer" is what the master answers when
// sshd refuses the session channel (MaxSessions).
func TestClassifyLine(t *testing.T) {
	cases := map[string]muxLineKind{
		"mux_client_request_session: session request failed: Session open refused by peer":   lineRefused,
		"mux_client_request_session: session request failed: Session open refused by peer\r": lineRefused,
		"Master refused session request: Permission denied":                                  lineRefused,
		"Control socket connect(/tmp/catsync-1/m): Connection refused":                       lineBroken,
		"mux_client_request_session: read from master failed: Broken pipe":                   lineBroken,
		"mux_client_request_session: write packet: Broken pipe":                              lineBroken,
		"mux_client_request_session: master alive request failed":                            lineBroken,
		"muxclient: master hello exchange failed":                                            lineBroken,
		// Not mux-client lines: the remote command's or a direct
		// connection's own diagnostics must reach the caller.
		"Permission denied (publickey).":                                       lineOther,
		"ssh: connect to host h port 22: Connection refused":                   lineOther,
		"channel 0: open failed: administratively prohibited: open failed":     lineOther,
		"find: '/data/x': Permission denied":                                   lineOther,
		"touch: cannot touch '/data/mux_client_x': No such file or directory":  lineOther,
		"Warning: Permanently added 'h' (ED25519) to the list of known hosts.": lineOther,
	}
	for line, want := range cases {
		if got := classifyLine(line); got != want {
			t.Errorf("classifyLine(%q) = %d, want %d", line, got, want)
		}
	}
}

func TestMuxFilterStripsMuxLines(t *testing.T) {
	var dst strings.Builder
	f := newMuxFilter(&dst)
	input := "mux_client_request_session: session request failed: Session open refused by peer\r\n" +
		"find: '/x': Permission denied\nControl socket conn"
	for _, chunk := range []string{input[:10], input[10:50], input[50:]} {
		if _, err := f.Write([]byte(chunk)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := f.Write([]byte("ect(/tmp/catsync-1/m): Connection refused\ntrailing")); err != nil {
		t.Fatal(err)
	}
	f.flush()
	if got, want := dst.String(), "find: '/x': Permission denied\ntrailing"; got != want {
		t.Errorf("forwarded stderr = %q, want %q", got, want)
	}
	if !f.refused || !f.broken || !f.other {
		t.Errorf("refused=%v broken=%v other=%v, want all true", f.refused, f.broken, f.other)
	}
	if !strings.HasPrefix(f.first, "mux_client_request_session") {
		t.Errorf("first mux line = %q", f.first)
	}

	quiet := newMuxFilter(nil)
	_, _ = quiet.Write([]byte("\n  \nmux_client_request_session: send fds failed\n"))
	quiet.flush()
	if quiet.other || !quiet.broken {
		t.Errorf("blank lines counted as output: other=%v broken=%v", quiet.other, quiet.broken)
	}
}

func TestDirectArgs(t *testing.T) {
	sock := "/tmp/catsync-1/m"
	args := []string{"-6", "-o", "ControlMaster=no", "-o", "ControlPath=" + sock, "-T", "u@h", "touch", "ControlPath=" + sock + "x"}
	if !usesSocket(args, sock) || usesSocket(args, "/tmp/catsync-2/m") {
		t.Error("usesSocket mismatch")
	}
	want := []string{"-6", "-o", "ControlMaster=no", "-o", "ControlPath=none", "-T", "u@h", "touch", "ControlPath=" + sock + "x"}
	if got := directArgs(args, sock); !reflect.DeepEqual(got, want) {
		t.Errorf("directArgs = %v, want %v", got, want)
	}
	if args[4] != "ControlPath="+sock {
		t.Error("directArgs modified its input")
	}
}

func TestRetryable(t *testing.T) {
	exit := func(code int) error { return &process.ExitError{Name: "ssh", Code: code} }
	muxOnly := &muxFilter{broken: true}
	withOutput := &muxFilter{broken: true, other: true}
	if !retryable(exit(255), 0, muxOnly) {
		t.Error("exit 255 with only mux lines is not retryable")
	}
	if retryable(exit(255), 1, muxOnly) {
		t.Error("a command that wrote stdout is retryable")
	}
	if retryable(exit(255), 0, withOutput) {
		t.Error("a command with its own stderr is retryable")
	}
	if retryable(exit(1), 0, muxOnly) {
		t.Error("a remote exit status is retryable")
	}
	if retryable(errors.New("start failed"), 0, muxOnly) {
		t.Error("a start failure is retryable")
	}
}

func TestGate(t *testing.T) {
	g := newGate(2)
	ctx := context.Background()
	if err := g.acquire(ctx); err != nil {
		t.Fatal(err)
	}
	if err := g.acquire(ctx); err != nil {
		t.Fatal(err)
	}
	short, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	if err := g.acquire(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("third acquire = %v, want a deadline error", err)
	}
	got := make(chan error, 1)
	go func() { got <- g.acquire(ctx) }()
	time.Sleep(20 * time.Millisecond)
	g.release()
	select {
	case err := <-got:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("release did not wake a waiter")
	}
	if g.shrink() || g.currentLimit() != 1 {
		t.Errorf("shrink from 2: limit = %d", g.currentLimit())
	}
	if !g.shrink() || g.currentLimit() != 1 {
		t.Errorf("shrink at 1 must report the floor and keep 1, limit = %d", g.currentLimit())
	}
	g.release()
	g.release()
	if newGate(0).currentLimit() != 1 {
		t.Error("a zero limit must become 1")
	}
}

// The dumps below are trimmed real "ssh -G" output (OpenSSH 9.9): without a
// ControlPath ssh -G prints no controlpath line, and an unset
// ConnectTimeout prints "none".
func TestParseSettings(t *testing.T) {
	plain := "user root\nhostname 127.0.0.1\ncontrolmaster false\nconnecttimeout none\ncontrolpersist no\n"
	s, ok := parseSettings(strings.NewReader(plain))
	if !ok || s.UserMaster() || s.HasConnectTimeout() {
		t.Errorf("plain dump: %+v ok=%v", s, ok)
	}
	own := "controlmaster auto\ncontrolpath /root/.ssh/cm-f9274bb3e7b4\nconnecttimeout 7\ncontrolpersist 300\n"
	s, ok = parseSettings(strings.NewReader(own))
	if !ok || !s.UserMaster() || s.ControlPath != "/root/.ssh/cm-f9274bb3e7b4" || !s.HasConnectTimeout() || s.ControlMaster != "auto" {
		t.Errorf("user-master dump: %+v ok=%v", s, ok)
	}
	manual := "controlmaster false\ncontrolpath /home/u/.ssh/mux\n"
	if s, _ := parseSettings(strings.NewReader(manual)); !s.UserMaster() {
		t.Error("ControlMaster=no with a ControlPath (a master started by hand) is not detected")
	}
	if s, _ := parseSettings(strings.NewReader("controlmaster false\ncontrolpath none\n")); s.UserMaster() {
		t.Error("ControlPath none counts as a user master")
	}
	if _, ok := parseSettings(strings.NewReader("usage: dbclient [options]\n")); ok {
		t.Error("output without controlmaster parsed as an OpenSSH dump")
	}
}

func TestProbeArgs(t *testing.T) {
	c := Config{User: "u", Host: "2001:db8::1", Port: 2222, IPv6: true}
	if got, want := c.probeArgs(), []string{"-6", "-p", "2222", "-G", "u@2001:db8::1"}; !reflect.DeepEqual(got, want) {
		t.Errorf("probeArgs = %v, want %v", got, want)
	}
}

func TestPersistAndKeepalive(t *testing.T) {
	if DefaultPersist > time.Minute {
		t.Errorf("DefaultPersist = %v; a killed catsync would leave the socket open that long", DefaultPersist)
	}
	if KeepaliveInterval*2 >= DefaultPersist {
		t.Errorf("KeepaliveInterval %v leaves no margin under DefaultPersist %v", KeepaliveInterval, DefaultPersist)
	}
	if got := (Config{}).keepalive(); got != KeepaliveInterval {
		t.Errorf("default keepalive = %v, want %v", got, KeepaliveInterval)
	}
	if got := (Config{}).maxClients(); got != DefaultMaxClients {
		t.Errorf("default max clients = %d", got)
	}
}
