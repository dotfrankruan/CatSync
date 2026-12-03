//go:build unix

package sshmux

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/dotfrankruan/CatSync/internal/process"
)

// Real-OpenSSH checks. They run only when CATSYNC_REAL_SSH_HOST names a
// host (or ssh_config alias) that accepts non-interactive logins, ideally
// an sshd with "MaxSessions 2". CATSYNC_REAL_SSH_CONFIG optionally names an
// ssh_config file passed with -F. Example:
//
//	CATSYNC_REAL_SSH_HOST=t CATSYNC_REAL_SSH_CONFIG=$PWD/ssh_config \
//	    go test ./internal/sshmux -run RealOpenSSH -v
func realSSH(t *testing.T) Config {
	t.Helper()
	host := os.Getenv("CATSYNC_REAL_SSH_HOST")
	if host == "" {
		t.Skip("CATSYNC_REAL_SSH_HOST is not set")
	}
	prog := "ssh"
	if cfgFile := os.Getenv("CATSYNC_REAL_SSH_CONFIG"); cfgFile != "" {
		wrapper := filepath.Join(t.TempDir(), "ssh")
		script := "#!/bin/sh\nexec ssh -F '" + strings.ReplaceAll(cfgFile, "'", "'\\''") + "' \"$@\"\n"
		if err := os.WriteFile(wrapper, []byte(script), 0o700); err != nil {
			t.Fatal(err)
		}
		prog = wrapper
	}
	return Config{Program: prog, Host: host, BaseDir: shortTempDir(t)}
}

func realRun(m *Master, cfg Config, stderr *safeBuffer, cmd string) error {
	args := append(m.ClientOptions(), "-T", cfg.Host, cmd)
	return m.Run(context.Background(), process.Spec{Name: cfg.program(), Args: args, Stderr: stderr})
}

func TestRealOpenSSHMux(t *testing.T) {
	cfg := realSSH(t)
	s, err := Probe(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	t.Logf("ssh -G: %+v", s)
	cfg.MaxClients = 4
	cfg.ConnectTimeout = DefaultConnectTimeout
	var warnings []string
	cfg.Warn = func(s string) { warnings = append(warnings, s) }
	m, err := Start(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer m.Close(context.Background())
	if probeSocket(m.SocketPath()) != probeAlive {
		t.Fatal("probeSocket does not see the real master's hello")
	}

	// Four concurrent sessions against MaxSessions 2: OpenSSH falls back
	// internally for the refused ones; the cap shrinks and the noise is
	// stripped.
	var stderr safeBuffer
	runConcurrently(t, 4, func(int) error { return realRun(m, cfg, &stderr, "sleep 1") })
	t.Logf("cap after 4 concurrent sessions: %d", m.gate.currentLimit())
	if strings.Contains(stderr.String(), "mux_client") {
		t.Errorf("mux noise reached the caller: %q", stderr.String())
	}
	if !m.Usable() {
		t.Errorf("master abandoned: %v", warnings)
	}
	runConcurrently(t, 4, func(int) error { return realRun(m, cfg, &stderr, "true") })

	// A SIGKILLed master: the next command is clean and later ones go
	// direct.
	pid := realMasterPID(t, cfg, m)
	if err := syscall.Kill(pid, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	if err := realRun(m, cfg, &stderr, "true"); err != nil {
		t.Fatalf("Run after SIGKILL: %v", err)
	}
	if m.Usable() || len(warnings) != 1 {
		t.Errorf("usable = %v warnings = %v after the master died", m.Usable(), warnings)
	}
	if strings.Contains(stderr.String(), "Control socket") {
		t.Errorf("stale-socket noise reached the caller: %q", stderr.String())
	}
}

func TestRealOpenSSHKeepalive(t *testing.T) {
	cfg := realSSH(t)
	cfg.Persist = 2 * time.Second
	cfg.Keepalive = 500 * time.Millisecond
	m, err := Start(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	time.Sleep(5 * time.Second)
	if probeSocket(m.SocketPath()) != probeAlive {
		t.Error("real master idled out despite the keepalive")
	}
	CloseAllNow(EmergencyTimeout)
	if _, err := os.Lstat(m.Dir()); !os.IsNotExist(err) {
		t.Errorf("control directory survived CloseAllNow: %v", err)
	}
	_ = m.Close(context.Background())

	// Without the keepalive the master ends after ControlPersist.
	cfg.Keepalive = time.Hour
	m2, err := Start(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer m2.Close(context.Background())
	time.Sleep(4 * time.Second)
	if r := probeSocket(m2.SocketPath()); r != probeGone {
		t.Errorf("abandoned master still answers after ControlPersist (probe %d)", r)
	}
}

// realMasterPID asks the master for its PID with "ssh -O check".
func realMasterPID(t *testing.T, cfg Config, m *Master) int {
	t.Helper()
	var stderr safeBuffer
	err := process.Run(context.Background(), process.Spec{
		Name: cfg.program(), Args: []string{"-o", "ControlPath=" + m.SocketPath(), "-O", "check", cfg.Host}, Stderr: &stderr,
	})
	if err != nil {
		t.Fatalf("-O check: %v (%s)", err, stderr.String())
	}
	s := stderr.String()
	i := strings.Index(s, "pid=")
	if i < 0 {
		t.Fatalf("-O check output %q", s)
	}
	s = s[i+4:]
	if j := strings.IndexByte(s, ')'); j >= 0 {
		s = s[:j]
	}
	pid, err := strconv.Atoi(s)
	if err != nil {
		t.Fatal(err)
	}
	return pid
}
