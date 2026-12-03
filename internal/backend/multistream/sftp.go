package multistream

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/pkg/sftp"

	"github.com/dotfrankruan/CatSync/internal/backend"
	"github.com/dotfrankruan/CatSync/internal/process"
	"github.com/dotfrankruan/CatSync/internal/target"
)

// SFTPConfig describes one system-SSH SFTP session: ssh is executed with
// an argument array (never a shell), using the user's own ssh
// configuration, credentials, agent, known_hosts, ProxyJump, and hardware
// keys. CatSync never parses or overrides any of those; the only exception
// is connection multiplexing, which the caller controls through
// StreamSSHOptions and AuxSSHOptions.
type SFTPConfig struct {
	// Program is the ssh executable; empty means "ssh" (PATH lookup). It
	// may be an absolute path containing spaces — it is passed to exec
	// verbatim, never through a shell. Only empty and NUL-containing values
	// are rejected.
	Program string
	// Dest is the validated remote destination; only [user@]host goes onto
	// the ssh command line — the remote path never does.
	Dest target.Destination
	// IPv6 adds -6.
	IPv6 bool
	// Port selects an explicit SSH server port. Zero uses ssh_config.
	Port int
	// StreamSSHOptions are extra ssh options for every SFTP data session,
	// placed after -p and before -T. The executor sets the connection-
	// multiplexing opt-out (-o ControlMaster=no -o ControlPath=none) so
	// parallel sessions never share one TCP connection. Nil adds nothing.
	StreamSSHOptions []string
	// AuxSSHOptions are extra ssh options for the short controlled
	// commands (touch, test -ef, source identity), placed after -p and
	// before -T. The executor sets them to route those commands through the
	// run's multiplexing master. Nil adds nothing.
	AuxSSHOptions []string
	// RunAux runs those short controlled commands; nil selects
	// process.Run under Handshake. The executor sets it to its runAux,
	// which goes through the multiplexing master (capping concurrent mux
	// sessions and retrying a refused one over a direct connection) and
	// applies the run-wide login limit itself, to direct logins only. So
	// Handshake is not taken around RunAux: a command served by the master
	// makes no login. Every command run through it is idempotent.
	RunAux func(ctx context.Context, spec process.Spec) error
	// Env lists environment additions for the ssh process (see
	// process.Spec.Env); values are never printed or logged.
	Env []string
	// Stderr receives ssh's stderr (kept strictly separate from the SFTP
	// protocol stream on stdout); nil discards it.
	Stderr io.Writer
	// OnSession, when set, is called with +1 when a session starts and -1
	// after it has been torn down, so a progress display can report live
	// connection counts.
	OnSession func(delta int)
	// Dial opens one data connection for a non-SSH transport (the daemon
	// transport). When set, startSessionQuiet uses it instead of an ssh process;
	// cleanup releases transport resources exactly once.
	Dial func(ctx context.Context) (io.ReadWriteCloser, func(), error)
	// SetMtime replaces the remote `touch` used to set an exact nanosecond
	// mtime. Nil keeps the SSH implementation.
	SetMtime func(ctx context.Context, remotePath string, t time.Time) error
	// SameFile replaces the remote `test a -ef b` inode comparison.
	SameFile func(ctx context.Context, a, b string) (bool, error)
	// RemoteIdentity replaces the remote find-based exact source identity
	// query used to bind a download to the planned size and mtime.
	RemoteIdentity func(ctx context.Context, remotePath string) (size uint64, mtime time.Time, err error)
	// OnEvent, when set, receives session-lifecycle and first-write timing
	// events (see SessionEvent) from SessionPool and the transfer engine. It
	// is diagnostic only: it may be called concurrently from background
	// goroutines and must not block. When nil, no event is built and no
	// clock is read.
	OnEvent func(SessionEvent)
	// DialConcurrency bounds how many background ramp dials one
	// SessionPool runs at the same time (see SessionPool). Zero means
	// DefaultDialConcurrency; 1 dials strictly one at a time. It never
	// applies to the first session, the BatchMode probe, or the eager
	// (prompting) ramp, which are always sequential.
	DialConcurrency int
	// NoPrompt tells a SessionPool that the caller has already proven the
	// ssh configuration authenticates without input and that other
	// connections may be drawing output: every session, including the
	// first, is dialed with BatchMode and ramps up in the background, and
	// the per-file ssh commands (touch, test -ef, the find identity check)
	// carry BatchMode too, and so do WithClients sessions, whose ssh stderr
	// is then kept off the terminal. A session 0 that has not logged in
	// within the BatchMode deadline is aborted with ErrDialTimeout. It has
	// no effect on the Dial transport, which never prompts.
	NoPrompt bool
	// Admit, when set, is called by a SessionPool before every dial
	// (session 0, the BatchMode probe, eager and concurrent background ramp
	// dials, replacements) and must block until the session may count
	// against a caller-wide connection budget, or fail when ctx ends (Close
	// and cancellation end it). It may be called from several goroutines at
	// once. The returned release is called exactly once: after a failed or
	// aborted dial has been reaped, or after the session has been torn down.
	Admit func(ctx context.Context) (release func(), err error)
	// Handshake, when set, bounds the logins in progress across every user
	// of a caller-wide limiter (for example several pools and other ssh
	// processes of one run). It is called before each login starts and must
	// block until the login may begin, or fail when ctx ends; done is
	// called exactly once, when the login has finished (the session is
	// ready, or the dial failed or was aborted). A SessionPool calls it
	// after Admit for every dial; the per-file helper commands (touch,
	// test -ef, the find identity check, and their Dial-transport
	// replacements SetMtime, SameFile, RemoteIdentity) and WithClients
	// hold it for their whole, short, run, except helper commands run
	// through RunAux, which limits their direct logins itself. It may be
	// called from several goroutines at once.
	Handshake func(ctx context.Context) (done func(), err error)
}

// gated runs fn as one login under SFTPConfig.Handshake: fn starts once
// the limiter admits it, and the login counts as finished when fn returns.
func (c SFTPConfig) gated(ctx context.Context, fn func() error) error {
	if c.Handshake == nil {
		return fn()
	}
	done, err := c.Handshake(ctx)
	if err != nil {
		return fmt.Errorf("multistream: waiting to log in: %w", err)
	}
	if done != nil {
		defer done()
	}
	return fn()
}

// DefaultDialConcurrency is the default bound on background dials one
// SessionPool has in flight at once. sshd's default "MaxStartups 10:30:100"
// starts dropping new connections at random once 10 are unauthenticated at
// the same time, counted over every client of the server. Four per pool
// keeps two pools of one run (overlapping stages) at 8, below that limit,
// with room for CatSync's short per-file ssh commands and for other users;
// and for the usual --streams 4 it brings a file's sessions up in one login
// round trip.
const DefaultDialConcurrency = 4

// batchModeArgv returns the Command argv with "-o BatchMode=yes" inserted
// just before "-T" (after -6/-p, which keep their positions), so that ssh
// fails instead of prompting for a password, passphrase, PIN, or host-key
// confirmation. SessionPool uses it for every session it dials once data
// may already be flowing.
func batchModeArgv(argv []string) []string {
	at := 1
	for i, a := range argv {
		if i > 0 && a == "-T" {
			at = i
			break
		}
	}
	out := make([]string, 0, len(argv)+2)
	out = append(out, argv[:at]...)
	out = append(out, "-o", "BatchMode=yes")
	return append(out, argv[at:]...)
}

// Command builds the ssh argv: ssh [-6] [-p N] [StreamSSHOptions] -T -s
// [user@]host sftp. The remote path is never part of it: the SFTP subsystem
// is what the server speaks, not a shell command.
func (c SFTPConfig) Command() ([]string, error) {
	prog := c.Program
	if prog == "" {
		prog = "ssh"
	}
	if strings.ContainsRune(prog, 0) {
		return nil, errors.New("multistream: ssh program contains a NUL byte")
	}
	if err := backend.ValidateDestination(c.Dest); err != nil {
		return nil, err
	}
	who := c.Dest.Host
	if c.Dest.User != "" {
		who = c.Dest.User + "@" + c.Dest.Host
	}
	argv := []string{prog}
	if c.IPv6 {
		argv = append(argv, "-6")
	}
	if c.Port < 0 || c.Port > 65535 {
		return nil, fmt.Errorf("multistream: ssh port %d is outside 1..65535", c.Port)
	}
	if c.Port != 0 {
		argv = append(argv, "-p", strconv.Itoa(c.Port))
	}
	argv = append(argv, c.StreamSSHOptions...)
	return append(argv, "-T", "-s", who, "sftp"), nil
}

// idempotentWriteCloser makes Close idempotent. pkg/sftp's client closes its
// write end twice on teardown: once from the recv goroutine's defer and once
// from client.Close().
type idempotentWriteCloser struct {
	w    io.WriteCloser
	once sync.Once
	err  error
}

func (c *idempotentWriteCloser) Write(p []byte) (int, error) { return c.w.Write(p) }

func (c *idempotentWriteCloser) Close() error {
	c.once.Do(func() { c.err = c.w.Close() })
	return c.err
}

// stderrTee forwards ssh's stderr and keeps a bounded copy of its beginning,
// so a failed handshake can be classified (for example an expired
// certificate) without buffering an unbounded stream.
type stderrTee struct {
	mu    sync.Mutex
	dst   io.Writer
	buf   bytes.Buffer
	limit int
}

func newStderrTee(dst io.Writer) *stderrTee {
	return &stderrTee{dst: dst, limit: 8 << 10}
}

func (t *stderrTee) Write(p []byte) (int, error) {
	t.mu.Lock()
	if t.buf.Len() < t.limit {
		room := t.limit - t.buf.Len()
		if room > len(p) {
			room = len(p)
		}
		t.buf.Write(p[:room])
	}
	t.mu.Unlock()
	if t.dst != nil {
		return t.dst.Write(p)
	}
	return len(p), nil
}

// text returns the captured stderr prefix.
func (t *stderrTee) text() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.buf.String()
}

// sftpSession is one live system-SSH SFTP session: a client plus the ssh
// process underneath it.
type sftpSession struct {
	client    *sftp.Client
	handle    *process.Handle
	cleanup   func() // releases non-SSH transport resources, at most once
	closeRx   func() // closes the client's read end, exactly once
	onSession func(int)
	diag      *stderrTee // bounded ssh stderr prefix; nil for Dial sessions
}

// close tears the session down: the client's read end closes first so its
// recv goroutine unblocks, then client.Close() joins its goroutines and
// closes the write end, the remote sftp server sees stdin EOF and exits,
// and Wait reaps ssh. A lingering ssh is bounded by the caller's context
// through the process-group teardown.
func (s *sftpSession) close() error {
	var clientErr, waitErr error
	if s.handle == nil {
		// One duplex data connection: closing the client first closes its
		// writer and unblocks the receive loop; closing the read end before
		// that would make Close report a spurious use-of-closed-connection.
		clientErr = s.client.Close()
		s.closeRx()
	} else {
		s.closeRx()
		clientErr = s.client.Close()
		waitErr = s.handle.Wait()
	}
	if s.cleanup != nil {
		s.cleanup()
	}
	if s.onSession != nil {
		s.onSession(-1)
	}
	if clientErr != nil {
		return clientErr
	}
	return waitErr
}

// startDialSession opens one non-SSH data connection and completes the SFTP
// handshake over it. Cancellation closes the connection so a blocked
// handshake unblocks; the session close releases the transport resources.
func (c SFTPConfig) startDialSession(ctx context.Context) (*sftpSession, error) {
	conn, cleanup, err := c.Dial(ctx)
	if err != nil {
		return nil, err
	}
	var (
		cleanupOnce sync.Once
		rxOnce      sync.Once
	)
	release := func() {
		cleanupOnce.Do(func() {
			if cleanup != nil {
				cleanup()
			}
		})
	}
	closeRx := func() {
		rxOnce.Do(func() {
			release()
			_ = conn.Close()
		})
	}
	if c.OnSession != nil {
		c.OnSession(1)
	}
	type hsResult struct {
		client *sftp.Client
		err    error
	}
	hsCh := make(chan hsResult, 1)
	go func() {
		client, herr := sftp.NewClientPipe(conn, conn)
		hsCh <- hsResult{client, herr}
	}()
	var (
		client *sftp.Client
		hsErr  error
	)
	select {
	case res := <-hsCh:
		client, hsErr = res.client, res.err
	case <-ctx.Done():
		closeRx()
		<-hsCh
		hsErr = ctx.Err()
	}
	if hsErr != nil {
		release()
		_ = conn.Close()
		if c.OnSession != nil {
			c.OnSession(-1)
		}
		return nil, fmt.Errorf("multistream: sftp data handshake: %w", hsErr)
	}
	return &sftpSession{client: client, cleanup: release, closeRx: closeRx, onSession: c.OnSession}, nil
}

// startSessionQuiet starts one ssh process (or a Dial connection) and
// completes the SFTP handshake. On any failure the process is torn down and
// no pipe leaks. The handshake runs in a goroutine so cancellation and
// early process death can interrupt it. When quiet is set, ssh's stderr is only kept in the bounded diagnostic buffer (and
// appended to a failure's error) instead of being forwarded to c.Stderr, so
// a session dialed in the background never writes to the terminal while
// progress output is being drawn.
func (c SFTPConfig) startSessionQuiet(ctx context.Context, argv []string, quiet bool) (*sftpSession, error) {
	if c.Dial != nil {
		return c.startDialSession(ctx)
	}
	return c.startSSHSession(ctx, argv, quiet)
}

func (c SFTPConfig) startSSHSession(ctx context.Context, argv []string, quiet bool) (*sftpSession, error) {
	clientTx_r, clientTx_w, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("multistream: sftp transport pipe: %w", err)
	}
	sshRx_r, sshRx_w, err := os.Pipe()
	if err != nil {
		clientTx_r.Close()
		clientTx_w.Close()
		return nil, fmt.Errorf("multistream: sftp transport pipe: %w", err)
	}
	var rxOnce sync.Once
	closeClientRx := func() { rxOnce.Do(func() { _ = sshRx_r.Close() }) }

	forward := c.Stderr
	if quiet {
		forward = nil
	}
	diag := newStderrTee(forward)
	h, err := process.StartInteractive(ctx, process.Spec{
		Name:   argv[0],
		Args:   argv[1:],
		Env:    c.Env,
		Stdin:  clientTx_r,
		Stdout: sshRx_w,
		Stderr: diag,
	})
	if err != nil {
		clientTx_r.Close()
		clientTx_w.Close()
		sshRx_r.Close()
		sshRx_w.Close()
		return nil, err
	}
	// The child owns its copies of these ends now; closing ours means the
	// child sees EOF exactly when the client side closes.
	clientTx_r.Close()
	sshRx_w.Close()
	if c.OnSession != nil {
		c.OnSession(1)
	}

	type hsResult struct {
		client *sftp.Client
		err    error
	}
	hsCh := make(chan hsResult, 1)
	go func() {
		client, err := sftp.NewClientPipe(sshRx_r, &idempotentWriteCloser{w: clientTx_w})
		hsCh <- hsResult{client, err}
	}()

	var client *sftp.Client
	var hsErr error
	select {
	case res := <-hsCh:
		client, hsErr = res.client, res.err
	case <-ctx.Done():
		clientTx_w.Close()
		closeClientRx()
		<-hsCh
	case <-h.Exited():
		// ssh died before the handshake (auth failure, bad host, ...).
		clientTx_w.Close()
		closeClientRx()
		res := <-hsCh
		if res.err != nil {
			hsErr = res.err
		}
	}

	if client == nil {
		closeClientRx()
		waitErr := h.Wait()
		if c.OnSession != nil {
			c.OnSession(-1)
		}
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("multistream: sftp session interrupted: %w", err)
		}
		err := classifyHandshakeFailure(hsErr, waitErr, diag.text())
		if quiet && !errors.Is(err, backend.ErrAuthentication) {
			// The stderr was not shown to the user; carry it in the error.
			if text := strings.TrimSpace(diag.text()); text != "" {
				err = fmt.Errorf("%w (ssh: %s)", err, text)
			}
		}
		return nil, err
	}
	return &sftpSession{client: client, handle: h, closeRx: closeClientRx, onSession: c.OnSession, diag: diag}, nil
}

// classifyHandshakeFailure builds the error of an ssh session that never
// produced an SFTP client.
func classifyHandshakeFailure(hsErr, waitErr error, stderr string) error {
	cause := hsErr
	if cause == nil {
		cause = waitErr
	}
	if backend.AuthFailure(stderr) {
		return fmt.Errorf("%w: %v (ssh: %s)", backend.ErrAuthentication, cause, strings.TrimSpace(stderr))
	}
	if hsErr != nil && waitErr != nil {
		return fmt.Errorf("multistream: sftp handshake failed: %w; ssh: %v", hsErr, waitErr)
	}
	if hsErr != nil {
		return fmt.Errorf("multistream: sftp handshake failed: %w", hsErr)
	}
	if waitErr != nil {
		return fmt.Errorf("multistream: sftp transport: %w", waitErr)
	}
	return errors.New("multistream: sftp handshake produced no client")
}

// MaxSFTPStreams caps one pool: the number of concurrent SFTP sessions over
// one destination. It keeps a configuration mistake from opening hundreds
// of ssh processes.
const MaxSFTPStreams = 64

// WithClients establishes streams SFTP sessions, one after another — never
// concurrently, so interactive password/PIN/host-key prompts never pile up
// — and invokes fn with all of them once every handshake has succeeded. If
// session N fails, the previous N-1 sessions are closed and reaped first.
// It is the all-or-nothing primitive for short operations; file transfers
// use SessionPool instead, which starts copying after the first session and
// ramps up the rest.
// Clients are callback-scoped: fn must not retain or use them after
// returning, and every ssh process is reaped before return.
//
// Error precedence: context cancellation, then the callback's error, then
// the session/teardown failure that is the real cause.
func (c SFTPConfig) WithClients(ctx context.Context, streams int, fn func([]*sftp.Client) error) error {
	if ctx == nil {
		return errors.New("multistream: nil context")
	}
	if fn == nil {
		return errors.New("multistream: nil callback")
	}
	if streams < 1 || streams > MaxSFTPStreams {
		return fmt.Errorf("multistream: streams must be between 1 and %d, got %d", MaxSFTPStreams, streams)
	}
	argv, err := c.Command()
	if err != nil {
		return err
	}
	if c.NoPrompt {
		// Same rule as a NoPrompt pool: fail instead of prompting, and keep
		// ssh's stderr off the terminal (a failure carries it).
		argv = batchModeArgv(argv)
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("multistream: sftp sessions cancelled before starting: %w", err)
	}

	var sessions []*sftpSession
	for i := 0; i < streams; i++ {
		var s *sftpSession
		err := c.gated(ctx, func() error {
			var err error
			s, err = c.startSessionQuiet(ctx, argv, c.NoPrompt)
			return err
		})
		if err != nil {
			var teardownErr error
			for _, prev := range sessions {
				if cerr := prev.close(); cerr != nil && teardownErr == nil {
					teardownErr = cerr
				}
			}
			if ctx.Err() != nil {
				return fmt.Errorf("multistream: sftp session %d interrupted: %w", i, ctx.Err())
			}
			if teardownErr != nil {
				return errors.Join(fmt.Errorf("multistream: sftp session %d: %w", i, err),
					fmt.Errorf("multistream: teardown of earlier sessions: %w", teardownErr))
			}
			return fmt.Errorf("multistream: sftp session %d: %w", i, err)
		}
		sessions = append(sessions, s)
	}

	clients := make([]*sftp.Client, len(sessions))
	for i, s := range sessions {
		clients[i] = s.client
	}

	// Pool watcher: on cancellation, close every client's read end so
	// in-flight SFTP calls unblock.
	sessDone := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			for _, s := range sessions {
				s.closeRx()
			}
		case <-sessDone:
		}
	}()

	cbErr := fn(clients)
	close(sessDone)

	var teardownErr error
	for _, s := range sessions {
		if err := s.close(); err != nil && teardownErr == nil {
			teardownErr = err
		}
	}
	switch {
	case ctx.Err() != nil:
		return fmt.Errorf("multistream: sftp sessions interrupted: %w", ctx.Err())
	case cbErr != nil:
		return cbErr
	default:
		return teardownErr
	}
}

// WithClient starts one ssh process running the remote SFTP subsystem and
// invokes fn with a live SFTP client over its stdin/stdout. The client is
// callback-scoped: fn must not retain or use it after returning. It is the
// single-session form of WithClients. A nil callback is rejected before
// any process starts, because the wrapper would otherwise defeat the check.
func (c SFTPConfig) WithClient(ctx context.Context, fn func(*sftp.Client) error) error {
	if fn == nil {
		return errors.New("multistream: nil callback")
	}
	return c.WithClients(ctx, 1, func(clients []*sftp.Client) error {
		return fn(clients[0])
	})
}
