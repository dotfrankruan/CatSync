package daemon

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/dotfrankruan/CatSync/internal/daemon/protocol"
	"github.com/dotfrankruan/CatSync/internal/daemon/strictjson"
	"github.com/dotfrankruan/CatSync/internal/discovery"
	"github.com/dotfrankruan/CatSync/internal/process"
)

// ControlSession is the duplex bootstrap channel plus its process lifecycle.
type ControlSession interface {
	io.ReadWriteCloser
	// Wait waits for the transport process to exit; ctx bounds the wait.
	Wait(ctx context.Context) error
}

// ControlTransport starts the bootstrap channel. The SSH implementation is
// the production path; tests provide an in-memory duplex transport.
type ControlTransport interface {
	Start(ctx context.Context) (ControlSession, error)
}

// SSHTransport starts catsyncd over one ssh process. It is the only way the
// client reaches the remote, and it is never used for data.
type SSHTransport struct {
	Program        string // ssh executable; empty means "ssh"
	User           string
	Host           string
	Port           int
	IPv6           bool
	RemoteCatsyncd string // remote executable; default "catsyncd"
	Listen         string // remote --listen value; default ":43411"
	Env            []string
	Stderr         io.Writer
	// ForwardLocalPort enables ssh TCP forwarding for the bootstrap: the
	// same ssh process also exposes 127.0.0.1:<ForwardLocalPort> and
	// forwards it to the daemon's loopback listener.
	ForwardLocalPort int
	// DaemonTransport is "tcp" (default) or "quic"; quic makes the remote
	// catsyncd bind UDP instead of TCP.
	DaemonTransport string
	// RemoteQUICQLog is an absolute remote path where catsyncd writes its
	// QUIC qlog trace. Empty disables remote qlog diagnostics.
	RemoteQUICQLog string
	// Detach asks the remote launch wrapper to detach catsyncd from the SSH
	// session after a successful authenticated handoff. Only direct
	// bootstrap uses this; SSH forwarding must stay bound to its tunnel.
	Detach bool
}

// command builds the ssh argv for this transport.
func (t SSHTransport) command() ([]string, error) {
	if t.Host == "" {
		return nil, protocol.NewError(protocol.CodeInvalidArgument, "bootstrap host is empty")
	}
	remote := t.RemoteCatsyncd
	if remote == "" {
		remote = "catsyncd"
	}
	listen := t.Listen
	if listen == "" {
		listen = ":43411"
	}
	args := []string{"-T"}
	if t.IPv6 {
		args = append(args, "-6")
	}
	if t.Port != 0 {
		args = append(args, "-p", strconv.Itoa(t.Port))
	}
	if t.ForwardLocalPort != 0 {
		if t.ForwardLocalPort < 1 || t.ForwardLocalPort > 65535 {
			return nil, protocol.NewError(protocol.CodeInvalidArgument, "forward local port %d is outside 1..65535", t.ForwardLocalPort)
		}
		host, portStr, err := net.SplitHostPort(listen)
		if err != nil || portStr == "0" || host != "127.0.0.1" {
			return nil, protocol.NewError(protocol.CodeInvalidArgument, "ssh-forward requires a loopback fixed daemon listen address, got %q", listen)
		}
		if _, err := strconv.Atoi(portStr); err != nil {
			return nil, protocol.NewError(protocol.CodeInvalidArgument, "ssh-forward daemon listen port is not numeric: %q", listen)
		}
		args = append(args, "-o", "ExitOnForwardFailure=yes",
			"-L", fmt.Sprintf("127.0.0.1:%d:127.0.0.1:%s", t.ForwardLocalPort, portStr))
	}
	remoteCmd := discovery.ShellQuote(remote) + " serve --once --listen " + discovery.ShellQuote(listen)
	if t.DaemonTransport == "quic" {
		remoteCmd += " --transport quic"
	}
	if t.RemoteQUICQLog != "" {
		if t.DaemonTransport != "quic" {
			return nil, protocol.NewError(protocol.CodeInvalidArgument, "remote QUIC qlog requires the quic daemon transport")
		}
		remoteCmd += " --quic-qlog " + discovery.ShellQuote(t.RemoteQUICQLog)
	}
	if t.Detach {
		// setsid -w creates a new session for catsyncd while the wrapper keeps
		// the SSH channel open for the bootstrap. The env marker enables the
		// detached handoff only when catsyncd really is launched in that
		// wrapper; without setsid we deliberately stay on the SSH-bound
		// lifecycle instead of pretending a handoff would be safe.
		quoted := remoteCmd
		remoteCmd = "if command -v setsid >/dev/null 2>&1; then " +
			"CATSYNC_DETACH_ON_HANDOFF=1 setsid -w " + quoted +
			"; else " + quoted + "; fi"
	}
	who := t.Host
	if t.User != "" {
		who = t.User + "@" + t.Host
	}
	args = append(args, who, remoteCmd)
	return args, nil
}

// Start implements ControlTransport.
func (t SSHTransport) Start(ctx context.Context) (ControlSession, error) {
	args, err := t.command()
	if err != nil {
		return nil, err
	}
	prog := t.Program
	if prog == "" {
		prog = "ssh"
	}

	clientTxR, clientTxW, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("daemon: bootstrap pipe: %w", err)
	}
	sshRxR, sshRxW, err := os.Pipe()
	if err != nil {
		clientTxR.Close()
		clientTxW.Close()
		return nil, fmt.Errorf("daemon: bootstrap pipe: %w", err)
	}
	tail := &tailWriter{w: t.Stderr, max: 8192}
	sessCtx, cancel := context.WithCancel(ctx)
	h, err := process.StartInteractive(sessCtx, process.Spec{
		Name: prog, Args: args, Env: t.Env,
		Stdin: clientTxR, Stdout: sshRxW, Stderr: tail,
	})
	if err != nil {
		cancel()
		clientTxR.Close()
		clientTxW.Close()
		sshRxR.Close()
		sshRxW.Close()
		return nil, err
	}
	clientTxR.Close()
	sshRxW.Close()
	return &sshControlSession{w: clientTxW, r: sshRxR, h: h, tail: tail, cancel: cancel}, nil
}

// sshControlSession is the ssh process plus its stdio pipes.
type sshControlSession struct {
	w      *os.File
	r      *os.File
	h      *process.Handle
	tail   *tailWriter
	cancel context.CancelFunc
	once   sync.Once
}

func (s *sshControlSession) Read(p []byte) (int, error)  { return s.r.Read(p) }
func (s *sshControlSession) Write(p []byte) (int, error) { return s.w.Write(p) }

// Close closes the channel ends; the remote command sees stdin EOF.
func (s *sshControlSession) Close() error {
	s.once.Do(func() {
		_ = s.w.Close()
		_ = s.r.Close()
	})
	return nil
}

// Wait waits for the ssh process within ctx; on timeout it cancels the
// process group and still reaps, so a stuck remote command cannot leak the
// child or block cleanup forever.
func (s *sshControlSession) Wait(ctx context.Context) error {
	select {
	case <-s.h.Exited():
	case <-ctx.Done():
		s.cancel()
	}
	return s.h.Wait()
}

// Kill terminates the local bootstrap ssh process. After a successful
// handoff the remote worker is in its own session, so killing the client-side
// ssh cannot tear down the established data plane. Closing only the pipes is
// not enough: the remote setsid wrapper waits for its child and would keep the
// channel (and this process) alive for the whole transfer.
func (s *sshControlSession) Kill() error {
	s.cancel()
	return nil
}

// StderrTail returns captured ssh diagnostics for error classification.
func (s *sshControlSession) StderrTail() string { return s.tail.String() }

// tailWriter keeps the last max bytes and optionally forwards to a writer.
type tailWriter struct {
	mu  sync.Mutex
	w   io.Writer
	max int
	buf []byte
}

func (t *tailWriter) Write(p []byte) (int, error) {
	t.mu.Lock()
	t.buf = append(t.buf, p...)
	if len(t.buf) > t.max {
		t.buf = t.buf[len(t.buf)-t.max:]
	}
	t.mu.Unlock()
	if t.w != nil {
		_, _ = t.w.Write(p)
	}
	return len(p), nil
}

func (t *tailWriter) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return string(t.buf)
}

// BootstrapConfig configures one client bootstrap.
type BootstrapConfig struct {
	Transport ControlTransport
	Version   string
	Stderr    io.Writer
	// Host is the dial host for the data connection (the SSH target host).
	Host string
	// DataTransport is "tcp" (default) or "quic". QUIC uses one connection
	// and multiplexed streams; TCP keeps the per-connection TLS model.
	DataTransport string
	// QUIC receive windows override the tested defaults when non-zero.
	QUICInitialStreamWindow uint64
	QUICMaxStreamWindow     uint64
	QUICMaxConnWindow       uint64
	// DaemonAddr optionally overrides the data address as host:port.
	DaemonAddr string
	// QUICQLogPath, when set, writes a qlog trace for this QUIC connection
	// to the given local file (created with mode 0600) and enables
	// low-overhead application progress diagnostics.
	QUICQLogPath string
	// RequestHandoff asks the server to detach the lifecycle from SSH after
	// the pinned data control connection is authenticated. It is used only
	// for direct TCP/QUIC bootstrap.
	RequestHandoff bool

	HandshakeTimeout  time.Duration
	ControlTimeout    time.Duration
	HeartbeatInterval time.Duration
	CloseTimeout      time.Duration
}

// Client is one bootstrapped daemon session.
type Client struct {
	hello  serverHelloMsg
	ready  readyMsg
	sess   ControlSession
	reader *controlReader
	writer *controlWriter

	dialAddr  string
	transport string
	httpTLS   *tls.Config
	sftpTLS   *tls.Config
	execTLS   *tls.Config
	quicTLS   *tls.Config
	quicConn  *quic.Conn
	quicAct   *quicActivity
	http      *http.Client

	ctx         context.Context
	cancel      context.CancelFunc
	wg          sync.WaitGroup
	closeOne    sync.Once
	goodbyeOnce sync.Once
	closeErr    error

	mu      sync.Mutex
	byeAck  *byeAckMsg
	control error

	stderr io.Writer

	detached    atomic.Bool
	closing     atomic.Bool // set when Close begins; labels late dial failures
	sshDetachCh chan struct{}
	heartbeat   time.Duration
	timing      *timingRecorder
}

// Bootstrap performs the full handshake and returns a ready client.
func Bootstrap(ctx context.Context, cfg BootstrapConfig) (*Client, error) {
	if cfg.Transport == nil {
		return nil, protocol.NewError(protocol.CodeInvalidArgument, "no bootstrap transport")
	}
	if cfg.HandshakeTimeout <= 0 {
		cfg.HandshakeTimeout = defaultHandshakeTimeout
	}
	if cfg.ControlTimeout <= 0 {
		cfg.ControlTimeout = defaultControlTimeout
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = defaultHeartbeat
	}
	if cfg.CloseTimeout <= 0 {
		cfg.CloseTimeout = defaultCloseTimeout
	}
	timing := newTimingRecorder()
	timing.event("bootstrap_start")
	sess, err := cfg.Transport.Start(ctx)
	if err != nil {
		return nil, wrapBootstrapError(err, nil)
	}
	c := &Client{sess: sess, reader: newControlReader(sess), writer: newControlWriter(sess), stderr: cfg.Stderr,
		sshDetachCh: make(chan struct{}), heartbeat: cfg.HeartbeatInterval, timing: timing}
	fail := func(err error) (*Client, error) {
		c.cleanup()
		return nil, wrapBootstrapError(err, sess)
	}

	raw, err := waitMsg(ctx, c.reader, cfg.HandshakeTimeout)
	if err != nil {
		return fail(err)
	}
	hello, ok := raw.(*serverHelloMsg)
	if !ok {
		return fail(protocol.NewError(protocol.CodeBootstrapProtocolError, "expected server_hello, got %T", raw))
	}
	if hello.Protocol != protocol.Version {
		return fail(protocol.NewError(protocol.CodeProtocolVersionMismatch, "server protocol %d, client protocol %d", hello.Protocol, protocol.Version))
	}
	serverCert, serverDER, err := parseSingleCertPEM([]byte(hello.ServerCertPEM))
	if err != nil {
		return fail(err)
	}
	if err := verifyPeerCert(serverCert, roleServer, time.Now()); err != nil {
		return fail(err)
	}
	if !validNonce(hello.ServerNonce) {
		return fail(protocol.NewError(protocol.CodeBootstrapProtocolError, "server nonce is not 32 random bytes"))
	}
	clientPair, err := newCertPair(roleClient, DefaultCertTTL)
	if err != nil {
		return fail(err)
	}
	clientNonce, err := newNonce()
	if err != nil {
		return fail(err)
	}
	if err := c.writer.send(&clientHelloMsg{
		Type: msgClientHello, Protocol: protocol.Version,
		ClientCertPEM: string(clientPair.pem), ServerNonce: hello.ServerNonce, ClientNonce: clientNonce,
	}); err != nil {
		return fail(err)
	}
	raw, err = waitMsg(ctx, c.reader, cfg.HandshakeTimeout)
	if err != nil {
		return fail(err)
	}
	ready, ok := raw.(*readyMsg)
	if !ok {
		return fail(protocol.NewError(protocol.CodeBootstrapProtocolError, "expected ready, got %T", raw))
	}
	if ready.Protocol != protocol.Version || ready.Port <= 0 || ready.Port > 65535 {
		return fail(protocol.NewError(protocol.CodeBootstrapProtocolError, "invalid ready message"))
	}
	if ready.ServerNonce != hello.ServerNonce || ready.ClientNonce != clientNonce {
		return fail(protocol.NewError(protocol.CodeBootstrapProtocolError, "ready did not bind both nonces"))
	}
	transport := cfg.DataTransport
	if transport == "" {
		transport = "tcp"
	}
	wantSession := sessionID(serverDER, clientPair.der, hello.ServerNonce, clientNonce, transport)
	if ready.SessionID != wantSession {
		return fail(protocol.NewError(protocol.CodeBootstrapProtocolError, "ready session id does not match the exchanged material"))
	}

	dialAddr := cfg.DaemonAddr
	if dialAddr == "" {
		if cfg.Host == "" {
			return fail(protocol.NewError(protocol.CodeInvalidArgument, "no daemon host to dial"))
		}
		dialAddr = net.JoinHostPort(strings.Trim(cfg.Host, "[]"), strconv.Itoa(ready.Port))
	}
	httpTLS := clientTLSConfig(clientPair, serverCert, []string{protocol.ALPNHTTP})
	sftpTLS := clientTLSConfig(clientPair, serverCert, []string{protocol.ALPNSFTP})
	execTLS := clientTLSConfig(clientPair, serverCert, []string{protocol.ALPNExec})
	// One session cache for this run's TCP data plane. All three configs
	// use the same ServerName (the cache key), so a ticket earned on any
	// pinned connection resumes the next HTTP, SFTP, or exec dial. ALPN is
	// negotiated fresh on every handshake. See resumableServerTLSConfig for
	// the security analysis.
	sessionCache := newClientSessionCache()
	httpTLS.ClientSessionCache = sessionCache
	sftpTLS.ClientSessionCache = sessionCache
	execTLS.ClientSessionCache = sessionCache
	if err := c.writer.send(&readyAckMsg{
		Type: msgReadyAck, Protocol: protocol.Version, SessionID: ready.SessionID,
		ServerNonce: hello.ServerNonce, ClientNonce: clientNonce,
	}); err != nil {
		return fail(err)
	}
	raw, err = waitMsg(ctx, c.reader, cfg.HandshakeTimeout)
	if err != nil {
		return fail(err)
	}
	active, ok := raw.(*activeAckMsg)
	if !ok {
		return fail(protocol.NewError(protocol.CodeBootstrapProtocolError, "expected active_ack, got %T", raw))
	}
	if active.Protocol != protocol.Version || active.SessionID != ready.SessionID {
		return fail(protocol.NewError(protocol.CodeBootstrapProtocolError, "active_ack does not match this session"))
	}

	c.hello, c.ready = *hello, *ready
	c.dialAddr, c.httpTLS, c.sftpTLS, c.execTLS = dialAddr, httpTLS, sftpTLS, execTLS
	c.transport = cfg.DataTransport
	if c.transport == "" {
		c.transport = "tcp"
	}
	if c.transport != "tcp" && c.transport != "quic" {
		return fail(protocol.NewError(protocol.CodeInvalidArgument, "unknown data transport %q", c.transport))
	}
	if c.transport == "quic" {
		qTLS := clientTLSConfig(clientPair, serverCert, []string{protocol.ALPNQUIC})
		c.quicTLS = qTLS
		c.quicAct = newQUICActivity(cfg.QUICQLogPath != "")
		qcfg := quicClientConfig(cfg)
		if cfg.QUICQLogPath != "" {
			tracer, terr := openQlogTracer(cfg.QUICQLogPath)
			if terr != nil {
				return fail(terr)
			}
			qcfg.Tracer = tracer
		}
		dialCtx, cancel := context.WithTimeout(ctx, cfg.HandshakeTimeout)
		dialStart := time.Now()
		qc, derr := quic.DialAddr(dialCtx, dialAddr, qTLS, qcfg)
		timing.dataDial("quic", dialChannelQUIC, time.Since(dialStart), false, derr)
		cancel()
		if derr != nil {
			return fail(derr)
		}
		c.quicConn = qc
		c.ctx, c.cancel = context.WithCancel(ctx)
		// Prove the authenticated control stream works before planning.
		if _, err := c.Stat(ctx, "/"); err != nil {
			return fail(fmt.Errorf("daemon: QUIC control precheck: %w", err))
		}
		timing.event("data_control_ready")
		c.startBackground(cfg)
		if err := c.maybeHandoff(ctx, cfg); err != nil {
			return fail(err)
		}
		return c, nil
	}
	c.http = newRPCHTTPClient(func(dctx context.Context) (net.Conn, error) {
		return c.dialData(dctx, httpTLS, protocol.ALPNHTTP)
	})
	// After ACTIVE (never earlier) prove one pinned data connection works
	// before any RPC or write is attempted. With ssh forwarding the local
	// forward may need a moment after active_ack, so retry within the
	// handshake budget instead of failing on the first dial.
	deadline := time.Now().Add(cfg.HandshakeTimeout)
	var conn net.Conn
	var derr error
	for {
		attemptCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		conn, derr = c.dialData(attemptCtx, httpTLS, protocol.ALPNHTTP)
		cancel()
		if derr == nil || time.Now().After(deadline) {
			break
		}
		select {
		case <-ctx.Done():
			derr = ctx.Err()
		case <-time.After(50 * time.Millisecond):
			continue
		}
		break
	}
	if derr != nil {
		return fail(derr)
	}
	_ = conn.Close()
	timing.event("data_control_ready")
	c.ctx, c.cancel = context.WithCancel(ctx)
	c.startBackground(cfg)
	if err := c.maybeHandoff(ctx, cfg); err != nil {
		return fail(err)
	}
	return c, nil
}

// maybeHandoff performs the authenticated lifecycle handoff when the caller
// asked for it. Support is negotiated by the authenticated handoff request
// itself: an older server returns an unknown-path error and a server launched
// without detach support returns FEATURE_UNAVAILABLE. Both are explicit;
// the client continues with the legacy SSH-bound lifecycle and reports why
// detaching did not happen.
func (c *Client) maybeHandoff(ctx context.Context, cfg BootstrapConfig) error {
	if !cfg.RequestHandoff {
		return nil
	}
	c.timing.event("handoff_start")
	var out protocol.LifecycleResponse
	for attempt := 0; attempt < 3; attempt++ {
		reqCtx, cancel := context.WithTimeout(ctx, cfg.ControlTimeout)
		err := c.post(reqCtx, "/v1/handoff", protocol.HandoffRequest{SessionID: c.SessionID()}, &out)
		cancel()
		if err == nil {
			break
		}
		if isHandoffUnsupported(err) {
			if c.stderr != nil {
				fmt.Fprintln(c.stderr, "catsync: warning: remote catsyncd does not support detached SSH handoff; keeping the SSH bootstrap alive for this session")
			}
			return nil
		}
		if attempt == 2 {
			return fmt.Errorf("daemon: lifecycle handoff: %w", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	if out.State != "detached" {
		return protocol.NewError(protocol.CodeInternal, "handoff returned state %q", out.State)
	}
	c.detached.Store(true)
	close(c.sshDetachCh)
	c.timing.event("handoff_ack")
	c.startDirectHeartbeat()
	// Test-only window: keep SSH alive briefly after a successful handoff so
	// fault-injection tests can kill it while the direct data plane runs.
	if v := os.Getenv("CATSYNC_TEST_HANDOFF_HOLD_SSH_MS"); v != "" {
		if ms, err := strconv.Atoi(v); err == nil && ms > 0 {
			time.Sleep(time.Duration(ms) * time.Millisecond)
		}
	}
	return c.closeBootstrapSSH()
}

// isHandoffUnsupported distinguishes an older/limited server from a genuine
// handoff failure. Older catsyncd versions do not know the authenticated
// handoff path; a server that knows it but was not launched detached returns
// FEATURE_UNAVAILABLE. In both cases the SSH bootstrap stays authoritative
// and the client continues in the pre-handoff lifecycle, with an explicit
// warning rather than a timeout or a silent downgrade.
func isHandoffUnsupported(err error) bool {
	var pe *protocol.Error
	if !errors.As(err, &pe) {
		return false
	}
	if pe.Code == protocol.CodeFeatureUnavailable {
		return true
	}
	if pe.Code == protocol.CodeInvalidArgument && strings.Contains(pe.Message, "unknown control path") {
		return true
	}
	// Older HTTP servers have no /v1/handoff route at all; the mux answers
	// 404 and post() wraps it as INTERNAL. QUIC returns the coded unknown-path
	// error above.
	return pe.Code == protocol.CodeInternal && strings.Contains(pe.Message, "HTTP 404")
}

// closeBootstrapSSH closes the SSH bootstrap process after the server has
// confirmed the authenticated handoff. The data connections stay untouched.
func (c *Client) closeBootstrapSSH() error {
	if c.sess == nil {
		return nil
	}
	_ = c.sess.Close()
	if k, ok := c.sess.(interface{ Kill() error }); ok {
		_ = k.Kill()
	}
	waitCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	// The SSH process is expected to exit when its bootstrap pipes close.
	// The process handle may report a cancellation-flavoured error for that
	// intentional close; what matters is that it is reaped, not the wording.
	_ = c.sess.Wait(waitCtx)
	c.timing.event("ssh_closed")
	return nil
}

// startDirectHeartbeat keeps the detached data control channel live. A
// failure means the direct session can no longer be trusted, so the run is
// cancelled and left resumable.
func (c *Client) startDirectHeartbeat() {
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		interval := c.heartbeat
		if interval <= 0 {
			interval = 10 * time.Second
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-c.ctx.Done():
				return
			case <-ticker.C:
				reqCtx, cancel := context.WithTimeout(c.ctx, interval)
				var out protocol.LifecycleResponse
				err := c.post(reqCtx, "/v1/heartbeat", protocol.HeartbeatRequest{SessionID: c.SessionID()}, &out)
				cancel()
				if err != nil {
					c.cancel()
					return
				}
			}
		}
	}()
}

// startBackground runs the heartbeat and the control reader.
func (c *Client) startBackground(cfg BootstrapConfig) {
	c.wg.Add(2)
	go func() {
		defer c.wg.Done()
		ticker := time.NewTicker(cfg.HeartbeatInterval)
		defer ticker.Stop()
		var seq int64
		for {
			select {
			case <-c.ctx.Done():
				return
			case <-c.sshDetachCh:
				return
			case <-ticker.C:
				if c.detached.Load() {
					return
				}
				seq++
				if err := c.writer.send(&pingMsg{Type: msgPing, Seq: seq}); err != nil {
					if !c.detached.Load() {
						c.cancel()
					}
					return
				}
			}
		}
	}()
	go func() {
		defer c.wg.Done()
		for {
			select {
			case <-c.ctx.Done():
				return
			case msg := <-c.reader.msgs:
				switch m := msg.(type) {
				case *pongMsg:
				case *byeAckMsg:
					c.mu.Lock()
					ack := *m
					c.byeAck = &ack
					c.mu.Unlock()
				case *errorMsg:
					c.mu.Lock()
					c.control = protocol.NewError(m.Code, "%s", m.Message)
					c.mu.Unlock()
				}
			case err := <-c.reader.errs:
				if c.detached.Load() {
					return
				}
				c.mu.Lock()
				if c.control == nil && !errors.Is(err, io.EOF) {
					c.control = err
				}
				c.mu.Unlock()
				return
			}
		}
	}()
}

const (
	// rpcIdleConnTimeout is how long the client keeps an idle pinned RPC
	// connection: half the server's http.Server IdleTimeout. The server
	// can still close an idle connection first: its idle monitor closes
	// any connection silent for --idle-timeout (15 min by default, but any
	// value, and catsyncd does not advertise it), it evicts idle RPC
	// connections when MaxConns is full, and DRAINING closes everything.
	// Each of these is the keep-alive race described on newRPCHTTPClient.
	rpcIdleConnTimeout = httpServerIdleTimeout / 2
	// rpcMaxIdleConns bounds idle pinned RPC connections per run to one.
	// Most RPCs are sequential (manifest, mkdir, hash, handoff, heartbeat,
	// bye). The per-file SFTP helpers (mtime, samefile, stat) can run up
	// to --jobs at once; connections beyond the first close after their
	// response, as every RPC connection did before keep-alive. One idle
	// connection keeps the server-side footprint of keep-alive to one
	// MaxConns slot, which the server can also evict.
	rpcMaxIdleConns = 1
)

// RPCConnBudget is the number of global connection slots (the server's
// MaxConns) a direct-TCP client can need for control RPCs on top of its
// SFTP and exec connections, for a transfer with the given --jobs: one
// in-flight per-file RPC (stat, samefile, mtime) per job while other jobs
// hold their streams, plus one for the sequential control RPCs and the
// detached heartbeat, which is also the keep-alive connection
// (rpcMaxIdleConns). Each RPC connection beyond these is idle and the
// server evicts it at the cap. The executor adds this to its pre-flight
// MaxConns check.
func RPCConnBudget(jobs int) int {
	if jobs < 1 {
		jobs = 1
	}
	return jobs + rpcMaxIdleConns
}

// newRPCHTTPClient builds the HTTP/1.1 RPC client for the TCP data plane.
//
// Keep-alive is enabled: control RPCs reuse an already pinned and
// authenticated connection instead of paying TCP + TLS per call. It is safe
// with the server lifecycle because:
//   - rpcActive counts handlers, not connections, so an idle keep-alive
//     connection never delays DRAINING or bye_ack; DRAINING closes the HTTP
//     server and every tracked connection, idle ones included.
//   - Liveness ("control channel silent") is driven by SSH pings or, after
//     handoff, by the heartbeat RPC handler, never by connection activity,
//     so a reused connection cannot keep a dead session alive.
//   - At most one idle connection is kept (rpcMaxIdleConns). It holds one
//     MaxConns slot on the server, but the server evicts idle RPC
//     connections before it refuses a new data connection at the cap
//     (server.admit), so keep-alive never blocks an SFTP or exec dial.
//
// The new failure mode is the keep-alive race: the server closes an idle
// connection (see rpcIdleConnTimeout) while the client sends a request on
// it. net/http then retries on a fresh connection only when the request is
// replayable, which can happen after the whole request was written, so the
// handler may already have run once. markReplayable therefore marks only
// the routes rpcReplayPolicy allows; any other route fails with
// CONTROL_CHANNEL_LOST when the race hits.
func newRPCHTTPClient(dial func(context.Context) (net.Conn, error)) *http.Client {
	return &http.Client{Transport: &http.Transport{
		DialContext: func(dctx context.Context, network, addr string) (net.Conn, error) {
			return dial(dctx)
		},
		MaxIdleConns:        rpcMaxIdleConns,
		MaxIdleConnsPerHost: rpcMaxIdleConns,
		IdleConnTimeout:     rpcIdleConnTimeout,
	}}
}

// dialData opens one pinned TCP data connection through dialTLS and records
// a data_dial timing event with its duration and whether TLS resumed.
func (c *Client) dialData(ctx context.Context, cfg *tls.Config, alpn string) (net.Conn, error) {
	start := time.Now()
	conn, err := dialTLS(ctx, c.dialAddr, cfg, alpn)
	resumed := false
	if tc, ok := conn.(*tls.Conn); ok && err == nil {
		resumed = tc.ConnectionState().DidResume
	}
	c.timing.dataDial("tcp", alpnChannel(alpn), time.Since(start), resumed, c.timingDialErr(err))
	return conn, err
}

// timingDialErr relabels a failed dial that raced Close: once Close has
// begun, the server may already be draining and the client cancels its own
// background dials, so such a failure is expected and is recorded with
// reason client_closing. A pin mismatch keeps its reason.
func (c *Client) timingDialErr(err error) error {
	if err == nil || !c.closing.Load() {
		return err
	}
	var de *dataDialError
	if errors.As(err, &de) && de.reason == dialReasonPinMismatch {
		return err
	}
	pe := asProtocolError(err)
	return &dataDialError{pe: pe, reason: dialReasonClientClosing}
}

// alpnChannel maps an ALPN to its timing channel label.
func alpnChannel(alpn string) string {
	switch alpn {
	case protocol.ALPNHTTP:
		return dialChannelHTTP
	case protocol.ALPNSFTP:
		return dialChannelSFTP
	case protocol.ALPNExec:
		return dialChannelExec
	}
	return alpn
}

// dialTLS opens one pinned mTLS connection and checks ALPN.
func dialTLS(ctx context.Context, addr string, cfg *tls.Config, want string) (net.Conn, error) {
	d := &net.Dialer{}
	raw, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, classifyConnectError(ctx, addr, err)
	}
	conn := tls.Client(raw, cfg)
	if err := conn.HandshakeContext(ctx); err != nil {
		raw.Close()
		return nil, classifyHandshakeError(ctx, err)
	}
	if got := conn.ConnectionState().NegotiatedProtocol; got != want {
		conn.Close()
		return nil, &dataDialError{
			pe:     protocol.NewError(protocol.CodeTLSPeerMismatch, "data connection negotiated ALPN %q, want %q", got, want),
			reason: dialReasonALPNMismatch,
		}
	}
	return conn, nil
}

// Features reports the server's advertised capabilities.
func (c *Client) Features() protocol.Features { return c.ready.Features }

// Limits reports the server's advertised budgets.
func (c *Client) Limits() protocol.Limits { return c.ready.Limits }

// Port reports the bound data port.
func (c *Client) Port() int { return c.ready.Port }

// SessionID reports the run's correlation identifier.
func (c *Client) SessionID() string { return c.ready.SessionID }

// close ensures one bounded cleanup, idempotent across failure paths.
func (c *Client) cleanup() {
	c.closeOne.Do(func() {
		if c.cancel != nil {
			c.cancel()
		}
		if c.sess != nil {
			_ = c.sess.Close()
		}
		if c.http != nil {
			if t, ok := c.http.Transport.(*http.Transport); ok {
				t.CloseIdleConnections()
			}
			c.http.CloseIdleConnections()
		}
		if c.quicConn != nil {
			c.mu.Lock()
			ctrlErr := c.control
			c.mu.Unlock()
			logQUICDiagnostic(c.stderr, "catsync", c.quicAct, ctrlErr)
			_ = c.quicConn.CloseWithError(0, "client closing")
		}
		if c.sess != nil {
			waitCtx, cancel := context.WithTimeout(context.Background(), defaultCloseTimeout)
			defer cancel()
			c.closeErr = c.sess.Wait(waitCtx)
		}
	})
}

// Close shuts the session down. It may be called repeatedly; all calls
// return the same result. On the normal path it first sends bye and waits
// (bounded) for the server's drained acknowledgement.
func (c *Client) Close() error {
	c.closing.Store(true)
	c.timing.event("client_close")
	c.goodbyeOnce.Do(c.sendGoodbye)
	c.cleanup()
	done := make(chan struct{})
	go func() { c.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(defaultCloseTimeout):
	}
	return c.closeErr
}

// sendGoodbye asks the server to drain and waits briefly for the ack. A
// control-channel EOF is also accepted: the server may have already exited.
func (c *Client) sendGoodbye() {
	if c.ctx == nil || c.ctx.Err() != nil {
		return
	}
	if c.detached.Load() {
		byeCtx, cancel := context.WithTimeout(context.Background(), defaultCloseTimeout)
		defer cancel()
		var out protocol.LifecycleResponse
		_ = c.post(byeCtx, "/v1/bye", protocol.ByeRequest{SessionID: c.SessionID()}, &out)
		return
	}
	if err := c.writer.send(&byeMsg{Type: msgBye}); err != nil {
		return
	}
	deadline := time.Now().Add(defaultCloseTimeout)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		ack := c.byeAck
		ctrlErr := c.control
		c.mu.Unlock()
		if ack != nil {
			return
		}
		if ctrlErr != nil {
			return
		}
		select {
		case <-c.ctx.Done():
			return
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// wrapBootstrapError classifies a missing remote executable.
func wrapBootstrapError(err error, sess ControlSession) error {
	var pe *protocol.Error
	if errors.As(err, &pe) && pe.Code != protocol.CodeControlChannelLost && pe.Code != protocol.CodeBootstrapProtocolError {
		return err
	}
	if tailer, ok := sess.(interface{ StderrTail() string }); ok {
		tail := tailer.StderrTail()
		switch {
		case strings.Contains(tail, "command not found"),
			strings.Contains(tail, "No such file or directory"),
			strings.Contains(tail, "not found"):
			return protocol.NewError(protocol.CodeDaemonNotInstalled,
				"catsyncd is not installed or not executable on the remote host; install it yourself or pass --remote-catsyncd PATH (CatSync never installs it): %v", err)
		case strings.Contains(tail, "Permission denied"),
			strings.Contains(tail, "Too many authentication failures"),
			strings.Contains(tail, "certificate"):
			return protocol.NewError(protocol.CodeSSHAuthFailed, "ssh authentication failed: %v", err)
		}
	}
	return err
}

// post performs one JSON RPC call.
func (c *Client) post(ctx context.Context, path string, req, out any) error {
	if c.transport == "quic" {
		return c.quicPost(ctx, path, req, out)
	}
	body, err := json.Marshal(req)
	if err != nil {
		return protocol.NewError(protocol.CodeInternal, "encode request: %v", err)
	}
	url := "http://" + c.dialAddr + path
	hreq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(string(body)))
	if err != nil {
		return protocol.NewError(protocol.CodeInternal, "build request: %v", err)
	}
	hreq.Header.Set("Content-Type", "application/json")
	markReplayable(hreq, path)
	resp, err := c.http.Do(hreq)
	if err != nil {
		return protocol.NewError(protocol.CodeControlChannelLost, "rpc %s: %v", path, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, protocol.MaxRPCBodyBytes))
	if err != nil {
		return protocol.NewError(protocol.CodeControlChannelLost, "read %s response: %v", path, err)
	}
	if resp.StatusCode != http.StatusOK {
		var er protocol.ErrorResponse
		if err := json.Unmarshal(data, &er); err == nil && er.Error != nil && er.Error.Code != "" {
			return er.Error
		}
		return protocol.NewError(protocol.CodeInternal, "rpc %s: HTTP %d", path, resp.StatusCode)
	}
	if out == nil {
		return nil
	}
	dec := json.NewDecoder(strings.NewReader(string(data)))
	if err := dec.Decode(out); err != nil {
		return protocol.NewError(protocol.CodeInternal, "decode %s response: %v", path, err)
	}
	return nil
}

// streamNDJSON posts a request and consumes typed NDJSON records. It returns
// only after a valid end record; a missing end is an integrity failure.
func (c *Client) streamNDJSON(ctx context.Context, path string, req any, onRecord func(kind string, line []byte) error) (int, error) {
	if c.transport == "quic" {
		st, err := c.quicStreamRequest(ctx, path, req)
		if err != nil {
			return 0, err
		}
		defer st.Close()
		return consumeNDJSON(c, newQuicStreamBody(st), path, onRecord)
	}
	body, err := json.Marshal(req)
	if err != nil {
		return 0, protocol.NewError(protocol.CodeInternal, "encode request: %v", err)
	}
	url := "http://" + c.dialAddr + path
	hreq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(string(body)))
	if err != nil {
		return 0, protocol.NewError(protocol.CodeInternal, "build request: %v", err)
	}
	hreq.Header.Set("Content-Type", "application/json")
	markReplayable(hreq, path)
	resp, err := c.http.Do(hreq)
	if err != nil {
		return 0, protocol.NewError(protocol.CodeControlChannelLost, "rpc %s: %v", path, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		data, _ := io.ReadAll(io.LimitReader(resp.Body, protocol.MaxRPCBodyBytes))
		var er protocol.ErrorResponse
		if err := json.Unmarshal(data, &er); err == nil && er.Error != nil && er.Error.Code != "" {
			return 0, er.Error
		}
		return 0, protocol.NewError(protocol.CodeInternal, "rpc %s: HTTP %d", path, resp.StatusCode)
	}
	return consumeNDJSON(c, resp.Body, path, onRecord)
}

// consumeNDJSON validates one NDJSON stream. It requires a final end record
// and rejects truncation, records after end, and count mismatches.
func consumeNDJSON(c *Client, body io.ReadCloser, path string, onRecord func(kind string, line []byte) error) (int, error) {
	br := bufio.NewReaderSize(body, 4096)
	for {
		line, readErr := readStreamLine(br)
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				return 0, protocol.NewError(protocol.CodeManifestIncomplete, "%s stream ended without an end record", path)
			}
			return 0, protocol.NewError(protocol.CodeControlChannelLost, "read %s stream: %v", path, readErr)
		}
		var envelope struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal(line, &envelope); err != nil {
			return 0, protocol.NewError(protocol.CodeJSONTypeMismatch, "malformed %s record: %v", path, err)
		}
		switch envelope.Type {
		case protocol.RecordTypeEnd:
			var end protocol.EndRecord
			if err := strictjson.Decode(line, &end, strictjson.Limits{MaxBytes: protocol.MaxControlLineBytes, MaxDepth: 32}); err != nil {
				return 0, err
			}
			// Nothing may follow the end record: a trailing entry would
			// mean the stream is not the one that was validated.
			tail, _ := io.ReadAll(io.LimitReader(br, 1024))
			if len(bytes.TrimSpace(tail)) != 0 {
				return 0, protocol.NewError(protocol.CodeManifestIncomplete, "%s produced data after the end record", path)
			}
			return end.Count, nil
		case protocol.RecordTypeError:
			var rec protocol.ErrorRecord
			if err := strictjson.Decode(line, &rec, strictjson.Limits{MaxBytes: protocol.MaxControlLineBytes, MaxDepth: 32}); err != nil {
				return 0, err
			}
			return 0, protocol.NewError(rec.Code, "%s", rec.Message)
		default:
			if err := onRecord(envelope.Type, line); err != nil {
				return 0, err
			}
		}
	}
}

// readStreamLine reads one NDJSON stream line with a larger bound than the
// control channel: a path may be up to MaxPathBytes and framing adds to it.
func readStreamLine(br *bufio.Reader) ([]byte, error) {
	var out []byte
	limit := protocol.MaxPathBytes + 4096
	for {
		frag, err := br.ReadSlice('\n')
		out = append(out, frag...)
		if len(out) > limit {
			return nil, protocol.NewError(protocol.CodeTooLarge, "stream line exceeds %d bytes", limit)
		}
		switch {
		case err == nil:
			return trimNewline(out), nil
		case errors.Is(err, bufio.ErrBufferFull):
			continue
		case errors.Is(err, io.EOF):
			return nil, io.EOF
		default:
			return nil, err
		}
	}
}

// ManifestResult is one fully validated manifest.
type ManifestResult struct {
	Mode    protocol.ManifestMode
	Entries []protocol.ManifestEntryRecord
}

// Manifest fetches and validates one manifest.
func (c *Client) Manifest(ctx context.Context, mode protocol.ManifestMode, root string) (*ManifestResult, error) {
	var res ManifestResult
	prev := ""
	sawMode := false
	count, err := c.streamNDJSON(ctx, "/v1/manifest", protocol.ManifestRequest{Root: root, Mode: mode}, func(kind string, line []byte) error {
		if !sawMode {
			var modeRec protocol.ManifestModeRecord
			if err := strictjson.Decode(line, &modeRec, strictjson.Limits{MaxBytes: protocol.MaxControlLineBytes, MaxDepth: 32}); err != nil {
				return err
			}
			if modeRec.Mode != mode {
				return protocol.NewError(protocol.CodeManifestIncomplete, "server echoed mode %q, want %q", modeRec.Mode, mode)
			}
			res.Mode = modeRec.Mode
			sawMode = true
			return nil
		}
		var entry protocol.ManifestEntryRecord
		if err := strictjson.Decode(line, &entry, strictjson.Limits{MaxBytes: protocol.MaxControlLineBytes, MaxDepth: 32}); err != nil {
			return err
		}
		if entry.Kind != protocol.KindFile && entry.Kind != protocol.KindSymlink && entry.Kind != protocol.KindSpecial {
			return protocol.NewError(protocol.CodeManifestIncomplete, "invalid entry kind %q", entry.Kind)
		}
		if entry.Path <= prev {
			return protocol.NewError(protocol.CodeManifestIncomplete, "manifest paths are not strictly increasing at %q", entry.Path)
		}
		prev = entry.Path
		res.Entries = append(res.Entries, entry)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if !sawMode {
		return nil, protocol.NewError(protocol.CodeManifestIncomplete, "manifest has no mode record")
	}
	if count != len(res.Entries) {
		return nil, protocol.NewError(protocol.CodeManifestIncomplete, "manifest end count %d does not match %d entries", count, len(res.Entries))
	}
	return &res, nil
}

// Mkdir ensures every directory exists.
func (c *Client) Mkdir(ctx context.Context, dirs []string) (int, error) {
	var out protocol.MkdirResponse
	if err := c.post(ctx, "/v1/mkdir", protocol.MkdirRequest{Dirs: dirs}, &out); err != nil {
		return 0, err
	}
	return out.Created, nil
}

// Metadata applies mode bits and an exact nanosecond mtime.
func (c *Client) Metadata(ctx context.Context, path string, mode uint32, mtimeNS int64) error {
	return c.MetadataMtime(ctx, path, &mode, mtimeNS)
}

// MetadataMtime applies an exact nanosecond mtime; nil mode leaves the
// permissions untouched.
func (c *Client) MetadataMtime(ctx context.Context, path string, mode *uint32, mtimeNS int64) error {
	var out protocol.MetadataResponse
	if err := c.post(ctx, "/v1/metadata", protocol.MetadataRequest{Path: path, Mode: mode, MtimeNS: mtimeNS}, &out); err != nil {
		return err
	}
	if !out.OK {
		return protocol.NewError(protocol.CodeInternal, "metadata was not applied")
	}
	return nil
}

// Hash fetches SHA-256 for the given paths, requiring a complete stream.
func (c *Client) Hash(ctx context.Context, paths []string) (map[string]string, error) {
	out := make(map[string]string, len(paths))
	prev := ""
	count, err := c.streamNDJSON(ctx, "/v1/hash", protocol.HashRequest{Paths: paths}, func(kind string, line []byte) error {
		var rec protocol.HashRecord
		if err := strictjson.Decode(line, &rec, strictjson.Limits{MaxBytes: protocol.MaxControlLineBytes, MaxDepth: 32}); err != nil {
			return err
		}
		if len(rec.SHA256) != 64 {
			return protocol.NewError(protocol.CodeHashIncomplete, "hash for %q is not 64 hex characters", rec.Path)
		}
		if rec.Path <= prev {
			return protocol.NewError(protocol.CodeHashIncomplete, "hash paths are not strictly increasing at %q", rec.Path)
		}
		prev = rec.Path
		if _, dup := out[rec.Path]; dup {
			return protocol.NewError(protocol.CodeHashIncomplete, "duplicate hash for %q", rec.Path)
		}
		out[rec.Path] = rec.SHA256
		return nil
	})
	if err != nil {
		// A stream that ends without its end record is a hash integrity
		// failure, never a partial success.
		if strings.Contains(err.Error(), protocol.CodeManifestIncomplete) {
			return nil, protocol.NewError(protocol.CodeHashIncomplete, "hash stream is incomplete: %v", err)
		}
		return nil, err
	}
	if count != len(paths) || len(out) != len(paths) {
		return nil, protocol.NewError(protocol.CodeHashIncomplete, "hash end count %d does not match %d paths", count, len(paths))
	}
	return out, nil
}

// Stat returns Lstat metadata for one path.
func (c *Client) Stat(ctx context.Context, path string) (protocol.StatResponse, error) {
	var out protocol.StatResponse
	err := c.post(ctx, "/v1/stat", protocol.StatRequest{Path: path}, &out)
	return out, err
}

// SameFile reports whether both paths resolve to one inode.
func (c *Client) SameFile(ctx context.Context, a, b string) (bool, error) {
	var out protocol.SameFileResponse
	if err := c.post(ctx, "/v1/samefile", protocol.SameFileRequest{A: a, B: b}, &out); err != nil {
		return false, err
	}
	return out.Same, nil
}

// DialSFTP opens one independent SFTP data stream with the sftp ALPN. TCP
// uses a new pinned TLS connection, resuming this run's TLS session when the
// server issued a ticket; QUIC opens a stream on the single run connection.
func (c *Client) DialSFTP(ctx context.Context) (io.ReadWriteCloser, error) {
	if c.transport == "quic" {
		start := time.Now()
		st, err := c.openQUICStream(ctx, protocol.StreamSFTP)
		c.timing.dataDial("quic", dialChannelSFTP, time.Since(start), false, err)
		if err != nil {
			return nil, err
		}
		return st, nil
	}
	return c.dialData(ctx, c.sftpTLS, protocol.ALPNSFTP)
}
