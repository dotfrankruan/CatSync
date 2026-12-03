package daemon

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os/exec"
	"sync"
	"sync/atomic"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/dotfrankruan/CatSync/internal/daemon/protocol"
)

// httpServerIdleTimeout closes keep-alive RPC connections that carry no
// request for this long. The client retires idle connections after half of
// this (rpcIdleConnTimeout). The idle monitor (--idle-timeout), MaxConns
// eviction (admit), and DRAINING can close an idle connection sooner; see
// rpcIdleConnTimeout for how the client handles that.
const httpServerIdleTimeout = 60 * time.Second

// ServerConfig is one one-shot server invocation.
type ServerConfig struct {
	// Listen is the TCP listen address, for example ":43411" or
	// "127.0.0.1:0". The actual port is published in ready.
	Listen string
	// RequestedPort is the configured port for the server_hello record. It
	// is not authoritative: only ready.port comes from the bound socket.
	RequestedPort int
	// SFTPPath is the resolved sftp-server executable; empty disables the
	// SFTP capability.
	SFTPPath string
	// RsyncPath is the resolved absolute rsync executable; empty disables
	// the exec capability (the server never runs an unvalidated program).
	RsyncPath string
	// Transport selects the data plane: "" or "tcp" (default), or "quic".
	Transport string
	// Limits bounds concurrent work. Zero fields default.
	Limits protocol.Limits
	// QUIC flow-control windows. Zero selects tested defaults.
	QUICInitialStreamWindow uint64
	QUICMaxStreamWindow     uint64
	QUICMaxConnWindow       uint64
	// QUICQLogPath, when set, writes a qlog trace for this QUIC connection
	// to the given local file (created with mode 0600) and enables
	// low-overhead application progress diagnostics.
	QUICQLogPath string
	// DetachOnHandoff allows a direct bootstrap to hand session ownership to
	// an authenticated data control channel. It is set only when the remote
	// process was started under a detaching wrapper.
	DetachOnHandoff bool
	// Manifest bounds traversal memory and stream size; zero fields default.
	Manifest manifestConfig
	// CertTTL is the ephemeral certificate lifetime.
	CertTTL time.Duration
	// Timeouts. Zero fields default.
	IdleTimeout      time.Duration
	DrainTimeout     time.Duration
	ControlTimeout   time.Duration
	HandshakeTimeout time.Duration
	// Version is the catsyncd version reported in server_hello/probe.
	Version string
	// OnShutdown, when set, receives the final counters after DRAINING.
	OnShutdown func(ShutdownStats)
	// Stdin/Stdout carry the SSH bootstrap control protocol; Stderr is
	// diagnostics only.
	Stdin  io.Reader
	Stdout io.Writer
	Stderr io.Writer

	// testHookServer, when set by an in-package test, receives the server
	// once it is built, before it accepts data connections.
	testHookServer func(*server)
}

func (c *ServerConfig) applyDefaults() {
	if c.Listen == "" {
		c.Listen = ":43411"
	}
	if c.RequestedPort < 0 || c.RequestedPort > 65535 {
		c.RequestedPort = 0
	}
	if c.CertTTL <= 0 {
		c.CertTTL = DefaultCertTTL
	}
	if c.IdleTimeout <= 0 {
		c.IdleTimeout = defaultIdleTimeout
	}
	if c.DrainTimeout <= 0 {
		c.DrainTimeout = defaultDrainTimeout
	}
	if c.ControlTimeout <= 0 {
		c.ControlTimeout = defaultControlTimeout
	}
	if c.HandshakeTimeout <= 0 {
		c.HandshakeTimeout = defaultHandshakeTimeout
	}
	if c.Limits.MaxSFTPConns <= 0 {
		c.Limits.MaxSFTPConns = 64
	}
	if c.Limits.MaxExecConns <= 0 {
		c.Limits.MaxExecConns = 64
	}
	if c.Limits.MaxControlConns <= 0 {
		c.Limits.MaxControlConns = 16
	}
	if c.Limits.MaxPendingHandshake <= 0 {
		c.Limits.MaxPendingHandshake = 64
	}
	if c.Limits.MaxConns <= 0 {
		c.Limits.MaxConns = 256
	}
	if c.Transport == "" {
		c.Transport = "tcp"
	}
	if c.Limits.MaxSFTPStreams <= 0 {
		c.Limits.MaxSFTPStreams = 64
	}
	if c.Limits.MaxExecStreams <= 0 {
		c.Limits.MaxExecStreams = 64
	}
	if c.Limits.MaxControlStreams <= 0 {
		c.Limits.MaxControlStreams = 16
	}
	if c.Limits.MaxQUICStreams <= 0 {
		c.Limits.MaxQUICStreams = c.Limits.MaxSFTPStreams + c.Limits.MaxExecStreams + c.Limits.MaxControlStreams
	}
	if c.QUICInitialStreamWindow == 0 {
		c.QUICInitialStreamWindow = 4 << 20
	}
	if c.QUICMaxStreamWindow == 0 {
		c.QUICMaxStreamWindow = 16 << 20
	}
	if c.QUICMaxConnWindow == 0 {
		c.QUICMaxConnWindow = 64 << 20
	}
}

// features reports only capabilities this build actually provides.
func (c *ServerConfig) features() protocol.Features {
	return protocol.Features{
		SFTP:     c.SFTPPath != "",
		Exec:     c.RsyncPath != "",
		Manifest: true,
		Metadata: true,
		Hash:     true,
		Stat:     true,
		SameFile: true,
	}
}

// counters are the independent resource counters used by DRAINING and
// bye_ack. Transparent SFTP forwarding is counted as a connection, never as
// a file-level operation.
type counters struct {
	rpcActive    atomic.Int64
	sftpConns    atomic.Int64
	execActive   atomic.Int64
	children     atomic.Int64
	alpnRejected atomic.Int64
	// rpcIdleEvicted counts idle keep-alive RPC connections closed to admit
	// a new connection at the MaxConns cap.
	rpcIdleEvicted atomic.Int64
}

// server is one serving listener after bootstrap.
type server struct {
	cfg       ServerConfig
	ctx       context.Context
	cancel    context.CancelFunc
	tlsConfig *tls.Config
	listener  net.Listener
	http      *http.Server
	httpLn    *chanListener
	counters  counters

	pendingSem chan struct{}
	mu         sync.Mutex
	conns      map[*trackedConn]struct{}
	pending    map[net.Conn]struct{}
	// connChanged is closed (and cleared) when a tracked connection closes
	// or an RPC connection changes HTTP state; admit waits on it. Guarded
	// by mu, created on demand.
	connChanged  chan struct{}
	children     map[*childProcess]struct{}
	closedOnce   sync.Once
	shutdownOnce sync.Once
	done         chan struct{}
	final        countsSnapshot
	drained      bool

	// QUIC data plane (M5): one connection per run, independent stream
	// budgets, and explicit stream-credit release.
	transport   string
	quicLn      *quic.Listener
	quicConnMu  sync.Mutex
	quicConn    *quic.Conn
	quicSFTPSem chan struct{}
	quicExecSem chan struct{}
	quicCtrlSem chan struct{}
	quicAct     *quicActivity

	// Detached lifecycle: after handoff the SSH bootstrap is no longer the
	// liveness authority; authenticated data-control heartbeats are.
	sessionID   string
	detached    atomic.Bool
	lastDirect  atomic.Int64
	shutdownReq chan bool
}

// Serve runs the one-shot bootstrap and, on success, serves until bye, a
// lost control channel, or cancellation. It returns the process exit code.
func Serve(ctx context.Context, cfg ServerConfig) int {
	cfg.applyDefaults()
	writer := newControlWriter(cfg.Stdout)
	logf := func(format string, args ...any) {
		if cfg.Stderr != nil {
			fmt.Fprintf(cfg.Stderr, "catsyncd: "+format+"\n", args...)
		}
	}
	reader := newControlReader(cfg.Stdin)

	serverPair, err := newCertPair(roleServer, cfg.CertTTL)
	if err != nil {
		logf("generate identity: %v", err)
		return 1
	}
	serverNonce, err := newNonce()
	if err != nil {
		logf("generate nonce: %v", err)
		return 1
	}
	hello := &serverHelloMsg{
		Type: msgServerHello, Protocol: protocol.Version, Version: cfg.Version,
		ServerCertPEM: string(serverPair.pem), ServerNonce: serverNonce,
		RequestedPort: cfg.RequestedPort,
		Features:      cfg.features(), Limits: cfg.Limits,
	}
	if err := writer.send(hello); err != nil {
		logf("send server_hello: %v", err)
		return 1
	}

	raw, err := waitMsg(ctx, reader, defaultHandshakeTimeout)
	if err != nil {
		return bootstrapFailure(writer, logf, err)
	}
	clientHello, ok := raw.(*clientHelloMsg)
	if !ok {
		return bootstrapFailure(writer, logf, protocol.NewError(protocol.CodeBootstrapProtocolError, "expected client_hello, got %T", raw))
	}
	if clientHello.Protocol != protocol.Version {
		return bootstrapFailure(writer, logf, protocol.NewError(protocol.CodeProtocolVersionMismatch, "client protocol %d, server protocol %d", clientHello.Protocol, protocol.Version))
	}
	if clientHello.ServerNonce != serverNonce {
		return bootstrapFailure(writer, logf, protocol.NewError(protocol.CodeBootstrapProtocolError, "client hello did not echo the server nonce"))
	}
	if !validNonce(clientHello.ClientNonce) {
		return bootstrapFailure(writer, logf, protocol.NewError(protocol.CodeBootstrapProtocolError, "client nonce is not 32 random bytes"))
	}
	clientCert, clientDER, err := parseSingleCertPEM([]byte(clientHello.ClientCertPEM))
	if err != nil {
		return bootstrapFailure(writer, logf, err)
	}
	if err := verifyPeerCert(clientCert, roleClient, time.Now()); err != nil {
		return bootstrapFailure(writer, logf, err)
	}

	// Only after the client identity is verified and pinned does the
	// listener exist. QUIC binds UDP at the same point and advertises its
	// actual port in ready.
	var (
		listener   net.Listener
		quicLn     *quic.Listener
		quicProtos []string
	)
	actualPort := 0
	switch cfg.Transport {
	case "tcp":
		listener, err = net.Listen("tcp", cfg.Listen)
		if err != nil {
			return bootstrapFailure(writer, logf, protocol.NewError(protocol.CodePortInUse, "listen %s: %v", cfg.Listen, err))
		}
		defer listener.Close()
		if addr, ok := listener.Addr().(*net.TCPAddr); ok {
			actualPort = addr.Port
		}
	case "quic":
		quicProtos = []string{protocol.ALPNQUIC}
		qcfg := quicServerConfig(&cfg)
		if cfg.QUICQLogPath != "" {
			tracer, terr := openQlogTracer(cfg.QUICQLogPath)
			if terr != nil {
				return bootstrapFailure(writer, logf, protocol.NewError(protocol.CodeInvalidArgument, "quic qlog: %v", terr))
			}
			qcfg.Tracer = tracer
		}
		quicLn, err = quic.ListenAddr(cfg.Listen, quicListenerTLSConfig(serverPair, clientCert, quicProtos), qcfg)
		if err != nil {
			return bootstrapFailure(writer, logf, protocol.NewError(protocol.CodePortInUse, "listen quic %s: %v", cfg.Listen, err))
		}
		defer quicLn.Close()
		if addr, ok := quicLn.Addr().(*net.UDPAddr); ok {
			actualPort = addr.Port
		}
	default:
		return bootstrapFailure(writer, logf, protocol.NewError(protocol.CodeInvalidArgument, "unknown server transport %q", cfg.Transport))
	}
	session := sessionID(serverPair.der, clientDER, serverNonce, clientHello.ClientNonce, cfg.Transport)
	protos := enabledALPN(cfg.features())
	ready := &readyMsg{
		Type: msgReady, Protocol: protocol.Version, Port: actualPort,
		ServerNonce: serverNonce, ClientNonce: clientHello.ClientNonce,
		SessionID: session, Features: cfg.features(), Limits: cfg.Limits,
	}
	if err := writer.send(ready); err != nil {
		logf("send ready: %v", err)
		return 1
	}
	raw, err = waitMsg(ctx, reader, defaultHandshakeTimeout)
	if err != nil {
		return bootstrapFailure(writer, logf, err)
	}
	ack, ok := raw.(*readyAckMsg)
	if !ok {
		return bootstrapFailure(writer, logf, protocol.NewError(protocol.CodeBootstrapProtocolError, "expected ready_ack, got %T", raw))
	}
	if ack.Protocol != protocol.Version || ack.SessionID != session || ack.ServerNonce != serverNonce || ack.ClientNonce != clientHello.ClientNonce {
		return bootstrapFailure(writer, logf, protocol.NewError(protocol.CodeBootstrapProtocolError, "ready_ack does not match this session"))
	}
	if err := writer.send(&activeAckMsg{Type: msgActiveAck, Protocol: protocol.Version, SessionID: session}); err != nil {
		logf("send active_ack: %v", err)
		return 1
	}

	serverCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	srv := &server{
		cfg: cfg, ctx: serverCtx, cancel: cancel,
		// One Config per run: its auto-generated ticket keys are this
		// process's alone, so tickets never cross catsyncd instances.
		tlsConfig:   resumableServerTLSConfig(serverPair, clientCert, protos),
		listener:    listener,
		transport:   cfg.Transport,
		quicLn:      quicLn,
		pendingSem:  make(chan struct{}, cfg.Limits.MaxPendingHandshake),
		conns:       make(map[*trackedConn]struct{}),
		pending:     make(map[net.Conn]struct{}),
		children:    make(map[*childProcess]struct{}),
		done:        make(chan struct{}),
		quicSFTPSem: make(chan struct{}, cfg.Limits.MaxSFTPStreams),
		quicExecSem: make(chan struct{}, cfg.Limits.MaxExecStreams),
		quicCtrlSem: make(chan struct{}, cfg.Limits.MaxControlStreams),
		quicAct:     newQUICActivity(cfg.QUICQLogPath != ""),
		sessionID:   session,
		shutdownReq: make(chan bool, 1),
	}
	srv.lastDirect.Store(time.Now().UnixNano())
	if cfg.testHookServer != nil {
		cfg.testHookServer(srv)
	}
	if cfg.Transport == "quic" {
		go srv.quicAcceptLoop(logf)
	} else {
		srv.httpLn = newChanListener(listener.Addr())
		srv.http = &http.Server{
			Handler:           srv.httpHandler(),
			ReadHeaderTimeout: 10 * time.Second,
			IdleTimeout:       httpServerIdleTimeout,
			ConnState:         trackRPCConnState,
			ConnContext:       rpcConnContext,
		}
		go func() {
			if err := srv.http.Serve(srv.httpLn); err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
				logf("http server: %v", err)
			}
		}()
		go srv.acceptLoop(logf)
		go srv.idleMonitor()
	}

	lastControl := &atomic.Int64{}
	lastControl.Store(time.Now().UnixNano())
	go func() {
		for {
			select {
			case <-serverCtx.Done():
				return
			case m := <-reader.msgs:
				lastControl.Store(time.Now().UnixNano())
				switch msg := m.(type) {
				case *pingMsg:
					_ = writer.send(&pongMsg{Type: msgPong, Seq: msg.Seq})
				case *byeMsg:
					if srv.detached.Load() {
						return
					}
					srv.shutdown(writer, logf, true)
					return
				case *errorMsg:
					logf("client reported %s: %s", msg.Code, msg.Message)
				default:
					_ = writer.send(controlError(protocol.CodeBootstrapProtocolError, "unexpected control message after ACTIVE"))
					srv.shutdown(writer, logf, false)
					return
				}
			case err := <-reader.errs:
				if srv.detached.Load() {
					return
				}
				if !errors.Is(err, io.EOF) {
					logf("control channel error: %v", err)
				}
				srv.shutdown(writer, logf, false)
				return
			}
		}
	}()
	heartbeat := cfg.ControlTimeout / 3
	if heartbeat <= 0 {
		heartbeat = defaultHeartbeat
	}
	ticker := time.NewTicker(heartbeat)
	defer ticker.Stop()
	for {
		select {
		case <-srv.done:
			return srv.exitCode()
		case <-serverCtx.Done():
			srv.shutdown(writer, logf, false)
			<-srv.done
			return srv.exitCode()
		case <-ticker.C:
			last := lastControl.Load()
			authority := "control channel"
			if srv.detached.Load() {
				last = srv.lastDirect.Load()
				authority = "detached data control channel"
			}
			if time.Since(time.Unix(0, last)) > cfg.ControlTimeout {
				logf("%s silent for %s; terminating", authority, cfg.ControlTimeout)
				srv.shutdown(writer, logf, false)
				<-srv.done
				return srv.exitCode()
			}
		case graceful := <-srv.shutdownReq:
			// The lifecycle RPC response must be written before DRAINING
			// closes the data plane. Wait for the handler's counter to drain.
			deadline := time.Now().Add(time.Second)
			for srv.counters.rpcActive.Load() > 0 && time.Now().Before(deadline) {
				time.Sleep(5 * time.Millisecond)
			}
			srv.shutdown(writer, logf, graceful)
			<-srv.done
			return srv.exitCode()
		}
	}
}

// bootstrapFailure reports a coded error and returns an exit code.
func bootstrapFailure(writer *controlWriter, logf func(string, ...any), err error) int {
	em := protocolErr(err)
	logf("bootstrap failed: %s: %s", em.Code, em.Message)
	_ = writer.send(em)
	return 2
}

func enabledALPN(f protocol.Features) []string {
	protos := []string{protocol.ALPNHTTP}
	if f.SFTP {
		protos = append(protos, protocol.ALPNSFTP)
	}
	if f.Exec {
		protos = append(protos, protocol.ALPNExec)
	}
	return protos
}

func (s *server) logf(format string, args ...any) {
	if s.cfg.Stderr != nil {
		fmt.Fprintf(s.cfg.Stderr, "catsyncd: "+format+"\n", args...)
	}
}

func (s *server) allowedALPN(p string) bool {
	for _, want := range enabledALPN(s.cfg.features()) {
		if p == want {
			return true
		}
	}
	return false
}

// acceptLoop accepts TLS connections until the listener closes.
func (s *server) acceptLoop(logf func(string, ...any)) {
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			return
		}
		go s.handleConn(conn)
	}
}

// handleConn performs the TLS handshake, enforces ALPN, then dispatches.
func (s *server) handleConn(conn net.Conn) {
	if !s.admit(conn) {
		_ = conn.Close()
		return
	}
	releasePending := func() {
		s.mu.Lock()
		delete(s.pending, conn)
		s.mu.Unlock()
		<-s.pendingSem
	}
	_ = conn.SetDeadline(time.Now().Add(s.cfg.HandshakeTimeout))
	tlsConn := tls.Server(conn, s.tlsConfig)
	if err := tlsConn.HandshakeContext(s.ctx); err != nil {
		releasePending()
		_ = conn.Close()
		return
	}
	_ = conn.SetDeadline(time.Time{})
	releasePending()
	alpn := tlsConn.ConnectionState().NegotiatedProtocol
	if !s.allowedALPN(alpn) {
		s.counters.alpnRejected.Add(1)
		_ = tlsConn.Close()
		return
	}
	if alpn == protocol.ALPNHTTP {
		tc := newTrackedRPCConn(tlsConn, s)
		if !s.httpLn.push(tc) {
			_ = tc.Close()
			return
		}
		return
	}
	if alpn == protocol.ALPNExec {
		s.handleExecConn(tlsConn)
		return
	}
	// SFTP: one sftp-server child per connection.
	s.counters.sftpConns.Add(1)
	defer s.counters.sftpConns.Add(-1)
	tc := newTrackedConn(tlsConn, s)
	defer tc.Close()
	s.runSFTPChild(tc)
}

// runSFTPChild starts one sftp-server bound to the TLS stream and waits.
func (s *server) runSFTPChild(conn io.ReadWriter) {
	// Not CommandContext: DRAINING must close data connections before it
	// terminates children, so the child is not killed while the connection
	// is still open.
	cmd := exec.Command(s.cfg.SFTPPath)
	cmd.Stdin = conn
	cmd.Stdout = conn
	if s.cfg.Stderr != nil {
		cmd.Stderr = s.cfg.Stderr
	}
	configureChild(cmd)
	if err := cmd.Start(); err != nil {
		s.logf("start sftp-server: %v", err)
		return
	}
	child := &childProcess{cmd: cmd, done: make(chan struct{})}
	s.mu.Lock()
	s.children[child] = struct{}{}
	s.mu.Unlock()
	s.counters.children.Add(1)
	go func() {
		child.err = cmd.Wait()
		close(child.done)
		s.counters.children.Add(-1)
		s.mu.Lock()
		delete(s.children, child)
		s.mu.Unlock()
	}()
	// Closing the connection on cancellation makes the child see EOF.
	select {
	case <-s.ctx.Done():
		_ = conn.(interface{ Close() error }).Close()
	case <-child.done:
	}
}

// atCapacity enforces the global connection budget.
func (s *server) atCapacity() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.atCapacityLocked()
}

func (s *server) atCapacityLocked() bool {
	return len(s.conns)+len(s.pending) >= s.cfg.Limits.MaxConns
}

// admit registers a just-accepted connection as a pending handshake, or
// reports false when it must be dropped. It takes a pending-handshake slot
// first, then checks the global MaxConns budget. When that budget is full,
// the least recently used evictable RPC connection is closed to make room
// (see rpcEvictability), so idle RPC connections never block an SFTP,
// exec, or RPC dial. A connection with request bytes read since its last
// response is never evicted, nor is an SFTP or exec connection.
//
// If nothing is evictable yet but an RPC connection is about to be (its
// response is being finished, or it is a connection without a request
// still inside rpcNewConnGrace), admit waits for it, at most rpcEvictWait.
// If the client is sending a request on the evicted connection at that
// moment, it sees the keep-alive race and retries replay-safe routes
// (rpc_replay.go).
func (s *server) admit(conn net.Conn) bool {
	select {
	case s.pendingSem <- struct{}{}:
	default:
		return false
	}
	deadline := time.Now().Add(rpcEvictWait)
	var victim *trackedConn
	s.mu.Lock()
	for s.atCapacityLocked() {
		now := time.Now()
		var soon bool
		var wakeAt time.Time
		victim, soon, wakeAt = s.rpcEvictionCandidateLocked(now)
		if victim != nil {
			// Unregister now so the slot is free before the close
			// completes and no concurrent admit picks the same victim.
			delete(s.conns, victim)
			break
		}
		if !soon || !now.Before(deadline) || (s.ctx != nil && s.ctx.Err() != nil) {
			s.mu.Unlock()
			<-s.pendingSem
			return false
		}
		if wakeAt.IsZero() || wakeAt.After(deadline) {
			wakeAt = deadline
		}
		changed := s.connChangedLocked()
		s.mu.Unlock()
		s.waitConnChange(changed, wakeAt)
		s.mu.Lock()
	}
	s.pending[conn] = struct{}{}
	s.mu.Unlock()
	if victim != nil {
		s.counters.rpcIdleEvicted.Add(1)
		_ = victim.Close()
	}
	return true
}

// shutdown performs the DRAINING sequence in the documented order and closes
// the done channel exactly once.
func (s *server) shutdown(writer *controlWriter, logf func(string, ...any), graceful bool) {
	s.shutdownOnce.Do(func() {
		s.closedOnce.Do(func() {
			if s.quicLn != nil {
				_ = s.quicLn.Close()
			}
			if s.listener != nil {
				_ = s.listener.Close()
			}
			s.cancel()
		})
		logf("draining: rpc=%d sftp=%d exec=%d children=%d", s.counters.rpcActive.Load(), s.counters.sftpConns.Load(), s.counters.execActive.Load(), s.counters.children.Load())
		deadline := time.Now().Add(s.cfg.DrainTimeout)
		// 1. Stop accepting and close pending handshakes.
		s.mu.Lock()
		pending := make([]net.Conn, 0, len(s.pending))
		for c := range s.pending {
			pending = append(pending, c)
		}
		s.mu.Unlock()
		for _, c := range pending {
			_ = c.Close()
		}
		// 2. Bounded wait for in-flight RPC handlers to observe cancellation.
		rpcDeadline := time.Now().Add(10 * time.Second)
		if rpcDeadline.After(deadline) {
			rpcDeadline = deadline
		}
		for s.counters.rpcActive.Load() > 0 && time.Now().Before(rpcDeadline) {
			time.Sleep(20 * time.Millisecond)
		}
		// 3. Close the HTTP server / QUIC connection and every remaining data
		// connection; this unblocks sftp-server children before they are
		// reaped.
		if s.http != nil {
			_ = s.http.Close()
		}
		s.quicConnMu.Lock()
		qc := s.quicConn
		s.quicConnMu.Unlock()
		if qc != nil {
			_ = qc.CloseWithError(0, "server draining")
		}
		s.mu.Lock()
		conns := make([]*trackedConn, 0, len(s.conns))
		for c := range s.conns {
			conns = append(conns, c)
		}
		s.mu.Unlock()
		for _, c := range conns {
			_ = c.Close()
		}
		// 4. Terminate children with a bounded grace, then wait for reaping.
		s.mu.Lock()
		children := make([]*childProcess, 0, len(s.children))
		for c := range s.children {
			children = append(children, c)
		}
		s.mu.Unlock()
		grace := 5 * time.Second
		for _, c := range children {
			terminateChild(c.cmd, grace)
		}
		for _, c := range children {
			select {
			case <-c.done:
			case <-time.After(2 * time.Second):
				logf("child did not exit after termination")
			}
		}
		// 5. Wait for all counters to reach zero, bounded by the drain deadline.
		for time.Now().Before(deadline) {
			if s.snapshotCounts() == (countsSnapshot{}) {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		snap := s.snapshotCounts()
		logf("drain complete: rpc=%d sftp=%d exec=%d children=%d", snap.rpc, snap.sftp, snap.exec, snap.children)
		s.mu.Lock()
		s.final = snap
		s.drained = graceful && snap == (countsSnapshot{})
		s.mu.Unlock()
		if s.cfg.OnShutdown != nil {
			s.cfg.OnShutdown(ShutdownStats{
				RPCActive: snap.rpc, SFTPConns: snap.sftp, ExecActive: snap.exec,
				Children: snap.children, Drained: s.drained,
			})
		}
		if graceful && !s.detached.Load() {
			if snap != (countsSnapshot{}) {
				_ = writer.send(&errorMsg{Type: msgError, Code: protocol.CodeShutdownTimeout,
					Message: fmt.Sprintf("drain timed out: rpc=%d sftp=%d exec=%d children=%d", snap.rpc, snap.sftp, snap.exec, snap.children)})
			} else {
				_ = writer.send(&byeAckMsg{Type: msgByeAck, Drained: true})
			}
		}
		close(s.done)
	})
}

// exitCode maps the shutdown outcome to a process exit code.
func (s *server) exitCode() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.final != (countsSnapshot{}) {
		return 4
	}
	if !s.drained {
		return 3
	}
	return 0
}

// ShutdownStats is the final resource state reported after DRAINING.
type ShutdownStats struct {
	RPCActive  int
	SFTPConns  int
	ExecActive int
	Children   int
	Drained    bool
}

type countsSnapshot struct {
	rpc, sftp, exec, children int
}

func (s *server) snapshotCounts() countsSnapshot {
	return countsSnapshot{
		rpc:      int(s.counters.rpcActive.Load()),
		sftp:     int(s.counters.sftpConns.Load()),
		exec:     int(s.counters.execActive.Load()),
		children: int(s.counters.children.Load()),
	}
}

// idleMonitor closes data connections that have been silent for too long.
func (s *server) idleMonitor() {
	interval := s.cfg.IdleTimeout / 4
	if interval <= 0 || interval > 30*time.Second {
		interval = 5 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			cutoff := time.Now().Add(-s.cfg.IdleTimeout).UnixNano()
			s.mu.Lock()
			var idle []*trackedConn
			for c := range s.conns {
				if c.lastActive.Load() < cutoff {
					idle = append(idle, c)
				}
			}
			s.mu.Unlock()
			for _, c := range idle {
				_ = c.Close()
			}
		}
	}
}

// chanListener feeds accepted TLS connections into net/http.
type chanListener struct {
	ch   chan net.Conn
	done chan struct{}
	addr net.Addr
	once sync.Once
}

func newChanListener(addr net.Addr) *chanListener {
	return &chanListener{ch: make(chan net.Conn), done: make(chan struct{}), addr: addr}
}

func (l *chanListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.ch:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func (l *chanListener) Close() error {
	l.once.Do(func() { close(l.done) })
	return nil
}

func (l *chanListener) Addr() net.Addr { return l.addr }

func (l *chanListener) push(c net.Conn) bool {
	select {
	case l.ch <- c:
		return true
	case <-l.done:
		return false
	}
}

// trackedConn updates activity and removes itself from the registry on close.
type trackedConn struct {
	net.Conn
	srv        *server
	lastActive atomic.Int64
	// rpc marks an HTTP RPC connection. It is set before the connection is
	// registered and never changes; only RPC connections keep rpcState and
	// can be evicted at the MaxConns cap.
	rpc      bool
	created  time.Time
	rpcMu    sync.Mutex
	rpcState rpcConnState
}

// newTrackedConn registers an SFTP or exec connection.
func newTrackedConn(c net.Conn, s *server) *trackedConn {
	return s.track(&trackedConn{Conn: c, srv: s})
}

// newTrackedRPCConn registers an HTTP RPC connection.
func newTrackedRPCConn(c net.Conn, s *server) *trackedConn {
	return s.track(&trackedConn{Conn: c, srv: s, rpc: true})
}

func (s *server) track(tc *trackedConn) *trackedConn {
	tc.created = time.Now()
	tc.lastActive.Store(tc.created.UnixNano())
	s.mu.Lock()
	s.conns[tc] = struct{}{}
	s.mu.Unlock()
	return tc
}

func (t *trackedConn) Read(p []byte) (int, error) {
	n, err := t.Conn.Read(p)
	if n > 0 {
		t.noteRequestBytes()
	}
	t.lastActive.Store(time.Now().UnixNano())
	return n, err
}

func (t *trackedConn) Write(p []byte) (int, error) {
	n, err := t.Conn.Write(p)
	if n > 0 {
		t.noteResponseBytes()
	}
	t.lastActive.Store(time.Now().UnixNano())
	return n, err
}

func (t *trackedConn) Close() error {
	t.srv.mu.Lock()
	delete(t.srv.conns, t)
	t.srv.notifyConnChangedLocked()
	t.srv.mu.Unlock()
	return t.Conn.Close()
}

// childProcess tracks one sftp-server (and, later, rsync) child.
type childProcess struct {
	cmd  *exec.Cmd
	done chan struct{}
	err  error
}
