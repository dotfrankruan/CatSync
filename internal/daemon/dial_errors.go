package daemon

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"syscall"

	"github.com/dotfrankruan/CatSync/internal/daemon/protocol"
)

// Reasons for a failed TCP data dial. They appear as data_dial.reason in
// CATSYNC_BENCH_TIMING and select the protocol error code (see
// classifyHandshakeError).
const (
	dialReasonPinMismatch   = "pin_mismatch"     // VerifyConnection rejected the peer leaf
	dialReasonCertRejected  = "cert_rejected"    // the peer chain failed verification against the pinned root
	dialReasonTLSRejected   = "tls_rejected"     // the server answered the handshake with a TLS alert
	dialReasonALPNMismatch  = "alpn_mismatch"    // the handshake finished with another ALPN
	dialReasonHandshake     = "handshake_failed" // any other TLS protocol failure
	dialReasonPeerClosed    = "peer_closed"      // the server closed the connection before finishing the handshake
	dialReasonCancelled     = "cancelled"        // the caller's context was cancelled
	dialReasonTimeout       = "timeout"          // the caller's deadline or a socket timeout expired
	dialReasonConnect       = "connect_failed"   // the TCP connect itself failed
	dialReasonClientClosing = "client_closing"   // the dial failed after Client.Close began (timing only)
)

// dataDialError is a classified TCP data-dial failure. It behaves as its
// protocol error for errors.As and Error(); reason is the finer class used
// by the data_dial timing event.
type dataDialError struct {
	pe     *protocol.Error
	reason string
}

func (e *dataDialError) Error() string { return e.pe.Error() }

func (e *dataDialError) Unwrap() error { return e.pe }

// classifyConnectError classifies a failed TCP connect.
func classifyConnectError(ctx context.Context, addr string, err error) error {
	reason := dialReasonConnect
	switch {
	case errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled):
		reason = dialReasonCancelled
	case errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil:
		reason = dialReasonTimeout
	}
	return &dataDialError{pe: protocol.NewError(protocol.CodeControlChannelLost, "dial %s: %v", addr, err), reason: reason}
}

// classifyHandshakeError maps a failed client TLS handshake to a protocol
// error. Only failures that come from the trust checks themselves are
// TLS_PEER_MISMATCH: the pin callback (VerifyConnection), chain
// verification against the pinned root, a TLS alert from the server, or a
// peer that does not speak the expected TLS. A connection the server closed
// before answering (EOF or reset: the global or pending-handshake budget is
// full, the server-side handshake timed out, or the server is draining), a
// cancelled context, and a timeout are CONTROL_CHANNEL_LOST, because nothing
// about the peer's identity was learned.
func classifyHandshakeError(ctx context.Context, err error) error {
	mk := func(code, reason, format string, args ...any) error {
		return &dataDialError{pe: protocol.NewError(code, format, args...), reason: reason}
	}
	var pe *protocol.Error
	if errors.As(err, &pe) && pe.Code == protocol.CodeTLSPeerMismatch {
		return mk(protocol.CodeTLSPeerMismatch, dialReasonPinMismatch, "data connection handshake failed: %v", err)
	}
	var cve *tls.CertificateVerificationError
	if errors.As(err, &cve) {
		return mk(protocol.CodeTLSPeerMismatch, dialReasonCertRejected, "data connection handshake failed: %v", err)
	}
	if cerr := ctx.Err(); cerr != nil {
		reason := dialReasonTimeout
		if errors.Is(cerr, context.Canceled) {
			reason = dialReasonCancelled
		}
		return mk(protocol.CodeControlChannelLost, reason, "data connection handshake interrupted: %v", err)
	}
	if isPeerClosed(err) {
		return mk(protocol.CodeControlChannelLost, dialReasonPeerClosed,
			"the daemon closed the data connection before the TLS handshake finished (%v); it does this when its connection budget (--max-conns, --max-pending-handshakes) is full, when a handshake exceeds its handshake timeout, and while it shuts down", err)
	}
	if isRemoteTLSAlert(err) {
		return mk(protocol.CodeTLSPeerMismatch, dialReasonTLSRejected, "data connection handshake rejected by the server: %v", err)
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return mk(protocol.CodeControlChannelLost, dialReasonTimeout, "data connection handshake timed out: %v", err)
	}
	return mk(protocol.CodeTLSPeerMismatch, dialReasonHandshake, "data connection handshake failed: %v", err)
}

// isRemoteTLSAlert reports whether the server answered with a TLS alert.
// Over TCP crypto/tls returns it as a net.OpError with Op "remote error";
// tls.AlertError is used for QUIC.
func isRemoteTLSAlert(err error) bool {
	var oe *net.OpError
	if errors.As(err, &oe) && oe.Op == "remote error" {
		return true
	}
	var alert tls.AlertError
	return errors.As(err, &alert)
}

// isPeerClosed reports whether err means the peer closed or reset the
// connection.
func isPeerClosed(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.ECONNABORTED) ||
		errors.Is(err, syscall.EPIPE) || errors.Is(err, net.ErrClosed)
}

// dialFailureClass returns the protocol code and reason recorded for a
// failed dial in the data_dial timing event.
func dialFailureClass(err error) (code, reason string) {
	var de *dataDialError
	if errors.As(err, &de) {
		return de.pe.Code, de.reason
	}
	switch {
	case errors.Is(err, context.Canceled):
		reason = dialReasonCancelled
	case errors.Is(err, context.DeadlineExceeded):
		reason = dialReasonTimeout
	}
	var pe *protocol.Error
	if errors.As(err, &pe) && pe.Code != "" {
		return pe.Code, reason
	}
	return "dial_failed", reason
}
