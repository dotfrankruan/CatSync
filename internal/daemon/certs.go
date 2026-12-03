package daemon

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"time"

	"github.com/dotfrankruan/CatSync/internal/daemon/protocol"
)

const (
	// ServerName is the fixed SAN used for every ephemeral certificate. The
	// peer is identified by its exact DER pin, not by a DNS name.
	ServerName = "catsync-ephemeral"
	// DefaultCertTTL covers long transfers that keep opening new data
	// connections; identity is pinned per run, so the window is not the
	// security boundary.
	DefaultCertTTL = 7 * 24 * time.Hour
	// certClockSkew backdates NotBefore so modest clock differences between
	// the two hosts do not reject a valid run.
	certClockSkew = 10 * time.Minute
)

type certRole int

const (
	roleServer certRole = iota
	roleClient
)

// certPair is one in-memory ephemeral identity: an ECDSA P-256 key, a
// self-signed leaf certificate, and its DER pin.
type certPair struct {
	role certRole
	cert *x509.Certificate
	der  []byte
	key  *ecdsa.PrivateKey
	pem  []byte
	pin  [32]byte
}

// newCertPair generates a fresh identity for one run.
func newCertPair(role certRole, ttl time.Duration) (*certPair, error) {
	if ttl <= 0 {
		ttl = DefaultCertTTL
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("daemon: generate key: %w", err)
	}
	serialLimit := new(big.Int).Lsh(big.NewInt(1), 128)
	serial, err := rand.Int(rand.Reader, serialLimit)
	if err != nil {
		return nil, fmt.Errorf("daemon: generate serial: %w", err)
	}
	now := time.Now()
	usage := x509.ExtKeyUsageServerAuth
	if role == roleClient {
		usage = x509.ExtKeyUsageClientAuth
	}
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: ServerName},
		DNSNames:              []string{ServerName},
		NotBefore:             now.Add(-certClockSkew),
		NotAfter:              now.Add(ttl),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{usage},
		BasicConstraintsValid: true,
		IsCA:                  false,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, fmt.Errorf("daemon: create certificate: %w", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, fmt.Errorf("daemon: parse certificate: %w", err)
	}
	return &certPair{
		role: role,
		cert: cert,
		der:  der,
		key:  key,
		pem:  encodeCertPEM(der),
		pin:  sha256.Sum256(der),
	}, nil
}

// tlsCertificate returns the identity in the form crypto/tls expects.
func (p *certPair) tlsCertificate() tls.Certificate {
	return tls.Certificate{
		Certificate: [][]byte{p.der},
		PrivateKey:  p.key,
		Leaf:        p.cert,
	}
}

// encodeCertPEM wraps one DER certificate in PEM.
func encodeCertPEM(der []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

// parseSingleCertPEM parses exactly one certificate from PEM bytes.
func parseSingleCertPEM(data []byte) (*x509.Certificate, []byte, error) {
	var (
		cert *x509.Certificate
		der  []byte
	)
	rest := data
	for {
		block, r := pem.Decode(rest)
		if block == nil {
			break
		}
		rest = r
		if block.Type != "CERTIFICATE" {
			return nil, nil, protocol.NewError(protocol.CodeTLSCertInvalid, "unexpected PEM block %q", block.Type)
		}
		if cert != nil {
			return nil, nil, protocol.NewError(protocol.CodeTLSCertInvalid, "more than one certificate in message")
		}
		parsed, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, nil, protocol.NewError(protocol.CodeTLSCertInvalid, "parse certificate: %v", err)
		}
		cert, der = parsed, block.Bytes
	}
	if cert == nil {
		return nil, nil, protocol.NewError(protocol.CodeTLSCertInvalid, "no certificate in message")
	}
	if len(rest) != 0 && len(bytesTrimSpace(rest)) != 0 {
		return nil, nil, protocol.NewError(protocol.CodeTLSCertInvalid, "unexpected data after certificate")
	}
	return cert, der, nil
}

// bytesTrimSpace trims ASCII whitespace without importing bytes elsewhere.
func bytesTrimSpace(b []byte) []byte {
	for len(b) > 0 && (b[0] == ' ' || b[0] == '\n' || b[0] == '\r' || b[0] == '\t') {
		b = b[1:]
	}
	for len(b) > 0 {
		c := b[len(b)-1]
		if c != ' ' && c != '\n' && c != '\r' && c != '\t' {
			break
		}
		b = b[:len(b)-1]
	}
	return b
}

// pinOf returns the SHA-256 of a certificate DER.
func pinOf(der []byte) [32]byte { return sha256.Sum256(der) }

// verifyPeerCert checks the structural expectations an ephemeral peer
// certificate must satisfy. Standard TLS verification also enforces EKU and
// validity; this gives an earlier, clearer error and rejects a mismatched
// role outright.
func verifyPeerCert(cert *x509.Certificate, role certRole, now time.Time) error {
	if cert == nil {
		return protocol.NewError(protocol.CodeTLSCertInvalid, "peer certificate is missing")
	}
	want := x509.ExtKeyUsageServerAuth
	if role == roleClient {
		want = x509.ExtKeyUsageClientAuth
	}
	okEKU := false
	for _, u := range cert.ExtKeyUsage {
		if u == want {
			okEKU = true
			break
		}
	}
	if !okEKU {
		return protocol.NewError(protocol.CodeTLSCertInvalid, "peer certificate has the wrong extended key usage")
	}
	if now.Add(certClockSkew).Before(cert.NotBefore) {
		return protocol.NewError(protocol.CodeTLSCertInvalid, "peer certificate is not yet valid")
	}
	if now.Add(-certClockSkew).After(cert.NotAfter) {
		return protocol.NewError(protocol.CodeTLSCertInvalid, "peer certificate has expired")
	}
	if !cert.BasicConstraintsValid || cert.IsCA {
		return protocol.NewError(protocol.CodeTLSCertInvalid, "peer certificate must not be a CA")
	}
	return nil
}

// certPool returns a pool containing exactly one trust anchor.
func certPool(cert *x509.Certificate) *x509.CertPool {
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return pool
}

// verifyPinCallback returns a VerifyConnection callback that enforces the
// exact peer leaf DER pin. Chain, EKU, SAN, and validity are enforced by the
// standard verifier through RootCAs/ClientCAs and ServerName.
func verifyPinCallback(expected [32]byte, code string) func(tls.ConnectionState) error {
	return func(cs tls.ConnectionState) error {
		if len(cs.PeerCertificates) == 0 {
			return protocol.NewError(code, "peer sent no certificate")
		}
		got := pinOf(cs.PeerCertificates[0].Raw)
		if got != expected {
			return protocol.NewError(code, "peer certificate pin does not match this run")
		}
		return nil
	}
}

// serverTLSConfig builds the server-side mTLS configuration pinned to the
// client certificate exchanged during bootstrap. Session tickets are off;
// the QUIC listener uses this as is (one connection per run, no 0-RTT). The
// TCP listener opts into resumption through resumableServerTLSConfig.
//
// Pinning is enforced in VerifyConnection, never in VerifyPeerCertificate.
// crypto/tls calls VerifyPeerCertificate only when a certificate message is
// processed, so it is skipped on a resumed handshake; VerifyConnection runs
// on every handshake, resumed or not (see resumableServerTLSConfig).
func serverTLSConfig(server *certPair, clientCert *x509.Certificate, protos []string) *tls.Config {
	return &tls.Config{
		MinVersion:             tls.VersionTLS13,
		MaxVersion:             tls.VersionTLS13,
		Certificates:           []tls.Certificate{server.tlsCertificate()},
		ClientAuth:             tls.RequireAndVerifyClientCert,
		ClientCAs:              certPool(clientCert),
		NextProtos:             protos,
		SessionTicketsDisabled: true,
		VerifyConnection:       verifyPinCallback(pinOf(clientCert.Raw), protocol.CodeTLSPeerMismatch),
	}
}

// quicListenerTLSConfig is the QUIC listener's TLS configuration: plain
// serverTLSConfig, so no session tickets. A QUIC ticket could carry 0-RTT
// (crypto/tls only supports early data for QUIC), and the run's single
// QUIC connection gains nothing from resumption. TestQUICListenerIssuesNoTickets
// checks this against the real listener.
func quicListenerTLSConfig(server *certPair, clientCert *x509.Certificate, protos []string) *tls.Config {
	return serverTLSConfig(server, clientCert, protos)
}

// resumableServerTLSConfig is serverTLSConfig with TLS 1.3 PSK session
// resumption enabled, for the TCP data plane where every SFTP stream, exec
// channel, and RPC connection is its own TLS connection. Resumption skips the
// certificate messages and both signatures; it does not save a round trip
// (TLS 1.3 full and PSK handshakes are both 1-RTT and 0-RTT stays off).
//
// Security analysis (verified against crypto/tls in Go 1.26):
//
//   - Client identity. A PSK handshake does not resend the client
//     certificate. The server restores the certificate chain stored in the
//     ticket (checkForResumption sets c.peerCertificates and
//     c.verifiedChains from the SessionState) and, before accepting the
//     ticket, re-checks it against this Config: ClientAuth requires a
//     certificate, the leaf must not be past NotAfter, and the stored chain
//     must still verify against ClientCAs with ClientAuth EKU. Then
//     readClientCertificate calls VerifyConnection even though
//     requestClientCert() is false for PSK, so the exact DER pin check below
//     still sees the original leaf. A ticket can only ever contain the pinned
//     client certificate, because only that certificate completes a full
//     handshake against this Config.
//   - Proof of possession. Accepting a ticket requires a valid PSK binder,
//     an HMAC keyed by the resumption secret from the original
//     authenticated handshake. A copied ticket without that secret fails
//     with "invalid PSK binder". The secret lives only in the client's
//     in-memory session cache for this run, next to the private key.
//   - Ticket keys. No SessionTicketKey or SetSessionTicketKeys is used, so
//     crypto/tls generates random 32-byte keys from crypto/rand on first use,
//     keeps them in this Config's memory only, and rotates them daily. They
//     are never written anywhere. Every catsyncd run builds a new Config, so
//     a ticket from another run or another catsyncd process does not decrypt
//     and the handshake falls back to a full, pinned handshake.
//   - Lifetime. Tickets are bounded by the one-shot process lifetime, by
//     maxSessionTicketLifetime (7 days), and by the client leaf NotAfter
//     (the run's certificate TTL) on the server and the server leaf NotAfter
//     on the client.
//   - 0-RTT. crypto/tls only offers or accepts early data for QUIC
//     (session.EarlyData requires c.quic != nil); TLS over TCP never sends
//     or accepts 0-RTT data, so there is no replayable early data.
//   - Forward secrecy. The Go client offers only psk_dhe_ke, so every
//     resumed connection still runs a fresh ECDHE exchange.
func resumableServerTLSConfig(server *certPair, clientCert *x509.Certificate, protos []string) *tls.Config {
	cfg := serverTLSConfig(server, clientCert, protos)
	cfg.SessionTicketsDisabled = false
	return cfg
}

// clientSessionCacheSize bounds the per-run client session cache. Every
// data connection uses the same ServerName, so in practice one entry is used.
const clientSessionCacheSize = 4

// newClientSessionCache returns a TLS 1.3 session cache for one Client. It
// is in memory only, shared by that Client's TCP dials (HTTP, SFTP, exec)
// and never by another Client, so a run can only resume sessions it
// authenticated itself. On resumption the client still runs VerifyConnection
// (readServerCertificate calls it when usingPSK), and loadSession refuses
// cached sessions whose server leaf has expired or whose stored chain no
// longer verifies against RootCAs, so the server pin is enforced as well.
func newClientSessionCache() tls.ClientSessionCache {
	return tls.NewLRUClientSessionCache(clientSessionCacheSize)
}

// clientTLSConfig builds the client-side mTLS configuration pinned to the
// server certificate received during bootstrap. It has no session cache;
// the TCP client installs a per-run cache with newClientSessionCache.
func clientTLSConfig(client *certPair, serverCert *x509.Certificate, protos []string) *tls.Config {
	return &tls.Config{
		MinVersion:         tls.VersionTLS13,
		MaxVersion:         tls.VersionTLS13,
		Certificates:       []tls.Certificate{client.tlsCertificate()},
		RootCAs:            certPool(serverCert),
		ServerName:         ServerName,
		NextProtos:         protos,
		ClientSessionCache: nil,
		VerifyConnection:   verifyPinCallback(pinOf(serverCert.Raw), protocol.CodeTLSPeerMismatch),
	}
}
