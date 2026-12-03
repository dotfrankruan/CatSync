package daemon

import (
	"bytes"
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/dotfrankruan/CatSync/internal/daemon/protocol"
)

// Every TCP RPC route needs an explicit replay decision, and every decision
// must name a real route. The source scan also catches a "/v1/..." path
// added anywhere in the package (a client call, the QUIC dispatcher, or a
// route registered outside httpRoutes) without a decision.
func TestRPCReplayPolicyCoversEveryRoute(t *testing.T) {
	s := &server{}
	registered := map[string]bool{}
	for _, r := range s.httpRoutes() {
		registered[r.path] = true
		d, ok := rpcReplayPolicy[r.path]
		if !ok {
			t.Errorf("route %s has no replay decision in rpcReplayPolicy; add it as replayable (with why a double execution is safe) or as not replayable", r.path)
			continue
		}
		if strings.TrimSpace(d.reason) == "" {
			t.Errorf("route %s: replay decision has no reason", r.path)
		}
	}
	for p := range rpcReplayPolicy {
		if !registered[p] {
			t.Errorf("rpcReplayPolicy lists %s, which is not a registered route", p)
		}
	}

	fset := token.NewFileSet()
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string][]string{}
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(f, func(n ast.Node) bool {
			lit, ok := n.(*ast.BasicLit)
			if !ok || lit.Kind != token.STRING {
				return true
			}
			v, err := strconv.Unquote(lit.Value)
			if err != nil || !strings.HasPrefix(v, "/v1/") {
				return true
			}
			seen[v] = append(seen[v], fset.Position(lit.Pos()).String())
			return true
		})
	}
	if len(seen) == 0 {
		t.Fatal("source scan found no /v1/ paths; the scan is broken")
	}
	var paths []string
	for p := range seen {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	for _, p := range paths {
		if !registered[p] {
			t.Errorf("%s (at %v) is not registered in httpRoutes", p, seen[p])
		}
		if _, ok := rpcReplayPolicy[p]; !ok {
			t.Errorf("%s (at %v) has no replay decision", p, seen[p])
		}
	}
}

// A path without a decision, or with a deny decision, is not marked.
func TestMarkReplayableDefaultsToNotReplayable(t *testing.T) {
	cases := map[string]bool{"/v1/stat": true, "/v1/added-later": false, "": false}
	saved, had := rpcReplayPolicy["/v1/denied-for-test"]
	rpcReplayPolicy["/v1/denied-for-test"] = rpcReplayDecision{false, "test"}
	t.Cleanup(func() {
		if had {
			rpcReplayPolicy["/v1/denied-for-test"] = saved
		} else {
			delete(rpcReplayPolicy, "/v1/denied-for-test")
		}
	})
	cases["/v1/denied-for-test"] = false
	for path, want := range cases {
		req, err := http.NewRequest(http.MethodPost, "http://x"+path, strings.NewReader("{}"))
		if err != nil {
			t.Fatal(err)
		}
		markReplayable(req, path)
		if _, got := req.Header[idempotencyKeyHeader]; got != want {
			t.Errorf("markReplayable(%q) marked=%v, want %v", path, got, want)
		}
	}
}

// replayHarness serves the real RPC handlers over plain HTTP (the TLS layer
// is irrelevant to net/http's retry logic) and injects keep-alive faults.
type replayHarness struct {
	t    *testing.T
	srv  *server
	ts   *httptest.Server
	c    *Client
	wire *lockedBuffer

	mu sync.Mutex
	// perConn counts requests per client connection.
	perConn map[string]int
	// attempts counts handler entries per path.
	attempts map[string]int
	// sawMarker records paths whose server-side request carried the marker.
	sawMarker []string
	// fault decides what to do with the n-th request on its connection.
	fault func(path string, nOnConn int) faultAction
}

type faultAction int

const (
	faultNone faultAction = iota
	// faultRunThenDrop runs the handler to completion into a discarded
	// response, then closes the connection without answering: the
	// "request fully written, handler ran, response lost" case.
	faultRunThenDrop
	// faultAbortAfterFirstFlush lets the real handler write until its
	// first Flush, then aborts the connection mid-stream.
	faultAbortAfterFirstFlush
)

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// wireConn records every byte the client writes.
type wireConn struct {
	net.Conn
	wire *lockedBuffer
}

func (w *wireConn) Write(p []byte) (int, error) {
	w.wire.Write(p)
	return w.Conn.Write(p)
}

type abortAfterFlush struct{ http.ResponseWriter }

func (a abortAfterFlush) Flush() {
	if f, ok := a.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
	panic(http.ErrAbortHandler)
}

func newReplayHarness(t *testing.T) *replayHarness {
	t.Helper()
	cfg := ServerConfig{DetachOnHandoff: true}
	cfg.applyDefaults()
	h := &replayHarness{
		t:        t,
		srv:      &server{cfg: cfg, sessionID: "sid", shutdownReq: make(chan bool, 1)},
		wire:     &lockedBuffer{},
		perConn:  map[string]int{},
		attempts: map[string]int{},
		fault:    func(string, int) faultAction { return faultNone },
	}
	inner := h.srv.httpHandler()
	h.ts = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.mu.Lock()
		h.perConn[r.RemoteAddr]++
		n := h.perConn[r.RemoteAddr]
		h.attempts[r.URL.Path]++
		if _, ok := r.Header[idempotencyKeyHeader]; ok {
			h.sawMarker = append(h.sawMarker, r.URL.Path)
		}
		action := h.fault(r.URL.Path, n)
		h.mu.Unlock()
		switch action {
		case faultRunThenDrop:
			inner.ServeHTTP(httptest.NewRecorder(), r)
			conn, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Errorf("hijack: %v", err)
				return
			}
			_ = conn.Close()
		case faultAbortAfterFirstFlush:
			inner.ServeHTTP(abortAfterFlush{w}, r)
		default:
			inner.ServeHTTP(w, r)
		}
	}))
	t.Cleanup(h.ts.Close)
	host := strings.TrimPrefix(h.ts.URL, "http://")
	h.c = &Client{dialAddr: host, http: newRPCHTTPClient(func(ctx context.Context) (net.Conn, error) {
		var d net.Dialer
		conn, err := d.DialContext(ctx, "tcp", host)
		if err != nil {
			return nil, err
		}
		return &wireConn{Conn: conn, wire: h.wire}, nil
	})}
	h.c.ready.SessionID = "sid"
	t.Cleanup(h.c.http.CloseIdleConnections)
	return h
}

func (h *replayHarness) attemptsFor(path string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.attempts[path]
}

// replayRoute is one call per registered route, in a lifecycle-valid order
// (handoff before heartbeat, bye last).
type replayRoute struct {
	path string
	call func(ctx context.Context, c *Client) error
}

func replayRoutes(t *testing.T) []replayRoute {
	root := t.TempDir()
	file := filepath.Join(root, "f.txt")
	if err := os.WriteFile(file, []byte("payload"), 0o644); err != nil {
		t.Fatal(err)
	}
	mode := uint32(0o600)
	const mtime = int64(1_600_000_000_123_456_789)
	lifecycle := func(path string, req any, want string) func(context.Context, *Client) error {
		return func(ctx context.Context, c *Client) error {
			var out protocol.LifecycleResponse
			if err := c.post(ctx, path, req, &out); err != nil {
				return err
			}
			if out.State != want {
				t.Errorf("%s state = %q, want %q", path, out.State, want)
			}
			return nil
		}
	}
	return []replayRoute{
		{"/v1/stat", func(ctx context.Context, c *Client) error { _, err := c.Stat(ctx, file); return err }},
		{"/v1/samefile", func(ctx context.Context, c *Client) error {
			same, err := c.SameFile(ctx, file, file)
			if err == nil && !same {
				t.Error("samefile = false")
			}
			return err
		}},
		{"/v1/mkdir", func(ctx context.Context, c *Client) error {
			n, err := c.Mkdir(ctx, []string{filepath.Join(root, "d", "e")})
			if err == nil && n != 1 {
				t.Errorf("mkdir created = %d, want 1 on a replay too", n)
			}
			return err
		}},
		{"/v1/metadata", func(ctx context.Context, c *Client) error {
			if err := c.Metadata(ctx, file, mode, mtime); err != nil {
				return err
			}
			st, err := os.Stat(file)
			if err != nil {
				return err
			}
			if st.Mode().Perm() != os.FileMode(mode) || st.ModTime().UnixNano() != mtime {
				t.Errorf("metadata after replay: mode %v mtime %d", st.Mode().Perm(), st.ModTime().UnixNano())
			}
			return nil
		}},
		{"/v1/hash", func(ctx context.Context, c *Client) error {
			hs, err := c.Hash(ctx, []string{file})
			if err == nil && len(hs) != 1 {
				t.Errorf("hash records = %d", len(hs))
			}
			return err
		}},
		{"/v1/manifest", func(ctx context.Context, c *Client) error {
			m, err := c.Manifest(ctx, protocol.ModeSourceTree, root)
			if err == nil && len(m.Entries) != 1 {
				t.Errorf("manifest entries = %d, want 1", len(m.Entries))
			}
			return err
		}},
		{"/v1/handoff", lifecycle("/v1/handoff", protocol.HandoffRequest{SessionID: "sid"}, "detached")},
		{"/v1/heartbeat", lifecycle("/v1/heartbeat", protocol.HeartbeatRequest{SessionID: "sid"}, "active")},
		{"/v1/bye", lifecycle("/v1/bye", protocol.ByeRequest{SessionID: "sid"}, "draining")},
	}
}

// The keep-alive race in its worst form: the request was fully written to a
// reused connection, the server ran the handler, and the connection closed
// before the response. net/http replays only marked routes, so each
// replayable route runs twice and must still give the right answer.
func TestRPCReplaysEveryAllowedRouteAfterExecution(t *testing.T) {
	h := newReplayHarness(t)
	dropped := map[string]bool{}
	h.fault = func(path string, n int) faultAction {
		if n >= 2 && path != "/v1/warmup" && !dropped[path] {
			dropped[path] = true
			return faultRunThenDrop
		}
		return faultNone
	}
	ctx := context.Background()
	// Warm one connection so the first route lands on a reused one. After
	// each drop the replay opens a fresh connection, which the next route
	// then reuses.
	if _, err := h.c.Stat(ctx, "/"); err != nil {
		t.Fatal(err)
	}
	routes := replayRoutes(t)
	covered := map[string]bool{}
	for _, r := range routes {
		covered[r.path] = true
		before := h.attemptsFor(r.path)
		if err := r.call(ctx, h.c); err != nil {
			t.Fatalf("%s after a lost response: %v", r.path, err)
		}
		if got := h.attemptsFor(r.path) - before; got != 2 {
			t.Errorf("%s ran %d times, want 2 (executed, response lost, replayed)", r.path, got)
		}
	}
	for p, d := range rpcReplayPolicy {
		if d.replayable && !covered[p] {
			t.Errorf("replayable route %s has no case in replayRoutes", p)
		}
	}
	select {
	case <-h.srv.shutdownReq:
	default:
		t.Error("bye did not queue a shutdown")
	}
}

// A route without a replay decision is not retried: the call fails with
// CONTROL_CHANNEL_LOST and the handler ran exactly once.
func TestRPCUnlistedRouteIsNotReplayed(t *testing.T) {
	h := newReplayHarness(t)
	const path = "/v1/not-in-policy"
	h.fault = func(p string, n int) faultAction {
		if p == path {
			return faultRunThenDrop
		}
		return faultNone
	}
	ctx := context.Background()
	if _, err := h.c.Stat(ctx, "/"); err != nil {
		t.Fatal(err)
	}
	err := h.c.post(ctx, path, struct{}{}, nil)
	if err == nil || !strings.Contains(err.Error(), protocol.CodeControlChannelLost) {
		t.Fatalf("post %s = %v, want %s", path, err, protocol.CodeControlChannelLost)
	}
	if n := h.attemptsFor(path); n != 1 {
		t.Errorf("%s ran %d times, want 1 (no replay)", path, n)
	}
}

// net/http does not retry on a connection that was never reused, but the
// server can close one before its first request (MaxConns eviction of an
// unused pooled connection). doRPC replays a replayable route once in that
// case, and never an unlisted one.
func TestRPCReplaysOnceOnUnreusedConnection(t *testing.T) {
	h := newReplayHarness(t)
	const unlisted = "/v1/not-in-policy"
	h.fault = func(path string, n int) faultAction {
		// fault runs under h.mu, after h.attempts counted this request.
		firstStat := path == "/v1/stat" && h.attempts[path] == 1
		if n == 1 && (firstStat || path == unlisted) {
			return faultRunThenDrop
		}
		return faultNone
	}
	ctx := context.Background()
	if _, err := h.c.Stat(ctx, "/"); err != nil {
		t.Fatalf("stat after its fresh connection closed: %v", err)
	}
	if n := h.attemptsFor("/v1/stat"); n != 2 {
		t.Errorf("stat ran %d times, want 2 (dropped on a fresh connection, replayed once)", n)
	}
	h.c.http.CloseIdleConnections()
	err := h.c.post(ctx, unlisted, struct{}{}, nil)
	if err == nil || !strings.Contains(err.Error(), protocol.CodeControlChannelLost) {
		t.Fatalf("post %s = %v, want %s", unlisted, err, protocol.CodeControlChannelLost)
	}
	if n := h.attemptsFor(unlisted); n != 1 {
		t.Errorf("%s ran %d times, want 1 (no replay)", unlisted, n)
	}
}

// doRPC replays at most once: a second close before the response is an
// error, so a server that hangs up on every request cannot cause a loop.
func TestRPCReplayOnUnreusedConnectionIsBounded(t *testing.T) {
	h := newReplayHarness(t)
	h.fault = func(path string, n int) faultAction {
		if path == "/v1/stat" {
			return faultRunThenDrop
		}
		return faultNone
	}
	_, err := h.c.Stat(context.Background(), "/")
	if err == nil || !strings.Contains(err.Error(), protocol.CodeControlChannelLost) {
		t.Fatalf("stat = %v, want %s", err, protocol.CodeControlChannelLost)
	}
	if n := h.attemptsFor("/v1/stat"); n != 2 {
		t.Errorf("stat ran %d times, want 2 (one replay, then the error)", n)
	}
}

// Streaming RPCs replay only before the first response byte. Once a record
// has arrived, a cut stream is an error, never a silent restart.
func TestStreamingRPCNotReplayedAfterFirstRecord(t *testing.T) {
	h := newReplayHarness(t)
	h.fault = func(p string, n int) faultAction {
		if p == "/v1/manifest" {
			return faultAbortAfterFirstFlush
		}
		return faultNone
	}
	root := t.TempDir()
	writeTestFile(t, filepath.Join(root, "a.txt"))
	ctx := context.Background()
	if _, err := h.c.Stat(ctx, "/"); err != nil {
		t.Fatal(err)
	}
	_, err := h.c.Manifest(ctx, protocol.ModeSourceTree, root)
	if err == nil {
		t.Fatal("manifest cut after its first record succeeded")
	}
	if !strings.Contains(err.Error(), protocol.CodeControlChannelLost) && !strings.Contains(err.Error(), protocol.CodeManifestIncomplete) {
		t.Errorf("manifest error = %v, want CONTROL_CHANNEL_LOST or MANIFEST_INCOMPLETE", err)
	}
	if n := h.attemptsFor("/v1/manifest"); n != 1 {
		t.Errorf("manifest ran %d times, want 1 (no replay after the first byte)", n)
	}
}

// The replay marker is a zero-length header: net/http must never put it on
// the wire, on first attempts or replays.
func TestRPCReplayMarkerNeverOnWire(t *testing.T) {
	h := newReplayHarness(t)
	dropped := map[string]bool{}
	h.fault = func(path string, n int) faultAction {
		if n >= 2 && !dropped[path] {
			dropped[path] = true
			return faultRunThenDrop
		}
		return faultNone
	}
	ctx := context.Background()
	if _, err := h.c.Stat(ctx, "/"); err != nil {
		t.Fatal(err)
	}
	for _, r := range replayRoutes(t) {
		if err := r.call(ctx, h.c); err != nil {
			t.Fatalf("%s: %v", r.path, err)
		}
	}
	h.mu.Lock()
	saw := append([]string(nil), h.sawMarker...)
	h.mu.Unlock()
	if len(saw) != 0 {
		t.Errorf("server saw the %s header on %v", idempotencyKeyHeader, saw)
	}
	wire := strings.ToLower(h.wire.String())
	if !strings.Contains(wire, "post /v1/bye") {
		t.Fatal("wire capture is missing requests")
	}
	if strings.Contains(wire, "idempotency") {
		t.Errorf("the replay marker reached the wire:\n%s", h.wire.String())
	}
}

func writeTestFile(t *testing.T, path string) {
	t.Helper()
	if err := os.WriteFile(path, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
}
