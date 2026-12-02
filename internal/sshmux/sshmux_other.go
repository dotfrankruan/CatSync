//go:build !unix

package sshmux

import "context"

// Supported reports false: Windows OpenSSH does not implement ControlMaster,
// so CatSync never adds multiplexing options there.
func Supported() bool { return false }

// Master is never created on this platform.
type Master struct{}

// Start always fails with ErrUnsupported.
func Start(ctx context.Context, cfg Config) (*Master, error) { return nil, ErrUnsupported }

// Dir returns "".
func (m *Master) Dir() string { return "" }

// SocketPath returns "".
func (m *Master) SocketPath() string { return "" }

// ClientOptions returns nil.
func (m *Master) ClientOptions() []string { return nil }

// Serves reports false.
func (m *Master) Serves(user, host string) bool { return false }

// Close is a no-op.
func (m *Master) Close(ctx context.Context) error { return nil }
