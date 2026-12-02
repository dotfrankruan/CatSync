//go:build !unix

package sshmux

import (
	"context"
	"time"

	"github.com/dotfrankruan/CatSync/internal/process"
)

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

// Usable reports false.
func (m *Master) Usable() bool { return false }

// Run executes spec unchanged.
func (m *Master) Run(ctx context.Context, spec process.Spec) error { return process.Run(ctx, spec) }

// RunGated executes spec unchanged inside direct (every command connects
// directly on this platform); a nil direct runs it as is.
func (m *Master) RunGated(ctx context.Context, spec process.Spec, direct func(ctx context.Context, run func() error) error) error {
	if direct == nil {
		return process.Run(ctx, spec)
	}
	return direct(ctx, func() error { return process.Run(ctx, spec) })
}

// Close is a no-op.
func (m *Master) Close(ctx context.Context) error { return nil }

// EmergencyTimeout matches the Unix value; no master exists here.
const EmergencyTimeout = 2 * time.Second

// CloseAllNow is a no-op: no master is ever started on this platform.
func CloseAllNow(timeout time.Duration) {}
