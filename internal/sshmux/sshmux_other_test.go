//go:build !unix

package sshmux

import (
	"context"
	"errors"
	"testing"
)

// TestUnsupportedPlatform pins the Windows behavior: no master, no options.
func TestUnsupportedPlatform(t *testing.T) {
	if Supported() {
		t.Fatal("Supported() = true on a platform without ControlMaster")
	}
	if got := StreamOptions(ModeAuto); got != nil {
		t.Errorf("StreamOptions(auto) = %v, want nil", got)
	}
	m, err := Start(context.Background(), Config{Host: "h"})
	if !errors.Is(err, ErrUnsupported) || m != nil {
		t.Errorf("Start = %v, %v; want nil, ErrUnsupported", m, err)
	}
	var nilMaster *Master
	if nilMaster.Serves("", "h") || nilMaster.ClientOptions() != nil {
		t.Error("nil master must serve nothing")
	}
}
