package sshmux

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/dotfrankruan/CatSync/internal/process"
)

// probeTimeout bounds "ssh -G". It never connects, but ssh_config "Match
// exec" commands run during it.
const probeTimeout = 5 * time.Second

// probeOutputLimit bounds the ssh -G output kept; a full dump is a few KiB.
const probeOutputLimit = 256 << 10

// Settings are the effective ssh_config values CatSync's connection sharing
// depends on, as "ssh -G" prints them for the endpoint.
type Settings struct {
	// ControlMaster is the effective ControlMaster ("false", "true",
	// "auto", "ask", "autoask").
	ControlMaster string
	// ControlPath is the effective ControlPath; empty when ssh_config sets
	// none (ssh -G omits it then).
	ControlPath string
	// ConnectTimeout is the effective ConnectTimeout in seconds, or
	// "none" when unset.
	ConnectTimeout string
}

// HostInfo is the effective destination address OpenSSH resolves for an
// endpoint. CatSync's data plane dials the daemon directly, outside the SSH
// transport, so an ssh_config alias must be resolved to its real HostName.
type HostInfo struct {
	HostName     string
	ProxyJump    string
	ProxyCommand string
}

// UserMaster reports whether ssh_config gives this host a ControlPath,
// so plain ssh commands would use (or, with ControlMaster yes/auto,
// create) the user's own master. ControlMaster=no with a ControlPath
// still means "use a master the user started by hand", so the ControlPath
// alone decides.
func (s Settings) UserMaster() bool {
	return s.ControlPath != "" && !strings.EqualFold(s.ControlPath, "none")
}

// HasConnectTimeout reports whether ssh_config sets ConnectTimeout.
func (s Settings) HasConnectTimeout() bool {
	return s.ConnectTimeout != "" && !strings.EqualFold(s.ConnectTimeout, "none")
}

// probeArgs is the argv (after the program) of the configuration dump.
func (c Config) probeArgs() []string {
	return append(c.leadingArgs(), "-G", c.who())
}

// Probe runs "ssh [-6] [-p N] -G [user@]host", which prints the effective
// client configuration without connecting, and returns the settings
// connection sharing depends on. An error means the program is not an
// OpenSSH that understands -G (6.8 or later), or ssh_config is broken;
// callers then add no multiplexing options at all.
func Probe(ctx context.Context, cfg Config) (Settings, error) {
	out, err := dump(ctx, cfg)
	if err != nil {
		return Settings{}, err
	}
	s, ok := parseSettings(strings.NewReader(out))
	if !ok {
		return Settings{}, errors.New("ssh -G printed no controlmaster setting; the ssh program does not look like OpenSSH")
	}
	return s, nil
}

// ResolveHost runs ssh -G and returns the effective HostName (and any proxy
// directive) for cfg. It never connects. A command-line -p/endpoint and
// ssh_config are applied by OpenSSH exactly as they will be for the bootstrap.
func ResolveHost(ctx context.Context, cfg Config) (HostInfo, error) {
	out, err := dump(ctx, cfg)
	if err != nil {
		return HostInfo{}, err
	}
	return parseHostInfo(strings.NewReader(out)), nil
}

func dump(ctx context.Context, cfg Config) (string, error) {
	if err := cfg.validate(); err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	var stdout limitedBuffer
	stdout.limit = probeOutputLimit
	var stderr limitedBuffer
	stderr.limit = 4 << 10
	if err := process.Run(ctx, process.Spec{
		Name: cfg.program(), Args: cfg.probeArgs(), Env: cfg.Env,
		Stdout: &stdout, Stderr: &stderr, GracePeriod: time.Second,
	}); err != nil {
		return "", fmt.Errorf("ssh -G: %w%s", err, firstLineSuffix(stderr.String()))
	}
	return stdout.String(), nil
}

// parseHostInfo extracts the first effective hostname and proxy directives
// from ssh -G output. A directive absent from the dump stays empty; OpenSSH
// prints "none" for unset proxy settings.
func parseHostInfo(r io.Reader) HostInfo {
	var info HostInfo
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 4096), 64<<10)
	for sc.Scan() {
		key, val, ok := strings.Cut(strings.TrimSpace(sc.Text()), " ")
		if !ok {
			continue
		}
		val = strings.TrimSpace(val)
		if strings.EqualFold(val, "none") {
			val = ""
		}
		switch strings.ToLower(key) {
		case "hostname":
			if info.HostName == "" {
				info.HostName = val
			}
		case "proxyjump":
			if info.ProxyJump == "" {
				info.ProxyJump = val
			}
		case "proxycommand":
			if info.ProxyCommand == "" {
				info.ProxyCommand = val
			}
		}
	}
	return info
}

// parseSettings reads "key value" lines. ok reports whether the dump
// named controlmaster, which every OpenSSH -G dump does.
func parseSettings(r io.Reader) (s Settings, ok bool) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 4096), 64<<10)
	for sc.Scan() {
		key, val, found := strings.Cut(strings.TrimSpace(sc.Text()), " ")
		if !found {
			continue
		}
		val = strings.TrimSpace(val)
		switch strings.ToLower(key) {
		case "controlmaster":
			s.ControlMaster = val
			ok = true
		case "controlpath":
			s.ControlPath = val
		case "connecttimeout":
			s.ConnectTimeout = val
		}
	}
	return s, ok
}

// limitedBuffer keeps the first limit bytes written and drops the rest.
type limitedBuffer struct {
	b     strings.Builder
	limit int
}

func (l *limitedBuffer) Write(p []byte) (int, error) {
	if room := l.limit - l.b.Len(); room > 0 {
		if len(p) > room {
			l.b.Write(p[:room])
		} else {
			l.b.Write(p)
		}
	}
	return len(p), nil
}

func (l *limitedBuffer) String() string { return l.b.String() }
