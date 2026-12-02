package sshmux

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestValidMode(t *testing.T) {
	for _, ok := range []string{"auto", "off"} {
		if !ValidMode(ok) {
			t.Errorf("ValidMode(%q) = false", ok)
		}
	}
	for _, bad := range []string{"", "on", "yes", "AUTO", "no"} {
		if ValidMode(bad) {
			t.Errorf("ValidMode(%q) = true", bad)
		}
	}
}

func TestStreamOptions(t *testing.T) {
	if got := StreamOptions(ModeOff); got != nil {
		t.Errorf("StreamOptions(off) = %v, want nil", got)
	}
	got := StreamOptions(ModeAuto)
	if !Supported() {
		if got != nil {
			t.Errorf("StreamOptions(auto) on an unsupported platform = %v, want nil", got)
		}
		return
	}
	want := []string{"-o", "ControlMaster=no", "-o", "ControlPath=none"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("StreamOptions(auto) = %v, want %v", got, want)
	}
	for _, tok := range got {
		if strings.ContainsAny(tok, " \t\n") {
			t.Errorf("stream option %q contains whitespace; rsync -e splitting would break it", tok)
		}
	}
}

func TestCommandShapes(t *testing.T) {
	sock := "/tmp/catsync-1/m"
	cases := []struct {
		name       string
		cfg        Config
		master     []string
		exit       []string
		clientOpts []string
	}{
		{
			name: "plain",
			cfg:  Config{Host: "h"},
			master: []string{"-o", "ControlMaster=yes", "-o", "ControlPath=" + sock, "-o", "ControlPersist=60",
				"-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=3", "-N", "-f", "h"},
			exit: []string{"-o", "ControlPath=" + sock, "-O", "exit", "h"},
		},
		{
			name: "ipv6 port user",
			cfg:  Config{User: "u", Host: "2001:db8::1", Port: 2222, IPv6: true, Persist: 90 * time.Second, ConnectTimeout: 30},
			master: []string{"-6", "-p", "2222", "-o", "ControlMaster=yes", "-o", "ControlPath=" + sock, "-o", "ControlPersist=90",
				"-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=3", "-o", "ConnectTimeout=30", "-N", "-f", "u@2001:db8::1"},
			exit: []string{"-6", "-p", "2222", "-o", "ControlPath=" + sock, "-O", "exit", "u@2001:db8::1"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.cfg.masterArgs(sock); !reflect.DeepEqual(got, tc.master) {
				t.Errorf("masterArgs = %v\nwant %v", got, tc.master)
			}
			if got := tc.cfg.exitArgs(sock); !reflect.DeepEqual(got, tc.exit) {
				t.Errorf("exitArgs = %v\nwant %v", got, tc.exit)
			}
		})
	}
	if got, want := clientOptions(sock), []string{"-o", "ControlMaster=no", "-o", "ControlPath=" + sock}; !reflect.DeepEqual(got, want) {
		t.Errorf("clientOptions = %v, want %v", got, want)
	}
}

func TestValidControlPath(t *testing.T) {
	if err := validControlPath("/tmp/catsync-123456/m"); err != nil {
		t.Errorf("short path rejected: %v", err)
	}
	long := "/" + strings.Repeat("a", maxControlPath)
	if err := validControlPath(long); err == nil {
		t.Errorf("path of %d bytes accepted", len(long))
	}
	for _, bad := range []string{"/tmp/a%h/m", "/tmp/a b/m", "~/m", "rel/m", "/tmp/a\n/m"} {
		if err := validControlPath(bad); err == nil {
			t.Errorf("validControlPath(%q) accepted", bad)
		}
	}
}

func TestConfigValidate(t *testing.T) {
	for _, bad := range []Config{
		{},
		{Host: "-oProxyCommand=x"},
		{Host: "h", User: "-l"},
		{Host: "h", Port: 70000},
		{Host: "h\x00"},
		{Host: "h", Program: "s\x00sh"},
	} {
		if err := bad.validate(); err == nil {
			t.Errorf("validate(%+v) = nil, want an error", bad)
		}
	}
	if err := (Config{Host: "h", Port: 22}).validate(); err != nil {
		t.Errorf("valid config rejected: %v", err)
	}
}
