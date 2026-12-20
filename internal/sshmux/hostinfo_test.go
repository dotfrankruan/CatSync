package sshmux

import (
	"strings"
	"testing"
)

func TestParseHostInfo(t *testing.T) {
	got := parseHostInfo(strings.NewReader("user frank\nhostname ca-yul-4.ngf.plus\nport 2222\nproxyjump none\nproxycommand none\n"))
	if got.HostName != "ca-yul-4.ngf.plus" || got.ProxyJump != "" || got.ProxyCommand != "" {
		t.Fatalf("HostInfo = %+v", got)
	}
	got = parseHostInfo(strings.NewReader("hostname internal.example\nproxyjump bastion\nproxycommand ssh -W %h:%p jump\n"))
	if got.HostName != "internal.example" || got.ProxyJump != "bastion" || got.ProxyCommand == "" {
		t.Fatalf("proxied HostInfo = %+v", got)
	}
}
