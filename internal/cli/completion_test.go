package cli

import (
	"bytes"
	"strings"
	"testing"
)

func TestCompletionScripts(t *testing.T) {
	for _, shell := range []string{"bash", "zsh", "fish"} {
		var out, errb bytes.Buffer
		if code := Run([]string{"completion", shell}, &out, &errb, "test"); code != ExitOK {
			t.Fatalf("%s: exit %d, stderr %q", shell, code, errb.String())
		}
		for _, want := range []string{"sync", "resume", "jobs", "dry-run", "large-threshold", "ssh-mux"} {
			if !strings.Contains(out.String(), want) {
				t.Errorf("%s: output missing %q", shell, want)
			}
		}
		if strings.Contains(out.String(), "delete") {
			t.Errorf("%s: output must not offer a delete flag", shell)
		}
	}
}

func TestCompletionBadArgs(t *testing.T) {
	for _, args := range [][]string{{"completion"}, {"completion", "powershell"}, {"completion", "bash", "zsh"}} {
		var out, errb bytes.Buffer
		if code := Run(args, &out, &errb, "test"); code != ExitUsage {
			t.Errorf("%v: exit %d, want %d", args, code, ExitUsage)
		}
		if errb.Len() == 0 {
			t.Errorf("%v: expected stderr message", args)
		}
	}
}
