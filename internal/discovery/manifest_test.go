package discovery

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dotfrankruan/CatSync/internal/target"
)

// manifestRecord renders one record in the wire format.
func manifestRecord(path, size, mtime string) string {
	return path + "\x00" + size + "\x00" + mtime + "\x00"
}

func sourceManifestRecord(path, kind, size, mtime string) string {
	return path + "\x00" + kind + "\x00" + size + "\x00" + mtime + "\x00"
}

func TestParseRemoteSourceManifest(t *testing.T) {
	in := "D\x00" + sourceManifestRecord("plain.txt", "f", "10", "1700000000.25") +
		sourceManifestRecord("link", "l", "3", "1700000001") +
		sourceManifestRecord("fifo", "p", "0", "1700000002") +
		sourceManifestRecord("line\nbreak", "f", "7", "-0.5")
	mode, entries, err := CollectRemoteSourceManifest(strings.NewReader(in))
	if err != nil {
		t.Fatal(err)
	}
	if mode != SourceModeDir {
		t.Fatalf("mode = %q, want dir", mode)
	}
	if len(entries) != 4 {
		t.Fatalf("entries = %d, want 4", len(entries))
	}
	if entries[0].Kind != KindFile || entries[1].Kind != KindSymlink || entries[2].Kind != KindSpecial || entries[3].Kind != KindFile {
		t.Fatalf("kinds = %v %v %v %v", entries[0].Kind, entries[1].Kind, entries[2].Kind, entries[3].Kind)
	}
	if !entries[3].ModTime.Equal(time.Unix(-1, 500000000).UTC()) {
		t.Fatalf("negative mtime = %v", entries[3].ModTime)
	}
}

func TestParseRemoteSourceManifestRejectsMalformed(t *testing.T) {
	for _, in := range []string{
		"",
		"X\x00" + sourceManifestRecord("a", "f", "1", "1"),
		"D\x00" + sourceManifestRecord("dup", "f", "1", "1") + sourceManifestRecord("dup", "f", "1", "1"),
		"D\x00" + sourceManifestRecord("../escape", "f", "1", "1"),
		"D\x00" + sourceManifestRecord("file", "ff", "1", "1"),
		"D\x00file\x00f\x001\x00",
		"F\x00" + sourceManifestRecord("a", "f", "1", "1") + sourceManifestRecord("b", "f", "1", "1"),
		"F\x00",
	} {
		if _, _, err := CollectRemoteSourceManifest(strings.NewReader(in)); err == nil || !errors.Is(err, ErrMalformedManifest) {
			t.Fatalf("manifest %q error = %v, want ErrMalformedManifest", in, err)
		}
	}
}

// TestParseRemoteSourceManifestSingleFile: a file operand yields exactly one
// record whose path is the file's base name.
func TestParseRemoteSourceManifestSingleFile(t *testing.T) {
	in := "F\x00" + sourceManifestRecord("archive.zip", "f", "3145728", "1700000000.5")
	mode, entries, err := CollectRemoteSourceManifest(strings.NewReader(in))
	if err != nil {
		t.Fatal(err)
	}
	if mode != SourceModeFile {
		t.Fatalf("mode = %q, want file", mode)
	}
	if len(entries) != 1 || entries[0].Path != "archive.zip" || entries[0].Kind != KindFile || entries[0].Size != 3145728 {
		t.Fatalf("entries = %+v", entries)
	}
}

func TestSourceManifestCommandProg(t *testing.T) {
	got, err := SourceManifestCommandProg("/opt/ssh", target.Destination{User: "u", Host: "h", Path: "/source tree"}, true)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"/opt/ssh", "-6", "u@h",
		"if [ -d '/source tree' ]; then printf 'D\\0'; find '/source tree' -mindepth 1 ! -type d -printf '%P\\0%y\\0%s\\0%T@\\0'; " +
			"elif [ -f '/source tree' ]; then printf 'F\\0'; find '/source tree' -maxdepth 0 ! -type d -printf '%f\\0%y\\0%s\\0%T@\\0'; else exit 42; fi"}
	if len(got) != len(want) {
		t.Fatalf("argv = %q, want %q", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("argv[%d] = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestParseManifestRoundTrip(t *testing.T) {
	var in strings.Builder
	in.WriteString(manifestRecord("plain.txt", "10", "1700000000.1234567890"))
	in.WriteString(manifestRecord("with space/inner file.bin", "0", "1700000001"))
	in.WriteString(manifestRecord("uni/日本語.txt", "4294967296", "1.5"))
	in.WriteString(manifestRecord("line1\nline2", "7", "9999999999.000000001"))
	in.WriteString(manifestRecord("-leading/dash", "88", "0"))
	in.WriteString(manifestRecord("quote'and\"double", "9", "1700000002.999999999"))
	// Pre-epoch instants are signed decimals: GNU find prints them this way.
	in.WriteString(manifestRecord("pre-epoch.txt", "3", "-625776832.109876544"))
	in.WriteString(manifestRecord("pre-epoch-whole.txt", "3", "-5"))

	var got []RemoteEntry
	err := ParseManifest(strings.NewReader(in.String()), func(e RemoteEntry) error {
		got = append(got, e)
		return nil
	})
	if err != nil {
		t.Fatalf("ParseManifest error: %v", err)
	}
	if len(got) != 8 {
		t.Fatalf("got %d records, want 8", len(got))
	}

	want := []RemoteEntry{
		{"plain.txt", 10, time.Unix(1700000000, 123456789).UTC()},
		{"with space/inner file.bin", 0, time.Unix(1700000001, 0).UTC()},
		{"uni/日本語.txt", 4294967296, time.Unix(1, 500000000).UTC()},
		{"line1\nline2", 7, time.Unix(9999999999, 1).UTC()},
		{"-leading/dash", 88, time.Unix(0, 0).UTC()},
		{"quote'and\"double", 9, time.Unix(1700000002, 999999999).UTC()},
		{"pre-epoch.txt", 3, time.Unix(-625776833, 890123456).UTC()},
		{"pre-epoch-whole.txt", 3, time.Unix(-5, 0).UTC()},
	}
	for i := range want {
		if got[i].Path != want[i].Path || got[i].Size != want[i].Size {
			t.Errorf("record %d = %+v, want %+v", i+1, got[i], want[i])
		}
		if !got[i].ModTime.Equal(want[i].ModTime) {
			t.Errorf("record %d mtime = %v, want %v", i+1, got[i].ModTime, want[i].ModTime)
		}
	}
}

func TestParseManifestEmpty(t *testing.T) {
	count := 0
	err := ParseManifest(strings.NewReader(""), func(e RemoteEntry) error {
		count++
		return nil
	})
	if err != nil {
		t.Fatalf("empty manifest error: %v", err)
	}
	if count != 0 {
		t.Fatalf("empty manifest delivered %d records", count)
	}
	m, err := CollectManifest(strings.NewReader(""))
	if err != nil || len(m) != 0 {
		t.Fatalf("CollectManifest(\"\") = %v, %v", m, err)
	}
}

func TestParseManifestMalformed(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{"missing terminators", "path", "truncated"},
		{"only path field", "path\x00", "truncated"},
		{"only path and size", "path\x0010\x00", "truncated"},
		{"size not numeric", manifestRecord("a", "abc", "1"), "invalid size"},
		{"size empty", manifestRecord("a", "", "1"), "size"},
		{"size negative", manifestRecord("a", "-1", "1"), "invalid size"},
		{"size overflows uint64", manifestRecord("a", "99999999999999999999999", "1"), "invalid size"},
		{"size overflows int64", manifestRecord("a", "9223372036854775808", "1"), "overflows int64"},
		{"mtime not numeric", manifestRecord("a", "1", "now"), "invalid mtime"},
		{"mtime empty", manifestRecord("a", "1", ""), "mtime"},
		{"mtime signed", manifestRecord("a", "1", "+5"), "invalid mtime"},
		{"mtime bare dot", manifestRecord("a", "1", "1."), "fraction"},
		{"mtime leading dot", manifestRecord("a", "1", ".5"), "invalid mtime"},
		{"mtime non-digit fraction", manifestRecord("a", "1", "1.123x"), "fraction"},
		{"mtime garbage after nanoseconds", manifestRecord("a", "1", "1.123456789garbage"), "fraction"},
		{"mtime eleven fractional digits", manifestRecord("a", "1", "1.12345678901"), "fraction"},
		{"mtime overflow", manifestRecord("a", "1", "99999999999999999999999"), "invalid mtime"},
		{"path absolute", manifestRecord("/abs", "1", "1"), "path"},
		{"path escapes root", manifestRecord("../x", "1", "1"), "path"},
		{"path nested escape", manifestRecord("a/../../x", "1", "1"), "path"},
		{"path empty", manifestRecord("", "1", "1"), "path"},
		{"path dot element", manifestRecord("a/./b", "1", "1"), "path"},
		{"path double slash", manifestRecord("a//b", "1", "1"), "path"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ParseManifest(strings.NewReader(tc.in), func(RemoteEntry) error { return nil })
			if err == nil {
				t.Fatalf("ParseManifest(%q) succeeded, want error", tc.in)
			}
			if !errors.Is(err, ErrMalformedManifest) {
				t.Errorf("error %v does not wrap ErrMalformedManifest", err)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error %q does not mention %q", err, tc.want)
			}
			if !strings.Contains(err.Error(), "record 1") {
				t.Errorf("error %q does not carry the record number", err)
			}
		})
	}
}

func TestParseManifestRecordNumbers(t *testing.T) {
	in := manifestRecord("good", "1", "1") + manifestRecord("also-good", "2", "2") + manifestRecord("bad", "x", "3")
	err := ParseManifest(strings.NewReader(in), func(RemoteEntry) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "record 3") {
		t.Fatalf("error = %v, want record 3", err)
	}
}

func TestParseManifestFieldBounds(t *testing.T) {
	// A path field exactly at the bound is accepted...
	ok := strings.Repeat("a", MaxManifestPathBytes)
	if err := ParseManifest(strings.NewReader(manifestRecord(ok, "1", "1")), func(RemoteEntry) error { return nil }); err != nil {
		t.Fatalf("max-size path rejected: %v", err)
	}
	// ...and one byte over is rejected.
	tooLong := strings.Repeat("a", MaxManifestPathBytes+1)
	err := ParseManifest(strings.NewReader(manifestRecord(tooLong, "1", "1")), func(RemoteEntry) error { return nil })
	if err == nil || !errors.Is(err, ErrMalformedManifest) {
		t.Fatalf("overlong path: err = %v", err)
	}
	if !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("overlong path error = %q, want a bound mention", err)
	}
	// Numeric fields are bounded too.
	bigNum := strings.Repeat("9", maxManifestNumBytes+1)
	err = ParseManifest(strings.NewReader(manifestRecord("a", bigNum, "1")), func(RemoteEntry) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("overlong size field: err = %v", err)
	}
}

// neverEndingReader yields 'a' forever, without any NUL terminator.
type neverEndingReader struct{}

func (neverEndingReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = 'a'
	}
	return len(p), nil
}

func TestParseManifestNeverTerminatingFieldIsBounded(t *testing.T) {
	// The parser must give up at the field bound instead of buffering an
	// unbounded field.
	err := ParseManifest(neverEndingReader{}, func(RemoteEntry) error {
		t.Fatal("emit called on an unterminated stream")
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("err = %v, want a field-bound error", err)
	}
}

func TestParseManifestEmitError(t *testing.T) {
	sentinel := errors.New("consumer stop")
	in := manifestRecord("a", "1", "1") + manifestRecord("b", "2", "2")
	count := 0
	err := ParseManifest(strings.NewReader(in), func(RemoteEntry) error {
		count++
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("err = %v, want sentinel", err)
	}
	if count != 1 {
		t.Fatalf("emit called %d times, want 1", count)
	}
}

func TestCollectManifestDuplicate(t *testing.T) {
	in := manifestRecord("dup.txt", "1", "1") + manifestRecord("other.txt", "2", "2") + manifestRecord("dup.txt", "3", "3")
	_, err := CollectManifest(strings.NewReader(in))
	if err == nil || !errors.Is(err, ErrMalformedManifest) {
		t.Fatalf("err = %v, want a duplicate error", err)
	}
	if !strings.Contains(err.Error(), "duplicate") || !strings.Contains(err.Error(), "dup.txt") {
		t.Fatalf("duplicate error = %q", err)
	}
}

func TestCollectManifestMap(t *testing.T) {
	in := manifestRecord("a.txt", "1", "10") + manifestRecord("dir/b.txt", "2", "20.25")
	m, err := CollectManifest(strings.NewReader(in))
	if err != nil {
		t.Fatal(err)
	}
	if len(m) != 2 {
		t.Fatalf("got %d entries, want 2", len(m))
	}
	if e := m["dir/b.txt"]; e.Size != 2 || !e.ModTime.Equal(time.Unix(20, 250000000).UTC()) {
		t.Fatalf("dir/b.txt = %+v", e)
	}
}

func TestManifestCommand(t *testing.T) {
	tests := []struct {
		name string
		dest target.Destination
		want []string
	}{
		{
			name: "host only",
			dest: target.Destination{Host: "host", Path: "/data"},
			want: []string{"ssh", "host", "if [ -d '/data' ]; then find '/data' -type f -printf '%P\\0%s\\0%T@\\0'; else exit 42; fi"},
		},
		{
			name: "user and host",
			dest: target.Destination{User: "u", Host: "example.com", Path: "/srv/tree"},
			want: []string{"ssh", "u@example.com", "if [ -d '/srv/tree' ]; then find '/srv/tree' -type f -printf '%P\\0%s\\0%T@\\0'; else exit 42; fi"},
		},
		{
			name: "ipv6 literal",
			dest: target.Destination{User: "u", Host: "2001:db8::1", Path: "/"},
			want: []string{"ssh", "u@2001:db8::1", "if [ -d '/' ]; then find '/' -type f -printf '%P\\0%s\\0%T@\\0'; else exit 42; fi"},
		},
		{
			name: "hostile path",
			dest: target.Destination{Host: "h", Path: "/it's \"quoted\"/$HOME/`id`/;rm -rf"},
			want: []string{"ssh", "h", `if [ -d '/it'\''s "quoted"/$HOME/` + "`id`" + `/;rm -rf' ]; then find '/it'\''s "quoted"/$HOME/` + "`id`" + `/;rm -rf' -type f -printf '%P\0%s\0%T@\0'; else exit 42; fi`},
		},
		{
			name: "newline and space path",
			dest: target.Destination{Host: "h", Path: "/a b/c\nd"},
			want: []string{"ssh", "h", "if [ -d '/a b/c\nd' ]; then find '/a b/c\nd' -type f -printf '%P\\0%s\\0%T@\\0'; else exit 42; fi"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ManifestCommand(tc.dest)
			if err != nil {
				t.Fatalf("ManifestCommand error: %v", err)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("argv = %q, want %q", got, tc.want)
			}
			for i := range tc.want {
				if got[i] != tc.want[i] {
					t.Fatalf("argv[%d] = %q, want %q (full argv %q)", i, got[i], tc.want[i], got)
				}
			}
			// Exactly one ssh command, as an argument array: no local
			// shell, no concatenated shell line.
			if got[0] != "ssh" {
				t.Errorf("argv[0] = %q, want ssh", got[0])
			}
			for _, a := range got {
				if a == "sh" || a == "-c" {
					t.Errorf("argv %q invokes a local shell", got)
				}
			}
		})
	}
}

func TestManifestCommandErrors(t *testing.T) {
	bad := []target.Destination{
		{Host: "", Path: "/data"},
		{Host: "h", Path: ""},
		{Host: "h", Path: "relative"},
		{Host: "h", Path: "/bad\x00path"},
		{Host: "ba\x00d", Path: "/data"},
	}
	for _, d := range bad {
		if argv, err := ManifestCommand(d); err == nil {
			t.Errorf("ManifestCommand(%+v) = %q, want error", d, argv)
		}
	}
}

func TestManifestCommandSingleCommand(t *testing.T) {
	// One ssh invocation, one remote command string: the manifest needs a
	// single round trip.
	argv, err := ManifestCommand(target.Destination{User: "u", Host: "h", Path: "/d"})
	if err != nil {
		t.Fatal(err)
	}
	if len(argv) != 3 {
		t.Fatalf("argv has %d elements, want exactly 3 (ssh, target, script): %q", len(argv), argv)
	}
	if !strings.Contains(argv[2], "-printf") || !strings.Contains(argv[2], `\0`) {
		t.Fatalf("remote script %q does not emit NUL-delimited records", argv[2])
	}
}

func TestManifestCommandProgIPv6(t *testing.T) {
	argv, err := ManifestCommandProg("/opt/ssh", target.Destination{Host: "h", Path: "/d"}, true)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"/opt/ssh", "-6", "h", "if [ -d '/d' ]; then find '/d' -type f -printf '%P\\0%s\\0%T@\\0'; else exit 42; fi"}
	if len(argv) != len(want) {
		t.Fatalf("argv = %q, want %q", argv, want)
	}
	for i := range want {
		if argv[i] != want[i] {
			t.Fatalf("argv[%d] = %q, want %q", i, argv[i], want[i])
		}
	}
}

func TestSSHCommandsCustomPort(t *testing.T) {
	dest := target.Destination{User: "u", Host: "h", Path: "/d"}
	manifest, err := ManifestCommandProgPort("ssh", dest, true, 2222)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := manifest[:5], []string{"ssh", "-6", "-p", "2222", "u@h"}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("manifest prefix = %q, want %q", got, want)
	}
	source, err := SourceManifestCommandProgPort("ssh", dest, false, 2222)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := source[:4], []string{"ssh", "-p", "2222", "u@h"}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("source prefix = %q, want %q", got, want)
	}
	mkdir, err := MkdirCommandProgPort("ssh", dest, false, 2222, []string{"/d/x"})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := mkdir[:4], []string{"ssh", "-p", "2222", "u@h"}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("mkdir prefix = %q, want %q", got, want)
	}
	for _, port := range []int{-1, 65536} {
		if _, err := ManifestCommandProgPort("ssh", dest, false, port); err == nil {
			t.Errorf("port %d accepted, want error", port)
		}
	}
}

// TestSSHCommandsMuxOptions: connection-multiplexing options land after -6
// and -p and before the host in every auxiliary command builder.
func TestSSHCommandsMuxOptions(t *testing.T) {
	dest := target.Destination{User: "u", Host: "h", Path: "/d"}
	opts := []string{"-o", "ControlMaster=no", "-o", "ControlPath=/tmp/catsync-1/m"}
	want := []string{"ssh", "-6", "-p", "2222", "-o", "ControlMaster=no", "-o", "ControlPath=/tmp/catsync-1/m", "u@h"}
	builders := map[string]func() ([]string, error){
		"manifest": func() ([]string, error) { return ManifestCommandProgPort("ssh", dest, true, 2222, opts...) },
		"source":   func() ([]string, error) { return SourceManifestCommandProgPort("ssh", dest, true, 2222, opts...) },
		"mkdir": func() ([]string, error) {
			return MkdirCommandProgPort("ssh", dest, true, 2222, []string{"/d/x"}, opts...)
		},
		"ensure": func() ([]string, error) { return EnsureDirCommandProgPort("ssh", dest, true, 2222, "/d", opts...) },
	}
	for name, build := range builders {
		argv, err := build()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if len(argv) != len(want)+1 || fmt.Sprint(argv[:len(want)]) != fmt.Sprint(want) {
			t.Errorf("%s argv = %q, want %q plus the remote script", name, argv, want)
		}
	}
	for _, bad := range [][]string{{""}, {"-o", "a\x00b"}} {
		if _, err := ManifestCommandProgPort("ssh", dest, false, 0, bad...); err == nil {
			t.Errorf("option %q accepted, want error", bad)
		}
	}
}

func TestManifestCommandProgRejectsEmptyProgram(t *testing.T) {
	if _, err := ManifestCommandProg("", target.Destination{Host: "h", Path: "/d"}, false); err == nil {
		t.Error("empty program accepted, want error")
	}
}

func TestMkdirCommandProg(t *testing.T) {
	argv, err := MkdirCommandProg("ssh", target.Destination{User: "u", Host: "h", Path: "/data"}, false,
		[]string{"/data/a b", "/data/it's", "/data/uni/日本語"})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"ssh", "u@h", `mkdir -p '/data/a b' '/data/it'\''s' '/data/uni/日本語'`}
	if len(argv) != len(want) {
		t.Fatalf("argv = %q, want %q", argv, want)
	}
	for i := range want {
		if argv[i] != want[i] {
			t.Fatalf("argv[%d] = %q, want %q", i, argv[i], want[i])
		}
	}
}

func TestMkdirCommandProgIPv6(t *testing.T) {
	argv, err := MkdirCommandProg("ssh", target.Destination{Host: "h", Path: "/d"}, true, []string{"/d/x"})
	if err != nil {
		t.Fatal(err)
	}
	if argv[0] != "ssh" || argv[1] != "-6" {
		t.Errorf("argv missing IPv6 flag: %q", argv)
	}
}

func TestMkdirCommandProgValidation(t *testing.T) {
	dest := target.Destination{Host: "h", Path: "/d"}
	if _, err := MkdirCommandProg("ssh", dest, false, nil); err == nil {
		t.Error("empty dir list accepted, want error")
	}
	for _, bad := range []string{"relative", "-rf", "/bad\x00dir"} {
		if _, err := MkdirCommandProg("ssh", dest, false, []string{bad}); err == nil {
			t.Errorf("dir %q accepted, want error", bad)
		}
	}
}

func TestEnsureDirCommand(t *testing.T) {
	dest := target.Destination{User: "u", Host: "h", Path: "/data"}
	argv, err := EnsureDirCommandProgPort("ssh", dest, false, 2222, "/data/it's here")
	if err != nil {
		t.Fatal(err)
	}
	if len(argv) < 3 || argv[len(argv)-2] != "u@h" {
		t.Fatalf("argv = %v", argv)
	}
	script := argv[len(argv)-1]
	for _, want := range []string{"[ -L ", "[ -d ", "[ -e ", "mkdir -p -- ", "/data/it"} {
		if !strings.Contains(script, want) {
			t.Errorf("script lacks %q: %s", want, script)
		}
	}
	if _, err := EnsureDirCommandProgPort("ssh", dest, false, 0, "relative/path"); err == nil {
		t.Error("relative ensure-dir path accepted")
	}
}

func TestNoPromptProbeCommand(t *testing.T) {
	dest := target.Destination{User: "u", Host: "h", Path: "/data"}
	argv, err := NoPromptProbeCommandProgPort("ssh", dest, true, 2222)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"ssh", "-o", "BatchMode=yes", "-6", "-p", "2222", "u@h", NoPromptProbeCommand}
	if fmt.Sprint(argv) != fmt.Sprint(want) {
		t.Errorf("argv = %q, want %q", argv, want)
	}
	if _, err := NoPromptProbeCommandProgPort("ssh", target.Destination{Host: "h", Path: "rel"}, false, 0); err == nil {
		t.Error("relative destination path accepted")
	}
	// With the data streams' multiplexing opt-out, the probe logs in the
	// way they do.
	argv, err = NoPromptProbeCommandProgPort("ssh", dest, false, 2222, "-o", "ControlMaster=no", "-o", "ControlPath=none")
	if err != nil {
		t.Fatal(err)
	}
	want = []string{"ssh", "-o", "BatchMode=yes", "-p", "2222", "-o", "ControlMaster=no", "-o", "ControlPath=none", "u@h", NoPromptProbeCommand}
	if fmt.Sprint(argv) != fmt.Sprint(want) {
		t.Errorf("argv with options = %q, want %q", argv, want)
	}
}
