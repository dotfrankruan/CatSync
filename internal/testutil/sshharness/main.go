// Command sshharness is a test-only stand-in for the ssh client. It runs the
// remote command locally and implements OpenSSH-style -L port forwarding, so
// CatSync's real binary can be exercised end-to-end without sshd. It follows
// ssh's command-line shape: options, then [user@]host, then the remote
// command words (joined with spaces, as ssh does) or, with -s, a subsystem;
// the "sftp" subsystem runs a real OpenSSH sftp-server.
//
// Test knobs (environment):
//
//	CATSYNC_SSHH_LOG          append "invoke <n>" per invocation
//	CATSYNC_SSHH_FAIL_FORWARD fail any invocation that asks for -L
//	CATSYNC_SSHH_DELAY_MS     wait this long before running the command,
//	                          like a connection handshake
//	CATSYNC_SSHH_RATE_KBPS    pace the bytes sent to the remote command
//	                          (stdin) to this many KiB/s per connection
//	CATSYNC_SSHH_REJECT_BATCH reject "-o BatchMode=yes" invocations as ssh
//	                          does when it would need a password
//	CATSYNC_SSHH_TRACK        append "start|end <pid> <unix-ns> <kind>"
//	CATSYNC_SSHH_REMOTE_PATH  directories put first on PATH for remote
//	                          commands, so the "remote" side can provide
//	                          the GNU find and touch CatSync's remote
//	                          commands need on a host whose own are BSD
//	CATSYNC_SFTP_SERVER       sftp-server path for the sftp subsystem
package main

import (
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

var sftpServerCandidates = []string{
	"/usr/libexec/sftp-server",
	"/usr/lib/openssh/sftp-server",
	"/usr/libexec/openssh/sftp-server",
}

func main() {
	args := os.Args[1:]
	var forwards, words []string
	host := ""
	subsystem, batch := false, false
	for i := 0; i < len(args); i++ {
		a := args[i]
		if host != "" {
			words = append(words, a)
			continue
		}
		switch a {
		case "-p", "-o", "-L", "-i", "-l", "-F", "-J", "-c":
			if i+1 < len(args) {
				switch {
				case a == "-L":
					forwards = append(forwards, args[i+1])
				case a == "-o" && strings.EqualFold(args[i+1], "BatchMode=yes"):
					batch = true
				}
				i++
			}
		case "-s":
			subsystem = true
		default:
			if strings.HasPrefix(a, "-") {
				continue
			}
			host = a
		}
	}
	if logPath := os.Getenv("CATSYNC_SSHH_LOG"); logPath != "" {
		if f, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600); err == nil {
			fmt.Fprintf(f, "invoke %d\n", len(words)+1)
			_ = f.Close()
		}
	}
	if host == "" || len(words) == 0 {
		fmt.Fprintln(os.Stderr, "sshharness: missing host or command")
		os.Exit(255)
	}
	if batch && os.Getenv("CATSYNC_SSHH_REJECT_BATCH") != "" {
		fmt.Fprintf(os.Stderr, "%s: Permission denied (publickey,password).\n", host)
		os.Exit(255)
	}
	if ms, err := strconv.Atoi(os.Getenv("CATSYNC_SSHH_DELAY_MS")); err == nil && ms > 0 {
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
	if os.Getenv("CATSYNC_SSHH_FAIL_FORWARD") != "" && len(forwards) > 0 {
		fmt.Fprintln(os.Stderr, "sshharness: simulated forwarding failure")
		os.Exit(255)
	}
	var closers []io.Closer
	for _, spec := range forwards {
		ln, err := startForward(spec)
		if err != nil {
			fmt.Fprintf(os.Stderr, "sshharness: forward %s: %v\n", spec, err)
			os.Exit(255)
		}
		closers = append(closers, ln)
	}
	defer func() {
		for _, c := range closers {
			_ = c.Close()
		}
	}()
	var cmd *exec.Cmd
	kind := "exec"
	if subsystem {
		if len(words) != 1 || words[0] != "sftp" {
			fmt.Fprintf(os.Stderr, "sshharness: unsupported subsystem %q\n", strings.Join(words, " "))
			os.Exit(255)
		}
		kind = "sftp"
		cmd = exec.Command(sftpServer())
	} else {
		command := strings.Join(words, " ")
		if strings.HasPrefix(command, "rsync ") {
			kind = "rsync"
		}
		cmd = exec.Command("/bin/sh", "-c", command)
		if dirs := os.Getenv("CATSYNC_SSHH_REMOTE_PATH"); dirs != "" {
			cmd.Env = append(os.Environ(), "PATH="+dirs+string(os.PathListSeparator)+os.Getenv("PATH"))
		}
	}
	track := os.Getenv("CATSYNC_SSHH_TRACK")
	trackLine(track, "start", kind)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	code := run(cmd)
	trackLine(track, "end", kind)
	os.Exit(code)
}

// run starts cmd with stdin connected directly or, with a rate limit,
// through a paced copy, and returns ssh's exit status for it.
func run(cmd *exec.Cmd) int {
	kbps, _ := strconv.Atoi(os.Getenv("CATSYNC_SSHH_RATE_KBPS"))
	if kbps <= 0 {
		cmd.Stdin = os.Stdin
		return exitCode(cmd.Run())
	}
	in, err := cmd.StdinPipe()
	if err != nil {
		return 255
	}
	if err := cmd.Start(); err != nil {
		return 255
	}
	go func() {
		pacedCopy(in, os.Stdin, kbps<<10)
		_ = in.Close()
	}()
	return exitCode(cmd.Wait())
}

// pacedCopy copies src to dst at about rate bytes per second.
func pacedCopy(dst io.Writer, src io.Reader, rate int) {
	start := time.Now()
	sent := 0
	buf := make([]byte, 32<<10)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
			sent += n
			if ahead := time.Duration(float64(sent)/float64(rate)*float64(time.Second)) - time.Since(start); ahead > 0 {
				time.Sleep(ahead)
			}
		}
		if err != nil {
			return
		}
	}
}

func exitCode(err error) int {
	if err == nil {
		return 0
	}
	if ee, ok := err.(*exec.ExitError); ok && ee.ExitCode() >= 0 {
		return ee.ExitCode()
	}
	return 255
}

func trackLine(path, event, kind string) {
	if path == "" {
		return
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return
	}
	fmt.Fprintf(f, "%s %d %d %s\n", event, os.Getpid(), time.Now().UnixNano(), kind)
	_ = f.Close()
}

func sftpServer() string {
	if p := os.Getenv("CATSYNC_SFTP_SERVER"); p != "" {
		return p
	}
	for _, p := range sftpServerCandidates {
		if _, err := os.Stat(p); err == nil {
			return p
		}
	}
	return "sftp-server"
}

func startForward(spec string) (net.Listener, error) {
	parts := strings.Split(spec, ":")
	if len(parts) != 4 {
		return nil, fmt.Errorf("unsupported forwarding spec %q", spec)
	}
	// parts[0] is the bind host (127.0.0.1), parts[1] local port,
	// parts[2] target host, parts[3] target port.
	port, err := strconv.Atoi(parts[1])
	if err != nil || port < 1 || port > 65535 {
		return nil, fmt.Errorf("invalid local port in %q", spec)
	}
	target := net.JoinHostPort(parts[2], parts[3])
	ln, err := net.Listen("tcp", net.JoinHostPort(parts[0], strconv.Itoa(port)))
	if err != nil {
		return nil, err
	}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				up, err := net.Dial("tcp", target)
				if err != nil {
					return
				}
				defer up.Close()
				done := make(chan struct{}, 2)
				go func() { _, _ = io.Copy(up, c); done <- struct{}{} }()
				go func() { _, _ = io.Copy(c, up); done <- struct{}{} }()
				<-done
			}(conn)
		}
	}()
	return ln, nil
}
