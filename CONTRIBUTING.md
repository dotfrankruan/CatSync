# Contributing to CatSync

## Requirements

- Go 1.26 or newer (see `go.mod`).
- `rsync` (GNU rsync on macOS; Apple openrsync is not enough) and OpenSSH `sftp-server`
  for the integration tests. On Debian/Ubuntu: `sudo apt-get install rsync openssh-sftp-server`.
  Without them, tests that run real transfers fail with an SFTP handshake error.
- On macOS, `brew install findutils coreutils` for the ssh-transport end-to-end tests: their
  fake ssh runs the remote side locally, and CatSync's remote commands need GNU `find` and
  `touch`. Without them those tests are skipped.
- Optional: `golangci-lint` v2 and `govulncheck`.

## Build and test

```sh
make build    # binaries in bin/
make test     # go test ./...
make check    # gofmt, go vet, go test -race ./... (what CI runs)
make lint     # golangci-lint run ./...
make cover    # coverage.out and a per-function summary
make vuln     # govulncheck ./...
```

CI sets `GOFLAGS=-p=1` so packages that share ports and temp state do not run in parallel.

## Commits and pull requests

- Use conventional commit prefixes: `feat:`, `fix:`, `docs:`, `test:`, `refactor:`, `chore:`.
- Keep changes focused and add tests for behavior changes.
- Run `make check` (and `make lint` if installed) before opening a pull request.

## Compatibility rules

- `copy` never overwrites existing destination files.
- `sync` is the only mode that deletes.
- Do not change the checkpoint or state file formats without keeping old files readable, so
  existing transfers can resume.
