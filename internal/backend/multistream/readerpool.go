package multistream

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path"
	"sort"
	"strings"
	"sync"

	"github.com/pkg/sftp"
)

var (
	ErrReaderPoolClosed    = errors.New("multistream: reader pool is closed")
	ErrInvalidRemoteSource = errors.New("multistream: invalid remote source")
)

// RemoteSourceSpec binds a reader pool to one absolute regular file and its
// planned size.
type RemoteSourceSpec struct {
	Path string
	Size uint64
}

func (s RemoteSourceSpec) validate() error {
	if s.Path == "" || strings.ContainsRune(s.Path, 0) || !path.IsAbs(s.Path) || path.Clean(s.Path) != s.Path || s.Path == "/" {
		return fmt.Errorf("%w: path %q must be a clean absolute non-root POSIX path", ErrInvalidRemoteSource, s.Path)
	}
	if s.Size > math.MaxInt64 {
		return fmt.Errorf("%w: size %d exceeds int64", ErrInvalidRemoteSource, s.Size)
	}
	return nil
}

type poolReader struct {
	file    *sftp.File
	session int // pool-wide session index, reported by UsedSessions
	pos     int // position in RemoteReaderPool.all
	lent    bool
}

// RemoteReaderPool is a concurrency-safe io.ReaderAt backed by one
// independently opened SFTP handle per system-SSH session. Handles may be
// added after open (AddClient) while reads are running; CloseAll and
// UsedSessions cover every handle that was actually added.
type RemoteReaderPool struct {
	spec        RemoteSourceSpec
	readers     chan poolReader
	all         []poolReader
	done        chan struct{}
	outstanding sync.WaitGroup
	mu          sync.Mutex
	closed      bool
	// poison, once set, fails every later read: a handle that joined late
	// found the source no longer matching the plan.
	poison error
}

// errSourceMismatch marks a late handle that found a different source.
var errSourceMismatch = errors.New("source is not the expected regular file")

// OpenRemoteReaderPool validates the source through every opened handle.
// A partial open failure closes all earlier handles before returning.
func OpenRemoteReaderPool(spec RemoteSourceSpec, clients []*sftp.Client) (*RemoteReaderPool, error) {
	return openRemoteReaderPoolSessions(spec, clients, nil)
}

// openRemoteReaderPoolSessions is OpenRemoteReaderPool with explicit
// pool-wide session indexes; nil means 0..len(clients)-1.
func openRemoteReaderPoolSessions(spec RemoteSourceSpec, clients []*sftp.Client, sessions []int) (*RemoteReaderPool, error) {
	if err := spec.validate(); err != nil {
		return nil, err
	}
	if len(clients) == 0 {
		return nil, fmt.Errorf("%w: no sessions", ErrInvalidRemoteSource)
	}
	if len(clients) > MaxSFTPStreams {
		return nil, fmt.Errorf("%w: %d sessions exceed %d", ErrInvalidRemoteSource, len(clients), MaxSFTPStreams)
	}
	p := &RemoteReaderPool{spec: spec, readers: make(chan poolReader, MaxSFTPStreams), done: make(chan struct{})}
	for i, client := range clients {
		session := i
		if sessions != nil {
			session = sessions[i]
		}
		f, err := openSourceHandle(client, spec, session)
		if err != nil {
			p.closeAllQuietly()
			return nil, err
		}
		r := poolReader{file: f, session: session, pos: len(p.all)}
		p.all = append(p.all, r)
		p.readers <- r
	}
	return p, nil
}

// openSourceHandle validates the source through client and opens one
// read handle, re-checking the opened object.
func openSourceHandle(client *sftp.Client, spec RemoteSourceSpec, session int) (*sftp.File, error) {
	if client == nil {
		return nil, fmt.Errorf("%w: nil sftp client at session %d", ErrInvalidRemoteSource, session)
	}
	fi, err := client.Lstat(spec.Path)
	if err != nil || !fi.Mode().IsRegular() || fi.Mode()&os.ModeSymlink != 0 || fi.Size() != int64(spec.Size) {
		if err == nil {
			err = fmt.Errorf("%w of %d bytes", errSourceMismatch, spec.Size)
		}
		return nil, fmt.Errorf("multistream: session %d: lstat remote source: %w", session, err)
	}
	f, err := client.Open(spec.Path)
	if err != nil {
		return nil, fmt.Errorf("multistream: session %d: open remote source: %w", session, err)
	}
	opened, err := f.Stat()
	if err != nil || !opened.Mode().IsRegular() || opened.Size() != int64(spec.Size) {
		_ = f.Close()
		if err == nil {
			err = fmt.Errorf("opened %w of %d bytes", errSourceMismatch, spec.Size)
		}
		return nil, fmt.Errorf("multistream: session %d: stat opened remote source: %w", session, err)
	}
	return f, nil
}

// AddClient opens one more read handle through client (a session that came
// up after the pool opened) and starts lending it. A handle that finds the
// source no longer matching the plan poisons the pool so every later read
// fails; any other failure only means the pool continues without it.
func (p *RemoteReaderPool) AddClient(client *sftp.Client, session int) error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return ErrReaderPoolClosed
	}
	if len(p.all) >= cap(p.readers) {
		p.mu.Unlock()
		return fmt.Errorf("multistream: reader pool already holds %d handles", len(p.all))
	}
	p.mu.Unlock()
	f, err := openSourceHandle(client, p.spec, session)
	p.mu.Lock()
	defer p.mu.Unlock()
	if err != nil {
		if errors.Is(err, errSourceMismatch) && p.poison == nil {
			p.poison = fmt.Errorf("%w: %v", ErrSourceChanged, err)
		}
		return err
	}
	if p.closed || len(p.all) >= cap(p.readers) {
		_ = f.Close()
		return ErrReaderPoolClosed
	}
	r := poolReader{file: f, session: session, pos: len(p.all)}
	p.all = append(p.all, r)
	p.readers <- r // never blocks: capacity exceeds len(all) - 1
	return nil
}

// Handles reports how many handles the pool holds (initial plus added).
func (p *RemoteReaderPool) Handles() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.all)
}

func (p *RemoteReaderPool) closeAllQuietly() {
	for _, r := range p.all {
		_ = r.file.Close()
	}
}

func (p *RemoteReaderPool) ReadAt(buf []byte, off int64) (int, error) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return 0, ErrReaderPoolClosed
	}
	if p.poison != nil {
		err := p.poison
		p.mu.Unlock()
		return 0, err
	}
	p.outstanding.Add(1)
	p.mu.Unlock()
	defer p.outstanding.Done()
	select {
	case r := <-p.readers:
		p.mu.Lock()
		r.lent = true
		p.all[r.pos].lent = true
		p.mu.Unlock()
		n, err := r.file.ReadAt(buf, off)
		p.readers <- r
		return n, err
	case <-p.done:
		return 0, ErrReaderPoolClosed
	}
}

func (p *RemoteReaderPool) CloseAll() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	close(p.done)
	p.mu.Unlock()
	p.outstanding.Wait()
	p.mu.Lock()
	all := append([]poolReader(nil), p.all...)
	p.mu.Unlock()
	var first error
	for _, r := range all {
		if err := r.file.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

func (p *RemoteReaderPool) UsedSessions() []int {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []int
	for _, r := range p.all {
		if r.lent {
			out = append(out, r.session)
		}
	}
	sort.Ints(out)
	return out
}
