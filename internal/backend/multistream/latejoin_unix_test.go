//go:build unix

package multistream

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/pkg/sftp"
)

// countingHandle is a fake temp handle that counts Sync and Close calls and
// can block its writes until released.
type countingHandle struct {
	size          int64
	block         chan struct{} // nil: writes never block
	entered       chan struct{} // receives once per blocked write
	syncs, closes atomic.Int32
}

func (h *countingHandle) file() *fakeFile {
	return &fakeFile{
		writeAtFn: func(p []byte, off int64) (int, error) {
			if h.block != nil {
				h.entered <- struct{}{}
				<-h.block
			}
			return len(p), nil
		},
		syncFn:  func() error { h.syncs.Add(1); return nil },
		closeFn: func() error { h.closes.Add(1); return nil },
		statFn: func() (os.FileInfo, error) {
			return fakeInfo{name: "t", size: h.size, mode: 0o600}, nil
		},
	}
}

func opsFor(h *countingHandle) *fakeOps {
	return &fakeOps{
		lstatFn: defaultTempLstat,
		openFileFn: func(string, int) (remoteFile, error) {
			return h.file(), nil
		},
	}
}

// TestWriterPoolLateHandleJoinsMidWrite: a handle added while the only
// initial handle is busy is lent to the next write, and SyncAll, CloseAll,
// and UsedSessions cover it.
func TestWriterPoolLateHandleJoinsMidWrite(t *testing.T) {
	spec := tempSpec()
	h0 := &countingHandle{size: 256, block: make(chan struct{}), entered: make(chan struct{}, 1)}
	h1 := &countingHandle{size: 256}
	pool, err := openRemoteWriterPoolSessions(spec, []remoteOps{opsFor(h0)}, []int{3})
	if err != nil {
		t.Fatal(err)
	}
	firstDone := make(chan error, 1)
	go func() {
		_, err := pool.WriteAt(make([]byte, 64), 0)
		firstDone <- err
	}()
	<-h0.entered // the initial handle is now busy
	if err := pool.addOps(opsFor(h1), 9); err != nil {
		t.Fatalf("addOps: %v", err)
	}
	// This write can only complete on the late handle.
	if _, err := pool.WriteAt(make([]byte, 64), 64); err != nil {
		t.Fatal(err)
	}
	close(h0.block)
	if err := <-firstDone; err != nil {
		t.Fatal(err)
	}
	if got := pool.UsedSessions(); !reflect.DeepEqual(got, []int{3, 9}) {
		t.Errorf("used sessions = %v, want [3 9]", got)
	}
	if got := pool.Handles(); got != 2 {
		t.Errorf("handles = %d, want 2", got)
	}
	if err := pool.SyncAll(); err != nil {
		t.Fatal(err)
	}
	if err := pool.CloseAll(); err != nil {
		t.Fatal(err)
	}
	for i, h := range []*countingHandle{h0, h1} {
		if h.syncs.Load() != 1 || h.closes.Load() != 1 {
			t.Errorf("handle %d: syncs %d closes %d, want 1/1", i, h.syncs.Load(), h.closes.Load())
		}
	}
	// A handle offered after CloseAll is refused without opening anything.
	h2 := &countingHandle{size: 256}
	if err := pool.addOps(opsFor(h2), 10); !errors.Is(err, ErrWriterPoolClosed) {
		t.Errorf("addOps after CloseAll = %v, want ErrWriterPoolClosed", err)
	}
}

// TestWriterPoolLateMismatchPoisons: a late handle that finds the temp no
// longer matching the plan stops the transfer: writes and the durability
// barrier fail from then on, so no further chunk can be checkpointed.
func TestWriterPoolLateMismatchPoisons(t *testing.T) {
	spec := tempSpec()
	pool, err := openRemoteWriterPool(spec, []remoteOps{opsFor(&countingHandle{size: 256})})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.CloseAll()
	bad := &countingHandle{size: 100}
	if err := pool.addOps(opsFor(bad), 1); !errors.Is(err, ErrRemoteTempMismatch) {
		t.Fatalf("addOps with a resized temp = %v, want ErrRemoteTempMismatch", err)
	}
	if bad.closes.Load() != 1 {
		t.Error("the mismatched handle was not closed")
	}
	if _, err := pool.WriteAt([]byte{1}, 0); !errors.Is(err, ErrRemoteTempMismatch) {
		t.Errorf("WriteAt after poison = %v", err)
	}
	if err := pool.SyncAny(); !errors.Is(err, ErrRemoteTempMismatch) {
		t.Errorf("SyncAny after poison = %v", err)
	}
	if err := pool.SyncAll(); !errors.Is(err, ErrRemoteTempMismatch) {
		t.Errorf("SyncAll after poison = %v", err)
	}
}

// TestWriterPoolLateHandlesDuringCopy: handles join while Copy runs over a
// real server; the result is byte-exact and every handle is covered by
// SyncAll/CloseAll (race-detector coverage of AddClient vs. WriteAt).
func TestWriterPoolLateHandlesDuringCopy(t *testing.T) {
	if !realServerAvailable() {
		t.Skip("OpenSSH sftp-server unavailable")
	}
	const size = 256 << 10
	remoteDir := t.TempDir()
	spec := RemoteTempSpec{FinalPath: filepath.Join(remoteDir, "f.bin"), TempPath: filepath.Join(remoteDir, ".tmp-f.bin"), Size: size}
	cfg := helperConfig(t, t.TempDir(), envRealServer+"=1")
	err := cfg.WithClients(context.Background(), 4, func(clients []*sftp.Client) error {
		if err := PrepareFreshTemp(clients[0], spec); err != nil {
			return err
		}
		pool, err := OpenRemoteWriterPool(spec, clients[:1])
		if err != nil {
			return err
		}
		chunks, err := Plan(size, 16<<10)
		if err != nil {
			return err
		}
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i, c := range clients[1:] {
				if err := pool.AddClient(c, i+1); err != nil {
					t.Errorf("AddClient(%d): %v", i+1, err)
				}
			}
		}()
		src := bytes.NewReader(patternBytes(size))
		copyErr := Copy(context.Background(), src, pool, size, chunks, CopyOptions{
			Workers:    4,
			OnComplete: func(Chunk) error { return pool.SyncAny() },
		})
		wg.Wait()
		if copyErr != nil {
			return copyErr
		}
		if got := pool.Handles(); got != 4 {
			t.Errorf("handles = %d, want 4", got)
		}
		if err := pool.SyncAll(); err != nil {
			return err
		}
		return pool.CloseAll()
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(spec.TempPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, patternBytes(size)) {
		t.Error("temp content mismatch")
	}
}

// TestReaderPoolLateHandlesJoin: handles added after open are lent (the
// pool rotates handles FIFO), CloseAll covers them, and a late handle that
// finds a changed source poisons the pool.
func TestReaderPoolLateHandlesJoin(t *testing.T) {
	if !realServerAvailable() {
		t.Skip("OpenSSH sftp-server unavailable")
	}
	root := t.TempDir()
	remote := filepath.Join(root, "source.bin")
	want := patternBytes(96 << 10)
	if err := os.WriteFile(remote, want, 0o640); err != nil {
		t.Fatal(err)
	}
	cfg := helperConfig(t, t.TempDir(), envRealServer+"=1")
	err := cfg.WithClients(context.Background(), 4, func(clients []*sftp.Client) error {
		spec := RemoteSourceSpec{Path: remote, Size: uint64(len(want))}
		pool, err := OpenRemoteReaderPool(spec, clients[:1])
		if err != nil {
			return err
		}
		// Concurrent joins while a copy reads (race-detector coverage).
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 1; i < 3; i++ {
				if err := pool.AddClient(clients[i], i); err != nil {
					t.Errorf("AddClient(%d): %v", i, err)
				}
			}
		}()
		chunks, err := Plan(spec.Size, 8<<10)
		if err != nil {
			return err
		}
		dst := newWriter(spec.Size)
		if err := Copy(context.Background(), pool, dst, spec.Size, chunks, CopyOptions{Workers: 3}); err != nil {
			return err
		}
		wg.Wait()
		if !bytes.Equal(dst.snapshot(), want) {
			t.Error("copied content mismatch")
		}
		// FIFO rotation: three sequential reads use all three handles.
		for i := 0; i < 3; i++ {
			if _, err := pool.ReadAt(make([]byte, 16), int64(i)*16); err != nil {
				return err
			}
		}
		if got := pool.UsedSessions(); !reflect.DeepEqual(got, []int{0, 1, 2}) {
			t.Errorf("used sessions = %v, want [0 1 2]", got)
		}
		// The source changes; the next late handle notices and poisons.
		if err := os.WriteFile(remote, want[:1024], 0o640); err != nil {
			return err
		}
		if err := pool.AddClient(clients[3], 3); err == nil {
			t.Error("AddClient on a changed source succeeded")
		}
		if _, err := pool.ReadAt(make([]byte, 16), 0); !errors.Is(err, ErrSourceChanged) {
			t.Errorf("ReadAt after poison = %v, want ErrSourceChanged", err)
		}
		if got := pool.Handles(); got != 3 {
			t.Errorf("handles = %d, want 3", got)
		}
		return pool.CloseAll()
	})
	if err != nil {
		t.Fatal(err)
	}
}
