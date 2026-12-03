package state

import (
	"fmt"
	"sync"
	"testing"
)

// BenchmarkSaveCompletions measures persisting N task completions, one save
// per completion, for a run of N tasks:
//
//   - full-save: Store.Save of the whole document per completion, which is
//     what the executor did before the journal (O(N) bytes and one fsync
//     per save, O(N²) bytes per run).
//   - journal: one goroutine, Journal.Save per completion.
//   - journal-8: eight goroutines completing tasks concurrently under one
//     mutex, as overlapping stages and native workers do; group commit lets
//     them share fsyncs.
//
// Point TMPDIR at a real disk: the cost is dominated by fsync, which a
// tmpfs does not perform. The 10000-task full-save case takes minutes.
func BenchmarkSaveCompletions(b *testing.B) {
	for _, n := range []int{1000, 10000} {
		b.Run(fmt.Sprintf("full-save/N=%d", n), func(b *testing.B) {
			for it := 0; it < b.N; it++ {
				s := benchStore(b)
				r := journalRun("bench-full", n)
				if err := s.Save(r); err != nil {
					b.Fatal(err)
				}
				for i := 0; i < n; i++ {
					complete(r, i)
					if err := s.Save(r); err != nil {
						b.Fatal(err)
					}
				}
			}
		})
		b.Run(fmt.Sprintf("journal/N=%d", n), func(b *testing.B) {
			for it := 0; it < b.N; it++ {
				s := benchStore(b)
				r := journalRun("bench-journal", n)
				j, _ := s.Journal(r.ID)
				if err := j.Save(r); err != nil {
					b.Fatal(err)
				}
				for i := 0; i < n; i++ {
					complete(r, i)
					if err := j.Save(r); err != nil {
						b.Fatal(err)
					}
				}
				if err := j.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("journal-8/N=%d", n), func(b *testing.B) {
			for it := 0; it < b.N; it++ {
				s := benchStore(b)
				r := journalRun("bench-journal8", n)
				j, _ := s.Journal(r.ID)
				if err := j.Save(r); err != nil {
					b.Fatal(err)
				}
				var mu sync.Mutex
				var wg sync.WaitGroup
				const workers = 8
				for w := 0; w < workers; w++ {
					wg.Add(1)
					go func(w int) {
						defer wg.Done()
						for i := w; i < n; i += workers {
							mu.Lock()
							complete(r, i)
							wait := j.Stage(r)
							mu.Unlock()
							if err := wait(); err != nil {
								b.Error(err)
								return
							}
						}
					}(w)
				}
				wg.Wait()
				if err := j.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func benchStore(b *testing.B) *Store {
	b.Helper()
	s, err := NewStore(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	return s
}
