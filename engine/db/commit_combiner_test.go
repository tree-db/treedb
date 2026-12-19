package db

import (
	"bytes"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/engine/batch"
)

func TestBatchCreationDuringClose(t *testing.T) {
	for _, tc := range []struct {
		name    string
		reserve int
	}{
		{name: "ordinary"},
		{name: "pooled large batch", reserve: batch.StrongLargeEntryBatchMinCap},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, err := Open(Options{Dir: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			creating, resume := make(chan struct{}), make(chan struct{})
			d.testBatchCreateHook = func() {
				close(creating)
				<-resume
			}
			created := make(chan batch.Interface, 1)
			go func() {
				created <- d.newBatchWithEntryReserve(tc.reserve)
			}()
			// Start teardown after the batch constructor enters, with no ordering
			// between the remainder of batch creation and Close.
			<-creating
			close(resume)
			closeErr := d.Close()
			b := <-created
			defer func() { _ = b.Close() }()
			if closeErr != nil {
				t.Fatalf("Close: %v", closeErr)
			}
			if err := b.Set([]byte("key"), []byte("value")); err != nil {
				t.Fatalf("stage value: %v", err)
			}
			if err := b.Write(); !errors.Is(err, ErrClosed) {
				t.Fatalf("Write after Close: got %v, want %v", err, ErrClosed)
			}
		})
	}
}

func TestCommitCombinerCloseDrainRace(t *testing.T) {
	const rounds = 20
	const workers = 12

	for round := 0; round < rounds; round++ {
		d, err := Open(Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("round %d Open: %v", round, err)
		}

		var started atomic.Int32
		var stop atomic.Bool
		var wg sync.WaitGroup
		errCh := make(chan error, workers)

		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(workerID int) {
				defer wg.Done()
				// Deliberately reuse and immediately poison caller key/value buffers
				// after each call returns so -race detects any use-after-return.
				keyBuf := make([]byte, 24)
				valBuf := make([]byte, 64)
				started.Add(1)
				for iter := 0; !stop.Load() && iter < 400; iter++ {
					// Exercise both shared keys (contending on lockUpdateKey) and distinct keys.
					keySlot := (workerID*7 + iter) % 16
					k := fmt.Appendf(keyBuf[:0], "close-race-%02d", keySlot)
					v := fmt.Appendf(valBuf[:0], "w%02d-iter%04d-payload", workerID, iter)

					var opErr error
					switch iter % 5 {
					case 0:
						opErr = d.SetSync(k, v)
					case 1:
						opErr = d.Delete(k)
					default:
						opErr = d.Set(k, v)
					}
					// Immediately mutate caller buffers after return.
					for i := range k {
						k[i] ^= 0xff
					}
					for i := range v {
						v[i] ^= 0xaa
					}
					if opErr != nil {
						// Expected errors once Close() begins tearing down the DB.
						if stop.Load() || d.closing.Load() {
							return
						}
						errCh <- fmt.Errorf("round=%d worker=%d iter=%d unexpected err: %w", round, workerID, iter, opErr)
						return
					}
				}
			}(w)
		}

		// Wait until all writers are actively running before racing Close().
		deadline := time.Now().Add(2 * time.Second)
		for started.Load() < workers && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		time.Sleep(2 * time.Millisecond)

		closeDone := make(chan error, 1)
		go func() {
			stop.Store(true)
			closeDone <- d.Close()
		}()

		select {
		case closeErr := <-closeDone:
			if closeErr != nil {
				t.Fatalf("round %d Close: %v", round, closeErr)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("round %d Close deadlocked with concurrent commit combiner writers", round)
		}

		workersDone := make(chan struct{})
		go func() {
			wg.Wait()
			close(workersDone)
		}()
		select {
		case <-workersDone:
		case <-time.After(10 * time.Second):
			t.Fatalf("round %d concurrent writers did not exit after Close", round)
		}

		select {
		case wErr := <-errCh:
			t.Fatal(wErr)
		default:
		}
	}
}

func TestCommitCombinerZeroCopyCallerMutationSafetyAfterReturn(t *testing.T) {
	d, err := Open(Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	const workers = 8
	const perWorker = 64
	var wg sync.WaitGroup
	errCh := make(chan error, workers)

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			keyBuf := make([]byte, 32)
			valBuf := make([]byte, 64)
			for i := 0; i < perWorker; i++ {
				k := fmt.Appendf(keyBuf[:0], "mut-w%02d-k%03d", workerID, i)
				v := fmt.Appendf(valBuf[:0], "val-w%02d-i%03d", workerID, i)
				var err error
				if i%8 == 0 {
					err = d.SetSync(k, v)
				} else {
					err = d.Set(k, v)
				}
				// Immediately clobber buffers after synchronous return.
				clear(k)
				clear(v)
				if err != nil {
					errCh <- fmt.Errorf("worker=%d i=%d: %w", workerID, i, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	select {
	case err := <-errCh:
		t.Fatal(err)
	default:
	}

	for w := 0; w < workers; w++ {
		for i := 0; i < perWorker; i++ {
			k := fmt.Sprintf("mut-w%02d-k%03d", w, i)
			want := fmt.Sprintf("val-w%02d-i%03d", w, i)
			got, err := d.Get([]byte(k))
			if err != nil {
				t.Fatalf("Get(%s): %v", k, err)
			}
			if !bytes.Equal(got, []byte(want)) {
				t.Fatalf("Get(%s) = %q, want %q", k, got, want)
			}
		}
	}
}

func BenchmarkDBCommitCombiner(b *testing.B) {
	modes := []struct {
		name string
		sync bool
	}{
		{name: "nosync", sync: false},
		{name: "sync", sync: true},
	}
	concurrencies := []int{1, 4, 16, 64}

	const keySpace = 4096
	keys := make([][]byte, keySpace)
	val := bytes.Repeat([]byte("v"), 64)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("cb-bench-key-%06d", i))
	}

	for _, mode := range modes {
		for _, g := range concurrencies {
			b.Run(fmt.Sprintf("%s/g=%d", mode.name, g), func(b *testing.B) {
				d, err := Open(Options{Dir: b.TempDir()})
				if err != nil {
					b.Fatalf("Open: %v", err)
				}
				defer func() { _ = d.Close() }()

				// Warm one write so initial lazy structures are initialized before timing.
				if err := d.Set(keys[0], val); err != nil {
					b.Fatalf("warmup Set: %v", err)
				}

				b.ReportAllocs()
				if g == 1 {
					const maxSamples = 4096
					samples := make([]int64, 0, min(b.N, maxSamples))
					stride := 1
					if b.N > maxSamples {
						stride = (b.N + maxSamples - 1) / maxSamples
					}
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						k := keys[i&(keySpace-1)]
						var t0 time.Time
						record := i%stride == 0 && len(samples) < maxSamples
						if record {
							t0 = time.Now()
						}
						var opErr error
						if mode.sync {
							opErr = d.SetSync(k, val)
						} else {
							opErr = d.Set(k, val)
						}
						if opErr != nil {
							b.Fatalf("write: %v", opErr)
						}
						if record {
							samples = append(samples, time.Since(t0).Nanoseconds())
						}
					}
					b.StopTimer()
					if len(samples) > 0 {
						sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
						p99 := samples[(len(samples)*99)/100]
						b.ReportMetric(float64(p99)/1000.0, "p99_us/op")
					}
					return
				}

				var seq atomic.Uint64
				var wg sync.WaitGroup
				var firstErr atomic.Value
				perWorker := b.N / g
				extra := b.N % g
				const maxPerWorker = 256
				workerSamples := make([][]int64, g)
				for w := 0; w < g; w++ {
					workerSamples[w] = make([]int64, 0, maxPerWorker)
				}

				b.ResetTimer()
				for w := 0; w < g; w++ {
					iters := perWorker
					if w < extra {
						iters++
					}
					wg.Add(1)
					go func(workerID, n int) {
						defer wg.Done()
						stride := 1
						if n > maxPerWorker {
							stride = (n + maxPerWorker - 1) / maxPerWorker
						}
						local := workerSamples[workerID][:0]
						for i := 0; i < n; i++ {
							idx := int(seq.Add(1)-1) & (keySpace - 1)
							k := keys[idx]
							var t0 time.Time
							record := i%stride == 0 && len(local) < maxPerWorker
							if record {
								t0 = time.Now()
							}
							var opErr error
							if mode.sync {
								opErr = d.SetSync(k, val)
							} else {
								opErr = d.Set(k, val)
							}
							if opErr != nil {
								firstErr.CompareAndSwap(nil, opErr)
								return
							}
							if record {
								local = append(local, time.Since(t0).Nanoseconds())
							}
						}
						workerSamples[workerID] = local
					}(w, iters)
				}
				wg.Wait()
				b.StopTimer()
				if v := firstErr.Load(); v != nil {
					b.Fatalf("write: %v", v.(error))
				}
				var all []int64
				for _, s := range workerSamples {
					all = append(all, s...)
				}
				if len(all) > 0 {
					sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
					p99 := all[(len(all)*99)/100]
					b.ReportMetric(float64(p99)/1000.0, "p99_us/op")
				}
			})
		}
	}
}
