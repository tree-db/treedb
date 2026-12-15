package kv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCOWPointCombinerConcurrentLinearizability(t *testing.T) {
	for _, tc := range []struct {
		name    string
		profile Profile
		syncOp  bool
	}{
		{name: "relaxed_Set", profile: ProfileCommandWALRelaxed, syncOp: false},
		{name: "relaxed_SetSync", profile: ProfileCommandWALRelaxed, syncOp: true},
		{name: "durable_Set", profile: ProfileCommandWALDurable, syncOp: false},
		{name: "durable_SetSync", profile: ProfileCommandWALDurable, syncOp: true},
		{name: "fast_SetSync", profile: ProfileNoWALFast, syncOp: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			opts := OptionsForSemantic(tc.profile, dir)
			d, err := Open(opts)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			if d.cached == nil || !d.cached.COWMode() {
				_ = d.Close()
				t.Fatalf("expected COW mode active for %s", tc.name)
			}

			const workers = 16
			opsPerWork := 40
			if tc.profile == ProfileNoWALFast && tc.syncOp {
				opsPerWork = 5
			}
			var wg sync.WaitGroup
			errCh := make(chan error, workers)
			start := make(chan struct{})
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func(workerID int) {
					defer wg.Done()
					<-start
					for i := 0; i < opsPerWork; i++ {
						k := []byte(fmt.Sprintf("k/%02d/%04d", workerID, i))
						v := []byte(fmt.Sprintf("v/%02d/%04d", workerID, i))
						var writeErr error
						if tc.syncOp {
							writeErr = d.SetSync(k, v)
						} else {
							writeErr = d.Set(k, v)
						}
						if writeErr != nil {
							errCh <- writeErr
							return
						}
						// Exercise Delete/DeleteSync on every 5th key after writing it.
						if i%5 == 0 {
							if tc.syncOp {
								writeErr = d.DeleteSync(k)
							} else {
								writeErr = d.Delete(k)
							}
							if writeErr != nil {
								errCh <- writeErr
								return
							}
						}
						// Exercise intra-wave shared-key contention too.
						sharedKey := []byte(fmt.Sprintf("shared/%02d", i%4))
						sharedVal := []byte(fmt.Sprintf("sv/%02d/%04d", workerID, i))
						if tc.syncOp {
							writeErr = d.SetSync(sharedKey, sharedVal)
						} else {
							writeErr = d.Set(sharedKey, sharedVal)
						}
						if writeErr != nil {
							errCh <- writeErr
							return
						}
					}
				}(w)
			}
			close(start)
			wg.Wait()
			close(errCh)
			for err := range errCh {
				_ = d.Close()
				t.Fatalf("concurrent write error: %v", err)
			}

			// Verify all distinct keys and deleted keys in live state.
			for w := 0; w < workers; w++ {
				for i := 0; i < opsPerWork; i++ {
					k := []byte(fmt.Sprintf("k/%02d/%04d", w, i))
					got, err := d.Get(k)
					if err != nil {
						_ = d.Close()
						t.Fatalf("Get(%q): %v", k, err)
					}
					if i%5 == 0 {
						if got != nil {
							_ = d.Close()
							t.Fatalf("expected deleted key %q to be nil, got %q", k, got)
						}
					} else {
						want := fmt.Sprintf("v/%02d/%04d", w, i)
						if string(got) != want {
							_ = d.Close()
							t.Fatalf("Get(%q)=%q, want %q", k, got, want)
						}
					}
				}
			}

			// Verify combining fired under 16 concurrent writers.
			combinedWaves := d.cowPointAsync.combinedWaves.Load() + d.cowPointSync.combinedWaves.Load()
			combinedOps := d.cowPointAsync.combinedOps.Load() + d.cowPointSync.combinedOps.Load()
			t.Logf("%s: combinedWaves=%d combinedOps=%d soloOps=%d",
				tc.name, combinedWaves, combinedOps,
				d.cowPointAsync.soloOps.Load()+d.cowPointSync.soloOps.Load())
			if combinedWaves == 0 || combinedOps < 2 {
				_ = d.Close()
				t.Fatalf("expected combiner to merge concurrent writes (waves=%d ops=%d)", combinedWaves, combinedOps)
			}

			if err := d.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			// Reopen and verify persisted state survives recovery.
			reopen, err := Open(opts)
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			defer reopen.Close()
			for w := 0; w < workers; w++ {
				for i := 0; i < opsPerWork; i++ {
					k := []byte(fmt.Sprintf("k/%02d/%04d", w, i))
					got, err := reopen.Get(k)
					if err != nil {
						t.Fatalf("reopen Get(%q): %v", k, err)
					}
					if i%5 == 0 {
						if got != nil {
							t.Fatalf("reopen expected deleted key %q to be nil, got %q", k, got)
						}
					} else {
						want := fmt.Sprintf("v/%02d/%04d", w, i)
						if string(got) != want {
							t.Fatalf("reopen Get(%q)=%q, want %q", k, got, want)
						}
					}
				}
			}
		})
	}
}

func TestCOWPointCombinerCloseDrainNoDeadlock(t *testing.T) {
	for _, profile := range []Profile{ProfileNoWALFast, ProfileCommandWALRelaxed, ProfileCommandWALDurable} {
		t.Run(string(profile), func(t *testing.T) {
			dir := t.TempDir()
			d, err := Open(OptionsForSemantic(profile, dir))
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			const workers = 16
			var stop atomic.Bool
			var wg sync.WaitGroup
			errCh := make(chan error, workers)
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func(id int) {
					defer wg.Done()
					val := []byte("value-close-drain")
					for i := 0; !stop.Load() && i < 2000; i++ {
						k := []byte(fmt.Sprintf("cd/%02d/%05d", id, i))
						if err := d.Set(k, val); err != nil {
							if errors.Is(err, ErrClosed) {
								return
							}
							errCh <- err
							return
						}
					}
				}(w)
			}
			time.Sleep(15 * time.Millisecond)
			if err := d.Close(); err != nil {
				stop.Store(true)
				wg.Wait()
				t.Fatalf("Close: %v", err)
			}
			stop.Store(true)
			wg.Wait()
			close(errCh)
			for err := range errCh {
				t.Fatalf("unexpected non-ErrClosed error during Close drain: %v", err)
			}
		})
	}
}

func TestCOWPointCombinerOversizedAndSoloBypass(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(OptionsForSemantic(ProfileCommandWALRelaxed, dir))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer d.Close()

	// Solo writes stay on solo path (0 combined waves).
	for i := 0; i < 10; i++ {
		if err := d.Set([]byte(fmt.Sprintf("solo/%d", i)), []byte("v")); err != nil {
			t.Fatalf("solo Set: %v", err)
		}
	}
	if waves := d.cowPointAsync.combinedWaves.Load(); waves != 0 {
		t.Fatalf("solo writes produced combinedWaves=%d, want 0", waves)
	}
	if solo := d.cowPointAsync.soloOps.Load(); solo != 10 {
		t.Fatalf("soloOps=%d, want 10", solo)
	}

	// Oversized value (> cowPointCombinerMaxItemBytes) bypasses combiner cleanly.
	bigVal := bytes.Repeat([]byte("X"), cowPointCombinerMaxItemBytes+1024)
	if err := d.Set([]byte("big/key"), bigVal); err != nil {
		t.Fatalf("Set bigVal: %v", err)
	}
	got, err := d.Get([]byte("big/key"))
	if err != nil || !bytes.Equal(got, bigVal) {
		t.Fatalf("Get bigVal mismatch: len=%d err=%v", len(got), err)
	}
}

func BenchmarkCOWPointWritesProfile(b *testing.B) {
	profiles := []struct {
		name    string
		profile Profile
	}{
		{name: "durable", profile: ProfileCommandWALDurable},
		{name: "relaxed", profile: ProfileCommandWALRelaxed},
		{name: "fast", profile: ProfileNoWALFast},
	}
	ops := []struct {
		name     string
		syncCall bool
	}{
		{name: "Set", syncCall: false},
		{name: "SetSync", syncCall: true},
	}
	writerCounts := []int{1, 4, 16, 64}

	const (
		keySize = 32
		valSize = 128
		keyPool = 16384
	)

	val := make([]byte, valSize)
	for i := range val {
		val[i] = byte(i*31 + 7)
	}

	for _, pf := range profiles {
		for _, op := range ops {
			for _, workers := range writerCounts {
				name := fmt.Sprintf("%s/%s/w=%d", pf.name, op.name, workers)
				b.Run(name, func(b *testing.B) {
					dir := b.TempDir()
					opts := OptionsForSemantic(pf.profile, dir)
					d, err := Open(opts)
					if err != nil {
						b.Fatalf("Open(%s): %v", pf.name, err)
					}
					defer func() {
						if closeErr := d.Close(); closeErr != nil {
							b.Errorf("Close: %v", closeErr)
						}
					}()
					if d.cached == nil || !d.cached.COWMode() {
						b.Fatalf("expected COW mode active for %s", pf.name)
					}

					workerKeys := make([][][]byte, workers)
					for w := 0; w < workers; w++ {
						keys := make([][]byte, keyPool)
						for i := 0; i < keyPool; i++ {
							k := make([]byte, keySize)
							copy(k[0:8], "cowprof:")
							binary.BigEndian.PutUint64(k[8:16], uint64(w))
							binary.BigEndian.PutUint64(k[16:24], uint64(i))
							binary.BigEndian.PutUint64(k[24:32], uint64(w*1315423911^i*2654435761))
							keys[i] = k
						}
						workerKeys[w] = keys
					}

					b.ReportAllocs()
					b.ResetTimer()
					start := time.Now()

					var remaining atomic.Int64
					remaining.Store(int64(b.N))
					var firstErr atomic.Value
					var wg sync.WaitGroup
					wg.Add(workers)
					for w := 0; w < workers; w++ {
						keys := workerKeys[w]
						go func() {
							defer wg.Done()
							idx := 0
							for {
								if remaining.Add(-1) < 0 {
									return
								}
								k := keys[idx&(keyPool-1)]
								idx++
								var err error
								if op.syncCall {
									err = d.SetSync(k, val)
								} else {
									err = d.Set(k, val)
								}
								if err != nil {
									firstErr.CompareAndSwap(nil, err)
									return
								}
							}
						}()
					}
					wg.Wait()
					elapsed := time.Since(start)
					b.StopTimer()

					if v := firstErr.Load(); v != nil {
						b.Fatalf("write error: %v", v.(error))
					}
					if elapsed > 0 {
						b.ReportMetric(float64(b.N)/elapsed.Seconds(), "ops/s")
					}
					waves := d.cowPointAsync.combinedWaves.Load() + d.cowPointSync.combinedWaves.Load()
					cops := d.cowPointAsync.combinedOps.Load() + d.cowPointSync.combinedOps.Load()
					if waves > 0 {
						b.ReportMetric(float64(cops)/float64(waves), "ops/wave")
					}
					stats := d.Stats()
					parseFloat := func(k string) float64 {
						if raw, ok := stats[k]; ok {
							if v, err := strconv.ParseFloat(raw, 64); err == nil {
								return v
							}
						}
						return 0
					}
					if fences := parseFloat("treedb.command_wal.group_commit_fences_total"); fences > 0 {
						commits := parseFloat("treedb.command_wal.group_commit_commits_total")
						b.ReportMetric(commits/fences, "commits/fence")
					}
				})
			}
		}
	}
}
