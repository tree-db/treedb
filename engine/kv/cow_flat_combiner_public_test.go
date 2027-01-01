package kv

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func kvStatU64(stats map[string]string, key string) uint64 {
	v, _ := strconv.ParseUint(stats[key], 10, 64)
	return v
}

func TestPublicCOWFlatCombiner_RelaxedConcurrentWithWriteSyncAndCheckpoint(t *testing.T) {
	opts := OptionsFor(ProfileCommandWALRelaxed, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 64 << 20
	opts.ValueLog.PointerThreshold = 1 << 30
	database, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := database.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
	}()

	const (
		relaxedWriters = 32
		iters          = 60
	)
	var (
		wg       sync.WaitGroup
		stopAux  atomic.Bool
		errCh    = make(chan error, relaxedWriters+8)
		doneChan = make(chan struct{})
	)

	// Concurrent WriteSync writers racing against relaxed combiner waves.
	for s := 0; s < 4; s++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			i := 0
			for !stopAux.Load() {
				k := []byte(fmt.Sprintf("sync:%d:%05d", id, i))
				v := []byte(fmt.Sprintf("sv:%d:%05d", id, i))
				bt := database.NewBatch()
				if bt == nil {
					errCh <- ErrClosed
					return
				}
				if err := bt.Set(k, v); err != nil {
					_ = bt.Close()
					errCh <- err
					return
				}
				err := bt.WriteSync()
				_ = bt.Close()
				if err != nil {
					errCh <- err
					return
				}
				i++
			}
		}(s)
	}

	// Concurrent Checkpoint loop acquiring commandWALPublicOperationGate.Lock().
	wg.Add(1)
	go func() {
		defer wg.Done()
		for !stopAux.Load() {
			if err := database.Checkpoint(); err != nil {
				errCh <- err
				return
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()

	var (
		groups    uint64
		coalesced uint64
		stats     map[string]string
		attempts  int
	)
	for attempt := 0; attempt < 20; attempt++ {
		attempts = attempt + 1
		var (
			ready sync.WaitGroup
			wwg   sync.WaitGroup
		)
		ready.Add(relaxedWriters)
		start := make(chan struct{})
		waveErrCh := make(chan error, relaxedWriters)
		for w := 0; w < relaxedWriters; w++ {
			wwg.Add(1)
			go func(id int) {
				defer wwg.Done()
				ready.Done()
				<-start
				for i := 0; i < iters; i++ {
					k := []byte(fmt.Sprintf("rel:%02d:%02d:%04d", attempt, id, i))
					v := []byte(fmt.Sprintf("rv:%02d:%02d:%04d", attempt, id, i))
					bt := database.NewBatch()
					if bt == nil {
						waveErrCh <- ErrClosed
						return
					}
					if err := bt.Set(k, v); err != nil {
						_ = bt.Close()
						waveErrCh <- err
						return
					}
					err := bt.Write()
					_ = bt.Close()
					if err != nil {
						waveErrCh <- err
						return
					}
				}
			}(w)
		}
		ready.Wait()
		close(start)

		waveDone := make(chan struct{})
		go func() {
			wwg.Wait()
			close(waveDone)
		}()
		select {
		case <-waveDone:
		case <-time.After(30 * time.Second):
			stopAux.Store(true)
			t.Fatal("deadlock detected: concurrent relaxed Batch.Write + WriteSync + Checkpoint timed out")
		}
		close(waveErrCh)
		for err := range waveErrCh {
			stopAux.Store(true)
			auxDone := make(chan struct{})
			go func() {
				wg.Wait()
				close(auxDone)
			}()
			select {
			case <-auxDone:
			case <-time.After(30 * time.Second):
			}
			t.Fatalf("relaxed writer wave %d failed: %v", attempt, err)
		}
		stats = database.Stats()
		groups = kvStatU64(stats, "treedb.cache.cow.combiner_groups")
		coalesced = kvStatU64(stats, "treedb.cache.cow.combiner_coalesced_commits")
		if groups > 0 && coalesced >= 2 {
			break
		}
	}

	go func() {
		stopAux.Store(true)
		wg.Wait()
		close(doneChan)
	}()

	select {
	case <-doneChan:
	case <-time.After(30 * time.Second):
		t.Fatal("deadlock detected: concurrent relaxed Batch.Write + WriteSync + Checkpoint timed out")
	}
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	t.Logf("public relaxed+sync+checkpoint stats: attempts=%d groups=%d coalesced=%d fallbacks=%s",
		attempts, groups, coalesced, stats["treedb.cache.cow.combiner_fallbacks"])
	if groups == 0 || coalesced < 2 {
		t.Fatalf("expected flat combiner activation: groups=%d coalesced=%d", groups, coalesced)
	}
	for a := 0; a < attempts; a++ {
		for w := 0; w < relaxedWriters; w++ {
			k := []byte(fmt.Sprintf("rel:%02d:%02d:%04d", a, w, iters-1))
			want := []byte(fmt.Sprintf("rv:%02d:%02d:%04d", a, w, iters-1))
			got, err := database.Get(k)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("%s got=%q err=%v want=%q", k, got, err, want)
			}
		}
	}
}

const (
	uwrWorkers = 32
	uwrIters   = 25
)

func uwrOptions(dir string) Options {
	opts := OptionsFor(ProfileCommandWALRelaxed, dir)
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 64 << 20
	opts.ValueLog.PointerThreshold = 1 << 30
	return opts
}

func TestPublicCOWFlatCombiner_UncheckpointedWALReplayHelper(t *testing.T) {
	if os.Getenv("TREEDB_COW_UWR_HELPER") != "1" {
		t.Skip("helper subprocess")
	}
	dir := os.Getenv("TREEDB_COW_UWR_DIR")
	database, err := Open(uwrOptions(dir))
	if err != nil {
		t.Fatal(err)
	}

	var (
		groups    uint64
		coalesced uint64
		attempts  int
	)
	for attempt := 0; attempt < 20; attempt++ {
		attempts = attempt + 1
		var (
			ready sync.WaitGroup
			wg    sync.WaitGroup
		)
		ready.Add(uwrWorkers)
		start := make(chan struct{})
		errCh := make(chan error, uwrWorkers)
		for w := 0; w < uwrWorkers; w++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				ready.Done()
				<-start
				for i := 0; i < uwrIters; i++ {
					k := []byte(fmt.Sprintf("uwr:%02d:%02d:%03d", attempt, id, i))
					v := []byte(fmt.Sprintf("val:%02d:%02d:%03d", attempt, id, i))
					bt := database.NewBatch()
					if err := bt.Set(k, v); err != nil {
						_ = bt.Close()
						errCh <- err
						return
					}
					err := bt.Write()
					_ = bt.Close()
					if err != nil {
						errCh <- err
						return
					}
				}
			}(w)
		}
		ready.Wait()
		close(start)
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatal(err)
		}

		stats := database.Stats()
		groups = kvStatU64(stats, "treedb.cache.cow.combiner_groups")
		coalesced = kvStatU64(stats, "treedb.cache.cow.combiner_coalesced_commits")
		if groups > 0 && coalesced >= 2 {
			break
		}
	}
	t.Logf("uncheckpointed replay stats: attempts=%d groups=%d coalesced=%d", attempts, groups, coalesced)
	if groups == 0 || coalesced < 2 {
		t.Fatalf("expected flat combiner activation: groups=%d coalesced=%d", groups, coalesced)
	}
	if err := os.WriteFile(filepath.Join(dir, "attempts.txt"), []byte(strconv.Itoa(attempts)), 0o600); err != nil {
		t.Fatalf("write attempts: %v", err)
	}
	// Exit WITHOUT calling Close() or Checkpoint() so reopen exercises real
	// uncheckpointed CommandWAL replay.
	os.Exit(0)
}

func TestPublicCOWFlatCombiner_UncheckpointedWALReplayOnReopen(t *testing.T) {
	dir := t.TempDir()
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, "-test.run=^TestPublicCOWFlatCombiner_UncheckpointedWALReplayHelper$", "-test.v")
	cmd.Env = append(os.Environ(), "TREEDB_COW_UWR_HELPER=1", "TREEDB_COW_UWR_DIR="+dir)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("crash helper failed: %v\n%s", err, out)
	}
	rawAttempts, err := os.ReadFile(filepath.Join(dir, "attempts.txt"))
	if err != nil {
		t.Fatalf("read attempts: %v\n%s", err, out)
	}
	attempts, err := strconv.Atoi(strings.TrimSpace(string(rawAttempts)))
	if err != nil || attempts <= 0 {
		t.Fatalf("invalid attempts %q: %v", rawAttempts, err)
	}

	database2, err := Open(uwrOptions(dir))
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer database2.Close()

	for a := 0; a < attempts; a++ {
		for w := 0; w < uwrWorkers; w++ {
			for i := 0; i < uwrIters; i++ {
				k := []byte(fmt.Sprintf("uwr:%02d:%02d:%03d", a, w, i))
				want := []byte(fmt.Sprintf("val:%02d:%02d:%03d", a, w, i))
				got, err := database2.Get(k)
				if err != nil || !bytes.Equal(got, want) {
					t.Fatalf("reopen %s got=%q err=%v want=%q", k, got, err, want)
				}
			}
		}
	}
}
