package kv

import (
	"fmt"
	mrand "math/rand"
	"os"
	"runtime"
	"strconv"
	"testing"
	"time"
)

func TestVacuumIndexOffline_WithDictFrames_WiresDictLookup(t *testing.T) {
	dir := t.TempDir()
	if runtime.GOOS != "windows" {
		// Go's t.TempDir creates per-test subdirs under the process umask;
		// under Linux default umask 0002 the subdir is 0775 (group-writable),
		// causing Open's warnInsecureDir to emit a NotifyError.
		if err := os.Chmod(dir, 0o700); err != nil {
			t.Fatalf("chmod temp dir: %v", err)
		}
	}
	bgErrCh := make(chan error, 16)

	opts := Options{
		Dir:            dir,
		FlushThreshold: 1 << 20,
		ValueLog: ValueLogOptions{
			PointerThreshold: 1,
			Compression:      ValueLogCompressionAuto,
			AutoPolicy:       ValueLogAutoSize,
			CompressionAutotune: AutotuneOptions{
				Mode: AutotuneOff,
			},
			// Keep dict training/publish deterministic across hosts.
			DictAdaptiveRatio: -1,
		},
		NotifyError: func(err error) {
			select {
			case bgErrCh <- err:
			default:
			}
		},
	}
	EnableValueLogDictCompression(&opts)

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	// Use realistic short structured records drawn from a shared vocabulary so
	// a trained dictionary genuinely beats non-dict ZSTD on the holdout gate
	// (charging retained dictionary storage), matching dict_mode_dx_test.go.
	vocab := makeSharedVocabForDictTest("acct", 128)
	rng := mrand.New(mrand.NewSource(42))

	writeBatch := func(prefix string, n int) {
		for i := 0; i < n; i++ {
			key := []byte(fmt.Sprintf("%s%06d", prefix, i))
			val := makeSharedVocabValueForDictTest(rng, vocab, i)
			if err := db.Set(key, val); err != nil {
				t.Fatalf("Set: %v", err)
			}
		}
	}

	// Phase 1: publish a dictionary.
	writeBatch("a", 4096) // ~1 MiB
	if err := db.Checkpoint(); err != nil {
		_ = db.Close()
		t.Fatalf("Checkpoint(phase1): %v", err)
	}

	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case err := <-bgErrCh:
			_ = db.Close()
			t.Fatalf("background error: %v", err)
		default:
		}
		stats := db.Stats()
		if stats != nil {
			if rawID := stats["treedb.cache.vlog_dict.last_applied_dict_id"]; rawID != "" && rawID != "0" {
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Phase 2: write enough bytes for auto mode to emit dict frames.
	// Flush in bounded chunks and stop as soon as auto mode probes the dict
	// so slower/race hosts cannot miss the probe window.
	var dictFrames uint64
	for round := 0; round < 4; round++ {
		writeBatch(fmt.Sprintf("b%d_", round), 8192) // ~2 MiB/round
		if err := db.Checkpoint(); err != nil {
			_ = db.Close()
			t.Fatalf("Checkpoint(phase2/%d): %v", round, err)
		}
		stats := db.Stats()
		if stats == nil {
			_ = db.Close()
			t.Fatalf("Stats: nil")
		}
		dictZSTDFrames, _ := strconv.ParseUint(stats["treedb.cache.vlog_auto.frames.dict"], 10, 64)
		dictLZ4Frames, _ := strconv.ParseUint(stats["treedb.cache.vlog_auto.frames.dict_lz4"], 10, 64)
		dictFrames = dictZSTDFrames + dictLZ4Frames
		if dictFrames > 0 {
			break
		}
	}
	stats := db.Stats()
	if stats == nil {
		_ = db.Close()
		t.Fatalf("Stats: nil")
	}
	if dictFrames == 0 {
		_ = db.Close()
		t.Fatalf("expected at least one dict frame, got frames.dict=%q frames.dict_lz4=%q last_applied_dict_id=%q",
			stats["treedb.cache.vlog_auto.frames.dict"],
			stats["treedb.cache.vlog_auto.frames.dict_lz4"],
			stats["treedb.cache.vlog_dict.last_applied_dict_id"],
		)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if err := VacuumIndexOffline(Options{Dir: dir}); err != nil {
		t.Fatalf("VacuumIndexOffline: %v", err)
	}
}
