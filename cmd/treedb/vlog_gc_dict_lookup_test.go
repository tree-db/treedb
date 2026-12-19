package main

import (
	"bytes"
	"context"
	"fmt"
	mrand "math/rand"
	"strconv"
	"testing"
	"time"

	treedb "treedb.dev"
	treedbdb "treedb.dev/engine/db"
)

func TestVlogGC_BackendOpenWithDictFrames_WiresDictLookup(t *testing.T) {
	dir := t.TempDir()
	bgErrCh := make(chan error, 16)
	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, dir)
	opts.FlushThreshold = 1 << 20
	opts.ValueLog.PointerThreshold = 1
	opts.ValueLog.Compression = treedb.ValueLogCompressionAuto
	opts.ValueLog.AutoPolicy = treedb.ValueLogAutoSize
	opts.ValueLog.CompressionAutotune = treedb.AutotuneOptions{
		Mode:       treedb.AutotuneOff,
		CandidateK: []int{1, 2, 4, 8},
	}
	// Keep dict training/publish deterministic across slow/fast CI hosts:
	// size ExpectedUsefulBytes to the ~8MiB phase-2 corpus and cap CandidateK
	// at 8 so wall-clock jitter during bootstrap cannot push amortization or K
	// into the 16/32 range where non-dict ZSTD catches up on 245B records.
	opts.ValueLog.DictAdaptiveRatio = -1
	opts.ValueLog.DictTrain.ExpectedUsefulBytes = 8 << 20
	opts.NotifyError = func(err error) {
		select {
		case bgErrCh <- err:
		default:
		}
	}
	treedb.EnableValueLogDictCompression(&opts)

	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if db != nil {
			_ = db.Close()
		}
	})

	// Use realistic short structured records drawn from a shared vocabulary so
	// a trained dictionary genuinely beats non-dict block codecs on the holdout
	// gate (charging retained dictionary storage), matching buildDictCompressedDBForAudit.
	vocab := make([][]byte, 128)
	for i := range vocab {
		vocab[i] = []byte(fmt.Sprintf(
			`"acct_field_%03d":{"region":"cluster-%02d","owner":"svc-%02d","tier":"gold-%02d","schema":"v%02d-metrics-envelope"},`,
			i, i%16, i%24, i%8, i%5,
		))
	}
	rng := mrand.New(mrand.NewSource(42))
	writeBatch := func(prefix string, n int) {
		for i := 0; i < n; i++ {
			key := []byte(fmt.Sprintf("%s%06d", prefix, i))
			var val bytes.Buffer
			val.WriteByte('{')
			val.Write(vocab[rng.Intn(len(vocab))])
			val.Write(vocab[rng.Intn(len(vocab))])
			fmt.Fprintf(&val, `"id":%08d,"ts":%d}`, i, 1700000000+i*13)
			if err := db.Set(key, val.Bytes()); err != nil {
				t.Fatalf("Set: %v", err)
			}
		}
	}

	// Phase 1: publish a dictionary.
	writeBatch("a", 4096)
	if err := db.Checkpoint(); err != nil {
		_ = db.Close()
		t.Fatalf("Checkpoint(phase1): %v", err)
	}

	deadline := time.Now().Add(20 * time.Second)
	if testDeadline, ok := t.Deadline(); ok {
		testDeadline = testDeadline.Add(-2 * time.Second)
		if testDeadline.Before(deadline) {
			deadline = testDeadline
		}
	}
	published := false
	var lastStats map[string]string
	var lastDictID string
	for time.Now().Before(deadline) {
		select {
		case err := <-bgErrCh:
			_ = db.Close()
			t.Fatalf("background error: %v", err)
		default:
		}
		stats := db.Stats()
		if stats != nil {
			lastStats = stats
			rawDictID, ok := stats["treedb.cache.vlog_dict.last_applied_dict_id"]
			if ok {
				lastDictID = rawDictID
				dictID, parseErr := strconv.ParseUint(rawDictID, 10, 64)
				if parseErr != nil {
					_ = db.Close()
					t.Fatalf("invalid last_applied_dict_id stat %q: %v (all stats: %#v)", rawDictID, parseErr, stats)
				}
				if dictID > 0 {
					published = true
					break
				}
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !published {
		_ = db.Close()
		if lastStats != nil {
			t.Fatalf("timed out waiting for dict publish: last_applied_dict_id=%q stats=%#v",
				lastDictID, lastStats)
		}
		t.Fatalf("timed out waiting for dict publish: stats=%#v", lastStats)
	}

	// Phase 2: write ~8MiB (matching the original 512x16KiB byte volume) so
	// auto mode finishes initial block probes and emits dict frames.
	writeBatch("b", 32768)
	if err := db.Checkpoint(); err != nil {
		_ = db.Close()
		t.Fatalf("Checkpoint(phase2): %v", err)
	}
	stats := db.Stats()
	if stats == nil {
		_ = db.Close()
		t.Fatalf("Stats: nil")
	}
	rawDictFrames := stats["treedb.cache.vlog_auto.frames.dict"]
	rawDictLZ4Frames := stats["treedb.cache.vlog_auto.frames.dict_lz4"]
	if rawDictFrames == "" && rawDictLZ4Frames == "" {
		_ = db.Close()
		t.Fatalf("missing treedb.cache.vlog_auto.frames.dict* stats: %#v", stats)
	}
	var dictFrames, dictLZ4Frames uint64
	if rawDictFrames != "" {
		dictFrames, err = strconv.ParseUint(rawDictFrames, 10, 64)
		if err != nil {
			_ = db.Close()
			t.Fatalf("invalid treedb.cache.vlog_auto.frames.dict stat %q: %v (all stats: %#v)", rawDictFrames, err, stats)
		}
	}
	if rawDictLZ4Frames != "" {
		dictLZ4Frames, err = strconv.ParseUint(rawDictLZ4Frames, 10, 64)
		if err != nil {
			_ = db.Close()
			t.Fatalf("invalid treedb.cache.vlog_auto.frames.dict_lz4 stat %q: %v (all stats: %#v)", rawDictLZ4Frames, err, stats)
		}
	}
	if dictFrames+dictLZ4Frames == 0 {
		_ = db.Close()
		t.Fatalf("expected at least one dict frame, got frames.dict=%q frames.dict_lz4=%q last_applied_dict_id=%q",
			rawDictFrames,
			rawDictLZ4Frames,
			stats["treedb.cache.vlog_dict.last_applied_dict_id"],
		)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	db = nil

	// Direct backend open should succeed for finished WAL-off DBs even without an
	// explicit DictLookup, because there are no commit-log segments to replay.
	// The maintenance path still uses OpenBackend below so future reads that do
	// require side-store lookups are wired correctly.
	backendDir, err := resolveTreemapMainDir(dir)
	if err != nil {
		t.Fatalf("resolveTreemapMainDir: %v", err)
	}
	backendOpts := treedb.OptionsFor(treedb.ProfileNoWALFast, backendDir)
	backendOpts.ReadOnly = false
	cfg, ok, err := treedbdb.LoadFormatConfig(backendDir)
	if err != nil {
		t.Fatalf("LoadFormatConfig: %v", err)
	}
	if ok {
		cfg.ApplyIndexFormatToOptions(&backendOpts)
	}
	if backend, err := treedbdb.Open(backendOpts); err != nil {
		t.Fatalf("backend Open: %v", err)
	} else if err := backend.Close(); err != nil {
		t.Fatalf("backend Close: %v", err)
	}

	openBackendOpts := treedb.OptionsFor(treedb.ProfileNoWALFast, dir)
	openBackendOpts.ReadOnly = false
	backend, cleanup, err := treedb.OpenBackend(openBackendOpts)
	if err != nil {
		t.Fatalf("OpenBackend: %v", err)
	}
	t.Cleanup(func() { _ = cleanup() })

	if _, err := backend.ValueLogGC(context.Background(), treedbdb.ValueLogGCOptions{DryRun: true}); err != nil {
		t.Fatalf("ValueLogGC: %v", err)
	}
}
