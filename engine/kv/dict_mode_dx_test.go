package kv

import (
	"bytes"
	"fmt"
	mrand "math/rand"
	"strconv"
	"testing"
	"time"
)

func makeSharedVocabValueForDictTest(rng *mrand.Rand, vocab [][]byte, i int) []byte {
	var buf bytes.Buffer
	buf.WriteByte('{')
	buf.Write(vocab[rng.Intn(len(vocab))])
	buf.Write(vocab[rng.Intn(len(vocab))])
	fmt.Fprintf(&buf, `"id":%08d,"ts":%d}`, i, 1700000000+i*13)
	return buf.Bytes()
}

func makeSharedVocabForDictTest(prefix string, count int) [][]byte {
	vocab := make([][]byte, count)
	for i := 0; i < count; i++ {
		vocab[i] = []byte(fmt.Sprintf(
			`"%s_field_%03d":{"region":"cluster-%02d","owner":"svc-%02d","tier":"gold-%02d","schema":"v%02d-metrics-envelope"},`,
			prefix, i, i%16, i%24, i%8, i%5,
		))
	}
	return vocab
}

func TestOpen_DictAndAutoCompression_RequireSideStoresUnlessTrainingDisabled(t *testing.T) {
	t.Run("dict_allows_side_stores_disabled", func(t *testing.T) {
		db, err := Open(Options{
			Dir: t.TempDir(),
			ValueLog: ValueLogOptions{
				PointerThreshold: 1,
				Compression:      ValueLogCompressionDict,
			},
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})

	t.Run("auto_allows_side_stores_disabled", func(t *testing.T) {
		db, err := Open(Options{
			Dir: t.TempDir(),
			ValueLog: ValueLogOptions{
				PointerThreshold: 1,
				Compression:      ValueLogCompressionAuto,
			},
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})
}

func TestValueLogCompressionAuto_DefaultsToDictTrainingAndProbesDict(t *testing.T) {
	dir := t.TempDir()
	bgErrCh := make(chan error, 16)
	opts := Options{
		Dir:            dir,
		FlushThreshold: 1 << 20,
		ValueLog: ValueLogOptions{
			PointerThreshold: 1,
			Compression:      ValueLogCompressionAuto,
			AutoPolicy:       ValueLogAutoSize,
			// Keep the test deterministic: publish the first accepted dictionary
			// without autotune dwell/gain gating, and bound candidate K so slow
			// 2-core runners evaluate compact dict cohorts reliably.
			CompressionAutotune: AutotuneOptions{
				Mode:       AutotuneOff,
				CandidateK: []int{1, 2, 4, 8},
			},
			// Avoid default adaptive pause thresholds so publication/probing can be
			// observed reliably on slower CI hosts.
			DictAdaptiveRatio: -1,
			// Leave DictTrain.TrainBytes unset (0): auto mode should still train
			// dictionaries so dict compression can become active.
			DictTrain: TrainConfig{
				ExpectedUsefulBytes: 8 << 20,
			},
		},
		NotifyError: func(err error) {
			select {
			case bgErrCh <- err:
			default:
			}
		},
	}

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		_ = db.Close()
	})

	// Use realistic short structured records drawn from a shared vocabulary so
	// a trained dictionary genuinely beats the best legal non-dict block codec
	// on the disjoint holdout (after charging retained dictionary storage).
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

	// Phase 1: produce enough data in bounded checkpoints so the dict trainer
	// publishes reliably even on slow/2-core CI hosts.
	var stats map[string]string
	published := false
	checkPublished := func() bool {
		stats = db.Stats()
		if stats != nil {
			if v, ok := stats["treedb.cache.vlog_dict.last_applied_dict_id"]; ok {
				if id, err := strconv.ParseUint(v, 10, 64); err == nil && id > 0 {
					return true
				}
			}
		}
		return false
	}
	for base := 0; base < 4096; base += 512 {
		writeBatch(fmt.Sprintf("a%04d_", base), 512)
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint(phase1/%d): %v", base, err)
		}
		select {
		case err := <-bgErrCh:
			t.Fatalf("background error: %v", err)
		default:
		}
		if checkPublished() {
			published = true
			break
		}
	}

	deadline := time.Now().Add(20 * time.Second)
	for !published && time.Now().Before(deadline) {
		select {
		case err := <-bgErrCh:
			t.Fatalf("background error: %v", err)
		default:
		}
		if checkPublished() {
			published = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !published {
		stats = db.Stats()
		t.Fatalf("expected dict to publish under auto mode, got last_applied_dict_id=%q frames_attempted=%q",
			stats["treedb.cache.vlog_dict.last_applied_dict_id"],
			stats["treedb.cache.vlog_dict.frames_attempted"],
		)
	}
	// Phase 2: once the dict exists, write enough bytes to force an exploration
	// probe where the auto selector should try dict frames at least once.
	writeBatch("b", 16384) // ~4 MiB
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint(phase2): %v", err)
	}

	stats = db.Stats()
	if stats == nil {
		t.Fatalf("Stats: nil")
	}
	dictZSTDFrames, _ := strconv.ParseUint(stats["treedb.cache.vlog_auto.frames.dict"], 10, 64)
	dictLZ4Frames, _ := strconv.ParseUint(stats["treedb.cache.vlog_auto.frames.dict_lz4"], 10, 64)
	if dictZSTDFrames+dictLZ4Frames == 0 {
		t.Fatalf("expected auto mode to probe dict frames, got frames.dict=%q frames.dict_lz4=%q frames.block_lz4=%q frames.block_snappy=%q frames.block_minlz=%q frames.block_zstd=%q frames.off=%q last_applied_dict_id=%q",
			stats["treedb.cache.vlog_auto.frames.dict"],
			stats["treedb.cache.vlog_auto.frames.dict_lz4"],
			stats["treedb.cache.vlog_auto.frames.block_lz4"],
			stats["treedb.cache.vlog_auto.frames.block_snappy"],
			stats["treedb.cache.vlog_auto.frames.block_minlz"],
			stats["treedb.cache.vlog_auto.frames.block_zstd"],
			stats["treedb.cache.vlog_auto.frames.off"],
			stats["treedb.cache.vlog_dict.last_applied_dict_id"],
		)
	}
}
