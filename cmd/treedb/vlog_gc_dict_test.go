package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tree-db/compress/zstd"
	treedb "treedb.dev"
	treedbdb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
	"treedb.dev/internal/dictdb"
	"treedb.dev/internal/lockfile"
	"treedb.dev/internal/valuelog"
)

func TestOpenBackendForVlogGC_FailClosedAndDictCallbacks(t *testing.T) {
	t.Run("corrupt_format_json_fails_closed", func(t *testing.T) {
		dir := t.TempDir()
		// Use inline leaves so unfixed openBackendForVlogGC (which swallows
		// format.json decode errors and falls back to default opts) would
		// silently open read-write instead of failing closed.
		seedValueLogDB(t, dir, 12, false)

		vlogBefore := snapshotDirFileSizes(t, treedbdb.ValueLogDirPath(dir))
		leafBefore := snapshotDirFileSizes(t, treedbdb.LeafLogDirPath(dir))

		formatPath := filepath.Join(dir, "format.json")
		if err := os.WriteFile(formatPath, []byte("{corrupt-json"), 0o600); err != nil {
			t.Fatalf("write corrupt format.json: %v", err)
		}

		var (
			backend *treedbdb.DB
			cleanup func() error
			err     error
		)
		stderr := captureStderr(t, func() {
			backend, cleanup, err = openBackendForVlogGC(dir)
		})
		if err == nil {
			if cleanup != nil {
				_ = cleanup()
			} else if backend != nil {
				_ = backend.Close()
			}
			t.Fatal("openBackendForVlogGC succeeded with corrupt format.json; want fail-closed error")
		}
		if !strings.Contains(err.Error(), "format.json") {
			t.Fatalf("openBackendForVlogGC err=%v; want format.json error", err)
		}
		if strings.Contains(stderr, "warning: format config:") {
			t.Fatalf("openBackendForVlogGC used warning-only format config loader; stderr=%q", stderr)
		}

		assertDirFileSizesEqual(t, "value_vlog", treedbdb.ValueLogDirPath(dir), vlogBefore)
		assertDirFileSizesEqual(t, "leaf_vlog", treedbdb.LeafLogDirPath(dir), leafBefore)
	})

	t.Run("external_recovery_marker_blocks_open", func(t *testing.T) {
		dir := t.TempDir()
		seedOuterLeafValueLogDB(t, dir, 12)

		vlogBefore := snapshotDirFileSizes(t, treedbdb.ValueLogDirPath(dir))
		leafBefore := snapshotDirFileSizes(t, treedbdb.LeafLogDirPath(dir))

		markerPath := filepath.Join(dir, "external-recovery.json")
		if err := os.WriteFile(markerPath, []byte("{}\n"), 0o600); err != nil {
			t.Fatalf("write external-recovery.json: %v", err)
		}

		backend, cleanup, err := openBackendForVlogGC(dir)
		if err == nil {
			if cleanup != nil {
				_ = cleanup()
			} else if backend != nil {
				_ = backend.Close()
			}
			t.Fatal("openBackendForVlogGC succeeded with external-recovery.json marker; want refusal")
		}
		if !errors.Is(err, treedb.ErrExternalRecovery) {
			t.Fatalf("openBackendForVlogGC err=%v; want errors.Is(_, treedb.ErrExternalRecovery)", err)
		}

		assertDirFileSizesEqual(t, "value_vlog", treedbdb.ValueLogDirPath(dir), vlogBefore)
		assertDirFileSizesEqual(t, "leaf_vlog", treedbdb.LeafLogDirPath(dir), leafBefore)
	})

	t.Run("init_lock_blocks_open", func(t *testing.T) {
		dir := t.TempDir()
		seedOuterLeafValueLogDB(t, dir, 12)

		vlogBefore := snapshotDirFileSizes(t, treedbdb.ValueLogDirPath(dir))
		leafBefore := snapshotDirFileSizes(t, treedbdb.LeafLogDirPath(dir))

		initLockPath := filepath.Join(dir, "INIT.LOCK")
		lock, err := lockfile.Acquire(initLockPath)
		if errors.Is(err, lockfile.ErrUnsupported) {
			t.Skipf("lockfile unsupported: %v", err)
		}
		if err != nil {
			t.Fatalf("lockfile.Acquire(%s): %v", initLockPath, err)
		}
		defer func() { _ = lock.Close() }()

		backend, cleanup, err := openBackendForVlogGC(dir)
		if err == nil {
			if cleanup != nil {
				_ = cleanup()
			} else if backend != nil {
				_ = backend.Close()
			}
			t.Fatal("openBackendForVlogGC succeeded while INIT.LOCK is held; want lock refusal")
		}
		if !errors.Is(err, lockfile.ErrLocked) {
			t.Fatalf("openBackendForVlogGC err=%v; want errors.Is(_, lockfile.ErrLocked)", err)
		}

		assertDirFileSizesEqual(t, "value_vlog", treedbdb.ValueLogDirPath(dir), vlogBefore)
		assertDirFileSizesEqual(t, "leaf_vlog", treedbdb.LeafLogDirPath(dir), leafBefore)
	})

	t.Run("dictdb_leaf_and_value_vlog_gc_reopens_cleanly", func(t *testing.T) {
		dir := t.TempDir()
		live := seedOuterLeafValueLogDB(t, dir, 32)

		// Publish a real ZSTD dictionary into dictdb for the outer_leaf class
		// using OpenBackendWithCachedLeafLog so IndexOuterLeavesInValueLog writes
		// have an attached leaf page log.
		ctx := context.Background()
		dictBytes := buildVlogGCTestDict(t, "vlog-gc-outer-leaf", 101)
		seedBackend, seedCleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir, ReadOnly: false})
		if err != nil {
			t.Fatalf("OpenBackendWithCachedLeafLog(seed dict): %v", err)
		}
		store := dictdb.New(seedBackend)
		dictID, err := store.PutDictBytes(ctx, dictBytes)
		if err != nil {
			_ = seedCleanup()
			t.Fatalf("PutDictBytes: %v", err)
		}
		if err := store.SetCurrentForClass(ctx, "outer_leaf", dictID); err != nil {
			_ = seedCleanup()
			t.Fatalf("SetCurrentForClass: %v", err)
		}
		if err := store.SetLeafPayloadMode(ctx, dictID, false); err != nil {
			_ = seedCleanup()
			t.Fatalf("SetLeafPayloadMode: %v", err)
		}
		if err := seedCleanup(); err != nil {
			t.Fatalf("seedCleanup: %v", err)
		}

		leafBefore := snapshotDirFileSizes(t, treedbdb.LeafLogDirPath(dir))
		if len(leafBefore) == 0 {
			t.Fatal("expected leaf_vlog segment(s) for IndexOuterLeavesInValueLog DB")
		}

		// Append a dict-compressed unreferenced value_vlog segment (deadSeq)
		// followed by a newer segment (activeSeq) so deadSeq is closed/eligible
		// for ValueLogGC regardless of which segment IDs were written during seed.
		const (
			deadSeq   = 9001
			activeSeq = 9002
		)
		deadPath := appendDictCompressedValueLogSegment(t, treedbdb.ValueLogDirPath(dir), 0, deadSeq, 500_000, dictID, dictBytes, 16)
		activePath := appendDictCompressedValueLogSegment(t, treedbdb.ValueLogDirPath(dir), 0, activeSeq, 501_000, dictID, dictBytes, 4)

		backend, cleanup, err := openBackendForVlogGC(dir)
		if err != nil {
			t.Fatalf("openBackendForVlogGC: %v", err)
		}
		stats, err := backend.ValueLogGC(ctx, treedbdb.ValueLogGCOptions{})
		closeErr := cleanup()
		if err != nil {
			t.Fatalf("ValueLogGC: %v", err)
		}
		if closeErr != nil {
			t.Fatalf("cleanup: %v", closeErr)
		}
		if stats.SegmentsDeleted < 1 {
			t.Fatalf("SegmentsDeleted=%d want >= 1 (stats=%+v)", stats.SegmentsDeleted, stats)
		}
		if _, err := os.Stat(deadPath); !os.IsNotExist(err) {
			t.Fatalf("expected unreferenced dict-compressed segment %s to be deleted, stat err=%v", deadPath, err)
		}
		if _, err := os.Stat(activePath); err != nil {
			t.Fatalf("expected active segment %s to remain, stat err=%v", activePath, err)
		}
		assertDirFileSizesEqual(t, "leaf_vlog", treedbdb.LeafLogDirPath(dir), leafBefore)

		// Reopen cleanly read-only and verify all live keys and dict metadata.
		ro, err := treedb.Open(treedb.Options{Dir: dir, ReadOnly: true})
		if err != nil {
			t.Fatalf("reopen read-only after ValueLogGC: %v", err)
		}
		for k, want := range live {
			got, err := ro.Get([]byte(k))
			if err != nil {
				_ = ro.Close()
				t.Fatalf("Get(%q): %v", k, err)
			}
			if !bytes.Equal(got, want) {
				_ = ro.Close()
				t.Fatalf("Get(%q) mismatch: got=%dB want=%dB", k, len(got), len(want))
			}
		}
		if err := ro.Close(); err != nil {
			t.Fatalf("close read-only reopen: %v", err)
		}

		// Also verify dictdb metadata survived intact through OpenBackend.
		verifyBackend, verifyCleanup, err := openBackendForVlogGC(dir)
		if err != nil {
			t.Fatalf("openBackendForVlogGC(verify): %v", err)
		}
		defer func() { _ = verifyCleanup() }()
		vStore := dictdb.New(verifyBackend)
		gotClassDict, err := vStore.GetCurrentForClass(ctx, "outer_leaf")
		if err != nil {
			t.Fatalf("GetCurrentForClass(outer_leaf): %v", err)
		}
		if gotClassDict != dictID {
			t.Fatalf("GetCurrentForClass(outer_leaf)=%d want=%d", gotClassDict, dictID)
		}
		useRaw, ok, err := vStore.GetLeafPayloadMode(ctx, dictID)
		if err != nil {
			t.Fatalf("GetLeafPayloadMode(%d): %v", dictID, err)
		}
		if !ok || useRaw {
			t.Fatalf("GetLeafPayloadMode(%d)=(useRaw=%t, ok=%t) want=(false, true)", dictID, useRaw, ok)
		}
	})

	t.Run("bench_unsafe_profile_opens_for_vlog_gc", func(t *testing.T) {
		dir := t.TempDir()
		opts := treedb.OptionsForBenchmark(treedb.ProfileBenchUnsafe, dir)
		opts.DisableBackgroundPrune = true
		db, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("treedb.Open(bench_unsafe): %v", err)
		}
		if err := db.SetSync([]byte("k"), bytes.Repeat([]byte("v"), 64)); err != nil {
			_ = db.Close()
			t.Fatalf("SetSync: %v", err)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		backend, cleanup, err := openBackendForVlogGC(dir)
		if err != nil {
			t.Fatalf("openBackendForVlogGC(bench_unsafe): %v", err)
		}
		defer func() { _ = cleanup() }()
		if _, err := backend.ValueLogGC(context.Background(), treedbdb.ValueLogGCOptions{DryRun: true}); err != nil {
			t.Fatalf("ValueLogGC(dry-run) on bench_unsafe: %v", err)
		}
	})

	t.Run("profileless_backend_store_opens_for_vlog_gc", func(t *testing.T) {
		dir := t.TempDir()
		backendDir := resolveMainDBDir(dir)
		rawOpts := treedbdb.Options{
			Dir:                        backendDir,
			DisableBackgroundPrune:     true,
			IndexOuterLeavesInValueLog: false,
		}
		raw, err := treedbdb.Open(rawOpts)
		if err != nil {
			t.Fatalf("treedbdb.Open(profile-less): %v", err)
		}
		if err := raw.SetSync([]byte("k"), bytes.Repeat([]byte("p"), 64)); err != nil {
			_ = raw.Close()
			t.Fatalf("SetSync: %v", err)
		}
		if err := raw.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		// Ensure format.json exists and has empty DurabilityProfile.
		cfg, ok, err := treedbdb.LoadFormatConfig(backendDir)
		if err != nil {
			t.Fatalf("LoadFormatConfig: %v", err)
		}
		if ok && cfg.DurabilityProfile != "" {
			cfg.DurabilityProfile = ""
			if err := treedbdb.SaveFormatConfig(backendDir, cfg); err != nil {
				t.Fatalf("SaveFormatConfig: %v", err)
			}
		} else if !ok {
			if err := treedbdb.SaveFormatConfig(backendDir, treedbdb.FormatConfig{}); err != nil {
				t.Fatalf("SaveFormatConfig(empty): %v", err)
			}
		}

		// Verify external-recovery marker (including dangling symlink) still blocks profile-less stores.
		markerPath := filepath.Join(dir, "external-recovery.json")
		if err := os.Symlink(filepath.Join(dir, "nonexistent-target.json"), markerPath); err != nil {
			t.Fatalf("symlink dangling external-recovery.json: %v", err)
		}
		if b, cl, err := openBackendForVlogGC(dir); err == nil {
			if cl != nil {
				_ = cl()
			} else if b != nil {
				_ = b.Close()
			}
			t.Fatal("openBackendForVlogGC succeeded on profile-less store with dangling external-recovery.json symlink")
		} else if !errors.Is(err, treedb.ErrExternalRecovery) {
			t.Fatalf("dangling symlink err=%v, want treedb.ErrExternalRecovery", err)
		}
		_ = os.Remove(markerPath)

		if err := os.WriteFile(markerPath, []byte("{}\n"), 0o600); err != nil {
			t.Fatalf("write external-recovery.json: %v", err)
		}
		if b, cl, err := openBackendForVlogGC(dir); err == nil {
			if cl != nil {
				_ = cl()
			} else if b != nil {
				_ = b.Close()
			}
			t.Fatal("openBackendForVlogGC succeeded on profile-less store with external-recovery.json")
		} else if !errors.Is(err, treedb.ErrExternalRecovery) {
			t.Fatalf("err=%v, want treedb.ErrExternalRecovery", err)
		}
		_ = os.Remove(markerPath)

		backend, cleanup, err := openBackendForVlogGC(dir)
		if err != nil {
			t.Fatalf("openBackendForVlogGC(profile-less): %v", err)
		}
		defer func() { _ = cleanup() }()
		if _, err := backend.ValueLogGC(context.Background(), treedbdb.ValueLogGCOptions{DryRun: true}); err != nil {
			t.Fatalf("ValueLogGC(dry-run) on profile-less: %v", err)
		}
	})

	t.Run("profileless_backend_store_exercises_dict_callbacks", func(t *testing.T) {
		dir := t.TempDir()
		backendDir := resolveMainDBDir(dir)
		ctx := context.Background()

		// Seed a genuinely profile-less store with outer leaves in leaf_vlog.
		rawOpts := treedbdb.Options{
			Dir:                        backendDir,
			DisableBackgroundPrune:     true,
			IndexOuterLeavesInValueLog: true,
		}
		raw, err := treedbdb.Open(rawOpts)
		if err != nil {
			t.Fatalf("treedbdb.Open(profile-less outer-leaf): %v", err)
		}
		leafDir := treedbdb.LeafLogDirPath(dir)
		if err := os.MkdirAll(leafDir, 0o755); err != nil {
			_ = raw.Close()
			t.Fatalf("MkdirAll(%s): %v", leafDir, err)
		}
		leafFileID, err := valuelog.EncodeFileID(valuelog.ReservedLeafLogLaneID, 1)
		if err != nil {
			_ = raw.Close()
			t.Fatalf("EncodeFileID: %v", err)
		}
		leafWriter, err := valuelog.NewWriter(valuelog.SegmentPath(leafDir, leafFileID), leafFileID)
		if err != nil {
			_ = raw.Close()
			t.Fatalf("valuelog.NewWriter(leaf): %v", err)
		}
		if err := raw.RegisterValueLogSegment(valuelog.SegmentPath(leafDir, leafFileID), leafFileID); err != nil {
			_ = leafWriter.Close()
			_ = raw.Close()
			t.Fatalf("RegisterValueLogSegment(leaf): %v", err)
		}
		leafLog := &testVlogGCLeafPageLog{w: leafWriter, fileID: leafFileID}
		raw.SetLeafPageLog(leafLog)
		live := make(map[string][]byte, 128)
		for i := 0; i < 128; i++ {
			k := fmt.Sprintf("prof-less-%04d", i)
			v := bytes.Repeat([]byte(fmt.Sprintf("vlog-gc-profileless-outer-leaf-sample-payload-prefix-0123456789-%04d-", i)), 4)
			if err := raw.SetSync([]byte(k), v); err != nil {
				_ = leafWriter.Close()
				_ = raw.Close()
				t.Fatalf("SetSync(%q): %v", k, err)
			}
			live[k] = v
		}
		// Store an outer_leaf ZSTD dictionary in dictdb metadata in the same
		// session without emitting any source log frame referencing it.
		dictBytes := buildVlogGCTestDict(t, "vlog-gc-profileless-outer-leaf", 103)
		store := dictdb.New(raw)
		dictID, err := store.PutDictBytes(ctx, dictBytes)
		if err != nil {
			_ = leafWriter.Close()
			_ = raw.Close()
			t.Fatalf("PutDictBytes: %v", err)
		}
		if err := store.SetCurrentForClass(ctx, "outer_leaf", dictID); err != nil {
			_ = leafWriter.Close()
			_ = raw.Close()
			t.Fatalf("SetCurrentForClass: %v", err)
		}
		if err := store.SetLeafPayloadMode(ctx, dictID, false); err != nil {
			_ = leafWriter.Close()
			_ = raw.Close()
			t.Fatalf("SetLeafPayloadMode: %v", err)
		}
		if err := raw.Checkpoint(); err != nil {
			_ = leafWriter.Close()
			_ = raw.Close()
			t.Fatalf("Checkpoint: %v", err)
		}
		if err := leafWriter.Close(); err != nil {
			_ = raw.Close()
			t.Fatalf("leafWriter.Close: %v", err)
		}
		if err := raw.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		// Assert the fixture is genuinely profile-less so openBackendForVlogGC
		// takes the profile-less branch.
		cfg, ok, err := treedbdb.LoadFormatConfig(backendDir)
		if err != nil || !ok {
			t.Fatalf("LoadFormatConfig: ok=%t err=%v", ok, err)
		}
		if cfg.DurabilityProfile != "" {
			t.Fatalf("DurabilityProfile = %q, want empty (profile-less fixture)", cfg.DurabilityProfile)
		}

		backend, cleanup, err := openBackendForVlogGC(dir)
		if err != nil {
			t.Fatalf("openBackendForVlogGC(profile-less with dict): %v", err)
		}
		if _, err := backend.CompactStorage(ctx, treedbdb.CompactStorageOptions{
			Mode: treedbdb.CompactStorageExhaustive,
		}); err != nil {
			_ = cleanup()
			t.Fatalf("CompactStorage(profile-less): %v", err)
		}
		for k, want := range live {
			got, err := backend.Get([]byte(k))
			if err != nil {
				_ = cleanup()
				t.Fatalf("Get(%q) after CompactStorage: %v", k, err)
			}
			if !bytes.Equal(got, want) {
				_ = cleanup()
				t.Fatalf("Get(%q) mismatch: got=%dB want=%dB", k, len(got), len(want))
			}
		}
		if err := cleanup(); err != nil {
			t.Fatalf("cleanup(profile-less with dict): %v", err)
		}

		// Verify at least one compacted leaf_vlog frame carries dictID, which
		// is only possible if openBackendForVlogGC wired the dictdb callbacks.
		if !leafLogContainsDictID(t, treedbdb.LeafLogDirPath(dir), dictID) {
			t.Fatalf("no leaf_vlog frame used class-selected dictID=%d after profile-less CompactStorage", dictID)
		}
	})
}

func seedOuterLeafValueLogDB(t *testing.T, dir string, count int) map[string][]byte {
	t.Helper()
	return seedValueLogDB(t, dir, count, true)
}

func seedValueLogDB(t *testing.T, dir string, count int, outerLeaves bool) map[string][]byte {
	t.Helper()
	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, dir)
	opts.IndexOuterLeavesInValueLog = outerLeaves
	opts.ValueLog.PointerThreshold = 1
	opts.ValueLog.ForcePointers = true
	opts.DisableBackgroundPrune = true

	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	live := make(map[string][]byte, count)
	for i := 0; i < count; i++ {
		k := fmt.Sprintf("live-%04d", i)
		v := bytes.Repeat([]byte(fmt.Sprintf("payload-%04d-shared-dict-template-", i)), 16)
		if err := db.SetSync([]byte(k), v); err != nil {
			_ = db.Close()
			t.Fatalf("SetSync(%q): %v", k, err)
		}
		live[k] = v
	}
	if err := db.Checkpoint(); err != nil {
		_ = db.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	return live
}

func buildVlogGCTestDict(t *testing.T, seed string, id uint32) []byte {
	t.Helper()
	samples := make([][]byte, 32)
	for i := range samples {
		samples[i] = append(
			bytes.Repeat([]byte(seed+"-sample-payload-prefix-0123456789-"), 12),
			[]byte(fmt.Sprintf("rec-%04d-val-%06d", i, i*41))...,
		)
	}
	dictBytes, err := zstd.BuildDict(zstd.BuildDictOptions{
		ID:       id,
		Contents: samples,
		History:  samples[0],
		Offsets:  [3]int{1, 4, 8},
		Level:    zstd.SpeedFastest,
	})
	if err != nil || len(dictBytes) == 0 {
		t.Fatalf("zstd.BuildDict(%s): len=%d err=%v", seed, len(dictBytes), err)
	}
	return dictBytes
}

func appendDictCompressedValueLogSegment(
	t *testing.T,
	vlogDir string,
	lane, seq uint32,
	baseRID uint64,
	dictID uint64,
	dictBytes []byte,
	count int,
) string {
	t.Helper()
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll(%s): %v", vlogDir, err)
	}
	fileID, err := valuelog.EncodeFileID(lane, seq)
	if err != nil {
		t.Fatalf("EncodeFileID(%d, %d): %v", lane, seq, err)
	}
	path := valuelog.SegmentPath(vlogDir, fileID)
	w, err := valuelog.NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("valuelog.NewWriter(%s): %v", path, err)
	}
	w.SetKeepPolicy(0, 0, 0)
	recs := make([]valuelog.Record, count)
	for i := range recs {
		recs[i] = valuelog.Record{
			RID: baseRID + uint64(i),
			Value: append(
				bytes.Repeat([]byte("vlog-gc-outer-leaf-sample-payload-prefix-0123456789-"), 12),
				[]byte(fmt.Sprintf("rec-%04d-val-%06d", i, i*41))...,
			),
		}
	}
	if _, stats, err := w.AppendFrameWithStats(dictID, dictBytes, recs); err != nil {
		_ = w.Close()
		t.Fatalf("AppendFrameWithStats(%s): %v", path, err)
	} else if !stats.Kept {
		_ = w.Close()
		t.Fatalf("expected dict-compressed frame in %s to be kept, got stats=%+v", path, stats)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close(%s): %v", path, err)
	}
	return path
}

func snapshotDirFileSizes(t *testing.T, dir string) map[string]int64 {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		t.Fatalf("ReadDir(%s): %v", dir, err)
	}
	out := make(map[string]int64, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			t.Fatalf("Info(%s/%s): %v", dir, entry.Name(), err)
		}
		out[entry.Name()] = info.Size()
	}
	return out
}

func assertDirFileSizesEqual(t *testing.T, label, dir string, want map[string]int64) {
	t.Helper()
	got := snapshotDirFileSizes(t, dir)
	if len(got) != len(want) {
		t.Fatalf("%s files changed: got=%v want=%v", label, got, want)
	}
	for name, wantSize := range want {
		if gotSize, ok := got[name]; !ok || gotSize != wantSize {
			t.Fatalf("%s file %s changed: got=(%d,%t) want=(%d,true)", label, name, gotSize, ok, wantSize)
		}
	}
}

func captureStderr(t *testing.T, fn func()) string {
	t.Helper()
	old := os.Stderr
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe stderr: %v", err)
	}
	os.Stderr = w
	defer func() {
		os.Stderr = old
	}()

	var buf bytes.Buffer
	readErr := make(chan error, 1)
	go func() {
		_, err := io.Copy(&buf, r)
		readErr <- err
	}()

	fn()
	if err := w.Close(); err != nil {
		t.Fatalf("close stderr pipe writer: %v", err)
	}
	if err := <-readErr; err != nil {
		t.Fatalf("read stderr pipe: %v", err)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("close stderr pipe reader: %v", err)
	}
	return buf.String()
}

func leafLogContainsDictID(t *testing.T, leafDir string, wantDictID uint64) bool {
	t.Helper()
	entries, err := os.ReadDir(leafDir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", leafDir, err)
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".log") {
			continue
		}
		path := filepath.Join(leafDir, entry.Name())
		f, err := os.Open(path)
		if err != nil {
			t.Fatalf("open %s: %v", path, err)
		}
		for {
			var header [valuelog.HeaderSize]byte
			_, err := io.ReadFull(f, header[:])
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				_ = f.Close()
				t.Fatalf("read header %s: %v", path, err)
			}
			bodyLen := binary.LittleEndian.Uint32(header[16:20])
			body := make([]byte, int(bodyLen))
			if _, err := io.ReadFull(f, body); err != nil {
				_ = f.Close()
				t.Fatalf("read body %s: %v", path, err)
			}
			if len(body) >= valuelog.FrameHeaderSize && body[0] == valuelog.FrameVersion {
				if frameHeader, _, _, _, err := valuelog.DecodeFrame(body); err == nil && frameHeader.DictID == wantDictID {
					_ = f.Close()
					return true
				}
			}
		}
		_ = f.Close()
	}
	return false
}

type testVlogGCLeafPageLog struct {
	w       *valuelog.Writer
	fileID  uint32
	nextRID uint64
}

func (l *testVlogGCLeafPageLog) AppendLeafPage(leafPage []byte) (page.LeafLogPtr, error) {
	l.nextRID++
	ptr, err := l.w.Append(0, nil, l.nextRID, leafPage)
	if err != nil {
		return page.LeafLogPtr{}, err
	}
	return page.LeafLogPtr{
		FileID:           l.fileID,
		Offset:           ptr.Offset,
		RecordLengthHint: ptr.Length,
	}, nil
}

func (l *testVlogGCLeafPageLog) Flush() error { return l.w.Flush() }
func (l *testVlogGCLeafPageLog) Sync() error  { return l.w.Sync() }
