package kv_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/crypto"
	"treedb.dev/readonly"
)

func copyFileRawForStoreIDTest(t *testing.T, src, dst string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(dst), err)
	}
	in, err := os.Open(src)
	if err != nil {
		t.Fatalf("open %s: %v", src, err)
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("create %s: %v", dst, err)
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		t.Fatalf("copy %s -> %s: %v", src, dst, err)
	}
	if err := out.Close(); err != nil {
		t.Fatalf("close %s: %v", dst, err)
	}
}

func copyDirExcludingWALForStoreIDTest(t *testing.T, srcDir, dstDir string) {
	t.Helper()
	err := filepath.WalkDir(srcDir, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(srcDir, path)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}
		if d.IsDir() {
			if rel == "wal" || filepath.Base(rel) == "wal" {
				return filepath.SkipDir
			}
			return os.MkdirAll(filepath.Join(dstDir, rel), 0o755)
		}
		if filepath.Base(rel) == "LOCK" {
			return nil
		}
		copyFileRawForStoreIDTest(t, path, filepath.Join(dstDir, rel))
		return nil
	})
	if err != nil {
		t.Fatalf("copy dir %s -> %s: %v", srcDir, dstDir, err)
	}
}

func listWALSegmentFilesForStoreIDTest(t *testing.T, dir string) []string {
	t.Helper()
	walDir := filepath.Join(dir, "wal")
	entries, err := os.ReadDir(walDir)
	if err != nil {
		t.Fatalf("readdir %s: %v", walDir, err)
	}
	var out []string
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if commitlog.IsCommandSegmentName(entry.Name()) {
			info, err := entry.Info()
			if err != nil {
				t.Fatalf("stat %s: %v", entry.Name(), err)
			}
			if info.Size() > 0 {
				out = append(out, filepath.Join(walDir, entry.Name()))
			}
		}
	}
	return out
}

// Capture the synced journal before Close checkpoints the database and
// can retire or truncate stream segments. A preallocated fixed segment can
// remain nonempty even after checkpoint, masking a missing replay fixture.
func snapshotWithStoreIDJournal(t *testing.T, dir string) string {
	t.Helper()
	image := t.TempDir()
	copyDirForCrashReplay(t, dir, image)
	return image
}

func TestStoreIDForeignWALRejectedOnOpen(t *testing.T) {
	dirA := t.TempDir()
	dirB := t.TempDir()

	optsA := treedb.OptionsFor(treedb.ProfileDurable, dirA)
	dbA, err := treedb.Open(optsA)
	if err != nil {
		t.Fatalf("open dbA: %v", err)
	}
	if err := dbA.SetSync([]byte("keyA"), []byte("valA")); err != nil {
		_ = dbA.Close()
		t.Fatalf("dbA SetSync: %v", err)
	}
	if err := dbA.Close(); err != nil {
		t.Fatalf("close dbA: %v", err)
	}

	optsB := treedb.OptionsFor(treedb.ProfileDurable, dirB)
	dbB, err := treedb.Open(optsB)
	if err != nil {
		t.Fatalf("open dbB: %v", err)
	}
	if err := dbB.SetSync([]byte("keyB"), []byte("valB")); err != nil {
		_ = dbB.Close()
		t.Fatalf("dbB SetSync: %v", err)
	}
	dirB = snapshotWithStoreIDJournal(t, dirB)
	if err := dbB.Close(); err != nil {
		t.Fatalf("close dbB: %v", err)
	}

	storeIDA, okA, err := db.LoadPersistedStoreID(dirA)
	if err != nil || !okA || storeIDA == 0 {
		t.Fatalf("dbA persisted store_id=(%d, %v, %v), want non-zero", storeIDA, okA, err)
	}
	storeIDB, okB, err := db.LoadPersistedStoreID(dirB)
	if err != nil || !okB || storeIDB == 0 {
		t.Fatalf("dbB persisted store_id=(%d, %v, %v), want non-zero", storeIDB, okB, err)
	}
	if storeIDA == storeIDB {
		t.Fatalf("expected distinct minted StoreIDs for dbA and dbB, got %d", storeIDA)
	}

	walB := listWALSegmentFilesForStoreIDTest(t, dirB)
	if len(walB) == 0 {
		t.Fatalf("expected at least one non-empty WAL segment in dbB")
	}
	walBStoreID, err := commitlog.ReadSegmentStoreID(walB[0], commitlog.Options{})
	if err != nil {
		t.Fatalf("ReadSegmentStoreID(walB): %v", err)
	}
	if walBStoreID != storeIDB {
		t.Fatalf("walB StoreID=%d, want %d", walBStoreID, storeIDB)
	}

	// Copy dbB's WAL segment into dbA's wal/ directory as a higher sequence.
	foreignPath := filepath.Join(dirA, "wal", commitlog.CommandSegmentName(0, 999))
	copyFileRawForStoreIDTest(t, walB[0], foreignPath)
	foreignBefore, err := os.ReadFile(foreignPath)
	if err != nil {
		t.Fatalf("read foreign WAL before open: %v", err)
	}

	// Opening dbA must fail closed with ErrStoreIdentityMismatch without
	// replaying or deleting the foreign WAL segment.
	if reopened, err := treedb.Open(optsA); err == nil {
		_ = reopened.Close()
		t.Fatalf("expected ErrStoreIdentityMismatch opening dbA with dbB WAL, got nil")
	} else if !errors.Is(err, treedb.ErrStoreIdentityMismatch) {
		t.Fatalf("open dbA with foreign WAL error=%v, want ErrStoreIdentityMismatch", err)
	}

	foreignAfter, err := os.ReadFile(foreignPath)
	if err != nil {
		t.Fatalf("foreign WAL unexpectedly removed/unreadable after mismatch: %v", err)
	}
	if !bytes.Equal(foreignBefore, foreignAfter) {
		t.Fatalf("foreign WAL bytes were modified during rejected open")
	}

	// Removing the foreign WAL segment restores clean open with zero foreign replay.
	if err := os.Remove(foreignPath); err != nil {
		t.Fatalf("remove foreign WAL: %v", err)
	}
	reopened, err := treedb.Open(optsA)
	if err != nil {
		t.Fatalf("reopen dbA after removing foreign WAL: %v", err)
	}
	defer reopened.Close()

	gotA, err := reopened.Get([]byte("keyA"))
	if err != nil || string(gotA) != "valA" {
		t.Fatalf("keyA=(%q, %v), want (\"valA\", nil)", gotA, err)
	}
	gotB, err := reopened.Get([]byte("keyB"))
	if err != nil || gotB != nil {
		t.Fatalf("foreign keyB=(%q, %v), want (nil, nil)", gotB, err)
	}
}

func TestStoreIDFormatConfigMismatchRejectedOnOpen(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileDurable, dir)
	d, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if err := d.SetSync([]byte("k"), []byte("v")); err != nil {
		_ = d.Close()
		t.Fatalf("SetSync: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	formatPath := filepath.Join(dir, "format.json")
	raw, err := os.ReadFile(formatPath)
	if err != nil {
		t.Fatalf("read format.json: %v", err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal format.json: %v", err)
	}
	origID, ok, err := db.LoadPersistedStoreID(dir)
	if err != nil || !ok || origID == 0 {
		t.Fatalf("LoadPersistedStoreID=(%d, %v, %v)", origID, ok, err)
	}
	mutatedID := origID ^ 0x55aa
	if mutatedID == 0 {
		mutatedID = origID ^ 0x1
	}
	doc["store_id"] = mutatedID
	delete(doc, "integrity_sha256")
	mutated, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		t.Fatalf("marshal mutated format.json: %v", err)
	}
	if err := os.WriteFile(formatPath, mutated, 0o600); err != nil {
		t.Fatalf("write mutated format.json: %v", err)
	}

	for _, ignoreCfg := range []bool{false, true} {
		openOpts := treedb.OptionsFor(treedb.ProfileDurable, dir)
		openOpts.IgnoreFormatConfig = ignoreCfg
		if reopened, err := treedb.Open(openOpts); err == nil {
			_ = reopened.Close()
			t.Fatalf("IgnoreFormatConfig=%v: expected ErrStoreIdentityMismatch, got nil", ignoreCfg)
		} else if !errors.Is(err, treedb.ErrStoreIdentityMismatch) {
			t.Fatalf("IgnoreFormatConfig=%v: err=%v, want ErrStoreIdentityMismatch", ignoreCfg, err)
		}
	}
}

func TestStoreIDRebindMintsFreshIdentity(t *testing.T) {
	srcDir := t.TempDir()
	optsSrc := treedb.OptionsFor(treedb.ProfileDurable, srcDir)
	srcDB, err := treedb.Open(optsSrc)
	if err != nil {
		t.Fatalf("open src: %v", err)
	}
	if err := srcDB.SetSync([]byte("k1"), []byte("v1")); err != nil {
		_ = srcDB.Close()
		t.Fatalf("SetSync k1: %v", err)
	}
	if err := srcDB.Checkpoint(); err != nil {
		_ = srcDB.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := srcDB.SetSync([]byte("k2"), []byte("v2")); err != nil {
		_ = srcDB.Close()
		t.Fatalf("SetSync k2: %v", err)
	}
	srcDir = snapshotWithStoreIDJournal(t, srcDir)
	if err := srcDB.Close(); err != nil {
		t.Fatalf("close src: %v", err)
	}

	origID, ok, err := db.LoadPersistedStoreID(srcDir)
	if err != nil || !ok || origID == 0 {
		t.Fatalf("src LoadPersistedStoreID=(%d, %v, %v)", origID, ok, err)
	}
	srcWALs := listWALSegmentFilesForStoreIDTest(t, srcDir)
	if len(srcWALs) == 0 {
		t.Fatalf("expected non-empty WAL segment in srcDir")
	}

	reboundDir := t.TempDir()
	copyDirExcludingWALForStoreIDTest(t, srcDir, reboundDir)
	if err := os.MkdirAll(filepath.Join(reboundDir, "wal"), 0o755); err != nil {
		t.Fatalf("mkdir rebound wal: %v", err)
	}

	if err := db.RebindDurableRootSnapshotV1(reboundDir); err != nil {
		t.Fatalf("RebindDurableRootSnapshotV1: %v", err)
	}

	newID, ok, err := db.LoadPersistedStoreID(reboundDir)
	if err != nil || !ok || newID == 0 {
		t.Fatalf("rebound LoadPersistedStoreID=(%d, %v, %v)", newID, ok, err)
	}
	if newID == origID {
		t.Fatalf("expected rebind to mint fresh StoreID != %d, got same", origID)
	}

	// Verify readonly package opens the rebound StoreID-bearing durable root cleanly.
	ro, err := readonly.Open(readonly.Options{Dir: reboundDir})
	if err != nil {
		t.Fatalf("readonly.Open(reboundDir): %v", err)
	}
	roVal, err := ro.Get([]byte("k1"))
	if err != nil || string(roVal) != "v1" {
		_ = ro.Close()
		t.Fatalf("readonly Get(k1)=(%q, %v), want (\"v1\", nil)", roVal, err)
	}
	if err := ro.Close(); err != nil {
		t.Fatalf("readonly.Close(reboundDir): %v", err)
	}

	// Injecting the source store's WAL into the rebound store must fail closed.
	oldWALPath := filepath.Join(reboundDir, "wal", filepath.Base(srcWALs[len(srcWALs)-1]))
	copyFileRawForStoreIDTest(t, srcWALs[len(srcWALs)-1], oldWALPath)
	optsRebound := treedb.OptionsFor(treedb.ProfileDurable, reboundDir)
	if reopened, err := treedb.Open(optsRebound); err == nil {
		_ = reopened.Close()
		t.Fatalf("expected ErrStoreIdentityMismatch opening rebound store with source WAL, got nil")
	} else if !errors.Is(err, treedb.ErrStoreIdentityMismatch) {
		t.Fatalf("open rebound store with source WAL error=%v, want ErrStoreIdentityMismatch", err)
	}

	if err := os.Remove(oldWALPath); err != nil {
		t.Fatalf("remove old WAL: %v", err)
	}
	reopened, err := treedb.Open(optsRebound)
	if err != nil {
		t.Fatalf("open rebound store: %v", err)
	}
	got, err := reopened.Get([]byte("k1"))
	if err != nil || string(got) != "v1" {
		_ = reopened.Close()
		t.Fatalf("rebound k1=(%q, %v), want (\"v1\", nil)", got, err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("close rebound store: %v", err)
	}
}

func TestStoreIDFixedWALHeaderBitFlipReturnsErrCorrupt(t *testing.T) {
	if !commitlog.FixedWALCreationSupported() {
		t.Skip("fixed WAL creation unsupported on this platform")
	}
	walDir := t.TempDir()
	const wantStoreID uint64 = 0x1122334455667788
	j, err := commitlog.OpenCommandJournal(walDir, commitlog.CommandJournalOptions{
		AllowFixedOnAPFS: true,
		StoreID:          wantStoreID,
	})
	if err != nil {
		t.Fatalf("OpenCommandJournal: %v", err)
	}
	lsn, err := j.AppendCommand(commitlog.CommandEnvelope{
		Version:         commitlog.CommandFrameVersionV2,
		DurabilityClass: commitlog.CommandDurabilityDurable,
		Kind:            commitlog.CommandKindRawKVBatch,
		Scope:           commitlog.CommandScopeRawKV,
		PayloadFormat:   commitlog.PayloadFormatRawKVBatchV1,
		Payload:         mustEncodeRawKVPayloadForStoreIDTest(t, []byte("k"), []byte("v")),
	})
	if err != nil || lsn == 0 {
		_ = j.Close()
		t.Fatalf("AppendCommand: lsn=%d err=%v", lsn, err)
	}
	if err := j.Sync(); err != nil {
		_ = j.Close()
		t.Fatalf("Sync: %v", err)
	}
	segPath := j.Path()
	if err := j.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	gotID, err := commitlog.ReadSegmentStoreID(segPath, commitlog.Options{})
	if err != nil {
		t.Fatalf("ReadSegmentStoreID(before flip): %v", err)
	}
	if gotID != wantStoreID {
		t.Fatalf("ReadSegmentStoreID=%#x, want %#x", gotID, wantStoreID)
	}

	// Flip 1 bit inside the StoreID bytes (offset 56 for fixed WAL, or offset 16 for stream).
	f, err := os.OpenFile(segPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("open segment for bit flip: %v", err)
	}
	fixed, err := commitlog.HasFixedWALMagic(f)
	if err != nil {
		_ = f.Close()
		t.Fatalf("HasFixedWALMagic: %v", err)
	}
	flipOffset := int64(16)
	if fixed {
		flipOffset = 56
	}
	var b [1]byte
	if _, err := f.ReadAt(b[:], flipOffset); err != nil {
		_ = f.Close()
		t.Fatalf("ReadAt(%d): %v", flipOffset, err)
	}
	b[0] ^= 0x01
	if _, err := f.WriteAt(b[:], flipOffset); err != nil {
		_ = f.Close()
		t.Fatalf("WriteAt(%d): %v", flipOffset, err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close segment after flip: %v", err)
	}

	if _, err := commitlog.ReadSegmentStoreID(segPath, commitlog.Options{}); !errors.Is(err, commitlog.ErrCorrupt) {
		t.Fatalf("ReadSegmentStoreID(after bit-flip) err=%v, want ErrCorrupt", err)
	}

	// Verify DB open fails with ErrCorrupt rather than ErrStoreIdentityMismatch
	// when a WAL segment has a bit-flip in its StoreID header.
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileDurable, dir)
	d, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	if err := d.SetSync([]byte("k"), []byte("v")); err != nil {
		_ = d.Close()
		t.Fatalf("SetSync: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}
	copyFileRawForStoreIDTest(t, segPath, filepath.Join(dir, "wal", commitlog.CommandSegmentName(0, 777)))
	if reopened, err := treedb.Open(opts); err == nil {
		_ = reopened.Close()
		t.Fatalf("expected ErrCorrupt opening db with bit-flipped WAL StoreID, got nil")
	} else {
		if !errors.Is(err, commitlog.ErrCorrupt) {
			t.Fatalf("open with bit-flipped WAL StoreID err=%v, want ErrCorrupt", err)
		}
		if errors.Is(err, treedb.ErrStoreIdentityMismatch) {
			t.Fatalf("bit-flipped WAL StoreID must fail as ErrCorrupt, not ErrStoreIdentityMismatch: %v", err)
		}
	}
}

func TestStoreIDStreamCommandWALAndRawKVCompat(t *testing.T) {
	// 1. Raw-KV stream segment must remain untouched (StoreID == 0) and readable via ReadBatch.
	rawPath := filepath.Join(t.TempDir(), "raw.log")
	rw, err := commitlog.NewWriter(rawPath)
	if err != nil {
		t.Fatalf("NewWriter raw: %v", err)
	}
	if err := rw.Append(commitlog.Record{Op: commitlog.OpSetInline, Key: []byte("rk"), Value: []byte("rv"), Seq: 1}); err != nil {
		_ = rw.Close()
		t.Fatalf("Append raw: %v", err)
	}
	if err := rw.Close(); err != nil {
		t.Fatalf("Close raw: %v", err)
	}
	if sid, err := commitlog.ReadSegmentStoreID(rawPath, commitlog.Options{}); err != nil || sid != 0 {
		t.Fatalf("raw segment StoreID=(%d, %v), want (0, nil)", sid, err)
	}
	rr, err := commitlog.NewReader(rawPath)
	if err != nil {
		t.Fatalf("NewReader raw: %v", err)
	}
	recs, err := rr.ReadBatch()
	_ = rr.Close()
	if err != nil || len(recs) != 1 || string(recs[0].Key) != "rk" {
		t.Fatalf("ReadBatch raw=(%v, %v), want 1 record", recs, err)
	}

	// 2. Stream Command WAL V2 segment carries StoreID, stays readable by ScanCommandFramesV2,
	//    and detects StoreID bit-flip as ErrCorrupt.
	streamPath := filepath.Join(t.TempDir(), "commit-l0-000001.log")
	const streamStoreID uint64 = 0xfedcba9876543210
	sw, err := commitlog.NewWriterWithOptions(streamPath, commitlog.Options{StoreID: streamStoreID})
	if err != nil {
		t.Fatalf("NewWriterWithOptions stream: %v", err)
	}
	env := commitlog.CommandEnvelope{
		Version:         commitlog.CommandFrameVersionV2,
		DurabilityClass: commitlog.CommandDurabilityDurable,
		LSN:             1,
		Kind:            commitlog.CommandKindRawKVBatch,
		Scope:           commitlog.CommandScopeRawKV,
		PayloadFormat:   commitlog.PayloadFormatRawKVBatchV1,
		Payload:         mustEncodeRawKVPayloadForStoreIDTest(t, []byte("sk"), []byte("sv")),
	}
	if err := sw.AppendCommandV2(env); err != nil {
		_ = sw.Close()
		t.Fatalf("AppendCommandV2 stream: %v", err)
	}
	if err := sw.Close(); err != nil {
		t.Fatalf("Close stream: %v", err)
	}
	gotID, err := commitlog.ReadSegmentStoreID(streamPath, commitlog.Options{})
	if err != nil || gotID != streamStoreID {
		t.Fatalf("stream ReadSegmentStoreID=(%#x, %v), want (%#x, nil)", gotID, err, streamStoreID)
	}
	frames, err := commitlog.ScanCommandFramesV2(streamPath, commitlog.Options{})
	if err != nil || len(frames) != 1 || frames[0].LSN != 1 {
		t.Fatalf("ScanCommandFramesV2=(%d frames, %v), want 1 frame", len(frames), err)
	}
	// Flip a bit in the stream StoreID payload (offset 16 = 8B segment header + 8B magic).
	rawBytes, err := os.ReadFile(streamPath)
	if err != nil {
		t.Fatalf("ReadFile stream: %v", err)
	}
	rawBytes[16] ^= 0x80
	if err := os.WriteFile(streamPath, rawBytes, 0o600); err != nil {
		t.Fatalf("WriteFile flipped stream: %v", err)
	}
	if _, err := commitlog.ReadSegmentStoreID(streamPath, commitlog.Options{}); !errors.Is(err, commitlog.ErrCorrupt) {
		t.Fatalf("flipped stream ReadSegmentStoreID err=%v, want ErrCorrupt", err)
	}
}

func TestStoreIDLegacyZeroUnboundCompatible(t *testing.T) {
	// Legacy format.json versions 2, 3, and 4 without store_id decode with StoreID == 0.
	for _, body := range []string{
		`{"version":2}`,
		`{"version":3,"required_features":["freelist_patricia_v2"]}`,
		`{"version":4,"required_features":["freelist_patricia_v2","command_wal_v2"],"durability_profile":"command_wal_durable"}`,
	} {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "format.json"), []byte(body), 0o600); err != nil {
			t.Fatalf("write legacy format.json: %v", err)
		}
		cfg, ok, err := db.LoadFormatConfig(dir)
		if err != nil || !ok || cfg.StoreID != 0 {
			t.Fatalf("LoadFormatConfig(%s) = (store_id=%d ok=%v err=%v), want (0, true, nil)", body, cfg.StoreID, ok, err)
		}
		if err := db.ValidateStoreIDGate(dir, 0x1234); err != nil {
			t.Fatalf("ValidateStoreIDGate(%s) against non-zero root err=%v, want nil (legacy unbound)", body, err)
		}
	}

	// Legacy unbound (StoreID == 0) WAL segment is accepted cleanly by a store with non-zero StoreID.
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileDurable, dir)
	d, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	if err := d.SetSync([]byte("k1"), []byte("v1")); err != nil {
		_ = d.Close()
		t.Fatalf("SetSync: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		_ = d.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}

	// Write a valid unbound (StoreID == 0) stream Command WAL V2 segment with LSN 1 (already covered by Checkpoint).
	unboundPath := filepath.Join(dir, "wal", commitlog.CommandSegmentName(0, 500))
	sw, err := commitlog.NewWriterWithOptions(unboundPath, commitlog.Options{StoreID: 0})
	if err != nil {
		t.Fatalf("NewWriterWithOptions unbound: %v", err)
	}
	env := commitlog.CommandEnvelope{
		Version:         commitlog.CommandFrameVersionV2,
		DurabilityClass: commitlog.CommandDurabilityDurable,
		LSN:             1,
		Kind:            commitlog.CommandKindRawKVBatch,
		Scope:           commitlog.CommandScopeRawKV,
		PayloadFormat:   commitlog.PayloadFormatRawKVBatchV1,
		Payload:         mustEncodeRawKVPayloadForStoreIDTest(t, []byte("k1"), []byte("v1")),
	}
	if err := sw.AppendCommandV2(env); err != nil {
		_ = sw.Close()
		t.Fatalf("AppendCommandV2 unbound: %v", err)
	}
	if err := sw.Close(); err != nil {
		t.Fatalf("Close unbound: %v", err)
	}

	reopened, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("reopen with legacy unbound StoreID==0 WAL segment: %v", err)
	}
	defer reopened.Close()
}

func mustEncodeRawKVPayloadForStoreIDTest(t *testing.T, key, value []byte) []byte {
	t.Helper()
	payload, err := commitlog.EncodeRawKVBatchPayload([]commitlog.RawKVOperation{
		{Op: commitlog.RawKVOpSet, Key: key, Value: value},
	})
	if err != nil {
		t.Fatalf("EncodeRawKVBatchPayload: %v", err)
	}
	return payload
}

func copyDirIncludingWALForStoreIDTest(t *testing.T, srcDir, dstDir string) {
	t.Helper()
	err := filepath.WalkDir(srcDir, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(srcDir, path)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}
		if d.IsDir() {
			return os.MkdirAll(filepath.Join(dstDir, rel), 0o755)
		}
		if filepath.Base(rel) == "LOCK" {
			return nil
		}
		copyFileRawForStoreIDTest(t, path, filepath.Join(dstDir, rel))
		return nil
	})
	if err != nil {
		t.Fatalf("copy dir %s -> %s: %v", srcDir, dstDir, err)
	}
}

func TestStoreIDEncryptedStreamCRCCorruptionReturnsErrCorrupt(t *testing.T) {
	key := bytes.Repeat([]byte{0x42}, crypto.AES256KeySize)
	ring, err := crypto.NewSingleKeyRing(1, key)
	if err != nil {
		t.Fatalf("NewSingleKeyRing: %v", err)
	}
	fc, err := crypto.NewFrameCipher(ring)
	if err != nil {
		t.Fatalf("NewFrameCipher: %v", err)
	}

	streamPath := filepath.Join(t.TempDir(), "commit-l0-000001.log")
	const wantStoreID uint64 = 0xabcdef0123456789
	sw, err := commitlog.NewWriterWithOptions(streamPath, commitlog.Options{
		StoreID:   wantStoreID,
		Cipher:    fc,
		LaneID:    0,
		SegmentID: 1,
	})
	if err != nil {
		t.Fatalf("NewWriterWithOptions encrypted stream: %v", err)
	}
	env := commitlog.CommandEnvelope{
		Version:         commitlog.CommandFrameVersionV2,
		DurabilityClass: commitlog.CommandDurabilityDurable,
		LSN:             1,
		Kind:            commitlog.CommandKindRawKVBatch,
		Scope:           commitlog.CommandScopeRawKV,
		PayloadFormat:   commitlog.PayloadFormatRawKVBatchV1,
		Payload:         mustEncodeRawKVPayloadForStoreIDTest(t, []byte("ek"), []byte("ev")),
	}
	if err := sw.AppendCommandV2(env); err != nil {
		_ = sw.Close()
		t.Fatalf("AppendCommandV2 encrypted stream: %v", err)
	}
	if err := sw.Close(); err != nil {
		t.Fatalf("Close encrypted stream: %v", err)
	}

	readOpts := commitlog.Options{
		Cipher:    fc,
		LaneID:    0,
		SegmentID: 1,
	}
	gotID, err := commitlog.ReadSegmentStoreID(streamPath, readOpts)
	if err != nil || gotID != wantStoreID {
		t.Fatalf("encrypted ReadSegmentStoreID=(%#x, %v), want (%#x, nil)", gotID, err, wantStoreID)
	}

	// Flip 1 bit in the sealed identity payload (offset 8 = immediately after segment header).
	raw, err := os.ReadFile(streamPath)
	if err != nil {
		t.Fatalf("ReadFile encrypted stream: %v", err)
	}
	raw[8] ^= 0x01
	if err := os.WriteFile(streamPath, raw, 0o600); err != nil {
		t.Fatalf("WriteFile flipped encrypted stream: %v", err)
	}
	if sid, err := commitlog.ReadSegmentStoreID(streamPath, readOpts); !errors.Is(err, commitlog.ErrCorrupt) {
		t.Fatalf("corrupted encrypted ReadSegmentStoreID=(%#x, %v), want ErrCorrupt", sid, err)
	}
}

func TestStoreIDRebindRotatesRetainedWALAndRejectsForeignWAL(t *testing.T) {
	srcDir := t.TempDir()
	optsSrc := treedb.OptionsFor(treedb.ProfileDurable, srcDir)
	srcDB, err := treedb.Open(optsSrc)
	if err != nil {
		t.Fatalf("open src: %v", err)
	}
	if err := srcDB.SetSync([]byte("k1"), []byte("v1")); err != nil {
		_ = srcDB.Close()
		t.Fatalf("SetSync k1: %v", err)
	}
	if err := srcDB.Checkpoint(); err != nil {
		_ = srcDB.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := srcDB.SetSync([]byte("k2"), []byte("v2")); err != nil {
		_ = srcDB.Close()
		t.Fatalf("SetSync k2: %v", err)
	}
	srcDir = snapshotWithStoreIDJournal(t, srcDir)
	if err := srcDB.Close(); err != nil {
		t.Fatalf("close src: %v", err)
	}
	origID, ok, err := db.LoadPersistedStoreID(srcDir)
	if err != nil || !ok || origID == 0 {
		t.Fatalf("src LoadPersistedStoreID=(%d, %v, %v)", origID, ok, err)
	}

	// 1. Copy full snapshot INCLUDING wal/ (like Raft snapshot restore).
	//    Rebind must rotate roots, format.json, AND retained WAL headers to a
	//    fresh StoreID so Open succeeds and replays k2 cleanly.
	snapDir := t.TempDir()
	copyDirIncludingWALForStoreIDTest(t, srcDir, snapDir)
	if err := db.RebindDurableRootSnapshotV1(snapDir); err != nil {
		t.Fatalf("RebindDurableRootSnapshotV1 with retained WAL: %v", err)
	}
	newID, ok, err := db.LoadPersistedStoreID(snapDir)
	if err != nil || !ok || newID == 0 || newID == origID {
		t.Fatalf("rebound LoadPersistedStoreID=(%d, %v, %v), want non-zero != %d", newID, ok, err, origID)
	}
	snapWALs := listWALSegmentFilesForStoreIDTest(t, snapDir)
	if len(snapWALs) == 0 {
		t.Fatalf("expected retained WAL segments in snapDir")
	}
	for _, wp := range snapWALs {
		gotWALID, err := commitlog.ReadSegmentStoreID(wp, commitlog.Options{})
		if err != nil {
			t.Fatalf("ReadSegmentStoreID(%s): %v", wp, err)
		}
		if gotWALID != newID {
			t.Fatalf("retained WAL %s StoreID=%d, want rotated %d", filepath.Base(wp), gotWALID, newID)
		}
	}
	reopened, err := treedb.Open(treedb.OptionsFor(treedb.ProfileDurable, snapDir))
	if err != nil {
		t.Fatalf("open rebound snapshot with retained WAL: %v", err)
	}
	for k, want := range map[string]string{"k1": "v1", "k2": "v2"} {
		got, err := reopened.Get([]byte(k))
		if err != nil || string(got) != want {
			_ = reopened.Close()
			t.Fatalf("reopened.Get(%q)=(%q, %v), want (%q, nil)", k, got, err, want)
		}
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("close reopened: %v", err)
	}

	// 2. If a foreign WAL segment is present in wal/ during rebind, rebind must
	//    fail closed with ErrStoreIdentityMismatch without rotating format.json.
	otherDir := t.TempDir()
	otherDB, err := treedb.Open(treedb.OptionsFor(treedb.ProfileDurable, otherDir))
	if err != nil {
		t.Fatalf("open other: %v", err)
	}
	if err := otherDB.SetSync([]byte("foreign"), []byte("val")); err != nil {
		_ = otherDB.Close()
		t.Fatalf("other SetSync: %v", err)
	}
	otherDir = snapshotWithStoreIDJournal(t, otherDir)
	if err := otherDB.Close(); err != nil {
		t.Fatalf("close other: %v", err)
	}
	otherWALs := listWALSegmentFilesForStoreIDTest(t, otherDir)
	if len(otherWALs) == 0 {
		t.Fatalf("expected WAL in otherDir")
	}

	taintedDir := t.TempDir()
	copyDirIncludingWALForStoreIDTest(t, srcDir, taintedDir)
	copyFileRawForStoreIDTest(t, otherWALs[0], filepath.Join(taintedDir, "wal", commitlog.CommandSegmentName(0, 999)))
	if err := db.RebindDurableRootSnapshotV1(taintedDir); !errors.Is(err, treedb.ErrStoreIdentityMismatch) {
		t.Fatalf("rebind with foreign WAL err=%v, want ErrStoreIdentityMismatch", err)
	}
	afterID, ok, err := db.LoadPersistedStoreID(taintedDir)
	if err != nil || !ok || afterID != origID {
		t.Fatalf("taintedDir format store_id=(%d, %v, %v), want unchanged %d", afterID, ok, err, origID)
	}
}

func TestStoreIDValueLogRewriteOfflinePreservesIdentity(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, dir)
	opts.ValueLog.PointerThreshold = 32
	d, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	for round := 0; round < 4; round++ {
		for i := 0; i < 64; i++ {
			k := []byte{byte('k'), byte(i / 10), byte(i % 10)}
			v := bytes.Repeat([]byte{byte('a' + round)}, 256)
			if err := d.Set(k, v); err != nil {
				_ = d.Close()
				t.Fatalf("Set: %v", err)
			}
		}
	}
	if err := d.Checkpoint(); err != nil {
		_ = d.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	origID, ok, err := db.LoadPersistedStoreID(dir)
	if err != nil || !ok || origID == 0 {
		t.Fatalf("orig LoadPersistedStoreID=(%d, %v, %v)", origID, ok, err)
	}

	rewriteOpts := db.Options{
		Dir:             dir,
		ResolvedProfile: db.ProfileNoWALFast,
		ValueLog: db.ValueLogOptions{
			PointerThreshold: 32,
		},
	}
	if _, err := db.ValueLogRewriteOffline(rewriteOpts); err != nil {
		t.Fatalf("ValueLogRewriteOffline: %v", err)
	}

	// Verify reopened store retains non-zero StoreID by checking that a foreign
	// format.json store_id still fails closed against the rewritten durable root.
	formatPath := filepath.Join(dir, "format.json")
	rawFmt, err := os.ReadFile(formatPath)
	if err != nil {
		t.Fatalf("read format.json: %v", err)
	}
	var doc map[string]any
	if err := json.Unmarshal(rawFmt, &doc); err != nil {
		t.Fatalf("unmarshal format.json: %v", err)
	}
	mutatedID := origID ^ 0x1
	if mutatedID == 0 {
		mutatedID = origID ^ 0x2
	}
	doc["store_id"] = mutatedID
	delete(doc, "integrity_sha256")
	mutated, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		t.Fatalf("marshal mutated format.json: %v", err)
	}
	if err := os.WriteFile(formatPath, mutated, 0o600); err != nil {
		t.Fatalf("write mutated format.json: %v", err)
	}
	if bad, err := treedb.Open(opts); err == nil {
		_ = bad.Close()
		t.Fatalf("expected ErrStoreIdentityMismatch after offline vlog rewrite + mutated format.json (root StoreID was wiped to 0)")
	} else if !errors.Is(err, treedb.ErrStoreIdentityMismatch) {
		t.Fatalf("open after offline vlog rewrite + mutated format.json err=%v, want ErrStoreIdentityMismatch", err)
	}

	// Restore original format.json and verify clean open.
	if err := os.WriteFile(formatPath, rawFmt, 0o600); err != nil {
		t.Fatalf("restore format.json: %v", err)
	}
	reopened, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("reopen after offline vlog rewrite: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("close reopened: %v", err)
	}
}
