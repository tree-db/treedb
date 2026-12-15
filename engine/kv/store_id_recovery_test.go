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
	doc["store_id"] = origID ^ 0x55aa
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
