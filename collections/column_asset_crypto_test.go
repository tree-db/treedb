package collections

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/crypto"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/mappedresource"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/typedcolumn"
	"treedb.dev/internal/typeddecode"
	"treedb.dev/internal/vectorpartition"
)

func testTCAKeyRing(t *testing.T, keyID uint32, seed byte) *crypto.StaticKeyRing {
	t.Helper()
	key := make([]byte, crypto.AES256KeySize)
	for i := range key {
		key[i] = seed + byte(i)
	}
	ring, err := crypto.NewSingleKeyRing(keyID, key)
	if err != nil {
		t.Fatalf("NewSingleKeyRing: %v", err)
	}
	return ring
}

func testTCAFrameCipher(t *testing.T, keyID uint32, seed byte) *crypto.FrameCipher {
	t.Helper()
	fc, err := crypto.NewFrameCipher(testTCAKeyRing(t, keyID, seed))
	if err != nil {
		t.Fatalf("NewFrameCipher: %v", err)
	}
	return fc
}

func testTCAAssetManagerConfig(namespace string) *ColumnAssetManagerConfig {
	return &ColumnAssetManagerConfig{
		Kind:              ColumnAssetManagerValueLogShaped,
		IsolatedNamespace: true,
		Namespace:         namespace,
	}
}

func TestColumnAssetEncryptionBlockAndManager(t *testing.T) {
	fc := testTCAFrameCipher(t, 1, 0x61)
	plain := []byte("sensitive-column-asset-block-payload-987654321")

	// Zero-overhead nil cipher path.
	same, err := SealColumnAssetBlock(nil, 1, 0, plain)
	if err != nil || !bytes.Equal(same, plain) {
		t.Fatalf("SealColumnAssetBlock(nil) = %q, %v", same, err)
	}

	// Sealed block round-trip + AAD binding.
	sealed, err := SealColumnAssetBlock(fc, 7, 4096, plain)
	if err != nil {
		t.Fatalf("SealColumnAssetBlock: %v", err)
	}
	if bytes.Contains(sealed, []byte("sensitive-column-asset")) {
		t.Fatalf("plaintext leaked in sealed .tca block")
	}
	got, err := OpenColumnAssetBlock(fc, 7, 4096, sealed)
	if err != nil || !bytes.Equal(got, plain) {
		t.Fatalf("OpenColumnAssetBlock = %q, %v", got, err)
	}
	if _, err := OpenColumnAssetBlock(nil, 7, 4096, sealed); !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("OpenColumnAssetBlock(nil) err=%v want ErrMissingKeyRing", err)
	}
	if _, err := OpenColumnAssetBlock(fc, 7, 8192, sealed); !errors.Is(err, crypto.ErrAuthFailed) {
		t.Fatalf("OpenColumnAssetBlock(wrong offset) err=%v want ErrAuthFailed", err)
	}
	if _, err := OpenColumnAssetBlock(fc, 8, 4096, sealed); !errors.Is(err, crypto.ErrAuthFailed) {
		t.Fatalf("OpenColumnAssetBlock(wrong fileID) err=%v want ErrAuthFailed", err)
	}

	// Manager round-trip via RegisterColumnAssetCipher.
	rootDir := t.TempDir()
	RegisterColumnAssetCipher(rootDir, fc)
	defer UnregisterColumnAssetCipher(rootDir)

	cfg := *testTypedStorageCompatibilityConfig(ColumnRetainedPayloadNone)
	cfg.AssetManager = testTCAAssetManagerConfig("enc_test_ns")
	ref, err := writeColumnPhysicalAssetToManager(rootDir, cfg, plain, 1, 1)
	if err != nil {
		t.Fatalf("writeColumnPhysicalAssetToManager: %v", err)
	}
	assetPath, err := columnAssetSegmentPath(rootDir, ref)
	if err != nil {
		t.Fatalf("columnAssetSegmentPath: %v", err)
	}
	onDisk, err := os.ReadFile(assetPath)
	if err != nil {
		t.Fatalf("ReadFile(.tca): %v", err)
	}
	if bytes.Contains(onDisk, []byte("sensitive-column-asset")) {
		t.Fatalf("plaintext leaked in .tca segment file on disk")
	}

	readBack, err := readColumnPhysicalAssetFromManager(rootDir, ref)
	if err != nil {
		t.Fatalf("readColumnPhysicalAssetFromManager: %v", err)
	}
	if !bytes.Equal(readBack, plain) {
		t.Fatalf("readBack=%q want %q", readBack, plain)
	}

	// Unregister cipher -> fail closed with ErrMissingKeyRing.
	UnregisterColumnAssetCipher(rootDir)
	if _, err := readColumnPhysicalAssetFromManager(rootDir, ref); !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("read without cipher err=%v want ErrMissingKeyRing", err)
	}
}

func TestColumnAssetEncryptionBatchedAppendKindsAndReservedPayload(t *testing.T) {
	fc := testTCAFrameCipher(t, 2, 0x73)
	rootDir := t.TempDir()
	RegisterColumnAssetCipher(rootDir, fc)
	defer UnregisterColumnAssetCipher(rootDir)

	cfg := *testTypedStorageCompatibilityConfig(ColumnRetainedPayloadNone)
	cfg.AssetManager = testTCAAssetManagerConfig("enc_batch_reserved_ns")

	appender, err := newColumnPhysicalAssetSegmentAppender(rootDir, cfg, columnAssetM12ASegmentFileID)
	if err != nil {
		t.Fatalf("newColumnPhysicalAssetSegmentAppender: %v", err)
	}

	plain1 := []byte("batched-append-kind-secret-alpha-111111")
	plain2 := []byte("batched-append-kind-secret-beta-2222222")
	refs, err := appender.appendKinds([]columnPhysicalAssetAppendItem{
		{payload: plain1, kind: ColumnAssetKindTCS1PartImage, generation: 1, partID: 1},
		{payload: plain2, kind: ColumnAssetKindTCS1TypedColumnPart, generation: 1, partID: 2},
	})
	if err != nil {
		_ = appender.close()
		t.Fatalf("appendKinds: %v", err)
	}
	if len(refs) != 2 {
		_ = appender.close()
		t.Fatalf("appendKinds refs=%d want 2", len(refs))
	}

	reservedPlain := []byte("PATCHED-reserved-payload-secret-gamma-333333")
	reservedRef, err := appender.appendKindWithReservedPayload(
		int64(len(reservedPlain)),
		ColumnAssetKindTCS1TypedColumnPart,
		1,
		3,
		typedColumnPartDirectViewAssetAlignment,
		func(p *columnAssetReservedPayload) error {
			if _, err := p.Write([]byte("XXXXXXX")); err != nil {
				return err
			}
			if _, err := p.Write(reservedPlain[7:]); err != nil {
				return err
			}
			return p.Backpatch(0, reservedPlain[:7])
		},
	)
	if err != nil {
		_ = appender.close()
		t.Fatalf("appendKindWithReservedPayload: %v", err)
	}
	if err := appender.close(); err != nil {
		t.Fatalf("appender.close: %v", err)
	}

	assetPath, err := columnAssetSegmentPath(rootDir, reservedRef)
	if err != nil {
		t.Fatalf("columnAssetSegmentPath: %v", err)
	}
	onDisk, err := os.ReadFile(assetPath)
	if err != nil {
		t.Fatalf("ReadFile(.tca): %v", err)
	}
	for _, needle := range [][]byte{
		[]byte("batched-append-kind-secret"),
		[]byte("reserved-payload-secret"),
	} {
		if bytes.Contains(onDisk, needle) {
			t.Fatalf("plaintext %q leaked in .tca segment file on disk", needle)
		}
	}

	got1, err := readColumnPhysicalAssetFromManager(rootDir, refs[0])
	if err != nil || !bytes.Equal(got1, plain1) {
		t.Fatalf("read(refs[0]) = %q, %v; want %q", got1, err, plain1)
	}
	got2, err := readColumnPhysicalAssetFromManager(rootDir, refs[1])
	if err != nil || !bytes.Equal(got2, plain2) {
		t.Fatalf("read(refs[1]) = %q, %v; want %q", got2, err, plain2)
	}
	gotReserved, err := readColumnPhysicalAssetFromManager(rootDir, reservedRef)
	if err != nil || !bytes.Equal(gotReserved, reservedPlain) {
		t.Fatalf("read(reservedRef) = %q, %v; want %q", gotReserved, err, reservedPlain)
	}

	UnregisterColumnAssetCipher(rootDir)
	if _, err := readColumnPhysicalAssetFromManager(rootDir, reservedRef); !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("read(reservedRef) without cipher err=%v want ErrMissingKeyRing", err)
	}
}

func TestColumnAssetEncryptionTypedCollectionInt64AndDictionaryQuery(t *testing.T) {
	dir := t.TempDir()
	ring := testTCAKeyRing(t, 5, 0x91)
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{
		Dir:                    dir,
		EncryptionKeyRing:      ring,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("Open encrypted DB: %v", err)
	}
	defer func() { _ = d.Close() }()

	cfg := testTypedStorageCompatibilityConfig(ColumnRetainedPayloadFull)
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "enc_events",
		Options: CollectionOptions{
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns:           cfg.Columns,
				AggregateMetadata: cfg.AggregateMetadata,
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	col, err := mgr.OpenCollection("enc_events")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const (
		secretTagA = "classified-dictionary-tag-alpha"
		secretTagB = "classified-dictionary-tag-beta"
		baseTimeUS = int64(1_700_000_000_000_000)
	)
	ids := make([][]byte, 24)
	docs := make([][]byte, 24)
	for i := range ids {
		tag := secretTagA
		if i%3 == 0 {
			tag = secretTagB
		}
		ids[i] = []byte(fmt.Sprintf("ev_%03d", i))
		docs[i] = []byte(fmt.Sprintf(`{"time_us":%d,"tag":%q}`, baseTimeUS+int64(i)*3_600_000_000, tag))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint after insert: %v", err)
	}

	// Query dictionary column (exercises decodeColumnDictionaryCodesAssetHeader).
	dictRes, err := col.RunColumnPhysicalQuery(ColumnPhysicalQueryRequest{
		Kind:        ColumnPhysicalQueryGroupCount,
		GroupColumn: "tag",
	})
	if err != nil {
		t.Fatalf("RunColumnPhysicalQuery(dict GroupCount): %v", err)
	}
	counts := make(map[string]int, len(dictRes.Groups))
	for _, g := range dictRes.Groups {
		counts[g.Key] = g.Count
	}
	if counts[secretTagA] != 16 || counts[secretTagB] != 8 {
		t.Fatalf("dict GroupCount=%v want {%s:16, %s:8}", counts, secretTagA, secretTagB)
	}

	// Query int64 column (exercises decodeColumnInt64ValuesAssetPayload).
	int64Res, err := col.RunColumnPhysicalQuery(ColumnPhysicalQueryRequest{
		Kind:        ColumnPhysicalQueryHourCount,
		ValueColumn: "time_us",
	})
	if err != nil {
		t.Fatalf("RunColumnPhysicalQuery(int64 HourCount): %v", err)
	}
	var totalRows int
	for _, g := range int64Res.Groups {
		totalRows += g.Count
	}
	if totalRows != 24 {
		t.Fatalf("int64 HourCount totalRows=%d want 24 (groups=%+v)", totalRows, int64Res.Groups)
	}

	// Verify raw .tca segment files on disk exist and contain zero plaintext.
	var tcaCount int
	if err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() || filepath.Ext(path) != ".tca" {
			return nil
		}
		tcaCount++
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for _, needle := range [][]byte{
			[]byte(secretTagA),
			[]byte(secretTagB),
			[]byte("classified-dictionary-tag"),
		} {
			if bytes.Contains(raw, needle) {
				t.Fatalf("plaintext %q leaked in .tca file %s", needle, path)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("WalkDir(%s): %v", dir, err)
	}
	if tcaCount == 0 {
		t.Fatalf("expected at least one .tca segment file under %s", dir)
	}
}

func TestColumnAssetEncryptionRewrite(t *testing.T) {
	requireStandaloneColumnProductionAuthorityTest(t)
	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	ring := testTCAKeyRing(t, 4, 0x91)

	d, err := backenddb.Open(backenddb.Options{
		Dir:               dir,
		CommandWAL:        true,
		EncryptionKeyRing: ring,
	})
	if err != nil {
		t.Fatalf("Open(encrypted command WAL): %v", err)
	}
	defer func() { _ = d.Close() }()

	cfg := testTypedStorageCompatibilityConfig(ColumnRetainedPayloadFull)
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "enc_rewrite_events",
		Options: CollectionOptions{
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns:           cfg.Columns,
				AggregateMetadata: cfg.AggregateMetadata,
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	col, err := mgr.OpenCollection("enc_rewrite_events")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatch([][]byte{[]byte("e1"), []byte("e2"), []byte("e3")}, [][]byte{
		[]byte(`{"time_us":1,"tag":"classified-rewrite-like","did":"did-secret-1"}`),
		[]byte(`{"time_us":2,"tag":"classified-rewrite-post","did":"did-secret-2"}`),
		[]byte(`{"time_us":3,"tag":"classified-rewrite-like","did":"did-secret-3"}`),
	}); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	beforeRefs := columnManifestAssetRefsForCollectionM12A(t, d, col)
	if len(beforeRefs) == 0 {
		t.Fatal("manifest refs empty, test requires live physical assets")
	}

	effectiveCfg := *cfg
	effectiveCfg.AssetManager = &ColumnAssetManagerConfig{
		Kind:              ColumnAssetManagerValueLogShaped,
		IsolatedNamespace: true,
		Namespace:         beforeRefs[0].Namespace,
	}
	// 1) Direct copyColumnAssetRewriteRefs must succeed on encrypted .tca assets
	//    even though resealing uses a fresh nonce and changes ciphertext checksum.
	remap, err := col.copyColumnAssetRewriteRefs(context.Background(), effectiveCfg, beforeRefs)
	if err != nil {
		t.Fatalf("copyColumnAssetRewriteRefs(encrypted): %v", err)
	}
	func() {
		defer remap.releaseStableResources()
		if len(remap.newRefs) != len(beforeRefs) {
			t.Fatalf("copyColumnAssetRewriteRefs newRefs=%d want %d", len(remap.newRefs), len(beforeRefs))
		}
		for _, oldRef := range beforeRefs {
			newRef, ok := remap.byOldRef[oldRef]
			if !ok {
				t.Fatalf("missing remap for %+v", oldRef)
			}
			if oldRef.Length != newRef.Length {
				t.Fatalf("encrypted rewrite changed length old=%d new=%d", oldRef.Length, newRef.Length)
			}
			oldPlain, err := readColumnPhysicalAssetFromManager(d.ColumnAssetRootDir(), oldRef)
			if err != nil {
				t.Fatalf("read oldRef: %v", err)
			}
			newPlain, err := readColumnPhysicalAssetFromManager(d.ColumnAssetRootDir(), newRef)
			if err != nil {
				t.Fatalf("read newRef: %v", err)
			}
			if !bytes.Equal(oldPlain, newPlain) {
				t.Fatalf("decrypted payload mismatch after encrypted rewrite copy")
			}
		}
	}()

	// 2) Full end-to-end ColumnAssetRewrite on a mixed encrypted segment.
	candidate, err := writeColumnPhysicalAssetToManager(d.ColumnAssetRootDir(), effectiveCfg, []byte("dead-encrypted-candidate-payload"), 3, 99)
	if err != nil {
		t.Fatalf("writeColumnPhysicalAssetToManager(candidate): %v", err)
	}
	if candidate.FileID != beforeRefs[0].FileID {
		t.Fatalf("candidate file_id=%d live file_id=%d, test requires mixed segment", candidate.FileID, beforeRefs[0].FileID)
	}
	stats, err := col.ColumnAssetRewrite(context.Background(), ColumnAssetRewriteOptions{
		CandidateRefs: []ColumnAssetRef{candidate},
	})
	if err != nil {
		t.Fatalf("ColumnAssetRewrite(encrypted): %v", err)
	}
	if stats.RefsRemapped != len(beforeRefs) {
		t.Fatalf("ColumnAssetRewrite RefsRemapped=%d want %d", stats.RefsRemapped, len(beforeRefs))
	}

	// Verify queries still read back exact logical values after rewrite.
	res, err := col.RunColumnPhysicalQuery(ColumnPhysicalQueryRequest{
		Kind:        ColumnPhysicalQueryGroupCount,
		GroupColumn: "tag",
	})
	if err != nil {
		t.Fatalf("RunColumnPhysicalQuery after encrypted rewrite: %v", err)
	}
	counts := make(map[string]int, len(res.Groups))
	for _, g := range res.Groups {
		counts[g.Key] = g.Count
	}
	if counts["classified-rewrite-like"] != 2 || counts["classified-rewrite-post"] != 1 {
		t.Fatalf("GroupCount after rewrite = %v want {classified-rewrite-like:2, classified-rewrite-post:1}", counts)
	}

	// Verify zero plaintext in all .tca files on disk.
	var tcaCount int
	if err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() || filepath.Ext(path) != ".tca" {
			return nil
		}
		tcaCount++
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for _, needle := range [][]byte{
			[]byte("classified-rewrite-like"),
			[]byte("classified-rewrite-post"),
			[]byte("did-secret-"),
		} {
			if bytes.Contains(raw, needle) {
				t.Fatalf("plaintext %q leaked in .tca file %s", needle, path)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("WalkDir(%s): %v", dir, err)
	}
	if tcaCount == 0 {
		t.Fatalf("expected at least one .tca file under %s", dir)
	}
}

func TestColumnAssetEncryptionReadOnlyConflictingSecondReaderIsolation(t *testing.T) {
	makeKey := func(seed byte) []byte {
		k := make([]byte, crypto.AES256KeySize)
		for i := range k {
			k[i] = seed + byte(i)
		}
		return k
	}
	dir := t.TempDir()
	ring1, err := crypto.NewStaticKeyRing(1, map[uint32][]byte{
		1: makeKey(0x41),
		2: makeKey(0x52),
	})
	if err != nil {
		t.Fatal(err)
	}
	// Conflicting key ring: shares valid keyID=1 (so WAL/value-log startup
	// succeeds) while supplying DIFFERENT key material for column-asset-only keyID=2.
	ring2Conflicting, err := crypto.NewStaticKeyRing(1, map[uint32][]byte{
		1: makeKey(0x41),
		2: makeKey(0x99),
	})
	if err != nil {
		t.Fatal(err)
	}
	colAssetRing := testTCAKeyRing(t, 2, 0x52)
	colAssetCipher, err := crypto.NewFrameCipher(colAssetRing)
	if err != nil {
		t.Fatal(err)
	}

	rw, err := backenddb.Open(backenddb.Options{
		Dir:               dir,
		EncryptionKeyRing: ring1,
	})
	if err != nil {
		t.Fatalf("Open(rw): %v", err)
	}
	if err := rw.SetSync([]byte("k"), []byte("v")); err != nil {
		_ = rw.Close()
		t.Fatalf("SetSync: %v", err)
	}
	rootDir := rw.ColumnAssetRootDir()
	cfg := *testTypedStorageCompatibilityConfig(ColumnRetainedPayloadNone)
	cfg.AssetManager = testTCAAssetManagerConfig("enc_ro_conflict_ns")

	// Write an encrypted .tca block sealed exclusively with keyID=2 (0x52).
	RegisterColumnAssetCipher(rootDir, colAssetCipher)
	plain := []byte("column-asset-only-key2-secret-payload")
	appender, appErr := newColumnPhysicalAssetSegmentAppender(rootDir, cfg, columnAssetM12ASegmentFileID)
	if appErr != nil {
		UnregisterColumnAssetCipher(rootDir)
		_ = rw.Close()
		t.Fatalf("newColumnPhysicalAssetSegmentAppender: %v", appErr)
	}
	refs, err := appender.appendKinds([]columnPhysicalAssetAppendItem{
		{payload: plain, kind: ColumnAssetKindTCS1PartImage, generation: 1, partID: 1},
	})
	closeErr := appender.close()
	UnregisterColumnAssetCipher(rootDir)
	if err != nil || closeErr != nil || len(refs) != 1 {
		_ = rw.Close()
		t.Fatalf("append encrypted col asset: err=%v closeErr=%v refs=%d", err, closeErr, len(refs))
	}
	ref := refs[0]
	if err := rw.Close(); err != nil {
		t.Fatalf("Close(rw): %v", err)
	}

	// Open first valid read-only reader.
	ro1, err := backenddb.Open(backenddb.Options{
		Dir:               dir,
		ReadOnly:          true,
		EncryptionKeyRing: ring1,
	})
	if err != nil {
		t.Fatalf("Open(ro1): %v", err)
	}
	defer func() { _ = ro1.Close() }()

	// Open second read-only reader with conflicting keyID=2; startup succeeds
	// because startup does not read the column asset.
	ro2, err := backenddb.Open(backenddb.Options{
		Dir:               dir,
		ReadOnly:          true,
		EncryptionKeyRing: ring2Conflicting,
	})
	if err != nil {
		t.Fatalf("Open(ro2, conflicting col-asset key): %v", err)
	}
	defer func() { _ = ro2.Close() }()

	// Confirm the shared directory-wide cipher is now shadowed by ro2's bad keyID=2.
	if _, err := readColumnPhysicalAssetFromManager(ro1.ColumnAssetRootDir(), ref); err == nil {
		t.Fatal("expected directory-wide DirCipher read to fail once ro2 shadows keyID=2")
	}

	// Handle-bound read cache carrying ro1.FrameCipher() MUST still read and
	// authenticate the column asset cleanly.
	ro1View := columnPhysicalScanSnapshotView{
		ColumnAssetRootDir: ro1.ColumnAssetRootDir(),
		AssetNamespace:     cfg.AssetManager.Namespace,
		cipher:             ro1.FrameCipher(),
	}
	readCache, err := newColumnPhysicalAssetReadCacheForView(ro1View, ColumnAssetReadIntegrityVerify)
	if err != nil {
		t.Fatalf("newColumnPhysicalAssetReadCacheForView: %v", err)
	}
	defer readCache.close()
	got, err := readCache.read(ref, nil)
	if err != nil {
		t.Fatalf("ro1 handle-bound readCache.read failed while ro2 shadows keyID=2: %v", err)
	}
	if !bytes.Equal(got, plain) {
		t.Fatalf("ro1 readCache.read = %q, want %q", got, plain)
	}

	// Verify shared row-reader constructor (used by source-directory point
	// lookups) copies view.cipher into its read cache before buildOrdinalRanges.
	rowCfg := cfg
	rowCfg.Enabled = true
	rowCfg.ActiveManifest = &ColumnManifestIdentity{Generation: 1}
	ro1View.ColumnStoreEnabled = true
	ro1View.Config = rowCfg
	rowReader, err := newColumnPhysicalRowReaderFromSnapshotView(ro1View, columnPhysicalRowReaderOptions{
		MaxDecodedBlocks: 1,
	})
	if err != nil {
		t.Fatalf("newColumnPhysicalRowReaderFromSnapshotView: %v", err)
	}
	defer func() { _ = rowReader.Close() }()
	if rowReader.readCache.cipher != ro1.FrameCipher() {
		t.Fatal("expected rowReader.readCache.cipher to be bound to ro1.FrameCipher()")
	}
	gotRowCache, err := rowReader.readCache.read(ref, nil)
	if err != nil || !bytes.Equal(gotRowCache, plain) {
		t.Fatalf("rowReader.readCache.read while ro2 shadows keyID=2 = (%q, %v), want %q", gotRowCache, err, plain)
	}

	// Verify HNSW search-pack decode options prefer DecryptCipher over DirCipher.
	decodeOpts := columnHNSWSearchPackDecodeOptions{
		DecryptRootDir: ro1.ColumnAssetRootDir(),
		DecryptCipher:  ro1.FrameCipher(),
	}
	if decodeOpts.decryptCipher() != ro1.FrameCipher() {
		t.Fatal("expected decodeOpts.decryptCipher() to prefer DecryptCipher over DirCipher")
	}
	if got := (columnHNSWSearchPackDecodeOptions{DecryptRootDir: ro1.ColumnAssetRootDir()}).decryptCipher(); got == ro1.FrameCipher() {
		t.Fatal("expected fallback without DecryptCipher to resolve the directory-wide cipher")
	}

	// Verify direct manager read, quantized-asset resource read, and vector
	// partition directory asset read all honor ro1.FrameCipher() while ro2
	// shadows keyID=2.
	if gotMgr, err := readColumnPhysicalAssetFromManagerWithCipher(ro1.ColumnAssetRootDir(), ref, ro1.FrameCipher()); err != nil || !bytes.Equal(gotMgr, plain) {
		t.Fatalf("readColumnPhysicalAssetFromManagerWithCipher = (%q, %v), want %q", gotMgr, err, plain)
	}
	qRaw, qRes, _, err := readColumnVectorGraphQuantizedAssetResourceBytesWithSourceAccessAndCipher(context.Background(), ro1.ColumnAssetRootDir(), ref, nil, ro1.FrameCipher())
	if err != nil {
		t.Fatalf("readColumnVectorGraphQuantizedAssetResourceBytesWithSourceAccessAndCipher: %v", err)
	}
	if !bytes.Equal(qRaw, plain) {
		_ = qRes.close()
		t.Fatalf("quantized resource read = %q, want %q", qRaw, plain)
	}
	if closeErr := qRes.close(); closeErr != nil {
		t.Fatalf("qRes.close: %v", closeErr)
	}
	if gotDir, err := readVectorPartitionDirectoryAssetWithCipherV2(ro1.ColumnAssetRootDir(), VectorPartitionAssetV1{Ref: ref}, ro1.FrameCipher()); err != nil || !bytes.Equal(gotDir, plain) {
		t.Fatalf("readVectorPartitionDirectoryAssetWithCipherV2 = (%q, %v), want %q", gotDir, err, plain)
	}

	// Verify retained section acquisition honors ro1.FrameCipher() while ro2
	// shadows keyID=2 (and nil cipher fails via DirCipher).
	secMgr := mappedresource.NewManager()
	secKey := mappedresource.Key{
		Class:      mappedresource.ClassTypedColumnAsset,
		Namespace:  ref.Namespace,
		Kind:       string(ref.Kind),
		Generation: ref.Generation,
		PartID:     ref.PartID,
		FileID:     ref.FileID,
		Offset:     ref.Offset + 4,
		Length:     12,
		Checksum:   uint64(page.Checksum(plain[4:16])),
	}
	secScope := mappedresource.Scope{Kind: mappedresource.ScopeColumnPartReader, ID: "enc-ro-section-test", Namespace: ref.Namespace, Generation: ref.Generation, Reason: "enc ro section test"}
	secOpts := mappedresource.AcquireOptions{Reason: "enc ro section test", ValidationMode: mappedresource.ValidationVerify, PreferMapped: true, AllowHeapCopy: true, ResourceRoot: ro1.ColumnAssetRootDir()}
	if badHandle, err := acquireColumnVectorGraphSectionHandle(ro1.ColumnAssetRootDir(), ref, secKey.Offset, secKey.Length, secMgr, secKey, secScope, secOpts, nil); err == nil {
		_ = badHandle.Release()
		t.Fatal("expected acquireColumnVectorGraphSectionHandle without handle cipher to fail while ro2 shadows keyID=2")
	}
	secHandle, err := acquireColumnVectorGraphSectionHandleWithCipher(ro1.ColumnAssetRootDir(), ref, secKey.Offset, secKey.Length, secMgr, secKey, secScope, secOpts, nil, ro1.FrameCipher())
	if err != nil {
		t.Fatalf("acquireColumnVectorGraphSectionHandleWithCipher failed while ro2 shadows keyID=2: %v", err)
	}
	if !bytes.Equal(secHandle.Bytes(), plain[4:16]) {
		_ = secHandle.Release()
		t.Fatalf("section bytes = %q, want %q", secHandle.Bytes(), plain[4:16])
	}
	if err := secHandle.Release(); err != nil {
		t.Fatalf("secHandle.Release: %v", err)
	}

	// Verify pooled/raw encrypted setup helpers decrypt with ro1.FrameCipher()
	// BEFORE checking logical length or parsing the image.
	sealedRaw, err := SealColumnAssetBlock(colAssetCipher, ref.FileID, ref.Offset, plain)
	if err != nil {
		t.Fatalf("SealColumnAssetBlock: %v", err)
	}
	if _, reason, err := newColumnVectorGraphAdjacencyStateDirectSourceFromRawWithCipher(
		ro1.ColumnAssetRootDir(), "docs", VectorIndexDefinition{Name: "v"}, columnVectorIndexStateSnapshot{},
		columnVectorIndexStateAssetSnapshot{AssetBytes: int64(len(plain)), Ref: ref}, 0, cfg, typedColumnAdapterColumn{}, sealedRaw, nil, ro1.FrameCipher(),
	); err == nil || errors.Is(err, crypto.ErrAuthFailed) || reason == typeddecode.ReasonPayloadLengthMismatch {
		t.Fatalf("expected image parse error after decrypting with ro1.FrameCipher(), got reason=%s err=%v", reason, err)
	}
	if _, _, err := loadColumnVectorGraphTypedColumnVectorPartFromRawAtRootWithCipher(
		ro1.ColumnAssetRootDir(), "docs", cfg, columnManifestAssetRefForScan{Ref: ref}, TypedStorageField{}, typedColumnAdapterColumn{}, secMgr, sealedRaw, nil, ro1.FrameCipher(),
	); errors.Is(err, crypto.ErrAuthFailed) {
		t.Fatalf("typed-column vector setup failed auth with ro1.FrameCipher(): %v", err)
	}

	// Verify InspectTypedColumnPartMetadata binds readCache.cipher to the
	// reading handle's FrameCipher while ro2 shadows keyID=2.
	_, srcCol, closeSrc, _ := openColumnPhysicalJSONBenchTypedColumnPartFixture1947(t, columnPhysicalJSONBenchParityEventsP0())
	defer closeSrc()
	srcView, closeSrcView, err := srcCol.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(context.Background(), columnManifestScanAllSidecars())
	if err != nil {
		t.Fatalf("prepare source view for InspectTypedColumnPartMetadata: %v", err)
	}
	if len(srcView.AssetRefs) != 1 || len(srcView.TypedColumnPartRefs) != 1 {
		closeSrcView()
		t.Fatalf("source fixture refs row=%d typed=%d want 1/1", len(srcView.AssetRefs), len(srcView.TypedColumnPartRefs))
	}
	srcRow := srcView.AssetRefs[0]
	srcTyped := srcView.TypedColumnPartRefs[0]
	typedPlain, err := readColumnPhysicalAssetFromManager(srcView.ColumnAssetRootDir, srcTyped.Ref)
	if err != nil {
		closeSrcView()
		t.Fatalf("read source typed part: %v", err)
	}
	typedCfg := srcView.FullConfig
	closeSrcView()

	RegisterColumnAssetCipher(rootDir, colAssetCipher)
	typedApp, typedAppErr := newColumnPhysicalAssetSegmentAppender(rootDir, typedCfg, columnAssetM12ASegmentFileID+1)
	if typedAppErr != nil {
		UnregisterColumnAssetCipher(rootDir)
		t.Fatalf("newColumnPhysicalAssetSegmentAppender(typed): %v", typedAppErr)
	}
	encTypedRefs, err := typedApp.appendKinds([]columnPhysicalAssetAppendItem{
		{payload: typedPlain, kind: srcTyped.Ref.Kind, generation: srcTyped.Ref.Generation, partID: srcTyped.Ref.PartID},
	})
	typedCloseErr := typedApp.close()
	UnregisterColumnAssetCipher(rootDir)
	if err != nil || typedCloseErr != nil || len(encTypedRefs) != 1 {
		t.Fatalf("append encrypted typed part: err=%v closeErr=%v refs=%d", err, typedCloseErr, len(encTypedRefs))
	}
	rowVal, err := encodeColumnManifestPartRecord(ColumnPreparedAsset{
		Ref:      srcRow.Ref,
		Rows:     srcRow.Rows,
		Bytes:    srcRow.Ref.Length,
		PartRole: srcRow.Role,
		Reason:   string(srcRow.Reason),
	})
	if err != nil {
		t.Fatalf("encode row manifest record: %v", err)
	}
	typedVal, err := encodeColumnManifestPartRecord(ColumnPreparedAsset{
		Ref:      encTypedRefs[0],
		Rows:     srcTyped.Rows,
		Bytes:    encTypedRefs[0].Length,
		PartRole: srcTyped.Role,
		Reason:   string(srcTyped.Reason),
	})
	if err != nil {
		t.Fatalf("encode typed manifest record: %v", err)
	}
	recs := []columnManifestRecord{
		{key: columnManifestPartRecordKey(srcRow.Ref.Generation, srcRow.Ref.PartID), value: rowVal},
		{key: columnManifestPartRecordKey(encTypedRefs[0].Generation, encTypedRefs[0].PartID), value: typedVal},
	}
	if _, err := inspectTypedColumnPartMetadataFromRecords(context.Background(), ro2, typedCfg, recs, false); err == nil {
		t.Fatal("expected inspectTypedColumnPartMetadataFromRecords with conflicting ro2 to fail")
	}
	summaries, err := inspectTypedColumnPartMetadataFromRecords(context.Background(), ro1, typedCfg, recs, false)
	if err != nil {
		t.Fatalf("inspectTypedColumnPartMetadataFromRecords with ro1 failed while ro2 shadows keyID=2: %v", err)
	}
	if len(summaries) != 1 || summaries[0].Generation != srcRow.Ref.Generation || summaries[0].Rows != srcRow.Rows || summaries[0].TypedPartBytes != encTypedRefs[0].Length {
		t.Fatalf("unexpected metadata summaries: %+v (want gen=%d rows=%d bytes=%d)", summaries, srcRow.Ref.Generation, srcRow.Rows, encTypedRefs[0].Length)
	}

	// Verify native typed read capacity preflight honors handle-bound cipher
	// while ro2 shadows keyID=2.
	nativeTypedCfg := typedCfg.copy()
	nativeTypedCfg.RetainedPayload = ColumnRetainedPayloadFull
	nativeTypedCfg.RetainedPayloadEncoding = ColumnRetainedPayloadEncodingJSON
	nativeTypedCfg.AggregateMetadata = nil
	nativeTypedCfg.Columns = []ColumnStoreColumn{
		{Name: "tag", Path: "tag", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
	}
	nativeMeta := CollectionMeta{
		Name: "enc_native_typed_preflight",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore:    &nativeTypedCfg,
		},
	}
	if _, _, err := nativeTypedFamilyReadCapacityWithCipher(nativeMeta, nil, 1, ro1.ColumnAssetRootDir(), ro2.FrameCipher(), nil, func(uint64) error { return nil }, recs[1]); err == nil {
		t.Fatal("expected nativeTypedFamilyReadCapacityWithCipher with conflicting ro2 to fail")
	}
	if _, _, err := nativeTypedFamilyReadCapacityWithCipher(nativeMeta, nil, 1, ro1.ColumnAssetRootDir(), ro1.FrameCipher(), nil, func(uint64) error { return nil }, recs[1]); err != nil {
		t.Fatalf("nativeTypedFamilyReadCapacityWithCipher with ro1 failed while ro2 shadows keyID=2: %v", err)
	}

	// Verify native column-graph asset sizing honors handle-bound cipher while
	// ro2 shadows keyID=2.
	docAsset := columnVectorIndexStateAssetSnapshot{
		Role: columnVectorIndexStateAssetRoleDocumentIDs,
		Ref:  encTypedRefs[0],
	}
	if _, err := nativeColumnGraphAssetReadCapacityWithCipher(ro1.ColumnAssetRootDir(), ro2.FrameCipher(), docAsset, func(uint64) error { return nil }); err == nil {
		t.Fatal("expected nativeColumnGraphAssetReadCapacityWithCipher with conflicting ro2 to fail")
	}
	if _, err := nativeColumnGraphAssetReadCapacityWithCipher(ro1.ColumnAssetRootDir(), ro1.FrameCipher(), docAsset, func(uint64) error { return nil }); err != nil {
		t.Fatalf("nativeColumnGraphAssetReadCapacityWithCipher with ro1 failed while ro2 shadows keyID=2: %v", err)
	}

	// Verify prepared-search document-ID state payload validation honors
	// handle-bound cipher while ro2 shadows keyID=2.
	docDef, err := normalizeVectorIndexDefinition(VectorIndexDefinition{
		Name:       "vec",
		Field:      "embedding",
		Dimensions: 2,
		Metric:     VectorMetricCosine,
		Strategy:   VectorIndexStrategyColumnGraph,
	})
	if err != nil {
		t.Fatalf("normalizeVectorIndexDefinition: %v", err)
	}
	docSourceCfg, _, err := columnVectorGraphDocumentIDStateColumnStoreConfig(nativeMeta.Name, typedCfg, docDef)
	if err != nil {
		t.Fatalf("columnVectorGraphDocumentIDStateColumnStoreConfig: %v", err)
	}
	docAsset.AssetID = columnVectorGraphDocumentIDStateAssetID
	docAsset.LogicalType = columnVectorIndexStateLogicalTypeBytes
	docAsset.PhysicalEncoding = columnVectorIndexStateEncodingRawBytesOffsets
	docAsset.RowCount = srcTyped.Rows
	docAsset.AssetBytes = encTypedRefs[0].Length
	docAsset.SourceSchemaHash = docSourceCfg.SchemaHash
	docGraph := columnVectorGraphManifestSnapshot{
		IndexName:              docDef.Name,
		Field:                  docDef.Field,
		Metric:                 docDef.Metric,
		Encoding:               docDef.Encoding,
		Dimensions:             docDef.Dimensions,
		M:                      docDef.M,
		EfConstruction:         docDef.EfConstruction,
		EfSearch:               docDef.EfSearch,
		RowCount:               srcTyped.Rows,
		BaseManifestGeneration: encTypedRefs[0].Generation,
	}
	docState := columnVectorIndexStateSnapshot{
		IndexName:              docDef.Name,
		Field:                  docDef.Field,
		Metric:                 docDef.Metric,
		Encoding:               docDef.Encoding,
		Dimensions:             docDef.Dimensions,
		M:                      docDef.M,
		EfConstruction:         docDef.EfConstruction,
		EfSearch:               docDef.EfSearch,
		RowCount:               srcTyped.Rows,
		BaseManifestGeneration: encTypedRefs[0].Generation,
		Assets:                 []columnVectorIndexStateAssetSnapshot{docAsset},
	}
	if err := validateColumnVectorGraphDocumentIDStateAssetPayloadWithCipher(ro1.ColumnAssetRootDir(), nativeMeta.Name, typedCfg, docDef, docGraph, docState, ro2.FrameCipher()); !errors.Is(err, crypto.ErrAuthFailed) {
		t.Fatalf("expected ErrAuthFailed for validateColumnVectorGraphDocumentIDStateAssetPayloadWithCipher with ro2, got %v", err)
	}
	if err := validateColumnVectorGraphDocumentIDStateAssetPayloadWithCipher(ro1.ColumnAssetRootDir(), nativeMeta.Name, typedCfg, docDef, docGraph, docState, ro1.FrameCipher()); errors.Is(err, crypto.ErrAuthFailed) {
		t.Fatalf("validateColumnVectorGraphDocumentIDStateAssetPayloadWithCipher with ro1 failed auth while ro2 shadows keyID=2: %v", err)
	}
}

func TestColumnAssetEncryptionUnkeyedHandleDoesNotInheritKeyedCipher(t *testing.T) {
	dir := t.TempDir()
	ring := testTCAKeyRing(t, 7, 0x33)
	fc, err := crypto.NewFrameCipher(ring)
	if err != nil {
		t.Fatal(err)
	}
	rw, err := backenddb.Open(backenddb.Options{
		Dir:               dir,
		EncryptionKeyRing: ring,
	})
	if err != nil {
		t.Fatalf("Open(rw): %v", err)
	}
	defer func() { _ = rw.Close() }()
	if err := rw.SetSync([]byte("k"), []byte("v")); err != nil {
		t.Fatalf("SetSync: %v", err)
	}
	rootDir := rw.ColumnAssetRootDir()
	cfg := *testTypedStorageCompatibilityConfig(ColumnRetainedPayloadNone)
	cfg.AssetManager = testTCAAssetManagerConfig("enc_unkeyed_ns")

	// Append an encrypted .tca block while rw's keyed cipher is registered in DirCipher(rootDir).
	plain := []byte("secret-payload-must-not-leak-to-unkeyed-handle")
	appender, err := newColumnPhysicalAssetSegmentAppender(rootDir, cfg, columnAssetM12ASegmentFileID)
	if err != nil {
		t.Fatalf("newColumnPhysicalAssetSegmentAppender: %v", err)
	}
	refs, err := appender.appendKinds([]columnPhysicalAssetAppendItem{
		{payload: plain, kind: ColumnAssetKindTCS1PartImage, generation: 1, partID: 1},
	})
	closeErr := appender.close()
	if err != nil || closeErr != nil || len(refs) != 1 {
		t.Fatalf("append encrypted asset: err=%v closeErr=%v refs=%d", err, closeErr, len(refs))
	}
	ref := refs[0]

	// Confirm the directory-wide registry DOES hold rw's cipher.
	if got := columnAssetCipherForRoot(rootDir); got == nil {
		t.Fatal("expected DirCipher(rootDir) to contain rw's registered cipher")
	}

	// 1. Handle-bound direct read with explicit nil cipher MUST fail with ErrMissingKeyRing.
	if _, err := readColumnPhysicalAssetFromManagerWithCipher(rootDir, ref, nil); !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("unkeyed direct read err=%v, want ErrMissingKeyRing", err)
	}
	if got, err := readColumnPhysicalAssetFromManagerWithCipher(rootDir, ref, rw.FrameCipher()); err != nil || !bytes.Equal(got, plain) {
		t.Fatalf("keyed direct read = (%q, %v), want %q", got, err, plain)
	}

	// 2. Handle-bound read cache (and shared row reader) with explicit nil cipher MUST fail with ErrMissingKeyRing.
	rowCfg := cfg
	rowCfg.Enabled = true
	rowCfg.ActiveManifest = &ColumnManifestIdentity{Generation: 1}
	unkeyedView := columnPhysicalScanSnapshotView{
		ColumnAssetRootDir: rootDir,
		AssetNamespace:     cfg.AssetManager.Namespace,
		ColumnStoreEnabled: true,
		Config:             rowCfg,
		cipher:             nil,
		cipherBound:        true,
	}
	unkeyedReader, err := newColumnPhysicalRowReaderFromSnapshotView(unkeyedView, columnPhysicalRowReaderOptions{MaxDecodedBlocks: 1})
	if err != nil {
		t.Fatalf("newColumnPhysicalRowReaderFromSnapshotView(unkeyed): %v", err)
	}
	defer func() { _ = unkeyedReader.Close() }()
	if _, err := unkeyedReader.readCache.read(ref, nil); !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("unkeyed row reader readCache.read err=%v, want ErrMissingKeyRing", err)
	}

	keyedView := unkeyedView
	keyedView.cipher = rw.FrameCipher()
	keyedReader, err := newColumnPhysicalRowReaderFromSnapshotView(keyedView, columnPhysicalRowReaderOptions{MaxDecodedBlocks: 1})
	if err != nil {
		t.Fatalf("newColumnPhysicalRowReaderFromSnapshotView(keyed): %v", err)
	}
	defer func() { _ = keyedReader.Close() }()
	if got, err := keyedReader.readCache.read(ref, nil); err != nil || !bytes.Equal(got, plain) {
		t.Fatalf("keyed row reader readCache.read = (%q, %v), want %q", got, err, plain)
	}

	// 3. Handle-bound prepared HNSW search pack decode options with explicit nil cipher
	// MUST NOT fall back to DirCipher(rootDir), and opening an encrypted block returns ErrMissingKeyRing.
	unkeyedPackOpts := columnHNSWSearchPackDecodeOptions{
		DecryptRootDir:     rootDir,
		DecryptCipher:      nil,
		DecryptCipherBound: true,
	}
	if got := unkeyedPackOpts.decryptCipher(); got != nil {
		t.Fatalf("expected unkeyed HNSW decode options decryptCipher() == nil, got %v", got)
	}
	sealedRaw, err := SealColumnAssetBlock(fc, ref.FileID, ref.Offset, plain)
	if err != nil {
		t.Fatalf("SealColumnAssetBlock: %v", err)
	}
	if _, err := OpenColumnAssetBlock(unkeyedPackOpts.decryptCipher(), ref.FileID, ref.Offset, sealedRaw); !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("unkeyed HNSW OpenColumnAssetBlock err=%v, want ErrMissingKeyRing", err)
	}
	keyedPackOpts := columnHNSWSearchPackDecodeOptions{
		DecryptRootDir:     rootDir,
		DecryptCipher:      rw.FrameCipher(),
		DecryptCipherBound: true,
	}
	if got := keyedPackOpts.decryptCipher(); got != rw.FrameCipher() {
		t.Fatalf("expected keyed HNSW decode options decryptCipher() == rw.FrameCipher(), got %v", got)
	}
	if got, err := OpenColumnAssetBlock(keyedPackOpts.decryptCipher(), ref.FileID, ref.Offset, sealedRaw); err != nil || !bytes.Equal(got, plain) {
		t.Fatalf("keyed HNSW OpenColumnAssetBlock = (%q, %v), want %q", got, err, plain)
	}

	// 4. Root-only wrappers MUST preserve unbound semantics (resolving DirCipher(rootDir)),
	// while WithCipher(..., nil) stays handle-bound and fails with ErrMissingKeyRing.
	typedRef := columnManifestAssetRefForScan{
		Ref:    ref,
		Rows:   1,
		Reason: ColumnPublishOperationInsert,
	}
	typedRef.Ref.Kind = ColumnAssetKindTCS1TypedColumnPart
	if _, _, err := loadColumnVectorGraphTypedColumnVectorPartAtRoot(rootDir, "docs", cfg, typedRef, 1, TypedStorageField{}, typedColumnAdapterColumn{}, mappedresource.NewManager(), nil); errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("expected unbound loadColumnVectorGraphTypedColumnVectorPartAtRoot to resolve DirCipher, got %v", err)
	}
	if _, _, err := loadColumnVectorGraphTypedColumnVectorPartAtRootWithCipher(rootDir, "docs", cfg, typedRef, 1, TypedStorageField{}, typedColumnAdapterColumn{}, mappedresource.NewManager(), nil, nil); !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("expected bound-nil loadColumnVectorGraphTypedColumnVectorPartAtRootWithCipher to return ErrMissingKeyRing, got %v", err)
	}
	if got, err := readVectorPartitionDirectoryAssetV2(rootDir, VectorPartitionAssetV1{Ref: ref}); err != nil || !bytes.Equal(got, plain) {
		t.Fatalf("expected unbound readVectorPartitionDirectoryAssetV2 to resolve DirCipher, got (%q, %v)", got, err)
	}
	if _, err := readVectorPartitionDirectoryAssetWithCipherV2(rootDir, VectorPartitionAssetV1{Ref: ref}, nil); !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("expected bound-nil readVectorPartitionDirectoryAssetWithCipherV2 to return ErrMissingKeyRing, got %v", err)
	}
	qRaw, qRes, _, err := readColumnVectorGraphQuantizedAssetResourceBytesWithSourceAccess(context.Background(), rootDir, ref, nil)
	if err != nil || !bytes.Equal(qRaw, plain) {
		if qRes != nil {
			_ = qRes.close()
		}
		t.Fatalf("expected unbound readColumnVectorGraphQuantizedAssetResourceBytesWithSourceAccess to resolve DirCipher, got (%q, %v)", qRaw, err)
	}
	if err := qRes.close(); err != nil {
		t.Fatalf("qRes.close: %v", err)
	}
	if _, badRes, _, err := readColumnVectorGraphQuantizedAssetResourceBytesWithSourceAccessAndCipher(context.Background(), rootDir, ref, nil, nil); !errors.Is(err, crypto.ErrMissingKeyRing) {
		if badRes != nil {
			_ = badRes.close()
		}
		t.Fatalf("expected bound-nil readColumnVectorGraphQuantizedAssetResourceBytesWithSourceAccessAndCipher to return ErrMissingKeyRing, got %v", err)
	}

	// 5. Unbound section acquisition and source access preserve DirCipher lookup,
	// while bound-nil fails closed with ErrMissingKeyRing.
	if err := withColumnVectorGraphSourceAsset(nil, context.Background(), rootDir, ref, "unbound section test", func(got []byte) error {
		if !bytes.Equal(got, plain) {
			return fmt.Errorf("got %q want %q", got, plain)
		}
		return nil
	}); err != nil {
		t.Fatalf("expected unbound withColumnVectorGraphSourceAsset to resolve DirCipher, got %v", err)
	}
	if err := withColumnVectorGraphSourceAssetWithCipher(nil, context.Background(), rootDir, ref, "bound nil section test", nil, func([]byte) error { return nil }); !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("expected bound-nil withColumnVectorGraphSourceAssetWithCipher to return ErrMissingKeyRing, got %v", err)
	}
	secMgr := mappedresource.NewManager()
	secKey := mappedresource.Key{
		Class:      mappedresource.ClassTypedColumnAsset,
		Namespace:  ref.Namespace,
		Kind:       string(ref.Kind),
		Generation: ref.Generation,
		PartID:     ref.PartID,
		FileID:     ref.FileID,
		Offset:     ref.Offset,
		Length:     int64(len(plain)),
		Checksum:   uint64(page.Checksum(plain)),
	}
	secScope := mappedresource.Scope{Kind: mappedresource.ScopeColumnPartReader, ID: "unbound-section-test", Namespace: ref.Namespace, Generation: ref.Generation, Reason: "unbound section test"}
	secOpts := mappedresource.AcquireOptions{Reason: "unbound section test", ValidationMode: mappedresource.ValidationVerify, PreferMapped: true, AllowHeapCopy: true, ResourceRoot: rootDir}
	if h, err := acquireColumnVectorGraphSectionHandle(rootDir, ref, secKey.Offset, secKey.Length, secMgr, secKey, secScope, secOpts, nil); err != nil {
		t.Fatalf("expected unbound acquireColumnVectorGraphSectionHandle to resolve DirCipher, got %v", err)
	} else {
		if !bytes.Equal(h.Bytes(), plain) {
			_ = h.Release()
			t.Fatalf("unbound section bytes=%q want %q", h.Bytes(), plain)
		}
		if relErr := h.Release(); relErr != nil {
			t.Fatalf("h.Release: %v", relErr)
		}
	}
	if badH, err := acquireColumnVectorGraphSectionHandleWithCipher(rootDir, ref, secKey.Offset, secKey.Length, secMgr, secKey, secScope, secOpts, nil, nil); !errors.Is(err, crypto.ErrMissingKeyRing) {
		if badH != nil {
			_ = badH.Release()
		}
		t.Fatalf("expected bound-nil acquireColumnVectorGraphSectionHandleWithCipher to return ErrMissingKeyRing, got %v", err)
	}

	// 6. Bound-nil reader must NOT reuse persistent-pool verification warmed by keyed reader.
	warmCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(rootDir, cfg.AssetManager.Namespace, ColumnAssetReadIntegrityCachedVerify)
	if err != nil {
		t.Fatalf("newColumnPhysicalAssetReadCacheWithIntegrity(warm): %v", err)
	}
	warmCache.setCipher(rw.FrameCipher())
	warmCache.returnViews = true
	if got, err := warmCache.read(ref, nil); err != nil || !bytes.Equal(got, plain) {
		_ = warmCache.close()
		t.Fatalf("warm keyed read = (%q, %v), want %q", got, err, plain)
	}
	defer func() { _ = warmCache.close() }()

	boundNilCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(rootDir, cfg.AssetManager.Namespace, ColumnAssetReadIntegrityCachedVerify)
	if err != nil {
		t.Fatalf("newColumnPhysicalAssetReadCacheWithIntegrity(boundNil): %v", err)
	}
	boundNilCache.setCipher(nil)
	boundNilCache.returnViews = true
	defer func() { _ = boundNilCache.close() }()
	if verified, err := boundNilCache.isVerifiedInPersistentPool(ref); err != nil || verified {
		t.Fatalf("expected bound-nil isVerifiedInPersistentPool == (false, nil), got (%t, %v)", verified, err)
	}
	if _, err := boundNilCache.read(ref, nil); !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("expected bound-nil read after warm cache to return ErrMissingKeyRing, got %v", err)
	}

	// 7. Explicit RegisterColumnAssetCipher returns strictly bound explicit cipher
	// (never falling back to crypto.DirCipher's merged sibling-handle keys), on
	// both asset root and parent dbDir.
	unkeyedDir := t.TempDir()
	unkeyedDB, err := backenddb.Open(backenddb.Options{Dir: unkeyedDir})
	if err != nil {
		t.Fatalf("Open(unkeyedDB): %v", err)
	}
	defer func() { _ = unkeyedDB.Close() }()
	if gotCipher, bound := resolveHandleColumnAssetCipher(unkeyedDB); !bound || gotCipher != nil {
		t.Fatalf("expected unkeyed handle without RegisterColumnAssetCipher to return (nil, true), got (%v, %t)", gotCipher, bound)
	}
	if gotCipher, bound := resolveHandleColumnAssetCipher(rw); !bound || gotCipher != rw.FrameCipher() {
		t.Fatalf("expected keyed handle to return (rw.FrameCipher(), true), got (%v, %t)", gotCipher, bound)
	}

	// (a) Explicit registration on dbDir (parent of ColumnAssetRootDir).
	RegisterColumnAssetCipher(unkeyedDB.Dir(), fc)
	if gotCipher, bound := resolveHandleColumnAssetCipher(unkeyedDB); !bound || gotCipher != fc {
		UnregisterColumnAssetCipher(unkeyedDB.Dir())
		t.Fatalf("expected RegisterColumnAssetCipher(dbDir) to return (fc, true), got (%v, %t)", gotCipher, bound)
	}
	UnregisterColumnAssetCipher(unkeyedDB.Dir())

	// (b) Explicit registration on asset root alongside a keyed sibling handle
	// MUST return ONLY the explicit cipher and MUST NOT inherit the sibling's key.
	siblingRing := testTCAKeyRing(t, 99, 0x77)
	siblingFC, err := crypto.NewFrameCipher(siblingRing)
	if err != nil {
		t.Fatal(err)
	}
	unregSibling := crypto.RegisterDirCipherHandle(unkeyedDB.ColumnAssetRootDir(), siblingFC)
	defer unregSibling()
	RegisterColumnAssetCipher(unkeyedDB.ColumnAssetRootDir(), fc)
	defer UnregisterColumnAssetCipher(unkeyedDB.ColumnAssetRootDir())
	if gotCipher, bound := resolveHandleColumnAssetCipher(unkeyedDB); !bound || gotCipher != fc {
		t.Fatalf("expected unkeyed handle with explicit RegisterColumnAssetCipher to return (fc, true), got (%v, %t)", gotCipher, bound)
	}

	// Verify InspectTypedColumnPartMetadata on an unkeyed DB with explicit
	// RegisterColumnAssetCipher resolves the registered cipher instead of
	// returning crypto.ErrMissingKeyRing.
	_, srcCol, closeSrc, _ := openColumnPhysicalJSONBenchTypedColumnPartFixture1947(t, columnPhysicalJSONBenchParityEventsP0())
	defer closeSrc()
	srcView, closeSrcView, err := srcCol.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(context.Background(), columnManifestScanAllSidecars())
	if err != nil {
		t.Fatalf("prepare source view: %v", err)
	}
	if len(srcView.AssetRefs) != 1 || len(srcView.TypedColumnPartRefs) != 1 {
		closeSrcView()
		t.Fatalf("source fixture refs row=%d typed=%d want 1/1", len(srcView.AssetRefs), len(srcView.TypedColumnPartRefs))
	}
	srcRow := srcView.AssetRefs[0]
	srcTyped := srcView.TypedColumnPartRefs[0]
	typedPlain, err := readColumnPhysicalAssetFromManager(srcView.ColumnAssetRootDir, srcTyped.Ref)
	if err != nil {
		closeSrcView()
		t.Fatalf("read source typed part: %v", err)
	}
	typedCfg := srcView.FullConfig
	closeSrcView()

	unkeyedRoot := unkeyedDB.ColumnAssetRootDir()
	typedApp, appErr := newColumnPhysicalAssetSegmentAppender(unkeyedRoot, typedCfg, columnAssetM12ASegmentFileID+2)
	if appErr != nil {
		t.Fatalf("newColumnPhysicalAssetSegmentAppender(unkeyed explicit): %v", appErr)
	}
	encTypedRefs, err := typedApp.appendKinds([]columnPhysicalAssetAppendItem{
		{payload: typedPlain, kind: srcTyped.Ref.Kind, generation: srcTyped.Ref.Generation, partID: srcTyped.Ref.PartID},
	})
	closeErr = typedApp.close()
	if err != nil || closeErr != nil || len(encTypedRefs) != 1 {
		t.Fatalf("append encrypted typed part (unkeyed explicit): err=%v closeErr=%v refs=%d", err, closeErr, len(encTypedRefs))
	}
	rowVal, err := encodeColumnManifestPartRecord(ColumnPreparedAsset{
		Ref:      srcRow.Ref,
		Rows:     srcRow.Rows,
		Bytes:    srcRow.Ref.Length,
		PartRole: srcRow.Role,
		Reason:   string(srcRow.Reason),
	})
	if err != nil {
		t.Fatalf("encode row manifest record: %v", err)
	}
	typedVal, err := encodeColumnManifestPartRecord(ColumnPreparedAsset{
		Ref:      encTypedRefs[0],
		Rows:     srcTyped.Rows,
		Bytes:    encTypedRefs[0].Length,
		PartRole: srcTyped.Role,
		Reason:   string(srcTyped.Reason),
	})
	if err != nil {
		t.Fatalf("encode typed manifest record: %v", err)
	}
	recs := []columnManifestRecord{
		{key: columnManifestPartRecordKey(srcRow.Ref.Generation, srcRow.Ref.PartID), value: rowVal},
		{key: columnManifestPartRecordKey(encTypedRefs[0].Generation, encTypedRefs[0].PartID), value: typedVal},
	}
	summaries, err := inspectTypedColumnPartMetadataFromRecords(context.Background(), unkeyedDB, typedCfg, recs, false)
	if err != nil {
		t.Fatalf("inspectTypedColumnPartMetadataFromRecords(unkeyed explicit RegisterColumnAssetCipher): %v", err)
	}
	if len(summaries) != 1 || summaries[0].Generation != srcRow.Ref.Generation || summaries[0].Rows != srcRow.Rows || summaries[0].TypedPartBytes != encTypedRefs[0].Length {
		t.Fatalf("unexpected summaries: %+v", summaries)
	}

	// 8. All 4 pooled graph-state decoders MUST reject encrypted state with
	// crypto.ErrMissingKeyRing when cipher==nil && cipherBound==true even while
	// a sibling handle holds a key in DirCipher.
	encRaw, err := SealColumnAssetBlock(fc, ref.FileID, ref.Offset, plain)
	if err != nil {
		t.Fatalf("SealColumnAssetBlock(pooled state): %v", err)
	}
	stateAsset := columnVectorIndexStateAssetSnapshot{AssetBytes: int64(len(plain)), Ref: ref}
	if _, _, err := newColumnVectorGraphAdjacencyStateDirectSourceFromRawWithCipher(rootDir, "docs", VectorIndexDefinition{Name: "v"}, columnVectorIndexStateSnapshot{}, stateAsset, 0, cfg, typedColumnAdapterColumn{}, encRaw, nil, nil); !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("adjacency pooled bound-nil err=%v, want ErrMissingKeyRing", err)
	}
	if _, _, err := newColumnVectorGraphDocumentIDStateSourceFromRawImageWithSourceAccessAndCipher(rootDir, "docs", VectorIndexDefinition{Name: "v"}, cfg, typedColumnAdapterColumn{}, columnVectorIndexStateSnapshot{}, stateAsset, encRaw, nil, nil); !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("document_id pooled bound-nil err=%v, want ErrMissingKeyRing", err)
	}
	if _, _, err := newColumnVectorGraphInvNormStateSourceFromRawWithCipher(rootDir, "docs", VectorIndexDefinition{Name: "v"}, columnVectorIndexStateSnapshot{}, stateAsset, cfg, typedColumnAdapterColumn{}, encRaw, nil, nil); !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("inv_norm pooled bound-nil err=%v, want ErrMissingKeyRing", err)
	}
	if _, _, err := openColumnVectorGraphRowRefStateFieldDirectViewFromRawWithCipher(rootDir, "docs", columnVectorIndexStateSnapshot{}, stateAsset, "", mappedresource.NewManager(), cfg, typedColumnAdapterColumn{}, encRaw, nil, nil); !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("row_ref pooled bound-nil err=%v, want ErrMissingKeyRing", err)
	}
	// Non-pooled bound-nil setup also fails closed with ErrMissingKeyRing.
	if err := withColumnVectorGraphSourceAssetWithCipher(nil, context.Background(), rootDir, ref, "non-pooled bound-nil", nil, func([]byte) error { return nil }); !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("non-pooled bound-nil err=%v, want ErrMissingKeyRing", err)
	}
	// Unbound pooled decoders still resolve DirCipher (do NOT return ErrMissingKeyRing).
	if _, _, err := newColumnVectorGraphAdjacencyStateDirectSourceFromRaw(rootDir, "docs", VectorIndexDefinition{Name: "v"}, columnVectorIndexStateSnapshot{}, stateAsset, 0, cfg, typedColumnAdapterColumn{}, encRaw, nil); errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("expected unbound adjacency pooled decode to resolve DirCipher, got %v", err)
	}
	if _, _, err := newColumnVectorGraphDocumentIDStateSourceFromRawImageWithSourceAccess(rootDir, "docs", VectorIndexDefinition{Name: "v"}, cfg, typedColumnAdapterColumn{}, columnVectorIndexStateSnapshot{}, stateAsset, encRaw, nil); errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("expected unbound document_id pooled decode to resolve DirCipher, got %v", err)
	}
	if _, _, err := newColumnVectorGraphInvNormStateSourceFromRaw(rootDir, "docs", VectorIndexDefinition{Name: "v"}, columnVectorIndexStateSnapshot{}, stateAsset, cfg, typedColumnAdapterColumn{}, encRaw, nil); errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("expected unbound inv_norm pooled decode to resolve DirCipher, got %v", err)
	}
	if _, _, err := openColumnVectorGraphRowRefStateFieldDirectViewFromRaw(rootDir, "docs", columnVectorIndexStateSnapshot{}, stateAsset, "", mappedresource.NewManager(), cfg, typedColumnAdapterColumn{}, encRaw, nil); errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("expected unbound row_ref pooled decode to resolve DirCipher, got %v", err)
	}
}

func TestColumnAssetEncryptionCombinedExplicitRegistrations(t *testing.T) {
	t.Run("keyed_handle_reads_own_and_explicit_asset_key", func(t *testing.T) {
		dir := t.TempDir()
		ownRing := testTCAKeyRing(t, 11, 0x11)
		explicitRing := testTCAKeyRing(t, 22, 0x22)
		siblingRing := testTCAKeyRing(t, 33, 0x33)

		explicitFC, err := crypto.NewFrameCipher(explicitRing)
		if err != nil {
			t.Fatal(err)
		}
		siblingFC, err := crypto.NewFrameCipher(siblingRing)
		if err != nil {
			t.Fatal(err)
		}

		rw, err := backenddb.Open(backenddb.Options{
			Dir:               dir,
			EncryptionKeyRing: ownRing,
		})
		if err != nil {
			t.Fatalf("Open(rw): %v", err)
		}
		defer func() { _ = rw.Close() }()

		rootDir := rw.ColumnAssetRootDir()
		RegisterColumnAssetCipher(rootDir, explicitFC)
		defer UnregisterColumnAssetCipher(rootDir)

		// Register an unrelated sibling handle cipher directly in crypto.DirCipher.
		unregSibling := crypto.RegisterDirCipherHandle(rootDir, siblingFC)
		defer unregSibling()

		resolved, bound := resolveHandleColumnAssetCipher(rw)
		if !bound || resolved == nil {
			t.Fatalf("resolveHandleColumnAssetCipher = (%v, %v), want non-nil bound cipher", resolved, bound)
		}

		// Writer key selection remains the keyed handle's own active key.
		ownPlain := []byte("owned-key-payload")
		ownSealed, err := SealColumnAssetBlock(resolved, 1, 0, ownPlain)
		if err != nil {
			t.Fatalf("SealColumnAssetBlock(resolved): %v", err)
		}
		if got, err := OpenColumnAssetBlock(rw.FrameCipher(), 1, 0, ownSealed); err != nil || !bytes.Equal(got, ownPlain) {
			t.Fatalf("expected keyed handle's own key to decrypt block written via resolved cipher: (%q, %v)", got, err)
		}

		// Reads succeed for both the handle's own key and the active explicit asset key.
		expPlain := []byte("explicit-asset-key-payload")
		expSealed, err := SealColumnAssetBlock(explicitFC, 2, 0, expPlain)
		if err != nil {
			t.Fatalf("SealColumnAssetBlock(explicit): %v", err)
		}
		if got, err := OpenColumnAssetBlock(resolved, 2, 0, expSealed); err != nil || !bytes.Equal(got, expPlain) {
			t.Fatalf("keyed handle failed to read explicit asset key: (%q, %v)", got, err)
		}

		// Sibling handle's key registered only in DirCipher MUST NOT be inherited.
		sibSealed, err := SealColumnAssetBlock(siblingFC, 3, 0, []byte("sibling-only-payload"))
		if err != nil {
			t.Fatalf("SealColumnAssetBlock(sibling): %v", err)
		}
		if _, err := OpenColumnAssetBlock(resolved, 3, 0, sibSealed); !errors.Is(err, crypto.ErrKeyNotFound) {
			t.Fatalf("expected ErrKeyNotFound for sibling-only key on keyed handle, got %v", err)
		}
	})

	t.Run("unkeyed_handle_reads_multiple_explicit_keys_without_sibling", func(t *testing.T) {
		dir := t.TempDir()
		expRing1 := testTCAKeyRing(t, 41, 0x41)
		expRing2 := testTCAKeyRing(t, 42, 0x42)
		siblingRing := testTCAKeyRing(t, 43, 0x43)

		expFC1, err := crypto.NewFrameCipher(expRing1)
		if err != nil {
			t.Fatal(err)
		}
		expFC2, err := crypto.NewFrameCipher(expRing2)
		if err != nil {
			t.Fatal(err)
		}
		siblingFC, err := crypto.NewFrameCipher(siblingRing)
		if err != nil {
			t.Fatal(err)
		}

		rw, err := backenddb.Open(backenddb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("Open(unkeyed): %v", err)
		}
		defer func() { _ = rw.Close() }()

		rootDir := rw.ColumnAssetRootDir()
		RegisterColumnAssetCipher(rootDir, expFC1)
		defer UnregisterColumnAssetCipher(rootDir)
		RegisterColumnAssetCipher(rootDir, expFC2)
		defer UnregisterColumnAssetCipher(rootDir)

		unregSibling := crypto.RegisterDirCipherHandle(rootDir, siblingFC)
		defer unregSibling()

		resolved, bound := resolveHandleColumnAssetCipher(rw)
		if !bound || resolved == nil {
			t.Fatalf("resolveHandleColumnAssetCipher = (%v, %v), want non-nil bound cipher", resolved, bound)
		}

		// Both active explicit keys decrypt through the combined bound policy.
		plain1 := []byte("explicit-key-one")
		sealed1, err := SealColumnAssetBlock(expFC1, 1, 0, plain1)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := OpenColumnAssetBlock(resolved, 1, 0, sealed1); err != nil || !bytes.Equal(got, plain1) {
			t.Fatalf("unkeyed handle failed to read first explicit key: (%q, %v)", got, err)
		}

		plain2 := []byte("explicit-key-two")
		sealed2, err := SealColumnAssetBlock(expFC2, 2, 0, plain2)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := OpenColumnAssetBlock(resolved, 2, 0, sealed2); err != nil || !bytes.Equal(got, plain2) {
			t.Fatalf("unkeyed handle failed to read second explicit key: (%q, %v)", got, err)
		}

		// Unregistered sibling handle key MUST still be rejected.
		sibSealed, err := SealColumnAssetBlock(siblingFC, 3, 0, []byte("sibling-secret"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := OpenColumnAssetBlock(resolved, 3, 0, sibSealed); !errors.Is(err, crypto.ErrKeyNotFound) {
			t.Fatalf("expected ErrKeyNotFound for sibling-only key on unkeyed handle, got %v", err)
		}
	})
}

func TestColumnAssetEncryptionNativeTypedIgnoresSiblingDirCipher(t *testing.T) {
	if !ordinaryColumnStableAuthorityEnabled() {
		t.Skip("stable relative namespace unavailable")
	}
	opts := nativeTypedGroupOptions(t.TempDir())
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() {
		if closeErr := owner.Close(); closeErr != nil {
			t.Errorf("owner.Close: %v", closeErr)
		}
	}()
	siblingRing := testTCAKeyRing(t, 91, 0x5A)
	siblingFC, err := crypto.NewFrameCipher(siblingRing)
	if err != nil {
		t.Fatal(err)
	}
	// Register an unrelated sibling cipher directly in crypto.DirCipher.
	// Unkeyed native typed materialization MUST NOT pick it up when writing parts.
	unregSibling := crypto.RegisterDirCipherHandle(owner.Dir(), siblingFC)
	defer unregSibling()

	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	defer func() {
		if closeErr := mgr.Close(); closeErr != nil {
			t.Errorf("mgr.Close: %v", closeErr)
		}
	}()
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "native_no_sibling_cipher",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				RetainedPayload:         ColumnRetainedPayloadFull,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingJSON,
				Columns: []ColumnStoreColumn{
					{Name: "ts", Path: "ts", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("native_no_sibling_cipher")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatch(
		[][]byte{[]byte("d1"), []byte("d2")},
		[][]byte{[]byte(`{"ts":1}`), []byte(`{"ts":2}`)},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	// If materialization erroneously picked up siblingFC, handle-bound inspection
	// (which excludes DirCipher) fails with crypto.ErrMissingKeyRing.
	parts, err := col.InspectTypedColumnPartMetadata(context.Background())
	if err != nil {
		t.Fatalf("InspectTypedColumnPartMetadata(native) failed with sibling DirCipher registered: %v", err)
	}
	if len(parts) == 0 {
		t.Fatal("expected at least one typed-column part")
	}
	// Unregister sibling and re-verify the written segments remain readable.
	unregSibling()
	if _, err := col.InspectTypedColumnPartMetadata(context.Background()); err != nil {
		t.Fatalf("InspectTypedColumnPartMetadata(native) failed after unregistering sibling DirCipher: %v", err)
	}
}

func TestColumnAssetEncryptionInsertOnlyMergePathsRejectSiblingKey(t *testing.T) {
	dir := t.TempDir()
	siblingRing := testTCAKeyRing(t, 81, 0x61)
	siblingFC, err := crypto.NewFrameCipher(siblingRing)
	if err != nil {
		t.Fatal(err)
	}
	rw, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open(unkeyed): %v", err)
	}
	defer func() { _ = rw.Close() }()
	rootDir := rw.ColumnAssetRootDir()

	cfg := *testTypedStorageCompatibilityConfig(ColumnRetainedPayloadNone)
	cfg.Enabled = true
	cfg.AssetManager = testTCAAssetManagerConfig("enc_merge_unkeyed_ns")
	cfg.ActiveManifest = &ColumnManifestIdentity{Generation: 1}

	// Write an encrypted asset block using siblingFC, leaving siblingFC registered
	// only in crypto.DirCipher (NOT on rw or explicit RegisterColumnAssetCipher).
	unregSibling := crypto.RegisterDirCipherHandle(rootDir, siblingFC)
	defer unregSibling()

	appender, err := newColumnPhysicalAssetSegmentAppender(rootDir, cfg, columnAssetM12ASegmentFileID)
	if err != nil {
		t.Fatalf("newColumnPhysicalAssetSegmentAppender: %v", err)
	}
	refs, err := appender.appendKinds([]columnPhysicalAssetAppendItem{
		{payload: []byte("encrypted-merge-input"), kind: ColumnAssetKindTCS1PartImage, generation: 1, partID: 1},
	})
	closeErr := appender.close()
	if err != nil || closeErr != nil || len(refs) != 1 {
		t.Fatalf("append encrypted asset: err=%v closeErr=%v refs=%d", err, closeErr, len(refs))
	}
	assetRef := columnManifestAssetRefForScan{Ref: refs[0], Rows: 1, Reason: ColumnPublishOperationInsert}

	col := &Collection{db: rw, name: "docs"}
	state := columnStoreCompactionState{cfg: cfg, meta: CollectionMeta{Name: "docs"}}
	scanCtx := &insertOnlyMergeWaveScanContext{
		baseView: columnPhysicalScanSnapshotView{
			ColumnAssetRootDir: rootDir,
			AssetNamespace:     cfg.AssetManager.Namespace,
			ColumnStoreEnabled: true,
			Config:             cfg,
			cipher:             nil,
			cipherBound:        true,
		},
		assetRefsByGen: map[uint64][]columnManifestAssetRefForScan{1: {assetRef}},
		presentGens:    map[uint64]struct{}{1: {}},
		genRows:        map[uint64]int{1: 1},
	}

	// Materialized-row path MUST reject with ErrMissingKeyRing instead of decrypting via DirCipher.
	if _, _, _, err := col.materializeInsertOnlyWindowRowsWithSlabsForPreparedView(context.Background(), state, scanCtx, []uint64{1}, ColumnAssetReadIntegrityVerify, 1); !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("materializeInsertOnlyWindowRowsWithSlabsForPreparedView err=%v, want ErrMissingKeyRing", err)
	}
	// Compact-bucket path MUST reject with ErrMissingKeyRing instead of decrypting via DirCipher.
	var ws insertOnlyMergeWindowWorkerScratch
	if _, err := col.materializeInsertOnlyWindowIntoCompactBucket(context.Background(), state, scanCtx, []uint64{1}, ColumnAssetReadIntegrityVerify, &ws); !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("materializeInsertOnlyWindowIntoCompactBucket err=%v, want ErrMissingKeyRing", err)
	}
}

func TestVectorPartitionStoredAssetChecksumEncrypted(t *testing.T) {
	rootDir := t.TempDir()
	ring := testTCAKeyRing(t, 82, 0x72)
	fc, err := crypto.NewFrameCipher(ring)
	if err != nil {
		t.Fatal(err)
	}
	cfg := *testTypedStorageCompatibilityConfig(ColumnRetainedPayloadNone)
	cfg.AssetManager = testTCAAssetManagerConfig("enc_vp_checksum_ns")

	plain := []byte("vector-partition-router-page-payload")
	appender, err := newColumnPhysicalAssetSegmentAppender(rootDir, cfg, columnAssetM12ASegmentFileID)
	if err != nil {
		t.Fatalf("newColumnPhysicalAssetSegmentAppender: %v", err)
	}
	appender.setCipherBound(fc, true)
	refs, err := appender.appendKinds([]columnPhysicalAssetAppendItem{
		{payload: plain, kind: ColumnAssetKindTCS1HNSWSearchPack, generation: 1, partID: 1},
	})
	closeErr := appender.close()
	if err != nil || closeErr != nil || len(refs) != 1 {
		t.Fatalf("append encrypted asset: err=%v closeErr=%v refs=%d", err, closeErr, len(refs))
	}
	ref := refs[0]
	if ref.Length <= int64(len(plain)) {
		t.Fatalf("expected encrypted ref length > plaintext len %d, got %d", len(plain), ref.Length)
	}

	gotBytes, gotSum, err := vectorPartitionStoredAssetChecksum(rootDir, ref, plain)
	if err != nil {
		t.Fatalf("vectorPartitionStoredAssetChecksum: %v", err)
	}
	if gotBytes != uint64(ref.Length) {
		t.Fatalf("stored bytes=%d, want %d", gotBytes, ref.Length)
	}
	plainSum := sha256.Sum256(plain)
	if gotSum == hex.EncodeToString(plainSum[:]) {
		t.Fatalf("expected stored checksum to differ from plaintext sha256")
	}
	// Descriptor must pass verifyVectorPartitionAssetsWithContextV1 against on-disk encrypted bytes.
	asset := VectorPartitionAssetV1{ID: "page-1", Ref: ref, Bytes: gotBytes, Checksum: gotSum}
	if err := verifyVectorPartitionAssetsWithContextV1(context.Background(), rootDir, cfg.AssetManager.Namespace, []VectorPartitionAssetV1{asset}); err != nil {
		t.Fatalf("verifyVectorPartitionAssetsWithContextV1: %v", err)
	}
}

func TestColumnAssetEncryptionSameKeyIDHandleAndExplicit(t *testing.T) {
	dir := t.TempDir()
	const sharedKeyID = uint32(99)
	ownRing := testTCAKeyRing(t, sharedKeyID, 0x11)
	explicitRing := testTCAKeyRing(t, sharedKeyID, 0x77)
	siblingRing := testTCAKeyRing(t, sharedKeyID, 0xAA)

	explicitFC, err := crypto.NewFrameCipher(explicitRing)
	if err != nil {
		t.Fatal(err)
	}
	siblingFC, err := crypto.NewFrameCipher(siblingRing)
	if err != nil {
		t.Fatal(err)
	}

	rw, err := backenddb.Open(backenddb.Options{
		Dir:               dir,
		EncryptionKeyRing: ownRing,
	})
	if err != nil {
		t.Fatalf("Open(rw): %v", err)
	}
	defer func() { _ = rw.Close() }()

	rootDir := rw.ColumnAssetRootDir()
	RegisterColumnAssetCipher(rootDir, explicitFC)
	defer UnregisterColumnAssetCipher(rootDir)

	unregSibling := crypto.RegisterDirCipherHandle(rootDir, siblingFC)
	defer unregSibling()

	resolved, bound := resolveHandleColumnAssetCipher(rw)
	if !bound || resolved == nil {
		t.Fatalf("resolveHandleColumnAssetCipher = (%v, %v), want non-nil bound cipher", resolved, bound)
	}

	// Writes MUST still select the handle's own key.
	ownPlain := []byte("handle-written-same-key-id")
	ownSealed, err := SealColumnAssetBlock(resolved, 1, 0, ownPlain)
	if err != nil {
		t.Fatalf("SealColumnAssetBlock(resolved): %v", err)
	}
	if got, err := OpenColumnAssetBlock(rw.FrameCipher(), 1, 0, ownSealed); err != nil || !bytes.Equal(got, ownPlain) {
		t.Fatalf("expected handle key to decrypt write from resolved cipher: (%q, %v)", got, err)
	}

	// Reads MUST decrypt both handle-written and explicit-written blocks sharing keyID=99.
	if got, err := OpenColumnAssetBlock(resolved, 1, 0, ownSealed); err != nil || !bytes.Equal(got, ownPlain) {
		t.Fatalf("resolved cipher failed to read handle-written block: (%q, %v)", got, err)
	}
	expPlain := []byte("explicit-written-same-key-id")
	expSealed, err := SealColumnAssetBlock(explicitFC, 2, 0, expPlain)
	if err != nil {
		t.Fatalf("SealColumnAssetBlock(explicit): %v", err)
	}
	if got, err := OpenColumnAssetBlock(resolved, 2, 0, expSealed); err != nil || !bytes.Equal(got, expPlain) {
		t.Fatalf("resolved cipher failed to read explicit-written block with same keyID: (%q, %v)", got, err)
	}

	// Unregistered sibling handle key sharing keyID=99 MUST still fail authentication.
	sibSealed, err := SealColumnAssetBlock(siblingFC, 3, 0, []byte("sibling-same-key-id"))
	if err != nil {
		t.Fatalf("SealColumnAssetBlock(sibling): %v", err)
	}
	if _, err := OpenColumnAssetBlock(resolved, 3, 0, sibSealed); !errors.Is(err, crypto.ErrAuthFailed) {
		t.Fatalf("expected ErrAuthFailed for sibling key sharing keyID=%d, got %v", sharedKeyID, err)
	}
}

func TestColumnAssetEncryptionNestedDBDoesNotInheritParentDirExplicitKey(t *testing.T) {
	base := t.TempDir()
	outerDir := filepath.Join(base, "outer")
	innerDir := filepath.Join(outerDir, "inner")
	if err := os.MkdirAll(innerDir, 0o700); err != nil {
		t.Fatal(err)
	}
	outerDB, err := backenddb.Open(backenddb.Options{Dir: outerDir})
	if err != nil {
		t.Fatalf("Open(outer): %v", err)
	}
	defer func() { _ = outerDB.Close() }()
	innerDB, err := backenddb.Open(backenddb.Options{Dir: innerDir})
	if err != nil {
		t.Fatalf("Open(inner): %v", err)
	}
	defer func() { _ = innerDB.Close() }()

	fc, err := crypto.NewFrameCipher(testTCAKeyRing(t, 123, 0x44))
	if err != nil {
		t.Fatal(err)
	}
	RegisterColumnAssetCipher(outerDir, fc)
	defer UnregisterColumnAssetCipher(outerDir)

	if got, bound := resolveHandleColumnAssetCipher(outerDB); !bound || got == nil {
		t.Fatalf("expected outerDB to resolve explicit cipher on outerDir, got (%v, %v)", got, bound)
	}
	if got, bound := resolveHandleColumnAssetCipher(innerDB); !bound || got != nil {
		t.Fatalf("expected nested unkeyed innerDB NOT to inherit outerDir explicit cipher, got (%v, %v)", got, bound)
	}
}

func TestDocumentMaterializerRefreshesCachesOnCipherGenChange(t *testing.T) {
	dir := t.TempDir()
	rw, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open(rw): %v", err)
	}
	defer func() { _ = rw.Close() }()

	cfg := *testTypedStorageCompatibilityConfig(ColumnRetainedPayloadNone)
	cfg.Enabled = true
	cfg.AssetManager = testTCAAssetManagerConfig("mat_cipher_gen_ns")
	col := &Collection{db: rw, name: "docs"}
	view := &CollectionReadView{collection: col}
	defer func() {
		if view.rowAssetReadCache != nil {
			_ = view.rowAssetReadCache.close()
		}
		if view.typedColumnAssetReadCache != nil {
			_ = view.typedColumnAssetReadCache.close()
		}
	}()

	if err := view.ensureAssetReadCaches(cfg, ColumnAssetReadIntegrityVerify); err != nil {
		t.Fatalf("ensureAssetReadCaches(1): %v", err)
	}
	firstRowCache := view.rowAssetReadCache
	firstTypedCache := view.typedColumnAssetReadCache
	if firstRowCache.effectiveCipher() != nil || firstTypedCache.effectiveCipher() != nil {
		t.Fatal("expected nil effectiveCipher before explicit registration")
	}

	// Same generation reuses both caches.
	if err := view.ensureAssetReadCaches(cfg, ColumnAssetReadIntegrityVerify); err != nil {
		t.Fatalf("ensureAssetReadCaches(2): %v", err)
	}
	if view.rowAssetReadCache != firstRowCache || view.typedColumnAssetReadCache != firstTypedCache {
		t.Fatal("expected caches to be reused when explicit cipher generation is unchanged")
	}

	// Registering an explicit cipher invalidates both caches and picks up the new cipher.
	fc, err := crypto.NewFrameCipher(testTCAKeyRing(t, 124, 0x55))
	if err != nil {
		t.Fatal(err)
	}
	RegisterColumnAssetCipher(rw.ColumnAssetRootDir(), fc)
	if err := view.ensureAssetReadCaches(cfg, ColumnAssetReadIntegrityVerify); err != nil {
		t.Fatalf("ensureAssetReadCaches(after register): %v", err)
	}
	secondRowCache := view.rowAssetReadCache
	secondTypedCache := view.typedColumnAssetReadCache
	if secondRowCache == firstRowCache || secondTypedCache == firstTypedCache {
		t.Fatal("expected both asset caches to be rebuilt after explicit cipher registration")
	}
	if secondRowCache.effectiveCipher() == nil || secondTypedCache.effectiveCipher() == nil {
		t.Fatal("expected rebuilt caches to bind newly registered explicit cipher")
	}

	// Unregistering invalidates both caches and drops the unregistered cipher.
	UnregisterColumnAssetCipher(rw.ColumnAssetRootDir())
	if err := view.ensureAssetReadCaches(cfg, ColumnAssetReadIntegrityVerify); err != nil {
		t.Fatalf("ensureAssetReadCaches(after unregister): %v", err)
	}
	if view.rowAssetReadCache == secondRowCache || view.typedColumnAssetReadCache == secondTypedCache {
		t.Fatal("expected both asset caches to be rebuilt after explicit cipher unregistration")
	}
	if view.rowAssetReadCache.effectiveCipher() != nil || view.typedColumnAssetReadCache.effectiveCipher() != nil {
		t.Fatal("expected rebuilt caches to drop unregistered explicit cipher")
	}

	// Registering/unregistering on an unrelated DB MUST NOT bump this handle's version
	// or invalidate its caches.
	stableRowCache := view.rowAssetReadCache
	stableTypedCache := view.typedColumnAssetReadCache
	unrelatedDir := t.TempDir()
	RegisterColumnAssetCipher(unrelatedDir, fc)
	if err := view.ensureAssetReadCaches(cfg, ColumnAssetReadIntegrityVerify); err != nil {
		t.Fatalf("ensureAssetReadCaches(after unrelated register): %v", err)
	}
	if view.rowAssetReadCache != stableRowCache || view.typedColumnAssetReadCache != stableTypedCache {
		t.Fatal("expected unrelated explicit cipher registration NOT to invalidate caches")
	}
	UnregisterColumnAssetCipher(unrelatedDir)
	if err := view.ensureAssetReadCaches(cfg, ColumnAssetReadIntegrityVerify); err != nil {
		t.Fatalf("ensureAssetReadCaches(after unrelated unregister): %v", err)
	}
	if view.rowAssetReadCache != stableRowCache || view.typedColumnAssetReadCache != stableTypedCache {
		t.Fatal("expected unrelated explicit cipher unregistration NOT to invalidate caches")
	}
}

func TestSharedPreparedLegacyScalarU8IgnoresUnrelatedCipherGenChange(t *testing.T) {
	dir := t.TempDir()
	unrelatedDir := t.TempDir()
	rw, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open(rw): %v", err)
	}
	defer func() { _ = rw.Close() }()

	_, _, s0 := resolveHandleColumnAssetCipherWithStamp(rw)
	fc, err := crypto.NewFrameCipher(testTCAKeyRing(t, 125, 0x66))
	if err != nil {
		t.Fatal(err)
	}

	// Unrelated directory register/unregister MUST leave stamp unchanged.
	RegisterColumnAssetCipher(unrelatedDir, fc)
	_, _, s1 := resolveHandleColumnAssetCipherWithStamp(rw)
	UnregisterColumnAssetCipher(unrelatedDir)
	_, _, s2 := resolveHandleColumnAssetCipherWithStamp(rw)
	if s1 != s0 || s2 != s0 {
		t.Fatalf("expected unrelated cipher changes not to alter handle stamp: s0=%+v s1=%+v s2=%+v", s0, s1, s2)
	}

	// Matching directory register and unregister MUST each produce a distinct stamp,
	// and re-registering after unregister MUST NOT collide with the earlier stamp.
	RegisterColumnAssetCipher(rw.ColumnAssetRootDir(), fc)
	_, _, s3 := resolveHandleColumnAssetCipherWithStamp(rw)
	UnregisterColumnAssetCipher(rw.ColumnAssetRootDir())
	_, _, s4 := resolveHandleColumnAssetCipherWithStamp(rw)
	RegisterColumnAssetCipher(rw.ColumnAssetRootDir(), fc)
	_, _, s5 := resolveHandleColumnAssetCipherWithStamp(rw)
	UnregisterColumnAssetCipher(rw.ColumnAssetRootDir())
	if s3 == s0 || s4 != s0 || s5 == s0 || s5 == s3 {
		t.Fatalf("unexpected stamp transitions across A->empty->A: s0=%+v s3=%+v s4=%+v s5=%+v", s0, s3, s4, s5)
	}
}

func TestColumnAssetCipherStampReclaimsRetiredDirsAndPreventsABA(t *testing.T) {
	explicitColumnAssetCiphersMu.RLock()
	before := len(explicitColumnAssetCiphers)
	explicitColumnAssetCiphersMu.RUnlock()

	fc, err := crypto.NewFrameCipher(testTCAKeyRing(t, 126, 0x77))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 50; i++ {
		d := t.TempDir()
		RegisterColumnAssetCipher(d, fc)
		UnregisterColumnAssetCipher(d)
	}

	explicitColumnAssetCiphersMu.RLock()
	after := len(explicitColumnAssetCiphers)
	explicitColumnAssetCiphersMu.RUnlock()
	if after != before {
		t.Fatalf("expected zero retained per-dir records after unregistering retired dirs: before=%d after=%d", before, after)
	}
}

func TestPreparedSearchCacheInvalidatesOnCipherStampChange(t *testing.T) {
	dir := t.TempDir()
	rw, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = rw.Close() }()
	if err := rw.SetSync([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	col := &Collection{db: rw, name: "docs"}
	fc, err := crypto.NewFrameCipher(testTCAKeyRing(t, 142, 0x33))
	if err != nil {
		t.Fatal(err)
	}
	RegisterColumnAssetCipher(rw.ColumnAssetRootDir(), fc)
	cleaned := false
	defer func() {
		if !cleaned {
			UnregisterColumnAssetCipher(rw.ColumnAssetRootDir())
		}
	}()

	opts := VectorIndexSearchOptions{IndexName: "vec", TopK: 1, Query: []float32{1}}
	slot := collectionVectorIndexPreparedSearchCacheSlotForOptions(opts, columnVectorGraphNativeSearchQueryModeExact)
	commitSeq, systemRoot := dbCommitSeqAndSystemRoot(rw)
	_, _, s1 := resolveHandleColumnAssetCipherWithStamp(rw)
	entry1 := &collectionVectorIndexPreparedSearchCacheEntry{
		ready:       make(chan struct{}),
		cipherStamp: s1,
		commitSeq:   commitSeq,
		systemRoot:  systemRoot,
		prepared: &collectionVectorIndexPreparedSearch{
			family:     collectionVectorIndexPreparedSearchFamilyExactHNSWPack,
			pack:       &columnHNSWSearchPackPreparedView{ephemeralHeap: true},
			packStatus: columnHNSWSearchPackPreparedStatusHeap,
		},
	}
	close(entry1.ready)
	col.vectorBufferedSearch = map[collectionVectorIndexPreparedSearchCacheSlot]*collectionVectorIndexPreparedSearchCacheEntry{
		slot: entry1,
	}

	// Unrelated registration MUST preserve both the routing probe and buffered cache hit.
	unrelatedDir := t.TempDir()
	RegisterColumnAssetCipher(unrelatedDir, fc)
	if !col.hasCachedPreparedVectorSearch(opts, columnVectorGraphNativeSearchQueryModeExact) {
		t.Fatal("expected hasCachedPreparedVectorSearch hit after unrelated cipher register")
	}
	if _, _, _, err := col.acquireCollectionVectorIndexPreparedSearchAtIdentityWithPin(opts, slot, func() (*collectionVectorIndexPreparedSearch, VectorIndexSearchResponse, error) {
		t.Fatal("unexpected rebuild after unrelated cipher register")
		return nil, VectorIndexSearchResponse{}, nil
	}, rw, commitSeq, systemRoot, nativeColumnGraphPreparedIdentity{}, false); err != nil {
		t.Fatalf("expected cache hit after unrelated cipher register, got %v", err)
	}
	UnregisterColumnAssetCipher(unrelatedDir)

	// Unregistering this DB's explicit cipher MUST invalidate the routing probe AND force rebuild on both ordinary and native paths.
	UnregisterColumnAssetCipher(rw.ColumnAssetRootDir())
	cleaned = true
	if col.hasCachedPreparedVectorSearch(opts, columnVectorGraphNativeSearchQueryModeExact) {
		t.Fatal("expected hasCachedPreparedVectorSearch miss after matching cipher unregister")
	}
	rebuilt := false
	sentinel := errors.New("rebuilt-under-new-stamp")
	if _, _, _, err := col.acquireCollectionVectorIndexPreparedSearchAtIdentityWithPin(opts, slot, func() (*collectionVectorIndexPreparedSearch, VectorIndexSearchResponse, error) {
		rebuilt = true
		return nil, VectorIndexSearchResponse{}, sentinel
	}, rw, commitSeq, systemRoot, nativeColumnGraphPreparedIdentity{}, false); !errors.Is(err, sentinel) || !rebuilt {
		t.Fatalf("expected ordinary buffered cache rebuild after unregister, got rebuilt=%t err=%v", rebuilt, err)
	}

	// Native identity path must also invalidate on cipher stamp change.
	natID := nativeColumnGraphPreparedIdentity{native: true, manifestGeneration: 1}
	natEntry := &collectionVectorIndexPreparedSearchCacheEntry{
		nativeIdentity: natID,
		ready:          make(chan struct{}),
		cipherStamp:    s1,
		prepared: &collectionVectorIndexPreparedSearch{
			family:     collectionVectorIndexPreparedSearchFamilyExactHNSWPack,
			pack:       &columnHNSWSearchPackPreparedView{ephemeralHeap: true},
			packStatus: columnHNSWSearchPackPreparedStatusHeap,
		},
	}
	close(natEntry.ready)
	col.vectorBufferedSearch = map[collectionVectorIndexPreparedSearchCacheSlot]*collectionVectorIndexPreparedSearchCacheEntry{
		slot: natEntry,
	}
	natRebuilt := false
	if _, _, _, err := col.acquireCollectionVectorIndexPreparedSearchAtIdentityWithPin(opts, slot, func() (*collectionVectorIndexPreparedSearch, VectorIndexSearchResponse, error) {
		natRebuilt = true
		return nil, VectorIndexSearchResponse{}, sentinel
	}, rw, commitSeq, systemRoot, natID, false); !errors.Is(err, sentinel) || !natRebuilt {
		t.Fatalf("expected native buffered cache rebuild after unregister, got rebuilt=%t err=%v", natRebuilt, err)
	}
}

func TestGenericSharedPreparedSearchVersionsByCipherStamp(t *testing.T) {
	dir := t.TempDir()
	rw, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = rw.Close() }()
	col := &Collection{db: rw, name: "docs"}
	fc, err := crypto.NewFrameCipher(testTCAKeyRing(t, 143, 0x44))
	if err != nil {
		t.Fatal(err)
	}
	RegisterColumnAssetCipher(rw.ColumnAssetRootDir(), fc)
	cleaned := false
	defer func() {
		if !cleaned {
			UnregisterColumnAssetCipher(rw.ColumnAssetRootDir())
		}
	}()

	builds := 0
	makeHolder := func() (*columnVectorGraphSharedPreparedSearch, error) {
		builds++
		adjacency := &columnVectorGraphAdjacencyDirectSources{}
		rowRefs := &columnVectorGraphRowRefStateSource{}
		docIDs := &columnVectorGraphDocumentIDStateSource{}
		return &columnVectorGraphSharedPreparedSearch{
			typedVectorSource:     &columnVectorGraphTypedColumnVectorSource{},
			rowRefSource:          rowRefs,
			documentIDSource:      docIDs,
			adjacencyLayerSources: adjacency,
			preparedSearch: &columnVectorGraphPreparedSearchView{
				rows:        0,
				dims:        1,
				vector:      columnVectorGraphPreparedVectorView{rows: 0, dims: 1},
				norm:        columnVectorGraphPreparedNormView{rows: 0, implicitUnit: true},
				adjacency:   adjacency,
				rowRefs:     rowRefs,
				documentIDs: docIDs,
			},
		}, nil
	}
	ref1, err := col.acquireColumnVectorGraphSharedPreparedSearch("generic-idx", makeHolder)
	if err != nil || builds != 1 {
		t.Fatalf("acquire(1): err=%v builds=%d", err, builds)
	}
	defer func() { _ = ref1.release() }()

	// Unrelated registration MUST reuse ref1's holder.
	unrelatedDir := t.TempDir()
	RegisterColumnAssetCipher(unrelatedDir, fc)
	ref2, err := col.acquireColumnVectorGraphSharedPreparedSearch("generic-idx", makeHolder)
	if err != nil || ref2.holder != ref1.holder || builds != 1 {
		t.Fatalf("expected unrelated cipher register to reuse generic holder: ref2==ref1:%t builds=%d err=%v", ref2 != nil && ref2.holder == ref1.holder, builds, err)
	}
	_ = ref2.release()
	UnregisterColumnAssetCipher(unrelatedDir)

	// Unregistering this DB's explicit cipher MUST build a new holder while keeping ref1's holder alive.
	UnregisterColumnAssetCipher(rw.ColumnAssetRootDir())
	cleaned = true
	ref3, err := col.acquireColumnVectorGraphSharedPreparedSearch("generic-idx", makeHolder)
	if err != nil || ref3.holder == ref1.holder || builds != 2 {
		t.Fatalf("expected matching cipher unregister to build new generic holder: same=%t builds=%d err=%v", ref3 != nil && ref3.holder == ref1.holder, builds, err)
	}
	_ = ref3.release()
}

func TestTypedColumnOneShotCacheInvalidatesOnExplicitCipherUnregister(t *testing.T) {
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()
	fc, err := crypto.NewFrameCipher(testTCAKeyRing(t, 144, 0x55))
	if err != nil {
		t.Fatal(err)
	}
	RegisterColumnAssetCipher(d.ColumnAssetRootDir(), fc)
	cleaned := false
	defer func() {
		if !cleaned {
			UnregisterColumnAssetCipher(d.ColumnAssetRootDir())
		}
	}()

	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()
	cfg := &ColumnStoreConfig{
		Enabled:                 true,
		RetainedPayload:         ColumnRetainedPayloadFull,
		RetainedPayloadEncoding: ColumnRetainedPayloadEncodingJSON,
		Columns: []ColumnStoreColumn{
			{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
			{Name: "ts", Path: "ts", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		},
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "tc_cipher_cache",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON, ColumnStore: cfg},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("tc_cipher_cache")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatch(
		[][]byte{[]byte("a"), []byte("b")},
		[][]byte{[]byte(`{"kind":"a","ts":10}`), []byte(`{"kind":"a","ts":20}`)},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	req := ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupCount, GroupColumn: "kind"}
	checkGroups := func(label string, res ColumnPhysicalQueryResult) {
		t.Helper()
		if len(res.Groups) != 1 || res.Groups[0].Key != "a" || res.Groups[0].Count != 2 {
			t.Fatalf("%s RunColumnPhysicalQuery groups=%+v, want [{Key:a Count:2}]", label, res.Groups)
		}
	}
	// Warm the one-shot cache.
	res, err := col.RunColumnPhysicalQuery(req)
	if err != nil {
		t.Fatalf("warm RunColumnPhysicalQuery: %v", err)
	}
	checkGroups("warm", res)
	col.typedColumnOneShotMu.Lock()
	warmEntries := len(col.typedColumnOneShot)
	col.typedColumnOneShotMu.Unlock()
	if warmEntries == 0 {
		t.Fatal("expected typed-column one-shot cache to be populated after warm query")
	}

	// Unrelated registration MUST preserve the warmed cache hit.
	unrelatedDir := t.TempDir()
	RegisterColumnAssetCipher(unrelatedDir, fc)
	res, err = col.RunColumnPhysicalQuery(req)
	if err != nil {
		t.Fatalf("unrelated RunColumnPhysicalQuery: %v", err)
	}
	checkGroups("unrelated", res)
	if !res.Diagnostics.TypedColumnOneShotCacheHit {
		t.Fatal("expected typed-column one-shot cache hit after unrelated cipher register")
	}
	UnregisterColumnAssetCipher(unrelatedDir)

	// Unregister the only usable explicit cipher without changing the DB snapshot.
	UnregisterColumnAssetCipher(d.ColumnAssetRootDir())
	cleaned = true
	if _, err := col.RunColumnPhysicalQuery(req); !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("expected ErrMissingKeyRing after unregistering explicit cipher, got %v", err)
	}
}

func TestQueryReadyEncryptedManualBaseAndAutoBasePlusDelta(t *testing.T) {
	if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
		t.Skip("query-ready generation file open requires read-only mmap support")
	}
	dir := t.TempDir()
	const keyID = uint32(131)
	ownRing := testTCAKeyRing(t, keyID, 0x31)
	siblingRing := testTCAKeyRing(t, keyID, 0x99)
	siblingFC, err := crypto.NewFrameCipher(siblingRing)
	if err != nil {
		t.Fatal(err)
	}
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{
		Dir:               dir,
		EncryptionKeyRing: ownRing,
	})
	if err != nil {
		t.Fatalf("Open(keyed): %v", err)
	}
	defer func() { _ = d.Close() }()

	// Register a conflicting sibling key sharing keyID=131 in DirCipher.
	// Handle-bound query-ready builds and opens MUST use d's own key, not siblingFC.
	unregSibling := crypto.RegisterDirCipherHandle(d.ColumnAssetRootDir(), siblingFC)
	defer unregSibling()

	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()
	cfg := &ColumnStoreConfig{
		Enabled:                 true,
		RetainedPayload:         ColumnRetainedPayloadFull,
		RetainedPayloadEncoding: ColumnRetainedPayloadEncodingJSON,
		Columns: []ColumnStoreColumn{
			{Name: "ts", Path: "ts", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		},
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "qr_enc_docs",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON, ColumnStore: cfg},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("qr_enc_docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	assertRangeEncrypted := func(label string, file QueryReadyColumnGenerationFile) {
		t.Helper()
		f, err := os.Open(file.Path)
		if err != nil {
			t.Fatalf("%s: open %q: %v", label, file.Path, err)
		}
		defer f.Close()
		var hdr [columnAssetEncryptedHeaderLen]byte
		if _, err := f.ReadAt(hdr[:], file.Offset); err != nil {
			t.Fatalf("%s: ReadAt header: %v", label, err)
		}
		if !hasColumnAssetEncryptedMagic(hdr[:]) {
			t.Fatalf("%s: expected encrypted header magic in %q at offset=%d", label, file.Path, file.Offset)
		}
	}

	// Batch 1 + manual base preparation.
	if _, err := col.InsertBatch(
		[][]byte{[]byte("k1"), []byte("k2")},
		[][]byte{[]byte(`{"ts":10}`), []byte(`{"ts":20}`)},
	); err != nil {
		t.Fatalf("InsertBatch(1): %v", err)
	}
	prepared, err := col.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{})
	if err != nil {
		t.Fatalf("PrepareQueryReadyColumnGeneration(encrypted): %v", err)
	}
	assertRangeEncrypted("manual base", prepared.Files().Base)
	if err := prepared.Close(); err != nil {
		t.Fatalf("prepared.Close: %v", err)
	}

	// Auto base installation.
	autoBaseFiles, _, _, rel1, err := col.ensurePinnedQueryReadyFiles(context.Background(), QueryReadyColumnPreparationOptions{}, false)
	if err != nil {
		t.Fatalf("ensurePinnedQueryReadyFiles(base): %v", err)
	}
	assertRangeEncrypted("auto base", autoBaseFiles.Base)
	if rel1 != nil {
		if err := rel1(); err != nil {
			t.Fatalf("release auto base: %v", err)
		}
	}

	// Batch 2 + auto base+delta installation.
	if _, err := col.InsertBatch(
		[][]byte{[]byte("k3"), []byte("k4")},
		[][]byte{[]byte(`{"ts":30}`), []byte(`{"ts":40}`)},
	); err != nil {
		t.Fatalf("InsertBatch(2): %v", err)
	}
	autoDeltaFiles, _, _, rel2, err := col.ensurePinnedQueryReadyFiles(context.Background(), QueryReadyColumnPreparationOptions{}, false)
	if err != nil {
		t.Fatalf("ensurePinnedQueryReadyFiles(base+delta): %v", err)
	}
	if len(autoDeltaFiles.Deltas) == 0 {
		t.Fatal("expected auto installation to append at least one delta generation")
	}
	assertRangeEncrypted("auto base (with delta)", autoDeltaFiles.Base)
	assertRangeEncrypted("auto delta", autoDeltaFiles.Deltas[0])
	if rel2 != nil {
		if err := rel2(); err != nil {
			t.Fatalf("release auto delta: %v", err)
		}
	}
}

func TestQueryReadyBoundNilDoesNotInheritSiblingDirCipher(t *testing.T) {
	rootDir := t.TempDir()
	siblingFC, err := crypto.NewFrameCipher(testTCAKeyRing(t, 132, 0x42))
	if err != nil {
		t.Fatal(err)
	}
	unreg := crypto.RegisterDirCipherHandle(rootDir, siblingFC)
	defer unreg()

	cfg := *testTypedStorageCompatibilityConfig(ColumnRetainedPayloadNone)
	cfg.AssetManager = testTCAAssetManagerConfig("qr_bound_nil_ns")
	plain := []byte("plaintext-must-not-be-sealed-by-sibling-dir-cipher")
	ref, releasePin, err := writeColumnAssetStreamToFreshSegmentWithCipherBound(
		rootDir, cfg, nil, ColumnAssetKindQueryReadyBase, 1, queryReadyBaseAssetPartID,
		nil, true,
		func(rw ColumnAssetStreamReadWriter) (int64, error) {
			n, werr := rw.WriteAt(plain, 0)
			return int64(n), werr
		},
	)
	if releasePin != nil {
		defer releasePin()
	}
	if err != nil {
		t.Fatalf("writeColumnAssetStreamToFreshSegmentWithCipherBound: %v", err)
	}
	if ref.Length != int64(len(plain)) {
		t.Fatalf("expected plaintext stored length %d, got %d", len(plain), ref.Length)
	}
	segPath, err := columnAssetSegmentPath(rootDir, ref)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, ref.Length)
	f, err := os.Open(segPath)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.ReadAt(got, ref.Offset); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, plain) || hasColumnAssetEncryptedMagic(got) {
		t.Fatalf("expected bound-nil write to store plaintext without sibling encryption")
	}
}

func TestQueryReadyStreamingEncryptionAdmissionBudget(t *testing.T) {
	const plainOut = int64(4096)
	overhead, err := estimateQueryReadyStreamingEncryptionOverheadBytes(plainOut)
	if err != nil {
		t.Fatalf("estimateQueryReadyStreamingEncryptionOverheadBytes: %v", err)
	}
	want := plainOut*3 + columnAssetEncryptedOverhead
	if overhead != want {
		t.Fatalf("overhead=%d, want %d", overhead, want)
	}
	// Overflow check.
	if _, err := estimateQueryReadyStreamingEncryptionOverheadBytes((1 << 62)); err == nil {
		t.Fatal("expected overflow error for huge plainOutputBytes")
	}
}

func openEncryptedColumnGraphCollectionForTOCTOUTest(t *testing.T, keyID uint32, keyByte byte) (*backenddb.DB, *Collection, VectorIndexDefinition, *crypto.FrameCipher) {
	t.Helper()
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d := openCollectionCommandWALDB(t, dir)
	fc, err := crypto.NewFrameCipher(testTCAKeyRing(t, keyID, keyByte))
	if err != nil {
		_ = d.Close()
		t.Fatal(err)
	}
	RegisterColumnAssetCipher(d.ColumnAssetRootDir(), fc)
	dims, m := 8, 16
	def := columnGraphRebuildVectorIndexDefinitionV2A(dims, m)
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "docs",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore:    columnGraphTypedColumnVectorStoreConfig1782(dims),
		},
		VectorIndexes: []VectorIndexDefinition{def},
	}); err != nil {
		UnregisterColumnAssetCipher(d.ColumnAssetRootDir())
		_ = d.Close()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		UnregisterColumnAssetCipher(d.ColumnAssetRootDir())
		_ = d.Close()
		t.Fatalf("OpenCollection: %v", err)
	}
	rows := columnGraphRebuildSyntheticRowsV2A(32, dims)
	insertColumnGraphRebuildRowsV2A(t, col, rows)
	if _, err := col.RebuildVectorIndex(def.Name); err != nil {
		UnregisterColumnAssetCipher(d.ColumnAssetRootDir())
		_ = d.Close()
		t.Fatalf("RebuildVectorIndex: %v", err)
	}
	return d, col, def, fc
}

func TestSharedGraphHolderCipherPolicyNoTOCTOU(t *testing.T) {
	requireTypedGraphPreparedHolderTest(t)
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()
	fc, err := crypto.NewFrameCipher(testTCAKeyRing(t, 151, 0x61))
	if err != nil {
		t.Fatal(err)
	}
	RegisterColumnAssetCipher(d.ColumnAssetRootDir(), fc)
	registered := true
	defer func() {
		if registered {
			UnregisterColumnAssetCipher(d.ColumnAssetRootDir())
		}
	}()

	meta := typedMinimaCollectionMeta()
	meta.VectorIndexes[0].M = 16
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	const n = 32
	ids, retained := make([][]byte, n), make([][]byte, n)
	columns := []TypedColumnBatch{{Name: "embedding"}, {Name: "content"}, {Name: "user"}, {Name: "path"}}
	for i := range n {
		ids[i] = []byte(fmt.Sprintf("row-%05d", i))
		retained[i] = []byte(fmt.Sprintf(`{"id":%q}`, ids[i]))
		columns[0].Float32Vectors = append(columns[0].Float32Vectors, vectorBenchmarkEmbedding(i, 8))
		columns[1].Strings = append(columns[1].Strings, "content")
		columns[2].Strings = append(columns[2].Strings, fmt.Sprintf("%05d", i))
		columns[3].Strings = append(columns[3].Strings, "source")
	}
	if _, _, err := col.InsertTypedBatchWithStats(ids, retained, columns); err != nil {
		t.Fatalf("InsertTypedBatchWithStats: %v", err)
	}
	if _, err := col.RebuildVectorIndex("embedding_graph"); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}

	limits := typedGraphOverlapLimits()
	installTypedGraphServingStateForInternalTest(t, col, "embedding_graph", limits)
	state := col.collectionSchemaCoordinator().typedPublication.Load()
	if state == nil || state.servingBase == nil {
		t.Fatal("missing serving base")
	}

	// Remove the explicit cipher so the pre-build sample is bound-nil (zero stamp).
	UnregisterColumnAssetCipher(d.ColumnAssetRootDir())
	registered = false

	// Inject a temporary registration between stamp sampling and source opening.
	hookRan := false
	typedGraphServingBuildHookForTest.mu.Lock()
	typedGraphServingBuildHookForTest.beforeBuild = func() {
		hookRan = true
		RegisterColumnAssetCipher(d.ColumnAssetRootDir(), fc)
		registered = true
	}
	typedGraphServingBuildHookForTest.mu.Unlock()
	defer func() {
		typedGraphServingBuildHookForTest.mu.Lock()
		typedGraphServingBuildHookForTest.beforeBuild = nil
		typedGraphServingBuildHookForTest.mu.Unlock()
	}()

	cap, _, _, err := state.servingBase.acquireServingHolder(context.Background(), col, state.servingRefs, "toctou-serving-test", limits.Physical)
	if cap != nil {
		_ = cap.Close()
	}
	if !hookRan {
		t.Fatal("expected typedGraphServingBuildHookForTest.beforeBuild to run")
	}
	if err == nil {
		t.Fatal("expected serving holder build to fail under pre-registration bound-nil policy despite concurrent registration")
	}

	// Remove the temporary registration and verify no holder was poisoned under the zero stamp.
	if registered {
		UnregisterColumnAssetCipher(d.ColumnAssetRootDir())
		registered = false
	}
	if snap := col.columnVectorGraphSharedPreparedSearchCacheSnapshot(); snap.Entries != 0 || snap.Refs != 0 {
		t.Fatalf("expected empty serving holder cache after TOCTOU rejection, got %+v", snap)
	}
	typedGraphServingBuildHookForTest.mu.Lock()
	typedGraphServingBuildHookForTest.beforeBuild = nil
	typedGraphServingBuildHookForTest.mu.Unlock()
	if cap2, _, _, err2 := state.servingBase.acquireServingHolder(context.Background(), col, state.servingRefs, "toctou-serving-recheck", limits.Physical); err2 == nil {
		_ = cap2.Close()
		t.Fatal("expected serving holder lookup without cipher to fail")
	}

	// Positive control: registering the cipher BEFORE acquisition succeeds.
	RegisterColumnAssetCipher(d.ColumnAssetRootDir(), fc)
	registered = true
	cap3, _, _, err3 := state.servingBase.acquireServingHolder(context.Background(), col, state.servingRefs, "toctou-serving-positive", limits.Physical)
	if err3 != nil {
		t.Fatalf("expected serving holder lookup with cipher registered before sampling to succeed: %v", err3)
	}
	if err := cap3.Close(); err != nil {
		t.Fatalf("cap3.Close: %v", err)
	}
}

func TestPreparedSearchCacheCipherPolicyNoTOCTOU(t *testing.T) {
	d, col, def, fc := openEncryptedColumnGraphCollectionForTOCTOUTest(t, 152, 0x62)
	defer func() { _ = d.Close() }()
	registered := true
	defer func() {
		if registered {
			UnregisterColumnAssetCipher(d.ColumnAssetRootDir())
		}
	}()

	// Remove the explicit cipher so the pre-build sample is bound-nil (zero stamp).
	UnregisterColumnAssetCipher(d.ColumnAssetRootDir())
	registered = false

	// Inject a temporary registration between stamp sampling and pack opening.
	hookRan := false
	collectionVectorIndexPreparedSearchBuildHookForTest.mu.Lock()
	collectionVectorIndexPreparedSearchBuildHookForTest.fn = func(indexName string) {
		if indexName == def.Name {
			hookRan = true
			RegisterColumnAssetCipher(d.ColumnAssetRootDir(), fc)
			registered = true
		}
	}
	collectionVectorIndexPreparedSearchBuildHookForTest.mu.Unlock()
	defer func() {
		collectionVectorIndexPreparedSearchBuildHookForTest.mu.Lock()
		collectionVectorIndexPreparedSearchBuildHookForTest.fn = nil
		collectionVectorIndexPreparedSearchBuildHookForTest.mu.Unlock()
	}()

	opts := VectorIndexSearchOptions{IndexName: def.Name, TopK: 4, Query: make([]float32, def.Dimensions)}
	if _, _, _, err := col.acquireCollectionVectorIndexPreparedSearchWithPin(opts, false); err == nil {
		t.Fatal("expected prepared search build to fail under pre-registration bound-nil policy despite concurrent registration")
	}
	if !hookRan {
		t.Fatal("expected collectionVectorIndexPreparedSearchBuildHookForTest.fn to run")
	}

	// Remove the temporary registration and verify no entry was poisoned under the zero stamp.
	if registered {
		UnregisterColumnAssetCipher(d.ColumnAssetRootDir())
		registered = false
	}
	col.vectorBufferedSearchMu.RLock()
	entries := len(col.vectorBufferedSearch)
	col.vectorBufferedSearchMu.RUnlock()
	if entries != 0 {
		t.Fatalf("expected empty vectorBufferedSearch cache after TOCTOU rejection, got %d entries", entries)
	}
	collectionVectorIndexPreparedSearchBuildHookForTest.mu.Lock()
	collectionVectorIndexPreparedSearchBuildHookForTest.fn = nil
	collectionVectorIndexPreparedSearchBuildHookForTest.mu.Unlock()
	if _, _, _, err := col.acquireCollectionVectorIndexPreparedSearchWithPin(opts, false); err == nil {
		t.Fatal("expected prepared search lookup without cipher to fail")
	}

	// Positive control: registering the cipher BEFORE acquisition succeeds.
	RegisterColumnAssetCipher(d.ColumnAssetRootDir(), fc)
	registered = true
	if _, _, _, err := col.acquireCollectionVectorIndexPreparedSearchWithPin(opts, false); err != nil {
		t.Fatalf("expected prepared search lookup with cipher registered before sampling to succeed: %v", err)
	}
}

func TestQueryReadyAutoCacheInvalidatesOnCipherStampChange(t *testing.T) {
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()
	fc, err := crypto.NewFrameCipher(testTCAKeyRing(t, 153, 0x63))
	if err != nil {
		t.Fatal(err)
	}
	RegisterColumnAssetCipher(d.ColumnAssetRootDir(), fc)
	registered := true
	defer func() {
		if registered {
			UnregisterColumnAssetCipher(d.ColumnAssetRootDir())
		}
	}()

	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()
	cfg := &ColumnStoreConfig{
		Enabled:                 true,
		RetainedPayload:         ColumnRetainedPayloadFull,
		RetainedPayloadEncoding: ColumnRetainedPayloadEncodingJSON,
		Columns: []ColumnStoreColumn{
			{Name: "ts", Path: "ts", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		},
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "qr_cipher_stamp",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON, ColumnStore: cfg},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("qr_cipher_stamp")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatch(
		[][]byte{[]byte("a"), []byte("b")},
		[][]byte{[]byte(`{"ts":10}`), []byte(`{"ts":20}`)},
	); err != nil {
		t.Fatalf("InsertBatch(1): %v", err)
	}

	// Warm the auto cache under stamp1.
	_, _, _, rel1, err := col.ensurePinnedQueryReadyFiles(context.Background(), QueryReadyColumnPreparationOptions{}, false)
	if err != nil {
		t.Fatalf("warm ensurePinnedQueryReadyFiles: %v", err)
	}
	if rel1 != nil {
		_ = rel1()
	}
	state := queryReadyAutoStateFor(col)
	state.mu.Lock()
	base1 := state.baseAsset
	stamp1 := state.cipherStamp
	state.mu.Unlock()
	if base1 == nil || stamp1 == (columnAssetCipherStamp{}) {
		t.Fatalf("expected non-nil baseAsset and non-zero stamp1, got base=%p stamp=%+v", base1, stamp1)
	}

	// Unrelated registration MUST preserve cache reuse (same baseAsset).
	unrelatedDir := t.TempDir()
	RegisterColumnAssetCipher(unrelatedDir, fc)
	_, _, _, rel2, err := col.ensurePinnedQueryReadyFiles(context.Background(), QueryReadyColumnPreparationOptions{}, false)
	if err != nil {
		UnregisterColumnAssetCipher(unrelatedDir)
		t.Fatalf("unrelated ensurePinnedQueryReadyFiles: %v", err)
	}
	if rel2 != nil {
		_ = rel2()
	}
	UnregisterColumnAssetCipher(unrelatedDir)
	state.mu.Lock()
	baseAfterUnrelated := state.baseAsset
	state.mu.Unlock()
	if baseAfterUnrelated != base1 {
		t.Fatalf("expected unrelated registration to reuse baseAsset %p, got %p", base1, baseAfterUnrelated)
	}

	// Unregistering the explicit cipher on an unchanged snapshot MUST miss cache and fail closed.
	UnregisterColumnAssetCipher(d.ColumnAssetRootDir())
	registered = false
	if _, _, _, rel3, err := col.ensurePinnedQueryReadyFiles(context.Background(), QueryReadyColumnPreparationOptions{}, false); err == nil {
		if rel3 != nil {
			_ = rel3()
		}
		t.Fatal("expected ensurePinnedQueryReadyFiles to fail after unregistering explicit cipher")
	}

	// Re-registering gets a new monotonic regID/stamp, so even the same key MUST rebuild instead of reusing base1.
	RegisterColumnAssetCipher(d.ColumnAssetRootDir(), fc)
	registered = true
	_, _, _, rel4, err := col.ensurePinnedQueryReadyFiles(context.Background(), QueryReadyColumnPreparationOptions{}, false)
	if err != nil {
		t.Fatalf("re-registered ensurePinnedQueryReadyFiles: %v", err)
	}
	if rel4 != nil {
		_ = rel4()
	}
	state.mu.Lock()
	baseAfterRereg := state.baseAsset
	stampAfterRereg := state.cipherStamp
	state.mu.Unlock()
	if baseAfterRereg == base1 || stampAfterRereg == stamp1 {
		t.Fatalf("expected re-registered cipher to rebuild base under new stamp: base1=%p base2=%p stamp1=%+v stamp2=%+v", base1, baseAfterRereg, stamp1, stampAfterRereg)
	}
}

func TestRegisterColumnAssetCipherUnregisterClearsBackingArray(t *testing.T) {
	dir := t.TempDir()
	fc1, err := crypto.NewFrameCipher(testTCAKeyRing(t, 161, 0x71))
	if err != nil {
		t.Fatal(err)
	}
	fc2, err := crypto.NewFrameCipher(testTCAKeyRing(t, 162, 0x72))
	if err != nil {
		t.Fatal(err)
	}
	RegisterColumnAssetCipher(dir, fc1)
	RegisterColumnAssetCipher(dir, fc2)
	UnregisterColumnAssetCipher(dir)
	clean := filepath.Clean(dir)
	explicitColumnAssetCiphersMu.RLock()
	stack := explicitColumnAssetCiphers[clean]
	if len(stack) != 1 || cap(stack) < 2 {
		explicitColumnAssetCiphersMu.RUnlock()
		t.Fatalf("unexpected stack len=%d cap=%d", len(stack), cap(stack))
	}
	tail := stack[:cap(stack)][1]
	explicitColumnAssetCiphersMu.RUnlock()
	if tail != (explicitColumnAssetCipherEntry{}) {
		t.Fatalf("expected cleared tail slot after UnregisterColumnAssetCipher, got %+v", tail)
	}
	UnregisterColumnAssetCipher(dir)
}

func TestQueryReadyDecryptFileRangeBoundsAndMissingCipher(t *testing.T) {
	dir := t.TempDir()
	segPath := filepath.Join(dir, fmt.Sprintf("%s%06d%s", columnAssetSegmentFilePrefix, 1, columnAssetSegmentFileSuffix))
	fc, err := crypto.NewFrameCipher(testTCAKeyRing(t, 163, 0x73))
	if err != nil {
		t.Fatal(err)
	}
	plain := bytes.Repeat([]byte("query-ready-payload-"), 16)
	sealed, err := SealColumnAssetBlock(fc, 1, 0, plain)
	if err != nil {
		t.Fatalf("SealColumnAssetBlock: %v", err)
	}
	if err := os.WriteFile(segPath, sealed, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	// Plaintext range returns (nil, false, nil).
	plainPath := filepath.Join(dir, fmt.Sprintf("%s%06d%s", columnAssetSegmentFilePrefix, 2, columnAssetSegmentFileSuffix))
	if err := os.WriteFile(plainPath, plain, 0o600); err != nil {
		t.Fatalf("WriteFile plain: %v", err)
	}
	if data, enc, err := queryReadyDecryptFileRangeFunc(nil, true)(plainPath, 0, int64(len(plain))); err != nil || enc || data != nil {
		t.Fatalf("plaintext range=(%v, %t, %v), want (nil, false, nil)", data, enc, err)
	}

	// Missing cipher rejects before checking size/allocating payload.
	oldRange, oldTotal := queryReadyMaxEncryptedOpenRangeBytes, queryReadyMaxEncryptedOpenTotalBytes
	queryReadyMaxEncryptedOpenRangeBytes = int64(len(sealed) - 1)
	queryReadyMaxEncryptedOpenTotalBytes = int64(len(sealed))
	defer func() {
		queryReadyMaxEncryptedOpenRangeBytes = oldRange
		queryReadyMaxEncryptedOpenTotalBytes = oldTotal
	}()
	if _, enc, err := queryReadyDecryptFileRangeFunc(nil, true)(segPath, 0, int64(len(sealed))); !enc || !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("missing cipher=(enc=%t, err=%v), want enc=true ErrMissingKeyRing", enc, err)
	}

	// Per-range limit rejects before allocating payload.
	if _, enc, err := queryReadyDecryptFileRangeFunc(fc, true)(segPath, 0, int64(len(sealed))); !enc || err == nil || !strings.Contains(err.Error(), "per-range limit") {
		t.Fatalf("per-range cap=(enc=%t, err=%v), want per-range limit error", enc, err)
	}

	// Cumulative limit allows the first read and rejects the second before allocating.
	queryReadyMaxEncryptedOpenRangeBytes = int64(len(sealed))
	queryReadyMaxEncryptedOpenTotalBytes = int64(len(sealed))
	decFn := queryReadyDecryptFileRangeFunc(fc, true)
	got, enc, err := decFn(segPath, 0, int64(len(sealed)))
	if err != nil || !enc || !bytes.Equal(got, plain) {
		t.Fatalf("first encrypted read=(enc=%t, len=%d, err=%v), want plain", enc, len(got), err)
	}
	if _, enc2, err2 := decFn(segPath, 0, int64(len(sealed))); !enc2 || err2 == nil || !strings.Contains(err2.Error(), "cumulative bytes") {
		t.Fatalf("second encrypted read=(enc=%t, err=%v), want cumulative bytes error", enc2, err2)
	}
}

func TestQueryReadyEncryptedBuildRejectsOversizedRange(t *testing.T) {
	d, col, identity, parts := queryReadyBuildFixture(t, 12)
	defer func() { _ = d.Close() }()
	fc, err := crypto.NewFrameCipher(testTCAKeyRing(t, 164, 0x74))
	if err != nil {
		t.Fatal(err)
	}
	planner, err := typedcolumn.NewQueryReadyBaseStreamingPlanner(identity, len(parts))
	if err != nil {
		t.Fatalf("NewQueryReadyBaseStreamingPlanner: %v", err)
	}
	for _, part := range parts {
		if err := planner.Add(part); err != nil {
			t.Fatalf("planner.Add: %v", err)
		}
	}
	plan, err := planner.Finish()
	if err != nil {
		t.Fatalf("planner.Finish: %v", err)
	}
	coordinator, err := newQueryReadyBuildCoordinator(col, queryReadyBuildLimits{MaxWorkers: 1, MaxInFlightBytes: 64 << 20})
	if err != nil {
		t.Fatalf("newQueryReadyBuildCoordinator: %v", err)
	}

	oldRange := queryReadyMaxEncryptedOpenRangeBytes
	defer func() { queryReadyMaxEncryptedOpenRangeBytes = oldRange }()
	queryReadyMaxEncryptedOpenRangeBytes = plan.OutputBytes() + columnAssetEncryptedOverhead - 1

	// Streaming base build MUST reject before invoking StreamingBaseLoad.
	loadCalled := false
	if _, err := coordinator.prepare(context.Background(), queryReadyBuildRequest{
		Kind:              queryReadyBuildBase,
		Identity:          identity,
		WriteCipher:       fc,
		WriteCipherBound:  true,
		StreamingBasePlan: plan,
		StreamingBaseLoad: func(index int) (typedcolumn.QueryReadyBasePartInput, error) {
			loadCalled = true
			return parts[index], nil
		},
	}); err == nil || !strings.Contains(err.Error(), "per-range limit") {
		t.Fatalf("streaming oversized encrypted build err=%v, want per-range limit error", err)
	}
	if loadCalled {
		t.Fatal("expected StreamingBaseLoad not to be called when sealed output exceeds per-range limit")
	}

	// Non-streaming delta build MUST reject before writing any segment file.
	ns, err := columnAssetManagerNamespaceForRoot(d.ColumnAssetRootDir(), col.Meta().Options.ColumnStore.AssetManager.Namespace)
	if err != nil {
		t.Fatalf("columnAssetManagerNamespaceForRoot: %v", err)
	}
	beforeEntries, _ := os.ReadDir(ns.SegmentDir)
	queryReadyMaxEncryptedOpenRangeBytes = 16
	if _, err := coordinator.prepare(context.Background(), queryReadyBuildRequest{
		Kind:             queryReadyBuildDelta,
		Identity:         identity,
		Parts:            parts,
		WriteCipher:      fc,
		WriteCipherBound: true,
	}); err == nil || !strings.Contains(err.Error(), "per-range limit") {
		t.Fatalf("non-streaming oversized encrypted build err=%v, want per-range limit error", err)
	}
	afterEntries, _ := os.ReadDir(ns.SegmentDir)
	if len(afterEntries) != len(beforeEntries) {
		t.Fatalf("expected no segment written for oversized encrypted delta build: before=%d after=%d", len(beforeEntries), len(afterEntries))
	}
}

func TestQueryReadyNonStreamingEncryptedAdmissionIncludesCipherBuffer(t *testing.T) {
	d, col, identity, parts := queryReadyBuildFixture(t, 12)
	defer func() { _ = d.Close() }()
	fc, err := crypto.NewFrameCipher(testTCAKeyRing(t, 165, 0x75))
	if err != nil {
		t.Fatal(err)
	}
	req := queryReadyBuildRequest{
		Kind:             queryReadyBuildDelta,
		Identity:         identity,
		Parts:            parts,
		WriteCipher:      fc,
		WriteCipherBound: true,
	}
	plainEst, err := estimateQueryReadyBuildWorkingBytesWithCipher(req, nil)
	if err != nil {
		t.Fatalf("plain estimate: %v", err)
	}
	encEst, err := estimateQueryReadyBuildWorkingBytesWithCipher(req, fc)
	if err != nil {
		t.Fatalf("encrypted estimate: %v", err)
	}
	if encEst < plainEst*2+columnAssetEncryptedOverhead {
		t.Fatalf("expected encrypted estimate >= %d (2*plain+overhead), got %d", plainEst*2+columnAssetEncryptedOverhead, encEst)
	}
	// Budget fits plaintext estimate but NOT encrypted estimate.
	coordinator, err := newQueryReadyBuildCoordinator(col, queryReadyBuildLimits{MaxWorkers: 1, MaxInFlightBytes: plainEst})
	if err != nil {
		t.Fatalf("newQueryReadyBuildCoordinator: %v", err)
	}
	var boundErr *QueryReadyBuildBoundError
	if _, err := coordinator.prepare(context.Background(), req); !errors.As(err, &boundErr) || boundErr.RequiredBytes != encEst {
		t.Fatalf("expected QueryReadyBuildBoundError with RequiredBytes=%d, got %v", encEst, err)
	}
}

func TestQueryReadyBuildChargesRetainedInputBytesWithWorkspace(t *testing.T) {
	d, col, identity, parts := queryReadyBuildFixture(t, 12)
	defer func() { _ = d.Close() }()
	req := queryReadyBuildRequest{
		Kind:             queryReadyBuildDelta,
		Identity:         identity,
		Parts:            parts,
		WriteCipherBound: true,
	}
	workspace, err := estimateQueryReadyBuildWorkingBytesWithCipher(req, nil)
	if err != nil {
		t.Fatalf("workspace estimate: %v", err)
	}
	// Each fits individually inside budget=workspace, but combined exceeds budget.
	retained := int64(1024)
	if retained > workspace {
		retained = workspace
	}
	req.RetainedInputBytes = retained
	coordinator, err := newQueryReadyBuildCoordinator(col, queryReadyBuildLimits{MaxWorkers: 1, MaxInFlightBytes: workspace})
	if err != nil {
		t.Fatalf("newQueryReadyBuildCoordinator: %v", err)
	}
	var boundErr *QueryReadyBuildBoundError
	if _, err := coordinator.prepare(context.Background(), req); !errors.As(err, &boundErr) || boundErr.RequiredBytes != workspace+retained {
		t.Fatalf("expected QueryReadyBuildBoundError with RequiredBytes=%d, got %v", workspace+retained, err)
	}
}

func TestTypedGraphServingRetiresStaleCipherKeeperUnderOnePoolBudget(t *testing.T) {
	requireTypedGraphPreparedHolderTest(t)
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()
	fc, err := crypto.NewFrameCipher(testTCAKeyRing(t, 166, 0x76))
	if err != nil {
		t.Fatal(err)
	}
	RegisterColumnAssetCipher(d.ColumnAssetRootDir(), fc)
	registered := true
	defer func() {
		if registered {
			UnregisterColumnAssetCipher(d.ColumnAssetRootDir())
		}
	}()

	meta := typedMinimaCollectionMeta()
	meta.VectorIndexes[0].M = 16
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	const n = 32
	ids, retained := make([][]byte, n), make([][]byte, n)
	columns := []TypedColumnBatch{{Name: "embedding"}, {Name: "content"}, {Name: "user"}, {Name: "path"}}
	for i := range n {
		ids[i] = []byte(fmt.Sprintf("row-%05d", i))
		retained[i] = []byte(fmt.Sprintf(`{"id":%q}`, ids[i]))
		columns[0].Float32Vectors = append(columns[0].Float32Vectors, vectorBenchmarkEmbedding(i, 8))
		columns[1].Strings = append(columns[1].Strings, "content")
		columns[2].Strings = append(columns[2].Strings, fmt.Sprintf("%05d", i))
		columns[3].Strings = append(columns[3].Strings, "source")
	}
	if _, _, err := col.InsertTypedBatchWithStats(ids, retained, columns); err != nil {
		t.Fatalf("InsertTypedBatchWithStats: %v", err)
	}
	if _, err := col.RebuildVectorIndex("embedding_graph"); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}

	probeLimits := typedGraphOverlapLimits()
	installTypedGraphServingStateForInternalTest(t, col, "embedding_graph", probeLimits)
	coord := col.collectionSchemaCoordinator()
	state := coord.typedPublication.Load()
	if state == nil || state.servingBase == nil {
		t.Fatal("missing serving base")
	}

	// Probe exact single-pool physical usage, then release cleanly.
	warmed, err := col.acquireTypedGraphCapturedBaseCacheWithContext(context.Background(), "embedding_graph", probeLimits)
	if err != nil {
		t.Fatalf("probe warm keeper: %v", err)
	}
	coord.typedGraphPhysical.Lock()
	onePool := coord.typedGraphPhysical.stats
	coord.typedGraphPhysical.Unlock()
	if onePool.potentialSegments <= 0 || onePool.inventoryBytes <= 0 {
		t.Fatalf("unexpected empty probe pool stats: %+v", onePool)
	}
	if err := col.CloseVectorIndexPreparedSearchCache(); err != nil {
		t.Fatalf("CloseVectorIndexPreparedSearchCache: %v", err)
	}
	requireColumnServingLedgerEmpty(t, &coord.typedGraphPhysical)
	_ = warmed

	// Exact 1-pool budget fits either pool, NOT both.
	onePoolLimits := probeLimits
	onePoolLimits.Physical.Segments = onePool.potentialSegments
	onePoolLimits.Physical.InventoryBytes = onePool.inventoryBytes
	onePoolLimits.Physical.Descriptors = onePool.potentialDescriptors

	setServingLimits := func(l typedGraphReadOwnerLimits) {
		if p := coord.typedGraphServing.Load(); p != nil {
			np := *p
			np.options.Owners = l
			coord.typedGraphServing.Store(&np)
		}
	}

	// Subcase A: direct read path (no Ensure) retires idle stale-stamp keeper before reserving replacement.
	setServingLimits(onePoolLimits)
	_, err = col.acquireTypedGraphCapturedBaseCacheWithContext(context.Background(), "embedding_graph", onePoolLimits)
	if err != nil {
		t.Fatalf("warm keeper under 1-pool budget: %v", err)
	}
	_, _, s1 := resolveHandleColumnAssetCipherWithStamp(d)

	// Change cipher stamp (re-register gets a strictly new monotonic regID).
	UnregisterColumnAssetCipher(d.ColumnAssetRootDir())
	RegisterColumnAssetCipher(d.ColumnAssetRootDir(), fc)
	_, _, s2 := resolveHandleColumnAssetCipherWithStamp(d)
	if s2 == s1 {
		t.Fatalf("expected new cipher stamp after re-registration, got identical %+v", s2)
	}

	cap2, _, _, err := state.servingBase.acquireServingHolder(context.Background(), col, state.servingRefs, "stale-keeper-direct-read", onePoolLimits.Physical)
	if err != nil {
		t.Fatalf("expected direct read under 1-pool budget to retire stale keeper and succeed, got %v", err)
	}
	if cap2.ref.holder.key.cipherStamp != s2 {
		_ = cap2.Close()
		t.Fatalf("expected new holder stamp %+v, got %+v", s2, cap2.ref.holder.key.cipherStamp)
	}
	if err := cap2.Close(); err != nil {
		t.Fatalf("cap2.Close: %v", err)
	}
	if col.hasCollectionVectorIndexPreparedSearchCacheEntries() {
		t.Fatal("expected stale s1 keeper to be retired from vectorBufferedSearch")
	}

	// Subcase B: Ensure-style replacement closes stale-stamp keeper before building,
	// while keeping an independently held reader alive.
	twoPoolLimits := probeLimits
	setServingLimits(twoPoolLimits)
	if _, err := col.acquireTypedGraphCapturedBaseCacheWithContext(context.Background(), "embedding_graph", twoPoolLimits); err != nil {
		t.Fatalf("warm s2 keeper: %v", err)
	}
	indepCap, _, _, err := state.servingBase.acquireServingHolder(context.Background(), col, state.servingRefs, "indep-reader-s2", twoPoolLimits.Physical)
	if err != nil {
		t.Fatalf("acquire independent s2 reader: %v", err)
	}
	defer func() { _ = indepCap.Close() }()

	// Change stamp to s3 and trigger Ensure/cache replacement.
	UnregisterColumnAssetCipher(d.ColumnAssetRootDir())
	RegisterColumnAssetCipher(d.ColumnAssetRootDir(), fc)
	_, _, s3 := resolveHandleColumnAssetCipherWithStamp(d)
	if _, err := col.acquireTypedGraphCapturedBaseCacheWithContext(context.Background(), "embedding_graph", twoPoolLimits); err != nil {
		t.Fatalf("Ensure-path replacement under s3: %v", err)
	}
	if !indepCap.ref.holder.ready() {
		t.Fatal("expected independently held s2 reader to remain ready after stale keeper retirement")
	}
	if indepCap.ref.holder.key.cipherStamp != s2 || s3 == s2 {
		t.Fatalf("unexpected stamps: indep=%+v s2=%+v s3=%+v", indepCap.ref.holder.key.cipherStamp, s2, s3)
	}
	// Verify Ensure-path replacement also succeeds under exact 1-pool budget with no active reader.
	if err := indepCap.Close(); err != nil {
		t.Fatalf("indepCap.Close: %v", err)
	}
	if err := col.CloseVectorIndexPreparedSearchCache(); err != nil {
		t.Fatalf("CloseVectorIndexPreparedSearchCache: %v", err)
	}
	setServingLimits(onePoolLimits)
	if _, err := col.acquireTypedGraphCapturedBaseCacheWithContext(context.Background(), "embedding_graph", onePoolLimits); err != nil {
		t.Fatalf("warm s3 keeper under 1-pool budget: %v", err)
	}
	UnregisterColumnAssetCipher(d.ColumnAssetRootDir())
	RegisterColumnAssetCipher(d.ColumnAssetRootDir(), fc)
	if _, err := col.acquireTypedGraphCapturedBaseCacheWithContext(context.Background(), "embedding_graph", onePoolLimits); err != nil {
		t.Fatalf("expected Ensure-path replacement under 1-pool budget to close stale keeper before build, got %v", err)
	}
}

func TestCapturedBaseClosingConcurrentWaitAndCancel(t *testing.T) {
	col := &Collection{}
	// Stress concurrent register/wait/finish under -race (no WaitGroup reuse panic).
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(2)
		done := col.registerCapturedBaseClosing(nil)
		go func() {
			defer wg.Done()
			if err := col.waitCapturedBaseClosingContext(context.Background(), columnVectorGraphSharedPreparedSearchKey{}); err != nil {
				t.Errorf("waitCapturedBaseClosingContext: %v", err)
			}
		}()
		go func(h *capturedBaseClosingHandle) {
			defer wg.Done()
			col.finishCapturedBaseClosing(h, nil)
		}(done)
	}
	wg.Wait()

	// Waiting with a target base ignores unrelated bases and honors ctx cancellation.
	targetBase := columnVectorGraphSharedPreparedSearchKey{family: columnVectorGraphSharedPreparedSearchKeyServing, logical: "target"}
	otherBase := columnVectorGraphSharedPreparedSearchKey{family: columnVectorGraphSharedPreparedSearchKeyServing, logical: "other"}
	otherDone := &capturedBaseClosingHandle{done: make(chan struct{})}
	col.vectorBufferedCapturedBaseClosingMu.Lock()
	col.vectorBufferedCapturedBaseClosing = append(col.vectorBufferedCapturedBaseClosing, capturedBaseClosingEntry{base: otherBase, handle: otherDone})
	col.vectorBufferedCapturedBaseClosingMu.Unlock()
	if err := col.waitCapturedBaseClosingContext(context.Background(), targetBase); err != nil {
		t.Fatalf("expected wait for targetBase to ignore unrelated otherBase, got %v", err)
	}
	col.finishCapturedBaseClosing(otherDone, nil)

	targetDone := &capturedBaseClosingHandle{done: make(chan struct{})}
	col.vectorBufferedCapturedBaseClosingMu.Lock()
	col.vectorBufferedCapturedBaseClosing = append(col.vectorBufferedCapturedBaseClosing, capturedBaseClosingEntry{base: targetBase, handle: targetDone})
	col.vectorBufferedCapturedBaseClosingMu.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := col.waitCapturedBaseClosingContext(ctx, targetBase); !errors.Is(err, context.Canceled) {
		col.finishCapturedBaseClosing(targetDone, nil)
		t.Fatalf("expected context.Canceled waiting for targetBase, got %v", err)
	}
	col.finishCapturedBaseClosing(targetDone, nil)
}

func TestRetireTypedGraphStaleCipherKeepersIgnoresDelayedStamp(t *testing.T) {
	requireTypedGraphPreparedHolderTest(t)
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()
	fc, err := crypto.NewFrameCipher(testTCAKeyRing(t, 167, 0x77))
	if err != nil {
		t.Fatal(err)
	}
	RegisterColumnAssetCipher(d.ColumnAssetRootDir(), fc)
	registered := true
	defer func() {
		if registered {
			UnregisterColumnAssetCipher(d.ColumnAssetRootDir())
		}
	}()
	meta := typedMinimaCollectionMeta()
	meta.VectorIndexes[0].M = 16
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	const n = 32
	ids, retained := make([][]byte, n), make([][]byte, n)
	columns := []TypedColumnBatch{{Name: "embedding"}, {Name: "content"}, {Name: "user"}, {Name: "path"}}
	for i := range n {
		ids[i] = []byte(fmt.Sprintf("row-%05d", i))
		retained[i] = []byte(fmt.Sprintf(`{"id":%q}`, ids[i]))
		columns[0].Float32Vectors = append(columns[0].Float32Vectors, vectorBenchmarkEmbedding(i, 8))
		columns[1].Strings = append(columns[1].Strings, "content")
		columns[2].Strings = append(columns[2].Strings, fmt.Sprintf("%05d", i))
		columns[3].Strings = append(columns[3].Strings, "source")
	}
	if _, _, err := col.InsertTypedBatchWithStats(ids, retained, columns); err != nil {
		t.Fatalf("InsertTypedBatchWithStats: %v", err)
	}
	if _, err := col.RebuildVectorIndex("embedding_graph"); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}
	limits := typedGraphOverlapLimits()
	installTypedGraphServingStateForInternalTest(t, col, "embedding_graph", limits)
	state := col.collectionSchemaCoordinator().typedPublication.Load()
	if state == nil || state.servingBase == nil {
		t.Fatal("missing serving base")
	}

	// Record an old stamp s1, then move to current stamp s2 and warm the keeper under s2.
	_, _, s1 := resolveHandleColumnAssetCipherWithStamp(d)
	UnregisterColumnAssetCipher(d.ColumnAssetRootDir())
	RegisterColumnAssetCipher(d.ColumnAssetRootDir(), fc)
	_, _, s2 := resolveHandleColumnAssetCipherWithStamp(d)
	if s1 == s2 {
		t.Fatalf("expected distinct stamps s1/s2, got %+v", s1)
	}
	if _, err := col.acquireTypedGraphCapturedBaseCacheWithContext(context.Background(), "embedding_graph", limits); err != nil {
		t.Fatalf("warm s2 keeper: %v", err)
	}
	staleKey, err := state.servingBase.servingPreparedSearchKey(col)
	if err != nil {
		t.Fatalf("servingPreparedSearchKey: %v", err)
	}
	staleKey.cipherStamp = s1
	if err := col.retireTypedGraphStaleCipherKeepers(context.Background(), staleKey); err != nil {
		t.Fatalf("retireTypedGraphStaleCipherKeepers(staleKey): %v", err)
	}
	if !col.hasCollectionVectorIndexPreparedSearchCacheEntries() {
		t.Fatal("delayed old-stamp request MUST NOT evict current s2 keeper")
	}
}

func TestTypedGraphSiblingKeeperRetiredUnderOneOwnerLogicalBudget(t *testing.T) {
	requireTypedGraphPreparedHolderTest(t)
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()
	fc, err := crypto.NewFrameCipher(testTCAKeyRing(t, 168, 0x78))
	if err != nil {
		t.Fatal(err)
	}
	RegisterColumnAssetCipher(d.ColumnAssetRootDir(), fc)
	registered := true
	defer func() {
		if registered {
			UnregisterColumnAssetCipher(d.ColumnAssetRootDir())
		}
	}()
	meta := typedMinimaCollectionMeta()
	meta.VectorIndexes[0].M = 16
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col1, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection(1): %v", err)
	}
	col2, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection(2): %v", err)
	}
	const n = 32
	ids, retained := make([][]byte, n), make([][]byte, n)
	columns := []TypedColumnBatch{{Name: "embedding"}, {Name: "content"}, {Name: "user"}, {Name: "path"}}
	for i := range n {
		ids[i] = []byte(fmt.Sprintf("row-%05d", i))
		retained[i] = []byte(fmt.Sprintf(`{"id":%q}`, ids[i]))
		columns[0].Float32Vectors = append(columns[0].Float32Vectors, vectorBenchmarkEmbedding(i, 8))
		columns[1].Strings = append(columns[1].Strings, "content")
		columns[2].Strings = append(columns[2].Strings, fmt.Sprintf("%05d", i))
		columns[3].Strings = append(columns[3].Strings, "source")
	}
	if _, _, err := col1.InsertTypedBatchWithStats(ids, retained, columns); err != nil {
		t.Fatalf("InsertTypedBatchWithStats: %v", err)
	}
	if _, err := col1.RebuildVectorIndex("embedding_graph"); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}
	limits := typedGraphOverlapLimits()
	limits.Owners = 1
	installTypedGraphServingStateForInternalTest(t, col1, "embedding_graph", limits)

	// Subcase A: sibling col1 holds an idle keeper under s1; Ensure/warm on col2 under s2 retires it before logical owner reserve.
	if _, err := col1.acquireTypedGraphCapturedBaseCacheWithContext(context.Background(), "embedding_graph", limits); err != nil {
		t.Fatalf("warm col1 keeper under s1: %v", err)
	}
	UnregisterColumnAssetCipher(d.ColumnAssetRootDir())
	RegisterColumnAssetCipher(d.ColumnAssetRootDir(), fc)
	if _, err := col2.acquireTypedGraphCapturedBaseCacheWithContext(context.Background(), "embedding_graph", limits); err != nil {
		t.Fatalf("expected col2 Ensure/warm under 1-owner budget to retire sibling stale keeper, got %v", err)
	}
	if col1.hasCollectionVectorIndexPreparedSearchCacheEntries() {
		t.Fatal("expected sibling col1 stale keeper to be retired")
	}

	// Subcase B: sibling col2 holds an idle keeper under s2; direct read on col1 under s3 retires it outside barrier before logical owner reserve.
	UnregisterColumnAssetCipher(d.ColumnAssetRootDir())
	RegisterColumnAssetCipher(d.ColumnAssetRootDir(), fc)
	owner, err := col1.openTypedGraphReadOwnerWithContext(context.Background(), limits)
	if err != nil {
		t.Fatalf("expected col1 direct read under 1-owner budget to retire sibling stale keeper, got %v", err)
	}
	_ = owner.Close()
	if col2.hasCollectionVectorIndexPreparedSearchCacheEntries() {
		t.Fatal("expected sibling col2 stale keeper to be retired by direct read")
	}
}

func TestRetireTypedGraphStaleCipherKeepersCancelableWhileLocked(t *testing.T) {
	requireTypedGraphPreparedHolderTest(t)
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()
	fc, err := crypto.NewFrameCipher(testTCAKeyRing(t, 169, 0x79))
	if err != nil {
		t.Fatal(err)
	}
	RegisterColumnAssetCipher(d.ColumnAssetRootDir(), fc)
	registered := true
	defer func() {
		if registered {
			UnregisterColumnAssetCipher(d.ColumnAssetRootDir())
		}
	}()
	meta := typedMinimaCollectionMeta()
	meta.VectorIndexes[0].M = 16
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	const n = 32
	ids, retained := make([][]byte, n), make([][]byte, n)
	columns := []TypedColumnBatch{{Name: "embedding"}, {Name: "content"}, {Name: "user"}, {Name: "path"}}
	for i := range n {
		ids[i] = []byte(fmt.Sprintf("row-%05d", i))
		retained[i] = []byte(fmt.Sprintf(`{"id":%q}`, ids[i]))
		columns[0].Float32Vectors = append(columns[0].Float32Vectors, vectorBenchmarkEmbedding(i, 8))
		columns[1].Strings = append(columns[1].Strings, "content")
		columns[2].Strings = append(columns[2].Strings, fmt.Sprintf("%05d", i))
		columns[3].Strings = append(columns[3].Strings, "source")
	}
	if _, _, err := col.InsertTypedBatchWithStats(ids, retained, columns); err != nil {
		t.Fatalf("InsertTypedBatchWithStats: %v", err)
	}
	if _, err := col.RebuildVectorIndex("embedding_graph"); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}
	limits := typedGraphOverlapLimits()
	installTypedGraphServingStateForInternalTest(t, col, "embedding_graph", limits)
	state := col.collectionSchemaCoordinator().typedPublication.Load()
	if state == nil || state.servingBase == nil {
		t.Fatal("missing serving base")
	}
	warmed, err := col.acquireTypedGraphCapturedBaseCacheWithContext(context.Background(), "embedding_graph", limits)
	if err != nil {
		t.Fatalf("warm s1 keeper: %v", err)
	}

	// Switch to s2 while holding warmed.mu.Lock() so synchronous close would block.
	UnregisterColumnAssetCipher(d.ColumnAssetRootDir())
	RegisterColumnAssetCipher(d.ColumnAssetRootDir(), fc)
	newKey, err := state.servingBase.servingPreparedSearchKey(col)
	if err != nil {
		t.Fatalf("servingPreparedSearchKey: %v", err)
	}
	_, _, newKey.cipherStamp = resolveHandleColumnAssetCipherWithStamp(d)

	warmed.mu.Lock()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	// Pre-canceled context returns promptly; next test uses live ctx canceled mid-wait.
	if err := col.retireTypedGraphStaleCipherKeepers(ctx, newKey); !errors.Is(err, context.Canceled) {
		warmed.mu.Unlock()
		t.Fatalf("expected context.Canceled for pre-canceled retire, got %v", err)
	}

	ctx2, cancel2 := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- col.retireTypedGraphStaleCipherKeepers(ctx2, newKey)
	}()
	// Wait until keeper has been detached from vectorBufferedSearch (confirming detach did not block on warmed.mu).
	// Note: hasCollectionVectorIndexPreparedSearchCacheEntries() intentionally stays true
	// while the detached keeper close is still in flight.
	for {
		col.vectorBufferedSearchMu.RLock()
		n := len(col.vectorBufferedSearch)
		col.vectorBufferedSearchMu.RUnlock()
		if n == 0 || ctx2.Err() != nil {
			break
		}
	}
	cancel2()
	if err := <-done; !errors.Is(err, context.Canceled) {
		warmed.mu.Unlock()
		t.Fatalf("expected context.Canceled while warmed.mu.Lock held, got %v", err)
	}
	warmed.mu.Unlock()

	// Cleanup goroutine finishes independently after warmed.mu is released.
	if err := col.waitCapturedBaseClosingContext(context.Background(), newKey.withoutCipherStamp()); err != nil {
		t.Fatalf("waitCapturedBaseClosingContext after unlock: %v", err)
	}
}

func TestRetireTypedGraphStaleCipherKeepersAtomicUnderUnregisterRace(t *testing.T) {
	requireTypedGraphPreparedHolderTest(t)
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()
	fc, err := crypto.NewFrameCipher(testTCAKeyRing(t, 170, 0x7a))
	if err != nil {
		t.Fatal(err)
	}
	RegisterColumnAssetCipher(d.ColumnAssetRootDir(), fc)
	registered := true
	defer func() {
		if registered {
			UnregisterColumnAssetCipher(d.ColumnAssetRootDir())
		}
	}()
	meta := typedMinimaCollectionMeta()
	meta.VectorIndexes[0].M = 16
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	const n = 32
	ids, retained := make([][]byte, n), make([][]byte, n)
	columns := []TypedColumnBatch{{Name: "embedding"}, {Name: "content"}, {Name: "user"}, {Name: "path"}}
	for i := range n {
		ids[i] = []byte(fmt.Sprintf("row-%05d", i))
		retained[i] = []byte(fmt.Sprintf(`{"id":%q}`, ids[i]))
		columns[0].Float32Vectors = append(columns[0].Float32Vectors, vectorBenchmarkEmbedding(i, 8))
		columns[1].Strings = append(columns[1].Strings, "content")
		columns[2].Strings = append(columns[2].Strings, fmt.Sprintf("%05d", i))
		columns[3].Strings = append(columns[3].Strings, "source")
	}
	if _, _, err := col.InsertTypedBatchWithStats(ids, retained, columns); err != nil {
		t.Fatalf("InsertTypedBatchWithStats: %v", err)
	}
	if _, err := col.RebuildVectorIndex("embedding_graph"); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}
	limits := typedGraphOverlapLimits()
	installTypedGraphServingStateForInternalTest(t, col, "embedding_graph", limits)
	state := col.collectionSchemaCoordinator().typedPublication.Load()
	if state == nil || state.servingBase == nil {
		t.Fatal("missing serving base")
	}

	// Capture stamp s1, then hold explicitColumnAssetCiphersMu while switching
	// from s1 -> s2 so retire with s1 cannot detach the s2 keeper atomically.
	_, _, s1 := resolveHandleColumnAssetCipherWithStamp(d)
	UnregisterColumnAssetCipher(d.ColumnAssetRootDir())
	RegisterColumnAssetCipher(d.ColumnAssetRootDir(), fc)
	_, _, s2 := resolveHandleColumnAssetCipherWithStamp(d)
	if s1 == s2 {
		t.Fatalf("expected distinct stamps s1/s2")
	}
	if _, err := col.acquireTypedGraphCapturedBaseCacheWithContext(context.Background(), "embedding_graph", limits); err != nil {
		t.Fatalf("warm s2 keeper: %v", err)
	}
	explicitColumnAssetCiphersMu.RLock()
	lockedStamp := resolveHandleColumnAssetCipherStampLocked(d)
	explicitColumnAssetCiphersMu.RUnlock()
	if lockedStamp != s2 {
		t.Fatalf("resolveHandleColumnAssetCipherStampLocked=%+v want %+v", lockedStamp, s2)
	}
	staleKey, err := state.servingBase.servingPreparedSearchKey(col)
	if err != nil {
		t.Fatalf("servingPreparedSearchKey: %v", err)
	}
	staleKey.cipherStamp = s1
	if err := col.retireTypedGraphStaleCipherKeepers(context.Background(), staleKey); err != nil {
		t.Fatalf("retireTypedGraphStaleCipherKeepers(s1): %v", err)
	}
	if !col.hasCollectionVectorIndexPreparedSearchCacheEntries() {
		t.Fatal("expected atomic stamp check to keep current s2 keeper intact")
	}
}

func TestManagerShutdownWaitsForDetachedKeeperAndKeepsHandleRegistered(t *testing.T) {
	requireTypedGraphPreparedHolderTest(t)
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()
	meta := typedMinimaCollectionMeta()
	meta.VectorIndexes[0].M = 16
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	const n = 16
	ids, retained := make([][]byte, n), make([][]byte, n)
	columns := []TypedColumnBatch{{Name: "embedding"}, {Name: "content"}, {Name: "user"}, {Name: "path"}}
	for i := range n {
		ids[i] = []byte(fmt.Sprintf("row-%05d", i))
		retained[i] = []byte(fmt.Sprintf(`{"id":%q}`, ids[i]))
		columns[0].Float32Vectors = append(columns[0].Float32Vectors, vectorBenchmarkEmbedding(i, 8))
		columns[1].Strings = append(columns[1].Strings, "content")
		columns[2].Strings = append(columns[2].Strings, fmt.Sprintf("%05d", i))
		columns[3].Strings = append(columns[3].Strings, "source")
	}
	if _, _, err := col.InsertTypedBatchWithStats(ids, retained, columns); err != nil {
		t.Fatalf("InsertTypedBatchWithStats: %v", err)
	}
	if _, err := col.RebuildVectorIndex("embedding_graph"); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}
	limits := typedGraphOverlapLimits()
	installTypedGraphServingStateForInternalTest(t, col, "embedding_graph", limits)
	warmed, err := col.acquireTypedGraphCapturedBaseCacheWithContext(context.Background(), "embedding_graph", limits)
	if err != nil {
		t.Fatalf("warm keeper: %v", err)
	}
	// Ensure col is registered and simulate a detached keeper whose Close() is blocked.
	if !mgr.registerCollectionHandleIfOpen(col) {
		t.Fatal("expected manager to register col")
	}
	closeDone := col.registerCapturedBaseClosing(warmed)
	// Remove cache slot entry so only the detached-closing record remains.
	col.vectorBufferedSearchMu.Lock()
	clear(col.vectorBufferedSearch)
	col.vectorBufferedSearchMu.Unlock()

	if !col.hasCollectionVectorIndexPreparedSearchCacheEntries() {
		col.finishCapturedBaseClosing(closeDone, nil)
		t.Fatal("expected hasCollectionVectorIndexPreparedSearchCacheEntries to report true while detached keeper is closing")
	}
	// Closing one-shot cache must NOT unregister col while detached keeper is closing.
	col.closeCollectionTypedColumnOneShotCache()
	mgr.collectionsMu.RLock()
	_, stillRegistered := mgr.collections[col]
	mgr.collectionsMu.RUnlock()
	if !stillRegistered {
		col.finishCapturedBaseClosing(closeDone, nil)
		t.Fatal("expected handle to remain registered while detached keeper close is active")
	}

	// Prepared cache shutdown must wait until detached close finishes.
	shutdownDone := make(chan error, 1)
	go func() {
		shutdownDone <- mgr.closeCollectionVectorIndexPreparedSearchCaches()
	}()
	select {
	case err := <-shutdownDone:
		col.finishCapturedBaseClosing(closeDone, nil)
		t.Fatalf("expected manager shutdown to wait for detached keeper close, returned early with %v", err)
	default:
	}
	_ = warmed.Close()
	col.finishCapturedBaseClosing(closeDone, nil)
	if err := <-shutdownDone; err != nil {
		t.Fatalf("closeCollectionVectorIndexPreparedSearchCaches: %v", err)
	}
}

func TestColumnAssetWriteCipherPrefersExplicitRegistrationOverDBKey(t *testing.T) {
	dir := t.TempDir()
	dbRing := testTCAKeyRing(t, 171, 0x11)
	explicitRing := testTCAKeyRing(t, 172, 0x22)
	siblingRing := testTCAKeyRing(t, 173, 0x33)

	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{
		Dir:               dir,
		EncryptionKeyRing: dbRing,
	})
	if err != nil {
		t.Fatalf("Open(keyed): %v", err)
	}
	defer func() { _ = d.Close() }()

	explicitFC, err := crypto.NewFrameCipher(explicitRing)
	if err != nil {
		t.Fatal(err)
	}
	siblingFC, err := crypto.NewFrameCipher(siblingRing)
	if err != nil {
		t.Fatal(err)
	}

	// Sibling key in DirCipher only must never be picked up by write or read resolver.
	unregSibling := crypto.RegisterDirCipherHandle(d.ColumnAssetRootDir(), siblingFC)
	defer unregSibling()

	writeFC, bound := resolveHandleColumnAssetWriteCipher(d)
	if !bound || writeFC == nil {
		t.Fatalf("expected bound non-nil writeFC, got bound=%t fc=%v", bound, writeFC)
	}
	sealedNoExplicit, err := SealColumnAssetBlock(writeFC, 1, 0, []byte("hello-db-key"))
	if err != nil {
		t.Fatalf("Seal(db key): %v", err)
	}
	if _, err := OpenColumnAssetBlock(d.FrameCipher(), 1, 0, sealedNoExplicit); err != nil {
		t.Fatalf("expected write without explicit registration to use DB key, got %v", err)
	}
	if _, err := OpenColumnAssetBlock(siblingFC, 1, 0, sealedNoExplicit); err == nil {
		t.Fatal("expected sibling key not to decrypt DB-key write")
	}

	// Register explicit key for asset root: write resolver MUST prefer explicit key over DB key.
	RegisterColumnAssetCipher(d.ColumnAssetRootDir(), explicitFC)
	defer UnregisterColumnAssetCipher(d.ColumnAssetRootDir())

	writeFC, bound = resolveHandleColumnAssetWriteCipher(d)
	if !bound || writeFC == nil {
		t.Fatalf("expected bound non-nil writeFC with explicit registration, got bound=%t fc=%v", bound, writeFC)
	}
	sealedExplicit, err := SealColumnAssetBlock(writeFC, 1, 0, []byte("hello-explicit-key"))
	if err != nil {
		t.Fatalf("Seal(explicit key): %v", err)
	}
	if _, err := OpenColumnAssetBlock(explicitFC, 1, 0, sealedExplicit); err != nil {
		t.Fatalf("expected explicit key to decrypt write when explicit registration is active, got %v", err)
	}
	if _, err := OpenColumnAssetBlock(d.FrameCipher(), 1, 0, sealedExplicit); err == nil {
		t.Fatal("expected DB key alone not to decrypt explicit-key write")
	}
	// Combined read resolver MUST decrypt both DB-written and explicit-written blocks.
	readFC, readBound := resolveHandleColumnAssetCipher(d)
	if !readBound || readFC == nil {
		t.Fatalf("expected bound non-nil readFC, got bound=%t fc=%v", readBound, readFC)
	}
	if got, err := OpenColumnAssetBlock(readFC, 1, 0, sealedNoExplicit); err != nil || string(got) != "hello-db-key" {
		t.Fatalf("readFC failed on DB-key block: got=%q err=%v", got, err)
	}
	if got, err := OpenColumnAssetBlock(readFC, 1, 0, sealedExplicit); err != nil || string(got) != "hello-explicit-key" {
		t.Fatalf("readFC failed on explicit-key block: got=%q err=%v", got, err)
	}
}

func TestLegacyGraphRebuildDoesNotInheritSiblingDirCipher(t *testing.T) {
	dir := t.TempDir()
	siblingFC, err := crypto.NewFrameCipher(testTCAKeyRing(t, 174, 0x44))
	if err != nil {
		t.Fatal(err)
	}
	unregSibling := crypto.RegisterDirCipherHandle(dir, siblingFC)
	defer unregSibling()

	cfg := *testTypedStorageCompatibilityConfig(ColumnRetainedPayloadNone)
	cfg.AssetManager = testTCAAssetManagerConfig("legacy_graph_no_sibling")
	// Construct a cipherOnly legacy accumulator with bound nil cipher (simulating
	// the legacy non-stable-authority path in prepareColumnVectorGraphRebuildManifestForPublicationTimedWithTypedSourceAndCipherBound).
	legacyAuthority := &columnVectorGraphStableResourceAccumulator{
		cipher:      nil,
		cipherBound: true,
		cipherOnly:  true,
	}
	appender, err := newColumnVectorGraphAssetAppender(dir, cfg, legacyAuthority)
	if err != nil {
		t.Fatalf("newColumnVectorGraphAssetAppender: %v", err)
	}
	plain := []byte("legacy-graph-rebuild-must-stay-plaintext")
	ref, err := appender.append(plain, 1, 1)
	if err != nil {
		_ = closeColumnVectorGraphAssetAppender(appender, legacyAuthority)
		t.Fatalf("appender.append: %v", err)
	}
	if err := closeColumnVectorGraphAssetAppender(appender, legacyAuthority); err != nil {
		t.Fatalf("closeColumnVectorGraphAssetAppender: %v", err)
	}
	if ref.Length != int64(len(plain)) {
		t.Fatalf("expected plaintext length %d without sibling encryption, got %d", len(plain), ref.Length)
	}
	if columnAssetIsEncryptedOnDisk(dir, ref) {
		t.Fatal("expected legacy graph rebuild appender with bound nil cipher not to inherit sibling DirCipher")
	}
}

func TestExistingOwnedAppenderPropagatesBoundCipher(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("existingOwnedAppender requires stable relative namespace support")
	}
	t.Run("explicit_cipher_over_sibling", func(t *testing.T) {
		root := t.TempDir()
		explicitFC := testTCAFrameCipher(t, 181, 0x15)
		siblingFC := testTCAFrameCipher(t, 182, 0x25)
		cfg := *testTypedStorageCompatibilityConfig(ColumnRetainedPayloadNone)
		cfg.AssetManager = testTCAAssetManagerConfig("existing_owned_explicit")
		registry := rootpublication.NewIdentityPinRegistry()

		s1 := newColumnPhysicalAssetAppendSessionWithStableResources(root, cfg, registry)
		s1.setCipherBound(explicitFC, true)
		a1, err := s1.freshAppender()
		if err != nil {
			t.Fatalf("freshAppender: %v", err)
		}
		ref1, err := a1.append([]byte("first-block"), 1, 1)
		if err != nil {
			_ = s1.abort()
			t.Fatalf("a1.append: %v", err)
		}
		_, resources, err := s1.closeWithStableResources()
		if err != nil {
			t.Fatalf("s1.closeWithStableResources: %v", err)
		}
		defer resources.Release()

		unregSibling := crypto.RegisterDirCipherHandle(root, siblingFC)
		defer unregSibling()

		marker := columnManifestSegmentOwnership{
			Ref:      ref1,
			Frontier: uint64(ref1.Offset + ref1.Length),
		}
		s2 := newColumnPhysicalAssetAppendSessionWithStableResources(root, cfg, registry)
		s2.setCipherBound(explicitFC, true)
		a2, err := s2.existingOwnedAppender(marker, resources)
		if err != nil {
			_ = s2.abort()
			t.Fatalf("existingOwnedAppender: %v", err)
		}
		ref2, err := a2.append([]byte("second-block-explicit"), 1, 2)
		if err != nil {
			_ = s2.abort()
			t.Fatalf("a2.append: %v", err)
		}
		if _, err := s2.close(); err != nil {
			t.Fatalf("s2.close: %v", err)
		}
		if !columnAssetIsEncryptedOnDisk(root, ref2) {
			t.Fatal("expected reused owned segment block to be encrypted")
		}
		got, err := readColumnPhysicalAssetFromManagerIntoWithIntegrityAndCipherBound(root, ref2, nil, ColumnAssetReadIntegrityVerify, explicitFC, true)
		if err != nil || string(got) != "second-block-explicit" {
			t.Fatalf("expected explicit cipher to decrypt reused block: got=%q err=%v", got, err)
		}
		if _, err := readColumnPhysicalAssetFromManagerIntoWithIntegrityAndCipherBound(root, ref2, nil, ColumnAssetReadIntegrityVerify, siblingFC, true); err == nil {
			t.Fatal("expected sibling DirCipher not to decrypt reused block")
		}
	})

	t.Run("bound_nil_does_not_inherit_sibling", func(t *testing.T) {
		root := t.TempDir()
		siblingFC := testTCAFrameCipher(t, 183, 0x35)
		cfg := *testTypedStorageCompatibilityConfig(ColumnRetainedPayloadNone)
		cfg.AssetManager = testTCAAssetManagerConfig("existing_owned_nil")
		registry := rootpublication.NewIdentityPinRegistry()

		s1 := newColumnPhysicalAssetAppendSessionWithStableResources(root, cfg, registry)
		s1.setCipherBound(nil, true)
		a1, err := s1.freshAppender()
		if err != nil {
			t.Fatalf("freshAppender: %v", err)
		}
		ref1, err := a1.append([]byte("first-plain"), 1, 1)
		if err != nil {
			_ = s1.abort()
			t.Fatalf("a1.append: %v", err)
		}
		_, resources, err := s1.closeWithStableResources()
		if err != nil {
			t.Fatalf("s1.closeWithStableResources: %v", err)
		}
		defer resources.Release()

		unregSibling := crypto.RegisterDirCipherHandle(root, siblingFC)
		defer unregSibling()

		marker := columnManifestSegmentOwnership{
			Ref:      ref1,
			Frontier: uint64(ref1.Offset + ref1.Length),
		}
		s2 := newColumnPhysicalAssetAppendSessionWithStableResources(root, cfg, registry)
		s2.setCipherBound(nil, true)
		a2, err := s2.existingOwnedAppender(marker, resources)
		if err != nil {
			_ = s2.abort()
			t.Fatalf("existingOwnedAppender: %v", err)
		}
		plain := []byte("second-block-must-stay-plaintext")
		ref2, err := a2.append(plain, 1, 2)
		if err != nil {
			_ = s2.abort()
			t.Fatalf("a2.append: %v", err)
		}
		if _, err := s2.close(); err != nil {
			t.Fatalf("s2.close: %v", err)
		}
		if columnAssetIsEncryptedOnDisk(root, ref2) {
			t.Fatal("expected reused owned segment with bound nil cipher to stay plaintext despite sibling DirCipher")
		}
		if ref2.Length != int64(len(plain)) {
			t.Fatalf("expected plaintext length %d, got %d", len(plain), ref2.Length)
		}
	})
}

func TestTypedGraphFoldUsesWriteCipher(t *testing.T) {
	dir := t.TempDir()
	dbRing := testTCAKeyRing(t, 184, 0x41)
	explicitFC := testTCAFrameCipher(t, 185, 0x51)
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{
		Dir:               dir,
		EncryptionKeyRing: dbRing,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	meta := typedMinimaCollectionMeta()
	meta.VectorIndexes[0].M = 16
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	const n = 4
	ids, retained := make([][]byte, n), make([][]byte, n)
	columns := []TypedColumnBatch{{Name: "embedding"}, {Name: "content"}, {Name: "user"}, {Name: "path"}}
	for i := range n {
		ids[i] = []byte(fmt.Sprintf("row-%05d", i))
		retained[i] = []byte(fmt.Sprintf(`{"id":%q}`, ids[i]))
		columns[0].Float32Vectors = append(columns[0].Float32Vectors, vectorBenchmarkEmbedding(i, 8))
		columns[1].Strings = append(columns[1].Strings, "content")
		columns[2].Strings = append(columns[2].Strings, fmt.Sprintf("%05d", i))
		columns[3].Strings = append(columns[3].Strings, "source")
	}
	if _, _, err := col.InsertTypedBatchWithStats(ids, retained, columns); err != nil {
		t.Fatalf("InsertTypedBatchWithStats: %v", err)
	}
	if _, err := col.RebuildVectorIndex("embedding_graph"); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}

	RegisterColumnAssetCipher(d.ColumnAssetRootDir(), explicitFC)
	defer UnregisterColumnAssetCipher(d.ColumnAssetRootDir())

	limits := typedGraphOverlapLimits()
	if err := col.foldTypedGraph(context.Background(), limits.Cold, 128, typedGraphFoldTestAssetLimits(), nil); err != nil {
		t.Fatalf("foldTypedGraph: %v", err)
	}

	snap := d.AcquireSnapshot()
	defer snap.Close()
	catalog, err := loadCollectionCatalog(snap, meta.Name)
	if err != nil {
		t.Fatalf("loadCollectionCatalog: %v", err)
	}
	rootID := catalog.rootID(collectionColumnManifestRootName(meta.Name))
	records, err := loadColumnManifestRecordsFromRoot(snap, rootID)
	if err != nil {
		t.Fatalf("loadColumnManifestRecordsFromRoot: %v", err)
	}
	state := columnVectorIndexStateFromRecords1987(t, records, catalog.meta.VectorIndexes[0])
	if len(state.Assets) == 0 {
		t.Fatal("expected folded vector index state to contain assets")
	}
	checked := 0
	for _, asset := range state.Assets {
		if asset.Ref.Length <= 0 {
			continue
		}
		checked++
		if !columnAssetIsEncryptedOnDisk(d.ColumnAssetRootDir(), asset.Ref) {
			t.Fatalf("expected folded asset %q to be encrypted on disk", asset.Role)
		}
		if _, err := readColumnPhysicalAssetFromManagerIntoWithIntegrityAndCipherBound(d.ColumnAssetRootDir(), asset.Ref, nil, ColumnAssetReadIntegrityVerify, explicitFC, true); err != nil {
			t.Fatalf("expected explicit write cipher to decrypt folded asset %q: %v", asset.Role, err)
		}
		if _, err := readColumnPhysicalAssetFromManagerIntoWithIntegrityAndCipherBound(d.ColumnAssetRootDir(), asset.Ref, nil, ColumnAssetReadIntegrityVerify, d.FrameCipher(), true); err == nil {
			t.Fatalf("expected DB key alone not to decrypt folded asset %q encrypted with explicit write cipher", asset.Role)
		}
	}
	if checked == 0 {
		t.Fatal("expected at least one non-empty folded asset to verify")
	}
}

func TestTypedGraphServingBaseMetadataOpenPhysicalReaderRebindsCipher(t *testing.T) {
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()

	meta := typedMinimaCollectionMeta()
	meta.VectorIndexes[0].M = 16
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.RebuildVectorIndex("embedding_graph"); err != nil {
		t.Fatalf("RebuildVectorIndex(empty): %v", err)
	}
	limits := typedGraphOverlapLimits()
	installTypedGraphServingStateForInternalTest(t, col, "embedding_graph", limits)
	state := col.collectionSchemaCoordinator().typedPublication.Load()
	if state == nil || state.servingBase == nil || state.servingBase.preparedKey != "" {
		t.Fatalf("expected empty-base serving metadata with empty preparedKey, got %+v", state)
	}
	b := state.servingBase
	origCipher, origBound, origStamp := b.view.cipher, b.view.cipherBound, b.view.cipherStamp

	explicitFC := testTCAFrameCipher(t, 186, 0x61)
	sealed, err := SealColumnAssetBlock(explicitFC, 1, 0, []byte("serving-rebind-check"))
	if err != nil {
		t.Fatalf("SealColumnAssetBlock: %v", err)
	}
	RegisterColumnAssetCipher(d.ColumnAssetRootDir(), explicitFC)
	registered := true
	defer func() {
		if registered {
			UnregisterColumnAssetCipher(d.ColumnAssetRootDir())
		}
	}()

	snap := d.AcquireSnapshot()
	defer snap.Close()
	reader1, err := b.openPhysicalReader(col, snap, columnVectorGraphPhysicalRowReaderOptions{SkipQuantizedAssets: true})
	if err != nil {
		t.Fatalf("openPhysicalReader(with explicit cipher): %v", err)
	}
	defer func() { _ = reader1.Close() }()
	if !reader1.cipherBound || reader1.cipher == nil {
		t.Fatalf("expected newly opened reader1 to bind registered explicit cipher, got bound=%t cipher=%v", reader1.cipherBound, reader1.cipher)
	}
	if got, err := OpenColumnAssetBlock(reader1.cipher, 1, 0, sealed); err != nil || string(got) != "serving-rebind-check" {
		t.Fatalf("expected reader1 cipher to decrypt newly registered explicit key: got=%q err=%v", got, err)
	}
	if b.view.cipher != origCipher || b.view.cipherBound != origBound || b.view.cipherStamp != origStamp {
		t.Fatal("openPhysicalReader must not mutate installed servingBase metadata")
	}

	UnregisterColumnAssetCipher(d.ColumnAssetRootDir())
	registered = false
	reader2, err := b.openPhysicalReader(col, snap, columnVectorGraphPhysicalRowReaderOptions{SkipQuantizedAssets: true})
	if err != nil {
		t.Fatalf("openPhysicalReader(after unregister): %v", err)
	}
	defer func() { _ = reader2.Close() }()
	if !reader2.cipherBound || reader2.cipher != nil {
		t.Fatalf("expected reader2 after unregister to have bound nil cipher, got bound=%t cipher=%v", reader2.cipherBound, reader2.cipher)
	}
}

func TestQueryReadyOutputUsesWriteCipherPolicy(t *testing.T) {
	dir := t.TempDir()
	dbRing := testTCAKeyRing(t, 187, 0x71)
	explicitFC := testTCAFrameCipher(t, 188, 0x81)
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{
		Dir:               dir,
		EncryptionKeyRing: dbRing,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()
	cfg := &ColumnStoreConfig{
		Enabled:                 true,
		RetainedPayload:         ColumnRetainedPayloadFull,
		RetainedPayloadEncoding: ColumnRetainedPayloadEncodingJSON,
		Columns: []ColumnStoreColumn{
			{Name: "ts", Path: "ts", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		},
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "qr_write_cipher",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON, ColumnStore: cfg},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("qr_write_cipher")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatch(
		[][]byte{[]byte("a"), []byte("b")},
		[][]byte{[]byte(`{"ts":10}`), []byte(`{"ts":20}`)},
	); err != nil {
		t.Fatalf("InsertBatch(1): %v", err)
	}

	RegisterColumnAssetCipher(d.ColumnAssetRootDir(), explicitFC)
	defer UnregisterColumnAssetCipher(d.ColumnAssetRootDir())

	assertExplicitRefEncrypted := func(label string, ref ColumnAssetRef) {
		t.Helper()
		if ref.Length <= 0 {
			t.Fatalf("%s: expected non-empty query-ready asset ref, got %+v", label, ref)
		}
		if !columnAssetIsEncryptedOnDisk(d.ColumnAssetRootDir(), ref) {
			t.Fatalf("%s: expected query-ready asset %+v to be encrypted on disk", label, ref)
		}
		if _, err := readColumnPhysicalAssetFromManagerIntoWithIntegrityAndCipherBound(d.ColumnAssetRootDir(), ref, nil, ColumnAssetReadIntegrityVerify, explicitFC, true); err != nil {
			t.Fatalf("%s: expected explicit write cipher to decrypt %+v: %v", label, ref, err)
		}
		if _, err := readColumnPhysicalAssetFromManagerIntoWithIntegrityAndCipherBound(d.ColumnAssetRootDir(), ref, nil, ColumnAssetReadIntegrityVerify, d.FrameCipher(), true); err == nil {
			t.Fatalf("%s: expected DB key alone not to decrypt %+v encrypted with explicit write cipher", label, ref)
		}
	}

	// Base generation.
	_, _, _, relBase, err := col.ensurePinnedQueryReadyFiles(context.Background(), QueryReadyColumnPreparationOptions{}, false)
	if err != nil {
		t.Fatalf("base ensurePinnedQueryReadyFiles: %v", err)
	}
	state := queryReadyAutoStateFor(col)
	state.mu.Lock()
	baseRef := state.baseAsset.prepared.Asset.Ref
	state.mu.Unlock()
	assertExplicitRefEncrypted("base", baseRef)
	if relBase != nil {
		_ = relBase()
	}

	// Delta generation.
	if _, err := col.InsertBatch(
		[][]byte{[]byte("c")},
		[][]byte{[]byte(`{"ts":30}`)},
	); err != nil {
		t.Fatalf("InsertBatch(2): %v", err)
	}
	_, _, _, relDelta, err := col.ensurePinnedQueryReadyFiles(context.Background(), QueryReadyColumnPreparationOptions{}, false)
	if err != nil {
		t.Fatalf("delta ensurePinnedQueryReadyFiles: %v", err)
	}
	state.mu.Lock()
	if len(state.deltas) == 0 {
		state.mu.Unlock()
		t.Fatal("expected at least one query-ready delta asset")
	}
	baseRef2 := state.baseAsset.prepared.Asset.Ref
	deltaRef := state.deltas[len(state.deltas)-1].prepared.Asset.Ref
	state.mu.Unlock()
	assertExplicitRefEncrypted("base-after-delta", baseRef2)
	assertExplicitRefEncrypted("delta", deltaRef)
	if relDelta != nil {
		_ = relDelta()
	}
}

func TestHybridPreflightReusesLeasedCodePlaneAcrossCipherChange(t *testing.T) {
	requireTypedGraphPublicServingTest(t)
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()

	fc1 := testTCAFrameCipher(t, 189, 0x91)
	fc2 := testTCAFrameCipher(t, 190, 0x92)
	RegisterColumnAssetCipher(d.ColumnAssetRootDir(), fc1)
	registered := true
	defer func() {
		if registered {
			UnregisterColumnAssetCipher(d.ColumnAssetRootDir())
		}
	}()

	meta := typedMinimaCollectionMeta()
	meta.VectorIndexes[0].QuantizedIndexes = []QuantizedVectorIndexDefinition{{
		Name:                "embedding.scalar_u8.legacy",
		ScalarU8Calibration: &ScalarU8CalibrationConfig{Mode: ScalarU8CalibrationModeLegacy},
	}}
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	ids := [][]byte{[]byte("a"), []byte("b"), []byte("c")}
	retained := [][]byte{[]byte(`{"id":"a"}`), []byte(`{"id":"b"}`), []byte(`{"id":"c"}`)}
	columns := []TypedColumnBatch{
		{Name: "embedding", Float32Vectors: [][]float32{{1, 0, 0, 0, 0, 0, 0, 0}, {0.9, 0.1, 0, 0, 0, 0, 0, 0}, {0, 1, 0, 0, 0, 0, 0, 0}}},
		{Name: "content", Strings: []string{"a", "b", "c"}},
		{Name: "user", Strings: []string{"u", "u", "u"}},
		{Name: "path", Strings: []string{"p", "p", "p"}},
	}
	if _, _, err := col.InsertTypedBatchWithStats(ids, retained, columns); err != nil {
		t.Fatalf("InsertTypedBatchWithStats: %v", err)
	}
	if _, err := col.RebuildVectorIndex("embedding_graph"); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}
	serveOpts := typedGraphPublicTestOptions()
	if err := col.EnsureColumnGraphServing(context.Background(), "embedding_graph", serveOpts); errors.Is(err, errColumnVectorGraphSharedPreparedSearchNotEligible) {
		t.Skip("typed shared prepared holder is unavailable on this host")
	} else if err != nil {
		t.Fatalf("EnsureColumnGraphServing: %v", err)
	}

	owner, err := col.openTypedGraphReadOwnerWithContext(context.Background(), serveOpts.Owners)
	if err != nil {
		t.Fatalf("openTypedGraphReadOwnerWithContext: %v", err)
	}
	defer func() { _ = owner.Close() }()

	// Simulate hybrid preflight pinning the code plane.
	if err := owner.attachTypedGraphLegacyScalarU8QuantizedAssetWithContext(context.Background(), "embedding.scalar_u8.legacy"); err != nil {
		t.Fatalf("preflight attach: %v", err)
	}
	preflightRes := owner.overlay.base.reader.quantizedAssetStatus["embedding.scalar_u8.legacy"].resource
	preflightLeases := len(owner.overlay.base.reader.legacyScalarU8Leases)
	if preflightRes == nil || preflightLeases == 0 {
		t.Fatalf("expected non-nil preflight resource and lease, got res=%p leases=%d", preflightRes, preflightLeases)
	}

	// Rotate explicit cipher registration between preflight and reranking.
	UnregisterColumnAssetCipher(d.ColumnAssetRootDir())
	RegisterColumnAssetCipher(d.ColumnAssetRootDir(), fc2)

	var buffer VectorIndexSearchBuffer
	results, _, _, err := owner.searchScalarU8QuantizedRerankWithContext(context.Background(), VectorIndexSearchOptions{
		IndexName:                 "embedding_graph",
		Query:                     columns[0].Float32Vectors[0],
		QueryMode:                 VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        "embedding.scalar_u8.legacy",
		QuantizedRerankCandidates: 3,
		TopK:                      2,
		EfSearch:                  3,
	}, nil, 32, &buffer, false)
	if err != nil {
		t.Fatalf("rerank after cipher change should reuse preflight lease, got %v", err)
	}
	if len(results) != 2 || string(results[0].ID) != "a" || string(results[1].ID) != "b" {
		t.Fatalf("unexpected rerank results=%+v want [a b]", results)
	}
	if got := len(owner.overlay.base.reader.legacyScalarU8Leases); got != preflightLeases {
		t.Fatalf("expected no redundant lease during rerank: got=%d want=%d", got, preflightLeases)
	}
	if got := owner.overlay.base.reader.quantizedAssetStatus["embedding.scalar_u8.legacy"].resource; got != preflightRes {
		t.Fatalf("expected rerank to reuse preflight resource %p, got %p", preflightRes, got)
	}

	t.Run("zero_row_base_with_suffix", func(t *testing.T) {
		dir2 := t.TempDir()
		if err := backenddb.SaveFormatConfig(dir2, backenddb.FormatConfig{
			RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
		}); err != nil {
			t.Fatalf("SaveFormatConfig: %v", err)
		}
		d2 := openCollectionCommandWALDB(t, dir2)
		defer func() { _ = d2.Close() }()

		fcZero := testTCAFrameCipher(t, 191, 0x93)
		RegisterColumnAssetCipher(d2.ColumnAssetRootDir(), fcZero)
		zeroRegistered := true
		defer func() {
			if zeroRegistered {
				UnregisterColumnAssetCipher(d2.ColumnAssetRootDir())
			}
		}()

		meta2 := typedMinimaCollectionMeta()
		meta2.VectorIndexes[0].QuantizedIndexes = []QuantizedVectorIndexDefinition{{
			Name:                "embedding.scalar_u8.legacy",
			ScalarU8Calibration: &ScalarU8CalibrationConfig{Mode: ScalarU8CalibrationModeLegacy},
		}}
		mgr2 := NewCollectionManager(d2)
		if _, err := mgr2.CreateCollection(&meta2); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col2, err := mgr2.OpenCollection(meta2.Name)
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if _, err := col2.RebuildVectorIndex("embedding_graph"); err != nil {
			t.Fatalf("RebuildVectorIndex(zero-row): %v", err)
		}
		limits2 := typedGraphPublicTestOptions().Owners
		installTypedGraphServingStateForInternalTest(t, col2, "embedding_graph", limits2)

		// Append searchable suffix rows above the zero-row base.
		if _, _, err := col2.InsertTypedBatchWithStats(ids, retained, columns); err != nil {
			t.Fatalf("InsertTypedBatchWithStats(suffix): %v", err)
		}

		owner1, err := col2.openTypedGraphReadOwnerWithContext(context.Background(), limits2)
		if err != nil {
			t.Fatalf("openTypedGraphReadOwnerWithContext(1): %v", err)
		}
		defer func() { _ = owner1.Close() }()
		if owner1.overlay.base.reader.RowCount() != 0 {
			t.Fatalf("expected zero-row base reader, got RowCount=%d", owner1.overlay.base.reader.RowCount())
		}

		// Preflight validation succeeds under fcZero.
		if err := owner1.attachTypedGraphLegacyScalarU8QuantizedAssetWithContext(context.Background(), "embedding.scalar_u8.legacy"); err != nil {
			t.Fatalf("zero-row preflight attach: %v", err)
		}

		// Unregister fcZero between preflight and reranking.
		UnregisterColumnAssetCipher(d2.ColumnAssetRootDir())
		zeroRegistered = false

		// Same hybrid request reader MUST reuse its preflight zero-row validation.
		var buf1 VectorIndexSearchBuffer
		res1, _, _, err := owner1.searchScalarU8QuantizedRerankWithContext(context.Background(), VectorIndexSearchOptions{
			IndexName:                 "embedding_graph",
			Query:                     columns[0].Float32Vectors[0],
			QueryMode:                 VectorIndexQueryModeQuantizedRerank,
			QuantizedIndexName:        "embedding.scalar_u8.legacy",
			QuantizedRerankCandidates: 3,
			TopK:                      2,
			EfSearch:                  3,
		}, nil, 32, &buf1, false)
		if err != nil {
			t.Fatalf("zero-row rerank after cipher unregister should reuse preflight validation, got %v", err)
		}
		if len(res1) != 2 || string(res1[0].ID) != "a" || string(res1[1].ID) != "b" {
			t.Fatalf("unexpected zero-row suffix rerank results=%+v want [a b]", res1)
		}

		// A new reader opened after unregister MUST fail closed (either when
		// opening the encrypted zero-row base reader or during cipher-stamped validation).
		owner2, err := col2.openTypedGraphReadOwnerWithContext(context.Background(), limits2)
		if err != nil {
			if !errors.Is(err, crypto.ErrMissingKeyRing) {
				t.Fatalf("expected crypto.ErrMissingKeyRing opening new zero-row reader after unregister, got %v", err)
			}
			return
		}
		defer func() { _ = owner2.Close() }()
		if err := owner2.attachTypedGraphLegacyScalarU8QuantizedAssetWithContext(context.Background(), "embedding.scalar_u8.legacy"); err == nil {
			t.Fatal("expected new zero-row reader after cipher unregister to fail closed")
		}
	})
}

func TestTypedGraphReaderCapturesCipherForLazyCodePlaneLoad(t *testing.T) {
	requireTypedGraphPublicServingTest(t)
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()

	fc := testTCAFrameCipher(t, 192, 0x94)
	RegisterColumnAssetCipher(d.ColumnAssetRootDir(), fc)
	registered := true
	defer func() {
		if registered {
			UnregisterColumnAssetCipher(d.ColumnAssetRootDir())
		}
	}()

	meta := typedMinimaCollectionMeta()
	meta.VectorIndexes[0].QuantizedIndexes = []QuantizedVectorIndexDefinition{{
		Name:                "embedding.scalar_u8.legacy",
		ScalarU8Calibration: &ScalarU8CalibrationConfig{Mode: ScalarU8CalibrationModeLegacy},
	}}
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	ids := [][]byte{[]byte("a"), []byte("b"), []byte("c")}
	retained := [][]byte{[]byte(`{"id":"a"}`), []byte(`{"id":"b"}`), []byte(`{"id":"c"}`)}
	columns := []TypedColumnBatch{
		{Name: "embedding", Float32Vectors: [][]float32{{1, 0, 0, 0, 0, 0, 0, 0}, {0.9, 0.1, 0, 0, 0, 0, 0, 0}, {0, 1, 0, 0, 0, 0, 0, 0}}},
		{Name: "content", Strings: []string{"a", "b", "c"}},
		{Name: "user", Strings: []string{"u", "u", "u"}},
		{Name: "path", Strings: []string{"p", "p", "p"}},
	}
	if _, _, err := col.InsertTypedBatchWithStats(ids, retained, columns); err != nil {
		t.Fatalf("InsertTypedBatchWithStats: %v", err)
	}
	if _, err := col.RebuildVectorIndex("embedding_graph"); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}
	serveOpts := typedGraphPublicTestOptions()
	if err := col.EnsureColumnGraphServing(context.Background(), "embedding_graph", serveOpts); errors.Is(err, errColumnVectorGraphSharedPreparedSearchNotEligible) {
		t.Skip("typed shared prepared holder is unavailable on this host")
	} else if err != nil {
		t.Fatalf("EnsureColumnGraphServing: %v", err)
	}
	limits := serveOpts.Owners

	// Open reader while fc is registered, BEFORE lazy code-plane load.
	owner1, err := col.openTypedGraphReadOwnerWithContext(context.Background(), limits)
	if err != nil {
		t.Fatalf("openTypedGraphReadOwnerWithContext(1): %v", err)
	}
	defer func() { _ = owner1.Close() }()

	// Unregister fc mid-reader before lazy code-plane load runs.
	UnregisterColumnAssetCipher(d.ColumnAssetRootDir())
	registered = false

	// Existing reader MUST use its open-time captured cipher to load the lazy code plane.
	if err := owner1.attachTypedGraphLegacyScalarU8QuantizedAssetWithContext(context.Background(), "embedding.scalar_u8.legacy"); err != nil {
		t.Fatalf("lazy code-plane load on existing reader after unregister failed: %v", err)
	}

	// A new reader opened after unregister MUST fail closed.
	owner2, err := col.openTypedGraphReadOwnerWithContext(context.Background(), limits)
	if err == nil {
		defer func() { _ = owner2.Close() }()
		if attachErr := owner2.attachTypedGraphLegacyScalarU8QuantizedAssetWithContext(context.Background(), "embedding.scalar_u8.legacy"); attachErr == nil {
			t.Fatal("expected new reader after cipher unregister to fail closed")
		}
	}

	t.Run("zero_row_lazy_validation_uses_captured_cipher", func(t *testing.T) {
		dir2 := t.TempDir()
		if err := backenddb.SaveFormatConfig(dir2, backenddb.FormatConfig{
			RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
		}); err != nil {
			t.Fatalf("SaveFormatConfig: %v", err)
		}
		d2 := openCollectionCommandWALDB(t, dir2)
		defer func() { _ = d2.Close() }()

		fcZero := testTCAFrameCipher(t, 193, 0x95)
		RegisterColumnAssetCipher(d2.ColumnAssetRootDir(), fcZero)
		zeroReg := true
		defer func() {
			if zeroReg {
				UnregisterColumnAssetCipher(d2.ColumnAssetRootDir())
			}
		}()

		meta2 := typedMinimaCollectionMeta()
		meta2.VectorIndexes[0].QuantizedIndexes = []QuantizedVectorIndexDefinition{{
			Name:                "embedding.scalar_u8.legacy",
			ScalarU8Calibration: &ScalarU8CalibrationConfig{Mode: ScalarU8CalibrationModeLegacy},
		}}
		mgr2 := NewCollectionManager(d2)
		if _, err := mgr2.CreateCollection(&meta2); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col2, err := mgr2.OpenCollection(meta2.Name)
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if _, err := col2.RebuildVectorIndex("embedding_graph"); err != nil {
			t.Fatalf("RebuildVectorIndex: %v", err)
		}
		limits2 := typedGraphPublicTestOptions().Owners
		installTypedGraphServingStateForInternalTest(t, col2, "embedding_graph", limits2)

		ownerZero, err := col2.openTypedGraphReadOwnerWithContext(context.Background(), limits2)
		if err != nil {
			t.Fatalf("openTypedGraphReadOwnerWithContext(zero): %v", err)
		}
		defer func() { _ = ownerZero.Close() }()

		// Unregister before first zero-row validation call.
		UnregisterColumnAssetCipher(d2.ColumnAssetRootDir())
		zeroReg = false

		if err := ownerZero.attachTypedGraphLegacyScalarU8QuantizedAssetWithContext(context.Background(), "embedding.scalar_u8.legacy"); err != nil {
			t.Fatalf("zero-row validation on already-open reader after unregister failed: %v", err)
		}
	})
}

func TestPreparedSearchCacheWarmHitUsesStampOnlyZeroAlloc(t *testing.T) {
	dir := t.TempDir()
	rw, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = rw.Close() }()

	fc := testTCAFrameCipher(t, 194, 0x96)
	RegisterColumnAssetCipher(rw.ColumnAssetRootDir(), fc)
	defer UnregisterColumnAssetCipher(rw.ColumnAssetRootDir())

	_, _, fullStamp := resolveHandleColumnAssetCipherWithStamp(rw)
	stampOnly := resolveHandleColumnAssetCipherStamp(rw)
	if stampOnly != fullStamp {
		t.Fatalf("resolveHandleColumnAssetCipherStamp=%+v != full=%+v", stampOnly, fullStamp)
	}

	col := &Collection{db: rw, name: "vec_stamp_cache"}
	slot := collectionVectorIndexPreparedSearchCacheSlot{
		indexName: "embedding_graph",
		family:    collectionVectorIndexPreparedSearchFamilyQuantized,
	}
	commitSeq, systemRoot := dbCommitSeqAndSystemRoot(rw)
	if commitSeq == 0 {
		commitSeq = 1
	}
	if systemRoot == 0 {
		systemRoot = 1
	}
	wantStamp := fullStamp
	var builds int
	buildFn := func(gotCipher *crypto.FrameCipher, gotBound bool, gotStamp columnAssetCipherStamp) (*collectionVectorIndexPreparedSearch, VectorIndexSearchResponse, error) {
		builds++
		if !gotBound || gotStamp != wantStamp {
			return nil, VectorIndexSearchResponse{}, fmt.Errorf("unexpected build cipher policy: cipher=%v bound=%t stamp=%+v want=%+v", gotCipher, gotBound, gotStamp, wantStamp)
		}
		if wantStamp != (columnAssetCipherStamp{}) && gotCipher == nil {
			return nil, VectorIndexSearchResponse{}, errors.New("expected non-nil cipher for registered explicit stamp")
		}
		return &collectionVectorIndexPreparedSearch{
			family:                 collectionVectorIndexPreparedSearchFamilyQuantized,
			commitSeq:              commitSeq,
			systemRoot:             systemRoot,
			searcher:               &VectorIndexSearcher{snapshot: rw.AcquireSnapshot()},
			primaryQuantizedReader: &columnVectorGraphPhysicalRowReader{},
		}, VectorIndexSearchResponse{}, nil
	}
	defer func() {
		col.vectorBufferedSearchMu.Lock()
		for k, entry := range col.vectorBufferedSearch {
			if entry != nil && entry.prepared != nil {
				_ = entry.prepared.Close()
			}
			delete(col.vectorBufferedSearch, k)
		}
		col.vectorBufferedSearchMu.Unlock()
	}()
	if _, _, _, err := col.acquireCollectionVectorIndexPreparedSearchAtIdentityWithPinAndPolicy(VectorIndexSearchOptions{IndexName: "embedding_graph"}, slot, buildFn, rw, commitSeq, systemRoot, nativeColumnGraphPreparedIdentity{}, false); err != nil {
		t.Fatalf("initial cache miss build: %v", err)
	}
	if builds != 1 {
		t.Fatalf("expected 1 build, got %d", builds)
	}
	// Warm hit must not call buildFn.
	_, _, stats, err := col.acquireCollectionVectorIndexPreparedSearchAtIdentityWithPinAndPolicy(VectorIndexSearchOptions{IndexName: "embedding_graph"}, slot, buildFn, rw, commitSeq, systemRoot, nativeColumnGraphPreparedIdentity{}, false)
	if err != nil {
		t.Fatalf("warm cache hit: %v", err)
	}
	if builds != 1 || stats.HNSWSearchPackCacheHits != 1 {
		t.Fatalf("expected warm hit without rebuild: builds=%d hits=%d", builds, stats.HNSWSearchPackCacheHits)
	}
	// Rotating explicit cipher changes the stamp and triggers a fresh build with the new policy.
	fc2 := testTCAFrameCipher(t, 195, 0x97)
	RegisterColumnAssetCipher(rw.ColumnAssetRootDir(), fc2)
	defer UnregisterColumnAssetCipher(rw.ColumnAssetRootDir())
	wantStamp = resolveHandleColumnAssetCipherStamp(rw)
	if wantStamp == fullStamp {
		t.Fatal("expected rotated explicit cipher to change cipher stamp")
	}
	_, _, stats2, err := col.acquireCollectionVectorIndexPreparedSearchAtIdentityWithPinAndPolicy(VectorIndexSearchOptions{IndexName: "embedding_graph"}, slot, buildFn, rw, commitSeq, systemRoot, nativeColumnGraphPreparedIdentity{}, false)
	if err != nil {
		t.Fatalf("post-rotation cache rebuild: %v", err)
	}
	if builds != 2 || stats2.HNSWSearchPackCacheBuilds != 1 {
		t.Fatalf("expected rebuild on rotated stamp: builds=%d stats=%+v", builds, stats2)
	}
}

func setupOnlineQuantizedTestCollection(t *testing.T, encrypt bool) (*backenddb.DB, *CollectionManager, *Collection, *crypto.FrameCipher, [][]byte) {
	t.Helper()
	dir := t.TempDir()
	rw, mgr, col, _ := openOnlineDeltaQuantizedTestCollection(t, dir, 8, 4096, true)
	var fc *crypto.FrameCipher
	if encrypt {
		fc = testTCAFrameCipher(t, 196, 0x98)
		RegisterColumnAssetCipher(rw.ColumnAssetRootDir(), fc)
		t.Cleanup(func() { UnregisterColumnAssetCipher(rw.ColumnAssetRootDir()) })
	}
	docs := make([][]byte, 24)
	ids := make([][]byte, 24)
	for i := range docs {
		vec := vectorBenchmarkEmbedding(i, 8)
		ids[i] = []byte(fmt.Sprintf("doc-%03d", i))
		docs[i] = makeOnlineNonColumnDoc(t, string(ids[i]), int64(i+1), "post", "body", vec)
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		_ = mgr.Close()
		_ = rw.Close()
		t.Fatalf("InsertBatch: %v", err)
	}
	if _, err := col.RebuildVectorIndex("embedding_graph"); err != nil {
		_ = mgr.Close()
		_ = rw.Close()
		t.Fatalf("RebuildVectorIndex: %v", err)
	}
	// Insert one live delta document so online hybrid routes activate.
	deltaID := []byte("doc-delta-1")
	deltaDoc := makeOnlineNonColumnDoc(t, string(deltaID), 99, "post", "delta-body", vectorBenchmarkEmbedding(25, 8))
	if _, err := col.Insert(deltaID, deltaDoc); err != nil {
		_ = mgr.Close()
		_ = rw.Close()
		t.Fatalf("Insert delta: %v", err)
	}
	return rw, mgr, col, fc, ids
}

func TestOnlineBaseQuantizedViewInvalidatedOnCipherPolicyChange(t *testing.T) {
	rw, mgr, col, fc1, _ := setupOnlineQuantizedTestCollection(t, true)
	defer func() {
		_ = mgr.Close()
		_ = rw.Close()
	}()

	onlineSnap, _, err := col.onlineVectorSnapshot("embedding_graph")
	if err != nil {
		t.Fatalf("onlineVectorSnapshot: %v", err)
	}
	stamp1 := resolveHandleColumnAssetCipherStamp(rw)
	v1, release1, _, gen1, err := col.acquireOnlineBaseQuantizedView(context.Background(), onlineSnap)
	if err != nil {
		t.Fatalf("acquireOnlineBaseQuantizedView(stamp1): %v", err)
	}
	if v1 == nil || gen1 != onlineSnap.baseGraphGeneration {
		t.Fatalf("unexpected initial view=%v gen=%d want=%d", v1, gen1, onlineSnap.baseGraphGeneration)
	}
	if v1.cipherStamp != stamp1 || v1.reader.cipherStamp != stamp1 {
		release1()
		t.Fatalf("expected view & reader cipherStamp=%+v, got view=%+v reader=%+v", stamp1, v1.cipherStamp, v1.reader.cipherStamp)
	}
	release1()

	// Warm hit under same stamp must reuse v1.
	v1Again, release1Again, _, _, err := col.acquireOnlineBaseQuantizedView(context.Background(), onlineSnap)
	if err != nil {
		t.Fatalf("warm acquireOnlineBaseQuantizedView: %v", err)
	}
	if v1Again != v1 {
		release1Again()
		t.Fatal("expected warm hit to reuse cached onlineBaseQuantizedView")
	}
	release1Again()

	// Re-registering explicit cipher changes the stamp: v1 must NOT be reused
	// and a fresh view carrying stamp2 must replace it.
	UnregisterColumnAssetCipher(rw.ColumnAssetRootDir())
	RegisterColumnAssetCipher(rw.ColumnAssetRootDir(), fc1)
	stamp2 := resolveHandleColumnAssetCipherStamp(rw)
	if stamp2 == stamp1 {
		t.Fatalf("expected distinct cipher stamp after re-registration, got %+v", stamp2)
	}
	v2, release2, _, _, err := col.acquireOnlineBaseQuantizedView(context.Background(), onlineSnap)
	if err != nil {
		t.Fatalf("acquireOnlineBaseQuantizedView(stamp2): %v", err)
	}
	if v2 == v1 {
		release2()
		t.Fatal("expected stale onlineBaseQuantizedView to be replaced on cipher stamp change")
	}
	if v2.cipherStamp != stamp2 || v2.reader.cipherStamp != stamp2 {
		release2()
		t.Fatalf("expected replacement view cipherStamp=%+v, got view=%+v reader=%+v", stamp2, v2.cipherStamp, v2.reader.cipherStamp)
	}
	release2()

	// Removing the explicit cipher changes stamp again; stale v2 must be
	// detached/retired and reopen must fail closed (cannot decrypt encrypted assets).
	UnregisterColumnAssetCipher(rw.ColumnAssetRootDir())
	if v3, release3, _, _, err := col.acquireOnlineBaseQuantizedView(context.Background(), onlineSnap); err == nil {
		if release3 != nil {
			release3()
		}
		t.Fatalf("expected acquireOnlineBaseQuantizedView to fail after removing explicit cipher, got view=%v", v3)
	}
	cs := col.getOnlineVectorCollectionState()
	cs.waitBaseQuantizedViewRetirements()
	v2.mu.RLock()
	v2Closed := v2.closed
	v2.mu.RUnlock()
	if !v2Closed {
		t.Fatal("expected superseded onlineBaseQuantizedView v2 to be closed after cipher removal")
	}
}

func TestOnlineBaseQuantizedViewCanceledContextDoesNotCache(t *testing.T) {
	rw, mgr, col, _, _ := setupOnlineQuantizedTestCollection(t, false)
	defer func() {
		_ = mgr.Close()
		_ = rw.Close()
	}()

	onlineSnap, _, err := col.onlineVectorSnapshot("embedding_graph")
	if err != nil {
		t.Fatalf("onlineVectorSnapshot: %v", err)
	}
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if view, release, _, _, err := col.acquireOnlineBaseQuantizedView(canceledCtx, onlineSnap); !errors.Is(err, context.Canceled) {
		if release != nil {
			release()
		}
		t.Fatalf("expected context.Canceled from acquireOnlineBaseQuantizedView, got view=%v err=%v", view, err)
	}
	cs := col.getOnlineVectorCollectionState()
	st := cs.getOrCreate(onlineSnap.def)
	st.baseQuantizedMu.Lock()
	cached := st.baseQuantized
	st.baseQuantizedMu.Unlock()
	if cached != nil {
		t.Fatalf("expected no cached onlineBaseQuantizedView after canceled open, got %v", cached)
	}

	snap := rw.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()
	if view, _, _, err := col.openOnlineBaseQuantizedViewAtSnapshot(canceledCtx, "embedding_graph", snap, onlineSnap.baseGraphGeneration); !errors.Is(err, context.Canceled) {
		if view != nil {
			_ = view.close()
		}
		t.Fatalf("expected context.Canceled from openOnlineBaseQuantizedViewAtSnapshot, got view=%v err=%v", view, err)
	}
}

func TestFilteredOnlineQuantizedRouteEvictsOnScorePlaneLoadErrorOnly(t *testing.T) {
	rw, mgr, col, _, ids := setupOnlineQuantizedTestCollection(t, false)
	defer func() {
		_ = mgr.Close()
		_ = rw.Close()
	}()

	onlineSnap, _, err := col.onlineVectorSnapshot("embedding_graph")
	if err != nil {
		t.Fatalf("onlineVectorSnapshot: %v", err)
	}
	v1, release1, _, _, err := col.acquireOnlineBaseQuantizedView(context.Background(), onlineSnap)
	if err != nil {
		t.Fatalf("warm acquireOnlineBaseQuantizedView: %v", err)
	}
	release1()

	allow := NewSortedDocIDSet(ids[:12])
	query := vectorBenchmarkEmbedding(0, 8)

	// Invalid query option (undeclared quantized index) must fail WITHOUT evicting v1.
	if _, err := col.SearchVectorIndexFiltered(context.Background(), VectorIndexSearchOptions{
		IndexName:          "embedding_graph",
		Query:              query,
		TopK:               4,
		QueryMode:          VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName: "undeclared_qidx",
	}, allow); err == nil {
		t.Fatal("expected error for undeclared quantized index in filtered online search")
	}
	cs := col.getOnlineVectorCollectionState()
	st := cs.getOrCreate(onlineSnap.def)
	st.baseQuantizedMu.Lock()
	afterBadOpt := st.baseQuantized
	st.baseQuantizedMu.Unlock()
	if afterBadOpt != v1 {
		t.Fatalf("healthy onlineBaseQuantizedView should not be evicted on invalid query option: got=%v want=%v", afterBadOpt, v1)
	}

	// Simulate a score-plane load error on the declared quantized index in the cached view.
	v1.mu.Lock()
	badStatus := v1.reader.quantizedAssetStatus[testOnlineDeltaQuantizedIndexName]
	badStatus.Health = columnVectorGraphQuantizedAssetHealthInvalid
	badStatus.Err = fmt.Errorf("%w: injected score-plane load failure", errColumnVectorGraphQuantizedAssetInvalid)
	v1.reader.quantizedAssetStatus[testOnlineDeltaQuantizedIndexName] = badStatus
	v1.mu.Unlock()

	if _, err := col.SearchVectorIndexFiltered(context.Background(), VectorIndexSearchOptions{
		IndexName:          "embedding_graph",
		Query:              query,
		TopK:               4,
		QueryMode:          VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName: testOnlineDeltaQuantizedIndexName,
	}, allow); err == nil {
		t.Fatal("expected filtered online search to fail on declared score-plane load error")
	}
	st.baseQuantizedMu.Lock()
	afterLoadErr := st.baseQuantized
	st.baseQuantizedMu.Unlock()
	if afterLoadErr != nil {
		t.Fatalf("expected failed onlineBaseQuantizedView to be evicted after score-plane load error, got %v", afterLoadErr)
	}
	cs.waitBaseQuantizedViewRetirements()
	v1.mu.RLock()
	v1Closed := v1.closed
	v1.mu.RUnlock()
	if !v1Closed {
		t.Fatal("expected evicted onlineBaseQuantizedView to be closed")
	}

	// Subsequent filtered quantized search must rebuild a fresh healthy view and succeed.
	resp, err := col.SearchVectorIndexFiltered(context.Background(), VectorIndexSearchOptions{
		IndexName:          "embedding_graph",
		Query:              query,
		TopK:               4,
		QueryMode:          VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName: testOnlineDeltaQuantizedIndexName,
	}, allow)
	if err != nil {
		t.Fatalf("expected filtered online search to recover after eviction, got %v", err)
	}
	if len(resp.Results) == 0 {
		t.Fatal("expected non-empty filtered quantized search results after recovery")
	}
}

func TestOnlineBaseQuantizedViewRetirementTrackingAcrossEvictMarkUnhydratedAndConcurrentDrains(t *testing.T) {
	t.Run("evict_blocks_concurrent_drain_until_reader_releases", func(t *testing.T) {
		rw, mgr, col, _, _ := setupOnlineQuantizedTestCollection(t, false)
		defer func() {
			_ = mgr.Close()
			_ = rw.Close()
		}()

		onlineSnap, _, err := col.onlineVectorSnapshot("embedding_graph")
		if err != nil {
			t.Fatalf("onlineVectorSnapshot: %v", err)
		}
		v1, release1, _, _, err := col.acquireOnlineBaseQuantizedView(context.Background(), onlineSnap)
		if err != nil {
			t.Fatalf("acquireOnlineBaseQuantizedView: %v", err)
		}

		cs := col.getOnlineVectorCollectionState()
		st := cs.getOrCreate(onlineSnap.def)

		evictDone := make(chan struct{})
		go func() {
			defer close(evictDone)
			col.evictOnlineBaseQuantizedView("embedding_graph", v1)
		}()

		// Wait until evict has detached st.baseQuantized (and registered retirement)
		// while still blocked on v1.mu.Lock() inside v1.close().
		deadline := time.Now().Add(5 * time.Second)
		for {
			st.baseQuantizedMu.Lock()
			detached := st.baseQuantized == nil
			st.baseQuantizedMu.Unlock()
			if detached {
				break
			}
			if time.Now().After(deadline) {
				release1()
				t.Fatal("timed out waiting for evictOnlineBaseQuantizedView to detach cached view")
			}
			time.Sleep(time.Millisecond)
		}

		drainDone := make(chan struct{})
		go func() {
			defer close(drainDone)
			_ = cs.closeBaseQuantizedViews()
		}()

		select {
		case <-drainDone:
			release1()
			t.Fatal("closeBaseQuantizedViews returned before blocked evict finished closing detached view")
		case <-time.After(30 * time.Millisecond):
		}

		release1()
		select {
		case <-evictDone:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for evictOnlineBaseQuantizedView to finish")
		}
		select {
		case <-drainDone:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for closeBaseQuantizedViews to finish")
		}
		v1.mu.RLock()
		closed := v1.closed
		v1.mu.RUnlock()
		if !closed {
			t.Fatal("expected evicted view to be closed after drain returned")
		}
	})

	t.Run("mark_all_unhydrated_blocks_concurrent_drain_until_reader_releases", func(t *testing.T) {
		rw, mgr, col, _, _ := setupOnlineQuantizedTestCollection(t, false)
		defer func() {
			_ = mgr.Close()
			_ = rw.Close()
		}()

		onlineSnap, _, err := col.onlineVectorSnapshot("embedding_graph")
		if err != nil {
			t.Fatalf("onlineVectorSnapshot: %v", err)
		}
		v1, release1, _, _, err := col.acquireOnlineBaseQuantizedView(context.Background(), onlineSnap)
		if err != nil {
			t.Fatalf("acquireOnlineBaseQuantizedView: %v", err)
		}

		cs := col.getOnlineVectorCollectionState()
		st := cs.getOrCreate(onlineSnap.def)

		unhydrateDone := make(chan struct{})
		go func() {
			defer close(unhydrateDone)
			cs.markAllUnhydrated()
		}()

		deadline := time.Now().Add(5 * time.Second)
		for {
			st.baseQuantizedMu.Lock()
			detached := st.baseQuantized == nil
			st.baseQuantizedMu.Unlock()
			if detached {
				break
			}
			if time.Now().After(deadline) {
				release1()
				t.Fatal("timed out waiting for markAllUnhydrated to detach cached view")
			}
			time.Sleep(time.Millisecond)
		}

		drainDone := make(chan struct{})
		go func() {
			defer close(drainDone)
			_ = cs.closeBaseQuantizedViews()
		}()

		select {
		case <-drainDone:
			release1()
			t.Fatal("closeBaseQuantizedViews returned before markAllUnhydrated finished closing detached view")
		case <-time.After(30 * time.Millisecond):
		}

		release1()
		select {
		case <-unhydrateDone:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for markAllUnhydrated to finish")
		}
		select {
		case <-drainDone:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for closeBaseQuantizedViews to finish")
		}
		v1.mu.RLock()
		closed := v1.closed
		v1.mu.RUnlock()
		if !closed {
			t.Fatal("expected view detached by markAllUnhydrated to be closed after drain returned")
		}
	})

	t.Run("concurrent_live_drains_and_async_retirements_race_clean", func(t *testing.T) {
		cs := newOnlineVectorCollectionState()
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(2)
			go func() {
				defer wg.Done()
				for j := 0; j < 25; j++ {
					v := &onlineBaseQuantizedView{}
					v.mu.RLock()
					finish := cs.registerBaseQuantizedViewRetirement(nil)
					retireBaseQuantizedViewAsync(v, finish)
					time.Sleep(time.Microsecond * 100)
					v.mu.RUnlock()
				}
			}()
			go func() {
				defer wg.Done()
				for j := 0; j < 25; j++ {
					_ = cs.closeBaseQuantizedViews()
				}
			}()
		}
		wg.Wait()
		cs.waitBaseQuantizedViewRetirements()
		cs.baseQuantizedRetireMu.Lock()
		remaining := len(cs.baseQuantizedRetiring)
		cs.baseQuantizedRetireMu.Unlock()
		if remaining != 0 {
			t.Fatalf("expected 0 remaining base quantized retirements, got %d", remaining)
		}
	})
}

func TestNonCapturedBufferedSearchRetirementHonorsContextCancellation(t *testing.T) {
	dir := t.TempDir()
	rw, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = rw.Close() }()

	col := &Collection{db: rw}
	slot := collectionVectorIndexPreparedSearchCacheSlot{
		family:             collectionVectorIndexPreparedSearchFamilyQuantized,
		indexName:          "embedding_graph",
		quantizedIndexName: testOnlineDeltaQuantizedIndexName,
	}
	var builds int
	buildFn := func(_ *crypto.FrameCipher, _ bool, _ columnAssetCipherStamp) (*collectionVectorIndexPreparedSearch, VectorIndexSearchResponse, error) {
		builds++
		return &collectionVectorIndexPreparedSearch{
			family:                 collectionVectorIndexPreparedSearchFamilyQuantized,
			commitSeq:              1,
			systemRoot:             1,
			searcher:               &VectorIndexSearcher{snapshot: rw.AcquireSnapshot()},
			primaryQuantizedReader: &columnVectorGraphPhysicalRowReader{},
		}, VectorIndexSearchResponse{}, nil
	}

	oldPrepared, _, _, err := col.acquireCollectionVectorIndexPreparedSearchAtIdentityWithPinAndPolicy(
		VectorIndexSearchOptions{IndexName: "embedding_graph"},
		slot,
		buildFn,
		rw,
		1,
		1,
		nativeColumnGraphPreparedIdentity{},
		true,
	)
	if err != nil {
		t.Fatalf("initial buffered search acquire: %v", err)
	}
	if builds != 1 {
		t.Fatalf("expected 1 initial build, got %d", builds)
	}
	// Keep oldPrepared.mu.RLock() pinned (returned by pin=true) to simulate an
	// active concurrent search while a replacement triggers retirement.
	pinned := true
	defer func() {
		if pinned {
			oldPrepared.mu.RUnlock()
		}
		_ = col.CloseVectorIndexPreparedSearchCache()
	}()

	waitCtx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, _, _, err = col.acquireCollectionVectorIndexPreparedSearchAtIdentityWithPinAndPolicy(
		VectorIndexSearchOptions{Context: waitCtx, IndexName: "embedding_graph"},
		slot,
		buildFn,
		rw,
		2, // newer commitSeq forces replacement of oldPrepared
		2,
		nativeColumnGraphPreparedIdentity{},
		false,
	)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded while oldPrepared is pinned, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("non-captured buffered search retirement ignored context deadline (elapsed=%v)", elapsed)
	}

	// Slot must not remain stuck in building=true after cancellation.
	col.vectorBufferedSearchMu.RLock()
	leftover := col.vectorBufferedSearch[slot]
	col.vectorBufferedSearchMu.RUnlock()
	if leftover != nil {
		t.Fatalf("expected canceled building slot to be removed so waiting readers can retry, got %+v", leftover)
	}

	// A second miss while the prior retirement is still pending (oldPrepared
	// still pinned) must wait cancelably and MUST NOT invoke buildFn.
	waitCtx2, cancel2 := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel2()
	_, _, _, err = col.acquireCollectionVectorIndexPreparedSearchAtIdentityWithPinAndPolicy(
		VectorIndexSearchOptions{Context: waitCtx2, IndexName: "embedding_graph"},
		slot,
		buildFn,
		rw,
		2,
		2,
		nativeColumnGraphPreparedIdentity{},
		false,
	)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected second miss to return context.DeadlineExceeded while retirement is still pending, got %v", err)
	}
	if builds != 1 {
		t.Fatalf("builder must not run while prior slot retirement is still pending: builds=%d want 1", builds)
	}
	col.vectorBufferedSearchMu.RLock()
	leftover2 := col.vectorBufferedSearch[slot]
	col.vectorBufferedSearchMu.RUnlock()
	if leftover2 != nil {
		t.Fatalf("expected second canceled building slot to be removed, got %+v", leftover2)
	}

	// Releasing the reader pin lets background retirement finish cleanly and
	// allows subsequent replacement and cache shutdown to complete.
	oldPrepared.mu.RUnlock()
	pinned = false
	if err := col.waitBufferedSearchClosingContext(context.Background(), slot); err != nil {
		t.Fatalf("waitBufferedSearchClosingContext after unpin: %v", err)
	}
	oldPrepared.mu.RLock()
	oldClosed := oldPrepared.closed
	oldPrepared.mu.RUnlock()
	if !oldClosed {
		t.Fatal("expected retired non-captured prepared entry to be closed after reader unpinned")
	}
	if _, _, _, err := col.acquireCollectionVectorIndexPreparedSearchAtIdentityWithPinAndPolicy(
		VectorIndexSearchOptions{IndexName: "embedding_graph"},
		slot,
		buildFn,
		rw,
		2,
		2,
		nativeColumnGraphPreparedIdentity{},
		false,
	); err != nil {
		t.Fatalf("subsequent buffered search acquire after retirement failed: %v", err)
	}
	if builds != 2 {
		t.Fatalf("expected builder to run once after retirement completed, got builds=%d", builds)
	}
}

func TestQueryReadyDecryptFileRangeWholeFileSentinel(t *testing.T) {
	dir := t.TempDir()
	fc := testTCAFrameCipher(t, 197, 0x99)
	const fileID uint32 = 7
	assetPath := filepath.Join(dir, fmt.Sprintf("%s%08d%s", columnAssetSegmentFilePrefix, fileID, columnAssetSegmentFileSuffix))
	plaintext := bytes.Repeat([]byte("query-ready-whole-file-payload-"), 16)
	sealed, err := SealColumnAssetBlock(fc, fileID, 0, plaintext)
	if err != nil {
		t.Fatalf("SealColumnAssetBlock: %v", err)
	}
	if err := os.WriteFile(assetPath, sealed, 0o600); err != nil {
		t.Fatalf("WriteFile(sealed): %v", err)
	}

	// Plaintext whole-file sentinel must return (nil, false, nil).
	plainPath := filepath.Join(dir, fmt.Sprintf("%s%08d%s", columnAssetSegmentFilePrefix, fileID+1, columnAssetSegmentFileSuffix))
	if err := os.WriteFile(plainPath, plaintext, 0o600); err != nil {
		t.Fatalf("WriteFile(plain): %v", err)
	}

	decryptFn := queryReadyDecryptFileRangeFunc(fc, true)
	if got, handled, err := decryptFn(plainPath, 0, 0); err != nil || handled || got != nil {
		t.Fatalf("plaintext whole-file sentinel: got=(%v, %t, %v), want (nil, false, nil)", got, handled, err)
	}

	// Encrypted whole-file sentinel (offset=0, length=0) must resolve file size and decrypt.
	got, handled, err := decryptFn(assetPath, 0, 0)
	if err != nil || !handled {
		t.Fatalf("encrypted whole-file sentinel: handled=%t err=%v", handled, err)
	}
	if !bytes.Equal(got, plaintext) {
		t.Fatalf("decrypted payload mismatch: len=%d want=%d", len(got), len(plaintext))
	}

	// Per-range limit must be enforced against the resolved whole-file size.
	origMaxRange := queryReadyMaxEncryptedOpenRangeBytes
	origMaxTotal := queryReadyMaxEncryptedOpenTotalBytes
	t.Cleanup(func() {
		queryReadyMaxEncryptedOpenRangeBytes = origMaxRange
		queryReadyMaxEncryptedOpenTotalBytes = origMaxTotal
	})

	queryReadyMaxEncryptedOpenRangeBytes = int64(len(sealed)) - 1
	rangeLimitedFn := queryReadyDecryptFileRangeFunc(fc, true)
	if _, handled, err := rangeLimitedFn(assetPath, 0, 0); err == nil || !handled || !strings.Contains(err.Error(), "per-range limit") {
		t.Fatalf("expected per-range limit error for whole-file sentinel, got handled=%t err=%v", handled, err)
	}

	// Cumulative limit must be enforced against the resolved whole-file size.
	queryReadyMaxEncryptedOpenRangeBytes = origMaxRange
	queryReadyMaxEncryptedOpenTotalBytes = int64(len(sealed))
	totalLimitedFn := queryReadyDecryptFileRangeFunc(fc, true)
	if _, handled, err := totalLimitedFn(assetPath, 0, 0); err != nil || !handled {
		t.Fatalf("first whole-file sentinel within cumulative limit failed: handled=%t err=%v", handled, err)
	}
	if _, handled, err := totalLimitedFn(assetPath, 0, 0); err == nil || !handled || !strings.Contains(err.Error(), "cumulative bytes") {
		t.Fatalf("expected cumulative limit error on second whole-file sentinel read, got handled=%t err=%v", handled, err)
	}
}

func TestEncryptedQueryReadyBuildWritesDirectlyWithoutExtraCopyAndEnforcesBudget(t *testing.T) {
	dir := t.TempDir()
	rw, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = rw.Close() }()

	fc := testTCAFrameCipher(t, 198, 0x9a)
	cfg := ColumnStoreConfig{
		Enabled: true,
		AssetManager: &ColumnAssetManagerConfig{
			Kind:              ColumnAssetManagerValueLogShaped,
			Namespace:         "qr_enc_direct",
			IsolatedNamespace: true,
		},
	}
	payload := bytes.Repeat([]byte("encrypted-query-ready-direct-payload-"), 64)
	ref, releasePin, err := writeColumnAssetToFreshSegmentWithCipherBound(
		rw.ColumnAssetRootDir(),
		cfg,
		rw.StableResourceIdentityPinRegistry(),
		payload,
		ColumnAssetKindQueryReadyDelta,
		1,
		1,
		fc,
		true,
	)
	if err != nil {
		t.Fatalf("writeColumnAssetToFreshSegmentWithCipherBound: %v", err)
	}
	defer releasePin()
	if ref.Length != int64(len(payload))+columnAssetEncryptedOverhead {
		t.Fatalf("encrypted ref.Length=%d want %d", ref.Length, int64(len(payload))+columnAssetEncryptedOverhead)
	}

	got, err := readColumnPhysicalAssetFromManagerIntoWithIntegrityAndCipherBound(
		rw.ColumnAssetRootDir(),
		ref,
		nil,
		ColumnAssetReadIntegrityVerify,
		fc,
		true,
	)
	if err != nil {
		t.Fatalf("read back encrypted query-ready segment: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("decrypted direct-written payload mismatch: len=%d want=%d", len(got), len(payload))
	}

	// Verify encrypted build estimate reserves plaintext + ciphertext (2x + overhead)
	// matching the direct seal path (no duplicate columnAssetMemRW copy).
	req := queryReadyBuildRequest{
		Kind: queryReadyBuildDelta,
		Parts: []typedcolumn.QueryReadyBasePartInput{
			{Image: typedcolumn.ColumnPartImage{Bytes: make([]byte, 4096)}},
		},
	}
	plainEst, err := estimateQueryReadyBuildWorkingBytesWithCipher(req, nil)
	if err != nil {
		t.Fatalf("estimateQueryReadyBuildWorkingBytesWithCipher(plain): %v", err)
	}
	encEst, err := estimateQueryReadyBuildWorkingBytesWithCipher(req, fc)
	if err != nil {
		t.Fatalf("estimateQueryReadyBuildWorkingBytesWithCipher(encrypted): %v", err)
	}
	wantEncEst := plainEst + plainEst + columnAssetEncryptedOverhead
	if encEst != wantEncEst {
		t.Fatalf("estimateQueryReadyBuildWorkingBytesWithCipher(encrypted)=%d want %d (2*plain+%d)", encEst, wantEncEst, columnAssetEncryptedOverhead)
	}
}

func TestQueryReadyEncryptedSourceReadReservesDecryptionWorkspaceBeforeAlloc(t *testing.T) {
	fc := testTCAFrameCipher(t, 199, 0x9b)
	const cipherLen int64 = 1024
	plainUpper := cipherLen - columnAssetEncryptedOverhead
	wantPeak := cipherLen + plainUpper

	peak, overflow := queryReadySourcePartReadPeakBytes("", ColumnAssetRef{Length: cipherLen}, fc, true)
	if overflow || peak != wantPeak {
		t.Fatalf("queryReadySourcePartReadPeakBytes(encrypted) = (%d, %t), want (%d, false)", peak, overflow, wantPeak)
	}
	plainPeak, plainOverflow := queryReadySourcePartReadPeakBytes("", ColumnAssetRef{Length: cipherLen}, nil, true)
	if plainOverflow || plainPeak != cipherLen {
		t.Fatalf("queryReadySourcePartReadPeakBytes(plain) = (%d, %t), want (%d, false)", plainPeak, plainOverflow, cipherLen)
	}
	if _, ov := queryReadySourcePartReadPeakBytes("", ColumnAssetRef{Length: (1 << 62) + columnAssetEncryptedOverhead}, fc, true); !ov {
		t.Fatal("expected overflow=true for huge encrypted ref length")
	}

	// Budget strictly between ciphertext length and ciphertext+plaintext peak
	// must fail closed BEFORE buildQueryReadyAutoDeltaChain opens/reads the part.
	budget := cipherLen + plainUpper - 1
	groups := []queryReadyAutoGenGroup{
		{
			generation: 1,
			refs: []columnManifestAssetRefForScan{
				{
					Ref: ColumnAssetRef{
						Kind:       ColumnAssetKindTCS1TypedColumnPart,
						Namespace:  "nonexistent_ns",
						Generation: 1,
						PartID:     1,
						FileID:     1,
						Offset:     0,
						Length:     cipherLen,
					},
					Rows: 1,
				},
			},
		},
	}
	_, _, _, _, _, err := buildQueryReadyAutoDeltaChain(
		context.Background(),
		nil,
		t.TempDir(), // intentionally missing segment file to prove bound rejects BEFORE read
		fc,
		true,
		fc,
		true,
		[32]byte{},
		groups,
		0,
		nil,
		budget,
	)
	var boundErr *QueryReadyColumnPreparationBoundError
	if !errors.As(err, &boundErr) {
		t.Fatalf("expected QueryReadyColumnPreparationBoundError before reading encrypted source part, got %v", err)
	}
	if boundErr.RequiredBytes != wantPeak || boundErr.MaxBytes != budget {
		t.Fatalf("unexpected boundErr=%+v want required=%d max=%d", boundErr, wantPeak, budget)
	}
}

func setupPlaintextQueryReadyTestCollection(t *testing.T) (*backenddb.DB, *CollectionManager, *Collection) {
	t.Helper()
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	rw := openCollectionCommandWALDB(t, dir)
	mgr := NewCollectionManager(rw)
	var colOpts CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format":"json",
		"column_store":{
			"enabled":true,
			"columns":[
				{"name":"grp","path":"grp","value_type":"string","dictionary":true,"owner":"typed_column_part"},
				{"name":"val","path":"val","value_type":"int64","owner":"typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		_ = mgr.Close()
		_ = rw.Close()
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	colOpts.ColumnStore.RetainedPayload = ColumnRetainedPayloadNonColumn
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "qr_stamp_items", Options: colOpts}); err != nil {
		_ = mgr.Close()
		_ = rw.Close()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("qr_stamp_items")
	if err != nil {
		_ = mgr.Close()
		_ = rw.Close()
		t.Fatalf("OpenCollection: %v", err)
	}
	ids := make([][]byte, 16)
	docs := make([][]byte, 16)
	for i := range ids {
		ids[i] = []byte(fmt.Sprintf("k-%03d", i))
		docs[i] = []byte(fmt.Sprintf(`{"grp":"g%d","val":%d}`, i%4, i+1))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		_ = mgr.Close()
		_ = rw.Close()
		t.Fatalf("InsertBatch: %v", err)
	}
	return rw, mgr, col
}

func TestQueryReadyGenerationOpenCacheDoesNotEvictNewerCipherStamp(t *testing.T) {
	if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
		t.Skip("query-ready generation file open requires mmap support")
	}
	rw, mgr, col := setupPlaintextQueryReadyTestCollection(t)
	defer func() {
		_ = mgr.Close()
		_ = rw.Close()
	}()

	// Prepare a plaintext query-ready generation so files remain readable across
	// explicit cipher stamp transitions.
	if _, _, err := col.EnsureQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{}); err != nil {
		t.Fatalf("EnsureQueryReadyColumnGeneration: %v", err)
	}
	col.queryReadyGenerationMu.Lock()
	if col.queryReadyGenerationEntry == nil {
		col.queryReadyGenerationMu.Unlock()
		t.Fatal("missing queryReadyGenerationEntry after EnsureQueryReadyColumnGeneration")
	}
	identity := col.queryReadyGenerationEntry.identity
	openFiles := cloneCollectionQueryReadyGenerationOpenFiles(col.queryReadyGenerationEntry.files)
	col.queryReadyGenerationMu.Unlock()

	// Coordinate Goroutine A (paused right before queryReadyGenerationMu.Lock)
	// against a cipher registration change (stamp A -> stamp B) and Goroutine B
	// opening under stamp B.
	entered := make(chan struct{})
	releaseA := make(chan struct{})
	var hookMu sync.Mutex
	hooked := false
	origHook := queryReadyGenerationBeforeLockHookForTest
	queryReadyGenerationBeforeLockHookForTest = func() {
		hookMu.Lock()
		first := !hooked
		hooked = true
		hookMu.Unlock()
		if first {
			close(entered)
			<-releaseA
		}
	}
	defer func() { queryReadyGenerationBeforeLockHookForTest = origHook }()

	errA := make(chan error, 1)
	go func() {
		lease, openErr := col.openCollectionQueryReadyGenerationForIdentity(identity, openFiles)
		if openErr == nil && lease != nil {
			openErr = lease.Close()
		}
		errA <- openErr
	}()

	<-entered

	// Rotate explicit cipher while Goroutine A is paused before taking the lock.
	fc := testTCAFrameCipher(t, 200, 0x9c)
	RegisterColumnAssetCipher(rw.ColumnAssetRootDir(), fc)
	defer UnregisterColumnAssetCipher(rw.ColumnAssetRootDir())
	stampB := resolveHandleColumnAssetCipherStamp(rw)

	// Goroutine B opens and publishes entryB under stampB.
	leaseB, err := col.openCollectionQueryReadyGenerationForIdentity(identity, openFiles)
	if err != nil {
		close(releaseA)
		t.Fatalf("openCollectionQueryReadyGenerationForIdentity(stampB): %v", err)
	}
	col.queryReadyGenerationMu.Lock()
	entryB := col.queryReadyGenerationEntry
	col.queryReadyGenerationMu.Unlock()
	if entryB == nil || entryB.cipherStamp != stampB {
		_ = leaseB.Close()
		close(releaseA)
		t.Fatalf("expected entryB with stampB=%+v, got %+v", stampB, entryB)
	}

	// Unblock Goroutine A: it must resolve live stampB under lock and hit entryB
	// without evicting or replacing it.
	close(releaseA)
	if aErr := <-errA; aErr != nil {
		_ = leaseB.Close()
		t.Fatalf("Goroutine A openCollectionQueryReadyGenerationForIdentity: %v", aErr)
	}
	if err := leaseB.Close(); err != nil {
		t.Fatalf("leaseB.Close: %v", err)
	}

	col.queryReadyGenerationMu.Lock()
	finalEntry := col.queryReadyGenerationEntry
	col.queryReadyGenerationMu.Unlock()
	if finalEntry != entryB || finalEntry.stale || finalEntry.cipherStamp != stampB {
		t.Fatalf("stale opener replaced newer stampB entry: final=%+v want=%+v", finalEntry, entryB)
	}
}

func TestQueryReadyAutoCacheStaleScanViewDoesNotReplaceNewerCipherStamp(t *testing.T) {
	if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
		t.Skip("query-ready generation file open requires mmap support")
	}
	rw, mgr, col := setupPlaintextQueryReadyTestCollection(t)
	defer func() {
		_ = mgr.Close()
		_ = rw.Close()
	}()

	// Subtest 1: scan view captured under stampA, paused before state.mu.Lock
	// while cipher switches to stampB and Goroutine B populates auto cache.
	t.Run("stale_scan_view_before_lock", func(t *testing.T) {
		fc := testTCAFrameCipher(t, 201, 0x9d)
		RegisterColumnAssetCipher(rw.ColumnAssetRootDir(), fc)
		regActive := true
		defer func() {
			if regActive {
				UnregisterColumnAssetCipher(rw.ColumnAssetRootDir())
			}
		}()

		entered := make(chan struct{})
		releaseA := make(chan struct{})
		var hookMu sync.Mutex
		hooked := false
		origHook := queryReadyAutoBeforeLockHookForTest
		queryReadyAutoBeforeLockHookForTest = func() {
			hookMu.Lock()
			first := !hooked
			hooked = true
			hookMu.Unlock()
			if first {
				close(entered)
				<-releaseA
			}
		}
		defer func() { queryReadyAutoBeforeLockHookForTest = origHook }()

		errA := make(chan error, 1)
		go func() {
			_, _, e := col.EnsureQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{})
			errA <- e
		}()

		<-entered

		// Move policy to stampB (unregistered) and populate auto cache via caller B.
		UnregisterColumnAssetCipher(rw.ColumnAssetRootDir())
		regActive = false
		stampB := resolveHandleColumnAssetCipherStamp(rw)
		if _, _, err := col.EnsureQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{}); err != nil {
			close(releaseA)
			t.Fatalf("caller B EnsureQueryReadyColumnGeneration: %v", err)
		}
		state := queryReadyAutoStateFor(col)
		state.mu.Lock()
		lifetimeB := state.lifetime
		cachedStampB := state.cipherStamp
		state.mu.Unlock()
		if lifetimeB == nil || cachedStampB != stampB {
			close(releaseA)
			t.Fatalf("expected state populated for stampB=%+v, got stamp=%+v lifetime=%v", stampB, cachedStampB, lifetimeB)
		}

		// Resume caller A: it must notice stamp mismatch before building, retry
		// with a fresh scan view, and reuse lifetimeB without replacing it.
		close(releaseA)
		if e := <-errA; e != nil {
			t.Fatalf("caller A EnsureQueryReadyColumnGeneration: %v", e)
		}
		state.mu.Lock()
		finalLifetime := state.lifetime
		finalStamp := state.cipherStamp
		state.mu.Unlock()
		if finalLifetime != lifetimeB || finalStamp != stampB {
			t.Fatalf("stale scan view replaced newer stampB auto cache: got lifetime=%v stamp=%+v, want lifetime=%v stamp=%+v",
				finalLifetime, finalStamp, lifetimeB, stampB)
		}
	})

	// Subtest 2: cipher stamp changes mid-build right before publication.
	t.Run("cipher_change_before_publish_retries_without_publishing_stale", func(t *testing.T) {
		if err := col.CloseQueryReadyColumnGenerationCache(); err != nil {
			t.Fatalf("CloseQueryReadyColumnGenerationCache: %v", err)
		}
		fc := testTCAFrameCipher(t, 202, 0x9e)
		RegisterColumnAssetCipher(rw.ColumnAssetRootDir(), fc)
		regActive := true
		defer func() {
			if regActive {
				UnregisterColumnAssetCipher(rw.ColumnAssetRootDir())
			}
		}()

		var hookOnce sync.Once
		origInstallHook := queryReadyAutoBeforeInstallForTest
		queryReadyAutoBeforeInstallForTest = func() {
			hookOnce.Do(func() {
				UnregisterColumnAssetCipher(rw.ColumnAssetRootDir())
				regActive = false
			})
		}
		defer func() { queryReadyAutoBeforeInstallForTest = origInstallHook }()

		if _, _, err := col.EnsureQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{}); err != nil {
			t.Fatalf("EnsureQueryReadyColumnGeneration across mid-build cipher change: %v", err)
		}
		wantStamp := resolveHandleColumnAssetCipherStamp(rw)
		state := queryReadyAutoStateFor(col)
		state.mu.Lock()
		gotStamp := state.cipherStamp
		gotValid := state.valid
		state.mu.Unlock()
		if !gotValid || gotStamp != wantStamp {
			t.Fatalf("expected published auto state to match post-change stamp=%+v, got valid=%t stamp=%+v", wantStamp, gotValid, gotStamp)
		}
	})

	// Subtest 3: cipher stamp changes AFTER pre-open check and RIGHT BEFORE
	// openCollectionQueryReadyGenerationForIdentityWithPolicy. The opener must
	// validate using the captured read policy, avoid polluting the live cache
	// entry, return errQueryReadyAutoCipherStampChanged, and retry cleanly.
	t.Run("cipher_change_before_open_validates_with_captured_policy_and_retries", func(t *testing.T) {
		if err := col.CloseQueryReadyColumnGenerationCache(); err != nil {
			t.Fatalf("CloseQueryReadyColumnGenerationCache: %v", err)
		}
		fc := testTCAFrameCipher(t, 203, 0x9f)
		RegisterColumnAssetCipher(rw.ColumnAssetRootDir(), fc)
		regActive := true
		defer func() {
			if regActive {
				UnregisterColumnAssetCipher(rw.ColumnAssetRootDir())
			}
		}()

		var hookOnce sync.Once
		origOpenHook := queryReadyAutoBeforeOpenForTest
		queryReadyAutoBeforeOpenForTest = func() {
			hookOnce.Do(func() {
				UnregisterColumnAssetCipher(rw.ColumnAssetRootDir())
				regActive = false
			})
		}
		defer func() { queryReadyAutoBeforeOpenForTest = origOpenHook }()

		if _, _, err := col.EnsureQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{}); err != nil {
			t.Fatalf("EnsureQueryReadyColumnGeneration across pre-open cipher change: %v", err)
		}
		wantStamp := resolveHandleColumnAssetCipherStamp(rw)
		state := queryReadyAutoStateFor(col)
		state.mu.Lock()
		gotStamp := state.cipherStamp
		gotValid := state.valid
		state.mu.Unlock()
		if !gotValid || gotStamp != wantStamp {
			t.Fatalf("expected auto state to retry and publish post-change stamp=%+v, got valid=%t stamp=%+v", wantStamp, gotValid, gotStamp)
		}
		col.queryReadyGenerationMu.Lock()
		openEntry := col.queryReadyGenerationEntry
		col.queryReadyGenerationMu.Unlock()
		if openEntry == nil || openEntry.cipherStamp != wantStamp {
			t.Fatalf("expected open cache entry to carry post-change stamp=%+v, got %+v", wantStamp, openEntry)
		}
	})
}

func TestOnlineBaseQuantizedViewDoesNotEvictNewerStampWithStalePreLockCheck(t *testing.T) {
	rw, mgr, col, _, _ := setupOnlineQuantizedTestCollection(t, false)
	defer func() {
		_ = mgr.Close()
		_ = rw.Close()
	}()

	onlineSnap, _, err := col.onlineVectorSnapshot("embedding_graph")
	if err != nil {
		t.Fatalf("onlineVectorSnapshot: %v", err)
	}
	fcA := testTCAFrameCipher(t, 211, 0xaa)
	fcB := testTCAFrameCipher(t, 212, 0xbb)
	RegisterColumnAssetCipher(rw.ColumnAssetRootDir(), fcA)
	defer UnregisterColumnAssetCipher(rw.ColumnAssetRootDir())

	entered := make(chan struct{})
	releaseA := make(chan struct{})
	var hookMu sync.Mutex
	hooked := false
	origHook := onlineBaseQuantizedBeforeLockHookForTest
	onlineBaseQuantizedBeforeLockHookForTest = func() {
		hookMu.Lock()
		first := !hooked
		hooked = true
		hookMu.Unlock()
		if first {
			close(entered)
			<-releaseA
		}
	}
	defer func() { onlineBaseQuantizedBeforeLockHookForTest = origHook }()

	type res struct {
		v   *onlineBaseQuantizedView
		rel func()
		err error
	}
	resA := make(chan res, 1)
	go func() {
		v, rel, _, _, e := col.acquireOnlineBaseQuantizedView(context.Background(), onlineSnap)
		resA <- res{v: v, rel: rel, err: e}
	}()

	<-entered

	// Switch live handle policy from fcA to fcB and warm st.baseQuantized with vB.
	RegisterColumnAssetCipher(rw.ColumnAssetRootDir(), fcB)
	stampB := resolveHandleColumnAssetCipherStamp(rw)
	vB, relB, _, _, err := col.acquireOnlineBaseQuantizedView(context.Background(), onlineSnap)
	if err != nil {
		close(releaseA)
		t.Fatalf("caller B acquireOnlineBaseQuantizedView: %v", err)
	}
	if vB.cipherStamp != stampB {
		relB()
		close(releaseA)
		t.Fatalf("expected vB stamp=%+v, got %+v", stampB, vB.cipherStamp)
	}

	// Resume caller A: it must resolve wantStamp under baseQuantizedMu, see stampB,
	// and reuse vB directly without evicting or closing vB.
	close(releaseA)
	gotA := <-resA
	if gotA.err != nil {
		relB()
		t.Fatalf("caller A acquireOnlineBaseQuantizedView: %v", gotA.err)
	}
	if gotA.v != vB {
		gotA.rel()
		relB()
		t.Fatalf("delayed caller A evicted/replaced newer vB: got=%v want=%v", gotA.v, vB)
	}
	gotA.rel()
	relB()

	vB.mu.RLock()
	closedB := vB.closed
	vB.mu.RUnlock()
	if closedB {
		t.Fatal("newer vB must remain open and cached")
	}
}

func TestQueryReadyAutoDeltaChainUsesCapturedWritePolicyAcrossLiveChange(t *testing.T) {
	rw, mgr, col := setupPlaintextQueryReadyTestCollection(t)
	defer func() {
		_ = mgr.Close()
		_ = rw.Close()
	}()

	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(context.Background(), columnManifestScanNoSidecars())
	if err != nil {
		t.Fatalf("prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars: %v", err)
	}
	defer closeView()

	if len(view.TypedColumnPartRefs) == 0 {
		t.Fatal("expected at least 1 typed-column part ref")
	}
	identity, ok := columnStoreCacheIdentity(view.Catalog, view.SystemRoot, view.CommitSeq)
	if !ok {
		t.Fatal("columnStoreCacheIdentity returned !ok")
	}
	key, ok := collectionQueryReadyGenerationOpenKey(identity)
	if !ok {
		t.Fatal("collectionQueryReadyGenerationOpenKey returned !ok")
	}
	groups := groupQueryReadyAutoRefsByGeneration(view.TypedColumnPartRefs)
	coordinator, err := newQueryReadyBuildCoordinator(col, queryReadyBuildLimits{
		MaxWorkers:       1,
		MaxInFlightBytes: defaultQueryReadyColumnPreparationInFlightBytes,
	})
	if err != nil {
		t.Fatalf("newQueryReadyBuildCoordinator: %v", err)
	}
	fc := testTCAFrameCipher(t, 213, 0xcc)

	// 1. Live policy is encrypted (fc), but caller captured plaintext
	// (writeCipher=nil, writeCipherBound=true): delta output MUST be plaintext.
	RegisterColumnAssetCipher(rw.ColumnAssetRootDir(), fc)
	assetsPlain, filesPlain, _, _, _, err := buildQueryReadyAutoDeltaChain(
		context.Background(),
		coordinator,
		view.ColumnAssetRootDir,
		nil,
		true,
		nil,
		true,
		key.Identity.SchemaHash,
		groups,
		0,
		nil,
		0,
	)
	UnregisterColumnAssetCipher(rw.ColumnAssetRootDir())
	if err != nil {
		t.Fatalf("buildQueryReadyAutoDeltaChain(captured plaintext): %v", err)
	}
	defer func() {
		for _, a := range assetsPlain {
			_ = a.release()
		}
	}()
	if len(filesPlain) != 1 {
		t.Fatalf("expected 1 plaintext delta file, got %d", len(filesPlain))
	}
	_, encryptedPlain, err := queryReadyDecryptFileRangeFunc(nil, true)(filesPlain[0].Path, filesPlain[0].Offset, filesPlain[0].Length)
	if err != nil {
		t.Fatalf("expected delta written under captured plaintext policy to read without cipher: %v", err)
	}
	if encryptedPlain {
		t.Fatal("captured plaintext write policy unexpectedly wrote encrypted delta asset")
	}

	// 2. Live policy is plaintext (unregistered), but caller captured encrypted
	// (writeCipher=fc, writeCipherBound=true): delta output MUST be encrypted with fc.
	assetsEnc, filesEnc, _, _, _, err := buildQueryReadyAutoDeltaChain(
		context.Background(),
		coordinator,
		view.ColumnAssetRootDir,
		nil,
		true,
		fc,
		true,
		key.Identity.SchemaHash,
		groups,
		0,
		nil,
		0,
	)
	if err != nil {
		t.Fatalf("buildQueryReadyAutoDeltaChain(captured encrypted): %v", err)
	}
	defer func() {
		for _, a := range assetsEnc {
			_ = a.release()
		}
	}()
	if len(filesEnc) != 1 {
		t.Fatalf("expected 1 encrypted delta file, got %d", len(filesEnc))
	}
	if _, encNoKey, err := queryReadyDecryptFileRangeFunc(nil, true)(filesEnc[0].Path, filesEnc[0].Offset, filesEnc[0].Length); !encNoKey || !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("expected delta written under captured encrypted policy to require key ring, got encrypted=%t err=%v", encNoKey, err)
	}
	if plain, encWithKey, err := queryReadyDecryptFileRangeFunc(fc, true)(filesEnc[0].Path, filesEnc[0].Offset, filesEnc[0].Length); err != nil || !encWithKey || len(plain) == 0 {
		t.Fatalf("expected delta written under captured encrypted policy to decrypt with fc, got len=%d encrypted=%t err=%v", len(plain), encWithKey, err)
	}
}

func TestColumnAssetRewriteUsesCapturedWriteModeAcrossPostCopyPolicyChange(t *testing.T) {
	t.Run("plaintext_to_encrypted_survives_cipher_unregister_before_remap", func(t *testing.T) {
		rw, mgr, col := setupPlaintextQueryReadyTestCollection(t)
		defer func() {
			_ = mgr.Close()
			_ = rw.Close()
		}()

		fc := testTCAFrameCipher(t, 221, 0xd1)
		RegisterColumnAssetCipher(rw.ColumnAssetRootDir(), fc)
		regActive := true
		defer func() {
			if regActive {
				UnregisterColumnAssetCipher(rw.ColumnAssetRootDir())
			}
		}()

		// Rewrite plaintext refs into encrypted refs, then unregister the
		// explicit cipher AFTER copy completes and BEFORE manifest remapping.
		// Manifest patching must still use captured wroteEncrypted=true.
		stats, err := col.columnAssetRewriteWithOptions(context.Background(), columnAssetRewriteOptions{
			ColumnAssetRewriteOptions: ColumnAssetRewriteOptions{ForceRewriteAll: true},
			afterPrePublishHookForTest: func() error {
				UnregisterColumnAssetCipher(rw.ColumnAssetRootDir())
				regActive = false
				return nil
			},
		})
		if err != nil {
			t.Fatalf("columnAssetRewriteWithOptions(plaintext->encrypted with post-copy unregister): %v", err)
		}
		if stats.RefsRemapped == 0 || len(stats.RemappedRefs) == 0 {
			t.Fatalf("expected remapped refs, got %+v", stats)
		}
		for i, newRef := range stats.RemappedRefs {
			oldRef := stats.SupersededRefs[i]
			if newRef.Length != oldRef.Length+columnAssetEncryptedOverhead {
				t.Fatalf("ref[%d] expected encrypted length %d, got %d", i, oldRef.Length+columnAssetEncryptedOverhead, newRef.Length)
			}
			if !columnAssetIsEncryptedOnDisk(rw.ColumnAssetRootDir(), newRef) {
				t.Fatalf("ref[%d] expected encrypted asset on disk: %+v", i, newRef)
			}
		}
	})

	t.Run("plaintext_to_plaintext_survives_cipher_register_before_remap", func(t *testing.T) {
		rw, mgr, col := setupPlaintextQueryReadyTestCollection(t)
		defer func() {
			_ = mgr.Close()
			_ = rw.Close()
		}()

		fc := testTCAFrameCipher(t, 222, 0xd2)
		regActive := false
		defer func() {
			if regActive {
				UnregisterColumnAssetCipher(rw.ColumnAssetRootDir())
			}
		}()

		// Rewrite plaintext refs into plaintext refs, then register an explicit
		// cipher AFTER copy completes and BEFORE manifest remapping. Manifest
		// patching must still use captured wroteEncrypted=false.
		stats, err := col.columnAssetRewriteWithOptions(context.Background(), columnAssetRewriteOptions{
			ColumnAssetRewriteOptions: ColumnAssetRewriteOptions{ForceRewriteAll: true},
			afterPrePublishHookForTest: func() error {
				RegisterColumnAssetCipher(rw.ColumnAssetRootDir(), fc)
				regActive = true
				return nil
			},
		})
		if err != nil {
			t.Fatalf("columnAssetRewriteWithOptions(plaintext->plaintext with post-copy register): %v", err)
		}
		if stats.RefsRemapped == 0 || len(stats.RemappedRefs) == 0 {
			t.Fatalf("expected remapped refs, got %+v", stats)
		}
		for i, newRef := range stats.RemappedRefs {
			oldRef := stats.SupersededRefs[i]
			if newRef.Length != oldRef.Length {
				t.Fatalf("ref[%d] expected plaintext length %d, got %d", i, oldRef.Length, newRef.Length)
			}
			if columnAssetIsEncryptedOnDisk(rw.ColumnAssetRootDir(), newRef) {
				t.Fatalf("ref[%d] expected plaintext asset on disk: %+v", i, newRef)
			}
		}
	})
}

func TestHasPreparedQueryReadyColumnGenerationRespectsCipherStamp(t *testing.T) {
	rw, mgr, col := setupPlaintextQueryReadyTestCollection(t)
	defer func() {
		_ = mgr.Close()
		_ = rw.Close()
	}()

	if col.HasPreparedQueryReadyColumnGeneration() {
		t.Fatal("expected cold collection to report HasPreparedQueryReadyColumnGeneration() == false")
	}

	gen, err := col.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{})
	if err != nil {
		t.Fatalf("PrepareQueryReadyColumnGeneration: %v", err)
	}
	defer func() { _ = gen.Close() }()

	if !col.HasPreparedQueryReadyColumnGeneration() {
		t.Fatal("expected warm collection to report HasPreparedQueryReadyColumnGeneration() == true")
	}

	fc := testTCAFrameCipher(t, 223, 0xd3)
	RegisterColumnAssetCipher(rw.ColumnAssetRootDir(), fc)
	defer UnregisterColumnAssetCipher(rw.ColumnAssetRootDir())

	if col.HasPreparedQueryReadyColumnGeneration() {
		t.Fatal("expected HasPreparedQueryReadyColumnGeneration() == false after cipher policy change")
	}

	// Restoring original cipher policy makes the cached generation warm again.
	UnregisterColumnAssetCipher(rw.ColumnAssetRootDir())
	if !col.HasPreparedQueryReadyColumnGeneration() {
		t.Fatal("expected HasPreparedQueryReadyColumnGeneration() == true after restoring matching cipher policy")
	}
}

func TestOnlineBaseQuantizedViewInFlightOpenFencedByCacheInvalidation(t *testing.T) {
	rw, mgr, col, _, _ := setupOnlineQuantizedTestCollection(t, false)
	defer func() {
		_ = mgr.Close()
		_ = rw.Close()
	}()

	onlineSnap, _, err := col.onlineVectorSnapshot("embedding_graph")
	if err != nil {
		t.Fatalf("onlineVectorSnapshot: %v", err)
	}
	cs := col.getOnlineVectorCollectionState()
	st := cs.getOrCreate(onlineSnap.def)

	paused := make(chan struct{})
	resume := make(chan struct{})
	var hookMu sync.Mutex
	hooked := false
	origHook := onlineBaseQuantizedBeforePublishHookForTest
	onlineBaseQuantizedBeforePublishHookForTest = func() {
		hookMu.Lock()
		first := !hooked
		hooked = true
		hookMu.Unlock()
		if first {
			close(paused)
			<-resume
		}
	}
	t.Cleanup(func() { onlineBaseQuantizedBeforePublishHookForTest = origHook })

	type res struct {
		v   *onlineBaseQuantizedView
		rel func()
		err error
	}
	done := make(chan res, 1)
	go func() {
		v, rel, _, _, e := col.acquireOnlineBaseQuantizedView(context.Background(), onlineSnap)
		done <- res{v: v, rel: rel, err: e}
	}()

	<-paused

	// Invalidate prepared search cache while the in-flight open is paused
	// right before publication.
	if err := col.CloseVectorIndexPreparedSearchCache(); err != nil {
		close(resume)
		t.Fatalf("CloseVectorIndexPreparedSearchCache: %v", err)
	}

	close(resume)
	got := <-done
	if got.err != nil {
		t.Fatalf("acquireOnlineBaseQuantizedView: %v", got.err)
	}
	if got.v == nil || got.rel == nil {
		t.Fatalf("expected non-nil view and release callback, got v=%v relNil=%t", got.v, got.rel == nil)
	}

	// The fenced open MUST NOT have repopulated st.baseQuantized.
	st.baseQuantizedMu.Lock()
	cached := st.baseQuantized
	st.baseQuantizedMu.Unlock()
	if cached != nil {
		got.rel()
		t.Fatalf("expected st.baseQuantized to remain nil after cache invalidation, got %v", cached)
	}

	// View remains usable until the caller invokes release, and closes immediately on release.
	got.v.mu.RLock()
	closedBefore := got.v.closed
	got.v.mu.RUnlock()
	if closedBefore {
		t.Fatal("expected uncached view to stay open until caller releases it")
	}
	got.rel()

	got.v.mu.RLock()
	closedAfter := got.v.closed
	got.v.mu.RUnlock()
	if !closedAfter {
		t.Fatal("expected uncached fenced view to close on release")
	}
}

func TestOnlineBaseQuantizedViewRetirementCapBoundsAsyncRetirementsAndHonorsContext(t *testing.T) {
	rw, mgr, col, _, _ := setupOnlineQuantizedTestCollection(t, false)
	defer func() {
		_ = mgr.Close()
		_ = rw.Close()
	}()

	origCap := maxPendingOnlineBaseQuantizedRetirements
	maxPendingOnlineBaseQuantizedRetirements = 1
	t.Cleanup(func() { maxPendingOnlineBaseQuantizedRetirements = origCap })

	onlineSnap, _, err := col.onlineVectorSnapshot("embedding_graph")
	if err != nil {
		t.Fatalf("onlineVectorSnapshot: %v", err)
	}
	cs := col.getOnlineVectorCollectionState()
	st := cs.getOrCreate(onlineSnap.def)

	fcA := testTCAFrameCipher(t, 224, 0xd4)
	fcB := testTCAFrameCipher(t, 225, 0xd5)
	fcC := testTCAFrameCipher(t, 226, 0xd6)
	RegisterColumnAssetCipher(rw.ColumnAssetRootDir(), fcA)
	defer UnregisterColumnAssetCipher(rw.ColumnAssetRootDir())

	// 1. Warm v1 under fcA and keep its reader RLock pinned so async retirement blocks.
	v1, rel1, _, _, err := col.acquireOnlineBaseQuantizedView(context.Background(), onlineSnap)
	if err != nil {
		t.Fatalf("acquire v1 (fcA): %v", err)
	}
	rel1Released := false
	release1 := func() {
		if !rel1Released {
			rel1Released = true
			rel1()
		}
	}
	defer release1()

	// 2. Switch to fcB and acquire v2: v1 enters async retirement (1/1 cap used).
	RegisterColumnAssetCipher(rw.ColumnAssetRootDir(), fcB)
	v2, rel2, _, _, err := col.acquireOnlineBaseQuantizedView(context.Background(), onlineSnap)
	if err != nil {
		t.Fatalf("acquire v2 (fcB): %v", err)
	}
	defer rel2()
	if v2 == v1 {
		t.Fatal("expected distinct v2 after cipher switch A->B")
	}

	cs.baseQuantizedRetireMu.Lock()
	pendingAfterB := len(st.baseQuantizedRetiring)
	cs.baseQuantizedRetireMu.Unlock()
	if pendingAfterB != 1 {
		t.Fatalf("expected 1 pending retirement for v1 while pinned, got %d", pendingAfterB)
	}

	// 3. Switch to fcC while v1's retirement is still pinned at cap=1:
	// acquireOnlineBaseQuantizedView with a short deadline MUST wait on the cap,
	// keep pending retirements <= 1, NOT reuse stale v2, and return DeadlineExceeded.
	RegisterColumnAssetCipher(rw.ColumnAssetRootDir(), fcC)
	stampC := resolveHandleColumnAssetCipherStamp(rw)
	ctxShort, cancelShort := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancelShort()
	if vTimeout, relTimeout, _, _, err := col.acquireOnlineBaseQuantizedView(ctxShort, onlineSnap); !errors.Is(err, context.DeadlineExceeded) {
		if relTimeout != nil {
			relTimeout()
		}
		t.Fatalf("expected context.DeadlineExceeded at retirement cap, got v=%v err=%v", vTimeout, err)
	}

	cs.baseQuantizedRetireMu.Lock()
	pendingAtCap := len(st.baseQuantizedRetiring)
	cs.baseQuantizedRetireMu.Unlock()
	if pendingAtCap > 1 {
		t.Fatalf("pending retirements exceeded cap=1: got %d", pendingAtCap)
	}

	// 4. Release v1's RLock so its async retirement completes; acquiring under fcC now succeeds!
	release1()
	v3, rel3, _, _, err := col.acquireOnlineBaseQuantizedView(context.Background(), onlineSnap)
	if err != nil {
		t.Fatalf("acquire v3 (fcC) after releasing v1 pin: %v", err)
	}
	defer rel3()
	if v3 == v2 || v3.cipherStamp != stampC {
		t.Fatalf("expected fresh v3 with stampC=%+v, got v3=%v stamp=%+v", stampC, v3, v3.cipherStamp)
	}
}

func TestOnlineBaseQuantizedViewEvictionIsAsyncAndTrackedByDrain(t *testing.T) {
	rw, mgr, col, _, _ := setupOnlineQuantizedTestCollection(t, false)
	defer func() {
		_ = mgr.Close()
		_ = rw.Close()
	}()

	onlineSnap, _, err := col.onlineVectorSnapshot("embedding_graph")
	if err != nil {
		t.Fatalf("onlineVectorSnapshot: %v", err)
	}
	cs := col.getOnlineVectorCollectionState()
	st := cs.getOrCreate(onlineSnap.def)

	// Acquire v1 and hold a second reader RLock so close() blocks until released.
	v1, rel1, _, _, err := col.acquireOnlineBaseQuantizedView(context.Background(), onlineSnap)
	if err != nil {
		t.Fatalf("acquire v1: %v", err)
	}
	rel1Released := false
	release1 := func() {
		if !rel1Released {
			rel1Released = true
			rel1()
		}
	}
	defer release1()

	// Evicting v1 while another reader holds RLock MUST return promptly without
	// blocking on v1.close().
	evictDone := make(chan struct{})
	go func() {
		col.evictOnlineBaseQuantizedView("embedding_graph", v1)
		close(evictDone)
	}()
	select {
	case <-evictDone:
	case <-time.After(500 * time.Millisecond):
		release1()
		t.Fatal("evictOnlineBaseQuantizedView blocked on pinned reader instead of retiring asynchronously")
	}

	st.baseQuantizedMu.Lock()
	cached := st.baseQuantized
	st.baseQuantizedMu.Unlock()
	if cached != nil {
		t.Fatalf("expected st.baseQuantized == nil after eviction, got %v", cached)
	}

	// closeBaseQuantizedViews() MUST still wait until the async retirement finishes.
	drainDone := make(chan struct{})
	go func() {
		_ = cs.closeBaseQuantizedViews()
		close(drainDone)
	}()
	select {
	case <-drainDone:
		t.Fatal("closeBaseQuantizedViews returned while evicted view was still pinned")
	case <-time.After(60 * time.Millisecond):
	}

	release1()
	select {
	case <-drainDone:
	case <-time.After(2 * time.Second):
		t.Fatal("closeBaseQuantizedViews did not finish after pinned reader released")
	}
}

func TestOnlineBaseQuantizedViewColdOpenEnforcesRetirementCapAfterEviction(t *testing.T) {
	rw, mgr, col, _, _ := setupOnlineQuantizedTestCollection(t, false)
	defer func() {
		_ = mgr.Close()
		_ = rw.Close()
	}()

	origCap := maxPendingOnlineBaseQuantizedRetirements
	maxPendingOnlineBaseQuantizedRetirements = 1
	t.Cleanup(func() { maxPendingOnlineBaseQuantizedRetirements = origCap })

	onlineSnap, _, err := col.onlineVectorSnapshot("embedding_graph")
	if err != nil {
		t.Fatalf("onlineVectorSnapshot: %v", err)
	}
	cs := col.getOnlineVectorCollectionState()
	st := cs.getOrCreate(onlineSnap.def)

	// 1. Warm v1, keep reader RLock pinned, and evict it asynchronously so
	// st.baseQuantized == nil while 1/1 retirement slot is occupied.
	v1, rel1, _, _, err := col.acquireOnlineBaseQuantizedView(context.Background(), onlineSnap)
	if err != nil {
		t.Fatalf("acquire v1: %v", err)
	}
	rel1Released := false
	release1 := func() {
		if !rel1Released {
			rel1Released = true
			rel1()
		}
	}
	defer release1()

	col.evictOnlineBaseQuantizedView("embedding_graph", v1)

	st.baseQuantizedMu.Lock()
	slotAfterEvict := st.baseQuantized
	st.baseQuantizedMu.Unlock()
	if slotAfterEvict != nil {
		t.Fatalf("expected empty slot after eviction, got %v", slotAfterEvict)
	}

	// 2. A cold open against the empty slot MUST respect the cap and return
	// context.DeadlineExceeded without populating st.baseQuantized.
	ctxShort, cancelShort := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancelShort()
	if vBlocked, relBlocked, _, _, err := col.acquireOnlineBaseQuantizedView(ctxShort, onlineSnap); !errors.Is(err, context.DeadlineExceeded) {
		if relBlocked != nil {
			relBlocked()
		}
		t.Fatalf("expected cold open to block at retirement cap=1, got v=%v err=%v", vBlocked, err)
	}
	st.baseQuantizedMu.Lock()
	slotAfterBlocked := st.baseQuantized
	st.baseQuantizedMu.Unlock()
	if slotAfterBlocked != nil {
		t.Fatalf("expected st.baseQuantized to remain nil after capped cold open, got %v", slotAfterBlocked)
	}

	// 3. Release v1's pin -> cold open now succeeds and caches v2.
	release1()
	v2, rel2, _, _, err := col.acquireOnlineBaseQuantizedView(context.Background(), onlineSnap)
	if err != nil {
		t.Fatalf("acquire v2 after releasing eviction pin: %v", err)
	}
	rel2Released := false
	release2 := func() {
		if !rel2Released {
			rel2Released = true
			rel2()
		}
	}
	defer release2()

	// 4. Verify a rotation that consumes the last slot (limit=1, len=0 -> detach
	// v2 so len=1) still admits its own replacement v3 while v2 stays pinned!
	fcRot := testTCAFrameCipher(t, 227, 0xd7)
	RegisterColumnAssetCipher(rw.ColumnAssetRootDir(), fcRot)
	defer UnregisterColumnAssetCipher(rw.ColumnAssetRootDir())
	stampRot := resolveHandleColumnAssetCipherStamp(rw)

	v3, rel3, _, _, err := col.acquireOnlineBaseQuantizedView(context.Background(), onlineSnap)
	if err != nil {
		t.Fatalf("acquire v3 (rotation consuming last slot): %v", err)
	}
	defer rel3()
	if v3 == v2 || v3.cipherStamp != stampRot {
		t.Fatalf("expected rotation replacement v3 with stampRot=%+v, got v3=%v stamp=%+v", stampRot, v3, v3.cipherStamp)
	}
	cs.baseQuantizedRetireMu.Lock()
	pending := len(st.baseQuantizedRetiring)
	cs.baseQuantizedRetireMu.Unlock()
	if pending != 1 {
		t.Fatalf("expected exactly 1 pending retirement (v2) while pinned, got %d", pending)
	}
}

func TestOnlineBaseQuantizedViewRetirementCapWakesOnAnyCompletedSlot(t *testing.T) {
	for _, releaseOrder := range []string{"release_first", "release_second"} {
		t.Run(releaseOrder, func(t *testing.T) {
			rw, mgr, col, _, _ := setupOnlineQuantizedTestCollection(t, false)
			defer func() {
				_ = mgr.Close()
				_ = rw.Close()
			}()

			origCap := maxPendingOnlineBaseQuantizedRetirements
			maxPendingOnlineBaseQuantizedRetirements = 2
			t.Cleanup(func() { maxPendingOnlineBaseQuantizedRetirements = origCap })

			onlineSnap, _, err := col.onlineVectorSnapshot("embedding_graph")
			if err != nil {
				t.Fatalf("onlineVectorSnapshot: %v", err)
			}
			cs := col.getOnlineVectorCollectionState()
			st := cs.getOrCreate(onlineSnap.def)

			fcA := testTCAFrameCipher(t, 228, 0xd8)
			fcB := testTCAFrameCipher(t, 229, 0xd9)
			fcC := testTCAFrameCipher(t, 230, 0xda)
			RegisterColumnAssetCipher(rw.ColumnAssetRootDir(), fcA)
			defer UnregisterColumnAssetCipher(rw.ColumnAssetRootDir())

			// Pin r1 (slot 1/2) via async eviction.
			r1, rel1, _, _, err := col.acquireOnlineBaseQuantizedView(context.Background(), onlineSnap)
			if err != nil {
				t.Fatalf("acquire r1: %v", err)
			}
			rel1Done := false
			release1 := func() {
				if !rel1Done {
					rel1Done = true
					rel1()
				}
			}
			defer release1()
			col.evictOnlineBaseQuantizedView("embedding_graph", r1)

			// Pin r2 (slot 2/2) via async eviction under fcB.
			RegisterColumnAssetCipher(rw.ColumnAssetRootDir(), fcB)
			r2, rel2, _, _, err := col.acquireOnlineBaseQuantizedView(context.Background(), onlineSnap)
			if err != nil {
				t.Fatalf("acquire r2: %v", err)
			}
			rel2Done := false
			release2 := func() {
				if !rel2Done {
					rel2Done = true
					rel2()
				}
			}
			defer release2()
			col.evictOnlineBaseQuantizedView("embedding_graph", r2)

			cs.baseQuantizedRetireMu.Lock()
			pendingBefore := len(st.baseQuantizedRetiring)
			cs.baseQuantizedRetireMu.Unlock()
			if pendingBefore != 2 {
				t.Fatalf("expected 2 pinned retirements, got %d", pendingBefore)
			}

			// Start waiter under fcC with a bounded timeout; keep one retirement
			// pinned permanently during the wait and release ONLY the other.
			RegisterColumnAssetCipher(rw.ColumnAssetRootDir(), fcC)
			stampC := resolveHandleColumnAssetCipherStamp(rw)
			ctxWait, cancelWait := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancelWait()

			type res struct {
				v   *onlineBaseQuantizedView
				rel func()
				err error
			}
			waiterCh := make(chan res, 1)
			go func() {
				v, rel, _, _, e := col.acquireOnlineBaseQuantizedView(ctxWait, onlineSnap)
				waiterCh <- res{v: v, rel: rel, err: e}
			}()

			// Wait until the waiter has registered on st.baseQuantizedRetireNotify.
			deadline := time.Now().Add(500 * time.Millisecond)
			for {
				cs.baseQuantizedRetireMu.Lock()
				hasNotify := st.baseQuantizedRetireNotify != nil
				cs.baseQuantizedRetireMu.Unlock()
				if hasNotify {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("waiter did not park on baseQuantizedRetireNotify")
				}
				time.Sleep(5 * time.Millisecond)
			}

			if releaseOrder == "release_first" {
				release1()
			} else {
				release2()
			}

			got := <-waiterCh
			if got.err != nil {
				if got.rel != nil {
					got.rel()
				}
				t.Fatalf("waiter failed to wake when single retirement slot freed (%s): %v", releaseOrder, got.err)
			}
			defer got.rel()
			if got.v == nil || got.v.cipherStamp != stampC {
				t.Fatalf("expected waiter to acquire fresh view under stampC=%+v, got v=%v", stampC, got.v)
			}
			// Verify the other retirement is STILL pinned!
			cs.baseQuantizedRetireMu.Lock()
			stillPending := len(st.baseQuantizedRetiring)
			cs.baseQuantizedRetireMu.Unlock()
			if stillPending != 1 {
				t.Fatalf("expected 1 retirement still pinned while waiter succeeded, got %d", stillPending)
			}
		})
	}
}

func TestPreparedQuantizedReaderPoolGrowthKeepsCapturedCipherPolicy(t *testing.T) {
	rw, mgr, col, _, _ := setupOnlineQuantizedTestCollection(t, true)
	defer func() {
		_ = mgr.Close()
		_ = rw.Close()
	}()
	if _, err := col.RebuildVectorIndex("embedding_graph"); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}

	opts := VectorIndexSearchOptions{
		IndexName:          "embedding_graph",
		Query:              vectorBenchmarkEmbedding(0, 8),
		TopK:               4,
		QueryMode:          VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName: testOnlineDeltaQuantizedIndexName,
	}
	cipher, cipherBound, cipherStamp := resolveHandleColumnAssetCipherWithStamp(rw)
	prepared, _, err := col.openCollectionVectorIndexPreparedQuantizedSearchWithCipher(opts, columnVectorGraphNativeSearchQueryModeQuantizedRerank, cipher, cipherBound, cipherStamp)
	if err != nil {
		t.Fatalf("openCollectionVectorIndexPreparedQuantizedSearchWithCipher: %v", err)
	}
	defer func() { _ = prepared.Close() }()

	prepared.mu.RLock()
	defer prepared.mu.RUnlock()

	// Check out the initial pooled reader so the next checkout forces pool growth.
	reader0, idx0, _, err := prepared.checkoutCollectionVectorIndexPreparedQuantizedReader(opts, columnVectorGraphNativeSearchQueryModeQuantizedRerank)
	if err != nil {
		t.Fatalf("initial checkout: %v", err)
	}
	defer prepared.returnCollectionVectorIndexPreparedQuantizedReader(idx0)
	if reader0 != prepared.primaryQuantizedReader {
		t.Fatalf("expected initial checkout to return primaryQuantizedReader")
	}

	// Remove the live handle cipher registration after acquisition. If pool
	// growth re-resolved the live policy instead of keeping the primary
	// reader's captured cipher policy, opening the encrypted assets would fail.
	UnregisterColumnAssetCipher(rw.ColumnAssetRootDir())

	reader1, idx1, _, err := prepared.checkoutCollectionVectorIndexPreparedQuantizedReader(opts, columnVectorGraphNativeSearchQueryModeQuantizedRerank)
	if err != nil {
		t.Fatalf("pool growth checkout after live cipher change failed: %v", err)
	}
	defer prepared.returnCollectionVectorIndexPreparedQuantizedReader(idx1)
	if idx1 != 1 || reader1 == nil || reader1 == reader0 {
		t.Fatalf("expected newly grown pooled reader at idx=1, got idx=%d reader=%v", idx1, reader1)
	}
	if !reader1.cipherBound || reader1.cipher != reader0.cipher || reader1.cipherStamp != reader0.cipherStamp {
		t.Fatalf("grown reader did not preserve captured cipher policy: got bound=%t cipher=%p stamp=%+v want bound=%t cipher=%p stamp=%+v",
			reader1.cipherBound, reader1.cipher, reader1.cipherStamp,
			reader0.cipherBound, reader0.cipher, reader0.cipherStamp)
	}

	var scratch columnVectorGraphNativeSearchScratch
	results, _, err := reader1.SearchCosine(opts.Query, columnVectorGraphNativeSearchOptions{
		TopK:               opts.TopK,
		QueryMode:          columnVectorGraphNativeSearchQueryModeQuantizedRerank,
		QuantizedIndexName: opts.QuantizedIndexName,
	}, &scratch)
	if err != nil {
		t.Fatalf("SearchCosine on grown pooled reader failed: %v", err)
	}
	if len(results) == 0 {
		t.Fatal("expected non-empty quantized search results from grown pooled reader")
	}
}

func TestNonCapturedPreparedSearchInvalidationTrackedByCloseAndReplacement(t *testing.T) {
	dir := t.TempDir()
	rw, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = rw.Close() }()

	col := &Collection{db: rw}
	slot := collectionVectorIndexPreparedSearchCacheSlot{
		family:             collectionVectorIndexPreparedSearchFamilyQuantized,
		indexName:          "embedding_graph",
		quantizedIndexName: testOnlineDeltaQuantizedIndexName,
	}
	var builds atomic.Int32
	buildFn := func(_ *crypto.FrameCipher, _ bool, _ columnAssetCipherStamp) (*collectionVectorIndexPreparedSearch, VectorIndexSearchResponse, error) {
		builds.Add(1)
		return &collectionVectorIndexPreparedSearch{
			family:                 collectionVectorIndexPreparedSearchFamilyQuantized,
			commitSeq:              1,
			systemRoot:             1,
			searcher:               &VectorIndexSearcher{snapshot: rw.AcquireSnapshot()},
			primaryQuantizedReader: &columnVectorGraphPhysicalRowReader{},
		}, VectorIndexSearchResponse{}, nil
	}

	oldPrepared, _, _, err := col.acquireCollectionVectorIndexPreparedSearchAtIdentityWithPinAndPolicy(
		VectorIndexSearchOptions{IndexName: "embedding_graph"},
		slot,
		buildFn,
		rw,
		1,
		1,
		nativeColumnGraphPreparedIdentity{},
		true,
	)
	if err != nil {
		t.Fatalf("initial buffered search acquire: %v", err)
	}
	pinned := true
	unpin := func() {
		if pinned {
			pinned = false
			oldPrepared.mu.RUnlock()
		}
	}
	defer func() {
		unpin()
		_ = col.CloseVectorIndexPreparedSearchCache()
	}()

	// Trigger exact-object invalidation while an active search holds
	// oldPrepared.mu.RLock(), so invalidation detaches the slot and blocks on Close.
	invDone := make(chan struct{})
	go func() {
		defer close(invDone)
		col.invalidateCollectionVectorIndexPreparedSearch(slot, oldPrepared)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for {
		col.vectorBufferedSearchMu.RLock()
		detached := col.vectorBufferedSearch[slot] == nil
		col.vectorBufferedSearchMu.RUnlock()
		if detached {
			break
		}
		if time.Now().After(deadline) {
			unpin()
			t.Fatal("timed out waiting for invalidation to detach non-captured slot")
		}
		time.Sleep(time.Millisecond)
	}

	// Concurrent CloseVectorIndexPreparedSearchCache MUST wait until the
	// invalidation's Close() completes after the pinned reader releases.
	closeDone := make(chan error, 1)
	go func() {
		closeDone <- col.CloseVectorIndexPreparedSearchCache()
	}()
	select {
	case err := <-closeDone:
		unpin()
		t.Fatalf("CloseVectorIndexPreparedSearchCache returned while invalidated non-captured entry was still pinned (err=%v)", err)
	case <-time.After(60 * time.Millisecond):
	}

	// A replacement acquire on the same slot MUST also wait cancelably for
	// invalidation's retirement instead of starting a replacement build early.
	waitCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, _, _, err := col.acquireCollectionVectorIndexPreparedSearchAtIdentityWithPinAndPolicy(
		VectorIndexSearchOptions{Context: waitCtx, IndexName: "embedding_graph"},
		slot,
		buildFn,
		rw,
		2,
		2,
		nativeColumnGraphPreparedIdentity{},
		false,
	); !errors.Is(err, context.DeadlineExceeded) {
		unpin()
		t.Fatalf("expected replacement build to wait for invalidated non-captured entry retirement, got err=%v", err)
	}
	if builds.Load() != 1 {
		unpin()
		t.Fatalf("replacement build started while invalidated non-captured entry was still closing: builds=%d want 1", builds.Load())
	}

	// Release the pinned reader: invalidation and CloseVectorIndexPreparedSearchCache
	// must both finish cleanly with oldPrepared closed.
	unpin()
	select {
	case <-invDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for invalidateCollectionVectorIndexPreparedSearch to finish")
	}
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("CloseVectorIndexPreparedSearchCache: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for CloseVectorIndexPreparedSearchCache to finish")
	}
	oldPrepared.mu.RLock()
	closed := oldPrepared.closed
	oldPrepared.mu.RUnlock()
	if !closed {
		t.Fatal("expected invalidated non-captured entry to be closed after drain returned")
	}
}

func TestInspectTypedColumnPartMetadataChargesCumulativeSummariesAgainstNativeBudget(t *testing.T) {
	if !ordinaryColumnStableAuthorityEnabled() {
		t.Skip("stable relative namespace unavailable")
	}
	opts := nativeTypedGroupOptions(t.TempDir())
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = owner.Close() }()

	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	cols := make([]ColumnStoreColumn, 8)
	for i := range cols {
		name := fmt.Sprintf("metric_col_%02d", i)
		cols[i] = ColumnStoreColumn{
			Name:      name,
			Path:      name,
			ValueType: ColumnStoreValueInt64,
			Owner:     TypedStorageOwnerColumnPart,
		}
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "native_meta_budget",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				RetainedPayload:         ColumnRetainedPayloadFull,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingJSON,
				Columns:                 cols,
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("native_meta_budget")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const generations = 16
	for g := 0; g < generations; g++ {
		id := []byte(fmt.Sprintf("doc-%03d", g))
		doc := []byte(fmt.Sprintf(
			`{"metric_col_00":%d,"metric_col_01":%d,"metric_col_02":%d,"metric_col_03":%d,"metric_col_04":%d,"metric_col_05":%d,"metric_col_06":%d,"metric_col_07":%d}`,
			g, g+1, g+2, g+3, g+4, g+5, g+6, g+7,
		))
		if _, err := col.InsertBatch([][]byte{id}, [][]byte{doc}); err != nil {
			t.Fatalf("InsertBatch(%d): %v", g, err)
		}
		if err := owner.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint(%d): %v", g, err)
		}
	}

	parts, err := col.InspectTypedColumnPartMetadata(context.Background())
	if err != nil {
		t.Fatalf("InspectTypedColumnPartMetadata(unconstrained): %v", err)
	}
	if len(parts) != generations {
		t.Fatalf("expected %d generations, got %d", generations, len(parts))
	}

	var totalSummaryBytes uint64
	var maxPartBytes uint64
	for _, p := range parts {
		sz, sizeErr := compactedPartMetadataSummaryRetainedBytes(p)
		if sizeErr != nil {
			t.Fatalf("compactedPartMetadataSummaryRetainedBytes: %v", sizeErr)
		}
		totalSummaryBytes += sz
		if p.TypedPartBytes > 0 && uint64(p.TypedPartBytes) > maxPartBytes {
			maxPartBytes = uint64(p.TypedPartBytes)
		}
	}
	if totalSummaryBytes == 0 || maxPartBytes == 0 {
		t.Fatalf("expected non-zero summary and part sizes: summary=%d maxPart=%d", totalSummaryBytes, maxPartBytes)
	}

	// Capture manifestCharge and COWBudget so we can size headroom to allow
	// manifestCharge + 16*maxPartBytes while rejecting cumulative retained summaries.
	read, err := col.nativeJSON.Capture(col.name)
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}
	manifest, ok := read.collection.domains.Get("column/manifest")
	if !ok || manifest.baseRoot == 0 {
		_ = read.Close()
		t.Fatal("missing column/manifest root")
	}
	manifestCharge, err := nativeTypedReadManifestCapacity(read.capture.Snapshot(), manifest.baseRoot, nil)
	if err != nil {
		_ = read.Close()
		t.Fatalf("nativeTypedReadManifestCapacity: %v", err)
	}
	cfg := read.meta.Options.ColumnStore.copy()
	manifestRecords, err := loadColumnManifestRecordsFromRoot(read.capture.Snapshot(), manifest.baseRoot)
	if err != nil {
		_ = read.Close()
		t.Fatalf("loadColumnManifestRecordsFromRoot: %v", err)
	}
	indexWorkspace, err := typedColumnPartMetadataIndexWorkspaceBytes(manifestRecords, cfg)
	if err != nil {
		_ = read.Close()
		t.Fatalf("typedColumnPartMetadataIndexWorkspaceBytes: %v", err)
	}
	budget, ok := read.capture.NativeAllocator().(*memtable.COWBudget)
	if !ok || budget == nil {
		_ = read.Close()
		t.Fatalf("expected *memtable.COWBudget, got %T", read.capture.NativeAllocator())
	}
	captureReserved := budget.Stats().ReservedBytes
	_ = read.Close()

	baseStats := budget.Stats()
	limitBytes := budget.Limits().MaxInFlightBytes
	if limitBytes <= baseStats.ReservedBytes {
		t.Fatalf("unexpected tight baseline budget: limit=%d stats=%+v", limitBytes, baseStats)
	}
	var captureOverhead uint64
	if captureReserved > baseStats.ReservedBytes {
		captureOverhead = captureReserved - baseStats.ReservedBytes
	}
	probeLease, err := budget.AcquireExternal(0)
	if err != nil {
		t.Fatalf("AcquireExternal(0): %v", err)
	}
	leaseOverhead := budget.Stats().ReservedBytes - baseStats.ReservedBytes
	probeLease.Close()

	available := limitBytes - baseStats.ReservedBytes
	partScratch := maxPartBytes * 16
	// Allow capture + lease header + manifest + 16x single-part scratch +
	// index workspace + half of cumulative summaries, using AcquireExternal
	// (exact bytes, no 8 KiB AdmitNativeBytes page rounding) so the budget
	// window is deterministic.
	desiredHeadroom := manifestCharge + partScratch + indexWorkspace + captureOverhead + leaseOverhead + totalSummaryBytes/2
	if available <= desiredHeadroom+leaseOverhead {
		t.Fatalf("insufficient budget headroom for test: available=%d desired=%d leaseOverhead=%d", available, desiredHeadroom, leaseOverhead)
	}
	holdBytes := available - desiredHeadroom - leaseOverhead
	holdLease, err := budget.AcquireExternal(holdBytes)
	if err != nil {
		t.Fatalf("AcquireExternal(%d): %v", holdBytes, err)
	}
	remHeadroom := limitBytes - budget.Stats().ReservedBytes
	minHeadroom := manifestCharge + partScratch + indexWorkspace + captureOverhead + leaseOverhead
	maxHeadroom := minHeadroom + totalSummaryBytes
	if remHeadroom < minHeadroom || remHeadroom >= maxHeadroom {
		holdLease.Close()
		t.Fatalf("expected exact headroom in [%d, %d), got %d", minHeadroom, maxHeadroom, remHeadroom)
	}

	_, err = col.InspectTypedColumnPartMetadata(context.Background())
	holdLease.Close()
	if err == nil {
		t.Fatalf("expected InspectTypedColumnPartMetadata to fail closed when cumulative summaries (%d B) exceed headroom (%d B)", totalSummaryBytes, desiredHeadroom)
	}
	if !strings.Contains(err.Error(), "native typed-column metadata summary reserve") {
		t.Fatalf("expected summary reserve budget error (after manifest+16x part scratch succeeded), got: %v", err)
	}

	// After releasing the hold, inspection succeeds again and leaves zero leaked leases.
	partsAfter, err := col.InspectTypedColumnPartMetadata(context.Background())
	if err != nil || len(partsAfter) != generations {
		t.Fatalf("InspectTypedColumnPartMetadata after releasing hold: len=%d err=%v", len(partsAfter), err)
	}
	afterStats := budget.Stats()
	if afterStats.ExternalLeases != baseStats.ExternalLeases || afterStats.ReservedBytes != baseStats.ReservedBytes {
		t.Fatalf("expected allocator leases/bytes restored: before=%+v after=%+v", baseStats, afterStats)
	}
}

func TestServingGraphReadViewMaterializerUsesCapturedCipherAfterUnregister(t *testing.T) {
	requireTypedGraphPublicServingTest(t)

	meta := typedMinimaCollectionMeta()
	meta.VectorIndexes[0].M = 16
	_, db, col := openTypedMinimaCollectionMeta(t, meta)
	t.Cleanup(func() { _ = db.Close() })

	fc := testTCAFrameCipher(t, 241, 0xe1)
	RegisterColumnAssetCipher(db.ColumnAssetRootDir(), fc)
	t.Cleanup(func() { UnregisterColumnAssetCipher(db.ColumnAssetRootDir()) })

	const n = 8
	ids, retained := make([][]byte, n), make([][]byte, n)
	columns := []TypedColumnBatch{{Name: "embedding"}, {Name: "content"}, {Name: "user"}, {Name: "path"}}
	for i := range n {
		ids[i] = []byte(fmt.Sprintf("srv-%05d", i))
		retained[i] = []byte(fmt.Sprintf(`{"id":%q}`, ids[i]))
		columns[0].Float32Vectors = append(columns[0].Float32Vectors, vectorBenchmarkEmbedding(i, 8))
		columns[1].Strings = append(columns[1].Strings, fmt.Sprintf("encrypted-content-%d", i))
		columns[2].Strings = append(columns[2].Strings, fmt.Sprintf("user-%02d", i))
		columns[3].Strings = append(columns[3].Strings, "source")
	}
	if _, _, err := col.InsertTypedBatchWithStats(ids, retained, columns); err != nil {
		t.Fatalf("InsertTypedBatchWithStats: %v", err)
	}
	if _, err := col.RebuildVectorIndex("embedding_graph"); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}
	if err := col.EnsureColumnGraphServing(context.Background(), "embedding_graph", typedGraphPublicTestOptions()); err != nil {
		t.Fatalf("EnsureColumnGraphServing: %v", err)
	}

	// Capture expected documents while cipher is still registered.
	refView, err := col.OpenCollectionReadView()
	if err != nil {
		t.Fatalf("OpenCollectionReadView(ref): %v", err)
	}
	wantDocs, err := refView.FetchDocumentsByID(ids, DocumentFetchOptions{})
	if err != nil {
		_ = refView.Close()
		t.Fatalf("FetchDocumentsByID(ref): %v", err)
	}
	if err := refView.Close(); err != nil {
		t.Fatalf("refView.Close: %v", err)
	}

	query := VectorIndexSearchOptions{
		IndexName: "embedding_graph",
		Query:     columns[0].Float32Vectors[0],
		TopK:      n,
		EfSearch:  16,
		StatsMode: VectorIndexSearchStatsModeMinimal,
	}

	// Open BOTH a normal serving view (mapped borrow) and a ReadAt-fallback
	// serving view while the cipher is registered, BEFORE fetching documents.
	var bufMapped VectorIndexSearchBuffer
	_, mappedView, err := col.SearchVectorIndexWithBufferReadView(query, &bufMapped)
	if err != nil {
		t.Fatalf("SearchVectorIndexWithBufferReadView(mapped): %v", err)
	}
	defer func() { _ = mappedView.Close() }()

	var bufReadAt VectorIndexSearchBuffer
	_, readAtView, err := col.SearchVectorIndexWithBufferReadView(query, &bufReadAt)
	if err != nil {
		t.Fatalf("SearchVectorIndexWithBufferReadView(readAt): %v", err)
	}
	defer func() { _ = readAtView.Close() }()
	readAtView.forceAssetReadAtFallbackForTest = true

	if mappedView.typedGraphOwner == nil || mappedView.typedGraphOwner.overlay == nil || mappedView.typedGraphOwner.overlay.base == nil || mappedView.typedGraphOwner.overlay.base.reader == nil {
		t.Fatal("expected graph-owned serving read view")
	}
	wantStamp := mappedView.typedGraphOwner.overlay.base.reader.cipherStamp

	// Unregister the explicit handle cipher while both serving views remain open.
	UnregisterColumnAssetCipher(db.ColumnAssetRootDir())

	// 1. Mapped/borrowed serving view must materialize using the serving reader's captured cipher.
	gotMapped, err := mappedView.FetchDocumentsByID(ids, DocumentFetchOptions{})
	if err != nil {
		t.Fatalf("mapped serving view FetchDocumentsByID after cipher unregister failed: %v", err)
	}
	if len(gotMapped.Results) != len(wantDocs.Results) {
		t.Fatalf("mapped serving results len=%d want %d", len(gotMapped.Results), len(wantDocs.Results))
	}
	for i := range wantDocs.Results {
		if !bytes.Equal(gotMapped.Results[i].Document, wantDocs.Results[i].Document) {
			t.Fatalf("mapped doc[%d] mismatch: got=%s want=%s", i, gotMapped.Results[i].Document, wantDocs.Results[i].Document)
		}
	}
	if mappedView.rowAssetCipherStamp != wantStamp || mappedView.typedColumnAssetCipherStamp != wantStamp {
		t.Fatalf("expected mapped serving materializer stamps=%+v, got row=%+v typed=%+v", wantStamp, mappedView.rowAssetCipherStamp, mappedView.typedColumnAssetCipherStamp)
	}

	// 2. ReadAt-fallback serving view must also materialize using the serving reader's captured cipher.
	gotReadAt, err := readAtView.FetchDocumentsByID(ids, DocumentFetchOptions{})
	if err != nil {
		t.Fatalf("ReadAt-fallback serving view FetchDocumentsByID after cipher unregister failed: %v", err)
	}
	if gotReadAt.Stats.AssetReadAtFallbacks == 0 {
		t.Fatalf("expected AssetReadAtFallbacks > 0 on forced ReadAt serving view, got stats=%+v", gotReadAt.Stats)
	}
	if len(gotReadAt.Results) != len(wantDocs.Results) {
		t.Fatalf("readAt serving results len=%d want %d", len(gotReadAt.Results), len(wantDocs.Results))
	}
	for i := range wantDocs.Results {
		if !bytes.Equal(gotReadAt.Results[i].Document, wantDocs.Results[i].Document) {
			t.Fatalf("readAt doc[%d] mismatch: got=%s want=%s", i, gotReadAt.Results[i].Document, wantDocs.Results[i].Document)
		}
	}
	if readAtView.rowAssetCipherStamp != wantStamp || readAtView.typedColumnAssetCipherStamp != wantStamp {
		t.Fatalf("expected readAt serving materializer stamps=%+v, got row=%+v typed=%+v", wantStamp, readAtView.rowAssetCipherStamp, readAtView.typedColumnAssetCipherStamp)
	}

	// 3. A newly opened non-graph-owned read view must still resolve live policy and fail closed.
	plainView, err := col.OpenCollectionReadView()
	if err != nil {
		t.Fatalf("OpenCollectionReadView(plain): %v", err)
	}
	defer func() { _ = plainView.Close() }()
	if _, err := plainView.FetchDocumentsByID(ids, DocumentFetchOptions{}); err == nil {
		t.Fatal("expected non-graph-owned CollectionReadView to fail closed after cipher unregister")
	}
}

func TestSameStampCapturedBaseReplacementRetiresOldKeeperBeforeBuild(t *testing.T) {
	requireTypedGraphPublicServingTest(t)

	meta := typedMinimaCollectionMeta()
	meta.VectorIndexes[0].M = 16
	_, db, col := openTypedMinimaCollectionMeta(t, meta)
	t.Cleanup(func() { _ = db.Close() })

	const n = 8
	ids, retained := make([][]byte, n), make([][]byte, n)
	columns := []TypedColumnBatch{{Name: "embedding"}, {Name: "content"}, {Name: "user"}, {Name: "path"}}
	for i := range n {
		ids[i] = []byte(fmt.Sprintf("same-stamp-%05d", i))
		retained[i] = []byte(fmt.Sprintf(`{"id":%q}`, ids[i]))
		columns[0].Float32Vectors = append(columns[0].Float32Vectors, vectorBenchmarkEmbedding(i, 8))
		columns[1].Strings = append(columns[1].Strings, fmt.Sprintf("content-%d", i))
		columns[2].Strings = append(columns[2].Strings, fmt.Sprintf("user-%02d", i))
		columns[3].Strings = append(columns[3].Strings, "source")
	}
	if _, _, err := col.InsertTypedBatchWithStats(ids, retained, columns); err != nil {
		t.Fatalf("InsertTypedBatchWithStats: %v", err)
	}
	if _, err := col.RebuildVectorIndex("embedding_graph"); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}

	limits := typedGraphOverlapLimits()
	limits.Owners = 1 // strict 1-owner budget
	installTypedGraphServingStateForInternalTest(t, col, "embedding_graph", limits)

	// Warm initial captured-base keeper and pin its read lock to simulate an active borrower.
	oldKeeper, err := col.acquireTypedGraphCapturedBaseCacheWithContext(context.Background(), "embedding_graph", limits)
	if err != nil {
		t.Fatalf("initial acquireTypedGraphCapturedBaseCacheWithContext: %v", err)
	}
	oldKeeper.mu.RLock()
	pinned := true
	unpin := func() {
		if pinned {
			pinned = false
			oldKeeper.mu.RUnlock()
		}
	}
	defer func() {
		unpin()
		_ = col.CloseVectorIndexPreparedSearchCache()
	}()

	// 1. Suffix-only advance under the SAME base and SAME cipher stamp must
	// reuse oldKeeper in place without rebuilding or hitting the 1-owner budget.
	if _, _, err := col.InsertTypedBatchWithStats(
		[][]byte{[]byte("same-stamp-suffix")},
		[][]byte{[]byte(`{"id":"same-stamp-suffix"}`)},
		[]TypedColumnBatch{
			{Name: "embedding", Float32Vectors: [][]float32{vectorBenchmarkEmbedding(n+1, 8)}},
			{Name: "content", Strings: []string{"suffix"}},
			{Name: "user", Strings: []string{"u-suffix"}},
			{Name: "path", Strings: []string{"source"}},
		},
	); err != nil {
		t.Fatalf("InsertTypedBatchWithStats(suffix): %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("db.Checkpoint: %v", err)
	}
	reusedKeeper, err := col.acquireTypedGraphCapturedBaseCacheWithContext(context.Background(), "embedding_graph", limits)
	if err != nil {
		t.Fatalf("suffix-only refresh on 1-owner budget failed: %v", err)
	}
	if reusedKeeper != oldKeeper {
		t.Fatal("expected suffix-only refresh to reuse oldKeeper without rebuilding base")
	}

	// 2. Real base cutover under the SAME cipher stamp (rebuild + install new
	// serving state while oldKeeper remains cached and pinned by borrower):
	// same-stamp miss MUST detach oldKeeper via retirement tracking, wait
	// cancelably (DeadlineExceeded, NOT errTypedGraphOwnerBudget), and succeed
	// cleanly on the 1-owner budget once the borrower releases oldKeeper.
	disableTypedGraphServingPolicyForInternalRebuild(t, col)
	if _, err := col.RebuildVectorIndex("embedding_graph"); err != nil {
		t.Fatalf("RebuildVectorIndex(cutover): %v", err)
	}
	installTypedGraphServingStateForInternalTest(t, col, "embedding_graph", limits)

	shortCtx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = col.acquireTypedGraphCapturedBaseCacheWithContext(shortCtx, "embedding_graph", limits)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded while same-stamp old keeper is retiring, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("same-stamp replacement blocked past ctx deadline (elapsed=%v)", elapsed)
	}

	// Once the borrower releases oldKeeper, replacement succeeds cleanly on the 1-owner budget!
	unpin()
	newKeeper, err := col.acquireTypedGraphCapturedBaseCacheWithContext(context.Background(), "embedding_graph", limits)
	if err != nil {
		t.Fatalf("replacement acquireTypedGraphCapturedBaseCacheWithContext after unpin: %v", err)
	}
	if newKeeper == oldKeeper {
		t.Fatal("expected distinct replacement keeper after base cutover")
	}
	oldKeeper.mu.RLock()
	oldClosed := oldKeeper.closed
	oldKeeper.mu.RUnlock()
	if !oldClosed {
		t.Fatal("expected old same-stamp keeper to be closed after retirement")
	}
}

func TestTypedGraphOwnerBudgetWaitsForAnyRetiringKeeperOnSameAccounting(t *testing.T) {
	requireTypedGraphPublicServingTest(t)

	meta := typedMinimaCollectionMeta()
	meta.VectorIndexes[0].M = 16
	_, db, col := openTypedMinimaCollectionMeta(t, meta)
	t.Cleanup(func() { _ = db.Close() })

	const n = 8
	ids, retained := make([][]byte, n), make([][]byte, n)
	columns := []TypedColumnBatch{{Name: "embedding"}, {Name: "content"}, {Name: "user"}, {Name: "path"}}
	for i := range n {
		ids[i] = []byte(fmt.Sprintf("budget-retire-%05d", i))
		retained[i] = []byte(fmt.Sprintf(`{"id":%q}`, ids[i]))
		columns[0].Float32Vectors = append(columns[0].Float32Vectors, vectorBenchmarkEmbedding(i, 8))
		columns[1].Strings = append(columns[1].Strings, fmt.Sprintf("content-%d", i))
		columns[2].Strings = append(columns[2].Strings, fmt.Sprintf("user-%02d", i))
		columns[3].Strings = append(columns[3].Strings, "source")
	}
	if _, _, err := col.InsertTypedBatchWithStats(ids, retained, columns); err != nil {
		t.Fatalf("InsertTypedBatchWithStats: %v", err)
	}
	if _, err := col.RebuildVectorIndex("embedding_graph"); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}

	limits := typedGraphOverlapLimits()
	limits.Owners = 1 // strict 1-owner budget
	installTypedGraphServingStateForInternalTest(t, col, "embedding_graph", limits)
	coord := col.collectionSchemaCoordinator()
	slot := collectionVectorIndexPreparedSearchCacheSlot{
		family:    collectionVectorIndexPreparedSearchFamilyCapturedBase,
		indexName: "embedding_graph",
	}

	// Warm keeper k1 for base key1 and pin k1.mu.RLock() so its retirement blocks.
	k1, err := col.acquireTypedGraphCapturedBaseCacheWithContext(context.Background(), "embedding_graph", limits)
	if err != nil {
		t.Fatalf("acquire k1: %v", err)
	}
	key1 := capturedBaseKeyWithoutStamp(k1)
	k1.mu.RLock()
	k1Pinned := true
	unpinK1 := func() {
		if k1Pinned {
			k1Pinned = false
			k1.mu.RUnlock()
		}
	}
	defer func() {
		unpinK1()
		_ = col.CloseVectorIndexPreparedSearchCache()
	}()

	// Detach k1 asynchronously via invalidation so k1 is retiring on coord.typedGraphOwners.
	invDone := make(chan struct{})
	go func() {
		defer close(invDone)
		col.invalidateCollectionVectorIndexPreparedSearch(slot, k1)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for {
		coord.typedGraphOwners.retiringKeepersMu.Lock()
		nRetiring := len(coord.typedGraphOwners.retiringKeepers)
		coord.typedGraphOwners.retiringKeepersMu.Unlock()
		if nRetiring > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for k1 retirement registration on coord.typedGraphOwners")
		}
		time.Sleep(time.Millisecond)
	}

	// Fold/rebuild a brand-new base (key2 != key1) while k1 is still retiring!
	if _, _, err := col.InsertTypedBatchWithStats(
		[][]byte{[]byte("budget-retire-fold")},
		[][]byte{[]byte(`{"id":"budget-retire-fold"}`)},
		[]TypedColumnBatch{
			{Name: "embedding", Float32Vectors: [][]float32{vectorBenchmarkEmbedding(n+2, 8)}},
			{Name: "content", Strings: []string{"folded"}},
			{Name: "user", Strings: []string{"u-folded"}},
			{Name: "path", Strings: []string{"source"}},
		},
	); err != nil {
		t.Fatalf("InsertTypedBatchWithStats(fold): %v", err)
	}
	if err := col.foldTypedGraph(context.Background(), limits.Cold, 128, typedGraphFoldTestAssetLimits(), nil); err != nil {
		t.Fatalf("foldTypedGraph: %v", err)
	}
	if state := coord.typedPublication.Load(); state == nil || state.servingBase == nil {
		t.Fatal("expected folded servingBase published")
	} else if key2, keyErr := state.servingBase.servingPreparedSearchKey(col); keyErr != nil || key2.withoutCipherStamp() == key1 {
		t.Fatalf("expected distinct folded base key2 != key1: key1=%+v key2=%+v err=%v", key1, key2, keyErr)
	}

	// 1. Short-deadline warm on key2 and short-deadline read-owner open MUST
	// wait cancelably on k1's retirement (DeadlineExceeded, NOT errTypedGraphOwnerBudget).
	shortCtx1, cancel1 := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel1()
	if _, err := col.acquireTypedGraphCapturedBaseCacheWithContext(shortCtx1, "embedding_graph", limits); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected warm on key2 to wait cancelably for k1 retirement, got %v", err)
	}
	shortCtx2, cancel2 := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel2()
	if owner, err := col.openTypedGraphReadOwnerWithContext(shortCtx2, limits); !errors.Is(err, context.DeadlineExceeded) {
		if owner != nil {
			_ = owner.Close()
		}
		t.Fatalf("expected read-owner open on key2 to wait cancelably for k1 retirement, got %v", err)
	}

	// 2. Concurrent warm on key2 waits for k1's retirement and succeeds once k1 unpins!
	warmDone := make(chan error, 1)
	go func() {
		_, warmErr := col.acquireTypedGraphCapturedBaseCacheWithContext(context.Background(), "embedding_graph", limits)
		warmDone <- warmErr
	}()
	time.Sleep(30 * time.Millisecond)
	unpinK1()
	<-invDone
	if err := <-warmDone; err != nil {
		t.Fatalf("concurrent warm on key2 failed after k1 retired: %v", err)
	}

	// 3. Repeat for read-owner admission: pin k2, start retiring k2, launch a
	// public read-owner open on the same accounting, release k2 -> read-owner succeeds!
	k2, err := col.acquireTypedGraphCapturedBaseCacheWithContext(context.Background(), "embedding_graph", limits)
	if err != nil {
		t.Fatalf("acquire k2: %v", err)
	}
	k2.mu.RLock()
	inv2Done := make(chan struct{})
	go func() {
		defer close(inv2Done)
		col.invalidateCollectionVectorIndexPreparedSearch(slot, k2)
	}()
	deadline2 := time.Now().Add(2 * time.Second)
	for {
		coord.typedGraphOwners.retiringKeepersMu.Lock()
		nRetiring := len(coord.typedGraphOwners.retiringKeepers)
		coord.typedGraphOwners.retiringKeepersMu.Unlock()
		if nRetiring > 0 {
			break
		}
		if time.Now().After(deadline2) {
			k2.mu.RUnlock()
			t.Fatal("timed out waiting for k2 retirement registration")
		}
		time.Sleep(time.Millisecond)
	}

	type ownerRes struct {
		o   *typedGraphReadOwner
		err error
	}
	ownerCh := make(chan ownerRes, 1)
	go func() {
		o, oErr := col.openTypedGraphReadOwnerWithContext(context.Background(), limits)
		ownerCh <- ownerRes{o: o, err: oErr}
	}()
	time.Sleep(30 * time.Millisecond)
	k2.mu.RUnlock()
	<-inv2Done

	gotOwner := <-ownerCh
	if gotOwner.err != nil {
		t.Fatalf("public read-owner open failed after retiring keeper released budget: %v", gotOwner.err)
	}
	if gotOwner.o != nil {
		_ = gotOwner.o.Close()
	}
}

func TestInspectTypedColumnPartMetadataSupportsSourceDirectoryV2(t *testing.T) {
	t.Run("native_v2_source_import", func(t *testing.T) {
		if !ordinaryColumnStableAuthorityEnabled() {
			t.Skip("stable relative namespace unavailable")
		}
		opts := nativeTypedGroupOptions(t.TempDir())
		owner, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("treedb.Open: %v", err)
		}
		defer func() { _ = owner.Close() }()

		backend, err := owner.NativeSemanticBackend()
		if err != nil {
			t.Fatalf("NativeSemanticBackend: %v", err)
		}
		mgr := NewCollectionManager(backend)
		defer func() { _ = mgr.Close() }()

		meta := typedMinimaCollectionMeta()
		meta.Indexes = nil
		meta.TextIndexes = nil
		meta.Options.ColumnStore.Columns = []ColumnStoreColumn{
			{Name: "embedding", Path: "embedding", ValueType: ColumnStoreValueFloat32Vector, Owner: TypedStorageOwnerColumnPart, VectorDims: 8},
			{Name: "content", Path: "content", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerRowAsset},
			{Name: "user", Path: "user", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerRowAsset},
			{Name: "path", Path: "path", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerRowAsset},
		}
		if _, err := mgr.CreateCollection(&meta); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection(meta.Name)
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if col.nativeJSON == nil || col.db != nil {
			t.Fatalf("expected native typed collection, got nativeJSON=%v db=%v", col.nativeJSON != nil, col.db != nil)
		}

		ownership, input := sourceImportFixtureV2(t, col, 2)
		input.DocumentRevisions = []uint64{10, 20}
		ids, retained, columns := sourceImportRowsV2("nv2-a", "nv2-b")
		if _, err := col.ImportVectorPartitionSourceChunkV2(ownership, input, ids, retained, columns); err != nil {
			t.Fatalf("ImportVectorPartitionSourceChunkV2: %v", err)
		}
		if err := owner.Checkpoint(); err != nil {
			t.Fatalf("owner.Checkpoint: %v", err)
		}
		if gotMeta := col.Meta(); gotMeta.Options.ColumnStore == nil || gotMeta.Options.ColumnStore.ActiveManifest == nil || gotMeta.Options.ColumnStore.ActiveManifest.Format != columnSourceDirectoryFormatV2 {
			t.Fatalf("expected active V2 source directory manifest, got %+v", gotMeta.Options.ColumnStore)
		}

		captureBudget := func() memtable.COWStats {
			t.Helper()
			r, capErr := col.nativeJSON.Capture(col.name)
			if capErr != nil {
				t.Fatalf("Capture: %v", capErr)
			}
			stats := r.capture.NativeAllocator().(interface{ Stats() memtable.COWStats }).Stats()
			_ = r.Close()
			return stats
		}
		beforeStats := captureBudget()

		parts, err := col.InspectTypedColumnPartMetadata(context.Background())
		if err != nil {
			t.Fatalf("InspectTypedColumnPartMetadata(native V2): %v", err)
		}
		if len(parts) == 0 {
			t.Fatal("expected at least one V2 part metadata summary")
		}
		totalRows := 0
		codecCount := 0
		for _, p := range parts {
			totalRows += p.Rows
			codecCount += len(p.ColumnCodecs)
		}
		if totalRows != 2 {
			t.Fatalf("expected totalRows=2 from V2 part summaries, got %d (%+v)", totalRows, parts)
		}
		if codecCount == 0 {
			t.Fatalf("expected non-empty typed-column codec metadata from V2 parts, got %+v", parts)
		}
		if afterStats := captureBudget(); afterStats.ExternalLeases != beforeStats.ExternalLeases || afterStats.ReservedBytes != beforeStats.ReservedBytes {
			t.Fatalf("expected native allocator leases/bytes restored: before=%+v after=%+v", beforeStats, afterStats)
		}
	})

	t.Run("non_native_v2_source_import", func(t *testing.T) {
		_, d, c := openTypedMinimaCollection(t)
		defer func() { _ = d.Close() }()

		// Open a separate reader handle BEFORE the first V2 import so its
		// cached c.currentMeta() is stale and has no V2 ActiveManifest.
		staleReader, err := c.manager.OpenCollection(c.Meta().Name)
		if err != nil {
			t.Fatalf("OpenCollection(staleReader): %v", err)
		}

		ownership, input := sourceImportFixtureV2(t, c, 2)
		input.DocumentRevisions = []uint64{1, 2}
		ids, retained, columns := sourceImportRowsV2("v2-a", "v2-b")
		if _, err := c.ImportVectorPartitionSourceChunkV2(ownership, input, ids, retained, columns); err != nil {
			t.Fatalf("ImportVectorPartitionSourceChunkV2: %v", err)
		}
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("d.Checkpoint: %v", err)
		}
		parts, err := c.InspectTypedColumnPartMetadata(context.Background())
		if err != nil {
			t.Fatalf("InspectTypedColumnPartMetadata(non-native V2): %v", err)
		}
		totalRows := 0
		codecCount := 0
		for _, p := range parts {
			totalRows += p.Rows
			codecCount += len(p.ColumnCodecs)
		}
		if totalRows != 2 || codecCount == 0 {
			t.Fatalf("expected rows=2 and non-empty codecs from non-native V2 parts, got rows=%d codecs=%d (%+v)", totalRows, codecCount, parts)
		}

		// The stale handle opened before the V2 import must dispatch from the
		// snapshot catalog rather than its cached meta.
		staleParts, err := staleReader.InspectTypedColumnPartMetadata(context.Background())
		if err != nil {
			t.Fatalf("staleReader.InspectTypedColumnPartMetadata(non-native V2): %v", err)
		}
		staleRows := 0
		staleCodecs := 0
		for _, p := range staleParts {
			staleRows += p.Rows
			staleCodecs += len(p.ColumnCodecs)
		}
		if staleRows != 2 || staleCodecs == 0 {
			t.Fatalf("expected rows=2 and non-empty codecs from stale handle V2 inspection, got rows=%d codecs=%d (%+v)", staleRows, staleCodecs, staleParts)
		}
	})
}

func TestInspectTypedColumnPartMetadataV2ReservesIndexWorkspaceBeforeBuilding(t *testing.T) {
	if !ordinaryColumnStableAuthorityEnabled() {
		t.Skip("stable relative namespace unavailable")
	}
	opts := nativeTypedGroupOptions(t.TempDir())
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = owner.Close() }()

	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	meta := typedMinimaCollectionMeta()
	meta.Indexes = nil
	meta.TextIndexes = nil
	meta.Options.ColumnStore.Columns = []ColumnStoreColumn{
		{Name: "embedding", Path: "embedding", ValueType: ColumnStoreValueFloat32Vector, Owner: TypedStorageOwnerColumnPart, VectorDims: 8},
		{Name: "content", Path: "content", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerRowAsset},
		{Name: "user", Path: "user", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerRowAsset},
		{Name: "path", Path: "path", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerRowAsset},
	}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if col.nativeJSON == nil || col.db != nil {
		t.Fatalf("expected native typed collection, got nativeJSON=%v db=%v", col.nativeJSON != nil, col.db != nil)
	}

	// Use 9 chunks (18 part records) so records slice capacity doubles from 16
	// to 32 during loadTypedColumnPartMetadataRecordsV2.
	const chunks = 9
	ownership, baseInput := sourceImportFixtureV2(t, col, chunks*2)
	for i := range chunks {
		chunkInput := baseInput
		chunkInput.ChunkIndex = uint64(i)
		chunkInput.DocumentRevisions = []uint64{uint64(i*2 + 1), uint64(i*2 + 2)}
		ids, retained, columns := sourceImportRowsV2(
			fmt.Sprintf("nv2-ws-%02d-a", i),
			fmt.Sprintf("nv2-ws-%02d-b", i),
		)
		if _, err := col.ImportVectorPartitionSourceChunkV2(ownership, chunkInput, ids, retained, columns); err != nil {
			t.Fatalf("ImportVectorPartitionSourceChunkV2(%d): %v", i, err)
		}
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatalf("owner.Checkpoint: %v", err)
	}

	// Verify helper accounts for aggregate metadata records even for generations
	// without row entries.
	aggRecordValue := bytes.Repeat([]byte("a"), 512)
	withRowlessAgg, err := typedColumnPartMetadataIndexWorkspaceBytes([]columnManifestRecord{
		{key: append(append([]byte(nil), columnManifestAggregateMetadataRecordPrefixBytes...), []byte("gen-999")...), value: aggRecordValue},
	}, *col.Meta().Options.ColumnStore)
	if err != nil {
		t.Fatalf("typedColumnPartMetadataIndexWorkspaceBytes(rowless agg): %v", err)
	}
	emptyWorkspace, err := typedColumnPartMetadataIndexWorkspaceBytes(nil, *col.Meta().Options.ColumnStore)
	if err != nil {
		t.Fatalf("typedColumnPartMetadataIndexWorkspaceBytes(empty): %v", err)
	}
	if withRowlessAgg <= emptyWorkspace+uint64(len(aggRecordValue)) {
		t.Fatalf("expected rowless aggregate metadata record to charge map+slice+value overhead: with=%d empty=%d", withRowlessAgg, emptyWorkspace)
	}

	read, err := col.nativeJSON.Capture(col.name)
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}
	manifest, ok := read.collection.domains.Get("column/manifest")
	if !ok || manifest.baseRoot == 0 {
		_ = read.Close()
		t.Fatal("missing column/manifest root")
	}
	cfg := read.meta.Options.ColumnStore.copy()
	var (
		v2ManifestCharge uint64
		v2ManifestPeak   uint64
		releaseCalls     int
	)
	records, maxPartBytes, err := loadTypedColumnPartMetadataRecordsV2(
		context.Background(),
		read.capture.Snapshot(),
		manifest.baseRoot,
		read.meta.Name,
		cfg,
		func(n uint64) error {
			if err := nativeTypedCheckedAdd(&v2ManifestCharge, n); err != nil {
				return err
			}
			if v2ManifestCharge > v2ManifestPeak {
				v2ManifestPeak = v2ManifestCharge
			}
			return nil
		},
		func(n uint64) {
			releaseCalls++
			if n >= v2ManifestCharge {
				v2ManifestCharge = 0
			} else {
				v2ManifestCharge -= n
			}
		},
	)
	if err != nil {
		_ = read.Close()
		t.Fatalf("loadTypedColumnPartMetadataRecordsV2: %v", err)
	}
	if releaseCalls == 0 || v2ManifestPeak <= v2ManifestCharge {
		_ = read.Close()
		t.Fatalf("expected V2 records slice doubling to admit peak > steady-state and release old cap: releases=%d peak=%d steady=%d", releaseCalls, v2ManifestPeak, v2ManifestCharge)
	}
	indexWorkspace, err := typedColumnPartMetadataIndexWorkspaceBytes(records, cfg)
	if err != nil {
		_ = read.Close()
		t.Fatalf("typedColumnPartMetadataIndexWorkspaceBytes: %v", err)
	}
	if v2ManifestCharge == 0 || maxPartBytes == 0 || indexWorkspace == 0 {
		_ = read.Close()
		t.Fatalf("expected non-zero V2 charges: manifest=%d maxPart=%d indexWorkspace=%d", v2ManifestCharge, maxPartBytes, indexWorkspace)
	}
	budget, ok := read.capture.NativeAllocator().(*memtable.COWBudget)
	if !ok || budget == nil {
		_ = read.Close()
		t.Fatalf("expected *memtable.COWBudget, got %T", read.capture.NativeAllocator())
	}
	captureReserved := budget.Stats().ReservedBytes
	_ = read.Close()

	baseStats := budget.Stats()
	limitBytes := budget.Limits().MaxInFlightBytes
	var captureOverhead uint64
	if captureReserved > baseStats.ReservedBytes {
		captureOverhead = captureReserved - baseStats.ReservedBytes
	}
	probeLease, err := budget.AcquireExternal(0)
	if err != nil {
		t.Fatalf("AcquireExternal(0): %v", err)
	}
	leaseOverhead := budget.Stats().ReservedBytes - baseStats.ReservedBytes
	probeLease.Close()

	available := limitBytes - baseStats.ReservedBytes
	partScratch := maxPartBytes * 16

	// 1. Verify peak records-slice growth (old + new backing arrays) is
	// enforced: give headroom strictly between v2ManifestCharge and
	// v2ManifestPeak so doubling from cap 16 -> 32 fails closed before
	// allocating the grown slice.
	growthHeadroom := captureOverhead + leaseOverhead + v2ManifestCharge + (v2ManifestPeak-v2ManifestCharge)/2
	if available <= growthHeadroom+leaseOverhead {
		t.Fatalf("insufficient budget headroom for V2 growth test: available=%d desired=%d leaseOverhead=%d", available, growthHeadroom, leaseOverhead)
	}
	growthHold, err := budget.AcquireExternal(available - growthHeadroom - leaseOverhead)
	if err != nil {
		t.Fatalf("AcquireExternal(growth): %v", err)
	}
	_, err = col.InspectTypedColumnPartMetadata(context.Background())
	growthHold.Close()
	if err == nil {
		t.Fatalf("expected InspectTypedColumnPartMetadata(V2) to fail closed on records slice doubling peak (%d B > %d B)", v2ManifestPeak, growthHeadroom-captureOverhead-leaseOverhead)
	}
	if !strings.Contains(err.Error(), "native typed-column metadata V2 manifest reserve") {
		t.Fatalf("expected V2 manifest reserve budget error during slice doubling, got: %v", err)
	}
	if st := budget.Stats(); st.ExternalLeases != baseStats.ExternalLeases || st.ReservedBytes != baseStats.ReservedBytes {
		t.Fatalf("expected zero leaked leases after V2 growth reserve failure: before=%+v after=%+v", baseStats, st)
	}

	// 2. Size exact headroom between (v2Manifest + partScratch) and
	// (v2Manifest + partScratch + indexWorkspace) so V2 manifest (including
	// slice doubling) and part reserves succeed while index workspace reserve
	// fails closed before building generation maps/slices.
	desiredHeadroom := v2ManifestCharge + partScratch + captureOverhead + leaseOverhead + indexWorkspace/2
	if available <= desiredHeadroom+leaseOverhead {
		t.Fatalf("insufficient budget headroom for V2 index workspace test: available=%d desired=%d leaseOverhead=%d", available, desiredHeadroom, leaseOverhead)
	}
	holdBytes := available - desiredHeadroom - leaseOverhead
	holdLease, err := budget.AcquireExternal(holdBytes)
	if err != nil {
		t.Fatalf("AcquireExternal(%d): %v", holdBytes, err)
	}
	remHeadroom := limitBytes - budget.Stats().ReservedBytes
	minHeadroom := v2ManifestCharge + partScratch + captureOverhead + leaseOverhead
	maxHeadroom := minHeadroom + indexWorkspace
	if remHeadroom < minHeadroom || remHeadroom >= maxHeadroom {
		holdLease.Close()
		t.Fatalf("expected exact headroom in [%d, %d), got %d", minHeadroom, maxHeadroom, remHeadroom)
	}

	_, err = col.InspectTypedColumnPartMetadata(context.Background())
	holdLease.Close()
	if err == nil {
		t.Fatalf("expected InspectTypedColumnPartMetadata(V2) to fail closed when indexWorkspace (%d B) exceeds headroom (%d B)", indexWorkspace, remHeadroom)
	}
	if !strings.Contains(err.Error(), "native typed-column metadata index reserve") {
		t.Fatalf("expected index reserve budget error (after V2 manifest + 16x part scratch succeeded), got: %v", err)
	}

	afterFailStats := budget.Stats()
	if afterFailStats.ExternalLeases != baseStats.ExternalLeases || afterFailStats.ReservedBytes != baseStats.ReservedBytes {
		t.Fatalf("expected zero leaked leases after V2 index reserve failure: before=%+v after=%+v", baseStats, afterFailStats)
	}

	parts, err := col.InspectTypedColumnPartMetadata(context.Background())
	if err != nil {
		t.Fatalf("InspectTypedColumnPartMetadata(V2 after releasing hold): %v", err)
	}
	if len(parts) != chunks {
		t.Fatalf("expected %d V2 part generations, got %d", chunks, len(parts))
	}
	totalRows := 0
	for _, p := range parts {
		totalRows += p.Rows
	}
	if totalRows != chunks*2 {
		t.Fatalf("expected %d total V2 rows, got %d", chunks*2, totalRows)
	}
	afterOKStats := budget.Stats()
	if afterOKStats.ExternalLeases != baseStats.ExternalLeases || afterOKStats.ReservedBytes != baseStats.ReservedBytes {
		t.Fatalf("expected zero leaked leases after V2 success: before=%+v after=%+v", baseStats, afterOKStats)
	}
}

func TestCapturedBaseAsyncRetirementPropagatesCloseErrors(t *testing.T) {
	requireTypedGraphPublicServingTest(t)

	setupServing := func(t *testing.T) (*backenddb.DB, *CollectionManager, *Collection, typedGraphReadOwnerLimits) {
		t.Helper()
		meta := typedMinimaCollectionMeta()
		meta.VectorIndexes[0].M = 16
		_, db, col := openTypedMinimaCollectionMeta(t, meta)
		t.Cleanup(func() { _ = db.Close() })

		const n = 8
		ids, retained := make([][]byte, n), make([][]byte, n)
		columns := []TypedColumnBatch{{Name: "embedding"}, {Name: "content"}, {Name: "user"}, {Name: "path"}}
		for i := range n {
			ids[i] = []byte(fmt.Sprintf("retire-err-%05d", i))
			retained[i] = []byte(fmt.Sprintf(`{"id":%q}`, ids[i]))
			columns[0].Float32Vectors = append(columns[0].Float32Vectors, vectorBenchmarkEmbedding(i, 8))
			columns[1].Strings = append(columns[1].Strings, fmt.Sprintf("content-%d", i))
			columns[2].Strings = append(columns[2].Strings, fmt.Sprintf("user-%02d", i))
			columns[3].Strings = append(columns[3].Strings, "source")
		}
		if _, _, err := col.InsertTypedBatchWithStats(ids, retained, columns); err != nil {
			t.Fatalf("InsertTypedBatchWithStats: %v", err)
		}
		if _, err := col.RebuildVectorIndex("embedding_graph"); err != nil {
			t.Fatalf("RebuildVectorIndex: %v", err)
		}
		limits := typedGraphOverlapLimits()
		installTypedGraphServingStateForInternalTest(t, col, "embedding_graph", limits)
		return db, col.manager, col, limits
	}

	t.Run("acquire_replacement_fast_and_delayed_close_error_and_cancel", func(t *testing.T) {
		db, _, col, limits := setupServing(t)
		fcA := testTCAFrameCipher(t, 251, 0xf1)
		fcB := testTCAFrameCipher(t, 252, 0xf2)
		fcC := testTCAFrameCipher(t, 253, 0xf3)
		RegisterColumnAssetCipher(db.ColumnAssetRootDir(), fcA)
		defer UnregisterColumnAssetCipher(db.ColumnAssetRootDir())

		// 1. Fast close error (close completes immediately before or during wait).
		oldFast, err := col.acquireTypedGraphCapturedBaseCacheWithContext(context.Background(), "embedding_graph", limits)
		if err != nil {
			t.Fatalf("acquire oldFast: %v", err)
		}
		injectedFast := errors.New("injected fast keeper close error")
		oldFast.mu.Lock()
		oldFast.closeErrForTest = injectedFast
		oldFast.mu.Unlock()

		RegisterColumnAssetCipher(db.ColumnAssetRootDir(), fcB)
		if _, err := col.acquireTypedGraphCapturedBaseCacheWithContext(context.Background(), "embedding_graph", limits); !errors.Is(err, injectedFast) {
			t.Fatalf("expected fast keeper close error %v propagated from acquire, got %v", injectedFast, err)
		}

		// 2. Delayed close error + cancelable wait on pinned keeper.
		oldDelayed, err := col.acquireTypedGraphCapturedBaseCacheWithContext(context.Background(), "embedding_graph", limits)
		if err != nil {
			t.Fatalf("acquire oldDelayed: %v", err)
		}
		injectedDelayed := errors.New("injected delayed keeper close error")
		oldDelayed.mu.Lock()
		oldDelayed.closeErrForTest = injectedDelayed
		oldDelayed.mu.Unlock()

		oldDelayed.mu.RLock()
		pinned := true
		unpin := func() {
			if pinned {
				pinned = false
				oldDelayed.mu.RUnlock()
			}
		}
		defer unpin()

		RegisterColumnAssetCipher(db.ColumnAssetRootDir(), fcC)
		// Cancelable wait while close is blocked on reader RLock.
		shortCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		if _, err := col.acquireTypedGraphCapturedBaseCacheWithContext(shortCtx, "embedding_graph", limits); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded while delayed close is pinned, got %v", err)
		}

		// Uncanceled waiter observes the delayed Close() error once reader unpins.
		resCh := make(chan error, 1)
		go func() {
			_, e := col.acquireTypedGraphCapturedBaseCacheWithContext(context.Background(), "embedding_graph", limits)
			resCh <- e
		}()
		time.Sleep(25 * time.Millisecond)
		unpin()
		if err := <-resCh; !errors.Is(err, injectedDelayed) {
			// Note: the first canceled caller already detached oldDelayed into
			// async retirement; verify the close error was propagated cleanly via
			// waitCapturedBaseClosingContext (and wait until done).
			t.Fatalf("expected delayed keeper close error %v propagated, got %v", injectedDelayed, err)
		}
	})

	t.Run("retire_stale_sibling_keeper_propagates_close_error_and_honors_cancel", func(t *testing.T) {
		db, mgr, col1, limits := setupServing(t)
		col2, err := mgr.OpenCollection("minima")
		if err != nil {
			t.Fatalf("OpenCollection(sibling): %v", err)
		}
		fcA := testTCAFrameCipher(t, 254, 0xf4)
		fcB := testTCAFrameCipher(t, 255, 0xf5)
		RegisterColumnAssetCipher(db.ColumnAssetRootDir(), fcA)
		defer UnregisterColumnAssetCipher(db.ColumnAssetRootDir())

		sibKeeper, err := col2.acquireTypedGraphCapturedBaseCacheWithContext(context.Background(), "embedding_graph", limits)
		if err != nil {
			t.Fatalf("acquire sibKeeper: %v", err)
		}
		injectedSibErr := errors.New("injected sibling keeper close error")
		sibKeeper.mu.Lock()
		sibKeeper.closeErrForTest = injectedSibErr
		sibKeeper.mu.Unlock()

		// Pin sibKeeper so retireTypedGraphStaleCipherKeepers must wait cancelably first.
		sibKeeper.mu.RLock()
		pinned := true
		unpin := func() {
			if pinned {
				pinned = false
				sibKeeper.mu.RUnlock()
			}
		}
		defer unpin()

		RegisterColumnAssetCipher(db.ColumnAssetRootDir(), fcB)
		targetKey := capturedBaseKeyWithoutStamp(sibKeeper)
		targetKey.cipherStamp = resolveHandleColumnAssetCipherStamp(db)

		shortCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		if err := col1.retireTypedGraphStaleCipherKeepers(shortCtx, targetKey); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded while sibling keeper is pinned, got %v", err)
		}

		// Second waiter joins the in-flight retirement on col2 and observes injectedSibErr once unpinned.
		retireCh := make(chan error, 1)
		go func() {
			retireCh <- col1.retireTypedGraphStaleCipherKeepers(context.Background(), targetKey)
		}()
		time.Sleep(25 * time.Millisecond)
		unpin()
		if err := <-retireCh; !errors.Is(err, injectedSibErr) {
			t.Fatalf("expected sibling keeper close error %v propagated from retireTypedGraphStaleCipherKeepers, got %v", injectedSibErr, err)
		}

		// Also verify EnsureColumnGraphServing / acquire propagates sibling close error
		// when retirement runs synchronously inside it without a prior canceled waiter.
		fcC := testTCAFrameCipher(t, 256, 0xf6)
		sibKeeper2, err := col2.acquireTypedGraphCapturedBaseCacheWithContext(context.Background(), "embedding_graph", limits)
		if err != nil {
			t.Fatalf("acquire sibKeeper2: %v", err)
		}
		injectedSibErr2 := errors.New("injected sibling keeper close error #2")
		sibKeeper2.mu.Lock()
		sibKeeper2.closeErrForTest = injectedSibErr2
		sibKeeper2.mu.Unlock()

		RegisterColumnAssetCipher(db.ColumnAssetRootDir(), fcC)
		if _, err := col1.acquireTypedGraphCapturedBaseCacheWithContext(context.Background(), "embedding_graph", limits); !errors.Is(err, injectedSibErr2) {
			t.Fatalf("expected sibling keeper close error %v propagated through acquire/retire, got %v", injectedSibErr2, err)
		}
	})
}

func TestTypedGraphOwnerAdmissionRetriesWhenKeeperRetiresBeforeWait(t *testing.T) {
	t.Run("accounting_generation_tracks_unregister_race", func(t *testing.T) {
		var acct typedGraphReadOwnerAccounting
		gen0 := acct.retiringKeepersGeneration()
		waited, err := acct.waitRetiringKeepersSinceContext(context.Background(), gen0)
		if err != nil || waited {
			t.Fatalf("expected (false, nil) with no retiring keepers and unchanged gen, got (%v, %v)", waited, err)
		}

		// Register and unregister a retiring keeper between gen0 and wait:
		// registry is empty at wait time, yet waitRetiringKeepersSinceContext
		// must report waited=true so the caller retries owner admission.
		done := make(chan struct{})
		acct.registerRetiringKeeper(done)
		acct.unregisterRetiringKeeper(done)
		close(done)

		waited, err = acct.waitRetiringKeepersSinceContext(context.Background(), gen0)
		if err != nil || !waited {
			t.Fatalf("expected (true, nil) when keeper retired after gen0, got (%v, %v)", waited, err)
		}
		gen1 := acct.retiringKeepersGeneration()
		waited, err = acct.waitRetiringKeepersSinceContext(context.Background(), gen1)
		if err != nil || waited {
			t.Fatalf("expected (false, nil) once caller observes new gen1, got (%v, %v)", waited, err)
		}
	})

	t.Run("captured_base_and_read_owner_retry_on_race_and_fail_on_active_owner", func(t *testing.T) {
		requireTypedGraphPublicServingTest(t)

		meta := typedMinimaCollectionMeta()
		meta.VectorIndexes[0].M = 16
		_, db, col := openTypedMinimaCollectionMeta(t, meta)
		t.Cleanup(func() { _ = db.Close() })

		const n = 8
		ids, retained := make([][]byte, n), make([][]byte, n)
		columns := []TypedColumnBatch{{Name: "embedding"}, {Name: "content"}, {Name: "user"}, {Name: "path"}}
		for i := range n {
			ids[i] = []byte(fmt.Sprintf("race-admit-%05d", i))
			retained[i] = []byte(fmt.Sprintf(`{"id":%q}`, ids[i]))
			columns[0].Float32Vectors = append(columns[0].Float32Vectors, vectorBenchmarkEmbedding(i, 8))
			columns[1].Strings = append(columns[1].Strings, fmt.Sprintf("content-%d", i))
			columns[2].Strings = append(columns[2].Strings, fmt.Sprintf("user-%02d", i))
			columns[3].Strings = append(columns[3].Strings, "source")
		}
		if _, _, err := col.InsertTypedBatchWithStats(ids, retained, columns); err != nil {
			t.Fatalf("InsertTypedBatchWithStats: %v", err)
		}
		if _, err := col.RebuildVectorIndex("embedding_graph"); err != nil {
			t.Fatalf("RebuildVectorIndex: %v", err)
		}
		limits := typedGraphOverlapLimits()
		limits.Owners = 1
		installTypedGraphServingStateForInternalTest(t, col, "embedding_graph", limits)
		coord := col.collectionSchemaCoordinator()
		if coord == nil {
			t.Fatal("missing collectionSchemaCoordinator")
		}

		// 1. Captured-base admission: simulate a retiring keeper holding the
		// sole owner slot during reserve, then releasing and unregistering
		// right before waitRetiringKeepersSinceContext snapshots the registry.
		var phantomBase typedGraphCapturedBaseResources
		if err := phantomBase.reserve(&coord.typedGraphOwners, limits); err != nil {
			t.Fatalf("reserve phantomBase: %v", err)
		}
		phantomBaseDone := make(chan struct{})
		coord.typedGraphOwners.registerRetiringKeeper(phantomBaseDone)

		origHook := beforeTypedGraphOwnerBudgetWaitForTest
		fired := 0
		beforeTypedGraphOwnerBudgetWaitForTest = func() {
			if fired == 0 {
				fired++
				_ = phantomBase.Close()
				coord.typedGraphOwners.unregisterRetiringKeeper(phantomBaseDone)
				close(phantomBaseDone)
			}
		}
		t.Cleanup(func() { beforeTypedGraphOwnerBudgetWaitForTest = origHook })

		keeper, err := col.acquireTypedGraphCapturedBaseCacheWithContext(context.Background(), "embedding_graph", limits)
		if err != nil {
			t.Fatalf("expected captured-base admission to retry and succeed after retiring keeper unregistered: %v", err)
		}
		if fired != 1 {
			t.Fatalf("expected race hook to fire once on captured-base admission, got %d", fired)
		}
		if keeper == nil {
			t.Fatal("expected non-nil captured-base keeper")
		}

		// Cleanly clear cached keeper so read-owner admission starts fresh.
		if err := col.CloseVectorIndexPreparedSearchCache(); err != nil {
			t.Fatalf("CloseVectorIndexPreparedSearchCache: %v", err)
		}
		beforeTypedGraphOwnerBudgetWaitForTest = nil

		// 2. Read-owner admission: keep phantomRead reserved (not yet retiring)
		// through attempt 1 so the first unconditional retry runs stale-keeper
		// retirement and retries; on attempt 2, after reserve fails again and
		// right before waitRetiringKeepersSinceContext in the post-retire else
		// branch, register + release + unregister phantomRead so the registry
		// is empty when wait snapshots it, yet retiringKeepersGen advanced.
		var phantomRead typedGraphCapturedBaseResources
		if err := phantomRead.reserve(&coord.typedGraphOwners, limits); err != nil {
			t.Fatalf("reserve phantomRead: %v", err)
		}
		phantomReadDone := make(chan struct{})
		fired = 0
		beforeTypedGraphOwnerBudgetWaitForTest = func() {
			if fired == 0 {
				fired++
				coord.typedGraphOwners.registerRetiringKeeper(phantomReadDone)
				_ = phantomRead.Close()
				coord.typedGraphOwners.unregisterRetiringKeeper(phantomReadDone)
				close(phantomReadDone)
			}
		}

		owner, err := col.openTypedGraphReadOwnerWithContext(context.Background(), limits)
		beforeTypedGraphOwnerBudgetWaitForTest = nil
		if err != nil {
			t.Fatalf("expected read-owner admission to retry and succeed after retiring keeper unregistered: %v", err)
		}
		if fired != 1 {
			t.Fatalf("expected race hook to fire once on read-owner admission, got %d", fired)
		}
		defer func() { _ = owner.Close() }()

		// 3. Genuine active-owner exhaustion (no keeper retiring) must still
		// fail closed promptly with errTypedGraphOwnerBudget on BOTH paths.
		if _, err := col.openTypedGraphReadOwnerWithContext(context.Background(), limits); !errors.Is(err, errTypedGraphOwnerBudget) {
			t.Fatalf("expected read-owner admission to fail with errTypedGraphOwnerBudget while active owner held, got %v", err)
		}
		if _, err := col.acquireTypedGraphCapturedBaseCacheWithContext(context.Background(), "embedding_graph", limits); !errors.Is(err, errTypedGraphOwnerBudget) {
			t.Fatalf("expected captured-base admission to fail with errTypedGraphOwnerBudget while active owner held, got %v", err)
		}
	})
}

func TestCollectionColumnAssetCipherPolicyStampNativeHandle(t *testing.T) {
	var nilCol *Collection
	if got := nilCol.ColumnAssetCipherPolicyStamp(); got != (ColumnAssetCipherPolicyStamp{}) {
		t.Fatalf("expected zero stamp for nil *Collection, got %+v", got)
	}

	opts := nativeTypedGroupOptions(t.TempDir())
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = owner.Close() }()

	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	meta := typedMinimaCollectionMeta()
	meta.Indexes = nil
	meta.TextIndexes = nil
	meta.Options.ColumnStore.Columns = []ColumnStoreColumn{
		{Name: "embedding", Path: "embedding", ValueType: ColumnStoreValueFloat32Vector, Owner: TypedStorageOwnerColumnPart, VectorDims: 8},
		{Name: "content", Path: "content", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerRowAsset},
	}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if col.db != nil || col.nativeJSON == nil || col.nativeJSON.db == nil {
		t.Fatalf("expected native collection handle (db==nil, nativeJSON.db!=nil), got db=%v nativeJSON=%v", col.db != nil, col.nativeJSON != nil)
	}

	rootDir := col.nativeJSON.db.ColumnAssetRootDir()
	t.Cleanup(func() { UnregisterColumnAssetCipher(rootDir) })

	s0 := col.ColumnAssetCipherPolicyStamp()
	if want := (ColumnAssetCipherPolicyStamp{stamp: resolveHandleColumnAssetCipherStamp(col.nativeJSON.db)}); s0 != want {
		t.Fatalf("before registration: got %+v, want %+v", s0, want)
	}

	fcA := testTCAFrameCipher(t, 261, 0x61)
	RegisterColumnAssetCipher(rootDir, fcA)
	s1 := col.ColumnAssetCipherPolicyStamp()
	if s1 == s0 {
		t.Fatalf("expected stamp to change after cipher registration: before=%+v after=%+v", s0, s1)
	}
	if want := (ColumnAssetCipherPolicyStamp{stamp: resolveHandleColumnAssetCipherStamp(col.nativeJSON.db)}); s1 != want {
		t.Fatalf("after registration: got %+v, want %+v", s1, want)
	}

	UnregisterColumnAssetCipher(rootDir)
	s2 := col.ColumnAssetCipherPolicyStamp()
	if s2 == s1 {
		t.Fatalf("expected stamp to change after cipher unregistration: before=%+v after=%+v", s1, s2)
	}
	if want := (ColumnAssetCipherPolicyStamp{stamp: resolveHandleColumnAssetCipherStamp(col.nativeJSON.db)}); s2 != want {
		t.Fatalf("after unregistration: got %+v, want %+v", s2, want)
	}

	fcB := testTCAFrameCipher(t, 262, 0x62)
	RegisterColumnAssetCipher(rootDir, fcB)
	s3 := col.ColumnAssetCipherPolicyStamp()
	if s3 == s1 || s3 == s2 {
		t.Fatalf("expected re-registration stamp to differ from s1 and s2: s1=%+v s2=%+v s3=%+v", s1, s2, s3)
	}
}

func TestOnlineBaseHNSWSearchPackOpenPreservesContextCancellation(t *testing.T) {
	const dims = 8
	col, cleanup := openOnlineDeltaStatusTestCollection(t, dims, 64)
	defer cleanup()

	baseIDs := [][]byte{[]byte("base-000"), []byte("base-001"), []byte("base-002"), []byte("base-003")}
	baseDocs := make([][]byte, len(baseIDs))
	for i, id := range baseIDs {
		baseDocs[i] = makeVectorStatusTestDoc(string(id), i, vectorBenchmarkEmbedding(i, dims))
	}
	if _, err := col.InsertBatch(baseIDs, baseDocs); err != nil {
		t.Fatalf("InsertBatch base: %v", err)
	}
	if _, err := col.RebuildVectorIndex("embedding"); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}
	// Insert an online delta doc so online hybrid HNSW is active alongside the
	// non-quantized base hnsw_search_pack.
	if _, err := col.InsertBatch(
		[][]byte{[]byte("delta-000")},
		[][]byte{makeVectorStatusTestDoc("delta-000", 100, vectorBenchmarkEmbedding(10, dims))},
	); err != nil {
		t.Fatalf("InsertBatch delta: %v", err)
	}

	def := col.Meta().VectorIndexes[0]
	query := vectorBenchmarkEmbedding(0, dims)
	allowSet := NewSortedDocIDSet([][]byte{[]byte("base-000"), []byte("base-001"), []byte("delta-000")})

	// Sanity check: uncanceled open, online hybrid search, and filtered search succeed.
	snap := col.db.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()
	pack, _, ok, err := col.openOnlineBaseHNSWSearchPackAtSnapshotWithContext(context.Background(), def, snap)
	if err != nil || !ok || pack == nil {
		t.Fatalf("openOnlineBaseHNSWSearchPackAtSnapshotWithContext baseline: ok=%v pack=%v err=%v", ok, pack != nil, err)
	}
	_ = pack.Close()
	if _, err := col.SearchVectorIndex(VectorIndexSearchOptions{IndexName: "embedding", Query: query, TopK: 2}); err != nil {
		t.Fatalf("SearchVectorIndex baseline: %v", err)
	}
	if _, err := col.SearchVectorIndexFiltered(context.Background(), VectorIndexSearchOptions{IndexName: "embedding", Query: query, TopK: 2}, allowSet); err != nil {
		t.Fatalf("SearchVectorIndexFiltered baseline: %v", err)
	}

	origHook := beforeHNSWPackDecodeForTest
	t.Cleanup(func() { beforeHNSWPackDecodeForTest = origHook })

	// 1. Pre-canceled context returns context.Canceled immediately.
	preCanceled, preCancel := context.WithCancel(context.Background())
	preCancel()
	if p, _, pOK, pErr := col.openOnlineBaseHNSWSearchPackAtSnapshotWithContext(preCanceled, def, snap); !errors.Is(pErr, context.Canceled) || pOK || p != nil {
		t.Fatalf("pre-canceled openOnlineBaseHNSWSearchPackAtSnapshotWithContext = (%v, %v, %v), want (nil, false, context.Canceled)", p != nil, pOK, pErr)
	}

	// 2. Mid-open cancellation right after mapped handle acquisition returns
	// context.Canceled (not nil/false) and releases the handle cleanly.
	ctx1, cancel1 := context.WithCancel(context.Background())
	var handle1 *mappedresource.Handle
	beforeHNSWPackDecodeForTest = func(h *mappedresource.Handle) {
		handle1 = h
		cancel1()
	}
	if p, _, pOK, pErr := col.openOnlineBaseHNSWSearchPackAtSnapshotWithContext(ctx1, def, snap); !errors.Is(pErr, context.Canceled) || pOK || p != nil {
		t.Fatalf("mid-open canceled openOnlineBaseHNSWSearchPackAtSnapshotWithContext = (%v, %v, %v), want (nil, false, context.Canceled)", p != nil, pOK, pErr)
	}
	if handle1 == nil || !handle1.Released() {
		t.Fatalf("expected acquired mapped handle to be released on decode cancellation, handle=%v released=%v", handle1 != nil, handle1 != nil && handle1.Released())
	}

	// 3. Non-quantized online hybrid search propagates context.Canceled rather
	// than falling into RebuildNeeded / ErrVectorIndexSearchUnavailable.
	ctx2, cancel2 := context.WithCancel(context.Background())
	var handle2 *mappedresource.Handle
	beforeHNSWPackDecodeForTest = func(h *mappedresource.Handle) {
		handle2 = h
		cancel2()
	}
	respOnline, errOnline := col.SearchVectorIndex(VectorIndexSearchOptions{
		Context:   ctx2,
		IndexName: "embedding",
		Query:     query,
		TopK:      2,
	})
	if !errors.Is(errOnline, context.Canceled) {
		t.Fatalf("SearchVectorIndex mid-open cancel err = %v, want context.Canceled (status=%+v)", errOnline, respOnline.Status)
	}
	if respOnline.Status.State == VectorIndexStateColumnGraphRebuildNeeded {
		t.Fatalf("expected canceled SearchVectorIndex not to report RebuildNeeded, got status=%+v", respOnline.Status)
	}
	if handle2 == nil || !handle2.Released() {
		t.Fatalf("expected SearchVectorIndex mapped handle released on cancel, handle=%v released=%v", handle2 != nil, handle2 != nil && handle2.Released())
	}

	// 4. Non-quantized filtered vector search propagates context.Canceled
	// rather than ErrVectorIndexSearchUnavailable.
	ctx3, cancel3 := context.WithCancel(context.Background())
	var handle3 *mappedresource.Handle
	beforeHNSWPackDecodeForTest = func(h *mappedresource.Handle) {
		handle3 = h
		cancel3()
	}
	_, errFiltered := col.SearchVectorIndexFiltered(ctx3, VectorIndexSearchOptions{
		IndexName: "embedding",
		Query:     query,
		TopK:      2,
	}, allowSet)
	if !errors.Is(errFiltered, context.Canceled) {
		t.Fatalf("SearchVectorIndexFiltered mid-open cancel err = %v, want context.Canceled", errFiltered)
	}
	if handle3 == nil || !handle3.Released() {
		t.Fatalf("expected SearchVectorIndexFiltered mapped handle released on cancel, handle=%v released=%v", handle3 != nil, handle3 != nil && handle3.Released())
	}
}

func TestInspectTypedColumnPartMetadataV2RejectsIncompleteInventoryAndOversizedParts(t *testing.T) {
	findTypedPartRecord := func(t *testing.T, d *backenddb.DB, colName string) (rootName string, rootID uint64, rec columnManifestRecord, part columnManifestPartSnapshot) {
		t.Helper()
		snap := d.AcquireSnapshot()
		if snap == nil {
			t.Fatal("AcquireSnapshot returned nil")
		}
		defer func() { _ = snap.Close() }()
		catalog, err := loadCollectionCatalog(snap, colName)
		if err != nil || catalog == nil {
			t.Fatalf("loadCollectionCatalog: catalog=%v err=%v", catalog != nil, err)
		}
		rootName = collectionColumnManifestRootName(colName)
		rootID = catalog.rootID(rootName)
		if rootID == 0 {
			t.Fatalf("missing manifest root %q", rootName)
		}
		it, err := snap.IteratorAtRoot(rootID, columnManifestPartRecordPrefixBytes, prefixEnd(columnManifestPartRecordPrefixBytes))
		if err != nil {
			t.Fatalf("IteratorAtRoot: %v", err)
		}
		defer it.Close()
		for it.Valid() {
			k := append([]byte(nil), it.UnsafeKey()...)
			v := append([]byte(nil), it.UnsafeValue()...)
			decoded, decErr := decodeColumnManifestPartRecord(v)
			if decErr != nil {
				t.Fatalf("decodeColumnManifestPartRecord: %v", decErr)
			}
			if decoded.AssetRef.Kind == ColumnAssetKindTCS1TypedColumnPart && decoded.AssetRef.PartID == typedColumnPartAssetPartID {
				return rootName, rootID, columnManifestRecord{key: k, value: v}, decoded
			}
			it.Next()
		}
		t.Fatal("expected TCS1TypedColumnPart record in V2 manifest root")
		return "", 0, columnManifestRecord{}, columnManifestPartSnapshot{}
	}

	publishManifestDelta := func(t *testing.T, d *backenddb.DB, rootName string, oldRoot uint64, mt *memtable.Memtable) {
		t.Helper()
		payload, err := commitlog.EncodeRawKVBatchPayload([]commitlog.RawKVOperation{{
			Op:    commitlog.RawKVOpSet,
			Key:   []byte("test/v2-manifest-mutate"),
			Value: []byte("1"),
		}})
		if err != nil {
			t.Fatalf("EncodeRawKVBatchPayload: %v", err)
		}
		intent, err := d.NewCommandWALIntent(commitlog.CommandKindRawKVBatch, commitlog.CommandScopeRawKV, commitlog.PayloadFormatRawKVBatchV1, payload)
		if err != nil {
			t.Fatalf("NewCommandWALIntent: %v", err)
		}
		mt.Freeze()
		deltaIt := mt.NewIterator(nil, nil)
		defer func() { _ = deltaIt.Close() }()
		_, rootIDs, err := d.PublishOrderedRootDeltaGroupWithPreflightCommandWALContextAndSystemDeltaBuilder(
			[]backenddb.OrderedRootDeltaPublishInput{{BaseRoot: oldRoot, Iter: deltaIt}},
			nil,
			intent,
			func(_ backenddb.CommandWALPublishContext, ids []uint64) (iterator.UnsafeIterator, error) {
				return buildSystemDeltaIterator(map[string][]byte{
					systemCollectionRootKey(rootName): encodeRootID(ids[0]),
				})
			},
		)
		if err != nil {
			t.Fatalf("PublishOrderedRootDeltaGroupWithPreflightCommandWALContextAndSystemDeltaBuilder: %v", err)
		}
		if len(rootIDs) != 1 || rootIDs[0] == 0 {
			t.Fatalf("unexpected rootIDs=%v", rootIDs)
		}
	}

	t.Run("non_native_missing_typed_part_record_rejected", func(t *testing.T) {
		_, d, c := openTypedMinimaCollection(t)
		defer func() { _ = d.Close() }()

		ownership, input := sourceImportFixtureV2(t, c, 2)
		input.DocumentRevisions = []uint64{1, 2}
		ids, retained, columns := sourceImportRowsV2("v2-inc-a", "v2-inc-b")
		if _, err := c.ImportVectorPartitionSourceChunkV2(ownership, input, ids, retained, columns); err != nil {
			t.Fatalf("ImportVectorPartitionSourceChunkV2: %v", err)
		}
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("d.Checkpoint: %v", err)
		}
		if _, err := c.InspectTypedColumnPartMetadata(context.Background()); err != nil {
			t.Fatalf("baseline InspectTypedColumnPartMetadata: %v", err)
		}

		// Delete the typed-column part record without affecting row coverage.
		rootName, oldRoot, rec, _ := findTypedPartRecord(t, d, c.Meta().Name)
		mt := memtable.New()
		mt.Delete(rec.key)
		publishManifestDelta(t, d, rootName, oldRoot, mt)

		_, err := c.InspectTypedColumnPartMetadata(context.Background())
		if err == nil || !strings.Contains(err.Error(), "incomplete asset/row coverage") {
			t.Fatalf("expected incomplete asset/row coverage error for missing V2 typed part, got: %v", err)
		}
	})

	t.Run("native_missing_typed_part_record_rejected", func(t *testing.T) {
		if !ordinaryColumnStableAuthorityEnabled() {
			t.Skip("stable relative namespace unavailable")
		}
		dir := t.TempDir()
		opts := nativeTypedGroupOptions(dir)
		owner, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("treedb.Open: %v", err)
		}
		backend, err := owner.NativeSemanticBackend()
		if err != nil {
			_ = owner.Close()
			t.Fatalf("NativeSemanticBackend: %v", err)
		}
		mgr := NewCollectionManager(backend)

		meta := typedMinimaCollectionMeta()
		meta.Indexes = nil
		meta.TextIndexes = nil
		meta.Options.ColumnStore.Columns = []ColumnStoreColumn{
			{Name: "embedding", Path: "embedding", ValueType: ColumnStoreValueFloat32Vector, Owner: TypedStorageOwnerColumnPart, VectorDims: 8},
			{Name: "content", Path: "content", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerRowAsset},
			{Name: "user", Path: "user", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerRowAsset},
			{Name: "path", Path: "path", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerRowAsset},
		}
		if _, err := mgr.CreateCollection(&meta); err != nil {
			_ = mgr.Close()
			_ = owner.Close()
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection(meta.Name)
		if err != nil {
			_ = mgr.Close()
			_ = owner.Close()
			t.Fatalf("OpenCollection: %v", err)
		}
		ownership, input := sourceImportFixtureV2(t, col, 2)
		input.DocumentRevisions = []uint64{10, 20}
		ids, retained, columns := sourceImportRowsV2("nv2-inc-a", "nv2-inc-b")
		if _, err := col.ImportVectorPartitionSourceChunkV2(ownership, input, ids, retained, columns); err != nil {
			_ = mgr.Close()
			_ = owner.Close()
			t.Fatalf("ImportVectorPartitionSourceChunkV2: %v", err)
		}
		if err := owner.Checkpoint(); err != nil {
			_ = mgr.Close()
			_ = owner.Close()
			t.Fatalf("owner.Checkpoint: %v", err)
		}
		if _, err := col.InspectTypedColumnPartMetadata(context.Background()); err != nil {
			_ = mgr.Close()
			_ = owner.Close()
			t.Fatalf("baseline native InspectTypedColumnPartMetadata: %v", err)
		}

		// Close native handle, open the underlying DB directly to remove the
		// typed-column part record from the durable V2 manifest root without
		// altering row coverage, then reopen as a native semantic DB.
		rawDir := col.nativeJSON.db.Dir()
		if err := mgr.Close(); err != nil {
			_ = owner.Close()
			t.Fatalf("mgr.Close: %v", err)
		}
		if err := owner.Close(); err != nil {
			t.Fatalf("owner.Close: %v", err)
		}

		rawDB, err := backenddb.Open(backenddb.Options{
			Dir:                    rawDir,
			DisableBackgroundPrune: true,
			ResolvedProfile:        backenddb.ProfileCommandWALDurable,
		})
		if err != nil {
			t.Fatalf("backenddb.Open(%q): %v", rawDir, err)
		}
		rootName, oldRoot, rec, _ := findTypedPartRecord(t, rawDB, meta.Name)
		mt := memtable.New()
		mt.Delete(rec.key)
		publishManifestDelta(t, rawDB, rootName, oldRoot, mt)
		if err := rawDB.Checkpoint(); err != nil {
			_ = rawDB.Close()
			t.Fatalf("rawDB.Checkpoint: %v", err)
		}
		if err := rawDB.Close(); err != nil {
			t.Fatalf("rawDB.Close: %v", err)
		}

		reopened, err := treedb.Open(nativeTypedGroupOptions(dir))
		if err != nil {
			t.Fatalf("treedb.Open(reopen): %v", err)
		}
		defer func() { _ = reopened.Close() }()
		reopenedBackend, err := reopened.NativeSemanticBackend()
		if err != nil {
			t.Fatalf("NativeSemanticBackend(reopen): %v", err)
		}
		reopenedMgr := NewCollectionManager(reopenedBackend)
		defer func() { _ = reopenedMgr.Close() }()
		reopenedCol, err := reopenedMgr.OpenCollection(meta.Name)
		if err != nil {
			t.Fatalf("OpenCollection(reopen): %v", err)
		}

		_, err = reopenedCol.InspectTypedColumnPartMetadata(context.Background())
		if err == nil || !strings.Contains(err.Error(), "incomplete asset/row coverage") {
			t.Fatalf("expected incomplete asset/row coverage error for native missing V2 typed part, got: %v", err)
		}
	})

	t.Run("non_native_oversized_typed_part_length_rejected_before_allocation", func(t *testing.T) {
		_, d, c := openTypedMinimaCollection(t)
		defer func() { _ = d.Close() }()

		ownership, input := sourceImportFixtureV2(t, c, 2)
		input.DocumentRevisions = []uint64{1, 2}
		ids, retained, columns := sourceImportRowsV2("v2-big-a", "v2-big-b")
		if _, err := c.ImportVectorPartitionSourceChunkV2(ownership, input, ids, retained, columns); err != nil {
			t.Fatalf("ImportVectorPartitionSourceChunkV2: %v", err)
		}
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("d.Checkpoint: %v", err)
		}

		for _, badLen := range []int64{vectorpartition.MaxSourceChunkBytesV2 + 1, 1 << 30} {
			rootName, oldRoot, rec, oldPart := findTypedPartRecord(t, d, c.Meta().Name)
			oversizedRef := oldPart.AssetRef
			oversizedRef.Length = badLen
			patchedVal, err := encodeColumnManifestPartRecord(ColumnPreparedAsset{
				Ref:          oversizedRef,
				Rows:         oldPart.Rows,
				Bytes:        badLen,
				PublishID:    oldPart.PublishID,
				GenerationID: oldPart.GenerationID,
				Reason:       oldPart.Reason,
				PartRole:     oldPart.PartRole,
				SortKey:      columnSortKeyMatchString(oldPart.SortKey),
			})
			if err != nil {
				t.Fatalf("encodeColumnManifestPartRecord(len=%d): %v", badLen, err)
			}
			mt := memtable.New()
			mt.Set(rec.key, patchedVal)
			publishManifestDelta(t, d, rootName, oldRoot, mt)

			_, err = c.InspectTypedColumnPartMetadata(context.Background())
			if err == nil || !strings.Contains(err.Error(), "source directory part identity or bounds") {
				t.Fatalf("expected part identity/bounds error for oversized V2 typed part len=%d, got: %v", badLen, err)
			}
		}
	})

	t.Run("validates_malformed_and_mismatched_v2_sidecar_records", func(t *testing.T) {
		type sidecarCase struct {
			name    string
			makeRec func(t *testing.T, part columnManifestPartSnapshot) (key, value []byte)
		}
		cases := []sidecarCase{
			{
				name: "malformed_dictionary_codes",
				makeRec: func(_ *testing.T, part columnManifestPartSnapshot) ([]byte, []byte) {
					return columnManifestDictionaryCodesRecordKey(part.AssetRef.Generation, 1, "content"), []byte("malformed-dict-sidecar")
				},
			},
			{
				name: "malformed_int64_values",
				makeRec: func(_ *testing.T, part columnManifestPartSnapshot) ([]byte, []byte) {
					return columnManifestInt64ValuesRecordKey(part.AssetRef.Generation, 1, "score"), []byte("malformed-i64-sidecar")
				},
			},
			{
				name: "mismatched_aggregate_metadata_key_name",
				makeRec: func(t *testing.T, part columnManifestPartSnapshot) ([]byte, []byte) {
					t.Helper()
					aggRef := part.AssetRef
					aggRef.Kind = ColumnAssetKindTCS1AggregateMetadata
					aggRef.PartID = 1
					val, err := encodeColumnManifestPartRecord(ColumnPreparedAsset{
						Ref:          aggRef,
						Rows:         part.Rows,
						Bytes:        aggRef.Length,
						PublishID:    part.PublishID,
						GenerationID: part.GenerationID,
						Reason:       "agg-value-name",
					})
					if err != nil {
						t.Fatalf("encodeColumnManifestPartRecord(agg): %v", err)
					}
					return columnManifestAggregateMetadataRecordKey(part.AssetRef.Generation, 1, "agg-different-key-name"), val
				},
			},
			{
				name: "mismatched_aggregate_metadata_non_live_part",
				makeRec: func(t *testing.T, part columnManifestPartSnapshot) ([]byte, []byte) {
					t.Helper()
					aggRef := part.AssetRef
					aggRef.Kind = ColumnAssetKindTCS1AggregateMetadata
					aggRef.PartID = 999
					val, err := encodeColumnManifestPartRecord(ColumnPreparedAsset{
						Ref:          aggRef,
						Rows:         part.Rows,
						Bytes:        aggRef.Length,
						PublishID:    part.PublishID,
						GenerationID: part.GenerationID,
						Reason:       "agg-orphan",
					})
					if err != nil {
						t.Fatalf("encodeColumnManifestPartRecord(agg orphan): %v", err)
					}
					return columnManifestAggregateMetadataRecordKey(part.AssetRef.Generation, 999, "agg-orphan"), val
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, d, c := openTypedMinimaCollection(t)
				defer func() { _ = d.Close() }()

				ownership, input := sourceImportFixtureV2(t, c, 2)
				input.DocumentRevisions = []uint64{1, 2}
				ids, retained, columns := sourceImportRowsV2("v2-sc-a", "v2-sc-b")
				if _, err := c.ImportVectorPartitionSourceChunkV2(ownership, input, ids, retained, columns); err != nil {
					t.Fatalf("ImportVectorPartitionSourceChunkV2: %v", err)
				}
				if err := d.Checkpoint(); err != nil {
					t.Fatalf("d.Checkpoint: %v", err)
				}

				// Replace the typed-column part record with one malformed/mismatched
				// sidecar record so total asset count (header.Parts) and row count
				// (header.Rows) remain unchanged; inspection must still fail on
				// sidecar decoding/validation rather than counting it as coverage.
				rootName, oldRoot, rec, oldPart := findTypedPartRecord(t, d, c.Meta().Name)
				sidecarKey, sidecarVal := tc.makeRec(t, oldPart)
				mt := memtable.New()
				mt.Delete(rec.key)
				mt.Set(sidecarKey, sidecarVal)
				publishManifestDelta(t, d, rootName, oldRoot, mt)

				_, err := c.InspectTypedColumnPartMetadata(context.Background())
				if err == nil {
					t.Fatalf("expected InspectTypedColumnPartMetadata to reject %s", tc.name)
				}
				if strings.Contains(err.Error(), "incomplete asset/row coverage") {
					t.Fatalf("expected sidecar validation error (not coverage mismatch) for %s, got: %v", tc.name, err)
				}
			})
		}
	})
}
