package collections

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
	"treedb.dev/internal/crypto"
)

func compactionScratchTestKeyRing(tb testing.TB, keyID uint32, seed byte) *crypto.StaticKeyRing {
	tb.Helper()
	key := make([]byte, crypto.AES256KeySize)
	for i := range key {
		key[i] = seed + byte(i)
	}
	ring, err := crypto.NewSingleKeyRing(keyID, key)
	if err != nil {
		tb.Fatalf("NewSingleKeyRing: %v", err)
	}
	return ring
}

func compactionScratchTestCipher(tb testing.TB, keyID uint32, seed byte) *crypto.FrameCipher {
	tb.Helper()
	fc, err := crypto.NewFrameCipher(compactionScratchTestKeyRing(tb, keyID, seed))
	if err != nil {
		tb.Fatalf("NewFrameCipher: %v", err)
	}
	return fc
}

func makeCompactionScratchPayload(size int, seed byte) []byte {
	b := make([]byte, size)
	for i := range b {
		b[i] = seed + byte(i*37) + byte(i>>8)
	}
	return b
}

func TestColumnCompactionScratch_AppendKindsStreamingParity(t *testing.T) {
	cfg := *testTypedStorageCompatibilityConfig(ColumnRetainedPayloadNone)
	cfg.AssetManager = testTCAAssetManagerConfig("compaction_scratch_stream")
	normalized, err := normalizeColumnStoreConfig("events", &cfg)
	if err != nil {
		t.Fatalf("normalizeColumnStoreConfig: %v", err)
	}

	seedPayload := []byte("odd-seed-9!") // len=11 -> forces alignment padding on aligned kinds

	cases := []struct {
		name      string
		encrypted bool
		items     []columnPhysicalAssetAppendItem
	}{
		{
			name:      "MultiItem_Over256KiB_Unencrypted",
			encrypted: false,
			items: []columnPhysicalAssetAppendItem{
				{payload: makeCompactionScratchPayload(100<<10+3, 0x11), kind: ColumnAssetKindTCS1PartImage, generation: 2, partID: 10},
				{payload: makeCompactionScratchPayload(120<<10+5, 0x22), kind: ColumnAssetKindTCS1Int64Values, generation: 2, partID: 11},
				{payload: makeCompactionScratchPayload(140<<10+7, 0x33), kind: ColumnAssetKindTCS1TypedColumnPart, generation: 2, partID: 12},
			},
		},
		{
			name:      "SinglePadded_Over256KiB_Unencrypted",
			encrypted: false,
			items: []columnPhysicalAssetAppendItem{
				{payload: makeCompactionScratchPayload(300<<10+9, 0x44), kind: ColumnAssetKindTCS1TypedColumnPart, generation: 2, partID: 13},
			},
		},
		{
			name:      "MultiItem_Over4MiB_Unencrypted",
			encrypted: false,
			items: []columnPhysicalAssetAppendItem{
				{payload: makeCompactionScratchPayload(1<<20+13, 0x55), kind: ColumnAssetKindTCS1PartImage, generation: 3, partID: 20},
				{payload: makeCompactionScratchPayload(1<<20+17, 0x66), kind: ColumnAssetKindTCS1Int64Values, generation: 3, partID: 21},
				{payload: makeCompactionScratchPayload(2<<20+19, 0x77), kind: ColumnAssetKindTCS1TypedColumnPart, generation: 3, partID: 22},
				{payload: makeCompactionScratchPayload(512<<10+23, 0x88), kind: ColumnAssetKindTCS1DictionaryCodes, generation: 3, partID: 23},
			},
		},
		{
			name:      "SinglePadded_Over4MiB_Unencrypted",
			encrypted: false,
			items: []columnPhysicalAssetAppendItem{
				{payload: makeCompactionScratchPayload((4<<20)+16385, 0x99), kind: ColumnAssetKindTCS1TypedColumnPart, generation: 3, partID: 24},
			},
		},
		{
			name:      "MultiItem_Over4MiB_Encrypted",
			encrypted: true,
			items: []columnPhysicalAssetAppendItem{
				{payload: makeCompactionScratchPayload(1<<20+7, 0xa1), kind: ColumnAssetKindTCS1PartImage, generation: 4, partID: 30},
				{payload: makeCompactionScratchPayload(2<<20+11, 0xb2), kind: ColumnAssetKindTCS1TypedColumnPart, generation: 4, partID: 31},
				{payload: makeCompactionScratchPayload(1536<<10+13, 0xc3), kind: ColumnAssetKindTCS1DictionaryCodes, generation: 4, partID: 32},
			},
		},
		{
			name:      "SinglePadded_Over256KiB_Encrypted",
			encrypted: true,
			items: []columnPhysicalAssetAppendItem{
				{payload: makeCompactionScratchPayload(320<<10+5, 0xd4), kind: ColumnAssetKindTCS1TypedColumnPart, generation: 4, partID: 33},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			columnPhysicalAssetReadScratchPool.drain()
			defer columnPhysicalAssetReadScratchPool.drain()

			rootBatched := backenddb.ColumnAssetRootDirPath(t.TempDir())
			rootSeq := backenddb.ColumnAssetRootDirPath(t.TempDir())
			var fc *crypto.FrameCipher
			if tc.encrypted {
				fc = compactionScratchTestCipher(t, 9, 0x5a)
				RegisterColumnAssetCipher(rootBatched, fc)
				defer UnregisterColumnAssetCipher(rootBatched)
				RegisterColumnAssetCipher(rootSeq, fc)
				defer UnregisterColumnAssetCipher(rootSeq)
			}

			// 1. Batched streaming appendKinds.
			seedRefB, err := writeColumnAssetToManagerSegment(rootBatched, *normalized, seedPayload, ColumnAssetKindTCS1PartImage, 1, 1, columnAssetM12ASegmentFileID)
			if err != nil {
				t.Fatalf("seed batched: %v", err)
			}
			appB, err := newColumnPhysicalAssetSegmentAppendWriter(rootBatched, *normalized, columnAssetM12ASegmentFileID)
			if err != nil {
				t.Fatalf("new appender batched: %v", err)
			}
			gotRefs, err := appB.appendKinds(tc.items)
			if err != nil {
				_ = appB.abort()
				t.Fatalf("appendKinds(batched): %v", err)
			}
			if err := appB.close(); err != nil {
				t.Fatalf("close(batched): %v", err)
			}
			gotSeg := readColumnAssetSegmentFileForTest(t, rootBatched, seedRefB)

			// 2. Sequential 1-by-1 reference appends.
			seedRefS, err := writeColumnAssetToManagerSegment(rootSeq, *normalized, seedPayload, ColumnAssetKindTCS1PartImage, 1, 1, columnAssetM12ASegmentFileID)
			if err != nil {
				t.Fatalf("seed seq: %v", err)
			}
			appS, err := newColumnPhysicalAssetSegmentAppendWriter(rootSeq, *normalized, columnAssetM12ASegmentFileID)
			if err != nil {
				t.Fatalf("new appender seq: %v", err)
			}
			wantRefs := make([]ColumnAssetRef, 0, len(tc.items))
			for i, item := range tc.items {
				r, err := appS.appendKind(item.payload, item.kind, item.generation, item.partID)
				if err != nil {
					_ = appS.abort()
					t.Fatalf("appendKind(%d): %v", i, err)
				}
				wantRefs = append(wantRefs, r)
			}
			if err := appS.close(); err != nil {
				t.Fatalf("close(seq): %v", err)
			}
			wantSeg := readColumnAssetSegmentFileForTest(t, rootSeq, seedRefS)

			if len(gotRefs) != len(wantRefs) {
				t.Fatalf("refs len=%d want %d", len(gotRefs), len(wantRefs))
			}
			if !tc.encrypted {
				// Unencrypted segments must be byte-for-byte identical, including
				// every zero-alignment pad byte and exact CRCs.
				if !bytes.Equal(gotSeg, wantSeg) {
					t.Fatalf("unencrypted segment bytes differ: got=%d want=%d", len(gotSeg), len(wantSeg))
				}
				for i := range wantRefs {
					if gotRefs[i] != wantRefs[i] {
						t.Fatalf("ref[%d]=%+v want %+v", i, gotRefs[i], wantRefs[i])
					}
				}
			} else {
				// Encrypted segments use random nonces so compare exact lengths,
				// offsets, zero-padding bytes, and decrypted plaintext parity.
				if len(gotSeg) != len(wantSeg) {
					t.Fatalf("encrypted segment len=%d want %d", len(gotSeg), len(wantSeg))
				}
				cursor := seedRefB.Offset + seedRefB.Length
				for i := range wantRefs {
					if gotRefs[i].Offset != wantRefs[i].Offset || gotRefs[i].Length != wantRefs[i].Length {
						t.Fatalf("enc ref[%d] off/len=(%d,%d) want (%d,%d)", i, gotRefs[i].Offset, gotRefs[i].Length, wantRefs[i].Offset, wantRefs[i].Length)
					}
					for off := cursor; off < gotRefs[i].Offset; off++ {
						if gotSeg[off] != 0 {
							t.Fatalf("non-zero padding byte at offset %d: 0x%02x", off, gotSeg[off])
						}
					}
					rawSlice := gotSeg[gotRefs[i].Offset : gotRefs[i].Offset+gotRefs[i].Length]
					if gotCRC := page.Checksum(rawSlice); gotCRC != gotRefs[i].Checksum {
						t.Fatalf("enc ref[%d] checksum=%d want %d", i, gotCRC, gotRefs[i].Checksum)
					}
					plain, err := readColumnPhysicalAssetFromManager(rootBatched, gotRefs[i])
					if err != nil {
						t.Fatalf("readColumnPhysicalAssetFromManager(%d): %v", i, err)
					}
					if !bytes.Equal(plain, tc.items[i].payload) {
						t.Fatalf("enc ref[%d] decrypted plaintext mismatch", i)
					}
					cursor = gotRefs[i].Offset + gotRefs[i].Length
				}
			}

			// Verify streaming > 256 KiB did not retain any scratch buffer in the freelist.
			if retained := columnPhysicalAssetReadScratchPool.retainedBytes(); retained != 0 {
				t.Fatalf("streaming appendKinds retained=%d bytes in scratch pool, want 0", retained)
			}
		})
	}
}

type mockChunkedBatchWriter struct {
	buf           bytes.Buffer
	maxChunk      int
	failAfter     int // -1 means never fail
	failErr       error
	zeroAfter     int // -1 means never return (0, nil)
	written       int
	writeCalls    int
	partialOnFail bool
}

func (m *mockChunkedBatchWriter) Write(p []byte) (int, error) {
	m.writeCalls++
	n := len(p)
	if m.maxChunk > 0 && n > m.maxChunk {
		n = m.maxChunk
	}
	if m.zeroAfter >= 0 {
		if m.written >= m.zeroAfter {
			return 0, nil
		}
		if m.written+n > m.zeroAfter {
			n = m.zeroAfter - m.written
		}
	}
	if m.failAfter >= 0 && m.written+n >= m.failAfter {
		rem := m.failAfter - m.written
		if rem > 0 && m.partialOnFail {
			_, _ = m.buf.Write(p[:rem])
			m.written += rem
			return rem, m.failErr
		}
		if rem > 0 && !m.partialOnFail {
			_, _ = m.buf.Write(p[:rem])
			m.written += rem
			return rem, nil
		}
		return 0, m.failErr
	}
	_, _ = m.buf.Write(p[:n])
	m.written += n
	return n, nil
}

func TestColumnCompactionScratch_WriteBatchShortWriteAndErrorAccounting(t *testing.T) {
	const baseOffset = int64(13)
	items := []columnPhysicalAssetAppendItem{
		{payload: makeCompactionScratchPayload(129, 0x11), kind: ColumnAssetKindTCS1Int64Values, generation: 1, partID: 1},
		{payload: makeCompactionScratchPayload(257, 0x22), kind: ColumnAssetKindTCS1TypedColumnPart, generation: 1, partID: 2},
		{payload: makeCompactionScratchPayload(99, 0x33), kind: ColumnAssetKindTCS1DictionaryCodes, generation: 1, partID: 3},
	}
	// Compute refs and expected byte image with explicit non-zero alignment gaps.
	refs := make([]ColumnAssetRef, len(items))
	var expected bytes.Buffer
	cursor := baseOffset
	aligns := []int64{int64ValuesDirectViewAssetAlignment, typedColumnPartDirectViewAssetAlignment, dictionaryCodesDirectViewAssetAlignment}
	for i, item := range items {
		pad := columnAssetSegmentPrefixPadding(cursor, aligns[i])
		if pad == 0 {
			t.Fatalf("test setup expected non-zero padding for item %d at cursor=%d align=%d", i, cursor, aligns[i])
		}
		expected.Write(make([]byte, pad))
		off := cursor + int64(pad)
		expected.Write(item.payload)
		refs[i] = ColumnAssetRef{
			Kind:       item.kind,
			Generation: item.generation,
			PartID:     item.partID,
			Offset:     off,
			Length:     int64(len(item.payload)),
		}
		cursor = off + int64(len(item.payload))
	}
	totalLen := expected.Len()

	// 1. Short-write retry succeeds completely with chunked writer.
	t.Run("ChunkedShortWriteRetry", func(t *testing.T) {
		mw := &mockChunkedBatchWriter{maxChunk: 17, failAfter: -1, zeroAfter: -1}
		written, err := writeColumnAssetSegmentBatch(mw, baseOffset, items, nil, refs)
		if err != nil {
			t.Fatalf("writeColumnAssetSegmentBatch: %v", err)
		}
		if written != totalLen {
			t.Fatalf("written=%d want %d", written, totalLen)
		}
		if mw.writeCalls <= len(items)*2 {
			t.Fatalf("expected many short-write retries, got writeCalls=%d", mw.writeCalls)
		}
		if !bytes.Equal(mw.buf.Bytes(), expected.Bytes()) {
			t.Fatalf("chunked batch bytes mismatch")
		}
	})

	// 2. Zero-progress writer returns io.ErrShortWrite with accurate written count.
	t.Run("ZeroProgressShortWrite", func(t *testing.T) {
		const stopAt = 75
		mw := &mockChunkedBatchWriter{maxChunk: 25, failAfter: -1, zeroAfter: stopAt}
		written, err := writeColumnAssetSegmentBatch(mw, baseOffset, items, nil, refs)
		if !errors.Is(err, io.ErrShortWrite) {
			t.Fatalf("err=%v want io.ErrShortWrite", err)
		}
		if written != stopAt {
			t.Fatalf("written=%d want %d", written, stopAt)
		}
	})

	// 3. Mid-stream error inside padding and inside payload returns exact partial written count.
	t.Run("MidStreamPartialErrors", func(t *testing.T) {
		sentinel := errors.New("injected-io-error")
		// Fail inside item 0's padding, inside item 0's payload, and inside item 1's padding.
		item0Pad := int(refs[0].Offset - baseOffset)
		item1Pad := int(refs[1].Offset - (refs[0].Offset + refs[0].Length))
		item1PadMid := int(refs[0].Offset+refs[0].Length-baseOffset) + max(1, item1Pad/2)
		failOffsets := []int{
			max(1, item0Pad/2),
			item0Pad + 40,
			item1PadMid,
			totalLen - 17,
		}
		for _, failAt := range failOffsets {
			mw := &mockChunkedBatchWriter{
				maxChunk:      31,
				failAfter:     failAt,
				failErr:       sentinel,
				zeroAfter:     -1,
				partialOnFail: true,
			}
			written, err := writeColumnAssetSegmentBatch(mw, baseOffset, items, nil, refs)
			if !errors.Is(err, sentinel) {
				t.Fatalf("failAt=%d err=%v want %v", failAt, err, sentinel)
			}
			if written != failAt {
				t.Fatalf("failAt=%d written=%d want %d", failAt, written, failAt)
			}
			if !bytes.Equal(mw.buf.Bytes(), expected.Bytes()[:failAt]) {
				t.Fatalf("failAt=%d written prefix bytes mismatch", failAt)
			}
		}
	})

	// 4. appendKinds marks a.failed=true and preserves a.offset accounting on write error.
	t.Run("AppendKindsMarksFailedAndTracksOffset", func(t *testing.T) {
		cfg := *testTypedStorageCompatibilityConfig(ColumnRetainedPayloadNone)
		cfg.AssetManager = testTCAAssetManagerConfig("compaction_scratch_err")
		normalized, err := normalizeColumnStoreConfig("events", &cfg)
		if err != nil {
			t.Fatalf("normalizeColumnStoreConfig: %v", err)
		}
		root := backenddb.ColumnAssetRootDirPath(t.TempDir())
		seedRef, err := writeColumnAssetToManagerSegment(root, *normalized, []byte("odd-seed-11"), ColumnAssetKindTCS1PartImage, 1, 1, columnAssetM12ASegmentFileID)
		if err != nil {
			t.Fatalf("seed: %v", err)
		}
		app, err := newColumnPhysicalAssetSegmentAppendWriter(root, *normalized, columnAssetM12ASegmentFileID)
		if err != nil {
			t.Fatalf("new appender: %v", err)
		}
		defer func() { _ = app.abort() }()
		initialOffset := app.offset
		if initialOffset != seedRef.Offset+seedRef.Length {
			t.Fatalf("initialOffset=%d want %d", initialOffset, seedRef.Offset+seedRef.Length)
		}
		// Close underlying file before appendKinds so the streaming write (> 256 KiB) fails.
		if err := app.file.Close(); err != nil {
			t.Fatalf("close underlying file: %v", err)
		}
		bigItems := []columnPhysicalAssetAppendItem{
			{payload: makeCompactionScratchPayload(180<<10+3, 0x11), kind: ColumnAssetKindTCS1PartImage, generation: 2, partID: 2},
			{payload: makeCompactionScratchPayload(180<<10+5, 0x22), kind: ColumnAssetKindTCS1TypedColumnPart, generation: 2, partID: 3},
		}
		if _, err := app.appendKinds(bigItems); err == nil {
			t.Fatal("expected appendKinds on closed file to fail")
		}
		if !app.failed {
			t.Fatal("expected app.failed == true after streaming write error")
		}
		if app.offset != initialOffset {
			t.Fatalf("app.offset=%d want %d after 0-byte failed write", app.offset, initialOffset)
		}
		// Subsequent call must fail fast because a.failed is set.
		if _, err := app.appendKinds(bigItems[:1]); err == nil {
			t.Fatal("expected subsequent appendKinds on failed appender to return error")
		}
	})
}

type largeTypedCompactionFixture struct {
	dir             string
	db              *backenddb.DB
	col             *Collection
	ring            *crypto.StaticKeyRing
	expectedRows    int
	samplePayloads  map[string]string
	maxTypedPartLen int64
}

func buildLargeTypedPartCompactionFixture(tb testing.TB, encrypted bool, evolveSchema bool, numRows int) *largeTypedCompactionFixture {
	tb.Helper()
	dir := tb.TempDir()
	enableColumnRetainedPlacementCommandWAL(tb, dir)

	var ring *crypto.StaticKeyRing
	opts := backenddb.Options{
		Dir:                    dir,
		Durability:             backenddb.DurabilityDurable,
		DisableBackgroundPrune: true,
	}
	if encrypted {
		ring = compactionScratchTestKeyRing(tb, 11, 0x42)
		opts.EncryptionKeyRing = ring
	}
	d, err := backenddb.Open(opts)
	if err != nil {
		tb.Fatalf("Open: %v", err)
	}

	cols := []ColumnStoreColumn{
		{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "blob", Path: "blob", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
	}
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "large_part_events",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutRow,
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns: cols,
			},
		},
	}); err != nil {
		_ = d.Close()
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("large_part_events")
	if err != nil {
		_ = d.Close()
		tb.Fatalf("OpenCollection: %v", err)
	}

	// Deterministic incompressible base64 strings (~1360 B each) ensure a
	// single flushed typed column part exceeds 4 MiB even under ZSTD
	// (> columnPhysicalAssetReadScratchMaxClassBytes).
	rng := rand.New(rand.NewSource(2239))
	rawBuf := make([]byte, 1020)
	b64Buf := make([]byte, base64.RawStdEncoding.EncodedLen(len(rawBuf)))

	samplePayloads := make(map[string]string, 16)
	insertBatch := func(start, count int, withTag bool) {
		ids := make([][]byte, count)
		docs := make([][]byte, count)
		for i := 0; i < count; i++ {
			rowIdx := start + i
			rng.Read(rawBuf)
			base64.RawStdEncoding.Encode(b64Buf, rawBuf)
			blobStr := string(b64Buf)
			id := fmt.Sprintf("r/%06d", rowIdx)
			ids[i] = []byte(id)
			if withTag {
				docs[i] = []byte(fmt.Sprintf(`{"row_id":%d,"blob":%q,"tag":"v2_%02d"}`, rowIdx, blobStr, rowIdx%16))
			} else {
				docs[i] = []byte(fmt.Sprintf(`{"row_id":%d,"blob":%q}`, rowIdx, blobStr))
			}
			if rowIdx < 5 || rowIdx == numRows/2 || rowIdx >= numRows-5 {
				samplePayloads[id] = blobStr
			}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = d.Close()
			tb.Fatalf("InsertBatch(start=%d count=%d): %v", start, count, err)
		}
		if err := col.Flush(); err != nil {
			_ = d.Close()
			tb.Fatalf("Flush(start=%d): %v", start, err)
		}
	}

	if evolveSchema {
		insertBatch(0, numRows, false)
		if added, err := col.ReconcileColumnSidecars([]ColumnStoreColumn{
			{Name: "tag", Path: "tag", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		}); err != nil || added != 1 {
			_ = d.Close()
			tb.Fatalf("ReconcileColumnSidecars = (%d, %v)", added, err)
		}
		extra := 64
		insertBatch(numRows, extra, true)
		numRows += extra
	} else {
		insertBatch(0, numRows, false)
	}

	// Inspect manifest to guarantee at least one live typed column part > 4 MiB.
	state, release, err := col.loadColumnStoreCompactionState(context.Background())
	if err != nil {
		_ = d.Close()
		tb.Fatalf("loadColumnStoreCompactionState: %v", err)
	}
	var maxTypedPartLen int64
	for _, rec := range state.records {
		if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
			continue
		}
		part, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil {
			release()
			_ = d.Close()
			tb.Fatalf("decodeColumnManifestPartRecord: %v", err)
		}
		if part.AssetRef.Kind == ColumnAssetKindTCS1TypedColumnPart && part.AssetRef.Length > maxTypedPartLen {
			maxTypedPartLen = part.AssetRef.Length
		}
	}
	release()
	if maxTypedPartLen <= int64(columnPhysicalAssetReadScratchMaxClassBytes) {
		_ = d.Close()
		tb.Fatalf("maxTypedPartLen=%d must exceed 4 MiB (%d)", maxTypedPartLen, columnPhysicalAssetReadScratchMaxClassBytes)
	}

	return &largeTypedCompactionFixture{
		dir:             dir,
		db:              d,
		col:             col,
		ring:            ring,
		expectedRows:    numRows,
		samplePayloads:  samplePayloads,
		maxTypedPartLen: maxTypedPartLen,
	}
}

func TestColumnCompactionScratch_MaterializeLargePartParityAndMmap(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name         string
		encrypted    bool
		evolveSchema bool
	}{
		{name: "Unencrypted", encrypted: false, evolveSchema: false},
		{name: "Encrypted", encrypted: true, evolveSchema: false},
		{name: "SchemaEvolved", encrypted: false, evolveSchema: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fx := buildLargeTypedPartCompactionFixture(t, tc.encrypted, tc.evolveSchema, 4500)
			closed := false
			defer func() {
				if !closed {
					_ = fx.db.Close()
				}
			}()

			state, release, err := fx.col.loadColumnStoreCompactionState(ctx)
			if err != nil {
				t.Fatalf("loadColumnStoreCompactionState: %v", err)
			}

			// 1. Direct materializeColumnStoreCompactionRowsWithPreEvolGens check +
			// Unix mmap activation verification.
			rootDir := fx.db.ColumnAssetRootDir()
			if i2MmapPoolPlatformSupportsMmap() {
				_ = globalColumnAssetMmapPool.InvalidateRoot(rootDir)
			}
			beforeStats := globalColumnAssetMmapPool.stats()
			rows, _, err := fx.col.materializeColumnStoreCompactionRowsWithPreEvolGens(ctx, state, ColumnAssetReadIntegrityVerify, nil, false)
			if err != nil {
				release()
				t.Fatalf("materializeColumnStoreCompactionRowsWithPreEvolGens: %v", err)
			}
			afterStats := globalColumnAssetMmapPool.stats()
			if len(rows) != fx.expectedRows {
				release()
				t.Fatalf("materialized rows=%d want %d", len(rows), fx.expectedRows)
			}
			if i2MmapPoolPlatformSupportsMmap() {
				if afterStats.Mmaps <= beforeStats.Mmaps && afterStats.Hits <= beforeStats.Hits {
					release()
					t.Fatalf("expected Unix mmap pool activity during materialize: before=%+v after=%+v", beforeStats, afterStats)
				}
			}

			// Verify pre-evolution generation header scan uses mmap views cleanly on Unix.
			if tc.evolveSchema {
				readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(rootDir, state.cfg.AssetManager.Namespace, ColumnAssetReadIntegrityVerify)
				if err != nil {
					release()
					t.Fatalf("newColumnPhysicalAssetReadCacheWithIntegrity: %v", err)
				}
				readCache.operationLocal = fx.col.nativeOperationLocalReads
				readCache.returnViews = true
				readCache.setCipherBound(resolveHandleColumnAssetCipher(fx.col.db))
				preGens, err := fx.col.columnStoreCompactionPreEvolutionGenerations(state, &readCache)
				mmapHits := readCache.mmapHits
				readAtFallbacks := readCache.readAtFallbacks
				_ = readCache.close()
				if err != nil {
					release()
					t.Fatalf("columnStoreCompactionPreEvolutionGenerations: %v", err)
				}
				if len(preGens) == 0 {
					release()
					t.Fatal("expected non-empty pre-evolution generations map")
				}
				if i2MmapPoolPlatformSupportsMmap() {
					if mmapHits == 0 || readAtFallbacks != 0 {
						release()
						t.Fatalf("expected mmapHits > 0 and readAtFallbacks == 0 on Unix pre-evolution header scan, got mmapHits=%d readAtFallbacks=%d", mmapHits, readAtFallbacks)
					}
				}
				preGensDisk, err := fx.col.columnStoreCompactionPreEvolutionGenerationsFromDisk(state, ColumnAssetReadIntegrityVerify)
				if err != nil {
					release()
					t.Fatalf("columnStoreCompactionPreEvolutionGenerationsFromDisk: %v", err)
				}
				if len(preGensDisk) != len(preGens) {
					release()
					t.Fatalf("preGensFromDisk len=%d want %d", len(preGensDisk), len(preGens))
				}
			}
			release()

			// 2. Run full compaction, close, reopen, and verify data parity.
			if _, err := fx.col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{Force: true, MergeInsertOnlyParts: true}); err != nil {
				t.Fatalf("ColumnStoreCompact: %v", err)
			}
			if err := fx.db.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			closed = true

			reopenOpts := backenddb.Options{
				Dir:                    fx.dir,
				Durability:             backenddb.DurabilityDurable,
				DisableBackgroundPrune: true,
			}
			if tc.encrypted {
				reopenOpts.EncryptionKeyRing = fx.ring
			}
			d2, err := backenddb.Open(reopenOpts)
			if err != nil {
				t.Fatalf("reopen DB: %v", err)
			}
			defer func() { _ = d2.Close() }()

			col2, err := NewCollectionManager(d2).OpenCollection("large_part_events")
			if err != nil {
				t.Fatalf("reopen OpenCollection: %v", err)
			}
			if tc.evolveSchema && col2.currentMeta().Options.ColumnStore.SchemaEvolved {
				t.Fatal("expected SchemaEvolved=false after converging compaction")
			}
			state2, release2, err := col2.loadColumnStoreCompactionState(ctx)
			if err != nil {
				t.Fatalf("reopen loadColumnStoreCompactionState: %v", err)
			}
			defer release2()
			rows2, _, err := col2.materializeColumnStoreCompactionRowsWithPreEvolGens(ctx, state2, ColumnAssetReadIntegrityVerify, nil, false)
			if err != nil {
				t.Fatalf("reopen materialize: %v", err)
			}
			if len(rows2) != fx.expectedRows {
				t.Fatalf("reopen rows=%d want %d", len(rows2), fx.expectedRows)
			}
			blobIdx := -1
			for idx, c := range state2.cfg.Columns {
				if c.Name == "blob" {
					blobIdx = idx
					break
				}
			}
			if blobIdx < 0 {
				t.Fatal("blob column not found in reopened config")
			}
			checked := 0
			for _, row := range rows2 {
				wantBlob, ok := fx.samplePayloads[string(row.ID)]
				if !ok {
					continue
				}
				if blobIdx >= len(row.Values) || !row.Values[blobIdx].Present {
					t.Fatalf("row %q missing blob value after reopen", row.ID)
				}
				gotBlob := row.Values[blobIdx].String
				if gotBlob == "" {
					gotBlob = string(row.Values[blobIdx].StringBytes)
				}
				if gotBlob != wantBlob {
					t.Fatalf("row %q blob mismatch after compaction+reopen", row.ID)
				}
				checked++
			}
			if checked != len(fx.samplePayloads) {
				t.Fatalf("checked=%d sample rows want %d", checked, len(fx.samplePayloads))
			}
		})
	}
}

func TestColumnCompactionScratch_NativeOperationLocalReadsSkipsMmap(t *testing.T) {
	ctx := context.Background()
	fx := buildLargeTypedPartCompactionFixture(t, false, true, 4500)
	defer func() { _ = fx.db.Close() }()

	state, release, err := fx.col.loadColumnStoreCompactionState(ctx)
	if err != nil {
		t.Fatalf("loadColumnStoreCompactionState: %v", err)
	}
	defer release()

	rootDir := fx.db.ColumnAssetRootDir()
	_ = globalColumnAssetMmapPool.InvalidateRoot(rootDir)
	beforePool := globalColumnAssetMmapPool.stats()

	// Mirror native_column_compaction.go: native compaction executes with
	// nativeOperationLocalReads == true and must stay on ReadAt without pooled
	// or private segment mmap.
	nativeCol := &Collection{
		db:                        fx.db,
		nativeOperationLocalReads: true,
	}

	rows, _, err := nativeCol.materializeColumnStoreCompactionRowsWithPreEvolGens(ctx, state, ColumnAssetReadIntegrityVerify, nil, false)
	if err != nil {
		t.Fatalf("native materializeColumnStoreCompactionRowsWithPreEvolGens: %v", err)
	}
	if len(rows) != fx.expectedRows {
		t.Fatalf("native materialized rows=%d want %d", len(rows), fx.expectedRows)
	}
	preGensDisk, err := nativeCol.columnStoreCompactionPreEvolutionGenerationsFromDisk(state, ColumnAssetReadIntegrityVerify)
	if err != nil {
		t.Fatalf("native columnStoreCompactionPreEvolutionGenerationsFromDisk: %v", err)
	}
	if len(preGensDisk) == 0 {
		t.Fatal("expected non-empty pre-evolution generations from native disk scan")
	}

	afterNativePool := globalColumnAssetMmapPool.stats()
	if afterNativePool.Mmaps != beforePool.Mmaps || afterNativePool.Hits != beforePool.Hits {
		t.Fatalf("native operation-local compaction touched global mmap pool: before=%+v after=%+v", beforePool, afterNativePool)
	}

	// Verify directly on an operation-local readCache configured identically to
	// native compaction that neither pooled nor private segment mmap is created.
	readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(rootDir, state.cfg.AssetManager.Namespace, ColumnAssetReadIntegrityVerify)
	if err != nil {
		t.Fatalf("newColumnPhysicalAssetReadCacheWithIntegrity: %v", err)
	}
	readCache.operationLocal = nativeCol.nativeOperationLocalReads
	readCache.returnViews = !nativeCol.nativeOperationLocalReads
	readCache.setCipherBound(resolveHandleColumnAssetCipher(nativeCol.db))
	defer func() { _ = readCache.close() }()

	if _, err := nativeCol.scanColumnPhysicalVisibleRowsAtSnapshotForTargetsWithReadCache(state.snap, state.catalog, state.meta.Name, state.baseRoot, state.cfg, true, nil, nil, ColumnAssetReadIntegrityVerify, ctx, &readCache, len(state.cfg.Columns)); err != nil {
		t.Fatalf("native scanColumnPhysicalVisibleRowsAtSnapshotForTargetsWithReadCache: %v", err)
	}
	preGens, err := nativeCol.columnStoreCompactionPreEvolutionGenerations(state, &readCache)
	if err != nil {
		t.Fatalf("native columnStoreCompactionPreEvolutionGenerations: %v", err)
	}
	if len(preGens) != len(preGensDisk) {
		t.Fatalf("preGens len=%d want %d", len(preGens), len(preGensDisk))
	}
	if readCache.mmapHits != 0 {
		t.Fatalf("native operation-local readCache.mmapHits=%d want 0", readCache.mmapHits)
	}
	if readCache.file != nil && (readCache.file.mmap != nil || readCache.file.poolLease != nil) {
		t.Fatalf("native operation-local primary reader unexpectedly created mmap (mmap=%v poolLease=%v)", readCache.file.mmap != nil, readCache.file.poolLease != nil)
	}
	for fid, reader := range readCache.files {
		if reader != nil && (reader.mmap != nil || reader.poolLease != nil) {
			t.Fatalf("native operation-local reader fileID=%d unexpectedly created mmap (mmap=%v poolLease=%v)", fid, reader.mmap != nil, reader.poolLease != nil)
		}
	}

	// Contrast: non-native compaction still activates mmap views on Unix.
	if i2MmapPoolPlatformSupportsMmap() {
		beforeNonNative := globalColumnAssetMmapPool.stats()
		nonNativeRows, _, err := fx.col.materializeColumnStoreCompactionRowsWithPreEvolGens(ctx, state, ColumnAssetReadIntegrityVerify, nil, false)
		if err != nil {
			t.Fatalf("non-native materializeColumnStoreCompactionRowsWithPreEvolGens: %v", err)
		}
		if len(nonNativeRows) != fx.expectedRows {
			t.Fatalf("non-native materialized rows=%d want %d", len(nonNativeRows), fx.expectedRows)
		}
		afterNonNative := globalColumnAssetMmapPool.stats()
		if afterNonNative.Mmaps <= beforeNonNative.Mmaps && afterNonNative.Hits <= beforeNonNative.Hits {
			t.Fatalf("expected non-native compaction to use mmap pool on Unix: before=%+v after=%+v", beforeNonNative, afterNonNative)
		}
	}
}

func BenchmarkColumnAssetAppendKinds_LargeMultiItem(b *testing.B) {
	devNull, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	if err != nil {
		b.Fatalf("open %s: %v", os.DevNull, err)
	}
	defer func() { _ = devNull.Close() }()

	cfg := *testTypedStorageCompatibilityConfig(ColumnRetainedPayloadNone)
	cfg.AssetManager = testTCAAssetManagerConfig("bench_append_large_multi")
	normalized, err := normalizeColumnStoreConfig("events", &cfg)
	if err != nil {
		b.Fatalf("normalizeColumnStoreConfig: %v", err)
	}
	items := []columnPhysicalAssetAppendItem{
		{payload: makeCompactionScratchPayload(512<<10+3, 0x11), kind: ColumnAssetKindTCS1PartImage, generation: 1, partID: 1},
		{payload: makeCompactionScratchPayload(1<<20+5, 0x22), kind: ColumnAssetKindTCS1Int64Values, generation: 1, partID: 2},
		{payload: makeCompactionScratchPayload(2<<20+7, 0x33), kind: ColumnAssetKindTCS1TypedColumnPart, generation: 1, partID: 3},
		{payload: makeCompactionScratchPayload(1<<20+11, 0x44), kind: ColumnAssetKindTCS1DictionaryCodes, generation: 1, partID: 4},
	}
	var totalBytes int64
	for _, it := range items {
		totalBytes += int64(len(it.payload))
	}
	appender := &columnPhysicalAssetSegmentAppender{
		cfg:    *normalized,
		fileID: columnAssetM12ASegmentFileID,
		file:   devNull,
	}

	b.ReportAllocs()
	b.SetBytes(totalBytes)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		appender.offset = 11 // odd offset forces alignment padding across items
		appender.failed = false
		if _, err := appender.appendKinds(items); err != nil {
			b.Fatalf("appendKinds: %v", err)
		}
	}
}

func BenchmarkMaterializeColumnStoreCompactionRows_LargePart(b *testing.B) {
	ctx := context.Background()
	fx := buildLargeTypedPartCompactionFixture(b, false, false, 4500)
	defer func() { _ = fx.db.Close() }()

	state, release, err := fx.col.loadColumnStoreCompactionState(ctx)
	if err != nil {
		b.Fatalf("loadColumnStoreCompactionState: %v", err)
	}
	defer release()

	warm, _, err := fx.col.materializeColumnStoreCompactionRowsWithPreEvolGens(ctx, state, ColumnAssetReadIntegrityVerify, nil, false)
	if err != nil {
		b.Fatalf("warmup materialize: %v", err)
	}
	if len(warm) != fx.expectedRows {
		b.Fatalf("warmup rows=%d want %d", len(warm), fx.expectedRows)
	}

	b.ReportAllocs()
	b.SetBytes(fx.maxTypedPartLen)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, _, err := fx.col.materializeColumnStoreCompactionRowsWithPreEvolGens(ctx, state, ColumnAssetReadIntegrityVerify, nil, false)
		if err != nil {
			b.Fatalf("materializeColumnStoreCompactionRowsWithPreEvolGens: %v", err)
		}
		if len(rows) != fx.expectedRows {
			b.Fatalf("rows=%d want %d", len(rows), fx.expectedRows)
		}
	}
}
