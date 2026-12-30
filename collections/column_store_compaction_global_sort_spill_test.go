package collections

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/tree-db/compress/s2"
	backenddb "treedb.dev/engine/db"
)

func TestGlobalSortSpillFrameHeader31BitValidation(t *testing.T) {
	t.Run("encode_boundaries", func(t *testing.T) {
		validCases := []struct {
			name       string
			payloadLen int64
			compressed bool
			wantHdr    uint32
		}{
			{
				name:       "zero_uncompressed",
				payloadLen: 0,
				compressed: false,
				wantHdr:    0,
			},
			{
				name:       "zero_compressed",
				payloadLen: 0,
				compressed: true,
				wantHdr:    globalSortSpillChunkCompressedFlag,
			},
			{
				name:       "one_uncompressed",
				payloadLen: 1,
				compressed: false,
				wantHdr:    1,
			},
			{
				name:       "max_31bit_uncompressed",
				payloadLen: 0x7fffffff,
				compressed: false,
				wantHdr:    0x7fffffff,
			},
			{
				name:       "max_31bit_compressed",
				payloadLen: 0x7fffffff,
				compressed: true,
				wantHdr:    0xffffffff,
			},
		}
		for _, tc := range validCases {
			t.Run(tc.name, func(t *testing.T) {
				got, err := encodeGlobalSortSpillFrameHeader(tc.payloadLen, tc.compressed)
				if err != nil {
					t.Fatalf("encodeGlobalSortSpillFrameHeader(%d, %v): unexpected error: %v", tc.payloadLen, tc.compressed, err)
				}
				if got != tc.wantHdr {
					t.Fatalf("encodeGlobalSortSpillFrameHeader(%d, %v) = 0x%08x want 0x%08x", tc.payloadLen, tc.compressed, got, tc.wantHdr)
				}
				gotCompressed := (got & globalSortSpillChunkCompressedFlag) != 0
				if gotCompressed != tc.compressed {
					t.Fatalf("compressed bit mismatch: got %v want %v (hdr=0x%08x)", gotCompressed, tc.compressed, got)
				}
				gotLen := int64(got &^ globalSortSpillChunkCompressedFlag)
				if gotLen != tc.payloadLen {
					t.Fatalf("decoded length=%d want %d (hdr=0x%08x)", gotLen, tc.payloadLen, got)
				}
			})
		}

		invalidCases := []struct {
			name       string
			payloadLen int64
			compressed bool
		}{
			{name: "negative", payloadLen: -1, compressed: false},
			{name: "bit31_boundary_uncompressed", payloadLen: 0x80000000, compressed: false},
			{name: "bit31_boundary_compressed", payloadLen: 0x80000000, compressed: true},
			{name: "max_uint32_uncompressed", payloadLen: math.MaxUint32, compressed: false},
			{name: "above_uint32_zero_wrap", payloadLen: int64(math.MaxUint32) + 1, compressed: false},
			{name: "above_uint32_nonzero_wrap", payloadLen: int64(math.MaxUint32) + 12345, compressed: false},
			{name: "above_uint32_compressed", payloadLen: int64(math.MaxUint32) + 1, compressed: true},
		}
		for _, tc := range invalidCases {
			t.Run(tc.name, func(t *testing.T) {
				got, err := encodeGlobalSortSpillFrameHeader(tc.payloadLen, tc.compressed)
				if err == nil {
					t.Fatalf("encodeGlobalSortSpillFrameHeader(%d, %v) succeeded with 0x%08x; want error", tc.payloadLen, tc.compressed, got)
				}
			})
		}
	})

	t.Run("validate_framed_header_boundaries", func(t *testing.T) {
		if err := validateGlobalSortSpillFramedChunkHeader(4, 0); err != nil {
			t.Fatalf("valid empty frame rejected: %v", err)
		}
		if err := validateGlobalSortSpillFramedChunkHeader(4+0x7fffffff, 0x7fffffff); err != nil {
			t.Fatalf("valid max 31-bit frame rejected: %v", err)
		}

		rejectCases := []struct {
			name      string
			framedLen int64
			rawHdr    uint32
		}{
			{name: "empty_buf", framedLen: 0, rawHdr: 0},
			{name: "short_header", framedLen: 3, rawHdr: 0},
			{name: "bit31_overflow_aliasing_flag", framedLen: 4 + 0x80000000, rawHdr: 0x80000000},
			{name: "bit31_overflow_zero_hdr", framedLen: 4 + 0x80000000, rawHdr: 0},
			{name: "uint32_wrap_overflow", framedLen: 4 + int64(math.MaxUint32) + 1, rawHdr: 0},
			{name: "compressed_bit_set_small", framedLen: 4 + 16, rawHdr: 16 | globalSortSpillChunkCompressedFlag},
			{name: "header_shorter_than_payload", framedLen: 4 + 16, rawHdr: 15},
			{name: "header_longer_than_payload", framedLen: 4 + 16, rawHdr: 17},
		}
		for _, tc := range rejectCases {
			t.Run(tc.name, func(t *testing.T) {
				if err := validateGlobalSortSpillFramedChunkHeader(tc.framedLen, tc.rawHdr); err == nil {
					t.Fatalf("validateGlobalSortSpillFramedChunkHeader(len=%d, hdr=0x%08x) succeeded; want error", tc.framedLen, tc.rawHdr)
				}
			})
		}
	})

	t.Run("appendFramedChunk_fail_closed_preserves_writer", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "guard.spill")
		fh, err := os.Create(path)
		if err != nil {
			t.Fatalf("create spill file: %v", err)
		}
		w := &globalSortSpillBucketWriter{
			path: path,
			file: fh,
			bw:   bufio.NewWriterSize(fh, 4096),
		}

		// Too short (< 4 bytes).
		if err := w.appendFramedChunk([]byte{1, 2, 3}, 1); err == nil {
			t.Fatalf("expected error for 3-byte framed chunk")
		}
		// Compressed flag set in header.
		badCompressed := make([]byte, 4+8)
		binary.LittleEndian.PutUint32(badCompressed[:4], 8|globalSortSpillChunkCompressedFlag)
		if err := w.appendFramedChunk(badCompressed, 2); err == nil {
			t.Fatalf("expected error for compressed-flag framed chunk")
		}
		// Header length mismatch.
		badLen := make([]byte, 4+8)
		binary.LittleEndian.PutUint32(badLen[:4], 7)
		if err := w.appendFramedChunk(badLen, 3); err == nil {
			t.Fatalf("expected error for mismatched-length framed chunk")
		}
		if w.rows != 0 {
			t.Fatalf("expected rows=0 after rejected frames, got %d", w.rows)
		}

		// Valid frame still succeeds and round-trips cleanly.
		want := []byte("valid-spill-payload")
		valid := make([]byte, 4+len(want))
		hdr, err := encodeGlobalSortSpillFrameHeader(int64(len(want)), false)
		if err != nil {
			t.Fatalf("encode header: %v", err)
		}
		binary.LittleEndian.PutUint32(valid[:4], hdr)
		copy(valid[4:], want)
		if err := w.appendFramedChunk(valid, 5); err != nil {
			t.Fatalf("appendFramedChunk valid: %v", err)
		}
		if err := w.close(); err != nil {
			t.Fatalf("close writer: %v", err)
		}
		if w.rows != 5 {
			t.Fatalf("rows=%d want 5", w.rows)
		}

		stream, err := openGlobalSortSpillStream(path)
		if err != nil {
			t.Fatalf("openGlobalSortSpillStream: %v", err)
		}
		defer func() { _ = stream.close() }()
		got, ok, err := stream.nextChunk()
		if err != nil || !ok || !bytes.Equal(got, want) {
			t.Fatalf("round-trip mismatch: ok=%v err=%v got=%q want=%q", ok, err, got, want)
		}
		if _, ok, err := stream.nextChunk(); err != nil || ok {
			t.Fatalf("expected EOF after single valid frame: ok=%v err=%v", ok, err)
		}
	})

	t.Run("validate_pre_framed_header_compressed_and_direct_write", func(t *testing.T) {
		if err := validateGlobalSortSpillPreFramedHeader(4+1, 1|globalSortSpillChunkCompressedFlag, true); err != nil {
			t.Fatalf("valid 1-byte compressed frame rejected: %v", err)
		}
		if err := validateGlobalSortSpillPreFramedHeader(4+0x7fffffff, 0xffffffff, true); err != nil {
			t.Fatalf("valid max 31-bit compressed frame rejected: %v", err)
		}

		rejectCases := []struct {
			name      string
			framedLen int64
			rawHdr    uint32
		}{
			{name: "short_header", framedLen: 3, rawHdr: globalSortSpillChunkCompressedFlag},
			{name: "empty_compressed_frame", framedLen: 4, rawHdr: globalSortSpillChunkCompressedFlag},
			{name: "missing_compressed_bit", framedLen: 4 + 16, rawHdr: 16},
			{name: "bit31_overflow", framedLen: 4 + 0x80000000, rawHdr: 0x80000000},
			{name: "uint32_wrap_overflow", framedLen: 4 + int64(math.MaxUint32) + 1, rawHdr: globalSortSpillChunkCompressedFlag},
			{name: "length_mismatch_short", framedLen: 4 + 16, rawHdr: 15 | globalSortSpillChunkCompressedFlag},
			{name: "length_mismatch_long", framedLen: 4 + 16, rawHdr: 17 | globalSortSpillChunkCompressedFlag},
		}
		for _, tc := range rejectCases {
			t.Run(tc.name, func(t *testing.T) {
				if err := validateGlobalSortSpillPreFramedHeader(tc.framedLen, tc.rawHdr, true); err == nil {
					t.Fatalf("validateGlobalSortSpillPreFramedHeader(len=%d, hdr=0x%08x, true) succeeded; want error", tc.framedLen, tc.rawHdr)
				}
			})
		}

		path := filepath.Join(t.TempDir(), "preframed_compressed.spill")
		fh, err := os.Create(path)
		if err != nil {
			t.Fatalf("create spill file: %v", err)
		}
		w := &globalSortSpillBucketWriter{
			path: path,
			file: fh,
			bw:   bufio.NewWriterSize(fh, 256), // tiny buffer so large compressed frame takes direct-write path
		}

		// Empty compressed frame must fail closed without incrementing rows.
		emptyComp := make([]byte, 4)
		binary.LittleEndian.PutUint32(emptyComp[:4], globalSortSpillChunkCompressedFlag)
		if err := w.appendPreFramedChunk(emptyComp, true, 3); err == nil {
			t.Fatalf("expected error for empty compressed pre-framed chunk")
		}
		// Header with compressed bit clear must fail closed when compressed=true.
		wrongFlag := make([]byte, 4+8)
		binary.LittleEndian.PutUint32(wrongFlag[:4], 8)
		if err := w.appendPreFramedChunk(wrongFlag, true, 4); err == nil {
			t.Fatalf("expected error for missing compressed bit when compressed=true")
		}
		if w.rows != 0 {
			t.Fatalf("expected rows=0 after rejected compressed frames, got %d", w.rows)
		}

		// Valid small buffered compressed frame + large direct-write compressed frame.
		rawSmall := bytes.Repeat([]byte("preframed-small-"), 128)
		compSmall := s2.Encode(nil, rawSmall)
		framedSmall := make([]byte, 4+len(compSmall))
		hdrSmall, err := encodeGlobalSortSpillFrameHeader(int64(len(compSmall)), true)
		if err != nil {
			t.Fatalf("encode small header: %v", err)
		}
		binary.LittleEndian.PutUint32(framedSmall[:4], hdrSmall)
		copy(framedSmall[4:], compSmall)

		// Build a compressed frame whose compressed length still exceeds bw.Size() (256 B).
		rawLarge := make([]byte, 8192)
		var x uint64 = 0x9e3779b97f4a7c15
		for i := 0; i < len(rawLarge); i += 16 {
			x ^= x << 13
			x ^= x >> 7
			x ^= x << 17
			if i%32 == 0 {
				binary.LittleEndian.PutUint64(rawLarge[i:], x)
			}
		}
		compLarge := s2.Encode(nil, rawLarge)
		if len(compLarge)+4 < w.bw.Size() {
			t.Fatalf("expected direct-write compressed frame >= %d bytes, got %d", w.bw.Size(), len(compLarge)+4)
		}
		framedLarge := make([]byte, 4+len(compLarge))
		hdrLarge, err := encodeGlobalSortSpillFrameHeader(int64(len(compLarge)), true)
		if err != nil {
			t.Fatalf("encode large header: %v", err)
		}
		binary.LittleEndian.PutUint32(framedLarge[:4], hdrLarge)
		copy(framedLarge[4:], compLarge)

		if err := w.appendPreFramedChunk(framedSmall, true, 5); err != nil {
			t.Fatalf("appendPreFramedChunk small compressed: %v", err)
		}
		if err := w.appendPreFramedChunk(framedLarge, true, 7); err != nil {
			t.Fatalf("appendPreFramedChunk large compressed: %v", err)
		}
		if err := w.close(); err != nil {
			t.Fatalf("close writer: %v", err)
		}
		if w.rows != 12 {
			t.Fatalf("rows=%d want 12", w.rows)
		}

		stream, err := openGlobalSortSpillStream(path)
		if err != nil {
			t.Fatalf("openGlobalSortSpillStream: %v", err)
		}
		defer func() { _ = stream.close() }()
		for idx, want := range [][]byte{rawSmall, rawLarge} {
			got, ok, err := stream.nextChunk()
			if err != nil || !ok || !bytes.Equal(got, want) {
				t.Fatalf("compressed pre-framed chunk %d mismatch: ok=%v err=%v len=%d want=%d", idx, ok, err, len(got), len(want))
			}
		}
		if _, ok, err := stream.nextChunk(); err != nil || ok {
			t.Fatalf("expected EOF: ok=%v err=%v", ok, err)
		}
	})

	t.Run("resolve_limit_clamping_and_batch_sizing", func(t *testing.T) {
		prev := globalSortSpillMaxFramePayloadBytesOverride
		defer func() { globalSortSpillMaxFramePayloadBytesOverride = prev }()

		globalSortSpillMaxFramePayloadBytesOverride = 0
		if got := resolveGlobalSortSpillMaxFramePayloadBytes(); got != defaultGlobalSortSpillMaxFramePayloadBytes {
			t.Fatalf("default limit=%d want %d", got, defaultGlobalSortSpillMaxFramePayloadBytes)
		}
		globalSortSpillMaxFramePayloadBytesOverride = 4 << 10
		if got := resolveGlobalSortSpillMaxFramePayloadBytes(); got != 4<<10 {
			t.Fatalf("override limit=%d want %d", got, 4<<10)
		}
		globalSortSpillMaxFramePayloadBytesOverride = globalSortSpillMaxFramePayloadBytes + 1024
		if got := resolveGlobalSortSpillMaxFramePayloadBytes(); got != globalSortSpillMaxFramePayloadBytes {
			t.Fatalf("clamped limit=%d want %d", got, globalSortSpillMaxFramePayloadBytes)
		}

		// Shrink must strictly decrease any curCount > 1 and stay >= 1.
		for _, cur := range []int{2, 3, 10, 1000} {
			next := shrinkGlobalSortSpillBatchCount(cur, 10000, 4096)
			if next < 1 || next >= cur {
				t.Fatalf("shrink(%d) = %d; want in [1, %d)", cur, next, cur)
			}
		}
		if next := shrinkGlobalSortSpillBatchCount(1, 10000, 4096); next != 1 {
			t.Fatalf("shrink(1) = %d; want 1", next)
		}

		// Oversized reusable spill buffers are released while normal buffers are retained.
		smallBuf := make([]byte, 0, 4<<20)
		if got := maybeReleaseOversizedSpillBuf(smallBuf, 4<<10); got == nil {
			t.Fatalf("expected 4 MiB buffer to be retained under 8 MiB floor")
		}
		hugeBuf := make([]byte, 0, 9<<20)
		if got := maybeReleaseOversizedSpillBuf(hugeBuf, 4<<10); got != nil {
			t.Fatalf("expected 9 MiB buffer to be released under 8 MiB retention cap")
		}

		// encodedDeclaredValueBinarySize must match encodeDeclaredValueBinary byte-for-byte.
		vals := []columnDeclaredValue{
			{Present: false, Type: ColumnStoreValueBytes},
			{Present: true, Null: true, Type: ColumnStoreValueBytes},
			{Present: true, Type: ColumnStoreValueInt64, Int64: 42},
			{Present: true, Type: ColumnStoreValueString, String: strings.Repeat("s", 300)},
			{Present: true, Type: ColumnStoreValueBytes, Bytes: bytes.Repeat([]byte{0xab}, 200)},
			{Present: true, Type: ColumnStoreValueFloat32Vector, Float32Vector: []float32{1, 2, 3}},
			{Present: true, Type: ColumnStoreValueUint32List, Uint32List: []uint32{7, 8}},
			{Present: true, Type: ColumnStoreValueStringList, StringList: []string{"a", strings.Repeat("b", 150)}},
			{Present: true, Type: ColumnStoreValueAdjacencyList, AdjacencyList: []uint32{1, 2, 3, 4}},
		}
		for i, dv := range vals {
			encoded := encodeDeclaredValueBinary(nil, dv)
			if got := encodedDeclaredValueBinarySize(dv); got != int64(len(encoded)) {
				t.Fatalf("val[%d] encodedDeclaredValueBinarySize=%d want %d", i, got, len(encoded))
			}
		}
	})
}

func TestGlobalSortSpillScatterSubChunkSplitEndToEnd(t *testing.T) {
	type expectedRow struct {
		counterID int64
		eventDate string
		userID    int64
		url       string
		noteNull  bool
		note      string
	}

	buildDataset := func(t *testing.T, col *Collection, numParts, rowsPerPart int) []expectedRow {
		t.Helper()
		expected := make([]expectedRow, 0, numParts*rowsPerPart)
		rowID := 0
		for p := 0; p < numParts; p++ {
			ids := make([][]byte, rowsPerPart)
			docs := make([][]byte, rowsPerPart)
			for r := 0; r < rowsPerPart; r++ {
				cid := int64((r*7 + p*3) % 48)
				if r%19 == 0 {
					cid = 17
				}
				dt := fmt.Sprintf("2025-03-%02d", (rowID%28)+1)
				uid := int64(100000 + rowID*13)
				// Mix medium unique strings and occasional wide ~1.6 KiB strings so
				// variable-width payloads exceed the 4 KiB frame threshold within a
				// single input part's bucket scatter.
				var url string
				if rowID%23 == 0 {
					url = fmt.Sprintf("https://example.com/wide/%06d/%s", rowID, strings.Repeat("w", 1600))
				} else {
					url = fmt.Sprintf("https://example.com/p%02d/r%04d/%s", p, r, strings.Repeat("u", 180))
				}
				noteNull := rowID%5 == 0
				note := ""
				if !noteNull {
					note = fmt.Sprintf("note-%05d-%s", rowID, strings.Repeat("n", 96))
				}
				expected = append(expected, expectedRow{
					counterID: cid,
					eventDate: dt,
					userID:    uid,
					url:       url,
					noteNull:  noteNull,
					note:      note,
				})
				ids[r] = []byte(fmt.Sprintf("doc-%06d", rowID))
				docObj := map[string]any{
					"CounterID": cid,
					"EventDate": dt,
					"UserID":    uid,
					"URL":       url,
					"Note":      note,
				}
				if noteNull {
					docObj["Note"] = nil
				}
				raw, err := json.Marshal(docObj)
				if err != nil {
					t.Fatalf("marshal row %d: %v", rowID, err)
				}
				docs[r] = raw
				rowID++
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch part %d: %v", p, err)
			}
		}
		sort.Slice(expected, func(i, j int) bool {
			if expected[i].counterID != expected[j].counterID {
				return expected[i].counterID < expected[j].counterID
			}
			if expected[i].eventDate != expected[j].eventDate {
				return expected[i].eventDate < expected[j].eventDate
			}
			return expected[i].userID < expected[j].userID
		})
		return expected
	}

	scanAllRows := func(t *testing.T, ctx context.Context, col *Collection) []expectedRow {
		t.Helper()
		var got []expectedRow
		readStr := func(col ProjectedColumnSlice, r int) string {
			if len(col.Dict) > 0 && len(col.DictCodes) > r {
				return col.Dict[col.DictCodes[r]]
			}
			return col.Strings[r]
		}
		_, err := col.ScanProjectedColumnsParallel(ctx, []string{"CounterID", "EventDate", "UserID", "URL", "Note"}, ColumnarBatchScanOptions{
			Workers: 1,
		}, func(_ int, batch *ProjectedColumnBatch) error {
			cids := batch.Columns[0]
			dates := batch.Columns[1]
			uids := batch.Columns[2]
			urls := batch.Columns[3]
			notes := batch.Columns[4]
			for i := 0; i < batch.Rows; i++ {
				noteNull := notes.Valid != nil && !notes.Valid[i]
				note := ""
				if !noteNull {
					note = readStr(notes, i)
				}
				got = append(got, expectedRow{
					counterID: cids.Int64s[i],
					eventDate: readStr(dates, i),
					userID:    uids.Int64s[i],
					url:       readStr(urls, i),
					noteNull:  noteNull,
					note:      note,
				})
			}
			return nil
		})
		if err != nil {
			t.Fatalf("ScanProjectedColumnsParallel: %v", err)
		}
		return got
	}

	const (
		numParts    = 6
		rowsPerPart = 120
		totalRows   = numParts * rowsPerPart
		targetRows  = 240
		// Tiny budget forces Phase 1 spill path (never in-mem fast path).
		forceSpillBudget = 1
	)

	// Baseline compaction with default 64 MiB spill frame limit (1 frame per non-empty part/bucket).
	ctx := context.Background()
	prevOverride := globalSortSpillMaxFramePayloadBytesOverride
	defer func() { globalSortSpillMaxFramePayloadBytesOverride = prevOverride }()

	globalSortSpillMaxFramePayloadBytesOverride = 0
	refDir := t.TempDir()
	refDB := openGlobalSortCompactTestDB(t, refDir)
	defer func() { _ = refDB.Close() }()
	refMgr := NewCollectionManager(refDB)
	defer func() { _ = refMgr.Close() }()
	refCol := createGlobalSortHitsSchemaCollection(t, refMgr, "spill_split_ref", false)
	wantRows := buildDataset(t, refCol, numParts, rowsPerPart)

	refSpillBefore := globalSortMergePhase1ScatterSpillChunks.Load()
	refInMemBefore := globalSortMergePhase1ScatterInMemCompactions.Load()
	compacted, partsBefore, refPartsAfter, rowsCompacted, _, err := runGlobalSortMergeCompact(ctx, refCol, targetRows, forceSpillBudget)
	if err != nil {
		t.Fatalf("baseline compact: %v", err)
	}
	if !compacted || partsBefore != numParts || rowsCompacted != totalRows {
		t.Fatalf("baseline compact: compacted=%v partsBefore=%d rowsCompacted=%d want true/%d/%d",
			compacted, partsBefore, rowsCompacted, numParts, totalRows)
	}
	refSpillChunks := globalSortMergePhase1ScatterSpillChunks.Load() - refSpillBefore
	if gotInMem := globalSortMergePhase1ScatterInMemCompactions.Load() - refInMemBefore; gotInMem != 0 {
		t.Fatalf("baseline expected 0 in-mem compactions with forceSpillBudget, got %d", gotInMem)
	}
	if refSpillChunks == 0 {
		t.Fatalf("baseline expected >0 spill chunks")
	}
	refGot := scanAllRows(t, ctx, refCol)
	if len(refGot) != len(wantRows) {
		t.Fatalf("baseline scan rows=%d want %d", len(refGot), len(wantRows))
	}

	subtests := []struct {
		name              string
		framePayloadLimit int64
	}{
		{name: "4KiB_multi_row_subchunks", framePayloadLimit: 4 << 10},
		{name: "64B_single_row_above_target_budget", framePayloadLimit: 64},
	}

	for _, tc := range subtests {
		t.Run(tc.name, func(t *testing.T) {
			globalSortSpillMaxFramePayloadBytesOverride = tc.framePayloadLimit
			defer func() { globalSortSpillMaxFramePayloadBytesOverride = 0 }()

			dir := t.TempDir()
			d := openGlobalSortCompactTestDB(t, dir)
			mgr := NewCollectionManager(d)
			col := createGlobalSortHitsSchemaCollection(t, mgr, "spill_split_case", false)
			buildDataset(t, col, numParts, rowsPerPart)

			spillBefore := globalSortMergePhase1ScatterSpillChunks.Load()
			inMemBefore := globalSortMergePhase1ScatterInMemCompactions.Load()
			compacted, partsBefore, partsAfter, rowsCompacted, _, err := runGlobalSortMergeCompact(ctx, col, targetRows, forceSpillBudget)
			if err != nil {
				_ = mgr.Close()
				_ = d.Close()
				t.Fatalf("compact(limit=%d): %v", tc.framePayloadLimit, err)
			}
			if !compacted || partsBefore != numParts || rowsCompacted != totalRows {
				_ = mgr.Close()
				_ = d.Close()
				t.Fatalf("compact(limit=%d): compacted=%v partsBefore=%d rowsCompacted=%d want true/%d/%d",
					tc.framePayloadLimit, compacted, partsBefore, rowsCompacted, numParts, totalRows)
			}
			if partsAfter != refPartsAfter {
				_ = mgr.Close()
				_ = d.Close()
				t.Fatalf("partsAfter=%d want %d (baseline)", partsAfter, refPartsAfter)
			}
			inMemCount := globalSortMergePhase1ScatterInMemCompactions.Load() - inMemBefore
			spillChunks := globalSortMergePhase1ScatterSpillChunks.Load() - spillBefore
			if inMemCount != 0 {
				_ = mgr.Close()
				_ = d.Close()
				t.Fatalf("expected 0 in-mem compactions, got %d", inMemCount)
			}
			// Splitting must produce strictly more scatter spill frames than the
			// unsplit baseline (proving a single input part emitted multiple frames
			// per bucket).
			if spillChunks <= refSpillChunks*2 {
				_ = mgr.Close()
				_ = d.Close()
				t.Fatalf("expected multi-frame scatter splitting: got spillChunks=%d baseline=%d", spillChunks, refSpillChunks)
			}

			// Reopen to verify durability and exact parity with baseline.
			if err := mgr.Close(); err != nil {
				_ = d.Close()
				t.Fatalf("mgr.Close: %v", err)
			}
			if err := d.Close(); err != nil {
				t.Fatalf("d.Close: %v", err)
			}
			d2, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
			if err != nil {
				t.Fatalf("reopen db: %v", err)
			}
			defer func() { _ = d2.Close() }()
			mgr2 := NewCollectionManager(d2)
			defer func() { _ = mgr2.Close() }()
			col2, err := mgr2.OpenCollection("spill_split_case")
			if err != nil {
				t.Fatalf("reopen collection: %v", err)
			}

			gotRows := scanAllRows(t, ctx, col2)
			if len(gotRows) != len(wantRows) {
				t.Fatalf("reopened scan rows=%d want %d", len(gotRows), len(wantRows))
			}
			// Sort both slices and compare exact row multiset, AND verify exact
			// match against the baseline's emitted row order.
			if len(gotRows) != len(refGot) {
				t.Fatalf("gotRows=%d refGot=%d", len(gotRows), len(refGot))
			}
			for i := range gotRows {
				if gotRows[i] != refGot[i] {
					t.Fatalf("row %d mismatch vs baseline:\n got=%+v\nwant=%+v", i, gotRows[i], refGot[i])
				}
			}
			gotSorted := append([]expectedRow(nil), gotRows...)
			sort.Slice(gotSorted, func(i, j int) bool {
				if gotSorted[i].counterID != gotSorted[j].counterID {
					return gotSorted[i].counterID < gotSorted[j].counterID
				}
				if gotSorted[i].eventDate != gotSorted[j].eventDate {
					return gotSorted[i].eventDate < gotSorted[j].eventDate
				}
				return gotSorted[i].userID < gotSorted[j].userID
			})
			for i := range wantRows {
				if gotSorted[i] != wantRows[i] {
					t.Fatalf("sorted row %d mismatch:\n got=%+v\nwant=%+v", i, gotSorted[i], wantRows[i])
				}
			}

			// Selective query on CounterID=17 must return exact count and prune parts.
			preds := []ColumnZonePredicate{{Column: "CounterID", Op: ColumnZoneOpEq, IntVal: 17}}
			var matched atomic.Int64
			stats, err := col2.ScanProjectedColumnsParallel(ctx, []string{"CounterID"}, ColumnarBatchScanOptions{
				Workers:        2,
				ZonePredicates: preds,
			}, func(_ int, batch *ProjectedColumnBatch) error {
				cids := batch.Columns[0]
				var local int64
				for i := 0; i < batch.Rows; i++ {
					if cids.Int64s[i] == 17 {
						local++
					}
				}
				matched.Add(local)
				return nil
			})
			if err != nil {
				t.Fatalf("selective scan: %v", err)
			}
			wantMatched := 0
			for _, r := range wantRows {
				if r.counterID == 17 {
					wantMatched++
				}
			}
			if got := int(matched.Load()); got != wantMatched {
				t.Fatalf("selective matched=%d want %d", got, wantMatched)
			}
			if partsAfter > 1 && stats.PartsPruned == 0 {
				t.Fatalf("expected PartsPruned > 0 for CounterID=17 across %d parts, got scanned=%d pruned=%d",
					partsAfter, stats.PartsScanned, stats.PartsPruned)
			}
		})
	}
}

func TestGlobalSortExternalRunSpillFrameSplitRoundTrip(t *testing.T) {
	prevOverride := globalSortSpillMaxFramePayloadBytesOverride
	globalSortSpillMaxFramePayloadBytesOverride = 2 << 10 // 2 KiB
	defer func() { globalSortSpillMaxFramePayloadBytesOverride = prevOverride }()

	cols := []ColumnStoreColumn{
		{Name: "CounterID", ValueType: ColumnStoreValueInt64},
		{Name: "Payload", ValueType: ColumnStoreValueString},
	}

	buildSortedBucket := func(startID, count, step int) (*compactSortBucket, []uint32) {
		b := newCompactSortBucket(cols, count)
		order := make([]uint32, count)
		for i := 0; i < count; i++ {
			cid := int64(startID + i*step)
			id := fmt.Sprintf("run-id-%06d", cid)
			b.idArena = append(b.idArena, id...)
			b.idOffsets = append(b.idOffsets, uint32(len(b.idArena)))
			b.cols[0].i64 = append(b.cols[0].i64, cid)
			var payload string
			if i%17 == 0 {
				// Wider than the 2 KiB target frame threshold to exercise single-row fallback.
				payload = fmt.Sprintf("wide-%06d-%s", cid, strings.Repeat("x", 2600))
			} else {
				payload = fmt.Sprintf("norm-%06d-%s", cid, strings.Repeat("y", 220))
			}
			code, _, err := b.cols[1].strDict.intern([]byte(payload))
			if err != nil {
				t.Fatalf("intern: %v", err)
			}
			b.cols[1].codes = append(b.cols[1].codes, code)
			b.rows++
			order[i] = uint32(i)
		}
		b.sealDictionaries()
		b.recomputeEstimatedBytes()
		return b, order
	}

	inspectFrames := func(t *testing.T, path string, maxMultiRowPayload int) (frameCount int, compressedFrames int, decoded *compactSortBucket) {
		t.Helper()
		rawBytes, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read spill file %s: %v", path, err)
		}
		decoded = newCompactSortBucket(cols, 0)
		var scratch globalSortSpillDecodeScratch
		off := 0
		for off < len(rawBytes) {
			if len(rawBytes)-off < 4 {
				t.Fatalf("truncated frame header at offset %d", off)
			}
			hdr := binary.LittleEndian.Uint32(rawBytes[off : off+4])
			compressed := (hdr & globalSortSpillChunkCompressedFlag) != 0
			payloadLen := int(hdr &^ globalSortSpillChunkCompressedFlag)
			off += 4
			if payloadLen > len(rawBytes)-off {
				t.Fatalf("frame %d truncated payload: need %d have %d", frameCount, payloadLen, len(rawBytes)-off)
			}
			payload := rawBytes[off : off+payloadLen]
			off += payloadLen
			rawPayload := payload
			if compressed {
				compressedFrames++
				var decErr error
				rawPayload, decErr = s2.Decode(nil, payload)
				if decErr != nil {
					t.Fatalf("s2.Decode frame %d: %v", frameCount, decErr)
				}
				if payloadLen >= len(rawPayload) {
					t.Fatalf("compressed frame %d did not shrink payload: comp=%d raw=%d", frameCount, payloadLen, len(rawPayload))
				}
			}
			rowsBefore := decoded.rows
			if err := decodeGlobalSortSpillChunkIntoBucket(rawPayload, decoded, &scratch); err != nil {
				t.Fatalf("decode frame %d: %v", frameCount, err)
			}
			frameRows := decoded.rows - rowsBefore
			if frameRows > 1 && len(rawPayload) > maxMultiRowPayload {
				t.Fatalf("multi-row frame %d exceeded budget: rows=%d rawPayloadLen=%d max=%d",
					frameCount, frameRows, len(rawPayload), maxMultiRowPayload)
			}
			frameCount++
		}
		if off != len(rawBytes) {
			t.Fatalf("trailing bytes: off=%d len=%d", off, len(rawBytes))
		}
		// Verify globalSortSpillStream reads the exact same number of frames cleanly.
		stream, err := openGlobalSortSpillStream(path)
		if err != nil {
			t.Fatalf("openGlobalSortSpillStream: %v", err)
		}
		defer func() { _ = stream.close() }()
		streamFrames := 0
		for {
			_, ok, err := stream.nextChunk()
			if err != nil {
				t.Fatalf("stream.nextChunk(%d): %v", streamFrames, err)
			}
			if !ok {
				break
			}
			streamFrames++
		}
		if streamFrames != frameCount {
			t.Fatalf("streamFrames=%d want %d", streamFrames, frameCount)
		}
		return frameCount, compressedFrames, decoded
	}

	tmpDir := t.TempDir()
	runPaths := make([]string, 3)
	for r := 0; r < 3; r++ {
		b, order := buildSortedBucket(r, 60, 3)
		p := filepath.Join(tmpDir, fmt.Sprintf("run_%d.spill", r))
		var scratch globalSortSpillEncodeScratch
		// Single chunkRows=1000 batch must still split into many <=2 KiB frames.
		if err := writeSortedExternalRunFile(p, b, order, 1000, &scratch); err != nil {
			t.Fatalf("writeSortedExternalRunFile(%d): %v", r, err)
		}
		frames, compressedFrames, decoded := inspectFrames(t, p, 2<<10)
		if frames <= 4 {
			t.Fatalf("run %d expected >4 split frames from 1 chunkRows batch, got %d", r, frames)
		}
		if compressedFrames == 0 {
			t.Fatalf("run %d expected S2-compressed frames for compressible string payloads, got 0/%d", r, frames)
		}
		if decoded.rows != b.rows {
			t.Fatalf("run %d decoded rows=%d want %d", r, decoded.rows, b.rows)
		}
		for i := 0; i < b.rows; i++ {
			gotC0, wantC0 := decoded.cols[0].valueAt(i), b.cols[0].valueAt(i)
			gotC1, wantC1 := decoded.cols[1].valueAt(i), b.cols[1].valueAt(i)
			if !bytes.Equal(decoded.idAt(i), b.idAt(i)) ||
				gotC0.Present != wantC0.Present || gotC0.Int64 != wantC0.Int64 ||
				gotC1.Present != wantC1.Present || gotC1.String != wantC1.String {
				t.Fatalf("run %d row %d mismatch", r, i)
			}
		}
		runPaths[r] = p
	}

	// Merge the 3 run files via mergeExternalRunBatchToRunFile and verify it also
	// emits split frames and preserves exact global sort order.
	mergedPath := filepath.Join(tmpDir, "merged.spill")
	err := mergeExternalRunBatchToRunFile(
		context.Background(),
		runPaths,
		mergedPath,
		cols,
		[]int{0},
		[]ColumnSortDirection{ColumnSortAscending},
		1000,
		1<<20,
		len(runPaths),
	)
	if err != nil {
		t.Fatalf("mergeExternalRunBatchToRunFile: %v", err)
	}
	mergedFrames, mergedCompressed, mergedDecoded := inspectFrames(t, mergedPath, 2<<10)
	if mergedFrames <= 10 {
		t.Fatalf("expected >10 split frames from merged run, got %d", mergedFrames)
	}
	if mergedCompressed == 0 {
		t.Fatalf("expected S2-compressed frames in merged run, got 0/%d", mergedFrames)
	}
	if mergedDecoded.rows != 180 {
		t.Fatalf("merged rows=%d want 180", mergedDecoded.rows)
	}
	for i := 0; i < 180; i++ {
		gotID := string(mergedDecoded.idAt(i))
		wantID := fmt.Sprintf("run-id-%06d", i)
		if gotID != wantID {
			t.Fatalf("merged row %d id=%q want %q", i, gotID, wantID)
		}
		gotCID := mergedDecoded.cols[0].valueAt(i).Int64
		if gotCID != int64(i) {
			t.Fatalf("merged row %d CounterID=%d want %d", i, gotCID, i)
		}
		var wantPayload string
		if (i/3)%17 == 0 {
			wantPayload = fmt.Sprintf("wide-%06d-%s", i, strings.Repeat("x", 2600))
		} else {
			wantPayload = fmt.Sprintf("norm-%06d-%s", i, strings.Repeat("y", 220))
		}
		gotPayload := mergedDecoded.cols[1].valueAt(i).String
		if gotPayload != wantPayload {
			t.Fatalf("merged row %d Payload mismatch: got len=%d want len=%d", i, len(gotPayload), len(wantPayload))
		}
	}
}

func TestGlobalSortSpillSharedDictionaryAvoidsSingleRowExplosion(t *testing.T) {
	t.Run("scatter_writer_shared_dict_single_frame_and_outlier_recovery", func(t *testing.T) {
		cols := []ColumnStoreColumn{
			{Name: "CounterID", ValueType: ColumnStoreValueInt64},
			{Name: "Payload", ValueType: ColumnStoreValueString, Dictionary: true},
		}
		colRoutes := []insertOnlyColumnRoute{
			{isTyped: true, srcIdx: 0},
			{isTyped: true, srcIdx: 1},
		}

		runCase := func(t *testing.T, withLeadingOutlier bool, maxFramePayload int64, maxAllowedFrames int) {
			t.Helper()
			const normalRows = 1024
			totalRows := normalRows
			if withLeadingOutlier {
				totalRows++
			}

			// 3 shared dictionary strings totaling ~27 KiB (>50% and <100% of a
			// 48 KiB frame budget), repeated across 1,024 rows.
			sharedDict := []string{
				"dict-a-" + strings.Repeat("A", 9<<10),
				"dict-b-" + strings.Repeat("B", 9<<10),
				"dict-c-" + strings.Repeat("C", 9<<10),
			}
			dict := append([]string(nil), sharedDict...)
			outlierCode := int64(-1)
			if withLeadingOutlier {
				outlierCode = int64(len(dict))
				// Exceeds maxFramePayload so row 0 forces shrinking to subCount=1.
				dict = append(dict, "outlier-"+strings.Repeat("Z", int(maxFramePayload)+4096))
			}

			cids := make([]int64, totalRows)
			codes := make([]int64, totalRows)
			refs := make([]spillRowRef, totalRows)
			for i := 0; i < totalRows; i++ {
				cids[i] = int64(i)
				if withLeadingOutlier && i == 0 {
					codes[i] = outlierCode
				} else {
					codes[i] = int64(i % len(sharedDict))
				}
				refs[i] = spillRowRef{physRow: uint32(i), partRow: uint32(i)}
			}

			partIDs := &globalSortPartIDs{
				isDenseRange: true,
				baseID:       1000,
			}
			partBuf := &globalSortTypedPartBuffer{
				rows: totalRows,
				columns: []globalSortTypedPartCol{
					{colName: "CounterID", kind: gsPartColInt64, i64: cids},
					{colName: "Payload", kind: gsPartColString, i64: codes, dictByCode: dict},
				},
			}
			// Simulate a large input part (> maxFramePayload) so the estimator path runs.
			partEstBytes := estimateGlobalSortTypedPartBufferBytes(partBuf) + maxFramePayload*2

			path := filepath.Join(t.TempDir(), "shared_dict.spill")
			fh, err := os.Create(path)
			if err != nil {
				t.Fatalf("create spill file: %v", err)
			}
			w := &globalSortSpillBucketWriter{
				path: path,
				file: fh,
				bw:   bufio.NewWriterSize(fh, 4096),
			}
			var chunkRaw []byte
			var encodeScratch globalSortSpillEncodeScratch
			_, chunksWritten, err := writeGlobalSortScatterBucketSpillChunks(
				w,
				chunkRaw,
				maxFramePayload,
				partEstBytes,
				cols,
				colRoutes,
				partIDs,
				nil,
				partBuf,
				refs,
				&encodeScratch,
			)
			if err != nil {
				_ = w.close()
				t.Fatalf("writeGlobalSortScatterBucketSpillChunks: %v", err)
			}
			if err := w.close(); err != nil {
				t.Fatalf("close writer: %v", err)
			}
			if w.rows != totalRows {
				t.Fatalf("writer rows=%d want %d", w.rows, totalRows)
			}
			if chunksWritten < 1 || chunksWritten > maxAllowedFrames {
				t.Fatalf("chunksWritten=%d want in [1, %d] (single-row frame explosion regression)", chunksWritten, maxAllowedFrames)
			}

			// Verify every row round-trips identically through globalSortSpillStream.
			stream, err := openGlobalSortSpillStream(path)
			if err != nil {
				t.Fatalf("openGlobalSortSpillStream: %v", err)
			}
			defer func() { _ = stream.close() }()
			decoded := newCompactSortBucket(cols, totalRows)
			var decScratch globalSortSpillDecodeScratch
			streamFrames := 0
			for {
				raw, ok, err := stream.nextChunk()
				if err != nil {
					t.Fatalf("nextChunk(%d): %v", streamFrames, err)
				}
				if !ok {
					break
				}
				if err := decodeGlobalSortSpillChunkIntoBucket(raw, decoded, &decScratch); err != nil {
					t.Fatalf("decode frame %d: %v", streamFrames, err)
				}
				streamFrames++
			}
			if streamFrames != chunksWritten {
				t.Fatalf("streamFrames=%d want %d", streamFrames, chunksWritten)
			}
			if decoded.rows != totalRows {
				t.Fatalf("decoded rows=%d want %d", decoded.rows, totalRows)
			}
			for i := 0; i < totalRows; i++ {
				gotCID := decoded.cols[0].valueAt(i).Int64
				if gotCID != cids[i] {
					t.Fatalf("row %d CounterID=%d want %d", i, gotCID, cids[i])
				}
				gotStr := decoded.cols[1].valueAt(i).String
				wantStr := dict[codes[i]]
				if gotStr != wantStr {
					t.Fatalf("row %d Payload mismatch: len=%d want len=%d", i, len(gotStr), len(wantStr))
				}
			}
		}

		// 1,024 rows sharing ~27 KiB dictionary + ~18 KiB per-row IDs/scalars fits in
		// ONE <=48 KiB frame (previously over-estimated at ~28 MiB -> 1,024 frames).
		t.Run("pure_shared_dict_single_frame", func(t *testing.T) {
			runCase(t, false, 48<<10, 2)
		})

		// Leading outlier row >48 KiB forces subCount=1 on row 0; remaining 1,024 rows
		// sharing a ~27 KiB (>50% budget) dictionary must still recover quickly instead
		// of emitting 1,024 single-row frames.
		t.Run("leading_outlier_then_shared_dict_recovers", func(t *testing.T) {
			runCase(t, true, 48<<10, 8)
		})
	})

	t.Run("end_to_end_compaction_shared_dict_no_explosion", func(t *testing.T) {
		ctx := context.Background()
		prevOverride := globalSortSpillMaxFramePayloadBytesOverride
		// 48 KiB frame budget; each part has 512 rows sharing a ~30 KiB dictionary
		// (>50% and <100% of frame budget).
		globalSortSpillMaxFramePayloadBytesOverride = 48 << 10
		defer func() { globalSortSpillMaxFramePayloadBytesOverride = prevOverride }()

		dir := t.TempDir()
		d := openGlobalSortCompactTestDB(t, dir)
		defer func() { _ = d.Close() }()
		mgr := NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()

		col := createGlobalSortPayloadSchemaCollection(t, mgr, "shared_dict_compact", false)
		sharedPayloads := []string{
			"shared-0-" + strings.Repeat("p", 10<<10),
			"shared-1-" + strings.Repeat("q", 10<<10),
			"shared-2-" + strings.Repeat("r", 10<<10),
		}
		const (
			numParts    = 2
			rowsPerPart = 512
			totalRows   = numParts * rowsPerPart
		)
		for p := 0; p < numParts; p++ {
			ids := make([][]byte, rowsPerPart)
			docs := make([][]byte, rowsPerPart)
			for r := 0; r < rowsPerPart; r++ {
				globalIdx := p*rowsPerPart + r
				cid := int64((r*5 + p) % 16)
				dt := fmt.Sprintf("2025-04-%02d", (r%28)+1)
				uid := int64(globalIdx)
				payload := sharedPayloads[globalIdx%len(sharedPayloads)]
				ids[r] = []byte(fmt.Sprintf("sd-%06d", globalIdx))
				raw, err := json.Marshal(map[string]any{
					"CounterID": cid,
					"EventDate": dt,
					"UserID":    uid,
					"Payload":   payload,
				})
				if err != nil {
					t.Fatalf("marshal %d: %v", globalIdx, err)
				}
				docs[r] = raw
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch part %d: %v", p, err)
			}
		}

		spillBefore := globalSortMergePhase1ScatterSpillChunks.Load()
		inMemBefore := globalSortMergePhase1ScatterInMemCompactions.Load()
		// Force Phase 1 spill path (budget=1) with targetRows=totalRows so all rows
		// route to 1 bucket per part (2 scatter frames expected instead of 1,024!).
		compacted, partsBefore, _, rowsCompacted, _, err := runGlobalSortMergeCompact(ctx, col, totalRows, 1)
		if err != nil {
			t.Fatalf("compact: %v", err)
		}
		if !compacted || partsBefore != numParts || rowsCompacted != totalRows {
			t.Fatalf("compact: compacted=%v partsBefore=%d rowsCompacted=%d want true/%d/%d",
				compacted, partsBefore, rowsCompacted, numParts, totalRows)
		}
		if gotInMem := globalSortMergePhase1ScatterInMemCompactions.Load() - inMemBefore; gotInMem != 0 {
			t.Fatalf("expected 0 in-mem compactions, got %d", gotInMem)
		}
		spillChunks := globalSortMergePhase1ScatterSpillChunks.Load() - spillBefore
		// 2 input parts x 1 bucket (~30 KiB shared dict + ~14 KiB scalars/IDs <= 48 KiB)
		// must emit at most 4 frames total (expected 2), NOT ~1,024 single-row frames.
		if spillChunks < 2 || spillChunks > 4 {
			t.Fatalf("spillChunks=%d want in [2, 4] (expected compact shared-dict frames, not per-row explosion)", spillChunks)
		}

		// Verify all 1,024 rows read back with intact shared payloads.
		var scanned int
		_, err = col.ScanProjectedColumnsParallel(ctx, []string{"CounterID", "UserID", "Payload"}, ColumnarBatchScanOptions{
			Workers: 1,
		}, func(_ int, batch *ProjectedColumnBatch) error {
			uids := batch.Columns[1]
			payloads := batch.Columns[2]
			for i := 0; i < batch.Rows; i++ {
				uid := int(uids.Int64s[i])
				var gotPayload string
				if len(payloads.Dict) > 0 && len(payloads.DictCodes) > i {
					gotPayload = payloads.Dict[payloads.DictCodes[i]]
				} else {
					gotPayload = payloads.Strings[i]
				}
				wantPayload := sharedPayloads[uid%len(sharedPayloads)]
				if gotPayload != wantPayload {
					return fmt.Errorf("row uid=%d payload mismatch: got len=%d want len=%d", uid, len(gotPayload), len(wantPayload))
				}
				scanned++
			}
			return nil
		})
		if err != nil {
			t.Fatalf("post-compact scan: %v", err)
		}
		if scanned != totalRows {
			t.Fatalf("scanned=%d want %d", scanned, totalRows)
		}
	})

	t.Run("under_budget_wide_row0_then_shared_dict_no_explosion", func(t *testing.T) {
		// Regression for Codex Round-2 finding: Row 0 has a unique 38 KiB string
		// (< 48 KiB budget) and Rows 1..1024 share a different 30 KiB string.
		// Any batch [0..k] (k>=1) exceeds 48 KiB (~68 KiB), so Row 0 must emit
		// alone as [0:1], and Rows 1..1024 must then pack into 1-2 frames (<=3
		// frames total, never 1,025 single-row frames).
		const (
			maxFramePayload = int64(48 << 10)
			sharedRows      = 1024
			totalRows       = 1 + sharedRows
		)
		row0Str := "row0-wide-" + strings.Repeat("W", 38<<10)
		sharedStr := "shared-dict-" + strings.Repeat("S", 30<<10)
		cols := []ColumnStoreColumn{
			{Name: "CounterID", ValueType: ColumnStoreValueInt64},
			{Name: "Payload", ValueType: ColumnStoreValueString, Dictionary: true},
		}

		t.Run("phase1_scatter", func(t *testing.T) {
			colRoutes := []insertOnlyColumnRoute{
				{isTyped: true, srcIdx: 0},
				{isTyped: true, srcIdx: 1},
			}
			cids := make([]int64, totalRows)
			codes := make([]int64, totalRows)
			refs := make([]spillRowRef, totalRows)
			for i := 0; i < totalRows; i++ {
				cids[i] = int64(i)
				if i == 0 {
					codes[i] = 0
				} else {
					codes[i] = 1
				}
				refs[i] = spillRowRef{physRow: uint32(i), partRow: uint32(i)}
			}
			dict := []string{row0Str, sharedStr}
			partIDs := &globalSortPartIDs{isDenseRange: true, baseID: 1}
			partBuf := &globalSortTypedPartBuffer{
				rows: totalRows,
				columns: []globalSortTypedPartCol{
					{colName: "CounterID", kind: gsPartColInt64, i64: cids},
					{colName: "Payload", kind: gsPartColString, i64: codes, dictByCode: dict},
				},
			}
			partEstBytes := estimateGlobalSortTypedPartBufferBytes(partBuf) + maxFramePayload*2

			path := filepath.Join(t.TempDir(), "under_budget_row0_scatter.spill")
			fh, err := os.Create(path)
			if err != nil {
				t.Fatalf("create spill file: %v", err)
			}
			w := &globalSortSpillBucketWriter{
				path: path,
				file: fh,
				bw:   bufio.NewWriterSize(fh, 4096),
			}
			var chunkRaw []byte
			var encodeScratch globalSortSpillEncodeScratch
			_, chunksWritten, err := writeGlobalSortScatterBucketSpillChunks(
				w, chunkRaw, maxFramePayload, partEstBytes,
				cols, colRoutes, partIDs, nil, partBuf, refs, &encodeScratch,
			)
			if err != nil {
				_ = w.close()
				t.Fatalf("writeGlobalSortScatterBucketSpillChunks: %v", err)
			}
			if err := w.close(); err != nil {
				t.Fatalf("close writer: %v", err)
			}
			if chunksWritten < 2 || chunksWritten > 3 {
				t.Fatalf("scatter chunksWritten=%d want in [2, 3] (row0 frame + 1-2 shared-dict frames)", chunksWritten)
			}

			stream, err := openGlobalSortSpillStream(path)
			if err != nil {
				t.Fatalf("openGlobalSortSpillStream: %v", err)
			}
			defer func() { _ = stream.close() }()
			decoded := newCompactSortBucket(cols, totalRows)
			var decScratch globalSortSpillDecodeScratch
			for {
				raw, ok, err := stream.nextChunk()
				if err != nil {
					t.Fatalf("nextChunk: %v", err)
				}
				if !ok {
					break
				}
				if err := decodeGlobalSortSpillChunkIntoBucket(raw, decoded, &decScratch); err != nil {
					t.Fatalf("decode: %v", err)
				}
			}
			if decoded.rows != totalRows {
				t.Fatalf("decoded rows=%d want %d", decoded.rows, totalRows)
			}
			for i := 0; i < totalRows; i++ {
				if decoded.cols[0].valueAt(i).Int64 != int64(i) {
					t.Fatalf("row %d cid mismatch", i)
				}
				want := sharedStr
				if i == 0 {
					want = row0Str
				}
				if decoded.cols[1].valueAt(i).String != want {
					t.Fatalf("row %d payload mismatch", i)
				}
			}
		})

		t.Run("external_run", func(t *testing.T) {
			prev := globalSortSpillMaxFramePayloadBytesOverride
			globalSortSpillMaxFramePayloadBytesOverride = maxFramePayload
			defer func() { globalSortSpillMaxFramePayloadBytesOverride = prev }()

			b := newCompactSortBucket(cols, totalRows)
			order := make([]uint32, totalRows)
			code0, _, err := b.cols[1].strDict.intern([]byte(row0Str))
			if err != nil {
				t.Fatalf("intern row0: %v", err)
			}
			code1, _, err := b.cols[1].strDict.intern([]byte(sharedStr))
			if err != nil {
				t.Fatalf("intern shared: %v", err)
			}
			for i := 0; i < totalRows; i++ {
				id := fmt.Sprintf("r-%06d", i)
				b.idArena = append(b.idArena, id...)
				b.idOffsets = append(b.idOffsets, uint32(len(b.idArena)))
				b.cols[0].i64 = append(b.cols[0].i64, int64(i))
				if i == 0 {
					b.cols[1].codes = append(b.cols[1].codes, code0)
				} else {
					b.cols[1].codes = append(b.cols[1].codes, code1)
				}
				b.rows++
				order[i] = uint32(i)
			}
			b.sealDictionaries()
			b.recomputeEstimatedBytes()

			path := filepath.Join(t.TempDir(), "under_budget_row0_run.spill")
			var encScratch globalSortSpillEncodeScratch
			if err := writeSortedExternalRunFile(path, b, order, totalRows, &encScratch); err != nil {
				t.Fatalf("writeSortedExternalRunFile: %v", err)
			}
			stream, err := openGlobalSortSpillStream(path)
			if err != nil {
				t.Fatalf("openGlobalSortSpillStream: %v", err)
			}
			defer func() { _ = stream.close() }()
			decoded := newCompactSortBucket(cols, totalRows)
			var decScratch globalSortSpillDecodeScratch
			frames := 0
			for {
				raw, ok, err := stream.nextChunk()
				if err != nil {
					t.Fatalf("nextChunk: %v", err)
				}
				if !ok {
					break
				}
				if int64(len(raw)) > maxFramePayload {
					t.Fatalf("frame %d payloadLen=%d exceeds maxFramePayload=%d", frames, len(raw), maxFramePayload)
				}
				if err := decodeGlobalSortSpillChunkIntoBucket(raw, decoded, &decScratch); err != nil {
					t.Fatalf("decode: %v", err)
				}
				frames++
			}
			if frames < 2 || frames > 3 {
				t.Fatalf("external run frames=%d want in [2, 3]", frames)
			}
			if decoded.rows != totalRows {
				t.Fatalf("decoded rows=%d want %d", decoded.rows, totalRows)
			}
			for i := 0; i < totalRows; i++ {
				want := sharedStr
				if i == 0 {
					want = row0Str
				}
				if decoded.cols[0].valueAt(i).Int64 != int64(i) || decoded.cols[1].valueAt(i).String != want {
					t.Fatalf("row %d mismatch", i)
				}
			}
		})
	})
}

func TestGlobalSortExternalRunTailClusteredWideStrings(t *testing.T) {
	const (
		maxFramePayload = int64(4 << 10)
		smallRows       = 200
		wideTailRows    = 20
		totalRows       = smallRows + wideTailRows
	)
	prev := globalSortSpillMaxFramePayloadBytesOverride
	globalSortSpillMaxFramePayloadBytesOverride = maxFramePayload
	defer func() { globalSortSpillMaxFramePayloadBytesOverride = prev }()

	cols := []ColumnStoreColumn{
		{Name: "CounterID", ValueType: ColumnStoreValueInt64},
		{Name: "Payload", ValueType: ColumnStoreValueString},
	}
	b := newCompactSortBucket(cols, totalRows)
	order := make([]uint32, totalRows)
	wantPayloads := make([]string, totalRows)
	for i := 0; i < totalRows; i++ {
		id := fmt.Sprintf("tail-%06d", i)
		b.idArena = append(b.idArena, id...)
		b.idOffsets = append(b.idOffsets, uint32(len(b.idArena)))
		b.cols[0].i64 = append(b.cols[0].i64, int64(i))
		var p string
		if i < smallRows {
			p = fmt.Sprintf("tiny-%03d", i%16)
		} else {
			// Distinct ~3 KiB strings concentrated strictly at the tail of the run.
			p = fmt.Sprintf("tail-wide-%03d-%s", i, strings.Repeat("T", 3<<10))
		}
		wantPayloads[i] = p
		code, _, err := b.cols[1].strDict.intern([]byte(p))
		if err != nil {
			t.Fatalf("intern %d: %v", i, err)
		}
		b.cols[1].codes = append(b.cols[1].codes, code)
		b.rows++
		order[i] = uint32(i)
	}
	b.sealDictionaries()
	b.recomputeEstimatedBytes()

	path := filepath.Join(t.TempDir(), "tail_clustered.spill")
	var encScratch globalSortSpillEncodeScratch
	if err := writeSortedExternalRunFile(path, b, order, totalRows, &encScratch); err != nil {
		t.Fatalf("writeSortedExternalRunFile: %v", err)
	}

	stream, err := openGlobalSortSpillStream(path)
	if err != nil {
		t.Fatalf("openGlobalSortSpillStream: %v", err)
	}
	defer func() { _ = stream.close() }()
	decoded := newCompactSortBucket(cols, totalRows)
	var decScratch globalSortSpillDecodeScratch
	frames := 0
	for {
		raw, ok, err := stream.nextChunk()
		if err != nil {
			t.Fatalf("nextChunk(%d): %v", frames, err)
		}
		if !ok {
			break
		}
		rowsBefore := decoded.rows
		if err := decodeGlobalSortSpillChunkIntoBucket(raw, decoded, &decScratch); err != nil {
			t.Fatalf("decode(%d): %v", frames, err)
		}
		frameRows := decoded.rows - rowsBefore
		if frameRows > 1 && int64(len(raw)) > maxFramePayload {
			t.Fatalf("multi-row frame %d exceeded budget: rows=%d len=%d max=%d", frames, frameRows, len(raw), maxFramePayload)
		}
		frames++
	}
	// The 200 tiny rows pack into 1-2 frames; the 20 distinct 3 KiB tail rows must
	// each fit cleanly within the 4 KiB budget (20 tail frames -> >=21 total frames).
	if frames < wideTailRows+1 {
		t.Fatalf("expected >=%d frames for tail-clustered wide strings, got %d", wideTailRows+1, frames)
	}
	if decoded.rows != totalRows {
		t.Fatalf("decoded rows=%d want %d", decoded.rows, totalRows)
	}
	for i := 0; i < totalRows; i++ {
		if decoded.cols[0].valueAt(i).Int64 != int64(i) || decoded.cols[1].valueAt(i).String != wantPayloads[i] {
			t.Fatalf("row %d mismatch", i)
		}
	}
}

func TestGlobalSortSpillPreflightExactNullableFixedWidthAccounting(t *testing.T) {
	cols := []ColumnStoreColumn{
		{Name: "DenseID", ValueType: ColumnStoreValueInt64},
		{Name: "NullI64", ValueType: ColumnStoreValueInt64, Nullable: true},
		{Name: "NullF64", ValueType: ColumnStoreValueDouble, Nullable: true},
		{Name: "NullF32", ValueType: ColumnStoreValueFloat32, Nullable: true},
		{Name: "NullBool", ValueType: ColumnStoreValueBool, Nullable: true},
		{Name: "NullStr", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true},
		{Name: "RawBytes", ValueType: ColumnStoreValueBytes, Nullable: true},
	}

	t.Run("scatter_preflight_exact_bytes_and_31bit_boundary", func(t *testing.T) {
		colRoutes := make([]insertOnlyColumnRoute, len(cols))
		for i := range cols {
			colRoutes[i] = insertOnlyColumnRoute{isTyped: true, srcIdx: i}
		}

		// 3 rows: row 0 = all nullable cols NULL, row 1 = all present, row 2 = mixed NULL/present.
		partBuf := &globalSortTypedPartBuffer{
			rows: 3,
			columns: []globalSortTypedPartCol{
				{colName: "DenseID", kind: gsPartColInt64, i64: []int64{10, 20, 30}},
				{
					colName:  "NullI64",
					kind:     gsPartColNullableScalar,
					i64:      []int64{0, 100, 0},
					nulls:    []bool{true, false, true},
					defaults: []bool{false, false, false},
				},
				{
					colName:  "NullF64",
					kind:     gsPartColNullableScalar,
					i64:      []int64{0, int64(math.Float64bits(3.5)), int64(math.Float64bits(7.25))},
					nulls:    []bool{true, false, false},
					defaults: []bool{false, false, false},
				},
				{
					colName:  "NullF32",
					kind:     gsPartColNullableScalar,
					i64:      []int64{0, int64(math.Float32bits(1.5)), 0},
					nulls:    []bool{true, false, false},
					defaults: []bool{false, false, true}, // missing
				},
				{
					colName:  "NullBool",
					kind:     gsPartColNullableScalar,
					i64:      []int64{0, 1, 0},
					nulls:    []bool{true, false, true},
					defaults: []bool{false, false, false},
				},
				{
					colName:    "NullStr",
					kind:       gsPartColNullableScalar,
					scalarType: typedColumnCompactScalarString,
					i64:        []int64{0, 0, 1},
					nulls:      []bool{true, false, false},
					defaults:   []bool{false, false, false},
					dictByCode: []string{"alpha", "beta-value"},
				},
				{
					colName: "RawBytes",
					kind:    gsPartColFallback,
					fallbackVals: []columnDeclaredValue{
						{Type: ColumnStoreValueBytes, Present: true, Null: true},
						{Type: ColumnStoreValueBytes, Present: true, Bytes: []byte("hello-world")},
						{Type: ColumnStoreValueBytes, Present: false},
					},
				},
			},
		}
		partIDs := &globalSortPartIDs{isDenseRange: true, baseID: 1}
		plan := buildScatterSpillPreflightPlan(cols, colRoutes, partIDs, partBuf)
		var scratch globalSortSpillEncodeScratch

		// Verify byte-for-byte parity between preflightBytes and actual encoded length
		// across single-row NULL, single-row present, and mixed multi-row spans.
		spans := [][]spillRowRef{
			{{physRow: 0, partRow: 0}},                                                     // all NULL
			{{physRow: 1, partRow: 1}},                                                     // all present
			{{physRow: 2, partRow: 2}},                                                     // mixed
			{{physRow: 0, partRow: 0}, {physRow: 1, partRow: 1}},                           // NULL then present
			{{physRow: 1, partRow: 1}, {physRow: 0, partRow: 0}},                           // present then NULL
			{{physRow: 0, partRow: 0}, {physRow: 1, partRow: 1}, {physRow: 2, partRow: 2}}, // all 3
		}
		for idx, refs := range spans {
			end, preflightBytes, err := selectNextGlobalSortScatterSpillSpan(&plan, partIDs, nil, partBuf, refs, 0, 1<<20, &scratch)
			if err != nil {
				t.Fatalf("span[%d] selectNextGlobalSortScatterSpillSpan: %v", idx, err)
			}
			if end != len(refs) {
				t.Fatalf("span[%d] end=%d want %d", idx, end, len(refs))
			}
			encoded, err := encodeGlobalSortSpillChunkAt(nil, 4, cols, colRoutes, partIDs, nil, partBuf, refs, &scratch)
			if err != nil {
				t.Fatalf("span[%d] encodeGlobalSortSpillChunkAt: %v", idx, err)
			}
			actualBytes := int64(len(encoded) - 4)
			if preflightBytes != actualBytes {
				t.Fatalf("span[%d] preflightBytes=%d != actualBytes=%d", idx, preflightBytes, actualBytes)
			}
		}

		// Exact 31-bit boundary (0x7fffffff) check without allocating 2 GiB:
		// Row 0 has 4 NULL nullable fixed-width columns (int64, double, float32, bool).
		// Using variable-length partIDs.offsets (preflight only reads offsets[1]-offsets[0]),
		// size row 0's ID so total exact encoded length == math.MaxInt32 (0x7fffffff).
		// Previously overcharging omitted NULL values (+21 bytes) rejected this valid row.
		nonIDBytes := int64(4) + // row count
			(1 + 8) + // DenseID (allPresent=0 + 8B)
			(1 + 1) + // NullI64 NULL (allPresent=1 + 1B flag + 0B value)
			(1 + 1) + // NullF64 NULL
			(1 + 1) + // NullF32 NULL
			(1 + 1) + // NullBool NULL
			(1 + 1 + 4) + // NullStr NULL (allPresent=1 + 1B flag + 4B dict count 0)
			(1 + 1) // RawBytes NULL (mode=2 + 1B null flag)
		// For idLen near 2 GiB, uvarintEncodedLen(idLen) == 5.
		idLenAtMax := globalSortSpillMaxFramePayloadBytes - nonIDBytes - 5
		if uvarintEncodedLen(uint64(idLenAtMax)) != 5 {
			t.Fatalf("expected 5-byte uvarint for idLen=%d", idLenAtMax)
		}
		varIDs := &globalSortPartIDs{offsets: []uint32{0, uint32(idLenAtMax)}}
		boundaryPlan := buildScatterSpillPreflightPlan(cols, colRoutes, varIDs, partBuf)
		row0Ref := []spillRowRef{{physRow: 0, partRow: 0}}

		end, preflightBytes, err := selectNextGlobalSortScatterSpillSpan(&boundaryPlan, varIDs, nil, partBuf, row0Ref, 0, 64<<20, &scratch)
		if err != nil {
			t.Fatalf("valid exact 0x7fffffff row with NULL fixed-width cols rejected: %v", err)
		}
		if end != 1 || preflightBytes != globalSortSpillMaxFramePayloadBytes {
			t.Fatalf("exact 0x7fffffff row: end=%d preflightBytes=%d want 1/%d", end, preflightBytes, globalSortSpillMaxFramePayloadBytes)
		}

		// +1 byte pushes exact payload to 0x80000000 -> must fail closed before allocation.
		varIDsOver := &globalSortPartIDs{offsets: []uint32{0, uint32(idLenAtMax + 1)}}
		if _, _, err := selectNextGlobalSortScatterSpillSpan(&boundaryPlan, varIDsOver, nil, partBuf, row0Ref, 0, 64<<20, &scratch); err == nil {
			t.Fatalf("expected error for 0x80000000 single row")
		}

		// Flipping NullI64 from NULL to present adds +7 net bytes (+8 value, -1 flag)
		// -> exact size is 0x7fffffff + 7 -> must fail closed before allocation.
		partBuf.columns[1].nulls[0] = false
		if _, _, err := selectNextGlobalSortScatterSpillSpan(&boundaryPlan, varIDs, nil, partBuf, row0Ref, 0, 64<<20, &scratch); err == nil {
			t.Fatalf("expected error when NullI64 becomes present and pushes row past 0x7fffffff")
		}
	})

	t.Run("compact_bucket_preflight_exact_bytes", func(t *testing.T) {
		b := newCompactSortBucket(cols, 3)
		appendRow := func(id string, denseID int64, nullFlags bool, strVal string, rawVal columnDeclaredValue) {
			idx := b.rows
			b.idArena = append(b.idArena, id...)
			b.idOffsets = append(b.idOffsets, uint32(len(b.idArena)))
			b.cols[0].i64 = append(b.cols[0].i64, denseID)
			for ci := 1; ci <= 5; ci++ {
				b.cols[ci].ensureFlags(idx)
			}
			if nullFlags {
				b.cols[1].flags = append(b.cols[1].flags, compactFlagNull)
				b.cols[1].i64 = append(b.cols[1].i64, 0)
				b.cols[2].flags = append(b.cols[2].flags, compactFlagNull)
				b.cols[2].f64 = append(b.cols[2].f64, 0)
				b.cols[3].flags = append(b.cols[3].flags, compactFlagMissing)
				b.cols[3].f32 = append(b.cols[3].f32, 0)
				b.cols[4].flags = append(b.cols[4].flags, compactFlagNull)
				b.cols[4].bools = append(b.cols[4].bools, false)
				b.cols[5].flags = append(b.cols[5].flags, compactFlagNull)
				b.cols[5].codes = append(b.cols[5].codes, 0)
			} else {
				b.cols[1].flags = append(b.cols[1].flags, compactFlagPresent)
				b.cols[1].i64 = append(b.cols[1].i64, denseID*10)
				b.cols[2].flags = append(b.cols[2].flags, compactFlagPresent)
				b.cols[2].f64 = append(b.cols[2].f64, 2.5)
				b.cols[3].flags = append(b.cols[3].flags, compactFlagPresent)
				b.cols[3].f32 = append(b.cols[3].f32, 1.25)
				b.cols[4].flags = append(b.cols[4].flags, compactFlagPresent)
				b.cols[4].bools = append(b.cols[4].bools, true)
				b.cols[5].flags = append(b.cols[5].flags, compactFlagPresent)
				code, _, err := b.cols[5].strDict.intern([]byte(strVal))
				if err != nil {
					t.Fatalf("intern: %v", err)
				}
				b.cols[5].codes = append(b.cols[5].codes, code)
			}
			b.cols[6].appendFallback(rawVal)
			b.rows++
		}
		appendRow("row-0", 1, true, "", columnDeclaredValue{Type: ColumnStoreValueBytes, Present: true, Null: true})
		appendRow("row-1", 2, false, "present-str", columnDeclaredValue{Type: ColumnStoreValueBytes, Present: true, Bytes: []byte("abcde")})
		appendRow("row-2", 3, true, "", columnDeclaredValue{Type: ColumnStoreValueBytes, Present: false})
		b.sealDictionaries()

		plan := buildCompactBucketPreflightPlan(b)
		var scratch globalSortSpillEncodeScratch
		orders := [][]uint32{
			{0},       // all NULL
			{1},       // all present
			{0, 1},    // NULL then present
			{1, 0},    // present then NULL
			{0, 1, 2}, // all 3
		}
		for idx, ord := range orders {
			end, preflightBytes, err := selectNextCompactBucketSpillSpan(&plan, b, ord, 0, 1<<20, &scratch)
			if err != nil {
				t.Fatalf("order[%d] selectNextCompactBucketSpillSpan: %v", idx, err)
			}
			if end != len(ord) {
				t.Fatalf("order[%d] end=%d want %d", idx, end, len(ord))
			}
			encoded := encodeCompactBucketSpillChunk(nil, b, ord, &scratch)
			if preflightBytes != int64(len(encoded)) {
				t.Fatalf("order[%d] preflightBytes=%d != actualBytes=%d", idx, preflightBytes, len(encoded))
			}
		}

		// Exact 31-bit boundary (0x7fffffff) check on selectNextCompactBucketSpillSpan
		// without allocating 2 GiB: row 0 has 4 NULL/missing nullable fixed-width cols.
		nonIDBytes := int64(4) + // row count
			(1 + 8) + // DenseID
			(1 + 1) + // NullI64 NULL
			(1 + 1) + // NullF64 NULL
			(1 + 1) + // NullF32 missing
			(1 + 1) + // NullBool NULL
			(1 + 1 + 4) + // NullStr NULL
			(1 + 1) // RawBytes NULL
		idLenAtMax := globalSortSpillMaxFramePayloadBytes - nonIDBytes - 5
		b.idOffsets = []uint32{0, uint32(idLenAtMax)}
		end, preflightBytes, err := selectNextCompactBucketSpillSpan(&plan, b, []uint32{0}, 0, 64<<20, &scratch)
		if err != nil {
			t.Fatalf("valid exact 0x7fffffff compact bucket row rejected: %v", err)
		}
		if end != 1 || preflightBytes != globalSortSpillMaxFramePayloadBytes {
			t.Fatalf("compact exact 0x7fffffff row: end=%d preflightBytes=%d want 1/%d", end, preflightBytes, globalSortSpillMaxFramePayloadBytes)
		}
		b.idOffsets = []uint32{0, uint32(idLenAtMax + 1)}
		if _, _, err := selectNextCompactBucketSpillSpan(&plan, b, []uint32{0}, 0, 64<<20, &scratch); err == nil {
			t.Fatalf("expected error for 0x80000000 compact bucket single row")
		}
	})
}

func TestGlobalSortSpillPreflightExactVarintCodeWidths(t *testing.T) {
	cols := []ColumnStoreColumn{
		{Name: "ID", ValueType: ColumnStoreValueInt64},
		{Name: "Tag", ValueType: ColumnStoreValueString, Dictionary: true},
	}

	cases := []struct {
		name           string
		distinctValues int
		repeatedLow    int
	}{
		{name: "above_128_with_repeated_low_codes", distinctValues: 200, repeatedLow: 50},
		{name: "above_16384_with_repeated_low_codes", distinctValues: 16500, repeatedLow: 400},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			totalRows := tc.distinctValues + tc.repeatedLow
			dict := make([]string, tc.distinctValues)
			for i := 0; i < tc.distinctValues; i++ {
				dict[i] = fmt.Sprintf("v-%05d", i)
			}
			cids := make([]int64, totalRows)
			codes := make([]int64, totalRows)
			refs := make([]spillRowRef, totalRows)
			order := make([]uint32, totalRows)
			for i := 0; i < totalRows; i++ {
				cids[i] = int64(i)
				if i < tc.distinctValues {
					codes[i] = int64(i)
				} else {
					// Repeated low codes (0..9) stay 1-byte varints even after
					// higher 2-byte/3-byte codes have been assigned.
					codes[i] = int64(i % 10)
				}
				refs[i] = spillRowRef{physRow: uint32(i), partRow: uint32(i)}
				order[i] = uint32(i)
			}

			t.Run("scatter_typed_dict", func(t *testing.T) {
				colRoutes := []insertOnlyColumnRoute{{isTyped: true, srcIdx: 0}, {isTyped: true, srcIdx: 1}}
				partIDs := &globalSortPartIDs{isDenseRange: true, baseID: 1}
				partBuf := &globalSortTypedPartBuffer{
					rows: totalRows,
					columns: []globalSortTypedPartCol{
						{colName: "ID", kind: gsPartColInt64, i64: cids},
						{colName: "Tag", kind: gsPartColString, i64: codes, dictByCode: dict},
					},
				}
				plan := buildScatterSpillPreflightPlan(cols, colRoutes, partIDs, partBuf)
				var scratch globalSortSpillEncodeScratch
				end, preflightBytes, err := selectNextGlobalSortScatterSpillSpan(&plan, partIDs, nil, partBuf, refs, 0, 64<<20, &scratch)
				if err != nil {
					t.Fatalf("selectNextGlobalSortScatterSpillSpan: %v", err)
				}
				if end != totalRows {
					t.Fatalf("end=%d want %d", end, totalRows)
				}
				encoded, err := encodeGlobalSortSpillChunkAt(nil, 4, cols, colRoutes, partIDs, nil, partBuf, refs, &scratch)
				if err != nil {
					t.Fatalf("encodeGlobalSortSpillChunkAt: %v", err)
				}
				actualBytes := int64(len(encoded) - 4)
				if preflightBytes != actualBytes {
					t.Fatalf("scatter typed dict preflightBytes=%d != actualBytes=%d", preflightBytes, actualBytes)
				}
			})

			t.Run("scatter_fallback_string", func(t *testing.T) {
				colRoutes := []insertOnlyColumnRoute{{isTyped: true, srcIdx: 0}, {isTyped: true, srcIdx: 1}}
				partIDs := &globalSortPartIDs{isDenseRange: true, baseID: 1}
				fbVals := make([]columnDeclaredValue, totalRows)
				for i := 0; i < totalRows; i++ {
					fbVals[i] = columnDeclaredValue{Type: ColumnStoreValueString, Present: true, String: dict[codes[i]]}
				}
				partBuf := &globalSortTypedPartBuffer{
					rows: totalRows,
					columns: []globalSortTypedPartCol{
						{colName: "ID", kind: gsPartColInt64, i64: cids},
						{colName: "Tag", kind: gsPartColFallback, fallbackVals: fbVals},
					},
				}
				plan := buildScatterSpillPreflightPlan(cols, colRoutes, partIDs, partBuf)
				var scratch globalSortSpillEncodeScratch
				end, preflightBytes, err := selectNextGlobalSortScatterSpillSpan(&plan, partIDs, nil, partBuf, refs, 0, 64<<20, &scratch)
				if err != nil {
					t.Fatalf("selectNextGlobalSortScatterSpillSpan: %v", err)
				}
				if end != totalRows {
					t.Fatalf("end=%d want %d", end, totalRows)
				}
				encoded, err := encodeGlobalSortSpillChunkAt(nil, 4, cols, colRoutes, partIDs, nil, partBuf, refs, &scratch)
				if err != nil {
					t.Fatalf("encodeGlobalSortSpillChunkAt: %v", err)
				}
				actualBytes := int64(len(encoded) - 4)
				if preflightBytes != actualBytes {
					t.Fatalf("scatter fallback string preflightBytes=%d != actualBytes=%d", preflightBytes, actualBytes)
				}
			})

			t.Run("compact_bucket", func(t *testing.T) {
				b := newCompactSortBucket(cols, totalRows)
				for i := 0; i < totalRows; i++ {
					id := fmt.Sprintf("k-%06d", i)
					b.idArena = append(b.idArena, id...)
					b.idOffsets = append(b.idOffsets, uint32(len(b.idArena)))
					b.cols[0].i64 = append(b.cols[0].i64, cids[i])
					code, _, err := b.cols[1].strDict.intern([]byte(dict[codes[i]]))
					if err != nil {
						t.Fatalf("intern %d: %v", i, err)
					}
					b.cols[1].codes = append(b.cols[1].codes, code)
					b.rows++
				}
				b.sealDictionaries()
				plan := buildCompactBucketPreflightPlan(b)
				var scratch globalSortSpillEncodeScratch
				end, preflightBytes, err := selectNextCompactBucketSpillSpan(&plan, b, order, 0, 64<<20, &scratch)
				if err != nil {
					t.Fatalf("selectNextCompactBucketSpillSpan: %v", err)
				}
				if end != totalRows {
					t.Fatalf("end=%d want %d", end, totalRows)
				}
				encoded := encodeCompactBucketSpillChunk(nil, b, order, &scratch)
				if preflightBytes != int64(len(encoded)) {
					t.Fatalf("compact bucket preflightBytes=%d != actualBytes=%d", preflightBytes, len(encoded))
				}
			})
		})
	}
}

func TestGlobalSortSpillScratchReleasesFallbackStrings(t *testing.T) {
	cols := []ColumnStoreColumn{
		{Name: "Tag", ValueType: ColumnStoreValueString},
		{Name: "Flag", ValueType: ColumnStoreValueBool},
	}
	colRoutes := []insertOnlyColumnRoute{{isTyped: true, srcIdx: 0}, {isTyped: true, srcIdx: 1}}
	partIDs := &globalSortPartIDs{isDenseRange: true, baseID: 1}
	refs := []spillRowRef{{physRow: 0, partRow: 0}, {physRow: 1, partRow: 1}}

	assertScratchClean := func(t *testing.T, scratch *globalSortSpillEncodeScratch) {
		t.Helper()
		for i, m := range scratch.preflightStrMaps {
			if len(m) != 0 {
				t.Fatalf("preflightStrMaps[%d] retained %d entries after return", i, len(m))
			}
		}
		if len(scratch.localDict) != 0 {
			t.Fatalf("localDict len=%d want 0", len(scratch.localDict))
		}
		backing := scratch.localDict[:cap(scratch.localDict)]
		for i, s := range backing {
			if s != "" {
				t.Fatalf("localDict backing slot %d retained non-empty string %q", i, s)
			}
		}
		if len(scratch.localDictMap) != 0 {
			t.Fatalf("localDictMap retained %d entries after return", len(scratch.localDictMap))
		}
	}

	// Normal success path: preflight map + encoder localDict/localDictMap are cleared
	// while keeping their backing storage reusable.
	partBuf := &globalSortTypedPartBuffer{
		rows: 2,
		columns: []globalSortTypedPartCol{
			{
				colName: "Tag",
				kind:    gsPartColString,
				i64:     []int64{10, 20},
				revDict: map[int64]string{10: "ephemeral-alpha", 20: "ephemeral-beta"},
			},
			{
				colName: "Flag",
				kind:    gsPartColBool,
				i64:     []int64{0, 1},
			},
		},
	}
	plan := buildScatterSpillPreflightPlan(cols, colRoutes, partIDs, partBuf)
	var scratch globalSortSpillEncodeScratch
	if _, _, err := selectNextGlobalSortScatterSpillSpan(&plan, partIDs, nil, partBuf, refs, 0, 64<<20, &scratch); err != nil {
		t.Fatalf("selectNextGlobalSortScatterSpillSpan: %v", err)
	}
	if len(scratch.preflightStrMaps) != 1 || scratch.preflightStrMaps[0] == nil {
		t.Fatalf("expected reusable preflightStrMaps[0]")
	}
	assertScratchClean(t, &scratch)

	if _, err := encodeGlobalSortSpillChunkAt(nil, 4, cols, colRoutes, partIDs, nil, partBuf, refs, &scratch); err != nil {
		t.Fatalf("encodeGlobalSortSpillChunkAt: %v", err)
	}
	if cap(scratch.localDict) == 0 || scratch.localDictMap == nil {
		t.Fatalf("expected reusable localDict/localDictMap storage")
	}
	assertScratchClean(t, &scratch)

	// Error path: missing revDict code on row 1 after row 0 populated both preflight
	// and encoder scratch maps/slices must still clear all string references.
	errPartBuf := &globalSortTypedPartBuffer{
		rows: 2,
		columns: []globalSortTypedPartCol{
			{
				colName: "Tag",
				kind:    gsPartColString,
				i64:     []int64{10, 999}, // 999 missing from revDict
				revDict: map[int64]string{10: "ephemeral-error-row0"},
			},
			{
				colName: "Flag",
				kind:    gsPartColBool,
				i64:     []int64{0, 1},
			},
		},
	}
	errPlan := buildScatterSpillPreflightPlan(cols, colRoutes, partIDs, errPartBuf)
	if _, _, err := selectNextGlobalSortScatterSpillSpan(&errPlan, partIDs, nil, errPartBuf, refs, 0, 64<<20, &scratch); err == nil {
		t.Fatalf("expected error from missing revDict code during preflight")
	}
	assertScratchClean(t, &scratch)

	if _, err := encodeGlobalSortSpillChunkAt(nil, 4, cols, colRoutes, partIDs, nil, errPartBuf, refs, &scratch); err == nil {
		t.Fatalf("expected error from missing revDict code during encode")
	}
	assertScratchClean(t, &scratch)
}

func TestGlobalSortSpillPreflightZeroCopyFallbackSizing(t *testing.T) {
	cols := []ColumnStoreColumn{
		{Name: "RawBytes", ValueType: ColumnStoreValueBytes},
		{Name: "Vec", ValueType: ColumnStoreValueFloat32Vector},
		{Name: "U32List", ValueType: ColumnStoreValueUint32List},
		{Name: "Adj", ValueType: ColumnStoreValueAdjacencyList},
		{Name: "StrList", ValueType: ColumnStoreValueStringList},
		{Name: "StrFromBytes", ValueType: ColumnStoreValueString},
	}
	colRoutes := make([]insertOnlyColumnRoute, len(cols))
	for i := range cols {
		colRoutes[i] = insertOnlyColumnRoute{isTyped: true, srcIdx: i}
	}

	wideBytes := bytes.Repeat([]byte{0x5a}, 64<<10)
	wideVec := make([]float32, 4096)
	wideU32 := make([]uint32, 4096)
	wideAdj := make([]uint32, 4096)
	strList := []string{"first", strings.Repeat("s", 1024)}
	strBytes := []byte("normalized-from-string-bytes-" + strings.Repeat("b", 512))

	partBuf := &globalSortTypedPartBuffer{
		rows: 2,
		columns: []globalSortTypedPartCol{
			{
				colName: "RawBytes",
				kind:    gsPartColFallback,
				fallbackVals: []columnDeclaredValue{
					{Type: ColumnStoreValueBytes, Present: true, Bytes: wideBytes},
					{Type: ColumnStoreValueBytes, Present: true, Null: true},
				},
			},
			{
				colName: "Vec",
				kind:    gsPartColFallback,
				fallbackVals: []columnDeclaredValue{
					{Type: ColumnStoreValueFloat32Vector, Present: true, Float32Vector: wideVec},
					{Type: ColumnStoreValueFloat32Vector, Present: true, Float32Vector: wideVec[:64]},
				},
			},
			{
				colName: "U32List",
				kind:    gsPartColFallback,
				fallbackVals: []columnDeclaredValue{
					{Type: ColumnStoreValueUint32List, Present: true, Uint32List: wideU32},
					{Type: ColumnStoreValueUint32List, Present: false},
				},
			},
			{
				colName: "Adj",
				kind:    gsPartColFallback,
				fallbackVals: []columnDeclaredValue{
					{Type: ColumnStoreValueAdjacencyList, Present: true, AdjacencyList: wideAdj},
					{Type: ColumnStoreValueAdjacencyList, Present: true, AdjacencyList: wideAdj[:16]},
				},
			},
			{
				colName: "StrList",
				kind:    gsPartColFallback,
				fallbackVals: []columnDeclaredValue{
					{Type: ColumnStoreValueStringList, Present: true, StringList: strList},
					{Type: ColumnStoreValueStringList, Present: true, StringList: nil},
				},
			},
			{
				colName: "StrFromBytes",
				kind:    gsPartColFallback,
				fallbackVals: []columnDeclaredValue{
					// Exercises cloneColumnDeclaredValueInto StringBytes -> String normalization.
					{Type: ColumnStoreValueString, Present: true, StringBytes: strBytes},
					{Type: ColumnStoreValueString, Present: true, StringBytes: strBytes},
				},
			},
		},
	}

	partIDs := &globalSortPartIDs{isDenseRange: true, baseID: 1}
	refs := []spillRowRef{{physRow: 0, partRow: 0}, {physRow: 1, partRow: 1}}
	plan := buildScatterSpillPreflightPlan(cols, colRoutes, partIDs, partBuf)
	var scratch globalSortSpillEncodeScratch

	end, preflightBytes, err := selectNextGlobalSortScatterSpillSpan(&plan, partIDs, nil, partBuf, refs, 0, 64<<20, &scratch)
	if err != nil {
		t.Fatalf("selectNextGlobalSortScatterSpillSpan: %v", err)
	}
	if end != len(refs) {
		t.Fatalf("end=%d want %d", end, len(refs))
	}
	encoded, err := encodeGlobalSortSpillChunkAt(nil, 4, cols, colRoutes, partIDs, nil, partBuf, refs, &scratch)
	if err != nil {
		t.Fatalf("encodeGlobalSortSpillChunkAt: %v", err)
	}
	actualBytes := int64(len(encoded) - 4)
	if preflightBytes != actualBytes {
		t.Fatalf("fallback preflightBytes=%d != actualBytes=%d", preflightBytes, actualBytes)
	}

	// Verify sizing non-string fallback columns (Bytes, Float32Vector, Uint32List,
	// AdjacencyList, StringList) does zero payload-cloning heap allocations.
	nonStrCols := cols[:5]
	nonStrRoutes := colRoutes[:5]
	nonStrPlan := buildScatterSpillPreflightPlan(nonStrCols, nonStrRoutes, partIDs, partBuf)
	// Warm scratch once.
	if _, _, err := selectNextGlobalSortScatterSpillSpan(&nonStrPlan, partIDs, nil, partBuf, refs, 0, 64<<20, &scratch); err != nil {
		t.Fatalf("warm selectNextGlobalSortScatterSpillSpan: %v", err)
	}
	allocs := testing.AllocsPerRun(50, func() {
		if _, _, err := selectNextGlobalSortScatterSpillSpan(&nonStrPlan, partIDs, nil, partBuf, refs, 0, 64<<20, &scratch); err != nil {
			t.Fatalf("selectNextGlobalSortScatterSpillSpan: %v", err)
		}
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocations during fallback preflight sizing, got %.1f", allocs)
	}
}

func TestGlobalSortSpillS2CompressionRatioAndFallback(t *testing.T) {
	incompressibleBytes := func(n int, seed uint64) []byte {
		out := make([]byte, n)
		x := seed
		for i := 0; i < n; i += 8 {
			x += 0x9e3779b97f4a7c15
			z := x
			z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
			z = (z ^ (z >> 27)) * 0x94d049bb133111eb
			z ^= z >> 31
			var tmp [8]byte
			binary.LittleEndian.PutUint64(tmp[:], z)
			copy(out[i:], tmp[:])
		}
		return out
	}

	t.Run("phase1_scatter_compressible_columnar_ratio_and_roundtrip", func(t *testing.T) {
		cols := []ColumnStoreColumn{
			{Name: "CounterID", ValueType: ColumnStoreValueInt64},
			{Name: "EventDate", ValueType: ColumnStoreValueString, Dictionary: true},
			{Name: "UserID", ValueType: ColumnStoreValueInt64},
			{Name: "URL", ValueType: ColumnStoreValueString, Dictionary: true},
			{Name: "RegionID", ValueType: ColumnStoreValueInt32},
			{Name: "IsLink", ValueType: ColumnStoreValueBool},
		}
		colRoutes := make([]insertOnlyColumnRoute, len(cols))
		for i := range cols {
			colRoutes[i] = insertOnlyColumnRoute{isTyped: true, srcIdx: i}
		}

		const rows = 4096
		cids := make([]int64, rows)
		dateCodes := make([]int64, rows)
		uids := make([]int64, rows)
		urlCodes := make([]int64, rows)
		regions := make([]int32, rows)
		isLinks := make([]int64, rows)
		refs := make([]spillRowRef, rows)

		dateDict := make([]string, 31)
		for i := range dateDict {
			dateDict[i] = fmt.Sprintf("2013-07-%02d", i+1)
		}
		urlDict := make([]string, 64)
		for i := range urlDict {
			urlDict[i] = fmt.Sprintf("https://news.example.com/articles/2013/07/section-%02d/item-%04d?utm_source=clickbench", i%8, i)
		}

		for i := 0; i < rows; i++ {
			cids[i] = int64(62 + (i % 4))
			dateCodes[i] = int64(i % len(dateDict))
			uids[i] = int64(1_000_000 + (i % 128))
			urlCodes[i] = int64(i % len(urlDict))
			regions[i] = int32(225 + (i % 3))
			isLinks[i] = int64(i & 1)
			refs[i] = spillRowRef{physRow: uint32(i), partRow: uint32(i)}
		}

		partIDs := &globalSortPartIDs{isDenseRange: true, baseID: 100_000}
		partBuf := &globalSortTypedPartBuffer{
			rows: rows,
			columns: []globalSortTypedPartCol{
				{colName: "CounterID", kind: gsPartColInt64, i64: cids},
				{colName: "EventDate", kind: gsPartColString, i64: dateCodes, dictByCode: dateDict},
				{colName: "UserID", kind: gsPartColInt64, i64: uids},
				{colName: "URL", kind: gsPartColString, i64: urlCodes, dictByCode: urlDict},
				{colName: "RegionID", kind: gsPartColInt32, i32: regions},
				{colName: "IsLink", kind: gsPartColBool, i64: isLinks},
			},
		}

		// Measure exact raw encoded chunk size for comparison.
		var rawScratch globalSortSpillEncodeScratch
		rawEncoded, err := encodeGlobalSortSpillChunkAt(nil, 4, cols, colRoutes, partIDs, nil, partBuf, refs, &rawScratch)
		if err != nil {
			t.Fatalf("encodeGlobalSortSpillChunkAt: %v", err)
		}
		rawBytes := len(rawEncoded) - 4

		path := filepath.Join(t.TempDir(), "scatter_s2.spill")
		fh, err := os.Create(path)
		if err != nil {
			t.Fatalf("create spill file: %v", err)
		}
		w := &globalSortSpillBucketWriter{
			path: path,
			file: fh,
			bw:   bufio.NewWriterSize(fh, 4096),
		}
		var chunkRaw []byte
		var encodeScratch globalSortSpillEncodeScratch
		_, chunksWritten, err := writeGlobalSortScatterBucketSpillChunks(
			w, chunkRaw, defaultGlobalSortSpillMaxFramePayloadBytes, int64(rawBytes),
			cols, colRoutes, partIDs, nil, partBuf, refs, &encodeScratch,
		)
		if err != nil {
			_ = w.close()
			t.Fatalf("writeGlobalSortScatterBucketSpillChunks: %v", err)
		}
		if err := w.close(); err != nil {
			t.Fatalf("close writer: %v", err)
		}
		if chunksWritten != 1 {
			t.Fatalf("chunksWritten=%d want 1", chunksWritten)
		}

		fileBytes, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read spill file: %v", err)
		}
		hdr := binary.LittleEndian.Uint32(fileBytes[:4])
		if (hdr & globalSortSpillChunkCompressedFlag) == 0 {
			t.Fatalf("expected compressed flag bit 31 to be set on compressible columnar spill chunk, hdr=0x%08x", hdr)
		}
		compBytes := int(hdr &^ globalSortSpillChunkCompressedFlag)
		if compBytes != len(fileBytes)-4 {
			t.Fatalf("header payloadLen=%d != file payload %d", compBytes, len(fileBytes)-4)
		}
		ratio := float64(rawBytes) / float64(compBytes)
		t.Logf("Phase-1 scatter columnar spill S2 compression: raw=%d B compressed=%d B ratio=%.2fx", rawBytes, compBytes, ratio)
		if ratio < 3.0 {
			t.Fatalf("expected >= 3.0x compression ratio on compressible columnar spill batch, got %.2fx (raw=%d comp=%d)", ratio, rawBytes, compBytes)
		}

		// Round-trip through globalSortSpillStream and verify every row/column.
		stream, err := openGlobalSortSpillStream(path)
		if err != nil {
			t.Fatalf("openGlobalSortSpillStream: %v", err)
		}
		defer func() { _ = stream.close() }()
		gotChunk, ok, err := stream.nextChunk()
		if err != nil || !ok {
			t.Fatalf("nextChunk: ok=%v err=%v", ok, err)
		}
		if !bytes.Equal(gotChunk, rawEncoded[4:]) {
			t.Fatalf("decoded scatter chunk bytes mismatch: got len=%d want len=%d", len(gotChunk), rawBytes)
		}
		decoded := newCompactSortBucket(cols, rows)
		var decScratch globalSortSpillDecodeScratch
		if err := decodeGlobalSortSpillChunkIntoBucket(gotChunk, decoded, &decScratch); err != nil {
			t.Fatalf("decodeGlobalSortSpillChunkIntoBucket: %v", err)
		}
		if decoded.rows != rows {
			t.Fatalf("decoded rows=%d want %d", decoded.rows, rows)
		}
		for i := 0; i < rows; i++ {
			if decoded.cols[0].valueAt(i).Int64 != cids[i] ||
				decoded.cols[1].valueAt(i).String != dateDict[dateCodes[i]] ||
				decoded.cols[2].valueAt(i).Int64 != uids[i] ||
				decoded.cols[3].valueAt(i).String != urlDict[urlCodes[i]] ||
				decoded.cols[4].valueAt(i).Int32 != regions[i] ||
				decoded.cols[5].valueAt(i).Bool != (isLinks[i] != 0) {
				t.Fatalf("row %d mismatch after compressed scatter round-trip", i)
			}
		}

		// Also verify Phase-3 writeSortedExternalRunFile achieves strong S2 compression
		// on the exact decoded bucket.
		order := make([]uint32, rows)
		for i := range order {
			order[i] = uint32(i)
		}
		decoded.sealDictionaries()
		rawRunChunk := encodeCompactBucketSpillChunk(nil, decoded, order, &rawScratch)
		runPath := filepath.Join(t.TempDir(), "phase3_s2.spill")
		if err := writeSortedExternalRunFile(runPath, decoded, order, rows, &rawScratch); err != nil {
			t.Fatalf("writeSortedExternalRunFile: %v", err)
		}
		runInfo, err := os.Stat(runPath)
		if err != nil {
			t.Fatalf("stat phase3 run: %v", err)
		}
		runRatio := float64(len(rawRunChunk)+4) / float64(runInfo.Size())
		t.Logf("Phase-3 external-run columnar spill S2 compression: raw=%d B compressed=%d B ratio=%.2fx", len(rawRunChunk)+4, runInfo.Size(), runRatio)
		if runRatio < 3.0 {
			t.Fatalf("expected >= 3.0x Phase-3 external-run compression ratio, got %.2fx (raw=%d comp=%d)", runRatio, len(rawRunChunk)+4, runInfo.Size())
		}

		// Verify oversized encodeScratch.compBuf is trimmed after an outlier frame.
		encodeScratch.compBuf = make([]byte, 0, 9<<20)
		path2 := filepath.Join(t.TempDir(), "scatter_trim.spill")
		fh2, err := os.Create(path2)
		if err != nil {
			t.Fatalf("create spill file 2: %v", err)
		}
		w2 := &globalSortSpillBucketWriter{path: path2, file: fh2, bw: bufio.NewWriterSize(fh2, 4096)}
		_, _, err = writeGlobalSortScatterBucketSpillChunks(
			w2, nil, 64<<10, 64<<10,
			cols, colRoutes, partIDs, nil, partBuf, refs[:64], &encodeScratch,
		)
		_ = w2.close()
		if err != nil {
			t.Fatalf("writeGlobalSortScatterBucketSpillChunks trim check: %v", err)
		}
		if encodeScratch.compBuf != nil {
			t.Fatalf("expected oversized encodeScratch.compBuf (>8 MiB) to be trimmed, got cap=%d", cap(encodeScratch.compBuf))
		}
	})

	t.Run("phase1_scatter_small_and_incompressible_fallback", func(t *testing.T) {
		cols := []ColumnStoreColumn{
			{Name: "Raw", ValueType: ColumnStoreValueBytes},
		}
		colRoutes := []insertOnlyColumnRoute{{isTyped: true, srcIdx: 0}}
		partIDs := &globalSortPartIDs{isDenseRange: true, baseID: 1}

		cases := []struct {
			name string
			data []byte
		}{
			{name: "small_below_min_compress_threshold", data: bytes.Repeat([]byte("A"), 256)},
			{name: "incompressible_high_entropy_above_threshold", data: incompressibleBytes(8192, 0x123456789abcdef0)},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				partBuf := &globalSortTypedPartBuffer{
					rows: 1,
					columns: []globalSortTypedPartCol{
						{
							colName: "Raw",
							kind:    gsPartColFallback,
							fallbackVals: []columnDeclaredValue{
								{Type: ColumnStoreValueBytes, Present: true, Bytes: tc.data},
							},
						},
					},
				}
				refs := []spillRowRef{{physRow: 0, partRow: 0}}
				path := filepath.Join(t.TempDir(), tc.name+".spill")
				fh, err := os.Create(path)
				if err != nil {
					t.Fatalf("create: %v", err)
				}
				w := &globalSortSpillBucketWriter{path: path, file: fh, bw: bufio.NewWriterSize(fh, 4096)}
				var scratch globalSortSpillEncodeScratch
				_, written, err := writeGlobalSortScatterBucketSpillChunks(
					w, nil, defaultGlobalSortSpillMaxFramePayloadBytes, int64(len(tc.data)),
					cols, colRoutes, partIDs, nil, partBuf, refs, &scratch,
				)
				if err != nil {
					_ = w.close()
					t.Fatalf("writeGlobalSortScatterBucketSpillChunks: %v", err)
				}
				if err := w.close(); err != nil {
					t.Fatalf("close: %v", err)
				}
				if written != 1 {
					t.Fatalf("written=%d want 1", written)
				}

				fileBytes, err := os.ReadFile(path)
				if err != nil {
					t.Fatalf("read: %v", err)
				}
				hdr := binary.LittleEndian.Uint32(fileBytes[:4])
				if (hdr & globalSortSpillChunkCompressedFlag) != 0 {
					t.Fatalf("expected uncompressed fallback (bit 31 clear), got hdr=0x%08x", hdr)
				}

				stream, err := openGlobalSortSpillStream(path)
				if err != nil {
					t.Fatalf("openGlobalSortSpillStream: %v", err)
				}
				defer func() { _ = stream.close() }()
				raw, ok, err := stream.nextChunk()
				if err != nil || !ok {
					t.Fatalf("nextChunk: ok=%v err=%v", ok, err)
				}
				decoded := newCompactSortBucket(cols, 1)
				var decScratch globalSortSpillDecodeScratch
				if err := decodeGlobalSortSpillChunkIntoBucket(raw, decoded, &decScratch); err != nil {
					t.Fatalf("decode: %v", err)
				}
				if decoded.rows != 1 || !bytes.Equal(decoded.cols[0].valueAt(0).Bytes, tc.data) {
					t.Fatalf("decoded bytes mismatch")
				}
			})
		}
	})

	t.Run("phase3_writeGlobalSortSpillFrame_mixed_and_nil_compBuf", func(t *testing.T) {
		frames := []struct {
			name           string
			payload        []byte
			wantCompressed bool
			nilCompBuf     bool
		}{
			{name: "compressible_16KiB", payload: bytes.Repeat([]byte("clickbench-column-payload-0123456789-"), 440), wantCompressed: true},
			{name: "small_512B", payload: bytes.Repeat([]byte("Z"), 512), wantCompressed: false},
			{name: "incompressible_8KiB", payload: incompressibleBytes(8192, 0xfeedfacecafebeef), wantCompressed: false},
			{name: "compressible_nil_compBuf", payload: bytes.Repeat([]byte("nil-scratch-compressible-"), 128), wantCompressed: true, nilCompBuf: true},
		}

		path := filepath.Join(t.TempDir(), "mixed_frames.spill")
		fh, err := os.Create(path)
		if err != nil {
			t.Fatalf("create: %v", err)
		}
		bw := bufio.NewWriterSize(fh, 4096)
		var compBuf []byte
		for _, f := range frames {
			var ptr *[]byte
			if !f.nilCompBuf {
				ptr = &compBuf
			}
			if err := writeGlobalSortSpillFrame(bw, f.payload, ptr); err != nil {
				_ = fh.Close()
				t.Fatalf("writeGlobalSortSpillFrame(%s): %v", f.name, err)
			}
		}
		if err := bw.Flush(); err != nil {
			_ = fh.Close()
			t.Fatalf("flush: %v", err)
		}
		if err := fh.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}

		// Inspect raw frame headers on disk.
		rawFile, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		off := 0
		for i, f := range frames {
			hdr := binary.LittleEndian.Uint32(rawFile[off : off+4])
			gotCompressed := (hdr & globalSortSpillChunkCompressedFlag) != 0
			payloadLen := int(hdr &^ globalSortSpillChunkCompressedFlag)
			off += 4 + payloadLen
			if gotCompressed != f.wantCompressed {
				t.Fatalf("frame %d (%s): compressed=%v want %v (hdr=0x%08x)", i, f.name, gotCompressed, f.wantCompressed, hdr)
			}
			if f.wantCompressed && float64(len(f.payload))/float64(payloadLen) < 3.0 {
				t.Fatalf("frame %d (%s): expected >=3x compression, got raw=%d comp=%d", i, f.name, len(f.payload), payloadLen)
			}
			if !f.wantCompressed && payloadLen != len(f.payload) {
				t.Fatalf("frame %d (%s): uncompressed payloadLen=%d want %d", i, f.name, payloadLen, len(f.payload))
			}
		}
		if off != len(rawFile) {
			t.Fatalf("trailing bytes: off=%d len=%d", off, len(rawFile))
		}

		// Round-trip all frames through globalSortSpillStream.
		stream, err := openGlobalSortSpillStream(path)
		if err != nil {
			t.Fatalf("openGlobalSortSpillStream: %v", err)
		}
		defer func() { _ = stream.close() }()
		for i, f := range frames {
			got, ok, err := stream.nextChunk()
			if err != nil || !ok || !bytes.Equal(got, f.payload) {
				t.Fatalf("stream frame %d (%s) mismatch: ok=%v err=%v len=%d want=%d", i, f.name, ok, err, len(got), len(f.payload))
			}
		}
		if _, ok, err := stream.nextChunk(); err != nil || ok {
			t.Fatalf("expected EOF: ok=%v err=%v", ok, err)
		}

		// Oversized compBuf is trimmed after writeGlobalSortSpillFrame.
		prevOverride := globalSortSpillMaxFramePayloadBytesOverride
		globalSortSpillMaxFramePayloadBytesOverride = 64 << 10
		defer func() { globalSortSpillMaxFramePayloadBytesOverride = prevOverride }()
		oversized := make([]byte, 0, 9<<20)
		var out bytes.Buffer
		bw2 := bufio.NewWriter(&out)
		if err := writeGlobalSortSpillFrame(bw2, frames[0].payload, &oversized); err != nil {
			t.Fatalf("writeGlobalSortSpillFrame trim: %v", err)
		}
		if oversized != nil {
			t.Fatalf("expected oversized compBuf to be trimmed, got cap=%d", cap(oversized))
		}
	})
}

func TestGlobalSortSpillStreamCompressedFailClosed(t *testing.T) {
	writeRawSpill := func(t *testing.T, name string, raw []byte) string {
		t.Helper()
		p := filepath.Join(t.TempDir(), name+".spill")
		if err := os.WriteFile(p, raw, 0o600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
		return p
	}

	makeFrame := func(hdr uint32, body []byte) []byte {
		buf := make([]byte, 4+len(body))
		binary.LittleEndian.PutUint32(buf[:4], hdr)
		copy(buf[4:], body)
		return buf
	}

	t.Run("empty_compressed_frame", func(t *testing.T) {
		p := writeRawSpill(t, "empty_comp", makeFrame(globalSortSpillChunkCompressedFlag, nil))
		s, err := openGlobalSortSpillStream(p)
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer func() { _ = s.close() }()
		if _, _, err := s.nextChunk(); err == nil {
			t.Fatalf("expected error on empty compressed spill frame")
		}
	})

	t.Run("truncated_compressed_frame", func(t *testing.T) {
		comp := s2.Encode(nil, bytes.Repeat([]byte("abcde"), 512))
		hdr, err := encodeGlobalSortSpillFrameHeader(int64(len(comp)), true)
		if err != nil {
			t.Fatalf("encode header: %v", err)
		}
		// Truncate body by half.
		p := writeRawSpill(t, "trunc_comp", makeFrame(hdr, comp[:len(comp)/2]))
		s, err := openGlobalSortSpillStream(p)
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer func() { _ = s.close() }()
		if _, _, err := s.nextChunk(); err == nil {
			t.Fatalf("expected error on truncated compressed spill frame")
		}
	})

	t.Run("corrupt_s2_payload", func(t *testing.T) {
		// Valid varint decoded length (64), followed by invalid S2 opcode/copy offset.
		corrupt := []byte{64, 0x01, 0xff, 0xff, 0x02, 0xff, 0xff, 0xff, 0xff}
		hdr, err := encodeGlobalSortSpillFrameHeader(int64(len(corrupt)), true)
		if err != nil {
			t.Fatalf("encode header: %v", err)
		}
		p := writeRawSpill(t, "corrupt_s2", makeFrame(hdr, corrupt))
		s, err := openGlobalSortSpillStream(p)
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer func() { _ = s.close() }()
		if _, _, err := s.nextChunk(); err == nil {
			t.Fatalf("expected error on corrupt S2 payload")
		}
	})

	t.Run("oversized_decoded_len_bomb_rejected_without_alloc", func(t *testing.T) {
		// Varint encoding of 0x80000000 (2 GiB = globalSortSpillMaxFramePayloadBytes + 1)
		// and 0xc0000000 (3 GiB). Both must be rejected BEFORE growing rawBuf.
		bombs := []struct {
			name   string
			decLen uint64
		}{
			{name: "exact_bit31_2GiB", decLen: uint64(globalSortSpillMaxFramePayloadBytes) + 1},
			{name: "3GiB_bomb", decLen: 3 << 30},
		}
		for _, tc := range bombs {
			t.Run(tc.name, func(t *testing.T) {
				var body [16]byte
				n := binary.PutUvarint(body[:], tc.decLen)
				body[n] = 0x00 // trailing dummy byte
				payload := body[:n+1]
				hdr, err := encodeGlobalSortSpillFrameHeader(int64(len(payload)), true)
				if err != nil {
					t.Fatalf("encode header: %v", err)
				}
				p := writeRawSpill(t, tc.name, makeFrame(hdr, payload))
				s, err := openGlobalSortSpillStream(p)
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				defer func() { _ = s.close() }()
				if _, _, err := s.nextChunk(); err == nil {
					t.Fatalf("expected oversized S2 decoded length bomb (%d) to fail closed", tc.decLen)
				}
				if cap(s.rawBuf) != 0 {
					t.Fatalf("expected rawBuf not to be allocated on bomb rejection, got cap=%d", cap(s.rawBuf))
				}
			})
		}
	})
}

func TestGlobalSortMergeCompactionForcedSpillS2CompressionParity(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d := openGlobalSortCompactTestDB(t, dir)
	mgr := NewCollectionManager(d)
	col := createGlobalSortHitsSchemaCollection(t, mgr, "hits_s2_spill", false)

	type rowRec struct {
		counterID int64
		eventDate string
		userID    int64
		url       string
		noteNull  bool
		note      string
	}
	const (
		numParts    = 8
		rowsPerPart = 256
		totalRows   = numParts * rowsPerPart
	)
	want := make([]rowRec, 0, totalRows)
	rowID := 0
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for r := 0; r < rowsPerPart; r++ {
			cid := int64((r*7 + p*5) % 64)
			dt := fmt.Sprintf("2013-07-%02d", (rowID%31)+1)
			uid := int64(500_000 + (rowID * 17))
			url := fmt.Sprintf("https://example.com/clickbench/category/%02d/page/%03d?ref=global_sort_spill", cid%12, r%32)
			noteNull := rowID%6 == 0
			note := ""
			if !noteNull {
				note = fmt.Sprintf("session-note-%03d-%s", rowID%24, strings.Repeat("x", 64))
			}
			want = append(want, rowRec{
				counterID: cid, eventDate: dt, userID: uid, url: url, noteNull: noteNull, note: note,
			})
			ids[r] = []byte(fmt.Sprintf("hit-%06d", rowID))
			docObj := map[string]any{
				"CounterID": cid,
				"EventDate": dt,
				"UserID":    uid,
				"URL":       url,
				"Note":      note,
			}
			if noteNull {
				docObj["Note"] = nil
			}
			raw, err := json.Marshal(docObj)
			if err != nil {
				t.Fatalf("marshal %d: %v", rowID, err)
			}
			docs[r] = raw
			rowID++
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	sort.Slice(want, func(i, j int) bool {
		if want[i].counterID != want[j].counterID {
			return want[i].counterID < want[j].counterID
		}
		if want[i].eventDate != want[j].eventDate {
			return want[i].eventDate < want[j].eventDate
		}
		return want[i].userID < want[j].userID
	})

	spillBefore := globalSortMergePhase1ScatterSpillChunks.Load()
	inMemBefore := globalSortMergePhase1ScatterInMemCompactions.Load()
	// Tiny explicit budget forces Phase-1 disk spill AND Phase-3 external run spills.
	compacted, partsBefore, partsAfter, rowsCompacted, _, err := runGlobalSortMergeCompact(ctx, col, 256, 4<<10)
	if err != nil {
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("ColumnStoreCompact forced spill: %v", err)
	}
	if !compacted || partsBefore != numParts || rowsCompacted != totalRows || partsAfter < 2 {
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("unexpected stats: compacted=%v partsBefore=%d partsAfter=%d rows=%d", compacted, partsBefore, partsAfter, rowsCompacted)
	}
	if gotInMem := globalSortMergePhase1ScatterInMemCompactions.Load() - inMemBefore; gotInMem != 0 {
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("expected 0 in-mem compactions with 4KiB budget, got %d", gotInMem)
	}
	if gotSpill := globalSortMergePhase1ScatterSpillChunks.Load() - spillBefore; gotSpill == 0 {
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("expected >0 Phase-1 scatter spill chunks")
	}

	if err := mgr.Close(); err != nil {
		_ = d.Close()
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("d.Close: %v", err)
	}

	// Reopen and verify exact row parity, sort order, and zone-map pruning.
	d2, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	defer func() { _ = d2.Close() }()
	mgr2 := NewCollectionManager(d2)
	defer func() { _ = mgr2.Close() }()
	col2, err := mgr2.OpenCollection("hits_s2_spill")
	if err != nil {
		t.Fatalf("reopen collection: %v", err)
	}

	readStr := func(col ProjectedColumnSlice, r int) string {
		if len(col.Dict) > 0 && len(col.DictCodes) > r {
			return col.Dict[col.DictCodes[r]]
		}
		return col.Strings[r]
	}
	var got []rowRec
	_, err = col2.ScanProjectedColumnsParallel(ctx, []string{"CounterID", "EventDate", "UserID", "URL", "Note"}, ColumnarBatchScanOptions{
		Workers: 1,
	}, func(_ int, batch *ProjectedColumnBatch) error {
		for i := 0; i < batch.Rows; i++ {
			noteNull := batch.Columns[4].Valid != nil && !batch.Columns[4].Valid[i]
			note := ""
			if !noteNull {
				note = readStr(batch.Columns[4], i)
			}
			got = append(got, rowRec{
				counterID: batch.Columns[0].Int64s[i],
				eventDate: readStr(batch.Columns[1], i),
				userID:    batch.Columns[2].Int64s[i],
				url:       readStr(batch.Columns[3], i),
				noteNull:  noteNull,
				note:      note,
			})
		}
		return nil
	})
	if err != nil {
		t.Fatalf("reopened full scan: %v", err)
	}
	if len(got) != len(want) {
		t.Fatalf("rows=%d want %d", len(got), len(want))
	}
	// Verify every row matches in exact global sort order (parts are ordered and internally sorted).
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("row %d mismatch:\n got=%+v\nwant=%+v", i, got[i], want[i])
		}
	}
}
