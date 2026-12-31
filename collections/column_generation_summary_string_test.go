package collections

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/internal/crc"
	"treedb.dev/internal/typedcolumn"
)

func TestColumnGenerationSummary_StringStatsRoundTripAndHardening(t *testing.T) {
	max64 := strings.Repeat("x", columnGenerationSummaryMaxStringBytes)
	orig := &ColumnGenerationSummary{
		Version:                columnGenerationSummaryVersion,
		ManifestGeneration:     99,
		ActiveManifestChecksum: 0x0102030405060708,
		SchemaHash:             0xfeedfacecafebeef,
		ColNames:               []string{"a_int", "b_date", "c_empty", "d_utf8", "e_max64", "f_nullable_mixed", "g_nullable_allnull"},
		Parts: []ColumnGenerationPartSummary{
			{
				Ref: ColumnAssetRef{
					Generation: 20,
					PartID:     2,
					FileID:     3,
					Offset:     4096,
					Length:     65536,
					Checksum:   0x12345678,
				},
				Rows:          500,
				Granules:      2,
				HasIntStats:   true,
				HasStrStats:   true,
				intColIndices: []uint32{0},
				intColStats: []ColumnGenerationInt64ColumnStats{
					{Count: 500, ValueCount: 500, HasMinMax: true, Min: 1, Max: 500, SumValid: true, Sum: 125250},
				},
				strColIndices: []uint32{1, 2, 3, 4, 5, 6},
				strColStats: []ColumnGenerationStringColumnStats{
					{HasMinMax: true, Min: "2013-07-01", Max: "2013-07-31"},
					{HasMinMax: true, Min: "", Max: ""},
					{HasMinMax: true, Min: "αβγ", Max: "日本語🚀"},
					{HasMinMax: true, Min: "a", Max: max64},
					{HasMinMax: true, HasNull: true, Min: "", Max: "zeta"},
					{HasMinMax: false, AllNull: true, HasNull: true},
				},
			},
			{
				Ref: ColumnAssetRef{
					Generation: 21,
					PartID:     2,
					FileID:     4,
					Offset:     0,
					Length:     8192,
					Checksum:   0x87654321,
				},
				Rows:        0,
				Granules:    0,
				HasIntStats: false,
				HasStrStats: false,
			},
		},
	}
	orig.PartsDigest = columnGenerationSummaryPartsDigestFromSummary(orig.Parts)
	orig.buildIndexes()

	encoded, err := encodeColumnGenerationSummary(orig)
	if err != nil {
		t.Fatalf("encodeColumnGenerationSummary: %v", err)
	}
	decoded, err := decodeColumnGenerationSummary(encoded)
	if err != nil {
		t.Fatalf("decodeColumnGenerationSummary: %v", err)
	}
	if decoded.Version != columnGenerationSummaryVersion {
		t.Fatalf("decoded.Version=%d want %d", decoded.Version, columnGenerationSummaryVersion)
	}
	p0, ok := decoded.partByRef(orig.Parts[0].Ref)
	if !ok || !p0.HasStrStats {
		t.Fatalf("part 0 missing or HasStrStats=false: ok=%v p0=%+v", ok, p0)
	}
	for idx, colName := range orig.ColNames[1:] {
		got, ok := decoded.strColumn(p0, colName)
		want := orig.Parts[0].strColStats[idx]
		if !ok || got != want {
			t.Fatalf("strColumn(%q) = (%+v, %v) want (%+v, true)", colName, got, ok, want)
		}
	}
	p1, ok := decoded.partByRef(orig.Parts[1].Ref)
	if !ok || p1.HasStrStats {
		t.Fatalf("part 1 expected HasStrStats=false, got ok=%v p1=%+v", ok, p1)
	}

	buildRawFrame := func(version uint16, partCount, colCount uint32, partsDigest uint64, payload []byte) []byte {
		var hdr [columnGenerationSummaryHeaderBytes]byte
		binary.LittleEndian.PutUint32(hdr[0:4], columnGenerationSummaryMagic)
		binary.LittleEndian.PutUint16(hdr[4:6], version)
		binary.LittleEndian.PutUint16(hdr[6:8], 0)
		binary.LittleEndian.PutUint64(hdr[8:16], 1)
		binary.LittleEndian.PutUint64(hdr[16:24], 1)
		binary.LittleEndian.PutUint64(hdr[24:32], 1)
		binary.LittleEndian.PutUint64(hdr[32:40], partsDigest)
		binary.LittleEndian.PutUint32(hdr[40:44], partCount)
		binary.LittleEndian.PutUint32(hdr[44:48], colCount)
		binary.LittleEndian.PutUint32(hdr[48:52], uint32(len(payload)))
		binary.LittleEndian.PutUint32(hdr[52:56], uint32(len(payload)))
		binary.LittleEndian.PutUint32(hdr[56:60], crc.Checksum(payload))
		binary.LittleEndian.PutUint32(hdr[60:64], crc.Checksum(hdr[0:60]))
		out := make([]byte, 0, len(hdr)+len(payload))
		out = append(out, hdr[:]...)
		out = append(out, payload...)
		return out
	}

	writePartPrefix := func(buf *bytes.Buffer, ref ColumnAssetRef, rows, granules int, pflags uint8) {
		var vbuf [binary.MaxVarintLen64]byte
		putU := func(v uint64) {
			n := binary.PutUvarint(vbuf[:], v)
			buf.Write(vbuf[:n])
		}
		putU(ref.Generation)
		putU(ref.PartID)
		putU(uint64(ref.FileID))
		putU(uint64(ref.Offset))
		putU(uint64(ref.Length))
		var le4 [4]byte
		binary.LittleEndian.PutUint32(le4[:], ref.Checksum)
		buf.Write(le4[:])
		putU(uint64(rows))
		putU(uint64(granules))
		buf.WriteByte(pflags)
		putU(0) // intColCount = 0
	}

	ref := ColumnAssetRef{Generation: 1, PartID: 2, FileID: 1, Offset: 0, Length: 128, Checksum: 0xaa}
	digest := columnGenerationSummaryPartsDigestFromSummary([]ColumnGenerationPartSummary{{Ref: ref}})

	t.Run("V1LegacyPayloadDecodesCleanly", func(t *testing.T) {
		var payload bytes.Buffer
		payload.WriteByte(1) // colName len
		payload.WriteString("k")
		writePartPrefix(&payload, ref, 10, 1, colGenPartFlagHasIntStats)
		raw := buildRawFrame(columnGenerationSummaryVersionV1, 1, 1, digest, payload.Bytes())
		dec, err := decodeColumnGenerationSummary(raw)
		if err != nil {
			t.Fatalf("v1 decode failed: %v", err)
		}
		if dec.Version != columnGenerationSummaryVersionV1 || dec.Parts[0].HasStrStats {
			t.Fatalf("unexpected v1 decoded summary: ver=%d part0=%+v", dec.Version, dec.Parts[0])
		}
	})

	t.Run("V1RejectsStrStatsPartFlag", func(t *testing.T) {
		var payload bytes.Buffer
		writePartPrefix(&payload, ref, 10, 1, colGenPartFlagHasStrStats)
		raw := buildRawFrame(columnGenerationSummaryVersionV1, 1, 0, digest, payload.Bytes())
		if _, err := decodeColumnGenerationSummary(raw); err == nil {
			t.Fatalf("expected v1 with HasStrStats part flag to fail closed")
		}
	})

	t.Run("UnsupportedVersionFailsClosed", func(t *testing.T) {
		raw := buildRawFrame(columnGenerationSummaryVersion+1, 0, 0, 1, nil)
		if _, err := decodeColumnGenerationSummary(raw); err == nil || !strings.Contains(err.Error(), "unsupported version") {
			t.Fatalf("expected unsupported version error, got %v", err)
		}
	})

	t.Run("RejectsStrStatsWithoutPartFlag", func(t *testing.T) {
		var payload bytes.Buffer
		payload.WriteByte(1)
		payload.WriteString("s")
		writePartPrefix(&payload, ref, 10, 1, 0) // HasStrStats NOT set
		payload.WriteByte(1)                     // strColCount = 1
		payload.WriteByte(0)                     // colIdx = 0
		payload.WriteByte(colGenStrFlagAllNull)
		raw := buildRawFrame(columnGenerationSummaryVersion, 1, 1, digest, payload.Bytes())
		if _, err := decodeColumnGenerationSummary(raw); err == nil || !strings.Contains(err.Error(), "HasStrStats") {
			t.Fatalf("expected HasStrStats mismatch error, got %v", err)
		}
	})

	t.Run("RejectsInvalidStringStatFlagsAndBounds", func(t *testing.T) {
		cases := []struct {
			name   string
			sflags uint8
			minStr string
			maxStr string
			write  bool
		}{
			{name: "unknown_flag", sflags: 1 << 7},
			{name: "both_minmax_and_allnull", sflags: colGenStrFlagHasMinMax | colGenStrFlagAllNull},
			{name: "neither_minmax_nor_allnull", sflags: colGenStrFlagHasNull},
			{name: "min_gt_max", sflags: colGenStrFlagHasMinMax, minStr: "zzz", maxStr: "aaa", write: true},
			{name: "min_exceeds_64B", sflags: colGenStrFlagHasMinMax, minStr: strings.Repeat("a", 65), maxStr: strings.Repeat("z", 65), write: true},
			{name: "max_exceeds_64B", sflags: colGenStrFlagHasMinMax, minStr: "a", maxStr: strings.Repeat("z", 65), write: true},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var payload bytes.Buffer
				payload.WriteByte(1)
				payload.WriteString("s")
				writePartPrefix(&payload, ref, 10, 1, colGenPartFlagHasStrStats)
				payload.WriteByte(1) // strColCount = 1
				payload.WriteByte(0) // colIdx = 0
				payload.WriteByte(tc.sflags)
				if tc.write {
					var vbuf [binary.MaxVarintLen64]byte
					n := binary.PutUvarint(vbuf[:], uint64(len(tc.minStr)))
					payload.Write(vbuf[:n])
					payload.WriteString(tc.minStr)
					n = binary.PutUvarint(vbuf[:], uint64(len(tc.maxStr)))
					payload.Write(vbuf[:n])
					payload.WriteString(tc.maxStr)
				}
				raw := buildRawFrame(columnGenerationSummaryVersion, 1, 1, digest, payload.Bytes())
				if _, err := decodeColumnGenerationSummary(raw); err == nil {
					t.Fatalf("case %s: expected decode error, got nil", tc.name)
				}
			})
		}
	})

	t.Run("RejectsUnsortedAndHighCountStrStatsPreAlloc", func(t *testing.T) {
		var payload bytes.Buffer
		payload.WriteByte(1)
		payload.WriteString("a")
		payload.WriteByte(1)
		payload.WriteString("b")
		writePartPrefix(&payload, ref, 10, 1, colGenPartFlagHasStrStats)
		payload.WriteByte(2) // strColCount = 2
		payload.WriteByte(1) // colIdx = 1
		payload.WriteByte(colGenStrFlagAllNull)
		payload.WriteByte(1) // duplicate colIdx = 1
		payload.WriteByte(colGenStrFlagAllNull)
		raw := buildRawFrame(columnGenerationSummaryVersion, 1, 2, digest, payload.Bytes())
		if _, err := decodeColumnGenerationSummary(raw); err == nil || !strings.Contains(err.Error(), "unsorted or duplicate") {
			t.Fatalf("expected unsorted/duplicate str col error, got %v", err)
		}

		// High strColCount that cannot fit in remaining bytes must fail pre-alloc.
		var hiPayload bytes.Buffer
		for i := 0; i < 100; i++ {
			hiPayload.WriteByte(1)
			hiPayload.WriteByte('a')
		}
		writePartPrefix(&hiPayload, ref, 10, 1, colGenPartFlagHasStrStats)
		hiPayload.WriteByte(90) // claims 90 str stats (needs >= 180 bytes), 0 remaining!
		hiRaw := buildRawFrame(columnGenerationSummaryVersion, 1, 100, digest, hiPayload.Bytes())
		if _, err := decodeColumnGenerationSummary(hiRaw); err == nil || !strings.Contains(err.Error(), "cannot fit in remaining") {
			t.Fatalf("expected pre-alloc str_col_count error, got %v", err)
		}
	})

	t.Run("EncoderRejectsOversizedStringStat", func(t *testing.T) {
		bad := &ColumnGenerationSummary{
			ColNames: []string{"url"},
			Parts: []ColumnGenerationPartSummary{
				{
					Ref:           ref,
					Rows:          1,
					HasStrStats:   true,
					strColIndices: []uint32{0},
					strColStats: []ColumnGenerationStringColumnStats{
						{HasMinMax: true, Min: "a", Max: strings.Repeat("z", columnGenerationSummaryMaxStringBytes+1)},
					},
				},
			},
		}
		if _, err := encodeColumnGenerationSummary(bad); err == nil {
			t.Fatalf("expected encodeColumnGenerationSummary to reject >64B string stat")
		}
	})
}

func TestColumnGenerationSummary_ColdQ7StringMinMaxZeroPartOpensAndWideFallback(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	cols := []ColumnStoreColumn{
		{Name: "counter_id", Path: "counter_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "event_date", Path: "event_date", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "event_time", Path: "event_time", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "search_phrase", Path: "search_phrase", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "url", Path: "url", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "opt_tag", Path: "opt_tag", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: TypedStorageOwnerColumnPart},
	}

	openCol := func() (*Collection, func() error) {
		d, cleanupErr, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
		}
		mgr := NewCollectionManager(d)
		col, err := mgr.OpenCollection("gen_summary_q7")
		if err != nil {
			_ = cleanupErr()
			t.Fatalf("OpenCollection: %v", err)
		}
		return col, func() error {
			resetAllColdColumnCachesIncludingGenSummaryForRoot(d.ColumnAssetRootDir())
			return cleanupErr()
		}
	}

	var (
		wantCount      int64
		wantCounterSum int64
		wantMinDate    = "9999-99-99"
		wantMaxDate    = ""
		wantMinPhrase  = "zzzz"
		wantMaxPhrase  = ""
		wantMinURL     = "zzzz"
		wantMaxURL     = ""
		wantMinOpt     = "zzzz"
		wantMaxOpt     = ""
		rootDir        string
		assetNamespace string
	)
	{
		d, cleanupErr, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
		}
		mgr := NewCollectionManager(d)
		colOpts, err := NewColumnCollectionOptions(EnginePresetConfig{
			DocumentFormat:      DocumentFormatJSON,
			Columns:             cols,
			SortKey:             []ColumnSortKey{{Column: "counter_id"}},
			RetainedPayload:     ColumnRetainedPayloadNone,
			ProfileSupport:      ColumnStoreProfileBenchmarkRelaxed,
			OmitPrimaryKeyIndex: true,
		})
		if err != nil {
			_ = cleanupErr()
			t.Fatalf("NewColumnCollectionOptions: %v", err)
		}
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "gen_summary_q7", Options: colOpts}); err != nil {
			_ = cleanupErr()
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("gen_summary_q7")
		if err != nil {
			_ = cleanupErr()
			t.Fatalf("OpenCollection: %v", err)
		}
		for p := 0; p < 6; p++ {
			const n = 200
			ids := make([][]byte, n)
			docs := make([][]byte, n)
			for i := 0; i < n; i++ {
				cid := int64(p*100 + (i % 17))
				day := 1 + p*5 + (i % 4)
				evDate := fmt.Sprintf("2013-07-%02d", day)
				evTime := fmt.Sprintf("%s %02d:%02d:%02d", evDate, i%24, i%60, (p*7+i)%60)
				phrase := ""
				if i%3 == 1 {
					phrase = fmt.Sprintf("query-%02d-%03d", p, i)
				} else if i%3 == 2 {
					phrase = fmt.Sprintf("поиск-%02d", p) // non-ASCII UTF-8
				}
				// Wide URL > 64 bytes so it must be omitted from ColumnGenerationSummary.
				url := fmt.Sprintf("https://example.invalid/path/segment/%02d/%04d/%s", p, i, strings.Repeat("u", 72))

				wantCount++
				wantCounterSum += cid
				if evDate < wantMinDate {
					wantMinDate = evDate
				}
				if evDate > wantMaxDate {
					wantMaxDate = evDate
				}
				if phrase < wantMinPhrase {
					wantMinPhrase = phrase
				}
				if phrase > wantMaxPhrase {
					wantMaxPhrase = phrase
				}
				if url < wantMinURL {
					wantMinURL = url
				}
				if url > wantMaxURL {
					wantMaxURL = url
				}

				row := map[string]any{
					"counter_id":    cid,
					"event_date":    evDate,
					"event_time":    evTime,
					"search_phrase": phrase,
					"url":           url,
				}
				// Part 0: all NULL opt_tag; Parts 1..2: mixed NULL + non-null; Parts 3..5: non-null.
				if p >= 3 || (p >= 1 && i%2 == 0) {
					tag := fmt.Sprintf("tag_%02d_%03d", p, i)
					row["opt_tag"] = tag
					if tag < wantMinOpt {
						wantMinOpt = tag
					}
					if tag > wantMaxOpt {
						wantMaxOpt = tag
					}
				}
				raw, err := json.Marshal(row)
				if err != nil {
					t.Fatalf("json.Marshal: %v", err)
				}
				ids[i] = []byte(fmt.Sprintf("p%d_r%04d", p, i))
				docs[i] = raw
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch %d: %v", p, err)
			}
		}
		if _, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
			MergeInsertOnlyParts: true,
			TargetMergedPartRows: 300,
		}); err != nil {
			t.Fatalf("ColumnStoreCompact: %v", err)
		}
		view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
		if err != nil {
			t.Fatalf("prepare view: %v", err)
		}
		rootDir = view.ColumnAssetRootDir
		assetNamespace = view.AssetNamespace
		closeView()
		resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
		if err := cleanupErr(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}

	summaryPath, ns, err := columnGenerationSummaryFilePath(rootDir, assetNamespace)
	if err != nil {
		t.Fatalf("columnGenerationSummaryFilePath: %v", err)
	}
	info, err := os.Stat(summaryPath)
	if err != nil {
		t.Fatalf("expected gen_summary_v1.tcs: %v", err)
	}
	if info.Size() <= 0 || info.Size() >= 100<<10 {
		t.Fatalf("unexpected gen_summary_v1.tcs size=%d", info.Size())
	}

	// Verify decoded summary omits wide "url" while capturing bounded string columns.
	rawSummary, err := os.ReadFile(summaryPath)
	if err != nil {
		t.Fatalf("ReadFile summary: %v", err)
	}
	decSummary, err := decodeColumnGenerationSummary(rawSummary)
	if err != nil {
		t.Fatalf("decodeColumnGenerationSummary: %v", err)
	}
	if decSummary.Version != columnGenerationSummaryVersion {
		t.Fatalf("summary version=%d want %d", decSummary.Version, columnGenerationSummaryVersion)
	}
	for pi := range decSummary.Parts {
		p := &decSummary.Parts[pi]
		if _, hasURL := decSummary.strColumn(p, "url"); hasURL {
			t.Fatalf("part %d unexpectedly stored wide >64B column url in summary", pi)
		}
		if st, ok := decSummary.strColumn(p, "event_date"); !ok || !st.HasMinMax {
			t.Fatalf("part %d missing event_date string stat: ok=%v st=%+v", pi, ok, st)
		}
	}

	col, cleanup := openCol()
	defer func() { _ = cleanup() }()

	// Hide ALL .tca segment files to physically prove Q7 + mixed string/int
	// metadata aggregates perform 0 .tca opens and 0 CRC bytes!
	hiddenDir := filepath.Join(t.TempDir(), "hidden_q7_segs")
	if err := os.MkdirAll(hiddenDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	segEntries, err := os.ReadDir(ns.SegmentDir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	var moved []string
	restoreSegments := func() {
		for _, name := range moved {
			_ = os.Rename(filepath.Join(hiddenDir, name), filepath.Join(ns.SegmentDir, name))
		}
		moved = nil
	}
	defer restoreSegments()
	for _, e := range segEntries {
		if strings.HasSuffix(e.Name(), ".tca") {
			if err := os.Rename(filepath.Join(ns.SegmentDir, e.Name()), filepath.Join(hiddenDir, e.Name())); err != nil {
				t.Fatalf("hide %s: %v", e.Name(), err)
			}
			moved = append(moved, e.Name())
		}
	}
	if len(moved) == 0 {
		t.Fatalf("expected at least one .tca segment")
	}

	q7AndMixedSpecs := []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggMin, Column: "event_date"},
		{Op: ColumnMetadataAggMax, Column: "event_date"},
		{Op: ColumnMetadataAggCountStar},
		{Op: ColumnMetadataAggSum, Column: "counter_id"},
		{Op: ColumnMetadataAggMin, Column: "search_phrase"},
		{Op: ColumnMetadataAggMax, Column: "search_phrase"},
		{Op: ColumnMetadataAggMin, Column: "opt_tag"},
		{Op: ColumnMetadataAggMax, Column: "opt_tag"},
	}

	resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
	fullBefore := columnAssetFullChecksumBytes.Load()
	secBefore := columnAssetSectionChecksumBytes.Load()

	resGen, err := col.QueryColumnMetadataAggregates(ctx, q7AndMixedSpecs)
	if err != nil {
		t.Fatalf("cold Q7 QueryColumnMetadataAggregates failed with hidden .tca files: %v", err)
	}
	if columnAssetFullChecksumBytes.Load() != fullBefore || columnAssetSectionChecksumBytes.Load() != secBefore {
		t.Fatalf("expected 0 .tca CRC bytes for Q7 via generation summary")
	}
	if resGen.RowsExamined != wantCount {
		t.Fatalf("RowsExamined=%d want %d", resGen.RowsExamined, wantCount)
	}
	assertStrAgg := func(idx int, want string) {
		t.Helper()
		v := resGen.Values[idx]
		if !v.HasValue || !v.IsString || v.String != want {
			t.Fatalf("spec[%d]=%+v want string %q", idx, v, want)
		}
	}
	assertStrAgg(0, wantMinDate)
	assertStrAgg(1, wantMaxDate)
	if !resGen.Values[2].HasValue || resGen.Values[2].Int64 != wantCount {
		t.Fatalf("COUNT(*)=%+v want %d", resGen.Values[2], wantCount)
	}
	if !resGen.Values[3].HasValue || resGen.Values[3].Int64 != wantCounterSum {
		t.Fatalf("SUM(counter_id)=%+v want %d", resGen.Values[3], wantCounterSum)
	}
	assertStrAgg(4, wantMinPhrase)
	assertStrAgg(5, wantMaxPhrase)
	assertStrAgg(6, wantMinOpt)
	assertStrAgg(7, wantMaxOpt)

	// Restore .tca files: wide >64B column ("url") MUST gracefully fall back to per-part reads!
	restoreSegments()
	resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
	urlSpecs := []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggMin, Column: "url"},
		{Op: ColumnMetadataAggMax, Column: "url"},
		{Op: ColumnMetadataAggMin, Column: "event_date"},
	}
	resURL, err := col.QueryColumnMetadataAggregates(ctx, urlSpecs)
	if err != nil {
		t.Fatalf("wide-string fallback QueryColumnMetadataAggregates failed: %v", err)
	}
	if !resURL.Values[0].HasValue || !resURL.Values[0].IsString || resURL.Values[0].String != wantMinURL {
		t.Fatalf("MIN(url)=%+v want %q", resURL.Values[0], wantMinURL)
	}
	if !resURL.Values[1].HasValue || !resURL.Values[1].IsString || resURL.Values[1].String != wantMaxURL {
		t.Fatalf("MAX(url)=%+v want %q", resURL.Values[1], wantMaxURL)
	}
	if !resURL.Values[2].HasValue || !resURL.Values[2].IsString || resURL.Values[2].String != wantMinDate {
		t.Fatalf("MIN(event_date)=%+v want %q", resURL.Values[2], wantMinDate)
	}

	// Remove gen_summary_v1.tcs and verify exact bit-for-bit parity with per-part fallback!
	if err := os.Remove(summaryPath); err != nil {
		t.Fatalf("Remove summary: %v", err)
	}
	resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
	resFallback, err := col.QueryColumnMetadataAggregates(ctx, q7AndMixedSpecs)
	if err != nil {
		t.Fatalf("fallback QueryColumnMetadataAggregates: %v", err)
	}
	if resFallback.RowsExamined != resGen.RowsExamined {
		t.Fatalf("RowsExamined mismatch: fallback=%d summary=%d", resFallback.RowsExamined, resGen.RowsExamined)
	}
	for i := range resGen.Values {
		if resFallback.Values[i] != resGen.Values[i] {
			t.Fatalf("spec[%d] mismatch: fallback=%+v summary=%+v", i, resFallback.Values[i], resGen.Values[i])
		}
	}

	// Write a valid legacy v1 sidecar for the same generation -> Q7 must cleanly
	// fall back to .tca reads, and BuildColumnGenerationSummary must upgrade v1 -> v2!
	var v1Payload bytes.Buffer
	var vbuf [binary.MaxVarintLen64]byte
	putU := func(v uint64) {
		n := binary.PutUvarint(vbuf[:], v)
		v1Payload.Write(vbuf[:n])
	}
	for _, p := range decSummary.Parts {
		putU(p.Ref.Generation)
		putU(p.Ref.PartID)
		putU(uint64(p.Ref.FileID))
		putU(uint64(p.Ref.Offset))
		putU(uint64(p.Ref.Length))
		var le4 [4]byte
		binary.LittleEndian.PutUint32(le4[:], p.Ref.Checksum)
		v1Payload.Write(le4[:])
		putU(uint64(p.Rows))
		putU(uint64(p.Granules))
		v1Payload.WriteByte(0) // no int stats, no str stats
		putU(0)
	}
	v1Raw := make([]byte, columnGenerationSummaryHeaderBytes+v1Payload.Len())
	binary.LittleEndian.PutUint32(v1Raw[0:4], columnGenerationSummaryMagic)
	binary.LittleEndian.PutUint16(v1Raw[4:6], columnGenerationSummaryVersionV1)
	binary.LittleEndian.PutUint16(v1Raw[6:8], 0)
	binary.LittleEndian.PutUint64(v1Raw[8:16], decSummary.ManifestGeneration)
	binary.LittleEndian.PutUint64(v1Raw[16:24], decSummary.ActiveManifestChecksum)
	binary.LittleEndian.PutUint64(v1Raw[24:32], decSummary.SchemaHash)
	binary.LittleEndian.PutUint64(v1Raw[32:40], decSummary.PartsDigest)
	binary.LittleEndian.PutUint32(v1Raw[40:44], uint32(len(decSummary.Parts)))
	binary.LittleEndian.PutUint32(v1Raw[44:48], 0)
	binary.LittleEndian.PutUint32(v1Raw[48:52], uint32(v1Payload.Len()))
	binary.LittleEndian.PutUint32(v1Raw[52:56], uint32(v1Payload.Len()))
	binary.LittleEndian.PutUint32(v1Raw[56:60], crc.Checksum(v1Payload.Bytes()))
	binary.LittleEndian.PutUint32(v1Raw[60:64], crc.Checksum(v1Raw[0:60]))
	copy(v1Raw[columnGenerationSummaryHeaderBytes:], v1Payload.Bytes())
	if err := os.WriteFile(summaryPath, v1Raw, 0o600); err != nil {
		t.Fatalf("write v1 summary: %v", err)
	}
	resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)

	resV1Fallback, err := col.QueryColumnMetadataAggregates(ctx, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggMin, Column: "event_date"},
		{Op: ColumnMetadataAggMax, Column: "event_date"},
	})
	if err != nil {
		t.Fatalf("v1 fallback QueryColumnMetadataAggregates failed: %v", err)
	}
	if resV1Fallback.Values[0].String != wantMinDate || resV1Fallback.Values[1].String != wantMaxDate {
		t.Fatalf("v1 fallback got %+v want %q..%q", resV1Fallback.Values, wantMinDate, wantMaxDate)
	}

	built, err := col.BuildColumnGenerationSummary(ctx)
	if err != nil || !built {
		t.Fatalf("BuildColumnGenerationSummary upgrade v1->v2: built=%v err=%v", built, err)
	}
	upgradedBytes, err := os.ReadFile(summaryPath)
	if err != nil {
		t.Fatalf("ReadFile upgraded summary: %v", err)
	}
	upgradedSummary, err := decodeColumnGenerationSummary(upgradedBytes)
	if err != nil || upgradedSummary.Version != columnGenerationSummaryVersion {
		t.Fatalf("expected upgraded v2 summary, got ver=%v err=%v", upgradedSummary, err)
	}
}

func TestColumnGenerationSummary_ColdQ37DateRangeAndStringZonePruningZeroPrunedPartOpens(t *testing.T) {
	ctx := context.Background()
	cols := []ColumnStoreColumn{
		{Name: "counter_id", Path: "counter_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "event_date", Path: "event_date", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "country", Path: "country", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "url", Path: "url", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "payload", Path: "payload", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
	}
	col, _, cleanup := openColdV4TestCollection(t, "gen_summary_q37_prune", cols, []ColumnSortKey{{Column: "counter_id"}}, ColumnRetainedPayloadNone)
	defer cleanup()

	// Insert 8 parts covering months 2013-01 .. 2013-08; every part contains counter_id == 62
	// so ONLY the EventDate range predicate can prune non-July parts!
	const numParts = 8
	const rowsPerPart = 240
	var wantJulyCounter62Sum int64
	var wantJulyCounter62Rows int64
	for p := 0; p < numParts; p++ {
		month := p + 1
		country := fmt.Sprintf("c%d", p)
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			cid := int64(60 + (i % 5)) // includes 62 in every part
			day := 1 + (i % 20)
			evDate := fmt.Sprintf("2013-%02d-%02d", month, day)
			pay := int64(month*1000 + i)
			if month == 7 && cid == 62 {
				wantJulyCounter62Rows++
				wantJulyCounter62Sum += pay
			}
			row := map[string]any{
				"counter_id": cid,
				"event_date": evDate,
				"country":    country,
				"url":        fmt.Sprintf("https://hits.invalid/%02d/%04d/%s", month, i, strings.Repeat("w", 70)),
				"payload":    pay,
			}
			raw, err := json.Marshal(row)
			if err != nil {
				t.Fatalf("json.Marshal: %v", err)
			}
			ids[i] = []byte(fmt.Sprintf("p%d_r%04d", p, i))
			docs[i] = raw
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch %d: %v", p, err)
		}
	}

	built, err := col.BuildColumnGenerationSummary(ctx)
	if err != nil || !built {
		t.Fatalf("BuildColumnGenerationSummary: built=%v err=%v", built, err)
	}

	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if err != nil {
		t.Fatalf("prepare view: %v", err)
	}
	rootDir := view.ColumnAssetRootDir
	assetNamespace := view.AssetNamespace
	if len(view.TypedColumnPartRefs) != numParts {
		closeView()
		t.Fatalf("expected %d parts, got %d", numParts, len(view.TypedColumnPartRefs))
	}
	partRefs := make([]ColumnAssetRef, numParts)
	for i := range view.TypedColumnPartRefs {
		partRefs[i] = view.TypedColumnPartRefs[i].Ref
	}
	closeView()

	_, ns, err := columnGenerationSummaryFilePath(rootDir, assetNamespace)
	if err != nil {
		t.Fatalf("columnGenerationSummaryFilePath: %v", err)
	}

	// July is Part 6 (month == 7). Hide EVERY other segment file so opening any
	// pruned part's .tca file immediately fails!
	const targetPart = 6
	targetFileID := partRefs[targetPart].FileID
	hiddenDir := filepath.Join(t.TempDir(), "hidden_q37_pruned")
	if err := os.MkdirAll(hiddenDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	var moved []string
	restoreMoved := func() {
		for _, name := range moved {
			_ = os.Rename(filepath.Join(hiddenDir, name), filepath.Join(ns.SegmentDir, name))
		}
		moved = nil
	}
	defer restoreMoved()
	seenFile := map[uint32]bool{targetFileID: true}
	for _, ref := range partRefs {
		if seenFile[ref.FileID] {
			continue
		}
		seenFile[ref.FileID] = true
		name := columnAssetSegmentFileName(ref.FileID)
		if err := os.Rename(filepath.Join(ns.SegmentDir, name), filepath.Join(hiddenDir, name)); err != nil {
			t.Fatalf("hide pruned segment %s: %v", name, err)
		}
		moved = append(moved, name)
	}

	// 1. Q37-Q43 shape: CounterID = 62 AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-31'.
	resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
	var gotRows, gotSum int64
	var mu sync.Mutex
	stats, err := col.ScanProjectedColumnsParallel(ctx, []string{"counter_id", "event_date", "payload"}, ColumnarBatchScanOptions{
		Workers:           4,
		ZeroCopyGranules:  true,
		FilterOnlyColumns: []bool{false, true, false},
		ZonePredicates: []ColumnZonePredicate{
			{Column: "counter_id", Op: ColumnZoneOpEq, IntVal: 62},
			{Column: "event_date", Op: ColumnZoneOpGte, IsString: true, StrVal: "2013-07-01"},
			{Column: "event_date", Op: ColumnZoneOpLte, IsString: true, StrVal: "2013-07-31"},
		},
	}, func(_ int, batch *ProjectedColumnBatch) error {
		var localRows, localSum int64
		cids := batch.Columns[0].Int64s
		pays := batch.Columns[2].Int64s
		for i := 0; i < batch.Rows; i++ {
			if cids[i] == 62 {
				localRows++
				localSum += pays[i]
			}
		}
		mu.Lock()
		gotRows += localRows
		gotSum += localSum
		mu.Unlock()
		return nil
	})
	if err != nil {
		t.Fatalf("Q37-Q43 ScanProjectedColumnsParallel failed with hidden pruned segments: %v", err)
	}
	if gotRows != wantJulyCounter62Rows || gotSum != wantJulyCounter62Sum {
		t.Fatalf("got rows=%d sum=%d want rows=%d sum=%d", gotRows, gotSum, wantJulyCounter62Rows, wantJulyCounter62Sum)
	}
	if stats.PartsTotal != numParts || stats.PartsPruned != numParts-1 || stats.PartsScanned != 1 {
		t.Fatalf("unexpected stats=%+v want PartsTotal=%d PartsPruned=%d PartsScanned=1", stats, numParts, numParts-1)
	}
	// On the surviving July part (2013-07-01..2013-07-20), BOTH EventDate bounds are
	// proven always-true from ColumnGenerationSummary on cold scan -> filter-only EventDate skipped!
	if stats.AlwaysTrueParts != 1 || stats.SkippedFilterOnlyColParts < 1 {
		t.Fatalf("expected cold always-true filter-only EventDate skip, got stats=%+v", stats)
	}

	// 2. String Eq / In pruning on country == "c6" (only Part 6).
	resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
	inStats, err := col.ScanProjectedColumnsParallel(ctx, []string{"payload"}, ColumnarBatchScanOptions{
		Workers:          2,
		ZeroCopyGranules: true,
		ZonePredicates: []ColumnZonePredicate{
			{Column: "country", Op: ColumnZoneOpIn, IsString: true, StrSet: []string{"c6", "c99"}},
		},
	}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
	if err != nil {
		t.Fatalf("IN string pruning failed with hidden pruned segments: %v", err)
	}
	if inStats.PartsPruned != numParts-1 || inStats.PartsScanned != 1 {
		t.Fatalf("IN string pruning stats=%+v want PartsPruned=%d PartsScanned=1", inStats, numParts-1)
	}

	// 3. 100%-pruned string range query (EventDate >= '2014-01-01') with ALL .tca files hidden!
	targetSegName := columnAssetSegmentFileName(targetFileID)
	if err := os.Rename(filepath.Join(ns.SegmentDir, targetSegName), filepath.Join(hiddenDir, targetSegName)); err != nil {
		t.Fatalf("hide target segment: %v", err)
	}
	moved = append(moved, targetSegName)

	resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
	emptyStats, err := col.ScanProjectedColumnsParallel(ctx, []string{"payload"}, ColumnarBatchScanOptions{
		Workers:          2,
		ZeroCopyGranules: true,
		ZonePredicates: []ColumnZonePredicate{
			{Column: "event_date", Op: ColumnZoneOpGte, IsString: true, StrVal: "2014-01-01"},
		},
	}, func(_ int, _ *ProjectedColumnBatch) error {
		t.Fatalf("callback must not run when all parts pruned")
		return nil
	})
	if err != nil {
		t.Fatalf("all-pruned string scan failed: %v", err)
	}
	if emptyStats.PartsTotal != numParts || emptyStats.PartsPruned != numParts || emptyStats.PartsScanned != 0 {
		t.Fatalf("all-pruned stats=%+v want PartsPruned=%d PartsScanned=0", emptyStats, numParts)
	}

	// 4. Restore segments: Neq pruning (country != "c6" prunes Part 6 cleanly).
	restoreMoved()
	resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
	neqStats, err := col.ScanProjectedColumnsParallel(ctx, []string{"payload"}, ColumnarBatchScanOptions{
		Workers:          2,
		ZeroCopyGranules: true,
		ZonePredicates: []ColumnZonePredicate{
			{Column: "country", Op: ColumnZoneOpNeq, IsString: true, StrVal: "c6"},
		},
	}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
	if err != nil {
		t.Fatalf("Neq string pruning failed: %v", err)
	}
	if neqStats.PartsPruned != 1 || neqStats.PartsScanned != numParts-1 {
		t.Fatalf("Neq stats=%+v want PartsPruned=1 PartsScanned=%d", neqStats, numParts-1)
	}
}

func TestColumnGenerationSummary_ColdStringOrderByZoneAndTopKZeroPrunedOpens(t *testing.T) {
	ctx := context.Background()
	cols := []ColumnStoreColumn{
		{Name: "event_time", Path: "event_time", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "search_phrase", Path: "search_phrase", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	col, _, cleanup := openColdV4TestCollection(t, "gen_summary_str_topk", cols, nil, ColumnRetainedPayloadNone)
	defer cleanup()

	// Insert 8 parts in scrambled chronological order so part ordering MUST sort
	// by EventTime [Min, Max] from ColumnGenerationSummary!
	days := []int{5, 2, 7, 1, 8, 3, 6, 4}
	const rowsPerPart = 100
	for p, day := range days {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			et := fmt.Sprintf("2013-07-%02d %02d:%02d:%02d", day, i/60, i%60, i%10)
			sp := fmt.Sprintf("phrase_d%02d_%03d", day, i)
			raw, err := json.Marshal(map[string]any{
				"event_time":    et,
				"search_phrase": sp,
			})
			if err != nil {
				t.Fatalf("json.Marshal: %v", err)
			}
			ids[i] = []byte(fmt.Sprintf("p%d_r%04d", p, i))
			docs[i] = raw
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch %d: %v", p, err)
		}
	}

	built, err := col.BuildColumnGenerationSummary(ctx)
	if err != nil || !built {
		t.Fatalf("BuildColumnGenerationSummary: built=%v err=%v", built, err)
	}

	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if err != nil {
		t.Fatalf("prepare view: %v", err)
	}
	rootDir := view.ColumnAssetRootDir
	assetNamespace := view.AssetNamespace
	partRefs := make([]ColumnAssetRef, len(view.TypedColumnPartRefs))
	for i := range view.TypedColumnPartRefs {
		partRefs[i] = view.TypedColumnPartRefs[i].Ref
	}
	closeView()

	_, ns, err := columnGenerationSummaryFilePath(rootDir, assetNamespace)
	if err != nil {
		t.Fatalf("columnGenerationSummaryFilePath: %v", err)
	}

	hideAllExcept := func(keepFileID uint32) func() {
		hiddenDir := filepath.Join(t.TempDir(), "hidden_topk_segs")
		if err := os.MkdirAll(hiddenDir, 0o700); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		var moved []string
		seen := map[uint32]bool{keepFileID: true}
		for _, ref := range partRefs {
			if seen[ref.FileID] {
				continue
			}
			seen[ref.FileID] = true
			name := columnAssetSegmentFileName(ref.FileID)
			if err := os.Rename(filepath.Join(ns.SegmentDir, name), filepath.Join(hiddenDir, name)); err != nil {
				t.Fatalf("hide %s: %v", name, err)
			}
			moved = append(moved, name)
		}
		return func() {
			for _, name := range moved {
				_ = os.Rename(filepath.Join(hiddenDir, name), filepath.Join(ns.SegmentDir, name))
			}
		}
	}

	// ASC Top-10: earliest part is day=1 (index 3 in days). Hide ALL other 7 parts!
	t.Run("ASC_TopK_ZeroPrunedPartOpens", func(t *testing.T) {
		restore := hideAllExcept(partRefs[3].FileID)
		defer restore()

		resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
		bound := &ColumnTopKBound{Column: "event_time", IsString: true, Desc: false}
		var top []string
		stats, err := col.ScanProjectedColumnsParallel(ctx, []string{"event_time", "search_phrase"}, ColumnarBatchScanOptions{
			Workers:           1,
			ZeroCopyGranules:  true,
			OrderByZoneColumn: "event_time",
			OrderByZoneDesc:   false,
			TopKBound:         bound,
		}, func(_ int, batch *ProjectedColumnBatch) error {
			for i := 0; i < batch.Rows; i++ {
				v, ok := projectedColumnStringValueAt(&batch.Columns[0], i)
				if !ok {
					t.Fatalf("missing event_time value at row %d", i)
				}
				top = append(top, v)
			}
			sort.Strings(top)
			if len(top) > 10 {
				top = top[:10]
			}
			if len(top) == 10 {
				bound.UpdateString(top[9])
			}
			return nil
		})
		if err != nil {
			t.Fatalf("ASC string Top-K scan failed with hidden tail segments: %v", err)
		}
		if stats.PartsScanned != 1 || stats.PartsPruned != int64(len(days)-1) {
			t.Fatalf("ASC Top-K stats=%+v want PartsScanned=1 PartsPruned=%d", stats, len(days)-1)
		}
		if len(top) != 10 || !strings.HasPrefix(top[0], "2013-07-01") {
			t.Fatalf("unexpected ASC top-10: %v", top)
		}
	})

	// DESC Top-10: latest part is day=8 (index 4 in days). Hide ALL other 7 parts!
	t.Run("DESC_TopK_ZeroPrunedPartOpens", func(t *testing.T) {
		restore := hideAllExcept(partRefs[4].FileID)
		defer restore()

		resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
		bound := &ColumnTopKBound{Column: "event_time", IsString: true, Desc: true}
		var top []string
		stats, err := col.ScanProjectedColumnsParallel(ctx, []string{"event_time", "search_phrase"}, ColumnarBatchScanOptions{
			Workers:           1,
			ZeroCopyGranules:  true,
			OrderByZoneColumn: "event_time",
			OrderByZoneDesc:   true,
			TopKBound:         bound,
		}, func(_ int, batch *ProjectedColumnBatch) error {
			for i := 0; i < batch.Rows; i++ {
				v, ok := projectedColumnStringValueAt(&batch.Columns[0], i)
				if !ok {
					t.Fatalf("missing event_time value at row %d", i)
				}
				top = append(top, v)
			}
			sort.Slice(top, func(i, j int) bool { return top[i] > top[j] })
			if len(top) > 10 {
				top = top[:10]
			}
			if len(top) == 10 {
				bound.UpdateString(top[9])
			}
			return nil
		})
		if err != nil {
			t.Fatalf("DESC string Top-K scan failed with hidden earlier segments: %v", err)
		}
		if stats.PartsScanned != 1 || stats.PartsPruned != int64(len(days)-1) {
			t.Fatalf("DESC Top-K stats=%+v want PartsScanned=1 PartsPruned=%d", stats, len(days)-1)
		}
		if len(top) != 10 || !strings.HasPrefix(top[0], "2013-07-08") {
			t.Fatalf("unexpected DESC top-10: %v", top)
		}
	})
}

func TestColumnGenerationSummary_NullableEmptyUTF8RequireNoNullsParity(t *testing.T) {
	ctx := context.Background()
	cols := []ColumnStoreColumn{
		{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "opt_str", Path: "opt_str", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "req_str", Path: "req_str", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: false, Owner: TypedStorageOwnerColumnPart},
	}
	col, d, cleanup := openColdV4TestCollection(t, "gen_summary_str_parity", cols, nil, ColumnRetainedPayloadNone)
	defer cleanup()

	// 5 parts with distinct null / empty-string / UTF-8 / constant patterns:
	//   Part 0: opt_str all NULL;               req_str = ""
	//   Part 1: opt_str mixed NULL + "" + "a";  req_str = "alpha"
	//   Part 2: opt_str non-null "β" .. "日本語🚀"; req_str = "βeta"
	//   Part 3: opt_str non-null const "const"; req_str = "const"
	//   Part 4: opt_str mixed NULL + "const";   req_str = "const"
	partSpecs := [][]map[string]any{
		{
			{"id": 1, "req_str": ""},
			{"id": 2, "req_str": ""},
		},
		{
			{"id": 10, "req_str": "alpha"},
			{"id": 11, "opt_str": "", "req_str": "alpha"},
			{"id": 12, "opt_str": "a", "req_str": "alpha"},
		},
		{
			{"id": 20, "opt_str": "βeta", "req_str": "βeta"},
			{"id": 21, "opt_str": "日本語🚀", "req_str": "βeta"},
		},
		{
			{"id": 30, "opt_str": "const", "req_str": "const"},
			{"id": 31, "opt_str": "const", "req_str": "const"},
		},
		{
			{"id": 40, "req_str": "const"},
			{"id": 41, "opt_str": "const", "req_str": "const"},
		},
	}
	for p, rows := range partSpecs {
		ids := make([][]byte, len(rows))
		docs := make([][]byte, len(rows))
		for i, row := range rows {
			raw, err := json.Marshal(row)
			if err != nil {
				t.Fatalf("json.Marshal: %v", err)
			}
			ids[i] = []byte(fmt.Sprintf("p%d_r%d", p, i))
			docs[i] = raw
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch %d: %v", p, err)
		}
	}

	built, err := col.BuildColumnGenerationSummary(ctx)
	if err != nil || !built {
		t.Fatalf("BuildColumnGenerationSummary: built=%v err=%v", built, err)
	}

	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if err != nil {
		t.Fatalf("prepare view: %v", err)
	}
	rootDir := d.ColumnAssetRootDir()
	summaryPath, _, err := columnGenerationSummaryFilePath(rootDir, view.AssetNamespace)
	closeView()
	if err != nil {
		t.Fatalf("columnGenerationSummaryFilePath: %v", err)
	}
	savedSummary, err := os.ReadFile(summaryPath)
	if err != nil {
		t.Fatalf("ReadFile summary: %v", err)
	}

	evalRowPred := func(colSlice *ProjectedColumnSlice, rowIdx int, pred ColumnZonePredicate) bool {
		if len(colSlice.Valid) > 0 && !colSlice.Valid[rowIdx] {
			return false
		}
		if len(colSlice.Missing) > 0 && colSlice.Missing[rowIdx] {
			return false
		}
		v, ok := projectedColumnStringValueAt(colSlice, rowIdx)
		if !ok {
			return false
		}
		op, neg := typedColumnAdapterNormalizeZoneOp(pred.Op, pred.Negated)
		switch op {
		case ColumnZoneOpEq:
			return v == pred.StrVal
		case ColumnZoneOpNeq:
			return v != pred.StrVal
		case ColumnZoneOpLt:
			return v < pred.StrVal
		case ColumnZoneOpLte:
			return v <= pred.StrVal
		case ColumnZoneOpGt:
			return v > pred.StrVal
		case ColumnZoneOpGte:
			return v >= pred.StrVal
		case ColumnZoneOpIn:
			found := false
			for _, s := range pred.StrSet {
				if v == s {
					found = true
					break
				}
			}
			if neg {
				return !found
			}
			return found
		default:
			return true
		}
	}

	runScan := func(preds []ColumnZonePredicate) (matchedIDs []int64, rawIDs []int64, stats ColumnarBatchScanStats) {
		resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
		var mu sync.Mutex
		stats, err := col.ScanProjectedColumnsParallel(ctx, []string{"id", "opt_str", "req_str"}, ColumnarBatchScanOptions{
			Workers:          2,
			ZeroCopyGranules: true,
			ZonePredicates:   preds,
		}, func(_ int, batch *ProjectedColumnBatch) error {
			mu.Lock()
			for i := 0; i < batch.Rows; i++ {
				id := batch.Columns[0].Int64s[i]
				rawIDs = append(rawIDs, id)
				keep := true
				for _, p := range preds {
					colIdx := 1
					if p.Column == "req_str" {
						colIdx = 2
					}
					if !evalRowPred(&batch.Columns[colIdx], i, p) {
						keep = false
						break
					}
				}
				if keep {
					matchedIDs = append(matchedIDs, id)
				}
			}
			mu.Unlock()
			return nil
		})
		if err != nil {
			t.Fatalf("ScanProjectedColumnsParallel(%+v): %v", preds, err)
		}
		sort.Slice(matchedIDs, func(i, j int) bool { return matchedIDs[i] < matchedIDs[j] })
		sort.Slice(rawIDs, func(i, j int) bool { return rawIDs[i] < rawIDs[j] })
		return matchedIDs, rawIDs, stats
	}

	predCases := []struct {
		name  string
		preds []ColumnZonePredicate
	}{
		{name: "opt_eq_empty", preds: []ColumnZonePredicate{{Column: "opt_str", Op: ColumnZoneOpEq, IsString: true, StrVal: ""}}},
		{name: "opt_eq_missing_no_null_guard", preds: []ColumnZonePredicate{{Column: "opt_str", Op: ColumnZoneOpEq, IsString: true, StrVal: "zzz_missing"}}},
		{name: "opt_eq_missing_require_no_nulls", preds: []ColumnZonePredicate{{Column: "opt_str", Op: ColumnZoneOpEq, IsString: true, StrVal: "zzz_missing", RequireNoNullsToPrune: true}}},
		{name: "opt_eq_utf8", preds: []ColumnZonePredicate{{Column: "opt_str", Op: ColumnZoneOpEq, IsString: true, StrVal: "日本語🚀"}}},
		{name: "opt_neq_const", preds: []ColumnZonePredicate{{Column: "opt_str", Op: ColumnZoneOpNeq, IsString: true, StrVal: "const"}}},
		{name: "opt_in_empty", preds: []ColumnZonePredicate{{Column: "opt_str", Op: ColumnZoneOpIn, IsString: true, StrSet: nil}}},
		{name: "opt_not_in_const", preds: []ColumnZonePredicate{{Column: "opt_str", Op: ColumnZoneOpIn, IsString: true, Negated: true, StrSet: []string{"const"}}}},
		{name: "opt_range_gt_c", preds: []ColumnZonePredicate{{Column: "opt_str", Op: ColumnZoneOpGt, IsString: true, StrVal: "c"}}},
		{name: "opt_range_gt_c_require_no_nulls", preds: []ColumnZonePredicate{{Column: "opt_str", Op: ColumnZoneOpGt, IsString: true, StrVal: "c", RequireNoNullsToPrune: true}}},
		{name: "req_eq_empty", preds: []ColumnZonePredicate{{Column: "req_str", Op: ColumnZoneOpEq, IsString: true, StrVal: ""}}},
		{name: "req_neq_const", preds: []ColumnZonePredicate{{Column: "req_str", Op: ColumnZoneOpNeq, IsString: true, StrVal: "const"}}},
		{name: "req_not_in_const", preds: []ColumnZonePredicate{{Column: "req_str", Op: ColumnZoneOpIn, IsString: true, Negated: true, StrSet: []string{"const"}}}},
		{name: "req_lt_alpha", preds: []ColumnZonePredicate{{Column: "req_str", Op: ColumnZoneOpLt, IsString: true, StrVal: "alpha"}}},
		{name: "req_gte_beta", preds: []ColumnZonePredicate{{Column: "req_str", Op: ColumnZoneOpGte, IsString: true, StrVal: "βeta"}}},
	}

	// Capture results WITH summary.
	withMatched := make([][]int64, len(predCases))
	withRaw := make([][]int64, len(predCases))
	withStats := make([]ColumnarBatchScanStats, len(predCases))
	for i, tc := range predCases {
		withMatched[i], withRaw[i], withStats[i] = runScan(tc.preds)
	}

	// Specifically verify RequireNoNullsToPrune NEVER prunes Parts 0, 1, 4 (which have NULLs)
	// while still pruning non-null Parts 2, 3 when opt_str == "zzz_missing".
	reqNoNullRawIDs := withRaw[2]
	reqNoNullStats := withStats[2]
	if reqNoNullStats.PartsPruned != 2 || reqNoNullStats.PartsScanned != 3 {
		t.Fatalf("opt_eq_missing_require_no_nulls stats=%+v want PartsPruned=2 (parts 2,3) PartsScanned=3 (parts 0,1,4)", reqNoNullStats)
	}
	wantRetainedIDs := []int64{1, 2, 10, 11, 12, 40, 41}
	if fmt.Sprint(reqNoNullRawIDs) != fmt.Sprint(wantRetainedIDs) {
		t.Fatalf("opt_eq_missing_require_no_nulls raw ids=%v want %v", reqNoNullRawIDs, wantRetainedIDs)
	}

	// Remove summary and verify exact bit-for-bit matched row parity across all cases
	// and that summary pruning is always at least as effective (never under-retains)!
	if err := os.Remove(summaryPath); err != nil {
		t.Fatalf("Remove summary: %v", err)
	}
	for i, tc := range predCases {
		withoutMatched, _, withoutStats := runScan(tc.preds)
		if fmt.Sprint(withMatched[i]) != fmt.Sprint(withoutMatched) {
			t.Fatalf("case %s matched IDs mismatch: withSummary=%v withoutSummary=%v", tc.name, withMatched[i], withoutMatched)
		}
		if withStats[i].PartsPruned < withoutStats.PartsPruned {
			t.Fatalf("case %s summary pruned fewer parts than fallback: withSummary=%d withoutSummary=%d", tc.name, withStats[i].PartsPruned, withoutStats.PartsPruned)
		}
	}

	// Restore summary and also test all-NULL nullable column MIN/MAX returns HasValue=false with 0 .tca opens.
	if err := os.WriteFile(summaryPath, savedSummary, 0o600); err != nil {
		t.Fatalf("restore summary: %v", err)
	}
	t.Run("AllNullNullableStringMinMaxZeroOpens", func(t *testing.T) {
		allNullCols := []ColumnStoreColumn{
			{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
			{Name: "always_null", Path: "always_null", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: TypedStorageOwnerColumnPart},
		}
		c2, d2, clean2 := openColdV4TestCollection(t, "gen_summary_all_null_str", allNullCols, nil, ColumnRetainedPayloadNone)
		defer clean2()
		for p := 0; p < 2; p++ {
			if _, err := c2.InsertBatch([][]byte{[]byte(fmt.Sprintf("r%d", p))}, [][]byte{[]byte(fmt.Sprintf(`{"id":%d}`, p))}); err != nil {
				t.Fatalf("InsertBatch %d: %v", p, err)
			}
		}
		if built, err := c2.BuildColumnGenerationSummary(ctx); err != nil || !built {
			t.Fatalf("BuildColumnGenerationSummary: built=%v err=%v", built, err)
		}
		v2, closeV2, err := c2.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
		if err != nil {
			t.Fatalf("prepare view: %v", err)
		}
		_, ns2, err := columnGenerationSummaryFilePath(d2.ColumnAssetRootDir(), v2.AssetNamespace)
		closeV2()
		if err != nil {
			t.Fatalf("summary path: %v", err)
		}
		// Hide all .tca files to prove 0 opens.
		hiddenDir := filepath.Join(t.TempDir(), "hidden_all_null")
		if err := os.MkdirAll(hiddenDir, 0o700); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		entries, _ := os.ReadDir(ns2.SegmentDir)
		var moved []string
		defer func() {
			for _, name := range moved {
				_ = os.Rename(filepath.Join(hiddenDir, name), filepath.Join(ns2.SegmentDir, name))
			}
		}()
		for _, e := range entries {
			if strings.HasSuffix(e.Name(), ".tca") {
				if err := os.Rename(filepath.Join(ns2.SegmentDir, e.Name()), filepath.Join(hiddenDir, e.Name())); err != nil {
					t.Fatalf("hide %s: %v", e.Name(), err)
				}
				moved = append(moved, e.Name())
			}
		}
		resetAllColdColumnCachesIncludingGenSummaryForRoot(d2.ColumnAssetRootDir())
		agg, err := c2.QueryColumnMetadataAggregates(ctx, []ColumnMetadataAggSpec{
			{Op: ColumnMetadataAggMin, Column: "always_null"},
			{Op: ColumnMetadataAggMax, Column: "always_null"},
		})
		if err != nil {
			t.Fatalf("QueryColumnMetadataAggregates all-null failed: %v", err)
		}
		if agg.Values[0].HasValue || agg.Values[1].HasValue {
			t.Fatalf("expected SQL NULL (HasValue=false) for all-null string MIN/MAX, got %+v", agg.Values)
		}
	})
}

func TestColumnGenerationSummary_EncryptedRootProtectsStringStats(t *testing.T) {
	ctx := context.Background()
	cols := []ColumnStoreColumn{
		{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "secret_date", Path: "secret_date", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	col, d, cleanup := openColdV4TestCollection(t, "gen_summary_enc_str", cols, nil, ColumnRetainedPayloadNone)
	defer cleanup()

	rootDir := d.ColumnAssetRootDir()
	fc := testTCAFrameCipher(t, 1, 0x55)
	RegisterColumnAssetCipher(rootDir, fc)
	defer UnregisterColumnAssetCipher(rootDir)

	if _, err := col.InsertBatch(
		[][]byte{[]byte("r1"), []byte("r2")},
		[][]byte{
			[]byte(`{"id":1,"secret_date":"confidential-2013-07-01"}`),
			[]byte(`{"id":2,"secret_date":"confidential-2013-07-31"}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if built, err := col.BuildColumnGenerationSummary(ctx); err != nil || !built {
		t.Fatalf("BuildColumnGenerationSummary: built=%v err=%v", built, err)
	}
	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if err != nil {
		t.Fatalf("prepare view: %v", err)
	}
	summaryPath, ns, err := columnGenerationSummaryFilePath(rootDir, view.AssetNamespace)
	closeView()
	if err != nil {
		t.Fatalf("summary path: %v", err)
	}
	onDisk, err := os.ReadFile(summaryPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if bytes.Contains(onDisk, []byte("confidential-2013")) || bytes.Contains(onDisk, []byte("secret_date")) {
		t.Fatalf("encrypted generation summary leaked plaintext string min/max values on disk")
	}

	// Hide .tca files and verify encrypted cold Q7 succeeds with 0 .tca opens.
	hiddenDir := filepath.Join(t.TempDir(), "hidden_enc_str")
	if err := os.MkdirAll(hiddenDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	entries, _ := os.ReadDir(ns.SegmentDir)
	var moved []string
	defer func() {
		for _, name := range moved {
			_ = os.Rename(filepath.Join(hiddenDir, name), filepath.Join(ns.SegmentDir, name))
		}
	}()
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".tca") {
			if err := os.Rename(filepath.Join(ns.SegmentDir, e.Name()), filepath.Join(hiddenDir, e.Name())); err != nil {
				t.Fatalf("hide %s: %v", e.Name(), err)
			}
			moved = append(moved, e.Name())
		}
	}

	resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
	agg, err := col.QueryColumnMetadataAggregates(ctx, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggMin, Column: "secret_date"},
		{Op: ColumnMetadataAggMax, Column: "secret_date"},
	})
	if err != nil {
		t.Fatalf("encrypted cold MIN/MAX(secret_date) failed: %v", err)
	}
	if agg.Values[0].String != "confidential-2013-07-01" || agg.Values[1].String != "confidential-2013-07-31" {
		t.Fatalf("unexpected encrypted MIN/MAX: %+v", agg.Values)
	}
}

func TestColumnGenerationSummary_StringStatsBudgetFallsBackToIntOnlySummary(t *testing.T) {
	ctx := context.Background()
	cols := []ColumnStoreColumn{
		{Name: "k", Path: "k", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "s1", Path: "s1", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "s2", Path: "s2", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "s3", Path: "s3", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "s4", Path: "s4", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	col, d, cleanup := openColdV4TestCollection(t, "gen_summary_str_budget_int_only", cols, nil, ColumnRetainedPayloadNone)
	defer cleanup()

	pad := strings.Repeat("a", 48)
	for p := 0; p < 4; p++ {
		ids := [][]byte{[]byte(fmt.Sprintf("p%d_0", p)), []byte(fmt.Sprintf("p%d_1", p))}
		docs := [][]byte{
			[]byte(fmt.Sprintf(`{"k":%d,"s1":"%s_%d_a","s2":"%s_%d_b","s3":"%s_%d_c","s4":"%s_%d_d"}`, p*10+1, pad, p, pad, p, pad, p, pad, p)),
			[]byte(fmt.Sprintf(`{"k":%d,"s1":"%s_%d_z","s2":"%s_%d_y","s3":"%s_%d_x","s4":"%s_%d_w"}`, p*10+2, pad, p, pad, p, pad, p, pad, p)),
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch %d: %v", p, err)
		}
	}

	// Build full summary first to measure exact int-only vs full decoded sizes.
	if built, err := col.BuildColumnGenerationSummary(ctx); err != nil || !built {
		t.Fatalf("initial BuildColumnGenerationSummary: built=%v err=%v", built, err)
	}
	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if err != nil {
		t.Fatalf("prepare view: %v", err)
	}
	rootDir := d.ColumnAssetRootDir()
	summaryPath, ns, err := columnGenerationSummaryFilePath(rootDir, view.AssetNamespace)
	closeView()
	if err != nil {
		t.Fatalf("summary path: %v", err)
	}
	rawFull, err := os.ReadFile(summaryPath)
	if err != nil {
		t.Fatalf("ReadFile full summary: %v", err)
	}
	decFull, err := decodeColumnGenerationSummary(rawFull)
	if err != nil {
		t.Fatalf("decode full summary: %v", err)
	}
	fullBytes := columnGenerationSummaryDecodedBytes(decFull)
	intOnlyClone := *decFull
	intOnlyClone.ColNames = []string{"k"}
	intOnlyClone.Parts = append([]ColumnGenerationPartSummary(nil), decFull.Parts...)
	for i := range intOnlyClone.Parts {
		intOnlyClone.Parts[i].HasStrStats = false
		intOnlyClone.Parts[i].strColIndices = nil
		intOnlyClone.Parts[i].strColStats = nil
	}
	intOnlyBytes := columnGenerationSummaryDecodedBytes(&intOnlyClone)
	if fullBytes <= intOnlyBytes {
		t.Fatalf("expected fullBytes (%d) > intOnlyBytes (%d)", fullBytes, intOnlyBytes)
	}

	// Set decoded budget strictly between intOnlyBytes and fullBytes: optional
	// string stats must be dropped while the integer-only summary STILL publishes!
	if err := os.Remove(summaryPath); err != nil {
		t.Fatalf("Remove summary: %v", err)
	}
	resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
	tightBudget := intOnlyBytes + (fullBytes-intOnlyBytes)/2
	columnGenerationSummaryMaxDecodedBytesOverride.Store(tightBudget)
	defer columnGenerationSummaryMaxDecodedBytesOverride.Store(0)

	built, err := col.BuildColumnGenerationSummary(ctx)
	if err != nil || !built {
		t.Fatalf("tight-budget BuildColumnGenerationSummary: built=%v err=%v (expected int-only fallback publish)", built, err)
	}
	rawTight, err := os.ReadFile(summaryPath)
	if err != nil {
		t.Fatalf("ReadFile tight summary: %v", err)
	}
	decTight, err := decodeColumnGenerationSummary(rawTight)
	if err != nil {
		t.Fatalf("decode tight summary: %v", err)
	}
	for i, p := range decTight.Parts {
		if !p.HasIntStats || p.HasStrStats || len(p.strColStats) != 0 {
			t.Fatalf("part[%d] expected int-only summary, got HasIntStats=%v HasStrStats=%v len(str)=%d", i, p.HasIntStats, p.HasStrStats, len(p.strColStats))
		}
	}

	// Hide .tca segments: integer SUM(k) must still succeed with 0 opens!
	hiddenDir := filepath.Join(t.TempDir(), "hidden_int_only")
	if err := os.MkdirAll(hiddenDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	entries, _ := os.ReadDir(ns.SegmentDir)
	var moved []string
	restore := func() {
		for _, name := range moved {
			_ = os.Rename(filepath.Join(hiddenDir, name), filepath.Join(ns.SegmentDir, name))
		}
		moved = nil
	}
	defer restore()
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".tca") {
			if err := os.Rename(filepath.Join(ns.SegmentDir, e.Name()), filepath.Join(hiddenDir, e.Name())); err != nil {
				t.Fatalf("hide %s: %v", e.Name(), err)
			}
			moved = append(moved, e.Name())
		}
	}
	resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
	intRes, err := col.QueryColumnMetadataAggregates(ctx, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
		{Op: ColumnMetadataAggSum, Column: "k"},
	})
	if err != nil || intRes.Values[0].Int64 != 8 || intRes.Values[1].Int64 != 132 {
		t.Fatalf("int-only summary agg failed: res=%+v err=%v", intRes, err)
	}

	// Restore .tca segments: string MIN(s1) must fall back cleanly to .tca reads!
	restore()
	resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
	strRes, err := col.QueryColumnMetadataAggregates(ctx, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggMin, Column: "s1"},
	})
	if err != nil || !strRes.Values[0].HasValue || strRes.Values[0].String != pad+"_0_a" {
		t.Fatalf("string fallback agg under int-only summary failed: res=%+v err=%v", strRes, err)
	}
}

func TestColumnGenerationSummary_WarmCacheDoesNotBypassCorruptDictVerification(t *testing.T) {
	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("section-scoped mmap corruption test requires unix platform")
	}
	ctx := context.Background()
	cols := []ColumnStoreColumn{
		{Name: "k", Path: "k", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "event_date", Path: "event_date", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	col, d, cleanup := openColdV4TestCollection(t, "gen_summary_warm_dict_corrupt", cols, nil, ColumnRetainedPayloadNone)
	defer cleanup()

	if _, err := col.InsertBatch(
		[][]byte{[]byte("r1"), []byte("r2")},
		[][]byte{
			[]byte(`{"k":1,"event_date":"2013-07-01"}`),
			[]byte(`{"k":2,"event_date":"2013-07-31"}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	rootDir := d.ColumnAssetRootDir()
	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if err != nil {
		t.Fatalf("prepare view: %v", err)
	}
	ref := view.TypedColumnPartRefs[0].Ref
	closeView()

	// Warm both the integer header/stats cache and the string min/max cache.
	if _, err := col.QueryColumnMetadataAggregates(ctx, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggSum, Column: "k"},
		{Op: ColumnMetadataAggMin, Column: "event_date"},
	}); err != nil {
		t.Fatalf("warm QueryColumnMetadataAggregates: %v", err)
	}

	// Locate the event_date dictionary payload offset, corrupt a byte on disk,
	// clear only section/pool verification caches (leaving globalColumnMetaStringMinMaxCache
	// warm!), and refresh ONLY integer metadata verification before calling BuildColumnGenerationSummary.
	rawPart, err := readColumnPhysicalAssetFromManagerIntoWithIntegrity(rootDir, ref, nil, ColumnAssetReadIntegrityVerify)
	if err != nil {
		t.Fatalf("read part: %v", err)
	}
	img, err := typedcolumn.ParseColumnPartImage(rawPart)
	if err != nil {
		t.Fatalf("ParseColumnPartImage: %v", err)
	}
	dictSec, ok := findColumnPartImageSection(img, typedcolumn.ColumnPartImageSectionDictionaries)
	if !ok || dictSec.Length == 0 {
		t.Fatalf("missing dictionaries section")
	}

	restoreCorrupt := flipSegmentByteAt(t, rootDir, ref, dictSec.Offset+dictSec.Length-1)
	defer restoreCorrupt()

	// Drop mmap + verification caches while deliberately keeping
	// globalColumnMetaStringMinMaxCache populated (simulating file replacement
	// whose integer ColumnStats are re-verified without checking dictionaries).
	columnAssetVerifiedChecksumCache.Lock()
	clear(columnAssetVerifiedChecksumCache.entries[:])
	columnAssetVerifiedChecksumCache.entriesByKey = nil
	columnAssetVerifiedChecksumCache.entryEvictNext = 0
	columnAssetVerifiedChecksumCache.Unlock()
	resetColumnAssetVerifiedSectionCache()
	_ = globalColumnAssetMmapPool.InvalidateRoot(rootDir)

	if _, err := col.QueryColumnMetadataAggregates(ctx, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggSum, Column: "k"},
	}); err != nil {
		t.Fatalf("int-only metadata refresh should succeed while only dict is corrupt: %v", err)
	}

	// BuildColumnGenerationSummary MUST NOT persist the stale cached string
	// bounds; it must verify the dictionary section and fail closed!
	if built, err := col.BuildColumnGenerationSummary(ctx); err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("expected fail-closed checksum error building summary over corrupt dictionary with warm string cache, got built=%v err=%v", built, err)
	}
}

func setupGenSummaryStringBenchCollection(b *testing.B, numParts, rowsPerPart int) (*Collection, string, string, []byte, func()) {
	b.Helper()
	ctx := context.Background()
	cols := []ColumnStoreColumn{
		{Name: "counter_id", Path: "counter_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "event_date", Path: "event_date", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "event_time", Path: "event_time", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "payload", Path: "payload", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
	}
	dir := b.TempDir()
	d, cleanupErr, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
	if err != nil {
		b.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	mgr := NewCollectionManager(d)
	colOpts, err := NewColumnCollectionOptions(EnginePresetConfig{
		DocumentFormat:      DocumentFormatJSON,
		Columns:             cols,
		SortKey:             []ColumnSortKey{{Column: "counter_id"}},
		RetainedPayload:     ColumnRetainedPayloadNone,
		ProfileSupport:      ColumnStoreProfileBenchmarkRelaxed,
		OmitPrimaryKeyIndex: true,
	})
	if err != nil {
		_ = cleanupErr()
		b.Fatalf("NewColumnCollectionOptions: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "bench_gen_str", Options: colOpts}); err != nil {
		_ = cleanupErr()
		b.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("bench_gen_str")
	if err != nil {
		_ = cleanupErr()
		b.Fatalf("OpenCollection: %v", err)
	}
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		yr := 2013 + p/12
		mo := 1 + p%12
		for i := 0; i < rowsPerPart; i++ {
			day := 1 + (i % 28)
			evDate := fmt.Sprintf("%04d-%02d-%02d", yr, mo, day)
			evTime := fmt.Sprintf("%s %02d:%02d:%02d", evDate, i%24, i%60, (p+i)%60)
			cid := int64(60 + (i % 10))
			ids[i] = []byte(fmt.Sprintf("p%03d_r%05d", p, i))
			docs[i] = []byte(fmt.Sprintf(`{"counter_id":%d,"event_date":%q,"event_time":%q,"payload":%d}`, cid, evDate, evTime, int64(p*rowsPerPart+i)))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = cleanupErr()
			b.Fatalf("InsertBatch %d: %v", p, err)
		}
	}
	if built, err := col.BuildColumnGenerationSummary(ctx); err != nil || !built {
		_ = cleanupErr()
		b.Fatalf("BuildColumnGenerationSummary: built=%v err=%v", built, err)
	}
	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if err != nil {
		_ = cleanupErr()
		b.Fatalf("prepare view: %v", err)
	}
	rootDir := view.ColumnAssetRootDir
	summaryPath, _, err := columnGenerationSummaryFilePath(rootDir, view.AssetNamespace)
	closeView()
	if err != nil {
		_ = cleanupErr()
		b.Fatalf("summary path: %v", err)
	}
	summaryBytes, err := os.ReadFile(summaryPath)
	if err != nil {
		_ = cleanupErr()
		b.Fatalf("ReadFile summary: %v", err)
	}
	return col, rootDir, summaryPath, summaryBytes, func() {
		resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
		_ = cleanupErr()
	}
}

func BenchmarkColumnGenerationSummary_ColdQ7StringMinMax(b *testing.B) {
	ctx := context.Background()
	col, rootDir, summaryPath, summaryBytes, cleanup := setupGenSummaryStringBenchCollection(b, 24, 512)
	defer cleanup()

	specs := []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggMin, Column: "event_date"},
		{Op: ColumnMetadataAggMax, Column: "event_date"},
	}

	b.Run("WithSummary", func(b *testing.B) {
		if err := os.WriteFile(summaryPath, summaryBytes, 0o600); err != nil {
			b.Fatalf("WriteFile summary: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
			b.StartTimer()
			res, err := col.QueryColumnMetadataAggregates(ctx, specs)
			if err != nil || !res.Values[0].HasValue {
				b.Fatalf("QueryColumnMetadataAggregates: res=%+v err=%v", res, err)
			}
		}
	})

	b.Run("WithoutSummary", func(b *testing.B) {
		_ = os.Remove(summaryPath)
		defer func() { _ = os.WriteFile(summaryPath, summaryBytes, 0o600) }()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
			b.StartTimer()
			res, err := col.QueryColumnMetadataAggregates(ctx, specs)
			if err != nil || !res.Values[0].HasValue {
				b.Fatalf("QueryColumnMetadataAggregates: res=%+v err=%v", res, err)
			}
		}
	})
}

func BenchmarkColumnGenerationSummary_ColdQ37DateRangePrune(b *testing.B) {
	ctx := context.Background()
	col, rootDir, summaryPath, summaryBytes, cleanup := setupGenSummaryStringBenchCollection(b, 24, 512)
	defer cleanup()

	opts := ColumnarBatchScanOptions{
		Workers:           4,
		ZeroCopyGranules:  true,
		FilterOnlyColumns: []bool{false, true, false},
		ZonePredicates: []ColumnZonePredicate{
			{Column: "counter_id", Op: ColumnZoneOpEq, IntVal: 62},
			{Column: "event_date", Op: ColumnZoneOpGte, IsString: true, StrVal: "2014-07-01"},
			{Column: "event_date", Op: ColumnZoneOpLte, IsString: true, StrVal: "2014-07-31"},
		},
	}

	b.Run("WithSummary", func(b *testing.B) {
		if err := os.WriteFile(summaryPath, summaryBytes, 0o600); err != nil {
			b.Fatalf("WriteFile summary: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
			b.StartTimer()
			stats, err := col.ScanProjectedColumnsParallel(ctx, []string{"counter_id", "event_date", "payload"}, opts, func(_ int, _ *ProjectedColumnBatch) error {
				return nil
			})
			if err != nil || stats.PartsPruned != 23 || stats.PartsScanned != 1 {
				b.Fatalf("ScanProjectedColumnsParallel: stats=%+v err=%v", stats, err)
			}
		}
	})

	b.Run("WithoutSummary", func(b *testing.B) {
		_ = os.Remove(summaryPath)
		defer func() { _ = os.WriteFile(summaryPath, summaryBytes, 0o600) }()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
			b.StartTimer()
			stats, err := col.ScanProjectedColumnsParallel(ctx, []string{"counter_id", "event_date", "payload"}, opts, func(_ int, _ *ProjectedColumnBatch) error {
				return nil
			})
			if err != nil || stats.PartsPruned != 23 || stats.PartsScanned != 1 {
				b.Fatalf("ScanProjectedColumnsParallel: stats=%+v err=%v", stats, err)
			}
		}
	})
}
