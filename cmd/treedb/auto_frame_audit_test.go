package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"github.com/tree-db/compress/zstd"
	treedb "treedb.dev"
	treedbdb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
	"treedb.dev/internal/crc"
	"treedb.dev/internal/dictdb"
	"treedb.dev/internal/valuelog"
)

type mixedAuditFixtureExpect struct {
	dictID           uint64
	valueSegPath     string
	leafSegPath      string
	valueFileBytes   int64
	leafFileBytes    int64
	totalFileBytes   int64
	dictZSTDFrames   int64
	dictZSTDRecords  int64
	dictLZ4Frames    int64
	dictLZ4Records   int64
	rawUngrouped     int64
	rawGrouped       int64
	snappyFrames     int64
	minlzFrames      int64
	lz4Frames        int64
	zstdFrames       int64
	bytesplit4Frames int64
	leafRawFrames    int64
	leafMinlzFrames  int64
	totalFrames      int64
	totalRecords     int64
}

func makeAuditJSONSample(i int, tag string) []byte {
	return []byte(fmt.Sprintf(
		`{"$type":"app.bsky.feed.post","createdAt":"2026-04-01T12:%02d:%02d.%03dZ","langs":["en"],"did":"did:plc:%08x%08x","tag":"%s","text":"vlog audit physical frame parity sample %06d with repeated json schema fields for compression"}`,
		(i/60)%60, i%60, (i*37)%1000, uint32(i*2654435761), uint32(i*1597334677+1), tag, i,
	))
}

func makeAuditFloatVector(seed int) []byte {
	buf := make([]byte, 512*4)
	for i := 0; i < 512; i++ {
		v := uint32(0x3f800000 + ((seed*13 + i) & 0x0000ffff))
		buf[i*4] = byte(v)
		buf[i*4+1] = byte(v >> 8)
		buf[i*4+2] = byte(v >> 16)
		buf[i*4+3] = byte(v >> 24)
	}
	return buf
}

func buildMixedPhysicalFrameAuditDB(t *testing.T, dir string) mixedAuditFixtureExpect {
	t.Helper()

	samples := make([][]byte, 48)
	var hist bytes.Buffer
	for i := range samples {
		samples[i] = makeAuditJSONSample(i, "train")
		if hist.Len() < 8<<10 {
			hist.Write(samples[i])
		}
	}
	histBytes := hist.Bytes()
	if len(histBytes) > 8<<10 {
		histBytes = histBytes[:8<<10]
	}
	dict, err := zstd.BuildDict(zstd.BuildDictOptions{
		ID:       1,
		Contents: samples,
		History:  histBytes,
		Offsets:  [3]int{1, 4, 8},
		Level:    zstd.SpeedFastest,
	})
	if err != nil || len(dict) == 0 {
		t.Fatalf("zstd.BuildDict: %v", err)
	}

	// Create a valid closed DB directory with dictionary stored in SystemRootPageID.
	backend, cleanup, err := treedb.OpenBackend(treedb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("OpenBackend: %v", err)
	}
	store := dictdb.New(backend)
	dictID, err := store.PutDictBytes(t.Context(), dict)
	if err != nil {
		_ = cleanup()
		t.Fatalf("PutDictBytes: %v", err)
	}
	if err := store.SetCurrent(t.Context(), dictID); err != nil {
		_ = cleanup()
		t.Fatalf("SetCurrent: %v", err)
	}
	if err := backend.Checkpoint(); err != nil {
		_ = cleanup()
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := cleanup(); err != nil {
		t.Fatalf("cleanup: %v", err)
	}

	valueDir := treedbdb.ValueLogDirPath(dir)
	leafDir := treedbdb.LeafLogDirPath(dir)
	if err := os.MkdirAll(valueDir, 0o755); err != nil {
		t.Fatalf("MkdirAll(value_vlog): %v", err)
	}
	if err := os.MkdirAll(leafDir, 0o755); err != nil {
		t.Fatalf("MkdirAll(leaf_vlog): %v", err)
	}

	valSegPath := filepath.Join(valueDir, "value-l0-000001.log")
	valFileID := mustEncodeAuditFileID(t, 0, 1)
	vw, err := valuelog.NewWriter(valSegPath, valFileID)
	if err != nil {
		t.Fatalf("NewWriter(value): %v", err)
	}

	var exp mixedAuditFixtureExpect
	exp.dictID = dictID
	exp.valueSegPath = valSegPath
	rid := uint64(1)
	nextRec := func(val []byte) valuelog.Record {
		r := valuelog.Record{RID: rid, Value: val}
		rid++
		return r
	}

	// 1) ungrouped raw (written directly as a raw non-grouped record header so we cover both raw_ungrouped and grouped_raw).
	if err := appendRawUngroupedRecordForTest(valSegPath, rid, []byte("ungrouped-raw-value-control")); err != nil {
		_ = vw.Close()
		t.Fatalf("appendRawUngroupedRecordForTest: %v", err)
	}
	_ = vw.Close()
	rid++
	exp.rawUngrouped++
	exp.totalFrames++
	exp.totalRecords++

	// Re-open writer for grouped frames on a clean second value segment.
	valSegPath2 := filepath.Join(valueDir, "value-l0-000002.log")
	vw, err = valuelog.NewWriter(valSegPath2, mustEncodeAuditFileID(t, 0, 2))
	if err != nil {
		t.Fatalf("NewWriter(value 2): %v", err)
	}
	exp.valueSegPath = valSegPath2

	// 2) grouped raw
	vw.SetBlockCompression(valuelog.BlockCodecSnappy, false)
	if _, stats, err := vw.AppendFrameWithStatsInto(0, nil, []valuelog.Record{
		nextRec([]byte("graw-1")), nextRec([]byte("graw-2")),
	}, make([]page.ValuePtr, 2)); err != nil || stats.Kept {
		_ = vw.Close()
		t.Fatalf("grouped raw: stats=%+v err=%v", stats, err)
	}
	exp.rawGrouped++
	exp.totalFrames++
	exp.totalRecords += 2

	// 3) grouped block codecs: Snappy, MinLZ, LZ4, ZSTD, ZSTDByteSplit4
	for _, tc := range []struct {
		name  string
		codec valuelog.BlockCodec
		vals  [][]byte
		count *int64
	}{
		{"snappy", valuelog.BlockCodecSnappy, [][]byte{bytes.Repeat(makeAuditJSONSample(10, "snp"), 3), bytes.Repeat(makeAuditJSONSample(11, "snp"), 3)}, &exp.snappyFrames},
		{"minlz", valuelog.BlockCodecMinLZ, [][]byte{bytes.Repeat(makeAuditJSONSample(20, "mlz"), 3), bytes.Repeat(makeAuditJSONSample(21, "mlz"), 3)}, &exp.minlzFrames},
		{"lz4", valuelog.BlockCodecLZ4, [][]byte{bytes.Repeat(makeAuditJSONSample(30, "lz4"), 3), bytes.Repeat(makeAuditJSONSample(31, "lz4"), 3)}, &exp.lz4Frames},
		{"zstd", valuelog.BlockCodecZSTD, [][]byte{bytes.Repeat(makeAuditJSONSample(40, "zsd"), 3), bytes.Repeat(makeAuditJSONSample(41, "zsd"), 3)}, &exp.zstdFrames},
		{"bytesplit4", valuelog.BlockCodecZSTD, [][]byte{makeAuditFloatVector(1), makeAuditFloatVector(2)}, &exp.bytesplit4Frames},
	} {
		vw.SetBlockCompression(tc.codec, true)
		recs := []valuelog.Record{nextRec(tc.vals[0]), nextRec(tc.vals[1])}
		if _, stats, err := vw.AppendFrameWithStatsInto(0, nil, recs, make([]page.ValuePtr, len(recs))); err != nil || !stats.Kept {
			_ = vw.Close()
			t.Fatalf("block %s: stats=%+v err=%v", tc.name, stats, err)
		}
		*tc.count++
		exp.totalFrames++
		exp.totalRecords += int64(len(recs))
	}

	// 4) ZSTD-dict (tag 0)
	vw.SetDictCodec(valuelog.BlockCodecNone)
	zRecs := []valuelog.Record{nextRec(makeAuditJSONSample(100, "zd0")), nextRec(makeAuditJSONSample(101, "zd0"))}
	if _, stats, err := vw.AppendFrameWithStatsInto(dictID, dict, zRecs, make([]page.ValuePtr, len(zRecs))); err != nil || !stats.Kept {
		_ = vw.Close()
		t.Fatalf("zstd dict: stats=%+v err=%v", stats, err)
	}
	exp.dictZSTDFrames++
	exp.dictZSTDRecords += int64(len(zRecs))
	exp.totalFrames++
	exp.totalRecords += int64(len(zRecs))

	// 5) LZ4-dict (tag 2)
	vw.SetDictCodec(valuelog.BlockCodecLZ4)
	lRecs := []valuelog.Record{nextRec(makeAuditJSONSample(200, "ld2")), nextRec(makeAuditJSONSample(201, "ld2")), nextRec(makeAuditJSONSample(202, "ld2"))}
	if _, stats, err := vw.AppendFrameWithStatsInto(dictID, dict, lRecs, make([]page.ValuePtr, len(lRecs))); err != nil || !stats.Kept {
		_ = vw.Close()
		t.Fatalf("lz4 dict: stats=%+v err=%v", stats, err)
	}
	exp.dictLZ4Frames++
	exp.dictLZ4Records += int64(len(lRecs))
	exp.totalFrames++
	exp.totalRecords += int64(len(lRecs))

	if err := vw.Close(); err != nil {
		t.Fatalf("vw.Close: %v", err)
	}

	// 6) Leaf stream (value-l255-000001.log) with raw + MinLZ + shared ZSTD-dict.
	leafSegPath := filepath.Join(leafDir, "value-l255-000001.log")
	leafFileID := mustEncodeAuditFileID(t, 255, 1)
	lw, err := valuelog.NewWriter(leafSegPath, leafFileID)
	if err != nil {
		t.Fatalf("NewWriter(leaf): %v", err)
	}
	exp.leafSegPath = leafSegPath
	if _, err := lw.Append(0, nil, rid, bytes.Repeat([]byte("L"), 512)); err != nil {
		_ = lw.Close()
		t.Fatalf("leaf Append raw: %v", err)
	}
	rid++
	exp.leafRawFrames++
	exp.totalFrames++
	exp.totalRecords++

	lw.SetBlockCompression(valuelog.BlockCodecMinLZ, true)
	mlRecs := []valuelog.Record{nextRec(bytes.Repeat(makeAuditJSONSample(300, "lml"), 3))}
	if _, stats, err := lw.AppendFrameWithStatsInto(0, nil, mlRecs, make([]page.ValuePtr, len(mlRecs))); err != nil || !stats.Kept {
		_ = lw.Close()
		t.Fatalf("leaf minlz: stats=%+v err=%v", stats, err)
	}
	exp.leafMinlzFrames++
	exp.totalFrames++
	exp.totalRecords += int64(len(mlRecs))

	lw.SetDictCodec(valuelog.BlockCodecNone)
	lzRecs := []valuelog.Record{nextRec(makeAuditJSONSample(310, "lzd"))}
	if _, stats, err := lw.AppendFrameWithStatsInto(dictID, dict, lzRecs, make([]page.ValuePtr, len(lzRecs))); err != nil || !stats.Kept {
		_ = lw.Close()
		t.Fatalf("leaf shared zstd dict: stats=%+v err=%v", stats, err)
	}
	exp.dictZSTDFrames++
	exp.dictZSTDRecords += int64(len(lzRecs))
	exp.totalFrames++
	exp.totalRecords += int64(len(lzRecs))

	if err := lw.Close(); err != nil {
		t.Fatalf("lw.Close: %v", err)
	}

	segs, total, err := listValueLogSegments(valueDir, leafDir)
	if err != nil {
		t.Fatalf("listValueLogSegments: %v", err)
	}
	exp.totalFileBytes = total
	for _, s := range segs {
		if valueLogStreamForSegment(s) == "leaf_vlog" {
			exp.leafFileBytes += s.Bytes
		} else {
			exp.valueFileBytes += s.Bytes
		}
	}
	return exp
}

func appendRawUngroupedRecordForTest(path string, rid uint64, val []byte) error {
	var hdr [valuelog.HeaderSize]byte
	hdr[4] = valuelog.Version
	hdr[5] = 0 // ungrouped
	binary.LittleEndian.PutUint64(hdr[8:16], rid)
	binary.LittleEndian.PutUint32(hdr[16:20], uint32(len(val)))
	sum := crc.ChecksumParts(hdr[4:], val)
	binary.LittleEndian.PutUint32(hdr[0:4], sum)
	buf := append(hdr[:], val...)
	return os.WriteFile(path, buf, 0o600)
}

func writeGroupedFrameRecordBytes(rid uint64, flags, reserved uint8, dictID uint64, payload []byte) []byte {
	frameHeaderLen := valuelog.FrameHeaderSize + 8 + 8
	body := make([]byte, frameHeaderLen+len(payload))
	body[0] = valuelog.FrameVersion
	body[1] = flags
	body[2] = 1 // K=1
	body[3] = reserved
	binary.LittleEndian.PutUint64(body[4:12], dictID)
	binary.LittleEndian.PutUint64(body[12:20], rid)
	binary.LittleEndian.PutUint32(body[24:28], uint32(len(payload)))
	copy(body[28:], payload)

	var recHdr [valuelog.HeaderSize]byte
	recHdr[4] = valuelog.Version
	recHdr[5] = recordFlagGroupedAudit
	binary.LittleEndian.PutUint32(recHdr[16:20], uint32(len(body)))
	sum := crc.ChecksumParts(recHdr[4:], body)
	binary.LittleEndian.PutUint32(recHdr[0:4], sum)
	return append(recHdr[:], body...)
}

// independentFrameCount walks raw segment bytes without reusing scanValueLogFrames helpers.
func independentFrameCount(t *testing.T, seg valueLogSegmentAudit) (frames, records, fileBytes int64) {
	t.Helper()
	raw, err := os.ReadFile(seg.Path)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", seg.Path, err)
	}
	fileBytes = int64(len(raw))
	off := 0
	for off < len(raw) {
		valLen := int(binary.LittleEndian.Uint32(raw[off+16 : off+20]))
		flags := raw[off+5]
		frames++
		if flags&recordFlagGroupedAudit == 0 {
			records++
		} else {
			records += int64(raw[off+valuelog.HeaderSize+2])
		}
		off += valuelog.HeaderSize + valLen
	}
	if off != len(raw) {
		t.Fatalf("independent walk did not land on EOF for %s: off=%d len=%d", seg.Path, off, len(raw))
	}
	return frames, records, fileBytes
}

func TestAutoPhysicalFrameAudit(t *testing.T) {
	dir := t.TempDir()
	exp := buildMixedPhysicalFrameAuditDB(t, dir)

	report, err := collectValueLogAudit(dir, true, treedbdb.ValueLogRewriteOnlineOptions{}, valueLogRIDAuditOptions{}, valueLogFrameScanAuditOptions{
		Enabled:    true,
		TopLengths: 8,
	})
	if err != nil {
		t.Fatalf("collectValueLogAudit: %v", err)
	}
	scan := report.FrameScan
	if scan == nil {
		t.Fatalf("expected FrameScan report")
	}
	if !scan.Complete {
		t.Fatalf("expected Complete=true, got reasons=%v", scan.IncompleteReasons)
	}
	if !scan.Reconciliation.Reconciled || scan.Reconciliation.DeltaBytes != 0 {
		t.Fatalf("global reconciliation failed: %+v", scan.Reconciliation)
	}
	if scan.FileBytesTotal != exp.totalFileBytes {
		t.Fatalf("FileBytesTotal=%d, want %d", scan.FileBytesTotal, exp.totalFileBytes)
	}
	if scan.HeaderBytes+scan.EncodedBytes+scan.PaddingBytes+scan.UnclassifiedBytes != scan.FileBytesTotal {
		t.Fatalf("byte sum mismatch: hdr=%d enc=%d pad=%d uncl=%d total=%d", scan.HeaderBytes, scan.EncodedBytes, scan.PaddingBytes, scan.UnclassifiedBytes, scan.FileBytesTotal)
	}

	// Cross-check totals against an independent raw segment walk.
	var indFrames, indRecords, indBytes int64
	for _, seg := range report.Segments {
		f, r, b := independentFrameCount(t, seg)
		indFrames += f
		indRecords += r
		indBytes += b
	}
	if scan.GroupedFrames+scan.UngroupedRecords != indFrames || scan.RecordsTotal != indRecords || scan.FileBytesTotal != indBytes {
		t.Fatalf("independent count mismatch: got frames=%d records=%d bytes=%d; want frames=%d records=%d bytes=%d",
			scan.GroupedFrames+scan.UngroupedRecords, scan.RecordsTotal, scan.FileBytesTotal, indFrames, indRecords, indBytes)
	}

	// Preserve existing aggregate grouped_dict bucket.
	gd, ok := scan.Modes["grouped_dict"]
	if !ok {
		t.Fatalf("missing grouped_dict mode in %+v", scan.Modes)
	}
	wantGDFrames := exp.dictZSTDFrames + exp.dictLZ4Frames
	wantGDRecords := exp.dictZSTDRecords + exp.dictLZ4Records
	if gd.Frames != wantGDFrames || gd.Subrecords != wantGDRecords {
		t.Fatalf("grouped_dict=%+v, want frames=%d subrecords=%d", gd, wantGDFrames, wantGDRecords)
	}

	// Verify distinct physical codec tags for dictionary frames across value_vlog and leaf_vlog.
	var dictZSTDFound, dictLZ4Found, byteSplitFound, snappyFound, minlzFound, lz4Found, rawUngroupedFound, rawGroupedFound int64
	for _, b := range scan.PhysicalBuckets {
		switch b.CodecKey {
		case "grouped_dict_zstd":
			if b.CodecTag != 0 || b.DictID != exp.dictID || !b.KnownCodec {
				t.Fatalf("unexpected grouped_dict_zstd bucket: %+v", b)
			}
			dictZSTDFound += b.Frames
		case "grouped_dict_lz4":
			if b.CodecTag != uint8(valuelog.BlockCodecLZ4) || b.DictID != exp.dictID || !b.KnownCodec {
				t.Fatalf("unexpected grouped_dict_lz4 bucket: %+v", b)
			}
			dictLZ4Found += b.Frames
		case "grouped_block_zstd_bytesplit4":
			byteSplitFound += b.Frames
		case "grouped_block_snappy":
			snappyFound += b.Frames
		case "grouped_block_minlz":
			minlzFound += b.Frames
		case "grouped_block_lz4":
			lz4Found += b.Frames
		case "raw_ungrouped":
			rawUngroupedFound += b.Frames
		case "grouped_raw":
			rawGroupedFound += b.Frames
		}
	}
	if dictZSTDFound != exp.dictZSTDFrames || dictLZ4Found != exp.dictLZ4Frames {
		t.Fatalf("dict codec breakdown mismatch: zstd=%d (want %d) lz4=%d (want %d)", dictZSTDFound, exp.dictZSTDFrames, dictLZ4Found, exp.dictLZ4Frames)
	}
	if byteSplitFound != exp.bytesplit4Frames || snappyFound != exp.snappyFrames || minlzFound != exp.minlzFrames+exp.leafMinlzFrames || lz4Found != exp.lz4Frames || rawUngroupedFound != exp.rawUngrouped {
		t.Fatalf("block/raw breakdown mismatch: split=%d snappy=%d minlz=%d lz4=%d rawU=%d", byteSplitFound, snappyFound, minlzFound, lz4Found, rawUngroupedFound)
	}
	if rawGroupedFound < exp.rawGrouped {
		t.Fatalf("expected at least %d grouped_raw frames, got %d", exp.rawGrouped, rawGroupedFound)
	}

	// Shared dictionary reported once globally without duplicate billing.
	if len(scan.Dictionaries) != 1 {
		t.Fatalf("expected 1 shared dictionary entry, got %+v", scan.Dictionaries)
	}
	d := scan.Dictionaries[0]
	if d.DictID != exp.dictID || !reflect.DeepEqual(d.CodecTags, []int{0, int(valuelog.BlockCodecLZ4)}) ||
		!reflect.DeepEqual(d.Streams, []string{"leaf_vlog", "value_vlog"}) ||
		d.Segments != 2 || d.Frames != wantGDFrames || d.Records != wantGDRecords ||
		d.StorageCostStatus != frameAuditDictStorageStatus {
		t.Fatalf("unexpected dictionary summary: %+v", d)
	}
	rawDictJSON, err := json.Marshal(d)
	if err != nil {
		t.Fatalf("json.Marshal(dict): %v", err)
	}
	if !strings.Contains(string(rawDictJSON), `"codec_tags":[0,2]`) {
		t.Fatalf("expected JSON numeric array codec_tags:[0,2], got %s", rawDictJSON)
	}

	// Per-stream reconciliation checks.
	for _, stream := range []string{"value_vlog", "leaf_vlog"} {
		st, ok := scan.Streams[stream]
		if !ok {
			t.Fatalf("missing stream %q in %+v", stream, scan.Streams)
		}
		if !st.Reconciliation.Reconciled || st.Reconciliation.DeltaBytes != 0 {
			t.Fatalf("stream %q reconciliation failed: %+v", stream, st.Reconciliation)
		}
	}
	if scan.Streams["value_vlog"].FileBytesTotal != exp.valueFileBytes || scan.Streams["leaf_vlog"].FileBytesTotal != exp.leafFileBytes {
		t.Fatalf("stream byte mismatch: value=%d (want %d) leaf=%d (want %d)",
			scan.Streams["value_vlog"].FileBytesTotal, exp.valueFileBytes,
			scan.Streams["leaf_vlog"].FileBytesTotal, exp.leafFileBytes)
	}

	// Unrecorded fields explicitly flagged and never inferred.
	if scan.UnrecordedFields.ZSTDLevel != "unrecorded" || scan.UnrecordedFields.CompressionPolicy != "unrecorded" || scan.UnrecordedFields.DictStorageCost != frameAuditDictStorageStatus {
		t.Fatalf("unexpected UnrecordedFields: %+v", scan.UnrecordedFields)
	}
}

func TestAutoPhysicalFrameAudit_UnknownTruncatedCorruptAndEmpty(t *testing.T) {
	t.Run("unknown_dict_and_block_tags_and_flags", func(t *testing.T) {
		dir := t.TempDir()
		segPath := filepath.Join(dir, "value-l0-000001.log")
		f1 := writeGroupedFrameRecordBytes(1, valuelog.FrameFlagCompressed, 3, 42, []byte("disallowed-dict-tag-3"))
		f2 := writeGroupedFrameRecordBytes(2, valuelog.FrameFlagCompressed, 99, 42, []byte("unknown-dict-tag-99"))
		f3 := writeGroupedFrameRecordBytes(3, valuelog.FrameFlagCompressed, 99, 0, []byte("unknown-block-tag-99"))
		f4 := writeGroupedFrameRecordBytes(4, valuelog.FrameFlagEncrypted, 0, 0, []byte("encrypted-flag-frame"))
		raw := bytes.Join([][]byte{f1, f2, f3, f4}, nil)
		if err := os.WriteFile(segPath, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		scan, err := scanValueLogFrames([]valueLogSegmentAudit{{Name: filepath.Base(segPath), Path: segPath}}, valueLogFrameScanAuditOptions{Enabled: true})
		if err != nil {
			t.Fatalf("scanValueLogFrames: %v", err)
		}
		if scan.Complete {
			t.Fatalf("expected Complete=false for unknown tags/flags")
		}
		if scan.UnknownFrames != 4 {
			t.Fatalf("UnknownFrames=%d, want 4", scan.UnknownFrames)
		}
		if scan.UnclassifiedBytes != int64(len(raw)) || !scan.Reconciliation.Reconciled || scan.Reconciliation.DeltaBytes != 0 {
			t.Fatalf("reconciliation mismatch: unclassified=%d raw=%d rec=%+v", scan.UnclassifiedBytes, len(raw), scan.Reconciliation)
		}
		if !reflect.DeepEqual(scan.IncompleteReasons, []string{"unknown_codec_tag", "unknown_frame_flags"}) {
			t.Fatalf("IncompleteReasons=%v", scan.IncompleteReasons)
		}
	})

	t.Run("truncated_segment_reconciles", func(t *testing.T) {
		dir := t.TempDir()
		segPath := filepath.Join(dir, "value-l0-000001.log")
		good := writeGroupedFrameRecordBytes(1, 0, 0, 0, []byte("ok-raw"))
		tail := []byte{1, 2, 3, 4, 5}
		if err := os.WriteFile(segPath, append(append([]byte(nil), good...), tail...), 0o600); err != nil {
			t.Fatal(err)
		}
		scan, err := scanValueLogFrames([]valueLogSegmentAudit{{Name: filepath.Base(segPath), Path: segPath}}, valueLogFrameScanAuditOptions{Enabled: true})
		if err != nil {
			t.Fatalf("scanValueLogFrames: %v", err)
		}
		if scan.Complete || scan.TruncatedSegments != 1 || scan.UnclassifiedBytes != int64(len(tail)) || !scan.Reconciliation.Reconciled {
			t.Fatalf("unexpected truncated scan: %+v", scan)
		}
	})

	t.Run("corrupt_header_reconciles", func(t *testing.T) {
		dir := t.TempDir()
		segPath := filepath.Join(dir, "value-l0-000001.log")
		bad := make([]byte, valuelog.HeaderSize+8)
		bad[4] = 99 // invalid version
		if err := os.WriteFile(segPath, bad, 0o600); err != nil {
			t.Fatal(err)
		}
		scan, err := scanValueLogFrames([]valueLogSegmentAudit{{Name: filepath.Base(segPath), Path: segPath}}, valueLogFrameScanAuditOptions{Enabled: true})
		if err != nil {
			t.Fatalf("scanValueLogFrames: %v", err)
		}
		if scan.Complete || scan.CorruptSegments != 1 || scan.UnclassifiedBytes != int64(len(bad)) || !scan.Reconciliation.Reconciled {
			t.Fatalf("unexpected corrupt scan: %+v", scan)
		}
	})

	t.Run("empty_db_reconciles_complete", func(t *testing.T) {
		dir := t.TempDir()
		_, cleanup, err := treedb.OpenBackend(treedb.Options{Dir: dir})
		if err != nil {
			t.Fatal(err)
		}
		if err := cleanup(); err != nil {
			t.Fatal(err)
		}
		report, err := collectValueLogAudit(dir, true, treedbdb.ValueLogRewriteOnlineOptions{}, valueLogRIDAuditOptions{}, valueLogFrameScanAuditOptions{Enabled: true})
		if err != nil {
			t.Fatalf("collectValueLogAudit(empty): %v", err)
		}
		if report.FrameScan == nil || !report.FrameScan.Complete || report.FrameScan.FileBytesTotal != 0 || !report.FrameScan.Reconciliation.Reconciled {
			t.Fatalf("unexpected empty DB frame scan: %+v", report.FrameScan)
		}
	})
}

func TestAutoPhysicalFrameAudit_CLIGolden(t *testing.T) {
	binPath := filepath.Join(t.TempDir(), "treedb")
	if runtime.GOOS == "windows" {
		binPath += ".exe"
	}
	build := exec.Command("go", "build", "-o", binPath, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build cmd/treedb: %v\n%s", err, out)
	}

	// 1) Help text includes exact reconciliation rule.
	helpOut, helpErr := exec.Command(binPath, "vlog-audit", "-h").CombinedOutput()
	if helpErr != nil {
		t.Fatalf("vlog-audit -h: %v\n%s", helpErr, helpOut)
	}
	if !strings.Contains(string(helpOut), frameAuditReconciliationRule) {
		t.Fatalf("vlog-audit -h missing reconciliation rule %q:\n%s", frameAuditReconciliationRule, helpOut)
	}

	// 2) Mixed closed DB copy exits 0 with valid JSON and reconciled totals.
	mixedDir := t.TempDir()
	exp := buildMixedPhysicalFrameAuditDB(t, mixedDir)
	cmd := exec.Command(binPath, "vlog-audit", mixedDir, "-frame-stats", "-json")
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("CLI vlog-audit mixed failed: %v\nstdout=%s", err, out)
	}
	var report valueLogAuditReport
	if err := json.Unmarshal(out, &report); err != nil {
		t.Fatalf("json.Unmarshal CLI output: %v\n%s", err, out)
	}
	if report.FrameScan == nil || !report.FrameScan.Complete || !report.FrameScan.Reconciliation.Reconciled || report.FrameScan.FileBytesTotal != exp.totalFileBytes {
		t.Fatalf("unexpected CLI mixed report: %+v", report.FrameScan)
	}

	// 3) Unknown codec tag causes non-zero exit while still emitting reconciled diagnostic JSON.
	badDir := t.TempDir()
	_, cleanup, err := treedb.OpenBackend(treedb.Options{Dir: badDir})
	if err != nil {
		t.Fatal(err)
	}
	if err := cleanup(); err != nil {
		t.Fatal(err)
	}
	vDir := treedbdb.ValueLogDirPath(badDir)
	if err := os.MkdirAll(vDir, 0o755); err != nil {
		t.Fatal(err)
	}
	badSeg := writeGroupedFrameRecordBytes(1, valuelog.FrameFlagCompressed, 99, 0, []byte("unknown-codec"))
	if err := os.WriteFile(filepath.Join(vDir, "value-l0-000001.log"), badSeg, 0o600); err != nil {
		t.Fatal(err)
	}
	badCmd := exec.Command(binPath, "vlog-audit", badDir, "-frame-stats", "-json")
	badOut, badErr := badCmd.Output()
	if badErr == nil {
		t.Fatalf("expected non-zero exit for unknown codec tag, got nil\n%s", badOut)
	}
	var badReport valueLogAuditReport
	if err := json.Unmarshal(badOut, &badReport); err != nil {
		t.Fatalf("json.Unmarshal CLI unknown-tag output: %v\n%s", err, badOut)
	}
	if badReport.FrameScan == nil || badReport.FrameScan.Complete || badReport.FrameScan.UnknownFrames != 1 || !badReport.FrameScan.Reconciliation.Reconciled {
		t.Fatalf("unexpected CLI unknown-tag report: %+v", badReport.FrameScan)
	}

	// 4) Empty closed DB exits 0 with complete=true.
	emptyDir := t.TempDir()
	_, cleanup, err = treedb.OpenBackend(treedb.Options{Dir: emptyDir})
	if err != nil {
		t.Fatal(err)
	}
	if err := cleanup(); err != nil {
		t.Fatal(err)
	}
	emptyOut, err := exec.Command(binPath, "vlog-audit", emptyDir, "-frame-stats", "-json").Output()
	if err != nil {
		t.Fatalf("CLI vlog-audit empty failed: %v\n%s", err, emptyOut)
	}
	var emptyReport valueLogAuditReport
	if err := json.Unmarshal(emptyOut, &emptyReport); err != nil {
		t.Fatalf("json.Unmarshal CLI empty output: %v", err)
	}
	if emptyReport.FrameScan == nil || !emptyReport.FrameScan.Complete || !emptyReport.FrameScan.Reconciliation.Reconciled || emptyReport.FrameScan.FileBytesTotal != 0 {
		t.Fatalf("unexpected CLI empty report: %+v", emptyReport.FrameScan)
	}

	// 5) Corruption and encrypted frames rejected by scanValueLogRIDs still emit
	//    reconciled incomplete diagnostic JSON and exit non-zero.
	invalidRecordVer := make([]byte, valuelog.HeaderSize+8)
	invalidRecordVer[4] = 99
	invalidFrameVer := writeGroupedFrameRecordBytes(1, 0, 0, 0, []byte("bad-frame-ver"))
	invalidFrameVer[valuelog.HeaderSize] = 99 // invalid FrameHeader.Version
	encryptedFrame := writeGroupedFrameRecordBytes(1, valuelog.FrameFlagEncrypted, 0, 0, []byte("encrypted-frame"))

	for _, tc := range []struct {
		name        string
		data        []byte
		wantReason  string
		wantCorrupt int
		wantUnknown int
	}{
		{name: "invalid_record_version", data: invalidRecordVer, wantReason: "corrupt_frame", wantCorrupt: 1},
		{name: "invalid_frame_version", data: invalidFrameVer, wantReason: "corrupt_frame", wantCorrupt: 1},
		{name: "encrypted_frame", data: encryptedFrame, wantReason: "unknown_frame_flags", wantUnknown: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := t.TempDir()
			_, c, err := treedb.OpenBackend(treedb.Options{Dir: d})
			if err != nil {
				t.Fatal(err)
			}
			if err := c(); err != nil {
				t.Fatal(err)
			}
			vd := treedbdb.ValueLogDirPath(d)
			if err := os.MkdirAll(vd, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(vd, "value-l0-000001.log"), tc.data, 0o600); err != nil {
				t.Fatal(err)
			}
			cCmd := exec.Command(binPath, "vlog-audit", d, "-frame-stats", "-json")
			cOut, cErr := cCmd.Output()
			if cErr == nil {
				t.Fatalf("expected non-zero exit for %s, got nil\n%s", tc.name, cOut)
			}
			var r valueLogAuditReport
			if err := json.Unmarshal(cOut, &r); err != nil {
				t.Fatalf("json.Unmarshal CLI %s output: %v\n%s", tc.name, err, cOut)
			}
			if r.RIDScan.Error == "" {
				t.Fatalf("expected RIDScan.Error for %s, got empty", tc.name)
			}
			if r.FrameScan == nil || r.FrameScan.Complete || !r.FrameScan.Reconciliation.Reconciled || r.FrameScan.Reconciliation.DeltaBytes != 0 {
				t.Fatalf("unexpected CLI %s frame scan: %+v", tc.name, r.FrameScan)
			}
			if r.FrameScan.CorruptSegments != tc.wantCorrupt || r.FrameScan.UnknownFrames != int64(tc.wantUnknown) {
				t.Fatalf("CLI %s corrupt=%d (want %d) unknown=%d (want %d)", tc.name, r.FrameScan.CorruptSegments, tc.wantCorrupt, r.FrameScan.UnknownFrames, tc.wantUnknown)
			}
			if r.FrameScan.UnclassifiedBytes != int64(len(tc.data)) {
				t.Fatalf("CLI %s unclassified=%d want %d", tc.name, r.FrameScan.UnclassifiedBytes, len(tc.data))
			}
			hasReason := false
			for _, reason := range r.FrameScan.IncompleteReasons {
				if reason == tc.wantReason {
					hasReason = true
					break
				}
			}
			if !hasReason {
				t.Fatalf("CLI %s IncompleteReasons=%v missing %q", tc.name, r.FrameScan.IncompleteReasons, tc.wantReason)
			}
		})
	}
}

func TestAutoPhysicalFrameAudit_BucketOverflowCollapsesAllDimensions(t *testing.T) {
	dir := t.TempDir()
	segPath := filepath.Join(dir, "value-l0-000001.log")
	const extra = 25
	totalFrames := maxPhysicalFrameBuckets + extra
	var buf bytes.Buffer
	for i := 1; i <= totalFrames; i++ {
		frame := writeGroupedFrameRecordBytes(uint64(i), valuelog.FrameFlagCompressed, uint8(valuelog.BlockCodecNone), uint64(i), []byte("x"))
		buf.Write(frame)
	}
	if err := os.WriteFile(segPath, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}

	scan, err := scanValueLogFrames([]valueLogSegmentAudit{{Name: filepath.Base(segPath), Path: segPath}}, valueLogFrameScanAuditOptions{Enabled: true})
	if err != nil {
		t.Fatalf("scanValueLogFrames: %v", err)
	}
	if !scan.BucketOverflow {
		t.Fatalf("expected BucketOverflow=true for %d distinct dict IDs", totalFrames)
	}
	if !scan.Reconciliation.Reconciled || scan.Reconciliation.DeltaBytes != 0 {
		t.Fatalf("reconciliation mismatch: %+v", scan.Reconciliation)
	}
	if len(scan.PhysicalBuckets) > maxPhysicalFrameBuckets+1 {
		t.Fatalf("global buckets=%d exceeds maxPhysicalFrameBuckets+1=%d", len(scan.PhysicalBuckets), maxPhysicalFrameBuckets+1)
	}
	if len(scan.Segments) != 1 || len(scan.Segments[0].Buckets) > maxPhysicalFrameBuckets+1 {
		t.Fatalf("segment buckets=%d exceeds maxPhysicalFrameBuckets+1=%d", len(scan.Segments[0].Buckets), maxPhysicalFrameBuckets+1)
	}
	assertOverflowSum := func(label string, buckets []valueLogFrameBucketAudit) {
		var sumBytes, overflowFrames int64
		for _, b := range buckets {
			sumBytes += b.HeaderBytes + b.EncodedBytes + b.PaddingBytes + b.UnclassifiedByte
			if b.Stream == "overflow" && b.CodecKey == "overflow" && b.DictID == 0 && b.RecordsPerFrame == 0 {
				overflowFrames += b.Frames
			}
		}
		if overflowFrames != extra {
			t.Fatalf("%s overflow frames=%d want %d", label, overflowFrames, extra)
		}
		if sumBytes != scan.FileBytesTotal {
			t.Fatalf("%s bucket sum=%d want file_bytes_total=%d", label, sumBytes, scan.FileBytesTotal)
		}
	}
	assertOverflowSum("global", scan.PhysicalBuckets)
	assertOverflowSum("segment", scan.Segments[0].Buckets)
}

func TestAutoPhysicalFrameAudit_LegacyTagZeroCompressedIsZSTD(t *testing.T) {
	codecKey, codecTag, compressed, known := classifyPhysicalFrame(true, valuelog.FrameHeader{
		Version:  valuelog.FrameVersion,
		Flags:    valuelog.FrameFlagCompressed,
		K:        1,
		Reserved: uint8(valuelog.BlockCodecNone),
		DictID:   0,
	})
	if codecKey != "grouped_block_zstd" || codecTag != 0 || !compressed || !known {
		t.Fatalf("classifyPhysicalFrame(tag=0, dict=0, compressed) = (%q, %d, %v, %v), want (%q, 0, true, true)", codecKey, codecTag, compressed, known, "grouped_block_zstd")
	}

	dir := t.TempDir()
	segPath := filepath.Join(dir, "value-l0-000001.log")
	frame := writeGroupedFrameRecordBytes(1, valuelog.FrameFlagCompressed, uint8(valuelog.BlockCodecNone), 0, []byte("legacy-zstd"))
	if err := os.WriteFile(segPath, frame, 0o600); err != nil {
		t.Fatal(err)
	}
	scan, err := scanValueLogFrames([]valueLogSegmentAudit{{Name: filepath.Base(segPath), Path: segPath}}, valueLogFrameScanAuditOptions{Enabled: true})
	if err != nil {
		t.Fatalf("scanValueLogFrames: %v", err)
	}
	if len(scan.PhysicalBuckets) != 1 {
		t.Fatalf("PhysicalBuckets len=%d want 1 (%+v)", len(scan.PhysicalBuckets), scan.PhysicalBuckets)
	}
	b := scan.PhysicalBuckets[0]
	if b.CodecKey != "grouped_block_zstd" || b.CodecTag != 0 || !b.Compressed || !b.KnownCodec || b.DictID != 0 {
		t.Fatalf("bucket=%+v want codec_key=grouped_block_zstd codec_tag=0 compressed=true known=true dict_id=0", b)
	}
	stream, ok := scan.Streams["value_vlog"]
	if !ok {
		t.Fatalf("missing value_vlog stream summary in %+v", scan.Streams)
	}
	if _, ok := stream.Modes["grouped_block_zstd"]; !ok {
		t.Fatalf("stream.Modes=%+v missing grouped_block_zstd", stream.Modes)
	}
	// Existing aggregate Modes compatibility label remains unchanged.
	if _, ok := scan.Modes["grouped_block_none"]; !ok {
		t.Fatalf("aggregate scan.Modes=%+v expected legacy grouped_block_none compatibility key", scan.Modes)
	}
	if !scan.Reconciliation.Reconciled || scan.Reconciliation.DeltaBytes != 0 {
		t.Fatalf("reconciliation mismatch: %+v", scan.Reconciliation)
	}
}

func BenchmarkScanValueLogFrames(b *testing.B) {
	writeSeg := func(frames int, codec valuelog.BlockCodec) (valueLogSegmentAudit, int64) {
		dir := b.TempDir()
		segPath := filepath.Join(dir, "value-l0-000001.log")
		fileID, err := valuelog.EncodeFileID(0, 1)
		if err != nil {
			b.Fatal(err)
		}
		w, err := valuelog.NewWriter(segPath, fileID)
		if err != nil {
			b.Fatal(err)
		}
		w.SetBlockCompression(codec, true)
		payload := bytes.Repeat(makeAuditJSONSample(7, "bench"), 4)
		rid := uint64(1)
		ptrs := make([]page.ValuePtr, 4)
		for i := 0; i < frames; i++ {
			recs := []valuelog.Record{
				{RID: rid, Value: payload},
				{RID: rid + 1, Value: payload},
				{RID: rid + 2, Value: payload},
				{RID: rid + 3, Value: payload},
			}
			rid += 4
			if _, _, err := w.AppendFrameWithStatsInto(0, nil, recs, ptrs); err != nil {
				_ = w.Close()
				b.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			b.Fatal(err)
		}
		info, err := os.Stat(segPath)
		if err != nil {
			b.Fatal(err)
		}
		return valueLogSegmentAudit{Name: filepath.Base(segPath), Path: segPath, Bytes: info.Size()}, info.Size()
	}

	for _, tc := range []struct {
		name   string
		frames int
	}{
		{name: "small_256frames", frames: 256},
		{name: "large_16384frames", frames: 16384},
	} {
		b.Run(tc.name, func(b *testing.B) {
			seg, size := writeSeg(tc.frames, valuelog.BlockCodecLZ4)
			var mBefore, mAfter runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&mBefore)
			b.SetBytes(size)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				scan, err := scanValueLogFrames([]valueLogSegmentAudit{seg}, valueLogFrameScanAuditOptions{Enabled: true, TopLengths: 12})
				if err != nil || !scan.Complete || !scan.Reconciliation.Reconciled {
					b.Fatalf("scan failed: err=%v complete=%v", err, scan != nil && scan.Complete)
				}
			}
			b.StopTimer()
			runtime.ReadMemStats(&mAfter)
			b.ReportMetric(float64(mAfter.HeapAlloc)/float64(1<<20), "heap_MiB")
		})
	}
}
