package valuelog

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"

	"github.com/tree-db/compress/zstd"
	"treedb.dev/engine/page"
	"treedb.dev/internal/crc"
)

func e2MakeUngroupedRawRecord(rid uint64, payload []byte) []byte {
	raw := make([]byte, HeaderSize+len(payload))
	raw[4] = Version
	raw[5] = 0 // ungrouped
	binary.LittleEndian.PutUint64(raw[8:16], rid)
	binary.LittleEndian.PutUint32(raw[16:20], uint32(len(payload)))
	copy(raw[HeaderSize:], payload)
	binary.LittleEndian.PutUint32(raw[:4], crc.Checksum(raw[4:]))
	return raw
}

func e2MakeGroupedRawRecord(t *testing.T, records []Record) []byte {
	t.Helper()
	body, _, err := EncodeFrame(0, nil, records)
	if err != nil {
		t.Fatalf("EncodeFrame: %v", err)
	}
	raw := make([]byte, HeaderSize+len(body))
	raw[4] = Version
	raw[5] = recordFlagGrouped
	binary.LittleEndian.PutUint32(raw[16:20], uint32(len(body)))
	copy(raw[HeaderSize:], body)
	binary.LittleEndian.PutUint32(raw[:4], crc.Checksum(raw[4:]))
	return raw
}

func TestUniformGroupedFrameByteShare_ExactSumConservation(t *testing.T) {
	// Invalid inputs must fail closed.
	invalidCases := [][3]uint32{
		{0, 1, 0},
		{100, 0, 0},
		{100, 1, 1},
		{100, 8, 8},
		{100, 255, 255},
	}
	for _, tc := range invalidCases {
		if got, ok := UniformGroupedFrameByteShare(tc[0], uint8(tc[1]), uint8(tc[2])); ok || got != 0 {
			t.Fatalf("UniformGroupedFrameByteShare(%d, %d, %d) = (%d, %v), want (0, false)", tc[0], tc[1], tc[2], got, ok)
		}
	}

	fixedLengths := []uint32{255, 256, 257, 511, 4096, 4097, 16397, 65537, 1048573, ^uint32(0)}
	for kInt := 1; kInt <= MaxFrameK; kInt++ {
		k := uint8(kInt)
		lengths := append([]uint32{uint32(k), uint32(k) + 1, uint32(2*kInt - 1), uint32(17*kInt + 3)}, fixedLengths...)
		for _, p := range lengths {
			if p < uint32(k) {
				continue
			}
			var sum uint64
			minShare := ^uint32(0)
			maxShare := uint32(0)
			for s := 0; s < kInt; s++ {
				share, ok := UniformGroupedFrameByteShare(p, k, uint8(s))
				if !ok || share == 0 {
					t.Fatalf("UniformGroupedFrameByteShare(%d, %d, %d) = (%d, %v), want (>0, true)", p, k, s, share, ok)
				}
				sum += uint64(share)
				if share < minShare {
					minShare = share
				}
				if share > maxShare {
					maxShare = share
				}
			}
			if sum != uint64(p) {
				t.Fatalf("sum conservation failed for P=%d k=%d: got sum=%d want %d", p, k, sum, p)
			}
			if maxShare-minShare > 1 {
				t.Fatalf("non-uniform share spread for P=%d k=%d: min=%d max=%d", p, k, minShare, maxShare)
			}
		}

		// Sub-byte synthetic physicalLen < k clamps each sub-record to at least 1 byte.
		for p := uint32(1); p < uint32(k) && p <= 8; p++ {
			for s := 0; s < kInt; s++ {
				share, ok := UniformGroupedFrameByteShare(p, k, uint8(s))
				if !ok || share < 1 {
					t.Fatalf("UniformGroupedFrameByteShare(%d, %d, %d) = (%d, %v), want (>=1, true)", p, k, s, share, ok)
				}
			}
		}
	}
}

func TestLeafFrameIndex_CompactLayoutOverflowHintCrossCheckAndRace(t *testing.T) {
	if unsafe.Sizeof(uintptr(0)) == 8 {
		if got := unsafe.Sizeof(File{}); got != 3128 {
			t.Fatalf("unsafe.Sizeof(File{}) = %d, want 3128", got)
		}
	}

	idx := NewLeafFrameIndex()
	// Ungrouped (k8=0), K=1 (k8=1), K=8, K=255, and >=16 MiB synthetic overflow lengths.
	type frameSpec struct {
		offset      uint64
		expectedLen uint32
		k8          uint8
		fast        bool
	}
	specs := []frameSpec{
		{offset: 4, expectedLen: 140, k8: 0, fast: false},
		{offset: 148, expectedLen: 512, k8: 1, fast: false},
		{offset: 664, expectedLen: 4092, k8: 8, fast: false},
		{offset: 4760, expectedLen: 0x00FFFFFE, k8: 255, fast: false},
		{offset: 4760 + 0x00FFFFFE + 4, expectedLen: 0x00FFFFFF, k8: 16, fast: false},
		{offset: 4760 + 0x00FFFFFE + 4 + 0x00FFFFFF + 4, expectedLen: 32 << 20, k8: 32, fast: false},
		// > 4 GiB 64-bit offsets + out-of-order insertion across 4 GiB boundaries.
		{offset: (uint64(1) << 32) + 1024, expectedLen: 2048, k8: 4, fast: false},
		{offset: (uint64(2) << 32) + 64, expectedLen: 1024, k8: 2, fast: false},
	}
	for _, s := range specs {
		if !idx.NoteAppendedLeafFrame(s.offset, s.expectedLen, s.k8, s.fast) {
			t.Fatalf("NoteAppendedLeafFrame(%+v) = false, want true", s)
		}
	}
	if idx.HasFastBlockCodec() {
		t.Fatal("HasFastBlockCodec() = true before any fast frame, want false")
	}
	if !idx.FastBlockCodecKnown() {
		t.Fatal("FastBlockCodecKnown() = false after codec-aware appends, want true")
	}

	// Out-of-order inserts below 4 GiB, at start of 4 GiB span, and in a new >4 GiB span.
	extra := []frameSpec{
		{offset: 600, expectedLen: 60, k8: 3, fast: false}, // shifts >=16 MiB overflow entries
		{offset: (uint64(1) << 32) + 8, expectedLen: 500, k8: 5, fast: true},
		{offset: (uint64(3) << 32) + 16, expectedLen: 24 << 20, k8: 0, fast: false},
	}
	for _, s := range extra {
		if !idx.NoteAppendedLeafFrame(s.offset, s.expectedLen, s.k8, s.fast) {
			t.Fatalf("out-of-order NoteAppendedLeafFrame(%+v) = false, want true", s)
		}
	}
	if !idx.HasFastBlockCodec() {
		t.Fatal("HasFastBlockCodec() = false after fast frame, want true")
	}

	all := append(append([]frameSpec(nil), specs...), extra...)
	if got, want := idx.Len(), len(all); got != want {
		t.Fatalf("idx.Len() = %d, want %d", got, want)
	}
	for _, s := range all {
		// Omitted hint (0) and matching hint must both succeed.
		for _, hint := range []uint32{0, s.expectedLen} {
			meta, ok := idx.Lookup(s.offset, hint)
			if !ok {
				t.Fatalf("Lookup(offset=%d, hint=%d) = not found", s.offset, hint)
			}
			if meta.ExpectedLen != s.expectedLen {
				t.Fatalf("Lookup(offset=%d) ExpectedLen=%d want %d", s.offset, meta.ExpectedLen, s.expectedLen)
			}
			if s.k8 == 0 {
				if meta.Grouped || meta.K != 1 || meta.RawK8() != 0 {
					t.Fatalf("ungrouped meta=%+v rawK8=%d, want Grouped=false K=1 RawK8=0", meta, meta.RawK8())
				}
			} else {
				if !meta.Grouped || meta.K != s.k8 || meta.RawK8() != s.k8 {
					t.Fatalf("grouped meta=%+v rawK8=%d, want Grouped=true K=%d", meta, meta.RawK8(), s.k8)
				}
			}
		}
		// Mismatched inlineRecordLenHint MUST fail closed.
		if meta, ok := idx.Lookup(s.offset, s.expectedLen+1); ok {
			t.Fatalf("Lookup(offset=%d, mismatched hint=%d) = (%+v, true), want false", s.offset, s.expectedLen+1, meta)
		}
	}

	// Verify sealed attachment onto *File populates sealed fast-block-codec cache.
	var f File
	f.SetSealedLeafFrameIndex(idx)
	if f.LeafFrameIndex() == nil {
		t.Fatal("File.LeafFrameIndex() = nil after SetSealedLeafFrameIndex")
	}
	if has, known := f.CachedSealedHasFastBlockCodec(); !known || !has {
		t.Fatalf("CachedSealedHasFastBlockCodec() = (%v, %v), want (true, true)", has, known)
	}

	// Concurrent active-writer appends vs multi-goroutine reader Lookups (-race).
	var activeFile File
	activeFile.currentWritable.Store(true)
	const totalFrames = 2048
	var publishedCount atomic.Int64
	stopReaders := make(chan struct{})
	var readerWG sync.WaitGroup
	for r := 0; r < 8; r++ {
		readerWG.Add(1)
		go func(seed int) {
			defer readerWG.Done()
			step := uint64(seed + 1)
			for {
				n := publishedCount.Load()
				if n > 0 {
					i := uint64(n-1) - (step % uint64(n))
					off := 4 + i*516
					wantLen := uint32(512)
					wantK := uint8((i % MaxFrameK) + 1)
					fidx := activeFile.LeafFrameIndex()
					if fidx == nil {
						t.Errorf("nil LeafFrameIndex after %d published frames", n)
						return
					}
					meta, ok := fidx.Lookup(off, wantLen)
					if !ok || meta.ExpectedLen != wantLen || meta.K != wantK || !meta.Grouped {
						t.Errorf("concurrent Lookup(off=%d) = (%+v, %v), want len=%d k=%d", off, meta, ok, wantLen, wantK)
						return
					}
					if _, badOK := fidx.Lookup(off, wantLen+4); badOK {
						t.Errorf("concurrent Lookup accepted mismatched hint at off=%d", off)
						return
					}
					// Probe an unwritten future offset as well.
					_, _ = fidx.Lookup(4+uint64(totalFrames+17)*516, 0)
				}
				step += 7
				select {
				case <-stopReaders:
					return
				default:
				}
			}
		}(r)
	}

	for i := 0; i < totalFrames; i++ {
		off := uint64(4 + i*516)
		k8 := uint8((i % MaxFrameK) + 1)
		activeFile.NoteAppendedLeafFrame(off, 512, k8, i == totalFrames/2)
		publishedCount.Store(int64(i + 1))
	}
	close(stopReaders)
	readerWG.Wait()

	finalIdx := activeFile.LeafFrameIndex()
	if finalIdx == nil || finalIdx.Len() != totalFrames || !finalIdx.HasFastBlockCodec() {
		t.Fatalf("final activeFile index len=%v fast=%v, want %d and true", finalIdx, finalIdx != nil && finalIdx.HasFastBlockCodec(), totalFrames)
	}
}

func TestLeafFrameIndex_WriterLiveProducedMetaAllPaths(t *testing.T) {
	dir := t.TempDir()
	leafDir := filepath.Join(dir, "leaf_vlog")
	if err := os.MkdirAll(leafDir, 0o700); err != nil {
		t.Fatal(err)
	}
	fileID1, err := EncodeFileID(ReservedLeafLogLaneID, 1)
	if err != nil {
		t.Fatal(err)
	}
	fileID2, err := EncodeFileID(ReservedLeafLogLaneID, 2)
	if err != nil {
		t.Fatal(err)
	}
	path1 := filepath.Join(leafDir, "value-l255-000001.log")
	path2 := filepath.Join(leafDir, "value-l255-000002.log")

	w, err := NewWriter(path1, fileID1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	w.SetEncodeSampleStride(0)

	// 1. Pre-observer append on leaf_vlog must buffer pending metadata and
	// report LastLeafFrameMeta(), then replay into SetLeafFrameObserver.
	ptr0, err := w.Append(0, nil, 1, bytes.Repeat([]byte("pre-observer-leaf-"), 64))
	if err != nil {
		t.Fatalf("Append pre-observer: %v", err)
	}
	last0, ok := w.LastLeafFrameMeta()
	if !ok || last0.FileID != fileID1 || last0.Offset != ptr0.Offset || last0.ExpectedLen != page.ValuePtrRecordLength(ptr0) || last0.K != 1 || !last0.FastBlockCodec {
		t.Fatalf("LastLeafFrameMeta after pre-observer Append = (%+v, %v), ptr=%+v", last0, ok, ptr0)
	}

	var observed []ProducedLeafFrameMeta
	w.SetLeafFrameObserver(func(m ProducedLeafFrameMeta) {
		observed = append(observed, m)
	})
	if !w.HasLeafFrameObserver() {
		t.Fatal("HasLeafFrameObserver() = false after SetLeafFrameObserver")
	}
	if len(observed) != 1 || observed[0] != last0 {
		t.Fatalf("SetLeafFrameObserver did not drain pre-observer frame: got %+v want [%+v]", observed, last0)
	}

	// Verify SwapProducedFrameObserver coexists cleanly without clobbering LeafFrameObserver.
	cowCalls := 0
	prevCOW := w.SwapProducedFrameObserver(func(h FrameHeader, first page.ValuePtr, count int) {
		cowCalls++
	})

	// 2. Ungrouped and grouped AppendRawRecord.
	ungroupedRaw := e2MakeUngroupedRawRecord(2, bytes.Repeat([]byte("u"), 200))
	uPtr, err := w.AppendRawRecord(ungroupedRaw, uint32(len(ungroupedRaw)-4))
	if err != nil {
		t.Fatalf("AppendRawRecord ungrouped: %v", err)
	}
	groupedRaw := e2MakeGroupedRawRecord(t, []Record{
		{RID: 3, Value: bytes.Repeat([]byte("g1"), 128)},
		{RID: 4, Value: bytes.Repeat([]byte("g2"), 128)},
	})
	gPtr, err := w.AppendRawRecord(groupedRaw, page.ValuePtrMarkGrouped(uint32(len(groupedRaw)-4), 0))
	if err != nil {
		t.Fatalf("AppendRawRecord grouped: %v", err)
	}

	// 3. Fast block codecs (Snappy, LZ4, MinLZ) vs ZSTD block codec.
	makeRecs := func(baseRID uint64, k int) []Record {
		out := make([]Record, k)
		for i := 0; i < k; i++ {
			out[i] = Record{
				RID:   baseRID + uint64(i),
				Value: bytes.Repeat([]byte("compressible-leaf-frame-payload-0123456789-"), 48),
			}
		}
		return out
	}
	dst := make([]page.ValuePtr, 8)
	for _, tc := range []struct {
		codec    BlockCodec
		wantFast bool
	}{
		{BlockCodecSnappy, true},
		{BlockCodecLZ4, true},
		{BlockCodecMinLZ, true},
		{BlockCodecZSTD, false},
	} {
		w.SetBlockCompression(tc.codec, true)
		w.ResetCompressionHints()
		ptrs, stats, err := w.AppendFrameWithStatsInto(0, nil, makeRecs(100+uint64(tc.codec)*10, 4), dst[:4])
		if err != nil {
			t.Fatalf("AppendFrameWithStatsInto(codec=%v): %v", tc.codec, err)
		}
		if !stats.Kept {
			t.Fatalf("expected codec=%v frame to stay compressed", tc.codec)
		}
		got, ok := w.LastLeafFrameMeta()
		if !ok || got.Offset != ptrs[0].Offset || got.K != 4 || got.FastBlockCodec != tc.wantFast || got.ExpectedLen != page.ValuePtrRecordLength(ptrs[0]) {
			t.Fatalf("codec=%v LastLeafFrameMeta=(%+v,%v) want offset=%d K=4 fast=%v len=%d",
				tc.codec, got, ok, ptrs[0].Offset, tc.wantFast, page.ValuePtrRecordLength(ptrs[0]))
		}
	}

	// 4. RotateTo preserves LeafFrameObserver and updates FileID.
	if err := w.RotateTo(path2, fileID2); err != nil {
		t.Fatalf("RotateTo: %v", err)
	}
	w.SetBlockCompression(BlockCodecNone, false)

	// 5. ZSTD-dict (FastBlockCodec=false) vs LZ4-dict (FastBlockCodec=true).
	rawDict := bytes.Repeat([]byte("compressible-leaf-frame-payload-0123456789-"), 128)
	zstdDict, err := zstd.BuildDict(zstd.BuildDictOptions{
		ID:       77,
		Contents: [][]byte{rawDict, rawDict, rawDict, rawDict, rawDict, rawDict, rawDict, rawDict},
		Level:    zstd.SpeedFastest,
	})
	if err != nil || len(zstdDict) == 0 {
		// Fall back to raw history dict if BuildDict rejects synthetic repetition;
		// EncodeFrameLZ4Dict accepts arbitrary dict bytes.
		zstdDict = rawDict[:4096]
	} else {
		w.SetDictCodec(BlockCodecZSTD)
		w.ResetCompressionHints()
		ptrs, stats, err := w.AppendFrameWithStatsInto(77, zstdDict, makeRecs(500, 3), dst[:3])
		if err != nil {
			t.Fatalf("AppendFrameWithStatsInto(zstd-dict): %v", err)
		}
		if stats.Kept {
			got, _ := w.LastLeafFrameMeta()
			if got.FileID != fileID2 || got.Offset != ptrs[0].Offset || got.K != 3 || got.FastBlockCodec {
				t.Fatalf("zstd-dict LastLeafFrameMeta=%+v, want fileID2 K=3 FastBlockCodec=false", got)
			}
		}
	}

	w.SetDictCodec(BlockCodecLZ4)
	w.ResetCompressionHints()
	lz4Ptrs, lz4Stats, err := w.AppendFrameWithStatsInto(88, rawDict[:4096], makeRecs(600, 3), dst[:3])
	if err != nil {
		t.Fatalf("AppendFrameWithStatsInto(lz4-dict): %v", err)
	}
	if !lz4Stats.Kept {
		t.Fatalf("expected lz4-dict frame to compress and be kept")
	}
	if got, _ := w.LastLeafFrameMeta(); got.FileID != fileID2 || got.Offset != lz4Ptrs[0].Offset || got.K != 3 || !got.FastBlockCodec {
		t.Fatalf("lz4-dict LastLeafFrameMeta=%+v, want fileID2 K=3 FastBlockCodec=true", got)
	}

	// 6. AppendEncodedFrameOne, AppendEncodedFrameInto, AppendRawFramesBufferedInto, AppendRawFramesWritevInto.
	encOneBody, _, err := EncodeFrame(0, nil, makeRecs(700, 1))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.AppendEncodedFrameOne(encOneBody); err != nil {
		t.Fatal(err)
	}
	encGrpBody, _, err := EncodeFrame(0, nil, makeRecs(710, 5))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.AppendEncodedFrameInto(encGrpBody, 5, dst[:5]); err != nil {
		t.Fatal(err)
	}

	// Non-leaf writer for pure buffered/writev paths (allowsCompactLeafLogPayload == false).
	valPath := filepath.Join(dir, "value-000003.log")
	valID := page.ValueLogFileID(3)
	vw, err := NewWriter(valPath, valID)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = vw.Close() }()
	var valObserved []ProducedLeafFrameMeta
	vw.SetLeafFrameObserver(func(m ProducedLeafFrameMeta) {
		valObserved = append(valObserved, m)
	})
	rawBatchRecs := makeRecs(800, 8)
	rawBatchDst := make([]page.ValuePtr, 8)
	if _, _, err := vw.AppendRawFramesBufferedInto(rawBatchRecs, 3, rawBatchDst); err != nil {
		t.Fatalf("AppendRawFramesBufferedInto: %v", err)
	}
	if _, _, err := vw.AppendRawFramesWritevInto(makeRecs(900, 8), 4, rawBatchDst); err != nil {
		t.Fatalf("AppendRawFramesWritevInto: %v", err)
	}
	// 8 records @ K=3 -> 3 frames (3,3,2); 8 records @ K=4 -> 2 frames (4,4) => 5 frames total.
	if len(valObserved) != 5 {
		t.Fatalf("valObserved len=%d want 5: %+v", len(valObserved), valObserved)
	}
	wantKs := []uint8{3, 3, 2, 4, 4}
	for i, wk := range wantKs {
		if valObserved[i].K != wk || !valObserved[i].FastBlockCodec || valObserved[i].ExpectedLen == 0 {
			t.Fatalf("valObserved[%d]=%+v, want K=%d FastBlockCodec=true ExpectedLen>0", i, valObserved[i], wk)
		}
	}

	w.SwapProducedFrameObserver(prevCOW)
	if cowCalls == 0 {
		t.Fatal("SwapProducedFrameObserver callback was not invoked")
	}

	// Check ungrouped vs grouped AppendRawRecord entries in observed.
	if observed[1].Offset != uPtr.Offset || observed[1].K != 0 || observed[1].FastBlockCodec {
		t.Fatalf("observed ungrouped raw record = %+v, want Offset=%d K=0 FastBlockCodec=false", observed[1], uPtr.Offset)
	}
	if observed[2].Offset != gPtr.Offset || observed[2].K != 2 || !observed[2].FastBlockCodec {
		t.Fatalf("observed grouped raw record = %+v, want Offset=%d K=2 FastBlockCodec=true", observed[2], gPtr.Offset)
	}
}

func TestLeafFrameIndex_HintReplayUpgradesUnknownCodecAndUnknownK(t *testing.T) {
	idx := NewLeafFrameIndex()

	// 1. Unknown-K hint must fail closed on Lookup and mark AuthoritativeKKnown=false.
	if !idx.NoteAppendedLeafUnknownKHint(4, 1024) {
		t.Fatal("NoteAppendedLeafUnknownKHint(4, 1024) = false, want true")
	}
	if idx.AuthoritativeKKnown() || idx.FastBlockCodecKnown() || idx.IsAuthoritative() {
		t.Fatalf("after unknown-K hint: KKnown=%v CodecKnown=%v Auth=%v, want all false",
			idx.AuthoritativeKKnown(), idx.FastBlockCodecKnown(), idx.IsAuthoritative())
	}
	if meta, ok := idx.Lookup(4, 1024); ok {
		t.Fatalf("Lookup on unknown-K entry returned (%+v, true), want false (never fabricate Grouped=false,K=1)", meta)
	}
	if _, _, _, ok := idx.Entry(0); ok {
		t.Fatal("Entry(0) on unknown-K entry returned ok=true, want false")
	}

	// 2. Known-K hint (codec unknown) keeps FastBlockCodecKnown=false until all
	// entries are upgraded with codecKnown=true.
	if !idx.NoteAppendedLeafLengthHint(1032, 512, 4) {
		t.Fatal("NoteAppendedLeafLengthHint(1032, 512, 4) = false, want true")
	}
	if meta, ok := idx.Lookup(1032, 512); !ok || !meta.Grouped || meta.K != 4 {
		t.Fatalf("Lookup on known-K hint = (%+v, %v), want Grouped=true K=4", meta, ok)
	}

	// 3. Replaying offset 4 with authoritative ZSTD (fastBlockCodec=false) clears
	// unknownK, while offset 1032 still keeps FastBlockCodecKnown=false.
	if !idx.NoteAppendedLeafFrame(4, 1024, 8, false) {
		t.Fatal("NoteAppendedLeafFrame upgrade on offset 4 = false, want true")
	}
	if !idx.AuthoritativeKKnown() {
		t.Fatal("AuthoritativeKKnown() = false after upgrading offset 4, want true")
	}
	if idx.FastBlockCodecKnown() || idx.IsAuthoritative() {
		t.Fatal("FastBlockCodecKnown() = true while offset 1032 codec is still unknown")
	}
	if meta, ok := idx.Lookup(4, 1024); !ok || !meta.Grouped || meta.K != 8 {
		t.Fatalf("Lookup(4) after upgrade = (%+v, %v), want Grouped=true K=8", meta, ok)
	}

	// 4. Replaying offset 1032 with authoritative ZSTD (same length & K=4) must
	// clear the last unknownCodec entry so FastBlockCodecKnown() and
	// IsAuthoritative() become true with HasFastBlockCodec() == false.
	if !idx.NoteAppendedLeafFrame(1032, 512, 4, false) {
		t.Fatal("NoteAppendedLeafFrame codec upgrade on offset 1032 = false, want true")
	}
	if !idx.FastBlockCodecKnown() || !idx.IsAuthoritative() || idx.HasFastBlockCodec() {
		t.Fatalf("after upgrading all hints with ZSTD: CodecKnown=%v Auth=%v HasFast=%v, want true/true/false",
			idx.FastBlockCodecKnown(), idx.IsAuthoritative(), idx.HasFastBlockCodec())
	}

	// 5. Subsequent unknown-K or length-only hints on already-authoritative
	// offsets must NOT downgrade K or codec authority.
	idx.NoteAppendedLeafUnknownKHint(4, 1024)
	idx.NoteAppendedLeafLengthHint(4, 1024, 0)
	if !idx.IsAuthoritative() {
		t.Fatal("hint on already-authoritative offset downgraded IsAuthoritative()")
	}
	if meta, ok := idx.Lookup(4, 1024); !ok || !meta.Grouped || meta.K != 8 {
		t.Fatalf("Lookup(4) after duplicate hint = (%+v, %v), want Grouped=true K=8", meta, ok)
	}
}

func TestProducedLeafFrameMeta_UnparseableGroupedAppendRawRecordMarksUnknown(t *testing.T) {
	dir := t.TempDir()
	leafDir := filepath.Join(dir, "leaf_vlog")
	if err := os.MkdirAll(leafDir, 0o700); err != nil {
		t.Fatal(err)
	}
	fileID, err := EncodeFileID(ReservedLeafLogLaneID, 1)
	if err != nil {
		t.Fatal(err)
	}
	w, err := NewWriter(filepath.Join(leafDir, "value-l255-000001.log"), fileID)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()

	var observed []ProducedLeafFrameMeta
	w.SetLeafFrameObserver(func(m ProducedLeafFrameMeta) {
		observed = append(observed, m)
	})

	makeRaw := func(flags byte, body []byte) []byte {
		raw := make([]byte, HeaderSize+len(body))
		raw[4] = Version
		raw[5] = flags
		binary.LittleEndian.PutUint32(raw[16:20], uint32(len(body)))
		copy(raw[HeaderSize:], body)
		binary.LittleEndian.PutUint32(raw[:4], crc.Checksum(raw[4:]))
		return raw
	}

	// 1. Valid ungrouped and valid grouped raw records must report KKnown=true, CodecKnown=true.
	validUngrouped := e2MakeUngroupedRawRecord(1, bytes.Repeat([]byte("u"), 32))
	if _, err := w.AppendRawRecord(validUngrouped, uint32(len(validUngrouped)-4)); err != nil {
		t.Fatalf("valid ungrouped AppendRawRecord: %v", err)
	}
	validGrouped := e2MakeGroupedRawRecord(t, []Record{{RID: 2, Value: []byte("a")}, {RID: 3, Value: []byte("b")}})
	if _, err := w.AppendRawRecord(validGrouped, page.ValuePtrMarkGrouped(uint32(len(validGrouped)-4), 0)); err != nil {
		t.Fatalf("valid grouped AppendRawRecord: %v", err)
	}

	// 2. Unparseable grouped raw records (short frame header, wrong FrameVersion,
	// K == 0, unknown codec ID, and ungrouped wire header with grouped pointer flag)
	// must all preserve copy-through while reporting KKnown=false, CodecKnown=false.
	badCases := []struct {
		name      string
		raw       []byte
		markGroup bool
	}{
		{
			name:      "short_grouped_frame_header",
			raw:       makeRaw(recordFlagGrouped, []byte{FrameVersion, 0, 2, 0}),
			markGroup: true,
		},
		{
			name:      "bad_frame_version",
			raw:       makeRaw(recordFlagGrouped, []byte{FrameVersion + 9, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0}),
			markGroup: true,
		},
		{
			name:      "zero_k_frame_header",
			raw:       makeRaw(recordFlagGrouped, []byte{FrameVersion, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}),
			markGroup: true,
		},
		{
			name:      "unsupported_block_codec_id",
			raw:       makeRaw(recordFlagGrouped, []byte{FrameVersion, FrameFlagCompressed, 2, 99, 0, 0, 0, 0, 0, 0, 0, 0}),
			markGroup: true,
		},
		{
			name:      "grouped_ptr_flag_on_ungrouped_wire_header",
			raw:       e2MakeUngroupedRawRecord(99, []byte("mismatch")),
			markGroup: true,
		},
	}

	idx := NewLeafFrameIndex()
	for i, m := range observed {
		if !m.KKnown || !m.CodecKnown {
			t.Fatalf("valid observed[%d] = %+v, want KKnown=true CodecKnown=true", i, m)
		}
		idx.NoteLeafFrame(m.Offset, m.ExpectedLen, m.K, m.FastBlockCodec, m.CodecKnown, m.KKnown)
	}
	if !idx.IsAuthoritative() || !idx.IsContiguousFromStart() {
		t.Fatalf("after valid records: Auth=%v Contig=%v, want true/true", idx.IsAuthoritative(), idx.IsContiguousFromStart())
	}

	for _, tc := range badCases {
		before := len(observed)
		expLen := uint32(len(tc.raw) - 4)
		lengthArg := expLen
		if tc.markGroup {
			lengthArg = page.ValuePtrMarkGrouped(expLen, 0)
		}
		ptr, err := w.AppendRawRecord(tc.raw, lengthArg)
		if err != nil {
			t.Fatalf("%s: AppendRawRecord copy-through failed: %v", tc.name, err)
		}
		if len(observed) != before+1 {
			t.Fatalf("%s: observer not invoked", tc.name)
		}
		got := observed[len(observed)-1]
		if got.KKnown || got.CodecKnown {
			t.Fatalf("%s: ProducedLeafFrameMeta=%+v, want KKnown=false CodecKnown=false", tc.name, got)
		}
		idx.NoteLeafFrame(got.Offset, got.ExpectedLen, got.K, got.FastBlockCodec, got.CodecKnown, got.KKnown)
		if idx.IsAuthoritative() || idx.AuthoritativeKKnown() {
			t.Fatalf("%s: idx remained authoritative after unknown frame", tc.name)
		}
		if meta, ok := idx.Lookup(ptr.Offset, expLen); ok {
			t.Fatalf("%s: Lookup fabricated metadata (%+v, true)", tc.name, meta)
		}
	}
}

func TestLeafFrameIndex_ContiguousExtentIncrementalAndOutOfOrderBackfill(t *testing.T) {
	idx := NewLeafFrameIndex()
	if contig, end := idx.ContiguousExtent(); !contig || end != 0 {
		t.Fatalf("empty ContiguousExtent = (%v, %d), want (true, 0)", contig, end)
	}

	// Suffix-only append (starts at offset 104 instead of 4) is NOT contiguous from start.
	idx.NoteAppendedLeafFrame(104, 200, 2, true)
	idx.NoteAppendedLeafFrame(308, 100, 1, true)
	if contig, end := idx.ContiguousExtent(); contig || end != 0 {
		t.Fatalf("suffix-only ContiguousExtent = (%v, %d), want (false, 0)", contig, end)
	}

	// Backfilling offset 4..100 closes the prefix gap [4..100), +4 -> [104..304), +4 -> [308..408)!
	idx.NoteAppendedLeafFrame(4, 96, 1, true)
	if contig, end := idx.ContiguousExtent(); !contig || end != 408 || !idx.IsContiguousTo(408) {
		t.Fatalf("backfilled ContiguousExtent = (%v, %d), want (true, 408)", contig, end)
	}

	// Appending with a 16-byte gap breaks contiguity immediately in O(1).
	idx.NoteAppendedLeafFrame(428, 64, 1, true)
	if contig, end := idx.ContiguousExtent(); contig || end != 0 {
		t.Fatalf("gapped ContiguousExtent = (%v, %d), want (false, 0)", contig, end)
	}

	// Filling the missing middle frame [412..424) restores full contiguity to 492!
	idx.NoteAppendedLeafFrame(412, 12, 0, false)
	if contig, end := idx.ContiguousExtent(); !contig || end != 492 || !idx.IsContiguousTo(492) {
		t.Fatalf("restored ContiguousExtent = (%v, %d), want (true, 492)", contig, end)
	}
}
