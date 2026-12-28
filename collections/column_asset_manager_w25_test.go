package collections

import (
	"bytes"
	"os"
	"runtime"
	"sync"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
)

func TestW25AppendKindsSingleItemAndPaddedMultiItemParity(t *testing.T) {
	cfg := testColumnStoreConfig(nil)
	normalized, err := normalizeColumnStoreConfig("events", cfg)
	if err != nil {
		t.Fatalf("normalizeColumnStoreConfig: %v", err)
	}

	makePayload := func(size int, seed byte) []byte {
		b := make([]byte, size)
		for i := range b {
			b[i] = seed + byte(i*31)
		}
		return b
	}

	seedPayload := []byte("odd-seed-7") // len=10, forces padding for aligned kinds
	singleUnpaddedPayload := makePayload(16<<10+13, 0x11)
	singlePaddedPayload := makePayload(12<<10+7, 0x22)
	multiCases := []struct {
		kind    ColumnAssetKind
		partID  uint64
		payload []byte
	}{
		{
			kind:    ColumnAssetKindTCS1PartImage,
			partID:  10,
			payload: makePayload(4<<10+3, 0x33),
		},
		{
			kind:    ColumnAssetKindTCS1Int64Values,
			partID:  11,
			payload: makePayload(8<<10+5, 0x44),
		},
		{
			kind:    ColumnAssetKindTCS1DictionaryCodes,
			partID:  12,
			payload: makePayload(24<<10+11, 0x55),
		},
		{
			kind:    ColumnAssetKindTCS1HNSWSearchPack,
			partID:  13,
			payload: makePayload(32<<10+9, 0x66),
		},
	}

	// Build expected segment image directly from alignment rules.
	buildExpected := func(initial []byte, steps [][]columnPhysicalAssetAppendItem) ([]byte, []ColumnAssetRef) {
		buf := append([]byte(nil), initial...)
		var refs []ColumnAssetRef
		for _, batch := range steps {
			for _, item := range batch {
				pad := columnAssetSegmentPrefixPadding(int64(len(buf)), columnAssetSegmentPayloadAlignment(item.kind, *normalized))
				if pad > 0 {
					buf = append(buf, make([]byte, pad)...)
				}
				off := int64(len(buf))
				buf = append(buf, item.payload...)
				refs = append(refs, ColumnAssetRef{
					Kind:       item.kind,
					Namespace:  normalized.AssetManager.Namespace,
					Generation: item.generation,
					PartID:     item.partID,
					FileID:     columnAssetM12ASegmentFileID,
					Offset:     off,
					Length:     int64(len(item.payload)),
					Checksum:   page.Checksum(item.payload),
				})
			}
		}
		return buf, refs
	}

	steps := [][]columnPhysicalAssetAppendItem{
		// 1. Single-item unpadded fast path (PartImage has alignment 0 -> offset == a.offset).
		{
			{
				payload:    singleUnpaddedPayload,
				kind:       ColumnAssetKindTCS1PartImage,
				generation: 7,
				partID:     2,
			},
		},
		// 2. Single-item padded path (Int64Values requires alignment after odd length).
		{
			{
				payload:    singlePaddedPayload,
				kind:       ColumnAssetKindTCS1Int64Values,
				generation: 7,
				partID:     3,
			},
		},
		// 3. Multi-item batch with mixed alignments and padding.
		{
			{payload: multiCases[0].payload, kind: multiCases[0].kind, generation: 7, partID: multiCases[0].partID},
			{payload: multiCases[1].payload, kind: multiCases[1].kind, generation: 7, partID: multiCases[1].partID},
			{payload: multiCases[2].payload, kind: multiCases[2].kind, generation: 7, partID: multiCases[2].partID},
			{payload: multiCases[3].payload, kind: multiCases[3].kind, generation: 7, partID: multiCases[3].partID},
		},
	}

	wantSegment, wantRefs := buildExpected(seedPayload, steps)

	runSequence := func(t *testing.T, batches [][]columnPhysicalAssetAppendItem) ([]byte, []ColumnAssetRef) {
		t.Helper()
		root := backenddb.ColumnAssetRootDirPath(t.TempDir())
		seedRef, err := writeColumnAssetToManagerSegment(root, *normalized, seedPayload, ColumnAssetKindTCS1PartImage, 7, 1, columnAssetM12ASegmentFileID)
		if err != nil {
			t.Fatalf("seed writeColumnAssetToManagerSegment: %v", err)
		}
		appender, err := newColumnPhysicalAssetSegmentAppendWriter(root, *normalized, columnAssetM12ASegmentFileID)
		if err != nil {
			t.Fatalf("newColumnPhysicalAssetSegmentAppendWriter: %v", err)
		}
		var allRefs []ColumnAssetRef
		for idx, batch := range batches {
			refs, err := appender.appendKinds(batch)
			if err != nil {
				_ = appender.abort()
				t.Fatalf("batch %d appendKinds: %v", idx, err)
			}
			allRefs = append(allRefs, refs...)
		}
		if err := appender.close(); err != nil {
			t.Fatalf("appender close: %v", err)
		}
		return readColumnAssetSegmentFileForTest(t, root, seedRef), allRefs
	}

	gotSegment, gotRefs := runSequence(t, steps)
	if !bytes.Equal(gotSegment, wantSegment) {
		t.Fatalf("segment bytes mismatch: got len=%d want len=%d", len(gotSegment), len(wantSegment))
	}
	if len(gotRefs) != len(wantRefs) {
		t.Fatalf("refs len=%d want %d", len(gotRefs), len(wantRefs))
	}
	for i := range wantRefs {
		if gotRefs[i] != wantRefs[i] {
			t.Fatalf("ref[%d]=%+v want %+v", i, gotRefs[i], wantRefs[i])
		}
		gotPayload := gotSegment[gotRefs[i].Offset : gotRefs[i].Offset+gotRefs[i].Length]
		if gotCRC := page.Checksum(gotPayload); gotCRC != gotRefs[i].Checksum {
			t.Fatalf("ref[%d] checksum=%d want %d", i, gotCRC, gotRefs[i].Checksum)
		}
	}

	// Verify 1-by-1 sequential appends produce identical bytes and refs to batched multi-item append.
	var seqSteps [][]columnPhysicalAssetAppendItem
	for _, batch := range steps {
		for _, item := range batch {
			seqSteps = append(seqSteps, []columnPhysicalAssetAppendItem{item})
		}
	}
	seqSegment, seqRefs := runSequence(t, seqSteps)
	if !bytes.Equal(seqSegment, gotSegment) {
		t.Fatalf("sequential segment differs from batched segment")
	}
	for i := range gotRefs {
		if seqRefs[i] != gotRefs[i] {
			t.Fatalf("sequential ref[%d]=%+v want batched %+v", i, seqRefs[i], gotRefs[i])
		}
	}
}

func TestW25ColumnPhysicalAssetReadScratchSurvivesGCAndClassIsolation(t *testing.T) {
	columnPhysicalAssetReadScratchPool.drain()
	defer columnPhysicalAssetReadScratchPool.drain()

	// 1. Class isolation: 8 KiB and 256 KiB buffers live in distinct classes and never collide.
	small := getColumnPhysicalAssetReadScratch(8 << 10)
	large := getColumnPhysicalAssetReadScratch(256 << 10)
	if cap(small) != 8<<10 {
		t.Fatalf("small cap=%d want %d", cap(small), 8<<10)
	}
	if cap(large) != 256<<10 {
		t.Fatalf("large cap=%d want %d", cap(large), 256<<10)
	}
	smallPtr := &small[:1][0]
	largePtr := &large[:1][0]
	putColumnPhysicalAssetReadScratch(large)
	putColumnPhysicalAssetReadScratch(small)

	// 2. Survives multiple GC cycles.
	runtime.GC()
	runtime.GC()

	gotLarge := getColumnPhysicalAssetReadScratch(256 << 10)
	gotSmall := getColumnPhysicalAssetReadScratch(8 << 10)
	if &gotLarge[:1][0] != largePtr {
		t.Fatalf("256 KiB buffer did not survive GC or collided with small class")
	}
	if &gotSmall[:1][0] != smallPtr {
		t.Fatalf("8 KiB buffer did not survive GC or collided with large class")
	}
	putColumnPhysicalAssetReadScratch(gotLarge)
	putColumnPhysicalAssetReadScratch(gotSmall)

	// Warm interleaved 8 KiB / 256 KiB cycling must allocate 0 times.
	allocs := testing.AllocsPerRun(50, func() {
		l := getColumnPhysicalAssetReadScratch(256 << 10)
		s := getColumnPhysicalAssetReadScratch(8 << 10)
		putColumnPhysicalAssetReadScratch(l)
		putColumnPhysicalAssetReadScratch(s)
	})
	if allocs != 0 {
		t.Fatalf("warm mixed-class get/put allocs=%.2f, want 0", allocs)
	}

	// 3. Requests > 4 MiB allocate exact minLen unpooled and are not retained on put.
	columnPhysicalAssetReadScratchPool.drain()
	oversizeLen := (4 << 20) + 12345
	oversize := getColumnPhysicalAssetReadScratch(oversizeLen)
	if cap(oversize) != oversizeLen {
		t.Fatalf("oversize cap=%d want exact %d", cap(oversize), oversizeLen)
	}
	putColumnPhysicalAssetReadScratch(oversize)
	if retained := columnPhysicalAssetReadScratchPool.retainedBytes(); retained != 0 {
		t.Fatalf("oversize buffer retained=%d want 0", retained)
	}

	// 4. Total idle budget <= 16 MiB and large buffers never starve smaller classes.
	columnPhysicalAssetReadScratchPool.drain()
	// Fill pool up to 16 MiB using 4 MiB, 2 MiB, and 1 MiB buffers.
	for i := 0; i < 6; i++ {
		putColumnPhysicalAssetReadScratch(make([]byte, 0, 4<<20))
	}
	for i := 0; i < 6; i++ {
		putColumnPhysicalAssetReadScratch(make([]byte, 0, 2<<20))
	}
	for i := 0; i < 6; i++ {
		putColumnPhysicalAssetReadScratch(make([]byte, 0, 1<<20))
	}
	if retained := columnPhysicalAssetReadScratchPool.retainedBytes(); retained > columnPhysicalAssetReadScratchMaxIdleBytes {
		t.Fatalf("retained=%d exceeds max idle bytes=%d", retained, columnPhysicalAssetReadScratchMaxIdleBytes)
	}
	// Now put an 8 KiB buffer and a 256 KiB buffer; fair-share eviction must admit both.
	smallGuard := make([]byte, 0, 8<<10)
	largeGuard := make([]byte, 0, 256<<10)
	smallGuardPtr := &smallGuard[:1][0]
	largeGuardPtr := &largeGuard[:1][0]
	putColumnPhysicalAssetReadScratch(smallGuard)
	putColumnPhysicalAssetReadScratch(largeGuard)

	if retained := columnPhysicalAssetReadScratchPool.retainedBytes(); retained > columnPhysicalAssetReadScratchMaxIdleBytes {
		t.Fatalf("retained=%d exceeds max idle bytes=%d after small/medium admission", retained, columnPhysicalAssetReadScratchMaxIdleBytes)
	}
	// Attempting to flood with more 4 MiB buffers must NOT evict the under-share 8 KiB / 256 KiB buffers.
	for i := 0; i < 8; i++ {
		putColumnPhysicalAssetReadScratch(make([]byte, 0, 4<<20))
	}
	if retained := columnPhysicalAssetReadScratchPool.retainedBytes(); retained > columnPhysicalAssetReadScratchMaxIdleBytes {
		t.Fatalf("retained=%d exceeds max idle bytes=%d after 4 MiB flood", retained, columnPhysicalAssetReadScratchMaxIdleBytes)
	}
	gotSmallGuard := getColumnPhysicalAssetReadScratch(8 << 10)
	gotLargeGuard := getColumnPhysicalAssetReadScratch(256 << 10)
	if &gotSmallGuard[:1][0] != smallGuardPtr {
		t.Fatalf("8 KiB class was starved/evicted by large buffers")
	}
	if &gotLargeGuard[:1][0] != largeGuardPtr {
		t.Fatalf("256 KiB class was starved/evicted by large buffers")
	}

	// 5. Concurrent race stress across all classes + GC.
	columnPhysicalAssetReadScratchPool.drain()
	sizes := []int{4 << 10, 8 << 10, 16 << 10, 64 << 10, 256 << 10, 1 << 20, 4 << 20, (4 << 20) + 1024}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				sz := sizes[(id+i)%len(sizes)]
				buf := getColumnPhysicalAssetReadScratch(sz)
				if cap(buf) < sz || len(buf) != 0 {
					t.Errorf("worker %d: got len=%d cap=%d for minLen=%d", id, len(buf), cap(buf), sz)
					return
				}
				buf = append(buf, byte(id), byte(i))
				putColumnPhysicalAssetReadScratch(buf)
			}
		}(g)
	}
	wg.Wait()
	if retained := columnPhysicalAssetReadScratchPool.retainedBytes(); retained < 0 || retained > columnPhysicalAssetReadScratchMaxIdleBytes {
		t.Fatalf("post-race retained=%d out of [0, %d]", retained, columnPhysicalAssetReadScratchMaxIdleBytes)
	}
}

func BenchmarkW25AppendKindsSingleItem(b *testing.B) {
	devNull, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	if err != nil {
		b.Fatalf("open %s: %v", os.DevNull, err)
	}
	defer func() { _ = devNull.Close() }()

	cfg := testColumnStoreConfig(nil)
	normalized, err := normalizeColumnStoreConfig("events", cfg)
	if err != nil {
		b.Fatalf("normalizeColumnStoreConfig: %v", err)
	}
	payload := make([]byte, 256<<10)
	for i := range payload {
		payload[i] = byte(i)
	}
	items := []columnPhysicalAssetAppendItem{
		{
			payload:    payload,
			kind:       ColumnAssetKindTCS1PartImage,
			generation: 1,
			partID:     1,
		},
	}
	appender := &columnPhysicalAssetSegmentAppender{
		cfg:    *normalized,
		fileID: columnAssetM12ASegmentFileID,
		file:   devNull,
	}

	b.ReportAllocs()
	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		appender.offset = 0
		if _, err := appender.appendKinds(items); err != nil {
			b.Fatalf("appendKinds: %v", err)
		}
	}
}

func BenchmarkW25ReadScratchMixedClasses(b *testing.B) {
	// Warm up both classes before timing.
	l0 := getColumnPhysicalAssetReadScratch(256 << 10)
	s0 := getColumnPhysicalAssetReadScratch(8 << 10)
	putColumnPhysicalAssetReadScratch(l0)
	putColumnPhysicalAssetReadScratch(s0)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		large := getColumnPhysicalAssetReadScratch(256 << 10)
		small := getColumnPhysicalAssetReadScratch(8 << 10)
		putColumnPhysicalAssetReadScratch(large)
		putColumnPhysicalAssetReadScratch(small)
	}
}
