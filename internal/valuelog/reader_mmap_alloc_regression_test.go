package valuelog

import (
	"bytes"
	"fmt"
	"math/rand"
	"path/filepath"
	"runtime"
	"sync"
	"testing"

	"github.com/tree-db/compress/zstd"
	"treedb.dev/engine/page"
	templ "treedb.dev/internal/template"
)

func appendCompressedFrameForCacheTestsTB(tb testing.TB, writer *Writer, frame int, n int) ([]page.ValuePtr, [][]byte) {
	tb.Helper()
	records := make([]Record, n)
	want := make([][]byte, n)
	for i := 0; i < n; i++ {
		v := make([]byte, 384)
		copy(v, []byte(fmt.Sprintf("frame-%02d-record-%02d:", frame, i)))
		for j := 48; j < len(v); j++ {
			v[j] = byte('a' + frame)
		}
		records[i] = Record{RID: uint64(frame*100 + i + 1), Value: v}
		want[i] = append([]byte(nil), v...)
	}
	dst := make([]page.ValuePtr, len(records))
	ptrs, stats, err := writer.AppendFrameWithStatsInto(0, nil, records, dst)
	if err != nil {
		tb.Fatalf("append frame %d: %v", frame, err)
	}
	if !stats.Kept {
		tb.Fatalf("expected block-compressed frame %d to be kept", frame)
	}
	return ptrs, want
}

func TestCurrentLeafMmapSkipsDecodedFrameAdmission(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mmap not supported on windows")
	}
	dir := t.TempDir()
	m, err := NewManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	m.SetCurrentWritableMmapEnabled(true)
	m.SetSkipCurrentMappedLeafFrameCache(true)
	// Both files use the reserved lane. The leaf namespace determines which
	// segment is eligible for the page cache.
	paths := []string{
		compactLeafPayloadTestPath(t, dir, 1),
		filepath.Join(dir, fmt.Sprintf("value-l%d-000002.log", ReservedLeafLogLaneID)),
	}
	for i, path := range paths {
		fileID, err := EncodeFileID(ReservedLeafLogLaneID, uint32(i+1))
		if err != nil {
			t.Fatal(err)
		}
		w, err := NewWriter(path, fileID)
		if err != nil {
			t.Fatal(err)
		}
		w.SetBlockCompression(BlockCodecSnappy, true)
		ptrs, want := appendCompressedFrameForCacheTestsTB(t, w, 1, 2)
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		if err := m.RegisterSegment(path, fileID); err != nil {
			t.Fatal(err)
		}
		if err := m.PromoteCurrentWritable(fileID); err != nil {
			t.Fatal(err)
		}
		f := m.files[fileID]
		read := func(wantEntries int) {
			t.Helper()
			f.remapToFileSize()
			hits := f.totalMmapReadHits()
			for i, ptr := range ptrs {
				got, err := m.ReadAppend(ptr, nil)
				if err != nil || !bytes.Equal(got, want[i]) {
					t.Fatalf("file %d record %d read failed: %v", fileID, i, err)
				}
			}
			if stats := f.groupedFrameCacheDetailedStats(); stats.Entries != wantEntries || f.totalMmapReadHits()-hits != uint64(len(ptrs)) {
				t.Fatalf("file %d current=%v: entries=%d (want %d), mmap hits=%d", fileID, f.IsCurrentWritable(), stats.Entries, wantEntries, f.totalMmapReadHits()-hits)
			}
		}
		if i == 0 {
			read(0)
			m.DemoteCurrentWritable(fileID)
		}
		read(1)
	}
}

func benchmarkRandomReadGroupedFrameReadUnsafeTo(b *testing.B) {
	if runtime.GOOS == "windows" {
		b.Skip("mmap not supported on windows")
	}

	dir := b.TempDir()
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		b.Fatalf("encode file id: %v", err)
	}
	path := filepath.Join(dir, "value-l0-000001.log")

	writer, err := NewWriter(path, fileID)
	if err != nil {
		b.Fatalf("new writer: %v", err)
	}
	writer.SetBlockCompression(BlockCodecSnappy, true)
	const frames = 512
	const perFrame = 4
	ptrs := make([]page.ValuePtr, 0, frames*perFrame)
	for i := 0; i < frames; i++ {
		fp, _ := appendCompressedFrameForCacheTestsTB(b, writer, i, perFrame)
		ptrs = append(ptrs, fp...)
	}
	if err := writer.Close(); err != nil {
		b.Fatalf("close: %v", err)
	}

	m, err := NewManager(dir)
	if err != nil {
		b.Fatalf("new manager: %v", err)
	}
	b.Cleanup(func() { _ = m.Close() })
	m.SetDisableReadChecksum(true)
	m.SetGroupedFrameCacheEntries(4096)
	f := m.files[fileID]
	f.remapToFileSize()

	// Warm grouped-frame decode cache.
	dst := make([]byte, 0, 512)
	for _, ptr := range ptrs {
		var used bool
		dst, used, err = f.ReadUnsafeTo(ptr, false, dst[:0])
		if err != nil {
			b.Fatalf("warm read: %v", err)
		}
		if !used {
			b.Fatalf("expected warm ReadUnsafeTo to reuse dst")
		}
	}

	rng := rand.New(rand.NewSource(1))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ptr := ptrs[rng.Intn(len(ptrs))]
		var used bool
		dst, used, err = f.ReadUnsafeTo(ptr, false, dst[:0])
		if err != nil {
			b.Fatalf("read: %v", err)
		}
		if !used {
			b.Fatalf("expected ReadUnsafeTo to reuse dst")
		}
	}
}

func BenchmarkValueLogRandomReadGroupedFrame_ReadUnsafeTo(b *testing.B) {
	benchmarkRandomReadGroupedFrameReadUnsafeTo(b)
}

func TestBenchmarkValueLogRandomReadGroupedFrame_ReadUnsafeTo_AllocsBudget(t *testing.T) {
	if testing.Short() {
		t.Skip("skip benchmark alloc gate in short mode")
	}
	res := testing.Benchmark(func(b *testing.B) {
		benchmarkRandomReadGroupedFrameReadUnsafeTo(b)
	})
	if allocs := res.AllocsPerOp(); allocs > 0 {
		t.Fatalf("alloc regression: allocs/op=%d want 0", allocs)
	}
}

func TestFileReadViaMmapViewTo_DoesNotCacheGroupedFrameWithNilDst(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mmap not supported on windows")
	}
	withMappedSealedBudget(t, 8)

	dir := t.TempDir()
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("encode file id: %v", err)
	}
	path := filepath.Join(dir, "value-l0-000001.log")

	writer, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("new writer: %v", err)
	}
	writer.SetBlockCompression(BlockCodecSnappy, true)
	ptrs, want := appendCompressedFrameForCacheTestsTB(t, writer, 0, 4)
	if err := writer.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	m, err := NewManager(dir)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	defer func() { _ = m.Close() }()
	m.SetDisableReadChecksum(true)
	m.SetGroupedFrameCacheEntries(8)

	f := m.files[fileID]
	f.remapToFileSize()

	hits0, misses0, _, _ := f.groupedFrameCacheStats()
	got1, usedDst1, err, ok := f.readViaMmapViewTo(ptrs[0], false, nil)
	if err != nil || !ok {
		t.Fatalf("first read failed: ok=%v err=%v", ok, err)
	}
	if usedDst1 {
		t.Fatalf("expected usedDst=false with nil dst")
	}
	if !bytes.Equal(got1, want[0]) {
		t.Fatalf("first read mismatch")
	}

	hits1, misses1, entries1, _ := f.groupedFrameCacheStats()
	if hits1 != hits0 {
		t.Fatalf("unexpected grouped-frame hit on first read: before=%d after=%d", hits0, hits1)
	}
	if misses1 != misses0 {
		t.Fatalf("nil-dst miss should not create grouped cache stats: before=%d after=%d", misses0, misses1)
	}
	if entries1 != 0 {
		t.Fatalf("expected no grouped-frame cache entry for nil dst read, got entries=%d", entries1)
	}

	got2, usedDst2, err, ok := f.readViaMmapViewTo(ptrs[1], false, nil)
	if err != nil || !ok {
		t.Fatalf("second read failed: ok=%v err=%v", ok, err)
	}
	if usedDst2 {
		t.Fatalf("expected usedDst=false with nil dst")
	}
	if !bytes.Equal(got2, want[1]) {
		t.Fatalf("second read mismatch")
	}

	hits2, misses2, entries2, _ := f.groupedFrameCacheStats()
	if hits2 != hits1 {
		t.Fatalf("unexpected grouped-frame cache hit on second nil-dst read: before=%d after=%d", hits1, hits2)
	}
	if misses2 != misses1 {
		t.Fatalf("second nil-dst miss should not create grouped cache stats: before=%d after=%d", misses1, misses2)
	}
	if entries2 != 0 {
		t.Fatalf("expected nil-dst reads to avoid grouped-frame entries, got entries=%d", entries2)
	}
}

func TestValueLogGroupedReadParallelThenAppend_NoCorruption(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mmap not supported on windows")
	}

	dir := t.TempDir()
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("encode file id: %v", err)
	}
	path := filepath.Join(dir, "value-l0-000001.log")
	writer, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("new writer: %v", err)
	}
	writer.SetBlockCompression(BlockCodecSnappy, true)

	const frames = 256
	const perFrame = 4
	ptrs := make([]page.ValuePtr, 0, frames*perFrame)
	want := make([][]byte, 0, frames*perFrame)
	for i := 0; i < frames; i++ {
		fp, fv := appendCompressedFrameForCacheTestsTB(t, writer, i, perFrame)
		ptrs = append(ptrs, fp...)
		want = append(want, fv...)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close writer: %v", err)
	}

	m, err := NewManager(dir)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	defer func() { _ = m.Close() }()
	m.SetDisableReadChecksum(true)
	m.SetGroupedFrameCacheEntries(64)
	f := m.files[fileID]
	f.remapToFileSize()

	const workers = 16
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := w; i < len(ptrs); i += workers {
				got, _, readErr := f.ReadUnsafeTo(ptrs[i], false, nil)
				if readErr != nil {
					errCh <- fmt.Errorf("unsafe read[%d]: %w", i, readErr)
					return
				}
				if !bytes.Equal(got, want[i]) {
					errCh <- fmt.Errorf("unsafe read[%d]: payload mismatch", i)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for readErr := range errCh {
		if readErr != nil {
			t.Fatal(readErr)
		}
	}

	var dst []byte
	for i := range ptrs {
		dst, err = m.ReadAppend(ptrs[i], dst[:0])
		if err != nil {
			t.Fatalf("append read[%d]: %v", i, err)
		}
		if !bytes.Equal(dst, want[i]) {
			t.Fatalf("append read[%d]: payload mismatch", i)
		}
	}
}

func TestValueLogReadAppendDoesNotDoubleOwnGroupedCacheScratch(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mmap not supported on windows")
	}

	dir := t.TempDir()
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("encode file id: %v", err)
	}
	path := filepath.Join(dir, "value-l0-000001.log")
	writer, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("new writer: %v", err)
	}
	writer.SetBlockCompression(BlockCodecSnappy, true)

	ptrs1, want1 := appendCompressedFrameForCacheTestsTB(t, writer, 1, 4)
	ptrs2, want2 := appendCompressedFrameForCacheTestsTB(t, writer, 2, 4)
	if err := writer.Close(); err != nil {
		t.Fatalf("close writer: %v", err)
	}

	m, err := NewManager(dir)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	defer func() { _ = m.Close() }()
	m.SetDisableReadChecksum(true)
	m.SetGroupedFrameCacheEntries(8)

	f := m.files[fileID]
	f.remapToFileSize()

	dst := make([]byte, 0, 512)
	dst, err = m.ReadAppend(ptrs1[0], dst[:0])
	if err != nil {
		t.Fatalf("first append read: %v", err)
	}
	if !bytes.Equal(dst, want1[0]) {
		t.Fatalf("first append read mismatch")
	}

	dst, err = m.ReadAppend(ptrs2[0], dst[:0])
	if err != nil {
		t.Fatalf("second append read: %v", err)
	}
	if !bytes.Equal(dst, want2[0]) {
		t.Fatalf("second append read mismatch")
	}

	got, usedDst, readErr := f.ReadUnsafeTo(ptrs1[1], false, dst[:0])
	if readErr != nil {
		t.Fatalf("grouped cache read: %v", readErr)
	}
	if !usedDst {
		t.Fatalf("expected grouped cache read to reuse dst")
	}
	if !bytes.Equal(got, want1[1]) {
		t.Fatalf("grouped cache read mismatch after second append read")
	}
}

func TestValueLogReadAppendCurrentWritableMmapGroupedCacheHitReusesDst(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mmap not supported on windows")
	}

	dir := t.TempDir()
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("encode file id: %v", err)
	}
	path := filepath.Join(dir, "value-l0-000001.log")
	writer, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("new writer: %v", err)
	}
	defer func() { _ = writer.Close() }()
	writer.SetBlockCompression(BlockCodecSnappy, true)
	ptrs, want := appendCompressedFrameForCacheTestsTB(t, writer, 1, 4)
	if err := writer.Flush(); err != nil {
		t.Fatalf("flush writer: %v", err)
	}

	m, err := NewManager(dir)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	defer func() { _ = m.Close() }()
	m.SetGroupedFrameCacheEntries(8)
	m.SetCurrentWritableMmapEnabled(true)
	if err := m.RegisterSegment(path, fileID); err != nil {
		t.Fatalf("register segment: %v", err)
	}
	if err := m.PromoteCurrentWritable(fileID); err != nil {
		t.Fatalf("promote current writable: %v", err)
	}

	f := m.files[fileID]
	if !f.currentWritable.Load() {
		t.Fatalf("segment is not current writable")
	}
	f.remapToFileSize()
	if data, _ := f.mmapData.Load().([]byte); len(data) == 0 {
		t.Fatalf("current writable segment is not mmapped")
	}

	prefix := []byte("caller-prefix:")
	backing := make([]byte, len(prefix), len(prefix)+512)
	copy(backing, prefix)
	expected := make([]byte, len(prefix)+len(want[1]))
	copy(expected, prefix)
	copy(expected[len(prefix):], want[1])

	if _, err := m.ReadAppend(ptrs[0], backing[:len(prefix)]); err != nil {
		t.Fatalf("warm grouped cache: %v", err)
	}
	hitsBefore, _, _, _ := f.groupedFrameCacheStats()
	mmapHitsBefore := f.totalMmapReadHits()
	fallbacksBefore := f.mmapReadFallbackReadAt.Load()
	got, err := m.ReadAppend(ptrs[1], backing[:len(prefix)])
	if err != nil {
		t.Fatalf("warm cache hit: %v", err)
	}
	hitsAfter, _, _, _ := f.groupedFrameCacheStats()
	if hitsAfter != hitsBefore+1 {
		t.Fatalf("expected grouped cache hit: before=%d after=%d", hitsBefore, hitsAfter)
	}
	if mmapHitsAfter := f.totalMmapReadHits(); mmapHitsAfter != mmapHitsBefore+1 {
		t.Fatalf("expected one mmap hit: before=%d after=%d", mmapHitsBefore, mmapHitsAfter)
	}
	if fallbacksAfter := f.mmapReadFallbackReadAt.Load(); fallbacksAfter != fallbacksBefore {
		t.Fatalf("unexpected ReadAt fallback: before=%d after=%d", fallbacksBefore, fallbacksAfter)
	}
	if !bytes.Equal(got, expected) {
		t.Fatalf("ReadAppend bytes mismatch: got=%q want=%q", got, expected)
	}
	if len(got) == 0 || &got[0] != &backing[0] {
		t.Fatalf("ReadAppend did not reuse caller destination")
	}

	const readsPerRun = 1000
	allocsPerRun := testing.AllocsPerRun(20, func() {
		for range readsPerRun {
			var readErr error
			got, readErr = m.ReadAppend(ptrs[1], backing[:len(prefix)])
			if readErr != nil {
				t.Fatalf("cache-hit ReadAppend: %v", readErr)
			}
			if !bytes.Equal(got, expected) {
				t.Fatalf("cache-hit ReadAppend bytes mismatch")
			}
		}
	})
	if allocsPerRead := allocsPerRun / readsPerRun; allocsPerRead > 0.005 {
		t.Fatalf("alloc regression: allocs/read=%f (allocs/run=%f, reads/run=%d)", allocsPerRead, allocsPerRun, readsPerRun)
	}
}

func TestValueLogManager_RandomReadGroupedFrameAllocBudget(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mmap not supported on windows")
	}

	dir := t.TempDir()
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("encode file id: %v", err)
	}
	path := filepath.Join(dir, "value-l0-000001.log")

	writer, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("new writer: %v", err)
	}
	writer.SetBlockCompression(BlockCodecSnappy, true)
	const frames = 512
	const perFrame = 4
	ptrs := make([]page.ValuePtr, 0, frames*perFrame)
	want := make([][]byte, 0, frames*perFrame)
	for i := 0; i < frames; i++ {
		fp, fv := appendCompressedFrameForCacheTestsTB(t, writer, i, perFrame)
		ptrs = append(ptrs, fp...)
		want = append(want, fv...)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	m, err := NewManager(dir)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	defer func() { _ = m.Close() }()
	m.SetDisableReadChecksum(true)
	m.SetGroupedFrameCacheEntries(4096)

	f := m.files[fileID]
	f.remapToFileSize()

	// Warm grouped-frame decode cache.
	for _, ptr := range ptrs {
		v, err := m.ReadUnsafe(ptr)
		if err != nil {
			t.Fatalf("warm read: %v", err)
		}
		if len(v) == 0 {
			t.Fatalf("warm read returned empty value")
		}
	}
	hitsWarm, missesWarm, _, _ := f.groupedFrameCacheStats()
	if hitsWarm == 0 || missesWarm == 0 {
		t.Fatalf("expected grouped-frame cache warm-up to produce hits/misses, hits=%d misses=%d", hitsWarm, missesWarm)
	}

	const readsPerRun = 4000
	allocsPerRun := testing.AllocsPerRun(20, func() {
		rng := rand.New(rand.NewSource(1))
		dst := make([]byte, 0, 512)
		for i := 0; i < readsPerRun; i++ {
			idx := rng.Intn(len(ptrs))
			v, usedDst, err := f.ReadUnsafeTo(ptrs[idx], false, dst[:0])
			if err != nil {
				t.Fatalf("read idx=%d: %v", idx, err)
			}
			if !usedDst {
				t.Fatalf("expected ReadUnsafeTo to reuse dst on grouped frame path")
			}
			if !bytes.Equal(v, want[idx]) {
				t.Fatalf("value mismatch idx=%d", idx)
			}
			dst = v[:0]
		}
	})
	allocsPerRead := allocsPerRun / float64(readsPerRun)
	if allocsPerRead > 0.005 {
		t.Fatalf("alloc regression: allocs/read=%f (allocs/run=%f, reads/run=%d)", allocsPerRead, allocsPerRun, readsPerRun)
	}
}

func appendGroupedZSTDFrameForNilDstTestTB(tb testing.TB, writer *Writer, frame int, rec0 []byte, largeLen int) ([]page.ValuePtr, [][]byte) {
	tb.Helper()
	const perFrame = 16
	records := make([]Record, perFrame)
	want := make([][]byte, perFrame)
	records[0] = Record{RID: uint64(frame*100 + 1), Value: rec0}
	want[0] = append([]byte(nil), rec0...)
	for i := 1; i < perFrame; i++ {
		v := make([]byte, largeLen)
		hdr := fmt.Sprintf("frame-%02d-pad-%02d:", frame, i)
		copy(v, hdr)
		for j := len(hdr); j < len(v); j++ {
			v[j] = byte('a' + ((frame + i + j%13) % 26))
		}
		records[i] = Record{RID: uint64(frame*100 + i + 1), Value: v}
		want[i] = v
	}
	dst := make([]page.ValuePtr, perFrame)
	ptrs, stats, err := writer.AppendFrameWithStatsInto(0, nil, records, dst)
	if err != nil {
		tb.Fatalf("append grouped zstd frame %d: %v", frame, err)
	}
	if !stats.Kept {
		tb.Fatalf("expected grouped zstd frame %d to be kept compressed", frame)
	}
	return ptrs, want
}

func TestReadViaMmapViewTo_NilDstPoolsFrameDecodeScratchAndBoundsAllocs(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mmap not supported on windows")
	}
	withMappedSealedBudget(t, 8)

	const (
		smallLen = 512
		largeLen = 4352 // 512 + 15*4352 = 65792 B (> 64 KiB raw frame)
	)
	makeSmall := func(tag string) []byte {
		v := make([]byte, smallLen)
		copy(v, tag)
		for i := len(tag); i < len(v); i++ {
			v[i] = byte('A' + (i % 23))
		}
		return v
	}

	t.Run("grouped_zstd_k16_nil_dst", func(t *testing.T) {
		dir := t.TempDir()
		fileID, err := EncodeFileID(0, 1)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, "value-l0-000001.log")
		w, err := NewWriter(path, fileID)
		if err != nil {
			t.Fatal(err)
		}
		w.SetBlockCompression(BlockCodecZSTD, true)
		ptrs, want := appendGroupedZSTDFrameForNilDstTestTB(t, w, 0, makeSmall("small-rec-0:"), largeLen)
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		m, err := NewManager(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = m.Close() }()
		m.SetDisableReadChecksum(true)
		m.SetGroupedFrameCacheEntries(16)
		f := m.files[fileID]
		f.remapToFileSize()

		// Verify correctness and no cache admission.
		got, usedDst, err, ok := f.readViaMmapViewTo(ptrs[0], false, nil)
		if err != nil || !ok {
			t.Fatalf("read failed: ok=%v err=%v", ok, err)
		}
		if usedDst {
			t.Fatalf("expected usedDst=false for nil dst")
		}
		if !bytes.Equal(got, want[0]) {
			t.Fatalf("payload mismatch")
		}
		if _, _, entries, _ := f.groupedFrameCacheStats(); entries != 0 {
			t.Fatalf("expected 0 grouped cache entries for nil dst, got %d", entries)
		}

		if !raceEnabled {
			res := testing.Benchmark(func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					out, used, readErr, hit := f.readViaMmapViewTo(ptrs[0], false, nil)
					if readErr != nil || !hit || used || len(out) != smallLen {
						b.Fatalf("unexpected read result: len=%d used=%v hit=%v err=%v", len(out), used, hit, readErr)
					}
				}
			})
			if bpo := res.AllocedBytesPerOp(); bpo >= 2048 {
				t.Fatalf("nil-dst grouped ZSTD read allocated %d B/op (allocs/op=%d), want < 2048 B/op", bpo, res.AllocsPerOp())
			}
			if _, _, entries, _ := f.groupedFrameCacheStats(); entries != 0 {
				t.Fatalf("expected 0 grouped cache entries after nil-dst benchmark, got %d", entries)
			}
		}
	})

	t.Run("grouped_zstd_k16_undersized_dst", func(t *testing.T) {
		dir := t.TempDir()
		fileID, err := EncodeFileID(0, 1)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, "value-l0-000001.log")
		w, err := NewWriter(path, fileID)
		if err != nil {
			t.Fatal(err)
		}
		w.SetBlockCompression(BlockCodecZSTD, true)
		ptrs, want := appendGroupedZSTDFrameForNilDstTestTB(t, w, 0, makeSmall("undersized-0:"), largeLen)
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		m, err := NewManager(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = m.Close() }()
		m.SetDisableReadChecksum(true)
		m.SetGroupedFrameCacheEntries(16)
		f := m.files[fileID]
		f.remapToFileSize()

		undersized := make([]byte, 0, 64)
		got, usedDst, err, ok := f.readViaMmapViewTo(ptrs[0], false, undersized)
		if err != nil || !ok {
			t.Fatalf("read failed: ok=%v err=%v", ok, err)
		}
		if usedDst {
			t.Fatalf("expected usedDst=false for undersized dst")
		}
		if !bytes.Equal(got, want[0]) {
			t.Fatalf("payload mismatch")
		}

		if !raceEnabled {
			res := testing.Benchmark(func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					out, used, readErr, hit := f.readViaMmapViewTo(ptrs[0], false, undersized[:0])
					if readErr != nil || !hit || used || len(out) != smallLen {
						b.Fatalf("unexpected read result: len=%d used=%v hit=%v err=%v", len(out), used, hit, readErr)
					}
				}
			})
			if bpo := res.AllocedBytesPerOp(); bpo >= 2048 {
				t.Fatalf("undersized-dst grouped ZSTD read allocated %d B/op (allocs/op=%d), want < 2048 B/op", bpo, res.AllocsPerOp())
			}
		}
		if _, _, entries, _ := f.groupedFrameCacheStats(); entries != 0 {
			t.Fatalf("expected 0 grouped cache entries for undersized dst, got %d", entries)
		}
	})

	t.Run("grouped_zstd_dict_k16_nil_dst", func(t *testing.T) {
		dir := t.TempDir()
		fileID, err := EncodeFileID(0, 1)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, "value-l0-000001.log")

		const perFrame = 16
		records := make([]Record, perFrame)
		samples := make([][]byte, perFrame)
		records[0] = Record{RID: 1, Value: makeSmall("dict-rec-0:")}
		samples[0] = records[0].Value
		for i := 1; i < perFrame; i++ {
			v := make([]byte, largeLen)
			hdr := fmt.Sprintf("dict-frame-pad-%02d:", i)
			copy(v, hdr)
			for j := len(hdr); j < len(v); j++ {
				v[j] = byte('a' + ((i + j%17) % 26))
			}
			records[i] = Record{RID: uint64(i + 1), Value: v}
			samples[i] = v
		}

		const dictID = uint64(1)
		const dictBytes = 8 << 10
		history := make([]byte, 0, dictBytes)
		for i := 1; i < len(samples) && len(history) < dictBytes; i++ {
			need := dictBytes - len(history)
			sample := samples[i]
			if len(sample) > need {
				sample = sample[:need]
			}
			history = append(history, sample...)
		}
		dict, err := zstd.BuildDict(zstd.BuildDictOptions{
			ID:       uint32(dictID),
			Contents: samples,
			History:  history,
			Offsets:  [3]int{1, 4, 8},
			Level:    zstd.SpeedFastest,
		})
		if err != nil || len(dict) == 0 {
			t.Fatalf("BuildDict: len=%d err=%v", len(dict), err)
		}

		w, err := NewWriter(path, fileID)
		if err != nil {
			t.Fatal(err)
		}
		ptrScratch := make([]page.ValuePtr, perFrame)
		ptrs, stats, err := w.AppendFrameWithStatsInto(dictID, dict, records, ptrScratch)
		if err != nil {
			_ = w.Close()
			t.Fatal(err)
		}
		if !stats.Attempted || !stats.Kept {
			_ = w.Close()
			t.Fatalf("expected dict-compressed frame to be kept (attempted=%v kept=%v)", stats.Attempted, stats.Kept)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		m, err := NewManager(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = m.Close() }()
		m.SetDisableReadChecksum(true)
		m.SetGroupedFrameCacheEntries(16)
		m.SetDictLookup(func(id uint64) ([]byte, error) {
			if id != dictID {
				return nil, fmt.Errorf("unexpected dictID %d", id)
			}
			return dict, nil
		})
		f := m.files[fileID]
		f.remapToFileSize()

		got, usedDst, err, ok := f.readViaMmapViewTo(ptrs[0], false, nil)
		if err != nil || !ok || usedDst || !bytes.Equal(got, records[0].Value) {
			t.Fatalf("dict read failed: ok=%v used=%v err=%v", ok, usedDst, err)
		}

		if !raceEnabled {
			res := testing.Benchmark(func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					out, used, readErr, hit := f.readViaMmapViewTo(ptrs[0], false, nil)
					if readErr != nil || !hit || used || len(out) != smallLen {
						b.Fatalf("unexpected dict read result: len=%d used=%v hit=%v err=%v", len(out), used, hit, readErr)
					}
				}
			})
			if bpo := res.AllocedBytesPerOp(); bpo >= 2048 {
				t.Fatalf("nil-dst grouped dict ZSTD read allocated %d B/op (allocs/op=%d), want < 2048 B/op", bpo, res.AllocsPerOp())
			}
		}
		if _, _, entries, _ := f.groupedFrameCacheStats(); entries != 0 {
			t.Fatalf("expected 0 grouped cache entries for nil-dst dict read, got %d", entries)
		}
	})

	t.Run("grouped_zstd_k1_whole_frame_fast_path", func(t *testing.T) {
		dir := t.TempDir()
		fileID, err := EncodeFileID(0, 1)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, "value-l0-000001.log")
		w, err := NewWriter(path, fileID)
		if err != nil {
			t.Fatal(err)
		}
		w.SetBlockCompression(BlockCodecZSTD, true)
		wantVal := bytes.Repeat([]byte("whole-frame-k1-payload--:"), 160) // 4000 B (4000+32 fits 4096 B class)
		dstPtrs := make([]page.ValuePtr, 1)
		ptrs, stats, err := w.AppendFrameWithStatsInto(0, nil, []Record{{RID: 1, Value: wantVal}}, dstPtrs)
		if err != nil {
			_ = w.Close()
			t.Fatal(err)
		}
		if !stats.Kept {
			_ = w.Close()
			t.Fatalf("expected k=1 frame to be kept compressed")
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		m, err := NewManager(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = m.Close() }()
		m.SetDisableReadChecksum(true)
		m.SetGroupedFrameCacheEntries(16)
		f := m.files[fileID]
		f.remapToFileSize()

		got, usedDst, err, ok := f.readViaMmapViewTo(ptrs[0], false, nil)
		if err != nil || !ok || usedDst || !bytes.Equal(got, wantVal) {
			t.Fatalf("k=1 read failed: ok=%v used=%v err=%v", ok, usedDst, err)
		}
		if _, _, entries, _ := f.groupedFrameCacheStats(); entries != 0 {
			t.Fatalf("expected 0 grouped cache entries for k=1 nil-dst read, got %d", entries)
		}

		if !raceEnabled {
			res := testing.Benchmark(func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					out, used, readErr, hit := f.readViaMmapViewTo(ptrs[0], false, nil)
					if readErr != nil || !hit || used || len(out) != len(wantVal) {
						b.Fatalf("unexpected k=1 read result: len=%d used=%v hit=%v err=%v", len(out), used, hit, readErr)
					}
				}
			})
			if allocs := res.AllocsPerOp(); allocs > 1 {
				t.Fatalf("k=1 whole-frame fast path allocs/op=%d want <= 1", allocs)
			}
			if bpo := res.AllocedBytesPerOp(); bpo > int64(len(wantVal)+256) {
				t.Fatalf("k=1 whole-frame fast path allocated %d B/op, want <= %d B/op", bpo, len(wantVal)+256)
			}
		}
	})

	t.Run("grouped_zstd_k16_template_nil_dst", func(t *testing.T) {
		dir := t.TempDir()
		fileID, err := EncodeFileID(0, 1)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, "value-l0-000001.log")

		def := templ.TemplateDef{
			Kind:    templ.TemplateAnchors,
			Anchors: [][]byte{[]byte(`{"collection":"orders","status":"ok","p":"`), []byte(`","meta":"end-marker-0123"}`)},
		}
		defBytes, err := templ.EncodeTemplateDef(def, templ.Config{})
		if err != nil {
			t.Fatal(err)
		}
		templVal, err := templ.EncodePayload(7, [][]byte{[]byte("lead"), []byte("body-value-12345"), []byte("tail")})
		if err != nil {
			t.Fatal(err)
		}
		wantDecoded, err := templ.DecodePayloadAppend(nil, templVal, func(id uint64) (templ.TemplateDef, error) {
			if id != 7 {
				return templ.TemplateDef{}, fmt.Errorf("unexpected template id %d", id)
			}
			return def, nil
		}, templ.DecodeOptions{})
		if err != nil {
			t.Fatal(err)
		}

		w, err := NewWriter(path, fileID)
		if err != nil {
			t.Fatal(err)
		}
		w.SetBlockCompression(BlockCodecZSTD, true)
		ptrs, _ := appendGroupedZSTDFrameForNilDstTestTB(t, w, 0, templVal, largeLen)
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		m, err := NewManager(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = m.Close() }()
		m.SetDisableReadChecksum(true)
		m.SetGroupedFrameCacheEntries(16)
		m.SetTemplateLookup(func(id uint64) ([]byte, error) {
			if id != 7 {
				return nil, fmt.Errorf("unexpected template id %d", id)
			}
			return defBytes, nil
		}, templ.DecodeOptions{})
		f := m.files[fileID]
		f.remapToFileSize()

		// Warm template def cache and verify decoded output.
		got, usedDst, err, ok := f.readViaMmapViewTo(ptrs[0], false, nil)
		if err != nil || !ok || usedDst || !bytes.Equal(got, wantDecoded) {
			t.Fatalf("template read failed: ok=%v used=%v err=%v", ok, usedDst, err)
		}
		if _, _, entries, _ := f.groupedFrameCacheStats(); entries != 0 {
			t.Fatalf("expected 0 grouped cache entries for nil-dst template read, got %d", entries)
		}

		if !raceEnabled {
			res := testing.Benchmark(func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					out, used, readErr, hit := f.readViaMmapViewTo(ptrs[0], false, nil)
					if readErr != nil || !hit || used || len(out) != len(wantDecoded) {
						b.Fatalf("unexpected template read result: len=%d used=%v hit=%v err=%v", len(out), used, hit, readErr)
					}
				}
			})
			if bpo := res.AllocedBytesPerOp(); bpo >= 2048 {
				t.Fatalf("nil-dst grouped template ZSTD read allocated %d B/op (allocs/op=%d), want < 2048 B/op", bpo, res.AllocsPerOp())
			}
			if _, _, entries, _ := f.groupedFrameCacheStats(); entries != 0 {
				t.Fatalf("expected 0 grouped cache entries after template benchmark, got %d", entries)
			}
		}
	})

	t.Run("grouped_zstd_copy_dst_boundary", func(t *testing.T) {
		dir := t.TempDir()
		fileID, err := EncodeFileID(0, 1)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, "value-l0-000001.log")
		w, err := NewWriter(path, fileID)
		if err != nil {
			t.Fatal(err)
		}
		w.SetBlockCompression(BlockCodecZSTD, true)
		// Craft rawLen == 64 KiB exactly so copyValueToDst hits the scratch-class boundary.
		// 512 + 15*4334 + 14 = 65536? 65536 - 512 = 65024. 15*4334 = 65010, so rec15 gets +14 B.
		const targetRaw = 64 << 10
		records := make([]Record, 16)
		want := make([][]byte, 16)
		records[0] = Record{RID: 1, Value: makeSmall("boundary-0:")}
		want[0] = append([]byte(nil), records[0].Value...)
		rem := targetRaw - smallLen
		for i := 1; i < 16; i++ {
			sz := rem / (16 - i)
			rem -= sz
			v := make([]byte, sz)
			hdr := fmt.Sprintf("boundary-pad-%02d:", i)
			copy(v, hdr)
			for j := len(hdr); j < len(v); j++ {
				v[j] = byte('a' + ((i + j%11) % 26))
			}
			records[i] = Record{RID: uint64(i + 1), Value: v}
			want[i] = v
		}
		ptrs, stats, err := w.AppendFrameWithStatsInto(0, nil, records, make([]page.ValuePtr, 16))
		if err != nil {
			_ = w.Close()
			t.Fatal(err)
		}
		if !stats.Kept {
			_ = w.Close()
			t.Fatalf("expected 64 KiB boundary frame to be kept compressed")
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		m, err := NewManager(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = m.Close() }()
		m.SetDisableReadChecksum(true)
		m.SetGroupedFrameCacheEntries(16)
		f := m.files[fileID]
		f.remapToFileSize()

		// Pre-seed an exact 64 KiB (no-slack) scratch buffer. With
		// decodeScratchCapForFrame, copyValueToDst must reject it and borrow a
		// buffer carrying +zstdDecodeFastSlack.
		f.scratchMu.Lock()
		f.decodeScratch = make([]byte, 0, targetRaw)
		f.scratchMu.Unlock()

		dst := make([]byte, 0, smallLen)
		got, usedDst, err, ok := f.readViaMmapViewTo(ptrs[0], false, dst)
		if err != nil || !ok || !usedDst || !bytes.Equal(got, want[0]) {
			t.Fatalf("boundary copyValueToDst read failed: ok=%v used=%v err=%v", ok, usedDst, err)
		}
		if _, _, entries, _ := f.groupedFrameCacheStats(); entries != 1 {
			t.Fatalf("expected 1 grouped cache entry for copyValueToDst, got %d", entries)
		}
		// Verify the cached raw buffer carries +zstdDecodeFastSlack capacity.
		cache := f.groupedFrameCache.Load()
		var cachedCap int
		for si := range cache.shards {
			shard := &cache.shards[si]
			shard.mu.Lock()
			for i := range shard.slots {
				slot := &shard.slots[i]
				slot.mu.RLock()
				if slot.valid && cap(slot.raw) > cachedCap {
					cachedCap = cap(slot.raw)
				}
				slot.mu.RUnlock()
			}
			shard.mu.Unlock()
		}
		if wantMinCap := targetRaw + zstdDecodeFastSlack; cachedCap < wantMinCap {
			t.Fatalf("copyValueToDst cached raw cap=%d, want >= %d (missing zstdDecodeFastSlack)", cachedCap, wantMinCap)
		}
	})
}

func BenchmarkReadViaMmapViewTo_NilDstGroupedZSTD(b *testing.B) {
	if runtime.GOOS == "windows" {
		b.Skip("mmap not supported on windows")
	}

	dir := b.TempDir()
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		b.Fatalf("encode file id: %v", err)
	}
	path := filepath.Join(dir, "value-l0-000001.log")

	writer, err := NewWriter(path, fileID)
	if err != nil {
		b.Fatalf("new writer: %v", err)
	}
	writer.SetBlockCompression(BlockCodecZSTD, true)

	const (
		frames   = 64
		smallLen = 512
		largeLen = 4352 // 512 + 15*4352 = 65792 B (> 64 KiB raw frame)
	)
	small := make([]byte, smallLen)
	copy(small, "bench-small-rec:")
	for i := 16; i < len(small); i++ {
		small[i] = byte('A' + (i % 23))
	}
	ptrs := make([]page.ValuePtr, 0, frames)
	for i := 0; i < frames; i++ {
		fp, _ := appendGroupedZSTDFrameForNilDstTestTB(b, writer, i, small, largeLen)
		ptrs = append(ptrs, fp[0])
	}
	if err := writer.Close(); err != nil {
		b.Fatalf("close: %v", err)
	}

	m, err := NewManager(dir)
	if err != nil {
		b.Fatalf("new manager: %v", err)
	}
	b.Cleanup(func() { _ = m.Close() })
	m.SetDisableReadChecksum(true)
	m.SetGroupedFrameCacheEntries(frames)
	f := m.files[fileID]
	f.remapToFileSize()

	rng := rand.New(rand.NewSource(1))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ptr := ptrs[rng.Intn(len(ptrs))]
		out, used, readErr, ok := f.readViaMmapViewTo(ptr, false, nil)
		if readErr != nil || !ok {
			b.Fatalf("read failed: ok=%v err=%v", ok, readErr)
		}
		if used {
			b.Fatalf("expected usedDst=false with nil dst")
		}
		if len(out) != smallLen {
			b.Fatalf("unexpected value len=%d want %d", len(out), smallLen)
		}
	}
	b.StopTimer()
	if _, _, entries, _ := f.groupedFrameCacheStats(); entries != 0 {
		b.Fatalf("expected 0 grouped cache entries for nil dst, got %d", entries)
	}
}
