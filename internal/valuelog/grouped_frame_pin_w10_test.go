package valuelog

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"treedb.dev/engine/page"
	templ "treedb.dev/internal/template"
)

func setupMultiFramePinFixture(t *testing.T, frames, k int, cacheEntries int) (*Manager, *File, [][]page.ValuePtr, [][][]byte, COWReadLimits) {
	t.Helper()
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
	w.SetBlockCompression(BlockCodecLZ4, true)
	allPtrs := make([][]page.ValuePtr, frames)
	allWant := make([][][]byte, frames)
	rid := uint64(1)
	for fIdx := 0; fIdx < frames; fIdx++ {
		recs := make([]Record, k)
		want := make([][]byte, k)
		for i := 0; i < k; i++ {
			val := bytes.Repeat([]byte(fmt.Sprintf("w10-frame%02d-rec%03d|", fIdx, i)), 16)
			want[i] = val
			recs[i] = Record{RID: rid, Value: val}
			rid++
		}
		ptrs, err := w.AppendFrame(0, nil, recs)
		if err != nil {
			_ = w.Close()
			t.Fatal(err)
		}
		allPtrs[fIdx] = ptrs
		allWant[fIdx] = want
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	m, err := NewManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	m.SetGroupedFrameCacheEntries(cacheEntries)
	if cacheEntries > 0 {
		m.SetGroupedFrameCacheMaxBytes(8 << 20)
	}
	f := m.files[fileID]
	if f == nil {
		t.Fatal("missing registered value-log file")
	}
	limits := COWReadLimits{MaxRecordBytes: 1 << 20, MaxRawBytes: 1 << 20, MaxValueBytes: 1 << 20}
	return m, f, allPtrs, allWant, limits
}

func decodeAndPinFrame(t *testing.T, f *File, ptr page.ValuePtr, limits COWReadLimits, pin *VerifiedCOWGroupedFramePin) ([]byte, bool) {
	t.Helper()
	shape, recordInput, fromMmap, err := f.InspectCOWRecordInto(ptr, limits, nil)
	if err != nil {
		t.Fatalf("InspectCOWRecordInto: %v", err)
	}
	dec, err := NewCOWBlockDecoder(shape.Codec, shape.RawBytes, shape.PayloadBytes(), func(COWDecoderAllocationSizes) error { return nil })
	if err != nil {
		t.Fatalf("NewCOWBlockDecoder: %v", err)
	}
	defer dec.Close()
	payloadScratch := make([]byte, shape.PayloadBytes())
	rawScratch := make([]byte, 0, shape.RawBytes)
	val, ok, err := f.ReadCOWGroupedFrameFromInputAndPin(ptr, shape, recordInput, fromMmap, payloadScratch, rawScratch, dec.Decode, nil, pin)
	if err != nil {
		t.Fatalf("ReadCOWGroupedFrameFromInputAndPin: %v", err)
	}
	return val, ok
}

func TestVerifiedCOWGroupedFramePin_ReuseFrameTransitionsAndClear(t *testing.T) {
	const (
		numFrames = 4
		frameK    = 16
	)
	_, f, allPtrs, allWant, limits := setupMultiFramePinFixture(t, numFrames, frameK, 64)

	// Populate cache via ReadCOWGroupedFrameFromInputAndPin for frame 0, then verify
	// all remaining records in frame 0 resolve directly from the local pin with
	// ZERO additional groupedFrameCache hits.
	var pin VerifiedCOWGroupedFramePin
	defer pin.Release()

	val0, ok := decodeAndPinFrame(t, f, allPtrs[0][0], limits, &pin)
	if !ok || !bytes.Equal(val0, allWant[0][0]) {
		t.Fatalf("frame 0 rec 0 decode+pin mismatch: ok=%v", ok)
	}
	cache := f.groupedFrameCache.Load()
	if cache == nil {
		t.Fatal("expected groupedFrameCache to be initialized")
	}
	hitsBefore := cache.totalHits()
	for i := 1; i < frameK; i++ {
		if !pin.Match(allPtrs[0][i]) {
			t.Fatalf("frame 0 rec %d expected pin.Match=true", i)
		}
		got, matched, hit := f.PinVerifiedCOWGroupedFrameCached(allPtrs[0][i], limits, nil, &pin)
		if !matched || !hit || !bytes.Equal(got, allWant[0][i]) {
			t.Fatalf("frame 0 rec %d mismatch: matched=%v hit=%v", i, matched, hit)
		}
		if cap(got) != len(got) {
			t.Fatalf("frame 0 rec %d cap=%d want len=%d", i, cap(got), len(got))
		}
	}
	if gotHits := cache.totalHits(); gotHits != hitsBefore {
		t.Fatalf("expected 0 cache lookups on pinned same-frame records, got %d", gotHits-hitsBefore)
	}

	// Populate remaining frames and verify transitions across frames release old
	// pins cleanly even when cache.clear() runs while a pin is held.
	for fIdx := 1; fIdx < numFrames; fIdx++ {
		val, ok := decodeAndPinFrame(t, f, allPtrs[fIdx][0], limits, &pin)
		if !ok || !bytes.Equal(val, allWant[fIdx][0]) {
			t.Fatalf("frame %d rec 0 mismatch: ok=%v", fIdx, ok)
		}
		for i := 1; i < frameK; i++ {
			got, ok := pin.Value(allPtrs[fIdx][i], limits, nil)
			if !ok || !bytes.Equal(got, allWant[fIdx][i]) {
				t.Fatalf("frame %d rec %d pin.Value mismatch: ok=%v", fIdx, i, ok)
			}
		}
	}

	// Clear cache while pin holds the last frame; bytes must remain valid until Release().
	cache.clear()
	if cache.retained() == 0 {
		t.Fatal("expected cache.retained() > 0 while cursor pin holds evicted buffer")
	}
	for i := 0; i < frameK; i++ {
		got, ok := pin.Value(allPtrs[numFrames-1][i], limits, nil)
		if !ok || !bytes.Equal(got, allWant[numFrames-1][i]) {
			t.Fatalf("post-clear pinned rec %d mismatch: ok=%v", i, ok)
		}
	}
	pin.Release()
	pin.Release() // idempotent
	if got := cache.retained(); got != 0 {
		t.Fatalf("expected cache.retained() == 0 after Release(), got %d", got)
	}
}

func TestVerifiedCOWGroupedFramePin_DetachedWhenCacheDisabled(t *testing.T) {
	const (
		numFrames = 3
		frameK    = 16
	)
	// Disable groupedFrameCache (entries=0): ReadCOWGroupedFrameFromInputAndPin
	// should still attach a cursor-local detached buffer so Records 1..K-1 never
	// re-decompress.
	_, f, allPtrs, allWant, limits := setupMultiFramePinFixture(t, numFrames, frameK, 0)

	var pin VerifiedCOWGroupedFramePin
	defer pin.Release()

	for fIdx := 0; fIdx < numFrames; fIdx++ {
		val, ok := decodeAndPinFrame(t, f, allPtrs[fIdx][0], limits, &pin)
		if !ok || !bytes.Equal(val, allWant[fIdx][0]) {
			t.Fatalf("detached frame %d rec 0 mismatch: ok=%v", fIdx, ok)
		}
		if pin.buf != nil || pin.detachedRaw == nil {
			t.Fatalf("frame %d expected detached pin (buf=%v detachedRawLen=%d)", fIdx, pin.buf, len(pin.detachedRaw))
		}
		for i := 1; i < frameK; i++ {
			got, ok := pin.Value(allPtrs[fIdx][i], limits, nil)
			if !ok || !bytes.Equal(got, allWant[fIdx][i]) {
				t.Fatalf("detached frame %d rec %d mismatch: ok=%v", fIdx, i, ok)
			}
		}
	}
	pin.Release()
	if pin.valid || pin.detachedRaw != nil {
		t.Fatal("expected detached pin to be cleared on Release()")
	}
}

func TestVerifiedCOWGroupedFramePin_TemplateAndCompactLeafFallback(t *testing.T) {
	_, f, ptrs, _, limits := setupBorrowed7444GroupedFile(t, 4)
	shape0, err := f.InspectCOWRecord(ptrs[0], limits)
	if err != nil {
		t.Fatalf("InspectCOWRecord: %v", err)
	}

	templPayload, err := templ.EncodePayload(7, [][]byte{[]byte("gap")})
	if err != nil {
		t.Fatal(err)
	}
	var templOffsets [MaxFrameK + 1]uint32
	templOffsets[0] = 0
	templOffsets[1] = uint32(len(templPayload))
	templShape := shape0
	templShape.frame.K = 1
	templShape.RawBytes = uint64(len(templPayload))
	templShape.ValueBytes = uint64(len(templPayload))
	if !f.groupedFrameCacheStoreCOWVerified(int64(ptrs[0].Offset-4), templShape, templOffsets, append([]byte(nil), templPayload...), false) {
		t.Fatal("template COW store failed")
	}

	var pin VerifiedCOWGroupedFramePin
	defer pin.Release()
	if _, matched, hit := f.PinVerifiedCOWGroupedFrameCached(ptrs[0], limits, nil, &pin); !matched || hit || pin.valid {
		t.Fatalf("template payload: matched=%v hit=%v valid=%v want matched=true hit=false valid=false", matched, hit, pin.valid)
	}

	compactLeaf := make([]byte, compactLeafPagePayloadHeaderSize+16)
	copy(compactLeaf, compactLeafPagePayloadMagic[:])
	binary.LittleEndian.PutUint16(compactLeaf[len(compactLeafPagePayloadMagic):], 8)
	binary.LittleEndian.PutUint16(compactLeaf[len(compactLeafPagePayloadMagic)+2:], 8)
	var compactOffsets [MaxFrameK + 1]uint32
	compactOffsets[0] = 0
	compactOffsets[1] = uint32(len(compactLeaf))
	compactShape := shape0
	compactShape.frame.K = 1
	compactShape.RawBytes = uint64(len(compactLeaf))
	compactShape.ValueBytes = uint64(len(compactLeaf))
	if !f.groupedFrameCacheStoreCOWVerified(int64(ptrs[0].Offset-4), compactShape, compactOffsets, compactLeaf, false) {
		t.Fatal("compact-leaf COW store failed")
	}
	if _, matched, hit := f.PinVerifiedCOWGroupedFrameCached(ptrs[0], limits, nil, &pin); !matched || hit || pin.valid {
		t.Fatalf("compact-leaf payload: matched=%v hit=%v valid=%v want matched=true hit=false valid=false", matched, hit, pin.valid)
	}
}

func TestVerifiedCOWGroupedFramePin_ConcurrentClearAndRace(t *testing.T) {
	const (
		numFrames = 6
		frameK    = 16
	)
	_, f, allPtrs, allWant, limits := setupMultiFramePinFixture(t, numFrames, frameK, 16)

	var stop atomic.Bool
	var wg sync.WaitGroup
	errCh := make(chan error, 8)

	// 4 concurrent readers pinning, traversing frames, and decoding on miss.
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			var pin VerifiedCOWGroupedFramePin
			defer pin.Release()
			for iter := 0; iter < 12 && !stop.Load(); iter++ {
				for fIdx := 0; fIdx < numFrames; fIdx++ {
					ptrs := allPtrs[fIdx]
					want := allWant[fIdx]
					for i := 0; i < frameK; i++ {
						val, matched, hit := f.PinVerifiedCOWGroupedFrameCached(ptrs[i], limits, nil, &pin)
						if !matched {
							shape, recordInput, fromMmap, err := f.InspectCOWRecordInto(ptrs[i], limits, nil)
							if err != nil {
								errCh <- err
								return
							}
							dec, err := NewCOWBlockDecoder(shape.Codec, shape.RawBytes, shape.PayloadBytes(), func(COWDecoderAllocationSizes) error { return nil })
							if err != nil {
								errCh <- err
								return
							}
							payloadScratch := make([]byte, shape.PayloadBytes())
							rawScratch := make([]byte, 0, shape.RawBytes)
							val, hit, err = f.ReadCOWGroupedFrameFromInputAndPin(ptrs[i], shape, recordInput, fromMmap, payloadScratch, rawScratch, dec.Decode, nil, &pin)
							dec.Close()
							if err != nil {
								errCh <- err
								return
							}
						}
						if !hit || !bytes.Equal(val, want[i]) {
							errCh <- fmt.Errorf("worker %d frame %d rec %d mismatch hit=%v", worker, fIdx, i, hit)
							return
						}
					}
				}
			}
		}(r)
	}

	// Concurrent cache clearer.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 40 && !stop.Load(); i++ {
			if c := f.groupedFrameCache.Load(); c != nil {
				c.clear()
			}
		}
	}()

	wg.Wait()
	stop.Store(true)
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	if c := f.groupedFrameCache.Load(); c != nil {
		c.clear()
		if got := c.retained(); got != 0 {
			t.Fatalf("expected 0 retained bytes after all pins released and cache cleared, got %d", got)
		}
	}
}
