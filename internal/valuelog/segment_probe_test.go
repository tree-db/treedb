package valuelog

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"testing"

	"github.com/tree-db/compress/zstd"
	"treedb.dev/engine/page"
)

func writeMultiFrameTestSegment(t *testing.T, codec BlockCodec, zstdLevel zstd.EncoderLevel, compress bool, frames [][][]byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := NewWriterWithSink(&buf, page.ValueLogFileID(1))
	w.SetBlockCompression(codec, compress)
	if zstdLevel != 0 {
		w.SetBlockZSTDLevel(zstdLevel)
	}
	w.SetEncodeSampleStride(0)
	rid := uint64(1)
	for _, values := range frames {
		recs := make([]Record, len(values))
		for i, v := range values {
			recs[i] = Record{RID: rid, Value: v}
			rid++
		}
		dst := make([]page.ValuePtr, len(recs))
		if _, _, err := w.AppendFrameWithStatsInto(0, nil, recs, dst); err != nil {
			t.Fatalf("AppendFrameWithStatsInto: %v", err)
		}
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	return buf.Bytes()
}

func TestProbeSegmentForPromotionContext_MinLZCompressibleAndIncompressible(t *testing.T) {
	// 1. Compressible structured JSON written in MinLZ: ZSTD@Default should beat MinLZ substantially.
	var frames [][][]byte
	for f := 0; f < 20; f++ {
		vals := make([][]byte, 8)
		for i := range vals {
			vals[i] = []byte(fmt.Sprintf(
				`{"tenant":"acme-prod","frame":%d,"record":%d,"event":"order_created","currency":"USD","status":"confirmed","items":[{"sku":"WIDGET-%03d","qty":%d,"price":1999},{"sku":"GADGET-%03d","qty":2,"price":4999}]}`,
				f, i, (f*8+i)%17, i+1, (f+i)%11,
			))
		}
		frames = append(frames, vals)
	}
	seg := writeMultiFrameTestSegment(t, BlockCodecMinLZ, zstd.SpeedFastest, true, frames)
	res, err := ProbeSegmentForPromotionContext(context.Background(), bytes.NewReader(seg), int64(len(seg)), BlockCodecZSTD, zstd.SpeedDefault, 12, 192<<10)
	if err != nil {
		t.Fatalf("ProbeSegmentForPromotionContext(compressible): %v", err)
	}
	if !res.Complete {
		t.Fatalf("expected Complete=true")
	}
	if res.SampledFrames == 0 || res.SampledFrames > 12 {
		t.Fatalf("SampledFrames=%d want 1..12", res.SampledFrames)
	}
	if res.CurrentCodec != BlockCodecMinLZ {
		t.Fatalf("CurrentCodec=%v want BlockCodecMinLZ", res.CurrentCodec)
	}
	if res.CurrentStoredBytes != res.MinLZBytes {
		t.Fatalf("CurrentStoredBytes=%d want MinLZBytes=%d", res.CurrentStoredBytes, res.MinLZBytes)
	}
	if res.CandidateStoredBytes >= res.CurrentStoredBytes {
		t.Fatalf("expected ZSTD@Default (%d) < MinLZ (%d) on structured JSON", res.CandidateStoredBytes, res.CurrentStoredBytes)
	}
	if res.AvgRecordBytes <= 0 {
		t.Fatalf("expected AvgRecordBytes > 0, got %d", res.AvgRecordBytes)
	}

	// 2. High-entropy incompressible segment: neither MinLZ nor ZSTD beats raw.
	rng := rand.New(rand.NewSource(42))
	var randFrames [][][]byte
	for f := 0; f < 6; f++ {
		vals := make([][]byte, 4)
		for i := range vals {
			b := make([]byte, 2048)
			_, _ = rng.Read(b)
			vals[i] = b
		}
		randFrames = append(randFrames, vals)
	}
	randSeg := writeMultiFrameTestSegment(t, BlockCodecMinLZ, zstd.SpeedFastest, true, randFrames)
	randRes, err := ProbeSegmentForPromotionContext(context.Background(), bytes.NewReader(randSeg), int64(len(randSeg)), BlockCodecZSTD, zstd.SpeedDefault, 12, 192<<10)
	if err != nil {
		t.Fatalf("ProbeSegmentForPromotionContext(incompressible): %v", err)
	}
	if !randRes.Complete || randRes.SampledFrames == 0 {
		t.Fatalf("expected Complete=true and SampledFrames>0, got %+v", randRes)
	}
	if randRes.MinLZBytes < int64(float64(randRes.RawBytes)*0.95) {
		t.Fatalf("random data unexpectedly compressed with MinLZ: %d / %d", randRes.MinLZBytes, randRes.RawBytes)
	}
	if randRes.CandidateStoredBytes < int64(float64(randRes.RawBytes)*0.95) {
		t.Fatalf("random data unexpectedly compressed with ZSTD: %d / %d", randRes.CandidateStoredBytes, randRes.RawBytes)
	}
}

func TestProbeSegmentForPromotionContext_CancelAndIOError(t *testing.T) {
	seg := writeMultiFrameTestSegment(t, BlockCodecMinLZ, zstd.SpeedFastest, true, [][][]byte{
		{bytes.Repeat([]byte("probe-cancel-test-"), 64)},
	})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	res, err := ProbeSegmentForPromotionContext(ctx, bytes.NewReader(seg), int64(len(seg)), BlockCodecZSTD, zstd.SpeedDefault, 12, 192<<10)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled probe err=%v, want context.Canceled", err)
	}
	if res.Complete {
		t.Fatalf("canceled probe must report Complete=false")
	}

	errBoom := errors.New("boom read error")
	errReader := &errReaderAt{err: errBoom}
	res2, err2 := ProbeSegmentForPromotionContext(context.Background(), errReader, int64(len(seg)), BlockCodecZSTD, zstd.SpeedDefault, 12, 192<<10)
	if !errors.Is(err2, errBoom) {
		t.Fatalf("io error probe err=%v, want %v", err2, errBoom)
	}
	if res2.Complete {
		t.Fatalf("io error probe must report Complete=false")
	}
}

type errReaderAt struct {
	err error
}

func (e *errReaderAt) ReadAt([]byte, int64) (int, error) {
	return 0, e.err
}

func TestSampleSegmentPayloadsContext(t *testing.T) {
	var frames [][][]byte
	for f := 0; f < 16; f++ {
		vals := make([][]byte, 4)
		for i := range vals {
			vals[i] = bytes.Repeat([]byte(fmt.Sprintf("sample-f%02d-i%02d-", f, i)), 16)
		}
		frames = append(frames, vals)
	}
	seg := writeMultiFrameTestSegment(t, BlockCodecMinLZ, zstd.SpeedFastest, true, frames)
	samples, err := SampleSegmentPayloadsContext(context.Background(), bytes.NewReader(seg), int64(len(seg)), 16, 64<<10)
	if err != nil {
		t.Fatalf("SampleSegmentPayloadsContext: %v", err)
	}
	if len(samples) == 0 || len(samples) > 16 {
		t.Fatalf("len(samples)=%d want 1..16", len(samples))
	}
}

func TestFileCachedSealedPromotion_EpochAndConcurrency(t *testing.T) {
	var nilFile *File
	if v, ok := nilFile.CachedSealedPromotion(0x123); ok || v != SealedPromotionUnknown {
		t.Fatalf("nil File.CachedSealedPromotion = (%v, %v), want (Unknown, false)", v, ok)
	}

	f := &File{}
	f.currentWritable.Store(true)
	if f.SetCachedSealedPromotion(0x123, SealedPromotionKeepMinLZ) {
		t.Fatal("writable file must not latch promotion verdict")
	}
	if v, ok := f.CachedSealedPromotion(0x123); ok || v != SealedPromotionUnknown {
		t.Fatalf("writable file CachedSealedPromotion = (%v, %v), want (Unknown, false)", v, ok)
	}

	// Seal file.
	f.bumpSealedCodecEpoch()
	f.currentWritable.Store(false)
	epoch, sealed := f.SealedCodecEpoch()
	if !sealed {
		t.Fatal("expected sealed=true")
	}

	const keyWarm uint16 = 0x0512
	const keyCold uint16 = 0x0394
	if !f.SetCachedSealedPromotionIfEpoch(epoch, keyWarm, SealedPromotionKeepMinLZ) {
		t.Fatal("expected SetCachedSealedPromotionIfEpoch to succeed")
	}
	if v, ok := f.CachedSealedPromotion(keyWarm); !ok || v != SealedPromotionKeepMinLZ {
		t.Fatalf("CachedSealedPromotion(keyWarm) = (%v, %v), want (KeepMinLZ, true)", v, ok)
	}
	if v, ok := f.CachedSealedPromotion(keyCold); ok || v != SealedPromotionUnknown {
		t.Fatalf("CachedSealedPromotion(keyCold) = (%v, %v), want (Unknown, false)", v, ok)
	}

	// Stale epoch must be rejected.
	if f.SetCachedSealedPromotionIfEpoch(epoch-1, keyCold, SealedPromotionUpgrade) {
		t.Fatal("stale epoch latch must fail")
	}

	// Promote + demote bumps epoch and clears cached verdict.
	f.currentWritable.Store(true)
	f.bumpSealedCodecEpoch()
	f.bumpSealedCodecEpoch()
	f.currentWritable.Store(false)
	if v, ok := f.CachedSealedPromotion(keyWarm); ok || v != SealedPromotionUnknown {
		t.Fatalf("post-epoch-bump CachedSealedPromotion = (%v, %v), want (Unknown, false)", v, ok)
	}

	// Race test concurrent reads, latches, and epoch transitions.
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				if ep, ok := f.SealedCodecEpoch(); ok {
					f.SetCachedSealedPromotionIfEpoch(ep, keyWarm, SealedPromotionKeepMinLZ)
				}
				_, _ = f.CachedSealedPromotion(keyWarm)
				if id == 0 && i%10 == 0 {
					f.currentWritable.Store(true)
					f.bumpSealedCodecEpoch()
					f.bumpSealedCodecEpoch()
					f.currentWritable.Store(false)
				}
			}
		}(g)
	}
	wg.Wait()
}
