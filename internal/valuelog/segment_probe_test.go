package valuelog

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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

func TestProbeSegmentForPromotion_HeadBudgetDoesNotStarveMidAndTail(t *testing.T) {
	t.Run("four_64KiB_incompressible_head_frames_still_samples_compressible_mid_and_tail", func(t *testing.T) {
		rng := rand.New(rand.NewSource(4242))
		makeRand64K := func() []byte {
			b := make([]byte, 64<<10)
			_, _ = rng.Read(b)
			return b
		}
		makeCompressible64K := func(idx int) []byte {
			var b bytes.Buffer
			b.Grow(64 << 10)
			for j := 0; b.Len() < 64<<10; j++ {
				fmt.Fprintf(&b, `{"seg_idx":%d,"rec":%d,"region":"us-west-%d","event":"page_view","status":"ok","msg":"structured_compressible_mid_tail_payload"}`+"\n",
					idx, j, (idx+j)%5)
			}
			return b.Bytes()[:64<<10]
		}

		// 4 x 64 KiB (256 KiB) incompressible head + 8 x 64 KiB compressible mid/tail.
		var frames [][][]byte
		for i := 0; i < 4; i++ {
			frames = append(frames, [][]byte{makeRand64K()})
		}
		for i := 0; i < 8; i++ {
			frames = append(frames, [][]byte{makeCompressible64K(i)})
		}
		seg := writeMultiFrameTestSegment(t, BlockCodecMinLZ, 0, true, frames)

		res, err := ProbeSegmentForPromotionContext(
			context.Background(),
			bytes.NewReader(seg),
			int64(len(seg)),
			BlockCodecZSTD,
			zstd.SpeedDefault,
			DefaultPromotionProbeMaxFrames,
			DefaultPromotionProbeMaxRawBytes,
		)
		if err != nil {
			t.Fatalf("ProbeSegmentForPromotionContext: %v", err)
		}
		if !res.Complete {
			t.Fatalf("expected Complete=true, got %+v", res)
		}
		if res.SampledFrames < 3 {
			t.Fatalf("expected all 3 regions (head/mid/tail) sampled, got SampledFrames=%d res=%+v", res.SampledFrames, res)
		}
		// Head contributes 64 KiB incompressible (~64 KiB), while mid + tail
		// contribute 128 KiB highly compressible (~<15 KiB), so combined
		// candidate bytes must be far below 70% of raw bytes.
		if float64(res.CandidateStoredBytes) >= float64(res.RawBytes)*0.70 {
			t.Fatalf("expected mid/tail compressible frames to be sampled despite 256 KiB incompressible head: cand=%d raw=%d frames=%d",
				res.CandidateStoredBytes, res.RawBytes, res.SampledFrames)
		}
	})

	t.Run("single_256KiB_incompressible_head_frame_still_samples_mid_and_tail", func(t *testing.T) {
		rng := rand.New(rand.NewSource(9898))
		head256K := make([]byte, 256<<10)
		_, _ = rng.Read(head256K)

		makeCompressible32K := func(idx int) []byte {
			var b bytes.Buffer
			b.Grow(32 << 10)
			for j := 0; b.Len() < 32<<10; j++ {
				fmt.Fprintf(&b, `{"idx":%d,"seq":%d,"tier":"cold","payload":"repeated_json_fields_for_mid_tail_probe"}`+"\n", idx, j)
			}
			return b.Bytes()[:32<<10]
		}

		frames := [][][]byte{{head256K}}
		for i := 0; i < 14; i++ {
			frames = append(frames, [][]byte{makeCompressible32K(i)})
		}
		seg := writeMultiFrameTestSegment(t, BlockCodecMinLZ, 0, true, frames)

		res, err := ProbeSegmentForPromotionContext(
			context.Background(),
			bytes.NewReader(seg),
			int64(len(seg)),
			BlockCodecZSTD,
			zstd.SpeedDefault,
			DefaultPromotionProbeMaxFrames,
			DefaultPromotionProbeMaxRawBytes,
		)
		if err != nil {
			t.Fatalf("ProbeSegmentForPromotionContext: %v", err)
		}
		if res.SampledFrames < 3 {
			t.Fatalf("expected >=3 sampled frames across head/mid/tail, got %d (%+v)", res.SampledFrames, res)
		}
		// 256 KiB incompressible head + >= 128 KiB compressible mid/tail => raw >= 384 KiB,
		// candidate stored <= ~275 KiB (< 80% of raw).
		if res.RawBytes < 320<<10 {
			t.Fatalf("expected mid+tail bytes beyond 256 KiB head, got RawBytes=%d", res.RawBytes)
		}
		if float64(res.CandidateStoredBytes) >= float64(res.RawBytes)*0.85 {
			t.Fatalf("expected compressible mid/tail to lower ratio below 0.85, got cand=%d raw=%d", res.CandidateStoredBytes, res.RawBytes)
		}
	})
}

type probeCountingReaderAt struct {
	r     io.ReaderAt
	calls atomic.Int64
}

func (c *probeCountingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	c.calls.Add(1)
	return c.r.ReadAt(p, off)
}

func TestProbeSegmentForPromotion_BufferedCoalescedReads(t *testing.T) {
	const numFrames = 160
	frames := make([][][]byte, numFrames)
	for i := 0; i < numFrames; i++ {
		var b bytes.Buffer
		b.Grow(2048)
		for j := 0; b.Len() < 2048; j++ {
			fmt.Fprintf(&b, `{"frame":%d,"seq":%d,"region":"us-east-%d","payload":"coalesced_buffered_probe_scan_test"}`+"\n",
				i, j, (i+j)%5)
		}
		frames[i] = [][]byte{b.Bytes()[:2048]}
	}
	seg := writeMultiFrameTestSegment(t, BlockCodecMinLZ, 0, true, frames)

	cr := &probeCountingReaderAt{r: bytes.NewReader(seg)}
	res, err := ProbeSegmentForPromotionContext(
		context.Background(),
		cr,
		int64(len(seg)),
		BlockCodecZSTD,
		zstd.SpeedDefault,
		DefaultPromotionProbeMaxFrames,
		DefaultPromotionProbeMaxRawBytes,
	)
	if err != nil {
		t.Fatalf("ProbeSegmentForPromotionContext: %v", err)
	}
	if !res.Complete || res.SampledFrames == 0 {
		t.Fatalf("expected complete non-empty probe, got %+v", res)
	}
	probeCalls := cr.calls.Load()
	// Unbuffered scanning would perform >= 2*numFrames (320+) ReadAt calls.
	if probeCalls > 16 {
		t.Fatalf("expected coalesced buffered reads (<=16 ReadAt calls for %d frames, seg=%dB), got %d calls",
			numFrames, len(seg), probeCalls)
	}

	crHoldout := &probeCountingReaderAt{r: bytes.NewReader(seg)}
	samples, err := SampleSegmentPayloadsContext(
		context.Background(),
		crHoldout,
		int64(len(seg)),
		24,
		DefaultPromotionProbeMaxRawBytes,
	)
	if err != nil {
		t.Fatalf("SampleSegmentPayloadsContext: %v", err)
	}
	if len(samples) == 0 {
		t.Fatalf("expected non-empty holdout samples")
	}
	holdoutCalls := crHoldout.calls.Load()
	if holdoutCalls > 16 {
		t.Fatalf("expected coalesced buffered holdout reads (<=16 ReadAt calls for %d frames), got %d calls",
			numFrames, holdoutCalls)
	}

	// Verify SealedPromotionNoSamples caches, loads, and invalidates across epochs.
	f := &File{}
	if !f.SetCachedSealedPromotion(0x123, SealedPromotionNoSamples) {
		t.Fatalf("expected SetCachedSealedPromotion(SealedPromotionNoSamples) to succeed")
	}
	if got, ok := f.CachedSealedPromotion(0x123); !ok || got != SealedPromotionNoSamples {
		t.Fatalf("CachedSealedPromotion = (%v, %v), want (%v, true)", got, ok, SealedPromotionNoSamples)
	}
	f.bumpSealedCodecEpoch()
	if got, ok := f.CachedSealedPromotion(0x123); ok || got != SealedPromotionUnknown {
		t.Fatalf("expected epoch bump to invalidate SealedPromotionNoSamples, got (%v, %v)", got, ok)
	}
}

func TestProbeSegmentWithOptions_DictSourceAndMeasuredTimings(t *testing.T) {
	dict := makeRawLZ4HistoryDict(32 << 10)
	dictID := testDictIDFor(dict)

	var buf bytes.Buffer
	w := NewWriterWithSink(&buf, page.ValueLogFileID(1))
	w.SetDictCodec(BlockCodecLZ4)
	w.SetEncodeSampleStride(0)
	rid := uint64(1)
	for f := 0; f < 10; f++ {
		recs := make([]Record, 8)
		for i := range recs {
			recs[i] = Record{
				RID: rid,
				Value: []byte(fmt.Sprintf(
					`{"tenant":"acme-corp","region":"us-east-1","service":"billing","event":"invoice_paid","currency":"USD","status":"settled","tier":"enterprise","frame":%d,"seq":%d}`,
					f, i,
				)),
			}
			rid++
		}
		dst := make([]page.ValuePtr, len(recs))
		if _, _, err := w.AppendFrameWithStatsInto(dictID, dict, recs, dst); err != nil {
			t.Fatalf("AppendFrameWithStatsInto: %v", err)
		}
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	seg := buf.Bytes()

	// Legacy wrapper without DictLookup still skips dict frames.
	legacy, err := ProbeSegmentForPromotionContext(context.Background(), bytes.NewReader(seg), int64(len(seg)), BlockCodecZSTD, zstd.SpeedDefault, 12, 192<<10)
	if err != nil {
		t.Fatalf("ProbeSegmentForPromotionContext(dict): %v", err)
	}
	if legacy.SampledFrames != 0 || legacy.DictFramesSkipped == 0 {
		t.Fatalf("expected legacy probe to skip dict frames, got SampledFrames=%d DictFramesSkipped=%d", legacy.SampledFrames, legacy.DictFramesSkipped)
	}

	// Deterministic synthetic clock advancing 1000ns per call.
	var tick int64
	baseTime := time.Unix(1700000000, 0)
	fakeClock := func() time.Time {
		tick += 1000
		return baseTime.Add(time.Duration(tick))
	}

	res, err := ProbeSegmentWithOptionsContext(context.Background(), bytes.NewReader(seg), int64(len(seg)), PromotionProbeOptions{
		MaxSampleFrames:       12,
		MaxSampleRawBytes:     192 << 10,
		TargetRegroupRawBytes: 4096,
		MaxRegroupK:           16,
		DictLookup: func(id uint64) ([]byte, error) {
			if id == dictID {
				return dict, nil
			}
			return nil, ErrMissingDict
		},
		Candidates: []PromotionProbeCandidate{
			{Codec: BlockCodecMinLZ},
			{Codec: BlockCodecLZ4, DictID: dictID, Dict: dict},
			{Codec: BlockCodecZSTD, ZSTDLevel: zstd.SpeedDefault},
		},
		Clock: fakeClock,
	})
	if err != nil {
		t.Fatalf("ProbeSegmentWithOptionsContext(dict): %v", err)
	}
	if !res.Complete {
		t.Fatalf("expected Complete=true")
	}
	if res.SampledFrames == 0 || res.DictFramesSkipped != 0 {
		t.Fatalf("expected dict frames decoded, got SampledFrames=%d DictFramesSkipped=%d", res.SampledFrames, res.DictFramesSkipped)
	}
	if res.CurrentCodec != BlockCodecLZ4 {
		t.Fatalf("CurrentCodec=%v want BlockCodecLZ4", res.CurrentCodec)
	}
	if len(res.Candidates) != 3 {
		t.Fatalf("len(Candidates)=%d want 3", len(res.Candidates))
	}
	for i, c := range res.Candidates {
		if c.TrialCount == 0 || c.ErrorCount != 0 {
			t.Fatalf("candidate[%d] (%v) TrialCount=%d ErrorCount=%d", i, c.Codec, c.TrialCount, c.ErrorCount)
		}
		if c.EncodeNs <= 0 || c.DecodeNs <= 0 {
			t.Fatalf("candidate[%d] (%v) expected positive EncodeNs/DecodeNs, got enc=%d dec=%d", i, c.Codec, c.EncodeNs, c.DecodeNs)
		}
		if c.StoredBytes <= 0 {
			t.Fatalf("candidate[%d] (%v) expected positive StoredBytes, got %d", i, c.Codec, c.StoredBytes)
		}
	}
	if res.MinLZEncodeNs <= 0 || res.MinLZDecodeNs <= 0 {
		t.Fatalf("expected positive MinLZEncodeNs/MinLZDecodeNs, got enc=%d dec=%d", res.MinLZEncodeNs, res.MinLZDecodeNs)
	}
}

func TestProbeSegmentWithOptions_SkipBreaksContiguityAndMaxRegroupKSplits(t *testing.T) {
	dictA := makeRawLZ4HistoryDict(32 << 10)
	dictAID := testDictIDFor(dictA)
	dictB := append([]byte(nil), dictA...)
	dictB[4] = 'B'
	dictBID := testDictIDFor(dictB)

	var buf bytes.Buffer
	w := NewWriterWithSink(&buf, page.ValueLogFileID(1))
	w.SetDictCodec(BlockCodecLZ4)
	w.SetEncodeSampleStride(0)

	makeRecs := func(baseRID uint64, count int) []Record {
		recs := make([]Record, count)
		for i := range recs {
			recs[i] = Record{
				RID: baseRID + uint64(i),
				Value: []byte(fmt.Sprintf(
					`{"tenant":"acme-corp","region":"us-east-1","service":"billing","event":"invoice_paid","currency":"USD","status":"settled","tier":"enterprise","rid":%d}`,
					baseRID+uint64(i),
				)),
			}
		}
		return recs
	}

	// Frame 0 (dictA, K=2), Frame 1 (dictB - missing), Frame 2 (dictA, K=2).
	dst := make([]page.ValuePtr, 2)
	if _, _, err := w.AppendFrameWithStatsInto(dictAID, dictA, makeRecs(1, 2), dst); err != nil {
		t.Fatal(err)
	}
	if _, _, err := w.AppendFrameWithStatsInto(dictBID, dictB, makeRecs(10, 2), dst); err != nil {
		t.Fatal(err)
	}
	if _, _, err := w.AppendFrameWithStatsInto(dictAID, dictA, makeRecs(20, 2), dst); err != nil {
		t.Fatal(err)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	seg := buf.Bytes()

	res, err := ProbeSegmentWithOptionsContext(context.Background(), bytes.NewReader(seg), int64(len(seg)), PromotionProbeOptions{
		MaxSampleFrames:       12,
		MaxSampleRawBytes:     192 << 10,
		TargetRegroupRawBytes: 128 << 10,
		MaxRegroupK:           16,
		DictLookup: func(id uint64) ([]byte, error) {
			if id == dictAID {
				return dictA, nil
			}
			return nil, ErrMissingDict
		},
		Candidates: []PromotionProbeCandidate{{Codec: BlockCodecMinLZ}},
	})
	if err != nil {
		t.Fatalf("ProbeSegmentWithOptionsContext(gap): %v", err)
	}
	if res.SampledFrames != 2 || res.DictFramesSkipped != 1 {
		t.Fatalf("got SampledFrames=%d DictFramesSkipped=%d want 2, 1", res.SampledFrames, res.DictFramesSkipped)
	}
	if res.Candidates[0].TrialCount != 2 {
		t.Fatalf("expected skipped frame to break contiguity into 2 trials, got TrialCount=%d", res.Candidates[0].TrialCount)
	}

	// Single source frame with K=6 and MaxRegroupK=2 must split into 3 trials.
	var bigBuf bytes.Buffer
	bw := NewWriterWithSink(&bigBuf, page.ValueLogFileID(2))
	bw.SetBlockCompression(BlockCodecMinLZ, true)
	bw.SetEncodeSampleStride(0)
	bigRecs := makeRecs(100, 6)
	bigDst := make([]page.ValuePtr, 6)
	if _, _, err := bw.AppendFrameWithStatsInto(0, nil, bigRecs, bigDst); err != nil {
		t.Fatal(err)
	}
	if err := bw.Flush(); err != nil {
		t.Fatal(err)
	}
	bigSeg := bigBuf.Bytes()
	splitRes, err := ProbeSegmentWithOptionsContext(context.Background(), bytes.NewReader(bigSeg), int64(len(bigSeg)), PromotionProbeOptions{
		MaxSampleFrames:       12,
		MaxSampleRawBytes:     192 << 10,
		TargetRegroupRawBytes: 128 << 10,
		MaxRegroupK:           2,
		Candidates:            []PromotionProbeCandidate{{Codec: BlockCodecMinLZ}},
	})
	if err != nil {
		t.Fatalf("ProbeSegmentWithOptionsContext(split): %v", err)
	}
	if splitRes.Candidates[0].TrialCount != 3 || splitRes.Candidates[0].ErrorCount != 0 {
		t.Fatalf("expected 3 split trials with 0 errors, got %+v", splitRes.Candidates[0])
	}
}

func TestProbeSegmentWithOptions_DictZSTDSourceAndCandidateValidation(t *testing.T) {
	samples := make([][]byte, 16)
	for i := range samples {
		samples[i] = bytes.Repeat([]byte("probe-dict-zstd-source-and-trial-sample-"), 128)
		samples[i][0] = byte(i)
	}
	zstdDict, err := buildBenchDict(517, samples)
	if err != nil {
		t.Fatalf("buildBenchDict: %v", err)
	}
	dictID := testDictIDFor(zstdDict)

	// Invalid candidates must be rejected before running trials.
	if _, err := ProbeSegmentWithOptionsContext(context.Background(), bytes.NewReader(nil), 0, PromotionProbeOptions{
		Candidates: []PromotionProbeCandidate{{Codec: BlockCodecLZ4, DictID: dictID}},
	}); !errors.Is(err, ErrMissingDict) {
		t.Fatalf("missing dict candidate err=%v want ErrMissingDict", err)
	}
	if _, err := ProbeSegmentWithOptionsContext(context.Background(), bytes.NewReader(nil), 0, PromotionProbeOptions{
		Candidates: []PromotionProbeCandidate{{Codec: BlockCodecMinLZ, DictID: dictID, Dict: zstdDict}},
	}); err == nil {
		t.Fatalf("expected error for unsupported dict codec candidate")
	}

	// Dict-ZSTD frame as the FIRST sampled frame (cold decodeScratch).
	var buf bytes.Buffer
	w := NewWriterWithSink(&buf, page.ValueLogFileID(3))
	w.SetDictCodec(BlockCodecNone)
	w.SetEncodeSampleStride(0)
	recs := []Record{
		{RID: 1, Value: samples[0]},
		{RID: 2, Value: samples[1]},
	}
	dst := make([]page.ValuePtr, len(recs))
	if _, stats, err := w.AppendFrameWithStatsInto(dictID, zstdDict, recs, dst); err != nil {
		t.Fatalf("AppendFrameWithStatsInto(dict_zstd): %v", err)
	} else if !stats.Kept {
		t.Fatalf("expected dict_zstd frame kept, stats=%+v", stats)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	seg := buf.Bytes()

	res, err := ProbeSegmentWithOptionsContext(context.Background(), bytes.NewReader(seg), int64(len(seg)), PromotionProbeOptions{
		DictLookup: func(id uint64) ([]byte, error) {
			if id == dictID {
				return zstdDict, nil
			}
			return nil, ErrMissingDict
		},
		Candidates: []PromotionProbeCandidate{
			{Codec: BlockCodecZSTD, DictID: dictID, Dict: zstdDict},
		},
	})
	if err != nil {
		t.Fatalf("ProbeSegmentWithOptionsContext(dict_zstd): %v", err)
	}
	if res.SampledFrames != 1 || res.DictFramesSkipped != 0 {
		t.Fatalf("expected dict-ZSTD source decoded, got SampledFrames=%d DictFramesSkipped=%d", res.SampledFrames, res.DictFramesSkipped)
	}
	if res.Candidates[0].TrialCount != 1 || res.Candidates[0].ErrorCount != 0 {
		t.Fatalf("expected dict-ZSTD trial success, got %+v", res.Candidates[0])
	}
}

func TestProbeSegmentWithOptions_AllMinLZMultiCandidateTimesMinLZ(t *testing.T) {
	frames := [][][]byte{{bytes.Repeat([]byte("minlz-timed-incumbent-payload-"), 128)}}
	seg := writeMultiFrameTestSegment(t, BlockCodecMinLZ, zstd.SpeedFastest, true, frames)

	var tick atomic.Int64
	base := time.Unix(1_700_000_000, 0)
	fakeClock := func() time.Time {
		return base.Add(time.Duration(tick.Add(1)) * time.Microsecond)
	}

	res, err := ProbeSegmentWithOptionsContext(context.Background(), bytes.NewReader(seg), int64(len(seg)), PromotionProbeOptions{
		TargetCodec:     BlockCodecZSTD,
		TargetZSTDLevel: zstd.SpeedDefault,
		Clock:           fakeClock,
		Candidates: []PromotionProbeCandidate{
			{Codec: BlockCodecNone},
			{Codec: BlockCodecMinLZ},
			{Codec: BlockCodecZSTD, ZSTDLevel: zstd.SpeedDefault},
		},
	})
	if err != nil {
		t.Fatalf("ProbeSegmentWithOptionsContext: %v", err)
	}
	if res.CurrentCodec != BlockCodecMinLZ {
		t.Fatalf("CurrentCodec=%v want %v", res.CurrentCodec, BlockCodecMinLZ)
	}
	if res.MinLZBytes != res.CurrentStoredBytes {
		t.Fatalf("MinLZBytes=%d want exact on-disk CurrentStoredBytes=%d", res.MinLZBytes, res.CurrentStoredBytes)
	}
	if res.MinLZEncodeNs <= 0 || res.MinLZDecodeNs <= 0 {
		t.Fatalf("expected positive MinLZ timing on multi-candidate probe, got enc=%d dec=%d", res.MinLZEncodeNs, res.MinLZDecodeNs)
	}
	minlzCand := res.Candidates[1]
	if minlzCand.Codec != BlockCodecMinLZ || minlzCand.StoredBytes != res.CurrentStoredBytes {
		t.Fatalf("unexpected MinLZ candidate result: %+v (current=%d)", minlzCand, res.CurrentStoredBytes)
	}
	if minlzCand.EncodeNs <= 0 || minlzCand.DecodeNs <= 0 || minlzCand.TrialCount != 1 || minlzCand.ErrorCount != 0 {
		t.Fatalf("expected timed MinLZ candidate trial, got %+v", minlzCand)
	}
}
