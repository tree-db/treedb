package valuelog

import (
	"bytes"
	"io"
	"math"
	"path/filepath"
	"testing"

	"github.com/tree-db/compress/s2"
	"treedb.dev/engine/page"
)

func TestAutoFrameGeometryBudget(t *testing.T) {
	t.Run("point_read_cap_blocks_denser_large_group", func(t *testing.T) {
		const (
			records    = 128
			recordSize = 256
			rawBytes   = records * recordSize
			targetComp = 16384
			ratio      = 0.25
			maxDecode  = 4096 // 16 records max per point read
		)
		legacyK := ChooseBlockGroupK(records, rawBytes, targetComp, ratio)
		if legacyK*recordSize <= maxDecode {
			t.Fatalf("sanity: expected legacy ChooseBlockGroupK (%d) to exceed cap %d", legacyK*recordSize, maxDecode)
		}

		pt := ChooseFrameGeometry(FrameGeometryBudget{
			Records:               records,
			RawPayloadBytes:       rawBytes,
			TargetCompressedBytes: targetComp,
			ObservedRatio:         ratio,
			Codec:                 BlockCodecZSTD,
			PointReadTrace:        true,
			MaxDecodedBytes:       maxDecode,
			MaxReadAmpFactor:      16,
		})
		if pt.K < 1 || pt.EstimatedRawBytes > maxDecode || pt.K >= legacyK {
			t.Fatalf("point-read budget failed: %+v (legacyK=%d maxDecode=%d)", pt, legacyK, maxDecode)
		}
		if pt.Reason != "capped_by_budget" {
			t.Fatalf("expected reason=capped_by_budget, got %+v", pt)
		}

		// Sequential trace on identical records may pick a larger group.
		seq := ChooseFrameGeometry(FrameGeometryBudget{
			Records:               records,
			RawPayloadBytes:       rawBytes,
			TargetCompressedBytes: targetComp,
			ObservedRatio:         ratio,
			Codec:                 BlockCodecZSTD,
			PointReadTrace:        false,
			MaxDecodedBytes:       rawBytes,
		})
		if seq.K <= pt.K {
			t.Fatalf("expected sequential K (%d) > point-read K (%d)", seq.K, pt.K)
		}
	})

	t.Run("deterministic_tie_break_and_hysteresis_and_low_confidence", func(t *testing.T) {
		b := FrameGeometryBudget{
			Records:               64,
			RawPayloadBytes:       64 * 512,
			TargetCompressedBytes: 8192,
			ObservedRatio:         0.50,
			Codec:                 BlockCodecLZ4,
			PointReadTrace:        true,
			MaxDecodedBytes:       8192,
		}
		first := ChooseFrameGeometry(b)
		for i := 0; i < 16; i++ {
			got := ChooseFrameGeometry(b)
			if got != first {
				t.Fatalf("non-deterministic decision on iter %d: %+v vs %+v", i, got, first)
			}
		}

		// Low confidence retains feasible incumbent without switching.
		bLow := b
		bLow.IncumbentK = 4
		bLow.LowConfidence = true
		lowDec := ChooseFrameGeometry(bLow)
		if lowDec.K != 4 || !lowDec.KeptIncumbent || lowDec.Reason != "low_confidence_incumbent" {
			t.Fatalf("low confidence failed: %+v", lowDec)
		}

		// Huge hysteresis margin retains eligible non-optimal incumbent.
		bHyst := b
		bHyst.IncumbentK = 8
		bHyst.HysteresisMargin = 0.99
		hystDec := ChooseFrameGeometry(bHyst)
		if hystDec.K != 8 || !hystDec.KeptIncumbent || hystDec.Reason != "within_hysteresis" {
			t.Fatalf("hysteresis failed: %+v (first.K=%d)", hystDec, first.K)
		}
	})

	t.Run("edges_minlz_64k_tail_overflow_incompressible_oversized_explicit", func(t *testing.T) {
		// Short tail group (single record).
		tail := ChooseFrameGeometry(FrameGeometryBudget{Records: 1, RawPayloadBytes: 512, ObservedRatio: 0.4})
		if tail.K != 1 || tail.Reason != "single_record" {
			t.Fatalf("tail group: %+v", tail)
		}

		// Incompressible drift forces k=1.
		inc := ChooseFrameGeometry(FrameGeometryBudget{Records: 64, RawPayloadBytes: 64 * 1024, ObservedRatio: 0.99, Codec: BlockCodecZSTD})
		if inc.K != 1 || inc.Reason != "incompressible" {
			t.Fatalf("incompressible drift: %+v", inc)
		}

		// Oversized single record forces k=1.
		over := ChooseFrameGeometry(FrameGeometryBudget{
			Records:         16,
			RawPayloadBytes: 16 * 8192,
			MaxRecordBytes:  64 << 10,
			ObservedRatio:   0.3,
			PointReadTrace:  true,
			MaxDecodedBytes: 32 << 10,
		})
		if over.K != 1 || over.Reason != "oversized_single_record" {
			t.Fatalf("oversized single record: %+v", over)
		}

		// Explicit K is honored and clamped to MaxFrameK.
		exp := ChooseFrameGeometry(FrameGeometryBudget{
			Records:         256,
			RawPayloadBytes: 256 * 512,
			ObservedRatio:   0.3,
			ExplicitK:       MaxFrameK + 50,
		})
		if exp.K != MaxFrameK || exp.Reason != "explicit_k" {
			t.Fatalf("explicit K clamp: %+v", exp)
		}

		// Overflow safety (huge RawPayloadBytes & NaN ratio).
		ovf := ChooseFrameGeometry(FrameGeometryBudget{
			Records:         100,
			RawPayloadBytes: math.MaxInt / 2,
			ObservedRatio:   math.NaN(),
			Codec:           BlockCodecMinLZ,
			PointReadTrace:  true,
		})
		if ovf.K < 1 || ovf.K > MaxFrameK {
			t.Fatalf("overflow safety: %+v", ovf)
		}

		// MinLZ 64 KiB SIMD crossover reached on sequential trace when permitted.
		mlz := ChooseFrameGeometry(FrameGeometryBudget{
			Records:               32,
			RawPayloadBytes:       32 * 4096, // 4 KiB/rec -> K=16 hits 64 KiB SIMD crossover
			TargetCompressedBytes: 64 << 10,
			ObservedRatio:         0.5,
			Codec:                 BlockCodecMinLZ,
			PointReadTrace:        false,
			MaxDecodedBytes:       128 << 10,
		})
		if !mlz.UsesMinLZSIMD || mlz.EstimatedRawBytes < MinLZSIMDMinBytes {
			t.Fatalf("expected MinLZ 64KiB SIMD crossover, got %+v", mlz)
		}

		// Scratch cap constrains K.
		scr := ChooseFrameGeometry(FrameGeometryBudget{
			Records:         64,
			RawPayloadBytes: 64 * 1024,
			ObservedRatio:   0.3,
			Codec:           BlockCodecMinLZ,
			MaxScratchBytes: 10 << 10,
		})
		if scr.K > 1 && scr.EstimatedScratch > 10<<10 {
			t.Fatalf("scratch cap violated: %+v", scr)
		}
	})

	t.Run("zero_alloc_guardrail", func(t *testing.T) {
		b := FrameGeometryBudget{
			Records:               128,
			RawPayloadBytes:       128 * 256,
			TargetCompressedBytes: 16384,
			ObservedRatio:         0.25,
			Codec:                 BlockCodecZSTD,
			PointReadTrace:        true,
			MaxDecodedBytes:       4096,
			MaxReadAmpFactor:      16,
		}
		allocs := testing.AllocsPerRun(100, func() {
			d := ChooseFrameGeometry(b)
			if d.K < 1 {
				t.Fatal("invalid K")
			}
		})
		if allocs != 0 {
			t.Fatalf("ChooseFrameGeometry allocated %.1f allocs/op, want 0", allocs)
		}
	})

	t.Run("grouped_reopen_logical_read_and_slot_parity", func(t *testing.T) {
		// Mixed record sizes written in grouped frames chosen by ChooseFrameGeometry,
		// reopened and verified for identical logical reads, order, and slot pointers.
		dir := t.TempDir()
		segPath := filepath.Join(dir, "value-l0-000001.log")
		fileID, err := EncodeFileID(0, 1)
		if err != nil {
			t.Fatal(err)
		}
		w, err := NewWriter(segPath, fileID)
		if err != nil {
			t.Fatal(err)
		}
		recs := make([]Record, 24)
		for i := range recs {
			sz := 200 + (i%4)*150
			val := bytes.Repeat([]byte{byte('a' + i%26)}, sz)
			recs[i] = Record{RID: uint64(i + 1), Value: val}
		}
		totalRaw := 0
		for _, r := range recs {
			totalRaw += len(r.Value)
		}
		dec := ChooseFrameGeometry(FrameGeometryBudget{
			Records:               len(recs),
			RawPayloadBytes:       totalRaw,
			TargetCompressedBytes: 4096,
			ObservedRatio:         0.20,
			Codec:                 BlockCodecMinLZ,
			PointReadTrace:        true,
			MaxDecodedBytes:       4096,
		})
		ptrs := make([]pagePtrWithRID, 0, len(recs))
		for start := 0; start < len(recs); start += dec.K {
			end := start + dec.K
			if end > len(recs) {
				end = len(recs)
			}
			groupPtrs, err := w.AppendFrame(0, nil, recs[start:end])
			if err != nil {
				_ = w.Close()
				t.Fatalf("AppendFrame: %v", err)
			}
			if len(groupPtrs) != end-start {
				_ = w.Close()
				t.Fatalf("pointer count=%d want %d", len(groupPtrs), end-start)
			}
			for j, p := range groupPtrs {
				ptrs = append(ptrs, pagePtrWithRID{rid: recs[start+j].RID, ptr: p, want: recs[start+j].Value})
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		// Reopen and verify sequential iteration yields identical RIDs, logical
		// values, and exact slot pointers.
		r, err := NewReader(segPath, fileID)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = r.Close() }()
		idx := 0
		for {
			rid, val, ptr, err := r.ReadNext()
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatalf("ReadNext[%d]: %v", idx, err)
			}
			if idx >= len(ptrs) {
				t.Fatalf("extra record after reopen: rid=%d", rid)
			}
			item := ptrs[idx]
			if rid != item.rid || ptr != item.ptr || !bytes.Equal(val, item.want) {
				t.Fatalf("reopen[%d]: got (rid=%d ptr=%+v len=%d) want (rid=%d ptr=%+v len=%d)",
					idx, rid, ptr, len(val), item.rid, item.ptr, len(item.want))
			}
			idx++
		}
		if idx != len(ptrs) {
			t.Fatalf("reopen record count=%d want %d", idx, len(ptrs))
		}
	})
}

type pagePtrWithRID struct {
	rid  uint64
	ptr  page.ValuePtr
	want []byte
}

func BenchmarkAutoFrameGeometryBudget(b *testing.B) {
	b.Run("fixed_k_128", func(b *testing.B) {
		b.ReportAllocs()
		var lastK int
		for i := 0; i < b.N; i++ {
			lastK = ChooseBlockGroupK(128, 128*256, 16384, 0.25)
		}
		b.ReportMetric(float64(lastK), "k")
		b.ReportMetric(float64(lastK*256), "decoded_bytes_per_lookup")
	})
	b.Run("adaptive_point_read", func(b *testing.B) {
		budget := FrameGeometryBudget{
			Records:               128,
			RawPayloadBytes:       128 * 256,
			TargetCompressedBytes: 16384,
			ObservedRatio:         0.25,
			Codec:                 BlockCodecZSTD,
			PointReadTrace:        true,
			MaxDecodedBytes:       4096,
			MaxReadAmpFactor:      16,
		}
		b.ReportAllocs()
		var last FrameGeometryDecision
		for i := 0; i < b.N; i++ {
			last = ChooseFrameGeometry(budget)
		}
		b.ReportMetric(float64(last.K), "k")
		b.ReportMetric(float64(last.EstimatedRawBytes), "decoded_bytes_per_lookup")
		b.ReportMetric(float64(last.EstimatedScratch), "peak_scratch_bytes")
	})
	b.Run("adaptive_sequential", func(b *testing.B) {
		budget := FrameGeometryBudget{
			Records:               128,
			RawPayloadBytes:       128 * 256,
			TargetCompressedBytes: 16384,
			ObservedRatio:         0.25,
			Codec:                 BlockCodecZSTD,
			PointReadTrace:        false,
			MaxDecodedBytes:       128 * 256,
		}
		b.ReportAllocs()
		var last FrameGeometryDecision
		for i := 0; i < b.N; i++ {
			last = ChooseFrameGeometry(budget)
		}
		b.ReportMetric(float64(last.K), "k")
		b.ReportMetric(float64(last.EstimatedRawBytes), "decoded_bytes_per_lookup")
		b.ReportMetric(float64(last.EstimatedScratch), "peak_scratch_bytes")
	})
}

func TestEstimateFrameScratchBytes_SimultaneousBuffers(t *testing.T) {
	const raw int64 = 16 << 10
	const k = 16
	meta := int64(BlockGroupMetadataBytes(k))

	wantMinLZ := raw + (raw + raw/6 + 64) + meta
	if got := estimateFrameScratchBytes(BlockCodecMinLZ, raw, k); got != wantMinLZ {
		t.Fatalf("MinLZ scratch=%d want %d", got, wantMinLZ)
	}
	wantZSTD := raw + (raw + raw/8 + 128) + meta
	if got := estimateFrameScratchBytes(BlockCodecZSTD, raw, k); got != wantZSTD {
		t.Fatalf("ZSTD scratch=%d want %d", got, wantZSTD)
	}
	wantSnappy := raw + int64(s2.MaxEncodedLen(int(raw))) + meta
	if got := estimateFrameScratchBytes(BlockCodecSnappy, raw, k); got != wantSnappy {
		t.Fatalf("Snappy scratch=%d want %d (must match s2.MaxEncodedLen allocation)", got, wantSnappy)
	}
	// Verify MaxScratchBytes rejects K=32 at (exact Snappy allocation bound - 1).
	// Note: github.com/tree-db/compress/s2.MaxEncodedLen is used directly by
	// encodeBlockPayloadWithLevelAndScratch.
	need32 := estimateFrameScratchBytes(BlockCodecSnappy, 32<<10, 32)
	dec := ChooseFrameGeometry(FrameGeometryBudget{
		Records:               64,
		RawPayloadBytes:       64 << 10,
		TargetCompressedBytes: 16 << 10,
		ObservedRatio:         0.3,
		Codec:                 BlockCodecSnappy,
		MaxScratchBytes:       int(need32 - 1),
	})
	if dec.K >= 32 || dec.EstimatedScratch > int(need32-1) {
		t.Fatalf("Snappy MaxScratchBytes=%d picked K=%d estScratch=%d (>%d)", need32-1, dec.K, dec.EstimatedScratch, need32-1)
	}
	wantByteSplit4 := raw + raw + (raw/4 + 128) + (raw + raw/8 + 128) + meta
	if got := estimateFrameScratchBytes(BlockCodecZSTDByteSplit4, raw, k); got != wantByteSplit4 {
		t.Fatalf("ZSTDByteSplit4 scratch=%d want %d (must include split-plane + per-plane scratch)", got, wantByteSplit4)
	}
	// Exact regression from PRRT_kwDOWSOVKs7Gk9f7: 32 KiB ByteSplit4 frame needs
	// raw + raw + (raw/4+128) + (raw+raw/8+128) + meta = 111,252 B > 105,000 B.
	if got := estimateFrameScratchBytes(BlockCodecZSTDByteSplit4, 32<<10, 32); got <= 105000 {
		t.Fatalf("32KiB ByteSplit4 scratch=%d, want > 105000", got)
	}
	if got := estimateFrameScratchBytes(BlockCodecZSTDByteSplit4, math.MaxInt64-16, k); got != math.MaxInt64 {
		t.Fatalf("overflow saturation scratch=%d want %d", got, math.MaxInt64)
	}
}
