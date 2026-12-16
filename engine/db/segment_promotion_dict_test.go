package db

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tree-db/compress/zstd"
	"treedb.dev/engine/page"
	"treedb.dev/internal/compression"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

func writeTestValueLogSegmentWithCodec(
	t *testing.T,
	dir string,
	lane uint32,
	seq uint32,
	codec valuelog.BlockCodec,
	level zstd.EncoderLevel,
	frames [][][]byte,
	startRID uint64,
) (uint32, []page.ValuePtr) {
	t.Helper()
	segPath := filepath.Join(ValueLogDirPath(dir), fmt.Sprintf("value-l%d-%06d.log", lane, seq))
	fileID, err := valuelog.EncodeFileID(lane, seq)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	w, err := valuelog.NewWriter(segPath, fileID)
	if err != nil {
		t.Fatalf("NewWriter(%s): %v", segPath, err)
	}
	w.SetBlockCompression(codec, codec != valuelog.BlockCodecNone)
	if level != 0 {
		w.SetBlockZSTDLevel(level)
	}
	w.SetEncodeSampleStride(0)
	w.SetKeepPolicy(0, 0, 0)

	var allPtrs []page.ValuePtr
	rid := startRID
	for _, vals := range frames {
		recs := make([]valuelog.Record, len(vals))
		for i, v := range vals {
			recs[i] = valuelog.Record{RID: rid, Value: v}
			rid++
		}
		ptrs, err := w.AppendFrame(0, nil, recs)
		if err != nil {
			_ = w.Close()
			t.Fatalf("AppendFrame: %v", err)
		}
		allPtrs = append(allPtrs, ptrs...)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close writer: %v", err)
	}
	return fileID, allPtrs
}

func makeIncompressibleValues(seed int64, frames, perFrame, size int) [][][]byte {
	rng := rand.New(rand.NewSource(seed))
	out := make([][][]byte, frames)
	for f := 0; f < frames; f++ {
		vals := make([][]byte, perFrame)
		for i := 0; i < perFrame; i++ {
			b := make([]byte, size)
			_, _ = rng.Read(b)
			vals[i] = b
		}
		out[f] = vals
	}
	return out
}

// makeMinLZParetoValues builds payloads where MinLZ compresses strongly
// (repeated high-entropy chunks) while ZSTD cannot beat MinLZ by 10% because
// the unique literal payload is high-entropy random bytes.
func makeMinLZParetoValues(seed int64, frames, perFrame int) [][][]byte {
	rng := rand.New(rand.NewSource(seed))
	out := make([][][]byte, frames)
	for f := 0; f < frames; f++ {
		vals := make([][]byte, perFrame)
		for i := 0; i < perFrame; i++ {
			chunk := make([]byte, 512)
			_, _ = rng.Read(chunk)
			// Repeat the random 512B chunk 4x -> 2 KiB value. Both MinLZ and
			// ZSTD emit 512B of incompressible literals + a tiny back-reference,
			// so MinLZ achieves ~74% compression and ZSTD saves <2% extra.
			v := make([]byte, 0, 2048)
			for r := 0; r < 4; r++ {
				v = append(v, chunk...)
			}
			vals[i] = v
		}
		out[f] = vals
	}
	return out
}

func TestSegmentProbe_ValueLogRewritePlanSkipsIncompressibleAndParetoMinLZ(t *testing.T) {
	t.Run("incompressible_skipped_and_gc_emits_raw", func(t *testing.T) {
		dir := t.TempDir()
		d, err := Open(Options{
			Dir:        dir,
			Durability: DurabilityWALOffRelaxed,
			ValueLog: ValueLogOptions{
				CompressionGoal:  CompressionGoalBalanced,
				PointerThreshold: 64,
			},
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()

		// Write an incompressible segment (seq 1) and a dummy newer segment on
		// lane 0 (seq 2) so seq 1 is sealed/non-active.
		randFrames := makeIncompressibleValues(101, 4, 4, 2048)
		// Force a few MinLZ frames by mixing a small compressible tail or
		// probing directly: write seq 1 with MinLZ codec (random bytes will be
		// stored raw or near-raw). To also exercise hasMinLZ==true with
		// incompressible (<5% save), build values with 98% random + 2% repeat.
		for f := range randFrames {
			for i := range randFrames[f] {
				copy(randFrames[f][i][len(randFrames[f][i])-48:], bytes.Repeat([]byte("A"), 48))
			}
		}
		seg1ID, ptrs1 := writeTestValueLogSegmentWithCodec(t, dir, 0, 1, valuelog.BlockCodecMinLZ, zstd.SpeedFastest, randFrames, 1)
		_, ptrs2 := writeTestValueLogSegmentWithCodec(t, dir, 0, 2, valuelog.BlockCodecZSTD, zstd.SpeedFastest, [][][]byte{{bytes.Repeat([]byte("tail-"), 64)}}, 1000)

		if err := d.valueLogManager.Refresh(); err != nil {
			t.Fatalf("Refresh: %v", err)
		}
		b := d.NewBatch()
		pb := b.(interface {
			SetPointer([]byte, page.ValuePtr) error
		})
		for i, ptr := range ptrs1 {
			if err := pb.SetPointer([]byte(fmt.Sprintf("inc-%04d", i)), ptr); err != nil {
				t.Fatalf("SetPointer: %v", err)
			}
		}
		if err := pb.SetPointer([]byte("tail-0"), ptrs2[0]); err != nil {
			t.Fatalf("SetPointer(tail): %v", err)
		}
		if err := b.WriteSync(); err != nil {
			t.Fatalf("WriteSync: %v", err)
		}
		_ = b.Close()

		plan, err := d.ValueLogRewritePlan(context.Background(), ValueLogRewriteOnlineOptions{
			CodecUpgradeToZSTD: true,
		})
		if err != nil {
			t.Fatalf("ValueLogRewritePlan: %v", err)
		}
		if plan.CodecUpgradeSegments != 0 || plan.SegmentsSelected != 0 {
			t.Fatalf("expected incompressible segment to be skipped for codec upgrade, got plan=%+v", plan)
		}

		// Rewriting seq 1 explicitly (as in dead-byte GC) must emit uncompressed frames.
		stats, err := d.ValueLogRewriteOnline(context.Background(), ValueLogRewriteOnlineOptions{
			SourceFileIDs: []uint32{seg1ID},
			BatchSize:     64,
		})
		if err != nil {
			t.Fatalf("ValueLogRewriteOnline(incompressible GC): %v", err)
		}
		if stats.ValueRecordsCopied != len(ptrs1) {
			t.Fatalf("ValueRecordsCopied=%d want %d", stats.ValueRecordsCopied, len(ptrs1))
		}
		entries, err := os.ReadDir(ValueLogDirPath(dir))
		if err != nil {
			t.Fatalf("ReadDir: %v", err)
		}
		checkedNewSeg := false
		for _, e := range entries {
			if e.IsDir() || !strings.HasSuffix(e.Name(), ".log") || e.Name() == "value-l0-000001.log" || e.Name() == "value-l0-000002.log" {
				continue
			}
			checkedNewSeg = true
			_, _, minlzFrames, zstdFrames, _, compressed := scanSegmentFrameStats(t, filepath.Join(ValueLogDirPath(dir), e.Name()))
			if compressed != 0 || minlzFrames != 0 || zstdFrames != 0 {
				t.Fatalf("incompressible GC rewrite segment %s had compressed=%d minlz=%d zstd=%d, want 0", e.Name(), compressed, minlzFrames, zstdFrames)
			}
		}
		if !checkedNewSeg {
			t.Fatal("expected rewrite to create a new value-log segment")
		}
	})

	t.Run("pareto_minlz_skipped_and_gc_keeps_minlz", func(t *testing.T) {
		dir := t.TempDir()
		d, err := Open(Options{
			Dir:        dir,
			Durability: DurabilityWALOffRelaxed,
			ValueLog: ValueLogOptions{
				CompressionGoal:  CompressionGoalBalanced,
				PointerThreshold: 64,
			},
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()

		paretoFrames := makeMinLZParetoValues(202, 4, 4)
		seg1ID, ptrs1 := writeTestValueLogSegmentWithCodec(t, dir, 0, 1, valuelog.BlockCodecMinLZ, zstd.SpeedFastest, paretoFrames, 1)
		_, ptrs2 := writeTestValueLogSegmentWithCodec(t, dir, 0, 2, valuelog.BlockCodecZSTD, zstd.SpeedFastest, [][][]byte{{bytes.Repeat([]byte("tail-"), 64)}}, 1000)

		if err := d.valueLogManager.Refresh(); err != nil {
			t.Fatalf("Refresh: %v", err)
		}
		b := d.NewBatch()
		pb := b.(interface {
			SetPointer([]byte, page.ValuePtr) error
		})
		for i, ptr := range ptrs1 {
			if err := pb.SetPointer([]byte(fmt.Sprintf("par-%04d", i)), ptr); err != nil {
				t.Fatalf("SetPointer: %v", err)
			}
		}
		if err := pb.SetPointer([]byte("tail-0"), ptrs2[0]); err != nil {
			t.Fatalf("SetPointer(tail): %v", err)
		}
		if err := b.WriteSync(); err != nil {
			t.Fatalf("WriteSync: %v", err)
		}
		_ = b.Close()

		plan, err := d.ValueLogRewritePlan(context.Background(), ValueLogRewriteOnlineOptions{
			CodecUpgradeToZSTD: true,
		})
		if err != nil {
			t.Fatalf("ValueLogRewritePlan: %v", err)
		}
		if plan.CodecUpgradeSegments != 0 || plan.SegmentsSelected != 0 {
			t.Fatalf("expected Pareto-optimal MinLZ segment to skip codec upgrade, got plan=%+v", plan)
		}
		if plan.CodecUpgradeSkippedPareto != 1 {
			t.Fatalf("CodecUpgradeSkippedPareto=%d want 1, plan=%+v", plan.CodecUpgradeSkippedPareto, plan)
		}

		// Verify sealed promotion verdict was latched on *valuelog.File.
		set := d.valueLogManager.CurrentSetNoRefresh()
		if set == nil {
			t.Fatal("CurrentSetNoRefresh returned nil")
		}
		f := set.Files[seg1ID]
		cacheKey := compresspolicy.PromotionCacheKey(d.compressPolicyIntent(compresspolicy.TierGen1WarmRewrite))
		verdict, known := f.CachedSealedPromotion(cacheKey)
		_ = d.valueLogManager.Release(set)
		if !known || verdict != valuelog.SealedPromotionKeepMinLZ {
			t.Fatalf("CachedSealedPromotion = (%v, %v), want (KeepMinLZ, true)", verdict, known)
		}

		// Rewriting seq 1 for dead-byte GC must keep MinLZ instead of blindly
		// transcoding to ZSTD.
		stats, err := d.ValueLogRewriteOnline(context.Background(), ValueLogRewriteOnlineOptions{
			SourceFileIDs: []uint32{seg1ID},
			BatchSize:     64,
		})
		if err != nil {
			t.Fatalf("ValueLogRewriteOnline(pareto GC): %v", err)
		}
		if stats.ValueRecordsCopied != len(ptrs1) {
			t.Fatalf("ValueRecordsCopied=%d want %d", stats.ValueRecordsCopied, len(ptrs1))
		}
		entries, err := os.ReadDir(ValueLogDirPath(dir))
		if err != nil {
			t.Fatalf("ReadDir: %v", err)
		}
		minlzNew := 0
		zstdNew := 0
		for _, e := range entries {
			if e.IsDir() || !strings.HasSuffix(e.Name(), ".log") || e.Name() == "value-l0-000001.log" || e.Name() == "value-l0-000002.log" {
				continue
			}
			_, _, mf, zf, _, _ := scanSegmentFrameStats(t, filepath.Join(ValueLogDirPath(dir), e.Name()))
			minlzNew += mf
			zstdNew += zf
		}
		if minlzNew == 0 || zstdNew != 0 {
			t.Fatalf("expected Pareto GC rewrite to keep MinLZ, got minlz=%d zstd=%d", minlzNew, zstdNew)
		}
	})
}

func TestSegmentProbe_OfflineColdCompactZSTDFastestToBetter(t *testing.T) {
	dir := t.TempDir()
	baseOpts := Options{
		Dir:        dir,
		Durability: DurabilityWALOffRelaxed,
		ValueLog: ValueLogOptions{
			CompressionGoal:  CompressionGoalStorageDense,
			PointerThreshold: 64,
		},
	}
	srcDB, err := Open(baseOpts)
	if err != nil {
		t.Fatalf("Open(src): %v", err)
	}

	// Build varied structured JSON frames where ZSTD@Better achieves >3% extra
	// savings over ZSTD@Fastest.
	rng := rand.New(rand.NewSource(777))
	tokens := []string{
		"order_created", "order_updated", "shipment_dispatched", "invoice_settled",
		"customer_tier_gold", "customer_tier_enterprise", "warehouse_us_east_1",
		"warehouse_eu_central_1", "payment_method_ach", "payment_method_card",
		"currency_usd", "currency_eur", "tax_jurisdiction_ny", "tax_jurisdiction_ca",
	}
	var frames [][][]byte
	var keys [][]byte
	var flatVals [][]byte
	for f := 0; f < 4; f++ {
		vals := make([][]byte, 8)
		for i := 0; i < 8; i++ {
			var sb strings.Builder
			sb.WriteString(`{"event":"`)
			sb.WriteString(tokens[rng.Intn(len(tokens))])
			sb.WriteString(`","seq":`)
			sb.WriteString(fmt.Sprintf("%d", f*8+i))
			sb.WriteString(`,"lines":[`)
			for j := 0; j < 24; j++ {
				if j > 0 {
					sb.WriteByte(',')
				}
				sb.WriteString(fmt.Sprintf(`{"a":"%s","b":"%s","c":%d,"d":"%s"}`,
					tokens[rng.Intn(len(tokens))],
					tokens[rng.Intn(len(tokens))],
					rng.Intn(10000),
					tokens[rng.Intn(len(tokens))],
				))
			}
			sb.WriteString(`]}`)
			v := []byte(sb.String())
			vals[i] = v
			keys = append(keys, []byte(fmt.Sprintf("cold-zstd-%04d", len(keys))))
			flatVals = append(flatVals, v)
		}
		frames = append(frames, vals)
	}
	_, ptrs := writeTestValueLogSegmentWithCodec(t, dir, 0, 1, valuelog.BlockCodecZSTD, zstd.SpeedFastest, frames, 1)
	if err := srcDB.valueLogManager.Refresh(); err != nil {
		_ = srcDB.Close()
		t.Fatalf("Refresh: %v", err)
	}
	b := srcDB.NewBatch()
	pb := b.(interface {
		SetPointer([]byte, page.ValuePtr) error
	})
	for i, ptr := range ptrs {
		if err := pb.SetPointer(keys[i], ptr); err != nil {
			t.Fatalf("SetPointer(%d): %v", i, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	_ = b.Close()
	if err := srcDB.Close(); err != nil {
		t.Fatalf("Close(src): %v", err)
	}

	stats1, err := ValueLogRewriteOffline(baseOpts)
	if err != nil {
		t.Fatalf("ValueLogRewriteOffline(1st): %v", err)
	}
	if stats1.BytesAfter >= stats1.BytesBefore {
		t.Fatalf("expected cold StorageDense ZSTD@Fastest->ZSTD@Better to shrink bytes: before=%d after=%d", stats1.BytesBefore, stats1.BytesAfter)
	}

	// Second offline rewrite on already-ZSTD@Better segments must preserve data
	// without shrinking further (probe skips re-encoding).
	stats2, err := ValueLogRewriteOffline(baseOpts)
	if err != nil {
		t.Fatalf("ValueLogRewriteOffline(2nd): %v", err)
	}
	if stats2.BytesAfter > stats2.BytesBefore {
		t.Fatalf("2nd offline rewrite grew bytes: before=%d after=%d", stats2.BytesBefore, stats2.BytesAfter)
	}

	verifyDB, err := Open(baseOpts)
	if err != nil {
		t.Fatalf("Open(verify): %v", err)
	}
	defer func() { _ = verifyDB.Close() }()
	for i := range keys {
		got, err := verifyDB.Get(keys[i])
		if err != nil {
			t.Fatalf("Get(%d): %v", i, err)
		}
		if !bytes.Equal(got, flatVals[i]) {
			t.Fatalf("Get(%d) mismatch", i)
		}
	}
}

func TestDictAdmission_RejectsIncompressibleAndLargeRecords(t *testing.T) {
	rng := rand.New(rand.NewSource(999))
	incompSamples := make([][]byte, 16)
	for i := range incompSamples {
		b := make([]byte, 2048)
		_, _ = rng.Read(b)
		incompSamples[i] = b
	}
	dict, err := buildRewriteLeafDict(incompSamples[:12], 8<<10)
	if err == nil && len(dict) > 0 {
		dec := verifyDictAdmissionOnSamples(
			compresspolicy.Intent{Goal: compresspolicy.GoalStorageDense, Tier: compresspolicy.TierColdCompact},
			dict,
			incompSamples[12:],
			valuelog.BlockCodecZSTD,
			zstd.SpeedBetterCompression,
		)
		if dec.Admit {
			t.Fatalf("expected incompressible holdout to reject dict admission, got %+v", dec)
		}
	}

	// Large >16 KiB records must always be rejected even if compressible.
	largeSamples := make([][]byte, 8)
	for i := range largeSamples {
		largeSamples[i] = bytes.Repeat([]byte(fmt.Sprintf("large-record-payload-%02d|", i)), 1024)
	}
	decLarge := verifyDictAdmissionOnSamples(
		compresspolicy.Intent{Goal: compresspolicy.GoalStorageDense, Tier: compresspolicy.TierColdCompact},
		[]byte("ignored-before-size-check"),
		largeSamples,
		valuelog.BlockCodecZSTD,
		zstd.SpeedBetterCompression,
	)
	if decLarge.Admit || decLarge.Reason != "avg_record_too_large" {
		t.Fatalf("expected avg_record_too_large rejection, got %+v", decLarge)
	}

	// Disallowed goals (ReadLatency / WriteSpeed / Off) must never publish a dict.
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		IndexOuterLeavesInValueLog: true,
		ValueLog: ValueLogOptions{
			CompressionGoal:  CompressionGoalReadLatency,
			PointerThreshold: 4096,
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()
	putCalled := false
	dictID, _, _, err := prepareRewriteLeafDictWithAtomicPublishForIntent(
		d.Pager(),
		d.State(),
		d.compressPolicyIntent(compresspolicy.TierGen1WarmRewrite),
		nil, nil, nil,
		func(context.Context, []byte) (uint64, error) {
			putCalled = true
			return 1, nil
		},
		nil, nil, nil,
		compression.TrainConfig{TrainBytes: 64 << 10, MinRecords: 4, DictBytes: 8 << 10},
	)
	if err != nil {
		t.Fatalf("prepareRewriteLeafDictWithAtomicPublishForIntent: %v", err)
	}
	if putCalled || dictID != 0 {
		t.Fatalf("expected GoalReadLatency to disallow dict publish, got putCalled=%v dictID=%d", putCalled, dictID)
	}
}
