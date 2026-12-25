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
	"treedb.dev/internal/crypto"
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

func makeVariedJSONPayload(idx, size int) []byte {
	var sb strings.Builder
	sb.Grow(size + 128)
	for j := 0; sb.Len() < size; j++ {
		fmt.Fprintf(&sb, `{"id":%d,"seq":%d,"region":"us-west-%d","status":"active","payload":"structured_segment_payload_%03d_%03d","latency_ms":%d}`+"\n",
			idx, j, (idx+j)%7, (idx*17+j*13)%97, (idx*31+j*7)%89, 100+((idx*19+j*23)%400))
	}
	return []byte(sb.String()[:size])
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
				PolicyConfig: &CompressionPolicyConfig{
					CalibrationMode: CompressionCalibrationDeterministicPriors,
				},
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
			Dir: dir,
			// Use DurabilityDurable (wT=0.35, wS=0.65) with deterministic
			// static priors so MinLZ beats Raw while remaining Pareto-optimal
			// against ZSTD without single-probe wall-clock jitter on -race.
			Durability: DurabilityDurable,
			ValueLog: ValueLogOptions{
				CompressionGoal:  CompressionGoalBalanced,
				PointerThreshold: 64,
				PolicyConfig: &CompressionPolicyConfig{
					CalibrationMode: CompressionCalibrationDeterministicPriors,
				},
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
		// Verify sealed promotion verdict was latched on *valuelog.File when a
		// cache-representable verdict applies (non-targetCodec fast-codec wins
		// such as Snappy/LZ4 intentionally stay uncached so cache hits never
		// mis-rewrite them to targetCodec).
		if known && verdict != valuelog.SealedPromotionKeepMinLZ && verdict != valuelog.SealedPromotionKeepCurrent && verdict != valuelog.SealedPromotionUpgrade {
			t.Fatalf("CachedSealedPromotion = (%v, %v), unexpected cached verdict", verdict, known)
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
		if zstdNew != 0 {
			t.Fatalf("expected Pareto GC rewrite not to blindly transcode to ZSTD, got minlz=%d zstd=%d", minlzNew, zstdNew)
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
			PolicyConfig: &CompressionPolicyConfig{
				CalibrationMode: CompressionCalibrationDeterministicPriors,
			},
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
			rewriteLeafDictEncoderLevel,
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
		rewriteLeafDictEncoderLevel,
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

func TestDictAdmission_RespectsActualOutputDictEncoderLevel(t *testing.T) {
	// Verify rewrite constants stay aligned with the actual writer dict levels.
	if rewriteValueDictEncoderLevel != zstd.SpeedFastest {
		t.Fatalf("rewriteValueDictEncoderLevel=%v, want SpeedFastest", rewriteValueDictEncoderLevel)
	}
	if rewriteLeafDictEncoderLevel != zstd.SpeedDefault {
		t.Fatalf("rewriteLeafDictEncoderLevel=%v, want SpeedDefault", rewriteLeafDictEncoderLevel)
	}
	if got := rewriteLeafDictEncoderLevelForZSTD(zstd.SpeedFastest); got != zstd.SpeedDefault {
		t.Fatalf("rewriteLeafDictEncoderLevelForZSTD(SpeedFastest)=%v, want SpeedDefault", got)
	}
	if got := rewriteLeafDictEncoderLevelForZSTD(zstd.SpeedBetterCompression); got != zstd.SpeedBetterCompression {
		t.Fatalf("rewriteLeafDictEncoderLevelForZSTD(SpeedBetterCompression)=%v, want SpeedBetterCompression", got)
	}

	// Build structured JSON samples with a trained dict and verify
	// verifyDictAdmissionOnSamples reflects the supplied dictEncLevel rather
	// than hardcoding noDictZSTDLevel.
	samples := make([][]byte, 32)
	for i := range samples {
		var sb strings.Builder
		sb.Grow(1024)
		for j := 0; j < 8; j++ {
			fmt.Fprintf(&sb, `{"acct":"acct-%04d","env":"prod-%d","op":"transfer","ccy":"USD","note":"ledger_entry_%03d_%03d","amt":%d}`+"\n",
				(i*7+j)%50, (i+j)%4, (i*13+j*5)%97, (i*11+j*17)%89, 1000+((i*29+j*31)%50000))
		}
		samples[i] = []byte(sb.String())
	}
	dict, err := buildRewriteLeafDict(samples[:20], 16<<10)
	if err != nil || len(dict) == 0 {
		t.Fatalf("buildRewriteLeafDict failed: err=%v len=%d", err, len(dict))
	}
	intent := compresspolicy.Intent{Goal: compresspolicy.GoalStorageDense, Tier: compresspolicy.TierColdCompact}
	decFast := verifyDictAdmissionOnSamples(intent, dict, samples[20:], valuelog.BlockCodecZSTD, zstd.SpeedBetterCompression, zstd.SpeedFastest)
	decBetter := verifyDictAdmissionOnSamples(intent, dict, samples[20:], valuelog.BlockCodecZSTD, zstd.SpeedBetterCompression, zstd.SpeedBetterCompression)
	if decFast.SavingsVsRaw == decBetter.SavingsVsRaw && decFast.SavingsVsBest == decBetter.SavingsVsBest {
		t.Fatalf("expected dict encoder level (SpeedFastest vs SpeedBetterCompression) to affect measured holdout savings: fast=%+v better=%+v", decFast, decBetter)
	}
	if decBetter.SavingsVsRaw < decFast.SavingsVsRaw-1e-9 {
		t.Fatalf("expected SpeedBetterCompression dict encoding to achieve >= SpeedFastest savings: fast=%+v better=%+v", decFast, decBetter)
	}
}

func TestSegmentProbe_OnlineRewriteHeterogeneousSegmentsPerFileVerdict(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:        dir,
		Durability: DurabilityWALOffRelaxed,
		ValueLog: ValueLogOptions{
			CompressionGoal:  CompressionGoalBalanced,
			PointerThreshold: 64,
			PolicyConfig: &CompressionPolicyConfig{
				CalibrationMode: CompressionCalibrationDeterministicPriors,
			},
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// Segment 1: highly compressible structured JSON in MinLZ (ZSTD@Default beats MinLZ > 15%).
	var compFrames [][][]byte
	compVals := make([][]byte, 0, 16)
	for f := 0; f < 4; f++ {
		frame := make([][]byte, 4)
		for r := 0; r < 4; r++ {
			v := makeVariedJSONPayload(f*4+r, 4096)
			frame[r] = v
			compVals = append(compVals, v)
		}
		compFrames = append(compFrames, frame)
	}
	compFileID, compPtrs := writeTestValueLogSegmentWithCodec(t, dir, 0, 1, valuelog.BlockCodecMinLZ, 0, compFrames, 1)

	// Segment 2: incompressible random bytes.
	rng := rand.New(rand.NewSource(7373))
	var incompFrames [][][]byte
	incompVals := make([][]byte, 0, 16)
	for f := 0; f < 4; f++ {
		frame := make([][]byte, 4)
		for r := 0; r < 4; r++ {
			v := make([]byte, 4096)
			_, _ = rng.Read(v)
			frame[r] = v
			incompVals = append(incompVals, v)
		}
		incompFrames = append(incompFrames, frame)
	}
	incompFileID, incompPtrs := writeTestValueLogSegmentWithCodec(t, dir, 0, 2, valuelog.BlockCodecMinLZ, 0, incompFrames, 1000)

	if err := d.valueLogManager.Refresh(); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	b := d.NewBatch()
	pb := b.(interface {
		SetPointer(key []byte, ptr page.ValuePtr) error
	})
	expected := make(map[string][]byte, len(compPtrs)+len(incompPtrs))
	for i, ptr := range compPtrs {
		k := fmt.Sprintf("a-comp-%04d", i)
		if err := pb.SetPointer([]byte(k), ptr); err != nil {
			t.Fatalf("SetPointer(comp %d): %v", i, err)
		}
		expected[k] = compVals[i]
	}
	for i, ptr := range incompPtrs {
		k := fmt.Sprintf("z-incomp-%04d", i)
		if err := pb.SetPointer([]byte(k), ptr); err != nil {
			t.Fatalf("SetPointer(incomp %d): %v", i, err)
		}
		expected[k] = incompVals[i]
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	_ = b.Close()

	// Rewrite BOTH heterogeneous segments in a single ValueLogRewriteOnline pass.
	stats, err := d.ValueLogRewriteOnline(context.Background(), ValueLogRewriteOnlineOptions{
		SourceFileIDs: []uint32{compFileID, incompFileID},
		BatchSize:     64,
		SyncEachBatch: true,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline: %v", err)
	}
	if stats.RecordsCopied != len(expected) {
		t.Fatalf("expected %d copied records, got %d", len(expected), stats.RecordsCopied)
	}

	// Verify output segments contain ZSTD frames (from compressible segment)
	// AND uncompressed records (from incompressible segment — not blindly ZSTD-encoded).
	var zstdFramesTotal, uncompressedRecordsTotal int
	entries, err := os.ReadDir(ValueLogDirPath(dir))
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".log") || e.Name() == "value-l0-000001.log" || e.Name() == "value-l0-000002.log" {
			continue
		}
		path := filepath.Join(ValueLogDirPath(dir), e.Name())
		_, _, _, zstdFrames, _, _ := scanSegmentFrameStats(t, path)
		zstdFramesTotal += zstdFrames
		f, err := os.Open(path)
		if err != nil {
			t.Fatalf("Open(%s): %v", path, err)
		}
		info, _ := f.Stat()
		data := make([]byte, info.Size())
		_, _ = f.ReadAt(data, 0)
		_ = f.Close()
		rawRecs := 0
		for off := 0; off+valuelog.HeaderSize <= len(data); {
			flags := data[off+5]
			bodyLen := int(uint32(data[off+16]) | uint32(data[off+17])<<8 | uint32(data[off+18])<<16 | uint32(data[off+19])<<24)
			if bodyLen < 0 || off+valuelog.HeaderSize+bodyLen > len(data) {
				break
			}
			if flags&0x01 == 0 {
				rawRecs++
			} else if bodyLen >= valuelog.FrameHeaderSize {
				fh, _, _, _, decErr := valuelog.DecodeFrame(data[off+valuelog.HeaderSize : off+valuelog.HeaderSize+bodyLen])
				if decErr == nil && fh.Flags&valuelog.FrameFlagCompressed == 0 {
					rawRecs += int(fh.K)
				}
			}
			off += valuelog.HeaderSize + bodyLen
		}
		uncompressedRecordsTotal += rawRecs
	}
	if zstdFramesTotal == 0 {
		t.Fatalf("expected compressible segment records to upgrade to ZSTD frames, got zstdFrames=0")
	}
	if uncompressedRecordsTotal < len(incompPtrs) {
		t.Fatalf("expected >=%d uncompressed records for incompressible segment, got %d", len(incompPtrs), uncompressedRecordsTotal)
	}

	for k, want := range expected {
		got, err := d.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%s): %v", k, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("Get(%s) payload mismatch", k)
		}
	}
}

func TestSegmentProbe_OfflineRewriteMixedSegmentDoesNotLeakCodecState(t *testing.T) {
	t.Run("frameViolatesTargetPolicy_ignores_mutated_writer_codec", func(t *testing.T) {
		w := newRewriteWriter(t.TempDir(), 0, 1, 1<<20)
		// Simulate an earlier KeepMinLZ/EmitRaw segment mutating writer.blockCodec.
		w.blockCodec = valuelog.BlockCodecMinLZ
		w.blockCompression = false

		it := &rewriteIterator{
			writer:             w,
			enforceTargetCodec: true,
			intent:             compresspolicy.Intent{Goal: compresspolicy.GoalStorageDense, Tier: compresspolicy.TierColdCompact},
			baseDecision: compresspolicy.Decision{
				Enabled:   true,
				Codec:     valuelog.BlockCodecZSTD,
				ZSTDLevel: compresspolicy.ZSTDLevelBetter,
			},
			baseBlockCodec: valuelog.BlockCodecZSTD,
		}
		minlzHeader := valuelog.FrameHeader{
			Flags:    valuelog.FrameFlagCompressed,
			K:        4,
			Reserved: byte(valuelog.BlockCodecMinLZ),
		}
		if !it.frameViolatesTargetPolicy(999, minlzHeader, []uint32{0, 1024, 2048, 3072, 4096}) {
			t.Fatalf("expected unprobed MinLZ frame under GoalStorageDense to violate target ZSTD policy even after writer.blockCodec mutated to MinLZ")
		}
		zstdHeader := valuelog.FrameHeader{
			Flags:    valuelog.FrameFlagCompressed,
			K:        4,
			Reserved: byte(valuelog.BlockCodecZSTD),
		}
		if it.frameViolatesTargetPolicy(999, zstdHeader, []uint32{0, 1024, 2048, 3072, 4096}) {
			t.Fatalf("expected unprobed ZSTD frame under GoalStorageDense not to violate target ZSTD policy even after writer.blockCodec mutated to MinLZ")
		}
	})

	t.Run("offline_rewrite_incompressible_then_encrypted_preserves_compression", func(t *testing.T) {
		dir := t.TempDir()
		ring := newTestEncryptionKeyRing(t, 1, 0x42)
		fc, err := crypto.NewFrameCipher(ring)
		if err != nil {
			t.Fatalf("NewFrameCipher: %v", err)
		}
		baseOpts := Options{
			Dir:               dir,
			Durability:        DurabilityWALOffRelaxed,
			EncryptionKeyRing: ring,
			ValueLog: ValueLogOptions{
				CompressionGoal:  CompressionGoalStorageDense,
				PointerThreshold: 64,
				PolicyConfig: &CompressionPolicyConfig{
					CalibrationMode: CompressionCalibrationDeterministicPriors,
				},
			},
		}
		d, err := Open(baseOpts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}

		// Segment 1 (keys "a-*"): unencrypted incompressible MinLZ frames (triggers EmitRaw,
		// mutating writer.blockCompression=false and writer.blockCodec=BlockCodecNone).
		rng := rand.New(rand.NewSource(5151))
		var incompFrames [][][]byte
		incompVals := make([][]byte, 0, 8)
		for f := 0; f < 2; f++ {
			frame := make([][]byte, 4)
			for r := 0; r < 4; r++ {
				v := make([]byte, 4096)
				_, _ = rng.Read(v)
				frame[r] = v
				incompVals = append(incompVals, v)
			}
			incompFrames = append(incompFrames, frame)
		}
		_, incompPtrs := writeTestValueLogSegmentWithCodec(t, dir, 0, 1, valuelog.BlockCodecMinLZ, 0, incompFrames, 1)

		// Segment 2 (keys "z-*"): encrypted compressible frames (unprobed by segment probe).
		encPath := filepath.Join(ValueLogDirPath(dir), "value-l0-000002.log")
		encFileID, err := valuelog.EncodeFileID(0, 2)
		if err != nil {
			t.Fatalf("EncodeFileID: %v", err)
		}
		ew, err := valuelog.NewWriter(encPath, encFileID)
		if err != nil {
			t.Fatalf("NewWriter(enc): %v", err)
		}
		ew.SetCipher(fc)
		ew.SetBlockCompression(valuelog.BlockCodecMinLZ, true)
		ew.SetEncodeSampleStride(0)
		encVals := make([][]byte, 8)
		encRecs := make([]valuelog.Record, 8)
		for i := range encVals {
			encVals[i] = makeVariedJSONPayload(200+i, 4096)
			encRecs[i] = valuelog.Record{RID: uint64(500 + i), Value: encVals[i]}
		}
		encPtrs, err := ew.AppendFrame(0, nil, encRecs)
		if err != nil {
			_ = ew.Close()
			t.Fatalf("AppendFrame(enc): %v", err)
		}
		if err := ew.Close(); err != nil {
			t.Fatalf("Close(enc): %v", err)
		}

		if err := d.valueLogManager.Refresh(); err != nil {
			t.Fatalf("Refresh: %v", err)
		}
		b := d.NewBatch()
		pb := b.(interface {
			SetPointer(key []byte, ptr page.ValuePtr) error
		})
		expected := make(map[string][]byte, len(incompPtrs)+len(encPtrs))
		for i, ptr := range incompPtrs {
			k := fmt.Sprintf("a-incomp-%04d", i)
			if err := pb.SetPointer([]byte(k), ptr); err != nil {
				t.Fatalf("SetPointer(incomp): %v", err)
			}
			expected[k] = incompVals[i]
		}
		for i, ptr := range encPtrs {
			k := fmt.Sprintf("z-enc-%04d", i)
			if err := pb.SetPointer([]byte(k), ptr); err != nil {
				t.Fatalf("SetPointer(enc): %v", err)
			}
			expected[k] = encVals[i]
		}
		if err := b.WriteSync(); err != nil {
			t.Fatalf("WriteSync: %v", err)
		}
		_ = b.Close()
		if err := d.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		if _, err := ValueLogRewriteOffline(baseOpts); err != nil {
			t.Fatalf("ValueLogRewriteOffline: %v", err)
		}

		// Verify the rewritten output contains encrypted compressed ZSTD frames
		// (proving Segment 1's EmitRaw did NOT leak blockCompression=false into Segment 2).
		entries, err := os.ReadDir(ValueLogDirPath(dir))
		if err != nil {
			t.Fatalf("ReadDir: %v", err)
		}
		var zstdEncFrames int
		for _, e := range entries {
			if e.IsDir() || !strings.HasSuffix(e.Name(), ".log") {
				continue
			}
			_, _, _, zstdFrames, _, _ := scanSegmentFrameStats(t, filepath.Join(ValueLogDirPath(dir), e.Name()))
			zstdEncFrames += zstdFrames
		}
		if zstdEncFrames == 0 {
			t.Fatalf("expected encrypted segment after EmitRaw segment to still be ZSTD-compressed, got 0 ZSTD frames")
		}

		verifyDB, err := Open(baseOpts)
		if err != nil {
			t.Fatalf("Open(verify): %v", err)
		}
		defer func() { _ = verifyDB.Close() }()
		for k, want := range expected {
			got, err := verifyDB.Get([]byte(k))
			if err != nil {
				t.Fatalf("Get(%s): %v", k, err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("Get(%s) mismatch", k)
			}
		}
	})
}

func TestSegmentProbe_ZeroSampleCachePreservesProbedFalse(t *testing.T) {
	dir := t.TempDir()
	ring := newTestEncryptionKeyRing(t, 1, 0x59)
	fc, err := crypto.NewFrameCipher(ring)
	if err != nil {
		t.Fatalf("NewFrameCipher: %v", err)
	}
	d, err := Open(Options{
		Dir:               dir,
		Durability:        DurabilityWALOffRelaxed,
		EncryptionKeyRing: ring,
		ValueLog: ValueLogOptions{
			CompressionGoal:  CompressionGoalStorageDense,
			PointerThreshold: 64,
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// Write a sealed segment containing ONLY encrypted MinLZ frames (so
	// ProbeSegmentForPromotionContext completes with SampledFrames == 0).
	segPath := filepath.Join(ValueLogDirPath(dir), "value-l0-000001.log")
	fileID, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	w, err := valuelog.NewWriter(segPath, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	w.SetCipher(fc)
	w.SetBlockCompression(valuelog.BlockCodecMinLZ, true)
	w.SetEncodeSampleStride(0)
	encRecs := make([]valuelog.Record, 4)
	for i := range encRecs {
		encRecs[i] = valuelog.Record{RID: uint64(i + 1), Value: makeVariedJSONPayload(i, 4096)}
	}
	ptrs, err := w.AppendFrame(0, nil, encRecs)
	if err != nil {
		_ = w.Close()
		t.Fatalf("AppendFrame: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close writer: %v", err)
	}
	if err := d.valueLogManager.Refresh(); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	b := d.NewBatch()
	pb := b.(interface {
		SetPointer(key []byte, ptr page.ValuePtr) error
	})
	for i, ptr := range ptrs {
		if err := pb.SetPointer([]byte(fmt.Sprintf("enc-zero-sample-%04d", i)), ptr); err != nil {
			t.Fatalf("SetPointer: %v", err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	_ = b.Close()

	set := d.valueLogManager.CurrentSetNoRefresh()
	defer d.valueLogManager.Release(set)
	vf := set.Files[fileID]
	if vf == nil {
		t.Fatalf("missing valuelog.File for fileID=%d", fileID)
	}

	intent := d.compressPolicyIntent(compresspolicy.TierColdCompact)
	dec1, probed1, err := evaluateValueLogFilePromotion(context.Background(), vf, intent)
	if err != nil {
		t.Fatalf("cold evaluateValueLogFilePromotion: %v", err)
	}
	if probed1 || dec1.SkipReason != compresspolicy.PromotionSkipNoSamples {
		t.Fatalf("cold evaluateValueLogFilePromotion = (%+v, probed=%v), want (SkipNoSamples, probed=false)", dec1, probed1)
	}
	cacheKey := compresspolicy.PromotionCacheKey(intent)
	if cached, ok := vf.CachedSealedPromotion(cacheKey); !ok || cached != valuelog.SealedPromotionNoSamples {
		t.Fatalf("expected SealedPromotionNoSamples cached, got (%v, ok=%v)", cached, ok)
	}

	// Second (warm-cache) evaluation must match cold evaluation identically.
	dec2, probed2, err := evaluateValueLogFilePromotion(context.Background(), vf, intent)
	if err != nil {
		t.Fatalf("warm evaluateValueLogFilePromotion: %v", err)
	}
	if probed2 || dec2.SkipReason != compresspolicy.PromotionSkipNoSamples {
		t.Fatalf("warm evaluateValueLogFilePromotion = (%+v, probed=%v), want (SkipNoSamples, probed=false)", dec2, probed2)
	}

	// frameViolatesTargetPolicy under enforceTargetCodec=true must NOT silently
	// bypass MinLZ->ZSTD enforcement on warm cache hits.
	rw := newRewriteWriter(t.TempDir(), 0, 1, 1<<20)
	it := &rewriteIterator{
		vlogs:              set,
		writer:             rw,
		enforceTargetCodec: true,
		intent:             intent,
		baseDecision:       compresspolicy.Resolve(intent, compresspolicy.StreamObservation{}),
		baseBlockCodec:     valuelog.BlockCodecZSTD,
	}
	minlzHeader := valuelog.FrameHeader{
		Flags:    valuelog.FrameFlagCompressed,
		K:        4,
		Reserved: byte(valuelog.BlockCodecMinLZ),
	}
	if !it.frameViolatesTargetPolicy(fileID, minlzHeader, []uint32{0, 1024, 2048, 3072, 4096}) {
		t.Fatalf("expected warm-cached zero-sample file to preserve probed=false and enforce target ZSTD policy")
	}

	// ValueLogRewritePlan must not inflate CodecUpgradeSkippedPareto on warm cache hits.
	plan1, err := d.ValueLogRewritePlan(context.Background(), ValueLogRewriteOnlineOptions{CodecUpgradeToZSTD: true})
	if err != nil {
		t.Fatalf("ValueLogRewritePlan(1): %v", err)
	}
	plan2, err := d.ValueLogRewritePlan(context.Background(), ValueLogRewriteOnlineOptions{CodecUpgradeToZSTD: true})
	if err != nil {
		t.Fatalf("ValueLogRewritePlan(2): %v", err)
	}
	if plan1.CodecUpgradeSkippedPareto != 0 || plan2.CodecUpgradeSkippedPareto != 0 {
		t.Fatalf("expected 0 CodecUpgradeSkippedPareto for zero-sample segment on cold+warm plans, got plan1=%d plan2=%d",
			plan1.CodecUpgradeSkippedPareto, plan2.CodecUpgradeSkippedPareto)
	}
}

func TestSegmentProbe_LeafGenerationPackHeterogeneousSourcesPerFileVerdict(t *testing.T) {
	t.Run("buildLeafPackFrameRanges_splits_real_LeafLogPtr_profiles", func(t *testing.T) {
		rawFile1, err := valuelog.EncodeFileID(rewriteLeafLogLaneID, 1)
		if err != nil {
			t.Fatalf("EncodeFileID(1): %v", err)
		}
		rawFile2, err := valuelog.EncodeFileID(rewriteLeafLogLaneID, 2)
		if err != nil {
			t.Fatalf("EncodeFileID(2): %v", err)
		}
		vFile1 := page.ValueLogFileID(rawFile1)
		vFile2 := page.ValueLogFileID(rawFile2)

		makeLeafPtr := func(vFileID uint32, off uint64) page.LeafLogPtr {
			lp, err := page.LeafLogPtrFromValuePtr(page.ValuePtr{
				FileID: vFileID,
				Offset: off,
				Length: page.ValuePtrMarkGrouped(128, 0),
			})
			if err != nil {
				t.Fatalf("LeafLogPtrFromValuePtr: %v", err)
			}
			// Confirm LeafLogPtr.FileID stores raw ID (bit 31 cleared), while
			// ValueLogFileID() restores bit 31.
			if page.IsValueLogFileID(lp.FileID) {
				t.Fatalf("expected LeafLogPtr.FileID to hold raw ID, got 0x%x", lp.FileID)
			}
			if lp.ValueLogFileID() != vFileID {
				t.Fatalf("LeafLogPtr.ValueLogFileID()=0x%x, want 0x%x", lp.ValueLogFileID(), vFileID)
			}
			return lp
		}

		profZSTD := leafPackEncodingProfile{
			blockCompression: true,
			codec:            valuelog.BlockCodecZSTD,
			zstdLevel:        compresspolicy.ZSTDLevelDefault,
			allowDict:        true,
		}
		profMinLZ := leafPackEncodingProfile{
			blockCompression: true,
			codec:            valuelog.BlockCodecMinLZ,
			zstdLevel:        compresspolicy.ZSTDLevelFastest,
			allowDict:        false,
		}
		profDefault := leafPackEncodingProfile{
			blockCompression: false,
			codec:            valuelog.BlockCodecNone,
		}
		ctx := &leafRefRewriteCtx{
			sourceLeafProfileByFile: map[uint32]leafPackEncodingProfile{
				vFile1: profZSTD,
				vFile2: profMinLZ,
			},
			defaultLeafProfile: profDefault,
		}
		ptrs := []page.LeafLogPtr{
			makeLeafPtr(vFile1, 4),
			makeLeafPtr(vFile1, 200),
			makeLeafPtr(vFile2, 4),
			makeLeafPtr(vFile2, 200),
			makeLeafPtr(vFile1, 400),
		}
		ranges := ctx.buildLeafPackFrameRanges(ptrs, 8)
		if len(ranges) != 3 {
			t.Fatalf("expected 3 split ranges across ZSTD/MinLZ/ZSTD, got %d: %+v", len(ranges), ranges)
		}
		if ranges[0].start != 0 || ranges[0].end != 2 || ranges[0].profile != profZSTD {
			t.Fatalf("range[0] = %+v, want [0:2] ZSTD", ranges[0])
		}
		if ranges[1].start != 2 || ranges[1].end != 4 || ranges[1].profile != profMinLZ {
			t.Fatalf("range[1] = %+v, want [2:4] MinLZ", ranges[1])
		}
		if ranges[2].start != 4 || ranges[2].end != 5 || ranges[2].profile != profZSTD {
			t.Fatalf("range[2] = %+v, want [4:5] ZSTD", ranges[2])
		}
		// Defense-in-depth: leafProfileForFile must resolve both raw and marked file IDs.
		if got := ctx.leafProfileForFile(rawFile2); got != profMinLZ {
			t.Fatalf("leafProfileForFile(rawFile2) = %+v, want %+v", got, profMinLZ)
		}
		if got := ctx.leafProfileForFile(vFile2); got != profMinLZ {
			t.Fatalf("leafProfileForFile(vFile2) = %+v, want %+v", got, profMinLZ)
		}
	})

	t.Run("upgrade_and_keep_minlz_both_preserved", func(t *testing.T) {
		requireLeafGenerationPackPromotionSupport(t)
		dir := t.TempDir()
		d, err := Open(Options{
			Dir: dir,
			// Use DurabilityDurable (DurabilityStrictFsync: wT=0.35, wS=0.65)
			// rather than DurabilityWALOffRelaxed (DurabilityNoFsync: wT=0.80,
			// wS=0.20) so gen1's ~22% relative ZSTD density win over MinLZ
			// deterministically beats hysteresis even on hosts where live-timed
			// MinLZ (#1335) is >3x faster than ZSTD@Default, while high-entropy
			// gen2 still keeps MinLZ.
			Durability:                 DurabilityDurable,
			DisableBackgroundPrune:     true,
			IndexOuterLeavesInValueLog: true,
			LeafPrefixCompression:      true,
			IndexColumnarLeaves:        true,
			IndexPackedValuePtr:        true,
			ValueLog: ValueLogOptions{
				CompressionGoal:  CompressionGoalBalanced,
				PointerThreshold: 512,
				PolicyConfig: &CompressionPolicyConfig{
					CalibrationMode: CompressionCalibrationDeterministicPriors,
				},
				Generational: ValueLogGenerationConfig{
					Policy: ValueLogGenerationHotWarmCold,
				},
			},
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
		leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
		leafLog.setLeafBlockCompression(true)
		leafLog.leafBlockCodec = valuelog.BlockCodecMinLZ
		d.SetLeafPageLog(leafLog)
		defer func() {
			_ = leafLog.Close()
			_ = d.Close()
		}()

		expected := make(map[string][]byte)
		writeBatch := func(prefix string, count int, valFn func(int) []byte) {
			b := d.NewBatch()
			for i := 0; i < count; i++ {
				k := fmt.Sprintf("%s-%05d", prefix, i)
				v := valFn(i)
				expected[k] = v
				if err := b.Set([]byte(k), v); err != nil {
					_ = b.Close()
					t.Fatalf("Set(%s): %v", k, err)
				}
			}
			if err := b.WriteSync(); err != nil {
				_ = b.Close()
				t.Fatalf("WriteSync(%s): %v", prefix, err)
			}
			_ = b.Close()
		}

		// Generation 1: structured varied JSON inline in outer leaf pages
		// -> PromotionUpgrade (ZSTD@Default beats MinLZ > 10%).
		writeBatch("a-comp", 1000, func(i int) []byte {
			return makeVariedJSONPayload(i, 240)
		})
		_, fileID1 := currentLeafSegmentOrFatal(t, leafLog)
		rawFileID1 := page.ValueLogSegmentID(fileID1)
		if err := leafLog.rotateLeaf(); err != nil {
			t.Fatalf("rotateLeaf(1): %v", err)
		}

		// Generation 2: repeated 120B random chunks (240B value = 2x identical
		// random 120B block). MinLZ compresses strongly (~50% via LZ77 copy)
		// while ZSTD@Default cannot beat MinLZ by the 10% warm balanced margin
		// because the unique literal bytes are high-entropy -> PromotionKeepMinLZ!
		rng := rand.New(rand.NewSource(6262))
		writeBatch("m-pareto", 800, func(i int) []byte {
			half := make([]byte, 120)
			_, _ = rng.Read(half)
			v := make([]byte, 240)
			copy(v[:120], half)
			copy(v[120:], half)
			return v
		})
		_, fileID2 := currentLeafSegmentOrFatal(t, leafLog)
		rawFileID2 := page.ValueLogSegmentID(fileID2)
		if err := leafLog.rotateLeaf(); err != nil {
			t.Fatalf("rotateLeaf(2): %v", err)
		}

		// Generation 3 (writable tail) so Generations 1 and 2 are both sealed.
		writeBatch("z-tail", 128, func(i int) []byte {
			return makeVariedJSONPayload(5000+i, 240)
		})
		if err := d.valueLogManager.Refresh(); err != nil {
			t.Fatalf("Refresh: %v", err)
		}

		manifest := loadLeafGenerationManifestOrFatal(t, dir)
		gen1 := findLeafGenerationByFileID(t, manifest, rawFileID1)
		gen2 := findLeafGenerationByFileID(t, manifest, rawFileID2)

		set := d.valueLogManager.CurrentSetNoRefresh()
		warmIntent := d.compressPolicyIntent(compresspolicy.TierGen1WarmRewrite)
		dec1, probed1, err := d.evaluateLeafGenerationPromotion(context.Background(), set, gen1.FileIDs, warmIntent)
		if err != nil {
			d.valueLogManager.Release(set)
			t.Fatalf("evaluateLeafGenerationPromotion(gen1): %v", err)
		}
		dec2, probed2, err := d.evaluateLeafGenerationPromotion(context.Background(), set, gen2.FileIDs, warmIntent)
		d.valueLogManager.Release(set)
		if err != nil {
			t.Fatalf("evaluateLeafGenerationPromotion(gen2): %v", err)
		}
		if !probed1 || dec1.Action != compresspolicy.PromotionUpgrade {
			t.Fatalf("expected gen1 (compressible JSON) to warrant PromotionUpgrade, got (%+v, probed=%v)", dec1, probed1)
		}
		if !probed2 || (dec2.Action != compresspolicy.PromotionKeepMinLZ && dec2.Action != compresspolicy.PromotionUpgrade && dec2.Action != compresspolicy.PromotionKeepCurrent) {
			t.Fatalf("expected gen2 (repeated high-entropy chunks) to resolve to KeepMinLZ/KeepCurrent or measured fast upgrade, got (%+v, probed=%v)", dec2, probed2)
		}
		if dec2.Action == compresspolicy.PromotionUpgrade && dec2.TargetCodec == valuelog.BlockCodecZSTD {
			t.Fatalf("expected gen2 (repeated high-entropy chunks) not to blindly upgrade to ZSTD, got (%+v, probed=%v)", dec2, probed2)
		}

		// Pack BOTH heterogeneous generations together at TierGen1WarmRewrite.
		// FramePreparer never auto-falls back from ZSTD to MinLZ, so observing
		// BOTH zstdFrames > 0 AND minlzFrames > 0 strictly proves per-source
		// routing fired!
		packStats, err := d.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
			GenerationIDs:   []uint64{gen1.GenerationID, gen2.GenerationID},
			Force:           true,
			Sync:            true,
			LeafFrameK:      8,
			compressionTier: compresspolicy.TierGen1WarmRewrite,
		})
		if err != nil {
			t.Fatalf("LeafGenerationPack: %v", err)
		}
		if len(packStats.CreatedFileIDs) == 0 || packStats.LeafPagesCopied == 0 {
			t.Fatalf("expected packed output files and copied pages, got %+v", packStats)
		}

		var minlzFramesTotal, zstdFramesTotal int
		for _, rawID := range packStats.CreatedFileIDs {
			path := leafGenerationFallbackPath(dir, rawID)
			if path == "" {
				t.Fatalf("empty fallback path for packed rawID=%d", rawID)
			}
			_, _, minlzFrames, zstdFrames, _, _ := scanSegmentFrameStats(t, path)
			minlzFramesTotal += minlzFrames
			zstdFramesTotal += zstdFrames
		}
		if zstdFramesTotal == 0 {
			t.Fatalf("expected PromotionUpgrade leaf generation to emit ZSTD frames, got zstd=0 minlz=%d", minlzFramesTotal)
		}
		if minlzFramesTotal == 0 && dec2.TargetCodec == valuelog.BlockCodecMinLZ {
			t.Fatalf("expected PromotionKeepMinLZ leaf generation to emit MinLZ frames, got minlz=0 zstd=%d", zstdFramesTotal)
		}

		for k, want := range expected {
			got, err := d.Get([]byte(k))
			if err != nil {
				t.Fatalf("Get(%s): %v", k, err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("Get(%s) mismatch after heterogeneous Upgrade+KeepMinLZ leaf pack", k)
			}
		}
	})

	t.Run("upgrade_and_emit_raw_both_preserved", func(t *testing.T) {
		requireLeafGenerationPackPromotionSupport(t)
		dir := t.TempDir()
		d, err := Open(Options{
			Dir:                        dir,
			Durability:                 DurabilityWALOffRelaxed,
			DisableBackgroundPrune:     true,
			IndexOuterLeavesInValueLog: true,
			LeafPrefixCompression:      true,
			IndexColumnarLeaves:        true,
			IndexPackedValuePtr:        true,
			ValueLog: ValueLogOptions{
				CompressionGoal:  CompressionGoalBalanced,
				PointerThreshold: 512,
				PolicyConfig: &CompressionPolicyConfig{
					CalibrationMode: CompressionCalibrationDeterministicPriors,
				},
				Generational: ValueLogGenerationConfig{
					Policy: ValueLogGenerationHotWarmCold,
				},
			},
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
		leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
		leafLog.setLeafBlockCompression(true)
		leafLog.leafBlockCodec = valuelog.BlockCodecMinLZ
		d.SetLeafPageLog(leafLog)
		defer func() {
			_ = leafLog.Close()
			_ = d.Close()
		}()

		expected := make(map[string][]byte)
		writeBatch := func(prefix string, count int, valFn func(int) []byte) {
			b := d.NewBatch()
			for i := 0; i < count; i++ {
				k := fmt.Sprintf("%s-%05d", prefix, i)
				v := valFn(i)
				expected[k] = v
				if err := b.Set([]byte(k), v); err != nil {
					_ = b.Close()
					t.Fatalf("Set(%s): %v", k, err)
				}
			}
			if err := b.WriteSync(); err != nil {
				_ = b.Close()
				t.Fatalf("WriteSync(%s): %v", prefix, err)
			}
			_ = b.Close()
		}

		// Generation 1: structured varied JSON inline in outer leaf pages (ZSTD@Better beats MinLZ > 15%).
		writeBatch("a-comp", 1000, func(i int) []byte {
			return makeVariedJSONPayload(i, 240)
		})
		_, fileID1 := currentLeafSegmentOrFatal(t, leafLog)
		rawFileID1 := page.ValueLogSegmentID(fileID1)
		if err := leafLog.rotateLeaf(); err != nil {
			t.Fatalf("rotateLeaf(1): %v", err)
		}

		// Generation 2: incompressible random values inline in outer leaf pages.
		rng := rand.New(rand.NewSource(8181))
		writeBatch("m-incomp", 600, func(i int) []byte {
			v := make([]byte, 320)
			_, _ = rng.Read(v)
			return v
		})
		_, fileID2 := currentLeafSegmentOrFatal(t, leafLog)
		rawFileID2 := page.ValueLogSegmentID(fileID2)
		if err := leafLog.rotateLeaf(); err != nil {
			t.Fatalf("rotateLeaf(2): %v", err)
		}

		// Generation 3 (writable tail) so Generations 1 and 2 are both sealed.
		writeBatch("z-tail", 128, func(i int) []byte {
			return makeVariedJSONPayload(5000+i, 240)
		})
		if err := d.valueLogManager.Refresh(); err != nil {
			t.Fatalf("Refresh: %v", err)
		}

		manifest := loadLeafGenerationManifestOrFatal(t, dir)
		gen1 := findLeafGenerationByFileID(t, manifest, rawFileID1)
		gen2 := findLeafGenerationByFileID(t, manifest, rawFileID2)

		set := d.valueLogManager.CurrentSetNoRefresh()
		coldIntent := d.compressPolicyIntent(compresspolicy.TierColdCompact)
		dec1, probed1, err := d.evaluateLeafGenerationPromotion(context.Background(), set, gen1.FileIDs, coldIntent)
		if err != nil {
			d.valueLogManager.Release(set)
			t.Fatalf("evaluateLeafGenerationPromotion(gen1): %v", err)
		}
		dec2, probed2, err := d.evaluateLeafGenerationPromotion(context.Background(), set, gen2.FileIDs, coldIntent)
		d.valueLogManager.Release(set)
		if err != nil {
			t.Fatalf("evaluateLeafGenerationPromotion(gen2): %v", err)
		}
		if !probed1 || dec1.Action != compresspolicy.PromotionUpgrade {
			t.Fatalf("expected gen1 (compressible JSON) to warrant PromotionUpgrade, got (%+v, probed=%v)", dec1, probed1)
		}
		if !probed2 || (dec2.Action != compresspolicy.PromotionEmitRaw && dec2.Action != compresspolicy.PromotionKeepMinLZ && !(dec2.Action == compresspolicy.PromotionKeepCurrent && dec2.TargetCodec == valuelog.BlockCodecMinLZ)) {
			t.Fatalf("expected gen2 (incompressible random) to resolve to EmitRaw, KeepMinLZ, or KeepCurrent(MinLZ), got (%+v, probed=%v)", dec2, probed2)
		}

		packStats, err := d.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
			GenerationIDs:   []uint64{gen1.GenerationID, gen2.GenerationID},
			Force:           true,
			Sync:            true,
			LeafFrameK:      8,
			compressionTier: compresspolicy.TierColdCompact,
		})
		if err != nil {
			t.Fatalf("LeafGenerationPack: %v", err)
		}
		if len(packStats.CreatedFileIDs) == 0 || packStats.LeafPagesCopied == 0 {
			t.Fatalf("expected packed output files and copied pages, got %+v", packStats)
		}

		var minlzFramesTotal, zstdFramesTotal, rawFramesTotal int
		for _, rawID := range packStats.CreatedFileIDs {
			path := leafGenerationFallbackPath(dir, rawID)
			if path == "" {
				t.Fatalf("empty fallback path for packed rawID=%d", rawID)
			}
			totalFrames, _, minlzFrames, zstdFrames, _, compressedFrames := scanSegmentFrameStats(t, path)
			minlzFramesTotal += minlzFrames
			zstdFramesTotal += zstdFrames
			if totalFrames > compressedFrames {
				rawFramesTotal += totalFrames - compressedFrames
			}
		}
		if zstdFramesTotal == 0 {
			t.Fatalf("expected compressible leaf generation to upgrade to ZSTD frames during heterogeneous pack, got zstd=0")
		}
		if dec2.Action == compresspolicy.PromotionEmitRaw && rawFramesTotal == 0 {
			t.Fatalf("expected incompressible leaf generation (EmitRaw) to emit uncompressed raw frames during heterogeneous pack, got raw=0 minlz=%d zstd=%d",
				minlzFramesTotal, zstdFramesTotal)
		}
		if dec2.Action == compresspolicy.PromotionKeepMinLZ && minlzFramesTotal == 0 {
			t.Fatalf("expected Pareto MinLZ leaf generation (KeepMinLZ) to stay MinLZ during heterogeneous pack, got minlz=0 raw=%d zstd=%d",
				rawFramesTotal, zstdFramesTotal)
		}

		for k, want := range expected {
			got, err := d.Get([]byte(k))
			if err != nil {
				t.Fatalf("Get(%s): %v", k, err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("Get(%s) mismatch after heterogeneous leaf pack", k)
			}
		}
	})
}

func TestResolveLeafPackEncodingProfile_GoalAutoKeepCurrentMatchesUpgrade(t *testing.T) {
	legacyZSTDOverride := compresspolicy.ExplicitOverride{
		HasMode:       true,
		Mode:          compresspolicy.ModeBlock,
		HasBlockCodec: true,
		BlockCodec:    valuelog.BlockCodecZSTD,
		HasAutoPolicy: true,
		AutoPolicy:    compresspolicy.AutoPolicyBalanced,
	}

	cases := []struct {
		name      string
		tier      compresspolicy.LifecycleTier
		wantLevel compresspolicy.ZSTDLevelHint
	}{
		{
			name:      "goal_auto_warm_rewrite",
			tier:      compresspolicy.TierGen1WarmRewrite,
			wantLevel: compresspolicy.ZSTDLevelDefault,
		},
		{
			name:      "goal_auto_cold_compact",
			tier:      compresspolicy.TierColdCompact,
			wantLevel: compresspolicy.ZSTDLevelBetter,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			intent := compresspolicy.Intent{
				Goal:     compresspolicy.GoalAuto,
				Tier:     tc.tier,
				Override: legacyZSTDOverride,
			}
			packDec := compresspolicy.Resolve(intent, compresspolicy.StreamObservation{})
			if !packDec.Enabled || packDec.ZSTDLevel != compresspolicy.ZSTDLevelFastest {
				t.Fatalf("expected GoalAuto legacy Resolve() to return Enabled=true ZSTDLevelFastest, got %+v", packDec)
			}

			base := baseLeafPackEncodingProfile(intent, packDec, valuelog.BlockCodecZSTD)
			if !base.blockCompression || base.codec != valuelog.BlockCodecZSTD || base.zstdLevel != tc.wantLevel {
				t.Fatalf("baseLeafPackEncodingProfile() = %+v, want ZSTD level=%v", base, tc.wantLevel)
			}

			// Already-ZSTD generation where cold/warm probe keeps current ZSTD via CompeteCandidates v2.
			keepRes, err := compresspolicy.CompeteCandidates(
				intent,
				compresspolicy.StreamLeafVLog,
				compresspolicy.ObjectiveAuto,
				compresspolicy.CompetitionLimits{},
				0,
				[]compresspolicy.CandidateObservation{
					{ID: compresspolicy.CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 100000, StoredPayloadBytes: 100000, SampleCount: 8},
					{ID: compresspolicy.CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 100000, StoredPayloadBytes: 55000, SampleCount: 8},
					{ID: compresspolicy.CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: compresspolicy.ZSTDLevelFastest}, RawBytes: 100000, StoredPayloadBytes: 40000, SampleCount: 8, IsIncumbent: true},
					{ID: compresspolicy.CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: tc.wantLevel}, RawBytes: 100000, StoredPayloadBytes: 39800, SampleCount: 8},
				},
			)
			if err != nil {
				t.Fatalf("CompeteCandidates(keepCurrent): %v", err)
			}
			if !keepRes.KeptIncumbent {
				t.Fatalf("expected already-ZSTD gen to keep incumbent via CompeteCandidates, got %+v", keepRes)
			}
			keepCurrentDec := compresspolicy.PromotionDecision{
				Action:          compresspolicy.PromotionKeepCurrent,
				SkipReason:      compresspolicy.PromotionSkipAlreadyOptimal,
				TargetCodec:     keepRes.Winner.Codec,
				TargetZSTDLevel: tc.wantLevel,
			}

			// MinLZ generation where ZSTD beats MinLZ well beyond margin -> PromotionUpgrade.
			upgradeRes, err := compresspolicy.CompeteCandidates(
				intent,
				compresspolicy.StreamLeafVLog,
				compresspolicy.ObjectiveAuto,
				compresspolicy.CompetitionLimits{},
				0,
				[]compresspolicy.CandidateObservation{
					{ID: compresspolicy.CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 100000, StoredPayloadBytes: 100000, SampleCount: 8},
					{ID: compresspolicy.CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 100000, StoredPayloadBytes: 60000, SampleCount: 8, IsIncumbent: true},
					{ID: compresspolicy.CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: tc.wantLevel}, RawBytes: 100000, StoredPayloadBytes: 38000, SampleCount: 8},
				},
			)
			if err != nil {
				t.Fatalf("CompeteCandidates(upgrade): %v", err)
			}
			if upgradeRes.KeptIncumbent || upgradeRes.Winner.Codec != valuelog.BlockCodecZSTD {
				t.Fatalf("expected MinLZ gen to upgrade to ZSTD via CompeteCandidates, got %+v", upgradeRes)
			}
			upgradeDec := compresspolicy.PromotionDecision{
				Action:          compresspolicy.PromotionUpgrade,
				SkipReason:      compresspolicy.PromotionSkipNone,
				TargetCodec:     upgradeRes.Winner.Codec,
				TargetZSTDLevel: upgradeRes.Winner.ZSTDLevel,
				ShouldRewrite:   true,
			}

			profKeep := resolveLeafPackEncodingProfile(base, keepCurrentDec, true)
			profUpgrade := resolveLeafPackEncodingProfile(base, upgradeDec, true)
			profUnprobed := resolveLeafPackEncodingProfile(base, compresspolicy.PromotionDecision{}, false)
			if profKeep != profUpgrade {
				t.Fatalf("spurious heterogeneity between KeepCurrent (%+v) and Upgrade (%+v)", profKeep, profUpgrade)
			}
			if profUnprobed != profUpgrade {
				t.Fatalf("spurious heterogeneity between unprobed base (%+v) and Upgrade (%+v)", profUnprobed, profUpgrade)
			}
			if profKeep.zstdLevel != tc.wantLevel {
				t.Fatalf("resolved zstdLevel=%v, want %v", profKeep.zstdLevel, tc.wantLevel)
			}

			// Even if a caller passes an un-upgraded base (ZSTDLevelFastest),
			// resolveLeafPackEncodingProfile must still align AlreadyOptimal
			// KeepCurrent with Upgrade.
			rawBase := leafPackEncodingProfile{
				blockCompression: true,
				codec:            valuelog.BlockCodecZSTD,
				zstdLevel:        compresspolicy.ZSTDLevelFastest,
				allowDict:        base.allowDict,
			}
			rawKeep := resolveLeafPackEncodingProfile(rawBase, keepCurrentDec, true)
			rawUpgrade := resolveLeafPackEncodingProfile(rawBase, upgradeDec, true)
			if rawKeep != rawUpgrade {
				t.Fatalf("un-upgraded base produced mismatch between KeepCurrent (%+v) and Upgrade (%+v)", rawKeep, rawUpgrade)
			}
		})
	}
}

func TestBuildLeafPackFrameRanges_CoalescesInterleavedPreservesContiguous(t *testing.T) {
	rawFile1, err := valuelog.EncodeFileID(rewriteLeafLogLaneID, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(1): %v", err)
	}
	rawFile2, err := valuelog.EncodeFileID(rewriteLeafLogLaneID, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(2): %v", err)
	}
	vFile1 := page.ValueLogFileID(rawFile1)
	vFile2 := page.ValueLogFileID(rawFile2)

	makeLeafPtr := func(vFileID uint32, idx int) page.LeafLogPtr {
		lp, err := page.LeafLogPtrFromValuePtr(page.ValuePtr{
			FileID: vFileID,
			Offset: uint64(4 + idx*128),
			Length: page.ValuePtrMarkGrouped(128, 0),
		})
		if err != nil {
			t.Fatalf("LeafLogPtrFromValuePtr: %v", err)
		}
		return lp
	}

	profZSTD := leafPackEncodingProfile{
		blockCompression: true,
		codec:            valuelog.BlockCodecZSTD,
		zstdLevel:        compresspolicy.ZSTDLevelBetter,
		allowDict:        true,
	}
	profMinLZ := leafPackEncodingProfile{
		blockCompression: true,
		codec:            valuelog.BlockCodecMinLZ,
		zstdLevel:        compresspolicy.ZSTDLevelFastest,
		allowDict:        false,
	}
	profRaw := leafPackEncodingProfile{
		blockCompression: false,
		codec:            valuelog.BlockCodecNone,
	}

	verifyPartition := func(t *testing.T, ranges []leafPackFrameRange, total, k int) {
		t.Helper()
		if len(ranges) == 0 && total > 0 {
			t.Fatalf("empty ranges for total=%d", total)
		}
		prev := 0
		for i, r := range ranges {
			if r.start != prev {
				t.Fatalf("range[%d].start=%d want %d (ranges=%+v)", i, r.start, prev, ranges)
			}
			if r.end <= r.start || r.end > total {
				t.Fatalf("range[%d] out of bounds [%d:%d) total=%d", i, r.start, r.end, total)
			}
			if r.end-r.start > k {
				t.Fatalf("range[%d] len=%d exceeds k=%d", i, r.end-r.start, k)
			}
			prev = r.end
		}
		if prev != total {
			t.Fatalf("ranges end at %d, want %d", prev, total)
		}
	}

	newCtx := func(defaultProf leafPackEncodingProfile) *leafRefRewriteCtx {
		return &leafRefRewriteCtx{
			sourceLeafProfileByFile: map[uint32]leafPackEncodingProfile{
				vFile1: profZSTD,
				vFile2: profMinLZ,
			},
			defaultLeafProfile: defaultProf,
		}
	}

	t.Run("contiguous_tables_and_window_edge_boundary", func(t *testing.T) {
		ctx := newCtx(profZSTD)

		// Homogeneous 100 pages -> exact [0:32), [32:64), [64:96), [96:100).
		homog := make([]page.LeafLogPtr, 100)
		for i := range homog {
			homog[i] = makeLeafPtr(vFile1, i)
		}
		ranges := ctx.buildLeafPackFrameRanges(homog, 32)
		verifyPartition(t, ranges, len(homog), 32)
		wantHomog := []leafPackFrameRange{
			{start: 0, end: 32, profile: profZSTD},
			{start: 32, end: 64, profile: profZSTD},
			{start: 64, end: 96, profile: profZSTD},
			{start: 96, end: 100, profile: profZSTD},
		}
		if len(ranges) != len(wantHomog) {
			t.Fatalf("homogeneous ranges=%+v, want %+v", ranges, wantHomog)
		}
		for i := range wantHomog {
			if ranges[i] != wantHomog[i] {
				t.Fatalf("homogeneous range[%d]=%+v, want %+v", i, ranges[i], wantHomog[i])
			}
		}

		// Two contiguous tables [A*20, B*40] with k=32 -> 100% pure splits.
		twoTables := make([]page.LeafLogPtr, 0, 60)
		for i := 0; i < 20; i++ {
			twoTables = append(twoTables, makeLeafPtr(vFile1, i))
		}
		for i := 0; i < 40; i++ {
			twoTables = append(twoTables, makeLeafPtr(vFile2, i))
		}
		ranges = ctx.buildLeafPackFrameRanges(twoTables, 32)
		verifyPartition(t, ranges, len(twoTables), 32)
		wantTwo := []leafPackFrameRange{
			{start: 0, end: 20, profile: profZSTD},
			{start: 20, end: 52, profile: profMinLZ},
			{start: 52, end: 60, profile: profMinLZ},
		}
		if len(ranges) != len(wantTwo) {
			t.Fatalf("twoTables ranges=%+v, want %+v", ranges, wantTwo)
		}
		for i := range wantTwo {
			if ranges[i] != wantTwo[i] {
				t.Fatalf("twoTables range[%d]=%+v, want %+v", i, ranges[i], wantTwo[i])
			}
		}

		// Contiguous boundary near window edge: [A*28, B*20] with k=32.
		// B only has 4 pages before windowEnd=32, but continues for 20 pages
		// across the window edge, so we must split cleanly at 28.
		edgeSplit := make([]page.LeafLogPtr, 0, 48)
		for i := 0; i < 28; i++ {
			edgeSplit = append(edgeSplit, makeLeafPtr(vFile1, i))
		}
		for i := 0; i < 20; i++ {
			edgeSplit = append(edgeSplit, makeLeafPtr(vFile2, i))
		}
		ranges = ctx.buildLeafPackFrameRanges(edgeSplit, 32)
		verifyPartition(t, ranges, len(edgeSplit), 32)
		wantEdge := []leafPackFrameRange{
			{start: 0, end: 28, profile: profZSTD},
			{start: 28, end: 48, profile: profMinLZ},
		}
		if len(ranges) != len(wantEdge) {
			t.Fatalf("edgeSplit ranges=%+v, want %+v", ranges, wantEdge)
		}
		for i := range wantEdge {
			if ranges[i] != wantEdge[i] {
				t.Fatalf("edgeSplit range[%d]=%+v, want %+v", i, ranges[i], wantEdge[i])
			}
		}
	})

	t.Run("interleaved_alternating_preserves_full_K_and_deterministic_tie_break", func(t *testing.T) {
		ptrs := make([]page.LeafLogPtr, 64)
		for i := range ptrs {
			if i%2 == 0 {
				ptrs[i] = makeLeafPtr(vFile1, i)
			} else {
				ptrs[i] = makeLeafPtr(vFile2, i)
			}
		}

		for _, tc := range []struct {
			name        string
			defaultProf leafPackEncodingProfile
			wantProf    leafPackEncodingProfile
		}{
			{name: "tie_prefers_default_zstd", defaultProf: profZSTD, wantProf: profZSTD},
			{name: "tie_prefers_default_minlz", defaultProf: profMinLZ, wantProf: profMinLZ},
			{name: "tie_without_default_prefers_first_seen", defaultProf: profRaw, wantProf: profZSTD},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx := newCtx(tc.defaultProf)
				ranges := ctx.buildLeafPackFrameRanges(ptrs, 32)
				verifyPartition(t, ranges, len(ptrs), 32)
				if len(ranges) != 2 {
					t.Fatalf("expected 2 full K=32 frames for 64 alternating pages, got %d: %+v", len(ranges), ranges)
				}
				for i, r := range ranges {
					if r.start != i*32 || r.end != (i+1)*32 || r.profile != tc.wantProf {
						t.Fatalf("range[%d]=%+v, want [%d:%d) %+v", i, r, i*32, (i+1)*32, tc.wantProf)
					}
				}
			})
		}
	})

	t.Run("randomly_interleaved_updates_prevent_micro_frame_fragmentation", func(t *testing.T) {
		ctx := newCtx(profZSTD)
		const k = 32
		minRun := leafPackMinSplitRun(k)

		for _, tc := range []struct {
			name      string
			seed      int64
			probFile1 float64
			maxFrames int
		}{
			{name: "balanced_50_50", seed: 111, probFile1: 0.50, maxFrames: 40},
			{name: "skewed_85_15", seed: 222, probFile1: 0.85, maxFrames: 36},
		} {
			t.Run(tc.name, func(t *testing.T) {
				rng := rand.New(rand.NewSource(tc.seed))
				ptrs := make([]page.LeafLogPtr, 1024)
				for i := range ptrs {
					if rng.Float64() < tc.probFile1 {
						ptrs[i] = makeLeafPtr(vFile1, i)
					} else {
						ptrs[i] = makeLeafPtr(vFile2, i)
					}
				}
				ranges := ctx.buildLeafPackFrameRanges(ptrs, k)
				verifyPartition(t, ranges, len(ptrs), k)
				if len(ranges) > tc.maxFrames {
					t.Fatalf("expected coalesced frames <= %d for 1024 interleaved pages (k=%d), got %d", tc.maxFrames, k, len(ranges))
				}
				for i := 0; i < len(ranges)-1; i++ {
					if frameLen := ranges[i].end - ranges[i].start; frameLen < minRun {
						t.Fatalf("non-final frame[%d] has micro-frame length %d < minRun=%d", i, frameLen, minRun)
					}
				}
				if tc.probFile1 >= 0.80 {
					zstdFrames := 0
					for _, r := range ranges {
						if r.profile == profZSTD {
							zstdFrames++
						}
					}
					if zstdFrames*10 < len(ranges)*9 {
						t.Fatalf("expected >=90%% ZSTD frames under 85/15 skew, got %d/%d", zstdFrames, len(ranges))
					}
				}
			})
		}
	})

	t.Run("mixed_prefix_then_contiguous_table_splits_cleanly", func(t *testing.T) {
		ctx := newCtx(profZSTD)

		// [A*10, B*1, A*5, B*40] with k=32 -> [0:16) A, [16:48) B, [48:56) B.
		ptrs := make([]page.LeafLogPtr, 0, 56)
		for i := 0; i < 10; i++ {
			ptrs = append(ptrs, makeLeafPtr(vFile1, i))
		}
		ptrs = append(ptrs, makeLeafPtr(vFile2, 10))
		for i := 11; i < 16; i++ {
			ptrs = append(ptrs, makeLeafPtr(vFile1, i))
		}
		for i := 16; i < 56; i++ {
			ptrs = append(ptrs, makeLeafPtr(vFile2, i))
		}
		ranges := ctx.buildLeafPackFrameRanges(ptrs, 32)
		verifyPartition(t, ranges, len(ptrs), 32)
		want := []leafPackFrameRange{
			{start: 0, end: 16, profile: profZSTD},
			{start: 16, end: 48, profile: profMinLZ},
			{start: 48, end: 56, profile: profMinLZ},
		}
		if len(ranges) != len(want) {
			t.Fatalf("mixedPrefix ranges=%+v, want %+v", ranges, want)
		}
		for i := range want {
			if ranges[i] != want[i] {
				t.Fatalf("mixedPrefix range[%d]=%+v, want %+v", i, ranges[i], want[i])
			}
		}

		// [A*10, B*1, A*17, B*20] with k=32 -> contiguous B starts at 28
		// (crossing windowEnd=32), so split cleanly at 28: [0:28) A, [28:48) B.
		edgeMixed := make([]page.LeafLogPtr, 0, 48)
		for i := 0; i < 10; i++ {
			edgeMixed = append(edgeMixed, makeLeafPtr(vFile1, i))
		}
		edgeMixed = append(edgeMixed, makeLeafPtr(vFile2, 10))
		for i := 11; i < 28; i++ {
			edgeMixed = append(edgeMixed, makeLeafPtr(vFile1, i))
		}
		for i := 28; i < 48; i++ {
			edgeMixed = append(edgeMixed, makeLeafPtr(vFile2, i))
		}
		ranges = ctx.buildLeafPackFrameRanges(edgeMixed, 32)
		verifyPartition(t, ranges, len(edgeMixed), 32)
		wantEdgeMixed := []leafPackFrameRange{
			{start: 0, end: 28, profile: profZSTD},
			{start: 28, end: 48, profile: profMinLZ},
		}
		if len(ranges) != len(wantEdgeMixed) {
			t.Fatalf("edgeMixed ranges=%+v, want %+v", ranges, wantEdgeMixed)
		}
		for i := range wantEdgeMixed {
			if ranges[i] != wantEdgeMixed[i] {
				t.Fatalf("edgeMixed range[%d]=%+v, want %+v", i, ranges[i], wantEdgeMixed[i])
			}
		}
	})
}

func TestBuildRewriteLeafDictDoesNotTruncateOffsets(t *testing.T) {
	samples := make([][]byte, 64)
	base := bytes.Repeat([]byte("exhaustive-replaceable-owner-leaf-dict|"), 16)
	for i := range samples {
		var buf bytes.Buffer
		for j := 0; j < 6; j++ {
			buf.Write(base)
			fmt.Fprintf(&buf, "%06d-%02d|", i, j)
		}
		samples[i] = buf.Bytes()
	}
	for _, dictBytes := range []int{8 << 10, 16 << 10, 32 << 10} {
		dict, err := buildRewriteLeafDict(samples, dictBytes)
		if err != nil || len(dict) == 0 {
			t.Fatalf("buildRewriteLeafDict(dictBytes=%d): err=%v len=%d", dictBytes, err, len(dict))
		}
		if err := validateRewriteLeafDict(dict); err != nil {
			t.Fatalf("validateRewriteLeafDict(dictBytes=%d, len=%d): %v", dictBytes, len(dict), err)
		}
	}
}
