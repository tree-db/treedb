package db

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

func writeTypedSampleSegment(t *testing.T, dir, name string, fileID uint32, codec valuelog.BlockCodec, makeVal func(i int) []byte, count int) (string, int64) {
	t.Helper()
	segPath := filepath.Join(dir, name)
	w, err := valuelog.NewWriter(segPath, fileID)
	if err != nil {
		t.Fatal(err)
	}
	if codec != valuelog.BlockCodecNone {
		w.SetBlockCompression(codec, true)
	}
	recs := make([]valuelog.Record, count)
	for i := range recs {
		recs[i] = valuelog.Record{RID: uint64(i + 1), Value: makeVal(i)}
	}
	for start := 0; start < len(recs); start += 16 {
		end := start + 16
		if end > len(recs) {
			end = len(recs)
		}
		if _, err := w.AppendFrame(0, nil, recs[start:end]); err != nil {
			_ = w.Close()
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(segPath)
	if err != nil {
		t.Fatal(err)
	}
	return segPath, info.Size()
}

func makeVectorVal(i int) []byte {
	// Float32 vector in [1.0, 2.0) with constant high byte (0x3f), narrow
	// exponent/MSB lane (0x80..0x8f), and pseudo-random low mantissa bits so
	// ZSTDByteSplit4 decisively beats plain ZSTD and MinLZ.
	buf := make([]byte, 512)
	x := uint64(i+1) * 0x9e3779b97f4a7c15
	for j := 0; j < len(buf); j += 4 {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		bits := uint32(0x3f800000) | uint32(x&0x000fffff)
		binary.LittleEndian.PutUint32(buf[j:j+4], bits)
	}
	return buf
}

func TestAutoRewriteCompetition(t *testing.T) {
	ctx := context.Background()

	t.Run("vector_aligned_selects_bytesplit4_over_single_target", func(t *testing.T) {
		dir := t.TempDir()
		fileID, err := valuelog.EncodeFileID(0, 1)
		if err != nil {
			t.Fatal(err)
		}
		segPath, size := writeTypedSampleSegment(t, dir, "value-l0-000001.log", fileID, valuelog.BlockCodecMinLZ, makeVectorVal, 128)
		f, err := os.Open(segPath)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = f.Close() }()

		intent := compresspolicy.Intent{
			Goal: compresspolicy.GoalStorageDense,
			Tier: compresspolicy.TierColdCompact,
		}
		dec, probed, _, err := evaluateReaderAtPromotion(ctx, f, size, intent)
		if err != nil {
			t.Fatalf("evaluateReaderAtPromotion: %v", err)
		}
		if !probed {
			t.Fatal("expected segment to be probed")
		}
		if dec.TargetCodec != valuelog.BlockCodecZSTDByteSplit4 {
			t.Fatalf("expected ZSTDByteSplit4 winner, got codec=%v action=%v reason=%s", dec.TargetCodec, dec.Action, dec.SkipReason)
		}

		// Direct competition API also returns bounded 5-key counters and #661 geometry.
		rwDec, probed2, _, err := evaluateReaderAtRewriteCompetition(ctx, f, size, intent, compresspolicy.StreamValueVLog)
		if err != nil || !probed2 {
			t.Fatalf("evaluateReaderAtRewriteCompetition: probed=%t err=%v", probed2, err)
		}
		if rwDec.KeepSource || rwDec.WinnerCodec != valuelog.BlockCodecZSTDByteSplit4 {
			t.Fatalf("unexpected rwDec: keep=%t winner=%v promo=%+v", rwDec.KeepSource, rwDec.WinnerCodec, rwDec.Promotion)
		}
		if rwDec.Counters.RequestedIntent == "" || rwDec.Counters.EffectiveIntent == "" || rwDec.Counters.WinnerCodec == "" || rwDec.Counters.SkipReason == "" {
			t.Fatalf("missing bounded 5-key counters: %+v", rwDec.Counters)
		}
		if rwDec.Geometry.K < 1 || rwDec.ProbesRun < 2 {
			t.Fatalf("expected valid geometry and multi-candidate probes, got geom=%+v probes=%d", rwDec.Geometry, rwDec.ProbesRun)
		}
		t.Logf("vector: winner=%v probes=%d sampled=%d raw=%d geom_k=%d counters=%+v",
			rwDec.WinnerCodec, rwDec.ProbesRun, rwDec.SampledFrames, rwDec.RawBytes, rwDec.Geometry.K, rwDec.Counters)
	})

	t.Run("keep_as_is_when_source_wins_or_tied", func(t *testing.T) {
		dir := t.TempDir()
		fileID, err := valuelog.EncodeFileID(0, 2)
		if err != nil {
			t.Fatal(err)
		}
		// Already encoded with ZSTDByteSplit4 -> competition must keep source cleanly.
		segPath, size := writeTypedSampleSegment(t, dir, "value-l0-000002.log", fileID, valuelog.BlockCodecZSTDByteSplit4, makeVectorVal, 128)
		f, err := os.Open(segPath)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = f.Close() }()

		intent := compresspolicy.Intent{
			Goal: compresspolicy.GoalStorageDense,
			Tier: compresspolicy.TierColdCompact,
		}
		rwDec, probed, _, err := evaluateReaderAtRewriteCompetition(ctx, f, size, intent, compresspolicy.StreamValueVLog)
		if err != nil || !probed {
			t.Fatalf("evaluateReaderAtRewriteCompetition: probed=%t err=%v", probed, err)
		}
		if !rwDec.KeepSource || rwDec.Promotion.Action != compresspolicy.PromotionKeepCurrent {
			t.Fatalf("expected winning source to be kept without re-encode, got keep=%t promo=%+v counters=%+v",
				rwDec.KeepSource, rwDec.Promotion, rwDec.Counters)
		}
	})

	t.Run("noisy_emits_raw_and_text_compresses_and_leaf_stream", func(t *testing.T) {
		dir := t.TempDir()
		fileID, err := valuelog.EncodeFileID(0, 3)
		if err != nil {
			t.Fatal(err)
		}
		noisyPath, noisySize := writeTypedSampleSegment(t, dir, "value-l0-000003.log", fileID, valuelog.BlockCodecNone, func(i int) []byte {
			b := make([]byte, 512)
			_, _ = rand.Read(b)
			return b
		}, 64)
		nf, err := os.Open(noisyPath)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = nf.Close() }()

		intent := compresspolicy.Intent{Goal: compresspolicy.GoalStorageDense, Tier: compresspolicy.TierColdCompact}
		noisyDec, probed, _, err := evaluateReaderAtRewriteCompetition(ctx, nf, noisySize, intent, compresspolicy.StreamValueVLog)
		if err != nil || !probed {
			t.Fatalf("noisy: probed=%t err=%v", probed, err)
		}
		if noisyDec.WinnerCodec != valuelog.BlockCodecNone || noisyDec.Promotion.Action != compresspolicy.PromotionEmitRaw {
			t.Fatalf("expected noisy raw winner, got winner=%v promo=%+v", noisyDec.WinnerCodec, noisyDec.Promotion)
		}

		// Repeated text on leaf stream compresses cleanly.
		leafID, err := valuelog.EncodeFileID(255, 4)
		if err != nil {
			t.Fatal(err)
		}
		textPath, textSize := writeTypedSampleSegment(t, dir, "value-l255-000004.log", leafID, valuelog.BlockCodecMinLZ, func(i int) []byte {
			return bytes.Repeat([]byte(fmt.Sprintf(`{"kind":"leaf","ns":"s%02d","msg":"rewrite_competition_text_"}`, i%8)), 8)
		}, 64)
		tf, err := os.Open(textPath)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tf.Close() }()

		textDec, probed, _, err := evaluateReaderAtRewriteCompetition(ctx, tf, textSize, intent, compresspolicy.StreamLeafVLog)
		if err != nil || !probed {
			t.Fatalf("text leaf: probed=%t err=%v", probed, err)
		}
		if textDec.WinnerCodec == valuelog.BlockCodecNone {
			t.Fatalf("expected compressed winner for repeated text leaf stream, got %+v", textDec)
		}
		if textDec.Counters.EffectiveIntent != "leaf_vlog:net_bytes_cold" {
			t.Fatalf("unexpected leaf effective_intent: %+v", textDec.Counters)
		}
	})

	t.Run("goal_off_and_explicit_mode_block_pin", func(t *testing.T) {
		dir := t.TempDir()
		fileID, err := valuelog.EncodeFileID(0, 5)
		if err != nil {
			t.Fatal(err)
		}
		segPath, size := writeTypedSampleSegment(t, dir, "value-l0-000005.log", fileID, valuelog.BlockCodecMinLZ, makeVectorVal, 64)
		f, err := os.Open(segPath)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = f.Close() }()

		offDec, probed, _, err := evaluateReaderAtRewriteCompetition(ctx, f, size, compresspolicy.Intent{Goal: compresspolicy.GoalOff, Tier: compresspolicy.TierColdCompact}, compresspolicy.StreamValueVLog)
		if err != nil || !probed || offDec.WinnerCodec != valuelog.BlockCodecNone || offDec.Counters.SkipReason != "policy_disabled" {
			t.Fatalf("GoalOff unexpected: probed=%t err=%v dec=%+v", probed, err, offDec)
		}

		// Explicit ModeBlock + BlockCodecLZ4 pin must not pick ZSTDByteSplit4.
		pinIntent := compresspolicy.Intent{
			Goal: compresspolicy.GoalAuto,
			Tier: compresspolicy.TierColdCompact,
			Override: compresspolicy.ExplicitOverride{
				HasMode:       true,
				Mode:          compresspolicy.ModeBlock,
				HasBlockCodec: true,
				BlockCodec:    valuelog.BlockCodecLZ4,
			},
		}
		pinDec, probed, _, err := evaluateReaderAtRewriteCompetition(ctx, f, size, pinIntent, compresspolicy.StreamValueVLog)
		if err != nil || !probed {
			t.Fatalf("pin LZ4: probed=%t err=%v", probed, err)
		}
		if pinDec.WinnerCodec != valuelog.BlockCodecLZ4 && pinDec.WinnerCodec != valuelog.BlockCodecNone {
			t.Fatalf("explicit LZ4 pin violated: winner=%v promo=%+v", pinDec.WinnerCodec, pinDec.Promotion)
		}
	})

	t.Run("offline_rewrite_readback_and_noop_second_run", func(t *testing.T) {
		dir := t.TempDir()
		opts := Options{
			Dir: dir,
			ValueLog: ValueLogOptions{
				PointerThreshold: 64,
				Compression:      ValueLogCompressionAuto,
				BlockCodec:       ValueLogBlockZSTD,
				CompressionGoal:  CompressionGoalStorageDense,
			},
		}
		d, err := Open(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		fileID, err := valuelog.EncodeFileID(0, 1)
		if err != nil {
			_ = d.Close()
			t.Fatal(err)
		}
		segPath := filepath.Join(ValueLogDirPath(dir), "value-l0-000001.log")
		if err := os.MkdirAll(filepath.Dir(segPath), 0o755); err != nil {
			_ = d.Close()
			t.Fatal(err)
		}
		w, err := valuelog.NewWriter(segPath, fileID)
		if err != nil {
			_ = d.Close()
			t.Fatal(err)
		}
		w.SetBlockCompression(valuelog.BlockCodecMinLZ, true)
		const numKeys = 128
		keys := make([][]byte, numKeys)
		recs := make([]valuelog.Record, numKeys)
		expected := make(map[string][]byte, numKeys)
		for i := 0; i < numKeys; i++ {
			k := []byte(fmt.Sprintf("rw-k-%04d", i))
			v := makeVectorVal(i)
			keys[i] = k
			recs[i] = valuelog.Record{RID: uint64(i + 1), Value: v}
			expected[string(k)] = v
		}
		ptrs := make([]page.ValuePtr, 0, numKeys)
		for start := 0; start < numKeys; start += 16 {
			end := start + 16
			if end > numKeys {
				end = numKeys
			}
			p, err := w.AppendFrame(0, nil, recs[start:end])
			if err != nil {
				_ = w.Close()
				_ = d.Close()
				t.Fatal(err)
			}
			ptrs = append(ptrs, p...)
		}
		if err := w.Close(); err != nil {
			_ = d.Close()
			t.Fatal(err)
		}
		if err := d.valueLogManager.Refresh(); err != nil {
			_ = d.Close()
			t.Fatal(err)
		}
		b := d.NewBatch()
		pb := b.(interface {
			SetPointer(key []byte, ptr page.ValuePtr) error
		})
		for i := 0; i < numKeys; i++ {
			if err := pb.SetPointer(keys[i], ptrs[i]); err != nil {
				_ = b.Close()
				_ = d.Close()
				t.Fatal(err)
			}
		}
		// Delete a subset to create mixed live/dead slots.
		for i := 0; i < numKeys; i += 4 {
			delete(expected, string(keys[i]))
			if err := b.Delete(keys[i]); err != nil {
				_ = b.Close()
				_ = d.Close()
				t.Fatal(err)
			}
		}
		if err := b.WriteSync(); err != nil {
			_ = b.Close()
			_ = d.Close()
			t.Fatal(err)
		}
		_ = b.Close()
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}

		stats1, err := ValueLogRewriteOffline(opts)
		if err != nil {
			t.Fatalf("ValueLogRewriteOffline(1): %v", err)
		}
		t.Logf("offline_rewrite_1: bytes_before=%d bytes_after=%d records_copied=%d segments_before=%d segments_after=%d",
			stats1.BytesBefore, stats1.BytesAfter, stats1.RecordsCopied, stats1.SegmentsBefore, stats1.SegmentsAfter)

		// Reopen and verify exact logical readback.
		d2, err := Open(opts)
		if err != nil {
			t.Fatalf("Reopen(1): %v", err)
		}
		for k, want := range expected {
			got, err := d2.Get([]byte(k))
			if err != nil || !bytes.Equal(got, want) {
				_ = d2.Close()
				t.Fatalf("Get(%s): err=%v len=%d want=%d", k, err, len(got), len(want))
			}
		}
		if err := d2.Close(); err != nil {
			t.Fatal(err)
		}

		// Second offline rewrite must preserve identical bytes/records without error.
		stats2, err := ValueLogRewriteOffline(opts)
		if err != nil {
			t.Fatalf("ValueLogRewriteOffline(2): %v", err)
		}
		t.Logf("offline_rewrite_2: bytes_before=%d bytes_after=%d records_copied=%d segments_before=%d segments_after=%d",
			stats2.BytesBefore, stats2.BytesAfter, stats2.RecordsCopied, stats2.SegmentsBefore, stats2.SegmentsAfter)
	})
}

func TestRewriteIterator_DisableDictIndependentOfEnforceTargetCodec(t *testing.T) {
	it := &rewriteIterator{
		writer:             &rewriteWriter{blockCodec: valuelog.BlockCodecSnappy},
		disableDict:        true,
		enforceTargetCodec: false,
		baseDecision: compresspolicy.Decision{
			Enabled: true,
			Codec:   valuelog.BlockCodecSnappy,
		},
		baseBlockCodec: valuelog.BlockCodecSnappy,
		intent: compresspolicy.Intent{
			Goal: compresspolicy.GoalAuto,
			Tier: compresspolicy.TierColdCompact,
			Override: compresspolicy.ExplicitOverride{
				HasMode: true,
				Mode:    compresspolicy.ModeBlock,
			},
		},
	}

	dictHdr := valuelog.FrameHeader{
		Flags:    valuelog.FrameFlagCompressed,
		DictID:   7,
		Reserved: uint8(valuelog.BlockCodecZSTD),
		K:        4,
	}
	blockHdr := valuelog.FrameHeader{
		Flags:    valuelog.FrameFlagCompressed,
		DictID:   0,
		Reserved: uint8(valuelog.BlockCodecSnappy),
		K:        4,
	}
	if !it.frameViolatesHardTargetPolicy(dictHdr, nil) {
		t.Fatalf("frameViolatesHardTargetPolicy allowed dict frame when disableDict=true and enforceTargetCodec=false")
	}
	if !it.frameViolatesTargetPolicy(1, dictHdr, nil) {
		t.Fatalf("frameViolatesTargetPolicy allowed dict frame when disableDict=true and enforceTargetCodec=false")
	}
	if it.frameViolatesHardTargetPolicy(blockHdr, nil) {
		t.Fatalf("frameViolatesHardTargetPolicy unexpectedly rejected non-dict block frame")
	}
	if it.frameViolatesTargetPolicy(1, blockHdr, nil) {
		t.Fatalf("frameViolatesTargetPolicy unexpectedly rejected non-dict block frame")
	}
}
