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
		codecs1 := scanCompressedFrameCodecs(t, ValueLogDirPath(dir))
		if len(codecs1) == 0 {
			t.Fatal("expected compressed frames after offline rewrite 1")
		}
		for _, c := range codecs1 {
			if c != valuelog.BlockCodecZSTDByteSplit4 {
				t.Fatalf("expected persisted codec ZSTDByteSplit4 after rewrite 1, got %v (all=%v)", c, codecs1)
			}
		}

		// Reopen and verify exact logical readback of live keys and absence of deleted keys.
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
		for i := 0; i < numKeys; i += 4 {
			got, err := d2.Get(keys[i])
			if err != nil || got != nil {
				_ = d2.Close()
				t.Fatalf("deleted key %s still present after rewrite 1: err=%v len=%d", keys[i], err, len(got))
			}
		}
		if err := d2.Close(); err != nil {
			t.Fatal(err)
		}

		// Second offline rewrite must preserve identical bytes, record count, and codec.
		stats2, err := ValueLogRewriteOffline(opts)
		if err != nil {
			t.Fatalf("ValueLogRewriteOffline(2): %v", err)
		}
		t.Logf("offline_rewrite_2: bytes_before=%d bytes_after=%d records_copied=%d segments_before=%d segments_after=%d",
			stats2.BytesBefore, stats2.BytesAfter, stats2.RecordsCopied, stats2.SegmentsBefore, stats2.SegmentsAfter)
		if stats2.BytesBefore != stats1.BytesAfter || stats2.BytesAfter != stats2.BytesBefore || stats2.RecordsCopied != len(codecs1) || stats2.RecordsCopied >= stats1.RecordsCopied {
			t.Fatalf("second offline rewrite did not copy the %d grouped frame(s) verbatim: stats1=%+v stats2=%+v", len(codecs1), stats1, stats2)
		}
		codecs2 := scanCompressedFrameCodecs(t, ValueLogDirPath(dir))
		if len(codecs2) != len(codecs1) {
			t.Fatalf("frame count changed on rewrite 2: %d -> %d", len(codecs1), len(codecs2))
		}
		for i, c := range codecs2 {
			if c != valuelog.BlockCodecZSTDByteSplit4 {
				t.Fatalf("expected persisted codec ZSTDByteSplit4 after rewrite 2 frame %d, got %v", i, c)
			}
		}
		d3, err := Open(opts)
		if err != nil {
			t.Fatalf("Reopen(2): %v", err)
		}
		for k, want := range expected {
			got, err := d3.Get([]byte(k))
			if err != nil || !bytes.Equal(got, want) {
				_ = d3.Close()
				t.Fatalf("Get(%s) after rewrite 2: err=%v len=%d want=%d", k, err, len(got), len(want))
			}
		}
		for i := 0; i < numKeys; i += 4 {
			got, err := d3.Get(keys[i])
			if err != nil || got != nil {
				_ = d3.Close()
				t.Fatalf("deleted key %s still present after rewrite 2: err=%v len=%d", keys[i], err, len(got))
			}
		}
		if err := d3.Close(); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("sealed_bytesplit4_cache_preserves_codec", func(t *testing.T) {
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
		defer func() { _ = d.Close() }()
		fileID, err := valuelog.EncodeFileID(0, 9)
		if err != nil {
			t.Fatal(err)
		}
		vlogDir := ValueLogDirPath(dir)
		if err := os.MkdirAll(vlogDir, 0o755); err != nil {
			t.Fatal(err)
		}
		writeTypedSampleSegment(t, vlogDir, "value-l0-000009.log", fileID, valuelog.BlockCodecMinLZ, makeVectorVal, 128)
		if err := d.valueLogManager.Refresh(); err != nil {
			t.Fatalf("Refresh: %v", err)
		}
		set := d.valueLogManager.CurrentSetNoRefresh()
		defer d.valueLogManager.Release(set)
		vf := set.Files[fileID]
		if vf == nil {
			t.Fatalf("missing valuelog.File for fileID=%d", fileID)
		}

		intent := compresspolicy.Intent{
			Goal: compresspolicy.GoalStorageDense,
			Tier: compresspolicy.TierColdCompact,
		}
		dec1, probed1, err := evaluateValueLogFilePromotion(ctx, vf, intent)
		if err != nil || !probed1 {
			t.Fatalf("eval 1: probed=%t err=%v", probed1, err)
		}
		dec2, probed2, err := evaluateValueLogFilePromotion(ctx, vf, intent)
		if err != nil || !probed2 {
			t.Fatalf("eval 2: probed=%t err=%v", probed2, err)
		}
		if dec1.TargetCodec != valuelog.BlockCodecZSTDByteSplit4 {
			t.Fatalf("eval 1 expected ZSTDByteSplit4, got %+v", dec1)
		}
		if dec2.Action != dec1.Action || dec2.TargetCodec != dec1.TargetCodec || dec2.TargetZSTDLevel != dec1.TargetZSTDLevel {
			t.Fatalf("sealed promotion eval diverged: dec1=%+v dec2=%+v", dec1, dec2)
		}
	})

	t.Run("mixed_raw_dominant_keeps_source_over_uniform_encodings", func(t *testing.T) {
		dir := t.TempDir()
		fileID, err := valuelog.EncodeFileID(0, 10)
		if err != nil {
			t.Fatal(err)
		}
		segPath := filepath.Join(dir, "value-l0-000010.log")
		w, err := valuelog.NewWriter(segPath, fileID)
		if err != nil {
			t.Fatal(err)
		}
		// Majority raw incompressible frames so CurrentCodec == BlockCodecNone,
		// paired with highly compressible ZSTD frames so CurrentStoredBytes
		// strictly beats both uniform all-raw and uniform compressed encodings.
		rid := uint64(1)
		w.SetBlockCompression(valuelog.BlockCodecNone, false)
		for f := 0; f < 5; f++ {
			recs := make([]valuelog.Record, 8)
			for i := range recs {
				b := make([]byte, 1024)
				_, _ = rand.Read(b)
				recs[i] = valuelog.Record{RID: rid, Value: b}
				rid++
			}
			if _, err := w.AppendFrame(0, nil, recs); err != nil {
				_ = w.Close()
				t.Fatal(err)
			}
		}
		w.SetBlockCompression(valuelog.BlockCodecZSTD, true)
		for f := 0; f < 3; f++ {
			recs := make([]valuelog.Record, 8)
			for i := range recs {
				recs[i] = valuelog.Record{RID: rid, Value: bytes.Repeat([]byte("highly-compressible-mixed-segment-text-"), 32)}
				rid++
			}
			if _, err := w.AppendFrame(0, nil, recs); err != nil {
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
		f, err := os.Open(segPath)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = f.Close() }()

		intent := compresspolicy.Intent{
			Goal: compresspolicy.GoalStorageDense,
			Tier: compresspolicy.TierColdCompact,
		}
		rwDec, probed, _, err := evaluateReaderAtRewriteCompetition(ctx, f, info.Size(), intent, compresspolicy.StreamValueVLog)
		if err != nil || !probed {
			t.Fatalf("mixed raw-dominant: probed=%t err=%v", probed, err)
		}
		if !rwDec.KeepSource || rwDec.Promotion.Action != compresspolicy.PromotionKeepCurrent {
			t.Fatalf("expected mixed raw-dominant segment to be kept as-is, got keep=%t promo=%+v comp=%+v",
				rwDec.KeepSource, rwDec.Promotion, rwDec.Competition)
		}
	})
}

func scanCompressedFrameCodecs(t *testing.T, vlogDir string) []valuelog.BlockCodec {
	t.Helper()
	entries, err := os.ReadDir(vlogDir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", vlogDir, err)
	}
	var codecs []valuelog.BlockCodec
	for _, ent := range entries {
		if ent.IsDir() || filepath.Ext(ent.Name()) != ".log" {
			continue
		}
		data, err := os.ReadFile(filepath.Join(vlogDir, ent.Name()))
		if err != nil {
			t.Fatalf("ReadFile(%s): %v", ent.Name(), err)
		}
		off := 0
		for off+valuelog.HeaderSize <= len(data) {
			valLen := int(binary.LittleEndian.Uint32(data[off+16 : off+20]))
			end := off + valuelog.HeaderSize + valLen
			if valLen <= 0 || end > len(data) {
				break
			}
			if data[off+5]&1 != 0 {
				hdr, _, _, _, decErr := valuelog.DecodeFrame(data[off+valuelog.HeaderSize : end])
				if decErr != nil {
					t.Fatalf("DecodeFrame(%s@%d): %v", ent.Name(), off, decErr)
				}
				if hdr.Flags&valuelog.FrameFlagCompressed != 0 {
					codecs = append(codecs, valuelog.BlockCodec(hdr.Reserved))
				}
			}
			off = end
		}
	}
	return codecs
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

func TestRewriteCompetition_ZSTDMinExtraSaveThreshold(t *testing.T) {
	const minSave = compresspolicy.PromotionMinCompressibilitySave
	// Savings between 0.5% cold hysteresis and 3.0% PromotionTarget minExtraSave
	// must keep the incumbent rather than trigger a ZSTD upgrade.
	if got := zstdMinExtraSaveAction(valuelog.BlockCodecMinLZ, 10000, 10000, 20000, 9850, 0.03, minSave); got != "keep_incumbent" {
		t.Fatalf("1.5%% save vs MinLZ incumbent = %q, want keep_incumbent", got)
	}
	if got := zstdMinExtraSaveAction(valuelog.BlockCodecZSTD, 10000, 10500, 20000, 9850, 0.03, minSave); got != "keep_incumbent" {
		t.Fatalf("1.5%% save vs ZSTD incumbent = %q, want keep_incumbent", got)
	}
	// Savings >= 3.0% pass the upgrade gate.
	if got := zstdMinExtraSaveAction(valuelog.BlockCodecMinLZ, 10000, 10000, 20000, 9650, 0.03, minSave); got != "" {
		t.Fatalf("3.5%% save vs MinLZ incumbent = %q, want upgrade allowed", got)
	}
	// When source is raw but MinLZ already compresses well (>= 5%) and ZSTD only
	// beats MinLZ by 1.5%, keep MinLZ instead of promoting to ZSTD.
	if got := zstdMinExtraSaveAction(valuelog.BlockCodecNone, 20000, 10000, 20000, 9850, 0.03, minSave); got != "keep_minlz" {
		t.Fatalf("1.5%% extra over eligible MinLZ from raw = %q, want keep_minlz", got)
	}
	// When MinLZ only saves 4% (< 5% MinCompressibilitySave) and ZSTD saves 6%
	// (only ~2.08% extra over MinLZ), do NOT fall back to ineligible MinLZ.
	if got := zstdMinExtraSaveAction(valuelog.BlockCodecNone, 10000, 9600, 10000, 9400, 0.03, minSave); got != "" {
		t.Fatalf("4%% MinLZ vs 6%% ZSTD = %q, want upgrade allowed (empty)", got)
	}
}

func TestRewriteCompetition_SparseCodecUpgradeRejectsRawWinnerOnZeroStaleMinLZ(t *testing.T) {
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
	defer func() { _ = d.Close() }()

	fileID, err := valuelog.EncodeFileID(0, 11)
	if err != nil {
		t.Fatal(err)
	}
	vlogDir := ValueLogDirPath(dir)
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatal(err)
	}
	// One compressible MinLZ frame (so hasMinLZ=true) plus incompressible random
	// frames (so competition selects PromotionEmitRaw with ShouldRewrite=true).
	segPath := filepath.Join(vlogDir, "value-l0-000011.log")
	w, err := valuelog.NewWriter(segPath, fileID)
	if err != nil {
		t.Fatal(err)
	}
	w.SetBlockCompression(valuelog.BlockCodecMinLZ, true)
	rid := uint64(1)
	for f := 0; f < 10; f++ {
		recs := make([]valuelog.Record, 8)
		for i := range recs {
			var v []byte
			if f == 0 {
				v = bytes.Repeat([]byte("minlz-marker-compressible-"), 32)
			} else {
				v = make([]byte, 512)
				_, _ = rand.Read(v)
			}
			recs[i] = valuelog.Record{RID: rid, Value: v}
			rid++
		}
		if _, err := w.AppendFrame(0, nil, recs); err != nil {
			_ = w.Close()
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := d.valueLogManager.Refresh(); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	set := d.valueLogManager.CurrentSetNoRefresh()
	defer d.valueLogManager.Release(set)
	vf := set.Files[fileID]
	if vf == nil {
		t.Fatalf("missing valuelog.File for fileID=%d", fileID)
	}
	info, err := os.Stat(segPath)
	if err != nil {
		t.Fatal(err)
	}
	intent := compresspolicy.Intent{
		Goal: compresspolicy.GoalStorageDense,
		Tier: compresspolicy.TierColdCompact,
	}
	liveByID := map[uint32]int64{fileID: info.Size()}
	selected, stats, err := selectRewriteSourceSegmentsWithStatsForCodec(
		context.Background(),
		ValueLogRewriteOnlineOptions{
			CodecUpgradeToZSTD: true,
			compressionTier:    compresspolicy.TierColdCompact,
			promotionIntent:    &intent,
		},
		map[uint32]*valuelog.File{fileID: vf},
		nil,
		liveByID,
		true,
	)
	if err != nil {
		t.Fatalf("selectRewriteSourceSegmentsWithStatsForCodec: %v", err)
	}
	if len(selected) != 0 {
		t.Fatalf("zero-stale MinLZ segment must not be admitted for sparse ZSTD upgrade when winner is raw/non-ZSTD; selected=%v stats=%+v", selected, stats)
	}
	if stats.codecUpgradeSkippedIncompressible == 0 && stats.codecUpgradeSkippedPareto == 0 {
		t.Fatalf("expected skip stat recorded, got %+v", stats)
	}
}

func TestRewriteCompetition_GeometryUsesTotalRecordsAndPropagatesToWriter(t *testing.T) {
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
	defer func() { _ = d.Close() }()

	fileID, err := valuelog.EncodeFileID(0, 12)
	if err != nil {
		t.Fatal(err)
	}
	vlogDir := ValueLogDirPath(dir)
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatal(err)
	}
	_, size := writeTypedSampleSegment(t, vlogDir, "value-l0-000012.log", fileID, valuelog.BlockCodecMinLZ, makeVectorVal, 128)
	if err := d.valueLogManager.Refresh(); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	set := d.valueLogManager.CurrentSetNoRefresh()
	defer d.valueLogManager.Release(set)
	vf := set.Files[fileID]
	if vf == nil {
		t.Fatalf("missing valuelog.File for fileID=%d", fileID)
	}
	intent := compresspolicy.Intent{
		Goal: compresspolicy.GoalStorageDense,
		Tier: compresspolicy.TierColdCompact,
	}
	rwDec, probed, err := evaluateValueLogFileRewriteCompetition(context.Background(), vf, intent, compresspolicy.StreamValueVLog)
	if err != nil || !probed {
		t.Fatalf("evaluateValueLogFileRewriteCompetition: probed=%t err=%v", probed, err)
	}
	// Verify TotalRecords (128) was passed instead of SampledFrames (8).
	wantGeom := valuelog.ChooseFrameGeometry(valuelog.FrameGeometryBudget{
		Records:               128,
		RawPayloadBytes:       int(rwDec.RawBytes),
		TargetCompressedBytes: valuelog.NormalizeBlockTargetCompressedBytes(0),
		ObservedRatio:         rwDec.Competition.NetRatio,
		Codec:                 rwDec.WinnerCodec,
		PointReadTrace:        false,
	})
	if rwDec.Geometry.K != wantGeom.K {
		t.Fatalf("Geometry.K=%d != expected for TotalRecords=128 (K=%d); sampledFrames=%d size=%d",
			rwDec.Geometry.K, wantGeom.K, rwDec.SampledFrames, size)
	}

	it := &rewriteIterator{
		vlogs:              set,
		writer:             &rewriteWriter{blockCodec: valuelog.BlockCodecZSTD},
		intent:             intent,
		enforceTargetCodec: true,
		baseDecision: compresspolicy.Decision{
			Enabled: true,
			Codec:   valuelog.BlockCodecZSTD,
		},
		baseBlockCodec: valuelog.BlockCodecZSTD,
	}
	baseLeafMaxK := it.writer.leafBatchMaxK()
	if _, err := it.configureWriterForSegment(fileID); err != nil {
		t.Fatalf("configureWriterForSegment: %v", err)
	}
	if it.writer.segmentValueBatchMaxKLimit != rwDec.Geometry.K {
		t.Fatalf("writer segmentValueBatchMaxKLimit=%d, want Geometry.K=%d", it.writer.segmentValueBatchMaxKLimit, rwDec.Geometry.K)
	}
	if it.writer.blockBatchMaxKLimit != 0 {
		t.Fatalf("configureWriterForSegment mutated blockBatchMaxKLimit=%d", it.writer.blockBatchMaxKLimit)
	}
	if got := it.writer.leafBatchMaxK(); got != baseLeafMaxK {
		t.Fatalf("segmentValueBatchMaxKLimit shrank leafBatchMaxK: got %d want %d", got, baseLeafMaxK)
	}
	largeFrameHdr := valuelog.FrameHeader{
		Flags:    valuelog.FrameFlagCompressed,
		Reserved: uint8(valuelog.BlockCodecZSTD),
		K:        uint8(rwDec.Geometry.K + 1),
	}
	if it.frameViolatesHardTargetPolicy(largeFrameHdr, nil) {
		t.Fatalf("segmentValueBatchMaxKLimit leaked into frameViolatesHardTargetPolicy")
	}
	entry := it.segmentPromotions[fileID]
	if entry.geometry.K != rwDec.Geometry.K || entry.counters.WinnerCodec == "" {
		t.Fatalf("expected geometry & counters cached on segmentPromotionCacheEntry, got %+v", entry)
	}
	// Switching to an unprobed file must clear segmentValueBatchMaxKLimit without leaking.
	if _, err := it.configureWriterForSegment(99999); err != nil {
		t.Fatalf("configureWriterForSegment(unprobed): %v", err)
	}
	if it.writer.segmentValueBatchMaxKLimit != 0 {
		t.Fatalf("unprobed segment leaked segmentValueBatchMaxKLimit=%d", it.writer.segmentValueBatchMaxKLimit)
	}
}
