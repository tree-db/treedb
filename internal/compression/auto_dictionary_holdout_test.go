package compression

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	mrand "math/rand"
	"testing"
	"time"

	"github.com/pierrec/lz4/v4"
	"github.com/tree-db/compress/zstd"
	"github.com/tree-db/minlz"
)

// makeSharedVocabRecords builds structured short records whose boilerplate is
// drawn from a shared ~12 KiB vocabulary (simulating multi-field JSON/event
// rows where each record references only a small slice of the schema).
// Small groups (K=1..4) benefit strongly from a trained dictionary because
// cross-record matches exceed a single small frame, while the dictionary's own
// retained bytes dominate until the stable population grows large enough.
func makeSharedVocabRecords(seed int64, count int, vocabSeed string) [][]byte {
	rng := mrand.New(mrand.NewSource(seed))
	const vocabCount = 64
	vocab := make([][]byte, vocabCount)
	for i := 0; i < vocabCount; i++ {
		vocab[i] = []byte(fmt.Sprintf(
			`"%s_field_%02d":{"region":"cluster-%02d","owner":"svc-%02d","tier":"gold-%02d","schema":"v%02d-metrics-envelope"},`,
			vocabSeed, i, i%16, i%24, i%8, i%5,
		))
	}
	records := make([][]byte, count)
	for i := 0; i < count; i++ {
		var buf bytes.Buffer
		buf.WriteByte('{')
		a := rng.Intn(vocabCount)
		b := rng.Intn(vocabCount)
		buf.Write(vocab[a])
		buf.Write(vocab[b])
		fmt.Fprintf(&buf, `"id":%08d,"ts":%d}`, i, 1700000000+i*13)
		records[i] = buf.Bytes()
	}
	return records
}

// measureEvalSplitLegacy mirrors Trainer.train's byte-balanced split so the
// test can independently verify both the legacy ratio and the net margin
// against the best legal non-dict block codec on the exact same holdout groups.
func measureEvalSplitLegacy(samples [][]byte) (trainSamples, evalSamples [][]byte, trainRaw, evalRaw int) {
	trainSamples = make([][]byte, 0, (len(samples)+1)/2)
	evalSamples = make([][]byte, 0, len(samples)/2)
	for i, sample := range samples {
		if len(sample) == 0 {
			continue
		}
		rem := len(samples) - i
		needTrain := 4 - len(trainSamples)
		needEval := 4 - len(evalSamples)
		var assignTrain bool
		switch {
		case needTrain > 0 && rem <= needTrain:
			assignTrain = true
		case needEval > 0 && rem <= needEval:
			assignTrain = false
		case trainRaw < evalRaw:
			assignTrain = true
		case evalRaw < trainRaw:
			assignTrain = false
		default:
			assignTrain = len(trainSamples) <= len(evalSamples)
		}
		if assignTrain {
			trainSamples = append(trainSamples, sample)
			trainRaw += len(sample)
		} else {
			evalSamples = append(evalSamples, sample)
			evalRaw += len(sample)
		}
	}
	return trainSamples, evalSamples, trainRaw, evalRaw
}

func testBestNoDictBytes(samples [][]byte, k int) (codec string, best int64, rawTotal int64) {
	const (
		valueLogRecordHeaderBytes = 20
		valueLogFrameHeaderBytes  = 12
	)
	n := (len(samples) / k) * k
	if n == 0 {
		return "raw", 0, 0
	}
	batches := n / k
	metaPerBatch := int64(valueLogRecordHeaderBytes + valueLogFrameHeaderBytes + (k * 8) + ((k + 1) * 4))
	var (
		minlzTotal int64
		lz4Total   int64
		zstdTotal  int64
		encBuf     []byte
	)
	zEnc, _ := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1), zstd.WithEncoderCRC(false))
	if zEnc != nil {
		defer zEnc.Close()
	}
	for b := 0; b < batches; b++ {
		var concat bytes.Buffer
		for i := b * k; i < (b+1)*k; i++ {
			concat.Write(samples[i])
			rawTotal += int64(len(samples[i]))
		}
		src := concat.Bytes()

		if need := minlz.MaxEncodedLen(len(src)); need >= 0 {
			if cap(encBuf) < need {
				encBuf = make([]byte, need)
			}
			out, err := minlz.Encode(encBuf[:need], src, minlz.LevelFastest)
			if err == nil {
				minlzTotal += int64(len(out)) + metaPerBatch
			} else {
				minlzTotal += int64(len(src)) + metaPerBatch
			}
		} else {
			minlzTotal += int64(len(src)) + metaPerBatch
		}

		bound := lz4.CompressBlockBound(len(src))
		if cap(encBuf) < bound {
			encBuf = make([]byte, bound)
		}
		if sz, err := lz4.CompressBlock(src, encBuf[:bound], nil); err == nil && sz > 0 {
			lz4Total += int64(sz) + metaPerBatch
		} else {
			lz4Total += int64(len(src)) + metaPerBatch
		}

		if zEnc != nil {
			zOut := zEnc.EncodeAll(src, encBuf[:0])
			zstdTotal += int64(len(zOut)) + metaPerBatch
		} else {
			zstdTotal += int64(len(src)) + metaPerBatch
		}
	}
	codec = "raw"
	best = rawTotal
	if minlzTotal < best {
		codec, best = "minlz", minlzTotal
	}
	if lz4Total < best {
		codec, best = "lz4", lz4Total
	}
	if zstdTotal < best {
		codec, best = "zstd", zstdTotal
	}
	return codec, best, rawTotal
}

func TestAutoDictionaryHoldout(t *testing.T) {
	t.Run("small_population_rejected_then_grown_admitted", func(t *testing.T) {
		// Small stable cohort: ~48 records (~11 KiB total, ~5.5 KiB eval).
		// Legacy evaluator sees dict frames compress well below raw, but once
		// retained dictionary bytes + best legal non-dict codec on the same
		// held-out groups are counted, the net margin is negative.
		smallSamples := makeSharedVocabRecords(42, 48, "acct")
		_, evalSmall, _, _ := measureEvalSplitLegacy(smallSamples)

		tr := NewTrainer(TrainConfig{
			TrainBytes:     16 << 10,
			DictBytes:      8 << 10,
			MinRecords:     8,
			MaxRecordBytes: 4 << 10,
			SampleStride:   1,
		}, Config{Kind: KindZSTD, Level: zstd.SpeedFastest}, false, false)
		if tr == nil {
			t.Fatal("NewTrainer returned nil")
		}
		defer tr.Close()
		tr.SetAutotuneCandidates([]int{1, 2, 4}, []int{8 << 10}, []int{8 << 10})

		tr.train(smallSamples, 8<<10, zstd.SpeedFastest, 1)

		// Capture legacy vs net margin on the same small holdout independently.
		trainSmall, _, _, _ := measureEvalSplitLegacy(smallSamples)
		histSmall := buildStridedHistory(trainSmall, len(bytes.Join(trainSmall, nil))/4)
		legacyDict, err := buildAndValidateDict(2, trainSmall, histSmall, zstd.SpeedFastest, nil, nil)
		if err != nil {
			t.Fatalf("buildAndValidateDict(small): %v", err)
		}
		payload, meta, raw, _ := batchTotals(legacyDict, evalSmall, 4, 1.0)
		legacyRatio := float64(payload+meta) / float64(raw)
		noDictCodec, noDictBytes, rawBytes := testBestNoDictBytes(evalSmall, 4)
		totalSmall := int64(0)
		for _, s := range smallSamples {
			totalSmall += int64(len(s))
		}
		amortizedSmall := (int64(len(legacyDict))*rawBytes + totalSmall - 1) / totalSmall
		netSmallMargin := noDictBytes - (int64(payload+meta) + amortizedSmall)
		t.Logf("small_cohort: raw=%d dict_bytes=%d dict_frame=%d legacy_ratio=%.3f best_nodict=%s:%d amortized_dict=%d net_margin=%d",
			rawBytes, len(legacyDict), payload+meta, legacyRatio, noDictCodec, noDictBytes, amortizedSmall, netSmallMargin)

		if legacyRatio >= 1.0 {
			t.Fatalf("test fixture did not produce positive legacy savings: legacy_ratio=%.3f", legacyRatio)
		}
		if netSmallMargin >= 0 {
			t.Fatalf("test fixture did not produce negative net margin on small cohort: net_margin=%d", netSmallMargin)
		}
		if p, ok := tr.ActiveProfile(); ok && p != nil {
			t.Fatalf("small cohort published dictionary despite negative net margin (legacy_ratio=%.3f best_nodict=%s:%d dict_bytes=%d net_margin=%d)",
				legacyRatio, noDictCodec, noDictBytes, len(p.Dict), netSmallMargin)
		}

		// Now grow the stable population from the same distribution so the
		// amortized retained dictionary cost shrinks well below per-record
		// savings vs the best non-dict block codec.
		largeSamples := makeSharedVocabRecords(42, 1024, "acct")
		totalLarge := uint64(0)
		for _, s := range largeSamples {
			totalLarge += uint64(len(s))
		}
		tr.totalBytesSeen.Store(totalLarge * 4)
		tr.totalRecordsSeen.Store(uint64(len(largeSamples) * 4))
		tr.lastRejectTime.Store(time.Time{})
		tr.consecutiveLosses.Store(0)
		tr.train(largeSamples, 8<<10, zstd.SpeedFastest, 2)

		p, ok := tr.ActiveProfile()
		if !ok || p == nil {
			t.Fatalf("expected grown stable population to admit dictionary (reject=%s)", tr.Stats().ProfileRejectReason)
		}
		if p.HoldoutNetMarginBytes <= 0 {
			t.Fatalf("expected positive HoldoutNetMarginBytes on admitted dict, got %d", p.HoldoutNetMarginBytes)
		}
		t.Logf("grown_cohort_admitted: dict_bytes=%d k=%d holdout_raw=%d dict_stored=%d best_nodict=%s:%d amortized_dict=%d net_margin=%d",
			p.DictBytes, p.K, p.HoldoutRawBytes, p.HoldoutDictStoredBytes, p.HoldoutBestNoDictCodec, p.HoldoutBestNoDictBytes, p.HoldoutAmortizedDictBytes, p.HoldoutNetMarginBytes)
	})

	t.Run("overfit_control_rejected", func(t *testing.T) {
		// Train on structured records, evaluate on a completely disjoint
		// out-of-sample distribution (different structure/bytes) through the
		// exact same ChooseKForDictOptions + maybeAcceptProfile gate used by train.
		trainPart := makeSharedVocabRecords(7, 32, "trainonly")
		evalPart := make([][]byte, 32)
		for i := range evalPart {
			buf := make([]byte, len(trainPart[i]))
			if _, err := rand.Read(buf); err != nil {
				t.Fatalf("rand.Read: %v", err)
			}
			evalPart[i] = buf
		}
		hist := buildStridedHistory(trainPart, len(bytes.Join(trainPart, nil))/4)
		dict, err := buildAndValidateDict(1, trainPart, hist, zstd.SpeedFastest, nil, nil)
		if err != nil {
			t.Fatalf("buildAndValidateDict: %v", err)
		}
		p := ChooseKForDictOptions(dict, evalPart, ChooseKOptions{
			CandidateK:         []int{1, 2, 4},
			EncodeNsPerRawByte: 1.0,
			DecodeNsPerRawByte: 1.0,
		})
		if p == nil {
			t.Fatal("ChooseKForDictOptions returned nil")
		}
		p.HoldoutExpectedUsefulBytes = 1 << 20
		p.HoldoutAmortizedDictBytes = ceilMulDivInt64(int64(len(dict)), p.HoldoutRawBytes, 1<<20)
		p.HoldoutMinSavingsRatio = DefaultTrainMinSavingsRatio
		p.HoldoutNetMarginBytes = p.HoldoutBestNoDictBytes - (p.HoldoutDictStoredBytes + p.HoldoutAmortizedDictBytes)

		tr := NewTrainer(TrainConfig{
			TrainBytes:          32 << 10,
			DictBytes:           8 << 10,
			MinRecords:          8,
			MaxRecordBytes:      4 << 10,
			SampleStride:        1,
			ExpectedUsefulBytes: 1 << 20,
		}, Config{Kind: KindZSTD, Level: zstd.SpeedFastest}, false, false)
		if tr == nil {
			t.Fatal("NewTrainer returned nil")
		}
		defer tr.Close()
		tr.maybeAcceptProfile(p, evalPart)
		if got, ok := tr.ActiveProfile(); ok && got != nil {
			t.Fatalf("overfit disjoint cohort should not admit dict, got total_ratio=%.3f net_margin=%d",
				got.TotalRatio, got.HoldoutNetMarginBytes)
		}
	})

	t.Run("noise_control_rejected_and_cools_down", func(t *testing.T) {
		samples := make([][]byte, 48)
		for i := range samples {
			buf := make([]byte, 512)
			if _, err := rand.Read(buf); err != nil {
				t.Fatalf("rand.Read: %v", err)
			}
			binary.LittleEndian.PutUint32(buf[:4], uint32(i))
			samples[i] = buf
		}
		tr := NewTrainer(TrainConfig{
			TrainBytes:          32 << 10,
			DictBytes:           8 << 10,
			MinRecords:          8,
			MaxRecordBytes:      4 << 10,
			SampleStride:        1,
			ExpectedUsefulBytes: 1 << 20,
		}, Config{Kind: KindZSTD, Level: zstd.SpeedFastest}, false, false)
		if tr == nil {
			t.Fatal("NewTrainer returned nil")
		}
		defer tr.Close()
		tr.SetAutotuneCandidates([]int{1, 2, 4}, []int{8 << 10}, []int{8 << 10})
		tr.train(samples, 8<<10, zstd.SpeedFastest, 1)
		if p, ok := tr.ActiveProfile(); ok && p != nil {
			t.Fatalf("random noise cohort must not admit dictionary, got ratio=%.3f", p.TotalRatio)
		}
		if tr.Stats().ProfileRejects == 0 {
			t.Fatalf("expected noise rejection counter > 0")
		}
		if tr.allowRetrain(time.Now()) {
			t.Fatalf("expected cooldown after holdout rejection")
		}
	})

	t.Run("drift_preserves_usable_incumbent_and_cools_down", func(t *testing.T) {
		tr := NewTrainer(TrainConfig{
			TrainBytes:          32 << 10,
			DictBytes:           8 << 10,
			MinRecords:          8,
			MaxRecordBytes:      4 << 10,
			SampleStride:        1,
			ExpectedUsefulBytes: 2 << 20,
			LossCooldown:        5 * time.Second,
		}, Config{Kind: KindZSTD, Level: zstd.SpeedFastest}, false, false)
		if tr == nil {
			t.Fatal("NewTrainer returned nil")
		}
		defer tr.Close()
		tr.SetAutotuneCandidates([]int{1, 2, 4}, []int{8 << 10}, []int{8 << 10})

		samplesA := makeSharedVocabRecords(101, 512, "alpha")
		tr.train(samplesA, 8<<10, zstd.SpeedFastest, 1)
		incA, ok := tr.ActiveProfile()
		if !ok || incA == nil {
			t.Fatalf("expected initial stable population A to admit incumbent (reject=%s)", tr.Stats().ProfileRejectReason)
		}

		// Inject noise drift + degraded signal: incumbent A must remain intact and usable.
		noise := make([][]byte, 48)
		for i := range noise {
			buf := make([]byte, 512)
			_, _ = rand.Read(buf)
			noise[i] = buf
		}
		tr.forceNextTrain.Store(true)
		tr.train(noise, 8<<10, zstd.SpeedFastest, 2)
		afterNoise, ok := tr.ActiveProfile()
		if !ok || afterNoise == nil || afterNoise.DictHash != incA.DictHash {
			t.Fatalf("failed/noise drift corrupted usable incumbent A")
		}

		// Stable drifted population B: after cooldown expires and enough bytes
		// accrue, incumbent A is re-evaluated on B and replaced by better B.
		samplesB := makeSharedVocabRecords(202, 512, "bravo")
		tr.totalBytesSeen.Add(16 << 20)
		tr.totalRecordsSeen.Add(100_000)
		tr.lastAcceptTime.Store(time.Now().Add(-10 * time.Minute))
		tr.lastRejectTime.Store(time.Now().Add(-10 * time.Minute))
		tr.rollingRatioCur.Store(0)
		tr.degraded.Store(true)
		tr.train(samplesB, 8<<10, zstd.SpeedFastest, 3)
		afterB, ok := tr.ActiveProfile()
		if !ok || afterB == nil {
			t.Fatalf("expected usable profile after B")
		}
		if afterB.DictHash == incA.DictHash {
			t.Fatalf("expected rotation from stale incumbent A to better population B dict")
		}
	})
}
