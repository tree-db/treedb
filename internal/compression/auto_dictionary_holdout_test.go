package compression

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	mrand "math/rand"
	"testing"
	"testing/synctest"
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
			EncodeNsPerRawByte:  1.0,
			DecodeNsPerRawByte:  1.0,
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

func TestAutoDictionaryHoldout_SharedBoundedHoldoutHeterogeneousCorpus(t *testing.T) {
	// Build a heterogeneous corpus whose raw size (>256 KiB) exceeds
	// maxChooseKEvalBytes (128 KiB): structured records matching dict A
	// interleaved with records matching dict B. Verify ChooseKForDictOptions
	// with PreboundedEval and maybeAcceptProfile compare incumbent and
	// candidate over the exact same bounded records, including differing K.
	records := make([][]byte, 0, 256)
	aSet := makeSharedVocabRecords(11, 128, "alpha_hetero")
	bSet := makeSharedVocabRecords(22, 128, "bravo_hetero")
	for i := 0; i < 128; i++ {
		// Pad each record to ~1 KiB so 256 records > 256 KiB (> 128 KiB budget).
		pad := bytes.Repeat([]byte("x"), 900)
		records = append(records, append(append([]byte(nil), aSet[i]...), pad...))
		records = append(records, append(append([]byte(nil), bSet[i]...), pad...))
	}

	ks := resolveCandidateK([]int{1, 2, 4, 8})
	sharedEval, sharedRaw := chooseKEvalSamples(records, ks)
	var fullRaw int64
	for _, r := range records {
		fullRaw += int64(len(r))
	}
	if fullRaw <= maxChooseKEvalBytes {
		t.Fatalf("fixture too small: fullRaw=%d <= maxChooseKEvalBytes=%d", fullRaw, maxChooseKEvalBytes)
	}
	if sharedRaw >= fullRaw {
		t.Fatalf("expected bounded holdout < full corpus: sharedRaw=%d fullRaw=%d", sharedRaw, fullRaw)
	}

	// Build two dictionaries from disjoint subsets of the corpus.
	histA := buildStridedHistory(aSet[:64], 8<<10)
	dictA, err := buildAndValidateDict(1, aSet[:64], histA, zstd.SpeedFastest, nil, nil)
	if err != nil {
		t.Fatalf("buildAndValidateDict(A): %v", err)
	}
	histB := buildStridedHistory(bSet[:64], 8<<10)
	dictB, err := buildAndValidateDict(2, bSet[:64], histB, zstd.SpeedFastest, nil, nil)
	if err != nil {
		t.Fatalf("buildAndValidateDict(B): %v", err)
	}

	// Compare with PreboundedEval on sharedEval: repeated calls must stay
	// identical to the same bounded holdout.
	profB := ChooseKForDictOptions(dictB, sharedEval, ChooseKOptions{
		CandidateK:         []int{1, 2, 4},
		EncodeNsPerRawByte: 1.0,
		DecodeNsPerRawByte: 1.0,
		PreboundedEval:     true,
	})
	if profB == nil {
		t.Fatal("ChooseKForDictOptions(dictB) returned nil")
	}
	candUsed := (len(sharedEval) / profB.K) * profB.K
	var wantCandRaw int64
	for _, r := range sharedEval[:candUsed] {
		wantCandRaw += int64(len(r))
	}
	if profB.HoldoutRawBytes != wantCandRaw {
		t.Fatalf("candidate HoldoutRawBytes=%d != sharedEval[:%d] raw=%d", profB.HoldoutRawBytes, candUsed, wantCandRaw)
	}

	// Exercise differing K values where len(sharedEval) is not divisible by oldK
	// and also where lcm(candK, oldK) > len(sharedEval) (partial-group fallback).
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

	// Seed an incumbent with K=15 over a subset whose length forces trailing
	// partial-group alignment when compared with candK=4.
	subEval := sharedEval
	if len(subEval) > 20 {
		subEval = subEval[:20]
	}
	incStored, incRaw, _, ok := evalDictOnHoldoutExact(dictA, 15, subEval, nil, 1.0, nil, nil)
	if !ok || incRaw <= 0 {
		t.Fatal("evalDictOnHoldoutExact failed")
	}
	var sumSub int64
	for _, r := range subEval {
		sumSub += int64(len(r))
	}
	if incRaw != sumSub {
		t.Fatalf("evalDictOnHoldoutExact raw=%d != sum=%d", incRaw, sumSub)
	}
	if incStored <= 0 {
		t.Fatalf("expected positive incStored, got %d", incStored)
	}

	// Seed identical incumbent and verify maybeAcceptProfile rejects a
	// non-improving candidate over the exact same bounded records.
	profA := ChooseKForDictOptions(dictA, sharedEval, ChooseKOptions{
		CandidateK:         []int{1, 2, 4, 8},
		EncodeNsPerRawByte: 1.0,
		DecodeNsPerRawByte: 1.0,
		PreboundedEval:     true,
	})
	if profA == nil {
		t.Fatal("ChooseKForDictOptions(dictA) returned nil")
	}
	profA.HoldoutExpectedUsefulBytes = 1 << 20
	profA.HoldoutAmortizedDictBytes = ceilMulDivInt64(int64(len(dictA)), profA.HoldoutRawBytes, 1<<20)
	profA.HoldoutMinSavingsRatio = 0.01
	profA.K = 8
	tr.AcceptProfile(profA)

	sameCand := *profA
	sameCand.K = 4
	tr.maybeAcceptProfile(&sameCand, sharedEval)
	if tr.Stats().ProfileRejectReason != "not_better" {
		t.Fatalf("expected not_better reject for equivalent dict with differing K, got %q", tr.Stats().ProfileRejectReason)
	}
}

func TestAutoDictionaryHoldout_SetAdmitProfilePreservesIncumbent(t *testing.T) {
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
	defer func() {
		tr.Close()
		tr.Wait()
	}()

	onAcceptCalls := 0
	tr.SetOnAccept(func(_ *ActiveProfile) {
		onAcceptCalls++
	})
	tr.SetAdmitProfile(func(p *ActiveProfile) bool {
		return p.DictHash != 0x2222
	})

	incumbent := &ActiveProfile{
		DictHash:   0x1111,
		DictBytes:  64,
		Dict:       bytes.Repeat([]byte("a"), 64),
		K:          4,
		TotalRatio: 0.40,
		Timestamp:  time.Now(),
	}
	tr.AcceptProfile(incumbent)
	if onAcceptCalls != 1 {
		t.Fatalf("expected initial accept callback, got %d", onAcceptCalls)
	}

	rejected := &ActiveProfile{
		DictHash:   0x2222,
		DictBytes:  64,
		Dict:       bytes.Repeat([]byte("b"), 64),
		K:          16,
		TotalRatio: 0.20, // better ratio, but rejected by policy hook
		Timestamp:  time.Now(),
	}
	tr.maybeAcceptProfile(rejected, nil)

	cur, ok := tr.ActiveProfile()
	if !ok || cur == nil || cur.DictHash != incumbent.DictHash || cur.K != incumbent.K {
		t.Fatalf("expected policy rejection to preserve incumbent (hash=%x k=%d), got %+v",
			incumbent.DictHash, incumbent.K, cur)
	}
	if onAcceptCalls != 1 {
		t.Fatalf("expected policy rejection not to invoke onAccept, got %d calls", onAcceptCalls)
	}
	if got := tr.Stats().ProfileRejectReason; got != "policy_rejected" {
		t.Fatalf("expected ProfileRejectReason=policy_rejected, got %q", got)
	}
}

func TestAutoDictionaryHoldout_MaxCopiedSampleBudgetReachable(t *testing.T) {
	waitFor := func(t *testing.T, timeout time.Duration, fn func() bool, msg string) {
		t.Helper()
		deadline := time.Now().Add(timeout)
		for time.Now().Before(deadline) {
			if fn() {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatal(msg)
	}

	t.Run("oversized_bootstrap_target_and_non_divisible_records", func(t *testing.T) {
		// 1000-byte records do not evenly divide 16 KiB (16 * 1000 = 16000 < 16384),
		// and configured TrainBytes (32 KiB) exceeds MaxCopiedSampleBytes (16 KiB).
		tr := NewTrainer(TrainConfig{
			TrainBytes:           32 << 10,
			DictBytes:            8 << 10,
			MinRecords:           32,
			MaxRecordBytes:       4 << 10,
			MaxCopiedSampleBytes: 16 << 10,
			SampleStride:         1,
		}, Config{Kind: KindZSTD, Level: zstd.SpeedFastest}, false, false)
		if tr == nil {
			t.Fatal("NewTrainer returned nil")
		}
		defer func() {
			tr.Close()
			tr.Wait()
		}()

		rec := bytes.Repeat([]byte(`{"k":"v"},`), 100) // 1000 bytes
		for i := 0; i < 40; i++ {
			tr.Collect(rec)
		}
		waitFor(t, 5*time.Second, func() bool {
			return tr.Stats().TrainCount >= 1
		}, "expected bootstrap training to launch despite TrainBytes > MaxCopiedSampleBytes and non-divisible records")
	})

	t.Run("oversized_steady_state_target", func(t *testing.T) {
		// Steady-state TrainBytes (16 MiB) exceeds MaxCopiedSampleBytes (64 KiB)
		// and 1500-byte records do not evenly divide 64 KiB.
		tr := NewTrainer(TrainConfig{
			TrainBytes:           16 << 20,
			DictBytes:            8 << 10,
			MinRecords:           64,
			MaxRecordBytes:       4 << 10,
			MaxCopiedSampleBytes: 64 << 10,
			SampleStride:         1,
		}, Config{Kind: KindZSTD, Level: zstd.SpeedFastest}, false, false)
		if tr == nil {
			t.Fatal("NewTrainer returned nil")
		}
		defer func() {
			tr.Close()
			tr.Wait()
		}()

		// Seed an active profile so appendSample uses steady-state targetBytes.
		tr.AcceptProfile(&ActiveProfile{
			DictHash:  99,
			DictBytes: 64,
			Dict:      bytes.Repeat([]byte("d"), 64),
			K:         4,
			Timestamp: time.Now(),
		})
		tr.ForceCollecting()

		rec := bytes.Repeat([]byte("steady_state_val_"), 88) // 1496 bytes
		for i := 0; i < 80; i++ {
			tr.Collect(rec)
		}
		waitFor(t, 5*time.Second, func() bool {
			return tr.Stats().TrainCount >= 1
		}, "expected steady-state training to launch despite TrainBytes > MaxCopiedSampleBytes")
	})

	t.Run("first_record_over_cap_dropped", func(t *testing.T) {
		tr := NewTrainer(TrainConfig{
			TrainBytes:           32 << 10,
			DictBytes:            8 << 10,
			MinRecords:           8,
			MaxRecordBytes:       64 << 10,
			MaxCopiedSampleBytes: 16 << 10,
			SampleStride:         1,
		}, Config{Kind: KindZSTD, Level: zstd.SpeedFastest}, false, false)
		if tr == nil {
			t.Fatal("NewTrainer returned nil")
		}
		defer func() {
			tr.Close()
			tr.Wait()
		}()

		oversized := bytes.Repeat([]byte("Z"), 20<<10) // > 16 KiB cap
		for i := 0; i < 5; i++ {
			tr.Collect(oversized)
		}
		waitFor(t, 2*time.Second, func() bool {
			return tr.Stats().Dropped >= 5
		}, "expected oversized first records to be dropped")
		if got := tr.Stats().TrainCount; got != 0 {
			t.Fatalf("expected TrainCount=0 when all records exceed cap, got %d", got)
		}
		tr.mu.Lock()
		sb := tr.sampleBytes
		sr := tr.sampleRecords
		tr.mu.Unlock()
		if sb != 0 || sr != 0 {
			t.Fatalf("expected buffer to remain empty after oversized records, got bytes=%d records=%d", sb, sr)
		}
	})

	t.Run("insufficient_full_buffer_resets_and_recovers", func(t *testing.T) {
		tr := NewTrainer(TrainConfig{
			TrainBytes:           32 << 10,
			DictBytes:            8 << 10,
			MinRecords:           16,
			MaxRecordBytes:       16 << 10,
			MaxCopiedSampleBytes: 16 << 10,
			SampleStride:         1,
		}, Config{Kind: KindZSTD, Level: zstd.SpeedFastest}, false, false)
		if tr == nil {
			t.Fatal("NewTrainer returned nil")
		}
		defer func() {
			tr.Close()
			tr.Wait()
		}()

		// Two 8 KiB records fill the 16 KiB budget with only 2 records (< 8).
		// A third 8 KiB record fails reservation before queueing and sends a
		// zero-byte sentinel that resets the cohort rather than wedging.
		big := bytes.Repeat([]byte("B"), 8<<10)
		tr.Collect(big)
		tr.Collect(big)
		tr.Collect(big)
		waitFor(t, 2*time.Second, func() bool {
			return tr.Stats().Dropped >= 1 && tr.copiedBytesInFlight.Load() == 0
		}, "expected insufficient full buffer to reset via sentinel and release reserved bytes")

		// Subsequent small records must be able to form a trainable cohort.
		small := bytes.Repeat([]byte(`{"a":"b","c":"d"}`), 60) // ~1 KiB
		for i := 0; i < 20; i++ {
			tr.Collect(small)
		}
		waitFor(t, 5*time.Second, func() bool {
			return tr.Stats().TrainCount >= 1
		}, "expected trainer to reset insufficient full buffer and train on subsequent records")
	})
}

func TestAutoDictionaryHoldout_BootstrapResumesAfterConsecutiveLosses(t *testing.T) {
	waitFor := func(t *testing.T, timeout time.Duration, fn func() bool, msg string) {
		t.Helper()
		deadline := time.Now().Add(timeout)
		for time.Now().Before(deadline) {
			if fn() {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatal(msg)
	}

	makeNoise := func(count, size int) [][]byte {
		out := make([][]byte, count)
		for i := range out {
			buf := make([]byte, size)
			_, _ = rand.Read(buf)
			out[i] = buf
		}
		return out
	}

	t.Run("resumes_after_cooldown", func(t *testing.T) {
		tr := NewTrainer(TrainConfig{
			TrainBytes:          16 << 10,
			DictBytes:           8 << 10,
			MinRecords:          16,
			MaxRecordBytes:      4 << 10,
			SampleStride:        1,
			ExpectedUsefulBytes: 16 << 20,
			LossCooldown:        60 * time.Millisecond,
		}, Config{Kind: KindZSTD, Level: zstd.SpeedFastest}, false, false)
		if tr == nil {
			t.Fatal("NewTrainer returned nil")
		}
		defer func() {
			tr.Close()
			tr.Wait()
		}()
		tr.SetAutotuneCandidates([]int{1, 2, 4}, []int{8 << 10}, []int{8 << 10})

		for round := 0; round < DefaultTrainMaxConsecutiveLosses; round++ {
			if round > 0 {
				time.Sleep(80 * time.Millisecond)
			}
			wantRejects := uint64(round + 1)
			for _, rec := range makeNoise(24, 1024) {
				tr.Collect(rec)
			}
			waitFor(t, 5*time.Second, func() bool {
				return tr.Stats().ProfileRejects >= wantRejects
			}, fmt.Sprintf("expected reject %d", wantRejects))
			if round+1 < DefaultTrainMaxConsecutiveLosses {
				waitFor(t, 2*time.Second, func() bool { return tr.ShouldCollect() }, "expected collecting before next round")
			}
		}
		waitFor(t, 2*time.Second, func() bool {
			return !tr.ShouldCollect() && !tr.Stats().Training
		}, "expected collecting to pause after 4 consecutive losses")

		// Wait for cooldown to elapse, then feed a stable workload purely via Collect.
		time.Sleep(90 * time.Millisecond)
		stable := makeSharedVocabRecords(777, 128, "resume_cd")
		for _, rec := range stable {
			tr.Collect(rec)
		}
		waitFor(t, 5*time.Second, func() bool {
			p, ok := tr.ActiveProfile()
			return ok && p != nil
		}, "expected bootstrap training to resume via Collect after cooldown and accept stable dict")
	})

	t.Run("resumes_after_workload_growth", func(t *testing.T) {
		tr := NewTrainer(TrainConfig{
			TrainBytes:          16 << 10,
			DictBytes:           8 << 10,
			MinRecords:          16,
			MaxRecordBytes:      4 << 10,
			SampleStride:        1,
			ExpectedUsefulBytes: 16 << 20,
			LossCooldown:        10 * time.Minute,
		}, Config{Kind: KindZSTD, Level: zstd.SpeedFastest}, false, false)
		if tr == nil {
			t.Fatal("NewTrainer returned nil")
		}
		defer func() {
			tr.Close()
			tr.Wait()
		}()
		tr.SetAutotuneCandidates([]int{1, 2, 4}, []int{8 << 10}, []int{8 << 10})

		// Drive 4 consecutive losses purely through Collect. In rounds 2..4,
		// feed enough distinct random bytes (while collecting) to exceed
		// allowRetrain's 4x growth gate (at least +128 KiB) even while
		// LossCooldown is 10 minutes.
		for round := 0; round < DefaultTrainMaxConsecutiveLosses; round++ {
			wantRejects := uint64(round + 1)
			if round > 0 {
				// Feed distinct random bytes in small bursts until this round rejects.
				deadline := time.Now().Add(5 * time.Second)
				for tr.Stats().ProfileRejects < wantRejects {
					if time.Now().After(deadline) {
						t.Fatalf("timed out waiting for reject %d (got %d)", wantRejects, tr.Stats().ProfileRejects)
					}
					if tr.ShouldCollect() {
						for _, rec := range makeNoise(24, 1024) {
							tr.Collect(rec)
						}
					}
					time.Sleep(10 * time.Millisecond)
				}
			} else {
				for _, rec := range makeNoise(24, 1024) {
					tr.Collect(rec)
				}
				waitFor(t, 5*time.Second, func() bool {
					return tr.Stats().ProfileRejects >= wantRejects
				}, fmt.Sprintf("expected reject %d", wantRejects))
			}
			if round+1 < DefaultTrainMaxConsecutiveLosses {
				waitFor(t, 2*time.Second, func() bool { return tr.ShouldCollect() }, "expected collecting before next round")
			}
		}
		waitFor(t, 2*time.Second, func() bool {
			return !tr.ShouldCollect() && !tr.Stats().Training
		}, "expected collecting to pause after 4 consecutive losses")

		// Feed a large volume (>4x rejected bytes) of stable compressible records
		// purely via Collect without touching trainer internals.
		stable := makeSharedVocabRecords(888, 256, "resume_grow")
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			for _, rec := range stable {
				tr.Collect(rec)
			}
			if p, ok := tr.ActiveProfile(); ok && p != nil {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatalf("expected bootstrap training to resume via Collect after workload growth and accept stable dict (stats=%+v)", tr.Stats())
	})
}

func TestAutoDictionaryHoldout_ComparableNoDictDecodeCost(t *testing.T) {
	samples := makeSharedVocabRecords(303, 128, "decode_cmp")
	hist := buildStridedHistory(samples[:64], 8<<10)
	dict, err := buildAndValidateDict(1, samples[:64], hist, zstd.SpeedFastest, nil, nil)
	if err != nil {
		t.Fatalf("buildAndValidateDict: %v", err)
	}

	t.Run("default_zero_override_measures_nonzero_decode", func(t *testing.T) {
		p := ChooseKForDictOptions(dict, samples[64:], ChooseKOptions{
			CandidateK: []int{1, 2, 4},
		})
		if p == nil {
			t.Fatal("ChooseKForDictOptions returned nil")
		}
		if p.HoldoutBestNoDictCodec == "" || p.HoldoutBestNoDictCodec == "raw" {
			t.Fatalf("expected compressed no-dict baseline, got %q", p.HoldoutBestNoDictCodec)
		}
		if p.HoldoutBestNoDictDecodeNs <= 0 {
			t.Fatalf("expected nonzero HoldoutBestNoDictDecodeNs with default DecodeNsPerRawByte=0, got %d (codec=%s)",
				p.HoldoutBestNoDictDecodeNs, p.HoldoutBestNoDictCodec)
		}
		if p.DecodeNsEstimate <= 0 {
			t.Fatalf("expected nonzero DecodeNsEstimate, got %d", p.DecodeNsEstimate)
		}
	})

	t.Run("same_clock_tick", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			for _, override := range []float64{0, 1e-12} {
				p := ChooseKForDictOptions(dict, samples[64:], ChooseKOptions{
					CandidateK:         []int{1},
					DecodeNsPerRawByte: override,
				})
				if p == nil || p.HoldoutBestNoDictCodec == "" || p.HoldoutBestNoDictCodec == "raw" {
					t.Fatal("expected dictionary profile with compressed no-dict baseline")
				}
				want := int64(1)
				if override > 0 {
					want = 0 // Sub-nanosecond overrides still truncate.
				}
				if p.DecodeNsEstimate != want || p.HoldoutBestNoDictDecodeNs != want {
					t.Fatalf("override=%g: dictionary=%d no-dict=%d want %d each",
						override, p.DecodeNsEstimate, p.HoldoutBestNoDictDecodeNs, want)
				}
			}
			if elapsed := time.Since(start); elapsed != 0 {
				t.Fatalf("expected frozen clock, elapsed=%v", elapsed)
			}
		})
	})

	t.Run("explicit_override_applies_k_amplification", func(t *testing.T) {
		const decNsPerByte = 2.0
		p := ChooseKForDictOptions(dict, samples[64:], ChooseKOptions{
			CandidateK:         []int{4},
			EncodeNsPerRawByte: 1.0,
			DecodeNsPerRawByte: decNsPerByte,
		})
		if p == nil {
			t.Fatal("ChooseKForDictOptions returned nil")
		}
		if p.HoldoutBestNoDictCodec == "raw" {
			t.Fatalf("expected compressed no-dict baseline, got raw")
		}
		want := int64(decNsPerByte * float64(p.K) * float64(p.HoldoutRawBytes))
		if p.HoldoutBestNoDictDecodeNs != want {
			t.Fatalf("HoldoutBestNoDictDecodeNs=%d != K-amplified %d (k=%d raw=%d)",
				p.HoldoutBestNoDictDecodeNs, want, p.K, p.HoldoutRawBytes)
		}
	})
}

func TestAutoDictionaryHoldout_NonDivisibleHoldoutUsesEvaluatedRecords(t *testing.T) {
	// 31 records with CandidateK=[16]: only 16 records are evaluated in complete
	// K-sized groups, so Samples/AvgSampleBytes/DecodeNsEstimate must reflect 16
	// evaluated records rather than 31.
	samples := makeSharedVocabRecords(404, 95, "nondiv")
	hist := buildStridedHistory(samples[:64], 8<<10)
	dict, err := buildAndValidateDict(1, samples[:64], hist, zstd.SpeedFastest, nil, nil)
	if err != nil {
		t.Fatalf("buildAndValidateDict: %v", err)
	}
	eval := samples[64:] // len == 31
	const decNsPerByte = 2.0
	p := ChooseKForDictOptions(dict, eval, ChooseKOptions{
		CandidateK:         []int{16},
		EncodeNsPerRawByte: 1.0,
		DecodeNsPerRawByte: decNsPerByte,
	})
	if p == nil {
		t.Fatal("ChooseKForDictOptions returned nil")
	}
	if p.K != 16 {
		t.Fatalf("expected K=16, got %d", p.K)
	}
	if p.Samples != 16 {
		t.Fatalf("expected Samples=16 for 31-record holdout at K=16, got %d", p.Samples)
	}
	var wantRaw int64
	for _, r := range eval[:16] {
		wantRaw += int64(len(r))
	}
	if p.HoldoutRawBytes != wantRaw {
		t.Fatalf("HoldoutRawBytes=%d want %d", p.HoldoutRawBytes, wantRaw)
	}
	wantAvg := int(float64(wantRaw) / 16.0)
	if p.AvgSampleBytes != wantAvg {
		t.Fatalf("AvgSampleBytes=%d want %d", p.AvgSampleBytes, wantAvg)
	}
	wantDictDec := int64(decNsPerByte*16.0*(float64(wantRaw)/16.0)) * 16
	if gotDictDec := p.DecodeNsEstimate * int64(p.Samples); gotDictDec != wantDictDec {
		t.Fatalf("dict decode total=%d want %d (baseline=%d)", gotDictDec, wantDictDec, p.HoldoutBestNoDictDecodeNs)
	}
}

func TestAutoDictionaryHoldout_CollectEnforcesCopiedBudgetBeforeQueueing(t *testing.T) {
	const maxCopied = 16 << 10
	tr := NewTrainer(TrainConfig{
		TrainBytes:           32 << 10,
		DictBytes:            8 << 10,
		MinRecords:           32,
		MaxRecordBytes:       64 << 10,
		MaxCopiedSampleBytes: maxCopied,
		SampleStride:         1,
	}, Config{Kind: KindZSTD, Level: zstd.SpeedFastest}, false, false)
	if tr == nil {
		t.Fatal("NewTrainer returned nil")
	}

	// Single record > maxCopied must be rejected before allocating/queueing.
	enqBefore := tr.Stats().Enqueued
	tr.Collect(bytes.Repeat([]byte("X"), maxCopied+1024))
	if got := tr.Stats().Enqueued; got != enqBefore {
		t.Fatalf("oversized record should not be enqueued: before=%d after=%d", enqBefore, got)
	}
	if got := tr.copiedBytesInFlight.Load(); got != 0 {
		t.Fatalf("expected 0 in-flight bytes after oversized drop, got %d", got)
	}

	// Saturate Collect with 1 KiB records; in-flight copied bytes must never
	// exceed maxCopied and must drain back to 0 on Close+Wait.
	rec := bytes.Repeat([]byte("sat_"), 256) // 1024 bytes
	for i := 0; i < 200; i++ {
		tr.Collect(rec)
		if inFlight := tr.copiedBytesInFlight.Load(); inFlight > maxCopied {
			t.Fatalf("copiedBytesInFlight=%d exceeded MaxCopiedSampleBytes=%d at i=%d", inFlight, maxCopied, i)
		}
	}
	tr.Close()
	tr.Wait()
	if inFlight := tr.copiedBytesInFlight.Load(); inFlight != 0 {
		t.Fatalf("expected copiedBytesInFlight=0 after Close+Wait, got %d", inFlight)
	}
}
