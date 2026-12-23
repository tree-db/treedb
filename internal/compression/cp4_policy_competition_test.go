package compression

import (
	"bytes"
	"encoding/binary"
	"math"
	"testing"
	"time"

	"github.com/tree-db/compress/zstd"
)

func TestBuildActiveProfile_NoKxDecodeInflation(t *testing.T) {
	samples := makeSharedVocabRecords(505, 160, "nokx")
	hist := buildStridedHistory(samples[:64], 8<<10)
	dict, err := buildAndValidateDict(1, samples[:64], hist, zstd.SpeedFastest, nil, nil)
	if err != nil {
		t.Fatalf("buildAndValidateDict: %v", err)
	}

	const decNsPerByte = 3.0
	eval := samples[64:]
	p := ChooseKForDictOptions(dict, eval, ChooseKOptions{
		CandidateK:         []int{32},
		EncodeNsPerRawByte: 1.0,
		DecodeNsPerRawByte: decNsPerByte,
	})
	if p == nil {
		t.Fatal("ChooseKForDictOptions returned nil")
	}
	if p.K != 32 {
		t.Fatalf("expected K=32, got %d", p.K)
	}
	wantCorpusDec := int64(decNsPerByte * float64(p.HoldoutRawBytes))
	gotDictCorpusDec := p.DecodeNsEstimate * int64(p.Samples)
	// Per-record integer truncation can differ by at most Samples ns.
	if diff := gotDictCorpusDec - wantCorpusDec; diff < -int64(p.Samples) || diff > int64(p.Samples) {
		t.Fatalf("dict corpus DecodeNs=%d inflated (want ~%d, NOT 32x=%d)", gotDictCorpusDec, wantCorpusDec, wantCorpusDec*32)
	}
	if p.HoldoutBestNoDictCodec != "raw" && p.HoldoutBestNoDictDecodeNs != wantCorpusDec {
		t.Fatalf("no-dict HoldoutBestNoDictDecodeNs=%d want 1x %d (codec=%s)", p.HoldoutBestNoDictDecodeNs, wantCorpusDec, p.HoldoutBestNoDictCodec)
	}
	if p.DictCodec != "dict_zstd" {
		t.Fatalf("expected DictCodec=dict_zstd, got %q", p.DictCodec)
	}
}

func TestChooseKForDictOptions_DictLZ4AndCOWDisable(t *testing.T) {
	samples := makeSharedVocabRecords(606, 128, "lz4dict")
	hist := buildStridedHistory(samples[:64], 8<<10)
	if p := ChooseKForDictOptions(hist, samples[64:], ChooseKOptions{
		CandidateK:        []int{1, 4},
		DictCodec:         "dict_lz4",
		DisableCOWDictLZ4: true,
	}); p != nil {
		t.Fatalf("expected nil profile when DisableCOWDictLZ4=true, got %+v", p)
	}
	p := ChooseKForDictOptions(hist, samples[64:], ChooseKOptions{
		CandidateK:         []int{1, 4},
		DictCodec:          "dict_lz4",
		EncodeNsPerRawByte: 1.0,
		DecodeNsPerRawByte: 1.0,
	})
	if p == nil {
		t.Fatal("expected dict_lz4 profile to succeed")
	}
	if p.DictCodec != "dict_lz4" {
		t.Fatalf("expected DictCodec=dict_lz4, got %q", p.DictCodec)
	}
}

func TestEvaluateBestNoDictHoldout_EvaluatesByteSplit4ForAlignedFloat32(t *testing.T) {
	samples := make([][]byte, 16)
	for i := range samples {
		buf := make([]byte, 1024) // 256 float32 values, 4-byte aligned
		for j := 0; j < 256; j++ {
			v := float32(1.0) + float32((i*3+j)%17)*0.00012345
			binary.LittleEndian.PutUint32(buf[j*4:], math.Float32bits(v))
		}
		samples[i] = buf
	}
	var cScratch, eScratch []byte
	base := evaluateBestNoDictHoldout(samples, 4, 1.0, 1.0, &cScratch, &eScratch)
	if base.Codec == "raw" || base.StoredBytes >= base.RawBytes {
		t.Fatalf("expected compressed no-dict baseline for aligned float32, got %+v", base)
	}
	if base.DecodeNs != int64(float64(base.RawBytes)) {
		t.Fatalf("expected 1x DecodeNs=%d, got %d", base.RawBytes, base.DecodeNs)
	}
}

func TestTrainer_PolicyCallbackOverridesStatic5PctPreVeto(t *testing.T) {
	tr := NewTrainer(TrainConfig{
		TrainBytes:          32 << 10,
		DictBytes:           8 << 10,
		MinRecords:          8,
		MaxRecordBytes:      4 << 10,
		SampleStride:        1,
		ExpectedUsefulBytes: 1 << 20,
		MinSavingsRatio:     0.05,
	}, Config{Kind: KindZSTD, Level: zstd.SpeedFastest}, false, false)
	if tr == nil {
		t.Fatal("NewTrainer returned nil")
	}
	defer func() {
		tr.Close()
		tr.Wait()
	}()

	admitCalled := false
	tr.SetAdmitProfile(func(_ *ActiveProfile) bool {
		admitCalled = true
		return true
	})

	// 3.5% net savings vs raw & no-dict baseline: would be rejected by the old
	// static 0.05 pre-veto before admitProfile was ever invoked.
	profile := &ActiveProfile{
		DictHash:                  0x4242,
		DictBytes:                 128,
		Dict:                      bytes.Repeat([]byte("d"), 128),
		K:                         4,
		TotalRatio:                0.965,
		HoldoutRawBytes:           100_000,
		HoldoutDictStoredBytes:    96_000,
		HoldoutAmortizedDictBytes: 500, // net = 96,500 (3.5% savings)
		HoldoutBestNoDictBytes:    100_000,
		HoldoutBestNoDictCodec:    "raw",
		HoldoutMinSavingsRatio:    0.05,
		Timestamp:                 time.Now(),
	}
	tr.maybeAcceptProfile(profile, nil)
	if !admitCalled {
		t.Fatal("expected policy admitProfile callback to be invoked without 0.05 pre-veto")
	}
	if tr.Stats().ProfileRejectReason != "" {
		t.Fatalf("expected profile accepted by policy callback, got reject reason=%q", tr.Stats().ProfileRejectReason)
	}
}

func TestSelectProbeK_UsesMedianNotHardcodedEight(t *testing.T) {
	got := selectProbeK([]int{1, 4, 8, 16, 32, 64}, 128)
	if got != 16 {
		t.Fatalf("expected median probe K=16 (not hardcoded 8), got %d", got)
	}
}

func TestRankDictCandidateProfiles_PrefersFasterDecodeAtEqualRatio(t *testing.T) {
	slow := &ActiveProfile{
		HistoryBytes:              16 << 10,
		K:                         8,
		AvgSampleBytes:            256,
		Samples:                   100,
		HoldoutRawBytes:           25_600,
		HoldoutDictStoredBytes:    10_000,
		HoldoutAmortizedDictBytes: 1_000,
		EncodeNsEstimate:          1_000,
		DecodeNsEstimate:          8_000, // 8x slower decode
	}
	fast := &ActiveProfile{
		HistoryBytes:              32 << 10,
		K:                         8,
		AvgSampleBytes:            256,
		Samples:                   100,
		HoldoutRawBytes:           25_600,
		HoldoutDictStoredBytes:    10_000,
		HoldoutAmortizedDictBytes: 1_000,
		EncodeNsEstimate:          1_000,
		DecodeNsEstimate:          1_000, // equal ratio, much faster decode
	}
	if got := rankDictCandidateProfiles([]*ActiveProfile{slow, fast}, 0.01); got != 1 {
		t.Fatalf("expected faster-decode candidate (idx 1) to beat slower candidate at equal ratio, got idx %d", got)
	}
	// Order independence: reverse slice should pick idx 0.
	if got := rankDictCandidateProfiles([]*ActiveProfile{fast, slow}, 0.01); got != 0 {
		t.Fatalf("expected faster-decode candidate (idx 0) to beat slower candidate when reversed, got idx %d", got)
	}
}
