package caching

import (
	"testing"

	"treedb.dev/internal/compression"
	"treedb.dev/internal/valuelog"
)

func TestAutoFrameGeometryBudget_Autotune(t *testing.T) {
	db := &DB{
		valueLogAutoPolicy:       uint8(vlogAutoBalanced),
		valueLogBlockCodec:       valuelog.BlockCodecZSTD,
		valueLogBlockTargetBytes: 16384,
	}
	db.valueLogAutotuneOptions = valuelog.AutotuneOptions{
		Mode:            valuelog.AutotuneMedium,
		MinGainToSwitch: 0.10,
	}

	// Point-read autotune clamps oversized K=128 (256B avg -> 32 KiB) via ChooseFrameGeometry.
	cand := db.valueLogAutotuneCandidate(&compression.ActiveProfile{
		TotalRatio:       0.25,
		AvgSampleBytes:   256,
		EncodeNsEstimate: 500,
	}, 128)
	if cand == nil {
		t.Fatal("expected non-nil candidate")
	}
	if cand.K >= 128 || cand.K < 1 {
		t.Fatalf("expected geometry-bounded K < 128, got K=%d reason=%q", cand.K, cand.GeometryReason)
	}
	if cand.LowConfidence {
		t.Fatalf("expected confident candidate, got %+v", cand)
	}

	// Low-confidence observation retains incumbent in valueLogAutotuneShouldSwitch.
	db.valueLogAutotuneLastProfile.Store(&vlogAutotuneProfile{
		K:                cand.K,
		TotalRatio:       0.30,
		AvgSampleBytes:   256,
		EncodeNsEstimate: 500,
	})
	lowConf := db.valueLogAutotuneCandidate(&compression.ActiveProfile{
		TotalRatio:     0,
		AvgSampleBytes: 0,
	}, 64)
	if !lowConf.LowConfidence {
		t.Fatalf("expected LowConfidence=true, got %+v", lowConf)
	}
	if db.valueLogAutotuneShouldSwitch(lowConf, 10) {
		t.Fatal("expected low-confidence candidate to retain incumbent")
	}
}
