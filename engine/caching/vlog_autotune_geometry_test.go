package caching

import (
	"context"
	"testing"
	"time"

	"github.com/cespare/xxhash/v2"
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

type geometryRecordingDictStore struct {
	dictID     uint64
	k          int
	putCalls   int
	setKCalls  int
	currentID  uint64
	pubEntries int
}

func (s *geometryRecordingDictStore) GetCurrent(_ context.Context) (uint64, error) {
	return s.currentID, nil
}

func (s *geometryRecordingDictStore) GetDictBytes(_ context.Context, _ uint64) ([]byte, error) {
	return nil, nil
}

func (s *geometryRecordingDictStore) PutDictBytes(_ context.Context, _ []byte) (uint64, error) {
	s.putCalls++
	s.dictID = 42
	return s.dictID, nil
}

func (s *geometryRecordingDictStore) SetCurrent(_ context.Context, id uint64) error {
	s.currentID = id
	return nil
}

func (s *geometryRecordingDictStore) SetK(_ context.Context, _ uint64, k int) error {
	s.setKCalls++
	s.k = k
	return nil
}

func (s *geometryRecordingDictStore) GetK(_ context.Context, _ uint64) (int, error) {
	return s.k, nil
}

func (s *geometryRecordingDictStore) PublishDict(_ context.Context, _ []byte, k int, _ string, _ bool) (uint64, error) {
	s.pubEntries++
	s.dictID = 42
	s.currentID = 42
	s.k = k
	return s.dictID, nil
}

func TestApplyValueLogDictProfileForClass_PersistsGeometryBoundedK(t *testing.T) {
	dictBytes := []byte("geometry-bounded-dict-payload")
	dictHash := xxhash.Sum64(dictBytes)
	tr := &compression.Trainer{}
	tr.AcceptProfile(&compression.ActiveProfile{
		DictHash:         dictHash,
		DictBytes:        len(dictBytes),
		Dict:             dictBytes,
		K:                128,
		PayloadRatio:     0.25,
		TotalRatio:       0.25,
		AvgSampleBytes:   256,
		EncodeNsEstimate: 500,
		Timestamp:        time.Now(),
	})

	store := &geometryRecordingDictStore{}
	db := &DB{
		dictStore:                store,
		valueLogAutoPolicy:       uint8(vlogAutoBalanced),
		valueLogBlockCodec:       valuelog.BlockCodecZSTD,
		valueLogBlockTargetBytes: 16384,
		valueLogDictMaxK:         128,
	}
	db.valueLogDictTrainerByClass[vlogDictClassSingleValue] = tr
	db.applyValueLogDictProfileForClass(vlogDictClassSingleValue)

	if store.pubEntries != 1 {
		t.Fatalf("expected 1 dict publish, got %d", store.pubEntries)
	}
	if store.k < 1 || store.k > 16 {
		t.Fatalf("expected persisted K bounded to [1,16], got %d", store.k)
	}
	if got := int(db.valueLogDictCurrentKByClass[vlogDictClassSingleValue].Load()); got != store.k {
		t.Fatalf("currentKByClass=%d want persisted %d", got, store.k)
	}
	if got := int(db.valueLogDictCurrentK.Load()); got != store.k {
		t.Fatalf("currentK=%d want persisted %d", got, store.k)
	}
	db.valueLogDictKMu.Lock()
	cachedK := db.valueLogDictKCache[store.dictID]
	db.valueLogDictKMu.Unlock()
	if cachedK != store.k {
		t.Fatalf("valueLogDictKCache=%d want persisted %d", cachedK, store.k)
	}
	inc, ok := db.valueLogAutotuneLastProfile.Load().(*vlogAutotuneProfile)
	if !ok || inc == nil || inc.K != store.k {
		t.Fatalf("incumbent=%+v want K=%d", inc, store.k)
	}

	// Tiny-value write-time adjustment must NOT raise K back above the 16x point-read cap.
	writeK := db.chooseValueLogDictWriteK(store.k, 100, 12800) // avg=128
	if writeK > 16 {
		t.Fatalf("chooseValueLogDictWriteK raised K=%d above 16x point-read cap (baseK=%d)", writeK, store.k)
	}
}

func TestChooseValueLogBlockWriteK_PointReadVsSequentialBudget(t *testing.T) {
	seedLane := func(d *DB, l *lane) {
		for i := 0; i < 8; i++ {
			d.observeVlogWriteMode(l, vlogWriteBlock, valuelog.BlockCodecMinLZ, 1024, 1024, 512, false, 1000)
		}
	}

	const records = 64
	const rawPayload = 64 << 10 // 1 KiB avg

	pointDB := &DB{
		valueLogCompressionMode:  uint8(vlogCompressionAuto),
		valueLogAutoPolicy:       uint8(vlogAutoThroughput),
		valueLogBlockTargetBytes: 16 << 10,
	}
	pointLane := &lane{}
	seedLane(pointDB, pointLane)
	pointK := pointDB.chooseValueLogBlockWriteK(pointLane, records, rawPayload, valuelog.BlockCodecMinLZ)

	seqDB := &DB{
		valueLogCompressionMode:  uint8(vlogCompressionAuto),
		valueLogAutoPolicy:       uint8(vlogAutoSize),
		valueLogBlockTargetBytes: 16 << 10,
	}
	seqLane := &lane{}
	seedLane(seqDB, seqLane)
	seqK := seqDB.chooseValueLogBlockWriteK(seqLane, records, rawPayload, valuelog.BlockCodecMinLZ)

	if pointK < 1 || pointK > 16 {
		t.Fatalf("point-read K=%d exceeds 16x read-amp cap", pointK)
	}
	if seqK <= pointK {
		t.Fatalf("expected sequential K (%d) > point-read K (%d)", seqK, pointK)
	}
}
