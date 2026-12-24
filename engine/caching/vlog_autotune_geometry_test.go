package caching

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/tree-db/compress/zstd"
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
	dictBytes  []byte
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
	return s.dictBytes, nil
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

func TestThroughputMixedSizeFrameBoundaries(t *testing.T) {
	db := &DB{
		valueLogCompressionMode:  uint8(vlogCompressionAuto),
		valueLogAutoPolicy:       uint8(vlogAutoThroughput),
		valueLogBlockTargetBytes: 16 << 10,
	}
	l := &lane{}
	for i := 0; i < 8; i++ {
		db.observeVlogWriteMode(l, vlogWriteBlock, valuelog.BlockCodecSnappy, 1024, 1024, 256, false, 1000)
	}
	rawLimit := db.valueLogBlockRawLimit(l, vlogWriteBlock, valuelog.BlockCodecSnappy, false)
	if rawLimit != valuelog.DefaultPointReadMaxDecodedBytes {
		t.Fatalf("throughput rawLimit=%d want %d", rawLimit, valuelog.DefaultPointReadMaxDecodedBytes)
	}

	// Build mixed batch: two adjacent 20 KiB values, 126x512 B values, and one 40 KiB oversized singleton.
	recs := make([]valuelog.Record, 0, 129)
	recs = append(recs, valuelog.Record{RID: 1, Value: make([]byte, 20<<10)})
	recs = append(recs, valuelog.Record{RID: 2, Value: make([]byte, 20<<10)})
	for i := 0; i < 126; i++ {
		recs = append(recs, valuelog.Record{RID: uint64(i + 3), Value: make([]byte, 512)})
	}
	recs = append(recs, valuelog.Record{RID: 129, Value: make([]byte, 40<<10)})

	totalRaw := 0
	for _, r := range recs {
		totalRaw += len(r.Value)
	}
	k := db.chooseValueLogBlockWriteK(l, len(recs), totalRaw, valuelog.BlockCodecSnappy)

	var frames [][2]int
	for start := 0; start < len(recs); {
		end := nextValueLogFrameEnd(recs, start, k, rawLimit)
		if end <= start {
			t.Fatalf("nextValueLogFrameEnd did not advance at %d", start)
		}
		frameRaw := 0
		for i := start; i < end; i++ {
			frameRaw += len(recs[i].Value)
		}
		if end-start > 1 && frameRaw > rawLimit {
			t.Fatalf("mixed frame [%d,%d) raw=%d exceeds point-read cap %d", start, end, frameRaw, rawLimit)
		}
		frames = append(frames, [2]int{start, end})
		start = end
	}
	// Two adjacent 20 KiB records must never share a frame (> 32 KiB cap).
	if frames[0] != [2]int{0, 1} || frames[1][0] != 1 {
		t.Fatalf("expected adjacent 20KiB records split into separate frames, got first frames=%v", frames[:min(3, len(frames))])
	}
	// Trailing 40 KiB oversized singleton escapes cleanly as k=1.
	last := frames[len(frames)-1]
	if last != [2]int{len(recs) - 1, len(recs)} {
		t.Fatalf("expected trailing 40KiB singleton escape, got last frame=%v", last)
	}
}

func TestApplyValueLogDictProfileForClass_SameHashDowngradesToK1(t *testing.T) {
	dictBytes := []byte("same-hash-downgrade-dict")
	dictHash := xxhash.Sum64(dictBytes)
	const dictID = uint64(42)

	store := &geometryRecordingDictStore{dictID: dictID, currentID: dictID, k: 16}
	tr := &compression.Trainer{}
	tr.AcceptProfile(&compression.ActiveProfile{
		DictHash:         dictHash,
		DictBytes:        len(dictBytes),
		Dict:             dictBytes,
		K:                16,
		PayloadRatio:     0.99, // incompressible drift -> ChooseFrameGeometry returns K=1
		TotalRatio:       0.99,
		AvgSampleBytes:   256,
		EncodeNsEstimate: 500,
		Timestamp:        time.Now(),
	})

	db := &DB{
		dictStore:                store,
		valueLogAutoPolicy:       uint8(vlogAutoBalanced),
		valueLogBlockCodec:       valuelog.BlockCodecZSTD,
		valueLogBlockTargetBytes: 16384,
		valueLogDictMaxK:         128,
	}
	db.valueLogDictTrainerByClass[vlogDictClassSingleValue] = tr
	db.valueLogDictLastAppliedDictHashByClass[vlogDictClassSingleValue].Store(dictHash)
	db.valueLogDictLastAppliedDictIDByClass[vlogDictClassSingleValue].Store(dictID)
	db.valueLogDictCurrentKByClass[vlogDictClassSingleValue].Store(16)
	db.valueLogDictCurrentK.Store(16)
	db.dictCurrentCached.Store(dictID)

	db.applyValueLogDictProfileForClass(vlogDictClassSingleValue)

	if store.setKCalls != 1 || store.k != 1 {
		t.Fatalf("expected SetK(1) on same-hash downgrade, got calls=%d k=%d", store.setKCalls, store.k)
	}
	if got := int(db.valueLogDictCurrentKByClass[vlogDictClassSingleValue].Load()); got != 1 {
		t.Fatalf("currentKByClass=%d want 1", got)
	}
	if got := int(db.valueLogDictCurrentK.Load()); got != 1 {
		t.Fatalf("currentK=%d want 1", got)
	}
	db.valueLogDictKMu.Lock()
	cachedK := db.valueLogDictKCache[dictID]
	db.valueLogDictKMu.Unlock()
	if cachedK != 1 {
		t.Fatalf("valueLogDictKCache=%d want 1", cachedK)
	}
	inc, ok := db.valueLogAutotuneLastProfile.Load().(*vlogAutotuneProfile)
	if !ok || inc == nil || inc.K != 1 {
		t.Fatalf("incumbent=%+v want K=1", inc)
	}
	// Write-time selection must preserve the authoritative K=1 downgrade even for tiny values.
	if got := db.chooseValueLogDictWriteK(1, 128, 128*256); got != 1 {
		t.Fatalf("chooseValueLogDictWriteK after K=1 downgrade=%d want 1", got)
	}
	// Fresh reopen restoring persisted K=1 must also keep K=1.
	reopened := &DB{
		dictStore:                store,
		valueLogAutoPolicy:       uint8(vlogAutoBalanced),
		valueLogBlockCodec:       valuelog.BlockCodecZSTD,
		valueLogBlockTargetBytes: 16384,
		valueLogDictMaxK:         128,
	}
	if restored := reopened.valueLogDictK(dictID); restored != 1 {
		t.Fatalf("reopened valueLogDictK=%d want 1", restored)
	} else if got := reopened.chooseValueLogDictWriteK(restored, 128, 128*256); got != 1 {
		t.Fatalf("reopened chooseValueLogDictWriteK(1)=%d want 1", got)
	}
}

func TestChooseValueLogDictWriteK_ReopenPreservesPersistedBoundedK(t *testing.T) {
	const dictID = uint64(42)
	store := &geometryRecordingDictStore{dictID: dictID, currentID: dictID, k: 8}
	// Simulate freshly reopened DB with no in-memory valueLogAutotuneLastProfile.
	reopened := &DB{
		dictStore:                store,
		valueLogAutoPolicy:       uint8(vlogAutoBalanced),
		valueLogBlockCodec:       valuelog.BlockCodecZSTD,
		valueLogBlockTargetBytes: 16384,
		valueLogDictMaxK:         128,
	}
	restoredK := reopened.valueLogDictK(dictID)
	if restoredK != 8 {
		t.Fatalf("valueLogDictK=%d want 8", restoredK)
	}
	if reopened.valueLogAutotuneLastProfile.Load() != nil {
		t.Fatal("expected nil in-memory autotune profile on fresh reopen")
	}
	writeK := reopened.chooseValueLogDictWriteK(restoredK, 100, 12800) // avg=128
	if writeK > 16 {
		t.Fatalf("after reopen, tiny-value boost raised K=%d above 16x point-read cap (restoredK=%d)", writeK, restoredK)
	}
}

func TestDictMixedSizeFrameBoundaries(t *testing.T) {
	const dictID = uint64(42)
	store := &geometryRecordingDictStore{dictID: dictID, currentID: dictID, k: 8}
	db := &DB{
		dictStore:                store,
		valueLogCompressionMode:  uint8(vlogCompressionDict),
		valueLogAutoPolicy:       uint8(vlogAutoBalanced),
		valueLogBlockTargetBytes: 16 << 10,
		valueLogDictMaxK:         128,
	}
	baseK := db.valueLogDictK(dictID)
	l := &lane{}
	rawLimit := db.valueLogBlockRawLimit(l, vlogWriteDict, valuelog.BlockCodecZSTD, false)
	if rawLimit != valuelog.DefaultPointReadMaxDecodedBytes {
		t.Fatalf("dict rawLimit=%d want %d", rawLimit, valuelog.DefaultPointReadMaxDecodedBytes)
	}

	recs := make([]valuelog.Record, 0, 129)
	recs = append(recs, valuelog.Record{RID: 1, Value: make([]byte, 20<<10)})
	recs = append(recs, valuelog.Record{RID: 2, Value: make([]byte, 20<<10)})
	for i := 0; i < 126; i++ {
		recs = append(recs, valuelog.Record{RID: uint64(i + 3), Value: make([]byte, 512)})
	}
	recs = append(recs, valuelog.Record{RID: 129, Value: make([]byte, 40<<10)})

	totalRaw := 0
	for _, r := range recs {
		totalRaw += len(r.Value)
	}
	k := db.chooseValueLogDictWriteK(baseK, len(recs), totalRaw)

	var frames [][2]int
	for start := 0; start < len(recs); {
		end := nextValueLogFrameEnd(recs, start, k, rawLimit)
		if end <= start {
			t.Fatalf("nextValueLogFrameEnd did not advance at %d", start)
		}
		frameRaw := 0
		for i := start; i < end; i++ {
			frameRaw += len(recs[i].Value)
		}
		if end-start > 1 && frameRaw > rawLimit {
			t.Fatalf("dict mixed frame [%d,%d) raw=%d exceeds point-read cap %d", start, end, frameRaw, rawLimit)
		}
		frames = append(frames, [2]int{start, end})
		start = end
	}
	if frames[0] != [2]int{0, 1} || frames[1][0] != 1 {
		t.Fatalf("expected adjacent 20KiB dict records split across frames, got first frames=%v", frames[:min(3, len(frames))])
	}
	if last := frames[len(frames)-1]; last != [2]int{len(recs) - 1, len(recs)} {
		t.Fatalf("expected trailing 40KiB dict singleton escape, got last frame=%v", last)
	}
}

func TestBalancedBlockWriteK_SmallRecordPointReadCap(t *testing.T) {
	db := &DB{
		valueLogCompressionMode:  uint8(vlogCompressionBlock),
		valueLogAutoPolicy:       uint8(vlogAutoBalanced),
		valueLogBlockTargetBytes: 16 << 10,
	}
	l := &lane{}
	for i := 0; i < 8; i++ {
		db.observeVlogWriteMode(l, vlogWriteBlock, valuelog.BlockCodecSnappy, 256, 256, 64, false, 1000)
	}
	// 128 x 256 B at 0.25 ratio previously yielded K=128 (128x read amp) under balanced.
	got := db.chooseValueLogBlockWriteK(l, 128, 128*256, valuelog.BlockCodecSnappy)
	if got < 1 || got > 16 {
		t.Fatalf("balanced small-record K=%d exceeds 16x point-read cap", got)
	}
}

func TestBalancedZSTDDefaultTargetAppliesPointReadCap(t *testing.T) {
	// Default balanced ZSTD has target=16 KiB > rawLimit=8 KiB; it must still
	// apply ChooseFrameGeometry (16x read-amp + 8 KiB decoded-byte cap).
	db := &DB{
		valueLogCompressionMode:  uint8(vlogCompressionBlock),
		valueLogAutoPolicy:       uint8(vlogAutoBalanced),
		valueLogBlockCodec:       valuelog.BlockCodecZSTD,
		valueLogBlockTargetBytes: 16 << 10,
	}
	l := &lane{}
	for i := 0; i < 8; i++ {
		db.observeVlogWriteMode(l, vlogWriteBlock, valuelog.BlockCodecZSTD, 256, 256, 64, false, 1000)
	}
	// CP5 (#1177, 81ec877e): valueLogBlockRawLimit bounds cold point-read decode
	// work uniformly at 32 KiB across codecs (arbitrary 8 KiB ZSTD cliff retired).
	rawLimit := db.valueLogBlockRawLimit(l, vlogWriteBlock, valuelog.BlockCodecZSTD, false)
	if rawLimit != 32<<10 {
		t.Fatalf("balanced ZSTD rawLimit=%d want %d", rawLimit, 32<<10)
	}
	k := db.chooseValueLogBlockWriteK(l, 128, 128*256, valuelog.BlockCodecZSTD)
	if k < 1 || k > 16 {
		t.Fatalf("balanced ZSTD small-record K=%d exceeds 16x point-read cap", k)
	}
	recs := make([]valuelog.Record, 128)
	for i := range recs {
		recs[i] = valuelog.Record{RID: uint64(i + 1), Value: make([]byte, 256)}
	}
	for start := 0; start < len(recs); {
		end := nextValueLogFrameEnd(recs, start, k, rawLimit)
		if end-start > 16 {
			t.Fatalf("balanced ZSTD emitted frame [%d,%d) with %d records (>16)", start, end, end-start)
		}
		frameRaw := (end - start) * 256
		if frameRaw > rawLimit {
			t.Fatalf("balanced ZSTD emitted frame raw=%d > %d", frameRaw, rawLimit)
		}
		start = end
	}
}

func TestDefaultFrameGeometryMaxScratchBytes_RejectsOversizedGroup(t *testing.T) {
	db := &DB{
		valueLogAutoPolicy:       uint8(vlogAutoBalanced),
		valueLogBlockCodec:       valuelog.BlockCodecZSTDByteSplit4,
		valueLogBlockTargetBytes: 16 << 10,
	}
	wantBudget := defaultPointReadMaxScratchBytes
	if got := db.defaultFrameGeometryMaxScratchBytes(); got != wantBudget {
		t.Fatalf("defaultFrameGeometryMaxScratchBytes=%d want %d", got, wantBudget)
	}
	// 128 x 1 KiB under ByteSplit4 would fit a relaxed decoded cap (128 KiB),
	// but its simultaneous scratch (~444 KiB) exceeds the 256 KiB finite budget.
	dec := valuelog.ChooseFrameGeometry(valuelog.FrameGeometryBudget{
		Records:               128,
		RawPayloadBytes:       128 << 10,
		TargetCompressedBytes: 16 << 10,
		ObservedRatio:         0.20,
		Codec:                 valuelog.BlockCodecZSTDByteSplit4,
		PointReadTrace:        true,
		MaxDecodedBytes:       128 << 10,
		MaxReadAmpFactor:      128,
		MaxScratchBytes:       db.defaultFrameGeometryMaxScratchBytes(),
	})
	if dec.EstimatedScratch > wantBudget || dec.K >= 128 {
		t.Fatalf("expected finite MaxScratchBytes=%d to reject K=128, got K=%d estScratch=%d", wantBudget, dec.K, dec.EstimatedScratch)
	}
}

func TestDictWrite_DisableJournalAndNoBlockKMetricPollution(t *testing.T) {
	samples := make([][]byte, 32)
	for i := range samples {
		samples[i] = append(bytes.Repeat([]byte("dict-k1-disable-journal-payload-"), 12), []byte(fmt.Sprintf("item-%04d-val-%06d", i, i*37))...)
	}
	dictBytes, err := zstd.BuildDict(zstd.BuildDictOptions{
		ID:       42,
		Contents: samples,
		History:  samples[0],
		Offsets:  [3]int{1, 4, 8},
		Level:    zstd.SpeedFastest,
	})
	if err != nil || len(dictBytes) == 0 {
		t.Fatalf("BuildDict: len=%d err=%v", len(dictBytes), err)
	}
	const dictID = uint64(42)
	for _, queued := range []bool{false, true} {
		name := "direct"
		if queued {
			name = "queued"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			fileID, _ := valuelog.EncodeFileID(0, 1)
			path := valuelog.SegmentPath(dir, fileID)
			w, err := valuelog.NewWriter(path, fileID)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = w.Close() })

			store := &geometryRecordingDictStore{dictID: dictID, dictBytes: dictBytes, currentID: dictID, k: 1}
			db := &DB{
				dictStore:                store,
				closeCh:                  make(chan struct{}),
				disableJournal:           true,
				valueLogCompressionMode:  uint8(vlogCompressionDict),
				valueLogAutoPolicy:       uint8(vlogAutoBalanced),
				valueLogBlockCodec:       valuelog.BlockCodecZSTD,
				valueLogBlockTargetBytes: 16 << 10,
				valueLogDictMaxK:         128,
				valueLogThreshold:        1,
				lanes:                    []lane{{id: 0, vlog: w}},
			}
			t.Cleanup(func() { close(db.closeCh); db.wg.Wait() })
			db.dictCurrentCached.Store(dictID)
			db.valueLogDictLastAppliedDictID.Store(dictID)
			db.valueLogDictCurrentK.Store(1)
			l := &db.lanes[0]

			recs := make([]valuelog.Record, 32)
			for i := range recs {
				recs[i] = valuelog.Record{RID: uint64(i + 1), Value: bytes.Repeat([]byte("dict-k1-disable-journal-payload-"), 8)}
			}
			if queued {
				reqs := make([]vlogWriteRequest, len(recs))
				for i, rec := range recs {
					ack := &vlogAck{}
					ack.wg.Add(1)
					reqs[i] = vlogWriteRequest{
						rid:        rec.RID,
						value:      rec.Value,
						writeMode:  vlogWriteDict,
						dictID:     dictID,
						blockCodec: valuelog.BlockCodecZSTD,
						durability: journalDurabilityNone,
						ack:        ack,
					}
				}
				db.flushVlogRequests(l, reqs)
				for i := range reqs {
					reqs[i].ack.wg.Wait()
					if reqs[i].ack.err != nil {
						t.Fatalf("queued append[%d]: %v", i, reqs[i].ack.err)
					}
				}
			} else {
				if _, err := db.appendValueLogForRecords(l, recs, journalDurabilityNone); err != nil {
					t.Fatalf("appendValueLogForRecords: %v", err)
				}
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}

			// Verify block K stats were NOT polluted by dict appends.
			snap := snapshotLaneVlogBlockK(l)
			for i, c := range snap.Count {
				if c != 0 {
					t.Fatalf("dict append polluted vlog_block.k[%d] count=%d", i, c)
				}
			}
			// Verify emitted dict frames stayed at K=1 despite disableJournal=true.
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			off := 0
			dictFrames := 0
			for off+valuelog.HeaderSize <= len(data) {
				valLen := int(uint32(data[off+16]) | uint32(data[off+17])<<8 | uint32(data[off+18])<<16 | uint32(data[off+19])<<24)
				end := off + valuelog.HeaderSize + valLen
				if valLen <= 0 || end > len(data) {
					break
				}
				if data[off+5]&1 != 0 {
					hdr, _, _, _, decErr := valuelog.DecodeFrame(data[off+valuelog.HeaderSize : end])
					if decErr != nil {
						t.Fatalf("DecodeFrame@%d: %v", off, decErr)
					}
					if hdr.DictID != dictID {
						t.Fatalf("expected dict frame with dictID=%d, got %d (K=%d)", dictID, hdr.DictID, hdr.K)
					}
					dictFrames++
					if hdr.K > 1 {
						t.Fatalf("disableJournal overwrote authoritative K=1: emitted frame K=%d", hdr.K)
					}
				}
				off = end
			}
			if dictFrames == 0 {
				t.Fatalf("expected at least one emitted dict frame")
			}
		})
	}
}
