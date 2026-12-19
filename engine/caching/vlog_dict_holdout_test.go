package caching

import (
	"sync"
	"testing"

	"github.com/tree-db/compress/zstd"
	"treedb.dev/internal/compression"
	"treedb.dev/internal/valuelog"
)

func TestAutoDictionaryHoldout_NestedEncodedPayloadExcluded(t *testing.T) {
	db := &DB{indexOuterLeavesInValueLog: true}

	// ZSTD frame magic must be excluded.
	zstdFrame := []byte{0x28, 0xB5, 0x2F, 0xFD, 0x00, 0x00, 0x01}
	if !db.isNestedAlreadyEncodedValue(zstdFrame) {
		t.Fatal("expected ZSTD frame payload to be excluded as nested encoded")
	}

	// Snappy/S2 framed stream magic must be excluded.
	snappyStream := []byte{0xFF, 0x06, 0x00, 0x00, 's', 'N', 'a', 'P', 'p', 'Y', 0x00}
	if !db.isNestedAlreadyEncodedValue(snappyStream) {
		t.Fatal("expected Snappy/S2 stream payload to be excluded as nested encoded")
	}

	// TOL2 outer-leaf payload with Snappy/LZ4 codec must be excluded; codec=none allowed.
	tol2Compressed := []byte{'T', 'O', 'L', '2', 0, outerLeafCodecSnappyID, 0, 0, 0, 0}
	if !db.isNestedAlreadyEncodedValue(tol2Compressed) {
		t.Fatal("expected TOL2 Snappy outer-leaf payload to be excluded")
	}
	tol2LZ4 := []byte{'T', 'O', 'L', '2', 0, outerLeafCodecLZ4ID, 0, 0, 0, 0}
	if !db.isNestedAlreadyEncodedValue(tol2LZ4) {
		t.Fatal("expected TOL2 LZ4 outer-leaf payload to be excluded")
	}
	tol2Raw := []byte{'T', 'O', 'L', '2', 0, outerLeafCodecNoneID, 0, 0, 0, 0}
	if db.isNestedAlreadyEncodedValue(tol2Raw) {
		t.Fatal("expected uncompressed TOL2 outer-leaf payload to remain eligible")
	}

	plain := []byte(`{"event":"ok","service":"treedb"}`)
	if db.isNestedAlreadyEncodedValue(plain) {
		t.Fatal("expected plain structured payload to remain eligible")
	}
}

func TestAutoDictionaryHoldout_AdmitAndRejectViaPolicy(t *testing.T) {
	db := &DB{
		valueLogCompressionMode: uint8(vlogCompressionDict),
		valueLogAutoPolicy:      uint8(vlogAutoSize),
	}

	// Positive legacy ratio (0.25) vs raw, but negative net margin once
	// retained dict storage + best non-dict ZSTD baseline are counted.
	losing := &compression.ActiveProfile{
		DictHash:                  1,
		DictBytes:                 8192,
		Dict:                      make([]byte, 8192),
		K:                         4,
		PayloadRatio:              0.25,
		TotalRatio:                0.25,
		AvgSampleBytes:            240,
		Samples:                   256,
		HoldoutRawBytes:           31104,
		HoldoutDictStoredBytes:    7709,
		HoldoutBestNoDictBytes:    9769,
		HoldoutBestNoDictCodec:    "zstd",
		HoldoutAmortizedDictBytes: 3932, // 7709 + 3932 = 11641 > 9769
		HoldoutLegacyRatio:        0.248,
		HoldoutNetMarginBytes:     -1872,
	}
	if db.admitTrainedValueLogDictProfile(vlogDictClassSingleValue, losing) {
		t.Fatal("expected policy to reject dictionary with negative net holdout margin")
	}

	// Grown stable population: net dict bytes beat best non-dict ZSTD by > 5%.
	winning := &compression.ActiveProfile{
		DictHash:                  2,
		DictBytes:                 8192,
		Dict:                      make([]byte, 8192),
		K:                         4,
		PayloadRatio:              0.254,
		TotalRatio:                0.254,
		AvgSampleBytes:            240,
		Samples:                   512,
		HoldoutRawBytes:           124416,
		HoldoutDictStoredBytes:    31609,
		HoldoutBestNoDictBytes:    39057,
		HoldoutBestNoDictCodec:    "zstd",
		HoldoutAmortizedDictBytes: 4096, // 31609 + 4096 = 35705 <= 39057 * 0.95 (37104)
		HoldoutLegacyRatio:        0.254,
		HoldoutNetMarginBytes:     3352,
	}
	if !db.admitTrainedValueLogDictProfile(vlogDictClassSingleValue, winning) {
		t.Fatal("expected policy to admit dictionary with sustained positive net holdout margin")
	}
}

func TestAutoDictionaryHoldout_ConcurrentCollectAndQuiesce(t *testing.T) {
	tr := compression.NewTrainer(compression.TrainConfig{
		TrainBytes:     1 << 20,
		MinRecords:     100,
		MaxRecordBytes: 1024,
	}, compression.Config{Kind: compression.KindZSTD, Level: zstd.SpeedFastest}, false, false)
	if tr == nil {
		t.Fatal("NewTrainer returned nil")
	}
	db := &DB{
		dictStore:           quiesceValueLogDictStore{},
		valueLogDictTrain:   compression.TrainConfig{TrainBytes: 1 << 20},
		valueLogDictTrainer: tr,
	}
	db.valueLogDictTrainerByClass[vlogDictClassSingleValue] = tr

	records := make([]valuelog.Record, 16)
	for i := range records {
		records[i].Value = []byte(`{"service":"treedb","op":"put","status":"ok"}`)
	}

	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < 200; j++ {
				db.valueLogDictCollectSamplesForClass(records, vlogDictClassSingleValue)
				db.valueLogDictCollectSampleForClass(records[0].Value, vlogDictClassSingleValue)
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		db.QuiesceValueLogDictTraining()
	}()
	close(start)
	wg.Wait()

	if !db.valueLogDictQuiesced.Load() {
		t.Fatal("expected DB dictionary training to remain quiesced")
	}
	db.ensureValueLogDictTrainer()
	if db.valueLogDictTrainer != nil || db.valueLogDictTrainerByClass[vlogDictClassSingleValue] != nil {
		t.Fatal("expected quiesced DB not to restart dictionary trainer")
	}
	tr.SignalDegraded(1)
	if tr.ShouldCollect() {
		t.Fatal("expected closed trainer not to restart collecting on SignalDegraded")
	}
}
