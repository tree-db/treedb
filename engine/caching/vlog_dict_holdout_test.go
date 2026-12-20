package caching

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	mrand "math/rand"
	"sync"
	"testing"
	"time"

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

type rejectGuardDictStore struct {
	mu       sync.Mutex
	setKCall int
	lastID   uint64
	lastK    int
	putCalls int
}

func (s *rejectGuardDictStore) PutDictBytes(_ context.Context, _ []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.putCalls++
	return uint64(100 + s.putCalls), nil
}

func (s *rejectGuardDictStore) SetCurrent(_ context.Context, _ uint64) error { return nil }

func (s *rejectGuardDictStore) SetK(_ context.Context, dictID uint64, k int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.setKCall++
	s.lastID = dictID
	s.lastK = k
	return nil
}

func (s *rejectGuardDictStore) GetCurrent(_ context.Context) (uint64, error) { return 7, nil }
func (s *rejectGuardDictStore) GetDictBytes(_ context.Context, _ uint64) ([]byte, error) {
	return nil, nil
}

func TestAutoDictionaryHoldout_PolicyRejectDoesNotMutateAppliedHashOrIncumbentK(t *testing.T) {
	const (
		incHash uint64 = 0x1111
		rejHash uint64 = 0x2222
		incID   uint64 = 7
		incK    uint32 = 4
	)

	store := &rejectGuardDictStore{}
	tr := compression.NewTrainer(compression.TrainConfig{
		TrainBytes:     1 << 20,
		MinRecords:     16,
		MaxRecordBytes: 4096,
	}, compression.Config{Kind: compression.KindZSTD, Level: zstd.SpeedFastest}, false, false)
	if tr == nil {
		t.Fatal("NewTrainer returned nil")
	}
	defer func() {
		tr.Close()
		tr.Wait()
	}()

	db := &DB{
		dictStore:               store,
		valueLogDictTrainer:     tr,
		valueLogCompressionMode: uint8(vlogCompressionDict),
		valueLogAutoPolicy:      uint8(vlogAutoSize),
	}
	db.valueLogDictTrainerByClass[vlogDictClassSingleValue] = tr
	db.valueLogDictLastAppliedDictHash.Store(incHash)
	db.valueLogDictLastAppliedDictHashByClass[vlogDictClassSingleValue].Store(incHash)
	db.valueLogDictLastAppliedDictID.Store(incID)
	db.valueLogDictLastAppliedDictIDByClass[vlogDictClassSingleValue].Store(incID)
	db.valueLogDictCurrentK.Store(incK)
	db.valueLogDictCurrentKByClass[vlogDictClassSingleValue].Store(incK)

	// Candidate has a different K (16) and fails policy admission (negative net margin).
	rejected := &compression.ActiveProfile{
		DictHash:                  rejHash,
		DictBytes:                 8192,
		Dict:                      make([]byte, 8192),
		K:                         16,
		PayloadRatio:              0.25,
		TotalRatio:                0.25,
		AvgSampleBytes:            240,
		Samples:                   256,
		HoldoutRawBytes:           31104,
		HoldoutDictStoredBytes:    7709,
		HoldoutBestNoDictBytes:    9769,
		HoldoutBestNoDictCodec:    "zstd",
		HoldoutAmortizedDictBytes: 3932,
		HoldoutLegacyRatio:        0.248,
		HoldoutNetMarginBytes:     -1872,
	}
	tr.AcceptProfile(rejected)

	// Apply twice to simulate the trainer callback followed by the immediate kick.
	db.applyValueLogDictProfileForClass(vlogDictClassSingleValue)
	db.applyValueLogDictProfileForClass(vlogDictClassSingleValue)

	store.mu.Lock()
	setKCalls := store.setKCall
	putCalls := store.putCalls
	store.mu.Unlock()
	if setKCalls != 0 {
		t.Fatalf("expected rejected candidate never to call SetK on incumbent, got %d calls", setKCalls)
	}
	if putCalls != 0 {
		t.Fatalf("expected rejected candidate never to publish dict bytes, got %d calls", putCalls)
	}
	if got := db.valueLogDictLastAppliedDictHashByClass[vlogDictClassSingleValue].Load(); got != incHash {
		t.Fatalf("applied hash corrupted by rejected dict: got %x want %x", got, incHash)
	}
	if got := db.valueLogDictLastAppliedDictHash.Load(); got != incHash {
		t.Fatalf("global applied hash corrupted by rejected dict: got %x want %x", got, incHash)
	}
	if got := db.valueLogDictLastRejectedDictHashByClass[vlogDictClassSingleValue].Load(); got != rejHash {
		t.Fatalf("expected rejected hash %x tracked separately, got %x", rejHash, got)
	}
	if got := db.valueLogDictCurrentKByClass[vlogDictClassSingleValue].Load(); got != incK {
		t.Fatalf("incumbent K mutated by rejected dict: got %d want %d", got, incK)
	}
}

func TestAutoDictionaryHoldout_BalancedPolicyNonzeroDecodeBothSides(t *testing.T) {
	db := &DB{
		valueLogCompressionMode: uint8(vlogCompressionAuto),
		valueLogAutoPolicy:      uint8(vlogAutoBalanced),
	}

	// Balanced policy requires >= 10% extra savings vs best no-dict codec.
	// With default DurabilityStrictFsync (wT=0.35, wS=0.65), net dict bytes
	// 35,705 vs baseline 40,500 (~11.8% savings) passes admission and puts
	// balanced competition right on the decode-cost boundary.
	dictWins := &compression.ActiveProfile{
		DictHash:                  10,
		DictBytes:                 8192,
		Dict:                      make([]byte, 8192),
		K:                         4,
		PayloadRatio:              0.254,
		TotalRatio:                0.254,
		AvgSampleBytes:            240,
		Samples:                   512,
		EncodeNsEstimate:          500, // 500 * 512 = 256,000 ns
		DecodeNsEstimate:          400, // 400 * 512 = 204,800 ns
		HoldoutRawBytes:           124416,
		HoldoutDictStoredBytes:    31609,
		HoldoutBestNoDictBytes:    40500,
		HoldoutBestNoDictCodec:    "zstd",
		HoldoutBestNoDictEncodeNs: 260000,
		HoldoutBestNoDictDecodeNs: 220000, // nonzero baseline decode cost
		HoldoutAmortizedDictBytes: 4096,
		HoldoutLegacyRatio:        0.254,
		HoldoutNetMarginBytes:     4795,
	}
	if !db.admitTrainedValueLogDictProfile(vlogDictClassSingleValue, dictWins) {
		t.Fatal("expected balanced policy to admit dictionary when both sides carry comparable nonzero decode costs")
	}

	// Same byte savings, but with zero baseline decode cost (the old bug) the
	// dict loses balanced competition when dict decode is non-negligible.
	// base: 0.35*1.0 + 0.65*(124416/40500) = 2.3468
	// dict: 0.35*(260000/1280000) + 0.65*(124416/35705) = 2.3361
	dictWithZeroBaselineDecode := *dictWins
	dictWithZeroBaselineDecode.HoldoutBestNoDictDecodeNs = 0
	dictWithZeroBaselineDecode.DecodeNsEstimate = 2000 // 2000 * 512 = 1,024,000 ns
	if db.admitTrainedValueLogDictProfile(vlogDictClassSingleValue, &dictWithZeroBaselineDecode) {
		t.Fatal("expected balanced policy to reject dictionary when baseline decode cost is artificially zero")
	}

	// Restoring the nonzero baseline decode cost flips balanced competition back
	// to the dictionary, proving both sides participate in scoring.
	dictWithComparableDecode := dictWithZeroBaselineDecode
	dictWithComparableDecode.HoldoutBestNoDictDecodeNs = 1050000
	if !db.admitTrainedValueLogDictProfile(vlogDictClassSingleValue, &dictWithComparableDecode) {
		t.Fatal("expected balanced policy to admit dictionary once comparable nonzero baseline decode cost is supplied")
	}
}

func TestAutoDictionaryHoldout_LZ4BlockCodecPinStillAdmitsTrainedDict(t *testing.T) {
	// Mirrors ProfileNoWALFast + ValueLogCompressionAuto + ValueLogAutoSize +
	// EnableValueLogDictCompression: BlockCodec defaults to LZ4, which must not
	// exclude the trained dictionary candidate or zstd baseline during holdout
	// admission.
	db := &DB{
		disableJournal:          true,
		valueLogCompressionMode: uint8(vlogCompressionAuto),
		valueLogAutoPolicy:      uint8(vlogAutoSize),
		valueLogBlockCodec:      valuelog.BlockCodecLZ4,
	}
	winning := &compression.ActiveProfile{
		DictHash:                  42,
		DictBytes:                 4190,
		Dict:                      make([]byte, 4190),
		K:                         4,
		PayloadRatio:              0.170,
		TotalRatio:                0.256,
		AvgSampleBytes:            245,
		Samples:                   134,
		EncodeNsEstimate:          100,
		DecodeNsEstimate:          100,
		HoldoutRawBytes:           32830,
		HoldoutDictStoredBytes:    8404,
		HoldoutBestNoDictBytes:    12500,
		HoldoutBestNoDictCodec:    "zstd",
		HoldoutBestNoDictEncodeNs: 13400,
		HoldoutBestNoDictDecodeNs: 13400,
		HoldoutAmortizedDictBytes: 1024,
		HoldoutLegacyRatio:        0.256,
		HoldoutNetMarginBytes:     3072,
	}
	if !db.admitTrainedValueLogDictProfile(vlogDictClassSingleValue, winning) {
		t.Fatal("expected winning trained dictionary to be admitted when Auto mode has BlockCodecLZ4 default")
	}
}

func TestAutoDictionaryHoldout_CachingGrowthResumesPausedBootstrap(t *testing.T) {
	tr := compression.NewTrainer(compression.TrainConfig{
		TrainBytes:          16 << 10,
		DictBytes:           8 << 10,
		MinRecords:          16,
		MaxRecordBytes:      4 << 10,
		SampleStride:        1,
		ExpectedUsefulBytes: 16 << 20,
		LossCooldown:        10 * time.Minute,
	}, compression.Config{Kind: compression.KindZSTD, Level: zstd.SpeedFastest}, false, false)
	if tr == nil {
		t.Fatal("NewTrainer returned nil")
	}
	defer func() {
		tr.Close()
		tr.Wait()
	}()
	tr.SetAutotuneCandidates([]int{1, 2, 4}, []int{8 << 10}, []int{8 << 10})

	db := &DB{
		valueLogCompressionMode: uint8(vlogCompressionDict),
		valueLogAutoPolicy:      uint8(vlogAutoSize),
		valueLogDictTrain:       compression.TrainConfig{TrainBytes: 16 << 10},
		valueLogDictTrainer:     tr,
	}
	db.valueLogDictTrainerByClass[vlogDictClassSingleValue] = tr

	makeNoiseBatch := func(n, size int) []valuelog.Record {
		recs := make([]valuelog.Record, n)
		for i := range recs {
			buf := make([]byte, size)
			_, _ = rand.Read(buf)
			recs[i].Value = buf
		}
		return recs
	}

	// Drive 4 consecutive losses purely through the caching batch API.
	for round := 0; round < compression.DefaultTrainMaxConsecutiveLosses; round++ {
		wantRejects := uint64(round + 1)
		deadline := time.Now().Add(5 * time.Second)
		for tr.Stats().ProfileRejects < wantRejects {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for reject %d (stats=%+v)", wantRejects, tr.Stats())
			}
			db.valueLogDictCollectSamplesForClass(makeNoiseBatch(24, 1024), vlogDictClassSingleValue)
			time.Sleep(10 * time.Millisecond)
		}
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && (!tr.BootstrapPaused() || tr.Stats().Training) {
		time.Sleep(10 * time.Millisecond)
	}
	if !tr.BootstrapPaused() {
		t.Fatalf("expected trainer to enter bootstrap cooldown after 4 losses (stats=%+v)", tr.Stats())
	}

	// Build stable shared-vocab records and feed them purely via the caching
	// collection API with a 10-minute cooldown active.
	const vocabCount = 64
	vocab := make([][]byte, vocabCount)
	for i := range vocab {
		vocab[i] = []byte(fmt.Sprintf(
			`"cache_field_%02d":{"region":"cluster-%02d","owner":"svc-%02d","tier":"gold-%02d","schema":"v%02d-metrics-envelope"},`,
			i, i%16, i%24, i%8, i%5,
		))
	}
	rng := mrand.New(mrand.NewSource(909))
	stable := make([]valuelog.Record, 256)
	for i := range stable {
		var buf bytes.Buffer
		buf.WriteByte('{')
		buf.Write(vocab[rng.Intn(vocabCount)])
		buf.Write(vocab[rng.Intn(vocabCount)])
		fmt.Fprintf(&buf, `"id":%08d,"ts":%d}`, i, 1700000000+i*13)
		stable[i].Value = buf.Bytes()
	}

	deadline = time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		db.valueLogDictCollectSamplesForClass(stable, vlogDictClassSingleValue)
		if p, ok := tr.ActiveProfile(); ok && p != nil {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("expected workload growth via caching API to resume bootstrap and accept dict (stats=%+v)", tr.Stats())
}
