package compactioncert

import (
	"context"
	"fmt"
	"math/rand"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	treedb "treedb.dev"
	"treedb.dev/internal/valuelog"
)

const (
	CaseSoakAgedPlain200Gen     = "soak_aged_plain_200gen"
	CaseSoakAgedEncrypted200Gen = "soak_aged_encrypted_200gen"

	// SoakMaxMappedLeafSealedBytes and SoakMaxMappedLeafSealedSegments define
	// the tight sealed-leaf mmap eviction caps applied at standalone soak
	// process startup via ApplySoakProcessMmapBudgets.
	SoakMaxMappedLeafSealedBytes    int64 = 512 << 10
	SoakMaxMappedLeafSealedSegments       = 8
)

var (
	soakMinActiveDuration    = 5 * time.Second
	soakActiveWindow         = 140 * time.Second
	soakSettleWindow         = 35 * time.Second
	soakPollInterval         = 100 * time.Millisecond
	soakTargetSealedLeafGens = uint64(144)
)

// ApplySoakProcessMmapBudgets configures process-wide valuelog sealed-leaf mmap
// eviction caps for standalone soak binaries. Callers MUST invoke this only
// once during single-threaded process startup before opening any TreeDB
// instance or launching concurrent readers/writers.
func ApplySoakProcessMmapBudgets() {
	valuelog.MaxMappedLeafSealedBytes = SoakMaxMappedLeafSealedBytes
	valuelog.MaxMappedLeafSealedSegments = SoakMaxMappedLeafSealedSegments
}

func defaultSoakBudgets() CaseBudgets {
	return CaseBudgets{
		MinWriteOps:                  140,
		MinBGCompactions:             3,
		MinBGCompactionsDuringWrites: 3,
		MinSealedLeafGenerations:     128,
		MaxFinalBloatRatio:           2.20,
		RequireMaterialDrop:          true,
		MaxFinalLeafVLogFiles:        24,
		MaxCloseDuration:             5 * time.Second,
		MaxVMADelta:                  128,
		MaxPeakVMACount:              5000,
		MaxFDDelta:                   32,
		MaxReadAmpRatio:              16.0,
		MaxPeakMemoryBytes:           1 << 30, // 1 GiB
	}
}

// SoakScenarios returns the compressed aged-DB soak scenarios for -subset soak.
func SoakScenarios() []ScenarioSpec {
	b := defaultSoakBudgets()
	return []ScenarioSpec{
		{
			ID:          CaseSoakAgedPlain200Gen,
			Mode:        "soak_aged",
			Encrypted:   false,
			Smoke:       false,
			Description: "Compressed aged-DB soak rotating >=128 sealed leaf_vlog generations under tight sealed-leaf mmap eviction pressure and continuous writes (plaintext)",
			Budgets:     b,
		},
		{
			ID:          CaseSoakAgedEncrypted200Gen,
			Mode:        "soak_aged",
			Encrypted:   true,
			Smoke:       false,
			Description: "Compressed aged-DB soak rotating >=128 sealed leaf_vlog generations under tight sealed-leaf mmap eviction pressure and continuous writes (Tier-3 AEAD)",
			Budgets:     b,
		},
	}
}

func soakOptions(dir string, encrypted bool, keyID uint32, keySeed byte, forReopen bool) (treedb.Options, error) {
	opts, err := scenarioOptions(dir, encrypted, keyID, keySeed, false, forReopen)
	if err != nil {
		return treedb.Options{}, err
	}
	// Small 64 KiB leaf segments drive rapid rotation across >=128 sealed
	// leaf_vlog generations within a bounded nightly soak budget while keeping
	// total live data modest and compaction latency fast.
	opts.ValueLog.Generational.LeafSegmentTargetBytes = 64 << 10
	opts.ValueLog.Generational.HotSegmentTargetBytes = 256 << 10
	opts.ValueLog.Generational.WarmSegmentTargetBytes = 256 << 10
	opts.ValueLog.Generational.ColdSegmentTargetBytes = 256 << 10
	return opts, nil
}

func runSoakScenario(ctx context.Context, spec ScenarioSpec, dir string, encrypted bool, keyID uint32, keySeed byte, res *CaseResult) error {
	opts, err := soakOptions(dir, encrypted, keyID, keySeed, false)
	if err != nil {
		return err
	}
	backend, cleanup, statsFn, err := treedb.OpenBackendWithCachedLeafLogStats(opts)
	if err != nil {
		return fmt.Errorf("OpenBackendWithCachedLeafLogStats (soak): %w", err)
	}
	closed := false
	closeDB := func() error {
		if closed {
			return nil
		}
		closed = true
		return cleanup()
	}
	defer func() {
		if !closed {
			_ = closeDB()
		}
	}()

	adapter := newBackendBatchAdapter(backend, closeDB, statsFn)

	if st := adapter.Stats(); st["treedb.bg_storage_compact.enabled"] != "true" {
		return fmt.Errorf("background storage compaction is disabled (enabled=%q)", st["treedb.bg_storage_compact.enabled"])
	}

	const (
		initialKeyCount = 768
		valSize         = 4096
		overwritePerOp  = 64
		churnDelIns     = 8
		writerCadence   = 20 * time.Millisecond
	)

	expected := make(map[string][]byte, initialKeyCount+64)
	var liveBytes atomic.Int64
	var totalWritten atomic.Int64
	var nextKeySeq uint64

	// Seed the initial dataset in 64-key batches.
	for base := 0; base < initialKeyCount; base += 64 {
		sets := make(map[string][]byte, 64)
		for i := 0; i < 64 && base+i < initialKeyCount; i++ {
			id := nextKeySeq
			nextKeySeq++
			k := fmt.Sprintf("soak-%08d", id)
			sets[k] = makeDeterministicValue(valSize, id, 1)
		}
		if err := adapter.ApplyBatch(sets, nil); err != nil {
			return fmt.Errorf("soak seed batch at %d: %w", base, err)
		}
		for k, v := range sets {
			expected[k] = v
			n := int64(len(k) + len(v))
			liveBytes.Add(n)
			totalWritten.Add(n)
		}
	}

	liveKeys := make([]string, 0, initialKeyCount+64)
	for k := range expected {
		liveKeys = append(liveKeys, k)
	}
	rng := rand.New(rand.NewSource(1337))
	rng.Shuffle(len(liveKeys), func(i, j int) { liveKeys[i], liveKeys[j] = liveKeys[j], liveKeys[i] })

	// Snapshot baselines immediately after seeding and before starting the
	// continuous writer so seed-time compactions cannot satisfy active-writer
	// compaction floors.
	preWriteStats := adapter.Stats()
	compactionsBeforeWrites := parseStatUint64(preWriteStats, "treedb.bg_storage_compact.compactions")
	initialLeafGenID := parseStatUint64(preWriteStats, "treedb.leaf_generation.current_generation_id")

	var (
		writeOps     atomic.Int64
		writerStopCh = make(chan struct{})
		writerDoneCh = make(chan struct{})
		writerErrMu  sync.Mutex
		writerErr    error
	)
	setWriterErr := func(err error) {
		writerErrMu.Lock()
		if writerErr == nil {
			writerErr = err
		}
		writerErrMu.Unlock()
	}
	getWriterErr := func() error {
		writerErrMu.Lock()
		defer writerErrMu.Unlock()
		return writerErr
	}

	go func() {
		defer close(writerDoneCh)
		version := uint64(2)
		cursor := 0
		for {
			select {
			case <-writerStopCh:
				return
			case <-ctx.Done():
				return
			default:
			}

			sets := make(map[string][]byte, overwritePerOp+churnDelIns)
			deletes := make([]string, 0, churnDelIns)
			for i := 0; i < overwritePerOp && len(liveKeys) > 0; i++ {
				idx := (cursor + i) % len(liveKeys)
				k := liveKeys[idx]
				sets[k] = makeDeterministicValue(valSize, uint64(idx)+version, version)
			}
			cursor = (cursor + overwritePerOp) % len(liveKeys)

			delIndices := make([]int, 0, churnDelIns)
			for i := 0; i < churnDelIns && len(liveKeys) > overwritePerOp; i++ {
				idx := (cursor + i) % len(liveKeys)
				k := liveKeys[idx]
				if _, alreadySet := sets[k]; alreadySet {
					continue
				}
				deletes = append(deletes, k)
				delIndices = append(delIndices, idx)
			}
			newKeys := make([]string, 0, len(deletes))
			for range deletes {
				id := nextKeySeq
				nextKeySeq++
				k := fmt.Sprintf("soak-%08d", id)
				sets[k] = makeDeterministicValue(valSize, id, version)
				newKeys = append(newKeys, k)
			}

			if err := adapter.ApplyBatch(sets, deletes); err != nil {
				setWriterErr(fmt.Errorf("soak continuous batch round %d: %w", version, err))
				return
			}
			for k, v := range sets {
				if old, ok := expected[k]; ok {
					liveBytes.Add(int64(len(v)) - int64(len(old)))
				} else {
					liveBytes.Add(int64(len(k) + len(v)))
				}
				expected[k] = v
				totalWritten.Add(int64(len(k) + len(v)))
			}
			for i, k := range deletes {
				if old, ok := expected[k]; ok {
					liveBytes.Add(-int64(len(k) + len(old)))
					delete(expected, k)
				}
				if i < len(newKeys) {
					liveKeys[delIndices[i]] = newKeys[i]
				}
			}
			cursor = (cursor + len(deletes)) % len(liveKeys)

			writeOps.Add(1)
			version++

			timer := time.NewTimer(writerCadence)
			select {
			case <-writerStopCh:
				timer.Stop()
				return
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}()

	if err := observeAndConvergeSoak(ctx, dir, spec.Budgets, adapter.Stats, compactionsBeforeWrites, initialLeafGenID, &writeOps, &liveBytes, &totalWritten, getWriterErr, writerStopCh, writerDoneCh, res); err != nil {
		return err
	}

	checksum, exactLive := computeMapChecksum(expected)
	res.ExpectedLiveCount = len(expected)
	res.ExpectedChecksum = checksum
	res.LiveLogicalBytes = exactLive
	res.PeakBloatRatio = roundRatio(res.PeakTotalBytes, exactLive)
	res.FinalBloatRatio = roundRatio(res.FinalTotalBytes, exactLive)
	if res.PeakTotalBytes > res.FinalTotalBytes {
		res.ReclaimedBytes = res.PeakTotalBytes - res.FinalTotalBytes
	}

	closeStart := time.Now()
	closeErr := closeDB()
	res.CloseDurationMS = time.Since(closeStart).Milliseconds()
	if closeErr != nil {
		return fmt.Errorf("close soak db: %w", closeErr)
	}

	reopenOpts, err := soakOptions(dir, encrypted, keyID, keySeed, true)
	if err != nil {
		return err
	}
	reopened, reopenCleanup, err := treedb.OpenBackendWithCachedLeafLog(reopenOpts)
	if err != nil {
		return fmt.Errorf("reopen soak backend: %w", err)
	}
	defer func() { _ = reopenCleanup() }()

	it, err := reopened.Iterator(nil, nil)
	if err != nil {
		return fmt.Errorf("reopen soak iterator: %w", err)
	}
	return verifyKVIteratorParity(it, expected, res)
}

func sealedLeafGenerationsSpan(curGenID, initialGenID uint64) uint64 {
	if curGenID == 0 {
		return 0
	}
	if initialGenID > 0 {
		if curGenID <= initialGenID {
			return 0
		}
		return curGenID - initialGenID
	}
	return curGenID - 1
}

func sampleProcessPeaks(res *CaseResult) {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	if int64(ms.HeapAlloc) > res.PeakHeapAllocBytes {
		res.PeakHeapAllocBytes = int64(ms.HeapAlloc)
	}
	if snap, err := captureProcSnapshot(); err == nil && snap.Available {
		if snap.VMACount > res.PeakVMACount {
			res.PeakVMACount = snap.VMACount
		}
		if snap.FDCount > res.PeakFDCount {
			res.PeakFDCount = snap.FDCount
		}
		if snap.RSSBytes > res.PeakRSSBytes {
			res.PeakRSSBytes = snap.RSSBytes
		}
	}
}

func observeAndConvergeSoak(
	ctx context.Context,
	dir string,
	budgets CaseBudgets,
	statsFn func() map[string]string,
	compactionsBeforeWrites uint64,
	initialLeafGenID uint64,
	writeOps *atomic.Int64,
	liveBytes *atomic.Int64,
	totalWritten *atomic.Int64,
	getWriterErr func() error,
	writerStopCh chan struct{},
	writerDoneCh chan struct{},
	res *CaseResult,
) error {
	var (
		peakStorage       int64
		peakLeafVLogFiles int
		maxSealedGens     uint64
		writerStopped     bool
	)
	stopWriter := func() error {
		if writerStopped {
			return nil
		}
		writerStopped = true
		close(writerStopCh)
		select {
		case <-writerDoneCh:
			return nil
		case <-ctx.Done():
			return fmt.Errorf("stop soak writer timed out waiting for active batch: %w", ctx.Err())
		}
	}
	defer func() { _ = stopWriter() }()

	sampleDisk := func() (diskMetrics, error) {
		m, err := measureStorageDir(dir)
		if err != nil {
			return m, err
		}
		if m.StorageBytes > peakStorage {
			peakStorage = m.StorageBytes
		}
		if m.LeafVLogFiles > peakLeafVLogFiles {
			peakLeafVLogFiles = m.LeafVLogFiles
		}
		return m, nil
	}

	targetSealedGens := budgets.MinSealedLeafGenerations
	if soakTargetSealedLeafGens > targetSealedGens {
		targetSealedGens = soakTargetSealedLeafGens
	}

	activeStart := time.Now()
	activeDeadline := time.Now().Add(soakActiveWindow)
	pollTicker := time.NewTicker(soakPollInterval)
	defer pollTicker.Stop()

	for {
		if wErr := getWriterErr(); wErr != nil {
			return wErr
		}
		if _, err := sampleDisk(); err != nil {
			return fmt.Errorf("sample soak disk during writes: %w", err)
		}
		sampleProcessPeaks(res)

		st := statsFn()
		runs := parseStatUint64(st, "treedb.bg_storage_compact.runs")
		compactions := parseStatUint64(st, "treedb.bg_storage_compact.compactions")
		duringWrites := compactionsDelta(compactions, compactionsBeforeWrites)
		curGenID := parseStatUint64(st, "treedb.leaf_generation.current_generation_id")
		if sealed := sealedLeafGenerationsSpan(curGenID, initialLeafGenID); sealed > maxSealedGens {
			maxSealedGens = sealed
		}
		res.BGCompactionRuns = runs
		res.BGCompactions = compactions
		res.BGCompactionsDuringWrite = duringWrites
		res.SealedLeafGenerationsProduced = maxSealedGens
		res.LastBGBand = parseStatInt(st, "treedb.bg_storage_compact.band")
		res.NoProgressStreak = parseStatUint64(st, "treedb.bg_storage_compact.no_progress_streak")
		res.StaleAuditStreak = parseStatUint64(st, "treedb.bg_storage_compact.stale_audit_streak")
		res.BackoffUntilUnix = int64(parseStatUint64(st, "treedb.bg_storage_compact.backoff_until_unix"))
		res.LastBGErr = strings.TrimSpace(st["treedb.bg_storage_compact.last_err"])

		ops := writeOps.Load()
		enoughWrites := ops >= budgets.MinWriteOps
		enoughGens := maxSealedGens >= targetSealedGens
		enoughCompactions := duringWrites >= budgets.MinBGCompactionsDuringWrites
		if enoughWrites && enoughGens && enoughCompactions && time.Since(activeStart) >= soakMinActiveDuration {
			break
		}
		if time.Now().After(activeDeadline) {
			break
		}
		select {
		case <-ctx.Done():
			res.WriteOpsCompleted = writeOps.Load()
			res.TotalBytesWritten = totalWritten.Load()
			res.PeakTotalBytes = peakStorage
			res.PeakLeafVLogFiles = peakLeafVLogFiles
			if cur, sErr := measureStorageDir(dir); sErr == nil {
				res.FinalTotalBytes = cur.StorageBytes
				res.WALBytes = cur.WALBytes
				res.FinalLeafVLogFiles = cur.LeafVLogFiles
				res.FinalValueVLogFiles = cur.ValueVLogFiles
			}
			return fmt.Errorf("soak context expired during active continuous writes (ops=%d sealed_gens=%d compactions=%d during_writes=%d): %w",
				ops, maxSealedGens, compactions, duringWrites, ctx.Err())
		case <-pollTicker.C:
		}
	}

	if err := stopWriter(); err != nil {
		return err
	}
	if wErr := getWriterErr(); wErr != nil {
		return wErr
	}
	// Freeze SealedLeafGenerationsProduced right when the continuous writer
	// finishes so post-writer compaction seals during settlement cannot lift
	// an under-target active run (e.g. 127 -> 128) past MinSealedLeafGenerations.
	if st := statsFn(); st != nil {
		curGenID := parseStatUint64(st, "treedb.leaf_generation.current_generation_id")
		if sealed := sealedLeafGenerationsSpan(curGenID, initialLeafGenID); sealed > maxSealedGens {
			maxSealedGens = sealed
		}
	}
	res.SealedLeafGenerationsProduced = maxSealedGens

	settleDeadline := time.Now().Add(soakSettleWindow)
	var finalDisk diskMetrics
	for {
		var err error
		finalDisk, err = sampleDisk()
		if err != nil {
			return fmt.Errorf("sample soak disk during settle: %w", err)
		}
		sampleProcessPeaks(res)

		st := statsFn()
		res.BGCompactionRuns = parseStatUint64(st, "treedb.bg_storage_compact.runs")
		res.BGCompactions = parseStatUint64(st, "treedb.bg_storage_compact.compactions")
		res.LastBGBand = parseStatInt(st, "treedb.bg_storage_compact.band")
		res.NoProgressStreak = parseStatUint64(st, "treedb.bg_storage_compact.no_progress_streak")
		res.StaleAuditStreak = parseStatUint64(st, "treedb.bg_storage_compact.stale_audit_streak")
		res.BackoffUntilUnix = int64(parseStatUint64(st, "treedb.bg_storage_compact.backoff_until_unix"))
		res.LastBGErr = strings.TrimSpace(st["treedb.bg_storage_compact.last_err"])

		curLive := maxInt64(liveBytes.Load(), 1)
		curRatio := float64(finalDisk.StorageBytes) / float64(curLive)
		materialDrop := peakStorage > finalDisk.StorageBytes || curRatio <= 1.35
		converged := res.BGCompactions >= budgets.MinBGCompactions &&
			curRatio <= budgets.MaxFinalBloatRatio &&
			finalDisk.LeafVLogFiles <= budgets.MaxFinalLeafVLogFiles &&
			materialDrop
		if converged || time.Now().After(settleDeadline) {
			break
		}
		select {
		case <-ctx.Done():
			break
		case <-pollTicker.C:
		}
		if ctx.Err() != nil {
			break
		}
	}

	res.WriteOpsCompleted = writeOps.Load()
	res.TotalBytesWritten = totalWritten.Load()
	res.PeakTotalBytes = peakStorage
	res.FinalTotalBytes = finalDisk.StorageBytes
	res.WALBytes = finalDisk.WALBytes
	res.PeakLeafVLogFiles = peakLeafVLogFiles
	res.FinalLeafVLogFiles = finalDisk.LeafVLogFiles
	res.FinalValueVLogFiles = finalDisk.ValueVLogFiles
	return nil
}
