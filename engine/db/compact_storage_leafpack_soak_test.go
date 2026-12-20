package db

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func leafPackSoakLiveValue(idx int, ver uint64) []byte {
	const payloadLen = 128
	out := make([]byte, 8+payloadLen)
	binary.BigEndian.PutUint64(out[:8], ver)
	x := uint64(idx+1)*0x9e3779b97f4a7c15 ^ ver*0xbf58476d1ce4e5b9 ^ 0x94d049bb133111eb
	for off := 8; off < len(out); off += 8 {
		x ^= x >> 12
		x ^= x << 25
		x ^= x >> 27
		v := x * 0x2545f4914f6cdd1d
		binary.LittleEndian.PutUint64(out[off:off+8], v)
	}
	return out
}

func leafPackSoakVerifyLiveValue(idx int, val []byte) (uint64, bool) {
	if len(val) != 8+128 {
		return 0, false
	}
	ver := binary.BigEndian.Uint64(val[:8])
	return ver, bytes.Equal(val, leafPackSoakLiveValue(idx, ver))
}

func leafPackSoakDirBytesAndFiles(t *testing.T, dir string) (int64, int) {
	t.Helper()
	var total int64
	var files int
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		if d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		total += info.Size()
		files++
		return nil
	})
	if err != nil && !os.IsNotExist(err) {
		t.Fatalf("WalkDir(%q): %v", dir, err)
	}
	return total, files
}

func TestCompactStorage_LeafPackBoundedOnlineCatchUpSoak(t *testing.T) {
	numGens := 24
	if testing.Short() {
		numGens = 18
	}
	const (
		keysPerGen      = 192
		overwritePerGen = 160 // leaves ~17% live (~83% dead) per sealed generation
		maxGensPerPass  = 4
		maxPassesPerRun = 2
		maxRounds       = 16
		liveKeyCount    = 16
	)

	dir := t.TempDir()
	db, leafLog := openLeafGenerationPackPublicationTestDB(t, dir)
	closed := false
	defer func() {
		if !closed {
			closeLeafGenerationPackPublicationTestDB(t, db, leafLog)
		}
	}()

	expectedSeeded := make(map[string][]byte, numGens*keysPerGen+16)
	writeSeedBatch := func(prefix string, start, count, version int) {
		t.Helper()
		b := db.NewBatch()
		for i := start; i < start+count; i++ {
			k := fmt.Sprintf("%s-%04d", prefix, i)
			v := leafPackContentionPayload(i^int(prefix[len(prefix)-1])<<8, version)
			if err := b.Set([]byte(k), v); err != nil {
				_ = b.Close()
				t.Fatalf("Set(%s): %v", k, err)
			}
			expectedSeeded[k] = v
		}
		if err := b.WriteSync(); err != nil {
			_ = b.Close()
			t.Fatalf("WriteSync(%s): %v", prefix, err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("Close(%s): %v", prefix, err)
		}
	}

	// Build many sealed leaf_vlog generations with substantial dead space while
	// keeping live survivor keys in every generation so each is a pack candidate.
	for g := 0; g < numGens; g++ {
		prefix := fmt.Sprintf("g%02d", g)
		writeSeedBatch(prefix, 0, keysPerGen, 1)
		if err := leafLog.rotateLeaf(); err != nil {
			t.Fatalf("rotateLeaf gen %d: %v", g, err)
		}
	}
	for g := 0; g < numGens; g++ {
		prefix := fmt.Sprintf("g%02d", g)
		writeSeedBatch(prefix, 0, overwritePerGen, 2)
		if (g+1)%6 == 0 {
			if err := leafLog.rotateLeaf(); err != nil {
				t.Fatalf("rotateLeaf overwrite %d: %v", g, err)
			}
		}
	}
	writeSeedBatch("anchor", 0, 16, 1)
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 1: %v", err)
	}
	writeSeedBatch("anchor", 0, 16, 2)
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 2: %v", err)
	}

	initialSealedGens, initialSealedBytes := db.LeafGenerationSealedDebt()
	initialLeafBytes, initialLeafFiles := leafPackSoakDirBytesAndFiles(t, LeafLogDirPath(dir))
	if initialSealedGens < numGens {
		t.Fatalf("setup produced only %d sealed generations, want >= %d", initialSealedGens, numGens)
	}
	initialPlan, err := db.CompactStoragePlan(context.Background(), CompactStorageOptions{
		Mode:                            CompactStorageFull,
		LeafPackMaxGenerationsPerPass:   maxGensPerPass,
		LeafPackMinExpectedReclaimBytes: 1,
		LeafPackMinReclaimPerCopyPPM:    1,
	})
	if err != nil {
		t.Fatalf("initial CompactStoragePlan: %v", err)
	}
	initialDeadBytes := initialPlan.LeafGenerationPlan.CandidateBytesDead
	t.Logf("initial: sealed_gens=%d sealed_bytes=%d leaf_bytes=%d leaf_files=%d candidate_gens=%d dead_bytes=%d live_bytes=%d",
		initialSealedGens, initialSealedBytes, initialLeafBytes, initialLeafFiles,
		len(initialPlan.LeafGenerationPlan.Candidates), initialDeadBytes, initialPlan.LeafGenerationPlan.CandidateBytesLive)

	survivorKeys := make([]string, 0, numGens)
	for g := 0; g < numGens; g++ {
		survivorKeys = append(survivorKeys, fmt.Sprintf("g%02d-%04d", g, keysPerGen-1))
	}

	stopWorkers := make(chan struct{})
	var wg sync.WaitGroup
	var workerErrMu sync.Mutex
	var workerErr error
	recordErr := func(err error) {
		workerErrMu.Lock()
		if workerErr == nil {
			workerErr = err
		}
		workerErrMu.Unlock()
	}

	var liveWrites atomic.Int64
	var liveReads atomic.Int64
	expectedLive := make(map[string][]byte, liveKeyCount)
	var expectedLiveMu sync.Mutex
	var lastLiveVer [liveKeyCount]uint64

	// Concurrent online writer exercising live commits while bounded compaction runs.
	writerReady := make(chan struct{}, 1)
	firstWriteDone := make(chan struct{})
	var firstWriteDoneOnce sync.Once
	var firstWriteCompleted atomic.Bool
	markFirstWriteDone := func() {
		firstWriteDoneOnce.Do(func() {
			close(firstWriteDone)
		})
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		var ver uint64
		writeOne := func() bool {
			ver++
			idx := int(ver) % liveKeyCount
			key := fmt.Sprintf("live-%03d", idx)
			val := leafPackSoakLiveValue(idx, ver)
			if err := db.SetSync([]byte(key), val); err != nil {
				recordErr(fmt.Errorf("concurrent SetSync(%s, v=%d): %w", key, ver, err))
				return false
			}
			expectedLiveMu.Lock()
			expectedLive[key] = val
			expectedLiveMu.Unlock()
			liveWrites.Add(1)
			return true
		}
		select {
		case <-stopWorkers:
			markFirstWriteDone()
			return
		case <-writerReady:
			ok := writeOne()
			if ok {
				firstWriteCompleted.Store(true)
			}
			markFirstWriteDone()
			if !ok {
				return
			}
		}
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopWorkers:
				return
			case <-ticker.C:
				if !writeOne() {
					return
				}
			}
		}
	}()

	// Concurrent online reader checking immutable survivor exact values and live key monotonicity.
	wg.Add(1)
	go func() {
		defer wg.Done()
		step := 0
		for {
			select {
			case <-stopWorkers:
				return
			default:
			}
			sk := survivorKeys[step%len(survivorKeys)]
			got, err := db.Get([]byte(sk))
			if err != nil {
				recordErr(fmt.Errorf("concurrent Get(%s): %w", sk, err))
				return
			}
			if want := expectedSeeded[sk]; !bytes.Equal(got, want) {
				recordErr(fmt.Errorf("concurrent Get(%s) mismatch: got len=%d want len=%d", sk, len(got), len(want)))
				return
			}

			lIdx := step % liveKeyCount
			lk := fmt.Sprintf("live-%03d", lIdx)
			lv, err := db.Get([]byte(lk))
			if err != nil {
				recordErr(fmt.Errorf("concurrent Get(%s): %w", lk, err))
				return
			}
			if lv == nil {
				if lastLiveVer[lIdx] != 0 {
					recordErr(fmt.Errorf("concurrent Get(%s) disappeared after observing version=%d", lk, lastLiveVer[lIdx]))
					return
				}
			} else {
				ver, ok := leafPackSoakVerifyLiveValue(lIdx, lv)
				if !ok {
					recordErr(fmt.Errorf("concurrent Get(%s) corrupt live payload len=%d", lk, len(lv)))
					return
				}
				if ver < lastLiveVer[lIdx] {
					recordErr(fmt.Errorf("concurrent Get(%s) version regressed: got=%d prev=%d", lk, ver, lastLiveVer[lIdx]))
					return
				}
				lastLiveVer[lIdx] = ver
			}
			liveReads.Add(1)
			step++
			if step%16 == 0 {
				time.Sleep(time.Millisecond)
			}
		}
	}()

	// Stop if we hit a 5x+ reduction in sealed generations and drained dead space.
	targetSealedGens := (initialSealedGens - 1) / 5
	if targetSealedGens < 1 {
		targetSealedGens = 1
	}

	var (
		totalPackPasses            int
		rounds                     int
		sealedGens                 = initialSealedGens
		sealedBytes                = initialSealedBytes
		prevSealedGens             = initialSealedGens
		peakSealedGens             = initialSealedGens
		consecutiveSealedGrowth    int
		maxConsecutiveSealedGrowth int
		writesDuringCompact        int64
		readsDuringCompact         int64
		onlineDeadBytes            = initialDeadBytes
		onlinePlanRound            = -1
		lastDeadBytes              = initialDeadBytes
		nonProgressRuns            int
	)

	var writerTriggerOnce sync.Once
	var firstWriteTimedOut atomic.Bool
	db.compactStorageBeforePhase = func(name string) {
		if name != "leaf-generation-pack-1" {
			return
		}
		writerTriggerOnce.Do(func() {
			writerReady <- struct{}{}
			timer := time.NewTimer(5 * time.Second)
			defer timer.Stop()
			select {
			case <-firstWriteDone:
			case <-timer.C:
				firstWriteTimedOut.Store(true)
			}
		})
	}
	t.Cleanup(func() { db.compactStorageBeforePhase = nil })

	for r := 1; r <= maxRounds; r++ {
		rounds = r
		writesBefore := liveWrites.Load()
		readsBefore := liveReads.Load()
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		stats, err := db.CompactStorage(ctx, CompactStorageOptions{
			Mode:                            CompactStorageFull,
			LeafPackMaxPasses:               maxPassesPerRun,
			LeafPackMaxGenerationsPerPass:   maxGensPerPass,
			LeafPackMinExpectedReclaimBytes: 1,
			LeafPackMinReclaimPerCopyPPM:    1,
		})
		cancel()
		writesDuringCompact += liveWrites.Load() - writesBefore
		readsDuringCompact += liveReads.Load() - readsBefore
		if err != nil {
			close(stopWorkers)
			wg.Wait()
			t.Fatalf("round %d CompactStorage: %v", r, err)
		}
		if len(stats.LeafGenerationPacks) > maxPassesPerRun {
			close(stopWorkers)
			wg.Wait()
			t.Fatalf("round %d ran %d pack attempts > LeafPackMaxPasses=%d", r, len(stats.LeafGenerationPacks), maxPassesPerRun)
		}
		roundRanPacks := 0
		for _, p := range stats.LeafGenerationPacks {
			if len(p.Selection.GenerationIDs) > maxGensPerPass {
				close(stopWorkers)
				wg.Wait()
				t.Fatalf("round %d selected %d generations > LeafPackMaxGenerationsPerPass=%d", r, len(p.Selection.GenerationIDs), maxGensPerPass)
			}
			if p.Pack.GenerationsRequested > maxGensPerPass {
				close(stopWorkers)
				wg.Wait()
				t.Fatalf("round %d requested %d generations > LeafPackMaxGenerationsPerPass=%d", r, p.Pack.GenerationsRequested, maxGensPerPass)
			}
			if p.Ran {
				roundRanPacks++
				totalPackPasses++
			}
		}

		sealedGens, sealedBytes = db.LeafGenerationSealedDebt()
		if sealedGens > peakSealedGens {
			peakSealedGens = sealedGens
		}
		if sealedGens > prevSealedGens {
			consecutiveSealedGrowth++
			if consecutiveSealedGrowth > maxConsecutiveSealedGrowth {
				maxConsecutiveSealedGrowth = consecutiveSealedGrowth
			}
		} else {
			consecutiveSealedGrowth = 0
		}
		prevSealedGens = sealedGens
		curDeadBytes := stats.LeafGenerationPlan.CandidateBytesDead
		t.Logf("round %d: ran_packs=%d sealed_gens=%d sealed_bytes=%d dead_bytes=%d gc_deleted=%d remaining_pack_gens=%d",
			r, roundRanPacks, sealedGens, sealedBytes, curDeadBytes,
			stats.LeafGenerationGC.GenerationsDeleted, stats.RemainingDebt.LeafPackGenerations)

		if sealedGens <= targetSealedGens && curDeadBytes*5 <= initialDeadBytes {
			// Confirm via an unfiltered CompactStoragePlan while workers remain
			// active so hot-key churn written into this round's newly packed
			// generation doesn't cause a premature exit before catch-up.
			onlinePlan, planErr := db.CompactStoragePlan(context.Background(), CompactStorageOptions{
				Mode:                            CompactStorageFull,
				LeafPackMaxGenerationsPerPass:   maxGensPerPass,
				LeafPackMinExpectedReclaimBytes: 1,
				LeafPackMinReclaimPerCopyPPM:    1,
			})
			if planErr != nil {
				close(stopWorkers)
				wg.Wait()
				t.Fatalf("online CompactStoragePlan: %v", planErr)
			}
			onlineDeadBytes = onlinePlan.LeafGenerationPlan.CandidateBytesDead
			onlinePlanRound = r
			if onlineDeadBytes*5 < initialDeadBytes {
				break
			}
		}
		if roundRanPacks == 0 && stats.LeafGenerationGC.GenerationsDeleted == 0 && curDeadBytes >= lastDeadBytes {
			nonProgressRuns++
			if nonProgressRuns >= 3 {
				break
			}
		} else {
			nonProgressRuns = 0
		}
		lastDeadBytes = curDeadBytes
	}

	onlinePackPasses := totalPackPasses
	if onlinePlanRound != rounds {
		onlinePlan, err := db.CompactStoragePlan(context.Background(), CompactStorageOptions{
			Mode:                            CompactStorageFull,
			LeafPackMaxGenerationsPerPass:   maxGensPerPass,
			LeafPackMinExpectedReclaimBytes: 1,
			LeafPackMinReclaimPerCopyPPM:    1,
		})
		if err != nil {
			close(stopWorkers)
			wg.Wait()
			t.Fatalf("online CompactStoragePlan: %v", err)
		}
		onlineDeadBytes = onlinePlan.LeafGenerationPlan.CandidateBytesDead
	}
	onlineSealedGens, onlineSealedBytes := db.LeafGenerationSealedDebt()
	onlinePeakSealedGens := peakSealedGens
	onlineMaxConsecutiveSealedGrowth := maxConsecutiveSealedGrowth
	onlineLeafBytes, onlineLeafFiles := leafPackSoakDirBytesAndFiles(t, LeafLogDirPath(dir))
	t.Logf("online_final: rounds=%d online_pack_passes=%d writes_during_compact=%d reads_during_compact=%d sealed_gens=%d->%d peak=%d max_consec_growth=%d sealed_bytes=%d->%d leaf_bytes=%d->%d leaf_files=%d->%d dead_bytes=%d->%d",
		rounds, onlinePackPasses, writesDuringCompact, readsDuringCompact, initialSealedGens, onlineSealedGens, onlinePeakSealedGens,
		onlineMaxConsecutiveSealedGrowth, initialSealedBytes, onlineSealedBytes,
		initialLeafBytes, onlineLeafBytes,
		initialLeafFiles, onlineLeafFiles, initialDeadBytes, onlineDeadBytes)

	close(stopWorkers)
	wg.Wait()
	db.compactStorageBeforePhase = nil

	workerErrMu.Lock()
	wErr := workerErr
	workerErrMu.Unlock()
	if wErr != nil {
		t.Fatalf("concurrent worker error: %v", wErr)
	}
	if firstWriteTimedOut.Load() || !firstWriteCompleted.Load() {
		t.Fatalf("expected hook-triggered concurrent SetSync to complete inside leaf-generation-pack-1 (timed_out=%v completed=%v)", firstWriteTimedOut.Load(), firstWriteCompleted.Load())
	}
	if liveWrites.Load() == 0 {
		t.Fatal("expected concurrent writer to commit at least once during catch-up")
	}
	if liveReads.Load() == 0 {
		t.Fatal("expected concurrent reader to execute at least once during catch-up")
	}
	if writesDuringCompact == 0 {
		t.Fatal("expected concurrent writer to commit at least once during online CompactStorage calls")
	}
	if readsDuringCompact == 0 {
		t.Fatal("expected concurrent reader to execute at least once during online CompactStorage calls")
	}
	if onlinePackPasses == 0 {
		t.Fatal("expected at least one bounded leaf-generation-pack pass to execute while online")
	}
	maxTransientSealedGens := initialSealedGens + maxPassesPerRun*2 + 4
	if onlinePeakSealedGens > maxTransientSealedGens {
		t.Fatalf("online sealed generation debt overshot transient bound: peak=%d bound=%d initial=%d", onlinePeakSealedGens, maxTransientSealedGens, initialSealedGens)
	}
	if onlineMaxConsecutiveSealedGrowth > 2 {
		t.Fatalf("online sealed generation debt grew monotonically for %d consecutive rounds (want <= 2)", onlineMaxConsecutiveSealedGrowth)
	}
	if onlineSealedGens*5 >= initialSealedGens {
		t.Fatalf("expected >5x online reduction in sealed generations: initial=%d online=%d", initialSealedGens, onlineSealedGens)
	}
	if initialDeadBytes > 0 && onlineDeadBytes*5 >= initialDeadBytes {
		t.Fatalf("expected >5x online reduction in dead leaf bytes: initial=%d online=%d", initialDeadBytes, onlineDeadBytes)
	}
	if onlineLeafFiles*5 >= initialLeafFiles {
		t.Fatalf("expected >5x online reduction in leaf_vlog files: initial=%d online=%d", initialLeafFiles, onlineLeafFiles)
	}

	// Drain any final hot-key overwrite churn emitted by the live writer while
	// it was still running during the last concurrent round, still strictly
	// honoring LeafPackMaxGenerationsPerPass.
	quiesceCtx, quiesceCancel := context.WithTimeout(context.Background(), 20*time.Second)
	quiesceStats, err := db.CompactStorage(quiesceCtx, CompactStorageOptions{
		Mode:                            CompactStorageFull,
		LeafPackMaxPasses:               maxPassesPerRun,
		LeafPackMaxGenerationsPerPass:   maxGensPerPass,
		LeafPackMinExpectedReclaimBytes: 1,
		LeafPackMinReclaimPerCopyPPM:    1,
	})
	quiesceCancel()
	if err != nil {
		t.Fatalf("quiesce CompactStorage: %v", err)
	}
	if len(quiesceStats.LeafGenerationPacks) > maxPassesPerRun {
		t.Fatalf("quiesce ran %d pack attempts > LeafPackMaxPasses=%d", len(quiesceStats.LeafGenerationPacks), maxPassesPerRun)
	}
	for _, p := range quiesceStats.LeafGenerationPacks {
		if len(p.Selection.GenerationIDs) > maxGensPerPass {
			t.Fatalf("quiesce selected %d generations > LeafPackMaxGenerationsPerPass=%d", len(p.Selection.GenerationIDs), maxGensPerPass)
		}
		if p.Pack.GenerationsRequested > maxGensPerPass {
			t.Fatalf("quiesce requested %d generations > LeafPackMaxGenerationsPerPass=%d", p.Pack.GenerationsRequested, maxGensPerPass)
		}
		if p.Ran {
			totalPackPasses++
		}
	}
	sealedGens, sealedBytes = db.LeafGenerationSealedDebt()
	if sealedGens > peakSealedGens {
		peakSealedGens = sealedGens
	}
	t.Logf("quiesce: sealed_gens=%d sealed_bytes=%d dead_bytes=%d gc_deleted=%d remaining_pack_gens=%d",
		sealedGens, sealedBytes, quiesceStats.LeafGenerationPlan.CandidateBytesDead,
		quiesceStats.LeafGenerationGC.GenerationsDeleted, quiesceStats.RemainingDebt.LeafPackGenerations)

	finalLeafBytes, finalLeafFiles := leafPackSoakDirBytesAndFiles(t, LeafLogDirPath(dir))
	finalPlan, err := db.CompactStoragePlan(context.Background(), CompactStorageOptions{
		Mode:                            CompactStorageFull,
		LeafPackMaxGenerationsPerPass:   maxGensPerPass,
		LeafPackMinExpectedReclaimBytes: 1,
		LeafPackMinReclaimPerCopyPPM:    1,
	})
	if err != nil {
		t.Fatalf("final CompactStoragePlan: %v", err)
	}
	finalDeadBytes := finalPlan.LeafGenerationPlan.CandidateBytesDead

	t.Logf("final: rounds=%d total_pack_passes=%d concurrent_writes=%d concurrent_reads=%d sealed_gens=%d->%d peak=%d sealed_bytes=%d->%d leaf_bytes=%d->%d leaf_files=%d->%d dead_bytes=%d->%d",
		rounds, totalPackPasses, liveWrites.Load(), liveReads.Load(),
		initialSealedGens, sealedGens, peakSealedGens,
		initialSealedBytes, sealedBytes,
		initialLeafBytes, finalLeafBytes,
		initialLeafFiles, finalLeafFiles,
		initialDeadBytes, finalDeadBytes)

	// Quiescent assertions verify that the final bounded settle pass also
	// drains the concurrent writer's in-flight hot-key churn to >5x below
	// initial debt across all metrics.
	if sealedGens*5 >= initialSealedGens {
		t.Fatalf("expected >5x quiescent reduction in sealed generations: initial=%d final=%d", initialSealedGens, sealedGens)
	}
	if finalLeafFiles*5 >= initialLeafFiles {
		t.Fatalf("expected >5x quiescent reduction in leaf_vlog files: initial=%d final=%d", initialLeafFiles, finalLeafFiles)
	}
	if initialDeadBytes > 0 && finalDeadBytes*5 >= initialDeadBytes {
		t.Fatalf("expected >5x quiescent reduction in dead leaf bytes: initial=%d final=%d", initialDeadBytes, finalDeadBytes)
	}

	verifyAll := func(label string, target *DB) {
		t.Helper()
		for k, want := range expectedSeeded {
			got, err := target.Get([]byte(k))
			if err != nil {
				t.Fatalf("%s Get(%s): %v", label, k, err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("%s Get(%s) mismatch: got len=%d want len=%d", label, k, len(got), len(want))
			}
		}
		expectedLiveMu.Lock()
		defer expectedLiveMu.Unlock()
		for k, want := range expectedLive {
			got, err := target.Get([]byte(k))
			if err != nil {
				t.Fatalf("%s Get(%s): %v", label, k, err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("%s Get(%s) mismatch: got len=%d want len=%d", label, k, len(got), len(want))
			}
		}
	}

	verifyAll("online", db)
	closeLeafGenerationPackPublicationTestDB(t, db, leafLog)
	closed = true

	reopened, err := Open(leafGenerationPackPublicationTestOptions(dir))
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() {
		if err := reopened.Close(); err != nil {
			t.Fatalf("reopened Close: %v", err)
		}
	}()
	verifyAll("reopened", reopened)
}
