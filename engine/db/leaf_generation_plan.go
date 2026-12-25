package db

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"os"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"

	"treedb.dev/engine/page"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/transactionowner"
	"treedb.dev/internal/valuelog"
)

const (
	leafGenerationPlanAdmissionDisabled             = "disabled"
	leafGenerationPlanAdmissionNoCandidates         = "no_candidates"
	leafGenerationPlanAdmissionTooFewGenerations    = "too_few_generations"
	leafGenerationPlanAdmissionReclaimTooSmall      = "reclaim_too_small"
	leafGenerationPlanAdmissionReclaimTooLow        = "reclaim_ratio_too_low"
	leafGenerationPlanAdmissionReclaimPerCopyTooLow = "reclaim_per_copy_too_low"
	leafGenerationPlanAdmissionEligible             = "eligible"

	leafGenerationPlanSkipWritableGeneration = "writable_generation"
	leafGenerationPlanSkipRetiringGeneration = "retiring_generation"
	leafGenerationPlanSkipDeletedGeneration  = "deleted_generation"
	leafGenerationPlanSkipWholeGenerationGC  = "whole_generation_gc_candidate"
	leafGenerationPlanSkipFreshGeneration    = "fresh_generation"
	leafGenerationPlanSkipNoDeadBytes        = "no_dead_bytes"
	leafGenerationPlanSkipRemoteImmutable    = "remote_immutable"
	leafGenerationPlanSkipActiveWriter       = "active_writer"

	leafGenerationGroupedFrameScanCacheEntries = 2048
)

type LeafGenerationPlanOptions struct {
	MaintenanceLimits          LeafGenerationMaintenanceLimits
	MinPublishedAgeCommits     uint64
	MinCandidateGenerations    int
	MinExpectedReclaimBytes    int64
	MinExpectedReclaimRatioPPM int
	MinReclaimPerByteCopiedPPM int
	Force                      bool
	// ProtectedRootIDs are additional ordinary root page IDs whose leaf-log
	// children must be treated as live while planning maintenance. Empty uses the
	// existing cached live-scan path when no protected system roots are present.
	ProtectedRootIDs []uint64
	// ProtectedSystemRootIDs are system-root page IDs whose collection root
	// descriptors should be expanded into additional protected roots.
	ProtectedSystemRootIDs []uint64

	// Internal small-generation consolidation knobs enabled only by
	// CompactStorageFull so fragmented sealed generations (e.g., sequential
	// LZ4 segments with 0 dead bytes) are consolidated into the packed ZSTD
	// output without affecting CompactStorageQuick or direct LeafGenerationPlan.
	consolidateSmallGenerationMinBytes                   int64
	consolidateSmallGenerationMaxBytes                   int64
	consolidateSmallGenerationMinCount                   int
	consolidateSmallGenerationStandaloneCount            int
	consolidateSmallGenerationMinExpectedReclaimRatioPPM int
	consolidateSmallGenerationMinReclaimPerByteCopiedPPM int

	// Internal codec-upgrade knob enabled by CompactStorageFull and quiet
	// background private-COW leaf-pack so sealed generations containing fast
	// outer-leaf frames (LZ4 or MinLZ) are eligible for ZSTD repack when the
	// database configures ZSTD compression (e.g. ProfileCommandWALDurable).
	repackCodecUpgradeToZSTD bool
	allowActivePackSources   bool
	// compressionTier selects the compresspolicy lifecycle tier for promotion
	// probe evaluation (defaults to TierGen1WarmRewrite; CompactStorage sets
	// TierColdCompact).
	compressionTier compresspolicy.LifecycleTier
	// scanPageBudget bounds index.db page reads per planning slice before
	// yielding ErrLeafGenerationScanIncomplete with saved depth<=2 subtree
	// totals in the pin-free resume session.
	scanPageBudget int
}

type LeafGenerationPlanGeneration struct {
	GenerationID uint64
	State        string
	FileIDs      []uint32
	FileCount    int

	BytesTotal  int64
	BytesLive   int64
	BytesDead   int64
	BytesToCopy int64
	LivePages   int

	AgeCommits                uint64
	PinnedCount               uint64
	DeadRatioPPM              int
	LiveRatioPPM              int
	WholeGenerationGCEligible bool
	Eligible                  bool
	ConsolidationEligible     bool
	CodecUpgradeEligible      bool
	SkipReason                string
}

type LeafGenerationPlan struct {
	CurrentCommitSeq       uint64
	CurrentGenerationID    uint64
	Generations            []LeafGenerationPlanGeneration
	Candidates             []LeafGenerationPlanGeneration
	CandidateGenerationIDs []uint64

	CandidateBytesTotal  int64
	CandidateBytesLive   int64
	CandidateBytesDead   int64
	CandidateBytesToCopy int64
	CandidateLivePages   int

	ExpectedReclaimBytes              int64
	ExpectedReclaimRatioPPM           int
	ExpectedReclaimPerByteCopiedPPM   int
	Admission                         string
	RemoteImmutableSkippedGenerations int
	RemoteImmutableSkippedBytes       int64
	ConsolidationCandidates           int
	CodecUpgradeCandidates            int
	CodecUpgradeSkippedPareto         int
	CodecUpgradeSkippedIncompressible int

	stateKey  treeReachabilityCacheKey
	liveStats leafGenerationLiveScanStats
}

type leafGenerationLiveScanStats struct {
	Generations      map[uint64]leafGenerationLiveTotals
	usedSubtreeCache bool
}

type leafGenerationLiveTotals struct {
	LivePages int
	LiveBytes int64
}

type leafGenerationSubtreeStats map[uint64]leafGenerationLiveTotals

type leafGenerationScanFileState struct {
	genID             uint64
	source            *valuelog.File
	frameIdx          *valuelog.LeafFrameIndex
	frameIdxAttempted bool
	frameIdxRefreshed bool
	sealedExtent      uint64
}

type leafFrameInlineCursor struct {
	fileID      uint32
	fileState   *leafGenerationScanFileState
	offset      uint64
	expectedLen uint32
	physicalLen uint32
	k           uint8
	hasFrame    bool
}

func leafGenerationSourceReaderAt(f *valuelog.File) io.ReaderAt {
	if f == nil || (f.File == nil && !f.IsRemote()) {
		return nil
	}
	return f
}

// An omitted length is resolved from the file retained by the snapshot.
func (file *leafGenerationScanFileState) readRecordLength(ptr page.LeafLogPtr) (uint32, error) {
	if err := file.source.EnsureCurrentWritableReadableFor(ptr.ValuePtr()); err != nil {
		return 0, err
	}
	rd := leafGenerationSourceReaderAt(file.source)
	if rd == nil {
		return 0, valuelog.ErrFileNotFound
	}
	length, err := readValueLogRecordLengthFromHeader(rd, int64(ptr.Offset)-4)
	if err != nil {
		return 0, err
	}
	if err := file.checkRecordExtent(ptr.Offset, length); err != nil {
		return 0, err
	}
	return length, nil
}

func (file *leafGenerationScanFileState) checkRecordExtent(offset uint64, length uint32) error {
	if length < valuelog.HeaderSize-4 {
		return valuelog.ErrCorrupt
	}
	source := file.source
	end := offset + uint64(length)
	// Keep a checked extent for this exact retained source within the current
	// plan. Physically writable files keep the original readability barrier
	// and use a fresh size check on a physical read.
	writable := source.IsCurrentWritable()
	if !writable && end <= file.sealedExtent {
		return nil
	}
	var size uint64
	if source.IsRemote() {
		remoteSize := source.RemoteSize()
		if remoteSize < 0 {
			return fmt.Errorf("leaf generation record exceeds retained file %d at offset %d: %w", source.ID, offset, io.ErrUnexpectedEOF)
		}
		size = uint64(remoteSize)
	} else {
		info, err := source.File.Stat()
		if err != nil {
			return err
		}
		size = uint64(info.Size())
	}
	if end > size {
		return fmt.Errorf("leaf generation record exceeds retained file %d at offset %d: %w", source.ID, offset, io.ErrUnexpectedEOF)
	}
	if !writable {
		file.sealedExtent = size
	}
	return nil
}

const (
	leafGenerationMaxFramePrefixLen      = valuelog.FrameHeaderSize + (valuelog.MaxFrameK * 8) + ((valuelog.MaxFrameK + 1) * 4)
	maxLeafGenerationSubtreeStatsEntries = 16384
)

// leafSubtreeCacheMaxPagerPagesOverride overrides maxLeafGenerationSubtreeStatsEntries
// for tests exercising automatic streamDirect activation on large indexes.
var leafSubtreeCacheMaxPagerPagesOverride atomic.Uint64

func leafSubtreeCachePagerLimit() uint64 {
	if limit := leafSubtreeCacheMaxPagerPagesOverride.Load(); limit > 0 {
		return limit
	}
	return maxLeafGenerationSubtreeStatsEntries
}

type leafGenerationScanContext struct {
	snap            *Snapshot
	fileStateByID   map[uint32]*leafGenerationScanFileState
	lastFileID      uint32
	lastFileState   *leafGenerationScanFileState
	inlineCursor    leafFrameInlineCursor
	groupedFrames   leafGenerationGroupedFrameScanCache
	headerPrefixBuf [valuelog.HeaderSize + leafGenerationMaxFramePrefixLen]byte
}

type leafGenerationLiveStatsScanOptions struct {
	DisableCache           bool
	ProtectedRootIDs       []uint64
	ProtectedSystemRootIDs []uint64
	scanPageBudget         int
}

var leafGenerationLiveScanHook struct {
	mu sync.Mutex
	fn func()
}

var leafGenerationGCExclusivePhaseHook struct {
	mu sync.Mutex
	fn func(bool)
}

var leafGenerationPlanCallHook struct {
	mu sync.Mutex
	fn func()
}

var leafGenerationSubtreeCacheMissHook struct {
	mu sync.Mutex
	fn func(uint64)
}

func registerLeafGenerationPlanCallHook(hook func()) func() {
	leafGenerationPlanCallHook.mu.Lock()
	prev := leafGenerationPlanCallHook.fn
	leafGenerationPlanCallHook.fn = hook
	leafGenerationPlanCallHook.mu.Unlock()
	return func() {
		leafGenerationPlanCallHook.mu.Lock()
		leafGenerationPlanCallHook.fn = prev
		leafGenerationPlanCallHook.mu.Unlock()
	}
}

func runLeafGenerationPlanCallHook() {
	leafGenerationPlanCallHook.mu.Lock()
	hook := leafGenerationPlanCallHook.fn
	leafGenerationPlanCallHook.mu.Unlock()
	if hook != nil {
		hook()
	}
}

func registerLeafGenerationLiveScanHook(hook func()) func() {
	leafGenerationLiveScanHook.mu.Lock()
	prev := leafGenerationLiveScanHook.fn
	leafGenerationLiveScanHook.fn = hook
	leafGenerationLiveScanHook.mu.Unlock()
	return func() {
		leafGenerationLiveScanHook.mu.Lock()
		leafGenerationLiveScanHook.fn = prev
		leafGenerationLiveScanHook.mu.Unlock()
	}
}

func runLeafGenerationLiveScanHook() {
	leafGenerationLiveScanHook.mu.Lock()
	hook := leafGenerationLiveScanHook.fn
	leafGenerationLiveScanHook.mu.Unlock()
	if hook != nil {
		hook()
	}
}

func registerLeafGenerationGCExclusivePhaseHook(hook func(bool)) func() {
	leafGenerationGCExclusivePhaseHook.mu.Lock()
	prev := leafGenerationGCExclusivePhaseHook.fn
	leafGenerationGCExclusivePhaseHook.fn = hook
	leafGenerationGCExclusivePhaseHook.mu.Unlock()
	return func() {
		leafGenerationGCExclusivePhaseHook.mu.Lock()
		leafGenerationGCExclusivePhaseHook.fn = prev
		leafGenerationGCExclusivePhaseHook.mu.Unlock()
	}
}

func runLeafGenerationGCExclusivePhaseHook(entering bool) {
	leafGenerationGCExclusivePhaseHook.mu.Lock()
	hook := leafGenerationGCExclusivePhaseHook.fn
	leafGenerationGCExclusivePhaseHook.mu.Unlock()
	if hook != nil {
		hook(entering)
	}
}

// LeafGenerationPlan estimates reclaim opportunities for sealed leaf generations
// by scanning the current live tree once and attributing reachable leaf-log
// pages back to manifest generations.
func (db *DB) LeafGenerationPlan(ctx context.Context, opts LeafGenerationPlanOptions) (LeafGenerationPlan, error) {
	return db.leafGenerationPlan(ctx, opts, nil)
}

func (db *DB) leafGenerationPlan(ctx context.Context, opts LeafGenerationPlanOptions, owner *transactionowner.Owner) (LeafGenerationPlan, error) {
	var plan LeafGenerationPlan
	if db == nil {
		return plan, fmt.Errorf("missing db")
	}
	runLeafGenerationPlanCallHook()
	if !db.indexOuterLeavesInValueLog {
		plan.Admission = leafGenerationPlanAdmissionDisabled
		return plan, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	if err := db.admitLeafGenerationMaintenance(ctx, opts.MaintenanceLimits); err != nil {
		return plan, err
	}
	db.writeMu.RLock()
	db.mu.RLock()
	if err := opts.MaintenanceLimits.admitManifest(db.leafGenerationManifest); err != nil {
		db.mu.RUnlock()
		db.writeMu.RUnlock()
		return plan, err
	}
	manifest := db.leafGenerationManifest.clone()
	db.mu.RUnlock()
	currentLeafLogRawFileIDs, err := db.currentLeafPageLogRawFileIDSet()
	// Only the bound owner with an exact source handoff can pack a
	// sealed generation that still contains an active append writer.
	if owner != nil && owner == db.privateCOWOwner {
		_, handoff := db.privateCOWLeafPackSourceHandoffLocked()
		opts.allowActivePackSources = handoff != nil
	}
	if err != nil {
		db.writeMu.RUnlock()
		return plan, err
	}
	var leafSeedScan *leafGenerationSeedScanHandle
	if ledger := db.leafGenerationLedger(); ledger != nil {
		leafSeedScan = ledger.beginSeedScanTracker()
	}
	releaseLeafSeedScan := func() {
		if leafSeedScan != nil {
			leafSeedScan.release()
			leafSeedScan = nil
		}
	}
	defer releaseLeafSeedScan()
	snap := db.AcquireSnapshot()
	db.writeMu.RUnlock()
	if snap == nil {
		return plan, ErrClosed
	}
	if len(snap.leafGenerationIDs) > 0 {
		snap.releaseLeafGenerationPins()
	}
	defer func() { _ = snap.Close() }()
	if err := opts.MaintenanceLimits.admitSnapshot(ctx, snap); err != nil {
		return plan, err
	}
	if !db.readOnly && !opts.MaintenanceLimits.enabled() {
		db.flushDeferredLeafGenerationRecordLengthIndexesWithContext(ctx)
	}

	if manifest == nil || snap.state == nil {
		plan.Admission = leafGenerationPlanAdmissionNoCandidates
		return plan, nil
	}
	plan.CurrentCommitSeq = snap.state.CommitSeq
	plan.CurrentGenerationID = manifest.CurrentGenerationID

	extraProtectedRoots, extraProtectedSystemRoots := filterExtraProtectedRootsForSnapshot(snap, opts.ProtectedRootIDs, opts.ProtectedSystemRootIDs)
	hasProtectedRoots := len(extraProtectedRoots) > 0 || len(extraProtectedSystemRoots) > 0
	var (
		liveScan     leafGenerationLiveScanStats
		ledgerHit    bool
		ledgerBasis  leafGenerationLedgerBasis
		haveLedBasis bool
	)
	if !hasProtectedRoots {
		if ledger := db.leafGenerationLedger(); ledger != nil {
			if b, ok := captureLeafGenerationLedgerBasis(snap, manifest); ok {
				ledgerBasis = b
				haveLedBasis = true
				liveScan, ledgerHit = ledger.lookupPlanTotals(db, ledgerBasis)
			}
		}
	}
	if ledgerHit {
		releaseLeafSeedScan()
	} else {
		liveScan, err = db.leafGenerationLiveStatsForSnapshotWithOptions(ctx, snap, extraProtectedRoots, extraProtectedSystemRoots, opts.scanPageBudget)
		if err != nil {
			return plan, err
		}
		runLeafGenerationPlanPostScanHook()
		if haveLedBasis && !hasProtectedRoots && !liveScan.usedSubtreeCache {
			db.seedLeafGenerationLedgerAndCatchUp(ctx, snap, ledgerBasis, liveScan.Generations)
		}
		releaseLeafSeedScan()
	}
	plan, err = db.leafGenerationPlanFromLiveStatsWithActiveFiles(ctx, opts, snap.state, manifest, liveScan, currentLeafLogRawFileIDs)
	if err != nil {
		return LeafGenerationPlan{}, err
	}
	if key, ok := leafGenerationPlanStateKey(snap.state, opts); ok {
		plan.stateKey = key
	}
	plan.liveStats = cloneLeafGenerationLiveScanStats(liveScan)
	return plan, nil
}

func leafGenerationPlanStateKey(state *DBState, opts LeafGenerationPlanOptions) (treeReachabilityCacheKey, bool) {
	key, ok := leafGenerationLiveStatsKeyForState(state)
	if !ok {
		return treeReachabilityCacheKey{}, false
	}
	if len(opts.ProtectedRootIDs) > 0 || len(opts.ProtectedSystemRootIDs) > 0 {
		key.protectedRoots = leafGenerationProtectedRootsHash(opts.ProtectedRootIDs, opts.ProtectedSystemRootIDs)
	}
	return key, true
}

func (db *DB) leafGenerationPlanFromLiveStats(ctx context.Context, opts LeafGenerationPlanOptions, state *DBState, manifest *leafGenerationManifest, liveScan leafGenerationLiveScanStats) (LeafGenerationPlan, error) {
	if db == nil {
		return LeafGenerationPlan{}, fmt.Errorf("missing db")
	}
	db.writeMu.RLock()
	currentLeafLogRawFileIDs, err := db.currentLeafPageLogRawFileIDSet()
	db.writeMu.RUnlock()
	if err != nil {
		return LeafGenerationPlan{}, err
	}
	return db.leafGenerationPlanFromLiveStatsWithActiveFiles(ctx, opts, state, manifest, liveScan, currentLeafLogRawFileIDs)
}

func (db *DB) leafGenerationPlanFromLiveStatsWithActiveFiles(ctx context.Context, opts LeafGenerationPlanOptions, state *DBState, manifest *leafGenerationManifest, liveScan leafGenerationLiveScanStats, currentLeafLogRawFileIDs map[uint32]struct{}) (LeafGenerationPlan, error) {
	var plan LeafGenerationPlan
	if state == nil || manifest == nil {
		plan.Admission = leafGenerationPlanAdmissionNoCandidates
		return plan, nil
	}
	plan.CurrentCommitSeq = state.CommitSeq
	plan.CurrentGenerationID = manifest.CurrentGenerationID

	set := state.ValueLogSet
	plan.Generations = make([]LeafGenerationPlanGeneration, 0, len(manifest.Generations))
	plan.Candidates = make([]LeafGenerationPlanGeneration, 0, len(manifest.Generations))
	for _, gen := range manifest.Generations {
		entry := LeafGenerationPlanGeneration{
			GenerationID: gen.GenerationID,
			State:        gen.State,
			FileIDs:      append([]uint32(nil), gen.FileIDs...),
			FileCount:    len(gen.FileIDs),
			PinnedCount:  db.leafGenerationPins.count(gen.GenerationID),
		}
		for _, rawFileID := range gen.FileIDs {
			entry.BytesTotal += leafGenerationRawFilePhysicalSize(db.dir, set, rawFileID)
		}
		if live := liveScan.Generations[gen.GenerationID]; live.LiveBytes > 0 || live.LivePages > 0 {
			entry.BytesLive = live.LiveBytes
			entry.LivePages = live.LivePages
		}
		if entry.BytesLive > entry.BytesTotal && entry.BytesTotal > 0 {
			entry.BytesLive = entry.BytesTotal
		}
		entry.BytesDead = entry.BytesTotal - entry.BytesLive
		if entry.BytesDead < 0 {
			entry.BytesDead = 0
		}
		entry.BytesToCopy = entry.BytesLive
		if plan.CurrentCommitSeq > gen.PublishedCommitSeq {
			entry.AgeCommits = plan.CurrentCommitSeq - gen.PublishedCommitSeq
		}
		entry.DeadRatioPPM = ratioPPM(entry.BytesDead, entry.BytesTotal)
		entry.LiveRatioPPM = ratioPPM(entry.BytesLive, entry.BytesTotal)
		activeWriter := gen.State != leafGenerationStateWritable && leafGenerationRecordIntersectsFileIDSet(gen, currentLeafLogRawFileIDs)
		if db.leafGenerationHasRemoteSegment(set, gen) {
			entry.WholeGenerationGCEligible = false
			entry.Eligible = false
			entry.SkipReason = leafGenerationPlanSkipRemoteImmutable
			plan.RemoteImmutableSkippedGenerations++
			plan.RemoteImmutableSkippedBytes += entry.BytesTotal
		} else if activeWriter && (!opts.allowActivePackSources || gen.State != leafGenerationStateSealed || entry.BytesLive == 0) {
			entry.WholeGenerationGCEligible = false
			entry.Eligible = false
			entry.SkipReason = leafGenerationPlanSkipActiveWriter
		} else {
			entry.WholeGenerationGCEligible = !activeWriter && leafGenerationWholeGenerationGCEligible(entry)
			entry.Eligible, entry.SkipReason = leafGenerationPlanEligibility(entry, opts)
		}
		plan.Generations = append(plan.Generations, entry)
		if entry.Eligible {
			plan.Candidates = append(plan.Candidates, entry)
		}
	}

	if !opts.Force && opts.consolidateSmallGenerationMaxBytes > 0 {
		minCount := opts.consolidateSmallGenerationMinCount
		if minCount <= 0 {
			minCount = 2
		}
		standaloneCount := opts.consolidateSmallGenerationStandaloneCount
		if standaloneCount < minCount {
			standaloneCount = minCount
		}
		minRatioPPM := opts.MinExpectedReclaimRatioPPM
		if opts.consolidateSmallGenerationMinExpectedReclaimRatioPPM > minRatioPPM {
			minRatioPPM = opts.consolidateSmallGenerationMinExpectedReclaimRatioPPM
		}
		minPerCopyPPM := opts.MinReclaimPerByteCopiedPPM
		if opts.consolidateSmallGenerationMinReclaimPerByteCopiedPPM > minPerCopyPPM {
			minPerCopyPPM = opts.consolidateSmallGenerationMinReclaimPerByteCopiedPPM
		}
		isProfitableReclaim := func(g LeafGenerationPlanGeneration) bool {
			if g.BytesDead <= 0 {
				return false
			}
			if opts.MinExpectedReclaimBytes > 0 && g.BytesDead < opts.MinExpectedReclaimBytes {
				return false
			}
			if minRatioPPM > 0 && ratioPPM(g.BytesDead, g.BytesTotal) < minRatioPPM {
				return false
			}
			if minPerCopyPPM > 0 && ratioPPM(g.BytesDead, g.BytesToCopy) < minPerCopyPPM {
				return false
			}
			return true
		}
		var smallIdxs []int
		for i := range plan.Generations {
			g := plan.Generations[i]
			if g.Eligible {
				// Keep already-profitable small generations as normal reclaim
				// candidates (and piggyback triggers) instead of reclassifying
				// them as consolidation candidates.
				if g.WholeGenerationGCEligible || g.ConsolidationEligible || isProfitableReclaim(g) {
					continue
				}
			} else if g.SkipReason != leafGenerationPlanSkipNoDeadBytes {
				continue
			}
			if g.State != leafGenerationStateSealed || g.BytesLive <= 0 {
				continue
			}
			if g.BytesTotal < opts.consolidateSmallGenerationMinBytes || g.BytesTotal > opts.consolidateSmallGenerationMaxBytes {
				continue
			}
			if opts.MinPublishedAgeCommits > 0 && g.AgeCommits < opts.MinPublishedAgeCommits {
				continue
			}
			smallIdxs = append(smallIdxs, i)
		}
		smallIDSet := make(map[uint64]struct{}, len(smallIdxs))
		for _, idx := range smallIdxs {
			smallIDSet[plan.Generations[idx].GenerationID] = struct{}{}
		}
		triggerCandidates := 0
		for _, c := range plan.Candidates {
			if _, isSmall := smallIDSet[c.GenerationID]; !isSmall {
				triggerCandidates++
			}
		}
		shouldConsolidate := (triggerCandidates > 0 && len(smallIdxs) >= minCount) ||
			(triggerCandidates == 0 && len(smallIdxs) >= standaloneCount)
		if shouldConsolidate {
			existingByID := make(map[uint64]int, len(plan.Candidates))
			for ci := range plan.Candidates {
				existingByID[plan.Candidates[ci].GenerationID] = ci
			}
			for _, idx := range smallIdxs {
				wasEligible := plan.Generations[idx].Eligible
				plan.Generations[idx].Eligible = true
				plan.Generations[idx].ConsolidationEligible = true
				plan.Generations[idx].SkipReason = ""
				if wasEligible {
					if ci, ok := existingByID[plan.Generations[idx].GenerationID]; ok {
						plan.Candidates[ci].ConsolidationEligible = true
						continue
					}
				}
				plan.Candidates = append(plan.Candidates, plan.Generations[idx])
			}
			plan.ConsolidationCandidates = len(smallIdxs)
		}
	}

	if !opts.Force && opts.repackCodecUpgradeToZSTD && db.leafGenerationPackTargetCodecIsZSTDForTier(opts.compressionTier) {
		promoIntent := db.compressPolicyIntent(effectiveRewriteTier(opts.compressionTier))
		promoIntent.Stream = compresspolicy.StreamLeafVLog
		probeIdxs := make([]int, 0, len(plan.Generations))
		for i := range plan.Generations {
			g := &plan.Generations[i]
			if g.State != leafGenerationStateSealed || g.BytesLive <= 0 || g.WholeGenerationGCEligible || g.SkipReason == leafGenerationPlanSkipRemoteImmutable || g.SkipReason == leafGenerationPlanSkipActiveWriter {
				continue
			}
			if opts.MinPublishedAgeCommits > 0 && g.AgeCommits < opts.MinPublishedAgeCommits {
				continue
			}
			probeIdxs = append(probeIdxs, i)
		}
		if len(probeIdxs) > 0 {
			type leafCodecProbeResult struct {
				hasFast  bool
				probed   bool
				decision compresspolicy.PromotionDecision
			}
			probeResults := make([]leafCodecProbeResult, len(probeIdxs))
			runProbe := func(probeCtx context.Context, fileIDs []uint32) (leafCodecProbeResult, error) {
				hasFast, err := db.leafGenerationHasFastCodecFrames(probeCtx, set, fileIDs)
				if err != nil || !hasFast {
					return leafCodecProbeResult{hasFast: hasFast}, err
				}
				decision, probed, promoErr := db.evaluateLeafGenerationPromotion(probeCtx, set, fileIDs, promoIntent)
				if promoErr != nil {
					return leafCodecProbeResult{}, promoErr
				}
				return leafCodecProbeResult{
					hasFast:  true,
					probed:   probed,
					decision: decision,
				}, nil
			}
			workers := runtime.GOMAXPROCS(0)
			if workers > 8 {
				workers = 8
			}
			if workers > len(probeIdxs) {
				workers = len(probeIdxs)
			}
			if workers <= 1 {
				for k, idx := range probeIdxs {
					if ctx != nil {
						if err := ctx.Err(); err != nil {
							return LeafGenerationPlan{}, err
						}
					}
					res, err := runProbe(ctx, plan.Generations[idx].FileIDs)
					if err != nil {
						return LeafGenerationPlan{}, err
					}
					probeResults[k] = res
				}
			} else {
				var (
					nextIdx  atomic.Int64
					errMu    sync.Mutex
					firstErr error
					wg       sync.WaitGroup
				)
				probeCtx := ctx
				if probeCtx == nil {
					probeCtx = context.Background()
				}
				probeCtx, cancelProbe := context.WithCancel(probeCtx)
				defer cancelProbe()
				for w := 0; w < workers; w++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						for {
							k := int(nextIdx.Add(1) - 1)
							if k >= len(probeIdxs) {
								return
							}
							if err := probeCtx.Err(); err != nil {
								errMu.Lock()
								if firstErr == nil {
									firstErr = err
								}
								errMu.Unlock()
								return
							}
							res, err := runProbe(probeCtx, plan.Generations[probeIdxs[k]].FileIDs)
							if err != nil {
								errMu.Lock()
								if firstErr == nil {
									firstErr = err
									cancelProbe()
								}
								errMu.Unlock()
								return
							}
							probeResults[k] = res
						}
					}()
				}
				wg.Wait()
				if firstErr != nil {
					return LeafGenerationPlan{}, firstErr
				}
			}
			var candidateIdxByGenID map[uint64]int
			for k, idx := range probeIdxs {
				res := probeResults[k]
				if !res.hasFast {
					continue
				}
				if !res.probed || !res.decision.ShouldRewrite {
					if res.probed {
						if res.decision.Incompressible {
							plan.CodecUpgradeSkippedIncompressible++
						} else {
							plan.CodecUpgradeSkippedPareto++
						}
					}
					continue
				}
				g := &plan.Generations[idx]
				g.CodecUpgradeEligible = true
				plan.CodecUpgradeCandidates++
				if !g.Eligible {
					g.Eligible = true
					g.SkipReason = ""
					plan.Candidates = append(plan.Candidates, *g)
					if candidateIdxByGenID != nil {
						candidateIdxByGenID[g.GenerationID] = len(plan.Candidates) - 1
					}
				} else {
					if candidateIdxByGenID == nil {
						candidateIdxByGenID = make(map[uint64]int, len(plan.Candidates))
						for j := range plan.Candidates {
							candidateIdxByGenID[plan.Candidates[j].GenerationID] = j
						}
					}
					if j, ok := candidateIdxByGenID[g.GenerationID]; ok {
						plan.Candidates[j].CodecUpgradeEligible = true
					}
				}
			}
		}
	}

	rankLeafGenerationPlanCandidates(plan.Candidates)
	plan.CandidateGenerationIDs = make([]uint64, 0, len(plan.Candidates))
	for _, gen := range plan.Candidates {
		plan.CandidateGenerationIDs = append(plan.CandidateGenerationIDs, gen.GenerationID)
		plan.CandidateBytesTotal += gen.BytesTotal
		plan.CandidateBytesLive += gen.BytesLive
		plan.CandidateBytesDead += gen.BytesDead
		plan.CandidateBytesToCopy += gen.BytesToCopy
		plan.CandidateLivePages += gen.LivePages
	}
	plan.ExpectedReclaimBytes = plan.CandidateBytesDead
	plan.ExpectedReclaimRatioPPM = ratioPPM(plan.CandidateBytesDead, plan.CandidateBytesTotal)
	plan.ExpectedReclaimPerByteCopiedPPM = ratioPPM(plan.CandidateBytesDead, plan.CandidateBytesToCopy)
	plan.Admission = leafGenerationPlanAdmission(opts, plan)
	return plan, nil
}

func (db *DB) leafGenerationPackTargetCodecIsZSTD() bool {
	return db.leafGenerationPackTargetCodecIsZSTDForTier(compresspolicy.TierGen1WarmRewrite)
}

func (db *DB) leafGenerationPackTargetCodecIsZSTDForTier(tier compresspolicy.LifecycleTier) bool {
	if db == nil || !db.indexOuterLeavesInValueLog {
		return false
	}
	intent := db.compressPolicyIntent(effectiveRewriteTier(tier))
	intent.Stream = compresspolicy.StreamLeafVLog
	return compresspolicy.TargetCodecIsZSTD(intent)
}

func (db *DB) leafGenerationHasFastCodecFrames(ctx context.Context, set *valuelog.Set, fileIDs []uint32) (bool, error) {
	for _, rawFileID := range fileIDs {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return false, err
			}
		}
		if rawFileID == 0 {
			continue
		}
		if set != nil {
			if f := set.Files[page.ValueLogFileID(rawFileID)]; f != nil && (f.File != nil || f.LeafFrameIndex() != nil) && !f.IsRemote() {
				if has, known := f.CachedSealedHasFastBlockCodec(); known {
					if has {
						return true, nil
					}
					continue
				}
				if fidx := f.LeafFrameIndex(); fidx != nil && fidx.FastBlockCodecKnown() {
					has := fidx.HasFastBlockCodec()
					if epoch, cacheable := f.SealedCodecEpoch(); cacheable {
						f.SetCachedSealedHasFastBlockCodecIfEpoch(epoch, has)
					}
					if has {
						return true, nil
					}
					continue
				}
				if f.File != nil {
					if fidx, idxErr := db.ensureLeafGenerationFrameIndexForFile(ctx, f); idxErr == nil && fidx != nil && fidx.FastBlockCodecKnown() {
						has := fidx.HasFastBlockCodec()
						if epoch, cacheable := f.SealedCodecEpoch(); cacheable {
							f.SetCachedSealedHasFastBlockCodecIfEpoch(epoch, has)
						}
						if has {
							return true, nil
						}
						continue
					} else if idxErr != nil && ctx != nil && ctx.Err() != nil {
						return false, ctx.Err()
					}
					epoch, cacheable := f.SealedCodecEpoch()
					if info, err := f.File.Stat(); err == nil {
						has, complete, scanErr := valuelogReaderAtHasFastBlockCodecFramesContext(ctx, f.File, info.Size())
						if scanErr != nil {
							if ctx != nil && ctx.Err() != nil {
								return false, ctx.Err()
							}
							continue
						}
						if complete && cacheable {
							f.SetCachedSealedHasFastBlockCodecIfEpoch(epoch, has)
						}
						if has {
							return true, nil
						}
					}
				}
				continue
			}
		}
		path := leafGenerationFallbackPath(db.dir, rawFileID)
		if path == "" {
			continue
		}
		f, err := os.Open(path)
		if err != nil {
			continue
		}
		tempSeg := &valuelog.File{ID: page.ValueLogFileID(rawFileID), Path: path, File: f}
		if fidx, idxErr := db.ensureLeafGenerationFrameIndexForFile(ctx, tempSeg); idxErr == nil && fidx != nil && fidx.FastBlockCodecKnown() {
			hasFast := fidx.HasFastBlockCodec()
			_ = f.Close()
			if hasFast {
				return true, nil
			}
			continue
		} else if idxErr != nil && ctx != nil && ctx.Err() != nil {
			_ = f.Close()
			return false, ctx.Err()
		}
		info, statErr := f.Stat()
		var (
			hasFast bool
			scanErr error
		)
		if statErr == nil {
			hasFast, _, scanErr = valuelogReaderAtHasFastBlockCodecFramesContext(ctx, f, info.Size())
		}
		_ = f.Close()
		if scanErr != nil && ctx != nil && ctx.Err() != nil {
			return false, ctx.Err()
		}
		if hasFast {
			return true, nil
		}
	}
	return false, nil
}

func valuelogReaderAtHasFastBlockCodecFramesContext(ctx context.Context, r io.ReaderAt, size int64) (bool, bool, error) {
	hasFast, complete, err := valuelog.ReaderAtHasAnyBlockCodecFramesContext(ctx, r, size, valuelog.BlockCodecSnappy, valuelog.BlockCodecLZ4, valuelog.BlockCodecMinLZ)
	if err != nil || hasFast {
		return hasFast, complete, err
	}
	hasRaw, rawComplete, rawErr := valuelogReaderAtHasUncompressedGroupedFrameContext(ctx, r, size)
	if rawErr != nil {
		return false, false, rawErr
	}
	return hasRaw, complete && rawComplete, nil
}

func valuelogReaderAtHasUncompressedGroupedFrameContext(ctx context.Context, r io.ReaderAt, size int64) (bool, bool, error) {
	const (
		recordFlagGrouped  byte = 1 << 0
		headerAndFrameSize      = valuelog.HeaderSize + valuelog.FrameHeaderSize
		maxScanBufBytes         = 256 << 10
	)
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return false, false, err
		}
	}
	if r == nil || size < int64(headerAndFrameSize) {
		return false, true, nil
	}
	bufSize := size
	if bufSize > maxScanBufBytes {
		bufSize = maxScanBufBytes
	}
	if bufSize < headerAndFrameSize {
		bufSize = headerAndFrameSize
	}
	buf := make([]byte, int(bufSize))
	var (
		bufStart int64
		bufEnd   int64
		off      int64
		steps    int
		prevSpan int64
	)
	for size-off >= int64(headerAndFrameSize) {
		if ctx != nil && steps&255 == 0 {
			if err := ctx.Err(); err != nil {
				return false, false, err
			}
		}
		steps++
		if off < bufStart || off+int64(headerAndFrameSize) > bufEnd {
			want := int64(len(buf))
			if prevSpan >= maxScanBufBytes {
				want = headerAndFrameSize
			}
			if rem := size - off; rem < want {
				want = rem
			}
			n, err := r.ReadAt(buf[:want], off)
			if n < headerAndFrameSize {
				if err == nil || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
					return false, true, nil
				}
				return false, false, err
			}
			bufStart = off
			bufEnd = off + int64(n)
		}
		hdr := buf[off-bufStart : off-bufStart+int64(headerAndFrameSize)]
		if hdr[4] != valuelog.Version {
			return false, true, nil
		}
		bodyLen := int64(binary.LittleEndian.Uint32(hdr[16:20]))
		if bodyLen < 0 || bodyLen > size-off-int64(valuelog.HeaderSize) {
			return false, true, nil
		}
		if hdr[5]&recordFlagGrouped != 0 && bodyLen >= int64(valuelog.FrameHeaderSize) {
			frameHeader := hdr[valuelog.HeaderSize:]
			if frameHeader[0] == valuelog.FrameVersion && frameHeader[1]&valuelog.FrameFlagCompressed == 0 {
				return true, true, nil
			}
		}
		prevSpan = int64(valuelog.HeaderSize) + bodyLen
		off += prevSpan
	}
	return false, true, nil
}

func (db *DB) evaluateLeafGenerationPromotionPerFile(ctx context.Context, set *valuelog.Set, fileIDs []uint32, intent compresspolicy.Intent) (map[uint32]compresspolicy.PromotionDecision, compresspolicy.PromotionDecision, bool, error) {
	intent.Stream = compresspolicy.StreamLeafVLog
	if len(fileIDs) == 0 {
		return nil, compresspolicy.PromotionDecision{}, false, nil
	}
	perFile := make(map[uint32]compresspolicy.PromotionDecision, len(fileIDs))
	decisions := make([]compresspolicy.PromotionDecision, 0, len(fileIDs))
	for _, rawFileID := range fileIDs {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, compresspolicy.PromotionDecision{}, false, err
			}
		}
		if rawFileID == 0 {
			continue
		}
		valueFileID := page.ValueLogFileID(rawFileID)
		if set != nil {
			if f := set.Files[valueFileID]; f != nil && f.File != nil && !f.IsRemote() {
				dec, probed, err := evaluateValueLogFilePromotion(ctx, f, intent)
				if err != nil {
					if ctx != nil && ctx.Err() != nil {
						return nil, compresspolicy.PromotionDecision{}, false, ctx.Err()
					}
					continue
				}
				if probed {
					perFile[valueFileID] = dec
					decisions = append(decisions, dec)
				}
				continue
			}
		}
		path := leafGenerationFallbackPath(db.dir, rawFileID)
		if path == "" {
			continue
		}
		f, err := os.Open(path)
		if err != nil {
			continue
		}
		info, statErr := f.Stat()
		var (
			dec     compresspolicy.PromotionDecision
			probed  bool
			scanErr error
		)
		if statErr == nil {
			dec, probed, _, scanErr = evaluateReaderAtPromotion(ctx, f, info.Size(), intent)
		}
		_ = f.Close()
		if scanErr != nil && ctx != nil && ctx.Err() != nil {
			return nil, compresspolicy.PromotionDecision{}, false, ctx.Err()
		}
		if probed {
			perFile[valueFileID] = dec
			decisions = append(decisions, dec)
		}
	}
	agg, ok := aggregatePromotionDecisions(decisions, intent)
	return perFile, agg, ok, nil
}

func (db *DB) evaluateLeafGenerationPromotion(ctx context.Context, set *valuelog.Set, fileIDs []uint32, intent compresspolicy.Intent) (compresspolicy.PromotionDecision, bool, error) {
	intent.Stream = compresspolicy.StreamLeafVLog
	if len(fileIDs) == 0 {
		return compresspolicy.PromotionDecision{}, false, nil
	}
	var decisions []compresspolicy.PromotionDecision
	for _, rawFileID := range fileIDs {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return compresspolicy.PromotionDecision{}, false, err
			}
		}
		if rawFileID == 0 {
			continue
		}
		if set != nil {
			if f := set.Files[page.ValueLogFileID(rawFileID)]; f != nil && f.File != nil && !f.IsRemote() {
				dec, probed, err := evaluateValueLogFilePromotion(ctx, f, intent)
				if err != nil {
					if ctx != nil && ctx.Err() != nil {
						return compresspolicy.PromotionDecision{}, false, ctx.Err()
					}
					continue
				}
				if probed {
					decisions = append(decisions, dec)
					if dec.Action == compresspolicy.PromotionUpgrade {
						return dec, true, nil
					}
				}
				continue
			}
		}
		path := leafGenerationFallbackPath(db.dir, rawFileID)
		if path == "" {
			continue
		}
		f, err := os.Open(path)
		if err != nil {
			continue
		}
		info, statErr := f.Stat()
		var (
			dec     compresspolicy.PromotionDecision
			probed  bool
			scanErr error
		)
		if statErr == nil {
			dec, probed, _, scanErr = evaluateReaderAtPromotion(ctx, f, info.Size(), intent)
		}
		_ = f.Close()
		if scanErr != nil && ctx != nil && ctx.Err() != nil {
			return compresspolicy.PromotionDecision{}, false, ctx.Err()
		}
		if probed {
			decisions = append(decisions, dec)
			if dec.Action == compresspolicy.PromotionUpgrade {
				return dec, true, nil
			}
		}
	}
	dec, ok := aggregatePromotionDecisions(decisions, intent)
	return dec, ok, nil
}

func leafGenerationPlanAdmission(opts LeafGenerationPlanOptions, plan LeafGenerationPlan) string {
	if len(plan.Candidates) == 0 {
		return leafGenerationPlanAdmissionNoCandidates
	}
	if opts.Force {
		return leafGenerationPlanAdmissionEligible
	}
	if opts.MinCandidateGenerations > 0 && len(plan.Candidates) < opts.MinCandidateGenerations {
		return leafGenerationPlanAdmissionTooFewGenerations
	}
	standaloneConsolidationMin := opts.consolidateSmallGenerationStandaloneCount
	if standaloneConsolidationMin <= 0 {
		standaloneConsolidationMin = compactStorageFullConsolidateSmallGenStandaloneCount
	}
	if opts.consolidateSmallGenerationMaxBytes > 0 &&
		((plan.ConsolidationCandidates > 0 && plan.ExpectedReclaimBytes == 0) ||
			plan.ConsolidationCandidates >= standaloneConsolidationMin) {
		return leafGenerationPlanAdmissionEligible
	}
	if plan.CodecUpgradeCandidates > 0 && opts.repackCodecUpgradeToZSTD {
		return leafGenerationPlanAdmissionEligible
	}
	if opts.MinExpectedReclaimBytes > 0 && plan.ExpectedReclaimBytes < opts.MinExpectedReclaimBytes {
		return leafGenerationPlanAdmissionReclaimTooSmall
	}
	if opts.MinExpectedReclaimRatioPPM > 0 && plan.ExpectedReclaimRatioPPM < opts.MinExpectedReclaimRatioPPM {
		return leafGenerationPlanAdmissionReclaimTooLow
	}
	if opts.MinReclaimPerByteCopiedPPM > 0 && plan.ExpectedReclaimPerByteCopiedPPM < opts.MinReclaimPerByteCopiedPPM {
		return leafGenerationPlanAdmissionReclaimPerCopyTooLow
	}
	return leafGenerationPlanAdmissionEligible
}

func leafGenerationWholeGenerationGCEligible(gen LeafGenerationPlanGeneration) bool {
	if gen.PinnedCount > 0 {
		return false
	}
	switch gen.State {
	case leafGenerationStateWritable, leafGenerationStateRetiring, leafGenerationStateDeleted:
		return false
	}
	return gen.BytesDead > 0 && gen.BytesLive <= 0
}

func leafGenerationPlanEligibility(gen LeafGenerationPlanGeneration, opts LeafGenerationPlanOptions) (bool, string) {
	switch gen.State {
	case leafGenerationStateWritable:
		return false, leafGenerationPlanSkipWritableGeneration
	case leafGenerationStateRetiring:
		return false, leafGenerationPlanSkipRetiringGeneration
	case leafGenerationStateDeleted:
		return false, leafGenerationPlanSkipDeletedGeneration
	}
	if gen.BytesDead <= 0 {
		if opts.Force && gen.BytesLive > 0 {
			return true, ""
		}
		return false, leafGenerationPlanSkipNoDeadBytes
	}
	if gen.BytesLive <= 0 {
		return false, leafGenerationPlanSkipWholeGenerationGC
	}
	if !opts.Force && opts.MinPublishedAgeCommits > 0 && gen.AgeCommits < opts.MinPublishedAgeCommits {
		return false, leafGenerationPlanSkipFreshGeneration
	}
	return true, ""
}

func rankLeafGenerationPlanCandidates(gens []LeafGenerationPlanGeneration) {
	sort.SliceStable(gens, func(i, j int) bool {
		a := &gens[i]
		b := &gens[j]
		cmp := compareDeadPerLive(a.BytesDead, a.BytesLive, b.BytesDead, b.BytesLive)
		if cmp != 0 {
			return cmp > 0
		}
		if a.BytesDead != b.BytesDead {
			return a.BytesDead > b.BytesDead
		}
		if a.BytesLive != b.BytesLive {
			return a.BytesLive < b.BytesLive
		}
		return a.GenerationID < b.GenerationID
	})
}

func compareDeadPerLive(aDead, aLive, bDead, bLive int64) int {
	if aDead < 0 {
		aDead = 0
	}
	if aLive < 0 {
		aLive = 0
	}
	if bDead < 0 {
		bDead = 0
	}
	if bLive < 0 {
		bLive = 0
	}
	aInf := aDead > 0 && aLive == 0
	bInf := bDead > 0 && bLive == 0
	if aInf != bInf {
		if aInf {
			return 1
		}
		return -1
	}
	if aDead == 0 && bDead == 0 {
		return 0
	}
	if aLive == 0 {
		aLive = 1
	}
	if bLive == 0 {
		bLive = 1
	}
	leftHi, leftLo := bits.Mul64(uint64(aDead), uint64(bLive))
	rightHi, rightLo := bits.Mul64(uint64(bDead), uint64(aLive))
	if leftHi > rightHi {
		return 1
	}
	if leftHi < rightHi {
		return -1
	}
	if leftLo > rightLo {
		return 1
	}
	if leftLo < rightLo {
		return -1
	}
	return 0
}

func ratioPPM(num, den int64) int {
	if num <= 0 || den <= 0 {
		return 0
	}
	if num >= den {
		return 1_000_000
	}
	return int((num * 1_000_000) / den)
}

func cloneLeafGenerationLiveTotalsMap(src map[uint64]leafGenerationLiveTotals) map[uint64]leafGenerationLiveTotals {
	if len(src) == 0 {
		return map[uint64]leafGenerationLiveTotals{}
	}
	dst := make(map[uint64]leafGenerationLiveTotals, len(src))
	for id, totals := range src {
		dst[id] = totals
	}
	return dst
}

func cloneLeafGenerationLiveScanStats(src leafGenerationLiveScanStats) leafGenerationLiveScanStats {
	return leafGenerationLiveScanStats{
		Generations:      cloneLeafGenerationLiveTotalsMap(src.Generations),
		usedSubtreeCache: src.usedSubtreeCache,
	}
}

func registerLeafGenerationSubtreeCacheMissHook(hook func(uint64)) func() {
	leafGenerationSubtreeCacheMissHook.mu.Lock()
	prev := leafGenerationSubtreeCacheMissHook.fn
	leafGenerationSubtreeCacheMissHook.fn = hook
	leafGenerationSubtreeCacheMissHook.mu.Unlock()
	return func() {
		leafGenerationSubtreeCacheMissHook.mu.Lock()
		leafGenerationSubtreeCacheMissHook.fn = prev
		leafGenerationSubtreeCacheMissHook.mu.Unlock()
	}
}

func runLeafGenerationSubtreeCacheMissHook(pageID uint64) {
	leafGenerationSubtreeCacheMissHook.mu.Lock()
	hook := leafGenerationSubtreeCacheMissHook.fn
	leafGenerationSubtreeCacheMissHook.mu.Unlock()
	if hook != nil {
		hook(pageID)
	}
}

func mergeLeafGenerationTotals(dst map[uint64]leafGenerationLiveTotals, src map[uint64]leafGenerationLiveTotals) map[uint64]leafGenerationLiveTotals {
	if len(src) == 0 {
		return dst
	}
	if dst == nil {
		dst = make(map[uint64]leafGenerationLiveTotals, len(src))
	}
	for genID, totals := range src {
		merged := dst[genID]
		merged.LivePages += totals.LivePages
		merged.LiveBytes += totals.LiveBytes
		dst[genID] = merged
	}
	return dst
}

func (db *DB) loadLeafGenerationSubtreeStats(pageID uint64) (leafGenerationSubtreeStats, bool) {
	if db == nil {
		return nil, false
	}
	db.leafGenerationSubtreeStatsMu.RLock()
	stats, ok := db.leafGenerationSubtreeStatsByPage[pageID]
	db.leafGenerationSubtreeStatsMu.RUnlock()
	return stats, ok
}

func (db *DB) storeLeafGenerationSubtreeStats(pageID uint64, stats leafGenerationSubtreeStats) {
	if db == nil {
		return
	}
	db.leafGenerationSubtreeStatsMu.Lock()
	if db.leafGenerationSubtreeStatsByPage == nil {
		db.leafGenerationSubtreeStatsByPage = make(map[uint64]leafGenerationSubtreeStats)
	}
	if _, exists := db.leafGenerationSubtreeStatsByPage[pageID]; exists || len(db.leafGenerationSubtreeStatsByPage) < maxLeafGenerationSubtreeStatsEntries {
		db.leafGenerationSubtreeStatsByPage[pageID] = stats
	}
	db.leafGenerationSubtreeStatsMu.Unlock()
}

func (db *DB) invalidateLeafGenerationSubtreeStats(pageIDs []uint64) {
	if db == nil || len(pageIDs) == 0 {
		return
	}
	db.leafGenerationSubtreeStatsMu.Lock()
	for _, pageID := range pageIDs {
		delete(db.leafGenerationSubtreeStatsByPage, pageID)
	}
	db.leafGenerationSubtreeStatsMu.Unlock()
}

func (db *DB) clearLeafGenerationReachabilityCaches() {
	if db == nil {
		return
	}
	db.leafGenerationLiveStatsMu.Lock()
	db.leafGenerationLiveStatsCache = leafGenerationLiveStatsCache{}
	db.leafGenerationLiveStatsMu.Unlock()

	db.leafGenerationSubtreeStatsMu.Lock()
	clear(db.leafGenerationSubtreeStatsByPage)
	db.leafGenerationSubtreeStatsMu.Unlock()
}

func leafGenerationLiveStatsKeyForState(state *DBState) (treeReachabilityCacheKey, bool) {
	if state == nil {
		return treeReachabilityCacheKey{}, false
	}
	key := treeReachabilityCacheKey{
		commitSeq:           state.CommitSeq,
		rootID:              state.RootPageID,
		systemRoot:          state.SystemRootPageID,
		leafGenerationStamp: state.LeafGenerationStateVersion,
	}
	return key, true
}

func (db *DB) loadCachedLeafGenerationLiveStats(key treeReachabilityCacheKey) (leafGenerationLiveScanStats, bool) {
	if db == nil {
		return leafGenerationLiveScanStats{}, false
	}
	db.leafGenerationLiveStatsMu.RLock()
	cache := db.leafGenerationLiveStatsCache
	db.leafGenerationLiveStatsMu.RUnlock()
	if !cache.ok || cache.key != key {
		return leafGenerationLiveScanStats{}, false
	}
	return cloneLeafGenerationLiveScanStats(cache.stats), true
}

func (db *DB) storeCachedLeafGenerationLiveStats(key treeReachabilityCacheKey, stats leafGenerationLiveScanStats) {
	if db == nil {
		return
	}
	cloned := cloneLeafGenerationLiveScanStats(stats)
	db.leafGenerationLiveStatsMu.Lock()
	db.leafGenerationLiveStatsCache = leafGenerationLiveStatsCache{
		key:   key,
		stats: cloned,
		ok:    true,
	}
	db.leafGenerationLiveStatsMu.Unlock()
}

func (db *DB) leafGenerationLiveStatsForSnapshot(ctx context.Context, snap *Snapshot) (leafGenerationLiveScanStats, error) {
	if snap == nil || snap.state == nil {
		runLeafGenerationLiveScanHook()
		return db.scanLeafGenerationLiveStats(ctx, snap)
	}
	cacheKey, cacheable := leafGenerationLiveStatsKeyForState(snap.state)
	if cacheable {
		if stats, ok := db.loadCachedLeafGenerationLiveStats(cacheKey); ok {
			return stats, nil
		}
	}
	runLeafGenerationLiveScanHook()
	stats, err := db.scanLeafGenerationLiveStats(ctx, snap)
	if err != nil {
		return leafGenerationLiveScanStats{}, err
	}
	if cacheable {
		db.storeCachedLeafGenerationLiveStats(cacheKey, stats)
	}
	return stats, nil
}

func (db *DB) leafGenerationLiveStatsForSnapshotWithProtectedRoots(ctx context.Context, snap *Snapshot, protectedRootIDs, protectedSystemRootIDs []uint64) (leafGenerationLiveScanStats, error) {
	return db.leafGenerationLiveStatsForSnapshotWithOptions(ctx, snap, protectedRootIDs, protectedSystemRootIDs, 0)
}

func (db *DB) leafGenerationLiveStatsForSnapshotWithOptions(ctx context.Context, snap *Snapshot, protectedRootIDs, protectedSystemRootIDs []uint64, scanPageBudget int) (leafGenerationLiveScanStats, error) {
	if scanPageBudget == 0 && len(protectedRootIDs) == 0 && len(protectedSystemRootIDs) == 0 {
		return db.leafGenerationLiveStatsForSnapshot(ctx, snap)
	}
	if snap == nil || snap.state == nil {
		return db.leafGenerationLiveStatsForSnapshotUncachedWithProtectedRoots(ctx, snap, protectedRootIDs, protectedSystemRootIDs)
	}
	cacheKey, cacheable := leafGenerationLiveStatsKeyForState(snap.state)
	if cacheable && (len(protectedRootIDs) > 0 || len(protectedSystemRootIDs) > 0) {
		cacheKey.protectedRoots = leafGenerationProtectedRootsHash(protectedRootIDs, protectedSystemRootIDs)
	}
	if cacheable {
		if stats, ok := db.loadCachedLeafGenerationLiveStats(cacheKey); ok {
			return stats, nil
		}
	}
	runLeafGenerationLiveScanHook()
	stats, err := db.scanLeafGenerationLiveStatsWithOptions(ctx, snap, leafGenerationLiveStatsScanOptions{
		DisableCache:           len(protectedRootIDs) > 0 || len(protectedSystemRootIDs) > 0,
		ProtectedRootIDs:       protectedRootIDs,
		ProtectedSystemRootIDs: protectedSystemRootIDs,
		scanPageBudget:         scanPageBudget,
	})
	if err != nil {
		return leafGenerationLiveScanStats{}, err
	}
	if cacheable {
		db.storeCachedLeafGenerationLiveStats(cacheKey, stats)
	}
	return stats, nil
}

// filterExtraProtectedRootsForSnapshot strips protected root IDs that are
// trivially covered by snap.state.RootPageID or snap.state.SystemRootPageID
// without performing any catalog or page I/O. CachingDB's
// publishedLeafGenerationProtectionIDs always includes the currently published
// user and system roots; in steady state they match snap.state and add no
// reachability beyond what the incremental ledgers track.
func filterExtraProtectedRootsForSnapshot(snap *Snapshot, protectedRootIDs, protectedSystemRootIDs []uint64) (extraRoots, extraSystemRoots []uint64) {
	if snap == nil || snap.state == nil {
		return protectedRootIDs, protectedSystemRootIDs
	}
	userRootID := snap.state.RootPageID
	sysRootID := snap.state.SystemRootPageID
	for _, id := range protectedRootIDs {
		if id == 0 || id == userRootID || id == sysRootID {
			continue
		}
		extraRoots = append(extraRoots, id)
	}
	for _, id := range protectedSystemRootIDs {
		if id == 0 || id == sysRootID {
			continue
		}
		extraSystemRoots = append(extraSystemRoots, id)
	}
	return extraRoots, extraSystemRoots
}

// leafGenerationProtectedRootsHash makes cache identity independent of caller
// ordering and duplicates while retaining the user/system root distinction.
func leafGenerationProtectedRootsHash(rootIDs, systemRootIDs []uint64) [32]byte {
	canonicalize := func(ids []uint64) []uint64 {
		if len(ids) == 0 {
			return nil
		}
		seen := make(map[uint64]struct{}, len(ids))
		out := make([]uint64, 0, len(ids))
		for _, id := range ids {
			if id == 0 {
				continue
			}
			if _, ok := seen[id]; ok {
				continue
			}
			seen[id] = struct{}{}
			out = append(out, id)
		}
		sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
		return out
	}
	h := sha256.New()
	var buf [8]byte
	for _, roots := range [][]uint64{canonicalize(rootIDs), canonicalize(systemRootIDs)} {
		binary.LittleEndian.PutUint64(buf[:], uint64(len(roots)))
		_, _ = h.Write(buf[:])
		for _, rootID := range roots {
			binary.LittleEndian.PutUint64(buf[:], rootID)
			_, _ = h.Write(buf[:])
		}
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

func leafGenerationProtectedRootsOverlapMaintenance(ctx context.Context, snap *Snapshot, rootIDs, systemRootIDs []uint64) (bool, error) {
	maintenanceRoots, err := maintenanceRootsForSnapshotWithContext(ctx, snap)
	if err != nil {
		return false, err
	}
	maintenanceRootIDs := make(map[uint64]struct{}, len(maintenanceRoots))
	for _, root := range maintenanceRoots {
		if root.rootID != 0 {
			maintenanceRootIDs[root.rootID] = struct{}{}
		}
	}
	for _, rootID := range rootIDs {
		if _, ok := maintenanceRootIDs[rootID]; ok && rootID != 0 {
			return true, nil
		}
	}
	for _, systemRootID := range systemRootIDs {
		if systemRootID == 0 {
			continue
		}
		protectedRoots, err := collectMaintenanceRootsForSystemRootWithContext(ctx, snap.idx.pager, &snap.reader, systemRootID)
		if err != nil {
			return false, err
		}
		for _, root := range protectedRoots {
			if _, ok := maintenanceRootIDs[root.rootID]; ok && root.rootID != 0 {
				return true, nil
			}
		}
	}
	return false, nil
}

func (db *DB) leafGenerationLiveStatsForSnapshotUncached(ctx context.Context, snap *Snapshot) (leafGenerationLiveScanStats, error) {
	return db.leafGenerationLiveStatsForSnapshotUncachedWithProtectedRoots(ctx, snap, nil, nil)
}

func (db *DB) leafGenerationLiveStatsForSnapshotUncachedWithProtectedRoots(ctx context.Context, snap *Snapshot, protectedRootIDs, protectedSystemRootIDs []uint64) (leafGenerationLiveScanStats, error) {
	runLeafGenerationLiveScanHook()
	return db.scanLeafGenerationLiveStatsWithOptions(ctx, snap, leafGenerationLiveStatsScanOptions{
		DisableCache:           true,
		ProtectedRootIDs:       protectedRootIDs,
		ProtectedSystemRootIDs: protectedSystemRootIDs,
	})
}

type leafGenerationGroupedFrameInfo struct {
	recordLen   uint32
	expectedLen uint32
	k           int
	rawLen      uint32
	offsets     []uint32
}

type leafGenerationGroupedFrameScanCache struct {
	max    int
	frames map[groupedRecordKey]leafGenerationGroupedFrameInfo
	order  []groupedRecordKey
	next   int
}

func newLeafGenerationGroupedFrameScanCache(max int) leafGenerationGroupedFrameScanCache {
	return leafGenerationGroupedFrameScanCache{max: max}
}

func (cache *leafGenerationGroupedFrameScanCache) get(key groupedRecordKey) (leafGenerationGroupedFrameInfo, bool) {
	if cache == nil || cache.frames == nil {
		return leafGenerationGroupedFrameInfo{}, false
	}
	info, ok := cache.frames[key]
	return info, ok
}

func (cache *leafGenerationGroupedFrameScanCache) store(key groupedRecordKey, info leafGenerationGroupedFrameInfo) {
	if cache == nil || cache.max <= 0 {
		return
	}
	if cache.frames == nil {
		cache.frames = make(map[groupedRecordKey]leafGenerationGroupedFrameInfo, min(cache.max, 64))
	}
	if _, ok := cache.frames[key]; ok {
		cache.frames[key] = info
		return
	}
	if len(cache.frames) < cache.max {
		cache.frames[key] = info
		cache.order = append(cache.order, key)
		return
	}
	if cache.next < 0 || cache.next >= len(cache.order) {
		cache.next = 0
	}
	evict := cache.order[cache.next]
	delete(cache.frames, evict)
	cache.order[cache.next] = key
	cache.next = (cache.next + 1) % len(cache.order)
	cache.frames[key] = info
}

func (cache *leafGenerationGroupedFrameScanCache) len() int {
	if cache == nil {
		return 0
	}
	return len(cache.frames)
}

func (cache *leafGenerationGroupedFrameScanCache) clear() {
	if cache == nil {
		return
	}
	clear(cache.frames)
	cache.order = cache.order[:0]
	cache.next = 0
}

func (info leafGenerationGroupedFrameInfo) liveByteContribution(subIndex uint16) (uint32, bool) {
	if info.k <= 1 {
		if info.recordLen == 0 || (info.k == 1 && subIndex > 0) {
			return 0, false
		}
		return info.recordLen, true
	}
	idx := int(subIndex)
	if idx < 0 || idx >= info.k || info.k > valuelog.MaxFrameK || info.recordLen == 0 {
		return 0, false
	}
	if info.rawLen != 0 {
		if idx+1 >= len(info.offsets) {
			return 0, false
		}
		startRaw := info.offsets[idx]
		endRaw := info.offsets[idx+1]
		if endRaw < startRaw || endRaw > info.rawLen {
			return 0, false
		}
	}
	return valuelog.UniformGroupedFrameByteShare(info.recordLen, uint8(info.k), uint8(idx))
}

func (db *DB) leafGenerationGroupedFrameInfo(scan *leafGenerationScanContext, ptr page.LeafLogPtr, recordLen uint32) (leafGenerationGroupedFrameInfo, bool, error) {
	if scan == nil || scan.snap == nil || scan.snap.state == nil || scan.snap.state.ValueLogSet == nil || ptr.Offset < 4 {
		return leafGenerationGroupedFrameInfo{}, false, nil
	}
	if ptr.Offset > math.MaxInt64 {
		return leafGenerationGroupedFrameInfo{}, false, valuelog.ErrCorrupt
	}
	vptr := ptr.ValuePtr()
	key, err := groupedRecordKeyForPtr(vptr)
	if err != nil {
		return leafGenerationGroupedFrameInfo{}, false, err
	}
	if info, ok := scan.groupedFrames.get(key); ok {
		return info, true, nil
	}
	// Non-streaming fallback visits leaves in B+Tree order (random across
	// leaf_vlog segments/offsets). Pass win=nil so decode issues a direct
	// prefix-sized ReadAt (~232 bytes) instead of a 128 KiB ReadAheadWindow fill.
	info, ok, err := db.decodeLeafGenerationGroupedFrameInfo(scan.snap, scan.lastFileState, ptr, recordLen, nil, scan.headerPrefixBuf[:], nil)
	if err != nil || !ok {
		return info, ok, err
	}
	if info.k > 1 {
		scan.groupedFrames.store(key, info)
	}
	return info, true, nil
}

// decodeLeafGenerationGroupedFrameInfo reads and validates the grouped-frame
// header prefix for ptr. When win is non-nil, reads route through win.Bind so
// sequential or payload-fused scans reuse the 128 KiB read-ahead slot; when win
// is nil, reads issue a direct prefix-sized ReadAt to avoid 128 KiB read
// amplification on sparse header-only lookups. When offsetsBuf has len >= k+1,
// it is populated in place to avoid per-frame slice allocations.
func (db *DB) decodeLeafGenerationGroupedFrameInfo(
	snap *Snapshot,
	fileState *leafGenerationScanFileState,
	ptr page.LeafLogPtr,
	recordLen uint32,
	win *valuelog.ReadAheadWindow,
	headerPrefixBuf []byte,
	offsetsBuf []uint32,
) (leafGenerationGroupedFrameInfo, bool, error) {
	if snap == nil || snap.state == nil || snap.state.ValueLogSet == nil || ptr.Offset < 4 {
		return leafGenerationGroupedFrameInfo{}, false, nil
	}
	if ptr.Offset > math.MaxInt64 {
		return leafGenerationGroupedFrameInfo{}, false, valuelog.ErrCorrupt
	}
	vptr := ptr.ValuePtr()
	f := snap.state.ValueLogSet.Files[vptr.FileID]
	rd := leafGenerationSourceReaderAt(f)
	if f == nil || rd == nil {
		return leafGenerationGroupedFrameInfo{}, false, nil
	}
	if err := f.EnsureCurrentWritableReadableFor(vptr); err != nil {
		return leafGenerationGroupedFrameInfo{}, false, err
	}
	start := int64(ptr.Offset - 4)
	ra := rd
	if win != nil {
		ra = win.Bind(vptr.FileID, rd)
	}
	nRead, readErr := ra.ReadAt(headerPrefixBuf, start)
	if nRead < valuelog.HeaderSize {
		if readErr != nil {
			return leafGenerationGroupedFrameInfo{}, false, readErr
		}
		return leafGenerationGroupedFrameInfo{}, false, io.ErrUnexpectedEOF
	}
	header := headerPrefixBuf[:valuelog.HeaderSize]
	if header[4] != valuelog.Version {
		return leafGenerationGroupedFrameInfo{}, false, valuelog.ErrCorrupt
	}
	valueLen := binary.LittleEndian.Uint32(header[16:20])
	expectedLen := uint32(valuelog.HeaderSize-4) + valueLen
	if recordLen != 0 && recordLen != expectedLen {
		return leafGenerationGroupedFrameInfo{}, false, valuelog.ErrCorrupt
	}
	if recordLen == 0 {
		file := fileState
		if file == nil || file.source != f {
			file = &leafGenerationScanFileState{source: f}
		}
		if err := file.checkRecordExtent(ptr.Offset, expectedLen); err != nil {
			return leafGenerationGroupedFrameInfo{}, false, err
		}
	}
	physicalLen := expectedLen
	if physicalLen <= ^uint32(0)-4 {
		physicalLen += 4
	}
	if header[5]&1 == 0 {
		return leafGenerationGroupedFrameInfo{recordLen: physicalLen, expectedLen: expectedLen, k: 1}, true, nil
	}
	if valueLen < valuelog.FrameHeaderSize {
		return leafGenerationGroupedFrameInfo{}, false, valuelog.ErrCorrupt
	}
	if nRead < valuelog.HeaderSize+valuelog.FrameHeaderSize {
		if readErr != nil {
			return leafGenerationGroupedFrameInfo{}, false, readErr
		}
		return leafGenerationGroupedFrameInfo{}, false, io.ErrUnexpectedEOF
	}
	prefix := headerPrefixBuf[valuelog.HeaderSize:]
	if prefix[0] != valuelog.FrameVersion {
		return leafGenerationGroupedFrameInfo{}, false, valuelog.ErrCorrupt
	}
	k := int(prefix[2])
	if k <= 0 || k > valuelog.MaxFrameK {
		return leafGenerationGroupedFrameInfo{}, false, valuelog.ErrCorrupt
	}
	prefixLen := valuelog.FrameHeaderSize + (k * 8) + ((k + 1) * 4)
	if int(valueLen) < prefixLen {
		return leafGenerationGroupedFrameInfo{}, false, valuelog.ErrCorrupt
	}
	if nRead < valuelog.HeaderSize+prefixLen {
		if readErr != nil {
			return leafGenerationGroupedFrameInfo{}, false, readErr
		}
		return leafGenerationGroupedFrameInfo{}, false, io.ErrUnexpectedEOF
	}

	var offsets []uint32
	if len(offsetsBuf) >= k+1 {
		offsets = offsetsBuf[:k+1]
	} else {
		offsets = make([]uint32, k+1)
	}
	info := leafGenerationGroupedFrameInfo{
		recordLen:   physicalLen,
		expectedLen: expectedLen,
		k:           k,
		offsets:     offsets,
	}
	ridOff := valuelog.FrameHeaderSize
	for i := 0; i < k; i++ {
		if binary.LittleEndian.Uint64(prefix[ridOff:ridOff+8]) == 0 {
			return leafGenerationGroupedFrameInfo{}, false, valuelog.ErrCorrupt
		}
		ridOff += 8
	}
	off := valuelog.FrameHeaderSize + (k * 8)
	prev := uint32(0)
	for i := 0; i < k+1; i++ {
		cur := binary.LittleEndian.Uint32(prefix[off : off+4])
		if cur < prev {
			return leafGenerationGroupedFrameInfo{}, false, valuelog.ErrCorrupt
		}
		info.offsets[i] = cur
		prev = cur
		off += 4
	}
	info.rawLen = info.offsets[k]
	return info, true, nil
}

func (db *DB) newLeafGenerationScanContext(snap *Snapshot) (*leafGenerationScanContext, error) {
	if snap == nil || snap.state == nil || snap.state.LeafGenerations == nil {
		return nil, nil
	}
	view := snap.state.LeafGenerations
	fileStateByID := make(map[uint32]*leafGenerationScanFileState, len(view.FileToGeneration))
	fileStates := make([]leafGenerationScanFileState, 0, len(view.FileToGeneration))
	for fileID, genID := range view.FileToGeneration {
		if _, ok := view.Generations[genID]; !ok {
			return nil, fmt.Errorf("maintenance reachability: missing generation for leaf file %d", fileID)
		}
		var source *valuelog.File
		if snap.state.ValueLogSet != nil {
			valueFileID := page.ValueLogFileID(fileID)
			if retained := snap.state.ValueLogSet.Files[valueFileID]; retained != nil && (retained.File != nil || retained.IsRemote()) && retained.ID == valueFileID {
				source = retained
			}
		}
		fileStates = append(fileStates, leafGenerationScanFileState{
			genID:  genID,
			source: source,
		})
		fileStateByID[fileID] = &fileStates[len(fileStates)-1]
	}
	return &leafGenerationScanContext{
		snap:          snap,
		fileStateByID: fileStateByID,
		groupedFrames: newLeafGenerationGroupedFrameScanCache(leafGenerationGroupedFrameScanCacheEntries),
	}, nil
}

func (db *DB) resolveLeafPtrTotalsInline(
	ctx context.Context,
	scan *leafGenerationScanContext,
	cursor *leafFrameInlineCursor,
	ptr page.LeafLogPtr,
) (genID uint64, liveBytes uint32, resolved bool, err error) {
	if scan == nil {
		return 0, 0, false, fmt.Errorf("leaf generation plan: missing scan context")
	}
	fileState := cursor.fileState
	if fileState == nil || cursor.fileID != ptr.FileID {
		var ok bool
		fileState, ok = scan.fileStateByID[ptr.FileID]
		if !ok {
			return 0, 0, false, fmt.Errorf("leaf generation plan: missing generation for leaf file %d", ptr.FileID)
		}
		cursor.fileID = ptr.FileID
		cursor.fileState = fileState
		cursor.hasFrame = false
	}
	if fileState.source == nil {
		return 0, 0, false, fmt.Errorf("leaf generation plan: no retained leaf file %d: %w", ptr.FileID, valuelog.ErrFileNotFound)
	}
	if ptr.Offset < 4 || ptr.Offset > math.MaxInt64 {
		return 0, 0, false, valuelog.ErrCorrupt
	}
	recordLen := ptr.RecordLength()
	if recordLen == 0 {
		return fileState.genID, 0, false, nil
	}
	if !ptr.IsGrouped() {
		bytesVal := recordLen
		if bytesVal <= ^uint32(0)-4 {
			bytesVal += 4
		}
		return fileState.genID, bytesVal, true, nil
	}
	subIdx := ptr.GroupedSubIndex()
	if cursor.hasFrame && cursor.offset == ptr.Offset && cursor.expectedLen == recordLen {
		if subIdx < cursor.k {
			if share, ok := valuelog.UniformGroupedFrameByteShare(cursor.physicalLen, cursor.k, subIdx); ok {
				return fileState.genID, share, true, nil
			}
		}
		return fileState.genID, 0, false, nil
	}
	fidx := fileState.frameIdx
	if fidx == nil {
		fidx = fileState.source.LeafFrameIndex()
		if fidx == nil && !fileState.frameIdxAttempted && fileState.source.File != nil && !fileState.source.IsRemote() {
			fileState.frameIdxAttempted = true
			var idxErr error
			fidx, idxErr = db.ensureLeafGenerationFrameIndexForFile(ctx, fileState.source)
			if idxErr != nil {
				if errors.Is(idxErr, context.Canceled) ||
					errors.Is(idxErr, context.DeadlineExceeded) ||
					errors.Is(idxErr, os.ErrClosed) ||
					errors.Is(idxErr, valuelog.ErrFileNotFound) {
					return 0, 0, false, idxErr
				}
				fidx = nil
			}
		}
		fileState.frameIdx = fidx
	}
	if fidx != nil {
		meta, ok := fidx.Lookup(ptr.Offset, recordLen)
		if (!ok || !meta.Grouped) && !fileState.frameIdxRefreshed && fileState.source.File != nil && !fileState.source.IsRemote() {
			fileState.frameIdxRefreshed = true
			if !fileState.source.IsCurrentWritable() || fileState.source.EnsureCurrentWritableReadableFor(ptr.ValuePtr()) == nil {
				var validator func(recordOff, size int64) (bool, error)
				rawFileID := ptr.FileID
				if db != nil && rawFileID != 0 && db.idx.Load() != nil && db.state.Load() != nil {
					validator = func(recordOff, size int64) (bool, error) {
						return db.isLeafGenerationRecordCommittedWithMode(ctx, rawFileID, recordOff, size, false)
					}
				}
				if refreshed, scanErr := scanLeafGenerationFrameIndexRecordWithContext(ctx, fileState.source, validator); scanErr == nil && refreshed != nil {
					if fileState.source.IsCurrentWritable() {
						fileState.source.MergeLeafFrameIndex(refreshed.toLeafFrameIndex(false))
						if db != nil && rawFileID != 0 {
							db.mergeLeafGenerationRecordLengthIndex(rawFileID, refreshed)
						}
					} else {
						fileState.source.SetSealedLeafFrameIndex(refreshed.toLeafFrameIndex(true))
						if db != nil && rawFileID != 0 {
							db.storeLeafGenerationRecordLengthIndex(rawFileID, refreshed)
						}
					}
					fidx = fileState.source.LeafFrameIndex()
					fileState.frameIdx = fidx
					if fidx != nil {
						meta, ok = fidx.Lookup(ptr.Offset, recordLen)
					}
				}
			}
		}
		if ok && meta.Grouped && subIdx < meta.K {
			physLen := meta.PhysicalLen()
			cursor.offset = ptr.Offset
			cursor.expectedLen = meta.ExpectedLen
			cursor.physicalLen = physLen
			cursor.k = meta.K
			cursor.hasFrame = true
			if share, shareOK := valuelog.UniformGroupedFrameByteShare(physLen, meta.K, subIdx); shareOK {
				return fileState.genID, share, true, nil
			}
		}
	}
	return fileState.genID, 0, false, nil
}

func (db *DB) scanLeafGenerationPtrTotals(scan *leafGenerationScanContext, dst leafGenerationSubtreeStats, ptr page.LeafLogPtr) (leafGenerationSubtreeStats, error) {
	return db.scanLeafGenerationPtrTotalsWithContext(context.Background(), scan, dst, ptr, false)
}

func (db *DB) scanLeafGenerationPtrTotalsWithContext(
	ctx context.Context,
	scan *leafGenerationScanContext,
	dst leafGenerationSubtreeStats,
	ptr page.LeafLogPtr,
	forceRetainedRead bool,
) (leafGenerationSubtreeStats, error) {
	if scan == nil {
		return dst, fmt.Errorf("leaf generation plan: missing scan context")
	}
	if !forceRetainedRead {
		genID, liveBytes, resolved, err := db.resolveLeafPtrTotalsInline(ctx, scan, &scan.inlineCursor, ptr)
		if err != nil {
			return dst, err
		}
		if resolved {
			if dst == nil {
				dst = make(leafGenerationSubtreeStats, 1)
			}
			totals := dst[genID]
			totals.LivePages++
			totals.LiveBytes += int64(liveBytes)
			dst[genID] = totals
			return dst, nil
		}
	}
	fileState := scan.lastFileState
	if fileState == nil || scan.lastFileID != ptr.FileID {
		var ok bool
		fileState, ok = scan.fileStateByID[ptr.FileID]
		if !ok {
			return dst, fmt.Errorf("leaf generation plan: missing generation for leaf file %d", ptr.FileID)
		}
		scan.lastFileID = ptr.FileID
		scan.lastFileState = fileState
	}
	if fileState.source == nil {
		return dst, fmt.Errorf("leaf generation plan: no retained leaf file %d: %w", ptr.FileID, valuelog.ErrFileNotFound)
	}
	if ptr.Offset < 4 || ptr.Offset > math.MaxInt64 {
		return dst, valuelog.ErrCorrupt
	}
	recordLen := ptr.RecordLength()
	var liveBytes uint32
	if ptr.IsGrouped() {
		if info, grouped, err := db.leafGenerationGroupedFrameInfo(scan, ptr, recordLen); err != nil {
			return dst, err
		} else if grouped {
			liveBytes = info.recordLen
			if contribution, ok := info.liveByteContribution(uint16(ptr.GroupedSubIndex())); ok {
				liveBytes = contribution
			}
		}
	}
	if liveBytes == 0 {
		if recordLen == 0 {
			var err error
			recordLen, err = fileState.readRecordLength(ptr)
			if err != nil {
				return dst, err
			}
		}
		liveBytes = recordLen
		if liveBytes <= ^uint32(0)-4 {
			liveBytes += 4
		}
	}
	if dst == nil {
		dst = make(leafGenerationSubtreeStats, 1)
	}
	totals := dst[fileState.genID]
	totals.LivePages++
	totals.LiveBytes += int64(liveBytes)
	dst[fileState.genID] = totals
	return dst, nil
}

func (db *DB) scanLeafGenerationLiveStats(ctx context.Context, snap *Snapshot) (leafGenerationLiveScanStats, error) {
	return db.scanLeafGenerationLiveStatsWithOptions(ctx, snap, leafGenerationLiveStatsScanOptions{})
}

func (db *DB) scanLeafGenerationLiveStatsWithOptions(ctx context.Context, snap *Snapshot, opts leafGenerationLiveStatsScanOptions) (leafGenerationLiveScanStats, error) {
	stats := leafGenerationLiveScanStats{
		Generations: make(map[uint64]leafGenerationLiveTotals),
	}
	if snap == nil || snap.state == nil || snap.state.LeafGenerations == nil || snap.idx == nil || snap.idx.pager == nil {
		return stats, nil
	}
	var session *leafGenerationResumeSession
	var disableStreamDirect bool
	if db.indexOuterLeavesInValueLog && snap.idx != nil {
		session = db.leafGenerationResumeSession()
		if session != nil && session.prepareForIndexGen(db, snap.idx, snap.idx.pager.VerifyOnRead()) {
			var manifestRev uint64
			if snap.state.LeafGenerations != nil && snap.state.LeafGenerations.sourceManifest != nil {
				manifestRev = snap.state.LeafGenerations.sourceManifest.ManifestRevision
			}
			session.syncPlanManifestRevision(manifestRev)
			_, hasDeadline := ctx.Deadline()
			if opts.scanPageBudget > 0 || (hasDeadline && session.hasPlanResume(snap.idx)) {
				disableStreamDirect = true
			}
		} else {
			session = nil
		}
	}
	result, err := db.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
		Collectors:              maintenanceReachabilityLeafGenerationTotals,
		ProtectedRootIDs:        opts.ProtectedRootIDs,
		ProtectedSystemRootIDs:  opts.ProtectedSystemRootIDs,
		DisableLeafSubtreeCache: opts.DisableCache,
		disableStreamDirect:     disableStreamDirect,
		resumeSession:           session,
		resumePageBudget:        opts.scanPageBudget,
	})
	if err != nil {
		if session != nil && (errors.Is(err, ErrLeafGenerationScanIncomplete) || errors.Is(err, context.DeadlineExceeded)) {
			session.markPlanResumeActive(snap.idx)
		}
		return leafGenerationLiveScanStats{}, err
	}
	if session != nil {
		session.clearPlanResumeActive(snap.idx)
	}
	return result.leafGenerationLive, nil
}
