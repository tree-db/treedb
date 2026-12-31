package db

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"unsafe"

	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
	"treedb.dev/internal/ordinalset"
	"treedb.dev/internal/retainedalloc"
	"treedb.dev/internal/tree"
	"treedb.dev/internal/valuelog"
)

type maintenanceReachabilityCollectors uint8

const (
	maintenanceReachabilityValueLogRefCounts maintenanceReachabilityCollectors = 1 << iota
	maintenanceReachabilityValueLogSegments
	maintenanceReachabilityValueLogLiveBytes
	maintenanceReachabilityLeafGenerationTotals
	maintenanceReachabilityLeafFileIDs
)

func (c maintenanceReachabilityCollectors) has(want maintenanceReachabilityCollectors) bool {
	return c&want != 0
}

type maintenanceReachabilityScanOptions struct {
	Collectors    maintenanceReachabilityCollectors
	CountMetadata *retainedalloc.Owner
	// ExplicitRootIDs limits the scan to this already-discovered root frontier.
	// A non-nil slice bypasses descriptor discovery so durable-root publication
	// can register primary-root value-log dependencies before decoding any
	// pointer-backed collection descriptors.
	ExplicitRootIDs []uint64
	// PreDiscoveredVisibleRoots supplies the exact deduplicated visible roots
	// already discovered by maintenanceReachabilityRoots(ctx, snap, nil, nil, ...)
	// so callers can skip repeating collection-root discovery while preserving
	// streamDirect eligibility and bounded memory.
	PreDiscoveredVisibleRoots []maintenanceRoot
	ProtectedRootIDs          []uint64
	ProtectedSystemRootIDs    []uint64
	ProjectProtectedValueLog  bool
	// CountVisibleRootsOnly keeps result.valueLogReferencedSegments as the full
	// union across visible and extra protected roots while counting only the
	// snapshot's visible base roots in result.valueLogRefCounts / countRecords.
	CountVisibleRootsOnly bool
	// ExcludePrimaryLeafFileIDs omits snap.state.RootPageID and
	// snap.state.SystemRootPageID from result.leafFileIDs while still
	// collecting leaf_vlog IDs from collection descriptor roots and extra
	// protected roots. This matches split-mode value_vlog vs leaf_vlog
	// ownership during caching retained-log pruning.
	ExcludePrimaryLeafFileIDs bool
	DisableLeafSubtreeCache   bool
	// disableStreamDirect forces the memoized reference path for parity tests.
	disableStreamDirect bool
	// resumeSession enables bounded, pin-free, SetOnReusePage-invalidated
	// cross-slice memoization of root and depth<=2 internal subtrees for
	// LeafGenerationGC and LeafGenerationPlan.
	resumeSession *leafGenerationResumeSession
	// resumePageBudget, when > 0, caps index.db page reads performed in this
	// slice before yielding ErrLeafGenerationScanIncomplete.
	resumePageBudget int
	// CollectGroupedFrameCounts collects per-(fileID, offset) live reference
	// counts and record lengths for ordinary grouped value-log frames during
	// direct scans (capped at valueLogSegmentLedgerMaxGroupedFrames) so
	// valueLogSegmentLedger can track grouped retirements without losing
	// liveBytesValid.
	CollectGroupedFrameCounts bool
	// maxDirectGroupedFrames, when > 0, overrides
	// valueLogSegmentLedgerMaxGroupedFrames for deterministic overflow tests.
	maxDirectGroupedFrames int
	// maxDirectGroupedFrameLiveRefs, when > 0, overrides math.MaxUint32 for
	// deterministic liveRefs-overflow tests.
	maxDirectGroupedFrameLiveRefs uint32
	// SkipVerifiedRemoteOuterLeaves skips queuing/reading outer leaves whose
	// exact LeafLogPtr (fileID, offset, recordLengthHint, subIndex) and
	// immutable *valuelog.File identity match the recovered durable root's
	// verified closure. Allowed only when Collectors ==
	// maintenanceReachabilityValueLogSegments, CountMetadata == nil, and
	// !CollectGroupedFrameCounts (fail-closed).
	SkipVerifiedRemoteOuterLeaves *verifiedRemoteOuterLeafFilter
}

type valueLogGroupedFrameLive struct {
	liveRefs  uint32
	recordLen uint32
}

type u32SegmentSet struct {
	b   ordinalset.Builder
	set *ordinalset.Set
}

func (s *u32SegmentSet) add(id uint32) {
	s.b.AddU32(id)
}

func (s *u32SegmentSet) mergeSet(other *ordinalset.Set) error {
	if other == nil || other.IsEmpty() {
		return nil
	}
	cur, err := s.snapshot()
	if err != nil {
		return err
	}
	merged := ordinalset.Or(nil, cur, other)
	if cur != nil && cur != s.set {
		ordinalset.ReleaseSet(cur)
	}
	if s.set != nil && s.set != merged {
		ordinalset.ReleaseSet(s.set)
	}
	s.set = merged
	s.b.Reset()
	return nil
}

func (s *u32SegmentSet) snapshot() (*ordinalset.Set, error) {
	built, err := s.b.Build()
	if err != nil {
		return nil, err
	}
	if built == nil || built.IsEmpty() {
		return s.set, nil
	}
	s.b.Reset()
	if s.set == nil || s.set.IsEmpty() {
		s.set = built
		return s.set, nil
	}
	merged := ordinalset.Or(nil, s.set, built)
	ordinalset.ReleaseSet(built)
	ordinalset.ReleaseSet(s.set)
	s.set = merged
	return s.set, nil
}

func (s *u32SegmentSet) takeSet() (*ordinalset.Set, error) {
	snap, err := s.snapshot()
	if err != nil {
		return nil, err
	}
	s.set = nil
	s.b.Reset()
	return snap, nil
}

func (s *u32SegmentSet) cloneSet() (*ordinalset.Set, error) {
	snap, err := s.snapshot()
	if err != nil || snap == nil || snap.IsEmpty() {
		return ordinalset.Empty(), err
	}
	return snap.Clone(), nil
}

func (s *u32SegmentSet) reset() {
	s.b.Reset()
	if s.set != nil {
		ordinalset.ReleaseSet(s.set)
		s.set = nil
	}
}

func (s *u32SegmentSet) memBytes() uint64 {
	if s == nil || s.set == nil {
		return 0
	}
	return s.set.MemBytes()
}

func (s *u32SegmentSet) toMap() (map[uint32]struct{}, error) {
	snap, err := s.snapshot()
	if err != nil {
		return nil, err
	}
	return ordinalSetToU32Map(snap), nil
}

func ordinalSetToU32Map(s *ordinalset.Set) map[uint32]struct{} {
	if s == nil || s.IsEmpty() {
		return nil
	}
	out := make(map[uint32]struct{}, int(s.Count()))
	s.ForEach(func(v uint64) bool {
		out[uint32(v)] = struct{}{}
		return true
	})
	return out
}

type maintenanceReachabilityResult struct {
	valueLogRefCounts                 map[uint32]uint64
	countRecords                      valueLogRefCounts
	valueLogReferencedSegments        map[uint32]struct{}
	valueLogReferencedSegmentsByRoot  map[uint64]map[uint32]struct{}
	rootUsesAllOuterLeafRefs          map[uint64]bool
	valueLogLiveBytesBySegment        map[uint32]int64
	valueLogLiveCopyBytesBySegment    map[uint32]int64
	valueLogLiveRecordsBySegment      map[uint32]int64
	valueLogHasGroupedBySegment       map[uint32]bool
	valueLogMaxGroupedOffsetBySegment map[uint32]uint64
	valueLogGroupedFrames             map[uint32]map[uint64]valueLogGroupedFrameLive
	valueLogGroupedFramesComplete     bool
	leafGenerationLive                leafGenerationLiveScanStats
	leafFileIDs                       map[uint32]struct{}
	baseLeafFileIDs                   map[uint32]struct{}
	counters                          CompactStorageAuditStats

	// Internal evidence for collector-selection tests. These count actual
	// expensive collector work, not merely selected collectors.
	recordLengthLookups  uint64
	leafFrameProjections uint64

	// Scan work counters surfaced for retained value-log prune diagnostics.
	recordsScanned      int64
	valuePointerRecords int64
	outerLeafRecords    int64
	outerLeafBytes      int64
	nestedValuePointers int64

	// Resumable slice progress recorded via opts.resumeSession.
	resumeStored int
	resumeHits   uint64

	// skippedVerifiedRemoteOuterLeaves records whether at least one outer leaf
	// was skipped via opts.SkipVerifiedRemoteOuterLeaves so callers feed the
	// verified transitive value-log closure into dependency registration.
	skippedVerifiedRemoteOuterLeaves bool
}

// RetainedValueLogLiveIDScanStats summarizes the reachability work performed by
// CollectRetainedValueLogLiveIDs so caching retained-prune diagnostics remain
// accurate on the unified scan path.
type RetainedValueLogLiveIDScanStats struct {
	FromTracker         bool
	Records             int64
	ValuePointerRecords int64
	OuterLeafRecords    int64
	OuterLeafBytes      int64
	NestedValuePointers int64
}

func maintenanceReachabilityRoots(ctx context.Context, snap *Snapshot, protectedRootIDs, protectedSystemRootIDs []uint64, projectValueLog, projectProtectedValueLog bool) ([]maintenanceRoot, int, int, error) {
	roots, err := maintenanceRootsForSnapshotWithContext(ctx, snap)
	if err != nil {
		return nil, 0, 0, err
	}
	roots = dedupeMaintenanceRootsByRootID(roots)
	baseRootCount := len(roots)
	valueLogRootCount := 0
	if projectValueLog {
		valueLogRootCount = baseRootCount
	}
	if len(protectedRootIDs) == 0 && len(protectedSystemRootIDs) == 0 {
		return roots, valueLogRootCount, baseRootCount, nil
	}
	seen := make(map[uint64]struct{}, len(roots)+len(protectedRootIDs)+len(protectedSystemRootIDs))
	for _, root := range roots {
		seen[root.rootID] = struct{}{}
	}
	addProtected := func(root maintenanceRoot) {
		if root.rootID == 0 {
			return
		}
		if _, ok := seen[root.rootID]; ok {
			return
		}
		seen[root.rootID] = struct{}{}
		roots = append(roots, root)
	}
	for _, rootID := range protectedRootIDs {
		addProtected(maintenanceRoot{kind: maintenanceRootUser, rootID: rootID})
	}
	var seenSystemRoots map[uint64]struct{}
	if len(protectedSystemRootIDs) > 1 {
		seenSystemRoots = make(map[uint64]struct{}, len(protectedSystemRootIDs))
	}
	for _, systemRootID := range protectedSystemRootIDs {
		if systemRootID == 0 || systemRootID == snap.state.SystemRootPageID {
			continue
		}
		if seenSystemRoots != nil {
			if _, ok := seenSystemRoots[systemRootID]; ok {
				continue
			}
			seenSystemRoots[systemRootID] = struct{}{}
		}
		protected, err := collectMaintenanceRootsForSystemRootWithContext(ctx, snap.idx.pager, &snap.reader, systemRootID)
		if err != nil {
			return nil, 0, 0, err
		}
		for _, root := range protected {
			addProtected(root)
		}
	}
	if projectValueLog && projectProtectedValueLog {
		// Protected roots are independently recovery-selectable, so value-log
		// projection must include them just like the snapshot's current roots.
		// Returning the pre-protection count would walk these roots only for leaf
		// generations and silently omit their ValuePtr references.
		return roots, len(roots), baseRootCount, nil
	}
	return roots, valueLogRootCount, baseRootCount, nil
}

// reachabilityExtraWorkerTokens bounds extra concurrent outer-leaf decode
// workers across all open DBs in the process so concurrent reachability scans
// cannot fan out to 8*N parallel zstd+AES-GCM decoders. Chunk 0 always runs on
// the caller goroutine without waiting for a token, preventing starvation and
// deadlock.
var reachabilityExtraWorkerTokens = make(chan struct{}, 1)

func acquireReachabilityExtraWorkers(want int) int {
	acquired := 0
	for acquired < want {
		select {
		case reachabilityExtraWorkerTokens <- struct{}{}:
			acquired++
		default:
			return acquired
		}
	}
	return acquired
}

func releaseReachabilityExtraWorkers(n int) {
	for i := 0; i < n; i++ {
		<-reachabilityExtraWorkerTokens
	}
}

func (db *DB) maintenanceReachabilityScan(ctx context.Context, snap *Snapshot, opts maintenanceReachabilityScanOptions) (result maintenanceReachabilityResult, scanErr error) {
	defer func() {
		if scanErr != nil {
			result.countRecords.close()
		}
	}()
	if snap == nil || snap.state == nil || snap.idx == nil || snap.idx.pager == nil {
		return result, fmt.Errorf("maintenance reachability: missing snapshot state")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if opts.SkipVerifiedRemoteOuterLeaves != nil &&
		(opts.Collectors != maintenanceReachabilityValueLogSegments ||
			opts.CountMetadata != nil ||
			opts.CollectGroupedFrameCounts) {
		return result, fmt.Errorf("maintenance reachability: SkipVerifiedRemoteOuterLeaves requires Collectors==ValueLogSegments without CountMetadata or grouped-frame counts")
	}
	shouldSkipRemoteOuterLeaf := func(ptr page.LeafLogPtr) bool {
		if !opts.SkipVerifiedRemoteOuterLeaves.matches(snap.state.ValueLogSet, ptr) {
			return false
		}
		result.skippedVerifiedRemoteOuterLeaves = true
		return true
	}
	collectRefs := opts.Collectors.has(maintenanceReachabilityValueLogRefCounts)
	collectSegments := opts.Collectors.has(maintenanceReachabilityValueLogSegments)
	collectLive := opts.Collectors.has(maintenanceReachabilityValueLogLiveBytes)
	collectLeafTotals := opts.Collectors.has(maintenanceReachabilityLeafGenerationTotals)
	collectLeafFiles := opts.Collectors.has(maintenanceReachabilityLeafFileIDs)
	collectLeaf := collectLeafTotals || collectLeafFiles
	collectValueLog := collectRefs || collectSegments || collectLive
	if collectRefs {
		if opts.CountMetadata == nil {
			result.valueLogRefCounts = make(map[uint32]uint64)
		} else {
			result.countRecords.metadata = opts.CountMetadata
		}
	}
	var valueLogRefSet u32SegmentSet
	defer valueLogRefSet.reset()
	var leafFileSet u32SegmentSet
	defer leafFileSet.reset()
	var baseLeafFileSet *ordinalset.Set
	defer func() {
		if baseLeafFileSet != nil {
			ordinalset.ReleaseSet(baseLeafFileSet)
		}
	}()
	var memoLeafFileSets []*ordinalset.Set
	defer func() {
		for _, s := range memoLeafFileSets {
			ordinalset.ReleaseSet(s)
		}
	}()
	if collectRefs || collectSegments {
		result.valueLogReferencedSegments = make(map[uint32]struct{})
	}
	if collectLive {
		result.valueLogLiveBytesBySegment = make(map[uint32]int64)
		result.valueLogLiveCopyBytesBySegment = make(map[uint32]int64)
	}
	if collectValueLog {
		result.valueLogReferencedSegmentsByRoot = make(map[uint64]map[uint32]struct{})
	}
	if collectLeafTotals {
		result.leafGenerationLive.Generations = make(map[uint64]leafGenerationLiveTotals)
	}
	if collectLeafFiles {
		result.leafFileIDs = make(map[uint32]struct{})
	}
	if opts.Collectors == 0 {
		return result, nil
	}

	// Global reference accumulation uses exactly one collector representation.
	// Per-page memo evidence remains transient and supplies multiplicity when an
	// ordinary root appears in more than one maintenance projection.
	var isExtraProtectedRoot bool
	addCount := func(fileID uint32, n uint64) error {
		if (!collectRefs && !collectSegments) || n == 0 {
			return nil
		}
		if collectRefs && (!opts.CountVisibleRootsOnly || !isExtraProtectedRoot) {
			if opts.CountMetadata == nil {
				cur := result.valueLogRefCounts[fileID]
				if n > ^uint64(0)-cur {
					return fmt.Errorf("maintenance ref count overflow: file %d", fileID)
				}
				result.valueLogRefCounts[fileID] = cur + n
			} else {
				if fileID == 0 || snap.state.ValueLogSet == nil {
					return fmt.Errorf("%w: counted value-log file %d absent from captured set", valuelog.ErrFileNotFound, fileID)
				}
				file := snap.state.ValueLogSet.Files[fileID]
				if file == nil || (file.File == nil && !file.IsRemote()) || file.IsZombie.Load() {
					return fmt.Errorf("%w: counted value-log file %d is unavailable in captured set", valuelog.ErrFileNotFound, fileID)
				}
				cur := result.countRecords.get(fileID)
				if n > ^uint64(0)-cur {
					return fmt.Errorf("maintenance ref count overflow: file %d", fileID)
				}
				if err := result.countRecords.set(fileID, cur+n); err != nil {
					return err
				}
			}
		}
		valueLogRefSet.add(fileID)
		return nil
	}
	var leafScan *leafGenerationScanContext
	var err error
	if collectLeafTotals {
		leafScan, err = db.newLeafGenerationScanContext(snap)
		if err != nil {
			return result, err
		}
	}
	var roots []maintenanceRoot
	valueLogRootCount := 0
	baseRootCount := 0
	if opts.ExplicitRootIDs != nil {
		seen := make(map[uint64]struct{}, len(opts.ExplicitRootIDs))
		for _, rootID := range opts.ExplicitRootIDs {
			if rootID == 0 {
				continue
			}
			if _, ok := seen[rootID]; ok {
				continue
			}
			seen[rootID] = struct{}{}
			roots = append(roots, maintenanceRoot{kind: maintenanceRootUser, rootID: rootID})
		}
		baseRootCount = len(roots)
		if collectValueLog {
			valueLogRootCount = len(roots)
		}
	} else if opts.PreDiscoveredVisibleRoots != nil {
		roots = opts.PreDiscoveredVisibleRoots
		baseRootCount = len(roots)
		if collectValueLog {
			valueLogRootCount = len(roots)
		}
	} else {
		var err error
		roots, valueLogRootCount, baseRootCount, err = maintenanceReachabilityRoots(
			ctx, snap, opts.ProtectedRootIDs, opts.ProtectedSystemRootIDs,
			collectValueLog, opts.ProjectProtectedValueLog,
		)
		if err != nil {
			return result, err
		}
	}
	result.counters.RootSets = uint64(len(roots))
	hasExtraProtectedRoots := opts.ExplicitRootIDs == nil && len(roots) > baseRootCount
	sharedSubtrees := hasExtraProtectedRoots ||
		(opts.ExplicitRootIDs != nil && len(roots) > 1)
	hasOuterLeafStorage := db.indexOuterLeavesInValueLog || snap.state.LeafGenerations != nil
	streamDirectWithShared := !opts.disableStreamDirect &&
		opts.ExplicitRootIDs == nil &&
		!opts.ProjectProtectedValueLog &&
		(hasOuterLeafStorage || !collectValueLog)
	directValueLogProjection := !opts.disableStreamDirect &&
		(valueLogRootCount == 1 ||
			(!sharedSubtrees && valueLogRootCount > 0) ||
			(streamDirectWithShared && valueLogRootCount > 0))

	type valueLogSegmentTally struct {
		references       uint64
		liveBytes        int64
		liveRecords      int64
		pointers         uint64
		maxGroupedOffset uint64
		hasGrouped       bool
	}
	type memoEntry struct {
		leafTotals        leafGenerationSubtreeStats
		children          []uint64
		valueLogTallies   map[uint32]valueLogSegmentTally
		groupedRecords    map[uint32][]uint64
		leafFileIDs       *ordinalset.Set
		valueLogComplete  bool
		leafFilesRecorded bool
	}

	var segmentTallies map[uint32]valueLogSegmentTally
	if collectLive {
		segmentTallies = make(map[uint32]valueLogSegmentTally)
	}
	var directGroupedRecordStarts map[uint32]map[uint64]struct{}
	var groupedRecordLengths map[uint32]map[uint64]int64
	if collectLive && !directValueLogProjection {
		groupedRecordLengths = make(map[uint32]map[uint64]int64)
	}
	verifyAlways := snap.idx.pager.VerifyOnRead()
	// Only enable the bounded per-page subtree cache path when the index fits
	// within the cache budget. On large indexes (PageCount > cache cap), the
	// 16k-entry cache has negligible hit rate and disabling streamDirect forces
	// single-threaded random-order leaf_vlog header reads instead of the
	// parallel sorted-batch streamDirect scanner.
	leafCacheEffective := !opts.DisableLeafSubtreeCache && snap.idx.pager.PageCount() <= leafSubtreeCachePagerLimit()
	leafCacheOnly := collectLeafTotals && !collectLeafFiles && !collectValueLog && leafCacheEffective && !verifyAlways
	// Stream outer leaves in bounded parallel sorted batches whenever we are not
	// relying on per-page subtree caching and do not need ProjectProtectedValueLog
	// or ExplicitRootIDs multi-root memoization. When distinct extra protected
	// roots exist without ProjectProtectedValueLog:
	// - Base roots (i < baseRootCount) walk without skipping visitedPages so
	//   value-log ref counts, live bytes, per-root segment maps, and
	//   rootUsesAllOuterLeafRefs match memoized projection even when
	//   baseRootCount > 2 (collections / overlay roots sharing subtrees).
	// - Extra protected roots (i >= baseRootCount) skip pages already in
	//   visitedPages (counting MemoHits) and never project value-log pointers.
	// - When collectLeafTotals is enabled with extra protected roots, an
	//   index-only DAG multiplicity pass (computeProtectedLeafMult, zero
	//   leaf_vlog/value_vlog I/O) weights each unique leaf-parent page so
	//   leafGenerationLive matches the memoized scanner byte-for-byte without
	//   retaining O(internal_pages) memo maps or falling back to single-threaded
	//   random-order scanLeafGenerationPtrTotals.
	streamDirect := !opts.disableStreamDirect &&
		!leafCacheOnly &&
		!(opts.ExcludePrimaryLeafFileIDs && collectLeafFiles) &&
		(!collectValueLog || directValueLogProjection) &&
		(!sharedSubtrees || streamDirectWithShared)
	var visitedPages map[uint64]struct{}
	var protLeafMult map[uint64]uint32
	var protMultApplied map[uint64]struct{}
	if streamDirect {
		result.rootUsesAllOuterLeafRefs = make(map[uint64]bool, baseRootCount)
		if sharedSubtrees {
			visitedPages = make(map[uint64]struct{}, 64)
			if leafScan != nil {
				var multPages, multBytes uint64
				var multErr error
				protLeafMult, multPages, multBytes, multErr = computeProtectedLeafMult(ctx, snap, roots[baseRootCount:], verifyAlways)
				if multErr != nil {
					return result, multErr
				}
				result.counters.PagesVisited += multPages
				result.counters.PhysicalBytesRead += multBytes
				if len(protLeafMult) > 0 {
					protMultApplied = make(map[uint64]struct{})
				}
			}
		}
	}
	var activeRootHasLeafRef bool
	var activeRootHasNonLeafRef bool
	var activeRootSkippedShared bool
	useMemo := !streamDirect && (collectValueLog || (opts.ExcludePrimaryLeafFileIDs && collectLeafFiles))
	var memo map[uint64]memoEntry
	var leafMemo map[uint64]leafGenerationSubtreeStats
	if useMemo {
		memo = make(map[uint64]memoEntry, 64)
	} else if !streamDirect {
		leafMemo = make(map[uint64]leafGenerationSubtreeStats, 64)
	}
	// Batch up to maxReachabilityPendingOuterLeaves (1<<17 = 131,072 leaves =
	// 4 MiB, lazily grown via append) before sorting by physical (FileID,
	// Offset, SubIndex) order. Staying at <= 1<<17 ensures Go's 1.25x slice
	// growth (~164K cap = ~5.0 MiB) never exceeds maxPooledReachabilitySliceCap
	// (1<<18 = 262,144) so reachabilityPendingOuterLeafPool retains the buffer
	// across scans while preserving high sequential ReadAheadWindow density.
	const maxPendingOuterLeaves = maxReachabilityPendingOuterLeaves
	childStacks := make([][]uint64, 0, 8)
	var inlineLeafCursor leafFrameInlineCursor
	var pendingOuterLeavesBuf *[]pendingOuterLeaf
	var pendingOuterLeaves []pendingOuterLeaf
	var workerPtrBufs []*[]scannedPtr
	defer func() {
		if pendingOuterLeavesBuf != nil {
			*pendingOuterLeavesBuf = pendingOuterLeaves
			releaseReachabilityPendingOuterLeaves(pendingOuterLeavesBuf)
			pendingOuterLeavesBuf = nil
			pendingOuterLeaves = nil
		}
		for i, bp := range workerPtrBufs {
			if bp != nil {
				workerPtrBufs[i] = nil
				releaseReachabilityScannedPtrBuf(bp)
			}
		}
	}()
	appendPendingOuterLeaf := func(item pendingOuterLeaf) {
		if pendingOuterLeavesBuf == nil {
			pendingOuterLeavesBuf = acquireReachabilityPendingOuterLeaves()
			pendingOuterLeaves = (*pendingOuterLeavesBuf)[:0]
		}
		pendingOuterLeaves = append(pendingOuterLeaves, item)
	}
	var flushPendingOuterLeaves func(runValueLog bool) error
	var activeRootSet u32SegmentSet
	defer activeRootSet.reset()
	recordActiveRootSegment := func(fileID uint32) {
		activeRootSet.add(fileID)
	}
	collectDirectGroupedFrames := directValueLogProjection && collectLive && opts.CollectGroupedFrameCounts
	maxDirectGroupedFrames := opts.maxDirectGroupedFrames
	if maxDirectGroupedFrames <= 0 {
		maxDirectGroupedFrames = valueLogSegmentLedgerMaxGroupedFrames
	}
	maxDirectGroupedFrameLiveRefs := opts.maxDirectGroupedFrameLiveRefs
	if maxDirectGroupedFrameLiveRefs == 0 {
		maxDirectGroupedFrameLiveRefs = math.MaxUint32
	}
	var directGroupedFrames map[uint32]map[uint64]valueLogGroupedFrameLive
	var directGroupedFramesTotal int
	directGroupedFramesOverflow := false
	publishedDirectGroupedFrames := false
	var acquiredGroupedFrameMaps []pooledGroupedFrameMap
	var acquiredGroupedStartMaps []pooledGroupedStartMap
	defer func() {
		for i := range acquiredGroupedStartMaps {
			reachabilityGroupedStartMapPool.put(acquiredGroupedStartMaps[i])
			acquiredGroupedStartMaps[i] = pooledGroupedStartMap{}
		}
		if !publishedDirectGroupedFrames {
			for i := range acquiredGroupedFrameMaps {
				reachabilityGroupedFrameMapPool.put(acquiredGroupedFrameMaps[i])
				acquiredGroupedFrameMaps[i] = pooledGroupedFrameMap{}
			}
		}
	}()
	recordDirectValueLogPtr := func(ptr page.ValuePtr) error {
		recordActiveRootSegment(ptr.FileID)
		result.counters.PointerProjections++
		if err := addCount(ptr.FileID, 1); err != nil {
			return err
		}
		if !collectLive {
			return nil
		}
		tally := segmentTallies[ptr.FileID]
		if ptr.Offset > tally.maxGroupedOffset {
			tally.maxGroupedOffset = ptr.Offset
		}
		isGrouped := page.ValuePtrIsGrouped(ptr)
		useGroupedFramesMap := false
		if isGrouped {
			tally.hasGrouped = true
			if ptr.Offset < 4 {
				return fmt.Errorf("maintenance reachability: invalid grouped pointer offset %d", ptr.Offset)
			}
			if collectDirectGroupedFrames && isOrdinaryValueLogFileID(ptr.FileID) {
				if seg := directGroupedFrames[ptr.FileID]; seg != nil {
					if fr, ok := seg[ptr.Offset]; ok {
						result.counters.GroupedRecordDedupeHits++
						if !directGroupedFramesOverflow {
							if fr.liveRefs >= maxDirectGroupedFrameLiveRefs {
								directGroupedFramesOverflow = true
							} else {
								fr.liveRefs++
								seg[ptr.Offset] = fr
							}
						}
						segmentTallies[ptr.FileID] = tally
						return nil
					}
				}
				if directGroupedFramesOverflow {
					start := ptr.Offset - 4
					if starts := directGroupedRecordStarts[ptr.FileID]; starts != nil {
						if _, ok := starts[start]; ok {
							result.counters.GroupedRecordDedupeHits++
							segmentTallies[ptr.FileID] = tally
							return nil
						}
					}
				} else {
					useGroupedFramesMap = true
				}
			} else {
				start := ptr.Offset - 4
				if starts := directGroupedRecordStarts[ptr.FileID]; starts != nil {
					if _, ok := starts[start]; ok {
						result.counters.GroupedRecordDedupeHits++
						segmentTallies[ptr.FileID] = tally
						return nil
					}
				}
			}
		}
		result.recordLengthLookups++
		hint := page.ValuePtrRecordLength(ptr)
		recordLen, err := db.valueLogRecordLengthForRewriteInSet(ptr, snap.state.ValueLogSet)
		if err != nil {
			return err
		}
		if hint == 0 {
			result.counters.PhysicalBytesRead += valuelog.HeaderSize
		}
		if isGrouped {
			if useGroupedFramesMap && directGroupedFramesTotal < maxDirectGroupedFrames {
				if directGroupedFrames == nil {
					directGroupedFrames = make(map[uint32]map[uint64]valueLogGroupedFrameLive, 4)
				}
				seg := directGroupedFrames[ptr.FileID]
				if seg == nil {
					entry := reachabilityGroupedFrameMapPool.get()
					acquiredGroupedFrameMaps = append(acquiredGroupedFrameMaps, entry)
					seg = entry.m
					directGroupedFrames[ptr.FileID] = seg
				}
				seg[ptr.Offset] = valueLogGroupedFrameLive{liveRefs: 1, recordLen: recordLen}
				directGroupedFramesTotal++
			} else {
				if useGroupedFramesMap {
					directGroupedFramesOverflow = true
				}
				if directGroupedRecordStarts == nil {
					directGroupedRecordStarts = make(map[uint32]map[uint64]struct{}, 4)
				}
				starts := directGroupedRecordStarts[ptr.FileID]
				if starts == nil {
					entry := reachabilityGroupedStartMapPool.get()
					acquiredGroupedStartMaps = append(acquiredGroupedStartMaps, entry)
					starts = entry.m
					directGroupedRecordStarts[ptr.FileID] = starts
				}
				starts[ptr.Offset-4] = struct{}{}
			}
		}
		// Pointer lengths begin after the CRC; file sizes include it.
		tally.liveBytes += int64(recordLen) + 4
		tally.liveRecords++
		segmentTallies[ptr.FileID] = tally
		return nil
	}

	scanLeafValues := func(n node.Node, entry *memoEntry, isOuterLeaf bool) error {
		count := n.Count()
		result.recordsScanned += int64(count)
		return n.ForEachLeafValuePtr(func(ptr page.ValuePtr) error {
			if !page.IsValueLogFileID(ptr.FileID) {
				return nil
			}
			result.valuePointerRecords++
			if isOuterLeaf {
				result.nestedValuePointers++
			}
			if directValueLogProjection {
				return recordDirectValueLogPtr(ptr)
			}

			if entry.valueLogTallies == nil {
				entry.valueLogTallies = make(map[uint32]valueLogSegmentTally)
			}
			tally := entry.valueLogTallies[ptr.FileID]
			tally.pointers++
			if collectRefs || collectSegments {
				tally.references++
			}
			if collectLive {
				if ptr.Offset > tally.maxGroupedOffset {
					tally.maxGroupedOffset = ptr.Offset
				}
				if page.ValuePtrIsGrouped(ptr) {
					tally.hasGrouped = true
					if ptr.Offset < 4 {
						return fmt.Errorf("maintenance reachability: invalid grouped pointer offset %d", ptr.Offset)
					}
					lengths := groupedRecordLengths[ptr.FileID]
					if lengths == nil {
						lengths = make(map[uint64]int64)
						groupedRecordLengths[ptr.FileID] = lengths
					}
					start := ptr.Offset - 4
					recordLen, ok := lengths[start]
					if !ok {
						result.recordLengthLookups++
						hint := page.ValuePtrRecordLength(ptr)
						length, err := db.valueLogRecordLengthForRewriteInSet(ptr, snap.state.ValueLogSet)
						if err != nil {
							return err
						}
						if hint == 0 {
							result.counters.PhysicalBytesRead += valuelog.HeaderSize
						}
						// Cache the physical span so projection counts the CRC once,
						// together with the rest of each deduplicated grouped record.
						recordLen = int64(length) + 4
						lengths[start] = recordLen
					} else if recordLen < 0 {
						recordLen = -recordLen
					}
					if entry.groupedRecords == nil {
						entry.groupedRecords = make(map[uint32][]uint64)
					}
					entry.groupedRecords[ptr.FileID] = append(entry.groupedRecords[ptr.FileID], start)
					entry.valueLogTallies[ptr.FileID] = tally
					return nil
				}
				result.recordLengthLookups++
				hint := page.ValuePtrRecordLength(ptr)
				recordLen, err := db.valueLogRecordLengthForRewriteInSet(ptr, snap.state.ValueLogSet)
				if err != nil {
					return err
				}
				if hint == 0 {
					result.counters.PhysicalBytesRead += valuelog.HeaderSize
				}
				tally.liveBytes += int64(recordLen) + 4
				tally.liveRecords++
			}
			entry.valueLogTallies[ptr.FileID] = tally
			return nil
		})
	}

	var recordMemoLeafFiles func(uint64) error
	recordMemoLeafFiles = func(pageID uint64) error {
		entry, ok := memo[pageID]
		if !ok || entry.leafFilesRecorded {
			return nil
		}
		if entry.leafFileIDs != nil && !entry.leafFileIDs.IsEmpty() {
			entry.leafFileIDs.ForEach(func(v uint64) bool {
				leafFileSet.add(uint32(v))
				return true
			})
		}
		entry.leafFilesRecorded = true
		memo[pageID] = entry
		for _, childID := range entry.children {
			if err := recordMemoLeafFiles(childID); err != nil {
				return err
			}
		}
		return nil
	}

	_, hasDeadline := ctx.Deadline()
	resumeActive := opts.resumeSession != nil && (opts.resumePageBudget > 0 || hasDeadline) && opts.resumeSession.prepareForIndexGen(db, snap.idx, verifyAlways)
	var (
		scanReuseEpoch  uint64
		scanManifestRev uint64
	)
	if resumeActive {
		scanReuseEpoch = opts.resumeSession.beginScan()
		defer opts.resumeSession.endScan()
		if snap.state != nil && snap.state.LeafGenerations != nil && snap.state.LeafGenerations.sourceManifest != nil {
			scanManifestRev = snap.state.LeafGenerations.sourceManifest.ManifestRevision
		}
	}
	resumeGC := resumeActive && collectLeafFiles && !collectValueLog && !collectLeafTotals && !opts.ExcludePrimaryLeafFileIDs
	resumePlan := resumeActive && collectLeafTotals && !collectLeafFiles && !collectValueLog && !streamDirect
	var resumeFileIDStacks [maxLeafGenerationResumeDepth + 1][]uint32
	var resumeIncomplete [maxLeafGenerationResumeDepth + 1]bool
	var resumeWalked *[maxLeafGenerationResumeDepth + 1]leafGenerationPageFilter
	if resumeGC || resumePlan {
		resumeWalked = new([maxLeafGenerationResumeDepth + 1]leafGenerationPageFilter)
	}
	saveResumeGC := func(pageID uint64, depth int) {
		if !resumeGC || depth > maxLeafGenerationResumeDepth {
			return
		}
		if !resumeIncomplete[depth] {
			ids := resumeFileIDStacks[depth]
			if len(ids) > 1 {
				slices.Sort(ids)
				ids = slices.Compact(ids)
			}
			if opts.resumeSession.storeGCForScan(snap.idx, pageID, depth, ids, scanReuseEpoch, &resumeWalked[depth]) {
				result.resumeStored++
			}
			if depth > 0 {
				resumeFileIDStacks[depth-1] = append(resumeFileIDStacks[depth-1], ids...)
				resumeWalked[depth-1].merge(&resumeWalked[depth])
			}
			resumeFileIDStacks[depth] = ids[:0]
		} else if depth > 0 {
			resumeIncomplete[depth-1] = true
		}
	}
	var walk func(uint64, int, bool, bool) (leafGenerationSubtreeStats, error)
	walk = func(pageID uint64, depth int, valueLogProjection, recordLeafFiles bool) (leafGenerationSubtreeStats, error) {
		if visitedPages != nil {
			if isExtraProtectedRoot || (!collectValueLog && leafScan == nil) {
				if _, seen := visitedPages[pageID]; seen {
					if resumeGC && depth > 0 {
						resumeIncomplete[min(depth-1, maxLeafGenerationResumeDepth)] = true
					}
					result.counters.MemoHits++
					activeRootSkippedShared = true
					return nil, nil
				}
			}
			visitedPages[pageID] = struct{}{}
		}
		if resumeGC {
			if ids, ok := opts.resumeSession.loadGC(snap.idx, pageID); ok {
				for _, id := range ids {
					leafFileSet.add(id)
				}
				if depth > 0 {
					parentIdx := min(depth-1, maxLeafGenerationResumeDepth)
					resumeFileIDStacks[parentIdx] = append(resumeFileIDStacks[parentIdx], ids...)
					resumeWalked[parentIdx].add(pageID)
				}
				result.counters.MemoHits++
				result.resumeHits++
				return nil, nil
			}
		}
		if !streamDirect {
			if useMemo {
				if entry, ok := memo[pageID]; ok {
					if valueLogProjection && !entry.valueLogComplete {
						return nil, fmt.Errorf("maintenance reachability: value-log projection reached protected-only memo page %d", pageID)
					}
					if recordLeafFiles && !entry.leafFilesRecorded {
						if err := recordMemoLeafFiles(pageID); err != nil {
							return nil, err
						}
					}
					if resumeGC && depth > 0 {
						resumeIncomplete[min(depth-1, maxLeafGenerationResumeDepth)] = true
					}
					result.counters.MemoHits++
					return entry.leafTotals, nil
				}
			} else if stats, ok := leafMemo[pageID]; ok {
				if resumeGC && depth > 0 {
					// leafMemo does not carry raw fileIDs; mark ancestors
					// incomplete so GC never caches a truncated subtree list
					// when an uncached shared child is skipped.
					resumeIncomplete[min(depth-1, maxLeafGenerationResumeDepth)] = true
				}
				result.counters.MemoHits++
				return stats, nil
			}
			if resumePlan {
				if stats, ok := opts.resumeSession.loadPlanForRev(snap.idx, pageID, true, scanManifestRev); ok {
					if depth > 0 {
						resumeWalked[min(depth-1, maxLeafGenerationResumeDepth)].add(pageID)
					}
					result.counters.MemoHits++
					result.resumeHits++
					leafMemo[pageID] = stats
					return stats, nil
				}
			}
			if leafCacheOnly && !resumePlan {
				if stats, ok := db.loadLeafGenerationSubtreeStats(pageID); ok {
					result.leafGenerationLive.usedSubtreeCache = true
					result.counters.MemoHits++
					leafMemo[pageID] = stats
					return stats, nil
				}
			}
		}
		if err := ctx.Err(); err != nil {
			if resumeActive || opts.resumePageBudget > 0 {
				return nil, makeLeafGenerationScanBudgetError(result.resumeStored, result.resumeHits, opts.resumePageBudget, err)
			}
			return nil, err
		}
		if opts.resumePageBudget > 0 && result.counters.PagesVisited >= uint64(opts.resumePageBudget) {
			return nil, makeLeafGenerationScanBudgetError(result.resumeStored, result.resumeHits, opts.resumePageBudget, nil)
		}
		if resumeGC && depth <= maxLeafGenerationResumeDepth {
			resumeFileIDStacks[depth] = resumeFileIDStacks[depth][:0]
			resumeIncomplete[depth] = false
		}
		if resumePlan && depth <= maxLeafGenerationResumeDepth {
			resumeIncomplete[depth] = false
		}
		if resumeWalked != nil {
			if depth <= maxLeafGenerationResumeDepth {
				resumeWalked[depth].clear()
				resumeWalked[depth].add(pageID)
			} else {
				resumeWalked[maxLeafGenerationResumeDepth].add(pageID)
			}
		}
		if collectLeaf {
			runLeafGenerationSubtreeCacheMissHook(pageID)
		}
		data, err := snap.idx.pager.Get(pageID)
		if err != nil {
			return nil, err
		}
		result.counters.PagesVisited++
		result.counters.PhysicalBytesRead += uint64(len(data))
		n := node.NewNodeView(data)
		if verifyAlways || !snap.idx.pager.IsVerified(pageID) {
			if !n.VerifyChecksum() {
				return nil, fmt.Errorf("maintenance reachability: checksum mismatch on page %d", pageID)
			}
			if !verifyAlways {
				snap.idx.pager.MarkVerified(pageID)
			}
		}

		entry := memoEntry{valueLogComplete: valueLogProjection, leafFilesRecorded: recordLeafFiles}
		var entryLeafFiles u32SegmentSet
		var hasEntryLeafFiles bool
		defer entryLeafFiles.reset()
		switch n.Type() {
		case page.PageTypePrimaryDirectory:
			if streamDirect {
				activeRootHasNonLeafRef = true
			}
			directory, err := node.DecodePrimaryDirectory(data)
			if err != nil {
				return nil, err
			}
			base, _ := directory.Base()
			baseImage, err := snap.idx.pager.Get(base.Ref.Page)
			if err != nil {
				return nil, err
			}
			if !node.VerifyPrimaryOperand(base, baseImage) {
				return nil, fmt.Errorf("maintenance primary %d base %d: %w", pageID, base.Ref.Page, node.ErrPrimaryDirectory)
			}
			entry.children = append(entry.children, base.Ref.Page)
			for i := 0; i < directory.Count(); i++ {
				component, _ := directory.Entry(i)
				if component.InlineAbsence() {
					continue
				}
				if component.Operand.Ref.Kind != page.ChildRefPage {
					return nil, node.ErrPrimaryDirectory
				}
				image, err := snap.idx.pager.Get(component.Operand.Ref.Page)
				if err != nil {
					return nil, err
				}
				result.counters.PagesVisited++
				result.counters.PhysicalBytesRead += uint64(len(image))
				if err = node.ValidatePrimaryComponent(component, image); err != nil {
					return nil, fmt.Errorf("maintenance primary %d component %d key %q: %w", pageID, component.Operand.Ref.Page, component.Key, err)
				}
				entry.children = append(entry.children, component.Operand.Ref.Page)
			}
			result.counters.PagesVisited++
			result.counters.PhysicalBytesRead += uint64(len(baseImage))
			for _, child := range entry.children {
				totals, err := walk(child, depth+1, valueLogProjection, recordLeafFiles)
				if err != nil {
					return nil, err
				}
				entry.leafTotals = mergeLeafGenerationTotals(entry.leafTotals, totals)
			}
		case page.PageTypeLeaf:
			if streamDirect {
				activeRootHasNonLeafRef = true
			}
			if valueLogProjection {
				if err := scanLeafValues(n, &entry, false); err != nil {
					return nil, err
				}
			}
		case page.PageTypeInternal:
			for len(childStacks) <= depth {
				childStacks = append(childStacks, nil)
			}
			children := childStacks[depth][:0]
			var leafWeight uint32
			if streamDirect && protLeafMult != nil {
				if isExtraProtectedRoot {
					leafWeight = protLeafMult[pageID]
				} else if pm := protLeafMult[pageID]; pm > 0 {
					if _, applied := protMultApplied[pageID]; !applied {
						protMultApplied[pageID] = struct{}{}
						if pm > math.MaxUint32-1 {
							return nil, fmt.Errorf("maintenance reachability: protected root multiplicity overflow on page %d", pageID)
						}
						leafWeight = 1 + pm
					}
				}
			}
			var err error
			if collectLeafFiles && !collectLeafTotals && !valueLogProjection && !verifyAlways && n.InternalLeafLogRefsEnabled() && !n.HasInternalTwigMeta() {
				err = n.ForEachInternalLeafLogFileID(func(fileID uint32) error {
					if streamDirect {
						activeRootHasLeafRef = true
					}
					if fileID != 0 {
						if recordLeafFiles {
							leafFileSet.add(fileID)
							if resumeGC {
								idx := min(depth, maxLeafGenerationResumeDepth)
								resumeFileIDStacks[idx] = append(resumeFileIDStacks[idx], fileID)
							}
						} else if opts.ExcludePrimaryLeafFileIDs && useMemo {
							entryLeafFiles.add(fileID)
							hasEntryLeafFiles = true
						}
					}
					return nil
				})
			} else {
				err = n.WalkInternalChildrenBatch(&children, func(ptrs []page.LeafLogPtr) error {
					if streamDirect && len(ptrs) > 0 {
						activeRootHasLeafRef = true
					}
					for i := range ptrs {
						ptr := ptrs[i]
						if collectLeafFiles && ptr.FileID != 0 {
							if recordLeafFiles {
								leafFileSet.add(ptr.FileID)
								if resumeGC {
									idx := min(depth, maxLeafGenerationResumeDepth)
									resumeFileIDStacks[idx] = append(resumeFileIDStacks[idx], ptr.FileID)
								}
							} else if opts.ExcludePrimaryLeafFileIDs && useMemo {
								entryLeafFiles.add(ptr.FileID)
								hasEntryLeafFiles = true
							}
						}
						if streamDirect {
							needValueLog := valueLogProjection && !ptr.HasKnownNoValuePtrs() && !shouldSkipRemoteOuterLeaf(ptr)
							needLeafTotals := false
							if leafScan != nil {
								if !verifyAlways {
									genID, liveBytes, resolved, resolveErr := db.resolveLeafPtrTotalsInline(ctx, leafScan, &inlineLeafCursor, ptr)
									if resolveErr != nil {
										return resolveErr
									}
									if resolved {
										result.leafFrameProjections++
										w := int64(1)
										if leafWeight > 0 {
											w = int64(leafWeight)
										}
										totals := result.leafGenerationLive.Generations[genID]
										totals.LivePages += int(w)
										totals.LiveBytes += int64(liveBytes) * w
										result.leafGenerationLive.Generations[genID] = totals
									} else {
										needLeafTotals = true
									}
								} else {
									needLeafTotals = true
								}
							}
							if needValueLog || needLeafTotals {
								appendPendingOuterLeaf(makePendingOuterLeafWithTotals(pageID, ptr, leafWeight, needLeafTotals))
								if len(pendingOuterLeaves) >= maxPendingOuterLeaves {
									if flushErr := flushPendingOuterLeaves(valueLogProjection); flushErr != nil {
										return flushErr
									}
								}
							}
							continue
						}
						if leafScan != nil {
							result.leafFrameProjections++
							var visitErr error
							entry.leafTotals, visitErr = db.scanLeafGenerationPtrTotalsWithContext(ctx, leafScan, entry.leafTotals, ptr, verifyAlways)
							if visitErr != nil {
								return visitErr
							}
						}
						if valueLogProjection && !ptr.HasKnownNoValuePtrs() && !shouldSkipRemoteOuterLeaf(ptr) {
							appendPendingOuterLeaf(makePendingOuterLeaf(pageID, ptr, 0))
						}
					}
					return nil
				})
			}
			if err != nil {
				return nil, err
			}
			if streamDirect {
				if len(children) > 1 {
					slices.Sort(children)
				}
				childStacks[depth] = children
				for i := 0; i < len(children); i++ {
					if _, err := walk(children[i], depth+1, valueLogProjection, recordLeafFiles); err != nil {
						childStacks[depth] = children[:0]
						return nil, err
					}
				}
				childStacks[depth] = children[:0]
			} else {
				if len(children) > 1 {
					slices.Sort(children)
				}
				entry.children = append(entry.children, children...)
				childStacks[depth] = children[:0]
				for _, childID := range entry.children {
					childTotals, err := walk(childID, depth+1, valueLogProjection, recordLeafFiles)
					if err != nil {
						return nil, err
					}
					entry.leafTotals = mergeLeafGenerationTotals(entry.leafTotals, childTotals)
				}
			}
		default:
			return nil, fmt.Errorf("maintenance reachability: invalid page type %d on page %d", n.Type(), pageID)
		}
		if streamDirect {
			saveResumeGC(pageID, depth)
			return nil, nil
		}
		if useMemo {
			if hasEntryLeafFiles {
				taken, takeErr := entryLeafFiles.takeSet()
				if takeErr != nil {
					return nil, takeErr
				}
				if taken != nil {
					memoLeafFileSets = append(memoLeafFileSets, taken)
				}
				entry.leafFileIDs = taken
			}
			memo[pageID] = entry
		} else {
			leafMemo[pageID] = entry.leafTotals
		}
		saveResumeGC(pageID, depth)
		if resumePlan && depth <= maxLeafGenerationResumeDepth {
			if !resumeIncomplete[depth] {
				if opts.resumeSession.storePlanForScanAndRev(snap.idx, pageID, depth, entry.leafTotals, scanReuseEpoch, &resumeWalked[depth], true, scanManifestRev) {
					result.resumeStored++
				}
			}
			if depth > 0 {
				resumeWalked[depth-1].merge(&resumeWalked[depth])
			}
		}
		if collectLeafTotals && leafCacheEffective && !verifyAlways && !resumePlan {
			db.storeLeafGenerationSubtreeStats(pageID, entry.leafTotals)
		}
		return entry.leafTotals, nil
	}

	var projectValueLog func(uint64) error
	projectValueLog = func(pageID uint64) error {
		entry, ok := memo[pageID]
		if !ok || !entry.valueLogComplete {
			return fmt.Errorf("maintenance reachability: missing value-log projection for page %d", pageID)
		}
		for fileID, local := range entry.valueLogTallies {
			if local.pointers > 0 || local.references > 0 || local.liveBytes > 0 {
				recordActiveRootSegment(fileID)
			}
			tally := segmentTallies[fileID]
			if err := addCount(fileID, local.references); err != nil {
				return err
			}
			if collectLive {
				tally.liveBytes += local.liveBytes
				tally.liveRecords += local.liveRecords
				tally.pointers += local.pointers
				tally.hasGrouped = tally.hasGrouped || local.hasGrouped
				if local.maxGroupedOffset > tally.maxGroupedOffset {
					tally.maxGroupedOffset = local.maxGroupedOffset
				}
				segmentTallies[fileID] = tally
			}
			result.counters.PointerProjections += local.pointers
		}
		if collectLive {
			for fileID, starts := range entry.groupedRecords {
				lengths := groupedRecordLengths[fileID]
				for _, start := range starts {
					recordLen, ok := lengths[start]
					if !ok || recordLen == 0 {
						return fmt.Errorf("maintenance reachability: missing grouped record length for file=%d start=%d", fileID, start)
					}
					if recordLen < 0 {
						result.counters.GroupedRecordDedupeHits++
						continue
					}
					lengths[start] = -recordLen
					tally := segmentTallies[fileID]
					tally.liveBytes += recordLen
					tally.liveRecords++
					segmentTallies[fileID] = tally
				}
			}
		}
		for _, childID := range entry.children {
			if err := projectValueLog(childID); err != nil {
				return err
			}
		}
		return nil
	}

	flushPendingOuterLeaves = func(runValueLog bool) error {
		if len(pendingOuterLeaves) == 0 {
			return nil
		}
		defer func() { pendingOuterLeaves = pendingOuterLeaves[:0] }()
		// Sort pending outer leaves in physical (FileID, Offset, SubIndex) order
		// so sequential ReadAheadWindow I/O and grouped-frame batch decoding
		// read, decrypt, and decompress each leaf_vlog frame at most once.
		if len(pendingOuterLeaves) > 1 {
			slices.SortFunc(pendingOuterLeaves, func(a, b pendingOuterLeaf) int {
				if a.fileID != b.fileID {
					return cmp.Compare(a.fileID, b.fileID)
				}
				if a.offset != b.offset {
					return cmp.Compare(a.offset, b.offset)
				}
				if a.groupedSubIndex() != b.groupedSubIndex() {
					return cmp.Compare(a.groupedSubIndex(), b.groupedSubIndex())
				}
				return cmp.Compare(a.pageID, b.pageID)
			})
		}

		computeLeafTotals := streamDirect && leafScan != nil
		if !computeLeafTotals && !runValueLog {
			return nil
		}

		// Process sorted pendingOuterLeaves in bounded waves (aligned on
		// (FileID, Offset) frame boundaries) so worker scannedPtr buffers stay
		// strictly bounded within maxPooledReachabilitySliceCap (1<<18) even on
		// roots with tens of millions of pointers. When runValueLog is false
		// (leaf-totals-only scan), workers accumulate zero value pointers so a
		// single parallel fan-out processes all leaves; directRefCountsOnly also
		// skips workerPtrBufs and keeps maxReachabilityWaveLeaves.
		const maxWaveLeaves = maxReachabilityWaveLeaves
		type chunkRange struct{ start, end int }
		type workerResult struct {
			err                  error
			outerLeafRecords     int64
			outerLeafBytes       int64
			recordsScanned       int64
			physicalBytesRead    uint64
			leafFrameProjections uint64
			leafTotals           leafGenerationSubtreeStats
			ptrs                 *[]scannedPtr
			pointerCount         uint64
			fileRefCounts        map[uint32]uint64
		}
		directRefCountsOnly := directValueLogProjection && !collectLive
		readChecksum := snap.reader.ReadChecksumEnabled()
		maxWorkers := runtime.GOMAXPROCS(0)
		maxCap := cap(reachabilityExtraWorkerTokens) + 1
		if maxWorkers > maxCap {
			maxWorkers = maxCap
		}
		if maxWorkers < 1 {
			maxWorkers = 1
		}

		processRange := func(r chunkRange, ptrBuf *[]scannedPtr, fileRefBuf map[uint32]uint64) workerResult {
			wr := workerResult{
				ptrs:          ptrBuf,
				fileRefCounts: fileRefBuf,
			}
			var lastRefFileID uint32
			var lastRefCount uint64
			flushLastRefCount := func() {
				if lastRefCount == 0 {
					return
				}
				if wr.fileRefCounts == nil {
					wr.fileRefCounts = make(map[uint32]uint64, 8)
				}
				wr.fileRefCounts[lastRefFileID] += lastRefCount
				lastRefCount = 0
			}
			recordScannedPtr := func(pageID uint64, ptr page.ValuePtr) {
				if !runValueLog || !page.IsValueLogFileID(ptr.FileID) {
					return
				}
				if directRefCountsOnly {
					wr.pointerCount++
					if lastRefCount > 0 && ptr.FileID == lastRefFileID {
						lastRefCount++
						return
					}
					flushLastRefCount()
					lastRefFileID = ptr.FileID
					lastRefCount = 1
					return
				}
				if wr.ptrs == nil {
					wr.ptrs = acquireReachabilityScannedPtrBuf(r.end - r.start)
				}
				*wr.ptrs = append(*wr.ptrs, scannedPtr{pageID: pageID, ptr: ptr})
			}
			ws := acquireReachabilityOuterLeafWorkerScratch()
			defer releaseReachabilityOuterLeafWorkerScratch(ws)

			var win *valuelog.ReadAheadWindow
			ensureWin := func() *valuelog.ReadAheadWindow {
				if win == nil {
					win = acquireLeafBatchReadAheadWindow()
				}
				return win
			}
			defer func() {
				if win != nil {
					releaseLeafBatchReadAheadWindow(win)
				}
			}()
			summaryVSet, _ := snap.reader.vlogs.(*valuelog.Set)
			var (
				seqReader     *valuelog.SequentialReader
				seqReaderInit bool
			)
			ensureSeqReader := func() *valuelog.SequentialReader {
				if !seqReaderInit {
					seqReaderInit = true
					if summaryVSet != nil {
						ws.seqReader.Reset(summaryVSet)
						seqReader = &ws.seqReader
					}
				}
				return seqReader
			}
			defer func() {
				if seqReader != nil {
					seqReader.Close()
				}
			}()
			var (
				lastFileID    uint32
				lastFileValid bool
				lastFileState leafGenerationScanFileState
			)
			resolveWorkerFileState := func(fileID uint32) (*leafGenerationScanFileState, error) {
				if lastFileValid && lastFileID == fileID {
					return &lastFileState, nil
				}
				src, ok := leafScan.fileStateByID[fileID]
				if !ok || src == nil {
					return nil, fmt.Errorf("leaf generation plan: missing generation for leaf file %d", fileID)
				}
				if src.source == nil {
					return nil, fmt.Errorf("leaf generation plan: no retained leaf file %d: %w", fileID, valuelog.ErrFileNotFound)
				}
				lastFileID = fileID
				lastFileState = *src // value copy so sealedExtent cache is worker-private
				lastFileValid = true
				return &lastFileState, nil
			}
			accumulateLeafRun := func(j, runEnd int, runNeedValueLog bool) error {
				firstIdx := -1
				for idx := j; idx < runEnd; idx++ {
					if pendingOuterLeaves[idx].needLeafTotals {
						firstIdx = idx
						break
					}
				}
				if firstIdx < 0 {
					return nil
				}
				first := pendingOuterLeaves[firstIdx]
				firstPtr := first.ptr()
				fileState, err := resolveWorkerFileState(firstPtr.FileID)
				if err != nil {
					return err
				}
				if firstPtr.Offset < 4 || firstPtr.Offset > math.MaxInt64 {
					return valuelog.ErrCorrupt
				}
				if wr.leafTotals == nil {
					wr.leafTotals = make(leafGenerationSubtreeStats, 4)
				}
				if firstPtr.IsGrouped() {
					// Choose whether to route header decode through the worker's
					// 128 KiB ReadAheadWindow: when summaryVSet == nil and
					// runNeedValueLog is true, share win because the same frame
					// payload will be read immediately below; otherwise (including
					// grouped frames eligible for ReadLeafFrameValuePtrSummary)
					// acquire win only when the next distinct frame in this chunk
					// falls within the same 128 KiB window. Sparse runs issue a
					// direct <=3 KiB header ReadAt without touching
					// leafBatchReadAheadWindowPool.
					var frameWin *valuelog.ReadAheadWindow
					if runNeedValueLog && summaryVSet == nil {
						frameWin = ensureWin()
					} else {
						vptr := firstPtr.ValuePtr()
						start := int64(firstPtr.Offset - 4)
						if win != nil && win.Contains(vptr.FileID, start, len(ws.headerPrefixBuf)) {
							frameWin = win
						} else if runEnd < r.end &&
							pendingOuterLeaves[runEnd].needLeafTotals &&
							pendingOuterLeaves[runEnd].fileID == first.fileID &&
							pendingOuterLeaves[runEnd].offset >= first.offset &&
							pendingOuterLeaves[runEnd].offset-first.offset <= uint64(valuelog.ReadAheadWindowSlotBytes-len(ws.headerPrefixBuf)) {
							frameWin = ensureWin()
						}
					}
					firstRecLen := firstPtr.RecordLength()
					frameInfo, grouped, err := db.decodeLeafGenerationGroupedFrameInfo(
						snap, fileState, firstPtr, firstRecLen, frameWin, ws.headerPrefixBuf[:], ws.offsetsBuf[:],
					)
					if err != nil {
						return err
					}
					totals := wr.leafTotals[fileState.genID]
					for idx := firstIdx; idx < runEnd; idx++ {
						item := pendingOuterLeaves[idx]
						if !item.needLeafTotals {
							continue
						}
						ptr := item.ptr()
						weight := item.leafWeight()
						wr.leafFrameProjections++
						recLen := ptr.RecordLength()
						if grouped {
							if idx > firstIdx {
								if recLen != 0 && recLen != frameInfo.expectedLen {
									return valuelog.ErrCorrupt
								}
								if recLen == 0 && firstRecLen != 0 {
									if err := fileState.checkRecordExtent(ptr.Offset, frameInfo.expectedLen); err != nil {
										return err
									}
								}
							}
							liveBytes := frameInfo.recordLen
							if contribution, ok := frameInfo.liveByteContribution(uint16(ptr.GroupedSubIndex())); ok {
								liveBytes = contribution
							}
							totals.LivePages += int(weight)
							totals.LiveBytes += int64(liveBytes) * weight
							continue
						}
						if recLen == 0 {
							var lenErr error
							recLen, lenErr = fileState.readRecordLength(ptr)
							if lenErr != nil {
								return lenErr
							}
						}
						liveBytes := recLen
						if liveBytes <= ^uint32(0)-4 {
							liveBytes += 4
						}
						totals.LivePages += int(weight)
						totals.LiveBytes += int64(liveBytes) * weight
					}
					wr.leafTotals[fileState.genID] = totals
					return nil
				}
				wr.leafFrameProjections++
				recLen := firstPtr.RecordLength()
				if recLen == 0 {
					var lenErr error
					recLen, lenErr = fileState.readRecordLength(firstPtr)
					if lenErr != nil {
						return lenErr
					}
				}
				liveBytes := recLen
				if liveBytes <= ^uint32(0)-4 {
					liveBytes += 4
				}
				weight := first.leafWeight()
				totals := wr.leafTotals[fileState.genID]
				totals.LivePages += int(weight)
				totals.LiveBytes += int64(liveBytes) * weight
				wr.leafTotals[fileState.genID] = totals
				return nil
			}
			scanLeafBytes := func(item pendingOuterLeaf, data []byte, state tree.LeafLogPageReadState, lease tree.LeafLogPageViewLease) error {
				itemPtr := item.ptr()
				if len(data) != page.PageSize {
					return fmt.Errorf("maintenance reachability: invalid outer leaf size %d for file=%d offset=%d", len(data), itemPtr.FileID, itemPtr.Offset)
				}
				wr.physicalBytesRead += uint64(len(data))
				n := node.NewNodeView(data)
				if readChecksum && !(state.PageChecksumVerified && state.RecordChecksumVerified) {
					if !n.VerifyChecksum() {
						return fmt.Errorf("maintenance reachability: checksum mismatch on outer leaf file=%d offset=%d", itemPtr.FileID, itemPtr.Offset)
					}
					if state.RecordChecksumVerified && state.CacheEntryPresent {
						if marker, ok := lease.(tree.LeafLogPageViewChecksumMarker); ok {
							marker.MarkLeafLogPageViewChecksumVerified()
						} else {
							snap.reader.MarkLeafLogPageChecksumVerified(itemPtr)
						}
					}
				}
				if n.Type() != page.PageTypeLeaf {
					return fmt.Errorf("maintenance reachability: invalid outer leaf page type %d for file=%d offset=%d", n.Type(), itemPtr.FileID, itemPtr.Offset)
				}
				wr.outerLeafRecords++
				wr.outerLeafBytes += int64(len(data))
				count := n.Count()
				wr.recordsScanned += int64(count)
				return n.ForEachLeafValuePtr(func(ptr page.ValuePtr) error {
					recordScannedPtr(item.pageID, ptr)
					return nil
				})
			}

			nextCtxCheck := r.start
			for j := r.start; j < r.end; {
				if j >= nextCtxCheck {
					if err := ctx.Err(); err != nil {
						wr.err = err
						return wr
					}
					nextCtxCheck = j + 64
				}
				first := pendingOuterLeaves[j]
				firstPtr := first.ptr()
				runEnd := j + 1
				if firstPtr.IsGrouped() {
					for runEnd < r.end &&
						pendingOuterLeaves[runEnd].fileID == first.fileID &&
						pendingOuterLeaves[runEnd].offset == first.offset {
						runEnd++
					}
				}
				runNeedLeafTotals := false
				runNeedValueLog := false
				for idx := j; idx < runEnd; idx++ {
					if pendingOuterLeaves[idx].needLeafTotals {
						runNeedLeafTotals = true
					}
					if runValueLog && !pendingOuterLeaves[idx].ptr().HasKnownNoValuePtrs() {
						runNeedValueLog = true
					}
				}
				if computeLeafTotals && runNeedLeafTotals {
					if err := accumulateLeafRun(j, runEnd, runNeedValueLog); err != nil {
						wr.err = err
						return wr
					}
				}
				if !runNeedValueLog {
					j = runEnd
					continue
				}

				if summaryVSet != nil && firstPtr.IsGrouped() {
					firstNeed := -1
					for idx := j; idx < runEnd; idx++ {
						if !pendingOuterLeaves[idx].ptr().HasKnownNoValuePtrs() {
							firstNeed = idx
							break
						}
					}
					if firstNeed < 0 {
						j = runEnd
						continue
					}
					hasSummary, sumErr := summaryVSet.ReadLeafFrameValuePtrSummary(pendingOuterLeaves[firstNeed].ptr().ValuePtr(), readChecksum, &ws.frameSummary)
					if sumErr != nil {
						ws.frameSummary = valuelog.LeafFrameValuePtrSummary{}
						wr.err = sumErr
						return wr
					}
					if hasSummary {
						ws.observeFrameSummary()
						for idx := j; idx < runEnd; idx++ {
							item := pendingOuterLeaves[idx]
							itemPtr := item.ptr()
							if itemPtr.HasKnownNoValuePtrs() {
								continue
							}
							wr.outerLeafRecords++
							wr.outerLeafBytes += int64(page.PageSize)
							subIdx := itemPtr.GroupedSubIndex()
							if ws.frameSummary.K == 0 || subIdx >= ws.frameSummary.K {
								wr.err = fmt.Errorf("leaf frame summary subindex %d out of range for k=%d: %w", subIdx, ws.frameSummary.K, valuelog.ErrCorrupt)
								return wr
							}
							subPtrs := ws.frameSummary.SubIndexPtrs(subIdx)
							if len(subPtrs) > 0 {
								wr.recordsScanned += int64(len(subPtrs))
							} else {
								wr.recordsScanned++
							}
							for _, ptr := range subPtrs {
								recordScannedPtr(item.pageID, ptr)
							}
						}
						j = runEnd
						continue
					}
				}

				if runEnd-j == 1 {
					if firstPtr.HasKnownNoValuePtrs() {
						j = runEnd
						continue
					}
					data, lease, ok, state, err := snap.reader.ReadLeafLogPageUnsafeViewWithState(firstPtr)
					if err != nil {
						wr.err = err
						return wr
					}
					if !ok {
						if sr := ensureSeqReader(); sr != nil {
							data, err = sr.ReadAppend(firstPtr.ValuePtr(), ws.ensureScratch())
							if err != nil {
								wr.err = err
								return wr
							}
							ws.scratch = data[:0]
							state = tree.LeafLogPageReadState{RecordChecksumVerified: readChecksum}
						} else {
							data, _, state, err = snap.reader.ReadLeafLogPageUnsafeToWithStateAndWindow(firstPtr, ws.ensureScratch(), ensureWin())
							if err != nil {
								wr.err = err
								return wr
							}
						}
					}
					scanErr := scanLeafBytes(first, data, state, lease)
					if lease != nil {
						lease.ReleaseLeafLogPageView()
					}
					if scanErr != nil {
						wr.err = scanErr
						return wr
					}
					if ws.scratch != nil {
						ws.scratch = ws.scratch[:0]
					}
					j = runEnd
					continue
				}

				// Contiguous grouped-frame run: serve cache hits directly and
				// batch-read all cache misses in a single frame decode/decrypt
				// using the worker's sequential reader or ReadAheadWindow.
				ws.missItems = ws.missItems[:0]
				ws.missVPtrs = ws.missVPtrs[:0]
				for idx := j; idx < runEnd; idx++ {
					item := pendingOuterLeaves[idx]
					itemPtr := item.ptr()
					if itemPtr.HasKnownNoValuePtrs() {
						continue
					}
					data, lease, ok, state, err := snap.reader.ReadLeafLogPageUnsafeViewWithState(itemPtr)
					if err != nil {
						wr.err = err
						return wr
					}
					if ok {
						scanErr := scanLeafBytes(item, data, state, lease)
						if lease != nil {
							lease.ReleaseLeafLogPageView()
						}
						if scanErr != nil {
							wr.err = scanErr
							return wr
						}
						continue
					}
					ws.missItems = append(ws.missItems, item)
					ws.missVPtrs = append(ws.missVPtrs, itemPtr.ValuePtr())
				}

				if len(ws.missItems) > 0 {
					if sr := ensureSeqReader(); sr != nil {
						seqState := tree.LeafLogPageReadState{RecordChecksumVerified: readChecksum}
						for _, item := range ws.missItems {
							data, err := sr.ReadAppend(item.ptr().ValuePtr(), ws.ensureScratch())
							if err != nil {
								wr.err = err
								return wr
							}
							ws.scratch = data[:0]
							if scanErr := scanLeafBytes(item, data, seqState, nil); scanErr != nil {
								wr.err = scanErr
								return wr
							}
						}
					} else if len(ws.missItems) == 1 {
						item := ws.missItems[0]
						data, _, state, err := snap.reader.ReadLeafLogPageUnsafeToWithStateAndWindow(item.ptr(), ws.ensureScratch(), ensureWin())
						if err != nil {
							wr.err = err
							return wr
						}
						if scanErr := scanLeafBytes(item, data, state, nil); scanErr != nil {
							wr.err = scanErr
							return wr
						}
						if ws.scratch != nil {
							ws.scratch = ws.scratch[:0]
						}
					} else {
						needBytes := len(ws.missItems) * page.PageSize
						if cap(ws.missArena) < needBytes {
							ws.missArena = make([]byte, needBytes)
						} else {
							ws.missArena = ws.missArena[:needBytes]
						}
						if cap(ws.missDst) < len(ws.missItems) {
							ws.missDst = make([][]byte, len(ws.missItems))
						} else {
							ws.missDst = ws.missDst[:len(ws.missItems)]
						}
						for mi := range ws.missItems {
							off := mi * page.PageSize
							ws.missDst[mi] = ws.missArena[off : off : off+page.PageSize]
						}
						vals, err := snap.reader.ReadUnsafeAppendBatchWithWindow(ws.missVPtrs, ws.missDst, ensureWin())
						if err != nil {
							wr.err = err
							return wr
						}
						batchState := tree.LeafLogPageReadState{RecordChecksumVerified: readChecksum}
						for mi, item := range ws.missItems {
							if scanErr := scanLeafBytes(item, vals[mi], batchState, nil); scanErr != nil {
								wr.err = scanErr
								return wr
							}
						}
					}
				}
				j = runEnd
			}
			flushLastRefCount()
			return wr
		}

		nTotal := len(pendingOuterLeaves)
		collectPtrBufs := runValueLog && !directRefCountsOnly
		chunks := make([]chunkRange, 0, maxWorkers)
		var workerFileRefMaps []map[uint32]uint64
		var mergeFileIDBuf [64]uint32
		mergeFileIDs := mergeFileIDBuf[:0]
		if directRefCountsOnly {
			workerFileRefMaps = make([]map[uint32]uint64, maxWorkers)
		} else if runValueLog && len(workerPtrBufs) < maxWorkers {
			grown := make([]*[]scannedPtr, maxWorkers)
			copy(grown, workerPtrBufs)
			workerPtrBufs = grown
		}
		for waveStart := 0; waveStart < nTotal; {
			var waveEnd int
			results := func() []workerResult {
				remaining := nTotal - waveStart
				extraWorkers := 0
				if maxWorkers > 1 && remaining >= 32 {
					extraWorkers = acquireReachabilityExtraWorkers(maxWorkers - 1)
				}
				defer releaseReachabilityExtraWorkers(extraWorkers)

				workers := 1 + extraWorkers
				waveSize := maxWaveLeaves
				if !runValueLog {
					waveSize = remaining
				} else if collectPtrBufs {
					waveSize = maxReachabilityPtrWaveLeavesPerWorker * workers
					if waveSize > maxReachabilityPtrWaveLeaves {
						waveSize = maxReachabilityPtrWaveLeaves
					}
				}
				waveEnd = waveStart + waveSize
				if waveEnd >= nTotal {
					waveEnd = nTotal
				} else {
					for waveEnd < nTotal &&
						pendingOuterLeaves[waveEnd].fileID == pendingOuterLeaves[waveEnd-1].fileID &&
						pendingOuterLeaves[waveEnd].offset == pendingOuterLeaves[waveEnd-1].offset {
						waveEnd++
					}
				}
				waveLen := waveEnd - waveStart
				chunks = chunks[:0]
				if workers <= 1 {
					chunks = append(chunks, chunkRange{start: waveStart, end: waveEnd})
				} else {
					pos := waveStart
					for w := 0; w < workers && pos < waveEnd; w++ {
						end := waveStart + waveLen*(w+1)/workers
						if end <= pos {
							end = pos + 1
						}
						for end < waveEnd &&
							pendingOuterLeaves[end].fileID == pendingOuterLeaves[end-1].fileID &&
							pendingOuterLeaves[end].offset == pendingOuterLeaves[end-1].offset {
							end++
						}
						if end > waveEnd {
							end = waveEnd
						}
						chunks = append(chunks, chunkRange{start: pos, end: end})
						pos = end
					}
				}

				seedWorkerBufs := func(idx int) (*[]scannedPtr, map[uint32]uint64) {
					var ptrBuf *[]scannedPtr
					var refMap map[uint32]uint64
					if directRefCountsOnly {
						if idx < len(workerFileRefMaps) && workerFileRefMaps[idx] != nil {
							refMap = workerFileRefMaps[idx]
							clear(refMap)
						}
					} else if runValueLog && idx < len(workerPtrBufs) && workerPtrBufs[idx] != nil {
						ptrBuf = workerPtrBufs[idx]
						workerPtrBufs[idx] = nil
						*ptrBuf = (*ptrBuf)[:0]
					}
					return ptrBuf, refMap
				}

				reclaimPtrBufs := func(res []workerResult) {
					// Unconditionally reclaim single-owner pointer buffers
					// before inspecting worker or merge errors so scan-exit
					// defer returns every borrowed buffer exactly once.
					for i := range res {
						if res[i].ptrs == nil {
							continue
						}
						if i < len(workerPtrBufs) {
							if workerPtrBufs[i] != nil && workerPtrBufs[i] != res[i].ptrs {
								releaseReachabilityScannedPtrBuf(workerPtrBufs[i])
							}
							workerPtrBufs[i] = res[i].ptrs
						} else {
							releaseReachabilityScannedPtrBuf(res[i].ptrs)
							res[i].ptrs = nil
						}
					}
				}

				res := make([]workerResult, len(chunks))
				if len(chunks) == 1 {
					ptrBuf, refMap := seedWorkerBufs(0)
					res[0] = processRange(chunks[0], ptrBuf, refMap)
					reclaimPtrBufs(res)
					return res
				}
				var wg sync.WaitGroup
				for ci := 1; ci < len(chunks); ci++ {
					ptrBuf, refMap := seedWorkerBufs(ci)
					wg.Add(1)
					go func(idx int, r chunkRange, pBuf *[]scannedPtr, rMap map[uint32]uint64) {
						defer wg.Done()
						res[idx] = processRange(r, pBuf, rMap)
					}(ci, chunks[ci], ptrBuf, refMap)
				}
				ptrBuf0, refMap0 := seedWorkerBufs(0)
				res[0] = processRange(chunks[0], ptrBuf0, refMap0)
				wg.Wait()
				reclaimPtrBufs(res)
				return res
			}()
			for i := range results {
				if results[i].err != nil {
					return results[i].err
				}
			}
			for i := range results {
				wr := &results[i]
				result.outerLeafRecords += wr.outerLeafRecords
				result.outerLeafBytes += wr.outerLeafBytes
				result.recordsScanned += wr.recordsScanned
				result.counters.PhysicalBytesRead += wr.physicalBytesRead
				result.leafFrameProjections += wr.leafFrameProjections
				if len(wr.leafTotals) > 0 {
					result.leafGenerationLive.Generations = mergeLeafGenerationTotals(result.leafGenerationLive.Generations, wr.leafTotals)
				}
				if directRefCountsOnly {
					if wr.pointerCount > 0 {
						result.valuePointerRecords += int64(wr.pointerCount)
						result.nestedValuePointers += int64(wr.pointerCount)
						result.counters.PointerProjections += wr.pointerCount
					}
					if len(wr.fileRefCounts) > 0 {
						mergeFileIDs = mergeFileIDs[:0]
						for fileID := range wr.fileRefCounts {
							mergeFileIDs = append(mergeFileIDs, fileID)
						}
						if len(mergeFileIDs) > 1 {
							slices.Sort(mergeFileIDs)
						}
						for _, fileID := range mergeFileIDs {
							cnt := wr.fileRefCounts[fileID]
							if cnt == 0 {
								continue
							}
							recordActiveRootSegment(fileID)
							if err := addCount(fileID, cnt); err != nil {
								return err
							}
						}
					}
					if i < len(workerFileRefMaps) && wr.fileRefCounts != nil {
						workerFileRefMaps[i] = wr.fileRefCounts
					}
					continue
				}
				var ptrs []scannedPtr
				if wr.ptrs != nil {
					ptrs = *wr.ptrs
				}
				for _, sp := range ptrs {
					ptr := sp.ptr
					result.valuePointerRecords++
					result.nestedValuePointers++
					if directValueLogProjection {
						if err := recordDirectValueLogPtr(ptr); err != nil {
							return err
						}
						continue
					}
					entry := memo[sp.pageID]
					if entry.valueLogTallies == nil {
						entry.valueLogTallies = make(map[uint32]valueLogSegmentTally)
					}
					tally := entry.valueLogTallies[ptr.FileID]
					tally.pointers++
					if collectRefs || collectSegments {
						tally.references++
					}
					if collectLive {
						if ptr.Offset > tally.maxGroupedOffset {
							tally.maxGroupedOffset = ptr.Offset
						}
						if page.ValuePtrIsGrouped(ptr) {
							tally.hasGrouped = true
							if ptr.Offset < 4 {
								return fmt.Errorf("maintenance reachability: invalid grouped pointer offset %d", ptr.Offset)
							}
							lengths := groupedRecordLengths[ptr.FileID]
							if lengths == nil {
								lengths = make(map[uint64]int64)
								groupedRecordLengths[ptr.FileID] = lengths
							}
							start := ptr.Offset - 4
							recordLen, ok := lengths[start]
							if !ok {
								result.recordLengthLookups++
								hint := page.ValuePtrRecordLength(ptr)
								length, err := db.valueLogRecordLengthForRewriteInSet(ptr, snap.state.ValueLogSet)
								if err != nil {
									return err
								}
								if hint == 0 {
									result.counters.PhysicalBytesRead += valuelog.HeaderSize
								}
								recordLen = int64(length) + 4
								lengths[start] = recordLen
							} else if recordLen < 0 {
								recordLen = -recordLen
							}
							if entry.groupedRecords == nil {
								entry.groupedRecords = make(map[uint32][]uint64)
							}
							entry.groupedRecords[ptr.FileID] = append(entry.groupedRecords[ptr.FileID], start)
							entry.valueLogTallies[ptr.FileID] = tally
							memo[sp.pageID] = entry
							continue
						}
						result.recordLengthLookups++
						hint := page.ValuePtrRecordLength(ptr)
						recordLen, err := db.valueLogRecordLengthForRewriteInSet(ptr, snap.state.ValueLogSet)
						if err != nil {
							return err
						}
						if hint == 0 {
							result.counters.PhysicalBytesRead += valuelog.HeaderSize
						}
						tally.liveBytes += int64(recordLen) + 4
						tally.liveRecords++
					}
					entry.valueLogTallies[ptr.FileID] = tally
					memo[sp.pageID] = entry
				}
				if wr.ptrs != nil {
					*wr.ptrs = (*wr.ptrs)[:0]
					wr.ptrs = nil
				}
			}
			waveStart = waveEnd
		}
		return nil
	}

	for i, root := range roots {
		if collectLeafFiles && hasExtraProtectedRoots && i == baseRootCount {
			var cloneErr error
			baseLeafFileSet, cloneErr = leafFileSet.cloneSet()
			if cloneErr != nil {
				return result, cloneErr
			}
		}
		isExtraProtectedRoot = i >= baseRootCount
		valueLogProjection := i < valueLogRootCount
		if valueLogProjection {
			activeRootSet.reset()
		}
		activeRootHasLeafRef = false
		activeRootHasNonLeafRef = false
		activeRootSkippedShared = false
		recordLeafFiles := collectLeafFiles && (!opts.ExcludePrimaryLeafFileIDs || (root.rootID != snap.state.RootPageID && root.rootID != snap.state.SystemRootPageID))
		stats, err := walk(root.rootID, 0, valueLogProjection, recordLeafFiles)
		if err != nil {
			return result, err
		}
		if err := flushPendingOuterLeaves(valueLogProjection); err != nil {
			return result, err
		}
		if collectLeafTotals && stats != nil {
			result.leafGenerationLive.Generations = mergeLeafGenerationTotals(result.leafGenerationLive.Generations, stats)
		}
		if valueLogProjection && !directValueLogProjection {
			if err := projectValueLog(root.rootID); err != nil {
				return result, err
			}
		}
		if valueLogProjection {
			rootMap, mapErr := activeRootSet.toMap()
			if mapErr != nil {
				return result, mapErr
			}
			result.valueLogReferencedSegmentsByRoot[root.rootID] = rootMap
		}
		if streamDirect && (!sharedSubtrees || i < baseRootCount) && !activeRootSkippedShared {
			result.rootUsesAllOuterLeafRefs[root.rootID] = activeRootHasLeafRef && !activeRootHasNonLeafRef
		}
	}
	if collectRefs || collectSegments {
		refMap, mapErr := valueLogRefSet.toMap()
		if mapErr != nil {
			return result, mapErr
		}
		if refMap == nil {
			refMap = make(map[uint32]struct{})
		}
		result.valueLogReferencedSegments = refMap
	}
	if collectLeafFiles {
		leafMap, mapErr := leafFileSet.toMap()
		if mapErr != nil {
			return result, mapErr
		}
		if leafMap == nil {
			leafMap = make(map[uint32]struct{})
		}
		result.leafFileIDs = leafMap
		if !hasExtraProtectedRoots {
			result.baseLeafFileIDs = result.leafFileIDs
		} else if baseLeafFileSet != nil && !baseLeafFileSet.IsEmpty() {
			result.baseLeafFileIDs = ordinalSetToU32Map(baseLeafFileSet)
		} else {
			result.baseLeafFileIDs = make(map[uint32]struct{})
		}
	}
	for fileID, tally := range segmentTallies {

		if collectLive {
			result.valueLogLiveBytesBySegment[fileID] = tally.liveBytes
			copyBytes := tally.liveBytes - 4*tally.liveRecords
			if copyBytes < 0 {
				copyBytes = 0
			}
			result.valueLogLiveCopyBytesBySegment[fileID] = copyBytes
			if result.valueLogLiveRecordsBySegment == nil {
				result.valueLogLiveRecordsBySegment = make(map[uint32]int64, len(segmentTallies))
			}
			result.valueLogLiveRecordsBySegment[fileID] = tally.liveRecords
			if tally.maxGroupedOffset > 0 {
				if result.valueLogMaxGroupedOffsetBySegment == nil {
					result.valueLogMaxGroupedOffsetBySegment = make(map[uint32]uint64)
				}
				result.valueLogMaxGroupedOffsetBySegment[fileID] = tally.maxGroupedOffset
			}
			if tally.hasGrouped {
				if result.valueLogHasGroupedBySegment == nil {
					result.valueLogHasGroupedBySegment = make(map[uint32]bool)
				}
				result.valueLogHasGroupedBySegment[fileID] = true
			}
		}
	}
	if collectDirectGroupedFrames && !directGroupedFramesOverflow {
		result.valueLogGroupedFrames = directGroupedFrames
		result.valueLogGroupedFramesComplete = true
		publishedDirectGroupedFrames = true
	}
	result.counters.SharedScans = 1
	runMaintenanceReachabilityScanHook(result)
	return result, nil
}

const (
	maxPooledReachabilitySliceCap         = 1 << 18
	maxPooledScannedPtrTotalBytes         = 8 << 20
	maxPooledScannedPtrEntries            = 64
	maxPooledPendingOuterLeafTotalBytes   = 8 << 20
	maxPooledPendingOuterLeafEntries      = 32
	maxReachabilityPendingOuterLeaves     = 1 << 17
	maxReachabilityWaveLeaves             = 65536
	maxReachabilityPtrWaveLeavesPerWorker = 512
	maxReachabilityPtrWaveLeaves          = 8192
)

type scannedPtr struct {
	pageID uint64
	ptr    page.ValuePtr
}

// reachabilitySlicePool is a bounded, byte-budgeted LIFO freelist for
// pointer-free reachability scratch slices. Storing *[]T avoids boxing
// allocations and keeps exact backing-array byte and entry accounting.
type reachabilitySlicePool[T any] struct {
	mu            sync.Mutex
	items         []*[]T
	totalBytes    int64
	maxTotalBytes int64
	maxEntries    int
	elemBytes     int64
	newHook       func() *[]T // test-only; protected by mu
}

func newReachabilitySlicePool[T any](maxTotalBytes int64, maxEntries int) reachabilitySlicePool[T] {
	var zero T
	return reachabilitySlicePool[T]{
		maxTotalBytes: maxTotalBytes,
		maxEntries:    maxEntries,
		elemBytes:     int64(unsafe.Sizeof(zero)),
	}
}

func (p *reachabilitySlicePool[T]) get(initCap int) *[]T {
	p.mu.Lock()
	if n := len(p.items); n > 0 {
		bp := p.items[n-1]
		p.items[n-1] = nil
		p.items = p.items[:n-1]
		p.totalBytes -= int64(cap(*bp)) * p.elemBytes
		p.mu.Unlock()
		*bp = (*bp)[:0]
		return bp
	}
	hook := p.newHook
	p.mu.Unlock()
	if hook != nil {
		return hook()
	}
	buf := make([]T, 0, initCap)
	return &buf
}

func (p *reachabilitySlicePool[T]) put(bp *[]T) bool {
	if bp == nil {
		return false
	}
	c := cap(*bp)
	if c == 0 || c > maxPooledReachabilitySliceCap {
		*bp = nil
		return false
	}
	*bp = (*bp)[:0]
	entryBytes := int64(c) * p.elemBytes
	p.mu.Lock()
	if len(p.items) >= p.maxEntries || p.totalBytes+entryBytes > p.maxTotalBytes {
		if entryBytes > p.maxTotalBytes || !p.evictSmallerLocked(c, entryBytes) {
			p.mu.Unlock()
			*bp = nil
			return false
		}
	}
	p.items = append(p.items, bp)
	p.totalBytes += entryBytes
	p.mu.Unlock()
	return true
}

// evictSmallerLocked evicts the smallest idle buffers with cap < newCap only
// when doing so allows a buffer of size newBytes to fit within both
// maxTotalBytes and maxEntries. Returns false with p.items untouched if
// strictly smaller idle entries are insufficient.
func (p *reachabilitySlicePool[T]) evictSmallerLocked(newCap int, newBytes int64) bool {
	needBytes := p.totalBytes + newBytes - p.maxTotalBytes
	needEntries := len(p.items) + 1 - p.maxEntries
	if needBytes <= 0 && needEntries <= 0 {
		return true
	}
	var (
		smallerBytes int64
		smallerCount int
	)
	for _, item := range p.items {
		if c := cap(*item); c < newCap {
			smallerCount++
			smallerBytes += int64(c) * p.elemBytes
		}
	}
	if smallerCount < needEntries || smallerBytes < needBytes {
		return false
	}
	for needBytes > 0 || needEntries > 0 {
		minIdx := -1
		minCap := newCap
		for i, item := range p.items {
			if item == nil {
				continue
			}
			if c := cap(*item); c < minCap {
				minCap = c
				minIdx = i
			}
		}
		if minIdx < 0 {
			break
		}
		evictedBytes := int64(minCap) * p.elemBytes
		p.items[minIdx] = nil
		p.totalBytes -= evictedBytes
		needBytes -= evictedBytes
		needEntries--
	}
	dst := 0
	for _, item := range p.items {
		if item != nil {
			p.items[dst] = item
			dst++
		}
	}
	clear(p.items[dst:])
	p.items = p.items[:dst]
	return p.totalBytes+newBytes <= p.maxTotalBytes && len(p.items) < p.maxEntries
}

func (p *reachabilitySlicePool[T]) drain() {
	p.mu.Lock()
	clear(p.items)
	p.items = p.items[:0]
	p.totalBytes = 0
	p.mu.Unlock()
}

func (p *reachabilitySlicePool[T]) stats() (entries int, totalBytes int64) {
	p.mu.Lock()
	entries = len(p.items)
	totalBytes = p.totalBytes
	p.mu.Unlock()
	return entries, totalBytes
}

func (p *reachabilitySlicePool[T]) setNewHook(fn func() *[]T) func() *[]T {
	p.mu.Lock()
	prev := p.newHook
	p.newHook = fn
	p.mu.Unlock()
	return prev
}

// Both scannedPtr and pendingOuterLeaf are pointer-free, so [:0] reset on
// pooled buffers suffices without clear.
var reachabilityScannedPtrBufPool = newReachabilitySlicePool[scannedPtr](
	maxPooledScannedPtrTotalBytes,
	maxPooledScannedPtrEntries,
)

func acquireReachabilityScannedPtrBuf(initCap int) *[]scannedPtr {
	if initCap < 64 {
		initCap = 64
	} else if initCap > 4096 {
		initCap = 4096
	}
	bp := reachabilityScannedPtrBufPool.get(initCap)
	if cap(*bp) < initCap {
		*bp = make([]scannedPtr, 0, initCap)
	}
	return bp
}

// reachabilityScannedPtrReleaseHook is a test-only hook invoked once per
// released scannedPtr buffer pointer (nil in production).
var reachabilityScannedPtrReleaseHook func(*[]scannedPtr)

func releaseReachabilityScannedPtrBuf(bp *[]scannedPtr) {
	if bp == nil {
		return
	}
	if reachabilityScannedPtrReleaseHook != nil {
		reachabilityScannedPtrReleaseHook(bp)
	}
	reachabilityScannedPtrBufPool.put(bp)
}

var reachabilityPendingOuterLeafPool = newReachabilitySlicePool[pendingOuterLeaf](
	maxPooledPendingOuterLeafTotalBytes,
	maxPooledPendingOuterLeafEntries,
)

func acquireReachabilityPendingOuterLeaves() *[]pendingOuterLeaf {
	return reachabilityPendingOuterLeafPool.get(64)
}

func releaseReachabilityPendingOuterLeaves(bp *[]pendingOuterLeaf) {
	reachabilityPendingOuterLeafPool.put(bp)
}

func drainReachabilitySlicePools() {
	reachabilityScannedPtrBufPool.drain()
	reachabilityPendingOuterLeafPool.drain()
}

const (
	reachabilityGroupedMapInitCap               = 16
	reachabilityGroupedMapUnderusedMinHighWater = 1024
	maxPooledReachabilityGroupedMapPerMap       = 65536
	maxPooledReachabilityGroupedMapTotal        = 131072
	maxPooledReachabilityGroupedMapCount        = 64
)

type pooledReachabilityMap[V any] struct {
	m         map[uint64]V
	highWater int
}

type pooledGroupedFrameMap = pooledReachabilityMap[valueLogGroupedFrameLive]
type pooledGroupedStartMap = pooledReachabilityMap[struct{}]

// reachabilityGroupedMapPool is a bounded, entry-and-count-capped LIFO pool
// for transient grouped-frame dedupe maps used during maintenance reachability
// scans. Tracking each map's entry high-water mark accounts for retained Go
// map buckets after clear(m).
type reachabilityGroupedMapPool[V any] struct {
	mu              sync.Mutex
	items           []pooledReachabilityMap[V]
	totalEntries    int
	maxPerMap       int
	maxTotalEntries int
	maxMaps         int
}

func newReachabilityGroupedMapPool[V any](maxPerMap, maxTotalEntries, maxMaps int) reachabilityGroupedMapPool[V] {
	return reachabilityGroupedMapPool[V]{
		maxPerMap:       maxPerMap,
		maxTotalEntries: maxTotalEntries,
		maxMaps:         maxMaps,
	}
}

func (p *reachabilityGroupedMapPool[V]) get() pooledReachabilityMap[V] {
	if p.mu.TryLock() {
		if n := len(p.items); n > 0 {
			entry := p.items[n-1]
			p.items[n-1] = pooledReachabilityMap[V]{}
			p.items = p.items[:n-1]
			p.totalEntries -= entry.highWater
			p.mu.Unlock()
			if entry.highWater < reachabilityGroupedMapInitCap {
				entry.highWater = reachabilityGroupedMapInitCap
			}
			return entry
		}
		p.mu.Unlock()
	}
	return pooledReachabilityMap[V]{
		m:         make(map[uint64]V, reachabilityGroupedMapInitCap),
		highWater: reachabilityGroupedMapInitCap,
	}
}

func (p *reachabilityGroupedMapPool[V]) put(entry pooledReachabilityMap[V]) bool {
	if entry.m == nil {
		return false
	}
	n := len(entry.m)
	hw := max(entry.highWater, n)
	if hw <= 0 || hw > p.maxPerMap || (hw >= reachabilityGroupedMapUnderusedMinHighWater && n*4 < hw) {
		return false
	}
	if hw < reachabilityGroupedMapInitCap {
		hw = reachabilityGroupedMapInitCap
	}
	clear(entry.m)
	entry.highWater = hw
	if !p.mu.TryLock() {
		return false
	}
	if len(p.items) >= p.maxMaps || p.totalEntries+hw > p.maxTotalEntries {
		p.mu.Unlock()
		return false
	}
	p.items = append(p.items, entry)
	p.totalEntries += hw
	p.mu.Unlock()
	return true
}

func (p *reachabilityGroupedMapPool[V]) drain() {
	p.mu.Lock()
	clear(p.items)
	p.items = p.items[:0]
	p.totalEntries = 0
	p.mu.Unlock()
}

func (p *reachabilityGroupedMapPool[V]) stats() (maps int, totalEntries int) {
	p.mu.Lock()
	maps = len(p.items)
	totalEntries = p.totalEntries
	p.mu.Unlock()
	return maps, totalEntries
}

var reachabilityGroupedFrameMapPool = newReachabilityGroupedMapPool[valueLogGroupedFrameLive](
	maxPooledReachabilityGroupedMapPerMap,
	maxPooledReachabilityGroupedMapTotal,
	maxPooledReachabilityGroupedMapCount,
)

var reachabilityGroupedStartMapPool = newReachabilityGroupedMapPool[struct{}](
	maxPooledReachabilityGroupedMapPerMap,
	maxPooledReachabilityGroupedMapTotal,
	maxPooledReachabilityGroupedMapCount,
)

const (
	maxPooledReachabilityWorkerScratchBytes     = page.PageSize
	maxPooledReachabilityWorkerMissItems        = 256
	maxPooledReachabilityWorkerMissArenaBytes   = maxPooledReachabilityWorkerMissItems * page.PageSize
	maxPooledReachabilitySummaryDistinctFileIDs = 256
	maxPooledReachabilitySummaryEntries         = valuelog.MaxFrameK
	maxPooledReachabilitySummaryPtrs            = 4096
)

type reachabilityOuterLeafWorkerScratch struct {
	seqReader       valuelog.SequentialReader
	frameSummary    valuelog.LeafFrameValuePtrSummary
	scratch         []byte
	headerPrefixBuf [valuelog.HeaderSize + leafGenerationMaxFramePrefixLen]byte
	offsetsBuf      [valuelog.MaxFrameK + 1]uint32
	missItems       []pendingOuterLeaf
	missVPtrs       []page.ValuePtr
	missDst         [][]byte
	missArena       []byte
	maxSummaryPtrs  int
}

func (s *reachabilityOuterLeafWorkerScratch) ensureScratch() []byte {
	if s.scratch == nil {
		s.scratch = make([]byte, 0, page.PageSize)
	}
	return s.scratch[:0]
}

func (s *reachabilityOuterLeafWorkerScratch) observeFrameSummary() {
	totalPtrs := 0
	for i := range s.frameSummary.Entries {
		totalPtrs += len(s.frameSummary.Entries[i].Ptrs)
	}
	if totalPtrs > s.maxSummaryPtrs {
		s.maxSummaryPtrs = totalPtrs
	}
}

func (s *reachabilityOuterLeafWorkerScratch) resetForPool() {
	s.seqReader.Close()
	if cap(s.scratch) > maxPooledReachabilityWorkerScratchBytes {
		s.scratch = nil
	} else if s.scratch != nil {
		s.scratch = s.scratch[:0]
	}
	if cap(s.missItems) > maxPooledReachabilityWorkerMissItems {
		s.missItems = nil
	} else if s.missItems != nil {
		clear(s.missItems[:cap(s.missItems)])
		s.missItems = s.missItems[:0]
	}
	if cap(s.missVPtrs) > maxPooledReachabilityWorkerMissItems {
		s.missVPtrs = nil
	} else if s.missVPtrs != nil {
		clear(s.missVPtrs[:cap(s.missVPtrs)])
		s.missVPtrs = s.missVPtrs[:0]
	}
	if cap(s.missDst) > maxPooledReachabilityWorkerMissItems {
		s.missDst = nil
	} else if s.missDst != nil {
		clear(s.missDst[:cap(s.missDst)])
		s.missDst = s.missDst[:0]
	}
	if cap(s.missArena) > maxPooledReachabilityWorkerMissArenaBytes {
		s.missArena = nil
	} else if s.missArena != nil {
		s.missArena = s.missArena[:0]
	}
	if cap(s.frameSummary.DistinctFileIDs) > maxPooledReachabilitySummaryDistinctFileIDs ||
		cap(s.frameSummary.Entries) > maxPooledReachabilitySummaryEntries ||
		s.maxSummaryPtrs > maxPooledReachabilitySummaryPtrs {
		s.frameSummary = valuelog.LeafFrameValuePtrSummary{}
	} else {
		if s.frameSummary.Entries != nil {
			clear(s.frameSummary.Entries[:cap(s.frameSummary.Entries)])
		}
		s.frameSummary.Reset()
	}
	s.maxSummaryPtrs = 0
}

var reachabilityOuterLeafWorkerScratchPool = sync.Pool{
	New: func() any {
		return &reachabilityOuterLeafWorkerScratch{}
	},
}

func acquireReachabilityOuterLeafWorkerScratch() *reachabilityOuterLeafWorkerScratch {
	s, _ := reachabilityOuterLeafWorkerScratchPool.Get().(*reachabilityOuterLeafWorkerScratch)
	if s == nil {
		return &reachabilityOuterLeafWorkerScratch{}
	}
	return s
}

func releaseReachabilityOuterLeafWorkerScratch(s *reachabilityOuterLeafWorkerScratch) {
	if s == nil {
		return
	}
	s.resetForPool()
	reachabilityOuterLeafWorkerScratchPool.Put(s)
}

// pendingOuterLeaf packs the per-page leaf-total weight into the trailing
// padding of page.LogRecordRef so each queued entry remains 32 bytes.
type pendingOuterLeaf struct {
	pageID           uint64
	offset           uint64
	fileID           uint32
	recordLengthHint uint32
	weight           uint32 // 0 means 1
	subIndex         uint16
	needLeafTotals   bool
}

func makePendingOuterLeaf(pageID uint64, ptr page.LeafLogPtr, weight uint32) pendingOuterLeaf {
	return makePendingOuterLeafWithTotals(pageID, ptr, weight, false)
}

func makePendingOuterLeafWithTotals(pageID uint64, ptr page.LeafLogPtr, weight uint32, needLeafTotals bool) pendingOuterLeaf {
	return pendingOuterLeaf{
		pageID:           pageID,
		offset:           ptr.Offset,
		fileID:           ptr.FileID,
		recordLengthHint: ptr.RecordLengthHint,
		weight:           weight,
		subIndex:         ptr.SubIndex,
		needLeafTotals:   needLeafTotals,
	}
}

func (p pendingOuterLeaf) ptr() page.LeafLogPtr {
	return page.LeafLogPtr{
		FileID:           p.fileID,
		Offset:           p.offset,
		RecordLengthHint: p.recordLengthHint,
		SubIndex:         p.subIndex,
	}
}

func (p pendingOuterLeaf) groupedSubIndex() uint8 {
	return uint8(p.subIndex & page.LeafLogPtrSubIndexMask)
}

func (p pendingOuterLeaf) leafWeight() int64 {
	if p.weight == 0 {
		return 1
	}
	return int64(p.weight)
}

// computeProtectedLeafMult performs an index-only DAG multiplicity pass (zero
// leaf_vlog or value_vlog I/O) over extra protected roots so streamDirect can
// skip shared subtrees during protected-root walks while preserving exact
// byte-for-byte leafGenerationLive parity with the memoized scanner. It returns
// the page and physical-byte counts read during the traversal using the same
// accounting rules as the main walk.
func computeProtectedLeafMult(ctx context.Context, snap *Snapshot, protectedRoots []maintenanceRoot, verifyAlways bool) (map[uint64]uint32, uint64, uint64, error) {
	if len(protectedRoots) == 0 {
		return nil, 0, 0, nil
	}
	pager := snap.idx.pager
	mult := make(map[uint64]uint32, len(protectedRoots))
	visited := make(map[uint64]struct{}, len(protectedRoots))
	inDeg := make(map[uint64]int)
	var dagChildren map[uint64][]uint64
	var leafPages map[uint64]struct{}
	var pagesVisited, physicalBytesRead uint64
	stack := make([]uint64, 0, len(protectedRoots))
	for _, root := range protectedRoots {
		if root.rootID == 0 {
			continue
		}
		if mult[root.rootID] == math.MaxUint32 {
			return nil, 0, 0, fmt.Errorf("maintenance reachability: protected root multiplicity overflow on page %d", root.rootID)
		}
		mult[root.rootID]++
		if _, seen := visited[root.rootID]; !seen {
			visited[root.rootID] = struct{}{}
			stack = append(stack, root.rootID)
		}
	}
	var childScratch []uint64
	steps := 0
	for len(stack) > 0 {
		if steps&63 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, 0, 0, err
			}
		}
		steps++
		pageID := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		data, err := pager.Get(pageID)
		if err != nil {
			return nil, 0, 0, err
		}
		pagesVisited++
		physicalBytesRead += uint64(len(data))
		n := node.NewNodeView(data)
		if verifyAlways || !pager.IsVerified(pageID) {
			if !n.VerifyChecksum() {
				return nil, 0, 0, fmt.Errorf("maintenance reachability: checksum mismatch on page %d", pageID)
			}
			if !verifyAlways {
				pager.MarkVerified(pageID)
			}
		}
		childScratch = childScratch[:0]
		hasLeafRefs := false
		switch n.Type() {
		case page.PageTypePrimaryDirectory:
			directory, err := node.DecodePrimaryDirectory(data)
			if err != nil {
				return nil, 0, 0, err
			}
			base, _ := directory.Base()
			baseImage, err := pager.Get(base.Ref.Page)
			if err != nil {
				return nil, 0, 0, err
			}
			if !node.VerifyPrimaryOperand(base, baseImage) {
				return nil, 0, 0, fmt.Errorf("maintenance primary %d base %d: %w", pageID, base.Ref.Page, node.ErrPrimaryDirectory)
			}
			childScratch = append(childScratch, base.Ref.Page)
			for i := 0; i < directory.Count(); i++ {
				component, _ := directory.Entry(i)
				if component.InlineAbsence() {
					continue
				}
				if component.Operand.Ref.Kind != page.ChildRefPage {
					return nil, 0, 0, node.ErrPrimaryDirectory
				}
				image, err := pager.Get(component.Operand.Ref.Page)
				if err != nil {
					return nil, 0, 0, err
				}
				pagesVisited++
				physicalBytesRead += uint64(len(image))
				if err = node.ValidatePrimaryComponent(component, image); err != nil {
					return nil, 0, 0, fmt.Errorf("maintenance primary %d component %d key %q: %w", pageID, component.Operand.Ref.Page, component.Key, err)
				}
				childScratch = append(childScratch, component.Operand.Ref.Page)
			}
			pagesVisited++
			physicalBytesRead += uint64(len(baseImage))
		case page.PageTypeLeaf:
			continue
		case page.PageTypeInternal:
			var err error
			if !verifyAlways && n.InternalLeafLogRefsEnabled() && !n.HasInternalTwigMeta() {
				err = n.ForEachInternalLeafLogFileID(func(uint32) error {
					hasLeafRefs = true
					return nil
				})
			} else {
				err = n.WalkInternalChildrenBatch(&childScratch, func(ptrs []page.LeafLogPtr) error {
					if len(ptrs) > 0 {
						hasLeafRefs = true
					}
					return nil
				})
			}
			if err != nil {
				return nil, 0, 0, err
			}
		default:
			return nil, 0, 0, fmt.Errorf("maintenance reachability: invalid page type %d on page %d", n.Type(), pageID)
		}
		if hasLeafRefs {
			if leafPages == nil {
				leafPages = make(map[uint64]struct{})
			}
			leafPages[pageID] = struct{}{}
		}
		if len(childScratch) > 0 {
			if dagChildren == nil {
				dagChildren = make(map[uint64][]uint64)
			}
			children := make([]uint64, len(childScratch))
			copy(children, childScratch)
			dagChildren[pageID] = children
			for _, childID := range children {
				inDeg[childID]++
				if _, seen := visited[childID]; !seen {
					visited[childID] = struct{}{}
					stack = append(stack, childID)
				}
			}
		}
	}
	if len(leafPages) == 0 {
		return nil, pagesVisited, physicalBytesRead, nil
	}
	// Kahn topological propagation computes exact root-to-page path counts
	// matching the memoized scanner even for nested roots or duplicate edges.
	queue := make([]uint64, 0, len(protectedRoots))
	for pageID := range visited {
		if inDeg[pageID] == 0 {
			queue = append(queue, pageID)
		}
	}
	processed := 0
	for len(queue) > 0 {
		u := queue[0]
		queue = queue[1:]
		processed++
		mu := mult[u]
		for _, c := range dagChildren[u] {
			if mult[c] > math.MaxUint32-mu {
				return nil, 0, 0, fmt.Errorf("maintenance reachability: protected root multiplicity overflow on page %d", c)
			}
			mult[c] += mu
			inDeg[c]--
			if inDeg[c] == 0 {
				queue = append(queue, c)
			}
		}
	}
	if processed != len(visited) {
		return nil, 0, 0, fmt.Errorf("maintenance reachability: cycle detected across protected roots (%d/%d nodes)", processed, len(visited))
	}
	out := make(map[uint64]uint32, len(leafPages))
	for pageID := range leafPages {
		if m := mult[pageID]; m > 0 {
			out[pageID] = m
		}
	}
	return out, pagesVisited, physicalBytesRead, nil
}

var maintenanceReachabilityScanHook struct {
	mu sync.Mutex
	fn func(result maintenanceReachabilityResult)
}

func runMaintenanceReachabilityScanHook(result maintenanceReachabilityResult) {
	maintenanceReachabilityScanHook.mu.Lock()
	fn := maintenanceReachabilityScanHook.fn
	maintenanceReachabilityScanHook.mu.Unlock()
	if fn != nil {
		fn(result)
	}
}

func setMaintenanceReachabilityScanHookForTesting(fn func(result maintenanceReachabilityResult)) func() {
	maintenanceReachabilityScanHook.mu.Lock()
	prev := maintenanceReachabilityScanHook.fn
	maintenanceReachabilityScanHook.fn = fn
	maintenanceReachabilityScanHook.mu.Unlock()
	return func() {
		maintenanceReachabilityScanHook.mu.Lock()
		maintenanceReachabilityScanHook.fn = prev
		maintenanceReachabilityScanHook.mu.Unlock()
	}
}

// CollectRetainedValueLogLiveIDs returns all value-log and non-primary leaf-log
// file IDs reachable from the backend's active roots (user, system, and
// collection descriptors) plus any additional protected user/system roots
// sampled by sampleProtectedRoots after acquiring the backend snapshot.
func (db *DB) CollectRetainedValueLogLiveIDs(ctx context.Context, sampleProtectedRoots func() (protectedRootIDs, protectedSystemRootIDs []uint64)) (map[uint32]struct{}, RetainedValueLogLiveIDScanStats, error) {
	if db == nil {
		return nil, RetainedValueLogLiveIDScanStats{}, ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, RetainedValueLogLiveIDScanStats{}, err
	}
	scanOnce := func() (map[uint32]struct{}, RetainedValueLogLiveIDScanStats, error) {
		snap := db.AcquireSnapshot()
		if snap == nil {
			return nil, RetainedValueLogLiveIDScanStats{}, ErrClosed
		}
		if snap.idx == nil || snap.state == nil {
			return nil, RetainedValueLogLiveIDScanStats{}, errors.Join(errors.New("missing db state"), snap.Close())
		}
		var protectedRootIDs, protectedSystemRootIDs []uint64
		if sampleProtectedRoots != nil {
			protectedRootIDs, protectedSystemRootIDs = sampleProtectedRoots()
		}
		extraProtectedRoots, extraProtectedSystemRoots := filterExtraProtectedRootsForSnapshot(snap, protectedRootIDs, protectedSystemRootIDs)
		hasExtraProtectedRoots := len(extraProtectedRoots) > 0 || len(extraProtectedSystemRoots) > 0
		if !db.indexOuterLeavesInValueLog && !hasExtraProtectedRoots && db.valueLogRefTracker != nil {
			seq, generation := db.currentValueLogRefView()
			if refs, ok := db.valueLogRefTracker.referencedSetGeneration(seq, generation); ok {
				if closeErr := snap.Close(); closeErr != nil {
					return nil, RetainedValueLogLiveIDScanStats{}, closeErr
				}
				return refs, RetainedValueLogLiveIDScanStats{FromTracker: true}, nil
			}
		}
		hasOrdinaryVLog := db.hasOrdinaryValueLogSegments(snap.state.ValueLogSet)
		if db.indexOuterLeavesInValueLog && !hasExtraProtectedRoots && snap.state.LeafGenerations != nil && !leafGenerationViewHasSharedFileID(snap.state.LeafGenerations) {
			view := snap.state.LeafGenerations
			if leafLedger := db.leafGenerationLedger(); leafLedger != nil {
				if leafBasis, haveLeafBasis := captureLeafGenerationLedgerBasis(snap, view.sourceManifest); haveLeafBasis {
					if leafLive, leafOK := leafLedger.lookupPlanTotals(db, leafBasis); leafOK {
						var vlogRefs map[uint32]struct{}
						vlogOK := !hasOrdinaryVLog
						if vlogLedger := db.valueLogSegmentLedger(); vlogLedger != nil {
							if vlogBasis, haveVlogBasis := captureValueLogSegmentLedgerBasis(snap); haveVlogBasis {
								if allRefs, allOK := vlogLedger.lookupAllValuePtrReferencedSet(db, vlogBasis); allOK {
									vlogRefs = allRefs
									vlogOK = true
								} else if ordRefs, ordOK := vlogLedger.lookupReferencedSet(db, vlogBasis); ordOK {
									vlogRefs = ordRefs
									vlogOK = true
								}
							}
						}
						if vlogOK {
							live := make(map[uint32]struct{}, len(vlogRefs)+len(leafLive.Generations)*2)
							for id := range vlogRefs {
								if id != 0 {
									live[id] = struct{}{}
								}
							}
							viewValid := true
							for genID, totals := range leafLive.Generations {
								if totals.LivePages <= 0 {
									continue
								}
								gen, exists := view.Generations[genID]
								if !exists {
									viewValid = false
									break
								}
								for _, rawFileID := range gen.FileIDs {
									if rawFileID != 0 {
										live[page.ValueLogFileID(rawFileID)] = struct{}{}
									}
								}
							}
							if viewValid {
								if closeErr := snap.Close(); closeErr != nil {
									return nil, RetainedValueLogLiveIDScanStats{}, closeErr
								}
								return live, RetainedValueLogLiveIDScanStats{FromTracker: true}, nil
							}
						}
					}
				}
			}
		}
		collectors := maintenanceReachabilityLeafFileIDs
		if hasOrdinaryVLog {
			collectors |= maintenanceReachabilityValueLogRefCounts
		}
		res, err := db.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
			Collectors:                collectors,
			ProtectedRootIDs:          protectedRootIDs,
			ProtectedSystemRootIDs:    protectedSystemRootIDs,
			ProjectProtectedValueLog:  true,
			ExcludePrimaryLeafFileIDs: true,
		})
		closeErr := snap.Close()
		if err != nil {
			return nil, RetainedValueLogLiveIDScanStats{}, errors.Join(err, closeErr)
		}
		if closeErr != nil {
			return nil, RetainedValueLogLiveIDScanStats{}, closeErr
		}
		live := make(map[uint32]struct{}, len(res.valueLogReferencedSegments)+len(res.leafFileIDs))
		for id := range res.valueLogReferencedSegments {
			live[id] = struct{}{}
		}
		for id := range res.leafFileIDs {
			live[page.ValueLogFileID(id)] = struct{}{}
		}
		stats := RetainedValueLogLiveIDScanStats{
			Records:             res.recordsScanned,
			ValuePointerRecords: res.valuePointerRecords,
			OuterLeafRecords:    res.outerLeafRecords,
			OuterLeafBytes:      res.outerLeafBytes,
			NestedValuePointers: res.nestedValuePointers,
		}
		return live, stats, nil
	}
	live, stats, err := scanOnce()
	if err != nil && errors.Is(err, valuelog.ErrFileNotFound) {
		if refreshErr := db.RefreshValueLogSet(); refreshErr != nil {
			return nil, RetainedValueLogLiveIDScanStats{}, refreshErr
		}
		live, stats, err = scanOnce()
	}
	if err != nil {
		return nil, RetainedValueLogLiveIDScanStats{}, err
	}
	return live, stats, nil
}

// hasOrdinaryValueLogSegments reports whether any ordinary (non-leaf)
// value-log segments exist in the captured ValueLogSet or on disk in
// value_vlog/. Fails closed (returns true) on unexpected directory read errors.
func (db *DB) hasOrdinaryValueLogSegments(set *valuelog.Set) bool {
	if db == nil {
		return true
	}
	if set != nil {
		for id, file := range set.Files {
			if file != nil && !db.isLeafLogValueFile(id, file) {
				return true
			}
		}
	} else if db.valueLogManager != nil {
		if current := db.valueLogManager.CurrentSetNoRefresh(); current != nil {
			defer db.valueLogManager.Release(current)
			for id, file := range current.Files {
				if file != nil && !db.isLeafLogValueFile(id, file) {
					return true
				}
			}
		}
	}
	if db.dir == "" {
		return false
	}
	entries, err := os.ReadDir(ValueLogDirPath(db.dir))
	if err != nil {
		return !os.IsNotExist(err)
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if strings.HasSuffix(entry.Name(), ".log") {
			return true
		}
	}
	return false
}
