package db

import (
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"weak"

	"treedb.dev/engine/page"
	"treedb.dev/internal/atomicfile"
	"treedb.dev/internal/crc"
	"treedb.dev/internal/valuelog"
)

const (
	leafGenerationLedgerFileName = "leaf_gen_ledger.meta"
	leafGenerationLedgerVersion  = uint32(2)

	leafGenerationLedgerHeaderSize = 8 + // magic
		4 + // version
		4 + // flags
		8 + // commitSeq
		8 + // minTrackedHistoryCommitSeq
		8 + // userRootPageID
		8 + // systemRootPageID
		8 + // leafGenerationStateVersion
		8 + // manifestRevision
		valueLogRefIncarnationDiskSize + // physical index incarnation
		4 + // totalsCount
		4 // stagedCount
	leafGenerationLedgerEntrySize   = 24 // genID u64 | livePages i64 | liveBytes i64
	leafGenerationLedgerStagedSize  = 32 // lastReachableCommitSeq u64 | genID u64 | pages i64 | bytes i64
	leafGenerationLedgerTrailerSize = 4  // crc32c u32

	// Persistence budget target: 1,000 generations fits comfortably under 64 KiB
	// (24 KiB with zero staged entries, ~55 KiB even with 1,000 collapsed staged
	// entries).
	leafGenerationLedgerMaxDiskBytes = 64 << 10

	// Per-process memory bounds: strictly O(active_generations), plus bounded
	// commit-order pending/catch-up queues for concurrent writes during scans.
	leafGenerationLedgerMaxStagedPerGen = 8
	leafGenerationLedgerMaxStagedTotal  = 2048
	leafGenerationLedgerGroupedCacheMax = 256
	leafGenerationLedgerMaxPendingSteps = 512
	leafGenerationLedgerMaxPendingPtrs  = 65536

	leafGenerationLedgerFlagClean = uint32(1 << 0)
)

var (
	leafGenerationLedgerMagic = [8]byte{'T', 'L', 'G', 'L', 'D', 'G', 'R', '1'}
	errLeafGenerationLedger   = errors.New("treedb: invalid or corrupt leaf generation ledger")
)

type leafGenerationLedgerBasis struct {
	commitSeq                  uint64
	userRootPageID             uint64
	systemRootPageID           uint64
	leafGenerationStateVersion uint64
	manifestRevision           uint64
	incarnation                valueLogRefIncarnation
}

func (b leafGenerationLedgerBasis) matchesLive(other leafGenerationLedgerBasis) bool {
	return b.commitSeq == other.commitSeq &&
		b.userRootPageID == other.userRootPageID &&
		b.systemRootPageID == other.systemRootPageID &&
		b.leafGenerationStateVersion == other.leafGenerationStateVersion &&
		b.incarnation.samePhysical(other.incarnation)
}

func (b leafGenerationLedgerBasis) matchesPersisted(other leafGenerationLedgerBasis) bool {
	// leafGenerationStateVersion is a process-local counter that resets on
	// reopen (analogous to indexID in valueLogRefIncarnation). Persisted
	// identity binds strictly to durable commit/roots, manifestRevision, and
	// physical index incarnation.
	return b.commitSeq == other.commitSeq &&
		b.userRootPageID == other.userRootPageID &&
		b.systemRootPageID == other.systemRootPageID &&
		b.manifestRevision == other.manifestRevision &&
		b.incarnation.samePhysical(other.incarnation)
}

type leafGenerationLedgerStagedRetirement struct {
	lastReachableCommitSeq uint64
	genID                  uint64
	pages                  int64
	bytes                  int64
}

// leafGenerationLedger maintains compact O(active_generations) live-page and
// live-byte totals for leaf_vlog generations with recoverable-horizon retirement
// staging.
//
// Soundness invariants:
//   - Positive additions (+pages, +bytes) apply immediately on commit activation.
//   - Negative retirements (-pages, -bytes) decrement visible totals immediately
//     and stage against lastReachableCommitSeq (= prior CommitSeq) so a
//     generation never drops to zero live count for GC while still reachable
//     from an unretired durable meta-page slot.
//   - minTrackedHistoryCommitSeq records the earliest CommitSeq whose
//     transitions have been witnessed continuously without gaps; GC may only
//     trust staged retirements when minRecoverableCommitSeq >= minTrackedHistoryCommitSeq.
//   - Unenumerated transitions (whole-root drop, cold root replacement,
//     DeleteRange, collection-root mutations, rewrite/pack/vacuum swaps, or
//     missing/underflowed metadata) fail closed by setting valid = false so the
//     next background pass re-seeds from one L5 reachability scan.
//   - Persists strictly as a standalone binary metadata file (leaf_gen_ledger.meta)
//     adding 0 leaf_vlog records and 0 value_vlog pointers.
type leafGenerationLedgerStep struct {
	manifestOnly                 bool
	indexID                      uint64
	commitSeq                    uint64
	oldUserRootID                uint64
	oldSysRootID                 uint64
	newUserRootID                uint64
	newSysRootID                 uint64
	oldLeafGenStateVersion       uint64
	newLeafGenStateVersion       uint64
	newManifestRevision          uint64
	oldView                      *leafGenerationView
	newView                      *leafGenerationView
	leafPtrsExact                bool
	leafPtrsMultiRoot            bool
	leafPtrsOrderedGroupVerified bool
	leafPtrsPackVerified         bool
	leafRawIndexID               uint64
	leafRawInput                 uint64
	leafRawOutput                uint64
	addedPtrs                    []page.LeafLogPtr
	retiredPtrs                  []page.LeafLogPtr
}

func (s leafGenerationLedgerStep) ptrCount() int {
	return len(s.addedPtrs) + len(s.retiredPtrs)
}

type leafGenerationSeedScanHandle struct {
	ledger *leafGenerationLedger
	once   sync.Once
}

func (h *leafGenerationSeedScanHandle) release() {
	if h == nil || h.ledger == nil {
		return
	}
	h.once.Do(func() {
		l := h.ledger
		if l.seedScanActive.Add(-1) == 0 {
			l.mu.Lock()
			if l.seedScanActive.Load() == 0 {
				l.clearCatchupLocked()
			}
			l.mu.Unlock()
		}
	})
}

type leafGenerationLedger struct {
	disabled                   atomic.Bool
	seedScanActive             atomic.Int32
	resolveMu                  sync.Mutex // outermost: serializes off-lock pointer resolution in drainPending
	persistMu                  sync.Mutex // lock order: persistMu -> mu -> groupedMu
	mu                         sync.RWMutex
	valid                      bool
	dirty                      bool
	version                    uint64
	loadAttempted              bool
	basis                      leafGenerationLedgerBasis
	minTrackedHistoryCommitSeq uint64
	totals                     map[uint64]leafGenerationLiveTotals
	staged                     []leafGenerationLedgerStagedRetirement
	pending                    []leafGenerationLedgerStep
	pendingPtrs                int
	catchup                    []leafGenerationLedgerStep
	catchupPtrs                int
	groupedMu                  sync.Mutex // leaf lock below mu: O(1) cache get/store/clear only (no I/O)
	grouped                    leafGenerationGroupedFrameScanCache
}

func (l *leafGenerationLedger) clearGroupedCache() {
	l.groupedMu.Lock()
	l.grouped.clear()
	l.groupedMu.Unlock()
}

func (l *leafGenerationLedger) beginSeedScanTracker() *leafGenerationSeedScanHandle {
	if l == nil || l.disabled.Load() {
		return nil
	}
	l.seedScanActive.Add(1)
	return &leafGenerationSeedScanHandle{ledger: l}
}

func (l *leafGenerationLedger) clearPendingLocked() {
	if len(l.pending) > 0 {
		clear(l.pending)
	}
	l.pending = nil
	l.pendingPtrs = 0
}

func (l *leafGenerationLedger) clearCatchupLocked() {
	if len(l.catchup) > 0 {
		clear(l.catchup)
	}
	l.catchup = nil
	l.catchupPtrs = 0
}

func (l *leafGenerationLedger) appendCatchupLocked(step leafGenerationLedgerStep) {
	nPtrs := step.ptrCount()
	if nPtrs > leafGenerationLedgerMaxPendingPtrs {
		l.clearCatchupLocked()
		return
	}
	drop := 0
	dropPtrs := 0
	for drop < len(l.catchup) && (len(l.catchup)-drop >= leafGenerationLedgerMaxPendingSteps || l.catchupPtrs-dropPtrs+nPtrs > leafGenerationLedgerMaxPendingPtrs) {
		dropPtrs += l.catchup[drop].ptrCount()
		drop++
	}
	if drop > 0 {
		rem := len(l.catchup) - drop
		copy(l.catchup, l.catchup[drop:])
		clear(l.catchup[rem:])
		l.catchup = l.catchup[:rem]
		l.catchupPtrs -= dropPtrs
	}
	if l.catchupPtrs < 0 {
		l.catchupPtrs = 0
	}
	l.catchup = append(l.catchup, step)
	l.catchupPtrs += nPtrs
}

var leafGenerationLedgers sync.Map // map[weak.Pointer[DB]]*leafGenerationLedger

func newLeafGenerationLedger() *leafGenerationLedger {
	return &leafGenerationLedger{
		grouped: newLeafGenerationGroupedFrameScanCache(leafGenerationLedgerGroupedCacheMax),
	}
}

func (db *DB) leafGenerationLedger() *leafGenerationLedger {
	if db == nil || !db.indexOuterLeavesInValueLog {
		return nil
	}
	key := weak.Make(db)
	if v, ok := leafGenerationLedgers.Load(key); ok {
		return v.(*leafGenerationLedger)
	}
	l := newLeafGenerationLedger()
	v, existed := leafGenerationLedgers.LoadOrStore(key, l)
	if !existed {
		runtime.AddCleanup(db, func(k weak.Pointer[DB]) {
			leafGenerationLedgers.Delete(k)
		}, key)
	}
	return v.(*leafGenerationLedger)
}

func (db *DB) existingLeafGenerationLedger() *leafGenerationLedger {
	if db == nil || !db.indexOuterLeavesInValueLog {
		return nil
	}
	v, ok := leafGenerationLedgers.Load(weak.Make(db))
	if !ok {
		return nil
	}
	return v.(*leafGenerationLedger)
}

func (db *DB) detachLeafGenerationLedger() {
	if db == nil {
		return
	}
	leafGenerationLedgers.Delete(weak.Make(db))
}

func (db *DB) leafGenerationLedgerPath() string {
	if db == nil || db.dir == "" {
		return ""
	}
	return filepath.Join(db.dir, leafGenerationLedgerFileName)
}

func captureLeafGenerationLedgerBasis(snap *Snapshot, manifest *leafGenerationManifest) (leafGenerationLedgerBasis, bool) {
	if snap == nil || snap.state == nil || snap.idx == nil {
		return leafGenerationLedgerBasis{}, false
	}
	inc, err := captureValueLogRefIncarnation(snap.idx)
	if err != nil {
		return leafGenerationLedgerBasis{}, false
	}
	var manifestRev uint64
	if manifest != nil {
		manifestRev = manifest.ManifestRevision
	} else if snap.state.LeafGenerations != nil && snap.state.LeafGenerations.sourceManifest != nil {
		manifestRev = snap.state.LeafGenerations.sourceManifest.ManifestRevision
	}
	return leafGenerationLedgerBasis{
		commitSeq:                  snap.state.CommitSeq,
		userRootPageID:             snap.state.RootPageID,
		systemRootPageID:           snap.state.SystemRootPageID,
		leafGenerationStateVersion: snap.state.LeafGenerationStateVersion,
		manifestRevision:           manifestRev,
		incarnation:                inc,
	}, true
}

func (db *DB) captureCurrentLeafGenerationLedgerBasis(state *DBState) (leafGenerationLedgerBasis, bool) {
	if db == nil || state == nil {
		return leafGenerationLedgerBasis{}, false
	}
	idx := db.idx.Load()
	if idx == nil {
		return leafGenerationLedgerBasis{}, false
	}
	inc, err := captureValueLogRefIncarnation(idx)
	if err != nil {
		return leafGenerationLedgerBasis{}, false
	}
	var manifestRev uint64
	if state.LeafGenerations != nil && state.LeafGenerations.sourceManifest != nil {
		manifestRev = state.LeafGenerations.sourceManifest.ManifestRevision
	} else {
		db.mu.RLock()
		if db.leafGenerationManifest != nil {
			manifestRev = db.leafGenerationManifest.ManifestRevision
		}
		db.mu.RUnlock()
	}
	return leafGenerationLedgerBasis{
		commitSeq:                  state.CommitSeq,
		userRootPageID:             state.RootPageID,
		systemRootPageID:           state.SystemRootPageID,
		leafGenerationStateVersion: state.LeafGenerationStateVersion,
		manifestRevision:           manifestRev,
		incarnation:                inc,
	}, true
}

func (l *leafGenerationLedger) ensureLoaded(db *DB, expected leafGenerationLedgerBasis) {
	if l == nil || db == nil {
		return
	}
	l.mu.RLock()
	attempted := l.loadAttempted
	l.mu.RUnlock()
	if attempted {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.loadAttempted {
		return
	}
	l.loadAttempted = true
	if l.valid {
		return
	}
	path := db.leafGenerationLedgerPath()
	if path == "" {
		return
	}
	data, err := os.ReadFile(path)
	if err != nil || len(data) == 0 || len(data) > leafGenerationLedgerMaxDiskBytes {
		return
	}
	basis, minTracked, totals, staged, err := decodeLeafGenerationLedger(data)
	if err != nil {
		return
	}
	if !basis.matchesPersisted(expected) {
		return
	}
	// Adopt the current process's in-memory leafGenerationStateVersion and
	// index incarnation (including indexID) now that durable commit/roots,
	// manifestRevision, and physical incarnation matched.
	basis.leafGenerationStateVersion = expected.leafGenerationStateVersion
	basis.incarnation = expected.incarnation
	l.basis = basis
	l.minTrackedHistoryCommitSeq = minTracked
	l.totals = totals
	l.staged = staged
	l.clearGroupedCache()
	l.valid = true
	l.dirty = false
	l.version++
}

func (l *leafGenerationLedger) resetInvalidLocked() {
	l.valid = false
	l.dirty = false
	l.basis = leafGenerationLedgerBasis{}
	l.minTrackedHistoryCommitSeq = 0
	clear(l.totals)
	l.staged = l.staged[:0]
	l.clearPendingLocked()
	l.clearGroupedCache()
	l.version++
}

func (l *leafGenerationLedger) invalidate() {
	if l == nil {
		return
	}
	l.mu.Lock()
	l.resetInvalidLocked()
	l.mu.Unlock()
}

func (l *leafGenerationLedger) isValidFor(basis leafGenerationLedgerBasis) bool {
	if l == nil {
		return false
	}
	l.mu.RLock()
	ok := l.valid && l.basis.matchesLive(basis)
	l.mu.RUnlock()
	return ok
}

var leafGenerationPlanPostScanHook struct {
	mu sync.Mutex
	fn func()
}

func registerLeafGenerationPlanPostScanHook(hook func()) func() {
	leafGenerationPlanPostScanHook.mu.Lock()
	prev := leafGenerationPlanPostScanHook.fn
	leafGenerationPlanPostScanHook.fn = hook
	leafGenerationPlanPostScanHook.mu.Unlock()
	return func() {
		leafGenerationPlanPostScanHook.mu.Lock()
		leafGenerationPlanPostScanHook.fn = prev
		leafGenerationPlanPostScanHook.mu.Unlock()
	}
}

func runLeafGenerationPlanPostScanHook() {
	leafGenerationPlanPostScanHook.mu.Lock()
	hook := leafGenerationPlanPostScanHook.fn
	leafGenerationPlanPostScanHook.mu.Unlock()
	if hook != nil {
		hook()
	}
}

func (db *DB) seedLeafGenerationLedgerIfCurrentIndex(
	snap *Snapshot,
	basis leafGenerationLedgerBasis,
	totals map[uint64]leafGenerationLiveTotals,
) bool {
	if db == nil || snap == nil || snap.state == nil || snap.idx == nil {
		return false
	}
	ledger := db.leafGenerationLedger()
	if ledger == nil {
		return false
	}
	ledger.drainPending(db)
	db.mu.RLock()
	seeded := false
	if db.idx.Load() == snap.idx {
		seeded = ledger.seedForView(basis, snap.state.LeafGenerations, totals)
	}
	db.mu.RUnlock()
	if seeded && !db.readOnly && !db.publicationPoisoned.Load() {
		db.persistLeafGenerationLedger()
	}
	return seeded
}

func (l *leafGenerationLedger) isNewerBasisLocked(basis leafGenerationLedgerBasis) bool {
	if !l.valid {
		return false
	}
	if l.basis.incarnation.indexID > basis.incarnation.indexID {
		return true
	}
	if !l.basis.incarnation.samePhysical(basis.incarnation) {
		return false
	}
	return l.basis.commitSeq > basis.commitSeq ||
		(l.basis.commitSeq == basis.commitSeq && l.basis.leafGenerationStateVersion > basis.leafGenerationStateVersion) ||
		(l.basis.commitSeq == basis.commitSeq && l.basis.leafGenerationStateVersion == basis.leafGenerationStateVersion && l.basis.manifestRevision >= basis.manifestRevision)
}

func (l *leafGenerationLedger) seedForView(basis leafGenerationLedgerBasis, view *leafGenerationView, totals map[uint64]leafGenerationLiveTotals) bool {
	if l == nil || l.disabled.Load() {
		return false
	}
	if view == nil {
		l.mu.Lock()
		if !l.isNewerBasisLocked(basis) {
			l.resetInvalidLocked()
		}
		l.mu.Unlock()
		return false
	}
	for genID, t := range totals {
		if genID == 0 || (t.LivePages <= 0 && t.LiveBytes <= 0) {
			continue
		}
		if _, exists := view.Generations[genID]; !exists {
			// Refuse to seed a ledger containing a generation absent from the
			// snapshot's active view (e.g. deleted or retiring), without
			// needlessly dropping a newer valid ledger on the current or newer incarnation.
			l.mu.Lock()
			if !l.isNewerBasisLocked(basis) {
				l.resetInvalidLocked()
			}
			l.mu.Unlock()
			return false
		}
	}
	return l.seed(basis, totals)
}

func (l *leafGenerationLedger) seed(basis leafGenerationLedgerBasis, totals map[uint64]leafGenerationLiveTotals) bool {
	if l == nil || l.disabled.Load() {
		return false
	}
	clean := make(map[uint64]leafGenerationLiveTotals, len(totals))
	for genID, t := range totals {
		if genID == 0 || (t.LivePages <= 0 && t.LiveBytes <= 0) {
			continue
		}
		clean[genID] = t
	}
	l.mu.Lock()
	// Never overwrite a valid ledger that matches or has already advanced past
	// this scan's basis on the same or a newer index incarnation (preserving
	// staged retirement history and avoiding vacuum-cutover regression).
	if l.isNewerBasisLocked(basis) {
		l.mu.Unlock()
		return false
	}
	l.loadAttempted = true
	l.valid = true
	l.dirty = true
	l.basis = basis
	l.minTrackedHistoryCommitSeq = basis.commitSeq
	l.totals = clean
	l.staged = l.staged[:0]
	l.clearPendingLocked()
	l.clearGroupedCache()
	l.version++
	l.mu.Unlock()
	return true
}

func (db *DB) pinCurrentValueLogSetForLeafLedger() (*valuelog.Set, func()) {
	if db == nil {
		return nil, func() {}
	}
	db.mu.RLock()
	state := db.state.Load()
	vlogMgr := db.valueLogManager
	var pinnedSet *valuelog.Set
	if state != nil && state.ValueLogSet != nil && vlogMgr != nil {
		vlogMgr.Acquire(state.ValueLogSet)
		pinnedSet = state.ValueLogSet
	}
	db.mu.RUnlock()
	return pinnedSet, func() {
		if pinnedSet != nil && vlogMgr != nil {
			_ = vlogMgr.Release(pinnedSet)
		}
	}
}

func (l *leafGenerationLedger) drainPending(db *DB) {
	if l == nil || db == nil || l.disabled.Load() {
		return
	}
	l.mu.RLock()
	need := l.valid && len(l.pending) > 0
	l.mu.RUnlock()
	if !need {
		return
	}
	l.resolveMu.Lock()
	defer l.resolveMu.Unlock()

	var headerBuf [valuelog.HeaderSize + leafGenerationMaxFramePrefixLen]byte
	var offsetsBuf [valuelog.MaxFrameK + 1]uint32

	const maxDrainRounds = 8
	for round := 0; round < maxDrainRounds; round++ {
		l.mu.RLock()
		if !l.valid || len(l.pending) == 0 {
			l.mu.RUnlock()
			return
		}
		startVersion := l.version
		snapshot := append([]leafGenerationLedgerStep(nil), l.pending...)
		l.mu.RUnlock()

		// Resolve all value-log frame/record sizes completely off l.mu so
		// foreground commit/manifest hooks never block on disk I/O.
		pinnedSet, release := db.pinCurrentValueLogSetForLeafLedger()
		resolved := make([]leafGenerationResolvedStep, len(snapshot))
		for i := range snapshot {
			resolved[i] = l.preResolveStepOffLock(db, pinnedSet, snapshot[i], headerBuf[:], offsetsBuf[:])
		}
		release()

		l.mu.Lock()
		if !l.valid || len(l.pending) == 0 {
			l.clearPendingLocked()
			l.mu.Unlock()
			return
		}
		if l.version != startVersion {
			l.mu.Unlock()
			continue
		}
		n := len(snapshot)
		if n > len(l.pending) {
			l.resetInvalidLocked()
			l.mu.Unlock()
			return
		}
		for i := 0; i < n; i++ {
			if !l.valid {
				break
			}
			l.applyResolvedStepLocked(resolved[i])
		}
		if l.valid {
			rem := len(l.pending) - n
			if rem == 0 {
				l.clearPendingLocked()
			} else {
				removedPtrs := 0
				for i := 0; i < n; i++ {
					removedPtrs += l.pending[i].ptrCount()
				}
				copy(l.pending, l.pending[n:])
				clear(l.pending[rem:])
				l.pending = l.pending[:rem]
				l.pendingPtrs -= removedPtrs
				if l.pendingPtrs < 0 {
					l.pendingPtrs = 0
				}
			}
		}
		more := l.valid && len(l.pending) > 0
		l.mu.Unlock()
		if !more {
			return
		}
	}
}

func (l *leafGenerationLedger) lookupPlanTotals(db *DB, basis leafGenerationLedgerBasis) (leafGenerationLiveScanStats, bool) {
	if l == nil || l.disabled.Load() {
		return leafGenerationLiveScanStats{}, false
	}
	l.ensureLoaded(db, basis)
	l.drainPending(db)
	l.mu.RLock()
	defer l.mu.RUnlock()
	if !l.valid || !l.basis.matchesLive(basis) {
		return leafGenerationLiveScanStats{}, false
	}
	return leafGenerationLiveScanStats{
		Generations: cloneLeafGenerationLiveTotalsMap(l.totals),
	}, true
}

func leafGenerationViewHasSharedFileID(view *leafGenerationView) bool {
	if view == nil {
		return false
	}
	seen := make(map[uint32]uint64, len(view.FileToGeneration))
	for genID, gen := range view.Generations {
		for _, fid := range gen.FileIDs {
			if fid == 0 {
				continue
			}
			if prev, exists := seen[fid]; exists && prev != genID {
				return true
			}
			seen[fid] = genID
		}
	}
	if view.sourceManifest != nil {
		for _, gen := range view.sourceManifest.Generations {
			if gen.State == leafGenerationStateDeleted {
				continue
			}
			for _, fid := range gen.FileIDs {
				if fid == 0 {
					continue
				}
				if prev, exists := seen[fid]; exists && prev != gen.GenerationID {
					return true
				}
				seen[fid] = gen.GenerationID
			}
		}
	}
	return false
}

func (l *leafGenerationLedger) lookupGCLiveAndRecoverable(
	db *DB,
	basis leafGenerationLedgerBasis,
	view *leafGenerationView,
	minRecoverableCommitSeq uint64,
	allMatchVisible bool,
	dryRun bool,
) (live map[uint64]struct{}, recoverable map[uint64]struct{}, ok bool) {
	if l == nil || l.disabled.Load() || view == nil || leafGenerationViewHasSharedFileID(view) {
		return nil, nil, false
	}
	l.ensureLoaded(db, basis)
	l.drainPending(db)
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.valid || !l.basis.matchesLive(basis) {
		return nil, nil, false
	}
	live = make(map[uint64]struct{}, len(l.totals))
	for genID, t := range l.totals {
		if t.LivePages <= 0 {
			continue
		}
		if _, exists := view.Generations[genID]; !exists {
			// Fail closed if the ledger claims a generation absent from the view.
			return nil, nil, false
		}
		live[genID] = struct{}{}
	}
	if allMatchVisible {
		if !dryRun && basis.commitSeq > 0 {
			l.drainStagedBeforeLocked(basis.commitSeq)
		}
		recoverable = make(map[uint64]struct{}, len(live))
		for genID := range live {
			recoverable[genID] = struct{}{}
		}
		return live, recoverable, true
	}
	if minRecoverableCommitSeq == 0 || minRecoverableCommitSeq < l.minTrackedHistoryCommitSeq {
		// Uncovered older durable slot exists prior to when ledger history began.
		return nil, nil, false
	}
	recoverable = make(map[uint64]struct{}, len(live)+len(l.staged))
	for genID := range live {
		recoverable[genID] = struct{}{}
	}
	for _, s := range l.staged {
		if s.genID == 0 || s.pages <= 0 {
			continue
		}
		if s.lastReachableCommitSeq >= minRecoverableCommitSeq {
			recoverable[s.genID] = struct{}{}
		}
	}
	if !dryRun {
		l.drainStagedBeforeLocked(minRecoverableCommitSeq)
	}
	return live, recoverable, true
}

func (l *leafGenerationLedger) drainStagedBeforeLocked(oldestRecoverable uint64) {
	if oldestRecoverable == 0 {
		return
	}
	kept := l.staged[:0]
	changed := false
	for _, s := range l.staged {
		if s.lastReachableCommitSeq < oldestRecoverable {
			changed = true
			continue
		}
		kept = append(kept, s)
	}
	l.staged = kept
	if oldestRecoverable > l.minTrackedHistoryCommitSeq {
		l.minTrackedHistoryCommitSeq = oldestRecoverable
		changed = true
	}
	if changed {
		l.dirty = true
		l.version++
	}
}

func (l *leafGenerationLedger) stageRetirementLocked(lastReachableCommitSeq uint64, genID uint64, pages int64, bytes int64) {
	if genID == 0 || (pages <= 0 && bytes <= 0) {
		return
	}
	for i := range l.staged {
		if l.staged[i].genID == genID && l.staged[i].lastReachableCommitSeq == lastReachableCommitSeq {
			l.staged[i].pages += pages
			l.staged[i].bytes += bytes
			return
		}
	}
	l.staged = append(l.staged, leafGenerationLedgerStagedRetirement{
		lastReachableCommitSeq: lastReachableCommitSeq,
		genID:                  genID,
		pages:                  pages,
		bytes:                  bytes,
	})
	l.compactStagedLocked(false)
}

func (l *leafGenerationLedger) compactStagedLocked(forcePerGen bool) {
	if !forcePerGen && len(l.staged) <= leafGenerationLedgerMaxStagedTotal {
		return
	}
	// Sound conservative compaction: merge entries for the same genID by taking
	// max(lastReachableCommitSeq) so retention is never shortened.
	byGen := make(map[uint64]leafGenerationLedgerStagedRetirement, min(len(l.staged), len(l.totals)+16))
	for _, s := range l.staged {
		if s.genID == 0 || (s.pages <= 0 && s.bytes <= 0) {
			continue
		}
		cur, exists := byGen[s.genID]
		if !exists {
			byGen[s.genID] = s
			continue
		}
		if s.lastReachableCommitSeq > cur.lastReachableCommitSeq {
			cur.lastReachableCommitSeq = s.lastReachableCommitSeq
		}
		cur.pages += s.pages
		cur.bytes += s.bytes
		byGen[s.genID] = cur
	}
	out := l.staged[:0]
	for _, s := range byGen {
		out = append(out, s)
	}
	slices.SortFunc(out, func(a, b leafGenerationLedgerStagedRetirement) int {
		if c := cmp.Compare(a.lastReachableCommitSeq, b.lastReachableCommitSeq); c != 0 {
			return c
		}
		return cmp.Compare(a.genID, b.genID)
	})
	l.staged = out
}

type leafGenDelta struct {
	pages int64
	bytes int64
}

type leafGenerationResolvedStep struct {
	step      leafGenerationLedgerStep
	resolved  bool
	resolveOK bool
	addByGen  map[uint64]leafGenDelta
	retByGen  map[uint64]leafGenDelta
}

// resolvePtrOffLock resolves a leaf pointer's generation ID and live-byte
// contribution completely outside l.mu. Only O(1) cache lookups/inserts briefly
// acquire l.groupedMu (never holding l.groupedMu across disk I/O).
func (l *leafGenerationLedger) resolvePtrOffLock(
	db *DB,
	vlogSet *valuelog.Set,
	view *leafGenerationView,
	ptr page.LeafLogPtr,
	headerBuf []byte,
	offsetsBuf []uint32,
) (genID uint64, liveBytes int64, ok bool) {
	if view == nil || ptr.FileID == 0 {
		return 0, 0, false
	}
	if ptr.Offset < 4 || ptr.Offset > math.MaxInt64 {
		return 0, 0, false
	}
	genID, exists := view.FileToGeneration[ptr.FileID]
	if !exists || genID == 0 {
		return 0, 0, false
	}
	recordLen := ptr.RecordLength()
	if ptr.IsGrouped() {
		vptr := ptr.ValuePtr()
		subIdx := ptr.GroupedSubIndex()
		if recordLen != 0 && vlogSet != nil {
			if f := vlogSet.Files[vptr.FileID]; f != nil {
				fidx := f.LeafFrameIndex()
				if fidx == nil && f.File != nil && !f.IsRemote() {
					fidx, _ = db.ensureLeafGenerationFrameIndexForFile(context.Background(), f)
				}
				if fidx != nil {
					if meta, found := fidx.Lookup(ptr.Offset, recordLen); found && meta.Grouped && subIdx < meta.K {
						if share, shareOK := meta.ByteShare(subIdx); shareOK {
							return genID, int64(share), true
						}
					}
				}
			}
		}
		key, err := groupedRecordKeyForPtr(vptr)
		if err != nil {
			return 0, 0, false
		}
		l.groupedMu.Lock()
		info, cached := l.grouped.get(key)
		l.groupedMu.Unlock()
		if !cached {
			if vlogSet == nil {
				return 0, 0, false
			}
			f := vlogSet.Files[vptr.FileID]
			if f == nil || (f.File == nil && !f.IsRemote()) {
				return 0, 0, false
			}
			var decoded bool
			state := &DBState{ValueLogSet: vlogSet, LeafGenerations: view}
			info, decoded, err = db.decodeLeafGenerationGroupedFrameInfo(
				&Snapshot{snapshotBody: &snapshotBody{state: state}},
				&leafGenerationScanFileState{genID: genID, source: f},
				ptr,
				recordLen,
				nil,
				headerBuf,
				offsetsBuf,
			)
			if err != nil || !decoded {
				return 0, 0, false
			}
			if info.k > 1 {
				// Copy offsets slice before caching since offsetsBuf is reused.
				info.offsets = append([]uint32(nil), info.offsets...)
				l.groupedMu.Lock()
				l.grouped.store(key, info)
				l.groupedMu.Unlock()
			}
		}
		if contribution, contribOK := info.liveByteContribution(uint16(ptr.GroupedSubIndex())); contribOK {
			return genID, int64(contribution), true
		}
		if info.recordLen > 0 {
			return genID, int64(info.recordLen), true
		}
		return 0, 0, false
	}
	if recordLen == 0 {
		if vlogSet == nil {
			return 0, 0, false
		}
		f := vlogSet.Files[ptr.ValueLogFileID()]
		if f == nil || (f.File == nil && !f.IsRemote()) {
			return 0, 0, false
		}
		fileState := leafGenerationScanFileState{genID: genID, source: f}
		var err error
		recordLen, err = fileState.readRecordLength(ptr)
		if err != nil {
			return 0, 0, false
		}
	}
	bytesVal := recordLen
	if bytesVal <= ^uint32(0)-4 {
		bytesVal += 4
	}
	return genID, int64(bytesVal), true
}

func (l *leafGenerationLedger) preResolveStepOffLock(
	db *DB,
	vlogSet *valuelog.Set,
	step leafGenerationLedgerStep,
	headerBuf []byte,
	offsetsBuf []uint32,
) leafGenerationResolvedStep {
	out := leafGenerationResolvedStep{step: step}
	if step.manifestOnly || (step.newUserRootID == step.oldUserRootID && step.newSysRootID == step.oldSysRootID) {
		return out
	}
	if !step.leafPtrsExact || leafGenerationViewHasSharedFileID(step.newView) || leafGenerationViewHasSharedFileID(step.oldView) {
		return out
	}
	singleUserRootOK := !step.leafPtrsMultiRoot &&
		step.newSysRootID == step.oldSysRootID &&
		step.leafRawInput == step.oldUserRootID &&
		step.leafRawOutput == step.newUserRootID
	verifiedOrderedGroupOK := step.leafPtrsOrderedGroupVerified &&
		step.newUserRootID == step.oldUserRootID
	verifiedPackOK := step.leafPtrsPackVerified &&
		step.leafRawIndexID != 0 &&
		(step.indexID == 0 || step.leafRawIndexID == step.indexID) &&
		step.leafRawInput == step.oldUserRootID &&
		step.leafRawOutput == step.newUserRootID
	if !singleUserRootOK && !verifiedOrderedGroupOK && !verifiedPackOK {
		return out
	}
	out.resolved = true
	netAdded, netRetired := cancelMatchingLeafLogPtrs(step.addedPtrs, step.retiredPtrs)
	if len(netAdded) > 0 {
		addByGen := make(map[uint64]leafGenDelta, 4)
		for _, ptr := range netAdded {
			genID, b, resolveOK := l.resolvePtrOffLock(db, vlogSet, step.newView, ptr, headerBuf, offsetsBuf)
			if !resolveOK {
				return out
			}
			d := addByGen[genID]
			d.pages++
			d.bytes += b
			addByGen[genID] = d
		}
		out.addByGen = addByGen
	}
	if len(netRetired) > 0 {
		retByGen := make(map[uint64]leafGenDelta, 4)
		for _, ptr := range netRetired {
			view := step.oldView
			if view == nil || view.FileToGeneration[ptr.FileID] == 0 {
				view = step.newView
			}
			genID, b, resolveOK := l.resolvePtrOffLock(db, vlogSet, view, ptr, headerBuf, offsetsBuf)
			if !resolveOK {
				return out
			}
			d := retByGen[genID]
			d.pages++
			d.bytes += b
			retByGen[genID] = d
		}
		out.retByGen = retByGen
	}
	out.resolveOK = true
	return out
}

func cancelMatchingLeafLogPtrs(added, retired []page.LeafLogPtr) (netAdded, netRetired []page.LeafLogPtr) {
	if len(added) == 0 || len(retired) == 0 {
		return added, retired
	}
	counts := make(map[page.LeafLogPtr]int, len(added))
	for _, p := range added {
		counts[p]++
	}
	netRetired = make([]page.LeafLogPtr, 0, len(retired))
	for _, p := range retired {
		if n := counts[p]; n > 0 {
			if n == 1 {
				delete(counts, p)
			} else {
				counts[p] = n - 1
			}
			continue
		}
		netRetired = append(netRetired, p)
	}
	if len(counts) == 0 {
		return nil, netRetired
	}
	if len(netRetired) == len(retired) {
		// Nothing cancelled; avoid reordering or allocating added slice.
		return added, retired
	}
	netAdded = make([]page.LeafLogPtr, 0, len(counts))
	for _, p := range added {
		if n := counts[p]; n > 0 {
			if n == 1 {
				delete(counts, p)
			} else {
				counts[p] = n - 1
			}
			netAdded = append(netAdded, p)
		}
	}
	return netAdded, netRetired
}

func (l *leafGenerationLedger) advanceIncarnation(
	oldIndexID uint64,
	oldCommitSeq, oldUserRootID, oldSysRootID, oldLeafGenStateVersion uint64,
	newBasis leafGenerationLedgerBasis,
) bool {
	if l == nil || l.disabled.Load() {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.clearCatchupLocked()
	if !l.valid {
		return false
	}
	if len(l.pending) > 0 ||
		oldIndexID == 0 || !newBasis.incarnation.valid() ||
		l.basis.incarnation.indexID != oldIndexID ||
		l.basis.commitSeq != oldCommitSeq ||
		l.basis.userRootPageID != oldUserRootID ||
		l.basis.systemRootPageID != oldSysRootID ||
		l.basis.leafGenerationStateVersion != oldLeafGenStateVersion ||
		(newBasis.commitSeq != oldCommitSeq && newBasis.commitSeq != oldCommitSeq+1) {
		l.resetInvalidLocked()
		return false
	}
	l.basis = newBasis
	l.dirty = true
	l.version++
	return true
}

func leafGenerationViewsHaveSameMembership(a, b *leafGenerationView) bool {
	if a == nil || b == nil {
		return a == b
	}
	if a.CurrentGenerationID != b.CurrentGenerationID || len(a.Generations) != len(b.Generations) {
		return false
	}
	if a.sourceManifest == nil || b.sourceManifest == nil || len(a.sourceManifest.Generations) != len(b.sourceManifest.Generations) {
		return false
	}
	for i := range a.sourceManifest.Generations {
		ga := a.sourceManifest.Generations[i]
		gb := b.sourceManifest.Generations[i]
		if ga.GenerationID != gb.GenerationID || ga.State != gb.State || !slices.Equal(ga.FileIDs, gb.FileIDs) {
			return false
		}
	}
	return true
}

func (db *DB) advanceLeafGenerationLedgerAfterVacuumLocked(
	oldIndexID uint64,
	oldState, newState *DBState,
	nextIncarnation valueLogRefIncarnation,
	outerLeavesChanged bool,
) bool {
	if db == nil || !db.indexOuterLeavesInValueLog {
		return false
	}
	l := db.existingLeafGenerationLedger()
	if l == nil {
		return false
	}
	if outerLeavesChanged || oldState == nil || newState == nil ||
		newState.LeafGenerations == nil || newState.LeafGenerations.sourceManifest == nil {
		l.invalidate()
		return false
	}
	return l.advanceIncarnation(
		oldIndexID,
		oldState.CommitSeq,
		oldState.RootPageID,
		oldState.SystemRootPageID,
		oldState.LeafGenerationStateVersion,
		leafGenerationLedgerBasis{
			commitSeq:                  newState.CommitSeq,
			userRootPageID:             newState.RootPageID,
			systemRootPageID:           newState.SystemRootPageID,
			leafGenerationStateVersion: newState.LeafGenerationStateVersion,
			manifestRevision:           newState.LeafGenerations.sourceManifest.ManifestRevision,
			incarnation:                nextIncarnation,
		},
	)
}

func (l *leafGenerationLedger) invalidateIfNotSuperseded(indexID uint64) {
	if l == nil {
		return
	}
	l.mu.Lock()
	if l.valid && (indexID == 0 || l.basis.incarnation.indexID <= indexID) {
		l.resetInvalidLocked()
	}
	l.mu.Unlock()
}

func leafGenerationManifestRevisionFromView(view *leafGenerationView) uint64 {
	if view != nil && view.sourceManifest != nil {
		return view.sourceManifest.ManifestRevision
	}
	return 0
}

// recordLeafGenerationLedgerCommitLocked records an activated commit in strict
// commit order under durablePublishMu with ZERO disk I/O. Actual pointer
// resolution runs outside durablePublishMu in drainPending / seedAndCatchUp.
func (db *DB) recordLeafGenerationLedgerCommitLocked(
	idx *indexGen,
	oldState, newState *DBState,
	delta *valueLogRefDelta,
) {
	if db == nil || !db.indexOuterLeavesInValueLog || idx == nil || oldState == nil || newState == nil {
		return
	}
	l := db.existingLeafGenerationLedger()
	if l == nil || l.disabled.Load() {
		return
	}
	recording := l.seedScanActive.Load() > 0
	if !recording {
		l.mu.RLock()
		valid := l.valid
		l.mu.RUnlock()
		if !valid {
			return
		}
	}
	step := leafGenerationLedgerStep{
		indexID:                idx.id,
		commitSeq:              newState.CommitSeq,
		oldUserRootID:          oldState.RootPageID,
		oldSysRootID:           oldState.SystemRootPageID,
		newUserRootID:          newState.RootPageID,
		newSysRootID:           newState.SystemRootPageID,
		oldLeafGenStateVersion: oldState.LeafGenerationStateVersion,
		newLeafGenStateVersion: newState.LeafGenerationStateVersion,
		newManifestRevision:    leafGenerationManifestRevisionFromView(newState.LeafGenerations),
		oldView:                oldState.LeafGenerations,
		newView:                newState.LeafGenerations,
	}
	if delta != nil && delta.leafPtrsExact {
		nPtrs := len(delta.leafAddedPtrs) + len(delta.leafRetiredPtrs)
		if nPtrs <= leafGenerationLedgerMaxPendingPtrs {
			step.leafPtrsExact = true
			step.leafPtrsMultiRoot = delta.leafPtrsMultiRoot
			step.leafPtrsOrderedGroupVerified = delta.leafPtrsOrderedGroupVerified
			step.leafPtrsPackVerified = delta.leafPtrsPackVerified
			step.leafRawIndexID = delta.leafRawIndexID
			step.leafRawInput = delta.leafRawInput
			step.leafRawOutput = delta.leafRawOutput
			if len(delta.leafAddedPtrs) > 0 {
				step.addedPtrs = append([]page.LeafLogPtr(nil), delta.leafAddedPtrs...)
			}
			if len(delta.leafRetiredPtrs) > 0 {
				step.retiredPtrs = append([]page.LeafLogPtr(nil), delta.leafRetiredPtrs...)
			}
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.seedScanActive.Load() > 0 {
		l.appendCatchupLocked(step)
	}
	if !l.valid {
		return
	}
	if l.basis.incarnation.indexID > idx.id {
		return
	}
	nPtrs := step.ptrCount()
	if len(l.pending) >= leafGenerationLedgerMaxPendingSteps || l.pendingPtrs+nPtrs > leafGenerationLedgerMaxPendingPtrs {
		l.resetInvalidLocked()
		return
	}
	l.pending = append(l.pending, step)
	l.pendingPtrs += nPtrs
}

// applyResolvedStepLocked applies a pre-resolved step in pure RAM under l.mu
// (zero disk I/O or external lock acquisition).
func (l *leafGenerationLedger) applyResolvedStepLocked(rs leafGenerationResolvedStep) {
	if !l.valid {
		return
	}
	step := rs.step
	if step.indexID != 0 {
		if step.indexID < l.basis.incarnation.indexID {
			return
		}
		if step.indexID > l.basis.incarnation.indexID {
			l.resetInvalidLocked()
			return
		}
	}
	if step.manifestOnly {
		if l.basis.commitSeq == step.commitSeq &&
			l.basis.userRootPageID == step.newUserRootID &&
			l.basis.systemRootPageID == step.newSysRootID &&
			step.oldUserRootID == step.newUserRootID &&
			step.oldSysRootID == step.newSysRootID &&
			step.oldLeafGenStateVersion == l.basis.leafGenerationStateVersion {
			if step.newView == nil {
				l.resetInvalidLocked()
				return
			}
			for genID, t := range l.totals {
				if t.LivePages <= 0 && t.LiveBytes <= 0 {
					continue
				}
				if _, exists := step.newView.Generations[genID]; !exists {
					l.resetInvalidLocked()
					return
				}
			}
			l.basis.leafGenerationStateVersion = step.newLeafGenStateVersion
			l.basis.manifestRevision = step.newManifestRevision
			l.dirty = true
			l.version++
			return
		}
		if step.commitSeq < l.basis.commitSeq ||
			(step.commitSeq == l.basis.commitSeq && step.newLeafGenStateVersion <= l.basis.leafGenerationStateVersion) {
			return
		}
		l.resetInvalidLocked()
		return
	}
	if step.commitSeq <= l.basis.commitSeq {
		if step.commitSeq == l.basis.commitSeq &&
			step.newUserRootID == l.basis.userRootPageID &&
			step.newSysRootID == l.basis.systemRootPageID {
			if step.newLeafGenStateVersion > l.basis.leafGenerationStateVersion {
				l.basis.leafGenerationStateVersion = step.newLeafGenStateVersion
				l.basis.manifestRevision = step.newManifestRevision
			}
			return
		}
		if step.commitSeq < l.basis.commitSeq {
			return
		}
		l.resetInvalidLocked()
		return
	}
	if step.commitSeq != l.basis.commitSeq+1 ||
		step.oldUserRootID != l.basis.userRootPageID ||
		step.oldSysRootID != l.basis.systemRootPageID ||
		step.oldLeafGenStateVersion != l.basis.leafGenerationStateVersion {
		l.resetInvalidLocked()
		return
	}
	nextBasis := l.basis
	nextBasis.commitSeq = step.commitSeq
	nextBasis.userRootPageID = step.newUserRootID
	nextBasis.systemRootPageID = step.newSysRootID
	nextBasis.leafGenerationStateVersion = step.newLeafGenStateVersion
	nextBasis.manifestRevision = step.newManifestRevision

	// No-op root transition: preserve totals and advance basis.
	if step.newUserRootID == step.oldUserRootID && step.newSysRootID == step.oldSysRootID {
		l.basis = nextBasis
		l.dirty = true
		l.version++
		return
	}
	// Fail closed if any active fileID is shared across multiple generations.
	if leafGenerationViewHasSharedFileID(step.newView) || leafGenerationViewHasSharedFileID(step.oldView) {
		l.resetInvalidLocked()
		return
	}
	if !step.leafPtrsExact || step.leafRawIndexID != l.basis.incarnation.indexID {
		l.resetInvalidLocked()
		return
	}
	singleUserRootOK := !step.leafPtrsMultiRoot &&
		step.newSysRootID == step.oldSysRootID &&
		step.leafRawInput == step.oldUserRootID &&
		step.leafRawOutput == step.newUserRootID
	verifiedOrderedGroupOK := step.leafPtrsOrderedGroupVerified &&
		step.newUserRootID == step.oldUserRootID
	verifiedPackOK := step.leafPtrsPackVerified &&
		step.leafRawInput == step.oldUserRootID &&
		step.leafRawOutput == step.newUserRootID
	if !singleUserRootOK && !verifiedOrderedGroupOK && !verifiedPackOK {
		l.resetInvalidLocked()
		return
	}
	if !rs.resolved || !rs.resolveOK {
		l.resetInvalidLocked()
		return
	}
	if l.totals == nil && len(rs.addByGen) > 0 {
		l.totals = make(map[uint64]leafGenerationLiveTotals, len(rs.addByGen))
	}
	for genID, d := range rs.addByGen {
		cur := l.totals[genID]
		cur.LivePages += int(d.pages)
		cur.LiveBytes += d.bytes
		l.totals[genID] = cur
	}
	lastReachable := l.basis.commitSeq
	for genID, d := range rs.retByGen {
		cur := l.totals[genID]
		if int64(cur.LivePages) < d.pages || cur.LiveBytes < d.bytes {
			l.resetInvalidLocked()
			return
		}
		cur.LivePages -= int(d.pages)
		cur.LiveBytes -= d.bytes
		if cur.LivePages == 0 && cur.LiveBytes == 0 {
			delete(l.totals, genID)
		} else {
			l.totals[genID] = cur
		}
		l.stageRetirementLocked(lastReachable, genID, d.pages, d.bytes)
	}
	l.basis = nextBasis
	l.dirty = true
	l.version++
}

// seedLeafGenerationLedgerAndCatchUp seeds leafGenerationLedger at seedBasis
// and replays any concurrent commit/manifest steps recorded via
// beginSeedScanTracker so the ledger converges to the live root under
// continuous writes without holding durablePublishMu or performing disk I/O
// under db.mu or l.mu.
func (db *DB) seedLeafGenerationLedgerAndCatchUp(
	ctx context.Context,
	snap *Snapshot,
	seedBasis leafGenerationLedgerBasis,
	totals map[uint64]leafGenerationLiveTotals,
) bool {
	if db == nil || snap == nil || snap.state == nil || snap.idx == nil || !db.indexOuterLeavesInValueLog {
		return false
	}
	l := db.leafGenerationLedger()
	if l == nil || l.disabled.Load() {
		return false
	}
	snapView := snap.state.LeafGenerations
	if snapView == nil {
		return false
	}
	// Drain any queued steps on an already-valid ledger first so
	// l.isNewerBasisLocked(liveBasis) preserves older minTrackedHistoryCommitSeq
	// and staged retirement entries rather than clobbering them with seedBasis.
	l.drainPending(db)
	clean := make(map[uint64]leafGenerationLiveTotals, len(totals))
	for genID, t := range totals {
		if genID == 0 || (t.LivePages <= 0 && t.LiveBytes <= 0) {
			continue
		}
		if _, exists := snapView.Generations[genID]; !exists {
			return false
		}
		clean[genID] = t
	}

	tmp := newLeafGenerationLedger()
	tmp.loadAttempted = true
	tmp.valid = true
	tmp.dirty = true
	tmp.basis = seedBasis
	tmp.minTrackedHistoryCommitSeq = seedBasis.commitSeq
	tmp.totals = clean

	var headerBuf [valuelog.HeaderSize + leafGenerationMaxFramePrefixLen]byte
	var offsetsBuf [valuelog.MaxFrameK + 1]uint32

	const maxCatchupRounds = 6
	for round := 0; round < maxCatchupRounds; round++ {
		if ctx != nil && ctx.Err() != nil {
			return false
		}
		var (
			replaySteps []leafGenerationLedgerStep
			pinnedSet   *valuelog.Set
			vlogMgr     *valuelog.Manager
			installed   bool
			abort       bool
		)
		// Canonical lock order: db.mu -> l.mu -> l.groupedMu.
		// Because commit activation, manifest publish, and vacuum cutover all
		// mutate db.idx / db.state and record ledger steps under db.mu.Lock(),
		// inspecting db.idx, db.state, and l.catchup under db.mu.RLock()+l.mu.Lock()
		// is strictly atomic with live state transitions.
		db.mu.RLock()
		if db.idx.Load() != snap.idx {
			db.mu.RUnlock()
			return false
		}
		liveState := db.state.Load()
		if liveState == nil || liveState.CommitSeq < tmp.basis.commitSeq {
			db.mu.RUnlock()
			return false
		}
		liveBasis := leafGenerationLedgerBasis{
			commitSeq:                  liveState.CommitSeq,
			userRootPageID:             liveState.RootPageID,
			systemRootPageID:           liveState.SystemRootPageID,
			leafGenerationStateVersion: liveState.LeafGenerationStateVersion,
			manifestRevision:           leafGenerationManifestRevisionFromView(liveState.LeafGenerations),
			incarnation:                seedBasis.incarnation,
		}
		l.mu.Lock()
		if l.isNewerBasisLocked(liveBasis) {
			abort = true
		} else if tmp.basis.commitSeq == liveBasis.commitSeq &&
			tmp.basis.userRootPageID == liveBasis.userRootPageID &&
			tmp.basis.systemRootPageID == liveBasis.systemRootPageID &&
			tmp.basis.leafGenerationStateVersion == liveBasis.leafGenerationStateVersion {
			tmp.basis.manifestRevision = liveBasis.manifestRevision
			l.loadAttempted = true
			l.valid = true
			l.dirty = true
			l.basis = tmp.basis
			l.minTrackedHistoryCommitSeq = tmp.minTrackedHistoryCommitSeq
			l.totals = tmp.totals
			l.staged = tmp.staged
			l.clearPendingLocked()
			l.clearGroupedCache()
			l.version++
			installed = true
		} else {
			curSeq := tmp.basis.commitSeq
			curUser := tmp.basis.userRootPageID
			curSys := tmp.basis.systemRootPageID
			curVer := tmp.basis.leafGenerationStateVersion
			for _, st := range l.catchup {
				if st.indexID != 0 && st.indexID != tmp.basis.incarnation.indexID {
					continue
				}
				if st.manifestOnly {
					if st.commitSeq == curSeq &&
						st.oldUserRootID == curUser &&
						st.oldSysRootID == curSys &&
						st.oldLeafGenStateVersion == curVer &&
						st.newLeafGenStateVersion > curVer {
						replaySteps = append(replaySteps, st)
						curVer = st.newLeafGenStateVersion
					}
					continue
				}
				if st.commitSeq == curSeq+1 &&
					st.oldUserRootID == curUser &&
					st.oldSysRootID == curSys &&
					st.oldLeafGenStateVersion == curVer {
					replaySteps = append(replaySteps, st)
					curSeq = st.commitSeq
					curUser = st.newUserRootID
					curSys = st.newSysRootID
					curVer = st.newLeafGenStateVersion
					if curSeq == liveBasis.commitSeq &&
						curUser == liveBasis.userRootPageID &&
						curSys == liveBasis.systemRootPageID &&
						curVer == liveBasis.leafGenerationStateVersion {
						break
					}
				}
			}
			if curSeq != liveBasis.commitSeq ||
				curUser != liveBasis.userRootPageID ||
				curSys != liveBasis.systemRootPageID ||
				curVer != liveBasis.leafGenerationStateVersion ||
				len(replaySteps) == 0 {
				abort = true
			} else if liveState.ValueLogSet != nil && db.valueLogManager != nil {
				db.valueLogManager.Acquire(liveState.ValueLogSet)
				pinnedSet = liveState.ValueLogSet
				vlogMgr = db.valueLogManager
			}
		}
		l.mu.Unlock()
		db.mu.RUnlock()

		if installed {
			if (ctx == nil || ctx.Err() == nil) && !db.readOnly && !db.publicationPoisoned.Load() {
				db.persistLeafGenerationLedger()
			}
			return true
		}
		if abort {
			return false
		}

		// Replay the contiguous catch-up slice completely off db.mu and l.mu.
		for i := range replaySteps {
			rs := tmp.preResolveStepOffLock(db, pinnedSet, replaySteps[i], headerBuf[:], offsetsBuf[:])
			tmp.applyResolvedStepLocked(rs)
			if !tmp.valid {
				if pinnedSet != nil && vlogMgr != nil {
					_ = vlogMgr.Release(pinnedSet)
				}
				return false
			}
		}
		if pinnedSet != nil && vlogMgr != nil {
			_ = vlogMgr.Release(pinnedSet)
		}
	}
	return false
}

func (db *DB) advanceLeafGenerationLedgerAfterCommit(post finalizeCommitPost) {
	l := db.existingLeafGenerationLedger()
	if l == nil {
		return
	}
	l.drainPending(db)
	l.mu.RLock()
	valid := l.valid
	alreadyApplied := valid && l.basis.commitSeq >= post.commitSeq
	superseded := valid && post.vlogRefIndexID != 0 && l.basis.incarnation.indexID > post.vlogRefIndexID
	l.mu.RUnlock()
	if !valid || alreadyApplied || superseded {
		return
	}
	var (
		state     *DBState
		pinnedSet *valuelog.Set
		vlogMgr   *valuelog.Manager
	)
	db.mu.RLock()
	state = db.state.Load()
	vlogMgr = db.valueLogManager
	if state != nil && state.ValueLogSet != nil && vlogMgr != nil {
		vlogMgr.Acquire(state.ValueLogSet)
		pinnedSet = state.ValueLogSet
	}
	db.mu.RUnlock()
	if pinnedSet != nil {
		defer func() { _ = vlogMgr.Release(pinnedSet) }()
	}
	if state == nil || state.CommitSeq != post.commitSeq || post.oldState == nil {
		l.invalidateIfNotSuperseded(post.vlogRefIndexID)
		return
	}
	nextBasis, ok := db.captureCurrentLeafGenerationLedgerBasis(state)
	if !ok {
		l.invalidateIfNotSuperseded(post.vlogRefIndexID)
		return
	}
	step := leafGenerationLedgerStep{
		indexID:                nextBasis.incarnation.indexID,
		commitSeq:              nextBasis.commitSeq,
		oldUserRootID:          post.oldState.RootPageID,
		oldSysRootID:           post.oldState.SystemRootPageID,
		newUserRootID:          nextBasis.userRootPageID,
		newSysRootID:           nextBasis.systemRootPageID,
		oldLeafGenStateVersion: post.oldState.LeafGenerationStateVersion,
		newLeafGenStateVersion: nextBasis.leafGenerationStateVersion,
		newManifestRevision:    nextBasis.manifestRevision,
		oldView:                post.oldState.LeafGenerations,
		newView:                state.LeafGenerations,
	}
	if post.vlogRefDelta != nil && post.vlogRefDelta.leafPtrsExact {
		step.leafPtrsExact = true
		step.leafPtrsMultiRoot = post.vlogRefDelta.leafPtrsMultiRoot
		step.leafPtrsOrderedGroupVerified = post.vlogRefDelta.leafPtrsOrderedGroupVerified
		step.leafPtrsPackVerified = post.vlogRefDelta.leafPtrsPackVerified
		step.leafRawIndexID = post.vlogRefDelta.leafRawIndexID
		step.leafRawInput = post.vlogRefDelta.leafRawInput
		step.leafRawOutput = post.vlogRefDelta.leafRawOutput
		step.addedPtrs = post.vlogRefDelta.leafAddedPtrs
		step.retiredPtrs = post.vlogRefDelta.leafRetiredPtrs
	}
	var headerBuf [valuelog.HeaderSize + leafGenerationMaxFramePrefixLen]byte
	var offsetsBuf [valuelog.MaxFrameK + 1]uint32
	rs := l.preResolveStepOffLock(db, pinnedSet, step, headerBuf[:], offsetsBuf[:])
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.valid {
		return
	}
	if post.vlogRefIndexID != 0 && l.basis.incarnation.indexID > post.vlogRefIndexID {
		return
	}
	if !nextBasis.incarnation.samePhysical(l.basis.incarnation) {
		l.resetInvalidLocked()
		return
	}
	l.applyResolvedStepLocked(rs)
}

func (db *DB) advanceLeafGenerationLedgerManifestPublish(oldState, newState *DBState, manifest *leafGenerationManifest) {
	l := db.existingLeafGenerationLedger()
	if l == nil || oldState == nil || newState == nil {
		return
	}
	var manifestRev uint64
	if manifest != nil {
		manifestRev = manifest.ManifestRevision
	}
	var indexID uint64
	if idx := db.idx.Load(); idx != nil {
		indexID = idx.id
	}
	mStep := leafGenerationLedgerStep{
		manifestOnly:           true,
		indexID:                indexID,
		commitSeq:              newState.CommitSeq,
		oldUserRootID:          oldState.RootPageID,
		oldSysRootID:           oldState.SystemRootPageID,
		newUserRootID:          newState.RootPageID,
		newSysRootID:           newState.SystemRootPageID,
		oldLeafGenStateVersion: oldState.LeafGenerationStateVersion,
		newLeafGenStateVersion: newState.LeafGenerationStateVersion,
		newManifestRevision:    manifestRev,
		oldView:                oldState.LeafGenerations,
		newView:                newState.LeafGenerations,
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.seedScanActive.Load() > 0 {
		l.appendCatchupLocked(mStep)
	}
	if !l.valid {
		return
	}
	if len(l.pending) > 0 {
		if len(l.pending) >= leafGenerationLedgerMaxPendingSteps {
			l.resetInvalidLocked()
			return
		}
		l.pending = append(l.pending, mStep)
		return
	}
	l.applyResolvedStepLocked(leafGenerationResolvedStep{step: mStep})
}

func (db *DB) syncLeafGenerationLedgerManifestRevision() {
	l := db.existingLeafGenerationLedger()
	if l == nil {
		return
	}
	state := db.state.Load()
	if state == nil {
		return
	}
	db.mu.RLock()
	var manifestRev uint64
	if db.leafGenerationManifest != nil {
		manifestRev = db.leafGenerationManifest.ManifestRevision
	}
	db.mu.RUnlock()
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.valid &&
		l.basis.commitSeq == state.CommitSeq &&
		l.basis.userRootPageID == state.RootPageID &&
		l.basis.systemRootPageID == state.SystemRootPageID &&
		l.basis.leafGenerationStateVersion == state.LeafGenerationStateVersion {
		if l.basis.manifestRevision != manifestRev {
			l.basis.manifestRevision = manifestRev
			l.dirty = true
			l.version++
		}
	}
}

func (db *DB) persistLeafGenerationLedger() {
	if db == nil || db.readOnly || db.dir == "" || !db.indexOuterLeavesInValueLog {
		return
	}
	l := db.existingLeafGenerationLedger()
	if l == nil {
		return
	}
	l.drainPending(db)
	db.syncLeafGenerationLedgerManifestRevision()
	path := db.leafGenerationLedgerPath()
	// Serialize snapshot, atomic write, and dirty-clear so concurrent callers
	// can never write an older snapshot over a newer persisted file or skip
	// flushing stale state on Close.
	l.persistMu.Lock()
	defer l.persistMu.Unlock()
	l.mu.Lock()
	if !l.valid {
		l.mu.Unlock()
		// Remove any stale ledger on disk when invalidated at close/checkpoint.
		_ = os.Remove(path)
		return
	}
	if !l.dirty {
		l.mu.Unlock()
		return
	}
	basis := l.basis
	snapVersion := l.version
	minTracked := l.minTrackedHistoryCommitSeq
	totals := cloneLeafGenerationLiveTotalsMap(l.totals)
	staged := append([]leafGenerationLedgerStagedRetirement(nil), l.staged...)
	l.mu.Unlock()

	blob, ok := encodeLeafGenerationLedger(basis, minTracked, totals, staged)
	if !ok {
		return
	}
	if err := atomicfile.WriteNoSync(path, blob, 0o600); err != nil {
		db.reportError(err)
		return
	}
	l.mu.Lock()
	if l.valid && l.version == snapVersion && l.basis.matchesPersisted(basis) {
		l.dirty = false
	}
	l.mu.Unlock()
}

func collapseLeafGenerationLedgerStaged(staged []leafGenerationLedgerStagedRetirement) []leafGenerationLedgerStagedRetirement {
	if len(staged) == 0 {
		return nil
	}
	byGen := make(map[uint64]leafGenerationLedgerStagedRetirement, len(staged))
	for _, s := range staged {
		if s.genID == 0 || (s.pages <= 0 && s.bytes <= 0) {
			continue
		}
		cur, exists := byGen[s.genID]
		if !exists {
			byGen[s.genID] = s
			continue
		}
		if s.lastReachableCommitSeq > cur.lastReachableCommitSeq {
			cur.lastReachableCommitSeq = s.lastReachableCommitSeq
		}
		cur.pages += s.pages
		cur.bytes += s.bytes
		byGen[s.genID] = cur
	}
	out := make([]leafGenerationLedgerStagedRetirement, 0, len(byGen))
	for _, s := range byGen {
		out = append(out, s)
	}
	slices.SortFunc(out, func(a, b leafGenerationLedgerStagedRetirement) int {
		if c := cmp.Compare(a.lastReachableCommitSeq, b.lastReachableCommitSeq); c != 0 {
			return c
		}
		return cmp.Compare(a.genID, b.genID)
	})
	return out
}

func encodeLeafGenerationLedger(
	basis leafGenerationLedgerBasis,
	minTracked uint64,
	totals map[uint64]leafGenerationLiveTotals,
	staged []leafGenerationLedgerStagedRetirement,
) ([]byte, bool) {
	if !basis.incarnation.valid() {
		return nil, false
	}
	type genEntry struct {
		genID  uint64
		totals leafGenerationLiveTotals
	}
	entries := make([]genEntry, 0, len(totals))
	for genID, t := range totals {
		if genID == 0 || (t.LivePages <= 0 && t.LiveBytes <= 0) {
			continue
		}
		entries = append(entries, genEntry{genID: genID, totals: t})
	}
	slices.SortFunc(entries, func(a, b genEntry) int {
		return cmp.Compare(a.genID, b.genID)
	})

	activeStaged := make([]leafGenerationLedgerStagedRetirement, 0, len(staged))
	for _, s := range staged {
		if s.genID == 0 || (s.pages <= 0 && s.bytes <= 0) {
			continue
		}
		activeStaged = append(activeStaged, s)
	}
	calcSize := func(nEntries, nStaged int) int {
		return leafGenerationLedgerHeaderSize + nEntries*leafGenerationLedgerEntrySize + nStaged*leafGenerationLedgerStagedSize + leafGenerationLedgerTrailerSize
	}
	if calcSize(len(entries), len(activeStaged)) > leafGenerationLedgerMaxDiskBytes {
		activeStaged = collapseLeafGenerationLedgerStaged(activeStaged)
	}
	if calcSize(len(entries), len(activeStaged)) > leafGenerationLedgerMaxDiskBytes {
		return nil, false
	}
	slices.SortFunc(activeStaged, func(a, b leafGenerationLedgerStagedRetirement) int {
		if c := cmp.Compare(a.lastReachableCommitSeq, b.lastReachableCommitSeq); c != 0 {
			return c
		}
		return cmp.Compare(a.genID, b.genID)
	})

	totalSize := calcSize(len(entries), len(activeStaged))
	buf := make([]byte, 0, totalSize)
	buf = append(buf, leafGenerationLedgerMagic[:]...)
	var hdr [56]byte
	binary.LittleEndian.PutUint32(hdr[0:4], leafGenerationLedgerVersion)
	binary.LittleEndian.PutUint32(hdr[4:8], leafGenerationLedgerFlagClean)
	binary.LittleEndian.PutUint64(hdr[8:16], basis.commitSeq)
	binary.LittleEndian.PutUint64(hdr[16:24], minTracked)
	binary.LittleEndian.PutUint64(hdr[24:32], basis.userRootPageID)
	binary.LittleEndian.PutUint64(hdr[32:40], basis.systemRootPageID)
	binary.LittleEndian.PutUint64(hdr[40:48], basis.leafGenerationStateVersion)
	binary.LittleEndian.PutUint64(hdr[48:56], basis.manifestRevision)
	buf = append(buf, hdr[:]...)
	buf = appendValueLogRefIncarnation(buf, basis.incarnation)
	var counts [8]byte
	binary.LittleEndian.PutUint32(counts[0:4], uint32(len(entries)))
	binary.LittleEndian.PutUint32(counts[4:8], uint32(len(activeStaged)))
	buf = append(buf, counts[:]...)

	for _, e := range entries {
		var rec [leafGenerationLedgerEntrySize]byte
		binary.LittleEndian.PutUint64(rec[0:8], e.genID)
		binary.LittleEndian.PutUint64(rec[8:16], uint64(e.totals.LivePages))
		binary.LittleEndian.PutUint64(rec[16:24], uint64(e.totals.LiveBytes))
		buf = append(buf, rec[:]...)
	}
	for _, s := range activeStaged {
		var rec [leafGenerationLedgerStagedSize]byte
		binary.LittleEndian.PutUint64(rec[0:8], s.lastReachableCommitSeq)
		binary.LittleEndian.PutUint64(rec[8:16], s.genID)
		binary.LittleEndian.PutUint64(rec[16:24], uint64(s.pages))
		binary.LittleEndian.PutUint64(rec[24:32], uint64(s.bytes))
		buf = append(buf, rec[:]...)
	}
	sum := crc.Checksum(buf)
	var trailer [4]byte
	binary.LittleEndian.PutUint32(trailer[:], sum)
	buf = append(buf, trailer[:]...)
	return buf, true
}

func decodeLeafGenerationLedger(data []byte) (
	basis leafGenerationLedgerBasis,
	minTracked uint64,
	totals map[uint64]leafGenerationLiveTotals,
	staged []leafGenerationLedgerStagedRetirement,
	err error,
) {
	if len(data) < leafGenerationLedgerHeaderSize+leafGenerationLedgerTrailerSize {
		return basis, 0, nil, nil, errLeafGenerationLedger
	}
	payload := data[:len(data)-leafGenerationLedgerTrailerSize]
	wantCRC := binary.LittleEndian.Uint32(data[len(data)-leafGenerationLedgerTrailerSize:])
	if crc.Checksum(payload) != wantCRC {
		return basis, 0, nil, nil, errLeafGenerationLedger
	}
	if string(payload[:8]) != string(leafGenerationLedgerMagic[:]) {
		return basis, 0, nil, nil, errLeafGenerationLedger
	}
	version := binary.LittleEndian.Uint32(payload[8:12])
	flags := binary.LittleEndian.Uint32(payload[12:16])
	if version != leafGenerationLedgerVersion || flags&leafGenerationLedgerFlagClean == 0 {
		return basis, 0, nil, nil, errLeafGenerationLedger
	}
	basis.commitSeq = binary.LittleEndian.Uint64(payload[16:24])
	minTracked = binary.LittleEndian.Uint64(payload[24:32])
	basis.userRootPageID = binary.LittleEndian.Uint64(payload[32:40])
	basis.systemRootPageID = binary.LittleEndian.Uint64(payload[40:48])
	basis.leafGenerationStateVersion = binary.LittleEndian.Uint64(payload[48:56])
	basis.manifestRevision = binary.LittleEndian.Uint64(payload[56:64])
	incOff := 64
	incEnd := incOff + valueLogRefIncarnationDiskSize
	inc, incErr := decodeValueLogRefIncarnation(payload[incOff:incEnd])
	if incErr != nil {
		return basis, 0, nil, nil, errLeafGenerationLedger
	}
	basis.incarnation = inc
	totalsCount := binary.LittleEndian.Uint32(payload[incEnd : incEnd+4])
	stagedCount := binary.LittleEndian.Uint32(payload[incEnd+4 : incEnd+8])
	expectedLen := uint64(leafGenerationLedgerHeaderSize) + uint64(totalsCount)*uint64(leafGenerationLedgerEntrySize) + uint64(stagedCount)*uint64(leafGenerationLedgerStagedSize)
	if expectedLen != uint64(len(payload)) {
		return basis, 0, nil, nil, errLeafGenerationLedger
	}
	off := leafGenerationLedgerHeaderSize
	totals = make(map[uint64]leafGenerationLiveTotals, totalsCount)
	for i := uint32(0); i < totalsCount; i++ {
		genID := binary.LittleEndian.Uint64(payload[off : off+8])
		livePages := int64(binary.LittleEndian.Uint64(payload[off+8 : off+16]))
		liveBytes := int64(binary.LittleEndian.Uint64(payload[off+16 : off+24]))
		off += leafGenerationLedgerEntrySize
		if genID == 0 || livePages < 0 || liveBytes < 0 || livePages > math.MaxInt32 {
			return basis, 0, nil, nil, errLeafGenerationLedger
		}
		if livePages == 0 && liveBytes == 0 {
			continue
		}
		totals[genID] = leafGenerationLiveTotals{
			LivePages: int(livePages),
			LiveBytes: liveBytes,
		}
	}
	if stagedCount > 0 {
		staged = make([]leafGenerationLedgerStagedRetirement, 0, stagedCount)
		for i := uint32(0); i < stagedCount; i++ {
			lastReachable := binary.LittleEndian.Uint64(payload[off : off+8])
			genID := binary.LittleEndian.Uint64(payload[off+8 : off+16])
			pages := int64(binary.LittleEndian.Uint64(payload[off+16 : off+24]))
			bytesVal := int64(binary.LittleEndian.Uint64(payload[off+24 : off+32]))
			off += leafGenerationLedgerStagedSize
			if genID == 0 || pages < 0 || bytesVal < 0 {
				return basis, 0, nil, nil, errLeafGenerationLedger
			}
			if pages == 0 && bytesVal == 0 {
				continue
			}
			staged = append(staged, leafGenerationLedgerStagedRetirement{
				lastReachableCommitSeq: lastReachable,
				genID:                  genID,
				pages:                  pages,
				bytes:                  bytesVal,
			})
		}
	}
	return basis, minTracked, totals, staged, nil
}

func (db *DB) collectProtectedOnlyLeafGenerationIDs(
	ctx context.Context,
	snap *Snapshot,
	protectedRootIDs, protectedSystemRootIDs []uint64,
	session *leafGenerationResumeSession,
	pageBudget int,
) (map[uint64]struct{}, int, error) {
	if snap == nil || snap.state == nil || snap.state.LeafGenerations == nil || snap.idx == nil || snap.idx.pager == nil {
		return nil, 0, nil
	}
	seen := make(map[uint64]struct{}, len(protectedRootIDs)+len(protectedSystemRootIDs))
	seenSys := make(map[uint64]struct{}, len(protectedSystemRootIDs))
	explicit := make([]uint64, 0, len(protectedRootIDs)+len(protectedSystemRootIDs))
	addRoot := func(id uint64) {
		if id == 0 || id == snap.state.RootPageID || id == snap.state.SystemRootPageID {
			return
		}
		if _, ok := seen[id]; ok {
			return
		}
		seen[id] = struct{}{}
		explicit = append(explicit, id)
	}
	for _, id := range protectedRootIDs {
		addRoot(id)
	}
	for _, sysID := range protectedSystemRootIDs {
		if sysID == 0 || sysID == snap.state.SystemRootPageID {
			continue
		}
		if _, ok := seenSys[sysID]; ok {
			continue
		}
		seenSys[sysID] = struct{}{}
		addRoot(sysID)
		expanded, err := collectMaintenanceRootsForSystemRootWithContext(ctx, snap.idx.pager, &snap.reader, sysID)
		if err != nil {
			return nil, 0, err
		}
		for _, mroot := range expanded {
			addRoot(mroot.rootID)
		}
	}
	if len(explicit) == 0 {
		return nil, 0, nil
	}
	scan, err := db.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
		Collectors:              maintenanceReachabilityLeafFileIDs,
		ExplicitRootIDs:         explicit,
		DisableLeafSubtreeCache: true,
		resumeSession:           session,
		resumePageBudget:        pageBudget,
	})
	if err != nil {
		return nil, scan.resumeStored, err
	}
	live, err := mapLeafFileIDsToGenerations(snap.state.LeafGenerations, scan.leafFileIDs)
	return live, scan.resumeStored, err
}

func mapLeafFileIDsToGenerations(view *leafGenerationView, leafFileIDs map[uint32]struct{}) (map[uint64]struct{}, error) {
	live := make(map[uint64]struct{})
	if view == nil || len(leafFileIDs) == 0 {
		return live, nil
	}
	unresolved := make(map[uint32]struct{}, len(leafFileIDs))
	for fileID := range leafFileIDs {
		if fileID != 0 {
			unresolved[fileID] = struct{}{}
		}
	}
	if view.sourceManifest != nil {
		for _, gen := range view.sourceManifest.Generations {
			for _, fid := range gen.FileIDs {
				if _, ok := leafFileIDs[fid]; !ok {
					continue
				}
				live[gen.GenerationID] = struct{}{}
				delete(unresolved, fid)
			}
		}
	}
	for fileID := range unresolved {
		if genID, ok := view.FileToGeneration[fileID]; ok && genID != 0 {
			live[genID] = struct{}{}
			delete(unresolved, fileID)
		}
	}
	if len(unresolved) > 0 {
		for fileID := range unresolved {
			return nil, fmt.Errorf("leaf generation gc: missing generation for live leaf file %d", fileID)
		}
	}
	return live, nil
}
