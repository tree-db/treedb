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

	// Per-process memory bounds: strictly O(active_generations).
	leafGenerationLedgerMaxStagedPerGen = 8
	leafGenerationLedgerMaxStagedTotal  = 2048
	leafGenerationLedgerGroupedCacheMax = 256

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
type leafGenerationLedger struct {
	disabled                   atomic.Bool
	persistMu                  sync.Mutex // lock order: persistMu -> mu
	mu                         sync.RWMutex
	valid                      bool
	dirty                      bool
	version                    uint64
	loadAttempted              bool
	basis                      leafGenerationLedgerBasis
	minTrackedHistoryCommitSeq uint64
	totals                     map[uint64]leafGenerationLiveTotals
	staged                     []leafGenerationLedgerStagedRetirement
	grouped                    leafGenerationGroupedFrameScanCache
	headerBuf                  [valuelog.HeaderSize + leafGenerationMaxFramePrefixLen]byte
	offsetsBuf                 [valuelog.MaxFrameK + 1]uint32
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
	l.grouped.clear()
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
	l.grouped.clear()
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
	l.grouped.clear()
	l.version++
	l.mu.Unlock()
	return true
}

func (l *leafGenerationLedger) lookupPlanTotals(db *DB, basis leafGenerationLedgerBasis) (leafGenerationLiveScanStats, bool) {
	if l == nil || l.disabled.Load() {
		return leafGenerationLiveScanStats{}, false
	}
	l.ensureLoaded(db, basis)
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

func (l *leafGenerationLedger) resolvePtrForDeltaLocked(db *DB, state *DBState, ptr page.LeafLogPtr) (genID uint64, liveBytes int64, ok bool) {
	if state == nil || state.LeafGenerations == nil || ptr.FileID == 0 {
		return 0, 0, false
	}
	if ptr.Offset < 4 || ptr.Offset > math.MaxInt64 {
		return 0, 0, false
	}
	genID, exists := state.LeafGenerations.FileToGeneration[ptr.FileID]
	if !exists || genID == 0 {
		return 0, 0, false
	}
	recordLen := ptr.RecordLength()
	if ptr.IsGrouped() {
		vptr := ptr.ValuePtr()
		key, err := groupedRecordKeyForPtr(vptr)
		if err != nil {
			return 0, 0, false
		}
		info, cached := l.grouped.get(key)
		if !cached {
			if state.ValueLogSet == nil {
				return 0, 0, false
			}
			f := state.ValueLogSet.Files[vptr.FileID]
			if f == nil || (f.File == nil && !f.IsRemote()) {
				return 0, 0, false
			}
			var decoded bool
			info, decoded, err = db.decodeLeafGenerationGroupedFrameInfo(
				&Snapshot{snapshotBody: &snapshotBody{state: state}},
				&leafGenerationScanFileState{genID: genID, source: f},
				ptr,
				recordLen,
				nil,
				l.headerBuf[:],
				l.offsetsBuf[:],
			)
			if err != nil || !decoded {
				return 0, 0, false
			}
			if info.k > 1 {
				// Copy offsets slice before caching since offsetsBuf is reused.
				info.offsets = append([]uint32(nil), info.offsets...)
				l.grouped.store(key, info)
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
		if state.ValueLogSet == nil {
			return 0, 0, false
		}
		f := state.ValueLogSet.Files[ptr.ValueLogFileID()]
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
	if !l.valid {
		return false
	}
	if oldIndexID == 0 || !newBasis.incarnation.valid() ||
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

func (db *DB) advanceLeafGenerationLedgerAfterCommit(post finalizeCommitPost) {
	l := db.existingLeafGenerationLedger()
	if l == nil {
		return
	}
	l.mu.RLock()
	valid := l.valid
	superseded := valid && post.vlogRefIndexID != 0 && l.basis.incarnation.indexID > post.vlogRefIndexID
	l.mu.RUnlock()
	if !valid || superseded {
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
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.valid {
		return
	}
	if post.vlogRefIndexID != 0 && l.basis.incarnation.indexID > post.vlogRefIndexID {
		return
	}
	if nextBasis.incarnation.indexID < l.basis.incarnation.indexID {
		return
	}
	if nextBasis.commitSeq == l.basis.commitSeq {
		if nextBasis.userRootPageID == l.basis.userRootPageID &&
			nextBasis.systemRootPageID == l.basis.systemRootPageID &&
			nextBasis.incarnation.samePhysical(l.basis.incarnation) {
			l.basis = nextBasis
			return
		}
		l.resetInvalidLocked()
		return
	}
	if nextBasis.commitSeq != l.basis.commitSeq+1 ||
		!nextBasis.incarnation.samePhysical(l.basis.incarnation) ||
		post.oldState.CommitSeq != l.basis.commitSeq ||
		post.oldState.RootPageID != l.basis.userRootPageID ||
		post.oldState.SystemRootPageID != l.basis.systemRootPageID {
		l.resetInvalidLocked()
		return
	}
	// No-op root transition: preserve totals and advance basis.
	if nextBasis.userRootPageID == l.basis.userRootPageID &&
		nextBasis.systemRootPageID == l.basis.systemRootPageID {
		l.basis = nextBasis
		l.dirty = true
		l.version++
		return
	}
	// Fail closed if any active fileID is shared across multiple generations:
	// scalar FileToGeneration cannot represent secondary memberships safely.
	if leafGenerationViewHasSharedFileID(state.LeafGenerations) || leafGenerationViewHasSharedFileID(post.oldState.LeafGenerations) {
		l.resetInvalidLocked()
		return
	}
	// Fail closed on unenumerated whole-root drops, cold root replacements,
	// collection/system-root mutations, DeleteRange, pack/rewrite/vacuum swaps.
	delta := post.vlogRefDelta
	if delta == nil || !delta.leafPtrsExact ||
		delta.leafRawIndexID != nextBasis.incarnation.indexID ||
		(post.vlogRefIndexID != 0 && delta.leafRawIndexID != post.vlogRefIndexID) ||
		delta.leafRawInput != post.oldState.RootPageID ||
		delta.leafRawOutput != nextBasis.userRootPageID ||
		nextBasis.systemRootPageID != post.oldState.SystemRootPageID {
		l.resetInvalidLocked()
		return
	}
	netAdded, netRetired := cancelMatchingLeafLogPtrs(delta.leafAddedPtrs, delta.leafRetiredPtrs)

	type genDelta struct {
		pages int64
		bytes int64
	}
	var addByGen, retByGen map[uint64]genDelta
	if len(netAdded) > 0 {
		addByGen = make(map[uint64]genDelta, 4)
		for _, ptr := range netAdded {
			genID, b, resolveOK := l.resolvePtrForDeltaLocked(db, state, ptr)
			if !resolveOK {
				l.resetInvalidLocked()
				return
			}
			d := addByGen[genID]
			d.pages++
			d.bytes += b
			addByGen[genID] = d
		}
	}
	if len(netRetired) > 0 {
		retByGen = make(map[uint64]genDelta, 4)
		// Retired pointers may live in a generation that transitioned to retiring
		// or stayed in oldState.LeafGenerations; prefer oldState first, then state.
		for _, ptr := range netRetired {
			resolveState := post.oldState
			if resolveState.LeafGenerations == nil || resolveState.LeafGenerations.FileToGeneration[ptr.FileID] == 0 {
				resolveState = state
			}
			genID, b, resolveOK := l.resolvePtrForDeltaLocked(db, resolveState, ptr)
			if !resolveOK {
				l.resetInvalidLocked()
				return
			}
			d := retByGen[genID]
			d.pages++
			d.bytes += b
			retByGen[genID] = d
		}
	}

	// Apply positive additions first, then negative retirements with underflow guard.
	if l.totals == nil && len(addByGen) > 0 {
		l.totals = make(map[uint64]leafGenerationLiveTotals, len(addByGen))
	}
	for genID, d := range addByGen {
		cur := l.totals[genID]
		cur.LivePages += int(d.pages)
		cur.LiveBytes += d.bytes
		l.totals[genID] = cur
	}
	lastReachable := l.basis.commitSeq
	for genID, d := range retByGen {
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

func (db *DB) advanceLeafGenerationLedgerManifestPublish(oldState, newState *DBState, manifest *leafGenerationManifest) {
	l := db.existingLeafGenerationLedger()
	if l == nil || oldState == nil || newState == nil {
		return
	}
	var manifestRev uint64
	if manifest != nil {
		manifestRev = manifest.ManifestRevision
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.valid {
		return
	}
	if l.basis.commitSeq == newState.CommitSeq &&
		l.basis.userRootPageID == newState.RootPageID &&
		l.basis.systemRootPageID == newState.SystemRootPageID &&
		oldState.RootPageID == newState.RootPageID &&
		oldState.SystemRootPageID == newState.SystemRootPageID {
		if newState.LeafGenerations == nil {
			l.resetInvalidLocked()
			return
		}
		for genID, t := range l.totals {
			if t.LivePages <= 0 && t.LiveBytes <= 0 {
				continue
			}
			if _, exists := newState.LeafGenerations.Generations[genID]; !exists {
				l.resetInvalidLocked()
				return
			}
		}
		l.basis.leafGenerationStateVersion = newState.LeafGenerationStateVersion
		l.basis.manifestRevision = manifestRev
		l.dirty = true
		l.version++
		return
	}
	l.resetInvalidLocked()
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
	db.syncLeafGenerationLedgerManifestRevision()
	l := db.existingLeafGenerationLedger()
	if l == nil {
		return
	}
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
