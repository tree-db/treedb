package db

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"weak"

	"treedb.dev/internal/freelist"
)

const (
	maxLeafGenerationResumeEntries = 16384
	maxLeafGenerationResumeBytes   = 2 << 20 // 2 MiB hard cap across GC + Plan memos
	maxLeafGenerationResumeDepth   = 2       // root (0) + depth 1 + depth 2
	maxLeafGenerationReuseRing     = 1024    // bounded per-page reuse event ring; overflow falls back to global reuseEpoch
	leafGenerationPageFilterWords  = 512     // 32,768-bit (4 KiB) Bloom filter per depth; zero false negatives

	leafGenerationResumeGCOverheadBytes   = 80
	leafGenerationResumePlanOverheadBytes = 96
	leafGenerationResumePlanItemBytes     = 24 // unsafe.Sizeof(leafGenerationResumePlanItem{})
)

type leafGenerationReuseEvent struct {
	seq    uint64
	pageID uint64
}

type leafGenerationPageFilter [leafGenerationPageFilterWords]uint64

func (f *leafGenerationPageFilter) clear() {
	clear(f[:])
}

func (f *leafGenerationPageFilter) add(pageID uint64) {
	if f == nil {
		return
	}
	h1, h2, h3 := leafGenerationPageHashes(pageID)
	f[h1>>6] |= 1 << (h1 & 63)
	f[h2>>6] |= 1 << (h2 & 63)
	f[h3>>6] |= 1 << (h3 & 63)
}

func (f *leafGenerationPageFilter) merge(other *leafGenerationPageFilter) {
	if f == nil || other == nil {
		return
	}
	for i := range f {
		f[i] |= other[i]
	}
}

func (f *leafGenerationPageFilter) maybeContains(pageID uint64) bool {
	if f == nil {
		return false
	}
	h1, h2, h3 := leafGenerationPageHashes(pageID)
	return (f[h1>>6]&(1<<(h1&63))) != 0 &&
		(f[h2>>6]&(1<<(h2&63))) != 0 &&
		(f[h3>>6]&(1<<(h3&63))) != 0
}

func leafGenerationPageHashes(pageID uint64) (uint64, uint64, uint64) {
	const mask = leafGenerationPageFilterWords*64 - 1
	x := pageID + 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	x ^= x >> 31
	h1 := x & mask
	h2 := (x >> 15) & mask
	h3 := (x >> 30) & mask
	return h1, h2, h3
}

// ErrLeafGenerationScanIncomplete indicates a bounded LeafGenerationGC or
// LeafGenerationPlan reachability slice stopped at its context deadline or
// page budget after saving completed root/depth<=2 subtree summaries into the
// pin-free resume session. Callers should continue promptly without escalating
// error backoff.
var ErrLeafGenerationScanIncomplete = errors.New("treedb: leaf generation scan incomplete")

type leafGenerationResumeGCEntry struct {
	fileIDs []uint32
	bytes   int64
	depth   uint8
}

type leafGenerationResumePlanItem struct {
	genID     uint64
	livePages int
	liveBytes int64
}

type leafGenerationResumePlanEntry struct {
	items []leafGenerationResumePlanItem
	bytes int64
	depth uint8
}

// leafGenerationResumeSession holds bounded, pin-free, reallocation-safe
// root and depth<=2 internal subtree summaries shared across bounded
// LeafGenerationGC and LeafGenerationPlan slices.
//
// Soundness invariants:
//   - Keyed by (*indexGen, pageID); switching indexGen (e.g. VacuumIndexOnline
//     cutover) detaches from the old allocator and clears all entries.
//   - Registered with Allocator.SetOnReusePage(s.onReusePage) on COW freelist
//     V1 allocators so recycled pageIDs are evicted synchronously under the
//     allocator lock before the new page can ever become visible. Never relies
//     on PostPinTracker.BornSeq(pageID).
//   - Holds zero Snapshot or RecoverableRootSet pins between slices.
//   - Lock hierarchy is strictly acyclic: bindMu -> a.mu -> mu. onReusePage
//     only acquires mu (and skips it entirely via hasEntries when empty).
type leafGenerationResumeSession struct {
	bindMu     sync.Mutex
	boundIdx   *indexGen
	boundAlloc *freelist.Allocator

	mu               sync.Mutex
	idx              *indexGen
	gc               map[uint64]leafGenerationResumeGCEntry
	plan             map[uint64]leafGenerationResumePlanEntry
	countByDepth     [maxLeafGenerationResumeDepth + 1]int
	totalEntries     int
	totalBytes       int64
	hasEntries       atomic.Bool
	planResumeActive atomic.Bool
	activeScans      atomic.Int32
	inFlightReuse    atomic.Int32
	reuseEpoch       atomic.Uint64
	reuseRing        [maxLeafGenerationReuseRing]leafGenerationReuseEvent
	reuseRingLen     int
	reuseRingPos     int
	reuseOverflowSeq uint64
	planManifestRev  uint64
}

var leafGenerationResumeSessions sync.Map // map[weak.Pointer[DB]]*leafGenerationResumeSession

func newLeafGenerationResumeSession() *leafGenerationResumeSession {
	return &leafGenerationResumeSession{}
}

func (db *DB) leafGenerationResumeSession() *leafGenerationResumeSession {
	if db == nil {
		return nil
	}
	key := weak.Make(db)
	if v, ok := leafGenerationResumeSessions.Load(key); ok {
		return v.(*leafGenerationResumeSession)
	}
	s := newLeafGenerationResumeSession()
	v, existed := leafGenerationResumeSessions.LoadOrStore(key, s)
	if !existed {
		runtime.AddCleanup(db, func(k weak.Pointer[DB]) {
			if raw, loaded := leafGenerationResumeSessions.LoadAndDelete(k); loaded {
				raw.(*leafGenerationResumeSession).detach()
			}
		}, key)
	}
	return v.(*leafGenerationResumeSession)
}

func (s *leafGenerationResumeSession) detach() {
	if s == nil {
		return
	}
	s.bindMu.Lock()
	defer s.bindMu.Unlock()
	if s.boundAlloc != nil {
		s.boundAlloc.SetOnReusePage(nil)
		s.boundAlloc = nil
	}
	s.boundIdx = nil
	s.mu.Lock()
	s.clearLocked()
	s.idx = nil
	s.mu.Unlock()
	s.planResumeActive.Store(false)
}

func (s *leafGenerationResumeSession) clearLocked() {
	clear(s.gc)
	clear(s.plan)
	s.countByDepth = [maxLeafGenerationResumeDepth + 1]int{}
	s.totalEntries = 0
	s.totalBytes = 0
	s.planManifestRev = 0
	s.reuseRingLen = 0
	s.reuseRingPos = 0
	s.reuseOverflowSeq = 0
	s.hasEntries.Store(false)
}

func (s *leafGenerationResumeSession) syncPlanManifestRevision(rev uint64) {
	if s == nil {
		return
	}
	s.mu.Lock()
	if rev > s.planManifestRev {
		for pageID, entry := range s.plan {
			delete(s.plan, pageID)
			s.totalEntries--
			s.totalBytes -= entry.bytes
			s.countByDepth[entry.depth]--
		}
		if s.totalEntries <= 0 {
			s.totalEntries = 0
			s.totalBytes = 0
			s.hasEntries.Store(false)
		}
		s.planManifestRev = rev
	}
	s.mu.Unlock()
}

func (s *leafGenerationResumeSession) prepareForIndexGen(db *DB, idx *indexGen, verifyAlways bool) bool {
	if s == nil || db == nil || idx == nil || verifyAlways {
		return false
	}
	// Never rebind SetOnReusePage onto a retired indexGen (e.g. a snapshot
	// held by RecoverableRootSet across VacuumIndexOnline cutover).
	if db.idx.Load() != idx {
		return false
	}
	alloc := idx.allocator
	if alloc == nil || alloc.COWGenerationV1() == nil {
		return false
	}
	s.bindMu.Lock()
	defer s.bindMu.Unlock()
	if db.idx.Load() != idx {
		return false
	}
	if s.boundIdx == idx && s.boundAlloc == alloc {
		return true
	}
	if s.boundAlloc != nil {
		s.boundAlloc.SetOnReusePage(nil)
		s.boundAlloc = nil
	}
	s.mu.Lock()
	s.clearLocked()
	s.idx = idx
	s.mu.Unlock()
	alloc.SetOnReusePage(s.onReusePage)
	s.boundIdx = idx
	s.boundAlloc = alloc
	s.planResumeActive.Store(false)
	return true
}

func (s *leafGenerationResumeSession) beginScan() uint64 {
	if s == nil {
		return 0
	}
	s.activeScans.Add(1)
	return s.reuseEpoch.Load()
}

func (s *leafGenerationResumeSession) endScan() {
	if s == nil {
		return
	}
	s.activeScans.Add(-1)
}

func (s *leafGenerationResumeSession) hasReusedPageSinceLocked(pageID uint64, startEpoch uint64, walked *leafGenerationPageFilter) bool {
	if s.inFlightReuse.Load() != 0 {
		return true
	}
	if s.reuseEpoch.Load() == startEpoch {
		return false
	}
	if s.reuseOverflowSeq > startEpoch {
		return true
	}
	for i := 0; i < s.reuseRingLen; i++ {
		ev := s.reuseRing[i]
		if ev.seq <= startEpoch {
			continue
		}
		if ev.pageID == pageID || (walked != nil && walked.maybeContains(ev.pageID)) {
			return true
		}
	}
	return false
}

func (s *leafGenerationResumeSession) onReusePage(pageID uint64) {
	if s == nil {
		return
	}
	s.inFlightReuse.Add(1)
	defer s.inFlightReuse.Add(-1)
	seq := s.reuseEpoch.Add(1)
	if !s.hasEntries.Load() && s.activeScans.Load() == 0 {
		return
	}
	s.mu.Lock()
	if s.activeScans.Load() > 0 {
		if s.reuseRingLen < maxLeafGenerationReuseRing {
			s.reuseRing[s.reuseRingLen] = leafGenerationReuseEvent{seq: seq, pageID: pageID}
			s.reuseRingLen++
		} else {
			evicted := s.reuseRing[s.reuseRingPos]
			if evicted.seq > s.reuseOverflowSeq {
				s.reuseOverflowSeq = evicted.seq
			}
			s.reuseRing[s.reuseRingPos] = leafGenerationReuseEvent{seq: seq, pageID: pageID}
			s.reuseRingPos++
			if s.reuseRingPos >= maxLeafGenerationReuseRing {
				s.reuseRingPos = 0
			}
		}
	}
	if entry, ok := s.gc[pageID]; ok {
		delete(s.gc, pageID)
		s.totalEntries--
		s.totalBytes -= entry.bytes
		s.countByDepth[entry.depth]--
	}
	if entry, ok := s.plan[pageID]; ok {
		delete(s.plan, pageID)
		s.totalEntries--
		s.totalBytes -= entry.bytes
		s.countByDepth[entry.depth]--
	}
	if s.totalEntries <= 0 {
		s.totalEntries = 0
		s.totalBytes = 0
		s.hasEntries.Store(false)
	}
	s.mu.Unlock()
}

func canonicalizeResumeLeafFileIDs(ids []uint32) []uint32 {
	if len(ids) == 0 {
		return nil
	}
	out := make([]uint32, 0, len(ids))
	for _, id := range ids {
		if id != 0 {
			out = append(out, id)
		}
	}
	if len(out) == 0 {
		return nil
	}
	if len(out) > 1 {
		slices.Sort(out)
		out = slices.Compact(out)
	}
	return slices.Clip(out)
}

func (s *leafGenerationResumeSession) evictOneDeeperLocked(insertDepth uint8) bool {
	if insertDepth >= maxLeafGenerationResumeDepth {
		return false
	}
	for targetDepth := uint8(maxLeafGenerationResumeDepth); targetDepth > insertDepth; targetDepth-- {
		if s.countByDepth[targetDepth] <= 0 {
			continue
		}
		for pageID, entry := range s.gc {
			if entry.depth == targetDepth {
				delete(s.gc, pageID)
				s.totalEntries--
				s.totalBytes -= entry.bytes
				s.countByDepth[targetDepth]--
				return true
			}
		}
		for pageID, entry := range s.plan {
			if entry.depth == targetDepth {
				delete(s.plan, pageID)
				s.totalEntries--
				s.totalBytes -= entry.bytes
				s.countByDepth[targetDepth]--
				return true
			}
		}
	}
	return false
}

func (s *leafGenerationResumeSession) loadGC(idx *indexGen, pageID uint64) ([]uint32, bool) {
	if s == nil || idx == nil || !s.hasEntries.Load() {
		return nil, false
	}
	s.mu.Lock()
	if s.idx != idx {
		s.mu.Unlock()
		return nil, false
	}
	entry, ok := s.gc[pageID]
	s.mu.Unlock()
	if !ok {
		return nil, false
	}
	return entry.fileIDs, true
}

func (s *leafGenerationResumeSession) storeGC(idx *indexGen, pageID uint64, depth int, rawIDs []uint32) bool {
	return s.storeGCIfEpoch(idx, pageID, depth, rawIDs, false, 0)
}

func (s *leafGenerationResumeSession) storeGCIfEpoch(idx *indexGen, pageID uint64, depth int, rawIDs []uint32, checkEpoch bool, wantEpoch uint64) bool {
	return s.storeGCInternal(idx, pageID, depth, rawIDs, checkEpoch, false, wantEpoch, nil)
}

func (s *leafGenerationResumeSession) storeGCForScan(idx *indexGen, pageID uint64, depth int, rawIDs []uint32, startEpoch uint64, walked *leafGenerationPageFilter) bool {
	return s.storeGCInternal(idx, pageID, depth, rawIDs, false, true, startEpoch, walked)
}

func (s *leafGenerationResumeSession) storeGCInternal(idx *indexGen, pageID uint64, depth int, rawIDs []uint32, checkEpoch, checkWalked bool, wantEpoch uint64, walked *leafGenerationPageFilter) bool {
	if s == nil || idx == nil || depth < 0 || depth > maxLeafGenerationResumeDepth {
		return false
	}
	ids := canonicalizeResumeLeafFileIDs(rawIDs)
	entryBytes := int64(leafGenerationResumeGCOverheadBytes) + int64(len(ids))*4
	if entryBytes > maxLeafGenerationResumeBytes/4 {
		return false
	}
	d := uint8(depth)

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.idx != idx || (checkEpoch && s.reuseEpoch.Load() != wantEpoch) || (checkWalked && s.hasReusedPageSinceLocked(pageID, wantEpoch, walked)) {
		return false
	}
	if s.gc == nil {
		s.gc = make(map[uint64]leafGenerationResumeGCEntry, 64)
	}
	if prev, exists := s.gc[pageID]; exists {
		newTotalBytes := s.totalBytes - prev.bytes + entryBytes
		if newTotalBytes > maxLeafGenerationResumeBytes {
			return false
		}
		s.countByDepth[prev.depth]--
		s.countByDepth[d]++
		s.totalBytes = newTotalBytes
		s.gc[pageID] = leafGenerationResumeGCEntry{fileIDs: ids, bytes: entryBytes, depth: d}
		return false
	}
	for s.totalEntries >= maxLeafGenerationResumeEntries || s.totalBytes+entryBytes > maxLeafGenerationResumeBytes {
		if !s.evictOneDeeperLocked(d) {
			return false
		}
	}
	s.gc[pageID] = leafGenerationResumeGCEntry{fileIDs: ids, bytes: entryBytes, depth: d}
	s.totalEntries++
	s.totalBytes += entryBytes
	s.countByDepth[d]++
	s.hasEntries.Store(true)
	if (checkEpoch && s.reuseEpoch.Load() != wantEpoch) || (checkWalked && s.hasReusedPageSinceLocked(pageID, wantEpoch, walked)) {
		// Close the false->true hasEntries transition race with onReusePage.
		delete(s.gc, pageID)
		s.totalEntries--
		s.totalBytes -= entryBytes
		s.countByDepth[d]--
		if s.totalEntries <= 0 {
			s.totalEntries = 0
			s.totalBytes = 0
			s.hasEntries.Store(false)
		}
		return false
	}
	return true
}

func (s *leafGenerationResumeSession) loadPlan(idx *indexGen, pageID uint64) (leafGenerationSubtreeStats, bool) {
	return s.loadPlanForRev(idx, pageID, false, 0)
}

func (s *leafGenerationResumeSession) loadPlanForRev(idx *indexGen, pageID uint64, checkRev bool, wantRev uint64) (leafGenerationSubtreeStats, bool) {
	if s == nil || idx == nil || !s.hasEntries.Load() {
		return nil, false
	}
	s.mu.Lock()
	if s.idx != idx || (checkRev && s.planManifestRev != wantRev) {
		s.mu.Unlock()
		return nil, false
	}
	entry, ok := s.plan[pageID]
	s.mu.Unlock()
	if !ok {
		return nil, false
	}
	if len(entry.items) == 0 {
		return nil, true
	}
	totals := make(leafGenerationSubtreeStats, len(entry.items))
	for _, item := range entry.items {
		totals[item.genID] = leafGenerationLiveTotals{
			LivePages: item.livePages,
			LiveBytes: item.liveBytes,
		}
	}
	return totals, true
}

func canonicalizeResumePlanItems(totals leafGenerationSubtreeStats) []leafGenerationResumePlanItem {
	if len(totals) == 0 {
		return nil
	}
	items := make([]leafGenerationResumePlanItem, 0, len(totals))
	for genID, t := range totals {
		items = append(items, leafGenerationResumePlanItem{
			genID:     genID,
			livePages: t.LivePages,
			liveBytes: t.LiveBytes,
		})
	}
	if len(items) > 1 {
		slices.SortFunc(items, func(a, b leafGenerationResumePlanItem) int {
			return cmp.Compare(a.genID, b.genID)
		})
	}
	return slices.Clip(items)
}

func (s *leafGenerationResumeSession) storePlan(idx *indexGen, pageID uint64, depth int, totals leafGenerationSubtreeStats) bool {
	return s.storePlanIfEpochAndRev(idx, pageID, depth, totals, false, 0, false, 0)
}

func (s *leafGenerationResumeSession) storePlanIfEpochAndRev(idx *indexGen, pageID uint64, depth int, totals leafGenerationSubtreeStats, checkEpoch bool, wantEpoch uint64, checkRev bool, wantRev uint64) bool {
	return s.storePlanInternal(idx, pageID, depth, totals, checkEpoch, false, wantEpoch, nil, checkRev, wantRev)
}

func (s *leafGenerationResumeSession) storePlanForScanAndRev(idx *indexGen, pageID uint64, depth int, totals leafGenerationSubtreeStats, startEpoch uint64, walked *leafGenerationPageFilter, checkRev bool, wantRev uint64) bool {
	return s.storePlanInternal(idx, pageID, depth, totals, false, true, startEpoch, walked, checkRev, wantRev)
}

func (s *leafGenerationResumeSession) storePlanInternal(idx *indexGen, pageID uint64, depth int, totals leafGenerationSubtreeStats, checkEpoch, checkWalked bool, wantEpoch uint64, walked *leafGenerationPageFilter, checkRev bool, wantRev uint64) bool {
	if s == nil || idx == nil || depth < 0 || depth > maxLeafGenerationResumeDepth {
		return false
	}
	items := canonicalizeResumePlanItems(totals)
	entryBytes := int64(leafGenerationResumePlanOverheadBytes) + int64(len(items))*leafGenerationResumePlanItemBytes
	if entryBytes > maxLeafGenerationResumeBytes/4 {
		return false
	}
	d := uint8(depth)

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.idx != idx || (checkEpoch && s.reuseEpoch.Load() != wantEpoch) || (checkWalked && s.hasReusedPageSinceLocked(pageID, wantEpoch, walked)) || (checkRev && s.planManifestRev != wantRev) {
		return false
	}
	if s.plan == nil {
		s.plan = make(map[uint64]leafGenerationResumePlanEntry, 64)
	}
	if prev, exists := s.plan[pageID]; exists {
		newTotalBytes := s.totalBytes - prev.bytes + entryBytes
		if newTotalBytes > maxLeafGenerationResumeBytes {
			return false
		}
		s.countByDepth[prev.depth]--
		s.countByDepth[d]++
		s.totalBytes = newTotalBytes
		s.plan[pageID] = leafGenerationResumePlanEntry{items: items, bytes: entryBytes, depth: d}
		return false
	}
	for s.totalEntries >= maxLeafGenerationResumeEntries || s.totalBytes+entryBytes > maxLeafGenerationResumeBytes {
		if !s.evictOneDeeperLocked(d) {
			return false
		}
	}
	s.plan[pageID] = leafGenerationResumePlanEntry{items: items, bytes: entryBytes, depth: d}
	s.totalEntries++
	s.totalBytes += entryBytes
	s.countByDepth[d]++
	s.hasEntries.Store(true)
	if (checkEpoch && s.reuseEpoch.Load() != wantEpoch) || (checkWalked && s.hasReusedPageSinceLocked(pageID, wantEpoch, walked)) {
		// Close the false->true hasEntries transition race with onReusePage.
		delete(s.plan, pageID)
		s.totalEntries--
		s.totalBytes -= entryBytes
		s.countByDepth[d]--
		if s.totalEntries <= 0 {
			s.totalEntries = 0
			s.totalBytes = 0
			s.hasEntries.Store(false)
		}
		return false
	}
	return true
}

func (s *leafGenerationResumeSession) hasPlanResume(idx *indexGen) bool {
	if s == nil || idx == nil || !s.planResumeActive.Load() {
		return false
	}
	s.mu.Lock()
	match := s.idx == idx
	s.mu.Unlock()
	return match
}

func (s *leafGenerationResumeSession) markPlanResumeActive(idx *indexGen) {
	if s == nil || idx == nil {
		return
	}
	s.mu.Lock()
	if s.idx == idx {
		s.planResumeActive.Store(true)
	}
	s.mu.Unlock()
}

func (s *leafGenerationResumeSession) clearPlanResumeActive(idx *indexGen) {
	if s == nil || idx == nil {
		return
	}
	s.mu.Lock()
	if s.idx == idx {
		s.planResumeActive.Store(false)
	}
	s.mu.Unlock()
}

func (s *leafGenerationResumeSession) stats() (entries int, bytes int64) {
	if s == nil {
		return 0, 0
	}
	s.mu.Lock()
	entries, bytes = s.totalEntries, s.totalBytes
	s.mu.Unlock()
	return entries, bytes
}

// leafGenerationScanIncompleteError reports bounded slice progress without
// constructing *fmt.wrapErrors (which the publication source guard tracks as
// potentially carrying DBState-bearing errors across unrelated fmt.Sprintf
// error paths).
type leafGenerationScanIncompleteError struct {
	saved            int
	pageBudget       int
	deadlineExceeded bool
}

func (e leafGenerationScanIncompleteError) Error() string {
	if e.deadlineExceeded {
		return fmt.Sprintf("%s: saved %d subtrees (%v)", ErrLeafGenerationScanIncomplete.Error(), e.saved, context.DeadlineExceeded)
	}
	return fmt.Sprintf("%s: saved %d subtrees (page budget %d)", ErrLeafGenerationScanIncomplete.Error(), e.saved, e.pageBudget)
}

func (e leafGenerationScanIncompleteError) Unwrap() error {
	if e.deadlineExceeded {
		return context.DeadlineExceeded
	}
	return nil
}

func (e leafGenerationScanIncompleteError) Is(target error) bool {
	return target == ErrLeafGenerationScanIncomplete
}

func classifyLeafGenerationGCScanError(savedSubtrees int, pageBudget int, err error) (error, bool) {
	if savedSubtrees > 0 && (errors.Is(err, ErrLeafGenerationScanIncomplete) || (errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled))) {
		if !errors.Is(err, ErrLeafGenerationScanIncomplete) {
			return makeLeafGenerationScanBudgetError(savedSubtrees, 0, pageBudget, context.DeadlineExceeded), true
		}
		return err, true
	}
	return err, false
}

func makeLeafGenerationScanBudgetError(saved int, hits uint64, pageBudget int, cause error) error {
	if errors.Is(cause, context.Canceled) {
		return cause
	}
	if saved > 0 {
		if errors.Is(cause, context.DeadlineExceeded) {
			return leafGenerationScanIncompleteError{
				saved:            saved,
				pageBudget:       pageBudget,
				deadlineExceeded: true,
			}
		}
		if cause != nil {
			return fmt.Errorf("%w: saved %d subtrees (%v)", ErrLeafGenerationScanIncomplete, saved, cause)
		}
		return leafGenerationScanIncompleteError{
			saved:      saved,
			pageBudget: pageBudget,
		}
	}
	if cause != nil {
		return cause
	}
	return fmt.Errorf("%w: page budget %d exhausted (%d memo hits)", ErrLeafGenerationScanIncomplete, pageBudget, hits)
}
