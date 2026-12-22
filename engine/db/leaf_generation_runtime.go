package db

import (
	"sync"
	"sync/atomic"
)

type leafGenerationView struct {
	CurrentGenerationID uint64
	sourceManifest      *leafGenerationManifest
	GenerationOrder     []uint64
	PinRefs             []*leafGenerationPinRef
	PinSet              *leafGenerationPinSet
	Generations         map[uint64]leafGenerationViewGeneration
	FileToGeneration    map[uint32]uint64
}

type leafGenerationViewGeneration struct {
	State   string
	FileIDs []uint32
}

func newLeafGenerationView(manifest *leafGenerationManifest) *leafGenerationView {
	if manifest == nil {
		return nil
	}
	activeGenerations := 0
	fileIDs := 0
	for i := range manifest.Generations {
		gen := manifest.Generations[i]
		if gen.State == leafGenerationStateDeleted || gen.State == leafGenerationStateRetiring {
			continue
		}
		activeGenerations++
		fileIDs += len(gen.FileIDs)
	}
	view := &leafGenerationView{
		CurrentGenerationID: manifest.CurrentGenerationID,
		sourceManifest:      manifest,
		GenerationOrder:     make([]uint64, 0, activeGenerations),
		Generations:         make(map[uint64]leafGenerationViewGeneration, activeGenerations),
		FileToGeneration:    make(map[uint32]uint64, fileIDs),
	}
	var fileBacking []uint32
	if fileIDs > 0 {
		fileBacking = make([]uint32, fileIDs)
	}
	fileCursor := 0
	for i := range manifest.Generations {
		gen := manifest.Generations[i]
		if gen.State == leafGenerationStateDeleted || gen.State == leafGenerationStateRetiring {
			continue
		}
		view.GenerationOrder = append(view.GenerationOrder, gen.GenerationID)
		files := fileBacking[fileCursor : fileCursor+len(gen.FileIDs)]
		copy(files, gen.FileIDs)
		fileCursor += len(gen.FileIDs)
		view.Generations[gen.GenerationID] = leafGenerationViewGeneration{
			State:   gen.State,
			FileIDs: files,
		}
		for _, fileID := range files {
			view.FileToGeneration[fileID] = gen.GenerationID
		}
	}
	return view
}

func countLeafGenerationStatesForCounters(manifest *leafGenerationManifest) (sealed, retiring int64) {
	if manifest == nil {
		return 0, 0
	}
	for _, gen := range manifest.Generations {
		switch gen.State {
		case leafGenerationStateSealed:
			sealed++
		case leafGenerationStateRetiring:
			retiring++
		}
	}
	return sealed, retiring
}

func (db *DB) setLeafGenerationManifestLocked(manifest *leafGenerationManifest) {
	db.leafGenerationManifest = manifest
	sealed, retiring := countLeafGenerationStatesForCounters(manifest)
	db.leafGenerationSealedCount.Store(sealed)
	db.leafGenerationRetiringCount.Store(retiring)
	db.leafGenerationManifestEpoch.Add(1)
}

func (db *DB) currentLeafGenerationStateVersion() uint64 {
	if db == nil {
		return 0
	}
	if state := db.state.Load(); state != nil {
		return state.LeafGenerationStateVersion
	}
	db.mu.RLock()
	version := db.leafGenerationStateVersion
	db.mu.RUnlock()
	return version
}

func (db *DB) currentLeafGenerationView() *leafGenerationView {
	if db == nil || db.leafGenerationManifest == nil {
		return nil
	}
	return db.leafGenerationViewForManifest(db.leafGenerationManifest)
}

// currentLeafGenerationState returns a consistent (LeafGenerations,
// LeafGenerationStateVersion) pair. When visible DBState has already been
// published it reads both fields atomically from db.state.Load(); otherwise
// (e.g. during startup/recovery before the first state store) it falls back to
// reading db.leafGenerationManifest and db.leafGenerationStateVersion under
// db.mu.RLock().
func (db *DB) currentLeafGenerationState() (*leafGenerationView, uint64) {
	if db == nil {
		return nil, 0
	}
	if state := db.state.Load(); state != nil {
		return state.LeafGenerations, state.LeafGenerationStateVersion
	}
	db.mu.RLock()
	view := db.currentLeafGenerationView()
	version := db.leafGenerationStateVersion
	db.mu.RUnlock()
	return view, version
}

func (db *DB) leafGenerationViewForManifest(manifest *leafGenerationManifest) *leafGenerationView {
	if db == nil || manifest == nil {
		return nil
	}
	if state := db.state.Load(); state != nil && state.LeafGenerations != nil && state.LeafGenerations.sourceManifest == manifest {
		return state.LeafGenerations
	}
	view := newLeafGenerationView(manifest)
	if view != nil && len(view.GenerationOrder) > 0 {
		view.PinRefs = db.leafGenerationPins.refsForGenerationIDs(view.GenerationOrder)
		view.PinSet = newLeafGenerationPinSet(view.PinRefs)
		if view.PinSet != nil {
			view.PinSet.manifestRev = manifest.ManifestRevision
		}
	}
	return view
}

type leafGenerationPinRef struct {
	id    uint64
	count atomic.Int64
}

type leafGenerationPinSet struct {
	refs        []*leafGenerationPinRef
	manifestRev uint64

	mu            sync.Mutex
	holders       int64
	stale         bool
	pinned        bool
	unpinning     bool
	slowPath      atomic.Bool // monotonic false -> true in markStale under mu
	unpinPosition int
	unpinCycle    uint64
}

func newLeafGenerationPinSet(refs []*leafGenerationPinRef) *leafGenerationPinSet {
	if len(refs) == 0 {
		return nil
	}
	return &leafGenerationPinSet{refs: refs}
}

func (s *leafGenerationPinSet) retain(tracker *leafGenerationPinTracker) bool {
	if s == nil || tracker == nil {
		return false
	}
	if !s.slowPath.Load() {
		atomic.AddInt64(&s.holders, 1)
		if !s.slowPath.Load() {
			return false
		}
		// markStale raced with the fast-path increment. Our holder is already
		// counted; serialize under s.mu to repair partial unpins or install pins.
		s.mu.Lock()
		defer s.mu.Unlock()
		repaired := s.repairUnpinPrefixLocked()
		if s.stale && !s.pinned {
			tracker.pinRefs(s.refs)
			tracker.pinManifestRev(s.manifestRev)
			s.pinned = true
			return true
		}
		return repaired
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	repaired := s.repairUnpinPrefixLocked()
	atomic.AddInt64(&s.holders, 1)
	if s.stale && !s.pinned {
		tracker.pinRefs(s.refs)
		tracker.pinManifestRev(s.manifestRev)
		s.pinned = true
		return true
	}
	return repaired
}

func (s *leafGenerationPinSet) release(tracker *leafGenerationPinTracker) {
	if s == nil || tracker == nil {
		return
	}
	if !s.slowPath.Load() {
		rem := atomic.AddInt64(&s.holders, -1)
		if rem < 0 {
			atomic.AddInt64(&s.holders, 1)
			return
		}
		if !s.slowPath.Load() {
			return
		}
		// markStale raced with the fast-path decrement. Finish physical unpin
		// under s.mu if no holders remain and pins were installed.
		s.finishRacedRelease(tracker)
		return
	}
	var state leafGenerationPinReleaseWork
	for {
		ready, err := s.releasePinWork(tracker, &state, nil)
		if ready || err != nil {
			return
		}
	}
}

func (s *leafGenerationPinSet) finishRacedRelease(tracker *leafGenerationPinTracker) {
	var state leafGenerationPinReleaseWork
	s.mu.Lock()
	if atomic.LoadInt64(&s.holders) != 0 || !s.pinned || s.unpinning {
		s.mu.Unlock()
		return
	}
	s.unpinCycle++
	s.unpinPosition = 0
	s.unpinning = true
	state.consumed = true
	state.cycle = s.unpinCycle
	s.mu.Unlock()
	for {
		ready, err := s.releasePinWork(tracker, &state, nil)
		if ready || err != nil {
			return
		}
	}
}

func (s *leafGenerationPinSet) markStale(tracker *leafGenerationPinTracker) {
	if s == nil || tracker == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stale {
		return
	}
	s.stale = true
	s.slowPath.Store(true)
	if atomic.LoadInt64(&s.holders) > 0 && !s.pinned {
		tracker.pinRefs(s.refs)
		tracker.pinManifestRev(s.manifestRev)
		s.pinned = true
	}
}

type leafGenerationPinTracker struct {
	mu           sync.RWMutex
	refs         map[uint64]*leafGenerationPinRef
	manifestRevs map[uint64]int64
}

func (t *leafGenerationPinTracker) pinManifestRev(rev uint64) {
	if t == nil || rev == 0 {
		return
	}
	t.mu.Lock()
	if t.manifestRevs == nil {
		t.manifestRevs = make(map[uint64]int64)
	}
	t.manifestRevs[rev]++
	t.mu.Unlock()
}

func (t *leafGenerationPinTracker) unpinManifestRev(rev uint64) {
	if t == nil || rev == 0 {
		return
	}
	t.mu.Lock()
	if n := t.manifestRevs[rev]; n <= 1 {
		delete(t.manifestRevs, rev)
	} else {
		t.manifestRevs[rev] = n - 1
	}
	t.mu.Unlock()
}

func (t *leafGenerationPinTracker) manifestRevCount(rev uint64) int64 {
	if t == nil || rev == 0 {
		return 0
	}
	t.mu.RLock()
	n := t.manifestRevs[rev]
	t.mu.RUnlock()
	return n
}

func (t *leafGenerationPinTracker) hasManifestRevPins() bool {
	if t == nil {
		return false
	}
	t.mu.RLock()
	has := len(t.manifestRevs) > 0
	t.mu.RUnlock()
	return has
}

type leafGenerationHeldPins struct {
	hasManifestRevPins bool
	manifestRevs       map[uint64]struct{}
	genIDs             map[uint64]struct{}
}

func (t *leafGenerationPinTracker) snapshotHeldPins() leafGenerationHeldPins {
	if t == nil {
		return leafGenerationHeldPins{}
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	if len(t.manifestRevs) > 0 {
		revs := make(map[uint64]struct{}, len(t.manifestRevs))
		for rev, n := range t.manifestRevs {
			if rev != 0 && n > 0 {
				revs[rev] = struct{}{}
			}
		}
		if len(revs) > 0 {
			return leafGenerationHeldPins{
				hasManifestRevPins: true,
				manifestRevs:       revs,
			}
		}
	}
	if len(t.refs) == 0 {
		return leafGenerationHeldPins{}
	}
	var gens map[uint64]struct{}
	for id, ref := range t.refs {
		if id == 0 || ref == nil || ref.count.Load() <= 0 {
			continue
		}
		if gens == nil {
			gens = make(map[uint64]struct{})
		}
		gens[id] = struct{}{}
	}
	return leafGenerationHeldPins{genIDs: gens}
}

func (h leafGenerationHeldPins) protects(m *leafGenerationManifest) bool {
	if m == nil {
		return false
	}
	if h.hasManifestRevPins {
		_, ok := h.manifestRevs[m.ManifestRevision]
		return ok
	}
	for _, gen := range m.Generations {
		if _, ok := h.genIDs[gen.GenerationID]; ok {
			return true
		}
	}
	return false
}

func (t *leafGenerationPinTracker) refsForGenerationIDs(ids []uint64) []*leafGenerationPinRef {
	if len(ids) == 0 {
		return nil
	}
	t.mu.RLock()
	allPresent := t.refs != nil
	if allPresent {
		for _, id := range ids {
			if id == 0 {
				continue
			}
			if t.refs[id] == nil {
				allPresent = false
				break
			}
		}
	}
	if allPresent {
		refs := make([]*leafGenerationPinRef, 0, len(ids))
		for _, id := range ids {
			if id == 0 {
				continue
			}
			if ref := t.refs[id]; ref != nil {
				refs = append(refs, ref)
			}
		}
		t.mu.RUnlock()
		return refs
	}
	t.mu.RUnlock()

	t.mu.Lock()
	defer t.mu.Unlock()
	if t.refs == nil {
		t.refs = make(map[uint64]*leafGenerationPinRef, len(ids))
	}
	refs := make([]*leafGenerationPinRef, 0, len(ids))
	for _, id := range ids {
		if id == 0 {
			continue
		}
		ref := t.refs[id]
		if ref == nil {
			ref = &leafGenerationPinRef{id: id}
			t.refs[id] = ref
		}
		refs = append(refs, ref)
	}
	return refs
}

func (t *leafGenerationPinTracker) lookupRefs(ids []uint64) []*leafGenerationPinRef {
	if len(ids) == 0 {
		return nil
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	if len(t.refs) == 0 {
		return nil
	}
	refs := make([]*leafGenerationPinRef, 0, len(ids))
	for _, id := range ids {
		if id == 0 {
			continue
		}
		if ref := t.refs[id]; ref != nil {
			refs = append(refs, ref)
		}
	}
	return refs
}

func (t *leafGenerationPinTracker) pin(ids []uint64) {
	t.pinRefs(t.refsForGenerationIDs(ids))
}

func (t *leafGenerationPinTracker) pinRefs(refs []*leafGenerationPinRef) {
	for _, ref := range refs {
		if ref == nil {
			continue
		}
		ref.count.Add(1)
	}
}

func (t *leafGenerationPinTracker) unpin(ids []uint64) {
	t.unpinRefs(t.lookupRefs(ids))
}

func (t *leafGenerationPinTracker) unpinRefs(refs []*leafGenerationPinRef) {
	for _, ref := range refs {
		t.unpinRef(ref)
	}
}

func (t *leafGenerationPinTracker) unpinRef(ref *leafGenerationPinRef) {
	if ref == nil {
		return
	}
	for {
		current := ref.count.Load()
		if current <= 0 {
			return
		}
		next := current - 1
		if !ref.count.CompareAndSwap(current, next) {
			continue
		}
		return
	}
}

func (t *leafGenerationPinTracker) pruneInactiveGenerationIDs(active []uint64) {
	activeSet := make(map[uint64]struct{}, len(active))
	for _, id := range active {
		if id != 0 {
			activeSet[id] = struct{}{}
		}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for id, ref := range t.refs {
		if ref == nil {
			delete(t.refs, id)
			continue
		}
		if _, ok := activeSet[id]; ok {
			continue
		}
		if ref.count.Load() == 0 {
			delete(t.refs, id)
		}
	}
}

func (t *leafGenerationPinTracker) count(id uint64) uint64 {
	if id == 0 {
		return 0
	}
	t.mu.RLock()
	ref := t.refs[id]
	t.mu.RUnlock()
	if ref == nil {
		return 0
	}
	count := ref.count.Load()
	if count <= 0 {
		return 0
	}
	return uint64(count)
}

func (db *DB) pinLeafGenerationIDs(ids []uint64) {
	if db == nil {
		return
	}
	db.leafGenerationPins.pin(ids)
}

func (db *DB) unpinLeafGenerationIDs(ids []uint64) {
	if db == nil {
		return
	}
	db.leafGenerationPins.unpin(ids)
}

func (db *DB) pinLeafGenerationRefs(refs []*leafGenerationPinRef) {
	if db == nil {
		return
	}
	db.leafGenerationPins.pinRefs(refs)
}

func (db *DB) unpinLeafGenerationRefs(refs []*leafGenerationPinRef) {
	if db == nil {
		return
	}
	db.leafGenerationPins.unpinRefs(refs)
}

func (db *DB) retainLeafGenerationPinSet(pinSet *leafGenerationPinSet) bool {
	if db == nil || pinSet == nil {
		return false
	}
	return pinSet.retain(&db.leafGenerationPins)
}

func (db *DB) releaseLeafGenerationPinSet(pinSet *leafGenerationPinSet) {
	if db == nil || pinSet == nil {
		return
	}
	pinSet.release(&db.leafGenerationPins)
}

func (db *DB) markLeafGenerationPinSetStale(pinSet *leafGenerationPinSet) {
	if db == nil || pinSet == nil {
		return
	}
	pinSet.markStale(&db.leafGenerationPins)
}

func (db *DB) leafGenerationPinCountForTesting(id uint64) uint64 {
	if db == nil {
		return 0
	}
	return db.leafGenerationPins.count(id)
}
