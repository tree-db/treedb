package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"sync/atomic"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/mappedresource"
	"treedb.dev/internal/vectorops"
)

const (
	// DefaultOnlineVectorDeltaMaxVectors is the default bounded capacity of the
	// contiguous float32 online delta buffer before automatic compaction triggers.
	DefaultOnlineVectorDeltaMaxVectors = 4096
	// DefaultOnlineVectorTombstoneRatio is the default base-graph tombstone ratio
	// (20%) that triggers automatic background compaction.
	DefaultOnlineVectorTombstoneRatio = 0.20

	// VectorIndexSearchPathOnlineDelta indicates a search served directly from
	// the online float32 delta buffer before any base column_graph is built.
	VectorIndexSearchPathOnlineDelta = VectorIndexSearchPath("online_delta")
	// VectorIndexSearchPathOnlineHybridHNSW indicates a search that traversed a
	// base column_graph with tombstone skipping and merged live online delta rows.
	VectorIndexSearchPathOnlineHybridHNSW = VectorIndexSearchPath("online_hybrid_hnsw")
)

func onlineBitsetContains(bits []uint64, idx int) bool {
	if idx < 0 {
		return false
	}
	word := idx >> 6
	if word >= len(bits) {
		return false
	}
	return bits[word]&(uint64(1)<<(uint(idx)&63)) != 0
}

func onlineBitsetCloneAndSet(bits []uint64, idx int) ([]uint64, bool) {
	if idx < 0 {
		return bits, false
	}
	word := idx >> 6
	mask := uint64(1) << (uint(idx) & 63)
	if word < len(bits) && bits[word]&mask != 0 {
		return bits, false
	}
	needed := word + 1
	if needed < len(bits) {
		needed = len(bits)
	}
	cloned := make([]uint64, needed)
	copy(cloned, bits)
	cloned[word] |= mask
	return cloned, true
}

func onlineVectorDeltaMaxVectorsForDef(def VectorIndexDefinition) int {
	if def.OnlineDeltaMaxVectors > 0 {
		return def.OnlineDeltaMaxVectors
	}
	return DefaultOnlineVectorDeltaMaxVectors
}

// onlineVectorDeltaBuffer is an immutable snapshot of the bounded contiguous
// float32 delta arena. Readers access it completely lock-free.
type onlineVectorDeltaBuffer struct {
	dims      int
	metric    VectorMetric
	count     int
	liveCount int
	vectors   []float32 // 3-index sliced to [:count*dims : count*dims]
	invNorms  []float32 // 3-index sliced to [:count : count]
	normSq    []float64 // 3-index sliced to [:count : count]
	docIDs    [][]byte  // 3-index sliced to [:count : count]
	slotDead  []uint64  // bitset of dead/superseded slots in [0..count)
}

func (b *onlineVectorDeltaBuffer) IsSlotDead(slot int) bool {
	if b == nil || slot < 0 || slot >= b.count {
		return true
	}
	return onlineBitsetContains(b.slotDead, slot)
}

func (b *onlineVectorDeltaBuffer) LiveCount() int {
	if b == nil {
		return 0
	}
	return b.liveCount
}

// ScoreAll scores all live vectors in the contiguous float32 delta buffer using
// SIMD batch scoring for Cosine/InnerProduct and exact squared L2 for L2.
// If allowDoc is non-nil, only documents for which allowDoc(docID) returns true
// are admitted (reused by filtered ANN routes).
func (b *onlineVectorDeltaBuffer) ScoreAll(query []float32, metric VectorMetric, topK int, allowDoc func(docID []byte) bool) ([]VectorIndexSearchResult, error) {
	if topK <= 0 {
		return nil, errors.New("collections: vector index search TopK must be positive")
	}
	if len(query) == 0 {
		return nil, errors.New("collections: vector query cannot be empty")
	}
	if err := validateFloat32Vector(query); err != nil {
		return nil, fmt.Errorf("collections: vector query: %w", err)
	}
	normalizedMetric, err := normalizeVectorMetric(metric)
	if err != nil {
		return nil, err
	}
	var queryInvNorm float32 = 1
	if normalizedMetric == VectorMetricCosine {
		queryInvNorm, err = columnVectorGraphInvNorm(query)
		if err != nil {
			return nil, fmt.Errorf("collections: cosine vector query: %w", err)
		}
	}
	if b == nil || b.liveCount == 0 || b.count == 0 {
		return nil, nil
	}
	if len(query) != b.dims {
		return nil, fmt.Errorf("collections: vector query has dimension %d, want %d", len(query), b.dims)
	}

	limit := min(topK, b.liveCount)
	results := make([]VectorIndexSearchResult, 0, limit)
	admit := func(docID []byte, score float64) {
		cand := VectorIndexSearchResult{
			ID:      docID,
			Ordinal: -1,
			Score:   score,
		}
		if len(results) == limit && compareOnlineVectorResults(cand, results[len(results)-1]) >= 0 {
			return
		}
		cand.ID = bytes.Clone(docID)
		results = appendBoundedOnlineVectorResult(results, cand, limit)
	}

	switch normalizedMetric {
	case VectorMetricCosine, VectorMetricInnerProduct:
		dots := make([]float32, b.count)
		status := vectorops.DotFloat32Strided(dots, b.vectors, query, b.count, b.dims, b.dims)
		useBatch := !status.Invalid && status.Rows == b.count
		for slot := 0; slot < b.count; slot++ {
			if onlineBitsetContains(b.slotDead, slot) {
				continue
			}
			docID := b.docIDs[slot]
			if allowDoc != nil && !allowDoc(docID) {
				continue
			}
			vec := b.vectors[slot*b.dims : (slot+1)*b.dims]
			var dot float64
			if useBatch {
				dot = float64(dots[slot])
			} else {
				dot = float64(vectorDotProductFloat32(query, vec))
			}
			if math.IsNaN(dot) || math.IsInf(dot, 0) {
				dot = columnVectorGraphNativeDotProductFloat64(query, vec)
			}
			score := dot
			if normalizedMetric == VectorMetricCosine {
				score = dot * float64(queryInvNorm) * float64(b.invNorms[slot])
			}
			if math.IsNaN(score) || math.IsInf(score, 0) {
				continue
			}
			admit(docID, score)
		}
	case VectorMetricL2:
		for slot := 0; slot < b.count; slot++ {
			if onlineBitsetContains(b.slotDead, slot) {
				continue
			}
			docID := b.docIDs[slot]
			if allowDoc != nil && !allowDoc(docID) {
				continue
			}
			vec := b.vectors[slot*b.dims : (slot+1)*b.dims]
			score := -columnVectorGraphNativeL2SquaredFloat64(query, vec)
			if math.IsNaN(score) || math.IsInf(score, 0) {
				continue
			}
			admit(docID, score)
		}
	}
	return results, nil
}

type onlineExcludedDocIDsCache struct {
	once sync.Once
	ids  map[string]struct{}
}

// onlineVectorIndexSnapshot is an immutable point-in-time view of one vector
// index online serving state (base generation + tombstones + delta buffer).
// Published via atomic.Pointer so readers never acquire a lock.
type onlineVectorIndexSnapshot struct {
	indexName           string
	def                 VectorIndexDefinition
	generation          uint64
	baseGraphGeneration uint64
	baseRowCount        int
	tombstones          []uint64
	tombstoneCount      int
	tombstonedDocIDs    map[string]struct{}
	delta               *onlineVectorDeltaBuffer
	hydrated            bool
	overflowed          bool
	excludedCache       *onlineExcludedDocIDsCache
}

// IsBaseOrdinalTombstoned reports whether a base column_graph ordinal has been
// overwritten or deleted since the base graph generation was built.
func (s *onlineVectorIndexSnapshot) IsBaseOrdinalTombstoned(ordinal int) bool {
	if s == nil {
		return false
	}
	return onlineBitsetContains(s.tombstones, ordinal)
}

// TombstoneBitset returns the immutable base-ordinal tombstone bitset (or nil).
func (s *onlineVectorIndexSnapshot) TombstoneBitset() []uint64 {
	if s == nil || s.tombstoneCount == 0 {
		return nil
	}
	return s.tombstones
}

// IsDocIDTombstoned reports whether a document ID was mutated or deleted after
// base hydration (checked without retaining a full-dataset docID->ordinal map).
func (s *onlineVectorIndexSnapshot) IsDocIDTombstoned(docID []byte) bool {
	if s == nil || len(s.tombstonedDocIDs) == 0 {
		return false
	}
	_, ok := s.tombstonedDocIDs[string(docID)]
	return ok
}

// TombstonedDocIDs returns the immutable bounded set of post-hydration
// tombstoned document IDs (or nil).
func (s *onlineVectorIndexSnapshot) TombstonedDocIDs() map[string]struct{} {
	if s == nil || len(s.tombstonedDocIDs) == 0 {
		return nil
	}
	return s.tombstonedDocIDs
}

// baseExcludedDocIDs returns a bounded set of document IDs that must be
// skipped on base HNSW top-K admission (post-hydration deletes + live delta
// replacements). Bounded by <= 2*maxDeltaVectors and cached once per immutable
// snapshot so steady-state queries perform zero map allocations.
func (s *onlineVectorIndexSnapshot) baseExcludedDocIDs() map[string]struct{} {
	if s == nil {
		return nil
	}
	if s.DeltaLiveCount() == 0 {
		return s.tombstonedDocIDs
	}
	build := func() map[string]struct{} {
		deltaLive := s.DeltaLiveCount()
		out := make(map[string]struct{}, len(s.tombstonedDocIDs)+deltaLive)
		for k := range s.tombstonedDocIDs {
			out[k] = struct{}{}
		}
		for slot := 0; slot < s.delta.count; slot++ {
			if !onlineBitsetContains(s.delta.slotDead, slot) {
				out[string(s.delta.docIDs[slot])] = struct{}{}
			}
		}
		return out
	}
	if s.excludedCache == nil {
		return build()
	}
	s.excludedCache.once.Do(func() {
		s.excludedCache.ids = build()
	})
	return s.excludedCache.ids
}

// TombstoneCount returns the number of tombstoned base graph entries.
func (s *onlineVectorIndexSnapshot) TombstoneCount() int {
	if s == nil {
		return 0
	}
	return s.tombstoneCount + len(s.tombstonedDocIDs)
}

// TombstoneRatio returns the fraction of base graph ordinals tombstoned.
func (s *onlineVectorIndexSnapshot) TombstoneRatio() float64 {
	if s == nil || s.baseRowCount <= 0 {
		return 0
	}
	return float64(s.TombstoneCount()) / float64(s.baseRowCount)
}

// TotalLiveCount returns the total number of live indexed vectors across the
// base column_graph (excluding tombstones) and the online delta buffer.
func (s *onlineVectorIndexSnapshot) TotalLiveCount() int {
	if s == nil {
		return 0
	}
	baseLive := s.baseRowCount - s.tombstoneCount
	if baseLive < 0 {
		baseLive = 0
	}
	return baseLive + s.DeltaLiveCount()
}

// DeltaLiveCount returns the number of live vectors in the online delta buffer.
func (s *onlineVectorIndexSnapshot) DeltaLiveCount() int {
	if s == nil || s.delta == nil {
		return 0
	}
	return s.delta.LiveCount()
}

// HasOnlineOverlay reports whether the snapshot has any base tombstones, live
// delta vectors, or overflow state that must be handled on top of the base graph.
func (s *onlineVectorIndexSnapshot) HasOnlineOverlay() bool {
	if s == nil {
		return false
	}
	return s.tombstoneCount > 0 || len(s.tombstonedDocIDs) > 0 || (s.delta != nil && s.delta.liveCount > 0) || s.overflowed
}

// ScoreDeltaFiltered scores live online delta vectors with an optional
// document-ID filter predicate (hook for filtered ANN routes).
func (s *onlineVectorIndexSnapshot) ScoreDeltaFiltered(query []float32, topK int, allowDoc func(docID []byte) bool) ([]VectorIndexSearchResult, error) {
	if s == nil || s.delta == nil {
		return nil, nil
	}
	return s.delta.ScoreAll(query, s.def.Metric, topK, allowDoc)
}

type onlineVectorIndexState struct {
	indexName string
	mu        sync.Mutex
	snapshot  atomic.Pointer[onlineVectorIndexSnapshot]

	def                 VectorIndexDefinition
	maxDeltaVectors     int
	baseGraphGeneration uint64
	baseRowCount        int
	tombstones          []uint64
	tombstoneCount      int
	tombstonedDocIDs    map[string]struct{}

	// Append-only contiguous arena; existing published snapshots only read
	// [:oldCount*dims], so appending at arenaCount is race-free.
	arenaVectors  []float32
	arenaInvNorms []float32
	arenaNormSq   []float64
	arenaDocIDs   [][]byte
	arenaCount    int
	arenaCap      int
	arenaSlotDead []uint64
	arenaLive     int
	docIDToSlot   map[string]int

	genSeq            uint64
	mutationEpoch     uint64
	hydrated          bool
	overflowed        bool
	compacting        atomic.Bool
	pendingCompaction atomic.Bool
	cleanBase         atomic.Pointer[onlineCleanBaseToken]
	verifiedOnline    atomic.Pointer[onlineVerifiedSnapToken]

	baseQuantizedMu              sync.Mutex
	baseQuantized                *onlineBaseQuantizedView
	baseQuantizedInvalidateEpoch uint64
	baseQuantizedRetiring        map[chan struct{}]struct{} // guarded by cs.baseQuantizedRetireMu
	baseQuantizedRetireNotify    chan struct{}              // guarded by cs.baseQuantizedRetireMu; closed & cleared on every retirement completion
}

type onlineCleanBaseToken struct {
	commitSeq  uint64
	systemRoot uint64
	status     VectorIndexStatus
}

type onlineVerifiedSnapToken struct {
	commitSeq  uint64
	systemRoot uint64
	snapGen    uint64
	status     VectorIndexStatus
}

type onlineBaseQuantizedView struct {
	mu                  sync.RWMutex
	baseGraphGeneration uint64
	schemaGeneration    uint64
	cipherStamp         columnAssetCipherStamp
	reader              *columnVectorGraphPhysicalRowReader
	lifecyclePin        *ColumnAssetLifecyclePinSet
	routeStats          vectorIndexSearchRouteStats
	closed              bool
}

func (v *onlineBaseQuantizedView) close() error {
	if v == nil {
		return nil
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return nil
	}
	v.closed = true
	var closeErr error
	if v.reader != nil {
		closeErr = errors.Join(closeErr, v.reader.Close())
		v.reader = nil
	}
	if v.lifecyclePin != nil {
		closeErr = errors.Join(closeErr, v.lifecyclePin.Close())
		v.lifecyclePin = nil
	}
	return closeErr
}

func (s *onlineVectorIndexState) closeBaseQuantizedView() error {
	return s.closeBaseQuantizedViewWithTracker(nil)
}

func (s *onlineVectorIndexState) closeBaseQuantizedViewWithTracker(cs *onlineVectorCollectionState) error {
	if s == nil {
		return nil
	}
	s.baseQuantizedMu.Lock()
	s.baseQuantizedInvalidateEpoch++
	old := s.baseQuantized
	s.baseQuantized = nil
	var finish func()
	if old != nil && cs != nil {
		finish = cs.registerBaseQuantizedViewRetirement(s)
	}
	s.baseQuantizedMu.Unlock()
	if finish != nil {
		defer finish()
	}
	return old.close()
}

func newOnlineVectorIndexState(def VectorIndexDefinition) *onlineVectorIndexState {
	s := &onlineVectorIndexState{
		indexName:       def.Name,
		def:             def,
		maxDeltaVectors: onlineVectorDeltaMaxVectorsForDef(def),
		docIDToSlot:     make(map[string]int),
	}
	s.publishLocked()
	return s
}

func (s *onlineVectorIndexState) ensureArenaCapacityLocked(additional int) {
	dims := s.def.Dimensions
	if dims <= 0 {
		return
	}
	needed := s.arenaCount + additional
	if needed <= s.arenaCap {
		return
	}
	liveNeeded := s.arenaLive + additional
	nextCap := s.arenaCap
	if nextCap < 64 {
		nextCap = 64
	}
	for nextCap < liveNeeded {
		nextCap *= 2
	}
	newVectors := make([]float32, nextCap*dims)
	newInvNorms := make([]float32, nextCap)
	newNormSq := make([]float64, nextCap)
	newDocIDs := make([][]byte, nextCap)
	newDocIDToSlot := make(map[string]int, liveNeeded)

	dstSlot := 0
	for srcSlot := 0; srcSlot < s.arenaCount; srcSlot++ {
		if onlineBitsetContains(s.arenaSlotDead, srcSlot) {
			continue
		}
		copy(newVectors[dstSlot*dims:(dstSlot+1)*dims], s.arenaVectors[srcSlot*dims:(srcSlot+1)*dims])
		newInvNorms[dstSlot] = s.arenaInvNorms[srcSlot]
		newNormSq[dstSlot] = s.arenaNormSq[srcSlot]
		newDocIDs[dstSlot] = s.arenaDocIDs[srcSlot]
		newDocIDToSlot[string(newDocIDs[dstSlot])] = dstSlot
		dstSlot++
	}
	s.arenaVectors = newVectors
	s.arenaInvNorms = newInvNorms
	s.arenaNormSq = newNormSq
	s.arenaDocIDs = newDocIDs
	s.arenaCount = dstSlot
	s.arenaCap = nextCap
	s.arenaSlotDead = nil
	s.arenaLive = dstSlot
	s.docIDToSlot = newDocIDToSlot
}

func (s *onlineVectorIndexState) clearDeltaArenaLocked() {
	s.arenaVectors = nil
	s.arenaInvNorms = nil
	s.arenaNormSq = nil
	s.arenaDocIDs = nil
	s.arenaCount = 0
	s.arenaCap = 0
	s.arenaSlotDead = nil
	s.arenaLive = 0
	s.docIDToSlot = make(map[string]int)
}

func (s *onlineVectorIndexState) addTombstonedDocIDLocked(key string) bool {
	if s.baseRowCount <= 0 {
		return false
	}
	if _, exists := s.tombstonedDocIDs[key]; exists {
		return false
	}
	if s.maxDeltaVectors > 0 && len(s.tombstonedDocIDs) >= s.maxDeltaVectors {
		s.overflowed = true
		s.tombstonedDocIDs = nil
		s.clearDeltaArenaLocked()
		return true
	}
	cloned := make(map[string]struct{}, len(s.tombstonedDocIDs)+1)
	for k := range s.tombstonedDocIDs {
		cloned[k] = struct{}{}
	}
	cloned[key] = struct{}{}
	s.tombstonedDocIDs = cloned
	return true
}

func (s *onlineVectorIndexState) upsertLocked(docID []byte, vector []float32, enforceBound bool) bool {
	dims := s.def.Dimensions
	if dims <= 0 || len(vector) != dims {
		return s.deleteLocked(docID)
	}
	if err := validateFloat32Vector(vector); err != nil {
		return s.deleteLocked(docID)
	}
	normSq := vectorNormSquared(vector)
	var invNorm float32 = 1
	if s.def.Metric == VectorMetricCosine {
		if normSq == 0 || math.IsNaN(normSq) || math.IsInf(normSq, 0) {
			return s.deleteLocked(docID)
		}
		inv := 1 / math.Sqrt(normSq)
		if math.IsNaN(inv) || math.IsInf(inv, 0) || inv > math.MaxFloat32 {
			return s.deleteLocked(docID)
		}
		invNorm = float32(inv)
	}

	if s.overflowed {
		return false
	}

	key := string(docID)
	_, alreadyInDelta := s.docIDToSlot[key]
	if enforceBound && s.maxDeltaVectors > 0 && !alreadyInDelta && s.arenaLive >= s.maxDeltaVectors {
		s.overflowed = true
		s.tombstonedDocIDs = nil
		s.clearDeltaArenaLocked()
		return true
	}

	// Live delta entries are checked alongside tombstonedDocIDs during base
	// HNSW traversal, so upserts do not need to inflate tombstonedDocIDs.
	if oldSlot, ok := s.docIDToSlot[key]; ok {
		var changed bool
		s.arenaSlotDead, changed = onlineBitsetCloneAndSet(s.arenaSlotDead, oldSlot)
		if changed {
			s.arenaLive--
		}
	}
	s.ensureArenaCapacityLocked(1)
	slot := s.arenaCount
	copy(s.arenaVectors[slot*dims:(slot+1)*dims], vector)
	s.arenaInvNorms[slot] = invNorm
	s.arenaNormSq[slot] = normSq
	ownedID := bytes.Clone(docID)
	s.arenaDocIDs[slot] = ownedID
	s.docIDToSlot[string(ownedID)] = slot
	s.arenaCount++
	s.arenaLive++
	return true
}

func (s *onlineVectorIndexState) deleteLocked(docID []byte) bool {
	key := string(docID)
	mutated := false
	if s.baseRowCount > 0 {
		if s.addTombstonedDocIDLocked(key) {
			mutated = true
		}
		if s.overflowed {
			return true
		}
	}
	if oldSlot, ok := s.docIDToSlot[key]; ok {
		var changed bool
		s.arenaSlotDead, changed = onlineBitsetCloneAndSet(s.arenaSlotDead, oldSlot)
		if changed {
			s.arenaLive--
			mutated = true
		}
		delete(s.docIDToSlot, key)
	}
	return mutated
}

func (s *onlineVectorIndexState) compactDeltaArenaLocked() {
	dims := s.def.Dimensions
	if dims <= 0 || s.arenaLive == s.arenaCount {
		return
	}
	if s.arenaLive == 0 {
		s.arenaVectors = nil
		s.arenaInvNorms = nil
		s.arenaNormSq = nil
		s.arenaDocIDs = nil
		s.arenaCount = 0
		s.arenaCap = 0
		s.arenaSlotDead = nil
		s.docIDToSlot = make(map[string]int)
		return
	}
	nextCap := 64
	for nextCap < s.arenaLive {
		nextCap *= 2
	}
	newVectors := make([]float32, nextCap*dims)
	newInvNorms := make([]float32, nextCap)
	newNormSq := make([]float64, nextCap)
	newDocIDs := make([][]byte, nextCap)
	newDocIDToSlot := make(map[string]int, s.arenaLive)
	dst := 0
	for src := 0; src < s.arenaCount; src++ {
		if onlineBitsetContains(s.arenaSlotDead, src) {
			continue
		}
		copy(newVectors[dst*dims:(dst+1)*dims], s.arenaVectors[src*dims:(src+1)*dims])
		newInvNorms[dst] = s.arenaInvNorms[src]
		newNormSq[dst] = s.arenaNormSq[src]
		newDocIDs[dst] = s.arenaDocIDs[src]
		newDocIDToSlot[string(newDocIDs[dst])] = dst
		dst++
	}
	s.arenaVectors = newVectors
	s.arenaInvNorms = newInvNorms
	s.arenaNormSq = newNormSq
	s.arenaDocIDs = newDocIDs
	s.arenaCount = dst
	s.arenaCap = nextCap
	s.arenaSlotDead = nil
	s.arenaLive = dst
	s.docIDToSlot = newDocIDToSlot
}

func (s *onlineVectorIndexState) publishLocked() *onlineVectorIndexSnapshot {
	s.genSeq++
	dims := s.def.Dimensions
	var delta *onlineVectorDeltaBuffer
	if s.arenaCount > 0 && dims > 0 {
		vecEnd := s.arenaCount * dims
		delta = &onlineVectorDeltaBuffer{
			dims:      dims,
			metric:    s.def.Metric,
			count:     s.arenaCount,
			liveCount: s.arenaLive,
			vectors:   s.arenaVectors[:vecEnd:vecEnd],
			invNorms:  s.arenaInvNorms[:s.arenaCount:s.arenaCount],
			normSq:    s.arenaNormSq[:s.arenaCount:s.arenaCount],
			docIDs:    s.arenaDocIDs[:s.arenaCount:s.arenaCount],
			slotDead:  s.arenaSlotDead,
		}
	}
	var excludedCache *onlineExcludedDocIDsCache
	if delta != nil && delta.liveCount > 0 {
		excludedCache = &onlineExcludedDocIDsCache{}
	}
	snap := &onlineVectorIndexSnapshot{
		indexName:           s.indexName,
		def:                 s.def,
		generation:          s.genSeq,
		baseGraphGeneration: s.baseGraphGeneration,
		baseRowCount:        s.baseRowCount,
		tombstones:          s.tombstones,
		tombstoneCount:      s.tombstoneCount,
		tombstonedDocIDs:    s.tombstonedDocIDs,
		delta:               delta,
		hydrated:            s.hydrated,
		overflowed:          s.overflowed,
		excludedCache:       excludedCache,
	}
	s.snapshot.Store(snap)
	return snap
}

func (s *onlineVectorIndexState) shouldAutoCompactLocked() bool {
	if s.overflowed {
		return true
	}
	if !s.hydrated {
		return false
	}
	if s.maxDeltaVectors > 0 && s.arenaLive >= s.maxDeltaVectors {
		return true
	}
	totalTombstones := s.tombstoneCount + len(s.tombstonedDocIDs)
	if s.baseRowCount > 0 && float64(totalTombstones)/float64(s.baseRowCount) >= DefaultOnlineVectorTombstoneRatio {
		return true
	}
	return false
}

// onlineVectorCollectionState holds per-collection online vector index states
// and coordinates background compaction lifecycle cleanly on Close.
type onlineVectorCollectionState struct {
	mu                    sync.RWMutex
	indexes               map[string]*onlineVectorIndexState
	compactSem            chan struct{}
	bgMu                  sync.Mutex
	bgCtx                 context.Context
	bgCancel              context.CancelFunc
	bgWG                  sync.WaitGroup
	baseQuantizedRetireMu sync.Mutex
	baseQuantizedRetiring map[chan struct{}]struct{}
	closed                atomic.Bool
}

// registerBaseQuantizedViewRetirement records an in-flight base quantized view
// close under the leaf baseQuantizedRetireMu (both collection-wide and
// per-index) so concurrent drains wait for it to finish and per-index async
// retirement caps can bound memory/FD retention. Callers MUST invoke this
// BEFORE releasing st.baseQuantizedMu when detaching a cached view.
func (cs *onlineVectorCollectionState) registerBaseQuantizedViewRetirement(st *onlineVectorIndexState) func() {
	if cs == nil {
		return func() {}
	}
	doneCh := make(chan struct{})
	cs.baseQuantizedRetireMu.Lock()
	if cs.baseQuantizedRetiring == nil {
		cs.baseQuantizedRetiring = make(map[chan struct{}]struct{})
	}
	cs.baseQuantizedRetiring[doneCh] = struct{}{}
	if st != nil {
		if st.baseQuantizedRetiring == nil {
			st.baseQuantizedRetiring = make(map[chan struct{}]struct{})
		}
		st.baseQuantizedRetiring[doneCh] = struct{}{}
	}
	cs.baseQuantizedRetireMu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			cs.baseQuantizedRetireMu.Lock()
			delete(cs.baseQuantizedRetiring, doneCh)
			if st != nil {
				delete(st.baseQuantizedRetiring, doneCh)
				if st.baseQuantizedRetireNotify != nil {
					close(st.baseQuantizedRetireNotify)
					st.baseQuantizedRetireNotify = nil
				}
			}
			cs.baseQuantizedRetireMu.Unlock()
			close(doneCh)
		})
	}
}

// peekBaseQuantizedRetireNotify returns a per-index broadcast notification
// channel when st has reached or exceeded limit concurrent async retirements,
// or nil when below the cap. The returned channel is closed as soon as any
// pending retirement on st finishes.
func (cs *onlineVectorCollectionState) peekBaseQuantizedRetireNotify(st *onlineVectorIndexState, limit int) chan struct{} {
	if cs == nil || st == nil || limit <= 0 {
		return nil
	}
	cs.baseQuantizedRetireMu.Lock()
	defer cs.baseQuantizedRetireMu.Unlock()
	if len(st.baseQuantizedRetiring) < limit {
		return nil
	}
	if st.baseQuantizedRetireNotify == nil {
		st.baseQuantizedRetireNotify = make(chan struct{})
	}
	return st.baseQuantizedRetireNotify
}

// waitBaseQuantizedViewRetirements waits for all base quantized view
// retirements registered before this call to finish closing. It snapshots the
// active completion channels under the leaf mutex and waits outside the lock so
// concurrent live drains and new retirements never panic or livelock.
func (cs *onlineVectorCollectionState) waitBaseQuantizedViewRetirements() {
	if cs == nil {
		return
	}
	cs.baseQuantizedRetireMu.Lock()
	pending := make([]chan struct{}, 0, len(cs.baseQuantizedRetiring))
	for ch := range cs.baseQuantizedRetiring {
		pending = append(pending, ch)
	}
	cs.baseQuantizedRetireMu.Unlock()
	for _, ch := range pending {
		<-ch
	}
}

func retireBaseQuantizedViewAsync(v *onlineBaseQuantizedView, finish func()) {
	if v == nil {
		if finish != nil {
			finish()
		}
		return
	}
	go func() {
		if finish != nil {
			defer finish()
		}
		_ = v.close()
	}()
}

func newOnlineVectorCollectionState() *onlineVectorCollectionState {
	ctx, cancel := context.WithCancel(context.Background())
	return &onlineVectorCollectionState{
		indexes:    make(map[string]*onlineVectorIndexState),
		compactSem: make(chan struct{}, 1),
		bgCtx:      ctx,
		bgCancel:   cancel,
	}
}

// acquireCompact serializes CompactVectorIndex runs on the same collection
// (including background auto-compaction vs explicit CompactVectorIndex calls)
// while respecting caller/close context cancellation.
func (cs *onlineVectorCollectionState) acquireCompact(ctx context.Context) (func(), error) {
	if cs == nil || cs.compactSem == nil {
		return func() {}, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case cs.compactSem <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-cs.compactSem
			return nil, err
		}
		return func() { <-cs.compactSem }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (cs *onlineVectorCollectionState) close() {
	if cs == nil {
		return
	}
	cs.bgMu.Lock()
	alreadyClosed := cs.closed.Swap(true)
	cancel := cs.bgCancel
	cs.bgMu.Unlock()
	if !alreadyClosed && cancel != nil {
		cancel()
	}
	cs.bgWG.Wait()
	_ = cs.closeBaseQuantizedViews()
}

func (cs *onlineVectorCollectionState) closeBaseQuantizedViews() error {
	if cs == nil {
		return nil
	}
	cs.mu.RLock()
	states := make([]*onlineVectorIndexState, 0, len(cs.indexes))
	for _, st := range cs.indexes {
		states = append(states, st)
	}
	cs.mu.RUnlock()
	var closeErr error
	for _, st := range states {
		closeErr = errors.Join(closeErr, st.closeBaseQuantizedViewWithTracker(cs))
	}
	cs.waitBaseQuantizedViewRetirements()
	return closeErr
}

func (cs *onlineVectorCollectionState) getOrCreate(def VectorIndexDefinition) *onlineVectorIndexState {
	cs.mu.RLock()
	st := cs.indexes[def.Name]
	cs.mu.RUnlock()
	if st != nil {
		return st
	}
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if st = cs.indexes[def.Name]; st != nil {
		return st
	}
	st = newOnlineVectorIndexState(def)
	cs.indexes[def.Name] = st
	return st
}

func (cs *onlineVectorCollectionState) markAllUnhydrated() {
	if cs == nil {
		return
	}
	cs.mu.RLock()
	states := make([]*onlineVectorIndexState, 0, len(cs.indexes))
	for _, st := range cs.indexes {
		states = append(states, st)
	}
	cs.mu.RUnlock()
	for _, st := range states {
		st.cleanBase.Store(nil)
		st.verifiedOnline.Store(nil)
		_ = st.closeBaseQuantizedViewWithTracker(cs)
		st.mu.Lock()
		st.mutationEpoch++
		st.hydrated = false
		st.overflowed = false
		st.publishLocked()
		st.mu.Unlock()
	}
}

func (c *Collection) getOnlineVectorCollectionState() *onlineVectorCollectionState {
	if c == nil {
		return nil
	}
	if c.writeDomain != nil {
		c.writeDomain.onlineVectorStateMu.Lock()
		if c.writeDomain.onlineVectorState == nil {
			c.writeDomain.onlineVectorState = newOnlineVectorCollectionState()
		}
		st := c.writeDomain.onlineVectorState
		c.writeDomain.onlineVectorStateMu.Unlock()
		return st
	}
	c.onlineVectorStateMu.Lock()
	if c.onlineVectorState == nil {
		c.onlineVectorState = newOnlineVectorCollectionState()
	}
	st := c.onlineVectorState
	c.onlineVectorStateMu.Unlock()
	return st
}

func (c *Collection) closeOnlineVectorState() {
	if c == nil {
		return
	}
	if c.writeDomain != nil {
		c.writeDomain.onlineVectorStateMu.Lock()
		st := c.writeDomain.onlineVectorState
		c.writeDomain.onlineVectorStateMu.Unlock()
		if st != nil {
			st.close()
		}
		return
	}
	c.onlineVectorStateMu.Lock()
	st := c.onlineVectorState
	c.onlineVectorStateMu.Unlock()
	if st != nil {
		st.close()
	}
}

func (c *Collection) closeOnlineBaseQuantizedViews() error {
	if c == nil {
		return nil
	}
	var cs *onlineVectorCollectionState
	if c.writeDomain != nil {
		c.writeDomain.onlineVectorStateMu.Lock()
		cs = c.writeDomain.onlineVectorState
		c.writeDomain.onlineVectorStateMu.Unlock()
	} else {
		c.onlineVectorStateMu.Lock()
		cs = c.onlineVectorState
		c.onlineVectorStateMu.Unlock()
	}
	return cs.closeBaseQuantizedViews()
}

func (m *CollectionManager) closeOnlineVectorStates() {
	if m == nil {
		return
	}
	m.domainMu.RLock()
	domains := make([]*collectionWriteDomain, 0, len(m.domains))
	for _, domain := range m.domains {
		if domain != nil {
			domains = append(domains, domain)
		}
	}
	m.domainMu.RUnlock()
	for _, domain := range domains {
		domain.onlineVectorStateMu.Lock()
		st := domain.onlineVectorState
		domain.onlineVectorStateMu.Unlock()
		if st != nil {
			st.close()
		}
	}
}

func (c *Collection) currentVectorIndexDefinitions() ([]VectorIndexDefinition, DocumentFormat) {
	if c == nil {
		return nil, DocumentFormatJSON
	}
	meta := c.meta.Load()
	if meta == nil || len(meta.VectorIndexes) == 0 {
		return nil, DocumentFormatJSON
	}
	return meta.VectorIndexes, normalizedDocumentFormat(meta.Options.DocumentFormat)
}

func (c *Collection) invalidateOnlineVectorStates() {
	if c == nil {
		return
	}
	if c.writeDomain != nil {
		c.writeDomain.onlineVectorStateMu.Lock()
		st := c.writeDomain.onlineVectorState
		c.writeDomain.onlineVectorStateMu.Unlock()
		if st != nil {
			st.markAllUnhydrated()
		}
		return
	}
	c.onlineVectorStateMu.Lock()
	st := c.onlineVectorState
	c.onlineVectorStateMu.Unlock()
	if st != nil {
		st.markAllUnhydrated()
	}
}

func extractOnlineDeltaVector(format DocumentFormat, document []byte, fieldPath []string) ([]float32, bool, error) {
	return extractOnlineDeltaVectorWithResolver(format, document, fieldPath, nil)
}

func extractOnlineDeltaVectorWithResolver(format DocumentFormat, document []byte, fieldPath []string, resolver templateV1Resolver) ([]float32, bool, error) {
	if len(document) == 0 {
		return nil, false, nil
	}
	switch format {
	case DocumentFormatBSON:
		return vectorFromBSONField(document, fieldPath)
	case DocumentFormatTemplateV1:
		return vectorFromTemplateV1Field(document, fieldPath, resolver)
	default:
		return vectorFromJSONField(document, fieldPath)
	}
}

func (c *Collection) acquireOnlineDeltaTemplateResolver(format DocumentFormat, docs [][]byte) (templateV1Resolver, func()) {
	if format != DocumentFormatTemplateV1 || c == nil || c.db == nil {
		return nil, func() {}
	}
	needsResolver := false
	for _, doc := range docs {
		if hasTemplateV1Magic(doc, templateV1StoredMagic) || hasTemplateV1Magic(doc, templateV1InsertDocumentMagic) {
			needsResolver = true
			break
		}
	}
	if !needsResolver {
		return nil, func() {}
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return nil, func() {}
	}
	catalog, err := loadCollectionCatalog(snap, c.currentMeta().Name)
	if err != nil || catalog == nil {
		_ = snap.Close()
		return nil, func() {}
	}
	resolver := &templateV1SnapshotResolver{
		snap:   snap,
		rootID: catalog.rootID(collectionTemplateRootName(catalog.meta.Name)),
		byID:   make(map[uint64]*templateV1Template),
		byHash: make(map[[32]byte]*templateV1Template),
	}
	return resolver, func() { _ = snap.Close() }
}

func (c *Collection) recordOnlineVectorUpsert(docID, document []byte) {
	if c == nil || len(docID) == 0 {
		return
	}
	defs, format := c.currentVectorIndexDefinitions()
	if len(defs) == 0 {
		return
	}
	cs := c.getOnlineVectorCollectionState()
	if cs == nil {
		return
	}
	resolver, releaseResolver := c.acquireOnlineDeltaTemplateResolver(format, [][]byte{document})
	defer releaseResolver()
	for _, def := range defs {
		if def.Strategy != "" && def.Strategy != VectorIndexStrategyColumnGraph {
			continue
		}
		st := cs.getOrCreate(def)
		fieldPath, err := parseVectorFieldPath(def.Field)
		if err != nil {
			continue
		}
		vec, ok, vecErr := extractOnlineDeltaVectorWithResolver(format, document, fieldPath, resolver)
		const enforceBound = true
		st.mu.Lock()
		st.mutationEpoch++
		if !st.hydrated {
			st.mu.Unlock()
			continue
		}
		if vecErr != nil || !ok {
			if st.deleteLocked(docID) {
				st.publishLocked()
			}
		} else if st.upsertLocked(docID, vec, enforceBound) {
			st.publishLocked()
		}
		shouldCompact := st.shouldAutoCompactLocked()
		st.mu.Unlock()
		if shouldCompact {
			c.maybeTriggerAutoCompaction(cs, st)
		}
	}
}

func (c *Collection) recordOnlineVectorUpserts(docIDs, documents [][]byte) {
	if c == nil || len(docIDs) == 0 || len(docIDs) != len(documents) {
		return
	}
	defs, format := c.currentVectorIndexDefinitions()
	if len(defs) == 0 {
		return
	}
	cs := c.getOnlineVectorCollectionState()
	if cs == nil {
		return
	}
	resolver, releaseResolver := c.acquireOnlineDeltaTemplateResolver(format, documents)
	defer releaseResolver()
	for _, def := range defs {
		if def.Strategy != "" && def.Strategy != VectorIndexStrategyColumnGraph {
			continue
		}
		st := cs.getOrCreate(def)
		fieldPath, err := parseVectorFieldPath(def.Field)
		if err != nil {
			continue
		}
		const enforceBound = true
		st.mu.Lock()
		st.mutationEpoch++
		if !st.hydrated {
			st.mu.Unlock()
			continue
		}
		changed := false
		for i := range docIDs {
			if len(docIDs[i]) == 0 {
				continue
			}
			vec, ok, vecErr := extractOnlineDeltaVectorWithResolver(format, documents[i], fieldPath, resolver)
			if vecErr != nil || !ok {
				if st.deleteLocked(docIDs[i]) {
					changed = true
				}
			} else if st.upsertLocked(docIDs[i], vec, enforceBound) {
				changed = true
			}
		}
		if changed {
			st.publishLocked()
		}
		shouldCompact := st.shouldAutoCompactLocked()
		st.mu.Unlock()
		if shouldCompact {
			c.maybeTriggerAutoCompaction(cs, st)
		}
	}
}

func (c *Collection) recordOnlineVectorDelete(docID []byte) {
	if c == nil || len(docID) == 0 {
		return
	}
	defs, _ := c.currentVectorIndexDefinitions()
	if len(defs) == 0 {
		return
	}
	cs := c.getOnlineVectorCollectionState()
	if cs == nil {
		return
	}
	for _, def := range defs {
		if def.Strategy != "" && def.Strategy != VectorIndexStrategyColumnGraph {
			continue
		}
		st := cs.getOrCreate(def)
		st.mu.Lock()
		st.mutationEpoch++
		if st.overflowed {
			// A delete may bring the collection back within maxDeltaVectors;
			// mark unhydrated so the next search rechecks cleanly.
			st.hydrated = false
			st.overflowed = false
			st.publishLocked()
			st.mu.Unlock()
			continue
		}
		if !st.hydrated {
			st.mu.Unlock()
			continue
		}
		if st.deleteLocked(docID) {
			st.publishLocked()
		}
		shouldCompact := st.shouldAutoCompactLocked()
		st.mu.Unlock()
		if shouldCompact {
			c.maybeTriggerAutoCompaction(cs, st)
		}
	}
}

func (c *Collection) recordOnlineVectorDeletes(docIDs [][]byte) {
	if c == nil || c.db == nil || len(docIDs) == 0 {
		return
	}
	defs, _ := c.currentVectorIndexDefinitions()
	if len(defs) == 0 {
		return
	}
	cs := c.getOnlineVectorCollectionState()
	if cs == nil {
		return
	}
	type activeIndex struct {
		def       VectorIndexDefinition
		st        *onlineVectorIndexState
		fieldPath []string
	}
	var active []activeIndex
	for _, def := range defs {
		if def.Strategy != "" && def.Strategy != VectorIndexStrategyColumnGraph {
			continue
		}
		st := cs.getOrCreate(def)
		st.mu.Lock()
		st.mutationEpoch++
		if st.overflowed {
			st.hydrated = false
			st.overflowed = false
			st.publishLocked()
			st.mu.Unlock()
			continue
		}
		hydrated := st.hydrated
		st.mu.Unlock()
		if !hydrated {
			continue
		}
		fieldPath, err := parseVectorFieldPath(def.Field)
		if err != nil {
			continue
		}
		active = append(active, activeIndex{def: def, st: st, fieldPath: fieldPath})
	}
	if len(active) == 0 {
		return
	}

	// Reconcile against current primary documents so a delayed delete
	// notification cannot hide a concurrent reinsert of the same ID.
	docs := make([][]byte, len(docIDs))
	found := make([]bool, len(docIDs))
	anyPresent := false
	var scratch []byte
	for i, id := range docIDs {
		if len(id) == 0 {
			continue
		}
		raw, ok, getErr := c.getIntoUnchecked(id, scratch[:0])
		if getErr != nil {
			cs.markAllUnhydrated()
			return
		}
		if ok {
			docs[i] = bytes.Clone(raw)
			found[i] = true
			anyPresent = true
			scratch = raw
		}
	}

	var materializer *StoredDocumentJSONMaterializer
	if anyPresent {
		var err error
		materializer, err = c.NewStoredDocumentJSONMaterializer()
		if err != nil {
			cs.markAllUnhydrated()
			return
		}
		defer func() { _ = materializer.Close() }()
	}

	const enforceBound = true
	for _, idx := range active {
		idx.st.mu.Lock()
		if !idx.st.hydrated {
			idx.st.mu.Unlock()
			continue
		}
		changed := false
		for i, id := range docIDs {
			if len(id) == 0 {
				continue
			}
			if !found[i] {
				if idx.st.deleteLocked(id) {
					changed = true
				}
				continue
			}
			vec, ok, vecErr := vectorFromStoredDocument(materializer, docs[i], idx.fieldPath)
			if vecErr != nil || !ok {
				if idx.st.deleteLocked(id) {
					changed = true
				}
			} else if idx.st.upsertLocked(id, vec, enforceBound) {
				changed = true
			}
		}
		if changed {
			idx.st.publishLocked()
		}
		shouldCompact := idx.st.shouldAutoCompactLocked()
		idx.st.mu.Unlock()
		if shouldCompact {
			c.maybeTriggerAutoCompaction(cs, idx.st)
		}
	}
}

func isOnlineVectorFailClosedReason(reason VectorIndexReason) bool {
	switch reason {
	case VectorIndexReasonColumnGraphCorrupt,
		VectorIndexReasonColumnGraphAssetMismatch,
		VectorIndexReasonColumnGraphUnsupportedMetric,
		VectorIndexReasonUnsupportedStrategy:
		return true
	default:
		return false
	}
}

// hasCleanOnlineBase is a zero-allocation fast path that returns true when
// indexName was already verified clean (base column_graph matches current DB
// state with no online overlay) at the current (commitSeq, systemRoot).
func (c *Collection) hasCleanOnlineBase(indexName string) bool {
	if c == nil || c.db == nil {
		return false
	}
	stateTok, ok := c.db.StateToken()
	if !ok {
		return false
	}
	var cs *onlineVectorCollectionState
	if c.writeDomain != nil {
		c.writeDomain.onlineVectorStateMu.Lock()
		cs = c.writeDomain.onlineVectorState
		c.writeDomain.onlineVectorStateMu.Unlock()
	} else {
		c.onlineVectorStateMu.Lock()
		cs = c.onlineVectorState
		c.onlineVectorStateMu.Unlock()
	}
	if cs == nil {
		return false
	}
	cs.mu.RLock()
	st := cs.indexes[indexName]
	cs.mu.RUnlock()
	if st == nil {
		return false
	}
	clean := st.cleanBase.Load()
	if clean == nil || clean.commitSeq != stateTok.CommitSeq || clean.systemRoot != stateTok.SystemRootPageID {
		return false
	}
	cur := st.snapshot.Load()
	return cur == nil || !cur.hydrated || !cur.HasOnlineOverlay()
}

// onlineVectorSnapshot returns the hydrated lock-free snapshot for indexName
// (clean helper hook for both SearchVectorIndex and Wave B3 filtered ANN).
func (c *Collection) onlineVectorSnapshot(indexName string) (*onlineVectorIndexSnapshot, VectorIndexStatus, error) {
	return c.onlineVectorSnapshotWithAutoCompact(indexName, true)
}

func (c *Collection) onlineVectorSnapshotWithAutoCompact(indexName string, allowAutoCompact bool) (*onlineVectorIndexSnapshot, VectorIndexStatus, error) {
	if c == nil {
		return nil, VectorIndexStatus{}, errCollectionNil
	}
	if c.db == nil {
		return nil, VectorIndexStatus{}, errCollectionDBNil
	}
	if err := c.flushBufferedWrites(); err != nil {
		return nil, VectorIndexStatus{}, err
	}
	if stateTok, ok := c.db.StateToken(); ok {
		if cs := c.getOnlineVectorCollectionState(); cs != nil {
			cs.mu.RLock()
			st := cs.indexes[indexName]
			cs.mu.RUnlock()
			if st != nil {
				if clean := st.cleanBase.Load(); clean != nil &&
					clean.commitSeq == stateTok.CommitSeq &&
					clean.systemRoot == stateTok.SystemRootPageID {
					cur := st.snapshot.Load()
					if cur == nil || !cur.hydrated || !cur.HasOnlineOverlay() {
						return nil, clean.status, nil
					}
				}
				if verified := st.verifiedOnline.Load(); verified != nil &&
					verified.commitSeq == stateTok.CommitSeq &&
					verified.systemRoot == stateTok.SystemRootPageID {
					cur := st.snapshot.Load()
					if cur != nil && cur.hydrated && cur.generation == verified.snapGen {
						if allowAutoCompact && cur.overflowed && c.hasColumnGraphAssetSupport() && !st.compacting.Load() {
							c.maybeTriggerAutoCompaction(cs, st)
						}
						return cur, verified.status, nil
					}
				}
			}
		}
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return nil, VectorIndexStatus{}, backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()

	catalog, err := c.catalogForSnapshot(snap)
	if err != nil {
		return nil, VectorIndexStatus{}, err
	}
	if catalog == nil {
		return nil, VectorIndexStatus{}, errCollectionNotFound
	}
	def, ok := findVectorIndex(catalog.meta.VectorIndexes, indexName)
	if !ok {
		return nil, VectorIndexStatus{}, ErrIndexNotFound
	}
	if def.Strategy != "" && def.Strategy != VectorIndexStrategyColumnGraph {
		status := VectorIndexStatus{
			Name:     def.Name,
			Strategy: def.Strategy,
			State:    VectorIndexStateColumnGraphUnavailable,
			Reason:   VectorIndexReasonUnsupportedStrategy,
		}
		return nil, status, fmt.Errorf("%w: vector index %q uses unsupported strategy %q", ErrVectorIndexSearchUnavailable, def.Name, def.Strategy)
	}
	if _, err := normalizeVectorMetric(def.Metric); err != nil {
		status := VectorIndexStatus{
			Name:     def.Name,
			Strategy: def.Strategy,
			State:    VectorIndexStateColumnGraphUnavailable,
			Reason:   VectorIndexReasonColumnGraphUnsupportedMetric,
		}
		return nil, status, fmt.Errorf("%w: column_graph vector index %q uses unsupported metric %q", ErrVectorIndexSearchUnavailable, def.Name, def.Metric)
	}
	status, statusErr := c.columnGraphVectorIndexStatusAtSnapshot(def.Name, snap)
	if statusErr != nil {
		return nil, status, statusErr
	}
	if isOnlineVectorFailClosedReason(status.Reason) {
		return nil, status, fmt.Errorf("%w: column_graph %q fail-closed: state=%s reason=%s", ErrVectorIndexSearchUnavailable, def.Name, status.State, status.Reason)
	}

	cs := c.getOnlineVectorCollectionState()
	st := cs.getOrCreate(def)
	cur := st.snapshot.Load()
	if status.Loaded {
		// Base column_graph matches the current manifest snapshot 100%.
		// Cache the verified clean-base (commitSeq, systemRoot) token so
		// subsequent clean-base searches skip manifest decoding entirely.
		if cur == nil || !cur.hydrated || !cur.HasOnlineOverlay() {
			st.verifiedOnline.Store(nil)
			st.cleanBase.Store(&onlineCleanBaseToken{
				commitSeq:  snapshotCommitSeq(snap),
				systemRoot: snapshotSystemRoot(snap),
				status:     status,
			})
			return nil, status, nil
		}
	}
	st.cleanBase.Store(nil)
	if columnStoreTypedScalarIndexesSupported(catalog.meta) {
		return nil, VectorIndexStatus{}, nil
	}
	storeVerifiedOnline := func(out *onlineVectorIndexSnapshot, effStatus VectorIndexStatus, commitSeq, systemRoot uint64) {
		if out == nil || !out.hydrated {
			st.verifiedOnline.Store(nil)
			return
		}
		if effStatus.BaseGraphGeneration != 0 && out.baseGraphGeneration != effStatus.BaseGraphGeneration {
			st.verifiedOnline.Store(nil)
			return
		}
		if commitSeq != 0 && systemRoot != 0 {
			st.verifiedOnline.Store(&onlineVerifiedSnapToken{
				commitSeq:  commitSeq,
				systemRoot: systemRoot,
				snapGen:    out.generation,
				status:     effStatus,
			})
		}
	}
	if cur != nil && cur.hydrated && cur.def.SchemaGeneration == def.SchemaGeneration && cur.def.Metric == def.Metric && cur.def.Dimensions == def.Dimensions && cur.def.Field == def.Field {
		if !status.Loaded && status.Reason != VectorIndexReasonColumnGraphUnsupportedVisibility && cur.baseGraphGeneration == status.BaseGraphGeneration {
			if allowAutoCompact && cur.overflowed && c.hasColumnGraphAssetSupport() && !st.compacting.Load() {
				c.maybeTriggerAutoCompaction(cs, st)
			}
			storeVerifiedOnline(cur, status, snapshotCommitSeq(snap), snapshotSystemRoot(snap))
			return cur, status, nil
		}
		if status.Reason == VectorIndexReasonColumnGraphUnsupportedVisibility && cur.baseGraphGeneration != 0 && cur.baseGraphGeneration == status.BaseGraphGeneration {
			if allowAutoCompact && cur.overflowed && c.hasColumnGraphAssetSupport() && !st.compacting.Load() {
				c.maybeTriggerAutoCompaction(cs, st)
			}
			storeVerifiedOnline(cur, status, snapshotCommitSeq(snap), snapshotSystemRoot(snap))
			return cur, status, nil
		}
	}
	hydratedSnap, effStatus, effCommitSeq, effSystemRoot, err := c.rehydrateOnlineVectorIndexStateWithMeta(st, def, allowAutoCompact)
	if err != nil {
		return nil, effStatus, err
	}
	storeVerifiedOnline(hydratedSnap, effStatus, effCommitSeq, effSystemRoot)
	return hydratedSnap, effStatus, nil
}

func (c *Collection) populateOnlineDeltaVectorIndexStatus(def VectorIndexDefinition, catalog *collectionCatalog, snap *backenddb.Snapshot, status *VectorIndexStatus) {
	if c == nil || status == nil || catalog == nil || columnStoreTypedScalarIndexesSupported(catalog.meta) {
		return
	}
	if status.Loaded {
		status.OnlineDeltaActive = false
		status.OnlineDeltaVectors = 0
		status.OnlineDeltaTombstones = 0
		return
	}
	if isOnlineVectorFailClosedReason(status.Reason) {
		return
	}
	cs := c.getOnlineVectorCollectionState()
	if cs == nil {
		return
	}
	st := cs.getOrCreate(def)
	cur := st.snapshot.Load()
	needsHydrate := cur == nil || !cur.hydrated ||
		cur.def.SchemaGeneration != def.SchemaGeneration ||
		cur.def.Metric != def.Metric ||
		cur.def.Dimensions != def.Dimensions ||
		cur.def.Field != def.Field ||
		(status.Reason == VectorIndexReasonColumnGraphUnsupportedVisibility && (cur.baseGraphGeneration == 0 || cur.baseGraphGeneration != status.BaseGraphGeneration))
	if needsHydrate {
		hydratedSnap, effStatus, _, _, err := c.rehydrateOnlineVectorIndexStateWithMeta(st, def, false)
		if err != nil || hydratedSnap == nil {
			return
		}
		*status = effStatus
		cur = hydratedSnap
	}
	status.OnlineDeltaVectors = cur.DeltaLiveCount()
	status.OnlineDeltaTombstones = cur.TombstoneCount()
	if cur.baseGraphGeneration != 0 {
		status.BaseGraphGeneration = cur.baseGraphGeneration
	}
	status.OnlineDeltaActive = !cur.overflowed && (status.OnlineDeltaVectors > 0 || status.OnlineDeltaTombstones > 0)
}

func onlineBasePackVectorMatchesPrimary(metric VectorMetric, packVec, primaryVec []float32) bool {
	if len(packVec) != len(primaryVec) {
		return false
	}
	if metric != VectorMetricCosine {
		return slices.Equal(packVec, primaryVec)
	}
	invNorm, err := columnVectorGraphInvNorm(primaryVec)
	if err != nil {
		return false
	}
	for i, v := range primaryVec {
		normalized := v * invNorm
		if math.Float32bits(packVec[i]) != math.Float32bits(normalized) {
			return false
		}
	}
	return true
}

// rehydrateOnlineVectorIndexStateAtSnapshot deterministically reconciles the
// in-memory online delta buffer and base-ordinal tombstone bitmap against the
// persisted primary collection documents and (optional) base hnsw_search_pack.
// It tracks mutationEpoch across the scan so concurrent mutations committed
// during hydration are never dropped.
func (c *Collection) rehydrateOnlineVectorIndexStateAtSnapshot(st *onlineVectorIndexState, def VectorIndexDefinition, status VectorIndexStatus, initialSnap *backenddb.Snapshot) (*onlineVectorIndexSnapshot, error) {
	out, _, _, _, err := c.rehydrateOnlineVectorIndexStateWithMeta(st, def, true)
	return out, err
}

func (c *Collection) rehydrateOnlineVectorIndexStateWithMeta(st *onlineVectorIndexState, def VectorIndexDefinition, allowAutoCompact bool) (*onlineVectorIndexSnapshot, VectorIndexStatus, uint64, uint64, error) {
	var status VectorIndexStatus
	maxDelta := onlineVectorDeltaMaxVectorsForDef(def)
	const enforceBound = true
	const maxHydrationRetries = 8

	var curSnap *backenddb.Snapshot
	var ownedSnap *backenddb.Snapshot
	defer func() {
		if ownedSnap != nil {
			_ = ownedSnap.Close()
		}
	}()

	for attempt := 0; attempt < maxHydrationRetries; attempt++ {
		// Sample mutationEpoch BEFORE acquiring the snapshot so any write that
		// commits and notifies after this sample is guaranteed to bump
		// mutationEpoch relative to startEpoch (preventing stale publication).
		st.mu.Lock()
		startEpoch := st.mutationEpoch
		st.mu.Unlock()

		if ownedSnap != nil {
			_ = ownedSnap.Close()
			ownedSnap = nil
		}
		ownedSnap = c.db.AcquireSnapshot()
		if ownedSnap == nil {
			return nil, status, 0, 0, backenddb.ErrClosed
		}
		curSnap = ownedSnap
		snapCommit := snapshotCommitSeq(curSnap)
		snapSysRoot := snapshotSystemRoot(curSnap)

		catalog, catErr := loadCollectionCatalog(curSnap, c.currentMeta().Name)
		if catErr != nil {
			return nil, status, 0, 0, catErr
		}
		if catalog == nil {
			return nil, status, 0, 0, errCollectionNotFound
		}
		def, ok := findVectorIndex(catalog.meta.VectorIndexes, def.Name)
		if !ok {
			return nil, status, 0, 0, ErrIndexNotFound
		}
		fieldPath, err := parseVectorFieldPath(def.Field)
		if err != nil {
			return nil, status, 0, 0, err
		}
		maxDelta = onlineVectorDeltaMaxVectorsForDef(def)

		refreshedStatus, sErr := c.columnGraphVectorIndexStatusAtSnapshot(def.Name, curSnap)
		if sErr != nil {
			return nil, refreshedStatus, 0, 0, sErr
		}
		if isOnlineVectorFailClosedReason(refreshedStatus.Reason) {
			return nil, refreshedStatus, 0, 0, fmt.Errorf("%w: column_graph %q fail-closed: state=%s reason=%s", ErrVectorIndexSearchUnavailable, def.Name, refreshedStatus.State, refreshedStatus.Reason)
		}
		status = refreshedStatus

		var baseGen uint64
		var baseRowCount int
		var basePack *columnHNSWSearchPackPreparedView
		var baseHashTable []uint64
		// Temporary hash-to-ordinal index pointing into mmap-backed basePack bytes
		// (only built when basePack lacks a persisted document_id_hash section;
		// never retained on onlineVectorIndexState or onlineVectorIndexSnapshot).
		var baseHashToOrdinals map[uint64][]uint32

		if status.Loaded || status.Reason == VectorIndexReasonColumnGraphUnsupportedVisibility {
			if pack, gen, ok := c.openOnlineBaseHNSWSearchPackAtSnapshot(def, curSnap); ok {
				basePack = pack
				baseGen = gen
				baseRowCount = pack.Header.Rows
				if baseRowCount > 0 {
					baseHashTable = pack.docIDHashTable()
					if len(baseHashTable) == 0 {
						baseHashToOrdinals = make(map[uint64][]uint32, baseRowCount)
						for ord := 0; ord < baseRowCount; ord++ {
							if id, ok := pack.documentIDForOrdinal(ord); ok {
								h := onlineDocIDHash64(id)
								baseHashToOrdinals[h] = append(baseHashToOrdinals[h], uint32(ord))
							}
						}
					}
				}
			}
		}

		lookupBaseOrdinal := func(id []byte) (int, bool) {
			if basePack == nil {
				return -1, false
			}
			if len(baseHashTable) > 0 {
				return basePack.lookupDocIDOrdinal(id, baseHashTable)
			}
			if len(baseHashToOrdinals) == 0 {
				return -1, false
			}
			for _, ord := range baseHashToOrdinals[onlineDocIDHash64(id)] {
				if baseID, ok := basePack.documentIDForOrdinal(int(ord)); ok && bytes.Equal(baseID, id) {
					return int(ord), true
				}
			}
			return -1, false
		}

		var deltaEntries []onlineVectorDeltaHydrationEntry
		seenBase := make([]uint64, (baseRowCount+63)/64)
		var tombstones []uint64
		if baseRowCount > 0 {
			tombstones = make([]uint64, (baseRowCount+63)/64)
		}
		tombstoneCount := 0
		setLocalTombstone := func(ord int) {
			if ord < 0 || ord >= baseRowCount {
				return
			}
			w := ord >> 6
			m := uint64(1) << (uint(ord) & 63)
			if tombstones[w]&m == 0 {
				tombstones[w] |= m
				tombstoneCount++
			}
		}
		overflowed := false

		// Fast path: for non-null typed_column_part float32 vectors with a
		// primary row locator, walk primary keys + row locators directly at
		// curSnap without materializing retained JSON documents or round-tripping
		// float32 arrays through ASCII JSON. Unchanged base rows whose
		// DocumentRowRef matches basePack verbatim skip opening the column part.
		typedEntries, typedOverflowed, typedHandled, scanErr := c.rehydrateOnlineVectorEntriesFromTypedColumnSnapshot(
			curSnap,
			def,
			basePack,
			lookupBaseOrdinal,
			seenBase,
			setLocalTombstone,
			maxDelta,
			enforceBound,
			nil,
		)
		if typedHandled && scanErr == nil {
			deltaEntries = typedEntries
			overflowed = typedOverflowed
		} else if scanErr == nil {
			materializer, matErr := c.NewStoredDocumentJSONMaterializer()
			if matErr != nil {
				if basePack != nil {
					_ = basePack.Close()
				}
				return nil, status, 0, 0, matErr
			}

			_, scanErr = c.scanDocumentsFunc(nil, maxCollectionInt, func(record DocumentRecord) (bool, error) {
				vec, ok, vecErr := vectorFromStoredDocument(materializer, record.Document, fieldPath)
				if vecErr != nil {
					ok = false
				}
				if ok && len(vec) == def.Dimensions {
					if validateFloat32Vector(vec) != nil || (def.Metric == VectorMetricCosine && vectorNormSquared(vec) == 0) {
						ok = false
					}
				} else {
					ok = false
				}
				if baseOrd, inBase := lookupBaseOrdinal(record.ID); inBase {
					seenBase[baseOrd>>6] |= uint64(1) << (uint(baseOrd) & 63)
					if !ok {
						setLocalTombstone(baseOrd)
						return true, nil
					}
					packVec, hasPackVec := basePack.normalizedVectorForOrdinal(baseOrd)
					if !hasPackVec || !onlineBasePackVectorMatchesPrimary(def.Metric, packVec, vec) {
						setLocalTombstone(baseOrd)
						if enforceBound && maxDelta > 0 && len(deltaEntries) >= maxDelta {
							overflowed = true
							deltaEntries = nil
							return false, nil
						}
						deltaEntries = append(deltaEntries, onlineVectorDeltaHydrationEntry{
							id:  bytes.Clone(record.ID),
							vec: append([]float32(nil), vec...),
						})
					}
					return true, nil
				}
				if ok {
					if enforceBound && maxDelta > 0 && len(deltaEntries) >= maxDelta {
						overflowed = true
						deltaEntries = nil
						return false, nil
					}
					deltaEntries = append(deltaEntries, onlineVectorDeltaHydrationEntry{
						id:  bytes.Clone(record.ID),
						vec: append([]float32(nil), vec...),
					})
				}
				return true, nil
			}, false)
			_ = materializer.Close()
		}
		if basePack != nil {
			_ = basePack.Close()
		}
		baseHashTable = nil
		baseHashToOrdinals = nil
		if scanErr != nil {
			return nil, status, 0, 0, scanErr
		}
		if !overflowed {
			for ord := 0; ord < baseRowCount; ord++ {
				if !onlineBitsetContains(seenBase, ord) {
					setLocalTombstone(ord)
				}
			}
		}
		if tombstoneCount == 0 {
			tombstones = nil
		}

		st.mu.Lock()
		raced := st.mutationEpoch != startEpoch
		if raced && attempt+1 < maxHydrationRetries {
			st.mu.Unlock()
			continue
		}
		if raced {
			if st.hydrated && st.def.SchemaGeneration == def.SchemaGeneration && baseGen < st.baseGraphGeneration {
				cur := st.snapshot.Load()
				st.mu.Unlock()
				return cur, status, 0, 0, nil
			}
			st.mu.Unlock()
			return nil, status, 0, 0, fmt.Errorf("%w: online vector rehydrate for %q contended with concurrent mutations", ErrVectorIndexSearchUnavailable, def.Name)
		}
		st.def = def
		st.maxDeltaVectors = maxDelta
		st.baseGraphGeneration = baseGen
		st.baseRowCount = baseRowCount
		st.tombstones = tombstones
		st.tombstoneCount = tombstoneCount
		st.tombstonedDocIDs = nil
		st.overflowed = overflowed
		st.clearDeltaArenaLocked()
		if !overflowed {
			st.docIDToSlot = make(map[string]int, len(deltaEntries))
			for _, entry := range deltaEntries {
				savedBaseRows := st.baseRowCount
				st.baseRowCount = 0
				st.upsertLocked(entry.id, entry.vec, enforceBound)
				st.baseRowCount = savedBaseRows
			}
		}
		st.hydrated = !raced
		out := st.publishLocked()
		shouldCompact := allowAutoCompact && overflowed && c.hasColumnGraphAssetSupport()
		st.mu.Unlock()
		if shouldCompact {
			c.maybeTriggerAutoCompaction(c.getOnlineVectorCollectionState(), st)
		}
		return out, status, snapCommit, snapSysRoot, nil
	}
	return nil, status, 0, 0, fmt.Errorf("%w: online vector rehydrate for %q exhausted retries", ErrVectorIndexSearchUnavailable, def.Name)
}

type onlineVectorDeltaHydrationEntry struct {
	id  []byte
	vec []float32
}

// rehydrateOnlineVectorEntriesFromTypedColumnSnapshot scans live primary keys
// and row locators at snap without materializing retained JSON documents or
// round-tripping float32 vectors through ASCII JSON. For rows whose immutable
// DocumentRowRef matches basePack verbatim, it skips opening or reading the
// backing typed_column_part entirely.
//
// Returns handled=false, err=nil when the collection layout is ineligible for
// the typed-column fast path so the caller can fall back to scanDocumentsFunc.
func (c *Collection) rehydrateOnlineVectorEntriesFromTypedColumnSnapshot(
	snap *backenddb.Snapshot,
	def VectorIndexDefinition,
	basePack *columnHNSWSearchPackPreparedView,
	lookupBaseOrdinal func([]byte) (int, bool),
	seenBase []uint64,
	setLocalTombstone func(int),
	maxDelta int,
	enforceBound bool,
	onPartLoad func(gen uint64),
) ([]onlineVectorDeltaHydrationEntry, bool, bool, error) {
	if c == nil || c.db == nil || snap == nil || def.Dimensions <= 0 {
		return nil, false, false, nil
	}
	catalog, err := loadCollectionCatalog(snap, c.currentMeta().Name)
	if err != nil || catalog == nil {
		return nil, false, false, err
	}
	if columnStoreOmitPrimaryKeyIndex(catalog.meta) {
		return nil, false, false, nil
	}
	cfg := catalog.meta.Options.ColumnStore
	if cfg == nil || !cfg.Enabled || cfg.AssetManager == nil || cfg.ActiveManifest == nil || cfg.RecoveryAuthoritativeManifest == nil {
		return nil, false, false, nil
	}
	if !columnManifestIdentityValueEqual(*cfg.ActiveManifest, *cfg.RecoveryAuthoritativeManifest) {
		return nil, false, false, nil
	}
	manifestRootID := catalog.rootID(collectionColumnManifestRootName(catalog.meta.Name))
	if manifestRootID == 0 {
		return nil, false, false, nil
	}
	if err := validateColumnManifestIdentityAtRoot(snap, manifestRootID, *cfg.ActiveManifest); err != nil {
		return nil, false, false, nil
	}
	records, err := loadColumnManifestRecordsFromRoot(snap, manifestRootID)
	if err != nil {
		return nil, false, false, err
	}
	manifest, err := decodeColumnManifestSnapshotForScan(records)
	if err != nil {
		return nil, false, false, nil
	}
	if err := validateColumnManifestSnapshot(manifest, records, *cfg, *cfg.ActiveManifest, catalog.meta.Name, "online vector rehydrate"); err != nil {
		return nil, false, false, nil
	}
	field, adapterColumn, ok, err := columnVectorGraphTypedColumnVectorField(*cfg, def.Field, def.Dimensions)
	if err != nil || !ok {
		return nil, false, false, nil
	}
	physicalRefs, _, err := columnManifestAssetRefsFromRecordsForScan(records, manifest.Generation, cfg.AssetManager.Namespace)
	if err != nil {
		return nil, false, false, nil
	}
	typedRefs, err := typedColumnPartRefsByGenerationFromManifestRecords(records, cfg.AssetManager.Namespace)
	if err != nil {
		return nil, false, false, nil
	}
	if len(typedRefs) == 0 {
		if manifest.RowCount != 0 || validateColumnVectorGraphEmptyTypedSource(snap, catalog) != nil {
			return nil, false, false, nil
		}
		return nil, false, true, nil
	}
	if typedColumnRefsHaveSortKey(typedRefs) {
		return nil, false, false, nil
	}
	physicalRowsByGeneration, physicalPartByGeneration, err := columnVectorGraphTypedColumnPhysicalRowsByGenerationFromRefs(physicalRefs)
	if err != nil {
		if errors.Is(err, errColumnVectorGraphTypedColumnMultipartDeferred) {
			return nil, false, false, nil
		}
		return nil, false, false, err
	}
	locatorRoot := collectionColumnRowLocatorRootName(catalog.meta.Name)
	if catalog.rootID(locatorRoot) == 0 && len(catalog.overlayRootIDs(locatorRoot)) == 0 {
		return nil, false, false, nil
	}
	locatorHasRanges, err := rootHasColumnPrimaryRowLocatorRanges(snap, catalog.rootStack(locatorRoot))
	if err != nil {
		return nil, false, false, err
	}
	primary, err := collectionIteratorAtCatalogRoot(snap, catalog, collectionPrimaryRootName(catalog.meta.Name), nil, nil, false)
	if err != nil {
		return nil, false, false, err
	}
	if primary == nil {
		return nil, false, true, nil
	}
	defer func() { _ = primary.Close() }()

	var locator iterator.UnsafeIterator
	if !locatorHasRanges {
		locator, err = collectionIteratorAtCatalogRoot(snap, catalog, locatorRoot, nil, nil, false)
		if err != nil {
			return nil, false, false, err
		}
		if locator != nil {
			defer func() { _ = locator.Close() }()
		}
	}

	const maxPendingRehydrateRows = 1024
	type pendingRehydrateRow struct {
		id      []byte
		ref     DocumentRowRef
		baseOrd int
		inBase  bool
	}
	rootDir := c.db.ColumnAssetRootDir()
	manager := mappedresource.NewManager()
	pendingByGen := make(map[uint64][]pendingRehydrateRow, 4)
	pendingCount := 0

	var deltaEntries []onlineVectorDeltaHydrationEntry
	overflowed := false

	processGeneration := func(gen uint64, rows []pendingRehydrateRow) (bool, error) {
		if len(rows) == 0 {
			return false, nil
		}
		typedRef, found := typedRefs[gen]
		if !found {
			return false, fmt.Errorf("collections: online vector rehydrate missing typed_column_part generation=%d", gen)
		}
		pin, pinErr := c.acquireColumnAssetLifecyclePinSetOwned(ColumnAssetLifecyclePinSetOptions{
			Source: ColumnAssetLifecyclePinSourcePreparedQuery,
			Owner:  "online_vector_rehydrate",
			Refs:   []ColumnAssetRef{typedRef.Ref},
		})
		if pinErr != nil {
			return false, pinErr
		}
		if onPartLoad != nil {
			onPartLoad(gen)
		}
		part, _, loadErr := loadColumnVectorGraphTypedColumnVectorPartAtRootWithCipher(
			rootDir,
			catalog.meta.Name,
			*cfg,
			typedRef,
			physicalRowsByGeneration[gen],
			field,
			adapterColumn,
			manager,
			nil,
			handleColumnAssetCipher(c.db),
		)
		release := func() {
			if part != nil && part.handle != nil {
				_ = part.handle.Release()
			}
			_ = pin.Close()
		}
		if loadErr != nil {
			release()
			return false, loadErr
		}
		defer release()

		for _, row := range rows {
			if physicalPartByGeneration[row.ref.Generation] != row.ref.PartID {
				return false, fmt.Errorf("collections: online vector rehydrate document id %q generation=%d part mismatch", string(row.id), row.ref.Generation)
			}
			var vec []float32
			ok := false
			if part != nil && row.ref.RowIndex >= 0 && row.ref.RowIndex < part.rows {
				start := row.ref.RowIndex * def.Dimensions
				end := start + def.Dimensions
				if start >= 0 && end >= start && end <= len(part.values) {
					cand := part.values[start:end]
					if validateFloat32Vector(cand) == nil && (def.Metric != VectorMetricCosine || vectorNormSquared(cand) != 0) {
						vec = cand
						ok = true
					}
				}
			}
			if row.inBase {
				if !ok {
					setLocalTombstone(row.baseOrd)
					continue
				}
				packVec, hasPackVec := basePack.normalizedVectorForOrdinal(row.baseOrd)
				if !hasPackVec || !onlineBasePackVectorMatchesPrimary(def.Metric, packVec, vec) {
					setLocalTombstone(row.baseOrd)
					if enforceBound && maxDelta > 0 && len(deltaEntries) >= maxDelta {
						overflowed = true
						deltaEntries = nil
						return true, nil
					}
					deltaEntries = append(deltaEntries, onlineVectorDeltaHydrationEntry{
						id:  row.id,
						vec: append([]float32(nil), vec...),
					})
				}
				continue
			}
			if ok {
				if enforceBound && maxDelta > 0 && len(deltaEntries) >= maxDelta {
					overflowed = true
					deltaEntries = nil
					return true, nil
				}
				deltaEntries = append(deltaEntries, onlineVectorDeltaHydrationEntry{
					id:  row.id,
					vec: append([]float32(nil), vec...),
				})
			}
		}
		return false, nil
	}

	flushPending := func() (bool, error) {
		if pendingCount == 0 {
			return false, nil
		}
		for gen, rows := range pendingByGen {
			stop, ferr := processGeneration(gen, rows)
			delete(pendingByGen, gen)
			if ferr != nil {
				clear(pendingByGen)
				pendingCount = 0
				return false, ferr
			}
			if stop {
				clear(pendingByGen)
				pendingCount = 0
				return true, nil
			}
		}
		pendingCount = 0
		return false, nil
	}

	for primary.Valid() {
		if primary.IsDeleted() {
			primary.Next()
			continue
		}
		id := primary.UnsafeKey()
		var ref DocumentRowRef
		if !locatorHasRanges && locator != nil {
			for locator.Valid() && locator.IsDeleted() {
				locator.Next()
			}
		}
		if !locatorHasRanges && locator != nil && locator.Valid() && bytes.Equal(locator.UnsafeKey(), id) && !isColumnPrimaryRowLocatorRangeValue(locator.UnsafeValue()) {
			var decodeErr error
			ref, decodeErr = decodeColumnScoringRowLocatorBorrowedID(id, locator.UnsafeValue())
			if decodeErr != nil {
				return nil, false, true, decodeErr
			}
			locator.Next()
		} else {
			var found bool
			var lookupErr error
			ref, found, _, _, lookupErr = lookupColumnPrimaryRowLocatorAtCatalogRoot(snap, catalog, locatorRoot, id, nil, nil, true)
			if lookupErr != nil {
				return nil, false, true, lookupErr
			}
			if !found {
				return nil, false, true, fmt.Errorf("collections: online vector rehydrate primary/locator ID mismatch at %q", id)
			}
		}

		baseOrd, inBase := lookupBaseOrdinal(id)
		if inBase {
			seenBase[baseOrd>>6] |= uint64(1) << (uint(baseOrd) & 63)
			if baseRef, hasBaseRef := basePack.rowRefForOrdinal(baseOrd); hasBaseRef &&
				baseRef.Generation > 0 && baseRef.PartID > 0 &&
				baseRef.Generation == ref.Generation &&
				baseRef.PartID == ref.PartID &&
				baseRef.RowIndex == ref.RowIndex &&
				baseRef.AppliedCommandLSN == ref.AppliedCommandLSN {
				primary.Next()
				continue
			}
		}

		pendingByGen[ref.Generation] = append(pendingByGen[ref.Generation], pendingRehydrateRow{
			id:      bytes.Clone(id),
			ref:     ref,
			baseOrd: baseOrd,
			inBase:  inBase,
		})
		pendingCount++
		if pendingCount >= maxPendingRehydrateRows {
			stop, ferr := flushPending()
			if ferr != nil {
				return nil, false, true, ferr
			}
			if stop {
				return nil, overflowed, true, nil
			}
		}
		primary.Next()
	}
	if err := primary.Error(); err != nil {
		return nil, false, true, err
	}
	if _, ferr := flushPending(); ferr != nil {
		return nil, false, true, ferr
	}
	return deltaEntries, overflowed, true, nil
}

func onlineDocIDHash64(b []byte) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for _, c := range b {
		h ^= uint64(c)
		h *= prime64
	}
	return h
}

func compareOnlineVectorResults(left, right VectorIndexSearchResult) int {
	if left.Score > right.Score {
		return -1
	}
	if left.Score < right.Score {
		return 1
	}
	return bytes.Compare(left.ID, right.ID)
}

func appendBoundedOnlineVectorResult(matches []VectorIndexSearchResult, result VectorIndexSearchResult, limit int) []VectorIndexSearchResult {
	if limit <= 0 {
		return matches
	}
	if len(matches) == limit && compareOnlineVectorResults(result, matches[len(matches)-1]) >= 0 {
		return matches
	}
	matches = append(matches, result)
	for i := len(matches) - 1; i > 0 && compareOnlineVectorResults(matches[i], matches[i-1]) < 0; i-- {
		matches[i], matches[i-1] = matches[i-1], matches[i]
	}
	if len(matches) > limit {
		matches = matches[:limit]
	}
	return matches
}

// mergeOnlineVectorSearchResults merges base HNSW results and online delta
// results into a deterministic top-K ordered by (Score desc, ID asc).
// If the same document ID appears in both, the online delta result wins.
func mergeOnlineVectorSearchResults(base, delta []VectorIndexSearchResult, topK int) []VectorIndexSearchResult {
	if topK <= 0 {
		return nil
	}
	if len(delta) == 0 {
		if len(base) > topK {
			return base[:topK]
		}
		return base
	}
	if len(base) == 0 {
		if len(delta) > topK {
			return delta[:topK]
		}
		return delta
	}
	deltaIDs := make(map[string]struct{}, len(delta))
	combined := make([]VectorIndexSearchResult, 0, len(base)+len(delta))
	for _, r := range delta {
		deltaIDs[string(r.ID)] = struct{}{}
		combined = append(combined, r)
	}
	for _, r := range base {
		if _, superseded := deltaIDs[string(r.ID)]; superseded {
			continue
		}
		combined = append(combined, r)
	}
	slices.SortFunc(combined, compareOnlineVectorResults)
	if len(combined) > topK {
		combined = combined[:topK]
	}
	return combined
}

func (c *Collection) populateOnlineVectorResultDocuments(results []VectorIndexSearchResult, fetchOpts DocumentFetchOptions, stats *VectorIndexSearchStats) error {
	if len(results) == 0 {
		return nil
	}
	view, err := c.openCollectionReadViewUnchecked()
	if err != nil {
		return err
	}
	defer func() { _ = view.Close() }()
	ids := make([][]byte, len(results))
	for i := range results {
		ids[i] = results[i].ID
	}
	documents, err := view.fetchDocumentsByIDUnchecked(ids, fetchOpts)
	if err != nil {
		return err
	}
	if len(documents.Results) != len(results) {
		return errors.New("collections: online vector document materializer result count mismatch")
	}
	for i := range documents.Results {
		if documents.Results[i].Found {
			results[i].Document = documents.Results[i].Document
		}
	}
	if stats != nil {
		if err := addDocumentMaterializationStatsToVectorStats(stats, documents.Stats); err != nil {
			return err
		}
	}
	return nil
}

// searchVectorIndexOnlineDeltaOnly serves a query directly from the hydrated
// online delta buffer when no base column_graph has been built yet. Both exact
// and quantized query modes are served in exact float32 over the bounded delta
// once the requested quantized index definition and options are validated.
func (c *Collection) searchVectorIndexOnlineDeltaOnly(opts VectorIndexSearchOptions, onlineSnap *onlineVectorIndexSnapshot) (VectorIndexSearchResponse, error) {
	if opts.Context != nil {
		if err := opts.Context.Err(); err != nil {
			return VectorIndexSearchResponse{}, err
		}
	}
	if err := validateVectorIndexSearchRequest(opts.TopK, opts.EfSearch); err != nil {
		return VectorIndexSearchResponse{}, err
	}
	if !opts.IncludeDocuments && documentFetchOptionsHasProjection(opts.DocumentFetchOptions) {
		return VectorIndexSearchResponse{}, errors.New("collections: vector index document projection requires IncludeDocuments")
	}
	queryMode, qErr := normalizeVectorIndexSearchQueryMode(opts.QueryMode, opts.QuantizedIndexName, opts.QuantizedRerankCandidates, opts.TopK)
	if qErr != nil {
		return VectorIndexSearchResponse{}, qErr
	}
	if queryMode.quantized() {
		if _, metricErr := normalizeVectorMetric(onlineSnap.def.Metric); metricErr != nil {
			return VectorIndexSearchResponse{
				IndexName: onlineSnap.def.Name,
				Strategy:  onlineSnap.def.Strategy,
				Status: VectorIndexStatus{
					Name:          onlineSnap.def.Name,
					Strategy:      onlineSnap.def.Strategy,
					State:         VectorIndexStateColumnGraphUnavailable,
					Reason:        VectorIndexReasonColumnGraphUnsupportedMetric,
					RebuildNeeded: true,
				},
			}, fmt.Errorf("%w: column_graph %q quantized query mode %q uses unsupported metric %q", ErrVectorIndexSearchUnavailable, onlineSnap.def.Name, opts.QueryMode, onlineSnap.def.Metric)
		}
		if _, ok := findQuantizedVectorIndex(onlineSnap.def, opts.QuantizedIndexName); !ok {
			return VectorIndexSearchResponse{
				IndexName: onlineSnap.def.Name,
				Strategy:  onlineSnap.def.Strategy,
				Status: VectorIndexStatus{
					Name:          onlineSnap.def.Name,
					Strategy:      onlineSnap.def.Strategy,
					State:         VectorIndexStateColumnGraphRebuildNeeded,
					Reason:        VectorIndexReasonColumnGraphRebuildNeeded,
					RebuildNeeded: true,
				},
			}, fmt.Errorf("%w: column_graph %q quantized index %q is not declared", ErrVectorIndexSearchUnavailable, onlineSnap.def.Name, opts.QuantizedIndexName)
		}
	}
	if onlineSnap.overflowed {
		return VectorIndexSearchResponse{
			IndexName: onlineSnap.def.Name,
			Strategy:  onlineSnap.def.Strategy,
			Status: VectorIndexStatus{
				Name:                  onlineSnap.def.Name,
				Strategy:              onlineSnap.def.Strategy,
				State:                 VectorIndexStateColumnGraphUnavailable,
				Reason:                VectorIndexReasonPhysicalColumnAssetSupportMissing,
				RebuildNeeded:         true,
				OnlineDeltaActive:     false,
				OnlineDeltaVectors:    0,
				OnlineDeltaTombstones: onlineSnap.TombstoneCount(),
			},
		}, fmt.Errorf("%w: online vector delta for %q exceeded OnlineDeltaMaxVectors=%d without physical typed-column asset support", ErrVectorIndexSearchUnavailable, onlineSnap.def.Name, onlineVectorDeltaMaxVectorsForDef(onlineSnap.def))
	}
	if len(opts.Query) == 0 {
		return VectorIndexSearchResponse{}, errors.New("collections: vector query cannot be empty")
	}
	if len(opts.Query) != onlineSnap.def.Dimensions {
		return VectorIndexSearchResponse{}, fmt.Errorf("collections: vector query has dimension %d, want %d", len(opts.Query), onlineSnap.def.Dimensions)
	}
	if err := validateFloat32Vector(opts.Query); err != nil {
		return VectorIndexSearchResponse{}, fmt.Errorf("collections: vector query: %w", err)
	}
	if onlineSnap.def.Metric == VectorMetricCosine {
		if _, err := columnVectorGraphInvNorm(opts.Query); err != nil {
			return VectorIndexSearchResponse{}, fmt.Errorf("collections: cosine vector query: %w", err)
		}
	}
	deltaLive := onlineSnap.DeltaLiveCount()
	var results []VectorIndexSearchResult
	if opts.TopK > 0 {
		var err error
		results, err = onlineSnap.ScoreDeltaFiltered(opts.Query, opts.TopK, nil)
		if err != nil {
			return VectorIndexSearchResponse{}, err
		}
	}
	resp := VectorIndexSearchResponse{
		IndexName: onlineSnap.def.Name,
		Strategy:  onlineSnap.def.Strategy,
		Path:      VectorIndexSearchPathOnlineDelta,
		Status: VectorIndexStatus{
			Name:                  onlineSnap.def.Name,
			Strategy:              onlineSnap.def.Strategy,
			State:                 VectorIndexStateColumnGraphLoaded,
			Loaded:                true,
			OnlineDeltaActive:     deltaLive > 0,
			OnlineDeltaVectors:    deltaLive,
			OnlineDeltaTombstones: onlineSnap.TombstoneCount(),
			BaseGraphGeneration:   0,
		},
		Results: results,
	}
	if opts.TopK > 0 {
		resp.Stats.Candidates = uint64(deltaLive)
		resp.Stats.ColumnGraphDeltaScored = uint64(deltaLive)
	}
	if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedOnly {
		resp.Stats.SearchRouteQuantizedOnly = 1
	} else if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedRerank {
		resp.Stats.SearchRouteQuantizedRerank = 1
	}
	if opts.IncludeDocuments && len(resp.Results) > 0 {
		if opts.Context != nil {
			if err := opts.Context.Err(); err != nil {
				return VectorIndexSearchResponse{}, err
			}
		}
		if err := c.populateOnlineVectorResultDocuments(resp.Results, opts.DocumentFetchOptions, &resp.Stats); err != nil {
			return VectorIndexSearchResponse{}, err
		}
	}
	return resp, nil
}

// recordOnlineVectorUpsertIDs updates hydrated per-index online delta buffers
// and base-ordinal tombstones from the committed snapshot without acquiring
// schema or admission locks.
func (c *Collection) recordOnlineVectorUpsertIDs(documentIDs [][]byte) {
	if c == nil || c.db == nil || len(documentIDs) == 0 {
		return
	}
	defs, _ := c.currentVectorIndexDefinitions()
	if len(defs) == 0 {
		return
	}
	cs := c.getOnlineVectorCollectionState()
	if cs == nil {
		return
	}
	type activeIndex struct {
		def       VectorIndexDefinition
		st        *onlineVectorIndexState
		fieldPath []string
	}
	const enforceBound = true
	var active []activeIndex
	for _, def := range defs {
		if def.Strategy != "" && def.Strategy != VectorIndexStrategyColumnGraph {
			continue
		}
		st := cs.getOrCreate(def)
		st.mu.Lock()
		st.mutationEpoch++
		hydrated := st.hydrated
		st.mu.Unlock()
		if !hydrated {
			continue
		}
		fieldPath, err := parseVectorFieldPath(def.Field)
		if err != nil {
			continue
		}
		active = append(active, activeIndex{def: def, st: st, fieldPath: fieldPath})
	}
	if len(active) == 0 {
		return
	}

	materializer, err := c.NewStoredDocumentJSONMaterializer()
	if err != nil {
		cs.markAllUnhydrated()
		return
	}
	defer func() { _ = materializer.Close() }()

	docs := make([][]byte, len(documentIDs))
	found := make([]bool, len(documentIDs))
	anyMissing := false
	var scratch []byte
	for i, id := range documentIDs {
		if len(id) == 0 {
			continue
		}
		raw, ok, getErr := c.getIntoUnchecked(id, scratch[:0])
		if getErr != nil {
			cs.markAllUnhydrated()
			return
		}
		if !ok {
			anyMissing = true
			continue
		}
		docs[i] = bytes.Clone(raw)
		found[i] = true
		scratch = raw
	}
	if anyMissing {
		cs.markAllUnhydrated()
		return
	}

	for _, idx := range active {
		idx.st.mu.Lock()
		if !idx.st.hydrated {
			idx.st.mu.Unlock()
			continue
		}
		changed := false
		for i, id := range documentIDs {
			if !found[i] {
				continue
			}
			vec, ok, vecErr := vectorFromStoredDocument(materializer, docs[i], idx.fieldPath)
			if vecErr != nil || !ok {
				if idx.st.deleteLocked(id) {
					changed = true
				}
			} else if idx.st.upsertLocked(id, vec, enforceBound) {
				changed = true
			}
		}
		if changed {
			idx.st.publishLocked()
		}
		shouldCompact := idx.st.shouldAutoCompactLocked()
		idx.st.mu.Unlock()
		if shouldCompact {
			c.maybeTriggerAutoCompaction(cs, idx.st)
		}
	}
}

func (c *Collection) openOnlineBaseQuantizedView(ctx context.Context, def VectorIndexDefinition, wantGen uint64) (*onlineBaseQuantizedView, VectorIndexStatus, uint64, error) {
	if c == nil {
		return nil, VectorIndexStatus{}, 0, errCollectionNil
	}
	if c.db == nil {
		return nil, VectorIndexStatus{}, 0, errCollectionDBNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, VectorIndexStatus{}, 0, err
	}
	var view *onlineBaseQuantizedView
	var status VectorIndexStatus
	var openedGen uint64
	err := WithVectorPartitionStorageBarrierWithContextV1(ctx, c.db.Dir(), func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		snap := c.db.AcquireSnapshot()
		if snap == nil {
			return backenddb.ErrClosed
		}
		defer func() { _ = snap.Close() }()
		var openErr error
		view, status, openedGen, openErr = c.openOnlineBaseQuantizedViewAtSnapshot(ctx, def.Name, snap, wantGen)
		return openErr
	})
	if err != nil {
		if view != nil {
			_ = view.close()
			view = nil
		}
		return nil, status, openedGen, err
	}
	return view, status, openedGen, nil
}

const defaultMaxPendingOnlineBaseQuantizedRetirements = 4

var (
	maxPendingOnlineBaseQuantizedRetirements    = defaultMaxPendingOnlineBaseQuantizedRetirements
	onlineBaseQuantizedBeforeLockHookForTest    func()
	onlineBaseQuantizedBeforePublishHookForTest func()
)

func (c *Collection) acquireOnlineBaseQuantizedView(ctx context.Context, onlineSnap *onlineVectorIndexSnapshot) (*onlineBaseQuantizedView, func(), VectorIndexStatus, uint64, error) {
	cs := c.getOnlineVectorCollectionState()
	if cs == nil {
		return nil, nil, VectorIndexStatus{}, 0, errCollectionNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	st := cs.getOrCreate(onlineSnap.def)

	const maxStampRetries = 4
	admittedAfterOwnRotation := false
	for stampRetries := 0; stampRetries < maxStampRetries; {
		if err := ctx.Err(); err != nil {
			return nil, nil, VectorIndexStatus{}, 0, err
		}
		if hook := onlineBaseQuantizedBeforeLockHookForTest; hook != nil {
			hook()
		}

		// Fast path: reuse cached immutable quantized base reader only when
		// generation, schema generation, and handle cipher stamp all match.
		// Resolve wantStamp under st.baseQuantizedMu so a delayed caller with a
		// stale pre-lock stamp can never evict a view installed under a newer stamp.
		var (
			stale       *onlineBaseQuantizedView
			staleFinish func()
			openEpoch   uint64
		)
		st.baseQuantizedMu.Lock()
		wantStamp := resolveHandleColumnAssetCipherStamp(c.db)
		openEpoch = st.baseQuantizedInvalidateEpoch
		limit := maxPendingOnlineBaseQuantizedRetirements
		if v := st.baseQuantized; v != nil {
			if v.baseGraphGeneration == onlineSnap.baseGraphGeneration &&
				v.schemaGeneration == onlineSnap.def.SchemaGeneration &&
				v.cipherStamp == wantStamp {
				v.mu.RLock()
				if !v.closed {
					st.baseQuantizedMu.Unlock()
					return v, v.mu.RUnlock, VectorIndexStatus{}, v.baseGraphGeneration, nil
				}
				v.mu.RUnlock()
			}
			if waitCh := cs.peekBaseQuantizedRetireNotify(st, limit); waitCh != nil {
				st.baseQuantizedMu.Unlock()
				admittedAfterOwnRotation = false
				select {
				case <-waitCh:
					continue
				case <-ctx.Done():
					return nil, nil, VectorIndexStatus{}, 0, ctx.Err()
				}
			}
			if v.cipherStamp != wantStamp {
				stale = v
				st.baseQuantized = nil
				staleFinish = cs.registerBaseQuantizedViewRetirement(st)
				admittedAfterOwnRotation = true
			} else {
				admittedAfterOwnRotation = false
			}
		} else {
			checkLimit := limit
			if admittedAfterOwnRotation && checkLimit > 0 {
				checkLimit++
			}
			if waitCh := cs.peekBaseQuantizedRetireNotify(st, checkLimit); waitCh != nil {
				st.baseQuantizedMu.Unlock()
				admittedAfterOwnRotation = false
				select {
				case <-waitCh:
					continue
				case <-ctx.Done():
					return nil, nil, VectorIndexStatus{}, 0, ctx.Err()
				}
			}
		}
		st.baseQuantizedMu.Unlock()
		if stale != nil {
			retireBaseQuantizedViewAsync(stale, staleFinish)
		}

		newView, status, openedGen, err := c.openOnlineBaseQuantizedView(ctx, onlineSnap.def, onlineSnap.baseGraphGeneration)
		if err != nil {
			return nil, nil, status, openedGen, err
		}
		if newView == nil || openedGen != onlineSnap.baseGraphGeneration {
			if newView != nil {
				_ = newView.close()
			}
			return nil, nil, status, openedGen, nil
		}

		if hook := onlineBaseQuantizedBeforePublishHookForTest; hook != nil {
			hook()
		}

		curStamp := resolveHandleColumnAssetCipherStamp(c.db)
		if newView.cipherStamp != curStamp {
			_ = newView.close()
			stampRetries++
			continue
		}

		st.baseQuantizedMu.Lock()
		if cs.closed.Load() || (c.manager != nil && c.manager.isClosing()) || (c.db != nil && c.db.IsClosing()) {
			st.baseQuantizedMu.Unlock()
			_ = newView.close()
			return nil, nil, status, openedGen, backenddb.ErrClosed
		}
		if curStamp = resolveHandleColumnAssetCipherStamp(c.db); newView.cipherStamp != curStamp {
			st.baseQuantizedMu.Unlock()
			_ = newView.close()
			stampRetries++
			continue
		}
		// Fence against concurrent cache invalidation (CloseVectorIndexPreparedSearchCache
		// or RebuildVectorIndex): do not repopulate st.baseQuantized with a view
		// whose open raced across an invalidation boundary; return it strictly
		// uncached for this search and close it on release.
		if st.baseQuantizedInvalidateEpoch != openEpoch {
			st.baseQuantizedMu.Unlock()
			return newView, func() { _ = newView.close() }, status, openedGen, nil
		}
		if existing := st.baseQuantized; existing != nil &&
			existing.baseGraphGeneration == newView.baseGraphGeneration &&
			existing.schemaGeneration == newView.schemaGeneration &&
			existing.cipherStamp == newView.cipherStamp {
			existing.mu.RLock()
			if !existing.closed {
				st.baseQuantizedMu.Unlock()
				_ = newView.close()
				return existing, existing.mu.RUnlock, status, existing.baseGraphGeneration, nil
			}
			existing.mu.RUnlock()
		}
		old := st.baseQuantized
		var oldFinish func()
		pubLimit := maxPendingOnlineBaseQuantizedRetirements
		if old != nil {
			if waitCh := cs.peekBaseQuantizedRetireNotify(st, pubLimit); waitCh != nil {
				st.baseQuantizedMu.Unlock()
				_ = newView.close()
				admittedAfterOwnRotation = false
				select {
				case <-waitCh:
					continue
				case <-ctx.Done():
					return nil, nil, VectorIndexStatus{}, 0, ctx.Err()
				}
			}
			oldFinish = cs.registerBaseQuantizedViewRetirement(st)
		} else {
			checkLimit := pubLimit
			if admittedAfterOwnRotation && checkLimit > 0 {
				checkLimit++
			}
			if waitCh := cs.peekBaseQuantizedRetireNotify(st, checkLimit); waitCh != nil {
				st.baseQuantizedMu.Unlock()
				_ = newView.close()
				admittedAfterOwnRotation = false
				select {
				case <-waitCh:
					continue
				case <-ctx.Done():
					return nil, nil, VectorIndexStatus{}, 0, ctx.Err()
				}
			}
		}
		st.baseQuantized = newView
		newView.mu.RLock()
		st.baseQuantizedMu.Unlock()
		if old != nil {
			retireBaseQuantizedViewAsync(old, oldFinish)
		}
		return newView, newView.mu.RUnlock, status, openedGen, nil
	}
	return nil, nil, VectorIndexStatus{}, 0, fmt.Errorf("%w: column_graph %q handle cipher policy changed concurrently while opening online quantized view", ErrVectorIndexSearchUnavailable, onlineSnap.def.Name)
}

func (c *Collection) evictOnlineBaseQuantizedView(indexName string, target *onlineBaseQuantizedView) {
	if c == nil || target == nil {
		return
	}
	cs := c.getOnlineVectorCollectionState()
	if cs == nil {
		return
	}
	cs.mu.RLock()
	st := cs.indexes[indexName]
	cs.mu.RUnlock()
	if st == nil {
		return
	}
	st.baseQuantizedMu.Lock()
	var (
		evicted *onlineBaseQuantizedView
		finish  func()
	)
	if st.baseQuantized == target {
		evicted = st.baseQuantized
		st.baseQuantized = nil
		finish = cs.registerBaseQuantizedViewRetirement(st)
	}
	st.baseQuantizedMu.Unlock()
	if evicted != nil {
		retireBaseQuantizedViewAsync(evicted, finish)
	}
}

// searchVectorIndexOnlineHybrid traverses the persisted base column_graph
// pinned to onlineSnap.baseGraphGeneration with tombstone skipping (preserving
// graph connectivity by expanding tombstoned neighbors) and merges live online
// delta vectors into a deterministic top-K. Both exact and quantized
// (quantized_rerank / quantized_only) query modes are supported; live delta
// vectors are always scored in exact float32.
//
// Auto-compaction interaction: mutations remain served through online_hybrid_hnsw
// until DefaultOnlineVectorDeltaMaxVectors (4096) or
// DefaultOnlineVectorTombstoneRatio (0.20) triggers background compaction
// (CompactVectorIndex / RebuildVectorIndex), which publishes a new base
// generation and invalidates cached base quantized views automatically.
func (c *Collection) searchVectorIndexOnlineHybrid(opts VectorIndexSearchOptions, onlineSnap *onlineVectorIndexSnapshot) (VectorIndexSearchResponse, error) {
	return c.searchVectorIndexOnlineHybridWithScratch(opts, onlineSnap, nil)
}

func (c *Collection) searchVectorIndexOnlineHybridWithScratch(opts VectorIndexSearchOptions, onlineSnap *onlineVectorIndexSnapshot, scratch *columnVectorGraphNativeSearchScratch) (VectorIndexSearchResponse, error) {
	if opts.Context != nil {
		if err := opts.Context.Err(); err != nil {
			return VectorIndexSearchResponse{}, err
		}
	}
	if err := validateVectorIndexSearchRequest(opts.TopK, opts.EfSearch); err != nil {
		return VectorIndexSearchResponse{}, err
	}
	if !opts.IncludeDocuments && documentFetchOptionsHasProjection(opts.DocumentFetchOptions) {
		return VectorIndexSearchResponse{}, errors.New("collections: vector index document projection requires IncludeDocuments")
	}
	statsMode, err := columnVectorGraphNativeSearchStatsModeFromPublic(opts.StatsMode)
	if err != nil {
		return VectorIndexSearchResponse{}, err
	}
	queryMode, err := normalizeVectorIndexSearchQueryMode(opts.QueryMode, opts.QuantizedIndexName, opts.QuantizedRerankCandidates, opts.TopK)
	if err != nil {
		return VectorIndexSearchResponse{}, err
	}
	if scratch == nil {
		var localScratch columnVectorGraphNativeSearchScratch
		scratch = &localScratch
	}

	const maxGenRetries = 8
	for attempt := 0; attempt < maxGenRetries; attempt++ {
		if opts.Context != nil {
			if err := opts.Context.Err(); err != nil {
				return VectorIndexSearchResponse{}, err
			}
		}
		if onlineSnap == nil {
			return c.searchVectorIndexOneShot(opts)
		}
		if onlineSnap.overflowed {
			return VectorIndexSearchResponse{
				IndexName: onlineSnap.def.Name,
				Strategy:  onlineSnap.def.Strategy,
				Status: VectorIndexStatus{
					Name:                  onlineSnap.def.Name,
					Strategy:              onlineSnap.def.Strategy,
					State:                 VectorIndexStateColumnGraphRebuildNeeded,
					Reason:                VectorIndexReasonColumnGraphRebuildNeeded,
					RebuildNeeded:         true,
					OnlineDeltaActive:     false,
					OnlineDeltaVectors:    0,
					OnlineDeltaTombstones: onlineSnap.TombstoneCount(),
					BaseGraphGeneration:   onlineSnap.baseGraphGeneration,
				},
			}, fmt.Errorf("%w: online vector delta for %q exceeded OnlineDeltaMaxVectors=%d; compact or rebuild index", ErrVectorIndexSearchUnavailable, onlineSnap.def.Name, onlineVectorDeltaMaxVectorsForDef(onlineSnap.def))
		}
		if onlineSnap.baseGraphGeneration == 0 {
			return c.searchVectorIndexOnlineDeltaOnly(opts, onlineSnap)
		}

		excludedDocIDs := onlineSnap.baseExcludedDocIDs()
		baseTopK := opts.TopK
		if onlineSnap.baseRowCount > 0 && baseTopK > onlineSnap.baseRowCount {
			baseTopK = onlineSnap.baseRowCount
		}
		efSearch := opts.EfSearch
		if efSearch == 0 {
			efSearch = onlineSnap.def.EfSearch
		}
		if efSearch < baseTopK {
			efSearch = baseTopK
		}
		quantizedRerankCandidates := opts.QuantizedRerankCandidates
		if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedRerank && quantizedRerankCandidates > 0 && onlineSnap.baseRowCount > 0 && quantizedRerankCandidates > onlineSnap.baseRowCount {
			quantizedRerankCandidates = onlineSnap.baseRowCount
		}
		totalExcluded := onlineSnap.tombstoneCount + len(excludedDocIDs)
		if totalExcluded > 0 && onlineSnap.baseRowCount > 0 {
			liveCount := onlineSnap.baseRowCount - totalExcluded
			if liveCount <= 0 {
				liveCount = 1
			}
			if liveCount < onlineSnap.baseRowCount {
				liveRatio := float64(liveCount) / float64(onlineSnap.baseRowCount)
				boosted := int(math.Ceil(float64(efSearch) / liveRatio))
				if boosted > efSearch {
					efSearch = min(boosted, onlineSnap.baseRowCount)
				}
				if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedRerank && quantizedRerankCandidates > 0 {
					boostedRerank := int(math.Ceil(float64(quantizedRerankCandidates) / liveRatio))
					if boostedRerank > quantizedRerankCandidates {
						quantizedRerankCandidates = min(boostedRerank, onlineSnap.baseRowCount)
					}
				}
			}
		}
		if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedRerank && quantizedRerankCandidates > 0 && quantizedRerankCandidates < baseTopK {
			quantizedRerankCandidates = baseTopK
		}
		if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedRerank && quantizedRerankCandidates > efSearch && onlineSnap.baseRowCount > 0 {
			efSearch = min(quantizedRerankCandidates, onlineSnap.baseRowCount)
		}

		deltaLive := onlineSnap.DeltaLiveCount()
		tombstoneTotal := onlineSnap.TombstoneCount()
		baseResp := VectorIndexSearchResponse{
			IndexName: onlineSnap.def.Name,
			Strategy:  onlineSnap.def.Strategy,
			Path:      VectorIndexSearchPathOnlineHybridHNSW,
			Status: VectorIndexStatus{
				Name:                  onlineSnap.def.Name,
				Strategy:              onlineSnap.def.Strategy,
				State:                 VectorIndexStateColumnGraphLoaded,
				Loaded:                true,
				OnlineDeltaActive:     deltaLive > 0 || tombstoneTotal > 0,
				OnlineDeltaVectors:    deltaLive,
				OnlineDeltaTombstones: tombstoneTotal,
				BaseGraphGeneration:   onlineSnap.baseGraphGeneration,
			},
		}

		var baseResults []VectorIndexSearchResult
		usedBasePack := false
		if queryMode.quantized() {
			if _, metricErr := normalizeVectorMetric(onlineSnap.def.Metric); metricErr != nil {
				baseResp.Path = ""
				baseResp.Status = VectorIndexStatus{
					Name:                onlineSnap.def.Name,
					Strategy:            onlineSnap.def.Strategy,
					State:               VectorIndexStateColumnGraphUnavailable,
					Reason:              VectorIndexReasonColumnGraphUnsupportedMetric,
					RebuildNeeded:       true,
					BaseGraphGeneration: onlineSnap.baseGraphGeneration,
				}
				return baseResp, fmt.Errorf("%w: column_graph %q quantized online search uses unsupported metric %q", ErrVectorIndexSearchUnavailable, onlineSnap.def.Name, onlineSnap.def.Metric)
			}
			view, releaseView, openStatus, openedGen, openErr := c.acquireOnlineBaseQuantizedView(opts.Context, onlineSnap)
			if openErr != nil {
				baseResp.Path = ""
				if openStatus.Name != "" {
					baseResp.Status = openStatus
				} else {
					baseResp.Status = VectorIndexStatus{
						Name:                onlineSnap.def.Name,
						Strategy:            onlineSnap.def.Strategy,
						State:               VectorIndexStateColumnGraphRebuildNeeded,
						Reason:              VectorIndexReasonColumnGraphAssetMismatch,
						Loaded:              false,
						RebuildNeeded:       true,
						BaseGraphGeneration: onlineSnap.baseGraphGeneration,
					}
				}
				return baseResp, openErr
			}
			if view == nil || openedGen != onlineSnap.baseGraphGeneration {
				if releaseView != nil {
					releaseView()
				}
				refreshed, refreshedStatus, rErr := c.onlineVectorSnapshot(opts.IndexName)
				if rErr != nil {
					return VectorIndexSearchResponse{
						IndexName: opts.IndexName,
						Strategy:  refreshedStatus.Strategy,
						Status:    refreshedStatus,
					}, rErr
				}
				onlineSnap = refreshed
				continue
			}

			searchOpts := columnVectorGraphNativeSearchOptions{
				Context:                   opts.Context,
				TopK:                      baseTopK,
				EfSearch:                  efSearch,
				ScoreBatchMode:            opts.scoreBatchMode,
				StatsMode:                 statsMode,
				QueryMode:                 queryMode,
				QuantizedIndexName:        opts.QuantizedIndexName,
				QuantizedRerankCandidates: quantizedRerankCandidates,
				TombstonedOrdinals:        onlineSnap.TombstoneBitset(),
				TombstonedDocIDs:          excludedDocIDs,
			}
			// Always validate quantized index & assets even if all base rows are
			// tombstoned so missing quantized assets never fail open.
			if valErr := view.reader.validateQuantizedNativeSearchOptions(queryMode, searchOpts); valErr != nil {
				baseResp.Stats = collectionVectorIndexPreparedQuantizedValidationStats(view.reader, view.routeStats, opts.QuantizedIndexName, queryMode)
				_, declared := findQuantizedVectorIndex(view.reader.def, opts.QuantizedIndexName)
				releaseView()
				if declared {
					// Evict failed quantized view so a transient asset load failure
					// does not permanently poison the cache for subsequent queries.
					c.evictOnlineBaseQuantizedView(onlineSnap.def.Name, view)
				}
				baseResp.Path = ""
				baseResp.Status.State = VectorIndexStateColumnGraphUnavailable
				baseResp.Status.Reason = VectorIndexReasonColumnGraphAssetMismatch
				baseResp.Status.Loaded = false
				baseResp.Status.RebuildNeeded = true
				return baseResp, valErr
			}
			if len(opts.Query) != onlineSnap.def.Dimensions {
				releaseView()
				return VectorIndexSearchResponse{}, fmt.Errorf("collections: column_graph %q query dims=%d want %d: %w", onlineSnap.def.Name, len(opts.Query), onlineSnap.def.Dimensions, errColumnVectorGraphNativeSearchQueryDimensionMismatch)
			}
			if onlineSnap.baseRowCount > onlineSnap.tombstoneCount && baseTopK > 0 {
				var rawBase []columnVectorGraphNativeSearchResult
				var searchStats columnVectorGraphNativeSearchStats
				var searchErr error
				if pack, ok := collectionScalarU8PreparedTraversalPackForReader(view.reader, queryMode, statsMode, opts.QuantizedIndexName); ok {
					rawBase, searchStats, searchErr = view.reader.SearchCosineScalarU8PreparedTraversal(pack, opts.Query, searchOpts, scratch)
				} else if pack, ok := collectionHalfPrecisionPreparedTraversalPackForReader(view.reader, queryMode, statsMode, opts.QuantizedIndexName); ok {
					rawBase, searchStats, searchErr = view.reader.SearchCosineHalfPrecisionPreparedTraversal(pack, opts.Query, searchOpts, scratch)
				} else if pack, ok := collectionFP8E4M3PreparedTraversalPackForReader(view.reader, queryMode, statsMode, opts.QuantizedIndexName); ok {
					rawBase, searchStats, searchErr = view.reader.SearchCosineFP8E4M3PreparedTraversal(pack, opts.Query, searchOpts, scratch)
				} else if pack, ok := collectionSQ4PreparedTraversalPackForReader(view.reader, queryMode, statsMode, opts.QuantizedIndexName); ok {
					rawBase, searchStats, searchErr = view.reader.SearchCosineSQ4PreparedTraversal(pack, opts.Query, searchOpts, scratch)
				} else if view.reader.rabitqHNSWSearchPackPreparedRouteEligible(queryMode, opts.QuantizedIndexName, statsMode) {
					rawBase, searchStats, searchErr = view.reader.searchRabitQCosinePreparedHNSWPack(opts.Query, searchOpts, scratch)
				} else if view.reader.brqHNSWSearchPackPreparedRouteEligible(queryMode, opts.QuantizedIndexName, statsMode) {
					rawBase, searchStats, searchErr = view.reader.searchBRQCosinePreparedHNSWPack(opts.Query, searchOpts, scratch)
				} else {
					rawBase, searchStats, searchErr = view.reader.SearchCosine(opts.Query, searchOpts, scratch)
				}
				baseResp.Stats = vectorIndexSearchStatsFromInternal(searchStats, columnPhysicalRowReaderStats{})
				view.routeStats.apply(&baseResp.Stats)
				if searchErr != nil {
					releaseView()
					baseResp.Path = ""
					baseResp.Status.Loaded = false
					if errors.Is(searchErr, ErrVectorIndexSearchUnavailable) {
						c.evictOnlineBaseQuantizedView(onlineSnap.def.Name, view)
						baseResp.Status.State = VectorIndexStateColumnGraphUnavailable
						baseResp.Status.Reason = VectorIndexReasonColumnGraphAssetMismatch
						baseResp.Status.RebuildNeeded = true
					}
					return baseResp, searchErr
				}
				usedBasePack = true
				if len(rawBase) > 0 {
					baseResults, err = copyVectorIndexSearchResultsToOwned(rawBase)
					if err != nil {
						releaseView()
						return baseResp, err
					}
				}
			} else {
				if _, normErr := columnVectorGraphInvNormForMetric(onlineSnap.def.Metric, opts.Query); normErr != nil {
					releaseView()
					return VectorIndexSearchResponse{}, fmt.Errorf("collections: column_graph %q query norm: %w: %w", onlineSnap.def.Name, errColumnVectorGraphNativeSearchQueryNormInvalid, normErr)
				}
				baseResp.Stats = collectionVectorIndexPreparedQuantizedValidationStats(view.reader, view.routeStats, opts.QuantizedIndexName, queryMode)
			}
			releaseView()
		} else if onlineSnap.baseRowCount > onlineSnap.tombstoneCount && baseTopK > 0 {
			searchCtx := opts.Context
			if searchCtx == nil {
				searchCtx = context.Background()
			}
			if err := searchCtx.Err(); err != nil {
				return baseResp, err
			}
			snap := c.db.AcquireSnapshot()
			if snap == nil {
				return baseResp, backenddb.ErrClosed
			}
			pack, openedGen, ok, packErr := c.openOnlineBaseHNSWSearchPackAtSnapshotWithContext(searchCtx, onlineSnap.def, snap)
			_ = snap.Close()
			if packErr != nil {
				return baseResp, packErr
			}
			if !ok || pack == nil {
				baseResp.Path = ""
				baseResp.Status = VectorIndexStatus{
					Name:                onlineSnap.def.Name,
					Strategy:            onlineSnap.def.Strategy,
					State:               VectorIndexStateColumnGraphRebuildNeeded,
					Reason:              VectorIndexReasonColumnGraphAssetMismatch,
					Loaded:              false,
					RebuildNeeded:       true,
					BaseGraphGeneration: onlineSnap.baseGraphGeneration,
				}
				return baseResp, fmt.Errorf("%w: online_hybrid_hnsw base hnsw_search_pack unavailable for %q", ErrVectorIndexSearchUnavailable, onlineSnap.def.Name)
			}
			if openedGen != onlineSnap.baseGraphGeneration {
				_ = pack.Close()
				refreshed, refreshedStatus, rErr := c.onlineVectorSnapshot(opts.IndexName)
				if rErr != nil {
					return VectorIndexSearchResponse{
						IndexName: opts.IndexName,
						Strategy:  refreshedStatus.Strategy,
						Status:    refreshedStatus,
					}, rErr
				}
				onlineSnap = refreshed
				continue
			}
			rawBase, searchStats, searchErr := pack.searchCosineWithContext(searchCtx, opts.Query, columnVectorGraphNativeSearchOptions{
				TopK:                      baseTopK,
				EfSearch:                  efSearch,
				ScoreBatchMode:            opts.scoreBatchMode,
				StatsMode:                 statsMode,
				QueryMode:                 queryMode,
				QuantizedIndexName:        opts.QuantizedIndexName,
				QuantizedRerankCandidates: opts.QuantizedRerankCandidates,
				TombstonedOrdinals:        onlineSnap.TombstoneBitset(),
				TombstonedDocIDs:          excludedDocIDs,
			}, scratch)
			baseResp.Stats = vectorIndexSearchStatsFromInternal(searchStats, columnPhysicalRowReaderStats{})
			if searchErr != nil {
				_ = pack.Close()
				return baseResp, searchErr
			}
			usedBasePack = true
			if len(rawBase) > 0 {
				baseResults, err = copyVectorIndexSearchResultsToOwned(rawBase)
				if err != nil {
					_ = pack.Close()
					return baseResp, err
				}
			}
			_ = pack.Close()
		}
		if usedBasePack || onlineSnap.baseGraphGeneration != 0 {
			baseResp.Stats.SearchRouteHNSWSearchPack = 1
			baseResp.Stats.HNSWSearchPackActive = 1
		}

		if opts.Context != nil {
			if err := opts.Context.Err(); err != nil {
				return VectorIndexSearchResponse{}, err
			}
		}
		if opts.TopK == 0 {
			if len(opts.Query) == 0 {
				return VectorIndexSearchResponse{}, errors.New("collections: vector query cannot be empty")
			}
			if len(opts.Query) != onlineSnap.def.Dimensions {
				return VectorIndexSearchResponse{}, fmt.Errorf("collections: column_graph %q query dims=%d want %d: %w", onlineSnap.def.Name, len(opts.Query), onlineSnap.def.Dimensions, errColumnVectorGraphNativeSearchQueryDimensionMismatch)
			}
			if err := validateFloat32Vector(opts.Query); err != nil {
				return VectorIndexSearchResponse{}, fmt.Errorf("collections: vector query: %w", err)
			}
			if onlineSnap.def.Metric == VectorMetricCosine {
				if _, normErr := columnVectorGraphInvNorm(opts.Query); normErr != nil {
					return VectorIndexSearchResponse{}, fmt.Errorf("collections: column_graph %q query norm: %w: %w", onlineSnap.def.Name, errColumnVectorGraphNativeSearchQueryNormInvalid, normErr)
				}
			}
			return baseResp, nil
		}
		deltaResults, err := onlineSnap.ScoreDeltaFiltered(opts.Query, opts.TopK, nil)
		if err != nil {
			return baseResp, err
		}
		merged := mergeOnlineVectorSearchResults(baseResults, deltaResults, opts.TopK)
		baseResp.Results = merged
		baseResp.Stats.Candidates += uint64(deltaLive)
		baseResp.Stats.ColumnGraphDeltaScored = uint64(deltaLive)
		if opts.IncludeDocuments && len(baseResp.Results) > 0 {
			if opts.Context != nil {
				if err := opts.Context.Err(); err != nil {
					return VectorIndexSearchResponse{}, err
				}
			}
			if err := c.populateOnlineVectorResultDocuments(baseResp.Results, opts.DocumentFetchOptions, &baseResp.Stats); err != nil {
				return baseResp, err
			}
		}
		return baseResp, nil
	}
	return VectorIndexSearchResponse{
		IndexName: opts.IndexName,
		Status: VectorIndexStatus{
			Name:          opts.IndexName,
			State:         VectorIndexStateColumnGraphRebuildNeeded,
			Reason:        VectorIndexReasonColumnGraphAssetMismatch,
			RebuildNeeded: true,
		},
	}, fmt.Errorf("%w: online_hybrid_hnsw base generation changed concurrently for %q", ErrVectorIndexSearchUnavailable, opts.IndexName)
}

func copyOnlineVectorResultsToBuffer(results []VectorIndexSearchResult, buffer *VectorIndexSearchBuffer) []VectorIndexSearchResult {
	if buffer == nil {
		return results
	}
	buffer.resetSearch()
	if len(results) == 0 {
		buffer.results = buffer.results[:0]
		return buffer.results
	}
	totalIDBytes := 0
	for _, r := range results {
		totalIDBytes += len(r.ID)
	}
	buffer.results = resizeVectorIndexSearchResultBuffer(buffer.results, len(results))
	buffer.idBytes = resizeVectorIndexSearchByteBuffer(buffer.idBytes, totalIDBytes)
	offset := 0
	for i, r := range results {
		end := offset + len(r.ID)
		copy(buffer.idBytes[offset:end], r.ID)
		buffer.results[i] = VectorIndexSearchResult{
			ID:       buffer.idBytes[offset:end:end],
			Ordinal:  r.Ordinal,
			Score:    r.Score,
			Document: r.Document,
		}
		offset = end
	}
	return buffer.results
}
