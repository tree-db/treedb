package collections

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"sort"
	"strings"
	"time"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/ordinalset"
	"treedb.dev/internal/tree"
)

type textV2SearchContext struct {
	reqCtx                context.Context
	collectionName        string
	indexName             string
	docIDRootName         string
	termsRootName         string
	postingBlocksRootName string
	normBlocksRootName    string
	positionsRootName     string
	docMapRootName        string
	status                textV2IndexStatusValue
	corpus                textV2CorpusStatsValue
	termStats             map[string]textV2TermStatsValue
	termWeights           map[string]float64
	fieldStats            []textV2FieldStatsValue
	fieldWeights          []float64
	fieldNames            []string
}

func (ctx *textV2SearchContext) termWeight(term string) float64 {
	if ctx == nil || len(ctx.termWeights) == 0 {
		return 1
	}
	if w, ok := ctx.termWeights[term]; ok && w > 0 {
		return w
	}
	return 1
}

type textV2SearchCandidatePosting struct {
	term  string
	value textV2SearchPostingValue
}

type textV2SearchPostingValue struct {
	generation    uint64
	termFrequency uint32
	fieldCount    int
	inlineFields  [4]uint32
	fields        []uint32
}

func (p textV2SearchPostingValue) fieldFrequency(i int) uint32 {
	if i < 0 || i >= p.fieldCount {
		return 0
	}
	if p.fieldCount <= len(p.inlineFields) {
		return p.inlineFields[i]
	}
	return p.fields[i]
}

type textV2SearchCandidate struct {
	ordinal    uint64
	generation uint64
	documentID []byte
	postings   [2]textV2SearchCandidatePosting
	overflow   []textV2SearchCandidatePosting
	postingsN  int
	score      float64
}

func (c *textV2SearchCandidate) postingCount() int {
	if c == nil {
		return 0
	}
	return c.postingsN
}

func (c *textV2SearchCandidate) postingAt(i int) textV2SearchCandidatePosting {
	if i < len(c.postings) {
		return c.postings[i]
	}
	return c.overflow[i-len(c.postings)]
}

func (c *textV2SearchCandidate) postingForTerm(term string) (textV2SearchPostingValue, bool) {
	if c == nil {
		return textV2SearchPostingValue{}, false
	}
	for i := 0; i < c.postingsN; i++ {
		posting := c.postingAt(i)
		if posting.term == term {
			return posting.value, true
		}
	}
	return textV2SearchPostingValue{}, false
}

func (c *textV2SearchCandidate) addPosting(term string, entry textV2PostingBlockEntry, fieldCount int) error {
	value, err := textV2SearchPostingValueFromEntry(entry, fieldCount)
	if err != nil {
		return err
	}
	return c.addPostingValue(term, value)
}

func (c *textV2SearchCandidate) addPostingValue(term string, value textV2SearchPostingValue) error {
	if c == nil {
		return nil
	}
	for i := 0; i < c.postingsN; i++ {
		posting := c.postingAt(i)
		if posting.term != term {
			continue
		}
		if posting.value.generation == value.generation {
			return errMalformedTextStorage("duplicate text-v2 posting for term %q ordinal %d generation %d", term, c.ordinal, value.generation)
		}
		if value.generation > posting.value.generation {
			if i < len(c.postings) {
				c.postings[i].value = value
			} else {
				c.overflow[i-len(c.postings)].value = value
			}
		}
		return nil
	}
	posting := textV2SearchCandidatePosting{term: term, value: value}
	if c.postingsN < len(c.postings) {
		c.postings[c.postingsN] = posting
	} else {
		c.overflow = append(c.overflow, posting)
	}
	c.postingsN++
	return nil
}

type textV2NormBlockMinSummary struct {
	hasLive  bool
	complete bool
	mins     []uint32
}

const (
	textV2SearchDefaultDocMapMaxBlocks = 4
	textV2SearchMaxNormBlocks          = 32
)

type textV2SearchBlockCache struct {
	normBlocks         map[uint64]textV2SearchNormBlock
	flatNormSlots      []*textV2SearchFlatNormBlock
	normBlockMins      map[uint64]textV2NormBlockMinSummary
	normBlockPool      []textV2SearchNormBlock
	lastNormBlockStart uint64
	lastNormBlock      textV2SearchNormBlock
	normRawScratch     []byte
	normReaderInit     bool
	normReader         *backenddb.SnapshotRootReader
	docMapBlocks       map[uint64]textV2SearchDocMapBlock
	docMapBlockPool    []textV2SearchDocMapBlock
	docMapRawScratch   []byte
	// Immutable for this query. Nil/all retain complete blocks, including
	// historical entries; strict filters retain only their selected ordinals.
	allowed *textV2SearchOrdinalAllowSet
	// Optional hard cap on retained sidecar blocks per map during monotonic
	// streaming scans (0 = unbounded).
	maxBlocks int
	// Optional override for normBlocks and normBlockMins capacity (0 = maxBlocks).
	maxNormBlocks int
}

func (cache *textV2SearchBlockCache) effectiveMaxNormBlocks() int {
	if cache == nil {
		return 0
	}
	if cache.maxNormBlocks > 0 {
		return cache.maxNormBlocks
	}
	return cache.maxBlocks
}

func (cache *textV2SearchBlockCache) recycleNormBlock(block textV2SearchNormBlock) {
	if cache == nil || len(cache.normBlockPool) >= 4 {
		return
	}
	maxNorm := cache.effectiveMaxNormBlocks()
	if maxNorm > 0 && len(cache.normBlocks)+len(cache.normBlockPool) >= maxNorm {
		return
	}
	if block.flat == nil && cap(block.Entries) == 0 && cap(block.FieldLengths) == 0 {
		return
	}
	if block.flat != nil {
		block.flat.blockStart = 0
		block.flat.present = [2]uint64{}
	}
	block.Entries = block.Entries[:0]
	block.FieldLengths = block.FieldLengths[:0]
	cache.normBlockPool = append(cache.normBlockPool, block)
}

func (cache *textV2SearchBlockCache) borrowNormBlock() textV2SearchNormBlock {
	if cache == nil || len(cache.normBlockPool) == 0 {
		return textV2SearchNormBlock{}
	}
	n := len(cache.normBlockPool) - 1
	b := cache.normBlockPool[n]
	cache.normBlockPool = cache.normBlockPool[:n]
	return b
}

func (cache *textV2SearchBlockCache) recycleDocMapBlock(block textV2SearchDocMapBlock) {
	if cache == nil || len(cache.docMapBlockPool) >= 4 {
		return
	}
	if cache.maxBlocks > 0 && len(cache.docMapBlocks)+len(cache.docMapBlockPool) >= cache.maxBlocks {
		return
	}
	if cap(block.Entries) == 0 && cap(block.idArena) == 0 {
		return
	}
	block.Entries = block.Entries[:0]
	block.idArena = block.idArena[:0]
	cache.docMapBlockPool = append(cache.docMapBlockPool, block)
}

func (cache *textV2SearchBlockCache) borrowDocMapBlock() textV2SearchDocMapBlock {
	if cache == nil || len(cache.docMapBlockPool) == 0 {
		return textV2SearchDocMapBlock{}
	}
	n := len(cache.docMapBlockPool) - 1
	b := cache.docMapBlockPool[n]
	cache.docMapBlockPool = cache.docMapBlockPool[:n]
	return b
}

func (cache *textV2SearchBlockCache) evictBefore(ordinal uint64) {
	if cache == nil || ordinal == 0 {
		return
	}
	for _, slot := range cache.flatNormSlots {
		if slot != nil && slot.blockStart != 0 && slot.blockSize > 0 && slot.blockStart <= math.MaxUint64-uint64(slot.blockSize) && slot.blockStart+uint64(slot.blockSize) <= ordinal {
			if cache.lastNormBlockStart == slot.blockStart {
				cache.lastNormBlockStart = 0
				cache.lastNormBlock = textV2SearchNormBlock{}
			}
			slot.blockStart = 0
			slot.present = [2]uint64{}
		}
	}
	for blockStart, block := range cache.normBlocks {
		if block.BlockSize > 0 && blockStart <= math.MaxUint64-uint64(block.BlockSize) && blockStart+uint64(block.BlockSize) <= ordinal {
			delete(cache.normBlocks, blockStart)
			if cache.lastNormBlockStart == blockStart {
				cache.lastNormBlockStart = 0
				cache.lastNormBlock = textV2SearchNormBlock{}
			}
			cache.recycleNormBlock(block)
		}
	}
	for blockStart := range cache.normBlockMins {
		if blockStart <= math.MaxUint64-uint64(textV2DefaultNormBlockSize) && blockStart+uint64(textV2DefaultNormBlockSize) <= ordinal {
			delete(cache.normBlockMins, blockStart)
		}
	}
	for blockStart, block := range cache.docMapBlocks {
		if block.BlockSize > 0 && blockStart <= math.MaxUint64-uint64(block.BlockSize) && blockStart+uint64(block.BlockSize) <= ordinal {
			delete(cache.docMapBlocks, blockStart)
			cache.recycleDocMapBlock(block)
		}
	}
}

func (cache *textV2SearchBlockCache) putNormBlockMinSummary(blockStart uint64, summary textV2NormBlockMinSummary) {
	if cache.normBlockMins == nil {
		cache.normBlockMins = make(map[uint64]textV2NormBlockMinSummary)
	}
	maxNorm := cache.effectiveMaxNormBlocks()
	if _, exists := cache.normBlockMins[blockStart]; !exists && maxNorm > 0 && len(cache.normBlockMins) >= maxNorm {
		evictTextV2SmallestBlockKey(cache.normBlockMins)
	}
	cache.normBlockMins[blockStart] = summary
}

func evictTextV2SmallestBlockKey[V any](m map[uint64]V) {
	var oldest uint64
	hasOldest := false
	for k := range m {
		if !hasOldest || k < oldest {
			oldest = k
			hasOldest = true
		}
	}
	if hasOldest {
		delete(m, oldest)
	}
}

type textV2SearchFlatNormBlock struct {
	blockStart      uint64
	blockSize       uint32
	fieldCount      uint32
	present         [2]uint64
	flags           [128]byte
	gen             [128]uint64
	len16           []uint16
	len32           []uint32
	lenScratch      [4]uint32
	lenScratchSlice []uint32
}

func (f *textV2SearchFlatNormBlock) generationAt(slot uint64) uint64 {
	return f.gen[slot]
}

func (f *textV2SearchFlatNormBlock) lengthsAt(slot uint64) []uint32 {
	fc := int(f.fieldCount)
	base := int(slot) * fc
	if f.len32 != nil {
		return f.len32[base : base+fc]
	}
	var out []uint32
	if fc <= len(f.lenScratch) {
		out = f.lenScratch[:fc]
	} else {
		if cap(f.lenScratchSlice) < fc {
			f.lenScratchSlice = make([]uint32, fc)
		}
		out = f.lenScratchSlice[:fc]
	}
	for j := 0; j < fc; j++ {
		out[j] = uint32(f.len16[base+j])
	}
	return out
}

func (f *textV2SearchFlatNormBlock) lengthAt(slot uint64, fieldIdx int) uint32 {
	idx := int(slot)*int(f.fieldCount) + fieldIdx
	if f.len32 != nil {
		return f.len32[idx]
	}
	return uint32(f.len16[idx])
}

type textV2SearchNormBlock struct {
	BlockStart   uint64
	BlockSize    uint32
	FieldCount   uint32
	Entries      []textV2SearchNormEntry
	FieldLengths []uint32
	flat         *textV2SearchFlatNormBlock
}

type textV2SearchNormEntry struct {
	Ordinal      uint64
	Generation   uint64
	Flags        byte
	FieldLengths []uint32
}

func (e textV2SearchNormEntry) tombstoned() bool { return e.Flags&textV2DocFlagTombstone != 0 }

type textV2SearchDocMapBlock struct {
	BlockStart uint64
	BlockSize  uint32
	Entries    []textV2SearchDocMapEntry
	idArena    []byte
}

type textV2SearchDocMapEntry struct {
	Ordinal    uint64
	Generation uint64
	Flags      byte
	DocumentID []byte
}

func (e textV2SearchDocMapEntry) tombstoned() bool { return e.Flags&textV2DocFlagTombstone != 0 }

// Forward identities borrow the scalar allow-set's operation-owned strings.
// Only a validated same-cut docID tuple can populate this map.
type textV2SearchForwardIdentity struct {
	documentID string
	generation uint64
	flags      byte
}

// An identity borrows either an owned scalar string or the inverse decoder's
// retained bytes. Bounds compare it without allocating; retained results copy it.
type textV2SearchIdentity struct {
	Generation uint64
	Flags      byte
	known      string
	inverse    []byte
}

func (id textV2SearchIdentity) tombstoned() bool { return id.Flags&textV2DocFlagTombstone != 0 }

func (id textV2SearchIdentity) appendTo(dst []byte) []byte {
	if id.known != "" {
		return append(dst, id.known...)
	}
	return append(dst, id.inverse...)
}

func (id textV2SearchIdentity) candidateID() []byte {
	if id.known != "" {
		return id.appendTo(nil)
	}
	return id.inverse
}

func (id textV2SearchIdentity) len() int {
	if id.known != "" {
		return len(id.known)
	}
	return len(id.inverse)
}

func (id textV2SearchIdentity) at(i int) byte {
	if id.known != "" {
		return id.known[i]
	}
	return id.inverse[i]
}

func (id textV2SearchIdentity) compare(other textV2SearchIdentity) int {
	if id.known == "" && other.known == "" {
		return bytes.Compare(id.inverse, other.inverse)
	}
	if id.known != "" && other.known != "" {
		return strings.Compare(id.known, other.known)
	}
	for i := 0; i < min(id.len(), other.len()); i++ {
		if a, b := id.at(i), other.at(i); a < b {
			return -1
		} else if a > b {
			return 1
		}
	}
	if id.len() < other.len() {
		return -1
	}
	if id.len() > other.len() {
		return 1
	}
	return 0
}

type textV2SearchForwardIdentityEntry struct {
	ordinal    uint64
	documentID string
	generation uint64
	flags      byte
}

type textV2SearchOrdinalAllowSet struct {
	set     *ordinalset.Set
	forward []textV2SearchForwardIdentityEntry // optional, sorted ascending by ordinal
	count   int
	all     bool
}

func (s *textV2SearchOrdinalAllowSet) empty() bool {
	return s != nil && s.count == 0
}

func (s *textV2SearchOrdinalAllowSet) size() int {
	if s == nil {
		return 0
	}
	return s.count
}

func (s *textV2SearchOrdinalAllowSet) hasForward() bool {
	return s != nil && len(s.forward) > 0
}

func (s *textV2SearchOrdinalAllowSet) lookupForward(ordinal uint64) (textV2SearchForwardIdentityEntry, bool) {
	if s == nil || len(s.forward) == 0 {
		return textV2SearchForwardIdentityEntry{}, false
	}
	idx := sort.Search(len(s.forward), func(i int) bool { return s.forward[i].ordinal >= ordinal })
	if idx >= len(s.forward) || s.forward[idx].ordinal != ordinal {
		return textV2SearchForwardIdentityEntry{}, false
	}
	return s.forward[idx], true
}

func (s *textV2SearchOrdinalAllowSet) contains(ordinal uint64) bool {
	if s == nil || s.all {
		return true
	}
	if s.set != nil {
		return s.set.Contains(ordinal)
	}
	_, ok := s.lookupForward(ordinal)
	return ok
}

func (s *textV2SearchOrdinalAllowSet) intersects(first, last uint64) bool {
	if first > last {
		return false
	}
	if s == nil {
		return true
	}
	if s.set == nil {
		return false
	}
	return s.set.IntersectsRange(first, last)
}

func (s *textV2SearchOrdinalAllowSet) rangeCount(first, last uint64) uint64 {
	if first > last || s == nil {
		return 0
	}
	if s.set == nil {
		return 0
	}
	return s.set.RangeCount(first, last)
}

func (s *textV2SearchOrdinalAllowSet) forEachInRange(first, last uint64, fn func(uint64) bool) {
	if first > last || s == nil || s.set == nil {
		return
	}
	s.set.ForEachInRange(first, last, fn)
}

func (s *textV2SearchOrdinalAllowSet) minMax() (uint64, uint64, bool) {
	if s == nil || s.set == nil || s.set.IsEmpty() {
		return 0, 0, false
	}
	lo, ok1 := s.set.Min()
	hi, ok2 := s.set.Max()
	return lo, hi, ok1 && ok2
}

type textV2SearchTopCandidate struct {
	ordinal       uint64
	generation    uint64
	documentID    []byte
	knownID       string
	docIDResolved bool
	score         float64
	term          string
	posting       textV2SearchPostingValue
	hasPosting    bool
	detail        *textV2SearchCandidate
}

func (c textV2SearchTopCandidate) hasID() bool {
	return c.docIDResolved || c.knownID != "" || c.documentID != nil
}

func (c textV2SearchTopCandidate) identity() textV2SearchIdentity {
	if c.knownID != "" {
		return textV2SearchIdentity{known: c.knownID}
	}
	return textV2SearchIdentity{inverse: c.documentID}
}

func (c textV2SearchTopCandidate) documentIDBytes() []byte {
	if c.documentID != nil {
		return append([]byte(nil), c.documentID...)
	}
	if c.knownID != "" {
		return []byte(c.knownID)
	}
	return nil
}

type textV2SearchTopK struct {
	limit                  int
	useHeap                bool
	candidates             []textV2SearchTopCandidate
	incomingScratch        []byte
	incomingScratchCharged uint64
}

func (t *textV2SearchTopK) detachIncomingID(src []byte, r *textV2TopCandidateResolver, stackBuf *[64]byte) ([]byte, error) {
	if len(src) <= len(stackBuf) {
		return append(stackBuf[:0], src...), nil
	}
	// Grow with an explicit capacity and admit the capacity delta BEFORE
	// allocating so retained scratch never exceeds the admitted COW charge.
	if len(src) > cap(t.incomingScratch) {
		newCap := len(src)
		if doubled := cap(t.incomingScratch) * 2; doubled > newCap {
			newCap = doubled
		}
		if r != nil && r.catalog != nil && r.catalog.nativeText != nil {
			charge := memtable.COWAllocationCharge(uint64(newCap))
			if charge > t.incomingScratchCharged {
				if err := r.catalog.nativeText.admit(charge - t.incomingScratchCharged); err != nil {
					return nil, err
				}
				t.incomingScratchCharged = charge
			}
		}
		t.incomingScratch = make([]byte, len(src), newCap)
		copy(t.incomingScratch, src)
		return t.incomingScratch, nil
	}
	t.incomingScratch = t.incomingScratch[:len(src)]
	copy(t.incomingScratch, src)
	return t.incomingScratch, nil
}

func (t *textV2SearchTopK) threshold() (float64, bool) {
	if t == nil || t.limit <= 0 || len(t.candidates) < t.limit {
		return 0, false
	}
	if t.useHeap {
		return t.candidates[0].score, true
	}
	return t.candidates[len(t.candidates)-1].score, true
}

func (t *textV2SearchTopK) worst() (textV2SearchTopCandidate, bool) {
	if t == nil || t.limit <= 0 || len(t.candidates) < t.limit {
		return textV2SearchTopCandidate{}, false
	}
	if t.useHeap {
		return t.candidates[0], true
	}
	return t.candidates[len(t.candidates)-1], true
}

func (t *textV2SearchTopK) needsDocumentIDForScore(score float64) bool {
	if t == nil || t.limit <= 0 {
		return false
	}
	if len(t.candidates) < t.limit {
		return true
	}
	if t.useHeap {
		return score >= t.candidates[0].score
	}
	return score >= t.candidates[len(t.candidates)-1].score
}

func (t *textV2SearchTopK) add(candidate textV2SearchTopCandidate) bool {
	_, _, thresholdChanged := t.addCandidate(candidate)
	return thresholdChanged
}

func (t *textV2SearchTopK) addCandidate(candidate textV2SearchTopCandidate) (int, bool, bool) {
	if t == nil || t.limit <= 0 {
		return -1, false, false
	}
	if t.useHeap {
		pos, admitted, thresholdChanged, _ := t.addCandidateHeap(candidate, textV2SearchIdentity{}, false, nil)
		return pos, admitted, thresholdChanged
	}
	beforeThreshold, beforeReady := t.threshold()
	if len(t.candidates) == t.limit && !textV2TopCandidateLess(candidate, t.candidates[len(t.candidates)-1]) {
		return -1, false, false
	}
	pos := sort.Search(len(t.candidates), func(i int) bool { return textV2TopCandidateLess(candidate, t.candidates[i]) })
	if len(t.candidates) < t.limit {
		t.candidates = append(t.candidates, textV2SearchTopCandidate{})
		copy(t.candidates[pos+1:], t.candidates[pos:])
		t.candidates[pos] = candidate
	} else {
		copy(t.candidates[pos+1:], t.candidates[pos:len(t.candidates)-1])
		t.candidates[pos] = candidate
	}
	afterThreshold, afterReady := t.threshold()
	return pos, true, afterReady && (!beforeReady || afterThreshold > beforeThreshold)
}

func (t *textV2SearchTopK) addCandidateHeap(
	candidate textV2SearchTopCandidate,
	incomingDocMap textV2SearchIdentity,
	hasIncomingDocMap bool,
	r *textV2TopCandidateResolver,
) (int, bool, bool, error) {
	if t == nil || t.limit <= 0 || math.IsNaN(candidate.score) || math.IsInf(candidate.score, 0) {
		return -1, false, false, nil
	}
	if len(t.candidates) >= t.limit && candidate.score < t.candidates[0].score {
		return -1, false, false, nil
	}
	// Detach recyclable incoming docmap bytes before any heap comparison can
	// resolve a sibling/grandchild and overwrite the shared arena.
	var incomingBuf [64]byte
	var detachedIncoming []byte
	var detachedR textV2TopCandidateResolver
	if r != nil && r.hasIncoming && r.incomingDocMap.known == "" && len(r.incomingDocMap.inverse) > 0 {
		copied, err := t.detachIncomingID(r.incomingDocMap.inverse, r, &incomingBuf)
		if err != nil {
			return -1, false, false, err
		}
		detachedIncoming = copied
		detachedR = *r
		detachedR.incomingDocMap.inverse = copied
		r = &detachedR
	}
	beforeThreshold, beforeReady := t.threshold()
	if len(t.candidates) < t.limit {
		pos := len(t.candidates)
		t.candidates = append(t.candidates, candidate)
		pos, err := t.heapSiftUp(pos, r)
		if err != nil {
			return -1, false, false, err
		}
		afterThreshold, afterReady := t.threshold()
		return pos, true, afterReady && (!beforeReady || afterThreshold > beforeThreshold), nil
	}
	worst := &t.candidates[0]
	if candidate.score < worst.score {
		return -1, false, false, nil
	}
	if candidate.score == worst.score {
		if hasIncomingDocMap && incomingDocMap.known == "" && len(incomingDocMap.inverse) > 0 && r != nil && !worst.hasID() {
			if len(detachedIncoming) == len(incomingDocMap.inverse) && len(detachedIncoming) > 0 {
				incomingDocMap.inverse = detachedIncoming
			} else {
				var tieBuf [64]byte
				copied, err := t.detachIncomingID(incomingDocMap.inverse, r, &tieBuf)
				if err != nil {
					return -1, false, false, err
				}
				incomingDocMap.inverse = copied
			}
		}
		if r != nil && !worst.hasID() {
			if err := r.resolve(worst); err != nil {
				return -1, false, false, err
			}
		}
		var cmp int
		if hasIncomingDocMap {
			cmp = incomingDocMap.compare(worst.identity())
		} else {
			cmp = compareTopCandidateID(candidate, *worst)
		}
		if cmp >= 0 {
			return -1, false, false, nil
		}
		t.candidates[0] = candidate
		if r != nil && !t.candidates[0].hasID() {
			if hasIncomingDocMap {
				if err := resolveTopCandidateFromDocMap(r.catalog, &t.candidates[0], incomingDocMap); err != nil {
					return -1, false, false, err
				}
			} else if err := r.resolve(&t.candidates[0]); err != nil {
				return -1, false, false, err
			}
		}
	} else {
		t.candidates[0] = candidate
	}
	pos, err := t.heapSiftDown(0, r)
	if err != nil {
		return -1, false, false, err
	}
	afterThreshold, afterReady := t.threshold()
	return pos, true, afterReady && (!beforeReady || afterThreshold > beforeThreshold), nil
}

func (t *textV2SearchTopK) heapWorse(a, b *textV2SearchTopCandidate, r *textV2TopCandidateResolver) (bool, error) {
	if a.score != b.score {
		return a.score < b.score, nil
	}
	if r != nil {
		// Resolve the incoming candidate before any other candidate because
		// resolving a sibling can evict and overwrite the recyclable docmap
		// arena backing r.incomingDocMap.inverse.
		if r.hasIncoming && !b.hasID() && b.ordinal == r.incomingOrdinal {
			if err := r.resolve(b); err != nil {
				return false, err
			}
		}
		if !a.hasID() {
			if err := r.resolve(a); err != nil {
				return false, err
			}
		}
		if !b.hasID() {
			if err := r.resolve(b); err != nil {
				return false, err
			}
		}
	}
	return compareTopCandidateID(*a, *b) > 0, nil
}

func (t *textV2SearchTopK) heapSiftUp(i int, r *textV2TopCandidateResolver) (int, error) {
	for i > 0 {
		parent := (i - 1) / 2
		worse, err := t.heapWorse(&t.candidates[i], &t.candidates[parent], r)
		if err != nil {
			return i, err
		}
		if !worse {
			break
		}
		t.candidates[i], t.candidates[parent] = t.candidates[parent], t.candidates[i]
		i = parent
	}
	return i, nil
}

func (t *textV2SearchTopK) heapSiftDown(i int, r *textV2TopCandidateResolver) (int, error) {
	n := len(t.candidates)
	for {
		left := 2*i + 1
		if left >= n {
			break
		}
		worstIdx := i
		worse, err := t.heapWorse(&t.candidates[left], &t.candidates[worstIdx], r)
		if err != nil {
			return i, err
		}
		if worse {
			worstIdx = left
		}
		right := left + 1
		if right < n {
			worse, err = t.heapWorse(&t.candidates[right], &t.candidates[worstIdx], r)
			if err != nil {
				return i, err
			}
			if worse {
				worstIdx = right
			}
		}
		if worstIdx == i {
			break
		}
		t.candidates[i], t.candidates[worstIdx] = t.candidates[worstIdx], t.candidates[i]
		i = worstIdx
	}
	return i, nil
}

func (t *textV2SearchTopK) ensureWorstDocumentID(r *textV2TopCandidateResolver) error {
	if t == nil || t.limit <= 0 || len(t.candidates) < t.limit || r == nil {
		return nil
	}
	idx := len(t.candidates) - 1
	if t.useHeap {
		idx = 0
	}
	if t.candidates[idx].hasID() {
		return nil
	}
	return r.resolve(&t.candidates[idx])
}

func resolveTopCandidateFromDocMap(catalog *collectionCatalog, c *textV2SearchTopCandidate, docMap textV2SearchIdentity) error {
	if docMap.known != "" {
		c.knownID = docMap.known
		c.docIDResolved = true
		return nil
	}
	if catalog != nil && catalog.nativeText != nil {
		if err := catalog.nativeText.admitTopCandidateID(uint64(len(docMap.inverse))); err != nil {
			return err
		}
	}
	c.documentID = docMap.appendTo(nil)
	c.docIDResolved = true
	return nil
}

type textV2TopCandidateResolver struct {
	snap            *backenddb.Snapshot
	catalog         *collectionCatalog
	ctx             *textV2SearchContext
	cache           *textV2SearchBlockCache
	incomingOrdinal uint64
	incomingDocMap  textV2SearchIdentity
	hasIncoming     bool
	custom          func(*textV2SearchTopCandidate) error
}

func (r *textV2TopCandidateResolver) resolve(c *textV2SearchTopCandidate) error {
	if r.hasIncoming && c.ordinal == r.incomingOrdinal {
		return resolveTopCandidateFromDocMap(r.catalog, c, r.incomingDocMap)
	}
	if r.custom != nil {
		return r.custom(c)
	}
	loaded, ok, err := r.cache.identityEntry(r.snap, r.catalog, r.ctx, c.ordinal)
	if err != nil {
		return err
	}
	if !ok || loaded.tombstoned() || loaded.Generation != c.generation {
		return errMalformedTextStorage("text-v2 docmap identity changed or missing for ordinal %d", c.ordinal)
	}
	return resolveTopCandidateFromDocMap(r.catalog, c, loaded)
}

func (t *textV2SearchTopK) finalizeSorted(
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	ctx *textV2SearchContext,
	cache *textV2SearchBlockCache,
) error {
	if t == nil || len(t.candidates) == 0 {
		return nil
	}
	if ctx != nil {
		if err := ctx.reqErr(); err != nil {
			return err
		}
	}
	hasUnresolved := false
	for i := range t.candidates {
		if !t.candidates[i].hasID() {
			hasUnresolved = true
			break
		}
	}
	if hasUnresolved {
		// Sort in place by ordinal (zero scratch allocation) so docmap block
		// fetches proceed monotonically and each 128-doc block is loaded at most once.
		slices.SortFunc(t.candidates, func(a, b textV2SearchTopCandidate) int {
			if a.ordinal < b.ordinal {
				return -1
			}
			if a.ordinal > b.ordinal {
				return 1
			}
			return 0
		})
		for i := range t.candidates {
			c := &t.candidates[i]
			if c.hasID() {
				continue
			}
			if ctx != nil {
				if err := ctx.reqErr(); err != nil {
					return err
				}
			}
			loaded, ok, err := cache.identityEntry(snap, catalog, ctx, c.ordinal)
			if err != nil {
				return err
			}
			if !ok || loaded.tombstoned() || loaded.Generation != c.generation {
				return errMalformedTextStorage("text-v2 docmap identity changed or missing for ordinal %d", c.ordinal)
			}
			if err := resolveTopCandidateFromDocMap(catalog, c, loaded); err != nil {
				return err
			}
		}
	}
	slices.SortFunc(t.candidates, textV2TopCandidateCompare)
	return nil
}

func compareTopCandidateID(a, b textV2SearchTopCandidate) int {
	return a.identity().compare(b.identity())
}

func textV2TopCandidateCompare(a, b textV2SearchTopCandidate) int {
	if a.score != b.score {
		if a.score > b.score {
			return -1
		}
		return 1
	}
	return compareTopCandidateID(a, b)
}

func textV2TopCandidateLess(a, b textV2SearchTopCandidate) bool {
	if a.score != b.score {
		return a.score > b.score
	}
	return compareTopCandidateID(a, b) < 0
}

func (ctx *textV2SearchContext) reqErr() error {
	if ctx == nil || ctx.reqCtx == nil {
		return nil
	}
	return ctx.reqCtx.Err()
}

func textV2FailClosedOrCanceled(ctx *textV2SearchContext, response TextSearchResponse, err error) (TextSearchResponse, error) {
	if ctx != nil && ctx.reqErr() != nil && errors.Is(err, ctx.reqErr()) {
		return response, err
	}
	return textSearchFailClosed(response, textSearchFailClosedStorageCorrupt, err)
}

func textV2InitialTopKCapacity(topK int) int {
	if topK <= 0 {
		return 0
	}
	if topK > 256 {
		return 256
	}
	return topK
}

func executeTextV2SearchAtSnapshot(
	c *Collection,
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	idx TextIndexDefinition,
	opts TextSearchOptions,
	terms []string,
	operator TextSearchOperator,
	candidateLimit, maxPostingsScanned int,
	resultMode textSearchResultMode,
	response TextSearchResponse,
) (ret TextSearchResponse, err error) {
	return executeTextV2SearchAtSnapshotContext(context.Background(), c, snap, catalog, idx, opts, terms, operator, candidateLimit, maxPostingsScanned, resultMode, response)
}

func executeTextV2SearchAtSnapshotContext(
	reqCtx context.Context,
	c *Collection,
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	idx TextIndexDefinition,
	opts TextSearchOptions,
	terms []string,
	operator TextSearchOperator,
	candidateLimit, maxPostingsScanned int,
	resultMode textSearchResultMode,
	response TextSearchResponse,
) (ret TextSearchResponse, err error) {
	if reqCtx != nil {
		if err := reqCtx.Err(); err != nil {
			return response, err
		}
	}
	if response.Explain != nil {
		defer func() { textSearchExplainFinish(ret.Explain, ret.Stats) }()
	}
	ctx, err := newTextV2SearchContext(snap, catalog, idx, terms)
	if err != nil {
		return textV2FailClosedOrCanceled(ctx, response, err)
	}
	ctx.reqCtx = reqCtx
	if opts.Fuzzy != TextSearchFuzzyOff && opts.Phrase == nil && operator == TextSearchOperatorOR {
		fuzzyMode, fuzzyErr := normalizeTextSearchFuzzyMode(opts.Fuzzy)
		if fuzzyErr != nil {
			return textSearchFailClosed(response, textSearchFailClosedUnsupported, fmt.Errorf("%w: unsupported fuzzy mode %q", ErrTextIndexUnavailable, opts.Fuzzy))
		}
		if fuzzyMode != TextSearchFuzzyOff {
			expandedTerms, expandErr := expandTextV2FuzzyTerms(snap, catalog, ctx, terms, fuzzyMode)
			if expandErr != nil {
				return textSearchFailClosed(response, textSearchFailClosedStorageCorrupt, expandErr)
			}
			terms = expandedTerms
		}
	}
	textSearchExplainBindV2Context(response.Explain, ctx, terms, nil)
	if ctx.corpus.DocumentCount == 0 {
		response.Results = []TextSearchResult{}
		return response, nil
	}
	allowSet, err := newTextV2SearchOrdinalAllowSet(snap, catalog, ctx, opts.scalarAllowedIDs())
	if err != nil {
		return textV2FailClosedOrCanceled(ctx, response, err)
	}
	textSearchExplainBindV2Context(response.Explain, ctx, terms, allowSet)
	if allowSet != nil {
		response.Stats.TextScalarPrefilterIDs = uint64(allowSet.size())
	}
	if allowSet.empty() {
		response.Results = []TextSearchResult{}
		return response, nil
	}
	return executeTextV2SearchWithContextAtSnapshot(c, snap, catalog, ctx, idx, opts, terms, operator, allowSet, candidateLimit, maxPostingsScanned, resultMode, response)
}

func executeTextV2SearchWithContextAtSnapshot(
	c *Collection,
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	ctx *textV2SearchContext,
	idx TextIndexDefinition,
	opts TextSearchOptions,
	terms []string,
	operator TextSearchOperator,
	allowSet *textV2SearchOrdinalAllowSet,
	candidateLimit, maxPostingsScanned int,
	resultMode textSearchResultMode,
	response TextSearchResponse,
) (ret TextSearchResponse, err error) {
	if !opts.textV2DisableBlockMax && (operator == TextSearchOperatorOR || operator == TextSearchOperatorAND) && len(terms) == 1 {
		return executeTextV2BlockMaxSearchAtSnapshot(c, snap, catalog, ctx, idx, opts, terms[0], allowSet, candidateLimit, maxPostingsScanned, resultMode, response)
	}
	if !opts.textV2DisableBlockMax && operator == TextSearchOperatorOR && len(terms) > 1 {
		return executeTextV2ORBlockMaxSearchAtSnapshot(c, snap, catalog, ctx, idx, opts, terms, allowSet, candidateLimit, maxPostingsScanned, resultMode, response)
	}
	if !opts.textV2DisableBlockMax && operator == TextSearchOperatorAND && len(terms) > 1 {
		return executeTextV2ANDBlockMaxSearchAtSnapshot(c, snap, catalog, ctx, idx, opts, terms, allowSet, candidateLimit, maxPostingsScanned, resultMode, response)
	}
	if !opts.textV2DisableBlockMax {
		response.Stats.TextBlockMaxFallbacks++
		textSearchExplainAddFallback(response.Explain, "blockmax_unsupported_shape")
	}
	if catalog != nil && catalog.nativeText != nil {
		catalog.nativeText.enterExactFallback()
	}
	if candidateLimit == 0 {
		candidateLimit = normalizeTextSearchFallbackCandidateLimit(opts.TopK, 0)
	}
	if maxPostingsScanned == 0 {
		maxPostingsScanned = normalizeTextSearchFallbackMaxPostingsScanned(candidateLimit, len(terms), 0)
	}
	response.Stats.TextCandidatesRequested = uint64(candidateLimit)
	if response.Explain != nil {
		response.Explain.CandidateLimit = candidateLimit
		response.Explain.MaxPostingsScanned = maxPostingsScanned
	}
	textSearchExplainSetServingPath(response.Explain, TextSearchExplainPathExactPostings, false)

	candidates := make(map[uint64]*textV2SearchCandidate)
	cache := textV2SearchBlockCache{allowed: allowSet}
	scanTerms := orderTextV2SearchScanTerms(terms, operator, ctx.termStats)
	scanStart := time.Now()
	for i, term := range scanTerms {
		if err := ctx.reqErr(); err != nil {
			return response, err
		}
		allowNewCandidates := operator != TextSearchOperatorAND || i == 0
		var candidateFilter *textV2SearchOrdinalAllowSet
		if !allowNewCandidates && len(candidates) > 0 {
			var cfErr error
			candidateFilter, cfErr = newTextV2SearchCandidateOrdinalFilter(catalog, candidates)
			if cfErr != nil {
				return textV2FailClosedOrCanceled(ctx, response, cfErr)
			}
		}
		truncated, err := scanTextV2SearchPostingBlocksTermWithCandidateFilter(snap, catalog, ctx, &cache, term, candidates, allowNewCandidates, candidateLimit, maxPostingsScanned, allowSet, candidateFilter, &response.Stats)
		if err != nil {
			if ctx.reqErr() != nil && errors.Is(err, ctx.reqErr()) {
				return response, err
			}
			return textV2FailClosedOrCanceled(ctx, response, err)
		}
		if truncated {
			response.Stats.PostingsScanNanos += uint64(time.Since(scanStart).Nanoseconds())
			return textSearchFailClosed(response, response.Stats.FailClosedReason, fmt.Errorf("%w: collection %q text-v2 index %q exceeded bounded candidate generation", ErrTextIndexUnavailable, catalog.meta.Name, idx.Name))
		}
		if operator == TextSearchOperatorAND {
			pruneTextV2SearchANDCandidates(candidates, term)
			if len(candidates) == 0 {
				break
			}
		}
	}
	response.Stats.PostingsScanNanos += uint64(time.Since(scanStart).Nanoseconds())
	response.Stats.PostingsScanned = response.Stats.TextPostingsScanned
	if len(candidates) == 0 {
		response.Results = []TextSearchResult{}
		return response, nil
	}

	scoreStart := time.Now()
	scored := make([]*textV2SearchCandidate, 0, len(candidates))
	var scoreIter uint32
	for _, candidate := range candidates {
		if scoreIter&0xff == 0 {
			if err := ctx.reqErr(); err != nil {
				return response, err
			}
		}
		scoreIter++
		norm, ok, err := cache.normEntry(snap, catalog, ctx, candidate.ordinal, &response.Stats)
		if err != nil {
			return textV2FailClosedOrCanceled(ctx, response, err)
		}
		if !ok {
			continue
		}
		docMap, ok, err := cache.identityEntry(snap, catalog, ctx, candidate.ordinal)
		if err != nil {
			return textV2FailClosedOrCanceled(ctx, response, err)
		}
		if !ok {
			continue
		}
		if norm.Generation != docMap.Generation || norm.Flags != docMap.Flags {
			return textSearchFailClosed(response, textSearchFailClosedStorageCorrupt, errMalformedTextStorage("text-v2 norm/docmap generation mismatch for ordinal %d", candidate.ordinal))
		}
		if norm.tombstoned() || docMap.tombstoned() {
			continue
		}
		currentPostings := countTextV2CurrentPostings(candidate, terms, norm.Generation)
		if operator == TextSearchOperatorAND && currentPostings != len(terms) {
			continue
		}
		if currentPostings == 0 {
			continue
		}
		score, err := scoreTextV2SearchCandidate(candidate, terms, ctx, norm)
		if err != nil {
			return textV2FailClosedOrCanceled(ctx, response, err)
		}
		candidate.generation = norm.Generation
		candidate.documentID = docMap.appendTo(candidate.documentID[:0])
		candidate.score = score
		scored = append(scored, candidate)
	}
	response.Stats.CandidateScoreNanos += uint64(time.Since(scoreStart).Nanoseconds())
	response.Stats.TextCandidatesScored = uint64(len(scored))
	response.Stats.CandidatesScored = response.Stats.TextCandidatesScored

	if len(scored) == 0 {
		response.Results = []TextSearchResult{}
		return response, nil
	}
	sort.Slice(scored, func(i, j int) bool {
		if scored[i].score != scored[j].score {
			return scored[i].score > scored[j].score
		}
		return bytes.Compare(scored[i].documentID, scored[j].documentID) < 0
	})
	if len(scored) > opts.TopK {
		scored = scored[:opts.TopK]
	}
	response.Stats.TextCandidatesReturned = uint64(len(scored))
	response.Results = make([]TextSearchResult, len(scored))
	for i, candidate := range scored {
		id := append([]byte(nil), candidate.documentID...)
		result := TextSearchResult{
			DocumentID: id,
			IndexName:  idx.Name,
			Rank:       i + 1,
			Score:      candidate.score,
			ScoreKind:  HybridScoreKindBM25F,
		}
		if err := populateTextV2SearchResultMatchesFromCandidate(snap, catalog, ctx, idx, candidate, resultMode, &result, &response.Stats); err != nil {
			return textV2FailClosedOrCanceled(ctx, response, err)
		}
		if response.Explain != nil {
			norm, ok, err := cache.normEntry(snap, catalog, ctx, candidate.ordinal, &response.Stats)
			if err != nil || !ok {
				return textV2FailClosedOrCanceled(ctx, response, err)
			}
			if err := textSearchExplainAppendV2CandidateScore(response.Explain, result, candidate, terms, ctx, norm); err != nil {
				return textV2FailClosedOrCanceled(ctx, response, err)
			}
		}
		response.Results[i] = result
	}
	if opts.IncludeDocuments && len(response.Results) > 0 {
		if err := fetchTextSearchResultDocumentsContext(ctx.reqCtx, c, snap, catalog, opts, &response); err != nil {
			if ctx != nil && ctx.reqErr() != nil && errors.Is(err, ctx.reqErr()) {
				return response, err
			}
			return textSearchFailClosed(response, textSearchFailClosedDocumentFetch, err)

		}
	}
	return response, nil
}

func newTextV2SearchContext(snap *backenddb.Snapshot, catalog *collectionCatalog, idx TextIndexDefinition, terms []string) (*textV2SearchContext, error) {
	if snap == nil {
		return nil, backenddb.ErrClosed
	}
	if catalog == nil {
		return nil, errCollectionNotFound
	}
	fieldNames := textV2FieldNames(idx)
	for _, rootName := range collectionTextV2RootNames(catalog.meta.Name, idx.Name) {
		family, ok := textV2RootFamilyForName(catalog.meta.Name, idx.Name, rootName)
		if !ok {
			return nil, errMalformedTextStorage("unknown text-v2 root %q", rootName)
		}
		if err := validateTextV2SearchRootFormat(snap, catalog, rootName, family, fieldNames); err != nil {
			return nil, err
		}
	}
	generationsRootName := collectionTextV2GenerationsRootName(catalog.meta.Name, idx.Name)
	status, ok, err := readTextV2StatusAtRoot(snap, catalog, generationsRootName)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, errMalformedTextStorage("missing text-v2 status for collection %q index %q", catalog.meta.Name, idx.Name)
	}
	termsRootName := collectionTextV2TermsRootName(catalog.meta.Name, idx.Name)
	corpus, err := readTextV2CorpusStatsAtRoot(snap, catalog, termsRootName)
	if err != nil {
		return nil, err
	}
	if corpus.StatsGeneration != status.StatsGeneration || corpus.DocumentCount != status.LiveDocuments {
		return nil, errMalformedTextStorage("text-v2 corpus stats/status mismatch")
	}
	ctx := &textV2SearchContext{
		collectionName:        catalog.meta.Name,
		indexName:             idx.Name,
		docIDRootName:         collectionTextV2DocIDRootName(catalog.meta.Name, idx.Name),
		termsRootName:         termsRootName,
		postingBlocksRootName: collectionTextV2PostingBlocksRootName(catalog.meta.Name, idx.Name),
		normBlocksRootName:    collectionTextV2NormBlocksRootName(catalog.meta.Name, idx.Name),
		positionsRootName:     collectionTextV2PositionsRootName(catalog.meta.Name, idx.Name),
		docMapRootName:        collectionTextV2DocMapRootName(catalog.meta.Name, idx.Name),
		status:                status,
		corpus:                corpus,
		termStats:             make(map[string]textV2TermStatsValue, len(terms)),
		fieldStats:            make([]textV2FieldStatsValue, 0, len(idx.Fields)),
		fieldWeights:          make([]float64, 0, len(idx.Fields)),
		fieldNames:            fieldNames,
	}
	for _, field := range idx.Fields {
		stats, err := readTextV2FieldStatsAtRoot(snap, catalog, termsRootName, field.Field)
		if err != nil {
			return nil, err
		}
		if stats.StatsGeneration != status.StatsGeneration || stats.DocumentCount > status.LiveDocuments {
			return nil, errMalformedTextStorage("text-v2 field stats/status mismatch for %q", field.Field)
		}
		ctx.fieldStats = append(ctx.fieldStats, stats)
		weight := field.Weight
		if weight == 0 {
			weight = 1
		}
		ctx.fieldWeights = append(ctx.fieldWeights, weight)
	}
	for _, term := range terms {
		stats, err := readTextV2TermStatsAtRoot(snap, catalog, termsRootName, term)
		if err != nil {
			return nil, err
		}
		if stats.StatsGeneration > status.TermGeneration {
			return nil, errMalformedTextStorage("text-v2 term %q stats generation exceeds status", term)
		}
		if stats.DocumentFrequency > status.LiveDocuments || stats.DocumentFrequency > corpus.DocumentCount {
			return nil, errMalformedTextStorage("text-v2 term %q document frequency outside corpus", term)
		}
		if stats.DocumentFrequency == 0 && stats.TotalTermFrequency != 0 {
			return nil, errMalformedTextStorage("text-v2 term %q has zero df and non-zero tf", term)
		}
		if stats.DocumentFrequency != 0 && stats.TotalTermFrequency == 0 {
			return nil, errMalformedTextStorage("text-v2 term %q has non-zero df and zero tf", term)
		}
		ctx.termStats[term] = stats
	}
	return ctx, nil
}

func validateTextV2SearchRootFormat(snap *backenddb.Snapshot, catalog *collectionCatalog, rootName string, family textV2RootFamily, fieldNames []string) error {
	raw, ok, err := collectionGetAppendAtCatalogRoot(snap, catalog, rootName, encodeTextV2FormatKey(), nil)
	if err != nil {
		return err
	}
	if !ok {
		return errMalformedTextStorage("missing text-v2 root %q format record", rootName)
	}
	format, err := decodeTextV2RootFormatValue(raw)
	if err != nil {
		return err
	}
	if format.Family != family {
		return errMalformedTextStorage("text-v2 root %q format family=%s want %s", rootName, format.Family, family)
	}
	if format.DocMapBlockSize != textV2DefaultDocMapBlockSize || format.NormBlockSize != textV2DefaultNormBlockSize {
		return errMalformedTextStorage("text-v2 root %q format block sizes mismatch", rootName)
	}
	if !slices.Equal(format.Fields, fieldNames) {
		return errMalformedTextStorage("text-v2 root %q format fields mismatch", rootName)
	}
	return nil
}

func newTextV2SearchOrdinalAllowSet(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, allowedIDs hybridScalarIDs) (*textV2SearchOrdinalAllowSet, error) {
	if !allowedIDs.present() {
		return nil, nil
	}
	// Context/root-format/status validation has already run for this request.
	// Reuse only a published entry in the exact captured immutable collection.
	if p := allowedIDs.forwardPlan; p != nil && p.published && p.textIndex == ctx.indexName && p.status == ctx.status && catalog != nil && catalog.nativeText != nil && catalog.nativeText.read.collection.scalarForwardOwns(p) {
		return &p.forward, nil
	}
	if catalog != nil && catalog.nativeText != nil {
		if err := catalog.nativeText.admitForwardIdentities(allowedIDs); err != nil {
			return nil, err
		}
	}
	ids := make([]string, 0, allowedIDs.len())
	for id := range allowedIDs.all {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	var points *nativeTextPointReader
	if len(ids) > 1 && catalog != nil && catalog.nativeText != nil {
		var err error
		points, err = catalog.nativeText.pointReader(ctx.docIDRootName)
		if err != nil {
			return nil, err
		}
		defer points.close()
	}
	forward := make([]textV2SearchForwardIdentityEntry, 0, len(ids))
	for _, id := range ids {
		documentID := []byte(id)
		var doc textV2DocIDValue
		var ok bool
		var err error
		if points == nil {
			doc, ok, err = readTextV2DocIDAtRoot(snap, catalog, ctx.docIDRootName, documentID)
		} else {
			var raw []byte
			raw, ok, err = points.get(encodeTextV2DocIDKey(documentID))
			if err == nil && ok {
				doc, err = decodeTextV2DocIDValue(raw)
			}
		}
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, errMalformedTextStorage("missing text-v2 docid mapping for scalar-filtered document %q", id)
		}
		if doc.Ordinal >= ctx.status.NextOrdinal || doc.Generation > ctx.status.DocMapGeneration || doc.tombstoned() {
			return nil, errMalformedTextStorage("text-v2 docid mapping for scalar-filtered document %q outside status snapshot", id)
		}
		forward = append(forward, textV2SearchForwardIdentityEntry{
			ordinal:    doc.Ordinal,
			documentID: id,
			generation: doc.Generation,
			flags:      doc.Flags,
		})
	}
	slices.SortFunc(forward, func(a, b textV2SearchForwardIdentityEntry) int {
		if a.ordinal < b.ordinal {
			return -1
		}
		if a.ordinal > b.ordinal {
			return 1
		}
		return strings.Compare(a.documentID, b.documentID)
	})
	var builder ordinalset.Builder
	var distinctContainers, distinctEpochs uint64
	var lastContainer, lastEpoch uint64
	for i := range forward {
		ord := forward[i].ordinal
		if i > 0 && ord == forward[i-1].ordinal {
			return nil, errMalformedTextStorage("text-v2 distinct scalar IDs %q and %q share ordinal %d", forward[i-1].documentID, forward[i].documentID, ord)
		}
		cKey := ord >> 16
		eKey := ord >> 32
		if i == 0 || cKey != lastContainer {
			distinctContainers++
			lastContainer = cKey
		}
		if i == 0 || eKey != lastEpoch {
			distinctEpochs++
			lastEpoch = eKey
		}
	}
	// Reserve conservative Roaring builder scratch (per-container + lookup page
	// + epoch tracking) plus materialized bitmap envelope before Builder.Add
	// whenever the ordinal set promotes beyond SmallSorted (>64 entries).
	if err := admitOrdinalSetBuildSorted(catalog, len(forward), distinctContainers, distinctEpochs, true); err != nil {
		return nil, err
	}
	for i := range forward {
		builder.Add(forward[i].ordinal)
	}
	ordSet, err := builder.Build()
	if err != nil {
		return nil, err
	}
	set := &textV2SearchOrdinalAllowSet{
		set:     ordSet,
		forward: forward,
		count:   len(forward),
		all:     uint64(len(forward)) == ctx.status.LiveDocuments,
	}
	// Nothing is retained until every original missing/future/tombstone/duplicate
	// forward-identity check above succeeded. Final successful query completion
	// alone attempts publication, after all original operation admission.
	if p := allowedIDs.forwardPlan; p != nil && !p.published && catalog != nil && catalog.nativeText != nil && p.textIndex == ctx.indexName {
		p.status, p.forward = ctx.status, *set
	}
	return set, nil
}

func executeTextV2BlockMaxSearchAtSnapshot(
	c *Collection,
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	ctx *textV2SearchContext,
	idx TextIndexDefinition,
	opts TextSearchOptions,
	term string,
	allowSet *textV2SearchOrdinalAllowSet,
	candidateLimit, maxPostingsScanned int,
	resultMode textSearchResultMode,
	response TextSearchResponse,
) (TextSearchResponse, error) {
	textSearchExplainSetServingPath(response.Explain, TextSearchExplainPathBlockMaxSingle, true)
	termStats := ctx.termStats[term]
	if termStats.DocumentFrequency == 0 {
		response.Results = []TextSearchResult{}
		return response, nil
	}
	if termStats.PostingBlockCount == 0 {
		return textSearchFailClosed(response, textSearchFailClosedStorageCorrupt, errMalformedTextStorage("text-v2 term %q document frequency %d has no posting blocks", term, termStats.DocumentFrequency))
	}
	prefix := encodeTextV2PostingBlockTermPrefix(term)
	it, err := collectionIteratorAtCatalogRoot(snap, catalog, ctx.postingBlocksRootName, prefix, textSearchPrefixEnd(prefix), true)
	if err != nil {
		return textV2FailClosedOrCanceled(ctx, response, err)
	}
	if it == nil {
		return textSearchFailClosed(response, textSearchFailClosedStorageCorrupt, errMalformedTextStorage("text-v2 term %q has posting block count %d but missing posting root", term, termStats.PostingBlockCount))
	}
	defer func() { _ = it.Close() }()

	baseStats := response.Stats
	fallbackToExactScan := func() (TextSearchResponse, error) {
		// This cursor is abandoned: end borrowed scanner/value aliases before
		// exact fallback can reuse the operation's projection storage.
		if err := it.Close(); err != nil {
			return textV2FailClosedOrCanceled(ctx, response, err)
		}
		postingsScanned := response.Stats.TextPostingsScanned
		fallback := response
		fallback.Stats = baseStats
		fallback.Stats.TextPostingsScanned = postingsScanned
		fallback.Stats.PostingsScanned = postingsScanned
		fallback.Stats.TextBlockMaxFallbacks++
		textSearchExplainAddFallback(fallback.Explain, "blockmax_single_unsealed_or_overlapping_block")
		fallbackOpts := opts
		fallbackOpts.textV2DisableBlockMax = true
		return executeTextV2SearchWithContextAtSnapshot(c, snap, catalog, ctx, idx, fallbackOpts, []string{term}, TextSearchOperatorOR, allowSet, candidateLimit, maxPostingsScanned, resultMode, fallback)
	}
	cache := textV2SearchBlockCache{allowed: allowSet, maxBlocks: textV2SearchDefaultDocMapMaxBlocks, maxNormBlocks: textV2SearchMaxNormBlocks}
	top := textV2SearchTopK{limit: opts.TopK, useHeap: true, candidates: make([]textV2SearchTopCandidate, 0, textV2InitialTopKCapacity(opts.TopK))}
	fieldCount := len(ctx.fieldNames)
	termIDF, err := textV2SearchTermIDF(term, ctx)
	if err != nil {
		return textV2FailClosedOrCanceled(ctx, response, err)
	}
	var scratch []uint32
	var scannerStorage textV2PostingBlockEntryScanner
	var blocksSeen uint64
	var lastBlockLast uint64
	var hasLastBlock bool
	scanStart := time.Now()
	for it.Valid() {
		if err := ctx.reqErr(); err != nil {
			return response, err
		}
		keyBytes := it.UnsafeKey()
		if !bytes.HasPrefix(keyBytes, prefix) {
			break
		}
		if it.IsDeleted() {
			it.Next()
			continue
		}
		keyBlockStart, keyBlockID, err := decodeTextV2PostingBlockKeySuffixForPrefix(keyBytes, prefix)
		if err != nil {
			return textV2FailClosedOrCanceled(ctx, response, err)
		}
		valBytes := it.UnsafeValue()
		block, entryCur, checksumVerified, nextScratch, err := peekTextV2PostingBlockSummary(valBytes, scratch)
		scratch = nextScratch
		if err != nil {
			return textV2FailClosedOrCanceled(ctx, response, err)
		}
		if block.BlockStart != keyBlockStart || block.BlockID != keyBlockID {
			return textSearchFailClosed(response, textSearchFailClosedStorageCorrupt, errMalformedTextStorage("text-v2 posting block key/value identity mismatch"))
		}
		if len(block.Summary.MaxFieldTermFrequencies) != fieldCount {
			return textSearchFailClosed(response, textSearchFailClosedStorageCorrupt, errMalformedTextStorage("text-v2 posting block field count %d want %d", len(block.Summary.MaxFieldTermFrequencies), fieldCount))
		}
		if !checksumVerified || !textV2PostingBlockKindSupportsBlockMax(block.Kind) || (hasLastBlock && block.Summary.FirstOrdinal <= lastBlockLast) {
			// These views borrow the abandoned iterator; end them before its
			// workspace can be reinitialized by recursive exact fallback.
			scannerStorage = textV2PostingBlockEntryScanner{}
			entryCur = textCursor{}
			valBytes = nil
			keyBytes = nil
			return fallbackToExactScan()
		}
		hasLastBlock = true
		lastBlockLast = block.Summary.LastOrdinal
		blocksSeen++
		if allowSet != nil && !allowSet.intersects(block.Summary.FirstOrdinal, block.Summary.LastOrdinal) {
			response.Stats.TextPostingBlocksSkipped++
			response.Stats.TextScalarPostingBlocksSkipped++
			it.Next()
			continue
		}
		if threshold, ok := top.threshold(); ok {
			if allowSet == nil && block.Summary.HasTightSummary && len(block.Summary.MinFieldLengths) == fieldCount {
				tightUpperBound, err := textV2SearchBlockUpperBoundWithIDFAndFieldLengthMinimums(termIDF, block.Summary, ctx, block.Summary.MinFieldLengths)
				if err != nil {
					return textV2FailClosedOrCanceled(ctx, response, err)
				}
				var supersetMinDocID []byte
				if len(block.Summary.MinDocumentID) > 0 {
					supersetMinDocID = block.Summary.MinDocumentID
				}
				canSkip, err := textV2SearchTightUpperBoundSkipsRangeWithMinDocID(snap, catalog, ctx, &cache, allowSet, tightUpperBound, block.Summary.FirstOrdinal, block.Summary.LastOrdinal, supersetMinDocID, &top)
				if err != nil {
					return textV2FailClosedOrCanceled(ctx, response, err)
				}
				if canSkip {
					response.Stats.TextPostingBlocksSkipped++
					it.Next()
					continue
				}
			} else {
				blockUpperBound, err := textV2SearchBlockUpperBoundWithIDFAndFieldLengthMinimums(termIDF, block.Summary, ctx, nil)
				if err != nil {
					return textV2FailClosedOrCanceled(ctx, response, err)
				}
				if blockUpperBound < threshold {
					response.Stats.TextPostingBlocksSkipped++
					it.Next()
					continue
				}
				tightUpperBound, err := textV2SearchTightBlockUpperBoundWithIDF(snap, catalog, ctx, &cache, allowSet, termIDF, block.Summary, &response.Stats)
				if err != nil {
					return textV2FailClosedOrCanceled(ctx, response, err)
				}
				var supersetMinDocID []byte
				if allowSet == nil && block.Summary.HasTightSummary && len(block.Summary.MinDocumentID) > 0 {
					supersetMinDocID = block.Summary.MinDocumentID
				}
				canSkip, err := textV2SearchTightUpperBoundSkipsRangeWithMinDocID(snap, catalog, ctx, &cache, allowSet, tightUpperBound, block.Summary.FirstOrdinal, block.Summary.LastOrdinal, supersetMinDocID, &top)
				if err != nil {
					return textV2FailClosedOrCanceled(ctx, response, err)
				}
				if canSkip {
					response.Stats.TextPostingBlocksSkipped++
					it.Next()
					continue
				}
			}
		}
		scanner, err := initTextV2PostingBlockEntryScannerFromSummary(&scannerStorage, block, entryCur, checksumVerified, scratch)
		if err != nil {
			return textV2FailClosedOrCanceled(ctx, response, err)
		}
		response.Stats.TextPostingBlocksVisited++
		var entry textV2PostingBlockEntry
		var postingsInBlock uint32
		for scanner.remaining > 0 {
			if postingsInBlock&0xff == 0 {
				if err := ctx.reqErr(); err != nil {
					return response, err
				}
			}
			postingsInBlock++
			if maxPostingsScanned > 0 && response.Stats.TextPostingsScanned >= uint64(maxPostingsScanned) {
				response.Stats.Truncated = true
				response.Stats.FailClosedReason = textSearchFailClosedPostingsLimit
				response.Stats.PostingsScanNanos += uint64(time.Since(scanStart).Nanoseconds())
				return textSearchFailClosed(response, response.Stats.FailClosedReason, fmt.Errorf("%w: collection %q text-v2 index %q exceeded bounded candidate generation", ErrTextIndexUnavailable, catalog.meta.Name, idx.Name))
			}
			if !scanner.Next(&entry) {
				break
			}
			response.Stats.TextPostingsScanned++
			if entry.Ordinal >= ctx.status.NextOrdinal || entry.Generation > ctx.status.RootGeneration {
				return textSearchFailClosed(response, textSearchFailClosedStorageCorrupt, errMalformedTextStorage("text-v2 posting entry outside status snapshot"))
			}
			if !allowSet.contains(entry.Ordinal) {
				response.Stats.TextScalarPostingsRejected++
				continue
			}
			norm, ok, err := cache.normEntry(snap, catalog, ctx, entry.Ordinal, &response.Stats)
			if err != nil {
				return textV2FailClosedOrCanceled(ctx, response, err)
			}
			if !ok || norm.tombstoned() || norm.Generation != entry.Generation {
				continue
			}
			if candidateLimit > 0 && response.Stats.TextCandidatesScored >= uint64(candidateLimit) {
				response.Stats.Truncated = true
				response.Stats.FailClosedReason = textSearchFailClosedCandidateLimit
				response.Stats.PostingsScanNanos += uint64(time.Since(scanStart).Nanoseconds())
				return textSearchFailClosed(response, response.Stats.FailClosedReason, fmt.Errorf("%w: collection %q text-v2 index %q exceeded bounded candidate generation", ErrTextIndexUnavailable, catalog.meta.Name, idx.Name))
			}
			posting, err := textV2SearchPostingValueFromEntry(entry, fieldCount)
			if err != nil {
				return textV2FailClosedOrCanceled(ctx, response, err)
			}
			score, err := scoreTextV2SearchPostingValue(term, posting, ctx, norm)
			if err != nil {
				return textV2FailClosedOrCanceled(ctx, response, err)
			}
			response.Stats.TextCandidatesScored++
			if !top.needsDocumentIDForScore(score) {
				continue
			}
			docMap, ok, err := cache.identityEntry(snap, catalog, ctx, entry.Ordinal)
			if err != nil {
				return textV2FailClosedOrCanceled(ctx, response, err)
			}
			if !ok {
				continue
			}
			if norm.Generation != docMap.Generation || norm.Flags != docMap.Flags {
				return textSearchFailClosed(response, textSearchFailClosedStorageCorrupt, errMalformedTextStorage("text-v2 norm/docmap generation mismatch for ordinal %d", entry.Ordinal))
			}
			if docMap.tombstoned() {
				continue
			}
			topCandidate := textV2SearchTopCandidate{ordinal: entry.Ordinal, generation: entry.Generation, knownID: docMap.known, docIDResolved: docMap.known != "", score: score}
			if resultMode != textSearchResultScoreOnly || response.Explain != nil {
				topCandidate.term = term
				topCandidate.posting = posting
				topCandidate.hasPosting = true
			}
			resolver := textV2TopCandidateResolver{
				snap:            snap,
				catalog:         catalog,
				ctx:             ctx,
				cache:           &cache,
				incomingOrdinal: entry.Ordinal,
				incomingDocMap:  docMap,
				hasIncoming:     true,
			}
			_, _, thresholdChanged, err := top.addCandidateHeap(topCandidate, docMap, true, &resolver)
			if err != nil {
				return textV2FailClosedOrCanceled(ctx, response, err)
			}
			if thresholdChanged {
				response.Stats.TextBlockMaxThresholds++
			}
		}
		if err := scanner.Err(); err != nil {
			return textV2FailClosedOrCanceled(ctx, response, err)
		}
		scratch = scanner.scratch
		scannerStorage = textV2PostingBlockEntryScanner{}
		block = textV2PostingBlockValue{}
		entryCur = textCursor{}
		valBytes = nil
		keyBytes = nil
		it.Next()
	}
	if err := it.Error(); err != nil {
		return textV2FailClosedOrCanceled(ctx, response, err)
	}
	if blocksSeen != termStats.PostingBlockCount {
		return textSearchFailClosed(response, textSearchFailClosedStorageCorrupt, errMalformedTextStorage("text-v2 term %q posting block count %d does not match scanned blocks %d", term, termStats.PostingBlockCount, blocksSeen))
	}
	response.Stats.PostingsScanNanos += uint64(time.Since(scanStart).Nanoseconds())
	response.Stats.PostingsScanned = response.Stats.TextPostingsScanned
	response.Stats.CandidatesScored = response.Stats.TextCandidatesScored
	if len(top.candidates) == 0 {
		response.Results = []TextSearchResult{}
		return response, nil
	}
	if err := top.finalizeSorted(snap, catalog, ctx, &cache); err != nil {
		return textV2FailClosedOrCanceled(ctx, response, err)
	}
	response.Stats.TextCandidatesReturned = uint64(len(top.candidates))
	response.Results = make([]TextSearchResult, len(top.candidates))
	for i, candidate := range top.candidates {
		if i&0xff == 0 {
			if err := ctx.reqErr(); err != nil {
				return response, err
			}
		}
		result := TextSearchResult{
			DocumentID: candidate.documentIDBytes(),
			IndexName:  idx.Name,
			Rank:       i + 1,
			Score:      candidate.score,
			ScoreKind:  HybridScoreKindBM25F,
		}
		if err := populateTextV2SearchResultMatchesFromTopCandidate(snap, catalog, ctx, idx, candidate, resultMode, &result, &response.Stats); err != nil {
			return textV2FailClosedOrCanceled(ctx, response, err)
		}
		if response.Explain != nil {
			norm, ok, err := cache.normEntry(snap, catalog, ctx, candidate.ordinal, &response.Stats)
			if err != nil || !ok {
				return textV2FailClosedOrCanceled(ctx, response, err)
			}
			if err := textSearchExplainAppendV2TopCandidateScore(response.Explain, result, candidate, ctx, norm); err != nil {
				return textV2FailClosedOrCanceled(ctx, response, err)
			}
		}
		response.Results[i] = result
	}
	if opts.IncludeDocuments && len(response.Results) > 0 {
		if err := fetchTextSearchResultDocumentsContext(ctx.reqCtx, c, snap, catalog, opts, &response); err != nil {
			if ctx != nil && ctx.reqErr() != nil && errors.Is(err, ctx.reqErr()) {
				return response, err
			}
			return textSearchFailClosed(response, textSearchFailClosedDocumentFetch, err)

		}
	}
	return response, nil
}

type textV2ANDBlockMaxTermState struct {
	term             string
	termStats        textV2TermStatsValue
	idf              float64
	prefix           []byte
	it               iterator.UnsafeIterator
	scratch          []uint32
	block            textV2PostingBlockValue
	entryCur         textCursor
	hasBlock         bool
	checksumVerified bool
	scanner          *textV2PostingBlockEntryScanner
	scannerStorage   textV2PostingBlockEntryScanner
	upperBound       float64
	upperBoundTight  bool
	entries          []textV2ANDBlockMaxPostingEntry
	entryIdx         int
	decoded          bool
	exhausted        bool
	requiresFallback bool
	blocksSeen       uint64
	lastBlockLast    uint64
	hasLastBlock     bool
}

type textV2ANDBlockMaxPostingEntry struct {
	ordinal uint64
	value   textV2SearchPostingValue
}

func executeTextV2ANDBlockMaxSearchAtSnapshot(
	c *Collection,
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	ctx *textV2SearchContext,
	idx TextIndexDefinition,
	opts TextSearchOptions,
	terms []string,
	allowSet *textV2SearchOrdinalAllowSet,
	candidateLimit, maxPostingsScanned int,
	resultMode textSearchResultMode,
	response TextSearchResponse,
) (TextSearchResponse, error) {
	textSearchExplainSetServingPath(response.Explain, TextSearchExplainPathBlockMaxAND, true)
	for _, term := range terms {
		termStats := ctx.termStats[term]
		if termStats.DocumentFrequency == 0 {
			response.Results = []TextSearchResult{}
			return response, nil
		}
		if termStats.PostingBlockCount == 0 {
			return textSearchFailClosed(response, textSearchFailClosedStorageCorrupt, errMalformedTextStorage("text-v2 term %q document frequency %d has no posting blocks", term, termStats.DocumentFrequency))
		}
	}

	baseStats := response.Stats
	fallback := func() (TextSearchResponse, error) {
		postingsScanned := response.Stats.TextPostingsScanned
		fallbackResponse := response
		fallbackResponse.Stats = baseStats
		fallbackResponse.Stats.TextPostingsScanned = postingsScanned
		fallbackResponse.Stats.PostingsScanned = postingsScanned
		fallbackResponse.Stats.TextBlockMaxFallbacks++
		textSearchExplainAddFallback(fallbackResponse.Explain, "blockmax_and_unsealed_stale_or_overlapping_block")
		fallbackOpts := opts
		fallbackOpts.textV2DisableBlockMax = true
		return executeTextV2SearchAtSnapshotContext(ctx.reqCtx, c, snap, catalog, idx, fallbackOpts, terms, TextSearchOperatorAND, candidateLimit, maxPostingsScanned, resultMode, fallbackResponse)
	}

	fieldCount := len(ctx.fieldNames)
	scanTerms := orderTextV2SearchScanTerms(terms, TextSearchOperatorAND, ctx.termStats)
	states := make([]*textV2ANDBlockMaxTermState, 0, len(scanTerms))
	defer func() {
		for _, state := range states {
			_ = state.close()
		}
	}()
	for _, term := range scanTerms {
		state, err := newTextV2ANDBlockMaxTermState(snap, catalog, ctx, term, fieldCount)
		if err != nil {
			return textV2FailClosedOrCanceled(ctx, response, err)
		}
		states = append(states, state)
	}

	cache := textV2SearchBlockCache{allowed: allowSet, maxBlocks: textV2SearchDefaultDocMapMaxBlocks, maxNormBlocks: textV2SearchMaxNormBlocks}
	top := textV2SearchTopK{limit: opts.TopK, useHeap: true, candidates: make([]textV2SearchTopCandidate, 0, textV2InitialTopKCapacity(opts.TopK))}
	var hasLastSeen bool
	var lastSeenOrdinal uint64
	scanStart := time.Now()
	for {
		if err := ctx.reqErr(); err != nil {
			return response, err
		}
		if err := normalizeTextV2ANDBlockMaxStates(ctx, states, fieldCount); err != nil {
			return textV2FailClosedOrCanceled(ctx, response, err)
		}
		if textV2ANDBlockMaxAnyExhausted(states) {
			if err := exhaustTextV2ANDBlockMaxRemainingHeaders(ctx, states, fieldCount, &response.Stats); err != nil {
				return textV2FailClosedOrCanceled(ctx, response, err)
			}
			if textV2ANDBlockMaxNeedsFallback(states) {
				return fallback()
			}
			break
		}
		if textV2ANDBlockMaxNeedsFallback(states) {
			return fallback()
		}

		first, last := textV2ANDBlockMaxCurrentOverlap(states)
		if first > last {
			progressed, err := skipTextV2ANDBlockMaxNonOverlappingBlocks(ctx, states, fieldCount, first, &response.Stats)
			if err != nil {
				return textV2FailClosedOrCanceled(ctx, response, err)
			}
			if !progressed {
				return textSearchFailClosed(response, textSearchFailClosedStorageCorrupt, errMalformedTextStorage("text-v2 AND block-max failed to advance non-overlapping blocks"))
			}
			continue
		}

		if allowSet != nil && !allowSet.intersects(first, last) {
			if err := skipTextV2ANDBlockMaxOverlapThrough(ctx, states, fieldCount, last, &response.Stats, true); err != nil {
				return textV2FailClosedOrCanceled(ctx, response, err)
			}
			continue
		}

		combinedUpperBound := 0.0
		for _, state := range states {
			combinedUpperBound += state.upperBound
		}
		if threshold, ok := top.threshold(); ok {
			canSkip := combinedUpperBound < threshold
			if !canSkip {
				tightCombinedUpperBound := 0.0
				for _, state := range states {
					if err := tightenTextV2BlockMaxStateUpperBound(snap, catalog, ctx, &cache, allowSet, state, &response.Stats); err != nil {
						return textV2FailClosedOrCanceled(ctx, response, err)
					}
					tightCombinedUpperBound += state.upperBound
				}
				var andMinDocID []byte
				if allowSet == nil {
					for _, state := range states {
						if state.block.Summary.HasTightSummary && len(state.block.Summary.MinDocumentID) > 0 {
							if len(andMinDocID) == 0 || bytes.Compare(state.block.Summary.MinDocumentID, andMinDocID) > 0 {
								andMinDocID = state.block.Summary.MinDocumentID
							}
						}
					}
				}
				var err error
				canSkip, err = textV2SearchTightUpperBoundSkipsRangeWithMinDocID(snap, catalog, ctx, &cache, allowSet, tightCombinedUpperBound, first, last, andMinDocID, &top)
				if err != nil {
					return textV2FailClosedOrCanceled(ctx, response, err)
				}
			}
			if canSkip {
				if err := skipTextV2ANDBlockMaxOverlapThrough(ctx, states, fieldCount, last, &response.Stats, false); err != nil {
					return textV2FailClosedOrCanceled(ctx, response, err)
				}
				continue
			}
		}

		retainDetail := (resultMode != textSearchResultScoreOnly || response.Explain != nil) && len(terms) > 1
		truncated, stale, err := visitTextV2ANDBlockMaxOverlap(snap, catalog, ctx, states, &cache, allowSet, candidateLimit, maxPostingsScanned, retainDetail, first, last, &top, &hasLastSeen, &lastSeenOrdinal, &response.Stats)
		if err != nil {
			if ctx.reqErr() != nil && errors.Is(err, ctx.reqErr()) {
				return response, err
			}
			return textV2FailClosedOrCanceled(ctx, response, err)
		}
		if stale {
			return fallback()
		}
		if truncated {
			response.Stats.PostingsScanNanos += uint64(time.Since(scanStart).Nanoseconds())
			return textSearchFailClosed(response, response.Stats.FailClosedReason, fmt.Errorf("%w: collection %q text-v2 index %q exceeded bounded candidate generation", ErrTextIndexUnavailable, catalog.meta.Name, idx.Name))
		}
	}
	for _, state := range states {
		if state.blocksSeen != state.termStats.PostingBlockCount {
			return textSearchFailClosed(response, textSearchFailClosedStorageCorrupt, errMalformedTextStorage("text-v2 term %q posting block count %d does not match scanned blocks %d", state.term, state.termStats.PostingBlockCount, state.blocksSeen))
		}
	}
	response.Stats.PostingsScanNanos += uint64(time.Since(scanStart).Nanoseconds())
	response.Stats.PostingsScanned = response.Stats.TextPostingsScanned
	response.Stats.CandidatesScored = response.Stats.TextCandidatesScored
	if len(top.candidates) == 0 {
		response.Results = []TextSearchResult{}
		return response, nil
	}
	if err := top.finalizeSorted(snap, catalog, ctx, &cache); err != nil {
		return textV2FailClosedOrCanceled(ctx, response, err)
	}
	response.Stats.TextCandidatesReturned = uint64(len(top.candidates))
	response.Results = make([]TextSearchResult, len(top.candidates))
	for i, candidate := range top.candidates {
		if i&0xff == 0 {
			if err := ctx.reqErr(); err != nil {
				return response, err
			}
		}
		docID := candidate.documentIDBytes()
		result := TextSearchResult{
			DocumentID: docID,
			IndexName:  idx.Name,
			Rank:       i + 1,
			Score:      candidate.score,
			ScoreKind:  HybridScoreKindBM25F,
		}
		var detail *textV2SearchCandidate
		if candidate.detail != nil {
			detail = candidate.detail
			if detail.documentID == nil {
				detail.documentID = docID
			}
		} else if (resultMode != textSearchResultScoreOnly || response.Explain != nil) && len(terms) > 1 {
			var truncated bool
			var err error
			detail, truncated, err = buildTextV2SearchCandidateForTopTerms(snap, catalog, ctx, terms, candidate.ordinal, candidate.generation, docID, candidate.score, maxPostingsScanned, &response.Stats)
			if err != nil {
				return textV2FailClosedOrCanceled(ctx, response, err)
			}
			if truncated {
				response.Stats.Truncated = true
				response.Stats.FailClosedReason = textSearchFailClosedPostingsLimit
				return textSearchFailClosed(response, textSearchFailClosedPostingsLimit, fmt.Errorf("%w: collection %q text-v2 index %q exceeded bounded explain posting scan", ErrTextIndexUnavailable, catalog.meta.Name, idx.Name))
			}
		}
		if resultMode != textSearchResultScoreOnly && len(terms) > 1 {
			if err := populateTextV2SearchResultMatchesFromCandidate(snap, catalog, ctx, idx, detail, resultMode, &result, &response.Stats); err != nil {
				return textV2FailClosedOrCanceled(ctx, response, err)
			}
		} else if err := populateTextV2SearchResultMatchesFromTopCandidate(snap, catalog, ctx, idx, candidate, resultMode, &result, &response.Stats); err != nil {
			return textV2FailClosedOrCanceled(ctx, response, err)
		}
		if response.Explain != nil {
			norm, ok, err := cache.normEntry(snap, catalog, ctx, candidate.ordinal, &response.Stats)
			if err != nil || !ok {
				return textV2FailClosedOrCanceled(ctx, response, err)
			}
			if err := textSearchExplainAppendV2CandidateScore(response.Explain, result, detail, terms, ctx, norm); err != nil {
				return textV2FailClosedOrCanceled(ctx, response, err)
			}
		}
		response.Results[i] = result
	}
	if opts.IncludeDocuments && len(response.Results) > 0 {
		if err := fetchTextSearchResultDocumentsContext(ctx.reqCtx, c, snap, catalog, opts, &response); err != nil {
			if ctx != nil && ctx.reqErr() != nil && errors.Is(err, ctx.reqErr()) {
				return response, err
			}
			return textSearchFailClosed(response, textSearchFailClosedDocumentFetch, err)

		}
	}
	return response, nil
}

func newTextV2ANDBlockMaxTermState(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, term string, fieldCount int) (*textV2ANDBlockMaxTermState, error) {
	termStats := ctx.termStats[term]
	idf, err := textV2SearchTermIDF(term, ctx)
	if err != nil {
		return nil, err
	}
	prefix := encodeTextV2PostingBlockTermPrefix(term)
	it, err := collectionIteratorAtCatalogRoot(snap, catalog, ctx.postingBlocksRootName, prefix, textSearchPrefixEnd(prefix), true)
	if err != nil {
		return nil, err
	}
	if it == nil {
		return nil, errMalformedTextStorage("text-v2 term %q has posting block count %d but missing posting root", term, termStats.PostingBlockCount)
	}
	state := &textV2ANDBlockMaxTermState{term: term, termStats: termStats, idf: idf, prefix: prefix, it: it}
	if err := state.loadNextBlock(ctx, fieldCount); err != nil {
		_ = state.close()
		return nil, err
	}
	return state, nil
}

func (s *textV2ANDBlockMaxTermState) clearCurrentBlock() {
	if s == nil {
		return
	}
	s.block = textV2PostingBlockValue{}
	s.entryCur = textCursor{}
	s.hasBlock = false
	s.checksumVerified = false
	s.scanner = nil
	s.scannerStorage = textV2PostingBlockEntryScanner{}
	s.upperBound = 0
	s.upperBoundTight = false
	s.entries = s.entries[:0]
	s.entryIdx = 0
	s.decoded = false
}

func (s *textV2ANDBlockMaxTermState) close() error {
	if s == nil {
		return nil
	}
	s.clearCurrentBlock()
	if s.it == nil {
		return nil
	}
	return s.it.Close()
}

func (s *textV2ANDBlockMaxTermState) loadNextBlock(ctx *textV2SearchContext, fieldCount int) error {
	if s == nil || s.it == nil {
		return errMalformedTextStorage("text-v2 AND block-max term state is nil")
	}
	s.clearCurrentBlock()
	for s.it.Valid() {
		keyBytes := s.it.UnsafeKey()
		if !bytes.HasPrefix(keyBytes, s.prefix) {
			break
		}
		if s.it.IsDeleted() {
			s.it.Next()
			continue
		}
		keyBlockStart, keyBlockID, err := decodeTextV2PostingBlockKeySuffixForPrefix(keyBytes, s.prefix)
		if err != nil {
			return err
		}
		block, entryCur, checksumVerified, nextScratch, err := peekTextV2PostingBlockSummary(s.it.UnsafeValue(), s.scratch)
		s.scratch = nextScratch
		if err != nil {
			return err
		}
		if block.BlockStart != keyBlockStart || block.BlockID != keyBlockID {
			return errMalformedTextStorage("text-v2 posting block key/value identity mismatch")
		}
		if len(block.Summary.MaxFieldTermFrequencies) != fieldCount {
			return errMalformedTextStorage("text-v2 posting block field count %d want %d", len(block.Summary.MaxFieldTermFrequencies), fieldCount)
		}
		upperBound, err := textV2SearchBlockUpperBoundWithIDFAndFieldLengthMinimums(s.idf, block.Summary, ctx, nil)
		if err != nil {
			return err
		}
		if !textV2PostingBlockKindSupportsBlockMax(block.Kind) || !checksumVerified || (s.hasLastBlock && block.Summary.FirstOrdinal <= s.lastBlockLast) {
			s.requiresFallback = true
		}
		s.block = block
		s.entryCur = entryCur
		s.hasBlock = true
		s.checksumVerified = checksumVerified
		s.upperBound = upperBound
		s.blocksSeen++
		s.lastBlockLast = block.Summary.LastOrdinal
		s.hasLastBlock = true
		return nil
	}
	if err := s.it.Error(); err != nil {
		return err
	}
	s.exhausted = true
	return nil
}

func (s *textV2ANDBlockMaxTermState) advanceBlock(ctx *textV2SearchContext, fieldCount int) error {
	if err := ctx.reqErr(); err != nil {
		return err
	}
	if s == nil || s.it == nil || s.exhausted {
		return nil
	}
	s.clearCurrentBlock()
	s.it.Next()
	return s.loadNextBlock(ctx, fieldCount)
}

func (s *textV2ANDBlockMaxTermState) currentFirst() uint64 {
	if s == nil || s.exhausted {
		return 0
	}
	if s.decoded && s.entryIdx < len(s.entries) {
		return s.entries[s.entryIdx].ordinal
	}
	return s.block.Summary.FirstOrdinal
}

func (s *textV2ANDBlockMaxTermState) currentLast() uint64 {
	if s == nil || s.exhausted {
		return 0
	}
	return s.block.Summary.LastOrdinal
}

func (s *textV2ANDBlockMaxTermState) ensureDecoded(ctx *textV2SearchContext, fieldCount, maxPostingsScanned int, allowSet *textV2SearchOrdinalAllowSet, stats *TextSearchStats) (bool, error) {
	if s == nil || s.exhausted || (s.scanner == nil && !s.hasBlock) {
		return false, errMalformedTextStorage("text-v2 AND block-max missing current block")
	}
	if s.decoded {
		return false, nil
	}
	filterAllowed := false
	if allowSet != nil && !allowSet.all {
		filterAllowed = allowSet.intersects(s.block.Summary.FirstOrdinal, s.block.Summary.LastOrdinal)
		if !filterAllowed {
			if stats != nil {
				stats.TextPostingBlocksSkipped++
				stats.TextScalarPostingBlocksSkipped++
			}
			s.decoded = true
			return false, nil
		}
	}
	if s.scanner == nil {
		scanner, err := initTextV2PostingBlockEntryScannerFromSummary(&s.scannerStorage, s.block, s.entryCur, s.checksumVerified, s.scratch)
		if err != nil {
			return false, err
		}
		s.scanner = scanner
	}
	if stats != nil {
		stats.TextPostingBlocksVisited++
	}
	if rem := int(s.scanner.remaining); rem > 0 && cap(s.entries) < rem {
		s.entries = make([]textV2ANDBlockMaxPostingEntry, 0, rem)
	}
	var entry textV2PostingBlockEntry
	for s.scanner.remaining > 0 {
		if maxPostingsScanned > 0 && stats != nil && stats.TextPostingsScanned >= uint64(maxPostingsScanned) {
			stats.Truncated = true
			stats.FailClosedReason = textSearchFailClosedPostingsLimit
			return true, nil
		}
		if !s.scanner.Next(&entry) {
			break
		}
		if stats != nil {
			stats.TextPostingsScanned++
		}
		if entry.Ordinal >= ctx.status.NextOrdinal || entry.Generation > ctx.status.RootGeneration {
			return false, errMalformedTextStorage("text-v2 posting entry outside status snapshot")
		}
		if filterAllowed && !allowSet.contains(entry.Ordinal) {
			if stats != nil {
				stats.TextScalarPostingsRejected++
			}
			continue
		}
		posting, err := textV2SearchPostingValueFromEntry(entry, fieldCount)
		if err != nil {
			return false, err
		}
		s.entries = append(s.entries, textV2ANDBlockMaxPostingEntry{ordinal: entry.Ordinal, value: posting})
	}
	if err := s.scanner.Err(); err != nil {
		return false, err
	}
	s.scratch = s.scanner.scratch
	s.decoded = true
	return false, nil
}

func normalizeTextV2ANDBlockMaxStates(ctx *textV2SearchContext, states []*textV2ANDBlockMaxTermState, fieldCount int) error {
	for _, state := range states {
		for state != nil && !state.exhausted && state.decoded && state.entryIdx >= len(state.entries) {
			if err := state.advanceBlock(ctx, fieldCount); err != nil {
				return err
			}
		}
	}
	return nil
}

func textV2ANDBlockMaxAnyExhausted(states []*textV2ANDBlockMaxTermState) bool {
	for _, state := range states {
		if state == nil || state.exhausted {
			return true
		}
	}
	return false
}

func textV2ANDBlockMaxNeedsFallback(states []*textV2ANDBlockMaxTermState) bool {
	for _, state := range states {
		if state == nil || state.requiresFallback || (!state.exhausted && (!state.checksumVerified || !textV2PostingBlockKindSupportsBlockMax(state.block.Kind))) {
			return true
		}
	}
	return false
}

func textV2ANDBlockMaxCurrentOverlap(states []*textV2ANDBlockMaxTermState) (uint64, uint64) {
	var first uint64
	last := uint64(math.MaxUint64)
	for _, state := range states {
		if state == nil || state.exhausted {
			return 1, 0
		}
		if currentFirst := state.currentFirst(); currentFirst > first {
			first = currentFirst
		}
		if currentLast := state.currentLast(); currentLast < last {
			last = currentLast
		}
	}
	return first, last
}

func skipTextV2ANDBlockMaxNonOverlappingBlocks(ctx *textV2SearchContext, states []*textV2ANDBlockMaxTermState, fieldCount int, targetFirst uint64, stats *TextSearchStats) (bool, error) {
	progressed := false
	for _, state := range states {
		if state == nil || state.exhausted || state.currentLast() >= targetFirst {
			continue
		}
		if !state.decoded && stats != nil {
			stats.TextPostingBlocksSkipped++
		}
		if err := state.advanceBlock(ctx, fieldCount); err != nil {
			return progressed, err
		}
		progressed = true
	}
	return progressed, nil
}

func skipTextV2ANDBlockMaxOverlapThrough(ctx *textV2SearchContext, states []*textV2ANDBlockMaxTermState, fieldCount int, through uint64, stats *TextSearchStats, scalarPrune bool) error {
	for _, state := range states {
		if state == nil || state.exhausted {
			continue
		}
		if state.decoded {
			for state.entryIdx < len(state.entries) && state.entries[state.entryIdx].ordinal <= through {
				state.entryIdx++
			}
			if state.entryIdx >= len(state.entries) {
				if err := state.advanceBlock(ctx, fieldCount); err != nil {
					return err
				}
			}
			continue
		}
		if state.currentLast() <= through {
			if stats != nil {
				stats.TextPostingBlocksSkipped++
				if scalarPrune {
					stats.TextScalarPostingBlocksSkipped++
				}
			}
			if err := state.advanceBlock(ctx, fieldCount); err != nil {
				return err
			}
		}
	}
	return nil
}

func exhaustTextV2ANDBlockMaxRemainingHeaders(ctx *textV2SearchContext, states []*textV2ANDBlockMaxTermState, fieldCount int, stats *TextSearchStats) error {
	for _, state := range states {
		for state != nil && !state.exhausted {
			if err := ctx.reqErr(); err != nil {
				return err
			}
			if state.decoded && state.entryIdx >= len(state.entries) {
				if err := state.advanceBlock(ctx, fieldCount); err != nil {
					return err
				}
				continue
			}
			if !state.decoded && stats != nil {
				stats.TextPostingBlocksSkipped++
			}
			if err := state.advanceBlock(ctx, fieldCount); err != nil {
				return err
			}
		}
	}
	return nil
}

func visitTextV2ANDBlockMaxOverlap(
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	ctx *textV2SearchContext,
	states []*textV2ANDBlockMaxTermState,
	cache *textV2SearchBlockCache,
	allowSet *textV2SearchOrdinalAllowSet,
	candidateLimit, maxPostingsScanned int,
	retainDetail bool,
	first, last uint64,
	top *textV2SearchTopK,
	hasLastSeen *bool,
	lastSeenOrdinal *uint64,
	stats *TextSearchStats,
) (bool, bool, error) {
	fieldCount := len(ctx.fieldNames)
	for _, state := range states {
		truncated, err := state.ensureDecoded(ctx, fieldCount, maxPostingsScanned, allowSet, stats)
		if truncated || err != nil {
			return truncated, false, err
		}
		for state.entryIdx < len(state.entries) && state.entries[state.entryIdx].ordinal < first {
			state.entryIdx++
		}
	}
	var loopIter uint32
	for {
		if loopIter&0xff == 0 {
			if err := ctx.reqErr(); err != nil {
				return false, false, err
			}
		}
		loopIter++
		var target uint64
		for _, state := range states {
			if state.entryIdx >= len(state.entries) || state.entries[state.entryIdx].ordinal > last {
				return false, false, nil
			}
			if state.entries[state.entryIdx].ordinal > target {
				target = state.entries[state.entryIdx].ordinal
			}
		}
		advanced := false
		for _, state := range states {
			for state.entryIdx < len(state.entries) && state.entries[state.entryIdx].ordinal < target {
				state.entryIdx++
				advanced = true
			}
			if state.entryIdx >= len(state.entries) || state.entries[state.entryIdx].ordinal > last {
				return false, false, nil
			}
			if state.entries[state.entryIdx].ordinal > target {
				target = state.entries[state.entryIdx].ordinal
				advanced = true
			}
		}
		if advanced {
			continue
		}
		if allowSet == nil || allowSet.contains(target) {
			norm, ok, err := cache.normEntry(snap, catalog, ctx, target, stats)
			if err != nil {
				return false, false, err
			}
			if ok && !norm.tombstoned() {
				current := true
				for _, state := range states {
					if state.entries[state.entryIdx].value.generation != norm.Generation {
						current = false
						break
					}
				}
				if !current {
					return false, true, nil
				}
				if *hasLastSeen && target <= *lastSeenOrdinal {
					return false, false, errMalformedTextStorage("duplicate or non-monotonic text-v2 AND candidate ordinal %d (last %d)", target, *lastSeenOrdinal)
				}
				if candidateLimit > 0 && stats != nil && stats.TextCandidatesScored >= uint64(candidateLimit) {
					stats.Truncated = true
					stats.FailClosedReason = textSearchFailClosedCandidateLimit
					return true, false, nil
				}
				score, err := scoreTextV2ANDBlockMaxCandidate(states, ctx, norm)
				if err != nil {
					return false, false, err
				}
				*hasLastSeen = true
				*lastSeenOrdinal = target
				if stats != nil {
					stats.TextCandidatesScored++
				}
				if top.needsDocumentIDForScore(score) {
					docMap, ok, err := cache.identityEntry(snap, catalog, ctx, target)
					if err != nil {
						return false, false, err
					}
					if ok {
						if norm.Generation != docMap.Generation || norm.Flags != docMap.Flags {
							return false, false, errMalformedTextStorage("text-v2 norm/docmap generation mismatch for ordinal %d", target)
						}
						if !docMap.tombstoned() {
							topCandidate := textV2SearchTopCandidate{ordinal: target, generation: norm.Generation, knownID: docMap.known, docIDResolved: docMap.known != "", score: score}
							resolver := textV2TopCandidateResolver{
								snap:            snap,
								catalog:         catalog,
								ctx:             ctx,
								cache:           cache,
								incomingOrdinal: target,
								incomingDocMap:  docMap,
								hasIncoming:     true,
							}
							pos, admitted, thresholdChanged, err := top.addCandidateHeap(topCandidate, docMap, true, &resolver)
							if err != nil {
								return false, false, err
							}
							if admitted && retainDetail {
								detail := &textV2SearchCandidate{ordinal: target, generation: norm.Generation, documentID: top.candidates[pos].documentID, score: score}
								for _, state := range states {
									if err := detail.addPostingValue(state.term, state.entries[state.entryIdx].value); err != nil {
										return false, false, err
									}
								}
								top.candidates[pos].detail = detail
							}
							if stats != nil && thresholdChanged {
								stats.TextBlockMaxThresholds++
							}
						}
					}
				}
			}
		} else if stats != nil {
			stats.TextScalarPostingsRejected++
		}
		for _, state := range states {
			state.entryIdx++
		}
	}
}

func executeTextV2ORBlockMaxSearchAtSnapshot(
	c *Collection,
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	ctx *textV2SearchContext,
	idx TextIndexDefinition,
	opts TextSearchOptions,
	terms []string,
	allowSet *textV2SearchOrdinalAllowSet,
	candidateLimit, maxPostingsScanned int,
	resultMode textSearchResultMode,
	response TextSearchResponse,
) (TextSearchResponse, error) {
	textSearchExplainSetServingPath(response.Explain, TextSearchExplainPathBlockMaxORWAND, true)
	liveTerms := make([]string, 0, len(terms))
	for _, term := range terms {
		termStats := ctx.termStats[term]
		if termStats.DocumentFrequency == 0 {
			continue
		}
		if termStats.PostingBlockCount == 0 {
			return textSearchFailClosed(response, textSearchFailClosedStorageCorrupt, errMalformedTextStorage("text-v2 term %q document frequency %d has no posting blocks", term, termStats.DocumentFrequency))
		}
		liveTerms = append(liveTerms, term)
	}
	if len(liveTerms) == 0 {
		response.Results = []TextSearchResult{}
		return response, nil
	}
	if len(liveTerms) == 1 {
		return executeTextV2BlockMaxSearchAtSnapshot(c, snap, catalog, ctx, idx, opts, liveTerms[0], allowSet, candidateLimit, maxPostingsScanned, resultMode, response)
	}

	baseStats := response.Stats
	fallback := func() (TextSearchResponse, error) {
		postingsScanned := response.Stats.TextPostingsScanned
		fallbackResponse := response
		fallbackResponse.Stats = baseStats
		fallbackResponse.Stats.TextPostingsScanned = postingsScanned
		fallbackResponse.Stats.PostingsScanned = postingsScanned
		fallbackResponse.Stats.TextBlockMaxFallbacks++
		textSearchExplainAddFallback(fallbackResponse.Explain, "blockmax_or_unsealed_or_overlapping_block")
		fallbackOpts := opts
		fallbackOpts.textV2DisableBlockMax = true
		return executeTextV2SearchWithContextAtSnapshot(c, snap, catalog, ctx, idx, fallbackOpts, terms, TextSearchOperatorOR, allowSet, candidateLimit, maxPostingsScanned, resultMode, fallbackResponse)
	}

	fieldCount := len(ctx.fieldNames)
	states := make([]*textV2ANDBlockMaxTermState, 0, len(liveTerms))
	defer func() {
		for _, state := range states {
			_ = state.close()
		}
	}()
	for _, term := range liveTerms {
		state, err := newTextV2ANDBlockMaxTermState(snap, catalog, ctx, term, fieldCount)
		if err != nil {
			return textV2FailClosedOrCanceled(ctx, response, err)
		}
		states = append(states, state)
	}

	cache := textV2SearchBlockCache{allowed: allowSet, maxBlocks: textV2SearchDefaultDocMapMaxBlocks, maxNormBlocks: textV2SearchMaxNormBlocks}
	top := textV2SearchTopK{limit: opts.TopK, useHeap: true, candidates: make([]textV2SearchTopCandidate, 0, textV2InitialTopKCapacity(opts.TopK))}
	activeScratch := make([]*textV2ANDBlockMaxTermState, 0, len(states))
	var consecutiveFailedTightens int
	var tightenSkipRemaining int
	scanStart := time.Now()
	var orIter uint32
	for {
		if orIter&0xff == 0 {
			if err := ctx.reqErr(); err != nil {
				return response, err
			}
		}
		orIter++
		if err := normalizeTextV2ANDBlockMaxStates(ctx, states, fieldCount); err != nil {
			return textV2FailClosedOrCanceled(ctx, response, err)
		}
		if textV2ANDBlockMaxNeedsFallback(states) {
			return fallback()
		}
		if err := skipTextV2ORBlockMaxDisallowedBlocks(ctx, states, fieldCount, allowSet, &response.Stats); err != nil {
			return textV2FailClosedOrCanceled(ctx, response, err)
		}
		if textV2ANDBlockMaxNeedsFallback(states) {
			return fallback()
		}
		active := textV2ORBlockMaxActiveStates(states, activeScratch)
		if len(active) == 0 {
			break
		}
		textV2ORBlockMaxSortStates(active)

		if threshold, ok := top.threshold(); ok {
			truncated, progressed, err := skipTextV2ORBlockMaxLowUpperWindow(snap, catalog, ctx, &cache, allowSet, active, fieldCount, maxPostingsScanned, threshold, &top, &consecutiveFailedTightens, &tightenSkipRemaining, &response.Stats)
			if err != nil {
				return textV2FailClosedOrCanceled(ctx, response, err)
			}
			if truncated {
				response.Stats.PostingsScanNanos += uint64(time.Since(scanStart).Nanoseconds())
				return textSearchFailClosed(response, response.Stats.FailClosedReason, fmt.Errorf("%w: collection %q text-v2 index %q exceeded bounded candidate generation", ErrTextIndexUnavailable, catalog.meta.Name, idx.Name))
			}
			if progressed {
				continue
			}
		}

		threshold, thresholdReady := top.threshold()
		pivot := 0
		if thresholdReady {
			upperSum := 0.0
			pivot = -1
			for i, state := range active {
				upperSum += state.upperBound
				if upperSum >= threshold {
					pivot = i
					break
				}
			}
			if pivot < 0 {
				truncated, err := advanceTextV2BlockMaxStatePastCurrent(ctx, active[0], fieldCount, maxPostingsScanned, allowSet, &response.Stats)
				if err != nil {
					return textV2FailClosedOrCanceled(ctx, response, err)
				}
				if truncated {
					response.Stats.PostingsScanNanos += uint64(time.Since(scanStart).Nanoseconds())
					return textSearchFailClosed(response, response.Stats.FailClosedReason, fmt.Errorf("%w: collection %q text-v2 index %q exceeded bounded candidate generation", ErrTextIndexUnavailable, catalog.meta.Name, idx.Name))
				}
				continue
			}
		}

		if thresholdReady {
			response.Stats.TextWANDPivots++
		}
		target := active[pivot].currentFirst()
		if target == 0 {
			return textSearchFailClosed(response, textSearchFailClosedStorageCorrupt, errMalformedTextStorage("text-v2 OR block-max invalid target ordinal"))
		}
		if active[0].currentFirst() < target {
			truncated, err := advanceTextV2BlockMaxStateTo(ctx, active[0], fieldCount, maxPostingsScanned, allowSet, target, &response.Stats)
			if err != nil {
				return textV2FailClosedOrCanceled(ctx, response, err)
			}
			if truncated {
				response.Stats.PostingsScanNanos += uint64(time.Since(scanStart).Nanoseconds())
				return textSearchFailClosed(response, response.Stats.FailClosedReason, fmt.Errorf("%w: collection %q text-v2 index %q exceeded bounded candidate generation", ErrTextIndexUnavailable, catalog.meta.Name, idx.Name))
			}
			continue
		}

		retainDetail := resultMode != textSearchResultScoreOnly || response.Explain != nil
		truncated, err := visitTextV2ORBlockMaxCandidate(snap, catalog, ctx, states, active, &cache, allowSet, candidateLimit, maxPostingsScanned, retainDetail, target, &top, &response.Stats)
		if err != nil {
			return textV2FailClosedOrCanceled(ctx, response, err)
		}
		if truncated {
			response.Stats.PostingsScanNanos += uint64(time.Since(scanStart).Nanoseconds())
			return textSearchFailClosed(response, response.Stats.FailClosedReason, fmt.Errorf("%w: collection %q text-v2 index %q exceeded bounded candidate generation", ErrTextIndexUnavailable, catalog.meta.Name, idx.Name))
		}
	}
	for _, state := range states {
		if state.blocksSeen != state.termStats.PostingBlockCount {
			return textSearchFailClosed(response, textSearchFailClosedStorageCorrupt, errMalformedTextStorage("text-v2 term %q posting block count %d does not match scanned blocks %d", state.term, state.termStats.PostingBlockCount, state.blocksSeen))
		}
	}
	response.Stats.PostingsScanNanos += uint64(time.Since(scanStart).Nanoseconds())
	response.Stats.PostingsScanned = response.Stats.TextPostingsScanned
	response.Stats.CandidatesScored = response.Stats.TextCandidatesScored
	if len(top.candidates) == 0 {
		response.Results = []TextSearchResult{}
		return response, nil
	}
	if err := top.finalizeSorted(snap, catalog, ctx, &cache); err != nil {
		return textV2FailClosedOrCanceled(ctx, response, err)
	}
	response.Stats.TextCandidatesReturned = uint64(len(top.candidates))
	response.Results = make([]TextSearchResult, len(top.candidates))
	for i, candidate := range top.candidates {
		if i&0xff == 0 {
			if err := ctx.reqErr(); err != nil {
				return response, err
			}
		}
		docID := candidate.documentIDBytes()
		result := TextSearchResult{
			DocumentID: docID,
			IndexName:  idx.Name,
			Rank:       i + 1,
			Score:      candidate.score,
			ScoreKind:  HybridScoreKindBM25F,
		}
		var detail *textV2SearchCandidate
		if candidate.detail != nil {
			detail = candidate.detail
			if detail.documentID == nil {
				detail.documentID = docID
			}
		} else if candidate.hasPosting {
			detail = &textV2SearchCandidate{ordinal: candidate.ordinal, generation: candidate.generation, documentID: append([]byte(nil), docID...), score: candidate.score}
			if err := detail.addPostingValue(candidate.term, candidate.posting); err != nil {
				return textV2FailClosedOrCanceled(ctx, response, err)
			}
		} else if resultMode != textSearchResultScoreOnly || response.Explain != nil {
			var truncated bool
			var err error
			detail, truncated, err = buildTextV2SearchCandidateForTopMatchingTerms(snap, catalog, ctx, terms, candidate.ordinal, candidate.generation, docID, candidate.score, maxPostingsScanned, &response.Stats)
			if err != nil {
				return textV2FailClosedOrCanceled(ctx, response, err)
			}
			if truncated {
				response.Stats.Truncated = true
				response.Stats.FailClosedReason = textSearchFailClosedPostingsLimit
				return textSearchFailClosed(response, textSearchFailClosedPostingsLimit, fmt.Errorf("%w: collection %q text-v2 index %q exceeded bounded explain posting scan", ErrTextIndexUnavailable, catalog.meta.Name, idx.Name))
			}
		}
		if resultMode != textSearchResultScoreOnly {
			if err := populateTextV2SearchResultMatchesFromCandidate(snap, catalog, ctx, idx, detail, resultMode, &result, &response.Stats); err != nil {
				return textV2FailClosedOrCanceled(ctx, response, err)
			}
		}
		if response.Explain != nil {
			norm, ok, err := cache.normEntry(snap, catalog, ctx, candidate.ordinal, &response.Stats)
			if err != nil || !ok {
				return textV2FailClosedOrCanceled(ctx, response, err)
			}
			if err := textSearchExplainAppendV2CandidateScore(response.Explain, result, detail, terms, ctx, norm); err != nil {
				return textV2FailClosedOrCanceled(ctx, response, err)
			}
		}
		response.Results[i] = result
	}
	if opts.IncludeDocuments && len(response.Results) > 0 {
		if err := fetchTextSearchResultDocumentsContext(ctx.reqCtx, c, snap, catalog, opts, &response); err != nil {
			if ctx != nil && ctx.reqErr() != nil && errors.Is(err, ctx.reqErr()) {
				return response, err
			}
			return textSearchFailClosed(response, textSearchFailClosedDocumentFetch, err)

		}
	}
	return response, nil
}

func textV2PostingBlockKindSupportsBlockMax(kind textV2PostingBlockKind) bool {
	switch kind {
	case textV2PostingBlockKindSealed, textV2PostingBlockKindMicro:
		return true
	default:
		return false
	}
}

func textV2ORBlockMaxActiveStates(states, scratch []*textV2ANDBlockMaxTermState) []*textV2ANDBlockMaxTermState {
	active := scratch[:0]
	for _, state := range states {
		if state == nil || state.exhausted {
			continue
		}
		active = append(active, state)
	}
	return active
}

func textV2ORBlockMaxSortStates(states []*textV2ANDBlockMaxTermState) {
	slices.SortFunc(states, func(left, right *textV2ANDBlockMaxTermState) int {
		leftFirst := left.currentFirst()
		rightFirst := right.currentFirst()
		if leftFirst < rightFirst {
			return -1
		}
		if leftFirst > rightFirst {
			return 1
		}
		if left.upperBound > right.upperBound {
			return -1
		}
		if left.upperBound < right.upperBound {
			return 1
		}
		return strings.Compare(left.term, right.term)
	})
}

func tightenTextV2BlockMaxStateUpperBound(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, cache *textV2SearchBlockCache, allowSet *textV2SearchOrdinalAllowSet, state *textV2ANDBlockMaxTermState, stats *TextSearchStats) error {
	if state == nil || state.exhausted || state.upperBoundTight {
		return nil
	}
	upperBound, err := textV2SearchTightBlockUpperBoundWithIDF(snap, catalog, ctx, cache, allowSet, state.idf, state.block.Summary, stats)
	if err != nil {
		return err
	}
	state.upperBound = upperBound
	state.upperBoundTight = true
	return nil
}

func skipTextV2ORBlockMaxDisallowedBlocks(ctx *textV2SearchContext, states []*textV2ANDBlockMaxTermState, fieldCount int, allowSet *textV2SearchOrdinalAllowSet, stats *TextSearchStats) error {
	if allowSet == nil {
		return nil
	}
	for _, state := range states {
		for state != nil && !state.exhausted && !state.decoded && !state.requiresFallback && !allowSet.intersects(state.block.Summary.FirstOrdinal, state.block.Summary.LastOrdinal) {
			if stats != nil {
				stats.TextPostingBlocksSkipped++
				stats.TextScalarPostingBlocksSkipped++
			}
			if err := state.advanceBlock(ctx, fieldCount); err != nil {
				return err
			}
		}
	}
	return nil
}

func skipTextV2ORBlockMaxLowUpperWindow(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, cache *textV2SearchBlockCache, allowSet *textV2SearchOrdinalAllowSet, states []*textV2ANDBlockMaxTermState, fieldCount, maxPostingsScanned int, threshold float64, top *textV2SearchTopK, consecutiveFailedTightens, tightenSkipRemaining *int, stats *TextSearchStats) (bool, bool, error) {
	if len(states) == 0 {
		return false, false, nil
	}
	windowFirst := states[0].currentFirst()
	if windowFirst == 0 {
		return false, false, errMalformedTextStorage("text-v2 OR block-max invalid window ordinal")
	}
	windowLast := uint64(math.MaxUint64)
	upperSum := 0.0
	var overlappingInline [8]*textV2ANDBlockMaxTermState
	overlapping := overlappingInline[:0]
	if len(states) > len(overlappingInline) {
		overlapping = make([]*textV2ANDBlockMaxTermState, 0, len(states))
	}
	for _, state := range states {
		currentFirst := state.currentFirst()
		currentLast := state.currentLast()
		if currentFirst <= windowFirst && currentLast >= windowFirst {
			upperSum += state.upperBound
			overlapping = append(overlapping, state)
			if currentLast < windowLast {
				windowLast = currentLast
			}
			continue
		}
		if currentFirst > windowFirst && currentFirst-1 < windowLast {
			windowLast = currentFirst - 1
		}
	}
	if windowLast < windowFirst {
		return false, false, nil
	}
	canSkip := upperSum < threshold
	if !canSkip {
		if tightenSkipRemaining != nil && *tightenSkipRemaining > 0 {
			*tightenSkipRemaining--
		} else {
			tightUpperSum := 0.0
			for _, state := range overlapping {
				if err := tightenTextV2BlockMaxStateUpperBound(snap, catalog, ctx, cache, allowSet, state, stats); err != nil {
					return false, false, err
				}
				tightUpperSum += state.upperBound
			}
			var supersetMinDocID []byte
			if allowSet == nil && len(overlapping) > 0 {
				allTight := true
				for _, state := range overlapping {
					if !state.block.Summary.HasTightSummary || len(state.block.Summary.MinDocumentID) == 0 {
						allTight = false
						break
					}
					if len(supersetMinDocID) == 0 || bytes.Compare(state.block.Summary.MinDocumentID, supersetMinDocID) < 0 {
						supersetMinDocID = state.block.Summary.MinDocumentID
					}
				}
				if !allTight {
					supersetMinDocID = nil
				}
			}
			var err error
			canSkip, err = textV2SearchTightUpperBoundSkipsRangeWithMinDocID(snap, catalog, ctx, cache, allowSet, tightUpperSum, windowFirst, windowLast, supersetMinDocID, top)
			if err != nil {
				return false, false, err
			}
			if consecutiveFailedTightens != nil && tightenSkipRemaining != nil {
				if canSkip {
					*consecutiveFailedTightens = 0
				} else {
					*consecutiveFailedTightens++
					if *consecutiveFailedTightens >= 2 {
						*tightenSkipRemaining = 8
						*consecutiveFailedTightens = 0
					}
				}
			}
		}
	}
	if !canSkip {
		return false, false, nil
	}
	target := windowLast + 1
	if target == 0 {
		return false, false, errMalformedTextStorage("text-v2 OR block-max window target overflow")
	}
	progressed := false
	for _, state := range states {
		if state.currentFirst() > windowLast || state.currentLast() < windowFirst {
			continue
		}
		if !state.decoded && state.currentLast() <= windowLast {
			if stats != nil {
				stats.TextPostingBlocksSkipped++
			}
			if err := state.advanceBlock(ctx, fieldCount); err != nil {
				return false, progressed, err
			}
			progressed = true
			continue
		}
		truncated, err := advanceTextV2BlockMaxStateTo(ctx, state, fieldCount, maxPostingsScanned, allowSet, target, stats)
		if truncated || err != nil {
			return truncated, progressed, err
		}
		progressed = true
	}
	return false, progressed, nil
}

func advanceTextV2BlockMaxStateTo(ctx *textV2SearchContext, state *textV2ANDBlockMaxTermState, fieldCount, maxPostingsScanned int, allowSet *textV2SearchOrdinalAllowSet, target uint64, stats *TextSearchStats) (bool, error) {
	if state == nil || state.exhausted {
		return false, nil
	}
	// Block-max bounds are valid for the current block only. Stop at a block
	// boundary and let the WAND loop recompute with the next block's upper bound
	// instead of skipping across a future block that may have a higher bound.
	if !state.decoded && state.currentLast() < target {
		if stats != nil {
			stats.TextPostingBlocksSkipped++
		}
		if err := state.advanceBlock(ctx, fieldCount); err != nil {
			return false, err
		}
		return false, nil
	}
	truncated, err := state.ensureDecoded(ctx, fieldCount, maxPostingsScanned, allowSet, stats)
	if truncated || err != nil {
		return truncated, err
	}
	for state.entryIdx < len(state.entries) && state.entries[state.entryIdx].ordinal < target {
		state.entryIdx++
	}
	if state.entryIdx >= len(state.entries) {
		if err := state.advanceBlock(ctx, fieldCount); err != nil {
			return false, err
		}
	}
	return false, nil
}

func advanceTextV2BlockMaxStatePastCurrent(ctx *textV2SearchContext, state *textV2ANDBlockMaxTermState, fieldCount, maxPostingsScanned int, allowSet *textV2SearchOrdinalAllowSet, stats *TextSearchStats) (bool, error) {
	if state == nil || state.exhausted {
		return false, nil
	}
	truncated, err := state.ensureDecoded(ctx, fieldCount, maxPostingsScanned, allowSet, stats)
	if truncated || err != nil {
		return truncated, err
	}
	if state.entryIdx < len(state.entries) {
		state.entryIdx++
	}
	for state != nil && !state.exhausted && state.decoded && state.entryIdx >= len(state.entries) {
		if err := state.advanceBlock(ctx, fieldCount); err != nil {
			return false, err
		}
	}
	return false, nil
}

func visitTextV2ORBlockMaxCandidate(
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	ctx *textV2SearchContext,
	scoreStates []*textV2ANDBlockMaxTermState,
	advanceStates []*textV2ANDBlockMaxTermState,
	cache *textV2SearchBlockCache,
	allowSet *textV2SearchOrdinalAllowSet,
	candidateLimit, maxPostingsScanned int,
	retainDetail bool,
	target uint64,
	top *textV2SearchTopK,
	stats *TextSearchStats,
) (bool, error) {
	fieldCount := len(ctx.fieldNames)
	if allowSet != nil && !allowSet.contains(target) {
		return decodeTextV2ORBlockMaxStatesAtTarget(ctx, advanceStates, fieldCount, maxPostingsScanned, allowSet, target, stats)
	}
	norm, ok, err := cache.normEntry(snap, catalog, ctx, target, stats)
	if err != nil {
		return false, err
	}
	currentOK := ok && !norm.tombstoned()

	score := 0.0
	matched := false
	if currentOK {
		// Accumulate in canonical query-term order (scoreStates), not the
		// WAND-active order (advanceStates), so floating-point ties match the
		// exhaustive scorer's deterministic ordering exactly.
		for _, state := range scoreStates {
			if state == nil || state.exhausted || state.currentFirst() != target {
				continue
			}
			truncated, err := state.ensureDecoded(ctx, fieldCount, maxPostingsScanned, allowSet, stats)
			if truncated || err != nil {
				return truncated, err
			}
			if state.entryIdx >= len(state.entries) || state.entries[state.entryIdx].ordinal != target {
				continue
			}
			posting := state.entries[state.entryIdx].value
			if posting.generation != norm.Generation {
				continue
			}
			if !matched {
				if candidateLimit > 0 && stats != nil && stats.TextCandidatesScored >= uint64(candidateLimit) {
					stats.Truncated = true
					stats.FailClosedReason = textSearchFailClosedCandidateLimit
					return true, nil
				}
				matched = true
			}
			termScore, err := scoreTextV2SearchPostingValue(state.term, posting, ctx, norm)
			if err != nil {
				return false, err
			}
			score += termScore
		}
	}
	if matched {
		if stats != nil {
			stats.TextCandidatesScored++
		}
		if top.needsDocumentIDForScore(score) {
			docMap, ok, err := cache.identityEntry(snap, catalog, ctx, target)
			if err != nil {
				return false, err
			}
			if ok {
				if norm.Generation != docMap.Generation || norm.Flags != docMap.Flags {
					return false, errMalformedTextStorage("text-v2 norm/docmap generation mismatch for ordinal %d", target)
				}
				if !docMap.tombstoned() {
					topCandidate := textV2SearchTopCandidate{ordinal: target, generation: norm.Generation, knownID: docMap.known, docIDResolved: docMap.known != "", score: score}
					resolver := textV2TopCandidateResolver{
						snap:            snap,
						catalog:         catalog,
						ctx:             ctx,
						cache:           cache,
						incomingOrdinal: target,
						incomingDocMap:  docMap,
						hasIncoming:     true,
					}
					pos, admitted, thresholdChanged, err := top.addCandidateHeap(topCandidate, docMap, true, &resolver)
					if err != nil {
						return false, err
					}
					if admitted && retainDetail {
						detail := &textV2SearchCandidate{ordinal: target, generation: norm.Generation, documentID: top.candidates[pos].documentID, score: score}
						for _, state := range scoreStates {
							if state == nil || state.exhausted || state.currentFirst() != target || state.entryIdx >= len(state.entries) || state.entries[state.entryIdx].ordinal != target {
								continue
							}
							posting := state.entries[state.entryIdx].value
							if posting.generation != norm.Generation {
								continue
							}
							if err := detail.addPostingValue(state.term, posting); err != nil {
								return false, err
							}
						}
						top.candidates[pos].detail = detail
					}
					if stats != nil && thresholdChanged {
						stats.TextBlockMaxThresholds++
					}
				}
			}
		}
	}
	return advanceTextV2ORBlockMaxStatesPastTarget(ctx, advanceStates, fieldCount, maxPostingsScanned, allowSet, target, stats)
}

func decodeTextV2ORBlockMaxStatesAtTarget(ctx *textV2SearchContext, states []*textV2ANDBlockMaxTermState, fieldCount, maxPostingsScanned int, allowSet *textV2SearchOrdinalAllowSet, target uint64, stats *TextSearchStats) (bool, error) {
	for _, state := range states {
		if state == nil || state.exhausted || state.currentFirst() != target {
			continue
		}
		truncated, err := state.ensureDecoded(ctx, fieldCount, maxPostingsScanned, allowSet, stats)
		if truncated || err != nil {
			return truncated, err
		}
		for state.entryIdx < len(state.entries) && state.entries[state.entryIdx].ordinal < target {
			state.entryIdx++
		}
		if state.entryIdx < len(state.entries) && state.entries[state.entryIdx].ordinal == target && allowSet != nil && !allowSet.contains(target) {
			state.entryIdx++
		}
		for state != nil && !state.exhausted && state.decoded && state.entryIdx >= len(state.entries) {
			if err := state.advanceBlock(ctx, fieldCount); err != nil {
				return false, err
			}
		}
	}
	return false, nil
}

func advanceTextV2ORBlockMaxStatesPastTarget(ctx *textV2SearchContext, states []*textV2ANDBlockMaxTermState, fieldCount, maxPostingsScanned int, allowSet *textV2SearchOrdinalAllowSet, target uint64, stats *TextSearchStats) (bool, error) {
	for _, state := range states {
		if state == nil || state.exhausted || state.currentFirst() != target {
			continue
		}
		truncated, err := advanceTextV2BlockMaxStatePastCurrent(ctx, state, fieldCount, maxPostingsScanned, allowSet, stats)
		if truncated || err != nil {
			return truncated, err
		}
	}
	return false, nil
}

func scoreTextV2ANDBlockMaxCandidate(states []*textV2ANDBlockMaxTermState, ctx *textV2SearchContext, norm textV2SearchNormEntry) (float64, error) {
	if ctx.corpus.DocumentCount == 0 {
		return 0, errMalformedTextStorage("text-v2 corpus document count is zero with search candidates")
	}
	if len(norm.FieldLengths) != len(ctx.fieldNames) {
		return 0, errMalformedTextStorage("text-v2 norm field count %d want %d", len(norm.FieldLengths), len(ctx.fieldNames))
	}
	var score float64
	for _, state := range states {
		posting := state.entries[state.entryIdx].value
		idf := state.idf
		var combinedTF float64
		for fieldIdx := range ctx.fieldNames {
			fieldTF := float64(posting.fieldFrequency(fieldIdx))
			if fieldTF <= 0 {
				continue
			}
			statsValue := ctx.fieldStats[fieldIdx]
			if statsValue.DocumentCount == 0 || statsValue.TotalTokenCount == 0 {
				return 0, errMalformedTextStorage("missing text-v2 field accounting for %q", ctx.fieldNames[fieldIdx])
			}
			avgLength := float64(statsValue.TotalTokenCount) / float64(statsValue.DocumentCount)
			if avgLength <= 0 {
				return 0, errMalformedTextStorage("invalid average text-v2 field length for %q", ctx.fieldNames[fieldIdx])
			}
			normalizedTF := fieldTF / (1 - textSearchBM25B + textSearchBM25B*(float64(norm.FieldLengths[fieldIdx])/avgLength))
			combinedTF += ctx.fieldWeights[fieldIdx] * normalizedTF
		}
		if combinedTF > 0 {
			score += textV2BM25FSaturate(idf, combinedTF)
		}
	}
	return score, nil
}

func buildTextV2SearchCandidateForTopTerms(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, terms []string, ordinal, generation uint64, documentID []byte, score float64, maxPostingsScanned int, stats *TextSearchStats) (*textV2SearchCandidate, bool, error) {
	candidate := &textV2SearchCandidate{ordinal: ordinal, generation: generation, documentID: append([]byte(nil), documentID...), score: score}
	fieldCount := len(ctx.fieldNames)
	for _, term := range terms {
		remaining := textV2SearchRemainingPostingBudget(maxPostingsScanned, stats)
		posting, found, scanned, truncated, err := readTextV2PositionPostingAtRootCountedBounded(snap, catalog, ctx.postingBlocksRootName, term, ordinal, generation, fieldCount, remaining)
		if stats != nil && scanned > 0 {
			stats.TextPostingsScanned += uint64(scanned)
			stats.PostingsScanned = stats.TextPostingsScanned
		}
		if err != nil {
			return nil, false, err
		}
		if truncated {
			return nil, true, nil
		}
		if !found {
			return nil, false, errMalformedTextStorage("missing text-v2 scoring posting for final candidate ordinal %d generation %d term %q", ordinal, generation, term)
		}
		if err := candidate.addPostingValue(term, posting); err != nil {
			return nil, false, err
		}
	}
	return candidate, false, nil
}

func buildTextV2SearchCandidateForTopMatchingTerms(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, terms []string, ordinal, generation uint64, documentID []byte, score float64, maxPostingsScanned int, stats *TextSearchStats) (*textV2SearchCandidate, bool, error) {
	candidate := &textV2SearchCandidate{ordinal: ordinal, generation: generation, documentID: append([]byte(nil), documentID...), score: score}
	fieldCount := len(ctx.fieldNames)
	for _, term := range terms {
		remaining := textV2SearchRemainingPostingBudget(maxPostingsScanned, stats)
		posting, found, scanned, truncated, err := readTextV2PositionPostingAtRootCountedBounded(snap, catalog, ctx.postingBlocksRootName, term, ordinal, generation, fieldCount, remaining)
		if stats != nil && scanned > 0 {
			stats.TextPostingsScanned += uint64(scanned)
			stats.PostingsScanned = stats.TextPostingsScanned
		}
		if err != nil {
			return nil, false, err
		}
		if truncated {
			return nil, true, nil
		}
		if !found {
			continue
		}
		if err := candidate.addPostingValue(term, posting); err != nil {
			return nil, false, err
		}
	}
	if candidate.postingCount() == 0 {
		return nil, false, errMalformedTextStorage("missing text-v2 scoring postings for final OR candidate ordinal %d generation %d", ordinal, generation)
	}
	return candidate, false, nil
}

func textV2SearchRemainingPostingBudget(maxPostingsScanned int, stats *TextSearchStats) int {
	if maxPostingsScanned <= 0 {
		return -1
	}
	if stats == nil || stats.TextPostingsScanned == 0 {
		return maxPostingsScanned
	}
	if stats.TextPostingsScanned >= uint64(maxPostingsScanned) {
		return 0
	}
	return maxPostingsScanned - int(stats.TextPostingsScanned)
}

func admitOrdinalSetSlice(catalog *collectionCatalog, count int) error {
	if count <= 0 || catalog == nil || catalog.nativeText == nil {
		return nil
	}
	var sum nativeTextAdmissionSum
	sum.array(uint64(count), uint64(unsafe.Sizeof(uint64(0))))
	sum.add(1, uint64(unsafe.Sizeof(ordinalset.Set{}))+uint64(unsafe.Sizeof(textV2SearchOrdinalAllowSet{})))
	if count <= 64 {
		sum.array(uint64(count), uint64(unsafe.Sizeof(uint64(0))))
	}
	if sum.bad {
		return memtable.ErrCOWCapacity
	}
	return catalog.nativeText.admit(sum.total)
}

func admitOrdinalSetBuildSorted(catalog *collectionCatalog, count int, distinctContainers, distinctEpochs uint64, includeSlice bool) error {
	if count <= 64 || catalog == nil || catalog.nativeText == nil {
		return nil
	}
	const (
		perContainerBuildBytes = 2048 // container struct + 1 KiB lookup/array scratch + materialized copy
		perEpochBuildBytes     = 1024 // epoch header + B-tree tracking
	)
	var sum nativeTextAdmissionSum
	sum.array(distinctContainers, perContainerBuildBytes)
	sum.array(distinctEpochs, perEpochBuildBytes)
	if includeSlice {
		sum.array(uint64(count), uint64(unsafe.Sizeof(uint64(0))))
	}
	if sum.bad {
		return memtable.ErrCOWCapacity
	}
	return catalog.nativeText.admit(sum.total)
}

func newTextV2SearchCandidateOrdinalFilter(catalog *collectionCatalog, candidates map[uint64]*textV2SearchCandidate) (*textV2SearchOrdinalAllowSet, error) {
	if len(candidates) == 0 {
		return nil, nil
	}
	if err := admitOrdinalSetSlice(catalog, len(candidates)); err != nil {
		return nil, err
	}
	sorted := make([]uint64, 0, len(candidates))
	for ordinal := range candidates {
		sorted = append(sorted, ordinal)
	}
	slices.Sort(sorted)
	var distinctContainers, distinctEpochs uint64
	var lastContainer, lastEpoch uint64
	for i, ord := range sorted {
		cKey := ord >> 16
		eKey := ord >> 32
		if i == 0 || cKey != lastContainer {
			distinctContainers++
			lastContainer = cKey
		}
		if i == 0 || eKey != lastEpoch {
			distinctEpochs++
			lastEpoch = eKey
		}
	}
	if err := admitOrdinalSetBuildSorted(catalog, len(sorted), distinctContainers, distinctEpochs, false); err != nil {
		return nil, err
	}
	var b ordinalset.Builder
	for _, ord := range sorted {
		b.Add(ord)
	}
	set, err := b.Build()
	if err != nil {
		return nil, err
	}
	return &textV2SearchOrdinalAllowSet{
		set:   set,
		count: len(sorted),
	}, nil
}

func scanTextV2SearchPostingBlocksTerm(
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	ctx *textV2SearchContext,
	cache *textV2SearchBlockCache,
	term string,
	candidates map[uint64]*textV2SearchCandidate,
	allowNewCandidates bool,
	candidateLimit, maxPostingsScanned int,
	allowSet *textV2SearchOrdinalAllowSet,
	stats *TextSearchStats,
) (bool, error) {
	return scanTextV2SearchPostingBlocksTermWithCandidateFilter(snap, catalog, ctx, cache, term, candidates, allowNewCandidates, candidateLimit, maxPostingsScanned, allowSet, nil, stats)
}

func scanTextV2SearchPostingBlocksTermWithCandidateFilter(
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	ctx *textV2SearchContext,
	cache *textV2SearchBlockCache,
	term string,
	candidates map[uint64]*textV2SearchCandidate,
	allowNewCandidates bool,
	candidateLimit, maxPostingsScanned int,
	allowSet *textV2SearchOrdinalAllowSet,
	candidateFilter *textV2SearchOrdinalAllowSet,
	stats *TextSearchStats,
) (bool, error) {
	termStats := ctx.termStats[term]
	if termStats.DocumentFrequency == 0 {
		// M3/M7 retain historical posting blocks after updates/deletes. Term stats
		// are the live search contract, so a zero-df term cannot produce live
		// candidates and stale blocks must not consume candidate or posting budget.
		return false, nil
	}
	if termStats.PostingBlockCount == 0 {
		return false, errMalformedTextStorage("text-v2 term %q document frequency %d has no posting blocks", term, termStats.DocumentFrequency)
	}
	prefix := encodeTextV2PostingBlockTermPrefix(term)
	endKey := textSearchPrefixEnd(prefix)
	var hasCandidateBounds bool
	var candidateMin, candidateMax uint64
	var upperBounded bool
	if candidateFilter != nil {
		if lo, hi, ok := candidateFilter.minMax(); ok {
			hasCandidateBounds = true
			candidateMin = lo
			candidateMax = hi
			if candidateMax < math.MaxUint64 {
				candidateEnd := encodeTextV2PostingBlockKey(term, candidateMax+1, 0)
				if endKey == nil || bytes.Compare(candidateEnd, endKey) < 0 {
					endKey = candidateEnd
					upperBounded = true
				}
			}
		}
	}
	it, err := collectionIteratorAtCatalogRoot(snap, catalog, ctx.postingBlocksRootName, prefix, endKey, true)
	if err != nil {
		return false, err
	}
	if it == nil {
		return false, errMalformedTextStorage("text-v2 term %q has posting block count %d but missing posting root", term, termStats.PostingBlockCount)
	}
	defer func() { _ = it.Close() }()
	var scratch []uint32
	var scannerStorage textV2PostingBlockEntryScanner
	var blocksSeen uint64
	fieldCount := len(ctx.fieldNames)
	for it.Valid() {
		if err := ctx.reqErr(); err != nil {
			return false, err
		}
		keyBytes := it.UnsafeKey()
		if !bytes.HasPrefix(keyBytes, prefix) {
			break
		}
		if it.IsDeleted() {
			it.Next()
			continue
		}
		keyBlockStart, keyBlockID, err := decodeTextV2PostingBlockKeySuffixForPrefix(keyBytes, prefix)
		if err != nil {
			return false, err
		}
		valBytes := it.UnsafeValue()
		if candidateFilter != nil && hasCandidateBounds {
			hdrBlockStart, hdrBlockID, firstOrd, lastOrd, hdrFieldCount, checksumProtected, peekErr := peekTextV2PostingBlockHeader(valBytes)
			if peekErr == nil && checksumProtected && hdrBlockStart == keyBlockStart && hdrBlockID == keyBlockID && hdrFieldCount == fieldCount && !candidateFilter.intersects(firstOrd, lastOrd) {
				blocksSeen++
				stats.TextPostingBlocksSkipped++
				it.Next()
				continue
			}
		}
		scanner, err := initTextV2PostingBlockEntryScanner(&scannerStorage, valBytes, scratch)
		if err != nil {
			return false, err
		}
		if scanner.block.BlockStart != keyBlockStart || scanner.block.BlockID != keyBlockID {
			return false, errMalformedTextStorage("text-v2 posting block key/value identity mismatch")
		}
		if len(scanner.block.Summary.MaxFieldTermFrequencies) != fieldCount {
			return false, errMalformedTextStorage("text-v2 posting block field count %d want %d", len(scanner.block.Summary.MaxFieldTermFrequencies), fieldCount)
		}
		blocksSeen++
		if allowSet != nil && scanner.ChecksumVerified() && !allowSet.intersects(scanner.block.Summary.FirstOrdinal, scanner.block.Summary.LastOrdinal) {
			stats.TextPostingBlocksSkipped++
			stats.TextScalarPostingBlocksSkipped++
			scannerStorage = textV2PostingBlockEntryScanner{}
			valBytes = nil
			keyBytes = nil
			it.Next()
			continue
		}
		if candidateFilter != nil && scanner.ChecksumVerified() && !candidateFilter.intersects(scanner.block.Summary.FirstOrdinal, scanner.block.Summary.LastOrdinal) {
			stats.TextPostingBlocksSkipped++
			scannerStorage = textV2PostingBlockEntryScanner{}
			valBytes = nil
			keyBytes = nil
			it.Next()
			continue
		}
		stats.TextPostingBlocksVisited++
		var entry textV2PostingBlockEntry
		var scanIter uint32
		for scanner.remaining > 0 {
			if scanIter&0xff == 0 {
				if err := ctx.reqErr(); err != nil {
					return false, err
				}
			}
			scanIter++
			if maxPostingsScanned > 0 && stats.TextPostingsScanned >= uint64(maxPostingsScanned) {
				stats.Truncated = true
				stats.FailClosedReason = textSearchFailClosedPostingsLimit
				return true, nil
			}
			if !scanner.Next(&entry) {
				break
			}
			stats.TextPostingsScanned++
			if entry.Ordinal >= ctx.status.NextOrdinal || entry.Generation > ctx.status.RootGeneration {
				return false, errMalformedTextStorage("text-v2 posting entry outside status snapshot")
			}
			if !allowSet.contains(entry.Ordinal) {
				stats.TextScalarPostingsRejected++
				continue
			}
			if hasCandidateBounds && (entry.Ordinal < candidateMin || entry.Ordinal > candidateMax) {
				continue
			}
			candidate := candidates[entry.Ordinal]
			if candidate == nil && !allowNewCandidates {
				continue
			}
			current, err := textV2SearchPostingEntryCurrent(snap, catalog, ctx, cache, entry, stats)
			if err != nil {
				return false, err
			}
			if !current {
				continue
			}
			if candidate == nil {
				if candidateLimit > 0 && len(candidates) >= candidateLimit {
					stats.Truncated = true
					stats.FailClosedReason = textSearchFailClosedCandidateLimit
					return true, nil
				}
				candidate = &textV2SearchCandidate{ordinal: entry.Ordinal}
				candidates[entry.Ordinal] = candidate
			}
			if err := candidate.addPosting(term, entry, fieldCount); err != nil {
				return false, err
			}
		}
		if err := scanner.Err(); err != nil {
			return false, err
		}
		scratch = scanner.scratch
		scannerStorage = textV2PostingBlockEntryScanner{}
		valBytes = nil
		keyBytes = nil
		it.Next()
	}
	if err := it.Error(); err != nil {
		return false, err
	}
	if (!upperBounded && blocksSeen != termStats.PostingBlockCount) || (upperBounded && blocksSeen > termStats.PostingBlockCount) {
		return false, errMalformedTextStorage("text-v2 term %q posting block count %d does not match scanned blocks %d", term, termStats.PostingBlockCount, blocksSeen)
	}
	return false, nil
}

func textV2SearchPostingEntryCurrent(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, cache *textV2SearchBlockCache, entry textV2PostingBlockEntry, stats *TextSearchStats) (bool, error) {
	if cache == nil {
		return false, errMalformedTextStorage("text-v2 search cache is nil")
	}
	norm, ok, err := cache.normEntry(snap, catalog, ctx, entry.Ordinal, stats)
	if err != nil || !ok {
		return false, err
	}
	if norm.tombstoned() || norm.Generation != entry.Generation {
		return false, nil
	}
	return true, nil
}

func pruneTextV2SearchANDCandidates(candidates map[uint64]*textV2SearchCandidate, term string) {
	for ordinal, candidate := range candidates {
		if _, ok := candidate.postingForTerm(term); !ok {
			delete(candidates, ordinal)
		}
	}
}

func countTextV2CurrentPostings(candidate *textV2SearchCandidate, terms []string, generation uint64) int {
	count := 0
	for _, term := range terms {
		posting, ok := candidate.postingForTerm(term)
		if ok && posting.generation == generation {
			count++
		}
	}
	return count
}

func textV2SearchPostingValueFromEntry(entry textV2PostingBlockEntry, fieldCount int) (textV2SearchPostingValue, error) {
	value := textV2SearchPostingValue{generation: entry.Generation, termFrequency: entry.TermFrequency, fieldCount: fieldCount}
	if len(entry.FieldFrequencies) != fieldCount {
		return textV2SearchPostingValue{}, errMalformedTextStorage("text-v2 posting entry field count %d want %d", len(entry.FieldFrequencies), fieldCount)
	}
	if fieldCount <= len(value.inlineFields) {
		copy(value.inlineFields[:], entry.FieldFrequencies)
	} else {
		value.fields = append(value.fields, entry.FieldFrequencies...)
	}
	return value, nil
}

func textV2SearchTermIDF(term string, ctx *textV2SearchContext) (float64, error) {
	stats := ctx.termStats[term]
	if stats.DocumentFrequency == 0 || stats.DocumentFrequency > ctx.corpus.DocumentCount {
		return 0, errMalformedTextStorage("text-v2 term %q document frequency %d outside corpus %d", term, stats.DocumentFrequency, ctx.corpus.DocumentCount)
	}
	corpusDocuments := float64(ctx.corpus.DocumentCount)
	df := float64(stats.DocumentFrequency)
	return math.Log(1+(corpusDocuments-df+0.5)/(df+0.5)) * ctx.termWeight(term), nil
}

func textV2SearchBlockUpperBound(term string, summary textV2PostingBlockSummary, ctx *textV2SearchContext) (float64, error) {
	return textV2SearchBlockUpperBoundWithFieldLengthMinimums(term, summary, ctx, nil)
}

func textV2SearchTightBlockUpperBound(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, cache *textV2SearchBlockCache, allowSet *textV2SearchOrdinalAllowSet, term string, summary textV2PostingBlockSummary, stats *TextSearchStats) (float64, error) {
	idf, err := textV2SearchTermIDF(term, ctx)
	if err != nil {
		return 0, err
	}
	return textV2SearchTightBlockUpperBoundWithIDF(snap, catalog, ctx, cache, allowSet, idf, summary, stats)
}

func textV2SearchTightBlockUpperBoundWithIDF(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, cache *textV2SearchBlockCache, allowSet *textV2SearchOrdinalAllowSet, idf float64, summary textV2PostingBlockSummary, stats *TextSearchStats) (float64, error) {
	if allowSet == nil && summary.HasTightSummary && len(summary.MinFieldLengths) == len(ctx.fieldNames) {
		return textV2SearchBlockUpperBoundWithIDFAndFieldLengthMinimums(idf, summary, ctx, summary.MinFieldLengths)
	}
	if cache == nil {
		return 0, errMalformedTextStorage("text-v2 search cache is nil")
	}
	fieldCount := len(ctx.fieldNames)
	var inline [8]uint32
	mins := inline[:]
	if fieldCount > len(inline) {
		mins = make([]uint32, fieldCount)
	} else {
		mins = mins[:fieldCount]
	}
	hasLive, complete, err := cache.minFieldLengthsInAllowedRange(snap, catalog, ctx, allowSet, summary.FirstOrdinal, summary.LastOrdinal, mins, stats)
	if err != nil {
		return 0, err
	}
	if !complete {
		return textV2SearchBlockUpperBoundWithIDFAndFieldLengthMinimums(idf, summary, ctx, nil)
	}
	if !hasLive {
		return 0, nil
	}
	return textV2SearchBlockUpperBoundWithIDFAndFieldLengthMinimums(idf, summary, ctx, mins)
}

func textV2SearchBlockUpperBoundWithFieldLengthMinimums(term string, summary textV2PostingBlockSummary, ctx *textV2SearchContext, minFieldLengths []uint32) (float64, error) {
	idf, err := textV2SearchTermIDF(term, ctx)
	if err != nil {
		return 0, err
	}
	return textV2SearchBlockUpperBoundWithIDFAndFieldLengthMinimums(idf, summary, ctx, minFieldLengths)
}

func textV2SearchBlockUpperBoundWithIDFAndFieldLengthMinimums(idf float64, summary textV2PostingBlockSummary, ctx *textV2SearchContext, minFieldLengths []uint32) (float64, error) {
	if summary.UpperBoundKind != textV2PostingUpperBoundKindBM25FLaneMax {
		return 0, errMalformedTextStorage("text-v2 posting block unsupported upper-bound kind %d", summary.UpperBoundKind)
	}
	if len(summary.MaxFieldTermFrequencies) != len(ctx.fieldNames) {
		return 0, errMalformedTextStorage("text-v2 posting block upper-bound field count %d want %d", len(summary.MaxFieldTermFrequencies), len(ctx.fieldNames))
	}
	if minFieldLengths != nil && len(minFieldLengths) != len(ctx.fieldNames) {
		return 0, errMalformedTextStorage("text-v2 posting block upper-bound min field count %d want %d", len(minFieldLengths), len(ctx.fieldNames))
	}
	var combinedTFUpper float64
	for fieldIdx, maxTF := range summary.MaxFieldTermFrequencies {
		if maxTF == 0 {
			continue
		}
		statsValue := ctx.fieldStats[fieldIdx]
		if statsValue.DocumentCount == 0 || statsValue.TotalTokenCount == 0 {
			return 0, errMalformedTextStorage("missing text-v2 field accounting for %q", ctx.fieldNames[fieldIdx])
		}
		denominator := 1 - textSearchBM25B
		if minFieldLengths != nil {
			avgLength := float64(statsValue.TotalTokenCount) / float64(statsValue.DocumentCount)
			if avgLength <= 0 {
				return 0, errMalformedTextStorage("invalid average text-v2 field length for %q", ctx.fieldNames[fieldIdx])
			}
			denominator += textSearchBM25B * (float64(minFieldLengths[fieldIdx]) / avgLength)
		}
		if denominator <= 0 {
			return 0, errMalformedTextStorage("invalid BM25F normalization denominator")
		}
		combinedTFUpper += ctx.fieldWeights[fieldIdx] * (float64(maxTF) / denominator)
	}
	if combinedTFUpper <= 0 {
		return 0, nil
	}
	return textV2BM25FUpperBoundSaturate(idf, combinedTFUpper), nil
}

func textV2BM25FSaturate(idf, combinedTF float64) float64 {
	if combinedTF <= 0 || idf == 0 || math.IsNaN(combinedTF) || math.IsNaN(idf) {
		return 0
	}
	num := combinedTF * (textSearchBM25K1 + 1)
	den := combinedTF + textSearchBM25K1
	if math.IsInf(num, 1) || math.IsInf(den, 1) {
		return idf * (textSearchBM25K1 + 1)
	}
	return idf * (num / den)
}

func textV2BM25FUpperBoundSaturate(idf, combinedTF float64) float64 {
	if combinedTF <= 0 || idf == 0 || math.IsNaN(combinedTF) || math.IsNaN(idf) {
		return 0
	}
	num := combinedTF * (textSearchBM25K1 + 1)
	den := combinedTF + textSearchBM25K1
	if math.IsInf(num, 1) || math.IsInf(den, 1) {
		// Return +Inf when the bound calculation overflows so block-max pruning
		// never skips a finite document score that rounds above idf*(k1+1).
		return math.Inf(1)
	}
	return idf * (num / den)
}

func textV2SearchTightUpperBoundSkipsRange(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, cache *textV2SearchBlockCache, allowSet *textV2SearchOrdinalAllowSet, upperBound float64, first, last uint64, top *textV2SearchTopK) (bool, error) {
	return textV2SearchTightUpperBoundSkipsRangeWithMinDocID(snap, catalog, ctx, cache, allowSet, upperBound, first, last, nil, top)
}

func textV2SearchTightUpperBoundSkipsRangeWithMinDocID(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, cache *textV2SearchBlockCache, allowSet *textV2SearchOrdinalAllowSet, upperBound float64, first, last uint64, supersetMinDocID []byte, top *textV2SearchTopK) (bool, error) {
	worst, ok := top.worst()
	if !ok {
		return false, nil
	}
	if math.IsNaN(upperBound) || math.IsNaN(worst.score) {
		return false, nil
	}
	if upperBound < worst.score {
		return true, nil
	}
	if upperBound > worst.score {
		return false, nil
	}
	resolver := textV2TopCandidateResolver{
		snap:    snap,
		catalog: catalog,
		ctx:     ctx,
		cache:   cache,
	}
	if err := top.ensureWorstDocumentID(&resolver); err != nil {
		return false, err
	}
	worst, _ = top.worst()
	worstID := worst.identity()
	if allowSet == nil && len(supersetMinDocID) > 0 && (textV2SearchIdentity{inverse: supersetMinDocID}).compare(worstID) >= 0 {
		return true, nil
	}
	minDocID, hasLive, complete, err := cache.minDocumentIDInAllowedRange(snap, catalog, ctx, allowSet, first, last)
	if err != nil {
		return false, err
	}
	if !complete {
		return false, nil
	}
	if !hasLive {
		return true, nil
	}
	return minDocID.compare(worstID) >= 0, nil
}

func scoreTextV2SearchPostingValue(term string, posting textV2SearchPostingValue, ctx *textV2SearchContext, norm textV2SearchNormEntry) (float64, error) {
	if ctx.corpus.DocumentCount == 0 {
		return 0, errMalformedTextStorage("text-v2 corpus document count is zero with search candidates")
	}
	if len(norm.FieldLengths) != len(ctx.fieldNames) {
		return 0, errMalformedTextStorage("text-v2 norm field count %d want %d", len(norm.FieldLengths), len(ctx.fieldNames))
	}
	stats := ctx.termStats[term]
	if stats.DocumentFrequency == 0 || stats.DocumentFrequency > ctx.corpus.DocumentCount {
		return 0, errMalformedTextStorage("text-v2 term %q document frequency %d outside corpus %d", term, stats.DocumentFrequency, ctx.corpus.DocumentCount)
	}
	corpusDocuments := float64(ctx.corpus.DocumentCount)
	df := float64(stats.DocumentFrequency)
	idf := math.Log(1+(corpusDocuments-df+0.5)/(df+0.5)) * ctx.termWeight(term)
	var combinedTF float64
	for fieldIdx := range ctx.fieldNames {
		fieldTF := float64(posting.fieldFrequency(fieldIdx))
		if fieldTF <= 0 {
			continue
		}
		statsValue := ctx.fieldStats[fieldIdx]
		if statsValue.DocumentCount == 0 || statsValue.TotalTokenCount == 0 {
			return 0, errMalformedTextStorage("missing text-v2 field accounting for %q", ctx.fieldNames[fieldIdx])
		}
		avgLength := float64(statsValue.TotalTokenCount) / float64(statsValue.DocumentCount)
		if avgLength <= 0 {
			return 0, errMalformedTextStorage("invalid average text-v2 field length for %q", ctx.fieldNames[fieldIdx])
		}
		normalizedTF := fieldTF / (1 - textSearchBM25B + textSearchBM25B*(float64(norm.FieldLengths[fieldIdx])/avgLength))
		combinedTF += ctx.fieldWeights[fieldIdx] * normalizedTF
	}
	if combinedTF <= 0 {
		return 0, nil
	}
	return textV2BM25FSaturate(idf, combinedTF), nil
}

func scoreTextV2SearchCandidate(candidate *textV2SearchCandidate, terms []string, ctx *textV2SearchContext, norm textV2SearchNormEntry) (float64, error) {
	if ctx.corpus.DocumentCount == 0 {
		return 0, errMalformedTextStorage("text-v2 corpus document count is zero with search candidates")
	}
	if len(norm.FieldLengths) != len(ctx.fieldNames) {
		return 0, errMalformedTextStorage("text-v2 norm field count %d want %d", len(norm.FieldLengths), len(ctx.fieldNames))
	}
	corpusDocuments := float64(ctx.corpus.DocumentCount)
	var score float64
	for _, term := range terms {
		posting, ok := candidate.postingForTerm(term)
		if !ok || posting.generation != norm.Generation {
			continue
		}
		stats := ctx.termStats[term]
		if stats.DocumentFrequency == 0 || stats.DocumentFrequency > ctx.corpus.DocumentCount {
			return 0, errMalformedTextStorage("text-v2 term %q document frequency %d outside corpus %d", term, stats.DocumentFrequency, ctx.corpus.DocumentCount)
		}
		df := float64(stats.DocumentFrequency)
		idf := math.Log(1+(corpusDocuments-df+0.5)/(df+0.5)) * ctx.termWeight(term)
		var combinedTF float64
		for fieldIdx := range ctx.fieldNames {
			fieldTF := float64(posting.fieldFrequency(fieldIdx))
			if fieldTF <= 0 {
				continue
			}
			statsValue := ctx.fieldStats[fieldIdx]
			if statsValue.DocumentCount == 0 || statsValue.TotalTokenCount == 0 {
				return 0, errMalformedTextStorage("missing text-v2 field accounting for %q", ctx.fieldNames[fieldIdx])
			}
			avgLength := float64(statsValue.TotalTokenCount) / float64(statsValue.DocumentCount)
			if avgLength <= 0 {
				return 0, errMalformedTextStorage("invalid average text-v2 field length for %q", ctx.fieldNames[fieldIdx])
			}
			normalizedTF := fieldTF / (1 - textSearchBM25B + textSearchBM25B*(float64(norm.FieldLengths[fieldIdx])/avgLength))
			combinedTF += ctx.fieldWeights[fieldIdx] * normalizedTF
		}
		if combinedTF > 0 {
			score += textV2BM25FSaturate(idf, combinedTF)
		}
	}
	return score, nil
}

func populateTextV2SearchResultMatchesFromCandidate(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, idx TextIndexDefinition, candidate *textV2SearchCandidate, resultMode textSearchResultMode, result *TextSearchResult, stats *TextSearchStats) error {
	if resultMode == textSearchResultScoreOnly || candidate == nil || result == nil {
		return nil
	}
	includeLegacy := resultMode == textSearchResultFull
	matchedTerms, matchedFields, matches := textV2SearchCandidateMatchDetails(candidate, ctx, candidate.generation, includeLegacy)
	if resultMode == textSearchResultFull && idx.StorePositions {
		for postingIdx := 0; postingIdx < candidate.postingCount(); postingIdx++ {
			entry := candidate.postingAt(postingIdx)
			if entry.value.generation != candidate.generation {
				continue
			}
			if err := validateTextV2PositionPostingAtSnapshot(snap, catalog, ctx, idx, candidate.ordinal, candidate.generation, entry.term, entry.value); err != nil {
				return err
			}
		}
	}
	result.MatchedTerms = matchedTerms
	result.MatchedFields = matchedFields
	result.TextMatches = matches
	if stats != nil {
		stats.TextMatchDetailsBuilt++
	}
	return nil
}

func populateTextV2SearchResultMatchesFromTopCandidate(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, idx TextIndexDefinition, candidate textV2SearchTopCandidate, resultMode textSearchResultMode, result *TextSearchResult, stats *TextSearchStats) error {
	if resultMode == textSearchResultScoreOnly || result == nil {
		return nil
	}
	if !candidate.hasPosting || candidate.posting.generation != candidate.generation {
		return errMalformedTextStorage("text-v2 top candidate missing detail posting for ordinal %d", candidate.ordinal)
	}
	includeLegacy := resultMode == textSearchResultFull
	matchedTerms, matchedFields, matches := textV2SearchPostingMatchDetails(candidate.term, candidate.posting, ctx, includeLegacy)
	if resultMode == textSearchResultFull && idx.StorePositions {
		if err := validateTextV2PositionPostingAtSnapshot(snap, catalog, ctx, idx, candidate.ordinal, candidate.generation, candidate.term, candidate.posting); err != nil {
			return err
		}
	}
	result.MatchedTerms = matchedTerms
	result.MatchedFields = matchedFields
	result.TextMatches = matches
	if stats != nil {
		stats.TextMatchDetailsBuilt++
	}
	return nil
}

func textV2SearchCandidateMatchDetails(candidate *textV2SearchCandidate, ctx *textV2SearchContext, generation uint64, includeLegacyLists bool) ([]string, []string, []TextSearchMatch) {
	var inline [8]textSearchMatchPair
	pairs := inline[:0]
	if candidate == nil || ctx == nil {
		return nil, nil, nil
	}
	for postingIdx := 0; postingIdx < candidate.postingCount(); postingIdx++ {
		entry := candidate.postingAt(postingIdx)
		if entry.value.generation != generation {
			continue
		}
		pairs = appendTextV2PostingMatchPairs(pairs, entry.term, entry.value, ctx)
	}
	return textSearchMatchDetailsFromPairs(pairs, includeLegacyLists)
}

func textV2SearchPostingMatchDetails(term string, posting textV2SearchPostingValue, ctx *textV2SearchContext, includeLegacyLists bool) ([]string, []string, []TextSearchMatch) {
	var inline [8]textSearchMatchPair
	pairs := appendTextV2PostingMatchPairs(inline[:0], term, posting, ctx)
	return textSearchMatchDetailsFromPairs(pairs, includeLegacyLists)
}

func appendTextV2PostingMatchPairs(pairs []textSearchMatchPair, term string, posting textV2SearchPostingValue, ctx *textV2SearchContext) []textSearchMatchPair {
	if ctx == nil {
		return pairs
	}
	for fieldIdx, field := range ctx.fieldNames {
		if posting.fieldFrequency(fieldIdx) == 0 {
			continue
		}
		pairs = appendTextSearchMatchPair(pairs, textSearchMatchPair{field: field, term: term})
	}
	return pairs
}

func validateTextV2PositionPostingAtSnapshot(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, idx TextIndexDefinition, ordinal, generation uint64, term string, posting textV2SearchPostingValue) error {
	if ctx == nil {
		return errMalformedTextStorage("text-v2 position validation missing search context")
	}
	raw, found, err := collectionGetAppendAtCatalogRoot(snap, catalog, ctx.positionsRootName, encodeTextV2PositionKey(ordinal, term), nil)
	if err != nil {
		return err
	}
	if !found {
		return errMalformedTextStorage("missing text-v2 position entry for ordinal %d term %q", ordinal, term)
	}
	value, err := decodeTextV2PositionValueForTerm(raw, term)
	if err != nil {
		return err
	}
	if value.Ordinal != ordinal || value.Generation != generation || value.Term != term {
		return errMalformedTextStorage("text-v2 position key/value identity mismatch for ordinal %d term %q", ordinal, term)
	}
	return validateTextV2PositionValueMatchesPosting(value, idx, posting)
}

// Entries are validated as strictly increasing before selection. Borrow the
// immutable block-local ordinal range once, then merge it with decoded entries
// instead of repeating a hash lookup for every source record. Selection never
// skips parsing or validation, including records absent from the allow-set.
type textV2SearchBlockSelection struct {
	allowSet *textV2SearchOrdinalAllowSet
	all      bool
}

// The count is already checked for int conversion by the decoder. Bound its
// retained arrays by selected ordinals in THIS block, not the global filter.
func newTextV2SearchBlockSelection(allowed *textV2SearchOrdinalAllowSet, start uint64, size uint32, count uint64) (textV2SearchBlockSelection, int) {
	if allowed == nil || allowed.all {
		return textV2SearchBlockSelection{all: true}, int(count)
	}
	last := start + uint64(size) - 1
	if last < start {
		last = math.MaxUint64
	}
	inBlock := allowed.rangeCount(start, last)
	return textV2SearchBlockSelection{allowSet: allowed}, int(min(count, inBlock))
}

func (s *textV2SearchBlockSelection) keep(ordinal uint64) bool {
	if s.all {
		return true
	}
	return s.allowSet.contains(ordinal)
}

func decodeTextV2SearchNormBlock(raw []byte) (textV2SearchNormBlock, error) {
	return decodeTextV2SearchNormBlockSelected(raw, nil)
}

// Selection changes retained decoded storage, never structural validation.
// Retained descriptors and field lengths own their arrays; raw is needed only
// for this synchronous decode. Docmap decoding below has a different lifetime.
func decodeTextV2SearchNormBlockSelected(raw []byte, allowed *textV2SearchOrdinalAllowSet) (textV2SearchNormBlock, error) {
	return decodeTextV2SearchNormBlockSelectedInto(textV2SearchNormBlock{}, raw, allowed)
}

func decodeTextV2SearchNormBlockSelectedInto(reuse textV2SearchNormBlock, raw []byte, allowed *textV2SearchOrdinalAllowSet) (textV2SearchNormBlock, error) {
	cur, err := textV2ValueCursor(raw, textV2NormBlockValueVersion, "norm block")
	if err != nil {
		return textV2SearchNormBlock{}, err
	}
	blockStart, err := cur.readUvarint()
	if err != nil {
		return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm block start: %v", err)
	}
	blockSizeRaw, err := cur.readUvarint()
	if err != nil {
		return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm block size: %v", err)
	}
	fieldCountRaw, err := cur.readUvarint()
	if err != nil {
		return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm field count: %v", err)
	}
	entryCount, err := cur.readUvarint()
	if err != nil {
		return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm entry count: %v", err)
	}
	if entryCount > uint64(cur.remaining()+1) {
		return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm entry count too large")
	}
	blockSize := checkedTextUint32(blockSizeRaw)
	fieldCount := checkedTextUint32(fieldCountRaw)
	if err := validateTextV2BlockHeader(blockStart, blockSizeRaw, blockSize, "norm"); err != nil {
		return textV2SearchNormBlock{}, err
	}
	if uint64(fieldCount) != fieldCountRaw || fieldCount == 0 {
		return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm field count invalid")
	}
	if entryCount > 0 && fieldCountRaw > 0 && entryCount > uint64(cur.remaining())/fieldCountRaw {
		return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm field count exceeds remaining payload")
	}
	if entryCount > uint64(int(^uint(0)>>1)) || entryCount*fieldCountRaw > uint64(int(^uint(0)>>1)) {
		return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm block too large")
	}
	selection, retained := newTextV2SearchBlockSelection(allowed, blockStart, blockSize, entryCount)
	entries := reuse.Entries[:0]
	if cap(entries) < retained {
		entries = make([]textV2SearchNormEntry, 0, retained)
	}
	needLengths := retained * int(fieldCountRaw)
	fieldLengths := reuse.FieldLengths[:0]
	if cap(fieldLengths) < needLengths {
		fieldLengths = make([]uint32, 0, needLengths)
	}
	block := textV2SearchNormBlock{
		BlockStart:   blockStart,
		BlockSize:    blockSize,
		FieldCount:   fieldCount,
		Entries:      entries,
		FieldLengths: fieldLengths,
	}
	var prev uint64
	for i := uint64(0); i < entryCount; i++ {
		ordinal, err := cur.readUvarint()
		if err != nil {
			return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm entry[%d] ordinal: %v", i, err)
		}
		generation, err := cur.readUvarint()
		if err != nil {
			return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm entry[%d] generation: %v", i, err)
		}
		if cur.remaining() == 0 {
			return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm entry[%d] missing flags", i)
		}
		flags := cur.buf[cur.pos]
		cur.pos++
		if err := validateTextV2BlockEntry(blockStart, blockSize, ordinal, generation, flags, prev, i, "norm"); err != nil {
			return textV2SearchNormBlock{}, err
		}
		fieldOffset := len(block.FieldLengths)
		keep := selection.keep(ordinal)
		for j := uint32(0); j < fieldCount; j++ {
			length, err := cur.readUvarint()
			if err != nil {
				return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm entry[%d] field[%d] length: %v", i, j, err)
			}
			if uint64(checkedTextUint32(length)) != length {
				return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm entry[%d] field[%d] length overflows uint32", i, j)
			}
			if keep {
				block.FieldLengths = append(block.FieldLengths, uint32(length))
			}
		}
		if keep {
			block.Entries = append(block.Entries, textV2SearchNormEntry{Ordinal: ordinal, Generation: generation, Flags: flags, FieldLengths: block.FieldLengths[fieldOffset : fieldOffset+int(fieldCount)]})
		}
		prev = ordinal
	}
	if cur.remaining() != 0 {
		return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm trailing bytes")
	}
	return block, nil
}

func decodeTextV2SearchNormBlockFlatInto(reuse textV2SearchNormBlock, raw []byte, expectedFieldCount uint32, allowed *textV2SearchOrdinalAllowSet) (textV2SearchNormBlock, error) {
	cur, err := textV2ValueCursor(raw, textV2NormBlockValueVersion, "norm block")
	if err != nil {
		return textV2SearchNormBlock{}, err
	}
	blockStart, err := cur.readUvarint()
	if err != nil {
		return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm block start: %v", err)
	}
	blockSizeRaw, err := cur.readUvarint()
	if err != nil {
		return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm block size: %v", err)
	}
	fieldCountRaw, err := cur.readUvarint()
	if err != nil {
		return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm field count: %v", err)
	}
	entryCount, err := cur.readUvarint()
	if err != nil {
		return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm entry count: %v", err)
	}
	if entryCount > uint64(cur.remaining()+1) {
		return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm entry count too large")
	}
	blockSize := checkedTextUint32(blockSizeRaw)
	fieldCount := checkedTextUint32(fieldCountRaw)
	if err := validateTextV2BlockHeader(blockStart, blockSizeRaw, blockSize, "norm"); err != nil {
		return textV2SearchNormBlock{}, err
	}
	if uint64(fieldCount) != fieldCountRaw || fieldCount == 0 {
		return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm field count invalid")
	}
	if blockSize != textV2DefaultNormBlockSize {
		return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm block size %d want %d", blockSize, textV2DefaultNormBlockSize)
	}
	if expectedFieldCount > 0 && fieldCount != expectedFieldCount {
		return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm field count %d want %d", fieldCount, expectedFieldCount)
	}
	if fieldCount > textV2PostingBlockMaxFieldCount || uint64(blockSize) > uint64(int(^uint(0)>>1))/uint64(fieldCount) {
		return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm block too large")
	}
	if entryCount > 0 && fieldCountRaw > 0 && entryCount > uint64(cur.remaining())/fieldCountRaw {
		return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm field count exceeds remaining payload")
	}
	if entryCount > uint64(int(^uint(0)>>1)) || entryCount*fieldCountRaw > uint64(int(^uint(0)>>1)) {
		return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm block too large")
	}
	selection, _ := newTextV2SearchBlockSelection(allowed, blockStart, blockSize, entryCount)
	flat := reuse.flat
	if flat == nil {
		flat = &textV2SearchFlatNormBlock{}
	}
	needLengths := int(blockSize) * int(fieldCountRaw)
	flat.blockStart = blockStart
	flat.blockSize = blockSize
	flat.fieldCount = fieldCount
	flat.present = [2]uint64{}
	if flat.len32 != nil {
		if cap(flat.len32) < needLengths {
			flat.len32 = make([]uint32, needLengths)
		} else {
			flat.len32 = flat.len32[:needLengths]
		}
	} else {
		if cap(flat.len16) < needLengths {
			flat.len16 = make([]uint16, needLengths)
		} else {
			flat.len16 = flat.len16[:needLengths]
		}
	}
	promoteLen32 := func(curBase, curField int) {
		if flat.len32 != nil {
			return
		}
		buf := make([]uint32, needLengths)
		for wordIdx, word := range flat.present {
			for word != 0 {
				bit := bits.TrailingZeros64(word)
				word &= word - 1
				s := wordIdx*64 + bit
				base := s * int(fieldCount)
				for j := 0; j < int(fieldCount); j++ {
					buf[base+j] = uint32(flat.len16[base+j])
				}
			}
		}
		// Copy already-decoded fields of the current entry before it is marked present.
		for j := 0; j < curField; j++ {
			buf[curBase+j] = uint32(flat.len16[curBase+j])
		}
		flat.len32 = buf
		flat.len16 = nil
	}

	var prev uint64
	fc := int(fieldCount)
	for i := uint64(0); i < entryCount; i++ {
		ordinal, err := cur.readUvarint()
		if err != nil {
			return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm entry[%d] ordinal: %v", i, err)
		}
		generation, err := cur.readUvarint()
		if err != nil {
			return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm entry[%d] generation: %v", i, err)
		}
		if cur.remaining() == 0 {
			return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm entry[%d] missing flags", i)
		}
		flags := cur.buf[cur.pos]
		cur.pos++
		if err := validateTextV2BlockEntry(blockStart, blockSize, ordinal, generation, flags, prev, i, "norm"); err != nil {
			return textV2SearchNormBlock{}, err
		}
		keep := selection.keep(ordinal)
		if keep {
			slot := ordinal - blockStart
			flat.gen[slot] = generation
			flat.flags[slot] = flags
			base := int(slot) * fc
			for j := 0; j < fc; j++ {
				length, err := cur.readUvarint()
				if err != nil {
					return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm entry[%d] field[%d] length: %v", i, j, err)
				}
				if uint64(checkedTextUint32(length)) != length {
					return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm entry[%d] field[%d] length overflows uint32", i, j)
				}
				if flat.len32 != nil {
					flat.len32[base+j] = uint32(length)
				} else if length <= math.MaxUint16 {
					flat.len16[base+j] = uint16(length)
				} else {
					promoteLen32(base, j)
					flat.len32[base+j] = uint32(length)
				}
			}
			// Mark present after promoting/populating lengths for this slot.
			flat.present[slot>>6] |= uint64(1) << (slot & 63)
		} else {
			for j := 0; j < fc; j++ {
				length, err := cur.readUvarint()
				if err != nil {
					return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm entry[%d] field[%d] length: %v", i, j, err)
				}
				if uint64(checkedTextUint32(length)) != length {
					return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm entry[%d] field[%d] length overflows uint32", i, j)
				}
			}
		}
		prev = ordinal
	}
	if cur.remaining() != 0 {
		return textV2SearchNormBlock{}, errMalformedTextStorage("text-v2 norm trailing bytes")
	}
	return textV2SearchNormBlock{
		BlockStart: blockStart,
		BlockSize:  blockSize,
		FieldCount: fieldCount,
		flat:       flat,
	}, nil
}

func (b textV2SearchNormBlock) find(ordinal uint64) (textV2SearchNormEntry, bool) {
	if f := b.flat; f != nil {
		if ordinal < f.blockStart {
			return textV2SearchNormEntry{}, false
		}
		slot := ordinal - f.blockStart
		if slot >= uint64(f.blockSize) {
			return textV2SearchNormEntry{}, false
		}
		if f.present[slot>>6]&(uint64(1)<<(slot&63)) == 0 {
			return textV2SearchNormEntry{}, false
		}
		return textV2SearchNormEntry{
			Ordinal:      ordinal,
			Generation:   f.generationAt(slot),
			Flags:        f.flags[slot],
			FieldLengths: f.lengthsAt(slot),
		}, true
	}
	i := sort.Search(len(b.Entries), func(i int) bool { return b.Entries[i].Ordinal >= ordinal })
	if i < len(b.Entries) && b.Entries[i].Ordinal == ordinal {
		return b.Entries[i], true
	}
	return textV2SearchNormEntry{}, false
}

func decodeTextV2SearchDocMapBlock(raw []byte) (textV2SearchDocMapBlock, error) {
	return decodeTextV2SearchDocMapBlockSelected(raw, nil)
}

func decodeTextV2SearchDocMapBlockSelected(raw []byte, allowed *textV2SearchOrdinalAllowSet) (textV2SearchDocMapBlock, error) {
	return decodeTextV2SearchDocMapBlockSelectedInto(textV2SearchDocMapBlock{}, raw, allowed)
}

func decodeTextV2SearchDocMapBlockSelectedInto(reuse textV2SearchDocMapBlock, raw []byte, allowed *textV2SearchOrdinalAllowSet) (textV2SearchDocMapBlock, error) {
	cur, err := textV2ValueCursor(raw, textV2DocMapValueVersion, "docmap block")
	if err != nil {
		return textV2SearchDocMapBlock{}, err
	}
	blockStart, err := cur.readUvarint()
	if err != nil {
		return textV2SearchDocMapBlock{}, errMalformedTextStorage("text-v2 docmap block start: %v", err)
	}
	blockSizeRaw, err := cur.readUvarint()
	if err != nil {
		return textV2SearchDocMapBlock{}, errMalformedTextStorage("text-v2 docmap block size: %v", err)
	}
	entryCount, err := cur.readUvarint()
	if err != nil {
		return textV2SearchDocMapBlock{}, errMalformedTextStorage("text-v2 docmap entry count: %v", err)
	}
	if entryCount > uint64(cur.remaining()+1) {
		return textV2SearchDocMapBlock{}, errMalformedTextStorage("text-v2 docmap entry count too large")
	}
	blockSize := checkedTextUint32(blockSizeRaw)
	if err := validateTextV2BlockHeader(blockStart, blockSizeRaw, blockSize, "docmap"); err != nil {
		return textV2SearchDocMapBlock{}, err
	}
	if entryCount > uint64(int(^uint(0)>>1)) {
		return textV2SearchDocMapBlock{}, errMalformedTextStorage("text-v2 docmap block too large")
	}
	selection, retained := newTextV2SearchBlockSelection(allowed, blockStart, blockSize, entryCount)
	entries := reuse.Entries[:0]
	if cap(entries) < retained {
		entries = make([]textV2SearchDocMapEntry, 0, retained)
	}
	idArena := reuse.idArena[:0]
	if retained > 0 && cap(idArena) < len(raw) {
		idArena = make([]byte, 0, len(raw))
	}
	block := textV2SearchDocMapBlock{BlockStart: blockStart, BlockSize: blockSize, Entries: entries, idArena: idArena}
	var prev uint64
	for i := uint64(0); i < entryCount; i++ {
		ordinal, err := cur.readUvarint()
		if err != nil {
			return textV2SearchDocMapBlock{}, errMalformedTextStorage("text-v2 docmap entry[%d] ordinal: %v", i, err)
		}
		generation, err := cur.readUvarint()
		if err != nil {
			return textV2SearchDocMapBlock{}, errMalformedTextStorage("text-v2 docmap entry[%d] generation: %v", i, err)
		}
		if cur.remaining() == 0 {
			return textV2SearchDocMapBlock{}, errMalformedTextStorage("text-v2 docmap entry[%d] missing flags", i)
		}
		flags := cur.buf[cur.pos]
		cur.pos++
		documentID, err := cur.readBytes()
		if err != nil {
			return textV2SearchDocMapBlock{}, errMalformedTextStorage("text-v2 docmap entry[%d] document id: %v", i, err)
		}
		if err := validateTextV2BlockEntry(blockStart, blockSize, ordinal, generation, flags, prev, i, "docmap"); err != nil {
			return textV2SearchDocMapBlock{}, err
		}
		if len(documentID) == 0 {
			return textV2SearchDocMapBlock{}, errMalformedTextStorage("text-v2 docmap entry[%d] missing document id", i)
		}
		if selection.keep(ordinal) {
			idStart := len(block.idArena)
			block.idArena = append(block.idArena, documentID...)
			ownedID := block.idArena[idStart:len(block.idArena):len(block.idArena)]
			block.Entries = append(block.Entries, textV2SearchDocMapEntry{Ordinal: ordinal, Generation: generation, Flags: flags, DocumentID: ownedID})
		}
		prev = ordinal
	}
	if cur.remaining() != 0 {
		return textV2SearchDocMapBlock{}, errMalformedTextStorage("text-v2 docmap trailing bytes")
	}
	return block, nil
}

func (b textV2SearchDocMapBlock) find(ordinal uint64) (textV2SearchDocMapEntry, bool) {
	i := sort.Search(len(b.Entries), func(i int) bool { return b.Entries[i].Ordinal >= ordinal })
	if i < len(b.Entries) && b.Entries[i].Ordinal == ordinal {
		return b.Entries[i], true
	}
	return textV2SearchDocMapEntry{}, false
}

func (cache *textV2SearchBlockCache) normBlockAtOptional(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, blockStart uint64, stats *TextSearchStats) (textV2SearchNormBlock, bool, error) {
	if blockStart == 0 {
		return textV2SearchNormBlock{}, false, errMalformedTextStorage("text-v2 invalid norm block start")
	}
	if cache.lastNormBlockStart == blockStart {
		return cache.lastNormBlock, true, nil
	}
	directMapped := cache.maxNormBlocks == textV2SearchMaxNormBlocks
	var directSlotIdx uint64
	var directReuse textV2SearchNormBlock
	if directMapped {
		directSlotIdx = ((blockStart - 1) / uint64(textV2DefaultNormBlockSize)) & (textV2SearchMaxNormBlocks - 1)
		if cache.flatNormSlots != nil {
			if slot := cache.flatNormSlots[directSlotIdx]; slot != nil && slot.blockStart == blockStart {
				block := textV2SearchNormBlock{
					BlockStart: slot.blockStart,
					BlockSize:  slot.blockSize,
					FieldCount: slot.fieldCount,
					flat:       slot,
				}
				cache.lastNormBlockStart = blockStart
				cache.lastNormBlock = block
				return block, true, nil
			} else if slot != nil {
				if cache.lastNormBlockStart == slot.blockStart {
					cache.lastNormBlockStart = 0
					cache.lastNormBlock = textV2SearchNormBlock{}
				}
				directReuse = textV2SearchNormBlock{flat: slot}
			}
		}
	} else {
		if cache.normBlocks == nil {
			cache.normBlocks = make(map[uint64]textV2SearchNormBlock)
		}
		block, ok := cache.normBlocks[blockStart]
		if ok {
			cache.lastNormBlockStart = blockStart
			cache.lastNormBlock = block
			return block, true, nil
		}
		// Evict before decoding on cache miss so at most maxNorm live blocks
		// ever coexist (maxNorm-1 cached + 1 in-flight decode).
		maxNorm := cache.effectiveMaxNormBlocks()
		if maxNorm > 0 && len(cache.normBlocks) >= maxNorm {
			var oldest uint64
			hasOldest := false
			for k := range cache.normBlocks {
				if !hasOldest || k < oldest {
					oldest = k
					hasOldest = true
				}
			}
			if hasOldest {
				evicted := cache.normBlocks[oldest]
				delete(cache.normBlocks, oldest)
				if cache.lastNormBlockStart == oldest {
					cache.lastNormBlockStart = 0
					cache.lastNormBlock = textV2SearchNormBlock{}
				}
				cache.recycleNormBlock(evicted)
			}
		}
	}
	var blockKeyBuf [10]byte
	blockKeyBuf[0] = textV2KeyVersion
	blockKeyBuf[1] = textV2KeyKindBlock
	binary.BigEndian.PutUint64(blockKeyBuf[2:], blockStart)
	useFlat := directMapped || cache.maxNormBlocks > 0 || cache.maxBlocks > 0 || (catalog != nil && catalog.nativeText != nil && catalog.nativeText.servingStreaming)
	var decoded textV2SearchNormBlock
	if catalog != nil && catalog.nativeText != nil {
		var found bool
		var err error
		reuse := directReuse
		if !directMapped {
			reuse = cache.borrowNormBlock()
		}
		var beforeAlloc func() (textV2SearchNormBlock, error)
		if useFlat && reuse.flat == nil && catalog.nativeText.servingStreaming {
			beforeAlloc = func() (textV2SearchNormBlock, error) {
				err := catalog.nativeText.admitNormBlockSlot()
				if err == nil {
					return textV2SearchNormBlock{}, nil
				}
				if errors.Is(err, memtable.ErrCOWCapacity) {
					if directMapped && cache.flatNormSlots != nil {
						for vi, victim := range cache.flatNormSlots {
							if victim != nil {
								delete(cache.normBlockMins, victim.blockStart)
								if cache.lastNormBlockStart == victim.blockStart {
									cache.lastNormBlockStart = 0
									cache.lastNormBlock = textV2SearchNormBlock{}
								}
								cache.flatNormSlots[vi] = nil
								return textV2SearchNormBlock{flat: victim}, nil
							}
						}
					} else if !directMapped && len(cache.normBlocks) > 0 {
						for k, victim := range cache.normBlocks {
							delete(cache.normBlocks, k)
							delete(cache.normBlockMins, k)
							if cache.lastNormBlockStart == k {
								cache.lastNormBlockStart = 0
								cache.lastNormBlock = textV2SearchNormBlock{}
							}
							if victim.flat != nil {
								return textV2SearchNormBlock{flat: victim.flat}, nil
							}
						}
					}
				}
				return textV2SearchNormBlock{}, err
			}
		}
		if useFlat {
			decoded, found, err = catalog.nativeText.normBlockFlatSelectedInto(reuse, ctx.normBlocksRootName, blockKeyBuf[:], uint32(len(ctx.fieldNames)), cache.allowed, beforeAlloc)
		} else {
			decoded, found, err = catalog.nativeText.normBlockSelectedInto(reuse, ctx.normBlocksRootName, blockKeyBuf[:], cache.allowed)
		}
		// A codec error follows a successful lookup; lookup/admission errors
		// precede this counter, exactly as on the owned fetch path.
		if stats != nil && (err == nil || found) {
			stats.TextNormLookups++
		}
		if err != nil {
			if directMapped && reuse.flat != nil {
				reuse.flat.blockStart = 0
				reuse.flat.present = [2]uint64{}
			} else if !directMapped {
				cache.recycleNormBlock(reuse)
			}
			return textV2SearchNormBlock{}, false, err
		}
		if !found {
			if directMapped && reuse.flat != nil {
				reuse.flat.blockStart = 0
				reuse.flat.present = [2]uint64{}
			} else if !directMapped {
				cache.recycleNormBlock(reuse)
			}
			return textV2SearchNormBlock{}, false, nil
		}
	} else {
		if !cache.normReaderInit {
			cache.normReaderInit = true
			if snap != nil && catalog != nil && len(catalog.overlayRootIDs(ctx.normBlocksRootName)) == 0 {
				if rootID := catalog.rootID(ctx.normBlocksRootName); rootID != 0 {
					if r, rErr := snap.NativeReaderAtRoot(rootID); rErr == nil {
						cache.normReader = &r
					}
				}
			}
		}
		var raw []byte
		var found bool
		var err error
		if cache.normReader != nil {
			raw, err = cache.normReader.GetAppend(blockKeyBuf[:], cache.normRawScratch[:0])
			if errors.Is(err, tree.ErrKeyNotFound) {
				err = nil
				found = false
				raw = cache.normRawScratch[:0]
			} else if err == nil {
				found = true
			}
		} else {
			raw, found, err = collectionGetAppendAtCatalogRoot(snap, catalog, ctx.normBlocksRootName, blockKeyBuf[:], cache.normRawScratch[:0])
		}
		cache.normRawScratch = raw
		if err != nil {
			return textV2SearchNormBlock{}, false, err
		}
		if stats != nil {
			stats.TextNormLookups++
		}
		if !found {
			return textV2SearchNormBlock{}, false, nil
		}
		reuse := directReuse
		if !directMapped {
			reuse = cache.borrowNormBlock()
		}
		if useFlat {
			decoded, err = decodeTextV2SearchNormBlockFlatInto(reuse, raw, uint32(len(ctx.fieldNames)), cache.allowed)
		} else {
			decoded, err = decodeTextV2SearchNormBlockSelectedInto(reuse, raw, cache.allowed)
		}
		if err != nil {
			if directMapped && reuse.flat != nil {
				reuse.flat.blockStart = 0
				reuse.flat.present = [2]uint64{}
			} else if !directMapped {
				cache.recycleNormBlock(reuse)
			}
			return textV2SearchNormBlock{}, false, err
		}
	}
	if decoded.BlockStart != blockStart || decoded.BlockSize != textV2DefaultNormBlockSize || decoded.FieldCount != uint32(len(ctx.fieldNames)) {
		if directMapped && decoded.flat != nil {
			decoded.flat.blockStart = 0
			decoded.flat.present = [2]uint64{}
		} else if !directMapped {
			cache.recycleNormBlock(decoded)
		}
		return textV2SearchNormBlock{}, false, errMalformedTextStorage("text-v2 norm block key/value mismatch")
	}
	// The decoder still validates the complete consumed record. Validate every
	// retained known tuple before any caller can tombstone/score-bound skip it.
	if cache.allowed != nil && cache.allowed.hasForward() {
		if f := decoded.flat; f != nil {
			for wordIdx, word := range f.present {
				for word != 0 {
					bit := bits.TrailingZeros64(word)
					word &= word - 1
					slot := uint64(wordIdx*64 + bit)
					ordinal := f.blockStart + slot
					if known, ok := cache.allowed.lookupForward(ordinal); ok && known.documentID != "" {
						gen := f.generationAt(slot)
						flags := f.flags[slot]
						if ordinal >= ctx.status.NextOrdinal || gen > ctx.status.NormGeneration || gen != known.generation || flags != known.flags {
							return textV2SearchNormBlock{}, false, errMalformedTextStorage("text-v2 norm/forward identity mismatch for ordinal %d", ordinal)
						}
					}
				}
			}
		} else {
			for _, entry := range decoded.Entries {
				if known, ok := cache.allowed.lookupForward(entry.Ordinal); ok && known.documentID != "" {
					if entry.Ordinal >= ctx.status.NextOrdinal || entry.Generation > ctx.status.NormGeneration || entry.Generation != known.generation || entry.Flags != known.flags {
						return textV2SearchNormBlock{}, false, errMalformedTextStorage("text-v2 norm/forward identity mismatch for ordinal %d", entry.Ordinal)
					}
				}
			}
		}
	}
	if directMapped {
		if cache.flatNormSlots == nil {
			cache.flatNormSlots = make([]*textV2SearchFlatNormBlock, textV2SearchMaxNormBlocks)
		}
		cache.flatNormSlots[directSlotIdx] = decoded.flat
	} else {
		cache.normBlocks[blockStart] = decoded
	}
	cache.lastNormBlockStart = blockStart
	cache.lastNormBlock = decoded
	return decoded, true, nil
}

func (cache *textV2SearchBlockCache) normBlockAt(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, blockStart uint64, stats *TextSearchStats) (textV2SearchNormBlock, error) {
	block, found, err := cache.normBlockAtOptional(snap, catalog, ctx, blockStart, stats)
	if err != nil {
		return textV2SearchNormBlock{}, err
	}
	if !found {
		return textV2SearchNormBlock{}, errMalformedTextStorage("missing text-v2 norm block %d", blockStart)
	}
	return block, nil
}

func (cache *textV2SearchBlockCache) normEntry(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, ordinal uint64, stats *TextSearchStats) (textV2SearchNormEntry, bool, error) {
	blockStart := textV2OrdinalBlockStart(ordinal, textV2DefaultNormBlockSize)
	if blockStart == 0 {
		return textV2SearchNormEntry{}, false, errMalformedTextStorage("text-v2 invalid norm ordinal %d", ordinal)
	}
	block, err := cache.normBlockAt(snap, catalog, ctx, blockStart, stats)
	if err != nil {
		return textV2SearchNormEntry{}, false, err
	}
	entry, found := block.find(ordinal)
	if !found {
		return textV2SearchNormEntry{}, false, errMalformedTextStorage("missing text-v2 norm entry for ordinal %d", ordinal)
	}
	if entry.Ordinal >= ctx.status.NextOrdinal || entry.Generation > ctx.status.NormGeneration {
		return textV2SearchNormEntry{}, false, errMalformedTextStorage("text-v2 norm entry outside status snapshot")
	}
	return entry, true, nil
}

func (cache *textV2SearchBlockCache) minFieldLengthsInRange(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, first, last uint64, mins []uint32, stats *TextSearchStats) (hasLive bool, complete bool, err error) {
	if first == 0 || last < first {
		return false, false, errMalformedTextStorage("text-v2 invalid norm range [%d,%d]", first, last)
	}
	if len(mins) != len(ctx.fieldNames) {
		return false, false, errMalformedTextStorage("text-v2 norm min field count %d want %d", len(mins), len(ctx.fieldNames))
	}
	for i := range mins {
		mins[i] = math.MaxUint32
	}
	blockStart := textV2OrdinalBlockStart(first, textV2DefaultNormBlockSize)
	if blockStart == 0 {
		return false, false, errMalformedTextStorage("text-v2 invalid norm range start %d", first)
	}
	for blockStart <= last {
		blockEnd := blockStart + uint64(textV2DefaultNormBlockSize) - 1
		fullBlock := first <= blockStart && last >= blockEnd
		if fullBlock && cache.normBlockMins != nil {
			if summary, ok := cache.normBlockMins[blockStart]; ok {
				if !summary.complete {
					return hasLive || summary.hasLive, false, nil
				}
				if summary.hasLive {
					for fieldIdx, length := range summary.mins {
						if length < mins[fieldIdx] {
							mins[fieldIdx] = length
						}
					}
					hasLive = true
				}
				if blockStart > math.MaxUint64-uint64(textV2DefaultNormBlockSize) {
					break
				}
				blockStart += uint64(textV2DefaultNormBlockSize)
				continue
			}
		}
		block, found, err := cache.normBlockAtOptional(snap, catalog, ctx, blockStart, stats)
		if err != nil {
			return false, false, err
		}
		if !found {
			// Missing norm blocks can be legitimate sparse/tombstone-purged ordinal gaps,
			// but they make the field-length minimum incomplete for this posting range.
			// The caller must fail closed to the loose summary-only bound instead of
			// treating the gap as proof that no live posting ordinal can score.
			return hasLive, false, nil
		}
		overlapFirst := max(first, blockStart)
		overlapLast := min(last, blockEnd)
		var blockMins []uint32
		var blockHasLive bool
		if fullBlock {
			blockMins = make([]uint32, len(ctx.fieldNames))
			for i := range blockMins {
				blockMins[i] = math.MaxUint32
			}
		}
		if f := block.flat; f != nil {
			fc := len(ctx.fieldNames)
			if int(f.fieldCount) != fc {
				return false, false, errMalformedTextStorage("text-v2 norm entry field count %d want %d", f.fieldCount, fc)
			}
			for ordinal := overlapFirst; ordinal <= overlapLast; ordinal++ {
				slot := ordinal - f.blockStart
				if slot >= uint64(f.blockSize) || f.present[slot>>6]&(uint64(1)<<(slot&63)) == 0 {
					if fullBlock {
						cache.putNormBlockMinSummary(blockStart, textV2NormBlockMinSummary{hasLive: blockHasLive, complete: false})
					}
					return hasLive, false, nil
				}
				gen := f.generationAt(slot)
				if ordinal >= ctx.status.NextOrdinal || gen > ctx.status.NormGeneration {
					return false, false, errMalformedTextStorage("text-v2 norm entry outside status snapshot")
				}
				if f.flags[slot]&textV2DocFlagTombstone == 0 {
					for fieldIdx := 0; fieldIdx < fc; fieldIdx++ {
						length := f.lengthAt(slot, fieldIdx)
						if length < mins[fieldIdx] {
							mins[fieldIdx] = length
						}
						if fullBlock && length < blockMins[fieldIdx] {
							blockMins[fieldIdx] = length
						}
					}
					hasLive = true
					blockHasLive = true
				}
			}
			if fullBlock {
				cache.putNormBlockMinSummary(blockStart, textV2NormBlockMinSummary{hasLive: blockHasLive, complete: true, mins: blockMins})
			}
			if blockStart > math.MaxUint64-uint64(textV2DefaultNormBlockSize) {
				break
			}
			blockStart += uint64(textV2DefaultNormBlockSize)
			continue
		}
		idx := sort.Search(len(block.Entries), func(i int) bool { return block.Entries[i].Ordinal >= overlapFirst })
		expectedOrdinal := overlapFirst
		for idx < len(block.Entries) && block.Entries[idx].Ordinal <= overlapLast {
			entry := block.Entries[idx]
			if entry.Ordinal != expectedOrdinal {
				// A present sidecar block with a missing entry in the posting range
				// does not prove the range is empty or fully bounded: the posting block
				// may still reference a corrupt/missing norm entry that the exact scorer
				// must fail closed on.
				if fullBlock {
					cache.putNormBlockMinSummary(blockStart, textV2NormBlockMinSummary{hasLive: blockHasLive, complete: false})
				}
				return hasLive, false, nil
			}
			if len(entry.FieldLengths) != len(ctx.fieldNames) {
				return false, false, errMalformedTextStorage("text-v2 norm entry field count %d want %d", len(entry.FieldLengths), len(ctx.fieldNames))
			}
			if entry.Ordinal >= ctx.status.NextOrdinal || entry.Generation > ctx.status.NormGeneration {
				return false, false, errMalformedTextStorage("text-v2 norm entry outside status snapshot")
			}
			if !entry.tombstoned() {
				for fieldIdx, length := range entry.FieldLengths {
					if length < mins[fieldIdx] {
						mins[fieldIdx] = length
					}
					if fullBlock && length < blockMins[fieldIdx] {
						blockMins[fieldIdx] = length
					}
				}
				hasLive = true
				blockHasLive = true
			}
			expectedOrdinal++
			idx++
		}
		if expectedOrdinal <= overlapLast {
			if fullBlock {
				cache.putNormBlockMinSummary(blockStart, textV2NormBlockMinSummary{hasLive: blockHasLive, complete: false})
			}
			return hasLive, false, nil
		}
		if fullBlock {
			cache.putNormBlockMinSummary(blockStart, textV2NormBlockMinSummary{hasLive: blockHasLive, complete: true, mins: blockMins})
		}
		if blockStart > math.MaxUint64-uint64(textV2DefaultNormBlockSize) {
			break
		}
		blockStart += uint64(textV2DefaultNormBlockSize)
	}
	return hasLive, true, nil
}

func (cache *textV2SearchBlockCache) minFieldLengthsInAllowedRange(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, allowSet *textV2SearchOrdinalAllowSet, first, last uint64, mins []uint32, stats *TextSearchStats) (hasLive bool, complete bool, err error) {
	if allowSet == nil {
		return cache.minFieldLengthsInRange(snap, catalog, ctx, first, last, mins, stats)
	}
	if first == 0 || last < first {
		return false, false, errMalformedTextStorage("text-v2 invalid scalar norm range [%d,%d]", first, last)
	}
	if len(mins) != len(ctx.fieldNames) {
		return false, false, errMalformedTextStorage("text-v2 scalar norm min field count %d want %d", len(mins), len(ctx.fieldNames))
	}
	for i := range mins {
		mins[i] = math.MaxUint32
	}
	if !allowSet.intersects(first, last) {
		return false, true, nil
	}
	var iterErr error
	complete = true
	allowSet.forEachInRange(first, last, func(ordinal uint64) bool {
		blockStart := textV2OrdinalBlockStart(ordinal, textV2DefaultNormBlockSize)
		if blockStart == 0 {
			complete = false
			iterErr = errMalformedTextStorage("text-v2 invalid scalar norm ordinal %d", ordinal)
			return false
		}
		block, found, err := cache.normBlockAtOptional(snap, catalog, ctx, blockStart, stats)
		if err != nil {
			complete = false
			iterErr = err
			return false
		}
		if !found {
			complete = false
			return false
		}
		entry, found := block.find(ordinal)
		if !found {
			complete = false
			return false
		}
		if len(entry.FieldLengths) != len(ctx.fieldNames) {
			complete = false
			iterErr = errMalformedTextStorage("text-v2 scalar norm entry field count %d want %d", len(entry.FieldLengths), len(ctx.fieldNames))
			return false
		}
		if entry.Ordinal >= ctx.status.NextOrdinal || entry.Generation > ctx.status.NormGeneration {
			complete = false
			iterErr = errMalformedTextStorage("text-v2 scalar norm entry outside status snapshot")
			return false
		}
		if entry.tombstoned() {
			return true
		}
		for fieldIdx, length := range entry.FieldLengths {
			if length < mins[fieldIdx] {
				mins[fieldIdx] = length
			}
		}
		hasLive = true
		return true
	})
	return hasLive, complete, iterErr
}

// identityEntry is shared by exact, all block-max scorers, and phrase scoring.
// Unknown/unfiltered ordinals retain the original inverse-sidecar validation.
func (cache *textV2SearchBlockCache) identityEntry(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, ordinal uint64) (textV2SearchIdentity, bool, error) {
	if cache.allowed != nil && cache.allowed.hasForward() {
		if known, ok := cache.allowed.lookupForward(ordinal); ok && known.documentID != "" {
			norm, found, err := cache.normEntry(snap, catalog, ctx, ordinal, nil)
			if err != nil || !found {
				return textV2SearchIdentity{}, false, err
			}
			if norm.Generation != known.generation || norm.Flags != known.flags {
				return textV2SearchIdentity{}, false, errMalformedTextStorage("text-v2 norm/forward identity mismatch for ordinal %d", ordinal)
			}
			return textV2SearchIdentity{Generation: known.generation, Flags: known.flags, known: known.documentID}, true, nil
		}
	}
	entry, found, err := cache.docMapEntry(snap, catalog, ctx, ordinal)
	return textV2SearchIdentity{Generation: entry.Generation, Flags: entry.Flags, inverse: entry.DocumentID}, found, err
}

func (cache *textV2SearchBlockCache) docMapBlockAtOptional(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, blockStart uint64) (textV2SearchDocMapBlock, bool, error) {
	if blockStart == 0 {
		return textV2SearchDocMapBlock{}, false, errMalformedTextStorage("text-v2 invalid docmap block start")
	}
	if cache.docMapBlocks == nil {
		cache.docMapBlocks = make(map[uint64]textV2SearchDocMapBlock)
	}
	block, ok := cache.docMapBlocks[blockStart]
	if ok {
		return block, true, nil
	}
	// Evict before decoding on cache miss so at most maxBlocks (4) live docmap
	// blocks ever coexist.
	if cache.maxBlocks > 0 && len(cache.docMapBlocks) >= cache.maxBlocks {
		var oldest uint64
		hasOldest := false
		for k := range cache.docMapBlocks {
			if !hasOldest || k < oldest {
				oldest = k
				hasOldest = true
			}
		}
		if hasOldest {
			evicted := cache.docMapBlocks[oldest]
			delete(cache.docMapBlocks, oldest)
			cache.recycleDocMapBlock(evicted)
		}
	}
	var blockKeyBuf [10]byte
	blockKeyBuf[0] = textV2KeyVersion
	blockKeyBuf[1] = textV2KeyKindBlock
	binary.BigEndian.PutUint64(blockKeyBuf[2:], blockStart)
	var decoded textV2SearchDocMapBlock
	if catalog != nil && catalog.nativeText != nil {
		var found bool
		var err error
		reuse := cache.borrowDocMapBlock()
		decoded, found, err = catalog.nativeText.docMapBlockSelectedInto(reuse, ctx.docMapRootName, blockKeyBuf[:], cache.allowed)
		if err != nil {
			cache.recycleDocMapBlock(reuse)
			return textV2SearchDocMapBlock{}, false, err
		}
		if !found {
			cache.recycleDocMapBlock(reuse)
			return textV2SearchDocMapBlock{}, false, nil
		}
	} else {
		raw, found, err := collectionGetAppendAtCatalogRoot(snap, catalog, ctx.docMapRootName, blockKeyBuf[:], cache.docMapRawScratch[:0])
		cache.docMapRawScratch = raw
		if err != nil {
			return textV2SearchDocMapBlock{}, false, err
		}
		if !found {
			return textV2SearchDocMapBlock{}, false, nil
		}
		reuse := cache.borrowDocMapBlock()
		decoded, err = decodeTextV2SearchDocMapBlockSelectedInto(reuse, raw, cache.allowed)
		if err != nil {
			cache.recycleDocMapBlock(reuse)
			return textV2SearchDocMapBlock{}, false, err
		}
	}
	if decoded.BlockStart != blockStart || decoded.BlockSize != textV2DefaultDocMapBlockSize {
		cache.recycleDocMapBlock(decoded)
		return textV2SearchDocMapBlock{}, false, errMalformedTextStorage("text-v2 docmap block key/value mismatch")
	}
	cache.docMapBlocks[blockStart] = decoded
	return decoded, true, nil
}

func (cache *textV2SearchBlockCache) docMapBlockAt(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, blockStart uint64) (textV2SearchDocMapBlock, error) {
	block, found, err := cache.docMapBlockAtOptional(snap, catalog, ctx, blockStart)
	if err != nil {
		return textV2SearchDocMapBlock{}, err
	}
	if !found {
		return textV2SearchDocMapBlock{}, errMalformedTextStorage("missing text-v2 docmap block %d", blockStart)
	}
	return block, nil
}

func (cache *textV2SearchBlockCache) docMapEntry(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, ordinal uint64) (textV2SearchDocMapEntry, bool, error) {
	blockStart := textV2OrdinalBlockStart(ordinal, textV2DefaultDocMapBlockSize)
	if blockStart == 0 {
		return textV2SearchDocMapEntry{}, false, errMalformedTextStorage("text-v2 invalid docmap ordinal %d", ordinal)
	}
	block, err := cache.docMapBlockAt(snap, catalog, ctx, blockStart)
	if err != nil {
		return textV2SearchDocMapEntry{}, false, err
	}
	entry, found := block.find(ordinal)
	if !found {
		return textV2SearchDocMapEntry{}, false, errMalformedTextStorage("missing text-v2 docmap entry for ordinal %d", ordinal)
	}
	if entry.Ordinal >= ctx.status.NextOrdinal || entry.Generation > ctx.status.DocMapGeneration {
		return textV2SearchDocMapEntry{}, false, errMalformedTextStorage("text-v2 docmap entry outside status snapshot")
	}
	return entry, true, nil
}

func (cache *textV2SearchBlockCache) minDocumentIDInRange(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, first, last uint64) (minID []byte, hasLive bool, complete bool, err error) {
	if first == 0 || last < first {
		return nil, false, false, errMalformedTextStorage("text-v2 invalid docmap range [%d,%d]", first, last)
	}
	blockStart := textV2OrdinalBlockStart(first, textV2DefaultDocMapBlockSize)
	if blockStart == 0 {
		return nil, false, false, errMalformedTextStorage("text-v2 invalid docmap range start %d", first)
	}
	var minIDBuf []byte
	for blockStart <= last {
		block, found, err := cache.docMapBlockAtOptional(snap, catalog, ctx, blockStart)
		if err != nil {
			return nil, false, false, err
		}
		if !found {
			// Missing docmap blocks make the document-ID tie proof incomplete.
			// Do not treat the gap as empty; let the caller visit the range so a
			// referenced posting can fail closed through the required docmap lookup.
			return minID, minID != nil, false, nil
		}
		overlapFirst := max(first, blockStart)
		overlapLast := min(last, blockStart+uint64(textV2DefaultDocMapBlockSize)-1)
		idx := sort.Search(len(block.Entries), func(i int) bool { return block.Entries[i].Ordinal >= overlapFirst })
		expectedOrdinal := overlapFirst
		for idx < len(block.Entries) && block.Entries[idx].Ordinal <= overlapLast {
			entry := block.Entries[idx]
			if entry.Ordinal != expectedOrdinal {
				// A present sidecar block with a missing entry in the posting range
				// does not prove the range is empty or fully bounded: the posting block
				// may still reference a corrupt/missing docmap entry that the exact
				// scorer must fail closed on.
				return minID, minID != nil, false, nil
			}
			if entry.Ordinal >= ctx.status.NextOrdinal || entry.Generation > ctx.status.DocMapGeneration {
				return nil, false, false, errMalformedTextStorage("text-v2 docmap entry outside status snapshot")
			}
			if !entry.tombstoned() && (minID == nil || bytes.Compare(entry.DocumentID, minID) < 0) {
				minIDBuf = append(minIDBuf[:0], entry.DocumentID...)
				minID = minIDBuf
			}
			expectedOrdinal++
			idx++
		}
		if expectedOrdinal <= overlapLast {
			return minID, minID != nil, false, nil
		}
		if blockStart > math.MaxUint64-uint64(textV2DefaultDocMapBlockSize) {
			break
		}
		blockStart += uint64(textV2DefaultDocMapBlockSize)
	}
	if minID == nil {
		// A range with only tombstoned doc-map entries is not a safe tie-prune
		// proof: corrupt tombstone flags can otherwise hide the required
		// norm/docmap consistency check for referenced postings.
		return nil, false, false, nil
	}
	return minID, true, true, nil
}

func (cache *textV2SearchBlockCache) minDocumentIDInAllowedRange(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, allowSet *textV2SearchOrdinalAllowSet, first, last uint64) (minimum textV2SearchIdentity, hasLive bool, complete bool, err error) {
	if allowSet == nil {
		id, live, complete, err := cache.minDocumentIDInRange(snap, catalog, ctx, first, last)
		return textV2SearchIdentity{inverse: id}, live, complete, err
	}
	if first == 0 || last < first {
		return minimum, false, false, errMalformedTextStorage("text-v2 invalid scalar docmap range [%d,%d]", first, last)
	}
	if !allowSet.intersects(first, last) {
		return minimum, false, true, nil
	}
	var minIDBuf []byte
	var iterErr error
	complete = true
	allowSet.forEachInRange(first, last, func(ordinal uint64) bool {
		identity, found, err := cache.identityEntry(snap, catalog, ctx, ordinal)
		if err != nil {
			complete = false
			iterErr = err
			return false
		}
		if !found {
			complete = false
			return false
		}
		if identity.tombstoned() {
			return true
		}
		if !hasLive || identity.compare(minimum) < 0 {
			if identity.known == "" && len(identity.inverse) > 0 {
				minIDBuf = append(minIDBuf[:0], identity.inverse...)
				identity.inverse = minIDBuf
			}
			minimum = identity
		}
		hasLive = true
		return true
	})
	return minimum, hasLive, complete, iterErr
}

func orderTextV2SearchScanTerms(terms []string, operator TextSearchOperator, stats map[string]textV2TermStatsValue) []string {
	out := append([]string(nil), terms...)
	if operator == TextSearchOperatorAND {
		sort.SliceStable(out, func(i, j int) bool {
			left := stats[out[i]].DocumentFrequency
			right := stats[out[j]].DocumentFrequency
			if left != right {
				return left < right
			}
			return out[i] < out[j]
		})
	}
	return out
}
