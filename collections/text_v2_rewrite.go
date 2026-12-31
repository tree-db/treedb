package collections

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
	"sync"
	"time"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/tree"
)

const (
	TextIndexRewriteMergeStateReady     = "ready"
	TextIndexRewriteMergeStatePending   = "rewrite_merge_pending"
	TextIndexRewriteMergeStateCompacted = "compacted"

	TextIndexRewriteBudgetReasonMaxTerms         = "max_terms"
	TextIndexRewriteBudgetReasonMaxPostingBlocks = "max_posting_blocks"
	TextIndexRewriteBudgetReasonMaxPostings      = "max_postings"
	TextIndexRewriteBudgetReasonMaxDuration      = "max_duration"
)

var errTextV2RewriteBudgetExhausted = errors.New("collections: text-v2 rewrite budget exhausted")

var textV2RewriteBeforePublishTestHook struct {
	sync.Mutex
	hook func() error
}

var textV2RewriteDuringPlanTestHook struct {
	sync.Mutex
	hook func() error
}

func setTextV2RewriteDuringPlanTestHook(hook func() error) func() {
	textV2RewriteDuringPlanTestHook.Lock()
	previous := textV2RewriteDuringPlanTestHook.hook
	textV2RewriteDuringPlanTestHook.hook = hook
	textV2RewriteDuringPlanTestHook.Unlock()
	return func() {
		textV2RewriteDuringPlanTestHook.Lock()
		textV2RewriteDuringPlanTestHook.hook = previous
		textV2RewriteDuringPlanTestHook.Unlock()
	}
}

func runTextV2RewriteDuringPlanTestHook() error {
	textV2RewriteDuringPlanTestHook.Lock()
	hook := textV2RewriteDuringPlanTestHook.hook
	textV2RewriteDuringPlanTestHook.Unlock()
	if hook == nil {
		return nil
	}
	return hook()
}

func setTextV2RewriteBeforePublishTestHook(hook func() error) func() {
	textV2RewriteBeforePublishTestHook.Lock()
	previous := textV2RewriteBeforePublishTestHook.hook
	textV2RewriteBeforePublishTestHook.hook = hook
	textV2RewriteBeforePublishTestHook.Unlock()
	return func() {
		textV2RewriteBeforePublishTestHook.Lock()
		textV2RewriteBeforePublishTestHook.hook = previous
		textV2RewriteBeforePublishTestHook.Unlock()
	}
}

func runTextV2RewriteBeforePublishTestHook() error {
	textV2RewriteBeforePublishTestHook.Lock()
	hook := textV2RewriteBeforePublishTestHook.hook
	textV2RewriteBeforePublishTestHook.Unlock()
	if hook != nil {
		return hook()
	}
	return nil
}

// TextIndexRewriteOptions controls logical text-v2 rewrite/merge maintenance.
// The rewrite is a normal ordered-root mutation: it publishes replacement
// posting-block, term-stat, tombstone, and status records through collection
// roots. Physical reclamation remains owned by TreeDB ValueLogGC,
// value-log rewrite, leaf generation maintenance, index vacuum, and
// CompactStorage.
type TextIndexRewriteOptions struct {
	// TargetPostingsPerBlock controls the sealed block size produced by the
	// rewrite. Zero uses the text-v2 production default.
	TargetPostingsPerBlock uint32
	// Force rewrites every term even if no stale/micro/delta blocks are observed.
	Force bool
	// DisableTombstonePurge keeps deleted docID/docmap/norm tombstones after
	// stale posting blocks are removed. The default purges tombstones.
	DisableTombstonePurge bool
	// MaxTerms bounds how many posting terms may be planned. Zero is unlimited.
	// If the bound is exhausted, no rewrite is published and stats report the
	// exhausted budget reason.
	MaxTerms uint64
	// MaxPostingBlocks bounds posting blocks read while planning. Zero is
	// unlimited. The bound is checked at term boundaries so one term is the
	// accounting unit.
	MaxPostingBlocks uint64
	// MaxPostings bounds posting entries read while planning. Zero is unlimited.
	// The bound is checked at term boundaries so one term is the accounting unit.
	MaxPostings uint64
	// MaxDuration bounds wall-clock planning time. Zero is unlimited. The bound is
	// checked during storage-stat inspection, term-stat planning, posting-block
	// scanning, and term rewrites; exhaustion leaves storage unchanged.
	MaxDuration time.Duration
}

// TextIndexRewriteStats reports logical text-v2 rewrite/merge maintenance work.
type TextIndexRewriteStats struct {
	IndexName string           `json:"index_name"`
	Version   TextIndexVersion `json:"version"`

	RootGenerationBefore uint64 `json:"root_generation_before"`
	RootGenerationAfter  uint64 `json:"root_generation_after"`
	Noop                 bool   `json:"noop"`

	TermsScanned   uint64 `json:"terms_scanned"`
	TermsRewritten uint64 `json:"terms_rewritten"`
	TermsPurged    uint64 `json:"terms_purged"`

	PostingBlocksRead    uint64 `json:"posting_blocks_read"`
	PostingBlocksWritten uint64 `json:"posting_blocks_written"`
	PostingBlocksDeleted uint64 `json:"posting_blocks_deleted"`
	PostingsRead         uint64 `json:"postings_read"`
	LivePostingsRetained uint64 `json:"live_postings_retained"`
	StalePostingsPurged  uint64 `json:"stale_postings_purged"`

	TombstoneDocIDEntriesPurged  uint64 `json:"tombstone_docid_entries_purged"`
	TombstoneDocMapEntriesPurged uint64 `json:"tombstone_docmap_entries_purged"`
	TombstoneNormEntriesPurged   uint64 `json:"tombstone_norm_entries_purged"`

	PostingBlocksBefore uint64 `json:"posting_blocks_before"`
	PostingBlocksAfter  uint64 `json:"posting_blocks_after"`

	BudgetExhausted       bool   `json:"budget_exhausted,omitempty"`
	BudgetExhaustedReason string `json:"budget_exhausted_reason,omitempty"`
}

type textV2RewriteSpan struct {
	off    int
	length int
}

type textV2PostingRewriteTerm struct {
	term                  string
	rawTermPrefix         []byte
	oldKeys               [][]byte
	keySpans              []textV2RewriteSpan
	keySlab               []byte
	entries               []textV2PostingBlockEntry
	freqSpans             []textV2RewriteSpan
	live                  []textV2PostingBlockEntry
	freqSlab              []uint32
	decodeScratch         []uint32
	liveByOrd             map[uint64]textV2PostingBlockEntry
	liveByOrdHighWater    int
	scanMaxLiveByOrd      int
	liveByOrdUnderuseRuns int
	postings              uint64
	stale                 uint64
	oldBlocks             uint64
	oldSealedBlocks       uint64
	oldMicroBlocks        uint64
	oldDeltaBlocks        uint64
	nonSealed             bool
	firstBlockRawBytes    int
	firstBlockHasChecksum bool
}

func (t *textV2PostingRewriteTerm) clearLiveByOrd() {
	if n := len(t.liveByOrd); n > 0 {
		if n > t.liveByOrdHighWater {
			t.liveByOrdHighWater = n
		}
		if n > t.scanMaxLiveByOrd {
			t.scanMaxLiveByOrd = n
		}
		clear(t.liveByOrd)
	}
}

func (t *textV2PostingRewriteTerm) reset(term string) {
	t.term = term
	t.rawTermPrefix = nil
	clear(t.oldKeys)
	t.oldKeys = t.oldKeys[:0]
	t.keySpans = t.keySpans[:0]
	t.keySlab = t.keySlab[:0]
	clear(t.entries)
	t.entries = t.entries[:0]
	t.freqSpans = t.freqSpans[:0]
	clear(t.live)
	t.live = t.live[:0]
	t.freqSlab = t.freqSlab[:0]
	if len(t.liveByOrd) > 0 {
		t.clearLiveByOrd()
	}
	t.postings = 0
	t.stale = 0
	t.oldBlocks = 0
	t.oldSealedBlocks = 0
	t.oldMicroBlocks = 0
	t.oldDeltaBlocks = 0
	t.nonSealed = false
	t.firstBlockRawBytes = 0
	t.firstBlockHasChecksum = false
}

// bindSlabs materializes oldKeys and entries[i].FieldFrequencies against the
// final keySlab and freqSlab backing arrays once all posting blocks for the
// term have been appended, preventing superseded growth slabs from being pinned.
func (t *textV2PostingRewriteTerm) bindSlabs() {
	if len(t.keySpans) > 0 {
		first := t.keySpans[0]
		prefixStart := first.off + 2
		prefixEnd := prefixStart + textUvarintLen(uint64(len(t.term))) + len(t.term)
		t.rawTermPrefix = t.keySlab[prefixStart:prefixEnd:prefixEnd]
		clear(t.oldKeys)
		t.oldKeys = t.oldKeys[:0]
		if cap(t.oldKeys) < len(t.keySpans) {
			t.oldKeys = make([][]byte, 0, len(t.keySpans))
		}
		for _, span := range t.keySpans {
			end := span.off + span.length
			t.oldKeys = append(t.oldKeys, t.keySlab[span.off:end:end])
		}
	}
	for i, span := range t.freqSpans {
		if span.length > 0 {
			end := span.off + span.length
			t.entries[i].FieldFrequencies = t.freqSlab[span.off:end:end]
		}
	}
}

const textV2RewriteBlockCacheDefaultMaxBytes = 8 << 20

var textV2RewriteBlockCacheTestHook struct {
	sync.Mutex
	maxBytes int
	onNew    func(*textV2RewriteBlockCache)
}

func setTextV2RewriteBlockCacheTestHook(maxBytes int, onNew func(*textV2RewriteBlockCache)) func() {
	textV2RewriteBlockCacheTestHook.Lock()
	prevMax := textV2RewriteBlockCacheTestHook.maxBytes
	prevOnNew := textV2RewriteBlockCacheTestHook.onNew
	textV2RewriteBlockCacheTestHook.maxBytes = maxBytes
	textV2RewriteBlockCacheTestHook.onNew = onNew
	textV2RewriteBlockCacheTestHook.Unlock()
	return func() {
		textV2RewriteBlockCacheTestHook.Lock()
		textV2RewriteBlockCacheTestHook.maxBytes = prevMax
		textV2RewriteBlockCacheTestHook.onNew = prevOnNew
		textV2RewriteBlockCacheTestHook.Unlock()
	}
}

type textV2RewriteValidityEntry struct {
	Ordinal    uint64
	Generation uint64
	Flags      byte
}

func (e textV2RewriteValidityEntry) tombstoned() bool {
	return e.Flags&textV2DocFlagTombstone != 0
}

type textV2RewriteBlockKind uint8

const (
	textV2RewriteBlockKindNorm textV2RewriteBlockKind = iota + 1
	textV2RewriteBlockKindDocMap
)

type textV2RewriteBlockKey struct {
	kind       textV2RewriteBlockKind
	blockStart uint64
}

type textV2RewriteDecodedBlock struct {
	blockStart uint64
	blockSize  uint32
	fieldCount uint32
	entries    []textV2RewriteValidityEntry
	cowBytes   uint64
	poolable   bool
}

type textV2RewriteCachedBlock struct {
	key        textV2RewriteBlockKey
	entries    []textV2RewriteValidityEntry
	entryBytes int
	cowBytes   uint64
	prev       int32 // 1-based node handle (0 = none)
	next       int32 // 1-based node handle (0 = none); reused for free list when !live
	live       bool
	poolable   bool
}

type textV2RewritePooledNormSlice struct {
	entries       []textV2RewriteValidityEntry
	cowBytes      uint64
	retainedBytes int
}

func findTextV2RewriteValidityEntry(entries []textV2RewriteValidityEntry, ordinal uint64) (textV2RewriteValidityEntry, bool) {
	n := len(entries)
	if n == 0 {
		return textV2RewriteValidityEntry{}, false
	}
	first := entries[0].Ordinal
	last := entries[n-1].Ordinal
	if ordinal < first || ordinal > last {
		return textV2RewriteValidityEntry{}, false
	}
	// Contiguous block fast path (O(1) with zero closure allocation).
	if uint64(n) == last-first+1 {
		e := entries[ordinal-first]
		if e.Ordinal == ordinal {
			return e, true
		}
		return textV2RewriteValidityEntry{}, false
	}
	// Sparse post-rewrite block fallback: inline binary search (no closure).
	lo, hi := 0, n
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if entries[mid].Ordinal < ordinal {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < n && entries[lo].Ordinal == ordinal {
		return entries[lo], true
	}
	return textV2RewriteValidityEntry{}, false
}

func textV2RewriteValidityEntriesBytes(entries []textV2RewriteValidityEntry) int {
	return cap(entries) * int(unsafe.Sizeof(textV2RewriteValidityEntry{}))
}

func textV2RewriteValidityEntriesCOWCharge(entryCount int) uint64 {
	if entryCount <= 0 {
		return 0
	}
	return memtable.COWAllocationCharge(uint64(entryCount) * uint64(unsafe.Sizeof(textV2RewriteValidityEntry{})))
}

func hashTextV2RewriteBlockKey(k textV2RewriteBlockKey) uint64 {
	h := (k.blockStart << 1) ^ uint64(k.kind)
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	return h
}

const (
	textV2RewriteBlockCacheMinSlots      = 8
	textV2RewriteBlockCacheSketchSize    = 512
	textV2RewriteNormPoolMaxEntryCount   = 4096
	textV2RewriteNormPoolMaxTotalEntries = 65536
	textV2RewriteNormPoolSlots           = 16

	textV2RewriteGlobalPoolMaxBytes    = 16 << 20
	textV2RewriteGlobalPoolMaxSliceCap = 1 << 16
	textV2RewriteGlobalPoolMaxEntries  = 1024

	textV2PostingRewriteTermPoolMaxItems                = 16
	textV2PostingRewriteTermPoolMaxItemBytes            = 4 << 20
	textV2PostingRewriteTermPoolMaxTotalBytes           = 16 << 20
	textV2PostingRewriteTermPoolLiveByOrdUnderuseStreak = 4

	textV2PostingRewriteTermMaxEntriesCap          = 32768
	textV2PostingRewriteTermMaxLiveCap             = 32768
	textV2PostingRewriteTermMaxFreqSpansCap        = 32768
	textV2PostingRewriteTermMaxFreqSlabCap         = 65536
	textV2PostingRewriteTermMaxDecodeScratchCap    = 65536
	textV2PostingRewriteTermMaxOldKeysCap          = 4096
	textV2PostingRewriteTermMaxKeySpansCap         = 4096
	textV2PostingRewriteTermMaxKeySlabCap          = 256 << 10
	textV2PostingRewriteTermMaxLiveByOrdHighWater  = 32768
	textV2PostingRewriteTermLiveByOrdMinUnderuseHW = 1024
	textV2PostingRewriteTermLiveByOrdBytesPerEntry = 128
)

// textV2RewriteGlobalEntryFreelist is a process-wide, GC-surviving,
// byte-bounded freelist of pointer-free []textV2RewriteValidityEntry slices
// reused across short-lived textV2RewriteBlockCache instances.
type textV2RewriteGlobalEntryFreelist struct {
	mu         sync.Mutex
	items      [][]textV2RewriteValidityEntry
	totalBytes int
}

var textV2RewriteGlobalEntryPool textV2RewriteGlobalEntryFreelist

func (p *textV2RewriteGlobalEntryFreelist) getBestFit(entryCount, maxCap int) ([]textV2RewriteValidityEntry, bool) {
	if entryCount <= 0 || entryCount > textV2RewriteGlobalPoolMaxSliceCap || maxCap < entryCount {
		return nil, false
	}
	upper := entryCount + entryCount/2
	if maxCap < upper {
		upper = maxCap
	}
	if upper > textV2RewriteGlobalPoolMaxSliceCap {
		upper = textV2RewriteGlobalPoolMaxSliceCap
	}

	p.mu.Lock()
	bestIdx := -1
	bestCap := 0
	for i := len(p.items) - 1; i >= 0; i-- {
		c := cap(p.items[i])
		if c < entryCount || c > upper {
			continue
		}
		if c == entryCount {
			bestIdx = i
			bestCap = c
			break
		}
		if bestIdx < 0 || c < bestCap {
			bestIdx = i
			bestCap = c
		}
	}
	if bestIdx < 0 {
		p.mu.Unlock()
		return nil, false
	}
	s := p.items[bestIdx]
	last := len(p.items) - 1
	if bestIdx != last {
		p.items[bestIdx] = p.items[last]
	}
	p.items[last] = nil
	p.items = p.items[:last]
	p.totalBytes -= textV2RewriteValidityEntriesBytes(s)
	if p.totalBytes < 0 {
		p.totalBytes = 0
	}
	p.mu.Unlock()
	return s[:0], true
}

func (p *textV2RewriteGlobalEntryFreelist) put(s []textV2RewriteValidityEntry) bool {
	c := cap(s)
	if c <= 0 || c > textV2RewriteGlobalPoolMaxSliceCap {
		return false
	}
	sliceBytes := textV2RewriteValidityEntriesBytes(s)
	if sliceBytes <= 0 || sliceBytes > textV2RewriteGlobalPoolMaxBytes {
		return false
	}
	s = s[:0]

	p.mu.Lock()
	if len(p.items) >= textV2RewriteGlobalPoolMaxEntries || p.totalBytes+sliceBytes > textV2RewriteGlobalPoolMaxBytes {
		drop := 0
		for drop < len(p.items) && (len(p.items)-drop >= textV2RewriteGlobalPoolMaxEntries || p.totalBytes+sliceBytes > textV2RewriteGlobalPoolMaxBytes) {
			p.totalBytes -= textV2RewriteValidityEntriesBytes(p.items[drop])
			drop++
		}
		if drop > 0 {
			copy(p.items, p.items[drop:])
			clear(p.items[len(p.items)-drop:])
			p.items = p.items[:len(p.items)-drop]
		}
		if p.totalBytes < 0 {
			p.totalBytes = 0
		}
	}
	p.items = append(p.items, s)
	p.totalBytes += sliceBytes
	p.mu.Unlock()
	return true
}

func (p *textV2RewriteGlobalEntryFreelist) drain() {
	p.mu.Lock()
	clear(p.items)
	p.items = p.items[:0]
	p.totalBytes = 0
	p.mu.Unlock()
}

func (p *textV2RewriteGlobalEntryFreelist) stats() (count int, totalBytes int) {
	p.mu.Lock()
	count = len(p.items)
	totalBytes = p.totalBytes
	p.mu.Unlock()
	return count, totalBytes
}

type textV2PostingRewriteTermPoolEntry struct {
	term  *textV2PostingRewriteTerm
	bytes int
}

// textV2PostingRewriteTermFreelist is a process-wide, GC-surviving, count- and
// byte-bounded freelist of *textV2PostingRewriteTerm scratch buffers reused
// across scanTextV2PostingRewriteTerms passes.
type textV2PostingRewriteTermFreelist struct {
	mu         sync.Mutex
	items      []textV2PostingRewriteTermPoolEntry
	totalBytes int
}

var textV2PostingRewriteTermPool textV2PostingRewriteTermFreelist

func (t *textV2PostingRewriteTerm) retainedBytes() int {
	if t == nil {
		return 0
	}
	total := cap(t.oldKeys)*int(unsafe.Sizeof([]byte(nil))) +
		cap(t.keySpans)*int(unsafe.Sizeof(textV2RewriteSpan{})) +
		cap(t.keySlab) +
		cap(t.entries)*int(unsafe.Sizeof(textV2PostingBlockEntry{})) +
		cap(t.freqSpans)*int(unsafe.Sizeof(textV2RewriteSpan{})) +
		cap(t.live)*int(unsafe.Sizeof(textV2PostingBlockEntry{})) +
		cap(t.freqSlab)*int(unsafe.Sizeof(uint32(0))) +
		cap(t.decodeScratch)*int(unsafe.Sizeof(uint32(0)))
	if t.liveByOrd != nil && t.liveByOrdHighWater > 0 {
		total += t.liveByOrdHighWater * textV2PostingRewriteTermLiveByOrdBytesPerEntry
	}
	return total
}

func (t *textV2PostingRewriteTerm) prepareForPool() (int, bool) {
	if t == nil {
		return 0, false
	}
	t.reset("")
	t.decodeScratch = t.decodeScratch[:0]

	if cap(t.entries) > textV2PostingRewriteTermMaxEntriesCap {
		t.entries = nil
	}
	if cap(t.live) > textV2PostingRewriteTermMaxLiveCap {
		t.live = nil
	}
	if cap(t.freqSpans) > textV2PostingRewriteTermMaxFreqSpansCap {
		t.freqSpans = nil
	}
	if cap(t.freqSlab) > textV2PostingRewriteTermMaxFreqSlabCap {
		t.freqSlab = nil
	}
	if cap(t.decodeScratch) > textV2PostingRewriteTermMaxDecodeScratchCap {
		t.decodeScratch = nil
	}
	if cap(t.oldKeys) > textV2PostingRewriteTermMaxOldKeysCap {
		t.oldKeys = nil
	}
	if cap(t.keySpans) > textV2PostingRewriteTermMaxKeySpansCap {
		t.keySpans = nil
	}
	if cap(t.keySlab) > textV2PostingRewriteTermMaxKeySlabCap {
		t.keySlab = nil
	}

	if t.liveByOrd == nil {
		t.liveByOrdHighWater = 0
		t.liveByOrdUnderuseRuns = 0
	} else if t.liveByOrdHighWater > textV2PostingRewriteTermMaxLiveByOrdHighWater {
		t.liveByOrd = nil
		t.liveByOrdHighWater = 0
		t.liveByOrdUnderuseRuns = 0
	} else if t.liveByOrdHighWater >= textV2PostingRewriteTermLiveByOrdMinUnderuseHW && t.scanMaxLiveByOrd*4 < t.liveByOrdHighWater {
		t.liveByOrdUnderuseRuns++
		if t.liveByOrdUnderuseRuns >= textV2PostingRewriteTermPoolLiveByOrdUnderuseStreak {
			t.liveByOrd = nil
			t.liveByOrdHighWater = 0
			t.liveByOrdUnderuseRuns = 0
		}
	} else {
		t.liveByOrdUnderuseRuns = 0
	}
	t.scanMaxLiveByOrd = 0

	itemBytes := t.retainedBytes()
	if itemBytes > textV2PostingRewriteTermPoolMaxItemBytes && t.liveByOrd != nil {
		t.liveByOrd = nil
		t.liveByOrdHighWater = 0
		t.liveByOrdUnderuseRuns = 0
		itemBytes = t.retainedBytes()
	}
	if itemBytes > textV2PostingRewriteTermPoolMaxItemBytes && t.live != nil {
		t.live = nil
		itemBytes = t.retainedBytes()
	}
	if itemBytes > textV2PostingRewriteTermPoolMaxItemBytes && t.entries != nil {
		t.entries = nil
		itemBytes = t.retainedBytes()
	}
	if itemBytes > textV2PostingRewriteTermPoolMaxItemBytes && t.freqSpans != nil {
		t.freqSpans = nil
		itemBytes = t.retainedBytes()
	}
	if itemBytes > textV2PostingRewriteTermPoolMaxItemBytes && t.freqSlab != nil {
		t.freqSlab = nil
		itemBytes = t.retainedBytes()
	}
	if itemBytes > textV2PostingRewriteTermPoolMaxItemBytes && t.decodeScratch != nil {
		t.decodeScratch = nil
		itemBytes = t.retainedBytes()
	}
	if itemBytes > textV2PostingRewriteTermPoolMaxItemBytes && t.keySlab != nil {
		t.keySlab = nil
		itemBytes = t.retainedBytes()
	}
	if itemBytes > textV2PostingRewriteTermPoolMaxItemBytes && t.oldKeys != nil {
		t.oldKeys = nil
		itemBytes = t.retainedBytes()
	}
	if itemBytes > textV2PostingRewriteTermPoolMaxItemBytes && t.keySpans != nil {
		t.keySpans = nil
		itemBytes = t.retainedBytes()
	}
	if itemBytes <= 0 || itemBytes > textV2PostingRewriteTermPoolMaxItemBytes {
		return 0, false
	}
	return itemBytes, true
}

func (p *textV2PostingRewriteTermFreelist) getWithBytes() (*textV2PostingRewriteTerm, int) {
	p.mu.Lock()
	n := len(p.items)
	if n == 0 {
		p.mu.Unlock()
		return &textV2PostingRewriteTerm{}, 0
	}
	last := n - 1
	ent := p.items[last]
	p.items[last] = textV2PostingRewriteTermPoolEntry{}
	p.items = p.items[:last]
	p.totalBytes -= ent.bytes
	if p.totalBytes < 0 {
		p.totalBytes = 0
	}
	p.mu.Unlock()
	ent.term.scanMaxLiveByOrd = 0
	return ent.term, ent.bytes
}

func (p *textV2PostingRewriteTermFreelist) get() *textV2PostingRewriteTerm {
	t, _ := p.getWithBytes()
	return t
}

func (p *textV2PostingRewriteTermFreelist) putPrepared(t *textV2PostingRewriteTerm, itemBytes int) bool {
	if t == nil || itemBytes <= 0 || itemBytes > textV2PostingRewriteTermPoolMaxItemBytes {
		return false
	}

	p.mu.Lock()
	if len(p.items) >= textV2PostingRewriteTermPoolMaxItems || p.totalBytes+itemBytes > textV2PostingRewriteTermPoolMaxTotalBytes {
		drop := 0
		for drop < len(p.items) && (len(p.items)-drop >= textV2PostingRewriteTermPoolMaxItems || p.totalBytes+itemBytes > textV2PostingRewriteTermPoolMaxTotalBytes) {
			p.totalBytes -= p.items[drop].bytes
			drop++
		}
		if drop > 0 {
			copy(p.items, p.items[drop:])
			clear(p.items[len(p.items)-drop:])
			p.items = p.items[:len(p.items)-drop]
		}
		if p.totalBytes < 0 {
			p.totalBytes = 0
		}
	}
	p.items = append(p.items, textV2PostingRewriteTermPoolEntry{
		term:  t,
		bytes: itemBytes,
	})
	p.totalBytes += itemBytes
	p.mu.Unlock()
	return true
}

func (p *textV2PostingRewriteTermFreelist) put(t *textV2PostingRewriteTerm) bool {
	if t == nil {
		return false
	}
	itemBytes, ok := t.prepareForPool()
	if !ok {
		return false
	}
	return p.putPrepared(t, itemBytes)
}

// requeue returns an untouched borrowed term without re-running prepareForPool
// (preserving liveByOrdUnderuseRuns and warm state when admission declines it).
func (p *textV2PostingRewriteTermFreelist) requeue(t *textV2PostingRewriteTerm, itemBytes int) bool {
	return p.putPrepared(t, itemBytes)
}

func (p *textV2PostingRewriteTermFreelist) drain() {
	p.mu.Lock()
	clear(p.items)
	p.items = p.items[:0]
	p.totalBytes = 0
	p.mu.Unlock()
}

func (p *textV2PostingRewriteTermFreelist) stats() (count int, totalBytes int) {
	p.mu.Lock()
	count = len(p.items)
	totalBytes = p.totalBytes
	p.mu.Unlock()
	return count, totalBytes
}

func textV2RewriteBlockCacheMinIndexBytes() int {
	return textV2RewriteBlockCacheMinSlots*int(unsafe.Sizeof(int32(0))) +
		textV2RewriteBlockCacheMinSlots*int(unsafe.Sizeof(textV2RewriteCachedBlock{}))
}

type textV2RewriteBlockCache struct {
	maxBytes           int
	entryRetainedBytes int
	retainedBytes      int // entryRetainedBytes + normPoolRetainedBytes + indexBytes() + scratchBytes()
	peakBytes          int
	evictions          uint64
	hits               uint64
	misses             uint64
	bypasses           uint64

	cowLease        *memtable.COWExternalLease
	baseCharge      uint64
	slotCharge      uint64
	nodeCharge      uint64
	liveCharge      uint64
	srcCharge       uint64
	transientCharge uint64
	peakCowBytes    uint64

	// Deterministic open-addressed slice hash index + flat node table (zero Go
	// map runtime split tables, zero per-node heap pointers, zero tombstones via
	// Knuth Algorithm R backward-shift deletion).
	// slots encodes: 0 = empty, h > 0 = node handle (nodes[h-1]).
	slots    []int32
	nodes    []textV2RewriteCachedBlock
	count    int
	head     int32 // 1-based MRU node handle (0 = empty)
	tail     int32 // 1-based LRU node handle (0 = empty)
	freeHead int32 // 1-based free node stack head (0 = empty)

	// Inline 2-hash Count-Min TinyLFU frequency sketch (zero heap allocations)
	// for scan-resistant cache admission when a working set slightly exceeds
	// maxBytes. Counters halve every textV2RewriteBlockCacheSketchSize accesses.
	freqSketch [textV2RewriteBlockCacheSketchSize]uint8
	sketchOps  uint32

	normReaderInit   bool
	docMapReaderInit bool
	blockKeyScratch  [10]byte
	normReader       *backenddb.SnapshotRootReader
	docMapReader     *backenddb.SnapshotRootReader
	rawScratch       []byte

	// Fixed inline validity-entry slice freelist shared by norm and docmap
	// blocks, covered by baseCharge (zero heap map/bucket metadata, zero
	// allocations on borrow/recycle cycles).
	normEntryPool         [textV2RewriteNormPoolSlots]textV2RewritePooledNormSlice
	normEntryPoolLen      int
	normEntryPoolEntries  int
	normPoolRetainedBytes int
	normPoolCOWBytes      uint64
}

func (cache *textV2RewriteBlockCache) borrowNormEntries(entryCount int) ([]textV2RewriteValidityEntry, uint64, bool) {
	if cache == nil || entryCount <= 0 || entryCount > textV2RewriteNormPoolMaxEntryCount || cache.normEntryPoolLen == 0 {
		return nil, 0, false
	}
	maxCap := entryCount + entryCount/2
	if maxCap > textV2RewriteNormPoolMaxEntryCount {
		maxCap = textV2RewriteNormPoolMaxEntryCount
	}
	maxBytes := cache.effectiveMaxBytes()
	idxBytes := cache.indexBytes()
	if minIndex := textV2RewriteBlockCacheMinIndexBytes(); idxBytes < minIndex {
		idxBytes = minIndex
	}
	scratch := cache.scratchBytes()
	if maxBytes < idxBytes || scratch > maxBytes-idxBytes {
		return nil, 0, false
	}
	avail := maxBytes - idxBytes - scratch
	if cache.entryRetainedBytes > avail {
		return nil, 0, false
	}
	avail -= cache.entryRetainedBytes

	bestIdx := -1
	bestCap := 0
	for i := cache.normEntryPoolLen - 1; i >= 0; i-- {
		cand := cache.normEntryPool[i]
		c := cap(cand.entries)
		if c < entryCount || c > maxCap || cand.retainedBytes > avail {
			continue
		}
		if c == entryCount {
			bestIdx = i
			bestCap = c
			break
		}
		if bestIdx < 0 || c < bestCap {
			bestIdx = i
			bestCap = c
		}
	}
	if bestIdx < 0 {
		return nil, 0, false
	}
	item := cache.normEntryPool[bestIdx]
	last := cache.normEntryPoolLen - 1
	if bestIdx != last {
		cache.normEntryPool[bestIdx] = cache.normEntryPool[last]
	}
	cache.normEntryPool[last] = textV2RewritePooledNormSlice{}
	cache.normEntryPoolLen = last
	cache.normEntryPoolEntries -= cap(item.entries)
	cache.normPoolRetainedBytes -= item.retainedBytes
	if item.cowBytes >= cache.normPoolCOWBytes {
		cache.normPoolCOWBytes = 0
	} else {
		cache.normPoolCOWBytes -= item.cowBytes
	}
	wantCow := uint64(0)
	if cache.cowLease != nil {
		wantCow = textV2RewriteValidityEntriesCOWCharge(cap(item.entries))
	}
	if item.cowBytes != wantCow {
		cache.syncRetainedBytes()
		_ = cache.resizeCOWLease()
		return nil, 0, false
	}
	// Transfer the already-charged COW bytes directly from pool to live
	// ownership so the caller skips reserveDecoded with zero double-charging.
	if cache.cowLease != nil && item.cowBytes > 0 {
		cache.liveCharge += item.cowBytes
	}
	cache.syncRetainedBytes()
	return item.entries[:0], item.cowBytes, true
}

func (cache *textV2RewriteBlockCache) recycleNormEntries(entries []textV2RewriteValidityEntry, cowBytes uint64) {
	cache.recycleNormEntriesWithHeadroom(entries, cowBytes, 0)
}

func (cache *textV2RewriteBlockCache) recycleNormEntriesWithHeadroom(entries []textV2RewriteValidityEntry, cowBytes uint64, reservedBytes int) {
	if cache == nil {
		return
	}
	entryCap := cap(entries)
	if entryCap <= 0 || entryCap > textV2RewriteNormPoolMaxEntryCount || cache.normEntryPoolLen >= textV2RewriteNormPoolSlots {
		cache.releaseDecoded(cowBytes)
		if entryCap > 0 {
			textV2RewriteGlobalEntryPool.put(entries)
		}
		return
	}
	if entryCap > textV2RewriteNormPoolMaxTotalEntries-cache.normEntryPoolEntries {
		cache.releaseDecoded(cowBytes)
		textV2RewriteGlobalEntryPool.put(entries)
		return
	}
	retained := textV2RewriteValidityEntriesBytes(entries)
	maxBytes := cache.effectiveMaxBytes()
	if reservedBytes < 0 || cache.entryRetainedBytes+cache.normPoolRetainedBytes+retained+reservedBytes+cache.indexBytes()+cache.scratchBytes() > maxBytes {
		cache.releaseDecoded(cowBytes)
		textV2RewriteGlobalEntryPool.put(entries)
		return
	}
	cache.normEntryPool[cache.normEntryPoolLen] = textV2RewritePooledNormSlice{
		entries:       entries[:0],
		cowBytes:      cowBytes,
		retainedBytes: retained,
	}
	cache.normEntryPoolLen++
	cache.normEntryPoolEntries += entryCap
	cache.normPoolRetainedBytes += retained
	// Transfer existing COW charge from live to pooled ownership instead of
	// refunding it while the backing array stays retained.
	if cache.cowLease != nil && cowBytes > 0 {
		if cowBytes >= cache.liveCharge {
			cache.liveCharge = 0
		} else {
			cache.liveCharge -= cowBytes
		}
		cache.normPoolCOWBytes += cowBytes
	}
	cache.syncRetainedBytes()
}

func (cache *textV2RewriteBlockCache) dropOnePooledNormSlice() bool {
	if cache == nil || cache.normEntryPoolLen <= 0 {
		return false
	}
	last := cache.normEntryPoolLen - 1
	item := cache.normEntryPool[last]
	cache.normEntryPool[last] = textV2RewritePooledNormSlice{}
	cache.normEntryPoolLen = last
	cache.normEntryPoolEntries -= cap(item.entries)
	cache.normPoolRetainedBytes -= item.retainedBytes
	if item.cowBytes >= cache.normPoolCOWBytes {
		cache.normPoolCOWBytes = 0
	} else {
		cache.normPoolCOWBytes -= item.cowBytes
	}
	cache.syncRetainedBytes()
	_ = cache.resizeCOWLease()
	if cap(item.entries) > 0 {
		textV2RewriteGlobalEntryPool.put(item.entries)
	}
	return true
}

func (cache *textV2RewriteBlockCache) trimNormEntryPoolToFit(extraBytes, maxBytes int) {
	if cache == nil || cache.normPoolRetainedBytes <= 0 {
		return
	}
	for cache.normPoolRetainedBytes > 0 && cache.entryRetainedBytes+cache.normPoolRetainedBytes+extraBytes > maxBytes {
		if !cache.dropOnePooledNormSlice() {
			break
		}
	}
}

func (cache *textV2RewriteBlockCache) clearNormEntryPool() {
	if cache == nil {
		return
	}
	hadCharge := cache.normPoolCOWBytes > 0
	for i := 0; i < cache.normEntryPoolLen; i++ {
		entries := cache.normEntryPool[i].entries
		cache.normEntryPool[i] = textV2RewritePooledNormSlice{}
		if cap(entries) > 0 {
			textV2RewriteGlobalEntryPool.put(entries)
		}
	}
	cache.normEntryPoolLen = 0
	cache.normEntryPoolEntries = 0
	cache.normPoolRetainedBytes = 0
	cache.normPoolCOWBytes = 0
	cache.syncRetainedBytes()
	if hadCharge {
		_ = cache.resizeCOWLease()
	}
}

func (cache *textV2RewriteBlockCache) encodeBlockKey(blockStart uint64) []byte {
	cache.blockKeyScratch[0] = textV2KeyVersion
	cache.blockKeyScratch[1] = textV2KeyKindBlock
	binary.BigEndian.PutUint64(cache.blockKeyScratch[2:], blockStart)
	return cache.blockKeyScratch[:]
}

func (cache *textV2RewriteBlockCache) sketchIndices(key textV2RewriteBlockKey) (uint32, uint32) {
	h := hashTextV2RewriteBlockKey(key)
	const mask = textV2RewriteBlockCacheSketchSize - 1
	i1 := uint32(h) & mask
	i2 := uint32(h>>16) & mask
	if i2 == i1 {
		i2 = (i2 + 1) & mask
	}
	return i1, i2
}

func (cache *textV2RewriteBlockCache) estimateFreq(key textV2RewriteBlockKey) uint8 {
	i1, i2 := cache.sketchIndices(key)
	c1, c2 := cache.freqSketch[i1], cache.freqSketch[i2]
	if c1 < c2 {
		return c1
	}
	return c2
}

func (cache *textV2RewriteBlockCache) noteAccess(key textV2RewriteBlockKey) uint8 {
	cache.sketchOps++
	if cache.sketchOps >= textV2RewriteBlockCacheSketchSize {
		cache.sketchOps = 0
		for i := range cache.freqSketch {
			cache.freqSketch[i] >>= 1
		}
	}
	i1, i2 := cache.sketchIndices(key)
	if cache.freqSketch[i1] < math.MaxUint8 {
		cache.freqSketch[i1]++
	}
	if cache.freqSketch[i2] < math.MaxUint8 {
		cache.freqSketch[i2]++
	}
	c1, c2 := cache.freqSketch[i1], cache.freqSketch[i2]
	if c1 < c2 {
		return c1
	}
	return c2
}

func textV2RewriteCOWSum(vals ...uint64) (uint64, bool) {
	var total uint64
	for _, v := range vals {
		if v > ^uint64(0)-total {
			return 0, false
		}
		total += v
	}
	return total, true
}

func newTextV2RewriteBlockCache() *textV2RewriteBlockCache {
	cache, _ := newTextV2RewriteBlockCacheForCatalog(nil)
	return cache
}

func newTextV2RewriteBlockCacheForCatalog(catalog *collectionCatalog) (*textV2RewriteBlockCache, error) {
	maxBytes := textV2RewriteBlockCacheDefaultMaxBytes
	textV2RewriteBlockCacheTestHook.Lock()
	if textV2RewriteBlockCacheTestHook.maxBytes > 0 {
		maxBytes = textV2RewriteBlockCacheTestHook.maxBytes
	}
	onNew := textV2RewriteBlockCacheTestHook.onNew
	textV2RewriteBlockCacheTestHook.Unlock()
	cache := &textV2RewriteBlockCache{
		maxBytes: maxBytes,
	}
	if catalog != nil && catalog.nativeText != nil && catalog.nativeText.read != nil &&
		catalog.nativeText.read.engine != nil && catalog.nativeText.read.engine.allocator != nil {
		// Cover the cache struct plus the tiny scoped reclaim closures attached
		// to catalog.nativeText during scanTextV2PostingRewriteTerms.
		baseCharge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(textV2RewriteBlockCache{}))) +
			3*memtable.COWAllocationCharge(4*uint64(unsafe.Sizeof(uintptr(0))))
		lease, err := catalog.nativeText.read.engine.allocator.AdmitNativeBytes(baseCharge)
		if err != nil {
			return nil, err
		}
		cache.cowLease = lease
		cache.baseCharge = baseCharge
		cache.peakCowBytes = baseCharge
	}
	if onNew != nil {
		onNew(cache)
	}
	return cache, nil
}

func (cache *textV2RewriteBlockCache) indexBytes() int {
	return cap(cache.slots)*int(unsafe.Sizeof(int32(0))) +
		cap(cache.nodes)*int(unsafe.Sizeof(textV2RewriteCachedBlock{}))
}

func (cache *textV2RewriteBlockCache) scratchBytes() int {
	return cap(cache.rawScratch)
}

func (cache *textV2RewriteBlockCache) syncRetainedBytes() {
	cache.retainedBytes = cache.entryRetainedBytes + cache.normPoolRetainedBytes + cache.indexBytes() + cache.scratchBytes()
	if cache.retainedBytes > cache.peakBytes {
		cache.peakBytes = cache.retainedBytes
	}
}

func (cache *textV2RewriteBlockCache) close() {
	if cache == nil {
		return
	}
	for i := range cache.nodes {
		node := &cache.nodes[i]
		if node.live && node.poolable && cap(node.entries) > 0 {
			entries := node.entries
			node.entries = nil
			node.live = false
			textV2RewriteGlobalEntryPool.put(entries)
		}
	}
	for i := 0; i < cache.normEntryPoolLen; i++ {
		entries := cache.normEntryPool[i].entries
		cache.normEntryPool[i] = textV2RewritePooledNormSlice{}
		if cap(entries) > 0 {
			textV2RewriteGlobalEntryPool.put(entries)
		}
	}
	cache.slots = nil
	cache.nodes = nil
	cache.count = 0
	cache.head = 0
	cache.tail = 0
	cache.freeHead = 0
	cache.rawScratch = nil
	cache.normReader = nil
	cache.docMapReader = nil
	cache.entryRetainedBytes = 0
	cache.retainedBytes = 0
	cache.slotCharge = 0
	cache.nodeCharge = 0
	cache.liveCharge = 0
	cache.normPoolCOWBytes = 0
	cache.normPoolRetainedBytes = 0
	cache.normEntryPoolLen = 0
	cache.normEntryPoolEntries = 0
	cache.srcCharge = 0
	cache.transientCharge = 0
	clear(cache.freqSketch[:])
	cache.sketchOps = 0
	if cache.cowLease != nil {
		cache.cowLease.Close()
		cache.cowLease = nil
	}
}

func (cache *textV2RewriteBlockCache) effectiveMaxBytes() int {
	if cache.maxBytes > 0 {
		return cache.maxBytes
	}
	return textV2RewriteBlockCacheDefaultMaxBytes
}

func (cache *textV2RewriteBlockCache) resizeCOWLease() error {
	if cache.cowLease == nil {
		return nil
	}
	total, ok := textV2RewriteCOWSum(
		cache.baseCharge,
		cache.slotCharge,
		cache.nodeCharge,
		cache.liveCharge,
		cache.normPoolCOWBytes,
		cache.srcCharge,
		cache.transientCharge,
	)
	if !ok {
		return memtable.ErrCOWCapacity
	}
	if err := cache.cowLease.Resize(total); err != nil {
		return err
	}
	if total > cache.peakCowBytes {
		cache.peakCowBytes = total
	}
	return nil
}

// dropIndex releases slots and nodes backing slices once count == 0 and refunds
// their COW charges.
func (cache *textV2RewriteBlockCache) dropIndex() {
	if cache == nil || cache.count != 0 {
		return
	}
	cache.slots = nil
	cache.nodes = nil
	cache.head = 0
	cache.tail = 0
	cache.freeHead = 0
	cache.syncRetainedBytes()
	if cache.slotCharge > 0 || cache.nodeCharge > 0 {
		cache.slotCharge = 0
		cache.nodeCharge = 0
		_ = cache.resizeCOWLease()
	}
}

// reclaimOne drops one pooled norm slice first (restoring COW headroom without
// evicting live cached blocks), then evicts one LRU cached block (and drops
// index backing slices if it becomes empty), or drops empty allocated index
// slices to release COW budget.
func (cache *textV2RewriteBlockCache) reclaimOne() bool {
	if cache == nil {
		return false
	}
	if cache.dropOnePooledNormSlice() {
		return true
	}
	if cache.tail != 0 {
		cache.evictTailNoRecycle()
		if cache.count == 0 && (cache.slots != nil || cache.nodes != nil || cache.slotCharge > 0 || cache.nodeCharge > 0) {
			cache.dropIndex()
		}
		return true
	}
	if cache.slots != nil || cache.nodes != nil || cache.slotCharge > 0 || cache.nodeCharge > 0 {
		cache.dropIndex()
		return true
	}
	return false
}

// reclaimAll evicts all cached blocks, drops pooled norm slices, and drops the
// index backing slices.
func (cache *textV2RewriteBlockCache) reclaimAll() bool {
	if cache == nil {
		return false
	}
	reclaimed := false
	for cache.tail != 0 {
		cache.evictTail()
		reclaimed = true
	}
	if cache.normEntryPoolEntries > 0 || cache.normPoolCOWBytes > 0 || cache.normPoolRetainedBytes > 0 {
		cache.clearNormEntryPool()
		reclaimed = true
	}
	if cache.slots != nil || cache.nodes != nil || cache.slotCharge > 0 || cache.nodeCharge > 0 {
		cache.dropIndex()
		reclaimed = true
	}
	return reclaimed
}

// reserveSource admits an already-rounded COW allocation charge for a temporary
// native source record buffer. Callers (withRecordAdmitted / readValue) always
// pass memtable.COWAllocationCharge(rawLen), so reserveSource must not round a
// second time.
func (cache *textV2RewriteBlockCache) reserveSource(charge uint64) error {
	if cache.cowLease == nil || charge == 0 {
		return nil
	}
	for {
		if charge > ^uint64(0)-cache.srcCharge {
			return memtable.ErrCOWCapacity
		}
		nextSrc := cache.srcCharge + charge
		total, ok := textV2RewriteCOWSum(
			cache.baseCharge,
			cache.slotCharge,
			cache.nodeCharge,
			cache.liveCharge,
			cache.normPoolCOWBytes,
			nextSrc,
			cache.transientCharge,
		)
		if !ok {
			return memtable.ErrCOWCapacity
		}
		err := cache.cowLease.Resize(total)
		if err == nil {
			cache.srcCharge = nextSrc
			if total > cache.peakCowBytes {
				cache.peakCowBytes = total
			}
			return nil
		}
		if errors.Is(err, memtable.ErrCOWCapacity) && cache.reclaimOne() {
			continue
		}
		return err
	}
}

func (cache *textV2RewriteBlockCache) releaseSource() {
	if cache == nil || cache.cowLease == nil || cache.srcCharge == 0 {
		return
	}
	cache.srcCharge = 0
	_ = cache.resizeCOWLease()
}

func (cache *textV2RewriteBlockCache) reserveDecoded(entryCount int) (uint64, error) {
	if cache.cowLease == nil || entryCount <= 0 {
		return 0, nil
	}
	entryBytes := uint64(entryCount) * uint64(unsafe.Sizeof(textV2RewriteValidityEntry{}))
	sliceCharge := memtable.COWAllocationCharge(entryBytes)
	for {
		if sliceCharge > ^uint64(0)-cache.liveCharge {
			return 0, memtable.ErrCOWCapacity
		}
		nextLive := cache.liveCharge + sliceCharge
		total, ok := textV2RewriteCOWSum(
			cache.baseCharge,
			cache.slotCharge,
			cache.nodeCharge,
			nextLive,
			cache.normPoolCOWBytes,
			cache.srcCharge,
			cache.transientCharge,
		)
		if !ok {
			return 0, memtable.ErrCOWCapacity
		}
		err := cache.cowLease.Resize(total)
		if err == nil {
			cache.liveCharge = nextLive
			if total > cache.peakCowBytes {
				cache.peakCowBytes = total
			}
			return sliceCharge, nil
		}
		if errors.Is(err, memtable.ErrCOWCapacity) && cache.reclaimOne() {
			continue
		}
		return 0, err
	}
}

func (cache *textV2RewriteBlockCache) reconcileDecodedCOW(currentCow uint64, actualCap int) (uint64, error) {
	if cache == nil || cache.cowLease == nil || actualCap <= 0 {
		return currentCow, nil
	}
	wantCow := textV2RewriteValidityEntriesCOWCharge(actualCap)
	if wantCow <= currentCow {
		return currentCow, nil
	}
	delta := wantCow - currentCow
	for {
		if delta > ^uint64(0)-cache.liveCharge {
			return currentCow, memtable.ErrCOWCapacity
		}
		nextLive := cache.liveCharge + delta
		total, ok := textV2RewriteCOWSum(
			cache.baseCharge,
			cache.slotCharge,
			cache.nodeCharge,
			nextLive,
			cache.normPoolCOWBytes,
			cache.srcCharge,
			cache.transientCharge,
		)
		if !ok {
			return currentCow, memtable.ErrCOWCapacity
		}
		err := cache.cowLease.Resize(total)
		if err == nil {
			cache.liveCharge = nextLive
			if total > cache.peakCowBytes {
				cache.peakCowBytes = total
			}
			return wantCow, nil
		}
		if errors.Is(err, memtable.ErrCOWCapacity) && cache.reclaimOne() {
			continue
		}
		return currentCow, err
	}
}

func (cache *textV2RewriteBlockCache) releaseOrRecycleDecoded(decoded textV2RewriteDecodedBlock) {
	if decoded.poolable {
		cache.recycleNormEntries(decoded.entries, decoded.cowBytes)
		return
	}
	cache.releaseDecoded(decoded.cowBytes)
}

func acquireTextV2RewriteEntries(entryCount int, reserve func(int) (uint64, error), release func(uint64), pool *textV2RewriteBlockCache) (entries []textV2RewriteValidityEntry, cowBytes uint64, poolable bool, err error) {
	if reserve == nil {
		return make([]textV2RewriteValidityEntry, 0, entryCount), 0, false, nil
	}
	var borrowed bool
	if pool != nil {
		entries, cowBytes, borrowed = pool.borrowNormEntries(entryCount)
		poolable = true
	}
	if !borrowed {
		cowBytes, err = reserve(entryCount)
		if err != nil {
			return nil, 0, false, err
		}
		var globalHit bool
		if entryCount > 0 {
			maxCap := entryCount
			if pool != nil {
				maxCap = entryCount + entryCount/2
				maxBytes := pool.effectiveMaxBytes()
				idxBytes := pool.indexBytes()
				if minIndex := textV2RewriteBlockCacheMinIndexBytes(); idxBytes < minIndex {
					idxBytes = minIndex
				}
				overhead := pool.entryRetainedBytes + idxBytes + pool.scratchBytes()
				availEntries := entryCount
				if maxBytes > overhead {
					entrySize := int(unsafe.Sizeof(textV2RewriteValidityEntry{}))
					if n := (maxBytes - overhead) / entrySize; n > availEntries {
						availEntries = n
					}
				}
				if availEntries < maxCap {
					maxCap = availEntries
				}
			}
			entries, globalHit = textV2RewriteGlobalEntryPool.getBestFit(entryCount, maxCap)
		}
		if globalHit && pool != nil && pool.cowLease != nil && cap(entries) > entryCount &&
			cowBytes == textV2RewriteValidityEntriesCOWCharge(entryCount) {
			var recErr error
			cowBytes, recErr = pool.reconcileDecodedCOW(cowBytes, cap(entries))
			if recErr != nil {
				textV2RewriteGlobalEntryPool.put(entries)
				entries = nil
				globalHit = false
			}
		}
		if !globalHit {
			entries = make([]textV2RewriteValidityEntry, 0, entryCount)
			if pool != nil && pool.cowLease != nil && cap(entries) > entryCount &&
				cowBytes == textV2RewriteValidityEntriesCOWCharge(entryCount) {
				var recErr error
				cowBytes, recErr = pool.reconcileDecodedCOW(cowBytes, cap(entries))
				if recErr != nil {
					if release != nil {
						release(cowBytes)
					}
					return nil, 0, false, recErr
				}
			}
		}
	}
	return entries, cowBytes, poolable, nil
}

func (cache *textV2RewriteBlockCache) releaseDecoded(cowBytes uint64) {
	if cache == nil || cache.cowLease == nil || cowBytes == 0 {
		return
	}
	if cowBytes >= cache.liveCharge {
		cache.liveCharge = 0
	} else {
		cache.liveCharge -= cowBytes
	}
	_ = cache.resizeCOWLease()
}

func (cache *textV2RewriteBlockCache) lookup(key textV2RewriteBlockKey) (slotIdx int, handle int32, found bool) {
	n := len(cache.slots)
	if n == 0 {
		return -1, 0, false
	}
	mask := uint64(n - 1)
	i := int(hashTextV2RewriteBlockKey(key) & mask)
	for step := 0; step < n; step++ {
		v := cache.slots[i]
		if v == 0 {
			return i, 0, false
		}
		if cache.nodes[v-1].key == key {
			return i, v, true
		}
		i = int((uint64(i) + 1) & mask)
	}
	return -1, 0, false
}

// deleteSlot removes the entry at slot i using Knuth Algorithm R backward-shift
// deletion so linear-probing chains remain intact with zero tombstones.
func (cache *textV2RewriteBlockCache) deleteSlot(i int) {
	n := len(cache.slots)
	if n == 0 {
		return
	}
	mask := uint64(n - 1)
	cache.slots[i] = 0
	for j := int((uint64(i) + 1) & mask); ; j = int((uint64(j) + 1) & mask) {
		v := cache.slots[j]
		if v == 0 {
			return
		}
		home := int(hashTextV2RewriteBlockKey(cache.nodes[v-1].key) & mask)
		var shift bool
		if i <= j {
			shift = home <= i || home > j
		} else {
			shift = home <= i && home > j
		}
		if shift {
			cache.slots[i] = v
			cache.slots[j] = 0
			i = j
		}
	}
}

func (cache *textV2RewriteBlockCache) moveToFrontHandle(h int32) {
	if h == 0 || cache.head == h {
		return
	}
	node := &cache.nodes[h-1]
	if node.prev != 0 {
		cache.nodes[node.prev-1].next = node.next
	}
	if node.next != 0 {
		cache.nodes[node.next-1].prev = node.prev
	}
	if cache.tail == h {
		cache.tail = node.prev
	}
	node.prev = 0
	node.next = cache.head
	if cache.head != 0 {
		cache.nodes[cache.head-1].prev = h
	} else {
		cache.tail = h
	}
	cache.head = h
}

func (cache *textV2RewriteBlockCache) pushFrontHandle(h int32) {
	node := &cache.nodes[h-1]
	node.prev = 0
	node.next = cache.head
	if cache.head != 0 {
		cache.nodes[cache.head-1].prev = h
	} else {
		cache.tail = h
	}
	cache.head = h
}

func (cache *textV2RewriteBlockCache) removeHandle(h int32) {
	node := &cache.nodes[h-1]
	if node.prev != 0 {
		cache.nodes[node.prev-1].next = node.next
	} else if cache.head == h {
		cache.head = node.next
	}
	if node.next != 0 {
		cache.nodes[node.next-1].prev = node.prev
	} else if cache.tail == h {
		cache.tail = node.prev
	}
	node.prev = 0
	node.next = 0
}

func (cache *textV2RewriteBlockCache) evictHandle(h int32) {
	cache.evictHandleWithOptions(h, true, 0)
}

func (cache *textV2RewriteBlockCache) evictHandleWithOptions(h int32, recycle bool, reservedBytes int) {
	if h == 0 {
		return
	}
	node := &cache.nodes[h-1]
	if !node.live {
		return
	}
	if slotIdx, gotH, found := cache.lookup(node.key); found && gotH == h {
		cache.deleteSlot(slotIdx)
	}
	cache.removeHandle(h)
	cache.entryRetainedBytes -= node.entryBytes
	keyKind := node.key.kind
	cowBytes := node.cowBytes
	entries := node.entries
	poolable := node.poolable
	*node = textV2RewriteCachedBlock{next: cache.freeHead}
	cache.freeHead = h
	cache.count--
	cache.evictions++
	cache.syncRetainedBytes()
	if recycle && poolable && (keyKind == textV2RewriteBlockKindNorm || keyKind == textV2RewriteBlockKindDocMap) {
		cache.recycleNormEntriesWithHeadroom(entries, cowBytes, reservedBytes)
	} else {
		if cowBytes > 0 {
			cache.releaseDecoded(cowBytes)
		}
		if poolable && cap(entries) > 0 {
			textV2RewriteGlobalEntryPool.put(entries)
		}
	}
}

func (cache *textV2RewriteBlockCache) evictTail() {
	if cache.tail != 0 {
		cache.evictHandleWithOptions(cache.tail, true, 0)
	}
}

func (cache *textV2RewriteBlockCache) evictTailNoRecycle() {
	if cache.tail != 0 {
		cache.evictHandleWithOptions(cache.tail, false, 0)
	}
}

func (cache *textV2RewriteBlockCache) evictTailFor(reservedBytes int) {
	if cache.tail != 0 {
		cache.evictHandleWithOptions(cache.tail, true, reservedBytes)
	}
}

func (cache *textV2RewriteBlockCache) growSlots(newCap int) error {
	if newCap < textV2RewriteBlockCacheMinSlots {
		newCap = textV2RewriteBlockCacheMinSlots
	}
	slotElemBytes := uint64(unsafe.Sizeof(int32(0)))
	if uint64(newCap) > ^uint64(0)/slotElemBytes {
		return memtable.ErrCOWCapacity
	}
	newCharge := memtable.COWAllocationCharge(uint64(newCap) * slotElemBytes)
	if cache.cowLease != nil {
		for {
			total, ok := textV2RewriteCOWSum(
				cache.baseCharge,
				cache.slotCharge,
				cache.nodeCharge,
				cache.liveCharge,
				cache.normPoolCOWBytes,
				cache.srcCharge,
				newCharge,
			)
			if ok {
				if err := cache.cowLease.Resize(total); err == nil {
					cache.transientCharge = newCharge
					if total > cache.peakCowBytes {
						cache.peakCowBytes = total
					}
					break
				} else if !errors.Is(err, memtable.ErrCOWCapacity) {
					return err
				}
			}
			if cache.dropOnePooledNormSlice() {
				continue
			}
			if cache.tail != 0 {
				cache.evictTailNoRecycle()
				if cache.count == 0 {
					cache.dropIndex()
					newCap = textV2RewriteBlockCacheMinSlots
					newCharge = memtable.COWAllocationCharge(uint64(newCap) * slotElemBytes)
				} else if len(cache.slots) > 0 && (cache.count+1)*4 <= len(cache.slots)*3 {
					// With zero tombstones, evicting down to <= 75% live load
					// restores capacity in-place without rebuilding slots.
					return nil
				}
				continue
			}
			if cache.slots != nil || cache.nodes != nil || cache.slotCharge > 0 || cache.nodeCharge > 0 {
				cache.dropIndex()
				newCap = textV2RewriteBlockCacheMinSlots
				newCharge = memtable.COWAllocationCharge(uint64(newCap) * slotElemBytes)
				continue
			}
			return memtable.ErrCOWCapacity
		}
	}
	newSlots := make([]int32, newCap)
	mask := uint64(newCap - 1)
	for h := cache.head; h != 0; h = cache.nodes[h-1].next {
		k := cache.nodes[h-1].key
		i := int(hashTextV2RewriteBlockKey(k) & mask)
		for newSlots[i] != 0 {
			i = int((uint64(i) + 1) & mask)
		}
		newSlots[i] = h
	}
	cache.slots = newSlots
	cache.slotCharge = newCharge
	cache.transientCharge = 0
	cache.syncRetainedBytes()
	_ = cache.resizeCOWLease()
	return nil
}

func (cache *textV2RewriteBlockCache) growNodes(newCap int) error {
	if newCap < textV2RewriteBlockCacheMinSlots {
		newCap = textV2RewriteBlockCacheMinSlots
	}
	nodeElemBytes := uint64(unsafe.Sizeof(textV2RewriteCachedBlock{}))
	if uint64(newCap) > ^uint64(0)/nodeElemBytes {
		return memtable.ErrCOWCapacity
	}
	newCharge := memtable.COWAllocationCharge(uint64(newCap) * nodeElemBytes)
	if cache.cowLease != nil {
		for {
			total, ok := textV2RewriteCOWSum(
				cache.baseCharge,
				cache.slotCharge,
				cache.nodeCharge,
				cache.liveCharge,
				cache.normPoolCOWBytes,
				cache.srcCharge,
				newCharge,
			)
			if ok {
				if err := cache.cowLease.Resize(total); err == nil {
					cache.transientCharge = newCharge
					if total > cache.peakCowBytes {
						cache.peakCowBytes = total
					}
					break
				} else if !errors.Is(err, memtable.ErrCOWCapacity) {
					return err
				}
			}
			if cache.dropOnePooledNormSlice() {
				continue
			}
			if cache.tail != 0 {
				cache.evictTailNoRecycle()
				// Evicting an entry frees a handle on freeHead, eliminating the
				// need to allocate a larger nodes backing slice.
				if cache.freeHead != 0 {
					return nil
				}
				continue
			}
			if cache.slots != nil || cache.nodes != nil || cache.slotCharge > 0 || cache.nodeCharge > 0 {
				cache.dropIndex()
				newCap = textV2RewriteBlockCacheMinSlots
				newCharge = memtable.COWAllocationCharge(uint64(newCap) * nodeElemBytes)
				continue
			}
			return memtable.ErrCOWCapacity
		}
	}
	newNodes := make([]textV2RewriteCachedBlock, len(cache.nodes), newCap)
	copy(newNodes, cache.nodes)
	cache.nodes = newNodes
	cache.nodeCharge = newCharge
	cache.transientCharge = 0
	cache.syncRetainedBytes()
	_ = cache.resizeCOWLease()
	return nil
}

func (cache *textV2RewriteBlockCache) shouldAdmit(entryBytes int, candFreq uint8, maxBytes int) bool {
	if cache.tail == 0 {
		return true
	}
	minIndex := textV2RewriteBlockCacheMinIndexBytes()
	if entryBytes+cache.scratchBytes()+minIndex > maxBytes {
		return false
	}
	// Admit unconditionally whenever the candidate fits without evicting any
	// resident entry (so cold caches fill immediately).
	slotsCap := len(cache.slots)
	if slotsCap == 0 {
		slotsCap = textV2RewriteBlockCacheMinSlots
	} else if (cache.count+1)*4 > slotsCap*3 {
		slotsCap *= 2
	}
	nodesCap := cap(cache.nodes)
	if cache.freeHead == 0 && len(cache.nodes) == cap(cache.nodes) {
		nodesCap = cap(cache.nodes) * 2
		if nodesCap < textV2RewriteBlockCacheMinSlots {
			nodesCap = textV2RewriteBlockCacheMinSlots
		}
	}
	prospectiveIndex := slotsCap*int(unsafe.Sizeof(int32(0))) +
		nodesCap*int(unsafe.Sizeof(textV2RewriteCachedBlock{}))
	if cache.entryRetainedBytes+entryBytes+prospectiveIndex+cache.scratchBytes() <= maxBytes {
		return true
	}

	// Admitting requires evicting >= 1 resident LRU entry. Walk the minimal
	// tail victims needed to satisfy both byte cap and slot/node headroom, and
	// admit only if candFreq strictly exceeds maxVictimFreq.
	needIndex := cache.indexBytes()
	if needIndex < minIndex {
		needIndex = minIndex
	}
	remainingEntryBytes := cache.entryRetainedBytes
	remainingCount := cache.count
	freedAny := false
	var maxVictimFreq uint8
	for h := cache.tail; h != 0; h = cache.nodes[h-1].prev {
		node := &cache.nodes[h-1]
		if freq := cache.estimateFreq(node.key); freq > maxVictimFreq {
			maxVictimFreq = freq
		}
		remainingEntryBytes -= node.entryBytes
		remainingCount--
		freedAny = true
		idxBytes := needIndex
		if remainingCount == 0 && idxBytes > minIndex {
			idxBytes = minIndex
		}
		bytesFit := remainingEntryBytes+entryBytes+idxBytes+cache.scratchBytes() <= maxBytes
		slotsFit := len(cache.slots) == 0 || (remainingCount+1)*4 <= len(cache.slots)*3
		nodesFit := freedAny || cache.freeHead != 0 || len(cache.nodes) < cap(cache.nodes)
		if bytesFit && slotsFit && nodesFit {
			break
		}
	}
	return candFreq > maxVictimFreq
}

func (cache *textV2RewriteBlockCache) put(key textV2RewriteBlockKey, decoded textV2RewriteDecodedBlock) (bool, error) {
	return cache.putWithAdmit(key, decoded, 0, false)
}

func (cache *textV2RewriteBlockCache) putWithFreq(key textV2RewriteBlockKey, decoded textV2RewriteDecodedBlock, candFreq uint8) (bool, error) {
	return cache.putWithAdmit(key, decoded, candFreq, true)
}

func (cache *textV2RewriteBlockCache) putWithAdmit(key textV2RewriteBlockKey, decoded textV2RewriteDecodedBlock, candFreq uint8, checkAdmit bool) (bool, error) {
	maxBytes := cache.effectiveMaxBytes()
	entryBytes := textV2RewriteValidityEntriesBytes(decoded.entries)

	if _, existingH, found := cache.lookup(key); found {
		node := &cache.nodes[existingH-1]
		if entryBytes+cache.indexBytes()+cache.scratchBytes() > maxBytes {
			cache.evictHandle(existingH)
			if cache.count == 0 && cache.retainedBytes > maxBytes {
				cache.clearNormEntryPool()
				cache.dropIndex()
			}
			return false, nil
		}
		oldCow := node.cowBytes
		oldEntries := node.entries
		oldPoolable := node.poolable
		cache.entryRetainedBytes = cache.entryRetainedBytes - node.entryBytes + entryBytes
		node.entries = decoded.entries
		node.entryBytes = entryBytes
		node.cowBytes = decoded.cowBytes
		node.poolable = decoded.poolable
		cache.moveToFrontHandle(existingH)
		if oldPoolable && (key.kind == textV2RewriteBlockKindNorm || key.kind == textV2RewriteBlockKindDocMap) &&
			cap(oldEntries) > 0 && (cap(decoded.entries) == 0 || &oldEntries[:1][0] != &decoded.entries[:1][0]) {
			cache.recycleNormEntries(oldEntries, oldCow)
		} else if oldCow > 0 {
			cache.releaseDecoded(oldCow)
		}
		cache.trimNormEntryPoolToFit(cache.indexBytes()+cache.scratchBytes(), maxBytes)
		if cache.entryRetainedBytes+cache.indexBytes()+cache.scratchBytes() > maxBytes {
			for cache.tail != 0 && cache.tail != existingH && cache.entryRetainedBytes+cache.indexBytes()+cache.scratchBytes() > maxBytes {
				cache.evictTailNoRecycle()
				cache.trimNormEntryPoolToFit(cache.indexBytes()+cache.scratchBytes(), maxBytes)
			}
		}
		cache.syncRetainedBytes()
		return true, nil
	}

	minIndex := textV2RewriteBlockCacheMinIndexBytes()
	if entryBytes+cache.scratchBytes()+minIndex > maxBytes {
		cache.trimNormEntryPoolToFit(cache.indexBytes()+cache.scratchBytes(), maxBytes)
		for cache.tail != 0 && cache.retainedBytes > maxBytes {
			cache.evictTailNoRecycle()
			cache.trimNormEntryPoolToFit(cache.indexBytes()+cache.scratchBytes(), maxBytes)
		}
		if cache.count == 0 && cache.retainedBytes > maxBytes {
			cache.clearNormEntryPool()
			cache.dropIndex()
		}
		return false, nil
	}

	if checkAdmit && !cache.shouldAdmit(entryBytes, candFreq, maxBytes) {
		cache.bypasses++
		return false, nil
	}

	needIndex := cache.indexBytes()
	if needIndex < minIndex {
		needIndex = minIndex
	}
	cache.trimNormEntryPoolToFit(entryBytes+needIndex+cache.scratchBytes(), maxBytes)
	for cache.tail != 0 && cache.entryRetainedBytes+entryBytes+needIndex+cache.scratchBytes() > maxBytes {
		cache.evictTailFor(entryBytes)
		cache.trimNormEntryPoolToFit(entryBytes+needIndex+cache.scratchBytes(), maxBytes)
	}
	if cache.count == 0 && cache.indexBytes() > minIndex {
		cache.dropIndex()
	}

	// 1. Ensure slots has <= 75% live load before insertion. Backward-shift
	// deletion leaves zero tombstones, so steady-state replacement at 75% load
	// never triggers same-size rebuilds.
	if len(cache.slots) == 0 || (cache.count+1)*4 > len(cache.slots)*3 {
		newCap := len(cache.slots) * 2
		if newCap < textV2RewriteBlockCacheMinSlots {
			newCap = textV2RewriteBlockCacheMinSlots
		}
		if len(cache.slots) > 0 {
			doubledIndex := newCap*int(unsafe.Sizeof(int32(0))) + cap(cache.nodes)*int(unsafe.Sizeof(textV2RewriteCachedBlock{}))
			cache.trimNormEntryPoolToFit(entryBytes+doubledIndex+cache.scratchBytes(), maxBytes)
			for cache.tail != 0 && cache.entryRetainedBytes+entryBytes+doubledIndex+cache.scratchBytes() > maxBytes && (cache.count+1)*4 > len(cache.slots)*3 {
				cache.evictTailFor(entryBytes)
				cache.trimNormEntryPoolToFit(entryBytes+doubledIndex+cache.scratchBytes(), maxBytes)
			}
		}
		if len(cache.slots) == 0 || (cache.count+1)*4 > len(cache.slots)*3 {
			if err := cache.growSlots(newCap); err != nil {
				if errors.Is(err, memtable.ErrCOWCapacity) {
					if cache.count == 0 {
						cache.dropIndex()
					}
					return false, nil
				}
				return false, err
			}
		}
	}

	// 2. Ensure nodes has either a free handle or spare capacity.
	if cache.freeHead == 0 && len(cache.nodes) == cap(cache.nodes) {
		newCap := cap(cache.nodes) * 2
		if newCap < textV2RewriteBlockCacheMinSlots {
			newCap = textV2RewriteBlockCacheMinSlots
		}
		grownIndex := cap(cache.slots)*int(unsafe.Sizeof(int32(0))) + newCap*int(unsafe.Sizeof(textV2RewriteCachedBlock{}))
		cache.trimNormEntryPoolToFit(entryBytes+grownIndex+cache.scratchBytes(), maxBytes)
		if cache.tail != 0 && cache.entryRetainedBytes+entryBytes+grownIndex+cache.scratchBytes() > maxBytes {
			cache.evictTailFor(entryBytes)
			cache.trimNormEntryPoolToFit(entryBytes+grownIndex+cache.scratchBytes(), maxBytes)
		}
		if cache.freeHead == 0 && len(cache.nodes) == cap(cache.nodes) {
			if err := cache.growNodes(newCap); err != nil {
				if errors.Is(err, memtable.ErrCOWCapacity) {
					if cache.count == 0 {
						cache.dropIndex()
					}
					return false, nil
				}
				return false, err
			}
		}
	}

	// Re-check slots/nodes in case growNodes or growSlots triggered dropIndex on
	// an empty cache; guarantee neither slice can grow unadmitted below.
	if len(cache.slots) == 0 {
		if err := cache.growSlots(textV2RewriteBlockCacheMinSlots); err != nil {
			if errors.Is(err, memtable.ErrCOWCapacity) {
				cache.dropIndex()
				return false, nil
			}
			return false, err
		}
	}
	if cache.freeHead == 0 && len(cache.nodes) == cap(cache.nodes) {
		if err := cache.growNodes(textV2RewriteBlockCacheMinSlots); err != nil {
			if errors.Is(err, memtable.ErrCOWCapacity) {
				if cache.count == 0 {
					cache.dropIndex()
				}
				return false, nil
			}
			return false, err
		}
	}
	if len(cache.slots) == 0 || (cache.freeHead == 0 && len(cache.nodes) == cap(cache.nodes)) {
		if cache.count == 0 {
			cache.dropIndex()
		}
		return false, nil
	}

	// Enforce total retention bound including index slices + scratch buffer.
	cache.trimNormEntryPoolToFit(entryBytes+cache.indexBytes()+cache.scratchBytes(), maxBytes)
	for cache.tail != 0 && cache.entryRetainedBytes+entryBytes+cache.indexBytes()+cache.scratchBytes() > maxBytes {
		cache.evictTailFor(entryBytes)
		cache.trimNormEntryPoolToFit(entryBytes+cache.indexBytes()+cache.scratchBytes(), maxBytes)
	}
	if cache.entryRetainedBytes+entryBytes+cache.indexBytes()+cache.scratchBytes() > maxBytes {
		if cache.count == 0 {
			cache.clearNormEntryPool()
			cache.dropIndex()
		}
		return false, nil
	}

	var h int32
	if cache.freeHead != 0 {
		h = cache.freeHead
		cache.freeHead = cache.nodes[h-1].next
	} else {
		cache.nodes = append(cache.nodes, textV2RewriteCachedBlock{})
		h = int32(len(cache.nodes))
	}
	cache.nodes[h-1] = textV2RewriteCachedBlock{
		key:        key,
		entries:    decoded.entries,
		entryBytes: entryBytes,
		cowBytes:   decoded.cowBytes,
		live:       true,
		poolable:   decoded.poolable,
	}
	slotIdx, _, _ := cache.lookup(key)
	cache.slots[slotIdx] = h
	cache.count++
	cache.pushFrontHandle(h)
	cache.entryRetainedBytes += entryBytes
	cache.syncRetainedBytes()
	return true, nil
}

func (cache *textV2RewriteBlockCache) readerForRoot(snap *backenddb.Snapshot, catalog *collectionCatalog, kind textV2RewriteBlockKind, rootName string) *backenddb.SnapshotRootReader {
	var initFlag *bool
	var readerPtr **backenddb.SnapshotRootReader
	if kind == textV2RewriteBlockKindNorm {
		initFlag = &cache.normReaderInit
		readerPtr = &cache.normReader
	} else {
		initFlag = &cache.docMapReaderInit
		readerPtr = &cache.docMapReader
	}
	if !*initFlag {
		*initFlag = true
		if snap != nil && catalog != nil && len(catalog.overlayRootIDs(rootName)) == 0 {
			if rootID := catalog.rootID(rootName); rootID != 0 {
				if r, rErr := snap.NativeReaderAtRoot(rootID); rErr == nil {
					*readerPtr = &r
				}
			}
		}
	}
	return *readerPtr
}

func (cache *textV2RewriteBlockCache) getLegacyBlockRaw(snap *backenddb.Snapshot, catalog *collectionCatalog, kind textV2RewriteBlockKind, rootName string, key []byte) ([]byte, bool, error) {
	reader := cache.readerForRoot(snap, catalog, kind, rootName)
	var raw []byte
	var found bool
	var err error
	if reader != nil {
		raw, err = reader.GetAppend(key, cache.rawScratch[:0])
		if errors.Is(err, tree.ErrKeyNotFound) {
			err = nil
			found = false
			raw = cache.rawScratch[:0]
		} else if err == nil {
			found = true
		}
	} else {
		raw, found, err = collectionGetAppendAtCatalogRoot(snap, catalog, rootName, key, cache.rawScratch[:0])
	}
	maxBytes := cache.effectiveMaxBytes()
	// Retain rawScratch only when it fits comfortably within the cache byte cap
	// (<= maxBytes/4 so cached validity blocks retain >= 75% of the budget).
	// Evict BEFORE assigning cache.rawScratch so intermediate evictHandle ->
	// syncRetainedBytes() calls never observe an over-cap total and inflate peakBytes.
	if raw != nil && cap(raw) <= maxBytes/4 {
		newScratchBytes := cap(raw)
		cache.trimNormEntryPoolToFit(cache.indexBytes()+newScratchBytes, maxBytes)
		for cache.tail != 0 && cache.entryRetainedBytes+cache.indexBytes()+newScratchBytes > maxBytes {
			cache.evictTailNoRecycle()
			cache.trimNormEntryPoolToFit(cache.indexBytes()+newScratchBytes, maxBytes)
		}
		if cache.count == 0 && cache.entryRetainedBytes+cache.indexBytes()+newScratchBytes > maxBytes {
			cache.clearNormEntryPool()
			cache.dropIndex()
		}
		if cache.entryRetainedBytes+cache.indexBytes()+newScratchBytes <= maxBytes {
			cache.rawScratch = raw[:0]
		} else {
			cache.rawScratch = nil
		}
		cache.syncRetainedBytes()
	} else {
		cache.rawScratch = nil
		cache.syncRetainedBytes()
	}
	return raw, found, err
}

func textV2RewriteValidityEntrySliceBytes(entryCount uint64) (int, bool) {
	const elemBytes = uint64(unsafe.Sizeof(textV2RewriteValidityEntry{}))
	const maxInt = uint64(int(^uint(0) >> 1))
	if entryCount > maxInt/elemBytes {
		return 0, false
	}
	return int(entryCount * elemBytes), true
}

func (cache *textV2RewriteBlockCache) shouldAdmitEntryCount(entryCount uint64, candFreq uint8) (admit bool, oversized bool, maxBytes int) {
	maxBytes = cache.effectiveMaxBytes()
	minIndex := textV2RewriteBlockCacheMinIndexBytes()
	scratch := cache.scratchBytes()
	entryBytes, ok := textV2RewriteValidityEntrySliceBytes(entryCount)
	if !ok || maxBytes < minIndex || scratch > maxBytes-minIndex || entryBytes > maxBytes-minIndex-scratch {
		return false, true, maxBytes
	}
	return cache.shouldAdmit(entryBytes, candFreq, maxBytes), false, maxBytes
}

func (cache *textV2RewriteBlockCache) finishOversizedUnadmitted(maxBytes int) {
	for cache.tail != 0 && cache.retainedBytes > maxBytes {
		cache.evictTail()
	}
	if cache.count == 0 && cache.retainedBytes > maxBytes {
		cache.dropIndex()
	}
}

func parseTextV2RewriteNormBlockHeader(raw []byte) (cur textCursor, blockStart uint64, blockSize, fieldCount uint32, entryCount uint64, err error) {
	cur, err = textV2ValueCursor(raw, textV2NormBlockValueVersion, "norm block")
	if err != nil {
		return textCursor{}, 0, 0, 0, 0, err
	}
	blockStart, err = cur.readUvarint()
	if err != nil {
		return textCursor{}, 0, 0, 0, 0, errMalformedTextStorage("text-v2 norm block start: %v", err)
	}
	blockSizeRaw, err := cur.readUvarint()
	if err != nil {
		return textCursor{}, 0, 0, 0, 0, errMalformedTextStorage("text-v2 norm block size: %v", err)
	}
	fieldCountRaw, err := cur.readUvarint()
	if err != nil {
		return textCursor{}, 0, 0, 0, 0, errMalformedTextStorage("text-v2 norm field count: %v", err)
	}
	entryCount, err = cur.readUvarint()
	if err != nil {
		return textCursor{}, 0, 0, 0, 0, errMalformedTextStorage("text-v2 norm entry count: %v", err)
	}
	if entryCount > uint64(cur.remaining()+1) {
		return textCursor{}, 0, 0, 0, 0, errMalformedTextStorage("text-v2 norm entry count too large")
	}
	blockSize = checkedTextUint32(blockSizeRaw)
	fieldCount = checkedTextUint32(fieldCountRaw)
	if err := validateTextV2BlockHeader(blockStart, blockSizeRaw, blockSize, "norm"); err != nil {
		return textCursor{}, 0, 0, 0, 0, err
	}
	if uint64(fieldCount) != fieldCountRaw || fieldCount == 0 {
		return textCursor{}, 0, 0, 0, 0, errMalformedTextStorage("text-v2 norm field count invalid")
	}
	if entryCount > 0 && fieldCountRaw > 0 && entryCount > uint64(cur.remaining())/fieldCountRaw {
		return textCursor{}, 0, 0, 0, 0, errMalformedTextStorage("text-v2 norm field count exceeds remaining payload")
	}
	if entryCount > uint64(int(^uint(0)>>1)) || entryCount*fieldCountRaw > uint64(int(^uint(0)>>1)) {
		return textCursor{}, 0, 0, 0, 0, errMalformedTextStorage("text-v2 norm block too large")
	}
	return cur, blockStart, blockSize, fieldCount, entryCount, nil
}

func decodeTextV2RewriteNormBlock(raw []byte) (textV2RewriteDecodedBlock, error) {
	return decodeTextV2RewriteNormBlockWithAdmit(raw, nil, nil)
}

func decodeTextV2RewriteNormBlockWithAdmit(raw []byte, reserve func(int) (uint64, error), release func(uint64)) (_ textV2RewriteDecodedBlock, retErr error) {
	return decodeTextV2RewriteNormBlockWithAdmitPool(raw, reserve, release, nil)
}

func decodeTextV2RewriteNormBlockWithAdmitPool(raw []byte, reserve func(int) (uint64, error), release func(uint64), pool *textV2RewriteBlockCache) (_ textV2RewriteDecodedBlock, retErr error) {
	cur, blockStart, blockSize, fieldCount, entryCount, err := parseTextV2RewriteNormBlockHeader(raw)
	if err != nil {
		return textV2RewriteDecodedBlock{}, err
	}
	entries, cowBytes, poolable, err := acquireTextV2RewriteEntries(int(entryCount), reserve, release, pool)
	if err != nil {
		return textV2RewriteDecodedBlock{}, err
	}
	if reserve != nil {
		defer func() {
			if retErr != nil {
				if pool != nil && poolable {
					pool.recycleNormEntries(entries, cowBytes)
				} else if release != nil {
					release(cowBytes)
				}
			}
		}()
	}
	var prev uint64
	for i := uint64(0); i < entryCount; i++ {
		ordinal, err := cur.readUvarint()
		if err != nil {
			return textV2RewriteDecodedBlock{}, errMalformedTextStorage("text-v2 norm entry[%d] ordinal: %v", i, err)
		}
		generation, err := cur.readUvarint()
		if err != nil {
			return textV2RewriteDecodedBlock{}, errMalformedTextStorage("text-v2 norm entry[%d] generation: %v", i, err)
		}
		if cur.remaining() == 0 {
			return textV2RewriteDecodedBlock{}, errMalformedTextStorage("text-v2 norm entry[%d] missing flags", i)
		}
		flags := cur.buf[cur.pos]
		cur.pos++
		if err := validateTextV2BlockEntry(blockStart, blockSize, ordinal, generation, flags, prev, i, "norm"); err != nil {
			return textV2RewriteDecodedBlock{}, err
		}
		for j := uint32(0); j < fieldCount; j++ {
			length, err := cur.readUvarint()
			if err != nil {
				return textV2RewriteDecodedBlock{}, errMalformedTextStorage("text-v2 norm entry[%d] field[%d] length: %v", i, j, err)
			}
			if uint64(checkedTextUint32(length)) != length {
				return textV2RewriteDecodedBlock{}, errMalformedTextStorage("text-v2 norm entry[%d] field[%d] length overflows uint32", i, j)
			}
		}
		entries = append(entries, textV2RewriteValidityEntry{Ordinal: ordinal, Generation: generation, Flags: flags})
		prev = ordinal
	}
	if cur.remaining() != 0 {
		return textV2RewriteDecodedBlock{}, errMalformedTextStorage("text-v2 norm trailing bytes")
	}
	return textV2RewriteDecodedBlock{
		blockStart: blockStart,
		blockSize:  blockSize,
		fieldCount: fieldCount,
		entries:    entries,
		cowBytes:   cowBytes,
		poolable:   poolable,
	}, nil
}

func scanTextV2RewriteNormEntryUnadmitted(raw []byte, targetOrdinal uint64) (blockStart uint64, blockSize, fieldCount uint32, entry textV2RewriteValidityEntry, found bool, err error) {
	cur, blockStart, blockSize, fieldCount, entryCount, err := parseTextV2RewriteNormBlockHeader(raw)
	if err != nil {
		return 0, 0, 0, textV2RewriteValidityEntry{}, false, err
	}
	var matchedEntry textV2RewriteValidityEntry
	var matched bool
	var prev uint64
	for i := uint64(0); i < entryCount; i++ {
		ordinal, err := cur.readUvarint()
		if err != nil {
			return 0, 0, 0, textV2RewriteValidityEntry{}, false, errMalformedTextStorage("text-v2 norm entry[%d] ordinal: %v", i, err)
		}
		generation, err := cur.readUvarint()
		if err != nil {
			return 0, 0, 0, textV2RewriteValidityEntry{}, false, errMalformedTextStorage("text-v2 norm entry[%d] generation: %v", i, err)
		}
		if cur.remaining() == 0 {
			return 0, 0, 0, textV2RewriteValidityEntry{}, false, errMalformedTextStorage("text-v2 norm entry[%d] missing flags", i)
		}
		flags := cur.buf[cur.pos]
		cur.pos++
		if err := validateTextV2BlockEntry(blockStart, blockSize, ordinal, generation, flags, prev, i, "norm"); err != nil {
			return 0, 0, 0, textV2RewriteValidityEntry{}, false, err
		}
		for j := uint32(0); j < fieldCount; j++ {
			length, err := cur.readUvarint()
			if err != nil {
				return 0, 0, 0, textV2RewriteValidityEntry{}, false, errMalformedTextStorage("text-v2 norm entry[%d] field[%d] length: %v", i, j, err)
			}
			if uint64(checkedTextUint32(length)) != length {
				return 0, 0, 0, textV2RewriteValidityEntry{}, false, errMalformedTextStorage("text-v2 norm entry[%d] field[%d] length overflows uint32", i, j)
			}
		}
		if ordinal == targetOrdinal {
			matchedEntry = textV2RewriteValidityEntry{Ordinal: ordinal, Generation: generation, Flags: flags}
			matched = true
		}
		prev = ordinal
	}
	if cur.remaining() != 0 {
		return 0, 0, 0, textV2RewriteValidityEntry{}, false, errMalformedTextStorage("text-v2 norm trailing bytes")
	}
	return blockStart, blockSize, fieldCount, matchedEntry, matched, nil
}

func parseTextV2RewriteDocMapBlockHeader(raw []byte) (cur textCursor, blockStart uint64, blockSize uint32, entryCount uint64, err error) {
	cur, err = textV2ValueCursor(raw, textV2DocMapValueVersion, "docmap block")
	if err != nil {
		return textCursor{}, 0, 0, 0, err
	}
	blockStart, err = cur.readUvarint()
	if err != nil {
		return textCursor{}, 0, 0, 0, errMalformedTextStorage("text-v2 docmap block start: %v", err)
	}
	blockSizeRaw, err := cur.readUvarint()
	if err != nil {
		return textCursor{}, 0, 0, 0, errMalformedTextStorage("text-v2 docmap block size: %v", err)
	}
	entryCount, err = cur.readUvarint()
	if err != nil {
		return textCursor{}, 0, 0, 0, errMalformedTextStorage("text-v2 docmap entry count: %v", err)
	}
	if entryCount > uint64(cur.remaining()+1) {
		return textCursor{}, 0, 0, 0, errMalformedTextStorage("text-v2 docmap entry count too large")
	}
	blockSize = checkedTextUint32(blockSizeRaw)
	if err := validateTextV2BlockHeader(blockStart, blockSizeRaw, blockSize, "docmap"); err != nil {
		return textCursor{}, 0, 0, 0, err
	}
	if entryCount > uint64(int(^uint(0)>>1)) {
		return textCursor{}, 0, 0, 0, errMalformedTextStorage("text-v2 docmap block too large")
	}
	return cur, blockStart, blockSize, entryCount, nil
}

func decodeTextV2RewriteDocMapBlock(raw []byte) (textV2RewriteDecodedBlock, error) {
	return decodeTextV2RewriteDocMapBlockWithAdmit(raw, nil, nil)
}

func decodeTextV2RewriteDocMapBlockWithAdmit(raw []byte, reserve func(int) (uint64, error), release func(uint64)) (_ textV2RewriteDecodedBlock, retErr error) {
	return decodeTextV2RewriteDocMapBlockWithAdmitPool(raw, reserve, release, nil)
}

func decodeTextV2RewriteDocMapBlockWithAdmitPool(raw []byte, reserve func(int) (uint64, error), release func(uint64), pool *textV2RewriteBlockCache) (_ textV2RewriteDecodedBlock, retErr error) {
	cur, blockStart, blockSize, entryCount, err := parseTextV2RewriteDocMapBlockHeader(raw)
	if err != nil {
		return textV2RewriteDecodedBlock{}, err
	}
	entries, cowBytes, poolable, err := acquireTextV2RewriteEntries(int(entryCount), reserve, release, pool)
	if err != nil {
		return textV2RewriteDecodedBlock{}, err
	}
	if reserve != nil {
		defer func() {
			if retErr != nil {
				if pool != nil && poolable {
					pool.recycleNormEntries(entries, cowBytes)
				} else if release != nil {
					release(cowBytes)
				}
			}
		}()
	}
	var prev uint64
	for i := uint64(0); i < entryCount; i++ {
		ordinal, err := cur.readUvarint()
		if err != nil {
			return textV2RewriteDecodedBlock{}, errMalformedTextStorage("text-v2 docmap entry[%d] ordinal: %v", i, err)
		}
		generation, err := cur.readUvarint()
		if err != nil {
			return textV2RewriteDecodedBlock{}, errMalformedTextStorage("text-v2 docmap entry[%d] generation: %v", i, err)
		}
		if cur.remaining() == 0 {
			return textV2RewriteDecodedBlock{}, errMalformedTextStorage("text-v2 docmap entry[%d] missing flags", i)
		}
		flags := cur.buf[cur.pos]
		cur.pos++
		documentID, err := cur.readBytes()
		if err != nil {
			return textV2RewriteDecodedBlock{}, errMalformedTextStorage("text-v2 docmap entry[%d] document id: %v", i, err)
		}
		if err := validateTextV2BlockEntry(blockStart, blockSize, ordinal, generation, flags, prev, i, "docmap"); err != nil {
			return textV2RewriteDecodedBlock{}, err
		}
		if len(documentID) == 0 {
			return textV2RewriteDecodedBlock{}, errMalformedTextStorage("text-v2 docmap entry[%d] missing document id", i)
		}
		entries = append(entries, textV2RewriteValidityEntry{Ordinal: ordinal, Generation: generation, Flags: flags})
		prev = ordinal
	}
	if cur.remaining() != 0 {
		return textV2RewriteDecodedBlock{}, errMalformedTextStorage("text-v2 docmap trailing bytes")
	}
	return textV2RewriteDecodedBlock{
		blockStart: blockStart,
		blockSize:  blockSize,
		entries:    entries,
		cowBytes:   cowBytes,
		poolable:   poolable,
	}, nil
}

func scanTextV2RewriteDocMapEntryUnadmitted(raw []byte, targetOrdinal uint64) (blockStart uint64, blockSize uint32, entry textV2RewriteValidityEntry, found bool, err error) {
	cur, blockStart, blockSize, entryCount, err := parseTextV2RewriteDocMapBlockHeader(raw)
	if err != nil {
		return 0, 0, textV2RewriteValidityEntry{}, false, err
	}
	var matchedEntry textV2RewriteValidityEntry
	var matched bool
	var prev uint64
	for i := uint64(0); i < entryCount; i++ {
		ordinal, err := cur.readUvarint()
		if err != nil {
			return 0, 0, textV2RewriteValidityEntry{}, false, errMalformedTextStorage("text-v2 docmap entry[%d] ordinal: %v", i, err)
		}
		generation, err := cur.readUvarint()
		if err != nil {
			return 0, 0, textV2RewriteValidityEntry{}, false, errMalformedTextStorage("text-v2 docmap entry[%d] generation: %v", i, err)
		}
		if cur.remaining() == 0 {
			return 0, 0, textV2RewriteValidityEntry{}, false, errMalformedTextStorage("text-v2 docmap entry[%d] missing flags", i)
		}
		flags := cur.buf[cur.pos]
		cur.pos++
		documentID, err := cur.readBytes()
		if err != nil {
			return 0, 0, textV2RewriteValidityEntry{}, false, errMalformedTextStorage("text-v2 docmap entry[%d] document id: %v", i, err)
		}
		if err := validateTextV2BlockEntry(blockStart, blockSize, ordinal, generation, flags, prev, i, "docmap"); err != nil {
			return 0, 0, textV2RewriteValidityEntry{}, false, err
		}
		if len(documentID) == 0 {
			return 0, 0, textV2RewriteValidityEntry{}, false, errMalformedTextStorage("text-v2 docmap entry[%d] missing document id", i)
		}
		if ordinal == targetOrdinal {
			matchedEntry = textV2RewriteValidityEntry{Ordinal: ordinal, Generation: generation, Flags: flags}
			matched = true
		}
		prev = ordinal
	}
	if cur.remaining() != 0 {
		return 0, 0, textV2RewriteValidityEntry{}, false, errMalformedTextStorage("text-v2 docmap trailing bytes")
	}
	return blockStart, blockSize, matchedEntry, matched, nil
}

type textV2RewriteMissResult struct {
	decoded    textV2RewriteDecodedBlock
	blockStart uint64
	blockSize  uint32
	fieldCount uint32
	entry      textV2RewriteValidityEntry
	entryFound bool
	admit      bool
	oversized  bool
	maxBytes   int
}

func (cache *textV2RewriteBlockCache) normEntryNativeMiss(
	catalog *collectionCatalog,
	rootName string,
	blockKey []byte,
	ordinal uint64,
	candFreq uint8,
) (res textV2RewriteMissResult, found bool, err error) {
	defer cache.releaseSource()
	found, err = catalog.nativeText.withRecordAdmitted(rootName, blockKey, cache.reserveSource, func(raw []byte) error {
		_, _, _, _, entryCount, hdrErr := parseTextV2RewriteNormBlockHeader(raw)
		if hdrErr != nil {
			return hdrErr
		}
		res.admit, res.oversized, res.maxBytes = cache.shouldAdmitEntryCount(entryCount, candFreq)
		if !res.admit {
			var scanErr error
			res.blockStart, res.blockSize, res.fieldCount, res.entry, res.entryFound, scanErr = scanTextV2RewriteNormEntryUnadmitted(raw, ordinal)
			return scanErr
		}
		var decodeErr error
		res.decoded, decodeErr = decodeTextV2RewriteNormBlockWithAdmitPool(raw, cache.reserveDecoded, cache.releaseDecoded, cache)
		if decodeErr != nil {
			return decodeErr
		}
		res.blockStart = res.decoded.blockStart
		res.blockSize = res.decoded.blockSize
		res.fieldCount = res.decoded.fieldCount
		return nil
	})
	return res, found, err
}

func (cache *textV2RewriteBlockCache) docMapEntryNativeMiss(
	catalog *collectionCatalog,
	rootName string,
	blockKey []byte,
	ordinal uint64,
	candFreq uint8,
) (res textV2RewriteMissResult, found bool, err error) {
	defer cache.releaseSource()
	found, err = catalog.nativeText.withRecordAdmitted(rootName, blockKey, cache.reserveSource, func(raw []byte) error {
		_, _, _, entryCount, hdrErr := parseTextV2RewriteDocMapBlockHeader(raw)
		if hdrErr != nil {
			return hdrErr
		}
		res.admit, res.oversized, res.maxBytes = cache.shouldAdmitEntryCount(entryCount, candFreq)
		if !res.admit {
			var scanErr error
			res.blockStart, res.blockSize, res.entry, res.entryFound, scanErr = scanTextV2RewriteDocMapEntryUnadmitted(raw, ordinal)
			return scanErr
		}
		var decodeErr error
		res.decoded, decodeErr = decodeTextV2RewriteDocMapBlockWithAdmitPool(raw, cache.reserveDecoded, cache.releaseDecoded, cache)
		if decodeErr != nil {
			return decodeErr
		}
		res.blockStart = res.decoded.blockStart
		res.blockSize = res.decoded.blockSize
		return nil
	})
	return res, found, err
}

func (cache *textV2RewriteBlockCache) normBlockAt(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, blockStart uint64) ([]textV2RewriteValidityEntry, uint64, bool, error) {
	if blockStart == 0 {
		return nil, 0, false, errMalformedTextStorage("text-v2 invalid norm block start")
	}
	key := textV2RewriteBlockKey{kind: textV2RewriteBlockKindNorm, blockStart: blockStart}
	candFreq := cache.noteAccess(key)
	if _, h, ok := cache.lookup(key); ok {
		cache.hits++
		cache.moveToFrontHandle(h)
		return cache.nodes[h-1].entries, 0, true, nil
	}
	cache.misses++
	blockKey := cache.encodeBlockKey(blockStart)
	var decoded textV2RewriteDecodedBlock
	if catalog != nil && catalog.nativeText != nil {
		found, err := func() (bool, error) {
			defer cache.releaseSource()
			return catalog.nativeText.withRecordAdmitted(ctx.normBlocksRootName, blockKey, cache.reserveSource, func(raw []byte) error {
				var decodeErr error
				decoded, decodeErr = decodeTextV2RewriteNormBlockWithAdmitPool(raw, cache.reserveDecoded, cache.releaseDecoded, cache)
				return decodeErr
			})
		}()
		if err != nil {
			return nil, 0, false, err
		}
		if !found {
			return nil, 0, false, errMalformedTextStorage("missing text-v2 norm block %d", blockStart)
		}
	} else {
		raw, found, err := cache.getLegacyBlockRaw(snap, catalog, textV2RewriteBlockKindNorm, ctx.normBlocksRootName, blockKey)
		if err != nil {
			return nil, 0, false, err
		}
		if !found {
			return nil, 0, false, errMalformedTextStorage("missing text-v2 norm block %d", blockStart)
		}
		decoded, err = decodeTextV2RewriteNormBlockWithAdmitPool(raw, cache.reserveDecoded, cache.releaseDecoded, cache)
		if err != nil {
			return nil, 0, false, err
		}
	}
	if decoded.blockStart != blockStart || decoded.blockSize != textV2DefaultNormBlockSize || decoded.fieldCount != uint32(len(ctx.fieldNames)) {
		cache.recycleNormEntries(decoded.entries, decoded.cowBytes)
		return nil, 0, false, errMalformedTextStorage("text-v2 norm block key/value mismatch")
	}
	cached, err := cache.putWithFreq(key, decoded, candFreq)
	if err != nil {
		cache.recycleNormEntries(decoded.entries, decoded.cowBytes)
		return nil, 0, false, err
	}
	return decoded.entries, decoded.cowBytes, cached, nil
}

func (cache *textV2RewriteBlockCache) normEntry(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, ordinal uint64) (textV2RewriteValidityEntry, bool, error) {
	blockStart := textV2OrdinalBlockStart(ordinal, textV2DefaultNormBlockSize)
	if blockStart == 0 {
		return textV2RewriteValidityEntry{}, false, errMalformedTextStorage("text-v2 invalid norm ordinal %d", ordinal)
	}
	key := textV2RewriteBlockKey{kind: textV2RewriteBlockKindNorm, blockStart: blockStart}
	candFreq := cache.noteAccess(key)
	if _, h, ok := cache.lookup(key); ok {
		cache.hits++
		cache.moveToFrontHandle(h)
		entry, found := findTextV2RewriteValidityEntry(cache.nodes[h-1].entries, ordinal)
		if !found {
			return textV2RewriteValidityEntry{}, false, errMalformedTextStorage("missing text-v2 norm entry for ordinal %d", ordinal)
		}
		if entry.Ordinal >= ctx.status.NextOrdinal || entry.Generation > ctx.status.NormGeneration {
			return textV2RewriteValidityEntry{}, false, errMalformedTextStorage("text-v2 norm entry outside status snapshot")
		}
		return entry, true, nil
	}
	cache.misses++
	blockKey := cache.encodeBlockKey(blockStart)

	var res textV2RewriteMissResult
	if catalog != nil && catalog.nativeText != nil {
		var blockFound bool
		var err error
		res, blockFound, err = cache.normEntryNativeMiss(catalog, ctx.normBlocksRootName, blockKey, ordinal, candFreq)
		if err != nil {
			return textV2RewriteValidityEntry{}, false, err
		}
		if !blockFound {
			return textV2RewriteValidityEntry{}, false, errMalformedTextStorage("missing text-v2 norm block %d", blockStart)
		}
	} else {
		raw, blockFound, err := cache.getLegacyBlockRaw(snap, catalog, textV2RewriteBlockKindNorm, ctx.normBlocksRootName, blockKey)
		if err != nil {
			return textV2RewriteValidityEntry{}, false, err
		}
		if !blockFound {
			return textV2RewriteValidityEntry{}, false, errMalformedTextStorage("missing text-v2 norm block %d", blockStart)
		}
		_, _, _, _, entryCount, err := parseTextV2RewriteNormBlockHeader(raw)
		if err != nil {
			return textV2RewriteValidityEntry{}, false, err
		}
		res.admit, res.oversized, res.maxBytes = cache.shouldAdmitEntryCount(entryCount, candFreq)
		if !res.admit {
			res.blockStart, res.blockSize, res.fieldCount, res.entry, res.entryFound, err = scanTextV2RewriteNormEntryUnadmitted(raw, ordinal)
			if err != nil {
				return textV2RewriteValidityEntry{}, false, err
			}
		} else {
			res.decoded, err = decodeTextV2RewriteNormBlockWithAdmitPool(raw, cache.reserveDecoded, cache.releaseDecoded, cache)
			if err != nil {
				return textV2RewriteValidityEntry{}, false, err
			}
			res.blockStart = res.decoded.blockStart
			res.blockSize = res.decoded.blockSize
			res.fieldCount = res.decoded.fieldCount
		}
	}
	if res.blockStart != blockStart || res.blockSize != textV2DefaultNormBlockSize || res.fieldCount != uint32(len(ctx.fieldNames)) {
		if res.admit {
			cache.recycleNormEntries(res.decoded.entries, res.decoded.cowBytes)
		}
		return textV2RewriteValidityEntry{}, false, errMalformedTextStorage("text-v2 norm block key/value mismatch")
	}
	var entry textV2RewriteValidityEntry
	var found bool
	if !res.admit {
		if res.oversized {
			cache.finishOversizedUnadmitted(res.maxBytes)
		} else {
			cache.bypasses++
		}
		entry, found = res.entry, res.entryFound
	} else {
		cached, err := cache.putWithFreq(key, res.decoded, candFreq)
		if err != nil {
			cache.recycleNormEntries(res.decoded.entries, res.decoded.cowBytes)
			return textV2RewriteValidityEntry{}, false, err
		}
		entry, found = findTextV2RewriteValidityEntry(res.decoded.entries, ordinal)
		if !cached {
			cache.recycleNormEntries(res.decoded.entries, res.decoded.cowBytes)
		}
	}
	if !found {
		return textV2RewriteValidityEntry{}, false, errMalformedTextStorage("missing text-v2 norm entry for ordinal %d", ordinal)
	}
	if entry.Ordinal >= ctx.status.NextOrdinal || entry.Generation > ctx.status.NormGeneration {
		return textV2RewriteValidityEntry{}, false, errMalformedTextStorage("text-v2 norm entry outside status snapshot")
	}
	return entry, true, nil
}

func (cache *textV2RewriteBlockCache) docMapBlockAt(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, blockStart uint64) ([]textV2RewriteValidityEntry, uint64, bool, error) {
	if blockStart == 0 {
		return nil, 0, false, errMalformedTextStorage("text-v2 invalid docmap block start")
	}
	key := textV2RewriteBlockKey{kind: textV2RewriteBlockKindDocMap, blockStart: blockStart}
	candFreq := cache.noteAccess(key)
	if _, h, ok := cache.lookup(key); ok {
		cache.hits++
		cache.moveToFrontHandle(h)
		return cache.nodes[h-1].entries, 0, true, nil
	}
	cache.misses++
	blockKey := cache.encodeBlockKey(blockStart)
	var decoded textV2RewriteDecodedBlock
	if catalog != nil && catalog.nativeText != nil {
		found, err := func() (bool, error) {
			defer cache.releaseSource()
			return catalog.nativeText.withRecordAdmitted(ctx.docMapRootName, blockKey, cache.reserveSource, func(raw []byte) error {
				var decodeErr error
				decoded, decodeErr = decodeTextV2RewriteDocMapBlockWithAdmitPool(raw, cache.reserveDecoded, cache.releaseDecoded, cache)
				return decodeErr
			})
		}()
		if err != nil {
			return nil, 0, false, err
		}
		if !found {
			return nil, 0, false, errMalformedTextStorage("missing text-v2 docmap block %d", blockStart)
		}
	} else {
		raw, found, err := cache.getLegacyBlockRaw(snap, catalog, textV2RewriteBlockKindDocMap, ctx.docMapRootName, blockKey)
		if err != nil {
			return nil, 0, false, err
		}
		if !found {
			return nil, 0, false, errMalformedTextStorage("missing text-v2 docmap block %d", blockStart)
		}
		decoded, err = decodeTextV2RewriteDocMapBlockWithAdmitPool(raw, cache.reserveDecoded, cache.releaseDecoded, cache)
		if err != nil {
			return nil, 0, false, err
		}
	}
	if decoded.blockStart != blockStart || decoded.blockSize != textV2DefaultDocMapBlockSize {
		cache.releaseOrRecycleDecoded(decoded)
		return nil, 0, false, errMalformedTextStorage("text-v2 docmap block key/value mismatch")
	}
	cached, err := cache.putWithFreq(key, decoded, candFreq)
	if err != nil {
		cache.releaseOrRecycleDecoded(decoded)
		return nil, 0, false, err
	}
	return decoded.entries, decoded.cowBytes, cached, nil
}

func (cache *textV2RewriteBlockCache) docMapEntry(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, ordinal uint64) (textV2RewriteValidityEntry, bool, error) {
	blockStart := textV2OrdinalBlockStart(ordinal, textV2DefaultDocMapBlockSize)
	if blockStart == 0 {
		return textV2RewriteValidityEntry{}, false, errMalformedTextStorage("text-v2 invalid docmap ordinal %d", ordinal)
	}
	key := textV2RewriteBlockKey{kind: textV2RewriteBlockKindDocMap, blockStart: blockStart}
	candFreq := cache.noteAccess(key)
	if _, h, ok := cache.lookup(key); ok {
		cache.hits++
		cache.moveToFrontHandle(h)
		entry, found := findTextV2RewriteValidityEntry(cache.nodes[h-1].entries, ordinal)
		if !found {
			return textV2RewriteValidityEntry{}, false, errMalformedTextStorage("missing text-v2 docmap entry for ordinal %d", ordinal)
		}
		if entry.Ordinal >= ctx.status.NextOrdinal || entry.Generation > ctx.status.DocMapGeneration {
			return textV2RewriteValidityEntry{}, false, errMalformedTextStorage("text-v2 docmap entry outside status snapshot")
		}
		return entry, true, nil
	}
	cache.misses++
	blockKey := cache.encodeBlockKey(blockStart)

	var res textV2RewriteMissResult
	if catalog != nil && catalog.nativeText != nil {
		var blockFound bool
		var err error
		res, blockFound, err = cache.docMapEntryNativeMiss(catalog, ctx.docMapRootName, blockKey, ordinal, candFreq)
		if err != nil {
			return textV2RewriteValidityEntry{}, false, err
		}
		if !blockFound {
			return textV2RewriteValidityEntry{}, false, errMalformedTextStorage("missing text-v2 docmap block %d", blockStart)
		}
	} else {
		raw, blockFound, err := cache.getLegacyBlockRaw(snap, catalog, textV2RewriteBlockKindDocMap, ctx.docMapRootName, blockKey)
		if err != nil {
			return textV2RewriteValidityEntry{}, false, err
		}
		if !blockFound {
			return textV2RewriteValidityEntry{}, false, errMalformedTextStorage("missing text-v2 docmap block %d", blockStart)
		}
		_, _, _, entryCount, err := parseTextV2RewriteDocMapBlockHeader(raw)
		if err != nil {
			return textV2RewriteValidityEntry{}, false, err
		}
		res.admit, res.oversized, res.maxBytes = cache.shouldAdmitEntryCount(entryCount, candFreq)
		if !res.admit {
			res.blockStart, res.blockSize, res.entry, res.entryFound, err = scanTextV2RewriteDocMapEntryUnadmitted(raw, ordinal)
			if err != nil {
				return textV2RewriteValidityEntry{}, false, err
			}
		} else {
			res.decoded, err = decodeTextV2RewriteDocMapBlockWithAdmitPool(raw, cache.reserveDecoded, cache.releaseDecoded, cache)
			if err != nil {
				return textV2RewriteValidityEntry{}, false, err
			}
			res.blockStart = res.decoded.blockStart
			res.blockSize = res.decoded.blockSize
		}
	}
	if res.blockStart != blockStart || res.blockSize != textV2DefaultDocMapBlockSize {
		if res.admit {
			cache.releaseOrRecycleDecoded(res.decoded)
		}
		return textV2RewriteValidityEntry{}, false, errMalformedTextStorage("text-v2 docmap block key/value mismatch")
	}
	var entry textV2RewriteValidityEntry
	var found bool
	if !res.admit {
		if res.oversized {
			cache.finishOversizedUnadmitted(res.maxBytes)
		} else {
			cache.bypasses++
		}
		entry, found = res.entry, res.entryFound
	} else {
		cached, err := cache.putWithFreq(key, res.decoded, candFreq)
		if err != nil {
			cache.releaseOrRecycleDecoded(res.decoded)
			return textV2RewriteValidityEntry{}, false, err
		}
		entry, found = findTextV2RewriteValidityEntry(res.decoded.entries, ordinal)
		if !cached {
			cache.releaseOrRecycleDecoded(res.decoded)
		}
	}
	if !found {
		return textV2RewriteValidityEntry{}, false, errMalformedTextStorage("missing text-v2 docmap entry for ordinal %d", ordinal)
	}
	if entry.Ordinal >= ctx.status.NextOrdinal || entry.Generation > ctx.status.DocMapGeneration {
		return textV2RewriteValidityEntry{}, false, errMalformedTextStorage("text-v2 docmap entry outside status snapshot")
	}
	return entry, true, nil
}

type textV2RewritePlan struct {
	stats TextIndexRewriteStats

	postingBlocksTable memtable.Table
	termsTable         memtable.Table
	docIDTable         memtable.Table
	docMapTable        memtable.Table
	normTable          memtable.Table
	generationsTable   memtable.Table

	postingChanged bool
	termsChanged   bool
	tombChanged    bool
	statusChanged  bool

	totalOldSealed    uint64
	totalOldMicro     uint64
	totalOldDelta     uint64
	sealedBlocksAfter uint64
	microBlocksAfter  uint64
	deltaBlocksAfter  uint64

	nextStatus textV2IndexStatusValue
	workspace  *nativeTextRewriteWorkspace
}

type textV2RewriteBudget struct {
	ctx              context.Context
	started          time.Time
	enabled          bool
	maxTerms         uint64
	maxPostingBlocks uint64
	maxPostings      uint64
	maxDuration      time.Duration

	terms         uint64
	postingBlocks uint64
	postings      uint64
	reason        string
}

type textV2RewriteDecision struct {
	Apply         bool
	SkippedReason string
}

type textV2RewriteRunOptions struct {
	Rewrite               TextIndexRewriteOptions
	DryRun                bool
	NeedStorageStats      bool
	SkipStorageInspection bool
	AllowZeroDebtFastSkip bool
	Decide                func(before TextIndexStorageStats, plan TextIndexRewriteStats) textV2RewriteDecision
}

func newTextV2RewriteBudget(ctx context.Context, opts TextIndexRewriteOptions) *textV2RewriteBudget {
	if ctx == nil {
		ctx = context.Background()
	}
	budget := &textV2RewriteBudget{
		ctx:              ctx,
		enabled:          ctx.Done() != nil || opts.MaxTerms != 0 || opts.MaxPostingBlocks != 0 || opts.MaxPostings != 0 || opts.MaxDuration != 0,
		maxTerms:         opts.MaxTerms,
		maxPostingBlocks: opts.MaxPostingBlocks,
		maxPostings:      opts.MaxPostings,
		maxDuration:      opts.MaxDuration,
	}
	if opts.MaxDuration > 0 {
		budget.started = time.Now()
	}
	return budget
}

func (b *textV2RewriteBudget) check() error {
	if b == nil || !b.enabled {
		return nil
	}
	if b.ctx != nil {
		select {
		case <-b.ctx.Done():
			return b.ctx.Err()
		default:
		}
	}
	if b.maxDuration > 0 && !b.started.IsZero() && time.Since(b.started) >= b.maxDuration {
		b.exhaust(TextIndexRewriteBudgetReasonMaxDuration)
		return errTextV2RewriteBudgetExhausted
	}
	return nil
}

func (b *textV2RewriteBudget) checkTermCount(next uint64) error {
	if err := b.check(); err != nil {
		return err
	}
	if b == nil || !b.enabled {
		return nil
	}
	if b.maxTerms > 0 && next > b.maxTerms {
		b.exhaust(TextIndexRewriteBudgetReasonMaxTerms)
		return errTextV2RewriteBudgetExhausted
	}
	return nil
}

func (b *textV2RewriteBudget) reserveTerm() error {
	if err := b.check(); err != nil {
		return err
	}
	if b == nil || !b.enabled {
		return nil
	}
	if b.maxTerms > 0 && b.terms >= b.maxTerms {
		b.exhaust(TextIndexRewriteBudgetReasonMaxTerms)
		return errTextV2RewriteBudgetExhausted
	}
	b.terms++
	return nil
}

func (b *textV2RewriteBudget) reservePostingBlock() error {
	if err := b.check(); err != nil {
		return err
	}
	if b == nil || !b.enabled {
		return nil
	}
	if b.maxPostingBlocks > 0 && b.postingBlocks >= b.maxPostingBlocks {
		b.exhaust(TextIndexRewriteBudgetReasonMaxPostingBlocks)
		return errTextV2RewriteBudgetExhausted
	}
	b.postingBlocks++
	return nil
}

func (b *textV2RewriteBudget) reservePostings(count uint64) error {
	if err := b.check(); err != nil {
		return err
	}
	if b == nil || !b.enabled {
		return nil
	}
	if b.maxPostings > 0 && (b.postings > b.maxPostings || b.maxPostings-b.postings < count) {
		b.exhaust(TextIndexRewriteBudgetReasonMaxPostings)
		return errTextV2RewriteBudgetExhausted
	}
	b.postings += count
	return nil
}

func (b *textV2RewriteBudget) exhaust(reason string) {
	if b != nil && b.reason == "" {
		b.reason = reason
	}
}

// RewriteTextIndex performs text-v2 logical rewrite/merge maintenance for one
// explicit v2 text index. It coalesces micro/delta blocks into sealed blocks,
// removes stale generations and deleted-document postings, optionally purges
// tombstoned docID/docmap/norm entries, and updates term block counts/status via
// normal TreeDB collection-root publication. It does not run a private physical
// GC; callers can run ValueLogGC, value-log rewrite, or CompactStorage after old
// snapshots release to reclaim obsolete pointer-backed payloads.
func (c *Collection) RewriteTextIndex(indexName string, opts TextIndexRewriteOptions) (TextIndexRewriteStats, error) {
	stats, _, _, err := c.rewriteTextIndexInternal(context.Background(), indexName, textV2RewriteRunOptions{Rewrite: opts})
	return stats, err
}

func validateTextIndexRewriteOptions(opts TextIndexRewriteOptions) error {
	if opts.MaxDuration < 0 {
		return errors.New("collections: text-v2 rewrite MaxDuration must be non-negative")
	}
	return nil
}

func textV2BudgetExhaustedRewriteStats(indexName string, before TextIndexStorageStats, reason string) TextIndexRewriteStats {
	return TextIndexRewriteStats{
		IndexName:             indexName,
		Version:               TextIndexVersionV2,
		RootGenerationBefore:  before.V2RootGeneration,
		RootGenerationAfter:   before.V2RootGeneration,
		Noop:                  true,
		BudgetExhausted:       true,
		BudgetExhaustedReason: reason,
	}
}

func (c *Collection) rewriteTextIndexInternal(ctx context.Context, indexName string, run textV2RewriteRunOptions) (TextIndexRewriteStats, TextIndexStorageStats, string, error) {
	return c.rewriteTextIndexWithCommandWALIntent(ctx, indexName, run, nil)
}

func (c *Collection) rewriteTextIndexWithCommandWALIntent(ctx context.Context, indexName string, run textV2RewriteRunOptions, replayIntent *backenddb.CommandWALIntent) (TextIndexRewriteStats, TextIndexStorageStats, string, error) {
	var empty TextIndexRewriteStats
	var emptyStorage TextIndexStorageStats
	if ctx == nil {
		ctx = context.Background()
	}
	opts := run.Rewrite
	if err := validateTextIndexRewriteOptions(opts); err != nil {
		return empty, emptyStorage, "", err
	}
	if err := ValidateIndexName(indexName); err != nil {
		return empty, emptyStorage, "", err
	}
	if c == nil {
		return empty, emptyStorage, "", errCollectionNil
	}
	if c.nativeJSON != nil && replayIntent == nil {
		return c.nativeRewriteTextIndex(ctx, indexName, run)
	}
	if c.db == nil {
		return empty, emptyStorage, "", errCollectionDBNil
	}
	if err := ctx.Err(); err != nil {
		return empty, emptyStorage, "", err
	}
	if replayIntent == nil {
		if err := c.ensureWriteDomainOpen(); err != nil {
			return empty, emptyStorage, "", err
		}
	}
	runCollectionSchemaMutationBeforeLockHookForTest()
	unlockSchema := c.lockCollectionSchemaWrite()
	schemaLocked := true
	releaseSchema := func() {
		if schemaLocked {
			schemaLocked = false
			unlockSchema()
		}
	}
	defer releaseSchema()
	if err := ctx.Err(); err != nil {
		return empty, emptyStorage, "", err
	}
	if !run.DryRun && replayIntent == nil {
		if err := c.flushCollectionWriteDomainsForSchemaMutation(); err != nil {
			return empty, emptyStorage, "", err
		}
	}

	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return empty, emptyStorage, "", backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()
	catalog, err := loadCollectionCatalog(snap, c.currentMeta().Name)
	if err != nil {
		return empty, emptyStorage, "", err
	}
	if catalog == nil {
		return empty, emptyStorage, "", errCollectionNotFound
	}
	if err := rejectCatalogRootOverlaysForWrite(catalog); err != nil {
		return empty, emptyStorage, "", err
	}
	baseMeta := catalog.meta
	c.setMeta(baseMeta)
	def, ok := findTextIndex(baseMeta.TextIndexes, indexName)
	if !ok {
		return empty, emptyStorage, "", ErrIndexNotFound
	}
	if def.Version != TextIndexVersionV2 {
		return empty, emptyStorage, "", fmt.Errorf("%w: text index %q is %q; rewrite/merge is only available for explicit text index v2", ErrTextIndexUnavailable, indexName, def.Version)
	}
	// Release coord.schemaMu before the potentially multi-second BM25 scan,
	// rewrite plan build, and delta pointerization so concurrent readers and
	// RLS updates (e.g. Prune(strip)) are never stalled waiting behind a queued
	// schema writer. We re-acquire schemaMu -> commandWALAdmission strictly
	// for the brief publish phase below, where validateRootDescriptorSystemDeltaForMeta
	// fails closed on any concurrent schema or base-root modification.
	releaseSchema()

	if err := runTextV2RewriteDuringPlanTestHook(); err != nil {
		return empty, emptyStorage, "", err
	}
	plan, beforeStats, reason, err := prepareTextV2RewriteRun(ctx, snap, catalog, def, run)
	if err != nil {
		return empty, emptyStorage, "", err
	}
	defer resetTextV2RewritePlanTables(plan)
	if plan.stats.Noop {
		if replayIntent != nil {
			unlockReplay, err := c.lockCollectionSchemaWriteWithContext(ctx)
			if err != nil {
				return empty, emptyStorage, "", err
			}
			defer unlockReplay()
			if err := c.db.PublishCommandWALNoop(replayIntent, false); err != nil {
				return empty, emptyStorage, "", err
			}
		}
		return plan.stats, beforeStats, reason, nil
	}

	rootNames := make([]string, 0, 6)
	baseRootIDs := make(map[string]uint64, 6)
	policies := make([]backenddb.OrderedRootStoragePolicy, 0, 6)
	tables := make([]memtable.Table, 0, 6)
	appendRoot := func(rootName string, table memtable.Table) error {
		if table == nil || table.Len() == 0 {
			return nil
		}
		table.Freeze()
		policy, err := collectionRootStoragePolicyForDB(c.db, catalog.meta, rootName)
		if err != nil {
			return err
		}
		rootNames = append(rootNames, rootName)
		baseRootIDs[rootName] = catalog.rootID(rootName)
		policies = append(policies, policy)
		tables = append(tables, table)
		return nil
	}

	if err := appendRoot(collectionTextV2PostingBlocksRootName(catalog.meta.Name, def.Name), plan.postingBlocksTable); err != nil {
		return empty, emptyStorage, "", err
	}
	if err := appendRoot(collectionTextV2TermsRootName(catalog.meta.Name, def.Name), plan.termsTable); err != nil {
		return empty, emptyStorage, "", err
	}
	if err := appendRoot(collectionTextV2DocIDRootName(catalog.meta.Name, def.Name), plan.docIDTable); err != nil {
		return empty, emptyStorage, "", err
	}
	if err := appendRoot(collectionTextV2DocMapRootName(catalog.meta.Name, def.Name), plan.docMapTable); err != nil {
		return empty, emptyStorage, "", err
	}
	if err := appendRoot(collectionTextV2NormBlocksRootName(catalog.meta.Name, def.Name), plan.normTable); err != nil {
		return empty, emptyStorage, "", err
	}
	if err := appendRoot(collectionTextV2GenerationsRootName(catalog.meta.Name, def.Name), plan.generationsTable); err != nil {
		return empty, emptyStorage, "", err
	}
	if len(rootNames) == 0 {
		if replayIntent != nil {
			unlockReplay, err := c.lockCollectionSchemaWriteWithContext(ctx)
			if err != nil {
				return empty, emptyStorage, "", err
			}
			defer unlockReplay()
			if err := c.db.PublishCommandWALNoop(replayIntent, false); err != nil {
				return empty, emptyStorage, "", err
			}
		}
		stats := plan.stats
		stats.Noop = true
		return stats, beforeStats, "no_delta_roots", nil
	}

	publishTables, cleanupPointerized, err := pointerizeCollectionRootDeltaTables(c.db, catalog.meta, rootNames, tables)
	if err != nil {
		return empty, emptyStorage, "", err
	}
	defer cleanupPointerized()

	if err := ctx.Err(); err != nil {
		return empty, emptyStorage, "", err
	}
	// Re-acquire locks in canonical order (schemaMu -> commandWALAdmission)
	// strictly for publish validation and commit.
	unlockPublishSchema, err := c.lockCollectionSchemaWriteWithContext(ctx)
	if err != nil {
		return empty, emptyStorage, "", err
	}
	defer unlockPublishSchema()
	if c.db.CommandWALEnabled() && !run.DryRun && replayIntent == nil {
		admission := c.lockCollectionCommandWALAdmission()
		defer admission.unlock()
	}

	ordered := make([]backenddb.OrderedRootDeltaPublishInput, 0, len(rootNames))
	iterators := make([]iterator.UnsafeIterator, 0, len(rootNames))
	defer func() {
		for _, it := range iterators {
			_ = it.Close()
		}
	}()
	for i, rootName := range rootNames {
		iter := publishTables[i].NewIterator(nil, nil)
		iterators = append(iterators, iter)
		ordered = append(ordered, backenddb.OrderedRootDeltaPublishInput{BaseRoot: baseRootIDs[rootName], Iter: iter, StoragePolicy: policies[i]})
	}
	baseCommitSeq := snapshotCommitSeq(snap)
	baseSystemRoot := snapshotSystemRoot(snap)
	if err := runTextV2RewriteBeforePublishTestHook(); err != nil {
		return empty, emptyStorage, "", err
	}
	preflight := func() error {
		return c.validateRootDescriptorSystemDeltaForMeta(baseMeta, baseCommitSeq, baseSystemRoot, rootNames, baseRootIDs)
	}
	buildSystemDelta := func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		return c.buildRootDescriptorSystemDeltaIteratorForMeta(baseMeta, baseCommitSeq, baseSystemRoot, rootNames, baseRootIDs, rootIDs)
	}
	var newSystemRoot uint64
	var rootIDs []uint64
	if c.commandWALActive(replayIntent) {
		intent, intentErr := c.newCollectionRewriteTextIndexCommandWALIntent(def.Name, opts, replayIntent)
		if intentErr != nil {
			return empty, emptyStorage, "", intentErr
		}
		newSystemRoot, rootIDs, err = c.db.PublishOrderedRootDeltaGroupWithPreflightCommandWALAndSystemDeltaBuilder(ordered, preflight, intent, buildSystemDelta)
	} else {
		newSystemRoot, rootIDs, err = c.db.PublishOrderedRootDeltaGroupWithPreflightAndSystemDeltaBuilder(ordered, preflight, buildSystemDelta)
	}
	if err != nil {
		return empty, emptyStorage, "", err
	}
	if len(rootIDs) != len(rootNames) {
		return empty, emptyStorage, "", unexpectedOrderedRootCountError(catalog.meta.Name, len(rootNames), len(rootIDs))
	}
	// Publish validation only guards metadata and the roots updated by this
	// rewrite; a concurrent rewrite of another text index in the same collection
	// could have committed new descriptors during planning. Only populate the
	// system-root caches from a snapshot verified to match newSystemRoot.
	if postSnap := c.db.AcquireSnapshot(); postSnap != nil {
		if snapshotSystemRoot(postSnap) == newSystemRoot {
			if freshCatalog, freshErr := loadCollectionCatalog(postSnap, catalog.meta.Name); freshErr == nil && freshCatalog != nil {
				c.rememberCatalogAtSystemRoot(newSystemRoot, freshCatalog)
				c.noteWriteDomainCatalog(newSystemRoot, freshCatalog)
			}
		}
		_ = postSnap.Close()
	}
	stats := plan.stats
	stats.RootGenerationAfter = plan.nextStatus.RootGeneration
	return stats, beforeStats, "", nil
}

func prepareTextV2RewriteRun(ctx context.Context, snap *backenddb.Snapshot, catalog *collectionCatalog, def TextIndexDefinition, run textV2RewriteRunOptions) (plan *textV2RewritePlan, beforeStats TextIndexStorageStats, reason string, resultErr error) {
	opts, indexName := run.Rewrite, def.Name
	budget := newTextV2RewriteBudget(ctx, opts)
	defer func() {
		if resultErr != nil {
			resetTextV2RewritePlanTables(plan)
			plan = nil
		}
	}()
	if run.AllowZeroDebtFastSkip {
		if err := budget.check(); err != nil {
			if errors.Is(err, errTextV2RewriteBudgetExhausted) {
				return &textV2RewritePlan{stats: textV2BudgetExhaustedRewriteStats(indexName, beforeStats, budget.reason)}, beforeStats, budget.reason, nil
			}
			return nil, beforeStats, "", err
		}
		generationsRootName := collectionTextV2GenerationsRootName(catalog.meta.Name, def.Name)
		status, ok, err := readTextV2StatusAtRoot(snap, catalog, generationsRootName)
		if err != nil {
			return nil, beforeStats, "", err
		}
		if !ok {
			return nil, beforeStats, "", errMalformedTextStorage("missing text-v2 status record for collection %q index %q", catalog.meta.Name, def.Name)
		}
		if status.DeletedDocuments == 0 && status.MicroPostingBlocks == 0 && status.DeltaPostingBlocks == 0 && status.StalePostings == 0 {
			beforeStats = TextIndexStorageStats{
				Version:               TextIndexVersionV2,
				Documents:             status.LiveDocuments,
				V2NextOrdinal:         status.NextOrdinal,
				V2LiveDocuments:       status.LiveDocuments,
				V2DeletedDocs:         0,
				V2RootGeneration:      status.RootGeneration,
				V2StatsGeneration:     status.StatsGeneration,
				V2PostingBlocks:       status.SealedPostingBlocks,
				V2SealedPostingBlocks: status.SealedPostingBlocks,
			}
			beforeStats.V2RewriteMergeState = textV2RewriteMergeStateFromStats(beforeStats)
			return &textV2RewritePlan{
				stats: TextIndexRewriteStats{
					IndexName:            indexName,
					Version:              TextIndexVersionV2,
					Noop:                 true,
					RootGenerationBefore: status.RootGeneration,
					RootGenerationAfter:  status.RootGeneration,
				},
			}, beforeStats, TextIndexMaintenanceSkipReasonNoDebt, nil
		}
	}
	if run.NeedStorageStats || (run.Decide != nil && !run.SkipStorageInspection) {
		var err error
		beforeStats, err = inspectTextV2IndexStorageWithBudgetContext(ctx, snap, catalog, def, budget)
		if err != nil {
			if errors.Is(err, errTextV2RewriteBudgetExhausted) {
				return &textV2RewritePlan{stats: textV2BudgetExhaustedRewriteStats(indexName, beforeStats, budget.reason)}, beforeStats, budget.reason, nil
			}
			return nil, beforeStats, "", err
		}
	} else if run.SkipStorageInspection && beforeStats.V2RootGeneration == 0 {
		generationsRootName := collectionTextV2GenerationsRootName(catalog.meta.Name, def.Name)
		if status, ok, err := readTextV2StatusAtRoot(snap, catalog, generationsRootName); err == nil && ok {
			totalBlocks, blocksOK := status.totalPostingBlocks()
			if !blocksOK {
				totalBlocks = math.MaxUint64
			}
			beforeStats = TextIndexStorageStats{
				Version:               TextIndexVersionV2,
				Documents:             status.LiveDocuments,
				V2NextOrdinal:         status.NextOrdinal,
				V2LiveDocuments:       status.LiveDocuments,
				V2DeletedDocs:         status.DeletedDocuments,
				V2RootGeneration:      status.RootGeneration,
				V2StatsGeneration:     status.StatsGeneration,
				V2PostingBlocks:       totalBlocks,
				V2SealedPostingBlocks: status.SealedPostingBlocks,
				V2MicroPostingBlocks:  status.MicroPostingBlocks,
				V2DeltaPostingBlocks:  status.DeltaPostingBlocks,
			}
			beforeStats.V2RewriteMergeState = textV2RewriteMergeStateFromStats(beforeStats)
		}
	}
	var err error
	plan, err = buildTextV2RewritePlan(ctx, snap, catalog, def, opts, budget)
	if err != nil {
		return plan, beforeStats, "", err
	}
	if plan == nil {
		plan = &textV2RewritePlan{stats: TextIndexRewriteStats{IndexName: indexName, Version: TextIndexVersionV2}}
	}
	if plan.stats.BudgetExhausted || (!plan.postingChanged && !plan.termsChanged && !plan.tombChanged && !plan.statusChanged) {
		plan.stats.Noop = true
		reason = "no_debt"
		if plan.stats.BudgetExhausted {
			reason = plan.stats.BudgetExhaustedReason
		}
		return plan, beforeStats, reason, nil
	}
	if run.Decide != nil {
		decision := run.Decide(beforeStats, plan.stats)
		if !decision.Apply {
			plan.stats.Noop = true
			return plan, beforeStats, decision.SkippedReason, nil
		}
	}
	if run.DryRun {
		plan.stats.Noop = true
		return plan, beforeStats, "dry_run", nil
	}
	if err = budget.check(); err != nil {
		if errors.Is(err, errTextV2RewriteBudgetExhausted) {
			plan.stats = textV2BudgetExhaustedRewriteStats(indexName, beforeStats, budget.reason)
			return plan, beforeStats, budget.reason, nil
		}
		return plan, beforeStats, "", err
	}
	return plan, beforeStats, "", nil
}

func buildTextV2RewritePlan(ctx context.Context, snap *backenddb.Snapshot, catalog *collectionCatalog, def TextIndexDefinition, opts TextIndexRewriteOptions, budget *textV2RewriteBudget) (*textV2RewritePlan, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if snap == nil {
		return nil, backenddb.ErrClosed
	}
	if catalog == nil {
		return nil, errCollectionNotFound
	}
	generationsRootName := collectionTextV2GenerationsRootName(catalog.meta.Name, def.Name)
	status, ok, err := readTextV2StatusAtRoot(snap, catalog, generationsRootName)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, errMalformedTextStorage("missing text-v2 status for collection %q index %q", catalog.meta.Name, def.Name)
	}
	target := opts.TargetPostingsPerBlock
	if target == 0 {
		target = textV2PostingBlockTargetPostings
	}
	if target > textV2PostingBlockMaxPostings {
		target = textV2PostingBlockMaxPostings
	}
	if target == 0 {
		target = textV2PostingBlockTargetPostings
	}

	factory := newCollectionRunTable
	var workspace *nativeTextRewriteWorkspace
	if catalog.nativeText != nil {
		workspace, err = newNativeTextRewriteWorkspace(catalog.nativeText.admit)
		if err != nil {
			return nil, err
		}
		factory = nativeTextTable
	}
	plan := &textV2RewritePlan{
		workspace:          workspace,
		postingBlocksTable: factory(0),
		termsTable:         factory(0),
		docIDTable:         factory(0),
		docMapTable:        factory(0),
		normTable:          factory(0),
		generationsTable:   factory(1),
		nextStatus:         status,
	}
	plan.stats.IndexName = def.Name
	plan.stats.Version = TextIndexVersionV2
	plan.stats.RootGenerationBefore = status.RootGeneration
	plan.stats.RootGenerationAfter = status.RootGeneration
	if budget == nil {
		budget = newTextV2RewriteBudget(ctx, opts)
	}
	markBudgetExhausted := func() (*textV2RewritePlan, error) {
		resetTextV2RewritePlanTables(plan)
		plan.postingChanged, plan.termsChanged, plan.tombChanged, plan.statusChanged = false, false, false, false
		plan.stats.BudgetExhausted = true
		plan.stats.BudgetExhaustedReason = budget.reason
		return plan, nil
	}
	if err := budget.check(); err != nil {
		if errors.Is(err, errTextV2RewriteBudgetExhausted) {
			return markBudgetExhausted()
		}
		resetTextV2RewritePlanTables(plan)
		return nil, err
	}
	termsRootName := collectionTextV2TermsRootName(catalog.meta.Name, def.Name)
	cursor, err := newTextV2RewriteTermStatsCursor(snap, catalog, termsRootName, budget)
	if err != nil {
		if errors.Is(err, errTextV2RewriteBudgetExhausted) {
			return markBudgetExhausted()
		}
		resetTextV2RewritePlanTables(plan)
		return nil, err
	}
	defer cursor.close()

	postingRootName := collectionTextV2PostingBlocksRootName(catalog.meta.Name, def.Name)
	searchCtx, err := newTextV2SearchContext(snap, catalog, def, nil)
	if err != nil {
		resetTextV2RewritePlanTables(plan)
		return nil, err
	}
	cache, err := newTextV2RewriteBlockCacheForCatalog(catalog)
	if err != nil {
		resetTextV2RewritePlanTables(plan)
		return nil, err
	}
	defer cache.close()
	var restoreReclaim func()
	if catalog.nativeText != nil {
		restoreReclaim = catalog.nativeText.withCapacityReclaim(cache.reclaimOne)
		defer func() {
			if restoreReclaim != nil {
				restoreReclaim()
			}
		}()
	}
	var orphanTerms []textV2RewriteOrphanTermStats
	scanErr := scanTextV2PostingRewriteTerms(snap, catalog, postingRootName, budget, func(term *textV2PostingRewriteTerm) error {
		statsForTerm, err := cursor.lookupForPostingTerm(term.rawTermPrefix, &orphanTerms)
		if err != nil {
			return err
		}
		if err := plan.processRewriteTerm(snap, catalog, def, searchCtx, status, cache, term, statsForTerm, target, opts.Force, budget.check); err != nil {
			return err
		}
		return budget.check()
	})
	if scanErr == nil {
		scanErr = cursor.drainRemaining(&orphanTerms)
	}
	cursor.close()
	if restoreReclaim != nil {
		restoreReclaim()
		restoreReclaim = nil
	}
	cache.close()
	if scanErr != nil {
		if errors.Is(scanErr, errTextV2RewriteBudgetExhausted) {
			return markBudgetExhausted()
		}
		resetTextV2RewritePlanTables(plan)
		return nil, scanErr
	}
	if plan.totalOldSealed != status.SealedPostingBlocks ||
		plan.totalOldMicro != status.MicroPostingBlocks ||
		plan.totalOldDelta != status.DeltaPostingBlocks ||
		plan.stats.StalePostingsPurged != status.StalePostings {
		resetTextV2RewritePlanTables(plan)
		return nil, errMalformedTextStorage(
			"text-v2 status counters (sealed=%d micro=%d delta=%d stale=%d) do not match scanned posting blocks (sealed=%d micro=%d delta=%d stale=%d)",
			status.SealedPostingBlocks, status.MicroPostingBlocks, status.DeltaPostingBlocks, status.StalePostings,
			plan.totalOldSealed, plan.totalOldMicro, plan.totalOldDelta, plan.stats.StalePostingsPurged,
		)
	}

	if len(orphanTerms) > 0 {
		sort.Slice(orphanTerms, func(i, j int) bool {
			return orphanTerms[i].term < orphanTerms[j].term
		})
		for _, orphan := range orphanTerms {
			if err := budget.check(); err != nil {
				if errors.Is(err, errTextV2RewriteBudgetExhausted) {
					return markBudgetExhausted()
				}
				resetTextV2RewritePlanTables(plan)
				return nil, err
			}
			stats := orphan.stats
			plan.stats.TermsScanned++
			if stats.DocumentFrequency != 0 || stats.TotalTermFrequency != 0 {
				resetTextV2RewritePlanTables(plan)
				return nil, errMalformedTextStorage("text-v2 term %q has live stats but no posting blocks", orphan.term)
			}
			if stats.PostingBlockCount != 0 {
				if err := plan.workspace.admitMutation(); err != nil {
					resetTextV2RewritePlanTables(plan)
					return nil, err
				}
				plan.termsTable.DeleteSteal(encodeTextV2TermStatsKey(orphan.term))
				plan.termsChanged = true
				plan.stats.TermsPurged++
			}
		}
	}

	if !opts.DisableTombstonePurge && status.DeletedDocuments != 0 {
		purged, err := plan.purgeTextV2Tombstones(snap, catalog, def, status, budget.check)
		if err != nil {
			if errors.Is(err, errTextV2RewriteBudgetExhausted) {
				return markBudgetExhausted()
			}
			resetTextV2RewritePlanTables(plan)
			return nil, err
		}
		if purged {
			plan.tombChanged = true
		}
	}

	if plan.postingChanged || plan.termsChanged || plan.tombChanged {
		nextGeneration := status.RootGeneration + 1
		if nextGeneration == 0 {
			resetTextV2RewritePlanTables(plan)
			return nil, errMalformedTextStorage("text-v2 root generation overflow")
		}
		plan.nextStatus.RootGeneration = nextGeneration
		if plan.postingChanged || plan.termsChanged {
			plan.nextStatus.TermGeneration = nextGeneration
		}
		if plan.tombChanged {
			plan.nextStatus.DocMapGeneration = nextGeneration
			plan.nextStatus.NormGeneration = nextGeneration
			plan.nextStatus.DeletedDocuments = 0
		}
		plan.nextStatus.SealedPostingBlocks = plan.sealedBlocksAfter
		plan.nextStatus.MicroPostingBlocks = plan.microBlocksAfter
		plan.nextStatus.DeltaPostingBlocks = plan.deltaBlocksAfter
		plan.nextStatus.StalePostings = 0
		if _, ok := plan.nextStatus.totalPostingBlocks(); !ok {
			resetTextV2RewritePlanTables(plan)
			return nil, errMalformedTextStorage("text-v2 total posting block count overflow")
		}
		if err := plan.workspace.admitMutation(); err != nil {
			resetTextV2RewritePlanTables(plan)
			return nil, err
		}
		plan.generationsTable.SetSteal(encodeTextV2StatusKey(), encodeTextV2IndexStatusValue(plan.nextStatus))
		plan.statusChanged = true
		plan.stats.RootGenerationAfter = nextGeneration
	}
	return plan, nil
}

func (p *textV2RewritePlan) processRewriteTerm(
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	def TextIndexDefinition,
	ctx *textV2SearchContext,
	status textV2IndexStatusValue,
	cache *textV2RewriteBlockCache,
	term *textV2PostingRewriteTerm,
	termStats textV2TermStatsValue,
	target uint32,
	force bool,
	checkBudget func() error,
) error {
	if p == nil || term == nil {
		return nil
	}
	if checkBudget != nil {
		if err := checkBudget(); err != nil {
			return err
		}
	}
	p.stats.TermsScanned++
	p.stats.PostingBlocksRead += term.oldBlocks
	p.stats.PostingBlocksBefore += term.oldBlocks
	p.stats.PostingsRead += term.postings
	p.totalOldSealed += term.oldSealedBlocks
	p.totalOldMicro += term.oldMicroBlocks
	p.totalOldDelta += term.oldDeltaBlocks

	if err := term.filterCurrentEntries(snap, catalog, ctx, cache, checkBudget); err != nil {
		return err
	}
	p.stats.StalePostingsPurged += term.stale
	var live []textV2PostingBlockEntry
	if term.oldBlocks == 1 {
		live = term.live
	} else {
		clear(term.live)
		live = term.live[:0]
		for _, entry := range term.liveByOrd {
			if checkBudget != nil {
				if err := checkBudget(); err != nil {
					term.live = live
					return err
				}
			}
			live = append(live, entry)
		}
		sort.Slice(live, func(i, j int) bool { return live[i].Ordinal < live[j].Ordinal })
		term.live = live
	}
	p.stats.LivePostingsRetained += uint64(len(live))

	var liveTF uint64
	for _, entry := range live {
		if checkBudget != nil {
			if err := checkBudget(); err != nil {
				return err
			}
		}
		liveTF += uint64(entry.TermFrequency)
	}
	admitMutation := func() error {
		if p.workspace == nil {
			return nil
		}
		for {
			err := p.workspace.admitMutation()
			if err == nil || !errors.Is(err, memtable.ErrCOWCapacity) || !cache.reclaimOne() {
				return err
			}
		}
	}
	if len(live) == 0 {
		if termStats.DocumentFrequency != 0 || termStats.TotalTermFrequency != 0 {
			return errMalformedTextStorage("text-v2 term %q has live stats df=%d tf=%d but no current postings", term.term, termStats.DocumentFrequency, termStats.TotalTermFrequency)
		}
		for _, oldKey := range term.oldKeys {
			if checkBudget != nil {
				if err := checkBudget(); err != nil {
					return err
				}
			}
			if err := admitMutation(); err != nil {
				return err
			}
			p.postingBlocksTable.DeleteSteal(append([]byte(nil), oldKey...))
		}
		if termStats.PostingBlockCount != 0 {
			if err := admitMutation(); err != nil {
				return err
			}
			p.termsTable.DeleteSteal(encodeTextV2TermStatsKey(term.term))
			p.termsChanged = true
		}
		p.postingChanged = p.postingChanged || len(term.oldKeys) > 0
		p.stats.PostingBlocksDeleted += uint64(len(term.oldKeys))
		p.stats.TermsPurged++
		return nil
	}
	if termStats.StatsGeneration == 0 {
		return errMalformedTextStorage("text-v2 term %q has current postings but missing term stats", term.term)
	}
	if termStats.DocumentFrequency != uint64(len(live)) || termStats.TotalTermFrequency != liveTF {
		return errMalformedTextStorage("text-v2 term %q stats df/tf=%d/%d do not match current postings %d/%d", term.term, termStats.DocumentFrequency, termStats.TotalTermFrequency, len(live), liveTF)
	}

	if checkBudget != nil {
		if err := checkBudget(); err != nil {
			return err
		}
	}
	if !force && term.stale == 0 && !term.nonSealed && term.oldBlocks == 1 &&
		termStats.PostingBlockCount == 1 && uint64(len(live)) <= uint64(target) &&
		term.firstBlockHasChecksum && term.firstBlockRawBytes <= textV2PostingBlockInlineTargetBytes {
		fieldCount := uint32(len(def.Fields))
		if fieldCount == 0 || fieldCount > textV2PostingBlockMaxFieldCount {
			return errMalformedTextStorage("text-v2 posting block builder invalid field count %d", fieldCount)
		}
		if err := validateTextV2PostingBlockBuilderEntries(live, fieldCount); err != nil {
			return err
		}
		p.stats.PostingBlocksAfter += term.oldBlocks
		p.sealedBlocksAfter += term.oldSealedBlocks
		p.microBlocksAfter += term.oldMicroBlocks
		p.deltaBlocksAfter += term.oldDeltaBlocks
		return nil
	}
	var codecAdmit func(uint64) error
	if p.workspace != nil {
		codecAdmit = func(n uint64) error {
			for {
				err := p.workspace.admitCodec(n)
				if err == nil || !errors.Is(err, memtable.ErrCOWCapacity) || !cache.reclaimOne() {
					return err
				}
			}
		}
	}
	newBlocks, err := buildTextV2PostingBlockKVs(term.term, live, uint32(len(def.Fields)), textV2PostingBlockBuildOptions{Kind: textV2PostingBlockKindSealed, TargetPostings: target, BlockIDStart: 1, admit: codecAdmit})
	if err != nil {
		return err
	}
	needsRewrite := force || term.stale != 0 || term.nonSealed || uint64(len(newBlocks)) != term.oldBlocks || termStats.PostingBlockCount != uint64(len(newBlocks))
	if !needsRewrite {
		p.stats.PostingBlocksAfter += term.oldBlocks
		p.sealedBlocksAfter += term.oldSealedBlocks
		p.microBlocksAfter += term.oldMicroBlocks
		p.deltaBlocksAfter += term.oldDeltaBlocks
		return nil
	}
	p.stats.PostingBlocksAfter += uint64(len(newBlocks))
	p.sealedBlocksAfter += uint64(len(newBlocks))
	var newKeySet map[string]struct{}
	if len(term.oldKeys) > 0 {
		newKeySet = make(map[string]struct{}, len(newBlocks))
	}
	for _, block := range newBlocks {
		if checkBudget != nil {
			if err := checkBudget(); err != nil {
				return err
			}
		}
		if newKeySet != nil {
			newKeySet[string(block.Key)] = struct{}{}
		}
		if err := admitMutation(); err != nil {
			return err
		}
		p.postingBlocksTable.SetSteal(block.Key, block.Value)
	}
	for _, oldKey := range term.oldKeys {
		if checkBudget != nil {
			if err := checkBudget(); err != nil {
				return err
			}
		}
		if _, ok := newKeySet[string(oldKey)]; ok {
			continue
		}
		if err := admitMutation(); err != nil {
			return err
		}
		p.postingBlocksTable.DeleteSteal(append([]byte(nil), oldKey...))
		p.stats.PostingBlocksDeleted++
	}
	p.stats.PostingBlocksWritten += uint64(len(newBlocks))
	p.stats.TermsRewritten++
	p.postingChanged = true
	if termStats.PostingBlockCount != uint64(len(newBlocks)) || term.stale != 0 || term.nonSealed || force {
		nextGeneration := status.RootGeneration + 1
		if nextGeneration == 0 {
			return errMalformedTextStorage("text-v2 root generation overflow")
		}
		if err := admitMutation(); err != nil {
			return err
		}
		p.termsTable.SetSteal(encodeTextV2TermStatsKey(term.term), encodeTextV2TermStatsValue(textV2TermStatsValue{
			StatsGeneration:    nextGeneration,
			DocumentFrequency:  termStats.DocumentFrequency,
			TotalTermFrequency: termStats.TotalTermFrequency,
			PostingBlockCount:  uint64(len(newBlocks)),
		}))
		p.termsChanged = true
	}
	return nil
}

func (term *textV2PostingRewriteTerm) filterCurrentEntries(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, cache *textV2RewriteBlockCache, checkBudget func() error) error {
	if term == nil {
		return nil
	}
	singleBlock := term.oldBlocks == 1
	if singleBlock {
		clear(term.live)
		term.live = term.live[:0]
	} else if term.liveByOrd == nil {
		term.liveByOrd = make(map[uint64]textV2PostingBlockEntry)
	}
	for _, entry := range term.entries {
		if checkBudget != nil {
			if err := checkBudget(); err != nil {
				return err
			}
		}
		if entry.Ordinal >= ctx.status.NextOrdinal || entry.Generation > ctx.status.RootGeneration {
			return errMalformedTextStorage("text-v2 posting entry outside status snapshot")
		}
		norm, ok, err := cache.normEntry(snap, catalog, ctx, entry.Ordinal)
		if err != nil {
			return err
		}
		current := ok && !norm.tombstoned() && norm.Generation == entry.Generation
		if current {
			docMap, ok, err := cache.docMapEntry(snap, catalog, ctx, entry.Ordinal)
			if err != nil {
				return err
			}
			current = ok && !docMap.tombstoned() && docMap.Generation == norm.Generation && docMap.Flags == norm.Flags
		}
		if !current {
			term.stale++
			continue
		}
		if singleBlock {
			term.live = append(term.live, entry)
			continue
		}
		if prev, exists := term.liveByOrd[entry.Ordinal]; exists && prev.Generation == entry.Generation {
			return errMalformedTextStorage("duplicate current text-v2 posting for term %q ordinal %d generation %d", term.term, entry.Ordinal, entry.Generation)
		}
		term.liveByOrd[entry.Ordinal] = entry
	}
	return nil
}

func scanTextV2PostingRewriteTerms(snap *backenddb.Snapshot, catalog *collectionCatalog, rootName string, budget *textV2RewriteBudget, fn func(*textV2PostingRewriteTerm) error) error {
	it, err := collectionIteratorAtCatalogRoot(snap, catalog, rootName, nil, nil, false)
	if err != nil {
		if err == tree.ErrKeyNotFound {
			return errMalformedTextStorage("missing text-v2 posting blocks root %q", rootName)
		}
		return err
	}
	if it == nil {
		return errMalformedTextStorage("missing text-v2 posting blocks root %q", rootName)
	}
	defer func() { _ = it.Close() }()
	reusable, borrowedBytes := textV2PostingRewriteTermPool.getWithBytes()
	var termLease *memtable.COWExternalLease
	if borrowedBytes > 0 && catalog != nil && catalog.nativeText != nil && catalog.nativeText.read != nil &&
		catalog.nativeText.read.engine != nil && catalog.nativeText.read.engine.allocator != nil {
		lease, admitErr := catalog.nativeText.read.engine.allocator.AdmitNativeBytes(memtable.COWAllocationCharge(uint64(borrowedBytes)))
		if admitErr != nil {
			textV2PostingRewriteTermPool.requeue(reusable, borrowedBytes)
			reusable = &textV2PostingRewriteTerm{}
		} else {
			termLease = lease
		}
	}
	scratch := reusable.decodeScratch[:0]
	defer func() {
		reusable.decodeScratch = scratch[:0]
		textV2PostingRewriteTermPool.put(reusable)
		if termLease != nil {
			termLease.Close()
		}
	}()
	hasCurrent := false
	flush := func() error {
		if !hasCurrent {
			return nil
		}
		reusable.bindSlabs()
		return fn(reusable)
	}
	formatKey := encodeTextV2FormatKey()
	var scannerBuf textV2PostingBlockEntryScanner
	for it.Valid() {
		if budget != nil {
			if err := budget.check(); err != nil {
				return err
			}
		}
		if it.IsDeleted() {
			it.Next()
			continue
		}
		keyBytes := it.UnsafeKey()
		if bytes.Equal(keyBytes, formatKey) {
			it.Next()
			continue
		}
		key, err := decodeTextV2PostingBlockKey(keyBytes)
		if err != nil {
			return err
		}
		if len(keyBytes) != 2+textUvarintLen(uint64(len(key.Term)))+len(key.Term)+16 {
			return errMalformedTextStorage("non-canonical text-v2 posting block key")
		}
		if !hasCurrent || reusable.term != key.Term {
			if err := flush(); err != nil {
				return err
			}
			if budget != nil {
				if err := budget.reserveTerm(); err != nil {
					return err
				}
			}
			reusable.reset(key.Term)
			hasCurrent = true
		}
		if budget != nil {
			if err := budget.reservePostingBlock(); err != nil {
				return err
			}
		}
		raw := it.UnsafeValue()
		scanner, err := initTextV2PostingBlockEntryScanner(&scannerBuf, raw, scratch)
		if err != nil {
			return err
		}
		if scanner.block.BlockStart != key.BlockStart || scanner.block.BlockID != key.BlockID {
			return errMalformedTextStorage("text-v2 posting block key/value identity mismatch")
		}
		if budget != nil {
			if err := budget.reservePostings(uint64(scanner.block.Summary.DocCount)); err != nil {
				return err
			}
		}
		keyOff := len(reusable.keySlab)
		reusable.keySlab = append(reusable.keySlab, keyBytes...)
		reusable.keySpans = append(reusable.keySpans, textV2RewriteSpan{off: keyOff, length: len(keyBytes)})
		if reusable.oldBlocks == 0 {
			reusable.firstBlockRawBytes = len(raw)
			reusable.firstBlockHasChecksum = scanner.ChecksumVerified()
		}
		reusable.oldBlocks++
		switch scanner.block.Kind {
		case textV2PostingBlockKindSealed:
			reusable.oldSealedBlocks++
		case textV2PostingBlockKindMicro:
			reusable.oldMicroBlocks++
			reusable.nonSealed = true
		case textV2PostingBlockKindDelta:
			reusable.oldDeltaBlocks++
			reusable.nonSealed = true
		default:
			reusable.nonSealed = true
		}
		var entry textV2PostingBlockEntry
		for scanner.Next(&entry) {
			reusable.postings++
			var freqSpan textV2RewriteSpan
			if len(entry.FieldFrequencies) > 0 {
				off := len(reusable.freqSlab)
				reusable.freqSlab = append(reusable.freqSlab, entry.FieldFrequencies...)
				freqSpan = textV2RewriteSpan{off: off, length: len(entry.FieldFrequencies)}
			}
			reusable.freqSpans = append(reusable.freqSpans, freqSpan)
			reusable.entries = append(reusable.entries, textV2PostingBlockEntry{
				Ordinal:       entry.Ordinal,
				Generation:    entry.Generation,
				TermFrequency: entry.TermFrequency,
				Flags:         entry.Flags,
			})
		}
		if err := scanner.Err(); err != nil {
			return err
		}
		scratch = scanner.scratch
		it.Next()
	}
	if err := it.Error(); err != nil {
		return err
	}
	return flush()
}

func (p *textV2RewritePlan) purgeTextV2Tombstones(snap *backenddb.Snapshot, catalog *collectionCatalog, def TextIndexDefinition, status textV2IndexStatusValue, checkBudget func() error) (bool, error) {
	purgedOrdinals, err := p.purgeTextV2DocIDTombstones(snap, catalog, def, status, checkBudget)
	if err != nil {
		return false, err
	}
	// A delete followed by an insert with the same document ID overwrites the
	// docID tombstone with the new live ordinal. The old ordinal is still
	// tombstoned in docmap/norm blocks and still contributes to DeletedDocuments,
	// so tombstone discovery must include those ordinal-keyed sidecars too.
	if err := collectTextV2DocMapTombstoneOrdinals(snap, catalog, def, status, purgedOrdinals, checkBudget); err != nil {
		return false, err
	}
	if err := collectTextV2NormTombstoneOrdinals(snap, catalog, def, status, purgedOrdinals, checkBudget); err != nil {
		return false, err
	}
	if len(purgedOrdinals) == 0 {
		return false, nil
	}
	if err := p.purgeTextV2DocMapTombstones(snap, catalog, def, purgedOrdinals, checkBudget); err != nil {
		return false, err
	}
	if err := p.purgeTextV2NormTombstones(snap, catalog, def, purgedOrdinals, checkBudget); err != nil {
		return false, err
	}
	return true, nil
}

func (p *textV2RewritePlan) purgeTextV2DocIDTombstones(snap *backenddb.Snapshot, catalog *collectionCatalog, def TextIndexDefinition, status textV2IndexStatusValue, checkBudget func() error) (map[uint64]struct{}, error) {
	rootName := collectionTextV2DocIDRootName(catalog.meta.Name, def.Name)
	it, err := collectionIteratorAtCatalogRoot(snap, catalog, rootName, nil, nil, false)
	if err != nil || it == nil {
		return nil, err
	}
	defer func() { _ = it.Close() }()
	purged := make(map[uint64]struct{})
	for it.Valid() {
		if checkBudget != nil {
			if err := checkBudget(); err != nil {
				return nil, err
			}
		}
		if it.IsDeleted() {
			it.Next()
			continue
		}
		key := it.UnsafeKey()
		if bytes.Equal(key, encodeTextV2FormatKey()) {
			it.Next()
			continue
		}
		if _, err := decodeTextV2DocIDKey(key); err != nil {
			return nil, err
		}
		doc, err := decodeTextV2DocIDValue(it.ValueCopy(nil))
		if err != nil {
			return nil, err
		}
		if doc.Ordinal >= status.NextOrdinal || doc.Generation > status.RootGeneration {
			return nil, errMalformedTextStorage("text-v2 docid tombstone purge entry outside status snapshot")
		}
		if doc.tombstoned() {
			if err := p.workspace.admitMutation(); err != nil {
				return nil, err
			}
			p.docIDTable.DeleteSteal(append([]byte(nil), key...))
			purged[doc.Ordinal] = struct{}{}
			p.stats.TombstoneDocIDEntriesPurged++
		}
		it.Next()
	}
	return purged, it.Error()
}

func collectTextV2DocMapTombstoneOrdinals(snap *backenddb.Snapshot, catalog *collectionCatalog, def TextIndexDefinition, status textV2IndexStatusValue, out map[uint64]struct{}, checkBudget func() error) error {
	rootName := collectionTextV2DocMapRootName(catalog.meta.Name, def.Name)
	it, err := collectionIteratorAtCatalogRoot(snap, catalog, rootName, nil, nil, false)
	if err != nil || it == nil {
		return err
	}
	defer func() { _ = it.Close() }()
	for it.Valid() {
		if checkBudget != nil {
			if err := checkBudget(); err != nil {
				return err
			}
		}
		if it.IsDeleted() {
			it.Next()
			continue
		}
		key := it.UnsafeKey()
		if bytes.Equal(key, encodeTextV2FormatKey()) {
			it.Next()
			continue
		}
		blockStart, err := decodeTextV2BlockKey(key)
		if err != nil {
			return err
		}
		block, err := decodeTextV2DocMapBlockValue(it.ValueCopy(nil))
		if err != nil {
			return err
		}
		if block.BlockStart != blockStart || block.BlockSize != textV2DefaultDocMapBlockSize {
			return errMalformedTextStorage("text-v2 docmap tombstone collection block key/value mismatch")
		}
		for _, entry := range block.Entries {
			if entry.Ordinal >= status.NextOrdinal || entry.Generation > status.DocMapGeneration {
				return errMalformedTextStorage("text-v2 docmap tombstone collection entry outside status snapshot")
			}
			if entry.tombstoned() {
				out[entry.Ordinal] = struct{}{}
			}
		}
		it.Next()
	}
	return it.Error()
}

func collectTextV2NormTombstoneOrdinals(snap *backenddb.Snapshot, catalog *collectionCatalog, def TextIndexDefinition, status textV2IndexStatusValue, out map[uint64]struct{}, checkBudget func() error) error {
	rootName := collectionTextV2NormBlocksRootName(catalog.meta.Name, def.Name)
	it, err := collectionIteratorAtCatalogRoot(snap, catalog, rootName, nil, nil, false)
	if err != nil || it == nil {
		return err
	}
	defer func() { _ = it.Close() }()
	for it.Valid() {
		if checkBudget != nil {
			if err := checkBudget(); err != nil {
				return err
			}
		}
		if it.IsDeleted() {
			it.Next()
			continue
		}
		key := it.UnsafeKey()
		if bytes.Equal(key, encodeTextV2FormatKey()) {
			it.Next()
			continue
		}
		blockStart, err := decodeTextV2BlockKey(key)
		if err != nil {
			return err
		}
		block, err := decodeTextV2NormBlockValue(it.ValueCopy(nil))
		if err != nil {
			return err
		}
		if block.BlockStart != blockStart || block.BlockSize != textV2DefaultNormBlockSize || block.FieldCount != uint32(len(def.Fields)) {
			return errMalformedTextStorage("text-v2 norm tombstone collection block key/value mismatch")
		}
		for _, entry := range block.Entries {
			if entry.Ordinal >= status.NextOrdinal || entry.Generation > status.NormGeneration {
				return errMalformedTextStorage("text-v2 norm tombstone collection entry outside status snapshot")
			}
			if entry.tombstoned() {
				out[entry.Ordinal] = struct{}{}
			}
		}
		it.Next()
	}
	return it.Error()
}

func (p *textV2RewritePlan) purgeTextV2DocMapTombstones(snap *backenddb.Snapshot, catalog *collectionCatalog, def TextIndexDefinition, purged map[uint64]struct{}, checkBudget func() error) error {
	rootName := collectionTextV2DocMapRootName(catalog.meta.Name, def.Name)
	it, err := collectionIteratorAtCatalogRoot(snap, catalog, rootName, nil, nil, false)
	if err != nil || it == nil {
		return err
	}
	defer func() { _ = it.Close() }()
	for it.Valid() {
		if checkBudget != nil {
			if err := checkBudget(); err != nil {
				return err
			}
		}
		if it.IsDeleted() {
			it.Next()
			continue
		}
		key := it.UnsafeKey()
		if bytes.Equal(key, encodeTextV2FormatKey()) {
			it.Next()
			continue
		}
		blockStart, err := decodeTextV2BlockKey(key)
		if err != nil {
			return err
		}
		block, err := decodeTextV2DocMapBlockValue(it.ValueCopy(nil))
		if err != nil {
			return err
		}
		if block.BlockStart != blockStart || block.BlockSize != textV2DefaultDocMapBlockSize {
			return errMalformedTextStorage("text-v2 docmap tombstone purge block key/value mismatch")
		}
		kept := block.Entries[:0]
		changed := false
		for _, entry := range block.Entries {
			if _, ok := purged[entry.Ordinal]; ok && entry.tombstoned() {
				changed = true
				p.stats.TombstoneDocMapEntriesPurged++
				continue
			}
			kept = append(kept, entry)
		}
		if changed {
			block.Entries = append([]textV2DocMapEntry(nil), kept...)
			if len(block.Entries) == 0 {
				if err := p.workspace.admitMutation(); err != nil {
					return err
				}
				p.docMapTable.DeleteSteal(append([]byte(nil), key...))
			} else {
				if err := p.workspace.admitMutation(); err != nil {
					return err
				}
				p.docMapTable.SetSteal(append([]byte(nil), key...), encodeTextV2DocMapBlockValue(block))
			}
		}
		it.Next()
	}
	return it.Error()
}

func (p *textV2RewritePlan) purgeTextV2NormTombstones(snap *backenddb.Snapshot, catalog *collectionCatalog, def TextIndexDefinition, purged map[uint64]struct{}, checkBudget func() error) error {
	rootName := collectionTextV2NormBlocksRootName(catalog.meta.Name, def.Name)
	it, err := collectionIteratorAtCatalogRoot(snap, catalog, rootName, nil, nil, false)
	if err != nil || it == nil {
		return err
	}
	defer func() { _ = it.Close() }()
	for it.Valid() {
		if checkBudget != nil {
			if err := checkBudget(); err != nil {
				return err
			}
		}
		if it.IsDeleted() {
			it.Next()
			continue
		}
		key := it.UnsafeKey()
		if bytes.Equal(key, encodeTextV2FormatKey()) {
			it.Next()
			continue
		}
		blockStart, err := decodeTextV2BlockKey(key)
		if err != nil {
			return err
		}
		block, err := decodeTextV2NormBlockValue(it.ValueCopy(nil))
		if err != nil {
			return err
		}
		if block.BlockStart != blockStart || block.BlockSize != textV2DefaultNormBlockSize || block.FieldCount != uint32(len(def.Fields)) {
			return errMalformedTextStorage("text-v2 norm tombstone purge block key/value mismatch")
		}
		kept := block.Entries[:0]
		changed := false
		for _, entry := range block.Entries {
			if _, ok := purged[entry.Ordinal]; ok && entry.tombstoned() {
				changed = true
				p.stats.TombstoneNormEntriesPurged++
				continue
			}
			kept = append(kept, entry)
		}
		if changed {
			block.Entries = append([]textV2NormBlockEntry(nil), kept...)
			if len(block.Entries) == 0 {
				if err := p.workspace.admitMutation(); err != nil {
					return err
				}
				p.normTable.DeleteSteal(append([]byte(nil), key...))
			} else {
				if err := p.workspace.admitMutation(); err != nil {
					return err
				}
				p.normTable.SetSteal(append([]byte(nil), key...), encodeTextV2NormBlockValue(block))
			}
		}
		it.Next()
	}
	return it.Error()
}

type textV2RewriteOrphanTermStats struct {
	term  string
	stats textV2TermStatsValue
}

type textV2RewriteTermStatsCursor struct {
	it               iterator.UnsafeIterator
	budget           *textV2RewriteBudget
	formatKey        [2]byte
	termStatsScanned uint64
	valid            bool
	rawTermPrefix    []byte
	rawTermBytes     []byte
	stats            textV2TermStatsValue
}

func newTextV2RewriteTermStatsCursor(
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	rootName string,
	budget *textV2RewriteBudget,
) (*textV2RewriteTermStatsCursor, error) {
	it, err := collectionIteratorAtCatalogRoot(snap, catalog, rootName, nil, nil, false)
	if err != nil || it == nil {
		return &textV2RewriteTermStatsCursor{}, err
	}
	cursor := &textV2RewriteTermStatsCursor{
		it:        it,
		budget:    budget,
		formatKey: [2]byte{textV2KeyVersion, textV2KeyKindFormat},
	}
	if err := cursor.fillCurrent(); err != nil {
		cursor.close()
		return nil, err
	}
	return cursor, nil
}

func (c *textV2RewriteTermStatsCursor) clearCurrent() {
	if c == nil {
		return
	}
	c.valid = false
	c.rawTermPrefix = nil
	c.rawTermBytes = nil
	c.stats = textV2TermStatsValue{}
}

func (c *textV2RewriteTermStatsCursor) close() {
	if c == nil {
		return
	}
	c.clearCurrent()
	if c.it != nil {
		_ = c.it.Close()
		c.it = nil
	}
}

func (c *textV2RewriteTermStatsCursor) fillCurrent() error {
	if c == nil || c.it == nil {
		return nil
	}
	for c.it.Valid() {
		if c.budget != nil {
			if err := c.budget.check(); err != nil {
				c.clearCurrent()
				return err
			}
		}
		if c.it.IsDeleted() {
			c.it.Next()
			continue
		}
		raw := c.it.UnsafeKey()
		if bytes.Equal(raw, c.formatKey[:]) {
			c.it.Next()
			continue
		}
		if len(raw) < 2 {
			c.clearCurrent()
			return errMalformedTextStorage("short text-v2 stats key")
		}
		if raw[0] != textV2KeyVersion {
			c.clearCurrent()
			return errUnsupportedTextStorageVersion("text-v2 stats key", raw[0])
		}
		kind := raw[1]
		cur := textCursor{buf: raw[2:]}
		switch kind {
		case textV2KeyKindCorpusStats:
			if cur.remaining() != 0 {
				c.clearCurrent()
				return errMalformedTextStorage("text-v2 corpus stats key has trailing bytes")
			}
			c.it.Next()
			continue
		case textV2KeyKindFieldStats, textV2KeyKindTermStats:
			rawBytes, err := cur.readBytes()
			if err != nil {
				c.clearCurrent()
				return errMalformedTextStorage("text-v2 stats key value: %v", err)
			}
			if cur.remaining() != 0 {
				c.clearCurrent()
				return errMalformedTextStorage("text-v2 stats key has trailing bytes")
			}
			if len(raw)-2-len(rawBytes) != textUvarintLen(uint64(len(rawBytes))) {
				c.clearCurrent()
				return errMalformedTextStorage("non-canonical text-v2 stats key")
			}
			if kind == textV2KeyKindFieldStats {
				c.it.Next()
				continue
			}
			c.termStatsScanned++
			if c.budget != nil {
				if err := c.budget.checkTermCount(c.termStatsScanned); err != nil {
					c.clearCurrent()
					return err
				}
			}
			stats, err := decodeTextV2TermStatsValue(c.it.UnsafeValue())
			if err != nil {
				c.clearCurrent()
				return err
			}
			c.rawTermPrefix = raw[2:]
			c.rawTermBytes = rawBytes
			c.stats = stats
			c.valid = true
			return nil
		default:
			c.clearCurrent()
			return errMalformedTextStorage("unsupported text-v2 stats key kind %d", kind)
		}
	}
	c.clearCurrent()
	return c.it.Error()
}

func (c *textV2RewriteTermStatsCursor) step() error {
	if c == nil || c.it == nil {
		return nil
	}
	c.clearCurrent()
	c.it.Next()
	return c.fillCurrent()
}

func (c *textV2RewriteTermStatsCursor) lookupForPostingTerm(
	postingRawTermPrefix []byte,
	orphans *[]textV2RewriteOrphanTermStats,
) (textV2TermStatsValue, error) {
	if c == nil {
		return textV2TermStatsValue{}, nil
	}
	for c.valid {
		cmp := bytes.Compare(c.rawTermPrefix, postingRawTermPrefix)
		if cmp < 0 {
			*orphans = append(*orphans, textV2RewriteOrphanTermStats{
				term:  string(c.rawTermBytes),
				stats: c.stats,
			})
			if err := c.step(); err != nil {
				return textV2TermStatsValue{}, err
			}
			continue
		}
		if cmp == 0 {
			stats := c.stats
			if err := c.step(); err != nil {
				return textV2TermStatsValue{}, err
			}
			return stats, nil
		}
		return textV2TermStatsValue{}, nil
	}
	if c.it != nil {
		if err := c.it.Error(); err != nil {
			return textV2TermStatsValue{}, err
		}
	}
	return textV2TermStatsValue{}, nil
}

func (c *textV2RewriteTermStatsCursor) drainRemaining(orphans *[]textV2RewriteOrphanTermStats) error {
	if c == nil {
		return nil
	}
	for c.valid {
		*orphans = append(*orphans, textV2RewriteOrphanTermStats{
			term:  string(c.rawTermBytes),
			stats: c.stats,
		})
		if err := c.step(); err != nil {
			return err
		}
	}
	if c.it != nil {
		if err := c.it.Error(); err != nil {
			return err
		}
	}
	return nil
}

func resetTextV2RewritePlanTables(plan *textV2RewritePlan) {
	if plan == nil {
		return
	}
	resetCollectionTables([]memtable.Table{plan.postingBlocksTable, plan.termsTable, plan.docIDTable, plan.docMapTable, plan.normTable, plan.generationsTable})
}

func textV2RewriteMergeStateFromStats(stats TextIndexStorageStats) string {
	if stats.Version != TextIndexVersionV2 {
		return TextIndexRewriteMergeStateNotApplicable
	}
	if stats.V2DeletedDocs != 0 || stats.V2MicroPostingBlocks != 0 || stats.V2DeltaPostingBlocks != 0 {
		return TextIndexRewriteMergeStatePending
	}
	return TextIndexRewriteMergeStateCompacted
}
