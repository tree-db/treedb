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

type textV2PostingRewriteTerm struct {
	term                  string
	oldKeys               [][]byte
	keySlab               []byte
	entries               []textV2PostingBlockEntry
	live                  []textV2PostingBlockEntry
	freqSlab              []uint32
	liveByOrd             map[uint64]textV2PostingBlockEntry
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

func (t *textV2PostingRewriteTerm) reset(term string) {
	t.term = term
	t.oldKeys = t.oldKeys[:0]
	t.keySlab = t.keySlab[:0]
	t.entries = t.entries[:0]
	t.live = t.live[:0]
	t.freqSlab = t.freqSlab[:0]
	if len(t.liveByOrd) > 0 {
		clear(t.liveByOrd)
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

type textV2RewriteCachedBlock struct {
	key        textV2RewriteBlockKey
	blockStart uint64
	blockSize  uint32
	fieldCount uint32
	entries    []textV2RewriteValidityEntry
	bytes      int
	cowBytes   uint64
	prev       *textV2RewriteCachedBlock
	next       *textV2RewriteCachedBlock
}

func (b *textV2RewriteCachedBlock) find(ordinal uint64) (textV2RewriteValidityEntry, bool) {
	i := sort.Search(len(b.entries), func(i int) bool { return b.entries[i].Ordinal >= ordinal })
	if i < len(b.entries) && b.entries[i].Ordinal == ordinal {
		return b.entries[i], true
	}
	return textV2RewriteValidityEntry{}, false
}

func textV2RewriteCachedBlockBytes(entries []textV2RewriteValidityEntry) int {
	return int(unsafe.Sizeof(textV2RewriteCachedBlock{})) + cap(entries)*int(unsafe.Sizeof(textV2RewriteValidityEntry{}))
}

type textV2RewriteBlockCache struct {
	maxBytes      int
	retainedBytes int
	peakBytes     int
	evictions     uint64
	hits          uint64
	misses        uint64

	cowLease     *memtable.COWExternalLease
	baseCharge   uint64
	mapHighWater int
	mapCharge    uint64
	liveCharge   uint64
	srcCharge    uint64
	peakCowBytes uint64

	blocks map[textV2RewriteBlockKey]*textV2RewriteCachedBlock
	head   *textV2RewriteCachedBlock
	tail   *textV2RewriteCachedBlock

	normReaderInit   bool
	normReader       *backenddb.SnapshotRootReader
	docMapReaderInit bool
	docMapReader     *backenddb.SnapshotRootReader
	rawScratch       []byte
}

func textV2RewriteBlockCacheMapCharge(highWater int) uint64 {
	if highWater <= 0 {
		return 0
	}
	// Go maps retain power-of-two table capacity across single-entry deletes.
	// Charge nextPow2(highWater) slots (min 8) with key+value+control bytes
	// plus table header overhead; refunded only when cache.blocks is set to nil.
	slots := uint64(8)
	need := uint64(highWater)
	for slots < need && slots <= (^uint64(0)>>1) {
		slots <<= 1
	}
	slotBytes := uint64(unsafe.Sizeof(textV2RewriteBlockKey{})) + uint64(unsafe.Sizeof((*textV2RewriteCachedBlock)(nil))) + 8
	if slots > (^uint64(0)-64)/slotBytes {
		return ^uint64(0)
	}
	return memtable.COWAllocationCharge(slots*slotBytes + 64)
}

func textV2RewriteCOWSum(a, b, c, d uint64) (uint64, bool) {
	if b > ^uint64(0)-a {
		return 0, false
	}
	ab := a + b
	if c > ^uint64(0)-ab {
		return 0, false
	}
	abc := ab + c
	if d > ^uint64(0)-abc {
		return 0, false
	}
	return abc + d, true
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
		baseCharge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(textV2RewriteBlockCache{})))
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

func (cache *textV2RewriteBlockCache) close() {
	if cache == nil {
		return
	}
	cache.blocks = nil
	cache.head = nil
	cache.tail = nil
	cache.rawScratch = nil
	cache.normReader = nil
	cache.docMapReader = nil
	cache.retainedBytes = 0
	cache.mapHighWater = 0
	cache.mapCharge = 0
	cache.liveCharge = 0
	cache.srcCharge = 0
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
	total, ok := textV2RewriteCOWSum(cache.baseCharge, cache.mapCharge, cache.liveCharge, cache.srcCharge)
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

// dropMap releases cache.blocks backing storage once empty and refunds mapCharge.
func (cache *textV2RewriteBlockCache) dropMap() {
	if cache == nil {
		return
	}
	cache.blocks = nil
	cache.mapHighWater = 0
	if cache.mapCharge > 0 {
		cache.mapCharge = 0
		_ = cache.resizeCOWLease()
	}
}

// reclaimOne evicts one LRU cached block (and drops the map backing if it
// becomes empty) or drops an empty allocated map to release COW budget.
func (cache *textV2RewriteBlockCache) reclaimOne() bool {
	if cache == nil {
		return false
	}
	if cache.tail != nil {
		cache.evictTail()
		if len(cache.blocks) == 0 && cache.blocks != nil {
			cache.dropMap()
		}
		return true
	}
	if cache.blocks != nil && (cache.mapCharge > 0 || cache.mapHighWater > 0) {
		cache.dropMap()
		return true
	}
	return false
}

// reclaimAll evicts all cached blocks and drops the map backing storage.
func (cache *textV2RewriteBlockCache) reclaimAll() bool {
	if cache == nil {
		return false
	}
	reclaimed := false
	for cache.tail != nil {
		cache.evictTail()
		reclaimed = true
	}
	if cache.blocks != nil && (cache.mapCharge > 0 || cache.mapHighWater > 0) {
		cache.dropMap()
		reclaimed = true
	}
	return reclaimed
}

func (cache *textV2RewriteBlockCache) reserveSource(n uint64) error {
	if cache.cowLease == nil || n == 0 {
		return nil
	}
	charge := memtable.COWAllocationCharge(n)
	for {
		if charge > ^uint64(0)-cache.srcCharge {
			return memtable.ErrCOWCapacity
		}
		nextSrc := cache.srcCharge + charge
		total, ok := textV2RewriteCOWSum(cache.baseCharge, cache.mapCharge, cache.liveCharge, nextSrc)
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
	if cache.cowLease == nil {
		return 0, nil
	}
	entryBytes := uint64(entryCount) * uint64(unsafe.Sizeof(textV2RewriteValidityEntry{}))
	// Map backing storage is charged separately via mapCharge (high-water until
	// cache.blocks is dropped); liveCharge tracks only cached nodes and slices.
	nodeCharge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(textV2RewriteCachedBlock{}))) +
		memtable.COWAllocationCharge(entryBytes)
	incomingRetained := int(unsafe.Sizeof(textV2RewriteCachedBlock{})) + entryCount*int(unsafe.Sizeof(textV2RewriteValidityEntry{}))
	maxBytes := cache.effectiveMaxBytes()
	if incomingRetained <= maxBytes {
		for cache.tail != nil && cache.retainedBytes+incomingRetained > maxBytes {
			cache.evictTail()
		}
	}
	for {
		if nodeCharge > ^uint64(0)-cache.liveCharge {
			return 0, memtable.ErrCOWCapacity
		}
		nextLive := cache.liveCharge + nodeCharge
		total, ok := textV2RewriteCOWSum(cache.baseCharge, cache.mapCharge, nextLive, cache.srcCharge)
		if !ok {
			return 0, memtable.ErrCOWCapacity
		}
		err := cache.cowLease.Resize(total)
		if err == nil {
			cache.liveCharge = nextLive
			if total > cache.peakCowBytes {
				cache.peakCowBytes = total
			}
			return nodeCharge, nil
		}
		if errors.Is(err, memtable.ErrCOWCapacity) && cache.reclaimOne() {
			continue
		}
		return 0, err
	}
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

func (cache *textV2RewriteBlockCache) reserveMapGrowth(nextEntries int) error {
	if nextEntries <= cache.mapHighWater {
		return nil
	}
	wantCharge := textV2RewriteBlockCacheMapCharge(nextEntries)
	if cache.cowLease == nil {
		cache.mapHighWater = nextEntries
		cache.mapCharge = wantCharge
		return nil
	}
	if wantCharge <= cache.mapCharge {
		cache.mapHighWater = nextEntries
		return nil
	}
	for {
		total, ok := textV2RewriteCOWSum(cache.baseCharge, wantCharge, cache.liveCharge, cache.srcCharge)
		if !ok {
			return memtable.ErrCOWCapacity
		}
		err := cache.cowLease.Resize(total)
		if err == nil {
			cache.mapHighWater = nextEntries
			cache.mapCharge = wantCharge
			if total > cache.peakCowBytes {
				cache.peakCowBytes = total
			}
			return nil
		}
		if errors.Is(err, memtable.ErrCOWCapacity) && cache.tail != nil {
			cache.evictTail()
			// Evicting one entry may reduce len(cache.blocks)+1 back within the
			// existing mapHighWater, avoiding any map growth altogether.
			if len(cache.blocks)+1 <= cache.mapHighWater {
				return nil
			}
			continue
		}
		return err
	}
}

func (cache *textV2RewriteBlockCache) moveToFront(node *textV2RewriteCachedBlock) {
	if cache.head == node {
		return
	}
	if node.prev != nil {
		node.prev.next = node.next
	}
	if node.next != nil {
		node.next.prev = node.prev
	}
	if cache.tail == node {
		cache.tail = node.prev
	}
	node.prev = nil
	node.next = cache.head
	if cache.head != nil {
		cache.head.prev = node
	} else {
		cache.tail = node
	}
	cache.head = node
}

func (cache *textV2RewriteBlockCache) pushFront(node *textV2RewriteCachedBlock) {
	node.prev = nil
	node.next = cache.head
	if cache.head != nil {
		cache.head.prev = node
	} else {
		cache.tail = node
	}
	cache.head = node
}

func (cache *textV2RewriteBlockCache) removeNode(node *textV2RewriteCachedBlock) {
	if node.prev != nil {
		node.prev.next = node.next
	} else if cache.head == node {
		cache.head = node.next
	}
	if node.next != nil {
		node.next.prev = node.prev
	} else if cache.tail == node {
		cache.tail = node.prev
	}
	node.prev = nil
	node.next = nil
}

func (cache *textV2RewriteBlockCache) evictTail() {
	victim := cache.tail
	if victim == nil {
		return
	}
	cache.removeNode(victim)
	delete(cache.blocks, victim.key)
	cache.retainedBytes -= victim.bytes
	if victim.cowBytes > 0 {
		cache.releaseDecoded(victim.cowBytes)
	}
	cache.evictions++
}

func (cache *textV2RewriteBlockCache) put(node *textV2RewriteCachedBlock) (bool, error) {
	maxBytes := cache.effectiveMaxBytes()
	if existing, ok := cache.blocks[node.key]; ok {
		cache.removeNode(existing)
		delete(cache.blocks, node.key)
		cache.retainedBytes -= existing.bytes
		if existing.cowBytes > 0 {
			cache.releaseDecoded(existing.cowBytes)
		}
	}
	if node.bytes > maxBytes {
		for cache.tail != nil && cache.retainedBytes > maxBytes {
			cache.evictTail()
		}
		return false, nil
	}
	for cache.tail != nil && cache.retainedBytes+node.bytes > maxBytes {
		cache.evictTail()
	}
	nextLen := len(cache.blocks) + 1
	if err := cache.reserveMapGrowth(nextLen); err != nil {
		if errors.Is(err, memtable.ErrCOWCapacity) {
			return false, nil
		}
		return false, err
	}
	if cache.blocks == nil {
		cache.blocks = make(map[textV2RewriteBlockKey]*textV2RewriteCachedBlock)
	}
	cache.blocks[node.key] = node
	cache.pushFront(node)
	cache.retainedBytes += node.bytes
	if cache.retainedBytes > cache.peakBytes {
		cache.peakBytes = cache.retainedBytes
	}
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
	if raw != nil {
		cache.rawScratch = raw
	}
	return raw, found, err
}

func decodeTextV2RewriteNormBlock(raw []byte) (*textV2RewriteCachedBlock, error) {
	return decodeTextV2RewriteNormBlockWithAdmit(raw, nil, nil)
}

func decodeTextV2RewriteNormBlockWithAdmit(raw []byte, reserve func(int) (uint64, error), release func(uint64)) (_ *textV2RewriteCachedBlock, retErr error) {
	cur, err := textV2ValueCursor(raw, textV2NormBlockValueVersion, "norm block")
	if err != nil {
		return nil, err
	}
	blockStart, err := cur.readUvarint()
	if err != nil {
		return nil, errMalformedTextStorage("text-v2 norm block start: %v", err)
	}
	blockSizeRaw, err := cur.readUvarint()
	if err != nil {
		return nil, errMalformedTextStorage("text-v2 norm block size: %v", err)
	}
	fieldCountRaw, err := cur.readUvarint()
	if err != nil {
		return nil, errMalformedTextStorage("text-v2 norm field count: %v", err)
	}
	entryCount, err := cur.readUvarint()
	if err != nil {
		return nil, errMalformedTextStorage("text-v2 norm entry count: %v", err)
	}
	if entryCount > uint64(cur.remaining()+1) {
		return nil, errMalformedTextStorage("text-v2 norm entry count too large")
	}
	blockSize := checkedTextUint32(blockSizeRaw)
	fieldCount := checkedTextUint32(fieldCountRaw)
	if err := validateTextV2BlockHeader(blockStart, blockSizeRaw, blockSize, "norm"); err != nil {
		return nil, err
	}
	if uint64(fieldCount) != fieldCountRaw || fieldCount == 0 {
		return nil, errMalformedTextStorage("text-v2 norm field count invalid")
	}
	if entryCount > 0 && fieldCountRaw > 0 && entryCount > uint64(cur.remaining())/fieldCountRaw {
		return nil, errMalformedTextStorage("text-v2 norm field count exceeds remaining payload")
	}
	if entryCount > uint64(int(^uint(0)>>1)) || entryCount*fieldCountRaw > uint64(int(^uint(0)>>1)) {
		return nil, errMalformedTextStorage("text-v2 norm block too large")
	}
	var cowBytes uint64
	if reserve != nil {
		cowBytes, err = reserve(int(entryCount))
		if err != nil {
			return nil, err
		}
		defer func() {
			if retErr != nil && release != nil {
				release(cowBytes)
			}
		}()
	}
	entries := make([]textV2RewriteValidityEntry, 0, int(entryCount))
	var prev uint64
	for i := uint64(0); i < entryCount; i++ {
		ordinal, err := cur.readUvarint()
		if err != nil {
			return nil, errMalformedTextStorage("text-v2 norm entry[%d] ordinal: %v", i, err)
		}
		generation, err := cur.readUvarint()
		if err != nil {
			return nil, errMalformedTextStorage("text-v2 norm entry[%d] generation: %v", i, err)
		}
		if cur.remaining() == 0 {
			return nil, errMalformedTextStorage("text-v2 norm entry[%d] missing flags", i)
		}
		flags := cur.buf[cur.pos]
		cur.pos++
		if err := validateTextV2BlockEntry(blockStart, blockSize, ordinal, generation, flags, prev, i, "norm"); err != nil {
			return nil, err
		}
		for j := uint32(0); j < fieldCount; j++ {
			length, err := cur.readUvarint()
			if err != nil {
				return nil, errMalformedTextStorage("text-v2 norm entry[%d] field[%d] length: %v", i, j, err)
			}
			if uint64(checkedTextUint32(length)) != length {
				return nil, errMalformedTextStorage("text-v2 norm entry[%d] field[%d] length overflows uint32", i, j)
			}
		}
		entries = append(entries, textV2RewriteValidityEntry{Ordinal: ordinal, Generation: generation, Flags: flags})
		prev = ordinal
	}
	if cur.remaining() != 0 {
		return nil, errMalformedTextStorage("text-v2 norm trailing bytes")
	}
	return &textV2RewriteCachedBlock{
		blockStart: blockStart,
		blockSize:  blockSize,
		fieldCount: fieldCount,
		entries:    entries,
		bytes:      textV2RewriteCachedBlockBytes(entries),
		cowBytes:   cowBytes,
	}, nil
}

func decodeTextV2RewriteDocMapBlock(raw []byte) (*textV2RewriteCachedBlock, error) {
	return decodeTextV2RewriteDocMapBlockWithAdmit(raw, nil, nil)
}

func decodeTextV2RewriteDocMapBlockWithAdmit(raw []byte, reserve func(int) (uint64, error), release func(uint64)) (_ *textV2RewriteCachedBlock, retErr error) {
	cur, err := textV2ValueCursor(raw, textV2DocMapValueVersion, "docmap block")
	if err != nil {
		return nil, err
	}
	blockStart, err := cur.readUvarint()
	if err != nil {
		return nil, errMalformedTextStorage("text-v2 docmap block start: %v", err)
	}
	blockSizeRaw, err := cur.readUvarint()
	if err != nil {
		return nil, errMalformedTextStorage("text-v2 docmap block size: %v", err)
	}
	entryCount, err := cur.readUvarint()
	if err != nil {
		return nil, errMalformedTextStorage("text-v2 docmap entry count: %v", err)
	}
	if entryCount > uint64(cur.remaining()+1) {
		return nil, errMalformedTextStorage("text-v2 docmap entry count too large")
	}
	blockSize := checkedTextUint32(blockSizeRaw)
	if err := validateTextV2BlockHeader(blockStart, blockSizeRaw, blockSize, "docmap"); err != nil {
		return nil, err
	}
	if entryCount > uint64(int(^uint(0)>>1)) {
		return nil, errMalformedTextStorage("text-v2 docmap block too large")
	}
	var cowBytes uint64
	if reserve != nil {
		cowBytes, err = reserve(int(entryCount))
		if err != nil {
			return nil, err
		}
		defer func() {
			if retErr != nil && release != nil {
				release(cowBytes)
			}
		}()
	}
	entries := make([]textV2RewriteValidityEntry, 0, int(entryCount))
	var prev uint64
	for i := uint64(0); i < entryCount; i++ {
		ordinal, err := cur.readUvarint()
		if err != nil {
			return nil, errMalformedTextStorage("text-v2 docmap entry[%d] ordinal: %v", i, err)
		}
		generation, err := cur.readUvarint()
		if err != nil {
			return nil, errMalformedTextStorage("text-v2 docmap entry[%d] generation: %v", i, err)
		}
		if cur.remaining() == 0 {
			return nil, errMalformedTextStorage("text-v2 docmap entry[%d] missing flags", i)
		}
		flags := cur.buf[cur.pos]
		cur.pos++
		documentID, err := cur.readBytes()
		if err != nil {
			return nil, errMalformedTextStorage("text-v2 docmap entry[%d] document id: %v", i, err)
		}
		if err := validateTextV2BlockEntry(blockStart, blockSize, ordinal, generation, flags, prev, i, "docmap"); err != nil {
			return nil, err
		}
		if len(documentID) == 0 {
			return nil, errMalformedTextStorage("text-v2 docmap entry[%d] missing document id", i)
		}
		entries = append(entries, textV2RewriteValidityEntry{Ordinal: ordinal, Generation: generation, Flags: flags})
		prev = ordinal
	}
	if cur.remaining() != 0 {
		return nil, errMalformedTextStorage("text-v2 docmap trailing bytes")
	}
	return &textV2RewriteCachedBlock{
		blockStart: blockStart,
		blockSize:  blockSize,
		entries:    entries,
		bytes:      textV2RewriteCachedBlockBytes(entries),
		cowBytes:   cowBytes,
	}, nil
}

func (cache *textV2RewriteBlockCache) normBlockAt(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, blockStart uint64) (*textV2RewriteCachedBlock, bool, error) {
	if blockStart == 0 {
		return nil, false, errMalformedTextStorage("text-v2 invalid norm block start")
	}
	key := textV2RewriteBlockKey{kind: textV2RewriteBlockKindNorm, blockStart: blockStart}
	if block, ok := cache.blocks[key]; ok {
		cache.hits++
		cache.moveToFront(block)
		return block, true, nil
	}
	cache.misses++
	var blockKeyBuf [10]byte
	blockKeyBuf[0] = textV2KeyVersion
	blockKeyBuf[1] = textV2KeyKindBlock
	binary.BigEndian.PutUint64(blockKeyBuf[2:], blockStart)
	var decoded *textV2RewriteCachedBlock
	if catalog != nil && catalog.nativeText != nil {
		found, err := func() (bool, error) {
			defer cache.releaseSource()
			return catalog.nativeText.withRecordAdmitted(ctx.normBlocksRootName, blockKeyBuf[:], cache.reserveSource, func(raw []byte) error {
				var decodeErr error
				decoded, decodeErr = decodeTextV2RewriteNormBlockWithAdmit(raw, cache.reserveDecoded, cache.releaseDecoded)
				return decodeErr
			})
		}()
		if err != nil {
			return nil, false, err
		}
		if !found {
			return nil, false, errMalformedTextStorage("missing text-v2 norm block %d", blockStart)
		}
	} else {
		raw, found, err := cache.getLegacyBlockRaw(snap, catalog, textV2RewriteBlockKindNorm, ctx.normBlocksRootName, blockKeyBuf[:])
		if err != nil {
			return nil, false, err
		}
		if !found {
			return nil, false, errMalformedTextStorage("missing text-v2 norm block %d", blockStart)
		}
		decoded, err = decodeTextV2RewriteNormBlockWithAdmit(raw, cache.reserveDecoded, cache.releaseDecoded)
		if err != nil {
			return nil, false, err
		}
	}
	if decoded.blockStart != blockStart || decoded.blockSize != textV2DefaultNormBlockSize || decoded.fieldCount != uint32(len(ctx.fieldNames)) {
		cache.releaseDecoded(decoded.cowBytes)
		return nil, false, errMalformedTextStorage("text-v2 norm block key/value mismatch")
	}
	decoded.key = key
	cached, err := cache.put(decoded)
	if err != nil {
		cache.releaseDecoded(decoded.cowBytes)
		return nil, false, err
	}
	return decoded, cached, nil
}

func (cache *textV2RewriteBlockCache) normEntry(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, ordinal uint64) (textV2RewriteValidityEntry, bool, error) {
	blockStart := textV2OrdinalBlockStart(ordinal, textV2DefaultNormBlockSize)
	if blockStart == 0 {
		return textV2RewriteValidityEntry{}, false, errMalformedTextStorage("text-v2 invalid norm ordinal %d", ordinal)
	}
	block, cached, err := cache.normBlockAt(snap, catalog, ctx, blockStart)
	if err != nil {
		return textV2RewriteValidityEntry{}, false, err
	}
	if !cached {
		defer cache.releaseDecoded(block.cowBytes)
	}
	entry, found := block.find(ordinal)
	if !found {
		return textV2RewriteValidityEntry{}, false, errMalformedTextStorage("missing text-v2 norm entry for ordinal %d", ordinal)
	}
	if entry.Ordinal >= ctx.status.NextOrdinal || entry.Generation > ctx.status.NormGeneration {
		return textV2RewriteValidityEntry{}, false, errMalformedTextStorage("text-v2 norm entry outside status snapshot")
	}
	return entry, true, nil
}

func (cache *textV2RewriteBlockCache) docMapBlockAt(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, blockStart uint64) (*textV2RewriteCachedBlock, bool, error) {
	if blockStart == 0 {
		return nil, false, errMalformedTextStorage("text-v2 invalid docmap block start")
	}
	key := textV2RewriteBlockKey{kind: textV2RewriteBlockKindDocMap, blockStart: blockStart}
	if block, ok := cache.blocks[key]; ok {
		cache.hits++
		cache.moveToFront(block)
		return block, true, nil
	}
	cache.misses++
	var blockKeyBuf [10]byte
	blockKeyBuf[0] = textV2KeyVersion
	blockKeyBuf[1] = textV2KeyKindBlock
	binary.BigEndian.PutUint64(blockKeyBuf[2:], blockStart)
	var decoded *textV2RewriteCachedBlock
	if catalog != nil && catalog.nativeText != nil {
		found, err := func() (bool, error) {
			defer cache.releaseSource()
			return catalog.nativeText.withRecordAdmitted(ctx.docMapRootName, blockKeyBuf[:], cache.reserveSource, func(raw []byte) error {
				var decodeErr error
				decoded, decodeErr = decodeTextV2RewriteDocMapBlockWithAdmit(raw, cache.reserveDecoded, cache.releaseDecoded)
				return decodeErr
			})
		}()
		if err != nil {
			return nil, false, err
		}
		if !found {
			return nil, false, errMalformedTextStorage("missing text-v2 docmap block %d", blockStart)
		}
	} else {
		raw, found, err := cache.getLegacyBlockRaw(snap, catalog, textV2RewriteBlockKindDocMap, ctx.docMapRootName, blockKeyBuf[:])
		if err != nil {
			return nil, false, err
		}
		if !found {
			return nil, false, errMalformedTextStorage("missing text-v2 docmap block %d", blockStart)
		}
		decoded, err = decodeTextV2RewriteDocMapBlockWithAdmit(raw, cache.reserveDecoded, cache.releaseDecoded)
		if err != nil {
			return nil, false, err
		}
	}
	if decoded.blockStart != blockStart || decoded.blockSize != textV2DefaultDocMapBlockSize {
		cache.releaseDecoded(decoded.cowBytes)
		return nil, false, errMalformedTextStorage("text-v2 docmap block key/value mismatch")
	}
	decoded.key = key
	cached, err := cache.put(decoded)
	if err != nil {
		cache.releaseDecoded(decoded.cowBytes)
		return nil, false, err
	}
	return decoded, cached, nil
}

func (cache *textV2RewriteBlockCache) docMapEntry(snap *backenddb.Snapshot, catalog *collectionCatalog, ctx *textV2SearchContext, ordinal uint64) (textV2RewriteValidityEntry, bool, error) {
	blockStart := textV2OrdinalBlockStart(ordinal, textV2DefaultDocMapBlockSize)
	if blockStart == 0 {
		return textV2RewriteValidityEntry{}, false, errMalformedTextStorage("text-v2 invalid docmap ordinal %d", ordinal)
	}
	block, cached, err := cache.docMapBlockAt(snap, catalog, ctx, blockStart)
	if err != nil {
		return textV2RewriteValidityEntry{}, false, err
	}
	if !cached {
		defer cache.releaseDecoded(block.cowBytes)
	}
	entry, found := block.find(ordinal)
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
	termStats, err := readTextV2RewriteTermStats(snap, catalog, termsRootName, budget)
	if err != nil {
		if errors.Is(err, errTextV2RewriteBudgetExhausted) {
			return markBudgetExhausted()
		}
		resetTextV2RewritePlanTables(plan)
		return nil, err
	}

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
	scanErr := scanTextV2PostingRewriteTerms(snap, catalog, postingRootName, budget, func(term *textV2PostingRewriteTerm) error {
		statsForTerm := termStats[term.term]
		if err := plan.processRewriteTerm(snap, catalog, def, searchCtx, status, cache, term, statsForTerm, target, opts.Force, budget.check); err != nil {
			return err
		}
		delete(termStats, term.term)
		return budget.check()
	})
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

	if len(termStats) > 0 {
		terms := make([]string, 0, len(termStats))
		for term := range termStats {
			terms = append(terms, term)
		}
		sort.Strings(terms)
		for _, term := range terms {
			if err := budget.check(); err != nil {
				if errors.Is(err, errTextV2RewriteBudgetExhausted) {
					return markBudgetExhausted()
				}
				resetTextV2RewritePlanTables(plan)
				return nil, err
			}
			stats := termStats[term]
			plan.stats.TermsScanned++
			if stats.DocumentFrequency != 0 || stats.TotalTermFrequency != 0 {
				return nil, errMalformedTextStorage("text-v2 term %q has live stats but no posting blocks", term)
			}
			if stats.PostingBlockCount != 0 {
				if err := plan.workspace.admitMutation(); err != nil {
					resetTextV2RewritePlanTables(plan)
					return nil, err
				}
				plan.termsTable.DeleteSteal(encodeTextV2TermStatsKey(term))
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
		live = term.live[:0]
		for _, entry := range term.liveByOrd {
			if checkBudget != nil {
				if err := checkBudget(); err != nil {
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
	newKeySet := make(map[string]struct{}, len(newBlocks))
	for _, block := range newBlocks {
		if checkBudget != nil {
			if err := checkBudget(); err != nil {
				return err
			}
		}
		newKeySet[string(block.Key)] = struct{}{}
		if err := admitMutation(); err != nil {
			return err
		}
		p.postingBlocksTable.SetSteal(append([]byte(nil), block.Key...), append([]byte(nil), block.Value...))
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
	reusable := &textV2PostingRewriteTerm{liveByOrd: make(map[uint64]textV2PostingBlockEntry)}
	hasCurrent := false
	flush := func() error {
		if !hasCurrent {
			return nil
		}
		return fn(reusable)
	}
	formatKey := encodeTextV2FormatKey()
	var scannerBuf textV2PostingBlockEntryScanner
	var scratch []uint32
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
		reusable.oldKeys = append(reusable.oldKeys, reusable.keySlab[keyOff:len(reusable.keySlab):len(reusable.keySlab)])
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
			var freqs []uint32
			if len(entry.FieldFrequencies) > 0 {
				off := len(reusable.freqSlab)
				reusable.freqSlab = append(reusable.freqSlab, entry.FieldFrequencies...)
				freqs = reusable.freqSlab[off : off+len(entry.FieldFrequencies) : off+len(entry.FieldFrequencies)]
			}
			reusable.entries = append(reusable.entries, textV2PostingBlockEntry{
				Ordinal:          entry.Ordinal,
				Generation:       entry.Generation,
				TermFrequency:    entry.TermFrequency,
				FieldFrequencies: freqs,
				Flags:            entry.Flags,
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

func readTextV2RewriteTermStats(snap *backenddb.Snapshot, catalog *collectionCatalog, rootName string, budget *textV2RewriteBudget) (map[string]textV2TermStatsValue, error) {
	it, err := collectionIteratorAtCatalogRoot(snap, catalog, rootName, nil, nil, false)
	if err != nil || it == nil {
		return nil, err
	}
	defer func() { _ = it.Close() }()
	out := make(map[string]textV2TermStatsValue)
	var termStatsScanned uint64
	formatKey := encodeTextV2FormatKey()
	var valBuf []byte
	for it.Valid() {
		if budget != nil {
			if err := budget.check(); err != nil {
				return nil, err
			}
		}
		if it.IsDeleted() {
			it.Next()
			continue
		}
		key := it.UnsafeKey()
		if bytes.Equal(key, formatKey) {
			it.Next()
			continue
		}
		statsKey, err := decodeTextV2StatsKey(key)
		if err != nil {
			return nil, err
		}
		if statsKey.Kind != textV2KeyKindTermStats {
			it.Next()
			continue
		}
		termStatsScanned++
		if budget != nil {
			if err := budget.checkTermCount(termStatsScanned); err != nil {
				return nil, err
			}
		}
		valBuf = it.ValueCopy(valBuf[:0])
		stats, err := decodeTextV2TermStatsValue(valBuf)
		if err != nil {
			return nil, err
		}
		out[statsKey.Value] = stats
		it.Next()
	}
	return out, it.Error()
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
