package collections

import (
	"bytes"
	"encoding/json"
	"errors"
	"math/bits"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
	"treedb.dev/internal/commandwalapply"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/tree"
	"treedb.dev/internal/txnhistory"
	"treedb.dev/internal/valuelog"
)

// NativeJSONTxn uses the existing conditional transaction's single opening cut.
// The frontend stages ordered row operations per captured scalar-indexed JSON collection
// and one raw point Set in the original P1 batch.
// Get observes that opening plus its own ordered staged row operations. Commit never reruns the
// body; only the original immutable mutations are composed after validation.
type nativeTypedUpdateImage struct {
	prior   []byte
	updated []byte
}

type nativePooledByteChunks struct {
	chunks         [][]byte // bounded pool of byte chunks; sum(cap) <= maxTotalBytes
	largeChunks    [][]byte // strong-pool-only chunks (> maxTotalBytes up to 2 MiB, or overflow when totalBytes+n > maxTotalBytes)
	used           int      // chunks[:used] are live in the current tx (never aliased)
	totalBytes     int      // sum of cap(chunks[i])
	splitSlotPlus1 int      // 1-based index of live chunk with unallocated tail in [splitOff:cap]
	splitOff       int      // next unallocated byte offset within chunks[splitSlotPlus1-1]
}

type nativeTemplateArenaPromo struct {
	slot  int
	arena []byte
}

const (
	nativePooledByteChunksMaxCount      = 256
	nativePooledByteChunksMaxLargeCount = 8
	nativePooledByteChunksMaxOverflow   = 32
)

func (c *nativePooledByteChunks) alloc(pooled bool, n, maxTotalBytes int) []byte {
	if !pooled || n <= 0 {
		return make([]byte, n)
	}
	if n > maxTotalBytes {
		if n >= nativeJSONTxnByteChunkStrongMinCap && n <= nativeJSONTxnByteChunkStrongMaxCap {
			ch := nativeByteChunkStrongPool.get(n, n+(n>>2))
			if ch == nil {
				ch = make([]byte, n)
			}
			if len(c.largeChunks) < nativePooledByteChunksMaxLargeCount {
				c.largeChunks = append(c.largeChunks, ch)
			}
			return ch[:n:n]
		}
		return make([]byte, n)
	}
	bestIdx := -1
	bestCap := 0
	for i := c.used; i < len(c.chunks); i++ {
		chCap := cap(c.chunks[i])
		if chCap >= n && (bestIdx < 0 || chCap < bestCap) {
			bestIdx = i
			bestCap = chCap
			if chCap == n {
				break
			}
		}
	}
	if bestIdx >= 0 && bestCap == n {
		if bestIdx != c.used {
			c.chunks[c.used], c.chunks[bestIdx] = c.chunks[bestIdx], c.chunks[c.used]
		}
		ch := c.chunks[c.used][:n:n]
		c.used++
		return ch
	}
	if c.splitSlotPlus1 > 0 && c.splitSlotPlus1 <= c.used {
		cur := c.chunks[c.splitSlotPlus1-1]
		curRem := cap(cur) - c.splitOff
		if n <= curRem && (bestIdx < 0 || curRem <= bestCap) {
			start := c.splitOff
			end := start + n
			c.splitOff = end
			if end == cap(cur) {
				c.splitSlotPlus1 = 0
				c.splitOff = 0
			}
			return cur[start:end:end]
		}
	}
	if bestIdx >= 0 {
		if bestIdx != c.used {
			c.chunks[c.used], c.chunks[bestIdx] = c.chunks[bestIdx], c.chunks[c.used]
		}
		ch := c.chunks[c.used]
		c.used++
		if rem := cap(ch) - n; rem > 0 {
			if c.splitSlotPlus1 == 0 || c.splitSlotPlus1 > c.used || rem > cap(c.chunks[c.splitSlotPlus1-1])-c.splitOff {
				c.splitSlotPlus1 = c.used
				c.splitOff = n
			}
		}
		return ch[:n:n]
	}
	if n >= nativeJSONTxnByteChunkStrongMinCap && n <= nativeJSONTxnByteChunkStrongMaxCap &&
		len(c.chunks) < nativePooledByteChunksMaxCount && c.totalBytes >= 0 && c.totalBytes+n <= maxTotalBytes {
		avail := maxTotalBytes - c.totalBytes
		if avail > maxTotalBytes {
			avail = maxTotalBytes
		}
		if ch := nativeByteChunkStrongPool.get(n, avail); ch != nil {
			c.chunks = append(c.chunks, ch)
			c.totalBytes += cap(ch)
			if last := len(c.chunks) - 1; c.used < last {
				c.chunks[c.used], c.chunks[last] = c.chunks[last], c.chunks[c.used]
			}
			c.used++
			if rem := cap(ch) - n; rem > 0 {
				if c.splitSlotPlus1 == 0 || c.splitSlotPlus1 > c.used || rem > cap(c.chunks[c.splitSlotPlus1-1])-c.splitOff {
					c.splitSlotPlus1 = c.used
					c.splitOff = n
				}
			}
			return ch[:n:n]
		}
	}
	if len(c.chunks) < nativePooledByteChunksMaxCount && c.totalBytes+n <= maxTotalBytes {
		// Allocate exact n bytes so backing matches caller's COWAllocationCharge(n) 1:1.
		ch := make([]byte, n)
		c.chunks = append(c.chunks, ch)
		c.totalBytes += cap(ch)
		if last := len(c.chunks) - 1; c.used < last {
			c.chunks[c.used], c.chunks[last] = c.chunks[last], c.chunks[c.used]
		}
		c.used++
		return ch[:n:n]
	}
	if c.used < len(c.chunks) && c.used < nativePooledByteChunksMaxCount {
		freeBytes := 0
		for i := c.used; i < len(c.chunks); i++ {
			freeBytes += cap(c.chunks[i])
		}
		if c.totalBytes-freeBytes+n <= maxTotalBytes {
			ch := make([]byte, n)
			for len(c.chunks) >= nativePooledByteChunksMaxCount || c.totalBytes+cap(ch) > maxTotalBytes {
				smallIdx := c.used
				smallCap := cap(c.chunks[smallIdx])
				for i := c.used + 1; i < len(c.chunks); i++ {
					if cc := cap(c.chunks[i]); cc < smallCap {
						smallIdx = i
						smallCap = cc
					}
				}
				last := len(c.chunks) - 1
				c.chunks[smallIdx] = c.chunks[last]
				c.chunks[last] = nil
				c.chunks = c.chunks[:last]
				c.totalBytes -= smallCap
			}
			c.chunks = append(c.chunks, ch)
			c.totalBytes += cap(ch)
			if last := len(c.chunks) - 1; c.used < last {
				c.chunks[c.used], c.chunks[last] = c.chunks[last], c.chunks[c.used]
			}
			c.used++
			return ch[:n:n]
		}
	}
	if n >= nativeJSONTxnByteChunkStrongMinCap && n <= nativeJSONTxnByteChunkStrongMaxCap {
		ch := nativeByteChunkStrongPool.get(n, n+(n>>2))
		if ch == nil {
			ch = make([]byte, n)
		}
		if len(c.largeChunks) < nativePooledByteChunksMaxOverflow {
			c.largeChunks = append(c.largeChunks, ch)
		}
		return ch[:n:n]
	}
	return make([]byte, n)
}

func (c *nativePooledByteChunks) retainAllocated(buf []byte, maxTotalBytes int) bool {
	if cap(buf) == 0 || cap(buf) > maxTotalBytes {
		return false
	}
	if len(c.chunks) >= nativePooledByteChunksMaxCount || c.totalBytes+cap(buf) > maxTotalBytes {
		return false
	}
	c.chunks = append(c.chunks, buf[:cap(buf)])
	c.totalBytes += cap(buf)
	c.used = len(c.chunks)
	return true
}

func (c *nativePooledByteChunks) retainLargeForStrongPool(buf []byte) {
	cc := cap(buf)
	if cc < nativeJSONTxnByteChunkStrongMinCap || cc > nativeJSONTxnByteChunkStrongMaxCap {
		return
	}
	if len(c.largeChunks) < nativePooledByteChunksMaxOverflow {
		c.largeChunks = append(c.largeChunks, buf[:cc:cc])
	}
}

func (c *nativePooledByteChunks) reset(pooled bool) {
	c.used = 0
	c.splitSlotPlus1 = 0
	c.splitOff = 0
	if !pooled {
		*c = nativePooledByteChunks{}
		return
	}
	if len(c.largeChunks) > 0 {
		for i, ch := range c.largeChunks {
			c.largeChunks[i] = nil
			if ch != nil {
				_ = nativeByteChunkStrongPool.put(ch)
			}
		}
		c.largeChunks = c.largeChunks[:0]
	}
}

// releaseToStrongPool returns eligible byte chunks (>= minCap && <= maxCap) to
// pool and detaches accepted chunks from c so *NativeJSONTxn (in sync.Pool) and
// the strong pool never alias the same backing array. Unaccepted or below-minCap
// chunks remain attached to c with accurate totalBytes. Any remaining
// strong-only largeChunks are always detached and returned to pool so
// *NativeJSONTxn never retains >maxTotalBytes chunks in sync.Pool.
func (c *nativePooledByteChunks) releaseToStrongPool(pool *nativeByteChunkFreelist) {
	if pool == nil || (len(c.chunks) == 0 && len(c.largeChunks) == 0) {
		return
	}
	if len(c.largeChunks) > 0 {
		for i, ch := range c.largeChunks {
			c.largeChunks[i] = nil
			if ch != nil {
				_ = pool.put(ch)
			}
		}
		c.largeChunks = c.largeChunks[:0]
	}
	if len(c.chunks) == 0 {
		c.used = 0
		c.splitSlotPlus1 = 0
		c.splitOff = 0
		return
	}
	kept := 0
	keptBytes := 0
	for i := 0; i < len(c.chunks); i++ {
		ch := c.chunks[i]
		if pool.put(ch) {
			c.chunks[i] = nil
			continue
		}
		if kept != i {
			c.chunks[kept] = ch
			c.chunks[i] = nil
		}
		kept++
		keptBytes += cap(ch)
	}
	c.chunks = c.chunks[:kept]
	c.totalBytes = keptBytes
	c.used = 0
	c.splitSlotPlus1 = 0
	c.splitOff = 0
}

type nativeCommitLifecycleHooks interface {
	wantsBeforeDurableWait() bool
	beforeDurableWaitHook(installed bool)
	afterCommitNativeFallbackHook(installed bool)
}

type nativeJSONTxnBinding struct {
	name                    string
	incarnation             uint64
	probe                   NativeJSONRead
	plan                    *nativeJSONLogicalInsert
	typed                   *nativeTypedDelta
	typedUpdateImages       map[string]nativeTypedUpdateImage
	projection              *trustedFloat32Projection
	effects                 []txnhistory.Effect
	prebuiltEffects         *txnhistory.PrebuiltEffects
	hasCapacityBarrier      bool
	hasCapacityBarrierKnown bool
	rows                    nativeJSONRows
	stageCharge             uint64
	validation              indexEncodeArena
	retainedScalar          indexEncodeArena
	validationLease         *memtable.COWExternalLease
	validationCharge        uint64
	resolvedFinal           nativeJSONResolvedFinalRows
	templates               templateV1Resolver
	templateResolverStorage nativeTemplateResolver
	templateRecords         []templateV1Record
	templateLearned         []templateV1LearnedTemplate
	allowSourceImport       bool
	allowStored             bool
	learnTemplates          bool
	primaryOnlyBSONSet      bool
	trustedBSON             bool
	docCountDelta           int64
	docCountInvalidate      bool
	singlePlan              nativeJSONLogicalInsert
	singleMutation          [1]memtable.COWMutation
	singleEffect            [1]txnhistory.Effect
	inlineValStates         [4][][]byte
	inlineValRefs           [4][]byte
	inlineScalarBuf         [64]byte
	inlineScalarStates      [4][][]byte
	inlineScalarRefs        [4][]byte
	directPlanHandle        nativeCRUDPlanPoolHandle
}
type NativeJSONTxn struct {
	mu                                sync.Mutex
	db                                *backenddb.DB
	core                              backenddb.NativeConditionalTxn
	bindings                          []nativeJSONTxnBinding
	singleBinding                     [1]nativeJSONTxnBinding
	members                           []commitlog.CompositeMutationMember
	singleMember                      [1]commitlog.CompositeMutationMember
	count                             int
	imported                          *nativeEngineVersion
	dependencies                      []txnhistory.Dependency
	inlineDeps                        [8]txnhistory.Dependency
	pooledDeps                        []txnhistory.Dependency
	pooledDepsUsed                    int
	pooledDepsHandedOut               bool
	inlinePrefetchIDs                 [256]byte
	inlinePrefetchIDsUsed             int
	inlineStageIDs                    [4][]byte
	inlineStageDocs                   [4]commitlog.CollectionDocument
	inlineStageOrder                  [4]int
	inlineReplaceDocs                 [8]commitlog.CollectionDocument
	inlineReplaceInputs               [8][]byte
	smallDocChunks                    nativePooledByteChunks
	templateScratch                   *insertBatchPlanScratch
	templateArenas                    nativePooledByteChunks
	templateArenaPromos               []nativeTemplateArenaPromo
	depKeySlab                        []byte
	depKeyChunks                      nativePooledByteChunks
	updatePayloadBuf                  []byte
	compositeWALPayloadBuf            []byte
	committedWaveRebasedCount         atomic.Uint32
	batchMutations                    []memtable.COWMutation
	batchMutationsUsed                int
	batchMutationsOverflow            [][]memtable.COWMutation
	batchEffects                      []txnhistory.Effect
	batchEffectsUsed                  int
	batchEffectsOverflow              [][]txnhistory.Effect
	batchRows                         []nativeJSONRow
	batchRowsUsed                     int
	batchRowsOverflow                 [][]nativeJSONRow
	batchChanged                      []preparedBatchUpdate
	batchChangedUsed                  int
	batchChangedOverflow              [][]preparedBatchUpdate
	custody                           *nativeMutationCustody
	rawStaged                         bool
	structuredBSONUpdate              bool
	pooled                            bool
	multiBacking                      *nativeJSONMultiBacking
	txnLeaseVal                       memtable.COWExternalLease
	lease                             *memtable.COWExternalLease
	stageLeases                       []*memtable.COWExternalLease
	singleStageLease                  [1]*memtable.COWExternalLease
	stageLeaseVals                    [nativeJSONMultiPoolMaxCount]memtable.COWExternalLease
	logicalGroup                      nativeJSONLogicalGroup
	preparedPub                       backenddb.NativePreparedPublication
	beforeDurableWait                 func()
	beforeDurableWaitInstalled        bool
	admitStage0                       func(uint64) error
	prepareValidation0                func([]byte) error
	admitCommitFn                     func(uint64) error
	beforeDurableWaitFn               func()
	commitAfterCommit                 func()
	commitHooks                       nativeCommitLifecycleHooks
	commitAfterCommitHooks            nativeCommitLifecycleHooks
	swapPlan                          *nativeCatalogSwapPlan
	commitCountCoords                 []*collectionSchemaCoordinator
	commitCountCoordBuf               [4]*collectionSchemaCoordinator
	commitCountAppliedEarly           bool
	commitReleaseBuffersOnDurableWait bool
	charge                            uint64
	precomputedPayloadCRC             uint32
	hasPrecomputedPayloadCRC          bool
	failure                           error
	beforeLogicalInstall              func()
	afterLogicalInstall               func(installed bool)
	logicalInstallFenceKey            uintptr
	acquireLogicalInstallFence        func()
	bumpLogicalInstallSeq             func(installed bool)
	releaseLogicalInstallFence        func()
	afterCommitNativeFallback         func(logicalInstalled bool)
	fromMVCCManager                   *CollectionManager
	waveRebaseEntries                 []nativeWaveRebaseEntry
}

const (
	nativeJSONMultiPoolMaxCount                 = 4
	nativeJSONTxnPoolMaxBufferBytes             = 2 << 20   // 2 MiB hard ceiling per pooled backing slice
	nativeJSONTxnDepsPoolMaxCap                 = 16384     // 16384 * 88 B = 1.375 MiB <= 2 MiB
	nativeJSONTxnBatchRowsPoolMaxCap            = 16384     // 16384 * 104 B = 1.625 MiB <= 2 MiB
	nativeJSONTxnBatchChangedPoolMaxCap         = 8192      // 8192 * 184 B = 1.4375 MiB <= 2 MiB
	nativeJSONTxnBatchMutPoolMaxCap             = 8192      // 8192 * 88 B = 0.6875 MiB <= 2 MiB
	nativeJSONTxnBatchEffPoolMaxCap             = 16384     // 16384 * 88 B = 1.375 MiB <= 2 MiB
	nativeJSONTxnSmallDocSlabMaxCap             = 512 << 10 // 512 KiB (+448 KiB max retained RSS per pooled NativeJSONTxn; <= 2 MiB ceiling)
	nativeJSONTxnCompositeWALMaxCap             = 256 << 10 // 256 KiB (matches updatePayloadBuf cap; <= 2 MiB ceiling)
	nativeJSONTxnTemplateArenaMaxCap            = 64 << 10
	nativeJSONTxnTemplateScratchMaxCap          = 4096
	nativeJSONTxnDepKeyChunkSlabMaxCap          = 512 << 10
	nativeJSONTxnBatchStrongMinCap              = 128
	nativeJSONTxnBatchStrongMaxBytes            = 32 << 20 // 32 MiB global total across all 4 batch slice strong pools
	nativeJSONTxnBatchStrongPerTypeMaxBytes     = 8 << 20  // 8 MiB per batch slice strong pool
	nativeJSONTxnDepsStrongMinCap               = 16       // 16 minimum dependency slice cap for strong freelist (covers 8->16->32->64->128 growth)
	nativeJSONTxnDepsStrongMaxBytes             = 8 << 20  // 8 MiB global/per-type cap for pooledDeps strong pool
	nativeJSONTxnByteChunkStrongMinCap          = 4096     // 4 KiB minimum byte chunk size for strong freelist
	nativeJSONTxnByteChunkStrongMaxCap          = 2 << 20  // 2 MiB maximum byte chunk size for strong freelist
	nativeJSONTxnByteChunkStrongMaxBytes        = 16 << 20 // 16 MiB global cap for pointer-free []byte chunk strong pool
	nativeJSONTxnTemplatePreparedStrongMinCap   = 64       // 64 minimum templatePrepared slice cap for strong freelist
	nativeJSONTxnTemplatePreparedStrongMaxCap   = 8192     // 8192 maximum templatePrepared slice cap for strong freelist
	nativeJSONTxnTemplatePreparedStrongMaxBytes = 4 << 20  // 4 MiB global cap for cleared templatePrepared [][]byte strong pool
)

// Compile-time guard: every pooled NativeJSONTxn backing slice cap stays <= 2 MiB.
const (
	_ uint = nativeJSONTxnPoolMaxBufferBytes - nativeJSONTxnDepsPoolMaxCap*uint(unsafe.Sizeof(txnhistory.Dependency{}))
	_ uint = nativeJSONTxnPoolMaxBufferBytes - nativeJSONTxnBatchRowsPoolMaxCap*uint(unsafe.Sizeof(nativeJSONRow{}))
	_ uint = nativeJSONTxnPoolMaxBufferBytes - nativeJSONTxnBatchChangedPoolMaxCap*uint(unsafe.Sizeof(preparedBatchUpdate{}))
	_ uint = nativeJSONTxnPoolMaxBufferBytes - nativeJSONTxnBatchMutPoolMaxCap*uint(unsafe.Sizeof(memtable.COWMutation{}))
	_ uint = nativeJSONTxnPoolMaxBufferBytes - nativeJSONTxnBatchEffPoolMaxCap*uint(unsafe.Sizeof(txnhistory.Effect{}))
	_ uint = nativeJSONTxnPoolMaxBufferBytes - nativeJSONTxnSmallDocSlabMaxCap
	_ uint = nativeJSONTxnPoolMaxBufferBytes - nativeJSONTxnCompositeWALMaxCap
	_ uint = nativeJSONTxnPoolMaxBufferBytes - nativeJSONTxnDepKeyChunkSlabMaxCap
	_ uint = nativeJSONTxnBatchStrongMaxBytes - 4*nativeJSONTxnBatchStrongPerTypeMaxBytes
	_ uint = nativeJSONTxnDepsStrongMaxBytes - nativeJSONTxnDepsPoolMaxCap*uint(unsafe.Sizeof(txnhistory.Dependency{}))
	_ uint = nativeJSONTxnByteChunkStrongMaxBytes - nativeJSONTxnByteChunkStrongMaxCap
	_ uint = nativeJSONTxnTemplatePreparedStrongMaxBytes - nativeJSONTxnTemplatePreparedStrongMaxCap*uint(unsafe.Sizeof([]byte(nil)))
)

// nativeBatchSliceStrongPool is a bounded GC-surviving strong freelist for
// cleared, pure-data NativeJSONTxn batch slices. Its mutex is a tiny leaf lock
// never held across t.mu.
type nativeBatchSliceStrongPool[T any] struct {
	mu             sync.Mutex
	slices         [][]T
	bytes          int64
	minCap         int
	maxCap         int
	maxBytes       int64
	elemSize       int64
	globalMaxBytes int64
	globalBytes    *atomic.Int64
}

func (p *nativeBatchSliceStrongPool[T]) effectiveMinCap() int {
	if p.minCap > 0 {
		return p.minCap
	}
	return nativeJSONTxnBatchStrongMinCap
}

func (p *nativeBatchSliceStrongPool[T]) get(minCap int) []T {
	if p == nil || minCap < p.effectiveMinCap() || minCap > p.maxCap || p.elemSize <= 0 {
		return nil
	}
	p.mu.Lock()
	for i := len(p.slices) - 1; i >= 0; i-- {
		s := p.slices[i]
		if cap(s) >= minCap {
			last := len(p.slices) - 1
			p.slices[i] = p.slices[last]
			p.slices[last] = nil
			p.slices = p.slices[:last]
			sz := int64(cap(s)) * p.elemSize
			p.bytes -= sz
			p.mu.Unlock()
			if p.globalBytes != nil {
				p.globalBytes.Add(-sz)
			}
			return s[:0]
		}
	}
	p.mu.Unlock()
	return nil
}

func (p *nativeBatchSliceStrongPool[T]) smallerBytesLocked(maxCap int) int64 {
	var total int64
	for _, ev := range p.slices {
		if ec := cap(ev); ec < maxCap {
			total += int64(ec) * p.elemSize
		}
	}
	return total
}

// evictSmallerLocked removes strictly smaller entries (cap < maxCap), smallest
// first, until at least need bytes are freed. Caller must hold p.mu and have
// verified smallerBytesLocked(maxCap) >= need.
func (p *nativeBatchSliceStrongPool[T]) evictSmallerLocked(maxCap int, need int64) int64 {
	var freed int64
	for freed < need {
		smallIdx := -1
		smallCap := 0
		for i, ev := range p.slices {
			ec := cap(ev)
			if ec < maxCap && (smallIdx < 0 || ec < smallCap) {
				smallIdx = i
				smallCap = ec
			}
		}
		if smallIdx < 0 {
			break
		}
		last := len(p.slices) - 1
		p.slices[smallIdx] = p.slices[last]
		p.slices[last] = nil
		p.slices = p.slices[:last]
		freed += int64(smallCap) * p.elemSize
	}
	return freed
}

func (p *nativeBatchSliceStrongPool[T]) putWithEvictionGlobal(s []T, c int, sz int64) bool {
	p.mu.Lock()
	var typeNeed int64
	if sz > p.maxBytes-p.bytes {
		typeNeed = sz - (p.maxBytes - p.bytes)
	}
	smallerBytes := p.smallerBytesLocked(c)
	if smallerBytes < typeNeed {
		p.mu.Unlock()
		return false
	}
	for {
		cur := p.globalBytes.Load()
		var globalNeed int64
		if cur >= p.globalMaxBytes {
			globalNeed = sz
		} else if sz > p.globalMaxBytes-cur {
			globalNeed = sz - (p.globalMaxBytes - cur)
		}
		need := typeNeed
		if globalNeed > need {
			need = globalNeed
		}
		if need > smallerBytes {
			p.mu.Unlock()
			return false
		}
		// Invariant: both typeNeed and globalNeed are <= sz, so delta >= 0.
		delta := sz - need
		if p.globalBytes.CompareAndSwap(cur, cur+delta) {
			freed := p.evictSmallerLocked(c, need)
			p.slices = append(p.slices, s[:0])
			p.bytes = p.bytes - freed + sz
			p.mu.Unlock()
			if extra := freed - need; extra > 0 {
				p.globalBytes.Add(-extra)
			}
			return true
		}
	}
}

func (p *nativeBatchSliceStrongPool[T]) put(s []T) bool {
	if p == nil || p.elemSize <= 0 {
		return false
	}
	c := cap(s)
	if c < p.effectiveMinCap() || c > p.maxCap {
		return false
	}
	sz := int64(c) * p.elemSize
	if sz <= 0 || sz > p.maxBytes || sz > p.globalMaxBytes {
		return false
	}
	if p.globalBytes != nil {
		for {
			cur := p.globalBytes.Load()
			if cur >= p.globalMaxBytes || sz > p.globalMaxBytes-cur {
				return p.putWithEvictionGlobal(s, c, sz)
			}
			if p.globalBytes.CompareAndSwap(cur, cur+sz) {
				break
			}
		}
	}
	p.mu.Lock()
	if sz > p.maxBytes-p.bytes {
		need := sz - (p.maxBytes - p.bytes)
		if p.smallerBytesLocked(c) < need {
			p.mu.Unlock()
			if p.globalBytes != nil {
				p.globalBytes.Add(-sz)
			}
			return false
		}
		freed := p.evictSmallerLocked(c, need)
		p.slices = append(p.slices, s[:0])
		p.bytes = p.bytes - freed + sz
		p.mu.Unlock()
		if p.globalBytes != nil && freed > 0 {
			p.globalBytes.Add(-freed)
		}
		return true
	}
	p.slices = append(p.slices, s[:0])
	p.bytes += sz
	p.mu.Unlock()
	return true
}

func (p *nativeBatchSliceStrongPool[T]) retainedBytes() int64 {
	if p == nil {
		return 0
	}
	p.mu.Lock()
	b := p.bytes
	p.mu.Unlock()
	return b
}

func (p *nativeBatchSliceStrongPool[T]) drain() [][]T {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	old := p.slices
	p.slices = nil
	drained := p.bytes
	p.bytes = 0
	p.mu.Unlock()
	if p.globalBytes != nil && drained > 0 {
		p.globalBytes.Add(-drained)
	}
	return old
}

var nativeJSONTxnBatchStrongTotalBytes atomic.Int64

var (
	nativeJSONTxnBatchRowsStrongPool = nativeBatchSliceStrongPool[nativeJSONRow]{
		maxCap:         nativeJSONTxnBatchRowsPoolMaxCap,
		maxBytes:       nativeJSONTxnBatchStrongPerTypeMaxBytes,
		elemSize:       int64(unsafe.Sizeof(nativeJSONRow{})),
		globalMaxBytes: nativeJSONTxnBatchStrongMaxBytes,
		globalBytes:    &nativeJSONTxnBatchStrongTotalBytes,
	}
	nativeJSONTxnBatchChangedStrongPool = nativeBatchSliceStrongPool[preparedBatchUpdate]{
		maxCap:         nativeJSONTxnBatchChangedPoolMaxCap,
		maxBytes:       nativeJSONTxnBatchStrongPerTypeMaxBytes,
		elemSize:       int64(unsafe.Sizeof(preparedBatchUpdate{})),
		globalMaxBytes: nativeJSONTxnBatchStrongMaxBytes,
		globalBytes:    &nativeJSONTxnBatchStrongTotalBytes,
	}
	nativeJSONTxnBatchMutStrongPool = nativeBatchSliceStrongPool[memtable.COWMutation]{
		maxCap:         nativeJSONTxnBatchMutPoolMaxCap,
		maxBytes:       nativeJSONTxnBatchStrongPerTypeMaxBytes,
		elemSize:       int64(unsafe.Sizeof(memtable.COWMutation{})),
		globalMaxBytes: nativeJSONTxnBatchStrongMaxBytes,
		globalBytes:    &nativeJSONTxnBatchStrongTotalBytes,
	}
	nativeJSONTxnBatchEffStrongPool = nativeBatchSliceStrongPool[txnhistory.Effect]{
		maxCap:         nativeJSONTxnBatchEffPoolMaxCap,
		maxBytes:       nativeJSONTxnBatchStrongPerTypeMaxBytes,
		elemSize:       int64(unsafe.Sizeof(txnhistory.Effect{})),
		globalMaxBytes: nativeJSONTxnBatchStrongMaxBytes,
		globalBytes:    &nativeJSONTxnBatchStrongTotalBytes,
	}
	nativeJSONTxnDepsStrongPool = nativeBatchSliceStrongPool[txnhistory.Dependency]{
		minCap:         nativeJSONTxnDepsStrongMinCap,
		maxCap:         nativeJSONTxnDepsPoolMaxCap,
		maxBytes:       nativeJSONTxnDepsStrongMaxBytes,
		elemSize:       int64(unsafe.Sizeof(txnhistory.Dependency{})),
		globalMaxBytes: nativeJSONTxnDepsStrongMaxBytes,
	}
)

const nativeByteChunkBucketCount = 10

func nativeByteChunkClass(c int) int {
	if c <= nativeJSONTxnByteChunkStrongMinCap {
		return 0
	}
	cls := bits.Len(uint(c-1)) - 12
	if cls < 0 {
		return 0
	}
	if cls >= nativeByteChunkBucketCount {
		return nativeByteChunkBucketCount - 1
	}
	return cls
}

// nativeByteChunkFreelist is a bounded GC-surviving strong freelist for
// pointer-free []byte chunks (smallDocChunks and depKeyChunks). Chunks are
// partitioned into 10 power-of-two size-class buckets (4 KiB .. 2 MiB) with
// coldest-bucket LRU eviction so lookups and full-pool evictions run in O(1)
// amortized time and recover cleanly across workload size shifts. Its mutex is
// a tiny leaf lock never held across t.mu.
type nativeByteChunkFreelist struct {
	mu          sync.Mutex
	buckets     [nativeByteChunkBucketCount][][]byte
	bucketBytes [nativeByteChunkBucketCount]int64
	bucketSeq   [nativeByteChunkBucketCount]uint64
	seq         uint64
	bytes       int64
	minCap      int
	maxCap      int
	maxBytes    int64
}

func (p *nativeByteChunkFreelist) get(n, maxAllowedCap int) []byte {
	if p == nil || n < p.minCap || n > p.maxCap || maxAllowedCap < n {
		return nil
	}
	upper := n + (n >> 2)
	if upper < n || upper > maxAllowedCap {
		upper = maxAllowedCap
	}
	if upper > p.maxCap {
		upper = p.maxCap
	}
	startCls := nativeByteChunkClass(n)
	endCls := nativeByteChunkClass(upper)

	p.mu.Lock()
	bestCls := -1
	bestIdx := -1
	bestCap := 0
	for cls := startCls; cls <= endCls; cls++ {
		b := p.buckets[cls]
		for i := len(b) - 1; i >= 0; i-- {
			cc := cap(b[i])
			if cc == n {
				bestCls = cls
				bestIdx = i
				bestCap = cc
				break
			}
			if cc > n && cc <= upper && (bestIdx < 0 || cc < bestCap) {
				bestCls = cls
				bestIdx = i
				bestCap = cc
			}
		}
		if bestIdx >= 0 && bestCap == n {
			break
		}
	}
	if bestIdx < 0 {
		p.mu.Unlock()
		return nil
	}
	b := p.buckets[bestCls]
	ch := b[bestIdx]
	last := len(b) - 1
	b[bestIdx] = b[last]
	b[last] = nil
	p.buckets[bestCls] = b[:last]
	sz := int64(cap(ch))
	p.bucketBytes[bestCls] -= sz
	p.bytes -= sz
	p.seq++
	p.bucketSeq[bestCls] = p.seq
	p.mu.Unlock()
	return ch[:cap(ch):cap(ch)]
}

// evictColdestOtherLocked pops chunks in O(1) per chunk from the coldest
// non-empty size-class buckets other than incomingCls until at least need
// bytes are freed. Caller must hold p.mu and have verified
// p.bytes-p.bucketBytes[incomingCls] >= need.
func (p *nativeByteChunkFreelist) evictColdestOtherLocked(incomingCls int, need int64) int64 {
	var freed int64
	for freed < need {
		evCls := -1
		var evSeq uint64
		for cls := 0; cls < nativeByteChunkBucketCount; cls++ {
			if cls == incomingCls || len(p.buckets[cls]) == 0 {
				continue
			}
			if evCls < 0 || p.bucketSeq[cls] < evSeq {
				evCls = cls
				evSeq = p.bucketSeq[cls]
			}
		}
		if evCls < 0 {
			break
		}
		b := p.buckets[evCls]
		for len(b) > 0 && freed < need {
			last := len(b) - 1
			ch := b[last]
			b[last] = nil
			b = b[:last]
			sz := int64(cap(ch))
			p.bucketBytes[evCls] -= sz
			freed += sz
		}
		p.buckets[evCls] = b
	}
	return freed
}

func (p *nativeByteChunkFreelist) incompatBytesInBucketLocked(cls, c int) int64 {
	upper := c + (c >> 2)
	if upper < c {
		upper = p.maxCap
	}
	var total int64
	for _, ev := range p.buckets[cls] {
		if ec := cap(ev); ec < c || ec > upper {
			total += int64(ec)
		}
	}
	return total
}

// evictIncompatInBucketLocked removes incompatible entries (cap < c || cap > c+(c>>2))
// from p.buckets[cls] in a single O(N) pass (oldest first) until at least need bytes
// are freed. Caller must hold p.mu and have verified
// incompatBytesInBucketLocked(cls, c) >= need.
func (p *nativeByteChunkFreelist) evictIncompatInBucketLocked(cls, c int, need int64) int64 {
	upper := c + (c >> 2)
	if upper < c {
		upper = p.maxCap
	}
	b := p.buckets[cls]
	var freed int64
	kept := 0
	for i := 0; i < len(b); i++ {
		ch := b[i]
		if freed < need {
			if ec := cap(ch); ec < c || ec > upper {
				freed += int64(ec)
				b[i] = nil
				continue
			}
		}
		if kept != i {
			b[kept] = ch
			b[i] = nil
		}
		kept++
	}
	p.buckets[cls] = b[:kept]
	p.bucketBytes[cls] -= freed
	return freed
}

func (p *nativeByteChunkFreelist) put(ch []byte) bool {
	if p == nil {
		return false
	}
	c := cap(ch)
	if c < p.minCap || c > p.maxCap {
		return false
	}
	sz := int64(c)
	if sz <= 0 || sz > p.maxBytes {
		return false
	}
	cls := nativeByteChunkClass(c)
	p.mu.Lock()
	if sz > p.maxBytes-p.bytes {
		need := sz - (p.maxBytes - p.bytes)
		otherBytes := p.bytes - p.bucketBytes[cls]
		var freed int64
		if otherBytes >= need {
			freed = p.evictColdestOtherLocked(cls, need)
		} else {
			shortfall := need - otherBytes
			if p.incompatBytesInBucketLocked(cls, c) < shortfall {
				p.mu.Unlock()
				return false
			}
			if otherBytes > 0 {
				freed = p.evictColdestOtherLocked(cls, otherBytes)
			}
			if rem := need - freed; rem > 0 {
				freed += p.evictIncompatInBucketLocked(cls, c, rem)
			}
		}
		p.buckets[cls] = append(p.buckets[cls], ch[:cap(ch):cap(ch)])
		p.bucketBytes[cls] += sz
		p.bytes = p.bytes - freed + sz
		p.seq++
		p.bucketSeq[cls] = p.seq
		p.mu.Unlock()
		return true
	}
	p.buckets[cls] = append(p.buckets[cls], ch[:cap(ch):cap(ch)])
	p.bucketBytes[cls] += sz
	p.bytes += sz
	p.seq++
	p.bucketSeq[cls] = p.seq
	p.mu.Unlock()
	return true
}

func (p *nativeByteChunkFreelist) retainedBytes() int64 {
	if p == nil {
		return 0
	}
	p.mu.Lock()
	b := p.bytes
	p.mu.Unlock()
	return b
}

func (p *nativeByteChunkFreelist) drain() [][]byte {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	var old [][]byte
	for cls := 0; cls < nativeByteChunkBucketCount; cls++ {
		if len(p.buckets[cls]) > 0 {
			old = append(old, p.buckets[cls]...)
		}
		p.buckets[cls] = nil
		p.bucketBytes[cls] = 0
		p.bucketSeq[cls] = 0
	}
	p.bytes = 0
	p.seq = 0
	p.mu.Unlock()
	return old
}

var nativeByteChunkStrongPool = nativeByteChunkFreelist{
	minCap:   nativeJSONTxnByteChunkStrongMinCap,
	maxCap:   nativeJSONTxnByteChunkStrongMaxCap,
	maxBytes: nativeJSONTxnByteChunkStrongMaxBytes,
}

// templatePreparedFreelist is a bounded GC-surviving strong freelist for
// cleared template_v1 prepared [][]byte slices. Every element in [:cap(s)] is
// cleared on put so the pool never retains []byte pointers; callers must nil
// their reference whenever put returns true (zero aliasing). Its mutex is a
// tiny leaf lock never held across t.mu.
type templatePreparedFreelist struct {
	mu       sync.Mutex
	slices   [][][]byte
	bytes    int64
	minCap   int
	maxCap   int
	maxBytes int64
}

func (p *templatePreparedFreelist) get(minCap int) [][]byte {
	if p == nil || minCap < p.minCap || minCap > p.maxCap {
		return nil
	}
	p.mu.Lock()
	bestIdx := -1
	bestCap := 0
	for i := len(p.slices) - 1; i >= 0; i-- {
		c := cap(p.slices[i])
		if c == minCap {
			bestIdx = i
			bestCap = c
			break
		}
		if c > minCap && (bestIdx < 0 || c < bestCap) {
			bestIdx = i
			bestCap = c
		}
	}
	if bestIdx < 0 {
		p.mu.Unlock()
		return nil
	}
	s := p.slices[bestIdx]
	last := len(p.slices) - 1
	p.slices[bestIdx] = p.slices[last]
	p.slices[last] = nil
	p.slices = p.slices[:last]
	p.bytes -= int64(cap(s)) * int64(unsafe.Sizeof([]byte(nil)))
	p.mu.Unlock()
	return s[:0]
}

func (p *templatePreparedFreelist) put(s [][]byte) bool {
	if p == nil {
		return false
	}
	c := cap(s)
	if c < p.minCap || c > p.maxCap {
		return false
	}
	elemSize := int64(unsafe.Sizeof([]byte(nil)))
	sz := int64(c) * elemSize
	if sz <= 0 || sz > p.maxBytes {
		return false
	}
	clear(s[:c])
	p.mu.Lock()
	if sz > p.maxBytes-p.bytes {
		need := sz - (p.maxBytes - p.bytes)
		var smallerBytes int64
		for _, ev := range p.slices {
			if ec := cap(ev); ec < c {
				smallerBytes += int64(ec) * elemSize
			}
		}
		if smallerBytes < need {
			p.mu.Unlock()
			return false
		}
		var freed int64
		for freed < need {
			smallIdx := -1
			smallCap := 0
			for i, ev := range p.slices {
				ec := cap(ev)
				if ec < c && (smallIdx < 0 || ec < smallCap) {
					smallIdx = i
					smallCap = ec
				}
			}
			if smallIdx < 0 {
				break
			}
			last := len(p.slices) - 1
			p.slices[smallIdx] = p.slices[last]
			p.slices[last] = nil
			p.slices = p.slices[:last]
			freed += int64(smallCap) * elemSize
		}
		p.slices = append(p.slices, s[:0])
		p.bytes = p.bytes - freed + sz
		p.mu.Unlock()
		return true
	}
	p.slices = append(p.slices, s[:0])
	p.bytes += sz
	p.mu.Unlock()
	return true
}

func (p *templatePreparedFreelist) retainedBytes() int64 {
	if p == nil {
		return 0
	}
	p.mu.Lock()
	b := p.bytes
	p.mu.Unlock()
	return b
}

func (p *templatePreparedFreelist) drain() [][][]byte {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	old := p.slices
	p.slices = nil
	p.bytes = 0
	p.mu.Unlock()
	return old
}

var templatePreparedStrongPool = templatePreparedFreelist{
	minCap:   nativeJSONTxnTemplatePreparedStrongMinCap,
	maxCap:   nativeJSONTxnTemplatePreparedStrongMaxCap,
	maxBytes: nativeJSONTxnTemplatePreparedStrongMaxBytes,
}

const nativeStageSlicePoolMaxCap = 8192

// nativeStageSlicePool is a bounded per-P sync.Pool for strictly-local
// NativeJSONTxn batch staging slices (stageNativeInsert and
// replaceBatchIntoCore). Slices with cap > maxCap are never retained.
// When clearOnPut is true, every element across full capacity [:cap(s)] is
// cleared before returning to the pool so zero pointers or stale booleans are
// retained. Storing *[]T avoids interface boxing allocations on Put.
type nativeStageSlicePool[T any] struct {
	pool       sync.Pool
	maxCap     int
	clearOnPut bool
}

func (p *nativeStageSlicePool[T]) getLen(n int) (*[]T, []T) {
	if n <= 0 {
		return nil, nil
	}
	if n > p.maxCap {
		return nil, make([]T, n)
	}
	if v := p.pool.Get(); v != nil {
		holder := v.(*[]T)
		s := *holder
		if cap(s) >= n {
			return holder, s[:n]
		}
		s = make([]T, n)
		*holder = s[:0]
		return holder, s
	}
	s := make([]T, n)
	holder := new([]T)
	*holder = s[:0]
	return holder, s
}

func (p *nativeStageSlicePool[T]) getCap(n int) (*[]T, []T) {
	if n <= 0 {
		return nil, nil
	}
	if n > p.maxCap {
		return nil, make([]T, 0, n)
	}
	if v := p.pool.Get(); v != nil {
		holder := v.(*[]T)
		s := *holder
		if cap(s) >= n {
			return holder, s[:0]
		}
		s = make([]T, 0, n)
		*holder = s
		return holder, s
	}
	s := make([]T, 0, n)
	holder := new([]T)
	*holder = s
	return holder, s
}

func (p *nativeStageSlicePool[T]) put(holder *[]T) {
	if holder == nil {
		return
	}
	s := *holder
	c := cap(s)
	if c == 0 || c > p.maxCap {
		*holder = nil
		return
	}
	if p.clearOnPut {
		clear(s[:c])
	}
	*holder = s[:0]
	p.pool.Put(holder)
}

var (
	nativeStageByteSlicesPool = nativeStageSlicePool[[]byte]{
		maxCap:     nativeStageSlicePoolMaxCap,
		clearOnPut: true,
	}
	nativeStageDocsPool = nativeStageSlicePool[commitlog.CollectionDocument]{
		maxCap:     nativeStageSlicePoolMaxCap,
		clearOnPut: true,
	}
	nativeStageBoolPool = nativeStageSlicePool[bool]{
		maxCap:     nativeStageSlicePoolMaxCap,
		clearOnPut: true,
	}
	nativeStageIntPool = nativeStageSlicePool[int]{
		maxCap:     nativeStageSlicePoolMaxCap,
		clearOnPut: false,
	}
)

type nativeJSONMultiBacking struct {
	bindings    []nativeJSONTxnBinding
	stageLeases []*memtable.COWExternalLease
	members     []commitlog.CompositeMutationMember
	changes     []nativeJSONPrimaryChange
}

var nativeJSONTxnPool = sync.Pool{
	New: func() any {
		return new(NativeJSONTxn)
	},
}

var nativeJSONMultiBackingPools = [nativeJSONMultiPoolMaxCount - 1]sync.Pool{
	{New: func() any { return newNativeJSONMultiBacking(2) }},
	{New: func() any { return newNativeJSONMultiBacking(3) }},
	{New: func() any { return newNativeJSONMultiBacking(4) }},
}

func newNativeJSONMultiBacking(count int) *nativeJSONMultiBacking {
	return &nativeJSONMultiBacking{
		bindings:    make([]nativeJSONTxnBinding, count),
		stageLeases: make([]*memtable.COWExternalLease, count),
		members:     make([]commitlog.CompositeMutationMember, 0, count),
		changes:     make([]nativeJSONPrimaryChange, count),
	}
}

// Begin binds the collection's original logical incarnation and interpretation.
// Close must be called on every outcome. Database.Close retains database ownership.
func (m *NativeJSONManager) Begin(name string, additional ...string) (result *NativeJSONTxn, resultErr error) {
	return m.begin(name, additional, false, false, nil, false, false)
}

func (m *NativeJSONManager) beginWithPrivateLease(lease *PrivateStagingLease, name string, additional ...string) (*NativeJSONTxn, error) {
	return m.begin(name, additional, false, false, lease, false, lease != nil)
}

func (m *NativeJSONManager) beginWithPrivateLeaseAndRLS(lease *PrivateStagingLease, allowRequiresRLS bool, name string, additional ...string) (*NativeJSONTxn, error) {
	return m.begin(name, additional, false, false, lease, false, lease != nil || allowRequiresRLS)
}

// beginPooled opens a pooled transaction for internal callers (such as
// Transaction.commitNativeLocked) that never expose the handle externally and
// terminate with a single final releasePooled() call.
func (m *NativeJSONManager) beginPooled(name string, additional ...string) (*NativeJSONTxn, error) {
	return m.begin(name, additional, false, true, nil, false, true)
}

// beginPrepared shares the original opening and planner, but never checkpoints
// below an outer collection mutation gate.
func (m *NativeJSONManager) beginPrepared(name string) (*NativeJSONTxn, error) {
	return m.begin(name, nil, true, false, nil, false, true)
}

func (m *NativeJSONManager) beginPreparedWithLease(lease *PrivateStagingLease, name string) (*NativeJSONTxn, error) {
	return m.begin(name, nil, true, false, lease, false, lease != nil)
}

// beginPreparedPooled opens a single-collection prepared transaction backed by
// nativeJSONTxnPool for internal one-shot helpers that never expose the handle
// externally and terminate with a single final releasePooled() call.
func (m *NativeJSONManager) beginPreparedPooled(name string) (*NativeJSONTxn, error) {
	return m.begin(name, nil, true, true, nil, false, true)
}

func (m *NativeJSONManager) beginPreparedPooledWithLease(lease *PrivateStagingLease, name string) (*NativeJSONTxn, error) {
	return m.begin(name, nil, true, true, lease, false, lease != nil)
}

func (m *NativeJSONManager) beginPreparedPooledWithLeaseAndRLS(lease *PrivateStagingLease, name string, allowRequiresRLS bool) (*NativeJSONTxn, error) {
	return m.begin(name, nil, true, true, lease, false, lease != nil || allowRequiresRLS)
}

func (m *NativeJSONManager) begin(name string, additional []string, prepared, pooled bool, privateLease *PrivateStagingLease, allowPrivate, allowRequiresRLS bool) (result *NativeJSONTxn, resultErr error) {
	for {
		tx, err := m.beginOnce(name, additional, prepared, pooled, privateLease, allowPrivate, allowRequiresRLS)
		if err != nil {
			var waitErr errNativePendingTextBackfill
			if !prepared && errors.As(err, &waitErr) {
				if waitFail := waitErr.pending.wait(nil); waitFail != nil {
					return nil, waitFail
				}
				continue
			}
			return nil, err
		}
		return tx, nil
	}
}

func (m *NativeJSONManager) beginOnce(name string, additional []string, prepared, pooled bool, privateLease *PrivateStagingLease, allowPrivate, allowRequiresRLS bool) (result *NativeJSONTxn, resultErr error) {
	if len(additional) >= commitlog.MaxCompositeMutationMembersV1 {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	names := additional
	nameAt := func(i int) string {
		if i == 0 {
			return name
		}
		return names[i-1]
	}
	count := 1 + len(additional)
	for i := 0; i < count; i++ {
		if err := ValidateCollectionName(nameAt(i)); err != nil {
			return nil, err
		}
		for j := 0; j < i; j++ {
			if nameAt(i) == nameAt(j) {
				return nil, backenddb.ErrNativeSemanticUnsupported
			}
		}
	}
	if m == nil || m.db == nil {
		return nil, backenddb.ErrClosed
	}
	var core backenddb.NativeConditionalTxn
	var err error
	if prepared {
		core, err = m.db.BeginPreparedNativeConditionalTxn()
	} else {
		core, err = m.db.BeginNativeConditionalTxn()
	}
	if err != nil {
		return nil, err
	}
	useMultiPool := pooled && count >= 2 && count <= nativeJSONMultiPoolMaxCount
	charge := memtable.COWAllocationCharge(uint64(count)*uint64(unsafe.Sizeof(nativeJSONTxnBinding{}))) + memtable.COWAllocationCharge(uint64(count)*uint64(unsafe.Sizeof((*memtable.COWExternalLease)(nil)))) + memtable.COWAllocationCharge(uint64(unsafe.Sizeof(NativeJSONTxn{}))) + memtable.COWAllocationCharge(uint64(count)*uint64(unsafe.Sizeof(txnhistory.Dependency{})))
	if useMultiPool {
		charge += memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeJSONMultiBacking{}))) +
			memtable.COWAllocationCharge(uint64(count)*uint64(unsafe.Sizeof(commitlog.CompositeMutationMember{}))) +
			memtable.COWAllocationCharge(uint64(count)*uint64(unsafe.Sizeof(nativeJSONPrimaryChange{})))
	}
	for i := 0; i < count; i++ {
		charge += 2 * memtable.COWAllocationCharge(uint64(len(nameAt(i))))
		for _, n := range valuelog.COWInspectionMetadataAllocationSizes() {
			charge += memtable.COWAllocationCharge(n)
		}
	}
	leaseVal, leasePtr, useVal, err := admitNativeResizableValueOrPointer(reclaimAwareAllocator(core, core.NativeAllocator()), charge)
	if err != nil {
		return nil, joinErrors(err, releaseNativeConditionalCore(core))
	}
	var t *NativeJSONTxn
	if pooled && count <= nativeJSONMultiPoolMaxCount {
		t = nativeJSONTxnPool.Get().(*NativeJSONTxn)
		t.db = m.db
		t.core = core
		t.count = count
		t.charge = charge
		t.pooled = true
	} else {
		t = &NativeJSONTxn{db: m.db, core: core, count: count, charge: charge}
	}
	if useVal {
		t.txnLeaseVal = leaseVal
		t.lease = &t.txnLeaseVal
	} else {
		t.lease = leasePtr
	}
	if count == 1 {
		t.bindings = t.singleBinding[:1]
		t.stageLeases = t.singleStageLease[:1]
		t.dependencies = t.inlineDeps[:0]
		t.members = t.singleMember[:0]
	} else if useMultiPool {
		backing := nativeJSONMultiBackingPools[count-2].Get().(*nativeJSONMultiBacking)
		t.multiBacking = backing
		t.bindings = backing.bindings[:count]
		t.stageLeases = backing.stageLeases[:count]
		t.members = backing.members[:0]
		t.dependencies = t.inlineDeps[:0]
	} else {
		if count <= len(t.inlineDeps) {
			t.dependencies = t.inlineDeps[:0]
		} else {
			t.dependencies = make([]txnhistory.Dependency, 0, count)
		}
		t.bindings = make([]nativeJSONTxnBinding, count)
		t.stageLeases = make([]*memtable.COWExternalLease, count)
	}
	defer func() {
		if resultErr != nil {
			resultErr = joinErrors(resultErr, t.releasePooled())
		}
	}()
	base, ok := core.State().(*nativeEngineVersion)
	if core.State() != nil && !ok {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	if base == nil {
		t.imported, err = importNativeJSONCatalog(core)
		if err != nil {
			return nil, err
		}
		base = t.imported
	}
	if base.inventory != nil {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	t.custody, err = newNativeMutationCustody(0, count, reclaimAwareAllocator(core, core.NativeAllocator()))
	if err != nil {
		return nil, err
	}
	for i := 0; i < count; i++ {
		g := &t.bindings[i]
		nameKey := nameAt(i)
		g.probe.capture = core
		g.probe.database = m.db
		c, ok := base.names.Get(nameKey)
		if !ok {
			return nil, tree.ErrKeyNotFound
		}
		leaseForBinding := privateLease
		if i > 0 {
			leaseForBinding = nil
		}
		if !nativeCollectionStateAccessible(m.db, c.schema.meta.Name, c.incarnation, c.schema.meta.PrivateStaging, leaseForBinding, allowPrivate) {
			return nil, tree.ErrKeyNotFound
		}
		if !allowRequiresRLS && c.schema.meta.RequiresRLS {
			return nil, errNativeRequiresRLS
		}
		if c.pendingTextBackfill != nil {
			return nil, errNativePendingTextBackfill{pending: c.pendingTextBackfill}
		}
		if err = nativeTypedProfilePtr(m.db, c.schema.meta); err != nil {
			return nil, err
		}
		if !c.schema.canonicalBSON {
			if _, err = nativeJSONMeta(*c.schema.meta); err != nil {
				return nil, err
			}
		}
		g.name = c.schema.meta.Name
		g.incarnation = c.incarnation
		g.probe.collection = c
		g.probe.meta = *c.schema.meta
		t.dependencies = append(t.dependencies, txnhistory.Dependency{Namespace: txnhistory.Namespace{Kind: txnhistory.CatalogNamespace}, Kind: txnhistory.PointEffect, Key: nativeBorrowedStringBytes(g.name)})
		if domain, ok := c.domains.Get("primary"); ok {
			g.probe.domain, err = newNativeDomainRead(domain, core.Snapshot())
			if err != nil {
				return nil, err
			}
		}
	}
	return t, nil
}

func isCanonicalNativeBSONMeta(meta *CollectionMeta) bool {
	if meta == nil || !nativeBSONSetMeta(meta) ||
		len(meta.VectorIndexes) != 0 || len(meta.TextIndexes) != 0 ||
		meta.Options.DocumentFormat != DocumentFormatBSON {
		return false
	}
	if ValidateCollectionName(meta.Name) != nil {
		return false
	}
	if _, err := backendRootStoragePolicy(meta.Options.DataRootStoragePolicy); err != nil {
		return false
	}
	if _, err := backendRootStoragePolicy(meta.Options.IndexStateStoragePolicy); err != nil {
		return false
	}
	if meta.Options.BufferedIndexedWriteMaxDocuments < 0 ||
		meta.Options.BufferedIndexedWriteMaxBytes < 0 ||
		meta.Options.BufferedIndexedWriteMaxRootRuns < 0 ||
		meta.Options.BufferedIndexedAsyncFlushMaxQueuedUnits < 0 ||
		(meta.Options.DisableBufferedIndexedAsyncFlush && (meta.Options.BufferedIndexedAsyncFlush || meta.Options.BufferedIndexedAsyncFlushMaxQueuedUnits != 0)) {
		return false
	}
	for i := range meta.Indexes {
		idx := &meta.Indexes[i]
		if len(idx.Components) != 0 {
			return false
		}
		switch idx.ValueType {
		case IndexValueString, IndexValueBool, IndexValueInt64, IndexValueDouble, IndexValueBSONOrderedV2:
		default:
			return false
		}
		if i > 0 && meta.Indexes[i-1].Name >= idx.Name {
			return false
		}
		if ValidateIndexName(idx.Name) != nil || ValidateIndexPath(idx.Field) != nil {
			return false
		}
	}
	return true
}
func (g *nativeJSONTxnBinding) namespace() txnhistory.Namespace {
	return txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: g.incarnation, Domain: 1, Interpretation: 1}
}
func (t *NativeJSONTxn) binding(name string) *nativeJSONTxnBinding {
	for i := 0; i < t.count; i++ {
		if name == "" && i == 0 || t.bindings[i].name == name {
			return &t.bindings[i]
		}
	}
	return nil
}

func (t *NativeJSONTxn) hasSpeculativeHeadroom(speculativeBytes uint64) bool {
	if t.core == nil {
		return false
	}
	budget, ok := t.core.NativeAllocator().(*memtable.COWBudget)
	if !ok || budget == nil {
		return false
	}
	// Require ample uncontested headroom (at least 4x the speculative reservation
	// plus a 512 KiB safety margin) before pre-reserving multi-row slab/arena
	// capacity so unused speculative tail bytes can never starve mandatory
	// downstream admissions under tight COW budgets.
	const margin = 512 << 10
	if speculativeBytes > (^uint64(0)-margin)/4 {
		return false
	}
	return budget.HasFastHeadroom(4*speculativeBytes + margin)
}

// trackRead admits a replacement dependency array and new key before allocation.
// The coarse lease conservatively retains previous array capacity until Close;
// no dependency backing is refunded while a descriptor can still borrow it.
func (t *NativeJSONTxn) trackRead(g *nativeJSONTxnBinding, id []byte) error {
	return t.trackDependency(g.namespace(), txnhistory.PointEffect, id, nil)
}
func (t *NativeJSONTxn) trackDependency(namespace txnhistory.Namespace, kind txnhistory.EffectKind, id, end []byte) error {
	size := uint64(unsafe.Sizeof(txnhistory.Dependency{}))
	capacity := cap(t.dependencies)
	var backing uint64
	if len(t.dependencies) == capacity {
		if capacity > int(^uint(0)>>1)/2 {
			return memtable.ErrCOWCapacity
		}
		capacity *= 2
		if capacity == 0 {
			capacity = 1
		}
		if uint64(capacity) > ^uint64(0)/size {
			return memtable.ErrCOWCapacity
		}
		backing = memtable.COWAllocationCharge(uint64(capacity) * size)
	}
	if uint64(len(id)) > ^uint64(0)-uint64(len(end)) {
		return memtable.ErrCOWCapacity
	}
	const nativeDepKeySlabSize = 1024
	totalKeyBytes := uint64(len(id)) + uint64(len(end))
	useInline := totalKeyBytes == 0 || (t.inlinePrefetchIDsUsed <= len(t.inlinePrefetchIDs) && totalKeyBytes <= uint64(len(t.inlinePrefetchIDs)-t.inlinePrefetchIDsUsed))
	useSlab := !useInline && totalKeyBytes <= uint64(cap(t.depKeySlab)-len(t.depKeySlab))
	useNewSlab := false
	var keyCharge uint64
	if !useInline && !useSlab {
		// Only allocate a shared 1 KiB slab when the dependency fits within half
		// the slab (so at least two such dependencies can share it) and ample
		// headroom is available; larger keys use exact standalone copies so they
		// neither waste slab rounding nor clobber an active slab tail for smaller keys.
		if totalKeyBytes <= nativeDepKeySlabSize/2 && t.hasSpeculativeHeadroom(nativeDepKeySlabSize) {
			useNewSlab = true
			keyCharge = memtable.COWAllocationCharge(nativeDepKeySlabSize)
		} else {
			idCharge := memtable.COWAllocationCharge(uint64(len(id)))
			endCharge := memtable.COWAllocationCharge(uint64(len(end)))
			if idCharge > ^uint64(0)-endCharge {
				return memtable.ErrCOWCapacity
			}
			keyCharge = idCharge + endCharge
		}
	}
	if keyCharge > ^uint64(0)-backing || backing+keyCharge > ^uint64(0)-t.charge {
		if useNewSlab {
			useNewSlab = false
			idCharge := memtable.COWAllocationCharge(uint64(len(id)))
			endCharge := memtable.COWAllocationCharge(uint64(len(end)))
			if idCharge > ^uint64(0)-endCharge {
				return memtable.ErrCOWCapacity
			}
			keyCharge = idCharge + endCharge
		}
		if keyCharge > ^uint64(0)-backing || backing+keyCharge > ^uint64(0)-t.charge {
			return memtable.ErrCOWCapacity
		}
	}
	if backing+keyCharge != 0 {
		if err := t.resizeLease(t.charge + backing + keyCharge); err != nil {
			if useNewSlab && errors.Is(err, memtable.ErrCOWCapacity) {
				useNewSlab = false
				idCharge := memtable.COWAllocationCharge(uint64(len(id)))
				endCharge := memtable.COWAllocationCharge(uint64(len(end)))
				if idCharge > ^uint64(0)-endCharge {
					return memtable.ErrCOWCapacity
				}
				keyCharge = idCharge + endCharge
				if keyCharge > ^uint64(0)-backing || backing+keyCharge > ^uint64(0)-t.charge {
					return memtable.ErrCOWCapacity
				}
				if err = t.resizeLease(t.charge + backing + keyCharge); err != nil {
					return err
				}
			} else {
				return err
			}
		}
		t.charge += backing + keyCharge
	}
	if len(t.dependencies) == cap(t.dependencies) {
		t.growDependencies(capacity)
	}
	var keyCopy, endCopy []byte
	if totalKeyBytes > 0 {
		if useInline {
			if len(id) > 0 {
				start := t.inlinePrefetchIDsUsed
				endPos := start + len(id)
				keyCopy = t.inlinePrefetchIDs[start:endPos:endPos]
				copy(keyCopy, id)
				t.inlinePrefetchIDsUsed = endPos
			} else if id != nil {
				keyCopy = []byte{}
			}
			if len(end) > 0 {
				start := t.inlinePrefetchIDsUsed
				endPos := start + len(end)
				endCopy = t.inlinePrefetchIDs[start:endPos:endPos]
				copy(endCopy, end)
				t.inlinePrefetchIDsUsed = endPos
			} else if end != nil {
				endCopy = []byte{}
			}
		} else if useSlab || useNewSlab {
			if useNewSlab {
				t.depKeySlab = t.allocDepKeyChunk(nativeDepKeySlabSize)[:0]
			}
			if len(id) > 0 {
				start := len(t.depKeySlab)
				t.depKeySlab = append(t.depKeySlab, id...)
				keyCopy = t.depKeySlab[start:len(t.depKeySlab):len(t.depKeySlab)]
			} else if id != nil {
				keyCopy = []byte{}
			}
			if len(end) > 0 {
				start := len(t.depKeySlab)
				t.depKeySlab = append(t.depKeySlab, end...)
				endCopy = t.depKeySlab[start:len(t.depKeySlab):len(t.depKeySlab)]
			} else if end != nil {
				endCopy = []byte{}
			}
		} else {
			keyCopy = bytes.Clone(id)
			endCopy = bytes.Clone(end)
		}
	} else {
		if id != nil {
			keyCopy = []byte{}
		}
		if end != nil {
			endCopy = []byte{}
		}
	}
	t.dependencies = append(t.dependencies, txnhistory.Dependency{Namespace: namespace, Kind: kind, Key: keyCopy, End: endCopy})
	return nil
}

// trackPointDependenciesBatch admits one dependency-slice growth (if needed)
// and one contiguous key slab for all ids, performs a single COW lease Resize,
// appends every point dependency, and returns the owned key slices.
func (t *NativeJSONTxn) trackPointDependenciesBatch(namespace txnhistory.Namespace, kind txnhistory.EffectKind, ids [][]byte) ([][]byte, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	owned := make([][]byte, len(ids))
	if err := t.trackPointDependenciesBatchInto(namespace, kind, len(ids), func(i int) []byte { return ids[i] }, owned); err != nil {
		return nil, err
	}
	return owned, nil
}

func sameDepsBacking(a, b []txnhistory.Dependency) bool {
	return cap(a) > 0 && cap(b) > 0 && &a[:1][0] == &b[:1][0]
}

func (t *NativeJSONTxn) clearPooledDepsLocked() {
	if cap(t.pooledDeps) > 0 && t.pooledDepsHandedOut {
		if sameDepsBacking(t.dependencies, t.pooledDeps) {
			used := t.pooledDepsUsed
			if len(t.dependencies) > used {
				used = len(t.dependencies)
			}
			if used > 0 {
				clear(t.pooledDeps[:used])
			}
		} else {
			clear(t.pooledDeps[:cap(t.pooledDeps)])
		}
		t.pooledDeps = t.pooledDeps[:0]
		t.pooledDepsUsed = 0
		t.pooledDepsHandedOut = false
	}
}

func (t *NativeJSONTxn) growDependencies(newCap int) {
	if cap(t.pooledDeps) >= newCap {
		if !sameDepsBacking(t.dependencies, t.pooledDeps) {
			if t.pooledDepsHandedOut {
				clear(t.pooledDeps[:cap(t.pooledDeps)])
				t.pooledDepsUsed = 0
			}
			copy(t.pooledDeps[:len(t.dependencies):newCap], t.dependencies)
		}
		t.dependencies = t.pooledDeps[:len(t.dependencies):newCap]
		t.pooledDepsHandedOut = true
		if len(t.dependencies) > t.pooledDepsUsed {
			t.pooledDepsUsed = len(t.dependencies)
		}
		return
	}
	var next []txnhistory.Dependency
	if t.pooled && newCap >= nativeJSONTxnDepsStrongMinCap && newCap <= nativeJSONTxnDepsPoolMaxCap {
		next = nativeJSONTxnDepsStrongPool.get(newCap)
	}
	var dst []txnhistory.Dependency
	if next != nil {
		dst = next[:len(t.dependencies):newCap]
	} else {
		allocCap := newCap
		if t.pooled && newCap >= nativeJSONTxnDepsStrongMinCap && newCap <= nativeJSONTxnDepsPoolMaxCap {
			allocCap = nativeStrongPoolAllocCap(newCap, nativeJSONTxnDepsStrongMinCap, nativeJSONTxnDepsPoolMaxCap)
		}
		next = make([]txnhistory.Dependency, len(t.dependencies), allocCap)
		dst = next[:len(t.dependencies):newCap]
	}
	copy(dst, t.dependencies)
	oldDeps := t.pooledDeps
	t.clearPooledDepsLocked()
	t.dependencies = dst
	if t.pooled && cap(next) <= nativeJSONTxnDepsPoolMaxCap {
		t.pooledDeps = next[:0]
		t.pooledDepsUsed = len(dst)
		t.pooledDepsHandedOut = true
		if cap(oldDeps) >= nativeJSONTxnDepsStrongMinCap && cap(oldDeps) <= nativeJSONTxnDepsPoolMaxCap {
			_ = nativeJSONTxnDepsStrongPool.put(oldDeps[:0])
		}
	}
}

func depKeyChunkTarget(rem uint64, coarse bool) uint64 {
	if rem >= 32768 {
		return rem &^ uint64(8191)
	}
	if coarse {
		if memtable.COWAllocationCharge(rem) <= rem+512 {
			return rem
		}
		switch {
		case rem >= 16368:
			return 16368
		case rem >= 8176:
			return 8176
		case rem >= 4080:
			return 4080
		case rem >= 2032:
			return 2032
		case rem >= 1008:
			return 1008
		case rem >= 512:
			return 512
		default:
			return rem
		}
	}
	switch {
	case rem >= 512:
		return 512
	case rem >= 256:
		return 256
	case rem >= 128:
		return 128
	case rem >= 64:
		return 64
	case rem >= 32:
		return 32
	default:
		return rem
	}
}

func priceDepKeyChunkedSpill(n, inlineRem, slabRem int, spillBytes uint64, idAt func(int) []byte, coarse bool) (uint64, bool) {
	var (
		totalCharge uint64
		chunkLen    uint64
		rem         = spillBytes
	)
	target := depKeyChunkTarget(rem, coarse)
	for i := 0; i < n; i++ {
		idLen := len(idAt(i))
		if idLen == 0 {
			continue
		}
		if idLen <= inlineRem {
			inlineRem -= idLen
			continue
		}
		if idLen <= slabRem {
			slabRem -= idLen
			continue
		}
		uLen := uint64(idLen)
		if chunkLen > 0 && chunkLen+uLen > target {
			c := memtable.COWAllocationCharge(chunkLen)
			if c > ^uint64(0)-totalCharge {
				return 0, false
			}
			totalCharge += c
			rem -= chunkLen
			chunkLen = 0
			target = depKeyChunkTarget(rem, coarse)
		}
		chunkLen += uLen
	}
	if chunkLen > 0 {
		c := memtable.COWAllocationCharge(chunkLen)
		if c > ^uint64(0)-totalCharge {
			return 0, false
		}
		totalCharge += c
	}
	return totalCharge, true
}

// trackPointDependenciesSliceInto appends point dependencies for ids without
// allocating an index-callback closure on the common inline/slab fast path.
func (t *NativeJSONTxn) trackPointDependenciesSliceInto(namespace txnhistory.Namespace, kind txnhistory.EffectKind, ids [][]byte, ownedDst [][]byte) error {
	n := len(ids)
	if n <= 0 {
		return nil
	}
	if n > int(^uint(0)>>1)-len(t.dependencies) {
		return memtable.ErrCOWCapacity
	}
	var totalIDBytes uint64
	for i := 0; i < n; i++ {
		idLen := uint64(len(ids[i]))
		if idLen > ^uint64(0)-totalIDBytes {
			return memtable.ErrCOWCapacity
		}
		totalIDBytes += idLen
	}
	useInlineKeys := totalIDBytes == 0 || (t.inlinePrefetchIDsUsed <= len(t.inlinePrefetchIDs) && totalIDBytes <= uint64(len(t.inlinePrefetchIDs)-t.inlinePrefetchIDsUsed))
	useSlabKeys := !useInlineKeys && totalIDBytes <= uint64(cap(t.depKeySlab)-len(t.depKeySlab))
	if !useInlineKeys && !useSlabKeys {
		return t.trackPointDependenciesBatchInto(namespace, kind, n, func(i int) []byte { return ids[i] }, ownedDst)
	}
	depSize := uint64(unsafe.Sizeof(txnhistory.Dependency{}))
	needLen := len(t.dependencies) + n
	newCap := cap(t.dependencies)
	var backing uint64
	if needLen > newCap {
		if newCap > 0 && newCap <= int(^uint(0)>>1)/2 && newCap*2 > needLen {
			newCap *= 2
		} else {
			newCap = needLen
		}
		if uint64(newCap) > ^uint64(0)/depSize {
			return memtable.ErrCOWCapacity
		}
		backing = memtable.COWAllocationCharge(uint64(newCap) * depSize)
	}
	if backing > ^uint64(0)-t.charge {
		return memtable.ErrCOWCapacity
	}
	if backing != 0 {
		if err := t.resizeLease(t.charge + backing); err != nil {
			return err
		}
		t.charge += backing
	}
	if needLen > cap(t.dependencies) {
		t.growDependencies(newCap)
	}
	var keySlab []byte
	if totalIDBytes > 0 {
		if useInlineKeys {
			start := t.inlinePrefetchIDsUsed
			end := start + int(totalIDBytes)
			keySlab = t.inlinePrefetchIDs[start:end:end]
			t.inlinePrefetchIDsUsed = end
		} else {
			start := len(t.depKeySlab)
			end := start + int(totalIDBytes)
			keySlab = t.depKeySlab[start:end:end]
			t.depKeySlab = t.depKeySlab[:end]
		}
	}
	off := 0
	for i := 0; i < n; i++ {
		id := ids[i]
		var dst []byte
		if len(id) > 0 {
			dst = keySlab[off : off+len(id) : off+len(id)]
			copy(dst, id)
			off += len(id)
		} else if id != nil {
			dst = []byte{}
		}
		if i < len(ownedDst) {
			ownedDst[i] = dst
		}
		t.dependencies = append(t.dependencies, txnhistory.Dependency{
			Namespace: namespace,
			Kind:      kind,
			Key:       dst,
		})
	}
	return nil
}

func (t *NativeJSONTxn) trackPointDependenciesBatchInto(namespace txnhistory.Namespace, kind txnhistory.EffectKind, n int, idAt func(int) []byte, ownedDst [][]byte) error {
	if n <= 0 {
		return nil
	}
	if n > int(^uint(0)>>1)-len(t.dependencies) {
		return memtable.ErrCOWCapacity
	}
	var totalIDBytes uint64
	for i := 0; i < n; i++ {
		idLen := uint64(len(idAt(i)))
		if idLen > ^uint64(0)-totalIDBytes {
			return memtable.ErrCOWCapacity
		}
		totalIDBytes += idLen
	}
	depSize := uint64(unsafe.Sizeof(txnhistory.Dependency{}))
	needLen := len(t.dependencies) + n
	newCap := cap(t.dependencies)
	var backing uint64
	if needLen > newCap {
		if newCap > 0 && newCap <= int(^uint(0)>>1)/2 && newCap*2 > needLen {
			newCap *= 2
		} else {
			newCap = needLen
		}
		if uint64(newCap) > ^uint64(0)/depSize {
			return memtable.ErrCOWCapacity
		}
		backing = memtable.COWAllocationCharge(uint64(newCap) * depSize)
	}
	const (
		depKeyLayoutFullSlab uint8 = iota
		depKeyLayoutSpillSlab
		depKeyLayoutChunkedCoarse
		depKeyLayoutChunkedStrict
		depKeyLayoutSeparate
	)
	useInlineKeys := totalIDBytes == 0 || (t.inlinePrefetchIDsUsed <= len(t.inlinePrefetchIDs) && totalIDBytes <= uint64(len(t.inlinePrefetchIDs)-t.inlinePrefetchIDsUsed))
	useSlabKeys := !useInlineKeys && totalIDBytes <= uint64(cap(t.depKeySlab)-len(t.depKeySlab))
	keyLayout := depKeyLayoutFullSlab
	var spillBytes uint64
	var keySlabCharge uint64
	if !useInlineKeys && !useSlabKeys {
		fullSlabCharge := memtable.COWAllocationCharge(totalIDBytes)
		// Price candidate layouts: (1) one full heap slab, (2) greedy inline/
		// existing-slab + single spill-only slab, (3) greedy inline/existing-slab
		// + size-class-aligned chunked slabs (coarse or strict zero-waste), and
		// (4) separate per-spill copies. Never charge more than the minimum
		// separate-copy COW charge so optional slab padding cannot starve later
		// callback input clones or replacements under tight COW budgets.
		inlineRem := 0
		if t.inlinePrefetchIDsUsed <= len(t.inlinePrefetchIDs) {
			inlineRem = len(t.inlinePrefetchIDs) - t.inlinePrefetchIDsUsed
		}
		slabRem := cap(t.depKeySlab) - len(t.depKeySlab)
		initInlineRem, initSlabRem := inlineRem, slabRem
		var sepCharge uint64
		sepOverflow := false
		spillCount := 0
		for i := 0; i < n; i++ {
			idLen := len(idAt(i))
			if idLen == 0 {
				continue
			}
			if idLen <= inlineRem {
				inlineRem -= idLen
				continue
			}
			if idLen <= slabRem {
				slabRem -= idLen
				continue
			}
			spillBytes += uint64(idLen)
			spillCount++
			if !sepOverflow {
				c := memtable.COWAllocationCharge(uint64(idLen))
				if c > ^uint64(0)-sepCharge {
					sepOverflow = true
				} else {
					sepCharge += c
				}
			}
		}
		keySlabCharge = fullSlabCharge
		if spillBytes > 0 && spillBytes < totalIDBytes {
			if spillSlabCharge := memtable.COWAllocationCharge(spillBytes); spillSlabCharge < keySlabCharge {
				keySlabCharge = spillSlabCharge
				keyLayout = depKeyLayoutSpillSlab
			}
		}
		if !sepOverflow && sepCharge < keySlabCharge {
			// Separate copies beat a single slab due to Go size-class rounding
			// (e.g. 16-byte ordered PKs in batches of 1,024-4,096 keys).
			// Replace per-key bytes.Clone with size-class-aligned chunked slabs
			// whose total COW charge is strictly <= sepCharge.
			strictLayout := depKeyLayoutSeparate
			strictCharge := sepCharge
			if spillCount >= 2 {
				if c, ok := priceDepKeyChunkedSpill(n, initInlineRem, initSlabRem, spillBytes, idAt, false); ok && c <= sepCharge {
					strictLayout = depKeyLayoutChunkedStrict
					strictCharge = c
				}
			}
			keyLayout = strictLayout
			keySlabCharge = strictCharge
			if spillCount >= 4 {
				if coarseCharge, ok := priceDepKeyChunkedSpill(n, initInlineRem, initSlabRem, spillBytes, idAt, true); ok && coarseCharge <= strictCharge {
					keyLayout = depKeyLayoutChunkedCoarse
					keySlabCharge = coarseCharge
				}
			}
		}
	}
	if keySlabCharge > ^uint64(0)-backing || backing+keySlabCharge > ^uint64(0)-t.charge {
		return memtable.ErrCOWCapacity
	}
	if backing+keySlabCharge != 0 {
		if err := t.resizeLease(t.charge + backing + keySlabCharge); err != nil {
			return err
		}
		t.charge += backing + keySlabCharge
	}
	if needLen > cap(t.dependencies) {
		t.growDependencies(newCap)
	}
	if keyLayout != depKeyLayoutFullSlab {
		var spillSlab []byte
		if keyLayout == depKeyLayoutSpillSlab && spillBytes > 0 {
			spillSlab = t.allocDepKeyChunk(int(spillBytes))
		}
		spillOff := 0
		chunked := keyLayout == depKeyLayoutChunkedCoarse || keyLayout == depKeyLayoutChunkedStrict
		coarse := keyLayout == depKeyLayoutChunkedCoarse
		var chunk []byte
		chunkOff := 0
		remSpill := spillBytes
		for i := 0; i < n; i++ {
			id := idAt(i)
			var dst []byte
			if len(id) > 0 {
				if t.inlinePrefetchIDsUsed <= len(t.inlinePrefetchIDs) && len(id) <= len(t.inlinePrefetchIDs)-t.inlinePrefetchIDsUsed {
					start := t.inlinePrefetchIDsUsed
					end := start + len(id)
					dst = t.inlinePrefetchIDs[start:end:end]
					copy(dst, id)
					t.inlinePrefetchIDsUsed = end
				} else if len(id) <= cap(t.depKeySlab)-len(t.depKeySlab) {
					start := len(t.depKeySlab)
					t.depKeySlab = append(t.depKeySlab, id...)
					dst = t.depKeySlab[start:len(t.depKeySlab):len(t.depKeySlab)]
				} else if keyLayout == depKeyLayoutSpillSlab {
					dst = spillSlab[spillOff : spillOff+len(id) : spillOff+len(id)]
					copy(dst, id)
					spillOff += len(id)
				} else if chunked {
					if chunkOff == len(chunk) {
						simInline := 0
						if t.inlinePrefetchIDsUsed <= len(t.inlinePrefetchIDs) {
							simInline = len(t.inlinePrefetchIDs) - t.inlinePrefetchIDsUsed
						}
						simSlab := cap(t.depKeySlab) - len(t.depKeySlab)
						target := depKeyChunkTarget(remSpill, coarse)
						var chunkLen uint64
						for j := i; j < n; j++ {
							jLen := len(idAt(j))
							if jLen == 0 {
								continue
							}
							if jLen <= simInline {
								simInline -= jLen
								continue
							}
							if jLen <= simSlab {
								simSlab -= jLen
								continue
							}
							if chunkLen > 0 && chunkLen+uint64(jLen) > target {
								break
							}
							chunkLen += uint64(jLen)
						}
						chunk = t.allocDepKeyChunk(int(chunkLen))
						chunkOff = 0
						remSpill -= chunkLen
					}
					dst = chunk[chunkOff : chunkOff+len(id) : chunkOff+len(id)]
					copy(dst, id)
					chunkOff += len(id)
				} else {
					dst = bytes.Clone(id)
				}
			} else if id != nil {
				dst = []byte{}
			}
			if i < len(ownedDst) {
				ownedDst[i] = dst
			}
			t.dependencies = append(t.dependencies, txnhistory.Dependency{
				Namespace: namespace,
				Kind:      kind,
				Key:       dst,
			})
		}
		return nil
	}
	var keySlab []byte
	if totalIDBytes > 0 {
		if useInlineKeys {
			start := t.inlinePrefetchIDsUsed
			end := start + int(totalIDBytes)
			keySlab = t.inlinePrefetchIDs[start:end:end]
			t.inlinePrefetchIDsUsed = end
		} else if useSlabKeys {
			start := len(t.depKeySlab)
			end := start + int(totalIDBytes)
			keySlab = t.depKeySlab[start:end:end]
			t.depKeySlab = t.depKeySlab[:end]
		} else {
			keySlab = t.allocDepKeyChunk(int(totalIDBytes))
		}
	}
	off := 0
	for i := 0; i < n; i++ {
		id := idAt(i)
		var dst []byte
		if len(id) > 0 {
			dst = keySlab[off : off+len(id) : off+len(id)]
			copy(dst, id)
			off += len(id)
		} else if id != nil {
			dst = []byte{}
		}
		if i < len(ownedDst) {
			ownedDst[i] = dst
		}
		t.dependencies = append(t.dependencies, txnhistory.Dependency{
			Namespace: namespace,
			Kind:      kind,
			Key:       dst,
		})
	}
	return nil
}

func (t *NativeJSONTxn) Get(id []byte) ([]byte, error) { return t.GetFrom("", id) }
func (t *NativeJSONTxn) GetFrom(name string, id []byte) ([]byte, error) {
	return t.GetFromInto(name, id, nil)
}

// TrackReadKeyDependency records a point-read txnhistory dependency for docID
// in collection name without reading the document payload from storage. Callers
// use this when an earlier conflict proof already verified that docID has not
// changed up to this transaction's opening snapshot, so CommitNative still
// validates the [begin .. commit] window atomically.
func (t *NativeJSONTxn) TrackReadKeyDependency(name string, docID []byte) error {
	if t == nil {
		return backenddb.ErrClosed
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.core == nil {
		return backenddb.ErrClosed
	}
	if t.failure != nil {
		return t.failure
	}
	g := t.binding(name)
	if g == nil {
		return backenddb.ErrNativeSemanticUnsupported
	}
	if err := t.trackRead(g, docID); err != nil {
		t.failure = err
		return err
	}
	return nil
}

// CommittedWaveRebasedCount reports the number of rebased documents committed
// in the most recent clean flat-combiner wave commit on this transaction.
func (t *NativeJSONTxn) CommittedWaveRebasedCount() uint32 {
	if t == nil {
		return 0
	}
	return t.committedWaveRebasedCount.Load()
}

// VisitSortedBatchAndTrackReads visits sortedIDs in ascending order under a
// single t.mu acquisition, recording point read dependencies for non-staged
// lookups and invoking visit(idx, id, doc, found).
//
// visit runs while t.mu is held: callers must NOT re-enter methods on t that
// acquire t.mu (such as GetFromInto) or block on locks that wait for t.mu.
//
// Callers must ensure sortedIDs is sorted strictly ascending and must NOT
// retain doc past the visit callback without cloning: doc may alias the reused
// dst buffer across iterations. When found is true, doc is always non-nil
// (empty stored documents are normalized to []byte{}).
func (t *NativeJSONTxn) VisitSortedBatchAndTrackReads(name string, sortedIDs [][]byte, dst []byte, visit func(idx int, id, doc []byte, found bool) error) error {
	if t == nil {
		return backenddb.ErrClosed
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.core == nil {
		return backenddb.ErrClosed
	}
	if t.failure != nil {
		return t.failure
	}
	g := t.binding(name)
	if g == nil {
		return backenddb.ErrNativeSemanticUnsupported
	}
	if len(sortedIDs) == 0 || visit == nil {
		return nil
	}
	if g.typed == nil && len(g.rows.rows) == 0 {
		depStart := len(t.dependencies)
		if err := t.trackPointDependenciesSliceInto(g.namespace(), txnhistory.PointEffect, sortedIDs, nil); err != nil {
			t.failure = err
			return err
		}
		lastIdx := -1
		var visitorErr error
		visitErr := g.probe.visitSortedBatchOnChild(sortedIDs, dst, nil, true, func(idx int, id, doc []byte, _ DocumentFormat, found bool) error {
			lastIdx = idx
			if found && doc == nil {
				doc = []byte{}
			}
			if err := visit(idx, id, doc, found); err != nil {
				visitorErr = err
				return err
			}
			return nil
		})
		if visitErr != nil {
			// Retain dependencies only through the last lookup actually attempted.
			// If visit returned the error, lastIdx is the exact last visited index;
			// if visitSortedBatchOnChild failed on lookup i before invoking visit,
			// retain through i = lastIdx + 1 (clamped to len(sortedIDs)), matching
			// the staged path.
			keep := depStart + lastIdx + 1
			if visitorErr == nil && keep < depStart+len(sortedIDs) {
				keep++
			}
			if keep < len(t.dependencies) {
				clear(t.dependencies[keep:])
				t.dependencies = t.dependencies[:keep]
			}
			return visitErr
		}
		return nil
	}
	curDst := dst
	for i, id := range sortedIDs {
		if g.typed != nil {
			if row, residual, ok := g.typed.find(id); ok {
				val, err := g.probe.reconstructPendingTyped(row, residual)
				if err != nil {
					return err
				}
				if val == nil {
					if err := visit(i, id, nil, false); err != nil {
						return err
					}
					continue
				}
				var out []byte
				if cap(curDst) > 0 || len(val) > 0 {
					out = append(curDst[:0], val...)
					if cap(out) > cap(curDst) && cap(out) <= maxSortedBatchReusedDstCap {
						curDst = out[:0]
					}
				}
				if out == nil {
					out = []byte{}
				}
				if err := visit(i, id, out, true); err != nil {
					return err
				}
				continue
			}
		}
		if row := g.rows.find(id); row != nil {
			if row.current == nil {
				if err := visit(i, id, nil, false); err != nil {
					return err
				}
				continue
			}
			var out []byte
			if cap(curDst) > 0 || len(row.current) > 0 {
				out = append(curDst[:0], row.current...)
				if cap(out) > cap(curDst) && cap(out) <= maxSortedBatchReusedDstCap {
					curDst = out[:0]
				}
			}
			if out == nil {
				out = []byte{}
			}
			if err := visit(i, id, out, true); err != nil {
				return err
			}
			continue
		}
		if err := t.trackRead(g, id); err != nil {
			t.failure = err
			return err
		}
		out, _, found, err := g.probe.getIntoWithFormat(id, curDst[:0])
		if err != nil {
			return err
		}
		if !found {
			if err := visit(i, id, nil, false); err != nil {
				return err
			}
			continue
		}
		if cap(out) > cap(curDst) && cap(out) <= maxSortedBatchReusedDstCap {
			curDst = out[:0]
		}
		if out == nil {
			out = []byte{}
		}
		if err := visit(i, id, out, true); err != nil {
			return err
		}
	}
	return nil
}

// GetFromInto reads one document from collection name into dst[:0], reusing dst
// when possible while preserving immutability of staged rows. Missing documents
// return (nil, tree.ErrKeyNotFound).
func (t *NativeJSONTxn) GetFromInto(name string, id, dst []byte) ([]byte, error) {
	if t == nil {
		return nil, backenddb.ErrClosed
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.core == nil {
		return nil, backenddb.ErrClosed
	}
	if t.failure != nil {
		return nil, t.failure
	}
	g := t.binding(name)
	if g == nil {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	if g.typed != nil {
		if row, residual, ok := g.typed.find(id); ok {
			val, err := g.probe.reconstructPendingTyped(row, residual)
			if err != nil {
				return nil, err
			}
			if val == nil {
				return nil, tree.ErrKeyNotFound
			}
			if dst == nil {
				return val, nil
			}
			out := append(dst[:0], val...)
			if out == nil {
				out = []byte{}
			}
			return out, nil
		}
	}
	if row := g.rows.find(id); row != nil {
		if row.current == nil {
			return nil, tree.ErrKeyNotFound
		}
		out := append(dst[:0], row.current...)
		if out == nil {
			out = []byte{}
		}
		return out, nil
	}
	if err := t.trackRead(g, id); err != nil {
		t.failure = err
		return nil, err
	}
	out, _, found, err := g.probe.getIntoWithFormat(id, dst)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, tree.ErrKeyNotFound
	}
	if out == nil {
		out = []byte{}
	}
	return out, nil
}

// InsertBatch stages against the same opening and its own prior row operations.
func (t *NativeJSONTxn) InsertBatch(ids, documents [][]byte) error {
	return t.InsertBatchInto("", ids, documents)
}
func (t *NativeJSONTxn) InsertBatchInto(name string, ids, documents [][]byte) (resultErr error) {
	if t == nil {
		return backenddb.ErrClosed
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.core == nil {
		return backenddb.ErrClosed
	}
	if t.failure != nil {
		return t.failure
	}
	defer func() {
		if resultErr != nil {
			t.failure = resultErr
		}
	}()
	g := t.binding(name)
	if g == nil {
		return backenddb.ErrNativeSemanticUnsupported
	}
	if g.probe.meta.Options.ColumnStore != nil && !nativeOrdinaryColumnGraphMeta(g.probe.meta) {
		return t.stageNativeTypedInsert(g, ids, documents)
	}
	return t.stageNativeInsert(g, ids, documents)
}

// nativeJSONLogicalInsert is fixed internal work, not a body/replay callback.
// Opening identity and all borrowed buffers belong to NativeJSONTxn through the
// synchronous commit. Only sparse collection custody survives acceptance.
type nativeJSONLogicalInsert struct {
	name              string
	incarnation       uint64
	bootstrap         *nativeEngineVersion // private complete descriptor import only
	mutations         []memtable.COWMutation
	prebuiltPrimary   *memtable.COWPrebuiltBulk
	additional        []nativeJSONDomainChange
	primaryPolicy     backenddb.OrderedRootStoragePolicy
	custody           *nativeMutationCustody
	typed             *nativeTypedDelta
	knownBrandNewKeys bool
}

type nativeCatalogSwapPlan struct {
	swaps             []CollectionSwapSpec
	expectations      []txnCollectionFreshnessExpectation
	readExpectations  []txnCollectionFreshnessExpectation
	txnBatches        []commitlog.CollectionTxnBatch
	owner             *CollectionManager
	backupRLSPolicies []RLSPolicy
	rollbackBackupRLS *func()
	installed         *[]CollectionSwapInstalledState
	inputs            *[]nativeCatalogSwapInput
	pubResult         *backenddb.NativePublicationResult
}

type nativeWaveCachedTemplateResolver struct {
	domainKey templateV1DomainCacheKey
	hasDomain bool
	localByID [4]*templateV1Template
	localLen  int
	overflow  []*templateV1Template
}

func (r *nativeWaveCachedTemplateResolver) remember(tpl *templateV1Template) {
	if r == nil || tpl == nil {
		return
	}
	for i := 0; i < r.localLen; i++ {
		if r.localByID[i].id == tpl.id {
			return
		}
	}
	for _, existing := range r.overflow {
		if existing.id == tpl.id {
			return
		}
	}
	if r.localLen < len(r.localByID) {
		r.localByID[r.localLen] = tpl
		r.localLen++
		return
	}
	r.overflow = append(r.overflow, tpl)
}

func (r *nativeWaveCachedTemplateResolver) lookupTemplateV1(id uint64) (*templateV1Template, error) {
	if r == nil {
		return nil, errors.New("collections: template-v1 resolver unavailable for wave rebase")
	}
	for i := 0; i < r.localLen; i++ {
		if r.localByID[i].id == id {
			return r.localByID[i], nil
		}
	}
	for _, tpl := range r.overflow {
		if tpl.id == id {
			return tpl, nil
		}
	}
	if r.hasDomain {
		if tpl, ok := globalNativeCommittedTemplateCache.lookupID(r.domainKey, id); ok {
			return tpl, nil
		}
	}
	return nil, errors.New("collections: template-v1 definition not cached for wave rebase")
}

func (r *nativeWaveCachedTemplateResolver) lookupTemplateV1ByHash(hash [32]byte) (*templateV1Template, error) {
	if r == nil {
		return nil, errors.New("collections: template-v1 resolver unavailable for wave rebase")
	}
	for i := 0; i < r.localLen; i++ {
		if r.localByID[i].hash == hash {
			return r.localByID[i], nil
		}
	}
	for _, tpl := range r.overflow {
		if tpl.hash == hash {
			return tpl, nil
		}
	}
	if r.hasDomain {
		if tpl, ok := globalNativeCommittedTemplateCache.lookupHash(r.domainKey, hash); ok {
			return tpl, nil
		}
	}
	return nil, errors.New("collections: template-v1 hash not cached for wave rebase")
}

func (r *nativeWaveCachedTemplateResolver) nextTemplateV1ID() (uint64, error) {
	return 0, errors.New("collections: template-v1 allocation unsupported during wave rebase")
}

type nativeWaveRebaseBindingMeta struct {
	incarnation       uint64
	baseRoot          uint64
	docFormat         DocumentFormat
	templates         *nativeWaveCachedTemplateResolver
	rowSchema         *RowSchema
	compiledRowSchema *compiledRowSchema
	hasRebase         bool
}
type nativeWaveRebaseEntry struct {
	incarnation uint64
	key         []byte
	stagedDoc   []byte
	rebaseFn    TxnReadCommittedRebaseFunc
	batch       *txnRebaseBatchHandle
	batchIdx    int32
	readOnly    bool
}

const nativeWaveRebaseMaxGroupEntries = 4096

type nativeJSONWaveRebasePlan struct {
	entries           []nativeWaveRebaseEntry
	entryIndex        [nativeMultiPrimaryFastMax]map[string]int // fallback when binding entry count > 8 and not contiguous sorted
	sortedSpan        [nativeMultiPrimaryFastMax][2]int         // [start, end) contiguous strictly-ascending slice in entries
	hasSortedSpan     [nativeMultiPrimaryFastMax]bool
	bindings          []nativeWaveRebaseBindingMeta // captured BEFORE probe is cleared (backed by bindingsBuf)
	bindingsBuf       [nativeMultiPrimaryFastMax]nativeWaveRebaseBindingMeta
	effectFlags       []bool
	depFlags          []bool
	origMembers       []commitlog.CompositeMutationMember // backed by origMembersBuf
	origMembersBuf    [nativeMultiPrimaryFastMax]commitlog.CompositeMutationMember
	canConcurrentJSON bool
}

type nativeJSONLogicalGroup struct {
	bindings                  []nativeJSONTxnBinding
	changes                   []nativeJSONPrimaryChange
	singleChange              [1]nativeJSONPrimaryChange
	count                     int
	bootstrap                 *nativeEngineVersion
	opening                   backenddb.NativeSemanticCapture
	reimported                *nativeEngineVersion // private owning reference, including failed preparation
	custody                   *nativeMutationCustody
	prepared                  *nativeEngineVersion
	raw                       bool
	returnCustodyOnInstall    bool
	reportProjectedGeneration bool
	participants              []*backenddb.CommandWALIntent
	swapPlan                  *nativeCatalogSwapPlan
	rebase                    *nativeJSONWaveRebasePlan
	waveRebasedCount          atomic.Uint32
	lastInspectInc            uint64
	lastInspectKey            []byte
	lastInspectEntry          *nativeWaveRebaseEntry
	lastInspectMeta           *nativeWaveRebaseBindingMeta
}

var _ backenddb.NativePrimaryBatchCombinable = (*nativeJSONLogicalGroup)(nil)

func (p *nativeJSONLogicalGroup) CanCombineNativePrimaryBatch() bool {
	if p == nil || p.raw || p.swapPlan != nil || p.count <= 0 || p.count > nativeMultiPrimaryFastMax || p.custody == nil || p.reimported != nil || len(p.participants) != 0 {
		return false
	}
	for i := 0; i < p.count; i++ {
		g := &p.bindings[i]
		if g.plan == nil || len(g.plan.additional) != 0 || g.plan.typed != nil || g.plan.prebuiltPrimary != nil || len(g.plan.mutations) == 0 {
			return false
		}
	}
	return true
}

func (p *nativeJSONLogicalGroup) InspectNativePrimaryBatch(latest backenddb.NativeSemanticState, visit func(incarnation uint64, key []byte) bool) bool {
	if !p.CanCombineNativePrimaryBatch() {
		return false
	}
	base, ok := latest.(*nativeEngineVersion)
	if !ok || base == nil || base.inventory != nil {
		return false
	}
	for i := 0; i < p.count; i++ {
		g := &p.bindings[i]
		c, cok := base.collections.Get(g.incarnation)
		named, nok := base.names.Get(g.name)
		if !cok || !nok || named.incarnation != g.incarnation || c == nil {
			return false
		}
		for j := range g.plan.mutations {
			if !visit(g.incarnation, g.plan.mutations[j].Key) {
				return false
			}
		}
	}
	return true
}

var _ backenddb.NativePrimaryBatchParallelCombinable = (*nativeJSONLogicalGroup)(nil)

func (p *nativeJSONLogicalGroup) PrepareCombinedNativePrimaryBatch(latest backenddb.NativeSemanticState, exact *backenddb.Snapshot, plans []backenddb.NativePrimaryBatchCombinable) (backenddb.NativeFinalizedPublication, error) {
	return prepareCombinedNativePrimaryUpdates(latest, exact, plans)
}

func (p *nativeJSONLogicalGroup) PrepareCombinedNativePrimaryBatchParallel(
	latest backenddb.NativeSemanticState,
	exact *backenddb.Snapshot,
	plans []backenddb.NativePrimaryBatchCombinable,
	runParallel func(tasks, work int, fn func(int)),
) (backenddb.NativeFinalizedPublication, error) {
	return prepareCombinedNativePrimaryUpdatesParallel(latest, exact, plans, runParallel)
}

var _ backenddb.NativePointRebaseCombinable = (*nativeJSONLogicalGroup)(nil)

func findWaveRebaseEntrySorted(entries []nativeWaveRebaseEntry, start, end int, key []byte) int {
	lo, hi := start, end
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		cmp := bytes.Compare(entries[mid].key, key)
		if cmp == 0 {
			return mid
		}
		if cmp < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return -1
}

func (p *nativeJSONLogicalGroup) findWaveRebaseEntryIdxInBinding(bi int, incarnation uint64, key []byte) int {
	if p == nil || p.rebase == nil {
		return -1
	}
	rp := p.rebase
	if bi >= 0 && bi < len(rp.bindings) {
		if rp.hasSortedSpan[bi] {
			sp := rp.sortedSpan[bi]
			return findWaveRebaseEntrySorted(rp.entries, sp[0], sp[1], key)
		}
		if idx := rp.entryIndex[bi]; idx != nil {
			if i, ok := idx[string(key)]; ok {
				return i
			}
			return -1
		}
	}
	entries := rp.entries
	for i := range entries {
		if entries[i].incarnation == incarnation && bytes.Equal(entries[i].key, key) {
			return i
		}
	}
	return -1
}

func (p *nativeJSONLogicalGroup) findWaveRebaseEntryInBinding(bi int, incarnation uint64, key []byte) *nativeWaveRebaseEntry {
	if i := p.findWaveRebaseEntryIdxInBinding(bi, incarnation, key); i >= 0 {
		return &p.rebase.entries[i]
	}
	return nil
}

func (p *nativeJSONLogicalGroup) findWaveRebaseEntry(incarnation uint64, key []byte) *nativeWaveRebaseEntry {
	if p == nil || p.rebase == nil {
		return nil
	}
	for bi := range p.rebase.bindings {
		if p.rebase.bindings[bi].incarnation == incarnation {
			return p.findWaveRebaseEntryInBinding(bi, incarnation, key)
		}
	}
	return nil
}

func (p *nativeJSONLogicalGroup) findWaveRebaseBindingMeta(incarnation uint64) *nativeWaveRebaseBindingMeta {
	if p == nil || p.rebase == nil {
		return nil
	}
	bs := p.rebase.bindings
	for i := range bs {
		if bs[i].incarnation == incarnation {
			return &bs[i]
		}
	}
	return nil
}

func isAllowedPrimaryOnlyRebaseDomains(c *nativeCollectionState) bool {
	if c == nil {
		return false
	}
	if c.domains.Len() == 1 {
		return true
	}
	if c.domains.Len() == 2 && c.schema.meta != nil &&
		normalizedDocumentFormat(c.schema.meta.Options.DocumentFormat) == DocumentFormatTemplateV1 {
		_, hasTpl := c.domains.Get("templates")
		return hasTpl
	}
	return false
}

func (p *nativeJSONLogicalGroup) HasRebasablePoints() bool {
	if p == nil || p.rebase == nil || len(p.rebase.entries) == 0 || !p.CanCombineNativePrimaryBatch() {
		return false
	}
	rp := p.rebase
	if len(rp.origMembers) != p.count || len(rp.bindings) != p.count {
		return false
	}
	anyRebaseBinding := false
	for i := 0; i < p.count; i++ {
		bm := &rp.bindings[i]
		if !bm.hasRebase {
			continue
		}
		anyRebaseBinding = true
		if rp.origMembers[i].Kind != commitlog.CommandKindCollectionUpdateBatchByID ||
			rp.origMembers[i].PayloadFormat != commitlog.PayloadFormatCollectionUpdateBatchByIDV1 {
			return false
		}
		g := &p.bindings[i]
		for j := range g.plan.mutations {
			if g.plan.mutations[j].Flags != node.FlagInline || g.plan.mutations[j].Remove {
				return false
			}
		}
	}
	return anyRebaseBinding
}

func (p *nativeJSONLogicalGroup) IsRebasableEffect(effectIdx int) bool {
	if p == nil || p.rebase == nil || effectIdx < 0 || effectIdx >= len(p.rebase.effectFlags) {
		return false
	}
	return p.rebase.effectFlags[effectIdx]
}

func (p *nativeJSONLogicalGroup) IsRebasableDependency(depIdx int) bool {
	if p == nil || p.rebase == nil || depIdx < 0 || depIdx >= len(p.rebase.depFlags) {
		return false
	}
	return p.rebase.depFlags[depIdx]
}

var _ backenddb.NativeIndexedPointRebaseCombinable = (*nativeJSONLogicalGroup)(nil)

func (p *nativeJSONLogicalGroup) InspectNativePointRebase(latest backenddb.NativeSemanticState, visit func(incarnation uint64, key, stagedDoc []byte, rebasable bool) bool) bool {
	return p.InspectNativePointRebaseIndexed(latest, func(incarnation uint64, key, stagedDoc []byte, entryIdx int32) bool {
		return visit(incarnation, key, stagedDoc, entryIdx >= 0)
	})
}

func (p *nativeJSONLogicalGroup) InspectNativePointRebaseIndexed(latest backenddb.NativeSemanticState, visit func(incarnation uint64, key, stagedDoc []byte, entryIdx int32) bool) bool {
	if !p.HasRebasablePoints() {
		return false
	}
	defer func() {
		p.lastInspectInc = 0
		p.lastInspectKey = nil
		p.lastInspectEntry = nil
		p.lastInspectMeta = nil
	}()
	base, ok := latest.(*nativeEngineVersion)
	if !ok || base == nil || base.inventory != nil {
		return false
	}
	rp := p.rebase
	entries := rp.entries
	for i := 0; i < p.count; i++ {
		g := &p.bindings[i]
		bm := &rp.bindings[i]
		c, cok := base.collections.Get(g.incarnation)
		named, nok := base.names.Get(g.name)
		if !cok || !nok || named.incarnation != g.incarnation || c == nil {
			return false
		}
		if bm.hasRebase {
			if !isAllowedPrimaryOnlyRebaseDomains(c) || !isPrimaryOnlyRebaseMeta(c.schema.meta) {
				return false
			}
			useTwoPtr := i < len(rp.hasSortedSpan) && rp.hasSortedSpan[i]
			var (
				sp         [2]int
				ep         int
				prevMutKey []byte
			)
			if useTwoPtr {
				sp = rp.sortedSpan[i]
				ep = sp[0]
			}
			for j := range g.plan.mutations {
				mut := &g.plan.mutations[j]
				if mut.Flags != node.FlagInline || mut.Remove {
					return false
				}
				entryIdx := -1
				if useTwoPtr {
					if j > 0 && bytes.Compare(prevMutKey, mut.Key) >= 0 {
						useTwoPtr = false
						entryIdx = p.findWaveRebaseEntryIdxInBinding(i, g.incarnation, mut.Key)
					} else {
						prevMutKey = mut.Key
						for ep < sp[1] {
							cmp := bytes.Compare(entries[ep].key, mut.Key)
							if cmp < 0 {
								ep++
								continue
							}
							if cmp == 0 {
								entryIdx = ep
								ep++
							}
							break
						}
					}
				} else {
					entryIdx = p.findWaveRebaseEntryIdxInBinding(i, g.incarnation, mut.Key)
				}
				var entry *nativeWaveRebaseEntry
				if entryIdx >= 0 {
					entry = &entries[entryIdx]
				}
				p.lastInspectInc = g.incarnation
				p.lastInspectKey = mut.Key
				p.lastInspectEntry = entry
				if bm.incarnation == g.incarnation {
					p.lastInspectMeta = bm
				} else {
					p.lastInspectMeta = nil
				}
				if !visit(g.incarnation, mut.Key, mut.Value, int32(entryIdx)) {
					return false
				}
			}
		} else {
			for j := range g.plan.mutations {
				mut := &g.plan.mutations[j]
				if !visit(g.incarnation, mut.Key, mut.Value, -1) {
					return false
				}
			}
		}
	}
	return true
}

func (p *nativeJSONLogicalGroup) LookupPrimaryDoc(latest backenddb.NativeSemanticState, exact *backenddb.Snapshot, incarnation uint64, key, dst []byte) ([]byte, bool, error) {
	base, ok := latest.(*nativeEngineVersion)
	if !ok || base == nil || base.inventory != nil {
		return nil, false, backenddb.ErrNativeSemanticUnsupported
	}
	c, cok := base.collections.Get(incarnation)
	if !cok || c == nil || !isAllowedPrimaryOnlyRebaseDomains(c) || !isPrimaryOnlyRebaseMeta(c.schema.meta) {
		return nil, false, backenddb.ErrNativeSemanticUnsupported
	}
	domain, dok := c.domains.Get("primary")
	if !dok || domain == nil {
		return nil, false, nil
	}
	if domain.pending != nil {
		if row, found := domain.pending.Get(key); found {
			if row.Flags&node.FlagTombstone != 0 {
				return nil, false, nil
			}
			if row.Flags != node.FlagInline {
				return nil, false, backenddb.ErrNativeSemanticUnsupported
			}
			return append(dst[:0], nativeBorrowedStringBytes(row.Value)...), true, nil
		}
	}
	if row, found := domain.captured.get(key); found {
		if row.Flags&node.FlagTombstone != 0 {
			return nil, false, nil
		}
		if row.Flags != node.FlagInline {
			return nil, false, backenddb.ErrNativeSemanticUnsupported
		}
		return append(dst[:0], nativeBorrowedStringBytes(row.Value)...), true, nil
	}
	if domain.baseRoot == 0 || exact == nil {
		return nil, false, nil
	}
	r, err := newNativeDomainRead(domain, exact)
	if err != nil {
		return nil, false, err
	}
	var readLeaf func(page.LeafLogPtr, []byte) ([]byte, error)
	if p.opening != nil {
		if lr, ok := p.opening.(backenddb.NativePhysicalLeafReader); ok {
			if bm := p.findWaveRebaseBindingMeta(incarnation); bm != nil && bm.baseRoot == domain.baseRoot {
				readLeaf = lr.NativeLeafPage
			}
		}
	}
	var scratch nativeDomainReadScratch
	entry, err := r.baseEntry(key, &scratch, readLeaf)
	if err != nil {
		if errors.Is(err, tree.ErrKeyNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if entry.Flags&node.FlagTombstone != 0 {
		return nil, false, nil
	}
	if entry.Flags != node.FlagInline {
		return nil, false, backenddb.ErrNativeSemanticUnsupported
	}
	return append(dst[:0], entry.Value...), true, nil
}

func (p *nativeJSONLogicalGroup) RebaseWavePoint(incarnation uint64, key, workingDoc []byte) ([]byte, bool, error) {
	var (
		e  *nativeWaveRebaseEntry
		bm *nativeWaveRebaseBindingMeta
	)
	if p.lastInspectEntry != nil && p.lastInspectInc == incarnation && bytes.Equal(p.lastInspectKey, key) {
		e = p.lastInspectEntry
		bm = p.lastInspectMeta
		if bm == nil {
			bm = p.findWaveRebaseBindingMeta(incarnation)
		}
	} else {
		e = p.findWaveRebaseEntry(incarnation, key)
		bm = p.findWaveRebaseBindingMeta(incarnation)
	}
	if e == nil {
		return nil, false, backenddb.ErrNativeSemanticUnsupported
	}
	if bm == nil {
		return nil, false, backenddb.ErrNativeSemanticUnsupported
	}
	input := workingDoc
	if !e.readOnly {
		input = cloneTxnDocumentBytes(workingDoc)
	}
	var (
		newDoc  []byte
		changed bool
		err     error
	)
	if e.rebaseFn != nil {
		newDoc, changed, err = e.rebaseFn(input)
	} else if e.batch != nil {
		e.batch.needsCleanup = e.batch.onCommitCleanup != nil
		e.batch.needsRelease = e.batch.onRebaseResolved != nil
		newDoc, changed, err = e.batch.commitFn(int(e.batchIdx), input)
	} else {
		return nil, false, backenddb.ErrNativeSemanticUnsupported
	}
	if err != nil {
		return nil, false, err
	}
	if !changed || len(newDoc) == 0 {
		return nil, false, nil
	}
	if !e.readOnly || byteSlicesAlias(newDoc, workingDoc) {
		newDoc = cloneTxnDocumentBytes(newDoc)
	}
	switch normalizedDocumentFormat(bm.docFormat) {
	case DocumentFormatTemplateV1:
		if bm.templates == nil {
			return nil, false, nil
		}
		baseRoot, bErr := parseTemplateV1StoredDocument(workingDoc)
		if bErr != nil {
			return nil, false, nil
		}
		// Accept either a stored TD1D binary doc directly or a self-contained
		// TD1I+TD1H ingest envelope (e.g. from PatchTemplateV1Document) that
		// resolves strictly against already-cached templates without learning.
		if len(newDoc) >= 4 && newDoc[0] == 'T' && newDoc[1] == 'D' && newDoc[2] == '1' && newDoc[3] == 'I' {
			opts := collectionOptions{
				documentFormat:   DocumentFormatTemplateV1,
				templateResolver: bm.templates,
				learnTemplateIDs: false,
			}
			converted, _, learned, _, pErr := prepareInsertDocuments([][]byte{newDoc}, opts)
			if pErr != nil || len(learned) != 0 || len(converted) != 1 || len(converted[0]) == 0 {
				return nil, false, nil
			}
			newDoc = converted[0]
		}
		newRoot, nErr := parseTemplateV1StoredDocument(newDoc)
		if nErr != nil || newRoot.templateID != baseRoot.templateID {
			return nil, false, nil
		}
		allStored, vErr := validateTemplateV1AllStoredChunk([][]byte{newDoc}, bm.templates)
		if !allStored || vErr != nil {
			return nil, false, nil
		}
		if bm.rowSchema != nil {
			if sErr := validateTemplateV1DocumentsAgainstRowSchema([][]byte{newDoc}, bm.rowSchema, bm.compiledRowSchema, bm.templates); sErr != nil {
				return nil, false, nil
			}
		}
	case DocumentFormatJSON:
		if !json.Valid(newDoc) {
			return nil, false, nil
		}
	case DocumentFormatBSON:
		if err := validateBSONReplacementPreservesID(workingDoc, newDoc, collectionOptions{documentFormat: DocumentFormatBSON}); err != nil {
			return nil, false, nil
		}
	}
	return newDoc, true, nil
}

var _ backenddb.NativeConcurrentPointRebaseCombinable = (*nativeJSONLogicalGroup)(nil)

func (p *nativeJSONLogicalGroup) CanConcurrentRebaseWavePoint() bool {
	if p == nil || p.rebase == nil || len(p.rebase.entries) == 0 || !p.rebase.canConcurrentJSON {
		return false
	}
	for i := range p.rebase.entries {
		e := &p.rebase.entries[i]
		if e.batch == nil || (e.batch.concurrentCommitIntoFn == nil && e.batch.concurrentCommitFn == nil) {
			return false
		}
	}
	return true
}

var _ backenddb.NativeConcurrentPointRebaseIntoCombinable = (*nativeJSONLogicalGroup)(nil)

func (p *nativeJSONLogicalGroup) RebaseWavePointConcurrent(incarnation uint64, key, workingDoc []byte) ([]byte, bool, error) {
	return p.RebaseWavePointConcurrentInto(nil, incarnation, key, workingDoc)
}

func (p *nativeJSONLogicalGroup) RebaseWavePointByIndexInto(dst []byte, entryIdx int32, workingDoc []byte) ([]byte, bool, error) {
	if p == nil || p.rebase == nil || !p.rebase.canConcurrentJSON || entryIdx < 0 || int(entryIdx) >= len(p.rebase.entries) {
		return nil, false, backenddb.ErrNativeSemanticUnsupported
	}
	e := &p.rebase.entries[entryIdx]
	if e.batch == nil || (e.batch.concurrentCommitIntoFn == nil && e.batch.concurrentCommitFn == nil) {
		return nil, false, backenddb.ErrNativeSemanticUnsupported
	}
	var (
		newDoc  []byte
		changed bool
		handled bool
		err     error
	)
	if e.batch.concurrentCommitIntoFn != nil {
		newDoc, changed, handled, err = e.batch.concurrentCommitIntoFn(int(e.batchIdx), workingDoc, dst)
	} else {
		newDoc, changed, handled, err = e.batch.concurrentCommitFn(int(e.batchIdx), workingDoc)
	}
	if err != nil {
		return nil, false, err
	}
	if !handled {
		return nil, false, backenddb.ErrNativeSemanticUnsupported
	}
	if !changed || len(newDoc) == 0 {
		return nil, false, nil
	}
	if byteSlicesAlias(newDoc, workingDoc) {
		newDoc = cloneTxnDocumentBytes(newDoc)
	}
	return newDoc, true, nil
}

func (p *nativeJSONLogicalGroup) RebaseWavePointConcurrentInto(dst []byte, incarnation uint64, key, workingDoc []byte) ([]byte, bool, error) {
	e := p.findWaveRebaseEntry(incarnation, key)
	if e == nil || e.batch == nil || (e.batch.concurrentCommitIntoFn == nil && e.batch.concurrentCommitFn == nil) {
		return nil, false, backenddb.ErrNativeSemanticUnsupported
	}
	bm := p.findWaveRebaseBindingMeta(incarnation)
	if bm == nil || normalizedDocumentFormat(bm.docFormat) != DocumentFormatJSON {
		return nil, false, backenddb.ErrNativeSemanticUnsupported
	}
	var (
		newDoc  []byte
		changed bool
		handled bool
		err     error
	)
	if e.batch.concurrentCommitIntoFn != nil {
		newDoc, changed, handled, err = e.batch.concurrentCommitIntoFn(int(e.batchIdx), workingDoc, dst)
	} else {
		newDoc, changed, handled, err = e.batch.concurrentCommitFn(int(e.batchIdx), workingDoc)
	}
	if err != nil {
		return nil, false, err
	}
	if !handled {
		return nil, false, backenddb.ErrNativeSemanticUnsupported
	}
	if !changed || len(newDoc) == 0 {
		return nil, false, nil
	}
	if byteSlicesAlias(newDoc, workingDoc) {
		newDoc = cloneTxnDocumentBytes(newDoc)
	}
	return newDoc, true, nil
}

type waveRebaseIntentScratch struct {
	docs       []commitlog.CollectionDocument
	rebasedIdx [nativeMultiPrimaryFastMax]map[string][]byte
	memberBufs [nativeMultiPrimaryFastMax][]byte
}

var waveRebaseIntentScratchPool = sync.Pool{
	New: func() any {
		return &waveRebaseIntentScratch{}
	},
}

func (p *nativeJSONLogicalGroup) StageWaveRebasedIntent(intent *backenddb.CommandWALIntent, rebasedDocs []backenddb.NativeWaveRebasedDoc) (backenddb.CommandWALPayloadBackup, bool, error) {
	backup, changed, _, err := p.StageWaveRebasedIntentInto(intent, rebasedDocs, nil)
	return backup, changed, err
}

// StageWaveRebasedIntentInto rewrites intent's payload with rebasedDocs using
// dst (grown if needed) as the output payload buffer. The returned payload
// slice may alias dst and must remain immutable while intent retains it.
func (p *nativeJSONLogicalGroup) StageWaveRebasedIntentInto(intent *backenddb.CommandWALIntent, rebasedDocs []backenddb.NativeWaveRebasedDoc, dst []byte) (backenddb.CommandWALPayloadBackup, bool, []byte, error) {
	if !p.HasRebasablePoints() || len(rebasedDocs) == 0 || intent == nil {
		if p != nil {
			p.waveRebasedCount.Store(0)
		}
		return backenddb.CommandWALPayloadBackup{}, false, dst, nil
	}
	p.waveRebasedCount.Store(0)
	sc := waveRebaseIntentScratchPool.Get().(*waveRebaseIntentScratch)
	maxDocsLen := 0
	defer func() {
		if cap(sc.docs) > 8192 {
			sc.docs = nil
		} else {
			if maxDocsLen > 0 {
				clear(sc.docs[:maxDocsLen])
			}
			sc.docs = sc.docs[:0]
		}
		for i := range sc.rebasedIdx {
			m := sc.rebasedIdx[i]
			if m == nil {
				continue
			}
			if len(m) > 4096 {
				sc.rebasedIdx[i] = nil
			} else if len(m) > 0 {
				clear(m)
			}
		}
		for i := range sc.memberBufs {
			if cap(sc.memberBufs[i]) > 256<<10 {
				sc.memberBufs[i] = nil
			} else if sc.memberBufs[i] != nil {
				sc.memberBufs[i] = sc.memberBufs[i][:0]
			}
		}
		waveRebaseIntentScratchPool.Put(sc)
	}()
	var hasIdx [nativeMultiPrimaryFastMax]bool
	useIndex := len(rebasedDocs) > 8
	if useIndex {
		for i := range rebasedDocs {
			inc := rebasedDocs[i].Incarnation
			for bi := 0; bi < p.count; bi++ {
				if p.bindings[bi].incarnation != inc {
					continue
				}
				m := sc.rebasedIdx[bi]
				if m == nil {
					m = make(map[string][]byte, len(rebasedDocs))
					sc.rebasedIdx[bi] = m
				}
				hasIdx[bi] = true
				// rebasedDocs stays live for the entire call and sc.rebasedIdx is
				// cleared before returning, so zero-copy string keys are safe.
				k := unsafeStringFromBytes(rebasedDocs[i].Key)
				if _, exists := m[k]; !exists {
					m[k] = rebasedDocs[i].Doc
				}
				break
			}
		}
	}
	findDoc := func(bi int, inc uint64, key []byte) ([]byte, bool) {
		if useIndex {
			if hasIdx[bi] {
				doc, ok := sc.rebasedIdx[bi][unsafeStringFromBytes(key)]
				return doc, ok
			}
			return nil, false
		}
		for i := range rebasedDocs {
			if rebasedDocs[i].Incarnation == inc && bytes.Equal(rebasedDocs[i].Key, key) {
				return rebasedDocs[i].Doc, true
			}
		}
		return nil, false
	}
	rp := p.rebase
	if p.count == 1 {
		g := &p.bindings[0]
		n := len(g.plan.mutations)
		if n > maxDocsLen {
			maxDocsLen = n
		}
		if cap(sc.docs) < n {
			sc.docs = make([]commitlog.CollectionDocument, n)
		} else {
			sc.docs = sc.docs[:n]
		}
		docs := sc.docs
		anyChanged := false
		for j := range g.plan.mutations {
			mut := &g.plan.mutations[j]
			doc := mut.Value
			if nextDoc, ok := findDoc(0, g.incarnation, mut.Key); ok {
				if len(nextDoc) == 0 {
					return backenddb.CommandWALPayloadBackup{}, false, dst, backenddb.ErrCommandWALRejected
				}
				doc = nextDoc
				anyChanged = true
			}
			docs[j] = commitlog.CollectionDocument{ID: mut.Key, Document: doc}
		}
		if !anyChanged {
			return backenddb.CommandWALPayloadBackup{}, false, dst, nil
		}
		payload, err := commitlog.EncodeCollectionUpdateBatchByIDPayloadTo(dst[:0], g.name, docs)
		if err != nil {
			return backenddb.CommandWALPayloadBackup{}, false, dst, err
		}
		backup, err := intent.ReplaceTrustedPayloadAndPrecomputeCRC(payload)
		if err != nil {
			return backenddb.CommandWALPayloadBackup{}, false, payload, err
		}
		p.waveRebasedCount.Store(uint32(len(rebasedDocs)))
		return backup, true, payload, nil
	}
	var memberBuf [nativeMultiPrimaryFastMax]commitlog.CompositeMutationMember
	members := memberBuf[:p.count]
	anyMemberChanged := false
	for bi := 0; bi < p.count; bi++ {
		g := &p.bindings[bi]
		changed := false
		for j := range g.plan.mutations {
			if _, ok := findDoc(bi, g.incarnation, g.plan.mutations[j].Key); ok {
				changed = true
				break
			}
		}
		if !changed {
			members[bi] = rp.origMembers[bi]
			continue
		}
		n := len(g.plan.mutations)
		if n > maxDocsLen {
			maxDocsLen = n
		}
		if cap(sc.docs) < n {
			sc.docs = make([]commitlog.CollectionDocument, n)
		} else {
			sc.docs = sc.docs[:n]
		}
		docs := sc.docs
		for j := range g.plan.mutations {
			mut := &g.plan.mutations[j]
			doc := mut.Value
			if nextDoc, ok := findDoc(bi, g.incarnation, mut.Key); ok {
				if len(nextDoc) == 0 {
					return backenddb.CommandWALPayloadBackup{}, false, dst, backenddb.ErrCommandWALRejected
				}
				doc = nextDoc
			}
			docs[j] = commitlog.CollectionDocument{ID: mut.Key, Document: doc}
		}
		memberPayload, err := commitlog.EncodeCollectionUpdateBatchByIDPayloadTo(sc.memberBufs[bi][:0], g.name, docs)
		if err != nil {
			return backenddb.CommandWALPayloadBackup{}, false, dst, err
		}
		sc.memberBufs[bi] = memberPayload
		members[bi] = commitlog.CompositeMutationMember{
			Kind:          commitlog.CommandKindCollectionUpdateBatchByID,
			Incarnation:   g.incarnation,
			PayloadFormat: commitlog.PayloadFormatCollectionUpdateBatchByIDV1,
			Payload:       memberPayload,
		}
		anyMemberChanged = true
	}
	if !anyMemberChanged {
		return backenddb.CommandWALPayloadBackup{}, false, dst, nil
	}
	planned, planErr := commitlog.PlanCompositeMutationPayloadTrusted(members)
	if planErr != nil {
		return backenddb.CommandWALPayloadBackup{}, false, dst, planErr
	}
	if planned > commitlog.MaxCompositeMutationPayloadBytesV1 {
		return backenddb.CommandWALPayloadBackup{}, false, dst, memtable.ErrCOWCapacity
	}
	if cap(dst) < planned {
		dst = make([]byte, 0, planned)
	} else {
		dst = dst[:0]
	}
	// EncodeCompositeMutationPayloadTrustedTo copies every member payload into
	// dst before StageWaveRebasedIntentInto returns, so sc.memberBufs never
	// aliases past return.
	payload, err := commitlog.EncodeCompositeMutationPayloadTrustedTo(dst, members)
	if err != nil {
		return backenddb.CommandWALPayloadBackup{}, false, dst, err
	}
	backup, err := intent.ReplaceTrustedPayloadAndPrecomputeCRC(payload)
	if err != nil {
		return backenddb.CommandWALPayloadBackup{}, false, payload, err
	}
	p.waveRebasedCount.Store(uint32(len(rebasedDocs)))
	return backup, true, payload, nil
}

func (p *nativeJSONLogicalGroup) PrepareCombinedNativePrimaryRebaseBatch(
	latest backenddb.NativeSemanticState,
	exact *backenddb.Snapshot,
	plans []backenddb.NativePrimaryBatchCombinable,
	finalDoc func(incarnation uint64, key []byte) ([]byte, bool),
	runParallel func(tasks, work int, fn func(int)),
) (backenddb.NativeFinalizedPublication, error) {
	return prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(latest, exact, plans, finalDoc, runParallel)
}

func isPrimaryOnlyRebaseMeta(meta *CollectionMeta) bool {
	if meta == nil {
		return false
	}
	if len(meta.Indexes) != 0 || len(meta.TextIndexes) != 0 || len(meta.VectorIndexes) != 0 {
		return false
	}
	return !nativeTypedMeta(*meta) && !nativeColumnNeedsReconstruct(meta)
}

func (t *NativeJSONTxn) buildWaveRebasePlanLocked(effects []txnhistory.Effect, members []commitlog.CompositeMutationMember) *nativeJSONWaveRebasePlan {
	entries := t.waveRebaseEntries
	if len(entries) == 0 ||
		len(entries) > nativeWaveRebaseMaxGroupEntries ||
		len(t.dependencies) > nativeWaveRebaseMaxGroupEntries ||
		len(effects) > nativeWaveRebaseMaxGroupEntries ||
		len(members) != t.count || t.count <= 0 || t.count > nativeMultiPrimaryFastMax {
		return nil
	}
	var (
		countPerBinding [nativeMultiPrimaryFastMax]int
		sortedSpan      [nativeMultiPrimaryFastMax][2]int
		hasSortedSpan   [nativeMultiPrimaryFastMax]bool
		spanClosed      [nativeMultiPrimaryFastMax]bool
		lastBI          = -1
	)
	entriesAssigned := 0
	for ei := range entries {
		inc := entries[ei].incarnation
		bi := -1
		for k := 0; k < t.count; k++ {
			if t.bindings[k].incarnation == inc {
				bi = k
				break
			}
		}
		if bi < 0 {
			continue
		}
		entriesAssigned++
		if countPerBinding[bi] == 0 {
			sortedSpan[bi] = [2]int{ei, ei + 1}
			hasSortedSpan[bi] = true
		} else if bi == lastBI && !spanClosed[bi] && hasSortedSpan[bi] {
			cmp := bytes.Compare(entries[ei-1].key, entries[ei].key)
			if cmp == 0 {
				return nil // duplicate key
			}
			if cmp < 0 {
				sortedSpan[bi][1] = ei + 1
			} else {
				hasSortedSpan[bi] = false
			}
		} else {
			hasSortedSpan[bi] = false
		}
		if lastBI >= 0 && lastBI != bi {
			spanClosed[lastBI] = true
		}
		lastBI = bi
		countPerBinding[bi]++
	}
	if entriesAssigned == 0 || entriesAssigned != len(entries) {
		return nil
	}
	var entryIndex [nativeMultiPrimaryFastMax]map[string]int
	needFallbackMap := false
	for bi := 0; bi < t.count; bi++ {
		if countPerBinding[bi] > 8 && !hasSortedSpan[bi] {
			entryIndex[bi] = make(map[string]int, countPerBinding[bi])
			needFallbackMap = true
		}
	}
	if needFallbackMap {
		for ei := range entries {
			inc := entries[ei].incarnation
			for bi := 0; bi < t.count; bi++ {
				if t.bindings[bi].incarnation != inc {
					continue
				}
				if m := entryIndex[bi]; m != nil {
					k := string(entries[ei].key)
					if _, dup := m[k]; dup {
						return nil
					}
					m[k] = ei
				}
				break
			}
		}
	}
	findEntryIdx := func(bi int, inc uint64, key []byte) (int, bool) {
		if hasSortedSpan[bi] {
			sp := sortedSpan[bi]
			if ei := findWaveRebaseEntrySorted(entries, sp[0], sp[1], key); ei >= 0 {
				return ei, true
			}
			return -1, false
		}
		if m := entryIndex[bi]; m != nil {
			ei, ok := m[string(key)]
			return ei, ok
		}
		for ei := range entries {
			if entries[ei].incarnation == inc && bytes.Equal(entries[ei].key, key) {
				return ei, true
			}
		}
		return -1, false
	}

	var bindingMetas [nativeMultiPrimaryFastMax]nativeWaveRebaseBindingMeta
	var matchedBits [nativeWaveRebaseMaxGroupEntries / 64]uint64
	matchedCount := 0
	for i := 0; i < t.count; i++ {
		g := &t.bindings[i]
		if g.plan == nil || len(g.plan.additional) != 0 || g.plan.typed != nil || g.plan.prebuiltPrimary != nil || len(g.plan.mutations) == 0 {
			return nil
		}
		hasRebase := countPerBinding[i] > 0
		bm := nativeWaveRebaseBindingMeta{
			incarnation: g.incarnation,
			docFormat:   normalizedDocumentFormat(g.probe.meta.Options.DocumentFormat),
			hasRebase:   hasRebase,
		}
		if g.probe.domain.domain != nil {
			bm.baseRoot = g.probe.domain.domain.baseRoot
		}
		if hasRebase {
			if members[i].Kind != commitlog.CommandKindCollectionUpdateBatchByID ||
				members[i].PayloadFormat != commitlog.PayloadFormatCollectionUpdateBatchByIDV1 {
				return nil
			}
			if !isPrimaryOnlyRebaseMeta(&g.probe.meta) {
				return nil
			}
			var cached *nativeWaveCachedTemplateResolver
			if bm.docFormat == DocumentFormatTemplateV1 {
				cached = &nativeWaveCachedTemplateResolver{
					domainKey: g.templateResolverStorage.domainKey,
					hasDomain: g.templateResolverStorage.hasDomainKey,
				}
				for li := 0; li < g.templateResolverStorage.localIDCount; li++ {
					cached.remember(g.templateResolverStorage.localByID[li])
				}
			}
			// Single O(M) pass per binding: validate inline/non-remove flags,
			// verify every waveRebaseEntry matches a mutation, and pre-seed
			// every rebasable TD1D mutation's template definition while g.probe
			// is still live so RebaseWavePoint never touches cleared probe or
			// mutates t.dependencies inside writerMu.
			sp := sortedSpan[i]
			useTwoPtr := hasSortedSpan[i]
			ep := sp[0]
			var prevMutKey []byte
			for j := range g.plan.mutations {
				mut := &g.plan.mutations[j]
				if mut.Flags != node.FlagInline || mut.Remove {
					return nil
				}
				var (
					ei int
					ok bool
				)
				if useTwoPtr {
					if j > 0 && bytes.Compare(prevMutKey, mut.Key) >= 0 {
						// Unsorted mutation list fallback; matchedBits already
						// records exact matched entries without backfilling skipped keys.
						useTwoPtr = false
						ei, ok = findEntryIdx(i, g.incarnation, mut.Key)
					} else {
						prevMutKey = mut.Key
						for ep < sp[1] {
							cmp := bytes.Compare(entries[ep].key, mut.Key)
							if cmp < 0 {
								ep++
								continue
							}
							if cmp == 0 {
								ei = ep
								ok = true
								ep++
							}
							break
						}
					}
				} else {
					ei, ok = findEntryIdx(i, g.incarnation, mut.Key)
				}
				if !ok {
					continue
				}
				word := ei >> 6
				bit := uint64(1) << (uint(ei) & 63)
				if matchedBits[word]&bit != 0 {
					continue
				}
				matchedBits[word] |= bit
				matchedCount++
				if cached != nil {
					if len(mut.Value) == 0 {
						return nil
					}
					root, pErr := parseTemplateV1StoredDocument(mut.Value)
					if pErr != nil {
						return nil
					}
					if _, lErr := cached.lookupTemplateV1(root.templateID); lErr != nil {
						if g.templates == nil {
							return nil
						}
						tpl, rErr := g.templates.lookupTemplateV1(root.templateID)
						if rErr != nil {
							return nil
						}
						cached.remember(tpl)
					}
				}
			}
			if cached != nil {
				bm.templates = cached
				if g.probe.meta.Options.RowSchema != nil {
					var schemaState *nativeSchemaState
					if g.probe.collection != nil {
						schemaState = g.probe.collection.schema
					}
					planner, pErr := nativeJSONInsertPlannerForSchema(schemaState, g.probe.meta)
					if pErr != nil {
						return nil
					}
					bm.rowSchema = planner.options.rowSchema
					bm.compiledRowSchema = planner.options.compiledRowSchema
					if bm.rowSchema != nil && bm.compiledRowSchema == nil {
						compiled, cErr := compileRowSchemaCached(bm.rowSchema)
						if cErr != nil {
							return nil
						}
						bm.compiledRowSchema = compiled
					}
				}
			}
		}
		bindingMetas[i] = bm
	}
	if matchedCount != len(entries) {
		return nil
	}
	var cursor [nativeMultiPrimaryFastMax]int
	resetCursors := func() {
		for bi := 0; bi < t.count; bi++ {
			cursor[bi] = sortedSpan[bi][0]
		}
	}
	isRebPoint := func(ns txnhistory.Namespace, key []byte) bool {
		for bi := 0; bi < t.count; bi++ {
			g := &t.bindings[bi]
			if g.namespace() != ns {
				continue
			}
			if countPerBinding[bi] == 0 {
				return false
			}
			if hasSortedSpan[bi] {
				sp := sortedSpan[bi]
				ep := cursor[bi]
				if ep < sp[1] {
					cmp := bytes.Compare(entries[ep].key, key)
					if cmp == 0 {
						cursor[bi] = ep + 1
						return true
					}
					if cmp < 0 {
						limit := ep + 4
						if limit > sp[1] {
							limit = sp[1]
						}
						ep++
						for ep < limit {
							cmp = bytes.Compare(entries[ep].key, key)
							if cmp >= 0 {
								cursor[bi] = ep
								if cmp == 0 {
									cursor[bi] = ep + 1
									return true
								}
								return false
							}
							ep++
						}
						if ep >= sp[1] {
							cursor[bi] = sp[1]
							return false
						}
						lo, hi := ep, sp[1]
						for lo < hi {
							mid := int(uint(lo+hi) >> 1)
							mc := bytes.Compare(entries[mid].key, key)
							if mc == 0 {
								cursor[bi] = mid + 1
								return true
							}
							if mc < 0 {
								lo = mid + 1
							} else {
								hi = mid
							}
						}
						cursor[bi] = lo
						return false
					}
				}
				hi := ep
				if hi > sp[1] {
					hi = sp[1]
				}
				lo := sp[0]
				for lo < hi {
					mid := int(uint(lo+hi) >> 1)
					mc := bytes.Compare(entries[mid].key, key)
					if mc == 0 {
						cursor[bi] = mid + 1
						return true
					}
					if mc < 0 {
						lo = mid + 1
					} else {
						hi = mid
					}
				}
				cursor[bi] = lo
				return false
			}
			_, ok := findEntryIdx(bi, g.incarnation, key)
			return ok
		}
		return false
	}
	resetCursors()
	effectFlags := make([]bool, len(effects))
	for i := range effects {
		if effects[i].Kind == txnhistory.PointEffect && isRebPoint(effects[i].Namespace, effects[i].Key) {
			effectFlags[i] = true
		}
	}
	resetCursors()
	depFlags := make([]bool, len(t.dependencies))
	for i := range t.dependencies {
		if t.dependencies[i].Kind == txnhistory.PointEffect && isRebPoint(t.dependencies[i].Namespace, t.dependencies[i].Key) {
			depFlags[i] = true
		}
	}
	canConcurrentJSON := true
	for i := 0; i < t.count; i++ {
		if bindingMetas[i].hasRebase && normalizedDocumentFormat(bindingMetas[i].docFormat) != DocumentFormatJSON {
			canConcurrentJSON = false
			break
		}
	}
	plan := &nativeJSONWaveRebasePlan{
		entries:           entries,
		entryIndex:        entryIndex,
		sortedSpan:        sortedSpan,
		hasSortedSpan:     hasSortedSpan,
		bindingsBuf:       bindingMetas,
		effectFlags:       effectFlags,
		depFlags:          depFlags,
		canConcurrentJSON: canConcurrentJSON,
	}
	plan.bindings = plan.bindingsBuf[:t.count]
	copy(plan.origMembersBuf[:t.count], members)
	plan.origMembers = plan.origMembersBuf[:t.count]
	return plan
}

var _ backenddb.NativeLogicalPlanWithReclaimer = (*nativeJSONLogicalGroup)(nil)

func (p *nativeJSONLogicalGroup) PrepareNativePublication(latest backenddb.NativeSemanticState, exact *backenddb.Snapshot) (backenddb.NativeFinalizedPublication, error) {
	return p.PrepareNativePublicationWithReclaimer(latest, exact, nil)
}

func (p *nativeJSONLogicalGroup) PrepareNativePublicationWithReclaimer(latest backenddb.NativeSemanticState, exact *backenddb.Snapshot, reclaimer backenddb.NativeWaveWorkerReclaimer) (backenddb.NativeFinalizedPublication, error) {
	custody := p.custody
	if p.returnCustodyOnInstall {
		// The original custody is already owned by the cache. This preparation
		// is the plan's last use of its borrowed ledger.
		p.custody = nil
	}
	if exact == nil {
		return backenddb.NativeFinalizedPublication{}, backenddb.ErrNativeSemanticUnsupported
	}
	base, ok := latest.(*nativeEngineVersion)
	if latest != nil && !ok {
		return backenddb.NativeFinalizedPublication{}, backenddb.ErrNativeSemanticUnsupported
	}
	if base == nil {
		base = p.bootstrap
		if base == nil || p.opening == nil || p.reimported != nil {
			return backenddb.NativeFinalizedPublication{}, backenddb.ErrNativeSemanticUnsupported
		}
		// The original dependency check has already passed. A cold import is
		// private to this transaction, so physical maintenance cannot refresh
		// it with the published semantic state. Import the exact current catalog
		// before composing mutations; never change the opening or grant stale
		// staged graph recipes new provenance. An unchanged immutable catalog
		// on the same pinned pager needs no reimport, even if a compatible raw
		// checkpoint advanced applied LSN. Keep its original decoding capability.
		before := p.opening.Snapshot()
		beforeToken, beforeOK := before.StateToken()
		afterToken, afterOK := exact.StateToken()
		beforePager, afterPager := before.Pager(), exact.Pager()
		if !beforeOK || !afterOK || beforePager == nil || afterPager == nil {
			return backenddb.NativeFinalizedPublication{}, backenddb.ErrRootPublicationBasisMismatch
		}
		if beforePager != afterPager || beforeToken.SystemRootPageID != afterToken.SystemRootPageID {
			var err error
			p.reimported, err = importNativeJSONCatalogAt(p.opening, exact)
			if err != nil {
				return backenddb.NativeFinalizedPublication{}, err
			}
			base = p.reimported
		}
	}
	if base == nil || base.inventory != nil {
		return backenddb.NativeFinalizedPublication{}, backenddb.ErrNativeSemanticUnsupported
	}
	var alloc backenddb.NativeSemanticAllocator
	if reclaimer != nil && base.allocator != nil {
		alloc = reclaimAwareAllocator(reclaimer, base.allocator)
	}
	if p.swapPlan != nil {
		var valReader backenddb.NativePhysicalValueReader
		if vr, ok := p.opening.(backenddb.NativePhysicalValueReader); ok {
			valReader = vr
		}
		var swapDB *backenddb.DB
		if p.swapPlan.owner != nil {
			swapDB = p.swapPlan.owner.backingDB()
		}
		inputs, swapEffects, installed, needRetry, err := prepareNativeSwapInputsAndEffects(
			swapDB,
			base,
			exact,
			valReader,
			p.swapPlan.swaps,
			p.swapPlan.expectations,
			nil,
			p.swapPlan.readExpectations,
			p.swapPlan.backupRLSPolicies,
			true,
		)
		if err != nil {
			if needRetry {
				return backenddb.NativeFinalizedPublication{}, backenddb.ErrRootPublicationBasisMismatch
			}
			return backenddb.NativeFinalizedPublication{}, err
		}
		if p.swapPlan.rollbackBackupRLS != nil {
			if *p.swapPlan.rollbackBackupRLS != nil {
				(*p.swapPlan.rollbackBackupRLS)()
			}
			*p.swapPlan.rollbackBackupRLS = bindSwapBackupRLSPoliciesWithCaptured(p.swapPlan.owner, p.swapPlan.swaps, installed, p.swapPlan.backupRLSPolicies)
		}
		swapNames := make(map[string]struct{}, 3*len(p.swapPlan.swaps))
		for _, spec := range p.swapPlan.swaps {
			swapNames[spec.Target] = struct{}{}
			swapNames[spec.Replacement] = struct{}{}
			if spec.Backup != "" {
				swapNames[spec.Backup] = struct{}{}
			}
		}
		changes := p.changes
		count := 0
		for i := 0; i < p.count; i++ {
			g := &p.bindings[i]
			if g.plan == nil {
				continue
			}
			if _, clash := swapNames[g.name]; clash {
				return backenddb.NativeFinalizedPublication{}, ErrTxnConflict
			}
			c, ok := base.collections.Get(g.incarnation)
			named, nok := base.names.Get(g.name)
			if !ok || !nok || named.incarnation != g.incarnation {
				return backenddb.NativeFinalizedPublication{}, backenddb.ErrConcurrentModification
			}
			if err := validateNativeGraphPreparation(c, g.plan.typed); err != nil {
				return backenddb.NativeFinalizedPublication{}, err
			}
			changes[count] = nativeJSONPrimaryChange{collection: c, entries: g.plan.mutations, prebuiltPrimary: g.plan.prebuiltPrimary, additional: g.plan.additional, primaryPolicy: g.plan.primaryPolicy, typed: g.plan.typed, knownBrandNewKeys: g.plan.knownBrandNewKeys}
			count++
		}
		mid, err := prepareNativeCatalogSwap(base, inputs, swapEffects)
		if err != nil {
			if mid != nil {
				err = joinErrors(err, finishPrivateNative(mid.Release()))
			}
			return backenddb.NativeFinalizedPublication{}, err
		}
		var next *nativeEngineVersion
		if count == 0 {
			next = mid
		} else {
			next, err = prepareNativeCollectionChangesWithAllocator(mid, changes[:count], nil, p.reportProjectedGeneration, alloc)
			midRelErr := finishPrivateNative(mid.Release())
			if err != nil || midRelErr != nil {
				return nativeFinalizedPublication(next), joinErrors(err, midRelErr)
			}
		}
		if !next.noPendingTyped {
			if err = nativeTypedEnsureConstructible(next, exact); err != nil {
				return nativeFinalizedPublication(next), err
			}
		}
		for i := 0; i < count; i++ {
			replacement, _ := next.collections.Get(changes[i].collection.incarnation)
			if replacement != nil {
				(nativeCollectionLifetime{}).Retain(replacement)
				custody.adoptCollection(replacement)
			}
		}
		if p.swapPlan.installed != nil {
			*p.swapPlan.installed = installed
		}
		if p.swapPlan.inputs != nil {
			*p.swapPlan.inputs = inputs
		}
		p.prepared = next
		return backenddb.NativeFinalizedPublication{State: next}, nil
	}
	if p.count == 1 {
		g := &p.bindings[0]
		if g.plan != nil && len(g.plan.additional) == 0 && g.plan.typed == nil {
			c, ok := base.collections.Get(g.incarnation)
			named, nok := base.names.Get(g.name)
			if !ok || !nok || named.incarnation != g.incarnation {
				return backenddb.NativeFinalizedPublication{}, backenddb.ErrConcurrentModification
			}
			next, replacement, err := prepareNativeSinglePrimaryUpdateWithDeltaParallelAllocator(base, c, g.plan.mutations, g.plan.primaryPolicy, true, p.reportProjectedGeneration, g.plan.knownBrandNewKeys, g.plan.prebuiltPrimary, 1, nil, false, alloc)
			if err != nil {
				return nativeFinalizedPublication(next), err
			}
			if !next.noPendingTyped {
				if err = nativeTypedEnsureConstructible(next, exact); err != nil {
					return nativeFinalizedPublication(next), err
				}
			}
			(nativeCollectionLifetime{}).Retain(replacement)
			custody.adoptCollection(replacement)
			p.prepared = next
			return backenddb.NativeFinalizedPublication{State: next}, nil
		}
	}
	changes := p.changes
	count := 0
	for i := 0; i < p.count; i++ {
		g := &p.bindings[i]
		if g.plan == nil {
			continue
		}
		c, ok := base.collections.Get(g.incarnation)
		named, nok := base.names.Get(g.name)
		if !ok || !nok || named.incarnation != g.incarnation {
			return backenddb.NativeFinalizedPublication{}, backenddb.ErrConcurrentModification
		}
		if err := validateNativeGraphPreparation(c, g.plan.typed); err != nil {
			return backenddb.NativeFinalizedPublication{}, err
		}
		changes[count] = nativeJSONPrimaryChange{collection: c, entries: g.plan.mutations, prebuiltPrimary: g.plan.prebuiltPrimary, additional: g.plan.additional, primaryPolicy: g.plan.primaryPolicy, typed: g.plan.typed, knownBrandNewKeys: g.plan.knownBrandNewKeys}
		count++
	}
	var next *nativeEngineVersion
	var err error
	if count == 0 {
		next, err = prepareNativeCommandWALNoopWithAllocator(base, alloc)
	} else {
		next, err = prepareNativeCollectionChangesWithAllocator(base, changes[:count], nil, p.reportProjectedGeneration, alloc)
	}
	if err != nil {
		return nativeFinalizedPublication(next), err
	}
	if !next.noPendingTyped {
		if err = nativeTypedEnsureConstructible(next, exact); err != nil {
			return nativeFinalizedPublication(next), err
		}
	}
	if next.preparation != nil && len(next.preparation.ownedCollections) == count {
		for i := 0; i < count; i++ {
			replacement := next.preparation.ownedCollections[i]
			(nativeCollectionLifetime{}).Retain(replacement)
			custody.adoptCollection(replacement)
		}
	} else {
		for i := 0; i < count; i++ {
			replacement, _ := next.collections.Get(changes[i].collection.incarnation)
			(nativeCollectionLifetime{}).Retain(replacement)
			custody.adoptCollection(replacement)
		}
	}
	p.prepared = next
	return backenddb.NativeFinalizedPublication{State: next}, nil
}

func (t *NativeJSONTxn) rootCoveredBSONUpdate() bool {
	if !t.structuredBSONUpdate || t.count != 1 || t.rawStaged || len(t.members) != 1 ||
		t.members[0].Kind != commitlog.CommandKindCollectionUpdateBatchByID {
		return false
	}
	g := &t.bindings[0]
	meta := &g.probe.meta
	if !nativeBSONSetMeta(meta) || len(meta.TextIndexes) != 0 || len(meta.VectorIndexes) != 0 ||
		g.typed != nil || g.projection != nil || g.plan == nil || g.plan.typed != nil || len(g.plan.additional) != 0 || len(g.plan.mutations) == 0 {
		return false
	}
	for _, row := range g.plan.mutations {
		if row.Flags != node.FlagInline {
			return false
		}
	}
	return true
}

func (t *NativeJSONTxn) GetRaw(key []byte) ([]byte, error) {
	if t == nil {
		return nil, backenddb.ErrClosed
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.core == nil {
		return nil, backenddb.ErrClosed
	}
	if t.failure != nil {
		return nil, t.failure
	}
	raw, ok := t.core.(interface{ Get([]byte) ([]byte, error) })
	if !ok {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	return raw.Get(key)
}

// SetRaw stages one raw point write in the SAME original P1 batch.
func (t *NativeJSONTxn) SetRaw(key, value []byte) (err error) {
	if t == nil {
		return backenddb.ErrClosed
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.core == nil {
		return backenddb.ErrClosed
	}
	if t.failure != nil {
		return t.failure
	}
	if t.rawStaged {
		return backenddb.ErrNativeSemanticUnsupported
	}
	raw, ok := t.core.(interface{ Set([]byte, []byte) error })
	if !ok {
		return backenddb.ErrNativeSemanticUnsupported
	}
	if err = raw.Set(key, value); err != nil {
		t.failure = err
		return err
	}
	t.rawStaged = true
	return nil
}

func (t *NativeJSONTxn) Commit() error { return t.commit(false) }

// Prepared insertion and deterministic apply request physical completion. All
// modes retain the same opening, logical effects and original custody.
func (t *NativeJSONTxn) commit(sealed bool) error { return t.commitNativeApply(sealed, nil) }

// An apply request keeps the original lowered singleton frame even for a
// no-effect command. It borrows this synchronous transaction, never a publisher.
type nativeCommandWALApplyCommit struct {
	frame          commandwalapply.LoweredFrame
	sync           bool
	observe        func(uint64) error
	result         backenddb.NativePublicationResult
	alreadyApplied bool
}

func (t *NativeJSONTxn) commitNativeApply(sealed bool, apply *nativeCommandWALApplyCommit) error {
	return t.commitNativePlan(sealed, apply, false)
}

func (t *NativeJSONTxn) commitNativePlan(sealed bool, apply *nativeCommandWALApplyCommit, typedGroup bool) error {
	return t.commitNativePlanWithStats(sealed, apply, typedGroup, nil)
}

func (t *NativeJSONTxn) commitNativePlanWithStats(sealed bool, apply *nativeCommandWALApplyCommit, typedGroup bool, stats *CollectionInsertStats) error {
	return t.commitNativePlanObserved(sealed, apply, typedGroup, stats, nil, nil, nil)
}

// The optional observations describe clean, preassignment refusals for their
// original one-shot callers. An explicit transaction never rebases itself.
func (t *NativeJSONTxn) commitNativePlanObserved(sealed bool, apply *nativeCommandWALApplyCommit, typedGroup bool, stats *CollectionInsertStats, expired *bool, retry *nativeBSONSetRetry, projected **nativeInsertProjectedRefusal) (resultErr error) {
	return t.commitNativePlanWithJournal(sealed, apply, typedGroup, stats, expired, retry, projected, nil)
}

type nativeCommitJournalState struct {
	committing                   *backenddb.NativePreparedPublication
	commitNativeAttempted        bool
	commitNativePrePublication   bool
	commitNativeLogicalInstalled bool
	logicalGroupActive           bool
	sealedIntent                 *backenddb.CommandWALIntent
	sealedIntentPooled           bool
	afterCommitFallback          func(bool)
	afterCommitHooks             nativeCommitLifecycleHooks
}

func (st *nativeCommitJournalState) runCommitFallback() {
	if st.afterCommitFallback != nil {
		fn := st.afterCommitFallback
		st.afterCommitFallback = nil
		fn(st.commitNativeLogicalInstalled)
	}
	if st.afterCommitHooks != nil {
		h := st.afterCommitHooks
		st.afterCommitHooks = nil
		h.afterCommitNativeFallbackHook(st.commitNativeLogicalInstalled)
	}
}

func (t *NativeJSONTxn) admitCommit(bytes uint64) error {
	charge := memtable.COWAllocationCharge(bytes)
	if charge > ^uint64(0)-t.charge {
		return memtable.ErrCOWCapacity
	}
	if err := t.resizeLease(t.charge + charge); err != nil {
		return err
	}
	t.charge += charge
	return nil
}

func (t *NativeJSONTxn) admitCommitFunc() func(uint64) error {
	if t.admitCommitFn == nil {
		t.admitCommitFn = t.admitCommit
	}
	return t.admitCommitFn
}

func (t *NativeJSONTxn) releaseAfterCommit() {
	if t.commitAfterCommit != nil {
		fn := t.commitAfterCommit
		t.commitAfterCommit = nil
		fn()
	}
	if t.commitAfterCommitHooks != nil {
		h := t.commitAfterCommitHooks
		t.commitAfterCommitHooks = nil
		h.beforeDurableWaitHook(t.beforeDurableWaitInstalled)
	}
}

func (t *NativeJSONTxn) applyInstalledLiveDocCount() {
	if t.commitCountAppliedEarly {
		return
	}
	t.commitCountAppliedEarly = true
	for i := 0; i < t.count; i++ {
		coord := t.commitCountCoords[i]
		if coord == nil {
			continue
		}
		g := &t.bindings[i]
		if g.docCountInvalidate {
			coord.liveDocCount.endMutationInvalidate()
		} else {
			coord.liveDocCount.endMutation(g.docCountDelta)
		}
	}
}

func (t *NativeJSONTxn) runBeforeDurableWait() {
	// Apply the installed live document count before releasing
	// coord.nativeBulkInsertMu so readers and subsequent bulk
	// inserts never observe cached CountDocuments omitting rows
	// that are already logically installed.
	t.applyInstalledLiveDocCount()
	if t.commitReleaseBuffersOnDurableWait {
		t.releaseStageBuffersBeforeDurableWait()
	}
	t.beforeDurableWaitInstalled = true
	t.releaseAfterCommit()
}

func (t *NativeJSONTxn) finishCommitNativePlanSealed(st *nativeCommitJournalState) {
	if st.sealedIntent != nil {
		intent := st.sealedIntent
		pooled := st.sealedIntentPooled
		st.sealedIntent = nil
		st.sealedIntentPooled = false
		intent.ReleaseNativeSealedReceipt()
		if pooled {
			intent.Release()
		}
	}
}

func (t *NativeJSONTxn) finishCommitNativePlanLogicalGroup(
	st *nativeCommitJournalState,
	expired *bool,
	retry *nativeBSONSetRetry,
	projected **nativeInsertProjectedRefusal,
	resultErr *error,
) {
	if !st.logicalGroupActive {
		return
	}
	st.logicalGroupActive = false
	// Release reimported and clear logicalGroup even if releaseAfterCommit panics.
	defer func(p *nativeJSONLogicalGroup) {
		reimported := p.reimported
		clear(p.changes)
		*p = nativeJSONLogicalGroup{}
		if reimported != nil {
			cleanupErr := finishPrivateNative(reimported.Release())
			if cleanupErr != nil {
				clearNativeCommitRetry(expired, retry, projected)
				st.commitNativePrePublication = false
			}
			*resultErr = joinErrors(*resultErr, cleanupErr)
		}
	}(&t.logicalGroup)
	t.releaseAfterCommit()
}

func (t *NativeJSONTxn) finishCommitNativePlanOuter(
	st *nativeCommitJournalState,
	apply *nativeCommandWALApplyCommit,
	expired *bool,
	retry *nativeBSONSetRetry,
	projected **nativeInsertProjectedRefusal,
	resultErr *error,
) {
	if st.committing != nil {
		// Attachment clears Custody before the cache can assign or install
		// a frame. If CommitNative unwinds, only an unaccepted original
		// edge can return to this transaction's cleanup.
		t.custody, _ = st.committing.Custody.(*nativeMutationCustody)
		st.committing.Reprepare.(*nativeJSONLogicalGroup).participants = nil
		st.committing = nil
	}
	err, stages, lease := t.closeLocked()
	if err != nil {
		clearNativeCommitRetry(expired, retry, projected)
		st.commitNativePrePublication = false
	}
	*resultErr = joinErrors(*resultErr, err)
	if err == nil && apply == nil && (!st.commitNativeAttempted || st.commitNativePrePublication) &&
		*resultErr != nil &&
		errors.Is(*resultErr, memtable.ErrCOWCapacity) &&
		!errors.Is(*resultErr, ErrMutationNotAccepted) &&
		!errors.Is(*resultErr, ErrCommitAmbiguous) &&
		!backenddb.CommitPublicationAccepted(*resultErr) {
		*resultErr = mutationNotAcceptedError(*resultErr)
	}
	t.mu.Unlock()
	for i := range stages {
		if stages[i] != nil {
			stages[i].Close()
			stages[i] = nil
		}
	}
	if lease != nil {
		lease.Close()
	}
}

func (t *NativeJSONTxn) finishCommitNativePlan(
	st *nativeCommitJournalState,
	apply *nativeCommandWALApplyCommit,
	expired *bool,
	retry *nativeBSONSetRetry,
	projected **nativeInsertProjectedRefusal,
	resultErr *error,
) {
	// Nested non-capturing defers preserve full panic isolation across every
	// cleanup stage in LIFO order (fallback -> sealed -> logicalGroup ->
	// afterCommit -> outer close/unlock/stages/lease) without heap-escaping
	// commitNativePlanWithJournal's stack state.
	defer t.finishCommitNativePlanOuter(st, apply, expired, retry, projected, resultErr)
	defer t.releaseAfterCommit()
	if st.logicalGroupActive {
		defer t.finishCommitNativePlanLogicalGroup(st, expired, retry, projected, resultErr)
	}
	if st.sealedIntent != nil {
		defer t.finishCommitNativePlanSealed(st)
	}
	if st.commitNativeAttempted {
		st.runCommitFallback()
	}
}

func (t *NativeJSONTxn) commitNativePlanWithJournal(sealed bool, apply *nativeCommandWALApplyCommit, typedGroup bool, stats *CollectionInsertStats, expired *bool, retry *nativeBSONSetRetry, projected **nativeInsertProjectedRefusal, journal *nativeOperationJournal) (resultErr error) {
	if expired != nil {
		*expired = false
	}
	if retry != nil {
		retry.rowConflict = false
	}
	if t == nil {
		return backenddb.ErrClosed
	}
	t.mu.Lock()
	if t.core == nil {
		t.mu.Unlock()
		return backenddb.ErrClosed
	}
	var st nativeCommitJournalState
	defer t.finishCommitNativePlan(&st, apply, expired, retry, projected, &resultErr)
	resultErr = t.commitNativePlanWithJournalLocked(&st, sealed, apply, typedGroup, stats, expired, retry, projected, journal)
	return resultErr
}

func (t *NativeJSONTxn) commitNativePlanWithJournalLocked(st *nativeCommitJournalState, sealed bool, apply *nativeCommandWALApplyCommit, typedGroup bool, stats *CollectionInsertStats, expired *bool, retry *nativeBSONSetRetry, projected **nativeInsertProjectedRefusal, journal *nativeOperationJournal) error {
	hooks := t.commitHooks
	t.commitHooks = nil
	swapPlan := t.swapPlan
	t.swapPlan = nil
	t.commitAfterCommit = t.beforeDurableWait
	t.beforeDurableWait = nil
	if hooks != nil && hooks.wantsBeforeDurableWait() {
		t.commitAfterCommitHooks = hooks
	} else {
		t.commitAfterCommitHooks = nil
	}
	t.beforeDurableWaitInstalled = false
	beforeLogical := t.beforeLogicalInstall
	t.beforeLogicalInstall = nil
	afterLogical := t.afterLogicalInstall
	t.afterLogicalInstall = nil
	fenceKey := t.logicalInstallFenceKey
	t.logicalInstallFenceKey = 0
	acquireFence := t.acquireLogicalInstallFence
	t.acquireLogicalInstallFence = nil
	bumpSeq := t.bumpLogicalInstallSeq
	t.bumpLogicalInstallSeq = nil
	releaseFence := t.releaseLogicalInstallFence
	t.releaseLogicalInstallFence = nil
	st.afterCommitFallback = t.afterCommitNativeFallback
	t.afterCommitNativeFallback = nil
	st.afterCommitHooks = hooks
	if t.failure != nil {
		return t.failure
	}
	// Only the original singleton103 graph apply may have a typed recipe and
	// catalog effect without any CRUD members.
	graphSingleton := apply != nil && apply.frame.Kind == commitlog.CommandKindCollectionRebuildVectorIndex && !typedGroup && t.count == 1 && !t.rawStaged && len(t.members) == 0 && nativeTypedGraphOnly(t.bindings[0].typed)
	if err := t.finalizeNativeRowsWithStats(graphSingleton, stats); err != nil {
		// Final rows (including unique ownership) are private preparation;
		// CommitNative has not assigned or installed this mutation. An apply
		// owner may already have an assigned frame, so never mark that route.
		if apply == nil {
			return mutationNotAcceptedError(err)
		}
		return err
	}
	count, totalEffects := 0, 0
	for i := 0; i < t.count; i++ {
		g := &t.bindings[i]
		if g.plan != nil {
			count++
			if len(g.effects) > int(^uint(0)>>1)-totalEffects {
				return memtable.ErrCOWCapacity
			}
			totalEffects += len(g.effects)
		}
	}
	if count == 0 && apply == nil {
		return backenddb.ErrNativeSemanticUnsupported
	}
	rawEntries := t.core.NativeRawEntries()
	returnCustodyOnInstall := !sealed && apply == nil && !typedGroup && swapPlan == nil && len(rawEntries) == 0 && t.rootCoveredBSONUpdate()
	var commitCharge uint64
	for _, bytes := range [...]uint64{
		uint64(unsafe.Sizeof(nativeJSONLogicalGroup{})),
		uint64(len(t.members)+1) * uint64(unsafe.Sizeof(commitlog.CompositeMutationMember{})),
		uint64(t.count) * uint64(unsafe.Sizeof(nativeJSONPrimaryChange{})),
		uint64(unsafe.Sizeof(backenddb.NativePreparedPublication{})),
		uint64(unsafe.Sizeof(backenddb.CommandWALIntent{})),
	} {
		n := memtable.COWAllocationCharge(bytes)
		if n > ^uint64(0)-commitCharge {
			return memtable.ErrCOWCapacity
		}
		commitCharge += n
	}
	if commitCharge > ^uint64(0)-t.charge {
		return memtable.ErrCOWCapacity
	}
	if err := t.resizeLease(t.charge + commitCharge); err != nil {
		return err
	}
	t.charge += commitCharge
	// A singleton's original binding receipt stays live through synchronous
	// CommitNative, including cancellation and assigned/installed errors. Borrow
	// that final image; the journal still takes its own retained key ownership.
	// Multiple bindings keep the original ordered, independently owned flattening.
	var effects []txnhistory.Effect
	if t.count == 1 {
		effects = t.bindings[0].effects
	} else {
		if uint64(totalEffects) > ^uint64(0)/uint64(unsafe.Sizeof(txnhistory.Effect{})) {
			return memtable.ErrCOWCapacity
		}
		if err := t.admitCommit(uint64(totalEffects) * uint64(unsafe.Sizeof(txnhistory.Effect{}))); err != nil {
			return err
		}
		effects = t.allocBatchEffects(totalEffects)[:0]
		for i := 0; i < t.count; i++ {
			effects = append(effects, t.bindings[i].effects...)
		}
	}
	var rawGrowth int
	var memberBuf [5]commitlog.CompositeMutationMember
	var members []commitlog.CompositeMutationMember
	if len(t.members)+1 <= len(memberBuf) {
		members = memberBuf[:len(t.members)+1]
	} else {
		members = make([]commitlog.CompositeMutationMember, len(t.members)+1)
	}
	memberCount := 0
	if t.rawStaged {
		if len(rawEntries) != 1 {
			return backenddb.ErrNativeSemanticUnsupported
		}
		op := commitlog.RawKVOperation{Op: commitlog.RawKVOpSet, Key: rawEntries[0].Key, Value: rawEntries[0].Value, Revision: uint64(rawEntries[0].Revision)}
		scan := func(visit func(commitlog.RawKVOperation) error) error { return visit(op) }
		rawPlan, err := commitlog.PlanRawKVBatchPayloadScan(scan)
		if err != nil {
			return err
		}
		if err = t.admitCommit(uint64(rawPlan.PayloadLen)); err != nil {
			return err
		}
		payload, err := commitlog.EncodeRawKVBatchPayloadPlanned(rawPlan, scan)
		if err != nil {
			return err
		}
		// Actual assignment may add the revision field. Plan its maximum
		// exact shape without mutating the original staged operation.
		op.Revision = ^uint64(0)
		finalPlan, err := commitlog.PlanRawKVBatchPayloadScan(scan)
		if err != nil {
			return err
		}
		rawGrowth = finalPlan.PayloadLen - rawPlan.PayloadLen
		members[memberCount] = commitlog.CompositeMutationMember{Kind: commitlog.CommandKindRawKVBatch, PayloadFormat: commitlog.PayloadFormatRawKVBatchV1, Payload: payload}
		memberCount++
	}
	for _, member := range t.members {
		members[memberCount] = member
		memberCount++
	}
	kind, scope, format, payload := members[0].Kind, commitlog.CommandScopeCollection, members[0].PayloadFormat, members[0].Payload
	if graphSingleton {
		kind, scope, format, payload = apply.frame.Kind, apply.frame.Scope, apply.frame.PayloadFormat, apply.frame.Payload
	}
	typedMember := false
	for i := 0; i < t.count; i++ {
		typedMember = typedMember || nativeTypedMeta(t.bindings[i].probe.meta)
	}
	var pooledCompositeWALBuf []byte
	if swapPlan != nil {
		var encErr error
		payload, encErr = commitlog.EncodeCatalogSwapCollectionsWithTxnPayload(
			swapSpecsToCommandWALEntriesWithPolicies(swapPlan.swaps, swapPlan.backupRLSPolicies),
			swapPlan.txnBatches,
		)
		if encErr != nil {
			return encErr
		}
		if err := t.admitCommit(uint64(len(payload))); err != nil {
			return err
		}
		kind = commitlog.CommandKindCatalogSwapCollections
		scope = commitlog.CommandScopeCatalog
		format = commitlog.PayloadFormatCatalogSwapCollectionsV1
	} else if !typedGroup && (memberCount > 1 || typedMember) && !graphSingleton {
		kind, scope, format = commitlog.CommandKindCompositeMutation, commitlog.CommandScopeSystem, commitlog.PayloadFormatCompositeMutationV1
		var err error
		planned, planErr := commitlog.PlanCompositeMutationPayloadTrusted(members[:memberCount])
		if planErr != nil {
			return planErr
		}
		capacity := planned + rawGrowth
		if capacity > commitlog.MaxCompositeMutationPayloadBytesV1 {
			return memtable.ErrCOWCapacity
		}
		if t.pooled && !sealed && !t.rawStaged && apply == nil && !typedMember && capacity <= nativeJSONTxnCompositeWALMaxCap {
			oldBuf := t.compositeWALPayloadBuf
			var (
				buf      []byte
				borrowed []byte
				admitCap int
				usePool  bool
			)
			if cap(oldBuf) >= capacity {
				buf = oldBuf[:0]
				admitCap = cap(oldBuf)
				usePool = true
			} else {
				allocCap := nativeJSONTxnByteChunkStrongMinCap
				for allocCap < capacity && allocCap < nativeJSONTxnCompositeWALMaxCap {
					allocCap <<= 1
				}
				if allocCap > nativeJSONTxnCompositeWALMaxCap {
					allocCap = nativeJSONTxnCompositeWALMaxCap
				}
				if allocCap < capacity {
					allocCap = capacity
				}
				borrowed = nativeByteChunkStrongPool.get(allocCap, nativeJSONTxnCompositeWALMaxCap)
				if borrowed != nil {
					buf = borrowed[:0]
					admitCap = cap(borrowed)
				} else {
					admitCap = allocCap
				}
				usePool = true
			}
			if err = t.admitCommit(uint64(admitCap)); err != nil {
				if borrowed != nil {
					_ = nativeByteChunkStrongPool.put(borrowed[:0])
					borrowed = nil
				}
				if admitCap > capacity && errors.Is(err, memtable.ErrCOWCapacity) {
					usePool = false
					if err = t.admitCommit(uint64(capacity)); err != nil {
						return err
					}
				} else {
					return err
				}
			}
			if usePool {
				// Detach while in flight; re-attach only after a verified clean
				// CommitNative completion so error, ambiguous, or panic paths can
				// never alias a retained intent payload across pool reuse.
				t.compositeWALPayloadBuf = nil
				if cap(oldBuf) < capacity {
					if oldBuf != nil {
						_ = nativeByteChunkStrongPool.put(oldBuf[:0])
					}
					if buf == nil {
						buf = make([]byte, 0, admitCap)
					}
				}
				payload, err = commitlog.EncodeCompositeMutationPayloadTrustedTo(buf, members[:memberCount])
				if err != nil {
					return err
				}
				if cap(payload) <= nativeJSONTxnCompositeWALMaxCap {
					pooledCompositeWALBuf = payload
				}
			} else {
				payload, err = commitlog.EncodeCompositeMutationPayloadTrustedTo(make([]byte, 0, capacity), members[:memberCount])
				if err != nil {
					return err
				}
			}
		} else {
			if err = t.admitCommit(uint64(capacity)); err != nil {
				return err
			}
			payload, err = commitlog.EncodeCompositeMutationPayloadTrustedTo(make([]byte, 0, capacity), members[:memberCount])
			if err != nil {
				return err
			}
		}
	}
	t.committedWaveRebasedCount.Store(0)
	t.logicalGroup = nativeJSONLogicalGroup{bindings: t.bindings, count: t.count, bootstrap: t.imported, opening: t.core, custody: t.custody, raw: t.rawStaged, returnCustodyOnInstall: returnCustodyOnInstall, reportProjectedGeneration: projected != nil, swapPlan: swapPlan}
	plan := &t.logicalGroup
	if len(t.waveRebaseEntries) > 0 && !sealed && apply == nil && !typedGroup && !t.rawStaged && memberCount == t.count && t.count <= nativeMultiPrimaryFastMax {
		plan.rebase = t.buildWaveRebasePlanLocked(effects, members[:memberCount])
	}
	t.waveRebaseEntries = nil
	if t.count <= len(plan.singleChange) {
		plan.changes = plan.singleChange[:t.count]
	} else if t.multiBacking != nil && len(t.multiBacking.changes) >= t.count {
		plan.changes = t.multiBacking.changes[:t.count]
	} else {
		plan.changes = make([]nativeJSONPrimaryChange, t.count)
	}
	st.logicalGroupActive = true
	var prebuiltEffects *txnhistory.PrebuiltEffects
	if swapPlan != nil && len(swapPlan.swaps) > 0 {
		swapHistEffects := swapCatalogHistoryEffects(swapPlan.swaps)
		if len(swapHistEffects) > 0 {
			combinedEffects := make([]txnhistory.Effect, 0, len(effects)+len(swapHistEffects))
			combinedEffects = append(combinedEffects, effects...)
			combinedEffects = append(combinedEffects, swapHistEffects...)
			effects = combinedEffects
		}
	} else if len(t.bindings) == 1 && !t.rawStaged && t.bindings[0].prebuiltEffects != nil && len(effects) == len(t.bindings[0].effects) {
		prebuiltEffects = t.bindings[0].prebuiltEffects
	}
	var validateWriteEffects func(uint64, *txnhistory.History) (bool, error)
	// PrebuiltEffects is only constructed off-lock when !hasCapacityBarrierEffects(effects);
	// skip the O(N*indexes) linear scan inside coord.nativeBulkInsertMu when
	// prepareNativeBulkInsertPreimageOwned already computed hasCapacityBarrier off-lock.
	if prebuiltEffects == nil {
		var hasBarrier bool
		if t.count == 1 && !t.rawStaged && len(t.bindings) == 1 && t.bindings[0].hasCapacityBarrierKnown && len(effects) == len(t.bindings[0].effects) {
			hasBarrier = t.bindings[0].hasCapacityBarrier
		} else {
			hasBarrier = hasCapacityBarrierEffects(effects)
		}
		if hasBarrier {
			if err := t.admitCommit(2 * uint64(unsafe.Sizeof(uintptr(0)))); err != nil {
				return err
			}
			validateWriteEffects = t.validatePreCollapsedWriteEffects
		}
	}
	t.preparedPub = backenddb.NativePreparedPublication{RequireInlineCompositeRaw: t.rawStaged, Basis: t.core.State(), StartSequence: t.core.LogicalSequence(), Reprepare: plan, Custody: t.custody, Effects: effects, PrebuiltEffects: prebuiltEffects, Dependencies: t.dependencies, ValidateWriteEffects: validateWriteEffects, ReturnCustodyOnInstall: returnCustodyOnInstall}
	native := &t.preparedPub
	if retry != nil && len(t.dependencies) >= 2 {
		// The singleton's original catalog dependency precedes the point read
		// recorded by touchNativeRow. Later unique-key dependencies still apply.
		point := t.dependencies[1]
		if point.Kind == txnhistory.PointEffect && point.Namespace == t.bindings[0].namespace() && bytes.Equal(point.Key, retry.id) {
			native.ObservePointConflict = 2
		}
	}
	for i := range t.bindings {
		if t.bindings[i].typed != nil {
			if t.custody.typedResources == nil {
				t.custody.typedResources = new(backenddb.NativePublicationResources)
			}
			if err := t.custody.typedResources.Initialize(nil); err != nil {
				return err
			}
			t.custody.hasTypedResources = true
			native.Finalizer = plan
			native.Resources = t.custody.typedResources
			break
		}
	}
	if apply != nil {
		kind, scope, format, payload = apply.frame.Kind, apply.frame.Scope, apply.frame.PayloadFormat, apply.frame.Payload
		native.ObserveAssigned = apply.observe
	}
	var intent *backenddb.CommandWALIntent
	var pooledIntent bool
	var err error
	if typedGroup {
		intent, plan.participants, err = t.nativeTypedUpsertIntents(members[:memberCount], t.admitCommitFunc())
	} else {
		intent, err = t.db.NewPooledTrustedCommandWALIntent(kind, scope, format, payload)
		pooledIntent = err == nil && intent != nil
		if pooledIntent && t.hasPrecomputedPayloadCRC && memberCount == 1 && !typedMember && !graphSingleton && apply == nil && swapPlan == nil {
			intent.SetPrecomputedPayloadCRC(t.precomputedPayloadCRC)
		}
	}
	if err != nil {
		if pooledIntent {
			intent.Release()
		}
		t.custody = nil
		return joinErrors(err, cancelPrivateNativePublication(native))
	}
	if sealed {
		if err = intent.PrepareSealedReceiptWithAdmission(reclaimAwareAllocator(t.core, t.core.NativeAllocator())); err != nil {
			if pooledIntent {
				intent.Release()
			}
			t.custody = nil
			return joinErrors(err, cancelPrivateNativePublication(native))
		}
		st.sealedIntent = intent
		st.sealedIntentPooled = pooledIntent
	}
	for i := 0; i < t.count; i++ {
		t.bindings[i].probe.capture = nil
		t.bindings[i].probe.domain = nativeDomainRead{}
		t.bindings[i].probe.collection = nil
		t.bindings[i].probe.meta = CollectionMeta{}
		if lease := t.bindings[i].probe.detachScratch(); lease != nil {
			lease.Close()
		}
	}
	members, rawEntries = nil, nil
	native.RequestJournalCompletion = journal != nil && journal.requested && apply == nil && !typedGroup && !sealed
	sync := false
	if apply != nil {
		sync = apply.sync
	}
	if typedGroup {
		sync = true
	}
	var publishStarted time.Time
	if stats != nil {
		publishStarted = time.Now()
	}
	if returnCustodyOnInstall {
		// Clear non-owning caller aliases before the cache can transfer the
		// successful custody to the cleanup worker. If CommitNative declines
		// ownership, the original native descriptor is still cancelled below.
		t.bindings[0].plan.custody = nil
	}
	if t.count <= len(t.commitCountCoordBuf) {
		clear(t.commitCountCoordBuf[:t.count])
		t.commitCountCoords = t.commitCountCoordBuf[:t.count]
	} else {
		t.commitCountCoords = make([]*collectionSchemaCoordinator, t.count)
	}
	for i := 0; i < t.count; i++ {
		g := &t.bindings[i]
		if g.docCountDelta == 0 && !g.docCountInvalidate {
			continue
		}
		if coord := collectionSchemaCoordinatorForDBCollection(t.db, g.name); coord != nil {
			coord.liveDocCount.beginMutation()
			t.commitCountCoords[i] = coord
		}
	}
	t.commitCountAppliedEarly = false
	if t.commitAfterCommit != nil || t.commitAfterCommitHooks != nil {
		t.commitReleaseBuffersOnDurableWait = t.db != nil && t.db.NativeCommandWALGroupCommitActive()
		if t.beforeDurableWaitFn == nil {
			t.beforeDurableWaitFn = t.runBeforeDurableWait
		}
		native.BeforeDurableWait = t.beforeDurableWaitFn
	}
	if beforeLogical != nil {
		native.BeforeLogicalInstall = beforeLogical
	}
	if afterLogical != nil {
		native.AfterLogicalInstall = afterLogical
	}
	if fenceKey != 0 {
		native.LogicalInstallFenceKey = fenceKey
		native.AcquireLogicalInstallFence = acquireFence
		native.BumpLogicalInstallSeq = bumpSeq
		native.ReleaseLogicalInstallFence = releaseFence
	}
	t.custody = nil
	st.committing = native
	st.commitNativeAttempted = true
	st.commitNativeLogicalInstalled = false
	if t.db != nil {
		if coord := collectionDBSchemaCoordinatorForDB(t.db); coord != nil {
			if mgrsPtr := coord.nativeManagers.Load(); mgrsPtr != nil {
				mgrs := *mgrsPtr
				origin := t.fromMVCCManager
				if len(mgrs) == 1 {
					if only := mgrs[0]; only != origin {
						only.beginNonTxnPrimaryWrite()
						defer only.endNonTxnPrimaryWrite()
					}
				} else if len(mgrs) > 1 {
					anyBumped := false
					for _, cm := range mgrs {
						if cm != origin {
							cm.beginNonTxnPrimaryWrite()
							anyBumped = true
						}
					}
					if anyBumped {
						defer func() {
							for _, cm := range mgrs {
								if cm != origin {
									cm.endNonTxnPrimaryWrite()
								}
							}
						}()
					}
				}
			}
		}
	}
	result, err := t.core.CommitNative(native, intent, sync)
	if swapPlan != nil && swapPlan.pubResult != nil {
		*swapPlan.pubResult = result
	}
	st.committing = nil
	st.commitNativeLogicalInstalled = result.LogicalInstalled || backenddb.CommitPublicationAccepted(err) || errors.Is(err, ErrCommitAmbiguous)
	if !t.beforeDurableWaitInstalled {
		st.runCommitFallback()
	} else {
		st.afterCommitFallback = nil
		st.afterCommitHooks = nil
	}
	if t.commitCountAppliedEarly {
		if err != nil {
			// Logical install succeeded before BeforeDurableWait, but a later
			// durability/completion step failed; invalidate any cached count
			// without double-decrementing liveDocCount.inFlight.
			for i := 0; i < t.count; i++ {
				if coord := t.commitCountCoords[i]; coord != nil {
					coord.liveDocCount.invalidate()
				}
			}
		}
	} else {
		for i := 0; i < t.count; i++ {
			coord := t.commitCountCoords[i]
			if coord == nil {
				continue
			}
			g := &t.bindings[i]
			if err == nil {
				if g.docCountInvalidate {
					coord.liveDocCount.endMutationInvalidate()
				} else {
					coord.liveDocCount.endMutation(g.docCountDelta)
				}
			} else if result.Assigned || result.LogicalInstalled || result.Uncertain || backenddb.CommitPublicationAccepted(err) || errors.Is(err, ErrCommitAmbiguous) {
				coord.liveDocCount.endMutationInvalidate()
			} else {
				coord.liveDocCount.endMutationNoop()
			}
		}
	}
	t.releaseAfterCommit()
	if journal != nil && journal.requested {
		journal.completion = result.Journal
	}
	if expired != nil {
		// Exact identity also excludes a lower-layer cleanup error joined to
		// the sentinel. Consumed alone only transfers descriptor ownership.
		*expired = apply == nil && !typedGroup && err == backenddb.ErrTxnTooOld &&
			!result.Assigned && result.AssignedLSN == 0 && !result.Uncertain &&
			!result.LogicalInstalled && !result.WALCompleted && !result.WALStable &&
			!backenddb.CommitPublicationAccepted(err) &&
			!errors.Is(err, ErrCommitAmbiguous)
	}
	if projected != nil && apply == nil && !typedGroup &&
		!result.Assigned && result.AssignedLSN == 0 && !result.Uncertain && !result.LogicalInstalled &&
		!result.WALCompleted && !result.WALStable {
		// The exact type excludes a release failure joined into the refusal.
		*projected, _ = err.(*nativeInsertProjectedRefusal)
	}
	if retry != nil {
		retry.rowConflict = native.ObservePointConflict != 0 && result.OnlyPointConflict && err == backenddb.ErrConcurrentModification &&
			!result.Assigned && result.AssignedLSN == 0 && !result.Uncertain && !result.LogicalInstalled &&
			!result.WALCompleted && !result.WALStable
	}
	if stats != nil {
		stats.Publish = time.Since(publishStarted)
	}
	// The assigned binding borrows these synchronous request intents only.
	// No failed sparse custody may retain them after the input receipt ends.
	plan.participants = nil
	if apply != nil {
		apply.result = result
	}

	st.commitNativePrePublication = apply == nil && err != nil &&
		!result.Assigned && result.AssignedLSN == 0 && !result.Uncertain &&
		!result.LogicalInstalled && !result.WALCompleted && !result.WALStable &&
		!backenddb.CommitPublicationAccepted(err) &&
		!errors.Is(err, ErrCommitAmbiguous)
	if apply == nil && err != nil && (result.Assigned || result.LogicalInstalled) {
		err = commitAmbiguousError("native command publication completion", err)
	}
	if !result.Consumed {
		cleanupErr := cancelPrivateNativePublication(native)
		if cleanupErr != nil {
			clearNativeCommitRetry(expired, retry, projected)
			st.commitNativePrePublication = false
		}
		err = joinErrors(err, cleanupErr)
	}
	if pooledCompositeWALBuf != nil && err == nil && !result.Uncertain {
		t.compositeWALPayloadBuf = pooledCompositeWALBuf[:0]
	}
	if err == nil && !result.Uncertain && intent != nil && intent.TrustedPayloadReplaced() {
		if wb := plan.waveRebasedCount.Load(); wb > 0 {
			t.committedWaveRebasedCount.Store(wb)
		}
	}
	// Sealed intents remain retained in st.sealedIntent past CommitNative and
	// are released in finishCommitNativePlanSealed strictly after
	// ReleaseNativeSealedReceipt(). Release unsealed pooled intents only here,
	// after CommitNative and all post-commit uses have completed.
	if pooledIntent && !sealed {
		intent.Release()
	}
	native, intent, plan, payload, effects = nil, nil, nil, nil, nil
	return err
}

func clearNativeCommitRetry(expired *bool, retry *nativeBSONSetRetry, projected **nativeInsertProjectedRefusal) {
	if expired != nil {
		*expired = false
	}
	if retry != nil {
		retry.rowConflict = false
	}
	if projected != nil {
		*projected = nil
	}
}
func releaseNativeConditionalCore(core backenddb.NativeConditionalTxn) error {
	if core == nil {
		return nil
	}
	if releaser, ok := core.(interface{ ReleaseNativeConditionalTxn() error }); ok {
		return releaser.ReleaseNativeConditionalTxn()
	}
	return core.Close()
}

func (t *NativeJSONTxn) admitStageBinding0(n uint64) error {
	return t.admitStage(&t.bindings[0], n)
}

func (t *NativeJSONTxn) stageAdmitFunc(g *nativeJSONTxnBinding) func(uint64) error {
	if len(t.bindings) > 0 && g == &t.bindings[0] {
		if t.admitStage0 == nil {
			t.admitStage0 = t.admitStageBinding0
		}
		return t.admitStage0
	}
	return func(bytes uint64) error { return t.admitStage(g, bytes) }
}

func (t *NativeJSONTxn) prepareValidationBinding0(doc []byte) error {
	return t.prepareValidation(&t.bindings[0], doc)
}

func (t *NativeJSONTxn) prepareValidationFunc(g *nativeJSONTxnBinding) func([]byte) error {
	if len(t.bindings) > 0 && g == &t.bindings[0] {
		if t.prepareValidation0 == nil {
			t.prepareValidation0 = t.prepareValidationBinding0
		}
		return t.prepareValidation0
	}
	return func(doc []byte) error { return t.prepareValidation(g, doc) }
}

func (t *NativeJSONTxn) Close() error {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	err, stages, lease := t.closeLocked()
	t.mu.Unlock()
	for i := range stages {
		if stages[i] != nil {
			st := stages[i]
			stages[i] = nil
			st.Close()
		}
	}
	if lease != nil {
		lease.Close()
	}
	if lease == &t.txnLeaseVal {
		t.txnLeaseVal = memtable.COWExternalLease{}
	}
	if len(stages) > 0 {
		clear(t.stageLeaseVals[:])
	}
	t = nil
	return err
}

// releasePooled closes t (if still open) and returns a pooled transaction (and
// any 2..4-collection backing) to its pool. Only internal owners that created t
// via beginPooled or beginPreparedPooled and hold no remaining references may
// call this.
func (t *NativeJSONTxn) releasePooled() error {
	if t == nil {
		return nil
	}
	err := t.Close()
	t.mu.Lock()
	if !t.pooled {
		t.mu.Unlock()
		return err
	}
	t.pooled = false
	count := t.count
	multi := t.multiBacking
	t.multiBacking = nil
	admit0 := t.admitStage0
	prepVal0 := t.prepareValidation0
	admitCommit := t.admitCommitFn
	beforeDurableWait := t.beforeDurableWaitFn
	buf := t.updatePayloadBuf
	compositeBuf := t.compositeWALPayloadBuf
	if cap(compositeBuf) > nativeJSONTxnCompositeWALMaxCap {
		compositeBuf = nil
	} else if compositeBuf != nil {
		if nativeByteChunkStrongPool.put(compositeBuf[:0]) {
			compositeBuf = nil
		} else {
			compositeBuf = compositeBuf[:0]
		}
	}
	t.committedWaveRebasedCount.Store(0)
	smallDocChunks := t.smallDocChunks
	if smallDocChunks.totalBytes > nativeJSONTxnSmallDocSlabMaxCap || len(smallDocChunks.chunks) > nativePooledByteChunksMaxCount {
		smallDocChunks = nativePooledByteChunks{}
	}
	templateScratch := t.templateScratch
	templateArenas := t.templateArenas
	if templateArenas.totalBytes > nativeJSONTxnTemplateArenaMaxCap || len(templateArenas.chunks) > nativePooledByteChunksMaxCount {
		templateArenas = nativePooledByteChunks{}
	}
	depKeyChunks := t.depKeyChunks
	if depKeyChunks.totalBytes > nativeJSONTxnDepKeyChunkSlabMaxCap || len(depKeyChunks.chunks) > nativePooledByteChunksMaxCount {
		depKeyChunks = nativePooledByteChunks{}
	}
	// t.Close() (closeLocked) has already cleared every used prefix of these
	// pooled slices; enforce only the per-buffer retention cap here without re-clearing [:cap].
	deps := t.pooledDeps
	if cap(deps) > nativeJSONTxnDepsPoolMaxCap {
		deps = nil
	} else {
		deps = deps[:0]
	}
	muts := t.batchMutations
	if cap(muts) > nativeJSONTxnBatchMutPoolMaxCap {
		muts = nil
	} else {
		muts = muts[:0]
	}
	effs := t.batchEffects
	if cap(effs) > nativeJSONTxnBatchEffPoolMaxCap {
		effs = nil
	} else {
		effs = effs[:0]
	}
	rows := t.batchRows
	if cap(rows) > nativeJSONTxnBatchRowsPoolMaxCap {
		rows = nil
	} else {
		rows = rows[:0]
	}
	changed := t.batchChanged
	if cap(changed) > nativeJSONTxnBatchChangedPoolMaxCap {
		changed = nil
	} else {
		changed = changed[:0]
	}
	t.mu.Unlock()
	// Return cleared pure-data batch/dependency slices (>= minCap) and eligible
	// pointer-free byte chunks to the bounded GC-surviving strong pools. Detach
	// every accepted buffer so *t (in nativeJSONTxnPool) and the strong pools
	// never alias the same backing array; rejected buffers remain on *t for
	// sync.Pool overflow handling. Do not rescan or clear untouched tail capacity.
	if deps != nil && nativeJSONTxnDepsStrongPool.put(deps) {
		deps = nil
	}
	if rows != nil && nativeJSONTxnBatchRowsStrongPool.put(rows) {
		rows = nil
	}
	if changed != nil && nativeJSONTxnBatchChangedStrongPool.put(changed) {
		changed = nil
	}
	if muts != nil && nativeJSONTxnBatchMutStrongPool.put(muts) {
		muts = nil
	}
	if effs != nil && nativeJSONTxnBatchEffStrongPool.put(effs) {
		effs = nil
	}
	smallDocChunks.releaseToStrongPool(&nativeByteChunkStrongPool)
	depKeyChunks.releaseToStrongPool(&nativeByteChunkStrongPool)
	templateArenas.releaseToStrongPool(&nativeByteChunkStrongPool)
	if templateScratch != nil && templateScratch.templatePrepared != nil && templatePreparedStrongPool.put(templateScratch.templatePrepared) {
		templateScratch.templatePrepared = nil
	}
	if multi != nil {
		clear(multi.bindings)
		clear(multi.stageLeases)
		clear(multi.members[:cap(multi.members)])
		multi.members = multi.members[:0]
		clear(multi.changes)
		if count >= 2 && count <= nativeJSONMultiPoolMaxCount {
			nativeJSONMultiBackingPools[count-2].Put(multi)
		}
	}
	*t = NativeJSONTxn{
		admitStage0:            admit0,
		prepareValidation0:     prepVal0,
		admitCommitFn:          admitCommit,
		beforeDurableWaitFn:    beforeDurableWait,
		updatePayloadBuf:       buf,
		compositeWALPayloadBuf: compositeBuf,
		smallDocChunks:         smallDocChunks,
		templateScratch:        templateScratch,
		templateArenas:         templateArenas,
		depKeyChunks:           depKeyChunks,
		pooledDeps:             deps,
		batchMutations:         muts,
		batchEffects:           effs,
		batchRows:              rows,
		batchChanged:           changed,
	}
	nativeJSONTxnPool.Put(t)
	return err
}

// allocDepKeyChunk returns a byte slice of exact length and capacity n from
// the transaction's bounded depKeyChunks pool (total retained <= 512 KiB).
// Chunks never alias across calls within the same transaction, never allocate
// speculative uncharged overflow capacity, and are reused only after
// releaseStageBuffersBeforeDurableWait / closeLocked (once CommitNative has
// copied all keys into the COW B-tree and transaction history).
func (t *NativeJSONTxn) allocDepKeyChunk(n int) []byte {
	return t.depKeyChunks.alloc(t.pooled, n, nativeJSONTxnDepKeyChunkSlabMaxCap)
}

// allocSmallDocChunk returns a byte slice of exact length and capacity n from
// the transaction's bounded smallDocChunks pool (total retained <= 512 KiB).
// Chunks never alias across statements or chunks within one transaction and
// match the caller's admitted COWAllocationCharge(n) 1:1.
func (t *NativeJSONTxn) allocSmallDocChunk(n int) []byte {
	return t.smallDocChunks.alloc(t.pooled, n, nativeJSONTxnSmallDocSlabMaxCap)
}

func (t *NativeJSONTxn) clearAndPromoteDepKeyChunkSlabLocked() {
	t.depKeyChunks.reset(t.pooled)
	t.depKeySlab = nil
}

func (t *NativeJSONTxn) clearAndPromoteSmallDocSlabLocked() {
	t.smallDocChunks.reset(t.pooled)
}

func (t *NativeJSONTxn) recordTemplateArenaPromotion(slot int, arena []byte) {
	if !t.pooled || slot < 0 || cap(arena) == 0 || cap(arena) > nativeJSONTxnTemplateArenaMaxCap {
		return
	}
	t.templateArenaPromos = append(t.templateArenaPromos, nativeTemplateArenaPromo{
		slot:  slot,
		arena: arena[:cap(arena)],
	})
}

func (t *NativeJSONTxn) clearAndPromoteTemplateScratchLocked() {
	if t.pooled && len(t.templateArenaPromos) > 0 {
		for i, promo := range t.templateArenaPromos {
			if promo.slot >= 0 && promo.slot < len(t.templateArenas.chunks) {
				old := t.templateArenas.chunks[promo.slot]
				oldCap := cap(old)
				newCap := cap(promo.arena)
				if newCap > oldCap && t.templateArenas.totalBytes-oldCap+newCap <= nativeJSONTxnTemplateArenaMaxCap {
					t.templateArenas.chunks[promo.slot] = promo.arena
					t.templateArenas.totalBytes = t.templateArenas.totalBytes - oldCap + newCap
					if old != nil {
						_ = nativeByteChunkStrongPool.put(old)
					}
				} else if promo.arena != nil {
					_ = nativeByteChunkStrongPool.put(promo.arena)
				}
			} else if promo.arena != nil {
				_ = nativeByteChunkStrongPool.put(promo.arena)
			}
			t.templateArenaPromos[i] = nativeTemplateArenaPromo{}
		}
		t.templateArenaPromos = t.templateArenaPromos[:0]
	} else if len(t.templateArenaPromos) > 0 {
		clear(t.templateArenaPromos)
		t.templateArenaPromos = nil
	}
	t.templateArenas.reset(t.pooled)
	if sc := t.templateScratch; sc != nil {
		if sc.templatePrepared != nil {
			clear(sc.templatePrepared[:cap(sc.templatePrepared)])
			if t.pooled && templatePreparedStrongPool.put(sc.templatePrepared) {
				sc.templatePrepared = nil
			} else if cap(sc.templatePrepared) > nativeJSONTxnTemplateScratchMaxCap {
				sc.templatePrepared = nil
			} else {
				sc.templatePrepared = sc.templatePrepared[:0]
			}
		}
		if cap(sc.templateHashOffsets) > nativeJSONTxnTemplateScratchMaxCap {
			sc.templateHashOffsets = nil
		} else if sc.templateHashOffsets != nil {
			sc.templateHashOffsets = sc.templateHashOffsets[:0]
		}
		sc.templateConversionArena = nil
	}
	if !t.pooled {
		t.templateScratch = nil
	}
}

func nativeStrongPoolAllocCap(n, minCap, maxCap int) int {
	if n < minCap || n > maxCap || n <= 1 {
		return n
	}
	if n&(n-1) == 0 {
		return n
	}
	shift := bits.Len(uint(n - 1))
	if shift >= bits.UintSize-1 {
		return maxCap
	}
	pow2 := 1 << shift
	if pow2 > maxCap {
		return maxCap
	}
	return pow2
}

func allocPooledBatchSlice[T any](pooled bool, buf *[]T, used *int, overflow *[][]T, strongPool *nativeBatchSliceStrongPool[T], n, maxCap int, zeroReused bool) []T {
	if !pooled || n <= 0 {
		return make([]T, n)
	}
	curUsed := *used
	if curUsed == 0 && n <= maxCap {
		if cap(*buf) < n {
			var next []T
			if n >= nativeJSONTxnBatchStrongMinCap && strongPool != nil {
				next = strongPool.get(n)
			}
			if next == nil {
				allocCap := n
				if strongPool != nil {
					allocCap = nativeStrongPoolAllocCap(n, nativeJSONTxnBatchStrongMinCap, maxCap)
				}
				next = make([]T, n, allocCap)
			} else {
				next = next[:n]
				if zeroReused {
					clear(next)
				}
			}
			old := *buf
			*buf = next
			if old != nil && cap(old) >= nativeJSONTxnBatchStrongMinCap && cap(old) <= maxCap && strongPool != nil {
				_ = strongPool.put(old)
			}
		} else {
			*buf = (*buf)[:n]
			if zeroReused {
				clear(*buf)
			}
		}
		*used = n
		return (*buf)[:n:n]
	}
	if curUsed > 0 && n <= cap(*buf)-curUsed {
		end := curUsed + n
		*buf = (*buf)[:end]
		*used = end
		out := (*buf)[curUsed:end:end]
		if zeroReused {
			clear(out)
		}
		return out
	}
	// Preserve *buf[:curUsed] intact while earlier staged rows still reference it.
	// Size the overflow slice's backing capacity to the cumulative demand when
	// <= maxCap so clearAndPromotePooledBatchSlice can zero every live span and
	// adopt the larger backing for the next transaction without another alloc.
	backingCap := n
	if n <= maxCap {
		total := curUsed
		overflowedCap := total > maxCap
		if !overflowedCap {
			for _, ov := range *overflow {
				if len(ov) > maxCap-total {
					overflowedCap = true
					break
				}
				total += len(ov)
			}
		}
		if !overflowedCap && n <= maxCap-total {
			backingCap = total + n
		}
	}
	var backing []T
	if strongPool != nil && backingCap >= nativeJSONTxnBatchStrongMinCap && backingCap <= maxCap {
		allocCap := nativeStrongPoolAllocCap(backingCap, nativeJSONTxnBatchStrongMinCap, maxCap)
		if got := strongPool.get(allocCap); got != nil {
			backing = got[:n]
			if zeroReused {
				clear(backing)
			}
		} else {
			backing = make([]T, n, allocCap)
		}
	} else {
		backing = make([]T, n, backingCap)
	}
	*overflow = append(*overflow, backing)
	return backing[:n:n]
}

func clearAndPromotePooledBatchSlice[T any](pooled bool, buf *[]T, used *int, overflow *[][]T, maxCap int) {
	clearAndPromotePooledBatchSliceWithPool(pooled, buf, used, overflow, nil, maxCap)
}

func clearAndPromotePooledBatchSliceWithPool[T any](pooled bool, buf *[]T, used *int, overflow *[][]T, strongPool *nativeBatchSliceStrongPool[T], maxCap int) {
	if *used > 0 {
		clear((*buf)[:*used])
		*buf = (*buf)[:0]
		*used = 0
	}
	if len(*overflow) > 0 {
		var promoted []T
		bestCap := cap(*buf)
		for i, ov := range *overflow {
			if pooled && cap(ov) > bestCap && cap(ov) <= maxCap {
				clear(ov)
				if promoted != nil && strongPool != nil && cap(promoted) >= nativeJSONTxnBatchStrongMinCap && cap(promoted) <= maxCap {
					_ = strongPool.put(promoted[:0])
				}
				promoted = ov
				bestCap = cap(ov)
			} else if pooled && strongPool != nil && cap(ov) >= nativeJSONTxnBatchStrongMinCap && cap(ov) <= maxCap {
				clear(ov)
				_ = strongPool.put(ov[:0])
			}
			(*overflow)[i] = nil
		}
		*overflow = nil
		if promoted != nil {
			old := *buf
			*buf = promoted[:0]
			if old != nil && strongPool != nil && cap(old) >= nativeJSONTxnBatchStrongMinCap && cap(old) <= maxCap {
				_ = strongPool.put(old[:0])
			}
		}
	}
}

func (t *NativeJSONTxn) clearAndPromoteBatchBuffersLocked() {
	clearAndPromotePooledBatchSliceWithPool(t.pooled, &t.batchRows, &t.batchRowsUsed, &t.batchRowsOverflow, &nativeJSONTxnBatchRowsStrongPool, nativeJSONTxnBatchRowsPoolMaxCap)
	clearAndPromotePooledBatchSliceWithPool(t.pooled, &t.batchChanged, &t.batchChangedUsed, &t.batchChangedOverflow, &nativeJSONTxnBatchChangedStrongPool, nativeJSONTxnBatchChangedPoolMaxCap)
	clearAndPromotePooledBatchSliceWithPool(t.pooled, &t.batchMutations, &t.batchMutationsUsed, &t.batchMutationsOverflow, &nativeJSONTxnBatchMutStrongPool, nativeJSONTxnBatchMutPoolMaxCap)
	clearAndPromotePooledBatchSliceWithPool(t.pooled, &t.batchEffects, &t.batchEffectsUsed, &t.batchEffectsOverflow, &nativeJSONTxnBatchEffStrongPool, nativeJSONTxnBatchEffPoolMaxCap)
}

func (t *NativeJSONTxn) allocBatchMutations(n int) []memtable.COWMutation {
	return allocPooledBatchSlice(t.pooled, &t.batchMutations, &t.batchMutationsUsed, &t.batchMutationsOverflow, &nativeJSONTxnBatchMutStrongPool, n, nativeJSONTxnBatchMutPoolMaxCap, false)
}

func (t *NativeJSONTxn) allocBatchEffects(n int) []txnhistory.Effect {
	return allocPooledBatchSlice(t.pooled, &t.batchEffects, &t.batchEffectsUsed, &t.batchEffectsOverflow, &nativeJSONTxnBatchEffStrongPool, n, nativeJSONTxnBatchEffPoolMaxCap, false)
}

// allocBatchRows and allocBatchChanged pass zeroReused=false because every
// slice retained on t or stored in their strong pools is already cleared by
// clearAndPromotePooledBatchSliceWithPool on return (and every returned slice
// is 3-index capped so callers cannot write past *used or len(ov)).
func (t *NativeJSONTxn) allocBatchRows(n int) []nativeJSONRow {
	return allocPooledBatchSlice(t.pooled, &t.batchRows, &t.batchRowsUsed, &t.batchRowsOverflow, &nativeJSONTxnBatchRowsStrongPool, n, nativeJSONTxnBatchRowsPoolMaxCap, false)
}

func (t *NativeJSONTxn) allocBatchChanged(n int) []preparedBatchUpdate {
	return allocPooledBatchSlice(t.pooled, &t.batchChanged, &t.batchChangedUsed, &t.batchChangedOverflow, &nativeJSONTxnBatchChangedStrongPool, n, nativeJSONTxnBatchChangedPoolMaxCap, false)
}

func (t *NativeJSONTxn) releaseStageBuffersBeforeDurableWait() {
	// BeforeDurableWait runs synchronously on the publisher goroutine after
	// logical COW installation and durable WAL registration have succeeded and
	// before awaiting fsync. Releasing per-binding staging buffers and their
	// COW leases here prevents overlapping durable group-commit producers from
	// stacking multiple full batch staging charges against MaxInFlightBytes
	// while waiting on the same WAL sync wave.
	t.preparedPub.Effects = nil
	t.preparedPub.Dependencies = nil
	t.clearPooledDepsLocked()
	t.dependencies = nil
	// Clear only the used prefix of each pooled batch buffer (and any overflow
	// slices) before closing stage leases so no slice on t retains byte
	// references into refunded staging buffers during durable wait, without
	// rescanning unused capacity.
	t.clearAndPromoteBatchBuffersLocked()
	hasTyped := false
	for i := range t.bindings {
		g := &t.bindings[i]
		if g.typed != nil {
			hasTyped = true
			continue
		}
		docCountDelta := g.docCountDelta
		docCountInvalidate := g.docCountInvalidate
		validation := g.validationLease
		probeLease := g.probe.detachScratch()
		if probeLease != nil {
			probeLease.Close()
		}
		g.directPlanHandle.release()
		*g = nativeJSONTxnBinding{
			docCountDelta:      docCountDelta,
			docCountInvalidate: docCountInvalidate,
		}
		if validation != nil {
			validation.Close()
		}
		if i < len(t.stageLeases) && t.stageLeases[i] != nil {
			lease := t.stageLeases[i]
			t.stageLeases[i] = nil
			lease.Close()
			if i < len(t.stageLeaseVals) && lease == &t.stageLeaseVals[i] {
				t.stageLeaseVals[i] = memtable.COWExternalLease{}
			}
		}
	}
	if !hasTyped {
		t.clearAndPromoteSmallDocSlabLocked()
		t.clearAndPromoteTemplateScratchLocked()
		t.clearAndPromoteDepKeyChunkSlabLocked()
	}
}

func (t *NativeJSONTxn) closeLocked() (error, []*memtable.COWExternalLease, *memtable.COWExternalLease) {
	var err error
	for i := range t.bindings {
		typed := t.bindings[i].typed
		validation := t.bindings[i].validationLease
		probeLease := t.bindings[i].probe.detachScratch()
		if probeLease != nil {
			probeLease.Close()
		}
		t.bindings[i].directPlanHandle.release()
		// Plans and probes may borrow typed row IDs; detach the complete binding
		// before a cancelled delta's original vector receipt can refund.
		t.bindings[i] = nativeJSONTxnBinding{}
		done := typed.release()
		typed = nil
		done.Complete()
		if validation != nil {
			validation.Close()
		}
	}
	t.bindings = nil
	t.members = nil
	clear(t.singleMember[:])
	t.clearPooledDepsLocked()
	t.dependencies = nil
	clear(t.inlineDeps[:])
	t.clearAndPromoteBatchBuffersLocked()
	t.clearAndPromoteSmallDocSlabLocked()
	t.clearAndPromoteTemplateScratchLocked()
	t.clearAndPromoteDepKeyChunkSlabLocked()
	t.inlinePrefetchIDsUsed = 0
	clear(t.inlineStageIDs[:])
	clear(t.inlineStageDocs[:])
	clear(t.inlineReplaceDocs[:])
	clear(t.inlineReplaceInputs[:])
	t.depKeySlab = nil
	t.preparedPub = backenddb.NativePreparedPublication{}
	t.beforeDurableWait = nil
	t.beforeDurableWaitInstalled = false
	t.commitAfterCommit = nil
	t.commitHooks = nil
	t.commitAfterCommitHooks = nil
	t.swapPlan = nil
	t.waveRebaseEntries = nil
	clear(t.commitCountCoords)
	t.commitCountCoords = nil
	clear(t.commitCountCoordBuf[:])
	t.commitCountAppliedEarly = false
	t.commitReleaseBuffersOnDurableWait = false
	t.beforeLogicalInstall = nil
	t.afterLogicalInstall = nil
	t.logicalInstallFenceKey = 0
	t.acquireLogicalInstallFence = nil
	t.bumpLogicalInstallSeq = nil
	t.releaseLogicalInstallFence = nil
	t.afterCommitNativeFallback = nil
	t.fromMVCCManager = nil
	t.precomputedPayloadCRC = 0
	t.hasPrecomputedPayloadCRC = false
	if cap(t.updatePayloadBuf) > 256<<10 {
		t.updatePayloadBuf = nil
	} else if t.updatePayloadBuf != nil {
		t.updatePayloadBuf = t.updatePayloadBuf[:0]
	}
	if cap(t.compositeWALPayloadBuf) > nativeJSONTxnCompositeWALMaxCap {
		t.compositeWALPayloadBuf = nil
	} else if t.compositeWALPayloadBuf != nil {
		t.compositeWALPayloadBuf = t.compositeWALPayloadBuf[:0]
	}

	if t.custody != nil {
		record := t.custody.ReleaseNativeCustody()
		t.custody = nil
		err = finishPrivateNative(record)
	}
	if t.imported != nil {
		record := t.imported.Release()
		t.imported = nil
		err = joinErrors(err, finishPrivateNative(record))
	}
	if t.core != nil {
		core := t.core
		t.core = nil
		err = joinErrors(err, releaseNativeConditionalCore(core))
	}
	t.db = nil
	stages, lease := t.stageLeases, t.lease
	t.stageLeases = nil
	t.lease = nil
	return err, stages, lease
}

func hasCapacityBarrierEffects(effects []txnhistory.Effect) bool {
	for i := range effects {
		if effects[i].Kind == txnhistory.CapacityBarrierEffect {
			return true
		}
	}
	return false
}

// Optional test hook invoked when validatePreCollapsedWriteEffects completes.
var nativeValidatePreCollapsedWriteEffectsHook func(changed bool, err error)

// validatePreCollapsedWriteEffects validates exact write-effect keys against
// journal when a transaction pre-collapsed >MaxJournalCapacity journal-install
// effects into CapacityBarrierEffect and a concurrent commit advanced the
// logical sequence after start. It allocates nothing and falls back
// conservatively to RangeChangedIn for any namespace not backed by exact point
// mutations (such as full-domain text indexes).
func (t *NativeJSONTxn) validatePreCollapsedWriteEffects(start uint64, journal *txnhistory.History) (changed bool, err error) {
	if hook := nativeValidatePreCollapsedWriteEffectsHook; hook != nil {
		defer func() {
			hook(changed, err)
		}()
	}
	if err := journal.Check(start); err != nil {
		return false, err
	}
	for i := 0; i < t.count; i++ {
		g := &t.bindings[i]
		if len(g.effects) == 0 {
			continue
		}
		if !hasCapacityBarrierEffects(g.effects) {
			changed, err := journal.DependenciesChanged(start, g.effects)
			if err != nil || changed {
				return changed, err
			}
			continue
		}
		for _, e := range g.effects {
			switch e.Kind {
			case txnhistory.PointEffect:
				if journal.PointChangedIn(start, e.Namespace, e.Key) {
					return true, nil
				}
			case txnhistory.RangeEffect:
				if journal.RangeChangedIn(start, e.Namespace, e.Key, e.End) {
					return true, nil
				}
			case txnhistory.BarrierEffect:
				if journal.RangeChangedIn(start, e.Namespace, nil, nil) {
					return true, nil
				}
			case txnhistory.CapacityBarrierEffect:
				changed, matched := validateNativeBindingCapacityBarrier(start, journal, g, e.Namespace)
				if changed {
					return true, nil
				}
				if !matched && journal.RangeChangedIn(start, e.Namespace, nil, nil) {
					return true, nil
				}
			default:
				return false, txnhistory.ErrInvalidEffect
			}
		}
	}
	return false, nil
}

func validateNativeBindingCapacityBarrier(start uint64, journal *txnhistory.History, g *nativeJSONTxnBinding, ns txnhistory.Namespace) (changed, matched bool) {
	if g.plan == nil || ns.Kind != txnhistory.CollectionNamespace || ns.Collection != g.incarnation || ns.Interpretation != 1 {
		return false, false
	}
	if ns.Domain == 1 {
		if len(g.plan.mutations) == 0 {
			return false, false
		}
		for i := range g.plan.mutations {
			if journal.PointChangedIn(start, ns, g.plan.mutations[i].Key) {
				return true, true
			}
		}
		return false, true
	}
	if ns.Domain == 0 {
		return false, false
	}
	for i := range g.plan.additional {
		change := &g.plan.additional[i]
		if change.domain != ns.Domain {
			continue
		}
		matched = true
		for j := range change.entries {
			if journal.PointChangedIn(start, ns, change.entries[j].Key) {
				return true, true
			}
		}
	}
	return false, matched
}
