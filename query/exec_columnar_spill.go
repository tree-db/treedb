package query

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"os"
	"path/filepath"
	"runtime/debug"
	"sync"
	"sync/atomic"
)

const (
	radixDefaultPartitions               = 512
	radixLargeMemPartitions              = 1024
	radixLargeMemThreshold               = int64(4) << 30 // 4 GiB -> scale to 1024 partitions
	radixHighCoreWorkersThreshold        = 64             // >= 64 workers -> cap partition count at radixDefaultPartitions (512) to avoid L3/slab blowup
	radixMinPartitions                   = 8
	radixWorkerBufBytes                  = 8 * 1024  // 8 KiB per-worker per-partition L1 staging buffer (<= 256 parts)
	radixHighPartWorkerBufBytes          = 4 * 1024  // 4 KiB per-worker per-partition staging buffer (>= 512 parts)
	radixMinWorkerBufBytes               = 512       // floor for very tight memory budgets
	radixMemSlabTinyBytes                = 4 * 1024  // 4 KiB initial worker/partition chunk slab
	radixMemSlabSmallBytes               = 8 * 1024  // 8 KiB small partition chunk slab
	radixMemSlabMedBytes                 = 16 * 1024 // 16 KiB medium partition chunk slab
	radixMemSlabBytes                    = 64 * 1024 // 64 KiB steady-state coalesced partition chunk slab
	radixSpillIOBufBytes                 = 64 * 1024 // 64 KiB buffered spill file reader/writer
	radixMaxRecursiveDepth               = 4
	radixMaxZeroCopyWorkerBudgetBytes    = 256 << 20      // 256 MiB base ceiling across all workers when maxMem > 0
	radixUnboundedZeroCopyBudgetBytes    = 128 << 20      // 128 MiB default when maxMem == 0
	radixUnboundedZeroCopyMaxBudgetBytes = int64(2) << 30 // 2 GiB safety ceiling when maxMem == 0
)

var (
	radixPartsPool64   sync.Pool // *[]radixPartition (cap == 64)
	radixPartsPool128  sync.Pool // *[]radixPartition (cap == 128)
	radixPartsPool256  sync.Pool // *[]radixPartition (cap == 256)
	radixPartsPool512  sync.Pool // *[]radixPartition (cap == 512)
	radixPartsPool1024 sync.Pool // *[]radixPartition (cap == 1024)
)

func radixPartsPoolForCap(n int) *sync.Pool {
	switch n {
	case 64:
		return &radixPartsPool64
	case 128:
		return &radixPartsPool128
	case 256:
		return &radixPartsPool256
	case 512:
		return &radixPartsPool512
	case 1024:
		return &radixPartsPool1024
	default:
		return nil
	}
}

func acquireRadixPartitions(numParts int) ([]radixPartition, bool) {
	if pool := radixPartsPoolForCap(numParts); pool != nil {
		if v := pool.Get(); v != nil {
			parts := *v.(*[]radixPartition)
			if len(parts) == numParts && cap(parts) == numParts {
				return parts, true
			}
		}
		return make([]radixPartition, numParts), true
	}
	return make([]radixPartition, numParts), false
}

func releaseRadixPartitions(parts []radixPartition) {
	if len(parts) == 0 {
		return
	}
	pool := radixPartsPoolForCap(cap(parts))
	if pool == nil {
		return
	}
	parts = parts[:cap(parts)]
	// Clear every element cleanly (zeroes all pointer fields, mutexes, atomics,
	// counters, and inline chunk headers) before returning to the pool.
	clear(parts)
	pool.Put(&parts)
}

// radixSpillTestHooks provides optional deterministic test instrumentation
// (only mutated by single-threaded unit tests in exec_columnar_radix_groupby_test.go).
// radixSpillReadBudgetDeniedError distinguishes a spill-read memory reservation
// denial (before opening the spill file) from cancellation, I/O errors, or
// callback errors while still matching errors.Is(err, ErrMemoryLimitExceeded).
type radixSpillReadBudgetDeniedError struct{}

func (radixSpillReadBudgetDeniedError) Error() string { return ErrMemoryLimitExceeded.Error() }
func (radixSpillReadBudgetDeniedError) Unwrap() error { return ErrMemoryLimitExceeded }

var errRadixSpillReadBudgetDenied error = radixSpillReadBudgetDeniedError{}

type radixSpillTestHooks struct {
	forcePartitions          int // if > 0 and power-of-two, override partition count
	forceSampleParts         int // if > 0, override sampled-partition count M for unordered LIMIT
	forceL2SubParts          int // if > 0 and power-of-two, force Phase-2 L2 sub-partition count; if < 0, disable L2 sub-split
	forceDisable             bool
	forceDisableAggDiffPrune bool
	forceDisablePartAggSplit bool
	onSpillDir               func(dir string)
	onComplete               func(stats radixExecTelemetry)
	onCombinedLUTFallback    func()
	onComputedLUTBuild       func()
	onComputedLUTCacheBuild  func(isI8, cached bool)
	onSelectionChunk         func()
	onTopKPruneDiff          func(used bool, pruned int64)
	onPartDictGranule        func(partID uint64, workerID int)
}

type radixExecTelemetry struct {
	partitions      int
	spillCount      int64
	spilledParts    int64
	spilledBytes    int64
	recursiveSplits int64
	l2SubSplits     int64
	earlyStopped    bool
	sampledFastPath bool
	sampledFallback bool
	usedRadix       bool
}

var radixTestHooks atomic.Pointer[radixSpillTestHooks]

const (
	radixSpillChunkPoolShards    = 64
	radixSpillChunkPoolShardMask = radixSpillChunkPoolShards - 1

	// Batch sizes for GC-reclaimable sync.Pool spillover per shard:
	// reduces sync.Pool.Get/Put traffic by 16x-32x while keeping all full
	// batches 100% GC-reclaimable and supporting unbounded hot reuse.
	radixSpillChunkMaxBatchLen = 32
	radixSpillChunk4KBatchLen  = 32
	radixSpillChunk8KBatchLen  = 32
	radixSpillChunk16KBatchLen = 16
	radixSpillChunk64KBatchLen = 8
)

type radixSpillChunkBatch struct {
	n     int
	items [radixSpillChunkMaxBatchLen][]byte
}

var radixSpillChunkBatchStructPool sync.Pool // *radixSpillChunkBatch (empty reusable batch shells)

func acquireRadixSpillChunkBatchShell() *radixSpillChunkBatch {
	if v := radixSpillChunkBatchStructPool.Get(); v != nil {
		b := v.(*radixSpillChunkBatch)
		b.n = 0
		return b
	}
	return &radixSpillChunkBatch{}
}

func releaseRadixSpillChunkBatchShell(b *radixSpillChunkBatch) {
	if b == nil {
		return
	}
	b.n = 0
	radixSpillChunkBatchStructPool.Put(b)
}

func radixMaxFreeChunkBatchBytes(maxSlab int) int64 {
	switch {
	case maxSlab >= radixMemSlabBytes:
		return int64(radixSpillChunk64KBatchLen-1) * radixMemSlabBytes // 448 KiB (max across 4K/8K/16K/64K)
	case maxSlab >= radixMemSlabSmallBytes:
		return int64(radixSpillChunk8KBatchLen-1) * radixMemSlabSmallBytes // 248 KiB (max across 4K/8K/16K)
	case maxSlab >= radixMemSlabTinyBytes:
		return int64(radixSpillChunk4KBatchLen-1) * radixMemSlabTinyBytes // 124 KiB
	default:
		return 0
	}
}

func radixSpillChunkBatchLenForCap(slabCap int) int {
	switch slabCap {
	case radixMemSlabTinyBytes:
		return radixSpillChunk4KBatchLen
	case radixMemSlabSmallBytes:
		return radixSpillChunk8KBatchLen
	case radixMemSlabMedBytes:
		return radixSpillChunk16KBatchLen
	case radixMemSlabBytes:
		return radixSpillChunk64KBatchLen
	default:
		return 0
	}
}

type radixSpillChunkShard struct {
	// state packs (pubGen uint32 << 32) | uint32(approxBatches) into a single
	// atomic word so pool-miss resets are atomic with concurrent publications
	// and CAS decrements never go transiently negative.
	state     atomic.Uint64
	_         [120]byte // isolate hot atomic state on its own 128B cache line
	batchPool sync.Pool // *radixSpillChunkBatch (100% GC-reclaimable; 0 strongly retained global bytes)
	_         [64]byte  // isolate sync.Pool from next shard
}

type radixSpillChunkPool struct {
	slabCap      int
	batchLen     int
	nonEmptyMask atomic.Uint64
	_            [104]byte // isolate nonEmptyMask from shards[0]
	shards       [radixSpillChunkPoolShards]radixSpillChunkShard
}

func (p *radixSpillChunkPool) markNonEmpty(sh uint) {
	bit := uint64(1) << sh
	if p.nonEmptyMask.Load()&bit == 0 {
		p.nonEmptyMask.Or(bit)
	}
}

func (p *radixSpillChunkPool) maybeClearEmpty(sh uint, s *radixSpillChunkShard) {
	if uint32(s.state.Load()) == 0 {
		bit := uint64(1) << sh
		if p.nonEmptyMask.Load()&bit != 0 {
			p.nonEmptyMask.And(^bit)
			// Dekker recheck: if a concurrent producer published a batch before
			// our clear landed, restore the bit so stealers never miss it.
			if uint32(s.state.Load()) > 0 {
				p.nonEmptyMask.Or(bit)
			}
		}
	}
}

func (p *radixSpillChunkPool) publishBatch(sh uint, b *radixSpillChunkBatch) {
	s := &p.shards[sh]
	s.batchPool.Put(b)
	s.state.Add((uint64(1) << 32) | 1)
	p.markNonEmpty(sh)
}

func (p *radixSpillChunkPool) tryPopBatchFromShard(sh uint) *radixSpillChunkBatch {
	s := &p.shards[sh]
	var afterDec uint64
	for {
		cur := s.state.Load()
		if uint32(cur) == 0 {
			p.maybeClearEmpty(sh, s)
			return nil
		}
		next := cur - 1
		if s.state.CompareAndSwap(cur, next) {
			afterDec = next
			break
		}
	}
	v := s.batchPool.Get()
	if v == nil {
		// GC cleared batchPool: atomically zero remaining approx count ONLY if
		// neither pubGen nor approx changed since our decrement (zero ABA window).
		if uint32(afterDec) > 0 {
			s.state.CompareAndSwap(afterDec, afterDec&^uint64(0xffffffff))
		}
		p.maybeClearEmpty(sh, s)
		return nil
	}
	p.maybeClearEmpty(sh, s)
	b := v.(*radixSpillChunkBatch)
	if b.n <= 0 {
		releaseRadixSpillChunkBatchShell(b)
		return nil
	}
	return b
}

func (p *radixSpillChunkPool) getBatch(shardID int) *radixSpillChunkBatch {
	sh := uint(shardID) & radixSpillChunkPoolShardMask
	if b := p.tryPopBatchFromShard(sh); b != nil {
		return b
	}
	// Fast empty path: 1 uncontended atomic load (~1 ns), zero lock and zero
	// 192-P sync.Pool.getSlow() scan when no shard has warm batches.
	mask := p.nonEmptyMask.Load()
	if mask == 0 {
		return nil
	}
	rot := bits.RotateLeft64(mask, -int(sh))
	for tries := 0; tries < 8 && rot != 0; tries++ {
		tz := uint(bits.TrailingZeros64(rot))
		other := (sh + tz) & radixSpillChunkPoolShardMask
		rot &^= uint64(1) << tz
		if other == sh {
			continue
		}
		if b := p.tryPopBatchFromShard(other); b != nil {
			return b
		}
	}
	return nil
}

func (p *radixSpillChunkPool) get(shardID int) []byte {
	b := p.getBatch(shardID)
	if b == nil {
		return make([]byte, 0, p.slabCap)
	}
	b.n--
	ch := b.items[b.n]
	b.items[b.n] = nil
	if b.n > 0 {
		p.publishBatch(uint(shardID)&radixSpillChunkPoolShardMask, b)
	} else {
		releaseRadixSpillChunkBatchShell(b)
	}
	return ch[:0:p.slabCap]
}

func (p *radixSpillChunkPool) put(ch []byte, shardID int) {
	sh := uint(shardID) & radixSpillChunkPoolShardMask
	b := acquireRadixSpillChunkBatchShell()
	b.items[0] = ch[:0:p.slabCap]
	b.n = 1
	p.publishBatch(sh, b)
}

func (p *radixSpillChunkPool) putBatchStruct(b *radixSpillChunkBatch, shardID int) {
	if b == nil {
		return
	}
	if b.n <= 0 {
		releaseRadixSpillChunkBatchShell(b)
		return
	}
	p.publishBatch(uint(shardID)&radixSpillChunkPoolShardMask, b)
}

func (p *radixSpillChunkPool) putBatch(chunks [][]byte, shardID int) {
	sh := uint(shardID) & radixSpillChunkPoolShardMask
	batchLen := p.batchLen
	// Assemble full batches AND final remainder lock-free and publish straight
	// to GC-reclaimable sync.Pool (zero mutexes, zero strongly retained tails).
	var cur *radixSpillChunkBatch
	for _, ch := range chunks {
		if cap(ch) != p.slabCap {
			continue
		}
		if cur == nil {
			cur = acquireRadixSpillChunkBatchShell()
		}
		cur.items[cur.n] = ch[:0:p.slabCap]
		cur.n++
		if cur.n >= batchLen {
			p.publishBatch(sh, cur)
			cur = nil
		}
	}
	if cur != nil {
		if cur.n > 0 {
			p.publishBatch(sh, cur)
		} else {
			releaseRadixSpillChunkBatchShell(cur)
		}
	}
}

var (
	radixSpillChunk4KPool  = radixSpillChunkPool{slabCap: radixMemSlabTinyBytes, batchLen: radixSpillChunk4KBatchLen}
	radixSpillChunk8KPool  = radixSpillChunkPool{slabCap: radixMemSlabSmallBytes, batchLen: radixSpillChunk8KBatchLen}
	radixSpillChunk16KPool = radixSpillChunkPool{slabCap: radixMemSlabMedBytes, batchLen: radixSpillChunk16KBatchLen}
	radixSpillChunk64KPool = radixSpillChunkPool{slabCap: radixMemSlabBytes, batchLen: radixSpillChunk64KBatchLen}
)

func acquireRadixSpillChunkBatchShard(slabCap, shardID int) *radixSpillChunkBatch {
	switch slabCap {
	case radixMemSlabTinyBytes:
		return radixSpillChunk4KPool.getBatch(shardID)
	case radixMemSlabSmallBytes:
		return radixSpillChunk8KPool.getBatch(shardID)
	case radixMemSlabMedBytes:
		return radixSpillChunk16KPool.getBatch(shardID)
	case radixMemSlabBytes:
		return radixSpillChunk64KPool.getBatch(shardID)
	}
	return nil
}

func releaseRadixSpillChunkBatchShard(slabCap int, b *radixSpillChunkBatch, shardID int) {
	if b == nil {
		return
	}
	switch slabCap {
	case radixMemSlabTinyBytes:
		radixSpillChunk4KPool.putBatchStruct(b, shardID)
	case radixMemSlabSmallBytes:
		radixSpillChunk8KPool.putBatchStruct(b, shardID)
	case radixMemSlabMedBytes:
		radixSpillChunk16KPool.putBatchStruct(b, shardID)
	case radixMemSlabBytes:
		radixSpillChunk64KPool.putBatchStruct(b, shardID)
	default:
		clear(b.items[:b.n])
		releaseRadixSpillChunkBatchShell(b)
	}
}

func acquireRadixSpillChunk(slabCap int) []byte {
	return acquireRadixSpillChunkShard(slabCap, 0)
}

func acquireRadixSpillChunkShard(slabCap, shardID int) []byte {
	switch slabCap {
	case radixMemSlabTinyBytes:
		return radixSpillChunk4KPool.get(shardID)
	case radixMemSlabSmallBytes:
		return radixSpillChunk8KPool.get(shardID)
	case radixMemSlabMedBytes:
		return radixSpillChunk16KPool.get(shardID)
	case radixMemSlabBytes:
		return radixSpillChunk64KPool.get(shardID)
	}
	return make([]byte, 0, slabCap)
}

// releaseRadixSpillChunk returns a standalone owned chunk (allocated via
// acquireRadixSpillChunk or make([]byte, ...), never a sub-slice of a larger
// slab) back to the matching size-class pool.
func releaseRadixSpillChunk(ch []byte) {
	releaseRadixSpillChunkShard(ch, 0)
}

func releaseRadixSpillChunkShard(ch []byte, shardID int) {
	switch cap(ch) {
	case radixMemSlabTinyBytes:
		radixSpillChunk4KPool.put(ch, shardID)
	case radixMemSlabSmallBytes:
		radixSpillChunk8KPool.put(ch, shardID)
	case radixMemSlabMedBytes:
		radixSpillChunk16KPool.put(ch, shardID)
	case radixMemSlabBytes:
		radixSpillChunk64KPool.put(ch, shardID)
	}
}

func releaseRadixSpillChunks(chunks [][]byte) {
	releaseRadixSpillChunksShard(chunks, 0)
}

func releaseRadixSpillChunksShard(chunks [][]byte, shardID int) {
	n := len(chunks)
	if n == 0 {
		return
	}
	if n == 1 {
		releaseRadixSpillChunkShard(chunks[0], shardID)
		chunks[0] = nil
		return
	}
	var mask uint8
	for _, ch := range chunks {
		switch cap(ch) {
		case radixMemSlabTinyBytes:
			mask |= 1
		case radixMemSlabSmallBytes:
			mask |= 2
		case radixMemSlabMedBytes:
			mask |= 4
		case radixMemSlabBytes:
			mask |= 8
		}
	}
	if mask&1 != 0 {
		radixSpillChunk4KPool.putBatch(chunks, shardID)
	}
	if mask&2 != 0 {
		radixSpillChunk8KPool.putBatch(chunks, shardID)
	}
	if mask&4 != 0 {
		radixSpillChunk16KPool.putBatch(chunks, shardID)
	}
	if mask&8 != 0 {
		radixSpillChunk64KPool.putBatch(chunks, shardID)
	}
	clear(chunks)
}

type radixPartition struct {
	mu             sync.Mutex
	chunks         [][]byte
	chunksInline   [4][]byte
	memBytes       int64
	memBytesAtomic atomic.Int64
	totalBytes     int64
	rowCount       int64

	spilled            bool
	spillPath          string
	spillFile          *os.File
	spillBuf           *bufio.Writer
	spillBufBytes      int64
	diskBytes          int64
	maxSpillChunkBytes int64
	_                  [32]byte // pad to 256 bytes (4x 64-byte cache lines) to avoid false sharing across adjacent partition mutexes
}

const radixPhase1FastBudgetMinCap = 32 << 20 // 32 MiB minimum effective cap to enable lock-free headroom fast path

type radixPhase1CreditSlot struct {
	credit atomic.Int64
	_      [120]byte // 128B cache-line padded: zero false sharing across workers
}

// radixSpillStore manages P hash-disjoint partitions of packed binary tuples
// with bounded in-memory buffering and automatic disk spilling under os.TempDir().
//
// In-memory chunks and on-disk spill files share the exact same tuple encoding:
// each spilled chunk is framed on disk as [uint32 LE byteLen][chunkBytes...].
type radixSpillStore struct {
	numParts            int
	parts               []radixPartition
	partsPooled         bool
	maxMemBytes         int64
	spillTrigger        int64
	spillWriterBufBytes int
	spillReaderBufBytes int
	phase1Cap           int64
	phase1ExtraMem      *atomic.Int64
	phase1StrictMode    atomic.Bool
	phase1Credits       []radixPhase1CreditSlot

	_            [64]byte // isolate hot liveMemBytes atomic from read-mostly fields & phase1BudgetMu
	liveMemBytes atomic.Int64
	_            [56]byte

	phase1BudgetMu   sync.Mutex
	phase1BudgetCond *sync.Cond
	phase1BudgetGen  uint64
	phase1ScratchMem atomic.Int64
	spillMu          sync.Mutex
	spillDir         string
	parentDir        string

	spillCount   atomic.Int64
	spilledParts atomic.Int64
	spilledBytes atomic.Int64
	closed       atomic.Bool

	// Cross-worker shared adaptive pre-aggregation observability:
	// tracks low-hit / near-unique windows vs good compression windows across
	// all Phase-1 workers so 16 workers do not each independently burn 3–4
	// futile pre-agg probes & flushes on globally unique key streams (Q32).
	preAggNearUnique  atomic.Int32
	preAggLowHit      atomic.Int32
	preAggGoodWindows atomic.Int32
	readBudget        *radixPhase2Collector
	sharedLiveBudget  *radixPhase2Collector
	onLiveDrop        func(freed int64)
	preAggDisabled    atomic.Bool
}

func (s *radixSpillStore) chargeSharedLive(bytes int64) bool {
	if bytes <= 0 || s.sharedLiveBudget == nil || s.sharedLiveBudget.maxMem <= 0 {
		return true
	}
	return s.sharedLiveBudget.tryReserveActiveMem(bytes)
}

func (s *radixSpillStore) refundSharedLive(bytes int64) {
	if bytes <= 0 || s.sharedLiveBudget == nil || s.sharedLiveBudget.maxMem <= 0 {
		return
	}
	s.sharedLiveBudget.releaseActiveMem(bytes)
	s.sharedLiveBudget.broadcastMemReleased()
}

func (s *radixSpillStore) isPreAggDisabled() bool {
	return s != nil && s.preAggDisabled.Load()
}

func (s *radixSpillStore) recordPreAggWindow(nearUnique, lowHit bool) {
	if s == nil {
		return
	}
	if !nearUnique && !lowHit {
		s.preAggGoodWindows.Add(1)
		return
	}
	lh := s.preAggLowHit.Add(1)
	var nu int32
	if nearUnique {
		nu = s.preAggNearUnique.Add(1)
	}
	if s.preAggGoodWindows.Load() == 0 && (nu >= 3 || lh >= 4) {
		s.preAggDisabled.Store(true)
	}
}

func chooseRadixPartitionLayout(workers int, maxMem int64) (numParts int, workerBufBytes int) {
	if workers < 1 {
		workers = 1
	}
	p1Workers := phase1ScatterWorkers(workers)
	numParts = radixDefaultPartitions
	// On high-core hosts (>= 64 workers), keep radixDefaultPartitions (512)
	// rather than doubling to 1024 so p1Workers*numParts stays bounded (512 still
	// gives 2.67 partitions/core across 192 cores while cutting scatter streams
	// and Phase-2 fan-in in half and preserving larger zero-copy slabs).
	if maxMem >= radixLargeMemThreshold && workers < radixHighCoreWorkersThreshold {
		numParts = radixLargeMemPartitions
	}

	if hooks := radixTestHooks.Load(); hooks != nil && hooks.forcePartitions > 0 {
		p := hooks.forcePartitions
		if p&(p-1) == 0 && p >= 2 && p <= 1024 {
			numParts = p
		}
	}

	workerBufBytes = radixWorkerBufBytes
	if numParts >= 512 {
		workerBufBytes = radixHighPartWorkerBufBytes
	}

	if maxMem > 0 {
		// Keep total per-worker Phase-1 staging buffers <= maxMem/4 so tight budgets
		// leave ample room for partition buffering and Phase 2 hash tables.
		stageBudget := maxMem / 4
		if stageBudget < int64(radixMinPartitions*radixMinWorkerBufBytes) {
			numParts = radixMinPartitions
			workerBufBytes = radixMinWorkerBufBytes
			return numParts, workerBufBytes
		}
		for numParts > radixMinPartitions && int64(p1Workers)*int64(numParts)*int64(workerBufBytes) > stageBudget {
			if workerBufBytes > radixMinWorkerBufBytes*2 {
				workerBufBytes /= 2
			} else {
				numParts /= 2
			}
		}
		for workerBufBytes > radixMinWorkerBufBytes && int64(p1Workers)*int64(numParts)*int64(workerBufBytes) > stageBudget {
			workerBufBytes /= 2
		}
	}
	return numParts, workerBufBytes
}

// chooseRadixZeroCopyMaxSlab returns the maximum per-worker per-partition
// pooled chunk size for zero-copy Phase-1 handoff, or 0 when the memory budget
// is too tight for 4 KiB pooled slabs (falling back to compact staging slabs).
func chooseRadixZeroCopyMaxSlab(workers, activeParts int, maxMem, spillTrigger int64) int {
	return chooseRadixZeroCopyMaxSlabWithReserved(workers, activeParts, maxMem, spillTrigger, 0)
}

// chooseRadixZeroCopyMaxSlabWithReserved is like chooseRadixZeroCopyMaxSlab
// but also excludes pre-reserved Phase-1 budgets (such as pinned dictionary and
// pushed-filter LUT caps already deducted from spillTrigger) from available
// slab headroom so spillTrigger + reservedBytes + slabBudget <= maxMem.
func chooseRadixZeroCopyMaxSlabWithReserved(workers, activeParts int, maxMem, spillTrigger, reservedBytes int64) int {
	goMemLimit := int64(math.MaxInt64)
	if maxMem <= 0 {
		goMemLimit = debug.SetMemoryLimit(-1)
	}
	return chooseRadixZeroCopyMaxSlabWithInputs(workers, activeParts, maxMem, spillTrigger, reservedBytes, goMemLimit)
}

// chooseRadixZeroCopyMaxSlabWithInputs computes the zero-copy slab ceiling from
// explicit inputs (with goMemLimit matching runtime/debug.SetMemoryLimit(-1),
// where math.MaxInt64 or a negative value indicates no finite memory limit).
func chooseRadixZeroCopyMaxSlabWithInputs(workers, activeParts int, maxMem, spillTrigger, reservedBytes, goMemLimit int64) int {
	if workers < 1 {
		workers = 1
	}
	if activeParts < 1 {
		return 0
	}
	w64 := int64(workers)
	p64 := int64(activeParts)
	if p64 > math.MaxInt64/w64 {
		return 0
	}
	slots := w64 * p64
	minTinyBudget := int64(math.MaxInt64)
	if slots <= math.MaxInt64/radixMemSlabTinyBytes {
		minTinyBudget = slots * radixMemSlabTinyBytes
	}

	var budget int64
	if maxMem > 0 {
		budget = maxMem / 4
		capBytes := int64(radixMaxZeroCopyWorkerBudgetBytes)
		if minTinyBudget > capBytes {
			capBytes = minTinyBudget
		}
		if budget > capBytes {
			budget = capBytes
		}
		headroom := maxMem
		if spillTrigger > 0 {
			if spillTrigger >= headroom {
				return 0
			}
			headroom -= spillTrigger
		}
		if reservedBytes > 0 {
			if reservedBytes >= headroom {
				return 0
			}
			headroom -= reservedBytes
		}
		if budget > headroom {
			budget = headroom
		}
	} else {
		budget = radixUnboundedZeroCopyBudgetBytes
		if minTinyBudget > budget {
			budget = minTinyBudget
		}
		if budget > radixUnboundedZeroCopyMaxBudgetBytes {
			budget = radixUnboundedZeroCopyMaxBudgetBytes
		}
		if goMemLimit >= 0 && goMemLimit < math.MaxInt64 {
			if memCap := goMemLimit / 4; budget > memCap {
				budget = memCap
			}
		}
	}
	maxPerSlot := budget / slots
	if spillTrigger > 0 {
		if p64 > math.MaxInt64/2 {
			return 0
		}
		perPartCap := spillTrigger / (p64 * 2)
		if maxPerSlot > perPartCap {
			maxPerSlot = perPartCap
		}
	}
	switch {
	case maxPerSlot >= radixMemSlabBytes:
		return radixMemSlabBytes
	case maxPerSlot >= radixMemSlabMedBytes:
		return radixMemSlabMedBytes
	case maxPerSlot >= radixMemSlabSmallBytes:
		return radixMemSlabSmallBytes
	case maxPerSlot >= radixMemSlabTinyBytes:
		return radixMemSlabTinyBytes
	default:
		return 0
	}
}

func newRadixSpillStore(numParts int, maxMemBytes int64, parentDir string) *radixSpillStore {
	if numParts < 2 {
		numParts = radixMinPartitions
	}
	var trigger int64
	writerBuf := radixSpillIOBufBytes
	readerBuf := radixSpillIOBufBytes
	if maxMemBytes > 0 {
		trigger = maxMemBytes / 2
		if maxMemBytes >= 1<<30 {
			// On large budgets (>= 1 GiB), worker staging is capped at
			// radixMaxZeroCopyWorkerBudgetBytes (256 MiB) and 512/1024 partitions
			// keep Phase-2 tables compact, so reserving half of maxMem (e.g. 2 GiB
			// out of 4 GiB) triggers premature disk spilling on multi-GB tuple sets.
			// Reserve at least max(maxMemBytes/4, 2*radixMaxZeroCopyWorkerBudgetBytes)
			// so high-cardinality spilling starts by 75% full, leaving headroom for
			// worker staging, Phase-2 tables, and Go GC overshoot before hitting
			// ErrMemoryLimitExceeded or OOM.
			headroom := maxMemBytes / 4
			if minHeadroom := int64(2) * radixMaxZeroCopyWorkerBudgetBytes; headroom < minHeadroom {
				headroom = minHeadroom
			}
			if largeTrigger := maxMemBytes - headroom; largeTrigger > trigger {
				trigger = largeTrigger
			}
		}
		if trigger < 16*1024 {
			trigger = 16 * 1024
		}
		// Bound total spill-writer buffer RAM across all numParts partitions to
		// <= maxMemBytes/4 so spilling stays strictly inside the memory budget.
		perPartWriter := int(maxMemBytes / int64(numParts*4))
		if perPartWriter < writerBuf {
			writerBuf = perPartWriter
		}
		if writerBuf < 1024 {
			writerBuf = 0 // direct unbuffered writes for ultra-tight budgets
		}
		if rCap := int(maxMemBytes / 8); rCap < readerBuf {
			readerBuf = max(rCap, 4096)
		}
	}
	parts, partsPooled := acquireRadixPartitions(numParts)
	return &radixSpillStore{
		numParts:            numParts,
		parts:               parts,
		partsPooled:         partsPooled,
		maxMemBytes:         maxMemBytes,
		spillTrigger:        trigger,
		spillWriterBufBytes: writerBuf,
		spillReaderBufBytes: readerBuf,
		parentDir:           parentDir,
	}
}

func (s *radixSpillStore) ensureSpillDirLocked() (string, error) {
	if s.spillDir != "" {
		return s.spillDir, nil
	}
	var dir string
	var err error
	if s.parentDir != "" {
		dir, err = os.MkdirTemp(s.parentDir, "sub-*")
	} else {
		dir, err = os.MkdirTemp("", "treedb-radix-spill-*")
	}
	if err != nil {
		return "", fmt.Errorf("query: create radix spill dir: %w", err)
	}
	s.spillDir = dir
	if hooks := radixTestHooks.Load(); hooks != nil && hooks.onSpillDir != nil {
		hooks.onSpillDir(dir)
	}
	return dir, nil
}

// writeFramedChunkLocked writes one length-prefixed chunk to p.spillBuf (or
// directly to p.spillFile when writer buffering is disabled under tiny budgets).
// Caller must hold p.mu and ensure p.spillFile != nil.
func writeFramedChunkLocked(p *radixPartition, data []byte) error {
	if len(data) == 0 {
		return nil
	}
	if uint64(len(data)) > math.MaxUint32 {
		return ErrMemoryLimitExceeded
	}
	var hdr [4]byte
	binary.LittleEndian.PutUint32(hdr[:], uint32(len(data)))
	if int64(len(data)) > p.maxSpillChunkBytes {
		p.maxSpillChunkBytes = int64(len(data))
	}
	if p.spillBuf != nil {
		if _, err := p.spillBuf.Write(hdr[:]); err != nil {
			return err
		}
		if _, err := p.spillBuf.Write(data); err != nil {
			return err
		}
		return nil
	}
	if _, err := p.spillFile.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := p.spillFile.Write(data); err != nil {
		return err
	}
	return nil
}

func writeFramedHeaderPayloadLocked(p *radixPartition, recHdr, payload []byte) error {
	total := uint64(len(recHdr)) + uint64(len(payload))
	if total == 0 {
		return nil
	}
	if total > math.MaxUint32 {
		return ErrMemoryLimitExceeded
	}
	var frameHdr [4]byte
	binary.LittleEndian.PutUint32(frameHdr[:], uint32(total))
	if int64(total) > p.maxSpillChunkBytes {
		p.maxSpillChunkBytes = int64(total)
	}
	if p.spillBuf != nil {
		if _, err := p.spillBuf.Write(frameHdr[:]); err != nil {
			return err
		}
		if len(recHdr) > 0 {
			if _, err := p.spillBuf.Write(recHdr); err != nil {
				return err
			}
		}
		if len(payload) > 0 {
			if _, err := p.spillBuf.Write(payload); err != nil {
				return err
			}
		}
		return nil
	}
	if _, err := p.spillFile.Write(frameHdr[:]); err != nil {
		return err
	}
	if len(recHdr) > 0 {
		if _, err := p.spillFile.Write(recHdr); err != nil {
			return err
		}
	}
	if len(payload) > 0 {
		if _, err := p.spillFile.Write(payload); err != nil {
			return err
		}
	}
	return nil
}

// AppendFramedRecordDirect writes a single record composed of recHdr+payload
// directly to the partition's spill file (spilling any in-memory chunks first)
// without allocating a second copy of the record on the heap.
func (s *radixSpillStore) AppendFramedRecordDirect(partIdx int, recHdr, payload []byte, rows int64) error {
	n := int64(len(recHdr)) + int64(len(payload))
	if n == 0 || rows <= 0 {
		return nil
	}
	if s.closed.Load() {
		return errors.New("query: radix spill store closed")
	}
	p := &s.parts[partIdx]
	p.mu.Lock()
	if !p.spilled {
		p.mu.Unlock()
		s.spillMu.Lock()
		dir, err := s.ensureSpillDirLocked()
		if err != nil {
			s.spillMu.Unlock()
			return err
		}
		if err := s.spillPartitionLocked(partIdx, dir, 0); err != nil {
			s.spillMu.Unlock()
			return err
		}
		s.spillMu.Unlock()
		p.mu.Lock()
		// spillPartitionLocked returns early without opening a file when the
		// partition had no prior in-memory chunks; create the spill file now.
		if !p.spilled {
			path := filepath.Join(dir, fmt.Sprintf("part_%04d.bin", partIdx))
			f, err := os.Create(path)
			if err != nil {
				p.mu.Unlock()
				return fmt.Errorf("query: create spill partition file: %w", err)
			}
			p.spillPath = path
			p.spillFile = f
			if s.spillWriterBufBytes > 0 && s.chargeSharedLive(int64(s.spillWriterBufBytes)) {
				p.spillBuf = bufio.NewWriterSize(f, s.spillWriterBufBytes)
				p.spillBufBytes = int64(s.spillWriterBufBytes)
				s.liveMemBytes.Add(p.spillBufBytes)
			}
			p.spilled = true
			s.spilledParts.Add(1)
		}
	}
	p.rowCount += rows
	p.totalBytes += n
	err := writeFramedHeaderPayloadLocked(p, recHdr, payload)
	if err == nil {
		p.diskBytes += n
		s.spilledBytes.Add(n)
		s.spillCount.Add(1)
	}
	p.mu.Unlock()
	return err
}

func (p *radixPartition) appendChunkLocked(chunk []byte) {
	if p.chunks == nil {
		p.chunks = p.chunksInline[:0]
	}
	wasInline := len(p.chunks) == len(p.chunksInline) && cap(p.chunks) == len(p.chunksInline)
	p.chunks = append(p.chunks, chunk)
	if wasInline {
		// p.chunks just overflowed chunksInline onto a heap-backed slice; clear
		// the stale inline aliases immediately so releasing or spilling p.chunks
		// never leaves the first 4 buffers pinned via p.chunksInline.
		clear(p.chunksInline[:])
	}
}

// AppendChunk appends a chunk of complete packed tuples (rows tuples) into
// partition partIdx. data is never retained after AppendChunk returns so the
// caller may immediately reuse its staging buffer.
func (s *radixSpillStore) setPhase1SharedBudget(extraMem *atomic.Int64, capBytes int64) {
	if s == nil {
		return
	}
	s.phase1BudgetMu.Lock()
	s.phase1ExtraMem = extraMem
	s.phase1Cap = capBytes
	s.phase1StrictMode.Store(false)
	s.phase1BudgetMu.Unlock()
}

func (s *radixSpillStore) effectivePhase1CapLocked() int64 {
	capBytes := s.spillTrigger
	if s.phase1Cap > 0 && (capBytes <= 0 || s.phase1Cap < capBytes) {
		capBytes = s.phase1Cap
	}
	return capBytes
}

func (s *radixSpillStore) readPhase1BudgetGen() uint64 {
	if s == nil {
		return 0
	}
	s.phase1StrictMode.Store(true)
	s.phase1BudgetMu.Lock()
	gen := s.phase1BudgetGen
	s.phase1BudgetMu.Unlock()
	return gen
}

func (s *radixSpillStore) broadcastPhase1Budget() {
	if s == nil {
		return
	}
	s.phase1BudgetMu.Lock()
	s.phase1BudgetGen++
	if s.phase1BudgetCond != nil {
		s.phase1BudgetCond.Broadcast()
	}
	s.phase1BudgetMu.Unlock()
}

func (s *radixSpillStore) releaseExtraMem(delta int64) {
	if s == nil || delta <= 0 || s.phase1ExtraMem == nil {
		return
	}
	s.phase1BudgetMu.Lock()
	s.phase1ExtraMem.Add(-delta)
	s.phase1BudgetGen++
	if s.phase1BudgetCond != nil {
		s.phase1BudgetCond.Broadcast()
	}
	s.phase1BudgetMu.Unlock()
}

func (s *radixSpillStore) tryReserveScratchMem(delta int64) bool {
	if delta <= 0 || s == nil || s.phase1ExtraMem == nil || s.phase1Cap <= 0 {
		return true
	}
	s.phase1BudgetMu.Lock()
	defer s.phase1BudgetMu.Unlock()
	// Publish phase1ExtraMem increment BEFORE reading liveMemBytes so any
	// concurrent lock-free tryReservePhase1MemFast (which publishes
	// liveMemBytes before reading phase1ExtraMem) forms a Dekker pair and
	// cannot mutually overshoot phase1Cap.
	newExtra := s.phase1ExtraMem.Add(delta)
	if s.liveMemBytes.Load()+newExtra > s.phase1Cap {
		s.phase1ExtraMem.Add(-delta)
		s.phase1StrictMode.Store(true)
		return false
	}
	s.phase1ScratchMem.Add(delta)
	return true
}

func (s *radixSpillStore) releaseScratchMem(delta int64) {
	if s == nil || delta <= 0 || s.phase1ExtraMem == nil {
		return
	}
	s.phase1BudgetMu.Lock()
	s.phase1ExtraMem.Add(-delta)
	s.phase1ScratchMem.Add(-delta)
	s.phase1BudgetGen++
	if s.phase1BudgetCond != nil {
		s.phase1BudgetCond.Broadcast()
	}
	s.phase1BudgetMu.Unlock()
}

func (s *radixSpillStore) maybeRestoreSpillWriterBufLocked(p *radixPartition) {
	if p.spillBuf != nil || p.spillFile == nil || s.spillWriterBufBytes <= 0 {
		return
	}
	bufBytes := int64(s.spillWriterBufBytes)
	if !s.tryReservePhase1Mem(bufBytes) {
		return
	}
	if !s.chargeSharedLive(bufBytes) {
		s.liveMemBytes.Add(-bufBytes)
		return
	}
	p.spillBuf = bufio.NewWriterSize(p.spillFile, s.spillWriterBufBytes)
	p.spillBufBytes = bufBytes
}

// tryReservePhase1MemFast attempts a lock-free liveMemBytes reservation when
// the effective Phase-1 cap has ample headroom (>= 32 MiB cap, usage <= 75%,
// and strict mutex mode has not been latched).
//
// Correctness (zero overshoot):
//   - Fast path publishes liveMemBytes.Add(addLive) FIRST, then checks
//     phase1StrictMode and phase1ExtraMem.Load() against capBytes; on any
//     violation it rolls back liveMemBytes.Add(-addLive) and falls back to the
//     exact phase1BudgetMu slow path.
//   - All phase1ExtraMem reservation paths (tryReserveExtraMem and
//     tryReserveScratchMem) publish phase1ExtraMem.Add(delta) BEFORE reading
//     liveMemBytes.Load() and latch phase1StrictMode=true on failure, before
//     any caller (e.g. reserveOversizeBuf) can acquire phase1BudgetMu directly.
//   - All slow-path liveMemBytes increments also publish liveMemBytes.Add
//     before checking capBytes and roll back on failure.
//
// Together these guarantee liveMemBytes + phase1ExtraMem <= capBytes under all
// concurrent interleavings with zero global mutex traffic in the common case.
func (s *radixSpillStore) tryReservePhase1MemFast(addLive int64) (ok bool, live int64, handled bool) {
	if addLive <= 0 || s.phase1StrictMode.Load() {
		return false, 0, false
	}
	capBytes := s.effectivePhase1CapLocked()
	if capBytes <= 0 {
		return true, s.liveMemBytes.Add(addLive), true
	}
	if capBytes < radixPhase1FastBudgetMinCap {
		return false, 0, false
	}
	fastCap := capBytes - (capBytes >> 2) // 75% headroom threshold (leaves >= 8 MiB buffer)
	var extra int64
	if s.phase1ExtraMem != nil {
		extra = s.phase1ExtraMem.Load()
	}
	if s.liveMemBytes.Load()+extra+addLive > fastCap {
		return false, 0, false
	}
	newLive := s.liveMemBytes.Add(addLive)
	if !s.phase1StrictMode.Load() {
		var extraAfter int64
		if s.phase1ExtraMem != nil {
			extraAfter = s.phase1ExtraMem.Load()
		}
		if newLive+extraAfter <= capBytes {
			return true, newLive, true
		}
	}
	s.liveMemBytes.Add(-addLive)
	return false, 0, false
}

func (s *radixSpillStore) tryReservePhase1Mem(delta int64) bool {
	if delta <= 0 {
		return true
	}
	ok, _ := s.tryTransferExtraToPhase1MemLive(0, delta)
	return ok
}

func (s *radixSpillStore) tryTransferExtraToPhase1Mem(releaseExtra, addLive int64) bool {
	ok, _ := s.tryTransferExtraToPhase1MemLive(releaseExtra, addLive)
	return ok
}

func (s *radixSpillStore) tryTransferExtraToPhase1MemLive(releaseExtra, addLive int64) (bool, int64) {
	if releaseExtra <= 0 && addLive > 0 {
		if ok, live, handled := s.tryReservePhase1MemFast(addLive); handled {
			return ok, live
		}
	}
	s.phase1BudgetMu.Lock()
	defer s.phase1BudgetMu.Unlock()
	capBytes := s.effectivePhase1CapLocked()
	if capBytes <= 0 {
		var live int64
		if addLive > 0 {
			live = s.liveMemBytes.Add(addLive)
		} else {
			live = s.liveMemBytes.Load()
		}
		if releaseExtra > 0 && s.phase1ExtraMem != nil {
			s.phase1ExtraMem.Add(-releaseExtra)
		}
		return true, live
	}
	var live int64
	if addLive > 0 {
		live = s.liveMemBytes.Add(addLive)
	} else {
		live = s.liveMemBytes.Load()
	}
	var extra int64
	if s.phase1ExtraMem != nil {
		extra = s.phase1ExtraMem.Load()
	}
	postExtra := extra - releaseExtra
	if postExtra < 0 {
		postExtra = 0
	}
	if live+postExtra > capBytes {
		if addLive > 0 {
			s.liveMemBytes.Add(-addLive)
		}
		s.phase1StrictMode.Store(true)
		return false, 0
	}
	if releaseExtra > 0 && s.phase1ExtraMem != nil {
		s.phase1ExtraMem.Add(-releaseExtra)
	}
	return true, live
}

func (s *radixSpillStore) tryReserveExtraMem(delta int64) bool {
	if delta <= 0 || s == nil || s.phase1ExtraMem == nil || s.phase1Cap <= 0 {
		return true
	}
	s.phase1BudgetMu.Lock()
	defer s.phase1BudgetMu.Unlock()
	newExtra := s.phase1ExtraMem.Add(delta)
	if s.liveMemBytes.Load()+newExtra > s.phase1Cap {
		s.phase1ExtraMem.Add(-delta)
		s.phase1StrictMode.Store(true)
		return false
	}
	return true
}

func (s *radixSpillStore) AppendChunk(partIdx int, data []byte, rows int64) error {
	if len(data) == 0 || rows <= 0 {
		return nil
	}
	if s.closed.Load() {
		return errors.New("query: radix spill store closed")
	}
	p := &s.parts[partIdx]
	n := int64(len(data))

	p.mu.Lock()
	p.rowCount += rows
	p.totalBytes += n
	if p.spilled {
		s.maybeRestoreSpillWriterBufLocked(p)
		err := writeFramedChunkLocked(p, data)
		if err == nil {
			p.diskBytes += n
			s.spilledBytes.Add(n)
			s.spillCount.Add(1)
		}
		p.mu.Unlock()
		return err
	}

	// Coalesce small worker flushes into bounded slabs to keep slice metadata
	// overhead tiny and maximize Phase 2 sequential throughput while accounting
	// for full backing-array capacity in liveMemBytes.
	var addedMem int64
	appended := false
	if len(p.chunks) > 0 {
		last := p.chunks[len(p.chunks)-1]
		if cap(last)-len(last) >= len(data) {
			p.chunks[len(p.chunks)-1] = append(last, data...)
			appended = true
		}
	}
	if !appended {
		// Progressive slab sizing (4 KiB -> 8 KiB -> 16 KiB -> 64 KiB) avoids
		// over-allocating sparse slabs on small/medium queries with 512/1024
		// partitions while preserving 64 KiB coalescing for large partitions.
		var slabCap int
		switch len(p.chunks) {
		case 0:
			slabCap = radixMemSlabTinyBytes
		case 1:
			slabCap = radixMemSlabSmallBytes
		case 2:
			slabCap = radixMemSlabMedBytes
		default:
			slabCap = radixMemSlabBytes
		}
		if s.spillTrigger > 0 {
			perPartCap := s.spillTrigger / int64(s.numParts*2)
			if perPartCap < 4096 {
				perPartCap = 4096
			}
			if int64(slabCap) > perPartCap {
				slabCap = int(perPartCap)
			}
			// Never allocate a slab larger than spillTrigger when the incoming
			// chunk itself fits within spillTrigger.
			if int64(slabCap) > s.spillTrigger {
				slabCap = int(s.spillTrigger)
			}
		}
		if len(data) > slabCap {
			slabCap = len(data)
		}
		// Atomically reserve slab capacity against the shared Phase-1 budget
		// (live spill chunks + oversize worker staging) and optional shared
		// live-chunk collector budget BEFORE allocating a new in-memory slab:
		// evict existing partitions first, and if the new slab still cannot
		// fit, spill directly to disk with zero new slab allocation.
		reservedSlab := false
		if s.spillTrigger > 0 || s.phase1Cap > 0 {
			reservedSlab = s.tryReservePhase1Mem(int64(slabCap))
			if !reservedSlab {
				capBytes := s.spillTrigger
				if s.phase1Cap > 0 && (capBytes <= 0 || s.phase1Cap < capBytes) {
					capBytes = s.phase1Cap
				}
				var extra int64
				if s.phase1ExtraMem != nil {
					extra = s.phase1ExtraMem.Load()
				}
				// If the incoming slab cannot fit under capBytes alongside
				// staging memory that remains charged until AppendChunk returns,
				// spill directly without evicting unrelated resident partitions.
				if extra+int64(slabCap) > capBytes {
					p.mu.Unlock()
					return s.spillAndWriteDirect(partIdx, data)
				}
				p.mu.Unlock()
				target := capBytes - extra - int64(slabCap)
				if s.spillTrigger > 0 && s.liveMemBytes.Load()+int64(slabCap) > s.spillTrigger {
					if lowTarget := s.spillEvictTarget() - int64(slabCap); lowTarget < target {
						target = lowTarget
					}
				}
				if target < 0 {
					target = 0
				}
				if err := s.evictToTarget(target); err != nil {
					return err
				}
				p.mu.Lock()
				if p.spilled {
					err := writeFramedChunkLocked(p, data)
					if err == nil {
						p.diskBytes += n
						s.spilledBytes.Add(n)
						s.spillCount.Add(1)
					}
					p.mu.Unlock()
					return err
				}
				if len(p.chunks) > 0 {
					last := p.chunks[len(p.chunks)-1]
					if cap(last)-len(last) >= len(data) {
						p.chunks[len(p.chunks)-1] = append(last, data...)
						p.mu.Unlock()
						return nil
					}
				}
				reservedSlab = s.tryReservePhase1Mem(int64(slabCap))
				if !reservedSlab {
					p.mu.Unlock()
					return s.spillAndWriteDirect(partIdx, data)
				}
			}
		}
		if !s.chargeSharedLive(int64(slabCap)) {
			if reservedSlab {
				s.liveMemBytes.Add(-int64(slabCap))
			}
			p.mu.Unlock()
			return s.spillAndWriteDirect(partIdx, data)
		}
		chunk := acquireRadixSpillChunkShard(slabCap, partIdx)[:len(data)]
		if int64(cap(chunk)) > int64(slabCap) && s.sharedLiveBudget != nil && s.sharedLiveBudget.maxMem > 0 {
			extra := int64(cap(chunk)) - int64(slabCap)
			if !s.chargeSharedLive(extra) {
				releaseRadixSpillChunkShard(chunk, partIdx)
				chunk = make([]byte, len(data), slabCap)
			}
		}
		copy(chunk, data)
		p.appendChunkLocked(chunk)
		chunkCap := int64(cap(chunk))
		if reservedSlab {
			if diff := chunkCap - int64(slabCap); diff != 0 {
				s.liveMemBytes.Add(diff)
			}
		} else {
			addedMem = chunkCap
		}
		p.memBytes += chunkCap
		p.memBytesAtomic.Store(p.memBytes)
	}
	live := s.liveMemBytes.Add(addedMem)
	p.mu.Unlock()

	if s.spillTrigger > 0 && live > s.spillTrigger {
		if err := s.evictToTarget(s.spillEvictTarget()); err != nil {
			return err
		}
	}
	return nil
}

// AppendOwnedChunk transfers ownership of a standalone pooled/heap chunk
// containing rows complete packed tuples directly into partition partIdx with
// zero runtime.memmove on the in-memory path.
//
// Ownership contract: regardless of whether AppendOwnedChunk returns nil or an
// error, the caller surrenders ownership of chunk and must never read, write,
// or release it afterward. chunk must be a standalone slice starting at index 0
// of its backing array (e.g. from acquireRadixSpillChunk or make([]byte, ...)),
// never a sub-slice of a larger staging slab.
func (s *radixSpillStore) AppendOwnedChunk(partIdx int, chunk []byte, rows int64) error {
	return s.AppendOwnedChunkTransfer(partIdx, chunk, rows, 0)
}

// initPhase1Credits pre-allocates cache-line-padded reclaimable credit slots
// for up to numWorkers Phase-1 workers so idle/finished worker credits can be
// reclaimed synchronously under eviction or oversized-record admission pressure.
func (s *radixSpillStore) initPhase1Credits(numWorkers int) {
	if s == nil || numWorkers <= 0 {
		return
	}
	s.phase1Credits = make([]radixPhase1CreditSlot, numWorkers)
}

func (s *radixSpillStore) phase1CreditSlot(workerID int) *radixPhase1CreditSlot {
	if s == nil || workerID < 0 || workerID >= len(s.phase1Credits) {
		return nil
	}
	return &s.phase1Credits[workerID]
}

// releasePhase1MemCreditSlot refunds any unused pre-reserved credit from slot
// back to liveMemBytes and wakes Phase-1 budget waiters.
func (s *radixSpillStore) releasePhase1MemCreditSlot(slot *radixPhase1CreditSlot) int64 {
	if s == nil || slot == nil {
		return 0
	}
	rem := slot.credit.Swap(0)
	if rem <= 0 {
		return 0
	}
	s.liveMemBytes.Add(-rem)
	if s.phase1Cap > 0 {
		s.broadcastPhase1Budget()
	}
	return rem
}

// reclaimPhase1Credits latches phase1StrictMode and reclaims all unused
// pre-reserved worker credits back to liveMemBytes. Dekker ordering between
// (phase1StrictMode.Store(true) -> slot.credit.Swap(0)) here and
// (slot.credit.Add(rem) -> phase1StrictMode.Load()) in refill guarantees no
// idle credit can survive reclaim under oversized-record or eviction pressure.
func (s *radixSpillStore) reclaimPhase1Credits() int64 {
	if s == nil || len(s.phase1Credits) == 0 {
		return 0
	}
	s.phase1StrictMode.Store(true)
	var total int64
	for i := range s.phase1Credits {
		if r := s.phase1Credits[i].credit.Swap(0); r > 0 {
			total += r
		}
	}
	if total > 0 {
		s.liveMemBytes.Add(-total)
		if s.phase1Cap > 0 {
			s.broadcastPhase1Budget()
		}
	}
	return total
}

// AppendOwnedChunkTransfer behaves like AppendOwnedChunk while atomically
// transferring releaseExtra bytes from phase1ExtraMem into resident store
// liveMemBytes (or releasing releaseExtra after spilling directly to disk if
// combined resident + extra memory cannot fit within the shared Phase-1 cap).
func (s *radixSpillStore) AppendOwnedChunkTransfer(partIdx int, chunk []byte, rows int64, releaseExtra int64) error {
	return s.AppendOwnedChunkTransferWithCredit(partIdx, chunk, rows, releaseExtra, nil, 0, nil)
}

// AppendOwnedChunkTransferWithCredit behaves like AppendOwnedChunkTransfer while
// optionally consuming/refilling a worker-local reclaimable credit slot
// (creditSlot, refilled in creditQuantum batches via tryReservePhase1MemFast) so
// high-core Phase-1 scatters avoid hammering s.liveMemBytes on every chunk.
// Invariant: every byte in creditSlot.credit is already reserved in s.liveMemBytes
// and synchronously reclaimable via reclaimPhase1Credits().
func (s *radixSpillStore) AppendOwnedChunkTransferWithCredit(
	partIdx int,
	chunk []byte,
	rows int64,
	releaseExtra int64,
	creditSlot *radixPhase1CreditSlot,
	creditQuantum int64,
	pendingLive *int64,
) error {
	releaseExtraIfAny := func() {
		if releaseExtra > 0 {
			s.releaseExtraMem(releaseExtra)
			releaseExtra = 0
		}
	}
	if len(chunk) == 0 || rows <= 0 {
		releaseExtraIfAny()
		releaseRadixSpillChunkShard(chunk, partIdx)
		return nil
	}
	if s.closed.Load() {
		releaseExtraIfAny()
		releaseRadixSpillChunkShard(chunk, partIdx)
		return errors.New("query: radix spill store closed")
	}
	p := &s.parts[partIdx]
	n := int64(len(chunk))

	p.mu.Lock()
	p.rowCount += rows
	p.totalBytes += n
	if p.spilled {
		s.maybeRestoreSpillWriterBufLocked(p)
		err := writeFramedChunkLocked(p, chunk)
		if err == nil {
			p.diskBytes += n
			s.spilledBytes.Add(n)
			s.spillCount.Add(1)
		}
		p.mu.Unlock()
		releaseExtraIfAny()
		releaseRadixSpillChunkShard(chunk, partIdx)
		return err
	}

	// If this is a sparse under-filled chunk (e.g. final tail flush) and the
	// partition's current tail chunk has room, coalesce it and immediately
	// recycle chunk to avoid pinning mostly-empty slabs under 512/1024 parts.
	if len(chunk) < cap(chunk)/2 && len(p.chunks) > 0 {
		last := p.chunks[len(p.chunks)-1]
		if cap(last)-len(last) >= len(chunk) {
			p.chunks[len(p.chunks)-1] = append(last, chunk...)
			p.mu.Unlock()
			releaseExtraIfAny()
			releaseRadixSpillChunkShard(chunk, partIdx)
			return nil
		}
	}

	addedMem := int64(cap(chunk))
	if s.phase1Cap > 0 {
		// Fast worker-local credit path: when releaseExtra == 0 and strict mode
		// is not active, consume from already-reserved creditSlot (unshared 128B
		// cache line!) or refill in a single creditQuantum batch.
		needBroadcastCredit := false
		if releaseExtra <= 0 && creditSlot != nil {
			if !s.phase1StrictMode.Load() {
				for cur := creditSlot.credit.Load(); cur >= addedMem; cur = creditSlot.credit.Load() {
					if creditSlot.credit.CompareAndSwap(cur, cur-addedMem) {
						p.appendChunkLocked(chunk)
						p.memBytes += addedMem
						p.memBytesAtomic.Store(p.memBytes)
						p.mu.Unlock()
						return nil
					}
				}
				if creditQuantum >= addedMem {
					curCredit := creditSlot.credit.Load()
					needRefill := creditQuantum - curCredit
					if needRefill < addedMem {
						needRefill = addedMem
					}
					if ok, live, handled := s.tryReservePhase1MemFast(needRefill); handled && ok {
						if s.spillTrigger <= 0 || live <= s.spillTrigger {
							rem := needRefill - addedMem
							if rem > 0 {
								creditSlot.credit.Add(rem)
								// Dekker recheck against concurrent reclaimPhase1Credits():
								// if strict mode latched before or after Add(rem),
								// immediately refund our slot so zero idle credit survives.
								if s.phase1StrictMode.Load() {
									if r := creditSlot.credit.Swap(0); r > 0 {
										s.liveMemBytes.Add(-r)
										needBroadcastCredit = true
									}
								}
							}
							p.appendChunkLocked(chunk)
							p.memBytes += addedMem
							p.memBytesAtomic.Store(p.memBytes)
							p.mu.Unlock()
							if needBroadcastCredit {
								s.broadcastPhase1Budget()
							}
							return nil
						}
						// Crossed spillTrigger on refill: keep only addedMem
						// charged for this chunk and refund remaining credit
						// immediately before evicting.
						refund := creditSlot.credit.Swap(0) + (needRefill - addedMem)
						if refund > 0 {
							live = s.liveMemBytes.Add(-refund)
							needBroadcastCredit = true
						}
						p.appendChunkLocked(chunk)
						p.memBytes += addedMem
						p.memBytesAtomic.Store(p.memBytes)
						p.mu.Unlock()
						if needBroadcastCredit {
							s.broadcastPhase1Budget()
						}
						if s.spillTrigger > 0 && live > s.spillTrigger {
							if err := s.evictToTarget(s.spillEvictTarget()); err != nil {
								return err
							}
						}
						return nil
					}
				}
			}
			// Approaching cap or strict mode latched: refund any leftover worker
			// credit before falling through to exact admission / eviction.
			if rem := creditSlot.credit.Swap(0); rem > 0 {
				s.liveMemBytes.Add(-rem)
				needBroadcastCredit = true
			}
		} else if creditSlot != nil {
			if rem := creditSlot.credit.Swap(0); rem > 0 {
				s.liveMemBytes.Add(-rem)
				needBroadcastCredit = true
			}
		}

		reserved, live := s.tryTransferExtraToPhase1MemLive(releaseExtra, addedMem)
		if !reserved {
			capBytes := s.effectivePhase1CapLocked()
			var extra int64
			if s.phase1ExtraMem != nil {
				extra = s.phase1ExtraMem.Load()
			}
			postExtra := extra - releaseExtra
			if postExtra < 0 {
				postExtra = 0
			}
			if postExtra+addedMem > capBytes {
				p.mu.Unlock()
				if needBroadcastCredit {
					s.broadcastPhase1Budget()
				}
				err := s.spillAndWriteDirect(partIdx, chunk)
				releaseExtraIfAny()
				releaseRadixSpillChunkShard(chunk, partIdx)
				return err
			}
			p.mu.Unlock()
			if needBroadcastCredit {
				s.broadcastPhase1Budget()
				needBroadcastCredit = false
			}
			target := capBytes - postExtra - addedMem
			if s.spillTrigger > 0 && s.liveMemBytes.Load()+addedMem > s.spillTrigger {
				if lowTarget := s.spillEvictTarget() - addedMem; lowTarget < target {
					target = lowTarget
				}
			}
			if target < 0 {
				target = 0
			}
			if err := s.evictToTarget(target); err != nil {
				releaseExtraIfAny()
				releaseRadixSpillChunkShard(chunk, partIdx)
				return err
			}
			p.mu.Lock()
			if p.spilled {
				s.maybeRestoreSpillWriterBufLocked(p)
				err := writeFramedChunkLocked(p, chunk)
				if err == nil {
					p.diskBytes += n
					s.spilledBytes.Add(n)
					s.spillCount.Add(1)
				}
				p.mu.Unlock()
				releaseExtraIfAny()
				releaseRadixSpillChunkShard(chunk, partIdx)
				return err
			}
			if len(chunk) < cap(chunk)/2 && len(p.chunks) > 0 {
				last := p.chunks[len(p.chunks)-1]
				if cap(last)-len(last) >= len(chunk) {
					p.chunks[len(p.chunks)-1] = append(last, chunk...)
					p.mu.Unlock()
					releaseExtraIfAny()
					releaseRadixSpillChunkShard(chunk, partIdx)
					return nil
				}
			}
			reserved, live = s.tryTransferExtraToPhase1MemLive(releaseExtra, addedMem)
			if !reserved {
				p.mu.Unlock()
				err := s.spillAndWriteDirect(partIdx, chunk)
				releaseExtraIfAny()
				releaseRadixSpillChunkShard(chunk, partIdx)
				return err
			}
		}
		hadReleaseExtra := releaseExtra > 0 || needBroadcastCredit
		releaseExtra = 0
		p.appendChunkLocked(chunk)
		p.memBytes += addedMem
		p.memBytesAtomic.Store(p.memBytes)
		p.mu.Unlock()
		if hadReleaseExtra {
			// Notify parked Phase-1 waiters ONLY after the chunk is published
			// and evictable so they cannot miss the newly evictable bytes.
			s.broadcastPhase1Budget()
		}
		if s.spillTrigger > 0 && live > s.spillTrigger {
			if err := s.evictToTarget(s.spillEvictTarget()); err != nil {
				return err
			}
		}
		return nil
	}

	// Zero-copy ownership handoff: store chunk directly in p.chunks and charge
	// its full backing-array capacity to liveMemBytes (batched for unbounded
	// stores when pendingLive + creditQuantum are provided).
	p.appendChunkLocked(chunk)
	p.memBytes += addedMem
	p.memBytesAtomic.Store(p.memBytes)
	if s.spillTrigger <= 0 && pendingLive != nil && creditQuantum > 0 {
		p.mu.Unlock()
		*pendingLive += addedMem
		if *pendingLive >= creditQuantum {
			s.liveMemBytes.Add(*pendingLive)
			*pendingLive = 0
		}
		releaseExtraIfAny()
		return nil
	}
	live := s.liveMemBytes.Add(addedMem)
	p.mu.Unlock()
	releaseExtraIfAny()

	if s.spillTrigger > 0 && live > s.spillTrigger {
		if err := s.evictToTarget(s.spillEvictTarget()); err != nil {
			return err
		}
	}
	return nil
}

func (s *radixSpillStore) spillEvictTarget() int64 {
	if s.spillTrigger >= 512<<20 {
		return s.spillTrigger * 7 / 8
	}
	return s.spillTrigger * 3 / 4
}

// evictToTarget spills the largest in-memory partitions to disk until
// liveMemBytes <= targetBytes (or no in-memory chunks remain).
func (s *radixSpillStore) evictToTarget(targetBytes int64) error {
	s.spillMu.Lock()
	defer s.spillMu.Unlock()

	// Reclaim idle pre-reserved peer worker credits BEFORE spilling any
	// resident partition to disk so a credit-only trigger crossing never
	// causes unnecessary disk I/O.
	if s.phase1Cap > 0 && s.liveMemBytes.Load() > targetBytes && len(s.phase1Credits) > 0 {
		s.reclaimPhase1Credits()
		if s.liveMemBytes.Load() <= targetBytes {
			return nil
		}
	}

	for s.liveMemBytes.Load() > targetBytes {
		bestIdx := -1
		var bestBytes int64
		for i := range s.parts {
			if mb := s.parts[i].memBytesAtomic.Load(); mb > bestBytes {
				bestBytes = mb
				bestIdx = i
			}
		}
		if bestIdx < 0 || bestBytes == 0 {
			// Reclaim any idle pre-reserved worker credits first (free RAM,
			// no disk I/O) before flushing open spill-writer buffers.
			reclaimedAny := false
			if s.reclaimPhase1Credits() > 0 {
				if s.liveMemBytes.Load() <= targetBytes {
					return nil
				}
				reclaimedAny = true
			}
			// No in-memory partition chunks remain, but liveMemBytes may still
			// hold open spill-writer bufio buffers. Flush and drop writer
			// buffers (keeping spillFile open for unbuffered appends) until
			// liveMemBytes <= targetBytes or no writer buffers remain.
			for i := range s.parts {
				if s.liveMemBytes.Load() <= targetBytes {
					return nil
				}
				p := &s.parts[i]
				p.mu.Lock()
				if p.spillBuf != nil {
					err := p.spillBuf.Flush()
					freedBuf := p.spillBufBytes
					p.spillBuf = nil
					p.spillBufBytes = 0
					p.mu.Unlock()
					if freedBuf > 0 {
						s.liveMemBytes.Add(-freedBuf)
						s.refundSharedLive(freedBuf)
					}
					if err != nil {
						return fmt.Errorf("query: flush spill partition %d writer buffer: %w", i, err)
					}
					reclaimedAny = true
				} else {
					p.mu.Unlock()
				}
			}
			if !reclaimedAny {
				return nil
			}
			continue
		}
		dir, err := s.ensureSpillDirLocked()
		if err != nil {
			return err
		}
		if err := s.spillPartitionLocked(bestIdx, dir, targetBytes); err != nil {
			return err
		}
	}
	return nil
}

func (s *radixSpillStore) spillAndWriteDirect(partIdx int, data []byte) error {
	s.spillMu.Lock()
	dir, err := s.ensureSpillDirLocked()
	if err != nil {
		s.spillMu.Unlock()
		return err
	}
	p := &s.parts[partIdx]
	p.mu.Lock()
	if !p.spilled {
		path := filepath.Join(dir, fmt.Sprintf("part_%04d.bin", partIdx))
		f, cErr := os.Create(path)
		if cErr != nil {
			p.mu.Unlock()
			s.spillMu.Unlock()
			return fmt.Errorf("query: create spill partition file: %w", cErr)
		}
		p.spillPath = path
		p.spillFile = f
		p.spilled = true
		s.spilledParts.Add(1)
	}
	// Flush and release existing in-memory chunks FIRST so their memory is
	// reclaimed before deciding whether a buffered writer fits in the Phase-1
	// and shared-live budgets. When no headroom fits the writer buffer, write
	// unbuffered directly to p.spillFile from the caller's staging buffer.
	var freed int64
	if len(p.chunks) > 0 {
		var written int64
		for _, ch := range p.chunks {
			if wErr := writeFramedChunkLocked(p, ch); wErr != nil {
				p.mu.Unlock()
				s.spillMu.Unlock()
				return fmt.Errorf("query: write spill partition chunk: %w", wErr)
			}
			written += int64(len(ch))
		}
		freed = p.memBytes
		p.diskBytes += written
		chunks := p.chunks
		p.chunks = nil
		p.memBytes = 0
		p.memBytesAtomic.Store(0)
		releaseRadixSpillChunksShard(chunks, partIdx)
		clear(p.chunksInline[:])
		if freed > 0 {
			s.liveMemBytes.Add(-freed)
			s.refundSharedLive(freed)
		}
		if written > 0 {
			s.spilledBytes.Add(written)
			s.spillCount.Add(1)
		}
	}
	if p.spillBuf == nil && s.spillWriterBufBytes > 0 && s.tryReservePhase1Mem(int64(s.spillWriterBufBytes)) {
		if s.chargeSharedLive(int64(s.spillWriterBufBytes)) {
			p.spillBuf = bufio.NewWriterSize(p.spillFile, s.spillWriterBufBytes)
			p.spillBufBytes = int64(s.spillWriterBufBytes)
		} else {
			s.liveMemBytes.Add(-int64(s.spillWriterBufBytes))
		}
	}
	wErr := writeFramedChunkLocked(p, data)
	if wErr == nil {
		n := int64(len(data))
		p.diskBytes += n
		s.spilledBytes.Add(n)
		s.spillCount.Add(1)
	}
	p.mu.Unlock()
	s.spillMu.Unlock()
	return wErr
}

func (s *radixSpillStore) spillPartitionLocked(partIdx int, dir string, targetBytes int64) error {
	p := &s.parts[partIdx]
	p.mu.Lock()

	if p.memBytes == 0 && len(p.chunks) == 0 {
		p.mu.Unlock()
		return nil
	}
	if !p.spilled {
		path := filepath.Join(dir, fmt.Sprintf("part_%04d.bin", partIdx))
		f, err := os.Create(path)
		if err != nil {
			p.mu.Unlock()
			return fmt.Errorf("query: create spill partition file: %w", err)
		}
		p.spillPath = path
		p.spillFile = f
		p.spilled = true
		s.spilledParts.Add(1)
	}
	var written int64
	for _, ch := range p.chunks {
		if err := writeFramedChunkLocked(p, ch); err != nil {
			p.mu.Unlock()
			return fmt.Errorf("query: write spill partition chunk: %w", err)
		}
		written += int64(len(ch))
	}
	freed := p.memBytes
	p.diskBytes += written
	chunks := p.chunks
	p.chunks = nil
	p.memBytes = 0
	p.memBytesAtomic.Store(0)
	releaseRadixSpillChunksShard(chunks, partIdx)
	clear(p.chunksInline[:])
	if freed > 0 {
		s.liveMemBytes.Add(-freed)
		s.refundSharedLive(freed)
	}
	if p.spillBuf == nil && s.spillWriterBufBytes > 0 &&
		s.liveMemBytes.Load()+int64(s.spillWriterBufBytes) <= targetBytes &&
		s.tryReservePhase1Mem(int64(s.spillWriterBufBytes)) {
		if s.chargeSharedLive(int64(s.spillWriterBufBytes)) {
			p.spillBuf = bufio.NewWriterSize(p.spillFile, s.spillWriterBufBytes)
			p.spillBufBytes = int64(s.spillWriterBufBytes)
		} else {
			s.liveMemBytes.Add(-int64(s.spillWriterBufBytes))
		}
	}
	s.spilledBytes.Add(written)
	s.spillCount.Add(1)
	p.mu.Unlock()
	return nil
}

// SealForRead flushes and closes all open Phase 1 spill writers so Phase 2
// workers can read each spilled partition independently without holding FDs
// open across all P partitions simultaneously.
func (s *radixSpillStore) SealForRead() error {
	s.reclaimPhase1Credits()
	for i := range s.parts {
		p := &s.parts[i]
		p.mu.Lock()
		var freedBuf int64
		if p.spillBuf != nil {
			flushErr := p.spillBuf.Flush()
			p.spillBuf = nil
			if p.spillBufBytes > 0 {
				freedBuf = p.spillBufBytes
				s.liveMemBytes.Add(-p.spillBufBytes)
				p.spillBufBytes = 0
			}
			if flushErr != nil {
				_ = p.spillFile.Close()
				p.spillFile = nil
				p.mu.Unlock()
				if freedBuf > 0 {
					s.refundSharedLive(freedBuf)
				}
				return fmt.Errorf("query: flush spill partition %d: %w", i, flushErr)
			}
		}
		if p.spillFile != nil {
			if err := p.spillFile.Close(); err != nil {
				p.spillFile = nil
				p.mu.Unlock()
				if freedBuf > 0 {
					s.refundSharedLive(freedBuf)
				}
				return fmt.Errorf("query: close spill partition %d: %w", i, err)
			}
			p.spillFile = nil
		}
		p.mu.Unlock()
		if freedBuf > 0 {
			s.refundSharedLive(freedBuf)
		}
	}
	return nil
}

// EnsureMaxLiveBytes spills in-memory partitions (after SealForRead, or before
// Phase 2 begins) if liveMemBytes exceeds targetBytes, ensuring Phase 2 has
// adequate RAM headroom for active hash tables.
func (s *radixSpillStore) EnsureMaxLiveBytes(targetBytes int64) error {
	if targetBytes < 0 {
		targetBytes = 0
	}
	if s.liveMemBytes.Load() <= targetBytes {
		return nil
	}
	if err := s.evictToTarget(targetBytes); err != nil {
		return err
	}
	return s.SealForRead()
}

func (s *radixSpillStore) LiveMemBytes() int64 {
	return s.liveMemBytes.Load()
}

func (s *radixSpillStore) SpillDir() string {
	s.spillMu.Lock()
	defer s.spillMu.Unlock()
	return s.spillDir
}

func (s *radixSpillStore) PartitionRowCount(partIdx int) int64 {
	return s.parts[partIdx].rowCount
}

func (s *radixSpillStore) PartitionTotalBytes(partIdx int) int64 {
	return s.parts[partIdx].totalBytes
}

// PartitionSpillReadMemBytes returns the exact transient memory required by
// ForEachChunk to stream spilled partition partIdx (the bufio reader buffer
// plus the scratch slice needed to hold the largest framed chunk on disk).
// Returns 0 for in-memory partitions.
func (s *radixSpillStore) PartitionSpillReadMemBytes(partIdx int) int64 {
	p := &s.parts[partIdx]
	if !p.spilled {
		return 0
	}
	readerBytes := int64(s.spillReaderBufBytes)
	if readerBytes < 16 {
		readerBytes = 16
	}
	return readerBytes + p.maxSpillChunkBytes
}

// PartitionSpillMinReadMemBytes returns the minimum transient memory required
// by ForEachChunk to stream spilled partition partIdx using an unbuffered
// direct reader (only the scratch slice for the largest framed chunk on disk).
// Returns 0 for in-memory partitions.
func (s *radixSpillStore) PartitionSpillMinReadMemBytes(partIdx int) int64 {
	p := &s.parts[partIdx]
	if !p.spilled {
		return 0
	}
	return p.maxSpillChunkBytes
}

// ForEachChunk streams every packed tuple chunk belonging to partition partIdx
// (from memory or from its sealed spill file) to fn. Because it does not delete
// the partition's backing data, the caller may invoke ForEachChunk a second
// time if recursive sub-partitioning is triggered, and then call
// ReleasePartition(partIdx) once the partition is fully consumed.
func (s *radixSpillStore) ForEachChunk(partIdx int, scratchBuf *[]byte, fn func(chunk []byte) error) error {
	return s.ForEachChunkWithHeld(context.Background(), partIdx, scratchBuf, 0, 0, fn)
}

func (s *radixSpillStore) ForEachChunkWithHeld(ctx context.Context, partIdx int, scratchBuf *[]byte, selfHolders int32, selfHeldBytes int64, fn func(chunk []byte) error) error {
	return s.ForEachChunkWithHeldOpts(ctx, partIdx, scratchBuf, selfHolders, selfHeldBytes, false, fn)
}

func validateRadixSpillFrameLen(rawLen uint32, maxChunkBytes int64) (int, error) {
	if uint64(rawLen) > uint64(math.MaxInt) || int64(rawLen) > maxChunkBytes {
		return 0, fmt.Errorf("query: corrupt spill chunk header length %d (max %d)", rawLen, maxChunkBytes)
	}
	return int(rawLen), nil
}

func (s *radixSpillStore) ForEachChunkWithHeldOpts(ctx context.Context, partIdx int, scratchBuf *[]byte, selfHolders int32, selfHeldBytes int64, forceDirect bool, fn func(chunk []byte) error) error {
	return s.forEachChunkWithHeldOptsInternal(ctx, partIdx, scratchBuf, selfHolders, selfHeldBytes, forceDirect, 0, fn)
}

func (s *radixSpillStore) ForEachChunkWithHeldPreReserved(ctx context.Context, partIdx int, scratchBuf *[]byte, selfHolders int32, selfHeldBytes int64, preReservedReadBytes int64, fn func(chunk []byte) error) error {
	return s.forEachChunkWithHeldOptsInternal(ctx, partIdx, scratchBuf, selfHolders, selfHeldBytes, true, preReservedReadBytes, fn)
}

func (s *radixSpillStore) forEachChunkWithHeldOptsInternal(ctx context.Context, partIdx int, scratchBuf *[]byte, selfHolders int32, selfHeldBytes int64, forceDirect bool, preReservedReadBytes int64, fn func(chunk []byte) error) error {
	p := &s.parts[partIdx]
	if p.rowCount == 0 {
		return nil
	}
	if !p.spilled {
		for _, ch := range p.chunks {
			if len(ch) == 0 {
				continue
			}
			if err := fn(ch); err != nil {
				return err
			}
		}
		return nil
	}

	readerBufBytes := s.spillReaderBufBytes
	if readerBufBytes < 16 {
		readerBufBytes = 16
	}
	if forceDirect || preReservedReadBytes > 0 {
		readerBufBytes = 0
	}
	if s.readBudget != nil && s.readBudget.maxMem > 0 {
		// Drop any previously retained scratch before reserving so concurrent
		// fallback workers and recursive substores never hold uncharged buffers.
		*scratchBuf = nil
		maxFrame := p.maxSpillChunkBytes
		var reservedBytes int64
		if preReservedReadBytes >= maxFrame && (preReservedReadBytes > 0 || maxFrame == 0) && readerBufBytes == 0 {
			// Caller already holds a joint direct-read reservation covering maxFrame.
			defer func() {
				*scratchBuf = nil
			}()
		} else {
			// Try the preferred reader buffer first, then gracefully degrade to
			// smaller buffers and finally an unbuffered direct reader (0 reader
			// bytes) when headroom is tight so tight budgets can still stream
			// spilled partitions without exceeding maxMem.
			candidates := [...]int{readerBufBytes, 4096, 1024, 0}
			if forceDirect {
				candidates = [...]int{0, 0, 0, 0}
			}
			acquired := false
			lastTried := -1
			for i, cand := range candidates {
				if cand > readerBufBytes || cand == lastTried {
					continue
				}
				lastTried = cand
				need := int64(cand) + maxFrame
				var ok bool
				if cand == 0 {
					ok = s.readBudget.acquireActiveMemWait(ctx, need, selfHolders, selfHeldBytes)
				} else if i == 0 && need <= s.readBudget.maxMem-s.readBudget.liveStoreBytes()-s.readBudget.topKMemAtomic.Load()-selfHeldBytes {
					ok = s.readBudget.acquireActiveMemWait(ctx, need, selfHolders, selfHeldBytes)
				} else {
					ok = s.readBudget.tryReserveActiveMemHeld(need)
				}
				if ok {
					readerBufBytes = cand
					reservedBytes = need
					acquired = true
					break
				}
				if ctx != nil && ctx.Err() != nil {
					return ctx.Err()
				}
			}
			if !acquired {
				if ctx != nil && ctx.Err() != nil {
					return ctx.Err()
				}
				return errRadixSpillReadBudgetDenied
			}
			defer func() {
				*scratchBuf = nil
				if reservedBytes > 0 {
					s.readBudget.releaseSpillReadMem(reservedBytes)
				}
			}()
		}
	}

	f, err := os.Open(p.spillPath)
	if err != nil {
		return fmt.Errorf("query: open spill partition %d: %w", partIdx, err)
	}
	defer func() { _ = f.Close() }()

	var r io.Reader = f
	if readerBufBytes > 0 {
		r = bufio.NewReaderSize(f, readerBufBytes)
	}
	var (
		hdr              [4]byte
		readPayloadBytes int64
	)
	for {
		_, err := io.ReadFull(r, hdr[:])
		if errors.Is(err, io.EOF) {
			if readPayloadBytes != p.diskBytes {
				return fmt.Errorf("query: truncated spill partition %d: read %d payload bytes, want %d: %w", partIdx, readPayloadBytes, p.diskBytes, io.ErrUnexpectedEOF)
			}
			return nil
		}
		if err != nil {
			return fmt.Errorf("query: read spill chunk header: %w", err)
		}
		n, err := validateRadixSpillFrameLen(binary.LittleEndian.Uint32(hdr[:]), p.maxSpillChunkBytes)
		if err != nil {
			return err
		}
		if n == 0 {
			continue
		}
		if p.diskBytes-readPayloadBytes < int64(n) {
			return fmt.Errorf("query: corrupt spill partition %d: frame length %d exceeds remaining %d bytes", partIdx, n, p.diskBytes-readPayloadBytes)
		}
		buf := *scratchBuf
		if cap(buf) < n {
			// Drop the previous smaller scratch slice before allocating the
			// replacement so peak scratch memory stays bounded to a single chunk.
			*scratchBuf = nil
			buf = nil
			buf = make([]byte, n)
			*scratchBuf = buf
		} else {
			buf = buf[:n]
			*scratchBuf = buf
		}
		if _, err := io.ReadFull(r, buf); err != nil {
			return fmt.Errorf("query: read spill chunk body: %w", err)
		}
		readPayloadBytes += int64(n)
		if err := fn(buf); err != nil {
			return err
		}
	}
}

// ReleasePartition immediately frees partition partIdx's in-memory chunks (and
// unlinks its spill file, if any) once Phase 2 finishes processing it.
func (s *radixSpillStore) ReleasePartition(partIdx int) {
	p := &s.parts[partIdx]
	p.mu.Lock()
	var freed int64
	if p.memBytes > 0 {
		freed += p.memBytes
		p.memBytes = 0
		p.memBytesAtomic.Store(0)
	}
	chunks := p.chunks
	p.chunks = nil
	if len(chunks) <= len(p.chunksInline) {
		releaseRadixSpillChunksShard(chunks, partIdx)
		chunks = nil
	}
	clear(p.chunksInline[:])
	spillPath := p.spillPath
	p.spillPath = ""
	if p.spillBufBytes > 0 {
		freed += p.spillBufBytes
		p.spillBufBytes = 0
	}
	if p.spillFile != nil {
		_ = p.spillFile.Close()
		p.spillFile = nil
		p.spillBuf = nil
	}
	p.mu.Unlock()
	// Recycle and clear detached chunks BEFORE publishing the lower live-byte
	// count, refunding the shared memory charge, or waking Phase 2 waiters so
	// concurrent workers cannot allocate against the refund while old chunks
	// are still live.
	if len(chunks) > 0 {
		releaseRadixSpillChunksShard(chunks, partIdx)
	}
	if freed > 0 {
		s.liveMemBytes.Add(-freed)
		if s.sharedLiveBudget != nil && s.sharedLiveBudget.maxMem > 0 {
			s.refundSharedLive(freed)
		} else if s.onLiveDrop != nil {
			s.onLiveDrop(freed)
		} else if s.readBudget != nil {
			s.readBudget.broadcastMemReleased()
		}
	}
	if spillPath != "" {
		_ = os.Remove(spillPath)
	}
}

// Close closes any remaining open spill files, releases all in-memory chunks,
// and removes the temporary spill directory. Safe to call multiple times and
// safe on error/cancellation paths.
func (s *radixSpillStore) Close() {
	if s == nil || !s.closed.CompareAndSwap(false, true) {
		return
	}
	var totalFreed int64
	for i := range s.parts {
		p := &s.parts[i]
		p.mu.Lock()
		if p.spillBufBytes > 0 {
			totalFreed += p.spillBufBytes
			s.liveMemBytes.Add(-p.spillBufBytes)
			p.spillBufBytes = 0
		}
		if p.spillFile != nil {
			_ = p.spillFile.Close()
			p.spillFile = nil
			p.spillBuf = nil
		}
		if p.memBytes > 0 {
			totalFreed += p.memBytes
			s.liveMemBytes.Add(-p.memBytes)
			p.memBytes = 0
			p.memBytesAtomic.Store(0)
		}
		chunks := p.chunks
		p.chunks = nil
		if len(chunks) <= len(p.chunksInline) {
			releaseRadixSpillChunksShard(chunks, i)
			chunks = nil
		}
		clear(p.chunksInline[:])
		p.spillPath = ""
		p.mu.Unlock()
		if len(chunks) > 0 {
			releaseRadixSpillChunksShard(chunks, i)
		}
	}
	if totalFreed > 0 {
		if s.sharedLiveBudget != nil && s.sharedLiveBudget.maxMem > 0 {
			s.refundSharedLive(totalFreed)
		} else if s.readBudget != nil {
			s.readBudget.broadcastMemReleased()
		}
	}
	s.spillMu.Lock()
	dir := s.spillDir
	s.spillDir = ""
	s.spillMu.Unlock()
	if dir != "" {
		_ = os.RemoveAll(dir)
	}
	if s.partsPooled && s.parts != nil {
		parts := s.parts
		s.parts = nil
		s.partsPooled = false
		releaseRadixPartitions(parts)
	}
}
