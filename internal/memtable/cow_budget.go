package memtable

import (
	"errors"
	"fmt"
	"math"
	"math/bits"
	"runtime"
	"sync"
	"sync/atomic"
	"treedb.dev/internal/retainedalloc"
	"unsafe"
)

var (
	ErrCOWCapacity = errors.New("immutable memtable capacity exhausted")
	ErrCOWClosed   = errors.New("immutable memtable owner closed")
	ErrCOWPending  = errors.New("immutable memtable preparation already pending")
)

// COWLimits bounds engine-owned allocation charges, not RSS or GC timing.
// All fields must be positive; zero is deliberately not an unlimited setting.
type COWLimits struct {
	MaxViews, MaxGenerations, MaxSources, MaxResources                   int
	MaxGenerationBytes, MaxTotalBytes, MaxRetiredBytes, MaxInFlightBytes uint64
}

func DefaultCOWLimits() COWLimits {
	return COWLimits{MaxViews: 1024, MaxGenerations: 64, MaxSources: 32,
		MaxResources: 256, MaxGenerationBytes: 64 << 20, MaxTotalBytes: 512 << 20,
		MaxRetiredBytes: 512 << 20, MaxInFlightBytes: 64 << 20}
}

func (l COWLimits) Validate() error {
	if l.MaxViews <= 0 || l.MaxGenerations <= 0 || l.MaxSources <= 0 || l.MaxResources <= 0 ||
		l.MaxGenerationBytes == 0 || l.MaxTotalBytes == 0 || l.MaxRetiredBytes == 0 || l.MaxInFlightBytes == 0 {
		return fmt.Errorf("COW limits must all be finite and positive")
	}
	if l.MaxGenerations > 1<<20 || l.MaxSources > l.MaxGenerations || l.MaxViews > 1<<24 || l.MaxResources > 1<<20 ||
		l.MaxGenerationBytes > math.MaxInt64 || l.MaxTotalBytes > math.MaxInt64 || l.MaxRetiredBytes > math.MaxInt64 || l.MaxInFlightBytes > math.MaxInt64 {
		return fmt.Errorf("COW limits exceed supported bounds")
	}
	if l.MaxGenerationBytes > l.MaxTotalBytes || l.MaxGenerationBytes > l.MaxRetiredBytes {
		return fmt.Errorf("COW generation limit exceeds total or retirement capacity")
	}
	return nil
}

type COWStats struct {
	TotalBytes, HistoryBytes, ReservedBytes, RetiredBytes, PeakBytes, ControlBytes, DeferredBytes uint64
	ExternalBytes                                                                                 uint64
	Views, Generations, Sources, ExternalLeases                                                   int
}

const (
	cowIdleReadMaxSlots  = 16
	cowIdleReadMaxBytes  = 512 << 10
	cowIdleBatchMaxSlots = 2
	cowIdleBatchMaxBytes = 8 << 20

	cowFastExtShards             = 64
	cowFastExtShardMask          = cowFastExtShards - 1
	cowFastExtMinBudget          = 1 << 20   // 1 MiB minimum budget to enable sharded fast external leases
	cowFastExtMediumBudget       = 16 << 20  // 16 MiB threshold for medium tier scaling
	cowFastExtLargeBudget        = 64 << 20  // 64 MiB threshold for large tier scaling
	cowFastExtMaxLease           = 32 << 10  // 32 KiB base max single fast-path lease charge (small/medium tiers)
	cowFastExtLargeMaxLease      = 64 << 10  // 64 KiB max single fast-path lease charge on >= 64 MiB budgets
	cowFastExtShardChunk         = 64 << 10  // 64 KiB pre-carved per active shard on < 16 MiB budgets
	cowFastExtMedShardChunk      = 128 << 10 // 128 KiB pre-carved per active shard on [16 MiB, 64 MiB) budgets
	cowFastExtLargeShardChunk    = 256 << 10 // 256 KiB pre-carved per active shard on >= 64 MiB budgets
	cowFastExtMaxCarved          = 4 << 20   // 4 MiB cap across all shards on < 16 MiB budgets
	cowFastExtMaxMedCarved       = 16 << 20  // 16 MiB cap across all shards on [16 MiB, 64 MiB) budgets
	cowFastExtMaxLargeCarved     = 32 << 20  // 32 MiB cap across all shards on >= 64 MiB budgets
	cowFastExtMaxShardCarved     = 1 << 20   // 1 MiB cap per individual carved shard
	cowFastExtMaxFrozenPerBucket = 16        // max live frozen orphan shards per bucket (64*16 = 1024 total, O(1) <=16-hop unlink)
	cowFastAvailBits             = 22
	cowFastAvailMask             = (uint64(1) << cowFastAvailBits) - 1 // up to 4 MiB - 1 per shard (maxShardCarved = 1 MiB)
	cowFastMinShift              = 22
	cowFastMinBits               = 21
	cowFastMinMask               = (uint64(1) << cowFastMinBits) - 1 // up to 2 MiB - 1 per shard (maxShardCarved = 1 MiB)
	cowFastLeasesShift           = 43
	cowFastLeasesMask            = (uint64(1) << 20) - 1 // up to 1,048,575 simultaneous leases per shard
	cowFastShardFrozen           = uint64(1) << 63

	cowLeaseStateOpen     uint32 = 0
	cowLeaseStateClosed   uint32 = 1
	cowLeaseStateLocked   uint32 = 2
	cowLeaseStateResizing uint32 = 3
	cowLeaseStateShift           = 30
	cowLeaseEpochMask     uint32 = (uint32(1) << cowLeaseStateShift) - 1
)

func cowLeaseStateOf(packed uint32) uint32    { return packed >> cowLeaseStateShift }
func cowLeaseEpochOf(packed uint32) uint32    { return packed & cowLeaseEpochMask }
func cowLeasePack(state, epoch uint32) uint32 { return (state << cowLeaseStateShift) | epoch }

func cowFastExtShardMetaCharge() uint64 {
	return cowAllocation(uint64(unsafe.Sizeof(cowFastExtShard{})))
}

type cowFastExtShard struct {
	state        atomic.Uint64    // [63: frozen][62..43: active leases][42..22: minAvail][21..0: available bytes]
	carved       uint64           // guarded by b.mu: total bytes carved into this shard (0 once frozen)
	frozenNext   *cowFastExtShard // guarded by b.mu: intrusive singly-linked list in pool.frozenByBucket[bucket]
	orphans      int              // guarded by b.mu: active leases folded into b.stats on freeze
	epoch        uint32           // immutable after alloc: unique monotonic non-zero epoch ID (1..cowLeaseEpochMask)
	bucket       uint8            // immutable after alloc: owning hash bucket 0..63
	metaReleased bool             // guarded by b.mu: true once shard metadata release has been accounted
	_            [64 - 2*8 - unsafe.Sizeof(uintptr(0)) - unsafe.Sizeof(int(0)) - 4 - 2]byte
}

type cowFastExtPool struct {
	// Line 0: b.mu-guarded pool accounting.
	carved          uint64 // sum of carved bytes across active shards in carvedMask
	carvedMask      uint64 // bit i set iff carvedShards[i] != nil (i in 0..63)
	liveShards      int    // total live *cowFastExtShard objects (active + frozen with orphans > 0)
	extraMetaShards int    // max(0, liveShards - cowFastExtShards) dynamically admitted into ControlBytes
	frozenCount     int    // total frozen shards currently linked in frozenByBucket
	nextEpoch       uint32 // monotonic shard epoch generator (1..cowLeaseEpochMask)
	_               [64 - 2*8 - 3*unsafe.Sizeof(int(0)) - 4]byte
	// Line 1: immutable after newCOWBudget.
	fastChunk      uint64
	maxCarved      uint64
	maxShardCarved uint64
	maxLease       uint64
	_              [32]byte
	// Lines 2..3: lock-free conservative PressureStats seqlock mirrors (written under b.mu).
	psSeq            atomic.Uint64
	psTotalBytes     atomic.Uint64
	psHistoryBytes   atomic.Uint64
	psReservedBytes  atomic.Uint64
	psDeferredBytes  atomic.Uint64
	psExternalBytes  atomic.Uint64
	psFastCarved     atomic.Uint64
	psViews          atomic.Int64
	psGenerations    atomic.Int64
	psSources        atomic.Int64
	psExternalLeases atomic.Int64
	_                [128 - 11*8]byte
	// Lines 4..11: lock-free active bucket -> heap-epoch *cowFastExtShard (nil = uncarved).
	active [cowFastExtShards]atomic.Pointer[cowFastExtShard]
	// Lines 12..19: b.mu-guarded active shard table mirrored by carvedMask.
	carvedShards [cowFastExtShards]*cowFastExtShard
	// Lines 20..27: b.mu-guarded per-bucket intrusive singly-linked lists of frozen shards with orphans > 0.
	frozenByBucket [cowFastExtShards]*cowFastExtShard
	// Line 28: b.mu-guarded per-bucket frozen shard count (strictly <= cowFastExtMaxFrozenPerBucket).
	frozenBucketCount [cowFastExtShards]uint8
}

func (p *cowFastExtPool) hasCarvedLocked() bool {
	return p.carvedMask != 0
}

func (p *cowFastExtPool) setCarvedBucketLocked(bucket uint8, s *cowFastExtShard) {
	p.carvedShards[bucket] = s
	p.carvedMask |= uint64(1) << bucket
}

func (p *cowFastExtPool) clearCarvedBucketLocked(bucket uint8) {
	p.carvedShards[bucket] = nil
	p.carvedMask &^= uint64(1) << bucket
}

func cowFastShardIndex() uint8 {
	var anchor byte
	h := uint64(uintptr(unsafe.Pointer(&anchor)))
	h ^= h >> 13
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	return uint8(h & cowFastExtShardMask)
}

// COWBudget is shared by the fixed shard vector and its frozen generations.
// C2 charges caller-owned cut/vector/backend-lease allocations through an
// external lease before allocation, or ExtraBytes before private preparation.
type COWBudget struct {
	// Immutable pointer isolated from mutable fields by immutable limits and
	// cold idle scratch arrays (zero extra struct size).
	// Always nil when maintenanceChild is true (ReserveMaintenance passes allowFast=false).
	fastExt   *cowFastExtPool
	limits    COWLimits // immutable after NewCOWBudget
	idleRead  [cowIdleReadMaxSlots]cowIdleReadScratch
	idleBatch [cowIdleBatchMaxSlots]cowIdleBatchScratch

	mu               sync.Mutex
	stats            COWStats
	closedAtomic     atomic.Bool
	closed           bool
	idleBatchCount   uint8
	maintenanceChild bool // immutable before publication; ordinary hot path skips partition cleanup
	idleReadCount    uint8
	// Exactly one coarse physical-maintenance partition. Its original parent
	// lease is retained through Close and the last child finalizer.
	maintenance        *COWBudget
	reservation        *COWExternalLease
	maintenanceRefunds uint64
	fastHeadroom       atomic.Uint64
}

func NewCOWBudget(limits COWLimits) (*COWBudget, error) {
	return newCOWBudget(limits, true)
}

func newCOWBudget(limits COWLimits, allowFast bool) (*COWBudget, error) {
	if err := limits.Validate(); err != nil {
		return nil, err
	}
	control := cowAllocation(uint64(unsafe.Sizeof(COWBudget{})))
	var fastExt *cowFastExtPool
	if allowFast && limits.MaxTotalBytes >= cowFastExtMinBudget &&
		limits.MaxInFlightBytes >= cowFastExtMinBudget &&
		limits.MaxRetiredBytes >= cowFastExtMinBudget {
		poolCharge := cowAllocation(uint64(unsafe.Sizeof(cowFastExtPool{})))
		baseShardsCharge := cowFastExtShards * cowFastExtShardMetaCharge()
		if fastCharge, ok := cowAdd(poolCharge, baseShardsCharge); ok {
			if sum, ok := cowAdd(control, fastCharge); ok && sum <= limits.MaxTotalBytes {
				control = sum
				minCap := min(limits.MaxTotalBytes, min(limits.MaxInFlightBytes, limits.MaxRetiredBytes))
				fastChunk := uint64(cowFastExtShardChunk)
				maxLease := uint64(cowFastExtMaxLease)
				maxCarved := min(minCap/4, cowFastExtMaxCarved)
				switch {
				case minCap >= cowFastExtLargeBudget:
					fastChunk = cowFastExtLargeShardChunk
					maxLease = cowFastExtLargeMaxLease
					maxCarved = min(minCap/4, cowFastExtMaxLargeCarved)
				case minCap >= cowFastExtMediumBudget:
					fastChunk = cowFastExtMedShardChunk
					maxLease = cowFastExtMaxLease
					maxCarved = min(minCap/4, cowFastExtMaxMedCarved)
				}
				if maxCarved < fastChunk {
					maxCarved = fastChunk
				}
				maxShardCarved := min(minCap/2, cowFastExtMaxShardCarved)
				if maxShardCarved > maxCarved {
					maxShardCarved = maxCarved
				}
				if maxShardCarved < fastChunk {
					maxShardCarved = fastChunk
				}
				fastExt = &cowFastExtPool{
					fastChunk:      fastChunk,
					maxCarved:      maxCarved,
					maxShardCarved: maxShardCarved,
					maxLease:       maxLease,
				}
			}
		}
	}
	if control > limits.MaxTotalBytes {
		return nil, ErrCOWCapacity
	}
	b := &COWBudget{
		fastExt: fastExt,
		limits:  limits,
		stats:   COWStats{TotalBytes: control, PeakBytes: control, ControlBytes: control},
	}
	b.updateFastHeadroomLocked()
	return b, nil
}

// HasFastHeadroom reports whether the budget currently has at least bytes of
// uncontested headroom across total, in-flight, and retirement limits without
// acquiring b.mu or reclaiming idle scratch. Callers that observe false must
// fall back to the authoritative locked admission path.
func (b *COWBudget) HasFastHeadroom(bytes uint64) bool {
	if b == nil {
		return false
	}
	return b.fastHeadroom.Load() >= bytes
}

func (b *COWBudget) fastCarvedLocked() uint64 {
	if b.fastExt == nil {
		return 0
	}
	return b.fastExt.carved
}

func (b *COWBudget) unallocatedHeadroomLocked() uint64 {
	if b.closed || b.stats.ExternalLeases == int(^uint(0)>>1) {
		return 0
	}
	carved := b.fastCarvedLocked()
	totalUsed, ok := cowAdd(b.stats.TotalBytes, carved)
	if !ok || totalUsed >= b.limits.MaxTotalBytes {
		return 0
	}
	free := b.limits.MaxTotalBytes - totalUsed
	reservedUsed, ok := cowAdd(b.stats.ReservedBytes, carved)
	if !ok || reservedUsed >= b.limits.MaxInFlightBytes {
		return 0
	}
	if rem := b.limits.MaxInFlightBytes - reservedUsed; rem < free {
		free = rem
	}
	retiredUsed, ok := cowAdd(b.stats.HistoryBytes, reservedUsed)
	if ok {
		retiredUsed, ok = cowAdd(retiredUsed, b.stats.DeferredBytes)
	}
	if !ok || retiredUsed >= b.limits.MaxRetiredBytes {
		return 0
	}
	if rem := b.limits.MaxRetiredBytes - retiredUsed; rem < free {
		free = rem
	}
	return free
}

func (b *COWBudget) updateFastStatsLocked() {
	p := b.fastExt
	if p == nil {
		return
	}
	seq := p.psSeq.Load()
	p.psSeq.Store(seq + 1)
	p.psTotalBytes.Store(b.stats.TotalBytes)
	p.psHistoryBytes.Store(b.stats.HistoryBytes)
	p.psReservedBytes.Store(b.stats.ReservedBytes)
	p.psDeferredBytes.Store(b.stats.DeferredBytes)
	p.psExternalBytes.Store(b.stats.ExternalBytes)
	p.psFastCarved.Store(p.carved)
	p.psViews.Store(int64(b.stats.Views))
	p.psGenerations.Store(int64(b.stats.Generations))
	p.psSources.Store(int64(b.stats.Sources))
	p.psExternalLeases.Store(int64(b.stats.ExternalLeases))
	p.psSeq.Store(seq + 2)
}

func (b *COWBudget) updateFastHeadroomLocked() {
	b.fastHeadroom.Store(b.unallocatedHeadroomLocked())
	b.updateFastStatsLocked()
}

// PressureStats returns a lock-free conservative upper bound on budget usage
// suitable for producer pressure pre-checks without acquiring b.mu.
// TotalBytes, ReservedBytes, and ExternalBytes include currently carved
// fast-shard capacity (an exact upper bound on active fast-shard usage);
// HistoryBytes, DeferredBytes, Views, Generations, and Sources are exact at the
// linearized update point. ExternalLeases reflects locked/folded leases only
// (lock-free fast-shard acquires intentionally do not maintain a global atomic
// lease counter to avoid reintroducing a single contended cache line); pressure
// evaluators such as nativeProducerPressureState do not read ExternalLeases.
// Callers that observe pressure should confirm with authoritative Stats() if
// fast-shard slack could cause a false positive.
func (b *COWBudget) PressureStats() COWStats {
	if b == nil {
		return COWStats{}
	}
	p := b.fastExt
	if p == nil {
		return b.Stats()
	}
	for retries := 0; retries < 8; retries++ {
		seq1 := p.psSeq.Load()
		if seq1&1 != 0 {
			runtime.Gosched()
			continue
		}
		carved := p.psFastCarved.Load()
		total := p.psTotalBytes.Load()
		history := p.psHistoryBytes.Load()
		reserved := p.psReservedBytes.Load()
		deferred := p.psDeferredBytes.Load()
		external := p.psExternalBytes.Load()
		views := int(p.psViews.Load())
		gens := int(p.psGenerations.Load())
		sources := int(p.psSources.Load())
		extLeases := int(p.psExternalLeases.Load())
		if p.psSeq.Load() == seq1 {
			return COWStats{
				TotalBytes:     total + carved,
				HistoryBytes:   history,
				ReservedBytes:  reserved + carved,
				DeferredBytes:  deferred,
				ExternalBytes:  external + carved,
				Views:          views,
				Generations:    gens,
				Sources:        sources,
				ExternalLeases: extLeases,
			}
		}
	}
	return b.Stats()
}

func (b *COWBudget) fastUsageLocked() (inUse, sumPeak uint64, leases int) {
	if b.fastExt == nil || !b.fastExt.hasCarvedLocked() {
		return 0, 0, 0
	}
	for mask := b.fastExt.carvedMask; mask != 0; mask &= mask - 1 {
		bucket := uint8(bits.TrailingZeros64(mask))
		s := b.fastExt.carvedShards[bucket]
		st := s.state.Load()
		avail := st & cowFastAvailMask
		minAvail := (st >> cowFastMinShift) & cowFastMinMask
		leases += int((st >> cowFastLeasesShift) & cowFastLeasesMask)
		inUse += s.carved - avail
		if minAvail > avail {
			minAvail = avail
		}
		sumPeak += s.carved - minAvail
	}
	return inUse, sumPeak, leases
}

func (b *COWBudget) fastInUseLocked() uint64 {
	if b.fastExt == nil || !b.fastExt.hasCarvedLocked() {
		return 0
	}
	var inUse uint64
	for mask := b.fastExt.carvedMask; mask != 0; mask &= mask - 1 {
		bucket := uint8(bits.TrailingZeros64(mask))
		s := b.fastExt.carvedShards[bucket]
		inUse += s.carved - (s.state.Load() & cowFastAvailMask)
	}
	return inUse
}

func (b *COWBudget) updatePeakWithFastLocked() {
	total := b.stats.TotalBytes
	if total > b.stats.PeakBytes {
		b.stats.PeakBytes = total
	}
	if b.fastExt == nil || !b.fastExt.hasCarvedLocked() {
		return
	}
	// inUse is bounded above by b.fastExt.carved; skip scanning slots when
	// even full utilization of all carved slots cannot exceed PeakBytes.
	if b.fastExt.carved <= b.stats.PeakBytes-total {
		return
	}
	if combined := total + b.fastInUseLocked(); combined > b.stats.PeakBytes {
		b.stats.PeakBytes = combined
	}
}

func (b *COWBudget) updatePeakWithFastUsageLocked() {
	total := b.stats.TotalBytes
	if total > b.stats.PeakBytes {
		b.stats.PeakBytes = total
	}
	if b.fastExt == nil || !b.fastExt.hasCarvedLocked() {
		return
	}
	// sumPeak is bounded above by b.fastExt.carved; skip scanning slots when
	// even full utilization of all carved slots cannot exceed PeakBytes.
	if b.fastExt.carved <= b.stats.PeakBytes-total {
		return
	}
	inUse, sumPeak, _ := b.fastUsageLocked()
	if peakTotal := total + sumPeak; peakTotal > b.stats.PeakBytes {
		b.stats.PeakBytes = peakTotal
	}
	if combined := total + inUse; combined > b.stats.PeakBytes {
		b.stats.PeakBytes = combined
	}
}

func (b *COWBudget) statsSnapshotLocked() COWStats {
	out := b.stats
	if b.fastExt == nil || b.fastExt.carved == 0 {
		return out
	}
	inUse, sumPeak, leases := b.fastUsageLocked()
	out.TotalBytes += inUse
	out.ReservedBytes += inUse
	out.ExternalBytes += inUse
	out.ExternalLeases += leases
	if peakTotal := b.stats.TotalBytes + sumPeak; peakTotal > out.PeakBytes {
		out.PeakBytes = peakTotal
	}
	if out.TotalBytes > out.PeakBytes {
		out.PeakBytes = out.TotalBytes
	}
	if out.PeakBytes > b.stats.PeakBytes {
		b.stats.PeakBytes = out.PeakBytes
	}
	return out
}

func (b *COWBudget) tryFastAcquireBucket(bucket uint8, charge uint64) (*cowFastExtShard, bool) {
	s := b.fastExt.active[bucket].Load()
	if s == nil {
		return nil, false
	}
	if b.tryFastAcquire(s, charge) {
		return s, true
	}
	return nil, false
}

func (b *COWBudget) tryFastAcquire(s *cowFastExtShard, charge uint64) bool {
	for {
		cur := s.state.Load()
		if cur&cowFastShardFrozen != 0 {
			return false
		}
		avail := cur & cowFastAvailMask
		leases := (cur >> cowFastLeasesShift) & cowFastLeasesMask
		if avail == 0 || charge > avail || leases >= cowFastLeasesMask {
			return false
		}
		minAvail := (cur >> cowFastMinShift) & cowFastMinMask
		newAvail := avail - charge
		if newAvail < minAvail {
			minAvail = newAvail
		}
		next := ((leases + 1) << cowFastLeasesShift) | (minAvail << cowFastMinShift) | newAvail
		if s.state.CompareAndSwap(cur, next) {
			return true
		}
	}
}

func (b *COWBudget) tryFastRelease(s *cowFastExtShard, charge uint64) bool {
	for {
		cur := s.state.Load()
		if cur&cowFastShardFrozen != 0 {
			return false
		}
		avail := cur & cowFastAvailMask
		leases := (cur >> cowFastLeasesShift) & cowFastLeasesMask
		minBits := cur & (cowFastMinMask << cowFastMinShift)
		next := ((leases - 1) << cowFastLeasesShift) | minBits | (avail + charge)
		if s.state.CompareAndSwap(cur, next) {
			return true
		}
	}
}

func (b *COWBudget) tryFastResize(s *cowFastExtShard, oldCharge, target uint64) bool {
	for {
		cur := s.state.Load()
		if cur&cowFastShardFrozen != 0 {
			return false
		}
		avail := cur & cowFastAvailMask
		minAvail := (cur >> cowFastMinShift) & cowFastMinMask
		var newAvail uint64
		if target > oldCharge {
			delta := target - oldCharge
			if delta > avail {
				return false
			}
			newAvail = avail - delta
			if newAvail < minAvail {
				minAvail = newAvail
			}
		} else {
			newAvail = avail + (oldCharge - target)
		}
		next := (cur &^ ((cowFastMinMask << cowFastMinShift) | cowFastAvailMask)) | (minAvail << cowFastMinShift) | newAvail
		if s.state.CompareAndSwap(cur, next) {
			return true
		}
	}
}

func (b *COWBudget) releaseFastShardMetaLocked(s *cowFastExtShard) {
	if b.fastExt == nil || s == nil || s.metaReleased {
		return
	}
	s.metaReleased = true
	b.fastExt.liveShards--
	if b.fastExt.extraMetaShards > 0 {
		b.fastExt.extraMetaShards--
		metaCharge := cowFastExtShardMetaCharge()
		b.debitTotalBytesLocked(metaCharge)
		b.stats.ControlBytes -= metaCharge
	}
}

func (b *COWBudget) carveNewFastShardLocked(bucket uint8, charge uint64) (*cowFastExtShard, bool) {
	if b.fastExt == nil || b.maintenanceChild || b.closed {
		return nil, false
	}
	if b.fastExt.active[bucket].Load() != nil {
		return nil, false
	}
	if b.fastExt.frozenBucketCount[bucket] >= cowFastExtMaxFrozenPerBucket {
		return nil, false
	}
	chunk := b.fastExt.fastChunk
	if chunk < charge || chunk > cowFastMinMask || b.fastExt.carved+chunk > b.fastExt.maxCarved {
		return nil, false
	}
	if b.unallocatedHeadroomLocked() < 4*chunk {
		return nil, false
	}
	if b.stats.ExternalLeases > int(^uint(0)>>1)-int(cowFastLeasesMask) {
		return nil, false
	}
	if b.fastExt.nextEpoch >= cowLeaseEpochMask {
		return nil, false
	}
	var extraMeta uint64
	if b.fastExt.liveShards >= cowFastExtShards {
		metaCharge := cowFastExtShardMetaCharge()
		if !b.totalFitsLocked(metaCharge) {
			return nil, false
		}
		if b.fastExt.active[bucket].Load() != nil || b.fastExt.frozenBucketCount[bucket] >= cowFastExtMaxFrozenPerBucket ||
			b.fastExt.carved+chunk > b.fastExt.maxCarved ||
			b.unallocatedHeadroomLocked() < 4*chunk || b.fastExt.nextEpoch >= cowLeaseEpochMask {
			return nil, false
		}
		if b.fastExt.liveShards >= cowFastExtShards {
			extraMeta = metaCharge
		}
	}
	if extraMeta != 0 {
		b.stats.TotalBytes += extraMeta
		b.stats.ControlBytes += extraMeta
		b.fastExt.extraMetaShards++
	}
	b.fastExt.liveShards++
	b.fastExt.nextEpoch++
	epoch := b.fastExt.nextEpoch
	avail := chunk - charge
	s := &cowFastExtShard{
		carved: chunk,
		epoch:  epoch,
		bucket: bucket,
	}
	s.state.Store((uint64(1) << cowFastLeasesShift) | (avail << cowFastMinShift) | avail)
	b.fastExt.carved += chunk
	b.fastExt.setCarvedBucketLocked(bucket, s)
	b.updatePeakWithFastUsageLocked()
	// Publish the increased carved upper bound to fastHeadroom/PressureStats
	// BEFORE exposing s in active[bucket] so lock-free readers cannot observe
	// fast-shard leases ahead of their carved bytes in PressureStats.
	b.updateFastHeadroomLocked()
	b.fastExt.active[bucket].Store(s)
	return s, true
}

func (b *COWBudget) refillFastShardLocked(s *cowFastExtShard, needBytes uint64, addLease bool) bool {
	if b.fastExt == nil || s == nil || b.maintenanceChild || b.closed {
		return false
	}
	if s.carved == 0 || s.carved >= b.fastExt.maxShardCarved || b.fastExt.carved >= b.fastExt.maxCarved {
		return false
	}
	chunk := b.fastExt.fastChunk
	delta := chunk
	if rem := b.fastExt.maxShardCarved - s.carved; rem < delta {
		delta = rem
	}
	if rem := b.fastExt.maxCarved - b.fastExt.carved; rem < delta {
		delta = rem
	}
	if delta == 0 || b.unallocatedHeadroomLocked() < 4*chunk {
		return false
	}
	if addLease && b.stats.ExternalLeases > int(^uint(0)>>1)-int(cowFastLeasesMask) {
		return false
	}
	// Publish the carved delta to fastHeadroom/PressureStats BEFORE the CAS
	// exposes the additional credit to concurrent lock-free acquires. Roll back
	// if the CAS loop cannot complete.
	b.fastExt.carved += delta
	b.updateFastHeadroomLocked()
	rollback := func() bool {
		b.fastExt.carved -= delta
		b.updateFastHeadroomLocked()
		return false
	}
	// Atomically shift avail and minAvail by +delta (minus needBytes on avail)
	// in a single CAS so peak accounting is strictly linearizable with every
	// concurrent lock-free acquire, resize, and release.
	for {
		cur := s.state.Load()
		if cur&cowFastShardFrozen != 0 {
			return rollback()
		}
		curAvail := cur & cowFastAvailMask
		curMin := (cur >> cowFastMinShift) & cowFastMinMask
		leases := (cur >> cowFastLeasesShift) & cowFastLeasesMask
		if addLease && leases >= cowFastLeasesMask {
			return rollback()
		}
		if curAvail+delta < needBytes || curAvail+delta-needBytes > cowFastAvailMask {
			return rollback()
		}
		newAvail := curAvail + delta - needBytes
		newMin := curMin + delta
		if newAvail < newMin {
			newMin = newAvail
		}
		if newMin > cowFastMinMask {
			return rollback()
		}
		nextLeases := leases
		if addLease {
			nextLeases++
		}
		next := (nextLeases << cowFastLeasesShift) | (newMin << cowFastMinShift) | newAvail
		if s.state.CompareAndSwap(cur, next) {
			break
		}
	}
	s.carved += delta
	b.updatePeakWithFastUsageLocked()
	b.updateFastHeadroomLocked()
	return true
}

func (b *COWBudget) tryCarveFastShardLocked(bucket uint8, charge uint64) (*cowFastExtShard, bool) {
	if b.fastExt == nil || b.maintenanceChild || b.closed || charge > b.fastExt.maxLease {
		return nil, false
	}
	if s := b.fastExt.active[bucket].Load(); s != nil {
		if b.tryFastAcquire(s, charge) {
			return s, true
		}
		if b.refillFastShardLocked(s, charge, true) {
			return s, true
		}
		return nil, false
	}
	return b.carveNewFastShardLocked(bucket, charge)
}

// freezeAndFoldShardLocked freezes one active shard, folds its in-use bytes and
// active leases into b.stats while preserving PeakBytes overlap, and immediately
// releases its metadata if it had zero active leases.
func (b *COWBudget) freezeAndFoldShardLocked(s *cowFastExtShard) {
	if s == nil || s.carved == 0 {
		return
	}
	b.updatePeakWithFastUsageLocked()
	_, inUse, peak, activeLeases := b.freezeCarvedSlotLocked(s)
	var remPeak uint64
	if b.fastExt.carved != 0 && b.stats.TotalBytes+peak+b.fastExt.carved > b.stats.PeakBytes {
		_, remPeak, _ = b.fastUsageLocked()
	}
	if peakTotal := b.stats.TotalBytes + peak + remPeak; peakTotal > b.stats.PeakBytes {
		b.stats.PeakBytes = peakTotal
	}
	b.stats.TotalBytes += inUse
	b.stats.ReservedBytes += inUse
	b.stats.ExternalBytes += inUse
	b.stats.ExternalLeases += activeLeases
	if b.stats.TotalBytes > b.stats.PeakBytes {
		b.stats.PeakBytes = b.stats.TotalBytes
	}
	if activeLeases == 0 {
		b.releaseFastShardMetaLocked(s)
	}
	b.updateFastHeadroomLocked()
}

// evictSaturatedShardsForCarveLocked freezes active fast shards (excluding
// exclude) until b.fastExt.carved+needCarved <= b.fastExt.maxCarved, preferring
// saturated shards pinned by long-lived leases, then idle shards.
func (b *COWBudget) evictSaturatedShardsForCarveLocked(needCarved, charge uint64, exclude *cowFastExtShard) bool {
	if b.fastExt == nil || needCarved > b.fastExt.maxCarved {
		return false
	}
	satThresh := b.fastExt.fastChunk / 4
	if charge > satThresh {
		satThresh = charge
	}
	for b.fastExt.carved+needCarved > b.fastExt.maxCarved {
		var satVictim, idleVictim, anyVictim *cowFastExtShard
		satAvail := ^uint64(0)
		anyAvail := ^uint64(0)
		var satCarved, idleCarved, anyCarved uint64
		for mask := b.fastExt.carvedMask; mask != 0; mask &= mask - 1 {
			bucket := uint8(bits.TrailingZeros64(mask))
			s := b.fastExt.carvedShards[bucket]
			if s == nil || s == exclude {
				continue
			}
			st := s.state.Load()
			avail := st & cowFastAvailMask
			leases := (st >> cowFastLeasesShift) & cowFastLeasesMask
			if avail < satThresh {
				if avail < satAvail || (avail == satAvail && s.carved > satCarved) {
					satVictim, satAvail, satCarved = s, avail, s.carved
				}
			}
			if leases == 0 && s.carved > idleCarved {
				idleVictim, idleCarved = s, s.carved
			}
			if avail < anyAvail || (avail == anyAvail && s.carved > anyCarved) {
				anyVictim, anyAvail, anyCarved = s, avail, s.carved
			}
		}
		victim := satVictim
		if victim == nil {
			victim = idleVictim
		}
		if victim == nil {
			victim = anyVictim
		}
		if victim == nil {
			return false
		}
		b.freezeAndFoldShardLocked(victim)
	}
	return true
}

func (b *COWBudget) tryCarveOrRefillFastShardLocked(bucket uint8, charge uint64) (*cowFastExtShard, bool) {
	if b.fastExt == nil || b.maintenanceChild || b.closed || charge > b.fastExt.maxLease {
		return nil, false
	}
	// Pass 1: re-check already-carved candidates in case concurrent releases freed room.
	for off := uint8(0); off < 4; off++ {
		cand := (bucket + off) & cowFastExtShardMask
		if s, ok := b.tryFastAcquireBucket(cand, charge); ok {
			return s, true
		}
	}
	chunk := b.fastExt.fastChunk
	// Pass 2: carve an uncarved bucket across bucket..bucket+3 to spread contention.
	for off := uint8(0); off < 4; off++ {
		cand := (bucket + off) & cowFastExtShardMask
		if b.fastExt.active[cand].Load() == nil {
			if s, ok := b.carveNewFastShardLocked(cand, charge); ok {
				return s, true
			}
			if b.fastExt.carved+chunk > b.fastExt.maxCarved && b.unallocatedHeadroomLocked() >= 4*chunk {
				if b.evictSaturatedShardsForCarveLocked(chunk, charge, nil) {
					if s, ok := b.carveNewFastShardLocked(cand, charge); ok {
						return s, true
					}
				}
			}
		}
	}
	// Pass 3: refill the least-carved active shard across bucket..bucket+3.
	var best *cowFastExtShard
	bestCarved := ^uint64(0)
	for off := uint8(0); off < 4; off++ {
		cand := (bucket + off) & cowFastExtShardMask
		s := b.fastExt.carvedShards[cand]
		if s == nil {
			continue
		}
		if s.carved != 0 && s.carved < b.fastExt.maxShardCarved && s.carved < bestCarved {
			bestCarved = s.carved
			best = s
		}
	}
	if best != nil {
		if b.refillFastShardLocked(best, charge, true) {
			return best, true
		}
		need := min(chunk, b.fastExt.maxShardCarved-best.carved)
		if b.fastExt.carved+need > b.fastExt.maxCarved && b.unallocatedHeadroomLocked() >= 4*chunk {
			if b.evictSaturatedShardsForCarveLocked(need, charge, best) {
				if b.refillFastShardLocked(best, charge, true) {
					return best, true
				}
			}
		}
	}
	// Pass 4: all candidate shards are saturated (e.g., at maxShardCarved and
	// filled by long-lived leases). Rotate the most saturated candidate shard by
	// freezing it and immediately installing a fresh heap-epoch shard.
	var victim *cowFastExtShard
	victimAvail := ^uint64(0)
	var victimCarved uint64
	for off := uint8(0); off < 4; off++ {
		cand := (bucket + off) & cowFastExtShardMask
		s := b.fastExt.carvedShards[cand]
		if s == nil || s.carved == 0 {
			continue
		}
		st := s.state.Load()
		avail := st & cowFastAvailMask
		leases := (st >> cowFastLeasesShift) & cowFastLeasesMask
		// Skip rotating a bucket that would hit cowFastExtMaxFrozenPerBucket on
		// freeze and therefore refuse immediate replacement carving.
		if leases > 0 && b.fastExt.frozenBucketCount[cand] >= cowFastExtMaxFrozenPerBucket-1 {
			continue
		}
		if avail < victimAvail || (avail == victimAvail && s.carved > victimCarved) {
			victim, victimAvail, victimCarved = s, avail, s.carved
		}
	}
	if victim == nil || b.unallocatedHeadroomLocked()+victimAvail < 4*chunk {
		return nil, false
	}
	targetBucket := victim.bucket
	b.freezeAndFoldShardLocked(victim)
	if b.fastExt.carved+chunk > b.fastExt.maxCarved {
		if !b.evictSaturatedShardsForCarveLocked(chunk, charge, nil) {
			return nil, false
		}
	}
	return b.carveNewFastShardLocked(targetBucket, charge)
}

func (b *COWBudget) freezeCarvedSlotLocked(s *cowFastExtShard) (avail, inUse, peak uint64, activeLeases int) {
	var finalState uint64
	for {
		cur := s.state.Load()
		if cur&cowFastShardFrozen != 0 {
			finalState = cur
			break
		}
		if s.state.CompareAndSwap(cur, cur|cowFastShardFrozen) {
			finalState = cur
			break
		}
	}
	avail = finalState & cowFastAvailMask
	minAvail := (finalState >> cowFastMinShift) & cowFastMinMask
	activeLeases = int((finalState >> cowFastLeasesShift) & cowFastLeasesMask)
	inUse = s.carved - avail
	if minAvail > avail {
		minAvail = avail
	}
	peak = s.carved - minAvail
	s.orphans += activeLeases
	if s.orphans > 0 {
		s.frozenNext = b.fastExt.frozenByBucket[s.bucket]
		b.fastExt.frozenByBucket[s.bucket] = s
		b.fastExt.frozenCount++
		b.fastExt.frozenBucketCount[s.bucket]++
	}
	b.fastExt.carved -= s.carved
	s.carved = 0
	s.state.Store(cowFastShardFrozen)
	b.fastExt.clearCarvedBucketLocked(s.bucket)
	if b.fastExt.active[s.bucket].Load() == s {
		b.fastExt.active[s.bucket].Store(nil)
	}
	return avail, inUse, peak, activeLeases
}

func cowDrainNeed(limit, used uint64, usedOK bool, n uint64) uint64 {
	if !usedOK {
		return math.MaxUint64
	}
	if used <= limit {
		rem := limit - used
		if n <= rem {
			return 0
		}
		return n - rem
	}
	over := used - limit
	need, ok := cowAdd(over, n)
	if !ok {
		return math.MaxUint64
	}
	return need
}

// drainFastShardsForNeedLocked reclaims unused fast-shard credit in two passes:
// Pass 1 freezes only idle shards (leases == 0 -> orphans == 0);
// Pass 2 freezes active shards one by one only if Pass 1 did not satisfy need.
func (b *COWBudget) drainFastShardsForNeedLocked(need uint64) bool {
	if b.fastExt == nil || need == 0 || !b.fastExt.hasCarvedLocked() {
		return false
	}
	// Preserve combined pre-drain overlap peak across all carved shards before
	// removing any subset from carvedMask.
	b.updatePeakWithFastUsageLocked()
	var reclaimedBytes, totalInUse, sumPeak uint64
	var totalLeases int
	var zeroOrphanShards [cowFastExtShards]*cowFastExtShard
	zeroOrphanCount := 0
	drainedAny := false

	// Pass 1: idle-only (leases == 0 -> orphans == 0).
	for mask := b.fastExt.carvedMask; mask != 0 && reclaimedBytes < need; mask &= mask - 1 {
		bucket := uint8(bits.TrailingZeros64(mask))
		s := b.fastExt.carvedShards[bucket]
		cur := s.state.Load()
		if cur&cowFastShardFrozen != 0 || ((cur>>cowFastLeasesShift)&cowFastLeasesMask) != 0 {
			continue
		}
		// Atomic idle->frozen transition: if a concurrent acquire races in
		// and raises leases > 0, CAS fails and Pass 1 leaves the active shard intact.
		if !s.state.CompareAndSwap(cur, cowFastShardFrozen) {
			continue
		}
		avail := cur & cowFastAvailMask
		minAvail := (cur >> cowFastMinShift) & cowFastMinMask
		if minAvail > avail {
			minAvail = avail
		}
		sumPeak += s.carved - minAvail
		totalInUse += s.carved - avail
		b.fastExt.carved -= s.carved
		s.carved = 0
		b.fastExt.clearCarvedBucketLocked(bucket)
		if b.fastExt.active[bucket].Load() == s {
			b.fastExt.active[bucket].Store(nil)
		}
		zeroOrphanShards[zeroOrphanCount] = s
		zeroOrphanCount++
		reclaimedBytes += avail
		drainedAny = true
	}

	// Pass 2: freeze active shards one by one until need is satisfied.
	if reclaimedBytes < need {
		for mask := b.fastExt.carvedMask; mask != 0 && reclaimedBytes < need; mask &= mask - 1 {
			bucket := uint8(bits.TrailingZeros64(mask))
			s := b.fastExt.carvedShards[bucket]
			avail, inUse, peak, activeLeases := b.freezeCarvedSlotLocked(s)
			totalInUse += inUse
			sumPeak += peak
			totalLeases += activeLeases
			if activeLeases == 0 {
				zeroOrphanShards[zeroOrphanCount] = s
				zeroOrphanCount++
			}
			reclaimedBytes += avail
			drainedAny = true
		}
	}

	if !drainedAny {
		return false
	}
	var remPeak uint64
	if b.fastExt.carved != 0 {
		_, remPeak, _ = b.fastUsageLocked()
	}
	if peakTotal := b.stats.TotalBytes + sumPeak + remPeak; peakTotal > b.stats.PeakBytes {
		b.stats.PeakBytes = peakTotal
	}
	b.stats.TotalBytes += totalInUse
	b.stats.ReservedBytes += totalInUse
	b.stats.ExternalBytes += totalInUse
	b.stats.ExternalLeases += totalLeases
	if b.stats.TotalBytes > b.stats.PeakBytes {
		b.stats.PeakBytes = b.stats.TotalBytes
	}
	for i := 0; i < zeroOrphanCount; i++ {
		b.releaseFastShardMetaLocked(zeroOrphanShards[i])
	}
	b.updateFastHeadroomLocked()
	return reclaimedBytes > 0
}

func (b *COWBudget) drainFastShardsLocked() bool {
	if b.fastExt == nil || !b.fastExt.hasCarvedLocked() {
		return false
	}
	reclaimed := false
	var totalInUse, sumPeak uint64
	var totalLeases int
	var zeroOrphanShards [cowFastExtShards]*cowFastExtShard
	zeroOrphanCount := 0
	for mask := b.fastExt.carvedMask; mask != 0; mask &= mask - 1 {
		bucket := uint8(bits.TrailingZeros64(mask))
		s := b.fastExt.carvedShards[bucket]
		avail, inUse, peak, activeLeases := b.freezeCarvedSlotLocked(s)
		totalInUse += inUse
		sumPeak += peak
		totalLeases += activeLeases
		if activeLeases == 0 {
			zeroOrphanShards[zeroOrphanCount] = s
			zeroOrphanCount++
		}
		if avail > 0 {
			reclaimed = true
		}
	}
	if peakTotal := b.stats.TotalBytes + sumPeak; peakTotal > b.stats.PeakBytes {
		b.stats.PeakBytes = peakTotal
	}
	b.stats.TotalBytes += totalInUse
	b.stats.ReservedBytes += totalInUse
	b.stats.ExternalBytes += totalInUse
	b.stats.ExternalLeases += totalLeases
	if b.stats.TotalBytes > b.stats.PeakBytes {
		b.stats.PeakBytes = b.stats.TotalBytes
	}
	for i := 0; i < zeroOrphanCount; i++ {
		b.releaseFastShardMetaLocked(zeroOrphanShards[i])
	}
	b.updateFastHeadroomLocked()
	return reclaimed
}

func (b *COWBudget) debitTotalBytesLocked(delta uint64) {
	if delta == 0 {
		return
	}
	b.updatePeakWithFastUsageLocked()
	b.stats.TotalBytes -= delta
}

func (b *COWBudget) debitExternalBytesLocked(delta uint64) {
	if delta == 0 {
		return
	}
	b.debitTotalBytesLocked(delta)
	b.stats.ReservedBytes -= delta
	b.stats.ExternalBytes -= delta
}

// consumeFrozenOrphanLocked decrements the orphan count on the frozen shard
// identified by (bucket, epoch), unlinking it from the intrusive frozenByBucket
// list and releasing its shard metadata when orphans reaches 0.
func (b *COWBudget) consumeFrozenOrphanLocked(bucket uint8, epoch uint32) bool {
	if b.fastExt == nil || bucket >= cowFastExtShards {
		return false
	}
	var prev *cowFastExtShard
	for cur := b.fastExt.frozenByBucket[bucket]; cur != nil; prev, cur = cur, cur.frozenNext {
		if cur.epoch != epoch {
			continue
		}
		cur.orphans--
		if cur.orphans == 0 {
			if prev == nil {
				b.fastExt.frozenByBucket[bucket] = cur.frozenNext
			} else {
				prev.frozenNext = cur.frozenNext
			}
			cur.frozenNext = nil
			b.fastExt.frozenCount--
			b.fastExt.frozenBucketCount[bucket]--
			b.releaseFastShardMetaLocked(cur)
			return true
		}
		return false
	}
	return false
}

func (b *COWBudget) refundFrozenFastLeaseLocked(s *cowFastExtShard, charge uint64) {
	b.debitExternalBytesLocked(charge)
	b.stats.ExternalLeases--
	if s != nil {
		b.consumeFrozenOrphanLocked(s.bucket, s.epoch)
	}
	b.updateFastHeadroomLocked()
}

func (b *COWBudget) refundFrozenFastLeaseByEpochLocked(bucket uint8, epoch uint32, charge uint64) {
	b.debitExternalBytesLocked(charge)
	b.stats.ExternalLeases--
	b.consumeFrozenOrphanLocked(bucket, epoch)
	b.updateFastHeadroomLocked()
}

// promoteFastLeaseLocked transitions a fast-path lease into b.mu-guarded
// accounting so Resize/Shrink/Split/IdleScratch operations can safely mutate
// its charge or close state under b.mu. Returns false if the lease is already closed.
func (b *COWBudget) promoteFastLeaseLocked(l *COWExternalLease) bool {
	cur := atomic.LoadUint32(&l.state)
	epoch := cowLeaseEpochOf(cur)
	if epoch == 0 {
		return !l.closed
	}
	for {
		st := cowLeaseStateOf(cur)
		if st == cowLeaseStateClosed {
			return false
		}
		if st == cowLeaseStateLocked {
			return !l.closed
		}
		if st == cowLeaseStateResizing {
			runtime.Gosched()
			cur = atomic.LoadUint32(&l.state)
			continue
		}
		if atomic.CompareAndSwapUint32(&l.state, cowLeasePack(cowLeaseStateOpen, epoch), cowLeasePack(cowLeaseStateLocked, epoch)) {
			s := b.fastExt.carvedShards[l.fastBucket]
			if s == nil || s.epoch != epoch {
				// Shard was already frozen and folded into b.stats; consume one orphan slot.
				if b.consumeFrozenOrphanLocked(l.fastBucket, epoch) {
					b.updateFastHeadroomLocked()
				}
				return true
			}
			// Shard is active and we hold b.mu (so it cannot be frozen concurrently).
			// Decrement active lease count without returning l.charge to avail, and
			// transfer l.charge directly from s.carved into b.stats.
			for {
				sCur := s.state.Load()
				avail := sCur & cowFastAvailMask
				leases := (sCur >> cowFastLeasesShift) & cowFastLeasesMask
				minBits := sCur & (cowFastMinMask << cowFastMinShift)
				next := ((leases - 1) << cowFastLeasesShift) | minBits | avail
				if s.state.CompareAndSwap(sCur, next) {
					break
				}
			}
			if s.carved == l.charge {
				b.updatePeakWithFastUsageLocked()
			}
			s.carved -= l.charge
			b.fastExt.carved -= l.charge
			var releaseMeta bool
			if s.carved == 0 {
				// Shard has zero remaining carved credit; freeze and detach it cleanly
				// so any remaining 0-byte leases are folded into orphans and b.stats.
				_, _, _, remLeases := b.freezeCarvedSlotLocked(s)
				b.stats.ExternalLeases += remLeases
				releaseMeta = remLeases == 0
			}
			b.stats.TotalBytes += l.charge
			b.stats.ReservedBytes += l.charge
			b.stats.ExternalBytes += l.charge
			b.stats.ExternalLeases++
			if b.stats.TotalBytes > b.stats.PeakBytes {
				b.stats.PeakBytes = b.stats.TotalBytes
			}
			if releaseMeta {
				b.releaseFastShardMetaLocked(s)
			}
			b.updateFastHeadroomLocked()
			return true
		}
		cur = atomic.LoadUint32(&l.state)
	}
}

func (l *COWExternalLease) isClosedLocked() bool {
	if cur := atomic.LoadUint32(&l.state); cowLeaseEpochOf(cur) != 0 {
		st := cowLeaseStateOf(cur)
		if st == cowLeaseStateClosed {
			return true
		}
		if st == cowLeaseStateOpen || st == cowLeaseStateResizing {
			return false
		}
	}
	return l.closed
}

func (b *COWBudget) Stats() COWStats {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.statsSnapshotLocked()
}
func (b *COWBudget) Limits() COWLimits { return b.limits }

// MaintenanceUsage samples usage and the maintenance child's refund sequence.
// The sequence is a wake witness and is separate from current accounting.
func (b *COWBudget) MaintenanceUsage() (totalBytes, refunds uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.statsSnapshotLocked().TotalBytes, b.maintenanceRefunds
}

// Close refuses new retention-increasing admissions. Existing view/source
// leases remain valid; the budget wrapper is released after their last owner.
func (b *COWBudget) Close() {
	b.mu.Lock()
	b.closed = true
	b.closedAtomic.Store(true)
	b.drainFastShardsLocked()
	for b.reclaimReadScratchLocked() {
	}
	for b.reclaimIdleBatchLocked() {
	}
	maintenance := b.maintenance
	b.releaseControlLocked()
	b.updateFastHeadroomLocked()
	b.mu.Unlock()
	if maintenance != nil {
		maintenance.Close()
	}
	b.releaseMaintenanceReservation()
}
func (b *COWBudget) releaseControlLocked() {
	if b.closed && b.stats.Generations == 0 && b.stats.Views == 0 && b.stats.DeferredBytes == 0 && b.stats.ExternalLeases == 0 && !b.hasIdleReadScratchLocked() && !b.hasIdleBatchScratchLocked() {
		b.stats.TotalBytes -= b.stats.ControlBytes
		b.stats.ControlBytes = 0
		b.updateFastStatsLocked()
	}
}

// ReserveMaintenance precharges one fixed physical-publication tranche. The
// existing budget machinery bounds its child utilization; ordinary producers
// retain only the parent and cannot consume this lane. No recursive partition
// or second resource registry is permitted.
func (b *COWBudget) ReserveMaintenance(bytes uint64) (*COWBudget, error) {
	b.mu.Lock()
	unavailable := b.closed || b.maintenance != nil || b.reservation != nil
	b.mu.Unlock()
	if unavailable || bytes == 0 {
		return nil, ErrCOWCapacity
	}
	lease, err := b.AcquireExternal(bytes)
	if err != nil {
		return nil, err
	}
	limits := b.limits
	limits.MaxTotalBytes, limits.MaxInFlightBytes, limits.MaxRetiredBytes = bytes, bytes, bytes
	limits.MaxGenerationBytes = min(limits.MaxGenerationBytes, bytes)
	child, err := newCOWBudget(limits, false)
	if err != nil {
		lease.Close()
		return nil, err
	}
	child.reservation = lease
	child.maintenanceChild = true
	b.mu.Lock()
	if b.closed || b.maintenance != nil {
		b.mu.Unlock()
		child.Close()
		return nil, ErrCOWClosed
	}
	b.maintenance = child
	b.mu.Unlock()
	return child, nil
}

func (b *COWBudget) releaseMaintenanceReservation() {
	if !b.maintenanceChild {
		return
	}
	b.mu.Lock()
	var lease *COWExternalLease
	if b.closed && b.stats.ControlBytes == 0 {
		lease, b.reservation = b.reservation, nil
	}
	b.mu.Unlock()
	lease.Close()
}

// COWAllocationCharge lets C2 charge concrete wrapper/backing capacities using
// the same conservative Go allocator rounding as the source reservation.
// Apply it once to each raw size/capacity, then sum the returned charges.
func COWAllocationCharge(n uint64) uint64 { return cowAllocation(n) }

// COWExternalLease admits caller-owned storage before that storage is allocated.
// Its entire lifetime counts as in-flight, including persistent cut wrappers.
// It owns no callback or physical resource; Close follows the caller's cleanup.
// Keep the returned pointer; do not copy the lease struct after acquisition.
type COWExternalLease struct {
	budget         *COWBudget
	charge         uint64
	state          uint32 // atomic when epoch != 0: [31..30: cowLeaseState*][29..0: monotonic shard epoch]
	fastBucket     uint8  // owning hash bucket 0..63 when epoch != 0
	closed         bool   // guarded by budget.mu (for epoch == 0 or promoted Locked leases)
	embedded       bool   // true when stored inside an already-charged caller wrapper
	embeddedResize bool   // true when embedded lease permits Resize (without COWExternalLease header)
}

func (b *COWBudget) AcquireExternal(bytes uint64) (*COWExternalLease, error) {
	return b.acquireExternal(bytes, false)
}

// AcquireExternalValue admits caller-owned bytes BEFORE allocation and returns
// an embedded lease by value, avoiding a separate heap allocation when stored
// directly inside an already-charged caller struct (e.g. cowReadCut). The caller
// must move the returned value to its single final address before any Close or
// concurrent access and must never copy it afterward. Embedded leases cannot be
// resized, split, shrunk, or transferred into idle read scratch.
func (b *COWBudget) AcquireExternalValue(bytes uint64) (COWExternalLease, error) {
	var idx uint8
	// b.fastExt is always nil when b.maintenanceChild is true.
	fastEligible := b.fastExt != nil && bytes <= b.fastExt.maxLease
	if fastEligible {
		idx = cowFastShardIndex()
		if s, ok := b.tryFastAcquireBucket(idx, bytes); ok {
			return COWExternalLease{budget: b, charge: bytes, state: s.epoch, fastBucket: s.bucket, embedded: true}, nil
		}
		if s, ok := b.tryFastAcquireBucket((idx+1)&cowFastExtShardMask, bytes); ok {
			return COWExternalLease{budget: b, charge: bytes, state: s.epoch, fastBucket: s.bucket, embedded: true}, nil
		}
		if s, ok := b.tryFastAcquireBucket((idx+2)&cowFastExtShardMask, bytes); ok {
			return COWExternalLease{budget: b, charge: bytes, state: s.epoch, fastBucket: s.bucket, embedded: true}, nil
		}
		if s, ok := b.tryFastAcquireBucket((idx+3)&cowFastExtShardMask, bytes); ok {
			return COWExternalLease{budget: b, charge: bytes, state: s.epoch, fastBucket: s.bucket, embedded: true}, nil
		}
	}
	return b.acquireExternalValueSlow(idx, bytes, fastEligible, false)
}

// AcquireExternalResizableValue admits caller-owned bytes BEFORE allocation and
// returns an embedded lease by value, avoiding a separate heap allocation when
// stored on the stack or directly inside an already-charged caller struct.
// Unlike AcquireExternalValue, the returned lease permits Resize (charging
// exact caller bytes without a COWExternalLease wrapper header). The caller
// must move the returned value to its single final address before any Resize,
// Close, or concurrent access and must never copy it afterward. Embedded leases
// cannot be split, shrunk via ShrinkNativeBytes/ShrinkToNativeFloor, or
// transferred into idle scratch.
func (b *COWBudget) AcquireExternalResizableValue(bytes uint64) (COWExternalLease, error) {
	var idx uint8
	// b.fastExt is always nil when b.maintenanceChild is true.
	fastEligible := b.fastExt != nil && bytes <= b.fastExt.maxLease
	if fastEligible {
		idx = cowFastShardIndex()
		if s, ok := b.tryFastAcquireBucket(idx, bytes); ok {
			return COWExternalLease{budget: b, charge: bytes, state: s.epoch, fastBucket: s.bucket, embedded: true, embeddedResize: true}, nil
		}
		if s, ok := b.tryFastAcquireBucket((idx+1)&cowFastExtShardMask, bytes); ok {
			return COWExternalLease{budget: b, charge: bytes, state: s.epoch, fastBucket: s.bucket, embedded: true, embeddedResize: true}, nil
		}
		if s, ok := b.tryFastAcquireBucket((idx+2)&cowFastExtShardMask, bytes); ok {
			return COWExternalLease{budget: b, charge: bytes, state: s.epoch, fastBucket: s.bucket, embedded: true, embeddedResize: true}, nil
		}
		if s, ok := b.tryFastAcquireBucket((idx+3)&cowFastExtShardMask, bytes); ok {
			return COWExternalLease{budget: b, charge: bytes, state: s.epoch, fastBucket: s.bucket, embedded: true, embeddedResize: true}, nil
		}
	}
	return b.acquireExternalValueSlow(idx, bytes, fastEligible, true)
}

func (b *COWBudget) acquireExternalValueSlow(idx uint8, bytes uint64, fastEligible, resizable bool) (COWExternalLease, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return COWExternalLease{}, ErrCOWClosed
	}
	if fastEligible {
		if s, ok := b.tryCarveOrRefillFastShardLocked(idx, bytes); ok {
			return COWExternalLease{budget: b, charge: bytes, state: s.epoch, fastBucket: s.bucket, embedded: true, embeddedResize: resizable}, nil
		}
	}
	if b.stats.ExternalLeases == int(^uint(0)>>1) || !b.inFlightFitsLocked(bytes) ||
		!b.retirementFitsLocked(bytes) || !b.addLocked(bytes) {
		return COWExternalLease{}, ErrCOWCapacity
	}
	b.stats.ReservedBytes += bytes
	b.stats.ExternalBytes += bytes
	b.stats.ExternalLeases++
	b.updateFastHeadroomLocked()
	return COWExternalLease{budget: b, charge: bytes, embedded: true, embeddedResize: resizable}, nil
}

func (l *COWExternalLease) liveChargeLocked() (uint64, bool) {
	cur := atomic.LoadUint32(&l.state)
	epoch := cowLeaseEpochOf(cur)
	if epoch == 0 {
		if l.closed {
			return 0, false
		}
		return l.charge, true
	}
	for {
		st := cowLeaseStateOf(cur)
		if st == cowLeaseStateClosed {
			return 0, false
		}
		if st == cowLeaseStateLocked {
			if l.closed {
				return 0, false
			}
			return l.charge, true
		}
		if st == cowLeaseStateResizing {
			runtime.Gosched()
			cur = atomic.LoadUint32(&l.state)
			continue
		}
		if atomic.CompareAndSwapUint32(&l.state, cowLeasePack(cowLeaseStateOpen, epoch), cowLeasePack(cowLeaseStateResizing, epoch)) {
			charge := l.charge
			atomic.StoreUint32(&l.state, cowLeasePack(cowLeaseStateOpen, epoch))
			return charge, true
		}
		cur = atomic.LoadUint32(&l.state)
	}
}

// ExternalAllocationFitsWith reports whether a new lease can coexist with the
// distinct required leases after every other allocation is refunded. Leases
// charged to another budget do not consume this budget's capacity.
func (b *COWBudget) ExternalAllocationFitsWith(bytes uint64, required ...*COWExternalLease) bool {
	charge, ok := cowAdd(bytes, cowAllocation(uint64(unsafe.Sizeof(COWExternalLease{}))))
	if !ok {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, lease := range required {
		if lease == nil || lease.budget != b {
			continue
		}
		leaseCharge, live := lease.liveChargeLocked()
		if !live {
			continue
		}
		charge, ok = cowAdd(charge, leaseCharge)
		if !ok {
			return false
		}
	}
	return !b.closed && cowFits(b.limits.MaxTotalBytes, b.stats.ControlBytes, charge) &&
		charge <= b.limits.MaxInFlightBytes && charge <= b.limits.MaxRetiredBytes
}

// nativeSource is used only by the original prewrite native generation cell.
// Slot and metadata admission are one original budget operation; the cell,
// rather than the external allocation receipt, releases the slot at last edge.
func (b *COWBudget) acquireExternal(bytes uint64, nativeSource bool) (*COWExternalLease, error) {
	charge, ok := cowAdd(bytes, cowAllocation(uint64(unsafe.Sizeof(COWExternalLease{}))))
	if !ok {
		return nil, ErrCOWCapacity
	}
	var idx uint8
	fastEligible := !nativeSource && !b.maintenanceChild && b.fastExt != nil && charge <= b.fastExt.maxLease
	if fastEligible {
		idx = cowFastShardIndex()
		if s, ok := b.tryFastAcquireBucket(idx, charge); ok {
			return &COWExternalLease{budget: b, charge: charge, state: s.epoch, fastBucket: s.bucket}, nil
		}
		if s, ok := b.tryFastAcquireBucket((idx+1)&cowFastExtShardMask, charge); ok {
			return &COWExternalLease{budget: b, charge: charge, state: s.epoch, fastBucket: s.bucket}, nil
		}
		if s, ok := b.tryFastAcquireBucket((idx+2)&cowFastExtShardMask, charge); ok {
			return &COWExternalLease{budget: b, charge: charge, state: s.epoch, fastBucket: s.bucket}, nil
		}
		if s, ok := b.tryFastAcquireBucket((idx+3)&cowFastExtShardMask, charge); ok {
			return &COWExternalLease{budget: b, charge: charge, state: s.epoch, fastBucket: s.bucket}, nil
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, ErrCOWClosed
	}
	if fastEligible {
		if s, ok := b.tryCarveOrRefillFastShardLocked(idx, charge); ok {
			return &COWExternalLease{budget: b, charge: charge, state: s.epoch, fastBucket: s.bucket}, nil
		}
	}
	if (nativeSource && b.stats.Sources >= b.limits.MaxSources) || b.stats.ExternalLeases == int(^uint(0)>>1) || !b.inFlightFitsLocked(charge) ||
		!b.retirementFitsLocked(charge) || !b.addLocked(charge) {
		return nil, ErrCOWCapacity
	}
	b.stats.ReservedBytes += charge
	b.stats.ExternalBytes += charge
	b.stats.ExternalLeases++
	if nativeSource {
		b.stats.Sources++
	}
	b.updateFastHeadroomLocked()
	return &COWExternalLease{budget: b, charge: charge}, nil
}

// AcquireRetention lets the existing storage owner share one governing lease
// across basis/dictionary captures from this exact budget.
func (b *COWBudget) AcquireRetention(bytes uint64) (retainedalloc.Lease, error) {
	return b.AcquireExternal(bytes)
}

// Resize admits producer growth before allocation. Shrink is always permitted,
// including after budget Close, and follows actual storage cleanup.
func (l *COWExternalLease) Resize(bytes uint64) error {
	if l == nil || l.budget == nil {
		return ErrCOWClosed
	}
	var target uint64
	if l.embedded {
		if !l.embeddedResize {
			return ErrCOWCapacity
		}
		target = bytes
	} else {
		var ok bool
		target, ok = cowAdd(bytes, cowAllocation(uint64(unsafe.Sizeof(COWExternalLease{}))))
		if !ok {
			return ErrCOWCapacity
		}
	}
	b := l.budget
	if cur := atomic.LoadUint32(&l.state); cowLeaseEpochOf(cur) != 0 {
		epoch := cowLeaseEpochOf(cur)
		maxLease := b.fastExt.maxLease
		for {
			st := cowLeaseStateOf(cur)
			if st == cowLeaseStateClosed {
				return ErrCOWClosed
			}
			if st == cowLeaseStateLocked {
				break
			}
			if st == cowLeaseStateResizing {
				runtime.Gosched()
				cur = atomic.LoadUint32(&l.state)
				continue
			}
			if target > maxLease {
				break
			}
			if atomic.CompareAndSwapUint32(&l.state, cowLeasePack(cowLeaseStateOpen, epoch), cowLeasePack(cowLeaseStateResizing, epoch)) {
				oldCharge := l.charge
				if target == oldCharge {
					atomic.StoreUint32(&l.state, cowLeasePack(cowLeaseStateOpen, epoch))
					return nil
				}
				if s := b.fastExt.active[l.fastBucket].Load(); s != nil && s.epoch == epoch && b.tryFastResize(s, oldCharge, target) {
					l.charge = target
					atomic.StoreUint32(&l.state, cowLeasePack(cowLeaseStateOpen, epoch))
					return nil
				}
				atomic.StoreUint32(&l.state, cowLeasePack(cowLeaseStateOpen, epoch))
				break
			}
			cur = atomic.LoadUint32(&l.state)
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if cur := atomic.LoadUint32(&l.state); cowLeaseEpochOf(cur) != 0 && target <= b.fastExt.maxLease {
		epoch := cowLeaseEpochOf(cur)
		for {
			st := cowLeaseStateOf(cur)
			if st == cowLeaseStateClosed {
				return ErrCOWClosed
			}
			if st == cowLeaseStateLocked {
				break
			}
			if st == cowLeaseStateResizing {
				runtime.Gosched()
				cur = atomic.LoadUint32(&l.state)
				continue
			}
			if atomic.CompareAndSwapUint32(&l.state, cowLeasePack(cowLeaseStateOpen, epoch), cowLeasePack(cowLeaseStateResizing, epoch)) {
				oldCharge := l.charge
				if target == oldCharge {
					atomic.StoreUint32(&l.state, cowLeasePack(cowLeaseStateOpen, epoch))
					return nil
				}
				if s := b.fastExt.carvedShards[l.fastBucket]; s != nil && s.epoch == epoch && s.carved != 0 {
					if b.tryFastResize(s, oldCharge, target) {
						l.charge = target
						atomic.StoreUint32(&l.state, cowLeasePack(cowLeaseStateOpen, epoch))
						return nil
					}
					if target > oldCharge && !b.closed {
						need := target - oldCharge
						if b.refillFastShardLocked(s, need, false) {
							l.charge = target
							atomic.StoreUint32(&l.state, cowLeasePack(cowLeaseStateOpen, epoch))
							return nil
						}
						if s.carved < b.fastExt.maxShardCarved && b.unallocatedHeadroomLocked() >= 4*b.fastExt.fastChunk {
							carveNeed := min(b.fastExt.fastChunk, b.fastExt.maxShardCarved-s.carved)
							if b.fastExt.carved+carveNeed > b.fastExt.maxCarved &&
								b.evictSaturatedShardsForCarveLocked(carveNeed, need, s) &&
								b.refillFastShardLocked(s, need, false) {
								l.charge = target
								atomic.StoreUint32(&l.state, cowLeasePack(cowLeaseStateOpen, epoch))
								return nil
							}
						}
					}
				}
				atomic.StoreUint32(&l.state, cowLeasePack(cowLeaseStateOpen, epoch))
				break
			}
			cur = atomic.LoadUint32(&l.state)
		}
	}
	if !b.promoteFastLeaseLocked(l) {
		return ErrCOWClosed
	}
	if target > l.charge {
		delta := target - l.charge
		if b.closed {
			return ErrCOWClosed
		}
		if !b.inFlightFitsLocked(delta) ||
			!b.retirementFitsLocked(delta) || !b.addLocked(delta) {
			return ErrCOWCapacity
		}
		b.stats.ReservedBytes += delta
		b.stats.ExternalBytes += delta
	} else {
		delta := l.charge - target
		b.debitExternalBytesLocked(delta)
		if delta != 0 && b.maintenanceChild {
			b.maintenanceRefunds++
		}
	}
	l.charge = target
	b.updateFastHeadroomLocked()
	return nil
}

// Close is idempotent and may race another Close. The owning caller releases
// all charged buffers/wrappers/resources before closing this allocation lease.
func (l *COWExternalLease) Close() {
	if l == nil || l.budget == nil {
		return
	}
	b := l.budget
	if cur := atomic.LoadUint32(&l.state); cowLeaseEpochOf(cur) != 0 {
		epoch := cowLeaseEpochOf(cur)
		for {
			st := cowLeaseStateOf(cur)
			if st == cowLeaseStateClosed {
				return
			}
			if st == cowLeaseStateLocked {
				break
			}
			if st == cowLeaseStateResizing {
				runtime.Gosched()
				cur = atomic.LoadUint32(&l.state)
				continue
			}
			if atomic.CompareAndSwapUint32(&l.state, cowLeasePack(cowLeaseStateOpen, epoch), cowLeasePack(cowLeaseStateClosed, epoch)) {
				if s := b.fastExt.active[l.fastBucket].Load(); s != nil && s.epoch == epoch && b.tryFastRelease(s, l.charge) {
					return
				}
				b.mu.Lock()
				b.refundFrozenFastLeaseByEpochLocked(l.fastBucket, epoch, l.charge)
				b.releaseControlLocked()
				b.mu.Unlock()
				b.releaseMaintenanceReservation()
				return
			}
			cur = atomic.LoadUint32(&l.state)
		}
	}
	b.mu.Lock()
	l.closeLocked()
	b.releaseControlLocked()
	b.mu.Unlock()
	b.releaseMaintenanceReservation()
}

func cowFits(limit, used, n uint64) bool { return used <= limit && n <= limit-used }

func (b *COWBudget) retirementFitsLocked(n uint64) bool {
	for {
		used, ok := cowAdd(b.stats.HistoryBytes, b.stats.ReservedBytes)
		if ok {
			used, ok = cowAdd(used, b.stats.DeferredBytes)
		}
		if ok {
			used, ok = cowAdd(used, b.fastCarvedLocked())
		}
		if ok && cowFits(b.limits.MaxRetiredBytes, used, n) {
			return true
		}
		if b.drainFastShardsForNeedLocked(cowDrainNeed(b.limits.MaxRetiredBytes, used, ok, n)) {
			continue
		}
		if !b.reclaimIdleScratchLocked() {
			return false
		}
	}
}

func (b *COWBudget) totalFitsLocked(n uint64) bool {
	for {
		used, ok := cowAdd(b.stats.TotalBytes, b.fastCarvedLocked())
		if ok && cowFits(b.limits.MaxTotalBytes, used, n) {
			return true
		}
		if !b.drainFastShardsForNeedLocked(cowDrainNeed(b.limits.MaxTotalBytes, used, ok, n)) {
			return false
		}
	}
}

func cowAdd(a, c uint64) (uint64, bool) {
	if c > math.MaxUint64-a {
		return 0, false
	}
	return a + c, true
}

// Allocation charge bounds the Go allocator's rounding, including slice backing
// capacity. Include conservative space for pointer-bearing small-object GC
// headers before rounding; callers apply this once to raw allocation capacities.
// This deliberately also charges the allowance for pointer-free payload bytes.
func cowAllocation(n uint64) uint64 { return retainedalloc.AllocationCharge(n) }

func (b *COWBudget) addLocked(n uint64) bool {
	for {
		used, ok := cowAdd(b.stats.TotalBytes, b.fastCarvedLocked())
		if ok {
			if total, ok2 := cowAdd(used, n); ok2 && total <= b.limits.MaxTotalBytes {
				b.stats.TotalBytes += n
				b.updatePeakWithFastLocked()
				b.updateFastHeadroomLocked()
				return true
			}
		}
		if b.drainFastShardsForNeedLocked(cowDrainNeed(b.limits.MaxTotalBytes, used, ok, n)) {
			continue
		}
		if !b.reclaimIdleScratchLocked() {
			return false
		}
	}
}

// COWResourceID identifies an existing file, dictionary or template authority.
// Kind separates the caller's concrete namespaces; C1 performs no physical GC.
type COWResourceID struct {
	Kind uint8
	ID   uint64
}

type cowResourceOwner struct{ release func() }

type cowGeneration struct {
	budget        *COWBudget
	refs          int32
	activeWriters int32
	pending       uint64
	historyAtomic atomic.Uint64 // generationHistoryLocked() mirror (includes nativeSource.lease.charge)
	pendingAtomic atomic.Uint64 // pending mirror
	// Fixed empty-source construction can use the one reserved tranche. All
	// later mutation history remains charged to budget, never this lease.
	reservedCharge    uint64
	constructionLease *COWExternalLease
	nativeSource      *COWNativeSourceReservation // opt-in original native cohort
	usageSeq          atomic.Uint32               // seqlock guarding lock-free (historyAtomic, pendingAtomic) snapshot
	frozen, retired   bool
	rawSourceReserved bool // cache first-dirty admission; independent of native source cells
	drainClaimed      bool
	ids               []COWResourceID
	owners            []cowResourceOwner
}

func (g *cowGeneration) historyLocked() uint64 {
	h := g.historyAtomic.Load()
	if g.nativeSource != nil {
		h -= g.nativeSource.lease.charge
	}
	return h
}

func (g *cowGeneration) addHistoryLocked(delta uint64) {
	seq := g.usageSeq.Load()
	g.usageSeq.Store(seq + 1)
	g.historyAtomic.Store(g.historyAtomic.Load() + delta)
	g.usageSeq.Store(seq + 2)
}

func (g *cowGeneration) pendingLocked() uint64 {
	return g.pending
}

func (g *cowGeneration) addPendingLocked(delta uint64) {
	seq := g.usageSeq.Load()
	g.usageSeq.Store(seq + 1)
	g.pending += delta
	g.pendingAtomic.Store(g.pending)
	g.usageSeq.Store(seq + 2)
}

func (g *cowGeneration) subPendingLocked(delta uint64) {
	seq := g.usageSeq.Load()
	g.usageSeq.Store(seq + 1)
	g.pending -= delta
	g.pendingAtomic.Store(g.pending)
	g.usageSeq.Store(seq + 2)
}

func (g *cowGeneration) commitPendingToHistoryLocked(pendingSub, historyAdd uint64) {
	seq := g.usageSeq.Load()
	g.usageSeq.Store(seq + 1)
	g.historyAtomic.Store(g.historyAtomic.Load() + historyAdd)
	g.pending -= pendingSub
	g.pendingAtomic.Store(g.pending)
	g.usageSeq.Store(seq + 2)
}

// All generation fields are guarded by budget.mu. Fixed-capacity identity and
// callback arrays avoid a per-record historical ledger and commit-time growth.
func newCOWGenerationWithConstruction(b *COWBudget, base uint64, maintenance *COWBudget) (*cowGeneration, error) {
	var lease *COWExternalLease
	if maintenance != nil {
		b.mu.Lock()
		valid := b.maintenance == maintenance && !b.closed
		b.mu.Unlock()
		if !valid {
			return nil, ErrCOWCapacity
		}
		var err error
		lease, err = maintenance.AcquireExternal(base)
		if err != nil {
			return nil, err
		}
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		lease.Close()
		return nil, ErrCOWClosed
	}
	if b.stats.Generations >= b.limits.MaxGenerations || base > b.limits.MaxGenerationBytes ||
		(lease == nil && (!b.retirementFitsLocked(base) || !b.addLocked(base))) {
		b.mu.Unlock()
		lease.Close()
		return nil, ErrCOWCapacity
	}
	b.stats.Generations++
	reserved := uint64(0)
	if lease != nil {
		reserved = base
	} else {
		b.stats.HistoryBytes += base
	}
	b.updateFastHeadroomLocked()
	b.mu.Unlock()
	g := &cowGeneration{budget: b, refs: 1, activeWriters: 1, reservedCharge: reserved, constructionLease: lease,
		ids: make([]COWResourceID, 0, b.limits.MaxResources), owners: make([]cowResourceOwner, 0, b.limits.MaxResources)}
	g.historyAtomic.Store(base)
	return g, nil
}

func (g *cowGeneration) retain() { g.budget.mu.Lock(); g.refs++; g.budget.mu.Unlock() }

// Returns callbacks to the releasing owner. It must call them outside its
// publication latch and writer admission locks. No IO runs under budget.mu.
func (g *cowGeneration) release() COWRetirement {
	b := g.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	g.refs--
	if g.refs != 0 {
		return COWRetirement{}
	}
	if g.pendingLocked() != 0 {
		panic("COW generation released with pending reservation")
	}
	return COWRetirement{generation: g}
}

// Claim under the budget lock, run callbacks outside it, then refund storage.
// A copied retirement descriptor shares this claim and cannot double-drain.
func (g *cowGeneration) drain() {
	b := g.budget
	b.mu.Lock()
	if g.drainClaimed {
		b.mu.Unlock()
		return
	}
	g.drainClaimed = true
	b.mu.Unlock()
	cowReleaseOwners(g.owners)
	b.mu.Lock()
	history, frozen, retired := g.historyLocked()-g.reservedCharge, g.frozen || g.rawSourceReserved, g.retired
	constructionLease := g.constructionLease
	g.constructionLease = nil
	nativeSource := g.nativeSource
	g.nativeSource = nil
	// All original callback and array aliases end before their containing
	// generation charge. The original budget serializes the terminal claim.
	g.owners, g.ids = nil, nil
	g.historyAtomic.Store(0)
	g = nil
	b.debitTotalBytesLocked(history)
	b.stats.HistoryBytes -= history
	b.stats.Generations--
	if frozen {
		b.stats.Sources--
	}
	if retired {
		b.stats.RetiredBytes -= history
	}
	b.releaseControlLocked()
	b.updateFastHeadroomLocked()
	b.mu.Unlock()
	if nativeSource != nil {
		lease := nativeSource.detachGeneration()
		nativeSource = nil
		lease.Close()
	}
	constructionLease.Close()
	b.releaseMaintenanceReservation()
}

func cowReleaseOwners(owners []cowResourceOwner) {
	for i := range owners {
		callback := owners[i].release
		if callback != nil {
			callback()
		}
		callback = nil
		owners[i] = cowResourceOwner{}
	}
}

// AdmitNativeBytes shares original admission and Close behavior with native
// immutable state. bytes describes one original containing allocation/cohort;
// independent returned lease outlives all of that owner's aliases.
func (b *COWBudget) AdmitNativeBytes(bytes uint64) (*COWExternalLease, error) {
	return b.AcquireExternal(COWAllocationCharge(bytes))
}
