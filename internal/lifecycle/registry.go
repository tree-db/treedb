package lifecycle

import (
	"math"
	"sync"
	"sync/atomic"
	"time"

	"treedb.dev/internal/retainedalloc"
)

const (
	fastReaderShardCount = 16
	fastReaderShardMask  = fastReaderShardCount - 1

	// FastReaderShardMask is the exported mask for the fast reader registry shard
	// space. This is exposed to avoid callers duplicating shard-derivation logic.
	FastReaderShardMask = fastReaderShardMask
	// FastReaderShardCount is the number of fast registry shards.
	FastReaderShardCount = fastReaderShardCount
	registerHintUnset    = -1
)

type pinPurpose uint32

const (
	readerPin pinPurpose = iota
	pageRetentionPin
)

// PinOwner identifies the subsystem that registered a snapshot/retention pin.
type PinOwner uint32

const (
	PinOwnerUnknown PinOwner = iota
	PinOwnerSnapshot
	PinOwnerRecoverableRoot
	PinOwnerBuildGroup
	PinOwnerOptimisticWrite
	PinOwnerPageRetention
	PinOwnerVlogRewrite
	pinOwnerCount
)

// String returns a stable lowercase diagnostic label for o.
func (o PinOwner) String() string {
	switch o {
	case PinOwnerSnapshot:
		return "snapshot"
	case PinOwnerRecoverableRoot:
		return "recoverable_root"
	case PinOwnerBuildGroup:
		return "build_group"
	case PinOwnerOptimisticWrite:
		return "optimistic_write"
	case PinOwnerPageRetention:
		return "page_retention"
	case PinOwnerVlogRewrite:
		return "vlog_rewrite"
	default:
		return "unknown"
	}
}

// PinFloorSnapshot summarizes the lowest active pin across fast and fallback
// registry slots along with the owner and age of that oldest pin cohort.
type PinFloorSnapshot struct {
	MinPinnedSeq   uint64
	ActivePins     uint64
	OldestPinOwner PinOwner
	OldestPinAge   time.Duration
}

type registryPin struct {
	seq              uint64
	purpose          pinPurpose
	owner            PinOwner
	acquiredUnixNano int64
}

type readerRegistryShard struct {
	seq              atomic.Uint64
	count            atomic.Int32
	purpose          atomic.Uint32
	owner            atomic.Uint32
	_                uint32
	acquiredUnixNano atomic.Int64
	ownerCounts      [pinOwnerCount]atomic.Int32
	_                uint32
}

type ReaderRegistry struct {
	mu sync.Mutex

	metadata       *retainedalloc.Owner
	metadataCharge uint64

	// seqs stores pins by handle index (handle = idx+1).
	// A sequence of math.MaxUint64 indicates a free slot.
	seqs []registryPin
	free []int

	// min caches the lowest pinned seq when dirty=false. When there are no active
	// readers, min is math.MaxUint64.
	min   uint64
	dirty bool

	// Separate mutex/fallback metadata from lock-free fast shards to avoid false
	// sharing with fastShards[0].
	_ [64]byte

	// fast shards keep common steady-state registrations lock-free and distributed
	// across multiple counters.
	fastShards [fastReaderShardCount]readerRegistryShard

	// Separate nextFastShard from fastShards[fastReaderShardCount-1].
	_             [64]byte
	nextFastShard atomic.Uint64
}

func NewReaderRegistry() *ReaderRegistry {
	return &ReaderRegistry{
		min: math.MaxUint64,
	}
}

// Register adds a reader pinned to the given sequence.
// Returns a handle to be used for Unregister. Growth refusal returns zero and
// the original admission error without publishing a pin.
func (r *ReaderRegistry) Register(seq uint64) (int64, error) {
	id, _, err := r.RegisterWithHintAndOwner(seq, registerHintUnset, PinOwnerUnknown)
	return id, err
}

// RegisterWithOwner adds a reader pin tagged with owner for floor telemetry.
func (r *ReaderRegistry) RegisterWithOwner(seq uint64, owner PinOwner) (int64, error) {
	id, _, err := r.RegisterWithHintAndOwner(seq, registerHintUnset, owner)
	return id, err
}

// RegisterWithHint adds a reader pinned to the given sequence and returns both
// the handle and the shard index used for the fast path (if available).
// If hint is negative, a fresh shard hint is chosen. Owned fallback growth is
// admitted before allocation; on refusal the caller must roll back its capture.
func (r *ReaderRegistry) RegisterWithHint(seq uint64, hint int) (int64, int, error) {
	return r.RegisterWithHintAndOwner(seq, hint, PinOwnerUnknown)
}

// RegisterWithHintAndOwner adds a reader pin tagged with owner for floor telemetry.
func (r *ReaderRegistry) RegisterWithHintAndOwner(seq uint64, hint int, owner PinOwner) (int64, int, error) {
	return r.registerWithHint(seq, hint, readerPin, owner, false)
}

// RegisterPageRetention pins pages without claiming that a reader can access
// the logical assets described by them. It uses the same registry and release
// handle as reader pins; MinPinnedSeq includes both purposes.
func (r *ReaderRegistry) RegisterPageRetention(seq uint64) (int64, error) {
	return r.RegisterPageRetentionWithOwner(seq, PinOwnerPageRetention)
}

// RegisterPageRetentionWithOwner pins pages tagged with owner for floor telemetry.
func (r *ReaderRegistry) RegisterPageRetentionWithOwner(seq uint64, owner PinOwner) (int64, error) {
	id, _, err := r.registerWithHint(seq, registerHintUnset, pageRetentionPin, owner, false)
	return id, err
}

// RegisterFastWithHint uses only the registry's existing fixed shard storage.
// It returns zero when all shards hold other sequence/purpose cohorts. Bounded
// callers can refuse admission without growing the fallback seqs/free arrays.
func (r *ReaderRegistry) RegisterFastWithHint(seq uint64, hint int) (int64, int) {
	return r.RegisterFastWithHintAndOwner(seq, hint, PinOwnerUnknown)
}

// RegisterFastWithHintAndOwner uses only fixed shard storage and tags new cohort claims with owner.
func (r *ReaderRegistry) RegisterFastWithHintAndOwner(seq uint64, hint int, owner PinOwner) (int64, int) {
	id, shard, _ := r.registerWithHint(seq, hint, readerPin, owner, true)
	return id, shard
}

func (r *ReaderRegistry) registerWithHint(seq uint64, hint int, purpose pinPurpose, owner PinOwner, fastOnly bool) (int64, int, error) {
	if hint < 0 {
		hint = int(r.nextFastShard.Add(1)-1) & fastReaderShardMask
	} else {
		hint &= fastReaderShardMask
	}

	// Joining an already-published sequence/purpose cohort cannot lower either
	// minimum. First publication can, so serialize it with both minimum scans.
	if id := r.tryJoinFastForPurpose(seq, hint, purpose, owner); id != 0 {
		return id, hint, nil
	}

	// Probe a bounded neighbor window lock-free before touching r.mu so parallel
	// readers sharing a sequence stay lock-free when their hinted shard is
	// momentarily empty, without collapsing all traffic onto a single shard.
	const lockFreeProbeWindow = 4
	for i := 1; i < lockFreeProbeWindow; i++ {
		idx := (hint + i) & fastReaderShardMask
		if id := r.tryJoinFastForPurpose(seq, idx, purpose, owner); id != 0 {
			return id, idx, nil
		}
	}

	// If r.mu is currently held (e.g. by another claimer or a MinPinnedSeq scan),
	// scan the remaining shards lock-free before blocking: joining any active
	// matching cohort is linearizable and cannot lower either minimum.
	if !r.mu.TryLock() {
		for i := lockFreeProbeWindow; i < fastReaderShardCount; i++ {
			idx := (hint + i) & fastReaderShardMask
			if id := r.tryJoinFastForPurpose(seq, idx, purpose, owner); id != 0 {
				return id, idx, nil
			}
		}
		r.mu.Lock()
	}
	defer r.mu.Unlock()

	// For ordinary growable reader pins, prefer claiming the hinted shard when it
	// is empty so parallel readers spread across multiple shards instead of
	// collapsing onto a single active shard. Bounded (fastOnly) and page-retention
	// pins continue to coalesce onto existing cohorts first to preserve full
	// FastReaderShardCount distinct-cohort capacity.
	if purpose == readerPin && !fastOnly {
		if id := r.tryClaimFastForPurpose(seq, hint, purpose, owner); id != 0 {
			return id, hint, nil
		}
	}

	for i := 0; i < fastReaderShardCount; i++ {
		idx := (hint + i) & fastReaderShardMask
		if id := r.tryJoinFastForPurpose(seq, idx, purpose, owner); id != 0 {
			return id, idx, nil
		}
	}
	for i := 0; i < fastReaderShardCount; i++ {
		idx := (hint + i) & fastReaderShardMask
		if id := r.tryClaimFastForPurpose(seq, idx, purpose, owner); id != 0 {
			return id, idx, nil
		}
	}
	if fastOnly {
		return 0, registerHintUnset, nil
	}

	var idx int
	if n := len(r.free); n > 0 {
		idx = r.free[n-1]
		r.free = r.free[:n-1]
	} else {
		idx = len(r.seqs)
		if idx == cap(r.seqs) {
			if err := r.growFallbackLocked(); err != nil {
				return 0, registerHintUnset, err
			}
		}
		r.seqs = append(r.seqs, registryPin{seq: math.MaxUint64})
	}
	r.seqs[idx] = registryPin{seq: seq, purpose: purpose, owner: owner, acquiredUnixNano: time.Now().UnixNano()}
	if seq < r.min {
		r.min = seq
	}
	return int64(idx + 1), registerHintUnset, nil
}

// Unregister removes a reader without allocating. Slow free-slot capacity was
// admitted and allocated with the corresponding sequence-slot capacity.
func (r *ReaderRegistry) Unregister(id int64) {
	if id < 0 {
		raw := int(-id - 1)
		shard := raw & 0xff
		owner := normalizePinOwner(PinOwner(raw >> 8))
		if shard < 0 || shard >= fastReaderShardCount {
			return
		}
		if oc := r.fastShards[shard].ownerCounts[owner].Add(-1); oc < 0 {
			r.fastShards[shard].ownerCounts[owner].Store(0)
		}
		c := r.fastShards[shard].count.Add(-1)
		if c >= 0 {
			return
		}
		// Safety: avoid underflow if an invalid or duplicate id is observed.
		r.fastShards[shard].count.Store(0)
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if id <= 0 {
		return
	}
	idx := int(id - 1)
	if idx < 0 || idx >= len(r.seqs) {
		return
	}
	old := r.seqs[idx].seq
	if old == math.MaxUint64 {
		return
	}
	r.seqs[idx] = registryPin{seq: math.MaxUint64}
	r.free = append(r.free, idx)
	if old == r.min {
		r.dirty = true
	}
}

// MinPinnedSeq returns the lowest sequence number pinned for either purpose.
// If no pins are active, it returns MaxUint64. Reuse and pruning use this minimum.
func (r *ReaderRegistry) MinPinnedSeq() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()

	fastMin := r.loadFastMin()

	if !r.dirty {
		if fastMin < r.min {
			return fastMin
		}
		return r.min
	}

	min := uint64(math.MaxUint64)
	for _, pin := range r.seqs {
		if pin.seq < min {
			min = pin.seq
		}
	}
	r.min = min
	r.dirty = false
	if fastMin < min {
		return fastMin
	}
	return min
}

// MinReaderPinnedSeq excludes only explicitly page-retention-only pins. Existing
// reader-capable registrations, including recoverable-root captures, still count.
func (r *ReaderRegistry) MinReaderPinnedSeq() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()

	min := r.loadFastMinForPurpose(true)
	for _, pin := range r.seqs {
		if pin.purpose == readerPin && pin.seq < min {
			min = pin.seq
		}
	}
	return min
}

func (r *ReaderRegistry) loadFastMin() uint64 {
	return r.loadFastMinForPurpose(false)
}

func (r *ReaderRegistry) loadFastMinForPurpose(readersOnly bool) uint64 {
	min := uint64(math.MaxUint64)
	for i := range r.fastShards {
		// Read seq before count to bias races toward a conservative (lower)
		// min rather than a potentially over-optimistic recycled seq value.
		seq := r.fastShards[i].seq.Load()
		if r.fastShards[i].count.Load() <= 0 {
			continue
		}
		if readersOnly && pinPurpose(r.fastShards[i].purpose.Load()) != readerPin {
			continue
		}
		if seq < min {
			min = seq
		}
	}
	return min
}

func normalizePinOwner(owner PinOwner) PinOwner {
	if owner >= pinOwnerCount {
		return PinOwnerUnknown
	}
	return owner
}

func makeFastHandle(shard int, owner PinOwner) int64 {
	owner = normalizePinOwner(owner)
	return int64(-1 - (shard | (int(owner) << 8)))
}

func (r *ReaderRegistry) tryAcquireFast(seq uint64, hint int) int64 {
	if id := r.tryJoinFast(seq, hint); id != 0 {
		return id
	}
	return r.tryClaimFast(seq, hint)
}

func (r *ReaderRegistry) tryJoinFast(seq uint64, shard int) int64 {
	return r.tryJoinFastForPurpose(seq, shard, readerPin, PinOwnerUnknown)
}

func (r *ReaderRegistry) tryJoinFastForPurpose(seq uint64, shard int, purpose pinPurpose, owner PinOwner) int64 {
	owner = normalizePinOwner(owner)
	s := &r.fastShards[shard]
	c := s.count.Load()
	if c <= 0 || c >= math.MaxInt32 {
		return 0
	}
	if s.seq.Load() != seq || pinPurpose(s.purpose.Load()) != purpose {
		return 0
	}

	for {
		if s.count.CompareAndSwap(c, c+1) {
			if s.seq.Load() == seq && pinPurpose(s.purpose.Load()) == purpose {
				s.ownerCounts[owner].Add(1)
				return makeFastHandle(shard, owner)
			}
			s.count.Add(-1)
			return 0
		}
		c = s.count.Load()
		if c <= 0 || c >= math.MaxInt32 {
			return 0
		}
	}
}

func (r *ReaderRegistry) tryClaimFast(seq uint64, shard int) int64 {
	return r.tryClaimFastForPurpose(seq, shard, readerPin, PinOwnerUnknown)
}

func (r *ReaderRegistry) tryClaimFastForPurpose(seq uint64, shard int, purpose pinPurpose, owner PinOwner) int64 {
	owner = normalizePinOwner(owner)
	// Only the goroutine that wins this CAS is allowed to publish a new seq for
	// the shard. This prevents claim losers from overwriting an active shard seq.
	if !r.fastShards[shard].count.CompareAndSwap(0, -1) {
		return r.tryJoinFastForPurpose(seq, shard, purpose, owner)
	}

	// Publish cohort fields before making the counter positive. First claims
	// hold mu, so minimum/telemetry scans cannot mix fields from recycled pins.
	r.fastShards[shard].seq.Store(seq)
	r.fastShards[shard].purpose.Store(uint32(purpose))
	r.fastShards[shard].owner.Store(uint32(owner))
	for i := range r.fastShards[shard].ownerCounts {
		r.fastShards[shard].ownerCounts[i].Store(0)
	}
	r.fastShards[shard].ownerCounts[owner].Store(1)
	r.fastShards[shard].acquiredUnixNano.Store(time.Now().UnixNano())
	r.fastShards[shard].count.Store(1)
	return makeFastHandle(shard, owner)
}

// PinFloorSnapshot reports the lowest active pin sequence across fast shards
// and fallback slots, plus active pin count, owner, and age relative to nowUnixNano.
func (r *ReaderRegistry) PinFloorSnapshot(nowUnixNano int64) PinFloorSnapshot {
	out := PinFloorSnapshot{MinPinnedSeq: math.MaxUint64}
	if r == nil {
		return out
	}
	if nowUnixNano <= 0 {
		nowUnixNano = time.Now().UnixNano()
	}
	var oldestNS int64
	consider := func(seq uint64, owner PinOwner, acqNS int64) {
		if seq < out.MinPinnedSeq || (seq == out.MinPinnedSeq && acqNS > 0 && (oldestNS == 0 || acqNS < oldestNS)) {
			out.MinPinnedSeq = seq
			out.OldestPinOwner = owner
			oldestNS = acqNS
		}
	}
	r.mu.Lock()
	for i := range r.fastShards {
		seq := r.fastShards[i].seq.Load()
		c := r.fastShards[i].count.Load()
		if c <= 0 {
			continue
		}
		out.ActivePins += uint64(c)
		shardOwner := normalizePinOwner(PinOwner(r.fastShards[i].owner.Load()))
		if r.fastShards[i].ownerCounts[shardOwner].Load() <= 0 {
			for o := PinOwner(0); o < pinOwnerCount; o++ {
				if r.fastShards[i].ownerCounts[o].Load() > 0 {
					shardOwner = o
					break
				}
			}
		}
		consider(seq, shardOwner, r.fastShards[i].acquiredUnixNano.Load())
	}
	for _, pin := range r.seqs {
		if pin.seq == math.MaxUint64 {
			continue
		}
		out.ActivePins++
		consider(pin.seq, pin.owner, pin.acquiredUnixNano)
	}
	r.mu.Unlock()
	if out.MinPinnedSeq != math.MaxUint64 && oldestNS > 0 && nowUnixNano > oldestNS {
		out.OldestPinAge = time.Duration(nowUnixNano - oldestNS)
	}
	return out
}
