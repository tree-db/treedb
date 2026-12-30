package txnhistory

import (
	"hash/maphash"
	"math"
	"math/bits"
	"sync"
	"sync/atomic"
)

const (
	latestShardCount    = 16
	shardedLatestMinCap = 512 // rings <= 256 use 1 shard; rings >= 512 use 16 shards
)

// latestShard holds cache-line-isolated metadata for one contiguous partition
// of History.index. Keeping each count on its own 64B line eliminates false
// sharing during shard-parallel indexing.
type latestShard struct {
	count uint32
	_     [60]byte
}

// ParallelRunner executes fn(0..numTasks-1), optionally fanning out across
// worker goroutines. Its signature matches caching.cowWaveWorkerPool.Run.
type ParallelRunner func(numTasks, totalWork int, fn func(taskIdx int))

type latestParallelItem struct {
	tagHomeNS uint64
	recSlot   int32
	_         int32
}

type latestParallelScratch struct {
	items  []latestParallelItem
	sorted []latestParallelItem
}

var latestParallelScratchPool = sync.Pool{
	New: func() any {
		return &latestParallelScratch{}
	},
}

func (j *History) initLatestShards(n int) {
	indexLen := 2 * n
	if n < shardedLatestMinCap {
		j.numShards = 1
		j.shardMask = uint32(indexLen - 1)
		j.shardShift = uint8(bits.TrailingZeros(uint(indexLen)))
		return
	}
	shardCap := indexLen / latestShardCount
	j.numShards = latestShardCount
	j.shardMask = uint32(shardCap - 1)
	j.shardShift = uint8(bits.TrailingZeros(uint(shardCap)))
}

// convertToSingleShard collapses the 16-shard index into a single open-addressed
// table over the existing j.index backing slice in place (zero allocations, zero
// FIFO evictions). Called only on the rare adversarial skew event where one
// shard reaches shardMask live entries while the global ring still has room.
func (j *History) convertToSingleShard() {
	if j.numShards <= 1 {
		return
	}
	index := j.index
	indexMask := uint32(len(index) - 1)
	clear(index)
	clear(j.shards[:])
	j.numShards = 1
	j.shardMask = indexMask
	j.shardShift = uint8(bits.TrailingZeros(uint(len(index))))

	recordMask := len(j.records) - 1
	var cachedNS Namespace
	var cachedNSID uint16
	var cachedNSHash uint64
	hasCachedNS := false
	var count uint32
	for k := 0; k < j.count; k++ {
		slot := (j.head + k) & recordMask
		rec := &j.records[slot]
		if rec.rangeEffect || rec.barrier || rec.indexSlot < 0 {
			continue
		}
		if !hasCachedNS || rec.namespace != cachedNS {
			cachedNS = rec.namespace
			cachedNSID, cachedNSHash, _ = j.lookupNamespace(rec.namespace)
			hasCachedNS = true
		}
		fullHash := maphash.String(j.seed, rec.key) ^ cachedNSHash
		home := uint32(fullHash) & indexMask
		wantTagHomeNS := packLatestTagHomeNS(home, fullHash, cachedNSID)
		i := home
		for index[i].seq != 0 {
			i = (i + 1) & indexMask
		}
		index[i] = latest{
			key:  rec.key,
			seq:  rec.seq,
			meta: packLatestMeta(wantTagHomeNS, int32(slot)),
		}
		rec.indexSlot = int32(i)
		count++
	}
	j.shards[0].count = count
	j.points = int(count)
}

// ValidateDependenciesParallel validates dependencies against the History using
// run to fan out read-only checks across disjoint dependency slices. Its result
// and error semantics match DependenciesChanged(start, dependencies) identically,
// including ErrTooOld precedence and first-change-before-invalid ordering.
func (j *History) ValidateDependenciesParallel(start uint64, dependencies []Dependency, run ParallelRunner) (bool, error) {
	if err := j.Check(start); err != nil {
		return false, err
	}
	n := len(dependencies)
	if n == 0 {
		return false, nil
	}
	if j == nil || run == nil || j.numShards <= 1 || n == 1 {
		return j.DependenciesChanged(start, dependencies)
	}

	numTasks := int(j.numShards)
	if n < numTasks {
		numTasks = n
	}
	chunk := (n + numTasks - 1) / numTasks

	// Pack (uint64(idx) << 1) | invalidBit so the lowest index always wins,
	// matching sequential DependenciesChanged even when both changed and
	// invalid entries appear in dependencies.
	var firstEvent atomic.Uint64
	firstEvent.Store(math.MaxUint64)
	record := func(val uint64) {
		for {
			cur := firstEvent.Load()
			if val >= cur || firstEvent.CompareAndSwap(cur, val) {
				return
			}
		}
	}

	run(numTasks, n, func(taskIdx int) {
		lo := taskIdx * chunk
		if lo >= n {
			return
		}
		hi := lo + chunk
		if hi > n {
			hi = n
		}
		for i := lo; i < hi; i++ {
			if uint64(i)<<1 >= firstEvent.Load() {
				return
			}
			d := dependencies[i]
			switch d.Kind {
			case PointEffect:
				if j.PointChangedIn(start, d.Namespace, d.Key) {
					record(uint64(i) << 1)
					return
				}
			case RangeEffect:
				if j.RangeChangedIn(start, d.Namespace, d.Key, d.End) {
					record(uint64(i) << 1)
					return
				}
			case BarrierEffect, CapacityBarrierEffect:
				if j.RangeChangedIn(start, d.Namespace, nil, nil) {
					record(uint64(i) << 1)
					return
				}
			default:
				record((uint64(i) << 1) | 1)
				return
			}
		}
	})

	ev := firstEvent.Load()
	if ev == math.MaxUint64 {
		return false, nil
	}
	if ev&1 != 0 {
		return false, ErrInvalidEffect
	}
	return true, nil
}

// IndexPreparedParallel consumes prepared once (like Install) and inserts
// non-bulk point effects into disjoint shards of History.index in parallel via
// run, while preserving a single FIFO mutation ring, namespace table, and
// atomic Install semantics. Bulk, inline, single-shard, and nil-runner cases
// delegate directly to Install.
func (j *History) IndexPreparedParallel(p Prepared, seq uint64, run ParallelRunner) bool {
	if p.history != j || !p.Valid() {
		return false
	}
	if run == nil || j.numShards <= 1 || j.pending.inline {
		return j.Install(p, seq)
	}

	var pointCount int
	totalEffects := len(j.pending.effects)
	if j.pending.prebuilt != nil {
		pointCount = j.pending.prebuilt.pointCount
		totalEffects = j.pending.prebuilt.effectCount()
	} else if j.pending.allPoints {
		pointCount = totalEffects
	} else {
		pointCount = totalEffects
		for pointCount > 0 && (j.pending.effects[pointCount-1].rangeEffect || j.pending.effects[pointCount-1].barrier) {
			pointCount--
		}
	}

	needBulkSlot := pointCount >= bulkPointChunkThreshold && len(j.bulkChunks) > 0
	if needBulkSlot || pointCount < 2 {
		return j.Install(p, seq)
	}

	if j.count > 0 && (j.logicalCount+totalEffects > len(j.records) || j.count+totalEffects > len(j.records) || j.bytes > j.maxBytes-j.pending.bytes) {
		j.evictForInstall(totalEffects, totalEffects, j.pending.bytes, false)
	}

	pb := j.pending.prebuilt
	compact := pb != nil && pb.compactPoints != nil

	// Acquire pointer-free scratch (stack for small batches, pooled for larger).
	var stackItems [64]latestParallelItem
	var stackSorted [64]latestParallelItem
	var items, sorted []latestParallelItem
	if pointCount <= len(stackItems) {
		items = stackItems[:pointCount]
		sorted = stackSorted[:pointCount]
	} else {
		sc := latestParallelScratchPool.Get().(*latestParallelScratch)
		if cap(sc.items) < pointCount {
			sc.items = make([]latestParallelItem, pointCount)
		} else {
			sc.items = sc.items[:pointCount]
		}
		if cap(sc.sorted) < pointCount {
			sc.sorted = make([]latestParallelItem, pointCount)
		} else {
			sc.sorted = sc.sorted[:pointCount]
		}
		items = sc.items
		sorted = sc.sorted
		defer latestParallelScratchPool.Put(sc)
	}

	indexMask := uint32(len(j.index) - 1)
	shardMask := j.shardMask
	shardShift := j.shardShift
	shardCap := int(shardMask) + 1
	var shardCounts [latestShardCount]uint32

	// Serial pre-pass: intern namespaces before writing records (internNamespace
	// may compact namespaces or evict oldest FIFO records when saturated).
	// If compaction ran mid-pass, re-encode items so every tagHomeNS carries the
	// post-compaction nsID.
	for attempt := 0; ; attempt++ {
		clear(shardCounts[:])
		compBefore := j.nsCompactions
		var cachedNS Namespace
		var cachedNSID uint16
		var cachedNSHash uint64
		hasCachedNS := false
		for idx := 0; idx < pointCount; idx++ {
			var e effect
			if compact {
				e = pb.effectAt(idx)
			} else {
				e = j.pending.effects[idx]
			}
			if !hasCachedNS || e.namespace != cachedNS {
				cachedNS = e.namespace
				cachedNSID, cachedNSHash = j.internNamespace(e.namespace)
				hasCachedNS = true
			}
			fullHash := maphash.String(j.seed, e.key) ^ cachedNSHash
			globalHome := uint32(fullHash) & indexMask
			shardIdx := globalHome >> shardShift
			shardCounts[shardIdx]++
			items[idx] = latestParallelItem{
				tagHomeNS: packLatestTagHomeNS(globalHome, fullHash, cachedNSID),
			}
		}
		if j.nsCompactions == compBefore {
			break
		}
		if attempt >= 1 {
			return j.Install(p, seq)
		}
	}

	// Never speculatively evict based on the conservative count+shardCounts
	// upper bound (which treats overwrites as inserts). When any shard could
	// exceed its max occupancy (shardMask, leaving 1 empty sentinel slot), fall
	// back to serial Install whose probe distinguishes overwrites from inserts
	// and only evicts when actually necessary.
	for s := 0; s < latestShardCount; s++ {
		if shardCounts[s] > 0 && shardCounts[s] > shardMask-j.shards[s].count {
			return j.Install(p, seq)
		}
	}

	if compact {
		pb.arenaLeaked.Store(true)
	}

	recordMask := len(j.records) - 1
	end := (j.head + j.count + totalEffects - 1) & recordMask
	j.bytes += j.pending.bytes

	for idx := 0; idx < pointCount; idx++ {
		var e effect
		if compact {
			e = pb.effectAt(idx)
		} else {
			e = j.pending.effects[idx]
		}
		slot := (j.head + j.count) & recordMask
		j.records[slot] = mutation{effect: e, seq: seq, chunkEnd: end, indexSlot: -1}
		j.count++
		j.logicalCount++
		items[idx].recSlot = int32(slot)
	}
	for idx := pointCount; idx < totalEffects; idx++ {
		var e effect
		if compact {
			e = pb.effectAt(idx)
		} else {
			e = j.pending.effects[idx]
		}
		slot := (j.head + j.count) & recordMask
		j.records[slot] = mutation{effect: e, seq: seq, chunkEnd: end, indexSlot: -1}
		j.count++
		j.logicalCount++
		if e.barrier {
			if e.namespace == (Namespace{}) {
				j.barrierSeq = seq
			}
			j.rangeSeq = seq
			switch e.barrierReason {
			case barrierEffectCapacity:
				j.barriers.EffectCapacity++
			case barrierByteCapacity:
				j.barriers.ByteCapacity++
			case barrierLogicalReplacement:
				j.barriers.LogicalReplacement++
			}
		} else if e.rangeEffect {
			j.ranges++
			j.rangeSeq = seq
		}
	}

	j.records[end].releaseBytes = j.pending.bytes
	j.records[end].lease = j.pending.lease
	j.clearPending(false)

	// Build CSR shard offsets preserving ascending batch order inside each shard.
	var shardStarts [latestShardCount]uint32
	var shardWrite [latestShardCount]uint32
	var activeShards [latestShardCount]uint32
	activeCount := 0
	var cursor uint32
	for s := 0; s < latestShardCount; s++ {
		shardStarts[s] = cursor
		shardWrite[s] = cursor
		if shardCounts[s] > 0 {
			activeShards[activeCount] = uint32(s)
			activeCount++
			cursor += shardCounts[s]
		}
	}
	for idx := 0; idx < pointCount; idx++ {
		it := items[idx]
		s := uint32(it.tagHomeNS&latestHomeMask) >> shardShift
		pos := shardWrite[s]
		sorted[pos] = it
		shardWrite[s] = pos + 1
	}

	var shardAdded [latestShardCount]int
	run(activeCount, pointCount, func(taskIdx int) {
		s := activeShards[taskIdx]
		base := int(s) << shardShift
		slots := j.index[base : base+shardCap]
		lo := shardStarts[s]
		hi := lo + shardCounts[s]
		added := 0
		for pIdx := lo; pIdx < hi; pIdx++ {
			it := sorted[pIdx]
			recSlot := it.recSlot
			key := j.records[recSlot].key
			wantTagHomeNS := it.tagHomeNS
			i := uint32(wantTagHomeNS) & shardMask
			for {
				ent := &slots[i]
				if ent.seq == 0 {
					added++
					j.shards[s].count++
					break
				}
				if ent.meta&latestTagHomeNSMask == wantTagHomeNS && ent.key == key {
					j.records[ent.recordSlot()].indexSlot = -1
					break
				}
				i = (i + 1) & shardMask
			}
			slots[i] = latest{
				key:  key,
				seq:  seq,
				meta: packLatestMeta(wantTagHomeNS, recSlot),
			}
			j.records[recSlot].indexSlot = int32(base + int(i))
		}
		shardAdded[s] = added
	})

	for i := 0; i < activeCount; i++ {
		j.points += shardAdded[activeShards[i]]
	}
	return true
}
