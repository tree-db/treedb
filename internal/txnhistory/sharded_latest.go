package txnhistory

import (
	"hash/maphash"
	"math"
	"math/bits"
	"sync/atomic"
)

const (
	latestShardCount    = 16
	shardedLatestMinCap = 512 // rings <= 256 use 1 shard; rings >= 512 use 16 shards
)

// latestShard holds cache-line-isolated metadata for one contiguous partition
// of History.index.
type latestShard struct {
	count uint32
	_     [60]byte
}

// ParallelRunner executes fn(0..numTasks-1), optionally fanning out across
// worker goroutines. Its signature matches caching.cowWaveWorkerPool.Run.
type ParallelRunner func(numTasks, totalWork int, fn func(taskIdx int))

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
//
// Pass 1 temporarily stores a 1-based next-slot jump pointer in latest.seq for
// path-compressed probing (O(N α(N)) worst case even when all keys collide at
// the same home slot), and Pass 2 restores each entry's real sequence number.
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
		p := home
		for index[p].seq != 0 {
			p = uint32(index[p].seq - 1)
		}
		empty := p
		// 1-based jump pointer keeps seq non-zero even when meta == 0
		// (home == 0, tag == 0, nsID == 0, slot == 0) or next wraps to 0.
		next := uint64((empty+1)&indexMask) + 1
		index[empty] = latest{
			key:  rec.key,
			seq:  next,
			meta: packLatestMeta(wantTagHomeNS, int32(slot)),
		}
		for q := home; q != empty; {
			nxt := uint32(index[q].seq - 1)
			index[q].seq = next
			q = nxt
		}
		rec.indexSlot = int32(empty)
		count++
	}
	for k := 0; k < j.count; k++ {
		slot := (j.head + k) & recordMask
		rec := &j.records[slot]
		if rec.rangeEffect || rec.barrier || rec.indexSlot < 0 {
			continue
		}
		index[rec.indexSlot].seq = rec.seq
	}
	j.shards[0].count = count
	j.points = int(count)
}

// ValidateDependenciesParallel validates dependencies against the History using
// run to fan out read-only checks across disjoint dependency slices. Its result
// and error semantics match DependenciesChanged(start, dependencies) identically,
// including nil-History handling, ErrTooOld precedence, and first-change-before-invalid ordering.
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
