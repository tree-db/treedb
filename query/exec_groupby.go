package query

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/big"
	"sync"
	"sync/atomic"
	"unsafe"
)

const (
	groupTableInitialCap          = 64
	groupTableDefaultPreSizeCap   = 256
	groupTableLoadNum             = 7
	groupTableLoadDen             = 10
	maxPooledArenaGroupTableBytes = 8 << 20
)

type arenaGroupTableBufs struct {
	buckets   []groupBucket
	entries   []groupEntry
	aggs      []aggState
	aggExtras []aggExtra
}

func (b *arenaGroupTableBufs) approxBytes() int64 {
	return int64(len(b.buckets))*groupBucketSize +
		int64(cap(b.entries))*groupEntrySize +
		int64(cap(b.aggs))*aggStateSize +
		int64(cap(b.aggExtras))*aggExtraSize
}

var arenaGroupTablePool sync.Pool // *arenaGroupTableBufs

type groupBucket struct {
	hash     uint64
	occupied bool
	entryIdx int32
}

const (
	aggFlagHasFloat uint8 = 1 << iota
	aggFlagHasVal
)

// aggExtra holds non-scalar aggregate state (Min/Max/First/Last/CountDistinct/Push/AddToSet)
// and overflow-only sumBig in a side slice so the hot aggState remains 24 bytes and pointer-free.
type aggExtra struct {
	sumBig   *big.Int         // allocated only on int64 overflow for exact integer subtotals
	val      Value            // Min, Max, First, Last
	elems    []Value          // CountDistinct, Push, AddToSet
	elemHash map[uint64][]int // hash -> indices in elems (only allocated for CountDistinct/AddToSet)
}

// aggState is a compact 24-byte pointer-free aggregate accumulator.
type aggState struct {
	count    int64
	sumBits  uint64 // int64 bits when !hasFloat; math.Float64bits when hasFloat
	extraIdx int32  // index into arenaGroupTable.aggExtras, or -1 if unused
	op       AggOp
	flags    uint8
}

func (s *aggState) hasFloat() bool        { return s.flags&aggFlagHasFloat != 0 }
func (s *aggState) setHasFloat()          { s.flags |= aggFlagHasFloat }
func (s *aggState) hasVal() bool          { return s.flags&aggFlagHasVal != 0 }
func (s *aggState) setHasVal()            { s.flags |= aggFlagHasVal }
func (s *aggState) sumInt() int64         { return int64(s.sumBits) }
func (s *aggState) setSumInt(v int64)     { s.sumBits = uint64(v) }
func (s *aggState) addSumInt(v int64)     { s.sumBits = uint64(int64(s.sumBits) + v) }
func (s *aggState) sumFloat() float64     { return math.Float64frombits(s.sumBits) }
func (s *aggState) setSumFloat(v float64) { s.sumBits = math.Float64bits(v) }

type groupEntry struct {
	hash uint64
	keys []Value
}

const (
	groupBucketSize = int64(unsafe.Sizeof(groupBucket{}))
	groupEntrySize  = int64(unsafe.Sizeof(groupEntry{}))
	aggStateSize    = int64(unsafe.Sizeof(aggState{}))
	aggExtraSize    = int64(unsafe.Sizeof(aggExtra{}))

	// distinctElemHashInitBytes conservatively accounts for make(map[uint64][]int, 8)
	// header, directory, and initial 8-slot group/bucket.
	distinctElemHashInitBytes int64 = 384
	// distinctElemHashEntryBytes accounts for one uint64 -> []int map slot
	// (8B key + 24B slice header = 32B), Go map load-factor / doubling overhead,
	// SwissTable ctrl metadata, and the separate heap backing for []int{newIdx}.
	distinctElemHashEntryBytes int64 = 128
	distinctElemIdxSlotBytes   int64 = int64(unsafe.Sizeof(int(0)))
	// cb1b2AggBigIntBytes conservatively accounts for an overflow-only *big.Int
	// struct and its small word slice backing in aggExtra.sumBig.
	cb1b2AggBigIntBytes int64 = 96
)

// arenaGroupTable is a worker-local, open-addressed hash table backed by
// ByteArena and ValueArena for zero-per-row-allocation GROUP BY execution.
type arenaGroupTable struct {
	semantics           NullSemantics
	exactIntSumString   bool
	keyCount            int
	aggSpecs            []compiledAggSpec
	buckets             []groupBucket
	entries             []groupEntry
	aggs                []aggState
	aggExtras           []aggExtra
	byteArena           *ByteArena
	valArena            *ValueArena
	maxMemBytes         int64
	extraBytes          int64 // tracks buckets + entries + aggs + aggExtras + distinct/push overhead
	sharedMem           *atomic.Int64
	accountedBytes      int64
	cb1b2InAtomicUpdate bool
}

func aggOpUsesExtra(op AggOp) bool {
	switch op {
	case AggMin, AggMax, AggFirst, AggLast, AggCountDistinct, AggPush, AggAddToSet:
		return true
	default:
		return false
	}
}

func (t *arenaGroupTable) extraAggsPerGroup() int {
	n := 0
	for i := range t.aggSpecs {
		if aggOpUsesExtra(t.aggSpecs[i].op) {
			n++
		}
	}
	return n
}

func newArenaGroupTable(
	keyCount int,
	aggSpecs []compiledAggSpec,
	semantics NullSemantics,
	byteArena *ByteArena,
	valArena *ValueArena,
	maxMemBytes int64,
	sharedMem *atomic.Int64,
) (*arenaGroupTable, error) {
	return newArenaGroupTableWithPool(keyCount, aggSpecs, semantics, byteArena, valArena, maxMemBytes, sharedMem, &arenaGroupTablePool)
}

func newArenaGroupTableWithPool(
	keyCount int,
	aggSpecs []compiledAggSpec,
	semantics NullSemantics,
	byteArena *ByteArena,
	valArena *ValueArena,
	maxMemBytes int64,
	sharedMem *atomic.Int64,
	pool *sync.Pool,
) (*arenaGroupTable, error) {
	t := &arenaGroupTable{
		semantics:   semantics,
		keyCount:    keyCount,
		aggSpecs:    aggSpecs,
		byteArena:   byteArena,
		valArena:    valArena,
		maxMemBytes: maxMemBytes,
		sharedMem:   sharedMem,
	}
	if keyCount > 0 {
		if p := pool.Get(); p != nil {
			bufs := p.(*arenaGroupTableBufs)
			pooledCapBytes := bufs.approxBytes()
			bucketBytes := int64(len(bufs.buckets)) * groupBucketSize
			if len(bufs.buckets) >= groupTableInitialCap &&
				(maxMemBytes <= 0 || (pooledCapBytes*4 <= maxMemBytes && t.checkMemory(pooledCapBytes) == nil)) {
				t.buckets = bufs.buckets
				t.entries = bufs.entries[:0]
				t.aggs = bufs.aggs[:0]
				t.aggExtras = bufs.aggExtras[:0]
				t.extraBytes = bucketBytes
				if err := t.commitMemory(); err != nil {
					t.releaseMemoryToPool(pool)
					return nil, err
				}
				return t, nil
			}
			// Pooled buffer is too large for this query's tight memory budget; return it.
			pool.Put(bufs)
		}
	}
	initBuckets := groupTableInitialCap
	if keyCount == 0 {
		initBuckets = 4
	} else if maxMemBytes <= 0 || maxMemBytes >= 4<<20 {
		initBuckets = groupTableDefaultPreSizeCap
	}
	bucketBytes := int64(initBuckets) * groupBucketSize
	if err := t.checkMemory(bucketBytes); err != nil {
		return nil, err
	}
	t.buckets = make([]groupBucket, initBuckets)
	t.extraBytes = bucketBytes
	if keyCount > 0 {
		initEntries := (initBuckets * groupTableLoadNum) / groupTableLoadDen
		extraPerGroup := t.extraAggsPerGroup()
		perEntryBytes := groupEntrySize + int64(len(aggSpecs))*aggStateSize + int64(extraPerGroup)*aggExtraSize
		if maxMemBytes > 0 {
			avail := t.remainingMemoryBudget()
			if avail <= 0 || perEntryBytes <= 0 {
				initEntries = 0
			} else if maxPreEntries := int((avail / 4) / perEntryBytes); maxPreEntries < initEntries {
				initEntries = maxPreEntries
			}
		}
		if initEntries > 0 {
			preBytes := int64(initEntries) * perEntryBytes
			if t.checkMemory(preBytes) == nil {
				t.entries = make([]groupEntry, 0, initEntries)
				if len(aggSpecs) > 0 {
					t.aggs = make([]aggState, 0, initEntries*len(aggSpecs))
					if extraPerGroup > 0 {
						t.aggExtras = make([]aggExtra, 0, initEntries*extraPerGroup)
					}
				}
			}
		}
	}
	if err := t.commitMemory(); err != nil {
		t.releaseMemoryToPool(pool)
		return nil, err
	}
	return t, nil
}

func (t *arenaGroupTable) unusedPreallocBytes() int64 {
	var b int64
	if rem := cap(t.entries) - len(t.entries); rem > 0 {
		b += int64(rem) * groupEntrySize
	}
	if rem := cap(t.aggs) - len(t.aggs); rem > 0 {
		b += int64(rem) * aggStateSize
	}
	if rem := cap(t.aggExtras) - len(t.aggExtras); rem > 0 {
		b += int64(rem) * aggExtraSize
	}
	return b
}

func (t *arenaGroupTable) remainingMemoryBudget() int64 {
	if t.maxMemBytes <= 0 {
		return math.MaxInt64
	}
	cur := t.memoryUsed()
	avail := t.maxMemBytes - cur
	if t.sharedMem != nil {
		unaccounted := cur - t.accountedBytes
		if unaccounted < 0 {
			unaccounted = 0
		}
		sharedAvail := t.maxMemBytes - t.sharedMem.Load() - unaccounted
		if sharedAvail < avail {
			avail = sharedAvail
		}
	}
	return avail
}

func (t *arenaGroupTable) memoryUsed() int64 {
	return t.extraBytes + t.unusedPreallocBytes() + t.byteArena.AllocatedBytes() + t.valArena.AllocatedBytes()
}

func (t *arenaGroupTable) checkMemory(delta int64) error {
	if t.maxMemBytes <= 0 {
		return nil
	}
	cur := t.memoryUsed() + delta
	if t.sharedMem != nil {
		diff := cur - t.accountedBytes
		if diff > 0 && t.sharedMem.Load()+diff > t.maxMemBytes {
			return ErrMemoryLimitExceeded
		}
		return nil
	}
	if cur > t.maxMemBytes {
		return ErrMemoryLimitExceeded
	}
	return nil
}

func (t *arenaGroupTable) commitMemory() error {
	cur := t.memoryUsed()
	if t.sharedMem != nil {
		diff := cur - t.accountedBytes
		if diff > 0 {
			t.accountedBytes = cur
			nv := t.sharedMem.Add(diff)
			if t.maxMemBytes > 0 && nv > t.maxMemBytes {
				return ErrMemoryLimitExceeded
			}
		}
		return nil
	}
	if t.maxMemBytes > 0 && cur > t.maxMemBytes {
		return ErrMemoryLimitExceeded
	}
	return nil
}

func (t *arenaGroupTable) ensureAggExtra(st *aggState) (*aggExtra, error) {
	if st.extraIdx >= 0 {
		return &t.aggExtras[st.extraIdx], nil
	}
	if len(t.aggExtras) >= cap(t.aggExtras) {
		if err := t.checkMemory(aggExtraSize); err != nil {
			return nil, err
		}
		newCap := cap(t.aggExtras) * 2
		if newCap < 64 {
			newCap = 64
		}
		if len(t.entries) > newCap {
			newCap = len(t.entries)
		}
		if t.maxMemBytes > 0 {
			maxExtraCap := len(t.aggExtras) + 1
			if avail := t.remainingMemoryBudget(); avail > aggExtraSize {
				if budgetCap := len(t.aggExtras) + int(avail/(aggExtraSize*2)); budgetCap > maxExtraCap {
					maxExtraCap = budgetCap
				}
			}
			if newCap > maxExtraCap {
				newCap = maxExtraCap
			}
		}
		if newCap <= len(t.aggExtras) {
			newCap = len(t.aggExtras) + 1
		}
		grown := make([]aggExtra, len(t.aggExtras), newCap)
		copy(grown, t.aggExtras)
		t.aggExtras = grown
	}
	idx := int32(len(t.aggExtras))
	t.aggExtras = append(t.aggExtras, aggExtra{})
	st.extraIdx = idx
	t.extraBytes += aggExtraSize
	if err := t.commitMemory(); err != nil {
		return nil, err
	}
	return &t.aggExtras[idx], nil
}

func (t *arenaGroupTable) growTo(newCap int) error {
	if newCap < groupTableInitialCap {
		newCap = groupTableInitialCap
	}
	newBucketBytes := int64(newCap) * groupBucketSize
	if err := t.checkMemory(newBucketBytes); err != nil {
		return err
	}
	oldBucketBytes := int64(len(t.buckets)) * groupBucketSize
	newBuckets := make([]groupBucket, newCap)
	mask := uint64(newCap - 1)
	for i := range t.entries {
		h := t.entries[i].hash
		idx := h & mask
		for newBuckets[idx].occupied {
			idx = (idx + 1) & mask
		}
		newBuckets[idx] = groupBucket{
			hash:     h,
			occupied: true,
			entryIdx: int32(i),
		}
	}
	t.buckets = newBuckets
	t.extraBytes += newBucketBytes - oldBucketBytes
	return t.commitMemory()
}

func (t *arenaGroupTable) grow() error {
	return t.growTo(len(t.buckets) * 2)
}

// reserveForMerge opportunistically pre-sizes buckets, entries, and aggs before
// populating a cold table to avoid repeated small doubling reallocations.
//
// When t already holds groups (len(t.entries) > 0), incoming keys frequently
// overlap existing keys (e.g. per-part flushes or worker-table merges); forcing
// len(t.entries)+additionalEntries on every call causes O(P^2 * N) slice copies
// and premature bucket rehashing. Therefore we only pre-size when t is empty
// (or still tiny compared to additionalEntries), and whenever growing slices we
// always grow geometrically (at least 2x existing cap) to preserve O(N) work.
func (t *arenaGroupTable) reserveForMerge(additionalEntries int) {
	_ = t.reserveForMergeChecked(additionalEntries)
}

func (t *arenaGroupTable) reserveForMergeChecked(additionalEntries int) error {
	if t.keyCount == 0 || additionalEntries <= 0 {
		return nil
	}
	curEntries := len(t.entries)
	var targetEntries int
	if curEntries == 0 {
		targetEntries = additionalEntries
	} else if curEntries < 4096 && additionalEntries > curEntries*2 {
		// Incoming batch from a deduplicated source guarantees at least
		// additionalEntries total groups even with 100% overlap of curEntries.
		targetEntries = additionalEntries
	} else {
		// Table is already warm; let insertNewGroupAt / grow() expand on demand
		// only if genuinely new keys push len(t.entries) past capacity.
		return nil
	}

	newCap := len(t.buckets)
	if newCap < groupTableInitialCap {
		newCap = groupTableInitialCap
	}
	for targetEntries*groupTableLoadDen > newCap*groupTableLoadNum {
		newCap *= 2
	}
	if newCap > len(t.buckets) {
		if err := t.growTo(newCap); err != nil {
			return err
		}
	}
	if cap(t.entries) < targetEntries {
		newEntriesCap := targetEntries
		if dbl := cap(t.entries) * 2; dbl > newEntriesCap {
			newEntriesCap = dbl
		}
		numAggs := len(t.aggSpecs)
		computeDelta := func(entriesCap int) (aggsCap int, delta int64) {
			delta = int64(entriesCap-cap(t.entries)) * groupEntrySize
			aggsCap = entriesCap * numAggs
			if numAggs > 0 && cap(t.aggs) < aggsCap {
				delta += int64(aggsCap-cap(t.aggs)) * aggStateSize
			}
			return aggsCap, delta
		}
		newAggsCap, estDelta := computeDelta(newEntriesCap)
		if err := t.checkMemory(estDelta); err != nil {
			if newEntriesCap == targetEntries {
				return err
			}
			newEntriesCap = targetEntries
			newAggsCap, estDelta = computeDelta(newEntriesCap)
			if err := t.checkMemory(estDelta); err != nil {
				return err
			}
		}
		newEntries := make([]groupEntry, len(t.entries), newEntriesCap)
		copy(newEntries, t.entries)
		t.entries = newEntries
		if numAggs > 0 && cap(t.aggs) < newAggsCap {
			newAggs := make([]aggState, len(t.aggs), newAggsCap)
			copy(newAggs, t.aggs)
			t.aggs = newAggs
		}
		if err := t.commitMemory(); err != nil {
			return err
		}
	}
	if extraPerGroup := t.extraAggsPerGroup(); extraPerGroup > 0 {
		targetExtras := targetEntries * extraPerGroup
		if cap(t.aggExtras) < targetExtras {
			newExtrasCap := targetExtras
			if dbl := cap(t.aggExtras) * 2; dbl > newExtrasCap {
				newExtrasCap = dbl
			}
			extraDelta := int64(newExtrasCap-cap(t.aggExtras)) * aggExtraSize
			if err := t.checkMemory(extraDelta); err != nil {
				if newExtrasCap == targetExtras {
					return err
				}
				newExtrasCap = targetExtras
				extraDelta = int64(newExtrasCap-cap(t.aggExtras)) * aggExtraSize
				if err := t.checkMemory(extraDelta); err != nil {
					return err
				}
			}
			newExtras := make([]aggExtra, len(t.aggExtras), newExtrasCap)
			copy(newExtras, t.aggExtras)
			t.aggExtras = newExtras
			if err := t.commitMemory(); err != nil {
				return err
			}
		}
	}
	return nil
}

func (t *arenaGroupTable) keysEqual(a, b []Value) bool {
	if len(a) != len(b) {
		return false
	}
	if len(a) == 1 {
		a0, b0 := a[0], b[0]
		if a0.Kind == b0.Kind {
			switch a0.Kind {
			case KindString:
				return len(a0.Bytes) == len(b0.Bytes) && fastBytesEqualSameLen(a0.Bytes, b0.Bytes)
			case KindBytes:
				return (t.semantics == NullSemanticsSQL || a0.I64 == b0.I64) &&
					len(a0.Bytes) == len(b0.Bytes) && fastBytesEqualSameLen(a0.Bytes, b0.Bytes)
			case KindInt64, KindDateTime:
				return a0.I64 == b0.I64
			case KindUint64:
				return a0.U64 == b0.U64
			case KindBool:
				return a0.Bool == b0.Bool
			case KindNull, KindMissing:
				return true
			}
		}
		return ValuesEqualForGroup(a0, b0, t.semantics)
	}
	for i := range a {
		ai, bi := a[i], b[i]
		if ai.Kind == bi.Kind {
			switch ai.Kind {
			case KindString:
				if len(ai.Bytes) != len(bi.Bytes) || !fastBytesEqualSameLen(ai.Bytes, bi.Bytes) {
					return false
				}
				continue
			case KindBytes:
				if (t.semantics != NullSemanticsSQL && ai.I64 != bi.I64) ||
					len(ai.Bytes) != len(bi.Bytes) || !fastBytesEqualSameLen(ai.Bytes, bi.Bytes) {
					return false
				}
				continue
			case KindInt64, KindDateTime:
				if ai.I64 != bi.I64 {
					return false
				}
				continue
			case KindUint64:
				if ai.U64 != bi.U64 {
					return false
				}
				continue
			case KindBool:
				if ai.Bool != bi.Bool {
					return false
				}
				continue
			case KindNull, KindMissing:
				continue
			}
		}
		if !ValuesEqualForGroup(ai, bi, t.semantics) {
			return false
		}
	}
	return true
}

// findOrCreateGroup looks up keys in the open-addressed table. When the group
// already exists, this performs zero heap allocations.
func (t *arenaGroupTable) findGroup(keys []Value) int {
	if t.keyCount == 0 {
		if len(t.entries) == 1 {
			return 0
		}
		return -1
	}
	if len(t.entries) == 0 {
		return -1
	}
	h := HashValueTuple(keys)
	mask := uint64(len(t.buckets) - 1)
	idx := h & mask
	for {
		b := t.buckets[idx]
		if !b.occupied {
			return -1
		}
		if b.hash == h && t.keysEqual(t.entries[b.entryIdx].keys, keys) {
			return int(b.entryIdx)
		}
		idx = (idx + 1) & mask
	}
}

func (t *arenaGroupTable) currentSumFloat(st *aggState) float64 {
	if st.hasFloat() {
		return st.sumFloat()
	}
	if st.extraIdx >= 0 && t.aggExtras[st.extraIdx].sumBig != nil {
		sf, _ := new(big.Float).SetInt(t.aggExtras[st.extraIdx].sumBig).Float64()
		return sf
	}
	return float64(st.sumInt())
}

func (t *arenaGroupTable) findOrCreateGroup(keys []Value) (int, error) {
	if t.keyCount == 0 {
		if len(t.entries) == 1 {
			return 0, nil
		}
		return t.insertNewGroup(0, nil)
	}
	return t.findOrCreateGroupWithHash(HashValueTuple(keys), keys)
}

func (t *arenaGroupTable) findOrCreateGroupWithHash(h uint64, keys []Value) (int, error) {
	if t.keyCount == 0 {
		if len(t.entries) == 1 {
			return 0, nil
		}
		return t.insertNewGroupAt(0, nil, -1)
	}

	buckets := t.buckets
	entries := t.entries
	mask := uint64(len(buckets) - 1)
	idx := h & mask
	if len(keys) == 1 {
		k0 := keys[0]
		switch k0.Kind {
		case KindString:
			kb := k0.Bytes
			klen := len(kb)
			for {
				b := buckets[idx]
				if !b.occupied {
					break
				}
				if b.hash == h {
					ek := entries[b.entryIdx].keys
					if len(ek) == 1 {
						e0 := ek[0]
						if e0.Kind == KindString && len(e0.Bytes) == klen && fastBytesEqualSameLen(e0.Bytes, kb) {
							return int(b.entryIdx), nil
						}
					}
				}
				idx = (idx + 1) & mask
			}
		case KindInt64:
			ki := k0.I64
			for {
				b := buckets[idx]
				if !b.occupied {
					break
				}
				if b.hash == h {
					ek := entries[b.entryIdx].keys
					if len(ek) == 1 {
						e0 := ek[0]
						if e0.Kind == KindInt64 {
							if e0.I64 == ki {
								return int(b.entryIdx), nil
							}
						} else if ValuesEqualForGroup(e0, k0, t.semantics) {
							return int(b.entryIdx), nil
						}
					}
				}
				idx = (idx + 1) & mask
			}
		default:
			for {
				b := buckets[idx]
				if !b.occupied {
					break
				}
				if b.hash == h && t.keysEqual(entries[b.entryIdx].keys, keys) {
					return int(b.entryIdx), nil
				}
				idx = (idx + 1) & mask
			}
		}
	} else {
		for {
			b := buckets[idx]
			if !b.occupied {
				break
			}
			if b.hash == h && t.keysEqual(entries[b.entryIdx].keys, keys) {
				return int(b.entryIdx), nil
			}
			idx = (idx + 1) & mask
		}
	}

	// Rehash if load factor exceeded before inserting.
	bucketIdx := int(idx)
	if (len(t.entries)+1)*groupTableLoadDen > len(t.buckets)*groupTableLoadNum {
		if err := t.grow(); err != nil {
			return -1, err
		}
		bucketIdx = -1
	}
	return t.insertNewGroupAt(h, keys, bucketIdx)
}

func (t *arenaGroupTable) insertNewGroup(h uint64, keys []Value) (int, error) {
	return t.insertNewGroupAt(h, keys, -1)
}

func (t *arenaGroupTable) insertNewGroupAt(h uint64, keys []Value, bucketIdx int) (int, error) {
	entryDelta := groupEntrySize + int64(len(t.aggSpecs))*aggStateSize
	var checkDelta int64
	if len(t.entries) >= cap(t.entries) {
		checkDelta += groupEntrySize
	}
	if len(t.aggSpecs) > 0 && len(t.aggs)+len(t.aggSpecs) > cap(t.aggs) {
		checkDelta += int64(len(t.aggSpecs)) * aggStateSize
	}
	if checkDelta > 0 {
		if err := t.checkMemory(checkDelta); err != nil {
			return -1, err
		}
	}

	var storedKeys []Value
	if len(keys) > 0 {
		var err error
		storedKeys, err = t.valArena.Alloc(len(keys))
		if err != nil {
			return -1, err
		}
		for i := range keys {
			k := keys[i]
			if k.Kind == KindMissing {
				k = NullValue()
			}
			cv, err := CloneValueInto(k, t.byteArena, t.valArena)
			if err != nil {
				return -1, err
			}
			storedKeys[i] = cv
		}
	}

	for _, spec := range t.aggSpecs {
		t.aggs = append(t.aggs, aggState{op: spec.op, extraIdx: -1})
	}
	entryIdx := len(t.entries)
	t.entries = append(t.entries, groupEntry{
		hash: h,
		keys: storedKeys,
	})
	t.extraBytes += entryDelta

	if t.keyCount > 0 {
		var idx uint64
		if bucketIdx >= 0 {
			idx = uint64(bucketIdx)
		} else {
			mask := uint64(len(t.buckets) - 1)
			idx = h & mask
			for t.buckets[idx].occupied {
				idx = (idx + 1) & mask
			}
		}
		t.buckets[idx] = groupBucket{
			hash:     h,
			occupied: true,
			entryIdx: int32(entryIdx),
		}
	}
	if err := t.commitMemory(); err != nil {
		return -1, err
	}
	return entryIdx, nil
}

// UpdateRow evaluates group keys and aggregates for one row and updates the
// worker-local table. Performs 0 heap allocations on existing groups with
// scalar aggregates.
func (t *arenaGroupTable) UpdateRow(
	tuple []Value,
	meta RowMeta,
	keyExprs []compiledNamedExpr,
	keyScratch []Value,
	rowArena *ByteArena,
) error {
	var entryIdx int
	if len(keyExprs) == 0 {
		if len(t.entries) == 1 {
			entryIdx = 0
		} else {
			var err error
			entryIdx, err = t.insertNewGroup(0, nil)
			if err != nil {
				return err
			}
		}
	} else {
		for i, ke := range keyExprs {
			if ke.fastSlot >= 0 && ke.fastSlot < len(tuple) {
				keyScratch[i] = tuple[ke.fastSlot]
				continue
			}
			v, err := ke.expr.Eval(tuple, meta, rowArena, t.semantics)
			if err != nil {
				return err
			}
			keyScratch[i] = v
		}
		var err error
		entryIdx, err = t.findOrCreateGroup(keyScratch[:len(keyExprs)])
		if err != nil {
			return err
		}
	}

	numAggs := len(t.aggSpecs)
	aggBase := entryIdx * numAggs
	aggs := t.aggs[aggBase : aggBase+numAggs]

	for i := range t.aggSpecs {
		spec := &t.aggSpecs[i]
		st := &aggs[i]
		if spec.op == AggCountStar {
			st.count++
			continue
		}
		switch spec.fastKind {
		case aggFastField:
			if spec.fastSlot < len(tuple) {
				v := tuple[spec.fastSlot]
				if v.Kind == KindInt64 {
					switch spec.op {
					case AggSum:
						if err := t.addAggSumInt(st, v.I64); err != nil {
							return err
						}
						continue
					case AggAvg:
						st.count++
						st.setSumFloat(st.sumFloat() + float64(v.I64))
						st.setHasFloat()
						continue
					case AggCount:
						st.count++
						continue
					}
				}
				if err := t.updateAggState(st, v); err != nil {
					return err
				}
				continue
			}
		case aggFastFieldAddInt, aggFastFieldSubInt, aggFastFieldMulInt:
			if t.semantics != NullSemanticsMongo && spec.fastSlot < len(tuple) &&
				(spec.op == AggSum || spec.op == AggAvg || spec.op == AggCount) {
				if fv := tuple[spec.fastSlot]; fv.Kind == KindInt64 {
					var val int64
					switch spec.fastKind {
					case aggFastFieldAddInt:
						val = fv.I64 + spec.fastConst
					case aggFastFieldSubInt:
						val = fv.I64 - spec.fastConst
					case aggFastFieldMulInt:
						val = fv.I64 * spec.fastConst
					}
					switch spec.op {
					case AggSum:
						if err := t.addAggSumInt(st, val); err != nil {
							return err
						}
						continue
					case AggAvg:
						st.count++
						st.setSumFloat(st.sumFloat() + float64(val))
						st.setHasFloat()
						continue
					case AggCount:
						st.count++
						continue
					}
				}
			}
		}

		v, err := spec.expr.Eval(tuple, meta, rowArena, t.semantics)
		if err != nil {
			return err
		}
		if err := t.updateAggState(st, v); err != nil {
			return err
		}
	}
	if t.sharedMem != nil && t.memoryUsed() > t.accountedBytes {
		if err := t.commitMemory(); err != nil {
			return err
		}
	}
	return nil
}

func (t *arenaGroupTable) updateAggState(st *aggState, v Value) error {
	switch st.op {
	case AggCountStar:
		st.count++
		return nil

	case AggCount:
		if !v.IsNullOrMissing() {
			st.count++
		}
		return nil

	case AggSum:
		if v.IsNullOrMissing() {
			return nil
		}
		if t.semantics == NullSemanticsSQL && v.Kind == KindDateTime {
			v = Int64Value(v.I64)
		}
		switch v.Kind {
		case KindInt64:
			if err := t.addAggSumInt(st, v.I64); err != nil {
				return err
			}
		case KindUint64:
			if err := t.addAggSumUint(st, v.U64); err != nil {
				return err
			}
		case KindFloat64:
			if t.semantics == NullSemanticsMongo || !math.IsNaN(v.F64) {
				st.count++
				if !st.hasFloat() {
					if st.extraIdx >= 0 && t.aggExtras[st.extraIdx].sumBig != nil {
						sf, _ := new(big.Float).SetInt(t.aggExtras[st.extraIdx].sumBig).Float64()
						t.aggExtras[st.extraIdx].sumBig = nil
						t.extraBytes -= cb1b2AggBigIntBytes
						st.setSumFloat(sf)
					} else {
						st.setSumFloat(float64(st.sumInt()))
					}
					st.setHasFloat()
				}
				st.setSumFloat(st.sumFloat() + v.F64)
			}
		default:
			// In both SQL (non-numeric ignored) and Mongo ($sum ignores non-numeric), skip.
		}
		return nil

	case AggAvg:
		if v.IsNullOrMissing() {
			return nil
		}
		if t.semantics == NullSemanticsSQL && v.Kind == KindDateTime {
			v = Int64Value(v.I64)
		}
		if f, ok := v.AsFloat64(); ok && (t.semantics == NullSemanticsMongo || !math.IsNaN(f)) {
			st.count++
			st.setSumFloat(st.sumFloat() + f)
			st.setHasFloat()
		}
		return nil

	case AggMin:
		if v.IsNullOrMissing() {
			return nil
		}
		if !st.hasVal() {
			ex, err := t.ensureAggExtra(st)
			if err != nil {
				return err
			}
			cv, err := CloneValueInto(v, t.byteArena, t.valArena)
			if err != nil {
				return err
			}
			ex.val = cv
			st.setHasVal()
			return nil
		}
		ex := &t.aggExtras[st.extraIdx]
		if v.Kind == KindString && ex.val.Kind == KindString {
			if fastBytesCompare(v.Bytes, ex.val.Bytes) < 0 {
				if !t.cb1b2InAtomicUpdate && len(v.Bytes) <= len(ex.val.Bytes) {
					copy(ex.val.Bytes, v.Bytes)
					ex.val.Bytes = ex.val.Bytes[:len(v.Bytes)]
					return nil
				}
				cv, err := CloneValueInto(v, t.byteArena, t.valArena)
				if err != nil {
					return err
				}
				ex.val = cv
			}
			return nil
		}
		if cmp, ok := CompareValues(v, ex.val, t.semantics); ok && cmp < 0 {
			cv, err := CloneValueInto(v, t.byteArena, t.valArena)
			if err != nil {
				return err
			}
			ex.val = cv
		}
		return nil

	case AggMax:
		if v.IsNullOrMissing() {
			return nil
		}
		if !st.hasVal() {
			ex, err := t.ensureAggExtra(st)
			if err != nil {
				return err
			}
			cv, err := CloneValueInto(v, t.byteArena, t.valArena)
			if err != nil {
				return err
			}
			ex.val = cv
			st.setHasVal()
			return nil
		}
		ex := &t.aggExtras[st.extraIdx]
		if v.Kind == KindString && ex.val.Kind == KindString {
			if fastBytesCompare(v.Bytes, ex.val.Bytes) > 0 {
				if !t.cb1b2InAtomicUpdate && len(v.Bytes) <= len(ex.val.Bytes) {
					copy(ex.val.Bytes, v.Bytes)
					ex.val.Bytes = ex.val.Bytes[:len(v.Bytes)]
					return nil
				}
				cv, err := CloneValueInto(v, t.byteArena, t.valArena)
				if err != nil {
					return err
				}
				ex.val = cv
			}
			return nil
		}
		if cmp, ok := CompareValues(v, ex.val, t.semantics); ok && cmp > 0 {
			cv, err := CloneValueInto(v, t.byteArena, t.valArena)
			if err != nil {
				return err
			}
			ex.val = cv
		}
		return nil

	case AggFirst:
		if !st.hasVal() {
			ex, err := t.ensureAggExtra(st)
			if err != nil {
				return err
			}
			cv, err := CloneValueInto(v, t.byteArena, t.valArena)
			if err != nil {
				return err
			}
			ex.val = cv
			st.setHasVal()
		}
		return nil

	case AggLast:
		ex, err := t.ensureAggExtra(st)
		if err != nil {
			return err
		}
		cv, err := CloneValueInto(v, t.byteArena, t.valArena)
		if err != nil {
			return err
		}
		ex.val = cv
		st.setHasVal()
		return nil

	case AggPush:
		if v.Kind == KindMissing && t.semantics == NullSemanticsMongo {
			return nil
		}
		ex, err := t.ensureAggExtra(st)
		if err != nil {
			return err
		}
		payloadDelta := ValueApproxBytes(v) - valueElemSize
		if payloadDelta < 0 {
			payloadDelta = 0
		}
		oldCap := cap(ex.elems)
		newCap := oldCap
		var growEst int64
		needGrow := len(ex.elems) == oldCap
		if needGrow {
			if oldCap == 0 {
				newCap = 1
			} else if oldCap < 1024 {
				newCap = oldCap * 2
			} else {
				newCap = oldCap + max(oldCap/4, 1)
			}
			growEst = int64(newCap-oldCap) * valueElemSize
		}
		if err := t.checkMemory(payloadDelta + growEst); err != nil {
			if !needGrow || newCap <= oldCap+1 {
				return err
			}
			newCap = oldCap + 1
			growEst = valueElemSize
			if err := t.checkMemory(payloadDelta + growEst); err != nil {
				return err
			}
		}
		cv, err := CloneValueInto(v, t.byteArena, t.valArena)
		if err != nil {
			return err
		}
		if needGrow {
			grown := make([]Value, len(ex.elems), newCap)
			copy(grown, ex.elems)
			ex.elems = grown
			t.extraBytes += int64(newCap-oldCap) * valueElemSize
		}
		ex.elems = append(ex.elems, cv)
		return t.commitMemory()

	case AggCountDistinct, AggAddToSet:
		if st.op == AggCountDistinct {
			if v.IsNullOrMissing() {
				return nil
			}
		} else if v.Kind == KindMissing {
			return nil
		}
		ex, err := t.ensureAggExtra(st)
		if err != nil {
			return err
		}
		h := HashValue(v)
		if ex.elemHash == nil {
			if err := t.checkMemory(distinctElemHashInitBytes); err != nil {
				return err
			}
			ex.elemHash = make(map[uint64][]int, 8)
			t.extraBytes += distinctElemHashInitBytes
			if err := t.commitMemory(); err != nil {
				return err
			}
		}
		existingIdxs, hasHash := ex.elemHash[h]
		if hasHash {
			for _, idx := range existingIdxs {
				if ValuesEqualForGroup(ex.elems[idx], v, t.semantics) {
					return nil
				}
			}
		}
		payloadDelta := ValueApproxBytes(v) - valueElemSize
		if payloadDelta < 0 {
			payloadDelta = 0
		}
		oldElemsCap := cap(ex.elems)
		newElemsCap := oldElemsCap
		var elemsGrowEst int64
		needElemsGrow := len(ex.elems) == oldElemsCap
		if needElemsGrow {
			if oldElemsCap == 0 {
				newElemsCap = 1
			} else if oldElemsCap < 1024 {
				newElemsCap = oldElemsCap * 2
			} else {
				growElems := oldElemsCap / 4
				if growElems < 1 {
					growElems = 1
				}
				newElemsCap = oldElemsCap + growElems
			}
			elemsGrowEst = int64(newElemsCap-oldElemsCap) * valueElemSize
		}
		oldIdxCap := cap(existingIdxs)
		mapDelta := distinctElemHashEntryBytes
		if hasHash {
			if oldIdxCap > 0 && len(existingIdxs) == oldIdxCap {
				mapDelta = int64(oldIdxCap) * distinctElemIdxSlotBytes
			} else {
				mapDelta = 0
			}
		}
		if err := t.checkMemory(payloadDelta + elemsGrowEst + mapDelta); err != nil {
			if !needElemsGrow || newElemsCap <= oldElemsCap+1 {
				return err
			}
			// Preferred geometric growth didn't fit; retry with the largest
			// capacity that still admits the next element (down to oldElemsCap+1).
			minCap := oldElemsCap + 1
			if avail := t.remainingMemoryBudget() - payloadDelta - mapDelta; avail >= valueElemSize {
				fitCap := oldElemsCap + int(avail/valueElemSize)
				if fitCap < minCap {
					fitCap = minCap
				}
				if fitCap < newElemsCap {
					newElemsCap = fitCap
				} else {
					newElemsCap = minCap
				}
			} else {
				newElemsCap = minCap
			}
			elemsGrowEst = int64(newElemsCap-oldElemsCap) * valueElemSize
			if err := t.checkMemory(payloadDelta + elemsGrowEst + mapDelta); err != nil {
				return err
			}
		}
		cv, err := CloneValueInto(v, t.byteArena, t.valArena)
		if err != nil {
			return err
		}
		newIdx := len(ex.elems)
		if needElemsGrow {
			grown := make([]Value, len(ex.elems), newElemsCap)
			copy(grown, ex.elems)
			ex.elems = grown
			t.extraBytes += int64(newElemsCap-oldElemsCap) * valueElemSize
		}
		ex.elems = append(ex.elems, cv)
		newIdxs := append(existingIdxs, newIdx)
		ex.elemHash[h] = newIdxs
		if !hasHash {
			t.extraBytes += distinctElemHashEntryBytes
		} else if newIdxCap := cap(newIdxs); newIdxCap > oldIdxCap {
			t.extraBytes += int64(newIdxCap-oldIdxCap) * distinctElemIdxSlotBytes
		}
		st.count++
		return t.commitMemory()
	}
	return nil
}

// Merge merges src into t (used after parallel scan to combine worker-local tables).
func (t *arenaGroupTable) Merge(src *arenaGroupTable) error {
	if src == nil || len(src.entries) == 0 {
		return nil
	}
	numAggs := len(t.aggSpecs)
	for i := range src.entries {
		se := &src.entries[i]
		dstIdx, err := t.findOrCreateGroupWithHash(se.hash, se.keys)
		if err != nil {
			return err
		}
		dstBase := dstIdx * numAggs
		srcBase := i * numAggs
		for a := 0; a < numAggs; a++ {
			dstSt := &t.aggs[dstBase+a]
			srcSt := &src.aggs[srcBase+a]
			if err := t.mergeAggState(dstSt, srcSt, src); err != nil {
				return err
			}
		}
	}
	return nil
}

func (t *arenaGroupTable) mergeAggState(dst, src *aggState, srcTable *arenaGroupTable) error {
	switch dst.op {
	case AggCountStar, AggCount:
		dst.count += src.count
		return nil

	case AggSum:
		if src.count == 0 {
			return nil
		}
		dst.count += src.count
		var dstBig, srcBig *big.Int
		if dst.extraIdx >= 0 {
			dstBig = t.aggExtras[dst.extraIdx].sumBig
		}
		if src.extraIdx >= 0 {
			srcBig = srcTable.aggExtras[src.extraIdx].sumBig
		}
		if dst.hasFloat() || src.hasFloat() {
			if !dst.hasFloat() {
				if dstBig != nil {
					sf, _ := new(big.Float).SetInt(dstBig).Float64()
					t.aggExtras[dst.extraIdx].sumBig = nil
					t.extraBytes -= cb1b2AggBigIntBytes
					dst.setSumFloat(sf)
				} else {
					dst.setSumFloat(float64(dst.sumInt()))
				}
				dst.setHasFloat()
			}
			if src.hasFloat() {
				dst.setSumFloat(dst.sumFloat() + src.sumFloat())
			} else if srcBig != nil {
				sf, _ := new(big.Float).SetInt(srcBig).Float64()
				dst.setSumFloat(dst.sumFloat() + sf)
			} else {
				dst.setSumFloat(dst.sumFloat() + float64(src.sumInt()))
			}
		} else if dstBig != nil || srcBig != nil {
			ex, err := t.ensureAggExtra(dst)
			if err != nil {
				return err
			}
			if ex.sumBig == nil {
				if err := t.checkMemory(cb1b2AggBigIntBytes); err != nil {
					return err
				}
				ex.sumBig = big.NewInt(dst.sumInt())
				t.extraBytes += cb1b2AggBigIntBytes
			}
			if srcBig != nil {
				ex.sumBig.Add(ex.sumBig, srcBig)
			} else {
				ex.sumBig.Add(ex.sumBig, big.NewInt(src.sumInt()))
			}
			if err := t.commitMemory(); err != nil {
				return err
			}
		} else if dCur, sCur := dst.sumInt(), src.sumInt(); (sCur > 0 && dCur > math.MaxInt64-sCur) || (sCur < 0 && dCur < math.MinInt64-sCur) {
			if err := t.checkMemory(cb1b2AggBigIntBytes); err != nil {
				return err
			}
			ex, err := t.ensureAggExtra(dst)
			if err != nil {
				return err
			}
			ex.sumBig = big.NewInt(dCur)
			ex.sumBig.Add(ex.sumBig, big.NewInt(sCur))
			t.extraBytes += cb1b2AggBigIntBytes
			if err := t.commitMemory(); err != nil {
				return err
			}
		} else {
			dst.addSumInt(src.sumInt())
		}
		return nil

	case AggAvg:
		dst.count += src.count
		dst.setSumFloat(dst.sumFloat() + src.sumFloat())
		if src.hasFloat() {
			dst.setHasFloat()
		}
		return nil

	case AggMin:
		if !src.hasVal() {
			return nil
		}
		return t.updateAggState(dst, srcTable.aggExtras[src.extraIdx].val)

	case AggMax:
		if !src.hasVal() {
			return nil
		}
		return t.updateAggState(dst, srcTable.aggExtras[src.extraIdx].val)

	case AggFirst:
		if !dst.hasVal() && src.hasVal() {
			ex, err := t.ensureAggExtra(dst)
			if err != nil {
				return err
			}
			cv, err := CloneValueInto(srcTable.aggExtras[src.extraIdx].val, t.byteArena, t.valArena)
			if err != nil {
				return err
			}
			ex.val = cv
			dst.setHasVal()
		}
		return nil

	case AggLast:
		if src.hasVal() {
			ex, err := t.ensureAggExtra(dst)
			if err != nil {
				return err
			}
			cv, err := CloneValueInto(srcTable.aggExtras[src.extraIdx].val, t.byteArena, t.valArena)
			if err != nil {
				return err
			}
			ex.val = cv
			dst.setHasVal()
		}
		return nil

	case AggPush:
		if src.extraIdx < 0 {
			return nil
		}
		for _, v := range srcTable.aggExtras[src.extraIdx].elems {
			if err := t.updateAggState(dst, v); err != nil {
				return err
			}
		}
		return nil

	case AggCountDistinct, AggAddToSet:
		if src.extraIdx < 0 {
			return nil
		}
		for _, v := range srcTable.aggExtras[src.extraIdx].elems {
			if err := t.updateAggState(dst, v); err != nil {
				return err
			}
		}
		return nil
	}
	return nil
}

func (t *arenaGroupTable) finalizeAgg(st *aggState) Value {
	switch st.op {
	case AggCountStar, AggCount, AggCountDistinct:
		return Int64Value(st.count)
	case AggSum:
		if st.count == 0 {
			if t.semantics == NullSemanticsMongo {
				return Int64Value(0)
			}
			return NullValue()
		}
		if st.hasFloat() {
			return Float64Value(st.sumFloat())
		}
		if st.extraIdx >= 0 && t.aggExtras[st.extraIdx].sumBig != nil {
			sb := t.aggExtras[st.extraIdx].sumBig
			if sb.IsInt64() {
				return Int64Value(sb.Int64())
			}
			if t.semantics != NullSemanticsMongo && sb.IsUint64() {
				return Uint64Value(sb.Uint64())
			}
			if t.exactIntSumString {
				return StringValue(sb.String())
			}
			f, _ := new(big.Float).SetInt(sb).Float64()
			return Float64Value(f)
		}
		return Int64Value(st.sumInt())
	case AggAvg:
		if st.count == 0 {
			return NullValue()
		}
		return Float64Value(st.sumFloat() / float64(st.count))
	case AggMin, AggMax, AggFirst, AggLast:
		if !st.hasVal() || t.aggExtras[st.extraIdx].val.IsNullOrMissing() {
			return NullValue()
		}
		return CloneValueOwned(t.aggExtras[st.extraIdx].val)
	case AggPush, AggAddToSet:
		if st.extraIdx < 0 || len(t.aggExtras[st.extraIdx].elems) == 0 {
			return ArrayValue(nil)
		}
		elems := t.aggExtras[st.extraIdx].elems
		out := make([]Value, len(elems))
		for i, v := range elems {
			out[i] = CloneValueOwned(v)
		}
		return ArrayValue(out)
	default:
		return NullValue()
	}
}

// finalizeAggBorrowed returns the finalized aggregate value without cloning
// arena-backed bytes/arrays. The returned Value is valid only while t and its
// arenas remain alive.
func (t *arenaGroupTable) finalizeAggBorrowed(st *aggState) Value {
	switch st.op {
	case AggCountStar, AggCount, AggCountDistinct:
		return Int64Value(st.count)
	case AggSum:
		if st.count == 0 {
			if t.semantics == NullSemanticsMongo {
				return Int64Value(0)
			}
			return NullValue()
		}
		if st.hasFloat() {
			return Float64Value(st.sumFloat())
		}
		if st.extraIdx >= 0 && t.aggExtras[st.extraIdx].sumBig != nil {
			sb := t.aggExtras[st.extraIdx].sumBig
			if sb.IsInt64() {
				return Int64Value(sb.Int64())
			}
			if t.semantics != NullSemanticsMongo && sb.IsUint64() {
				return Uint64Value(sb.Uint64())
			}
			if t.exactIntSumString {
				return StringValue(sb.String())
			}
			f, _ := new(big.Float).SetInt(sb).Float64()
			return Float64Value(f)
		}
		return Int64Value(st.sumInt())
	case AggAvg:
		if st.count == 0 {
			return NullValue()
		}
		return Float64Value(st.sumFloat() / float64(st.count))
	case AggMin, AggMax, AggFirst, AggLast:
		if !st.hasVal() || t.aggExtras[st.extraIdx].val.IsNullOrMissing() {
			return NullValue()
		}
		return t.aggExtras[st.extraIdx].val
	case AggPush, AggAddToSet:
		if st.extraIdx < 0 || len(t.aggExtras[st.extraIdx].elems) == 0 {
			return ArrayValue(nil)
		}
		return ArrayValue(t.aggExtras[st.extraIdx].elems)
	default:
		return NullValue()
	}
}

func (t *arenaGroupTable) fillEntryBorrowed(entryIdx int, dst []Value) {
	e := &t.entries[entryIdx]
	copy(dst[:t.keyCount], e.keys)
	numAggs := len(t.aggSpecs)
	aggBase := entryIdx * numAggs
	for a := 0; a < numAggs; a++ {
		dst[t.keyCount+a] = t.finalizeAggBorrowed(&t.aggs[aggBase+a])
	}
}

func (t *arenaGroupTable) materializeEntryOwned(entryIdx int) []Value {
	numAggs := len(t.aggSpecs)
	row := make([]Value, t.keyCount+numAggs)
	e := &t.entries[entryIdx]
	for k := 0; k < t.keyCount; k++ {
		row[k] = CloneValueOwned(e.keys[k])
	}
	aggBase := entryIdx * numAggs
	for a := 0; a < numAggs; a++ {
		row[t.keyCount+a] = t.finalizeAgg(&t.aggs[aggBase+a])
	}
	return row
}

// Finalize materializes all grouped rows as owned tuples [Keys..., Aggs...].
func (t *arenaGroupTable) Finalize() [][]Value {
	numAggs := len(t.aggSpecs)
	// SQL/Mongo global aggregate (no GROUP BY keys) on empty input still emits 1 row.
	if t.keyCount == 0 && len(t.entries) == 0 {
		row := make([]Value, numAggs)
		for i, spec := range t.aggSpecs {
			empty := aggState{op: spec.op, extraIdx: -1}
			row[i] = t.finalizeAgg(&empty)
		}
		return [][]Value{row}
	}
	n := len(t.entries)
	cols := t.keyCount + numAggs
	out := make([][]Value, n)
	flat := make([]Value, n*cols)
	for i := range t.entries {
		e := &t.entries[i]
		row := flat[i*cols : (i+1)*cols]
		for k := 0; k < t.keyCount; k++ {
			row[k] = CloneValueOwned(e.keys[k])
		}
		aggBase := i * numAggs
		for a := 0; a < numAggs; a++ {
			row[t.keyCount+a] = t.finalizeAgg(&t.aggs[aggBase+a])
		}
		out[i] = row
	}
	return out
}

func (t *arenaGroupTable) addAggSumInt(st *aggState, v int64) error {
	if st.hasFloat() {
		st.count++
		st.setSumFloat(st.sumFloat() + float64(v))
		return nil
	}
	if st.extraIdx >= 0 && t.aggExtras[st.extraIdx].sumBig != nil {
		st.count++
		t.aggExtras[st.extraIdx].sumBig.Add(t.aggExtras[st.extraIdx].sumBig, big.NewInt(v))
		return nil
	}
	cur := st.sumInt()
	if (v > 0 && cur > math.MaxInt64-v) || (v < 0 && cur < math.MinInt64-v) {
		if err := t.checkMemory(cb1b2AggBigIntBytes); err != nil {
			return err
		}
		ex, err := t.ensureAggExtra(st)
		if err != nil {
			return err
		}
		ex.sumBig = big.NewInt(cur)
		ex.sumBig.Add(ex.sumBig, big.NewInt(v))
		t.extraBytes += cb1b2AggBigIntBytes
		st.count++
		return t.commitMemory()
	}
	st.count++
	st.addSumInt(v)
	return nil
}

func (t *arenaGroupTable) addAggSumUint(st *aggState, v uint64) error {
	if v <= math.MaxInt64 {
		return t.addAggSumInt(st, int64(v))
	}
	if st.hasFloat() {
		st.count++
		st.setSumFloat(st.sumFloat() + float64(v))
		return nil
	}
	ex, err := t.ensureAggExtra(st)
	if err != nil {
		return err
	}
	if ex.sumBig == nil {
		if err := t.checkMemory(cb1b2AggBigIntBytes); err != nil {
			return err
		}
		ex.sumBig = big.NewInt(st.sumInt())
		t.extraBytes += cb1b2AggBigIntBytes
	}
	ex.sumBig.Add(ex.sumBig, new(big.Int).SetUint64(v))
	st.count++
	return t.commitMemory()
}

func (t *arenaGroupTable) releaseMemory() {
	t.releaseMemoryToPool(&arenaGroupTablePool)
}

func (t *arenaGroupTable) releaseMemoryToPool(pool *sync.Pool) {
	if t == nil {
		return
	}
	if t.sharedMem != nil && t.accountedBytes > 0 {
		t.sharedMem.Add(-t.accountedBytes)
		t.accountedBytes = 0
	}
	if len(t.buckets) >= groupTableInitialCap {
		bufs := &arenaGroupTableBufs{
			buckets:   t.buckets,
			entries:   t.entries,
			aggs:      t.aggs,
			aggExtras: t.aggExtras,
		}
		if bufs.approxBytes() <= maxPooledArenaGroupTableBytes {
			clear(bufs.buckets)
			clear(bufs.entries)
			clear(bufs.aggExtras)
			bufs.entries = bufs.entries[:0]
			bufs.aggs = bufs.aggs[:0]
			bufs.aggExtras = bufs.aggExtras[:0]
			pool.Put(bufs)
		}
	}
	t.buckets = nil
	t.entries = nil
	t.aggs = nil
	t.aggExtras = nil
	t.extraBytes = 0
}

// ============================================================================
// CB1B-2: Spill Reset, Atomic Row Update, and Binary Record Serialization
// ============================================================================

const (
	cb1b2RecKindGroup        byte = 0
	cb1b2RecKindDistinctItem byte = 1

	cb1b2RecFlagHasScalars byte = 1 << 0

	cb1b2SumFlagFloat byte = 1 << 0
	cb1b2SumFlagBig   byte = 1 << 1

	cb1b2ValFlagTSUnit byte = 0x80
	cb1b2ValKindMask   byte = 0x3f

	cb1b2MaxValDepth = 64
)

func (t *arenaGroupTable) cb1b2ResetForSpill(releaseArenas bool) {
	if t == nil {
		return
	}
	clear(t.aggExtras)
	t.aggExtras = t.aggExtras[:0]
	clear(t.entries)
	t.entries = t.entries[:0]
	t.aggs = t.aggs[:0]
	minBuckets := groupTableInitialCap
	if t.keyCount == 0 {
		minBuckets = 4
	}
	if releaseArenas {
		if len(t.buckets) > minBuckets*4 {
			t.buckets = make([]groupBucket, minBuckets)
		} else {
			clear(t.buckets)
		}
		if cap(t.entries) > 256 {
			t.entries = nil
		}
		if cap(t.aggs) > 512 {
			t.aggs = nil
		}
		if cap(t.aggExtras) > 256 {
			t.aggExtras = nil
		}
		if t.byteArena != nil {
			t.byteArena.Release()
		}
		if t.valArena != nil {
			t.valArena.Release()
		}
	} else {
		clear(t.buckets)
		if t.byteArena != nil {
			t.byteArena.Reset()
		}
		if t.valArena != nil {
			t.valArena.Reset()
		}
	}
	t.extraBytes = int64(len(t.buckets)) * groupBucketSize
	if t.sharedMem != nil {
		newUsed := t.memoryUsed()
		delta := newUsed - t.accountedBytes
		if delta != 0 {
			t.sharedMem.Add(delta)
		}
		t.accountedBytes = newUsed
	}
}

type cb1b2AggRollback struct {
	state          aggState
	hadExtra       bool
	prevVal        Value
	prevElemsLen   int
	prevSumBig     *big.Int
	elemHashWasNil bool
	hashKey        uint64
	hadHashKey     bool
	prevHashIdxLen int
}

type cb1b2RowRollbackScratch struct {
	aggVals []Value
	aggs    []cb1b2AggRollback
}

func (rb *cb1b2RowRollbackScratch) ensure(numAggs int) {
	if cap(rb.aggVals) < numAggs {
		rb.aggVals = make([]Value, numAggs)
	} else {
		rb.aggVals = rb.aggVals[:numAggs]
	}
	if cap(rb.aggs) < numAggs {
		rb.aggs = make([]cb1b2AggRollback, numAggs)
	} else {
		rb.aggs = rb.aggs[:numAggs]
	}
}

// cb1b2FindGroupWithHash returns the entry index for (h, keys), or -1 if absent.
func (t *arenaGroupTable) cb1b2FindGroupWithHash(h uint64, keys []Value) int {
	if t.keyCount == 0 {
		if len(t.entries) == 1 {
			return 0
		}
		return -1
	}
	if len(t.entries) == 0 {
		return -1
	}
	mask := uint64(len(t.buckets) - 1)
	idx := h & mask
	for {
		b := t.buckets[idx]
		if !b.occupied {
			return -1
		}
		if b.hash == h && t.keysEqual(t.entries[b.entryIdx].keys, keys) {
			return int(b.entryIdx)
		}
		idx = (idx + 1) & mask
	}
}

// cb1b2UpdateRowAtomic evaluates keys and aggregates before mutating t, and
// rolls back all per-row mutations if an error (such as ErrMemoryLimitExceeded)
// occurs mid-row so the caller can flush t and safely retry the exact same row
// with zero double-counting or phantom groups.
func (t *arenaGroupTable) cb1b2UpdateRowAtomic(
	tuple []Value,
	meta RowMeta,
	keyExprs []compiledNamedExpr,
	keyScratch []Value,
	rowArena *ByteArena,
	rb *cb1b2RowRollbackScratch,
) error {
	numAggs := len(t.aggSpecs)
	rb.ensure(numAggs)

	var h uint64
	if len(keyExprs) > 0 {
		for i, ke := range keyExprs {
			if ke.fastSlot >= 0 && ke.fastSlot < len(tuple) {
				keyScratch[i] = tuple[ke.fastSlot]
				continue
			}
			v, err := ke.expr.Eval(tuple, meta, rowArena, t.semantics)
			if err != nil {
				return err
			}
			keyScratch[i] = v
		}
		h = HashValueTuple(keyScratch[:len(keyExprs)])
	}

	for i := range t.aggSpecs {
		spec := &t.aggSpecs[i]
		if spec.op == AggCountStar {
			continue
		}
		switch spec.fastKind {
		case aggFastField:
			if spec.fastSlot < len(tuple) {
				rb.aggVals[i] = tuple[spec.fastSlot]
				continue
			}
		case aggFastFieldAddInt, aggFastFieldSubInt, aggFastFieldMulInt:
			if t.semantics != NullSemanticsMongo && spec.fastSlot < len(tuple) &&
				(spec.op == AggSum || spec.op == AggAvg || spec.op == AggCount) {
				if fv := tuple[spec.fastSlot]; fv.Kind == KindInt64 {
					switch spec.fastKind {
					case aggFastFieldAddInt:
						rb.aggVals[i] = Int64Value(fv.I64 + spec.fastConst)
					case aggFastFieldSubInt:
						rb.aggVals[i] = Int64Value(fv.I64 - spec.fastConst)
					case aggFastFieldMulInt:
						rb.aggVals[i] = Int64Value(fv.I64 * spec.fastConst)
					}
					continue
				}
			}
		}
		v, err := spec.expr.Eval(tuple, meta, rowArena, t.semantics)
		if err != nil {
			return err
		}
		rb.aggVals[i] = v
	}

	prevEntriesLen := len(t.entries)
	prevAggsLen := len(t.aggs)
	prevExtrasLen := len(t.aggExtras)
	prevExtraBytes := t.extraBytes

	entryIdx := t.cb1b2FindGroupWithHash(h, keyScratch[:len(keyExprs)])
	createdGroup := false
	createdBucketIdx := -1
	if entryIdx < 0 {
		if t.keyCount == 0 {
			var err error
			entryIdx, err = t.insertNewGroupAt(0, nil, -1)
			if err != nil {
				if len(t.entries) > prevEntriesLen {
					t.entries = t.entries[:prevEntriesLen]
					t.aggs = t.aggs[:prevAggsLen]
					t.extraBytes = prevExtraBytes
				}
				return err
			}
			createdGroup = true
		} else {
			if (len(t.entries)+1)*groupTableLoadDen > len(t.buckets)*groupTableLoadNum {
				if err := t.grow(); err != nil {
					return err
				}
				// Re-anchor baseline extraBytes after a successful grow().
				prevExtraBytes = t.extraBytes
			}
			mask := uint64(len(t.buckets) - 1)
			bIdx := h & mask
			for t.buckets[bIdx].occupied {
				bIdx = (bIdx + 1) & mask
			}
			var err error
			entryIdx, err = t.insertNewGroupAt(h, keyScratch[:len(keyExprs)], int(bIdx))
			if err != nil {
				if len(t.entries) > prevEntriesLen {
					t.buckets[bIdx].occupied = false
					t.entries = t.entries[:prevEntriesLen]
					t.aggs = t.aggs[:prevAggsLen]
					t.extraBytes = prevExtraBytes
				}
				return err
			}
			createdGroup = true
			createdBucketIdx = int(bIdx)
		}
	}

	t.cb1b2InAtomicUpdate = true
	defer func() { t.cb1b2InAtomicUpdate = false }()

	aggBase := entryIdx * numAggs
	rollbackApplied := func(lastIdx int) {
		for i := lastIdx; i >= 0; i-- {
			rec := &rb.aggs[i]
			t.aggs[aggBase+i] = rec.state
			if rec.hadExtra && rec.state.extraIdx >= 0 && int(rec.state.extraIdx) < len(t.aggExtras) {
				ex := &t.aggExtras[rec.state.extraIdx]
				ex.val = rec.prevVal
				ex.sumBig = rec.prevSumBig
				if len(ex.elems) > rec.prevElemsLen {
					clear(ex.elems[rec.prevElemsLen:])
					ex.elems = ex.elems[:rec.prevElemsLen]
				}
				if rec.elemHashWasNil {
					ex.elemHash = nil
				} else if rec.state.op == AggCountDistinct || rec.state.op == AggAddToSet {
					if ex.elemHash != nil {
						if !rec.hadHashKey {
							delete(ex.elemHash, rec.hashKey)
						} else if cur := ex.elemHash[rec.hashKey]; len(cur) > rec.prevHashIdxLen {
							ex.elemHash[rec.hashKey] = cur[:rec.prevHashIdxLen]
						}
					}
				}
			}
		}
		if len(t.aggExtras) > prevExtrasLen {
			clear(t.aggExtras[prevExtrasLen:])
			t.aggExtras = t.aggExtras[:prevExtrasLen]
		}
		if createdGroup {
			if createdBucketIdx >= 0 && createdBucketIdx < len(t.buckets) {
				t.buckets[createdBucketIdx].occupied = false
			}
			t.entries = t.entries[:prevEntriesLen]
			t.aggs = t.aggs[:prevAggsLen]
		}
		t.extraBytes = prevExtraBytes
		// Reconcile accountedBytes/sharedMem with current memoryUsed() (which
		// includes any retained slice capacity grown before the error).
		if t.sharedMem != nil {
			curUsed := t.memoryUsed()
			if diff := curUsed - t.accountedBytes; diff != 0 {
				t.sharedMem.Add(diff)
				t.accountedBytes = curUsed
			}
		}
	}

	appliedIdx := -1
	for i := 0; i < numAggs; i++ {
		st := &t.aggs[aggBase+i]
		rec := cb1b2AggRollback{state: *st}
		if st.extraIdx >= 0 {
			ex := &t.aggExtras[st.extraIdx]
			rec.hadExtra = true
			rec.prevVal = ex.val
			rec.prevElemsLen = len(ex.elems)
			if ex.sumBig != nil {
				rec.prevSumBig = new(big.Int).Set(ex.sumBig)
			}
			if st.op == AggCountDistinct || st.op == AggAddToSet {
				if ex.elemHash == nil {
					rec.elemHashWasNil = true
				} else {
					v := rb.aggVals[i]
					vh := HashValue(v)
					rec.hashKey = vh
					if idxs, ok := ex.elemHash[vh]; ok {
						rec.hadHashKey = true
						rec.prevHashIdxLen = len(idxs)
					}
				}
			}
		}
		rb.aggs[i] = rec
		appliedIdx = i

		if st.op == AggCountStar {
			st.count++
			continue
		}
		if err := t.updateAggState(st, rb.aggVals[i]); err != nil {
			rollbackApplied(appliedIdx)
			return err
		}
	}
	if t.sharedMem != nil && t.memoryUsed() > t.accountedBytes {
		if err := t.commitMemory(); err != nil {
			rollbackApplied(appliedIdx)
			return err
		}
	}
	return nil
}

func cb1b2AppendValue(dst []byte, v Value, depth int) ([]byte, error) {
	if depth > cb1b2MaxValDepth {
		return nil, fmt.Errorf("query: group spill value nesting exceeds %d", cb1b2MaxValDepth)
	}
	tag := byte(v.Kind) & cb1b2ValKindMask
	if v.tsUnit != 0 {
		tag |= cb1b2ValFlagTSUnit
	}
	dst = append(dst, tag)
	if v.tsUnit != 0 {
		dst = append(dst, v.tsUnit)
	}
	switch v.Kind {
	case KindMissing, KindNull:
	case KindBool:
		if v.Bool {
			dst = append(dst, 1)
		} else {
			dst = append(dst, 0)
		}
	case KindInt64, KindDateTime:
		dst = binary.LittleEndian.AppendUint64(dst, uint64(v.I64))
	case KindUint64:
		dst = binary.LittleEndian.AppendUint64(dst, v.U64)
	case KindFloat64:
		dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(v.F64))
	case KindString, KindObjectID:
		dst = binary.AppendUvarint(dst, uint64(len(v.Bytes)))
		dst = append(dst, v.Bytes...)
	case KindBytes:
		dst = binary.LittleEndian.AppendUint64(dst, uint64(v.I64))
		dst = binary.AppendUvarint(dst, uint64(len(v.Bytes)))
		dst = append(dst, v.Bytes...)
	case KindArray, KindObject:
		dst = binary.AppendUvarint(dst, uint64(len(v.Elems)))
		var err error
		for i := range v.Elems {
			dst, err = cb1b2AppendValue(dst, v.Elems[i], depth+1)
			if err != nil {
				return nil, err
			}
		}
	default:
		return nil, fmt.Errorf("query: unsupported value kind %d in group spill", v.Kind)
	}
	return dst, nil
}

func cb1b2DecodeValue(src []byte, ba *ByteArena, va *ValueArena, depth int) (Value, int, error) {
	if depth > cb1b2MaxValDepth {
		return Value{}, 0, fmt.Errorf("query: group spill value nesting exceeds %d", cb1b2MaxValDepth)
	}
	if len(src) < 1 {
		return Value{}, 0, fmt.Errorf("query: truncated group spill value tag")
	}
	tag := src[0]
	pos := 1
	kind := ValueKind(tag & cb1b2ValKindMask)
	var tsUnit uint8
	if tag&cb1b2ValFlagTSUnit != 0 {
		if pos >= len(src) {
			return Value{}, 0, fmt.Errorf("query: truncated group spill tsUnit")
		}
		tsUnit = src[pos]
		pos++
	}
	switch kind {
	case KindMissing, KindNull:
		return Value{Kind: kind, tsUnit: tsUnit}, pos, nil
	case KindBool:
		if pos >= len(src) {
			return Value{}, 0, fmt.Errorf("query: truncated group spill bool")
		}
		b := src[pos] != 0
		return Value{Kind: KindBool, Bool: b, tsUnit: tsUnit}, pos + 1, nil
	case KindInt64, KindDateTime:
		if len(src)-pos < 8 {
			return Value{}, 0, fmt.Errorf("query: truncated group spill int64")
		}
		v := int64(binary.LittleEndian.Uint64(src[pos : pos+8]))
		return Value{Kind: kind, I64: v, tsUnit: tsUnit}, pos + 8, nil
	case KindUint64:
		if len(src)-pos < 8 {
			return Value{}, 0, fmt.Errorf("query: truncated group spill uint64")
		}
		v := binary.LittleEndian.Uint64(src[pos : pos+8])
		return Value{Kind: KindUint64, U64: v, tsUnit: tsUnit}, pos + 8, nil
	case KindFloat64:
		if len(src)-pos < 8 {
			return Value{}, 0, fmt.Errorf("query: truncated group spill float64")
		}
		f := math.Float64frombits(binary.LittleEndian.Uint64(src[pos : pos+8]))
		return Value{Kind: KindFloat64, F64: f, tsUnit: tsUnit}, pos + 8, nil
	case KindString, KindObjectID:
		l, n := binary.Uvarint(src[pos:])
		if n <= 0 {
			return Value{}, 0, fmt.Errorf("query: corrupt group spill string len")
		}
		pos += n
		if uint64(len(src)-pos) < l {
			return Value{}, 0, fmt.Errorf("query: truncated group spill string bytes")
		}
		var b []byte
		if l > 0 {
			if ba != nil {
				var err error
				b, err = ba.CopyBytes(src[pos : pos+int(l)])
				if err != nil {
					return Value{}, 0, err
				}
			} else {
				b = append([]byte(nil), src[pos:pos+int(l)]...)
			}
		}
		pos += int(l)
		return Value{Kind: kind, Bytes: b, tsUnit: tsUnit}, pos, nil
	case KindBytes:
		if len(src)-pos < 8 {
			return Value{}, 0, fmt.Errorf("query: truncated group spill bytes subtype")
		}
		sub := int64(binary.LittleEndian.Uint64(src[pos : pos+8]))
		pos += 8
		l, n := binary.Uvarint(src[pos:])
		if n <= 0 {
			return Value{}, 0, fmt.Errorf("query: corrupt group spill bytes len")
		}
		pos += n
		if uint64(len(src)-pos) < l {
			return Value{}, 0, fmt.Errorf("query: truncated group spill bytes payload")
		}
		var b []byte
		if l > 0 {
			if ba != nil {
				var err error
				b, err = ba.CopyBytes(src[pos : pos+int(l)])
				if err != nil {
					return Value{}, 0, err
				}
			} else {
				b = append([]byte(nil), src[pos:pos+int(l)]...)
			}
		}
		pos += int(l)
		return Value{Kind: KindBytes, I64: sub, Bytes: b, tsUnit: tsUnit}, pos, nil
	case KindArray, KindObject:
		cnt, n := binary.Uvarint(src[pos:])
		if n <= 0 || cnt > uint64(len(src)-pos) {
			return Value{}, 0, fmt.Errorf("query: corrupt group spill composite len")
		}
		pos += n
		var elems []Value
		if cnt > 0 {
			if va != nil {
				var err error
				elems, err = va.Alloc(int(cnt))
				if err != nil {
					return Value{}, 0, err
				}
			} else {
				elems = make([]Value, int(cnt))
			}
			for i := 0; i < int(cnt); i++ {
				ev, en, err := cb1b2DecodeValue(src[pos:], ba, va, depth+1)
				if err != nil {
					return Value{}, 0, err
				}
				elems[i] = ev
				pos += en
			}
		}
		return Value{Kind: kind, Elems: elems, tsUnit: tsUnit}, pos, nil
	default:
		return Value{}, 0, fmt.Errorf("query: unknown value kind %d in group spill", kind)
	}
}

func cb1b2AggIsSliceOp(op AggOp) bool {
	return op == AggCountDistinct || op == AggAddToSet || op == AggPush
}

// cb1b2SpillEntry encodes entryIdx into one or more compact binary records.
// Large distinct/push element slices are split across continuation records so
// every single framed chunk stays bounded near maxChunkBytes (with a minimum of
// 1 element per continuation record for oversized individual values).
func (t *arenaGroupTable) cb1b2SpillEntry(
	entryIdx int,
	maxChunkBytes int,
	scratch *[]byte,
	emit func(hash uint64, rec []byte) error,
) error {
	e := &t.entries[entryIdx]
	numAggs := len(t.aggSpecs)
	aggBase := entryIdx * numAggs

	var buf []byte
	if scratch != nil {
		buf = (*scratch)[:0]
	}

	writeHeader := func(flags byte) error {
		buf = buf[:0]
		buf = append(buf, cb1b2RecKindGroup, flags)
		buf = binary.LittleEndian.AppendUint64(buf, e.hash)
		buf = binary.AppendUvarint(buf, uint64(len(e.keys)))
		var err error
		for i := range e.keys {
			buf, err = cb1b2AppendValue(buf, e.keys[i], 0)
			if err != nil {
				return err
			}
		}
		return nil
	}

	if err := writeHeader(cb1b2RecFlagHasScalars); err != nil {
		return err
	}

	// Track remaining slice elements per agg across continuation records.
	var elemOff []int
	hasMore := false
	for a := 0; a < numAggs; a++ {
		st := &t.aggs[aggBase+a]
		switch st.op {
		case AggCountStar, AggCount:
			buf = binary.LittleEndian.AppendUint64(buf, uint64(st.count))
		case AggSum:
			var sf byte
			if st.hasFloat() {
				sf |= cb1b2SumFlagFloat
			}
			var sb []byte
			if !st.hasFloat() && st.extraIdx >= 0 && t.aggExtras[st.extraIdx].sumBig != nil {
				sf |= cb1b2SumFlagBig
				var err error
				sb, err = t.aggExtras[st.extraIdx].sumBig.GobEncode()
				if err != nil {
					return err
				}
			}
			buf = append(buf, sf)
			buf = binary.LittleEndian.AppendUint64(buf, uint64(st.count))
			buf = binary.LittleEndian.AppendUint64(buf, st.sumBits)
			if sf&cb1b2SumFlagBig != 0 {
				buf = binary.AppendUvarint(buf, uint64(len(sb)))
				buf = append(buf, sb...)
			}
		case AggAvg:
			var sf byte
			if st.hasFloat() {
				sf |= cb1b2SumFlagFloat
			}
			buf = append(buf, sf)
			buf = binary.LittleEndian.AppendUint64(buf, uint64(st.count))
			buf = binary.LittleEndian.AppendUint64(buf, st.sumBits)
		case AggMin, AggMax, AggFirst, AggLast:
			if !st.hasVal() {
				buf = append(buf, 0)
			} else {
				buf = append(buf, 1)
				var err error
				buf, err = cb1b2AppendValue(buf, t.aggExtras[st.extraIdx].val, 0)
				if err != nil {
					return err
				}
			}
		case AggCountDistinct, AggAddToSet, AggPush:
			if st.extraIdx < 0 || len(t.aggExtras[st.extraIdx].elems) == 0 {
				if maxChunkBytes > 0 {
					buf = binary.LittleEndian.AppendUint32(buf, 0)
				} else {
					buf = binary.AppendUvarint(buf, 0)
				}
				continue
			}
			elems := t.aggExtras[st.extraIdx].elems
			if maxChunkBytes <= 0 {
				buf = binary.AppendUvarint(buf, uint64(len(elems)))
				var err error
				for i := range elems {
					buf, err = cb1b2AppendValue(buf, elems[i], 0)
					if err != nil {
						return err
					}
				}
				continue
			}
			// Reserve placeholder for varint count via fixed uint32 LE in chunked mode.
			cntPos := len(buf)
			buf = binary.LittleEndian.AppendUint32(buf, 0)
			written := 0
			var err error
			for written < len(elems) {
				if written > 0 && len(buf) >= maxChunkBytes {
					break
				}
				buf, err = cb1b2AppendValue(buf, elems[written], 0)
				if err != nil {
					return err
				}
				written++
			}
			binary.LittleEndian.PutUint32(buf[cntPos:cntPos+4], uint32(written))
			if elemOff == nil {
				elemOff = make([]int, numAggs)
			}
			elemOff[a] = written
			if written < len(elems) {
				hasMore = true
			}
		}
	}
	if err := emit(e.hash, buf); err != nil {
		if scratch != nil {
			*scratch = buf[:0]
		}
		return err
	}

	// Emit continuation records containing only remaining slice-agg elements.
	for hasMore {
		hasMore = false
		if err := writeHeader(0); err != nil {
			if scratch != nil {
				*scratch = buf[:0]
			}
			return err
		}
		for a := 0; a < numAggs; a++ {
			st := &t.aggs[aggBase+a]
			if !cb1b2AggIsSliceOp(st.op) {
				continue
			}
			if st.extraIdx < 0 || elemOff[a] >= len(t.aggExtras[st.extraIdx].elems) {
				buf = binary.LittleEndian.AppendUint32(buf, 0)
				continue
			}
			elems := t.aggExtras[st.extraIdx].elems[elemOff[a]:]
			cntPos := len(buf)
			buf = binary.LittleEndian.AppendUint32(buf, 0)
			written := 0
			var err error
			for written < len(elems) {
				if written > 0 && len(buf) >= maxChunkBytes {
					break
				}
				buf, err = cb1b2AppendValue(buf, elems[written], 0)
				if err != nil {
					if scratch != nil {
						*scratch = buf[:0]
					}
					return err
				}
				written++
			}
			binary.LittleEndian.PutUint32(buf[cntPos:cntPos+4], uint32(written))
			elemOff[a] += written
			if elemOff[a] < len(t.aggExtras[st.extraIdx].elems) {
				hasMore = true
			}
		}
		if err := emit(e.hash, buf); err != nil {
			if scratch != nil {
				*scratch = buf[:0]
			}
			return err
		}
	}
	if scratch != nil {
		*scratch = buf[:0]
	}
	return nil
}

// cb1b2DecodeGroupHeader parses the header of a cb1b2RecKindGroup record.
func cb1b2DecodeGroupHeader(rec []byte, ba *ByteArena, va *ValueArena) (flags byte, hash uint64, keys []Value, pos int, err error) {
	if len(rec) < 11 {
		return 0, 0, nil, 0, fmt.Errorf("query: truncated group spill record header")
	}
	if rec[0] != cb1b2RecKindGroup {
		return 0, 0, nil, 0, fmt.Errorf("query: unexpected group spill record kind %d", rec[0])
	}
	flags = rec[1]
	hash = binary.LittleEndian.Uint64(rec[2:10])
	pos = 10
	keyCnt, n := binary.Uvarint(rec[pos:])
	if n <= 0 || keyCnt > uint64(len(rec)-pos) {
		return 0, 0, nil, 0, fmt.Errorf("query: corrupt group spill key count")
	}
	pos += n
	if keyCnt > 0 {
		if va != nil {
			keys, err = va.Alloc(int(keyCnt))
			if err != nil {
				return 0, 0, nil, 0, err
			}
		} else {
			keys = make([]Value, int(keyCnt))
		}
		for i := 0; i < int(keyCnt); i++ {
			kv, kn, kErr := cb1b2DecodeValue(rec[pos:], ba, va, 0)
			if kErr != nil {
				return 0, 0, nil, 0, kErr
			}
			keys[i] = kv
			pos += kn
		}
	}
	return flags, hash, keys, pos, nil
}

// cb1b2MergeSpillRecord decodes one cb1b2RecKindGroup record into t.
// tmpBA/tmpVA hold transient decoded values so duplicate keys/distinct elements
// never consume t.byteArena or t.valArena.
func (t *arenaGroupTable) cb1b2MergeSpillRecord(
	rec []byte,
	chunkedSlices bool,
	skipDistinct bool,
	tmpBA *ByteArena,
	tmpVA *ValueArena,
	onDistinctElem func(hash uint64, aggIdx int, keys []Value, elem Value) error,
) error {
	flags, hash, keys, pos, err := cb1b2DecodeGroupHeader(rec, tmpBA, tmpVA)
	if err != nil {
		return err
	}
	if len(keys) != t.keyCount {
		return fmt.Errorf("query: group spill key count mismatch: got %d want %d", len(keys), t.keyCount)
	}
	entryIdx, err := t.findOrCreateGroupWithHash(hash, keys)
	if err != nil {
		return err
	}
	hasScalars := flags&cb1b2RecFlagHasScalars != 0
	numAggs := len(t.aggSpecs)
	aggBase := entryIdx * numAggs

	for a := 0; a < numAggs; a++ {
		st := &t.aggs[aggBase+a]
		switch st.op {
		case AggCountStar, AggCount:
			if !hasScalars {
				continue
			}
			if len(rec)-pos < 8 {
				return fmt.Errorf("query: truncated group spill count")
			}
			st.count += int64(binary.LittleEndian.Uint64(rec[pos : pos+8]))
			pos += 8
		case AggSum:
			if !hasScalars {
				continue
			}
			if len(rec)-pos < 17 {
				return fmt.Errorf("query: truncated group spill sum")
			}
			sf := rec[pos]
			pos++
			sc := int64(binary.LittleEndian.Uint64(rec[pos : pos+8]))
			pos += 8
			sBits := binary.LittleEndian.Uint64(rec[pos : pos+8])
			pos += 8
			var srcBig *big.Int
			if sf&cb1b2SumFlagBig != 0 {
				bl, bn := binary.Uvarint(rec[pos:])
				if bn <= 0 || uint64(len(rec)-pos-bn) < bl {
					return fmt.Errorf("query: corrupt group spill sumBig")
				}
				pos += bn
				srcBig = new(big.Int)
				if err := srcBig.GobDecode(rec[pos : pos+int(bl)]); err != nil {
					return err
				}
				pos += int(bl)
			}
			if sc == 0 {
				continue
			}
			var srcFlags uint8
			if sf&cb1b2SumFlagFloat != 0 {
				srcFlags |= aggFlagHasFloat
			}
			src := aggState{count: sc, sumBits: sBits, op: AggSum, flags: srcFlags, extraIdx: -1}
			if srcBig != nil {
				if err := t.cb1b2MergeSumBig(st, &src, srcBig); err != nil {
					return err
				}
			} else if err := t.mergeAggState(st, &src, nil); err != nil {
				return err
			}
		case AggAvg:
			if !hasScalars {
				continue
			}
			if len(rec)-pos < 17 {
				return fmt.Errorf("query: truncated group spill avg")
			}
			sf := rec[pos]
			pos++
			ac := int64(binary.LittleEndian.Uint64(rec[pos : pos+8]))
			pos += 8
			aBits := binary.LittleEndian.Uint64(rec[pos : pos+8])
			pos += 8
			st.count += ac
			st.setSumFloat(st.sumFloat() + math.Float64frombits(aBits))
			if sf&cb1b2SumFlagFloat != 0 {
				st.setHasFloat()
			}
		case AggMin, AggMax, AggFirst, AggLast:
			if !hasScalars {
				continue
			}
			if pos >= len(rec) {
				return fmt.Errorf("query: truncated group spill minmax flag")
			}
			hasVal := rec[pos] != 0
			pos++
			if !hasVal {
				continue
			}
			val, vn, vErr := cb1b2DecodeValue(rec[pos:], tmpBA, tmpVA, 0)
			if vErr != nil {
				return vErr
			}
			pos += vn
			switch st.op {
			case AggMin, AggMax:
				if err := t.updateAggState(st, val); err != nil {
					return err
				}
			case AggFirst:
				if !st.hasVal() {
					ex, err := t.ensureAggExtra(st)
					if err != nil {
						return err
					}
					cv, err := CloneValueInto(val, t.byteArena, t.valArena)
					if err != nil {
						return err
					}
					ex.val = cv
					st.setHasVal()
				}
			case AggLast:
				ex, err := t.ensureAggExtra(st)
				if err != nil {
					return err
				}
				cv, err := CloneValueInto(val, t.byteArena, t.valArena)
				if err != nil {
					return err
				}
				ex.val = cv
				st.setHasVal()
			}
		case AggCountDistinct, AggAddToSet, AggPush:
			var cnt uint64
			if chunkedSlices {
				if len(rec)-pos < 4 {
					return fmt.Errorf("query: truncated group spill elem count")
				}
				cnt = uint64(binary.LittleEndian.Uint32(rec[pos : pos+4]))
				pos += 4
			} else {
				var n int
				cnt, n = binary.Uvarint(rec[pos:])
				if n <= 0 {
					return fmt.Errorf("query: corrupt group spill elem count")
				}
				pos += n
			}
			for i := uint64(0); i < cnt; i++ {
				ev, en, eErr := cb1b2DecodeValue(rec[pos:], tmpBA, tmpVA, 0)
				if eErr != nil {
					return eErr
				}
				pos += en
				if skipDistinct && st.op == AggCountDistinct {
					if onDistinctElem != nil && !ev.IsNullOrMissing() {
						if err := onDistinctElem(hash, a, keys, ev); err != nil {
							return err
						}
					}
					continue
				}
				if err := t.updateAggState(st, ev); err != nil {
					return err
				}
			}
		}
	}
	if pos != len(rec) {
		return fmt.Errorf("query: trailing bytes in group spill record (%d != %d)", pos, len(rec))
	}
	if t.sharedMem != nil && t.memoryUsed() > t.accountedBytes {
		if err := t.commitMemory(); err != nil {
			return err
		}
	}
	return nil
}

func (t *arenaGroupTable) cb1b2MergeSumBig(dst, src *aggState, srcBig *big.Int) error {
	if dst.hasFloat() {
		sf, _ := new(big.Float).SetInt(srcBig).Float64()
		dst.setSumFloat(dst.sumFloat() + sf)
		dst.count += src.count
		return nil
	}
	ex, err := t.ensureAggExtra(dst)
	if err != nil {
		return err
	}
	if ex.sumBig == nil {
		if err := t.checkMemory(cb1b2AggBigIntBytes); err != nil {
			return err
		}
		ex.sumBig = big.NewInt(dst.sumInt())
		t.extraBytes += cb1b2AggBigIntBytes
	}
	if err := t.commitMemory(); err != nil {
		return err
	}
	ex.sumBig.Add(ex.sumBig, srcBig)
	dst.count += src.count
	return nil
}

func cb1b2AppendDistinctItem(dst []byte, groupHash uint64, aggIdx int, keys []Value, elem Value) ([]byte, error) {
	dst = append(dst, cb1b2RecKindDistinctItem)
	dst = binary.LittleEndian.AppendUint64(dst, groupHash)
	dst = binary.AppendUvarint(dst, uint64(aggIdx))
	dst = binary.AppendUvarint(dst, uint64(len(keys)))
	var err error
	for i := range keys {
		dst, err = cb1b2AppendValue(dst, keys[i], 0)
		if err != nil {
			return nil, err
		}
	}
	return cb1b2AppendValue(dst, elem, 0)
}

func cb1b2DecodeDistinctItem(rec []byte, ba *ByteArena, va *ValueArena) (groupHash uint64, aggIdx int, keys []Value, elem Value, err error) {
	if len(rec) < 11 || rec[0] != cb1b2RecKindDistinctItem {
		return 0, 0, nil, Value{}, fmt.Errorf("query: corrupt distinct spill record header")
	}
	groupHash = binary.LittleEndian.Uint64(rec[1:9])
	pos := 9
	ai, n := binary.Uvarint(rec[pos:])
	if n <= 0 || ai > math.MaxInt32 {
		return 0, 0, nil, Value{}, fmt.Errorf("query: corrupt distinct spill aggIdx")
	}
	pos += n
	aggIdx = int(ai)
	kc, n := binary.Uvarint(rec[pos:])
	if n <= 0 || kc > uint64(len(rec)-pos) {
		return 0, 0, nil, Value{}, fmt.Errorf("query: corrupt distinct spill key count")
	}
	pos += n
	if kc > 0 {
		if va != nil {
			keys, err = va.Alloc(int(kc))
			if err != nil {
				return 0, 0, nil, Value{}, err
			}
		} else {
			keys = make([]Value, int(kc))
		}
		for i := 0; i < int(kc); i++ {
			kv, kn, kErr := cb1b2DecodeValue(rec[pos:], ba, va, 0)
			if kErr != nil {
				return 0, 0, nil, Value{}, kErr
			}
			keys[i] = kv
			pos += kn
		}
	}
	elem, en, eErr := cb1b2DecodeValue(rec[pos:], ba, va, 0)
	if eErr != nil {
		return 0, 0, nil, Value{}, eErr
	}
	pos += en
	if pos != len(rec) {
		return 0, 0, nil, Value{}, fmt.Errorf("query: trailing bytes in distinct spill record")
	}
	return groupHash, aggIdx, keys, elem, nil
}
