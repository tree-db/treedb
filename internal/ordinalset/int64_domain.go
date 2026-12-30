package ordinalset

import (
	"encoding/binary"
	"hash/fnv"
	"math"
	"slices"
)

// Int64DomainSet stores an exact set of int64 keys whose inclusive span
// uint64(maxKey) - uint64(minKey) fits in uint32, backed by a read-only *Set.
// It uses unsigned two's-complement subtraction so negative-to-positive spans
// and extreme int64 values never overflow.
type Int64DomainSet struct {
	minKey  int64
	maxKey  int64
	span    uint32
	hasNull bool
	set     *Set
}

// NewInt64DomainSet builds an Int64DomainSet from keys. It returns (nil, false)
// when keys is empty or uint64(maxKey)-uint64(minKey) exceeds math.MaxUint32.
func NewInt64DomainSet(keys []int64) (*Int64DomainSet, bool) {
	return NewInt64DomainSetWithNull(keys, false)
}

// NewInt64DomainSetWithNull builds an Int64DomainSet from keys while recording
// whether SQL NULL was observed in the materialized source domain.
func NewInt64DomainSetWithNull(keys []int64, hasNull bool) (*Int64DomainSet, bool) {
	if len(keys) == 0 {
		return nil, false
	}
	minKey, maxKey := keys[0], keys[0]
	for _, k := range keys[1:] {
		if k < minKey {
			minKey = k
		}
		if k > maxKey {
			maxKey = k
		}
	}
	diff := uint64(maxKey) - uint64(minKey)
	if diff > math.MaxUint32 {
		return nil, false
	}
	offsets := make([]uint32, len(keys))
	for i, k := range keys {
		offsets[i] = uint32(uint64(k) - uint64(minKey))
	}
	slices.Sort(offsets)
	// Deduplicate in-place because FromSortedU32 requires strictly ascending input.
	w := 1
	for i := 1; i < len(offsets); i++ {
		if offsets[i] != offsets[i-1] {
			offsets[w] = offsets[i]
			w++
		}
	}
	set, err := FromSortedU32(offsets[:w])
	if err != nil {
		return nil, false
	}
	return &Int64DomainSet{
		minKey:  minKey,
		maxKey:  maxKey,
		span:    uint32(diff),
		hasNull: hasNull,
		set:     set,
	}, true
}

// ContainsInt64 reports whether v is a member of the non-null domain.
func (d *Int64DomainSet) ContainsInt64(v int64) bool {
	if d == nil || d.set == nil || d.set.IsEmpty() {
		return false
	}
	off := uint64(v) - uint64(d.minKey)
	return off <= uint64(d.span) && d.set.ContainsU32(uint32(off))
}

// MinKey returns the minimum non-null key in the domain.
func (d *Int64DomainSet) MinKey() int64 {
	if d == nil {
		return 0
	}
	return d.minKey
}

// MaxKey returns the maximum non-null key in the domain.
func (d *Int64DomainSet) MaxKey() int64 {
	if d == nil {
		return 0
	}
	return d.maxKey
}

// HasNull reports whether NULL was present in the source domain.
func (d *Int64DomainSet) HasNull() bool {
	return d != nil && d.hasNull
}

// Len returns the number of distinct non-null keys in the domain.
func (d *Int64DomainSet) Len() uint64 {
	if d == nil || d.set == nil {
		return 0
	}
	return d.set.Count()
}

// MemBytes returns an approximate retained memory footprint in bytes.
func (d *Int64DomainSet) MemBytes() uint64 {
	if d == nil {
		return 0
	}
	var base uint64 = 32
	if d.set != nil {
		base += d.set.MemBytes()
	}
	return base
}

// Release returns any pooled bitmap resources owned by d.
func (d *Int64DomainSet) Release() {
	if d == nil || d.set == nil {
		return
	}
	ReleaseSet(d.set)
	d.set = nil
}

// ForEach invokes fn for every non-null int64 key in ascending order until fn
// returns false.
func (d *Int64DomainSet) ForEach(fn func(int64) bool) {
	if d == nil || d.set == nil || fn == nil {
		return
	}
	base := uint64(d.minKey)
	d.set.ForEach(func(off uint64) bool {
		return fn(int64(base + off))
	})
}

// Hash64 returns a deterministic 64-bit hash of the domain bounds, null flag,
// and ascending key values for canonical expression keying.
func (d *Int64DomainSet) Hash64() uint64 {
	if d == nil {
		return 0
	}
	h := fnv.New64a()
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], uint64(d.minKey))
	_, _ = h.Write(buf[:])
	binary.LittleEndian.PutUint64(buf[:], uint64(d.maxKey))
	_, _ = h.Write(buf[:])
	if d.hasNull {
		_, _ = h.Write([]byte{1})
	} else {
		_, _ = h.Write([]byte{0})
	}
	if d.set != nil {
		d.set.ForEach(func(off uint64) bool {
			binary.LittleEndian.PutUint64(buf[:], off)
			_, _ = h.Write(buf[:])
			return true
		})
	}
	return h.Sum64()
}
