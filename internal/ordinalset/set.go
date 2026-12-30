// Package ordinalset provides TreeDB's adaptive, memory-bounded ordinal and
// row-ID set substrate backed by github.com/jpg/goaring v1.0.0.
//
// It enforces five scale and memory-safety guardrails:
//
//  1. Dense/monotonic uint64 ordinals only, with an inline epoch-0
//     *goaring.Bitmap fast path for [0, math.MaxUint32] (no goaring64).
//  2. Complete bypass of goaring v1.0.0's unbounded global scratch sync.Pool:
//     all builds use (*goaring.Builder).Bitmap(dst) with a non-nil dst from
//     ordinalset's 4 MiB-capped pool, clones use pairwise goaring.Or with an
//     immutable zero Bitmap, and multi-set operations ping-pong between two
//     distinct pooled dst bitmaps.
//  3. Sets with cardinality <= 64 stay in KindSmallSorted with zero
//     *goaring.Bitmap allocations.
//  4. Zero-value goaring.Builder only (never goaring.NewBuilder), with
//     fail-closed 32-bit guards at the 512 MiB single-bitmap ceiling.
//  5. Ordinals > math.MaxUint32 partition into sorted epochs of 2^32 ordinals,
//     failing closed with ErrNonMonotonicHighEntropyOrdinals above 4,096
//     distinct epochs.
package ordinalset

import (
	"errors"
	"iter"
	"math"
	"slices"
	"sort"
	"unsafe"

	"github.com/jpg/goaring"
	"github.com/tidwall/btree"
)

// Kind identifies the active internal representation of a Set.
type Kind uint8

const (
	// KindEmpty represents the empty set.
	KindEmpty Kind = iota
	// KindAll represents the half-open dense universe [0, universe) in O(1) space.
	KindAll
	// KindSmallSorted stores 1..64 strictly increasing uint64 ordinals inline
	// without allocating any *goaring.Bitmap.
	KindSmallSorted
	// KindRoaring32 stores >64 ordinals all within [0, math.MaxUint32] in an
	// inline epoch0 *goaring.Bitmap.
	KindRoaring32
	// KindEpochRoaring stores ordinals spanning epoch > 0 in sorted 2^32 epochs.
	KindEpochRoaring
)

// String returns a human-readable name for k.
func (k Kind) String() string {
	switch k {
	case KindEmpty:
		return "empty"
	case KindAll:
		return "all"
	case KindSmallSorted:
		return "small_sorted"
	case KindRoaring32:
		return "roaring32"
	case KindEpochRoaring:
		return "epoch_roaring"
	default:
		return "unknown"
	}
}

var (
	// ErrNonMonotonicHighEntropyOrdinals is returned (or raised when an
	// error-free algebra operation would have to materialize >4,096 epochs)
	// when ordinals span more than maxEpochsDefault distinct 2^32 epochs.
	ErrNonMonotonicHighEntropyOrdinals = errors.New("ordinalset: ordinals exceed maximum epoch count (non-monotonic or high-entropy uint64 input)")

	// ErrOrdinalSetMemoryLimit is returned when a single backing bitmap would
	// exceed the 32-bit safe memory limit (512 MiB).
	ErrOrdinalSetMemoryLimit = errors.New("ordinalset: bitmap exceeds 32-bit 512 MiB memory limit")

	// ErrCorruptOrdinalSet is returned when binary decoding fails magic,
	// version, CRC32, bounds, or representation invariant checks.
	ErrCorruptOrdinalSet = errors.New("ordinalset: corrupt encoded ordinal set")

	// ErrUnsortedOrdinals is returned by FromSorted / FromSortedU32 when the
	// input slice is not monotonically non-decreasing.
	ErrUnsortedOrdinals = errors.New("ordinalset: input ordinals are not sorted")

	// ErrOrdinalSetCardinalityOverflow is raised when OrCount exceeds math.MaxUint64.
	ErrOrdinalSetCardinalityOverflow = errors.New("ordinalset: cardinality overflows uint64")
)

type epochBitmap struct {
	hi32 uint32
	bm   *goaring.Bitmap
}

// Set is an adaptive, memory-bounded set of monotonic uint64 ordinals.
// Once built or frozen, a Set is safe for concurrent reads from multiple
// goroutines. Mutation occurs only when a Set is passed as dst to algebra
// operations or returned via ReleaseSet.
type Set struct {
	kind     Kind
	universe uint64
	small    []uint64
	epoch0   *goaring.Bitmap
	epochs   []epochBitmap
	count    uint64
}

// Empty returns a new empty Set.
func Empty() *Set {
	return &Set{kind: KindEmpty}
}

// All returns a Set representing the dense half-open universe [0, limit) in
// O(1) space. If limit == 0, it returns an empty Set.
func All(limit uint64) *Set {
	if limit == 0 {
		return Empty()
	}
	return &Set{kind: KindAll, universe: limit}
}

// Kind returns the active representation kind of s. A nil receiver is KindEmpty.
func (s *Set) Kind() Kind {
	if s == nil {
		return KindEmpty
	}
	return s.kind
}

// IsEmpty reports whether s contains zero ordinals.
func (s *Set) IsEmpty() bool {
	return s == nil || s.kind == KindEmpty
}

// IsAll reports whether s is represented as a dense [0, universe) universe.
func (s *Set) IsAll() bool {
	return s != nil && s.kind == KindAll
}

// Count returns the cardinality of s.
func (s *Set) Count() uint64 {
	if s == nil {
		return 0
	}
	switch s.kind {
	case KindEmpty:
		return 0
	case KindAll:
		return s.universe
	case KindSmallSorted:
		return uint64(len(s.small))
	case KindRoaring32, KindEpochRoaring:
		return s.count
	default:
		return 0
	}
}

// MemBytes returns the tracked heap memory bytes held by s's backing storage,
// including retained slice capacity on reused destination sets.
func (s *Set) MemBytes() uint64 {
	if s == nil {
		return 0
	}
	retainedCap := uint64(cap(s.small))*8 + uint64(cap(s.epochs))*uint64(unsafe.Sizeof(epochBitmap{}))
	switch s.kind {
	case KindEmpty, KindAll:
		return retainedCap
	case KindSmallSorted:
		return retainedCap
	case KindRoaring32:
		total := retainedCap
		if s.epoch0 != nil {
			if m := s.epoch0.MemSize(); m > 0 {
				total += uint64(m)
			}
		}
		return total
	case KindEpochRoaring:
		total := retainedCap
		for _, e := range s.epochs {
			if e.bm != nil {
				if m := e.bm.MemSize(); m > 0 {
					total += uint64(m)
				}
			}
		}
		return total
	default:
		return retainedCap
	}
}

// ChargeCOW invokes admit(s.MemBytes()) when admit != nil and returns its error.
func (s *Set) ChargeCOW(admit func(uint64) error) error {
	if admit == nil {
		return nil
	}
	return admit(s.MemBytes())
}

// resetEmptyNoPool resets scalar fields without touching pools. Caller must
// ensure epoch0/epochs are already nil or released.
func (s *Set) resetEmptyNoPool() {
	s.kind = KindEmpty
	s.universe = 0
	s.count = 0
	s.small = s.small[:0]
	s.epoch0 = nil
	s.epochs = s.epochs[:0]
}

func (s *Set) releaseBitmaps() {
	if s.epoch0 != nil {
		releaseBitmap(s.epoch0)
		s.epoch0 = nil
	}
	for i := range s.epochs {
		if s.epochs[i].bm != nil {
			releaseBitmap(s.epochs[i].bm)
			s.epochs[i].bm = nil
		}
	}
	s.epochs = s.epochs[:0]
}

func (s *Set) setEmpty() *Set {
	s.releaseBitmaps()
	s.kind = KindEmpty
	s.universe = 0
	s.count = 0
	s.small = nil
	s.epochs = nil
	return s
}

func (s *Set) setAll(limit uint64) *Set {
	if limit == 0 {
		return s.setEmpty()
	}
	s.releaseBitmaps()
	s.kind = KindAll
	s.universe = limit
	s.count = 0
	s.small = nil
	s.epochs = nil
	return s
}

func (s *Set) setSmallCopy(vals []uint64) *Set {
	if len(vals) == 0 {
		return s.setEmpty()
	}
	s.releaseBitmaps()
	s.kind = KindSmallSorted
	s.universe = 0
	s.count = 0
	if cap(s.small) < len(vals) {
		s.small = make([]uint64, len(vals))
	} else {
		s.small = s.small[:len(vals)]
	}
	copy(s.small, vals)
	return s
}

func (s *Set) setRoaring32Take(bm *goaring.Bitmap, card uint64) *Set {
	if bm == nil || card == 0 {
		if s.epoch0 == bm {
			s.epoch0 = nil
		}
		releaseBitmap(bm)
		return s.setEmpty()
	}
	if card <= maxSmallSorted {
		var buf [maxSmallSorted]uint64
		n := collectBitmapU64(bm, 0, buf[:])
		if s.epoch0 == bm {
			s.epoch0 = nil
		}
		releaseBitmap(bm)
		return s.setSmallCopy(buf[:n])
	}
	old := s.epoch0
	if old != bm {
		releaseBitmap(old)
	}
	for i := range s.epochs {
		releaseBitmap(s.epochs[i].bm)
		s.epochs[i].bm = nil
	}
	s.epochs = s.epochs[:0]
	s.small = s.small[:0]
	s.universe = 0
	s.kind = KindRoaring32
	s.epoch0 = bm
	s.count = card
	return s
}

func (s *Set) setEpochsTake(epochs []epochBitmap, total uint64) *Set {
	if len(epochs) == 0 || total == 0 {
		releaseEpochs(epochs)
		return s.setEmpty()
	}
	if total <= maxSmallSorted {
		var buf [maxSmallSorted]uint64
		n := 0
		for _, e := range epochs {
			n += collectBitmapU64(e.bm, uint64(e.hi32)<<32, buf[n:])
		}
		releaseEpochs(epochs)
		return s.setSmallCopy(buf[:n])
	}
	if len(epochs) == 1 && epochs[0].hi32 == 0 {
		bm := epochs[0].bm
		epochs[0].bm = nil
		return s.setRoaring32Take(bm, total)
	}
	releaseBitmap(s.epoch0)
	s.epoch0 = nil
	for i := range s.epochs {
		releaseBitmap(s.epochs[i].bm)
		s.epochs[i].bm = nil
	}
	s.epochs = epochs
	s.small = s.small[:0]
	s.universe = 0
	s.kind = KindEpochRoaring
	s.count = total
	return s
}

func releaseEpochs(epochs []epochBitmap) {
	for i := range epochs {
		if epochs[i].bm != nil {
			releaseBitmap(epochs[i].bm)
			epochs[i].bm = nil
		}
	}
}

func collectBitmapU64(bm *goaring.Bitmap, base uint64, dst []uint64) int {
	n := 0
	for v := range bm.All() {
		dst[n] = base | uint64(v)
		n++
	}
	return n
}

func bitmapCount(bm *goaring.Bitmap) uint64 {
	if bm == nil || bm.IsEmpty() {
		return 0
	}
	return bm.Count()
}

// FromSorted builds a Set from a monotonically non-decreasing slice of uint64
// ordinals (duplicates are deduplicated). It returns ErrUnsortedOrdinals if any
// element is smaller than its predecessor, and
// ErrNonMonotonicHighEntropyOrdinals if distinct 2^32 epochs exceed 4,096.
func FromSorted(ords []uint64) (*Set, error) {
	if len(ords) == 0 {
		return Empty(), nil
	}
	// Fast validation + small-set path (zero *goaring.Bitmap allocation).
	var smallBuf [maxSmallSorted]uint64
	smallLen := 1
	smallBuf[0] = ords[0]
	prev := ords[0]
	i := 1
	for ; i < len(ords); i++ {
		v := ords[i]
		if v < prev {
			return nil, ErrUnsortedOrdinals
		}
		if v == prev {
			continue
		}
		if smallLen == maxSmallSorted {
			break
		}
		prev = v
		smallBuf[smallLen] = v
		smallLen++
	}
	if i == len(ords) {
		s := AcquireSet()
		s.setSmallCopy(smallBuf[:smallLen])
		return s, nil
	}

	// More than 64 unique ordinals: validate monotonicity + count epochs, and
	// build via pooled zero-value goaring.Builder -> builder.Bitmap(dst).
	allU32 := prev <= math.MaxUint32
	if allU32 {
		// Check whether the tail remains within [0, MaxUint32].
		tailPrev := prev
		for j := i; j < len(ords); j++ {
			v := ords[j]
			if v < tailPrev {
				return nil, ErrUnsortedOrdinals
			}
			tailPrev = v
			if v > math.MaxUint32 {
				allU32 = false
				break
			}
		}
	}

	if allU32 {
		if err := checkSortedInputLimit(is32BitPlatform, len(ords)); err != nil {
			return nil, err
		}
		b := acquireBuilder()
		var addedItems uint64
		for j := 0; j < smallLen; j++ {
			b.Add(uint32(smallBuf[j]))
			addedItems++
		}
		var chunk [256]uint32
		cn := 0
		last := prev
		for j := i; j < len(ords); j++ {
			v := ords[j]
			if v == last {
				continue
			}
			last = v
			chunk[cn] = uint32(v)
			cn++
			addedItems++
			if cn == len(chunk) {
				b.AddMany(chunk[:cn])
				cn = 0
			}
		}
		if cn > 0 {
			b.AddMany(chunk[:cn])
		}
		dst := acquireBitmap()
		b.Bitmap(dst)
		memSize := dst.MemSize()
		releaseBuilder(b, memSize, addedItems, false)
		if err := checkBitmapMemLimit(dst); err != nil {
			releaseBitmap(dst)
			return nil, err
		}
		card := dst.Count()
		s := AcquireSet()
		s.setRoaring32Take(dst, card)
		return s, nil
	}

	// Multi-epoch sorted path.
	if err := checkSortedInputLimit(is32BitPlatform, len(ords)); err != nil {
		return nil, err
	}
	var epochs []epochBitmap
	var curHi uint32
	var curBuilder *goaring.Builder
	var curAdded uint64
	var curCount uint64
	var total uint64
	var totalBytes uint64
	var chunk [256]uint32
	cn := 0

	flushChunk := func() {
		if cn > 0 {
			curBuilder.AddMany(chunk[:cn])
			cn = 0
		}
	}
	finishEpoch := func() error {
		if curBuilder == nil {
			return nil
		}
		flushChunk()
		bm := acquireBitmap()
		curBuilder.Bitmap(bm)
		memSize := bm.MemSize()
		releaseBuilder(curBuilder, memSize, curAdded, false)
		curBuilder = nil
		curAdded = 0
		var err error
		if totalBytes, err = checkEpochMemAccum(totalBytes, bm); err != nil {
			releaseBitmap(bm)
			return err
		}
		c := bm.Count()
		curCount = c
		total += c
		epochs = append(epochs, epochBitmap{hi32: curHi, bm: bm})
		return nil
	}
	startEpoch := func(hi uint32) error {
		if len(epochs)+1 > maxEpochsDefault {
			return ErrNonMonotonicHighEntropyOrdinals
		}
		curHi = hi
		curBuilder = acquireBuilder()
		curAdded = 0
		curCount = 0
		return nil
	}
	_ = curCount

	addSorted := func(v uint64) error {
		hi := uint32(v >> 32)
		if curBuilder == nil {
			if err := startEpoch(hi); err != nil {
				return err
			}
		} else if hi != curHi {
			if err := finishEpoch(); err != nil {
				return err
			}
			if err := startEpoch(hi); err != nil {
				return err
			}
		}
		chunk[cn] = uint32(v)
		cn++
		curAdded++
		if cn == len(chunk) {
			flushChunk()
		}
		return nil
	}

	for j := 0; j < smallLen; j++ {
		if err := addSorted(smallBuf[j]); err != nil {
			if curBuilder != nil {
				releaseBuilder(curBuilder, maxPooledBitmapBytes+1, curAdded, true)
			}
			releaseEpochs(epochs)
			return nil, err
		}
	}
	last := prev
	for j := i; j < len(ords); j++ {
		v := ords[j]
		if v < last {
			if curBuilder != nil {
				releaseBuilder(curBuilder, maxPooledBitmapBytes+1, curAdded, true)
			}
			releaseEpochs(epochs)
			return nil, ErrUnsortedOrdinals
		}
		if v == last {
			continue
		}
		last = v
		if err := addSorted(v); err != nil {
			if curBuilder != nil {
				releaseBuilder(curBuilder, maxPooledBitmapBytes+1, curAdded, true)
			}
			releaseEpochs(epochs)
			return nil, err
		}
	}
	if err := finishEpoch(); err != nil {
		releaseEpochs(epochs)
		return nil, err
	}
	s := AcquireSet()
	s.setEpochsTake(epochs, total)
	return s, nil
}

// FromSortedU32 builds a Set from a monotonically non-decreasing slice of
// uint32 ordinals (duplicates are deduplicated).
func FromSortedU32(ords []uint32) (*Set, error) {
	if len(ords) == 0 {
		return Empty(), nil
	}
	var smallBuf [maxSmallSorted]uint64
	smallLen := 1
	smallBuf[0] = uint64(ords[0])
	prev := ords[0]
	i := 1
	for ; i < len(ords); i++ {
		v := ords[i]
		if v < prev {
			return nil, ErrUnsortedOrdinals
		}
		if v == prev {
			continue
		}
		if smallLen == maxSmallSorted {
			break
		}
		prev = v
		smallBuf[smallLen] = uint64(v)
		smallLen++
	}
	if i == len(ords) {
		s := AcquireSet()
		s.setSmallCopy(smallBuf[:smallLen])
		return s, nil
	}

	// Validate sorted order of the tail before building.
	tailPrev := prev
	for j := i; j < len(ords); j++ {
		v := ords[j]
		if v < tailPrev {
			return nil, ErrUnsortedOrdinals
		}
		tailPrev = v
	}
	if err := checkSortedInputLimit(is32BitPlatform, len(ords)); err != nil {
		return nil, err
	}

	b := acquireBuilder()
	for j := 0; j < smallLen; j++ {
		b.Add(uint32(smallBuf[j]))
	}
	b.AddMany(ords[i:])
	dst := acquireBitmap()
	b.Bitmap(dst)
	memSize := dst.MemSize()
	releaseBuilder(b, memSize, uint64(smallLen)+uint64(len(ords)-i), false)
	if err := checkBitmapMemLimit(dst); err != nil {
		releaseBitmap(dst)
		return nil, err
	}
	card := dst.Count()
	s := AcquireSet()
	s.setRoaring32Take(dst, card)
	return s, nil
}

// FromRange builds a Set containing all ordinals in the half-open range
// [lo, hiExcl). If lo >= hiExcl, it returns Empty(). If lo == 0, it returns
// All(hiExcl) in O(1) space.
func FromRange(lo, hiExcl uint64) (*Set, error) {
	if lo >= hiExcl {
		return Empty(), nil
	}
	if lo == 0 {
		return All(hiExcl), nil
	}
	span := hiExcl - lo
	if span <= maxSmallSorted {
		var buf [maxSmallSorted]uint64
		for i := uint64(0); i < span; i++ {
			buf[i] = lo + i
		}
		s := AcquireSet()
		s.setSmallCopy(buf[:span])
		return s, nil
	}
	endIncl := hiExcl - 1
	startHi := uint32(lo >> 32)
	endHi := uint32(endIncl >> 32)
	numEpochs := uint64(endHi-startHi) + 1
	if numEpochs > maxEpochsDefault {
		return nil, ErrNonMonotonicHighEntropyOrdinals
	}
	if estimateRangeTotalBytes(lo, hiExcl) > maxTotalMaterializedBytes {
		return nil, ErrOrdinalSetMemoryLimit
	}

	if startHi == 0 && endHi == 0 {
		bm, err := buildRangeBitmap(lo, hiExcl)
		if err != nil {
			return nil, err
		}
		s := AcquireSet()
		s.setRoaring32Take(bm, span)
		return s, nil
	}

	epochs := make([]epochBitmap, 0, int(numEpochs))
	var totalBytes uint64
	for hi := startHi; ; hi++ {
		var eLo, eHi uint64
		if hi == startHi {
			eLo = uint64(uint32(lo))
		}
		if hi == endHi {
			eHi = uint64(uint32(endIncl)) + 1
		} else {
			eHi = uint64(math.MaxUint32) + 1
		}
		bm, err := buildRangeBitmap(eLo, eHi)
		if err != nil {
			releaseEpochs(epochs)
			return nil, err
		}
		if ms := bm.MemSize(); ms > 0 {
			if uint64(ms) > maxTotalMaterializedBytes-totalBytes {
				releaseBitmap(bm)
				releaseEpochs(epochs)
				return nil, ErrOrdinalSetMemoryLimit
			}
			totalBytes += uint64(ms)
		}
		epochs = append(epochs, epochBitmap{hi32: hi, bm: bm})
		if hi == endHi {
			break
		}
	}
	s := AcquireSet()
	s.setEpochsTake(epochs, span)
	return s, nil
}

func buildRangeBitmap(lo, hiExcl uint64) (*goaring.Bitmap, error) {
	b := acquireBuilder()
	b.AddRange(lo, hiExcl)
	dst := acquireBitmap()
	b.Bitmap(dst)
	memSize := dst.MemSize()
	oversize := hiExcl-lo > maxPooledBuilderItems
	releaseBuilder(b, memSize, 0, oversize)
	if err := checkBitmapMemLimit(dst); err != nil {
		releaseBitmap(dst)
		return nil, err
	}
	return dst, nil
}

// Builder incrementally constructs a Set without touching goaring.NewBuilder
// or goaring's global scratch pool (Guardrails 2, 3, 4, 5).
// The zero value is ready for use. Do not copy a Builder after first use.
type Builder struct {
	small    [maxSmallSorted]uint64
	smallLen int
	promoted bool

	hasEpoch0 bool
	b0        goaring.Builder // zero-value embedded; NEVER call goaring.NewBuilder
	epochs    map[uint32]*goaring.Builder

	rangeContainers    *btree.BTreeG[containerSpan] // sorted, disjoint half-open container ID ranges [lo, hiExcl)
	lookupPages        *btree.BTreeG[containerSpan] // sorted, disjoint half-open 256-container lookup page ranges
	promotedContainers *btree.BTreeG[containerSpan] // containers already charged worst-case 8 KiB bitset promotion
	rangeEstBytes      uint64

	err error
}

type containerSpan struct {
	lo     uint64
	hiExcl uint64
}

func lessContainerSpan(a, b containerSpan) bool {
	return a.lo < b.lo
}

// Reset clears all values and any latched error while retaining allocated
// scratch memory for reuse.
func (b *Builder) Reset() {
	b.smallLen = 0
	b.promoted = false
	b.hasEpoch0 = false
	// Drop retained epoch-0 container buffers and lookup pages so subsequent
	// builds on non-zero epochs cannot accumulate unbudgeted live scratch.
	b.b0 = goaring.Builder{}
	for _, eb := range b.epochs {
		eb.Reset()
	}
	if len(b.epochs) > 0 {
		clear(b.epochs)
	}
	if b.rangeContainers != nil {
		b.rangeContainers.Clear()
	}
	if b.lookupPages != nil {
		b.lookupPages.Clear()
	}
	if b.promotedContainers != nil {
		b.promotedContainers.Clear()
	}
	b.rangeEstBytes = 0
	b.err = nil
}

// Add inserts ord into the builder. Errors (such as exceeding
// maxEpochsDefault) are latched and returned by Build.
func (b *Builder) Add(ord uint64) {
	if b.err != nil {
		return
	}
	if !b.promoted {
		if b.insertSmall(ord) {
			return
		}
		if err := b.promote(); err != nil {
			b.err = err
			return
		}
	}
	b.addPromoted(ord)
}

// AddU32 inserts a uint32 ordinal into the builder.
func (b *Builder) AddU32(ord uint32) {
	b.Add(uint64(ord))
}

// AddRange inserts the half-open range [lo, hiExcl) into the builder.
func (b *Builder) AddRange(lo, hiExcl uint64) {
	if b.err != nil || lo >= hiExcl {
		return
	}
	span := hiExcl - lo
	if !b.promoted && span <= maxSmallSorted {
		for i := uint64(0); i < span; i++ {
			b.Add(lo + i)
			if b.err != nil {
				return
			}
		}
		return
	}
	if !b.promoted {
		if err := b.promote(); err != nil {
			b.err = err
			return
		}
	}
	endIncl := hiExcl - 1
	startHi := uint32(lo >> 32)
	endHi := uint32(endIncl >> 32)
	numEpochs := uint64(endHi-startHi) + 1
	if numEpochs > maxEpochsDefault {
		b.err = ErrNonMonotonicHighEntropyOrdinals
		return
	}
	if !b.chargeRangeBudget(lo, hiExcl) {
		b.err = ErrOrdinalSetMemoryLimit
		return
	}
	for hi := startHi; ; hi++ {
		eb, err := b.epochBuilder(hi)
		if err != nil {
			b.err = err
			return
		}
		var eLo, eHi uint64
		if hi == startHi {
			eLo = uint64(uint32(lo))
		}
		if hi == endHi {
			eHi = uint64(uint32(endIncl)) + 1
		} else {
			eHi = uint64(math.MaxUint32) + 1
		}
		eb.AddRange(eLo, eHi)
		if hi == endHi {
			break
		}
	}
}

func (b *Builder) insertSmall(ord uint64) bool {
	// Fast append path for sorted input.
	if b.smallLen == 0 || ord > b.small[b.smallLen-1] {
		if b.smallLen == maxSmallSorted {
			return false
		}
		b.small[b.smallLen] = ord
		b.smallLen++
		return true
	}
	idx := sort.Search(b.smallLen, func(i int) bool { return b.small[i] >= ord })
	if idx < b.smallLen && b.small[idx] == ord {
		return true
	}
	if b.smallLen == maxSmallSorted {
		return false
	}
	copy(b.small[idx+1:b.smallLen+1], b.small[idx:b.smallLen])
	b.small[idx] = ord
	b.smallLen++
	return true
}

func (b *Builder) promote() error {
	b.promoted = true
	for i := 0; i < b.smallLen; i++ {
		if err := b.addPromotedErr(b.small[i]); err != nil {
			return err
		}
	}
	b.smallLen = 0
	return nil
}

func (b *Builder) addPromoted(ord uint64) {
	if err := b.addPromotedErr(ord); err != nil {
		b.err = err
	}
}

func (b *Builder) addPromotedErr(ord uint64) error {
	hi := uint32(ord >> 32)
	var existing *goaring.Builder
	if hi == 0 && b.hasEpoch0 {
		existing = &b.b0
	} else if hi != 0 && b.epochs != nil {
		existing = b.epochs[hi]
	}
	// Avoid charging an 8 KiB bitset promotion for duplicates already present
	// in the epoch builder (goaring.Builder.Contains is non-mutating).
	if existing != nil && existing.Contains(uint32(ord)) {
		return nil
	}
	cid := ord >> 16
	if !b.chargeContainerSpan(cid, cid+1, estBuilderBytesPerPoint, false, false, false) {
		return ErrOrdinalSetMemoryLimit
	}
	eb, err := b.epochBuilder(hi)
	if err != nil {
		return err
	}
	eb.Add(uint32(ord))
	return nil
}

func (b *Builder) epochCount() int {
	n := len(b.epochs)
	if b.hasEpoch0 {
		n++
	}
	return n
}

func (b *Builder) epochBuilder(hi uint32) (*goaring.Builder, error) {
	if hi == 0 {
		if !b.hasEpoch0 {
			if b.epochCount()+1 > maxEpochsDefault {
				return nil, ErrNonMonotonicHighEntropyOrdinals
			}
			b.hasEpoch0 = true
		}
		return &b.b0, nil
	}
	if b.epochs != nil {
		if eb, ok := b.epochs[hi]; ok {
			return eb, nil
		}
	}
	if b.epochCount()+1 > maxEpochsDefault {
		return nil, ErrNonMonotonicHighEntropyOrdinals
	}
	if b.epochs == nil {
		b.epochs = make(map[uint32]*goaring.Builder)
	}
	eb := new(goaring.Builder)
	b.epochs[hi] = eb
	return eb, nil
}

// Build materializes an immutable-by-convention *Set containing all ordinals
// added so far. The Builder retains its state and may continue to be used or
// Reset.
func (b *Builder) Build() (*Set, error) {
	if b.err != nil {
		return nil, b.err
	}
	if !b.promoted {
		if b.smallLen == 0 {
			return Empty(), nil
		}
		s := AcquireSet()
		s.setSmallCopy(b.small[:b.smallLen])
		return s, nil
	}

	// Single epoch-0 fast path.
	if len(b.epochs) == 0 {
		if !b.hasEpoch0 || b.b0.Count() == 0 {
			return Empty(), nil
		}
		dst := acquireBitmap()
		b.b0.Bitmap(dst)
		memSize := dst.MemSize()
		if err := checkBitmapBytesLimit(is32BitPlatform, memSize); err != nil {
			releaseBitmap(dst)
			return nil, err
		}
		if memSize > maxTotalMaterializedBytes {
			releaseBitmap(dst)
			return nil, ErrOrdinalSetMemoryLimit
		}
		card := dst.Count()
		s := AcquireSet()
		s.setRoaring32Take(dst, card)
		return s, nil
	}

	// Multi-epoch build.
	keys := make([]uint32, 0, len(b.epochs))
	for hi, eb := range b.epochs {
		if eb.Count() > 0 {
			keys = append(keys, hi)
		}
	}
	slices.Sort(keys)

	epochs := make([]epochBitmap, 0, len(keys)+1)
	var total uint64
	var totalBytes uint64
	addMeasured := func(hi uint32, eb *goaring.Builder) error {
		bm := acquireBitmap()
		eb.Bitmap(bm)
		memSize := bm.MemSize()
		if err := checkBitmapBytesLimit(is32BitPlatform, memSize); err != nil {
			releaseBitmap(bm)
			return err
		}
		if memSize > 0 {
			if uint64(memSize) > maxTotalMaterializedBytes-totalBytes {
				releaseBitmap(bm)
				return ErrOrdinalSetMemoryLimit
			}
			totalBytes += uint64(memSize)
		}
		total += bm.Count()
		epochs = append(epochs, epochBitmap{hi32: hi, bm: bm})
		return nil
	}
	if b.hasEpoch0 && b.b0.Count() > 0 {
		if err := addMeasured(0, &b.b0); err != nil {
			releaseEpochs(epochs)
			return nil, err
		}
	}
	for _, hi := range keys {
		if err := addMeasured(hi, b.epochs[hi]); err != nil {
			releaseEpochs(epochs)
			return nil, err
		}
	}
	s := AcquireSet()
	s.setEpochsTake(epochs, total)
	return s, nil
}

// chargeRangeBudget merges the half-open 65,536-ordinal container interval for
// [lo, hiExcl) into b.rangeContainers without double-charging overlaps. It
// returns false (without mutating b.rangeContainers) if total estimated bytes
// would exceed maxBuilderScratchBytes.
func (b *Builder) chargeRangeBudget(lo, hiExcl uint64) bool {
	cLo := lo >> 16
	cHiExcl := ((hiExcl - 1) >> 16) + 1
	return b.chargeContainerSpan(cLo, cHiExcl, estBuilderBytesPerRangeCall, true, lo&0xFFFF != 0, hiExcl&0xFFFF != 0)
}

func spanContains(tree *btree.BTreeG[containerSpan], cid uint64) bool {
	if tree == nil {
		return false
	}
	found := false
	tree.Descend(containerSpan{lo: cid}, func(sp containerSpan) bool {
		found = sp.hiExcl > cid
		return false
	})
	return found
}

func computeSpanMerge(tree *btree.BTreeG[containerSpan], lo, hiExcl uint64, delBuf []containerSpan) (added, mergedLo, mergedHi uint64, toDelete []containerSpan) {
	startKey := lo
	tree.Descend(containerSpan{lo: lo}, func(sp containerSpan) bool {
		if sp.hiExcl >= lo {
			startKey = sp.lo
		}
		return false
	})
	mergedLo = lo
	mergedHi = hiExcl
	var overlap uint64
	toDelete = delBuf[:0]
	tree.Ascend(containerSpan{lo: startKey}, func(sp containerSpan) bool {
		if sp.lo > mergedHi {
			return false
		}
		if sp.lo < mergedLo {
			mergedLo = sp.lo
		}
		if sp.hiExcl > mergedHi {
			mergedHi = sp.hiExcl
		}
		overlap += sp.hiExcl - sp.lo
		toDelete = append(toDelete, sp)
		return true
	})
	return (mergedHi - mergedLo) - overlap, mergedLo, mergedHi, toDelete
}

func applySpanMerge(tree *btree.BTreeG[containerSpan], added, mergedLo, mergedHi uint64, toDelete []containerSpan) {
	if added == 0 {
		return
	}
	for _, sp := range toDelete {
		tree.Delete(sp)
	}
	tree.Set(containerSpan{lo: mergedLo, hiExcl: mergedHi})
}

func (b *Builder) chargeContainerSpan(cLo, cHiExcl, perCallBytes uint64, isRange, partialLo, partialHi bool) bool {
	const estBuilderBitsetPromoBytes uint64 = 8192
	if b.rangeContainers == nil {
		b.rangeContainers = btree.NewBTreeG(lessContainerSpan)
	}
	if b.lookupPages == nil {
		b.lookupPages = btree.NewBTreeG(lessContainerSpan)
	}
	var cDelBuf [8]containerSpan
	addedContainers, cMergedLo, cMergedHi, cToDelete := computeSpanMerge(b.rangeContainers, cLo, cHiExcl, cDelBuf[:])
	pLo := cLo >> 8
	pHiExcl := ((cHiExcl - 1) >> 8) + 1
	var pDelBuf [8]containerSpan
	addedPages, pMergedLo, pMergedHi, pToDelete := computeSpanMerge(b.lookupPages, pLo, pHiExcl, pDelBuf[:])

	var addedBytes uint64
	if addedContainers > 0 {
		if addedContainers > maxBuilderScratchBytes/estBuilderBytesPerContainer {
			return false
		}
		addedBytes = addedContainers * estBuilderBytesPerContainer
	}
	if addedPages > 0 {
		if addedPages > maxBuilderScratchBytes/estBuilderBytesPerLookupPage {
			return false
		}
		pageBytes := addedPages * estBuilderBytesPerLookupPage
		if addedBytes > maxBuilderScratchBytes-pageBytes {
			return false
		}
		addedBytes += pageBytes
	}
	// Charge worst-case 8 KiB bitset promotion at most once per container when:
	//  - AddRange partially covers an already-existing boundary container
	//    (interior fully covered containers become single runs in goaring), or
	//  - Add inserts into an already-existing container (range->bitset promo).
	var promoToCharge [2]uint64
	promoCount := 0
	if isRange {
		if partialLo && spanContains(b.rangeContainers, cLo) && !spanContains(b.promotedContainers, cLo) {
			promoToCharge[promoCount] = cLo
			promoCount++
		}
		lastC := cHiExcl - 1
		if partialHi && (promoCount == 0 || lastC != cLo) && spanContains(b.rangeContainers, lastC) && !spanContains(b.promotedContainers, lastC) {
			promoToCharge[promoCount] = lastC
			promoCount++
		}
	} else if addedContainers == 0 && !spanContains(b.promotedContainers, cLo) {
		promoToCharge[promoCount] = cLo
		promoCount++
	}
	if promoCount > 0 {
		promoBytes := uint64(promoCount) * estBuilderBitsetPromoBytes
		if addedBytes > maxBuilderScratchBytes-promoBytes {
			return false
		}
		addedBytes += promoBytes
	}
	if addedBytes > maxBuilderScratchBytes-perCallBytes {
		return false
	}
	addedBytes += perCallBytes
	if addedBytes > maxBuilderScratchBytes-b.rangeEstBytes {
		return false
	}
	b.rangeEstBytes += addedBytes
	applySpanMerge(b.rangeContainers, addedContainers, cMergedLo, cMergedHi, cToDelete)
	applySpanMerge(b.lookupPages, addedPages, pMergedLo, pMergedHi, pToDelete)
	for i := 0; i < promoCount; i++ {
		if b.promotedContainers == nil {
			b.promotedContainers = btree.NewBTreeG(lessContainerSpan)
		}
		var prDelBuf [4]containerSpan
		pa, pml, pmh, pd := computeSpanMerge(b.promotedContainers, promoToCharge[i], promoToCharge[i]+1, prDelBuf[:])
		applySpanMerge(b.promotedContainers, pa, pml, pmh, pd)
	}
	return true
}

// Contains reports whether ord is present in s.
func (s *Set) Contains(ord uint64) bool {
	if s == nil {
		return false
	}
	switch s.kind {
	case KindEmpty:
		return false
	case KindAll:
		return ord < s.universe
	case KindSmallSorted:
		idx := sort.Search(len(s.small), func(i int) bool { return s.small[i] >= ord })
		return idx < len(s.small) && s.small[idx] == ord
	case KindRoaring32:
		return ord <= math.MaxUint32 && s.epoch0.Contains(uint32(ord))
	case KindEpochRoaring:
		hi := uint32(ord >> 32)
		idx := findEpoch(s.epochs, hi)
		if idx < 0 {
			return false
		}
		return s.epochs[idx].bm.Contains(uint32(ord))
	default:
		return false
	}
}

// ContainsU32 reports whether ord is present in s.
func (s *Set) ContainsU32(ord uint32) bool {
	if s == nil {
		return false
	}
	switch s.kind {
	case KindRoaring32:
		return s.epoch0.Contains(ord)
	case KindAll:
		return uint64(ord) < s.universe
	default:
		return s.Contains(uint64(ord))
	}
}

func findEpoch(epochs []epochBitmap, hi uint32) int {
	lo, r := 0, len(epochs)
	for lo < r {
		mid := int(uint(lo+r) >> 1)
		if epochs[mid].hi32 < hi {
			lo = mid + 1
		} else {
			r = mid
		}
	}
	if lo < len(epochs) && epochs[lo].hi32 == hi {
		return lo
	}
	return -1
}

func findEpochGE(epochs []epochBitmap, hi uint32) int {
	lo, r := 0, len(epochs)
	for lo < r {
		mid := int(uint(lo+r) >> 1)
		if epochs[mid].hi32 < hi {
			lo = mid + 1
		} else {
			r = mid
		}
	}
	return lo
}

// Min returns the smallest ordinal in s, or (0, false) if empty.
func (s *Set) Min() (uint64, bool) {
	if s == nil {
		return 0, false
	}
	switch s.kind {
	case KindEmpty:
		return 0, false
	case KindAll:
		return 0, s.universe > 0
	case KindSmallSorted:
		if len(s.small) == 0 {
			return 0, false
		}
		return s.small[0], true
	case KindRoaring32:
		v, ok := s.epoch0.Min()
		return uint64(v), ok
	case KindEpochRoaring:
		if len(s.epochs) == 0 {
			return 0, false
		}
		v, ok := s.epochs[0].bm.Min()
		if !ok {
			return 0, false
		}
		return uint64(s.epochs[0].hi32)<<32 | uint64(v), true
	default:
		return 0, false
	}
}

// Max returns the largest ordinal in s, or (0, false) if empty.
func (s *Set) Max() (uint64, bool) {
	if s == nil {
		return 0, false
	}
	switch s.kind {
	case KindEmpty:
		return 0, false
	case KindAll:
		if s.universe == 0 {
			return 0, false
		}
		return s.universe - 1, true
	case KindSmallSorted:
		if len(s.small) == 0 {
			return 0, false
		}
		return s.small[len(s.small)-1], true
	case KindRoaring32:
		v, ok := s.epoch0.Max()
		return uint64(v), ok
	case KindEpochRoaring:
		if len(s.epochs) == 0 {
			return 0, false
		}
		last := s.epochs[len(s.epochs)-1]
		v, ok := last.bm.Max()
		if !ok {
			return 0, false
		}
		return uint64(last.hi32)<<32 | uint64(v), true
	default:
		return 0, false
	}
}

// IntersectsRange reports whether s contains at least one ordinal in the
// inclusive range [lo, hiIncl].
func (s *Set) IntersectsRange(lo, hiIncl uint64) bool {
	if s == nil || lo > hiIncl {
		return false
	}
	switch s.kind {
	case KindEmpty:
		return false
	case KindAll:
		return s.universe > 0 && lo < s.universe
	case KindSmallSorted:
		idx := sort.Search(len(s.small), func(i int) bool { return s.small[i] >= lo })
		return idx < len(s.small) && s.small[idx] <= hiIncl
	case KindRoaring32:
		if lo > math.MaxUint32 {
			return false
		}
		hi32 := uint32(min(hiIncl, math.MaxUint32))
		return bitmapIntersectsRange(s.epoch0, uint32(lo), hi32)
	case KindEpochRoaring:
		loHi, loLo := uint32(lo>>32), uint32(lo)
		hiHi, hiLo := uint32(hiIncl>>32), uint32(hiIncl)
		for i := findEpochGE(s.epochs, loHi); i < len(s.epochs) && s.epochs[i].hi32 <= hiHi; i++ {
			e := s.epochs[i]
			eLo, eHi := uint32(0), uint32(math.MaxUint32)
			if e.hi32 == loHi {
				eLo = loLo
			}
			if e.hi32 == hiHi {
				eHi = hiLo
			}
			if bitmapIntersectsRange(e.bm, eLo, eHi) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func bitmapIntersectsRange(bm *goaring.Bitmap, lo, hiIncl uint32) bool {
	if bm == nil || bm.IsEmpty() || lo > hiIncl {
		return false
	}
	if lo == 0 && hiIncl == math.MaxUint32 {
		return true
	}
	cur := bm.Cursor()
	cur.Seek(lo)
	v, ok := cur.Next()
	return ok && v <= hiIncl
}

// RangeCount returns the number of ordinals in s within the inclusive range
// [lo, hiIncl].
func (s *Set) RangeCount(lo, hiIncl uint64) uint64 {
	if s == nil || lo > hiIncl {
		return 0
	}
	switch s.kind {
	case KindEmpty:
		return 0
	case KindAll:
		if s.universe == 0 || lo >= s.universe {
			return 0
		}
		end := min(hiIncl, s.universe-1)
		return (end - lo) + 1
	case KindSmallSorted:
		i := sort.Search(len(s.small), func(k int) bool { return s.small[k] >= lo })
		j := sort.Search(len(s.small)-i, func(k int) bool { return s.small[i+k] > hiIncl }) + i
		return uint64(j - i)
	case KindRoaring32:
		if lo > math.MaxUint32 {
			return 0
		}
		hi32 := uint32(min(hiIncl, math.MaxUint32))
		return bitmapRangeCount(s.epoch0, uint32(lo), hi32, s.count)
	case KindEpochRoaring:
		loHi, loLo := uint32(lo>>32), uint32(lo)
		hiHi, hiLo := uint32(hiIncl>>32), uint32(hiIncl)
		var total uint64
		for i := findEpochGE(s.epochs, loHi); i < len(s.epochs) && s.epochs[i].hi32 <= hiHi; i++ {
			e := s.epochs[i]
			if e.hi32 > loHi && e.hi32 < hiHi {
				total += e.bm.Count()
				continue
			}
			eLo, eHi := uint32(0), uint32(math.MaxUint32)
			if e.hi32 == loHi {
				eLo = loLo
			}
			if e.hi32 == hiHi {
				eHi = hiLo
			}
			total += bitmapRangeCount(e.bm, eLo, eHi, e.bm.Count())
		}
		return total
	default:
		return 0
	}
}

func bitmapRangeCount(bm *goaring.Bitmap, lo, hiIncl uint32, cachedCount uint64) uint64 {
	if bm == nil || lo > hiIncl {
		return 0
	}
	if lo == 0 && hiIncl == math.MaxUint32 {
		return cachedCount
	}
	lowRank := uint64(0)
	if lo > 0 {
		lowRank = bm.Rank(lo)
	}
	if hiIncl == math.MaxUint32 {
		return cachedCount - lowRank
	}
	return bm.Rank(hiIncl+1) - lowRank
}

// ForEach calls fn for every ordinal in s in ascending order until exhausted or
// fn returns false.
func (s *Set) ForEach(fn func(uint64) bool) {
	if s == nil || fn == nil {
		return
	}
	switch s.kind {
	case KindEmpty:
		return
	case KindAll:
		for v := uint64(0); v < s.universe; v++ {
			if !fn(v) {
				return
			}
		}
	case KindSmallSorted:
		for _, v := range s.small {
			if !fn(v) {
				return
			}
		}
	case KindRoaring32:
		for v := range s.epoch0.All() {
			if !fn(uint64(v)) {
				return
			}
		}
	case KindEpochRoaring:
		for _, e := range s.epochs {
			base := uint64(e.hi32) << 32
			for v := range e.bm.All() {
				if !fn(base | uint64(v)) {
					return
				}
			}
		}
	}
}

// ForEachInRange calls fn for every ordinal in s within the inclusive range
// [lo, hiIncl] in ascending order until exhausted or fn returns false.
func (s *Set) ForEachInRange(lo, hiIncl uint64, fn func(uint64) bool) {
	if s == nil || fn == nil || lo > hiIncl {
		return
	}
	it := s.Iterator()
	v, ok := it.Advance(lo)
	for ok && v <= hiIncl {
		if !fn(v) {
			return
		}
		v, ok = it.Next()
	}
}

// Iterator iterates over a Set's ordinals in strictly ascending order and
// supports container-skipping Advance for Block-Max WAND and HNSW pre-filters.
// The Set must not be mutated while an Iterator is active.
type Iterator struct {
	set       *Set
	smallIdx  int
	allCur    uint64
	allDone   bool
	epochIdx  int
	epochBase uint64
	cur       goaring.Cursor
	curValid  bool
}

// Iterator returns an ascending iterator positioned before the first ordinal.
func (s *Set) Iterator() Iterator {
	if s == nil || s.kind == KindEmpty {
		return Iterator{}
	}
	it := Iterator{set: s}
	switch s.kind {
	case KindAll:
		it.allDone = s.universe == 0
	case KindRoaring32:
		if s.epoch0 != nil && !s.epoch0.IsEmpty() {
			it.cur = s.epoch0.Cursor()
			it.curValid = true
		}
	case KindEpochRoaring:
		if len(s.epochs) > 0 && s.epochs[0].bm != nil {
			it.epochBase = uint64(s.epochs[0].hi32) << 32
			it.cur = s.epochs[0].bm.Cursor()
			it.curValid = true
		}
	}
	return it
}

// Next returns the next ordinal and advances the iterator, or (0, false) when
// exhausted.
func (it *Iterator) Next() (uint64, bool) {
	s := it.set
	if s == nil {
		return 0, false
	}
	switch s.kind {
	case KindAll:
		if it.allDone || it.allCur >= s.universe {
			it.allDone = true
			return 0, false
		}
		v := it.allCur
		if v == math.MaxUint64 {
			it.allDone = true
		} else {
			it.allCur = v + 1
		}
		return v, true
	case KindSmallSorted:
		if it.smallIdx >= len(s.small) {
			return 0, false
		}
		v := s.small[it.smallIdx]
		it.smallIdx++
		return v, true
	case KindRoaring32:
		if !it.curValid {
			return 0, false
		}
		v, ok := it.cur.Next()
		if !ok {
			it.curValid = false
			return 0, false
		}
		return uint64(v), true
	case KindEpochRoaring:
		for it.epochIdx < len(s.epochs) {
			if !it.curValid {
				e := s.epochs[it.epochIdx]
				it.epochBase = uint64(e.hi32) << 32
				it.cur = e.bm.Cursor()
				it.curValid = true
			}
			if v, ok := it.cur.Next(); ok {
				return it.epochBase | uint64(v), true
			}
			it.epochIdx++
			it.curValid = false
		}
		return 0, false
	default:
		return 0, false
	}
}

// Advance skips forward to the first ordinal >= target, returns it, and
// advances the iterator past it. It returns (0, false) if no ordinal >= target
// remains.
func (it *Iterator) Advance(target uint64) (uint64, bool) {
	s := it.set
	if s == nil {
		return 0, false
	}
	switch s.kind {
	case KindAll:
		if it.allDone {
			return 0, false
		}
		if target > it.allCur {
			it.allCur = target
		}
		if it.allCur >= s.universe {
			it.allDone = true
			return 0, false
		}
		v := it.allCur
		if v == math.MaxUint64 {
			it.allDone = true
		} else {
			it.allCur = v + 1
		}
		return v, true
	case KindSmallSorted:
		rem := s.small[it.smallIdx:]
		if len(rem) == 0 {
			return 0, false
		}
		if rem[0] >= target {
			it.smallIdx++
			return rem[0], true
		}
		idx := sort.Search(len(rem), func(i int) bool { return rem[i] >= target })
		it.smallIdx += idx
		if it.smallIdx >= len(s.small) {
			return 0, false
		}
		v := s.small[it.smallIdx]
		it.smallIdx++
		return v, true
	case KindRoaring32:
		if !it.curValid {
			return 0, false
		}
		if target > math.MaxUint32 {
			it.curValid = false
			return 0, false
		}
		it.cur.Seek(uint32(target))
		v, ok := it.cur.Next()
		if !ok {
			it.curValid = false
			return 0, false
		}
		return uint64(v), true
	case KindEpochRoaring:
		if it.epochIdx >= len(s.epochs) {
			return 0, false
		}
		targetHi := uint32(target >> 32)
		targetLo := uint32(target)
		if s.epochs[it.epochIdx].hi32 < targetHi {
			off := findEpochGE(s.epochs[it.epochIdx:], targetHi)
			it.epochIdx += off
			it.curValid = false
		}
		for it.epochIdx < len(s.epochs) {
			e := s.epochs[it.epochIdx]
			if !it.curValid {
				it.epochBase = uint64(e.hi32) << 32
				it.cur = e.bm.Cursor()
				it.curValid = true
			}
			if e.hi32 == targetHi {
				it.cur.Seek(targetLo)
			}
			if v, ok := it.cur.Next(); ok {
				return it.epochBase | uint64(v), true
			}
			it.epochIdx++
			it.curValid = false
		}
		return 0, false
	default:
		return 0, false
	}
}

// cloneBitmapDirect clones src into dstBM without calling (*goaring.Bitmap).Clone()
// or touching goaring's global scratch pool (Guardrail 2).
func cloneBitmapDirect(dstBM, srcBM *goaring.Bitmap) *goaring.Bitmap {
	if dstBM == nil || dstBM == srcBM {
		dstBM = acquireBitmap()
	}
	goaring.Or(dstBM, srcBM, &emptyBitmap)
	if err := checkBitmapMemLimit(dstBM); err != nil {
		releaseBitmap(dstBM)
		panic(err)
	}
	return dstBM
}

// Clone returns an independent copy of s sharing no backing memory with s.
// It bypasses (*goaring.Bitmap).Clone() completely (Guardrail 2).
func (s *Set) Clone() *Set {
	if s.IsEmpty() {
		return Empty()
	}
	dst := AcquireSet()
	return cloneInto(dst, s)
}

func cloneInto(dst, src *Set) *Set {
	if dst == nil {
		dst = AcquireSet()
	}
	if src.IsEmpty() {
		return dst.setEmpty()
	}
	if dst == src {
		return dst
	}
	switch src.kind {
	case KindAll:
		return dst.setAll(src.universe)
	case KindSmallSorted:
		return dst.setSmallCopy(src.small)
	case KindRoaring32:
		bm := dst.epoch0
		if bm == nil || bm == src.epoch0 {
			bm = acquireBitmap()
		}
		bm = cloneBitmapDirect(bm, src.epoch0)
		return dst.setRoaring32Take(bm, src.count)
	case KindEpochRoaring:
		epochs := make([]epochBitmap, 0, len(src.epochs))
		var totalBytes uint64
		for _, e := range src.epochs {
			bm := cloneBitmapDirect(nil, e.bm)
			nextTotal, err := checkEpochMemAccum(totalBytes, bm)
			if err != nil {
				// Retry into a fresh Bitmap so oversized pooled capacity cannot
				// fail cloning an in-budget source set.
				releaseBitmap(bm)
				bm = new(goaring.Bitmap)
				goaring.Or(bm, e.bm, &emptyBitmap)
				nextTotal, err = checkEpochMemAccum(totalBytes, bm)
				if err != nil {
					releaseBitmap(bm)
					releaseEpochs(epochs)
					panic(err)
				}
			}
			totalBytes = nextTotal
			epochs = append(epochs, epochBitmap{hi32: e.hi32, bm: bm})
		}
		return dst.setEpochsTake(epochs, src.count)
	default:
		return dst.setEmpty()
	}
}

// And writes the intersection of a and b into dst (allocating a new Set if
// dst == nil) and returns dst. Aliasing dst == a or dst == b is supported
// safely while still calling goaring.And with strictly non-aliasing buffers
// (Guardrail 2).
func And(dst, a, b *Set) *Set {
	if dst == nil {
		dst = AcquireSet()
	}
	if a.IsEmpty() || b.IsEmpty() {
		return dst.setEmpty()
	}
	// Fast path: Roaring32 ∩ Roaring32.
	if a.kind == KindRoaring32 && b.kind == KindRoaring32 {
		// Always compute into a fresh pooled bitmap so a memory-limit panic
		// never leaves dst.epoch0 mutated with a stale Count.
		target := acquireBitmap()
		goaring.And(target, a.epoch0, b.epoch0)
		if err := checkBitmapMemLimit(target); err != nil {
			releaseBitmap(target)
			panic(err)
		}
		if target.IsEmpty() {
			releaseBitmap(target)
			return dst.setEmpty()
		}
		card := bitmapCount(target)
		return dst.setRoaring32Take(target, card)
	}

	if a.kind == KindAll {
		return andAllWith(dst, a.universe, b)
	}
	if b.kind == KindAll {
		return andAllWith(dst, b.universe, a)
	}
	if a.kind == KindSmallSorted {
		return andSmallWith(dst, a.small, b)
	}
	if b.kind == KindSmallSorted {
		return andSmallWith(dst, b.small, a)
	}

	// At least one operand is KindEpochRoaring and the other is Roaring32 or EpochRoaring.
	return andEpochs(dst, a, b)
}

func andAllWith(dst *Set, limit uint64, b *Set) *Set {
	if limit == 0 || b.IsEmpty() {
		return dst.setEmpty()
	}
	if b.kind == KindAll {
		return dst.setAll(min(limit, b.universe))
	}
	if minB, ok := b.Min(); !ok || minB >= limit {
		return dst.setEmpty()
	}
	if maxB, ok := b.Max(); ok && maxB < limit {
		return cloneInto(dst, b)
	}
	if b.kind == KindSmallSorted {
		var buf [maxSmallSorted]uint64
		n := 0
		for _, v := range b.small {
			if v >= limit {
				break
			}
			buf[n] = v
			n++
		}
		return dst.setSmallCopy(buf[:n])
	}
	maxHi := uint32((limit - 1) >> 32)
	maxLoExcl := uint64(uint32(limit-1)) + 1
	if b.kind == KindRoaring32 {
		target, err := clipBitmapRange(b.epoch0, 0, maxLoExcl)
		if err != nil {
			panic(err)
		}
		if target == nil {
			return dst.setEmpty()
		}
		return dst.setRoaring32Take(target, target.Count())
	}

	// KindEpochRoaring: keep full epochs < maxHi, clip epoch == maxHi.
	var epochs []epochBitmap
	var total uint64
	var totalBytes uint64
	var pooledOversize bool
	for _, e := range b.epochs {
		if e.hi32 > maxHi {
			break
		}
		if e.hi32 < maxHi || (e.hi32 == maxHi && maxLoExcl == uint64(1)<<32) {
			bm := cloneBitmapDirect(nil, e.bm)
			nextTotal, err := checkEpochMemAccum(totalBytes, bm)
			if err != nil {
				releaseBitmap(bm)
				pooledOversize = true
				break
			}
			totalBytes = nextTotal
			total += bm.Count()
			epochs = append(epochs, epochBitmap{hi32: e.hi32, bm: bm})
			continue
		}
		bm, err := clipBitmapRange(e.bm, 0, maxLoExcl)
		if err != nil {
			releaseEpochs(epochs)
			panic(err)
		}
		if bm == nil {
			continue
		}
		nextTotal, err := checkEpochMemAccum(totalBytes, bm)
		if err != nil {
			releaseBitmap(bm)
			pooledOversize = true
			break
		}
		totalBytes = nextTotal
		total += bm.Count()
		epochs = append(epochs, epochBitmap{hi32: e.hi32, bm: bm})
	}
	if pooledOversize {
		releaseEpochs(epochs)
		epochs = epochs[:0]
		total = 0
		totalBytes = 0
		for _, e := range b.epochs {
			if e.hi32 > maxHi {
				break
			}
			var bm *goaring.Bitmap
			if e.hi32 < maxHi || (e.hi32 == maxHi && maxLoExcl == uint64(1)<<32) {
				bm = new(goaring.Bitmap)
				goaring.Or(bm, e.bm, &emptyBitmap)
			} else {
				var err error
				bm, err = clipBitmapRange(e.bm, 0, maxLoExcl)
				if err != nil {
					releaseEpochs(epochs)
					panic(err)
				}
				if bm == nil {
					continue
				}
			}
			nextTotal, err := checkEpochMemAccum(totalBytes, bm)
			if err != nil {
				releaseBitmap(bm)
				releaseEpochs(epochs)
				panic(err)
			}
			totalBytes = nextTotal
			total += bm.Count()
			epochs = append(epochs, epochBitmap{hi32: e.hi32, bm: bm})
		}
	}
	return dst.setEpochsTake(epochs, total)
}

// clipBitmapRange returns a newly pooled bitmap containing all values v in src
// with lo <= v < hiExcl. It uses src.Ranges() for lo==0 (or when a dense suffix
// run is detected) so compressed runs are never expanded element-by-element,
// and seeks via goaring.Cursor when lo>0 so tiny suffixes never scan discarded
// prefix runs. Returns (nil, nil) if empty.
func clipBitmapRange(src *goaring.Bitmap, lo, hiExcl uint64) (*goaring.Bitmap, error) {
	if src == nil || src.IsEmpty() || lo >= hiExcl || lo > math.MaxUint32 {
		return nil, nil
	}
	b := acquireBuilder()
	var added uint64
	var estBytes uint64
	var lastContainer uint64 = math.MaxUint64
	var firstErr error
	addRange := func(rLo, rHi uint64) bool {
		if rLo >= rHi {
			return true
		}
		cStart := rLo >> 16
		cEnd := (rHi - 1) >> 16
		if cStart == lastContainer {
			cStart++
		}
		if cStart <= cEnd {
			containers := cEnd - cStart + 1
			if containers > maxTotalMaterializedBytes/estBuilderBytesPerContainer || containers*estBuilderBytesPerContainer > maxTotalMaterializedBytes-estBytes {
				firstErr = ErrOrdinalSetMemoryLimit
				return false
			}
			estBytes += containers * estBuilderBytesPerContainer
			lastContainer = cEnd
		}
		b.AddRange(rLo, rHi)
		added += rHi - rLo
		return true
	}
	clipViaRanges := func(startLo uint64) {
		for rLo, rHi := range src.Ranges() {
			if rHi <= startLo {
				continue
			}
			if rLo >= hiExcl {
				break
			}
			if rLo < startLo {
				rLo = startLo
			}
			if rHi > hiExcl {
				rHi = hiExcl
			}
			if !addRange(rLo, rHi) {
				break
			}
		}
	}

	if lo == 0 {
		clipViaRanges(0)
	} else {
		cur := src.Cursor()
		cur.Seek(uint32(lo))
		var buf [256]uint32
		n := cur.Fill(buf[:])
		if n == 0 {
			releaseBuilder(b, 0, 0, false)
			return nil, nil
		}
		if n == len(buf) {
			// Check whether the suffix actually extends beyond the 256-value
			// probe before doing a compressed range intersection. This avoids
			// rescanning discarded prefixes for exact-256 suffixes and avoids
			// expanding billions of ordinals for large suffixes.
			var runLo, runHi uint64
			for i := 0; i < n; i++ {
				v := uint64(buf[i])
				if v >= hiExcl {
					break
				}
				if runHi == 0 {
					runLo, runHi = v, v+1
				} else if v == runHi {
					runHi++
				} else {
					if !addRange(runLo, runHi) {
						runLo, runHi = 0, 0
						break
					}
					runLo, runHi = v, v+1
				}
			}
			if firstErr == nil && runLo < runHi {
				_ = addRange(runLo, runHi)
			}
			if firstErr == nil && uint64(buf[n-1]) < hiExcl-1 {
				if nextV, more := cur.Next(); more && uint64(nextV) < hiExcl {
					maskHi := hiExcl
					if maxV, ok := src.Max(); ok && uint64(maxV)+1 < maskHi {
						maskHi = uint64(maxV) + 1
					}
					if uint64(nextV) < maskHi {
						mb := acquireBuilder()
						mb.AddRange(uint64(nextV), maskHi)
						mask := acquireBitmap()
						mb.Bitmap(mask)
						tail := acquireBitmap()
						goaring.And(tail, src, mask)
						releaseBitmap(mask)
						releaseBuilder(mb, 0, 0, false)
						if tail.MemSize() < 0 || uint64(tail.MemSize()) > maxTotalMaterializedBytes {
							firstErr = ErrOrdinalSetMemoryLimit
						} else {
							for rLo, rHi := range tail.Ranges() {
								if !addRange(rLo, rHi) {
									break
								}
							}
						}
						releaseBitmap(tail)
					}
				}
			}
		} else {
			var runLo, runHi uint64
			for i := 0; i < n; i++ {
				v := uint64(buf[i])
				if v >= hiExcl {
					break
				}
				if runHi == 0 {
					runLo, runHi = v, v+1
				} else if v == runHi {
					runHi++
				} else {
					if !addRange(runLo, runHi) {
						runLo, runHi = 0, 0
						break
					}
					runLo, runHi = v, v+1
				}
			}
			if firstErr == nil && runLo < runHi {
				_ = addRange(runLo, runHi)
			}
		}
	}
	if firstErr != nil {
		releaseBuilder(b, 0, added, true)
		return nil, firstErr
	}
	if added == 0 {
		releaseBuilder(b, 0, 0, false)
		return nil, nil
	}
	bm := acquireBitmap()
	b.Bitmap(bm)
	memBytes := bm.MemSize()
	if memBytes < 0 || uint64(memBytes) > maxTotalMaterializedBytes {
		releaseBuilder(b, memBytes, added, true)
		releaseBitmap(bm)
		return nil, ErrOrdinalSetMemoryLimit
	}
	releaseBuilder(b, memBytes, added, false)
	if bm.IsEmpty() {
		releaseBitmap(bm)
		return nil, nil
	}
	return bm, nil
}

func andSmallWith(dst *Set, small []uint64, b *Set) *Set {
	var buf [maxSmallSorted]uint64
	n := 0
	for _, v := range small {
		if b.Contains(v) {
			buf[n] = v
			n++
		}
	}
	return dst.setSmallCopy(buf[:n])
}

func andEpochs(dst, a, b *Set) *Set {
	var epochs []epochBitmap
	var total uint64
	var totalBytes uint64
	visitEpochs(a, b, func(hi uint32, bmA, bmB *goaring.Bitmap) {
		if bmA == nil || bmB == nil {
			return
		}
		bm := acquireBitmap()
		goaring.And(bm, bmA, bmB)
		if err := checkBitmapMemLimit(bm); err != nil {
			releaseBitmap(bm)
			releaseEpochs(epochs)
			panic(err)
		}
		if bm.IsEmpty() {
			releaseBitmap(bm)
			return
		}
		var err error
		if totalBytes, err = checkEpochMemAccum(totalBytes, bm); err != nil {
			releaseBitmap(bm)
			releaseEpochs(epochs)
			panic(err)
		}
		total += bm.Count()
		epochs = append(epochs, epochBitmap{hi32: hi, bm: bm})
	})
	return dst.setEpochsTake(epochs, total)
}

// Or writes the union of a and b into dst (allocating a new Set if dst == nil)
// and returns dst.
func Or(dst, a, b *Set) *Set {
	if dst == nil {
		dst = AcquireSet()
	}
	if a.IsEmpty() {
		return cloneInto(dst, b)
	}
	if b.IsEmpty() {
		return cloneInto(dst, a)
	}
	// Fast path: Roaring32 ∪ Roaring32.
	if a.kind == KindRoaring32 && b.kind == KindRoaring32 {
		if err := check32BitUnionBudget(is32BitPlatform, a.epoch0, b.epoch0); err != nil {
			panic(err)
		}
		// Always compute into a fresh pooled bitmap so a post-check memory-limit
		// panic can never leave dst.epoch0 mutated with stale Count on any host.
		target := acquireBitmap()
		goaring.Or(target, a.epoch0, b.epoch0)
		if err := checkBitmapMemLimit(target); err != nil {
			releaseBitmap(target)
			panic(err)
		}
		return dst.setRoaring32Take(target, target.Count())
	}

	if a.kind == KindAll {
		return orAllWith(dst, a.universe, b)
	}
	if b.kind == KindAll {
		return orAllWith(dst, b.universe, a)
	}
	if a.kind == KindSmallSorted && b.kind == KindSmallSorted {
		return orSmallSmall(dst, a.small, b.small)
	}
	if a.kind == KindSmallSorted {
		return orSetWithSmall(dst, b, a.small)
	}
	if b.kind == KindSmallSorted {
		return orSetWithSmall(dst, a, b.small)
	}
	return orEpochs(dst, a, b)
}

func orAllWith(dst *Set, limit uint64, b *Set) *Set {
	if b.kind == KindAll {
		return dst.setAll(max(limit, b.universe))
	}
	maxB, ok := b.Max()
	if !ok || maxB < limit {
		return dst.setAll(limit)
	}
	if maxB < math.MaxUint64 && b.RangeCount(limit, maxB) == maxB-limit+1 {
		return dst.setAll(maxB + 1)
	}
	if limit > uint64(maxEpochsDefault)<<32 {
		panic(ErrNonMonotonicHighEntropyOrdinals)
	}
	mat, err := materializeAll(limit)
	if err != nil {
		panic(err)
	}
	defer ReleaseSet(mat)
	return Or(dst, mat, b)
}

func materializeAll(limit uint64) (*Set, error) {
	if limit == 0 {
		return Empty(), nil
	}
	endIncl := limit - 1
	endHi := uint32(endIncl >> 32)
	if uint64(endHi)+1 > maxEpochsDefault {
		return nil, ErrNonMonotonicHighEntropyOrdinals
	}
	if estimateRangeTotalBytes(0, limit) > maxTotalMaterializedBytes {
		return nil, ErrOrdinalSetMemoryLimit
	}
	if endHi == 0 {
		bm, err := buildRangeBitmap(0, limit)
		if err != nil {
			return nil, err
		}
		s := AcquireSet()
		s.setRoaring32Take(bm, limit)
		return s, nil
	}
	epochs := make([]epochBitmap, 0, int(endHi)+1)
	var totalBytes uint64
	for hi := uint32(0); ; hi++ {
		eHi := uint64(math.MaxUint32) + 1
		if hi == endHi {
			eHi = uint64(uint32(endIncl)) + 1
		}
		bm, err := buildRangeBitmap(0, eHi)
		if err != nil {
			releaseEpochs(epochs)
			return nil, err
		}
		if ms := bm.MemSize(); ms > 0 {
			if uint64(ms) > maxTotalMaterializedBytes-totalBytes {
				releaseBitmap(bm)
				releaseEpochs(epochs)
				return nil, ErrOrdinalSetMemoryLimit
			}
			totalBytes += uint64(ms)
		}
		epochs = append(epochs, epochBitmap{hi32: hi, bm: bm})
		if hi == endHi {
			break
		}
	}
	s := AcquireSet()
	s.setEpochsTake(epochs, limit)
	return s, nil
}

func orSmallSmall(dst *Set, a, b []uint64) *Set {
	var buf [2 * maxSmallSorted]uint64
	i, j, n := 0, 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] < b[j]:
			buf[n] = a[i]
			i++
		case a[i] > b[j]:
			buf[n] = b[j]
			j++
		default:
			buf[n] = a[i]
			i++
			j++
		}
		n++
	}
	for i < len(a) {
		buf[n] = a[i]
		i++
		n++
	}
	for j < len(b) {
		buf[n] = b[j]
		j++
		n++
	}
	if n <= maxSmallSorted {
		return dst.setSmallCopy(buf[:n])
	}
	built, err := FromSorted(buf[:n])
	if err != nil {
		panic(err)
	}
	defer ReleaseSet(built)
	return moveSet(dst, built)
}

func orSetWithSmall(dst, base *Set, small []uint64) *Set {
	// Build small bitmap(s) directly so we avoid recursing back into orSetWithSmall.
	var epochs []epochBitmap
	var total uint64
	var totalBytes uint64
	smallByEpoch := buildEpochMapFromSorted(small)
	defer releaseEpochs(smallByEpoch)
	tmpSmall := &Set{kind: KindEpochRoaring, epochs: smallByEpoch}
	visitEpochs(base, tmpSmall, func(hi uint32, bmA, bmB *goaring.Bitmap) {
		if len(epochs)+1 > maxEpochsDefault {
			releaseEpochs(epochs)
			panic(ErrNonMonotonicHighEntropyOrdinals)
		}
		var bm *goaring.Bitmap
		switch {
		case bmA != nil && bmB != nil:
			if err := check32BitUnionBudget(is32BitPlatform, bmA, bmB); err != nil {
				releaseEpochs(epochs)
				panic(err)
			}
			bm = acquireBitmap()
			goaring.Or(bm, bmA, bmB)
			if err := checkBitmapMemLimit(bm); err != nil {
				releaseBitmap(bm)
				releaseEpochs(epochs)
				panic(err)
			}
		case bmA != nil:
			bm = cloneBitmapDirect(nil, bmA)
		default:
			bm = cloneBitmapDirect(nil, bmB)
		}
		var err error
		if totalBytes, err = checkEpochMemAccum(totalBytes, bm); err != nil {
			releaseBitmap(bm)
			releaseEpochs(epochs)
			panic(err)
		}
		total += bm.Count()
		epochs = append(epochs, epochBitmap{hi32: hi, bm: bm})
	})
	return dst.setEpochsTake(epochs, total)
}

func buildEpochMapFromSorted(vals []uint64) []epochBitmap {
	if len(vals) == 0 {
		return nil
	}
	var out []epochBitmap
	var totalBytes uint64
	i := 0
	for i < len(vals) {
		hi := uint32(vals[i] >> 32)
		b := acquireBuilder()
		for i < len(vals) && uint32(vals[i]>>32) == hi {
			b.Add(uint32(vals[i]))
			i++
		}
		bm := acquireBitmap()
		b.Bitmap(bm)
		memSize := bm.MemSize()
		releaseBuilder(b, memSize, uint64(len(vals)), false)
		var err error
		if totalBytes, err = checkEpochMemAccum(totalBytes, bm); err != nil {
			releaseBitmap(bm)
			releaseEpochs(out)
			panic(err)
		}
		out = append(out, epochBitmap{hi32: hi, bm: bm})
	}
	return out
}

func orEpochs(dst, a, b *Set) *Set {
	var epochs []epochBitmap
	var total uint64
	var totalBytes uint64
	visitEpochs(a, b, func(hi uint32, bmA, bmB *goaring.Bitmap) {
		if len(epochs)+1 > maxEpochsDefault {
			releaseEpochs(epochs)
			panic(ErrNonMonotonicHighEntropyOrdinals)
		}
		var bm *goaring.Bitmap
		switch {
		case bmA != nil && bmB != nil:
			if err := check32BitUnionBudget(is32BitPlatform, bmA, bmB); err != nil {
				releaseEpochs(epochs)
				panic(err)
			}
			bm = acquireBitmap()
			goaring.Or(bm, bmA, bmB)
			if err := checkBitmapMemLimit(bm); err != nil {
				releaseBitmap(bm)
				releaseEpochs(epochs)
				panic(err)
			}
		case bmA != nil:
			bm = cloneBitmapDirect(nil, bmA)
		default:
			bm = cloneBitmapDirect(nil, bmB)
		}
		var err error
		if totalBytes, err = checkEpochMemAccum(totalBytes, bm); err != nil {
			releaseBitmap(bm)
			releaseEpochs(epochs)
			panic(err)
		}
		total += bm.Count()
		epochs = append(epochs, epochBitmap{hi32: hi, bm: bm})
	})
	return dst.setEpochsTake(epochs, total)
}

// AndNot writes the set difference a \ b into dst (allocating a new Set if
// dst == nil) and returns dst.
func AndNot(dst, a, b *Set) *Set {
	if dst == nil {
		dst = AcquireSet()
	}
	if a.IsEmpty() {
		return dst.setEmpty()
	}
	if b.IsEmpty() {
		return cloneInto(dst, a)
	}
	// Fast path: Roaring32 \ Roaring32.
	if a.kind == KindRoaring32 && b.kind == KindRoaring32 {
		// Always compute into a fresh pooled bitmap so a memory-limit panic
		// never leaves dst.epoch0 mutated with a stale Count.
		target := acquireBitmap()
		goaring.AndNot(target, a.epoch0, b.epoch0)
		if err := checkBitmapMemLimit(target); err != nil {
			releaseBitmap(target)
			panic(err)
		}
		if target.IsEmpty() {
			releaseBitmap(target)
			return dst.setEmpty()
		}
		return dst.setRoaring32Take(target, target.Count())
	}

	if b.kind == KindAll {
		return andNotByAll(dst, a, b.universe)
	}
	if a.kind == KindAll {
		minB, ok := b.Min()
		if !ok || minB >= a.universe {
			return dst.setAll(a.universe)
		}
		if b.RangeCount(minB, a.universe-1) == a.universe-minB {
			return dst.setAll(minB)
		}
		if minB == 0 {
			if end, okPref := contiguousPrefixEnd(b, 0, a.universe-1); okPref && end < a.universe && b.RangeCount(end, a.universe-1) == 0 {
				res, err := FromRange(end, a.universe)
				if err != nil {
					panic(err)
				}
				defer ReleaseSet(res)
				return moveSet(dst, res)
			}
		}
		mat, err := materializeAll(a.universe)
		if err != nil {
			panic(err)
		}
		defer ReleaseSet(mat)
		return AndNot(dst, mat, b)
	}
	if a.kind == KindSmallSorted {
		var buf [maxSmallSorted]uint64
		n := 0
		for _, v := range a.small {
			if !b.Contains(v) {
				buf[n] = v
				n++
			}
		}
		return dst.setSmallCopy(buf[:n])
	}
	if b.kind == KindSmallSorted {
		smallByEpoch := buildEpochMapFromSorted(b.small)
		defer releaseEpochs(smallByEpoch)
		tmpSmall := &Set{kind: KindEpochRoaring, epochs: smallByEpoch}
		return andNotEpochs(dst, a, tmpSmall)
	}
	return andNotEpochs(dst, a, b)
}

func andNotByAll(dst, a *Set, limit uint64) *Set {
	if limit == 0 {
		return cloneInto(dst, a)
	}
	if a.kind == KindAll {
		if a.universe <= limit {
			return dst.setEmpty()
		}
		res, err := FromRange(limit, a.universe)
		if err != nil {
			panic(err)
		}
		defer ReleaseSet(res)
		return moveSet(dst, res)
	}
	if maxA, ok := a.Max(); !ok || maxA < limit {
		return dst.setEmpty()
	}
	if minA, ok := a.Min(); ok && minA >= limit {
		return cloneInto(dst, a)
	}
	if a.kind == KindSmallSorted {
		var buf [maxSmallSorted]uint64
		n := 0
		for _, v := range a.small {
			if v >= limit {
				buf[n] = v
				n++
			}
		}
		return dst.setSmallCopy(buf[:n])
	}
	maxHi := uint32((limit - 1) >> 32)
	maxLoExcl := uint64(uint32(limit-1)) + 1
	if a.kind == KindRoaring32 {
		target, err := clipBitmapRange(a.epoch0, maxLoExcl, uint64(1)<<32)
		if err != nil {
			panic(err)
		}
		if target == nil {
			return dst.setEmpty()
		}
		return dst.setRoaring32Take(target, target.Count())
	}

	var epochs []epochBitmap
	var total uint64
	var totalBytes uint64
	var pooledOversize bool
	for _, e := range a.epochs {
		if e.hi32 < maxHi || (e.hi32 == maxHi && maxLoExcl == uint64(1)<<32) {
			continue
		}
		if e.hi32 > maxHi {
			bm := cloneBitmapDirect(nil, e.bm)
			nextTotal, err := checkEpochMemAccum(totalBytes, bm)
			if err != nil {
				releaseBitmap(bm)
				pooledOversize = true
				break
			}
			totalBytes = nextTotal
			total += bm.Count()
			epochs = append(epochs, epochBitmap{hi32: e.hi32, bm: bm})
			continue
		}
		bm, err := clipBitmapRange(e.bm, maxLoExcl, uint64(1)<<32)
		if err != nil {
			releaseEpochs(epochs)
			panic(err)
		}
		if bm == nil {
			continue
		}
		nextTotal, err := checkEpochMemAccum(totalBytes, bm)
		if err != nil {
			releaseBitmap(bm)
			pooledOversize = true
			break
		}
		totalBytes = nextTotal
		total += bm.Count()
		epochs = append(epochs, epochBitmap{hi32: e.hi32, bm: bm})
	}
	if pooledOversize {
		releaseEpochs(epochs)
		epochs = epochs[:0]
		total = 0
		totalBytes = 0
		for _, e := range a.epochs {
			if e.hi32 < maxHi || (e.hi32 == maxHi && maxLoExcl == uint64(1)<<32) {
				continue
			}
			var bm *goaring.Bitmap
			if e.hi32 > maxHi {
				bm = new(goaring.Bitmap)
				goaring.Or(bm, e.bm, &emptyBitmap)
			} else {
				var err error
				bm, err = clipBitmapRange(e.bm, maxLoExcl, uint64(1)<<32)
				if err != nil {
					releaseEpochs(epochs)
					panic(err)
				}
				if bm == nil {
					continue
				}
			}
			nextTotal, err := checkEpochMemAccum(totalBytes, bm)
			if err != nil {
				releaseBitmap(bm)
				releaseEpochs(epochs)
				panic(err)
			}
			totalBytes = nextTotal
			total += bm.Count()
			epochs = append(epochs, epochBitmap{hi32: e.hi32, bm: bm})
		}
	}
	return dst.setEpochsTake(epochs, total)
}

func andNotEpochs(dst, a, b *Set) *Set {
	var epochs []epochBitmap
	var total uint64
	var totalBytes uint64
	visitEpochs(a, b, func(hi uint32, bmA, bmB *goaring.Bitmap) {
		if bmA == nil {
			return
		}
		var bm *goaring.Bitmap
		if bmB == nil {
			bm = cloneBitmapDirect(nil, bmA)
		} else {
			bm = acquireBitmap()
			goaring.AndNot(bm, bmA, bmB)
			if err := checkBitmapMemLimit(bm); err != nil {
				releaseBitmap(bm)
				releaseEpochs(epochs)
				panic(err)
			}
			if bm.IsEmpty() {
				releaseBitmap(bm)
				return
			}
		}
		var err error
		if totalBytes, err = checkEpochMemAccum(totalBytes, bm); err != nil {
			releaseBitmap(bm)
			releaseEpochs(epochs)
			panic(err)
		}
		total += bm.Count()
		epochs = append(epochs, epochBitmap{hi32: hi, bm: bm})
	})
	return dst.setEpochsTake(epochs, total)
}

// contiguousPrefixEnd returns (end, true) when s contains start and covers
// the maximal contiguous half-open run [start, end) within [start, maxS],
// avoiding overflow past math.MaxUint64 while still skipping dense runs that
// precede an isolated MaxUint64 outlier.
func contiguousPrefixEnd(s *Set, start, maxS uint64) (uint64, bool) {
	if !s.Contains(start) {
		return start, false
	}
	if maxS == math.MaxUint64 {
		if start > 0 && s.RangeCount(start, math.MaxUint64) == math.MaxUint64-start+1 {
			return start, false
		}
		if start == 0 {
			// Full uint64 universe is unrepresentable when both 0 and MaxUint64
			// belong to a contiguous run; only stop if no gap exists.
			if s.RangeCount(0, math.MaxUint64-1) == math.MaxUint64 && s.Contains(math.MaxUint64) {
				return start, false
			}
		}
		maxS = math.MaxUint64 - 1
	}
	if s.RangeCount(start, maxS) == maxS-start+1 {
		return maxS + 1, true
	}
	// Binary search for the largest hi in [start, maxS-1] with full coverage.
	lo, hi := start, maxS-1
	for lo < hi {
		mid := lo + (hi-lo+1)/2
		if s.RangeCount(start, mid) == mid-start+1 {
			lo = mid
		} else {
			hi = mid - 1
		}
	}
	return lo + 1, true
}

// OrAll writes the union of all sets into dst (allocating a new Set if
// dst == nil) and returns dst. Multi-set unions ping-pong between two distinct
// ordinalset-pooled accumulators, bypassing goaring's global scratch pool
// (Guardrail 2).
func OrAll(dst *Set, sets ...*Set) *Set {
	if dst == nil {
		dst = AcquireSet()
	}
	// Fast path: collect non-empty, pointer-deduplicated operands without mutating input slice.
	var nonEmptyBuf [16]*Set
	nonEmpty := nonEmptyBuf[:0]
	var seenSet map[*Set]struct{}
	for _, s := range sets {
		if s.IsEmpty() {
			continue
		}
		dup := false
		if seenSet != nil {
			if _, ok := seenSet[s]; ok {
				dup = true
			}
		} else {
			for _, prev := range nonEmpty {
				if prev == s {
					dup = true
					break
				}
			}
		}
		if dup {
			continue
		}
		if seenSet == nil && len(nonEmpty) == 16 {
			seenSet = make(map[*Set]struct{}, len(sets))
			for _, prev := range nonEmpty {
				seenSet[prev] = struct{}{}
			}
		}
		if seenSet != nil {
			seenSet[s] = struct{}{}
		}
		nonEmpty = append(nonEmpty, s)
	}
	switch len(nonEmpty) {
	case 0:
		return dst.setEmpty()
	case 1:
		return cloneInto(dst, nonEmpty[0])
	case 2:
		return Or(dst, nonEmpty[0], nonEmpty[1])
	}

	// Check for a covering (or collectively contiguously extended) All operand
	// before folding so operand order never triggers unnecessary materialization
	// or epoch-cap panics. Supports interleaved tails across multiple operands.
	var maxAll uint64
	hasAll := false
	for _, s := range nonEmpty {
		if s.kind == KindAll && (!hasAll || s.universe > maxAll) {
			maxAll = s.universe
			hasAll = true
		}
	}
	if hasAll {
		// Exact, order-independent run-level min-heap over non-All tails
		// reaching at or above maxAll. Uses goaring.Bitmap.Ranges() via
		// iter.Pull2 so dense runs extend in O(runs log K) with zero
		// per-ordinal iteration and zero Rank() prefix rescans.
		type tailEntry struct {
			lo, hi       uint64 // inclusive [lo, hi]
			s            *Set
			smallI       int
			epI          int
			pull         func() (uint64, uint64, bool)
			stop         func()
			clipped      *goaring.Bitmap
			clippedBytes uint64
		}
		var heapBuf [16]tailEntry
		h := heapBuf[:0]
		var tailClipErr error
		var clipBytesUsed uint64
		stopEntry := func(e *tailEntry) {
			if e.stop != nil {
				e.stop()
				e.stop = nil
				e.pull = nil
			}
			if e.clipped != nil {
				clipBytesUsed -= e.clippedBytes
				e.clippedBytes = 0
				releaseBitmap(e.clipped)
				e.clipped = nil
			}
		}
		tryClipSource := func(e *tailEntry, src *goaring.Bitmap, relLo uint64) (*goaring.Bitmap, bool) {
			if relLo == 0 || relLo > uint64(math.MaxUint32) {
				return src, true
			}
			clipped, err := clipBitmapRange(src, relLo, uint64(1)<<32)
			if err != nil {
				// Fall back to direct range iteration instead of failing OrAll
				// when aggregate clipped scratch cannot fit.
				return src, true
			}
			if clipped == nil || clipped.IsEmpty() {
				if clipped != nil {
					releaseBitmap(clipped)
				}
				return nil, false
			}
			mem := clipped.MemSize()
			if mem < 0 || uint64(mem) > maxTotalMaterializedBytes-clipBytesUsed {
				releaseBitmap(clipped)
				return src, true
			}
			e.clipped = clipped
			e.clippedBytes = uint64(mem)
			clipBytesUsed += uint64(mem)
			return clipped, true
		}
		stopAll := func() {
			for i := range h {
				stopEntry(&h[i])
			}
		}
		nextRange := func(e *tailEntry, minLo uint64) bool {
			switch e.s.kind {
			case KindSmallSorted:
				for e.smallI < len(e.s.small) {
					v := e.s.small[e.smallI]
					e.smallI++
					if v < minLo {
						continue
					}
					e.lo, e.hi = v, v
					return true
				}
				return false
			case KindRoaring32:
				if e.pull == nil {
					if minLo > uint64(math.MaxUint32) {
						return false
					}
					src, ok := tryClipSource(e, e.s.epoch0, minLo)
					if !ok {
						return false
					}
					e.pull, e.stop = iter.Pull2(src.Ranges())
				}
				for {
					rLo, rHi, ok := e.pull()
					if !ok {
						stopEntry(e)
						return false
					}
					if rHi <= minLo {
						continue
					}
					if rLo < minLo {
						rLo = minLo
					}
					e.lo, e.hi = rLo, rHi-1
					return true
				}
			case KindEpochRoaring:
				for e.epI < len(e.s.epochs) {
					ep := e.s.epochs[e.epI]
					base := uint64(ep.hi32) << 32
					epMax := base + uint64(math.MaxUint32)
					if epMax < minLo {
						stopEntry(e)
						e.epI++
						continue
					}
					if e.pull == nil {
						var relLo uint64
						if minLo > base {
							relLo = minLo - base
						}
						src, ok := tryClipSource(e, ep.bm, relLo)
						if !ok {
							e.epI++
							continue
						}
						e.pull, e.stop = iter.Pull2(src.Ranges())
					}
					for {
						rLo, rHi, ok := e.pull()
						if !ok {
							stopEntry(e)
							e.epI++
							break
						}
						absLo := base + rLo
						absHi := base + (rHi - 1)
						if absHi < minLo {
							continue
						}
						if absLo < minLo {
							absLo = minLo
						}
						e.lo, e.hi = absLo, absHi
						return true
					}
				}
				return false
			default:
				return false
			}
		}
		siftDown := func(i int) {
			n := len(h)
			for {
				l := 2*i + 1
				if l >= n {
					return
				}
				minC := l
				if r := l + 1; r < n && h[r].lo < h[l].lo {
					minC = r
				}
				if h[i].lo <= h[minC].lo {
					return
				}
				h[i], h[minC] = h[minC], h[i]
				i = minC
			}
		}
		for _, s := range nonEmpty {
			if s.kind == KindAll {
				continue
			}
			maxS, ok := s.Max()
			if !ok || maxS < maxAll {
				continue
			}
			ent := tailEntry{s: s}
			if nextRange(&ent, maxAll) {
				h = append(h, ent)
			} else if tailClipErr != nil {
				stopEntry(&ent)
				break
			}
		}
		for i := len(h)/2 - 1; i >= 0; i-- {
			siftDown(i)
		}
		allCovered := tailClipErr == nil
		for allCovered && len(h) > 0 {
			top := &h[0]
			if top.hi < maxAll {
				if !nextRange(top, maxAll) {
					if tailClipErr != nil {
						allCovered = false
						break
					}
					stopEntry(top)
					last := len(h) - 1
					h[0] = h[last]
					h = h[:last]
					if len(h) > 0 {
						siftDown(0)
					}
					continue
				}
				siftDown(0)
				continue
			}
			if top.lo > maxAll {
				allCovered = false
				break
			}
			if top.hi == math.MaxUint64 {
				// Cannot represent All(2^64).
				allCovered = false
				break
			}
			maxAll = top.hi + 1
			if !nextRange(top, maxAll) {
				if tailClipErr != nil {
					allCovered = false
					break
				}
				stopEntry(top)
				last := len(h) - 1
				h[0] = h[last]
				h = h[:last]
				if len(h) > 0 {
					siftDown(0)
				}
				continue
			}
			siftDown(0)
		}
		stopAll()
		if allCovered {
			return dst.setAll(maxAll)
		}
	}

	// Fast path when every non-empty set is KindRoaring32: ping-pong directly
	// between two distinct pooled *goaring.Bitmap buffers.
	allR32 := true
	for _, s := range nonEmpty {
		if s.kind != KindRoaring32 {
			allR32 = false
			break
		}
	}
	if allR32 {
		cur := acquireBitmap()
		next := acquireBitmap()
		if err := check32BitUnionBudget(is32BitPlatform, nonEmpty[0].epoch0, nonEmpty[1].epoch0); err != nil {
			releaseBitmap(cur)
			releaseBitmap(next)
			panic(err)
		}
		goaring.Or(cur, nonEmpty[0].epoch0, nonEmpty[1].epoch0)
		if err := checkBitmapMemLimit(cur); err != nil {
			releaseBitmap(cur)
			releaseBitmap(next)
			panic(err)
		}
		for _, s := range nonEmpty[2:] {
			if err := check32BitUnionBudget(is32BitPlatform, cur, s.epoch0); err != nil {
				releaseBitmap(cur)
				releaseBitmap(next)
				panic(err)
			}
			goaring.Or(next, cur, s.epoch0)
			if err := checkBitmapMemLimit(next); err != nil {
				releaseBitmap(cur)
				releaseBitmap(next)
				panic(err)
			}
			cur, next = next, cur
		}
		releaseBitmap(next)
		return dst.setRoaring32Take(cur, cur.Count())
	}

	// General path: ping-pong between two distinct pooled *Set buffers so no
	// input set (including dst if aliased) is overwritten mid-fold.
	cur := AcquireSet()
	next := AcquireSet()
	defer func() {
		ReleaseSet(cur)
		ReleaseSet(next)
	}()
	Or(cur, nonEmpty[0], nonEmpty[1])
	for _, s := range nonEmpty[2:] {
		Or(next, cur, s)
		cur, next = next, cur
	}
	return moveSet(dst, cur)
}

func moveSet(dst, src *Set) *Set {
	if dst == src {
		return dst
	}
	dst.releaseBitmaps()
	dst.kind = src.kind
	dst.universe = src.universe
	dst.count = src.count
	if len(src.small) > 0 {
		if cap(dst.small) < len(src.small) {
			dst.small = make([]uint64, len(src.small))
		} else {
			dst.small = dst.small[:len(src.small)]
		}
		copy(dst.small, src.small)
	} else {
		dst.small = dst.small[:0]
	}
	dst.epoch0 = src.epoch0
	src.epoch0 = nil
	dst.epochs = src.epochs
	src.epochs = nil
	src.resetEmptyNoPool()
	return dst
}

// AndCount returns |a ∩ b| without allocating a result Set.
func AndCount(a, b *Set) uint64 {
	if a.IsEmpty() || b.IsEmpty() {
		return 0
	}
	if a.kind == KindRoaring32 && b.kind == KindRoaring32 {
		return goaring.AndCount(a.epoch0, b.epoch0)
	}
	if a.kind == KindAll {
		return b.RangeCount(0, a.universe-1)
	}
	if b.kind == KindAll {
		return a.RangeCount(0, b.universe-1)
	}
	if a.kind == KindSmallSorted {
		var n uint64
		for _, v := range a.small {
			if b.Contains(v) {
				n++
			}
		}
		return n
	}
	if b.kind == KindSmallSorted {
		var n uint64
		for _, v := range b.small {
			if a.Contains(v) {
				n++
			}
		}
		return n
	}
	var total uint64
	visitEpochs(a, b, func(_ uint32, bmA, bmB *goaring.Bitmap) {
		if bmA != nil && bmB != nil {
			total += goaring.AndCount(bmA, bmB)
		}
	})
	return total
}

// OrCount returns |a ∪ b| without allocating a result Set. It panics with
// ErrOrdinalSetCardinalityOverflow if the mathematical union cardinality
// exceeds math.MaxUint64 (for example, OrCount(All(math.MaxUint64), {math.MaxUint64})).
func OrCount(a, b *Set) uint64 {
	if a.IsEmpty() {
		return b.Count()
	}
	if b.IsEmpty() {
		return a.Count()
	}
	if a.kind == KindRoaring32 && b.kind == KindRoaring32 {
		return goaring.OrCount(a.epoch0, b.epoch0)
	}
	ac := AndCount(a, b)
	diff := a.Count() - ac
	bc := b.Count()
	if diff > math.MaxUint64-bc {
		panic(ErrOrdinalSetCardinalityOverflow)
	}
	return diff + bc
}

// visitEpochs invokes fn for every epoch hi32 present in either a or b in
// strictly ascending hi32 order. Both a and b must be KindRoaring32 or
// KindEpochRoaring.
func visitEpochs(a, b *Set, fn func(hi uint32, bmA, bmB *goaring.Bitmap)) {
	i, j := 0, 0
	lenA := epochLen(a)
	lenB := epochLen(b)
	for i < lenA || j < lenB {
		switch {
		case j >= lenB:
			hi, bm := epochAt(a, i)
			fn(hi, bm, nil)
			i++
		case i >= lenA:
			hi, bm := epochAt(b, j)
			fn(hi, nil, bm)
			j++
		default:
			hiA, bmA := epochAt(a, i)
			hiB, bmB := epochAt(b, j)
			switch {
			case hiA < hiB:
				fn(hiA, bmA, nil)
				i++
			case hiA > hiB:
				fn(hiB, nil, bmB)
				j++
			default:
				fn(hiA, bmA, bmB)
				i++
				j++
			}
		}
	}
}

func epochLen(s *Set) int {
	if s == nil {
		return 0
	}
	switch s.kind {
	case KindRoaring32:
		if s.epoch0 == nil {
			return 0
		}
		return 1
	case KindEpochRoaring:
		return len(s.epochs)
	default:
		return 0
	}
}

func epochAt(s *Set, idx int) (uint32, *goaring.Bitmap) {
	if s.kind == KindRoaring32 {
		return 0, s.epoch0
	}
	e := s.epochs[idx]
	return e.hi32, e.bm
}
