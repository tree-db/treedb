package sql

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
	"sync/atomic"

	"treedb.dev/internal/queryspill"
	"treedb.dev/query"
)

const (
	// cb1b5MinSpillBudgetBytes is the minimum query memory budget required to
	// enable disk spilling via internal/queryspill.Store. Budgets below this
	// threshold (including < 64 KiB fail-closed budget tests) always fail
	// closed with query.ErrMemoryLimitExceeded instead of spilling.
	cb1b5MinSpillBudgetBytes int64 = 256 << 10

	cb1b5DefaultSpillParts  = 64
	cb1b5SmallSpillParts    = 32
	cb1b5MaxSpillChunkBytes = 64 << 10
	cb1b5MinSpillChunkBytes = 4 << 10

	cb1b5SetOpEntryBytes  int64 = 96
	cb1b5ExistsEntryBytes int64 = 64

	cb1b5MaxOuterDomainInVals = 8192
	cb1b5MaxOuterDomainBytes  = 64 << 10
	cb1b5MaxSmallScalarAgg    = 64
	cb1b5MaxDecodeDepth       = 64
)

// Atomic telemetry counters for whitebox verification in tests (zero-alloc).
var (
	cb1b5SetOpSpillOps          atomic.Int64
	cb1b5SetOpSpillBytes        atomic.Int64
	cb1b5ExistsSpillOps         atomic.Int64
	cb1b5ExistsSpillBytes       atomic.Int64
	cb1b5OuterDomainPushdownOps atomic.Int64
	cb1b5CTEScalarAggDirectOps  atomic.Int64
	cb1b5SelectDistinctLowerOps atomic.Int64
)

func cb1b5SpillParamsForBudget(budgetLimit int64) (numParts, maxOpenWriters, chunkTarget int) {
	numParts = cb1b5DefaultSpillParts
	maxOpenWriters = 16
	chunkTarget = cb1b5MaxSpillChunkBytes
	switch {
	case budgetLimit < 1<<20:
		numParts = cb1b5SmallSpillParts
		maxOpenWriters = 4
		chunkTarget = 8 << 10
	case budgetLimit < 4<<20:
		numParts = cb1b5DefaultSpillParts
		maxOpenWriters = 8
		chunkTarget = 16 << 10
	case budgetLimit < 16<<20:
		numParts = cb1b5DefaultSpillParts
		maxOpenWriters = 16
		chunkTarget = 32 << 10
	case budgetLimit < 64<<20:
		numParts = cb1b5DefaultSpillParts
		maxOpenWriters = 32
		chunkTarget = cb1b5MaxSpillChunkBytes
	default:
		numParts = cb1b5DefaultSpillParts
		maxOpenWriters = queryspill.DefaultMaxOpenWriters
		chunkTarget = cb1b5MaxSpillChunkBytes
	}
	// Cap worst-case staging buffer memory to <= budgetLimit/4.
	if budgetLimit > 0 {
		stageBudget := budgetLimit / 4
		if stageBudget < int64(cb1b5MinSpillChunkBytes) {
			numParts = 1
			maxOpenWriters = 1
			chunkTarget = cb1b5MinSpillChunkBytes
		} else {
			for int64(numParts)*int64(chunkTarget) > stageBudget && chunkTarget > cb1b5MinSpillChunkBytes {
				chunkTarget /= 2
			}
			if chunkTarget < cb1b5MinSpillChunkBytes {
				chunkTarget = cb1b5MinSpillChunkBytes
			}
			for int64(numParts)*int64(chunkTarget) > stageBudget && numParts > 1 {
				numParts /= 2
			}
			if numParts < 1 {
				numParts = 1
			}
			if maxOpenWriters > numParts {
				maxOpenWriters = numParts
			}
		}
	}
	if chunkTarget < cb1b5MinSpillChunkBytes {
		chunkTarget = cb1b5MinSpillChunkBytes
	}
	return numParts, maxOpenWriters, chunkTarget
}

// cb1b5TupleSpill wraps internal/queryspill.Store to hash-partition compactly
// encoded query.Value tuples with bounded staging buffers and FD count.
type cb1b5TupleSpill struct {
	store       *queryspill.Store
	numParts    int
	chunkTarget int
	maxMem      int64
	bufs        [][]byte
	bufCaps     []int64
	recs        []int
	curMem      atomic.Int64
	peakMem     atomic.Int64
	sealed      bool
}

func cb1b5NewTupleSpillWithBudget(numParts, maxOpenWriters, chunkTarget int, maxMem int64, prefix string) *cb1b5TupleSpill {
	if numParts < 1 {
		numParts = 1
	}
	if chunkTarget < cb1b5MinSpillChunkBytes {
		chunkTarget = cb1b5MinSpillChunkBytes
	}
	s := &cb1b5TupleSpill{
		numParts:    numParts,
		chunkTarget: chunkTarget,
		maxMem:      maxMem,
		bufs:        make([][]byte, numParts),
		bufCaps:     make([]int64, numParts),
		recs:        make([]int, numParts),
	}
	s.store = queryspill.NewWithMaxOpen(
		numParts,
		maxOpenWriters,
		maxMem,
		&s.curMem,
		&s.peakMem,
		"",
		queryspill.WithErrMemoryLimit(query.ErrMemoryLimitExceeded),
		queryspill.WithTempDirPrefix(prefix),
	)
	return s
}

func (s *cb1b5TupleSpill) releaseBufMem(partIdx int) {
	if partIdx >= 0 && partIdx < len(s.bufCaps) && s.bufCaps[partIdx] > 0 {
		s.curMem.Add(-s.bufCaps[partIdx])
		s.bufCaps[partIdx] = 0
	}
	if partIdx >= 0 && partIdx < len(s.bufs) {
		s.bufs[partIdx] = nil
	}
}

func (s *cb1b5TupleSpill) evictLargestBuf() bool {
	// First reclaim any already-flushed empty buffer holding reserved capacity.
	emptyVictim := -1
	var maxEmptyCap int64
	for p := range s.bufCaps {
		if s.recs[p] == 0 && s.bufCaps[p] > maxEmptyCap {
			maxEmptyCap = s.bufCaps[p]
			emptyVictim = p
		}
	}
	if emptyVictim >= 0 {
		s.releaseBufMem(emptyVictim)
		return true
	}
	victim := -1
	var maxBytes int
	for p := range s.bufs {
		if s.recs[p] > 0 && len(s.bufs[p]) > maxBytes {
			maxBytes = len(s.bufs[p])
			victim = p
		}
	}
	if victim < 0 {
		return false
	}
	if err := s.flushPart(victim); err != nil {
		return false
	}
	s.releaseBufMem(victim)
	return true
}

func (s *cb1b5TupleSpill) Append(partIdx int, tup []query.Value) error {
	if s == nil || s.sealed {
		return errors.New("cb1b5: spill store unavailable")
	}
	if partIdx < 0 || partIdx >= s.numParts {
		return fmt.Errorf("cb1b5: partition %d out of range [0, %d)", partIdx, s.numParts)
	}
	encodedLen := cb1b5EncodedTupleSize(tup)
	buf := s.bufs[partIdx]
	needCap := int64(len(buf) + encodedLen)
	if needCap > s.bufCaps[partIdx] {
		newCap := needCap
		if s.bufCaps[partIdx] > 0 && s.bufCaps[partIdx]*2 > newCap && s.bufCaps[partIdx]*2 <= int64(s.chunkTarget) {
			newCap = s.bufCaps[partIdx] * 2
		}
		delta := newCap - s.bufCaps[partIdx]
		if !queryspill.TryReserveAtomicMem(&s.curMem, &s.peakMem, delta, s.maxMem) {
			// Try exact needCap before evicting.
			if newCap != needCap && queryspill.TryReserveAtomicMem(&s.curMem, &s.peakMem, needCap-s.bufCaps[partIdx], s.maxMem) {
				newCap = needCap
			} else {
				// Flush current partition first and retry with an empty buffer.
				if s.recs[partIdx] > 0 {
					if err := s.flushPart(partIdx); err != nil {
						return err
					}
				}
				s.releaseBufMem(partIdx)
				buf = nil
				newCap = int64(encodedLen)
				// Reclaim buffers from other partitions if needed to fit this record.
				for !queryspill.TryReserveAtomicMem(&s.curMem, &s.peakMem, newCap, s.maxMem) {
					if !s.evictLargestBuf() {
						return query.ErrMemoryLimitExceeded
					}
				}
			}
		}
		// Allocate exact reserved capacity BEFORE copying so Go's append never
		// silently allocates past s.maxMem.
		grown := make([]byte, len(buf), int(newCap))
		copy(grown, buf)
		buf = grown
		s.bufCaps[partIdx] = newCap
	}
	buf = cb1b5AppendEncodedValueTuple(buf, tup)
	s.bufs[partIdx] = buf
	s.recs[partIdx]++
	if len(buf) >= s.chunkTarget {
		return s.flushPart(partIdx)
	}
	return nil
}

func (s *cb1b5TupleSpill) flushPart(partIdx int) error {
	if s.recs[partIdx] == 0 || len(s.bufs[partIdx]) == 0 {
		return nil
	}
	if err := s.store.AppendChunk(partIdx, s.bufs[partIdx], s.recs[partIdx]); err != nil {
		return err
	}
	s.bufs[partIdx] = s.bufs[partIdx][:0]
	s.recs[partIdx] = 0
	return nil
}

func (s *cb1b5TupleSpill) SealForRead() error {
	if s == nil {
		return nil
	}
	if s.sealed {
		return nil
	}
	for p := 0; p < s.numParts; p++ {
		if err := s.flushPart(p); err != nil {
			return err
		}
		s.releaseBufMem(p)
	}
	// Release all writer staging buffers before partition read/merge begins.
	s.bufs = nil
	s.bufCaps = nil
	s.recs = nil
	s.sealed = true
	return s.store.SealForRead()
}

func (s *cb1b5TupleSpill) PartitionRecCount(partIdx int) int64 {
	if s == nil {
		return 0
	}
	return s.store.PartitionRecCount(partIdx)
}

func (s *cb1b5TupleSpill) SpilledBytes() int64 {
	if s == nil {
		return 0
	}
	return s.store.SpilledBytes()
}

func (s *cb1b5TupleSpill) ForEachTuple(ctx context.Context, partIdx int, scratch *[]byte, fn func(tup []query.Value) error) error {
	if s == nil || s.store.PartitionRecCount(partIdx) == 0 {
		return nil
	}
	return s.store.ForEachChunk(ctx, partIdx, scratch, func(chunk []byte, recs int) error {
		pos := 0
		for i := 0; i < recs; i++ {
			if i&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			tup, next, err := cb1b5DecodeValueTuple(chunk, pos)
			if err != nil {
				return err
			}
			pos = next
			if err := fn(tup); err != nil {
				return err
			}
		}
		if pos != len(chunk) {
			return fmt.Errorf("cb1b5: trailing bytes in spill chunk (%d != %d)", pos, len(chunk))
		}
		return nil
	})
}

func (s *cb1b5TupleSpill) ReleasePartition(partIdx int) {
	if s == nil {
		return
	}
	s.store.ReleasePartition(partIdx)
}

func (s *cb1b5TupleSpill) Close() {
	if s == nil {
		return
	}
	for p := range s.bufCaps {
		s.releaseBufMem(p)
	}
	s.bufs = nil
	s.bufCaps = nil
	s.recs = nil
	s.store.Close()
}

func cb1b5UvarintLen(x uint64) int {
	n := 1
	for x >= 0x80 {
		x >>= 7
		n++
	}
	return n
}

func cb1b5EncodedTupleSize(tup []query.Value) int {
	n := cb1b5UvarintLen(uint64(len(tup)))
	for i := range tup {
		n += cb1b5EncodedValueSize(tup[i])
	}
	return n
}

func cb1b5EncodedValueSize(v query.Value) int {
	switch v.Kind {
	case query.KindMissing, query.KindNull:
		return 1
	case query.KindBool:
		return 2
	case query.KindInt64:
		return 10
	case query.KindDateTime, query.KindUint64, query.KindFloat64:
		return 9
	case query.KindString, query.KindObjectID:
		return 1 + cb1b5UvarintLen(uint64(len(v.Bytes))) + len(v.Bytes)
	case query.KindBytes:
		return 2 + cb1b5UvarintLen(uint64(len(v.Bytes))) + len(v.Bytes)
	case query.KindArray, query.KindObject:
		n := 1 + cb1b5UvarintLen(uint64(len(v.Elems)))
		for i := range v.Elems {
			n += cb1b5EncodedValueSize(v.Elems[i])
		}
		return n
	default:
		return 1
	}
}

// cb1b5AppendEncodedValueTuple appends a compact, lossless, type-tagged
// encoding of tup onto dst. NULL and Missing remain distinct tags, bytes are
// copied directly, and KindArray/KindObject recurse cleanly.
func cb1b5AppendEncodedValueTuple(dst []byte, tup []query.Value) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(tup)))
	for i := range tup {
		dst = cb1b5AppendEncodedValue(dst, tup[i])
	}
	return dst
}

func cb1b5AppendEncodedValue(dst []byte, v query.Value) []byte {
	dst = append(dst, byte(v.Kind))
	switch v.Kind {
	case query.KindMissing, query.KindNull:
		return dst
	case query.KindBool:
		if v.Bool {
			return append(dst, 1)
		}
		return append(dst, 0)
	case query.KindInt64:
		var unit byte
		if v.IsMicroTimestamp() {
			unit = 1
		}
		var b [9]byte
		b[0] = unit
		binary.LittleEndian.PutUint64(b[1:9], uint64(v.I64))
		return append(dst, b[:]...)
	case query.KindDateTime:
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], uint64(v.I64))
		return append(dst, b[:]...)
	case query.KindUint64:
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], v.U64)
		return append(dst, b[:]...)
	case query.KindFloat64:
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], math.Float64bits(v.F64))
		return append(dst, b[:]...)
	case query.KindString:
		dst = binary.AppendUvarint(dst, uint64(len(v.Bytes)))
		return append(dst, v.Bytes...)
	case query.KindBytes:
		dst = append(dst, byte(v.I64))
		dst = binary.AppendUvarint(dst, uint64(len(v.Bytes)))
		return append(dst, v.Bytes...)
	case query.KindObjectID:
		dst = binary.AppendUvarint(dst, uint64(len(v.Bytes)))
		return append(dst, v.Bytes...)
	case query.KindArray, query.KindObject:
		dst = binary.AppendUvarint(dst, uint64(len(v.Elems)))
		for i := range v.Elems {
			dst = cb1b5AppendEncodedValue(dst, v.Elems[i])
		}
		return dst
	default:
		return dst
	}
}

func cb1b5DecodeValueTuple(src []byte, pos int) ([]query.Value, int, error) {
	nCols, n := binary.Uvarint(src[pos:])
	if n <= 0 {
		return nil, 0, fmt.Errorf("cb1b5: corrupt tuple column count")
	}
	pos += n
	if nCols > uint64(len(src)-pos) {
		return nil, 0, fmt.Errorf("cb1b5: corrupt tuple column count %d", nCols)
	}
	tup := make([]query.Value, int(nCols))
	for i := range tup {
		v, next, err := cb1b5DecodeValue(src, pos, 0)
		if err != nil {
			return nil, 0, err
		}
		tup[i] = v
		pos = next
	}
	return tup, pos, nil
}

func cb1b5DecodeValue(src []byte, pos, depth int) (query.Value, int, error) {
	if depth > cb1b5MaxDecodeDepth {
		return query.Value{}, 0, fmt.Errorf("cb1b5: composite value nesting depth exceeded %d", cb1b5MaxDecodeDepth)
	}
	if pos >= len(src) {
		return query.Value{}, 0, fmt.Errorf("cb1b5: truncated value kind")
	}
	kind := query.ValueKind(src[pos])
	pos++
	switch kind {
	case query.KindMissing:
		return query.MissingValue(), pos, nil
	case query.KindNull:
		return query.NullValue(), pos, nil
	case query.KindBool:
		if pos >= len(src) {
			return query.Value{}, 0, fmt.Errorf("cb1b5: truncated bool value")
		}
		return query.BoolValue(src[pos] != 0), pos + 1, nil
	case query.KindInt64:
		if len(src)-pos < 9 {
			return query.Value{}, 0, fmt.Errorf("cb1b5: truncated int64 value")
		}
		unit := src[pos]
		u := binary.LittleEndian.Uint64(src[pos+1 : pos+9])
		switch unit {
		case 0:
			return query.Int64Value(int64(u)), pos + 9, nil
		case 1:
			return query.MicroTimestampValue(int64(u)), pos + 9, nil
		default:
			return query.Value{}, 0, fmt.Errorf("cb1b5: unknown int64 timestamp unit %d", unit)
		}
	case query.KindDateTime:
		if len(src)-pos < 8 {
			return query.Value{}, 0, fmt.Errorf("cb1b5: truncated datetime value")
		}
		u := binary.LittleEndian.Uint64(src[pos : pos+8])
		return query.DateTimeValue(int64(u)), pos + 8, nil
	case query.KindUint64:
		if len(src)-pos < 8 {
			return query.Value{}, 0, fmt.Errorf("cb1b5: truncated uint64 value")
		}
		u := binary.LittleEndian.Uint64(src[pos : pos+8])
		return query.Uint64Value(u), pos + 8, nil
	case query.KindFloat64:
		if len(src)-pos < 8 {
			return query.Value{}, 0, fmt.Errorf("cb1b5: truncated float64 value")
		}
		u := binary.LittleEndian.Uint64(src[pos : pos+8])
		return query.Float64Value(math.Float64frombits(u)), pos + 8, nil
	case query.KindString:
		ln, n := binary.Uvarint(src[pos:])
		if n <= 0 || ln > uint64(len(src)-(pos+n)) {
			return query.Value{}, 0, fmt.Errorf("cb1b5: truncated string value")
		}
		pos += n
		if ln == 0 {
			return query.StringValue(""), pos, nil
		}
		cp := make([]byte, int(ln))
		copy(cp, src[pos:pos+int(ln)])
		return query.StringBytesValue(cp), pos + int(ln), nil
	case query.KindBytes:
		if pos >= len(src) {
			return query.Value{}, 0, fmt.Errorf("cb1b5: truncated bytes subtype")
		}
		subtype := src[pos]
		pos++
		ln, n := binary.Uvarint(src[pos:])
		if n <= 0 || ln > uint64(len(src)-(pos+n)) {
			return query.Value{}, 0, fmt.Errorf("cb1b5: truncated bytes value")
		}
		pos += n
		if ln == 0 {
			return query.BytesWithSubtypeValue(nil, subtype), pos, nil
		}
		cp := make([]byte, int(ln))
		copy(cp, src[pos:pos+int(ln)])
		return query.BytesWithSubtypeValue(cp, subtype), pos + int(ln), nil
	case query.KindObjectID:
		ln, n := binary.Uvarint(src[pos:])
		if n <= 0 || ln > uint64(len(src)-(pos+n)) {
			return query.Value{}, 0, fmt.Errorf("cb1b5: truncated objectid value")
		}
		pos += n
		cp := make([]byte, int(ln))
		copy(cp, src[pos:pos+int(ln)])
		return query.Value{Kind: query.KindObjectID, Bytes: cp}, pos + int(ln), nil
	case query.KindArray, query.KindObject:
		ln, n := binary.Uvarint(src[pos:])
		if n <= 0 || ln > uint64(len(src)-(pos+n)) {
			return query.Value{}, 0, fmt.Errorf("cb1b5: truncated composite value")
		}
		pos += n
		elems := make([]query.Value, int(ln))
		for i := range elems {
			ev, next, err := cb1b5DecodeValue(src, pos, depth+1)
			if err != nil {
				return query.Value{}, 0, err
			}
			elems[i] = ev
			pos = next
		}
		if kind == query.KindArray {
			return query.ArrayValue(elems), pos, nil
		}
		return query.ObjectValue(elems), pos, nil
	default:
		return query.Value{}, 0, fmt.Errorf("cb1b5: unknown value kind %d", kind)
	}
}

func cb1b5ShouldSpillSetOp(kind valuesSetOpKind, lhsLen, rhsLen int, budget *memBudget) bool {
	if budget == nil || budget.limit < cb1b5MinSpillBudgetBytes || kind == valuesSetOpUnionAll {
		return false
	}
	if lhsLen == 0 && rhsLen == 0 {
		return false
	}
	var estHashBytes int64
	switch kind {
	case valuesSetOpUnion, valuesSetOpExcept:
		estHashBytes = int64(lhsLen+rhsLen) * cb1b5SetOpEntryBytes
	case valuesSetOpIntersect, valuesSetOpIntersectAll:
		outLen := lhsLen
		if rhsLen < outLen {
			outLen = rhsLen
		}
		estHashBytes = int64(rhsLen+outLen) * cb1b5SetOpEntryBytes
	case valuesSetOpExceptAll:
		estHashBytes = int64(rhsLen+lhsLen) * cb1b5SetOpEntryBytes
	default:
		return false
	}
	return estHashBytes > budget.limit/2 || budget.used+estHashBytes > budget.limit
}

func cb1b5SpillStoreBudget(budget *memBudget) (int64, error) {
	if budget == nil || budget.limit <= 0 {
		return 0, nil
	}
	rem := budget.limit - budget.used
	if rem < cb1b5MinSpillChunkBytes {
		return 0, fmt.Errorf("%w: insufficient remaining budget for spill (%d < %d bytes)", query.ErrMemoryLimitExceeded, rem, cb1b5MinSpillChunkBytes)
	}
	return rem, nil
}

// cb1b5EvalSetOpSpilled executes UNION / INTERSECT [ALL] / EXCEPT [ALL] using
// internal/queryspill.Store hash partitions, preserving exact IS NOT DISTINCT
// FROM NULL equality and ALL vs DISTINCT multiplicity.
// Returns (outRows, outBytes, err).
func cb1b5EvalSetOpSpilled(
	ctx context.Context,
	kind valuesSetOpKind,
	lhsRows [][]query.Value,
	rhsRows [][]query.Value,
	budget *memBudget,
) ([][]query.Value, int64, error) {
	spillTotalMem, err := cb1b5SpillStoreBudget(budget)
	if err != nil {
		return nil, 0, err
	}
	isUnion := kind == valuesSetOpUnion
	spillMaxMem := spillTotalMem
	if !isUnion {
		spillMaxMem /= 2
		if spillMaxMem < cb1b5MinSpillChunkBytes {
			return nil, 0, fmt.Errorf("%w: insufficient remaining budget for dual-side spill (%d bytes)", query.ErrMemoryLimitExceeded, spillTotalMem)
		}
	}
	numParts, maxOpen, chunkTarget := cb1b5SpillParamsForBudget(spillMaxMem)

	leftStore := cb1b5NewTupleSpillWithBudget(numParts, maxOpen, chunkTarget, spillMaxMem, "treedb-cb1b5-setop-l-*")
	defer leftStore.Close()

	var rightStore *cb1b5TupleSpill
	if !isUnion {
		rightStore = cb1b5NewTupleSpillWithBudget(numParts, maxOpen, chunkTarget, spillMaxMem, "treedb-cb1b5-setop-r-*")
		defer rightStore.Close()
	}

	for i, r := range lhsRows {
		if i&4095 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, 0, err
			}
		}
		h := query.HashValueTuple(r)
		if err := leftStore.Append(int(h%uint64(numParts)), r); err != nil {
			return nil, 0, err
		}
	}
	if isUnion {
		for i, r := range rhsRows {
			if i&4095 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, 0, err
				}
			}
			h := query.HashValueTuple(r)
			if err := leftStore.Append(int(h%uint64(numParts)), r); err != nil {
				return nil, 0, err
			}
		}
	} else {
		for i, r := range rhsRows {
			if i&4095 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, 0, err
				}
			}
			h := query.HashValueTuple(r)
			if err := rightStore.Append(int(h%uint64(numParts)), r); err != nil {
				return nil, 0, err
			}
		}
	}

	if err := leftStore.SealForRead(); err != nil {
		return nil, 0, err
	}
	if rightStore != nil {
		if err := rightStore.SealForRead(); err != nil {
			return nil, 0, err
		}
	}

	type bagEntry struct {
		row   []query.Value
		count int
	}

	var (
		out         [][]query.Value
		leftScratch []byte
		rightScr    []byte
		resBytes    int64
		outBytes    int64
		committed   bool
	)
	defer func() {
		if !committed {
			budget.releaseBytes(outBytes)
		}
	}()
	checkResultAppend := func(r []query.Value) error {
		rb := estimateRowBytes(r)
		if budget != nil && budget.maxResultBytes > 0 && resBytes+rb > budget.maxResultBytes {
			return fmt.Errorf("%w: query result limit exceeded (%d > %d bytes)", query.ErrMemoryLimitExceeded, resBytes+rb, budget.maxResultBytes)
		}
		if budget != nil && budget.limit > 0 {
			if err := budget.addBytes(rb); err != nil {
				budget.releaseBytes(rb)
				return err
			}
			outBytes += rb
		}
		resBytes += rb
		return nil
	}

	for p := 0; p < numParts; p++ {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		lCount := leftStore.PartitionRecCount(p)
		if lCount == 0 {
			leftStore.ReleasePartition(p)
			if rightStore != nil {
				rightStore.ReleasePartition(p)
			}
			continue
		}

		var partBytes int64
		chargePart := func(delta int64) error {
			if budget != nil && budget.limit > 0 {
				if err := budget.addBytes(delta); err != nil {
					budget.releaseBytes(delta)
					return err
				}
				partBytes += delta
			}
			return nil
		}

		if isUnion {
			seen := make(map[uint64][][]query.Value)
			err := leftStore.ForEachTuple(ctx, p, &leftScratch, func(r []query.Value) error {
				h := query.HashValueTuple(r)
				for _, existing := range seen[h] {
					if valueTuplesEqual(existing, r) {
						return nil
					}
				}
				if err := chargePart(cb1b5SetOpEntryBytes + estimateRowBytes(r)); err != nil {
					return err
				}
				if err := checkResultAppend(r); err != nil {
					return err
				}
				seen[h] = append(seen[h], r)
				out = append(out, r)
				return nil
			})
			leftStore.ReleasePartition(p)
			budget.releaseBytes(partBytes)
			if err != nil {
				return nil, 0, err
			}
			continue
		}

		rCount := rightStore.PartitionRecCount(p)
		if rCount == 0 && (kind == valuesSetOpIntersect || kind == valuesSetOpIntersectAll) {
			leftStore.ReleasePartition(p)
			rightStore.ReleasePartition(p)
			continue
		}

		rhsBag := make(map[uint64][]bagEntry)
		if rCount > 0 {
			if err := rightStore.ForEachTuple(ctx, p, &rightScr, func(r []query.Value) error {
				h := query.HashValueTuple(r)
				bucket := rhsBag[h]
				for i := range bucket {
					if valueTuplesEqual(bucket[i].row, r) {
						bucket[i].count++
						return nil
					}
				}
				if err := chargePart(cb1b5SetOpEntryBytes + estimateRowBytes(r)); err != nil {
					return err
				}
				rhsBag[h] = append(bucket, bagEntry{row: r, count: 1})
				return nil
			}); err != nil {
				leftStore.ReleasePartition(p)
				rightStore.ReleasePartition(p)
				budget.releaseBytes(partBytes)
				return nil, 0, err
			}
		}
		rightStore.ReleasePartition(p)

		err := leftStore.ForEachTuple(ctx, p, &leftScratch, func(r []query.Value) error {
			h := query.HashValueTuple(r)
			bucket := rhsBag[h]
			switch kind {
			case valuesSetOpIntersect:
				for i := range bucket {
					if valueTuplesEqual(bucket[i].row, r) {
						if bucket[i].count > 0 {
							bucket[i].count = 0
							if err := checkResultAppend(r); err != nil {
								return err
							}
							out = append(out, r)
						}
						break
					}
				}
			case valuesSetOpIntersectAll:
				for i := range bucket {
					if valueTuplesEqual(bucket[i].row, r) {
						if bucket[i].count > 0 {
							bucket[i].count--
							if err := checkResultAppend(r); err != nil {
								return err
							}
							out = append(out, r)
						}
						break
					}
				}
			case valuesSetOpExcept:
				for i := range bucket {
					if valueTuplesEqual(bucket[i].row, r) {
						return nil
					}
				}
				if err := chargePart(cb1b5SetOpEntryBytes + estimateRowBytes(r)); err != nil {
					return err
				}
				rhsBag[h] = append(bucket, bagEntry{row: r, count: 1})
				if err := checkResultAppend(r); err != nil {
					return err
				}
				out = append(out, r)
			case valuesSetOpExceptAll:
				for i := range bucket {
					if valueTuplesEqual(bucket[i].row, r) {
						if bucket[i].count > 0 {
							bucket[i].count--
							return nil
						}
						break
					}
				}
				if err := checkResultAppend(r); err != nil {
					return err
				}
				out = append(out, r)
			}
			return nil
		})
		leftStore.ReleasePartition(p)
		budget.releaseBytes(partBytes)
		if err != nil {
			return nil, 0, err
		}
	}

	spilled := leftStore.SpilledBytes()
	if rightStore != nil {
		spilled += rightStore.SpilledBytes()
	}
	if spilled > 0 {
		cb1b5SetOpSpillOps.Add(1)
		cb1b5SetOpSpillBytes.Add(spilled)
	}
	committed = true
	if budget != nil && budget.limit > 0 {
		return out, outBytes, nil
	}
	return out, resBytes, nil
}

// cb1b5BoundFromCtxKey binds a synthetic prefiltered FROM table strictly to the
// exact rewritten *SelectStmt pointer without modifying ec.ctes or exposing any
// name in the SQL namespace.
type cb1b5BoundFromCtxKey struct{}

type cb1b5BoundFrom struct {
	stmt *SelectStmt
	tbl  *memTable
	name string
}

func (ec *extendedExecCtx) cb1b5WithBoundFrom(stmt *SelectStmt, tbl *memTable, name string) func() {
	prevCtx := ec.ctx
	parent := prevCtx
	if parent == nil {
		parent = context.Background()
	}
	ec.ctx = context.WithValue(parent, cb1b5BoundFromCtxKey{}, &cb1b5BoundFrom{
		stmt: stmt,
		tbl:  tbl,
		name: name,
	})
	return func() {
		ec.ctx = prevCtx
	}
}

func (ec *extendedExecCtx) cb1b5IsBoundFrom(stmt *SelectStmt) bool {
	if ec == nil || ec.ctx == nil || stmt == nil {
		return false
	}
	b, ok := ec.ctx.Value(cb1b5BoundFromCtxKey{}).(*cb1b5BoundFrom)
	return ok && b != nil && b.stmt == stmt && b.tbl != nil
}

func (ec *extendedExecCtx) cb1b5LookupBoundFrom(stmt *SelectStmt, alias string) (*memTable, bool) {
	if ec == nil || ec.ctx == nil || stmt == nil {
		return nil, false
	}
	b, ok := ec.ctx.Value(cb1b5BoundFromCtxKey{}).(*cb1b5BoundFrom)
	if !ok || b == nil || b.stmt != stmt || b.tbl == nil {
		return nil, false
	}
	return b.tbl.cloneWithAlias(alias, b.name), true
}

// cb1b5OuterDomainCtxKey attaches outer-WHERE correlation domain predicates
// to ec.ctx so decorrelateScalarAggSubquery and buildDecorrelatedExists* can
// prune inner scans without changing sql/subquery.go signatures.
type cb1b5OuterDomainCtxKey struct{}

type cb1b5OuterDomainConstraint struct {
	outerKey Expr
	// preds are normalized single-column predicates whose child placeholder
	// is replaced with the inner correlation expression when pushed down.
	preds []Expr
}

type cb1b5OuterDomain struct {
	byCol map[string][]cb1b5OuterDomainConstraint
}

func cb1b5GetOuterDomain(ctx context.Context) *cb1b5OuterDomain {
	if ctx == nil {
		return nil
	}
	d, _ := ctx.Value(cb1b5OuterDomainCtxKey{}).(*cb1b5OuterDomain)
	return d
}

func cb1b5WithOuterDomain(ctx context.Context, d *cb1b5OuterDomain) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, cb1b5OuterDomainCtxKey{}, d)
}

func cb1b5ClearOuterDomain(ctx context.Context) context.Context {
	if cb1b5GetOuterDomain(ctx) == nil {
		return ctx
	}
	return context.WithValue(ctx, cb1b5OuterDomainCtxKey{}, (*cb1b5OuterDomain)(nil))
}

func cb1b5OuterDomainKey(e Expr) string {
	id, ok := e.(*IdentExpr)
	if !ok || id == nil || len(id.Parts) == 0 {
		return ""
	}
	// Preserve the full resolved field path (folding only unquoted parts via
	// PostgresPart) so nested paths like o.a.x and o.b.x never collide and
	// quoted "IP" and "ip" never collide. Only strip a leading part when the
	// caller explicitly matches it via cb1b5OuterDomainKeyForScope.
	if len(id.Parts) == 1 {
		return id.PostgresPart(0)
	}
	var b []byte
	for i := range id.Parts {
		p := id.PostgresPart(i)
		b = binary.AppendUvarint(b, uint64(len(p)))
		b = append(b, p...)
	}
	return string(b)
}

func (d *cb1b5OuterDomain) addPred(colExpr Expr, predTemplate Expr) {
	if d == nil || colExpr == nil || predTemplate == nil {
		return
	}
	k := cb1b5OuterDomainKey(colExpr)
	if k == "" {
		return
	}
	if d.byCol == nil {
		d.byCol = make(map[string][]cb1b5OuterDomainConstraint)
	}
	for i := range d.byCol[k] {
		d.byCol[k][i].preds = append(d.byCol[k][i].preds, predTemplate)
		return
	}
	d.byCol[k] = append(d.byCol[k], cb1b5OuterDomainConstraint{
		outerKey: colExpr,
		preds:    []Expr{predTemplate},
	})
}

func (d *cb1b5OuterDomain) hasCol(colExpr Expr) bool {
	if d == nil {
		return false
	}
	k := cb1b5OuterDomainKey(colExpr)
	return k != "" && len(d.byCol[k]) > 0
}

// cb1b5InstantiateDomainPreds builds inner filter predicates corresponding to
// any outer domain constraints matching outerCorrExprs -> innerCorrExprs.
func (d *cb1b5OuterDomain) instantiate(
	ec *extendedExecCtx,
	sub *SelectStmt,
	innerCorrExprs []Expr,
	outerCorrExprs []Expr,
	outerUUIDCol func(*IdentExpr) bool,
) []Expr {
	if d == nil || len(d.byCol) == 0 {
		return nil
	}
	var out []Expr
	for i := range innerCorrExprs {
		oe := outerCorrExprs[i]
		ie := innerCorrExprs[i]
		if isFixedCharCastExpr(oe) || isFixedCharCastExpr(ie) {
			continue
		}
		if isUUIDExpr(outerUUIDCol, oe) || ec.innerKeyIsUUID(sub, ie) {
			continue
		}
		if exprIsVolatileForDecorrelate(ie) || containsNonWindowAggregate(ie) || exprContainsWindow(ie) {
			continue
		}
		k := cb1b5OuterDomainKey(oe)
		if k == "" {
			continue
		}
		for _, c := range d.byCol[k] {
			for _, tpl := range c.preds {
				if inst := cb1b5RewriteDomainPredChild(tpl, ie); inst != nil {
					out = append(out, inst)
				}
			}
		}
	}
	if len(out) > 0 {
		cb1b5OuterDomainPushdownOps.Add(int64(len(out)))
	}
	return out
}

func cb1b5RewriteDomainPredChild(tpl Expr, innerExpr Expr) Expr {
	switch n := tpl.(type) {
	case *InExpr:
		cp := *n
		cp.Child = innerExpr
		return &cp
	case *BinaryExpr:
		cp := *n
		cp.Left = innerExpr
		return &cp
	case *BetweenExpr:
		cp := *n
		cp.Child = innerExpr
		return &cp
	default:
		return nil
	}
}

func cb1b5ExtractDirectOuterDomain(conjs []Expr, outerUUIDCol func(*IdentExpr) bool) *cb1b5OuterDomain {
	d := &cb1b5OuterDomain{}
	for _, conj := range conjs {
		if exprHasSubquery(conj) || exprIsVolatileForDecorrelate(conj) {
			continue
		}
		switch n := conj.(type) {
		case *InExpr:
			if n.Negated || len(n.List) == 0 || len(n.List) > cb1b5MaxOuterDomainInVals {
				continue
			}
			id, ok := n.Child.(*IdentExpr)
			if !ok || isUUIDExpr(outerUUIDCol, id) || isFixedCharCastExpr(id) {
				continue
			}
			allLit := true
			var strBytes int64
			for _, item := range n.List {
				lit, ok := item.(*LiteralExpr)
				if !ok || lit.Val.IsNullOrMissing() || !isNativeInListScalarValue(lit.Val) {
					allLit = false
					break
				}
				if lit.Val.Kind == query.KindString {
					strBytes += int64(len(lit.Val.Bytes))
					if strBytes > cb1b5MaxOuterDomainBytes {
						allLit = false
						break
					}
				}
			}
			if allLit {
				d.addPred(id, n)
			}
		case *BinaryExpr:
			if n.Op != query.OpEq && n.Op != query.OpLt && n.Op != query.OpLte && n.Op != query.OpGt && n.Op != query.OpGte {
				continue
			}
			if id, ok := n.Left.(*IdentExpr); ok {
				if lit, ok := n.Right.(*LiteralExpr); ok && !lit.Val.IsNullOrMissing() && isNativeInListScalarValue(lit.Val) && !isUUIDExpr(outerUUIDCol, id) && !isFixedCharCastExpr(id) {
					d.addPred(id, n)
				}
			} else if id, ok := n.Right.(*IdentExpr); ok {
				if lit, ok := n.Left.(*LiteralExpr); ok && !lit.Val.IsNullOrMissing() && isNativeInListScalarValue(lit.Val) && !isUUIDExpr(outerUUIDCol, id) && !isFixedCharCastExpr(id) {
					d.addPred(id, &BinaryExpr{Op: flipExistsCmpOp(n.Op), Left: id, Right: lit})
				}
			}
		case *BetweenExpr:
			if n.Negated {
				continue
			}
			id, ok := n.Child.(*IdentExpr)
			if !ok || isUUIDExpr(outerUUIDCol, id) || isFixedCharCastExpr(id) {
				continue
			}
			lo, okL := n.Low.(*LiteralExpr)
			hi, okH := n.High.(*LiteralExpr)
			if okL && okH && !lo.Val.IsNullOrMissing() && !hi.Val.IsNullOrMissing() &&
				isNativeInListScalarValue(lo.Val) && isNativeInListScalarValue(hi.Val) {
				d.addPred(id, n)
			}
		}
	}
	if len(d.byCol) == 0 {
		return nil
	}
	return d
}

// cb1b5SpillExistsSemiJoin executes a pure-equality correlated EXISTS / NOT
// EXISTS semi/anti-join by hash-partitioning both outer rows and inner
// correlation keys into internal/queryspill.Store instances.
//
// Preserves exact NULL correlation key semantics: any outer row with a NULL or
// Missing value in any correlation column never matches (EXISTS -> false,
// NOT EXISTS -> true).
func cb1b5SpillExistsSemiJoin(
	ctx context.Context,
	outerTbl *memTable,
	outerCorrCEs []*compiledMemExpr,
	innerRows [][]query.Value,
	k int,
	negated bool,
	budget *memBudget,
) (*memTable, error) {
	spillTotalMem, err := cb1b5SpillStoreBudget(budget)
	if err != nil {
		return nil, err
	}
	spillMaxMem := spillTotalMem / 2
	if spillMaxMem < cb1b5MinSpillChunkBytes {
		return nil, fmt.Errorf("%w: insufficient remaining budget for exists spill (%d bytes)", query.ErrMemoryLimitExceeded, spillTotalMem)
	}
	numParts, maxOpen, chunkTarget := cb1b5SpillParamsForBudget(spillMaxMem)

	outerStore := cb1b5NewTupleSpillWithBudget(numParts, maxOpen, chunkTarget, spillMaxMem, "treedb-cb1b5-exists-o-*")
	defer outerStore.Close()
	innerStore := cb1b5NewTupleSpillWithBudget(numParts, maxOpen, chunkTarget, spillMaxMem, "treedb-cb1b5-exists-i-*")
	defer innerStore.Close()

	// Partition inner non-null correlation keys on HashValueTuple(key).
	for i, r := range innerRows {
		if i&4095 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		if len(r) < k {
			continue
		}
		hasNull := false
		for j := 0; j < k; j++ {
			if r[j].IsNullOrMissing() {
				hasNull = true
				break
			}
		}
		if hasNull {
			continue
		}
		key := r[:k]
		h := query.HashValueTuple(key)
		if err := innerStore.Append(int(h%uint64(numParts)), key); err != nil {
			return nil, err
		}
	}
	if err := innerStore.SealForRead(); err != nil {
		return nil, err
	}

	// Stream outer rows: rows with any NULL correlation key bypass partitioning
	// directly (they can never match: drop for EXISTS, keep for NOT EXISTS).
	var outRows [][]query.Value
	var outBytes int64
	chargeOutRow := func(row []query.Value) error {
		if budget != nil && budget.limit > 0 {
			rb := estimateRowBytes(row)
			if err := budget.addBytes(rb); err != nil {
				return err
			}
			outBytes += rb
		}
		return nil
	}
	keyBuf := make([]query.Value, k)
	// Prefix each spilled outer row with its k correlation key values so each
	// partition probe needs zero expression re-evaluation.
	combined := make([]query.Value, k+len(outerTbl.columns))
	outerRowWidth := len(outerTbl.columns)
	for i, row := range outerTbl.rows {
		if i&4095 == 0 {
			if err := ctx.Err(); err != nil {
				budget.releaseBytes(outBytes)
				return nil, err
			}
		}
		hasNull := false
		for j, ce := range outerCorrCEs {
			v, err := ce.eval(row)
			if err != nil {
				budget.releaseBytes(outBytes)
				return nil, err
			}
			if v.IsNullOrMissing() {
				hasNull = true
				break
			}
			keyBuf[j] = v
		}
		if hasNull {
			if negated {
				if err := chargeOutRow(row); err != nil {
					budget.releaseBytes(outBytes)
					return nil, err
				}
				outRows = append(outRows, row)
			}
			continue
		}
		h := query.HashValueTuple(keyBuf)
		p := int(h % uint64(numParts))
		// Fast skip when inner partition is completely empty.
		if innerStore.PartitionRecCount(p) == 0 {
			if negated {
				if err := chargeOutRow(row); err != nil {
					budget.releaseBytes(outBytes)
					return nil, err
				}
				outRows = append(outRows, row)
			}
			continue
		}
		copy(combined[:k], keyBuf)
		n := copy(combined[k:], row)
		for j := n; j < outerRowWidth; j++ {
			combined[k+j] = query.MissingValue()
		}
		if err := outerStore.Append(p, combined[:k+outerRowWidth]); err != nil {
			budget.releaseBytes(outBytes)
			return nil, err
		}
	}
	if err := outerStore.SealForRead(); err != nil {
		budget.releaseBytes(outBytes)
		return nil, err
	}

	var innerScratch, outerScratch []byte
	for p := 0; p < numParts; p++ {
		if err := ctx.Err(); err != nil {
			budget.releaseBytes(outBytes)
			return nil, err
		}
		if outerStore.PartitionRecCount(p) == 0 {
			outerStore.ReleasePartition(p)
			innerStore.ReleasePartition(p)
			continue
		}
		var partBytes int64
		keySet := make(map[uint64][][]query.Value)
		if err := innerStore.ForEachTuple(ctx, p, &innerScratch, func(key []query.Value) error {
			h := query.HashValueTuple(key)
			for _, existing := range keySet[h] {
				if valueTuplesEqual(existing, key) {
					return nil
				}
			}
			if budget != nil && budget.limit > 0 {
				delta := cb1b5ExistsEntryBytes + estimateRowBytes(key)
				if err := budget.addBytes(delta); err != nil {
					return err
				}
				partBytes += delta
			}
			keySet[h] = append(keySet[h], key)
			return nil
		}); err != nil {
			outerStore.ReleasePartition(p)
			innerStore.ReleasePartition(p)
			budget.releaseBytes(partBytes)
			budget.releaseBytes(outBytes)
			return nil, err
		}
		innerStore.ReleasePartition(p)

		err := outerStore.ForEachTuple(ctx, p, &outerScratch, func(rec []query.Value) error {
			if len(rec) < k {
				return fmt.Errorf("cb1b5: corrupt outer spill record width %d < %d", len(rec), k)
			}
			key := rec[:k]
			h := query.HashValueTuple(key)
			found := false
			for _, cand := range keySet[h] {
				if valueTuplesEqual(cand, key) {
					found = true
					break
				}
			}
			if found != negated {
				row := rec[k:]
				if err := chargeOutRow(row); err != nil {
					return err
				}
				outRows = append(outRows, row)
			}
			return nil
		})
		outerStore.ReleasePartition(p)
		budget.releaseBytes(partBytes)
		if err != nil {
			budget.releaseBytes(outBytes)
			return nil, err
		}
	}

	spilled := outerStore.SpilledBytes() + innerStore.SpilledBytes()
	if spilled > 0 {
		cb1b5ExistsSpillOps.Add(1)
		cb1b5ExistsSpillBytes.Add(spilled)
	}

	res := newMemTable(outerTbl.columns)
	res.inheritColumnMetadata(outerTbl)
	res.rows = outRows
	return res, nil
}

// cb1b5QueryExprEqual reports structural equality of two lowered query.Expr
// trees (rejecting CustomFunc pointers conservatively).
func cb1b5QueryExprEqual(a, b *query.Expr) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if a.Kind != b.Kind || a.CustomFunc != nil || b.CustomFunc != nil {
		return false
	}
	if a.Path != b.Path ||
		a.ParamIndex != b.ParamIndex ||
		a.BinOp != b.BinOp ||
		a.UnOp != b.UnOp ||
		a.Negated != b.Negated ||
		a.MatchArrayElem != b.MatchArrayElem ||
		a.MongoTypeBracket != b.MongoTypeBracket ||
		a.Pattern != b.Pattern ||
		a.CaseInsensitive != b.CaseInsensitive ||
		a.FuncName != b.FuncName {
		return false
	}
	if a.Kind == query.ExprLiteral {
		if a.Lit.Kind != b.Lit.Kind || a.Lit.Bool != b.Lit.Bool || a.Lit.I64 != b.Lit.I64 || a.Lit.U64 != b.Lit.U64 || math.Float64bits(a.Lit.F64) != math.Float64bits(b.Lit.F64) {
			return false
		}
		if len(a.Lit.Bytes) != len(b.Lit.Bytes) || string(a.Lit.Bytes) != string(b.Lit.Bytes) {
			return false
		}
		if len(a.Lit.Elems) != len(b.Lit.Elems) {
			return false
		}
		for i := range a.Lit.Elems {
			if !query.ValuesEqualForGroup(a.Lit.Elems[i], b.Lit.Elems[i], query.NullSemanticsSQL) {
				return false
			}
		}
	}
	if len(a.List) != len(b.List) {
		return false
	}
	for i := range a.List {
		if !query.ValuesEqualForGroup(a.List[i], b.List[i], query.NullSemanticsSQL) {
			return false
		}
	}
	if len(a.Args) != len(b.Args) {
		return false
	}
	for i := range a.Args {
		if !cb1b5QueryExprEqual(a.Args[i], b.Args[i]) {
			return false
		}
	}
	return cb1b5QueryExprEqual(a.Left, b.Left) &&
		cb1b5QueryExprEqual(a.Right, b.Right) &&
		cb1b5QueryExprEqual(a.Child, b.Child)
}

func cb1b5QueryExprHasRawDoc(e *query.Expr) bool {
	if e == nil {
		return false
	}
	if e.Kind == query.ExprFieldRef && (e.Path == "_doc" || e.Path == query.PrimaryRawDocField || e.Path == query.PrimaryRawBSONDocField) {
		return true
	}
	if cb1b5QueryExprHasRawDoc(e.Left) || cb1b5QueryExprHasRawDoc(e.Right) || cb1b5QueryExprHasRawDoc(e.Child) {
		return true
	}
	for _, a := range e.Args {
		if cb1b5QueryExprHasRawDoc(a) {
			return true
		}
	}
	return false
}

func cb1b5AnyBoolTrue(flags []bool) bool {
	for _, f := range flags {
		if f {
			return true
		}
	}
	return false
}

func cb1b5ASTExprHasJSONTextArrow(e Expr) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *JSONPathExpr:
		return n.AsText || cb1b5ASTExprHasJSONTextArrow(n.Target)
	case *BinaryExpr:
		return cb1b5ASTExprHasJSONTextArrow(n.Left) || cb1b5ASTExprHasJSONTextArrow(n.Right)
	case *UnaryExpr:
		return cb1b5ASTExprHasJSONTextArrow(n.Child)
	case *CastExpr:
		return cb1b5ASTExprHasJSONTextArrow(n.Expr)
	case *FuncExpr:
		for _, a := range n.Args {
			if cb1b5ASTExprHasJSONTextArrow(a) {
				return true
			}
		}
	case *CaseExpr:
		if cb1b5ASTExprHasJSONTextArrow(n.Operand) || cb1b5ASTExprHasJSONTextArrow(n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if cb1b5ASTExprHasJSONTextArrow(w.Cond) || cb1b5ASTExprHasJSONTextArrow(w.Result) {
				return true
			}
		}
	case *BetweenExpr:
		return cb1b5ASTExprHasJSONTextArrow(n.Child) || cb1b5ASTExprHasJSONTextArrow(n.Low) || cb1b5ASTExprHasJSONTextArrow(n.High)
	case *InExpr:
		if cb1b5ASTExprHasJSONTextArrow(n.Child) {
			return true
		}
		for _, item := range n.List {
			if cb1b5ASTExprHasJSONTextArrow(item) {
				return true
			}
		}
	case *LikeExpr:
		return cb1b5ASTExprHasJSONTextArrow(n.Child) || cb1b5ASTExprHasJSONTextArrow(n.Pattern)
	case *ArrayExpr:
		for _, el := range n.Elements {
			if cb1b5ASTExprHasJSONTextArrow(el) {
				return true
			}
		}
	case *SubscriptExpr:
		return cb1b5ASTExprHasJSONTextArrow(n.Target) || cb1b5ASTExprHasJSONTextArrow(n.Index)
	}
	return false
}

// cb1b5TryLowerDistinctToGroupBy lowers a safe, read-only, non-locking
// single-table SELECT DISTINCT query onto native columnar GroupBy so large
// DISTINCT scans avoid execColumnarRows full-row materialization.
func (c *selectCompiler) cb1b5TryLowerDistinctToGroupBy(plan *query.QueryPlan, postProject []query.NamedExpr) bool {
	if !c.stmt.Distinct || !plan.Distinct || plan.GroupBy != nil {
		return false
	}
	if c.hasAgg || len(c.stmt.GroupBy) > 0 || c.stmt.Having != nil {
		return false
	}
	if c.stmt.Unnest != nil || plan.Unnest != nil || c.stmt.Join != nil || plan.Lookup != nil {
		return false
	}
	if c.stmt.Locking != nil || c.docColIdx >= 0 || c.primaryGroupNeedsRawBSONDoc {
		return false
	}
	// Preserve O(K) PK point-lookup / PK-IN fast paths in sql/txn.go (which
	// skip point lookups whenever plan.GroupBy != nil).
	if c.stmt.Where != nil {
		var pointPKBuf [16]byte
		if _, hasPoint, err := extractPointIDPredicateForMetaInto(c.stmt.Where, c.params, c.meta, c.stmt.From.Name, c.stmt.From.Alias, &pointPKBuf); err == nil && hasPoint {
			return false
		}
		if in, ok := c.stmt.Where.(*InExpr); ok && !in.Negated && len(in.List) > 0 {
			scratch := acquirePointIDSetScratch()
			_, hasSet, err := extractPointIDSetPredicateForMetaWithScratch(c.stmt.Where, c.params, c.meta, c.stmt.From.Name, c.stmt.From.Alias, scratch)
			releasePointIDSetScratch(scratch)
			if err == nil && hasSet {
				return false
			}
		}
	}
	if c.textSearch != nil || c.vectorSearch != nil || plan.TextSearch != nil || plan.VectorSearch != nil || plan.HybridSearch != nil {
		return false
	}
	if cb1b5AnyBoolTrue(c.asTextCols) || cb1b5AnyBoolTrue(c.asJSONBCols) || cb1b5AnyBoolTrue(c.asPGArrayCols) || cb1b5AnyBoolTrue(c.decodedJSONCols) {
		return false
	}
	if len(postProject) == 0 || len(postProject) != len(c.outColumns) || len(c.joinExtracts) > 0 {
		return false
	}
	for _, item := range c.stmt.Select {
		if item.Star || cb1b5ASTExprHasJSONTextArrow(item.Expr) || exprIsVolatileForDecorrelate(item.Expr) {
			return false
		}
	}
	for _, ob := range c.stmt.OrderBy {
		if exprIsVolatileForDecorrelate(ob.Expr) {
			return false
		}
	}
	for _, pp := range postProject {
		if pp.Expr == nil || pp.Expr.CustomFunc != nil || cb1b5QueryExprHasRawDoc(pp.Expr) {
			return false
		}
	}

	// Build deduplicated GroupBy.Keys preserving order of first appearance.
	keys := make([]query.NamedExpr, 0, len(postProject))
	projKeyName := make([]string, len(postProject))
	for i, pp := range postProject {
		matched := ""
		for _, existing := range keys {
			if cb1b5QueryExprEqual(existing.Expr, pp.Expr) {
				matched = existing.Name
				break
			}
		}
		if matched == "" {
			matched = fmt.Sprintf("__grp_%d", len(keys))
			keys = append(keys, query.NamedExpr{Name: matched, Expr: pp.Expr})
		}
		projKeyName[i] = matched
	}

	// Every ORDER BY expression must match a projected SELECT item.
	orderKeyNames := make([]string, len(plan.OrderBy))
	for j, ob := range plan.OrderBy {
		if ob.Expr == nil {
			return false
		}
		matched := ""
		for i := range postProject {
			if (i < len(c.outColExprs) && ob.Expr == c.outColExprs[i]) || cb1b5QueryExprEqual(ob.Expr, postProject[i].Expr) {
				matched = projKeyName[i]
				break
			}
		}
		if matched == "" {
			return false
		}
		orderKeyNames[j] = matched
	}

	for i := range postProject {
		postProject[i].Expr = query.Field(projKeyName[i])
	}
	for j := range plan.OrderBy {
		kn := orderKeyNames[j]
		plan.OrderBy[j].Expr = query.Field(kn)
		plan.OrderBy[j].Field = kn
	}
	plan.GroupBy = &query.GroupBySpec{Keys: keys}
	plan.PostProject = postProject
	plan.Distinct = false
	cb1b5SelectDistinctLowerOps.Add(1)
	return true
}

// cb1b5EvalCTEScalarAggDirect computes a correlated scalar aggregate over a CTE
// in a single streaming pass reusing windowAggAcc, avoiding copying/filtering
// the entire CTE slice (e.g. q076's 200M-row ur -> <= 10K RegionIDs).
func (ec *extendedExecCtx) cb1b5EvalCTEScalarAggDirect(
	sub *SelectStmt,
	cte *memTable,
	innerOnly []Expr,
	innerCorrExprs []Expr,
	outerCorrExprs []Expr,
	aggFn *FuncExpr,
	emptyVal query.Value,
	outerDomainPreds []Expr,
) (*resolvedScalarAggSubqueryExpr, bool, bool, error) {
	if cte == nil || sub == nil || aggFn == nil || aggFn.Distinct {
		return nil, false, false, nil
	}
	if sub.Join != nil || len(sub.ExtraJoins) > 0 || sub.From.Subquery != nil || sub.From.TableFunc != nil || sub.Unnest != nil || len(sub.With) > 0 {
		return nil, false, false, nil
	}
	switch aggFn.Name {
	case "COUNT", "SUM", "AVG", "MIN", "MAX":
	default:
		return nil, false, false, nil
	}
	if !aggFn.Star && len(aggFn.Args) != 1 {
		return nil, false, false, nil
	}

	alias := sub.From.Alias
	if alias == "" {
		alias = sub.From.Name
	}
	src := cte.cloneWithAlias(alias, sub.From.Name)
	src.databaseName = DatabaseNameFromContext(ec.ctx)
	src.catalogCtx = ec.ctx
	src.sessionLookup = SessionParamLookupFromContext(ec.ctx)
	if !aggFn.Star && (aggFn.Name == "MIN" || aggFn.Name == "MAX") && exprHasMixedJSON(aggFn.Args[0], src.isDecodedJSONIdent) {
		return nil, false, false, nil
	}

	isUUID := false
	if (aggFn.Name == "MIN" || aggFn.Name == "MAX") && len(aggFn.Args) == 1 {
		if id, ok := aggFn.Args[0].(*IdentExpr); ok {
			if slot, _, found := src.resolveIdent(id); found && slot < len(src.scalarTypes) && isUUIDDeclaredType(src.scalarTypes[slot]) {
				isUUID = true
			}
		}
	}

	keyCEs := make([]*compiledMemExpr, len(innerCorrExprs))
	for i, ie := range innerCorrExprs {
		ce, err := compileMemExpr(ie, src, ec.params)
		if err != nil {
			return nil, false, false, nil
		}
		keyCEs[i] = ce
	}

	var whereCE *compiledMemExpr
	var filterConj []Expr
	filterConj = append(filterConj, innerOnly...)
	filterConj = append(filterConj, outerDomainPreds...)
	if len(filterConj) > 0 {
		var err error
		whereCE, err = compileMemExpr(combineAndConjuncts(filterConj), src, ec.params)
		if err != nil {
			return nil, false, false, nil
		}
	}

	var argCE *compiledMemExpr
	if !aggFn.Star {
		var err error
		argCE, err = compileMemExpr(aggFn.Args[0], src, ec.params)
		if err != nil {
			return nil, false, false, nil
		}
	}

	k := len(keyCEs)
	valSize := int64(80)
	if k == 1 {
		intAccs := make(map[int64]*windowAggAcc)
		var intAccsBytes int64
		allInt64 := true
		for i, row := range src.rows {
			if i&4095 == 0 {
				if err := ec.ctx.Err(); err != nil {
					ec.budget.releaseBytes(intAccsBytes)
					return nil, false, true, err
				}
			}
			if whereCE != nil {
				ok, err := whereCE.evalBool(row)
				if err != nil {
					ec.budget.releaseBytes(intAccsBytes)
					return nil, false, true, err
				}
				if !ok {
					continue
				}
			}
			kv, err := keyCEs[0].eval(row)
			if err != nil {
				ec.budget.releaseBytes(intAccsBytes)
				return nil, false, true, err
			}
			if kv.IsNullOrMissing() {
				continue
			}
			if kv.Kind != query.KindInt64 {
				allInt64 = false
				break
			}
			var av query.Value
			if !aggFn.Star {
				av, err = argCE.eval(row)
				if err != nil {
					ec.budget.releaseBytes(intAccsBytes)
					return nil, false, true, err
				}
			}
			acc, exists := intAccs[kv.I64]
			if !exists {
				delta := 8 + valSize + 32
				if err := ec.budget.addBytes(delta); err != nil {
					ec.budget.releaseBytes(intAccsBytes)
					return nil, false, true, err
				}
				intAccsBytes += delta
				acc = &windowAggAcc{op: aggFn.Name, star: aggFn.Star}
				intAccs[kv.I64] = acc
			}
			acc.add(av)
		}
		if allInt64 {
			m := make(map[int64]query.Value, len(intAccs))
			for key, acc := range intAccs {
				m[key] = acc.result()
			}
			cb1b5CTEScalarAggDirectOps.Add(1)
			return &resolvedScalarAggSubqueryExpr{
				OuterExprs: outerCorrExprs,
				Int64Map:   m,
				EmptyVal:   emptyVal,
			}, isUUID, true, nil
		}
		ec.budget.releaseBytes(intAccsBytes)
	}

	type genEntry struct {
		key []query.Value
		acc windowAggAcc
	}
	genMap := make(map[uint64][]genEntry)
	keyBuf := make([]query.Value, k)
	for i, row := range src.rows {
		if i&4095 == 0 {
			if err := ec.ctx.Err(); err != nil {
				return nil, false, true, err
			}
		}
		if whereCE != nil {
			ok, err := whereCE.evalBool(row)
			if err != nil {
				return nil, false, true, err
			}
			if !ok {
				continue
			}
		}
		hasNull := false
		for j, ce := range keyCEs {
			kv, err := ce.eval(row)
			if err != nil {
				return nil, false, true, err
			}
			if kv.IsNullOrMissing() {
				hasNull = true
				break
			}
			keyBuf[j] = kv
		}
		if hasNull {
			continue
		}
		var av query.Value
		if !aggFn.Star {
			var err error
			av, err = argCE.eval(row)
			if err != nil {
				return nil, false, true, err
			}
		}
		h := query.HashValueTuple(keyBuf)
		bucket := genMap[h]
		found := -1
		for idx := range bucket {
			if valueTuplesEqual(bucket[idx].key, keyBuf) {
				found = idx
				break
			}
		}
		if found >= 0 {
			bucket[found].acc.add(av)
			continue
		}
		if err := ec.budget.addBytes(int64(k)*valSize + 96); err != nil {
			return nil, false, true, err
		}
		kCopy := make([]query.Value, k)
		copy(kCopy, keyBuf)
		ent := genEntry{key: kCopy, acc: windowAggAcc{op: aggFn.Name, star: aggFn.Star}}
		ent.acc.add(av)
		genMap[h] = append(bucket, ent)
	}

	vm := make(map[uint64][]scalarAggEntry, len(genMap))
	for h, bucket := range genMap {
		out := make([]scalarAggEntry, len(bucket))
		for i := range bucket {
			out[i] = scalarAggEntry{key: bucket[i].key, val: bucket[i].acc.result()}
		}
		vm[h] = out
	}
	cb1b5CTEScalarAggDirectOps.Add(1)
	return &resolvedScalarAggSubqueryExpr{
		OuterExprs: outerCorrExprs,
		ValMap:     vm,
		EmptyVal:   emptyVal,
	}, isUUID, true, nil
}

// cb1b5RewriteSmallScalarAggConjunctToNative rewrites a top-level AND WHERE
// conjunct of the form `<lhs> = <resolvedScalarAgg>` (or reversed) into a
// pure native OR expression when the decorrelated map is tiny (<= 64 entries)
// and emptyVal is NULL (e.g. q031 after IN (LIMIT 5) propagation), allowing
// evalNativeSelect to scan only the matching keys with zero memTable load.
func cb1b5RewriteSmallScalarAggConjunctToNative(bin *BinaryExpr, agg *resolvedScalarAggSubqueryExpr, lhs Expr, outerUUIDCol func(*IdentExpr) bool) (Expr, bool) {
	if bin == nil || bin.Op != query.OpEq || agg == nil {
		return nil, false
	}
	if len(agg.OuterExprs) != 1 || !agg.EmptyVal.IsNullOrMissing() {
		return nil, false
	}
	if !isNativePushdownOuterExpr(lhs) || !isNativePushdownOuterExpr(agg.OuterExprs[0]) {
		return nil, false
	}
	keyExpr := agg.OuterExprs[0]
	if isUUIDExpr(outerUUIDCol, keyExpr) || isUUIDExpr(outerUUIDCol, lhs) {
		return nil, false
	}
	var branches []Expr
	if agg.Int64Map != nil {
		if len(agg.Int64Map) > cb1b5MaxSmallScalarAgg {
			return nil, false
		}
		keys := make([]int64, 0, len(agg.Int64Map))
		for k := range agg.Int64Map {
			keys = append(keys, k)
		}
		sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
		branches = make([]Expr, 0, len(keys))
		for _, k := range keys {
			v := agg.Int64Map[k]
			if v.IsNullOrMissing() {
				continue
			}
			if !isNativeInListScalarValue(v) {
				return nil, false
			}
			branches = append(branches, &BinaryExpr{
				Op:    query.OpAnd,
				Left:  &BinaryExpr{Op: query.OpEq, Left: keyExpr, Right: &LiteralExpr{Val: query.Int64Value(k)}},
				Right: &BinaryExpr{Op: query.OpEq, Left: lhs, Right: &LiteralExpr{Val: v}},
			})
		}
	} else {
		var ents []scalarAggEntry
		for _, bucket := range agg.ValMap {
			if len(ents)+len(bucket) > cb1b5MaxSmallScalarAgg {
				return nil, false
			}
			ents = append(ents, bucket...)
		}
		sort.Slice(ents, func(i, j int) bool {
			if len(ents[i].key) != 1 || len(ents[j].key) != 1 {
				return len(ents[i].key) < len(ents[j].key)
			}
			if cmp, ok := query.CompareValues(ents[i].key[0], ents[j].key[0], query.NullSemanticsSQL); ok && cmp != 0 {
				return cmp < 0
			}
			if cmp, ok := query.CompareValues(ents[i].val, ents[j].val, query.NullSemanticsSQL); ok {
				return cmp < 0
			}
			return false
		})
		branches = make([]Expr, 0, len(ents))
		for _, ent := range ents {
			if len(ent.key) != 1 || ent.key[0].IsNullOrMissing() || !isNativeInListScalarValue(ent.key[0]) {
				return nil, false
			}
			if ent.val.IsNullOrMissing() {
				continue
			}
			if !isNativeInListScalarValue(ent.val) {
				return nil, false
			}
			branches = append(branches, &BinaryExpr{
				Op:    query.OpAnd,
				Left:  &BinaryExpr{Op: query.OpEq, Left: keyExpr, Right: &LiteralExpr{Val: ent.key[0]}},
				Right: &BinaryExpr{Op: query.OpEq, Left: lhs, Right: &LiteralExpr{Val: ent.val}},
			})
		}
	}
	if len(branches) == 0 {
		return &LiteralExpr{Val: query.BoolValue(false)}, true
	}
	cur := branches[0]
	for _, b := range branches[1:] {
		cur = &BinaryExpr{Op: query.OpOr, Left: cur, Right: b}
	}
	return cur, true
}
