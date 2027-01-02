package sql

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"sync/atomic"

	"treedb.dev/collections"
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

	// CB1B-10 budgeted outer-domain ExprInList caps (replaces the fixed 8192 cliff
	// with memory-budgeted colPredIntIn / colPredDictIn pushdown).
	cb1b10MaxOuterDomainInValsCap = 1 << 20    // 1,048,576 distinct scalar keys max
	cb1b10OuterDomainEntryBytes   = int64(128) // conservative AST + colPredIntIn map slot cost
	cb1b10MaxOuterDomainBudget    = int64(128 << 20)
)

// Atomic telemetry counters for whitebox verification in tests (zero-alloc).
var (
	cb1b5SetOpSpillOps              atomic.Int64
	cb1b5SetOpSpillBytes            atomic.Int64
	cb1b5ExistsSpillOps             atomic.Int64
	cb1b5ExistsSpillBytes           atomic.Int64
	cb1b5OuterDomainPushdownOps     atomic.Int64
	cb1b5CTEScalarAggDirectOps      atomic.Int64
	cb1b5SelectDistinctLowerOps     atomic.Int64
	cb1b10OuterDomainInListOps      atomic.Int64
	cb1b10OuterDomainInListOver8192 atomic.Int64
	cb1b10CompositeExistsPrefilters atomic.Int64
	cb1b10InnerCorrKeysSpillOps     atomic.Int64
	cb1b10SelfCTEScalarAggStreamOps atomic.Int64
)

func init() {
	tryEvalSelfCTEScalarAggHook = func(ec *extendedExecCtx, stmt *SelectStmt, outer *outerScope) (*memTable, bool, error) {
		return ec.cb1b10TryEvalSelfCTEScalarAgg(stmt, outer, false, nil)
	}
}

// cb1b5OuterDomainInLimits returns the memory-budgeted maximum number of distinct
// scalar IN-list keys and string payload bytes for outer-driven columnar semi/anti
// filter pushdown (query/exec_columnar_filter.go colPredIntIn / colPredDictIn).
func cb1b5OuterDomainInLimits(budget *memBudget) (maxVals int, maxStrBytes int64) {
	if budget == nil || budget.limit <= 0 {
		return cb1b10MaxOuterDomainInValsCap, 32 << 20
	}
	rem := budget.limit - budget.used
	if rem <= 0 {
		return 0, 0
	}
	domBudget := rem / 8
	if domBudget > cb1b10MaxOuterDomainBudget {
		domBudget = cb1b10MaxOuterDomainBudget
	}
	maxVals = int(domBudget / cb1b10OuterDomainEntryBytes)
	if maxVals > cb1b10MaxOuterDomainInValsCap {
		maxVals = cb1b10MaxOuterDomainInValsCap
	}
	maxStrBytes = domBudget / 2
	return maxVals, maxStrBytes
}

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
	byCol        map[string][]cb1b5OuterDomainConstraint
	budget       *memBudget
	chargedBytes int64
}

func (d *cb1b5OuterDomain) chargeBytes(b *memBudget, delta int64) error {
	if d == nil || b == nil || b.limit <= 0 || delta <= 0 {
		return nil
	}
	if err := b.addBytes(delta); err != nil {
		b.releaseBytes(delta)
		return err
	}
	d.budget = b
	d.chargedBytes += delta
	return nil
}

func (d *cb1b5OuterDomain) Release() {
	if d == nil {
		return
	}
	if d.chargedBytes > 0 && d.budget != nil {
		d.budget.releaseBytes(d.chargedBytes)
		d.chargedBytes = 0
	}
	d.budget = nil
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
	return cb1b5SpillExistsSemiJoinFromStore(ctx, outerTbl, outerCorrCEs, innerStore, k, negated, budget)
}

// cb1b5SpillExistsSemiJoinFromStore probes outerTbl against an already-sealed
// hash-partitioned inner key store (partitioned by HashValueTuple(key) % numParts).
func cb1b5SpillExistsSemiJoinFromStore(
	ctx context.Context,
	outerTbl *memTable,
	outerCorrCEs []*compiledMemExpr,
	innerStore *cb1b5TupleSpill,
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
	numParts := innerStore.numParts
	_, maxOpen, chunkTarget := cb1b5SpillParamsForBudget(spillMaxMem)
	if maxOpen > numParts {
		maxOpen = numParts
	}

	outerStore := cb1b5NewTupleSpillWithBudget(numParts, maxOpen, chunkTarget, spillMaxMem, "treedb-cb1b5-exists-o-*")
	defer outerStore.Close()

	// Stream outer rows: rows with any NULL correlation key bypass partitioning
	// directly (they can never match: drop for EXISTS, keep for NOT EXISTS).
	var outRows [][]query.Value
	var outBytes int64
	chargeOutRow := func(row []query.Value) error {
		if budget != nil && budget.limit > 0 {
			rb := estimateRowBytes(row)
			if err := budget.addBytes(rb); err != nil {
				budget.releaseBytes(rb)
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
					budget.releaseBytes(delta)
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

// cb1b5CloneValueOwned returns a detached copy of v whose backing byte slice /
// compound payloads do not alias reusable executor scratch buffers.
func cb1b5CloneValueOwned(v query.Value) query.Value {
	return query.CloneValueOwned(v)
}

func cb1b5ExtractNativeRow(r query.Row, cs *CompiledSelect, ncols int) []query.Value {
	row := make([]query.Value, ncols)
	if cs != nil && len(cs.JoinExtracts) > 0 {
		for _, je := range cs.JoinExtracts {
			if je.OutColIdx >= len(row) {
				continue
			}
			var v query.Value
			if je.SourceColIdx >= 0 && je.SourceColIdx < len(r.Values) {
				v = r.Values[je.SourceColIdx]
			}
			if je.Field != "" {
				v = lookupObjectPath(v, je.Field)
			}
			row[je.OutColIdx] = cb1b5CloneValueOwned(v)
		}
		return row
	}
	for i := range row {
		if i < len(r.Values) {
			row[i] = cb1b5CloneValueOwned(r.Values[i])
		} else {
			row[i] = query.NullValue()
		}
	}
	return row
}

// cb1b5EvalInnerCorrKeysSpillable evaluates the inner correlation key GROUP BY
// via query.GroupRowSink, spilling directly to a hash-partitioned cb1b5TupleSpill
// (internal/queryspill.Store) if the distinct key set exceeds the remaining SQL
// memory trigger. Falls back to cb1b5EvalInnerCorrKeys for non-columnar or
// non-spill-eligible inputs. Caller must Close() the returned store when non-nil.
func (ec *extendedExecCtx) cb1b5EvalInnerCorrKeysSpillable(
	sub *SelectStmt,
	innerOnly, innerCorrExprs, domainPreds []Expr,
) (*memTable, *cb1b5TupleSpill, error) {
	if ec.budget == nil || ec.budget.limit < cb1b5MinSpillBudgetBytes || sub == nil {
		tbl, err := ec.cb1b5EvalInnerCorrKeys(sub, innerOnly, innerCorrExprs, domainPreds)
		return tbl, nil, err
	}
	if sub.From.Name == "" || sub.From.Subquery != nil || sub.From.TableFunc != nil ||
		sub.Join != nil || len(sub.ExtraJoins) > 0 || sub.Unnest != nil || len(sub.With) > 0 {
		tbl, err := ec.cb1b5EvalInnerCorrKeys(sub, innerOnly, innerCorrExprs, domainPreds)
		return tbl, nil, err
	}
	if ec.activeSpilledCTE(sub.From.Name) != nil {
		tbl, err := ec.cb1b5EvalInnerCorrKeys(sub, innerOnly, innerCorrExprs, domainPreds)
		return tbl, nil, err
	}
	if cteTbl, isCTE := ec.ctes[sub.From.Name]; isCTE {
		if len(sub.From.ColumnAliases) > 0 || sub.From.Lateral {
			tbl, err := ec.cb1b5EvalInnerCorrKeys(sub, innerOnly, innerCorrExprs, domainPreds)
			return tbl, nil, err
		}
		if cteTbl == nil || len(cteTbl.rows) == 0 {
			return newMemTable(make([]string, len(innerCorrExprs))), nil, nil
		}
		if len(cteTbl.recordSlots) > 0 || len(cteTbl.syntheticDocSlots) > 0 || len(cteTbl.syntheticBSONDocSlots) > 0 {
			tbl, err := ec.cb1b5EvalInnerCorrKeys(sub, innerOnly, innerCorrExprs, domainPreds)
			return tbl, nil, err
		}
		// Stream in-memory CTE inner rows directly into a budgeted buffer or
		// hash-partitioned cb1b5TupleSpill (internal/queryspill.Store) so
		// large CTE self-EXISTS/NOT EXISTS (e.g., q027 `d`) never duplicates
		// the full CTE via ec.evalSelect and never OOMs near ec.budget.limit.
		aliasedInner := cteTbl.cloneWithAlias(sub.From.Alias, sub.From.Name)
		aliasedInner.databaseName = DatabaseNameFromContext(ec.ctx)
		aliasedInner.catalogCtx = ec.ctx
		aliasedInner.sessionLookup = SessionParamLookupFromContext(ec.ctx)
		var innerFilterCE *compiledMemExpr
		var filterConjs []Expr
		if len(innerOnly) > 0 {
			filterConjs = append(filterConjs, innerOnly...)
		}
		if len(domainPreds) > 0 {
			filterConjs = append(filterConjs, domainPreds...)
		}
		if len(filterConjs) > 0 {
			ce, cErr := compileMemExpr(combineAndConjuncts(filterConjs), aliasedInner, ec.params)
			if cErr != nil {
				tbl, err := ec.cb1b5EvalInnerCorrKeys(sub, innerOnly, innerCorrExprs, domainPreds)
				return tbl, nil, err
			}
			innerFilterCE = ce
		}
		k := len(innerCorrExprs)
		corrCEs := make([]*compiledMemExpr, k)
		cols := make([]string, k)
		for i, ie := range innerCorrExprs {
			ce, cErr := compileMemExpr(ie, aliasedInner, ec.params)
			if cErr != nil {
				tbl, err := ec.cb1b5EvalInnerCorrKeys(sub, innerOnly, innerCorrExprs, domainPreds)
				return tbl, nil, err
			}
			corrCEs[i] = ce
			cols[i] = fmt.Sprintf("__corr_%d", i)
		}
		rem := ec.budget.limit - ec.budget.used
		if rem < cb1b5MinSpillChunkBytes*4 {
			// Extremely tight remaining headroom: hand off directly to spilled
			// CTE NOT EXISTS fallback (or let caller's budget fallback trigger).
			return nil, nil, fmt.Errorf("%w: query memory limit exceeded (%d > %d bytes)", query.ErrMemoryLimitExceeded, ec.budget.used, ec.budget.limit)
		}
		spillTrigger := rem / 4
		if spillTrigger < 24<<10 {
			spillTrigger = 24 << 10
		}
		if spillTrigger > rem/2 {
			spillTrigger = rem / 2
		}
		numParts, maxOpen, chunkTarget := cb1b5SpillParamsForBudget(rem / 2)
		var (
			bufRows    [][]query.Value
			bufBytes   int64
			seenBytes  int64
			seen       = make(map[uint64][]int)
			spillStore *cb1b5TupleSpill
		)
		releaseBuf := func() {
			if bufBytes > 0 {
				ec.budget.releaseBytes(bufBytes)
				bufBytes = 0
			}
			if seenBytes > 0 {
				ec.budget.releaseBytes(seenBytes)
				seenBytes = 0
			}
			bufRows = nil
			seen = nil
		}
		activateSpill := func() error {
			st := cb1b5NewTupleSpillWithBudget(numParts, maxOpen, chunkTarget, rem/2, "treedb-cb1b10-inner-keys-*")
			for _, br := range bufRows {
				part := int(query.HashValueTuple(br) % uint64(numParts))
				if err := st.Append(part, br); err != nil {
					st.Close()
					return err
				}
			}
			releaseBuf()
			spillStore = st
			return nil
		}
		keyBuf := make([]query.Value, k)
		for i, row := range cteTbl.rows {
			if i&4095 == 0 {
				if err := ec.ctx.Err(); err != nil {
					releaseBuf()
					if spillStore != nil {
						spillStore.Close()
					}
					return nil, nil, err
				}
			}
			if innerFilterCE != nil {
				okF, fErr := innerFilterCE.evalBool(row)
				if fErr != nil {
					releaseBuf()
					if spillStore != nil {
						spillStore.Close()
					}
					return nil, nil, fErr
				}
				if !okF {
					continue
				}
			}
			hasNull := false
			for j, ce := range corrCEs {
				v, vErr := ce.eval(row)
				if vErr != nil {
					releaseBuf()
					if spillStore != nil {
						spillStore.Close()
					}
					return nil, nil, vErr
				}
				if v.IsNullOrMissing() {
					hasNull = true
					break
				}
				keyBuf[j] = v
			}
			if hasNull {
				continue
			}
			h := query.HashValueTuple(keyBuf)
			if spillStore != nil {
				part := int(h % uint64(numParts))
				if err := spillStore.Append(part, keyBuf); err != nil {
					spillStore.Close()
					return nil, nil, err
				}
				continue
			}
			// Deduplicate retained distinct correlation tuples in memory before
			// triggering a spill, matching the GROUP BY fallback cardinality.
			dup := false
			for _, idx := range seen[h] {
				if valueTuplesEqual(bufRows[idx], keyBuf) {
					dup = true
					break
				}
			}
			if dup {
				continue
			}
			tup := make([]query.Value, k)
			for j := range keyBuf {
				tup[j] = cb1b5CloneValueOwned(keyBuf[j])
			}
			rowCost := estimateRowBytes(tup)
			seenCost := int64(24)
			if len(seen[h]) == 0 {
				seenCost += 32
			}
			totalCost := rowCost + seenCost
			if bufBytes+seenBytes+totalCost > spillTrigger {
				if err := activateSpill(); err != nil {
					releaseBuf()
					return nil, nil, err
				}
				part := int(h % uint64(numParts))
				if err := spillStore.Append(part, tup); err != nil {
					spillStore.Close()
					return nil, nil, err
				}
				continue
			}
			if bErr := ec.budget.addBytes(totalCost); bErr != nil {
				ec.budget.releaseBytes(totalCost)
				if errors.Is(bErr, query.ErrMemoryLimitExceeded) {
					if err := activateSpill(); err != nil {
						releaseBuf()
						return nil, nil, err
					}
					part := int(h % uint64(numParts))
					if err := spillStore.Append(part, tup); err != nil {
						spillStore.Close()
						return nil, nil, err
					}
					continue
				}
				releaseBuf()
				return nil, nil, bErr
			}
			bufBytes += rowCost
			seenBytes += seenCost
			idx := len(bufRows)
			bufRows = append(bufRows, tup)
			seen[h] = append(seen[h], idx)
		}
		if spillStore != nil {
			if err := spillStore.SealForRead(); err != nil {
				spillStore.Close()
				return nil, nil, err
			}
			cb1b10InnerCorrKeysSpillOps.Add(1)
			return nil, spillStore, nil
		}
		if seenBytes > 0 {
			ec.budget.releaseBytes(seenBytes)
			seenBytes = 0
		}
		seen = nil
		out := newMemTable(cols)
		out.rows = bufRows
		return out, nil, nil
	}

	k := len(innerCorrExprs)
	innerProj := make([]SelectItem, k)
	innerGroupBy := make([]Expr, k)
	whereConj := make([]Expr, 0, len(innerOnly)+len(domainPreds)+k)
	whereConj = append(whereConj, innerOnly...)
	whereConj = append(whereConj, domainPreds...)
	for i, ie := range innerCorrExprs {
		innerProj[i] = SelectItem{Expr: ie, Alias: fmt.Sprintf("__corr_%d", i)}
		innerGroupBy[i] = &LiteralExpr{Val: query.Int64Value(int64(i + 1))}
		whereConj = append(whereConj, &UnaryExpr{Op: query.OpIsNotNull, Child: ie})
	}
	innerCopy := *sub
	innerCopy.Select = innerProj
	innerCopy.Where = combineAndConjuncts(whereConj)
	innerCopy.GroupBy = innerGroupBy
	innerCopy.Having = nil
	innerCopy.OrderBy = nil

	selIsPart, pErr := selectInvolvesPartitionedParent(ec.mgr, &innerCopy)
	if pErr != nil || selIsPart {
		tbl, err := ec.cb1b5EvalInnerCorrKeys(sub, innerOnly, innerCorrExprs, domainPreds)
		return tbl, nil, err
	}
	col, err := ec.mgr.OpenCollection(innerCopy.From.Name)
	if err != nil {
		tbl, err := ec.cb1b5EvalInnerCorrKeys(sub, innerOnly, innerCorrExprs, domainPreds)
		return tbl, nil, err
	}
	meta := col.Meta()
	if meta.Options.ColumnStore == nil || !meta.Options.ColumnStore.Enabled ||
		meta.Options.DocumentFormat == collections.DocumentFormatBSON ||
		selectHasMixedJSONWithLookup(&innerCopy, meta, nil) {
		tbl, err := ec.cb1b5EvalInnerCorrKeys(sub, innerOnly, innerCorrExprs, domainPreds)
		return tbl, nil, err
	}

	rem := ec.budget.limit - ec.budget.used
	if rem < cb1b5MinSpillBudgetBytes/2 {
		tbl, err := ec.cb1b5EvalInnerCorrKeys(sub, innerOnly, innerCorrExprs, domainPreds)
		return tbl, nil, err
	}
	nativeBudget := rem / 2
	sinkBudget := rem - nativeBudget
	spillTrigger := sinkBudget / 3
	if spillTrigger < 24<<10 {
		spillTrigger = 24 << 10
	}
	if spillTrigger > sinkBudget/2 {
		spillTrigger = sinkBudget / 2
	}
	numParts, maxOpen, chunkTarget := cb1b5SpillParamsForBudget(sinkBudget)

	var (
		cs         *CompiledSelect
		sinkCalled bool
		bufRows    [][]query.Value
		bufBytes   int64
		spillStore *cb1b5TupleSpill
	)
	releaseBuf := func() {
		if bufBytes > 0 {
			ec.budget.releaseBytes(bufBytes)
			bufBytes = 0
		}
		bufRows = nil
	}
	cleanupOnErr := func() {
		releaseBuf()
		if spillStore != nil {
			spillStore.Close()
			spillStore = nil
		}
	}

	ingestRow := func(row []query.Value) error {
		if len(row) < k {
			return nil
		}
		key := row[:k:k]
		for j := 0; j < k; j++ {
			if key[j].IsNullOrMissing() {
				return nil
			}
		}
		if spillStore == nil {
			rb := estimateRowBytes(key)
			if bufBytes+rb > spillTrigger {
				st := cb1b5NewTupleSpillWithBudget(numParts, maxOpen, chunkTarget, sinkBudget, "treedb-cb1b10-inner-keys-*")
				for _, prev := range bufRows {
					h := query.HashValueTuple(prev)
					if err := st.Append(int(h%uint64(numParts)), prev); err != nil {
						st.Close()
						return err
					}
				}
				releaseBuf()
				spillStore = st
			} else {
				if err := ec.budget.addBytes(rb); err != nil {
					ec.budget.releaseBytes(rb)
					return err
				}
				bufBytes += rb
				bufRows = append(bufRows, key)
				return nil
			}
		}
		h := query.HashValueTuple(key)
		return spillStore.Append(int(h%uint64(numParts)), key)
	}

	origCtx := ec.ctx
	execCtx := cb1b5ClearOuterDomain(origCtx)
	opts := ec.opts
	opts.NullSemantics = query.NullSemanticsSQL
	opts.MaxMemoryBytes = nativeBudget
	opts.MaxResultBytes = 0
	opts.OmitRowID = true
	opts.SkipOrderByDocIDTieBreak = true
	opts.GroupRowSink = func(r query.Row) error {
		sinkCalled = true
		return ingestRow(cb1b5ExtractNativeRow(r, cs, k))
	}

	cs, err = compileSelectWithContext(execCtx, col, ec.mgr, &innerCopy, ec.params, opts, DatabaseNameFromContext(execCtx))
	if err != nil {
		if errors.Is(err, ErrUnsupportedSQL) || errors.Is(err, query.ErrUnsupportedPlan) {
			tbl, fbErr := ec.cb1b5EvalInnerCorrKeys(sub, innerOnly, innerCorrExprs, domainPreds)
			return tbl, nil, fbErr
		}
		return nil, nil, err
	}
	if cs.LimitZero {
		cols := make([]string, k)
		for i := range cols {
			cols[i] = fmt.Sprintf("__corr_%d", i)
		}
		return newMemTable(cols), nil, nil
	}

	var nativeReserved int64
	releaseNative := func() {
		if nativeReserved > 0 {
			ec.budget.releaseBytes(nativeReserved)
			nativeReserved = 0
		}
	}
	if nativeBudget > 0 {
		if rErr := ec.budget.addBytes(nativeBudget); rErr != nil {
			ec.budget.releaseBytes(nativeBudget)
			return nil, nil, rErr
		}
		nativeReserved = nativeBudget
	}
	defer releaseNative()

	res, err := cs.Plan.Execute(execCtx)
	if err != nil {
		cleanupOnErr()
		return nil, nil, err
	}
	if !sinkCalled {
		for _, r := range res.Rows {
			if err := ingestRow(cb1b5ExtractNativeRow(r, cs, k)); err != nil {
				cleanupOnErr()
				return nil, nil, err
			}
		}
		res.Rows = nil
	}
	releaseNative()

	if spillStore != nil {
		if err := spillStore.SealForRead(); err != nil {
			spillStore.Close()
			return nil, nil, err
		}
		cb1b10InnerCorrKeysSpillOps.Add(1)
		return nil, spillStore, nil
	}

	cols := cs.Columns
	if len(cols) != k {
		cols = make([]string, k)
		for i := range cols {
			cols[i] = fmt.Sprintf("__corr_%d", i)
		}
	}
	tbl := newMemTable(cols)
	tbl.rows = bufRows
	return tbl, nil, nil
}

// cb1b10TryEvalSelfCTEScalarAgg streams a single self-referenced CTE defined by
// a columnar GROUP BY through query.GroupRowSink into internal/queryspill.Store
// partitioned on the correlation key, computes per-partition correlated scalar
// aggregates (COUNT/SUM/AVG/MIN/MAX) via windowAggAcc, and evaluates the outer
// WHERE + optional ORDER BY ... LIMIT Top-K with bounded RAM — eliminating eager
// ec.ctes[name] materialization on queries like ClickBench q076.
func (ec *extendedExecCtx) cb1b10TryEvalSelfCTEScalarAgg(
	stmt *SelectStmt,
	outer *outerScope,
	zeroRowMode bool,
	rnHint *rowNumberTopKHint,
) (*memTable, bool, error) {
	if outer != nil || zeroRowMode || ec == nil || ec.loadTable != nil || stmt == nil {
		return nil, false, nil
	}
	if ec.budget == nil || ec.budget.limit < cb1b5MinSpillBudgetBytes {
		return nil, false, nil
	}
	if len(stmt.With) != 1 || stmt.With[0] == nil || stmt.With[0].Query == nil {
		return nil, false, nil
	}
	cte := stmt.With[0]
	if stmt.Join != nil || len(stmt.ExtraJoins) > 0 || stmt.Unnest != nil ||
		stmt.setOp != nil || stmt.recursive != nil || stmt.Values != nil || stmt.Locking != nil {
		return nil, false, nil
	}
	if stmt.From.Subquery != nil || stmt.From.TableFunc != nil || stmt.From.Lateral ||
		len(stmt.From.ColumnAliases) > 0 || stmt.From.Name != cte.Name || stmt.Where == nil {
		return nil, false, nil
	}
	// Outer SELECT/GROUP BY/HAVING/ORDER BY must not contain subqueries or
	// window functions (avoiding window fast paths bypassing cb1b5WithBoundFrom).
	for _, item := range stmt.Select {
		if !item.Star && (exprHasSubquery(item.Expr) || exprHasInSubquery(item.Expr) || exprContainsWindow(item.Expr)) {
			return nil, false, nil
		}
	}
	for _, g := range stmt.GroupBy {
		if exprHasSubquery(g) || exprHasInSubquery(g) || exprContainsWindow(g) {
			return nil, false, nil
		}
	}
	if exprHasSubquery(stmt.Having) || exprHasInSubquery(stmt.Having) || exprContainsWindow(stmt.Having) {
		return nil, false, nil
	}
	for _, ob := range stmt.OrderBy {
		if exprHasSubquery(ob.Expr) || exprHasInSubquery(ob.Expr) || exprContainsWindow(ob.Expr) {
			return nil, false, nil
		}
	}

	// Verify CTE query is an eligible single-table native columnar GROUP BY.
	cteQ := cte.Query
	if len(cteQ.With) > 0 || cteQ.Join != nil || len(cteQ.ExtraJoins) > 0 ||
		cteQ.From.Subquery != nil || cteQ.From.TableFunc != nil || cteQ.From.Lateral ||
		cteQ.From.Name == "" || len(cteQ.GroupBy) == 0 ||
		cteQ.setOp != nil || cteQ.recursive != nil || cteQ.Values != nil ||
		cteQ.Unnest != nil || cteQ.Locking != nil || selectHasVolatileDecorrelate(cteQ) {
		return nil, false, nil
	}
	if ec.hasCTE(cteQ.From.Name) {
		return nil, false, nil
	}
	for _, item := range cteQ.Select {
		if item.Star || exprHasSubquery(item.Expr) || exprHasInSubquery(item.Expr) || exprContainsWindow(item.Expr) {
			return nil, false, nil
		}
	}
	if exprHasSubquery(cteQ.Where) || exprHasInSubquery(cteQ.Where) ||
		exprHasSubquery(cteQ.Having) || exprHasInSubquery(cteQ.Having) {
		return nil, false, nil
	}
	selIsPart, pErr := selectInvolvesPartitionedParent(ec.mgr, cteQ)
	if pErr != nil || selIsPart {
		return nil, false, nil
	}
	col, err := ec.mgr.OpenCollection(cteQ.From.Name)
	if err != nil {
		return nil, false, nil
	}
	meta := col.Meta()
	if meta.Options.ColumnStore == nil || !meta.Options.ColumnStore.Enabled ||
		meta.Options.DocumentFormat == collections.DocumentFormatBSON ||
		selectHasMixedJSONWithLookup(cteQ, meta, nil) {
		return nil, false, nil
	}

	// Locate exactly ONE scalar *SubqueryExpr inside stmt.Where (no EXISTS, IN subquery,
	// windows, or volatile funcs in stmt.Where).
	var targetSub *SubqueryExpr
	subCount := 0
	whereOK := true
	var walkWhere func(Expr)
	walkWhere = func(e Expr) {
		if e == nil || !whereOK {
			return
		}
		switch n := e.(type) {
		case *SubqueryExpr:
			subCount++
			if subCount > 1 || n.Query == nil {
				whereOK = false
				return
			}
			targetSub = n
		case *ExistsExpr, *InSubqueryExpr, *WindowExpr:
			whereOK = false
		case *BinaryExpr:
			walkWhere(n.Left)
			walkWhere(n.Right)
		case *UnaryExpr:
			walkWhere(n.Child)
		case *BetweenExpr:
			walkWhere(n.Child)
			walkWhere(n.Low)
			walkWhere(n.High)
		case *InExpr:
			walkWhere(n.Child)
			for _, it := range n.List {
				walkWhere(it)
			}
		case *LikeExpr:
			walkWhere(n.Child)
			walkWhere(n.Pattern)
		case *CastExpr:
			walkWhere(n.Expr)
		case *CaseExpr:
			walkWhere(n.Operand)
			walkWhere(n.Else)
			for _, w := range n.Whens {
				walkWhere(w.Cond)
				walkWhere(w.Result)
			}
		case *FuncExpr:
			if isVolatileDecorrelateFuncName(n.Name) || len(n.OrderBy) > 0 || len(n.WithinGroup) > 0 {
				whereOK = false
				return
			}
			for _, a := range n.Args {
				walkWhere(a)
			}
		case *ArrayExpr:
			for _, el := range n.Elements {
				walkWhere(el)
			}
		case *SubscriptExpr:
			walkWhere(n.Target)
			walkWhere(n.Index)
		case *JSONPathExpr:
			walkWhere(n.Target)
		}
	}
	walkWhere(stmt.Where)
	if !whereOK || subCount != 1 || targetSub == nil || targetSub.Query == nil {
		return nil, false, nil
	}

	// Verify targetSub.Query is a simple correlated scalar aggregate over the SAME CTE.
	sub := targetSub.Query
	if sub.From.Name != cte.Name || sub.From.Subquery != nil || sub.From.TableFunc != nil ||
		sub.From.Lateral || len(sub.From.ColumnAliases) > 0 ||
		sub.Join != nil || len(sub.ExtraJoins) > 0 || sub.Unnest != nil ||
		len(sub.With) > 0 || len(sub.GroupBy) > 0 || sub.Having != nil ||
		len(sub.OrderBy) > 0 || sub.Limit != nil || sub.Offset != nil || sub.setOp != nil || sub.recursive != nil ||
		sub.Values != nil || sub.Where == nil || len(sub.Select) != 1 || sub.Select[0].Star ||
		selectHasVolatileDecorrelate(sub) {
		return nil, false, nil
	}
	aggFn, emptyVal, okAgg := classifyDecorrelatableScalarAgg(sub.Select[0].Expr)
	if !okAgg || aggFn == nil || aggFn.Distinct {
		return nil, false, nil
	}
	switch aggFn.Name {
	case "COUNT", "SUM", "AVG", "MIN", "MAX":
	default:
		return nil, false, nil
	}
	if !aggFn.Star && len(aggFn.Args) != 1 {
		return nil, false, nil
	}

	// Compile cteQ early (without executing) to inspect its exact output schema
	// and validate correlation expressions before running any scan.
	rem := ec.budget.limit - ec.budget.used
	if rem < cb1b5MinSpillBudgetBytes/2 {
		return nil, false, nil
	}
	nativeBudget := rem / 2
	sinkBudget := rem - nativeBudget
	numParts, maxOpen, chunkTarget := cb1b5SpillParamsForBudget(sinkBudget)

	var (
		cs         *CompiledSelect
		sinkCalled bool
		spillStore *cb1b5TupleSpill
		outerCEs   []*compiledMemExpr
		ncols      int
	)
	opts := ec.opts
	opts.NullSemantics = query.NullSemanticsSQL
	opts.MaxMemoryBytes = nativeBudget
	opts.MaxResultBytes = 0
	if !selectStmtReferencesIDOrDoc(cteQ) {
		opts.OmitRowID = true
		opts.SkipOrderByDocIDTieBreak = true
	}

	// Set GroupRowSink before compileSelectWithContext so the planner enables
	// streaming sink mode; the closure uses spillStore/outerCEs initialized below
	// right before cs.Plan.Execute runs.
	var keyBuf []query.Value
	ingestCTERow := func(row []query.Value) error {
		hasNull := false
		for i, ce := range outerCEs {
			v, cErr := ce.eval(row)
			if cErr != nil {
				return cErr
			}
			if v.IsNullOrMissing() {
				hasNull = true
				break
			}
			keyBuf[i] = v
		}
		partIdx := 0
		if !hasNull {
			partIdx = int(query.HashValueTuple(keyBuf) % uint64(numParts))
		}
		return spillStore.Append(partIdx, row)
	}
	opts.GroupRowSink = func(r query.Row) error {
		sinkCalled = true
		return ingestCTERow(cb1b5ExtractNativeRow(r, cs, ncols))
	}

	cs, err = compileSelectWithContext(ec.ctx, col, ec.mgr, cteQ, ec.params, opts, DatabaseNameFromContext(ec.ctx))
	if err != nil {
		if errors.Is(err, ErrUnsupportedSQL) || errors.Is(err, query.ErrUnsupportedPlan) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if cs.LimitZero {
		return nil, false, nil
	}

	// Build exact CTE schema matching evalSelectWithModeHint.
	cteSchema := newMemTable(cs.Columns)
	cteSchema.asPGArrayCols = cs.AsPGArrayCols
	cteSchema.asJSONBCols = cs.AsJSONBCols
	cteSchema.decodedJSONCols = cs.DecodedJSONCols
	if len(cs.DocBackedCols) > 0 {
		cteSchema.docBackedCols = cs.DocBackedCols
	} else {
		cteSchema.markNativeProjectionDocBackedCols(cteQ)
	}
	cteSchema.markNativeProjectionScalarTypes(cteQ, meta.Options.RowSchema)
	if len(cte.Columns) > 0 {
		if len(cte.Columns) != len(cteSchema.columns) {
			return nil, false, fmt.Errorf("%w: CTE %q declares %d columns, query produces %d", ErrSyntax, cte.Name, len(cte.Columns), len(cteSchema.columns))
		}
		renamed := newMemTable(cte.Columns)
		renamed.inheritColumnMetadata(cteSchema)
		cteSchema = renamed
	} else {
		cteSchema = normalizeDerivedMemTable(cteSchema, cteQ)
	}
	ncols = len(cteSchema.columns)
	if ncols == 0 {
		return nil, false, nil
	}

	outerAlias := stmt.From.Alias
	if outerAlias == "" {
		outerAlias = cte.Name
	}
	innerAlias := sub.From.Alias
	if innerAlias == "" {
		innerAlias = cte.Name
	}
	outerSchema := cteSchema.cloneWithAlias(outerAlias, cte.Name)
	outerSchema.databaseName = DatabaseNameFromContext(ec.ctx)
	outerSchema.catalogCtx = ec.ctx
	outerSchema.sessionLookup = SessionParamLookupFromContext(ec.ctx)
	innerSchema := cteSchema.cloneWithAlias(innerAlias, cte.Name)
	innerSchema.databaseName = DatabaseNameFromContext(ec.ctx)
	innerSchema.catalogCtx = ec.ctx
	innerSchema.sessionLookup = SessionParamLookupFromContext(ec.ctx)

	if !aggFn.Star && (aggFn.Name == "MIN" || aggFn.Name == "MAX") && exprHasMixedJSON(aggFn.Args[0], innerSchema.isDecodedJSONIdent) {
		return nil, false, nil
	}
	isUUIDAgg := false
	if (aggFn.Name == "MIN" || aggFn.Name == "MAX") && len(aggFn.Args) == 1 {
		if id, ok := aggFn.Args[0].(*IdentExpr); ok {
			if slot, _, found := innerSchema.resolveIdent(id); found && slot < len(innerSchema.scalarTypes) && isUUIDDeclaredType(innerSchema.scalarTypes[slot]) {
				isUUIDAgg = true
			}
		}
	}

	// Build outer & inner scopes and extract pure-equality correlation conjuncts.
	outerSc := &outerScope{
		aliases: make(map[string]bool, 4),
		columns: make(map[string]bool, len(cteSchema.columns)),
	}
	registerScopeSourceAlias(outerSc.aliases, cte.Name, outerAlias)
	for _, cn := range cteSchema.columns {
		outerSc.columns[cn] = true
	}
	innerAliases := make(map[string]bool, 4)
	registerScopeSourceAlias(innerAliases, cte.Name, innerAlias)
	innerCols := make(map[string]bool, len(cteSchema.columns))
	for _, cn := range cteSchema.columns {
		innerCols[cn] = true
	}
	scopeCTEs := map[string]*memTable{cte.Name: cteSchema}

	var innerOnly, innerCorrExprs, outerCorrExprs []Expr
	for _, conj := range splitAndConjuncts(sub.Where) {
		if !exprRefsOuter(conj, outerSc, innerAliases, innerCols, ec.mgr, scopeCTEs) {
			if exprIsVolatileForDecorrelate(conj) || exprHasSubquery(conj) || exprHasInSubquery(conj) {
				return nil, false, nil
			}
			innerOnly = append(innerOnly, conj)
			continue
		}
		bin, isBin := conj.(*BinaryExpr)
		if !isBin || bin.Op != query.OpEq {
			return nil, false, nil
		}
		lOuter := exprRefsOuter(bin.Left, outerSc, innerAliases, innerCols, ec.mgr, scopeCTEs)
		rOuter := exprRefsOuter(bin.Right, outerSc, innerAliases, innerCols, ec.mgr, scopeCTEs)
		lInner := exprRefsInner(bin.Left, innerAliases, innerCols, outerSc)
		rInner := exprRefsInner(bin.Right, innerAliases, innerCols, outerSc)
		var ie, oe Expr
		if lOuter && !lInner && !rOuter {
			oe, ie = bin.Left, bin.Right
		} else if rOuter && !rInner && !lOuter {
			oe, ie = bin.Right, bin.Left
		} else {
			return nil, false, nil
		}
		if isFixedCharCastExpr(ie) || isFixedCharCastExpr(oe) || exprIsVolatileForDecorrelate(ie) || exprIsVolatileForDecorrelate(oe) {
			return nil, false, nil
		}
		innerCorrExprs = append(innerCorrExprs, ie)
		outerCorrExprs = append(outerCorrExprs, oe)
	}
	k := len(innerCorrExprs)
	if k == 0 {
		return nil, false, nil
	}

	// Compile inner and outer correlation expressions and require symmetric
	// single-slot correlation (e.g. u2.RegionID = u1.RegionID) so every row of
	// the CTE hashes into the exact same partition for both Pass 2a and Pass 2b.
	innerCEs := make([]*compiledMemExpr, k)
	outerCEs = make([]*compiledMemExpr, k)
	for i := 0; i < k; i++ {
		ice, cErr := compileMemExpr(innerCorrExprs[i], innerSchema, ec.params)
		if cErr != nil || !ice.slotOnly {
			return nil, false, nil
		}
		oce, cErr := compileMemExpr(outerCorrExprs[i], outerSchema, ec.params)
		if cErr != nil || !oce.slotOnly || oce.slotIdx != ice.slotIdx {
			return nil, false, nil
		}
		innerCEs[i] = ice
		outerCEs[i] = oce
	}
	var innerOnlyCE *compiledMemExpr
	if len(innerOnly) > 0 {
		var cErr error
		innerOnlyCE, cErr = compileMemExpr(combineAndConjuncts(innerOnly), innerSchema, ec.params)
		if cErr != nil {
			return nil, false, nil
		}
	}
	var aggArgCE *compiledMemExpr
	if !aggFn.Star {
		var cErr error
		aggArgCE, cErr = compileMemExpr(aggFn.Args[0], innerSchema, ec.params)
		if cErr != nil {
			return nil, false, nil
		}
	}

	// Substitute targetSub in stmt.Where with a reusable placeholder node whose
	// Int64Map/ValMap is swapped per partition during Pass 2b.
	aggNode := &resolvedScalarAggSubqueryExpr{
		OuterExprs: outerCorrExprs,
		EmptyVal:   emptyVal,
	}
	var aggReplacement Expr = aggNode
	if isUUIDAgg {
		aggReplacement = &CastExpr{Expr: aggNode, TargetType: "UUID"}
	}
	var replaceSub func(Expr) Expr
	replaceSub = func(e Expr) Expr {
		if e == nil {
			return nil
		}
		if e == targetSub {
			return aggReplacement
		}
		switch n := e.(type) {
		case *BinaryExpr:
			return &BinaryExpr{Op: n.Op, Left: replaceSub(n.Left), Right: replaceSub(n.Right)}
		case *UnaryExpr:
			return &UnaryExpr{Op: n.Op, Child: replaceSub(n.Child)}
		case *BetweenExpr:
			return &BetweenExpr{Child: replaceSub(n.Child), Low: replaceSub(n.Low), High: replaceSub(n.High), Negated: n.Negated}
		case *InExpr:
			list := make([]Expr, len(n.List))
			for i, it := range n.List {
				list[i] = replaceSub(it)
			}
			return &InExpr{Child: replaceSub(n.Child), List: list, Negated: n.Negated}
		case *LikeExpr:
			return &LikeExpr{Child: replaceSub(n.Child), Pattern: replaceSub(n.Pattern), CaseInsensitive: n.CaseInsensitive, Negated: n.Negated}
		case *CastExpr:
			return &CastExpr{Expr: replaceSub(n.Expr), TargetType: n.TargetType}
		case *CaseExpr:
			whens := make([]CaseWhen, len(n.Whens))
			for i, w := range n.Whens {
				whens[i] = CaseWhen{Cond: replaceSub(w.Cond), Result: replaceSub(w.Result)}
			}
			return &CaseExpr{Operand: replaceSub(n.Operand), Whens: whens, Else: replaceSub(n.Else)}
		case *FuncExpr:
			cp := *n
			cp.Args = make([]Expr, len(n.Args))
			for i, a := range n.Args {
				cp.Args[i] = replaceSub(a)
			}
			return &cp
		case *ArrayExpr:
			elems := make([]Expr, len(n.Elements))
			for i, el := range n.Elements {
				elems[i] = replaceSub(el)
			}
			return &ArrayExpr{Elements: elems}
		case *SubscriptExpr:
			return &SubscriptExpr{Target: replaceSub(n.Target), Index: replaceSub(n.Index)}
		case *JSONPathExpr:
			return &JSONPathExpr{Target: replaceSub(n.Target), Path: n.Path, AsText: n.AsText}
		default:
			return e
		}
	}
	rewrittenWhere := replaceSub(stmt.Where)
	if _, cErr := compileMemExpr(rewrittenWhere, outerSchema, ec.params); cErr != nil {
		return nil, false, nil
	}

	// Optional bounded Top-K max-heap when outer query is simple ORDER BY ... LIMIT
	// without GROUP BY/HAVING/DISTINCT/windows (e.g. q076 LIMIT 30).
	useTopK := false
	topKCap := 0
	var topKOrdCEs []*compiledMemExpr
	if len(stmt.GroupBy) == 0 && stmt.Having == nil && !stmt.Distinct && len(stmt.OrderBy) > 0 && stmt.Limit != nil {
		hasWinOrAgg := false
		for _, item := range stmt.Select {
			if !item.Star && (containsAggregate(item.Expr) || exprContainsWindow(item.Expr)) {
				hasWinOrAgg = true
				break
			}
		}
		for _, ob := range stmt.OrderBy {
			if containsAggregate(ob.Expr) || exprContainsWindow(ob.Expr) {
				hasWinOrAgg = true
				break
			}
		}
		if !hasWinOrAgg {
			limVal, lErr := evalStaticParamExpr(stmt.Limit, ec.params)
			var offVal query.Value
			var oErr error
			if stmt.Offset != nil {
				offVal, oErr = evalStaticParamExpr(stmt.Offset, ec.params)
			}
			limInt, limOK := int64(0), false
			if lErr == nil && limVal.Kind == query.KindInt64 && limVal.I64 >= 0 {
				limInt, limOK = limVal.I64, true
			}
			offInt, offOK := int64(0), stmt.Offset == nil
			if stmt.Offset != nil && oErr == nil && offVal.Kind == query.KindInt64 && offVal.I64 >= 0 {
				offInt, offOK = offVal.I64, true
			}
			if limOK && offOK && limInt > 0 && limInt <= 65536 && offInt <= 65536 && limInt+offInt <= 65536 {
				totalK := int(limInt + offInt)
				if totalK > 0 && totalK <= 65536 {
					// Compile ORDER BY expressions against outerSchema (skipping if any
					// ORDER BY is volatile or references a SELECT alias not in outerSchema).
					ordCEs := make([]*compiledMemExpr, len(stmt.OrderBy))
					allOrdOK := true
					for oi, ob := range stmt.OrderBy {
						if exprIsVolatileForDecorrelate(ob.Expr) {
							allOrdOK = false
							break
						}
						if lit, isLit := ob.Expr.(*LiteralExpr); isLit && lit.Val.Kind == query.KindInt64 {
							allOrdOK = false
							break
						}
						if id, isID := ob.Expr.(*IdentExpr); isID && len(id.Parts) == 1 {
							// If a SELECT alias shadows a column with a different expression, decline Top-K shortcut.
							for _, si := range stmt.Select {
								if !si.Star && strings.EqualFold(si.Alias, id.Parts[0]) {
									allOrdOK = false
									break
								}
							}
							if !allOrdOK {
								break
							}
						}
						oce, oErr := compileMemExpr(ob.Expr, outerSchema, ec.params)
						if oErr != nil {
							allOrdOK = false
							break
						}
						ordCEs[oi] = oce
					}
					if allOrdOK {
						useTopK = true
						topKCap = totalK
						topKOrdCEs = ordCEs
					}
				}
			}
		}
	}

	// Pass 1: Stream cteQ via GroupRowSink into hash-partitioned cb1b5TupleSpill.
	spillStore = cb1b5NewTupleSpillWithBudget(numParts, maxOpen, chunkTarget, sinkBudget, "treedb-cb1b10-selfcte-*")
	defer spillStore.Close()
	keyBuf = make([]query.Value, k)

	var nativeReserved int64
	releaseNative := func() {
		if nativeReserved > 0 {
			ec.budget.releaseBytes(nativeReserved)
			nativeReserved = 0
		}
	}
	if nativeBudget > 0 {
		if rErr := ec.budget.addBytes(nativeBudget); rErr != nil {
			ec.budget.releaseBytes(nativeBudget)
			return nil, true, rErr
		}
		nativeReserved = nativeBudget
	}
	defer releaseNative()

	res, err := cs.Plan.Execute(ec.ctx)
	if err != nil {
		return nil, true, err
	}
	if !sinkCalled {
		for _, r := range res.Rows {
			if err := ingestCTERow(cb1b5ExtractNativeRow(r, cs, ncols)); err != nil {
				return nil, true, err
			}
		}
		res.Rows = nil
	}
	releaseNative()
	if err := spillStore.SealForRead(); err != nil {
		return nil, true, err
	}

	// Pass 2: For each partition p, compute per-key scalar aggregates (Pass 2a),
	// then evaluate outer WHERE and retain surviving rows (Pass 2b).
	type topKEntry struct {
		ordKeys []query.Value
		row     []query.Value
		seq     int64
	}
	cmpTopK := func(a, b topKEntry) int {
		for oi, ob := range stmt.OrderBy {
			av, bv := a.ordKeys[oi], b.ordKeys[oi]
			aNull, bNull := av.IsNullOrMissing(), bv.IsNullOrMissing()
			if aNull || bNull {
				if aNull && bNull {
					continue
				}
				nullsFirst := !ob.NullsLast
				if !ob.HasNullsOrder {
					nullsFirst = ob.Desc
				}
				if aNull {
					if nullsFirst {
						return -1
					}
					return 1
				}
				if nullsFirst {
					return 1
				}
				return -1
			}
			c, ok := query.CompareValues(av, bv, query.NullSemanticsSQL)
			if !ok || c == 0 {
				continue
			}
			if ob.Desc {
				c = -c
			}
			return c
		}
		if a.seq < b.seq {
			return -1
		}
		if a.seq > b.seq {
			return 1
		}
		return 0
	}

	var (
		topKHeap    []topKEntry
		topKSeq     int64
		outRows     [][]query.Value
		retainedMem int64
		readScratch []byte
	)
	releaseRetained := func() {
		if retainedMem > 0 {
			ec.budget.releaseBytes(retainedMem)
			retainedMem = 0
		}
	}

	for p := 0; p < numParts; p++ {
		if err := ec.ctx.Err(); err != nil {
			releaseRetained()
			return nil, true, err
		}
		if spillStore.PartitionRecCount(p) == 0 {
			spillStore.ReleasePartition(p)
			continue
		}

		// Pass 2a: Build partition-local per-key windowAggAcc map.
		var partAccBytes int64
		releasePartAcc := func() {
			if partAccBytes > 0 {
				ec.budget.releaseBytes(partAccBytes)
				partAccBytes = 0
			}
		}
		intAccs := make(map[int64]*windowAggAcc)
		valAccs := make(map[uint64][]struct {
			key []query.Value
			acc *windowAggAcc
		})
		useIntMap := k == 1
		innerKeyBuf := make([]query.Value, k)
		if err := spillStore.ForEachTuple(ec.ctx, p, &readScratch, func(row []query.Value) error {
			if innerOnlyCE != nil {
				okI, iErr := innerOnlyCE.evalBool(row)
				if iErr != nil {
					return iErr
				}
				if !okI {
					return nil
				}
			}
			for j, ce := range innerCEs {
				kv, kErr := ce.eval(row)
				if kErr != nil {
					return kErr
				}
				if kv.IsNullOrMissing() {
					return nil
				}
				innerKeyBuf[j] = kv
			}
			var av query.Value
			if !aggFn.Star {
				var aErr error
				av, aErr = aggArgCE.eval(row)
				if aErr != nil {
					return aErr
				}
			}
			if useIntMap && innerKeyBuf[0].Kind != query.KindInt64 {
				// Promote existing int64 entries into valAccs on mixed types.
				for ik, iacc := range intAccs {
					kv := []query.Value{query.Int64Value(ik)}
					h := query.HashValueTuple(kv)
					valAccs[h] = append(valAccs[h], struct {
						key []query.Value
						acc *windowAggAcc
					}{key: kv, acc: iacc})
				}
				clear(intAccs)
				useIntMap = false
			}
			chargePartAcc := func(delta int64) error {
				if delta <= 0 {
					return nil
				}
				if err := ec.budget.addBytes(delta); err != nil {
					ec.budget.releaseBytes(delta)
					return err
				}
				partAccBytes += delta
				return nil
			}
			if useIntMap {
				ik := innerKeyBuf[0].I64
				acc, exists := intAccs[ik]
				if !exists {
					if err := chargePartAcc(120); err != nil {
						return err
					}
					acc = &windowAggAcc{op: aggFn.Name, star: aggFn.Star}
					intAccs[ik] = acc
				}
				return addWindowAggOwned(acc, av, chargePartAcc)
			}
			h := query.HashValueTuple(innerKeyBuf)
			var acc *windowAggAcc
			for idx := range valAccs[h] {
				if valueTuplesEqual(valAccs[h][idx].key, innerKeyBuf) {
					acc = valAccs[h][idx].acc
					break
				}
			}
			if acc == nil {
				keyCopy := make([]query.Value, k)
				for j := range keyCopy {
					keyCopy[j] = cb1b5CloneValueOwned(innerKeyBuf[j])
				}
				if err := chargePartAcc(estimateRowBytes(keyCopy) + 128); err != nil {
					return err
				}
				acc = &windowAggAcc{op: aggFn.Name, star: aggFn.Star}
				valAccs[h] = append(valAccs[h], struct {
					key []query.Value
					acc *windowAggAcc
				}{key: keyCopy, acc: acc})
			}
			return addWindowAggOwned(acc, av, chargePartAcc)
		}); err != nil {
			releasePartAcc()
			releaseRetained()
			spillStore.ReleasePartition(p)
			return nil, true, err
		}

		if useIntMap {
			intMap := make(map[int64]query.Value, len(intAccs))
			for ik, acc := range intAccs {
				intMap[ik] = acc.result()
			}
			aggNode.Int64Map = intMap
			aggNode.ValMap = nil
		} else {
			valMap := make(map[uint64][]scalarAggEntry, len(valAccs))
			for h, bucket := range valAccs {
				ents := make([]scalarAggEntry, len(bucket))
				for bi, b := range bucket {
					ents[bi] = scalarAggEntry{key: b.key, val: b.acc.result()}
				}
				valMap[h] = ents
			}
			aggNode.Int64Map = nil
			aggNode.ValMap = valMap
		}

		// Pass 2b: Recompile outer WHERE against this partition's populated
		// aggNode maps (compileMemExpr captures Int64Map/ValMap by value), then
		// stream partition rows and retain winners.
		partWhereCE, wErr := compileMemExpr(rewrittenWhere, outerSchema, ec.params)
		if wErr != nil {
			aggNode.Int64Map = nil
			aggNode.ValMap = nil
			releasePartAcc()
			releaseRetained()
			spillStore.ReleasePartition(p)
			return nil, true, wErr
		}
		if err := spillStore.ForEachTuple(ec.ctx, p, &readScratch, func(row []query.Value) error {
			okW, wErr := partWhereCE.evalBool(row)
			if wErr != nil {
				return wErr
			}
			if !okW {
				return nil
			}
			if useTopK {
				okeys := make([]query.Value, len(topKOrdCEs))
				for oi, oce := range topKOrdCEs {
					v, oErr := oce.eval(row)
					if oErr != nil {
						return oErr
					}
					okeys[oi] = cb1b5CloneValueOwned(v)
				}
				topKSeq++
				rowCopy := make([]query.Value, len(row))
				for ci, v := range row {
					rowCopy[ci] = cb1b5CloneValueOwned(v)
				}
				ent := topKEntry{ordKeys: okeys, row: rowCopy, seq: topKSeq}
				if len(topKHeap) < topKCap {
					delta := estimateRowBytes(ent.row) + estimateRowBytes(ent.ordKeys) + 48
					if err := ec.budget.addBytes(delta); err != nil {
						ec.budget.releaseBytes(delta)
						return err
					}
					retainedMem += delta
					topKHeap = append(topKHeap, ent)
					idx := len(topKHeap) - 1
					for idx > 0 {
						parent := (idx - 1) >> 1
						if cmpTopK(topKHeap[idx], topKHeap[parent]) <= 0 {
							break
						}
						topKHeap[idx], topKHeap[parent] = topKHeap[parent], topKHeap[idx]
						idx = parent
					}
				} else if cmpTopK(ent, topKHeap[0]) < 0 {
					oldBytes := estimateRowBytes(topKHeap[0].row) + estimateRowBytes(topKHeap[0].ordKeys)
					newBytes := estimateRowBytes(ent.row) + estimateRowBytes(ent.ordKeys)
					if delta := newBytes - oldBytes; delta > 0 {
						if err := ec.budget.addBytes(delta); err != nil {
							ec.budget.releaseBytes(delta)
							return err
						}
						retainedMem += delta
					} else if delta < 0 {
						ec.budget.releaseBytes(-delta)
						retainedMem += delta
					}
					topKHeap[0] = ent
					idx := 0
					n := len(topKHeap)
					for {
						left := (idx << 1) + 1
						if left >= n {
							break
						}
						largest := left
						if right := left + 1; right < n && cmpTopK(topKHeap[right], topKHeap[left]) > 0 {
							largest = right
						}
						if cmpTopK(topKHeap[largest], topKHeap[idx]) <= 0 {
							break
						}
						topKHeap[idx], topKHeap[largest] = topKHeap[largest], topKHeap[idx]
						idx = largest
					}
				}
				return nil
			}
			rowCopy := make([]query.Value, len(row))
			for ci, v := range row {
				rowCopy[ci] = cb1b5CloneValueOwned(v)
			}
			delta := estimateRowBytes(rowCopy)
			if err := ec.budget.addBytes(delta); err != nil {
				ec.budget.releaseBytes(delta)
				return err
			}
			retainedMem += delta
			outRows = append(outRows, rowCopy)
			return nil
		}); err != nil {
			aggNode.Int64Map = nil
			aggNode.ValMap = nil
			releasePartAcc()
			releaseRetained()
			spillStore.ReleasePartition(p)
			return nil, true, err
		}
		aggNode.Int64Map = nil
		aggNode.ValMap = nil
		releasePartAcc()
		spillStore.ReleasePartition(p)
	}

	if useTopK {
		slices.SortFunc(topKHeap, cmpTopK)
		outRows = make([][]query.Value, len(topKHeap))
		for i, ent := range topKHeap {
			outRows[i] = ent.row
		}
		topKHeap = nil
	}

	filtered := newMemTable(cteSchema.columns)
	filtered.inheritColumnMetadata(cteSchema)
	filtered.rows = outRows

	stmtCopy := *stmt
	stmtCopy.With = nil
	stmtCopy.Where = nil
	stmtCopy.HasExtended = true
	restoreFrom := ec.cb1b5WithBoundFrom(&stmtCopy, filtered, cte.Name)
	defer restoreFrom()
	finalRes, err := ec.evalSelect(&stmtCopy, nil)
	releaseRetained()
	if err != nil {
		return nil, true, err
	}
	cb1b10SelfCTEScalarAggStreamOps.Add(1)
	cb1b5CTEScalarAggDirectOps.Add(1)
	return finalRes, true, nil
}
