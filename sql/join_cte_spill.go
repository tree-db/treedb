package sql

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync/atomic"
	"unsafe"

	"treedb.dev/collections"
	"treedb.dev/internal/queryspill"
	"treedb.dev/query"
)

const (
	// smallSideJoinPushdownMaxKeys caps the number of distinct non-null build
	// keys pushed as a columnar IN predicate into a physical JOIN probe scan.
	smallSideJoinPushdownMaxKeys = 8192

	// tinyJoinNativeGroupByMaxBuildRows caps unique-key build rows eligible for
	// native parallel columnar GROUP BY rewrite (q100, q073).
	tinyJoinNativeGroupByMaxBuildRows = 4096

	// minJoinCTESpillBudgetBytes preserves fail-closed < 64 KiB budget tests:
	// disk spill activates only when ec.budget.limit >= 256 KiB.
	minJoinCTESpillBudgetBytes int64 = 256 << 10

	joinCTESpillMaxDepth       = 4
	joinCTESpillChunkTarget    = 32 << 10
	joinCTESpillSynthGrpCTENam = "__cb1b6_grp_src"
)

type joinCTESpillTestHooks struct {
	onSpillDir              func(dir string)
	onSmallSidePushdown     func(table string, cols []string, distinctKeys int, shortCircuited bool)
	onSpillProbePrefilter   func(table string, cols []string, distinctKeys int, shortCircuited bool)
	onTinyJoinNativeGroupBy func(table string, preGroupRows int)
	onGraceHashJoin         func(leftRows, rightRows int64, partitions int, streamingAgg bool)
	onCTESpill              func(cteName string, partCol string, rows int64, spilledBytes int64)
	onSpilledAntiJoin       func(leftCTE, rightCTE string, negated bool)
}

var testJoinCTESpillHooks atomic.Pointer[joinCTESpillTestHooks]

func chooseJoinSpillLayout(budget int64) (numParts, maxOpen int) {
	switch {
	case budget <= 0:
		return 32, 16
	case budget < 2<<20:
		return 16, 8
	case budget < 16<<20:
		return 32, 16
	default:
		return 64, 32
	}
}

func newJoinSpillStore(numParts, maxOpen int, maxMem int64, curMem, peakMem *atomic.Int64, prefix string) *queryspill.Store {
	opts := []queryspill.Option{
		queryspill.WithTempDirPrefix(prefix),
		queryspill.WithErrMemoryLimit(query.ErrMemoryLimitExceeded),
	}
	if hk := testJoinCTESpillHooks.Load(); hk != nil && hk.onSpillDir != nil {
		opts = append(opts, queryspill.WithOnSpillDir(hk.onSpillDir))
	}
	return queryspill.NewWithMaxOpen(numParts, maxOpen, maxMem, curMem, peakMem, "", opts...)
}

func joinSpillMix64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func joinSpillHashValue(v query.Value, seed uint64) uint64 {
	h := query.HashValue(v)
	if seed == 0 {
		return h
	}
	return joinSpillMix64(h ^ (seed * 0x9e3779b97f4a7c15))
}

func joinSpillHashTuple(vals []query.Value, seed uint64) uint64 {
	if len(vals) == 0 {
		return seed
	}
	if len(vals) == 1 {
		return joinSpillHashValue(vals[0], seed)
	}
	h := joinSpillHashValue(vals[0], seed)
	for i := 1; i < len(vals); i++ {
		h = joinSpillMix64(h ^ (joinSpillHashValue(vals[i], seed) + 0x9e3779b97f4a7c15 + (h << 6) + (h >> 2)))
	}
	return h
}

func joinSpillPartIndex(h uint64, numParts int) int {
	if numParts <= 1 {
		return 0
	}
	return int(h % uint64(numParts))
}

// --- Self-contained lossless binary codec for internal/queryspill.Store ---

const joinSpillTagMicroTimestamp byte = 0x80 | byte(query.KindInt64)

var (
	joinSpillMicroTSOffset uintptr
	joinSpillMicroTSVal    byte
	joinSpillMicroTSValid  bool
)

func init() {
	plain := query.Int64Value(0)
	micro := query.MicroTimestampValue(0)
	pb := unsafe.Slice((*byte)(unsafe.Pointer(&plain)), unsafe.Sizeof(plain))
	mb := unsafe.Slice((*byte)(unsafe.Pointer(&micro)), unsafe.Sizeof(micro))
	diffIdx := -1
	for i := range pb {
		if pb[i] != mb[i] {
			if diffIdx >= 0 {
				diffIdx = -2
				break
			}
			diffIdx = i
		}
	}
	if diffIdx >= 0 {
		joinSpillMicroTSOffset = uintptr(diffIdx)
		joinSpillMicroTSVal = mb[diffIdx]
		joinSpillMicroTSValid = true
	}
}

func joinSpillIsMicroTimestamp(v query.Value) bool {
	if v.Kind != query.KindInt64 || !joinSpillMicroTSValid {
		return false
	}
	return *(*byte)(unsafe.Add(unsafe.Pointer(&v), joinSpillMicroTSOffset)) == joinSpillMicroTSVal
}

func joinSpillAppendValue(dst []byte, v query.Value) []byte {
	if v.Kind == query.KindInt64 && joinSpillIsMicroTimestamp(v) {
		dst = append(dst, joinSpillTagMicroTimestamp)
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], uint64(v.I64))
		return append(dst, buf[:]...)
	}
	dst = append(dst, byte(v.Kind))
	switch v.Kind {
	case query.KindMissing, query.KindNull:
		return dst
	case query.KindBool:
		if v.Bool {
			return append(dst, 1)
		}
		return append(dst, 0)
	case query.KindInt64, query.KindDateTime:
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], uint64(v.I64))
		return append(dst, buf[:]...)
	case query.KindUint64:
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], v.U64)
		return append(dst, buf[:]...)
	case query.KindFloat64:
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], math.Float64bits(v.F64))
		return append(dst, buf[:]...)
	case query.KindBytes:
		var buf [12]byte
		binary.LittleEndian.PutUint64(buf[0:8], uint64(v.I64))
		binary.LittleEndian.PutUint32(buf[8:12], uint32(len(v.Bytes)))
		dst = append(dst, buf[:]...)
		return append(dst, v.Bytes...)
	case query.KindString, query.KindObjectID:
		var buf [4]byte
		binary.LittleEndian.PutUint32(buf[:], uint32(len(v.Bytes)))
		dst = append(dst, buf[:]...)
		return append(dst, v.Bytes...)
	case query.KindArray, query.KindObject:
		var buf [4]byte
		binary.LittleEndian.PutUint32(buf[:], uint32(len(v.Elems)))
		dst = append(dst, buf[:]...)
		for _, el := range v.Elems {
			dst = joinSpillAppendValue(dst, el)
		}
		return dst
	default:
		return dst
	}
}

func joinSpillReadValue(src []byte) (query.Value, []byte, error) {
	if len(src) < 1 {
		return query.Value{}, nil, errors.New("join spill: truncated value kind")
	}
	rawTag := src[0]
	src = src[1:]
	if rawTag == joinSpillTagMicroTimestamp {
		if len(src) < 8 {
			return query.Value{}, nil, errors.New("join spill: truncated microsecond timestamp")
		}
		return query.MicroTimestampValue(int64(binary.LittleEndian.Uint64(src[:8]))), src[8:], nil
	}
	kind := query.ValueKind(rawTag)
	switch kind {
	case query.KindMissing:
		return query.MissingValue(), src, nil
	case query.KindNull:
		return query.NullValue(), src, nil
	case query.KindBool:
		if len(src) < 1 {
			return query.Value{}, nil, errors.New("join spill: truncated bool")
		}
		return query.BoolValue(src[0] != 0), src[1:], nil
	case query.KindInt64:
		if len(src) < 8 {
			return query.Value{}, nil, errors.New("join spill: truncated int64")
		}
		return query.Int64Value(int64(binary.LittleEndian.Uint64(src[:8]))), src[8:], nil
	case query.KindDateTime:
		if len(src) < 8 {
			return query.Value{}, nil, errors.New("join spill: truncated datetime")
		}
		return query.DateTimeValue(int64(binary.LittleEndian.Uint64(src[:8]))), src[8:], nil
	case query.KindUint64:
		if len(src) < 8 {
			return query.Value{}, nil, errors.New("join spill: truncated uint64")
		}
		return query.Uint64Value(binary.LittleEndian.Uint64(src[:8])), src[8:], nil
	case query.KindFloat64:
		if len(src) < 8 {
			return query.Value{}, nil, errors.New("join spill: truncated float64")
		}
		return query.Float64Value(math.Float64frombits(binary.LittleEndian.Uint64(src[:8]))), src[8:], nil
	case query.KindBytes:
		if len(src) < 12 {
			return query.Value{}, nil, errors.New("join spill: truncated bytes header")
		}
		sub := int64(binary.LittleEndian.Uint64(src[0:8]))
		n := int(binary.LittleEndian.Uint32(src[8:12]))
		src = src[12:]
		if n < 0 || len(src) < n {
			return query.Value{}, nil, errors.New("join spill: truncated bytes body")
		}
		cp := make([]byte, n)
		copy(cp, src[:n])
		return query.Value{Kind: kind, I64: sub, Bytes: cp}, src[n:], nil
	case query.KindString, query.KindObjectID:
		if len(src) < 4 {
			return query.Value{}, nil, errors.New("join spill: truncated string len")
		}
		n := int(binary.LittleEndian.Uint32(src[:4]))
		src = src[4:]
		if n < 0 || len(src) < n {
			return query.Value{}, nil, errors.New("join spill: truncated string body")
		}
		cp := make([]byte, n)
		copy(cp, src[:n])
		return query.Value{Kind: kind, Bytes: cp}, src[n:], nil
	case query.KindArray, query.KindObject:
		if len(src) < 4 {
			return query.Value{}, nil, errors.New("join spill: truncated elems len")
		}
		n := int(binary.LittleEndian.Uint32(src[:4]))
		src = src[4:]
		if n < 0 || n > len(src) {
			return query.Value{}, nil, errors.New("join spill: invalid elems len")
		}
		elems := make([]query.Value, n)
		for i := 0; i < n; i++ {
			var err error
			elems[i], src, err = joinSpillReadValue(src)
			if err != nil {
				return query.Value{}, nil, err
			}
		}
		return query.Value{Kind: kind, Elems: elems}, src, nil
	default:
		return query.Value{}, nil, fmt.Errorf("join spill: unsupported value kind %d", kind)
	}
}

func joinSpillAppendTuple(dst []byte, row []query.Value) []byte {
	for _, v := range row {
		dst = joinSpillAppendValue(dst, v)
	}
	return dst
}

func joinSpillReadTuple(src []byte, ncols int) ([]query.Value, []byte, error) {
	if ncols == 0 {
		return nil, src, nil
	}
	out := make([]query.Value, ncols)
	var err error
	for i := 0; i < ncols; i++ {
		out[i], src, err = joinSpillReadValue(src)
		if err != nil {
			return nil, nil, err
		}
	}
	return out, src, nil
}

func joinSpillCloneValue(v query.Value) query.Value {
	switch v.Kind {
	case query.KindBytes:
		if len(v.Bytes) == 0 {
			return query.Value{Kind: v.Kind, I64: v.I64}
		}
		cp := make([]byte, len(v.Bytes))
		copy(cp, v.Bytes)
		return query.Value{Kind: v.Kind, I64: v.I64, Bytes: cp}
	case query.KindString, query.KindObjectID:
		if len(v.Bytes) == 0 {
			return query.Value{Kind: v.Kind}
		}
		cp := make([]byte, len(v.Bytes))
		copy(cp, v.Bytes)
		return query.Value{Kind: v.Kind, Bytes: cp}
	case query.KindArray, query.KindObject:
		if len(v.Elems) == 0 {
			return query.Value{Kind: v.Kind}
		}
		cp := make([]query.Value, len(v.Elems))
		for i, el := range v.Elems {
			cp[i] = joinSpillCloneValue(el)
		}
		return query.Value{Kind: v.Kind, Elems: cp}
	default:
		return v
	}
}

func joinSpillCloneRow(row []query.Value) []query.Value {
	if len(row) == 0 {
		return nil
	}
	out := make([]query.Value, len(row))
	for i, v := range row {
		out[i] = joinSpillCloneValue(v)
	}
	return out
}

// --- Spilled CTE Relation & Partitioned Writer ---

// spilledCTERel holds a CTE or intermediate join input backed by a
// hash-partitioned internal/queryspill.Store.
type spilledCTERel struct {
	schema          *memTable // 0-row schema & column metadata
	store           *queryspill.Store
	numParts        int
	partKeySlot     int // >= 0 when partitioned on joinSpillHashValue(row[partKeySlot], 0) % numParts; -1 if unpartitioned
	totalRows       int64
	owned           bool // true when consumer may eagerly ReleasePartition
	curMem          atomic.Int64
	peakMem         atomic.Int64
	cachedMat       *memTable  // cached full materialization (charged once, released on Close)
	cachedMatBytes  int64      // bytes charged to cachedMatBudget for cachedMat
	cachedMatBudget *memBudget // budget owning cachedMatBytes
}

func (r *spilledCTERel) Close() {
	if r == nil {
		return
	}
	if r.cachedMatBytes > 0 && r.cachedMatBudget != nil {
		r.cachedMatBudget.releaseBytes(r.cachedMatBytes)
		r.cachedMatBytes = 0
	}
	r.cachedMat = nil
	r.cachedMatBudget = nil
	if r.store != nil {
		r.store.Close()
		r.store = nil
	}
}

func (r *spilledCTERel) withAlias(alias, tableName string) *spilledCTERel {
	if r == nil {
		return nil
	}
	return &spilledCTERel{
		schema:      r.schema.cloneWithAlias(alias, tableName),
		store:       r.store,
		numParts:    r.numParts,
		partKeySlot: r.partKeySlot,
		totalRows:   r.totalRows,
		owned:       r.owned,
	}
}

func (r *spilledCTERel) forEachPartitionRow(ctx context.Context, partIdx int, scratch *[]byte, fn func(row []query.Value) error) error {
	if r == nil || r.store == nil || !r.store.HasSpilled(partIdx) {
		return nil
	}
	ncols := len(r.schema.columns)
	return r.store.ForEachChunk(ctx, partIdx, scratch, func(chunk []byte, recs int) error {
		src := chunk
		for i := 0; i < recs; i++ {
			row, next, err := joinSpillReadTuple(src, ncols)
			if err != nil {
				return err
			}
			src = next
			if err := fn(row); err != nil {
				return err
			}
		}
		if len(src) != 0 {
			return fmt.Errorf("join spill: trailing %d bytes in partition %d chunk", len(src), partIdx)
		}
		return nil
	})
}

func (r *spilledCTERel) loadPartitionRows(ctx context.Context, partIdx int, maxBytes int64, scratch *[]byte) ([][]query.Value, int64, error) {
	if r == nil || r.store == nil || !r.store.HasSpilled(partIdx) {
		return nil, 0, nil
	}
	recs := r.store.PartitionRecCount(partIdx)
	var rows [][]query.Value
	if recs > 0 {
		capHint := recs
		if capHint > 1<<20 {
			capHint = 1 << 20
		}
		if maxBytes > 0 {
			// Conservative floor: each decoded row consumes at least 64 bytes
			// (slice header + value slots). Cap preallocation by maxBytes so a
			// tight caller budget never preallocates megabytes of slice headers.
			if maxCap := maxBytes / 64; maxCap < capHint {
				capHint = maxCap
			}
		}
		if capHint > 0 {
			rows = make([][]query.Value, 0, capHint)
		}
	}
	var used int64
	err := r.forEachPartitionRow(ctx, partIdx, scratch, func(row []query.Value) error {
		used += estimateRowBytes(row)
		if maxBytes > 0 && used > maxBytes {
			return query.ErrMemoryLimitExceeded
		}
		rows = append(rows, row)
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	return rows, used, nil
}

// joinSpillPartitionWriter stages encoded rows per hash partition into a
// queryspill.Store while strictly charging staging buffer capacity to budget
// before allocation, rejecting frames larger than maxFrameBytes (so
// ForEachChunk can always read every written frame), and releasing all staging
// reservations on FlushAll or Release.
type joinSpillPartitionWriter struct {
	store          *queryspill.Store
	budget         *memBudget
	numParts       int
	chunkTarget    int
	maxFrameBytes  int64
	partBufs       [][]byte
	partRecs       []int
	rowScratch     []byte
	bufCharged     int64
	scratchCharged int64
}

func newJoinSpillPartitionWriter(
	store *queryspill.Store,
	budget *memBudget,
	numParts int,
	maxMem int64,
) *joinSpillPartitionWriter {
	if numParts < 1 {
		numParts = 1
	}
	return &joinSpillPartitionWriter{
		store:         store,
		budget:        budget,
		numParts:      numParts,
		chunkTarget:   chooseJoinSpillChunkTarget(maxMem, numParts),
		maxFrameBytes: maxMem,
		partBufs:      make([][]byte, numParts),
		partRecs:      make([]int, numParts),
	}
}

func (w *joinSpillPartitionWriter) Release() {
	if w == nil {
		return
	}
	if w.budget != nil {
		if total := w.bufCharged + w.scratchCharged; total > 0 {
			w.budget.releaseBytes(total)
		}
	}
	w.bufCharged = 0
	w.scratchCharged = 0
	w.partBufs = nil
	w.partRecs = nil
	w.rowScratch = nil
}

func (w *joinSpillPartitionWriter) flushPart(p int) error {
	if w.partRecs[p] == 0 {
		return nil
	}
	if err := w.store.AppendChunk(p, w.partBufs[p], w.partRecs[p]); err != nil {
		return err
	}
	w.partRecs[p] = 0
	if cap(w.partBufs[p]) > w.chunkTarget*2 {
		oldCap := int64(cap(w.partBufs[p]))
		w.partBufs[p] = nil
		if w.budget != nil && oldCap > 0 {
			w.budget.releaseBytes(oldCap)
		}
		w.bufCharged -= oldCap
	} else {
		w.partBufs[p] = w.partBufs[p][:0]
	}
	return nil
}

func (w *joinSpillPartitionWriter) WriteRow(p int, row []query.Value) error {
	need := joinSpillEncodedTupleLen(row)
	if w.maxFrameBytes > 0 && need > w.maxFrameBytes {
		return query.ErrMemoryLimitExceeded
	}
	needInt := int(need)
	if needInt > cap(w.rowScratch) {
		newCap := needInt
		if newCap < 256 {
			newCap = 256
		}
		delta := int64(newCap) - w.scratchCharged
		if delta > 0 && w.budget != nil {
			if err := w.budget.addBytes(delta); err != nil {
				w.budget.releaseBytes(delta)
				return err
			}
		}
		w.scratchCharged += delta
		w.rowScratch = make([]byte, 0, newCap)
	}
	w.rowScratch = joinSpillAppendTuple(w.rowScratch[:0], row)

	if len(w.rowScratch) >= w.chunkTarget {
		if err := w.flushPart(p); err != nil {
			return err
		}
		if err := w.store.AppendChunk(p, w.rowScratch, 1); err != nil {
			return err
		}
		if cap(w.rowScratch) > w.chunkTarget*2 {
			if w.budget != nil && w.scratchCharged > 0 {
				w.budget.releaseBytes(w.scratchCharged)
			}
			w.scratchCharged = 0
			w.rowScratch = nil
		}
		return nil
	}

	if w.partRecs[p] > 0 && len(w.partBufs[p])+len(w.rowScratch) > w.chunkTarget {
		if err := w.flushPart(p); err != nil {
			return err
		}
	}
	if len(w.partBufs[p])+len(w.rowScratch) > cap(w.partBufs[p]) {
		oldCap := cap(w.partBufs[p])
		newCap := oldCap * 2
		if newCap < 256 {
			newCap = 256
		}
		if newCap > w.chunkTarget {
			newCap = w.chunkTarget
		}
		if minCap := len(w.partBufs[p]) + len(w.rowScratch); newCap < minCap {
			newCap = minCap
		}
		delta := int64(newCap - oldCap)
		if w.budget != nil && delta > 0 {
			if err := w.budget.addBytes(delta); err != nil {
				w.budget.releaseBytes(delta)
				return err
			}
		}
		w.bufCharged += delta
		nb := make([]byte, len(w.partBufs[p]), newCap)
		copy(nb, w.partBufs[p])
		w.partBufs[p] = nb
	}
	w.partBufs[p] = append(w.partBufs[p], w.rowScratch...)
	w.partRecs[p]++
	if len(w.partBufs[p]) >= w.chunkTarget {
		return w.flushPart(p)
	}
	return nil
}

func (w *joinSpillPartitionWriter) FlushAll(ctx context.Context) error {
	for p := range w.partBufs {
		if w.partRecs[p] > 0 {
			if err := ctx.Err(); err != nil {
				w.Release()
				return err
			}
			if err := w.store.AppendChunk(p, w.partBufs[p], w.partRecs[p]); err != nil {
				w.Release()
				return err
			}
			w.partRecs[p] = 0
		}
	}
	w.Release()
	return nil
}

// spillRowCollector buffers rows in memory up to spillTrigger bytes and then
// transparently spills to a partitioned internal/queryspill.Store.
type spillRowCollector struct {
	ctx          context.Context
	schema       *memTable
	budget       *memBudget
	numParts     int
	maxOpen      int
	partKeySlot  int // >= 0: hash row[partKeySlot]; < 0: round-robin
	seed         uint64
	maxMem       int64
	spillTrigger int64
	prefix       string

	spilled     bool
	rows        [][]query.Value
	bufBytes    int64
	rowsCharged int64
	totalRows   int64

	store     *queryspill.Store
	writer    *joinSpillPartitionWriter
	curMem    atomic.Int64
	peakMem   atomic.Int64
	rrCounter uint64
}

func chooseJoinSpillChunkTarget(maxMem int64, numParts int) int {
	if numParts < 1 {
		numParts = 1
	}
	target := joinCTESpillChunkTarget
	if maxMem > 0 {
		perPart := int(maxMem / int64(numParts*4))
		if perPart < target {
			target = perPart
		}
		half := int(maxMem / 2)
		if half < target {
			target = half
		}
		if target < 1024 {
			if half >= 1024 {
				target = 1024
			} else if half > 0 {
				target = half
			} else {
				target = 256
			}
		}
	}
	return target
}

func chooseJoinSpillTrigger(remBudget int64) int64 {
	if remBudget <= 0 {
		return 0
	}
	// Under production budgets (> 4 MiB), keep medium CTEs (e.g., q014 single-day
	// per_min) in RAM up to 75% of collectorBudget (~37.5% of total remaining
	// query budget) instead of spilling prematurely at 20% and cascading through
	// multi-stage disk joins. Under tight/test budgets (<= 4 MiB), keep a 25%
	// trigger so spill paths remain exercised under 512 KiB - 1 MiB limits.
	if remBudget > 4<<20 {
		return remBudget - remBudget/4
	}
	t := remBudget / 4
	if t < 24<<10 {
		t = 24 << 10
	}
	if t > remBudget/2 {
		t = remBudget / 2
	}
	if t < 1024 {
		t = remBudget / 2
	}
	return t
}

func newSpillRowCollector(
	ctx context.Context,
	schema *memTable,
	budget *memBudget,
	partKeySlot int,
	numParts, maxOpen int,
	maxMem, spillTrigger int64,
	prefix string,
) *spillRowCollector {
	if numParts < 1 {
		numParts = 1
	}
	if maxOpen < 1 {
		maxOpen = 1
	}
	return &spillRowCollector{
		ctx:          ctx,
		schema:       schema,
		budget:       budget,
		numParts:     numParts,
		maxOpen:      maxOpen,
		partKeySlot:  partKeySlot,
		maxMem:       maxMem,
		spillTrigger: spillTrigger,
		prefix:       prefix,
	}
}

func (c *spillRowCollector) closeOnError() {
	if c.writer != nil {
		c.writer.Release()
		c.writer = nil
	}
	if c.store != nil {
		c.store.Close()
		c.store = nil
	}
	if c.budget != nil && c.rowsCharged > 0 {
		c.budget.releaseBytes(c.rowsCharged)
		c.rowsCharged = 0
	}
	c.rows = nil
	c.bufBytes = 0
}

func (c *spillRowCollector) partitionForRow(row []query.Value) int {
	if c.numParts <= 1 {
		return 0
	}
	if c.partKeySlot >= 0 && c.partKeySlot < len(row) {
		return joinSpillPartIndex(joinSpillHashValue(row[c.partKeySlot], c.seed), c.numParts)
	}
	idx := int(c.rrCounter % uint64(c.numParts))
	c.rrCounter++
	return idx
}

func (c *spillRowCollector) activateSpill() error {
	c.spilled = true
	c.store = newJoinSpillStore(c.numParts, c.maxOpen, c.maxMem, &c.curMem, &c.peakMem, c.prefix)
	c.writer = newJoinSpillPartitionWriter(c.store, c.budget, c.numParts, c.maxMem)
	buffered := c.rows
	c.rows = nil
	c.bufBytes = 0
	// Release buffered-row budget before draining into the spill writer so
	// OOM-triggered spill transitions have headroom for writer staging buffers.
	if c.budget != nil && c.rowsCharged > 0 {
		c.budget.releaseBytes(c.rowsCharged)
		c.rowsCharged = 0
	}
	defer clear(buffered)
	for i, r := range buffered {
		buffered[i] = nil
		if err := c.appendToSpill(r); err != nil {
			return err
		}
	}
	return nil
}

func joinSpillEncodedValueLen(v query.Value) int64 {
	switch v.Kind {
	case query.KindMissing, query.KindNull:
		return 1
	case query.KindBool:
		return 2
	case query.KindInt64, query.KindDateTime, query.KindUint64, query.KindFloat64:
		return 9
	case query.KindBytes:
		return 13 + int64(len(v.Bytes))
	case query.KindString, query.KindObjectID:
		return 5 + int64(len(v.Bytes))
	case query.KindArray, query.KindObject:
		n := int64(5)
		for _, el := range v.Elems {
			n += joinSpillEncodedValueLen(el)
		}
		return n
	default:
		return 1
	}
}

func joinSpillEncodedTupleLen(row []query.Value) int64 {
	var total int64
	for _, v := range row {
		total += joinSpillEncodedValueLen(v)
	}
	return total
}

func (c *spillRowCollector) appendToSpill(row []query.Value) error {
	return c.writer.WriteRow(c.partitionForRow(row), row)
}

func (c *spillRowCollector) addRow(row []query.Value) error {
	if c.totalRows&1023 == 0 {
		if err := c.ctx.Err(); err != nil {
			return err
		}
	}
	c.totalRows++
	if c.spilled {
		return c.appendToSpill(row)
	}
	est := estimateRowBytes(row)
	if c.spillTrigger > 0 && c.bufBytes+est > c.spillTrigger {
		if err := c.activateSpill(); err != nil {
			return err
		}
		return c.appendToSpill(row)
	}
	if c.budget != nil && est > 0 {
		if err := c.budget.addBytes(est); err != nil {
			c.budget.releaseBytes(est)
			if errors.Is(err, query.ErrMemoryLimitExceeded) && c.spillTrigger > 0 {
				if sErr := c.activateSpill(); sErr != nil {
					return sErr
				}
				return c.appendToSpill(row)
			}
			return err
		}
		c.rowsCharged += est
	}
	c.bufBytes += est
	c.rows = append(c.rows, row)
	return nil
}

func (c *spillRowCollector) finish(budget *memBudget) (*memTable, *spilledCTERel, error) {
	if !c.spilled {
		if budget != nil {
			if budget == c.budget {
				if rem := c.bufBytes - c.rowsCharged; rem > 0 {
					if err := budget.addBytes(rem); err != nil {
						budget.releaseBytes(rem)
						return nil, nil, err
					}
				}
				c.rowsCharged = 0
			} else {
				if c.budget != nil && c.rowsCharged > 0 {
					c.budget.releaseBytes(c.rowsCharged)
					c.rowsCharged = 0
				}
				if c.bufBytes > 0 {
					if err := budget.addBytes(c.bufBytes); err != nil {
						budget.releaseBytes(c.bufBytes)
						return nil, nil, err
					}
				}
			}
		} else if c.budget != nil && c.rowsCharged > 0 {
			c.budget.releaseBytes(c.rowsCharged)
			c.rowsCharged = 0
		}
		tbl := c.schema.cloneWithAlias("", "")
		tbl.rows = c.rows
		c.rows = nil
		c.bufBytes = 0
		return tbl, nil, nil
	}
	if err := c.writer.FlushAll(c.ctx); err != nil {
		c.closeOnError()
		return nil, nil, err
	}
	c.writer = nil
	if err := c.store.SealForRead(); err != nil {
		c.closeOnError()
		return nil, nil, err
	}
	rel := &spilledCTERel{
		schema:      c.schema,
		store:       c.store,
		numParts:    c.numParts,
		partKeySlot: c.partKeySlot,
		totalRows:   c.totalRows,
	}
	c.store = nil
	return nil, rel, nil
}

// --- Materialization fallback for spilled CTEs reaching standard paths ---

func (ec *extendedExecCtx) hasCTE(name string) bool {
	if ec == nil || name == "" {
		return false
	}
	if _, ok := ec.ctes[name]; ok {
		return true
	}
	if _, ok := ec.spilledCTEs[name]; ok {
		return true
	}
	return false
}

// activeSpilledCTE returns the spilled CTE relation for name unless an inner
// scope has shadowed name with a newer materialized entry in ec.ctes.
// Every spill write clears ec.ctes[name], so presence in ec.ctes always wins.
func (ec *extendedExecCtx) activeSpilledCTE(name string) *spilledCTERel {
	if ec == nil || name == "" || len(ec.spilledCTEs) == 0 {
		return nil
	}
	if _, shadowed := ec.ctes[name]; shadowed {
		return nil
	}
	return ec.spilledCTEs[name]
}

// allCTESchemas returns a map of all active CTE schemas (both materialized and
// spilled), giving ec.ctes precedence over shadowed ec.spilledCTEs entries.
// When no CTEs have spilled, it returns ec.ctes directly with zero allocations.
func (ec *extendedExecCtx) allCTESchemas() map[string]*memTable {
	if ec == nil || len(ec.spilledCTEs) == 0 {
		return ec.ctes
	}
	merged := make(map[string]*memTable, len(ec.ctes)+len(ec.spilledCTEs))
	for k, rel := range ec.spilledCTEs {
		if rel != nil && rel.schema != nil {
			merged[k] = rel.schema
		}
	}
	for k, v := range ec.ctes {
		merged[k] = v
	}
	return merged
}

func (ec *extendedExecCtx) totalSpillCacheBytes() int64 {
	if ec == nil || len(ec.spilledCTEs) == 0 {
		return 0
	}
	var sum int64
	for _, rel := range ec.spilledCTEs {
		if rel != nil && rel.cachedMatBytes > 0 {
			sum += rel.cachedMatBytes
		}
	}
	return sum
}

func (ec *extendedExecCtx) selectMayReferenceView(stmt *SelectStmt) bool {
	if ec == nil || ec.mgr == nil || stmt == nil {
		return false
	}
	var walk func(s *SelectStmt, localCTEs map[string]bool) bool
	walk = func(s *SelectStmt, localCTEs map[string]bool) bool {
		if s == nil {
			return false
		}
		if len(s.With) > 0 {
			nextLocal := make(map[string]bool, len(localCTEs)+len(s.With))
			for k, v := range localCTEs {
				nextLocal[k] = v
			}
			for _, cte := range s.With {
				if walk(cte.Query, nextLocal) {
					return true
				}
				nextLocal[cte.Name] = true
			}
			localCTEs = nextLocal
		}
		checkTable := func(name string) bool {
			if name == "" || localCTEs[name] || ec.hasCTE(name) {
				return false
			}
			_, found, err := LookupViewSelect(ec.ctx, ec.mgr, name)
			return err != nil || found
		}
		if s.From.Subquery != nil {
			if walk(s.From.Subquery, localCTEs) {
				return true
			}
		} else if checkTable(s.From.Name) {
			return true
		}
		if s.Join != nil {
			if s.Join.Subquery != nil {
				if walk(s.Join.Subquery, localCTEs) {
					return true
				}
			} else if checkTable(s.Join.Table) {
				return true
			}
		}
		for _, ej := range s.ExtraJoins {
			if ej.Subquery != nil {
				if walk(ej.Subquery, localCTEs) {
					return true
				}
			} else if checkTable(ej.Table) {
				return true
			}
		}
		if s.recursive != nil && walk(s.recursive.term, localCTEs) {
			return true
		}
		if s.setOp != nil {
			for _, br := range s.setOp.branches {
				if walk(br.rhs, localCTEs) {
					return true
				}
			}
		}
		return false
	}
	return walk(stmt, nil)
}

func (ec *extendedExecCtx) materializeSpilledCTE(rel *spilledCTERel, alias, tableName string) (*memTable, error) {
	if rel == nil {
		return nil, nil
	}
	if rel.cachedMat != nil {
		return rel.cachedMat.cloneWithAlias(alias, tableName), nil
	}
	base := rel.schema.cloneWithAlias("", "")
	var scratch []byte
	var loadedBytes int64
	for p := 0; p < rel.numParts; p++ {
		if err := rel.forEachPartitionRow(ec.ctx, p, &scratch, func(row []query.Value) error {
			rb := estimateRowBytes(row)
			if err := ec.budget.addBytes(rb); err != nil {
				ec.budget.releaseBytes(rb)
				return err
			}
			loadedBytes += rb
			base.rows = append(base.rows, row)
			return nil
		}); err != nil {
			if loadedBytes > 0 {
				ec.budget.releaseBytes(loadedBytes)
			}
			return nil, err
		}
	}
	rel.cachedMat = base
	rel.cachedMatBytes = loadedBytes
	rel.cachedMatBudget = ec.budget
	return base.cloneWithAlias(alias, tableName), nil
}

// --- CTE Co-Partition Hint Discovery ---

type ctePartitionPlan struct {
	partCol                map[string]string // cteName -> preferred partition column name
	refCount               map[string]int    // cteName -> reference count across statement
	hasJoinOrSetOpOrExists bool              // true when statement contains a JOIN, set-op, or EXISTS
}

func inferCTEPartitionHints(stmt *SelectStmt) ctePartitionPlan {
	plan := ctePartitionPlan{
		partCol:  make(map[string]string, len(stmt.With)),
		refCount: make(map[string]int, len(stmt.With)),
	}
	if stmt == nil || len(stmt.With) == 0 {
		return plan
	}
	cteSet := make(map[string]bool, len(stmt.With))
	for _, c := range stmt.With {
		cteSet[c.Name] = true
	}
	setHint := func(cteName, col string) {
		if !cteSet[cteName] || col == "" {
			return
		}
		if _, exists := plan.partCol[cteName]; !exists {
			plan.partCol[cteName] = col
		}
	}

	// Map simple derived subquery (SELECT ... FROM cte) -> (cteName, aliasCol -> baseCol).
	extractSimpleCTESubquery := func(sub *SelectStmt) (string, map[string]string) {
		if sub == nil || sub.From.Subquery != nil || sub.From.TableFunc != nil || !cteSet[sub.From.Name] {
			return "", nil
		}
		if sub.Join != nil || len(sub.ExtraJoins) > 0 || len(sub.GroupBy) > 0 || sub.setOp != nil {
			return "", nil
		}
		colMap := make(map[string]string, len(sub.Select))
		for _, item := range sub.Select {
			if item.Star || item.Expr == nil {
				continue
			}
			if id, ok := item.Expr.(*IdentExpr); ok && len(id.Parts) > 0 {
				base := id.Parts[len(id.Parts)-1]
				out := item.Alias
				if out == "" {
					out = base
				}
				colMap[strings.ToLower(out)] = base
			}
		}
		return sub.From.Name, colMap
	}

	type aliasTarget struct {
		cteName string
		colMap  map[string]string // lower(exposedCol) -> baseCTECol (nil means identity)
	}

	var walkSelect func(s *SelectStmt)
	var walkExpr func(e Expr, scope map[string]aliasTarget)

	walkExpr = func(e Expr, scope map[string]aliasTarget) {
		if e == nil {
			return
		}
		switch n := e.(type) {
		case *ExistsExpr:
			plan.hasJoinOrSetOpOrExists = true
			if n.Query != nil {
				// Detect correlated equijoin predicate inside EXISTS/NOT EXISTS (e.g., q098).
				if n.Query.From.Subquery == nil && cteSet[n.Query.From.Name] && n.Query.Where != nil {
					innerAlias := n.Query.From.Alias
					if innerAlias == "" {
						innerAlias = n.Query.From.Name
					}
					for _, conj := range splitJoinConjuncts(n.Query.Where, nil) {
						be, ok := conj.(*BinaryExpr)
						if !ok || be.Op != query.OpEq {
							continue
						}
						li, lok := be.Left.(*IdentExpr)
						ri, rok := be.Right.(*IdentExpr)
						if !lok || !rok || len(li.Parts) < 2 || len(ri.Parts) < 2 {
							continue
						}
						lQual, lCol := li.Parts[0], li.Parts[len(li.Parts)-1]
						rQual, rCol := ri.Parts[0], ri.Parts[len(ri.Parts)-1]
						if sourceMatchesQualifier(lQual, innerAlias, n.Query.From.Name) {
							if tgt, ok := scope[rQual]; ok {
								baseCol := rCol
								if tgt.colMap != nil {
									if mapped, ok := tgt.colMap[strings.ToLower(rCol)]; ok {
										baseCol = mapped
									}
								}
								setHint(n.Query.From.Name, lCol)
								setHint(tgt.cteName, baseCol)
							}
						} else if sourceMatchesQualifier(rQual, innerAlias, n.Query.From.Name) {
							if tgt, ok := scope[lQual]; ok {
								baseCol := lCol
								if tgt.colMap != nil {
									if mapped, ok := tgt.colMap[strings.ToLower(lCol)]; ok {
										baseCol = mapped
									}
								}
								setHint(n.Query.From.Name, rCol)
								setHint(tgt.cteName, baseCol)
							}
						}
					}
				}
				walkSelect(n.Query)
			}
		case *InSubqueryExpr:
			walkExpr(n.Child, scope)
			walkSelect(n.Query)
		case *SubqueryExpr:
			walkSelect(n.Query)
		case *BinaryExpr:
			walkExpr(n.Left, scope)
			walkExpr(n.Right, scope)
		case *UnaryExpr:
			walkExpr(n.Child, scope)
		case *CaseExpr:
			walkExpr(n.Operand, scope)
			walkExpr(n.Else, scope)
			for _, w := range n.Whens {
				walkExpr(w.Cond, scope)
				walkExpr(w.Result, scope)
			}
		case *FuncExpr:
			for _, a := range n.Args {
				walkExpr(a, scope)
			}
		case *CastExpr:
			walkExpr(n.Expr, scope)
		case *BetweenExpr:
			walkExpr(n.Child, scope)
			walkExpr(n.Low, scope)
			walkExpr(n.High, scope)
		case *InExpr:
			walkExpr(n.Child, scope)
			for _, it := range n.List {
				walkExpr(it, scope)
			}
		}
	}

	walkSelect = func(s *SelectStmt) {
		if s == nil {
			return
		}
		if s.setOp != nil {
			plan.hasJoinOrSetOpOrExists = true
			// For SELECT ip FROM early EXCEPT SELECT ip FROM late (q022), partition both on col 0.
			collectBranchHint := func(br *SelectStmt) {
				if br != nil && br.From.Subquery == nil && cteSet[br.From.Name] && len(br.Select) > 0 && !br.Select[0].Star {
					if id, ok := br.Select[0].Expr.(*IdentExpr); ok && len(id.Parts) > 0 {
						setHint(br.From.Name, id.Parts[len(id.Parts)-1])
					}
				}
			}
			collectBranchHint(s)
			for _, br := range s.setOp.branches {
				collectBranchHint(br.rhs)
				walkSelect(br.rhs)
			}
		}

		scope := make(map[string]aliasTarget, 4)
		registerRef := func(name, alias string, sub *SelectStmt) {
			if sub != nil {
				if cname, cmap := extractSimpleCTESubquery(sub); cname != "" {
					if alias != "" {
						scope[alias] = aliasTarget{cteName: cname, colMap: cmap}
					}
				}
				walkSelect(sub)
				return
			}
			if cteSet[name] {
				plan.refCount[name]++
				t := aliasTarget{cteName: name}
				scope[name] = t
				if alias != "" {
					scope[alias] = t
				}
			}
		}
		registerRef(s.From.Name, s.From.Alias, s.From.Subquery)
		var joins []*JoinClause
		if s.Join != nil {
			joins = append(joins, s.Join)
		}
		joins = append(joins, s.ExtraJoins...)
		for _, j := range joins {
			registerRef(j.Table, j.Alias, j.Subquery)
		}

		// Record equijoin key hints for any CTE participating in a join.
		if len(joins) > 0 {
			plan.hasJoinOrSetOpOrExists = true
		}
		for _, j := range joins {
			var pairs []joinEquiKeyPair
			if j.OnExpr == nil {
				li, ri := j.equalityKeys()
				if li != nil && ri != nil {
					pairs = []joinEquiKeyPair{{leftID: li, rightID: ri}}
				}
			} else {
				for _, conj := range splitJoinConjuncts(j.OnExpr, nil) {
					be, ok := conj.(*BinaryExpr)
					if !ok || be.Op != query.OpEq {
						continue
					}
					li, lok := be.Left.(*IdentExpr)
					ri, rok := be.Right.(*IdentExpr)
					if lok && rok {
						pairs = append(pairs, joinEquiKeyPair{leftID: li, rightID: ri})
					}
				}
			}
			for _, p := range pairs {
				for _, id := range []*IdentExpr{p.leftID, p.rightID} {
					if len(id.Parts) >= 2 {
						if tgt, ok := scope[id.Parts[0]]; ok {
							col := id.Parts[len(id.Parts)-1]
							if tgt.colMap != nil {
								if mapped, ok := tgt.colMap[strings.ToLower(col)]; ok {
									col = mapped
								}
							}
							setHint(tgt.cteName, col)
						}
					}
				}
			}
		}

		// Single-CTE GROUP BY hint (e.g., stats GROUP BY net24 over per_min in q014).
		if len(joins) == 0 && s.From.Subquery == nil && cteSet[s.From.Name] && len(s.GroupBy) > 0 {
			if id, ok := s.GroupBy[0].(*IdentExpr); ok && len(id.Parts) > 0 {
				setHint(s.From.Name, id.Parts[len(id.Parts)-1])
			}
		}

		walkExpr(s.Where, scope)
		walkExpr(s.Having, scope)
		for _, item := range s.Select {
			if !item.Star {
				walkExpr(item.Expr, scope)
			}
		}
	}

	for _, c := range stmt.With {
		walkSelect(c.Query)
	}
	walkSelect(stmt)
	return plan
}

// --- Spillable CTE & Subquery Evaluation ---

func (ec *extendedExecCtx) canUseJoinCTESpill() bool {
	if ec == nil || ec.loadTable != nil {
		return false
	}
	if ec.budget != nil && ec.budget.limit > 0 && ec.budget.limit < minJoinCTESpillBudgetBytes {
		return false
	}
	return true
}

func (ec *extendedExecCtx) remainingSpillBudget() int64 {
	if ec == nil || ec.budget == nil || ec.budget.limit <= 0 {
		return defaultExtendedMaxMemoryBytes
	}
	rem := ec.budget.limit - ec.budget.used
	if rem < 0 {
		return 0
	}
	return rem
}

func selectHasWindowExprs(stmt *SelectStmt) bool {
	if stmt == nil {
		return false
	}
	if stmt.Join != nil && exprContainsWindow(stmt.Join.OnExpr) {
		return true
	}
	for _, ej := range stmt.ExtraJoins {
		if exprContainsWindow(ej.OnExpr) {
			return true
		}
	}
	for _, item := range stmt.Select {
		if !item.Star && exprContainsWindow(item.Expr) {
			return true
		}
	}
	for _, ob := range stmt.OrderBy {
		if exprContainsWindow(ob.Expr) {
			return true
		}
	}
	return exprContainsWindow(stmt.Where) || exprContainsWindow(stmt.Having)
}

func selectHasSubqueryExprs(stmt *SelectStmt) bool {
	if stmt == nil {
		return false
	}
	if stmt.Join != nil && exprHasAnySubquery(stmt.Join.OnExpr) {
		return true
	}
	for _, ej := range stmt.ExtraJoins {
		if exprHasAnySubquery(ej.OnExpr) {
			return true
		}
	}
	if exprHasAnySubquery(stmt.Where) || exprHasAnySubquery(stmt.Having) || exprHasAnySubquery(stmt.Limit) || exprHasAnySubquery(stmt.Offset) {
		return true
	}
	for _, row := range stmt.Values {
		for _, cell := range row {
			if exprHasAnySubquery(cell) {
				return true
			}
		}
	}
	for _, item := range stmt.Select {
		if !item.Star && exprHasAnySubquery(item.Expr) {
			return true
		}
	}
	for _, g := range stmt.GroupBy {
		if exprHasAnySubquery(g) {
			return true
		}
	}
	for _, ob := range stmt.OrderBy {
		if exprHasAnySubquery(ob.Expr) {
			return true
		}
	}
	return false
}

func selectTreeHasSubqueryExprs(stmt *SelectStmt) bool {
	if stmt == nil {
		return false
	}
	if selectHasSubqueryExprs(stmt) {
		return true
	}
	for _, cte := range stmt.With {
		if selectTreeHasSubqueryExprs(cte.Query) {
			return true
		}
	}
	if stmt.From.Subquery != nil && selectTreeHasSubqueryExprs(stmt.From.Subquery) {
		return true
	}
	if stmt.Join != nil && stmt.Join.Subquery != nil && selectTreeHasSubqueryExprs(stmt.Join.Subquery) {
		return true
	}
	for _, ej := range stmt.ExtraJoins {
		if ej.Subquery != nil && selectTreeHasSubqueryExprs(ej.Subquery) {
			return true
		}
	}
	if stmt.recursive != nil && selectTreeHasSubqueryExprs(stmt.recursive.term) {
		return true
	}
	if stmt.setOp != nil {
		for _, br := range stmt.setOp.branches {
			if selectTreeHasSubqueryExprs(br.rhs) {
				return true
			}
		}
	}
	return false
}

func selectHasAdvisoryLocks(stmt *SelectStmt) bool {
	if stmt == nil {
		return false
	}
	if stmt.Join != nil && exprHasAdvisoryLockFunc(stmt.Join.OnExpr) {
		return true
	}
	for _, ej := range stmt.ExtraJoins {
		if exprHasAdvisoryLockFunc(ej.OnExpr) {
			return true
		}
	}
	if exprHasAdvisoryLockFunc(stmt.Where) || exprHasAdvisoryLockFunc(stmt.Having) {
		return true
	}
	for _, item := range stmt.Select {
		if !item.Star && exprHasAdvisoryLockFunc(item.Expr) {
			return true
		}
	}
	for _, g := range stmt.GroupBy {
		if exprHasAdvisoryLockFunc(g) {
			return true
		}
	}
	for _, ob := range stmt.OrderBy {
		if exprHasAdvisoryLockFunc(ob.Expr) {
			return true
		}
	}
	return false
}

// tryEvalNativeSpillableQuery executes a single-table native columnar GROUP BY
// (or SELECT DISTINCT lowered to GROUP BY) query via GroupRowSink, returning a
// *memTable if it fits comfortably under spillTrigger or a partitioned
// *spilledCTERel backed by internal/queryspill.Store if it exceeds spillTrigger.
func (ec *extendedExecCtx) tryEvalNativeSpillableQuery(
	stmt *SelectStmt,
	cteName string,
	colAliases []string,
	exactColAliases bool,
	partColHint string,
	wantParts int,
) (*memTable, *spilledCTERel, bool, error) {
	if !ec.canUseJoinCTESpill() || stmt == nil {
		return nil, nil, false, nil
	}
	if len(stmt.With) > 0 || stmt.setOp != nil || stmt.recursive != nil || stmt.Values != nil || stmt.Locking != nil {
		return nil, nil, false, nil
	}
	if stmt.From.Name == "" || stmt.From.Subquery != nil || stmt.From.TableFunc != nil || stmt.From.Lateral {
		return nil, nil, false, nil
	}
	if stmt.Join != nil || len(stmt.ExtraJoins) > 0 || stmt.Unnest != nil {
		return nil, nil, false, nil
	}
	if len(stmt.OrderBy) > 0 || stmt.Limit != nil || stmt.Offset != nil {
		return nil, nil, false, nil
	}
	if ec.hasCTE(stmt.From.Name) {
		return nil, nil, false, nil
	}
	if selectHasWindowExprs(stmt) || selectHasSubqueryExprs(stmt) || selectHasAdvisoryLocks(stmt) {
		return nil, nil, false, nil
	}

	// Accept either explicit GROUP BY or SELECT DISTINCT over non-star non-agg columns.
	nativeStmt := stmt
	if len(stmt.GroupBy) == 0 {
		if !stmt.Distinct || stmt.Having != nil || len(stmt.Select) == 0 {
			return nil, nil, false, nil
		}
		grpExprs := make([]Expr, 0, len(stmt.Select))
		for _, item := range stmt.Select {
			if item.Star || item.Expr == nil || containsNonWindowAggregate(item.Expr) {
				return nil, nil, false, nil
			}
			// Never lower SELECT DISTINCT <literal> to GROUP BY <literal> because
			// integer literals are interpreted as positional GROUP BY ordinals.
			if _, isLit := item.Expr.(*LiteralExpr); isLit {
				return nil, nil, false, nil
			}
			grpExprs = append(grpExprs, item.Expr)
		}
		cp := *stmt
		cp.Distinct = false
		cp.GroupBy = grpExprs
		nativeStmt = &cp
	} else if stmt.Distinct {
		return nil, nil, false, nil
	}
	for _, item := range nativeStmt.Select {
		if item.Star {
			return nil, nil, false, nil
		}
	}

	selIsPart, pErr := selectInvolvesPartitionedParent(ec.mgr, nativeStmt)
	if pErr != nil {
		return nil, nil, false, pErr
	}
	if selIsPart {
		return nil, nil, false, nil
	}

	col, err := ec.mgr.OpenCollection(nativeStmt.From.Name)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, nil, false, nil
		}
		return nil, nil, false, err
	}
	meta := col.Meta()
	if meta.Options.ColumnStore == nil || !meta.Options.ColumnStore.Enabled || meta.Options.DocumentFormat == collections.DocumentFormatBSON {
		return nil, nil, false, nil
	}
	if selectHasMixedJSONWithLookup(nativeStmt, meta, nil) {
		return nil, nil, false, nil
	}

	remBudget := ec.remainingSpillBudget()
	if remBudget <= 0 {
		return nil, nil, true, fmt.Errorf("%w: query memory limit exceeded (%d > %d bytes)", query.ErrMemoryLimitExceeded, ec.budget.used, ec.budget.limit)
	}
	// Partition remBudget into disjoint reservations for the native aggregate
	// plan and its streaming GroupRowSink collector so their overlapping
	// allocations during sink emission cannot exceed ec.budget.limit.
	nativeBudget := remBudget / 2
	collectorBudget := remBudget - nativeBudget
	if nativeBudget < 1 {
		nativeBudget = 1
	}
	numParts, maxOpen := chooseJoinSpillLayout(collectorBudget)
	if wantParts > 0 {
		numParts = wantParts
		if maxOpen > numParts {
			maxOpen = numParts
		}
	}
	spillTrigger := chooseJoinSpillTrigger(collectorBudget)

	// Build a preliminary compiler call without GroupRowSink to discover output columns,
	// or wire GroupRowSink lazily via a closure capturing cs.
	var (
		cs         *CompiledSelect
		collector  *spillRowCollector
		sinkCalled bool
		schema     *memTable
		partSlot   = -1
	)
	initCollector := func(cols []string) error {
		if collector != nil {
			return nil
		}
		if len(colAliases) > 0 {
			if exactColAliases && len(colAliases) != len(cols) {
				return fmt.Errorf("%w: CTE %q declares %d columns, query produces %d", ErrSyntax, cteName, len(colAliases), len(cols))
			}
			if !exactColAliases && len(colAliases) > len(cols) {
				return fmt.Errorf("%w: table %q has %d columns available but %d columns specified", ErrSyntax, cteName, len(cols), len(colAliases))
			}
		}
		schema = newMemTable(cols)
		schema.asPGArrayCols = cs.AsPGArrayCols
		schema.asJSONBCols = cs.AsJSONBCols
		schema.decodedJSONCols = cs.DecodedJSONCols
		if len(cs.DocBackedCols) > 0 {
			schema.docBackedCols = cs.DocBackedCols
		} else {
			schema.markNativeProjectionDocBackedCols(nativeStmt)
		}
		schema.markNativeProjectionScalarTypes(nativeStmt, meta.Options.RowSchema)
		schema = normalizeDerivedMemTable(schema, nativeStmt)
		if len(colAliases) > 0 {
			if exactColAliases {
				renamed := newMemTable(colAliases)
				renamed.inheritColumnMetadata(schema)
				schema = renamed
			} else {
				renamed, rErr := renameMemTableColumns(schema, cteName, colAliases)
				if rErr != nil {
					return rErr
				}
				schema = renamed
			}
		}
		if partColHint != "" {
			for i, cn := range schema.columns {
				if strings.EqualFold(cn, partColHint) {
					partSlot = i
					break
				}
			}
		}
		if partSlot < 0 && len(schema.columns) > 0 {
			partSlot = 0
		}
		collector = newSpillRowCollector(ec.ctx, schema, ec.budget, partSlot, numParts, maxOpen, collectorBudget, spillTrigger, "treedb-cte-spill-*")
		return nil
	}

	extractRow := func(r query.Row, ncols int) []query.Value {
		row := make([]query.Value, ncols)
		if len(cs.JoinExtracts) > 0 {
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
				row[je.OutColIdx] = v
			}
		} else {
			for i := range row {
				if i < len(r.Values) {
					row[i] = r.Values[i]
				} else {
					row[i] = query.NullValue()
				}
			}
		}
		return row
	}

	opts := ec.opts
	opts.NullSemantics = query.NullSemanticsSQL
	opts.MaxMemoryBytes = nativeBudget
	opts.MaxResultBytes = 0 // allow GroupRowSink streaming inside internal CTEs
	if !selectStmtReferencesIDOrDoc(nativeStmt) {
		opts.OmitRowID = true
		opts.SkipOrderByDocIDTieBreak = true
	}
	opts.GroupRowSink = func(r query.Row) error {
		sinkCalled = true
		cols := cs.Columns
		if len(cols) == 0 {
			cols = r.Columns
		}
		if iErr := initCollector(cols); iErr != nil {
			return iErr
		}
		return collector.addRow(extractRow(r, len(cols)))
	}

	cs, err = compileSelectWithContext(ec.ctx, col, ec.mgr, nativeStmt, ec.params, opts, DatabaseNameFromContext(ec.ctx))
	if err != nil {
		if errors.Is(err, ErrUnsupportedSQL) || errors.Is(err, query.ErrUnsupportedPlan) {
			return nil, nil, false, nil
		}
		return nil, nil, true, err
	}
	if cs.LimitZero {
		tbl := newMemTable(cs.Columns)
		tbl.markNativeProjectionScalarTypes(nativeStmt, meta.Options.RowSchema)
		tbl = normalizeDerivedMemTable(tbl, nativeStmt)
		if len(colAliases) > 0 {
			if exactColAliases {
				if len(colAliases) != len(tbl.columns) {
					return nil, nil, true, fmt.Errorf("%w: CTE %q declares %d columns, query produces %d", ErrSyntax, cteName, len(colAliases), len(tbl.columns))
				}
				renamed := newMemTable(colAliases)
				renamed.inheritColumnMetadata(tbl)
				tbl = renamed
			} else {
				renamed, rErr := renameMemTableColumns(tbl, cteName, colAliases)
				if rErr != nil {
					return nil, nil, true, rErr
				}
				tbl = renamed
			}
		}
		return tbl, nil, true, nil
	}

	var nativeReserved int64
	releaseNativeReserve := func() {
		if nativeReserved > 0 {
			ec.budget.releaseBytes(nativeReserved)
			nativeReserved = 0
		}
	}
	if nativeBudget > 0 && ec.budget != nil && ec.budget.limit > 0 {
		if rErr := ec.budget.addBytes(nativeBudget); rErr != nil {
			ec.budget.releaseBytes(nativeBudget)
			return nil, nil, true, rErr
		}
		nativeReserved = nativeBudget
	}
	defer releaseNativeReserve()

	res, err := cs.Plan.Execute(ec.ctx)
	if err != nil {
		if collector != nil {
			collector.closeOnError()
		}
		return nil, nil, true, err
	}
	cols := cs.Columns
	if len(cols) == 0 {
		cols = res.Columns
	}
	if iErr := initCollector(cols); iErr != nil {
		if collector != nil {
			collector.closeOnError()
		}
		return nil, nil, true, iErr
	}
	if !sinkCalled {
		for _, r := range res.Rows {
			if err := collector.addRow(extractRow(r, len(cols))); err != nil {
				collector.closeOnError()
				return nil, nil, true, err
			}
		}
		res.Rows = nil
	}
	// Native plan execution and row draining are done; release its disjoint
	// reservation before finalizing the collector output.
	releaseNativeReserve()

	tbl, spilledRel, err := collector.finish(ec.budget)
	if err != nil {
		return nil, nil, true, err
	}
	if spilledRel != nil {
		if hk := testJoinCTESpillHooks.Load(); hk != nil && hk.onCTESpill != nil {
			pCol := ""
			if spilledRel.partKeySlot >= 0 && spilledRel.partKeySlot < len(spilledRel.schema.columns) {
				pCol = spilledRel.schema.columns[spilledRel.partKeySlot]
			}
			hk.onCTESpill(cteName, pCol, spilledRel.totalRows, spilledRel.store.SpilledBytes())
		}
		return nil, spilledRel, true, nil
	}
	return tbl, nil, true, nil
}

// tryEvalSpillableCTE evaluates one CTE definition in stmt.With, returning
// either an in-memory *memTable, a disk-backed *spilledCTERel, or handled=false
// to fall back to the standard evalSelectWithModeHint path.
func (ec *extendedExecCtx) tryEvalSpillableCTE(
	cte *CTEDef,
	outer *outerScope,
	zeroRowMode bool,
	rnHint *rowNumberTopKHint,
	plan ctePartitionPlan,
) (*memTable, *spilledCTERel, bool, error) {
	if zeroRowMode || outer != nil || !ec.canUseJoinCTESpill() || cte == nil || cte.Query == nil {
		return nil, nil, false, nil
	}
	partHint := plan.partCol[cte.Name]

	// Shape C3: Set operations (EXCEPT/INTERSECT/UNION) referencing a spilled CTE (e.g., q022 vanished).
	if cte.Query.setOp != nil {
		return ec.tryEvalSpilledSetOpCTE(cte, partHint)
	}

	// Shape C1b: Single-table columnar Window Top-K CTE participating in a join
	// (e.g., q007 `firsts` ROW_NUMBER() = 1 over UserID joined with `utot`).
	// Emit reduced Top-K rows directly into a partition-aligned spillRowCollector
	// so large Top-K CTEs spill directly into ec.spilledCTEs co-partitioned on
	// partHint (zero multi-GiB in-RAM memTable and zero re-spilling at join time).
	if rnHint != nil && rnHint.maxRN > 0 && partHint != "" && cte.Query.Join == nil && len(cte.Query.ExtraJoins) == 0 {
		if tbl, rel, handled, err := ec.tryEvalColumnarWindowTopKSpillable(cte.Query, cte.Name, cte.Columns, rnHint, partHint); err != nil || handled {
			return tbl, rel, handled, err
		}
	}

	// Shape C1: Single-table native columnar GROUP BY or SELECT DISTINCT CTE.
	if rnHint == nil {
		if tbl, rel, handled, err := ec.tryEvalNativeSpillableQuery(cte.Query, cte.Name, cte.Columns, true, partHint, 0); err != nil || handled {
			return tbl, rel, handled, err
		}
	}

	// Shape C2: Single-spilled-CTE GROUP BY partitioned on its join/anti-join key
	// (e.g., q014 stats over per_min). Linear non-join multi-stage CTE aggregate
	// chains (e.g., q039) are owned by streaming outer GROUP BY (#2504), so only
	// activate Shape C2 when either the source or derived CTE carries a join/setop
	// partition hint.
	if cte.Query.Join == nil && len(cte.Query.ExtraJoins) == 0 && cte.Query.From.Subquery == nil && cte.Query.From.TableFunc == nil {
		if plan.hasJoinOrSetOpOrExists && (partHint != "" || plan.partCol[cte.Query.From.Name] != "") {
			if srcRel := ec.activeSpilledCTE(cte.Query.From.Name); srcRel != nil {
				return ec.tryEvalGroupByOverSpilledCTE(cte.Query, cte.Name, cte.Columns, srcRel, partHint)
			}
		}
	}

	// Shape C4: Join over spilled CTE(s) with rnHint ROW_NUMBER() Top-K (e.g., q014 peaks).
	if rnHint != nil && rnHint.kind == windowTopKRowNumber && rnHint.maxRN > 0 && cte.Query.Join != nil && len(cte.Query.ExtraJoins) == 0 {
		if ec.selectReferencesSpilledCTE(cte.Query) {
			return ec.tryEvalJoinWindowTopKOverSpilledCTE(cte.Query, cte.Name, cte.Columns, rnHint, partHint)
		}
	}

	return nil, nil, false, nil
}

func (ec *extendedExecCtx) selectReferencesSpilledCTE(stmt *SelectStmt) bool {
	if stmt == nil || len(ec.spilledCTEs) == 0 {
		return false
	}
	if stmt.From.Subquery == nil && ec.activeSpilledCTE(stmt.From.Name) != nil {
		return true
	}
	if stmt.From.Subquery != nil && ec.selectReferencesSpilledCTE(stmt.From.Subquery) {
		return true
	}
	if stmt.Join != nil {
		if stmt.Join.Subquery == nil && ec.activeSpilledCTE(stmt.Join.Table) != nil {
			return true
		}
		if stmt.Join.Subquery != nil && ec.selectReferencesSpilledCTE(stmt.Join.Subquery) {
			return true
		}
	}
	for _, ej := range stmt.ExtraJoins {
		if ej.Subquery == nil && ec.activeSpilledCTE(ej.Table) != nil {
			return true
		}
		if ej.Subquery != nil && ec.selectReferencesSpilledCTE(ej.Subquery) {
			return true
		}
	}
	return false
}

// stmtTreeReferencesSpilledCTE reports whether stmt or any nested subquery /
// CTE / set-op branch references a name currently stored in ec.spilledCTEs.
// Fast paths that only consult ec.ctes must skip statements where this is true
// so spilled CTEs shadowing physical collections are never bypassed.
func (ec *extendedExecCtx) stmtTreeReferencesSpilledCTE(stmt *SelectStmt) bool {
	if stmt == nil || len(ec.spilledCTEs) == 0 {
		return false
	}
	var walkExpr func(e Expr) bool
	walkExpr = func(e Expr) bool {
		if e == nil {
			return false
		}
		switch n := e.(type) {
		case *SubqueryExpr:
			return ec.stmtTreeReferencesSpilledCTE(n.Query)
		case *ExistsExpr:
			return ec.stmtTreeReferencesSpilledCTE(n.Query)
		case *InSubqueryExpr:
			return walkExpr(n.Child) || ec.stmtTreeReferencesSpilledCTE(n.Query)
		case *BinaryExpr:
			return walkExpr(n.Left) || walkExpr(n.Right)
		case *UnaryExpr:
			return walkExpr(n.Child)
		case *BetweenExpr:
			return walkExpr(n.Child) || walkExpr(n.Low) || walkExpr(n.High)
		case *InExpr:
			if walkExpr(n.Child) {
				return true
			}
			for _, item := range n.List {
				if walkExpr(item) {
					return true
				}
			}
		case *LikeExpr:
			return walkExpr(n.Child) || walkExpr(n.Pattern)
		case *FuncExpr:
			for _, a := range n.Args {
				if walkExpr(a) {
					return true
				}
			}
			for _, ob := range n.OrderBy {
				if walkExpr(ob.Expr) {
					return true
				}
			}
			for _, ob := range n.WithinGroup {
				if walkExpr(ob.Expr) {
					return true
				}
			}
		case *CastExpr:
			return walkExpr(n.Expr)
		case *arrayToStringCastExpr:
			return walkExpr(n.Expr)
		case *ArrayExpr:
			for _, elem := range n.Elements {
				if walkExpr(elem) {
					return true
				}
			}
		case *SubscriptExpr:
			return walkExpr(n.Target) || walkExpr(n.Index)
		case *CaseExpr:
			if walkExpr(n.Operand) || walkExpr(n.Else) {
				return true
			}
			for _, w := range n.Whens {
				if walkExpr(w.Cond) || walkExpr(w.Result) {
					return true
				}
			}
		case *WindowExpr:
			if n.Func != nil && walkExpr(n.Func) {
				return true
			}
			if n.Over != nil {
				for _, p := range n.Over.PartitionBy {
					if walkExpr(p) {
						return true
					}
				}
				for _, ob := range n.Over.OrderBy {
					if walkExpr(ob.Expr) {
						return true
					}
				}
				if n.Over.Frame != nil {
					if walkExpr(n.Over.Frame.Start.Offset) || walkExpr(n.Over.Frame.End.Offset) {
						return true
					}
				}
			}
		case *JSONPathExpr:
			return walkExpr(n.Target)
		}
		return false
	}

	for _, cte := range stmt.With {
		if ec.stmtTreeReferencesSpilledCTE(cte.Query) {
			return true
		}
	}
	if stmt.From.Subquery == nil && ec.activeSpilledCTE(stmt.From.Name) != nil {
		return true
	}
	if stmt.From.Subquery != nil && ec.stmtTreeReferencesSpilledCTE(stmt.From.Subquery) {
		return true
	}
	if stmt.From.TableFunc != nil {
		for _, a := range stmt.From.TableFunc.Args {
			if walkExpr(a) {
				return true
			}
		}
	}
	checkJoin := func(j *JoinClause) bool {
		if j == nil {
			return false
		}
		if j.Subquery == nil && ec.activeSpilledCTE(j.Table) != nil {
			return true
		}
		if j.Subquery != nil && ec.stmtTreeReferencesSpilledCTE(j.Subquery) {
			return true
		}
		if j.TableFunc != nil {
			for _, a := range j.TableFunc.Args {
				if walkExpr(a) {
					return true
				}
			}
		}
		return walkExpr(j.OnExpr)
	}
	if checkJoin(stmt.Join) {
		return true
	}
	for _, ej := range stmt.ExtraJoins {
		if checkJoin(ej) {
			return true
		}
	}
	if walkExpr(stmt.Where) || walkExpr(stmt.Having) || walkExpr(stmt.Limit) || walkExpr(stmt.Offset) {
		return true
	}
	for _, item := range stmt.Select {
		if walkExpr(item.Expr) {
			return true
		}
	}
	for _, g := range stmt.GroupBy {
		if walkExpr(g) {
			return true
		}
	}
	for _, ob := range stmt.OrderBy {
		if walkExpr(ob.Expr) {
			return true
		}
	}
	for _, row := range stmt.Values {
		for _, cell := range row {
			if walkExpr(cell) {
				return true
			}
		}
	}
	if stmt.recursive != nil && ec.stmtTreeReferencesSpilledCTE(stmt.recursive.term) {
		return true
	}
	if stmt.setOp != nil {
		for _, br := range stmt.setOp.branches {
			if ec.stmtTreeReferencesSpilledCTE(br.rhs) {
				return true
			}
		}
	}
	return false
}

// --- Shape C3: Spilled SetOp CTE (EXCEPT / INTERSECT / UNION) ---

func (ec *extendedExecCtx) tryEvalSpilledSetOpCTE(cte *CTEDef, partHint string) (*memTable, *spilledCTERel, bool, error) {
	q := cte.Query
	if q == nil || q.setOp == nil || len(q.setOp.branches) != 1 {
		return nil, nil, false, nil
	}
	if len(q.setOp.orderBy) > 0 || q.setOp.limit != nil || q.setOp.offset != nil || q.setOp.locking != nil {
		return nil, nil, false, nil
	}
	br := q.setOp.branches[0]
	if br.rhs == nil || br.rhs.setOp != nil {
		return nil, nil, false, nil
	}
	// Only intercept when at least one branch directly reads a spilled CTE.
	lhsIsSpilled := q.From.Subquery == nil && q.Join == nil && len(q.ExtraJoins) == 0 && ec.activeSpilledCTE(q.From.Name) != nil
	rhsIsSpilled := br.rhs.From.Subquery == nil && br.rhs.Join == nil && len(br.rhs.ExtraJoins) == 0 && ec.activeSpilledCTE(br.rhs.From.Name) != nil
	if !lhsIsSpilled && !rhsIsSpilled {
		return nil, nil, false, nil
	}
	branchEligible := func(bs *SelectStmt) bool {
		if bs == nil || bs.Distinct || bs.Where != nil || len(bs.GroupBy) > 0 || bs.Having != nil {
			return false
		}
		if len(bs.OrderBy) > 0 || bs.Limit != nil || bs.Offset != nil || bs.Unnest != nil || bs.From.TableFunc != nil || bs.Locking != nil || len(bs.With) > 0 || bs.Values != nil || bs.recursive != nil {
			return false
		}
		if selectHasWindowExprs(bs) || selectTreeHasSubqueryExprs(bs) || selectHasAdvisoryLocks(bs) || selectHasVolatileExprs(bs) || ec.selectMayReferenceView(bs) {
			return false
		}
		for _, item := range bs.Select {
			if item.Star || item.Expr == nil || containsNonWindowAggregate(item.Expr) {
				return false
			}
		}
		return true
	}
	if !branchEligible(q) || !branchEligible(br.rhs) {
		return nil, nil, false, nil
	}
	if len(q.Select) == 0 || len(q.Select) != len(br.rhs.Select) {
		return nil, nil, false, nil
	}

	// Resolve both branches into joinInput (reusing spilledCTERel directly when simple pass-through).
	resolveBranch := func(bs *SelectStmt) (*memTable, *spilledCTERel, []*compiledMemExpr, *memTable, error) {
		var baseSchema *memTable
		var memTbl *memTable
		var spRel *spilledCTERel
		if bs.From.Subquery == nil && bs.Join == nil && len(bs.ExtraJoins) == 0 {
			if t, ok := ec.ctes[bs.From.Name]; ok {
				memTbl = t.cloneWithAlias(bs.From.Alias, bs.From.Name)
				baseSchema = memTbl
			} else if r := ec.activeSpilledCTE(bs.From.Name); r != nil {
				spRel = r.withAlias(bs.From.Alias, bs.From.Name)
				baseSchema = spRel.schema
			}
		}
		if baseSchema == nil {
			// Non-CTE branch: evalSelectWithMode already projects bs.Select, so
			// use identity slot projections directly instead of re-evaluating bs.Select.
			cp := *bs
			cp.setOp = nil
			t, err := ec.evalSelectWithMode(&cp, nil, false)
			if err != nil {
				return nil, nil, nil, nil, err
			}
			t = normalizeDerivedMemTable(t, bs)
			if len(t.columns) != len(bs.Select) {
				return nil, nil, nil, nil, fmt.Errorf("%w: set operation branch column count mismatch (%d vs %d)", ErrSyntax, len(t.columns), len(bs.Select))
			}
			projCEs := make([]*compiledMemExpr, len(t.columns))
			for i := range t.columns {
				projCEs[i] = &compiledMemExpr{slotOnly: true, slotIdx: i}
			}
			// Return a 0-row schema copy so spilledCTERel.schema never pins t.rows.
			schemaOnly := newMemTable(t.columns)
			schemaOnly.inheritColumnMetadata(t)
			return t, nil, projCEs, schemaOnly, nil
		}
		baseSchema.databaseName = DatabaseNameFromContext(ec.ctx)
		baseSchema.catalogCtx = ec.ctx
		baseSchema.sessionLookup = SessionParamLookupFromContext(ec.ctx)
		projCEs := make([]*compiledMemExpr, len(bs.Select))
		outCols := make([]string, len(bs.Select))
		for i, item := range bs.Select {
			ce, err := compileMemExpr(item.Expr, baseSchema, ec.params)
			if err != nil {
				return nil, nil, nil, nil, err
			}
			projCEs[i] = ce
			if item.Alias != "" {
				outCols[i] = item.Alias
			} else {
				outCols[i] = baseSchema.defaultProjectionName(item.Expr, fmt.Sprintf("col%d", i))
			}
		}
		outSchema := newMemTable(outCols)
		for i, ce := range projCEs {
			item := bs.Select[i]
			copyProjectedExprMetadata(outSchema, baseSchema, i, item.Expr, ce)
			if exprHasMixedJSON(item.Expr, baseSchema.isDecodedJSONIdent) {
				markAsPGArrayCol(&outSchema.decodedJSONCols, i)
			}
		}
		outSchema = normalizeDerivedMemTable(outSchema, bs)
		return memTbl, spRel, projCEs, outSchema, nil
	}

	var savedBudget int64
	if ec.budget != nil {
		savedBudget = ec.budget.used
	}
	savedSpillCache := ec.totalSpillCacheBytes()
	lMem, lSpill, lCEs, outSchema, err := resolveBranch(q)
	if err != nil {
		return nil, nil, true, err
	}
	rMem, rSpill, rCEs, rSchema, err := resolveBranch(br.rhs)
	if err != nil {
		return nil, nil, true, err
	}
	// Fail closed to evalValuesSetOp when either branch carries decoded JSON or
	// differing JSONB representations so standard JSON normalization applies.
	for i := range outSchema.columns {
		if outSchema.isDecodedJSON(i) || rSchema.isDecodedJSON(i) || outSchema.isJSONB(i) != rSchema.isJSONB(i) {
			if ec.budget != nil {
				ec.budget.used = savedBudget + (ec.totalSpillCacheBytes() - savedSpillCache)
			}
			return nil, nil, false, nil
		}
	}
	// Reconcile scalar types, dbTypes, and PG array flags across branches
	// matching evalValuesSetOp semantics.
	for i, typ := range outSchema.scalarTypes {
		if i >= len(rSchema.scalarTypes) || typ != rSchema.scalarTypes[i] {
			outSchema.scalarTypes[i] = ""
		}
	}
	for i, typ := range outSchema.dbTypes {
		if i >= len(rSchema.dbTypes) || typ != rSchema.dbTypes[i] {
			outSchema.dbTypes[i] = ""
		}
	}
	for i := range outSchema.columns {
		if rSchema.isPGArray(i) {
			markAsPGArrayCol(&outSchema.asPGArrayCols, i)
		}
	}
	if len(cte.Columns) > 0 {
		if len(cte.Columns) != len(outSchema.columns) {
			return nil, nil, true, fmt.Errorf("%w: CTE %q declares %d columns, query produces %d", ErrSyntax, cte.Name, len(cte.Columns), len(outSchema.columns))
		}
		renamed := newMemTable(cte.Columns)
		renamed.inheritColumnMetadata(outSchema)
		outSchema = renamed
	}

	remBudget := ec.remainingSpillBudget()
	numParts, maxOpen := chooseJoinSpillLayout(remBudget)
	if lSpill != nil && lSpill.partKeySlot >= 0 {
		numParts = lSpill.numParts
	} else if rSpill != nil && rSpill.partKeySlot >= 0 {
		numParts = rSpill.numParts
	}
	if maxOpen > numParts {
		maxOpen = numParts
	}

	// Ensure both sides are projected and partitioned on output col 0 using numParts.
	partitionBranch := func(mem *memTable, sp *spilledCTERel, ces []*compiledMemExpr) (*spilledCTERel, bool, error) {
		// Fast zero-copy reuse when already spilled and 1:1 projected with partKeySlot == ces[0].slotIdx.
		if sp != nil && sp.numParts == numParts && len(ces) == len(sp.schema.columns) && ces[0].slotOnly && ces[0].slotIdx == sp.partKeySlot {
			identity := true
			for i, ce := range ces {
				if !ce.slotOnly || ce.slotIdx != i {
					identity = false
					break
				}
			}
			if identity {
				return sp, false, nil
			}
		}
		var curM, pkM atomic.Int64
		st := newJoinSpillStore(numParts, maxOpen, remBudget, &curM, &pkM, "treedb-setop-part-*")
		w := newJoinSpillPartitionWriter(st, ec.budget, numParts, remBudget)
		defer w.Release()
		var total int64
		emitProj := func(srcRow []query.Value) error {
			proj := make([]query.Value, len(ces))
			for i, ce := range ces {
				v, err := ce.eval(srcRow)
				if err != nil {
					return err
				}
				proj[i] = v
			}
			p := joinSpillPartIndex(joinSpillHashValue(proj[0], 0), numParts)
			total++
			return w.WriteRow(p, proj)
		}
		if mem != nil {
			for _, row := range mem.rows {
				if err := emitProj(row); err != nil {
					st.Close()
					return nil, false, err
				}
			}
		} else if sp != nil {
			var scratch []byte
			for p := 0; p < sp.numParts; p++ {
				if err := sp.forEachPartitionRow(ec.ctx, p, &scratch, emitProj); err != nil {
					st.Close()
					return nil, false, err
				}
			}
		}
		if err := w.FlushAll(ec.ctx); err != nil {
			st.Close()
			return nil, false, err
		}
		if err := st.SealForRead(); err != nil {
			st.Close()
			return nil, false, err
		}
		return &spilledCTERel{
			schema:      outSchema,
			store:       st,
			numParts:    numParts,
			partKeySlot: 0,
			totalRows:   total,
			owned:       true,
		}, true, nil
	}

	lPart, lOwned, err := partitionBranch(lMem, lSpill, lCEs)
	if err != nil {
		return nil, nil, true, err
	}
	if lOwned {
		defer lPart.Close()
	}
	rPart, rOwned, err := partitionBranch(rMem, rSpill, rCEs)
	if err != nil {
		return nil, nil, true, err
	}
	if rOwned {
		defer rPart.Close()
	}

	outPartSlot := 0
	if partHint != "" {
		for i, cn := range outSchema.columns {
			if strings.EqualFold(cn, partHint) {
				outPartSlot = i
				break
			}
		}
	}
	spillTrigger := chooseJoinSpillTrigger(remBudget)
	coll := newSpillRowCollector(ec.ctx, outSchema, ec.budget, outPartSlot, numParts, maxOpen, remBudget, spillTrigger, "treedb-cte-setop-*")
	var lScratch, rScratch []byte

	type tupleCount struct {
		row   []query.Value
		count int
	}
	for p := 0; p < numParts; p++ {
		if err := ec.ctx.Err(); err != nil {
			coll.closeOnError()
			return nil, nil, true, err
		}
		var partCharged int64
		chargePart := func(delta int64) error {
			if err := ec.budget.addBytes(delta); err != nil {
				return err
			}
			partCharged += delta
			return nil
		}
		releasePart := func() {
			if partCharged > 0 {
				ec.budget.releaseBytes(partCharged)
				partCharged = 0
			}
		}
		switch br.kind {
		case valuesSetOpUnionAll:
			if err := lPart.forEachPartitionRow(ec.ctx, p, &lScratch, coll.addRow); err != nil {
				coll.closeOnError()
				return nil, nil, true, err
			}
			if err := rPart.forEachPartitionRow(ec.ctx, p, &rScratch, coll.addRow); err != nil {
				coll.closeOnError()
				return nil, nil, true, err
			}
		case valuesSetOpUnion:
			seen := make(map[uint64][][]query.Value)
			addUnique := func(row []query.Value) error {
				h := query.HashValueTuple(row)
				for _, prev := range seen[h] {
					if valueTuplesEqual(prev, row) {
						return nil
					}
				}
				if err := chargePart(estimateRowBytes(row) + 32); err != nil {
					return err
				}
				seen[h] = append(seen[h], row)
				return coll.addRow(row)
			}
			if err := lPart.forEachPartitionRow(ec.ctx, p, &lScratch, addUnique); err != nil {
				releasePart()
				coll.closeOnError()
				return nil, nil, true, err
			}
			if err := rPart.forEachPartitionRow(ec.ctx, p, &rScratch, addUnique); err != nil {
				releasePart()
				coll.closeOnError()
				return nil, nil, true, err
			}
			releasePart()
		case valuesSetOpExcept, valuesSetOpExceptAll, valuesSetOpIntersect, valuesSetOpIntersectAll:
			rhsCounts := make(map[uint64][]*tupleCount)
			if err := rPart.forEachPartitionRow(ec.ctx, p, &rScratch, func(row []query.Value) error {
				h := query.HashValueTuple(row)
				for _, tc := range rhsCounts[h] {
					if valueTuplesEqual(tc.row, row) {
						tc.count++
						return nil
					}
				}
				if err := chargePart(estimateRowBytes(row) + 48); err != nil {
					return err
				}
				rhsCounts[h] = append(rhsCounts[h], &tupleCount{row: row, count: 1})
				return nil
			}); err != nil {
				releasePart()
				coll.closeOnError()
				return nil, nil, true, err
			}
			emitted := make(map[uint64][][]query.Value)
			if err := lPart.forEachPartitionRow(ec.ctx, p, &lScratch, func(row []query.Value) error {
				h := query.HashValueTuple(row)
				var matched *tupleCount
				for _, tc := range rhsCounts[h] {
					if valueTuplesEqual(tc.row, row) {
						matched = tc
						break
					}
				}
				switch br.kind {
				case valuesSetOpExcept:
					if matched != nil {
						return nil
					}
					for _, prev := range emitted[h] {
						if valueTuplesEqual(prev, row) {
							return nil
						}
					}
					if err := chargePart(estimateRowBytes(row) + 32); err != nil {
						return err
					}
					emitted[h] = append(emitted[h], row)
					return coll.addRow(row)
				case valuesSetOpExceptAll:
					if matched != nil && matched.count > 0 {
						matched.count--
						return nil
					}
					return coll.addRow(row)
				case valuesSetOpIntersect:
					if matched == nil {
						return nil
					}
					for _, prev := range emitted[h] {
						if valueTuplesEqual(prev, row) {
							return nil
						}
					}
					if err := chargePart(estimateRowBytes(row) + 32); err != nil {
						return err
					}
					emitted[h] = append(emitted[h], row)
					return coll.addRow(row)
				case valuesSetOpIntersectAll:
					if matched != nil && matched.count > 0 {
						matched.count--
						return coll.addRow(row)
					}
					return nil
				}
				return nil
			}); err != nil {
				releasePart()
				coll.closeOnError()
				return nil, nil, true, err
			}
			releasePart()
		}
		if lOwned {
			lPart.store.ReleasePartition(p)
		}
		if rOwned {
			rPart.store.ReleasePartition(p)
		}
	}

	tbl, rel, err := coll.finish(ec.budget)
	if err != nil {
		return nil, nil, true, err
	}
	return tbl, rel, true, nil
}

// --- Streaming Post-Join / Spilled-CTE GROUP BY Accumulator ---

type streamingGroupKey struct {
	name     string
	expr     Expr
	compiled *compiledMemExpr
}

type streamingGroupState struct {
	keys         []query.Value
	accs         []windowAggAcc
	distinctSets []map[uint64][]query.Value
	distinctMem  []int64
	minmaxMem    []int64
}

type streamingJoinGroupAcc struct {
	ec                *extendedExecCtx
	srcSchema         *memTable
	grpKeys           []streamingGroupKey
	aggs              []memAggSpec
	isPartKeyDistinct []bool
	newSel            []SelectItem
	origColNames      []string
	newHaving         Expr
	newOrd            []OrderByItem
	orderByPositional []bool
	origOrderByAlias  []string
	stmt              *SelectStmt
	rnHint            *rowNumberTopKHint

	perGroupBaseBytes int64
	buckets           map[uint64][]*streamingGroupState
	groups            []*streamingGroupState
	keyBuf            []query.Value
	groupMemBytes     int64
	rowCount          int64
}

// newStreamingJoinGroupAcc compiles GROUP BY, aggregates, HAVING, SELECT, and
// ORDER BY against a 0-row schema memTable so rows can be accumulated one at a
// time without materializing intermediate join rows.
// Returns (nil, false, nil) if the query uses unsupported extended aggregates,
// SELECT *, windows inside GROUP BY/HAVING, or subqueries.
func (ec *extendedExecCtx) newStreamingJoinGroupAcc(
	srcSchema *memTable,
	stmt *SelectStmt,
	rnHint *rowNumberTopKHint,
	partKeySlots map[int]bool,
) (*streamingJoinGroupAcc, bool, error) {
	if stmt == nil || srcSchema == nil {
		return nil, false, nil
	}
	if selectHasSubqueryExprs(stmt) || selectHasAdvisoryLocks(stmt) {
		return nil, false, nil
	}
	if ec.opts.MaxScanDocs > 0 {
		return nil, false, nil
	}
	// Static pre-eligibility checks BEFORE evaluating any derived build subquery
	// so unsupported shapes never double-execute subqueries or leak ec.budget.
	if selectHasQualifiedStar(stmt) {
		return nil, false, nil
	}
	for _, item := range stmt.Select {
		if item.Star {
			return nil, false, nil
		}
	}
	if stmtHasUnsupportedStreamingAgg(stmt) {
		return nil, false, nil
	}
	if exprContainsWindow(stmt.Where) || exprContainsWindow(stmt.Having) {
		return nil, false, nil
	}
	for _, g := range stmt.GroupBy {
		if exprContainsWindow(g) {
			return nil, false, nil
		}
	}

	hasAgg := len(stmt.GroupBy) > 0 || stmt.Having != nil
	if !hasAgg {
		for _, item := range stmt.Select {
			if containsNonWindowAggregate(item.Expr) {
				hasAgg = true
				break
			}
		}
	}
	if !hasAgg {
		for _, ob := range stmt.OrderBy {
			if containsNonWindowAggregate(ob.Expr) {
				hasAgg = true
				break
			}
		}
	}
	if !hasAgg {
		return nil, false, nil
	}

	srcSchema.databaseName = DatabaseNameFromContext(ec.ctx)
	srcSchema.catalogCtx = ec.ctx
	srcSchema.sessionLookup = SessionParamLookupFromContext(ec.ctx)

	selItems := make([]SelectItem, len(stmt.Select))
	copy(selItems, stmt.Select)
	origColNames := make([]string, len(selItems))
	for i, item := range selItems {
		if item.Alias != "" {
			origColNames[i] = item.Alias
		} else {
			origColNames[i] = srcSchema.defaultProjectionName(item.Expr, fmt.Sprintf("col%d", i))
		}
	}

	orderByPositional := make([]bool, len(stmt.OrderBy))
	origOrderByAlias := make([]string, len(stmt.OrderBy))
	for i, ob := range stmt.OrderBy {
		if lit, ok := ob.Expr.(*LiteralExpr); ok && lit.Val.Kind == query.KindInt64 {
			orderByPositional[i] = true
			continue
		}
		if id, ok := ob.Expr.(*IdentExpr); ok && len(id.Parts) == 1 {
			origOrderByAlias[i] = id.Parts[0]
		}
	}

	selectAliases := make(map[string]Expr, len(selItems))
	selectAliasAgg := make(map[string]bool)
	selectAliasWin := make(map[string]bool)
	ambiguousAlias := make(map[string]bool)
	for _, item := range selItems {
		if item.Alias == "" {
			continue
		}
		if _, exists := selectAliases[item.Alias]; exists {
			ambiguousAlias[item.Alias] = true
			continue
		}
		selectAliases[item.Alias] = item.Expr
		if containsNonWindowAggregate(item.Expr) {
			selectAliasAgg[item.Alias] = true
		}
		if exprContainsWindow(item.Expr) {
			selectAliasWin[item.Alias] = true
		}
	}

	normGroupIdent := func(id *IdentExpr) string {
		if slot, subParts, ok := srcSchema.resolveIdentParts(id); ok {
			if len(subParts) == 0 {
				return fmt.Sprintf("#slot:%d", slot)
			}
			return fmt.Sprintf("#slot:%d:%s", slot, encodeCanonicalIdentSegments(subParts))
		}
		return encodeCanonicalIdentSegments(id.Parts)
	}

	// Pick synthetic group/aggregate column prefixes guaranteed not to collide
	// with any explicit or default SELECT output name (so post-GROUP BY ORDER BY
	// identifiers rewritten to internal group/agg slots cannot bind to an output
	// alias like `COUNT(*) AS "__grp_0"`).
	usedOutNamesLower := make(map[string]bool, len(selItems)*2)
	for i, item := range selItems {
		if item.Alias != "" {
			usedOutNamesLower[strings.ToLower(item.Alias)] = true
		}
		if i < len(origColNames) && origColNames[i] != "" {
			usedOutNamesLower[strings.ToLower(origColNames[i])] = true
		}
	}
	pickUniquePrefix := func(base string) string {
		prefix := base
		for {
			clash := false
			for name := range usedOutNamesLower {
				if strings.HasPrefix(name, prefix) {
					clash = true
					break
				}
			}
			if !clash {
				return prefix
			}
			prefix += "_"
		}
	}
	grpPrefix := pickUniquePrefix("__grp_")
	aggPrefix := pickUniquePrefix("__agg_")

	grpKeys := make([]streamingGroupKey, len(stmt.GroupBy))
	grpCanon := make(map[string]string, len(stmt.GroupBy))
	grpSlotToName := make(map[int]string, len(stmt.GroupBy))
	for i, ge := range stmt.GroupBy {
		origExpr := ge
		if lit, ok := ge.(*LiteralExpr); ok && lit.Val.Kind == query.KindInt64 {
			if lit.Val.I64 < 1 || lit.Val.I64 > int64(len(selItems)) {
				return nil, false, nil
			}
			selItem := selItems[int(lit.Val.I64)-1]
			if selItem.Star || containsAggregate(selItem.Expr) || exprContainsWindow(selItem.Expr) {
				return nil, false, nil
			}
			ge = selItem.Expr
		} else if id, ok := ge.(*IdentExpr); ok && len(id.Parts) == 1 {
			if _, _, found := srcSchema.resolveIdent(id); !found {
				if aliasExpr, found := selectAliases[id.Parts[0]]; found && !ambiguousAlias[id.Parts[0]] {
					if selectAliasAgg[id.Parts[0]] || selectAliasWin[id.Parts[0]] {
						return nil, false, nil
					}
					ge = aliasExpr
				}
			}
		}
		kName := fmt.Sprintf("%s%d", grpPrefix, i)
		grpKeys[i] = streamingGroupKey{name: kName, expr: ge}
		grpCanon[exprCanonicalKeyWith(ge, normGroupIdent)] = kName
		if id, ok := ge.(*IdentExpr); ok {
			slot, subParts, resolved := srcSchema.resolveIdentParts(id)
			if !resolved {
				grpCanon[encodeCanonicalIdentSegments(id.Parts)] = kName
				if len(id.Parts) > 1 {
					grpCanon[encodeCanonicalIdentSegments(id.Parts[len(id.Parts)-1:])] = kName
				}
			}
			if resolved && len(subParts) == 0 {
				if _, exists := grpSlotToName[slot]; !exists {
					grpSlotToName[slot] = kName
				}
			}
		}
		if origIdent, isIdent := origExpr.(*IdentExpr); isIdent && origExpr != ge {
			grpCanon[exprCanonicalKeyWith(origExpr, normGroupIdent)] = kName
			grpCanon[encodeCanonicalIdentSegments(origIdent.Parts)] = kName
		}
	}

	var aggs []memAggSpec
	var isPartKeyDistinct []bool
	aggCanon := make(map[string]string)
	rewrittenSelectAliases := make(map[string]Expr, len(selItems))
	unsupported := false

	var rewriteAggExpr func(e Expr, resolveAliases bool) (Expr, error)
	rewriteAggExpr = func(e Expr, resolveAliases bool) (Expr, error) {
		if e == nil || unsupported {
			return nil, nil
		}
		if kName, ok := grpCanon[exprCanonicalKeyWith(e, normGroupIdent)]; ok {
			return &IdentExpr{Parts: []string{kName}}, nil
		}
		if id, ok := e.(*IdentExpr); ok {
			slot, subParts, resolved := srcSchema.resolveIdentParts(id)
			if !resolved {
				if kName, found := grpCanon[encodeCanonicalIdentSegments(id.Parts)]; found {
					return &IdentExpr{Parts: []string{kName}}, nil
				}
			}
			if resolved {
				if kName, found := grpSlotToName[slot]; found {
					if len(subParts) == 0 {
						return &IdentExpr{Parts: []string{kName}}, nil
					}
					return &IdentExpr{Parts: append([]string{kName}, subParts...)}, nil
				}
			}
			if resolveAliases && len(id.Parts) == 1 {
				if aliased, found := rewrittenSelectAliases[id.Parts[0]]; found {
					return aliased, nil
				}
			}
		}
		switch n := e.(type) {
		case *WindowExpr:
			newArgs := make([]Expr, len(n.Func.Args))
			for i, a := range n.Func.Args {
				ra, err := rewriteAggExpr(a, resolveAliases)
				if err != nil {
					return nil, err
				}
				newArgs[i] = ra
			}
			newFn := *n.Func
			newFn.Args = newArgs
			newPart := make([]Expr, len(n.Over.PartitionBy))
			for i, p := range n.Over.PartitionBy {
				rp, err := rewriteAggExpr(p, resolveAliases)
				if err != nil {
					return nil, err
				}
				newPart[i] = rp
			}
			newOrd := make([]OrderByItem, len(n.Over.OrderBy))
			for i, o := range n.Over.OrderBy {
				ro, err := rewriteAggExpr(o.Expr, resolveAliases)
				if err != nil {
					return nil, err
				}
				newOrd[i] = o
				newOrd[i].Expr = ro
			}
			var newFrame *WindowFrame
			if n.Over.Frame != nil {
				fc := *n.Over.Frame
				if fc.Start.Offset != nil {
					ro, err := rewriteAggExpr(fc.Start.Offset, resolveAliases)
					if err != nil {
						return nil, err
					}
					fc.Start.Offset = ro
				}
				if fc.End.Offset != nil {
					ro, err := rewriteAggExpr(fc.End.Offset, resolveAliases)
					if err != nil {
						return nil, err
					}
					fc.End.Offset = ro
				}
				newFrame = &fc
			}
			return &WindowExpr{Func: &newFn, Over: &WindowSpec{PartitionBy: newPart, OrderBy: newOrd, Frame: newFrame}}, nil

		case *FuncExpr:
			switch n.Name {
			case "COUNT", "SUM", "AVG", "MIN", "MAX":
				ck := exprCanonicalKey(n)
				if existing, ok := aggCanon[ck]; ok {
					return &IdentExpr{Parts: []string{existing}}, nil
				}
				var argCE *compiledMemExpr
				partKeyMatch := false
				if !n.Star {
					if len(n.Args) != 1 {
						unsupported = true
						return nil, nil
					}
					if (n.Name == "MIN" || n.Name == "MAX") && (exprHasMixedJSON(n.Args[0], srcSchema.isDecodedJSONIdent) || exprIsJSON(n.Args[0], srcSchema.isDecodedJSONIdent)) {
						unsupported = true
						return nil, nil
					}
					var err error
					argCE, err = compileMemExpr(n.Args[0], srcSchema, ec.params)
					if err != nil {
						return nil, err
					}
					if n.Name == "COUNT" && n.Distinct && argCE.slotOnly && partKeySlots[argCE.slotIdx] {
						partKeyMatch = true
					}
				}
				aName := fmt.Sprintf("%s%d", aggPrefix, len(aggs))
				aggs = append(aggs, memAggSpec{
					name:     aName,
					fn:       n,
					argExpr:  argCE,
					distinct: n.Distinct,
				})
				isPartKeyDistinct = append(isPartKeyDistinct, partKeyMatch)
				aggCanon[ck] = aName
				return &IdentExpr{Parts: []string{aName}}, nil
			case "ARRAY_AGG", "STRING_AGG", "JSONB_AGG", "JSON_AGG", "PERCENTILE_CONT", "PERCENTILE_DISC":
				unsupported = true
				return nil, nil
			default:
				newArgs := make([]Expr, len(n.Args))
				for i, a := range n.Args {
					ra, err := rewriteAggExpr(a, resolveAliases)
					if err != nil {
						return nil, err
					}
					newArgs[i] = ra
				}
				cp := *n
				cp.Args = newArgs
				return &cp, nil
			}
		case *BinaryExpr:
			l, err := rewriteAggExpr(n.Left, resolveAliases)
			if err != nil {
				return nil, err
			}
			r, err := rewriteAggExpr(n.Right, resolveAliases)
			if err != nil {
				return nil, err
			}
			return &BinaryExpr{Op: n.Op, Left: l, Right: r}, nil
		case *UnaryExpr:
			ch, err := rewriteAggExpr(n.Child, resolveAliases)
			if err != nil {
				return nil, err
			}
			return &UnaryExpr{Op: n.Op, Child: ch}, nil
		case *BetweenExpr:
			ch, err := rewriteAggExpr(n.Child, resolveAliases)
			if err != nil {
				return nil, err
			}
			lo, err := rewriteAggExpr(n.Low, resolveAliases)
			if err != nil {
				return nil, err
			}
			hi, err := rewriteAggExpr(n.High, resolveAliases)
			if err != nil {
				return nil, err
			}
			return &BetweenExpr{Child: ch, Low: lo, High: hi, Negated: n.Negated}, nil
		case *InExpr:
			ch, err := rewriteAggExpr(n.Child, resolveAliases)
			if err != nil {
				return nil, err
			}
			list := make([]Expr, len(n.List))
			for i, item := range n.List {
				ri, err := rewriteAggExpr(item, resolveAliases)
				if err != nil {
					return nil, err
				}
				list[i] = ri
			}
			return &InExpr{Child: ch, List: list, Negated: n.Negated}, nil
		case *LikeExpr:
			ch, err := rewriteAggExpr(n.Child, resolveAliases)
			if err != nil {
				return nil, err
			}
			pat, err := rewriteAggExpr(n.Pattern, resolveAliases)
			if err != nil {
				return nil, err
			}
			return &LikeExpr{Child: ch, Pattern: pat, CaseInsensitive: n.CaseInsensitive, Negated: n.Negated}, nil
		case *CastExpr:
			ch, err := rewriteAggExpr(n.Expr, resolveAliases)
			if err != nil {
				return nil, err
			}
			return &CastExpr{Expr: ch, TargetType: n.TargetType}, nil
		case *arrayToStringCastExpr:
			ch, err := rewriteAggExpr(n.Expr, resolveAliases)
			if err != nil {
				return nil, err
			}
			cp := *n
			cp.Expr = ch
			return &cp, nil
		case *JSONPathExpr:
			t, err := rewriteAggExpr(n.Target, resolveAliases)
			if err != nil {
				return nil, err
			}
			return &JSONPathExpr{Target: t, Path: n.Path, AsText: n.AsText}, nil
		case *ArrayExpr:
			elems := make([]Expr, len(n.Elements))
			for i, elem := range n.Elements {
				re, err := rewriteAggExpr(elem, resolveAliases)
				if err != nil {
					return nil, err
				}
				elems[i] = re
			}
			return &ArrayExpr{Elements: elems}, nil
		case *SubscriptExpr:
			t, err := rewriteAggExpr(n.Target, resolveAliases)
			if err != nil {
				return nil, err
			}
			idx, err := rewriteAggExpr(n.Index, resolveAliases)
			if err != nil {
				return nil, err
			}
			return &SubscriptExpr{Target: t, Index: idx}, nil
		case *CaseExpr:
			op, err := rewriteAggExpr(n.Operand, resolveAliases)
			if err != nil {
				return nil, err
			}
			el, err := rewriteAggExpr(n.Else, resolveAliases)
			if err != nil {
				return nil, err
			}
			whens := make([]CaseWhen, len(n.Whens))
			for i, w := range n.Whens {
				c, err := rewriteAggExpr(w.Cond, resolveAliases)
				if err != nil {
					return nil, err
				}
				r, err := rewriteAggExpr(w.Result, resolveAliases)
				if err != nil {
					return nil, err
				}
				whens[i] = CaseWhen{Cond: c, Result: r}
			}
			return &CaseExpr{Operand: op, Whens: whens, Else: el}, nil
		case *LiteralExpr, *ParamExpr, *IdentExpr:
			return e, nil
		default:
			unsupported = true
			return nil, nil
		}
	}

	newSel := make([]SelectItem, len(selItems))
	for i, item := range selItems {
		newSel[i] = item
		if item.Expr != nil {
			re, err := rewriteAggExpr(item.Expr, false)
			if err != nil {
				return nil, false, err
			}
			if unsupported {
				return nil, false, nil
			}
			newSel[i].Expr = re
			if item.Alias != "" && !ambiguousAlias[item.Alias] {
				rewrittenSelectAliases[item.Alias] = re
			}
		}
	}
	var newHaving Expr
	if stmt.Having != nil {
		var err error
		newHaving, err = rewriteAggExpr(stmt.Having, true)
		if err != nil {
			return nil, false, err
		}
		if unsupported {
			return nil, false, nil
		}
	}
	newOrd := make([]OrderByItem, len(stmt.OrderBy))
	for i, ob := range stmt.OrderBy {
		newOrd[i] = ob
		if orderByPositional[i] {
			continue
		}
		if origOrderByAlias[i] != "" {
			if _, found := rewrittenSelectAliases[origOrderByAlias[i]]; found {
				// Preserve the bare SELECT alias so finalization reuses the
				// already-projected value instead of re-evaluating volatile
				// expressions (e.g. nextval()) during ORDER BY.
				continue
			}
		}
		re, err := rewriteAggExpr(ob.Expr, true)
		if err != nil {
			return nil, false, err
		}
		if unsupported {
			return nil, false, nil
		}
		newOrd[i].Expr = re
	}

	for i := range grpKeys {
		if exprHasMixedJSON(grpKeys[i].expr, srcSchema.isDecodedJSONIdent) {
			return nil, false, nil
		}
		ce, err := compileMemExpr(grpKeys[i].expr, srcSchema, ec.params)
		if err != nil {
			return nil, false, err
		}
		grpKeys[i].compiled = ce
	}

	distinctCount := 0
	for _, a := range aggs {
		if a.distinct {
			distinctCount++
		}
	}
	perGroupBaseBytes := int64(unsafe.Sizeof(streamingGroupState{})) +
		int64(len(aggs))*int64(unsafe.Sizeof(windowAggAcc{})) +
		int64(distinctCount)*64 + 32

	return &streamingJoinGroupAcc{
		ec:                ec,
		srcSchema:         srcSchema,
		grpKeys:           grpKeys,
		aggs:              aggs,
		isPartKeyDistinct: isPartKeyDistinct,
		newSel:            newSel,
		origColNames:      origColNames,
		newHaving:         newHaving,
		newOrd:            newOrd,
		orderByPositional: orderByPositional,
		origOrderByAlias:  origOrderByAlias,
		stmt:              stmt,
		rnHint:            rnHint,
		perGroupBaseBytes: perGroupBaseBytes,
		buckets:           make(map[uint64][]*streamingGroupState),
		keyBuf:            make([]query.Value, len(grpKeys)),
	}, true, nil
}

func (g *streamingJoinGroupAcc) reset() {
	if g.groupMemBytes > 0 {
		g.ec.budget.releaseBytes(g.groupMemBytes)
		g.groupMemBytes = 0
	}
	clear(g.buckets)
	clear(g.groups)
	g.groups = g.groups[:0]
	g.rowCount = 0
}

func (g *streamingJoinGroupAcc) addRow(row []query.Value) error {
	g.rowCount++
	if g.rowCount&1023 == 0 {
		if err := g.ec.ctx.Err(); err != nil {
			return err
		}
	}
	for i, key := range g.grpKeys {
		v, err := key.compiled.eval(row)
		if err != nil {
			return err
		}
		g.keyBuf[i] = v
	}

	var gs *streamingGroupState
	if len(g.grpKeys) == 0 {
		if len(g.groups) == 0 {
			var err error
			gs, err = g.newGroup(nil)
			if err != nil {
				return err
			}
			g.groups = append(g.groups, gs)
		} else {
			gs = g.groups[0]
		}
	} else {
		h := query.HashValueTuple(g.keyBuf)
		for _, cand := range g.buckets[h] {
			if valueTuplesEqual(cand.keys, g.keyBuf) {
				gs = cand
				break
			}
		}
		if gs == nil {
			kCopy := joinSpillCloneRow(g.keyBuf)
			var err error
			gs, err = g.newGroup(kCopy)
			if err != nil {
				return err
			}
			g.groups = append(g.groups, gs)
			g.buckets[h] = append(g.buckets[h], gs)
		}
	}

	for i, a := range g.aggs {
		if a.fn.Star {
			gs.accs[i].add(query.Int64Value(1))
			continue
		}
		v, err := a.argExpr.eval(row)
		if err != nil {
			return err
		}
		if a.distinct {
			if v.IsNullOrMissing() {
				continue
			}
			if gs.distinctSets[i] == nil {
				gs.distinctSets[i] = make(map[uint64][]query.Value)
			}
			h := query.HashValue(v)
			dup := false
			for _, prev := range gs.distinctSets[i][h] {
				if query.ValuesEqualForGroup(prev, v, query.NullSemanticsSQL) {
					dup = true
					break
				}
			}
			if dup {
				continue
			}
			vOwned := joinSpillCloneValue(v)
			inc := estimateValueBytes(vOwned)
			if len(gs.distinctSets[i][h]) == 0 {
				inc += 32
			}
			if err := g.ec.budget.addBytes(inc); err != nil {
				g.ec.budget.releaseBytes(inc)
				return err
			}
			g.groupMemBytes += inc
			gs.distinctMem[i] += inc
			gs.distinctSets[i][h] = append(gs.distinctSets[i][h], vOwned)
			v = vOwned
		} else if !v.IsNullOrMissing() && (a.fn.Name == "MIN" || a.fn.Name == "MAX") {
			willReplace := false
			if a.fn.Name == "MIN" {
				if !gs.accs[i].hasMin {
					willReplace = true
				} else if cmp, ok := query.CompareValues(v, gs.accs[i].minVal, query.NullSemanticsSQL); ok && cmp < 0 {
					willReplace = true
				}
			} else {
				if !gs.accs[i].hasMax {
					willReplace = true
				} else if cmp, ok := query.CompareValues(v, gs.accs[i].maxVal, query.NullSemanticsSQL); ok && cmp > 0 {
					willReplace = true
				}
			}
			if willReplace {
				vOwned := joinSpillCloneValue(v)
				newBytes := estimateValueBytes(vOwned)
				oldBytes := gs.minmaxMem[i]
				if delta := newBytes - oldBytes; delta > 0 {
					if err := g.ec.budget.addBytes(delta); err != nil {
						g.ec.budget.releaseBytes(delta)
						return err
					}
					g.groupMemBytes += delta
				} else if delta < 0 {
					g.ec.budget.releaseBytes(-delta)
					g.groupMemBytes += delta
				}
				gs.minmaxMem[i] = newBytes
				v = vOwned
			}
		}
		gs.accs[i].add(v)
	}
	return nil
}

func (g *streamingJoinGroupAcc) newGroup(keys []query.Value) (*streamingGroupState, error) {
	charge := g.perGroupBaseBytes + estimateRowBytes(keys)
	if err := g.ec.budget.addBytes(charge); err != nil {
		g.ec.budget.releaseBytes(charge)
		return nil, err
	}
	g.groupMemBytes += charge
	accs := make([]windowAggAcc, len(g.aggs))
	var dSets []map[uint64][]query.Value
	var dMem []int64
	var mmMem []int64
	for i, a := range g.aggs {
		accs[i] = windowAggAcc{op: a.fn.Name, star: a.fn.Star}
		if a.distinct {
			if dSets == nil {
				dSets = make([]map[uint64][]query.Value, len(g.aggs))
				dMem = make([]int64, len(g.aggs))
			}
			dSets[i] = make(map[uint64][]query.Value)
		} else if a.fn.Name == "MIN" || a.fn.Name == "MAX" {
			if mmMem == nil {
				mmMem = make([]int64, len(g.aggs))
			}
		}
	}
	return &streamingGroupState{keys: keys, accs: accs, distinctSets: dSets, distinctMem: dMem, minmaxMem: mmMem}, nil
}

// flushPartitionDistinctKeys clears per-partition distinct hash sets for any
// COUNT(DISTINCT <partitionKey>) aggregate once a hash partition completes.
// Because equal values of the partition key cannot appear in any other
// partition, gs.accs[i].count already holds the exact cumulative distinct count.
func (g *streamingJoinGroupAcc) flushPartitionDistinctKeys() {
	if g == nil {
		return
	}
	anyFlushable := false
	for _, ok := range g.isPartKeyDistinct {
		if ok {
			anyFlushable = true
			break
		}
	}
	if !anyFlushable {
		return
	}
	for _, gs := range g.groups {
		if gs.distinctSets == nil {
			continue
		}
		for i, ok := range g.isPartKeyDistinct {
			if !ok || gs.distinctSets[i] == nil {
				continue
			}
			gs.distinctSets[i] = nil
			if gs.distinctMem[i] > 0 {
				g.ec.budget.releaseBytes(gs.distinctMem[i])
				g.groupMemBytes -= gs.distinctMem[i]
				gs.distinctMem[i] = 0
			}
		}
	}
}

func copyProjectedExprMetadata(dst, src *memTable, outIdx int, expr Expr, ce *compiledMemExpr) {
	if ce != nil && ce.slotOnly && ce.slotIdx < len(src.scalarTypes) {
		setMemScalarType(&dst.scalarTypes, outIdx, src.scalarTypes[ce.slotIdx])
	} else if expr != nil {
		setMemScalarType(&dst.scalarTypes, outIdx, sqlTypeToMemScalarString(InferExprType(expr, src.exprTypeScope())))
	}
	if ce != nil && ce.slotOnly && ce.slotIdx < len(src.dbTypes) {
		setMemScalarType(&dst.dbTypes, outIdx, src.dbTypes[ce.slotIdx])
	}
	srcIsPGArray := func(id *IdentExpr) bool {
		if slot, subPath, ok := src.resolveIdent(id); ok && subPath == "" {
			return src.isPGArray(slot)
		}
		return false
	}
	if (ce != nil && ce.slotOnly && src.isPGArray(ce.slotIdx)) || (expr != nil && exprProducesPGArray(expr, srcIsPGArray)) {
		markAsPGArrayCol(&dst.asPGArrayCols, outIdx)
	} else if (ce != nil && ce.slotOnly && src.isJSONB(ce.slotIdx)) || (expr != nil && classifySQLJSONBExpr(expr, src.lookupColumnType) == sqlJSONBYes) {
		markAsPGArrayCol(&dst.asJSONBCols, outIdx)
	}
	if (ce != nil && ce.slotOnly && src.isDecodedJSON(ce.slotIdx)) || (expr != nil && exprIsJSON(expr, src.isDecodedJSONIdent)) {
		markAsPGArrayCol(&dst.decodedJSONCols, outIdx)
	}
	if ce != nil && ce.slotOnly && src.isDocBackedCol(ce.slotIdx) {
		markAsPGArrayCol(&dst.docBackedCols, outIdx)
	}
}

func populateStreamingGroupedSchema(grpTbl, srcSchema *memTable, grpKeys []streamingGroupKey, aggs []memAggSpec) {
	srcIsPGArray := func(id *IdentExpr) bool {
		if slot, subPath, ok := srcSchema.resolveIdent(id); ok && subPath == "" {
			return srcSchema.isPGArray(slot)
		}
		return false
	}
	for i, key := range grpKeys {
		copyProjectedExprMetadata(grpTbl, srcSchema, i, key.expr, key.compiled)
	}
	srcScope := srcSchema.exprTypeScope()
	for i, a := range aggs {
		if a.fn == nil {
			continue
		}
		outIdx := len(grpKeys) + i
		setMemScalarType(&grpTbl.scalarTypes, outIdx, sqlTypeToMemScalarString(InferExprType(a.fn, srcScope)))
		switch a.fn.Name {
		case "ARRAY_AGG":
			markAsPGArrayCol(&grpTbl.asPGArrayCols, outIdx)
		case "MIN", "MAX", "ANY_VALUE":
			if len(a.fn.Args) == 1 {
				if id, ok := a.fn.Args[0].(*IdentExpr); ok && srcIsPGArray(id) {
					markAsPGArrayCol(&grpTbl.asPGArrayCols, outIdx)
				} else if exprProducesPGArray(a.fn.Args[0], srcIsPGArray) {
					markAsPGArrayCol(&grpTbl.asPGArrayCols, outIdx)
				}
			}
		}
	}
}

func (g *streamingJoinGroupAcc) buildGroupedMemTable() (*memTable, error) {
	if len(g.groups) == 0 && len(g.grpKeys) == 0 {
		gs, err := g.newGroup(nil)
		if err != nil {
			return nil, err
		}
		g.groups = append(g.groups, gs)
	}
	outCols := make([]string, 0, len(g.grpKeys)+len(g.aggs))
	for _, key := range g.grpKeys {
		outCols = append(outCols, key.name)
	}
	for _, a := range g.aggs {
		outCols = append(outCols, a.name)
	}
	grpTbl := newMemTable(outCols)
	grpTbl.databaseName = g.srcSchema.databaseName
	grpTbl.catalogCtx = g.srcSchema.catalogCtx
	grpTbl.sessionLookup = g.srcSchema.sessionLookup
	populateStreamingGroupedSchema(grpTbl, g.srcSchema, g.grpKeys, g.aggs)

	var havingCE *compiledMemExpr
	if g.newHaving != nil {
		var err error
		havingCE, err = compileMemExpr(g.newHaving, grpTbl, g.ec.params)
		if err != nil {
			return nil, err
		}
	}

	grpTbl.rows = make([][]query.Value, 0, len(g.groups))
	for _, gs := range g.groups {
		row := make([]query.Value, len(outCols))
		copy(row, gs.keys)
		for i := range g.aggs {
			row[len(g.grpKeys)+i] = gs.accs[i].result()
		}
		if havingCE != nil {
			ok, err := havingCE.evalBool(row)
			if err != nil {
				return nil, err
			}
			if !ok {
				continue
			}
		}
		grpTbl.rows = append(grpTbl.rows, row)
	}
	return grpTbl, nil
}

// finalize runs HAVING, SELECT projection, window functions (if any), ORDER BY,
// DISTINCT, OFFSET, and LIMIT using evalSelectWithModeHint over the compact
// grouped memTable.
func (g *streamingJoinGroupAcc) finalize() (*memTable, error) {
	grpTbl, err := g.buildGroupedMemTable()
	if err != nil {
		return nil, err
	}
	// Release raw accumulator overhead before building final projected output.
	if g.groupMemBytes > 0 {
		g.ec.budget.releaseBytes(g.groupMemBytes)
		g.groupMemBytes = 0
	}
	g.buckets = nil
	g.groups = nil

	postSel := make([]SelectItem, len(g.newSel))
	for i, item := range g.newSel {
		postSel[i] = item
		if postSel[i].Alias == "" && i < len(g.origColNames) {
			postSel[i].Alias = g.origColNames[i]
		}
	}

	synthName := fmt.Sprintf("%s_%d", joinCTESpillSynthGrpCTENam, len(g.ec.ctes))
	prev, existed := g.ec.ctes[synthName]
	g.ec.ctes[synthName] = grpTbl
	defer func() {
		if existed {
			g.ec.ctes[synthName] = prev
		} else {
			delete(g.ec.ctes, synthName)
		}
	}()

	postStmt := &SelectStmt{
		Distinct:    g.stmt.Distinct,
		Select:      postSel,
		From:        TableRef{Name: synthName},
		OrderBy:     g.newOrd,
		Limit:       g.stmt.Limit,
		Offset:      g.stmt.Offset,
		HasExtended: true,
	}
	return g.ec.evalSelectWithModeHint(postStmt, nil, false, g.rnHint)
}

// --- Shape C2: GROUP BY over a Spilled CTE Partitioned on the GROUP BY Key ---

func (ec *extendedExecCtx) tryEvalGroupByOverSpilledCTE(
	stmt *SelectStmt,
	cteName string,
	colAliases []string,
	srcRel *spilledCTERel,
	partHint string,
) (*memTable, *spilledCTERel, bool, error) {
	if stmt == nil || srcRel == nil || srcRel.partKeySlot < 0 || len(stmt.GroupBy) == 0 {
		return nil, nil, false, nil
	}
	if len(stmt.With) > 0 || stmt.Unnest != nil || stmt.Locking != nil || stmt.setOp != nil || stmt.recursive != nil || stmt.Values != nil {
		return nil, nil, false, nil
	}
	if len(stmt.OrderBy) > 0 || stmt.Limit != nil || stmt.Offset != nil || stmt.Distinct || selectHasWindowExprs(stmt) {
		return nil, nil, false, nil
	}
	aliasedSchema := srcRel.schema.cloneWithAlias(stmt.From.Alias, stmt.From.Name)
	acc, ok, err := ec.newStreamingJoinGroupAcc(aliasedSchema, stmt, nil, nil)
	if err != nil || !ok {
		return nil, nil, false, err
	}
	// Verify that GROUP BY includes srcRel's partition key column so each
	// partition's groups are 100% disjoint across partitions.
	partAligned := false
	for _, gk := range acc.grpKeys {
		if gk.compiled != nil && gk.compiled.slotOnly && gk.compiled.slotIdx == srcRel.partKeySlot {
			partAligned = true
			break
		}
	}
	if !partAligned {
		return nil, nil, false, nil
	}

	var whereCE *compiledMemExpr
	if stmt.Where != nil {
		whereCE, err = compileMemExpr(stmt.Where, aliasedSchema, ec.params)
		if err != nil {
			return nil, nil, true, err
		}
	}

	// Build output schema and projection expressions against grouped table schema.
	grpCols := make([]string, 0, len(acc.grpKeys)+len(acc.aggs))
	for _, k := range acc.grpKeys {
		grpCols = append(grpCols, k.name)
	}
	for _, a := range acc.aggs {
		grpCols = append(grpCols, a.name)
	}
	grpSchema := newMemTable(grpCols)
	grpSchema.databaseName = aliasedSchema.databaseName
	grpSchema.catalogCtx = aliasedSchema.catalogCtx
	grpSchema.sessionLookup = aliasedSchema.sessionLookup
	populateStreamingGroupedSchema(grpSchema, aliasedSchema, acc.grpKeys, acc.aggs)

	projCEs := make([]*compiledMemExpr, len(acc.newSel))
	outCols := make([]string, len(acc.newSel))
	for i, item := range acc.newSel {
		if exprHasMixedJSON(item.Expr, grpSchema.isDecodedJSONIdent) {
			acc.reset()
			return nil, nil, false, nil
		}
		ce, cErr := compileMemExpr(item.Expr, grpSchema, ec.params)
		if cErr != nil {
			return nil, nil, true, cErr
		}
		projCEs[i] = ce
		outCols[i] = acc.origColNames[i]
	}
	if len(colAliases) > 0 {
		if len(colAliases) != len(outCols) {
			return nil, nil, true, fmt.Errorf("%w: CTE %q declares %d columns, query produces %d", ErrSyntax, cteName, len(colAliases), len(outCols))
		}
		outCols = colAliases
	}
	outSchema := newMemTable(outCols)
	for i, ce := range projCEs {
		copyProjectedExprMetadata(outSchema, grpSchema, i, acc.newSel[i].Expr, ce)
	}
	if len(colAliases) == 0 {
		outSchema = normalizeDerivedMemTable(outSchema, stmt)
	}

	outPartSlot := -1
	if partHint != "" {
		for i, cn := range outSchema.columns {
			if strings.EqualFold(cn, partHint) {
				outPartSlot = i
				break
			}
		}
	}
	remBudget := ec.remainingSpillBudget()
	numParts := srcRel.numParts
	_, maxOpen := chooseJoinSpillLayout(remBudget)
	if maxOpen > numParts {
		maxOpen = numParts
	}
	spillTrigger := chooseJoinSpillTrigger(remBudget)
	coll := newSpillRowCollector(ec.ctx, outSchema, ec.budget, outPartSlot, numParts, maxOpen, remBudget, spillTrigger, "treedb-cte-grp-*")

	var scratch []byte
	for p := 0; p < srcRel.numParts; p++ {
		if err := ec.ctx.Err(); err != nil {
			acc.reset()
			coll.closeOnError()
			return nil, nil, true, err
		}
		if err := srcRel.forEachPartitionRow(ec.ctx, p, &scratch, func(row []query.Value) error {
			if whereCE != nil {
				pass, wErr := whereCE.evalBool(row)
				if wErr != nil {
					return wErr
				}
				if !pass {
					return nil
				}
			}
			return acc.addRow(row)
		}); err != nil {
			acc.reset()
			coll.closeOnError()
			return nil, nil, true, err
		}
		if len(acc.groups) > 0 {
			partGrpTbl, bErr := acc.buildGroupedMemTable()
			if bErr != nil {
				acc.reset()
				coll.closeOnError()
				return nil, nil, true, bErr
			}
			for _, gRow := range partGrpTbl.rows {
				outRow := make([]query.Value, len(projCEs))
				for i, ce := range projCEs {
					v, eErr := ce.eval(gRow)
					if eErr != nil {
						acc.reset()
						coll.closeOnError()
						return nil, nil, true, eErr
					}
					outRow[i] = v
				}
				if err := coll.addRow(outRow); err != nil {
					acc.reset()
					coll.closeOnError()
					return nil, nil, true, err
				}
			}
		}
		acc.reset()
	}

	tbl, rel, err := coll.finish(ec.budget)
	if err != nil {
		return nil, nil, true, err
	}
	return tbl, rel, true, nil
}

// --- Columnar Projected Value Reading & Zone Predicate Helpers ---

func joinReadProjectedValue(sl *collections.ProjectedColumnSlice, row int, isUnsigned bool) query.Value {
	if sl.Valid != nil && !sl.Valid[row] {
		if sl.Missing != nil && sl.Missing[row] {
			return query.MissingValue()
		}
		return query.NullValue()
	}
	switch sl.Kind {
	case collections.ProjectedColumnInt64:
		if row < len(sl.Int64s) {
			if isUnsigned {
				return query.Uint64Value(uint64(sl.Int64s[row]))
			}
			return query.Int64Value(sl.Int64s[row])
		}
	case collections.ProjectedColumnFloat64:
		if row < len(sl.Float64s) {
			return query.Float64Value(sl.Float64s[row])
		}
	case collections.ProjectedColumnBool:
		if row < len(sl.Bools) {
			return query.BoolValue(sl.Bools[row])
		}
	case collections.ProjectedColumnString:
		if len(sl.DictCodesU32) > 0 {
			code := int(sl.DictCodesU32[row])
			if code < 0 {
				return query.NullValue()
			}
			if len(sl.Dict) > 0 && code < len(sl.Dict) {
				return query.StringValue(sl.Dict[code])
			}
			if len(sl.DictBytes) > 0 && code < len(sl.DictBytes) {
				return query.StringValue(string(sl.DictBytes[code]))
			}
			if len(sl.DictOffsets) > code+1 {
				return query.StringValue(string(sl.DictArena[sl.DictOffsets[code]:sl.DictOffsets[code+1]]))
			}
		} else if len(sl.DictCodes) > 0 {
			code := int(sl.DictCodes[row])
			if code < 0 {
				return query.NullValue()
			}
			if len(sl.Dict) > 0 && code < len(sl.Dict) {
				return query.StringValue(sl.Dict[code])
			}
			if len(sl.DictBytes) > 0 && code < len(sl.DictBytes) {
				return query.StringValue(string(sl.DictBytes[code]))
			}
			if len(sl.DictOffsets) > code+1 {
				return query.StringValue(string(sl.DictArena[sl.DictOffsets[code]:sl.DictOffsets[code+1]]))
			}
		} else if row < len(sl.Strings) {
			return query.StringValue(sl.Strings[row])
		}
	case collections.ProjectedColumnBytes:
		if row < len(sl.Bytes) {
			cp := make([]byte, len(sl.Bytes[row]))
			copy(cp, sl.Bytes[row])
			return query.BytesValue(cp)
		}
	}
	return query.NullValue()
}

func joinIsUnsignedColType(vt collections.ColumnStoreValueType) bool {
	switch vt {
	case collections.ColumnStoreValueUint8, collections.ColumnStoreValueUint16,
		collections.ColumnStoreValueUint32, collections.ColumnStoreValueUint64:
		return true
	default:
		return false
	}
}

func joinColPlainPushdownKind(meta collections.CollectionMeta, colName string, colType collections.ColumnStoreValueType) (query.ValueKind, bool) {
	if meta.Options.RowSchema != nil {
		if colDef, ok := rowSchemaColumnByName(meta.Options.RowSchema, colName); ok && colDef.ArrayElementType == "" && !isUUIDDeclaredType(colDef.DeclaredType) {
			switch {
			case colDef.Type == collections.RowColInt64 && isPlainIntDeclaredType(colDef.DeclaredType):
				return query.KindInt64, true
			case colDef.Type == collections.RowColString && isPlainStringDeclaredType(colDef.DeclaredType):
				return query.KindString, true
			}
		}
		return query.KindMissing, false
	}
	switch colType {
	case collections.ColumnStoreValueInt8, collections.ColumnStoreValueInt16,
		collections.ColumnStoreValueInt32, collections.ColumnStoreValueInt64:
		return query.KindInt64, true
	case collections.ColumnStoreValueString:
		return query.KindString, true
	default:
		return query.KindMissing, false
	}
}

func buildSimpleColumnZonePredicates(where Expr, meta collections.CollectionMeta, tableName, alias string, lookupCol func(string) (collections.ColumnStoreColumn, bool), params []ParamValue) []collections.ColumnZonePredicate {
	if where == nil || lookupCol == nil {
		return nil
	}
	var out []collections.ColumnZonePredicate
	for _, conj := range splitAndConjuncts(where) {
		be, ok := conj.(*BinaryExpr)
		if !ok {
			continue
		}
		var (
			id  *IdentExpr
			val query.Value
			op  query.BinaryOp
		)
		evalConst := func(e Expr) (query.Value, bool) {
			switch n := e.(type) {
			case *LiteralExpr:
				return n.Val, !n.Val.IsNullOrMissing()
			case *ParamExpr:
				v, err := evalStaticParamExpr(n, params)
				return v, err == nil && !v.IsNullOrMissing()
			default:
				return query.Value{}, false
			}
		}
		if li, ok := be.Left.(*IdentExpr); ok {
			if v, vok := evalConst(be.Right); vok {
				id, val, op = li, v, be.Op
			}
		} else if ri, ok := be.Right.(*IdentExpr); ok {
			if v, vok := evalConst(be.Left); vok {
				id, val = ri, v
				switch be.Op {
				case query.OpEq, query.OpNeq:
					op = be.Op
				case query.OpLt:
					op = query.OpGt
				case query.OpLte:
					op = query.OpGte
				case query.OpGt:
					op = query.OpLt
				case query.OpGte:
					op = query.OpLte
				}
			}
		}
		if id == nil || len(id.Parts) == 0 || len(id.Parts) > 2 {
			continue
		}
		if len(id.Parts) == 2 && !sourceMatchesQualifier(id.Parts[0], alias, tableName) {
			continue
		}
		f, found := lookupCol(id.Parts[len(id.Parts)-1])
		if !found {
			continue
		}
		var zop collections.ColumnZoneOp
		switch op {
		case query.OpEq:
			zop = collections.ColumnZoneOpEq
		case query.OpNeq:
			zop = collections.ColumnZoneOpNeq
		case query.OpLt:
			zop = collections.ColumnZoneOpLt
		case query.OpLte:
			zop = collections.ColumnZoneOpLte
		case query.OpGt:
			zop = collections.ColumnZoneOpGt
		case query.OpGte:
			zop = collections.ColumnZoneOpGte
		default:
			continue
		}
		wantKind, okKind := joinColPlainPushdownKind(meta, f.Name, f.ValueType)
		if !okKind || val.Kind != wantKind {
			continue
		}
		if wantKind == query.KindInt64 {
			out = append(out, collections.ColumnZonePredicate{
				Column: f.Name,
				Op:     zop,
				IntVal: val.I64,
			})
		} else if wantKind == query.KindString {
			out = append(out, collections.ColumnZonePredicate{
				Column:   f.Name,
				Op:       zop,
				IsString: true,
				StrVal:   val.AsString(),
			})
		}
	}
	return out
}

// buildJoinedSchemaMemTable creates a 0-row combined schema memTable matching
// execMemJoin's exact column, colIndex, qualIndex, and metadata conventions.
func buildJoinedSchemaMemTable(left *memTable, leftAlias, leftTable string, right *memTable, rightAlias, rightTable string) *memTable {
	nLeft := len(left.columns)
	nRight := len(right.columns)
	outCols := make([]string, 0, nLeft+nRight)
	outCols = append(outCols, left.columns...)
	outCols = append(outCols, right.columns...)

	colIdx := make(map[string]int, len(left.colIndex)+(nLeft+nRight)*3)
	qualIdx := make(map[recordColumn]int, len(left.qualIndex)+len(right.qualIndex)+(nLeft+nRight)*2)
	for k, idx := range left.colIndex {
		if strings.Contains(k, ".") {
			colIdx[k] = idx
		}
	}
	for k, idx := range left.qualIndex {
		qualIdx[k] = idx
	}
	for k, idx := range right.qualIndex {
		if _, exists := qualIdx[k]; !exists {
			qualIdx[k] = nLeft + idx
		}
	}
	seenLeftCols := make(map[string]bool, nLeft)
	for i, c := range left.columns {
		if left.isSyntheticRawDocCol(i) || seenLeftCols[c] {
			continue
		}
		seenLeftCols[c] = true
		if leftAlias != "" {
			colIdx[leftAlias+"."+c] = i
			qualIdx[recordColumn{source: leftAlias, field: c}] = i
		}
		if leftTable != "" && leftTable != leftAlias {
			colIdx[leftTable+"."+c] = i
			qualIdx[recordColumn{source: leftTable, field: c}] = i
		}
	}
	seenRightCols := make(map[string]bool, nRight)
	for i, c := range right.columns {
		if right.isSyntheticRawDocCol(i) || seenRightCols[c] {
			continue
		}
		seenRightCols[c] = true
		if rightAlias != "" {
			colIdx[rightAlias+"."+c] = nLeft + i
			qualIdx[recordColumn{source: rightAlias, field: c}] = nLeft + i
		}
		if rightTable != "" && rightTable != rightAlias {
			if _, exists := colIdx[rightTable+"."+c]; !exists {
				colIdx[rightTable+"."+c] = nLeft + i
			}
			if _, exists := qualIdx[recordColumn{source: rightTable, field: c}]; !exists {
				qualIdx[recordColumn{source: rightTable, field: c}] = nLeft + i
			}
		}
	}
	for i, c := range left.columns {
		if left.isSyntheticRawDocCol(i) {
			continue
		}
		if _, exists := colIdx[c]; !exists {
			colIdx[c] = i
		}
	}
	for i, c := range right.columns {
		if right.isSyntheticRawDocCol(i) {
			continue
		}
		if _, exists := colIdx[c]; !exists {
			colIdx[c] = nLeft + i
		}
	}
	outRoots := make(map[string]bool, len(left.rootAliases)+len(right.rootAliases)+4)
	for k, v := range left.rootAliases {
		outRoots[k] = v
	}
	for k, v := range right.rootAliases {
		outRoots[k] = v
	}
	if leftAlias != "" {
		outRoots[leftAlias] = true
	}
	if leftTable != "" {
		outRoots[leftTable] = true
	}
	if rightAlias != "" {
		outRoots[rightAlias] = true
	}
	if rightTable != "" {
		if rightTable == rightAlias {
			outRoots[rightTable] = true
		} else if _, leftHasCol := left.colIndex[rightTable]; !leftHasCol {
			outRoots[rightTable] = true
		}
	}
	return &memTable{
		columns:               outCols,
		populateCols:          joinColumnMetadata(left.populateCols, right.populateCols, nLeft, nRight),
		recordSlots:           joinRecordIndexes(left, right),
		hidden:                joinColumnMetadata(left.hidden, right.hidden, nLeft, nRight),
		syntheticDocCols:      joinColumnMetadata(left.syntheticDocCols, right.syntheticDocCols, nLeft, nRight),
		syntheticDocSlots:     joinSyntheticDocSlots(left, right, leftAlias, leftTable, rightAlias, rightTable),
		syntheticBSONDocSlots: joinSyntheticBSONDocSlots(left, right, leftAlias, leftTable, rightAlias, rightTable),
		docBackedCols:         joinColumnMetadata(left.docBackedCols, right.docBackedCols, nLeft, nRight),
		unnestAliasSlots:      joinUnnestAliasSlots(left, right, nLeft, colIdx),
		asPGArrayCols:         joinColumnMetadata(left.asPGArrayCols, right.asPGArrayCols, nLeft, nRight),
		asJSONBCols:           joinColumnMetadata(left.asJSONBCols, right.asJSONBCols, nLeft, nRight),
		decodedJSONCols:       joinColumnMetadata(left.decodedJSONCols, right.decodedJSONCols, nLeft, nRight),
		scalarTypes:           joinColumnMetadata(left.scalarTypes, right.scalarTypes, nLeft, nRight),
		dbTypes:               joinColumnMetadata(left.dbTypes, right.dbTypes, nLeft, nRight),
		colIndex:              colIdx,
		qualIndex:             qualIdx,
		rootAliases:           outRoots,
		hasDeclaredDocCol:     left.hasDeclaredDocCol || right.hasDeclaredDocCol,
		docRootIsDeclaredCol:  left.docRootIsDeclaredCol || right.docRootIsDeclaredCol,
		explicitDocRootAlias:  left.explicitDocRootAlias || right.explicitDocRootAlias,
	}
}

func joinMatchesIdentPref(id *IdentExpr, alias, table string) bool {
	if id == nil || len(id.Parts) < 2 {
		return false
	}
	if alias != "" {
		if id.Parts[0] == alias {
			return true
		}
		if alias == table || (strings.Contains(table, ".") && alias == bareTableQualifier(table)) {
			if table != "" {
				if id.Parts[0] == table {
					return true
				}
				if strings.Contains(table, ".") && len(id.Parts) >= 3 && id.Parts[0]+"."+id.Parts[1] == table {
					return true
				}
				if !strings.Contains(table, ".") && len(id.Parts) >= 3 && strings.EqualFold(id.Parts[0], "public") && id.Parts[1] == table {
					return true
				}
			}
		}
		return false
	}
	if table != "" {
		if id.Parts[0] == table {
			return true
		}
		if strings.Contains(table, ".") && len(id.Parts) >= 3 && id.Parts[0]+"."+id.Parts[1] == table {
			return true
		}
		if !strings.Contains(table, ".") && len(id.Parts) >= 3 && strings.EqualFold(id.Parts[0], "public") && id.Parts[1] == table {
			return true
		}
	}
	return false
}

// joinFlatColumnName extracts the top-level column name from id only when id
// refers directly to a flat column of (alias, table) without nested JSON/struct
// field segments (for example, p.payload.id is rejected instead of collapsing
// to "id").
func joinFlatColumnName(id *IdentExpr, alias, table string) (string, bool) {
	if id == nil || len(id.Parts) == 0 {
		return "", false
	}
	switch len(id.Parts) {
	case 1:
		return id.Parts[0], id.Parts[0] != ""
	case 2:
		if sourceMatchesQualifier(id.Parts[0], alias, table) {
			return id.Parts[1], id.Parts[1] != ""
		}
		return "", false
	case 3:
		allowTableQual := alias == "" || alias == table || (strings.Contains(table, ".") && alias == bareTableQualifier(table))
		if !allowTableQual || table == "" {
			return "", false
		}
		if strings.Contains(table, ".") && id.Parts[0]+"."+id.Parts[1] == table {
			return id.Parts[2], id.Parts[2] != ""
		}
		if !strings.Contains(table, ".") && strings.EqualFold(id.Parts[0], "public") && id.Parts[1] == table {
			return id.Parts[2], id.Parts[2] != ""
		}
		return "", false
	default:
		return "", false
	}
}

// --- Entry Point Called from evalSelectWithModeHint ---

func (ec *extendedExecCtx) tryExecSpillOrPushdownJoinSelect(
	stmt *SelectStmt,
	outer *outerScope,
	zeroRowMode bool,
	rnHint *rowNumberTopKHint,
) (*memTable, bool, error) {
	if zeroRowMode || outer != nil || ec == nil || ec.loadTable != nil || stmt == nil {
		return nil, false, nil
	}
	if stmt.Locking != nil || stmt.Unnest != nil || stmt.setOp != nil || stmt.recursive != nil || stmt.Values != nil {
		return nil, false, nil
	}

	// 1. Correlated NOT EXISTS / EXISTS anti/semi-join over spilled CTEs (e.g., q098).
	if stmt.Join == nil && len(stmt.ExtraJoins) == 0 && stmt.From.Subquery == nil && stmt.From.TableFunc == nil {
		if ec.activeSpilledCTE(stmt.From.Name) != nil && stmt.Where != nil {
			if tbl, handled, err := ec.tryExecSpilledCTENotExists(stmt, rnHint); err != nil || handled {
				return tbl, handled, err
			}
		}
		return nil, false, nil
	}

	// 2. Single JOIN with one physical columnar table and one CTE/subquery side:
	//    small-side IN pushdown (<= 8,192 distinct non-null keys) OR co-partitioned
	//    Grace hash join streaming directly from physical columnar scan.
	if stmt.Join != nil && len(stmt.ExtraJoins) == 0 {
		if tbl, handled, err := ec.tryExecPhysicalColumnarJoinSelect(stmt, rnHint); err != nil || handled {
			return tbl, handled, err
		}
	}

	// 3. Multi-CTE / Spilled-CTE 2-way, self-join, or N-way same-key Grace hash join.
	if stmt.Join != nil && ec.canUseJoinCTESpill() {
		if ec.selectReferencesSpilledCTE(stmt) {
			if tbl, handled, err := ec.tryExecSpilledCTEJoinSelect(stmt, rnHint); err != nil || handled {
				return tbl, handled, err
			}
		}
	}

	return nil, false, nil
}

// --- Path 1: NOT EXISTS / EXISTS Anti/Semi-Join over Spilled CTEs (q027, q098) ---

func combineJoinConjuncts(conjs []Expr) Expr {
	if len(conjs) == 0 {
		return nil
	}
	out := conjs[0]
	for i := 1; i < len(conjs); i++ {
		out = &BinaryExpr{Op: query.OpAnd, Left: out, Right: conjs[i]}
	}
	return out
}

// exprOnlyRefsRightInfallible returns true iff e is infallible/side-effect-free
// and every identifier inside e unambiguously resolves to rightSchema (never
// referencing the outer left side or nested field paths).
func exprOnlyRefsRightInfallible(
	e Expr,
	isL, isR func(*IdentExpr) bool,
	rightSchema *memTable,
) bool {
	if !exprIsInfallibleNoSideEffects(e) {
		return false
	}
	var walk func(Expr) bool
	walk = func(cur Expr) bool {
		if cur == nil {
			return true
		}
		switch n := cur.(type) {
		case *LiteralExpr, *ParamExpr:
			return true
		case *IdentExpr:
			if len(n.Parts) == 0 {
				return false
			}
			if len(n.Parts) == 1 {
				_, subCol, ok := rightSchema.resolveIdent(n)
				return ok && subCol == ""
			}
			if !isR(n) || isL(n) {
				return false
			}
			_, subCol, ok := rightSchema.resolveIdent(n)
			return ok && subCol == ""
		case *UnaryExpr:
			return walk(n.Child)
		case *BinaryExpr:
			return walk(n.Left) && walk(n.Right)
		case *BetweenExpr:
			return walk(n.Child) && walk(n.Low) && walk(n.High)
		case *InExpr:
			if !walk(n.Child) {
				return false
			}
			for _, item := range n.List {
				if !walk(item) {
					return false
				}
			}
			return true
		default:
			return false
		}
	}
	return walk(e)
}

func (ec *extendedExecCtx) tryExecSpilledCTENotExists(stmt *SelectStmt, rnHint *rowNumberTopKHint) (*memTable, bool, error) {
	return ec.tryExecCTENotExistsSpilled(stmt, rnHint, false)
}

func (ec *extendedExecCtx) tryExecCTENotExistsSpilled(stmt *SelectStmt, rnHint *rowNumberTopKHint, allowInMemLeft bool) (*memTable, bool, error) {
	leftRel := ec.activeSpilledCTE(stmt.From.Name)
	var leftMem *memTable
	if leftRel == nil {
		if !allowInMemLeft {
			return nil, false, nil
		}
		leftMem = ec.ctes[stmt.From.Name]
		if leftMem == nil || len(leftMem.rows) == 0 {
			return nil, false, nil
		}
		if len(leftMem.recordSlots) > 0 || len(leftMem.syntheticDocSlots) > 0 || len(leftMem.syntheticBSONDocSlots) > 0 {
			return nil, false, nil
		}
	}
	if stmt.From.Lateral || len(stmt.From.ColumnAliases) > 0 || ec.opts.MaxScanDocs > 0 {
		return nil, false, nil
	}

	// Split top-level outer WHERE AND-conjuncts into preOuter + single *ExistsExpr + postOuter.
	outerConjs := splitJoinConjuncts(stmt.Where, nil)
	var ex *ExistsExpr
	exIdx := -1
	for i, c := range outerConjs {
		if e, ok := c.(*ExistsExpr); ok {
			if ex != nil || e.Query == nil {
				return nil, false, nil
			}
			ex = e
			exIdx = i
		}
	}
	if ex == nil {
		return nil, false, nil
	}
	preOuterConjs := outerConjs[:exIdx]
	postOuterConjs := outerConjs[exIdx+1:]
	for _, c := range preOuterConjs {
		if exprHasAnySubquery(c) || exprHasAdvisoryLockFunc(c) || exprHasWindow(c) || containsNonWindowAggregate(c) || selectHasVolatileExprs(&SelectStmt{Where: c}) {
			return nil, false, nil
		}
	}
	for _, c := range postOuterConjs {
		if exprHasAnySubquery(c) || exprHasAdvisoryLockFunc(c) || exprHasWindow(c) || containsNonWindowAggregate(c) || selectHasVolatileExprs(&SelectStmt{Where: c}) {
			return nil, false, nil
		}
		// If a pre-EXISTS conjunct can evaluate to UNKNOWN (NULL), SQL AND
		// short-circuits only on FALSE — not UNKNOWN — so a fallible post-EXISTS
		// conjunct could still raise an error. Require postOuterConjs to be
		// infallible whenever preOuterConjs is non-empty.
		if len(preOuterConjs) > 0 && !exprIsInfallibleNoSideEffects(c) {
			return nil, false, nil
		}
	}

	sub := ex.Query
	if sub.From.Subquery != nil || sub.From.TableFunc != nil || sub.From.Lateral || len(sub.From.ColumnAliases) > 0 ||
		sub.Join != nil || len(sub.ExtraJoins) > 0 ||
		len(sub.GroupBy) > 0 || sub.Having != nil || sub.Where == nil ||
		sub.Limit != nil || sub.Offset != nil || sub.setOp != nil || sub.recursive != nil ||
		sub.Values != nil || sub.Unnest != nil || len(sub.With) > 0 || sub.Locking != nil ||
		selectHasSubqueryExprs(sub) || selectHasAdvisoryLocks(sub) || selectHasWindowExprs(sub) || selectHasVolatileExprs(sub) {
		return nil, false, nil
	}
	for _, item := range sub.Select {
		if !item.Star && containsNonWindowAggregate(item.Expr) {
			return nil, false, nil
		}
	}
	for _, ob := range sub.OrderBy {
		if containsNonWindowAggregate(ob.Expr) {
			return nil, false, nil
		}
	}
	rightSpill := ec.activeSpilledCTE(sub.From.Name)
	var rightMem *memTable
	if rightSpill == nil {
		rightMem = ec.ctes[sub.From.Name]
	}
	if rightSpill == nil && rightMem == nil {
		return nil, false, nil
	}

	leftAlias := stmt.From.Alias
	if leftAlias == "" {
		leftAlias = stmt.From.Name
	}
	rightAlias := sub.From.Alias
	if rightAlias == "" {
		rightAlias = sub.From.Name
	}
	var leftSchema *memTable
	if leftRel != nil {
		leftSchema = leftRel.schema.cloneWithAlias(stmt.From.Alias, stmt.From.Name)
	} else {
		leftSchema = leftMem.cloneWithAlias(stmt.From.Alias, stmt.From.Name)
	}
	leftSchema.databaseName = DatabaseNameFromContext(ec.ctx)
	leftSchema.catalogCtx = ec.ctx
	leftSchema.sessionLookup = SessionParamLookupFromContext(ec.ctx)
	var rightSchema *memTable
	if rightSpill != nil {
		rightSchema = rightSpill.schema.cloneWithAlias(sub.From.Alias, sub.From.Name)
	} else {
		rightSchema = rightMem.cloneWithAlias(sub.From.Alias, sub.From.Name)
	}
	rightSchema.databaseName = DatabaseNameFromContext(ec.ctx)
	rightSchema.catalogCtx = ec.ctx
	rightSchema.sessionLookup = SessionParamLookupFromContext(ec.ctx)

	isL := func(id *IdentExpr) bool { return joinMatchesIdentPref(id, leftAlias, stmt.From.Name) }
	isR := func(id *IdentExpr) bool { return joinMatchesIdentPref(id, rightAlias, sub.From.Name) }

	// Extract correlated equalities (supporting both single-key `r.col = l.col`
	// and composite/expression keys such as q027 `b.UserID = a.UserID AND b.dy = a.dy - 1`)
	// plus pure right-side infallible local filters (`d2.dy = '2013-07-08'`).
	outerScopeForEx := &outerScope{
		aliases: make(map[string]bool, 4),
		columns: make(map[string]bool, len(leftSchema.columns)+2),
	}
	registerScopeSourceAlias(outerScopeForEx.aliases, stmt.From.Name, leftAlias)
	for _, cn := range leftSchema.columns {
		outerScopeForEx.columns[cn] = true
	}
	innerLocalConjs, innerCorrExprs, outerCorrExprs, okCorr := ec.cb1b5ExtractPureExistsCorrelation(ex, outerScopeForEx)
	if !okCorr || len(innerCorrExprs) == 0 || len(innerCorrExprs) != len(outerCorrExprs) {
		return nil, false, nil
	}
	for _, c := range innerLocalConjs {
		if !exprOnlyRefsRightInfallible(c, isL, isR, rightSchema) {
			return nil, false, nil
		}
	}
	// Find a primary column=column pair (lSlot, rSlot) for hash co-partitioning.
	primaryIdx, lSlot, rSlot := -1, -1, -1
	for ci := range innerCorrExprs {
		li, lok := outerCorrExprs[ci].(*IdentExpr)
		ri, rok := innerCorrExprs[ci].(*IdentExpr)
		if !lok || !rok {
			continue
		}
		ls, lSub, lFound := leftSchema.resolveIdent(li)
		rs, rSub, rFound := rightSchema.resolveIdent(ri)
		if lFound && lSub == "" && rFound && rSub == "" {
			primaryIdx, lSlot, rSlot = ci, ls, rs
			break
		}
	}
	if lSlot < 0 || rSlot < 0 {
		return nil, false, nil
	}
	// Every right-side correlation key is evaluated for all right rows before
	// probing left rows, so every innerCorrExprs entry MUST be infallible.
	// On the outer side, require every outerCorrExprs entry to be infallible
	// except a single secondary expression (kCorr == 2, primaryIdx == 0, e.g.
	// q027 `b.UserID = a.UserID AND b.dy = a.dy - 1`), which is deferred until
	// after the primary key matches a right-side row.
	kCorr := len(innerCorrExprs)
	allOuterCorrInfallible := true
	for ci := 0; ci < kCorr; ci++ {
		if !exprIsInfallibleNoSideEffects(innerCorrExprs[ci]) {
			return nil, false, nil
		}
		if !exprIsInfallibleNoSideEffects(outerCorrExprs[ci]) {
			allOuterCorrInfallible = false
			if kCorr != 2 || primaryIdx != 0 || ci != 1 {
				return nil, false, nil
			}
		}
	}
	lCorrCEs := make([]*compiledMemExpr, kCorr)
	rCorrCEs := make([]*compiledMemExpr, kCorr)
	var err error
	for ci := 0; ci < kCorr; ci++ {
		lCorrCEs[ci], err = compileMemExpr(outerCorrExprs[ci], leftSchema, ec.params)
		if err != nil {
			return nil, false, nil
		}
		rCorrCEs[ci], err = compileMemExpr(innerCorrExprs[ci], rightSchema, ec.params)
		if err != nil {
			return nil, false, nil
		}
	}
	rightLocalConjs := innerLocalConjs

	var preOuterCE, postOuterCE, rightWhereCE *compiledMemExpr
	if len(preOuterConjs) > 0 {
		preOuterCE, err = compileMemExpr(combineJoinConjuncts(preOuterConjs), leftSchema, ec.params)
		if err != nil {
			return nil, false, nil
		}
	}
	if len(postOuterConjs) > 0 {
		postOuterCE, err = compileMemExpr(combineJoinConjuncts(postOuterConjs), leftSchema, ec.params)
		if err != nil {
			return nil, false, nil
		}
	}
	if len(rightLocalConjs) > 0 {
		rightWhereCE, err = compileMemExpr(combineJoinConjuncts(rightLocalConjs), rightSchema, ec.params)
		if err != nil {
			return nil, false, nil
		}
	}

	// Build streaming post-filter GROUP BY accumulator if aggregate query, or
	// collect surviving rows for finalizeNonAggJoinedRows if non-aggregate query.
	// Clear Where on the shallow copy because ALL top-level outer WHERE conjuncts
	// (preOuter, EXISTS/NOT EXISTS, postOuter) are evaluated directly here.
	stmtNoWhere := *stmt
	stmtNoWhere.Where = nil
	if selectHasSubqueryExprs(&stmtNoWhere) || selectHasAdvisoryLocks(&stmtNoWhere) {
		return nil, false, nil
	}
	partKeySlots := map[int]bool{lSlot: true}
	acc, hasAgg, err := ec.newStreamingJoinGroupAcc(leftSchema, &stmtNoWhere, rnHint, partKeySlots)
	if err != nil {
		return nil, false, err
	}
	queryNeedsAgg := len(stmt.GroupBy) > 0 || stmt.Having != nil
	if !queryNeedsAgg {
		for _, item := range stmt.Select {
			if !item.Star && containsNonWindowAggregate(item.Expr) {
				queryNeedsAgg = true
				break
			}
		}
	}
	if !queryNeedsAgg {
		for _, ob := range stmt.OrderBy {
			if containsNonWindowAggregate(ob.Expr) {
				queryNeedsAgg = true
				break
			}
		}
	}
	if queryNeedsAgg && !hasAgg {
		return nil, false, nil
	}
	if !hasAgg {
		if selectHasWindowExprs(&stmtNoWhere) || selectHasQualifiedStar(&stmtNoWhere) {
			return nil, false, nil
		}
		for _, item := range stmt.Select {
			if item.Star {
				return nil, false, nil
			}
		}
	}
	if hk := testJoinCTESpillHooks.Load(); hk != nil && hk.onSpilledAntiJoin != nil {
		hk.onSpilledAntiJoin(stmt.From.Name, sub.From.Name, ex.Negated)
	}

	remBudget := ec.remainingSpillBudget()
	var numParts int
	if leftRel != nil && leftRel.partKeySlot == lSlot {
		numParts = leftRel.numParts
	} else {
		numParts, _ = chooseJoinSpillLayout(remBudget)
	}
	lPart, lOwned, err := ec.ensurePartitionedSource(leftMem, leftRel, leftSchema, lSlot, numParts, false)
	if err != nil {
		return nil, true, err
	}
	if lOwned {
		defer lPart.Close()
	}
	rPart, rOwned, err := ec.ensurePartitionedSource(rightMem, rightSpill, rightSchema, rSlot, numParts, true)
	if err != nil {
		return nil, true, err
	}
	if rOwned {
		defer rPart.Close()
	}

	var lScratch, rScratch []byte
	var outRows [][]query.Value
	var outRowsCharged int64
	releaseOutRows := func() {
		if outRowsCharged > 0 {
			ec.budget.releaseBytes(outRowsCharged)
			outRowsCharged = 0
		}
	}
	cleanupAcc := func() {
		if hasAgg {
			acc.reset()
		}
		releaseOutRows()
	}

	rKeyBuf := make([]query.Value, kCorr)
	lKeyBuf := make([]query.Value, kCorr)
	for p := 0; p < numParts; p++ {
		if err := ec.ctx.Err(); err != nil {
			cleanupAcc()
			return nil, true, err
		}
		rKeys := make(map[uint64][][]query.Value)
		var rPrimaryKeys map[uint64][]query.Value
		if !allOuterCorrInfallible {
			rPrimaryKeys = make(map[uint64][]query.Value)
		}
		var rKeysCharged int64
		var pSingle [1]query.Value
		if err := rPart.forEachPartitionRow(ec.ctx, p, &rScratch, func(row []query.Value) error {
			if rightWhereCE != nil {
				okR, rErr := rightWhereCE.evalBool(row)
				if rErr != nil {
					return rErr
				}
				if !okR {
					return nil
				}
			}
			for ci, ce := range rCorrCEs {
				v, cErr := ce.eval(row)
				if cErr != nil {
					return cErr
				}
				if v.IsNullOrMissing() {
					return nil
				}
				rKeyBuf[ci] = v
			}
			h := query.HashValueTuple(rKeyBuf)
			for _, prev := range rKeys[h] {
				if valueTuplesEqual(prev, rKeyBuf) {
					return nil
				}
			}
			tupOwned := make([]query.Value, kCorr)
			var inc int64 = 32
			for ci := range rKeyBuf {
				tupOwned[ci] = joinSpillCloneValue(rKeyBuf[ci])
				inc += estimateValueBytes(tupOwned[ci])
			}
			var addPrimary bool
			var ph uint64
			if rPrimaryKeys != nil {
				pSingle[0] = tupOwned[primaryIdx]
				ph = query.HashValueTuple(pSingle[:])
				seenPrim := false
				for _, prevP := range rPrimaryKeys[ph] {
					if cmp, ok := query.CompareValues(prevP, tupOwned[primaryIdx], query.NullSemanticsSQL); ok && cmp == 0 {
						seenPrim = true
						break
					}
				}
				if !seenPrim {
					addPrimary = true
					inc += 24
				}
			}
			if err := ec.budget.addBytes(inc); err != nil {
				ec.budget.releaseBytes(inc)
				return err
			}
			rKeysCharged += inc
			rKeys[h] = append(rKeys[h], tupOwned)
			if addPrimary {
				rPrimaryKeys[ph] = append(rPrimaryKeys[ph], tupOwned[primaryIdx])
			}
			return nil
		}); err != nil {
			if rKeysCharged > 0 {
				ec.budget.releaseBytes(rKeysCharged)
			}
			cleanupAcc()
			return nil, true, err
		}
		if err := lPart.forEachPartitionRow(ec.ctx, p, &lScratch, func(row []query.Value) error {
			if preOuterCE != nil {
				okPre, pErr := preOuterCE.evalBool(row)
				if pErr != nil {
					return pErr
				}
				if !okPre {
					return nil
				}
			}
			found := false
			if len(rKeys) > 0 {
				hasNull := false
				primaryMatched := true
				if rPrimaryKeys != nil {
					pv, cErr := lCorrCEs[primaryIdx].eval(row)
					if cErr != nil {
						return cErr
					}
					if pv.IsNullOrMissing() {
						hasNull = true
					} else {
						lKeyBuf[primaryIdx] = pv
						pSingle[0] = pv
						ph := query.HashValueTuple(pSingle[:])
						primaryMatched = false
						for _, rv := range rPrimaryKeys[ph] {
							if cmp, ok := query.CompareValues(pv, rv, query.NullSemanticsSQL); ok && cmp == 0 {
								primaryMatched = true
								break
							}
						}
					}
				}
				if !hasNull && primaryMatched {
					for ci, ce := range lCorrCEs {
						if rPrimaryKeys != nil && ci == primaryIdx {
							continue
						}
						v, cErr := ce.eval(row)
						if cErr != nil {
							return cErr
						}
						if v.IsNullOrMissing() {
							hasNull = true
							break
						}
						lKeyBuf[ci] = v
					}
					if !hasNull {
						h := query.HashValueTuple(lKeyBuf)
						for _, rv := range rKeys[h] {
							if valueTuplesEqual(lKeyBuf, rv) {
								found = true
								break
							}
						}
					}
				}
			}
			keep := found
			if ex.Negated {
				keep = !found
			}
			if !keep {
				return nil
			}
			if postOuterCE != nil {
				okPost, pErr := postOuterCE.evalBool(row)
				if pErr != nil {
					return pErr
				}
				if !okPost {
					return nil
				}
			}
			if hasAgg {
				return acc.addRow(row)
			}
			cp := joinSpillCloneRow(row)
			inc := estimateRowBytes(cp)
			if err := ec.budget.addBytes(inc); err != nil {
				ec.budget.releaseBytes(inc)
				return err
			}
			outRowsCharged += inc
			outRows = append(outRows, cp)
			return nil
		}); err != nil {
			if rKeysCharged > 0 {
				ec.budget.releaseBytes(rKeysCharged)
			}
			cleanupAcc()
			return nil, true, err
		}
		if rKeysCharged > 0 {
			ec.budget.releaseBytes(rKeysCharged)
		}
		if hasAgg {
			acc.flushPartitionDistinctKeys()
		}
		if lOwned {
			lPart.store.ReleasePartition(p)
		}
		if rOwned {
			rPart.store.ReleasePartition(p)
		}
	}
	if hasAgg {
		res, err := acc.finalize()
		return res, true, err
	}
	res, err := ec.finalizeNonAggJoinedRows(&stmtNoWhere, rnHint, leftSchema, outRows)
	releaseOutRows()
	return res, true, err
}

// --- Path 2: Physical Columnar Join (Budgeted IN Pushdown + Co-Partitioned Spill) ---

var errStopJoinPushedKeyScan = errors.New("stop join pushed key scan")

type joinPushedKeySet struct {
	physSlot     int
	colName      string
	kind         query.ValueKind
	intSet       map[int64]struct{}
	strSet       map[string]struct{}
	intSlice     []int64
	strSlice     []string
	minInt       int64
	maxInt       int64
	minStr       string
	maxStr       string
	chargedBytes int64
}

func releaseJoinPushedKeys(budget *memBudget, keys []joinPushedKeySet) {
	for i := range keys {
		if keys[i].chargedBytes > 0 && budget != nil {
			budget.releaseBytes(keys[i].chargedBytes)
		}
		keys[i].chargedBytes = 0
		keys[i].intSet = nil
		keys[i].strSet = nil
		keys[i].intSlice = nil
		keys[i].strSlice = nil
	}
}

func (ec *extendedExecCtx) collectJoinPushedKeys(
	meta collections.CollectionMeta,
	reqCols []string,
	reqColTypes []collections.ColumnStoreValueType,
	physKeySlots []int,
	buildKeySlots []int,
	cloneStrings bool,
	forEachRow func(fn func([]query.Value) error) error,
) (pushedKeys []joinPushedKeySet, maxDistinct int, nonNullRows int64, emptyBuild bool, budgetDeclined bool, err error) {
	maxKeys, maxStrBytes := cb1b5OuterDomainInLimits(ec.budget)
	if maxKeys <= 0 {
		return nil, 0, 0, false, true, nil
	}
	var domBudget int64
	if ec.budget != nil && ec.budget.limit > 0 {
		rem := ec.budget.limit - ec.budget.used
		if rem <= 0 {
			return nil, 0, 0, false, true, nil
		}
		domBudget = rem / 8
		if domBudget > cb1b10MaxOuterDomainBudget {
			domBudget = cb1b10MaxOuterDomainBudget
		}
	}

	type colBuilder struct {
		physSlot     int
		buildSlot    int
		colName      string
		kind         query.ValueKind
		active       bool
		seenInt      map[int64]struct{}
		seenStr      map[string]struct{}
		intSlice     []int64
		strSlice     []string
		minInt       int64
		maxInt       int64
		minStr       string
		maxStr       string
		hasMinMax    bool
		strBytes     int64
		chargedBytes int64
	}
	builders := make([]colBuilder, 0, len(physKeySlots))
	for ki := range physKeySlots {
		pSlot := physKeySlots[ki]
		wantKind, okKind := joinColPlainPushdownKind(meta, reqCols[pSlot], reqColTypes[pSlot])
		if !okKind {
			continue
		}
		cb := colBuilder{
			physSlot:  pSlot,
			buildSlot: buildKeySlots[ki],
			colName:   reqCols[pSlot],
			kind:      wantKind,
			active:    true,
		}
		if wantKind == query.KindInt64 {
			cb.seenInt = make(map[int64]struct{}, 64)
			cb.intSlice = make([]int64, 0, 64)
		} else {
			cb.seenStr = make(map[string]struct{}, 64)
			cb.strSlice = make([]string, 0, 64)
		}
		builders = append(builders, cb)
	}
	if len(builders) == 0 {
		return nil, 0, 0, false, false, nil
	}

	var totalCharged int64
	dropBuilder := func(cb *colBuilder) {
		if cb.chargedBytes > 0 {
			if ec.budget != nil {
				ec.budget.releaseBytes(cb.chargedBytes)
			}
			totalCharged -= cb.chargedBytes
			cb.chargedBytes = 0
		}
		cb.active = false
		cb.seenInt = nil
		cb.seenStr = nil
		cb.intSlice = nil
		cb.strSlice = nil
	}
	releaseAllBuilders := func() {
		for i := range builders {
			dropBuilder(&builders[i])
		}
	}

	activeCount := len(builders)
	scanComplete := true
	scanErr := forEachRow(func(bRow []query.Value) error {
		for _, bs := range buildKeySlots {
			if bs >= len(bRow) || bRow[bs].IsNullOrMissing() {
				return nil
			}
		}
		nonNullRows++
		for i := range builders {
			cb := &builders[i]
			if !cb.active {
				continue
			}
			v := bRow[cb.buildSlot]
			if cb.kind == query.KindInt64 {
				if v.Kind != query.KindInt64 {
					dropBuilder(cb)
					activeCount--
					continue
				}
				if _, dup := cb.seenInt[v.I64]; dup {
					continue
				}
				if len(cb.seenInt) >= maxKeys {
					budgetDeclined = true
					dropBuilder(cb)
					activeCount--
					continue
				}
				inc := int64(cb1b10OuterDomainEntryBytes)
				if domBudget > 0 && totalCharged+inc > domBudget {
					budgetDeclined = true
					dropBuilder(cb)
					activeCount--
					continue
				}
				if ec.budget != nil && ec.budget.limit > 0 {
					if addErr := ec.budget.addBytes(inc); addErr != nil {
						ec.budget.releaseBytes(inc)
						budgetDeclined = true
						dropBuilder(cb)
						activeCount--
						continue
					}
					cb.chargedBytes += inc
					totalCharged += inc
				}
				cb.seenInt[v.I64] = struct{}{}
				if !cb.hasMinMax {
					cb.minInt, cb.maxInt = v.I64, v.I64
					cb.hasMinMax = true
				} else {
					if v.I64 < cb.minInt {
						cb.minInt = v.I64
					}
					if v.I64 > cb.maxInt {
						cb.maxInt = v.I64
					}
				}
				if len(cb.seenInt) <= smallSideJoinPushdownMaxKeys {
					cb.intSlice = append(cb.intSlice, v.I64)
				} else if cb.intSlice != nil {
					cb.intSlice = nil
				}
			} else {
				if v.Kind != query.KindString {
					dropBuilder(cb)
					activeCount--
					continue
				}
				s := v.AsString()
				if _, dup := cb.seenStr[s]; dup {
					continue
				}
				strCost := int64(len(s))
				if len(cb.seenStr) >= maxKeys || (maxStrBytes > 0 && cb.strBytes+strCost > maxStrBytes) {
					budgetDeclined = true
					dropBuilder(cb)
					activeCount--
					continue
				}
				inc := int64(cb1b10OuterDomainEntryBytes) + strCost
				if domBudget > 0 && totalCharged+inc > domBudget {
					budgetDeclined = true
					dropBuilder(cb)
					activeCount--
					continue
				}
				if ec.budget != nil && ec.budget.limit > 0 {
					if addErr := ec.budget.addBytes(inc); addErr != nil {
						ec.budget.releaseBytes(inc)
						budgetDeclined = true
						dropBuilder(cb)
						activeCount--
						continue
					}
					cb.chargedBytes += inc
					totalCharged += inc
				}
				if cloneStrings {
					s = strings.Clone(s)
				}
				cb.strBytes += strCost
				cb.seenStr[s] = struct{}{}
				if !cb.hasMinMax {
					cb.minStr, cb.maxStr = s, s
					cb.hasMinMax = true
				} else {
					if s < cb.minStr {
						cb.minStr = s
					}
					if s > cb.maxStr {
						cb.maxStr = s
					}
				}
				if len(cb.seenStr) <= smallSideJoinPushdownMaxKeys {
					cb.strSlice = append(cb.strSlice, s)
				} else if cb.strSlice != nil {
					cb.strSlice = nil
				}
			}
		}
		if activeCount == 0 {
			scanComplete = false
			return errStopJoinPushedKeyScan
		}
		return nil
	})
	if scanErr != nil && !errors.Is(scanErr, errStopJoinPushedKeyScan) {
		releaseAllBuilders()
		return nil, 0, 0, false, false, scanErr
	}
	if scanComplete && nonNullRows == 0 {
		releaseAllBuilders()
		return nil, 0, 0, true, false, nil
	}

	pushedKeys = make([]joinPushedKeySet, 0, activeCount)
	for i := range builders {
		cb := &builders[i]
		if !cb.active {
			continue
		}
		n := len(cb.seenInt)
		if cb.kind == query.KindString {
			n = len(cb.seenStr)
		}
		if n == 0 {
			dropBuilder(cb)
			continue
		}
		if n > maxDistinct {
			maxDistinct = n
		}
		pushedKeys = append(pushedKeys, joinPushedKeySet{
			physSlot:     cb.physSlot,
			colName:      cb.colName,
			kind:         cb.kind,
			intSet:       cb.seenInt,
			strSet:       cb.seenStr,
			intSlice:     cb.intSlice,
			strSlice:     cb.strSlice,
			minInt:       cb.minInt,
			maxInt:       cb.maxInt,
			minStr:       cb.minStr,
			maxStr:       cb.maxStr,
			chargedBytes: cb.chargedBytes,
		})
	}
	return pushedKeys, maxDistinct, nonNullRows, false, budgetDeclined, nil
}

func buildJoinPushedScanPredicates(
	zonePreds []collections.ColumnZonePredicate,
	pushedKeys []joinPushedKeySet,
	colByExact map[string]collections.ColumnStoreColumn,
) (
	outZonePreds []collections.ColumnZonePredicate,
	preFilterCols []string,
	preFilterFn func(int, *collections.ProjectedColumnBatch, []bool) (bool, error),
	pushedColNames []string,
) {
	outZonePreds = zonePreds
	pushedColNames = make([]string, 0, len(pushedKeys))
	preFilterColIdx := make(map[string]int, len(pushedKeys)+2)
	for _, pk := range pushedKeys {
		pushedColNames = append(pushedColNames, pk.colName)
		if pk.kind == query.KindInt64 {
			if len(pk.intSlice) > 0 {
				outZonePreds = append(outZonePreds, collections.ColumnZonePredicate{
					Column: pk.colName,
					Op:     collections.ColumnZoneOpIn,
					IntSet: pk.intSlice,
				})
			} else if len(pk.intSet) > 0 {
				// > smallSideJoinPushdownMaxKeys: use O(1) [min, max] range zone
				// predicates instead of linear per-granule IntSet scans; PreFilter
				// performs exact O(1) hash-set pruning per granule.
				outZonePreds = append(outZonePreds,
					collections.ColumnZonePredicate{
						Column: pk.colName,
						Op:     collections.ColumnZoneOpGte,
						IntVal: pk.minInt,
					},
					collections.ColumnZonePredicate{
						Column: pk.colName,
						Op:     collections.ColumnZoneOpLte,
						IntVal: pk.maxInt,
					},
				)
			}
		} else {
			if len(pk.strSlice) > 0 {
				outZonePreds = append(outZonePreds, collections.ColumnZonePredicate{
					Column:   pk.colName,
					Op:       collections.ColumnZoneOpIn,
					IsString: true,
					StrSet:   pk.strSlice,
				})
			} else if len(pk.strSet) > 0 {
				outZonePreds = append(outZonePreds,
					collections.ColumnZonePredicate{
						Column:   pk.colName,
						Op:       collections.ColumnZoneOpGte,
						IsString: true,
						StrVal:   pk.minStr,
					},
					collections.ColumnZonePredicate{
						Column:   pk.colName,
						Op:       collections.ColumnZoneOpLte,
						IsString: true,
						StrVal:   pk.maxStr,
					},
				)
			}
		}
		if _, exists := preFilterColIdx[pk.colName]; !exists {
			preFilterColIdx[pk.colName] = len(preFilterCols)
			preFilterCols = append(preFilterCols, pk.colName)
		}
	}
	preFilterUnsigned := make([]bool, len(preFilterCols))
	for i, cn := range preFilterCols {
		preFilterUnsigned[i] = joinIsUnsignedColType(colByExact[cn].ValueType)
	}
	pksByPreIdx := make([][]*joinPushedKeySet, len(preFilterCols))
	for i := range pushedKeys {
		pi := preFilterColIdx[pushedKeys[i].colName]
		pksByPreIdx[pi] = append(pksByPreIdx[pi], &pushedKeys[i])
	}
	preFilterFn = func(_ int, batch *collections.ProjectedColumnBatch, keepGranules []bool) (bool, error) {
		checkRange := func(start, end int) bool {
			for r := start; r < end; r++ {
				if batch.Visible != nil && !batch.Visible[r] {
					continue
				}
				allOk := true
				for pi, pks := range pksByPreIdx {
					if len(pks) == 0 {
						continue
					}
					v := joinReadProjectedValue(&batch.Columns[pi], r, preFilterUnsigned[pi])
					if v.IsNullOrMissing() {
						allOk = false
						break
					}
					for _, pk := range pks {
						if pk.kind == query.KindInt64 {
							if v.Kind != query.KindInt64 {
								allOk = false
								break
							}
							if _, hit := pk.intSet[v.I64]; !hit {
								allOk = false
								break
							}
						} else {
							if v.Kind != query.KindString {
								allOk = false
								break
							}
							if _, hit := pk.strSet[v.AsString()]; !hit {
								allOk = false
								break
							}
						}
					}
					if !allOk {
						break
					}
				}
				if allOk {
					return true
				}
			}
			return false
		}
		if len(keepGranules) > 0 && len(batch.GranuleRowOffsets) == len(keepGranules)+1 {
			any := false
			for g := range keepGranules {
				if !keepGranules[g] {
					continue
				}
				if checkRange(batch.GranuleRowOffsets[g], batch.GranuleRowOffsets[g+1]) {
					any = true
				} else {
					keepGranules[g] = false
				}
			}
			return any, nil
		}
		return checkRange(0, batch.Rows), nil
	}
	return outZonePreds, preFilterCols, preFilterFn, pushedColNames
}

func joinRowMatchesPushedKeys(keys []joinPushedKeySet, row []query.Value) bool {
	for i := range keys {
		pk := &keys[i]
		if pk.physSlot < 0 || pk.physSlot >= len(row) {
			return false
		}
		v := row[pk.physSlot]
		if v.IsNullOrMissing() {
			return false
		}
		if pk.kind == query.KindInt64 {
			if v.Kind != query.KindInt64 {
				return false
			}
			if _, hit := pk.intSet[v.I64]; !hit {
				return false
			}
		} else {
			if v.Kind != query.KindString {
				return false
			}
			if _, hit := pk.strSet[v.AsString()]; !hit {
				return false
			}
		}
	}
	return true
}

func exprOnlyRefsBuildForTinyJoin(
	e Expr,
	physAlias, physTable, buildAlias, buildTable string,
	fullPhysSchema, buildSchema *memTable,
) bool {
	if e == nil {
		return false
	}
	ok := true
	var walk func(Expr)
	walk = func(cur Expr) {
		if cur == nil || !ok {
			return
		}
		switch n := cur.(type) {
		case *IdentExpr:
			if len(n.Parts) >= 2 {
				if !sourceMatchesQualifier(n.Parts[0], buildAlias, buildTable) {
					ok = false
					return
				}
				if _, sub, found := buildSchema.resolveIdent(n); !found || sub != "" {
					ok = false
				}
				return
			}
			if len(n.Parts) == 1 {
				if fullPhysSchema != nil {
					if _, pSub, inP := fullPhysSchema.resolveIdent(n); inP && pSub == "" {
						ok = false
						return
					}
				}
				if _, sub, found := buildSchema.resolveIdent(n); !found || sub != "" {
					ok = false
				}
				return
			}
			ok = false
		case *LiteralExpr, *ParamExpr:
		case *UnaryExpr:
			walk(n.Child)
		case *BinaryExpr:
			walk(n.Left)
			walk(n.Right)
		case *BetweenExpr:
			walk(n.Child)
			walk(n.Low)
			walk(n.High)
		case *InExpr:
			walk(n.Child)
			for _, it := range n.List {
				walk(it)
			}
		case *LikeExpr:
			walk(n.Child)
			walk(n.Pattern)
		case *CastExpr:
			walk(n.Expr)
		case *CaseExpr:
			walk(n.Operand)
			walk(n.Else)
			for _, w := range n.Whens {
				walk(w.Cond)
				walk(w.Result)
			}
		case *FuncExpr:
			for _, a := range n.Args {
				walk(a)
			}
		default:
			ok = false
		}
	}
	walk(e)
	return ok
}

var errTinyJoinFallback = errors.New("tiny join native group by fallback")

// isPlainIntOrIntCastToFloatForTinyJoinSumAvg returns (ok, expectIntExact) for
// SUM/AVG arguments in tryExecTinyUniqueJoinNativeGroupBy:
//   - Plain integer expressions -> (true, true): never NaN/Inf; integer partials
//     that overflow 64-bit native SUM into KindFloat64 abort via
//     errTinyJoinFallback to exact row-wise sumBig.
//   - CAST(plainInt AS DOUBLE PRECISION / FLOAT8 / REAL / FLOAT4 / FLOAT) ->
//     (true, false): finite integers cast to float64 can never be NaN/+Inf/-Inf,
//     so SUM and COUNT(arg) share the exact same input set and match float64
//     windowAggAcc semantics (e.g., q100 AVG(CAST(h.ResolutionDepth AS DOUBLE PRECISION))).
//   - Arbitrary float columns/expressions -> (false, false): declined to row-wise
//     streamingJoinGroupAcc so NaN/+Inf/-Inf preserve exact standard semantics.
func isPlainIntOrIntCastToFloatForTinyJoinSumAvg(e Expr, meta collections.CollectionMeta, physSchema *memTable, colByExact map[string]collections.ColumnStoreColumn) (ok bool, expectIntExact bool) {
	if isPlainIntForTinyJoinSumAvg(e, meta, physSchema, colByExact) {
		return true, true
	}
	if cast, isCast := e.(*CastExpr); isCast {
		switch strings.ToUpper(strings.TrimSpace(cast.TargetType)) {
		case "DOUBLE PRECISION", "DOUBLE", "FLOAT8", "FLOAT4", "REAL", "FLOAT":
			if isPlainIntForTinyJoinSumAvg(cast.Expr, meta, physSchema, colByExact) {
				return true, false
			}
		}
	}
	return false, false
}

func isPlainIntForTinyJoinSumAvg(e Expr, meta collections.CollectionMeta, physSchema *memTable, colByExact map[string]collections.ColumnStoreColumn) bool {
	if e == nil || physSchema == nil {
		return false
	}
	dt := InferExprType(e, physSchema.exprTypeScope())
	switch dt.Kind {
	case SQLTypeInt2, SQLTypeInt4, SQLTypeInt8, SQLTypeUint64:
		return true
	case SQLTypeUntypedLiteral:
		lit, ok := e.(*LiteralExpr)
		return ok && (lit.Val.Kind == query.KindInt64 || lit.Val.Kind == query.KindUint64)
	case SQLTypeUnknown:
		// For bare/qualified physical columns whose scalarTypes entry is empty,
		// verify the physical ColumnStore/RowSchema column is a plain integer type.
		id, ok := e.(*IdentExpr)
		if !ok {
			return false
		}
		slot, sub, found := physSchema.resolveIdent(id)
		if !found || sub != "" || slot < 0 || slot >= len(physSchema.columns) {
			return false
		}
		colName := physSchema.columns[slot]
		if meta.Options.RowSchema != nil {
			if colDef, ok := rowSchemaColumnByName(meta.Options.RowSchema, colName); ok {
				if colDef.ArrayElementType != "" || isUUIDDeclaredType(colDef.DeclaredType) {
					return false
				}
				return colDef.Type == collections.RowColInt64 && isPlainIntDeclaredType(colDef.DeclaredType)
			}
		}
		if csCol, ok := colByExact[colName]; ok {
			switch csCol.ValueType {
			case collections.ColumnStoreValueInt8, collections.ColumnStoreValueInt16,
				collections.ColumnStoreValueInt32, collections.ColumnStoreValueInt64,
				collections.ColumnStoreValueUint8, collections.ColumnStoreValueUint16,
				collections.ColumnStoreValueUint32, collections.ColumnStoreValueUint64:
				return true
			}
		}
		return false
	default:
		return false
	}
}

// tryExecTinyUniqueJoinNativeGroupBy rewrites an INNER JOIN between a physical
// columnar table and a tiny unique-key build table (<= 4,096 non-null rows, e.g.,
// q100 `versions` and q073 `rc`) with pure equijoin ON, physical-only WHERE, and
// decomposable aggregates directly into a multi-threaded native columnar GROUP BY
// with pushed IN predicates, then filters/rolls up the tiny pre-aggregated rows
// against buildMem and finalizes through acc.finalize().
func (ec *extendedExecCtx) tryExecTinyUniqueJoinNativeGroupBy(
	stmt *SelectStmt,
	col *collections.Collection,
	meta collections.CollectionMeta,
	physTable, physOrigAlias, physAlias, buildTable, buildAlias string,
	fullPhysSchema, physSchema, buildSchema, buildMem *memTable,
	colByExact map[string]collections.ColumnStoreColumn,
	pairs []joinEquiKeyPair,
	reqCols []string,
	physKeySlots, buildKeySlots []int,
	buildPushedKeys []joinPushedKeySet,
	buildPushedMaxDistinct int,
	physOnlyWhere Expr,
	onExpr Expr,
	acc *streamingJoinGroupAcc,
) (*memTable, bool, error) {
	if stmt == nil || col == nil || buildMem == nil || acc == nil || len(pairs) == 0 || len(buildPushedKeys) != len(pairs) {
		return nil, false, nil
	}
	if stmt.Distinct || selectHasWindowExprs(stmt) || selectHasSubqueryExprs(stmt) || selectHasAdvisoryLocks(stmt) || selectHasVolatileExprs(stmt) {
		return nil, false, nil
	}
	// Require pure equijoin ON (no residual non-equi ON conjuncts).
	if onExpr != nil && len(splitJoinConjuncts(onExpr, nil)) != len(pairs) {
		return nil, false, nil
	}
	// Require pure physical WHERE (all WHERE conjuncts captured in physOnlyWhere).
	if stmt.Where != nil {
		if physOnlyWhere == nil || len(splitAndConjuncts(stmt.Where)) != len(splitAndConjuncts(physOnlyWhere)) {
			return nil, false, nil
		}
	}
	// Verify every pushed key set fits within tinyJoinNativeGroupByMaxBuildRows.
	for i := range buildPushedKeys {
		pk := &buildPushedKeys[i]
		if pk.kind == query.KindInt64 {
			if len(pk.intSlice) == 0 || len(pk.intSlice) > tinyJoinNativeGroupByMaxBuildRows {
				return nil, false, nil
			}
		} else {
			if len(pk.strSlice) == 0 || len(pk.strSlice) > tinyJoinNativeGroupByMaxBuildRows {
				return nil, false, nil
			}
		}
	}

	// Verify buildMem has UNIQUE non-null equijoin keys (1:1 semi-join match)
	// and build a tiny lookup index.
	var uniqueCharged int64
	if ec.budget != nil && ec.budget.limit > 0 {
		est := int64(len(buildMem.rows))*48 + 64
		if err := ec.budget.addBytes(est); err != nil {
			ec.budget.releaseBytes(est)
			return nil, false, nil
		}
		uniqueCharged = est
	}
	releaseUnique := func() {
		if uniqueCharged > 0 {
			ec.budget.releaseBytes(uniqueCharged)
			uniqueCharged = 0
		}
	}
	defer releaseUnique()

	uniqueBuild := make(map[uint64][]int, len(buildMem.rows))
	bKeyBuf := make([]query.Value, len(buildKeySlots))
	for bIdx, bRow := range buildMem.rows {
		allNonNull := true
		for ki, bs := range buildKeySlots {
			if bs >= len(bRow) || bRow[bs].IsNullOrMissing() {
				allNonNull = false
				break
			}
			bKeyBuf[ki] = bRow[bs]
		}
		if !allNonNull {
			continue
		}
		h := joinSpillHashTuple(bKeyBuf, 0)
		for _, prevIdx := range uniqueBuild[h] {
			prevRow := buildMem.rows[prevIdx]
			dup := true
			for ki, bs := range buildKeySlots {
				if cmp, ok := query.CompareValues(bKeyBuf[ki], prevRow[bs], query.NullSemanticsSQL); !ok || cmp != 0 {
					dup = false
					break
				}
			}
			if dup {
				// Duplicate build keys alter multiplicity: decline to Branch A.
				return nil, false, nil
			}
		}
		uniqueBuild[h] = append(uniqueBuild[h], bIdx)
	}
	if len(uniqueBuild) == 0 {
		return nil, false, nil
	}

	// Build pre-aggregation GROUP BY list:
	//   slots [0 .. len(pairs)-1]: physical equijoin key columns
	//   slots [len(pairs) ..]:     any additional pure-physical outer GROUP BY exprs
	preGroupExprs := make([]Expr, 0, len(pairs)+len(acc.grpKeys))
	preGroupPhysSlot := make([]int, 0, len(pairs)+len(acc.grpKeys))
	for ki := range pairs {
		pSlot := physKeySlots[ki]
		preGroupExprs = append(preGroupExprs, &IdentExpr{Parts: []string{reqCols[pSlot]}, quotedParts: []bool{true}})
		preGroupPhysSlot = append(preGroupPhysSlot, pSlot)
	}

	resolvePhysSlot := func(e Expr) (int, bool) {
		id, ok := e.(*IdentExpr)
		if !ok {
			return -1, false
		}
		if len(id.Parts) >= 2 && !sourceMatchesQualifier(id.Parts[0], physAlias, physTable) {
			return -1, false
		}
		slot, sub, found := physSchema.resolveIdent(id)
		if !found || sub != "" {
			return -1, false
		}
		return slot, true
	}

	findPreGroupIdx := func(e Expr) int {
		if slot, ok := resolvePhysSlot(e); ok {
			for j, ps := range preGroupPhysSlot {
				if ps == slot {
					return j
				}
			}
		}
		ek := exprCanonicalKey(e)
		for j, pe := range preGroupExprs {
			if exprCanonicalKey(pe) == ek {
				return j
			}
		}
		return -1
	}

	type grpKeySource struct {
		fromBuild bool
		preIdx    int
		buildCE   *compiledMemExpr
	}
	grpSources := make([]grpKeySource, len(acc.grpKeys))
	for gi, gk := range acc.grpKeys {
		if !exprReferencesOtherSource(gk.expr, physAlias, physTable, buildAlias, buildTable, buildSchema) {
			if len(pairs) >= 2 && !exprIsInfallibleNoSideEffects(gk.expr) {
				return nil, false, nil
			}
			idx := findPreGroupIdx(gk.expr)
			if idx < 0 {
				idx = len(preGroupExprs)
				preGroupExprs = append(preGroupExprs, gk.expr)
				if slot, ok := resolvePhysSlot(gk.expr); ok {
					preGroupPhysSlot = append(preGroupPhysSlot, slot)
				} else {
					preGroupPhysSlot = append(preGroupPhysSlot, -1)
				}
			}
			grpSources[gi] = grpKeySource{fromBuild: false, preIdx: idx}
		} else if exprOnlyRefsBuildForTinyJoin(gk.expr, physAlias, physTable, buildAlias, buildTable, fullPhysSchema, buildSchema) {
			ce, err := compileMemExpr(gk.expr, buildSchema, ec.params)
			if err != nil {
				return nil, false, nil
			}
			grpSources[gi] = grpKeySource{fromBuild: true, buildCE: ce}
		} else {
			return nil, false, nil
		}
	}

	// Plan decomposable pre-aggregates matching acc.aggs.
	type tinyAggKind uint8
	const (
		tinyAggCount tinyAggKind = iota + 1
		tinyAggSum
		tinyAggAvg
		tinyAggMin
		tinyAggMax
		tinyAggCountDistinctPreKey
	)
	type aggPlanItem struct {
		kind           tinyAggKind
		preSlot1       int  // index into preStmt output row
		preSlot2       int  // for AVG: COUNT slot index
		expectIntExact bool // true for plain integer SUM/AVG (decline on float64 overflow)
	}
	aggPlans := make([]aggPlanItem, len(acc.aggs))
	preSelect := make([]SelectItem, 0, len(preGroupExprs)+len(acc.aggs)*2)
	for j, ge := range preGroupExprs {
		preSelect = append(preSelect, SelectItem{
			Expr:  ge,
			Alias: fmt.Sprintf("__tj_k%d", j),
		})
	}
	for ai, a := range acc.aggs {
		if a.fn == nil || len(a.fn.OrderBy) > 0 || len(a.fn.WithinGroup) > 0 {
			return nil, false, nil
		}
		op := strings.ToUpper(a.fn.Name)
		if op == "COUNT" && a.fn.Star && !a.distinct {
			slot := len(preSelect)
			preSelect = append(preSelect, SelectItem{
				Expr:  &FuncExpr{Name: "COUNT", Star: true},
				Alias: fmt.Sprintf("__tj_a%d", slot),
			})
			aggPlans[ai] = aggPlanItem{kind: tinyAggCount, preSlot1: slot}
			continue
		}
		if len(a.fn.Args) != 1 || a.fn.Star {
			return nil, false, nil
		}
		arg := a.fn.Args[0]
		if exprReferencesOtherSource(arg, physAlias, physTable, buildAlias, buildTable, buildSchema) {
			return nil, false, nil
		}
		if len(pairs) >= 2 && !exprIsInfallibleNoSideEffects(arg) {
			return nil, false, nil
		}
		if a.distinct {
			if op != "COUNT" {
				return nil, false, nil
			}
			// COUNT(DISTINCT arg) is exact over pre-agg groups whenever arg is
			// itself a pre-group key (e.g., q073 COUNT(DISTINCT h.RegionID)).
			keyIdx := findPreGroupIdx(arg)
			if keyIdx < 0 {
				return nil, false, nil
			}
			aggPlans[ai] = aggPlanItem{kind: tinyAggCountDistinctPreKey, preSlot1: keyIdx}
			continue
		}
		switch op {
		case "COUNT":
			slot := len(preSelect)
			preSelect = append(preSelect, SelectItem{
				Expr:  &FuncExpr{Name: "COUNT", Args: []Expr{arg}},
				Alias: fmt.Sprintf("__tj_a%d", slot),
			})
			aggPlans[ai] = aggPlanItem{kind: tinyAggCount, preSlot1: slot}
		case "SUM":
			okArg, expectInt := isPlainIntOrIntCastToFloatForTinyJoinSumAvg(arg, meta, physSchema, colByExact)
			if !okArg {
				return nil, false, nil
			}
			slot := len(preSelect)
			preSelect = append(preSelect, SelectItem{
				Expr:  &FuncExpr{Name: "SUM", Args: []Expr{arg}},
				Alias: fmt.Sprintf("__tj_a%d", slot),
			})
			aggPlans[ai] = aggPlanItem{kind: tinyAggSum, preSlot1: slot, expectIntExact: expectInt}
		case "AVG":
			okArg, expectInt := isPlainIntOrIntCastToFloatForTinyJoinSumAvg(arg, meta, physSchema, colByExact)
			if !okArg {
				return nil, false, nil
			}
			sumSlot := len(preSelect)
			preSelect = append(preSelect, SelectItem{
				Expr:  &FuncExpr{Name: "SUM", Args: []Expr{arg}},
				Alias: fmt.Sprintf("__tj_a%d", sumSlot),
			})
			cntSlot := len(preSelect)
			preSelect = append(preSelect, SelectItem{
				Expr:  &FuncExpr{Name: "COUNT", Args: []Expr{arg}},
				Alias: fmt.Sprintf("__tj_a%d", cntSlot),
			})
			aggPlans[ai] = aggPlanItem{kind: tinyAggAvg, preSlot1: sumSlot, preSlot2: cntSlot, expectIntExact: expectInt}
		case "MIN":
			slot := len(preSelect)
			preSelect = append(preSelect, SelectItem{
				Expr:  &FuncExpr{Name: "MIN", Args: []Expr{arg}},
				Alias: fmt.Sprintf("__tj_a%d", slot),
			})
			aggPlans[ai] = aggPlanItem{kind: tinyAggMin, preSlot1: slot}
		case "MAX":
			slot := len(preSelect)
			preSelect = append(preSelect, SelectItem{
				Expr:  &FuncExpr{Name: "MAX", Args: []Expr{arg}},
				Alias: fmt.Sprintf("__tj_a%d", slot),
			})
			aggPlans[ai] = aggPlanItem{kind: tinyAggMax, preSlot1: slot}
		default:
			return nil, false, nil
		}
	}

	// Build preStmt WHERE: physOnlyWhere AND h.k1 IN (...) [AND h.k2 IN (...)].
	var preWhere Expr = physOnlyWhere
	pushedColNames := make([]string, 0, len(buildPushedKeys))
	for i := range buildPushedKeys {
		pk := &buildPushedKeys[i]
		pushedColNames = append(pushedColNames, pk.colName)
		var lits []Expr
		if pk.kind == query.KindInt64 {
			lits = make([]Expr, len(pk.intSlice))
			for li, v := range pk.intSlice {
				lits[li] = &LiteralExpr{Val: query.Int64Value(v)}
			}
		} else {
			lits = make([]Expr, len(pk.strSlice))
			for li, s := range pk.strSlice {
				lits[li] = &LiteralExpr{Val: query.StringValue(s)}
			}
		}
		inPred := &InExpr{
			Child: &IdentExpr{Parts: []string{pk.colName}, quotedParts: []bool{true}},
			List:  lits,
		}
		if preWhere == nil {
			preWhere = inPred
		} else {
			preWhere = &BinaryExpr{Op: query.OpAnd, Left: preWhere, Right: inPred}
		}
	}

	// Use 1-based positional ordinals in preStmt.GroupBy (matching
	// cb1b5EvalInnerCorrKeys) so constant integer GROUP BY expressions
	// resolved from SELECT aliases (e.g. `SELECT 99 AS tag ... GROUP BY tag`)
	// are never misinterpreted as out-of-range ordinals by the native compiler.
	preGroupByPos := make([]Expr, len(preGroupExprs))
	for j := range preGroupExprs {
		preGroupByPos[j] = &LiteralExpr{Val: query.Int64Value(int64(j + 1))}
	}
	preStmt := &SelectStmt{
		Select:  preSelect,
		From:    TableRef{Name: physTable, Alias: physOrigAlias},
		Where:   preWhere,
		GroupBy: preGroupByPos,
	}

	// Reserve a disjoint half of remaining budget for the native pre-aggregation
	// plan and stream finalized pre-agg rows directly into `acc` via GroupRowSink
	// so res.Rows + acc.groups never double-spend ec.budget.limit.
	remBudget := ec.remainingSpillBudget()
	var nativeBudget int64
	if ec.budget != nil && ec.budget.limit > 0 {
		if remBudget <= 0 {
			return nil, true, fmt.Errorf("%w: query memory limit exceeded (%d > %d bytes)", query.ErrMemoryLimitExceeded, ec.budget.used, ec.budget.limit)
		}
		nativeBudget = remBudget / 2
		if nativeBudget < 1 {
			nativeBudget = 1
		}
	}

	pKeyBuf := make([]query.Value, len(pairs))
	var preRowCount int
	var sinkCalled bool
	consumePreRow := func(vals []query.Value) error {
		preRowCount++
		if preRowCount&1023 == 0 {
			if cErr := ec.ctx.Err(); cErr != nil {
				return cErr
			}
		}
		if len(vals) < len(preSelect) {
			return nil
		}
		allNonNull := true
		for ki := range pairs {
			v := vals[ki]
			if v.IsNullOrMissing() {
				allNonNull = false
				break
			}
			pKeyBuf[ki] = v
		}
		if !allNonNull {
			return nil
		}
		cands := uniqueBuild[joinSpillHashTuple(pKeyBuf, 0)]
		if len(cands) == 0 {
			return nil
		}
		matchedIdx := -1
		for _, bIdx := range cands {
			bRow := buildMem.rows[bIdx]
			eq := true
			for ki, bs := range buildKeySlots {
				if cmp, ok := query.CompareValues(pKeyBuf[ki], bRow[bs], query.NullSemanticsSQL); !ok || cmp != 0 {
					eq = false
					break
				}
			}
			if eq {
				matchedIdx = bIdx
				break
			}
		}
		if matchedIdx < 0 {
			return nil
		}
		bRow := buildMem.rows[matchedIdx]

		// Compute outer GROUP BY key tuple.
		for gi, gsSrc := range grpSources {
			if gsSrc.fromBuild {
				v, bErr := gsSrc.buildCE.eval(bRow)
				if bErr != nil {
					return bErr
				}
				acc.keyBuf[gi] = v
			} else {
				acc.keyBuf[gi] = vals[gsSrc.preIdx]
			}
		}

		// Locate or create outer streamingGroupState.
		var gs *streamingGroupState
		if len(acc.grpKeys) == 0 {
			if len(acc.groups) == 0 {
				var gErr error
				gs, gErr = acc.newGroup(nil)
				if gErr != nil {
					return gErr
				}
				acc.groups = append(acc.groups, gs)
			} else {
				gs = acc.groups[0]
			}
		} else {
			h := query.HashValueTuple(acc.keyBuf)
			for _, cand := range acc.buckets[h] {
				if valueTuplesEqual(cand.keys, acc.keyBuf) {
					gs = cand
					break
				}
			}
			if gs == nil {
				kCopy := joinSpillCloneRow(acc.keyBuf)
				var gErr error
				gs, gErr = acc.newGroup(kCopy)
				if gErr != nil {
					return gErr
				}
				acc.groups = append(acc.groups, gs)
				acc.buckets[h] = append(acc.buckets[h], gs)
			}
		}

		// Merge partial aggregates into gs.accs.
		for ai, ap := range aggPlans {
			switch ap.kind {
			case tinyAggCount:
				v := vals[ap.preSlot1]
				if v.Kind == query.KindInt64 && v.I64 > 0 {
					gs.accs[ai].count += v.I64
				}
			case tinyAggSum:
				v := vals[ap.preSlot1]
				if !v.IsNullOrMissing() {
					if ap.expectIntExact {
						// Native GROUP BY widens overflowing >64-bit integer subtotals
						// to float64, which loses precision vs row-wise sumBig. Decline
						// cleanly back to exact row-wise aggregation if that occurs.
						if v.Kind != query.KindInt64 && v.Kind != query.KindUint64 {
							return errTinyJoinFallback
						}
					} else if v.Kind == query.KindFloat64 && (math.IsNaN(v.F64) || math.IsInf(v.F64, 0)) {
						return errTinyJoinFallback
					}
					gs.accs[ai].add(v)
				}
			case tinyAggAvg:
				sumV := vals[ap.preSlot1]
				cntV := vals[ap.preSlot2]
				if cntV.Kind == query.KindInt64 && cntV.I64 > 0 {
					if ap.expectIntExact {
						if sumV.Kind != query.KindInt64 && sumV.Kind != query.KindUint64 {
							return errTinyJoinFallback
						}
					} else if sumV.IsNullOrMissing() || (sumV.Kind == query.KindFloat64 && (math.IsNaN(sumV.F64) || math.IsInf(sumV.F64, 0))) {
						return errTinyJoinFallback
					}
					gs.accs[ai].add(sumV)
					gs.accs[ai].count += cntV.I64 - 1
				}
			case tinyAggMin, tinyAggMax:
				v := vals[ap.preSlot1]
				if v.IsNullOrMissing() {
					continue
				}
				willReplace := false
				if ap.kind == tinyAggMin {
					if !gs.accs[ai].hasMin {
						willReplace = true
					} else if cmp, ok := query.CompareValues(v, gs.accs[ai].minVal, query.NullSemanticsSQL); ok && cmp < 0 {
						willReplace = true
					}
				} else {
					if !gs.accs[ai].hasMax {
						willReplace = true
					} else if cmp, ok := query.CompareValues(v, gs.accs[ai].maxVal, query.NullSemanticsSQL); ok && cmp > 0 {
						willReplace = true
					}
				}
				if willReplace {
					vOwned := joinSpillCloneValue(v)
					newBytes := estimateValueBytes(vOwned)
					oldBytes := gs.minmaxMem[ai]
					if delta := newBytes - oldBytes; delta > 0 {
						if bErr := acc.ec.budget.addBytes(delta); bErr != nil {
							acc.ec.budget.releaseBytes(delta)
							return bErr
						}
						acc.groupMemBytes += delta
					} else if delta < 0 {
						acc.ec.budget.releaseBytes(-delta)
						acc.groupMemBytes += delta
					}
					gs.minmaxMem[ai] = newBytes
					v = vOwned
				}
				gs.accs[ai].add(v)
			case tinyAggCountDistinctPreKey:
				v := vals[ap.preSlot1]
				if v.IsNullOrMissing() {
					continue
				}
				if gs.distinctSets[ai] == nil {
					gs.distinctSets[ai] = make(map[uint64][]query.Value)
				}
				h := query.HashValue(v)
				dup := false
				for _, prev := range gs.distinctSets[ai][h] {
					if query.ValuesEqualForGroup(prev, v, query.NullSemanticsSQL) {
						dup = true
						break
					}
				}
				if dup {
					continue
				}
				vOwned := joinSpillCloneValue(v)
				inc := estimateValueBytes(vOwned)
				if len(gs.distinctSets[ai][h]) == 0 {
					inc += 32
				}
				if bErr := acc.ec.budget.addBytes(inc); bErr != nil {
					acc.ec.budget.releaseBytes(inc)
					return bErr
				}
				acc.groupMemBytes += inc
				gs.distinctMem[ai] += inc
				gs.distinctSets[ai][h] = append(gs.distinctSets[ai][h], vOwned)
				gs.accs[ai].add(vOwned)
			}
		}
		return nil
	}

	opts := ec.opts
	opts.NullSemantics = query.NullSemanticsSQL
	opts.MaxMemoryBytes = nativeBudget
	opts.MaxResultBytes = 0
	opts.OmitRowID = true
	opts.SkipOrderByDocIDTieBreak = true
	opts.GroupRowSink = func(r query.Row) error {
		sinkCalled = true
		return consumePreRow(r.Values)
	}

	cs, err := compileSelectWithContext(ec.ctx, col, ec.mgr, preStmt, ec.params, opts, DatabaseNameFromContext(ec.ctx))
	if err != nil {
		if errors.Is(err, ErrUnsupportedSQL) || errors.Is(err, query.ErrUnsupportedPlan) {
			return nil, false, nil
		}
		return nil, true, err
	}
	if len(cs.JoinExtracts) > 0 {
		return nil, false, nil
	}

	var nativeReserved int64
	releaseNativeReserve := func() {
		if nativeReserved > 0 {
			ec.budget.releaseBytes(nativeReserved)
			nativeReserved = 0
		}
	}
	if nativeBudget > 0 && ec.budget != nil && ec.budget.limit > 0 {
		if rErr := ec.budget.addBytes(nativeBudget); rErr != nil {
			ec.budget.releaseBytes(nativeBudget)
			return nil, true, rErr
		}
		nativeReserved = nativeBudget
	}
	defer releaseNativeReserve()

	res, err := cs.Plan.Execute(ec.ctx)
	if err != nil {
		releaseNativeReserve()
		if errors.Is(err, errTinyJoinFallback) {
			acc.reset()
			return nil, false, nil
		}
		if !sinkCalled && (errors.Is(err, ErrUnsupportedSQL) || errors.Is(err, query.ErrUnsupportedPlan)) {
			return nil, false, nil
		}
		return nil, true, err
	}
	if !sinkCalled {
		for _, r := range res.Rows {
			if cErr := consumePreRow(r.Values); cErr != nil {
				releaseNativeReserve()
				if errors.Is(cErr, errTinyJoinFallback) {
					acc.reset()
					return nil, false, nil
				}
				return nil, true, cErr
			}
		}
		res.Rows = nil
	}
	releaseNativeReserve()

	if hk := testJoinCTESpillHooks.Load(); hk != nil {
		if hk.onSmallSidePushdown != nil {
			hk.onSmallSidePushdown(physTable, pushedColNames, buildPushedMaxDistinct, false)
		}
		if hk.onTinyJoinNativeGroupBy != nil {
			hk.onTinyJoinNativeGroupBy(physTable, preRowCount)
		}
	}

	releaseUnique()
	outTbl, fErr := acc.finalize()
	return outTbl, true, fErr
}

func (ec *extendedExecCtx) tryExecPhysicalColumnarJoinSelect(stmt *SelectStmt, rnHint *rowNumberTopKHint) (*memTable, bool, error) {
	j := stmt.Join
	if j == nil || j.Lateral || j.TableFunc != nil || j.IsCross || j.IsFull || j.IsRight {
		return nil, false, nil
	}
	if j.Kind != query.JoinInner && j.Kind != query.JoinLeft {
		return nil, false, nil
	}
	if selectHasSubqueryExprs(stmt) || selectHasAdvisoryLocks(stmt) {
		return nil, false, nil
	}
	if ec.opts.MaxScanDocs > 0 {
		return nil, false, nil
	}
	// Static pre-eligibility checks BEFORE evaluating any derived build subquery
	// so unsupported shapes never double-execute subqueries or leak ec.budget.
	if selectHasQualifiedStar(stmt) {
		return nil, false, nil
	}
	for _, item := range stmt.Select {
		if item.Star {
			return nil, false, nil
		}
	}
	if stmtHasUnsupportedStreamingAgg(stmt) {
		return nil, false, nil
	}

	// Determine whether physical columnar table is on left or right.
	fromIsPhys := stmt.From.Subquery == nil && stmt.From.TableFunc == nil && stmt.From.Name != "" && !ec.hasCTE(stmt.From.Name)
	joinIsPhys := j.Subquery == nil && j.TableFunc == nil && j.Table != "" && !ec.hasCTE(j.Table)
	if fromIsPhys == joinIsPhys {
		// Neither or both are physical tables -> leave to standard/spill join paths.
		return nil, false, nil
	}
	physOnLeft := fromIsPhys
	// On LEFT JOIN, only push down into the non-preserved right-hand probe table.
	if physOnLeft && j.Kind == query.JoinLeft {
		return nil, false, nil
	}

	var physTable, physAlias, buildTable, buildAlias string
	var buildSubquery *SelectStmt
	var buildColAliases []string
	if physOnLeft {
		physTable = stmt.From.Name
		physAlias = stmt.From.Alias
		if physAlias == "" {
			physAlias = physTable
		}
		buildTable = j.Table
		buildAlias = j.Alias
		if buildAlias == "" {
			buildAlias = buildTable
		}
		buildSubquery = j.Subquery
		buildColAliases = j.ColumnAliases
	} else {
		physTable = j.Table
		physAlias = j.Alias
		if physAlias == "" {
			physAlias = physTable
		}
		buildTable = stmt.From.Name
		buildAlias = stmt.From.Alias
		if buildAlias == "" {
			buildAlias = buildTable
		}
		buildSubquery = stmt.From.Subquery
		buildColAliases = stmt.From.ColumnAliases
	}

	selIsPart, pErr := selectInvolvesPartitionedParent(ec.mgr, stmt)
	if pErr != nil {
		return nil, false, pErr
	}
	if selIsPart {
		return nil, false, nil
	}

	col, err := ec.mgr.OpenCollection(physTable)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	meta := col.Meta()
	if meta.Options.ColumnStore == nil || !meta.Options.ColumnStore.Enabled || meta.Options.DocumentFormat == collections.DocumentFormatBSON {
		return nil, false, nil
	}
	if selectHasMixedJSONWithLookup(stmt, meta, nil) {
		return nil, false, nil
	}

	colByExact := make(map[string]collections.ColumnStoreColumn, len(meta.Options.ColumnStore.Columns))
	colByLower := make(map[string]collections.ColumnStoreColumn, len(meta.Options.ColumnStore.Columns))
	ambigLower := make(map[string]bool)
	declaredSeen := make(map[string]bool, len(meta.Options.ColumnStore.Columns))
	allDeclaredPhysColNames := make([]string, 0, len(meta.Options.ColumnStore.Columns))
	addDeclaredPhysCol := func(name string) {
		if name == "" || declaredSeen[name] {
			return
		}
		declaredSeen[name] = true
		allDeclaredPhysColNames = append(allDeclaredPhysColNames, name)
	}
	for _, f := range meta.Options.ColumnStore.Columns {
		addDeclaredPhysCol(f.Name)
		if !collections.ColumnarProjectedScanSupportsType(f.ValueType) {
			continue
		}
		if _, needsDecode := rowSchemaArrayReadDecodeTarget(meta.Options.RowSchema, f.Name); needsDecode {
			continue
		}
		colByExact[f.Name] = f
		low := strings.ToLower(f.Name)
		if _, dup := colByLower[low]; dup {
			ambigLower[low] = true
		} else {
			colByLower[low] = f
		}
	}
	if meta.Options.RowSchema != nil {
		for _, f := range meta.Options.RowSchema.Columns {
			addDeclaredPhysCol(f.Name)
		}
	}
	for _, cn := range collectionDeclaredColumnNames(meta) {
		addDeclaredPhysCol(cn)
	}
	// Include synthetic physical columns (_id, _doc) that the standard table
	// loader exposes when requested, so an unqualified _id/_doc on a left
	// physical table triggers fallback instead of silently binding to the right
	// build side.
	addDeclaredPhysCol("_id")
	addDeclaredPhysCol("_doc")
	if len(colByExact) == 0 {
		return nil, false, nil
	}
	lookupPhysCol := func(name string) (collections.ColumnStoreColumn, bool) {
		if f, ok := colByExact[name]; ok {
			return f, true
		}
		low := strings.ToLower(name)
		if ambigLower[low] {
			return collections.ColumnStoreColumn{}, false
		}
		f, ok := colByLower[low]
		return f, ok
	}

	// Build full physical schema (including declared non-projectable columns such
	// as BYTEA[]) so unqualified name resolution preserves exact left-precedence
	// and falls back rather than silently binding to the build side.
	fullPhysSchema := newMemTable(allDeclaredPhysColNames)
	applyCollectionMemTableTypes(fullPhysSchema, meta)
	fullPhysSchema = fullPhysSchema.cloneWithAlias(physAlias, physTable)

	// Evaluate or retrieve build side (CTE or derived subquery).
	var savedBudgetBeforeBuild int64
	if ec.budget != nil {
		savedBudgetBeforeBuild = ec.budget.used
	}
	savedSpillCacheBeforeBuild := ec.totalSpillCacheBytes()
	rollbackBuildBudget := func() {
		if buildSubquery != nil && ec.budget != nil {
			ec.budget.used = savedBudgetBeforeBuild + (ec.totalSpillCacheBytes() - savedSpillCacheBeforeBuild)
		}
	}
	var buildMem *memTable
	var buildSpill *spilledCTERel
	var buildOwned bool
	if buildSubquery != nil {
		// Reject joins with no candidate column=column equality conjuncts BEFORE
		// evaluating buildSubquery, and decline views (which may wrap volatile
		// expressions like nextval()) so speculative evaluation never runs twice.
		if j.OnExpr != nil {
			hasEqCand := false
			for _, conj := range splitJoinConjuncts(j.OnExpr, nil) {
				if be, ok := conj.(*BinaryExpr); ok && be.Op == query.OpEq {
					if _, lok := be.Left.(*IdentExpr); lok {
						if _, rok := be.Right.(*IdentExpr); rok {
							hasEqCand = true
							break
						}
					}
				}
			}
			if !hasEqCand {
				return nil, false, nil
			}
		}
		if selectHasAdvisoryLocks(buildSubquery) || selectHasVolatileExprs(buildSubquery) || selectTreeHasSubqueryExprs(buildSubquery) || ec.selectMayReferenceView(buildSubquery) {
			return nil, false, nil
		}
		// Try streaming spillable native evaluation first for large derived subqueries (e.g., q079 p).
		if ec.canUseJoinCTESpill() {
			// Guess partition key column from JOIN ON before running build subquery.
			hintCol := ""
			var candPairs []joinEquiKeyPair
			if j.OnExpr == nil {
				li, ri := j.equalityKeys()
				if li != nil && ri != nil {
					candPairs = []joinEquiKeyPair{{leftID: li, rightID: ri}}
				}
			} else {
				for _, conj := range splitJoinConjuncts(j.OnExpr, nil) {
					if be, ok := conj.(*BinaryExpr); ok && be.Op == query.OpEq {
						if li, lok := be.Left.(*IdentExpr); lok {
							if ri, rok := be.Right.(*IdentExpr); rok {
								candPairs = append(candPairs, joinEquiKeyPair{leftID: li, rightID: ri})
							}
						}
					}
				}
			}
			for _, cp := range candPairs {
				if joinMatchesIdentPref(cp.rightID, buildAlias, buildTable) {
					hintCol = cp.rightID.Parts[len(cp.rightID.Parts)-1]
					break
				}
				if joinMatchesIdentPref(cp.leftID, buildAlias, buildTable) {
					hintCol = cp.leftID.Parts[len(cp.leftID.Parts)-1]
					break
				}
			}
			t, rel, handled, sErr := ec.tryEvalNativeSpillableQuery(buildSubquery, buildAlias, buildColAliases, false, hintCol, 0)
			if sErr != nil {
				return nil, true, sErr
			}
			if handled {
				if rel != nil {
					buildSpill = rel.withAlias(buildAlias, "")
					buildOwned = true
					defer rel.Close()
				} else {
					buildMem = t.cloneWithAlias(buildAlias, "")
				}
			}
		}
		if buildMem == nil && buildSpill == nil {
			subTbl, sErr := ec.evalSelectWithMode(buildSubquery, nil, false)
			if sErr != nil {
				return nil, true, sErr
			}
			subTbl = normalizeDerivedMemTable(subTbl, buildSubquery)
			if len(buildColAliases) > 0 {
				subTbl, sErr = renameMemTableColumns(subTbl, buildAlias, buildColAliases)
				if sErr != nil {
					return nil, true, sErr
				}
			}
			buildMem = subTbl.cloneWithAlias(buildAlias, "")
		}
	} else if t, ok := ec.ctes[buildTable]; ok {
		buildMem = t.cloneWithAlias(buildAlias, buildTable)
	} else if rel := ec.activeSpilledCTE(buildTable); rel != nil {
		buildSpill = rel.withAlias(buildAlias, buildTable)
	} else {
		return nil, false, nil
	}

	var buildSchema *memTable
	if buildSpill != nil {
		buildSchema = buildSpill.schema
	} else {
		buildSchema = buildMem
	}

	var leftSchemaFull, rightSchemaFull *memTable
	var leftAlias, leftTable, rightAlias, rightTable string
	if physOnLeft {
		leftSchemaFull, rightSchemaFull = fullPhysSchema, buildSchema
		leftAlias, leftTable = physAlias, physTable
		rightAlias, rightTable = buildAlias, buildTable
	} else {
		leftSchemaFull, rightSchemaFull = buildSchema, fullPhysSchema
		leftAlias, leftTable = buildAlias, buildTable
		rightAlias, rightTable = physAlias, physTable
	}

	isLeftPref := func(id *IdentExpr) bool { return joinMatchesIdentPref(id, leftAlias, leftTable) }
	isRightPref := func(id *IdentExpr) bool { return joinMatchesIdentPref(id, rightAlias, rightTable) }
	leftHas := func(id *IdentExpr) bool { _, sub, ok := leftSchemaFull.resolveIdent(id); return ok && sub == "" }
	rightHas := func(id *IdentExpr) bool { _, sub, ok := rightSchemaFull.resolveIdent(id); return ok && sub == "" }

	pairs := extractJoinEquiKeyPairs(j, isLeftPref, isRightPref, leftHas, rightHas)
	if len(pairs) == 0 {
		rollbackBuildBudget()
		return nil, false, nil
	}

	// Collect minimal physical columns referenced anywhere in the query.
	reqSeen := make(map[string]bool)
	var reqCols []string
	var reqUnsigned []bool
	var reqColTypes []collections.ColumnStoreValueType
	collectOk := true
	addPhysCol := func(name string) bool {
		f, ok := lookupPhysCol(name)
		if !ok {
			return false
		}
		if !reqSeen[f.Name] {
			reqSeen[f.Name] = true
			reqCols = append(reqCols, f.Name)
			reqUnsigned = append(reqUnsigned, joinIsUnsignedColType(f.ValueType))
			reqColTypes = append(reqColTypes, f.ValueType)
		}
		return true
	}

	// Ensure all physical equijoin key columns are projected first.
	physKeyColNames := make([]string, len(pairs))
	buildKeySlots := make([]int, len(pairs))
	for i, p := range pairs {
		var pID, bID *IdentExpr
		if physOnLeft {
			pID, bID = p.leftID, p.rightID
		} else {
			pID, bID = p.rightID, p.leftID
		}
		pColName, okFlat := joinFlatColumnName(pID, physAlias, physTable)
		if !okFlat {
			rollbackBuildBudget()
			return nil, false, nil
		}
		f, okCol := lookupPhysCol(pColName)
		if !okCol || !addPhysCol(f.Name) {
			rollbackBuildBudget()
			return nil, false, nil
		}
		physKeyColNames[i] = f.Name
		bSlot, bSub, bOk := buildSchema.resolveIdent(bID)
		if !bOk || bSub != "" {
			rollbackBuildBudget()
			return nil, false, nil
		}
		buildKeySlots[i] = bSlot
	}

	// Collect SELECT aliases so unqualified GROUP BY/ORDER BY alias refs don't abort collection.
	selAliases := make(map[string]bool, len(stmt.Select))
	for _, item := range stmt.Select {
		if item.Star {
			return nil, false, nil
		}
		if item.Alias != "" {
			selAliases[strings.ToLower(item.Alias)] = true
		}
	}

	var walkIdentRefs func(e Expr)
	walkIdentRefs = func(e Expr) {
		if e == nil || !collectOk {
			return
		}
		switch n := e.(type) {
		case *IdentExpr:
			if len(n.Parts) == 0 || len(n.Parts) > 2 {
				collectOk = false
				return
			}
			if len(n.Parts) == 2 {
				if sourceMatchesQualifier(n.Parts[0], physAlias, physTable) {
					if !addPhysCol(n.Parts[1]) {
						collectOk = false
					}
					return
				}
				if sourceMatchesQualifier(n.Parts[0], buildAlias, buildTable) {
					return
				}
				collectOk = false
				return
			}
			// Unqualified identifier: resolve against full declared physical schema
			// vs build schema using standard left-precedence rules BEFORE checking
			// projection support, so a non-projectable left physical column (e.g.
			// BYTEA[]) triggers fallback instead of binding to the build side.
			_, pSub, inPhys := fullPhysSchema.resolveIdent(n)
			_, bSub, inBuild := buildSchema.resolveIdent(n)
			if inPhys && pSub == "" && (physOnLeft || !inBuild || bSub != "") {
				if !addPhysCol(n.Parts[0]) {
					collectOk = false
				}
				return
			}
			if inBuild && bSub == "" {
				return
			}
			if selAliases[strings.ToLower(n.Parts[0])] {
				return
			}
			collectOk = false
		case *LiteralExpr, *ParamExpr:
		case *UnaryExpr:
			walkIdentRefs(n.Child)
		case *BinaryExpr:
			walkIdentRefs(n.Left)
			walkIdentRefs(n.Right)
		case *BetweenExpr:
			walkIdentRefs(n.Child)
			walkIdentRefs(n.Low)
			walkIdentRefs(n.High)
		case *InExpr:
			walkIdentRefs(n.Child)
			for _, it := range n.List {
				walkIdentRefs(it)
			}
		case *LikeExpr:
			walkIdentRefs(n.Child)
			walkIdentRefs(n.Pattern)
		case *CastExpr:
			walkIdentRefs(n.Expr)
		case *CaseExpr:
			walkIdentRefs(n.Operand)
			walkIdentRefs(n.Else)
			for _, w := range n.Whens {
				walkIdentRefs(w.Cond)
				walkIdentRefs(w.Result)
			}
		case *FuncExpr:
			for _, a := range n.Args {
				walkIdentRefs(a)
			}
			for _, ob := range n.OrderBy {
				walkIdentRefs(ob.Expr)
			}
			for _, ob := range n.WithinGroup {
				walkIdentRefs(ob.Expr)
			}
		case *WindowExpr:
			walkIdentRefs(n.Func)
			if n.Over != nil {
				for _, p := range n.Over.PartitionBy {
					walkIdentRefs(p)
				}
				for _, ob := range n.Over.OrderBy {
					walkIdentRefs(ob.Expr)
				}
				if n.Over.Frame != nil {
					walkIdentRefs(n.Over.Frame.Start.Offset)
					walkIdentRefs(n.Over.Frame.End.Offset)
				}
			}
		default:
			collectOk = false
		}
	}
	walkIdentRefs(j.OnExpr)
	walkIdentRefs(stmt.Where)
	walkIdentRefs(stmt.Having)
	for _, item := range stmt.Select {
		walkIdentRefs(item.Expr)
	}
	for _, g := range stmt.GroupBy {
		walkIdentRefs(g)
	}
	for _, ob := range stmt.OrderBy {
		walkIdentRefs(ob.Expr)
	}
	if !collectOk || len(reqCols) == 0 {
		rollbackBuildBudget()
		return nil, false, nil
	}

	// Build tight projected physical schema and combined joined schema.
	physSchema := newMemTable(reqCols)
	applyCollectionMemTableTypes(physSchema, meta)
	physSchema = physSchema.cloneWithAlias(physAlias, physTable)
	physSchema.databaseName = DatabaseNameFromContext(ec.ctx)
	physSchema.catalogCtx = ec.ctx
	physSchema.sessionLookup = SessionParamLookupFromContext(ec.ctx)

	physKeySlots := make([]int, len(physKeyColNames))
	for i, cn := range physKeyColNames {
		slot, ok := physSchema.colIndex[cn]
		if !ok {
			return nil, false, nil
		}
		physKeySlots[i] = slot
	}

	var joinedSchema *memTable
	if physOnLeft {
		joinedSchema = buildJoinedSchemaMemTable(physSchema, physAlias, physTable, buildSchema, buildAlias, buildTable)
	} else {
		joinedSchema = buildJoinedSchemaMemTable(buildSchema, buildAlias, buildTable, physSchema, physAlias, physTable)
	}
	joinedSchema.databaseName = physSchema.databaseName
	joinedSchema.catalogCtx = physSchema.catalogCtx
	joinedSchema.sessionLookup = physSchema.sessionLookup

	// Compile residual ON and post-join WHERE on joinedSchema.
	var onCondCE *compiledMemExpr
	if j.OnExpr != nil {
		onCondCE, err = compileMemExpr(j.OnExpr, joinedSchema, ec.params)
		if err != nil {
			return nil, false, err
		}
	}
	var postWhereCE *compiledMemExpr
	if stmt.Where != nil {
		postWhereCE, err = compileMemExpr(stmt.Where, joinedSchema, ec.params)
		if err != nil {
			return nil, false, err
		}
	}

	// Extract infallible single-table WHERE conjuncts on the physical table
	// (only safe pre-join on INNER JOIN when JOIN ON itself is infallible so
	// discarding rows pre-join cannot mask an error from residual ON).
	var physOnlyWhere Expr
	var physWhereCE *compiledMemExpr
	if j.Kind == query.JoinInner && stmt.Where != nil && (j.OnExpr == nil || exprIsInfallibleNoSideEffects(j.OnExpr)) {
		physColSet := make(map[string]bool, len(reqCols))
		for _, cn := range reqCols {
			physColSet[cn] = true
		}
		var safeConjs []Expr
		conjs := splitAndConjuncts(stmt.Where)
		for i, c := range conjs {
			// Verify c references ONLY physSchema (and not buildSchema) AND is infallible so
			// pushing it before join/residual-ON can never raise spurious errors on unmatched rows.
			if exprIsInfallibleNoSideEffects(c) && exprIsSafeForSingleTablePushdown(c, physTable, physAlias, physColSet) && !exprReferencesOtherSource(c, physAlias, physTable, buildAlias, buildTable, buildSchema) {
				safeConjs = append(safeConjs, c)
			} else {
				// If a later conjunct is fallible, stop pushing to preserve SQL AND short-circuiting.
				allInfallible := true
				for _, rem := range conjs[i:] {
					if !exprIsInfallibleNoSideEffects(rem) {
						allInfallible = false
						break
					}
				}
				if !allInfallible {
					safeConjs = nil
					break
				}
			}
		}
		if len(safeConjs) > 0 {
			physOnlyWhere = safeConjs[0]
			for _, c := range safeConjs[1:] {
				physOnlyWhere = &BinaryExpr{Op: query.OpAnd, Left: physOnlyWhere, Right: c}
			}
			if ce, cErr := compileMemExpr(physOnlyWhere, physSchema, ec.params); cErr == nil {
				physWhereCE = ce
			} else {
				physOnlyWhere = nil
			}
		}
	}

	// Determine whether we can stream directly into post-join GROUP BY accumulator.
	partKeyJoinedSlots := make(map[int]bool, 2)
	if physOnLeft {
		partKeyJoinedSlots[physKeySlots[0]] = true
		partKeyJoinedSlots[len(physSchema.columns)+buildKeySlots[0]] = true
	} else {
		partKeyJoinedSlots[buildKeySlots[0]] = true
		partKeyJoinedSlots[len(buildSchema.columns)+physKeySlots[0]] = true
	}
	acc, hasAgg, err := ec.newStreamingJoinGroupAcc(joinedSchema, stmt, rnHint, partKeyJoinedSlots)
	if err != nil {
		return nil, false, err
	}
	// If query has aggregates/GROUP BY but streamingJoinGroupAcc declined it (e.g. STRING_AGG), fall back.
	queryNeedsAgg := len(stmt.GroupBy) > 0 || stmt.Having != nil
	if !queryNeedsAgg {
		for _, item := range stmt.Select {
			if containsNonWindowAggregate(item.Expr) {
				queryNeedsAgg = true
				break
			}
		}
	}
	if !queryNeedsAgg {
		for _, ob := range stmt.OrderBy {
			if containsNonWindowAggregate(ob.Expr) {
				queryNeedsAgg = true
				break
			}
		}
	}
	if queryNeedsAgg && !hasAgg {
		rollbackBuildBudget()
		return nil, false, nil
	}

	// --- Branch A: Build side is in-memory and eligible for budgeted IN pushdown ---
	var buildPushedKeys []joinPushedKeySet
	var buildPushedMaxDistinct int
	var buildPushedBudgetDeclined bool
	defer func() {
		releaseJoinPushedKeys(ec.budget, buildPushedKeys)
	}()
	if buildMem != nil {
		nonNullBuildRows := 0
		for _, bRow := range buildMem.rows {
			allNonNull := true
			for _, bs := range buildKeySlots {
				if bs >= len(bRow) || bRow[bs].IsNullOrMissing() {
					allNonNull = false
					break
				}
			}
			if allNonNull {
				nonNullBuildRows++
			}
		}

		// Short-circuit immediately on 0 non-null build keys (ZERO scans of hits!).
		if nonNullBuildRows == 0 {
			if hk := testJoinCTESpillHooks.Load(); hk != nil && hk.onSmallSidePushdown != nil {
				hk.onSmallSidePushdown(physTable, physKeyColNames, 0, true)
			}
			return ec.finalizeEmptyPhysicalProbeJoin(stmt, rnHint, joinedSchema, physSchema, buildMem, physOnLeft, j.Kind == query.JoinLeft, postWhereCE, acc, hasAgg)
		}

		var cErr error
		buildPushedKeys, buildPushedMaxDistinct, _, _, buildPushedBudgetDeclined, cErr = ec.collectJoinPushedKeys(
			meta, reqCols, reqColTypes, physKeySlots, buildKeySlots, false,
			func(fn func([]query.Value) error) error {
				for _, bRow := range buildMem.rows {
					if err := fn(bRow); err != nil {
						return err
					}
				}
				return nil
			},
		)
		if cErr != nil {
			if hasAgg {
				acc.reset()
			}
			return nil, true, cErr
		}

		if len(buildPushedKeys) > 0 {
			// CB1B-13 T4 (q100, q073): when the build side is a tiny unique-key
			// relation (<= 4,096 non-null rows) under an INNER JOIN with pure
			// equijoin ON, physical-only WHERE, and decomposable aggregates,
			// push the IN filters straight into a multi-threaded native columnar
			// GROUP BY on the physical table and roll up the tiny pre-aggregated
			// result against buildMem (50x-90x faster than single-threaded row scan).
			if j.Kind == query.JoinInner && hasAgg && rnHint == nil && len(buildPushedKeys) == len(pairs) &&
				nonNullBuildRows > 0 && nonNullBuildRows <= tinyJoinNativeGroupByMaxBuildRows {
				physOrigAlias := stmt.From.Alias
				if !physOnLeft {
					physOrigAlias = j.Alias
				}
				if tbl, handled, gErr := ec.tryExecTinyUniqueJoinNativeGroupBy(
					stmt, col, meta, physTable, physOrigAlias, physAlias, buildTable, buildAlias,
					fullPhysSchema, physSchema, buildSchema, buildMem, colByExact,
					pairs, reqCols, physKeySlots, buildKeySlots, buildPushedKeys, buildPushedMaxDistinct,
					physOnlyWhere, j.OnExpr, acc,
				); gErr != nil || handled {
					releaseJoinPushedKeys(ec.budget, buildPushedKeys)
					buildPushedKeys = nil
					if gErr != nil {
						acc.reset()
					}
					return tbl, handled, gErr
				}
			}
			// Charge build-side hash table + matchedBuild before allocating; if
			// heavy build duplicates exceed budget, fall through to Branch B Grace hash join
			// (reusing buildPushedKeys as the Branch B probe prefilter!).
			hashEstBytes := int64(nonNullBuildRows)*48 + 64
			if !physOnLeft && j.Kind == query.JoinLeft {
				hashEstBytes += int64(len(buildMem.rows))
			}
			hashBudgetOK := true
			var hashCharged int64
			if ec.budget != nil && ec.budget.limit > 0 {
				if err := ec.budget.addBytes(hashEstBytes); err != nil {
					ec.budget.releaseBytes(hashEstBytes)
					if ec.canUseJoinCTESpill() {
						hashBudgetOK = false
						buildPushedBudgetDeclined = true
					} else {
						if hasAgg {
							acc.reset()
						}
						return nil, true, err
					}
				} else {
					hashCharged = hashEstBytes
				}
			}
			if hashBudgetOK {
				defer func() {
					if hashCharged > 0 {
						ec.budget.releaseBytes(hashCharged)
					}
				}()
				// Build in-memory hash table on buildMem keyed by ALL equijoin keys.
				buildBuckets := make(map[uint64][]int, nonNullBuildRows)
				bKeyBuf := make([]query.Value, len(buildKeySlots))
				for bIdx, bRow := range buildMem.rows {
					allNonNull := true
					for ki, bs := range buildKeySlots {
						if bs >= len(bRow) || bRow[bs].IsNullOrMissing() {
							allNonNull = false
							break
						}
						bKeyBuf[ki] = bRow[bs]
					}
					if !allNonNull {
						continue
					}
					h := joinSpillHashTuple(bKeyBuf, 0)
					buildBuckets[h] = append(buildBuckets[h], bIdx)
				}

				zonePreds := buildSimpleColumnZonePredicates(physOnlyWhere, meta, physTable, physAlias, lookupPhysCol, ec.params)
				zonePreds, preFilterCols, preFilterFn, pushedColNames := buildJoinPushedScanPredicates(zonePreds, buildPushedKeys, colByExact)

				if hk := testJoinCTESpillHooks.Load(); hk != nil && hk.onSmallSidePushdown != nil {
					hk.onSmallSidePushdown(physTable, pushedColNames, buildPushedMaxDistinct, false)
				}

				nPhys := len(physSchema.columns)
				nBuild := len(buildSchema.columns)
				combined := make([]query.Value, nPhys+nBuild)
				physRowBuf := make([]query.Value, nPhys)
				pKeyBuf := make([]query.Value, len(physKeySlots))
				var matchedBuild []bool
				if !physOnLeft && j.Kind == query.JoinLeft {
					matchedBuild = make([]bool, len(buildMem.rows))
				}
				var outRows [][]query.Value
				var emittedAny bool

				scanOpts := collections.ColumnarBatchScanOptions{
					Workers:                       1,
					ZonePredicates:                zonePreds,
					PreFilterColumns:              preFilterCols,
					ZeroCopyGranules:              true,
					SkipStringDictMaterialization: true,
					SkipDictBytesMaterialization:  true,
					AcceptDictCodesU32:            true,
					EnforceRLS:                    true,
					PreFilter:                     preFilterFn,
				}

				_, scanErr := col.ScanProjectedColumnsParallel(ec.ctx, reqCols, scanOpts, func(_ int, batch *collections.ProjectedColumnBatch) error {
					emittedAny = true
					for r := 0; r < batch.Rows; r++ {
						if r&1023 == 0 {
							if err := ec.ctx.Err(); err != nil {
								return err
							}
						}
						if batch.Visible != nil && !batch.Visible[r] {
							continue
						}
						// Fast equijoin key filter before decoding payload columns.
						keyOk := true
						for ki, pSlot := range physKeySlots {
							v := joinReadProjectedValue(&batch.Columns[pSlot], r, reqUnsigned[pSlot])
							if v.IsNullOrMissing() {
								keyOk = false
								break
							}
							pKeyBuf[ki] = v
							physRowBuf[pSlot] = v
						}
						if !keyOk {
							continue
						}
						cands := buildBuckets[joinSpillHashTuple(pKeyBuf, 0)]
						if len(cands) == 0 {
							continue
						}
						// Decode remaining projected columns for matching physical row.
						for ci := range reqCols {
							physRowBuf[ci] = joinReadProjectedValue(&batch.Columns[ci], r, reqUnsigned[ci])
						}
						if physWhereCE != nil {
							pass, wErr := physWhereCE.evalBool(physRowBuf)
							if wErr != nil {
								return wErr
							}
							if !pass {
								continue
							}
						}
						for _, bIdx := range cands {
							bRow := buildMem.rows[bIdx]
							eq := true
							for ki, bs := range buildKeySlots {
								if cmp, ok := query.CompareValues(pKeyBuf[ki], bRow[bs], query.NullSemanticsSQL); !ok || cmp != 0 {
									eq = false
									break
								}
							}
							if !eq {
								continue
							}
							if physOnLeft {
								copy(combined[:nPhys], physRowBuf)
								copy(combined[nPhys:], bRow)
							} else {
								copy(combined[:nBuild], bRow)
								copy(combined[nBuild:], physRowBuf)
							}
							if onCondCE != nil {
								okOn, oErr := onCondCE.evalBool(combined)
								if oErr != nil {
									return oErr
								}
								if !okOn {
									continue
								}
							}
							if matchedBuild != nil {
								matchedBuild[bIdx] = true
							}
							if postWhereCE != nil {
								okW, wErr := postWhereCE.evalBool(combined)
								if wErr != nil {
									return wErr
								}
								if !okW {
									continue
								}
							}
							if hasAgg {
								if err := acc.addRow(combined); err != nil {
									return err
								}
							} else {
								rowCopy := joinSpillCloneRow(combined)
								if err := ec.budget.addValues(rowCopy); err != nil {
									return err
								}
								outRows = append(outRows, rowCopy)
							}
						}
					}
					return nil
				})
				releaseJoinPushedKeys(ec.budget, buildPushedKeys)
				buildPushedKeys = nil
				if scanErr != nil {
					if !emittedAny && errors.Is(scanErr, collections.ErrColumnQueryPlanUnsupported) {
						if hasAgg {
							acc.reset()
						}
						if hashCharged > 0 {
							ec.budget.releaseBytes(hashCharged)
							hashCharged = 0
						}
						rollbackBuildBudget()
						return nil, false, nil
					}
					if hasAgg {
						acc.reset()
					}
					return nil, true, scanErr
				}

				// Emit unmatched left build rows for LEFT JOIN (when physical table is on right).
				if matchedBuild != nil {
					for bIdx, matched := range matchedBuild {
						if matched {
							continue
						}
						copy(combined[:nBuild], buildMem.rows[bIdx])
						for ci := nBuild; ci < nBuild+nPhys; ci++ {
							combined[ci] = query.NullValue()
						}
						if postWhereCE != nil {
							okW, wErr := postWhereCE.evalBool(combined)
							if wErr != nil {
								if hasAgg {
									acc.reset()
								}
								return nil, true, wErr
							}
							if !okW {
								continue
							}
						}
						if hasAgg {
							if err := acc.addRow(combined); err != nil {
								acc.reset()
								return nil, true, err
							}
						} else {
							rowCopy := joinSpillCloneRow(combined)
							if err := ec.budget.addValues(rowCopy); err != nil {
								return nil, true, err
							}
							outRows = append(outRows, rowCopy)
						}
					}
				}

				if hasAgg {
					res, fErr := acc.finalize()
					return res, true, fErr
				}
				res, fErr := ec.finalizeNonAggJoinedRows(stmt, rnHint, joinedSchema, outRows)
				return res, true, fErr
			}
		}
	}

	// --- Branch B: Build side is LARGE or SPILLED -> stream physical columnar scan
	// (prefiltered by budgeted build-side keys when they fit in memory!) into a
	// co-partitioned internal/queryspill.Store and run Grace hash join! ---
	if !ec.canUseJoinCTESpill() {
		releaseJoinPushedKeys(ec.budget, buildPushedKeys)
		buildPushedKeys = nil
		rollbackBuildBudget()
		return nil, false, nil
	}
	if len(buildPushedKeys) == 0 && !buildPushedBudgetDeclined && buildSpill == nil && buildMem != nil && len(buildMem.rows) <= smallSideJoinPushdownMaxKeys {
		// Small build side whose key column type wasn't pushdown-eligible: fall back cleanly.
		releaseJoinPushedKeys(ec.budget, buildPushedKeys)
		buildPushedKeys = nil
		rollbackBuildBudget()
		return nil, false, nil
	}

	// Collect budgeted probe prefilter keys from buildSpill (or reuse buildPushedKeys
	// from Branch A if hash build exceeded budget) to prune granules and skip ~99% of
	// non-matching probe rows BEFORE decoding payload columns or writing spill chunks.
	probeFilterKeys := buildPushedKeys
	probeMaxDistinct := buildPushedMaxDistinct
	buildPushedKeys = nil
	defer func() {
		releaseJoinPushedKeys(ec.budget, probeFilterKeys)
	}()
	if len(probeFilterKeys) == 0 && buildSpill != nil {
		if buildSpill.totalRows == 0 && j.Kind == query.JoinInner {
			if hk := testJoinCTESpillHooks.Load(); hk != nil && hk.onSpillProbePrefilter != nil {
				hk.onSpillProbePrefilter(physTable, physKeyColNames, 0, true)
			}
			return ec.finalizeEmptyPhysicalProbeJoin(stmt, rnHint, joinedSchema, physSchema, nil, physOnLeft, false, postWhereCE, acc, hasAgg)
		}
		if buildSpill.totalRows > 0 {
			var emptySpillBuild bool
			var pfErr error
			probeFilterKeys, probeMaxDistinct, _, emptySpillBuild, _, pfErr = ec.collectJoinPushedKeys(
				meta, reqCols, reqColTypes, physKeySlots, buildKeySlots, true,
				func(fn func([]query.Value) error) error {
					var scratch []byte
					for p := 0; p < buildSpill.numParts; p++ {
						if err := ec.ctx.Err(); err != nil {
							return err
						}
						if err := buildSpill.forEachPartitionRow(ec.ctx, p, &scratch, fn); err != nil {
							return err
						}
					}
					return nil
				},
			)
			if pfErr != nil {
				if hasAgg {
					acc.reset()
				}
				return nil, true, pfErr
			}
			if emptySpillBuild && j.Kind == query.JoinInner {
				releaseJoinPushedKeys(ec.budget, probeFilterKeys)
				probeFilterKeys = nil
				if hk := testJoinCTESpillHooks.Load(); hk != nil && hk.onSpillProbePrefilter != nil {
					hk.onSpillProbePrefilter(physTable, physKeyColNames, 0, true)
				}
				return ec.finalizeEmptyPhysicalProbeJoin(stmt, rnHint, joinedSchema, physSchema, nil, physOnLeft, false, postWhereCE, acc, hasAgg)
			}
		}
	}

	remBudget := ec.remainingSpillBudget()
	numParts, maxOpen := chooseJoinSpillLayout(remBudget)
	if buildSpill != nil && buildSpill.partKeySlot == buildKeySlots[0] {
		numParts = buildSpill.numParts
		if maxOpen > numParts {
			maxOpen = numParts
		}
	}

	// Stream physical columnar table into co-partitioned spill store (skipping NULL equijoin keys).
	var physCurMem, physPkMem atomic.Int64
	physStore := newJoinSpillStore(numParts, maxOpen, remBudget, &physCurMem, &physPkMem, "treedb-phys-join-*")
	defer physStore.Close()
	physWriter := newJoinSpillPartitionWriter(physStore, ec.budget, numParts, remBudget)
	defer physWriter.Release()
	physRowBuf := make([]query.Value, len(reqCols))
	var physTotal int64
	var emittedAny bool

	zonePreds := buildSimpleColumnZonePredicates(physOnlyWhere, meta, physTable, physAlias, lookupPhysCol, ec.params)
	var preFilterCols []string
	var preFilterFn func(int, *collections.ProjectedColumnBatch, []bool) (bool, error)
	if len(probeFilterKeys) > 0 {
		var pushedColNames []string
		zonePreds, preFilterCols, preFilterFn, pushedColNames = buildJoinPushedScanPredicates(zonePreds, probeFilterKeys, colByExact)
		if hk := testJoinCTESpillHooks.Load(); hk != nil && hk.onSpillProbePrefilter != nil {
			hk.onSpillProbePrefilter(physTable, pushedColNames, probeMaxDistinct, false)
		}
	}
	scanOpts := collections.ColumnarBatchScanOptions{
		Workers:                       1,
		ZonePredicates:                zonePreds,
		PreFilterColumns:              preFilterCols,
		ZeroCopyGranules:              true,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		AcceptDictCodesU32:            true,
		EnforceRLS:                    true,
		PreFilter:                     preFilterFn,
	}
	_, scanErr := col.ScanProjectedColumnsParallel(ec.ctx, reqCols, scanOpts, func(_ int, batch *collections.ProjectedColumnBatch) error {
		emittedAny = true
		for r := 0; r < batch.Rows; r++ {
			if r&1023 == 0 {
				if err := ec.ctx.Err(); err != nil {
					return err
				}
			}
			if batch.Visible != nil && !batch.Visible[r] {
				continue
			}
			// Skip rows with NULL equijoin keys immediately (never match INNER or right-side LEFT JOIN).
			nullKey := false
			for _, pSlot := range physKeySlots {
				v := joinReadProjectedValue(&batch.Columns[pSlot], r, reqUnsigned[pSlot])
				if v.IsNullOrMissing() {
					nullKey = true
					break
				}
				physRowBuf[pSlot] = v
			}
			if nullKey {
				continue
			}
			if len(probeFilterKeys) > 0 && !joinRowMatchesPushedKeys(probeFilterKeys, physRowBuf) {
				continue
			}
			for ci := range reqCols {
				physRowBuf[ci] = joinReadProjectedValue(&batch.Columns[ci], r, reqUnsigned[ci])
			}
			if physWhereCE != nil {
				pass, wErr := physWhereCE.evalBool(physRowBuf)
				if wErr != nil {
					return wErr
				}
				if !pass {
					continue
				}
			}
			p := joinSpillPartIndex(joinSpillHashValue(physRowBuf[physKeySlots[0]], 0), numParts)
			physTotal++
			if err := physWriter.WriteRow(p, physRowBuf); err != nil {
				return err
			}
		}
		return nil
	})
	// Free probe prefilter maps BEFORE Grace hash join allocates partition hash tables.
	releaseJoinPushedKeys(ec.budget, probeFilterKeys)
	probeFilterKeys = nil
	if scanErr != nil {
		physWriter.Release()
		if !emittedAny && errors.Is(scanErr, collections.ErrColumnQueryPlanUnsupported) {
			if hasAgg {
				acc.reset()
			}
			rollbackBuildBudget()
			return nil, false, nil
		}
		if hasAgg {
			acc.reset()
		}
		return nil, true, scanErr
	}
	if err := physWriter.FlushAll(ec.ctx); err != nil {
		if hasAgg {
			acc.reset()
		}
		return nil, true, err
	}
	if err := physStore.SealForRead(); err != nil {
		if hasAgg {
			acc.reset()
		}
		return nil, true, err
	}
	physSpill := &spilledCTERel{
		schema:      physSchema,
		store:       physStore,
		numParts:    numParts,
		partKeySlot: physKeySlots[0],
		totalRows:   physTotal,
		owned:       true,
	}

	// Ensure build side is co-partitioned on buildKeySlots[0].
	skipBuildNulls := j.Kind == query.JoinInner
	bPart, bOwned, err := ec.ensurePartitionedSource(buildMem, buildSpill, buildSchema, buildKeySlots[0], numParts, skipBuildNulls)
	if err != nil {
		if hasAgg {
			acc.reset()
		}
		return nil, true, err
	}
	if bOwned {
		defer bPart.Close()
	}
	if buildOwned && !bOwned && buildSpill != nil {
		bPart.owned = true
	}

	var leftPart, rightPart *spilledCTERel
	var leftKeySlots, rightKeySlots []int
	if physOnLeft {
		leftPart, rightPart = physSpill, bPart
		leftKeySlots, rightKeySlots = physKeySlots, buildKeySlots
	} else {
		leftPart, rightPart = bPart, physSpill
		leftKeySlots, rightKeySlots = buildKeySlots, physKeySlots
	}

	var outRows [][]query.Value
	emitRow := func(row []query.Value) error {
		if postWhereCE != nil {
			okW, wErr := postWhereCE.evalBool(row)
			if wErr != nil {
				return wErr
			}
			if !okW {
				return nil
			}
		}
		if hasAgg {
			return acc.addRow(row)
		}
		cp := joinSpillCloneRow(row)
		if err := ec.budget.addValues(cp); err != nil {
			return err
		}
		outRows = append(outRows, cp)
		return nil
	}

	if err := ec.execGraceHashJoin2Way(leftPart, rightPart, leftKeySlots, rightKeySlots, j.Kind == query.JoinLeft, onCondCE, emitRow, acc, hasAgg); err != nil {
		if hasAgg {
			acc.reset()
		}
		return nil, true, err
	}
	if hasAgg {
		res, fErr := acc.finalize()
		return res, true, fErr
	}
	res, fErr := ec.finalizeNonAggJoinedRows(stmt, rnHint, joinedSchema, outRows)
	return res, true, fErr
}

func stmtHasUnsupportedStreamingAgg(stmt *SelectStmt) bool {
	if stmt == nil {
		return false
	}
	found := false
	var walk func(e Expr)
	walk = func(e Expr) {
		if e == nil || found {
			return
		}
		switch n := e.(type) {
		case *FuncExpr:
			switch strings.ToUpper(n.Name) {
			case "ARRAY_AGG", "STRING_AGG", "JSONB_AGG", "JSON_AGG", "PERCENTILE_CONT", "PERCENTILE_DISC":
				found = true
				return
			}
			for _, a := range n.Args {
				walk(a)
			}
		case *BinaryExpr:
			walk(n.Left)
			walk(n.Right)
		case *UnaryExpr:
			walk(n.Child)
		case *BetweenExpr:
			walk(n.Child)
			walk(n.Low)
			walk(n.High)
		case *InExpr:
			walk(n.Child)
			for _, it := range n.List {
				walk(it)
			}
		case *LikeExpr:
			walk(n.Child)
			walk(n.Pattern)
		case *CastExpr:
			walk(n.Expr)
		case *CaseExpr:
			walk(n.Operand)
			walk(n.Else)
			for _, w := range n.Whens {
				walk(w.Cond)
				walk(w.Result)
			}
		case *ArrayExpr:
			for _, el := range n.Elements {
				walk(el)
			}
		case *SubscriptExpr:
			walk(n.Target)
			walk(n.Index)
		case *JSONPathExpr:
			walk(n.Target)
		case *WindowExpr:
			if n.Func != nil {
				for _, a := range n.Func.Args {
					walk(a)
				}
			}
			if n.Over != nil {
				for _, p := range n.Over.PartitionBy {
					walk(p)
				}
				for _, ob := range n.Over.OrderBy {
					walk(ob.Expr)
				}
			}
		}
	}
	for _, item := range stmt.Select {
		if !item.Star {
			walk(item.Expr)
		}
	}
	walk(stmt.Having)
	for _, ob := range stmt.OrderBy {
		walk(ob.Expr)
	}
	return found
}

func selectHasVolatileExprs(stmt *SelectStmt) bool {
	if stmt == nil {
		return false
	}
	for _, cte := range stmt.With {
		if selectHasVolatileExprs(cte.Query) {
			return true
		}
	}
	if stmt.From.TableFunc != nil || (stmt.Join != nil && stmt.Join.TableFunc != nil) {
		return true
	}
	if stmt.From.Subquery != nil && selectHasVolatileExprs(stmt.From.Subquery) {
		return true
	}
	if stmt.Join != nil && stmt.Join.Subquery != nil && selectHasVolatileExprs(stmt.Join.Subquery) {
		return true
	}
	for _, ej := range stmt.ExtraJoins {
		if ej.TableFunc != nil {
			return true
		}
		if ej.Subquery != nil && selectHasVolatileExprs(ej.Subquery) {
			return true
		}
	}
	if stmt.recursive != nil && selectHasVolatileExprs(stmt.recursive.term) {
		return true
	}
	if stmt.setOp != nil {
		for _, br := range stmt.setOp.branches {
			if selectHasVolatileExprs(br.rhs) {
				return true
			}
		}
	}
	found := false
	var walk func(e Expr)
	walk = func(e Expr) {
		if e == nil || found {
			return
		}
		switch n := e.(type) {
		case *FuncExpr:
			if isVolatileDecorrelateFuncName(n.Name) {
				found = true
				return
			}
			for _, a := range n.Args {
				walk(a)
			}
			for _, ob := range n.OrderBy {
				walk(ob.Expr)
			}
			for _, ob := range n.WithinGroup {
				walk(ob.Expr)
			}
		case *WindowExpr:
			if n.Func != nil {
				walk(n.Func)
			}
			if n.Over != nil {
				for _, p := range n.Over.PartitionBy {
					walk(p)
				}
				for _, ob := range n.Over.OrderBy {
					walk(ob.Expr)
				}
				if n.Over.Frame != nil {
					walk(n.Over.Frame.Start.Offset)
					walk(n.Over.Frame.End.Offset)
				}
			}
		case *SubqueryExpr:
			if selectHasVolatileExprs(n.Query) {
				found = true
			}
		case *ExistsExpr:
			if selectHasVolatileExprs(n.Query) {
				found = true
			}
		case *InSubqueryExpr:
			walk(n.Child)
			if selectHasVolatileExprs(n.Query) {
				found = true
			}
		case *BinaryExpr:
			walk(n.Left)
			walk(n.Right)
		case *UnaryExpr:
			walk(n.Child)
		case *BetweenExpr:
			walk(n.Child)
			walk(n.Low)
			walk(n.High)
		case *InExpr:
			walk(n.Child)
			for _, it := range n.List {
				walk(it)
			}
		case *LikeExpr:
			walk(n.Child)
			walk(n.Pattern)
		case *CastExpr:
			walk(n.Expr)
		case *arrayToStringCastExpr:
			walk(n.Expr)
		case *CaseExpr:
			walk(n.Operand)
			walk(n.Else)
			for _, w := range n.Whens {
				walk(w.Cond)
				walk(w.Result)
			}
		case *ArrayExpr:
			for _, el := range n.Elements {
				walk(el)
			}
		case *SubscriptExpr:
			walk(n.Target)
			walk(n.Index)
		case *JSONPathExpr:
			walk(n.Target)
		}
	}
	walk(stmt.Where)
	walk(stmt.Having)
	walk(stmt.Limit)
	walk(stmt.Offset)
	if stmt.Join != nil {
		walk(stmt.Join.OnExpr)
	}
	for _, ej := range stmt.ExtraJoins {
		walk(ej.OnExpr)
	}
	for _, item := range stmt.Select {
		if !item.Star {
			walk(item.Expr)
		}
	}
	for _, g := range stmt.GroupBy {
		walk(g)
	}
	for _, ob := range stmt.OrderBy {
		walk(ob.Expr)
	}
	for _, row := range stmt.Values {
		for _, cell := range row {
			walk(cell)
		}
	}
	return found
}

func exprReferencesOtherSource(e Expr, physAlias, physTable, buildAlias, buildTable string, buildSchema *memTable) bool {
	if e == nil {
		return false
	}
	found := false
	var walk func(cur Expr)
	walk = func(cur Expr) {
		if cur == nil || found {
			return
		}
		switch n := cur.(type) {
		case *IdentExpr:
			if len(n.Parts) >= 2 {
				if !sourceMatchesQualifier(n.Parts[0], physAlias, physTable) {
					found = true
				}
			} else if len(n.Parts) == 1 && buildSchema != nil {
				// Any unqualified column that also exists on the build side is
				// ambiguous (or binds to build when build is on the left) — fail closed.
				if _, sub, ok := buildSchema.resolveIdent(n); ok && sub == "" {
					found = true
				}
			}
		case *LiteralExpr, *ParamExpr:
		case *BinaryExpr:
			walk(n.Left)
			walk(n.Right)
		case *UnaryExpr:
			walk(n.Child)
		case *BetweenExpr:
			walk(n.Child)
			walk(n.Low)
			walk(n.High)
		case *InExpr:
			walk(n.Child)
			for _, it := range n.List {
				walk(it)
			}
		case *LikeExpr:
			walk(n.Child)
			walk(n.Pattern)
		case *CastExpr:
			walk(n.Expr)
		case *FuncExpr:
			for _, a := range n.Args {
				walk(a)
			}
		case *CaseExpr:
			walk(n.Operand)
			walk(n.Else)
			for _, w := range n.Whens {
				walk(w.Cond)
				walk(w.Result)
			}
		case *ArrayExpr:
			for _, el := range n.Elements {
				walk(el)
			}
		default:
			found = true
		}
	}
	walk(e)
	return found
}

func (ec *extendedExecCtx) finalizeEmptyPhysicalProbeJoin(
	stmt *SelectStmt,
	rnHint *rowNumberTopKHint,
	joinedSchema, physSchema, buildMem *memTable,
	physOnLeft, isLeftJoin bool,
	postWhereCE *compiledMemExpr,
	acc *streamingJoinGroupAcc,
	hasAgg bool,
) (*memTable, bool, error) {
	var outRows [][]query.Value
	if !physOnLeft && isLeftJoin && buildMem != nil {
		nBuild := len(buildMem.columns)
		nPhys := len(physSchema.columns)
		combined := make([]query.Value, nBuild+nPhys)
		for _, bRow := range buildMem.rows {
			copy(combined[:nBuild], bRow)
			for ci := nBuild; ci < nBuild+nPhys; ci++ {
				combined[ci] = query.NullValue()
			}
			if postWhereCE != nil {
				okW, err := postWhereCE.evalBool(combined)
				if err != nil {
					if hasAgg {
						acc.reset()
					}
					return nil, true, err
				}
				if !okW {
					continue
				}
			}
			if hasAgg {
				if err := acc.addRow(combined); err != nil {
					acc.reset()
					return nil, true, err
				}
			} else {
				cp := joinSpillCloneRow(combined)
				if err := ec.budget.addValues(cp); err != nil {
					return nil, true, err
				}
				outRows = append(outRows, cp)
			}
		}
	}
	if hasAgg {
		res, err := acc.finalize()
		return res, true, err
	}
	res, err := ec.finalizeNonAggJoinedRows(stmt, rnHint, joinedSchema, outRows)
	return res, true, err
}

func rewriteExprToJoinedSlots(e Expr, schema *memTable) Expr {
	return rewriteExprToJoinedSlotsWithPrefix(e, schema, "__cb1b6_s")
}

func rewriteExprToJoinedSlotsWithPrefix(e Expr, schema *memTable, prefix string) Expr {
	if e == nil {
		return nil
	}
	rw := func(child Expr) Expr { return rewriteExprToJoinedSlotsWithPrefix(child, schema, prefix) }
	switch n := e.(type) {
	case *IdentExpr:
		if slot, subParts, ok := schema.resolveIdentParts(n); ok {
			slotName := fmt.Sprintf("%s%d", prefix, slot)
			if len(subParts) == 0 {
				return &IdentExpr{Parts: []string{slotName}}
			}
			return &IdentExpr{Parts: append([]string{slotName}, subParts...)}
		}
		return n
	case *BinaryExpr:
		return &BinaryExpr{
			Op:    n.Op,
			Left:  rw(n.Left),
			Right: rw(n.Right),
		}
	case *UnaryExpr:
		return &UnaryExpr{Op: n.Op, Child: rw(n.Child)}
	case *BetweenExpr:
		return &BetweenExpr{
			Child:   rw(n.Child),
			Low:     rw(n.Low),
			High:    rw(n.High),
			Negated: n.Negated,
		}
	case *InExpr:
		list := make([]Expr, len(n.List))
		for i, it := range n.List {
			list[i] = rw(it)
		}
		return &InExpr{Child: rw(n.Child), List: list, Negated: n.Negated}
	case *LikeExpr:
		return &LikeExpr{
			Child:           rw(n.Child),
			Pattern:         rw(n.Pattern),
			CaseInsensitive: n.CaseInsensitive,
			Negated:         n.Negated,
		}
	case *CastExpr:
		return &CastExpr{Expr: rw(n.Expr), TargetType: n.TargetType}
	case *arrayToStringCastExpr:
		cp := *n
		cp.Expr = rw(n.Expr)
		return &cp
	case *JSONPathExpr:
		return &JSONPathExpr{Target: rw(n.Target), Path: n.Path, AsText: n.AsText}
	case *ArrayExpr:
		elems := make([]Expr, len(n.Elements))
		for i, el := range n.Elements {
			elems[i] = rw(el)
		}
		return &ArrayExpr{Elements: elems}
	case *SubscriptExpr:
		return &SubscriptExpr{
			Target: rw(n.Target),
			Index:  rw(n.Index),
		}
	case *CaseExpr:
		whens := make([]CaseWhen, len(n.Whens))
		for i, w := range n.Whens {
			whens[i] = CaseWhen{
				Cond:   rw(w.Cond),
				Result: rw(w.Result),
			}
		}
		return &CaseExpr{
			Operand: rw(n.Operand),
			Whens:   whens,
			Else:    rw(n.Else),
		}
	case *FuncExpr:
		cp := *n
		if len(n.Args) > 0 {
			cp.Args = make([]Expr, len(n.Args))
			for i, a := range n.Args {
				cp.Args[i] = rw(a)
			}
		}
		if len(n.OrderBy) > 0 {
			cp.OrderBy = make([]OrderByItem, len(n.OrderBy))
			for i, ob := range n.OrderBy {
				ob.Expr = rw(ob.Expr)
				cp.OrderBy[i] = ob
			}
		}
		if len(n.WithinGroup) > 0 {
			cp.WithinGroup = make([]OrderByItem, len(n.WithinGroup))
			for i, ob := range n.WithinGroup {
				ob.Expr = rw(ob.Expr)
				cp.WithinGroup[i] = ob
			}
		}
		return &cp
	case *WindowExpr:
		newFn := *n.Func
		if len(n.Func.Args) > 0 {
			newFn.Args = make([]Expr, len(n.Func.Args))
			for i, a := range n.Func.Args {
				newFn.Args[i] = rw(a)
			}
		}
		newOver := *n.Over
		if len(n.Over.PartitionBy) > 0 {
			newOver.PartitionBy = make([]Expr, len(n.Over.PartitionBy))
			for i, p := range n.Over.PartitionBy {
				newOver.PartitionBy[i] = rw(p)
			}
		}
		if len(n.Over.OrderBy) > 0 {
			newOver.OrderBy = make([]OrderByItem, len(n.Over.OrderBy))
			for i, ob := range n.Over.OrderBy {
				ob.Expr = rw(ob.Expr)
				newOver.OrderBy[i] = ob
			}
		}
		if n.Over.Frame != nil {
			fc := *n.Over.Frame
			if fc.Start.Offset != nil {
				fc.Start.Offset = rw(fc.Start.Offset)
			}
			if fc.End.Offset != nil {
				fc.End.Offset = rw(fc.End.Offset)
			}
			newOver.Frame = &fc
		}
		return &WindowExpr{Func: &newFn, Over: &newOver}
	default:
		return e
	}
}

func (ec *extendedExecCtx) finalizeNonAggJoinedRows(
	stmt *SelectStmt,
	rnHint *rowNumberTopKHint,
	joinedSchema *memTable,
	rows [][]query.Value,
) (*memTable, error) {
	// Give every column of joinedSchema a collision-free slot name distinct from
	// all explicit and default SELECT output names, and rewrite resolved
	// table-qualified/bare identifiers in SELECT and ORDER BY against joinedSchema
	// BEFORE handing off to evalSelectWithModeHint.
	usedOutNames := make(map[string]bool, len(stmt.Select))
	postSel := make([]SelectItem, len(stmt.Select))
	selectAliasSet := make(map[string]bool, len(stmt.Select))
	for i, item := range stmt.Select {
		postSel[i] = item
		if item.Star {
			continue
		}
		if item.Alias != "" {
			selectAliasSet[item.Alias] = true
			usedOutNames[item.Alias] = true
		} else {
			defName := joinedSchema.defaultProjectionName(item.Expr, fmt.Sprintf("col%d", i))
			postSel[i].Alias = defName
			usedOutNames[defName] = true
		}
	}
	slotPrefix := "__cb1b6_s"
	for {
		collides := false
		for i := range joinedSchema.columns {
			if usedOutNames[fmt.Sprintf("%s%d", slotPrefix, i)] {
				collides = true
				break
			}
		}
		if !collides {
			break
		}
		slotPrefix += "_"
	}
	slotCols := make([]string, len(joinedSchema.columns))
	for i := range slotCols {
		slotCols[i] = fmt.Sprintf("%s%d", slotPrefix, i)
	}
	joinedTbl := newMemTable(slotCols)
	joinedTbl.inheritColumnMetadata(joinedSchema)
	joinedTbl.rows = rows

	rewriteSlotIdent := func(e Expr) Expr {
		if slotPrefix == "__cb1b6_s" {
			return rewriteExprToJoinedSlots(e, joinedSchema)
		}
		return rewriteExprToJoinedSlotsWithPrefix(e, joinedSchema, slotPrefix)
	}
	for i, item := range stmt.Select {
		if item.Star {
			continue
		}
		postSel[i].Expr = rewriteSlotIdent(item.Expr)
	}
	postOrd := make([]OrderByItem, len(stmt.OrderBy))
	for i, ob := range stmt.OrderBy {
		postOrd[i] = ob
		if lit, ok := ob.Expr.(*LiteralExpr); ok && lit.Val.Kind == query.KindInt64 {
			continue
		}
		// Match SQL/evalSelectWithModeHint rules: only top-level bare 1-part
		// identifiers bind to SELECT output aliases; compound ORDER BY expressions
		// (e.g. COALESCE(col, 0) or col + 1) resolve against joined input slots.
		if id, ok := ob.Expr.(*IdentExpr); ok && len(id.Parts) == 1 && selectAliasSet[id.Parts[0]] {
			continue
		}
		postOrd[i].Expr = rewriteSlotIdent(ob.Expr)
	}

	synthName := fmt.Sprintf("__cb1b6_join_src_%d", len(ec.ctes))
	prev, existed := ec.ctes[synthName]
	ec.ctes[synthName] = joinedTbl
	defer func() {
		if existed {
			ec.ctes[synthName] = prev
		} else {
			delete(ec.ctes, synthName)
		}
	}()

	postStmt := &SelectStmt{
		Distinct:    stmt.Distinct,
		Select:      postSel,
		From:        TableRef{Name: synthName},
		OrderBy:     postOrd,
		Limit:       stmt.Limit,
		Offset:      stmt.Offset,
		HasExtended: true,
	}
	return ec.evalSelectWithModeHint(postStmt, nil, false, rnHint)
}

// --- Path 3: Co-Partitioned Grace Hash Join over Spilled CTEs (2-Way, Self-Join, N-Way Chain) ---

func (ec *extendedExecCtx) ensurePartitionedSource(
	mem *memTable,
	sp *spilledCTERel,
	schema *memTable,
	partKeySlot int,
	numParts int,
	skipNullKeys bool,
) (*spilledCTERel, bool, error) {
	// Zero-copy reuse if already partitioned on the exact same key and partition count!
	if sp != nil && sp.partKeySlot == partKeySlot && sp.numParts == numParts {
		return sp, false, nil
	}
	remBudget := ec.remainingSpillBudget()
	_, maxOpen := chooseJoinSpillLayout(remBudget)
	if maxOpen > numParts {
		maxOpen = numParts
	}
	var curM, pkM atomic.Int64
	st := newJoinSpillStore(numParts, maxOpen, remBudget, &curM, &pkM, "treedb-join-part-*")
	w := newJoinSpillPartitionWriter(st, ec.budget, numParts, remBudget)
	defer w.Release()
	var total int64

	writeRow := func(row []query.Value) error {
		if total&1023 == 0 {
			if err := ec.ctx.Err(); err != nil {
				return err
			}
		}
		kv := row[partKeySlot]
		if kv.IsNullOrMissing() {
			if skipNullKeys {
				return nil
			}
		}
		p := 0
		if !kv.IsNullOrMissing() {
			p = joinSpillPartIndex(joinSpillHashValue(kv, 0), numParts)
		}
		total++
		return w.WriteRow(p, row)
	}

	if mem != nil {
		for _, row := range mem.rows {
			if err := writeRow(row); err != nil {
				st.Close()
				return nil, false, err
			}
		}
	} else if sp != nil {
		var scratch []byte
		for p := 0; p < sp.numParts; p++ {
			if err := sp.forEachPartitionRow(ec.ctx, p, &scratch, writeRow); err != nil {
				st.Close()
				return nil, false, err
			}
		}
	}
	if err := w.FlushAll(ec.ctx); err != nil {
		st.Close()
		return nil, false, err
	}
	if err := st.SealForRead(); err != nil {
		st.Close()
		return nil, false, err
	}
	return &spilledCTERel{
		schema:      schema,
		store:       st,
		numParts:    numParts,
		partKeySlot: partKeySlot,
		totalRows:   total,
		owned:       true,
	}, true, nil
}

// resolveJoinSpillSource resolves a FROM or JOIN source (CTE, spilled CTE, or
// simple projection/filter subquery over a spilled CTE like q029's
// `(SELECT UserID, dy - 1 AS prev_dy FROM ud) b`).
func (ec *extendedExecCtx) resolveJoinSpillSource(
	tableName, alias string,
	sub *SelectStmt,
	colAliases []string,
) (mem *memTable, sp *spilledCTERel, owned bool, err error) {
	if sub == nil {
		if t, ok := ec.ctes[tableName]; ok {
			return t.cloneWithAlias(alias, tableName), nil, false, nil
		}
		if r := ec.activeSpilledCTE(tableName); r != nil {
			return nil, r.withAlias(alias, tableName), false, nil
		}
		return nil, nil, false, nil
	}
	// Simple derived projection/filter over a spilled CTE (e.g., q029).
	if sub.From.Subquery == nil && sub.From.TableFunc == nil && sub.Join == nil && len(sub.ExtraJoins) == 0 &&
		len(sub.GroupBy) == 0 && sub.Having == nil && len(sub.OrderBy) == 0 && sub.Limit == nil && sub.Offset == nil &&
		!sub.Distinct && sub.setOp == nil && len(sub.With) == 0 && sub.Unnest == nil && sub.Locking == nil &&
		sub.Values == nil && sub.recursive == nil &&
		!selectHasWindowExprs(sub) && !selectHasSubqueryExprs(sub) && !selectHasAdvisoryLocks(sub) && !selectHasVolatileExprs(sub) {
		if srcRel := ec.activeSpilledCTE(sub.From.Name); srcRel != nil {
			for _, item := range sub.Select {
				if item.Star || item.Expr == nil || containsNonWindowAggregate(item.Expr) {
					return nil, nil, false, nil
				}
			}
			aliasedSrc := srcRel.schema.cloneWithAlias(sub.From.Alias, sub.From.Name)
			aliasedSrc.databaseName = DatabaseNameFromContext(ec.ctx)
			aliasedSrc.catalogCtx = ec.ctx
			aliasedSrc.sessionLookup = SessionParamLookupFromContext(ec.ctx)
			for _, item := range sub.Select {
				if exprHasMixedJSON(item.Expr, aliasedSrc.isDecodedJSONIdent) {
					return nil, nil, false, nil
				}
			}
			var whereCE *compiledMemExpr
			if sub.Where != nil {
				whereCE, err = compileMemExpr(sub.Where, aliasedSrc, ec.params)
				if err != nil {
					return nil, nil, false, err
				}
			}
			projCEs := make([]*compiledMemExpr, 0, len(sub.Select))
			outCols := make([]string, 0, len(sub.Select))
			for i, item := range sub.Select {
				if item.Star {
					return nil, nil, false, nil
				}
				ce, cErr := compileMemExpr(item.Expr, aliasedSrc, ec.params)
				if cErr != nil {
					return nil, nil, false, cErr
				}
				projCEs = append(projCEs, ce)
				if item.Alias != "" {
					outCols = append(outCols, item.Alias)
				} else {
					outCols = append(outCols, aliasedSrc.defaultProjectionName(item.Expr, fmt.Sprintf("col%d", i)))
				}
			}
			outSchema := newMemTable(outCols)
			for i, ce := range projCEs {
				copyProjectedExprMetadata(outSchema, aliasedSrc, i, sub.Select[i].Expr, ce)
			}
			outSchema = normalizeDerivedMemTable(outSchema, sub)
			if len(colAliases) > 0 {
				outSchema, err = renameMemTableColumns(outSchema, alias, colAliases)
				if err != nil {
					return nil, nil, false, err
				}
			}
			outSchema = outSchema.cloneWithAlias(alias, "")

			// Detect if output column preserves srcRel.partKeySlot unchanged!
			outPartSlot := -1
			if srcRel.partKeySlot >= 0 {
				for i, ce := range projCEs {
					if ce.slotOnly && ce.slotIdx == srcRel.partKeySlot {
						outPartSlot = i
						break
					}
				}
			}
			remBudget := ec.remainingSpillBudget()
			numParts := srcRel.numParts
			_, maxOpen := chooseJoinSpillLayout(remBudget)
			if maxOpen > numParts {
				maxOpen = numParts
			}
			var curM, pkM atomic.Int64
			st := newJoinSpillStore(numParts, maxOpen, remBudget, &curM, &pkM, "treedb-subq-proj-*")
			w := newJoinSpillPartitionWriter(st, ec.budget, numParts, remBudget)
			defer w.Release()
			var scratch []byte
			var total int64
			for p := 0; p < srcRel.numParts; p++ {
				if err := srcRel.forEachPartitionRow(ec.ctx, p, &scratch, func(row []query.Value) error {
					if whereCE != nil {
						pass, wErr := whereCE.evalBool(row)
						if wErr != nil {
							return wErr
						}
						if !pass {
							return nil
						}
					}
					outRow := make([]query.Value, len(projCEs))
					for i, ce := range projCEs {
						v, eErr := ce.eval(row)
						if eErr != nil {
							return eErr
						}
						outRow[i] = v
					}
					dstP := p
					if outPartSlot >= 0 && !outRow[outPartSlot].IsNullOrMissing() {
						dstP = joinSpillPartIndex(joinSpillHashValue(outRow[outPartSlot], 0), numParts)
					}
					total++
					return w.WriteRow(dstP, outRow)
				}); err != nil {
					st.Close()
					return nil, nil, false, err
				}
			}
			if err := w.FlushAll(ec.ctx); err != nil {
				st.Close()
				return nil, nil, false, err
			}
			if err := st.SealForRead(); err != nil {
				st.Close()
				return nil, nil, false, err
			}
			return nil, &spilledCTERel{
				schema:      outSchema,
				store:       st,
				numParts:    numParts,
				partKeySlot: outPartSlot,
				totalRows:   total,
				owned:       true,
			}, true, nil
		}
	}
	return nil, nil, false, nil
}

func (ec *extendedExecCtx) tryExecSpilledCTEJoinSelect(stmt *SelectStmt, rnHint *rowNumberTopKHint) (*memTable, bool, error) {
	if selectHasSubqueryExprs(stmt) || selectHasAdvisoryLocks(stmt) || selectHasQualifiedStar(stmt) {
		return nil, false, nil
	}
	for _, item := range stmt.Select {
		if item.Star {
			return nil, false, nil
		}
	}
	if ec.opts.MaxScanDocs > 0 {
		return nil, false, nil
	}
	if stmtHasUnsupportedStreamingAgg(stmt) {
		return nil, false, nil
	}
	joins := make([]*JoinClause, 0, 1+len(stmt.ExtraJoins))
	if stmt.Join != nil {
		joins = append(joins, stmt.Join)
	}
	joins = append(joins, stmt.ExtraJoins...)
	if len(joins) == 0 {
		return nil, false, nil
	}
	for _, j := range joins {
		if j.Lateral || j.TableFunc != nil || j.IsCross || j.IsFull || j.IsRight {
			return nil, false, nil
		}
		if j.Kind != query.JoinInner && j.Kind != query.JoinLeft {
			return nil, false, nil
		}
	}

	type resolvedInput struct {
		table   string
		alias   string
		mem     *memTable
		sp      *spilledCTERel
		owned   bool
		schema  *memTable
		partCol int // partition key slot within this input's schema
	}
	inputs := make([]resolvedInput, 1+len(joins))
	var ownedRels []*spilledCTERel
	defer func() {
		for _, r := range ownedRels {
			r.Close()
		}
	}()

	fromAlias := stmt.From.Alias
	if fromAlias == "" {
		fromAlias = stmt.From.Name
	}
	m0, s0, o0, err := ec.resolveJoinSpillSource(stmt.From.Name, fromAlias, stmt.From.Subquery, stmt.From.ColumnAliases)
	if err != nil {
		return nil, true, err
	}
	if m0 == nil && s0 == nil {
		return nil, false, nil
	}
	if o0 {
		ownedRels = append(ownedRels, s0)
	}
	sc0 := m0
	if s0 != nil {
		sc0 = s0.schema
	}
	inputs[0] = resolvedInput{table: stmt.From.Name, alias: fromAlias, mem: m0, sp: s0, owned: o0, schema: sc0, partCol: -1}

	for idx, j := range joins {
		rAlias := j.Alias
		if rAlias == "" {
			rAlias = j.Table
		}
		mi, si, oi, jErr := ec.resolveJoinSpillSource(j.Table, rAlias, j.Subquery, j.ColumnAliases)
		if jErr != nil {
			return nil, true, jErr
		}
		if mi == nil && si == nil {
			return nil, false, nil
		}
		if oi {
			ownedRels = append(ownedRels, si)
		}
		sci := mi
		if si != nil {
			sci = si.schema
		}
		inputs[idx+1] = resolvedInput{table: j.Table, alias: rAlias, mem: mi, sp: si, owned: oi, schema: sci, partCol: -1}
	}

	// Build progressive joined schemas and extract equijoin keys at each step.
	type joinStep struct {
		join          *JoinClause
		leftKeySlots  []int // slots within accumulated left schema
		rightKeySlots []int // slots within inputs[step+1].schema
		onCondCE      *compiledMemExpr
		joinedSchema  *memTable
	}
	steps := make([]joinStep, len(joins))
	accSchema := inputs[0].schema
	for stepIdx, j := range joins {
		rightIn := &inputs[stepIdx+1]
		lAlias, lTable := "", ""
		if stepIdx == 0 {
			lAlias, lTable = inputs[0].alias, inputs[0].table
		}
		isL := func(id *IdentExpr) bool {
			if stepIdx == 0 {
				return joinMatchesIdentPref(id, lAlias, lTable)
			}
			for prev := 0; prev <= stepIdx; prev++ {
				if joinMatchesIdentPref(id, inputs[prev].alias, inputs[prev].table) {
					return true
				}
			}
			return false
		}
		isR := func(id *IdentExpr) bool { return joinMatchesIdentPref(id, rightIn.alias, rightIn.table) }
		lHas := func(id *IdentExpr) bool { _, sub, ok := accSchema.resolveIdent(id); return ok && sub == "" }
		rHas := func(id *IdentExpr) bool { _, sub, ok := rightIn.schema.resolveIdent(id); return ok && sub == "" }

		pairs := extractJoinEquiKeyPairs(j, isL, isR, lHas, rHas)
		if len(pairs) == 0 {
			return nil, false, nil
		}
		lSlots := make([]int, len(pairs))
		rSlots := make([]int, len(pairs))
		for pi, p := range pairs {
			ls, lsub, lok := accSchema.resolveIdent(p.leftID)
			rs, rsub, rok := rightIn.schema.resolveIdent(p.rightID)
			if !lok || lsub != "" || !rok || rsub != "" {
				return nil, false, nil
			}
			lSlots[pi] = ls
			rSlots[pi] = rs
		}
		// Verify co-partition key alignment across multi-way chains.
		if stepIdx == 0 {
			inputs[0].partCol = lSlots[0]
			rightIn.partCol = rSlots[0]
		} else {
			// Require step's primary equijoin key to match an already-aligned partition key slot!
			aligned := false
			offset := 0
			for prev := 0; prev <= stepIdx; prev++ {
				prevPartSlot := offset + inputs[prev].partCol
				for pi := range lSlots {
					if lSlots[pi] == prevPartSlot {
						if pi != 0 {
							lSlots[0], lSlots[pi] = lSlots[pi], lSlots[0]
							rSlots[0], rSlots[pi] = rSlots[pi], rSlots[0]
						}
						rightIn.partCol = rSlots[0]
						aligned = true
						break
					}
				}
				if aligned {
					break
				}
				offset += len(inputs[prev].schema.columns)
			}
			if !aligned {
				return nil, false, nil
			}
		}

		nextSchema := buildJoinedSchemaMemTable(accSchema, lAlias, lTable, rightIn.schema, rightIn.alias, rightIn.table)
		nextSchema.databaseName = DatabaseNameFromContext(ec.ctx)
		nextSchema.catalogCtx = ec.ctx
		nextSchema.sessionLookup = SessionParamLookupFromContext(ec.ctx)
		var onCE *compiledMemExpr
		if j.OnExpr != nil {
			onCE, err = compileMemExpr(j.OnExpr, nextSchema, ec.params)
			if err != nil {
				return nil, false, err
			}
		}
		steps[stepIdx] = joinStep{
			join:          j,
			leftKeySlots:  lSlots,
			rightKeySlots: rSlots,
			onCondCE:      onCE,
			joinedSchema:  nextSchema,
		}
		accSchema = nextSchema
	}

	var postWhereCE *compiledMemExpr
	if stmt.Where != nil {
		postWhereCE, err = compileMemExpr(stmt.Where, accSchema, ec.params)
		if err != nil {
			return nil, false, err
		}
	}

	partKeyJoinedSlots := make(map[int]bool, len(inputs))
	colOff := 0
	for i := range inputs {
		if inputs[i].partCol >= 0 {
			partKeyJoinedSlots[colOff+inputs[i].partCol] = true
		}
		colOff += len(inputs[i].schema.columns)
	}
	acc, hasAgg, err := ec.newStreamingJoinGroupAcc(accSchema, stmt, rnHint, partKeyJoinedSlots)
	if err != nil {
		return nil, false, err
	}
	queryNeedsAgg := len(stmt.GroupBy) > 0 || stmt.Having != nil
	if !queryNeedsAgg {
		for _, item := range stmt.Select {
			if !item.Star && containsNonWindowAggregate(item.Expr) {
				queryNeedsAgg = true
				break
			}
		}
	}
	if !queryNeedsAgg {
		for _, ob := range stmt.OrderBy {
			if containsNonWindowAggregate(ob.Expr) {
				queryNeedsAgg = true
				break
			}
		}
	}
	if queryNeedsAgg && !hasAgg {
		return nil, false, nil
	}

	// Pick numParts preferring an existing co-partitioned spilled CTE to avoid re-spilling!
	remBudget := ec.remainingSpillBudget()
	numParts, _ := chooseJoinSpillLayout(remBudget)
	for i := range inputs {
		if inputs[i].sp != nil && inputs[i].sp.partKeySlot == inputs[i].partCol {
			numParts = inputs[i].sp.numParts
			break
		}
	}

	partRels := make([]*spilledCTERel, len(inputs))
	for i := range inputs {
		skipNulls := true
		if i == 0 {
			// Leftmost input cannot drop NULL keys if ALL joins in the chain are LEFT JOINs
			// (or the first join is a LEFT JOIN).
			if joins[0].Kind == query.JoinLeft {
				skipNulls = false
			}
		}
		pr, newlyOwned, pErr := ec.ensurePartitionedSource(inputs[i].mem, inputs[i].sp, inputs[i].schema, inputs[i].partCol, numParts, skipNulls)
		if pErr != nil {
			if hasAgg {
				acc.reset()
			}
			return nil, true, pErr
		}
		if newlyOwned {
			ownedRels = append(ownedRels, pr)
		}
		partRels[i] = pr
	}

	var outRows [][]query.Value
	emitRow := func(row []query.Value) error {
		if postWhereCE != nil {
			okW, wErr := postWhereCE.evalBool(row)
			if wErr != nil {
				return wErr
			}
			if !okW {
				return nil
			}
		}
		if hasAgg {
			return acc.addRow(row)
		}
		cp := joinSpillCloneRow(row)
		if err := ec.budget.addValues(cp); err != nil {
			return err
		}
		outRows = append(outRows, cp)
		return nil
	}

	if len(steps) == 1 {
		if err := ec.execGraceHashJoin2Way(partRels[0], partRels[1], steps[0].leftKeySlots, steps[0].rightKeySlots, steps[0].join.Kind == query.JoinLeft, steps[0].onCondCE, emitRow, acc, hasAgg); err != nil {
			if hasAgg {
				acc.reset()
			}
			return nil, true, err
		}
	} else {
		// N-way co-partitioned chain (e.g., 3-way CTE chain s LEFT JOIN a LEFT JOIN g).
		if hk := testJoinCTESpillHooks.Load(); hk != nil && hk.onGraceHashJoin != nil {
			hk.onGraceHashJoin(partRels[0].totalRows, partRels[1].totalRows, numParts, hasAgg)
		}
		partBudget := ec.remainingSpillBudget() / 2
		if partBudget < 64<<10 {
			partBudget = 64 << 10
		}
		scratches := make([][]byte, len(partRels))
		for p := 0; p < numParts; p++ {
			if err := ec.ctx.Err(); err != nil {
				if hasAgg {
					acc.reset()
				}
				return nil, true, err
			}
			// Load right-side hash tables for steps 0..len(steps)-1 in partition p
			// under a single cumulative partition memory budget.
			rightTables := make([][][]query.Value, len(steps))
			rightHashes := make([]map[uint64][]int, len(steps))
			skipPart := false
			remPartBudget := partBudget
			var nWayCharged int64
			releaseNWay := func() {
				if nWayCharged > 0 {
					ec.budget.releaseBytes(nWayCharged)
					nWayCharged = 0
				}
			}
			for si, st := range steps {
				if remPartBudget <= 0 {
					releaseNWay()
					if hasAgg {
						acc.reset()
					}
					return nil, true, query.ErrMemoryLimitExceeded
				}
				rRows, rUsed, lErr := partRels[si+1].loadPartitionRows(ec.ctx, p, remPartBudget, &scratches[si+1])
				if lErr != nil {
					releaseNWay()
					if hasAgg {
						acc.reset()
					}
					return nil, true, lErr
				}
				if len(rRows) == 0 && st.join.Kind == query.JoinInner {
					earlierSafe := true
					for ei := 0; ei < si; ei++ {
						if steps[ei].join.OnExpr != nil && !exprIsInfallibleNoSideEffects(steps[ei].join.OnExpr) {
							earlierSafe = false
							break
						}
					}
					if earlierSafe {
						skipPart = true
						break
					}
				}
				htEst := int64(len(rRows))*48 + 64
				stepCharge := rUsed + htEst
				if stepCharge > remPartBudget {
					releaseNWay()
					if hasAgg {
						acc.reset()
					}
					return nil, true, query.ErrMemoryLimitExceeded
				}
				if err := ec.budget.addBytes(stepCharge); err != nil {
					releaseNWay()
					if hasAgg {
						acc.reset()
					}
					return nil, true, err
				}
				nWayCharged += stepCharge
				remPartBudget -= stepCharge
				rightTables[si] = rRows
				ht := make(map[uint64][]int, len(rRows))
				rkBuf := make([]query.Value, len(st.rightKeySlots))
				for rIdx, rr := range rRows {
					allNonNull := true
					for ki, rs := range st.rightKeySlots {
						if rr[rs].IsNullOrMissing() {
							allNonNull = false
							break
						}
						rkBuf[ki] = rr[rs]
					}
					if !allNonNull {
						continue
					}
					h := joinSpillHashTuple(rkBuf, 0)
					ht[h] = append(ht[h], rIdx)
				}
				rightHashes[si] = ht
			}
			if !skipPart {
				// Stream left rows through the chain of hash tables.
				var recurseStep func(stepIdx int, curRow []query.Value) error
				recurseStep = func(stepIdx int, curRow []query.Value) error {
					if stepIdx == len(steps) {
						return emitRow(curRow)
					}
					st := steps[stepIdx]
					rRows := rightTables[stepIdx]
					ht := rightHashes[stepIdx]
					nCur := len(curRow)
					nRight := len(inputs[stepIdx+1].schema.columns)
					lkBuf := make([]query.Value, len(st.leftKeySlots))
					allNonNull := true
					for ki, ls := range st.leftKeySlots {
						if curRow[ls].IsNullOrMissing() {
							allNonNull = false
							break
						}
						lkBuf[ki] = curRow[ls]
					}
					matched := false
					combined := make([]query.Value, nCur+nRight)
					copy(combined[:nCur], curRow)
					if allNonNull {
						for _, rIdx := range ht[joinSpillHashTuple(lkBuf, 0)] {
							rr := rRows[rIdx]
							eq := true
							for ki, rs := range st.rightKeySlots {
								if cmp, ok := query.CompareValues(lkBuf[ki], rr[rs], query.NullSemanticsSQL); !ok || cmp != 0 {
									eq = false
									break
								}
							}
							if !eq {
								continue
							}
							copy(combined[nCur:], rr)
							if st.onCondCE != nil {
								okOn, oErr := st.onCondCE.evalBool(combined)
								if oErr != nil {
									return oErr
								}
								if !okOn {
									continue
								}
							}
							matched = true
							if err := recurseStep(stepIdx+1, combined); err != nil {
								return err
							}
						}
					}
					if !matched && st.join.Kind == query.JoinLeft {
						for ci := nCur; ci < nCur+nRight; ci++ {
							combined[ci] = query.NullValue()
						}
						return recurseStep(stepIdx+1, combined)
					}
					return nil
				}
				if err := partRels[0].forEachPartitionRow(ec.ctx, p, &scratches[0], func(lRow []query.Value) error {
					return recurseStep(0, lRow)
				}); err != nil {
					releaseNWay()
					if hasAgg {
						acc.reset()
					}
					return nil, true, err
				}
			}
			releaseNWay()
			if hasAgg {
				acc.flushPartitionDistinctKeys()
			}
			for _, pr := range partRels {
				if pr.owned {
					pr.store.ReleasePartition(p)
				}
			}
		}
	}

	if hasAgg {
		res, fErr := acc.finalize()
		return res, true, fErr
	}
	res, fErr := ec.finalizeNonAggJoinedRows(stmt, rnHint, accSchema, outRows)
	return res, true, fErr
}

// --- Shape C4: Co-Partitioned Join + Per-Partition ROW_NUMBER Top-K (q014 peaks) ---

func (ec *extendedExecCtx) tryEvalJoinWindowTopKOverSpilledCTE(
	stmt *SelectStmt,
	cteName string,
	colAliases []string,
	rnHint *rowNumberTopKHint,
	partHint string,
) (*memTable, *spilledCTERel, bool, error) {
	j := stmt.Join
	if j == nil || len(stmt.ExtraJoins) > 0 || j.Lateral || j.TableFunc != nil || j.IsCross || j.IsFull || j.IsRight {
		return nil, nil, false, nil
	}
	if j.Kind != query.JoinInner && j.Kind != query.JoinLeft {
		return nil, nil, false, nil
	}
	if len(stmt.With) > 0 || stmt.Unnest != nil || stmt.Locking != nil || stmt.setOp != nil || stmt.recursive != nil || stmt.Values != nil {
		return nil, nil, false, nil
	}
	if len(stmt.GroupBy) > 0 || stmt.Having != nil || len(stmt.OrderBy) > 0 || stmt.Limit != nil || stmt.Offset != nil || stmt.Distinct {
		return nil, nil, false, nil
	}
	if selectHasSubqueryExprs(stmt) || selectHasAdvisoryLocks(stmt) {
		return nil, nil, false, nil
	}

	// Find the single ROW_NUMBER() window expression in SELECT.
	rnIdx := -1
	var winExpr *WindowExpr
	for i, item := range stmt.Select {
		if item.Star || item.Expr == nil || containsNonWindowAggregate(item.Expr) {
			return nil, nil, false, nil
		}
		if we, ok := item.Expr.(*WindowExpr); ok {
			if rnIdx >= 0 || we.Func == nil || !strings.EqualFold(we.Func.Name, "ROW_NUMBER") || we.Over == nil || len(we.Over.PartitionBy) == 0 {
				return nil, nil, false, nil
			}
			for _, pe := range we.Over.PartitionBy {
				if containsNonWindowAggregate(pe) {
					return nil, nil, false, nil
				}
			}
			for _, ob := range we.Over.OrderBy {
				if containsNonWindowAggregate(ob.Expr) {
					return nil, nil, false, nil
				}
			}
			rnIdx = i
			winExpr = we
		} else if exprContainsWindow(item.Expr) {
			return nil, nil, false, nil
		}
	}
	if rnIdx < 0 {
		return nil, nil, false, nil
	}

	fromAlias := stmt.From.Alias
	if fromAlias == "" {
		fromAlias = stmt.From.Name
	}
	rightAlias := j.Alias
	if rightAlias == "" {
		rightAlias = j.Table
	}
	m0, s0, o0, err := ec.resolveJoinSpillSource(stmt.From.Name, fromAlias, stmt.From.Subquery, stmt.From.ColumnAliases)
	if err != nil {
		return nil, nil, true, err
	}
	if o0 {
		defer s0.Close()
	}
	m1, s1, o1, err := ec.resolveJoinSpillSource(j.Table, rightAlias, j.Subquery, j.ColumnAliases)
	if err != nil {
		return nil, nil, true, err
	}
	if o1 {
		defer s1.Close()
	}
	if (m0 == nil && s0 == nil) || (m1 == nil && s1 == nil) {
		return nil, nil, false, nil
	}
	sc0, sc1 := m0, m1
	if s0 != nil {
		sc0 = s0.schema
	}
	if s1 != nil {
		sc1 = s1.schema
	}

	isL := func(id *IdentExpr) bool { return joinMatchesIdentPref(id, fromAlias, stmt.From.Name) }
	isR := func(id *IdentExpr) bool { return joinMatchesIdentPref(id, rightAlias, j.Table) }
	lHas := func(id *IdentExpr) bool { _, sub, ok := sc0.resolveIdent(id); return ok && sub == "" }
	rHas := func(id *IdentExpr) bool { _, sub, ok := sc1.resolveIdent(id); return ok && sub == "" }
	pairs := extractJoinEquiKeyPairs(j, isL, isR, lHas, rHas)
	if len(pairs) == 0 {
		return nil, nil, false, nil
	}
	lSlots := make([]int, len(pairs))
	rSlots := make([]int, len(pairs))
	for pi, p := range pairs {
		ls, lsub, lok := sc0.resolveIdent(p.leftID)
		rs, rsub, rok := sc1.resolveIdent(p.rightID)
		if !lok || lsub != "" || !rok || rsub != "" {
			return nil, nil, false, nil
		}
		lSlots[pi] = ls
		rSlots[pi] = rs
	}

	joinedSchema := buildJoinedSchemaMemTable(sc0, fromAlias, stmt.From.Name, sc1, rightAlias, j.Table)
	joinedSchema.databaseName = DatabaseNameFromContext(ec.ctx)
	joinedSchema.catalogCtx = ec.ctx
	joinedSchema.sessionLookup = SessionParamLookupFromContext(ec.ctx)

	// Verify PARTITION BY includes the primary equijoin key so each hash partition is self-contained.
	// On LEFT JOIN, only the left join key is partition-aligned (unmatched left rows across
	// distinct partitions all emit NULL for right keys, sharing one NULL window partition).
	partCEs := make([]*compiledMemExpr, len(winExpr.Over.PartitionBy))
	aligned := false
	for i, pe := range winExpr.Over.PartitionBy {
		ce, cErr := compileMemExpr(pe, joinedSchema, ec.params)
		if cErr != nil {
			return nil, nil, false, cErr
		}
		partCEs[i] = ce
		if ce.slotOnly && (ce.slotIdx == lSlots[0] || (j.Kind == query.JoinInner && ce.slotIdx == len(sc0.columns)+rSlots[0])) {
			aligned = true
		}
	}
	if !aligned {
		return nil, nil, false, nil
	}

	ordCEs := make([]*compiledMemExpr, len(winExpr.Over.OrderBy))
	for i, ob := range winExpr.Over.OrderBy {
		ce, cErr := compileMemExpr(ob.Expr, joinedSchema, ec.params)
		if cErr != nil {
			return nil, nil, false, cErr
		}
		ordCEs[i] = ce
	}
	var onCE, whereCE *compiledMemExpr
	if j.OnExpr != nil {
		onCE, err = compileMemExpr(j.OnExpr, joinedSchema, ec.params)
		if err != nil {
			return nil, nil, false, err
		}
	}
	if stmt.Where != nil {
		whereCE, err = compileMemExpr(stmt.Where, joinedSchema, ec.params)
		if err != nil {
			return nil, nil, false, err
		}
	}

	projCEs := make([]*compiledMemExpr, len(stmt.Select))
	projMixedJSON := make([]bool, len(stmt.Select))
	outCols := make([]string, len(stmt.Select))
	for i, item := range stmt.Select {
		if item.Alias != "" {
			outCols[i] = item.Alias
		} else {
			outCols[i] = joinedSchema.defaultProjectionName(item.Expr, fmt.Sprintf("col%d", i))
		}
		if i == rnIdx {
			continue
		}
		var (
			ce   *compiledMemExpr
			cErr error
		)
		if exprHasMixedJSON(item.Expr, joinedSchema.isDecodedJSONIdent) {
			projMixedJSON[i] = true
			ce = compileMixedJSONNormalizedExpr(item.Expr, joinedSchema, ec.params)
		} else {
			ce, cErr = compileMemExpr(item.Expr, joinedSchema, ec.params)
		}
		if cErr != nil {
			return nil, nil, false, cErr
		}
		projCEs[i] = ce
	}
	if len(colAliases) > 0 {
		if len(colAliases) != len(outCols) {
			return nil, nil, true, fmt.Errorf("%w: CTE %q declares %d columns, query produces %d", ErrSyntax, cteName, len(colAliases), len(outCols))
		}
		outCols = colAliases
	}
	outSchema := newMemTable(outCols)
	for i, ce := range projCEs {
		if i == rnIdx {
			setMemScalarType(&outSchema.scalarTypes, i, "INT64")
			continue
		}
		copyProjectedExprMetadata(outSchema, joinedSchema, i, stmt.Select[i].Expr, ce)
		if projMixedJSON[i] {
			markAsPGArrayCol(&outSchema.asJSONBCols, i)
		}
	}
	if len(colAliases) == 0 {
		outSchema = normalizeDerivedMemTable(outSchema, stmt)
	}

	remBudget := ec.remainingSpillBudget()
	numParts, maxOpen := chooseJoinSpillLayout(remBudget)
	if s0 != nil && s0.partKeySlot == lSlots[0] {
		numParts = s0.numParts
	} else if s1 != nil && s1.partKeySlot == rSlots[0] {
		numParts = s1.numParts
	}
	if maxOpen > numParts {
		maxOpen = numParts
	}

	lPart, lOwned, err := ec.ensurePartitionedSource(m0, s0, sc0, lSlots[0], numParts, j.Kind == query.JoinInner)
	if err != nil {
		return nil, nil, true, err
	}
	if lOwned {
		defer lPart.Close()
	}
	rPart, rOwned, err := ec.ensurePartitionedSource(m1, s1, sc1, rSlots[0], numParts, true)
	if err != nil {
		return nil, nil, true, err
	}
	if rOwned {
		defer rPart.Close()
	}

	outPartSlot := -1
	if partHint != "" {
		for i, cn := range outSchema.columns {
			if strings.EqualFold(cn, partHint) {
				outPartSlot = i
				break
			}
		}
	}
	spillTrigger := chooseJoinSpillTrigger(remBudget)
	coll := newSpillRowCollector(ec.ctx, outSchema, ec.budget, outPartSlot, numParts, maxOpen, remBudget, spillTrigger, "treedb-cte-topk-*")

	type topKItem struct {
		ordKeys []query.Value
		outRow  []query.Value
		seq     uint64
	}
	type partGroup struct {
		pKey  []query.Value
		items []topKItem
	}
	compareItems := func(a, b topKItem) int {
		for i, ob := range winExpr.Over.OrderBy {
			nullsLast := ob.NullsLast
			if !ob.HasNullsOrder {
				nullsLast = !ob.Desc
			}
			if c := query.CompareForSort(a.ordKeys[i], b.ordKeys[i], query.NullSemanticsSQL, ob.Desc, nullsLast); c != 0 {
				return c
			}
		}
		if a.seq < b.seq {
			return -1
		}
		if a.seq > b.seq {
			return 1
		}
		return 0
	}

	var seq uint64
	for p := 0; p < numParts; p++ {
		if err := ec.ctx.Err(); err != nil {
			coll.closeOnError()
			return nil, nil, true, err
		}
		groups := make(map[uint64][]*partGroup)
		var groupList []*partGroup
		var topKCharged int64
		releaseTopK := func() {
			if topKCharged > 0 {
				ec.budget.releaseBytes(topKCharged)
				topKCharged = 0
			}
		}

		emitPartRow := func(row []query.Value) error {
			if whereCE != nil {
				okW, wErr := whereCE.evalBool(row)
				if wErr != nil {
					return wErr
				}
				if !okW {
					return nil
				}
			}
			pk := make([]query.Value, len(partCEs))
			for i, ce := range partCEs {
				v, eErr := ce.eval(row)
				if eErr != nil {
					return eErr
				}
				pk[i] = v
			}
			okeys := make([]query.Value, len(ordCEs))
			for i, ce := range ordCEs {
				v, eErr := ce.eval(row)
				if eErr != nil {
					return eErr
				}
				okeys[i] = v
			}
			outRow := make([]query.Value, len(projCEs))
			for i, ce := range projCEs {
				if i == rnIdx {
					continue
				}
				v, eErr := ce.eval(row)
				if eErr != nil {
					return eErr
				}
				outRow[i] = joinSpillCloneValue(v)
			}
			seq++
			item := topKItem{ordKeys: okeys, outRow: outRow, seq: seq}

			h := query.HashValueTuple(pk)
			var pg *partGroup
			for _, cand := range groups[h] {
				if valueTuplesEqual(cand.pKey, pk) {
					pg = cand
					break
				}
			}
			if pg == nil {
				pKeyCopy := joinSpillCloneRow(pk)
				inc := estimateRowBytes(pKeyCopy) + 64
				if err := ec.budget.addBytes(inc); err != nil {
					ec.budget.releaseBytes(inc)
					return err
				}
				topKCharged += inc
				pg = &partGroup{pKey: pKeyCopy}
				groups[h] = append(groups[h], pg)
				groupList = append(groupList, pg)
			}
			// Maintain at most maxRN smallest items using a binary max-heap rooted at
			// pg.items[0] (largest retained item) for O(N log K) even on large K.
			if len(pg.items) < rnHint.maxRN {
				inc := estimateRowBytes(item.ordKeys) + estimateRowBytes(item.outRow) + 48
				if err := ec.budget.addBytes(inc); err != nil {
					ec.budget.releaseBytes(inc)
					return err
				}
				topKCharged += inc
				pg.items = append(pg.items, item)
				idx := len(pg.items) - 1
				for idx > 0 {
					parent := (idx - 1) >> 1
					if compareItems(pg.items[idx], pg.items[parent]) <= 0 {
						break
					}
					pg.items[idx], pg.items[parent] = pg.items[parent], pg.items[idx]
					idx = parent
				}
			} else if compareItems(item, pg.items[0]) < 0 {
				oldItem := pg.items[0]
				oldBytes := estimateRowBytes(oldItem.ordKeys) + estimateRowBytes(oldItem.outRow)
				newBytes := estimateRowBytes(item.ordKeys) + estimateRowBytes(item.outRow)
				if delta := newBytes - oldBytes; delta > 0 {
					if err := ec.budget.addBytes(delta); err != nil {
						ec.budget.releaseBytes(delta)
						return err
					}
					topKCharged += delta
				} else if delta < 0 {
					ec.budget.releaseBytes(-delta)
					topKCharged += delta
				}
				pg.items[0] = item
				idx := 0
				n := len(pg.items)
				for {
					left := (idx << 1) + 1
					if left >= n {
						break
					}
					largest := left
					if right := left + 1; right < n && compareItems(pg.items[right], pg.items[left]) > 0 {
						largest = right
					}
					if compareItems(pg.items[largest], pg.items[idx]) <= 0 {
						break
					}
					pg.items[idx], pg.items[largest] = pg.items[largest], pg.items[idx]
					idx = largest
				}
			}
			return nil
		}

		if err := ec.execGraceHashJoinPartition(lPart, rPart, p, 0, lSlots, rSlots, j.Kind == query.JoinLeft, onCE, emitPartRow); err != nil {
			releaseTopK()
			coll.closeOnError()
			return nil, nil, true, err
		}
		for _, pg := range groupList {
			slices.SortFunc(pg.items, compareItems)
			for rankIdx, it := range pg.items {
				it.outRow[rnIdx] = query.Int64Value(int64(rankIdx + 1))
				if err := coll.addRow(it.outRow); err != nil {
					releaseTopK()
					coll.closeOnError()
					return nil, nil, true, err
				}
			}
		}
		releaseTopK()
		if lOwned {
			lPart.store.ReleasePartition(p)
		}
		if rOwned {
			rPart.store.ReleasePartition(p)
		}
	}

	tbl, rel, err := coll.finish(ec.budget)
	if err != nil {
		return nil, nil, true, err
	}
	return tbl, rel, true, nil
}

// --- Core 2-Way Partitioned Grace Hash Join (with Recursive Sub-Partitioning & Skew Fallback) ---

func (ec *extendedExecCtx) execGraceHashJoin2Way(
	leftPart, rightPart *spilledCTERel,
	leftKeySlots, rightKeySlots []int,
	isLeftJoin bool,
	onCondCE *compiledMemExpr,
	emit func(row []query.Value) error,
	acc *streamingJoinGroupAcc,
	hasAgg bool,
) error {
	numParts := leftPart.numParts
	if hk := testJoinCTESpillHooks.Load(); hk != nil && hk.onGraceHashJoin != nil {
		hk.onGraceHashJoin(leftPart.totalRows, rightPart.totalRows, numParts, hasAgg)
	}
	sameStore := leftPart.store == rightPart.store
	for p := 0; p < numParts; p++ {
		if err := ec.ctx.Err(); err != nil {
			return err
		}
		if err := ec.execGraceHashJoinPartition(leftPart, rightPart, p, 0, leftKeySlots, rightKeySlots, isLeftJoin, onCondCE, emit); err != nil {
			return err
		}
		if hasAgg && acc != nil {
			acc.flushPartitionDistinctKeys()
		}
		if leftPart.owned {
			leftPart.store.ReleasePartition(p)
		}
		if rightPart.owned && !sameStore {
			rightPart.store.ReleasePartition(p)
		}
	}
	return nil
}

func (ec *extendedExecCtx) execGraceHashJoinPartition(
	leftPart, rightPart *spilledCTERel,
	partIdx int,
	depth int,
	leftKeySlots, rightKeySlots []int,
	isLeftJoin bool,
	onCondCE *compiledMemExpr,
	emit func(row []query.Value) error,
) error {
	lSpilled := leftPart.store != nil && leftPart.store.HasSpilled(partIdx)
	rSpilled := rightPart.store != nil && rightPart.store.HasSpilled(partIdx)
	if !lSpilled {
		return nil
	}
	nLeft := len(leftPart.schema.columns)
	nRight := len(rightPart.schema.columns)

	// Fast path: empty right partition.
	if !rSpilled {
		if !isLeftJoin {
			return nil
		}
		var lScratch []byte
		combined := make([]query.Value, nLeft+nRight)
		for ci := nLeft; ci < nLeft+nRight; ci++ {
			combined[ci] = query.NullValue()
		}
		return leftPart.forEachPartitionRow(ec.ctx, partIdx, &lScratch, func(lRow []query.Value) error {
			copy(combined[:nLeft], lRow)
			return emit(combined)
		})
	}

	remBudget := ec.remainingSpillBudget()
	partMemBudget := remBudget / 2
	if partMemBudget < 64<<10 {
		if remBudget > 0 && remBudget < 64<<10 {
			partMemBudget = remBudget
		} else {
			partMemBudget = 64 << 10
		}
	}
	lDisk := leftPart.store.PartitionDiskBytes(partIdx)
	rDisk := rightPart.store.PartitionDiskBytes(partIdx)
	if lDisk == 0 || (!isLeftJoin && rDisk == 0) {
		return nil
	}
	// Account for Go []query.Value expansion (~3x serialized disk bytes).
	estLeftMem := lDisk * 3
	estRightMem := rDisk * 3

	// Self-join fast path when both inputs share the exact same spilled store & partition (e.g., q025).
	if leftPart.store == rightPart.store && estLeftMem <= partMemBudget {
		var scratch []byte
		rows, rowsBytes, err := leftPart.loadPartitionRows(ec.ctx, partIdx, partMemBudget, &scratch)
		if err == nil {
			htBytes := int64(len(rows))*40 + 64
			charge := rowsBytes + htBytes
			if bErr := ec.budget.addBytes(charge); bErr == nil {
				defer ec.budget.releaseBytes(charge)
				return ec.execInMemoryPartitionJoin(rows, rows, nRight, leftKeySlots, rightKeySlots, isLeftJoin, onCondCE, emit)
			} else {
				ec.budget.releaseBytes(charge)
				if !errors.Is(bErr, query.ErrMemoryLimitExceeded) {
					return bErr
				}
			}
		} else if !errors.Is(err, query.ErrMemoryLimitExceeded) {
			return err
		}
	}

	// Case 1: Right partition fits in memory -> build hash table on right, stream left partition!
	if estRightMem <= partMemBudget {
		var rScratch []byte
		rRows, rBytes, err := rightPart.loadPartitionRows(ec.ctx, partIdx, partMemBudget, &rScratch)
		if err == nil {
			htBytes := int64(len(rRows))*40 + 64
			charge := rBytes + htBytes
			if bErr := ec.budget.addBytes(charge); bErr == nil {
				defer ec.budget.releaseBytes(charge)
				return ec.execStreamLeftAgainstBuildRight(leftPart, partIdx, rRows, nRight, leftKeySlots, rightKeySlots, isLeftJoin, onCondCE, emit)
			} else {
				ec.budget.releaseBytes(charge)
				if !errors.Is(bErr, query.ErrMemoryLimitExceeded) {
					return bErr
				}
			}
		} else if !errors.Is(err, query.ErrMemoryLimitExceeded) {
			return err
		}
	}

	// Case 2: Left partition fits in memory -> build hash table on left (tracking matchedLeft for LEFT JOIN), stream right!
	if estLeftMem <= partMemBudget {
		var lScratch []byte
		lRows, lBytes, err := leftPart.loadPartitionRows(ec.ctx, partIdx, partMemBudget, &lScratch)
		if err == nil {
			htBytes := int64(len(lRows))*40 + 64
			if isLeftJoin {
				htBytes += int64(len(lRows))
			}
			charge := lBytes + htBytes
			if bErr := ec.budget.addBytes(charge); bErr == nil {
				defer ec.budget.releaseBytes(charge)
				return ec.execStreamRightAgainstBuildLeft(lRows, rightPart, partIdx, leftKeySlots, rightKeySlots, isLeftJoin, onCondCE, emit)
			} else {
				ec.budget.releaseBytes(charge)
				if !errors.Is(bErr, query.ErrMemoryLimitExceeded) {
					return bErr
				}
			}
		} else if !errors.Is(err, query.ErrMemoryLimitExceeded) {
			return err
		}
	}

	// Case 3: Both sides exceed partMemBudget -> recursively sub-partition with salted hash seed!
	if depth < joinCTESpillMaxDepth {
		subParts := 8
		subMaxOpen := 8
		subMem := remBudget / 2
		var lCur, lPk, rCur, rPk atomic.Int64
		subLeftStore := newJoinSpillStore(subParts, subMaxOpen, subMem, &lCur, &lPk, "treedb-subpart-l-*")
		defer subLeftStore.Close()
		subRightStore := newJoinSpillStore(subParts, subMaxOpen, subMem, &rCur, &rPk, "treedb-subpart-r-*")
		defer subRightStore.Close()

		seed := uint64(depth + 1)
		repart := func(src *spilledCTERel, keySlots []int, dst *queryspill.Store, keepNulls bool) error {
			w := newJoinSpillPartitionWriter(dst, ec.budget, subParts, subMem)
			defer w.Release()
			kBuf := make([]query.Value, len(keySlots))
			var sc []byte
			if err := src.forEachPartitionRow(ec.ctx, partIdx, &sc, func(row []query.Value) error {
				allNonNull := true
				for ki, ks := range keySlots {
					if row[ks].IsNullOrMissing() {
						allNonNull = false
						break
					}
					kBuf[ki] = row[ks]
				}
				if !allNonNull && !keepNulls {
					return nil
				}
				spIdx := 0
				if allNonNull {
					spIdx = joinSpillPartIndex(joinSpillHashTuple(kBuf, seed), subParts)
				}
				return w.WriteRow(spIdx, row)
			}); err != nil {
				return err
			}
			if err := w.FlushAll(ec.ctx); err != nil {
				return err
			}
			return dst.SealForRead()
		}
		if err := repart(leftPart, leftKeySlots, subLeftStore, isLeftJoin); err != nil {
			return err
		}
		if err := repart(rightPart, rightKeySlots, subRightStore, false); err != nil {
			return err
		}
		subLeftRel := &spilledCTERel{schema: leftPart.schema, store: subLeftStore, numParts: subParts, partKeySlot: -1, owned: true}
		subRightRel := &spilledCTERel{schema: rightPart.schema, store: subRightStore, numParts: subParts, partKeySlot: -1, owned: true}
		for spIdx := 0; spIdx < subParts; spIdx++ {
			nextDepth := depth + 1
			// Detect non-splittable single-key heavy-hitter skew: if one sub-partition
			// retained >= 90% of both sides, skip redundant salted disk re-hashing
			// passes and go straight to bounded block-hash join.
			if lDisk > 0 && rDisk > 0 &&
				subLeftStore.PartitionDiskBytes(spIdx)*10 >= lDisk*9 &&
				subRightStore.PartitionDiskBytes(spIdx)*10 >= rDisk*9 {
				nextDepth = joinCTESpillMaxDepth
			}
			if err := ec.execGraceHashJoinPartition(subLeftRel, subRightRel, spIdx, nextDepth, leftKeySlots, rightKeySlots, isLeftJoin, onCondCE, emit); err != nil {
				return err
			}
			subLeftStore.ReleasePartition(spIdx)
			subRightStore.ReleasePartition(spIdx)
		}
		return nil
	}

	// Case 4 (Heavy-Hitter Key Skew at max depth): chunked block-nested-loop join
	// using bounded blocks of left rows so memory stays strictly bounded AND
	// LEFT JOIN unmatched emission remains 100% exact per left block!
	return ec.execChunkedBlockHashJoin(leftPart, rightPart, partIdx, partMemBudget, leftKeySlots, rightKeySlots, isLeftJoin, onCondCE, emit)
}

func (ec *extendedExecCtx) execInMemoryPartitionJoin(
	lRows, rRows [][]query.Value,
	nRight int,
	leftKeySlots, rightKeySlots []int,
	isLeftJoin bool,
	onCondCE *compiledMemExpr,
	emit func(row []query.Value) error,
) error {
	if len(lRows) == 0 {
		return nil
	}
	nLeft := len(lRows[0])
	ht := make(map[uint64][]int, len(rRows))
	rkBuf := make([]query.Value, len(rightKeySlots))
	for rIdx, rr := range rRows {
		allNonNull := true
		for ki, rs := range rightKeySlots {
			if rr[rs].IsNullOrMissing() {
				allNonNull = false
				break
			}
			rkBuf[ki] = rr[rs]
		}
		if !allNonNull {
			continue
		}
		h := joinSpillHashTuple(rkBuf, 0)
		ht[h] = append(ht[h], rIdx)
	}
	combined := make([]query.Value, nLeft+nRight)
	lkBuf := make([]query.Value, len(leftKeySlots))
	for li, lr := range lRows {
		if li&1023 == 0 {
			if err := ec.ctx.Err(); err != nil {
				return err
			}
		}
		copy(combined[:nLeft], lr)
		allNonNull := true
		for ki, ls := range leftKeySlots {
			if lr[ls].IsNullOrMissing() {
				allNonNull = false
				break
			}
			lkBuf[ki] = lr[ls]
		}
		matched := false
		if allNonNull {
			for _, rIdx := range ht[joinSpillHashTuple(lkBuf, 0)] {
				rr := rRows[rIdx]
				eq := true
				for ki, rs := range rightKeySlots {
					if cmp, ok := query.CompareValues(lkBuf[ki], rr[rs], query.NullSemanticsSQL); !ok || cmp != 0 {
						eq = false
						break
					}
				}
				if !eq {
					continue
				}
				copy(combined[nLeft:], rr)
				if onCondCE != nil {
					okOn, err := onCondCE.evalBool(combined)
					if err != nil {
						return err
					}
					if !okOn {
						continue
					}
				}
				matched = true
				if err := emit(combined); err != nil {
					return err
				}
			}
		}
		if !matched && isLeftJoin {
			for ci := nLeft; ci < nLeft+nRight; ci++ {
				combined[ci] = query.NullValue()
			}
			if err := emit(combined); err != nil {
				return err
			}
		}
	}
	return nil
}

func (ec *extendedExecCtx) execStreamLeftAgainstBuildRight(
	leftPart *spilledCTERel,
	partIdx int,
	rRows [][]query.Value,
	nRight int,
	leftKeySlots, rightKeySlots []int,
	isLeftJoin bool,
	onCondCE *compiledMemExpr,
	emit func(row []query.Value) error,
) error {
	nLeft := len(leftPart.schema.columns)
	ht := make(map[uint64][]int, len(rRows))
	rkBuf := make([]query.Value, len(rightKeySlots))
	for rIdx, rr := range rRows {
		allNonNull := true
		for ki, rs := range rightKeySlots {
			if rr[rs].IsNullOrMissing() {
				allNonNull = false
				break
			}
			rkBuf[ki] = rr[rs]
		}
		if !allNonNull {
			continue
		}
		h := joinSpillHashTuple(rkBuf, 0)
		ht[h] = append(ht[h], rIdx)
	}

	combined := make([]query.Value, nLeft+nRight)
	lkBuf := make([]query.Value, len(leftKeySlots))
	var lScratch []byte
	return leftPart.forEachPartitionRow(ec.ctx, partIdx, &lScratch, func(lr []query.Value) error {
		copy(combined[:nLeft], lr)
		allNonNull := true
		for ki, ls := range leftKeySlots {
			if lr[ls].IsNullOrMissing() {
				allNonNull = false
				break
			}
			lkBuf[ki] = lr[ls]
		}
		matched := false
		if allNonNull {
			for _, rIdx := range ht[joinSpillHashTuple(lkBuf, 0)] {
				rr := rRows[rIdx]
				eq := true
				for ki, rs := range rightKeySlots {
					if cmp, ok := query.CompareValues(lkBuf[ki], rr[rs], query.NullSemanticsSQL); !ok || cmp != 0 {
						eq = false
						break
					}
				}
				if !eq {
					continue
				}
				copy(combined[nLeft:], rr)
				if onCondCE != nil {
					okOn, err := onCondCE.evalBool(combined)
					if err != nil {
						return err
					}
					if !okOn {
						continue
					}
				}
				matched = true
				if err := emit(combined); err != nil {
					return err
				}
			}
		}
		if !matched && isLeftJoin {
			for ci := nLeft; ci < nLeft+nRight; ci++ {
				combined[ci] = query.NullValue()
			}
			if err := emit(combined); err != nil {
				return err
			}
		}
		return nil
	})
}

func (ec *extendedExecCtx) execStreamRightAgainstBuildLeft(
	lRows [][]query.Value,
	rightPart *spilledCTERel,
	partIdx int,
	leftKeySlots, rightKeySlots []int,
	isLeftJoin bool,
	onCondCE *compiledMemExpr,
	emit func(row []query.Value) error,
) error {
	if len(lRows) == 0 {
		return nil
	}
	nLeft := len(lRows[0])
	nRight := len(rightPart.schema.columns)
	ht := make(map[uint64][]int, len(lRows))
	lkBuf := make([]query.Value, len(leftKeySlots))
	for lIdx, lr := range lRows {
		allNonNull := true
		for ki, ls := range leftKeySlots {
			if lr[ls].IsNullOrMissing() {
				allNonNull = false
				break
			}
			lkBuf[ki] = lr[ls]
		}
		if !allNonNull {
			continue
		}
		h := joinSpillHashTuple(lkBuf, 0)
		ht[h] = append(ht[h], lIdx)
	}

	var matchedLeft []bool
	if isLeftJoin {
		matchedLeft = make([]bool, len(lRows))
	}
	combined := make([]query.Value, nLeft+nRight)
	rkBuf := make([]query.Value, len(rightKeySlots))
	var rScratch []byte
	if err := rightPart.forEachPartitionRow(ec.ctx, partIdx, &rScratch, func(rr []query.Value) error {
		allNonNull := true
		for ki, rs := range rightKeySlots {
			if rr[rs].IsNullOrMissing() {
				allNonNull = false
				break
			}
			rkBuf[ki] = rr[rs]
		}
		if !allNonNull {
			return nil
		}
		cands := ht[joinSpillHashTuple(rkBuf, 0)]
		if len(cands) == 0 {
			return nil
		}
		copy(combined[nLeft:], rr)
		for _, lIdx := range cands {
			lr := lRows[lIdx]
			eq := true
			for ki, ls := range leftKeySlots {
				if cmp, ok := query.CompareValues(lr[ls], rkBuf[ki], query.NullSemanticsSQL); !ok || cmp != 0 {
					eq = false
					break
				}
			}
			if !eq {
				continue
			}
			copy(combined[:nLeft], lr)
			if onCondCE != nil {
				okOn, err := onCondCE.evalBool(combined)
				if err != nil {
					return err
				}
				if !okOn {
					continue
				}
			}
			if matchedLeft != nil {
				matchedLeft[lIdx] = true
			}
			if err := emit(combined); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if matchedLeft != nil {
		for ci := nLeft; ci < nLeft+nRight; ci++ {
			combined[ci] = query.NullValue()
		}
		for lIdx, matched := range matchedLeft {
			if matched {
				continue
			}
			copy(combined[:nLeft], lRows[lIdx])
			if err := emit(combined); err != nil {
				return err
			}
		}
	}
	return nil
}

func (ec *extendedExecCtx) execChunkedBlockHashJoin(
	leftPart, rightPart *spilledCTERel,
	partIdx int,
	blockBudget int64,
	leftKeySlots, rightKeySlots []int,
	isLeftJoin bool,
	onCondCE *compiledMemExpr,
	emit func(row []query.Value) error,
) error {
	remBudget := ec.remainingSpillBudget()
	if blockBudget <= 0 || (remBudget > 0 && blockBudget > remBudget) {
		blockBudget = remBudget
	}
	if blockBudget <= 0 {
		return query.ErrMemoryLimitExceeded
	}
	var (
		block        [][]query.Value
		blockCharged int64
		lScratch     []byte
	)
	releaseBlock := func() {
		if blockCharged > 0 {
			ec.budget.releaseBytes(blockCharged)
			blockCharged = 0
		}
		clear(block)
		block = block[:0]
	}
	defer releaseBlock()

	perRowOverhead := int64(40)
	if isLeftJoin {
		perRowOverhead++
	}
	flushBlock := func() error {
		if len(block) == 0 {
			return nil
		}
		err := ec.execStreamRightAgainstBuildLeft(block, rightPart, partIdx, leftKeySlots, rightKeySlots, isLeftJoin, onCondCE, emit)
		releaseBlock()
		return err
	}
	if err := leftPart.forEachPartitionRow(ec.ctx, partIdx, &lScratch, func(lr []query.Value) error {
		rowCost := estimateRowBytes(lr) + perRowOverhead
		baseCost := int64(0)
		if len(block) == 0 {
			baseCost = 64
		}
		if len(block) > 0 && blockCharged+rowCost > blockBudget {
			if err := flushBlock(); err != nil {
				return err
			}
			baseCost = 64
		}
		if blockCharged+rowCost+baseCost > blockBudget {
			return query.ErrMemoryLimitExceeded
		}
		charge := rowCost + baseCost
		if err := ec.budget.addBytes(charge); err != nil {
			ec.budget.releaseBytes(charge)
			if len(block) > 0 && errors.Is(err, query.ErrMemoryLimitExceeded) {
				if fErr := flushBlock(); fErr != nil {
					return fErr
				}
				charge = rowCost + 64
				if charge > blockBudget {
					return query.ErrMemoryLimitExceeded
				}
				if err2 := ec.budget.addBytes(charge); err2 != nil {
					ec.budget.releaseBytes(charge)
					return err2
				}
			} else {
				return err
			}
		}
		blockCharged += charge
		block = append(block, lr)
		return nil
	}); err != nil {
		return err
	}
	return flushBlock()
}

// --- Upgraded Composite Semi-Join IN Pushdown Fallback (<= 8,192 keys) ---

func (ec *extendedExecCtx) buildSmallSideSemiJoinPushdown(stmt *SelectStmt, fromAlias string) (Expr, bool) {
	if stmt == nil || stmt.Join == nil || len(stmt.ExtraJoins) > 0 || stmt.Unnest != nil || ec.hasCTE(stmt.From.Name) {
		return nil, false
	}
	j := stmt.Join
	if j.Subquery != nil || j.TableFunc != nil || j.Lateral || j.IsRight || j.IsFull || j.IsCross || j.Kind != query.JoinInner {
		return nil, false
	}
	cteTbl, isCTE := ec.ctes[j.Table]
	if !isCTE {
		return nil, false
	}
	rightAlias := j.Alias
	if rightAlias == "" {
		rightAlias = j.Table
	}
	cteView := cteTbl.cloneWithAlias(rightAlias, j.Table)
	isL := func(id *IdentExpr) bool { return joinMatchesIdentPref(id, fromAlias, stmt.From.Name) }
	isR := func(id *IdentExpr) bool { return joinMatchesIdentPref(id, rightAlias, j.Table) }
	rHas := func(id *IdentExpr) bool { _, sub, ok := cteView.resolveIdent(id); return ok && sub == "" }

	col, err := ec.mgr.OpenCollection(stmt.From.Name)
	if err != nil {
		return nil, false
	}
	meta := col.Meta()
	schemaCols := collectionDeclaredColumnNames(meta)
	declaredSeen := make(map[string]bool, len(schemaCols)+2)
	allLeftCols := make([]string, 0, len(schemaCols)+2)
	addLeftCol := func(name string) {
		if name == "" || declaredSeen[name] {
			return
		}
		declaredSeen[name] = true
		allLeftCols = append(allLeftCols, name)
	}
	for _, cn := range schemaCols {
		addLeftCol(cn)
	}
	if meta.Options.ColumnStore != nil {
		for _, f := range meta.Options.ColumnStore.Columns {
			addLeftCol(f.Name)
		}
	}
	if meta.Options.RowSchema != nil {
		for _, f := range meta.Options.RowSchema.Columns {
			addLeftCol(f.Name)
		}
	}
	// Include synthetic physical columns (_id, _doc) that the standard table
	// loader exposes when projected so unqualified _id/_doc never misbinds to
	// a right-side CTE column during fallback semi-join pushdown extraction.
	addLeftCol("_id")
	addLeftCol("_doc")
	leftSchema := newMemTable(allLeftCols).cloneWithAlias(fromAlias, stmt.From.Name)
	lHas := func(id *IdentExpr) bool {
		if id == nil || len(id.Parts) != 1 {
			return false
		}
		_, sub, ok := leftSchema.resolveIdent(id)
		return ok && sub == ""
	}
	pairs := extractJoinEquiKeyPairs(j, isL, isR, lHas, rHas)
	if len(pairs) == 0 {
		return nil, false
	}
	if len(cteTbl.rows) == 0 {
		return nil, true
	}

	// Build IN predicates for all eligible equijoin columns with <= 8,192 distinct non-null keys.
	var preds []Expr
	for _, p := range pairs {
		leftCol, okLeft := joinFlatColumnName(p.leftID, fromAlias, stmt.From.Name)
		if !okLeft {
			continue
		}
		rightSlot, rightSub, okRight := cteView.resolveIdent(p.rightID)
		if !okRight || rightSub != "" || rightSlot < 0 {
			continue
		}
		var wantKind query.ValueKind
		var okKind bool
		if meta.Options.RowSchema != nil {
			if colDef, ok := rowSchemaColumnByName(meta.Options.RowSchema, leftCol); ok && colDef.ArrayElementType == "" && !isUUIDDeclaredType(colDef.DeclaredType) {
				switch {
				case colDef.Type == collections.RowColInt64 && isPlainIntDeclaredType(colDef.DeclaredType):
					wantKind, okKind = query.KindInt64, true
				case colDef.Type == collections.RowColString && isPlainStringDeclaredType(colDef.DeclaredType):
					wantKind, okKind = query.KindString, true
				}
			}
		} else if meta.Options.DocumentConstraints != nil {
			if cc, _, ok := docConstraintsColumnByName(meta.Options.DocumentConstraints, leftCol); ok {
				colDef := cc.ToRowColumnDef()
				if colDef.ArrayElementType == "" && !isUUIDDeclaredType(colDef.DeclaredType) {
					switch {
					case colDef.Type == collections.RowColInt64 && isPlainIntDeclaredType(colDef.DeclaredType):
						wantKind, okKind = query.KindInt64, true
					case colDef.Type == collections.RowColString && isPlainStringDeclaredType(colDef.DeclaredType):
						wantKind, okKind = query.KindString, true
					}
				}
			}
		} else if layout, lErr := collections.ResolveTypedStorageLayout(meta); lErr == nil && layout.Enabled {
			for _, f := range layout.Fields {
				if f.Name != leftCol {
					continue
				}
				switch f.ValueType {
				case collections.ColumnStoreValueInt8, collections.ColumnStoreValueInt16,
					collections.ColumnStoreValueInt32, collections.ColumnStoreValueInt64:
					wantKind, okKind = query.KindInt64, true
				case collections.ColumnStoreValueString:
					if rightSlot >= len(cteTbl.scalarTypes) || isPlainStringDeclaredType(cteTbl.scalarTypes[rightSlot]) {
						wantKind, okKind = query.KindString, true
					}
				}
				break
			}
		}
		if !okKind {
			continue
		}
		if wantKind == query.KindInt64 {
			seen := make(map[int64]struct{}, min(len(cteTbl.rows), 64))
			uniq := make([]int64, 0, min(len(cteTbl.rows), 64))
			valid := true
			for _, r := range cteTbl.rows {
				if rightSlot >= len(r) || r[rightSlot].IsNullOrMissing() {
					continue
				}
				v := r[rightSlot]
				if v.Kind != query.KindInt64 {
					valid = false
					break
				}
				if _, dup := seen[v.I64]; dup {
					continue
				}
				if len(uniq) >= smallSideJoinPushdownMaxKeys {
					valid = false
					break
				}
				seen[v.I64] = struct{}{}
				uniq = append(uniq, v.I64)
			}
			if !valid {
				continue
			}
			if len(uniq) == 0 {
				return nil, true
			}
			var savedUsed int64
			if ec.budget != nil {
				savedUsed = ec.budget.used
			}
			if err := ec.budget.addBytes(int64(len(uniq))*96 + 64); err != nil {
				if ec.budget != nil {
					ec.budget.used = savedUsed
				}
				continue
			}
			lits := make([]LiteralExpr, len(uniq))
			list := make([]Expr, len(uniq))
			for i, v := range uniq {
				lits[i].Val = query.Int64Value(v)
				list[i] = &lits[i]
			}
			preds = append(preds, &InExpr{Child: &IdentExpr{Parts: []string{leftCol}}, List: list})
		} else {
			seen := make(map[string]struct{}, min(len(cteTbl.rows), 64))
			uniq := make([]string, 0, min(len(cteTbl.rows), 64))
			var extraBytes int64
			valid := true
			for _, r := range cteTbl.rows {
				if rightSlot >= len(r) || r[rightSlot].IsNullOrMissing() {
					continue
				}
				v := r[rightSlot]
				if v.Kind != query.KindString {
					valid = false
					break
				}
				s := v.AsString()
				if _, dup := seen[s]; dup {
					continue
				}
				if len(uniq) >= smallSideJoinPushdownMaxKeys {
					valid = false
					break
				}
				seen[s] = struct{}{}
				uniq = append(uniq, s)
				extraBytes += int64(len(s))
			}
			if !valid {
				continue
			}
			if len(uniq) == 0 {
				return nil, true
			}
			var savedUsed int64
			if ec.budget != nil {
				savedUsed = ec.budget.used
			}
			if err := ec.budget.addBytes(int64(len(uniq))*96 + extraBytes + 64); err != nil {
				if ec.budget != nil {
					ec.budget.used = savedUsed
				}
				continue
			}
			lits := make([]LiteralExpr, len(uniq))
			list := make([]Expr, len(uniq))
			for i, s := range uniq {
				lits[i].Val = query.StringValue(s)
				list[i] = &lits[i]
			}
			preds = append(preds, &InExpr{Child: &IdentExpr{Parts: []string{leftCol}}, List: list})
		}
	}
	if len(preds) == 0 {
		return nil, false
	}
	out := preds[0]
	for _, pr := range preds[1:] {
		out = &BinaryExpr{Op: query.OpAnd, Left: out, Right: pr}
	}
	return out, false
}

// --- Spill-Backed Fallback Inside execMemJoin (When In-Memory Hash Build Exceeds Budget) ---

func (ec *extendedExecCtx) tryExecSpilledMemJoin(
	left *memTable,
	leftAlias, leftTable string,
	right *memTable,
	rightAlias string,
	j *JoinClause,
	build func([][]query.Value) *memTable,
	isLeftPref, isRightPref func(*IdentExpr) bool,
) (*memTable, bool, error) {
	if !ec.canUseJoinCTESpill() || j == nil || j.IsCross || j.IsRight || j.IsFull {
		return nil, false, nil
	}
	if j.Kind != query.JoinInner && j.Kind != query.JoinLeft {
		return nil, false, nil
	}
	lHas := func(id *IdentExpr) bool { _, sub, ok := left.resolveIdent(id); return ok && sub == "" }
	rHas := func(id *IdentExpr) bool { _, sub, ok := right.resolveIdent(id); return ok && sub == "" }
	pairs := extractJoinEquiKeyPairs(j, isLeftPref, isRightPref, lHas, rHas)
	if len(pairs) == 0 {
		return nil, false, nil
	}
	lSlots := make([]int, len(pairs))
	rSlots := make([]int, len(pairs))
	for i, p := range pairs {
		ls, lsub, lok := left.resolveIdent(p.leftID)
		rs, rsub, rok := right.resolveIdent(p.rightID)
		if !lok || lsub != "" || !rok || rsub != "" {
			return nil, false, nil
		}
		lSlots[i] = ls
		rSlots[i] = rs
	}
	schema := build(nil)
	schema.databaseName = DatabaseNameFromContext(ec.ctx)
	schema.catalogCtx = ec.ctx
	schema.sessionLookup = SessionParamLookupFromContext(ec.ctx)
	var onCE *compiledMemExpr
	if j.OnExpr != nil {
		var err error
		onCE, err = compileMemExpr(j.OnExpr, schema, ec.params)
		if err != nil {
			return nil, false, err
		}
	}

	remBudget := ec.remainingSpillBudget()
	numParts, _ := chooseJoinSpillLayout(remBudget)
	lPart, lOwned, err := ec.ensurePartitionedSource(left, nil, left, lSlots[0], numParts, j.Kind == query.JoinInner)
	if err != nil {
		return nil, true, err
	}
	if lOwned {
		defer lPart.Close()
	}
	rPart, rOwned, err := ec.ensurePartitionedSource(right, nil, right, rSlots[0], numParts, true)
	if err != nil {
		return nil, true, err
	}
	if rOwned {
		defer rPart.Close()
	}

	var outRows [][]query.Value
	if err := ec.execGraceHashJoin2Way(lPart, rPart, lSlots, rSlots, j.Kind == query.JoinLeft, onCE, func(row []query.Value) error {
		cp := joinSpillCloneRow(row)
		if err := ec.budget.addValues(cp); err != nil {
			return err
		}
		outRows = append(outRows, cp)
		return nil
	}, nil, false); err != nil {
		return nil, true, err
	}
	return build(outRows), true, nil
}
