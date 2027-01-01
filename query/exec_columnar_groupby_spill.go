package query

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"unsafe"

	"treedb.dev/internal/queryspill"
)

const (
	// cb1b2MinSpillBudgetBytes keeps tiny-budget unit tests (< 64 KiB) fail-closed
	// with ErrMemoryLimitExceeded instead of activating external disk spill.
	cb1b2MinSpillBudgetBytes    int64 = 64 << 10
	cb1b2DefaultParts                 = 64
	cb1b2MaxParts                     = 256
	cb1b2SubSplitParts                = 16
	cb1b2MaxKeySplitDepth             = 4
	cb1b2MaxDistinctSplitDepth        = 6
	cb1b2DistinctMapInitBytes         = int64(384)
	cb1b2DistinctMapBucketBytes       = int64(128)
	cb1b2DistinctEntryOverhead        = int64(unsafe.Sizeof(cb1b2DistinctEntry{})) + 16
)

type cb1b2SpillTestHooks struct {
	onSpillDir func(dir string)
	onComplete func(stats cb1b2SpillTelemetry)
}

type cb1b2SpillTelemetry struct {
	spilledBytes        int64
	spilledChunks       int64
	workerFlushes       int64
	recursiveKeySplits  int64
	distinctElemSplits  int64
	partitionsProcessed int64
}

var cb1b2SpillHooks atomic.Pointer[cb1b2SpillTestHooks]

func cb1b2MixHash(h uint64, depth int) uint64 {
	x := h ^ (uint64(depth) * 0x9e3779b97f4a7c15)
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

func cb1b2DistinctItemHash(groupHash uint64, aggIdx int, elem Value) uint64 {
	return groupHash ^ (uint64(aggIdx+1) * 0x9e3779b97f4a7c15) ^ HashValue(elem)
}

func cb1b2ChooseParts(workers int, maxMem int64) (numParts int, maxOpenWriters int, partShift uint) {
	numParts = cb1b2DefaultParts
	if workers >= 32 {
		numParts = 128
	}
	if workers >= 64 {
		numParts = cb1b2MaxParts
	}
	maxOpenWriters = 32
	if maxMem > 0 {
		switch {
		case maxMem < 256<<10:
			numParts = 64
			maxOpenWriters = 8
		case maxMem < 2<<20:
			if numParts > 64 {
				numParts = 64
			}
			maxOpenWriters = 16
		}
	}
	if maxOpenWriters > numParts {
		maxOpenWriters = numParts
	}
	// numParts is always a power of 2 in [64, 256].
	var bits uint
	for (1 << bits) < numParts {
		bits++
	}
	return numParts, maxOpenWriters, 64 - bits
}

func cb1b2NewSpillStore(numParts, maxOpenWriters int, maxMem int64, totalMem, peakMem *atomic.Int64, parentDir string) *queryspill.Store {
	return queryspill.NewWithMaxOpen(
		numParts,
		maxOpenWriters,
		maxMem,
		totalMem,
		peakMem,
		parentDir,
		queryspill.WithErrMemoryLimit(ErrMemoryLimitExceeded),
		queryspill.WithTempDirPrefix("treedb-groupby-spill-*"),
		queryspill.WithOnSpillDir(func(dir string) {
			if hooks := cb1b2SpillHooks.Load(); hooks != nil && hooks.onSpillDir != nil {
				hooks.onSpillDir(dir)
			}
		}),
	)
}

func cb1b2NewBoundedByteArena(maxMem int64) *ByteArena {
	if maxMem <= 0 {
		return NewByteArena(0)
	}
	if maxMem <= 1<<20 {
		return NewByteArena(max(maxMem/4, 16<<10))
	}
	return NewByteArena(maxMem)
}

func cb1b2NewBoundedValueArena(maxMem int64) *ValueArena {
	if maxMem <= 0 {
		return NewValueArena(0)
	}
	if maxMem <= 1<<20 {
		return NewValueArena(max(maxMem/8, 8<<10))
	}
	if maxMem <= 4<<20 {
		return NewValueArena(maxMem / 4)
	}
	return NewValueArena(maxMem)
}

type cb1b2ScratchArenas struct {
	ba        *ByteArena
	va        *ValueArena
	maxMem    int64
	totalMem  *atomic.Int64
	peakMem   *atomic.Int64
	accounted int64
}

func newCB1B2ScratchArenas(maxMem int64, totalMem, peakMem *atomic.Int64) *cb1b2ScratchArenas {
	// Under tight budgets (<= 2 MiB), pass nil arenas so per-record decoding uses
	// exact-sized allocations instead of reserving 64 KiB ByteArena + 320 KiB
	// ValueArena default chunks.
	if maxMem > 0 && maxMem <= 2<<20 {
		return &cb1b2ScratchArenas{
			maxMem:   maxMem,
			totalMem: totalMem,
			peakMem:  peakMem,
		}
	}
	return &cb1b2ScratchArenas{
		ba:       NewByteArena(maxMem),
		va:       cb1b2NewBoundedValueArena(maxMem),
		maxMem:   maxMem,
		totalMem: totalMem,
		peakMem:  peakMem,
	}
}

func (a *cb1b2ScratchArenas) resetAndSync() error {
	if a.ba != nil {
		a.ba.Reset()
	}
	if a.va != nil {
		a.va.Reset()
	}
	return a.sync()
}

func (a *cb1b2ScratchArenas) sync() error {
	var cur int64
	if a.ba != nil {
		cur += a.ba.AllocatedBytes()
	}
	if a.va != nil {
		cur += a.va.AllocatedBytes()
	}
	diff := cur - a.accounted
	if diff == 0 {
		return nil
	}
	if diff < 0 {
		if a.totalMem != nil {
			a.totalMem.Add(diff)
		}
		a.accounted = cur
		return nil
	}
	if !queryspill.TryReserveAtomicMem(a.totalMem, a.peakMem, diff, a.maxMem) {
		return ErrMemoryLimitExceeded
	}
	a.accounted = cur
	return nil
}

func (a *cb1b2ScratchArenas) release() {
	if a == nil {
		return
	}
	if a.ba != nil {
		a.ba.Release()
	}
	if a.va != nil {
		a.va.Release()
	}
	if a.totalMem != nil && a.accounted > 0 {
		a.totalMem.Add(-a.accounted)
		a.accounted = 0
	}
}

type cb1b2FrameBuf struct {
	buf       []byte
	maxMem    int64
	totalMem  *atomic.Int64
	peakMem   *atomic.Int64
	accounted int64
}

func (fb *cb1b2FrameBuf) appendFramed(store *queryspill.Store, partIdx int, rec []byte) error {
	if len(rec) == 0 {
		return nil
	}
	need := 4 + len(rec)
	if cap(fb.buf) < need {
		delta := int64(need) - fb.accounted
		if delta > 0 && fb.totalMem != nil {
			if !queryspill.TryReserveAtomicMem(fb.totalMem, fb.peakMem, delta, fb.maxMem) {
				// Best-effort: drop writer buffers to reclaim headroom before failing.
				_ = store.DropWriterBuffers()
				if !queryspill.TryReserveAtomicMem(fb.totalMem, fb.peakMem, delta, fb.maxMem) {
					return ErrMemoryLimitExceeded
				}
			}
			fb.accounted += delta
		}
		fb.buf = make([]byte, need)
	} else {
		fb.buf = fb.buf[:need]
	}
	binary.LittleEndian.PutUint32(fb.buf[0:4], uint32(len(rec)))
	copy(fb.buf[4:], rec)
	err := store.AppendChunk(partIdx, fb.buf, 1)
	fb.buf = fb.buf[:0]
	return err
}

func (fb *cb1b2FrameBuf) release() {
	fb.buf = nil
	if fb.totalMem != nil && fb.accounted > 0 {
		fb.totalMem.Add(-fb.accounted)
		fb.accounted = 0
	}
}

func cb1b2ForEachFramedRecord(chunk []byte, fn func(rec []byte) error) error {
	pos := 0
	for pos < len(chunk) {
		if len(chunk)-pos < 4 {
			return fmt.Errorf("query: truncated framed group spill record")
		}
		n := int(binary.LittleEndian.Uint32(chunk[pos : pos+4]))
		pos += 4
		if n < 0 || len(chunk)-pos < n {
			return fmt.Errorf("query: corrupt framed group spill record length %d", n)
		}
		if err := fn(chunk[pos : pos+n]); err != nil {
			return err
		}
		pos += n
	}
	return nil
}

type cb1b2GroupBySpiller struct {
	numParts       int
	maxOpenWriters int
	partShift      uint
	maxMem         int64
	spillTrigger   int64
	maxChunkBytes  int
	totalMem       *atomic.Int64
	peakMem        atomic.Int64

	mu     sync.Mutex
	store  *queryspill.Store
	active atomic.Bool

	workerFlushes       atomic.Int64
	recursiveKeySplits  atomic.Int64
	distinctElemSplits  atomic.Int64
	partitionsProcessed atomic.Int64
}

func newCB1B2GroupBySpiller(workers int, maxMem int64, totalMem *atomic.Int64) *cb1b2GroupBySpiller {
	if maxMem < cb1b2MinSpillBudgetBytes {
		return nil
	}
	numParts, maxOpen, shift := cb1b2ChooseParts(workers, maxMem)
	trigger := (maxMem * 5) / 8
	if trigger < cb1b2MinSpillBudgetBytes/2 {
		trigger = maxMem / 2
	}
	maxChunk := int(maxMem / 32)
	if maxChunk > 16<<10 {
		maxChunk = 16 << 10
	}
	if maxChunk < 2048 {
		maxChunk = 2048
	}
	return &cb1b2GroupBySpiller{
		numParts:       numParts,
		maxOpenWriters: maxOpen,
		partShift:      shift,
		maxMem:         maxMem,
		spillTrigger:   trigger,
		maxChunkBytes:  maxChunk,
		totalMem:       totalMem,
	}
}

func (s *cb1b2GroupBySpiller) isActive() bool {
	return s != nil && s.active.Load()
}

func (s *cb1b2GroupBySpiller) shouldFlush(tbl *arenaGroupTable) bool {
	if s == nil || tbl == nil || len(tbl.entries) == 0 {
		return false
	}
	cur := s.totalMem.Load()
	if cur > s.peakMem.Load() {
		cb1b2UpdatePeak(&s.peakMem, cur)
	}
	return cur >= s.spillTrigger
}

func cb1b2UpdatePeak(peak *atomic.Int64, v int64) {
	for {
		cur := peak.Load()
		if v <= cur {
			return
		}
		if peak.CompareAndSwap(cur, v) {
			return
		}
	}
}

func (s *cb1b2GroupBySpiller) ensureStore() *queryspill.Store {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.store == nil {
		s.store = cb1b2NewSpillStore(s.numParts, s.maxOpenWriters, s.maxMem, s.totalMem, &s.peakMem, "")
		s.active.Store(true)
	}
	return s.store
}

func (s *cb1b2GroupBySpiller) flushTable(ctx context.Context, tbl *arenaGroupTable, releaseArenas bool) error {
	if s == nil || tbl == nil {
		return nil
	}
	if len(tbl.entries) == 0 {
		tbl.cb1b2ResetForSpill(releaseArenas)
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	store := s.ensureStore()
	var (
		encScratch   []byte
		reservedBuf  int64
		frameScratch = cb1b2FrameBuf{maxMem: s.maxMem, totalMem: s.totalMem, peakMem: &s.peakMem}
	)
	if queryspill.TryReserveAtomicMem(s.totalMem, &s.peakMem, int64(s.maxChunkBytes), s.maxMem) {
		reservedBuf = int64(s.maxChunkBytes)
		encScratch = make([]byte, 0, s.maxChunkBytes)
	} else {
		_ = store.DropWriterBuffers()
		if queryspill.TryReserveAtomicMem(s.totalMem, &s.peakMem, 2048, s.maxMem) {
			reservedBuf = 2048
			encScratch = make([]byte, 0, 2048)
		}
	}
	defer func() {
		encScratch = nil
		frameScratch.release()
		if reservedBuf > 0 {
			s.totalMem.Add(-reservedBuf)
		}
	}()

	for i := range tbl.entries {
		if i&255 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		prevCap := cap(encScratch)
		err := tbl.cb1b2SpillEntry(i, s.maxChunkBytes, &encScratch, func(h uint64, rec []byte) error {
			partIdx := int(h >> s.partShift)
			return frameScratch.appendFramed(store, partIdx, rec)
		})
		if newCap := cap(encScratch); newCap > prevCap && int64(newCap) > reservedBuf {
			delta := int64(newCap) - reservedBuf
			if !queryspill.TryReserveAtomicMem(s.totalMem, &s.peakMem, delta, s.maxMem) {
				_ = store.DropWriterBuffers()
				if !queryspill.TryReserveAtomicMem(s.totalMem, &s.peakMem, delta, s.maxMem) {
					return ErrMemoryLimitExceeded
				}
			}
			reservedBuf += delta
		}
		if err != nil {
			return err
		}
	}
	s.workerFlushes.Add(1)
	tbl.cb1b2ResetForSpill(releaseArenas)
	return nil
}

func (s *cb1b2GroupBySpiller) close() {
	if s == nil {
		return
	}
	s.mu.Lock()
	st := s.store
	s.store = nil
	s.mu.Unlock()
	if st != nil {
		st.Close()
	}
}

func (s *cb1b2GroupBySpiller) emitTelemetry() {
	if s == nil {
		return
	}
	hooks := cb1b2SpillHooks.Load()
	if hooks == nil || hooks.onComplete == nil {
		return
	}
	s.mu.Lock()
	st := s.store
	s.mu.Unlock()
	var bytes, chunks int64
	if st != nil {
		bytes = st.SpilledBytes()
		chunks = st.SpilledChunks()
	}
	hooks.onComplete(cb1b2SpillTelemetry{
		spilledBytes:        bytes,
		spilledChunks:       chunks,
		workerFlushes:       s.workerFlushes.Load(),
		recursiveKeySplits:  s.recursiveKeySplits.Load(),
		distinctElemSplits:  s.distinctElemSplits.Load(),
		partitionsProcessed: s.partitionsProcessed.Load(),
	})
}

type cb1b2DistinctEntry struct {
	groupHash uint64
	aggIdx    int
	keys      []Value
	elem      Value
}

type cb1b2DistinctDedupSet struct {
	semantics NullSemantics
	ba        *ByteArena
	va        *ValueArena
	buckets   map[uint64][]cb1b2DistinctEntry
	maxMem    int64
	totalMem  *atomic.Int64
	peakMem   *atomic.Int64
	extraMem  int64
	accounted int64
}

func newCB1B2DistinctDedupSet(semantics NullSemantics, maxMem int64, totalMem, peakMem *atomic.Int64) (*cb1b2DistinctDedupSet, error) {
	if !queryspill.TryReserveAtomicMem(totalMem, peakMem, cb1b2DistinctMapInitBytes, maxMem) {
		return nil, ErrMemoryLimitExceeded
	}
	return &cb1b2DistinctDedupSet{
		semantics: semantics,
		ba:        cb1b2NewBoundedByteArena(maxMem),
		va:        cb1b2NewBoundedValueArena(maxMem),
		buckets:   make(map[uint64][]cb1b2DistinctEntry, 16),
		maxMem:    maxMem,
		totalMem:  totalMem,
		peakMem:   peakMem,
		extraMem:  cb1b2DistinctMapInitBytes,
		accounted: cb1b2DistinctMapInitBytes,
	}, nil
}

func (d *cb1b2DistinctDedupSet) syncMem(extraNeeded int64) error {
	cur := d.extraMem + d.ba.AllocatedBytes() + d.va.AllocatedBytes() + extraNeeded
	diff := cur - d.accounted
	if diff <= 0 {
		return nil
	}
	if !queryspill.TryReserveAtomicMem(d.totalMem, d.peakMem, diff, d.maxMem) {
		return ErrMemoryLimitExceeded
	}
	d.accounted += diff
	return nil
}

func (d *cb1b2DistinctDedupSet) add(groupHash uint64, aggIdx int, keys []Value, elem Value) error {
	if elem.IsNullOrMissing() {
		return nil
	}
	dh := cb1b2DistinctItemHash(groupHash, aggIdx, elem)
	existing, hasHash := d.buckets[dh]
	for i := range existing {
		e := &existing[i]
		if e.aggIdx == aggIdx && e.groupHash == groupHash && ValuesEqualForGroup(e.elem, elem, d.semantics) && len(e.keys) == len(keys) {
			same := true
			for k := range keys {
				if !ValuesEqualForGroup(e.keys[k], keys[k], d.semantics) {
					same = false
					break
				}
			}
			if same {
				return nil
			}
		}
	}
	est := cb1b2DistinctEntryOverhead + ValueApproxBytes(elem)
	if !hasHash {
		est += cb1b2DistinctMapBucketBytes
	}
	for k := range keys {
		est += ValueApproxBytes(keys[k])
	}
	if err := d.syncMem(est); err != nil {
		return err
	}
	var ownedKeys []Value
	if len(keys) > 0 {
		ownedKeys = make([]Value, len(keys))
		for i := range keys {
			cv, err := CloneValueInto(keys[i], d.ba, d.va)
			if err != nil {
				return err
			}
			ownedKeys[i] = cv
		}
		d.extraMem += int64(len(keys)) * valueElemSize
	}
	ce, err := CloneValueInto(elem, d.ba, d.va)
	if err != nil {
		return err
	}
	if !hasHash {
		d.extraMem += cb1b2DistinctMapBucketBytes
	}
	d.extraMem += cb1b2DistinctEntryOverhead
	d.buckets[dh] = append(existing, cb1b2DistinctEntry{
		groupHash: groupHash,
		aggIdx:    aggIdx,
		keys:      ownedKeys,
		elem:      ce,
	})
	return d.syncMem(0)
}

func (d *cb1b2DistinctDedupSet) release() {
	if d == nil {
		return
	}
	d.buckets = nil
	if d.ba != nil {
		d.ba.Release()
	}
	if d.va != nil {
		d.va.Release()
	}
	if d.totalMem != nil && d.accounted > 0 {
		d.totalMem.Add(-d.accounted)
		d.accounted = 0
	}
}

type cb1b2TopKEntry struct {
	sortKeys []Value
	tuple    []Value
}

type cb1b2SpillEmitter struct {
	cp                *CompiledPlan
	ctx               context.Context
	maxMem            int64
	totalMem          *atomic.Int64
	peakMem           *atomic.Int64
	useSink           bool
	useTopK           bool
	useUnorderedLimit bool
	skipOffset        int64
	keepLimit         int
	seenPassing       int64
	keep              int
	scratch           *ExecutorScratch
	tupScratch        []Value
	keyScratch        []Value
	topK              []cb1b2TopKEntry
	topKMem           int64
	allTuples         [][]Value
	allMem            int64
	groupsTotal       int64
}

func newCB1B2SpillEmitter(cp *CompiledPlan, ctx context.Context, maxMem int64, totalMem, peakMem *atomic.Int64) *cb1b2SpillEmitter {
	useSink := cp.opts.GroupRowSink != nil && cp.opts.MaxResultBytes <= 0 && len(cp.orderBy) == 0 && cp.plan.Limit == 0 && cp.plan.Offset == 0 && !cp.plan.Distinct
	useTopK := !useSink && len(cp.orderBy) > 0 && cp.plan.Limit > 0 && !cp.plan.Distinct
	useUnorderedLimit := !useSink && !useTopK && !cp.plan.Distinct && cp.plan.Limit > 0
	var (
		keep       int
		skipOffset int64
		keepLimit  int
	)
	if useTopK {
		off := max(cp.plan.Offset, 0)
		if cp.plan.Limit <= int(^uint(0)>>1)-off {
			keep = off + cp.plan.Limit
			if keep > 100000 {
				useTopK = false
				keep = 0
			}
		} else {
			useTopK = false
		}
	}
	if useUnorderedLimit {
		skipOffset = max(int64(cp.plan.Offset), 0)
		keepLimit = cp.plan.Limit
	}
	return &cb1b2SpillEmitter{
		cp:                cp,
		ctx:               ctx,
		maxMem:            maxMem,
		totalMem:          totalMem,
		peakMem:           peakMem,
		useSink:           useSink,
		useTopK:           useTopK,
		useUnorderedLimit: useUnorderedLimit,
		skipOffset:        skipOffset,
		keepLimit:         keepLimit,
		keep:              keep,
		scratch:           AcquireExecutorScratch(maxMem),
		tupScratch:        make([]Value, len(cp.groupKeys)+len(cp.groupAggs)),
		keyScratch:        make([]Value, len(cp.orderBy)),
	}
}

func (e *cb1b2SpillEmitter) chargeMem(delta int64) error {
	if delta <= 0 {
		if delta < 0 && e.totalMem != nil {
			e.totalMem.Add(delta)
		}
		return nil
	}
	if !queryspill.TryReserveAtomicMem(e.totalMem, e.peakMem, delta, e.maxMem) {
		return ErrMemoryLimitExceeded
	}
	return nil
}

func (e *cb1b2SpillEmitter) release() {
	if e.scratch != nil {
		e.scratch.Release()
		e.scratch = nil
	}
	if e.totalMem != nil {
		if e.topKMem > 0 {
			e.totalMem.Add(-e.topKMem)
			e.topKMem = 0
		}
		if e.allMem > 0 {
			e.totalMem.Add(-e.allMem)
			e.allMem = 0
		}
	}
}

func (e *cb1b2SpillEmitter) compareKeys(a, b []Value) int {
	for oi, ob := range e.cp.orderBy {
		if c := CompareForSort(a[oi], b[oi], e.cp.opts.NullSemantics, ob.desc, ob.nullsLast); c != 0 {
			return c
		}
	}
	return 0
}

func (e *cb1b2SpillEmitter) topKWorse(i, j int) bool {
	return e.compareKeys(e.topK[i].sortKeys, e.topK[j].sortKeys) > 0
}

func (e *cb1b2SpillEmitter) topKSiftUp(i int) {
	for i > 0 {
		p := (i - 1) / 2
		if !e.topKWorse(i, p) {
			break
		}
		e.topK[i], e.topK[p] = e.topK[p], e.topK[i]
		i = p
	}
}

func (e *cb1b2SpillEmitter) topKSiftDown(i int) {
	n := len(e.topK)
	for {
		l := 2*i + 1
		if l >= n {
			break
		}
		best := l
		if r := l + 1; r < n && e.topKWorse(r, l) {
			best = r
		}
		if !e.topKWorse(best, i) {
			break
		}
		e.topK[i], e.topK[best] = e.topK[best], e.topK[i]
		i = best
	}
}

func (e *cb1b2SpillEmitter) emitTable(tbl *arenaGroupTable) error {
	if tbl == nil || len(tbl.entries) == 0 {
		return nil
	}
	e.groupsTotal += int64(len(tbl.entries))
	cp := e.cp
	for i := range tbl.entries {
		if i&255 == 0 {
			if err := e.ctx.Err(); err != nil {
				return err
			}
		}
		if cp.havingExpr != nil {
			tbl.fillEntryBorrowed(i, e.tupScratch)
			ok, err := cp.havingExpr.EvalBool(e.tupScratch, RowMeta{}, &e.scratch.RowArena, cp.opts.NullSemantics)
			e.scratch.RowArena.Reset()
			if err != nil {
				return err
			}
			if !ok {
				continue
			}
		}
		if e.useSink {
			var vals []Value
			if len(cp.postProject) > 0 {
				tbl.fillEntryBorrowed(i, e.tupScratch)
				vals = make([]Value, len(cp.postProject))
				for pi, pp := range cp.postProject {
					v, err := pp.expr.Eval(e.tupScratch, RowMeta{}, &e.scratch.RowArena, cp.opts.NullSemantics)
					e.scratch.RowArena.Reset()
					if err != nil {
						return err
					}
					vals[pi] = CloneValueOwned(v)
				}
			} else {
				vals = tbl.materializeEntryOwned(i)
			}
			if err := cp.opts.GroupRowSink(Row{Columns: cp.outputCols, Values: vals}); err != nil {
				return err
			}
			continue
		}
		if e.useTopK {
			tbl.fillEntryBorrowed(i, e.tupScratch)
			for oi, ob := range cp.orderBy {
				v, err := ob.expr.Eval(e.tupScratch, RowMeta{}, &e.scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					e.scratch.RowArena.Reset()
					return err
				}
				e.keyScratch[oi] = v
			}
			if len(e.topK) < e.keep {
				ownedKeys := make([]Value, len(cp.orderBy))
				b := int64(len(ownedKeys)) * valueElemSize
				for oi := range ownedKeys {
					ownedKeys[oi] = CloneValueOwned(e.keyScratch[oi])
					b += ValueApproxBytes(ownedKeys[oi])
				}
				e.scratch.RowArena.Reset()
				tup := tbl.materializeEntryOwned(i)
				b += int64(len(tup)) * valueElemSize
				for vi := range tup {
					b += ValueApproxBytes(tup[vi])
				}
				if err := e.chargeMem(b); err != nil {
					return err
				}
				e.topKMem += b
				e.topK = append(e.topK, cb1b2TopKEntry{sortKeys: ownedKeys, tuple: tup})
				e.topKSiftUp(len(e.topK) - 1)
				continue
			}
			if e.compareKeys(e.keyScratch, e.topK[0].sortKeys) < 0 {
				var oldB, newB int64
				for oi := range e.topK[0].sortKeys {
					oldB += ValueApproxBytes(e.topK[0].sortKeys[oi])
					e.topK[0].sortKeys[oi] = CloneValueOwned(e.keyScratch[oi])
					newB += ValueApproxBytes(e.topK[0].sortKeys[oi])
				}
				e.scratch.RowArena.Reset()
				for vi := range e.topK[0].tuple {
					oldB += ValueApproxBytes(e.topK[0].tuple[vi])
				}
				oldB += int64(len(e.topK[0].tuple)) * valueElemSize
				tup := tbl.materializeEntryOwned(i)
				newB += int64(len(tup)) * valueElemSize
				for vi := range tup {
					newB += ValueApproxBytes(tup[vi])
				}
				diff := newB - oldB
				if err := e.chargeMem(diff); err != nil {
					return err
				}
				e.topKMem += diff
				e.topK[0].tuple = tup
				e.topKSiftDown(0)
			} else {
				e.scratch.RowArena.Reset()
			}
			continue
		}
		if e.useUnorderedLimit {
			e.seenPassing++
			if e.seenPassing <= e.skipOffset || len(e.allTuples) >= e.keepLimit {
				continue
			}
		}
		tup := tbl.materializeEntryOwned(i)
		b := int64(len(tup)) * valueElemSize
		for vi := range tup {
			b += ValueApproxBytes(tup[vi])
		}
		if err := e.chargeMem(b); err != nil {
			return err
		}
		e.allMem += b
		e.allTuples = append(e.allTuples, tup)
	}
	return nil
}

func (e *cb1b2SpillEmitter) finalize(stats *ExecutionStats, peakMem int64) ([]Row, error) {
	if stats != nil {
		stats.GroupsCreated = e.groupsTotal
		if peakMem > stats.MemoryBytesUsed {
			stats.MemoryBytesUsed = peakMem
		}
	}
	if e.useSink {
		return nil, nil
	}
	if e.useTopK {
		sort.Slice(e.topK, func(i, j int) bool {
			return e.compareKeys(e.topK[i].sortKeys, e.topK[j].sortKeys) < 0
		})
		off := max(e.cp.plan.Offset, 0)
		if off >= len(e.topK) {
			return nil, nil
		}
		h := e.topK[off:]
		if len(h) > e.cp.plan.Limit {
			h = h[:e.cp.plan.Limit]
		}
		selected := make([][]Value, len(h))
		for i := range h {
			selected[i] = h[i].tuple
		}
		return e.cp.emitGroupedRows(e.ctx, selected, stats)
	}
	if e.useUnorderedLimit {
		cpNoLim := *e.cp
		cpNoLim.havingExpr = nil
		cpNoLim.plan.Offset = 0
		cpNoLim.plan.Limit = 0
		return cpNoLim.finalizeGroupedTuples(e.ctx, e.allTuples, stats)
	}
	if e.cp.havingExpr != nil {
		// Having was already evaluated per row in emitTable; avoid evaluating twice.
		cpNoHaving := *e.cp
		cpNoHaving.havingExpr = nil
		return cpNoHaving.finalizeGroupedTuples(e.ctx, e.allTuples, stats)
	}
	return e.cp.finalizeGroupedTuples(e.ctx, e.allTuples, stats)
}

func (cp *CompiledPlan) cb1b2CanDistinctSplit() bool {
	hasDistinct := false
	for _, spec := range cp.groupAggs {
		switch spec.op {
		case AggCountDistinct:
			hasDistinct = true
		case AggAddToSet, AggPush:
			return false
		}
	}
	return hasDistinct
}

func (s *cb1b2GroupBySpiller) flushAllAndReduce(
	ctx context.Context,
	cp *CompiledPlan,
	workerTbl []*arenaGroupTable,
	workerScr []*ExecutorScratch,
	stats *ExecutionStats,
) ([]Row, error) {
	defer s.emitTelemetry()

	for i, tbl := range workerTbl {
		if tbl != nil && len(tbl.entries) > 0 {
			if err := s.flushTable(ctx, tbl, true); err != nil {
				return nil, err
			}
		}
		if tbl != nil {
			tbl.releaseMemory()
			workerTbl[i] = nil
		}
		if workerScr[i] != nil {
			workerScr[i].Release()
			workerScr[i] = nil
		}
	}

	s.mu.Lock()
	store := s.store
	s.mu.Unlock()
	if store == nil {
		if len(cp.groupKeys) == 0 {
			emptyTbl := arenaGroupTable{
				keyCount:          0,
				aggSpecs:          cp.groupAggs,
				semantics:         cp.opts.NullSemantics,
				exactIntSumString: cp.opts.ExactIntSumString,
			}
			if stats != nil {
				stats.GroupsCreated = 1
			}
			if cp.opts.GroupRowSink != nil && len(cp.orderBy) == 0 && cp.plan.Limit == 0 && cp.plan.Offset == 0 && !cp.plan.Distinct {
				em := newCB1B2SpillEmitter(cp, ctx, s.maxMem, s.totalMem, &s.peakMem)
				defer em.release()
				tup := emptyTbl.Finalize()[0]
				if cp.havingExpr != nil {
					ok, err := cp.havingExpr.EvalBool(tup, RowMeta{}, &em.scratch.RowArena, cp.opts.NullSemantics)
					em.scratch.RowArena.Reset()
					if err != nil {
						return nil, err
					}
					if !ok {
						return nil, nil
					}
				}
				vals := tup
				if len(cp.postProject) > 0 {
					vals = make([]Value, len(cp.postProject))
					for pi, pp := range cp.postProject {
						v, err := pp.expr.Eval(tup, RowMeta{}, &em.scratch.RowArena, cp.opts.NullSemantics)
						em.scratch.RowArena.Reset()
						if err != nil {
							return nil, err
						}
						vals[pi] = CloneValueOwned(v)
					}
				}
				return nil, cp.opts.GroupRowSink(Row{Columns: cp.outputCols, Values: vals})
			}
			return cp.finalizeGroupedTuples(ctx, emptyTbl.Finalize(), stats)
		}
		return nil, nil
	}

	if err := store.DropWriterBuffers(); err != nil {
		return nil, err
	}
	if err := store.SealForRead(); err != nil {
		return nil, err
	}

	emitter := newCB1B2SpillEmitter(cp, ctx, s.maxMem, s.totalMem, &s.peakMem)
	defer emitter.release()

	canDistinctSplit := cp.cb1b2CanDistinctSplit()
	for p := 0; p < s.numParts; p++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !store.HasSpilled(p) || store.PartitionRecCount(p) == 0 {
			store.ReleasePartition(p)
			continue
		}
		if err := s.reducePartition(ctx, cp, store, p, 0, canDistinctSplit, emitter); err != nil {
			store.ReleasePartition(p)
			return nil, err
		}
		store.ReleasePartition(p)
		s.partitionsProcessed.Add(1)
	}
	return emitter.finalize(stats, s.peakMem.Load())
}

func (s *cb1b2GroupBySpiller) reducePartition(
	ctx context.Context,
	cp *CompiledPlan,
	store *queryspill.Store,
	partIdx int,
	depth int,
	canDistinctSplit bool,
	emitter *cb1b2SpillEmitter,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	ba := cb1b2NewBoundedByteArena(s.maxMem)
	va := cb1b2NewBoundedValueArena(s.maxMem)
	tmp := newCB1B2ScratchArenas(s.maxMem, s.totalMem, &s.peakMem)
	pt, err := newArenaGroupTable(len(cp.groupKeys), cp.groupAggs, cp.opts.NullSemantics, ba, va, s.maxMem, s.totalMem)
	if err != nil {
		tmp.release()
		ba.Release()
		va.Release()
		return err
	}
	pt.exactIntSumString = cp.opts.ExactIntSumString

	var chunkScratch []byte
	mergeErr := store.ForEachChunk(ctx, partIdx, &chunkScratch, func(chunk []byte, _ int) error {
		return cb1b2ForEachFramedRecord(chunk, func(rec []byte) error {
			if err := tmp.resetAndSync(); err != nil {
				return err
			}
			err := pt.cb1b2MergeSpillRecord(rec, true, false, tmp.ba, tmp.va, nil)
			if sErr := tmp.sync(); err == nil {
				err = sErr
			}
			return err
		})
	})
	tmp.release()
	groupsSeen := len(pt.entries)
	baMax := ba.maxBytes
	if mergeErr == nil {
		emitErr := emitter.emitTable(pt)
		pt.releaseMemory()
		ba.Release()
		va.Release()
		return emitErr
	}
	pt.releaseMemory()
	ba.Release()
	va.Release()
	if !errors.Is(mergeErr, ErrMemoryLimitExceeded) {
		return mergeErr
	}
	// If the soft initial arena cap rejected even the first group, retry once
	// with the full maxMem cap (totalMem still enforces maxMem strictly).
	if groupsSeen == 0 && baMax < s.maxMem {
		rba := NewByteArena(s.maxMem)
		rva := cb1b2NewBoundedValueArena(s.maxMem)
		rtmp := newCB1B2ScratchArenas(s.maxMem, s.totalMem, &s.peakMem)
		rpt, rErr := newArenaGroupTable(len(cp.groupKeys), cp.groupAggs, cp.opts.NullSemantics, rba, rva, s.maxMem, s.totalMem)
		if rErr == nil {
			rpt.exactIntSumString = cp.opts.ExactIntSumString
			var rScratch []byte
			rErr = store.ForEachChunk(ctx, partIdx, &rScratch, func(chunk []byte, _ int) error {
				return cb1b2ForEachFramedRecord(chunk, func(rec []byte) error {
					if e := rtmp.resetAndSync(); e != nil {
						return e
					}
					e := rpt.cb1b2MergeSpillRecord(rec, true, false, rtmp.ba, rtmp.va, nil)
					if se := rtmp.sync(); e == nil {
						e = se
					}
					return e
				})
			})
			rtmp.release()
			if rErr == nil {
				emitErr := emitter.emitTable(rpt)
				rpt.releaseMemory()
				rba.Release()
				rva.Release()
				return emitErr
			}
			groupsSeen = len(rpt.entries)
			rpt.releaseMemory()
			rba.Release()
			rva.Release()
			if !errors.Is(rErr, ErrMemoryLimitExceeded) {
				return rErr
			}
		} else {
			rtmp.release()
			rba.Release()
			rva.Release()
		}
	}

	// If the partition overflowed with very few groups and only COUNT(DISTINCT)
	// slice aggs, the bottleneck is distinct-element cardinality per group —
	// split distinct tuples by Hash(groupKey, aggIdx, elem).
	if canDistinctSplit && (groupsSeen <= 16 || depth >= cb1b2MaxKeySplitDepth || len(cp.groupKeys) == 0) {
		emitted, err := s.reducePartitionDistinctSplit(ctx, cp, store, partIdx, depth, emitter)
		if emitted || err == nil || !errors.Is(err, ErrMemoryLimitExceeded) || depth >= cb1b2MaxKeySplitDepth || len(cp.groupKeys) == 0 {
			return err
		}
		// Scalar table itself overflowed before emission: fall through to key sub-partitioning.
	}
	if depth >= cb1b2MaxKeySplitDepth || len(cp.groupKeys) == 0 {
		return ErrMemoryLimitExceeded
	}
	return s.subSplitPartitionByKey(ctx, cp, store, partIdx, depth+1, canDistinctSplit, emitter)
}

func (s *cb1b2GroupBySpiller) subSplitPartitionByKey(
	ctx context.Context,
	cp *CompiledPlan,
	parent *queryspill.Store,
	partIdx int,
	nextDepth int,
	canDistinctSplit bool,
	emitter *cb1b2SpillEmitter,
) error {
	s.recursiveKeySplits.Add(1)
	childOpen := min(s.maxOpenWriters, cb1b2SubSplitParts)
	child := cb1b2NewSpillStore(cb1b2SubSplitParts, childOpen, s.maxMem, s.totalMem, &s.peakMem, parent.Dir())
	defer child.Close()

	var (
		chunkScratch []byte
		frameScratch = cb1b2FrameBuf{maxMem: s.maxMem, totalMem: s.totalMem, peakMem: &s.peakMem}
	)
	defer frameScratch.release()
	err := parent.ForEachChunk(ctx, partIdx, &chunkScratch, func(chunk []byte, _ int) error {
		return cb1b2ForEachFramedRecord(chunk, func(rec []byte) error {
			if len(rec) < 10 || rec[0] != cb1b2RecKindGroup {
				return fmt.Errorf("query: corrupt group record during key sub-split")
			}
			h := binary.LittleEndian.Uint64(rec[2:10])
			sub := int(cb1b2MixHash(h, nextDepth) & (cb1b2SubSplitParts - 1))
			return frameScratch.appendFramed(child, sub, rec)
		})
	})
	if err != nil {
		return err
	}
	if err := child.DropWriterBuffers(); err != nil {
		return err
	}
	if err := child.SealForRead(); err != nil {
		return err
	}
	for sp := 0; sp < cb1b2SubSplitParts; sp++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !child.HasSpilled(sp) || child.PartitionRecCount(sp) == 0 {
			child.ReleasePartition(sp)
			continue
		}
		if err := s.reducePartition(ctx, cp, child, sp, nextDepth, canDistinctSplit, emitter); err != nil {
			child.ReleasePartition(sp)
			return err
		}
		child.ReleasePartition(sp)
	}
	return nil
}

func (s *cb1b2GroupBySpiller) reducePartitionDistinctSplit(
	ctx context.Context,
	cp *CompiledPlan,
	parent *queryspill.Store,
	partIdx int,
	depth int,
	emitter *cb1b2SpillEmitter,
) (emitted bool, err error) {
	s.distinctElemSplits.Add(1)
	ba := cb1b2NewBoundedByteArena(s.maxMem)
	va := cb1b2NewBoundedValueArena(s.maxMem)
	tmp := newCB1B2ScratchArenas(s.maxMem, s.totalMem, &s.peakMem)
	scalarTbl, err := newArenaGroupTable(len(cp.groupKeys), cp.groupAggs, cp.opts.NullSemantics, ba, va, s.maxMem, s.totalMem)
	if err != nil {
		tmp.release()
		ba.Release()
		va.Release()
		return false, err
	}
	scalarTbl.exactIntSumString = cp.opts.ExactIntSumString
	defer func() {
		scalarTbl.releaseMemory()
		ba.Release()
		va.Release()
	}()

	childOpen := min(s.maxOpenWriters, cb1b2SubSplitParts)
	distinctStore := cb1b2NewSpillStore(cb1b2SubSplitParts, childOpen, s.maxMem, s.totalMem, &s.peakMem, parent.Dir())
	defer distinctStore.Close()

	var (
		chunkScratch []byte
		itemScratch  []byte
		frameScratch = cb1b2FrameBuf{maxMem: s.maxMem, totalMem: s.totalMem, peakMem: &s.peakMem}
	)
	defer frameScratch.release()
	err = parent.ForEachChunk(ctx, partIdx, &chunkScratch, func(chunk []byte, _ int) error {
		return cb1b2ForEachFramedRecord(chunk, func(rec []byte) error {
			if err := tmp.resetAndSync(); err != nil {
				return err
			}
			mErr := scalarTbl.cb1b2MergeSpillRecord(rec, true, true, tmp.ba, tmp.va, func(gh uint64, aggIdx int, keys []Value, elem Value) error {
				var encErr error
				itemScratch, encErr = cb1b2AppendDistinctItem(itemScratch[:0], gh, aggIdx, keys, elem)
				if encErr != nil {
					return encErr
				}
				dh := cb1b2DistinctItemHash(gh, aggIdx, elem)
				sub := int(cb1b2MixHash(dh, depth+1) & (cb1b2SubSplitParts - 1))
				return frameScratch.appendFramed(distinctStore, sub, itemScratch)
			})
			if sErr := tmp.sync(); mErr == nil {
				mErr = sErr
			}
			return mErr
		})
	})
	tmp.release()
	if err != nil {
		return false, err
	}
	if err := distinctStore.DropWriterBuffers(); err != nil {
		return false, err
	}
	if err := distinctStore.SealForRead(); err != nil {
		return false, err
	}

	for sp := 0; sp < cb1b2SubSplitParts; sp++ {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if !distinctStore.HasSpilled(sp) || distinctStore.PartitionRecCount(sp) == 0 {
			distinctStore.ReleasePartition(sp)
			continue
		}
		if err := s.countDistinctSubPart(ctx, cp, distinctStore, sp, depth+1, scalarTbl); err != nil {
			distinctStore.ReleasePartition(sp)
			return false, err
		}
		distinctStore.ReleasePartition(sp)
	}
	return true, emitter.emitTable(scalarTbl)
}

func (s *cb1b2GroupBySpiller) countDistinctSubPart(
	ctx context.Context,
	cp *CompiledPlan,
	store *queryspill.Store,
	partIdx int,
	depth int,
	scalarTbl *arenaGroupTable,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	dedup, err := newCB1B2DistinctDedupSet(cp.opts.NullSemantics, s.maxMem, s.totalMem, &s.peakMem)
	if err == nil {
		tmp := newCB1B2ScratchArenas(s.maxMem, s.totalMem, &s.peakMem)
		var chunkScratch []byte
		err = store.ForEachChunk(ctx, partIdx, &chunkScratch, func(chunk []byte, _ int) error {
			return cb1b2ForEachFramedRecord(chunk, func(rec []byte) error {
				if rErr := tmp.resetAndSync(); rErr != nil {
					return rErr
				}
				gh, aggIdx, keys, elem, dErr := cb1b2DecodeDistinctItem(rec, tmp.ba, tmp.va)
				if sErr := tmp.sync(); dErr == nil {
					dErr = sErr
				}
				if dErr != nil {
					return dErr
				}
				return dedup.add(gh, aggIdx, keys, elem)
			})
		})
		tmp.release()
		if err == nil {
			numAggs := len(scalarTbl.aggSpecs)
			for _, bucket := range dedup.buckets {
				for i := range bucket {
					e := &bucket[i]
					gi := scalarTbl.cb1b2FindGroupWithHash(e.groupHash, e.keys)
					if gi >= 0 {
						scalarTbl.aggs[gi*numAggs+e.aggIdx].count++
					}
				}
			}
			dedup.release()
			return nil
		}
		dedup.release()
	}
	if !errors.Is(err, ErrMemoryLimitExceeded) || depth >= cb1b2MaxDistinctSplitDepth {
		return err
	}

	childOpen := min(s.maxOpenWriters, cb1b2SubSplitParts)
	child := cb1b2NewSpillStore(cb1b2SubSplitParts, childOpen, s.maxMem, s.totalMem, &s.peakMem, store.Dir())
	defer child.Close()

	tmp := newCB1B2ScratchArenas(s.maxMem, s.totalMem, &s.peakMem)
	var (
		chunkScratch []byte
		frameScratch = cb1b2FrameBuf{maxMem: s.maxMem, totalMem: s.totalMem, peakMem: &s.peakMem}
	)
	defer frameScratch.release()
	err = store.ForEachChunk(ctx, partIdx, &chunkScratch, func(chunk []byte, _ int) error {
		return cb1b2ForEachFramedRecord(chunk, func(rec []byte) error {
			if rErr := tmp.resetAndSync(); rErr != nil {
				return rErr
			}
			gh, aggIdx, _, elem, dErr := cb1b2DecodeDistinctItem(rec, tmp.ba, tmp.va)
			if sErr := tmp.sync(); dErr == nil {
				dErr = sErr
			}
			if dErr != nil {
				return dErr
			}
			dh := cb1b2DistinctItemHash(gh, aggIdx, elem)
			sub := int(cb1b2MixHash(dh, depth+1) & (cb1b2SubSplitParts - 1))
			return frameScratch.appendFramed(child, sub, rec)
		})
	})
	tmp.release()
	if err != nil {
		return err
	}
	if err := child.DropWriterBuffers(); err != nil {
		return err
	}
	if err := child.SealForRead(); err != nil {
		return err
	}
	for sp := 0; sp < cb1b2SubSplitParts; sp++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !child.HasSpilled(sp) || child.PartitionRecCount(sp) == 0 {
			child.ReleasePartition(sp)
			continue
		}
		if err := s.countDistinctSubPart(ctx, cp, child, sp, depth+1, scalarTbl); err != nil {
			child.ReleasePartition(sp)
			return err
		}
		child.ReleasePartition(sp)
	}
	return nil
}
