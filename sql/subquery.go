package sql

import (
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"go.mongodb.org/mongo-driver/v2/bson"
	"treedb.dev/collections"
	"treedb.dev/internal/ordinalset"
	"treedb.dev/query"
)

const defaultExtendedMaxMemoryBytes int64 = 64 << 20

type memBudget struct {
	used           int64
	limit          int64
	maxResultBytes int64
	needRawBSON    bool
}

func (b *memBudget) wantsRawBSON() bool {
	return b != nil && b.needRawBSON
}

func exprContainsIdent(e Expr) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *IdentExpr:
		return true
	case *FuncExpr:
		for _, a := range n.Args {
			if exprContainsIdent(a) {
				return true
			}
		}
		for _, ob := range n.OrderBy {
			if exprContainsIdent(ob.Expr) {
				return true
			}
		}
		for _, ob := range n.WithinGroup {
			if exprContainsIdent(ob.Expr) {
				return true
			}
		}
		return false
	case *BinaryExpr:
		return exprContainsIdent(n.Left) || exprContainsIdent(n.Right)
	case *UnaryExpr:
		return exprContainsIdent(n.Child)
	case *CastExpr:
		return exprContainsIdent(n.Expr)
	case *arrayToStringCastExpr:
		return exprContainsIdent(n.Expr)
	case *CaseExpr:
		if exprContainsIdent(n.Operand) || exprContainsIdent(n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if exprContainsIdent(w.Cond) || exprContainsIdent(w.Result) {
				return true
			}
		}
		return false
	case *InExpr:
		if exprContainsIdent(n.Child) {
			return true
		}
		for _, v := range n.List {
			if exprContainsIdent(v) {
				return true
			}
		}
		return false
	case *BetweenExpr:
		return exprContainsIdent(n.Child) || exprContainsIdent(n.Low) || exprContainsIdent(n.High)
	case *LikeExpr:
		return exprContainsIdent(n.Child) || exprContainsIdent(n.Pattern)
	case *JSONPathExpr:
		return exprContainsIdent(n.Target)
	case *ArrayExpr:
		for _, el := range n.Elements {
			if exprContainsIdent(el) {
				return true
			}
		}
		return false
	case *SubscriptExpr:
		return exprContainsIdent(n.Target) || exprContainsIdent(n.Index)
	case *WindowExpr:
		if exprContainsIdent(n.Func) {
			return true
		}
		if n.Over != nil {
			for _, p := range n.Over.PartitionBy {
				if exprContainsIdent(p) {
					return true
				}
			}
			for _, ob := range n.Over.OrderBy {
				if exprContainsIdent(ob.Expr) {
					return true
				}
			}
		}
		return false
	default:
		return false
	}
}

func exprNeedsRawBSON(e Expr) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *FuncExpr:
		if strings.EqualFold(n.Name, "JSON_EXTRACT") && len(n.Args) > 0 && exprContainsIdent(n.Args[0]) {
			return true
		}
		for _, a := range n.Args {
			if exprNeedsRawBSON(a) {
				return true
			}
		}
		for _, ob := range n.OrderBy {
			if exprNeedsRawBSON(ob.Expr) {
				return true
			}
		}
		for _, ob := range n.WithinGroup {
			if exprNeedsRawBSON(ob.Expr) {
				return true
			}
		}
		return false
	case *BinaryExpr:
		return exprNeedsRawBSON(n.Left) || exprNeedsRawBSON(n.Right)
	case *UnaryExpr:
		return exprNeedsRawBSON(n.Child)
	case *CastExpr:
		return exprNeedsRawBSON(n.Expr)
	case *arrayToStringCastExpr:
		return exprNeedsRawBSON(n.Expr)
	case *CaseExpr:
		if exprNeedsRawBSON(n.Operand) || exprNeedsRawBSON(n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if exprNeedsRawBSON(w.Cond) || exprNeedsRawBSON(w.Result) {
				return true
			}
		}
		return false
	case *InExpr:
		if exprNeedsRawBSON(n.Child) {
			return true
		}
		for _, v := range n.List {
			if exprNeedsRawBSON(v) {
				return true
			}
		}
		return false
	case *BetweenExpr:
		return exprNeedsRawBSON(n.Child) || exprNeedsRawBSON(n.Low) || exprNeedsRawBSON(n.High)
	case *LikeExpr:
		return exprNeedsRawBSON(n.Child) || exprNeedsRawBSON(n.Pattern)
	case *JSONPathExpr:
		return exprNeedsRawBSON(n.Target)
	case *ArrayExpr:
		for _, el := range n.Elements {
			if exprNeedsRawBSON(el) {
				return true
			}
		}
		return false
	case *SubscriptExpr:
		return exprNeedsRawBSON(n.Target) || exprNeedsRawBSON(n.Index)
	case *WindowExpr:
		if exprNeedsRawBSON(n.Func) {
			return true
		}
		if n.Over != nil {
			for _, p := range n.Over.PartitionBy {
				if exprNeedsRawBSON(p) {
					return true
				}
			}
			for _, ob := range n.Over.OrderBy {
				if exprNeedsRawBSON(ob.Expr) {
					return true
				}
			}
		}
		return false
	case *SubqueryExpr:
		return selectStmtNeedsRawBSON(n.Query)
	case *ExistsExpr:
		return selectStmtNeedsRawBSON(n.Query)
	case *InSubqueryExpr:
		return exprNeedsRawBSON(n.Child) || selectStmtNeedsRawBSON(n.Query)
	default:
		return false
	}
}

func selectItemsNeedRawBSON(items []SelectItem) bool {
	for _, it := range items {
		if exprNeedsRawBSON(it.Expr) {
			return true
		}
	}
	return false
}

func tableFuncNeedsRawBSON(tf *TableFunc) bool {
	if tf == nil {
		return false
	}
	for _, a := range tf.Args {
		if exprNeedsRawBSON(a) {
			return true
		}
	}
	if jt := tf.JSONTable; jt != nil {
		if exprNeedsRawBSON(jt.CtxExpr) || exprNeedsRawBSON(jt.PathExpr) {
			return true
		}
		for _, ve := range jt.VarExprs {
			if exprNeedsRawBSON(ve) {
				return true
			}
		}
		for _, col := range jt.Cols {
			if exprNeedsRawBSON(col.EmpDefExpr) || exprNeedsRawBSON(col.ErrDefExpr) {
				return true
			}
		}
	}
	return false
}

func tableRefNeedsRawBSON(ref *TableRef) bool {
	if ref == nil {
		return false
	}
	if selectStmtNeedsRawBSON(ref.Subquery) {
		return true
	}
	return tableFuncNeedsRawBSON(ref.TableFunc)
}

func joinClauseNeedsRawBSON(j *JoinClause) bool {
	if j == nil {
		return false
	}
	if exprNeedsRawBSON(j.OnExpr) || selectStmtNeedsRawBSON(j.Subquery) {
		return true
	}
	return tableFuncNeedsRawBSON(j.TableFunc)
}

func selectStmtNeedsRawBSON(s *SelectStmt) bool {
	if s == nil {
		return false
	}
	for _, cte := range s.With {
		if selectStmtNeedsRawBSON(cte.Query) {
			return true
		}
	}
	if selectItemsNeedRawBSON(s.Select) || exprNeedsRawBSON(s.Where) || exprNeedsRawBSON(s.Having) {
		return true
	}
	for _, g := range s.GroupBy {
		if exprNeedsRawBSON(g) {
			return true
		}
	}
	for _, ob := range s.OrderBy {
		if exprNeedsRawBSON(ob.Expr) {
			return true
		}
	}
	if tableRefNeedsRawBSON(&s.From) {
		return true
	}
	if joinClauseNeedsRawBSON(s.Join) {
		return true
	}
	for _, j := range s.ExtraJoins {
		if joinClauseNeedsRawBSON(j) {
			return true
		}
	}
	for _, vr := range s.Values {
		for _, e := range vr {
			if exprNeedsRawBSON(e) {
				return true
			}
		}
	}
	if s.recursive != nil && selectStmtNeedsRawBSON(s.recursive.term) {
		return true
	}
	for _, br := range s.SetOpQueries() {
		if selectStmtNeedsRawBSON(br) {
			return true
		}
	}
	return false
}

func dmlNeedsRawBSON(assignments []Assignment, where Expr, returning []SelectItem) bool {
	for _, a := range assignments {
		if exprNeedsRawBSON(a.Value) {
			return true
		}
	}
	return exprNeedsRawBSON(where) || selectItemsNeedRawBSON(returning)
}

// canPreallocValuesSlab reports whether eagerly allocating rows*cols query.Value
// slots fits within the remaining query memory budget and hard cell cap.
func (b *memBudget) canPreallocValuesSlab(rows, cols int) bool {
	return b.canPreallocBytes(rows, cols, int64(unsafe.Sizeof(query.Value{})))
}

// canPreallocUpdateOpsSlab reports whether eagerly allocating rows*assigns
// compiledUpdateOp slots fits within the remaining query memory budget.
func (b *memBudget) canPreallocUpdateOpsSlab(rows, assigns int) bool {
	return b.canPreallocBytes(rows, assigns, int64(unsafe.Sizeof(compiledUpdateOp{})))
}

// canPreallocBytes reports whether eagerly allocating rows*cols elements of
// elemBytes fits within the remaining query memory budget and hard cell cap.
func (b *memBudget) canPreallocBytes(rows, cols int, elemBytes int64) bool {
	if rows <= 0 || cols <= 0 || elemBytes <= 0 || rows > (1<<24)/cols {
		return false
	}
	if b == nil || b.limit <= 0 {
		return true
	}
	cells := int64(rows) * int64(cols)
	if cells > math.MaxInt64/elemBytes {
		return false
	}
	est := cells * elemBytes
	return b.used <= b.limit-est
}

func newMemBudget(opts query.QueryOptions) *memBudget {
	limit := opts.MaxMemoryBytes
	if limit <= 0 {
		limit = defaultExtendedMaxMemoryBytes
	}
	return &memBudget{
		limit:          limit,
		maxResultBytes: opts.MaxResultBytes,
	}
}

func estimateValueBytes(v query.Value) int64 {
	base := int64(unsafe.Sizeof(query.Value{}))
	switch v.Kind {
	case query.KindString, query.KindBytes:
		return base + int64(len(v.Bytes))
	case query.KindArray, query.KindObject:
		n := int64(base)
		for _, e := range v.Elems {
			n += estimateValueBytes(e)
		}
		return n
	default:
		return base
	}
}

func estimateRowBytes(vals []query.Value) int64 {
	var delta int64 = 24
	for _, v := range vals {
		delta += estimateValueBytes(v)
	}
	return delta
}

func estimateValueDynamicBytes(v query.Value) int64 {
	switch v.Kind {
	case query.KindString, query.KindBytes:
		return int64(len(v.Bytes))
	case query.KindArray, query.KindObject:
		var n int64
		for _, e := range v.Elems {
			n += estimateValueBytes(e)
		}
		return n
	default:
		return 0
	}
}

// estimateRowDynamicBytes returns a row's slice-header plus dynamic payload
// bytes (Bytes/Elems), excluding the top-level len(vals)*sizeof(query.Value)
// slots when those slots were already charged upfront on a preallocated slab.
func estimateRowDynamicBytes(vals []query.Value) int64 {
	var delta int64 = 24
	for _, v := range vals {
		delta += estimateValueDynamicBytes(v)
	}
	return delta
}

func (b *memBudget) addBytes(delta int64) error {
	if b == nil || b.limit <= 0 {
		return nil
	}
	b.used += delta
	if b.used > b.limit {
		return fmt.Errorf("%w: query memory limit exceeded (%d > %d bytes)", query.ErrMemoryLimitExceeded, b.used, b.limit)
	}
	return nil
}

func (b *memBudget) addValues(vals []query.Value) error {
	if b == nil || b.limit <= 0 {
		return nil
	}
	return b.addBytes(estimateRowBytes(vals))
}

func (b *memBudget) releaseBytes(delta int64) {
	if b == nil || delta <= 0 {
		return
	}
	if delta >= b.used {
		b.used = 0
	} else {
		b.used -= delta
	}
}

func (b *memBudget) checkResultRows(rows [][]query.Value) error {
	if b == nil || b.maxResultBytes <= 0 {
		return nil
	}
	var total int64
	for _, row := range rows {
		total += estimateRowBytes(row)
		if total > b.maxResultBytes {
			return fmt.Errorf("%w: query result limit exceeded (%d > %d bytes)", query.ErrMemoryLimitExceeded, total, b.maxResultBytes)
		}
	}
	return nil
}

// Bounded power-of-two size-classed sync.Pool fronted by a bounded GC-surviving
// strong freelist for transient []query.Value batch slabs (16 .. 65536 values).
// Allocations above maxPooledValuesSlabLen stay unpooled. Every returned slab
// is cleared across its used prefix (falling back to full capacity if usedLen
// is out of range) before pooling. Returned slices are 3-index capped to
// [:n:n] so callers cannot write past usedLen, ensuring GC never retains dead
// string/byte/elem references and subsequent queries never observe stale values.
const (
	minPooledValuesSlabShift = 4                             // 16 values
	maxPooledValuesSlabShift = 16                            // 65536 values
	maxPooledValuesSlabLen   = 1 << maxPooledValuesSlabShift // 65536 values
	valuesSlabPoolCount      = maxPooledValuesSlabShift - minPooledValuesSlabShift + 1

	valuesSlabStrongMaxBytes    int64 = 32 << 20
	valuesSlabStrongMaxPerClass       = 4
	valuesSlabElemByteSize            = int64(unsafe.Sizeof(query.Value{}))
)

type pooledValuesSlab struct {
	buf      []query.Value
	classIdx uint8
	// usedLen tracks the exact slice length returned by getPooledValuesSlab.
	// Returned slices are 3-index capped to [:n:n] so callers cannot write past
	// usedLen, allowing putPooledValuesSlab to clear only full[:usedLen]
	// (falling back to full classCap if usedLen <= 0 || usedLen > classCap).
	usedLen    int
	budget     *memBudget
	slackBytes int64
}

var valuesSlabPools [valuesSlabPoolCount]sync.Pool

// valuesSlabStrongPools is a bounded, GC-surviving strong freelist fronting
// valuesSlabPools so large VALUES slabs are not dropped on every GC cycle.
//
// mu is a leaf mutex held only for a slice pop/push (no allocations beyond the
// one-time bin growth to valuesSlabStrongMaxPerClass, no nested locks, never
// held during clear or memBudget.releaseBytes).
type valuesSlabStrongPools struct {
	mu         sync.Mutex
	bins       [valuesSlabPoolCount][]*pooledValuesSlab
	totalBytes int64
	maxBytes   int64 // zero defaults to valuesSlabStrongMaxBytes
}

var valuesSlabStrong valuesSlabStrongPools

func (p *valuesSlabStrongPools) maxCapBytes() int64 {
	if p.maxBytes > 0 {
		return p.maxBytes
	}
	return valuesSlabStrongMaxBytes
}

func (p *valuesSlabStrongPools) get(classIdx, classCap int) *pooledValuesSlab {
	if classIdx < 0 || classIdx >= len(p.bins) || classCap != 1<<(minPooledValuesSlabShift+classIdx) {
		return nil
	}
	sz := int64(classCap) * valuesSlabElemByteSize
	if sz <= 0 || sz > p.maxCapBytes() {
		return nil
	}
	p.mu.Lock()
	bin := p.bins[classIdx]
	n := len(bin)
	if n == 0 {
		p.mu.Unlock()
		return nil
	}
	h := bin[n-1]
	bin[n-1] = nil
	p.bins[classIdx] = bin[:n-1]
	p.totalBytes -= sz
	p.mu.Unlock()
	if h != nil && cap(h.buf) == classCap && int(h.classIdx) == classIdx && h.budget == nil && h.slackBytes == 0 {
		return h
	}
	return nil
}

func (p *valuesSlabStrongPools) put(classIdx, classCap int, h *pooledValuesSlab) bool {
	if h == nil || classIdx < 0 || classIdx >= len(p.bins) || classCap != 1<<(minPooledValuesSlabShift+classIdx) {
		return false
	}
	if cap(h.buf) != classCap || int(h.classIdx) != classIdx || h.budget != nil || h.slackBytes != 0 {
		return false
	}
	sz := int64(classCap) * valuesSlabElemByteSize
	maxBytes := p.maxCapBytes()
	if sz <= 0 || sz > maxBytes {
		return false
	}
	p.mu.Lock()
	bin := p.bins[classIdx]
	if len(bin) >= valuesSlabStrongMaxPerClass || sz > maxBytes-p.totalBytes {
		p.mu.Unlock()
		return false
	}
	p.bins[classIdx] = append(bin, h)
	p.totalBytes += sz
	p.mu.Unlock()
	return true
}

func valuesSlabPoolClass(n int) (classIdx int, classCap int, ok bool) {
	if n <= 0 || n > maxPooledValuesSlabLen {
		return 0, 0, false
	}
	if n <= (1 << minPooledValuesSlabShift) {
		return 0, 1 << minPooledValuesSlabShift, true
	}
	shift := bits.Len(uint(n - 1))
	return shift - minPooledValuesSlabShift, 1 << shift, true
}

func getPooledValuesSlab(n int) ([]query.Value, *pooledValuesSlab) {
	if n <= 0 {
		return nil, nil
	}
	classIdx, classCap, ok := valuesSlabPoolClass(n)
	if !ok {
		return make([]query.Value, n), nil
	}
	if h := valuesSlabStrong.get(classIdx, classCap); h != nil {
		h.usedLen = n
		return h.buf[:n:n], h
	}
	if v := valuesSlabPools[classIdx].Get(); v != nil {
		if h, valid := v.(*pooledValuesSlab); valid && cap(h.buf) == classCap && int(h.classIdx) == classIdx {
			h.usedLen = n
			return h.buf[:n:n], h
		}
	}
	buf := make([]query.Value, classCap)
	h := &pooledValuesSlab{
		buf:      buf,
		classIdx: uint8(classIdx),
		usedLen:  n,
	}
	return buf[:n:n], h
}

// acquireValuesSlabForBudget acquires a []query.Value slab for rows*cols
// elements while respecting b's memory budget:
//   - If the requested rows*cols cells do not fit in b, returns (nil, nil).
//   - If the rounded power-of-two pool class (including unused class slack and
//     per-row slice headers) fits in b, borrows a pooled slab and charges the
//     unused class slack to b until putPooledValuesSlab releases it.
//   - If only the requested rows*cols cells fit (not the larger pool class),
//     falls back to an exact-size unpooled allocation (handle == nil).
func acquireValuesSlabForBudget(b *memBudget, rows, cols int) ([]query.Value, *pooledValuesSlab) {
	if !b.canPreallocValuesSlab(rows, cols) {
		return nil, nil
	}
	n := rows * cols
	_, classCap, ok := valuesSlabPoolClass(n)
	if !ok {
		return make([]query.Value, n), nil
	}
	valBytes := int64(unsafe.Sizeof(query.Value{}))
	if b != nil && b.limit > 0 {
		// Ensure the full rounded class capacity (plus row slice headers) fits
		// in the remaining budget before leasing a larger size class; otherwise
		// fall back to exact-size unpooled allocation so rounding never exceeds
		// MaxMemoryBytes or spuriously rejects a query whose exact rows fit.
		if !b.canPreallocValuesSlab(classCap, 1) {
			return make([]query.Value, n), nil
		}
		headerBytes := int64(rows) * 24
		classBytes := int64(classCap) * valBytes
		if headerBytes > math.MaxInt64-classBytes || b.used > b.limit-(classBytes+headerBytes) {
			return make([]query.Value, n), nil
		}
	}
	slab, handle := getPooledValuesSlab(n)
	if handle != nil && b != nil && b.limit > 0 && classCap > n {
		slackBytes := int64(classCap-n) * valBytes
		b.used += slackBytes
		handle.budget = b
		handle.slackBytes = slackBytes
	}
	return slab, handle
}

func putPooledValuesSlab(h *pooledValuesSlab) {
	if h == nil || cap(h.buf) == 0 {
		return
	}
	if h.budget != nil && h.slackBytes > 0 {
		h.budget.releaseBytes(h.slackBytes)
	}
	h.budget = nil
	h.slackBytes = 0
	idx := int(h.classIdx)
	if idx >= len(valuesSlabPools) {
		return
	}
	classCap := 1 << (minPooledValuesSlabShift + idx)
	if cap(h.buf) != classCap {
		return
	}
	full := h.buf[:classCap:classCap]
	clearLen := h.usedLen
	if clearLen <= 0 || clearLen > classCap {
		clearLen = classCap
	}
	clear(full[:clearLen])
	h.usedLen = 0
	h.buf = full
	if valuesSlabStrong.put(idx, classCap, h) {
		return
	}
	valuesSlabPools[idx].Put(h)
}

// Bounded power-of-two size-classed sync.Pool for transient [][]query.Value row
// slices (16 .. 4096 rows) owned by non-escaping memTables (e.g. multi-DML PK
// point-load and joined tables). Returned slices are cleared across their full
// capacity before Put so GC never retains dead row slices.
const (
	minPooledMemTableRowsShift = 4                               // 16 rows
	maxPooledMemTableRowsShift = 12                              // 4096 rows
	maxPooledMemTableRowsCap   = 1 << maxPooledMemTableRowsShift // 4096 rows
	memTableRowsPoolCount      = maxPooledMemTableRowsShift - minPooledMemTableRowsShift + 1
)

var memTableRowsPools [memTableRowsPoolCount]sync.Pool

func memTableRowsPoolClass(n int) (classIdx int, classCap int, ok bool) {
	if n <= 0 || n > maxPooledMemTableRowsCap {
		return 0, 0, false
	}
	if n <= (1 << minPooledMemTableRowsShift) {
		return 0, 1 << minPooledMemTableRowsShift, true
	}
	shift := bits.Len(uint(n - 1))
	return shift - minPooledMemTableRowsShift, 1 << shift, true
}

func getPooledMemTableRows(n int) ([][]query.Value, *[][]query.Value) {
	if n <= 0 {
		return nil, nil
	}
	classIdx, classCap, ok := memTableRowsPoolClass(n)
	if !ok {
		return make([][]query.Value, 0, n), nil
	}
	if v := memTableRowsPools[classIdx].Get(); v != nil {
		if h, valid := v.(*[][]query.Value); valid && cap(*h) == classCap {
			*h = (*h)[:0]
			return *h, h
		}
	}
	s := make([][]query.Value, 0, classCap)
	h := &s
	return s, h
}

func putPooledMemTableRows(h *[][]query.Value) {
	if h == nil || cap(*h) == 0 {
		return
	}
	c := cap(*h)
	classIdx, classCap, ok := memTableRowsPoolClass(c)
	if !ok || c != classCap {
		return
	}
	full := (*h)[:classCap:classCap]
	clear(full)
	*h = full[:0]
	memTableRowsPools[classIdx].Put(h)
}

// Bounded size-classed sync.Pool for 4 KiB / 16 KiB / 64 KiB byte chunks used
// to pack copied IDs and scalar byte/string values in non-escaping multi-DML
// point loads. Lifetime is managed explicitly via releaseOwnedIDChunks() /
// multiDMLJoinResult.releaseIDChunks() (NEVER inside releaseOwnedSlab()).
const (
	idChunkPoolClass4K  = 4 << 10  // 4 KiB
	idChunkPoolClass16K = 16 << 10 // 16 KiB
	idChunkPoolClass64K = 64 << 10 // 64 KiB
)

var idChunkPools [3]sync.Pool

func idChunkPoolClass(n int) (classIdx int, classCap int, ok bool) {
	switch {
	case n <= 0 || n > idChunkPoolClass64K:
		return 0, 0, false
	case n <= idChunkPoolClass4K:
		return 0, idChunkPoolClass4K, true
	case n <= idChunkPoolClass16K:
		return 1, idChunkPoolClass16K, true
	default:
		return 2, idChunkPoolClass64K, true
	}
}

func getPooledIDChunk(chunkCap int) ([]byte, *[]byte) {
	classIdx, classCap, ok := idChunkPoolClass(chunkCap)
	if !ok {
		return make([]byte, 0, chunkCap), nil
	}
	if v := idChunkPools[classIdx].Get(); v != nil {
		if h, valid := v.(*[]byte); valid && cap(*h) == classCap {
			*h = (*h)[:0]
			return *h, h
		}
	}
	b := make([]byte, 0, classCap)
	h := &b
	return b, h
}

func putPooledIDChunk(h *[]byte) {
	if h == nil || cap(*h) == 0 {
		return
	}
	c := cap(*h)
	classIdx, classCap, ok := idChunkPoolClass(c)
	if !ok || c != classCap {
		return
	}
	*h = (*h)[:0]
	idChunkPools[classIdx].Put(h)
}

func putPooledIDChunks(chunks []*[]byte) {
	for i, h := range chunks {
		putPooledIDChunk(h)
		chunks[i] = nil
	}
}

// memTable is a bounded in-memory relational table used for CTEs, derived tables,
// views, subqueries, RIGHT/FULL joins, and window function evaluation.
type memTable struct {
	columns               []string
	populateCols          []bool               // fields with PostgreSQL identifier folding
	recordSlots           map[recordColumn]int // source and field are distinct, even when either contains dots
	hidden                []bool               // optional per-column flag; hidden columns are omitted from SELECT *
	syntheticDocCols      []bool               // optional per-column flag; marks synthetic collection _doc slots independent of SELECT * visibility
	syntheticDocSlots     map[string]int       // maps source prefix ("" / alias / tableName) -> synthetic raw-doc slot index, outside colIndex
	syntheticBSONDocSlots map[string]int       // maps source prefix ("" / alias / tableName) -> hidden typed BSON object slot index, outside colIndex
	docBackedCols         []bool               // optional per-column flag; marks columns originating from a physical document/collection scan (opaque strings)
	asPGArrayCols         []bool               // optional per-column flag; columns backed by SQL array types format in PG array text
	asJSONBCols           []bool               // optional per-column flag; columns backed by JSONB expressions/columns
	decodedJSONCols       []bool               // optional per-column flag; columns carrying decoded JSON values (excludes CAST(... AS JSONB) text)
	colIndex              map[string]int       // maps column names and alias.col names -> slot index
	unnestAliasSlots      map[string]int       // explicit UNNEST output aliases that shadow earlier source columns
	qualIndex             map[recordColumn]int // exact (source, field) -> slot index so x."a.b" and "x.a".b never collide
	schemaQualSources     map[string]bool      // schema-qualified relation names (e.g. "s.t") distinct from quoted aliases like "l.payload"
	rootAliases           map[string]bool      // table names/aliases that act as JSON document roots (e.g. t->'x')
	hasDeclaredDocCol     bool                 // true when a source collection declares a column literally named "doc"
	docRootIsDeclaredCol  bool                 // true when a table that declares column "doc" is itself named/aliased "doc"
	explicitDocRootAlias  bool                 // true when a joined/explicit `AS doc` alias belongs to a source without a declared "doc" column
	// Declared scalar types retained for ARRAY_TO_STRING constructors.
	scalarTypes       []string // Also retains explicit array cast types for ARRAY_TO_STRING, independent of result format.
	dbTypes           []string // Exact canonical SQL type names (e.g. "UBIGINT") where scalarTypes is lossy.
	quantifiedTargets map[int]string
	databaseName      string
	catalogCtx        context.Context
	sessionLookup     func(string) (string, bool)
	rows              [][]query.Value
	rawDocs           [][]byte          // optional raw document bytes aligned 1:1 with rows (backed by pooledIDChunks; NOT freed by releaseOwnedSlab())
	pooledSlab        *pooledValuesSlab // non-nil only when this memTable exclusively owns a pooled []query.Value backing slab
	pooledRows        *[][]query.Value  // non-nil only when this memTable exclusively owns a pooled [][]query.Value row slice
	pooledRawDocs     *[][]byte         // non-nil only when this memTable exclusively owns a pooled [][]byte rawDocs slice
	pooledIDChunks    []*[]byte         // non-nil only when this memTable owns pooled id/value byte chunks; NOT released by releaseOwnedSlab()
}

// releaseOwnedSlab clears and returns this memTable's exclusively owned pooled
// []query.Value backing slab and pooled [][]query.Value row slice (if any) and
// detaches t.rows. Callers MUST invoke this only after all references to t.rows
// and its row slices are unreachable.
//
// NOTE: This method intentionally does NOT release t.pooledIDChunks because
// callers such as evalMultiDMLJoin release targetTbl's row slab/slice while
// downstream matchedIDs and copied query.Value.Bytes still reference bytes
// inside those chunks. Use releaseOwnedIDChunks() explicitly for chunk cleanup.
func (t *memTable) releaseOwnedSlab() {
	if t == nil {
		return
	}
	hadOwned := false
	if t.pooledSlab != nil {
		h := t.pooledSlab
		t.pooledSlab = nil
		putPooledValuesSlab(h)
		hadOwned = true
	}
	if t.pooledRows != nil {
		r := t.pooledRows
		t.pooledRows = nil
		putPooledMemTableRows(r)
		hadOwned = true
	}
	if t.pooledRawDocs != nil {
		rd := t.pooledRawDocs
		t.pooledRawDocs = nil
		t.rawDocs = nil
		putPooledMatchedIDs(rd)
	}
	if hadOwned {
		t.rows = nil
	}
}

// releaseOwnedIDChunks returns any pooled byte chunks owned by this memTable.
// Callers MUST invoke this only after all references to bytes copied into these
// chunks (e.g. matchedIDs and query.Value.Bytes) are unreachable.
func (t *memTable) releaseOwnedIDChunks() {
	if t == nil || len(t.pooledIDChunks) == 0 {
		return
	}
	chunks := t.pooledIDChunks
	t.pooledIDChunks = nil
	putPooledIDChunks(chunks)
}

// detachPooledSlabToExact copies t.rows into an exact-size unpooled
// []query.Value backing slice and immediately returns t.pooledSlab to the pool,
// refunding any charged pool-class slack bytes on its budget. Returns the
// number of slack bytes refunded.
func (t *memTable) detachPooledSlabToExact() int64 {
	if t == nil || t.pooledSlab == nil {
		return 0
	}
	slack := t.pooledSlab.slackBytes
	if len(t.rows) > 0 {
		totalCells := 0
		for _, r := range t.rows {
			totalCells += len(r)
		}
		exact := make([]query.Value, totalCells)
		pos := 0
		for i, r := range t.rows {
			n := len(r)
			dst := exact[pos : pos+n : pos+n]
			copy(dst, r)
			t.rows[i] = dst
			pos += n
		}
	}
	h := t.pooledSlab
	t.pooledSlab = nil
	putPooledValuesSlab(h)
	return slack
}

func (t *memTable) isHidden(colIdx int) bool {
	return colIdx >= 0 && colIdx < len(t.hidden) && t.hidden[colIdx]
}

func (t *memTable) isPGArray(colIdx int) bool {
	return colIdx >= 0 && colIdx < len(t.asPGArrayCols) && t.asPGArrayCols[colIdx]
}

func (t *memTable) isJSONB(colIdx int) bool {
	return colIdx >= 0 && colIdx < len(t.asJSONBCols) && t.asJSONBCols[colIdx]
}

func (t *memTable) isDecodedJSON(colIdx int) bool {
	if colIdx < 0 {
		return false
	}
	if colIdx < len(t.decodedJSONCols) && t.decodedJSONCols[colIdx] {
		return true
	}
	return colIdx < len(t.dbTypes) && isJSONScalarSQLType(t.dbTypes[colIdx])
}

func (t *memTable) isDecodedJSONIdent(id *IdentExpr) bool {
	if t == nil || id == nil {
		return false
	}
	slot, _, ok := t.resolveIdent(id)
	return ok && t.isDecodedJSON(slot)
}

func selectHasMixedJSON(sel *SelectStmt, meta collections.CollectionMeta) bool {
	return selectHasMixedJSONWithLookup(sel, meta, nil)
}

func selectHasMixedJSONWithLookup(
	sel *SelectStmt,
	meta collections.CollectionMeta,
	lookupMeta func(name string) (collections.CollectionMeta, bool),
) bool {
	if sel == nil || len(sel.Select) == 0 {
		return false
	}
	type jsonSrc struct {
		name     string
		bareName string
		alias    string
		meta     collections.CollectionMeta
		resolved bool
	}
	matchJSON := func(m collections.CollectionMeta, id *IdentExpr, colIdx int) (bool, bool) {
		if schema := m.Options.RowSchema; schema != nil {
			if col, ok := rowSchemaColumnByName(schema, id.Parts[colIdx]); ok {
				return col.Type == collections.RowColJSON && col.ArrayElementType == "", true
			}
		}
		if dc := m.Options.DocumentConstraints; dc != nil {
			quoted := len(id.quotedParts) > colIdx && id.quotedParts[colIdx]
			field := resolveDocAssignmentColumn(dc, id.Parts[colIdx], quoted)
			if col, _, ok := docConstraintsColumnByName(dc, field); ok {
				return col.Type == collections.RowColJSON && col.ToRowColumnDef().ArrayElementType == "", true
			}
		}
		return false, false
	}
	var srcBuf [4]jsonSrc
	srcs := srcBuf[:0]
	addSrc := func(name, alias string, m collections.CollectionMeta, resolved bool) {
		srcs = append(srcs, jsonSrc{
			name:     name,
			bareName: bareTableQualifier(name),
			alias:    alias,
			meta:     m,
			resolved: resolved,
		})
	}
	addSrc(sel.From.Name, sel.From.Alias, meta, true)
	addJoin := func(j *JoinClause) {
		if j == nil {
			return
		}
		if j.Table != "" && lookupMeta != nil {
			if jm, ok := lookupMeta(j.Table); ok {
				addSrc(j.Table, j.Alias, jm, true)
				return
			}
		}
		addSrc(j.Table, j.Alias, collections.CollectionMeta{}, false)
	}
	addJoin(sel.Join)
	for _, j := range sel.ExtraJoins {
		addJoin(j)
	}
	identIsJSON := func(id *IdentExpr) bool {
		if id == nil || len(id.Parts) == 0 {
			return false
		}
		if len(id.Parts) >= 2 {
			qual := id.Parts[0]
			for _, s := range srcs {
				if (s.name != "" && strings.EqualFold(qual, s.name)) ||
					(s.bareName != "" && strings.EqualFold(qual, s.bareName)) ||
					(s.alias != "" && strings.EqualFold(qual, s.alias)) {
					if !s.resolved {
						return true
					}
					if isJSON, found := matchJSON(s.meta, id, 1); found {
						return isJSON
					}
				}
			}
		}
		for _, s := range srcs {
			if !s.resolved {
				return true
			}
			if isJSON, found := matchJSON(s.meta, id, 0); found {
				return isJSON
			}
		}
		return false
	}
	for _, item := range sel.Select {
		if !item.Star && exprHasMixedJSON(item.Expr, identIsJSON) {
			return true
		}
	}
	return false
}

func (t *memTable) isPopulateCol(slot int) bool {
	return slot >= 0 && slot < len(t.populateCols) && t.populateCols[slot]
}

type recordColumn struct{ source, field string }

// Only populated records need a component-aware index. Rebuild it on alias
// changes and translate ordinals on joins, retaining prior join qualifiers.
func (t *memTable) recordIndex(alias, table string) map[recordColumn]int {
	if len(t.populateCols) == 0 {
		return nil
	}
	idx := make(map[recordColumn]int)
	for i, c := range t.columns {
		if !t.isPopulateCol(i) {
			continue
		}
		for _, source := range []string{"", alias, table} {
			key := recordColumn{source, c}
			if _, exists := idx[key]; !exists {
				idx[key] = i
			}
		}
	}
	return idx
}

func joinRecordIndexes(left, right *memTable) map[recordColumn]int {
	if len(left.recordSlots)+len(right.recordSlots) == 0 {
		return nil
	}
	idx := make(map[recordColumn]int, len(left.recordSlots)+len(right.recordSlots))
	for key, i := range left.recordSlots {
		idx[key] = i
	}
	for key, i := range right.recordSlots {
		if _, ok := idx[key]; !ok {
			idx[key] = len(left.columns) + i
		}
	}
	return idx
}

func (t *memTable) resolveIdentParts(id *IdentExpr) (int, []string, bool) {
	if id == nil || len(id.Parts) == 0 {
		return -1, nil, false
	}
	if len(t.populateCols) == 0 {
		return t.resolveIdentPartsExact(id)
	}
	if slot, subParts, ok := t.resolveIdentPartsExact(id); ok && !t.isPopulateCol(slot) {
		return slot, subParts, true
	}
	slot, subPath, ok := t.resolveIdent(id)
	if !ok {
		return -1, nil, false
	}
	if subPath == "" {
		return slot, nil, true
	}
	return slot, strings.Split(subPath, "."), true
}

func (t *memTable) resolveIdentPartsExact(id *IdentExpr) (int, []string, bool) {
	if id == nil || len(id.Parts) == 0 {
		return -1, nil, false
	}
	if len(id.Parts) == 1 {
		name := id.Parts[0]
		if slot, ok := t.unnestAliasSlots[name]; ok {
			return slot, nil, true
		}
		colIdxSlot, hasColIdx := t.colIndex[name]
		for i, c := range t.columns {
			if c == name && !t.isSyntheticRawDocCol(i) {
				if !hasColIdx || i < colIdxSlot {
					return i, nil, true
				}
				break
			}
		}
		if hasColIdx {
			return colIdxSlot, nil, true
		}
		if strings.ContainsRune(name, '.') {
			if docSlot, hasSyn := t.resolveSyntheticDocSlot(""); hasSyn {
				if slot, subPath, ok := t.resolvePath(name); ok {
					if subPath == "" {
						return slot, nil, true
					}
					return slot, strings.Split(subPath, "."), true
				}
				return docSlot, strings.Split(name, "."), true
			}
		}
		if t.rootAliases[name] {
			if docSlot, ok := t.resolveSyntheticDocSlot(name); ok {
				return docSlot, nil, true
			}
			if docSlot, ok := t.colIndex[name+"._doc"]; ok {
				return docSlot, nil, true
			}
		}
		return -1, nil, false
	}
	if len(t.qualIndex) > 0 {
		if len(id.Parts) == 2 {
			if slot, exists := t.qualIndex[recordColumn{source: id.Parts[0], field: id.Parts[1]}]; exists {
				return slot, nil, true
			}
		} else {
			if t.schemaQualSources[id.Parts[0]+"."+id.Parts[1]] {
				if slot, exists := t.qualIndex[recordColumn{source: id.Parts[0] + "." + id.Parts[1], field: id.Parts[2]}]; exists {
					if len(id.Parts) == 3 {
						return slot, nil, true
					}
					return slot, id.Parts[3:], true
				}
			}
			if strings.EqualFold(id.Parts[0], "public") && !t.rootAliases[id.Parts[0]] && !t.rootAliases["public"] {
				if slot, subParts, ok := t.resolveIdentPartsExact(&IdentExpr{Parts: id.Parts[1:]}); ok {
					return slot, subParts, true
				}
			}
			if slot, exists := t.qualIndex[recordColumn{source: id.Parts[0], field: id.Parts[1]}]; exists {
				return slot, id.Parts[2:], true
			}
		}
	} else {
		if slot, exists := t.colIndex[id.Path()]; exists {
			return slot, nil, true
		}
		if len(id.Parts) > 2 {
			if strings.EqualFold(id.Parts[0], "public") && !t.rootAliases[id.Parts[0]] && !t.rootAliases["public"] {
				if slot, subParts, ok := t.resolveIdentPartsExact(&IdentExpr{Parts: id.Parts[1:]}); ok {
					return slot, subParts, true
				}
			}
			if slot, exists := t.colIndex[id.Parts[0]+"."+id.Parts[1]]; exists {
				return slot, id.Parts[2:], true
			}
		}
	}
	if len(id.Parts) >= 3 {
		if src := id.Parts[0] + "." + id.Parts[1]; t.schemaQualSources[src] && t.rootAliases[src] {
			parts := id.Parts[2:]
			if len(parts) == 1 && strings.ContainsRune(parts[0], '.') {
				segs := strings.Split(parts[0], ".")
				if len(t.qualIndex) > 0 {
					if slot, exists := t.qualIndex[recordColumn{source: src, field: segs[0]}]; exists {
						return slot, segs[1:], true
					}
				} else if slot, exists := t.colIndex[src+"."+segs[0]]; exists {
					return slot, segs[1:], true
				}
				parts = segs
			}
			if docSlot, ok := t.resolveSyntheticDocSlot(src); ok {
				return docSlot, parts, true
			}
			if docSlot, exists := t.colIndex[src+"._doc"]; exists {
				return docSlot, parts, true
			}
			return -1, nil, false
		}
	}
	if t.rootAliases[id.Parts[0]] {
		parts := id.Parts[1:]
		if len(parts) == 1 && strings.ContainsRune(parts[0], '.') {
			segs := strings.Split(parts[0], ".")
			if len(t.qualIndex) > 0 {
				if slot, exists := t.qualIndex[recordColumn{source: id.Parts[0], field: segs[0]}]; exists {
					return slot, segs[1:], true
				}
			} else if slot, exists := t.colIndex[id.Parts[0]+"."+segs[0]]; exists {
				return slot, segs[1:], true
			}
			parts = segs
		}
		if docSlot, ok := t.resolveSyntheticDocSlot(id.Parts[0]); ok {
			return docSlot, parts, true
		}
		if docSlot, exists := t.colIndex[id.Parts[0]+"._doc"]; exists {
			return docSlot, parts, true
		}
		return -1, nil, false
	}
	if slot, exists := t.colIndex[id.Parts[0]]; exists {
		return slot, id.Parts[1:], true
	}
	if len(id.Parts) == 2 && strings.EqualFold(id.Parts[0], "public") && !t.rootAliases[id.Parts[0]] && !t.rootAliases["public"] && t.rootAliases[id.Parts[1]] {
		if docSlot, ok := t.resolveSyntheticDocSlot(id.Parts[1]); ok {
			return docSlot, nil, true
		}
		if docSlot, ok := t.colIndex[id.Parts[1]+"._doc"]; ok {
			return docSlot, nil, true
		}
	}
	return -1, nil, false
}

func (t *memTable) hasVisibleSource(src string) bool {
	if t == nil || src == "" {
		return false
	}
	if t.rootAliases[src] {
		return true
	}
	for rc := range t.qualIndex {
		if rc.source == src {
			return true
		}
	}
	prefix := src + "."
	for k, slot := range t.colIndex {
		if strings.HasPrefix(k, prefix) && slot >= 0 && slot < len(t.columns) && t.columns[slot] != k {
			return true
		}
	}
	return false
}

// resolveUnnestIdentParts binds an UNNEST identifier while strictly preserving
// parser component boundaries (never splitting a quoted component like "a.b"
// on '.' and never confusing a flattened qualified colIndex entry with a literal
// column name).
func (t *memTable) resolveUnnestIdentParts(id *IdentExpr) (int, []string, bool) {
	if t == nil || id == nil || len(id.Parts) == 0 {
		return -1, nil, false
	}
	if len(id.Parts) == 1 {
		name := id.Parts[0]
		if slot, ok := t.unnestAliasSlots[name]; ok {
			return slot, nil, true
		}
		for i, c := range t.columns {
			if c == name && !t.isSyntheticRawDocCol(i) {
				return i, nil, true
			}
		}
		if docSlot, ok := t.resolveSyntheticDocSlot(""); ok {
			return docSlot, []string{name}, true
		}
		return -1, nil, false
	}
	if len(t.qualIndex) > 0 {
		if len(id.Parts) == 2 {
			if slot, exists := t.qualIndex[recordColumn{source: id.Parts[0], field: id.Parts[1]}]; exists {
				return slot, nil, true
			}
		} else {
			if t.schemaQualSources[id.Parts[0]+"."+id.Parts[1]] {
				if slot, exists := t.qualIndex[recordColumn{source: id.Parts[0] + "." + id.Parts[1], field: id.Parts[2]}]; exists {
					if len(id.Parts) == 3 {
						return slot, nil, true
					}
					return slot, id.Parts[3:], true
				}
			}
			if strings.EqualFold(id.Parts[0], "public") && !t.rootAliases[id.Parts[0]] && !t.rootAliases["public"] && t.hasVisibleSource(id.Parts[1]) {
				if slot, subParts, ok := t.resolveUnnestIdentParts(&IdentExpr{Parts: id.Parts[1:]}); ok {
					return slot, subParts, true
				}
			}
			if slot, exists := t.qualIndex[recordColumn{source: id.Parts[0], field: id.Parts[1]}]; exists {
				return slot, id.Parts[2:], true
			}
		}
	} else {
		if slot, exists := t.colIndex[id.Path()]; exists && slot >= 0 && slot < len(t.columns) && t.columns[slot] != id.Path() {
			return slot, nil, true
		}
		if len(id.Parts) > 2 {
			if strings.EqualFold(id.Parts[0], "public") && !t.rootAliases[id.Parts[0]] && !t.rootAliases["public"] && t.hasVisibleSource(id.Parts[1]) {
				if slot, subParts, ok := t.resolveUnnestIdentParts(&IdentExpr{Parts: id.Parts[1:]}); ok {
					return slot, subParts, true
				}
			}
			prefix2 := id.Parts[0] + "." + id.Parts[1]
			if slot, exists := t.colIndex[prefix2]; exists && slot >= 0 && slot < len(t.columns) && t.columns[slot] != prefix2 {
				return slot, id.Parts[2:], true
			}
		}
	}
	if len(id.Parts) >= 3 {
		if src := id.Parts[0] + "." + id.Parts[1]; t.schemaQualSources[src] && t.rootAliases[src] {
			if docSlot, ok := t.resolveSyntheticDocSlot(src); ok {
				return docSlot, id.Parts[2:], true
			}
			if docSlot, exists := t.colIndex[src+"._doc"]; exists {
				return docSlot, id.Parts[2:], true
			}
			return -1, nil, false
		}
	}
	if t.rootAliases[id.Parts[0]] {
		if docSlot, ok := t.resolveSyntheticDocSlot(id.Parts[0]); ok {
			return docSlot, id.Parts[1:], true
		}
		if docSlot, exists := t.colIndex[id.Parts[0]+"._doc"]; exists {
			return docSlot, id.Parts[1:], true
		}
		return -1, nil, false
	}
	if slot, ok := t.unnestAliasSlots[id.Parts[0]]; ok {
		return slot, id.Parts[1:], true
	}
	for i, c := range t.columns {
		if c == id.Parts[0] && !t.isSyntheticRawDocCol(i) {
			return i, id.Parts[1:], true
		}
	}
	if docSlot, ok := t.resolveSyntheticDocSlot(""); ok {
		return docSlot, id.Parts, true
	}
	return -1, nil, false
}

func (t *memTable) resolveIdent(id *IdentExpr) (int, string, bool) {
	if len(t.populateCols) == 0 {
		if len(id.Parts) == 1 {
			name := id.Parts[0]
			if slot, ok := t.unnestAliasSlots[name]; ok {
				return slot, "", true
			}
			colIdxSlot, hasColIdx := t.colIndex[name]
			for i, c := range t.columns {
				if c == name && !t.isSyntheticRawDocCol(i) {
					if !hasColIdx || i < colIdxSlot {
						return i, "", true
					}
					break
				}
			}
		} else {
			if len(t.qualIndex) > 0 {
				if len(id.Parts) == 2 {
					if slot, exists := t.qualIndex[recordColumn{source: id.Parts[0], field: id.Parts[1]}]; exists {
						return slot, "", true
					}
				} else {
					if t.schemaQualSources[id.Parts[0]+"."+id.Parts[1]] {
						if slot, exists := t.qualIndex[recordColumn{source: id.Parts[0] + "." + id.Parts[1], field: id.Parts[2]}]; exists {
							if len(id.Parts) == 3 {
								return slot, "", true
							}
							return slot, strings.Join(id.Parts[3:], "."), true
						}
					}
					if strings.EqualFold(id.Parts[0], "public") && !t.rootAliases[id.Parts[0]] && !t.rootAliases["public"] {
						if slot, subPath, ok := t.resolveIdent(&IdentExpr{Parts: id.Parts[1:]}); ok {
							return slot, subPath, true
						}
					}
					if slot, exists := t.qualIndex[recordColumn{source: id.Parts[0], field: id.Parts[1]}]; exists {
						return slot, strings.Join(id.Parts[2:], "."), true
					}
				}
			}
			if len(id.Parts) > 2 {
				// Preserve exact-match and schema-qualified (`public.<table.col>`)
				// precedence before taking the dotted-column nested-field shortcut.
				if slot, exists := t.colIndex[id.Path()]; exists {
					return slot, "", true
				}
				if strings.EqualFold(id.Parts[0], "public") && !t.rootAliases[id.Parts[0]] && !t.rootAliases["public"] {
					if slot, subPath, ok := t.resolveIdent(&IdentExpr{Parts: id.Parts[1:]}); ok {
						return slot, subPath, true
					}
				}
				if slot, exists := t.colIndex[id.Parts[0]+"."+id.Parts[1]]; exists {
					return slot, strings.Join(id.Parts[2:], "."), true
				}
			}
		}
	}
	path := id.Path()
	slot, subPath, ok := t.resolvePath(path)
	if len(t.populateCols) == 0 || (ok && !t.isPopulateCol(slot)) {
		return slot, subPath, ok
	}
	if len(t.recordSlots) > 0 && (len(id.Parts) == 1 || len(id.Parts) == 2) {
		key := recordColumn{field: id.PostgresPart(len(id.Parts) - 1)}
		if len(id.Parts) == 2 {
			key.source = id.PostgresPart(0)
		}
		if i, found := t.recordSlots[key]; found {
			return i, "", true
		}
		// A dotted name cannot fall back to a different component split.
		// Undotted internal slot identifiers created by star expansion live
		// only in colIndex and still need the ordinary lookup below.
		if subPath == "" && strings.Contains(path, ".") {
			return -1, "", false
		}
	}
	folded := id.postgresPath()
	if path == folded {
		return slot, subPath, ok
	}
	if slot, subPath, ok := t.resolvePath(folded); ok && t.isPopulateCol(slot) {
		return slot, subPath, true
	}
	return -1, "", false
}

func (t *memTable) defaultProjectionName(expr Expr, fallback string) string {
	if id, ok := expr.(*IdentExpr); ok && len(t.populateCols) > 0 {
		if slot, subPath, ok := t.resolveIdent(id); ok && subPath == "" && t.isPopulateCol(slot) {
			return t.columns[slot]
		}
	}
	return defaultExprName(expr, fallback)
}

// inheritColumnMetadata shares immutable annotations when a CTE or derived
// table changes column names without changing the order of its slots.
func (t *memTable) inheritColumnMetadata(src *memTable) {
	t.populateCols = src.populateCols
	t.scalarTypes = src.scalarTypes
	t.dbTypes = src.dbTypes
	t.asPGArrayCols = src.asPGArrayCols
	t.asJSONBCols = src.asJSONBCols
	t.decodedJSONCols = src.decodedJSONCols
	t.docBackedCols = src.docBackedCols
}

// Both ordinary and lateral joins append the right slots after all left
// columns, even when the left metadata slice is sparse.
func joinColumnMetadata[T any](left, right []T, nLeft, nRight int) []T {
	if len(left) == 0 && len(right) == 0 {
		return nil
	}
	out := make([]T, nLeft+nRight)
	copy(out[:nLeft], left)
	copy(out[nLeft:], right)
	return out
}

func (t *memTable) exprTypeScope() ExprTypeScope {
	if t == nil {
		return ExprTypeScope{}
	}
	return ExprTypeScope{
		LookupIdent: func(id *IdentExpr) (SQLType, bool) {
			slot, subPath, ok := t.resolveIdent(id)
			if !ok || subPath != "" {
				return SQLType{}, false
			}
			if slot < len(t.scalarTypes) && t.scalarTypes[slot] != "" {
				if st, ok := ResolveCastTarget(t.scalarTypes[slot]); ok {
					return st, true
				}
			}
			if t.isJSONB(slot) {
				return SQLType{Kind: SQLTypeJSONB}, true
			}
			if t.isPGArray(slot) {
				return SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeUnknown, ArrayDims: 1}, true
			}
			return SQLType{}, false
		},
		LookupParam: declaredParamLookup(declaredParamTypesFromContext(t.catalogCtx)),
	}
}

func (t *memTable) lookupColumnType(id *IdentExpr) (collections.RowColumnType, bool, bool) {
	if t == nil || id == nil {
		return "", false, false
	}
	slot, subPath, ok := t.resolveIdent(id)
	if !ok || subPath != "" {
		return "", false, false
	}
	if t.isJSONB(slot) {
		return collections.RowColJSON, false, true
	}
	if slot < len(t.scalarTypes) && t.scalarTypes[slot] != "" {
		if st, ok := ResolveCastTarget(t.scalarTypes[slot]); ok {
			if st.IsJSONScalar() {
				return collections.RowColJSON, false, true
			}
			if st.IsJSONArray() {
				return collections.RowColJSON, true, true
			}
		}
	}
	if t.isPGArray(slot) {
		return collections.RowColJSON, true, true
	}
	return "", false, false
}

func (t *memTable) isUUIDColumn(id *IdentExpr) bool {
	if t == nil || id == nil {
		return false
	}
	slot, subPath, ok := t.resolveIdent(id)
	if !ok || subPath != "" || slot >= len(t.scalarTypes) {
		return false
	}
	return isUUIDDeclaredType(t.scalarTypes[slot])
}

func (t *memTable) isJSONArrayColumn(id *IdentExpr) bool {
	if t == nil || id == nil {
		return false
	}
	slot, subPath, ok := t.resolveIdent(id)
	if !ok || subPath != "" || slot >= len(t.scalarTypes) || t.scalarTypes[slot] == "" {
		return false
	}
	st, ok := ResolveCastTarget(t.scalarTypes[slot])
	return ok && st.IsJSONArray()
}

func (t *memTable) lookupArrayToStringColumnType(id *IdentExpr) (string, bool) {
	if t == nil || id == nil {
		return "", false
	}
	slot, subPath, ok := t.resolveIdent(id)
	if !ok || subPath != "" {
		return "", false
	}
	if t.isPGArray(slot) {
		return "", true
	}
	if t.isJSONB(slot) {
		return "JSONB", false
	}
	if slot < len(t.scalarTypes) {
		raw := t.scalarTypes[slot]
		if st, ok := ResolveCastTarget(raw); ok {
			if st.Kind == SQLTypeArray {
				return "", true
			}
			return sqlTypeToArrayToStringElem(st), false
		}
		return raw, strings.HasSuffix(raw, "[]")
	}
	return "", false
}

func setMemScalarType(types *[]string, slot int, typ string) {
	if typ == "" {
		return
	}
	if slot >= len(*types) {
		*types = append(*types, make([]string, slot+1-len(*types))...)
	}
	(*types)[slot] = typ
}

func markMemTableJSONBCols(tbl *memTable, schema *collections.RowSchema) {
	if tbl == nil || schema == nil {
		return
	}
	for i, cn := range tbl.columns {
		if rowSchemaHasJSONBCol(schema, cn) {
			markAsPGArrayCol(&tbl.asJSONBCols, i)
		}
	}
}

func newMemTable(cols []string) *memTable {
	idx := make(map[string]int, len(cols)*2)
	for i, c := range cols {
		if _, exists := idx[c]; !exists {
			idx[c] = i
		}
	}
	return &memTable{
		columns:  cols,
		colIndex: idx,
	}
}

func buildAliasedColIndexExcluding(cols []string, syntheticDocCols []bool, alias, tableName string) (map[string]int, map[string]bool) {
	hasAlias := alias != ""
	hasTable := tableName != "" && tableName != alias
	keysPerCol := 1
	totalQualLen := 0
	isSyntheticRaw := func(i int, c string) bool {
		return (i < len(syntheticDocCols) && syntheticDocCols[i] && c == memTableRawDocCol) || c == memTableRawBSONDocCol
	}
	if hasAlias {
		keysPerCol++
		for i, c := range cols {
			if isSyntheticRaw(i, c) {
				continue
			}
			totalQualLen += len(alias) + 1 + len(c)
		}
	}
	if hasTable {
		keysPerCol++
		for i, c := range cols {
			if isSyntheticRaw(i, c) {
				continue
			}
			totalQualLen += len(tableName) + 1 + len(c)
		}
	}
	var packed string
	if totalQualLen > 0 {
		var sb strings.Builder
		sb.Grow(totalQualLen)
		for i, c := range cols {
			if isSyntheticRaw(i, c) {
				continue
			}
			if hasAlias {
				sb.WriteString(alias)
				sb.WriteByte('.')
				sb.WriteString(c)
			}
			if hasTable {
				sb.WriteString(tableName)
				sb.WriteByte('.')
				sb.WriteString(c)
			}
		}
		packed = sb.String()
	}

	idx := make(map[string]int, len(cols)*keysPerCol)
	off := 0
	for i, c := range cols {
		if isSyntheticRaw(i, c) {
			continue
		}
		if _, exists := idx[c]; !exists {
			idx[c] = i
		}
		if hasAlias {
			n := len(alias) + 1 + len(c)
			q := packed[off : off+n]
			off += n
			if _, exists := idx[q]; !exists {
				idx[q] = i
			}
		}
		if hasTable {
			n := len(tableName) + 1 + len(c)
			q := packed[off : off+n]
			off += n
			if _, exists := idx[q]; !exists {
				idx[q] = i
			}
		}
	}
	var roots map[string]bool
	if hasAlias || tableName != "" {
		rootCap := 1
		if hasAlias && hasTable {
			rootCap = 2
		}
		roots = make(map[string]bool, rootCap)
		if hasAlias {
			roots[alias] = true
		}
		if tableName != "" {
			roots[tableName] = true
		}
	}
	return idx, roots
}

func buildAliasedColIndex(cols []string, alias, tableName string) (map[string]int, map[string]bool) {
	return buildAliasedColIndexExcluding(cols, nil, alias, tableName)
}

func newAliasedMemTable(cols []string, alias, tableName string) *memTable {
	idx, roots := buildAliasedColIndex(cols, alias, tableName)
	return &memTable{
		columns:     cols,
		colIndex:    idx,
		rootAliases: roots,
	}
}

func (t *memTable) cloneWithAlias(alias, tableName string) *memTable {
	idx, roots := buildAliasedColIndexExcluding(t.columns, t.syntheticDocCols, alias, tableName)
	var synSlots map[string]int
	if len(t.syntheticDocSlots) > 0 || len(t.syntheticDocCols) > 0 {
		synSlots = make(map[string]int, len(t.syntheticDocSlots)+3)
		for k, v := range t.syntheticDocSlots {
			synSlots[k] = v
		}
		if defaultSlot, ok := synSlots[""]; ok {
			if alias != "" {
				synSlots[alias] = defaultSlot
			}
			if tableName != "" {
				synSlots[tableName] = defaultSlot
			}
		} else {
			for i, isSyn := range t.syntheticDocCols {
				if isSyn {
					synSlots[""] = i
					if alias != "" {
						synSlots[alias] = i
					}
					if tableName != "" {
						synSlots[tableName] = i
					}
					break
				}
			}
		}
	}
	var synBSONSlots map[string]int
	if len(t.syntheticBSONDocSlots) > 0 {
		synBSONSlots = make(map[string]int, len(t.syntheticBSONDocSlots)+3)
		for k, v := range t.syntheticBSONDocSlots {
			synBSONSlots[k] = v
		}
		if defaultSlot, ok := synBSONSlots[""]; ok {
			if alias != "" {
				synBSONSlots[alias] = defaultSlot
			}
			if tableName != "" {
				synBSONSlots[tableName] = defaultSlot
			}
		}
	}
	var qualIdx map[recordColumn]int
	if alias != "" || tableName != "" {
		qualIdx = make(map[recordColumn]int, len(t.columns)*2)
		for i, c := range t.columns {
			if t.isSyntheticRawDocCol(i) {
				continue
			}
			if alias != "" {
				if _, exists := qualIdx[recordColumn{source: alias, field: c}]; !exists {
					qualIdx[recordColumn{source: alias, field: c}] = i
				}
			}
			if tableName != "" && tableName != alias {
				if _, exists := qualIdx[recordColumn{source: tableName, field: c}]; !exists {
					qualIdx[recordColumn{source: tableName, field: c}] = i
				}
			}
		}
	}
	var schemaQual map[string]bool
	if strings.Contains(tableName, ".") && tableName != alias {
		schemaQual = map[string]bool{tableName: true}
	}
	explicitForeignDoc := (alias == "doc" || (alias == "" && bareTableQualifier(tableName) == "doc")) && !t.isDeclaredDocColumn()
	docRootDeclared := !explicitForeignDoc && (t.docRootIsDeclaredCol || t.isDeclaredDocColumn())
	return &memTable{
		columns:               t.columns,
		populateCols:          t.populateCols,
		recordSlots:           t.recordIndex(alias, tableName),
		hidden:                t.hidden,
		syntheticDocCols:      t.syntheticDocCols,
		syntheticDocSlots:     synSlots,
		syntheticBSONDocSlots: synBSONSlots,
		docBackedCols:         t.docBackedCols,
		asPGArrayCols:         t.asPGArrayCols,
		asJSONBCols:           t.asJSONBCols,
		decodedJSONCols:       t.decodedJSONCols,
		scalarTypes:           t.scalarTypes,
		dbTypes:               t.dbTypes,
		colIndex:              idx,
		qualIndex:             qualIdx,
		schemaQualSources:     schemaQual,
		rootAliases:           roots,
		hasDeclaredDocCol:     t.hasDeclaredDocCol,
		docRootIsDeclaredCol:  docRootDeclared,
		explicitDocRootAlias:  explicitForeignDoc,
		databaseName:          t.databaseName,
		sessionLookup:         t.sessionLookup,
		catalogCtx:            t.catalogCtx,
		rows:                  t.rows,
	}
}

// normalizeDerivedMemTable normalizes unaliased qualified identifier projections
// (e.g. SELECT t.id FROM t) to their unqualified column names (id) when building
// derived-table, CTE, or view output schemas so outer references like d.id resolve.
func normalizeDerivedMemTable(tbl *memTable, stmt *SelectStmt) *memTable {
	if tbl == nil || stmt == nil || len(tbl.columns) == 0 || len(stmt.Select) == 0 {
		return tbl
	}
	starCount := 0
	starIdx := -1
	for i, item := range stmt.Select {
		if item.Star {
			starCount++
			starIdx = i
		}
	}
	var cols []string
	normalizeItem := func(colIdx int, item SelectItem) {
		if item.Star || item.Alias != "" || colIdx < 0 || colIdx >= len(tbl.columns) || tbl.isPopulateCol(colIdx) {
			return
		}
		id, ok := item.Expr.(*IdentExpr)
		if !ok || len(id.Parts) <= 1 {
			return
		}
		shortName := id.Parts[len(id.Parts)-1]
		if tbl.columns[colIdx] == shortName {
			return
		}
		if cols == nil {
			cols = make([]string, len(tbl.columns))
			copy(cols, tbl.columns)
		}
		cols[colIdx] = shortName
	}
	if starCount == 0 && len(stmt.Select) == len(tbl.columns) {
		for i, item := range stmt.Select {
			normalizeItem(i, item)
		}
	} else if starCount == 1 && len(tbl.columns) >= len(stmt.Select)-1 {
		for i := 0; i < starIdx; i++ {
			normalizeItem(i, stmt.Select[i])
		}
		afterCount := len(stmt.Select) - 1 - starIdx
		baseIdx := len(tbl.columns) - afterCount
		for k := 0; k < afterCount; k++ {
			normalizeItem(baseIdx+k, stmt.Select[starIdx+1+k])
		}
	}
	if cols == nil {
		return tbl
	}
	out := newMemTable(cols)
	out.hidden = tbl.hidden
	out.syntheticDocCols = tbl.syntheticDocCols
	out.syntheticDocSlots = tbl.syntheticDocSlots
	out.syntheticBSONDocSlots = tbl.syntheticBSONDocSlots
	out.docBackedCols = tbl.docBackedCols
	for i, isSyn := range out.syntheticDocCols {
		if isSyn && i < len(out.columns) && out.columns[i] == memTableRawDocCol && out.colIndex[memTableRawDocCol] == i {
			delete(out.colIndex, memTableRawDocCol)
		}
	}
	for i, c := range out.columns {
		if c == memTableRawBSONDocCol && out.colIndex[memTableRawBSONDocCol] == i {
			delete(out.colIndex, memTableRawBSONDocCol)
		}
	}
	out.inheritColumnMetadata(tbl)
	out.rootAliases = tbl.rootAliases
	out.hasDeclaredDocCol = tbl.hasDeclaredDocCol
	out.docRootIsDeclaredCol = tbl.docRootIsDeclaredCol
	out.explicitDocRootAlias = tbl.explicitDocRootAlias
	out.rows = tbl.rows
	return out
}

func (t *memTable) resolvePath(path string) (slot int, subPath string, ok bool) {
	if slot, exists := t.colIndex[path]; exists {
		return slot, "", true
	}
	if !strings.ContainsRune(path, '.') {
		return -1, "", false
	}
	if len(path) > 7 && strings.EqualFold(path[:7], "public.") && !t.rootAliases[path[:6]] && !t.rootAliases["public"] {
		if s, sp, found := t.resolvePath(path[7:]); found {
			return s, sp, true
		}
	}
	parts := strings.Split(path, ".")
	if len(parts) > 2 {
		if slot, exists := t.colIndex[parts[0]+"."+parts[1]]; exists {
			return slot, strings.Join(parts[2:], "."), true
		}
	}
	// If parts[0] names a table/join source alias, only resolve fields belonging
	// to that source (qualified colIndex entries checked above, or its _doc slot
	// if present). Never fall back to an unqualified column from another source.
	if t.rootAliases[parts[0]] {
		if docSlot, ok := t.resolveSyntheticDocSlot(parts[0]); ok {
			return docSlot, strings.Join(parts[1:], "."), true
		}
		if docSlot, exists := t.colIndex[parts[0]+"._doc"]; exists {
			return docSlot, strings.Join(parts[1:], "."), true
		}
		return -1, "", false
	}
	if slot, exists := t.colIndex[parts[0]]; exists {
		return slot, strings.Join(parts[1:], "."), true
	}
	return -1, "", false
}

func (t *memTable) resolveSlot(path string) int {
	slot, subPath, ok := t.resolvePath(path)
	if ok && subPath == "" {
		return slot
	}
	return -1
}

func (t *memTable) isDeclaredDocColumn() bool {
	return t != nil && (t.hasDeclaredDocCol || t.resolveSlot("doc") >= 0)
}

// resolveMemJSONTarget classifies an unqualified identifier used as the target
// of ->/->>/JSON_EXTRACT on a memTable. Registered source aliases are checked
// first so a joined alias literally named "doc" is never shadowed by another
// source's "doc" column; isDeclaredDocColumn only disambiguates the implicit
// whole-document "doc" shorthand from a regular column named "doc".
const (
	memTableRawDocCol     = "\x00__raw_doc"
	memTableRawBSONDocCol = "\x00__raw_bson_doc"
)

func (t *memTable) isSyntheticRawDocCol(idx int) bool {
	if t == nil || idx < 0 || idx >= len(t.columns) {
		return false
	}
	if t.columns[idx] == memTableRawBSONDocCol {
		return true
	}
	return idx < len(t.syntheticDocCols) && t.syntheticDocCols[idx] && t.columns[idx] == memTableRawDocCol
}

func (t *memTable) markSyntheticBSONDocSlot(idx int) {
	if t == nil || idx < 0 {
		return
	}
	if t.syntheticBSONDocSlots == nil {
		t.syntheticBSONDocSlots = make(map[string]int, 3)
	}
	t.syntheticBSONDocSlots[""] = idx
	if idx < len(t.columns) && t.columns[idx] == memTableRawBSONDocCol && t.colIndex != nil {
		if cur, ok := t.colIndex[memTableRawBSONDocCol]; ok && cur == idx {
			delete(t.colIndex, memTableRawBSONDocCol)
		}
	}
}

func (t *memTable) resolveSyntheticBSONDocSlot(prefix string) (int, bool) {
	if t == nil || len(t.syntheticBSONDocSlots) == 0 {
		return -1, false
	}
	if slot, ok := t.syntheticBSONDocSlots[prefix]; ok && slot >= 0 && slot < len(t.columns) {
		return slot, true
	}
	return -1, false
}

func (t *memTable) resolveQualifiedSyntheticDocSlot(id *IdentExpr) (int, bool) {
	if t == nil || id == nil || len(id.Parts) < 2 || id.Parts[len(id.Parts)-1] != "_doc" || len(t.syntheticDocSlots) == 0 {
		return -1, false
	}
	switch len(id.Parts) {
	case 2:
		return t.resolveSyntheticDocSlot(id.Parts[0])
	case 3:
		schemaQual := id.Parts[0] + "." + id.Parts[1]
		if t.schemaQualSources[schemaQual] {
			if slot, ok := t.resolveSyntheticDocSlot(schemaQual); ok {
				return slot, true
			}
			return t.resolveSyntheticDocSlot(id.Parts[1])
		}
		if strings.EqualFold(id.Parts[0], "public") &&
			!t.rootAliases[id.Parts[0]] &&
			!t.rootAliases["public"] {
			return t.resolveSyntheticDocSlot(id.Parts[1])
		}
		return -1, false
	default:
		return -1, false
	}
}

func (t *memTable) resolveQualifiedSyntheticBSONDocSlot(id *IdentExpr) (int, bool) {
	if t == nil || id == nil || len(id.Parts) < 2 || id.Parts[len(id.Parts)-1] != "_doc" || len(t.syntheticBSONDocSlots) == 0 {
		return -1, false
	}
	switch len(id.Parts) {
	case 2:
		prefix := id.Parts[0]
		if t.hasSyntheticDocSlot(prefix) {
			return t.resolveSyntheticBSONDocSlot(prefix)
		}
		return -1, false
	case 3:
		schemaQual := id.Parts[0] + "." + id.Parts[1]
		if t.schemaQualSources[schemaQual] {
			if t.hasSyntheticDocSlot(schemaQual) {
				if slot, ok := t.resolveSyntheticBSONDocSlot(schemaQual); ok {
					return slot, true
				}
			}
			if t.hasSyntheticDocSlot(id.Parts[1]) {
				return t.resolveSyntheticBSONDocSlot(id.Parts[1])
			}
			return -1, false
		}
		if strings.EqualFold(id.Parts[0], "public") &&
			!t.rootAliases[id.Parts[0]] &&
			!t.rootAliases["public"] &&
			!t.hasVisibleSource(id.Parts[0]) &&
			t.hasVisibleSource(id.Parts[1]) {
			if _, hasCol := t.colIndex[id.Parts[0]]; !hasCol && t.hasSyntheticDocSlot(id.Parts[1]) {
				return t.resolveSyntheticBSONDocSlot(id.Parts[1])
			}
		}
		return -1, false
	default:
		return -1, false
	}
}

func (t *memTable) resolveSchemaQualifiedSyntheticBSONDocSlot(id *IdentExpr) (int, bool) {
	if t == nil || id == nil || len(id.Parts) != 2 || id.Parts[1] == "_doc" || len(t.syntheticBSONDocSlots) == 0 {
		return -1, false
	}
	if len(t.qualIndex) > 0 {
		if _, exists := t.qualIndex[recordColumn{source: id.Parts[0], field: id.Parts[1]}]; exists {
			return -1, false
		}
	}
	schemaQual := id.Parts[0] + "." + id.Parts[1]
	if _, exists := t.colIndex[schemaQual]; exists {
		return -1, false
	}
	if t.schemaQualSources[schemaQual] {
		if t.hasSyntheticDocSlot(schemaQual) {
			if slot, ok := t.resolveSyntheticBSONDocSlot(schemaQual); ok {
				return slot, true
			}
		}
		if t.hasSyntheticDocSlot(id.Parts[1]) {
			return t.resolveSyntheticBSONDocSlot(id.Parts[1])
		}
		return -1, false
	}
	if strings.EqualFold(id.Parts[0], "public") &&
		!t.rootAliases[id.Parts[0]] &&
		!t.rootAliases["public"] &&
		!t.hasVisibleSource(id.Parts[0]) &&
		t.hasVisibleSource(id.Parts[1]) {
		if _, hasCol := t.colIndex[id.Parts[0]]; !hasCol && t.hasSyntheticDocSlot(id.Parts[1]) {
			return t.resolveSyntheticBSONDocSlot(id.Parts[1])
		}
	}
	return -1, false
}

func rawBSONDocBytesValue(raw []byte) query.Value {
	if len(raw) == 0 {
		return query.NullValue()
	}
	return query.BytesValue(append([]byte(nil), raw...))
}

func (t *memTable) isDocBackedCol(idx int) bool {
	return t != nil && (t.isSyntheticRawDocCol(idx) || (idx >= 0 && idx < len(t.docBackedCols) && t.docBackedCols[idx]))
}

func (t *memTable) markSyntheticDocSlot(idx int) {
	if t == nil || idx < 0 {
		return
	}
	if len(t.syntheticDocCols) <= idx {
		grown := make([]bool, max(len(t.columns), idx+1))
		copy(grown, t.syntheticDocCols)
		t.syntheticDocCols = grown
	}
	t.syntheticDocCols[idx] = true
	if nCols := max(len(t.columns), idx+1); len(t.docBackedCols) < nCols {
		grown := make([]bool, nCols)
		copy(grown, t.docBackedCols)
		t.docBackedCols = grown
	}
	for i := range t.docBackedCols {
		t.docBackedCols[i] = true
	}
	if t.syntheticDocSlots == nil {
		t.syntheticDocSlots = make(map[string]int, 3)
	}
	t.syntheticDocSlots[""] = idx
	if idx < len(t.columns) && t.columns[idx] == memTableRawDocCol && t.colIndex != nil {
		if cur, ok := t.colIndex[memTableRawDocCol]; ok && cur == idx {
			delete(t.colIndex, memTableRawDocCol)
		}
	}
}

func joinSlotPrefixMap(leftMap, rightMap map[string]int, nLeft int, leftAlias, leftTable, rightAlias, rightTable string) map[string]int {
	if len(leftMap) == 0 && len(rightMap) == 0 {
		return nil
	}
	out := make(map[string]int, len(leftMap)+len(rightMap)+4)
	if len(leftMap) > 0 {
		for k, v := range leftMap {
			out[k] = v
		}
		if def, ok := leftMap[""]; ok {
			if leftAlias != "" {
				out[leftAlias] = def
			}
			if leftTable != "" {
				if _, exists := out[leftTable]; !exists {
					out[leftTable] = def
				}
			}
		}
	}
	if len(rightMap) > 0 {
		for k, v := range rightMap {
			if k == "" {
				if _, exists := out[""]; !exists {
					out[""] = nLeft + v
				}
				continue
			}
			if _, exists := out[k]; !exists {
				out[k] = nLeft + v
			}
		}
		if def, ok := rightMap[""]; ok {
			if rightAlias != "" {
				out[rightAlias] = nLeft + def
			}
			if rightTable != "" {
				if _, exists := out[rightTable]; !exists {
					out[rightTable] = nLeft + def
				}
			}
		}
	}
	return out
}

func joinSyntheticDocSlots(left, right *memTable, leftAlias, leftTable, rightAlias, rightTable string) map[string]int {
	if left == nil && right == nil {
		return nil
	}
	nLeft := 0
	var lm, rm map[string]int
	if left != nil {
		nLeft = len(left.columns)
		lm = left.syntheticDocSlots
	}
	if right != nil {
		rm = right.syntheticDocSlots
	}
	out := joinSlotPrefixMap(lm, rm, nLeft, leftAlias, leftTable, rightAlias, rightTable)
	if out != nil && left != nil {
		if _, leftHasDocSlot := lm[""]; !leftHasDocSlot {
			if docSlot, leftHasDocCol := left.colIndex["_doc"]; leftHasDocCol && !left.isSyntheticRawDocCol(docSlot) {
				delete(out, "")
			}
		}
	}
	return out
}

func joinSyntheticBSONDocSlots(left, right *memTable, leftAlias, leftTable, rightAlias, rightTable string) map[string]int {
	if left == nil && right == nil {
		return nil
	}
	nLeft := 0
	var lm, rm map[string]int
	if left != nil {
		nLeft = len(left.columns)
		lm = left.syntheticBSONDocSlots
	}
	if right != nil {
		rm = right.syntheticBSONDocSlots
	}
	out := joinSlotPrefixMap(lm, rm, nLeft, leftAlias, leftTable, rightAlias, rightTable)
	if len(out) == 0 {
		return out
	}
	joinedDocs := joinSyntheticDocSlots(left, right, leftAlias, leftTable, rightAlias, rightTable)
	for k, bsonSlot := range out {
		bsonFromRight := bsonSlot >= nLeft
		if k == "" && left != nil {
			_, leftHasBSON := lm[""]
			_, leftHasDocSlot := left.syntheticDocSlots[""]
			_, leftHasDocCol := left.colIndex["_doc"]
			if !leftHasBSON && (leftHasDocSlot || leftHasDocCol) {
				delete(out, "")
				continue
			}
		}
		if docSlot, hasDoc := joinedDocs[k]; hasDoc {
			if (docSlot >= nLeft) != bsonFromRight {
				delete(out, k)
				continue
			}
		} else if bsonFromRight && k != "" && left != nil {
			if k == leftAlias || k == leftTable || left.rootAliases[k] {
				delete(out, k)
				continue
			}
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func (t *memTable) resolveSyntheticDocSlot(prefix string) (int, bool) {
	if t == nil {
		return -1, false
	}
	if slot, ok := t.syntheticDocSlots[prefix]; ok && slot >= 0 && slot < len(t.syntheticDocCols) && t.syntheticDocCols[slot] {
		return slot, true
	}
	docKey := "_doc"
	if prefix != "" {
		docKey = prefix + "._doc"
	}
	if docSlot, ok := t.colIndex[docKey]; ok && docSlot >= 0 && docSlot < len(t.syntheticDocCols) && t.syntheticDocCols[docSlot] {
		return docSlot, true
	}
	return -1, false
}

func (t *memTable) hasSyntheticDocSlot(prefix string) bool {
	_, ok := t.resolveSyntheticDocSlot(prefix)
	return ok
}

func (t *memTable) resolveMemJSONTarget(base string) (isRoot, isDoc bool) {
	if t == nil {
		return false, false
	}
	if _, isUnnest := t.unnestAliasSlots[base]; isUnnest {
		return false, false
	}
	if base == "doc" && t.docRootIsDeclaredCol {
		return false, false
	}
	if t.rootAliases[base] {
		return true, false
	}
	if base == "_doc" || (base == "doc" && !t.isDeclaredDocColumn()) {
		return false, true
	}
	return false, false
}

type memTableRows struct {
	cols            []string
	colTypes        []string
	dbTypes         []string
	decodedJSONCols []bool
	rows            [][]query.Value
	asPGArrayCols   []bool
	pos             int
}

func (r *memTableRows) Columns() []string { return r.cols }
func (r *memTableRows) ColumnTypeDatabaseTypeName(index int) string {
	if index < 0 || index >= len(r.cols) {
		return ""
	}
	if index < len(r.colTypes) && r.colTypes[index] != "" {
		return r.colTypes[index]
	}
	for i := range r.rows {
		if index < len(r.rows[i]) {
			if st := sqlTypeNameFromQueryValueKind(r.rows[i][index].Kind); st != "" {
				return st
			}
		}
	}
	return ""
}
func (r *memTableRows) Close() error {
	r.rows = nil
	return nil
}
func (r *memTableRows) Next(dest []driver.Value) error {
	if r.pos >= len(r.rows) {
		return io.EOF
	}
	row := r.rows[r.pos]
	r.pos++
	for i := range dest {
		if i >= len(row) {
			dest[i] = nil
			continue
		}
		var (
			dv  driver.Value
			err error
		)
		if i < len(r.asPGArrayCols) && r.asPGArrayCols[i] {
			dv, err = queryValueToPGArrayDriverValue(row[i])
		} else {
			dv, err = queryValueToDriverValue(row[i])
		}
		if err != nil {
			return err
		}
		dest[i] = dv
	}
	return nil
}

// --- Internal resolved subquery AST nodes (never produced by parser) ---

type resolvedInSubqueryExpr struct {
	Child       Expr
	Values      []query.Value
	Int64Domain *ordinalset.Int64DomainSet
	HasNull     bool
	Negated     bool
}

func (*resolvedInSubqueryExpr) exprNode() {}

type existsCmpEntry struct {
	key    []query.Value
	minVal query.Value
	maxVal query.Value
	tuples [][]query.Value
}

type resolvedExistsExpr struct {
	OuterExprs       []Expr
	EqTrimFixedChar  []bool
	Int64Domain      *ordinalset.Int64DomainSet
	KeySet           map[uint64][][]query.Value
	CmpOps           []query.BinaryOp
	CmpOuterExprs    []Expr
	CmpTrimFixedChar []bool
	CmpEntries       map[uint64][]existsCmpEntry
	Negated          bool
}

func (*resolvedExistsExpr) exprNode() {}

// --- Extended SELECT Executor ---

// extendedTableLoader loads a collection into a memTable using an alternative
// execution context (e.g. an active MVCC transaction's RYOW snapshot).
type extendedTableLoader func(ctx context.Context, col *collections.Collection, name, alias string, budget *memBudget) (*memTable, error)

type extendedExecCtx struct {
	ctx             context.Context
	mgr             *collections.CollectionManager
	params          []ParamValue
	qParams         []query.Value
	opts            query.QueryOptions
	budget          *memBudget
	ctes            map[string]*memTable
	spilledCTEs     map[string]*spilledCTERel
	visitedViews    map[string]bool
	populateSchemas map[*populateCastTarget]*populateRecordSchema
	loadTable       extendedTableLoader
}

type outerScope struct {
	aliases       map[string]bool
	columns       map[string]bool
	populateTable *memTable
}

func (s *outerScope) resolvesPopulateIdent(id *IdentExpr) bool {
	if s.populateTable != nil {
		slot, _, ok := s.populateTable.resolveIdent(id)
		return ok && s.populateTable.isPopulateCol(slot)
	}
	return false
}

func execExtendedSelect(
	ctx context.Context,
	mgr *collections.CollectionManager,
	stmt *SelectStmt,
	params []ParamValue,
	opts query.QueryOptions,
) (driver.Rows, error) {
	return execExtendedSelectWithLoader(ctx, mgr, stmt, params, opts, nil)
}

func normalizeMemTableScalarSQLType(raw string) string {
	upper := strings.ToUpper(strings.TrimSpace(raw))
	if strings.HasSuffix(upper, "[]") {
		base := normalizeMemTableScalarSQLType(strings.TrimSuffix(upper, "[]"))
		if base != "" {
			return base + "[]"
		}
		if strings.TrimSuffix(upper, "[]") == "INT64" {
			return "BIGINT[]"
		}
		return "ARRAY"
	}
	switch upper {
	case "", "INT64":
		// sqlTypeToMemScalarString collapses SQLTypeInt8, SQLTypeUint64, and
		// SQLTypeOID into "INT64"; leave scalar "INT64" unset so
		// ColumnTypeDatabaseTypeName falls back to the actual row value kind.
		return ""
	case "INT2":
		return "SMALLINT"
	case "INT4":
		return "INTEGER"
	case "INT8":
		return "BIGINT"
	case "UINT64":
		return "UBIGINT"
	case "FLOAT4":
		return "REAL"
	case "FLOAT8", "FLOAT64", "DOUBLE":
		return "DOUBLE PRECISION"
	case "BOOL":
		return "BOOLEAN"
	case "STRING":
		return "TEXT"
	case "BYTES":
		return "BYTEA"
	default:
		return upper
	}
}

func memTableColumnTypes(tbl *memTable) []string {
	if tbl == nil || len(tbl.columns) == 0 {
		return nil
	}
	var out []string
	for i := range tbl.columns {
		var t string
		if i < len(tbl.dbTypes) && tbl.dbTypes[i] != "" {
			t = tbl.dbTypes[i]
		} else if i < len(tbl.scalarTypes) && tbl.scalarTypes[i] != "" {
			t = normalizeMemTableScalarSQLType(tbl.scalarTypes[i])
		} else if tbl.isPGArray(i) {
			t = "ARRAY"
		}
		if t == "" {
			continue
		}
		if out == nil {
			out = make([]string, len(tbl.columns))
		}
		out[i] = t
	}
	return out
}

func execExtendedSelectWithLoader(
	ctx context.Context,
	mgr *collections.CollectionManager,
	stmt *SelectStmt,
	params []ParamValue,
	opts query.QueryOptions,
	loadTable extendedTableLoader,
) (driver.Rows, error) {
	if stmt.Explain && (stmt.ExplainOpts == nil || !stmt.ExplainOpts.Analyze) {
		plan := query.ExplainPlan{
			Engine: collections.EngineDefault,
			Route:  "sql_extended",
			Notes:  []string{"executed via TreeDB/sql extended executor (CTE/subquery/window/view/outer-join)"},
		}
		return &explainRows{plan: plan}, nil
	}
	resolved, err := resolveSelectWithSearchPath(ctx, mgr, nil, stmt)
	if err != nil {
		return nil, err
	}
	stmt = resolved
	start := time.Now()
	qParams := make([]query.Value, len(params))
	for i, p := range params {
		if p.IsVec {
			qParams[i] = query.NullValue()
		} else {
			qParams[i] = p.Val
		}
	}
	ec := &extendedExecCtx{
		ctx:       ctx,
		mgr:       mgr,
		params:    params,
		qParams:   qParams,
		opts:      opts,
		budget:    newMemBudget(opts),
		ctes:      make(map[string]*memTable),
		loadTable: loadTable,
	}
	tbl, err := ec.evalSelect(stmt, nil)
	if err != nil {
		return nil, err
	}
	if stmt.Explain {
		plan := query.ExplainPlan{
			Engine: collections.EngineDefault,
			Route:  "sql_extended",
			Notes:  []string{"executed via TreeDB/sql extended executor (CTE/subquery/window/view/outer-join)"},
		}
		plan = appendExplainAnalyzeNotes(plan, stmt.ExplainOpts, len(tbl.rows), time.Since(start))
		return &explainRows{plan: plan}, nil
	}
	return &memTableRows{cols: tbl.columns, colTypes: memTableColumnTypes(tbl), dbTypes: tbl.dbTypes, decodedJSONCols: tbl.decodedJSONCols, rows: tbl.rows, asPGArrayCols: tbl.asPGArrayCols}, nil
}

func postJoinUnnestResolvesToJoin(mgr *collections.CollectionManager, sel *SelectStmt, ctes map[string]*memTable) bool {
	if sel == nil || sel.Join == nil || sel.Unnest == nil || !sel.Unnest.AfterJoin {
		return false
	}
	if sel.Unnest.PathIdent != nil && len(sel.Unnest.PathIdent.Parts) > 0 {
		id := sel.Unnest.PathIdent
		if len(id.Parts) >= 2 {
			if _, ok := splitPrimarySourceQualifier(id, sel.From.Alias, sel.From.Name, sel.Join.Alias, sel.Unnest.Alias); ok {
				return false
			}
			if identMatchesSourceQualifier(id, sel.Join.Alias, sel.Join.Table) {
				return true
			}
		}
		root := id.Parts[0]
		fromCols, fromKnown := collectTableRefColumns(sel.From, mgr, ctes)
		if fromKnown && fromCols[root] {
			return false
		}
		if len(id.Parts) >= 2 {
			if _, ok := splitPrimarySourceQualifier(id, sel.Join.Alias, sel.Join.Table, sel.From.Alias, sel.Unnest.Alias); ok {
				return true
			}
		}
		// Only keep native pre-lookup UNNEST when an unqualified post-join path
		// is known to bind to the primary source; otherwise evaluate against the
		// joined row in the extended executor.
		return true
	}
	if sel.Unnest.Path == "" {
		return false
	}
	root := sel.Unnest.Path
	if dot := strings.IndexByte(root, '.'); dot >= 0 {
		root = root[:dot]
	}
	if root == sel.From.Alias || root == sel.From.Name {
		return false
	}
	fromCols, fromKnown := collectTableRefColumns(sel.From, mgr, ctes)
	return !(fromKnown && fromCols[root])
}

func collectionDeclaredColumnNames(meta collections.CollectionMeta) []string {
	if rs := meta.Options.RowSchema; rs != nil && len(rs.Columns) > 0 {
		out := make([]string, len(rs.Columns))
		for i, c := range rs.Columns {
			out[i] = c.Name
		}
		return out
	}
	if meta.Options.DocumentConstraints != nil && len(meta.Options.DocumentConstraints.Columns) > 0 {
		return documentDeclaredAndConstrainedColumns(meta)
	}
	if layout, err := collections.ResolveTypedStorageLayout(meta); err == nil && layout.Enabled && len(layout.Fields) > 0 {
		out := make([]string, len(layout.Fields))
		for i, f := range layout.Fields {
			out[i] = f.Name
		}
		return out
	}
	return nil
}

func (ec *extendedExecCtx) evalSelect(stmt *SelectStmt, outer *outerScope) (*memTable, error) {
	return ec.evalSelectWithMode(stmt, outer, false)
}

func (ec *extendedExecCtx) evalSelectWithMode(stmt *SelectStmt, outer *outerScope, zeroRow bool) (*memTable, error) {
	return ec.evalSelectWithModeHint(stmt, outer, zeroRow, nil)
}

func (ec *extendedExecCtx) evalSelectWithModeHint(stmt *SelectStmt, outer *outerScope, zeroRow bool, rnHint *rowNumberTopKHint) (*memTable, error) {
	if err := ec.ctx.Err(); err != nil {
		return nil, err
	}
	if ec.budget != nil && !ec.budget.needRawBSON && selectStmtNeedsRawBSON(stmt) {
		ec.budget.needRawBSON = true
	}
	if outer == nil {
		stmt = flattenSelectDerivedTables(stmt)
	}
	if stmt.recursive != nil {
		return ec.evalRecursiveCTE(stmt, outer)
	}
	if stmt.setOp != nil {
		if !zeroRow && outer == nil && tryEvalStreamingOuterGroupByHook != nil {
			if streamed, handled, sErr := tryEvalStreamingOuterGroupByHook(ec, stmt, outer, zeroRow, rnHint); sErr != nil {
				return nil, sErr
			} else if handled {
				return streamed, nil
			}
		}
		return ec.evalValuesSetOp(stmt, outer)
	}
	if stmt.Values != nil {
		return ec.evalValuesSource(stmt, outer)
	}

	// Parse and validate OFFSET / LIMIT before materializing CTEs, derived
	// FROM/JOIN sources, WHERE, aggregates, windows, or projections so
	// LIMIT 0 short-circuits all row/expression side effects (e.g. advisory locks).
	offset := 0
	if stmt.Offset != nil {
		v, err := evalStaticParamExpr(stmt.Offset, ec.params)
		if err != nil || v.Kind != query.KindInt64 || v.I64 < 0 {
			return nil, fmt.Errorf("%w: OFFSET must be a non-negative integer", ErrSyntax)
		}
		offset = int(v.I64)
	}
	hasLimit := false
	limit := 0
	if stmt.Limit != nil {
		v, err := evalStaticParamExpr(stmt.Limit, ec.params)
		if err != nil || v.Kind != query.KindInt64 || v.I64 < 0 {
			return nil, fmt.Errorf("%w: LIMIT must be a non-negative integer", ErrSyntax)
		}
		hasLimit = true
		limit = int(v.I64)
	}
	zeroRowMode := zeroRow || (hasLimit && limit == 0)

	if !zeroRowMode && outer == nil && tryEvalStreamingOuterGroupByHook != nil {
		if streamed, handled, sErr := tryEvalStreamingOuterGroupByHook(ec, stmt, outer, zeroRowMode, rnHint); sErr != nil {
			return nil, sErr
		} else if handled {
			return streamed, nil
		}
	}
	if !zeroRowMode && outer == nil && tryEvalSelfCTEScalarAggHook != nil {
		if tbl, handled, sErr := tryEvalSelfCTEScalarAggHook(ec, stmt, outer); sErr != nil {
			return nil, sErr
		} else if handled {
			return tbl, nil
		}
	}

	// 1. Materialize CTEs sequentially in definition order.
	var prevCTEs map[string]*memTable
	var prevSpilledCTEs map[string]*spilledCTERel
	if len(stmt.With) > 0 {
		prevCTEs = make(map[string]*memTable, len(ec.ctes))
		for k, v := range ec.ctes {
			prevCTEs[k] = v
		}
		if len(ec.spilledCTEs) > 0 {
			prevSpilledCTEs = make(map[string]*spilledCTERel, len(ec.spilledCTEs))
			for k, v := range ec.spilledCTEs {
				prevSpilledCTEs[k] = v
			}
		}
		var ownedSpilled []*spilledCTERel
		defer func() {
			ec.ctes = prevCTEs
			ec.spilledCTEs = prevSpilledCTEs
			for _, rel := range ownedSpilled {
				rel.Close()
			}
		}()

		var deferredCTEs map[string]*CTEDef
		var streamDeferred map[string]*CTEDef
		ctePartPlan := inferCTEPartitionHints(stmt)
		for cteIdx, cte := range stmt.With {
			if !zeroRowMode && outer == nil && tryDeferGroupByCTEForWindowTopKHook != nil && !ec.stmtTreeReferencesSpilledCTE(cte.Query) {
				refsStreamDeferred := false
				for defName := range streamDeferred {
					if countCTERefsInSelect(cte.Query, defName) != 0 {
						refsStreamDeferred = true
						break
					}
				}
				if !refsStreamDeferred {
					if deferredCTEs == nil {
						deferredCTEs = make(map[string]*CTEDef)
					}
					deferCTE, dErr := tryDeferGroupByCTEForWindowTopKHook(ec, stmt, cteIdx, deferredCTEs)
					if dErr != nil {
						return nil, dErr
					}
					if deferCTE {
						deferredCTEs[cte.Name] = cte
						continue
					}
				}
			}
			if !ec.stmtTreeReferencesSpilledCTE(cte.Query) && tryDeferStreamCTE(ec, stmt, outer, zeroRowMode, cteIdx, streamDeferred) {
				if streamDeferred == nil {
					streamDeferred = make(map[string]*CTEDef)
				}
				streamDeferred[cte.Name] = cte
				continue
			}
			var cteHint *rowNumberTopKHint
			if !zeroRowMode {
				if h, ok := matchSingleRowNumberCTE(stmt, cteIdx, ec.params); ok {
					cteHint = h
				}
			}
			if !zeroRowMode && outer == nil && tryEvalDeferredWindowTopKCTEHook != nil && len(deferredCTEs) > 0 {
				mat, handled, dErr := tryEvalDeferredWindowTopKCTEHook(ec, stmt, cteIdx, cteHint, deferredCTEs)
				if dErr != nil {
					return nil, dErr
				}
				if handled {
					if len(cte.Columns) > 0 {
						if len(cte.Columns) != len(mat.columns) {
							return nil, fmt.Errorf("%w: CTE %q declares %d columns, query produces %d", ErrSyntax, cte.Name, len(cte.Columns), len(mat.columns))
						}
						renamed := newMemTable(cte.Columns)
						renamed.inheritColumnMetadata(mat)
						renamed.rows = mat.rows
						mat = renamed
					} else {
						mat = normalizeDerivedMemTable(mat, cte.Query)
					}
					ec.ctes[cte.Name] = mat
					delete(ec.spilledCTEs, cte.Name)
					continue
				}
			}
			if len(streamDeferred) > 0 {
				mat, handled, sErr := tryEvalDeferredStreamCTE(ec, stmt, outer, zeroRowMode, cteIdx, streamDeferred)
				if sErr != nil {
					return nil, sErr
				}
				if handled {
					if len(cte.Columns) > 0 {
						if len(cte.Columns) != len(mat.columns) {
							return nil, fmt.Errorf("%w: CTE %q declares %d columns, query produces %d", ErrSyntax, cte.Name, len(cte.Columns), len(mat.columns))
						}
						renamed := newMemTable(cte.Columns)
						renamed.inheritColumnMetadata(mat)
						renamed.rows = mat.rows
						mat = renamed
					} else {
						mat = normalizeDerivedMemTable(mat, cte.Query)
					}
					ec.ctes[cte.Name] = mat
					delete(ec.spilledCTEs, cte.Name)
					continue
				}
				if err := materializeDeferredCTEsForQuery(ec, stmt, outer, zeroRowMode, cte.Query, streamDeferred); err != nil {
					return nil, err
				}
			}
			if len(deferredCTEs) > 0 {
				if err := materializeDeferredCTEsForQuery(ec, stmt, outer, zeroRowMode, cte.Query, deferredCTEs); err != nil {
					return nil, err
				}
			}
			if mat, spRel, handled, sErr := ec.tryEvalSpillableCTE(cte, outer, zeroRowMode, cteHint, ctePartPlan); sErr != nil {
				return nil, sErr
			} else if handled {
				if spRel != nil {
					ownedSpilled = append(ownedSpilled, spRel)
					if ec.spilledCTEs == nil {
						ec.spilledCTEs = make(map[string]*spilledCTERel, len(stmt.With))
					}
					ec.spilledCTEs[cte.Name] = spRel
					delete(ec.ctes, cte.Name)
				} else {
					ec.ctes[cte.Name] = mat
					delete(ec.spilledCTEs, cte.Name)
				}
				continue
			}
			mat, err := ec.evalSelectWithModeHint(cte.Query, outer, zeroRowMode, cteHint)
			if err != nil {
				return nil, err
			}
			if len(cte.Columns) > 0 {
				if len(cte.Columns) != len(mat.columns) {
					return nil, fmt.Errorf("%w: CTE %q declares %d columns, query produces %d", ErrSyntax, cte.Name, len(cte.Columns), len(mat.columns))
				}
				renamed := newMemTable(cte.Columns)
				renamed.inheritColumnMetadata(mat)
				renamed.rows = mat.rows
				mat = renamed
			} else {
				mat = normalizeDerivedMemTable(mat, cte.Query)
			}
			ec.ctes[cte.Name] = mat
			delete(ec.spilledCTEs, cte.Name)
		}
		if len(streamDeferred) > 0 {
			if tbl, handled, sErr := tryEvalDeferredStreamCTEsForMain(ec, stmt, outer, zeroRowMode, streamDeferred); sErr != nil {
				return nil, sErr
			} else if handled {
				return tbl, nil
			}
			if err := materializeRemainingDeferredCTEs(ec, stmt, outer, zeroRowMode, streamDeferred); err != nil {
				return nil, err
			}
		}
		if len(deferredCTEs) > 0 {
			if err := materializeRemainingDeferredCTEs(ec, stmt, outer, zeroRowMode, deferredCTEs); err != nil {
				return nil, err
			}
		}
	}

	// Pre-load decorrelation fast path: rewrite single-table WHERE EXISTS / NOT EXISTS,
	// uncorrelated IN / NOT IN, and uncorrelated scalar subqueries in WHERE/SELECT/HAVING
	// into native columnar predicates/literals so large tables skip memTable materialization.
	var preResolvedWhere Expr
	var preResolvedSelect []SelectItem
	var preResolvedHaving Expr
	if !zeroRowMode && ec.loadTable == nil && stmt.HasExtended && !ec.stmtTreeReferencesSpilledCTE(stmt) {
		tbl, resolvedWhere, resolvedSelect, resolvedHaving, handled, dErr := ec.tryExecNativeDecorrelatedWhere(stmt, outer)
		if dErr != nil {
			return nil, dErr
		}
		if handled {
			return tbl, nil
		}
		preResolvedWhere = resolvedWhere
		preResolvedSelect = resolvedSelect
		preResolvedHaving = resolvedHaving
	}

	if !zeroRowMode && outer == nil && ec.loadTable == nil && stmt.HasExtended && !ec.stmtTreeReferencesSpilledCTE(stmt) {
		if tbl, handled, wErr := ec.tryEvalWindowOverNativeGroupBy(stmt, preResolvedWhere, preResolvedHaving, rnHint); wErr != nil {
			return nil, wErr
		} else if handled {
			return tbl, nil
		}
		if rnHint != nil {
			if tbl, handled, kErr := ec.tryEvalColumnarWindowTopK(stmt, preResolvedWhere, rnHint); kErr != nil {
				return nil, kErr
			} else if handled {
				return tbl, nil
			}
		}
	}

	if !zeroRowMode && outer == nil && ec.loadTable == nil {
		if tbl, handled, jErr := ec.tryExecSpillOrPushdownJoinSelect(stmt, outer, zeroRowMode, rnHint); jErr != nil {
			return nil, jErr
		} else if handled {
			return tbl, nil
		}
	}

	// Fast path: if this sub-SELECT has no extended features, no CTE reference,
	// no view reference, and a real collection, delegate directly to TreeDB/query!
	// Skip the native fast path for SELECT * over a RowSchema collection so
	// derived/subquery tables materialize every declared schema column rather
	// than collapsing to (_id, _doc).
	if !zeroRowMode && ec.loadTable == nil && !stmt.HasExtended && stmt.From.Name != "" && stmt.From.Subquery == nil && (stmt.Join == nil || stmt.Join.Subquery == nil) {
		if !ec.hasCTE(stmt.From.Name) {
			hasStar := false
			for _, item := range stmt.Select {
				if item.Star {
					hasStar = true
					break
				}
			}
			joinIsCTEOrView := false
			joinHasRowSchema := false
			if stmt.Join != nil {
				if ec.hasCTE(stmt.Join.Table) {
					joinIsCTEOrView = true
				} else if jcol, err := ec.mgr.OpenCollection(stmt.Join.Table); errors.Is(err, collections.ErrCollectionNotFound) {
					joinIsCTEOrView = true
				} else if err == nil {
					jm := jcol.Meta()
					if len(collectionDeclaredColumnNames(jm)) > 0 {
						joinHasRowSchema = true
					}
				}
			}
			selIsPart, pErr := selectInvolvesPartitionedParent(ec.mgr, stmt)
			if pErr != nil {
				return nil, pErr
			}
			if !joinIsCTEOrView && !selIsPart && !postJoinUnnestResolvesToJoin(ec.mgr, stmt, ec.allCTESchemas()) {
				col, err := ec.mgr.OpenCollection(stmt.From.Name)
				if err == nil {
					meta := col.Meta()
					fromHasRowSchema := len(collectionDeclaredColumnNames(meta)) > 0
					lookupMeta := func(name string) (collections.CollectionMeta, bool) {
						jc, jErr := ec.mgr.OpenCollection(name)
						if jErr != nil {
							return collections.CollectionMeta{}, false
						}
						return jc.Meta(), true
					}
					if (!hasStar || (!fromHasRowSchema && !joinHasRowSchema)) && !selectHasMixedJSONWithLookup(stmt, meta, lookupMeta) {
						return ec.evalNativeSelect(col, stmt, meta.Options.RowSchema)
					}
				} else if !errors.Is(err, collections.ErrCollectionNotFound) {
					return nil, err
				}
			}
		}
	}

	// 2. Build FROM source memTable.
	var src *memTable
	var err error
	primaryAlias := stmt.From.Alias
	if primaryAlias == "" {
		if stmt.From.TableFunc != nil {
			primaryAlias = strings.ToLower(stmt.From.TableFunc.Name)
		} else {
			primaryAlias = stmt.From.Name
		}
	}

	if stmt.From.Name == "" && stmt.From.Subquery == nil && stmt.From.TableFunc == nil {
		// Literal SELECT without FROM: 1 empty row (or 0 rows in zero-row mode).
		src = newMemTable(nil)
		if !zeroRowMode {
			src.rows = [][]query.Value{{}}
		}
	} else if stmt.From.TableFunc != nil {
		if zeroRowMode {
			src, err = ec.evalTableFuncZeroRow(stmt.From.TableFunc, stmt.From.Alias, stmt.From.ColumnAliases, outer)
		} else {
			src, err = ec.evalTableFunc(stmt.From.TableFunc, stmt.From.Alias, stmt.From.ColumnAliases, outer)
		}
		if err != nil {
			return nil, err
		}
		if zeroRowMode {
			src.rows = nil
		}
	} else if stmt.From.Subquery != nil {
		var subHint *rowNumberTopKHint
		if !zeroRowMode && stmt.Unnest == nil && stmt.Join == nil && len(stmt.ExtraJoins) == 0 && stmt.Where != nil {
			if h, ok := matchSingleRowNumberSubquery(stmt.From.Subquery, stmt.Where, stmt.From.Alias, "", stmt.From.ColumnAliases, ec.params); ok {
				subHint = h
			}
		}
		subTbl, err := ec.evalSelectWithModeHint(stmt.From.Subquery, outer, zeroRowMode, subHint)
		if err != nil {
			return nil, err
		}
		subTbl = normalizeDerivedMemTable(subTbl, stmt.From.Subquery)
		if len(stmt.From.ColumnAliases) > 0 {
			subTbl, err = renameMemTableColumns(subTbl, stmt.From.Alias, stmt.From.ColumnAliases)
			if err != nil {
				return nil, err
			}
		}
		src = subTbl.cloneWithAlias(stmt.From.Alias, "")
		if zeroRowMode {
			src.rows = nil
		}
	} else if bound, ok := ec.cb1b5LookupBoundFrom(stmt, stmt.From.Alias); ok {
		src = bound
		if zeroRowMode {
			src.rows = nil
		}
	} else {
		proj := ec.buildMemTableProjection(stmt, stmt.From.Name, primaryAlias)
		if stmt.Join == nil && len(stmt.ExtraJoins) == 0 {
			if stmt.Unnest == nil {
				proj.where = stmt.Where
				proj.partWhere = stmt.Where
			} else if stmt.Where != nil {
				// Keep partition pruning for base-table conjuncts while
				// disabling scan-filter pushdown when UNNEST is present.
				proj.partWhere = filterWhereConjunctsExcludingAlias(stmt.Where, stmt.Unnest.Alias, primaryAlias, stmt.From.Name)
			}
		}
		if ec.loadTable == nil {
			if semiWhere, emptyJoin := ec.buildSmallSideSemiJoinPushdown(stmt, primaryAlias); emptyJoin {
				proj.emptyResult = true
			} else if semiWhere != nil {
				if proj.where != nil {
					proj.where = &BinaryExpr{Op: query.OpAnd, Left: semiWhere, Right: proj.where}
				} else {
					proj.where = semiWhere
				}
			}
		}
		if zeroRowMode {
			proj.emptyResult = true
		}
		src, err = ec.loadTableSourceWithProjection(stmt.From.Name, stmt.From.Alias, proj)
		if err != nil {
			return nil, err
		}
		if zeroRowMode {
			src.rows = nil
		}
	}

	qualStar := selectHasQualifiedStar(stmt)
	var starSpans []starSourceSpan
	if qualStar {
		fromAlias, fromTable := starRefNames(stmt.From)
		starSpans = append(starSpans, starSourceSpan{alias: fromAlias, table: fromTable, start: 0, end: len(src.columns), populate: stmt.From.TableFunc.IsPGPopulateRecord()})
	}

	// 2b. Apply pre-JOIN UNNEST if present.
	if stmt.Unnest != nil && !stmt.Unnest.AfterJoin {
		src, err = ec.applyMemUnnest(src, stmt.Unnest)
		if err != nil {
			return nil, err
		}
	}

	// 3. Apply JOIN(s) if present (including comma-separated FROM cross-joins).
	applyJoin := func(j *JoinClause, leftAlias, leftTable string) error {
		rightAlias := j.Alias
		if rightAlias == "" {
			if j.TableFunc != nil {
				rightAlias = strings.ToLower(j.TableFunc.Name)
			} else {
				rightAlias = j.Table
			}
		}
		var rightTbl *memTable
		var jErr error
		if j.Lateral || j.TableFunc != nil {
			corr, leftScope, cErr := ec.lateralJoinIsCorrelated(stmt, j, outer, src)
			if cErr != nil {
				return cErr
			}
			if corr {
				if !j.Lateral {
					return fmt.Errorf("%w: correlated LATERAL references to FROM items on its left are not supported", ErrUnsupportedSQL)
				}
				rightStart := len(src.columns)
				var nRight int
				src, nRight, jErr = ec.execLateralJoin(src, leftAlias, leftTable, j, rightAlias, outer, leftScope)
				if qualStar && jErr == nil {
					jAlias, jTable := starRefNames(TableRef{Name: j.Table, Subquery: j.Subquery, TableFunc: j.TableFunc, Alias: j.Alias})
					starSpans = append(starSpans, starSourceSpan{alias: jAlias, table: jTable, start: rightStart, end: rightStart + nRight, populate: j.TableFunc.IsPGPopulateRecord()})
				}
				return jErr
			}
		}
		if j.TableFunc != nil {
			if zeroRowMode {
				rightTbl, jErr = ec.evalTableFuncZeroRow(j.TableFunc, j.Alias, j.ColumnAliases, outer)
			} else {
				rightTbl, jErr = ec.evalTableFunc(j.TableFunc, j.Alias, j.ColumnAliases, outer)
			}
			if jErr != nil {
				return jErr
			}
			if zeroRowMode {
				rightTbl.rows = nil
			}
		} else if j.Subquery != nil {
			subTbl, sErr := ec.evalSelectWithMode(j.Subquery, outer, zeroRowMode)
			if sErr != nil {
				return sErr
			}
			subTbl = normalizeDerivedMemTable(subTbl, j.Subquery)
			if len(j.ColumnAliases) > 0 {
				subTbl, sErr = renameMemTableColumns(subTbl, rightAlias, j.ColumnAliases)
				if sErr != nil {
					return sErr
				}
			}
			rightTbl = subTbl.cloneWithAlias(rightAlias, "")
			if zeroRowMode {
				rightTbl.rows = nil
			}
		} else {
			rproj := ec.buildMemTableProjection(stmt, j.Table, rightAlias)
			if zeroRowMode {
				rproj.emptyResult = true
			}
			rightTbl, jErr = ec.loadTableSourceWithProjection(j.Table, rightAlias, rproj)
			if jErr != nil {
				return jErr
			}
			if zeroRowMode {
				rightTbl.rows = nil
			}
		}
		rightStart := len(src.columns)
		src, jErr = ec.execMemJoin(src, leftAlias, leftTable, rightTbl, rightAlias, j)
		if qualStar && jErr == nil {
			jAlias, jTable := starRefNames(TableRef{Name: j.Table, Subquery: j.Subquery, TableFunc: j.TableFunc, Alias: j.Alias})
			starSpans = append(starSpans, starSourceSpan{alias: jAlias, table: jTable, start: rightStart, end: rightStart + len(rightTbl.columns), populate: j.TableFunc.IsPGPopulateRecord()})
		}
		return jErr
	}
	if stmt.Join != nil {
		if err := applyJoin(stmt.Join, primaryAlias, stmt.From.Name); err != nil {
			return nil, err
		}
	}
	for _, ej := range stmt.ExtraJoins {
		if err := applyJoin(ej, "", ""); err != nil {
			return nil, err
		}
	}

	// 3b. Apply post-JOIN UNNEST if present (so UNNEST can reference joined table columns).
	if stmt.Unnest != nil && stmt.Unnest.AfterJoin {
		src, err = ec.applyMemUnnest(src, stmt.Unnest)
		if err != nil {
			return nil, err
		}
	}

	// Build current scope for resolving subqueries inside WHERE / SELECT / HAVING / ORDER BY.
	curScope := &outerScope{
		aliases: make(map[string]bool),
		columns: make(map[string]bool),
	}
	if len(src.populateCols) > 0 {
		curScope.populateTable = src
	}
	if outer != nil {
		for k, v := range outer.aliases {
			curScope.aliases[k] = v
		}
		for k, v := range outer.columns {
			curScope.columns[k] = v
		}
	}
	registerScopeSourceAlias(curScope.aliases, stmt.From.Name, primaryAlias)
	if stmt.Unnest != nil && stmt.Unnest.Alias != "" {
		curScope.aliases[stmt.Unnest.Alias] = true
	}
	if stmt.Join != nil {
		jAlias := stmt.Join.Alias
		if jAlias == "" && stmt.Join.TableFunc != nil {
			jAlias = strings.ToLower(stmt.Join.TableFunc.Name)
		}
		registerScopeSourceAlias(curScope.aliases, stmt.Join.Table, jAlias)
	}
	for _, ej := range stmt.ExtraJoins {
		ejAlias := ej.Alias
		if ejAlias == "" && ej.TableFunc != nil {
			ejAlias = strings.ToLower(ej.TableFunc.Name)
		}
		registerScopeSourceAlias(curScope.aliases, ej.Table, ejAlias)
	}
	for _, c := range src.columns {
		curScope.columns[c] = true
	}

	src.databaseName = DatabaseNameFromContext(ec.ctx)
	src.catalogCtx = ec.ctx
	src.sessionLookup = SessionParamLookupFromContext(ec.ctx)

	// 4. Resolve subqueries in WHERE and filter rows.
	if stmt.Where != nil {
		if zeroRowMode {
			if exprHasSubquery(stmt.Where) {
				if err := ec.validateSubqueriesZeroRow(stmt.Where, curScope); err != nil {
					return nil, err
				}
			} else if _, err := compileMemExpr(stmt.Where, src, ec.params); err != nil {
				return nil, err
			}
		} else {
			resolvedWhere := preResolvedWhere
			if resolvedWhere == nil {
				var err error
				resolvedWhere, err = ec.resolveSubqueriesInExpr(stmt.Where, curScope, src)
				if err != nil {
					return nil, err
				}
			}
			ce, err := compileMemExpr(resolvedWhere, src, ec.params)
			if err != nil {
				return nil, err
			}
			filtered := make([][]query.Value, 0, len(src.rows))
			for _, row := range src.rows {
				ok, err := ce.evalBool(row)
				if err != nil {
					return nil, err
				}
				if ok {
					filtered = append(filtered, row)
				}
			}
			src.rows = filtered
		}
	}

	// When WHERE (or an empty FROM source) eliminates all outer rows and the
	// query cannot emit a row from an ungrouped aggregate/HAVING, defer scalar
	// and EXISTS subqueries in SELECT/GROUP BY/HAVING/ORDER BY to zero-row
	// validation so volatile subqueries are never executed.
	zeroRowOutput := zeroRowMode
	if !zeroRowOutput && len(src.rows) == 0 {
		hasUngroupedAgg := false
		if len(stmt.GroupBy) == 0 {
			hasUngroupedAgg = stmt.Having != nil
			if !hasUngroupedAgg {
				for _, item := range stmt.Select {
					if !item.Star && containsNonWindowAggregate(item.Expr) {
						hasUngroupedAgg = true
						break
					}
				}
			}
			if !hasUngroupedAgg {
				for _, ob := range stmt.OrderBy {
					if containsNonWindowAggregate(ob.Expr) {
						hasUngroupedAgg = true
						break
					}
				}
			}
		}
		if !hasUngroupedAgg {
			zeroRowOutput = true
		}
	}
	shouldValidateZeroRow := func(e Expr) bool {
		return zeroRowMode || (zeroRowOutput && !exprHasInSubquery(e))
	}

	// 5. Resolve subqueries in SELECT, GROUP BY, HAVING, ORDER BY.
	selectList := stmt.Select
	var qualStarLabels map[int]string
	if qualStar {
		selectList, qualStarLabels, err = expandQualifiedStars(stmt.Select, starSpans, src, outer)
		if err != nil {
			return nil, err
		}
	}
	selItems := make([]SelectItem, len(selectList))
	if !qualStar && len(preResolvedSelect) == len(selectList) {
		copy(selItems, preResolvedSelect)
	} else {
		for i, item := range selectList {
			selItems[i] = item
			if !item.Star && item.Expr != nil {
				if shouldValidateZeroRow(item.Expr) {
					if err := ec.validateSubqueriesZeroRow(item.Expr, curScope); err != nil {
						return nil, err
					}
				} else {
					re, err := ec.resolveSubqueriesInExpr(item.Expr, curScope, src)
					if err != nil {
						return nil, err
					}
					selItems[i].Expr = re
				}
			}
		}
	}
	groupBy := make([]Expr, len(stmt.GroupBy))
	groupByPositional := make([]bool, len(stmt.GroupBy))
	for i, ge := range stmt.GroupBy {
		if lit, ok := ge.(*LiteralExpr); ok && lit.Val.Kind == query.KindInt64 {
			groupByPositional[i] = true
		}
		if shouldValidateZeroRow(ge) {
			if err := ec.validateSubqueriesZeroRow(ge, curScope); err != nil {
				return nil, err
			}
			groupBy[i] = ge
		} else {
			re, err := ec.resolveSubqueriesInExpr(ge, curScope, src)
			if err != nil {
				return nil, err
			}
			groupBy[i] = re
		}
	}
	var having Expr
	if stmt.Having != nil {
		if preResolvedHaving != nil {
			having = preResolvedHaving
		} else if shouldValidateZeroRow(stmt.Having) {
			if err := ec.validateSubqueriesZeroRow(stmt.Having, curScope); err != nil {
				return nil, err
			}
			having = stmt.Having
		} else {
			having, err = ec.resolveSubqueriesInExpr(stmt.Having, curScope, src)
			if err != nil {
				return nil, err
			}
		}
	}
	orderBy := make([]OrderByItem, len(stmt.OrderBy))
	orderByPositional := make([]bool, len(stmt.OrderBy))
	for i, ob := range stmt.OrderBy {
		orderBy[i] = ob
		if lit, ok := ob.Expr.(*LiteralExpr); ok && lit.Val.Kind == query.KindInt64 {
			orderByPositional[i] = true
		}
		if shouldValidateZeroRow(ob.Expr) {
			if err := ec.validateSubqueriesZeroRow(ob.Expr, curScope); err != nil {
				return nil, err
			}
		} else {
			re, err := ec.resolveSubqueriesInExpr(ob.Expr, curScope, src)
			if err != nil {
				return nil, err
			}
			orderBy[i].Expr = re
		}
	}

	// 6. GROUP BY & Aggregates & HAVING.
	hasAgg := len(groupBy) > 0 || having != nil
	if !hasAgg {
		for _, item := range selItems {
			if !item.Star && containsNonWindowAggregate(item.Expr) {
				hasAgg = true
				break
			}
		}
	}
	if !hasAgg {
		for _, ob := range orderBy {
			if containsNonWindowAggregate(ob.Expr) {
				hasAgg = true
				break
			}
		}
	}

	expandedStarLabels := qualStarLabels
	if hasAgg {
		hasStar := false
		for _, item := range selItems {
			if item.Star {
				hasStar = true
				break
			}
		}
		if hasStar {
			expanded := make([]SelectItem, 0, len(selItems)+len(src.columns))
			prevLabels := expandedStarLabels
			expandedStarLabels = make(map[int]string, len(src.columns)+len(prevLabels))
			for i, item := range selItems {
				if !item.Star {
					if lbl, ok := prevLabels[i]; ok {
						expandedStarLabels[len(expanded)] = lbl
					}
					expanded = append(expanded, item)
					continue
				}
				for colIdx, colName := range src.columns {
					if src.isHidden(colIdx) {
						continue
					}
					var expr Expr
					if idx, ok := src.colIndex[colName]; ok && idx == colIdx {
						expr = &IdentExpr{Parts: []string{colName}, quotedParts: []bool{true}}
					} else {
						slotKey := fmt.Sprintf("__src_slot_%d", colIdx)
						src.colIndex[slotKey] = colIdx
						expr = &IdentExpr{Parts: []string{slotKey}}
					}
					expandedStarLabels[len(expanded)] = colName
					expanded = append(expanded, SelectItem{Expr: expr})
				}
			}
			selItems = expanded
		}
	}

	// Capture default projected column names BEFORE GROUP BY and window rewriting
	// replace expressions with synthetic identifiers (__grp_N, __agg_N, __win_N).
	origColNames := make([]string, len(selItems))
	for i, item := range selItems {
		if item.Star {
			continue
		}
		if lbl, ok := expandedStarLabels[i]; ok {
			origColNames[i] = lbl
		} else if item.Alias != "" {
			origColNames[i] = item.Alias
		} else {
			origColNames[i] = src.defaultProjectionName(item.Expr, fmt.Sprintf("col%d", i))
		}
	}

	// Capture bare ORDER BY identifiers BEFORE GROUP BY / window rewriting so
	// synthetic identifiers (__grp_N, __agg_N, __win_N) can never be misbound to
	// an unrelated SELECT alias with the same name.
	origOrderByAlias := make([]string, len(orderBy))
	for i, ob := range orderBy {
		if i < len(orderByPositional) && orderByPositional[i] {
			continue
		}
		if id, ok := ob.Expr.(*IdentExpr); ok && len(id.Parts) == 1 {
			origOrderByAlias[i] = id.Parts[0]
		}
	}

	// On zero-row paths, deferred scalar/EXISTS subqueries have already been
	// validated by validateSubqueriesZeroRow and will never be evaluated on a row.
	// Replace them with NULL after capturing display names and ORDER BY aliases so
	// GROUP BY, HAVING, aggregate, window, and ORDER BY compilers never see
	// unresolved subquery AST nodes.
	if zeroRowMode || zeroRowOutput {
		for i := range selItems {
			if !selItems[i].Star && selItems[i].Expr != nil {
				selItems[i].Expr = replaceDeferredSubqueriesWithNull(selItems[i].Expr)
			}
		}
		for i := range groupBy {
			groupBy[i] = replaceDeferredSubqueriesWithNull(groupBy[i])
		}
		having = replaceDeferredSubqueriesWithNull(having)
		for i := range orderBy {
			orderBy[i].Expr = replaceDeferredSubqueriesWithNull(orderBy[i].Expr)
		}
	}

	if hasAgg {
		src, selItems, orderBy, err = ec.execMemGroupBy(src, selItems, groupBy, groupByPositional, having, orderBy, orderByPositional)
		if err != nil {
			return nil, err
		}
		if zeroRowMode {
			src.rows = nil
		}
	}

	// 7. Window functions stage (evaluated after GROUP BY / HAVING, before SELECT projection).
	visibleCols := len(src.columns)
	winPlan := newWindowEvalPlan(src.colIndex)
	for i := range selItems {
		if selItems[i].Alias != "" {
			winPlan.reserveIdent(selItems[i].Alias)
		}
		if !selItems[i].Star && selItems[i].Expr != nil {
			winPlan.reserveExprIdents(selItems[i].Expr)
		}
	}
	for i := range orderBy {
		winPlan.reserveExprIdents(orderBy[i].Expr)
	}
	for i := range selItems {
		if !selItems[i].Star && selItems[i].Expr != nil {
			selItems[i].Expr = winPlan.rewriteExpr(selItems[i].Expr)
		}
	}
	for i := range orderBy {
		orderBy[i].Expr = winPlan.rewriteExpr(orderBy[i].Expr)
	}
	if len(winPlan.exprs) > 0 {
		if rnHintMatchesPlan(stmt, selItems, winPlan, rnHint) {
			if err := evalWindowTopK(ec.ctx, src, winPlan.exprs[0], rnHint.kind, winPlan.names[0], rnHint.maxRN, ec.params, ec.budget); err != nil {
				return nil, err
			}
		} else if err := evalWindows(src, winPlan, ec.params, ec.budget); err != nil {
			return nil, err
		}
		// Propagate inferred SQLType (incl. JSONB[], JSONB, UUID, DATE, etc.)
		// onto synthetic window output slots without mutating shared CTE slices.
		if len(src.scalarTypes) > 0 {
			newTypes := make([]string, len(src.scalarTypes), len(src.columns))
			copy(newTypes, src.scalarTypes)
			src.scalarTypes = newTypes
		}
		if len(src.asJSONBCols) > 0 {
			newJSONB := make([]bool, len(src.asJSONBCols), len(src.columns))
			copy(newJSONB, src.asJSONBCols)
			src.asJSONBCols = newJSONB
		}
		if len(src.decodedJSONCols) > 0 {
			newDec := make([]bool, len(src.decodedJSONCols), len(src.columns))
			copy(newDec, src.decodedJSONCols)
			src.decodedJSONCols = newDec
		}
		winScope := src.exprTypeScope()
		for wIdx, we := range winPlan.exprs {
			colIdx, ok := src.colIndex[winPlan.names[wIdx]]
			if !ok {
				continue
			}
			wt := projectedScalarTypeForMem(we, winScope, src.lookupColumnType)
			setMemScalarType(&src.scalarTypes, colIdx, sqlTypeToMemScalarString(wt))
			if wt.IsJSONScalar() {
				markAsPGArrayCol(&src.asJSONBCols, colIdx)
			}
			if we != nil && we.Func != nil && len(we.Func.Args) >= 1 {
				switch strings.ToUpper(we.Func.Name) {
				case "FIRST_VALUE", "LAST_VALUE", "NTH_VALUE", "MIN", "MAX":
					if exprHasMixedJSON(we.Func.Args[0], src.isDecodedJSONIdent) {
						markAsPGArrayCol(&src.asJSONBCols, colIdx)
					} else if exprIsJSON(we.Func.Args[0], src.isDecodedJSONIdent) {
						markAsPGArrayCol(&src.decodedJSONCols, colIdx)
					}
				case "LAG", "LEAD":
					if lagLeadHasMixedJSON(we.Func.Args, src.isDecodedJSONIdent) {
						markAsPGArrayCol(&src.asJSONBCols, colIdx)
					} else if exprIsJSON(we.Func.Args[0], src.isDecodedJSONIdent) &&
						(len(we.Func.Args) < 3 || exprIsJSON(we.Func.Args[2], src.isDecodedJSONIdent)) {
						markAsPGArrayCol(&src.decodedJSONCols, colIdx)
					}
				}
			}
		}
	}

	// 8. ORDER BY (computed against pre-projection + projected aliases).
	// Evaluate projected columns first so ORDER BY can reference aliases or ordinals,
	// while also keeping access to pre-projection columns if ORDER BY references a non-projected column!
	var outCols []string
	var projExprs []*compiledMemExpr
	var outItemExprs []Expr
	var outAsPGArrayCols []bool
	var outAsJSONBCols, outDecodedJSONCols, outPopulateCols, outDocBackedCols []bool
	var outScalarTypes []string
	var outDBTypes []string
	aliasToOutIdx := make(map[string]int, len(selItems))
	if src != nil {
		qt, err := collectSelectQuantifiedParamTargets(stmt, src.exprTypeScope())
		if err != nil {
			return nil, err
		}
		if len(qt) > 0 {
			src.quantifiedTargets = qt
		}
	}

	for i, item := range selItems {
		if item.Star {
			for colIdx := 0; colIdx < visibleCols; colIdx++ {
				if src.isHidden(colIdx) {
					continue
				}
				colName := src.columns[colIdx]
				outIdx := len(outCols)
				outCols = append(outCols, colName)
				cIdx := colIdx
				projExprs = append(projExprs, &compiledMemExpr{slotOnly: true, slotIdx: cIdx})
				outItemExprs = append(outItemExprs, nil)
				if src.isPGArray(cIdx) {
					markAsPGArrayCol(&outAsPGArrayCols, outIdx)
				}
				if src.isPopulateCol(cIdx) {
					markAsPGArrayCol(&outPopulateCols, outIdx)
				}
				if src.isJSONB(cIdx) {
					markAsPGArrayCol(&outAsJSONBCols, outIdx)
				}
				if src.isDecodedJSON(cIdx) {
					markAsPGArrayCol(&outDecodedJSONCols, outIdx)
				}
				if src.isDocBackedCol(cIdx) {
					markAsPGArrayCol(&outDocBackedCols, outIdx)
				}
				if cIdx < len(src.scalarTypes) {
					setMemScalarType(&outScalarTypes, outIdx, src.scalarTypes[cIdx])
				}
				if cIdx < len(src.dbTypes) && src.dbTypes[cIdx] != "" {
					setMemScalarType(&outDBTypes, outIdx, src.dbTypes[cIdx])
				}
			}
			continue
		}
		colName := origColNames[i]
		if colName == "" {
			colName = src.defaultProjectionName(item.Expr, fmt.Sprintf("col%d", i))
		}
		if zeroRowOutput && exprHasSubquery(item.Expr) {
			outIdx := len(outCols)
			outCols = append(outCols, colName)
			projExprs = append(projExprs, nil)
			outItemExprs = append(outItemExprs, item.Expr)
			if item.Alias != "" {
				aliasToOutIdx[item.Alias] = outIdx
			}
			continue
		}
		ce, err := compileMemExpr(item.Expr, src, ec.params)
		if err != nil {
			return nil, err
		}
		outIdx := len(outCols)
		outCols = append(outCols, colName)
		projExprs = append(projExprs, ce)
		outItemExprs = append(outItemExprs, item.Expr)
		if ce.slotOnly && ce.slotIdx < len(src.scalarTypes) && src.scalarTypes[ce.slotIdx] != "" {
			setMemScalarType(&outScalarTypes, outIdx, src.scalarTypes[ce.slotIdx])
		} else {
			setMemScalarType(&outScalarTypes, outIdx, sqlTypeToMemScalarString(projectedScalarTypeForMem(item.Expr, src.exprTypeScope(), src.lookupColumnType)))
		}
		if ce.slotOnly && ce.slotIdx < len(src.dbTypes) && src.dbTypes[ce.slotIdx] != "" {
			setMemScalarType(&outDBTypes, outIdx, src.dbTypes[ce.slotIdx])
		}
		if item.Alias == "" && ce.slotOnly && src.isPopulateCol(ce.slotIdx) {
			markAsPGArrayCol(&outPopulateCols, outIdx)
		}
		if ce.slotOnly && src.isDocBackedCol(ce.slotIdx) {
			markAsPGArrayCol(&outDocBackedCols, outIdx)
		} else if id, ok := item.Expr.(*IdentExpr); ok {
			if s, _, resolved := src.resolveIdentParts(id); resolved && src.isDocBackedCol(s) {
				markAsPGArrayCol(&outDocBackedCols, outIdx)
			}
		}
		if (ce.slotOnly && src.isPGArray(ce.slotIdx)) || exprProducesPGArray(item.Expr, func(id *IdentExpr) bool {
			if slot, subPath, ok := src.resolveIdent(id); ok && subPath == "" {
				return src.isPGArray(slot)
			}
			return false
		}) {
			markAsPGArrayCol(&outAsPGArrayCols, outIdx)
		} else if (ce.slotOnly && src.isJSONB(ce.slotIdx)) || classifySQLJSONBExpr(item.Expr, src.lookupColumnType) == sqlJSONBYes {
			markAsPGArrayCol(&outAsJSONBCols, outIdx)
		}
		if exprHasMixedJSON(item.Expr, src.isDecodedJSONIdent) {
			projExprs[outIdx] = compileMixedJSONNormalizedExpr(item.Expr, src, ec.params)
			markAsPGArrayCol(&outAsJSONBCols, outIdx)
		} else {
			isDecJSON := (ce.slotOnly && src.isDecodedJSON(ce.slotIdx)) || exprIsJSON(item.Expr, src.isDecodedJSONIdent)
			if isDecJSON {
				if jp, ok := item.Expr.(*JSONPathExpr); ok && !jp.AsText && len(jp.Path) == 1 {
					if id, ok := jp.Target.(*IdentExpr); ok && len(id.Parts) == 1 {
						if isRoot, _ := src.resolveMemJSONTarget(id.Parts[0]); isRoot {
							if slot, exists := src.colIndex[id.Parts[0]+"."+jp.Path[0]]; exists && !src.isDecodedJSON(slot) {
								isDecJSON = false
							}
						}
					}
				}
			}
			if isDecJSON {
				markAsPGArrayCol(&outDecodedJSONCols, outIdx)
			}
		}
		if item.Alias != "" {
			aliasToOutIdx[item.Alias] = outIdx
		}
	}

	if zeroRowOutput {
		for _, ob := range stmt.OrderBy {
			if lit, ok := ob.Expr.(*LiteralExpr); ok && lit.Val.Kind == query.KindInt64 {
				if lit.Val.I64 < 1 || lit.Val.I64 > int64(len(outCols)) {
					return nil, fmt.Errorf("%w: ORDER BY position %d out of range (1..%d)", ErrSyntax, lit.Val.I64, len(outCols))
				}
			}
		}
		res := newMemTable(outCols)
		res.databaseName = src.databaseName
		res.asPGArrayCols = outAsPGArrayCols
		res.asJSONBCols = outAsJSONBCols
		res.decodedJSONCols = outDecodedJSONCols
		res.docBackedCols = outDocBackedCols
		res.populateCols = outPopulateCols
		res.scalarTypes = outScalarTypes
		res.dbTypes = outDBTypes
		return res, nil
	}

	// Helper type for ORDER BY key evaluation.
	type orderKeyEval struct {
		fromProj bool
		projIdx  int
		srcExpr  *compiledMemExpr
	}
	buildOrderKeyEvals := func() ([]orderKeyEval, error) {
		evals := make([]orderKeyEval, len(orderBy))
		for i, ob := range orderBy {
			if i < len(orderByPositional) && orderByPositional[i] {
				if lit, ok := ob.Expr.(*LiteralExpr); ok && lit.Val.Kind == query.KindInt64 {
					if lit.Val.I64 < 1 || lit.Val.I64 > int64(len(outCols)) {
						return nil, fmt.Errorf("%w: ORDER BY position %d out of range (1..%d)", ErrSyntax, lit.Val.I64, len(outCols))
					}
					evals[i] = orderKeyEval{fromProj: true, projIdx: int(lit.Val.I64) - 1}
					continue
				}
			}
			if i < len(origOrderByAlias) && origOrderByAlias[i] != "" {
				if pIdx, found := aliasToOutIdx[origOrderByAlias[i]]; found {
					evals[i] = orderKeyEval{fromProj: true, projIdx: pIdx}
					continue
				}
			}
			ce, err := compileMemExpr(ob.Expr, src, ec.params)
			if err != nil {
				return nil, err
			}
			evals[i] = orderKeyEval{srcExpr: ce}
		}
		return evals, nil
	}

	// For ungrouped, non-DISTINCT queries with a positive LIMIT (including
	// window queries after evalWindows has materialized __win_* columns),
	// apply LIMIT (and ORDER BY when no sort key references an advisory-lock
	// expression or alias) before projecting so volatile advisory lock
	// projections are never evaluated for rows excluded by ORDER BY / LIMIT.
	preSlicedLimit := false
	preSortedOrder := false
	var preSortedOrderKeys [][]query.Value
	var projKeyIdx []int
	if hasLimit && !stmt.Distinct && !hasAgg && len(groupBy) == 0 && having == nil {
		if len(orderBy) == 0 {
			preSlicedLimit = true
			if offset >= len(src.rows) {
				src.rows = nil
			} else {
				rem := len(src.rows) - offset
				if limit > rem {
					limit = rem
				}
				src.rows = src.rows[offset : offset+limit]
			}
		} else if len(src.rows) > 1 {
			evals, err := buildOrderKeyEvals()
			if err != nil {
				return nil, err
			}
			canDeferProj := true
			for i, ev := range evals {
				if ev.fromProj {
					if outItemExprs[ev.projIdx] != nil && exprHasAdvisoryLockFunc(outItemExprs[ev.projIdx]) {
						canDeferProj = false
						break
					}
				} else if exprHasAdvisoryLockFunc(orderBy[i].Expr) {
					canDeferProj = false
					break
				}
			}
			if canDeferProj {
				projKeyIdx = make([]int, len(projExprs))
				for i := range projKeyIdx {
					projKeyIdx[i] = -1
				}
				for k, ev := range evals {
					if ev.fromProj && projKeyIdx[ev.projIdx] == -1 {
						projKeyIdx[ev.projIdx] = k
					}
				}
				valSlotBytes := int64(unsafe.Sizeof(query.Value{}))
				perRowKeyBase := int64(24) + int64(len(evals))*valSlotBytes
				if err := ec.budget.addBytes(int64(len(src.rows)) * (24 + perRowKeyBase)); err != nil {
					return nil, err
				}
				orderKeys := make([][]query.Value, len(src.rows))
				for rIdx, row := range src.rows {
					keys := make([]query.Value, len(evals))
					var extraBytes int64
					for k, ev := range evals {
						var v query.Value
						var eErr error
						if ev.fromProj {
							if firstK := projKeyIdx[ev.projIdx]; firstK >= 0 && firstK < k {
								v = keys[firstK]
							} else {
								v, eErr = projExprs[ev.projIdx].eval(row)
							}
						} else {
							v, eErr = ev.srcExpr.eval(row)
						}
						if eErr != nil {
							return nil, eErr
						}
						keys[k] = v
						if b := estimateValueBytes(v) - valSlotBytes; b > 0 {
							extraBytes += b
						}
					}
					if extraBytes > 0 {
						if err := ec.budget.addBytes(extraBytes); err != nil {
							return nil, err
						}
					}
					orderKeys[rIdx] = keys
				}
				perm := make([]int, len(src.rows))
				for i := range perm {
					perm[i] = i
				}
				sort.SliceStable(perm, func(i, j int) bool {
					ki := orderKeys[perm[i]]
					kj := orderKeys[perm[j]]
					for k, ob := range orderBy {
						nullsLast := ob.NullsLast
						if !ob.HasNullsOrder {
							nullsLast = !ob.Desc
						}
						cmp := query.CompareForSort(ki[k], kj[k], query.NullSemanticsSQL, ob.Desc, nullsLast)
						if cmp != 0 {
							return cmp < 0
						}
					}
					return false
				})
				if offset >= len(perm) {
					perm = nil
				} else {
					rem := len(perm) - offset
					if limit > rem {
						limit = rem
					}
					perm = perm[offset : offset+limit]
				}
				orderedSrc := make([][]query.Value, len(perm))
				preSortedOrderKeys = make([][]query.Value, len(perm))
				for i, p := range perm {
					orderedSrc[i] = src.rows[p]
					preSortedOrderKeys[i] = orderKeys[p]
				}
				src.rows = orderedSrc
				preSlicedLimit = true
				preSortedOrder = true
			}
		}
	}

	var projRows [][]query.Value
	if !(hasLimit && limit == 0) {
		projRows = make([][]query.Value, len(src.rows))
		for rIdx, row := range src.rows {
			outRow := make([]query.Value, len(projExprs))
			for cIdx, ce := range projExprs {
				if preSortedOrder && cIdx < len(projKeyIdx) && projKeyIdx[cIdx] >= 0 {
					outRow[cIdx] = preSortedOrderKeys[rIdx][projKeyIdx[cIdx]]
					continue
				}
				v, err := ce.eval(row)
				if err != nil {
					return nil, err
				}
				outRow[cIdx] = v
			}
			if err := ec.budget.addValues(outRow); err != nil {
				return nil, err
			}
			projRows[rIdx] = outRow
		}
	}
	if preSlicedLimit {
		offset = 0
		hasLimit = false
	}

	// Evaluate ORDER BY keys and sort projRows.
	if !preSortedOrder && len(orderBy) > 0 && len(projRows) > 1 {
		evals, err := buildOrderKeyEvals()
		if err != nil {
			return nil, err
		}

		valSlotBytes := int64(unsafe.Sizeof(query.Value{}))
		perRowKeyBase := int64(24) + int64(len(evals))*valSlotBytes
		if err := ec.budget.addBytes(int64(len(projRows)) * (24 + perRowKeyBase)); err != nil {
			return nil, err
		}
		orderKeys := make([][]query.Value, len(projRows))
		for rIdx := range projRows {
			keys := make([]query.Value, len(evals))
			var extraBytes int64
			for k, ev := range evals {
				if ev.fromProj {
					keys[k] = projRows[rIdx][ev.projIdx]
				} else {
					v, err := ev.srcExpr.eval(src.rows[rIdx])
					if err != nil {
						return nil, err
					}
					keys[k] = v
					if b := estimateValueBytes(v) - valSlotBytes; b > 0 {
						extraBytes += b
					}
				}
			}
			if extraBytes > 0 {
				if err := ec.budget.addBytes(extraBytes); err != nil {
					return nil, err
				}
			}
			orderKeys[rIdx] = keys
		}

		perm := make([]int, len(projRows))
		for i := range perm {
			perm[i] = i
		}
		sort.SliceStable(perm, func(i, j int) bool {
			ki := orderKeys[perm[i]]
			kj := orderKeys[perm[j]]
			for k, ob := range orderBy {
				nullsLast := ob.NullsLast
				if !ob.HasNullsOrder {
					nullsLast = !ob.Desc
				}
				cmp := query.CompareForSort(ki[k], kj[k], query.NullSemanticsSQL, ob.Desc, nullsLast)
				if cmp != 0 {
					return cmp < 0
				}
			}
			return false
		})
		sorted := make([][]query.Value, len(projRows))
		for i, p := range perm {
			sorted[i] = projRows[p]
		}
		projRows = sorted
	}

	// 9. DISTINCT.
	if stmt.Distinct && len(projRows) > 1 {
		if err := ec.budget.addBytes(int64(len(projRows)) * 56); err != nil {
			return nil, err
		}
		seen := make(map[uint64][][]query.Value, len(projRows))
		deduped := make([][]query.Value, 0, len(projRows))
		for _, row := range projRows {
			h := query.HashValueTuple(row)
			dup := false
			for _, existing := range seen[h] {
				if valueTuplesEqual(existing, row) {
					dup = true
					break
				}
			}
			if !dup {
				seen[h] = append(seen[h], row)
				deduped = append(deduped, row)
			}
		}
		projRows = deduped
	}

	// 10. OFFSET / LIMIT.
	if offset > 0 {
		if offset >= len(projRows) {
			projRows = nil
		} else {
			projRows = projRows[offset:]
		}
	}
	if hasLimit && limit < len(projRows) {
		projRows = projRows[:limit]
	}

	if err := ec.budget.checkResultRows(projRows); err != nil {
		return nil, err
	}
	out := newMemTable(outCols)
	out.populateCols = outPopulateCols
	out.asPGArrayCols = outAsPGArrayCols
	out.asJSONBCols = outAsJSONBCols
	out.decodedJSONCols = outDecodedJSONCols
	out.docBackedCols = outDocBackedCols
	out.scalarTypes = outScalarTypes
	out.dbTypes = outDBTypes
	out.rows = projRows
	return out, nil
}

func (ec *extendedExecCtx) evalNativeSelect(col *collections.Collection, stmt *SelectStmt, schema *collections.RowSchema) (*memTable, error) {
	opts := ec.opts
	if !selectStmtReferencesIDOrDoc(stmt) {
		opts.OmitRowID = true
		opts.SkipOrderByDocIDTieBreak = true
	}
	cs, err := compileSelectWithContext(ec.ctx, col, ec.mgr, stmt, ec.params, opts, DatabaseNameFromContext(ec.ctx))
	if err != nil {
		return nil, err
	}
	if cs.LimitZero {
		tbl := newMemTable(cs.Columns)
		tbl.markNativeProjectionScalarTypes(stmt, schema)
		return tbl, nil
	}
	res, err := cs.Plan.Execute(ec.ctx)
	if err != nil {
		return nil, err
	}
	cols := cs.Columns
	if len(cols) == 0 {
		cols = res.Columns
	}
	tbl := newMemTable(cols)
	tbl.rows = make([][]query.Value, 0, len(res.Rows))
	for _, r := range res.Rows {
		row := make([]query.Value, len(cols))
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
		if err := ec.budget.addValues(row); err != nil {
			return nil, err
		}
		tbl.rows = append(tbl.rows, row)
	}
	if err := ec.budget.checkResultRows(tbl.rows); err != nil {
		return nil, err
	}
	tbl.asPGArrayCols = cs.AsPGArrayCols
	tbl.asJSONBCols = cs.AsJSONBCols
	tbl.decodedJSONCols = cs.DecodedJSONCols
	if len(cs.DocBackedCols) > 0 {
		tbl.docBackedCols = cs.DocBackedCols
	} else {
		tbl.markNativeProjectionDocBackedCols(stmt)
	}
	tbl.markNativeProjectionScalarTypes(stmt, schema)
	return tbl, nil
}

func (t *memTable) markNativeProjectionDocBackedCols(stmt *SelectStmt) {
	if t == nil || stmt == nil || len(t.columns) == 0 || len(stmt.Select) == 0 {
		return
	}
	if len(stmt.Select) == len(t.columns) {
		for i, item := range stmt.Select {
			if item.Star {
				markAsPGArrayCol(&t.docBackedCols, i)
				continue
			}
			if _, isIdent := item.Expr.(*IdentExpr); isIdent {
				markAsPGArrayCol(&t.docBackedCols, i)
			}
		}
		return
	}
	allStars := true
	for _, item := range stmt.Select {
		if !item.Star {
			allStars = false
			break
		}
	}
	if allStars {
		t.docBackedCols = make([]bool, len(t.columns))
		for i := range t.docBackedCols {
			t.docBackedCols[i] = true
		}
	}
}

func (t *memTable) markNativeProjectionScalarTypes(stmt *SelectStmt, schema *collections.RowSchema) {
	// The native path can preserve types when each projected item has one
	// output slot and identifiers resolve against a single source.
	if stmt.Join != nil || len(stmt.ExtraJoins) != 0 || stmt.Unnest != nil || len(t.columns) != len(stmt.Select) {
		return
	}
	lookupCol := func(id *IdentExpr) (collections.RowColumnType, bool, bool) {
		if schema == nil || id == nil || len(id.Parts) == 0 || len(id.Parts) > 2 ||
			(len(id.Parts) == 2 && id.Parts[0] != stmt.From.Alias && id.Parts[0] != stmt.From.Name) {
			return "", false, false
		}
		sc, ok := rowSchemaColumnByName(schema, id.Parts[len(id.Parts)-1])
		if !ok {
			return "", false, false
		}
		return sc.Type, sc.ArrayElementType != "", true
	}
	scope := ExprTypeScope{
		LookupIdent: func(id *IdentExpr) (SQLType, bool) {
			if schema == nil || id == nil || len(id.Parts) == 0 || len(id.Parts) > 2 ||
				(len(id.Parts) == 2 && id.Parts[0] != stmt.From.Alias && id.Parts[0] != stmt.From.Name) {
				return SQLType{}, false
			}
			sc, ok := rowSchemaColumnByName(schema, id.Parts[len(id.Parts)-1])
			if !ok {
				return SQLType{}, false
			}
			return TypeFromRowColumn(sc), true
		},
	}
	for slot, item := range stmt.Select {
		id, ok := item.Expr.(*IdentExpr)
		if !ok {
			setMemScalarType(&t.scalarTypes, slot, sqlTypeToMemScalarString(projectedScalarTypeForMem(item.Expr, scope, lookupCol)))
			continue
		}
		if schema == nil {
			continue
		}
		if len(id.Parts) == 0 || len(id.Parts) > 2 ||
			(len(id.Parts) == 2 && id.Parts[0] != stmt.From.Alias && id.Parts[0] != stmt.From.Name) {
			continue
		}
		name := id.Parts[len(id.Parts)-1]
		for _, column := range schema.Columns {
			if column.Name == name {
				setMemScalarType(&t.scalarTypes, slot, sqlTypeToMemScalarString(TypeFromRowColumn(column)))
				if st := canonicalRowColumnSQLType(column); st != "" {
					setMemScalarType(&t.dbTypes, slot, st)
				}
				break
			}
		}
	}
}

func projectedScalarTypeForMem(expr Expr, scope ExprTypeScope, lookupCol sqlColTypeLookup) SQLType {
	if _, isArr := expr.(*ArrayExpr); isArr {
		shape := classifyJSONBBuildValShape(expr, scope, lookupCol)
		if len(shape.elems) > 0 && shape.typ.Kind == SQLTypeUnknown {
			return SQLType{}
		}
		if shape.typ.IsJSONArray() {
			return shape.typ
		}
	}
	t := InferExprType(expr, scope)
	if !t.IsJSONScalar() && !t.IsJSONArray() && (t.Kind == SQLTypeUnknown || t.Kind == SQLTypeText) {
		if shape := classifyJSONBBuildValShape(expr, scope, lookupCol); len(shape.elems) == 0 && (shape.typ.IsJSONScalar() || shape.typ.IsJSONArray()) {
			return shape.typ
		}
	}
	return t
}

func exprHasIdent(e Expr) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *IdentExpr:
		return true
	case *LiteralExpr, *ParamExpr:
		return false
	case *UnaryExpr:
		return exprHasIdent(n.Child)
	case *BinaryExpr:
		return exprHasIdent(n.Left) || exprHasIdent(n.Right)
	case *BetweenExpr:
		return exprHasIdent(n.Child) || exprHasIdent(n.Low) || exprHasIdent(n.High)
	case *InExpr:
		if exprHasIdent(n.Child) {
			return true
		}
		for _, item := range n.List {
			if exprHasIdent(item) {
				return true
			}
		}
		return false
	case *LikeExpr:
		return exprHasIdent(n.Child) || exprHasIdent(n.Pattern)
	case *JSONPathExpr:
		return exprHasIdent(n.Target)
	case *FuncExpr:
		for _, arg := range n.Args {
			if exprHasIdent(arg) {
				return true
			}
		}
		return false
	case *CastExpr:
		return exprHasIdent(n.Expr)
	case *CaseExpr:
		if exprHasIdent(n.Operand) || exprHasIdent(n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if exprHasIdent(w.Cond) || exprHasIdent(w.Result) {
				return true
			}
		}
		return false
	case *ArrayExpr:
		for _, elem := range n.Elements {
			if exprHasIdent(elem) {
				return true
			}
		}
		return false
	case *SubscriptExpr:
		return exprHasIdent(n.Target) || exprHasIdent(n.Index)
	default:
		return false
	}
}

func tableFuncOutputColName(tf *TableFunc, alias string, colAliases []string) string {
	if len(colAliases) > 0 {
		return colAliases[0]
	}
	if alias != "" {
		return alias
	}
	if tf != nil && tf.Name != "" {
		return strings.ToLower(tf.Name)
	}
	return "generate_series"
}

func renameMemTableColumns(tbl *memTable, alias string, colAliases []string) (*memTable, error) {
	visible := 0
	for i := range tbl.columns {
		if !tbl.isHidden(i) {
			visible++
		}
	}
	if len(colAliases) > visible {
		return nil, fmt.Errorf("%w: table %q has %d columns available but %d columns specified", ErrSyntax, alias, visible, len(colAliases))
	}
	newCols := append([]string(nil), tbl.columns...)
	idx := 0
	for i := range newCols {
		if tbl.isHidden(i) {
			continue
		}
		if idx < len(colAliases) {
			newCols[i] = colAliases[idx]
			idx++
		}
	}
	out := newMemTable(newCols)
	out.hidden = tbl.hidden
	out.inheritColumnMetadata(tbl)
	out.databaseName = tbl.databaseName
	out.catalogCtx = tbl.catalogCtx
	out.sessionLookup = tbl.sessionLookup
	out.rows = tbl.rows
	return out, nil
}

func (ec *extendedExecCtx) evalTableFuncZeroRow(tf *TableFunc, alias string, colAliases []string, outer *outerScope) (*memTable, error) {
	if tf == nil {
		return nil, fmt.Errorf("%w: nil table function", ErrUnsupportedSQL)
	}
	emptyTbl := newMemTable(nil)
	emptyTbl.databaseName = DatabaseNameFromContext(ec.ctx)
	emptyTbl.sessionLookup = SessionParamLookupFromContext(ec.ctx)
	emptyTbl.catalogCtx = ec.ctx
	name := strings.ToLower(tf.Name)
	validateArg := func(expr Expr, errPrefix string) error {
		hasSub := exprHasSubquery(expr)
		hasInSub := exprHasInSubquery(expr)
		if hasSub {
			if err := ec.validateSubqueriesZeroRow(expr, outer); err != nil {
				return err
			}
		}
		if hasInSub {
			if err := ec.validateInSubqueriesZeroRow(expr, emptyTbl, outer); err != nil {
				return err
			}
		}
		if exprHasIdent(expr) {
			return fmt.Errorf("%w: %s", ErrUnsupportedSQL, errPrefix)
		}
		if hasSub {
			expr = replaceDeferredSubqueriesWithNull(expr)
		}
		if hasInSub {
			expr = replaceDeferredInSubqueriesWithNull(expr)
		}
		_, err := compileMemExpr(expr, emptyTbl, ec.params)
		return err
	}
	makeEmpty := func(cols []string, tblAlias string) *memTable {
		tbl := newMemTable(cols)
		tbl.databaseName = emptyTbl.databaseName
		tbl.sessionLookup = emptyTbl.sessionLookup
		tbl.catalogCtx = emptyTbl.catalogCtx
		return tbl.cloneWithAlias(tblAlias, "")
	}
	if tf.Name == "JSON_TABLE" {
		if tf.JSONTable == nil {
			return nil, fmt.Errorf("%w: invalid JSON_TABLE specification", ErrSyntax)
		}
		spec := tf.JSONTable
		cols := jsonTableColumnNames(tf, colAliases)
		if len(colAliases) > len(cols) {
			return nil, fmt.Errorf("%w: table %q has %d columns available but %d columns specified", ErrSyntax, "json_table", len(cols), len(colAliases))
		}
		errPrefix := "json_table arguments cannot reference columns (correlated lateral table functions are not supported)"
		if err := validateArg(spec.CtxExpr, errPrefix); err != nil {
			return nil, err
		}
		if err := validateArg(spec.PathExpr, errPrefix); err != nil {
			return nil, err
		}
		for _, ve := range spec.VarExprs {
			if err := validateArg(ve, errPrefix); err != nil {
				return nil, err
			}
		}
		for _, col := range spec.Cols {
			if col.EmpDefExpr != nil {
				if err := validateArg(col.EmpDefExpr, errPrefix); err != nil {
					return nil, err
				}
			}
			if col.ErrDefExpr != nil {
				if err := validateArg(col.ErrDefExpr, errPrefix); err != nil {
					return nil, err
				}
			}
		}
		if alias == "" {
			alias = "json_table"
		}
		return makeEmpty(cols, alias), nil
	}
	if isPGTableFunc(tf.Name) {
		if isPopulateRecordFunc(tf.Name) {
			binding := lateralOuterBinding{ec: ec, scope: outer, validateOnly: true}
			tf = binding.rewriteTableFunc(tf, nil, nil, ec.allCTESchemas())
			if binding.err != nil {
				return nil, binding.err
			}
			if err := validatePopulateRecordArgs(tf); err != nil {
				return nil, err
			}
			schema, err := ec.populateRecordSchema(tf, colAliases)
			if err != nil {
				return nil, err
			}
			cast := tf.Args[0].(*CastExpr)
			row, err := populateRecordRowBase(cast, schema)
			if err != nil {
				return nil, err
			}
			errPrefix := name + " arguments cannot reference unresolved columns"
			if row != nil {
				for _, arg := range row.Args {
					if err := validateArg(arg, errPrefix); err != nil {
						return nil, err
					}
				}
			} else if err := validateArg(cast.Expr, errPrefix); err != nil {
				return nil, err
			}
			if err := validateArg(tf.Args[1], errPrefix); err != nil {
				return nil, err
			}
			if alias == "" {
				alias = name
			}
			tbl := schema.table(alias)
			tbl.databaseName = emptyTbl.databaseName
			tbl.sessionLookup = emptyTbl.sessionLookup
			tbl.catalogCtx = emptyTbl.catalogCtx
			return tbl, nil
		}
		cols := tableFuncColumnNames(tf, alias, colAliases)
		if len(colAliases) > len(cols) {
			return nil, fmt.Errorf("%w: table %q has %d columns available but %d columns specified", ErrSyntax, name, len(cols), len(colAliases))
		}
		errPrefix := name + " arguments cannot reference unresolved columns"
		for _, argExpr := range tf.Args {
			if err := validateArg(argExpr, errPrefix); err != nil {
				return nil, err
			}
		}
		if alias == "" {
			alias = name
		}
		return makeEmpty(cols, alias), nil
	}
	if tf.Name != "GENERATE_SERIES" {
		return nil, fmt.Errorf("%w: unsupported table function %q", ErrUnsupportedSQL, tf.Name)
	}
	if len(tf.Args) < 2 || len(tf.Args) > 4 {
		return nil, fmt.Errorf("%w: generate_series requires 2 to 4 arguments, got %d", ErrSyntax, len(tf.Args))
	}
	cols := generateSeriesColumnNamesW7(tf, alias, colAliases)
	tableAlias := alias
	if tableAlias == "" {
		tableAlias = "generate_series"
	}
	if len(colAliases) > len(cols) {
		return nil, fmt.Errorf("%w: table %q has %d columns available but %d columns specified", ErrSyntax, tableAlias, len(cols), len(colAliases))
	}
	errPrefix := "generate_series arguments cannot reference columns (lateral table functions are not supported)"
	for _, argExpr := range tf.Args {
		if err := validateArg(argExpr, errPrefix); err != nil {
			return nil, err
		}
	}
	return makeEmpty(cols, tableAlias), nil
}

func (ec *extendedExecCtx) evalTableFunc(tf *TableFunc, alias string, colAliases []string, outer *outerScope) (*memTable, error) {
	if tf == nil {
		return nil, fmt.Errorf("%w: nil table function", ErrUnsupportedSQL)
	}
	if tf.Name == "JSON_TABLE" {
		return ec.evalJSONTable(tf, alias, colAliases, outer)
	}
	if isPGTableFunc(tf.Name) {
		if tf.IsPGPopulateRecord() {
			// A scalar subquery can turn an unresolved name into a NULL before
			// ordinary argument validation runs. Bind known scopes without executing.
			binding := lateralOuterBinding{ec: ec, scope: outer, validateOnly: true}
			binding.rewriteTableFunc(tf, nil, nil, ec.allCTESchemas())
			if binding.err != nil {
				return nil, binding.err
			}
		}
		return ec.evalPGTableFunc(tf, alias, colAliases, outer)
	}
	if tf.Name != "GENERATE_SERIES" {
		return nil, fmt.Errorf("%w: unsupported table function %q", ErrUnsupportedSQL, tf.Name)
	}
	return ec.evalGenerateSeriesW7(tf, alias, colAliases, outer)
}

func (ec *extendedExecCtx) loadTableSource(name, alias string) (*memTable, error) {
	return ec.loadTableSourceWithWhere(name, alias, nil)
}

func (ec *extendedExecCtx) loadTargetTableOmitDoc(name, alias string) (*memTable, error) {
	if cteTbl, ok := ec.ctes[name]; ok {
		return cteTbl.cloneWithAlias(alias, name), nil
	}
	if spRel, ok := ec.spilledCTEs[name]; ok {
		return ec.materializeSpilledCTE(spRel, alias, name)
	}
	col, err := ec.mgr.OpenCollection(name)
	if err == nil {
		if partMeta, isPart, pErr := lookupPartitionedParent(ec.mgr, name); pErr != nil {
			return nil, pErr
		} else if isPart {
			return ec.loadPartitionedTableSource(col, partMeta, name, alias, nil)
		}
		if ec.loadTable != nil {
			return ec.loadTable(withMultiDMLScanOmitDoc(ec.ctx), col, name, alias, ec.budget)
		}
		return ec.loadCollectionToMemTableWithOmitDoc(col, name, alias, true)
	}
	if errors.Is(err, collections.ErrCollectionNotFound) && ec.loadTable != nil {
		tbl, lErr := ec.loadTable(withMultiDMLScanOmitDoc(ec.ctx), nil, name, alias, ec.budget)
		if lErr == nil {
			return tbl, nil
		}
		if !errors.Is(lErr, collections.ErrCollectionNotFound) {
			return nil, lErr
		}
	}
	return ec.loadTableSourceWithWhere(name, alias, nil)
}

func (ec *extendedExecCtx) loadTableSourceWithWhere(name, alias string, where Expr) (*memTable, error) {
	return ec.loadTableSourceWithProjection(name, alias, memTableProjection{
		allCols: true,
		needID:  true,
		needDoc: true,
		where:   where,
	})
}

func (ec *extendedExecCtx) loadTableSourceWithProjection(name, alias string, proj memTableProjection) (*memTable, error) {
	// 1. Check active CTEs first (standard SQL shadowing).
	if cteTbl, ok := ec.ctes[name]; ok {
		return cteTbl.cloneWithAlias(alias, name), nil
	}
	if spRel, ok := ec.spilledCTEs[name]; ok {
		if proj.emptyResult {
			return spRel.schema.cloneWithAlias(alias, name), nil
		}
		return ec.materializeSpilledCTE(spRel, alias, name)
	}

	// 2. Check real collections.
	col, err := ec.mgr.OpenCollection(name)
	if err == nil {
		if partMeta, isPart, pErr := lookupPartitionedParent(ec.mgr, name); pErr != nil {
			return nil, pErr
		} else if isPart {
			return ec.loadPartitionedTableSource(col, partMeta, name, alias, proj.partWhere)
		}
		if ec.loadTable != nil {
			return ec.loadTable(ec.ctx, col, name, alias, ec.budget)
		}
		return ec.loadCollectionToMemTableWithProjection(col, name, alias, false, proj)
	}
	if !errors.Is(err, collections.ErrCollectionNotFound) {
		return nil, err
	}
	if ec.loadTable != nil {
		tbl, lErr := ec.loadTable(ec.ctx, nil, name, alias, ec.budget)
		if lErr == nil {
			return tbl, nil
		}
		if !errors.Is(lErr, collections.ErrCollectionNotFound) {
			return nil, lErr
		}
	}

	// 3. Check persisted SQL views in _treedb_sql_views.
	viewSel, found, vErr := LookupViewSelect(ec.ctx, ec.mgr, name)
	if vErr != nil {
		return nil, vErr
	}
	if !found {
		// 4. Check virtual pg_catalog / information_schema metadata views.
		if isVirtualCatalogTable(name) {
			return ec.loadVirtualCatalogMemTable(name, alias)
		}
		return nil, err
	}
	if ec.visitedViews[name] {
		return nil, fmt.Errorf("treedb/sql: cyclic view reference detected involving %q", name)
	}
	if ec.visitedViews == nil {
		ec.visitedViews = make(map[string]bool, 4)
	}
	ec.visitedViews[name] = true
	defer delete(ec.visitedViews, name)

	if expanded, expErr := expandUserFunctionsInStmt(ec.ctx, ec.mgr, viewSel); expErr != nil {
		return nil, expErr
	} else if expSel, ok := expanded.(*SelectStmt); ok {
		viewSel = expSel
	}
	// Evaluate persisted view in an isolated CTE namespace so caller CTEs cannot
	// shadow tables referenced by the view definition, while retaining shared
	// memory accounting and cycle detection.
	savedCTEs := ec.ctes
	savedSpilledCTEs := ec.spilledCTEs
	ec.ctes = make(map[string]*memTable)
	ec.spilledCTEs = nil
	viewTbl, err := ec.evalSelect(viewSel, nil)
	ec.ctes = savedCTEs
	ec.spilledCTEs = savedSpilledCTEs
	if err != nil {
		return nil, err
	}
	viewTbl = normalizeDerivedMemTable(viewTbl, viewSel)
	return viewTbl.cloneWithAlias(alias, name), nil
}

func (ec *extendedExecCtx) applyMemUnnest(src *memTable, u *UnnestClause) (*memTable, error) {
	if u == nil {
		return src, nil
	}
	alias := u.Alias
	if alias == "" {
		alias = u.Path
	}
	var (
		slot     int
		subParts []string
		ok       bool
	)
	if u.PathIdent != nil && len(u.PathIdent.Parts) > 0 {
		slot, subParts, ok = src.resolveUnnestIdentParts(u.PathIdent)
	} else {
		var subPath string
		slot, subPath, ok = src.resolvePath(u.Path)
		if subPath != "" {
			subParts = strings.Split(subPath, ".")
		}
	}
	outCols := make([]string, len(src.columns)+1)
	copy(outCols, src.columns)
	outCols[len(src.columns)] = alias
	outIdx := make(map[string]int, len(src.colIndex)+2)
	for k, v := range src.colIndex {
		outIdx[k] = v
	}
	outIdx[alias] = len(src.columns)

	outRows := make([][]query.Value, 0, len(src.rows))
	for _, row := range src.rows {
		if !ok || slot < 0 || slot >= len(row) {
			continue
		}
		val := row[slot]
		if len(subParts) > 0 {
			if slot >= 0 && slot < len(src.syntheticDocCols) && src.syntheticDocCols[slot] {
				var raw []byte
				switch val.Kind {
				case query.KindBytes:
					raw = val.Bytes
				case query.KindString:
					raw = []byte(val.AsString())
				}
				if len(raw) > 0 {
					dec := json.NewDecoder(bytes.NewReader(raw))
					dec.UseNumber()
					if decoded, dErr := decodeOrderedJSONValue(dec); dErr == nil {
						val = decoded
					}
				}
			}
			val = navigateUnnestValueParts(val, subParts)
		}
		if val.Kind != query.KindArray {
			continue
		}
		for _, elem := range val.Elems {
			newRow := make([]query.Value, len(row)+1)
			copy(newRow, row)
			newRow[len(row)] = elem
			if err := ec.budget.addValues(newRow); err != nil {
				return nil, err
			}
			outRows = append(outRows, newRow)
		}
	}
	var outHidden []bool
	if len(src.hidden) > 0 {
		outHidden = make([]bool, len(outCols))
		copy(outHidden, src.hidden)
	}
	var outRoots map[string]bool
	if len(src.rootAliases) > 0 {
		outRoots = make(map[string]bool, len(src.rootAliases))
		for k, v := range src.rootAliases {
			if k != alias {
				outRoots[k] = v
			}
		}
	}
	var outAsPGArrayCols []bool
	if len(src.asPGArrayCols) > 0 {
		outAsPGArrayCols = make([]bool, len(outCols))
		copy(outAsPGArrayCols, src.asPGArrayCols)
	}
	var outAsJSONBCols []bool
	if len(src.asJSONBCols) > 0 {
		outAsJSONBCols = make([]bool, len(outCols))
		copy(outAsJSONBCols, src.asJSONBCols)
	}
	var outDecodedJSONCols []bool
	if len(src.decodedJSONCols) > 0 {
		outDecodedJSONCols = make([]bool, len(outCols))
		copy(outDecodedJSONCols, src.decodedJSONCols)
	}
	var outSyntheticDocCols []bool
	if len(src.syntheticDocCols) > 0 {
		outSyntheticDocCols = make([]bool, len(outCols))
		copy(outSyntheticDocCols, src.syntheticDocCols)
	}
	var outDocBackedCols []bool
	if len(src.docBackedCols) > 0 {
		outDocBackedCols = make([]bool, len(outCols))
		copy(outDocBackedCols, src.docBackedCols)
		if ok && src.isDocBackedCol(slot) {
			outDocBackedCols[len(src.columns)] = true
		}
	}
	outUnnestAliases := make(map[string]int, len(src.unnestAliasSlots)+1)
	for k, v := range src.unnestAliasSlots {
		outUnnestAliases[k] = v
	}
	outUnnestAliases[alias] = len(src.columns)
	return &memTable{
		columns:               outCols,
		populateCols:          src.populateCols,
		recordSlots:           src.recordSlots,
		hidden:                outHidden,
		syntheticDocCols:      outSyntheticDocCols,
		syntheticDocSlots:     src.syntheticDocSlots,
		syntheticBSONDocSlots: src.syntheticBSONDocSlots,
		docBackedCols:         outDocBackedCols,
		asPGArrayCols:         outAsPGArrayCols,
		asJSONBCols:           outAsJSONBCols,
		decodedJSONCols:       outDecodedJSONCols,
		scalarTypes:           src.scalarTypes,
		dbTypes:               src.dbTypes,
		colIndex:              outIdx,
		unnestAliasSlots:      outUnnestAliases,
		qualIndex:             src.qualIndex,
		schemaQualSources:     src.schemaQualSources,
		rootAliases:           outRoots,
		hasDeclaredDocCol:     src.hasDeclaredDocCol,
		docRootIsDeclaredCol:  src.docRootIsDeclaredCol,
		explicitDocRootAlias:  src.explicitDocRootAlias,
		rows:                  outRows,
	}, nil
}

func navigateNestedValue(v query.Value, subPath string) query.Value {
	return navigateNestedValueParts(v, strings.Split(subPath, "."))
}

func navigateUnnestValueParts(v query.Value, parts []string) query.Value {
	cur := v
	for _, part := range parts {
		if cur.Kind == query.KindArray {
			var (
				u   uint64
				err error
			)
			if len(part) >= 3 && part[0] == '[' && part[len(part)-1] == ']' {
				u, err = strconv.ParseUint(part[1:len(part)-1], 10, strconv.IntSize)
			} else if len(part) > 0 {
				u, err = strconv.ParseUint(part, 10, strconv.IntSize)
				if err == nil && strconv.FormatUint(u, 10) != part {
					err = strconv.ErrSyntax
				}
			} else {
				err = strconv.ErrSyntax
			}
			if err != nil || u >= uint64(len(cur.Elems)) {
				return query.NullValue()
			}
			cur = cur.Elems[int(u)]
			continue
		}
		if cur.Kind != query.KindObject {
			return query.NullValue()
		}
		found := false
		for i := 0; i+1 < len(cur.Elems); i += 2 {
			if cur.Elems[i].AsString() == part {
				cur = cur.Elems[i+1]
				found = true
				break
			}
		}
		if !found {
			return query.NullValue()
		}
	}
	return cur
}

func joinUnnestAliasSlots(left, right *memTable, nLeft int, colIdx map[string]int) map[string]int {
	if len(left.unnestAliasSlots) == 0 && len(right.unnestAliasSlots) == 0 {
		return nil
	}
	out := make(map[string]int, len(left.unnestAliasSlots)+len(right.unnestAliasSlots))
	for name, slot := range left.unnestAliasSlots {
		out[name] = slot
		colIdx[name] = slot
	}
	for name, slot := range right.unnestAliasSlots {
		out[name] = nLeft + slot
		colIdx[name] = nLeft + slot
	}
	return out
}

func navigateNestedValueParts(v query.Value, parts []string) query.Value {
	cur := v
	for _, part := range parts {
		if cur.Kind != query.KindObject {
			return query.NullValue()
		}
		found := false
		for i := 0; i+1 < len(cur.Elems); i += 2 {
			if cur.Elems[i].AsString() == part {
				cur = cur.Elems[i+1]
				found = true
				break
			}
		}
		if !found {
			return query.NullValue()
		}
	}
	return cur
}

func applyCollectionMemTableTypes(tbl *memTable, meta collections.CollectionMeta) {
	if tbl == nil {
		return
	}
	if schema := meta.Options.RowSchema; schema != nil {
		for _, column := range schema.Columns {
			if slot, ok := tbl.colIndex[column.Name]; ok {
				setMemScalarType(&tbl.scalarTypes, slot, sqlTypeToMemScalarString(TypeFromRowColumn(column)))
				if st := canonicalRowColumnSQLType(column); st != "" {
					setMemScalarType(&tbl.dbTypes, slot, st)
				}
			}
		}
		return
	}
	if dc := meta.Options.DocumentConstraints; dc != nil && len(dc.Columns) > 0 {
		for _, cc := range dc.Columns {
			if slot, ok := tbl.colIndex[cc.Name]; ok {
				column := cc.ToRowColumnDef()
				setMemScalarType(&tbl.scalarTypes, slot, sqlTypeToMemScalarString(TypeFromRowColumn(column)))
				if st := canonicalRowColumnSQLType(column); st != "" {
					setMemScalarType(&tbl.dbTypes, slot, st)
				}
			}
		}
	}
}

func metaOmitsPrimaryKeyIndex(meta collections.CollectionMeta) bool {
	return meta.Options.ColumnStore != nil &&
		meta.Options.ColumnStore.Enabled &&
		meta.Options.ColumnStore.OmitPrimaryKeyIndex
}

type memTableProjection struct {
	allCols        bool
	needID         bool
	needDoc        bool
	strictCols     map[string]bool // definitively attributed to this table (aliasable unqualified GROUP BY/HAVING/ORDER BY refs)
	whereCols      map[string]bool // non-aliasable refs (WHERE, SELECT exprs, qualified refs, JOIN/UNNEST/LIMIT/OFFSET)
	unqualCols     map[string]bool // possibly belonging to another table in a JOIN / subquery
	selectAliases  map[string]bool // SELECT output aliases (exempt non-WHERE refs from triggering needDoc)
	where          Expr            // optional single-table WHERE pushdown filter
	partWhere      Expr            // optional partition-pruning filter (base table only)
	emptyResult    bool            // true when INNER JOIN against empty/all-NULL small CTE proves 0 rows
	hasOtherSource bool            // true when stmt includes JOIN / ExtraJoins
}

func exprMentionsUnnestAlias(e Expr, unnestAlias, primaryAlias, tableName string) bool {
	if e == nil || unnestAlias == "" {
		return false
	}
	found := false
	var walk func(cur Expr)
	walk = func(cur Expr) {
		if cur == nil || found {
			return
		}
		switch n := cur.(type) {
		case *LiteralExpr, *ParamExpr:
		case *IdentExpr:
			if len(n.Parts) > 0 && n.Parts[0] == unnestAlias && (len(n.Parts) == 1 || !sourceMatchesQualifier(n.Parts[0], primaryAlias, tableName)) {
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
			for _, item := range n.List {
				walk(item)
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
		case *SubscriptExpr:
			walk(n.Target)
			walk(n.Index)
		case *JSONPathExpr:
			walk(n.Target)
		default:
			found = true
		}
	}
	walk(e)
	return found
}

func filterWhereConjunctsExcludingAlias(where Expr, unnestAlias, primaryAlias, tableName string) Expr {
	if where == nil || unnestAlias == "" {
		return where
	}
	var keep []Expr
	for _, c := range splitAndConjuncts(where) {
		if !exprMentionsUnnestAlias(c, unnestAlias, primaryAlias, tableName) {
			keep = append(keep, c)
		}
	}
	if len(keep) == 0 {
		return nil
	}
	out := keep[0]
	for _, c := range keep[1:] {
		out = &BinaryExpr{Op: query.OpAnd, Left: out, Right: c}
	}
	return out
}

func exprIsInfallibleNoSideEffects(e Expr) bool {
	if e == nil {
		return true
	}
	switch n := e.(type) {
	case *LiteralExpr, *ParamExpr, *IdentExpr:
		return true
	case *UnaryExpr:
		switch n.Op {
		case query.OpNot, query.OpIsNull, query.OpIsNotNull:
			return exprIsInfallibleNoSideEffects(n.Child)
		default:
			return false
		}
	case *BinaryExpr:
		switch n.Op {
		case query.OpAnd, query.OpOr,
			query.OpEq, query.OpNeq, query.OpLt, query.OpLte, query.OpGt, query.OpGte:
			return exprIsInfallibleNoSideEffects(n.Left) && exprIsInfallibleNoSideEffects(n.Right)
		default:
			return false
		}
	case *BetweenExpr:
		return exprIsInfallibleNoSideEffects(n.Child) &&
			exprIsInfallibleNoSideEffects(n.Low) &&
			exprIsInfallibleNoSideEffects(n.High)
	case *InExpr:
		if !exprIsInfallibleNoSideEffects(n.Child) {
			return false
		}
		for _, item := range n.List {
			if !exprIsInfallibleNoSideEffects(item) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func sourceMatchesQualifier(qual, alias, tableName string) bool {
	if qual == "" {
		return false
	}
	if alias != "" && alias != tableName {
		return qual == alias
	}
	return qual == tableName || qual == bareTableQualifier(tableName)
}

func exprReferencesIDOrDoc(e Expr) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *IdentExpr:
		if n == nil {
			return false
		}
		for _, p := range n.Parts {
			if p == "_id" || p == "_doc" {
				return true
			}
		}
		return false
	case *BinaryExpr:
		return exprReferencesIDOrDoc(n.Left) || exprReferencesIDOrDoc(n.Right)
	case *UnaryExpr:
		return exprReferencesIDOrDoc(n.Child)
	case *BetweenExpr:
		return exprReferencesIDOrDoc(n.Child) || exprReferencesIDOrDoc(n.Low) || exprReferencesIDOrDoc(n.High)
	case *InExpr:
		if exprReferencesIDOrDoc(n.Child) {
			return true
		}
		for _, item := range n.List {
			if exprReferencesIDOrDoc(item) {
				return true
			}
		}
		return false
	case *LikeExpr:
		return exprReferencesIDOrDoc(n.Child) || exprReferencesIDOrDoc(n.Pattern)
	case *JSONPathExpr:
		return exprReferencesIDOrDoc(n.Target)
	case *FuncExpr:
		for _, a := range n.Args {
			if exprReferencesIDOrDoc(a) {
				return true
			}
		}
		for _, ob := range n.OrderBy {
			if exprReferencesIDOrDoc(ob.Expr) {
				return true
			}
		}
		for _, ob := range n.WithinGroup {
			if exprReferencesIDOrDoc(ob.Expr) {
				return true
			}
		}
		return false
	case *CastExpr:
		return exprReferencesIDOrDoc(n.Expr)
	case *arrayToStringCastExpr:
		return exprReferencesIDOrDoc(n.Expr)
	case *ArrayExpr:
		for _, el := range n.Elements {
			if exprReferencesIDOrDoc(el) {
				return true
			}
		}
		return false
	case *SubscriptExpr:
		return exprReferencesIDOrDoc(n.Target) || exprReferencesIDOrDoc(n.Index)
	case *CaseExpr:
		if exprReferencesIDOrDoc(n.Operand) || exprReferencesIDOrDoc(n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if exprReferencesIDOrDoc(w.Cond) || exprReferencesIDOrDoc(w.Result) {
				return true
			}
		}
		return false
	case *WindowExpr:
		if n.Func != nil && exprReferencesIDOrDoc(n.Func) {
			return true
		}
		if n.Over != nil {
			for _, pb := range n.Over.PartitionBy {
				if exprReferencesIDOrDoc(pb) {
					return true
				}
			}
			for _, ob := range n.Over.OrderBy {
				if exprReferencesIDOrDoc(ob.Expr) {
					return true
				}
			}
			if n.Over.Frame != nil {
				if exprReferencesIDOrDoc(n.Over.Frame.Start.Offset) || exprReferencesIDOrDoc(n.Over.Frame.End.Offset) {
					return true
				}
			}
		}
		return false
	case *SubqueryExpr:
		return selectStmtReferencesIDOrDoc(n.Query)
	case *InSubqueryExpr:
		return exprReferencesIDOrDoc(n.Child) || selectStmtReferencesIDOrDoc(n.Query)
	case *ExistsExpr:
		return selectStmtReferencesIDOrDoc(n.Query)
	case *resolvedInSubqueryExpr:
		return exprReferencesIDOrDoc(n.Child)
	case *resolvedExistsExpr:
		for _, oe := range n.OuterExprs {
			if exprReferencesIDOrDoc(oe) {
				return true
			}
		}
		for _, oe := range n.CmpOuterExprs {
			if exprReferencesIDOrDoc(oe) {
				return true
			}
		}
		return false
	case *resolvedScalarAggSubqueryExpr:
		for _, oe := range n.OuterExprs {
			if exprReferencesIDOrDoc(oe) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func selectStmtReferencesIDOrDoc(stmt *SelectStmt) bool {
	if stmt == nil {
		return false
	}
	for _, cte := range stmt.With {
		if cte != nil && selectStmtReferencesIDOrDoc(cte.Query) {
			return true
		}
	}
	if stmt.From.Subquery != nil && selectStmtReferencesIDOrDoc(stmt.From.Subquery) {
		return true
	}
	if stmt.From.TableFunc != nil {
		for _, arg := range stmt.From.TableFunc.Args {
			if exprReferencesIDOrDoc(arg) {
				return true
			}
		}
	}
	if stmt.Unnest != nil {
		if stmt.Unnest.Path == "_id" || stmt.Unnest.Path == "_doc" ||
			strings.HasPrefix(stmt.Unnest.Path, "_id.") || strings.HasPrefix(stmt.Unnest.Path, "_doc.") {
			return true
		}
		if stmt.Unnest.PathIdent != nil && exprReferencesIDOrDoc(stmt.Unnest.PathIdent) {
			return true
		}
	}
	checkJoin := func(j *JoinClause) bool {
		if j == nil {
			return false
		}
		if j.Subquery != nil && selectStmtReferencesIDOrDoc(j.Subquery) {
			return true
		}
		if j.TableFunc != nil {
			for _, arg := range j.TableFunc.Args {
				if exprReferencesIDOrDoc(arg) {
					return true
				}
			}
		}
		if j.LeftField == "_id" || j.LeftField == "_doc" || j.RightField == "_id" || j.RightField == "_doc" {
			return true
		}
		if j.leftIdent != nil && exprReferencesIDOrDoc(j.leftIdent) {
			return true
		}
		if j.rightIdent != nil && exprReferencesIDOrDoc(j.rightIdent) {
			return true
		}
		if exprReferencesIDOrDoc(j.OnExpr) {
			return true
		}
		return false
	}
	if checkJoin(stmt.Join) {
		return true
	}
	for _, ej := range stmt.ExtraJoins {
		if checkJoin(ej) {
			return true
		}
	}
	for _, item := range stmt.Select {
		if item.Star || exprReferencesIDOrDoc(item.Expr) {
			return true
		}
	}
	if exprReferencesIDOrDoc(stmt.Where) || exprReferencesIDOrDoc(stmt.Having) ||
		exprReferencesIDOrDoc(stmt.Limit) || exprReferencesIDOrDoc(stmt.Offset) {
		return true
	}
	for _, ge := range stmt.GroupBy {
		if exprReferencesIDOrDoc(ge) {
			return true
		}
	}
	for _, ob := range stmt.OrderBy {
		if exprReferencesIDOrDoc(ob.Expr) {
			return true
		}
	}
	for _, row := range stmt.Values {
		for _, v := range row {
			if exprReferencesIDOrDoc(v) {
				return true
			}
		}
	}
	if stmt.setOp != nil {
		for _, br := range stmt.setOp.branches {
			if selectStmtReferencesIDOrDoc(br.rhs) {
				return true
			}
		}
		for _, ob := range stmt.setOp.orderBy {
			if exprReferencesIDOrDoc(ob.Expr) {
				return true
			}
		}
	}
	if stmt.recursive != nil && selectStmtReferencesIDOrDoc(stmt.recursive.term) {
		return true
	}
	return false
}

func (ec *extendedExecCtx) buildMemTableProjection(stmt *SelectStmt, tableName, alias string) memTableProjection {
	proj := memTableProjection{
		strictCols:    make(map[string]bool),
		whereCols:     make(map[string]bool),
		unqualCols:    make(map[string]bool),
		selectAliases: make(map[string]bool),
	}
	if stmt == nil {
		proj.allCols = true
		proj.needID = true
		proj.needDoc = true
		return proj
	}
	// If the target table itself is used with a table-valued function or
	// JSON_TABLE / populate_record, or combines JOIN with UNNEST, fall back
	// conservatively so pre-/post-JOIN UNNEST alias shadowing and undeclared
	// document array fallbacks preserve exact semantics.
	if stmt.From.TableFunc != nil || (stmt.Join != nil && stmt.Join.TableFunc != nil) ||
		(stmt.Unnest != nil && (stmt.Join != nil || len(stmt.ExtraJoins) > 0)) {
		proj.allCols = true
		proj.needID = true
		proj.needDoc = true
		return proj
	}
	for _, ej := range stmt.ExtraJoins {
		if ej != nil && ej.TableFunc != nil {
			proj.allCols = true
			proj.needID = true
			proj.needDoc = true
			return proj
		}
	}

	allAliases := make(map[string]bool, 4)
	allSchemaQual := make(map[string]bool, 2)
	registerAlias := func(tName, tAlias string) {
		if strings.Contains(tName, ".") {
			allSchemaQual[tName] = true
		}
		if tAlias != "" && tAlias != tName {
			allAliases[tAlias] = true
			return
		}
		if tName != "" {
			allAliases[tName] = true
			allAliases[bareTableQualifier(tName)] = true
		}
	}
	registerAlias(stmt.From.Name, stmt.From.Alias)
	if stmt.Unnest != nil && stmt.Unnest.Alias != "" {
		allAliases[stmt.Unnest.Alias] = true
	}
	if stmt.Join != nil {
		registerAlias(stmt.Join.Table, stmt.Join.Alias)
	}
	for _, ej := range stmt.ExtraJoins {
		if ej != nil {
			registerAlias(ej.Table, ej.Alias)
		}
	}

	hasOtherSource := stmt.Join != nil || len(stmt.ExtraJoins) > 0
	proj.hasOtherSource = hasOtherSource
	otherColsAllKnown := false
	var otherKnownCols map[string]bool
	if hasOtherSource {
		otherColsAllKnown = true
		otherKnownCols = make(map[string]bool)
		addOtherSource := func(ref TableRef) {
			if !otherColsAllKnown {
				return
			}
			// Skip the target source itself so self-name resolution stays local.
			if ref.Subquery == nil && ref.TableFunc == nil && ref.Name == tableName &&
				(ref.Alias == alias || (ref.Alias == "" && alias == ref.Name)) {
				return
			}
			// Document collections that retain payload may hold undeclared JSON
			// fields in _doc, so treat them as open unless they are strict
			// RowSchema tables or payload-free omit-PK column stores.
			if ref.Subquery == nil && ref.TableFunc == nil && ref.Name != "" && !ec.hasCTE(ref.Name) && ec.mgr != nil {
				if col, err := ec.mgr.OpenCollection(ref.Name); err == nil {
					meta := col.Meta()
					if meta.Options.RowSchema == nil && !(metaOmitsPrimaryKeyIndex(meta) && meta.Options.ColumnStore.RetainedPayload == collections.ColumnRetainedPayloadNone) {
						otherColsAllKnown = false
						return
					}
				}
			}
			cols, known := collectTableRefColumns(ref, ec.mgr, ec.allCTESchemas())
			if !known {
				otherColsAllKnown = false
				return
			}
			for c := range cols {
				otherKnownCols[c] = true
			}
		}
		addOtherSource(stmt.From)
		if stmt.Join != nil {
			addOtherSource(TableRef{
				Name:          stmt.Join.Table,
				Subquery:      stmt.Join.Subquery,
				TableFunc:     stmt.Join.TableFunc,
				Alias:         stmt.Join.Alias,
				ColumnAliases: stmt.Join.ColumnAliases,
			})
		}
		for _, ej := range stmt.ExtraJoins {
			if ej != nil {
				addOtherSource(TableRef{
					Name:          ej.Table,
					Subquery:      ej.Subquery,
					TableFunc:     ej.TableFunc,
					Alias:         ej.Alias,
					ColumnAliases: ej.ColumnAliases,
				})
			}
		}
	}
	unnestAlias := ""
	if stmt.Unnest != nil {
		unnestAlias = stmt.Unnest.Alias
	}

	for _, item := range stmt.Select {
		if item.Alias != "" {
			proj.selectAliases[item.Alias] = true
		}
	}

	recordCol := func(col string, allowAlias, isUnqual, isSubquery bool, subInnerCols map[string]bool) {
		if col == "" {
			return
		}
		if col == "_id" {
			if !isSubquery || !subInnerCols["_id"] {
				proj.needID = true
			}
			return
		}
		if col == "_doc" {
			if !isSubquery || !subInnerCols["_doc"] {
				proj.needDoc = true
			}
			return
		}
		if isSubquery {
			if !isUnqual || !subInnerCols[col] {
				proj.unqualCols[col] = true
			}
			return
		}
		if isUnqual && unnestAlias != "" && col == unnestAlias {
			// Output alias of UNNEST (not an undeclared field on this base table).
			return
		}
		if isUnqual && hasOtherSource {
			if otherColsAllKnown && !otherKnownCols[col] {
				if !allowAlias {
					proj.whereCols[col] = true
				}
				proj.strictCols[col] = true
				return
			}
			proj.unqualCols[col] = true
			return
		}
		if !allowAlias || !isUnqual {
			proj.whereCols[col] = true
		}
		proj.strictCols[col] = true
	}

	matchesThisSource := func(q string) bool {
		return sourceMatchesQualifier(q, alias, tableName) || (tableName != "" && q == tableName && !allAliases[q])
	}

	recordIdent := func(id *IdentExpr, allowAlias, isSubquery bool, subAliases, subInnerCols map[string]bool) {
		if id == nil || len(id.Parts) == 0 {
			return
		}
		if len(id.Parts) == 1 {
			col := id.Parts[0]
			if isSubquery {
				if !subAliases[col] && !subInnerCols[col] && sourceMatchesQualifier(col, alias, tableName) {
					proj.needDoc = true
					recordCol(col, allowAlias, true, isSubquery, subInnerCols)
					return
				}
			} else if col == alias || (alias == "" && (col == tableName || col == bareTableQualifier(tableName))) {
				// Bare table name as value/record expression (rare).
				proj.allCols = true
				proj.needDoc = true
				return
			}
			recordCol(col, allowAlias, true, isSubquery, subInnerCols)
			return
		}
		p0 := id.Parts[0]
		if len(id.Parts) >= 3 {
			twoPart := p0 + "." + id.Parts[1]
			if isSubquery && (subAliases[twoPart] || subAliases[p0]) {
				return
			}
			if strings.Contains(tableName, ".") && twoPart == tableName {
				recordCol(id.Parts[2], false, false, false, nil)
				return
			}
			if allSchemaQual[twoPart] {
				return
			}
			if strings.EqualFold(p0, "public") && !allAliases[p0] && !allAliases["public"] && !(isSubquery && subAliases["public"]) {
				if isSubquery && subAliases[id.Parts[1]] {
					return
				}
				if matchesThisSource(id.Parts[1]) {
					recordCol(id.Parts[2], false, false, false, nil)
					return
				}
				if allAliases[id.Parts[1]] {
					return
				}
			}
		}
		if isSubquery && subAliases[p0] {
			return
		}
		if matchesThisSource(p0) {
			recordCol(id.Parts[1], false, false, false, nil)
			return
		}
		if allAliases[p0] {
			return
		}
		// Dotted column path (e.g., json_col.nested_key).
		recordCol(p0, allowAlias, true, isSubquery, subInnerCols)
	}

	var walkSubquery func(sub *SelectStmt, outerAliases, outerInnerCols map[string]bool)
	var walkExpr func(e Expr, allowAlias, isSubquery bool, subAliases, subInnerCols map[string]bool)

	walkExpr = func(e Expr, allowAlias, isSubquery bool, subAliases, subInnerCols map[string]bool) {
		if e == nil || proj.allCols {
			return
		}
		if !isSubquery && exprHasRootJSONExtract(e, alias, tableName) {
			proj.needDoc = true
		}
		switch n := e.(type) {
		case *IdentExpr:
			recordIdent(n, allowAlias, isSubquery, subAliases, subInnerCols)
		case *JSONPathExpr:
			if id, ok := n.Target.(*IdentExpr); ok && len(id.Parts) == 1 && !(isSubquery && subAliases[id.Parts[0]]) && sourceMatchesQualifier(id.Parts[0], alias, tableName) {
				proj.needDoc = true
				recordCol(id.Parts[0], false, false, isSubquery, subInnerCols)
				return
			}
			walkExpr(n.Target, allowAlias, isSubquery, subAliases, subInnerCols)
		case *BinaryExpr:
			walkExpr(n.Left, allowAlias, isSubquery, subAliases, subInnerCols)
			walkExpr(n.Right, allowAlias, isSubquery, subAliases, subInnerCols)
		case *UnaryExpr:
			walkExpr(n.Child, allowAlias, isSubquery, subAliases, subInnerCols)
		case *BetweenExpr:
			walkExpr(n.Child, allowAlias, isSubquery, subAliases, subInnerCols)
			walkExpr(n.Low, allowAlias, isSubquery, subAliases, subInnerCols)
			walkExpr(n.High, allowAlias, isSubquery, subAliases, subInnerCols)
		case *InExpr:
			walkExpr(n.Child, allowAlias, isSubquery, subAliases, subInnerCols)
			for _, item := range n.List {
				walkExpr(item, allowAlias, isSubquery, subAliases, subInnerCols)
			}
		case *LikeExpr:
			walkExpr(n.Child, allowAlias, isSubquery, subAliases, subInnerCols)
			walkExpr(n.Pattern, allowAlias, isSubquery, subAliases, subInnerCols)
		case *FuncExpr:
			if isSubquery && n.Name == "JSON_EXTRACT" && len(n.Args) > 0 {
				if id, ok := n.Args[0].(*IdentExpr); ok && len(id.Parts) == 1 &&
					!subAliases[id.Parts[0]] && sourceMatchesQualifier(id.Parts[0], alias, tableName) {
					proj.needDoc = true
				}
			}
			for _, a := range n.Args {
				walkExpr(a, allowAlias, isSubquery, subAliases, subInnerCols)
			}
			for _, ob := range n.OrderBy {
				walkExpr(ob.Expr, allowAlias, isSubquery, subAliases, subInnerCols)
			}
			for _, ob := range n.WithinGroup {
				walkExpr(ob.Expr, allowAlias, isSubquery, subAliases, subInnerCols)
			}
		case *CastExpr:
			walkExpr(n.Expr, allowAlias, isSubquery, subAliases, subInnerCols)
		case *arrayToStringCastExpr:
			walkExpr(n.Expr, allowAlias, isSubquery, subAliases, subInnerCols)
		case *ArrayExpr:
			for _, el := range n.Elements {
				walkExpr(el, allowAlias, isSubquery, subAliases, subInnerCols)
			}
		case *SubscriptExpr:
			walkExpr(n.Target, allowAlias, isSubquery, subAliases, subInnerCols)
			walkExpr(n.Index, allowAlias, isSubquery, subAliases, subInnerCols)
		case *CaseExpr:
			walkExpr(n.Operand, allowAlias, isSubquery, subAliases, subInnerCols)
			walkExpr(n.Else, allowAlias, isSubquery, subAliases, subInnerCols)
			for _, w := range n.Whens {
				walkExpr(w.Cond, allowAlias, isSubquery, subAliases, subInnerCols)
				walkExpr(w.Result, allowAlias, isSubquery, subAliases, subInnerCols)
			}
		case *WindowExpr:
			if n.Func != nil {
				walkExpr(n.Func, allowAlias, isSubquery, subAliases, subInnerCols)
			}
			if n.Over != nil {
				for _, pb := range n.Over.PartitionBy {
					walkExpr(pb, allowAlias, isSubquery, subAliases, subInnerCols)
				}
				for _, ob := range n.Over.OrderBy {
					walkExpr(ob.Expr, allowAlias, isSubquery, subAliases, subInnerCols)
				}
				if n.Over.Frame != nil {
					walkExpr(n.Over.Frame.Start.Offset, allowAlias, isSubquery, subAliases, subInnerCols)
					walkExpr(n.Over.Frame.End.Offset, allowAlias, isSubquery, subAliases, subInnerCols)
				}
			}
		case *SubqueryExpr:
			walkSubquery(n.Query, subAliases, subInnerCols)
		case *InSubqueryExpr:
			walkExpr(n.Child, allowAlias, isSubquery, subAliases, subInnerCols)
			walkSubquery(n.Query, subAliases, subInnerCols)
		case *ExistsExpr:
			walkSubquery(n.Query, subAliases, subInnerCols)
		case *resolvedInSubqueryExpr:
			walkExpr(n.Child, allowAlias, isSubquery, subAliases, subInnerCols)
		case *resolvedExistsExpr:
			for _, oe := range n.OuterExprs {
				walkExpr(oe, allowAlias, isSubquery, subAliases, subInnerCols)
			}
			for _, oe := range n.CmpOuterExprs {
				walkExpr(oe, allowAlias, isSubquery, subAliases, subInnerCols)
			}
		case *resolvedScalarAggSubqueryExpr:
			for _, oe := range n.OuterExprs {
				walkExpr(oe, allowAlias, isSubquery, subAliases, subInnerCols)
			}
		}
	}

	walkSubquery = func(sub *SelectStmt, outerAliases, outerInnerCols map[string]bool) {
		if sub == nil || proj.allCols {
			return
		}
		sAliases, sCols := collectInnerScope(sub, ec.mgr, ec.allCTESchemas())
		mergedAliases := make(map[string]bool, len(outerAliases)+len(sAliases))
		for k, v := range outerAliases {
			mergedAliases[k] = v
		}
		for k, v := range sAliases {
			mergedAliases[k] = v
		}
		mergedCols := make(map[string]bool, len(outerInnerCols)+len(sCols))
		for k, v := range outerInnerCols {
			mergedCols[k] = v
		}
		for k, v := range sCols {
			mergedCols[k] = v
		}
		for _, cte := range sub.With {
			if cte != nil {
				// CTE definitions bind in the pre-source outer scope, matching
				// lateralOuterBinding.rewriteSelect before sub's FROM aliases exist.
				walkSubquery(cte.Query, outerAliases, outerInnerCols)
			}
		}
		walkTableFunc := func(tf *TableFunc, tfAliases, tfCols map[string]bool) {
			if tf == nil {
				return
			}
			for _, arg := range tf.Args {
				walkExpr(arg, false, true, tfAliases, tfCols)
			}
			if tf.JSONTable != nil {
				walkExpr(tf.JSONTable.CtxExpr, false, true, tfAliases, tfCols)
				walkExpr(tf.JSONTable.PathExpr, false, true, tfAliases, tfCols)
				for _, ve := range tf.JSONTable.VarExprs {
					walkExpr(ve, false, true, tfAliases, tfCols)
				}
				for _, c := range tf.JSONTable.Cols {
					walkExpr(c.EmpDefExpr, false, true, tfAliases, tfCols)
					walkExpr(c.ErrDefExpr, false, true, tfAliases, tfCols)
				}
			}
		}
		if sub.From.Subquery != nil {
			// A derived FROM subquery cannot see sibling bindings introduced by
			// sub itself; walk it in the outer scope (matching lateralOuterBinding).
			walkSubquery(sub.From.Subquery, outerAliases, outerInnerCols)
		}
		// FROM table-function arguments bind in the pre-source (outer) scope,
		// matching lateralOuterBinding before the function's output columns exist.
		walkTableFunc(sub.From.TableFunc, outerAliases, outerInnerCols)
		walkJoin := func(j *JoinClause) {
			if j == nil {
				return
			}
			// Non-LATERAL join sources bind in the pre-source outer scope,
			// matching lateralOuterBinding.rewriteSelect; only LATERAL join
			// sources can see sibling bindings introduced by sub itself.
			srcAliases, srcCols := outerAliases, outerInnerCols
			if j.Lateral {
				srcAliases, srcCols = mergedAliases, mergedCols
			}
			if j.Subquery != nil {
				walkSubquery(j.Subquery, srcAliases, srcCols)
			}
			walkTableFunc(j.TableFunc, srcAliases, srcCols)
			if j.leftIdent != nil {
				walkExpr(j.leftIdent, false, true, mergedAliases, mergedCols)
			}
			if j.rightIdent != nil {
				walkExpr(j.rightIdent, false, true, mergedAliases, mergedCols)
			}
			walkExpr(j.OnExpr, false, true, mergedAliases, mergedCols)
		}
		walkJoin(sub.Join)
		for _, ej := range sub.ExtraJoins {
			walkJoin(ej)
		}
		for _, row := range sub.Values {
			for _, ve := range row {
				walkExpr(ve, false, true, mergedAliases, mergedCols)
			}
		}
		for _, item := range sub.Select {
			if item.Star {
				if item.Expr != nil {
					if id, ok := item.Expr.(*IdentExpr); ok && len(id.Parts) > 0 && !mergedAliases[id.Parts[0]] && sourceMatchesQualifier(id.Parts[0], alias, tableName) {
						proj.allCols = true
						proj.needID = true
						proj.needDoc = true
						return
					}
				}
				continue
			}
			walkExpr(item.Expr, false, true, mergedAliases, mergedCols)
		}
		walkExpr(sub.Where, true, true, mergedAliases, mergedCols)
		walkExpr(sub.Having, false, true, mergedAliases, mergedCols)
		for _, ge := range sub.GroupBy {
			walkExpr(ge, false, true, mergedAliases, mergedCols)
		}
		for _, ob := range sub.OrderBy {
			walkExpr(ob.Expr, false, true, mergedAliases, mergedCols)
		}
		walkExpr(sub.Limit, false, true, mergedAliases, mergedCols)
		walkExpr(sub.Offset, false, true, mergedAliases, mergedCols)
		if sub.setOp != nil {
			for _, br := range sub.setOp.branches {
				walkSubquery(br.rhs, outerAliases, outerInnerCols)
			}
			for _, ob := range sub.setOp.orderBy {
				walkExpr(ob.Expr, false, true, mergedAliases, mergedCols)
			}
		}
		if sub.recursive != nil {
			walkSubquery(sub.recursive.term, outerAliases, outerInnerCols)
		}
	}

	// SELECT list (including qualified star checks).
	for _, item := range stmt.Select {
		if item.Star {
			if item.Expr == nil {
				proj.allCols = true
				proj.needID = true
				proj.needDoc = true
				return proj
			}
			if id, ok := item.Expr.(*IdentExpr); ok && len(id.Parts) > 0 && sourceMatchesQualifier(id.Parts[len(id.Parts)-1], alias, tableName) {
				proj.allCols = true
				proj.needID = true
				proj.needDoc = true
				return proj
			}
			continue
		}
		walkExpr(item.Expr, false, false, nil, nil)
	}

	// UNNEST clause (use saved unnestAlias="" while scanning the input path so
	// an input column with the same name as the UNNEST output alias is retained).
	if stmt.Unnest != nil {
		savedUnnestAlias := unnestAlias
		unnestAlias = ""
		if stmt.Unnest.PathIdent != nil {
			walkExpr(stmt.Unnest.PathIdent, false, false, nil, nil)
		} else if stmt.Unnest.Path != "" {
			recordIdent(&IdentExpr{Parts: strings.Split(stmt.Unnest.Path, ".")}, false, false, nil, nil)
		}
		unnestAlias = savedUnnestAlias
	}

	// JOIN clauses.
	walkJoin := func(j *JoinClause) {
		if j == nil {
			return
		}
		if j.leftIdent != nil {
			recordIdent(j.leftIdent, false, false, nil, nil)
		} else if j.LeftField != "" {
			recordIdent(&IdentExpr{Parts: strings.Split(j.LeftField, ".")}, false, false, nil, nil)
		}
		if j.rightIdent != nil {
			recordIdent(j.rightIdent, false, false, nil, nil)
		} else if j.RightField != "" {
			recordIdent(&IdentExpr{Parts: strings.Split(j.RightField, ".")}, false, false, nil, nil)
		}
		walkExpr(j.OnExpr, false, false, nil, nil)
		if j.Subquery != nil && j.Lateral {
			walkSubquery(j.Subquery, nil, nil)
		}
	}
	walkJoin(stmt.Join)
	for _, ej := range stmt.ExtraJoins {
		walkJoin(ej)
	}

	walkExpr(stmt.Where, false, false, nil, nil)
	walkExpr(stmt.Having, true, false, nil, nil)
	for _, ge := range stmt.GroupBy {
		walkExpr(ge, true, false, nil, nil)
	}
	for _, ob := range stmt.OrderBy {
		walkExpr(ob.Expr, true, false, nil, nil)
	}
	walkExpr(stmt.Limit, false, false, nil, nil)
	walkExpr(stmt.Offset, false, false, nil, nil)
	return proj
}

func isPlainIntDeclaredType(dt string) bool {
	u := strings.ToUpper(strings.TrimSpace(dt))
	switch u {
	case "", "INT", "INTEGER", "BIGINT", "SMALLINT", "TINYINT", "MEDIUMINT",
		"INT2", "INT4", "INT8", "INT16", "INT32", "INT64":
		return true
	default:
		return false
	}
}

func isPlainStringDeclaredType(dt string) bool {
	u := strings.ToUpper(strings.TrimSpace(dt))
	if u == "" || u == "TEXT" || u == "VARCHAR" || u == "CHAR" || u == "BPCHAR" ||
		u == "CHARACTER" || u == "CHARACTER VARYING" {
		return true
	}
	for _, p := range []string{"VARCHAR(", "CHAR(", "BPCHAR(", "CHARACTER(", "CHARACTER VARYING("} {
		if strings.HasPrefix(u, p) && strings.HasSuffix(u, ")") {
			return true
		}
	}
	return false
}

// buildCTESemiJoinPushdown builds an infallible IN-list predicate on stmt.From
// when stmt is an INNER JOIN against a small materialized CTE (<= 4096 rows)
// on a single column equality with uniform int64 or string key values.
func (ec *extendedExecCtx) buildCTESemiJoinPushdown(stmt *SelectStmt, fromAlias string) (Expr, bool) {
	const maxSemiJoinCTERows = 4096
	if stmt == nil || stmt.Join == nil || len(stmt.ExtraJoins) > 0 || stmt.Unnest != nil {
		return nil, false
	}
	j := stmt.Join
	if j.Subquery != nil || j.TableFunc != nil || j.Lateral || j.IsRight || j.IsFull || j.IsCross || j.Kind != query.JoinInner {
		return nil, false
	}
	cteTbl, isCTE := ec.ctes[j.Table]
	if !isCTE || len(cteTbl.rows) > maxSemiJoinCTERows {
		return nil, false
	}
	var idA, idB *IdentExpr
	if j.OnExpr == nil {
		if j.leftIdent != nil && j.rightIdent != nil {
			idA, idB = j.leftIdent, j.rightIdent
		} else if j.LeftField != "" && j.RightField != "" {
			idA = &IdentExpr{Parts: strings.Split(j.LeftField, ".")}
			idB = &IdentExpr{Parts: strings.Split(j.RightField, ".")}
		}
	} else if bin, ok := j.OnExpr.(*BinaryExpr); ok && bin.Op == query.OpEq {
		l, lok := bin.Left.(*IdentExpr)
		r, rok := bin.Right.(*IdentExpr)
		if lok && rok {
			idA, idB = l, r
		}
	}
	if idA == nil || idB == nil {
		return nil, false
	}
	rightAlias := j.Alias
	if rightAlias == "" {
		rightAlias = j.Table
	}
	resolvePair := func(leftID, rightID *IdentExpr) (leftCol string, rightSlot int, ok bool) {
		if len(leftID.Parts) == 0 || len(leftID.Parts) > 2 || len(rightID.Parts) == 0 || len(rightID.Parts) > 2 {
			return "", -1, false
		}
		if len(leftID.Parts) == 2 && !sourceMatchesQualifier(leftID.Parts[0], fromAlias, stmt.From.Name) {
			return "", -1, false
		}
		if len(rightID.Parts) == 2 && !sourceMatchesQualifier(rightID.Parts[0], rightAlias, j.Table) {
			return "", -1, false
		}
		lc := leftID.Parts[len(leftID.Parts)-1]
		rc := rightID.Parts[len(rightID.Parts)-1]
		slot, found := cteTbl.colIndex[rc]
		if !found || slot < 0 {
			return "", -1, false
		}
		return lc, slot, true
	}
	leftCol, rightSlot, ok := resolvePair(idA, idB)
	if !ok {
		leftCol, rightSlot, ok = resolvePair(idB, idA)
	}
	if !ok {
		return nil, false
	}
	col, err := ec.mgr.OpenCollection(stmt.From.Name)
	if err != nil {
		return nil, false
	}
	meta := col.Meta()
	var (
		wantKind query.ValueKind
		okKind   bool
	)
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
		return nil, false
	}
	if len(cteTbl.rows) == 0 {
		return nil, true
	}
	if wantKind == query.KindInt64 {
		seen := make(map[int64]struct{}, len(cteTbl.rows))
		uniq := make([]int64, 0, len(cteTbl.rows))
		for _, r := range cteTbl.rows {
			if rightSlot >= len(r) || r[rightSlot].IsNullOrMissing() {
				continue
			}
			v := r[rightSlot]
			if v.Kind != query.KindInt64 {
				return nil, false
			}
			if _, dup := seen[v.I64]; dup {
				continue
			}
			seen[v.I64] = struct{}{}
			uniq = append(uniq, v.I64)
		}
		if len(uniq) == 0 {
			return nil, true
		}
		savedUsed := ec.budget.used
		if err := ec.budget.addBytes(int64(len(uniq))*96 + 64); err != nil {
			ec.budget.used = savedUsed
			return nil, false
		}
		lits := make([]LiteralExpr, len(uniq))
		list := make([]Expr, len(uniq))
		for i, v := range uniq {
			lits[i].Val = query.Int64Value(v)
			list[i] = &lits[i]
		}
		return &InExpr{Child: &IdentExpr{Parts: []string{leftCol}}, List: list}, false
	}
	seen := make(map[string]struct{}, len(cteTbl.rows))
	uniq := make([]string, 0, len(cteTbl.rows))
	var extraBytes int64
	for _, r := range cteTbl.rows {
		if rightSlot >= len(r) || r[rightSlot].IsNullOrMissing() {
			continue
		}
		v := r[rightSlot]
		if v.Kind != query.KindString {
			return nil, false
		}
		s := v.AsString()
		if _, dup := seen[s]; dup {
			continue
		}
		seen[s] = struct{}{}
		uniq = append(uniq, s)
		extraBytes += int64(len(s))
	}
	if len(uniq) == 0 {
		return nil, true
	}
	savedUsed := ec.budget.used
	if err := ec.budget.addBytes(int64(len(uniq))*96 + extraBytes + 64); err != nil {
		ec.budget.used = savedUsed
		return nil, false
	}
	lits := make([]LiteralExpr, len(uniq))
	list := make([]Expr, len(uniq))
	for i, s := range uniq {
		lits[i].Val = query.StringValue(s)
		list[i] = &lits[i]
	}
	return &InExpr{Child: &IdentExpr{Parts: []string{leftCol}}, List: list}, false
}

func exprIsSafeForSingleTablePushdown(e Expr, tableName, alias string, schemaColSet map[string]bool) bool {
	if e == nil {
		return false
	}
	if exprHasRootJSONExtract(e, alias, tableName) {
		return false
	}
	ok := true
	var walk func(cur Expr)
	walk = func(cur Expr) {
		if cur == nil || !ok {
			return
		}
		switch n := cur.(type) {
		case *IdentExpr:
			if len(n.Parts) == 1 {
				if !schemaColSet[n.Parts[0]] {
					ok = false
				}
			} else if len(n.Parts) == 2 {
				if !sourceMatchesQualifier(n.Parts[0], alias, tableName) || !schemaColSet[n.Parts[1]] {
					ok = false
				}
			} else {
				ok = false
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
			for _, item := range n.List {
				walk(item)
			}
		case *LikeExpr:
			walk(n.Child)
			walk(n.Pattern)
		case *CastExpr:
			walk(n.Expr)
		case *FuncExpr:
			if isVolatileDecorrelateFuncName(n.Name) || len(n.OrderBy) > 0 || len(n.WithinGroup) > 0 {
				ok = false
				return
			}
			switch n.Name {
			case "COUNT", "SUM", "AVG", "MIN", "MAX",
				"ARRAY_AGG", "STRING_AGG", "JSONB_AGG", "JSON_AGG",
				"PERCENTILE_CONT", "PERCENTILE_DISC":
				ok = false
				return
			}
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
			ok = false
		}
	}
	walk(e)
	return ok
}

func (ec *extendedExecCtx) compilePushdownWhereFilter(
	col *collections.Collection,
	meta collections.CollectionMeta,
	name, alias string,
	where Expr,
	schemaColSet map[string]bool,
) *query.Expr {
	if where == nil || col == nil || len(schemaColSet) == 0 {
		return nil
	}
	sc := &selectCompiler{
		col:           col,
		catalogCtx:    ec.ctx,
		databaseName:  DatabaseNameFromContext(ec.ctx),
		sessionLookup: SessionParamLookupFromContext(ec.ctx),
		meta:          meta,
		stmt:          &SelectStmt{From: TableRef{Name: name, Alias: alias}},
		params:        ec.params,
		primaryTable:  name,
		primaryAlias:  alias,
		aggIndex:      make(map[string]string),
		docColIdx:     -1,
	}
	conjs := splitAndConjuncts(where)
	var pushed []*query.Expr
	for i, conj := range conjs {
		if !exprIsSafeForSingleTablePushdown(conj, name, alias, schemaColSet) {
			// Avoid dropping NULL rows via a pushed prefix when an unpushed
			// suffix conjunct can fail (SQL AND still evaluates the suffix on NULL).
			for _, rem := range conjs[i:] {
				if !exprIsInfallibleNoSideEffects(rem) {
					return nil
				}
			}
			break
		}
		qe, err := sc.lowerWhere(conj)
		if err != nil {
			for _, rem := range conjs[i:] {
				if !exprIsInfallibleNoSideEffects(rem) {
					return nil
				}
			}
			break
		}
		pushed = append(pushed, qe)
	}
	if len(pushed) == 0 {
		return nil
	}
	out := pushed[0]
	for _, qe := range pushed[1:] {
		out = query.And(out, qe)
	}
	return out
}

func pickCheapFallbackColumn(meta collections.CollectionMeta, schemaColNames []string) string {
	if meta.Options.RowSchema != nil {
		for _, c := range meta.Options.RowSchema.Columns {
			switch c.Type {
			case collections.RowColBool, collections.RowColInt64, collections.RowColUint64, collections.RowColFloat64:
				return c.Name
			}
		}
	} else if meta.Options.DocumentConstraints != nil {
		for _, cc := range meta.Options.DocumentConstraints.Columns {
			c := cc.ToRowColumnDef()
			switch c.Type {
			case collections.RowColBool, collections.RowColInt64, collections.RowColUint64, collections.RowColFloat64:
				return c.Name
			}
		}
	} else if layout, err := collections.ResolveTypedStorageLayout(meta); err == nil && layout.Enabled {
		for _, f := range layout.Fields {
			switch f.ValueType {
			case collections.ColumnStoreValueBool,
				collections.ColumnStoreValueInt8, collections.ColumnStoreValueInt16, collections.ColumnStoreValueInt32, collections.ColumnStoreValueInt64,
				collections.ColumnStoreValueUint8, collections.ColumnStoreValueUint16, collections.ColumnStoreValueUint32, collections.ColumnStoreValueUint64,
				collections.ColumnStoreValueFloat32, collections.ColumnStoreValueDouble:
				return f.Name
			}
		}
	}
	return schemaColNames[0]
}

func (ec *extendedExecCtx) loadCollectionToMemTable(col *collections.Collection, name, alias string) (*memTable, error) {
	return ec.loadCollectionToMemTableWithOmitDoc(col, name, alias, false)
}

func (ec *extendedExecCtx) loadCollectionToMemTableWithOmitDoc(col *collections.Collection, name, alias string, omitDoc bool) (*memTable, error) {
	return ec.loadCollectionToMemTableWithProjection(col, name, alias, omitDoc, memTableProjection{
		allCols: true,
		needID:  true,
		needDoc: true,
	})
}

var testOnLoadCollectionToMemTable atomic.Pointer[func(name string)]

func (ec *extendedExecCtx) loadCollectionToMemTableWithProjection(col *collections.Collection, name, alias string, omitDoc bool, proj memTableProjection) (*memTable, error) {
	if hk := testOnLoadCollectionToMemTable.Load(); hk != nil && *hk != nil {
		(*hk)(name)
	}
	meta := col.Meta()
	if isExplicitZeroColumnTable(meta) {
		opts := ec.opts
		opts.NullSemantics = query.NullSemanticsSQL
		cp, err := query.Compile(col, ec.mgr, query.QueryPlan{
			CollectionName: name,
			PostProject: []query.NamedExpr{
				{Name: "_id", Expr: query.Field("_id")},
			},
		}, opts)
		if err != nil {
			return nil, err
		}
		res, err := cp.Execute(ec.ctx)
		if err != nil {
			return nil, err
		}
		tbl := newMemTable(nil)
		tbl.rows = make([][]query.Value, len(res.Rows))
		for i := range res.Rows {
			tbl.rows[i] = []query.Value{}
		}
		return tbl.cloneWithAlias(alias, name), nil
	}
	if schemaColNames := collectionDeclaredColumnNames(meta); len(schemaColNames) > 0 {
		hasID := false
		hasDoc := false
		schemaColSet := make(map[string]bool, len(schemaColNames))
		for _, cn := range schemaColNames {
			schemaColSet[cn] = true
			if cn == "_id" {
				hasID = true
			} else if cn == "_doc" {
				hasDoc = true
			}
		}

		// Determine if any strictly-attributed identifier is absent from the
		// declared schema (meaning it refers to an undeclared JSON field in _doc).
		needDoc := proj.needDoc
		needID := proj.needID
		allCols := proj.allCols
		if !allCols && !needDoc {
			for cn := range proj.whereCols {
				if !schemaColSet[cn] {
					needDoc = true
					break
				}
			}
		}
		if !allCols && !needDoc {
			for cn := range proj.strictCols {
				if !schemaColSet[cn] && !proj.selectAliases[cn] {
					needDoc = true
					break
				}
			}
		}

		omitIDAndDoc := !allCols && !needID && !needDoc
		includeID := !omitIDAndDoc && !hasID
		includeDoc := !omitIDAndDoc && !hasDoc
		if metaOmitsPrimaryKeyIndex(meta) && omitIDAndDoc {
			includeID = false
			includeDoc = false
		}

		var selectedCols []string
		var extraDocCols []string
		if allCols {
			selectedCols = schemaColNames
		} else {
			selectedCols = make([]string, 0, len(proj.strictCols)+len(proj.unqualCols))
			for _, cn := range schemaColNames {
				if proj.strictCols[cn] || proj.unqualCols[cn] || proj.whereCols[cn] || (cn == "_id" && needID) || (cn == "_doc" && needDoc) {
					selectedCols = append(selectedCols, cn)
				}
			}
			// Only project hidden undeclared JSON fallback slots on single-table scans
			// so they can never shadow another input's unqualified column in a JOIN.
			if !proj.hasOtherSource && needDoc && !metaOmitsPrimaryKeyIndex(meta) && meta.Options.RowSchema == nil {
				seenExtra := make(map[string]bool)
				addExtra := func(cn string) {
					if schemaColSet[cn] || seenExtra[cn] || cn == "_id" || cn == "_doc" || strings.ContainsAny(cn, `.\`) {
						return
					}
					seenExtra[cn] = true
					extraDocCols = append(extraDocCols, cn)
				}
				for cn := range proj.whereCols {
					addExtra(cn)
				}
				for cn := range proj.strictCols {
					if !proj.selectAliases[cn] {
						addExtra(cn)
					}
				}
				sort.Strings(extraDocCols)
			}
			if len(selectedCols) == 0 && len(extraDocCols) == 0 && !includeID && !includeDoc {
				selectedCols = []string{pickCheapFallbackColumn(meta, schemaColNames)}
			}
		}

		cols := make([]string, 0, len(selectedCols)+len(extraDocCols)+2)
		postProj := make([]query.NamedExpr, 0, len(selectedCols)+len(extraDocCols)+2)
		idColIdx := -1
		if includeID {
			idColIdx = len(cols)
			cols = append(cols, "_id")
			postProj = append(postProj, query.NamedExpr{Name: "_id", Expr: query.Field("_id")})
		}
		for _, cn := range selectedCols {
			cols = append(cols, cn)
			expr := query.Field(escapeRowFieldProjectorPathForMeta(meta, cn))
			if castTarget, needsDecode := rowSchemaArrayReadDecodeTarget(meta.Options.RowSchema, cn); needsDecode {
				expr = query.Call("CAST", expr, query.Lit(query.StringValue(castTarget)))
			}
			postProj = append(postProj, query.NamedExpr{Name: cn, Expr: expr})
		}
		extraDocStart := len(cols)
		for _, cn := range extraDocCols {
			cols = append(cols, cn)
			postProj = append(postProj, query.NamedExpr{Name: cn, Expr: query.Field(escapeRowFieldProjectorPathForMeta(meta, cn))})
		}
		docColIdx := -1
		if includeDoc {
			docColIdx = len(cols)
			cols = append(cols, "_doc")
			if omitDoc {
				postProj = append(postProj, query.NamedExpr{Name: "_doc", Expr: query.Lit(query.NullValue())})
			} else {
				postProj = append(postProj, query.NamedExpr{Name: "_doc", Expr: query.Field("_doc")})
			}
		}
		bsonDocColIdx := -1
		if includeDoc && ec.budget.wantsRawBSON() && col != nil && meta.Options.RowSchema == nil && col.StorageLayoutSummary().DocumentFormat == collections.DocumentFormatBSON {
			bsonDocColIdx = len(cols)
			cols = append(cols, memTableRawBSONDocCol)
			postProj = append(postProj, query.NamedExpr{Name: memTableRawBSONDocCol, Expr: query.Field(query.PrimaryRawBSONDocField)})
		}

		buildMemTable := func() *memTable {
			tbl := newMemTable(cols)
			tbl.hasDeclaredDocCol = metaHasDeclaredColumn(meta, "doc")
			hideSyntheticID := idColIdx >= 0 && meta.Options.RowSchema == nil && meta.Options.DocumentConstraints != nil && len(meta.Options.DocumentConstraints.Columns) > 0
			if docColIdx >= 0 || bsonDocColIdx >= 0 || hideSyntheticID || len(extraDocCols) > 0 {
				tbl.hidden = make([]bool, len(cols))
				for i := range extraDocCols {
					tbl.hidden[extraDocStart+i] = true
				}
				if docColIdx >= 0 {
					tbl.hidden[docColIdx] = true
					tbl.markSyntheticDocSlot(docColIdx)
				}
				if bsonDocColIdx >= 0 {
					tbl.hidden[bsonDocColIdx] = true
					tbl.markSyntheticBSONDocSlot(bsonDocColIdx)
				}
				if hideSyntheticID {
					tbl.hidden[idColIdx] = true
				}
			}
			markMemTablePGArrayCols(tbl, meta.Options.RowSchema)
			markMemTableJSONBCols(tbl, meta.Options.RowSchema)
			applyCollectionMemTableTypes(tbl, meta)
			return tbl
		}

		if proj.emptyResult && !includeID && !includeDoc {
			return buildMemTable().cloneWithAlias(alias, name), nil
		}

		opts := ec.opts
		opts.NullSemantics = query.NullSemanticsSQL
		opts.Params = ec.qParams
		if omitIDAndDoc {
			opts.OmitRowID = true
			opts.SkipOrderByDocIDTieBreak = true
		}
		plan := query.QueryPlan{
			CollectionName: name,
			PostProject:    postProj,
		}
		if proj.where != nil && !proj.emptyResult {
			plan.Filter = ec.compilePushdownWhereFilter(col, meta, name, alias, proj.where, schemaColSet)
			if plan.Filter != nil && !metaOmitsPrimaryKeyIndex(meta) {
				rewritePlanPrimaryKeyPredicates(&plan, meta, opts.Params)
			}
		}
		cp, err := query.Compile(col, ec.mgr, plan, opts)
		if err != nil && plan.Filter != nil && (errors.Is(err, ErrUnsupportedSQL) || errors.Is(err, query.ErrUnsupportedPlan)) {
			plan.Filter = nil
			cp, err = query.Compile(col, ec.mgr, plan, opts)
		}
		if err != nil {
			return nil, err
		}
		if proj.emptyResult && !((includeID || includeDoc) && metaOmitsPrimaryKeyIndex(meta)) {
			return buildMemTable().cloneWithAlias(alias, name), nil
		}
		res, err := cp.Execute(ec.ctx)
		if err != nil {
			return nil, err
		}
		tbl := buildMemTable()
		tbl.rows = make([][]query.Value, 0, len(res.Rows))
		for _, r := range res.Rows {
			row := make([]query.Value, len(cols))
			for i := range row {
				if i < len(r.Values) {
					row[i] = r.Values[i]
				} else {
					row[i] = query.NullValue()
				}
			}
			if err := ec.budget.addValues(row); err != nil {
				return nil, err
			}
			tbl.rows = append(tbl.rows, row)
		}
		return tbl.cloneWithAlias(alias, name), nil
	}

	// Schemaless collection: scan documents and materialize top-level JSON fields.
	docFmt := col.StorageLayoutSummary().DocumentFormat
	var mat *collections.StoredDocumentJSONMaterializer
	if docFmt == collections.DocumentFormatTemplateV1 {
		var err error
		mat, err = col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return nil, err
		}
		defer func() { _ = mat.Close() }()
	}
	var matBuf []byte
	colSet := make(map[string]int)
	cols := []string{"_id"}
	colSet["_id"] = 0
	var docFields []map[string]query.Value
	var docIDs []string
	var docPayloads []query.Value
	var docBSONObjs []query.Value
	wantRawBSON := ec.budget.wantsRawBSON() && docFmt == collections.DocumentFormatBSON
	if wantRawBSON {
		docBSONObjs = make([]query.Value, 0)
	}

	decodeJSONFields := func(raw []byte) map[string]query.Value {
		if len(raw) == 0 {
			return nil
		}
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		root, dErr := decodeOrderedJSONValue(dec)
		if dErr != nil || root.Kind != query.KindObject {
			return nil
		}
		fields := make(map[string]query.Value, len(root.Elems)/2)
		for i := 0; i+1 < len(root.Elems); i += 2 {
			fields[root.Elems[i].AsString()] = root.Elems[i+1]
		}
		return fields
	}

	scanLimit := math.MaxInt
	if ec.opts.MaxScanDocs > 0 && ec.opts.MaxScanDocs < int64(math.MaxInt) {
		scanLimit = int(ec.opts.MaxScanDocs)
	}
	truncated, err := col.ScanBorrowedDocumentsRangeFuncContext(ec.ctx, collections.PrimaryKeyRangeScanOptions{}, scanLimit, func(rec collections.BorrowedDocumentRecord) (bool, error) {
		if err := ec.ctx.Err(); err != nil {
			return false, err
		}
		raw := rec.Document
		var fields map[string]query.Value
		var docVal query.Value
		switch docFmt {
		case collections.DocumentFormatTemplateV1:
			if len(raw) > 0 && raw[0] != '{' && mat != nil {
				var mErr error
				matBuf, mErr = mat.MaterializeJSONInto(matBuf[:0], raw)
				if mErr != nil {
					return false, mErr
				}
				raw = matBuf
			}
			fields = decodeJSONFields(raw)
			if len(raw) > 0 {
				docVal = query.BytesValue(append([]byte(nil), raw...))
			} else {
				docVal = query.NullValue()
			}
		case collections.DocumentFormatBSON:
			var doc bson.D
			if len(raw) > 0 && bson.Unmarshal(raw, &doc) == nil && len(doc) > 0 {
				fields = make(map[string]query.Value, len(doc))
				for _, elem := range doc {
					if qv, qErr := bsonAnyToQueryValue(elem.Value); qErr == nil {
						fields[elem.Key] = qv
					} else {
						fields[elem.Key] = query.ValueFromAny(elem.Value)
					}
				}
			}
			if len(raw) > 0 {
				if extJSON, bErr := bson.MarshalExtJSON(bson.Raw(raw), false, false); bErr == nil {
					docVal = query.BytesValue(extJSON)
				} else {
					docVal = query.NullValue()
				}
			} else {
				docVal = query.NullValue()
			}
		default:
			fields = decodeJSONFields(raw)
			if len(raw) > 0 {
				docVal = query.BytesValue(append([]byte(nil), raw...))
			} else {
				docVal = query.NullValue()
			}
		}
		docBytes := int64(56) + int64(len(rec.ID)) + estimateValueBytes(docVal)
		if wantRawBSON {
			docBytes += int64(len(raw)) + 24
		}
		for k, v := range fields {
			docBytes += 48 + int64(len(k)) + estimateValueBytes(v)
			if _, exists := colSet[k]; !exists {
				colSet[k] = len(cols)
				cols = append(cols, k)
			}
		}
		if err := ec.budget.addBytes(docBytes); err != nil {
			return false, err
		}
		if wantRawBSON {
			if len(raw) > 0 {
				docBSONObjs = append(docBSONObjs, rawBSONDocBytesValue(raw))
			} else {
				docBSONObjs = append(docBSONObjs, query.NullValue())
			}
		}
		docIDs = append(docIDs, string(rec.ID))
		docFields = append(docFields, fields)
		docPayloads = append(docPayloads, docVal)
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	if truncated {
		return nil, fmt.Errorf("%w: scan exceeded limit of %d documents", query.ErrScanLimitExceeded, scanLimit)
	}
	if len(cols) > 1 {
		sort.Strings(cols[1:])
	}

	docColIdx := len(cols)
	if _, hasDoc := colSet["_doc"]; !hasDoc {
		cols = append(cols, "_doc")
	} else {
		// Preserve the stored "_doc" field as a visible column and carry the
		// full raw document payload in a separate hidden synthetic slot.
		cols = append(cols, memTableRawDocCol)
	}
	bsonDocColIdx := -1
	if wantRawBSON {
		bsonDocColIdx = len(cols)
		cols = append(cols, memTableRawBSONDocCol)
	}
	tbl := newMemTable(cols)
	tbl.hasDeclaredDocCol = metaHasDeclaredColumn(meta, "doc")
	tbl.hidden = make([]bool, len(cols))
	tbl.hidden[docColIdx] = true
	tbl.markSyntheticDocSlot(docColIdx)
	if bsonDocColIdx >= 0 {
		tbl.hidden[bsonDocColIdx] = true
		tbl.markSyntheticBSONDocSlot(bsonDocColIdx)
	}
	tbl.rows = make([][]query.Value, len(docFields))
	rowOverhead := int64(24) + int64(len(cols))*int64(unsafe.Sizeof(query.Value{}))
	for i, fields := range docFields {
		if err := ec.budget.addBytes(rowOverhead); err != nil {
			return nil, err
		}
		row := make([]query.Value, len(cols))
		row[0] = query.StringValue(docIDs[i])
		for cIdx := 1; cIdx < len(cols); cIdx++ {
			if cIdx == docColIdx {
				row[cIdx] = docPayloads[i]
			} else if cIdx == bsonDocColIdx {
				row[cIdx] = docBSONObjs[i]
			} else if val, ok := fields[cols[cIdx]]; ok {
				row[cIdx] = val
			} else {
				row[cIdx] = query.NullValue()
			}
		}
		tbl.rows[i] = row
	}
	return tbl.cloneWithAlias(alias, name), nil
}

// --- Hash Join (INNER / LEFT / RIGHT / FULL) ---

func (ec *extendedExecCtx) execMemJoin(
	left *memTable,
	leftAlias, leftTable string,
	right *memTable,
	rightAlias string,
	j *JoinClause,
) (*memTable, error) {
	// Build combined column metadata & index (shared by CROSS JOIN and ON-based joins).
	nLeft := len(left.columns)
	nRight := len(right.columns)
	outCols := make([]string, 0, nLeft+nRight)
	outCols = append(outCols, left.columns...)
	outCols = append(outCols, right.columns...)

	colIdx := make(map[string]int, len(left.colIndex)+(nLeft+nRight)*3)
	qualIdx := make(map[recordColumn]int, len(left.qualIndex)+len(right.qualIndex)+(nLeft+nRight)*2)
	// Preserve already-qualified left entries from prior joins (e.g. FROM a, b, c).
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
	// Register qualified names for current left/right sources so they never collide,
	// preserving first-column precedence for duplicate column names within each source.
	seenLeftCols := make(map[string]bool, len(left.columns))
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
	seenRightCols := make(map[string]bool, len(right.columns))
	for i, c := range right.columns {
		if right.isSyntheticRawDocCol(i) || seenRightCols[c] {
			continue
		}
		seenRightCols[c] = true
		if rightAlias != "" {
			colIdx[rightAlias+"."+c] = nLeft + i
			qualIdx[recordColumn{source: rightAlias, field: c}] = nLeft + i
		}
		if j.Table != "" && j.Table != rightAlias {
			if _, exists := colIdx[j.Table+"."+c]; !exists {
				colIdx[j.Table+"."+c] = nLeft + i
			}
			if _, exists := qualIdx[recordColumn{source: j.Table, field: c}]; !exists {
				qualIdx[recordColumn{source: j.Table, field: c}] = nLeft + i
			}
		}
	}
	// Register unqualified names (left first, then right if not colliding).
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

	buildJoinedMemTable := func(outRows [][]query.Value) *memTable {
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
		if j.Table != "" {
			if j.Table == rightAlias {
				outRoots[j.Table] = true
			} else if _, leftHasCol := left.colIndex[j.Table]; !leftHasCol {
				outRoots[j.Table] = true
			}
		}
		outSchemaQual := make(map[string]bool, len(left.schemaQualSources)+len(right.schemaQualSources)+2)
		for k, v := range left.schemaQualSources {
			outSchemaQual[k] = v
		}
		for k, v := range right.schemaQualSources {
			outSchemaQual[k] = v
		}
		if strings.Contains(leftTable, ".") && leftTable != leftAlias {
			outSchemaQual[leftTable] = true
		}
		if strings.Contains(j.Table, ".") && j.Table != rightAlias {
			outSchemaQual[j.Table] = true
		}
		explicitForeignDoc := left.explicitDocRootAlias || right.explicitDocRootAlias ||
			(leftAlias == "doc" && !left.isDeclaredDocColumn()) ||
			rightAlias == "doc"
		docRootDeclared := !explicitForeignDoc && (left.docRootIsDeclaredCol || right.docRootIsDeclaredCol || left.isDeclaredDocColumn() || right.isDeclaredDocColumn())
		unnestSlots := joinUnnestAliasSlots(left, right, nLeft, colIdx)
		return &memTable{
			columns:               outCols,
			populateCols:          joinColumnMetadata(left.populateCols, right.populateCols, nLeft, nRight),
			recordSlots:           joinRecordIndexes(left, right),
			hidden:                joinColumnMetadata(left.hidden, right.hidden, nLeft, nRight),
			syntheticDocCols:      joinColumnMetadata(left.syntheticDocCols, right.syntheticDocCols, nLeft, nRight),
			syntheticDocSlots:     joinSyntheticDocSlots(left, right, leftAlias, leftTable, rightAlias, j.Table),
			syntheticBSONDocSlots: joinSyntheticBSONDocSlots(left, right, leftAlias, leftTable, rightAlias, j.Table),
			docBackedCols:         joinColumnMetadata(left.docBackedCols, right.docBackedCols, nLeft, nRight),
			unnestAliasSlots:      unnestSlots,
			asPGArrayCols:         joinColumnMetadata(left.asPGArrayCols, right.asPGArrayCols, nLeft, nRight),
			asJSONBCols:           joinColumnMetadata(left.asJSONBCols, right.asJSONBCols, nLeft, nRight),
			decodedJSONCols:       joinColumnMetadata(left.decodedJSONCols, right.decodedJSONCols, nLeft, nRight),
			scalarTypes:           joinColumnMetadata(left.scalarTypes, right.scalarTypes, nLeft, nRight),
			dbTypes:               joinColumnMetadata(left.dbTypes, right.dbTypes, nLeft, nRight),
			colIndex:              colIdx,
			qualIndex:             qualIdx,
			schemaQualSources:     outSchemaQual,
			rootAliases:           outRoots,
			hasDeclaredDocCol:     left.hasDeclaredDocCol || right.hasDeclaredDocCol,
			docRootIsDeclaredCol:  docRootDeclared,
			explicitDocRootAlias:  explicitForeignDoc,
			rows:                  outRows,
		}
	}

	if j.IsCross {
		var outRows [][]query.Value
		if len(left.rows) > 0 && len(right.rows) > 0 {
			for _, lRow := range left.rows {
				if err := ec.ctx.Err(); err != nil {
					return nil, err
				}
				for _, rRow := range right.rows {
					combined := make([]query.Value, nLeft+nRight)
					copy(combined, lRow)
					copy(combined[nLeft:], rRow)
					if err := ec.budget.addValues(combined); err != nil {
						return nil, err
					}
					outRows = append(outRows, combined)
				}
			}
		}
		return buildJoinedMemTable(outRows), nil
	}

	// Resolve which ON operand belongs to left vs right using parsed identifier
	// segments before flattening so unqualified quoted columns like "r.id" are
	// never misclassified as belonging to table/alias r.
	matchesIdentTablePref := func(id *IdentExpr, alias, table string) bool {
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
	isLeftPref := func(id *IdentExpr) bool {
		return matchesIdentTablePref(id, leftAlias, leftTable)
	}
	isRightPref := func(id *IdentExpr) bool {
		return matchesIdentTablePref(id, rightAlias, j.Table)
	}
	if j.OnExpr != nil {
		return ec.execMemJoinOnExpr(left, right, j, buildJoinedMemTable, isLeftPref, isRightPref)
	}

	leftKey, rightKey := j.equalityKeys()
	lIsLeft, lIsRight := isLeftPref(leftKey), isRightPref(leftKey)
	rIsLeft, rIsRight := isLeftPref(rightKey), isRightPref(rightKey)
	if (lIsLeft && rIsLeft) || (lIsRight && rIsRight) {
		return nil, fmt.Errorf("%w: JOIN ON must reference one left and one right column", ErrUnsupportedSQL)
	}
	if lIsRight || rIsLeft {
		leftKey, rightKey = rightKey, leftKey
	} else if !lIsLeft && !lIsRight && !rIsLeft && !rIsRight {
		_, _, lInLeft := left.resolveIdent(leftKey)
		_, _, lInRight := right.resolveIdent(leftKey)
		_, _, rInLeft := left.resolveIdent(rightKey)
		_, _, rInRight := right.resolveIdent(rightKey)
		lOnlyLeft := lInLeft && !lInRight
		lOnlyRight := lInRight && !lInLeft
		rOnlyLeft := rInLeft && !rInRight
		rOnlyRight := rInRight && !rInLeft
		if (lOnlyLeft && rOnlyLeft) || (lOnlyRight && rOnlyRight) {
			return nil, fmt.Errorf("%w: JOIN ON must reference one left and one right column", ErrUnsupportedSQL)
		}
		if lOnlyRight || rOnlyLeft {
			leftKey, rightKey = rightKey, leftKey
		}
	}

	if leftKey.Path() == "" {
		return nil, fmt.Errorf("%w: unknown join column %q", ErrSyntax, leftKey.Path())
	}
	if rightKey.Path() == "" {
		return nil, fmt.Errorf("%w: unknown join column %q", ErrSyntax, rightKey.Path())
	}
	leftKeyCE, err := compileMemExpr(leftKey, left, ec.params)
	if err != nil {
		return nil, err
	}
	rightKeyCE, err := compileMemExpr(rightKey, right, ec.params)
	if err != nil {
		return nil, err
	}

	// Hash build on right table (skipping NULL join keys).
	valSlotBytes := int64(unsafe.Sizeof(query.Value{}))
	if nRight := int64(len(right.rows)); nRight > 0 {
		// Reserve rightKeys (nRight * sizeof(Value)), matchedRight (nRight * 1B),
		// and hashBuckets map + bucket slice baseline before allocating.
		var savedUsed int64
		if ec.budget != nil {
			savedUsed = ec.budget.used
		}
		if err := ec.budget.addBytes(nRight*(valSlotBytes+1+40) + 64); err != nil {
			if ec.budget != nil {
				ec.budget.used = savedUsed
			}
			if errors.Is(err, query.ErrMemoryLimitExceeded) && ec.canUseJoinCTESpill() {
				if tbl, handled, sErr := ec.tryExecSpilledMemJoin(left, leftAlias, leftTable, right, rightAlias, j, buildJoinedMemTable, isLeftPref, isRightPref); sErr != nil {
					return nil, sErr
				} else if handled {
					return tbl, nil
				}
			}
			return nil, err
		}
	}
	rightKeys := make([]query.Value, len(right.rows))
	hashBuckets := make(map[uint64][]int, len(right.rows))
	for rIdx, rRow := range right.rows {
		kv, err := rightKeyCE.eval(rRow)
		if err != nil {
			return nil, err
		}
		if extra := estimateValueBytes(kv) - valSlotBytes; extra > 0 {
			if err := ec.budget.addBytes(extra); err != nil {
				return nil, err
			}
		}
		rightKeys[rIdx] = kv
		if kv.IsNullOrMissing() {
			continue
		}
		h := query.HashValue(kv)
		prev := hashBuckets[h]
		oldCap := cap(prev)
		next := append(prev, rIdx)
		if newCap := cap(next); newCap > oldCap && oldCap > 0 {
			if err := ec.budget.addBytes(int64(newCap-oldCap) * 8); err != nil {
				return nil, err
			}
		}
		hashBuckets[h] = next
	}

	emitLeftUnmatched := j.Kind == query.JoinLeft || j.IsFull
	emitRightUnmatched := j.IsRight || j.IsFull

	matchedRight := make([]bool, len(right.rows))
	var outRows [][]query.Value

	makeNullSlice := func(n int) []query.Value {
		s := make([]query.Value, n)
		for i := range s {
			s[i] = query.NullValue()
		}
		return s
	}

	for _, lRow := range left.rows {
		kv, err := leftKeyCE.eval(lRow)
		if err != nil {
			return nil, err
		}
		matched := false
		if !kv.IsNullOrMissing() {
			h := query.HashValue(kv)
			for _, rIdx := range hashBuckets[h] {
				rv := rightKeys[rIdx]
				if cmp, ok := query.CompareValues(kv, rv, query.NullSemanticsSQL); ok && cmp == 0 {
					matched = true
					matchedRight[rIdx] = true
					combined := make([]query.Value, nLeft+nRight)
					copy(combined, lRow)
					copy(combined[nLeft:], right.rows[rIdx])
					if err := ec.budget.addValues(combined); err != nil {
						return nil, err
					}
					outRows = append(outRows, combined)
				}
			}
		}
		if !matched && emitLeftUnmatched {
			combined := make([]query.Value, nLeft+nRight)
			copy(combined, lRow)
			copy(combined[nLeft:], makeNullSlice(nRight))
			if err := ec.budget.addValues(combined); err != nil {
				return nil, err
			}
			outRows = append(outRows, combined)
		}
	}

	if emitRightUnmatched {
		nullLeft := makeNullSlice(nLeft)
		for rIdx, rRow := range right.rows {
			if !matchedRight[rIdx] {
				combined := make([]query.Value, nLeft+nRight)
				copy(combined, nullLeft)
				copy(combined[nLeft:], rRow)
				if err := ec.budget.addValues(combined); err != nil {
					return nil, err
				}
				outRows = append(outRows, combined)
			}
		}
	}

	return buildJoinedMemTable(outRows), nil
}

// --- Subquery Resolution (Scalar, IN, EXISTS) ---

func advanceLocalCTESchema(scopeCTEs map[string]*memTable, cte *CTEDef, mgr *collections.CollectionManager) {
	if len(cte.Columns) > 0 {
		scopeCTEs[cte.Name] = &memTable{columns: cte.Columns}
	} else if orderedCols, ok := collectOrderedSelectOutputColumnsSeen(cte.Query, mgr, scopeCTEs, nil); ok {
		scopeCTEs[cte.Name] = &memTable{columns: orderedCols}
	} else if cteCols, ok := collectSelectOutputColumns(cte.Query, mgr, scopeCTEs); ok {
		colList := make([]string, 0, len(cteCols))
		for cn := range cteCols {
			colList = append(colList, cn)
		}
		sort.Strings(colList)
		scopeCTEs[cte.Name] = &memTable{columns: colList}
	} else {
		delete(scopeCTEs, cte.Name)
	}
}

func collectInnerScope(sub *SelectStmt, mgr *collections.CollectionManager, ctes map[string]*memTable) (aliases map[string]bool, cols map[string]bool) {
	return collectInnerScopeWithUnnest(sub, mgr, ctes, true)
}

func collectInnerScopeWithUnnest(sub *SelectStmt, mgr *collections.CollectionManager, ctes map[string]*memTable, includeUnnest bool) (aliases map[string]bool, cols map[string]bool) {
	aliases = make(map[string]bool)
	fromAlias := sub.From.Alias
	if fromAlias == "" && sub.From.TableFunc != nil {
		fromAlias = strings.ToLower(sub.From.TableFunc.Name)
	}
	registerScopeSourceAlias(aliases, sub.From.Name, fromAlias)
	if sub.Join != nil {
		jAlias := sub.Join.Alias
		if jAlias == "" && sub.Join.TableFunc != nil {
			jAlias = strings.ToLower(sub.Join.TableFunc.Name)
		}
		registerScopeSourceAlias(aliases, sub.Join.Table, jAlias)
	}
	for _, ej := range sub.ExtraJoins {
		ejAlias := ej.Alias
		if ejAlias == "" && ej.TableFunc != nil {
			ejAlias = strings.ToLower(ej.TableFunc.Name)
		}
		registerScopeSourceAlias(aliases, ej.Table, ejAlias)
	}

	// Incorporate locally declared sub.With CTE schemas before collecting inner columns.
	scopeCTEs := ctes
	if len(sub.With) > 0 {
		scopeCTEs = make(map[string]*memTable, len(ctes)+len(sub.With))
		for k, v := range ctes {
			scopeCTEs[k] = v
		}
		for _, cte := range sub.With {
			advanceLocalCTESchema(scopeCTEs, cte, mgr)
		}
	}

	// Collect known inner column names when available (no FROM -> known empty,
	// derived tables, CTEs, or strict RowSchema tables). Schemaless collections remain nil (unknown).
	var allJoins []*JoinClause
	if sub.Join != nil {
		allJoins = append(allJoins, sub.Join)
	}
	allJoins = append(allJoins, sub.ExtraJoins...)

	if sub.From.Name == "" && sub.From.Subquery == nil && sub.From.TableFunc == nil && len(allJoins) == 0 {
		cols = make(map[string]bool)
	} else {
		fromCols, fromKnown := collectTableRefColumns(sub.From, mgr, scopeCTEs)
		if fromKnown {
			if len(allJoins) == 0 {
				cols = fromCols
			} else {
				merged := make(map[string]bool, len(fromCols))
				for k := range fromCols {
					merged[k] = true
				}
				allKnown := true
				for _, j := range allJoins {
					joinRef := TableRef{Name: j.Table, Subquery: j.Subquery, TableFunc: j.TableFunc, Alias: j.Alias, ColumnAliases: j.ColumnAliases}
					joinCols, joinKnown := collectTableRefColumns(joinRef, mgr, scopeCTEs)
					if !joinKnown {
						allKnown = false
						break
					}
					for k := range joinCols {
						merged[k] = true
					}
				}
				if allKnown {
					cols = merged
				}
			}
		}
	}
	if includeUnnest && sub.Unnest != nil && sub.Unnest.Alias != "" {
		aliases[sub.Unnest.Alias] = true
		if cols != nil {
			cols[sub.Unnest.Alias] = true
		}
	}
	// Physical collections expose the virtual _doc column locally even though
	// SELECT * omits it; include _doc in inner correlation scope so unqualified
	// _doc references against physical tables are classified as local.
	if cols != nil && mgr != nil {
		fromIsCol := sub.From.Subquery == nil && sub.From.Name != "" && scopeCTEs[sub.From.Name] == nil
		if fromIsCol {
			if _, err := mgr.OpenCollection(sub.From.Name); err == nil {
				cols["_doc"] = true
			}
		}
		for _, j := range allJoins {
			if cols["_doc"] {
				break
			}
			if j.Subquery == nil && j.Table != "" && scopeCTEs[j.Table] == nil {
				if _, err := mgr.OpenCollection(j.Table); err == nil {
					cols["_doc"] = true
				}
			}
		}
	}
	return aliases, cols
}

func collectTableRefColumns(ref TableRef, mgr *collections.CollectionManager, ctes map[string]*memTable) (map[string]bool, bool) {
	return collectTableRefColumnsSeen(ref, mgr, ctes, nil)
}

func collectTableRefColumnsSeen(ref TableRef, mgr *collections.CollectionManager, ctes map[string]*memTable, seenViews map[string]bool) (map[string]bool, bool) {
	if ref.TableFunc != nil {
		names, ok := collectTableFuncOutputNames(ref, mgr)
		if !ok {
			return nil, false
		}
		cols := make(map[string]bool, len(names))
		for _, name := range names {
			cols[name] = true
		}
		return cols, true
	}
	if ref.Subquery != nil {
		if len(ref.ColumnAliases) > 0 {
			return collectAliasedSelectOutputColumnsSeen(ref.Subquery, ref.ColumnAliases, mgr, ctes, seenViews)
		}
		return collectSelectOutputColumnsSeen(ref.Subquery, mgr, ctes, seenViews)
	}
	if ref.Name == "" {
		return make(map[string]bool), true
	}
	if cteTbl, ok := ctes[ref.Name]; ok {
		cols := make(map[string]bool, len(cteTbl.columns))
		for i, c := range cteTbl.columns {
			if i < len(cteTbl.hidden) && cteTbl.hidden[i] {
				continue
			}
			cols[c] = true
		}
		return cols, true
	}
	if mgr != nil {
		if col, err := mgr.OpenCollection(ref.Name); err == nil {
			meta := col.Meta()
			if rs := meta.Options.RowSchema; rs != nil {
				cols := make(map[string]bool, len(rs.Columns)+1)
				cols["_id"] = true
				for _, c := range rs.Columns {
					cols[c.Name] = true
				}
				return cols, true
			}
			if dc := meta.Options.DocumentConstraints; dc != nil && len(dc.Columns) > 0 {
				names := documentDeclaredAndConstrainedColumns(meta)
				cols := make(map[string]bool, len(names)+1)
				cols["_id"] = true
				for _, name := range names {
					cols[name] = true
				}
				return cols, true
			}
			if meta.Options.DeclaredColumns != nil && len(*meta.Options.DeclaredColumns) > 0 {
				cols := make(map[string]bool, len(*meta.Options.DeclaredColumns)+1)
				cols["_id"] = true
				for _, name := range *meta.Options.DeclaredColumns {
					cols[name] = true
				}
				return cols, true
			}
			if layout, lErr := collections.ResolveTypedStorageLayout(meta); lErr == nil && layout.Enabled && len(layout.Fields) > 0 {
				cols := make(map[string]bool, len(layout.Fields)+1)
				cols["_id"] = true
				for _, f := range layout.Fields {
					if f.Name != "" {
						cols[f.Name] = true
					}
					if f.Path != "" {
						cols[f.Path] = true
					}
				}
				return cols, true
			}
		} else if !seenViews[ref.Name] {
			if viewSQL, isView, vErr := lookupView(context.Background(), mgr, ref.Name); vErr == nil && isView && viewSQL != "" {
				if parsed, pErr := Parse(viewSQL); pErr == nil {
					if viewSel, ok := parsed.(*SelectStmt); ok {
						nextSeen := make(map[string]bool, len(seenViews)+1)
						for k := range seenViews {
							nextSeen[k] = true
						}
						nextSeen[ref.Name] = true
						return collectSelectOutputColumnsSeen(viewSel, mgr, nil, nextSeen)
					}
				}
			}
		}
	}
	return nil, false
}

func collectAliasedSelectOutputColumnsSeen(sel *SelectStmt, colAliases []string, mgr *collections.CollectionManager, ctes map[string]*memTable, seenViews map[string]bool) (map[string]bool, bool) {
	if sel == nil {
		return nil, false
	}
	hasStar := false
	for _, item := range sel.Select {
		if item.Star {
			hasStar = true
			break
		}
	}
	if !hasStar {
		cols := make(map[string]bool, len(sel.Select))
		for i, item := range sel.Select {
			if i < len(colAliases) {
				cols[colAliases[i]] = true
				continue
			}
			if item.Alias != "" {
				cols[item.Alias] = true
				continue
			}
			if ident, ok := item.Expr.(*IdentExpr); ok && len(ident.Parts) > 0 {
				cols[ident.Parts[len(ident.Parts)-1]] = true
				continue
			}
			cols[defaultExprName(item.Expr, fmt.Sprintf("col%d", i))] = true
		}
		return cols, true
	}
	ordered, ok := collectOrderedSelectOutputColumnsSeen(sel, mgr, ctes, seenViews)
	if !ok {
		return nil, false
	}
	cols := make(map[string]bool, len(ordered)+len(colAliases))
	for i, c := range ordered {
		if i < len(colAliases) {
			cols[colAliases[i]] = true
		} else {
			cols[c] = true
		}
	}
	for i := len(ordered); i < len(colAliases); i++ {
		cols[colAliases[i]] = true
	}
	return cols, true
}

func collectOrderedTableRefColumnsSeen(ref TableRef, mgr *collections.CollectionManager, ctes map[string]*memTable, seenViews map[string]bool) ([]string, bool) {
	if ref.TableFunc != nil {
		return collectTableFuncOutputNames(ref, mgr)
	}
	if ref.Subquery != nil {
		ordered, ok := collectOrderedSelectOutputColumnsSeen(ref.Subquery, mgr, ctes, seenViews)
		if !ok {
			return nil, false
		}
		if len(ref.ColumnAliases) > 0 {
			renamed := append([]string(nil), ordered...)
			for i := 0; i < len(renamed) && i < len(ref.ColumnAliases); i++ {
				renamed[i] = ref.ColumnAliases[i]
			}
			return renamed, true
		}
		return ordered, true
	}
	if ref.Name == "" {
		return nil, true
	}
	if cteTbl, ok := ctes[ref.Name]; ok {
		cols := make([]string, 0, len(cteTbl.columns))
		for i, c := range cteTbl.columns {
			if i < len(cteTbl.hidden) && cteTbl.hidden[i] {
				continue
			}
			cols = append(cols, c)
		}
		return cols, true
	}
	if mgr != nil {
		if col, err := mgr.OpenCollection(ref.Name); err == nil {
			meta := col.Meta()
			if rs := meta.Options.RowSchema; rs != nil {
				hasID := false
				for _, c := range rs.Columns {
					if c.Name == "_id" {
						hasID = true
						break
					}
				}
				cols := make([]string, 0, len(rs.Columns)+1)
				if !hasID {
					cols = append(cols, "_id")
				}
				for _, c := range rs.Columns {
					cols = append(cols, c.Name)
				}
				return cols, true
			}
			if layout, lErr := collections.ResolveTypedStorageLayout(meta); lErr == nil && layout.Enabled && len(layout.Fields) > 0 {
				cols := make([]string, 0, len(layout.Fields)+1)
				cols = append(cols, "_id")
				for _, f := range layout.Fields {
					if f.Name != "" {
						cols = append(cols, f.Name)
					} else if f.Path != "" {
						cols = append(cols, f.Path)
					}
				}
				return cols, true
			}
		} else if !seenViews[ref.Name] {
			if viewSQL, isView, vErr := lookupView(context.Background(), mgr, ref.Name); vErr == nil && isView && viewSQL != "" {
				if parsed, pErr := Parse(viewSQL); pErr == nil {
					if viewSel, ok := parsed.(*SelectStmt); ok {
						nextSeen := make(map[string]bool, len(seenViews)+1)
						for k := range seenViews {
							nextSeen[k] = true
						}
						nextSeen[ref.Name] = true
						return collectOrderedSelectOutputColumnsSeen(viewSel, mgr, nil, nextSeen)
					}
				}
			}
		}
	}
	return nil, false
}

func collectOrderedSelectOutputColumnsSeen(sel *SelectStmt, mgr *collections.CollectionManager, ctes map[string]*memTable, seenViews map[string]bool) ([]string, bool) {
	if sel == nil {
		return nil, false
	}
	scopeCTEs := ctes
	if len(sel.With) > 0 {
		scopeCTEs = make(map[string]*memTable, len(ctes)+len(sel.With))
		for k, v := range ctes {
			scopeCTEs[k] = v
		}
		for _, cte := range sel.With {
			if len(cte.Columns) > 0 {
				scopeCTEs[cte.Name] = &memTable{columns: cte.Columns}
			} else if cteCols, ok := collectOrderedSelectOutputColumnsSeen(cte.Query, mgr, scopeCTEs, seenViews); ok {
				scopeCTEs[cte.Name] = &memTable{columns: cteCols}
			} else {
				delete(scopeCTEs, cte.Name)
			}
		}
	}
	var out []string
	for i, item := range sel.Select {
		if _, isQual := starQualifier(item); isQual {
			qCols, ok := qualifiedStarOrderedColumns(sel, item, mgr, scopeCTEs, seenViews)
			if !ok {
				return nil, false
			}
			out = append(out, qCols...)
			continue
		}
		if item.Star {
			fromCols, ok := collectOrderedTableRefColumnsSeen(sel.From, mgr, scopeCTEs, seenViews)
			if !ok {
				return nil, false
			}
			out = append(out, fromCols...)
			if sel.Unnest != nil && !sel.Unnest.AfterJoin {
				uCol := sel.Unnest.Alias
				if uCol == "" {
					uCol = sel.Unnest.Path
				}
				if uCol != "" {
					out = append(out, uCol)
				}
			}
			allJoins := make([]*JoinClause, 0, 1+len(sel.ExtraJoins))
			if sel.Join != nil {
				allJoins = append(allJoins, sel.Join)
			}
			allJoins = append(allJoins, sel.ExtraJoins...)
			for _, j := range allJoins {
				jRef := TableRef{Name: j.Table, Subquery: j.Subquery, TableFunc: j.TableFunc, Alias: j.Alias, ColumnAliases: j.ColumnAliases}
				jCols, ok := collectOrderedTableRefColumnsSeen(jRef, mgr, scopeCTEs, seenViews)
				if !ok {
					return nil, false
				}
				out = append(out, jCols...)
			}
			if sel.Unnest != nil && sel.Unnest.AfterJoin {
				uCol := sel.Unnest.Alias
				if uCol == "" {
					uCol = sel.Unnest.Path
				}
				if uCol != "" {
					out = append(out, uCol)
				}
			}
			continue
		}
		if item.Alias != "" {
			out = append(out, item.Alias)
			continue
		}
		if ident, ok := item.Expr.(*IdentExpr); ok && len(ident.Parts) > 0 {
			out = append(out, ident.Parts[len(ident.Parts)-1])
			continue
		}
		out = append(out, defaultExprName(item.Expr, fmt.Sprintf("col%d", i)))
	}
	return out, true
}

func collectSelectOutputColumns(sel *SelectStmt, mgr *collections.CollectionManager, ctes map[string]*memTable) (map[string]bool, bool) {
	return collectSelectOutputColumnsSeen(sel, mgr, ctes, nil)
}

func collectSelectOutputColumnsSeen(sel *SelectStmt, mgr *collections.CollectionManager, ctes map[string]*memTable, seenViews map[string]bool) (map[string]bool, bool) {
	if sel == nil {
		return nil, false
	}
	if selectHasQualifiedStar(sel) {
		ordered, ok := collectOrderedSelectOutputColumnsSeen(sel, mgr, ctes, seenViews)
		if !ok {
			return nil, false
		}
		cols := make(map[string]bool, len(ordered))
		for _, c := range ordered {
			cols[c] = true
		}
		return cols, true
	}
	scopeCTEs := ctes
	if len(sel.With) > 0 {
		scopeCTEs = make(map[string]*memTable, len(ctes)+len(sel.With))
		for k, v := range ctes {
			scopeCTEs[k] = v
		}
		for _, cte := range sel.With {
			if len(cte.Columns) > 0 {
				scopeCTEs[cte.Name] = &memTable{columns: cte.Columns}
			} else if cteCols, ok := collectSelectOutputColumnsSeen(cte.Query, mgr, scopeCTEs, seenViews); ok {
				colList := make([]string, 0, len(cteCols))
				for cn := range cteCols {
					colList = append(colList, cn)
				}
				scopeCTEs[cte.Name] = &memTable{columns: colList}
			} else {
				delete(scopeCTEs, cte.Name)
			}
		}
	}
	cols := make(map[string]bool, len(sel.Select))
	for i, item := range sel.Select {
		if item.Star {
			fromCols, ok := collectTableRefColumnsSeen(sel.From, mgr, scopeCTEs, seenViews)
			if !ok {
				return nil, false
			}
			for k := range fromCols {
				cols[k] = true
			}
			var allJoins []*JoinClause
			if sel.Join != nil {
				allJoins = append(allJoins, sel.Join)
			}
			allJoins = append(allJoins, sel.ExtraJoins...)
			for _, j := range allJoins {
				joinRef := TableRef{Name: j.Table, Subquery: j.Subquery, TableFunc: j.TableFunc, Alias: j.Alias, ColumnAliases: j.ColumnAliases}
				joinCols, ok := collectTableRefColumnsSeen(joinRef, mgr, scopeCTEs, seenViews)
				if !ok {
					return nil, false
				}
				for k := range joinCols {
					cols[k] = true
				}
			}
			if sel.Unnest != nil && sel.Unnest.Alias != "" {
				cols[sel.Unnest.Alias] = true
			}
			continue
		}
		if item.Alias != "" {
			cols[item.Alias] = true
			continue
		}
		if ident, ok := item.Expr.(*IdentExpr); ok && len(ident.Parts) > 0 {
			cols[ident.Parts[len(ident.Parts)-1]] = true
			continue
		}
		cols[defaultExprName(item.Expr, fmt.Sprintf("col%d", i))] = true
	}
	return cols, true
}

func exprRefsOuter(e Expr, outer *outerScope, innerAliases, innerCols map[string]bool, mgr *collections.CollectionManager, ctes map[string]*memTable) bool {
	return exprRefsOuterWithAliases(e, outer, innerAliases, innerCols, nil, mgr, ctes)
}

func exprRefsOuterWithAliases(e Expr, outer *outerScope, innerAliases, innerCols, localAliases map[string]bool, mgr *collections.CollectionManager, ctes map[string]*memTable) bool {
	if e == nil || outer == nil {
		return false
	}
	switch n := e.(type) {
	case *IdentExpr:
		if len(n.Parts) >= 3 {
			qual := n.Parts[0] + "." + n.Parts[1]
			if innerAliases[qual] || localAliases[qual] {
				return false
			}
			if outer.aliases[qual] {
				return true
			}
			if strings.EqualFold(n.Parts[0], "public") && !innerAliases[n.Parts[0]] && !localAliases[n.Parts[0]] && !outer.aliases[n.Parts[0]] {
				if innerAliases[n.Parts[1]] || localAliases[n.Parts[1]] {
					return false
				}
				if outer.aliases[n.Parts[1]] {
					return true
				}
			}
		}
		if len(n.Parts) >= 2 {
			root := n.Parts[0]
			if innerAliases[root] || localAliases[root] {
				return false
			}
			if outer.aliases[root] || (outer.populateTable != nil && !innerAliases[n.PostgresPart(0)] && !localAliases[n.PostgresPart(0)] && outer.resolvesPopulateIdent(n)) {
				return true
			}
			if innerCols != nil {
				return !innerCols[root] && outer.columns[root]
			}
			// Schemaless inner source: _id and _doc are always local on physical collections;
			// any other unqualified root matching an outer column is potentially correlated.
			if root == "_id" || root == "_doc" {
				return false
			}
			return outer.columns[root]
		}
		if len(n.Parts) == 1 {
			name := n.Parts[0]
			if localAliases[name] {
				return false
			}
			if outer.populateTable != nil {
				folded := n.PostgresPart(0)
				if !localAliases[folded] && !innerCols[folded] && !innerCols[name] && outer.resolvesPopulateIdent(n) {
					return true
				}
			}
			if innerCols != nil {
				return !innerCols[name] && outer.columns[name]
			}
			if name == "_id" || name == "_doc" {
				return false
			}
			return outer.columns[name]
		}
		return false
	case *BinaryExpr:
		return exprRefsOuterWithAliases(n.Left, outer, innerAliases, innerCols, localAliases, mgr, ctes) ||
			exprRefsOuterWithAliases(n.Right, outer, innerAliases, innerCols, localAliases, mgr, ctes)
	case *UnaryExpr:
		return exprRefsOuterWithAliases(n.Child, outer, innerAliases, innerCols, localAliases, mgr, ctes)
	case *BetweenExpr:
		return exprRefsOuterWithAliases(n.Child, outer, innerAliases, innerCols, localAliases, mgr, ctes) ||
			exprRefsOuterWithAliases(n.Low, outer, innerAliases, innerCols, localAliases, mgr, ctes) ||
			exprRefsOuterWithAliases(n.High, outer, innerAliases, innerCols, localAliases, mgr, ctes)
	case *InExpr:
		if exprRefsOuterWithAliases(n.Child, outer, innerAliases, innerCols, localAliases, mgr, ctes) {
			return true
		}
		for _, item := range n.List {
			if exprRefsOuterWithAliases(item, outer, innerAliases, innerCols, localAliases, mgr, ctes) {
				return true
			}
		}
		return false
	case *InSubqueryExpr:
		if exprRefsOuterWithAliases(n.Child, outer, innerAliases, innerCols, localAliases, mgr, ctes) {
			return true
		}
		nAliases, nCols := collectNestedSubqueryScope(n.Query, innerAliases, innerCols, mgr, ctes)
		return selectRefsOuter(n.Query, outer, nAliases, nCols, mgr, ctes)
	case *ExistsExpr:
		nAliases, nCols := collectNestedSubqueryScope(n.Query, innerAliases, innerCols, mgr, ctes)
		return selectRefsOuter(n.Query, outer, nAliases, nCols, mgr, ctes)
	case *SubqueryExpr:
		nAliases, nCols := collectNestedSubqueryScope(n.Query, innerAliases, innerCols, mgr, ctes)
		return selectRefsOuter(n.Query, outer, nAliases, nCols, mgr, ctes)
	case *LikeExpr:
		return exprRefsOuterWithAliases(n.Child, outer, innerAliases, innerCols, localAliases, mgr, ctes) ||
			exprRefsOuterWithAliases(n.Pattern, outer, innerAliases, innerCols, localAliases, mgr, ctes)
	case *JSONPathExpr:
		if id, ok := n.Target.(*IdentExpr); ok && len(id.Parts) == 1 {
			root := id.Parts[0]
			if innerAliases[root] || localAliases[root] || (innerCols != nil && innerCols[root]) {
				return false
			}
			if outer.aliases[root] {
				return true
			}
		}
		return exprRefsOuterWithAliases(n.Target, outer, innerAliases, innerCols, localAliases, mgr, ctes)
	case *FuncExpr:
		for i, a := range n.Args {
			if i == 0 && n.Name == "JSON_EXTRACT" {
				if id, ok := a.(*IdentExpr); ok && len(id.Parts) == 1 {
					root := id.Parts[0]
					if innerAliases[root] || localAliases[root] || (innerCols != nil && innerCols[root]) {
						continue
					}
					if outer.aliases[root] {
						return true
					}
				}
			}
			if exprRefsOuterWithAliases(a, outer, innerAliases, innerCols, localAliases, mgr, ctes) {
				return true
			}
		}
		return false
	case *CastExpr:
		return exprRefsOuterWithAliases(n.Expr, outer, innerAliases, innerCols, localAliases, mgr, ctes)
	case *ArrayExpr:
		for _, elem := range n.Elements {
			if exprRefsOuterWithAliases(elem, outer, innerAliases, innerCols, localAliases, mgr, ctes) {
				return true
			}
		}
		return false
	case *SubscriptExpr:
		return exprRefsOuterWithAliases(n.Target, outer, innerAliases, innerCols, localAliases, mgr, ctes) ||
			exprRefsOuterWithAliases(n.Index, outer, innerAliases, innerCols, localAliases, mgr, ctes)
	case *CaseExpr:
		if exprRefsOuterWithAliases(n.Operand, outer, innerAliases, innerCols, localAliases, mgr, ctes) ||
			exprRefsOuterWithAliases(n.Else, outer, innerAliases, innerCols, localAliases, mgr, ctes) {
			return true
		}
		for _, w := range n.Whens {
			if exprRefsOuterWithAliases(w.Cond, outer, innerAliases, innerCols, localAliases, mgr, ctes) ||
				exprRefsOuterWithAliases(w.Result, outer, innerAliases, innerCols, localAliases, mgr, ctes) {
				return true
			}
		}
		return false
	case *WindowExpr:
		if exprRefsOuterWithAliases(n.Func, outer, innerAliases, innerCols, localAliases, mgr, ctes) {
			return true
		}
		for _, p := range n.Over.PartitionBy {
			if exprRefsOuterWithAliases(p, outer, innerAliases, innerCols, localAliases, mgr, ctes) {
				return true
			}
		}
		for _, o := range n.Over.OrderBy {
			if exprRefsOuterWithAliases(o.Expr, outer, innerAliases, innerCols, localAliases, mgr, ctes) {
				return true
			}
		}
		if n.Over.Frame != nil {
			if exprRefsOuterWithAliases(n.Over.Frame.Start.Offset, outer, innerAliases, innerCols, localAliases, mgr, ctes) ||
				exprRefsOuterWithAliases(n.Over.Frame.End.Offset, outer, innerAliases, innerCols, localAliases, mgr, ctes) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func collectNestedSubqueryScope(sub *SelectStmt, parentAliases, parentCols map[string]bool, mgr *collections.CollectionManager, ctes map[string]*memTable) (map[string]bool, map[string]bool) {
	subAliases, subCols := collectInnerScope(sub, mgr, ctes)
	mergedAliases := make(map[string]bool, len(parentAliases)+len(subAliases))
	for k := range parentAliases {
		mergedAliases[k] = true
	}
	for k := range subAliases {
		mergedAliases[k] = true
	}
	var mergedCols map[string]bool
	if parentCols != nil && subCols != nil {
		mergedCols = make(map[string]bool, len(parentCols)+len(subCols))
		for k := range parentCols {
			mergedCols[k] = true
		}
		for k := range subCols {
			mergedCols[k] = true
		}
	}
	return mergedAliases, mergedCols
}

func registerScopeSourceAlias(aliases map[string]bool, tableName, alias string) {
	if alias != "" {
		aliases[alias] = true
		if tableName != "" && strings.Contains(tableName, ".") && alias == bareTableQualifier(tableName) {
			aliases[tableName] = true
		}
	} else if tableName != "" {
		aliases[tableName] = true
	}
}

func joinRefsOuter(j *JoinClause, outer *outerScope, innerAliases, innerCols map[string]bool, mgr *collections.CollectionManager, ctes map[string]*memTable) bool {
	if j == nil || outer == nil {
		return false
	}
	if j.Subquery != nil {
		dAliases, dCols := collectInnerScope(j.Subquery, mgr, ctes)
		if selectRefsOuter(j.Subquery, outer, dAliases, dCols, mgr, ctes) {
			return true
		}
	}
	if j.TableFunc != nil {
		for _, arg := range j.TableFunc.Args {
			if exprRefsOuter(arg, outer, nil, nil, mgr, ctes) {
				return true
			}
		}
	}
	if j.OnExpr != nil && exprRefsOuter(j.OnExpr, outer, innerAliases, innerCols, mgr, ctes) {
		return true
	}
	for _, f := range []string{j.LeftField, j.RightField} {
		if f == "" {
			continue
		}
		if exprRefsOuter(&IdentExpr{Parts: strings.Split(f, ".")}, outer, innerAliases, innerCols, mgr, ctes) {
			return true
		}
	}
	return false
}

func selectRefsOuter(sub *SelectStmt, outer *outerScope, innerAliases, innerCols map[string]bool, mgr *collections.CollectionManager, ctes map[string]*memTable) bool {
	if sub == nil || outer == nil {
		return false
	}
	scopeCTEs := ctes
	if len(sub.With) > 0 {
		scopeCTEs = make(map[string]*memTable, len(ctes)+len(sub.With))
		for k, v := range ctes {
			scopeCTEs[k] = v
		}
		for _, cte := range sub.With {
			if cte.Query != nil {
				cAliases, cCols := collectInnerScope(cte.Query, mgr, scopeCTEs)
				if selectRefsOuter(cte.Query, outer, cAliases, cCols, mgr, scopeCTEs) {
					return true
				}
			}
			advanceLocalCTESchema(scopeCTEs, cte, mgr)
		}
	}
	if sub.recursive != nil && sub.recursive.term != nil {
		termCTEs := make(map[string]*memTable, len(scopeCTEs)+1)
		for k, v := range scopeCTEs {
			termCTEs[k] = v
		}
		advanceLocalCTESchema(termCTEs, &CTEDef{Name: sub.recursive.name, Columns: sub.recursive.columns, Query: sub}, mgr)
		tAliases, tCols := collectInnerScope(sub.recursive.term, mgr, termCTEs)
		if selectRefsOuter(sub.recursive.term, outer, tAliases, tCols, mgr, termCTEs) {
			return true
		}
	}
	if sub.setOp != nil {
		for _, br := range sub.setOp.branches {
			bAliases, bCols := collectInnerScope(br.rhs, mgr, scopeCTEs)
			if selectRefsOuter(br.rhs, outer, bAliases, bCols, mgr, scopeCTEs) {
				return true
			}
		}
	}
	if joinRefsOuter(sub.Join, outer, innerAliases, innerCols, mgr, scopeCTEs) {
		return true
	}
	for _, ej := range sub.ExtraJoins {
		if joinRefsOuter(ej, outer, innerAliases, innerCols, mgr, scopeCTEs) {
			return true
		}
	}
	if sub.Unnest != nil && sub.Unnest.Path != "" {
		// Check UNNEST input against sources available before UNNEST emits its output alias.
		uAliases, uCols := innerAliases, innerCols
		if sub.Unnest.Alias != "" {
			preAliases, preCols := collectInnerScopeWithUnnest(sub, mgr, scopeCTEs, false)
			if !preAliases[sub.Unnest.Alias] && innerAliases[sub.Unnest.Alias] {
				uAliases = make(map[string]bool, len(innerAliases))
				for k, v := range innerAliases {
					if k != sub.Unnest.Alias {
						uAliases[k] = v
					}
				}
			}
			if preCols != nil && !preCols[sub.Unnest.Alias] && innerCols != nil && innerCols[sub.Unnest.Alias] {
				uCols = make(map[string]bool, len(innerCols))
				for k, v := range innerCols {
					if k != sub.Unnest.Alias {
						uCols[k] = v
					}
				}
			}
		}
		if exprRefsOuter(unnestPathIdent(sub.Unnest), outer, uAliases, uCols, mgr, scopeCTEs) {
			return true
		}
	}
	if sub.From.Subquery != nil {
		dAliases, dCols := collectInnerScope(sub.From.Subquery, mgr, scopeCTEs)
		if selectRefsOuter(sub.From.Subquery, outer, dAliases, dCols, mgr, scopeCTEs) {
			return true
		}
	}
	if sub.From.TableFunc != nil {
		for _, arg := range sub.From.TableFunc.Args {
			if exprRefsOuter(arg, outer, nil, nil, mgr, scopeCTEs) {
				return true
			}
		}
	}
	for _, item := range sub.Select {
		if !item.Star && exprRefsOuter(item.Expr, outer, innerAliases, innerCols, mgr, scopeCTEs) {
			return true
		}
	}
	// Select carries only VALUES row 0; walk every row.
	for _, row := range sub.Values {
		for _, e := range row {
			if exprRefsOuter(e, outer, innerAliases, innerCols, mgr, scopeCTEs) {
				return true
			}
		}
	}
	if exprRefsOuter(sub.Where, outer, innerAliases, innerCols, mgr, scopeCTEs) {
		return true
	}
	allAliases, unambigAliases, hasAgg := collectSelectAliases(sub)
	for _, ge := range sub.GroupBy {
		if groupByExprRefsOuter(ge, outer, innerAliases, innerCols, unambigAliases, mgr, scopeCTEs) {
			return true
		}
	}
	if exprRefsOuterWithAliases(sub.Having, outer, innerAliases, innerCols, unambigAliases, mgr, scopeCTEs) {
		return true
	}
	for _, ob := range sub.OrderBy {
		if orderByExprRefsOuter(ob.Expr, outer, innerAliases, innerCols, allAliases, unambigAliases, hasAgg, mgr, scopeCTEs) {
			return true
		}
	}
	return false
}

func collectSelectAliases(sub *SelectStmt) (allAliases, unambigAliases map[string]bool, hasAgg bool) {
	hasAgg = len(sub.GroupBy) > 0 || sub.Having != nil
	seen := make(map[string]int, len(sub.Select))
	for _, item := range sub.Select {
		if item.Star {
			continue
		}
		if !hasAgg && containsNonWindowAggregate(item.Expr) {
			hasAgg = true
		}
		if item.Alias != "" {
			seen[item.Alias]++
		}
	}
	if !hasAgg {
		for _, ob := range sub.OrderBy {
			if containsNonWindowAggregate(ob.Expr) {
				hasAgg = true
				break
			}
		}
	}
	if len(seen) > 0 {
		allAliases = make(map[string]bool, len(seen))
		unambigAliases = make(map[string]bool, len(seen))
		for k, cnt := range seen {
			allAliases[k] = true
			if cnt == 1 {
				unambigAliases[k] = true
			}
		}
	}
	return allAliases, unambigAliases, hasAgg
}

func groupByExprRefsOuter(ge Expr, outer *outerScope, innerAliases, innerCols, unambigAliases map[string]bool, mgr *collections.CollectionManager, scopeCTEs map[string]*memTable) bool {
	if id, ok := ge.(*IdentExpr); ok && len(id.Parts) == 1 && unambigAliases[id.Parts[0]] {
		return false
	}
	return exprRefsOuter(ge, outer, innerAliases, innerCols, mgr, scopeCTEs)
}

func orderByExprRefsOuter(oe Expr, outer *outerScope, innerAliases, innerCols, allAliases, unambigAliases map[string]bool, hasAgg bool, mgr *collections.CollectionManager, scopeCTEs map[string]*memTable) bool {
	if id, ok := oe.(*IdentExpr); ok && len(id.Parts) == 1 && allAliases[id.Parts[0]] {
		return false
	}
	if hasAgg {
		return exprRefsOuterWithAliases(oe, outer, innerAliases, innerCols, unambigAliases, mgr, scopeCTEs)
	}
	return exprRefsOuter(oe, outer, innerAliases, innerCols, mgr, scopeCTEs)
}

func exprRefsInner(e Expr, innerAliases, innerCols map[string]bool, outer *outerScope) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *IdentExpr:
		if len(n.Parts) >= 2 {
			root := n.Parts[0]
			if innerAliases[root] {
				return true
			}
			if outer != nil && outer.aliases[root] {
				return false
			}
			if innerCols != nil {
				return innerCols[root]
			}
			// Schemaless inner source: any unqualified root may exist on inner documents.
			return true
		}
		if len(n.Parts) == 1 {
			if innerCols != nil {
				return innerCols[n.Parts[0]]
			}
			// Schemaless inner source: any unqualified identifier may exist on inner documents.
			return true
		}
		return false
	case *BinaryExpr:
		return exprRefsInner(n.Left, innerAliases, innerCols, outer) || exprRefsInner(n.Right, innerAliases, innerCols, outer)
	case *UnaryExpr:
		return exprRefsInner(n.Child, innerAliases, innerCols, outer)
	case *BetweenExpr:
		return exprRefsInner(n.Child, innerAliases, innerCols, outer) ||
			exprRefsInner(n.Low, innerAliases, innerCols, outer) ||
			exprRefsInner(n.High, innerAliases, innerCols, outer)
	case *InExpr:
		if exprRefsInner(n.Child, innerAliases, innerCols, outer) {
			return true
		}
		for _, item := range n.List {
			if exprRefsInner(item, innerAliases, innerCols, outer) {
				return true
			}
		}
		return false
	case *InSubqueryExpr:
		return exprRefsInner(n.Child, innerAliases, innerCols, outer)
	case *LikeExpr:
		return exprRefsInner(n.Child, innerAliases, innerCols, outer) || exprRefsInner(n.Pattern, innerAliases, innerCols, outer)
	case *JSONPathExpr:
		if id, ok := n.Target.(*IdentExpr); ok && len(id.Parts) == 1 {
			root := id.Parts[0]
			if innerAliases[root] || (innerCols != nil && innerCols[root]) {
				return true
			}
			if outer != nil && outer.aliases[root] {
				return false
			}
		}
		return exprRefsInner(n.Target, innerAliases, innerCols, outer)
	case *FuncExpr:
		for i, a := range n.Args {
			if i == 0 && n.Name == "JSON_EXTRACT" {
				if id, ok := a.(*IdentExpr); ok && len(id.Parts) == 1 {
					root := id.Parts[0]
					if innerAliases[root] || (innerCols != nil && innerCols[root]) {
						return true
					}
					if outer != nil && outer.aliases[root] {
						continue
					}
				}
			}
			if exprRefsInner(a, innerAliases, innerCols, outer) {
				return true
			}
		}
		return false
	case *CastExpr:
		return exprRefsInner(n.Expr, innerAliases, innerCols, outer)
	case *ArrayExpr:
		for _, elem := range n.Elements {
			if exprRefsInner(elem, innerAliases, innerCols, outer) {
				return true
			}
		}
		return false
	case *SubscriptExpr:
		return exprRefsInner(n.Target, innerAliases, innerCols, outer) ||
			exprRefsInner(n.Index, innerAliases, innerCols, outer)
	case *CaseExpr:
		if exprRefsInner(n.Operand, innerAliases, innerCols, outer) || exprRefsInner(n.Else, innerAliases, innerCols, outer) {
			return true
		}
		for _, w := range n.Whens {
			if exprRefsInner(w.Cond, innerAliases, innerCols, outer) || exprRefsInner(w.Result, innerAliases, innerCols, outer) {
				return true
			}
		}
		return false
	case *WindowExpr:
		if exprRefsInner(n.Func, innerAliases, innerCols, outer) {
			return true
		}
		for _, p := range n.Over.PartitionBy {
			if exprRefsInner(p, innerAliases, innerCols, outer) {
				return true
			}
		}
		for _, o := range n.Over.OrderBy {
			if exprRefsInner(o.Expr, innerAliases, innerCols, outer) {
				return true
			}
		}
		if n.Over.Frame != nil {
			if exprRefsInner(n.Over.Frame.Start.Offset, innerAliases, innerCols, outer) ||
				exprRefsInner(n.Over.Frame.End.Offset, innerAliases, innerCols, outer) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func splitAndConjuncts(e Expr) []Expr {
	if e == nil {
		return nil
	}
	if bin, ok := e.(*BinaryExpr); ok && bin.Op == query.OpAnd {
		return append(splitAndConjuncts(bin.Left), splitAndConjuncts(bin.Right)...)
	}
	return []Expr{e}
}

func combineAndConjuncts(conjs []Expr) Expr {
	if len(conjs) == 0 {
		return nil
	}
	cur := conjs[0]
	for i := 1; i < len(conjs); i++ {
		cur = &BinaryExpr{Op: query.OpAnd, Left: cur, Right: conjs[i]}
	}
	return cur
}

func collectMemTableCols(tbl *memTable) map[string]bool {
	cols := make(map[string]bool, len(tbl.columns))
	for i, c := range tbl.columns {
		if i < len(tbl.hidden) && tbl.hidden[i] {
			continue
		}
		cols[c] = true
	}
	return cols
}

func (ec *extendedExecCtx) resolveInnerScope(sub *SelectStmt, outer *outerScope, scopeCTEs map[string]*memTable) (map[string]bool, map[string]bool, error) {
	return ec.resolveInnerScopeWithUnnest(sub, outer, scopeCTEs, true, nil)
}

func (ec *extendedExecCtx) resolveInnerScopeWithUnnest(sub *SelectStmt, outer *outerScope, scopeCTEs map[string]*memTable, includeUnnest bool, unnestPathExpr Expr) (map[string]bool, map[string]bool, error) {
	if len(ec.spilledCTEs) > 0 {
		merged := make(map[string]*memTable, len(scopeCTEs)+len(ec.spilledCTEs))
		for k, rel := range ec.spilledCTEs {
			if rel != nil && rel.schema != nil {
				merged[k] = rel.schema
			}
		}
		for k, v := range scopeCTEs {
			merged[k] = v
		}
		scopeCTEs = merged
	}
	innerAliases, innerCols := collectInnerScopeWithUnnest(sub, ec.mgr, scopeCTEs, includeUnnest)
	if innerCols != nil {
		return innerAliases, innerCols, nil
	}
	// Only materialize schemaless inner sources when an outer reference is actually
	// possible; uncorrelated subqueries (e.g. LIMIT 0 over a huge schemaless collection)
	// must not scan the source just to classify correlation.
	if outer == nil {
		return innerAliases, nil, nil
	}
	if unnestPathExpr != nil {
		if !exprRefsOuter(unnestPathExpr, outer, innerAliases, nil, ec.mgr, scopeCTEs) {
			return innerAliases, nil, nil
		}
	} else if !selectRefsOuter(sub, outer, innerAliases, nil, ec.mgr, scopeCTEs) {
		return innerAliases, nil, nil
	}

	// Build local CTE scope (keeping unknown-schema local CTE names distinct from
	// physical collections so a local CTE is never misresolved via loadTableSource).
	effCTEs := scopeCTEs
	localCTENames := make(map[string]bool, len(sub.With))
	if len(sub.With) > 0 {
		effCTEs = make(map[string]*memTable, len(scopeCTEs)+len(sub.With))
		for k, v := range scopeCTEs {
			effCTEs[k] = v
		}
		for _, cte := range sub.With {
			localCTENames[cte.Name] = true
			advanceLocalCTESchema(effCTEs, cte, ec.mgr)
		}
		// Materialize local CTEs in declaration order whenever any local CTE has
		// an unknown schema so dependent CTEs (e.g. b referencing earlier CTE a)
		// resolve their dependencies in the exact same local CTE environment.
		needMatCTE := false
		for _, cte := range sub.With {
			if cte.Query != nil {
				if _, hasSchema := effCTEs[cte.Name]; !hasSchema {
					needMatCTE = true
					break
				}
			}
		}
		if needMatCTE {
			prevCTEs := ec.ctes
			prevSpilled := ec.spilledCTEs
			matCTEs := make(map[string]*memTable, len(ec.ctes)+len(sub.With))
			for k, v := range ec.ctes {
				matCTEs[k] = v
			}
			var matSpilled map[string]*spilledCTERel
			if len(ec.spilledCTEs) > 0 {
				matSpilled = make(map[string]*spilledCTERel, len(ec.spilledCTEs))
				for k, v := range ec.spilledCTEs {
					matSpilled[k] = v
				}
			}
			ec.ctes = matCTEs
			ec.spilledCTEs = matSpilled
			for _, cte := range sub.With {
				if cte.Query == nil {
					continue
				}
				scopeSchemas := ec.allCTESchemas()
				cAliases, cCols, cErr := ec.resolveInnerScope(cte.Query, outer, scopeSchemas)
				if cErr != nil {
					ec.ctes = prevCTEs
					ec.spilledCTEs = prevSpilled
					return nil, nil, cErr
				}
				if selectRefsOuter(cte.Query, outer, cAliases, cCols, ec.mgr, scopeSchemas) {
					continue
				}
				tbl, evalErr := ec.evalSelect(cte.Query, nil)
				if evalErr != nil {
					ec.ctes = prevCTEs
					ec.spilledCTEs = prevSpilled
					return nil, nil, evalErr
				}
				matCTEs[cte.Name] = tbl
				delete(matSpilled, cte.Name)
				colMap := collectMemTableCols(tbl)
				colList := make([]string, 0, len(colMap))
				for cn := range colMap {
					colList = append(colList, cn)
				}
				effCTEs[cte.Name] = &memTable{columns: colList}
			}
			ec.ctes = prevCTEs
			ec.spilledCTEs = prevSpilled
		}
	}

	// Resolve materialized column names for schemaless inner collections/views
	// so unqualified correlation checks classify local vs outer columns accurately.
	fromCols, fromKnown := collectTableRefColumns(sub.From, ec.mgr, effCTEs)
	if !fromKnown && sub.From.Subquery == nil && sub.From.Name != "" && effCTEs[sub.From.Name] == nil && !localCTENames[sub.From.Name] {
		tbl, err := ec.loadTableSource(sub.From.Name, sub.From.Alias)
		if err != nil {
			return nil, nil, err
		}
		fromCols = collectMemTableCols(tbl)
		if _, openErr := ec.mgr.OpenCollection(sub.From.Name); openErr == nil {
			fromCols["_doc"] = true
		}
		fromKnown = true
	}
	if !fromKnown {
		return innerAliases, nil, nil
	}
	var allJoins []*JoinClause
	if sub.Join != nil {
		allJoins = append(allJoins, sub.Join)
	}
	allJoins = append(allJoins, sub.ExtraJoins...)

	var cols map[string]bool
	if len(allJoins) == 0 {
		cols = fromCols
	} else {
		cols = make(map[string]bool, len(fromCols))
		for k := range fromCols {
			cols[k] = true
		}
		for _, j := range allJoins {
			joinRef := TableRef{Name: j.Table, Subquery: j.Subquery, TableFunc: j.TableFunc, Alias: j.Alias, ColumnAliases: j.ColumnAliases}
			joinCols, joinKnown := collectTableRefColumns(joinRef, ec.mgr, effCTEs)
			if !joinKnown && j.Subquery == nil && j.Table != "" && effCTEs[j.Table] == nil && !localCTENames[j.Table] {
				tbl, err := ec.loadTableSource(j.Table, j.Alias)
				if err != nil {
					return nil, nil, err
				}
				joinCols = collectMemTableCols(tbl)
				if _, openErr := ec.mgr.OpenCollection(j.Table); openErr == nil {
					joinCols["_doc"] = true
				}
				joinKnown = true
			}
			if !joinKnown {
				return innerAliases, nil, nil
			}
			for k := range joinCols {
				cols[k] = true
			}
		}
	}
	if includeUnnest && sub.Unnest != nil && sub.Unnest.Alias != "" {
		cols[sub.Unnest.Alias] = true
	}
	return innerAliases, cols, nil
}

func exprHasInSubquery(e Expr) bool {
	found := false
	_, _, _ = transformExpr(e, func(cur Expr) (Expr, bool, bool, error) {
		if found {
			return cur, false, false, nil
		}
		if _, ok := cur.(*InSubqueryExpr); ok {
			found = true
			return cur, false, false, nil
		}
		return cur, false, true, nil
	})
	return found
}

func replaceDeferredSubqueriesWithNull(e Expr) Expr {
	if e == nil {
		return nil
	}
	out, _, _ := transformExpr(e, func(cur Expr) (Expr, bool, bool, error) {
		switch n := cur.(type) {
		case *SubqueryExpr, *ExistsExpr:
			return &LiteralExpr{Val: query.NullValue()}, true, false, nil
		case *WindowExpr:
			changed := false
			var newFunc *FuncExpr
			if n.Func != nil {
				tf := replaceDeferredSubqueriesWithNull(n.Func)
				if fn, ok := tf.(*FuncExpr); ok && fn != n.Func {
					newFunc = fn
					changed = true
				}
			}
			var newOver *WindowSpec
			if n.Over != nil {
				overCopy := *n.Over
				overChanged := false
				if len(n.Over.PartitionBy) > 0 {
					pb := make([]Expr, len(n.Over.PartitionBy))
					for i, p := range n.Over.PartitionBy {
						np := replaceDeferredSubqueriesWithNull(p)
						pb[i] = np
						if np != p {
							overChanged = true
						}
					}
					if overChanged {
						overCopy.PartitionBy = pb
					}
				}
				if len(n.Over.OrderBy) > 0 {
					ob := make([]OrderByItem, len(n.Over.OrderBy))
					obChanged := false
					for i, o := range n.Over.OrderBy {
						no := o
						no.Expr = replaceDeferredSubqueriesWithNull(o.Expr)
						ob[i] = no
						if no.Expr != o.Expr {
							obChanged = true
						}
					}
					if obChanged {
						overCopy.OrderBy = ob
						overChanged = true
					}
				}
				if n.Over.Frame != nil && (n.Over.Frame.Start.Offset != nil || n.Over.Frame.End.Offset != nil) {
					startOff := replaceDeferredSubqueriesWithNull(n.Over.Frame.Start.Offset)
					endOff := replaceDeferredSubqueriesWithNull(n.Over.Frame.End.Offset)
					if startOff != n.Over.Frame.Start.Offset || endOff != n.Over.Frame.End.Offset {
						frameCopy := *n.Over.Frame
						frameCopy.Start.Offset = startOff
						frameCopy.End.Offset = endOff
						overCopy.Frame = &frameCopy
						overChanged = true
					}
				}
				if overChanged {
					newOver = &overCopy
					changed = true
				}
			}
			if changed {
				winCopy := *n
				if newFunc != nil {
					winCopy.Func = newFunc
				}
				if newOver != nil {
					winCopy.Over = newOver
				}
				return &winCopy, true, false, nil
			}
			return cur, false, false, nil
		}
		return cur, false, true, nil
	})
	return out
}

func replaceDeferredInSubqueriesWithNull(e Expr) Expr {
	if e == nil {
		return nil
	}
	out, _, _ := transformExpr(e, func(cur Expr) (Expr, bool, bool, error) {
		if _, ok := cur.(*InSubqueryExpr); ok {
			return &LiteralExpr{Val: query.NullValue()}, true, false, nil
		}
		return cur, false, true, nil
	})
	return out
}

func (ec *extendedExecCtx) validateInSubqueriesZeroRow(e Expr, emptyTbl *memTable, outer *outerScope) error {
	if e == nil {
		return nil
	}
	var firstErr error
	_, _, _ = transformExpr(e, func(cur Expr) (Expr, bool, bool, error) {
		if firstErr != nil {
			return cur, false, false, nil
		}
		if s, ok := cur.(*InSubqueryExpr); ok {
			if err := ec.validateSubqueriesZeroRow(s.Child, outer); err != nil {
				firstErr = err
				return cur, false, false, nil
			}
			if err := ec.validateInSubqueriesZeroRow(s.Child, emptyTbl, outer); err != nil {
				firstErr = err
				return cur, false, false, nil
			}
			if s.Child != nil {
				child := replaceDeferredInSubqueriesWithNull(replaceDeferredSubqueriesWithNull(s.Child))
				if _, err := compileMemExpr(child, emptyTbl, ec.params); err != nil {
					firstErr = err
					return cur, false, false, nil
				}
			}
			if s.Query != nil {
				tbl, err := ec.evalSelectWithMode(s.Query, outer, true)
				if err != nil {
					firstErr = err
				} else if len(tbl.columns) != 1 {
					firstErr = fmt.Errorf("%w: IN subquery must return exactly 1 column, got %d", ErrSyntax, len(tbl.columns))
				}
			}
			return cur, false, false, nil
		}
		return cur, false, true, nil
	})
	return firstErr
}

func (ec *extendedExecCtx) validateSubqueriesZeroRow(e Expr, outer *outerScope) error {
	if e == nil {
		return nil
	}
	var firstErr error
	_, _, _ = transformExpr(e, func(cur Expr) (Expr, bool, bool, error) {
		if firstErr != nil {
			return cur, false, false, nil
		}
		switch s := cur.(type) {
		case *SubqueryExpr:
			if s.Query != nil {
				tbl, err := ec.evalSelectWithMode(s.Query, outer, true)
				if err != nil {
					firstErr = err
				} else if len(tbl.columns) != 1 {
					firstErr = fmt.Errorf("%w: scalar subquery must return exactly 1 column, got %d", ErrSyntax, len(tbl.columns))
				}
			}
			return cur, false, false, nil
		case *ExistsExpr:
			if s.Query != nil {
				if _, err := ec.evalSelectWithMode(s.Query, outer, true); err != nil {
					firstErr = err
				}
			}
			return cur, false, false, nil
		case *WindowExpr:
			if s.Over != nil && s.Over.Frame != nil {
				if s.Over.Frame.Start.Offset != nil {
					if err := ec.validateSubqueriesZeroRow(s.Over.Frame.Start.Offset, outer); err != nil {
						firstErr = err
						return cur, false, false, nil
					}
				}
				if s.Over.Frame.End.Offset != nil {
					if err := ec.validateSubqueriesZeroRow(s.Over.Frame.End.Offset, outer); err != nil {
						firstErr = err
						return cur, false, false, nil
					}
				}
			}
		}
		return cur, false, true, nil
	})
	return firstErr
}

func (ec *extendedExecCtx) resolveSubqueriesInExpr(e Expr, outer *outerScope, outerTbl *memTable) (Expr, error) {
	if e == nil {
		return nil, nil
	}
	switch n := e.(type) {
	case *SubqueryExpr:
		scopeCTEs := ec.allCTESchemas()
		innerAliases, innerCols, err := ec.resolveInnerScope(n.Query, outer, scopeCTEs)
		if err != nil {
			return nil, err
		}
		if selectRefsOuter(n.Query, outer, innerAliases, innerCols, ec.mgr, scopeCTEs) {
			return ec.decorrelateScalarAggSubquery(n, outer)
		}
		tbl, err := ec.evalSelect(n.Query, nil)
		if err != nil {
			return nil, err
		}
		if len(tbl.columns) != 1 {
			return nil, fmt.Errorf("%w: scalar subquery must return exactly 1 column, got %d", ErrSyntax, len(tbl.columns))
		}
		isUUID := len(tbl.scalarTypes) > 0 && isUUIDDeclaredType(tbl.scalarTypes[0])
		if len(tbl.rows) == 0 {
			lit := &LiteralExpr{Val: query.NullValue(), AsPGArray: tbl.isPGArray(0)}
			if isUUID {
				return &CastExpr{Expr: lit, TargetType: "UUID"}, nil
			}
			return lit, nil
		}
		if len(tbl.rows) > 1 {
			return nil, fmt.Errorf("treedb/sql: scalar subquery returned more than one row (%d rows)", len(tbl.rows))
		}
		lit := &LiteralExpr{
			Val:         tbl.rows[0][0],
			AsPGArray:   tbl.isPGArray(0),
			FromJSONCol: tbl.isDecodedJSON(0) && tbl.rows[0][0].Kind == query.KindString,
		}
		if isUUID {
			return &CastExpr{Expr: lit, TargetType: "UUID"}, nil
		}
		return lit, nil

	case *InSubqueryExpr:
		scopeCTEs := ec.allCTESchemas()
		innerAliases, innerCols, err := ec.resolveInnerScope(n.Query, outer, scopeCTEs)
		if err != nil {
			return nil, err
		}
		if selectRefsOuter(n.Query, outer, innerAliases, innerCols, ec.mgr, scopeCTEs) {
			return nil, fmt.Errorf("%w: correlated IN subqueries are not supported", ErrUnsupportedSQL)
		}
		ch, err := ec.resolveSubqueriesInExpr(n.Child, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		tbl, err := ec.evalSelect(n.Query, nil)
		if err != nil {
			return nil, err
		}
		if len(tbl.columns) != 1 {
			return nil, fmt.Errorf("%w: IN subquery must return exactly 1 column, got %d", ErrSyntax, len(tbl.columns))
		}
		subIsUUID := len(tbl.scalarTypes) > 0 && isUUIDDeclaredType(tbl.scalarTypes[0])
		var outerIsUUID func(*IdentExpr) bool
		if outerTbl != nil {
			outerIsUUID = outerTbl.isUUIDColumn
		}
		lhsIsUUID := isUUIDExpr(outerIsUUID, ch)
		isUUIDIn := subIsUUID || lhsIsUUID
		if isUUIDIn && !lhsIsUUID {
			ch = &CastExpr{Expr: ch, TargetType: "UUID"}
		}
		if !isUUIDIn && len(tbl.rows) > 64 {
			allInt64 := true
			hasNull := false
			intKeys := make([]int64, 0, len(tbl.rows))
			for _, r := range tbl.rows {
				if r[0].IsNullOrMissing() {
					hasNull = true
					continue
				}
				if r[0].Kind != query.KindInt64 {
					allInt64 = false
					break
				}
				intKeys = append(intKeys, r[0].I64)
			}
			if allInt64 && len(intKeys) > 0 {
				if ds, ok := ordinalset.NewInt64DomainSetWithNull(intKeys, hasNull); ok {
					if err := ec.budget.addBytes(int64(ds.MemBytes()) + 64); err != nil {
						ds.Release()
						return nil, err
					}
					return &resolvedInSubqueryExpr{
						Child:       ch,
						Int64Domain: ds,
						HasNull:     hasNull,
						Negated:     n.Negated,
					}, nil
				}
			}
		}
		valSlotBytes := int64(unsafe.Sizeof(query.Value{}))
		if nRows := int64(len(tbl.rows)); nRows > 0 {
			// Reserve copied Values slice + compileCustomMemExpr hash-bucket lookup storage.
			if err := ec.budget.addBytes(nRows*(2*valSlotBytes+32) + 64); err != nil {
				return nil, err
			}
		}
		vals := make([]query.Value, 0, len(tbl.rows))
		hasNull := false
		for _, r := range tbl.rows {
			if r[0].IsNullOrMissing() {
				hasNull = true
			} else {
				v := r[0]
				if isUUIDIn {
					if v.Kind != query.KindString {
						return nil, &SQLStateError{
							Code:    "42883",
							Message: fmt.Sprintf("operator does not exist: uuid = %s", v.Kind),
						}
					}
					norm, ok := query.NormalizeUUID(v.AsString())
					if !ok {
						return nil, &SQLStateError{
							Code:    sqlStateInvalidTextRepr,
							Message: fmt.Sprintf("invalid input syntax for type uuid: %q", v.AsString()),
						}
					}
					v = query.StringValue(norm)
				}
				if extra := estimateValueBytes(v) - valSlotBytes; extra > 0 {
					if err := ec.budget.addBytes(extra); err != nil {
						return nil, err
					}
				}
				vals = append(vals, v)
			}
		}
		return &resolvedInSubqueryExpr{
			Child:   ch,
			Values:  vals,
			HasNull: hasNull,
			Negated: n.Negated,
		}, nil

	case *ExistsExpr:
		return ec.resolveExistsSubqueryWithTbl(n, outer, outerTbl)

	case *BinaryExpr:
		l, err := ec.resolveSubqueriesInExpr(n.Left, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		r, err := ec.resolveSubqueriesInExpr(n.Right, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		if l == n.Left && r == n.Right {
			return n, nil
		}
		return &BinaryExpr{Op: n.Op, Left: l, Right: r}, nil

	case *UnaryExpr:
		ch, err := ec.resolveSubqueriesInExpr(n.Child, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		if ch == n.Child {
			return n, nil
		}
		return &UnaryExpr{Op: n.Op, Child: ch}, nil

	case *BetweenExpr:
		ch, err := ec.resolveSubqueriesInExpr(n.Child, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		lo, err := ec.resolveSubqueriesInExpr(n.Low, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		hi, err := ec.resolveSubqueriesInExpr(n.High, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		return &BetweenExpr{Child: ch, Low: lo, High: hi, Negated: n.Negated}, nil

	case *InExpr:
		ch, err := ec.resolveSubqueriesInExpr(n.Child, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		list := make([]Expr, len(n.List))
		for i, item := range n.List {
			ri, err := ec.resolveSubqueriesInExpr(item, outer, outerTbl)
			if err != nil {
				return nil, err
			}
			list[i] = ri
		}
		return &InExpr{Child: ch, List: list, Negated: n.Negated}, nil

	case *LikeExpr:
		ch, err := ec.resolveSubqueriesInExpr(n.Child, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		pat, err := ec.resolveSubqueriesInExpr(n.Pattern, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		return &LikeExpr{Child: ch, Pattern: pat, CaseInsensitive: n.CaseInsensitive, Negated: n.Negated}, nil

	case *FuncExpr:
		args := make([]Expr, len(n.Args))
		changed := false
		for i, a := range n.Args {
			ra, err := ec.resolveSubqueriesInExpr(a, outer, outerTbl)
			if err != nil {
				return nil, err
			}
			if n.Name == "ARRAY_TO_STRING" {
				ra = retainArrayToStringSubqueryType(a, ra)
			}
			args[i] = ra
			if ra != a {
				changed = true
			}
		}
		if !changed {
			return n, nil
		}
		cp := *n
		cp.Args = args
		return &cp, nil

	case *CastExpr:
		ch, err := ec.resolveSubqueriesInExpr(n.Expr, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		return &CastExpr{Expr: ch, TargetType: n.TargetType}, nil

	case *ArrayExpr:
		elems := make([]Expr, len(n.Elements))
		changed := false
		for i, elem := range n.Elements {
			re, err := ec.resolveSubqueriesInExpr(elem, outer, outerTbl)
			if err != nil {
				return nil, err
			}
			elems[i] = re
			if re != elem {
				changed = true
			}
		}
		if !changed {
			return n, nil
		}
		return &ArrayExpr{Elements: elems}, nil

	case *SubscriptExpr:
		t, err := ec.resolveSubqueriesInExpr(n.Target, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		idx, err := ec.resolveSubqueriesInExpr(n.Index, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		if t == n.Target && idx == n.Index {
			return n, nil
		}
		return &SubscriptExpr{Target: t, Index: idx}, nil

	case *CaseExpr:
		op, err := ec.resolveSubqueriesInExpr(n.Operand, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		el, err := ec.resolveSubqueriesInExpr(n.Else, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		whens := make([]CaseWhen, len(n.Whens))
		for i, w := range n.Whens {
			c, err := ec.resolveSubqueriesInExpr(w.Cond, outer, outerTbl)
			if err != nil {
				return nil, err
			}
			r, err := ec.resolveSubqueriesInExpr(w.Result, outer, outerTbl)
			if err != nil {
				return nil, err
			}
			whens[i] = CaseWhen{Cond: c, Result: r}
		}
		return &CaseExpr{Operand: op, Whens: whens, Else: el}, nil

	case *WindowExpr:
		fnExpr, err := ec.resolveSubqueriesInExpr(n.Func, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		overCopy := *n.Over
		if len(n.Over.PartitionBy) > 0 {
			partBy := make([]Expr, len(n.Over.PartitionBy))
			for i, p := range n.Over.PartitionBy {
				rp, err := ec.resolveSubqueriesInExpr(p, outer, outerTbl)
				if err != nil {
					return nil, err
				}
				partBy[i] = rp
			}
			overCopy.PartitionBy = partBy
		}
		if len(n.Over.OrderBy) > 0 {
			orderBy := make([]OrderByItem, len(n.Over.OrderBy))
			for i, ob := range n.Over.OrderBy {
				ro, err := ec.resolveSubqueriesInExpr(ob.Expr, outer, outerTbl)
				if err != nil {
					return nil, err
				}
				item := ob
				item.Expr = ro
				orderBy[i] = item
			}
			overCopy.OrderBy = orderBy
		}
		if n.Over.Frame != nil {
			fc := *n.Over.Frame
			if fc.Start.Offset != nil {
				rs, err := ec.resolveSubqueriesInExpr(fc.Start.Offset, outer, outerTbl)
				if err != nil {
					return nil, err
				}
				fc.Start.Offset = rs
			}
			if fc.End.Offset != nil {
				re, err := ec.resolveSubqueriesInExpr(fc.End.Offset, outer, outerTbl)
				if err != nil {
					return nil, err
				}
				fc.End.Offset = re
			}
			overCopy.Frame = &fc
		}
		return &WindowExpr{Func: fnExpr.(*FuncExpr), Over: &overCopy}, nil

	case *JSONPathExpr:
		t, err := ec.resolveSubqueriesInExpr(n.Target, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		if t == n.Target {
			return n, nil
		}
		return &JSONPathExpr{Target: t, Path: n.Path, AsText: n.AsText}, nil

	default:
		return e, nil
	}
}

func (ec *extendedExecCtx) resolveExistsSubquery(ex *ExistsExpr, outer *outerScope) (Expr, error) {
	return ec.resolveExistsSubqueryWithModeAndTbl(ex, outer, false, nil, nil)
}

func (ec *extendedExecCtx) resolveExistsSubqueryWithTbl(ex *ExistsExpr, outer *outerScope, outerTbl *memTable) (Expr, error) {
	return ec.resolveExistsSubqueryWithModeAndTbl(ex, outer, false, nil, outerTbl)
}

func (ec *extendedExecCtx) resolveExistsSubqueryWithMode(ex *ExistsExpr, outer *outerScope, allowNativeInRewrite bool, outerUUIDCol func(*IdentExpr) bool) (Expr, error) {
	return ec.resolveExistsSubqueryWithModeAndTbl(ex, outer, allowNativeInRewrite, outerUUIDCol, nil)
}

func (ec *extendedExecCtx) resolveExistsSubqueryWithModeAndTbl(ex *ExistsExpr, outer *outerScope, allowNativeInRewrite bool, outerUUIDCol func(*IdentExpr) bool, outerTbl *memTable) (Expr, error) {
	sub := ex.Query
	scopeCTEs := ec.allCTESchemas()
	if len(sub.With) > 0 {
		copied := make(map[string]*memTable, len(scopeCTEs)+len(sub.With))
		for k, v := range scopeCTEs {
			copied[k] = v
		}
		scopeCTEs = copied
		for _, cte := range sub.With {
			if cte.Query != nil {
				cAliases, cCols := collectInnerScope(cte.Query, ec.mgr, scopeCTEs)
				if selectRefsOuter(cte.Query, outer, cAliases, cCols, ec.mgr, scopeCTEs) {
					return nil, fmt.Errorf("%w: correlated EXISTS does not support outer references in CTEs", ErrUnsupportedSQL)
				}
			}
			advanceLocalCTESchema(scopeCTEs, cte, ec.mgr)
		}
	}
	innerAliases, innerCols, err := ec.resolveInnerScope(sub, outer, scopeCTEs)
	if err != nil {
		return nil, err
	}

	// Non-WHERE clauses referencing outer are unsupported.
	if sub.From.Subquery != nil {
		dAliases, dCols := collectInnerScope(sub.From.Subquery, ec.mgr, scopeCTEs)
		if selectRefsOuter(sub.From.Subquery, outer, dAliases, dCols, ec.mgr, scopeCTEs) {
			return nil, fmt.Errorf("%w: correlated EXISTS does not support outer references in derived FROM", ErrUnsupportedSQL)
		}
	}
	if sub.From.TableFunc != nil {
		for _, arg := range sub.From.TableFunc.Args {
			if exprRefsOuter(arg, outer, nil, nil, ec.mgr, scopeCTEs) {
				return nil, fmt.Errorf("%w: correlated EXISTS does not support outer references in table function arguments", ErrUnsupportedSQL)
			}
		}
	}
	if joinRefsOuter(sub.Join, outer, innerAliases, innerCols, ec.mgr, scopeCTEs) {
		return nil, fmt.Errorf("%w: correlated EXISTS does not support outer references in JOIN ON", ErrUnsupportedSQL)
	}
	for _, ej := range sub.ExtraJoins {
		if joinRefsOuter(ej, outer, innerAliases, innerCols, ec.mgr, scopeCTEs) {
			return nil, fmt.Errorf("%w: correlated EXISTS does not support outer references in JOIN ON", ErrUnsupportedSQL)
		}
	}
	if sub.Unnest != nil && (sub.Unnest.Path != "" || (sub.Unnest.PathIdent != nil && len(sub.Unnest.PathIdent.Parts) > 0)) {
		unnestExpr := unnestPathIdent(sub.Unnest)
		preAliases, preCols, err := ec.resolveInnerScopeWithUnnest(sub, outer, scopeCTEs, false, unnestExpr)
		if err != nil {
			return nil, err
		}
		if exprRefsOuter(unnestExpr, outer, preAliases, preCols, ec.mgr, scopeCTEs) {
			return nil, fmt.Errorf("%w: correlated EXISTS does not support outer references in UNNEST", ErrUnsupportedSQL)
		}
	}
	for _, item := range sub.Select {
		if !item.Star && exprRefsOuter(item.Expr, outer, innerAliases, innerCols, ec.mgr, scopeCTEs) {
			return nil, fmt.Errorf("%w: correlated EXISTS only supports equality predicates in WHERE", ErrUnsupportedSQL)
		}
	}
	allAliases, unambigAliases, hasAgg := collectSelectAliases(sub)
	for _, ge := range sub.GroupBy {
		if groupByExprRefsOuter(ge, outer, innerAliases, innerCols, unambigAliases, ec.mgr, scopeCTEs) {
			return nil, fmt.Errorf("%w: correlated EXISTS does not support outer references in GROUP BY", ErrUnsupportedSQL)
		}
	}
	if exprRefsOuterWithAliases(sub.Having, outer, innerAliases, innerCols, unambigAliases, ec.mgr, scopeCTEs) {
		return nil, fmt.Errorf("%w: correlated EXISTS does not support outer references in HAVING", ErrUnsupportedSQL)
	}
	for _, ob := range sub.OrderBy {
		if orderByExprRefsOuter(ob.Expr, outer, innerAliases, innerCols, allAliases, unambigAliases, hasAgg, ec.mgr, scopeCTEs) {
			return nil, fmt.Errorf("%w: correlated EXISTS does not support outer references in ORDER BY", ErrUnsupportedSQL)
		}
	}
	if sub.setOp != nil {
		for _, br := range sub.setOp.branches {
			bAliases, bCols := collectInnerScope(br.rhs, ec.mgr, scopeCTEs)
			if selectRefsOuter(br.rhs, outer, bAliases, bCols, ec.mgr, scopeCTEs) {
				return nil, fmt.Errorf("%w: correlated EXISTS with UNION is not supported", ErrUnsupportedSQL)
			}
		}
	}

	// Uncorrelated EXISTS: evaluate once.
	if !exprRefsOuter(sub.Where, outer, innerAliases, innerCols, ec.mgr, scopeCTEs) {
		evalSub := *sub
		if evalSub.setOp == nil && evalSub.Limit == nil && evalSub.Offset == nil && len(evalSub.GroupBy) == 0 && evalSub.Having == nil {
			evalSub.Limit = &LiteralExpr{Val: query.Int64Value(1)}
		}
		tbl, err := ec.evalSelect(&evalSub, nil)
		if err != nil {
			return nil, err
		}
		res := len(tbl.rows) > 0
		if ex.Negated {
			res = !res
		}
		return &LiteralExpr{Val: query.BoolValue(res)}, nil
	}

	// Correlated EXISTS: allow equality conjuncts (inner.fk = outer.pk) plus
	// optional non-equality comparison conjuncts (>, >=, <, <=, !=).
	if sub.setOp != nil {
		return nil, fmt.Errorf("%w: correlated EXISTS with UNION is not supported", ErrUnsupportedSQL)
	}
	if len(sub.GroupBy) > 0 || sub.Having != nil || sub.Limit != nil || sub.Offset != nil {
		return nil, fmt.Errorf("%w: correlated EXISTS with GROUP BY/HAVING/LIMIT/OFFSET is not supported", ErrUnsupportedSQL)
	}

	// Validate the correlation predicate shape before any scalar-aggregate shortcut
	// so unsupported correlated shapes (e.g. OR across outer refs, or non-equality
	// without any equality key) are always rejected.
	conjs := splitAndConjuncts(sub.Where)
	var innerOnly []Expr
	var innerCorrExprs []Expr
	var outerCorrExprs []Expr
	var cmpInnerExprs []Expr
	var cmpOps []query.BinaryOp
	var cmpOuterExprs []Expr

	for _, conj := range conjs {
		if !exprRefsOuter(conj, outer, innerAliases, innerCols, ec.mgr, scopeCTEs) {
			innerOnly = append(innerOnly, conj)
			continue
		}
		bin, ok := conj.(*BinaryExpr)
		if !ok || (bin.Op != query.OpEq && !isExistsCmpOp(bin.Op)) {
			return nil, fmt.Errorf("%w: correlated EXISTS only supports equality and comparison predicates", ErrUnsupportedSQL)
		}
		lOuter := exprRefsOuter(bin.Left, outer, innerAliases, innerCols, ec.mgr, scopeCTEs)
		rOuter := exprRefsOuter(bin.Right, outer, innerAliases, innerCols, ec.mgr, scopeCTEs)
		lInner := exprRefsInner(bin.Left, innerAliases, innerCols, outer)
		rInner := exprRefsInner(bin.Right, innerAliases, innerCols, outer)
		if lOuter && !lInner && !rOuter {
			if bin.Op == query.OpEq {
				outerCorrExprs = append(outerCorrExprs, bin.Left)
				innerCorrExprs = append(innerCorrExprs, bin.Right)
			} else {
				cmpOuterExprs = append(cmpOuterExprs, bin.Left)
				cmpInnerExprs = append(cmpInnerExprs, bin.Right)
				cmpOps = append(cmpOps, flipExistsCmpOp(bin.Op))
			}
		} else if rOuter && !rInner && !lOuter {
			if bin.Op == query.OpEq {
				outerCorrExprs = append(outerCorrExprs, bin.Right)
				innerCorrExprs = append(innerCorrExprs, bin.Left)
			} else {
				cmpOuterExprs = append(cmpOuterExprs, bin.Right)
				cmpInnerExprs = append(cmpInnerExprs, bin.Left)
				cmpOps = append(cmpOps, bin.Op)
			}
		} else {
			return nil, fmt.Errorf("%w: correlated EXISTS predicate must compare an inner expression to an outer expression", ErrUnsupportedSQL)
		}
	}
	if len(innerCorrExprs) == 0 {
		return nil, fmt.Errorf("%w: correlated EXISTS requires an equality predicate referencing an outer column", ErrUnsupportedSQL)
	}

	// Scalar aggregate without GROUP BY / HAVING / LIMIT / OFFSET always produces
	// 1 row even when 0 inner rows match the correlation predicate, so EXISTS is
	// unconditionally true (and NOT EXISTS unconditionally false) once the
	// correlation predicate and inner source are validated.
	hasScalarAgg := false
	for _, item := range sub.Select {
		if !item.Star && containsNonWindowAggregate(item.Expr) {
			hasScalarAgg = true
			break
		}
	}
	if !hasScalarAgg {
		for _, ob := range sub.OrderBy {
			if containsNonWindowAggregate(ob.Expr) {
				hasScalarAgg = true
				break
			}
		}
	}
	if hasScalarAgg {
		if len(sub.With) > 0 {
			prevCTEs := make(map[string]*memTable, len(ec.ctes))
			for k, v := range ec.ctes {
				prevCTEs[k] = v
			}
			var prevSpilled map[string]*spilledCTERel
			if len(ec.spilledCTEs) > 0 {
				prevSpilled = make(map[string]*spilledCTERel, len(ec.spilledCTEs))
				for k, v := range ec.spilledCTEs {
					prevSpilled[k] = v
				}
			}
			defer func() {
				ec.ctes = prevCTEs
				ec.spilledCTEs = prevSpilled
			}()
			for _, cte := range sub.With {
				mat, err := ec.evalSelect(cte.Query, nil)
				if err != nil {
					return nil, err
				}
				if len(cte.Columns) > 0 {
					if len(cte.Columns) != len(mat.columns) {
						return nil, fmt.Errorf("%w: CTE %q declares %d columns, query produces %d", ErrSyntax, cte.Name, len(cte.Columns), len(mat.columns))
					}
					renamed := newMemTable(cte.Columns)
					renamed.inheritColumnMetadata(mat)
					renamed.rows = mat.rows
					mat = renamed
				} else {
					mat = normalizeDerivedMemTable(mat, cte.Query)
				}
				ec.ctes[cte.Name] = mat
				delete(ec.spilledCTEs, cte.Name)
			}
		}
		if sub.From.TableFunc != nil {
			if _, err := ec.evalTableFunc(sub.From.TableFunc, sub.From.Alias, sub.From.ColumnAliases, nil); err != nil {
				return nil, err
			}
		} else if sub.From.Subquery != nil {
			if _, err := ec.evalSelect(sub.From.Subquery, nil); err != nil {
				return nil, err
			}
		} else if sub.From.Name != "" {
			if _, err := ec.loadTableSource(sub.From.Name, sub.From.Alias); err != nil {
				return nil, err
			}
		}
		validateJoinSource := func(j *JoinClause) error {
			if j.TableFunc != nil {
				_, err := ec.evalTableFunc(j.TableFunc, j.Alias, j.ColumnAliases, nil)
				return err
			}
			if j.Subquery != nil {
				_, err := ec.evalSelect(j.Subquery, outer)
				return err
			}
			_, err := ec.loadTableSource(j.Table, j.Alias)
			return err
		}
		if sub.Join != nil {
			if err := validateJoinSource(sub.Join); err != nil {
				return nil, err
			}
		}
		for _, ej := range sub.ExtraJoins {
			if err := validateJoinSource(ej); err != nil {
				return nil, err
			}
		}
		return &LiteralExpr{Val: query.BoolValue(!ex.Negated)}, nil
	}

	if len(cmpInnerExprs) > 0 {
		return ec.buildDecorrelatedExistsCmpExpr(sub, innerOnly, innerCorrExprs, outerCorrExprs, cmpInnerExprs, cmpOps, cmpOuterExprs, ex.Negated, outerTbl, outerUUIDCol)
	}
	return ec.buildDecorrelatedExistsExpr(sub, innerOnly, innerCorrExprs, outerCorrExprs, ex.Negated, allowNativeInRewrite, outerUUIDCol)
}

// --- In-memory GROUP BY & Aggregates ---

func containsNonWindowAggregate(e Expr) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *WindowExpr:
		if n.Func != nil {
			for _, a := range n.Func.Args {
				if containsNonWindowAggregate(a) {
					return true
				}
			}
		}
		if n.Over != nil {
			for _, p := range n.Over.PartitionBy {
				if containsNonWindowAggregate(p) {
					return true
				}
			}
			for _, o := range n.Over.OrderBy {
				if containsNonWindowAggregate(o.Expr) {
					return true
				}
			}
			if n.Over.Frame != nil {
				if containsNonWindowAggregate(n.Over.Frame.Start.Offset) ||
					containsNonWindowAggregate(n.Over.Frame.End.Offset) {
					return true
				}
			}
		}
		return false
	case *FuncExpr:
		switch n.Name {
		case "COUNT", "SUM", "AVG", "MIN", "MAX",
			"ARRAY_AGG", "STRING_AGG", "JSONB_AGG", "JSON_AGG",
			"PERCENTILE_CONT", "PERCENTILE_DISC":
			return true
		}
		for _, a := range n.Args {
			if containsNonWindowAggregate(a) {
				return true
			}
		}
	case *BinaryExpr:
		return containsNonWindowAggregate(n.Left) || containsNonWindowAggregate(n.Right)
	case *UnaryExpr:
		return containsNonWindowAggregate(n.Child)
	case *BetweenExpr:
		return containsNonWindowAggregate(n.Child) || containsNonWindowAggregate(n.Low) || containsNonWindowAggregate(n.High)
	case *InExpr:
		if containsNonWindowAggregate(n.Child) {
			return true
		}
		for _, item := range n.List {
			if containsNonWindowAggregate(item) {
				return true
			}
		}
		return false
	case *JSONPathExpr:
		return containsNonWindowAggregate(n.Target)
	case *LikeExpr:
		return containsNonWindowAggregate(n.Child) || containsNonWindowAggregate(n.Pattern)
	case *CastExpr:
		return containsNonWindowAggregate(n.Expr)
	case *ArrayExpr:
		for _, elem := range n.Elements {
			if containsNonWindowAggregate(elem) {
				return true
			}
		}
	case *SubscriptExpr:
		return containsNonWindowAggregate(n.Target) || containsNonWindowAggregate(n.Index)
	case *CaseExpr:
		if containsNonWindowAggregate(n.Operand) || containsNonWindowAggregate(n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if containsNonWindowAggregate(w.Cond) || containsNonWindowAggregate(w.Result) {
				return true
			}
		}
	case *resolvedInSubqueryExpr:
		return containsNonWindowAggregate(n.Child)
	case *resolvedExistsExpr:
		for _, oe := range n.OuterExprs {
			if containsNonWindowAggregate(oe) {
				return true
			}
		}
		for _, oe := range n.CmpOuterExprs {
			if containsNonWindowAggregate(oe) {
				return true
			}
		}
	case *resolvedScalarAggSubqueryExpr:
		for _, oe := range n.OuterExprs {
			if containsNonWindowAggregate(oe) {
				return true
			}
		}
	}
	return false
}

type memAggSpec struct {
	name          string
	fn            *FuncExpr
	argExpr       *compiledMemExpr
	arg2Expr      *compiledMemExpr
	orderExprs    []*compiledMemExpr
	orderItems    []OrderByItem
	distinct      bool
	isExtendedAgg bool
	argIsJSON     bool
}

type memOrderedAggItem struct {
	val   query.Value
	delim query.Value
	keys  []query.Value
}

type memExtAggState struct {
	op            string
	frac          float64
	hasFrac       bool
	fracNull      bool
	seenNull      bool
	distinctPairs map[uint64][][]query.Value
	items         []memOrderedAggItem
}

func exprIsJSONTyped(e Expr) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *CastExpr:
		return n.TargetType == "JSON" || n.TargetType == "JSONB"
	case *JSONPathExpr:
		return !n.AsText
	case *FuncExpr:
		switch n.Name {
		case "JSONB_SET", "JSONB_INSERT", "JSONB_PATH_QUERY", "JSONB_PATH_QUERY_FIRST",
			"JSONB_PATH_QUERY_ARRAY", "JSON_QUERY", "JSONB_AGG", "JSON_AGG",
			"TO_JSON", "TO_JSONB", "JSON_BUILD_OBJECT", "JSONB_BUILD_OBJECT", "PG_CATALOG.JSONB_BUILD_OBJECT",
			"JSON_BUILD_ARRAY", "JSONB_BUILD_ARRAY", "JSON_OBJECT", "JSONB_OBJECT",
			"ROW_TO_JSON", "ARRAY_TO_JSON", "JSONB_STRIP_NULLS", "JSONB_PRETTY":
			return true
		case "COALESCE", "NULLIF":
			for _, a := range n.Args {
				if exprIsJSONTyped(a) {
					return true
				}
			}
		}
	case *CaseExpr:
		for _, w := range n.Whens {
			if exprIsJSONTyped(w.Result) {
				return true
			}
		}
		return exprIsJSONTyped(n.Else)
	}
	return false
}

func decodeJSONAnyToQueryValue(v any) query.Value {
	switch x := v.(type) {
	case nil:
		return query.NullValue()
	case bool:
		return query.BoolValue(x)
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return query.Int64Value(i)
		}
		if f, err := x.Float64(); err == nil {
			return query.Float64Value(f)
		}
		return query.StringValue(x.String())
	case float64:
		return query.Float64Value(x)
	case string:
		return query.StringValue(x)
	case []any:
		elems := make([]query.Value, len(x))
		for i, e := range x {
			elems[i] = decodeJSONAnyToQueryValue(e)
		}
		return query.ArrayValue(elems)
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		elems := make([]query.Value, 0, len(keys)*2)
		for _, k := range keys {
			elems = append(elems, query.StringValue(k), decodeJSONAnyToQueryValue(x[k]))
		}
		return query.ObjectValue(elems)
	default:
		return query.StringValue(fmt.Sprint(x))
	}
}

func decodeJSONStringToQueryValue(raw []byte) (query.Value, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var parsed any
	if err := dec.Decode(&parsed); err != nil {
		return query.Value{}, err
	}
	return decodeJSONAnyToQueryValue(parsed), nil
}

func memAggValueToString(v query.Value) string {
	switch v.Kind {
	case query.KindString, query.KindBytes:
		return v.AsString()
	case query.KindInt64:
		return strconv.FormatInt(v.I64, 10)
	case query.KindUint64:
		return strconv.FormatUint(v.U64, 10)
	case query.KindFloat64:
		return strconv.FormatFloat(v.F64, 'g', -1, 64)
	case query.KindBool:
		if v.Bool {
			return "true"
		}
		return "false"
	default:
		return v.AsString()
	}
}

func finalizeMemExtAgg(st *memExtAggState, orderItems []OrderByItem) (query.Value, error) {
	if st == nil || len(st.items) == 0 {
		return query.NullValue(), nil
	}
	switch st.op {
	case "ARRAY_AGG", "JSONB_AGG", "JSON_AGG":
		if len(orderItems) > 0 {
			sort.SliceStable(st.items, func(i, j int) bool {
				ki, kj := st.items[i].keys, st.items[j].keys
				for k, ob := range orderItems {
					nullsLast := ob.NullsLast
					if !ob.HasNullsOrder {
						nullsLast = !ob.Desc
					}
					if cmp := query.CompareForSort(ki[k], kj[k], query.NullSemanticsSQL, ob.Desc, nullsLast); cmp != 0 {
						return cmp < 0
					}
				}
				return false
			})
		}
		elems := make([]query.Value, len(st.items))
		for i, it := range st.items {
			elems[i] = it.val
		}
		return query.ArrayValue(elems), nil

	case "STRING_AGG":
		if len(orderItems) > 0 {
			sort.SliceStable(st.items, func(i, j int) bool {
				ki, kj := st.items[i].keys, st.items[j].keys
				for k, ob := range orderItems {
					nullsLast := ob.NullsLast
					if !ob.HasNullsOrder {
						nullsLast = !ob.Desc
					}
					if cmp := query.CompareForSort(ki[k], kj[k], query.NullSemanticsSQL, ob.Desc, nullsLast); cmp != 0 {
						return cmp < 0
					}
				}
				return false
			})
		}
		var b strings.Builder
		for i, it := range st.items {
			if i > 0 && !it.delim.IsNullOrMissing() {
				b.WriteString(memAggValueToString(it.delim))
			}
			b.WriteString(memAggValueToString(it.val))
		}
		return query.StringValue(b.String()), nil

	case "PERCENTILE_CONT", "PERCENTILE_DISC":
		if st.fracNull {
			return query.NullValue(), nil
		}
		desc := len(orderItems) > 0 && orderItems[0].Desc
		sort.SliceStable(st.items, func(i, j int) bool {
			return query.CompareForSort(st.items[i].val, st.items[j].val, query.NullSemanticsSQL, desc, !desc) < 0
		})
		n := len(st.items)
		if st.op == "PERCENTILE_DISC" {
			if st.frac == 0 {
				return st.items[0].val, nil
			}
			idx := int(math.Ceil(st.frac*float64(n))) - 1
			if idx < 0 {
				idx = 0
			}
			if idx >= n {
				idx = n - 1
			}
			return st.items[idx].val, nil
		}
		// PERCENTILE_CONT linear interpolation.
		nums := make([]float64, n)
		for i, it := range st.items {
			f, ok := it.val.AsFloat64()
			if !ok {
				return query.Value{}, fmt.Errorf("percentile_cont requires numeric ORDER BY values, got %s", it.val.Kind)
			}
			nums[i] = f
		}
		rn := st.frac * float64(n-1)
		frn := int(math.Floor(rn))
		crn := int(math.Ceil(rn))
		if frn == crn {
			return query.Float64Value(nums[frn]), nil
		}
		return query.Float64Value(nums[frn] + (rn-float64(frn))*(nums[crn]-nums[frn])), nil
	default:
		return query.NullValue(), nil
	}
}

func (ec *extendedExecCtx) execMemGroupBy(
	src *memTable,
	selItems []SelectItem,
	groupBy []Expr,
	groupByPositional []bool,
	having Expr,
	orderBy []OrderByItem,
	orderByPositional []bool,
) (*memTable, []SelectItem, []OrderByItem, error) {
	// Collect SELECT aliases for GROUP BY alias resolution (with input-column precedence).
	selectAliases := make(map[string]Expr, len(selItems))
	selectAliasAgg := make(map[string]bool)
	selectAliasWin := make(map[string]bool)
	ambiguousAlias := make(map[string]bool)
	for _, item := range selItems {
		if item.Star || item.Alias == "" {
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

	// Resolve GROUP BY positional references and aliases before rewriting consumers of the keys.
	type groupKey struct {
		name                 string
		expr                 Expr
		compiled             *compiledMemExpr
		arrayToStringOperand bool
		rawBSONSlot          int // >= 0 when group key is a BSON whole-document ref
	}
	grpKeys := make([]groupKey, len(groupBy))
	grpCanon := make(map[string]string, len(groupBy))
	grpSlotToName := make(map[int]string, len(groupBy))
	// Keep quote information until the group key has been bound. AMOUNT
	// and "AMOUNT" can be different slots, including inside expressions.
	normGroupIdent := func(id *IdentExpr) string {
		if slot, subParts, ok := src.resolveIdentParts(id); ok {
			if len(subParts) == 0 {
				return fmt.Sprintf("#slot:%d", slot)
			}
			return fmt.Sprintf("#slot:%d:%s", slot, encodeCanonicalIdentSegments(subParts))
		}
		return encodeCanonicalIdentSegments(id.Parts)
	}
	for i, ge := range groupBy {
		origExpr := ge
		if i < len(groupByPositional) && groupByPositional[i] {
			if lit, ok := ge.(*LiteralExpr); ok && lit.Val.Kind == query.KindInt64 {
				if lit.Val.I64 < 1 || lit.Val.I64 > int64(len(selItems)) {
					return nil, nil, nil, fmt.Errorf("%w: GROUP BY position %d is not in select list (1..%d)", ErrSyntax, lit.Val.I64, len(selItems))
				}
				selItem := selItems[int(lit.Val.I64)-1]
				if selItem.Star || containsAggregate(selItem.Expr) || exprContainsWindow(selItem.Expr) {
					return nil, nil, nil, fmt.Errorf("%w: GROUP BY position %d cannot reference *, an aggregate, or a window expression", ErrUnsupportedSQL, lit.Val.I64)
				}
				ge = selItem.Expr
			}
		} else if id, ok := ge.(*IdentExpr); ok && len(id.Parts) == 1 {
			if _, _, found := src.resolveIdent(id); !found {
				if aliasExpr, found := selectAliases[id.Parts[0]]; found && !ambiguousAlias[id.Parts[0]] {
					if selectAliasAgg[id.Parts[0]] || selectAliasWin[id.Parts[0]] {
						return nil, nil, nil, fmt.Errorf("%w: GROUP BY alias %q cannot reference an aggregate or window expression", ErrUnsupportedSQL, id.Parts[0])
					}
					ge = aliasExpr
				}
			}
		}
		kName := fmt.Sprintf("__grp_%d", i)
		rawBSONSlot := -1
		if id, ok := ge.(*IdentExpr); ok {
			slot, subParts, resolved := src.resolveIdentParts(id)
			if len(id.Parts) == 1 {
				base := id.Parts[0]
				if isRoot, isDoc := src.resolveMemJSONTarget(base); isRoot || isDoc {
					isSyntheticKey := (!resolved && isRoot) || (resolved && len(subParts) == 0 && slot < len(src.syntheticDocCols) && src.syntheticDocCols[slot])
					if isSyntheticKey {
						prefix := ""
						if isRoot {
							prefix = base
						}
						if bs, ok := src.resolveSyntheticBSONDocSlot(prefix); ok {
							rawBSONSlot = bs
						}
					}
				}
			} else if len(id.Parts) >= 2 && id.Parts[len(id.Parts)-1] == "_doc" {
				if docSlot, hasDoc := src.resolveQualifiedSyntheticDocSlot(id); hasDoc && resolved && len(subParts) == 0 && slot == docSlot {
					if bs, ok := src.resolveQualifiedSyntheticBSONDocSlot(id); ok {
						rawBSONSlot = bs
					}
				}
			}
		}
		grpKeys[i] = groupKey{name: kName, expr: ge, rawBSONSlot: rawBSONSlot}
		grpCanon[exprCanonicalKeyWith(ge, normGroupIdent)] = kName
		if id, ok := ge.(*IdentExpr); ok {
			slot, subParts, resolved := src.resolveIdentParts(id)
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

	// Collect all non-window aggregate calls and rewrite expressions to reference __agg_N / __grp_N.
	var aggs []memAggSpec
	aggCanon := make(map[string]string)
	rewrittenSelectAliases := make(map[string]Expr, len(selItems))

	var rewriteAggExpr func(e Expr, resolveAliases bool) (Expr, error)
	rewriteAggExpr = func(e Expr, resolveAliases bool) (Expr, error) {
		if e == nil {
			return nil, nil
		}
		if kName, ok := grpCanon[exprCanonicalKeyWith(e, normGroupIdent)]; ok {
			return &IdentExpr{Parts: []string{kName}}, nil
		}
		if id, ok := e.(*IdentExpr); ok {
			slot, subParts, resolved := src.resolveIdentParts(id)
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
			if len(id.Parts) > 1 {
				for k := len(id.Parts) - 1; k >= 1; k-- {
					prefix := &IdentExpr{Parts: id.Parts[:k], quotedParts: id.quotedParts[:min(k, len(id.quotedParts))]}
					if kName, found := grpCanon[exprCanonicalKeyWith(prefix, normGroupIdent)]; found {
						return &IdentExpr{Parts: append([]string{kName}, id.Parts[k:]...)}, nil
					}
				}
			}
			if resolveAliases {
				if len(id.Parts) == 1 {
					if aliased, found := rewrittenSelectAliases[id.Parts[0]]; found {
						return aliased, nil
					}
				} else if len(id.Parts) > 1 {
					if aliased, found := rewrittenSelectAliases[id.Parts[0]]; found {
						if rid, ok := aliased.(*IdentExpr); ok {
							parts := make([]string, 0, len(rid.Parts)+len(id.Parts)-1)
							parts = append(parts, rid.Parts...)
							parts = append(parts, id.Parts[1:]...)
							return &IdentExpr{Parts: parts}, nil
						}
						path := append([]string(nil), id.Parts[1:]...)
						return &JSONPathExpr{Target: aliased, Path: path}, nil
					}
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
				if !n.Star {
					if len(n.Args) != 1 {
						return nil, fmt.Errorf("%w: %s requires 1 argument", ErrSyntax, n.Name)
					}
					var err error
					argCE, err = compileMemExpr(n.Args[0], src, ec.params)
					if err != nil {
						return nil, err
					}
					if (n.Name == "MIN" || n.Name == "MAX") && exprHasMixedJSON(n.Args[0], src.isDecodedJSONIdent) {
						argCE = compileMixedJSONNormalizedExpr(n.Args[0], src, ec.params)
					}
				}
				aName := fmt.Sprintf("__agg_%d", len(aggs))
				aggs = append(aggs, memAggSpec{
					name:     aName,
					fn:       n,
					argExpr:  argCE,
					distinct: n.Distinct,
				})
				aggCanon[ck] = aName
				return &IdentExpr{Parts: []string{aName}}, nil
			case "ARRAY_AGG", "STRING_AGG", "JSONB_AGG", "JSON_AGG", "PERCENTILE_CONT", "PERCENTILE_DISC":
				ck := exprCanonicalKey(n)
				if existing, ok := aggCanon[ck]; ok {
					return &IdentExpr{Parts: []string{existing}}, nil
				}
				spec := memAggSpec{
					fn:            n,
					distinct:      n.Distinct,
					isExtendedAgg: true,
				}
				switch n.Name {
				case "ARRAY_AGG", "JSONB_AGG", "JSON_AGG":
					if len(n.Args) != 1 {
						return nil, fmt.Errorf("%w: %s requires 1 argument", ErrSyntax, n.Name)
					}
					var err error
					spec.argExpr, err = compileMemExpr(n.Args[0], src, ec.params)
					if err != nil {
						return nil, err
					}
					spec.orderItems = n.OrderBy
					if n.Name == "JSONB_AGG" || n.Name == "JSON_AGG" {
						spec.argIsJSON = exprIsJSONTyped(n.Args[0])
					}
				case "STRING_AGG":
					if len(n.Args) != 2 {
						return nil, fmt.Errorf("%w: STRING_AGG requires 2 arguments", ErrSyntax)
					}
					var err error
					spec.argExpr, err = compileMemExpr(n.Args[0], src, ec.params)
					if err != nil {
						return nil, err
					}
					spec.arg2Expr, err = compileMemExpr(n.Args[1], src, ec.params)
					if err != nil {
						return nil, err
					}
					spec.orderItems = n.OrderBy
				case "PERCENTILE_CONT", "PERCENTILE_DISC":
					if len(n.Args) != 1 {
						return nil, fmt.Errorf("%w: %s requires 1 fraction argument", ErrSyntax, n.Name)
					}
					if len(n.WithinGroup) != 1 {
						return nil, fmt.Errorf("%w: %s requires WITHIN GROUP (ORDER BY expr)", ErrSyntax, n.Name)
					}
					var err error
					spec.argExpr, err = compileMemExpr(n.Args[0], src, ec.params)
					if err != nil {
						return nil, err
					}
					spec.orderItems = n.WithinGroup
				}
				if len(spec.orderItems) > 0 {
					spec.orderExprs = make([]*compiledMemExpr, len(spec.orderItems))
					for k, ob := range spec.orderItems {
						oe, err := compileMemExpr(ob.Expr, src, ec.params)
						if err != nil {
							return nil, err
						}
						spec.orderExprs[k] = oe
					}
				}
				aName := fmt.Sprintf("__agg_%d", len(aggs))
				spec.name = aName
				aggs = append(aggs, spec)
				aggCanon[ck] = aName
				return &IdentExpr{Parts: []string{aName}}, nil
			default:
				if n.Name == "ARRAY_TO_STRING" && len(n.Args) > 0 {
					// Validate against the source before group-key references replace expressions.
					if err := validateArrayToStringArgTypes(n.Args, src.lookupArrayToStringColumnType); err != nil {
						return nil, err
					}
					key := grpCanon[exprCanonicalKeyWith(n.Args[0], normGroupIdent)]
					if i := slices.IndexFunc(grpKeys, func(k groupKey) bool { return k.name == key }); i >= 0 {
						grpKeys[i].arrayToStringOperand = true
					}
				}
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

		case *JSONPathExpr:
			t, err := rewriteAggExpr(n.Target, resolveAliases)
			if err != nil {
				return nil, err
			}
			return &JSONPathExpr{Target: t, Path: n.Path, AsText: n.AsText}, nil

		case *CastExpr:
			ch, err := rewriteAggExpr(n.Expr, resolveAliases)
			if err != nil {
				return nil, err
			}
			return &CastExpr{Expr: ch, TargetType: n.TargetType}, nil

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

		case *resolvedExistsExpr:
			outerExprs := make([]Expr, len(n.OuterExprs))
			for i, oe := range n.OuterExprs {
				re, err := rewriteAggExpr(oe, resolveAliases)
				if err != nil {
					return nil, err
				}
				outerExprs[i] = re
			}
			cp := *n
			cp.OuterExprs = outerExprs
			if len(n.CmpOuterExprs) > 0 {
				cmpOut := make([]Expr, len(n.CmpOuterExprs))
				for i, oe := range n.CmpOuterExprs {
					re, err := rewriteAggExpr(oe, resolveAliases)
					if err != nil {
						return nil, err
					}
					cmpOut[i] = re
				}
				cp.CmpOuterExprs = cmpOut
			}
			return &cp, nil

		case *resolvedScalarAggSubqueryExpr:
			outerExprs := make([]Expr, len(n.OuterExprs))
			for i, oe := range n.OuterExprs {
				re, err := rewriteAggExpr(oe, resolveAliases)
				if err != nil {
					return nil, err
				}
				outerExprs[i] = re
			}
			cp := *n
			cp.OuterExprs = outerExprs
			return &cp, nil

		case *resolvedInSubqueryExpr:
			ch, err := rewriteAggExpr(n.Child, resolveAliases)
			if err != nil {
				return nil, err
			}
			return &resolvedInSubqueryExpr{
				Child:       ch,
				Values:      n.Values,
				Int64Domain: n.Int64Domain,
				HasNull:     n.HasNull,
				Negated:     n.Negated,
			}, nil

		default:
			return e, nil
		}
	}

	newSel := make([]SelectItem, len(selItems))
	for i, item := range selItems {
		newSel[i] = item
		if !item.Star && item.Expr != nil {
			re, err := rewriteAggExpr(item.Expr, false)
			if err != nil {
				return nil, nil, nil, err
			}
			newSel[i].Expr = re
			if item.Alias != "" && !ambiguousAlias[item.Alias] {
				rewrittenSelectAliases[item.Alias] = re
			}
		}
	}
	var newHaving Expr
	if having != nil {
		var err error
		newHaving, err = rewriteAggExpr(having, true)
		if err != nil {
			return nil, nil, nil, err
		}
	}
	newOrd := make([]OrderByItem, len(orderBy))
	for i, ob := range orderBy {
		newOrd[i] = ob
		if i < len(orderByPositional) && orderByPositional[i] {
			continue
		}
		if id, ok := ob.Expr.(*IdentExpr); ok && len(id.Parts) == 1 {
			if aliased, found := rewrittenSelectAliases[id.Parts[0]]; found {
				newOrd[i].Expr = aliased
				continue
			}
		}
		re, err := rewriteAggExpr(ob.Expr, true)
		if err != nil {
			return nil, nil, nil, err
		}
		newOrd[i].Expr = re
	}

	// Compile each key once with its consumers known, so any custom nodes are
	// lifted normally and array casts run before hashing the group key.
	for i := range grpKeys {
		key := &grpKeys[i]
		expr := key.expr
		if key.arrayToStringOperand {
			var err error
			expr, err = prepareArrayToStringOperand(expr, src.lookupArrayToStringColumnType)
			if err != nil {
				return nil, nil, nil, err
			}
		}
		var err error
		key.compiled, err = compileMemExpr(expr, src, ec.params)
		if err != nil {
			return nil, nil, nil, err
		}
		if !key.compiled.slotOnly && exprHasMixedJSON(expr, src.isDecodedJSONIdent) {
			key.compiled = compileMixedJSONNormalizedExpr(expr, src, ec.params)
		}
	}

	// Build groups.
	type groupState struct {
		keys         []query.Value
		rawBSON      []query.Value
		accs         []windowAggAcc
		extAccs      []*memExtAggState
		distinctSets []map[uint64][]query.Value
	}
	var rawBSONKeyIdxs []int
	for i, gk := range grpKeys {
		if gk.rawBSONSlot >= 0 {
			rawBSONKeyIdxs = append(rawBSONKeyIdxs, i)
		}
	}
	distinctAggCount := 0
	extAggCount := 0
	for _, a := range aggs {
		if a.distinct {
			distinctAggCount++
		}
		if a.isExtendedAgg {
			extAggCount++
		}
	}
	perGroupBaseBytes := int64(unsafe.Sizeof(groupState{})) +
		int64(len(aggs))*int64(unsafe.Sizeof(windowAggAcc{})) +
		int64(distinctAggCount)*64 + int64(extAggCount)*64 + 32
	if distinctAggCount > 0 {
		perGroupBaseBytes += int64(len(aggs)) * 8
	}
	newGroupState := func(keys []query.Value) (*groupState, error) {
		charge := perGroupBaseBytes + int64(len(keys))*int64(unsafe.Sizeof(query.Value{}))
		if err := ec.budget.addBytes(charge); err != nil {
			return nil, err
		}
		accs := make([]windowAggAcc, len(aggs))
		var extAccs []*memExtAggState
		var dSets []map[uint64][]query.Value
		for i, a := range aggs {
			if a.isExtendedAgg {
				if extAccs == nil {
					extAccs = make([]*memExtAggState, len(aggs))
				}
				extAccs[i] = &memExtAggState{op: a.fn.Name}
			} else {
				accs[i] = windowAggAcc{op: a.fn.Name, star: a.fn.Star}
			}
			if a.distinct {
				if dSets == nil {
					dSets = make([]map[uint64][]query.Value, len(aggs))
				}
				dSets[i] = make(map[uint64][]query.Value)
			}
		}
		return &groupState{keys: keys, accs: accs, extAccs: extAccs, distinctSets: dSets}, nil
	}

	buckets := make(map[uint64][]*groupState)
	var groups []*groupState
	keyBuf := make([]query.Value, len(grpKeys))

	for _, row := range src.rows {
		for i, key := range grpKeys {
			v, err := key.compiled.eval(row)
			if err != nil {
				return nil, nil, nil, err
			}
			keyBuf[i] = v
		}
		var gs *groupState
		if len(grpKeys) == 0 {
			if len(groups) == 0 {
				var err error
				gs, err = newGroupState(nil)
				if err != nil {
					return nil, nil, nil, err
				}
				groups = append(groups, gs)
			} else {
				gs = groups[0]
			}
		} else {
			h := query.HashValueTuple(keyBuf)
			for _, cand := range buckets[h] {
				if valueTuplesEqual(cand.keys, keyBuf) {
					gs = cand
					break
				}
			}
			if gs == nil {
				kCopy := make([]query.Value, len(keyBuf))
				copy(kCopy, keyBuf)
				var err error
				gs, err = newGroupState(kCopy)
				if err != nil {
					return nil, nil, nil, err
				}
				if len(rawBSONKeyIdxs) > 0 {
					gs.rawBSON = make([]query.Value, len(rawBSONKeyIdxs))
					for ri, ki := range rawBSONKeyIdxs {
						slot := grpKeys[ki].rawBSONSlot
						if slot >= 0 && slot < len(row) {
							gs.rawBSON[ri] = row[slot]
						}
					}
				}
				groups = append(groups, gs)
				buckets[h] = append(buckets[h], gs)
			}
		}

		for i, a := range aggs {
			if a.isExtendedAgg {
				st := gs.extAccs[i]
				if a.fn.Name == "PERCENTILE_CONT" || a.fn.Name == "PERCENTILE_DISC" {
					if !st.hasFrac {
						fv, err := a.argExpr.eval(row)
						if err != nil {
							return nil, nil, nil, err
						}
						st.hasFrac = true
						if fv.IsNullOrMissing() {
							st.fracNull = true
						} else {
							f, ok := fv.AsFloat64()
							if !ok || math.IsNaN(f) || f < 0 || f > 1 {
								return nil, nil, nil, fmt.Errorf("percentile value must be between 0 and 1")
							}
							st.frac = f
						}
					}
					ov, err := a.orderExprs[0].eval(row)
					if err != nil {
						return nil, nil, nil, err
					}
					if ov.IsNullOrMissing() {
						continue
					}
					if err := ec.budget.addBytes(estimateValueBytes(ov) + 24); err != nil {
						return nil, nil, nil, err
					}
					st.items = append(st.items, memOrderedAggItem{val: ov})
					continue
				}
				v, err := a.argExpr.eval(row)
				if err != nil {
					return nil, nil, nil, err
				}
				if a.argIsJSON && (v.Kind == query.KindString || v.Kind == query.KindBytes) {
					decoded, err := decodeJSONStringToQueryValue(v.Bytes)
					if err != nil {
						return nil, nil, nil, fmt.Errorf("invalid input syntax for type json: %w", err)
					}
					v = decoded
				}
				if a.fn.Name == "STRING_AGG" && v.IsNullOrMissing() {
					continue
				}
				var delim query.Value
				if a.arg2Expr != nil {
					delim, err = a.arg2Expr.eval(row)
					if err != nil {
						return nil, nil, nil, err
					}
				}
				if a.distinct {
					if a.fn.Name == "STRING_AGG" {
						pair := []query.Value{v, delim}
						h := query.HashValueTuple(pair)
						if st.distinctPairs == nil {
							st.distinctPairs = make(map[uint64][][]query.Value)
						}
						dup := false
						for _, prev := range st.distinctPairs[h] {
							if valueTuplesEqual(prev, pair) {
								dup = true
								break
							}
						}
						if dup {
							continue
						}
						inc := estimateValueBytes(v) + estimateValueBytes(delim) + 32
						if err := ec.budget.addBytes(inc); err != nil {
							return nil, nil, nil, err
						}
						st.distinctPairs[h] = append(st.distinctPairs[h], pair)
					} else if v.IsNullOrMissing() {
						if st.seenNull {
							continue
						}
						st.seenNull = true
					} else {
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
						inc := estimateValueBytes(v)
						if len(gs.distinctSets[i][h]) == 0 {
							inc += 32
						}
						if err := ec.budget.addBytes(inc); err != nil {
							return nil, nil, nil, err
						}
						gs.distinctSets[i][h] = append(gs.distinctSets[i][h], v)
					}
				}
				var keys []query.Value
				var keyBytes int64
				if len(a.orderExprs) > 0 {
					keys = make([]query.Value, len(a.orderExprs))
					for k, oe := range a.orderExprs {
						kv, err := oe.eval(row)
						if err != nil {
							return nil, nil, nil, err
						}
						keys[k] = kv
						keyBytes += estimateValueBytes(kv)
					}
				}
				if err := ec.budget.addBytes(estimateValueBytes(v) + estimateValueBytes(delim) + keyBytes + 32); err != nil {
					return nil, nil, nil, err
				}
				st.items = append(st.items, memOrderedAggItem{val: v, delim: delim, keys: keys})
				continue
			}
			if a.fn.Star {
				gs.accs[i].add(query.Int64Value(1))
				continue
			}
			v, err := a.argExpr.eval(row)
			if err != nil {
				return nil, nil, nil, err
			}
			if a.distinct {
				if v.IsNullOrMissing() {
					continue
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
				inc := estimateValueBytes(v)
				if len(gs.distinctSets[i][h]) == 0 {
					inc += 32
				}
				if err := ec.budget.addBytes(inc); err != nil {
					return nil, nil, nil, err
				}
				gs.distinctSets[i][h] = append(gs.distinctSets[i][h], v)
			}
			gs.accs[i].add(v)
		}
	}

	// Scalar aggregate without GROUP BY on empty input produces 1 row.
	if len(groups) == 0 && len(grpKeys) == 0 {
		gs, err := newGroupState(nil)
		if err != nil {
			return nil, nil, nil, err
		}
		groups = append(groups, gs)
	}

	// Build grouped memTable.
	outCols := make([]string, 0, len(grpKeys)+len(aggs)+len(rawBSONKeyIdxs))
	for _, key := range grpKeys {
		outCols = append(outCols, key.name)
	}
	for _, a := range aggs {
		outCols = append(outCols, a.name)
	}
	rawBSONOutBase := len(outCols)
	for range rawBSONKeyIdxs {
		outCols = append(outCols, memTableRawBSONDocCol)
	}
	grpTbl := newMemTable(outCols)
	if len(rawBSONKeyIdxs) > 0 {
		grpTbl.hidden = make([]bool, len(outCols))
		grpTbl.syntheticBSONDocSlots = make(map[string]int, len(rawBSONKeyIdxs))
		for ri, ki := range rawBSONKeyIdxs {
			slot := rawBSONOutBase + ri
			grpTbl.hidden[slot] = true
			grpTbl.syntheticBSONDocSlots[grpKeys[ki].name] = slot
		}
		delete(grpTbl.colIndex, memTableRawBSONDocCol)
	}
	for i, key := range grpKeys {
		if key.compiled != nil && key.compiled.slotOnly {
			slot := key.compiled.slotIdx
			if slot < len(src.scalarTypes) {
				setMemScalarType(&grpTbl.scalarTypes, i, src.scalarTypes[slot])
			}
			if src.isPopulateCol(slot) {
				markAsPGArrayCol(&grpTbl.populateCols, i)
			}
			if src.isJSONB(slot) {
				markAsPGArrayCol(&grpTbl.asJSONBCols, i)
			}
			if src.isDecodedJSON(slot) {
				markAsPGArrayCol(&grpTbl.decodedJSONCols, i)
			}
			if src.isDocBackedCol(slot) {
				markAsPGArrayCol(&grpTbl.docBackedCols, i)
			}
		} else {
			setMemScalarType(&grpTbl.scalarTypes, i, sqlTypeToMemScalarString(InferExprType(key.expr, src.exprTypeScope())))
			if exprHasMixedJSON(key.expr, src.isDecodedJSONIdent) {
				markAsPGArrayCol(&grpTbl.asJSONBCols, i)
			} else if exprIsJSON(key.expr, src.isDecodedJSONIdent) {
				markAsPGArrayCol(&grpTbl.decodedJSONCols, i)
			}
		}
		if (key.compiled != nil && key.compiled.slotOnly && src.isPGArray(key.compiled.slotIdx)) ||
			exprProducesPGArray(key.expr, func(id *IdentExpr) bool {
				slot, subPath, ok := src.resolveIdent(id)
				return ok && subPath == "" && src.isPGArray(slot)
			}) {
			markAsPGArrayCol(&grpTbl.asPGArrayCols, i)
		}
	}
	srcScope := src.exprTypeScope()
	for i, a := range aggs {
		if a.fn == nil {
			continue
		}
		t := InferExprType(a.fn, srcScope)
		if !t.IsJSONScalar() && !t.IsJSONArray() && t.Kind == SQLTypeUnknown && len(a.fn.Args) == 1 {
			if strings.EqualFold(a.fn.Name, "ARRAY_AGG") {
				if shape := classifyJSONBBuildValShape(a.fn.Args[0], srcScope, src.lookupColumnType); shape.typ.IsJSONScalar() || shape.typ.IsJSONArray() {
					dims := 1
					if shape.typ.IsJSONArray() {
						dims = shape.typ.ArrayDims
						if dims <= 0 {
							dims = 1
						}
						dims++
					}
					t = SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeJSONB, ArrayDims: dims}
				}
			} else if strings.EqualFold(a.fn.Name, "MIN") || strings.EqualFold(a.fn.Name, "MAX") {
				if shape := classifyJSONBBuildValShape(a.fn.Args[0], srcScope, src.lookupColumnType); shape.typ.IsJSONScalar() || shape.typ.IsJSONArray() {
					t = shape.typ
				}
			}
		}
		setMemScalarType(&grpTbl.scalarTypes, len(grpKeys)+i, sqlTypeToMemScalarString(t))
		if t.IsJSONScalar() {
			markAsPGArrayCol(&grpTbl.asJSONBCols, len(grpKeys)+i)
		}
		if (strings.EqualFold(a.fn.Name, "MIN") || strings.EqualFold(a.fn.Name, "MAX")) && len(a.fn.Args) == 1 {
			if exprHasMixedJSON(a.fn.Args[0], src.isDecodedJSONIdent) {
				markAsPGArrayCol(&grpTbl.asJSONBCols, len(grpKeys)+i)
			} else if exprIsJSON(a.fn.Args[0], src.isDecodedJSONIdent) {
				markAsPGArrayCol(&grpTbl.decodedJSONCols, len(grpKeys)+i)
			}
		}
		if exprProducesPGArray(a.fn, func(id *IdentExpr) bool {
			if slot, subPath, ok := src.resolveIdent(id); ok && subPath == "" {
				return src.isPGArray(slot)
			}
			return false
		}) {
			markAsPGArrayCol(&grpTbl.asPGArrayCols, len(grpKeys)+i)
		}
	}
	grpTbl.databaseName = src.databaseName
	grpTbl.catalogCtx = src.catalogCtx
	grpTbl.sessionLookup = src.sessionLookup
	grpTbl.rows = make([][]query.Value, 0, len(groups))
	for _, gs := range groups {
		row := make([]query.Value, len(outCols))
		copy(row, gs.keys)
		for i, a := range aggs {
			if a.isExtendedAgg {
				val, err := finalizeMemExtAgg(gs.extAccs[i], a.orderItems)
				if err != nil {
					return nil, nil, nil, err
				}
				row[len(grpKeys)+i] = val
			} else {
				row[len(grpKeys)+i] = gs.accs[i].result()
			}
		}
		for ri := range rawBSONKeyIdxs {
			if ri < len(gs.rawBSON) {
				row[rawBSONOutBase+ri] = gs.rawBSON[ri]
			}
		}
		if err := ec.budget.addValues(row); err != nil {
			return nil, nil, nil, err
		}
		grpTbl.rows = append(grpTbl.rows, row)
	}

	// Apply HAVING filter.
	if newHaving != nil {
		hCE, err := compileMemExpr(newHaving, grpTbl, ec.params)
		if err != nil {
			return nil, nil, nil, err
		}
		filtered := make([][]query.Value, 0, len(grpTbl.rows))
		for _, row := range grpTbl.rows {
			ok, err := hCE.evalBool(row)
			if err != nil {
				return nil, nil, nil, err
			}
			if ok {
				filtered = append(filtered, row)
			}
		}
		grpTbl.rows = filtered
	}

	return grpTbl, newSel, newOrd, nil
}

// --- Expression Evaluator over memTable rows ---

type compiledMemExpr struct {
	slotOnly bool
	slotIdx  int
	qExpr    *query.CompiledExpr
	custom   func(row []query.Value) (query.Value, error)
}

func (c *compiledMemExpr) eval(row []query.Value) (query.Value, error) {
	if c.slotOnly {
		if c.slotIdx < 0 || c.slotIdx >= len(row) {
			return query.NullValue(), nil
		}
		return row[c.slotIdx], nil
	}
	if c.custom != nil {
		return c.custom(row)
	}
	return c.qExpr.Eval(row, query.RowMeta{}, nil, query.NullSemanticsSQL)
}

// sqlValueTriBool converts a query.Value to SQL three-valued truthiness
// (-1 = UNKNOWN/NULL, 0 = FALSE, 1 = TRUE), mirroring query.CompiledExpr.EvalBool.
func sqlValueTriBool(v query.Value) int8 {
	switch v.Kind {
	case query.KindMissing, query.KindNull:
		return -1
	case query.KindBool:
		if v.Bool {
			return 1
		}
		return 0
	case query.KindInt64:
		if v.I64 != 0 {
			return 1
		}
		return 0
	case query.KindUint64:
		if v.U64 != 0 {
			return 1
		}
		return 0
	case query.KindFloat64:
		if v.F64 != 0 && !math.IsNaN(v.F64) {
			return 1
		}
		return 0
	default:
		return 0
	}
}

func (c *compiledMemExpr) evalBool(row []query.Value) (bool, error) {
	v, err := c.eval(row)
	if err != nil {
		return false, err
	}
	return sqlValueTriBool(v) == 1, nil
}

func exprHasCustomNode(e Expr) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *resolvedInSubqueryExpr, *resolvedExistsExpr, *resolvedScalarAggSubqueryExpr:
		return true
	case *BinaryExpr:
		return exprHasCustomNode(n.Left) || exprHasCustomNode(n.Right)
	case *UnaryExpr:
		return exprHasCustomNode(n.Child)
	case *CaseExpr:
		if exprHasCustomNode(n.Operand) || exprHasCustomNode(n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if exprHasCustomNode(w.Cond) || exprHasCustomNode(w.Result) {
				return true
			}
		}
		return false
	case *FuncExpr:
		for _, a := range n.Args {
			if exprHasCustomNode(a) {
				return true
			}
		}
		return false
	case *CastExpr:
		return exprHasCustomNode(n.Expr)
	case *arrayToStringCastExpr:
		return exprHasCustomNode(n.Expr)
	case *ArrayExpr:
		for _, elem := range n.Elements {
			if exprHasCustomNode(elem) {
				return true
			}
		}
		return false
	case *SubscriptExpr:
		return exprHasCustomNode(n.Target) || exprHasCustomNode(n.Index)
	case *BetweenExpr:
		return exprHasCustomNode(n.Child) || exprHasCustomNode(n.Low) || exprHasCustomNode(n.High)
	case *InExpr:
		if exprHasCustomNode(n.Child) {
			return true
		}
		for _, item := range n.List {
			if exprHasCustomNode(item) {
				return true
			}
		}
		return false
	case *LikeExpr:
		return exprHasCustomNode(n.Child) || exprHasCustomNode(n.Pattern)
	case *JSONPathExpr:
		return exprHasCustomNode(n.Target)
	default:
		return false
	}
}

func lagLeadHasMixedJSON(args []Expr, identIsJSON func(*IdentExpr) bool) bool {
	if len(args) >= 1 && exprHasMixedJSON(args[0], identIsJSON) {
		return true
	}
	if len(args) >= 3 {
		if exprHasMixedJSON(args[2], identIsJSON) {
			return true
		}
		a0Lit, a0IsLit := args[0].(*LiteralExpr)
		a2Lit, a2IsLit := args[2].(*LiteralExpr)
		a0Null := a0IsLit && a0Lit.Val.Kind == query.KindNull
		a2Null := a2IsLit && a2Lit.Val.Kind == query.KindNull
		if !a0Null && !a2Null {
			return exprIsJSON(args[0], identIsJSON) != exprIsJSON(args[2], identIsJSON)
		}
	}
	return false
}

func compileMixedJSONNormalizedExpr(expr Expr, tbl *memTable, params []ParamValue) *compiledMemExpr {
	return &compiledMemExpr{
		custom: func(row []query.Value) (query.Value, error) {
			evalSub := func(sub Expr) (query.Value, error) {
				subCE, sErr := compileMemExpr(sub, tbl, params)
				if sErr != nil {
					return query.Value{}, sErr
				}
				return subCE.eval(row)
			}
			v, isDec, eErr := evalExprWithJSONProvenance(expr, tbl.isDecodedJSONIdent, evalSub)
			if eErr != nil {
				return query.Value{}, eErr
			}
			if v.Kind == query.KindString && isDec {
				if quoted, mErr := json.Marshal(v.AsString()); mErr == nil {
					return query.StringValue(string(quoted)), nil
				}
			}
			return v, nil
		},
	}
}

func compileMemExpr(e Expr, tbl *memTable, params []ParamValue) (*compiledMemExpr, error) {
	if id, ok := e.(*IdentExpr); ok {
		if slot, subParts, found := tbl.resolveIdentParts(id); found {
			if len(subParts) == 0 {
				return &compiledMemExpr{slotOnly: true, slotIdx: slot}, nil
			}
			partsCopy := append([]string(nil), subParts...)
			isDocBacked := tbl.isDocBackedCol(slot)
			isDecodedJSON := tbl.isDecodedJSON(slot)
			return &compiledMemExpr{
				custom: func(row []query.Value) (query.Value, error) {
					if slot < 0 || slot >= len(row) {
						return query.NullValue(), nil
					}
					val := row[slot]
					if (val.Kind == query.KindBytes || (!isDocBacked && !isDecodedJSON && val.Kind == query.KindString)) && len(val.Bytes) > 0 {
						dec := json.NewDecoder(bytes.NewReader(val.Bytes))
						dec.UseNumber()
						if parsed, err := decodeOrderedJSONValue(dec); err == nil {
							val = parsed
						}
					}
					v := lookupOrderedJSONPathParts(val, partsCopy)
					if v.IsNullOrMissing() {
						return query.NullValue(), nil
					}
					return v, nil
				},
			}, nil
		}
	}
	if exprHasCustomNode(e) {
		fn, err := compileCustomMemExpr(e, tbl, params)
		if err != nil {
			return nil, err
		}
		return &compiledMemExpr{custom: fn}, nil
	}
	qe, err := lowerExprForMem(e, tbl, params)
	if err != nil {
		return nil, err
	}
	return compileLoweredMemExpr(qe, tbl, params)
}

func compileLoweredMemExpr(qe *query.Expr, tbl *memTable, params []ParamValue) (*compiledMemExpr, error) {
	qParams := make([]query.Value, len(params))
	for i, p := range params {
		if p.IsVec {
			qParams[i] = query.NullValue()
		} else {
			qParams[i] = p.Val
		}
	}
	ce, err := query.CompileExpr(qe, func(path string) int {
		if strings.HasPrefix(path, "__slot_") {
			if idx, err := strconv.Atoi(path[len("__slot_"):]); err == nil && idx >= 0 && idx < len(tbl.columns) {
				return idx
			}
		}
		if slot := tbl.resolveSlot(path); slot >= 0 {
			return slot
		}
		// Avoid returning -1/-2/-3 which collide with query's special _id/_score/_doc slots.
		return math.MinInt
	}, qParams)
	if err != nil {
		return nil, err
	}
	return &compiledMemExpr{qExpr: ce}, nil
}

func compileCustomMemExpr(e Expr, tbl *memTable, params []ParamValue) (func(row []query.Value) (query.Value, error), error) {
	switch n := e.(type) {
	case *resolvedInSubqueryExpr:
		chCE, err := compileMemExpr(n.Child, tbl, params)
		if err != nil {
			return nil, err
		}
		if n.Int64Domain != nil {
			ds := n.Int64Domain
			hasNull := n.HasNull
			negated := n.Negated
			totalLen := ds.Len()
			if hasNull {
				totalLen++
			}
			return func(row []query.Value) (query.Value, error) {
				lhs, err := chCE.eval(row)
				if err != nil {
					return query.Value{}, err
				}
				if totalLen == 0 {
					return query.BoolValue(negated), nil
				}
				if lhs.IsNullOrMissing() {
					return query.NullValue(), nil
				}
				matched := false
				switch lhs.Kind {
				case query.KindInt64, query.KindDateTime:
					matched = ds.ContainsInt64(lhs.I64)
				case query.KindUint64:
					if lhs.U64 <= math.MaxInt64 {
						matched = ds.ContainsInt64(int64(lhs.U64))
					}
				case query.KindFloat64:
					f := lhs.F64
					if !math.IsNaN(f) && !math.IsInf(f, 0) && math.Trunc(f) == f && f >= float64(math.MinInt64) && f < 0x1p63 {
						matched = ds.ContainsInt64(int64(f))
					}
				}
				if matched {
					return query.BoolValue(!negated), nil
				}
				if hasNull {
					return query.NullValue(), nil
				}
				return query.BoolValue(negated), nil
			}, nil
		}
		// Pre-index non-null values in a hash map for O(1) lookup.
		valBuckets := make(map[uint64][]query.Value, len(n.Values))
		for _, v := range n.Values {
			h := query.HashValue(v)
			valBuckets[h] = append(valBuckets[h], v)
		}
		totalLen := len(n.Values)
		if n.HasNull {
			totalLen++
		}
		return func(row []query.Value) (query.Value, error) {
			lhs, err := chCE.eval(row)
			if err != nil {
				return query.Value{}, err
			}
			// SQL 3-valued NULL semantics for IN / NOT IN:
			if totalLen == 0 {
				return query.BoolValue(n.Negated), nil
			}
			if lhs.IsNullOrMissing() {
				return query.NullValue(), nil
			}
			h := query.HashValue(lhs)
			matched := false
			for _, cand := range valBuckets[h] {
				if cmp, ok := query.CompareValues(lhs, cand, query.NullSemanticsSQL); ok && cmp == 0 {
					matched = true
					break
				}
			}
			if matched {
				return query.BoolValue(!n.Negated), nil
			}
			if n.HasNull {
				return query.NullValue(), nil
			}
			return query.BoolValue(n.Negated), nil
		}, nil

	case *resolvedExistsExpr:
		return compileResolvedExistsMemExpr(n, tbl, params)

	case *resolvedScalarAggSubqueryExpr:
		return compileResolvedScalarAggMemExpr(n, tbl, params)

	case *BinaryExpr:
		lCE, err := compileMemExpr(n.Left, tbl, params)
		if err != nil {
			return nil, err
		}
		rCE, err := compileMemExpr(n.Right, tbl, params)
		if err != nil {
			return nil, err
		}
		if n.Op == query.OpAnd {
			return func(row []query.Value) (query.Value, error) {
				lv, err := lCE.eval(row)
				if err != nil {
					return query.Value{}, err
				}
				lt := sqlValueTriBool(lv)
				if lt == 0 {
					return query.BoolValue(false), nil
				}
				rv, err := rCE.eval(row)
				if err != nil {
					return query.Value{}, err
				}
				rt := sqlValueTriBool(rv)
				if rt == 0 {
					return query.BoolValue(false), nil
				}
				if lt == 1 && rt == 1 {
					return query.BoolValue(true), nil
				}
				return query.NullValue(), nil
			}, nil
		}
		if n.Op == query.OpOr {
			return func(row []query.Value) (query.Value, error) {
				lv, err := lCE.eval(row)
				if err != nil {
					return query.Value{}, err
				}
				lt := sqlValueTriBool(lv)
				if lt == 1 {
					return query.BoolValue(true), nil
				}
				rv, err := rCE.eval(row)
				if err != nil {
					return query.Value{}, err
				}
				rt := sqlValueTriBool(rv)
				if rt == 1 {
					return query.BoolValue(true), nil
				}
				if lt == 0 && rt == 0 {
					return query.BoolValue(false), nil
				}
				return query.NullValue(), nil
			}, nil
		}
		return liftAndCompileCustomMemExpr(e, tbl, params)

	case *UnaryExpr:
		chCE, err := compileMemExpr(n.Child, tbl, params)
		if err != nil {
			return nil, err
		}
		if n.Op == query.OpNot {
			return func(row []query.Value) (query.Value, error) {
				v, err := chCE.eval(row)
				if err != nil {
					return query.Value{}, err
				}
				tb := sqlValueTriBool(v)
				if tb < 0 {
					return query.NullValue(), nil
				}
				return query.BoolValue(tb == 0), nil
			}, nil
		}
		return liftAndCompileCustomMemExpr(e, tbl, params)

	case *CaseExpr:
		var opCE *compiledMemExpr
		if n.Operand != nil {
			var err error
			opCE, err = compileMemExpr(n.Operand, tbl, params)
			if err != nil {
				return nil, err
			}
		}
		condCEs := make([]*compiledMemExpr, len(n.Whens))
		resCEs := make([]*compiledMemExpr, len(n.Whens))
		for i, w := range n.Whens {
			var err error
			condCEs[i], err = compileMemExpr(w.Cond, tbl, params)
			if err != nil {
				return nil, err
			}
			resCEs[i], err = compileMemExpr(w.Result, tbl, params)
			if err != nil {
				return nil, err
			}
		}
		var elseCE *compiledMemExpr
		if n.Else != nil {
			var err error
			elseCE, err = compileMemExpr(n.Else, tbl, params)
			if err != nil {
				return nil, err
			}
		}
		return func(row []query.Value) (query.Value, error) {
			var opVal query.Value
			if opCE != nil {
				var err error
				opVal, err = opCE.eval(row)
				if err != nil {
					return query.Value{}, err
				}
			}
			for i := range condCEs {
				cv, err := condCEs[i].eval(row)
				if err != nil {
					return query.Value{}, err
				}
				matched := false
				if opCE != nil {
					if cmp, ok := query.CompareValues(opVal, cv, query.NullSemanticsSQL); ok && cmp == 0 {
						matched = true
					}
				} else {
					matched = sqlValueTriBool(cv) == 1
				}
				if matched {
					return resCEs[i].eval(row)
				}
			}
			if elseCE != nil {
				return elseCE.eval(row)
			}
			return query.NullValue(), nil
		}, nil

	default:
		if exprHasCustomNode(e) {
			return liftAndCompileCustomMemExpr(e, tbl, params)
		}
		ce, err := compileMemExpr(e, tbl, params)
		if err != nil {
			return nil, err
		}
		return ce.eval, nil
	}
}

// liftAndCompileCustomMemExpr replaces embedded resolved subquery predicate
// nodes with synthetic column slots in a shallow-extended memTable so arbitrary
// surrounding scalar expressions (COALESCE, CAST, comparisons, etc.) compile
// through the standard query expression engine.
func liftAndCompileCustomMemExpr(e Expr, tbl *memTable, params []ParamValue) (func(row []query.Value) (query.Value, error), error) {
	baseCols := 0
	usedNames := make(map[string]bool)
	if tbl != nil {
		baseCols = len(tbl.columns)
		for _, c := range tbl.columns {
			usedNames[c] = true
		}
		for k := range tbl.colIndex {
			usedNames[k] = true
		}
	}
	nextCustomID := 0
	allocCustomName := func() string {
		for {
			name := fmt.Sprintf("__custom_sub_%d", nextCustomID)
			nextCustomID++
			if !usedNames[name] {
				usedNames[name] = true
				return name
			}
		}
	}
	var lifted []func(row []query.Value) (query.Value, error)
	var liftedNames []string
	var needsScalarTypes bool
	var walk func(node Expr) (Expr, error)
	walk = func(node Expr) (Expr, error) {
		if node == nil {
			return nil, nil
		}
		switch x := node.(type) {
		case *resolvedInSubqueryExpr, *resolvedExistsExpr, *resolvedScalarAggSubqueryExpr:
			fn, err := compileCustomMemExpr(x, tbl, params)
			if err != nil {
				return nil, err
			}
			name := allocCustomName()
			lifted = append(lifted, fn)
			liftedNames = append(liftedNames, name)
			return &IdentExpr{Parts: []string{name}}, nil
		case *BinaryExpr:
			l, err := walk(x.Left)
			if err != nil {
				return nil, err
			}
			r, err := walk(x.Right)
			if err != nil {
				return nil, err
			}
			cp := *x
			cp.Left = l
			cp.Right = r
			return &cp, nil
		case *UnaryExpr:
			ch, err := walk(x.Child)
			if err != nil {
				return nil, err
			}
			cp := *x
			cp.Child = ch
			return &cp, nil
		case *FuncExpr:
			if x.Name == "ARRAY_TO_STRING" {
				needsScalarTypes = true
			}
			args := make([]Expr, len(x.Args))
			for i, a := range x.Args {
				na, err := walk(a)
				if err != nil {
					return nil, err
				}
				args[i] = na
			}
			cp := *x
			cp.Args = args
			return &cp, nil
		case *CastExpr:
			ch, err := walk(x.Expr)
			if err != nil {
				return nil, err
			}
			cp := *x
			cp.Expr = ch
			return &cp, nil
		case *arrayToStringCastExpr:
			ch, err := walk(x.Expr)
			if err != nil {
				return nil, err
			}
			cp := *x
			cp.Expr = ch
			return &cp, nil
		case *ArrayExpr:
			elems := make([]Expr, len(x.Elements))
			for i, elem := range x.Elements {
				ne, err := walk(elem)
				if err != nil {
					return nil, err
				}
				elems[i] = ne
			}
			return &ArrayExpr{Elements: elems}, nil
		case *SubscriptExpr:
			t, err := walk(x.Target)
			if err != nil {
				return nil, err
			}
			idx, err := walk(x.Index)
			if err != nil {
				return nil, err
			}
			return &SubscriptExpr{Target: t, Index: idx}, nil
		case *BetweenExpr:
			ch, err := walk(x.Child)
			if err != nil {
				return nil, err
			}
			lo, err := walk(x.Low)
			if err != nil {
				return nil, err
			}
			hi, err := walk(x.High)
			if err != nil {
				return nil, err
			}
			cp := *x
			cp.Child = ch
			cp.Low = lo
			cp.High = hi
			return &cp, nil
		case *InExpr:
			ch, err := walk(x.Child)
			if err != nil {
				return nil, err
			}
			list := make([]Expr, len(x.List))
			for i, item := range x.List {
				ni, err := walk(item)
				if err != nil {
					return nil, err
				}
				list[i] = ni
			}
			cp := *x
			cp.Child = ch
			cp.List = list
			return &cp, nil
		case *LikeExpr:
			ch, err := walk(x.Child)
			if err != nil {
				return nil, err
			}
			pat, err := walk(x.Pattern)
			if err != nil {
				return nil, err
			}
			cp := *x
			cp.Child = ch
			cp.Pattern = pat
			return &cp, nil
		case *JSONPathExpr:
			t, err := walk(x.Target)
			if err != nil {
				return nil, err
			}
			cp := *x
			cp.Target = t
			return &cp, nil
		case *CaseExpr:
			op, err := walk(x.Operand)
			if err != nil {
				return nil, err
			}
			el, err := walk(x.Else)
			if err != nil {
				return nil, err
			}
			whens := make([]CaseWhen, len(x.Whens))
			for i, w := range x.Whens {
				c, err := walk(w.Cond)
				if err != nil {
					return nil, err
				}
				r, err := walk(w.Result)
				if err != nil {
					return nil, err
				}
				whens[i] = CaseWhen{Cond: c, Result: r}
			}
			return &CaseExpr{Operand: op, Whens: whens, Else: el}, nil
		default:
			return node, nil
		}
	}
	rewritten, err := walk(e)
	if err != nil {
		return nil, err
	}
	extCols := make([]string, baseCols+len(liftedNames))
	extIdx := make(map[string]int, baseCols+len(liftedNames))
	// Predicate slots are appended. The original ordinals, qualifier
	// index and type annotations remain valid. Share immutable metadata
	// and copy only the indexes or slices extended below.
	extTbl := &memTable{}
	if tbl != nil {
		*extTbl = *tbl
		extTbl.rows = nil
		copy(extCols, tbl.columns)
		for k, v := range tbl.colIndex {
			extIdx[k] = v
		}
	}
	extTbl.columns = extCols
	extTbl.colIndex = extIdx
	if needsScalarTypes {
		// Subquery predicates become identifiers after lifting. Keep their
		// boolean type for array constructor inference.
		types := make([]string, len(extCols))
		copy(types, extTbl.scalarTypes)
		extTbl.scalarTypes = types
	}
	for i, name := range liftedNames {
		slot := baseCols + i
		extCols[slot] = name
		extIdx[name] = slot
		if needsScalarTypes {
			extTbl.scalarTypes[slot] = "BOOL"
		}
	}
	ce, err := compileMemExpr(rewritten, extTbl, params)
	if err != nil {
		return nil, err
	}
	return func(row []query.Value) (query.Value, error) {
		extRow := make([]query.Value, baseCols+len(lifted))
		copy(extRow, row)
		for i, fn := range lifted {
			v, err := fn(row)
			if err != nil {
				return query.Value{}, err
			}
			extRow[baseCols+i] = v
		}
		return ce.eval(extRow)
	}, nil
}

func lowerExprForMem(e Expr, tbl *memTable, params []ParamValue) (*query.Expr, error) {
	if e == nil {
		return nil, nil
	}
	switch n := e.(type) {
	case *LiteralExpr:
		return query.Lit(n.Val), nil
	case *ParamExpr:
		if n.Index < 0 || n.Index >= len(params) {
			return nil, fmt.Errorf("%w: parameter index %d out of range", ErrSyntax, n.Index+1)
		}
		return query.Param(n.Index), nil
	case *IdentExpr:
		if tbl != nil {
			if slot, subParts, ok := tbl.resolveIdentParts(n); ok {
				if len(subParts) > 0 {
					if tbl.isDocBackedCol(slot) {
						return makeJSONExtractKeysStrictExpr(query.Field(fmt.Sprintf("__slot_%d", slot)), subParts), nil
					}
					return makeJSONExtractKeysBaseJSONExpr(query.Field(fmt.Sprintf("__slot_%d", slot)), subParts), nil
				}
				return query.Field(fmt.Sprintf("__slot_%d", slot)), nil
			}
			return query.Lit(query.NullValue()), nil
		}
		return query.Field(n.Path()), nil
	case *BinaryExpr:
		l, err := lowerExprForMem(n.Left, tbl, params)
		if err != nil {
			return nil, err
		}
		if quant, arrArg, ok := isQuantifiedArrayFunc(n.Right); ok {
			arrExpr, err := lowerExprForMem(arrArg, tbl, params)
			if err != nil {
				return nil, err
			}
			var reconciledTarget string
			if tbl != nil && len(tbl.quantifiedTargets) > 0 {
				if pe, ok := arrArg.(*ParamExpr); ok {
					reconciledTarget = tbl.quantifiedTargets[pe.Index]
				}
			}
			arrExpr, err = lowerQuantifiedArrayParamExprWithTarget(context.Background(), n.Left, arrArg, arrExpr, reconciledTarget, tbl.exprTypeScope(), nil)
			if err != nil {
				return nil, err
			}
			return lowerQuantifiedArrayCompare(n.Op, quant, l, arrExpr)
		}
		r, err := lowerExprForMem(n.Right, tbl, params)
		if err != nil {
			return nil, err
		}
		var colLookup sqlColTypeLookup
		var isUUID func(*IdentExpr) bool
		if tbl != nil {
			colLookup = tbl.lookupColumnType
			isUUID = tbl.isUUIDColumn
		}
		if isComparisonBinaryOp(n.Op) {
			l, r, err = normalizeUUIDComparisonOperandsWith(isUUID, n.Left, n.Right, l, r)
			if err != nil {
				return nil, err
			}
		}
		return lowerSQLBinaryExprChecked(n.Op, n.Left, n.Right, l, r, colLookup)
	case *UnaryExpr:
		ch, err := lowerExprForMem(n.Child, tbl, params)
		if err != nil {
			return nil, err
		}
		return &query.Expr{Kind: query.ExprUnary, UnOp: n.Op, Child: ch}, nil
	case *BetweenExpr:
		ch, err := lowerExprForMem(n.Child, tbl, params)
		if err != nil {
			return nil, err
		}
		lo, err := lowerExprForMem(n.Low, tbl, params)
		if err != nil {
			return nil, err
		}
		hi, err := lowerExprForMem(n.High, tbl, params)
		if err != nil {
			return nil, err
		}
		var isUUID func(*IdentExpr) bool
		if tbl != nil {
			isUUID = tbl.isUUIDColumn
		}
		chLo, lo, err := normalizeUUIDComparisonOperandsWith(isUUID, n.Child, n.Low, ch, lo)
		if err != nil {
			return nil, err
		}
		chHi, hi, err := normalizeUUIDComparisonOperandsWith(isUUID, n.Child, n.High, ch, hi)
		if err != nil {
			return nil, err
		}
		expr := query.And(lowerSQLBinaryExpr(query.OpGte, n.Child, n.Low, chLo, lo), lowerSQLBinaryExpr(query.OpLte, n.Child, n.High, chHi, hi))
		if n.Negated {
			return query.Not(expr), nil
		}
		return expr, nil
	case *InExpr:
		ch, err := lowerExprForMem(n.Child, tbl, params)
		if err != nil {
			return nil, err
		}
		var isUUID func(*IdentExpr) bool
		if tbl != nil {
			isUUID = tbl.isUUIDColumn
		}
		lhsIsUUID := isUUIDExpr(isUUID, n.Child)
		isUUIDIn := lhsIsUUID
		if !isUUIDIn {
			for _, item := range n.List {
				if isUUIDExpr(isUUID, item) {
					isUUIDIn = true
					break
				}
			}
		}
		if isUUIDIn && !lhsIsUUID {
			ch, err = normalizeUUIDLitExpr(ch)
			if err != nil {
				return nil, err
			}
		}
		vals := make([]query.Value, len(n.List))
		for i, item := range n.List {
			var lookup func(string) (string, bool)
			var catalogCtx context.Context
			if tbl != nil {
				lookup = tbl.sessionLookup
				catalogCtx = tbl.catalogCtx
			}
			v, err := evalStaticParamExprWithLookupContext(catalogCtx, item, params, lookup)
			if err != nil {
				var stateErr *SQLStateError
				if errors.As(err, &stateErr) {
					return nil, err
				}
				return nil, fmt.Errorf("%w: IN list elements must be literals or parameters", ErrUnsupportedSQL)
			}
			if isUUIDIn && !v.IsNullOrMissing() {
				if v.Kind != query.KindString {
					return nil, &SQLStateError{
						Code:    "42883",
						Message: fmt.Sprintf("operator does not exist: uuid = %s", v.Kind),
					}
				}
				norm, ok := query.NormalizeUUID(v.AsString())
				if !ok {
					return nil, &SQLStateError{
						Code:    sqlStateInvalidTextRepr,
						Message: fmt.Sprintf("invalid input syntax for type uuid: %q", v.AsString()),
					}
				}
				v = query.StringValue(norm)
			}
			vals[i] = v
		}
		if n.Negated {
			return query.NotIn(ch, vals...), nil
		}
		return query.In(ch, vals...), nil
	case *LikeExpr:
		ch, err := lowerExprForMem(n.Child, tbl, params)
		if err != nil {
			return nil, err
		}
		pv, err := evalStaticParamExpr(n.Pattern, params)
		if err != nil || pv.Kind != query.KindString {
			return nil, fmt.Errorf("%w: LIKE/ILIKE pattern must be a string literal or parameter", ErrUnsupportedSQL)
		}
		return &query.Expr{
			Kind:            query.ExprLike,
			Child:           ch,
			Pattern:         pv.AsString(),
			CaseInsensitive: n.CaseInsensitive,
			Negated:         n.Negated,
		}, nil
	case *JSONPathExpr:
		for _, seg := range n.Path {
			if seg == "" || strings.Contains(seg, ".") {
				return nil, fmt.Errorf("%w: JSON path key %q containing '.' or empty segment is not supported", ErrUnsupportedSQL, seg)
			}
		}
		var out *query.Expr
		if tbl != nil && len(n.Path) > 0 {
			if id, ok := n.Target.(*IdentExpr); ok && len(id.Parts) >= 2 && id.Parts[len(id.Parts)-1] == "_doc" {
				if docSlot, ok := tbl.resolveQualifiedSyntheticDocSlot(id); ok {
					out = makeJSONExtractKeysExpr(query.Field(fmt.Sprintf("__slot_%d", docSlot)), n.Path)
				}
			} else if id, ok := n.Target.(*IdentExpr); ok && len(id.Parts) == 1 {
				base := id.Parts[0]
				isRoot, isDoc := tbl.resolveMemJSONTarget(base)
				if isRoot {
					if !isReservedJSONMetadataName(n.Path[0]) || !tbl.hasSyntheticDocSlot(base) {
						if slot, exists := tbl.colIndex[base+"."+n.Path[0]]; exists {
							if len(n.Path) == 1 {
								out = query.Field(fmt.Sprintf("__slot_%d", slot))
							} else {
								out = makeJSONExtractKeysExpr(query.Field(fmt.Sprintf("__slot_%d", slot)), n.Path[1:])
							}
						}
					}
					if out == nil {
						if docSlot, ok := tbl.resolveSyntheticDocSlot(base); ok {
							out = makeJSONExtractKeysExpr(query.Field(fmt.Sprintf("__slot_%d", docSlot)), n.Path)
						} else if docSlot, exists := tbl.colIndex[base+"._doc"]; exists {
							out = makeJSONExtractKeysExpr(query.Field(fmt.Sprintf("__slot_%d", docSlot)), n.Path)
						} else {
							out = query.Lit(query.NullValue())
						}
					}
				} else if isDoc {
					_, isUnnestAlias := tbl.unnestAliasSlots[n.Path[0]]
					if !isUnnestAlias && (!isReservedJSONMetadataName(n.Path[0]) || !tbl.hasSyntheticDocSlot("")) {
						if slot, exists := tbl.colIndex[n.Path[0]]; exists {
							if len(n.Path) == 1 {
								out = query.Field(fmt.Sprintf("__slot_%d", slot))
							} else {
								out = makeJSONExtractKeysExpr(query.Field(fmt.Sprintf("__slot_%d", slot)), n.Path[1:])
							}
						}
					}
					if out == nil {
						if docSlot, ok := tbl.resolveSyntheticDocSlot(""); ok {
							out = makeJSONExtractKeysExpr(query.Field(fmt.Sprintf("__slot_%d", docSlot)), n.Path)
						} else if docSlot, exists := tbl.colIndex["_doc"]; exists {
							out = makeJSONExtractKeysExpr(query.Field(fmt.Sprintf("__slot_%d", docSlot)), n.Path)
						} else {
							out = query.Lit(query.NullValue())
						}
					}
				}
			}
		}
		if out == nil {
			target, err := lowerExprForMem(n.Target, tbl, params)
			if err != nil {
				return nil, err
			}
			out = makeJSONExtractKeysExpr(target, n.Path)
		}
		if n.AsText {
			return query.Call("JSON_TEXT", out), nil
		}
		return out, nil
	case *arrayToStringCastExpr:
		var ch *query.Expr
		var err error
		if arr, ok := n.Expr.(*ArrayExpr); ok {
			targetElem, _ := explicitArrayCastElemTarget(n.TargetType)
			ch, err = lowerValidatedArrayExprShapeOnly(arr, targetElem, tbl.exprTypeScope(), params, func(elem Expr) (*query.Expr, error) {
				return lowerExprForMem(elem, tbl, params)
			})
		} else {
			ch, err = lowerExprForMem(n.Expr, tbl, params)
		}
		if err != nil {
			return nil, err
		}
		return lowerArrayToStringCast(ch, n.TargetType)
	case *CastExpr:
		var ch *query.Expr
		var err error
		if arr, ok := n.Expr.(*ArrayExpr); ok {
			if targetElem, isArrCast := explicitArrayCastElemTarget(n.TargetType); isArrCast {
				ch, err = lowerValidatedArrayExprShapeOnly(arr, targetElem, tbl.exprTypeScope(), params, func(elem Expr) (*query.Expr, error) {
					return lowerExprForMem(elem, tbl, params)
				})
			} else {
				ch, err = lowerExprForMem(n.Expr, tbl, params)
			}
		} else {
			ch, err = lowerExprForMem(n.Expr, tbl, params)
		}
		if err != nil {
			return nil, err
		}
		var lookup func(string) (string, bool)
		var catalogCtx context.Context
		if tbl != nil {
			lookup = tbl.sessionLookup
			catalogCtx = tbl.catalogCtx
		}
		return lowerSQLCastExprWithLookupContext(catalogCtx, n.Expr, ch, n.TargetType, lookup)
	case *ArrayExpr:
		return lowerValidatedArrayExpr(n, tbl.exprTypeScope(), params, func(elem Expr) (*query.Expr, error) {
			return lowerExprForMem(elem, tbl, params)
		})
	case *SubscriptExpr:
		target, err := lowerExprForMem(n.Target, tbl, params)
		if err != nil {
			return nil, err
		}
		idx, err := lowerExprForMem(n.Index, tbl, params)
		if err != nil {
			return nil, err
		}
		if target != nil && target.Kind == query.ExprLiteral && idx != nil && idx.Kind == query.ExprLiteral {
			v, err := query.EvalArraySubscript(target.Lit, idx.Lit)
			if err != nil {
				return nil, err
			}
			return query.Lit(v), nil
		}
		return query.Call("ARRAY_SUBSCRIPT", target, idx), nil
	case *CaseExpr:
		var args []*query.Expr
		var opExpr *query.Expr
		if n.Operand != nil {
			var err error
			opExpr, err = lowerExprForMem(n.Operand, tbl, params)
			if err != nil {
				return nil, err
			}
		}
		for _, w := range n.Whens {
			cond, err := lowerExprForMem(w.Cond, tbl, params)
			if err != nil {
				return nil, err
			}
			if opExpr != nil {
				var isUUID func(*IdentExpr) bool
				if tbl != nil {
					isUUID = tbl.isUUIDColumn
				}
				lhs, rhs, err := normalizeUUIDComparisonOperandsWith(isUUID, n.Operand, w.Cond, opExpr, cond)
				if err != nil {
					return nil, err
				}
				cond = query.Eq(lhs, rhs)
			}
			res, err := lowerExprForMem(w.Result, tbl, params)
			if err != nil {
				return nil, err
			}
			if tbl != nil && isUUIDExpr(tbl.isUUIDColumn, n) && isUUIDFallbackExpr(w.Result) {
				res, err = normalizeUUIDLitExpr(res)
				if err != nil {
					return nil, err
				}
			}
			args = append(args, cond, res)
		}
		if n.Else != nil {
			el, err := lowerExprForMem(n.Else, tbl, params)
			if err != nil {
				return nil, err
			}
			if tbl != nil && isUUIDExpr(tbl.isUUIDColumn, n) && isUUIDFallbackExpr(n.Else) {
				el, err = normalizeUUIDLitExpr(el)
				if err != nil {
					return nil, err
				}
			}
			args = append(args, el)
		}
		if err := coerceCaseBranchArgs(tbl.exprTypeScope(), params, n, args); err != nil {
			return nil, err
		}
		return query.Call("CASE", args...), nil
	case *FuncExpr:
		if n.Name == "ARRAY_TO_STRING" {
			return lowerArrayToString(n, false, tbl.lookupArrayToStringColumnType, func(e Expr) (*query.Expr, error) {
				return lowerExprForMem(e, tbl, params)
			})
		}
		if n.Name == "VERSION" {
			if len(n.Args) != 0 {
				return nil, fmt.Errorf("%w: VERSION() takes no arguments", ErrSyntax)
			}
			return query.Lit(query.StringValue("PostgreSQL 17.0 (TreeDB)")), nil
		}
		if n.Name == "CURRENT_DATABASE" {
			if len(n.Args) != 0 {
				return nil, fmt.Errorf("%w: CURRENT_DATABASE() takes no arguments", ErrSyntax)
			}
			dbName := "postgres"
			if tbl != nil && tbl.databaseName != "" {
				dbName = tbl.databaseName
			}
			return query.Lit(query.StringValue(dbName)), nil
		}
		if n.Name == "JSON_EXTRACT" {
			if len(n.Args) != 2 {
				return nil, fmt.Errorf("%w: JSON_EXTRACT requires 2 arguments", ErrSyntax)
			}
			if tbl != nil {
				if id, ok := n.Args[0].(*IdentExpr); ok && len(id.Parts) >= 2 && id.Parts[len(id.Parts)-1] == "_doc" {
					if bsonSlot, ok := tbl.resolveQualifiedSyntheticBSONDocSlot(id); ok {
						a1, err := lowerExprForMem(n.Args[1], tbl, params)
						if err != nil {
							return nil, err
						}
						return query.Call("JSON_EXTRACT_RAW_BSON", query.Field(fmt.Sprintf("__slot_%d", bsonSlot)), a1), nil
					}
					if docSlot, ok := tbl.resolveQualifiedSyntheticDocSlot(id); ok {
						a1, err := lowerExprForMem(n.Args[1], tbl, params)
						if err != nil {
							return nil, err
						}
						return query.Call("JSON_EXTRACT", query.Field(fmt.Sprintf("__slot_%d", docSlot)), a1), nil
					}
				}
				if id, ok := n.Args[0].(*IdentExpr); ok && len(id.Parts) == 2 && id.Parts[1] != "_doc" {
					if bsonSlot, ok := tbl.resolveSchemaQualifiedSyntheticBSONDocSlot(id); ok {
						a1, err := lowerExprForMem(n.Args[1], tbl, params)
						if err != nil {
							return nil, err
						}
						return query.Call("JSON_EXTRACT_RAW_BSON", query.Field(fmt.Sprintf("__slot_%d", bsonSlot)), a1), nil
					}
				}
				if id, ok := n.Args[0].(*IdentExpr); ok && len(id.Parts) == 1 {
					base := id.Parts[0]
					if strings.HasPrefix(base, "__grp_") {
						if bsonSlot, ok := tbl.resolveSyntheticBSONDocSlot(base); ok {
							a1, err := lowerExprForMem(n.Args[1], tbl, params)
							if err != nil {
								return nil, err
							}
							return query.Call("JSON_EXTRACT_RAW_BSON", query.Field(fmt.Sprintf("__slot_%d", bsonSlot)), a1), nil
						}
					}
					isRoot, isDoc := tbl.resolveMemJSONTarget(base)
					if isRoot || isDoc {
						if pv, err := evalStaticParamExpr(n.Args[1], params); err == nil && pv.Kind == query.KindString {
							p := trimJSONRootPrefix(pv.AsString())
							if p != "" && !strings.ContainsAny(p, "[]*") && !strings.HasPrefix(p, ".") && !strings.HasSuffix(p, ".") && !strings.Contains(p, "..") {
								segs := strings.Split(p, ".")
								if isRoot {
									if bsonSlot, ok := tbl.resolveSyntheticBSONDocSlot(base); ok {
										return query.Call("JSON_EXTRACT_RAW_BSON", query.Field(fmt.Sprintf("__slot_%d", bsonSlot)), query.Lit(pv)), nil
									}
									if len(segs) == 1 && (!isReservedJSONMetadataName(segs[0]) || !tbl.hasSyntheticDocSlot(base)) {
										if slot, exists := tbl.colIndex[base+"."+segs[0]]; exists {
											return query.Field(fmt.Sprintf("__slot_%d", slot)), nil
										}
									}
									if len(segs) > 1 && (!isReservedJSONMetadataName(segs[0]) || !tbl.hasSyntheticDocSlot(base)) {
										if slot, exists := tbl.colIndex[base+"."+segs[0]]; exists {
											if tbl.isJSONB(slot) {
												return query.Call("JSON_EXTRACT", query.Field(fmt.Sprintf("__slot_%d", slot)), query.Lit(query.StringValue("$."+strings.Join(segs[1:], ".")))), nil
											}
											if tbl.isDocBackedCol(slot) {
												return makeJSONExtractKeysStrictExpr(query.Field(fmt.Sprintf("__slot_%d", slot)), segs[1:]), nil
											}
											return makeJSONExtractKeysBaseJSONExpr(query.Field(fmt.Sprintf("__slot_%d", slot)), segs[1:]), nil
										}
									}
									if docSlot, ok := tbl.resolveSyntheticDocSlot(base); ok {
										return query.Call("JSON_EXTRACT", query.Field(fmt.Sprintf("__slot_%d", docSlot)), query.Lit(pv)), nil
									}
									if docSlot, exists := tbl.colIndex[base+"._doc"]; exists {
										return query.Call("JSON_EXTRACT", query.Field(fmt.Sprintf("__slot_%d", docSlot)), query.Lit(pv)), nil
									}
									return query.Lit(query.NullValue()), nil
								}
								if bsonSlot, ok := tbl.resolveSyntheticBSONDocSlot(""); ok {
									return query.Call("JSON_EXTRACT_RAW_BSON", query.Field(fmt.Sprintf("__slot_%d", bsonSlot)), query.Lit(pv)), nil
								}
								_, isUnnestAlias := tbl.unnestAliasSlots[segs[0]]
								if !isUnnestAlias && len(segs) == 1 && (!isReservedJSONMetadataName(segs[0]) || !tbl.hasSyntheticDocSlot("")) {
									if slot, exists := tbl.colIndex[segs[0]]; exists {
										return query.Field(fmt.Sprintf("__slot_%d", slot)), nil
									}
								}
								if !isUnnestAlias && len(segs) > 1 && (!isReservedJSONMetadataName(segs[0]) || !tbl.hasSyntheticDocSlot("")) {
									if slot, exists := tbl.colIndex[segs[0]]; exists {
										if tbl.isJSONB(slot) {
											return query.Call("JSON_EXTRACT", query.Field(fmt.Sprintf("__slot_%d", slot)), query.Lit(query.StringValue("$."+strings.Join(segs[1:], ".")))), nil
										}
										if tbl.isDocBackedCol(slot) {
											return makeJSONExtractKeysStrictExpr(query.Field(fmt.Sprintf("__slot_%d", slot)), segs[1:]), nil
										}
										return makeJSONExtractKeysBaseJSONExpr(query.Field(fmt.Sprintf("__slot_%d", slot)), segs[1:]), nil
									}
								}
								if docSlot, ok := tbl.resolveSyntheticDocSlot(""); ok {
									return query.Call("JSON_EXTRACT", query.Field(fmt.Sprintf("__slot_%d", docSlot)), query.Lit(pv)), nil
								}
								if docSlot, exists := tbl.colIndex["_doc"]; exists {
									return query.Call("JSON_EXTRACT", query.Field(fmt.Sprintf("__slot_%d", docSlot)), query.Lit(pv)), nil
								}
								return query.Lit(query.NullValue()), nil
							}
						}
						if isRoot {
							if bsonSlot, ok := tbl.resolveSyntheticBSONDocSlot(base); ok {
								a1, err := lowerExprForMem(n.Args[1], tbl, params)
								if err != nil {
									return nil, err
								}
								return query.Call("JSON_EXTRACT_RAW_BSON", query.Field(fmt.Sprintf("__slot_%d", bsonSlot)), a1), nil
							}
							if docSlot, ok := tbl.resolveSyntheticDocSlot(base); ok {
								a1, err := lowerExprForMem(n.Args[1], tbl, params)
								if err != nil {
									return nil, err
								}
								return query.Call("JSON_EXTRACT", query.Field(fmt.Sprintf("__slot_%d", docSlot)), a1), nil
							}
							if docSlot, exists := tbl.colIndex[base+"._doc"]; exists {
								a1, err := lowerExprForMem(n.Args[1], tbl, params)
								if err != nil {
									return nil, err
								}
								return query.Call("JSON_EXTRACT", query.Field(fmt.Sprintf("__slot_%d", docSlot)), a1), nil
							}
							a1, err := lowerExprForMem(n.Args[1], tbl, params)
							if err != nil {
								return nil, err
							}
							if rowJSON, ok := memDerivedSourceJSONExpr(tbl, base); ok {
								return query.Call("JSON_EXTRACT", rowJSON, a1), nil
							}
							return query.Call("JSON_EXTRACT", query.Lit(query.StringValue("{}")), a1), nil
						}
						if isDoc {
							if bsonSlot, ok := tbl.resolveSyntheticBSONDocSlot(""); ok {
								a1, err := lowerExprForMem(n.Args[1], tbl, params)
								if err != nil {
									return nil, err
								}
								return query.Call("JSON_EXTRACT_RAW_BSON", query.Field(fmt.Sprintf("__slot_%d", bsonSlot)), a1), nil
							}
							if docSlot, ok := tbl.resolveSyntheticDocSlot(""); ok {
								a1, err := lowerExprForMem(n.Args[1], tbl, params)
								if err != nil {
									return nil, err
								}
								return query.Call("JSON_EXTRACT", query.Field(fmt.Sprintf("__slot_%d", docSlot)), a1), nil
							}
							if docSlot, exists := tbl.colIndex["_doc"]; exists {
								a1, err := lowerExprForMem(n.Args[1], tbl, params)
								if err != nil {
									return nil, err
								}
								return query.Call("JSON_EXTRACT", query.Field(fmt.Sprintf("__slot_%d", docSlot)), a1), nil
							}
							if rowJSON, ok := memDerivedSourceJSONExpr(tbl, ""); ok {
								a1, err := lowerExprForMem(n.Args[1], tbl, params)
								if err != nil {
									return nil, err
								}
								return query.Call("JSON_EXTRACT", rowJSON, a1), nil
							}
						}
					}
				}
			}
		}
		args := make([]*query.Expr, len(n.Args))
		for i, a := range n.Args {
			qa, err := lowerExprForMem(a, tbl, params)
			if err != nil {
				return nil, err
			}
			args[i] = qa
		}
		var isUUID func(*IdentExpr) bool
		if tbl != nil {
			isUUID = tbl.isUUIDColumn
		}
		if err := normalizeUUIDFuncArgs(isUUID, n.Name, n.Args, args); err != nil {
			return nil, err
		}
		if err := coerceFuncArrayBranchArgs(tbl.exprTypeScope(), params, n.Name, n.Args, args); err != nil {
			return nil, err
		}
		var sessionLookup func(string) (string, bool)
		var catalogCtx context.Context
		var lookupCol sqlColTypeLookup
		var isJSONArr func(*IdentExpr) bool
		if tbl != nil {
			catalogCtx = tbl.catalogCtx
			sessionLookup = tbl.sessionLookup
			lookupCol = tbl.lookupColumnType
			isJSONArr = tbl.isJSONArrayColumn
		}
		if qe, ok, err := lowerPGCatalogFunc(n, args, sessionLookup, catalogCtx, lookupCol, isJSONArr); ok {
			return qe, err
		}
		return query.Call(n.Name, args...), nil
	default:
		return nil, fmt.Errorf("%w: unsupported expression %T", ErrUnsupportedSQL, e)
	}
}

func evalStaticParamExpr(e Expr, params []ParamValue) (query.Value, error) {
	return evalStaticParamExprWithLookup(e, params, nil)
}

func evalStaticParamExprWithLookup(e Expr, params []ParamValue, lookup func(string) (string, bool)) (query.Value, error) {
	return evalStaticParamExprWithLookupContext(context.Background(), e, params, lookup)
}

func evalStaticParamExprWithLookupContext(ctx context.Context, e Expr, params []ParamValue, lookup func(string) (string, bool)) (query.Value, error) {
	switch n := e.(type) {
	case *LiteralExpr:
		return n.Val, nil
	case *ParamExpr:
		if n.Index < 0 || n.Index >= len(params) {
			return query.Value{}, fmt.Errorf("%w: parameter index %d out of range", ErrSyntax, n.Index+1)
		}
		return params[n.Index].Val, nil
	case *CastExpr:
		var v query.Value
		var err error
		if arr, ok := n.Expr.(*ArrayExpr); ok {
			if targetElem, isArrCast := explicitArrayCastElemTarget(n.TargetType); isArrCast {
				scope := ExprTypeScope{LookupParam: declaredParamLookup(declaredParamTypesFromContext(ctx))}
				v, err = evalValidatedStaticArrayExprShapeOnly(arr, targetElem, scope, params, func(elem Expr) (query.Value, error) {
					return evalStaticParamExprWithLookupContext(ctx, elem, params, lookup)
				})
			} else {
				v, err = evalStaticParamExprWithLookupContext(ctx, n.Expr, params, lookup)
			}
		} else {
			v, err = evalStaticParamExprWithLookupContext(ctx, n.Expr, params, lookup)
		}
		if err != nil {
			return query.Value{}, err
		}
		return evalSQLCastExprValueWithLookupContext(ctx, n.Expr, v, n.TargetType, lookup)
	case *ArrayExpr:
		scope := ExprTypeScope{LookupParam: declaredParamLookup(declaredParamTypesFromContext(ctx))}
		return evalValidatedStaticArrayExpr(n, scope, params, func(elem Expr) (query.Value, error) {
			return evalStaticParamExprWithLookupContext(ctx, elem, params, lookup)
		})
	case *SubscriptExpr:
		arr, err := evalStaticParamExprWithLookupContext(ctx, n.Target, params, lookup)
		if err != nil {
			return query.Value{}, err
		}
		idx, err := evalStaticParamExprWithLookupContext(ctx, n.Index, params, lookup)
		if err != nil {
			return query.Value{}, err
		}
		return query.EvalArraySubscript(arr, idx)
	case *UnaryExpr:
		v, err := evalStaticParamExprWithLookupContext(ctx, n.Child, params, lookup)
		if err != nil {
			return query.Value{}, err
		}
		return evalStaticUnaryValue(n.Op, v)
	default:
		return query.Value{}, fmt.Errorf("%w: expected literal or parameter", ErrSyntax)
	}
}

var _ = math.MaxInt64

var defaultValuesColNames = [...]string{
	"column1", "column2", "column3", "column4",
	"column5", "column6", "column7", "column8",
	"column9", "column10", "column11", "column12",
	"column13", "column14", "column15", "column16",
}

// evalSimpleValuesScalar fast-evaluates scalar literal, signed numeric literal,
// and non-vector parameter expressions inside VALUES lists without invoking the
// full expression compiler. Returns ok=false for complex expressions, subqueries,
// PG array literals, unary negation overflow (e.g. -MinInt64), or vector params.
func evalSimpleValuesScalar(e Expr, params []ParamValue) (query.Value, bool) {
	switch x := e.(type) {
	case *LiteralExpr:
		if x == nil || x.AsPGArray {
			return query.Value{}, false
		}
		return x.Val, true
	case *UnaryExpr:
		if x == nil || x.Op != query.OpNeg {
			return query.Value{}, false
		}
		lit, ok := x.Child.(*LiteralExpr)
		if !ok || lit == nil || lit.AsPGArray {
			return query.Value{}, false
		}
		switch lit.Val.Kind {
		case query.KindInt64:
			if lit.Val.I64 == math.MinInt64 {
				return query.Value{}, false
			}
			return query.Int64Value(-lit.Val.I64), true
		case query.KindFloat64:
			return query.Float64Value(-lit.Val.F64), true
		default:
			return query.Value{}, false
		}
	case *ParamExpr:
		if x == nil || x.Index < 0 || x.Index >= len(params) {
			return query.Value{}, false
		}
		p := params[x.Index]
		if p.IsVec {
			return query.Value{}, false
		}
		return p.Val, true
	default:
		return query.Value{}, false
	}
}

// evalValuesList materializes a VALUES (...), (...) list as a memTable with
// default column names column1, column2, ... using exact-size unpooled slabs
// (safe for ordinary SELECT / CTE / derived-table queries that do not release
// pooled slabs).
func (ec *extendedExecCtx) evalValuesList(stmt *SelectStmt, outer *outerScope) (*memTable, error) {
	return ec.evalValuesListWithPool(stmt, outer, false)
}

// evalValuesListPooled materializes a VALUES list backed by a budget-checked
// pooled []query.Value slab. Callers MUST guarantee releaseOwnedSlab() runs
// once the returned memTable's rows are no longer referenced (e.g. evalMultiDMLJoin).
func (ec *extendedExecCtx) evalValuesListPooled(stmt *SelectStmt, outer *outerScope) (*memTable, error) {
	return ec.evalValuesListWithPool(stmt, outer, true)
}

func (ec *extendedExecCtx) evalValuesListWithPool(stmt *SelectStmt, outer *outerScope, usePool bool) (*memTable, error) {
	return ec.evalValuesListWithOptions(stmt, outer, usePool, "", nil)
}

func (ec *extendedExecCtx) evalValuesListWithOptions(stmt *SelectStmt, outer *outerScope, usePool bool, alias string, colAliases []string) (*memTable, error) {
	if len(stmt.Values) == 0 {
		return nil, fmt.Errorf("%w: VALUES requires at least one row", ErrSyntax)
	}
	numCols := len(stmt.Values[0])
	if len(colAliases) > numCols {
		return nil, fmt.Errorf("%w: table %q has %d columns available but %d columns specified", ErrSyntax, alias, numCols, len(colAliases))
	}
	cols := make([]string, numCols)
	for i := range cols {
		if i < len(colAliases) {
			cols[i] = colAliases[i]
		} else if i < len(defaultValuesColNames) {
			cols[i] = defaultValuesColNames[i]
		} else {
			cols[i] = fmt.Sprintf("column%d", i+1)
		}
	}
	dbName := DatabaseNameFromContext(ec.ctx)
	var tbl *memTable
	if alias != "" {
		tbl = newAliasedMemTable(cols, alias, "")
	} else {
		tbl = newMemTable(cols)
	}
	tbl.databaseName = dbName
	numRows := len(stmt.Values)
	var rowsHandle *[][]query.Value
	if usePool && numRows > 0 {
		tbl.rows, rowsHandle = getPooledMemTableRows(numRows)
	} else {
		tbl.rows = make([][]query.Value, 0, numRows)
	}
	var (
		slab       []query.Value
		slabHandle *pooledValuesSlab
	)
	if usePool {
		slab, slabHandle = acquireValuesSlabForBudget(ec.budget, numRows, numCols)
	} else if ec.budget.canPreallocValuesSlab(numRows, numCols) {
		slab = make([]query.Value, numRows*numCols)
	}
	defer func() {
		if slabHandle != nil {
			putPooledValuesSlab(slabHandle)
		}
		if rowsHandle != nil {
			putPooledMemTableRows(rowsHandle)
		}
	}()
	const (
		valuesColDecodedJSON     uint8 = 1
		valuesColSerializedJSONB uint8 = 2
		valuesColOther           uint8 = 4
	)
	var colMaskBuf [8]uint8
	var colMask []uint8
	if numCols <= len(colMaskBuf) {
		colMask = colMaskBuf[:numCols]
	} else {
		colMask = make([]uint8, numCols)
	}
	var decodedStringRows [][]int
	var emptyTbl *memTable
	for rIdx, row := range stmt.Values {
		if len(row) != numCols {
			return nil, fmt.Errorf("%w: VALUES lists must all be the same length", ErrSyntax)
		}
		var out []query.Value
		if slab != nil {
			base := rIdx * numCols
			out = slab[base : base+numCols : base+numCols]
		} else {
			out = make([]query.Value, numCols)
		}
		for i, e := range row {
			if val, ok := evalSimpleValuesScalar(e, ec.params); ok {
				out[i] = val
				if !val.IsNullOrMissing() {
					colMask[i] |= valuesColOther
				}
				continue
			}
			if emptyTbl == nil {
				emptyTbl = newMemTable(nil)
				emptyTbl.catalogCtx = ec.ctx
				emptyTbl.databaseName = dbName
			}
			re, err := ec.resolveSubqueriesInExpr(e, outer, emptyTbl)
			if err != nil {
				return nil, err
			}
			if exprHasIdent(re) {
				return nil, fmt.Errorf("%w: VALUES expressions cannot reference columns", ErrUnsupportedSQL)
			}
			if exprHasMixedJSON(re, nil) {
				evalSub := func(sub Expr) (query.Value, error) {
					subCE, sErr := compileMemExpr(sub, emptyTbl, ec.params)
					if sErr != nil {
						return query.Value{}, sErr
					}
					return subCE.eval(nil)
				}
				v, isDec, err := evalExprWithJSONProvenance(re, nil, evalSub)
				if err != nil {
					return nil, err
				}
				if v.Kind == query.KindString && isDec {
					if quoted, mErr := json.Marshal(v.AsString()); mErr == nil {
						v = query.StringValue(string(quoted))
					}
				}
				out[i] = v
				if !v.IsNullOrMissing() {
					colMask[i] |= valuesColSerializedJSONB
				}
				continue
			}
			ce, err := compileMemExpr(re, emptyTbl, ec.params)
			if err != nil {
				return nil, err
			}
			if out[i], err = ce.eval(nil); err != nil {
				return nil, err
			}
			if !out[i].IsNullOrMissing() {
				if exprIsJSON(re, nil) {
					colMask[i] |= valuesColDecodedJSON
					if out[i].Kind == query.KindString {
						if decodedStringRows == nil {
							decodedStringRows = make([][]int, numCols)
						}
						decodedStringRows[i] = append(decodedStringRows[i], rIdx)
					}
				} else if classifySQLJSONBExpr(re, nil) == sqlJSONBYes {
					colMask[i] |= valuesColSerializedJSONB
				} else {
					colMask[i] |= valuesColOther
				}
			}
		}
		if ec.budget != nil {
			if err := ec.budget.addBytes(estimateRowBytes(out)); err != nil {
				if slabHandle != nil && slabHandle.slackBytes > 0 && errors.Is(err, query.ErrMemoryLimitExceeded) && ec.budget.used-slabHandle.slackBytes <= ec.budget.limit {
					// Pooling rounded up to a larger size class whose unused slack
					// tipped a tight budget over the limit even though the exact
					// rows fit: detach to an exact-size unpooled slab and refund slack.
					exactSlab := make([]query.Value, numRows*numCols)
					copied := (rIdx + 1) * numCols
					copy(exactSlab[:copied], slab[:copied])
					for k := range tbl.rows {
						base := k * numCols
						tbl.rows[k] = exactSlab[base : base+numCols : base+numCols]
					}
					base := rIdx * numCols
					out = exactSlab[base : base+numCols : base+numCols]
					putPooledValuesSlab(slabHandle)
					slabHandle = nil
					slab = exactSlab
				} else {
					return nil, err
				}
			}
		}
		tbl.rows = append(tbl.rows, out)
	}
	rowsDetached := false
	for i, mask := range colMask {
		switch {
		case mask == valuesColDecodedJSON:
			markAsPGArrayCol(&tbl.decodedJSONCols, i)
			markAsPGArrayCol(&tbl.asJSONBCols, i)
		case mask == valuesColSerializedJSONB:
			markAsPGArrayCol(&tbl.asJSONBCols, i)
		case mask&valuesColDecodedJSON != 0 && (mask&valuesColSerializedJSONB != 0 || allNonNullValidJSONStringsExcept(tbl.rows, i, decodedStringRowsForCol(decodedStringRows, i))):
			if i < len(decodedStringRows) && len(decodedStringRows[i]) > 0 {
				var nextRows [][]query.Value
				for _, ri := range decodedStringRows[i] {
					if ri < 0 || ri >= len(tbl.rows) || i >= len(tbl.rows[ri]) || tbl.rows[ri][i].Kind != query.KindString {
						continue
					}
					quoted, mErr := json.Marshal(tbl.rows[ri][i].AsString())
					if mErr != nil {
						continue
					}
					if nextRows == nil {
						nextRows = make([][]query.Value, len(tbl.rows))
						copy(nextRows, tbl.rows)
						rowsDetached = true
					}
					rowCopy := slices.Clone(tbl.rows[ri])
					rowCopy[i] = query.StringValue(string(quoted))
					nextRows[ri] = rowCopy
				}
				if nextRows != nil {
					tbl.rows = nextRows
				}
			}
			markAsPGArrayCol(&tbl.asJSONBCols, i)
		}
	}
	tbl.pooledSlab = slabHandle
	slabHandle = nil
	if rowsDetached && rowsHandle != nil {
		putPooledMemTableRows(rowsHandle)
		rowsHandle = nil
	} else {
		tbl.pooledRows = rowsHandle
		rowsHandle = nil
	}
	return tbl, nil
}

func memDerivedSourceJSONExpr(tbl *memTable, source string) (*query.Expr, bool) {
	if tbl == nil {
		return nil, false
	}
	type colEntry struct {
		name string
		slot int
	}
	var entries []colEntry
	if source != "" {
		for rc, slot := range tbl.qualIndex {
			if rc.source != source || slot < 0 || slot >= len(tbl.columns) {
				continue
			}
			if tbl.isSyntheticRawDocCol(slot) {
				continue
			}
			entries = append(entries, colEntry{name: rc.field, slot: slot})
		}
		sort.Slice(entries, func(i, j int) bool {
			if entries[i].slot != entries[j].slot {
				return entries[i].slot < entries[j].slot
			}
			return entries[i].name < entries[j].name
		})
	} else {
		for i, name := range tbl.columns {
			if tbl.isSyntheticRawDocCol(i) || (i < len(tbl.hidden) && tbl.hidden[i]) {
				continue
			}
			entries = append(entries, colEntry{name: name, slot: i})
		}
	}
	if len(entries) == 0 {
		return nil, false
	}
	args := make([]*query.Expr, 0, len(entries)*2)
	shapes := make([]jsonbBuildValShape, 0, len(entries))
	for _, e := range entries {
		args = append(args, query.Lit(query.StringValue(e.name)), query.Field(fmt.Sprintf("__slot_%d", e.slot)))
		shape := jsonbBuildValShape{}
		if tbl.isJSONB(e.slot) {
			shape.typ = SQLType{Kind: SQLTypeJSONB}
		} else if e.slot < len(tbl.asPGArrayCols) && tbl.asPGArrayCols[e.slot] {
			shape.typ = SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeJSONB, ArrayDims: 1}
		}
		shapes = append(shapes, shape)
	}
	return query.CallCustom("__MEM_ROW_JSON", func(v []query.Value) (query.Value, error) {
		return evalJSONBBuildObjectShaped(v, shapes, query.DefaultMaxMemoryBytes)
	}, args...), true
}

func unnestPathIdent(u *UnnestClause) *IdentExpr {
	if u == nil {
		return nil
	}
	if u.PathIdent != nil && len(u.PathIdent.Parts) > 0 {
		return u.PathIdent
	}
	return &IdentExpr{Parts: strings.Split(u.Path, ".")}
}

func init() {
	// subquery.go sorts lexicographically after stream_outer_groupby_hook.go,
	// so wrap tryEvalStreamingOuterGroupByHook here to guarantee the streaming
	// outer GROUP BY planner never bypasses an active spilled CTE shadowing a
	// physical collection of the same name.
	if base := tryEvalStreamingOuterGroupByHook; base != nil {
		tryEvalStreamingOuterGroupByHook = func(ec *extendedExecCtx, stmt *SelectStmt, outer *outerScope, zeroRowMode bool, rnHint *rowNumberTopKHint) (*memTable, bool, error) {
			if ec != nil && ec.stmtTreeReferencesSpilledCTE(stmt) {
				return nil, false, nil
			}
			return base(ec, stmt, outer, zeroRowMode, rnHint)
		}
	}
}
