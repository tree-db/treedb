package query

import (
	"math/bits"
	"sync"

	"treedb.dev/collections"
)

// Bounded power-of-2 bucketed pool for per-part dictionary match LUTs ([]uint8).
// Buckets span [256 B .. 8 MiB] so multi-column queries with mixed dictionary
// sizes reuse exact-tier buffers without cross-size thrashing, while oversized
// dictionaries (> 8 MiB) bypass the pool so giant dicts never inflate retained
// memory. Every pooled buffer is zeroed before reuse, and callers release
// buffers only after all workers reading them have completed.
const (
	minPooledColumnarLUTShift = 8  // 256 B
	maxPooledColumnarLUTShift = 23 // 8 MiB
	minPooledColumnarLUTCap   = 1 << minPooledColumnarLUTShift
	maxPooledColumnarLUTCap   = 1 << maxPooledColumnarLUTShift
	numColumnarLUTPoolBuckets = maxPooledColumnarLUTShift - minPooledColumnarLUTShift + 1

	// columnarIntInSmallMax is the maximum unique element count for inline
	// small-list integer IN / NOT IN evaluation (avoiding Go map hashing per row).
	columnarIntInSmallMax = 16
)

type columnarLUTBuf struct {
	b []uint8
}

var columnarLUTPools [numColumnarLUTPoolBuckets]sync.Pool

func acquireColumnarLUT(n int, maxCap int64) []uint8 {
	if n <= 0 {
		return nil
	}
	if n > maxPooledColumnarLUTCap {
		return make([]uint8, n)
	}
	k := 0
	if n > minPooledColumnarLUTCap {
		k = bits.Len(uint(n-1)) - minPooledColumnarLUTShift
	}
	bucketCap := minPooledColumnarLUTCap << k
	if maxCap > 0 && int64(bucketCap) > maxCap {
		// Tight memory budget: avoid power-of-2 rounding pushing capacity over maxCap.
		return make([]uint8, n)
	}
	if p := columnarLUTPools[k].Get(); p != nil {
		h := p.(*columnarLUTBuf)
		b := h.b
		if cap(b) >= n && (maxCap <= 0 || int64(cap(b)) <= maxCap) {
			b = b[:n]
			clear(b)
			return b
		}
		columnarLUTPools[k].Put(h)
		if maxCap > 0 && int64(bucketCap) > maxCap {
			return make([]uint8, n)
		}
	}
	return make([]uint8, n, bucketCap)
}

func releaseColumnarLUT(b []uint8) {
	c := cap(b)
	// Only pool exact power-of-two bucket capacities so tight-budget exact-sized
	// allocations never pollute a lower bucket and bounce capped requests.
	if c < minPooledColumnarLUTCap || c > maxPooledColumnarLUTCap || c&(c-1) != 0 {
		return
	}
	k := bits.TrailingZeros(uint(c)) - minPooledColumnarLUTShift
	if k < 0 || k >= numColumnarLUTPoolBuckets {
		return
	}
	columnarLUTPools[k].Put(&columnarLUTBuf{b: b[:0]})
}

type columnarFastPredKind uint8

const (
	colPredIntEq columnarFastPredKind = iota + 1
	colPredIntNeq
	colPredIntLt
	colPredIntLte
	colPredIntGt
	colPredIntGte
	colPredIntIn
	colPredDictLike
	colPredDictMultiLike
	colPredDictEq
	colPredDictNeq
	colPredDictLt
	colPredDictLte
	colPredDictGt
	colPredDictGte
	colPredDictIn
	colPredIsNull
	colPredIsNotNull
)

// columnarFastPred is a compiled single-column predicate that can execute
// directly on a ProjectedColumnBatch (compressed-domain int64 / dictionary-LUT)
// before materializing row tuples or calling EvalBool.
type columnarFastPred struct {
	slotIdx          int
	zonePredIdx      int // 0=unbound, >0 => ZonePredicates[zonePredIdx-1], <0 => no matching zone pred
	kind             columnarFastPredKind
	intVal           int64
	intSet           map[int64]struct{}
	intSmall         [columnarIntInSmallMax]int64
	intSmallLen      uint8
	strVal           []byte
	strSet           map[string]struct{}
	likeFast         likeFastKind
	likeNeedle       []byte
	likePattern      []byte
	prefilterLiteral []byte
	ac               *ahoCorasickMatcher
	acNeedles        [][]byte
	caseInsensitive  bool
	negated          bool
}

func (p *columnarFastPred) intInContains(x int64) bool {
	if n := p.intSmallLen; n > 0 {
		for i := uint8(0); i < n; i++ {
			if p.intSmall[i] == x {
				return true
			}
		}
		return false
	}
	_, ok := p.intSet[x]
	return ok
}

// columnarPredSelectivityScore returns an estimated selectivity score in [1, 99]
// (lower = more selective) for ordering infallible AND-conjuncts. Non-zero
// high-cardinality integer equalities run ahead of low-selectivity flags (= 0,
// <> 0), IN lists, broad ranges, and IS NOT NULL, while dictionary predicates
// use measured per-part LUT hit ratios when available.
func columnarPredSelectivityScore(p *columnarFastPred, dictHits, dictLen int, isLightEmpty bool) int {
	if isDictPredKind(p.kind) {
		if isLightEmpty {
			if p.kind == colPredDictEq {
				return 6
			}
			return 90
		}
		if dictLen > 0 && dictHits >= 0 {
			score := 2 + (dictHits*100)/dictLen
			if score > 99 {
				score = 99
			}
			return score
		}
		return 50
	}
	switch p.kind {
	case colPredIntEq:
		if p.intVal > 65535 || p.intVal < -65535 {
			return 1
		}
		if p.intVal != 0 && p.intVal != 1 {
			return 3
		}
		if p.intVal == 1 {
			return 8
		}
		return 25
	case colPredIsNull:
		return 10
	case colPredIntIn:
		if p.negated {
			return 88
		}
		n := int(p.intSmallLen)
		if n == 0 {
			n = len(p.intSet)
		}
		if n <= 1 {
			return 4
		}
		if n <= 8 {
			return 14
		}
		if n <= 16 {
			return 18
		}
		return 22
	case colPredIntLt, colPredIntLte, colPredIntGt, colPredIntGte:
		return 35
	case colPredIntNeq:
		return 85
	case colPredIsNotNull:
		return 95
	default:
		return 50
	}
}

// sortColumnarPredOrder stably sorts order in ascending selectivity score
// (most selective first) using a zero-allocation insertion sort.
func sortColumnarPredOrder(order []int, scores []int) {
	for i := 1; i < len(order); i++ {
		k := order[i]
		ks := scores[i]
		j := i - 1
		for j >= 0 && scores[j] > ks {
			order[j+1] = order[j]
			scores[j+1] = scores[j]
			j--
		}
		order[j+1] = k
		scores[j+1] = ks
	}
}

func evalIntInPredFirstRange(
	vals []int64,
	col *collections.ProjectedColumnSlice,
	p *columnarFastPred,
	vis []bool,
	nullable bool,
	start, end int,
	out []int,
) []int {
	neg := p.negated
	switch n := p.intSmallLen; n {
	case 1:
		v0 := p.intSmall[0]
		if !nullable && vis == nil {
			if !neg {
				for r := start; r < end; r++ {
					if vals[r] == v0 {
						out = append(out, r)
					}
				}
			} else {
				for r := start; r < end; r++ {
					if vals[r] != v0 {
						out = append(out, r)
					}
				}
			}
			return out
		}
		for r := start; r < end; r++ {
			if (vis != nil && !vis[r]) || (nullable && columnarRowIsNullOrMissing(col, r)) {
				continue
			}
			if (vals[r] == v0) != neg {
				out = append(out, r)
			}
		}
		return out
	case 2:
		v0, v1 := p.intSmall[0], p.intSmall[1]
		if !nullable && vis == nil {
			if !neg {
				for r := start; r < end; r++ {
					x := vals[r]
					if x == v0 || x == v1 {
						out = append(out, r)
					}
				}
			} else {
				for r := start; r < end; r++ {
					x := vals[r]
					if x != v0 && x != v1 {
						out = append(out, r)
					}
				}
			}
			return out
		}
		for r := start; r < end; r++ {
			if (vis != nil && !vis[r]) || (nullable && columnarRowIsNullOrMissing(col, r)) {
				continue
			}
			x := vals[r]
			if (x == v0 || x == v1) != neg {
				out = append(out, r)
			}
		}
		return out
	case 3:
		v0, v1, v2 := p.intSmall[0], p.intSmall[1], p.intSmall[2]
		if !nullable && vis == nil {
			for r := start; r < end; r++ {
				x := vals[r]
				if (x == v0 || x == v1 || x == v2) != neg {
					out = append(out, r)
				}
			}
			return out
		}
		for r := start; r < end; r++ {
			if (vis != nil && !vis[r]) || (nullable && columnarRowIsNullOrMissing(col, r)) {
				continue
			}
			x := vals[r]
			if (x == v0 || x == v1 || x == v2) != neg {
				out = append(out, r)
			}
		}
		return out
	case 4:
		v0, v1, v2, v3 := p.intSmall[0], p.intSmall[1], p.intSmall[2], p.intSmall[3]
		if !nullable && vis == nil {
			for r := start; r < end; r++ {
				x := vals[r]
				if (x == v0 || x == v1 || x == v2 || x == v3) != neg {
					out = append(out, r)
				}
			}
			return out
		}
		for r := start; r < end; r++ {
			if (vis != nil && !vis[r]) || (nullable && columnarRowIsNullOrMissing(col, r)) {
				continue
			}
			x := vals[r]
			if (x == v0 || x == v1 || x == v2 || x == v3) != neg {
				out = append(out, r)
			}
		}
		return out
	default:
		if n > 0 {
			small := p.intSmall[:n]
			if !nullable && vis == nil {
				for r := start; r < end; r++ {
					x := vals[r]
					found := false
					for _, sv := range small {
						if x == sv {
							found = true
							break
						}
					}
					if found != neg {
						out = append(out, r)
					}
				}
				return out
			}
			for r := start; r < end; r++ {
				if (vis != nil && !vis[r]) || (nullable && columnarRowIsNullOrMissing(col, r)) {
					continue
				}
				x := vals[r]
				found := false
				for _, sv := range small {
					if x == sv {
						found = true
						break
					}
				}
				if found != neg {
					out = append(out, r)
				}
			}
			return out
		}
	}
	set := p.intSet
	if !nullable && vis == nil {
		for r := start; r < end; r++ {
			if _, ok := set[vals[r]]; ok != neg {
				out = append(out, r)
			}
		}
		return out
	}
	for r := start; r < end; r++ {
		if (vis != nil && !vis[r]) || (nullable && columnarRowIsNullOrMissing(col, r)) {
			continue
		}
		if _, ok := set[vals[r]]; ok != neg {
			out = append(out, r)
		}
	}
	return out
}

func evalIntInPredRefine(
	vals []int64,
	col *collections.ProjectedColumnSlice,
	p *columnarFastPred,
	nullable bool,
	out []int,
) int {
	neg := p.negated
	w := 0
	switch n := p.intSmallLen; n {
	case 1:
		v0 := p.intSmall[0]
		for _, r := range out {
			if nullable && columnarRowIsNullOrMissing(col, r) {
				continue
			}
			if (vals[r] == v0) != neg {
				out[w] = r
				w++
			}
		}
		return w
	case 2:
		v0, v1 := p.intSmall[0], p.intSmall[1]
		for _, r := range out {
			if nullable && columnarRowIsNullOrMissing(col, r) {
				continue
			}
			x := vals[r]
			if (x == v0 || x == v1) != neg {
				out[w] = r
				w++
			}
		}
		return w
	case 3:
		v0, v1, v2 := p.intSmall[0], p.intSmall[1], p.intSmall[2]
		for _, r := range out {
			if nullable && columnarRowIsNullOrMissing(col, r) {
				continue
			}
			x := vals[r]
			if (x == v0 || x == v1 || x == v2) != neg {
				out[w] = r
				w++
			}
		}
		return w
	case 4:
		v0, v1, v2, v3 := p.intSmall[0], p.intSmall[1], p.intSmall[2], p.intSmall[3]
		for _, r := range out {
			if nullable && columnarRowIsNullOrMissing(col, r) {
				continue
			}
			x := vals[r]
			if (x == v0 || x == v1 || x == v2 || x == v3) != neg {
				out[w] = r
				w++
			}
		}
		return w
	default:
		if n > 0 {
			small := p.intSmall[:n]
			for _, r := range out {
				if nullable && columnarRowIsNullOrMissing(col, r) {
					continue
				}
				x := vals[r]
				found := false
				for _, sv := range small {
					if x == sv {
						found = true
						break
					}
				}
				if found != neg {
					out[w] = r
					w++
				}
			}
			return w
		}
	}
	set := p.intSet
	for _, r := range out {
		if nullable && columnarRowIsNullOrMissing(col, r) {
			continue
		}
		if _, ok := set[vals[r]]; ok != neg {
			out[w] = r
			w++
		}
	}
	return w
}

func rangeHasIntInPredSingle(
	vals []int64,
	col *collections.ProjectedColumnSlice,
	p *columnarFastPred,
	vis []bool,
	nullable bool,
	start, end int,
) bool {
	neg := p.negated
	switch n := p.intSmallLen; n {
	case 1:
		v0 := p.intSmall[0]
		if !nullable && vis == nil {
			for _, x := range vals[start:end] {
				if (x == v0) != neg {
					return true
				}
			}
			return false
		}
		for r := start; r < end; r++ {
			if (vis != nil && !vis[r]) || (nullable && columnarRowIsNullOrMissing(col, r)) {
				continue
			}
			if (vals[r] == v0) != neg {
				return true
			}
		}
		return false
	case 2:
		v0, v1 := p.intSmall[0], p.intSmall[1]
		if !nullable && vis == nil {
			for _, x := range vals[start:end] {
				if (x == v0 || x == v1) != neg {
					return true
				}
			}
			return false
		}
		for r := start; r < end; r++ {
			if (vis != nil && !vis[r]) || (nullable && columnarRowIsNullOrMissing(col, r)) {
				continue
			}
			x := vals[r]
			if (x == v0 || x == v1) != neg {
				return true
			}
		}
		return false
	case 3:
		v0, v1, v2 := p.intSmall[0], p.intSmall[1], p.intSmall[2]
		if !nullable && vis == nil {
			for _, x := range vals[start:end] {
				if (x == v0 || x == v1 || x == v2) != neg {
					return true
				}
			}
			return false
		}
		for r := start; r < end; r++ {
			if (vis != nil && !vis[r]) || (nullable && columnarRowIsNullOrMissing(col, r)) {
				continue
			}
			x := vals[r]
			if (x == v0 || x == v1 || x == v2) != neg {
				return true
			}
		}
		return false
	case 4:
		v0, v1, v2, v3 := p.intSmall[0], p.intSmall[1], p.intSmall[2], p.intSmall[3]
		if !nullable && vis == nil {
			for _, x := range vals[start:end] {
				if (x == v0 || x == v1 || x == v2 || x == v3) != neg {
					return true
				}
			}
			return false
		}
		for r := start; r < end; r++ {
			if (vis != nil && !vis[r]) || (nullable && columnarRowIsNullOrMissing(col, r)) {
				continue
			}
			x := vals[r]
			if (x == v0 || x == v1 || x == v2 || x == v3) != neg {
				return true
			}
		}
		return false
	default:
		if n > 0 {
			small := p.intSmall[:n]
			if !nullable && vis == nil {
				for _, x := range vals[start:end] {
					found := false
					for _, sv := range small {
						if x == sv {
							found = true
							break
						}
					}
					if found != neg {
						return true
					}
				}
				return false
			}
			for r := start; r < end; r++ {
				if (vis != nil && !vis[r]) || (nullable && columnarRowIsNullOrMissing(col, r)) {
					continue
				}
				x := vals[r]
				found := false
				for _, sv := range small {
					if x == sv {
						found = true
						break
					}
				}
				if found != neg {
					return true
				}
			}
			return false
		}
	}
	set := p.intSet
	if !nullable && vis == nil {
		for _, x := range vals[start:end] {
			if _, ok := set[x]; ok != neg {
				return true
			}
		}
		return false
	}
	for r := start; r < end; r++ {
		if (vis != nil && !vis[r]) || (nullable && columnarRowIsNullOrMissing(col, r)) {
			continue
		}
		if _, ok := set[vals[r]]; ok != neg {
			return true
		}
	}
	return false
}

func countIntInPredSingle(
	vals []int64,
	col *collections.ProjectedColumnSlice,
	p *columnarFastPred,
	vis []bool,
	nullable bool,
	n int,
) int64 {
	neg := p.negated
	var cnt int64
	switch sn := p.intSmallLen; sn {
	case 1:
		v0 := p.intSmall[0]
		if !nullable && vis == nil {
			for _, x := range vals[:n] {
				if (x == v0) != neg {
					cnt++
				}
			}
			return cnt
		}
		for r := 0; r < n; r++ {
			if (vis != nil && !vis[r]) || (nullable && columnarRowIsNullOrMissing(col, r)) {
				continue
			}
			if (vals[r] == v0) != neg {
				cnt++
			}
		}
		return cnt
	case 2:
		v0, v1 := p.intSmall[0], p.intSmall[1]
		if !nullable && vis == nil {
			for _, x := range vals[:n] {
				if (x == v0 || x == v1) != neg {
					cnt++
				}
			}
			return cnt
		}
		for r := 0; r < n; r++ {
			if (vis != nil && !vis[r]) || (nullable && columnarRowIsNullOrMissing(col, r)) {
				continue
			}
			x := vals[r]
			if (x == v0 || x == v1) != neg {
				cnt++
			}
		}
		return cnt
	case 3:
		v0, v1, v2 := p.intSmall[0], p.intSmall[1], p.intSmall[2]
		if !nullable && vis == nil {
			for _, x := range vals[:n] {
				if (x == v0 || x == v1 || x == v2) != neg {
					cnt++
				}
			}
			return cnt
		}
		for r := 0; r < n; r++ {
			if (vis != nil && !vis[r]) || (nullable && columnarRowIsNullOrMissing(col, r)) {
				continue
			}
			x := vals[r]
			if (x == v0 || x == v1 || x == v2) != neg {
				cnt++
			}
		}
		return cnt
	case 4:
		v0, v1, v2, v3 := p.intSmall[0], p.intSmall[1], p.intSmall[2], p.intSmall[3]
		if !nullable && vis == nil {
			for _, x := range vals[:n] {
				if (x == v0 || x == v1 || x == v2 || x == v3) != neg {
					cnt++
				}
			}
			return cnt
		}
		for r := 0; r < n; r++ {
			if (vis != nil && !vis[r]) || (nullable && columnarRowIsNullOrMissing(col, r)) {
				continue
			}
			x := vals[r]
			if (x == v0 || x == v1 || x == v2 || x == v3) != neg {
				cnt++
			}
		}
		return cnt
	default:
		if sn > 0 {
			small := p.intSmall[:sn]
			if !nullable && vis == nil {
				for _, x := range vals[:n] {
					found := false
					for _, sv := range small {
						if x == sv {
							found = true
							break
						}
					}
					if found != neg {
						cnt++
					}
				}
				return cnt
			}
			for r := 0; r < n; r++ {
				if (vis != nil && !vis[r]) || (nullable && columnarRowIsNullOrMissing(col, r)) {
					continue
				}
				x := vals[r]
				found := false
				for _, sv := range small {
					if x == sv {
						found = true
						break
					}
				}
				if found != neg {
					cnt++
				}
			}
			return cnt
		}
	}
	set := p.intSet
	if !nullable && vis == nil {
		for _, x := range vals[:n] {
			if _, ok := set[x]; ok != neg {
				cnt++
			}
		}
		return cnt
	}
	for r := 0; r < n; r++ {
		if (vis != nil && !vis[r]) || (nullable && columnarRowIsNullOrMissing(col, r)) {
			continue
		}
		if _, ok := set[vals[r]]; ok != neg {
			cnt++
		}
	}
	return cnt
}

func isNullPredKind(k columnarFastPredKind) bool {
	return k == colPredIsNull || k == colPredIsNotNull
}

// columnarColumnHasNoNulls reports whether col is guaranteed to contain zero
// NULL/Missing values across [0, n) without consulting per-row bitmaps or
// dictionary code bounds.
func columnarColumnHasNoNulls(col *collections.ProjectedColumnSlice, n int) bool {
	if col.Valid != nil || col.Missing != nil {
		return false
	}
	switch col.Kind {
	case collections.ProjectedColumnInt64:
		return len(col.Int64s) >= n
	case collections.ProjectedColumnFloat64:
		return len(col.Float64s) >= n
	case collections.ProjectedColumnBool:
		return len(col.Bools) >= n
	case collections.ProjectedColumnBytes:
		return len(col.Bytes) >= n
	case collections.ProjectedColumnString:
		if col.DictBytes == nil && len(col.DictOffsets) <= 1 && col.Dict == nil {
			return len(col.Strings) >= n
		}
		return false
	default:
		return false
	}
}

// columnarColumnNeedsFullNullCheck reports whether determining NULL/Missing for
// a row in col must check dictionary code bounds or backing-slice lengths in
// addition to Valid/Missing bitmaps (matching fillTupleFromColumnBatch).
func columnarColumnNeedsFullNullCheck(col *collections.ProjectedColumnSlice, n int) bool {
	switch col.Kind {
	case collections.ProjectedColumnInt64:
		return len(col.Int64s) < n
	case collections.ProjectedColumnFloat64:
		return len(col.Float64s) < n
	case collections.ProjectedColumnBool:
		return len(col.Bools) < n
	case collections.ProjectedColumnBytes:
		return len(col.Bytes) < n
	case collections.ProjectedColumnString:
		if col.DictBytes != nil || len(col.DictOffsets) > 1 || col.Dict != nil {
			return true
		}
		return len(col.Strings) < n
	default:
		return true
	}
}

// columnarRowIsNullOrMissingFull reports whether row r of col materializes to
// KindNull or KindMissing in fillTupleFromColumnBatch.
func columnarRowIsNullOrMissingFull(col *collections.ProjectedColumnSlice, r int) bool {
	if (col.Missing != nil && col.Missing[r]) || (col.Valid != nil && !col.Valid[r]) {
		return true
	}
	switch col.Kind {
	case collections.ProjectedColumnInt64:
		return r >= len(col.Int64s)
	case collections.ProjectedColumnFloat64:
		return r >= len(col.Float64s)
	case collections.ProjectedColumnBool:
		return r >= len(col.Bools)
	case collections.ProjectedColumnBytes:
		return r >= len(col.Bytes)
	case collections.ProjectedColumnString:
		if col.DictBytes != nil {
			code, ok := colDictCodeAt(col, r)
			return !ok || code < 0 || int(code) >= len(col.DictBytes)
		}
		if len(col.DictOffsets) > 1 {
			code, ok := colDictCodeAt(col, r)
			return !ok || code < 0 || int(code)+1 >= len(col.DictOffsets)
		}
		if col.Dict != nil {
			code, ok := colDictCodeAt(col, r)
			return !ok || code < 0 || int(code) >= len(col.Dict)
		}
		return r >= len(col.Strings)
	default:
		return true
	}
}

func columnarNullPredRowMatches(col *collections.ProjectedColumnSlice, r int, isNotNull bool, fullCheck bool) bool {
	var isNull bool
	if fullCheck {
		isNull = columnarRowIsNullOrMissingFull(col, r)
	} else {
		isNull = columnarRowIsNullOrMissing(col, r)
	}
	if isNotNull {
		return !isNull
	}
	return isNull
}

// evalResidualExprs evaluates a slice of residual AND-conjunct expressions on a
// materialized row tuple, returning true iff every conjunct evaluates truthy.
func evalResidualExprs(residual []*CompiledExpr, tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (bool, error) {
	for _, re := range residual {
		ok, err := re.EvalBool(tuple, meta, arena, semantics)
		if err != nil {
			return false, err
		}
		if !ok {
			return false, nil
		}
	}
	return true, nil
}

// compileColumnarFastFilterSplit extracts every top-level AND conjunct that
// compiles into a columnarFastPred and returns any remaining conjuncts as
// residual EvalBool expressions.
func compileColumnarFastFilterSplit(ce *CompiledExpr) (pushed []columnarFastPred, residual []*CompiledExpr) {
	if ce == nil {
		return nil, nil
	}
	var walk func(e *CompiledExpr)
	walk = func(e *CompiledExpr) {
		if e == nil {
			return
		}
		if e.kind == ExprBinary && e.binOp == OpAnd {
			walk(e.left)
			walk(e.right)
			return
		}
		if pred, ok := compileColumnarFastPredConjunct(e); ok {
			pushed = append(pushed, pred)
			return
		}
		residual = append(residual, e)
	}
	walk(ce)
	return pushed, residual
}

func compileColumnarFastPredConjunct(e *CompiledExpr) (columnarFastPred, bool) {
	if e == nil {
		return columnarFastPred{}, false
	}
	if e.kind == ExprUnary && (e.unOp == OpIsNull || e.unOp == OpIsNotNull) &&
		e.child != nil && e.child.kind == ExprFieldRef && e.child.slotIdx >= 0 && len(e.child.subPath) == 0 {
		k := colPredIsNull
		if e.unOp == OpIsNotNull {
			k = colPredIsNotNull
		}
		return columnarFastPred{
			slotIdx: e.child.slotIdx,
			kind:    k,
		}, true
	}
	if e.kind == ExprInList && !e.inHasNull && !e.matchArrayElem && len(e.inList) > 0 && e.child != nil && e.child.kind == ExprFieldRef && e.child.slotIdx >= 0 && len(e.child.subPath) == 0 {
		allInt := true
		allStr := true
		for _, v := range e.inList {
			if v.Kind != KindInt64 {
				allInt = false
			}
			if v.Kind != KindString {
				allStr = false
			}
		}
		if allInt {
			set := make(map[int64]struct{}, len(e.inList))
			var small [columnarIntInSmallMax]int64
			smallLen := 0
			for _, v := range e.inList {
				if _, dup := set[v.I64]; !dup {
					set[v.I64] = struct{}{}
					if smallLen < columnarIntInSmallMax {
						small[smallLen] = v.I64
					}
					smallLen++
				}
			}
			pred := columnarFastPred{
				slotIdx: e.child.slotIdx,
				kind:    colPredIntIn,
				intSet:  set,
				negated: e.negated,
			}
			if smallLen <= columnarIntInSmallMax {
				pred.intSmall = small
				pred.intSmallLen = uint8(smallLen)
			}
			return pred, true
		}
		if allStr {
			set := make(map[string]struct{}, len(e.inList))
			for _, v := range e.inList {
				set[v.AsString()] = struct{}{}
			}
			return columnarFastPred{
				slotIdx: e.child.slotIdx,
				kind:    colPredDictIn,
				strSet:  set,
				negated: e.negated,
			}, true
		}
	}
	if e.kind == ExprBinary && e.binOp == OpOr {
		if slot, needles, ok := extractOrContainsLike(e); ok {
			var ac *ahoCorasickMatcher
			if len(needles) >= ahoCorasickNeedleThreshold {
				ac = compileAhoCorasick(needles)
			}
			return columnarFastPred{
				slotIdx:   slot,
				kind:      colPredDictMultiLike,
				ac:        ac,
				acNeedles: needles,
			}, true
		}
	}
	if e.kind == ExprLike && e.child != nil && e.child.kind == ExprFieldRef && e.child.slotIdx >= 0 && len(e.child.subPath) == 0 {
		pred := columnarFastPred{
			slotIdx:         e.child.slotIdx,
			kind:            colPredDictLike,
			likeFast:        e.likeFast,
			likeNeedle:      e.likeNeedle,
			likePattern:     e.patternBytes,
			caseInsensitive: e.caseInsensitive,
			negated:         e.negated,
		}
		if !pred.caseInsensitive && pred.likeFast == likeFastGeneral {
			if lit := extractLongestLikeLiteral(pred.likePattern); len(lit) >= 2 {
				pred.prefilterLiteral = lit
			}
		}
		return pred, true
	}
	if e.kind == ExprBinary && e.left != nil && e.right != nil {
		var slot int
		var lit Value
		var op BinaryOp
		if e.left.kind == ExprFieldRef && e.left.slotIdx >= 0 && len(e.left.subPath) == 0 && e.right.kind == ExprLiteral {
			slot = e.left.slotIdx
			lit = e.right.lit
			op = e.binOp
		} else if e.right.kind == ExprFieldRef && e.right.slotIdx >= 0 && len(e.right.subPath) == 0 && e.left.kind == ExprLiteral {
			slot = e.right.slotIdx
			lit = e.left.lit
			op = flipZoneBinOp(e.binOp)
		} else {
			return columnarFastPred{}, false
		}
		if lit.Kind == KindInt64 {
			var k columnarFastPredKind
			switch op {
			case OpEq:
				k = colPredIntEq
			case OpNeq:
				k = colPredIntNeq
			case OpLt:
				k = colPredIntLt
			case OpLte:
				k = colPredIntLte
			case OpGt:
				k = colPredIntGt
			case OpGte:
				k = colPredIntGte
			default:
				return columnarFastPred{}, false
			}
			return columnarFastPred{
				slotIdx: slot,
				kind:    k,
				intVal:  lit.I64,
			}, true
		}
		if lit.Kind == KindString {
			var k columnarFastPredKind
			switch op {
			case OpEq:
				k = colPredDictEq
			case OpNeq:
				k = colPredDictNeq
			case OpLt:
				k = colPredDictLt
			case OpLte:
				k = colPredDictLte
			case OpGt:
				k = colPredDictGt
			case OpGte:
				k = colPredDictGte
			default:
				return columnarFastPred{}, false
			}
			return columnarFastPred{
				slotIdx: slot,
				kind:    k,
				strVal:  lit.Bytes,
			}, true
		}
	}
	return columnarFastPred{}, false
}

// compileColumnarFastFilter compiles an AND-conjunction of simple int64
// comparisons, dictionary-string LIKE/EQ/NEQ predicates, and single-column
// IS NULL / IS NOT NULL predicates into a flat slice of columnarFastPreds.
// Returns (preds, true) only when the entire filter is covered (zero residual);
// otherwise returns (nil, false) to use EvalBool.
func compileColumnarFastFilter(ce *CompiledExpr) ([]columnarFastPred, bool) {
	if ce == nil {
		return nil, false
	}
	pushed, residual := compileColumnarFastFilterSplit(ce)
	if len(residual) != 0 || len(pushed) == 0 {
		return nil, false
	}
	return pushed, true
}

func compiledExprHasDictRangePred(ce *CompiledExpr) bool {
	if ce == nil {
		return false
	}
	if ce.kind == ExprBinary {
		if ce.binOp == OpAnd {
			return compiledExprHasDictRangePred(ce.left) || compiledExprHasDictRangePred(ce.right)
		}
		switch ce.binOp {
		case OpLt, OpLte, OpGt, OpGte:
			if ce.left != nil && ce.right != nil {
				if (ce.left.kind == ExprFieldRef && ce.right.kind == ExprLiteral && ce.right.lit.Kind == KindString) ||
					(ce.right.kind == ExprFieldRef && ce.left.kind == ExprLiteral && ce.left.lit.Kind == KindString) {
					return true
				}
			}
		}
	}
	return false
}

// canEvalColumnarDictRangePreds reports whether every string-literal range
// predicate (<, <=, >, >=) in cp.filterExpr targets a schema-validated string
// column under SQL null semantics (and when requireDict is true, a dictionary-
// encoded string column so per-part dictionary LUT evaluation succeeds without
// triggering a wasted flat-string fallback scan).
func (cp *CompiledPlan) canEvalColumnarDictRangePreds(requireDict bool) bool {
	if !compiledExprHasDictRangePred(cp.filterExpr) {
		return true
	}
	if cb1b17ForceDisable.Load() || cp.opts.NullSemantics != NullSemanticsSQL || cp.col == nil || len(cp.columnarFields) == 0 {
		return false
	}
	cachedLayout, err := cp.col.CachedTypedStorageLayout()
	if err != nil || cachedLayout == nil || !cachedLayout.Layout.Enabled || len(cachedLayout.Layout.Fields) == 0 {
		return false
	}
	nCols := len(cp.columnarFields)
	var walk func(e *CompiledExpr) bool
	walk = func(e *CompiledExpr) bool {
		if e == nil {
			return true
		}
		if e.kind == ExprBinary {
			if e.binOp == OpAnd {
				return walk(e.left) && walk(e.right)
			}
			switch e.binOp {
			case OpLt, OpLte, OpGt, OpGte:
				if e.left != nil && e.right != nil {
					slot := -1
					hasFieldStrCmp := false
					if e.left.kind == ExprFieldRef && e.right.kind == ExprLiteral && e.right.lit.Kind == KindString {
						hasFieldStrCmp = true
						if len(e.left.subPath) == 0 {
							slot = e.left.slotIdx
						}
					} else if e.right.kind == ExprFieldRef && e.left.kind == ExprLiteral && e.left.lit.Kind == KindString {
						hasFieldStrCmp = true
						if len(e.right.subPath) == 0 {
							slot = e.right.slotIdx
						}
					}
					if hasFieldStrCmp {
						if slot < 0 || slot >= nCols {
							return false
						}
						f, ok := cachedLayout.FieldByNameOrPath(cp.columnarFields[slot])
						if !ok && slot < len(cp.projectedFields) {
							f, ok = cachedLayout.FieldByNameOrPath(cp.projectedFields[slot])
						}
						if !ok || f.Owner != collections.TypedStorageOwnerColumnPart || f.ValueType != collections.ColumnStoreValueString {
							return false
						}
						if requireDict && !f.Dictionary {
							return false
						}
					}
				}
			}
		}
		return true
	}
	return walk(cp.filterExpr)
}

func normalizeZonePredOp(op collections.ColumnZoneOp, neg bool) (collections.ColumnZoneOp, bool) {
	if !neg {
		return op, false
	}
	switch op {
	case collections.ColumnZoneOpEq:
		return collections.ColumnZoneOpNeq, false
	case collections.ColumnZoneOpNeq:
		return collections.ColumnZoneOpEq, false
	case collections.ColumnZoneOpLt:
		return collections.ColumnZoneOpGte, false
	case collections.ColumnZoneOpLte:
		return collections.ColumnZoneOpGt, false
	case collections.ColumnZoneOpGt:
		return collections.ColumnZoneOpLte, false
	case collections.ColumnZoneOpGte:
		return collections.ColumnZoneOpLt, false
	default:
		return op, true
	}
}

// fastPredMatchesZonePred reports whether an always-true proof on zp implies
// fast predicate p on column colName is guaranteed TRUE for every row.
func fastPredMatchesZonePred(p *columnarFastPred, colName string, zp *collections.ColumnZonePredicate) bool {
	if p == nil || zp == nil || colName == "" || zp.Column != colName {
		return false
	}
	op, neg := normalizeZonePredOp(zp.Op, zp.Negated)
	switch p.kind {
	case colPredIntEq:
		return !zp.IsString && !neg && op == collections.ColumnZoneOpEq && zp.IntVal == p.intVal
	case colPredIntNeq:
		return !zp.IsString && !neg && op == collections.ColumnZoneOpNeq && zp.IntVal == p.intVal
	case colPredIntLt:
		return !zp.IsString && !neg && op == collections.ColumnZoneOpLt && zp.IntVal == p.intVal
	case colPredIntLte:
		return !zp.IsString && !neg && op == collections.ColumnZoneOpLte && zp.IntVal == p.intVal
	case colPredIntGt:
		return !zp.IsString && !neg && op == collections.ColumnZoneOpGt && zp.IntVal == p.intVal
	case colPredIntGte:
		return !zp.IsString && !neg && op == collections.ColumnZoneOpGte && zp.IntVal == p.intVal
	case colPredIntIn:
		if zp.IsString || op != collections.ColumnZoneOpIn || neg != p.negated {
			return false
		}
		if !p.negated {
			if len(zp.IntSet) == 0 || len(zp.IntSet) > len(p.intSet) {
				return false
			}
			for _, v := range zp.IntSet {
				if _, ok := p.intSet[v]; !ok {
					return false
				}
			}
			return true
		}
		if len(p.intSet) > len(zp.IntSet) {
			return false
		}
		for v := range p.intSet {
			found := false
			for _, zv := range zp.IntSet {
				if zv == v {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		}
		return true
	case colPredDictEq:
		return zp.IsString && !neg && op == collections.ColumnZoneOpEq && zp.StrVal == string(p.strVal)
	case colPredDictNeq:
		return zp.IsString && !neg && op == collections.ColumnZoneOpNeq && zp.StrVal == string(p.strVal)
	case colPredDictLt:
		return zp.IsString && !neg && op == collections.ColumnZoneOpLt && zp.StrVal == string(p.strVal)
	case colPredDictLte:
		return zp.IsString && !neg && op == collections.ColumnZoneOpLte && zp.StrVal == string(p.strVal)
	case colPredDictGt:
		return zp.IsString && !neg && op == collections.ColumnZoneOpGt && zp.StrVal == string(p.strVal)
	case colPredDictGte:
		return zp.IsString && !neg && op == collections.ColumnZoneOpGte && zp.StrVal == string(p.strVal)
	case colPredDictIn:
		if !zp.IsString || op != collections.ColumnZoneOpIn || neg != p.negated {
			return false
		}
		if !p.negated {
			if len(zp.StrSet) == 0 || len(zp.StrSet) > len(p.strSet) {
				return false
			}
			for _, s := range zp.StrSet {
				if _, ok := p.strSet[s]; !ok {
					return false
				}
			}
			return true
		}
		if len(p.strSet) > len(zp.StrSet) {
			return false
		}
		for s := range p.strSet {
			found := false
			for _, zs := range zp.StrSet {
				if zs == s {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// bindColumnarFastPredsToZone binds each fast-filter predicate to its matching
// index in zonePreds for O(1) AlwaysTrueZoneMask checks during batch execution.
func bindColumnarFastPredsToZone(preds []columnarFastPred, scanCols []string, zonePreds []collections.ColumnZonePredicate) {
	if len(preds) == 0 {
		return
	}
	if len(zonePreds) == 0 {
		for i := range preds {
			preds[i].zonePredIdx = -1
		}
		return
	}
	for i := range preds {
		slot := preds[i].slotIdx
		if slot < 0 || slot >= len(scanCols) {
			preds[i].zonePredIdx = -1
			continue
		}
		colName := scanCols[slot]
		bound := -1
		for z := range zonePreds {
			if fastPredMatchesZonePred(&preds[i], colName, &zonePreds[z]) {
				bound = z + 1
				break
			}
		}
		preds[i].zonePredIdx = bound
	}
}

// fastPredAlwaysTrue reports whether p is proven guaranteed TRUE for every row
// in batch by batch.AlwaysTrueZoneMask / batch.AlwaysTrueZonePreds.
func fastPredAlwaysTrue(batch *collections.ProjectedColumnBatch, p *columnarFastPred, semantics NullSemantics) bool {
	if batch == nil || p == nil || semantics != NullSemanticsSQL {
		return false
	}
	if batch.AlwaysTrueZoneMask == 0 && len(batch.AlwaysTrueZonePreds) == 0 {
		return false
	}
	if p.zonePredIdx > 0 {
		return batch.IsZonePredicateAlwaysTrue(p.zonePredIdx - 1)
	}
	if p.zonePredIdx < 0 {
		return false
	}
	// Unbound predicate (e.g., caller did not bind zonePredIdx): match against
	// set always-true bits on batch.ZonePredicates using batch.Columns[slot].Name.
	if p.slotIdx < 0 || p.slotIdx >= len(batch.Columns) || len(batch.ZonePredicates) == 0 {
		return false
	}
	colName := batch.Columns[p.slotIdx].Name
	if colName == "" {
		return false
	}
	mask := batch.AlwaysTrueZoneMask
	for mask != 0 {
		z := bits.TrailingZeros64(mask)
		mask &= mask - 1
		if z < len(batch.ZonePredicates) && fastPredMatchesZonePred(p, colName, &batch.ZonePredicates[z]) {
			return true
		}
	}
	for z := 64; z < len(batch.AlwaysTrueZonePreds) && z < len(batch.ZonePredicates); z++ {
		if batch.AlwaysTrueZonePreds[z] && fastPredMatchesZonePred(p, colName, &batch.ZonePredicates[z]) {
			return true
		}
	}
	return false
}

// allColumnarFastPredsAlwaysTrue reports whether every predicate in preds is
// guaranteed TRUE for every row in batch by zone metadata.
func allColumnarFastPredsAlwaysTrue(batch *collections.ProjectedColumnBatch, preds []columnarFastPred, semantics NullSemantics) bool {
	if len(preds) == 0 || batch == nil || semantics != NullSemanticsSQL {
		return false
	}
	if batch.AlwaysTrueZoneMask == 0 && len(batch.AlwaysTrueZonePreds) == 0 {
		return false
	}
	for i := range preds {
		if !fastPredAlwaysTrue(batch, &preds[i], semantics) {
			return false
		}
	}
	return true
}

func fillAllVisibleRowIndices(batch *collections.ProjectedColumnBatch, dstRows []int) []int {
	n := batch.Rows
	out := dstRows[:0]
	if n <= 0 {
		return out
	}
	if cap(out) < n {
		out = make([]int, 0, n)
	}
	vis := batch.Visible
	if vis == nil {
		out = out[:n]
		for r := 0; r < n; r++ {
			out[r] = r
		}
		return out
	}
	for r := 0; r < n; r++ {
		if vis[r] {
			out = append(out, r)
		}
	}
	return out
}

// evalColumnarFastFilterMask evaluates preds directly over batch's typed slices
// and dictionary LUTs, writing passing row indices into dstRows. Returns
// (dstRows, true) when all predicates matched fast-path column types, or
// (nil, false) to fall back to per-row EvalBool.
func columnarRowIsNullOrMissing(col *collections.ProjectedColumnSlice, r int) bool {
	return (col.Missing != nil && col.Missing[r]) || (col.Valid != nil && !col.Valid[r])
}

func evalColumnarFastFilterMask(
	batch *collections.ProjectedColumnBatch,
	preds []columnarFastPred,
	dstRows []int,
	lutScratch *[]uint8,
	semantics NullSemantics,
) ([]int, bool) {
	n := batch.Rows
	if n == 0 {
		return dstRows[:0], true
	}
	// Collect active (not guaranteed always-true) predicate indices and verify
	// their column types.
	var activeStack [16]int
	var active []int
	if len(preds) <= len(activeStack) {
		active = activeStack[:0]
	} else {
		active = make([]int, 0, len(preds))
	}
	for i := range preds {
		p := &preds[i]
		if p.slotIdx < 0 || p.slotIdx >= len(batch.Columns) {
			return nil, false
		}
		if fastPredAlwaysTrue(batch, p, semantics) {
			continue
		}
		col := &batch.Columns[p.slotIdx]
		if !isNullPredKind(p.kind) && (col.Valid != nil || col.Missing != nil) && semantics != NullSemanticsSQL {
			return nil, false
		}
		switch p.kind {
		case colPredIsNull, colPredIsNotNull:
			if (col.Valid != nil && len(col.Valid) < n) || (col.Missing != nil && len(col.Missing) < n) {
				return nil, false
			}
		case colPredIntEq, colPredIntNeq, colPredIntLt, colPredIntLte, colPredIntGt, colPredIntGte, colPredIntIn:
			if col.Kind != collections.ProjectedColumnInt64 || len(col.Int64s) != n {
				return nil, false
			}
		case colPredDictLike, colPredDictMultiLike, colPredDictEq, colPredDictNeq, colPredDictLt, colPredDictLte, colPredDictGt, colPredDictGte, colPredDictIn:
			if isLightDictEmptyPred(col, p) {
				if !isDictColumnCodeReady(col, n) {
					return nil, false
				}
				if p.kind == colPredDictEq && col.DictEmptyCode < 0 {
					return dstRows[:0], true
				}
				if p.kind == colPredDictNeq && col.DictEmptyCode < 0 && col.Valid == nil && col.Missing == nil {
					continue
				}
			} else if !isDictStringColumn(col, n) {
				return nil, false
			}
		}
		active = append(active, i)
	}
	if len(active) == 0 {
		return fillAllVisibleRowIndices(batch, dstRows), true
	}

	// Build per-predicate dictionary match LUTs once per part (O(dict_size) instead of O(rows)).
	// Score every active predicate by selectivity and sort active stably so
	// high-selectivity predicates (non-zero int equalities, tight dict LUTs)
	// prune rows before low-selectivity flags, IN lists, and ranges.
	var lutsStack [16][]uint8
	var luts [][]uint8
	if len(preds) <= len(lutsStack) {
		luts = lutsStack[:len(preds)]
	} else {
		luts = make([][]uint8, len(preds))
	}
	var scoresStack [16]int
	var scores []int
	if len(active) <= len(scoresStack) {
		scores = scoresStack[:len(active)]
	} else {
		scores = make([]int, len(active))
	}
	var pooledLUTsStack [8][]uint8
	pooledLUTs := pooledLUTsStack[:0]
	defer func() {
		for _, b := range pooledLUTs {
			releaseColumnarLUT(b)
		}
	}()
	usedScratch := false
	for pos, i := range active {
		p := &preds[i]
		if isDictPredKind(p.kind) {
			col := &batch.Columns[p.slotIdx]
			if isLightDictEmptyPred(col, p) {
				scores[pos] = columnarPredSelectivityScore(p, 0, 0, true)
			} else {
				dictLen := dictColumnLen(col)
				if dictLen == 0 {
					return dstRows[:0], true
				}
				var lut []uint8
				if !usedScratch && lutScratch != nil {
					if cap(*lutScratch) < dictLen {
						releaseColumnarLUT(*lutScratch)
						*lutScratch = acquireColumnarLUT(dictLen, 0)
					} else {
						*lutScratch = (*lutScratch)[:dictLen]
					}
					lut = *lutScratch
					usedScratch = true
				} else {
					lut = acquireColumnarLUT(dictLen, 0)
					pooledLUTs = append(pooledLUTs, lut)
				}
				hits := buildDictPredLUT(col, p, lut)
				if hits == 0 {
					// No dictionary code matches (and NULL/Missing cannot match under
					// NullSemanticsSQL, guaranteed above when nullable), so the entire
					// conjunction is impossible for this batch.
					return dstRows[:0], true
				}
				luts[i] = lut
				scores[pos] = columnarPredSelectivityScore(p, hits, dictLen, false)
			}
		} else {
			if p.kind == colPredIsNull && columnarColumnHasNoNulls(&batch.Columns[p.slotIdx], n) {
				return dstRows[:0], true
			}
			scores[pos] = columnarPredSelectivityScore(p, 0, 0, false)
		}
	}
	if len(active) > 1 {
		sortColumnarPredOrder(active, scores)
	}

	out := dstRows[:0]
	vis := batch.Visible
	// Evaluate most selective active predicate to seed surviving rows, then refine by remaining predicates.
	p0Idx := active[0]
	p0 := &preds[p0Idx]
	col0 := &batch.Columns[p0.slotIdx]
	nullable0 := col0.Valid != nil || col0.Missing != nil
	switch p0.kind {
	case colPredIsNull, colPredIsNotNull:
		isNotNull := p0.kind == colPredIsNotNull
		if columnarColumnHasNoNulls(col0, n) {
			if isNotNull {
				out = fillAllVisibleRowIndices(batch, out)
			}
			break
		}
		fullCheck := columnarColumnNeedsFullNullCheck(col0, n)
		for r := 0; r < n; r++ {
			if (vis == nil || vis[r]) && columnarNullPredRowMatches(col0, r, isNotNull, fullCheck) {
				out = append(out, r)
			}
		}
	case colPredIntEq:
		v, vals := p0.intVal, col0.Int64s
		if !nullable0 && vis == nil {
			for r, x := range vals {
				if x == v {
					out = append(out, r)
				}
			}
		} else if !nullable0 {
			for r, x := range vals {
				if vis[r] && x == v {
					out = append(out, r)
				}
			}
		} else {
			for r, x := range vals {
				if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) && x == v {
					out = append(out, r)
				}
			}
		}
	case colPredIntNeq:
		v, vals := p0.intVal, col0.Int64s
		if !nullable0 && vis == nil {
			for r, x := range vals {
				if x != v {
					out = append(out, r)
				}
			}
		} else if !nullable0 {
			for r, x := range vals {
				if vis[r] && x != v {
					out = append(out, r)
				}
			}
		} else {
			for r, x := range vals {
				if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) && x != v {
					out = append(out, r)
				}
			}
		}
	case colPredIntLt:
		v, vals := p0.intVal, col0.Int64s
		if !nullable0 && vis == nil {
			for r, x := range vals {
				if x < v {
					out = append(out, r)
				}
			}
		} else if !nullable0 {
			for r, x := range vals {
				if vis[r] && x < v {
					out = append(out, r)
				}
			}
		} else {
			for r, x := range vals {
				if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) && x < v {
					out = append(out, r)
				}
			}
		}
	case colPredIntLte:
		v, vals := p0.intVal, col0.Int64s
		if !nullable0 && vis == nil {
			for r, x := range vals {
				if x <= v {
					out = append(out, r)
				}
			}
		} else if !nullable0 {
			for r, x := range vals {
				if vis[r] && x <= v {
					out = append(out, r)
				}
			}
		} else {
			for r, x := range vals {
				if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) && x <= v {
					out = append(out, r)
				}
			}
		}
	case colPredIntGt:
		v, vals := p0.intVal, col0.Int64s
		if !nullable0 && vis == nil {
			for r, x := range vals {
				if x > v {
					out = append(out, r)
				}
			}
		} else if !nullable0 {
			for r, x := range vals {
				if vis[r] && x > v {
					out = append(out, r)
				}
			}
		} else {
			for r, x := range vals {
				if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) && x > v {
					out = append(out, r)
				}
			}
		}
	case colPredIntGte:
		v, vals := p0.intVal, col0.Int64s
		if !nullable0 && vis == nil {
			for r, x := range vals {
				if x >= v {
					out = append(out, r)
				}
			}
		} else if !nullable0 {
			for r, x := range vals {
				if vis[r] && x >= v {
					out = append(out, r)
				}
			}
		} else {
			for r, x := range vals {
				if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) && x >= v {
					out = append(out, r)
				}
			}
		}
	case colPredIntIn:
		out = evalIntInPredFirstRange(col0.Int64s, col0, p0, vis, nullable0, 0, n, out)
	case colPredDictLike, colPredDictMultiLike, colPredDictEq, colPredDictNeq, colPredDictLt, colPredDictLte, colPredDictGt, colPredDictGte, colPredDictIn:
		lut := luts[p0Idx]
		if lut == nil && isLightDictEmptyPred(col0, p0) {
			isEq := p0.kind == colPredDictEq
			if codesU32 := col0.DictCodesU32; len(codesU32) == n {
				out = evalDictEmptyPredFirstRange(codesU32, col0, isEq, vis, nullable0, 0, n, out)
			} else {
				out = evalDictEmptyPredFirstRange(col0.DictCodes, col0, isEq, vis, nullable0, 0, n, out)
			}
			break
		}
		codes := col0.DictCodes
		lutLen := int64(len(lut))
		if !nullable0 && vis == nil {
			for r, c := range codes {
				if c >= 0 && c < lutLen && lut[c] != 0 {
					out = append(out, r)
				}
			}
		} else if !nullable0 {
			for r, c := range codes {
				if !vis[r] {
					continue
				}
				if c >= 0 && c < lutLen && lut[c] != 0 {
					out = append(out, r)
				}
			}
		} else {
			for r, c := range codes {
				if (vis != nil && !vis[r]) || columnarRowIsNullOrMissing(col0, r) {
					continue
				}
				if c >= 0 && c < lutLen && lut[c] != 0 {
					out = append(out, r)
				}
			}
		}
	}

	// Refine surviving rows by remaining active conjuncts in-place.
	for ai := 1; ai < len(active) && len(out) > 0; ai++ {
		pi := active[ai]
		p := &preds[pi]
		col := &batch.Columns[p.slotIdx]
		nullable := col.Valid != nil || col.Missing != nil
		w := 0
		switch p.kind {
		case colPredIsNull, colPredIsNotNull:
			isNotNull := p.kind == colPredIsNotNull
			if columnarColumnHasNoNulls(col, n) {
				if isNotNull {
					w = len(out)
				}
				break
			}
			fullCheck := columnarColumnNeedsFullNullCheck(col, n)
			for _, r := range out {
				if columnarNullPredRowMatches(col, r, isNotNull, fullCheck) {
					out[w] = r
					w++
				}
			}
		case colPredIntEq:
			v, vals := p.intVal, col.Int64s
			for _, r := range out {
				if (!nullable || !columnarRowIsNullOrMissing(col, r)) && vals[r] == v {
					out[w] = r
					w++
				}
			}
		case colPredIntNeq:
			v, vals := p.intVal, col.Int64s
			for _, r := range out {
				if (!nullable || !columnarRowIsNullOrMissing(col, r)) && vals[r] != v {
					out[w] = r
					w++
				}
			}
		case colPredIntLt:
			v, vals := p.intVal, col.Int64s
			for _, r := range out {
				if (!nullable || !columnarRowIsNullOrMissing(col, r)) && vals[r] < v {
					out[w] = r
					w++
				}
			}
		case colPredIntLte:
			v, vals := p.intVal, col.Int64s
			for _, r := range out {
				if (!nullable || !columnarRowIsNullOrMissing(col, r)) && vals[r] <= v {
					out[w] = r
					w++
				}
			}
		case colPredIntGt:
			v, vals := p.intVal, col.Int64s
			for _, r := range out {
				if (!nullable || !columnarRowIsNullOrMissing(col, r)) && vals[r] > v {
					out[w] = r
					w++
				}
			}
		case colPredIntGte:
			v, vals := p.intVal, col.Int64s
			for _, r := range out {
				if (!nullable || !columnarRowIsNullOrMissing(col, r)) && vals[r] >= v {
					out[w] = r
					w++
				}
			}
		case colPredIntIn:
			w = evalIntInPredRefine(col.Int64s, col, p, nullable, out)
		case colPredDictLike, colPredDictMultiLike, colPredDictEq, colPredDictNeq, colPredDictLt, colPredDictLte, colPredDictGt, colPredDictGte, colPredDictIn:
			lut := luts[pi]
			if lut == nil && isLightDictEmptyPred(col, p) {
				isEq := p.kind == colPredDictEq
				if codesU32 := col.DictCodesU32; len(codesU32) > 0 {
					w = evalDictEmptyPredRefine(codesU32, col, isEq, nullable, out)
				} else {
					w = evalDictEmptyPredRefine(col.DictCodes, col, isEq, nullable, out)
				}
				break
			}
			codes := col.DictCodes
			lutLen := int64(len(lut))
			for _, r := range out {
				if nullable && columnarRowIsNullOrMissing(col, r) {
					continue
				}
				c := codes[r]
				if c >= 0 && c < lutLen && lut[c] != 0 {
					out[w] = r
					w++
				}
			}
		}
		out = out[:w]
	}

	return out, true
}
