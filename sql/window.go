package sql

import (
	"container/heap"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"treedb.dev/collections"
	"treedb.dev/internal/queryspill"
	"treedb.dev/query"
)

// testCB1B4WindowSpillHook is an optional test-only observer fired when
// evalSingleWindow spills partitions via internal/queryspill.Store.
var testCB1B4WindowSpillHook atomic.Pointer[func(spilledBytes, spilledChunks int64)]

type cb1b4WindowKeyStore struct {
	tbl        *memTable
	numKeys    int
	slotIdx    []int // >= 0 when orderExprs[k].slotOnly (read tbl.rows[r][slot] in place)
	compOff    []int // index within flatComp stride when slotIdx[k] < 0
	compStride int
	flatComp   []query.Value // single 1D slice for non-slotOnly order keys (nil if all slotOnly)
}

func (ks *cb1b4WindowKeyStore) get(rowIdx, k int) query.Value {
	if sl := ks.slotIdx[k]; sl >= 0 {
		return ks.tbl.rows[rowIdx][sl]
	}
	return ks.flatComp[rowIdx*ks.compStride+ks.compOff[k]]
}

func (ks *cb1b4WindowKeyStore) equal(rowA, rowB int) bool {
	for k := 0; k < ks.numKeys; k++ {
		if !query.ValuesEqualForGroup(ks.get(rowA, k), ks.get(rowB, k), query.NullSemanticsSQL) {
			return false
		}
	}
	return true
}

// WindowFrameMode specifies the frame unit: RANGE, ROWS, or GROUPS.
type WindowFrameMode uint8

const (
	FrameModeRange WindowFrameMode = iota
	FrameModeRows
	FrameModeGroups
)

// WindowFrameBoundKind specifies a window frame start or end bound.
type WindowFrameBoundKind uint8

const (
	FrameBoundUnboundedPreceding WindowFrameBoundKind = iota
	FrameBoundOffsetPreceding
	FrameBoundCurrentRow
	FrameBoundOffsetFollowing
	FrameBoundUnboundedFollowing
)

// WindowFrameBound is a single start or end bound in a window frame clause.
type WindowFrameBound struct {
	Kind   WindowFrameBoundKind
	Offset Expr // non-nil only for OffsetPreceding / OffsetFollowing
}

// WindowFrameExclude specifies the frame exclusion mode.
type WindowFrameExclude uint8

const (
	FrameExcludeNoOthers WindowFrameExclude = iota
	FrameExcludeCurrentRow
	FrameExcludeGroup
	FrameExcludeTies
)

// WindowFrame represents {ROWS | RANGE | GROUPS} BETWEEN start AND end [EXCLUDE ...].
type WindowFrame struct {
	Mode    WindowFrameMode
	Start   WindowFrameBound
	End     WindowFrameBound
	Exclude WindowFrameExclude
}

// windowEvalPlan collects all WindowExpr occurrences in a SELECT/ORDER BY
// and maps them to collision-free synthetic column names (__win_0, __win_1, ...).
type windowEvalPlan struct {
	exprs     []*WindowExpr
	names     []string
	usedNames map[string]struct{}
	nextSeq   int
}

func newWindowEvalPlan(existingCols map[string]int) *windowEvalPlan {
	used := make(map[string]struct{}, len(existingCols))
	for name := range existingCols {
		used[name] = struct{}{}
	}
	return &windowEvalPlan{usedNames: used}
}

func (p *windowEvalPlan) reserveIdent(name string) {
	if name == "" {
		return
	}
	if p.usedNames == nil {
		p.usedNames = make(map[string]struct{})
	}
	p.usedNames[name] = struct{}{}
}

// reserveExprIdents records all user-referenced identifiers in e so that
// allocName never generates a synthetic window column name that collides with
// an unresolved user reference (e.g. SELECT __win_0, ROW_NUMBER() OVER ()).
func (p *windowEvalPlan) reserveExprIdents(e Expr) {
	if e == nil {
		return
	}
	switch n := e.(type) {
	case *IdentExpr:
		if len(n.Parts) > 0 {
			p.reserveIdent(strings.Join(n.Parts, "."))
			p.reserveIdent(n.Parts[0])
			p.reserveIdent(n.Parts[len(n.Parts)-1])
		}
	case *WindowExpr:
		p.reserveExprIdents(n.Func)
		if n.Over != nil {
			for _, pe := range n.Over.PartitionBy {
				p.reserveExprIdents(pe)
			}
			for _, ob := range n.Over.OrderBy {
				p.reserveExprIdents(ob.Expr)
			}
			if n.Over.Frame != nil {
				p.reserveExprIdents(n.Over.Frame.Start.Offset)
				p.reserveExprIdents(n.Over.Frame.End.Offset)
			}
		}
	case *BinaryExpr:
		p.reserveExprIdents(n.Left)
		p.reserveExprIdents(n.Right)
	case *UnaryExpr:
		p.reserveExprIdents(n.Child)
	case *BetweenExpr:
		p.reserveExprIdents(n.Child)
		p.reserveExprIdents(n.Low)
		p.reserveExprIdents(n.High)
	case *InExpr:
		p.reserveExprIdents(n.Child)
		for _, item := range n.List {
			p.reserveExprIdents(item)
		}
	case *LikeExpr:
		p.reserveExprIdents(n.Child)
		p.reserveExprIdents(n.Pattern)
	case *JSONPathExpr:
		p.reserveExprIdents(n.Target)
		if len(n.Path) > 0 {
			p.reserveIdent(n.Path[0])
		}
	case *FuncExpr:
		for _, a := range n.Args {
			p.reserveExprIdents(a)
		}
	case *CastExpr:
		p.reserveExprIdents(n.Expr)
	case *ArrayExpr:
		for _, elem := range n.Elements {
			p.reserveExprIdents(elem)
		}
	case *SubscriptExpr:
		p.reserveExprIdents(n.Target)
		p.reserveExprIdents(n.Index)
	case *CaseExpr:
		p.reserveExprIdents(n.Operand)
		p.reserveExprIdents(n.Else)
		for _, w := range n.Whens {
			p.reserveExprIdents(w.Cond)
			p.reserveExprIdents(w.Result)
		}
	case *resolvedInSubqueryExpr:
		p.reserveExprIdents(n.Child)
	case *resolvedExistsExpr:
		for _, oe := range n.OuterExprs {
			p.reserveExprIdents(oe)
		}
		for _, oe := range n.CmpOuterExprs {
			p.reserveExprIdents(oe)
		}
	case *resolvedScalarAggSubqueryExpr:
		for _, oe := range n.OuterExprs {
			p.reserveExprIdents(oe)
		}
	}
}

func (p *windowEvalPlan) allocName() string {
	for {
		cand := fmt.Sprintf("__win_%d", p.nextSeq)
		p.nextSeq++
		if p.usedNames != nil {
			if _, taken := p.usedNames[cand]; taken {
				continue
			}
			p.usedNames[cand] = struct{}{}
		}
		return cand
	}
}

func (p *windowEvalPlan) rewriteExpr(e Expr) Expr {
	if e == nil {
		return nil
	}
	switch n := e.(type) {
	case *WindowExpr:
		name := p.allocName()
		p.exprs = append(p.exprs, n)
		p.names = append(p.names, name)
		return &IdentExpr{Parts: []string{name}}
	case *BinaryExpr:
		l := p.rewriteExpr(n.Left)
		r := p.rewriteExpr(n.Right)
		if l == n.Left && r == n.Right {
			return n
		}
		return &BinaryExpr{Op: n.Op, Left: l, Right: r}
	case *UnaryExpr:
		ch := p.rewriteExpr(n.Child)
		if ch == n.Child {
			return n
		}
		return &UnaryExpr{Op: n.Op, Child: ch}
	case *BetweenExpr:
		ch := p.rewriteExpr(n.Child)
		lo := p.rewriteExpr(n.Low)
		hi := p.rewriteExpr(n.High)
		if ch == n.Child && lo == n.Low && hi == n.High {
			return n
		}
		return &BetweenExpr{Child: ch, Low: lo, High: hi, Negated: n.Negated}
	case *InExpr:
		ch := p.rewriteExpr(n.Child)
		changed := ch != n.Child
		list := make([]Expr, len(n.List))
		for i, item := range n.List {
			list[i] = p.rewriteExpr(item)
			if list[i] != item {
				changed = true
			}
		}
		if !changed {
			return n
		}
		return &InExpr{Child: ch, List: list, Negated: n.Negated}
	case *LikeExpr:
		ch := p.rewriteExpr(n.Child)
		pat := p.rewriteExpr(n.Pattern)
		if ch == n.Child && pat == n.Pattern {
			return n
		}
		return &LikeExpr{Child: ch, Pattern: pat, CaseInsensitive: n.CaseInsensitive, Negated: n.Negated}
	case *JSONPathExpr:
		t := p.rewriteExpr(n.Target)
		if t == n.Target {
			return n
		}
		return &JSONPathExpr{Target: t, Path: n.Path, AsText: n.AsText}
	case *FuncExpr:
		changed := false
		args := make([]Expr, len(n.Args))
		for i, a := range n.Args {
			args[i] = p.rewriteExpr(a)
			if args[i] != a {
				changed = true
			}
		}
		if !changed {
			return n
		}
		cp := *n
		cp.Args = args
		return &cp
	case *CastExpr:
		ch := p.rewriteExpr(n.Expr)
		if ch == n.Expr {
			return n
		}
		return &CastExpr{Expr: ch, TargetType: n.TargetType}
	case *ArrayExpr:
		changed := false
		elems := make([]Expr, len(n.Elements))
		for i, elem := range n.Elements {
			elems[i] = p.rewriteExpr(elem)
			if elems[i] != elem {
				changed = true
			}
		}
		if !changed {
			return n
		}
		return &ArrayExpr{Elements: elems}
	case *SubscriptExpr:
		t := p.rewriteExpr(n.Target)
		idx := p.rewriteExpr(n.Index)
		if t == n.Target && idx == n.Index {
			return n
		}
		return &SubscriptExpr{Target: t, Index: idx}
	case *CaseExpr:
		changed := false
		op := p.rewriteExpr(n.Operand)
		if op != n.Operand {
			changed = true
		}
		el := p.rewriteExpr(n.Else)
		if el != n.Else {
			changed = true
		}
		whens := make([]CaseWhen, len(n.Whens))
		for i, w := range n.Whens {
			c := p.rewriteExpr(w.Cond)
			r := p.rewriteExpr(w.Result)
			if c != w.Cond || r != w.Result {
				changed = true
			}
			whens[i] = CaseWhen{Cond: c, Result: r}
		}
		if !changed {
			return n
		}
		return &CaseExpr{Operand: op, Whens: whens, Else: el}
	case *resolvedInSubqueryExpr:
		ch := p.rewriteExpr(n.Child)
		if ch == n.Child {
			return n
		}
		cp := *n
		cp.Child = ch
		return &cp
	case *resolvedExistsExpr:
		changed := false
		outs := make([]Expr, len(n.OuterExprs))
		for i, oe := range n.OuterExprs {
			outs[i] = p.rewriteExpr(oe)
			if outs[i] != oe {
				changed = true
			}
		}
		var cmpOuts []Expr
		if len(n.CmpOuterExprs) > 0 {
			cmpOuts = make([]Expr, len(n.CmpOuterExprs))
			for i, oe := range n.CmpOuterExprs {
				cmpOuts[i] = p.rewriteExpr(oe)
				if cmpOuts[i] != oe {
					changed = true
				}
			}
		}
		if !changed {
			return n
		}
		cp := *n
		cp.OuterExprs = outs
		if len(n.CmpOuterExprs) > 0 {
			cp.CmpOuterExprs = cmpOuts
		}
		return &cp
	case *resolvedScalarAggSubqueryExpr:
		changed := false
		outs := make([]Expr, len(n.OuterExprs))
		for i, oe := range n.OuterExprs {
			outs[i] = p.rewriteExpr(oe)
			if outs[i] != oe {
				changed = true
			}
		}
		if !changed {
			return n
		}
		cp := *n
		cp.OuterExprs = outs
		return &cp
	default:
		return e
	}
}

func reserveMatrixBytes(budget *memBudget, rows int, perRowBytes int64) error {
	if budget == nil || budget.limit <= 0 || rows <= 0 || perRowBytes <= 0 {
		return nil
	}
	r64 := int64(rows)
	if r64 > math.MaxInt64/perRowBytes {
		return budget.addBytes(budget.limit + 1)
	}
	return budget.addBytes(r64 * perRowBytes)
}

// evalWindows evaluates every WindowExpr in plan over tbl and appends the
// resulting synthetic columns to tbl.
func evalWindows(tbl *memTable, plan *windowEvalPlan, params []ParamValue, budget *memBudget) error {
	if len(plan.exprs) == 0 {
		return nil
	}
	numRows := len(tbl.rows)

	// Reserve the cloned row backing storage (including capacity for all window
	// output slots) before allocating newRows so oversized window counts fail
	// closed against the memory budget.
	if numRows > 0 {
		totalSlots := int64(len(tbl.columns)) + int64(len(plan.exprs))
		perRowBytes := int64(24) + totalSlots*int64(unsafe.Sizeof(query.Value{}))
		if err := reserveMatrixBytes(budget, numRows, perRowBytes); err != nil {
			return err
		}
	}

	// Detach tbl.rows, tbl.columns, and tbl.colIndex from any shared CTE backing
	// arrays before appending synthetic window slots.
	newCols := make([]string, len(tbl.columns), len(tbl.columns)+len(plan.exprs))
	copy(newCols, tbl.columns)
	tbl.columns = newCols

	if len(tbl.asPGArrayCols) > 0 {
		newArrCols := make([]bool, len(tbl.asPGArrayCols), len(tbl.columns)+len(plan.exprs))
		copy(newArrCols, tbl.asPGArrayCols)
		tbl.asPGArrayCols = newArrCols
	}

	newColIdx := make(map[string]int, len(tbl.colIndex)+len(plan.exprs))
	for k, v := range tbl.colIndex {
		newColIdx[k] = v
	}
	tbl.colIndex = newColIdx

	newRows := make([][]query.Value, numRows)
	for r := 0; r < numRows; r++ {
		orig := tbl.rows[r]
		cloned := make([]query.Value, len(orig), len(orig)+len(plan.exprs))
		copy(cloned, orig)
		newRows[r] = cloned
	}
	tbl.rows = newRows

	for wIdx, we := range plan.exprs {
		colName := plan.names[wIdx]
		outVals, err := evalSingleWindow(tbl, we, params, budget)
		if err != nil {
			return err
		}
		if numRows > 0 {
			// Base 32-byte slot per row was reserved upfront; charge any variable-size payloads.
			var extra int64
			for _, v := range outVals {
				if b := estimateValueBytes(v) - 32; b > 0 {
					extra += b
				}
			}
			if extra > 0 {
				if err := budget.addBytes(extra); err != nil {
					return err
				}
			}
		}
		colIdx := len(tbl.columns)
		tbl.columns = append(tbl.columns, colName)
		tbl.colIndex[colName] = colIdx
		if exprProducesPGArray(we, func(id *IdentExpr) bool {
			if slot, subPath, ok := tbl.resolvePath(id.Path()); ok && subPath == "" {
				return tbl.isPGArray(slot)
			}
			return false
		}) {
			markAsPGArrayCol(&tbl.asPGArrayCols, colIdx)
		}
		for r := 0; r < numRows; r++ {
			tbl.rows[r] = append(tbl.rows[r], outVals[r])
		}
	}
	return nil
}

func evalSingleWindow(tbl *memTable, we *WindowExpr, params []ParamValue, budget *memBudget) ([]query.Value, error) {
	fn := we.Func
	over := we.Over

	// Validate function name and arity up front (even when input is empty).
	switch fn.Name {
	case "ROW_NUMBER", "RANK", "DENSE_RANK":
		if fn.Star || len(fn.Args) != 0 {
			return nil, fmt.Errorf("%w: %s() takes no arguments", ErrSyntax, fn.Name)
		}
	case "LAG", "LEAD":
		if fn.Star || len(fn.Args) < 1 || len(fn.Args) > 3 {
			return nil, fmt.Errorf("%w: %s requires 1 to 3 arguments", ErrSyntax, fn.Name)
		}
	case "FIRST_VALUE", "LAST_VALUE":
		if fn.Star || len(fn.Args) != 1 {
			return nil, fmt.Errorf("%w: %s requires 1 argument", ErrSyntax, fn.Name)
		}
	case "NTH_VALUE":
		if fn.Star || len(fn.Args) != 2 {
			return nil, fmt.Errorf("%w: NTH_VALUE requires 2 arguments", ErrSyntax)
		}
	case "COUNT":
		if !fn.Star && len(fn.Args) != 1 {
			return nil, fmt.Errorf("%w: COUNT requires 1 argument or *", ErrSyntax)
		}
		if fn.Distinct {
			return nil, fmt.Errorf("%w: COUNT(DISTINCT ...) is not supported as a window function", ErrUnsupportedSQL)
		}
	case "SUM", "AVG", "MIN", "MAX":
		if fn.Star || len(fn.Args) != 1 {
			return nil, fmt.Errorf("%w: %s requires 1 argument", ErrSyntax, fn.Name)
		}
		if fn.Distinct {
			return nil, fmt.Errorf("%w: %s(DISTINCT ...) is not supported as a window function", ErrUnsupportedSQL, fn.Name)
		}
	default:
		return nil, fmt.Errorf("%w: unsupported window function %s()", ErrUnsupportedSQL, fn.Name)
	}

	// Precompile PARTITION BY, ORDER BY, and argument expressions even on empty input.
	partExprs := make([]*compiledMemExpr, len(over.PartitionBy))
	for i, pe := range over.PartitionBy {
		ce, err := compileMemExpr(pe, tbl, params)
		if err != nil {
			return nil, err
		}
		partExprs[i] = ce
	}
	orderExprs := make([]*compiledMemExpr, len(over.OrderBy))
	for i, oe := range over.OrderBy {
		ce, err := compileMemExpr(oe.Expr, tbl, params)
		if err != nil {
			return nil, err
		}
		orderExprs[i] = ce
	}
	argExprs := make([]*compiledMemExpr, len(fn.Args))
	fnUpper := strings.ToUpper(fn.Name)
	normWinMixed := false
	switch fnUpper {
	case "FIRST_VALUE", "LAST_VALUE", "NTH_VALUE", "MIN", "MAX":
		normWinMixed = len(fn.Args) >= 1 && exprHasMixedJSON(fn.Args[0], tbl.isDecodedJSONIdent)
	case "LAG", "LEAD":
		normWinMixed = lagLeadHasMixedJSON(fn.Args, tbl.isDecodedJSONIdent)
	}
	for i, ae := range fn.Args {
		ce, err := compileMemExpr(ae, tbl, params)
		if err != nil {
			return nil, err
		}
		if normWinMixed && (i == 0 || (i == 2 && (fnUpper == "LAG" || fnUpper == "LEAD"))) {
			if exprHasMixedJSON(ae, tbl.isDecodedJSONIdent) || exprIsJSON(ae, tbl.isDecodedJSONIdent) {
				ce = compileMixedJSONNormalizedExpr(ae, tbl, params)
			}
		}
		argExprs[i] = ce
	}

	// Validate and precompile explicit window frame bounds (even on empty input).
	frame := over.Frame
	var startOffsetCE, endOffsetCE *compiledMemExpr
	hasRangeOff := false
	if frame != nil {
		if frame.Exclude != FrameExcludeNoOthers {
			return nil, fmt.Errorf("%w: window frame exclusion is not supported", ErrUnsupportedSQL)
		}
		if frame.Mode == FrameModeGroups && len(over.OrderBy) == 0 {
			return nil, fmt.Errorf("%w: GROUPS mode requires an ORDER BY clause", ErrSyntax)
		}
		hasRangeOff = frame.Mode == FrameModeRange &&
			(frame.Start.Kind == FrameBoundOffsetPreceding || frame.Start.Kind == FrameBoundOffsetFollowing ||
				frame.End.Kind == FrameBoundOffsetPreceding || frame.End.Kind == FrameBoundOffsetFollowing)
		if hasRangeOff {
			if len(over.OrderBy) == 0 {
				return nil, fmt.Errorf("%w: RANGE with offset PRECEDING/FOLLOWING requires an ORDER BY clause", ErrSyntax)
			}
			if len(over.OrderBy) > 1 {
				return nil, fmt.Errorf("%w: RANGE with offset PRECEDING/FOLLOWING requires exactly one ORDER BY column", ErrSyntax)
			}
		}
		if frame.Start.Offset != nil {
			ce, err := compileMemExpr(frame.Start.Offset, tbl, params)
			if err != nil {
				return nil, err
			}
			startOffsetCE = ce
		}
		if frame.End.Offset != nil {
			ce, err := compileMemExpr(frame.End.Offset, tbl, params)
			if err != nil {
				return nil, err
			}
			endOffsetCE = ce
		}
	}

	numRows := len(tbl.rows)
	if numRows == 0 {
		return nil, nil
	}
	if numRows > math.MaxInt32 {
		return nil, query.ErrMemoryLimitExceeded
	}
	if err := reserveMatrixBytes(budget, numRows, int64(unsafe.Sizeof(query.Value{}))); err != nil {
		return nil, err
	}
	results := make([]query.Value, numRows)

	// Defer evaluating computed ORDER BY keys and arg0 until AFTER partExprs
	// run so side-effecting sequence expressions (e.g. nextval in PARTITION BY
	// paired with currval in ORDER BY) observe the exact SQL evaluation order.
	hasOrder := len(orderExprs) > 0
	valSlotBytes := int64(unsafe.Sizeof(query.Value{}))
	var ks cb1b4WindowKeyStore
	ks.tbl = tbl
	ks.numKeys = len(orderExprs)
	if hasOrder {
		ks.slotIdx = make([]int, len(orderExprs))
		ks.compOff = make([]int, len(orderExprs))
		for i, ce := range orderExprs {
			if ce.slotOnly && ce.slotIdx >= 0 {
				ks.slotIdx[i] = ce.slotIdx
				ks.compOff[i] = -1
			} else {
				ks.slotIdx[i] = -1
				ks.compOff[i] = ks.compStride
				ks.compStride++
			}
		}
	}
	var (
		arg0Slot = -1
		arg0Vals []query.Value
	)
	if len(argExprs) >= 1 && argExprs[0].slotOnly && argExprs[0].slotIdx >= 0 {
		arg0Slot = argExprs[0].slotIdx
	}
	evalOrderAndArgs := func() error {
		if hasOrder {
			if ks.compStride > 0 {
				if err := reserveMatrixBytes(budget, numRows, int64(ks.compStride)*valSlotBytes); err != nil {
					return err
				}
				ks.flatComp = make([]query.Value, numRows*ks.compStride)
				for r := 0; r < numRows; r++ {
					base := r * ks.compStride
					var extraBytes int64
					for i, ce := range orderExprs {
						if ks.slotIdx[i] >= 0 {
							continue
						}
						v, err := ce.eval(tbl.rows[r])
						if err != nil {
							return err
						}
						ks.flatComp[base+ks.compOff[i]] = v
						if b := estimateValueBytes(v) - valSlotBytes; b > 0 {
							extraBytes += b
						}
					}
					if extraBytes > 0 {
						if err := budget.addBytes(extraBytes); err != nil {
							return err
						}
					}
				}
			} else if len(orderExprs) >= 16 {
				// Guard against high-arity slotOnly ORDER BY term lists (e.g. 20-128
				// repeated columns) exceeding the per-query budget while still avoiding
				// any heap allocation for low-arity queries such as q011.
				if err := reserveMatrixBytes(budget, numRows, 24+int64(len(orderExprs))*valSlotBytes); err != nil {
					return err
				}
			}
		}
		if len(argExprs) >= 1 && arg0Slot < 0 {
			if err := reserveMatrixBytes(budget, numRows, valSlotBytes); err != nil {
				return err
			}
			arg0Vals = make([]query.Value, numRows)
			for r := 0; r < numRows; r++ {
				v, err := argExprs[0].eval(tbl.rows[r])
				if err != nil {
					return err
				}
				if b := estimateValueBytes(v) - 32; b > 0 {
					if err := budget.addBytes(b); err != nil {
						return err
					}
				}
				arg0Vals[r] = v
			}
		}
		return nil
	}
	getArg0 := func(rowIdx int) query.Value {
		if arg0Slot >= 0 {
			return tbl.rows[rowIdx][arg0Slot]
		}
		return arg0Vals[rowIdx]
	}

	evalPartition := func(part []int32) error {
		// When RANGE has an offset over string-encoded timestamps, parse once and
		// sort/group/search chronologically so fractional seconds and timezones
		// match the binary search comparator.
		var partTS map[int32]time.Time
		if hasOrder && hasRangeOff && len(over.OrderBy) == 1 {
			allTS := true
			hasAnyNonNull := false
			cand := make(map[int32]time.Time, len(part))
			for _, rowIdx := range part {
				kv := ks.get(int(rowIdx), 0)
				if kv.IsNullOrMissing() {
					continue
				}
				hasAnyNonNull = true
				if kv.Kind != query.KindString {
					allTS = false
					break
				}
				t, ok := parseWindowTimestamp(kv.AsString())
				if !ok {
					allTS = false
					break
				}
				cand[rowIdx] = t
			}
			if allTS && hasAnyNonNull {
				partTS = cand
			}
		}

		if hasOrder && len(part) > 1 {
			if partTS != nil {
				ob := over.OrderBy[0]
				nullsLast := ob.NullsLast
				if !ob.HasNullsOrder {
					nullsLast = !ob.Desc
				}
				sort.SliceStable(part, func(i, j int) bool {
					ti, oki := partTS[part[i]]
					tj, okj := partTS[part[j]]
					if !oki && !okj {
						return false
					}
					if !oki {
						return !nullsLast
					}
					if !okj {
						return nullsLast
					}
					c := ti.Compare(tj)
					if ob.Desc {
						c = -c
					}
					return c < 0
				})
			} else {
				sort.SliceStable(part, func(i, j int) bool {
					ri, rj := int(part[i]), int(part[j])
					for k, ob := range over.OrderBy {
						nullsLast := ob.NullsLast
						if !ob.HasNullsOrder {
							nullsLast = !ob.Desc
						}
						cmp := query.CompareForSort(ks.get(ri, k), ks.get(rj, k), query.NullSemanticsSQL, ob.Desc, nullsLast)
						if cmp != 0 {
							return cmp < 0
						}
					}
					return false
				})
			}
		}

		// Compute peer groups [start, end) within this partition.
		// Without ORDER BY, the entire partition is one peer group (SQL RANGE semantics).
		var peers []windowPeerGroup
		if !hasOrder {
			peers = []windowPeerGroup{{start: 0, end: len(part)}}
		} else {
			start := 0
			for start < len(part) {
				end := start + 1
				for end < len(part) {
					if partTS != nil {
						ts, oks := partTS[part[start]]
						te, oke := partTS[part[end]]
						if oks != oke || (oks && !ts.Equal(te)) {
							break
						}
					} else if !ks.equal(int(part[start]), int(part[end])) {
						break
					}
					end++
				}
				peers = append(peers, windowPeerGroup{start: start, end: end})
				start = end
			}
		}

		// Map each row position in part to its peer group index when needed.
		var peerOf []int
		nonNullStart, nonNullEnd := 0, len(part)
		if frame != nil || fn.Name == "NTH_VALUE" {
			peerOf = make([]int, len(part))
			for gIdx, pg := range peers {
				for pos := pg.start; pos < pg.end; pos++ {
					peerOf[pos] = gIdx
				}
			}
			if frame != nil && frame.Mode == FrameModeRange && len(over.OrderBy) == 1 {
				for nonNullStart < nonNullEnd && ks.get(int(part[nonNullStart]), 0).IsNullOrMissing() {
					nonNullStart++
				}
				for nonNullEnd > nonNullStart && ks.get(int(part[nonNullEnd-1]), 0).IsNullOrMissing() {
					nonNullEnd--
				}
			}
		}

		switch fn.Name {
		case "ROW_NUMBER":
			for pos, rowIdx := range part {
				results[rowIdx] = query.Int64Value(int64(pos + 1))
			}

		case "RANK":
			for _, pg := range peers {
				val := query.Int64Value(int64(pg.start + 1))
				for pos := pg.start; pos < pg.end; pos++ {
					results[part[pos]] = val
				}
			}

		case "DENSE_RANK":
			for gIdx, pg := range peers {
				val := query.Int64Value(int64(gIdx + 1))
				for pos := pg.start; pos < pg.end; pos++ {
					results[part[pos]] = val
				}
			}

		case "LAG", "LEAD":
			isLead := fn.Name == "LEAD"
			for pos, rowIdx := range part {
				offset := 1
				if len(argExprs) >= 2 {
					ov, err := argExprs[1].eval(tbl.rows[rowIdx])
					if err != nil {
						return err
					}
					if ov.Kind != query.KindInt64 || ov.I64 < 0 {
						return fmt.Errorf("%w: %s offset must be a non-negative integer", ErrSyntax, fn.Name)
					}
					offset = int(ov.I64)
				}
				target := pos - offset
				if isLead {
					target = pos + offset
				}
				if target >= 0 && target < len(part) {
					results[rowIdx] = getArg0(int(part[target]))
				} else if len(argExprs) >= 3 {
					dv, err := argExprs[2].eval(tbl.rows[rowIdx])
					if err != nil {
						return err
					}
					results[rowIdx] = dv
				} else {
					results[rowIdx] = query.NullValue()
				}
			}

		case "FIRST_VALUE":
			if frame == nil {
				firstVal := getArg0(int(part[0]))
				for _, rowIdx := range part {
					results[rowIdx] = firstVal
				}
			} else {
				for pos, rowIdx := range part {
					fStart, fEnd, err := evalWindowFrameBounds(frame, pos, part, peers, peerOf, &ks, partTS, over, nonNullStart, nonNullEnd, tbl, startOffsetCE, endOffsetCE)
					if err != nil {
						return err
					}
					if fStart < fEnd {
						results[rowIdx] = getArg0(int(part[fStart]))
					} else {
						results[rowIdx] = query.NullValue()
					}
				}
			}

		case "LAST_VALUE":
			if frame == nil {
				for _, pg := range peers {
					lastVal := getArg0(int(part[pg.end-1]))
					for pos := pg.start; pos < pg.end; pos++ {
						results[part[pos]] = lastVal
					}
				}
			} else {
				for pos, rowIdx := range part {
					fStart, fEnd, err := evalWindowFrameBounds(frame, pos, part, peers, peerOf, &ks, partTS, over, nonNullStart, nonNullEnd, tbl, startOffsetCE, endOffsetCE)
					if err != nil {
						return err
					}
					if fStart < fEnd {
						results[rowIdx] = getArg0(int(part[fEnd-1]))
					} else {
						results[rowIdx] = query.NullValue()
					}
				}
			}

		case "NTH_VALUE":
			for pos, rowIdx := range part {
				nv, err := argExprs[1].eval(tbl.rows[rowIdx])
				if err != nil {
					return err
				}
				if nv.IsNullOrMissing() {
					results[rowIdx] = query.NullValue()
					continue
				}
				var n int64
				switch nv.Kind {
				case query.KindInt64:
					n = nv.I64
				case query.KindUint64:
					if nv.U64 > math.MaxInt64 {
						n = math.MaxInt64
					} else {
						n = int64(nv.U64)
					}
				default:
					return fmt.Errorf("%w: argument of nth_value must be an integer", ErrSyntax)
				}
				if n <= 0 {
					return fmt.Errorf("%w: argument of nth_value must be greater than zero", ErrSyntax)
				}
				var fStart, fEnd int
				if frame == nil {
					fStart, fEnd = 0, peers[peerOf[pos]].end
				} else {
					fStart, fEnd, err = evalWindowFrameBounds(frame, pos, part, peers, peerOf, &ks, partTS, over, nonNullStart, nonNullEnd, tbl, startOffsetCE, endOffsetCE)
					if err != nil {
						return err
					}
				}
				frameLen := int64(fEnd - fStart)
				if fStart < fEnd && n <= frameLen {
					results[rowIdx] = getArg0(int(part[fStart+int(n-1)]))
				} else {
					results[rowIdx] = query.NullValue()
				}
			}

		case "COUNT", "SUM", "AVG", "MIN", "MAX":
			if frame == nil || (frame.Mode != FrameModeRows && frame.Start.Kind == FrameBoundUnboundedPreceding && frame.End.Kind == FrameBoundCurrentRow) {
				var acc windowAggAcc
				acc.op = fn.Name
				acc.star = fn.Star
				for _, pg := range peers {
					for pos := pg.start; pos < pg.end; pos++ {
						rowIdx := int(part[pos])
						if fn.Star {
							acc.add(query.Int64Value(1))
						} else {
							acc.add(getArg0(rowIdx))
						}
					}
					val := acc.result()
					for pos := pg.start; pos < pg.end; pos++ {
						results[part[pos]] = val
					}
				}
			} else if frame.Start.Kind == FrameBoundUnboundedPreceding && frame.End.Kind == FrameBoundUnboundedFollowing {
				var acc windowAggAcc
				acc.op = fn.Name
				acc.star = fn.Star
				for _, rowIdx := range part {
					if fn.Star {
						acc.add(query.Int64Value(1))
					} else {
						acc.add(getArg0(int(rowIdx)))
					}
				}
				val := acc.result()
				for _, rowIdx := range part {
					results[rowIdx] = val
				}
			} else if frame.Mode == FrameModeRows && frame.Start.Kind == FrameBoundUnboundedPreceding && frame.End.Kind == FrameBoundCurrentRow {
				var acc windowAggAcc
				acc.op = fn.Name
				acc.star = fn.Star
				for _, rowIdx := range part {
					if fn.Star {
						acc.add(query.Int64Value(1))
					} else {
						acc.add(getArg0(int(rowIdx)))
					}
					results[rowIdx] = acc.result()
				}
			} else {
				for pos, rowIdx := range part {
					fStart, fEnd, err := evalWindowFrameBounds(frame, pos, part, peers, peerOf, &ks, partTS, over, nonNullStart, nonNullEnd, tbl, startOffsetCE, endOffsetCE)
					if err != nil {
						return err
					}
					var acc windowAggAcc
					acc.op = fn.Name
					acc.star = fn.Star
					for pIdx := fStart; pIdx < fEnd; pIdx++ {
						if fn.Star {
							acc.add(query.Int64Value(1))
						} else {
							acc.add(getArg0(int(part[pIdx])))
						}
					}
					results[rowIdx] = acc.result()
				}
			}
		}
		return nil
	}

	// Single unpartitioned window: compact int32 index permutation in place.
	if len(partExprs) == 0 {
		if err := evalOrderAndArgs(); err != nil {
			return nil, err
		}
		all := make([]int32, numRows)
		for i := range all {
			all[i] = int32(i)
		}
		if err := evalPartition(all); err != nil {
			return nil, err
		}
		return results, nil
	}

	// Partitioned window: try in-memory hash grouping first; if partition-key
	// state exceeds remaining budget, flush already-evaluated prefix keys and
	// spill remaining rows via internal/queryspill.Store so PARTITION BY
	// expressions (including volatile functions like nextval()) are never
	// evaluated twice for any row. If partition-local expressions evaluated
	// inside evalPartition (LAG/LEAD args[1..], NTH_VALUE args[1..], frame
	// offsets) contain volatile calls, stay in memory in first-seen partition
	// order and fail closed on budget overflow.
	allowPartitionSpill := true
	for i := 1; i < len(fn.Args); i++ {
		if exprIsVolatileForDecorrelate(fn.Args[i]) {
			allowPartitionSpill = false
			break
		}
	}
	if allowPartitionSpill && frame != nil {
		if exprIsVolatileForDecorrelate(frame.Start.Offset) || exprIsVolatileForDecorrelate(frame.End.Offset) {
			allowPartitionSpill = false
		}
	}
	type cb1b4PartBucket struct {
		key  []query.Value
		rows []int32
	}
	var prevBudgetUsed int64
	if budget != nil {
		prevBudgetUsed = budget.used
	}
	buckets := make(map[uint64][]int)
	var partList []cb1b4PartBucket
	keyBuf := make([]query.Value, len(partExprs))
	spillNeeded := false
	spillStart := 0
	for r := 0; r < numRows; r++ {
		for i, ce := range partExprs {
			v, err := ce.eval(tbl.rows[r])
			if err != nil {
				return nil, err
			}
			keyBuf[i] = v
		}
		h := query.HashValueTuple(keyBuf)
		found := -1
		for _, idx := range buckets[h] {
			if valueTuplesEqual(partList[idx].key, keyBuf) {
				found = idx
				break
			}
		}
		if found >= 0 {
			partList[found].rows = append(partList[found].rows, int32(r))
			continue
		}
		estBytes := estimateRowBytes(keyBuf)
		if budget != nil && budget.limit > 0 && budget.used+estBytes > budget.limit {
			if !allowPartitionSpill {
				return nil, fmt.Errorf("%w: query memory limit exceeded (%d > %d bytes)", query.ErrMemoryLimitExceeded, budget.used+estBytes, budget.limit)
			}
			spillNeeded = true
			spillStart = r
			break
		}
		keyCopy := make([]query.Value, len(keyBuf))
		copy(keyCopy, keyBuf)
		if err := budget.addBytes(estBytes); err != nil {
			if !allowPartitionSpill {
				return nil, err
			}
			spillNeeded = true
			spillStart = r
			break
		}
		newIdx := len(partList)
		partList = append(partList, cb1b4PartBucket{key: keyCopy, rows: []int32{int32(r)}})
		buckets[h] = append(buckets[h], newIdx)
	}

	if !spillNeeded {
		if err := evalOrderAndArgs(); err != nil {
			return nil, err
		}
		for i := range partList {
			if err := evalPartition(partList[i].rows); err != nil {
				return nil, err
			}
		}
		return results, nil
	}

	// Roll back in-memory partition-key budget and drop hash map before spilling;
	// partList + (spillStart, keyBuf) are flushed directly into queryspill.Store
	// without re-evaluating rows 0..spillStart.
	buckets = nil
	if budget != nil {
		budget.used = prevBudgetUsed
	}
	prefix := make([]cb1b4WindowSpillPrefix, len(partList))
	for i := range partList {
		prefix[i] = cb1b4WindowSpillPrefix{key: partList[i].key, rows: partList[i].rows}
	}
	partList = nil

	if err := evalSingleWindowSpilledPartitions(tbl, partExprs, prefix, spillStart, keyBuf, budget, evalOrderAndArgs, evalPartition); err != nil {
		return nil, err
	}
	return results, nil
}

type cb1b4WindowSpillPrefix struct {
	key  []query.Value
	rows []int32
}

func evalSingleWindowSpilledPartitions(
	tbl *memTable,
	partExprs []*compiledMemExpr,
	prefix []cb1b4WindowSpillPrefix,
	spillStart int,
	triggerKey []query.Value,
	budget *memBudget,
	afterPartExprs func() error,
	evalPartition func(part []int32) error,
) error {
	const numParts = 32
	const maxOpenFDs = 16
	var (
		maxMem int64
		curMem atomic.Int64
		pkMem  atomic.Int64
	)
	if budget != nil && budget.limit > 0 {
		maxMem = budget.limit - budget.used
		if maxMem <= 0 {
			return fmt.Errorf("%w: query memory limit exceeded (%d > %d bytes)", query.ErrMemoryLimitExceeded, budget.used, budget.limit)
		}
	}
	store := queryspill.NewWithMaxOpen(
		numParts,
		maxOpenFDs,
		maxMem,
		&curMem,
		&pkMem,
		"",
		queryspill.WithTempDirPrefix("treedb-win-part-*"),
		queryspill.WithErrMemoryLimit(query.ErrMemoryLimitExceeded),
	)
	defer store.Close()

	chunkFlushBytes := int(32 << 10)
	if maxMem > 0 && int(maxMem/16) < chunkFlushBytes {
		chunkFlushBytes = int(maxMem / 16)
		if chunkFlushBytes < 512 {
			chunkFlushBytes = 512
		}
	}
	ctx := tbl.catalogCtxOrBackground()
	bufs := make([][]byte, numParts)
	bufCaps := make([]int64, numParts)
	counts := make([]int, numParts)
	releaseBuf := func(pIdx int) {
		if bufCaps[pIdx] > 0 {
			curMem.Add(-bufCaps[pIdx])
			bufCaps[pIdx] = 0
		}
		bufs[pIdx] = nil
		counts[pIdx] = 0
	}
	defer func() {
		for i := range bufs {
			releaseBuf(i)
		}
	}()
	flushBuf := func(pIdx int) error {
		if counts[pIdx] == 0 {
			return nil
		}
		err := store.AppendChunk(pIdx, bufs[pIdx], counts[pIdx])
		releaseBuf(pIdx)
		return err
	}
	evictLargestBuf := func() (bool, error) {
		victim := -1
		var best int64
		for i := range bufs {
			if counts[i] > 0 && bufCaps[i] > best {
				best = bufCaps[i]
				victim = i
			}
		}
		if victim < 0 {
			return false, nil
		}
		return true, flushBuf(victim)
	}
	var recBuf []byte
	appendRow := func(rowIdx int32, key []query.Value) error {
		pIdx := int(query.HashValueTuple(key) % numParts)
		var idxBuf [4]byte
		binary.LittleEndian.PutUint32(idxBuf[:], uint32(rowIdx))
		recBuf = append(recBuf[:0], idxBuf[:]...)
		recBuf = cb1b4AppendSpillTuple(recBuf, key)
		need := int64(len(bufs[pIdx]) + len(recBuf))
		if need > bufCaps[pIdx] && counts[pIdx] > 0 && len(bufs[pIdx]) >= chunkFlushBytes {
			if err := flushBuf(pIdx); err != nil {
				return err
			}
			need = int64(len(recBuf))
		}
		for need > bufCaps[pIdx] {
			targetCap := bufCaps[pIdx] * 2
			if targetCap < need {
				targetCap = need
			}
			if targetCap > int64(chunkFlushBytes) && need <= int64(chunkFlushBytes) {
				targetCap = int64(chunkFlushBytes)
			}
			delta := targetCap - bufCaps[pIdx]
			if queryspill.TryReserveAtomicMem(&curMem, &pkMem, delta, maxMem) {
				nb := make([]byte, len(bufs[pIdx]), int(targetCap))
				copy(nb, bufs[pIdx])
				bufs[pIdx] = nb
				bufCaps[pIdx] = targetCap
				break
			}
			// Try exact fit before flushing buffers.
			if targetCap > need {
				delta = need - bufCaps[pIdx]
				if queryspill.TryReserveAtomicMem(&curMem, &pkMem, delta, maxMem) {
					nb := make([]byte, len(bufs[pIdx]), int(need))
					copy(nb, bufs[pIdx])
					bufs[pIdx] = nb
					bufCaps[pIdx] = need
					break
				}
			}
			if counts[pIdx] > 0 {
				if err := flushBuf(pIdx); err != nil {
					return err
				}
				need = int64(len(recBuf))
				continue
			}
			evicted, evErr := evictLargestBuf()
			if evErr != nil {
				return evErr
			}
			if !evicted {
				return fmt.Errorf("%w: query memory limit exceeded (%d > %d bytes)", query.ErrMemoryLimitExceeded, curMem.Load()+delta, maxMem)
			}
		}
		bufs[pIdx] = append(bufs[pIdx], recBuf...)
		counts[pIdx]++
		if len(bufs[pIdx]) >= chunkFlushBytes {
			return flushBuf(pIdx)
		}
		return nil
	}

	// Flush already-evaluated prefix rows 0..spillStart-1 and triggering row
	// spillStart before resuming evaluation at spillStart+1.
	flushed := 0
	for i := range prefix {
		for _, rowIdx := range prefix[i].rows {
			if flushed&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			if err := appendRow(rowIdx, prefix[i].key); err != nil {
				return err
			}
			flushed++
		}
	}
	prefix = nil
	if err := appendRow(int32(spillStart), triggerKey); err != nil {
		return err
	}

	keyBuf := make([]query.Value, len(partExprs))
	numRows := len(tbl.rows)
	for r := spillStart + 1; r < numRows; r++ {
		if r&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		for i, ce := range partExprs {
			v, err := ce.eval(tbl.rows[r])
			if err != nil {
				return err
			}
			keyBuf[i] = v
		}
		if err := appendRow(int32(r), keyBuf); err != nil {
			return err
		}
	}
	for pIdx := 0; pIdx < numParts; pIdx++ {
		if err := flushBuf(pIdx); err != nil {
			return err
		}
	}
	recBuf = nil
	bufs = nil
	bufCaps = nil
	counts = nil

	if err := store.SealForRead(); err != nil {
		return err
	}
	if afterPartExprs != nil {
		if err := afterPartExprs(); err != nil {
			return err
		}
	}
	if hk := testCB1B4WindowSpillHook.Load(); hk != nil && *hk != nil {
		(*hk)(store.SpilledBytes(), store.SpilledChunks())
	}

	type partBucket struct {
		key  []query.Value
		rows []int32
	}
	var scratch []byte
	for pIdx := 0; pIdx < numParts; pIdx++ {
		if !store.HasSpilled(pIdx) {
			continue
		}
		if budget != nil && budget.limit > 0 {
			readNeed := int64(store.ReaderBufSize()) + store.PartitionMaxChunkBytes(pIdx)
			if budget.used+curMem.Load()+readNeed > budget.limit {
				return fmt.Errorf("%w: query memory limit exceeded (%d > %d bytes)", query.ErrMemoryLimitExceeded, budget.used+curMem.Load()+readNeed, budget.limit)
			}
		}
		var bucketCharged int64
		chargeBucket := func(delta int64) error {
			if delta <= 0 {
				return nil
			}
			if budget != nil && budget.limit > 0 && budget.used+curMem.Load()+delta > budget.limit {
				return fmt.Errorf("%w: query memory limit exceeded (%d > %d bytes)", query.ErrMemoryLimitExceeded, budget.used+curMem.Load()+delta, budget.limit)
			}
			if err := budget.addBytes(delta); err != nil {
				return err
			}
			bucketCharged += delta
			return nil
		}
		releaseBucket := func() {
			if bucketCharged > 0 {
				budget.releaseBytes(bucketCharged)
				bucketCharged = 0
			}
		}
		bMap := make(map[uint64][]int)
		var bParts []partBucket
		readErr := store.ForEachChunk(ctx, pIdx, &scratch, func(chunk []byte, recs int) error {
			cur := chunk
			for i := 0; i < recs; i++ {
				if len(cur) < 4 {
					return errors.New("window spill: truncated row index")
				}
				rowIdx := int32(binary.LittleEndian.Uint32(cur[:4]))
				cur = cur[4:]
				pk, rest, err := cb1b4ReadSpillTuple(cur, len(partExprs))
				if err != nil {
					return err
				}
				cur = rest
				h := query.HashValueTuple(pk)
				found := -1
				for _, idx := range bMap[h] {
					if valueTuplesEqual(bParts[idx].key, pk) {
						found = idx
						break
					}
				}
				if found >= 0 {
					oldCap := cap(bParts[found].rows)
					if len(bParts[found].rows) == oldCap {
						nextCap := oldCap * 2
						if nextCap < 4 {
							nextCap = 4
						}
						if err := chargeBucket(int64(nextCap-oldCap) * 4); err != nil {
							return err
						}
						grown := make([]int32, len(bParts[found].rows), nextCap)
						copy(grown, bParts[found].rows)
						bParts[found].rows = grown
					}
					bParts[found].rows = append(bParts[found].rows, rowIdx)
				} else {
					const initialRowCap = 4
					// Charge decoded partition key, map/bucket metadata, and initial row-index capacity.
					est := estimateRowBytes(pk) + 64 + initialRowCap*4
					if err := chargeBucket(est); err != nil {
						return err
					}
					rows := make([]int32, 1, initialRowCap)
					rows[0] = rowIdx
					bParts = append(bParts, partBucket{key: pk, rows: rows})
					bMap[h] = append(bMap[h], len(bParts)-1)
				}
			}
			return nil
		})
		store.ReleasePartition(pIdx)
		if readErr != nil {
			bMap = nil
			bParts = nil
			releaseBucket()
			return readErr
		}
		var evalErr error
		for i := range bParts {
			if err := evalPartition(bParts[i].rows); err != nil {
				evalErr = err
				break
			}
		}
		bMap = nil
		bParts = nil
		releaseBucket()
		if evalErr != nil {
			return evalErr
		}
	}
	return nil
}

func (t *memTable) catalogCtxOrBackground() context.Context {
	if t != nil && t.catalogCtx != nil {
		return t.catalogCtx
	}
	return context.Background()
}

type windowAggAcc struct {
	op       string
	star     bool
	count    int64
	sumInt   int64
	sumBig   *big.Int
	sumFloat float64
	useFloat bool
	hasMin   bool
	minVal   query.Value
	hasMax   bool
	maxVal   query.Value
}

func (a *windowAggAcc) add(v query.Value) {
	if a.star {
		a.count++
		return
	}
	if v.IsNullOrMissing() {
		return
	}
	switch a.op {
	case "COUNT":
		a.count++
	case "SUM", "AVG":
		switch v.Kind {
		case query.KindInt64, query.KindDateTime:
			a.count++
			if a.useFloat {
				a.sumFloat += float64(v.I64)
			} else if a.sumBig != nil {
				a.sumBig.Add(a.sumBig, big.NewInt(v.I64))
			} else if (v.I64 > 0 && a.sumInt > math.MaxInt64-v.I64) || (v.I64 < 0 && a.sumInt < math.MinInt64-v.I64) {
				a.sumBig = big.NewInt(a.sumInt)
				a.sumBig.Add(a.sumBig, big.NewInt(v.I64))
			} else {
				a.sumInt += v.I64
			}
		case query.KindUint64:
			a.count++
			if a.useFloat {
				a.sumFloat += float64(v.U64)
			} else if a.sumBig != nil {
				a.sumBig.Add(a.sumBig, new(big.Int).SetUint64(v.U64))
			} else if v.U64 <= math.MaxInt64 && a.sumInt <= math.MaxInt64-int64(v.U64) {
				a.sumInt += int64(v.U64)
			} else {
				a.sumBig = big.NewInt(a.sumInt)
				a.sumBig.Add(a.sumBig, new(big.Int).SetUint64(v.U64))
			}
		default:
			if f, ok := v.AsFloat64(); ok {
				if math.IsNaN(f) {
					return
				}
				a.count++
				if !a.useFloat {
					a.useFloat = true
					if a.sumBig != nil {
						bf, _ := new(big.Float).SetInt(a.sumBig).Float64()
						a.sumFloat = bf
						a.sumBig = nil
					} else {
						a.sumFloat = float64(a.sumInt)
					}
				}
				a.sumFloat += f
			}
		}
	case "MIN":
		a.count++
		if !a.hasMin {
			a.hasMin = true
			a.minVal = v
		} else if cmp, ok := query.CompareValues(v, a.minVal, query.NullSemanticsSQL); ok && cmp < 0 {
			a.minVal = v
		}
	case "MAX":
		a.count++
		if !a.hasMax {
			a.hasMax = true
			a.maxVal = v
		} else if cmp, ok := query.CompareValues(v, a.maxVal, query.NullSemanticsSQL); ok && cmp > 0 {
			a.maxVal = v
		}
	}
}

func (a *windowAggAcc) result() query.Value {
	switch a.op {
	case "COUNT":
		return query.Int64Value(a.count)
	case "SUM":
		if a.count == 0 {
			return query.NullValue()
		}
		if a.useFloat {
			return query.Float64Value(a.sumFloat)
		}
		if a.sumBig != nil {
			if a.sumBig.IsInt64() {
				return query.Int64Value(a.sumBig.Int64())
			}
			if a.sumBig.IsUint64() {
				return query.Uint64Value(a.sumBig.Uint64())
			}
			f, _ := new(big.Float).SetInt(a.sumBig).Float64()
			return query.Float64Value(f)
		}
		return query.Int64Value(a.sumInt)
	case "AVG":
		if a.count == 0 {
			return query.NullValue()
		}
		if a.useFloat {
			return query.Float64Value(a.sumFloat / float64(a.count))
		}
		if a.sumBig != nil {
			f, _ := new(big.Float).SetInt(a.sumBig).Float64()
			return query.Float64Value(f / float64(a.count))
		}
		return query.Float64Value(float64(a.sumInt) / float64(a.count))
	case "MIN":
		if !a.hasMin {
			return query.NullValue()
		}
		return a.minVal
	case "MAX":
		if !a.hasMax {
			return query.NullValue()
		}
		return a.maxVal
	default:
		return query.NullValue()
	}
}

type windowPeerGroup struct {
	start int
	end   int
}

func evalWindowFrameBounds(
	frame *WindowFrame,
	pos int,
	part []int32,
	peers []windowPeerGroup,
	peerOf []int,
	ks *cb1b4WindowKeyStore,
	partTS map[int32]time.Time,
	over *WindowSpec,
	nonNullStart, nonNullEnd int,
	tbl *memTable,
	startOffsetCE, endOffsetCE *compiledMemExpr,
) (int, int, error) {
	n := len(part)
	var fStart, fEnd int
	var err error
	switch frame.Mode {
	case FrameModeRows:
		if fStart, err = evalRowsFrameBound(frame.Start, false, pos, n, tbl.rows[part[pos]], startOffsetCE); err != nil {
			return 0, 0, err
		}
		if fEnd, err = evalRowsFrameBound(frame.End, true, pos, n, tbl.rows[part[pos]], endOffsetCE); err != nil {
			return 0, 0, err
		}
	case FrameModeGroups:
		g := peerOf[pos]
		if fStart, err = evalGroupsFrameBound(frame.Start, false, g, n, peers, tbl.rows[part[pos]], startOffsetCE); err != nil {
			return 0, 0, err
		}
		if fEnd, err = evalGroupsFrameBound(frame.End, true, g, n, peers, tbl.rows[part[pos]], endOffsetCE); err != nil {
			return 0, 0, err
		}
	case FrameModeRange:
		if fStart, err = evalRangeFrameBound(frame.Start, false, pos, part, peers, peerOf, ks, partTS, over, nonNullStart, nonNullEnd, tbl, startOffsetCE); err != nil {
			return 0, 0, err
		}
		if fEnd, err = evalRangeFrameBound(frame.End, true, pos, part, peers, peerOf, ks, partTS, over, nonNullStart, nonNullEnd, tbl, endOffsetCE); err != nil {
			return 0, 0, err
		}
	default:
		return 0, 0, fmt.Errorf("%w: unsupported window frame mode", ErrUnsupportedSQL)
	}
	if fStart > fEnd {
		return fStart, fStart, nil
	}
	return fStart, fEnd, nil
}

func evalIntFrameOffset(ce *compiledMemExpr, row []query.Value, isEnd bool, modeName string) (int64, error) {
	v, err := ce.eval(row)
	if err != nil {
		return 0, err
	}
	which := "starting"
	if isEnd {
		which = "ending"
	}
	if v.IsNullOrMissing() {
		return 0, fmt.Errorf("%w: frame %s offset must not be null", ErrSyntax, which)
	}
	switch v.Kind {
	case query.KindInt64:
		if v.I64 < 0 {
			return 0, fmt.Errorf("%w: frame %s offset must not be negative", ErrSyntax, which)
		}
		return v.I64, nil
	case query.KindUint64:
		if v.U64 > math.MaxInt64 {
			return math.MaxInt64, nil
		}
		return int64(v.U64), nil
	default:
		return 0, fmt.Errorf("%w: argument of %s must be type bigint", ErrSyntax, modeName)
	}
}

func evalRowsFrameBound(bound WindowFrameBound, isEnd bool, pos, n int, row []query.Value, ce *compiledMemExpr) (int, error) {
	switch bound.Kind {
	case FrameBoundUnboundedPreceding:
		return 0, nil
	case FrameBoundUnboundedFollowing:
		return n, nil
	case FrameBoundCurrentRow:
		if isEnd {
			return pos + 1, nil
		}
		return pos, nil
	case FrameBoundOffsetPreceding:
		k, err := evalIntFrameOffset(ce, row, isEnd, "ROWS")
		if err != nil {
			return 0, err
		}
		if isEnd {
			if k > int64(pos) {
				return 0, nil
			}
			return pos - int(k) + 1, nil
		}
		if k >= int64(pos) {
			return 0, nil
		}
		return pos - int(k), nil
	case FrameBoundOffsetFollowing:
		k, err := evalIntFrameOffset(ce, row, isEnd, "ROWS")
		if err != nil {
			return 0, err
		}
		if isEnd {
			if k >= int64(n-1-pos) {
				return n, nil
			}
			return pos + int(k) + 1, nil
		}
		if k >= int64(n-pos) {
			return n, nil
		}
		return pos + int(k), nil
	default:
		return 0, fmt.Errorf("%w: unsupported window frame bound", ErrUnsupportedSQL)
	}
}

func evalGroupsFrameBound(bound WindowFrameBound, isEnd bool, g, n int, peers []windowPeerGroup, row []query.Value, ce *compiledMemExpr) (int, error) {
	numGroups := len(peers)
	switch bound.Kind {
	case FrameBoundUnboundedPreceding:
		return 0, nil
	case FrameBoundUnboundedFollowing:
		return n, nil
	case FrameBoundCurrentRow:
		if isEnd {
			return peers[g].end, nil
		}
		return peers[g].start, nil
	case FrameBoundOffsetPreceding:
		k, err := evalIntFrameOffset(ce, row, isEnd, "GROUPS")
		if err != nil {
			return 0, err
		}
		if isEnd {
			if k > int64(g) {
				return 0, nil
			}
			return peers[g-int(k)].end, nil
		}
		if k >= int64(g) {
			return 0, nil
		}
		return peers[g-int(k)].start, nil
	case FrameBoundOffsetFollowing:
		k, err := evalIntFrameOffset(ce, row, isEnd, "GROUPS")
		if err != nil {
			return 0, err
		}
		if isEnd {
			if k >= int64(numGroups-1-g) {
				return n, nil
			}
			return peers[g+int(k)].end, nil
		}
		if k >= int64(numGroups-g) {
			return n, nil
		}
		return peers[g+int(k)].start, nil
	default:
		return 0, fmt.Errorf("%w: unsupported window frame bound", ErrUnsupportedSQL)
	}
}

func evalRangeFrameBound(
	bound WindowFrameBound,
	isEnd bool,
	pos int,
	part []int32,
	peers []windowPeerGroup,
	peerOf []int,
	ks *cb1b4WindowKeyStore,
	partTS map[int32]time.Time,
	over *WindowSpec,
	nonNullStart, nonNullEnd int,
	tbl *memTable,
	ce *compiledMemExpr,
) (int, error) {
	switch bound.Kind {
	case FrameBoundUnboundedPreceding:
		return 0, nil
	case FrameBoundUnboundedFollowing:
		return len(part), nil
	case FrameBoundCurrentRow:
		if isEnd {
			return peers[peerOf[pos]].end, nil
		}
		return peers[peerOf[pos]].start, nil
	case FrameBoundOffsetPreceding, FrameBoundOffsetFollowing:
		ov, err := ce.eval(tbl.rows[part[pos]])
		if err != nil {
			return 0, err
		}
		which := "starting"
		if isEnd {
			which = "ending"
		}
		if ov.IsNullOrMissing() {
			return 0, fmt.Errorf("%w: frame %s offset must not be null", ErrSyntax, which)
		}
		var iv windowInterval
		switch ov.Kind {
		case query.KindInt64:
			if ov.I64 < 0 {
				return 0, fmt.Errorf("%w: frame %s offset must not be negative", ErrSyntax, which)
			}
		case query.KindUint64:
			// always non-negative
		case query.KindFloat64:
			if math.IsNaN(ov.F64) {
				return 0, fmt.Errorf("%w: frame %s offset must not be NaN", ErrSyntax, which)
			}
			if ov.F64 < 0 {
				return 0, fmt.Errorf("%w: frame %s offset must not be negative", ErrSyntax, which)
			}
		case query.KindString:
			var neg, ok bool
			iv, neg, ok = parseWindowInterval(ov.AsString())
			if !ok {
				return 0, fmt.Errorf("%w: unsupported RANGE offset %q", ErrUnsupportedSQL, ov.AsString())
			}
			if neg {
				return 0, fmt.Errorf("%w: frame %s offset must not be negative", ErrSyntax, which)
			}
		default:
			return 0, fmt.Errorf("%w: unsupported RANGE offset type %s", ErrUnsupportedSQL, ov.Kind.String())
		}

		curVal := ks.get(int(part[pos]), 0)
		if curVal.IsNullOrMissing() {
			if isEnd {
				return peers[peerOf[pos]].end, nil
			}
			return peers[peerOf[pos]].start, nil
		}

		desc := over.OrderBy[0].Desc
		isFollowing := bound.Kind == FrameBoundOffsetFollowing
		add := isFollowing != desc

		// Handle RFC3339/SQL timestamp strings with interval offsets with the
		// same chronological ordering that sorted part.
		if partTS != nil && curVal.Kind == query.KindString && ov.Kind == query.KindString {
			targetT := addWindowIntervalToTime(partTS[part[pos]], iv, add)
			span := nonNullEnd - nonNullStart
			idx := sort.Search(span, func(j int) bool {
				c := partTS[part[nonNullStart+j]].Compare(targetT)
				if desc {
					c = -c
				}
				if isEnd {
					return c > 0
				}
				return c >= 0
			})
			return nonNullStart + idx, nil
		}

		// Preserve exact numeric precision and avoid integer-type overflow sentinels
		// across all finite int64/uint64/float64 RANGE keys and offsets.
		if curRat, okCur := numValueToBigRat(curVal); okCur {
			if ovRat, okOv := numValueToBigRat(ov); okOv {
				targetRat := new(big.Rat)
				if add {
					targetRat.Add(curRat, ovRat)
				} else {
					targetRat.Sub(curRat, ovRat)
				}
				span := nonNullEnd - nonNullStart
				idx := sort.Search(span, func(j int) bool {
					kv := ks.get(int(part[nonNullStart+j]), 0)
					var c int
					if kRat, ok := numValueToBigRat(kv); ok {
						c = kRat.Cmp(targetRat)
					} else if kv.Kind == query.KindFloat64 {
						if math.IsInf(kv.F64, 1) {
							c = 1
						} else if math.IsInf(kv.F64, -1) || math.IsNaN(kv.F64) {
							c = -1
						}
					}
					if desc {
						c = -c
					}
					if isEnd {
						return c > 0
					}
					return c >= 0
				})
				return nonNullStart + idx, nil
			}
		}

		targetVal, err := addSubRangeOffset(curVal, ov, add, iv)
		if err != nil {
			return 0, err
		}

		span := nonNullEnd - nonNullStart
		idx := sort.Search(span, func(j int) bool {
			cmp, ok := query.CompareValues(ks.get(int(part[nonNullStart+j]), 0), targetVal, query.NullSemanticsSQL)
			if !ok {
				cmp = 0
			}
			if desc {
				cmp = -cmp
			}
			if isEnd {
				return cmp > 0
			}
			return cmp >= 0
		})
		return nonNullStart + idx, nil
	default:
		return 0, fmt.Errorf("%w: unsupported window frame bound", ErrUnsupportedSQL)
	}
}

func numValueToBigRat(v query.Value) (*big.Rat, bool) {
	switch v.Kind {
	case query.KindInt64:
		return new(big.Rat).SetInt64(v.I64), true
	case query.KindUint64:
		return new(big.Rat).SetInt(new(big.Int).SetUint64(v.U64)), true
	case query.KindFloat64:
		if math.IsNaN(v.F64) || math.IsInf(v.F64, 0) {
			return nil, false
		}
		return new(big.Rat).SetFloat64(v.F64), true
	default:
		return nil, false
	}
}

func addSubRangeOffset(curVal, ov query.Value, add bool, iv windowInterval) (query.Value, error) {
	if curVal.Kind == query.KindDateTime && ov.Kind == query.KindString {
		t := time.UnixMilli(curVal.I64).UTC()
		resT := addWindowIntervalToTime(t, iv, add)
		return query.DateTimeValue(resT.UnixMilli()), nil
	}
	isNum := func(k query.ValueKind) bool {
		return k == query.KindInt64 || k == query.KindUint64 || k == query.KindFloat64
	}
	if isNum(curVal.Kind) && isNum(ov.Kind) {
		// Non-finite float64 key or offset (±Inf / NaN): keep ±Inf as a real
		// Float64Value so ±Inf == ±Inf remains in its own frame.
		cf, _ := curVal.AsFloat64()
		of, _ := ov.AsFloat64()
		var f float64
		if add {
			f = cf + of
			if math.IsNaN(f) && !math.IsNaN(cf) {
				f = math.Inf(1) // -Inf + +Inf -> +Inf upper bound
			}
		} else {
			f = cf - of
			if math.IsNaN(f) && !math.IsNaN(cf) {
				f = math.Inf(-1) // +Inf - +Inf -> -Inf lower bound
			}
		}
		return query.Float64Value(f), nil
	}
	return query.Value{}, fmt.Errorf("%w: RANGE with offset PRECEDING/FOLLOWING is not supported for column type %s and offset type %s", ErrUnsupportedSQL, curVal.Kind.String(), ov.Kind.String())
}

type windowInterval struct {
	years  int
	months int
	days   int64
	micros int64 // normalized to (-86400e6, +86400e6) so time.Duration never overflows
}

const windowMicrosPerDay int64 = 86400 * 1_000_000

// parseWindowInterval parses PostgreSQL-style interval strings (e.g. "1 day",
// "2 hours 30 minutes", "1 microsecond", "01:30:00") into calendar years/months,
// whole days, and sub-day microseconds.
func parseWindowInterval(s string) (iv windowInterval, neg bool, ok bool) {
	fields := strings.Fields(strings.TrimSpace(s))
	if len(fields) == 0 {
		return windowInterval{}, false, false
	}
	addMicros := func(us float64) {
		wholeDays := math.Trunc(us / float64(windowMicrosPerDay))
		iv.days += int64(wholeDays)
		iv.micros += int64(math.Round(us - wholeDays*float64(windowMicrosPerDay)))
		if iv.micros >= windowMicrosPerDay || iv.micros <= -windowMicrosPerDay {
			iv.days += iv.micros / windowMicrosPerDay
			iv.micros %= windowMicrosPerDay
		}
	}
	for i := 0; i < len(fields); {
		tok := fields[i]
		if strings.Contains(tok, ":") {
			sign := float64(1)
			raw := tok
			if strings.HasPrefix(raw, "-") {
				sign = -1
				raw = raw[1:]
			} else if strings.HasPrefix(raw, "+") {
				raw = raw[1:]
			}
			parts := strings.Split(raw, ":")
			if len(parts) < 2 || len(parts) > 3 {
				return windowInterval{}, false, false
			}
			h, err1 := strconv.ParseInt(parts[0], 10, 64)
			m, err2 := strconv.ParseInt(parts[1], 10, 64)
			if err1 != nil || err2 != nil || h < 0 || m < 0 {
				return windowInterval{}, false, false
			}
			var secF float64
			if len(parts) == 3 {
				var err3 error
				secF, err3 = strconv.ParseFloat(parts[2], 64)
				if err3 != nil || secF < 0 || math.IsNaN(secF) || math.IsInf(secF, 0) {
					return windowInterval{}, false, false
				}
			}
			addMicros(sign * (float64(h*3600+m*60) + secF) * 1e6)
			i++
			continue
		}
		num, err := strconv.ParseFloat(tok, 64)
		if err != nil || math.IsNaN(num) || math.IsInf(num, 0) {
			return windowInterval{}, false, false
		}
		if i+1 >= len(fields) {
			// Bare "0" is a valid zero interval.
			if num == 0 {
				i++
				continue
			}
			return windowInterval{}, false, false
		}
		unit := strings.ToLower(strings.TrimRight(fields[i+1], ","))
		switch unit {
		case "y", "yr", "yrs", "year", "years":
			if num != math.Trunc(num) {
				return windowInterval{}, false, false
			}
			iv.years += int(num)
		case "mon", "mons", "month", "months":
			if num != math.Trunc(num) {
				return windowInterval{}, false, false
			}
			iv.months += int(num)
		case "w", "week", "weeks":
			daysF := num * 7
			whole := math.Trunc(daysF)
			iv.days += int64(whole)
			addMicros((daysF - whole) * float64(windowMicrosPerDay))
		case "d", "day", "days":
			whole := math.Trunc(num)
			iv.days += int64(whole)
			addMicros((num - whole) * float64(windowMicrosPerDay))
		case "h", "hr", "hrs", "hour", "hours":
			addMicros(num * 3600 * 1e6)
		case "m", "min", "mins", "minute", "minutes":
			addMicros(num * 60 * 1e6)
		case "s", "sec", "secs", "second", "seconds":
			addMicros(num * 1e6)
		case "ms", "msec", "msecs", "millisecond", "milliseconds":
			addMicros(num * 1e3)
		case "us", "usec", "usecs", "microsecond", "microseconds":
			addMicros(num)
		default:
			return windowInterval{}, false, false
		}
		i += 2
	}
	// Normalize combined calendar months and days+microseconds before testing negativity
	// (e.g. "1 day -1 hour" == "+23 hours" is positive; "-1 day +1 hour" is negative).
	totalMonths := iv.years*12 + iv.months
	iv.years = totalMonths / 12
	iv.months = totalMonths % 12
	if iv.days > 0 && iv.micros < 0 {
		iv.days--
		iv.micros += windowMicrosPerDay
	} else if iv.days < 0 && iv.micros > 0 {
		iv.days++
		iv.micros -= windowMicrosPerDay
	}
	// Match PostgreSQL interval comparison (30 days/month) for combined sign check.
	totalDays := float64(totalMonths)*30 + float64(iv.days) + float64(iv.micros)/float64(windowMicrosPerDay)
	if totalDays < 0 {
		return iv, true, true
	}
	return iv, false, true
}

func addWindowIntervalToTime(t time.Time, iv windowInterval, add bool) time.Time {
	sign := int64(1)
	if !add {
		sign = -1
	}
	out := addClampedMonths(t, int(sign)*iv.years, int(sign)*iv.months)
	if iv.days != 0 {
		remDays := sign * iv.days
		for remDays > math.MaxInt32 {
			out = out.AddDate(0, 0, math.MaxInt32)
			remDays -= math.MaxInt32
		}
		for remDays < math.MinInt32 {
			out = out.AddDate(0, 0, math.MinInt32)
			remDays -= math.MinInt32
		}
		if remDays != 0 {
			out = out.AddDate(0, 0, int(remDays))
		}
	}
	if iv.micros != 0 {
		out = out.Add(time.Duration(sign*iv.micros) * time.Microsecond)
	}
	return out
}

func parseWindowTimestamp(s string) (time.Time, bool) {
	s = strings.TrimSpace(s)
	for _, layout := range []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05.999999999Z07:00",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
		"2006-01-02",
	} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC(), true
		}
	}
	return time.Time{}, false
}

// addClampedMonths adds years and months using SQL/PostgreSQL calendar clamping
// (e.g. 2026-03-31 - 1 month -> 2026-02-28 instead of Go's 2026-03-03).
func addClampedMonths(t time.Time, years, months int) time.Time {
	totalMonths := t.Year()*12 + int(t.Month()-1) + years*12 + months
	targetYear := totalMonths / 12
	rem := totalMonths % 12
	if rem < 0 {
		rem += 12
		targetYear--
	}
	targetMonth := time.Month(rem + 1)
	maxDay := time.Date(targetYear, targetMonth+1, 0, 0, 0, 0, 0, time.UTC).Day()
	day := t.Day()
	if day > maxDay {
		day = maxDay
	}
	return time.Date(targetYear, targetMonth, day, t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), t.Location())
}

// ============================================================================
// T4 (q011): Unpartitioned global running-sum / total-sum window via
// query.GroupRowSink + internal/queryspill.Store sorted runs & k-way merge
// ============================================================================

var (
	runningSumWindowHits        atomic.Int64
	runningSumWindowSpillEvents atomic.Int64
	runningSumWindowSpillRuns   atomic.Int64
)

const (
	runningWinRunsPerStore = 32
	runningWinMaxMergeFan  = 8
	runningWinMaxInCTERows = 4096
)

var errRunningWinStopIter = errors.New("running window iterator stop")

type runningWinAggDef struct {
	fn        *FuncExpr
	synName   string
	isRunning bool
	op        string
	star      bool
	argExpr   Expr
}

type runningSumWindowPlan struct {
	winStmt     *SelectStmt
	orderBy     []OrderByItem
	wins        []runningWinAggDef
	runningIdxs []int
	totalIdxs   []int
	rewritItems []SelectItem
}

func matchRunningSumWindowPlan(winStmt *SelectStmt, allowWith bool, reservedCols []string) (*runningSumWindowPlan, bool) {
	if winStmt == nil || winStmt.From.Name == "" {
		return nil, false
	}
	if winStmt.setOp != nil || winStmt.recursive != nil || winStmt.Values != nil || (!allowWith && len(winStmt.With) > 0) {
		return nil, false
	}
	if winStmt.Join != nil || len(winStmt.ExtraJoins) > 0 || winStmt.Unnest != nil {
		return nil, false
	}
	if winStmt.From.Subquery != nil || winStmt.From.TableFunc != nil || winStmt.From.Lateral || len(winStmt.From.ColumnAliases) > 0 {
		return nil, false
	}
	if winStmt.Distinct || winStmt.Limit != nil || winStmt.Offset != nil || len(winStmt.OrderBy) > 0 {
		return nil, false
	}
	if len(winStmt.GroupBy) > 0 || winStmt.Having != nil {
		return nil, false
	}
	if exprDisallowedForStreamOuter(winStmt.Where) {
		return nil, false
	}

	// Reserve all source/CTE column names and user-referenced identifiers so
	// synthesized __rswin_N columns can never collide with real columns.
	usedNames := make(map[string]struct{}, len(reservedCols)+8)
	nameGuard := &windowEvalPlan{usedNames: usedNames}
	for _, col := range reservedCols {
		nameGuard.reserveIdent(col)
	}
	nameGuard.reserveExprIdents(winStmt.Where)
	for _, item := range winStmt.Select {
		nameGuard.reserveExprIdents(item.Expr)
		nameGuard.reserveIdent(item.Alias)
	}
	for _, ob := range winStmt.OrderBy {
		nameGuard.reserveExprIdents(ob.Expr)
	}

	var plan runningSumWindowPlan
	plan.winStmt = winStmt
	winIdx := 0
	allocSynName := func() string {
		for {
			cand := fmt.Sprintf("__rswin_%d", winIdx)
			winIdx++
			if _, taken := usedNames[cand]; !taken {
				usedNames[cand] = struct{}{}
				return cand
			}
		}
	}

	var rewriteAndCollect func(e Expr) (Expr, bool)
	rewriteAndCollect = func(e Expr) (Expr, bool) {
		if e == nil {
			return nil, true
		}
		switch n := e.(type) {
		case *WindowExpr:
			if n.Func == nil || n.Over == nil {
				return nil, false
			}
			if len(n.Over.PartitionBy) > 0 {
				return nil, false
			}
			fn := n.Func
			if fn.Distinct || len(fn.OrderBy) > 0 || len(fn.WithinGroup) > 0 {
				return nil, false
			}
			switch fn.Name {
			case "COUNT":
				if !fn.Star && len(fn.Args) != 1 {
					return nil, false
				}
			case "SUM", "AVG", "MIN", "MAX":
				if fn.Star || len(fn.Args) != 1 {
					return nil, false
				}
			default:
				return nil, false
			}
			var argExpr Expr
			if !fn.Star {
				argExpr = fn.Args[0]
				if exprDisallowedForStreamOuter(argExpr) || containsNonWindowAggregate(argExpr) {
					return nil, false
				}
			}

			frame := n.Over.Frame
			if frame != nil && frame.Exclude != FrameExcludeNoOthers {
				return nil, false
			}
			isTotal := (len(n.Over.OrderBy) == 0 && (frame == nil || (frame.Start.Kind == FrameBoundUnboundedPreceding && frame.End.Kind == FrameBoundUnboundedFollowing))) ||
				(frame != nil && frame.Start.Kind == FrameBoundUnboundedPreceding && frame.End.Kind == FrameBoundUnboundedFollowing)
			isRunning := len(n.Over.OrderBy) > 0 &&
				frame != nil &&
				frame.Mode == FrameModeRows &&
				frame.Start.Kind == FrameBoundUnboundedPreceding &&
				frame.End.Kind == FrameBoundCurrentRow

			if !isTotal && !isRunning {
				return nil, false
			}
			if isRunning {
				for _, ob := range n.Over.OrderBy {
					if exprDisallowedForStreamOuter(ob.Expr) || containsNonWindowAggregate(ob.Expr) {
						return nil, false
					}
				}
				if len(plan.orderBy) == 0 {
					plan.orderBy = n.Over.OrderBy
				} else {
					if len(plan.orderBy) != len(n.Over.OrderBy) {
						return nil, false
					}
					for i := range plan.orderBy {
						a, b := plan.orderBy[i], n.Over.OrderBy[i]
						aNL := a.NullsLast
						if !a.HasNullsOrder {
							aNL = !a.Desc
						}
						bNL := b.NullsLast
						if !b.HasNullsOrder {
							bNL = !b.Desc
						}
						if a.Desc != b.Desc || aNL != bNL || !reflect.DeepEqual(a.Expr, b.Expr) {
							return nil, false
						}
					}
				}
			}
			synName := allocSynName()
			def := runningWinAggDef{
				fn:        fn,
				synName:   synName,
				isRunning: isRunning,
				op:        fn.Name,
				star:      fn.Star,
				argExpr:   argExpr,
			}
			pos := len(plan.wins)
			plan.wins = append(plan.wins, def)
			if isRunning {
				plan.runningIdxs = append(plan.runningIdxs, pos)
			} else {
				plan.totalIdxs = append(plan.totalIdxs, pos)
			}
			return &IdentExpr{Parts: []string{synName}}, true
		case *BinaryExpr:
			l, ok1 := rewriteAndCollect(n.Left)
			r, ok2 := rewriteAndCollect(n.Right)
			if !ok1 || !ok2 {
				return nil, false
			}
			cp := *n
			cp.Left, cp.Right = l, r
			return &cp, true
		case *UnaryExpr:
			ch, ok := rewriteAndCollect(n.Child)
			if !ok {
				return nil, false
			}
			cp := *n
			cp.Child = ch
			return &cp, true
		case *CastExpr:
			ch, ok := rewriteAndCollect(n.Expr)
			if !ok {
				return nil, false
			}
			cp := *n
			cp.Expr = ch
			return &cp, true
		case *CaseExpr:
			cp := *n
			if n.Operand != nil {
				op, ok := rewriteAndCollect(n.Operand)
				if !ok {
					return nil, false
				}
				cp.Operand = op
			}
			if len(n.Whens) > 0 {
				cp.Whens = make([]CaseWhen, len(n.Whens))
				for i, w := range n.Whens {
					wc, ok1 := rewriteAndCollect(w.Cond)
					wr, ok2 := rewriteAndCollect(w.Result)
					if !ok1 || !ok2 {
						return nil, false
					}
					cp.Whens[i] = CaseWhen{Cond: wc, Result: wr}
				}
			}
			if n.Else != nil {
				el, ok := rewriteAndCollect(n.Else)
				if !ok {
					return nil, false
				}
				cp.Else = el
			}
			return &cp, true
		case *FuncExpr:
			if containsNonWindowAggregate(n) || exprHasSubquery(n) || exprHasAdvisoryLockFunc(n) || exprIsVolatileForDecorrelate(n) {
				return nil, false
			}
			args := make([]Expr, len(n.Args))
			for i, a := range n.Args {
				ra, ok := rewriteAndCollect(a)
				if !ok {
					return nil, false
				}
				args[i] = ra
			}
			cp := *n
			cp.Args = args
			return &cp, true
		case *BetweenExpr:
			ch, ok1 := rewriteAndCollect(n.Child)
			lo, ok2 := rewriteAndCollect(n.Low)
			hi, ok3 := rewriteAndCollect(n.High)
			if !ok1 || !ok2 || !ok3 {
				return nil, false
			}
			cp := *n
			cp.Child, cp.Low, cp.High = ch, lo, hi
			return &cp, true
		case *InExpr:
			ch, ok := rewriteAndCollect(n.Child)
			if !ok {
				return nil, false
			}
			list := make([]Expr, len(n.List))
			for i, it := range n.List {
				ri, ok := rewriteAndCollect(it)
				if !ok {
					return nil, false
				}
				list[i] = ri
			}
			cp := *n
			cp.Child = ch
			cp.List = list
			return &cp, true
		case *LikeExpr:
			ch, ok1 := rewriteAndCollect(n.Child)
			pat, ok2 := rewriteAndCollect(n.Pattern)
			if !ok1 || !ok2 {
				return nil, false
			}
			cp := *n
			cp.Child, cp.Pattern = ch, pat
			return &cp, true
		case *SubscriptExpr:
			t, ok1 := rewriteAndCollect(n.Target)
			idx, ok2 := rewriteAndCollect(n.Index)
			if !ok1 || !ok2 {
				return nil, false
			}
			cp := *n
			cp.Target, cp.Index = t, idx
			return &cp, true
		case *JSONPathExpr:
			t, ok := rewriteAndCollect(n.Target)
			if !ok {
				return nil, false
			}
			cp := *n
			cp.Target = t
			return &cp, true
		case *LiteralExpr, *ParamExpr, *IdentExpr:
			return n, true
		default:
			return nil, false
		}
	}

	plan.rewritItems = make([]SelectItem, len(winStmt.Select))
	for i, item := range winStmt.Select {
		if item.Star || containsNonWindowAggregate(item.Expr) {
			return nil, false
		}
		re, ok := rewriteAndCollect(item.Expr)
		if !ok {
			return nil, false
		}
		plan.rewritItems[i] = SelectItem{Expr: re, Alias: item.Alias}
	}
	if len(plan.runningIdxs) == 0 {
		return nil, false
	}
	return &plan, true
}

func selectDisallowedForSmallCTEIn(s *SelectStmt) bool {
	if s == nil {
		return true
	}
	if len(s.With) > 0 || s.setOp != nil || s.recursive != nil || s.Values != nil {
		return true
	}
	if s.Join != nil || len(s.ExtraJoins) > 0 || s.Unnest != nil {
		return true
	}
	if s.From.Subquery != nil || s.From.TableFunc != nil || s.From.Lateral {
		return true
	}
	if exprDisallowedForStreamOuter(s.Where) || exprDisallowedForStreamOuter(s.Having) ||
		exprDisallowedForStreamOuter(s.Limit) || exprDisallowedForStreamOuter(s.Offset) {
		return true
	}
	for _, item := range s.Select {
		if exprDisallowedForStreamOuter(item.Expr) {
			return true
		}
	}
	for _, g := range s.GroupBy {
		if exprDisallowedForStreamOuter(g) {
			return true
		}
	}
	for _, ob := range s.OrderBy {
		if exprDisallowedForStreamOuter(ob.Expr) {
			return true
		}
	}
	return false
}

func whereHasPositiveSmallCTEInSubquery(ec *extendedExecCtx, where Expr) bool {
	if ec == nil || where == nil {
		return false
	}
	switch n := where.(type) {
	case *BinaryExpr:
		if n.Op == query.OpAnd {
			return whereHasPositiveSmallCTEInSubquery(ec, n.Left) || whereHasPositiveSmallCTEInSubquery(ec, n.Right)
		}
		return false
	case *InSubqueryExpr:
		if n.Negated || n.Query == nil || n.Query.From.Name == "" {
			return false
		}
		if exprDisallowedForStreamOuter(n.Child) || selectDisallowedForSmallCTEIn(n.Query) {
			return false
		}
		src, ok := ec.ctes[n.Query.From.Name]
		if !ok || src == nil || len(src.rows) == 0 || len(src.rows) > runningWinMaxInCTERows {
			return false
		}
		return true
	default:
		return false
	}
}

func rewritePositiveSmallCTEInSubqueries(ec *extendedExecCtx, where Expr) (Expr, bool, error) {
	if where == nil {
		return nil, true, nil
	}
	switch n := where.(type) {
	case *BinaryExpr:
		if n.Op != query.OpAnd {
			if exprHasAnySubquery(n) {
				return nil, false, nil
			}
			return n, true, nil
		}
		l, okl, err := rewritePositiveSmallCTEInSubqueries(ec, n.Left)
		if err != nil || !okl {
			return nil, false, err
		}
		r, okr, err := rewritePositiveSmallCTEInSubqueries(ec, n.Right)
		if err != nil || !okr {
			return nil, false, err
		}
		if l == n.Left && r == n.Right {
			return n, true, nil
		}
		cp := *n
		cp.Left, cp.Right = l, r
		return &cp, true, nil
	case *InSubqueryExpr:
		if n.Negated || n.Query == nil || n.Query.From.Name == "" {
			return nil, false, nil
		}
		if exprDisallowedForStreamOuter(n.Child) || selectDisallowedForSmallCTEIn(n.Query) {
			return nil, false, nil
		}
		src, ok := ec.ctes[n.Query.From.Name]
		if !ok || src == nil || len(src.rows) == 0 || len(src.rows) > runningWinMaxInCTERows {
			return nil, false, nil
		}
		res, err := ec.evalSelect(n.Query, nil)
		if err != nil {
			return nil, false, err
		}
		if res == nil || len(res.columns) != 1 || len(res.rows) == 0 || len(res.rows) > runningWinMaxInCTERows {
			return nil, false, nil
		}
		// Decline rewriting IN (SELECT ...) to bare literals when the subquery
		// column carries UUID, JSON/JSONB, or PGArray metadata (or non-basic
		// value kinds) that untyped literals would lose during IN comparison.
		if len(res.scalarTypes) > 0 && isUUIDDeclaredType(res.scalarTypes[0]) {
			return nil, false, nil
		}
		if res.isJSONB(0) || res.isDecodedJSON(0) || res.isPGArray(0) {
			return nil, false, nil
		}
		if len(n.Query.Select) == 1 && isUUIDExpr(src.isUUIDColumn, n.Query.Select[0].Expr) {
			return nil, false, nil
		}
		list := make([]Expr, len(res.rows))
		for i, r := range res.rows {
			if len(r) == 0 || r[0].IsNullOrMissing() {
				list[i] = &LiteralExpr{Val: query.NullValue()}
				continue
			}
			switch r[0].Kind {
			case query.KindInt64, query.KindUint64, query.KindFloat64, query.KindBool, query.KindString:
				list[i] = &LiteralExpr{Val: query.CloneValueOwned(r[0])}
			default:
				return nil, false, nil
			}
		}
		return &InExpr{Child: n.Child, List: list, Negated: false}, true, nil
	default:
		if exprHasAnySubquery(where) {
			return nil, false, nil
		}
		return where, true, nil
	}
}

func isEligiblePagesGroupByForRunningWin(ec *extendedExecCtx, pagesQuery *SelectStmt) bool {
	if ec == nil || pagesQuery == nil || ec.mgr == nil {
		return false
	}
	if !exprHasAnySubquery(pagesQuery.Where) {
		return isEligibleInnerGroupBy(ec, pagesQuery, nil)
	}
	if !whereHasPositiveSmallCTEInSubquery(ec, pagesQuery.Where) {
		return false
	}
	// Validate eligibility on a shallow copy with WHERE cleared (we already
	// checked the WHERE conjuncts only contain safe positive IN-subqueries).
	cp := *pagesQuery
	cp.Where = nil
	cp.HasExtended = false
	return isEligibleInnerGroupBy(ec, &cp, nil)
}

func isEligibleRunningSumWindowCTE(ec *extendedExecCtx, pagesQuery, rankedQuery, mainStmt *SelectStmt) bool {
	if ec == nil || pagesQuery == nil || rankedQuery == nil || mainStmt == nil {
		return false
	}
	if !selectIsAggregateLike(mainStmt) || !selectEligibleForOuterStream(mainStmt) {
		return false
	}
	if _, ok := matchRunningSumWindowPlan(rankedQuery, false, nil); !ok {
		return false
	}
	return isEligiblePagesGroupByForRunningWin(ec, pagesQuery)
}

func isEligibleRunningSumWindowMain(ec *extendedExecCtx, pagesQuery, mainStmt *SelectStmt) bool {
	if ec == nil || pagesQuery == nil || mainStmt == nil {
		return false
	}
	if _, ok := matchRunningSumWindowPlan(mainStmt, true, nil); !ok {
		return false
	}
	return isEligiblePagesGroupByForRunningWin(ec, pagesQuery)
}

type runningWinSortRow struct {
	orderKeys []query.Value
	runArgs   []query.Value
	payload   []query.Value
}

type runningWinRunRef struct {
	store   *queryspill.Store
	partIdx int
}

type runningWinIterItem struct {
	row runningWinSortRow
}

type runningWinMergeEntry struct {
	item   runningWinSortRow
	runIdx int
	seq    uint64
	ch     <-chan runningWinIterItem
}

type runningWinMergeHeap struct {
	entries []runningWinMergeEntry
	orderBy []OrderByItem
}

func (h *runningWinMergeHeap) Len() int { return len(h.entries) }
func (h *runningWinMergeHeap) Less(i, j int) bool {
	c := compareRunningWinOrderKeys(h.entries[i].item.orderKeys, h.entries[j].item.orderKeys, h.orderBy)
	if c != 0 {
		return c < 0
	}
	if h.entries[i].runIdx != h.entries[j].runIdx {
		return h.entries[i].runIdx < h.entries[j].runIdx
	}
	return h.entries[i].seq < h.entries[j].seq
}
func (h *runningWinMergeHeap) Swap(i, j int) { h.entries[i], h.entries[j] = h.entries[j], h.entries[i] }
func (h *runningWinMergeHeap) Push(x any)    { h.entries = append(h.entries, x.(runningWinMergeEntry)) }
func (h *runningWinMergeHeap) Pop() any {
	n := len(h.entries)
	it := h.entries[n-1]
	h.entries = h.entries[:n-1]
	return it
}

func compareRunningWinOrderKeys(a, b []query.Value, orderBy []OrderByItem) int {
	for k, ob := range orderBy {
		nullsLast := ob.NullsLast
		if !ob.HasNullsOrder {
			nullsLast = !ob.Desc
		}
		if cmp := query.CompareForSort(a[k], b[k], query.NullSemanticsSQL, ob.Desc, nullsLast); cmp != 0 {
			return cmp
		}
	}
	return 0
}

func estimateRunningWinRowBytes(row *runningWinSortRow) int64 {
	b := int64(unsafe.Sizeof(runningWinSortRow{})) + 48
	for _, v := range row.orderKeys {
		b += estimateValueBytes(v)
	}
	for _, v := range row.runArgs {
		b += estimateValueBytes(v)
	}
	for _, v := range row.payload {
		b += estimateValueBytes(v)
	}
	return b
}

func appendRunningWinRecord(dst []byte, row *runningWinSortRow) ([]byte, error) {
	var err error
	for i := range row.orderKeys {
		dst, err = query.EncodeStage2Value(dst, row.orderKeys[i])
		if err != nil {
			return nil, err
		}
	}
	for i := range row.runArgs {
		dst, err = query.EncodeStage2Value(dst, row.runArgs[i])
		if err != nil {
			return nil, err
		}
	}
	for i := range row.payload {
		dst, err = query.EncodeStage2Value(dst, row.payload[i])
		if err != nil {
			return nil, err
		}
	}
	return dst, nil
}

func decodeRunningWinRecord(src []byte, nOrder, nRunArgs, nPayload int) (runningWinSortRow, int, error) {
	pos := 0
	orderKeys := make([]query.Value, nOrder)
	for i := 0; i < nOrder; i++ {
		v, used, err := query.DecodeStage2Value(src[pos:])
		if err != nil {
			return runningWinSortRow{}, 0, err
		}
		orderKeys[i] = v
		pos += used
	}
	runArgs := make([]query.Value, nRunArgs)
	for i := 0; i < nRunArgs; i++ {
		v, used, err := query.DecodeStage2Value(src[pos:])
		if err != nil {
			return runningWinSortRow{}, 0, err
		}
		runArgs[i] = v
		pos += used
	}
	payload := make([]query.Value, nPayload)
	for i := 0; i < nPayload; i++ {
		v, used, err := query.DecodeStage2Value(src[pos:])
		if err != nil {
			return runningWinSortRow{}, 0, err
		}
		payload[i] = v
		pos += used
	}
	return runningWinSortRow{orderKeys: orderKeys, runArgs: runArgs, payload: payload}, pos, nil
}

func writeSortedRunningWinRun(
	store *queryspill.Store,
	partIdx int,
	rows []runningWinSortRow,
	chunkCap int,
) error {
	var buf []byte
	var recBuf []byte
	recs := 0
	for i := range rows {
		recBuf = recBuf[:0]
		var err error
		recBuf, err = appendRunningWinRecord(recBuf, &rows[i])
		if err != nil {
			return err
		}
		if recs > 0 && len(buf)+len(recBuf) > chunkCap {
			if err := store.AppendChunk(partIdx, buf, recs); err != nil {
				return err
			}
			buf = buf[:0]
			recs = 0
		}
		if len(recBuf) > chunkCap {
			if err := store.AppendChunk(partIdx, recBuf, 1); err != nil {
				return err
			}
			continue
		}
		buf = append(buf, recBuf...)
		recs++
	}
	if recs > 0 {
		if err := store.AppendChunk(partIdx, buf, recs); err != nil {
			return err
		}
	}
	return nil
}

func mergeRunningWinRuns(
	ctx context.Context,
	runs []runningWinRunRef,
	orderBy []OrderByItem,
	nOrder, nRunArgs, nPayload int,
	emit func(runningWinSortRow) error,
) error {
	if len(runs) == 0 {
		return nil
	}
	stopCh := make(chan struct{})
	var wg sync.WaitGroup
	errChs := make([]chan error, len(runs))
	itemChs := make([]chan runningWinIterItem, len(runs))

	for i, ref := range runs {
		itemCh := make(chan runningWinIterItem)
		errCh := make(chan error, 1)
		itemChs[i] = itemCh
		errChs[i] = errCh
		wg.Add(1)
		go func(r runningWinRunRef, out chan<- runningWinIterItem, errOut chan<- error) {
			defer wg.Done()
			defer close(out)
			var scratch []byte
			err := r.store.ForEachChunk(ctx, r.partIdx, &scratch, func(chunk []byte, recs int) error {
				pos := 0
				for k := 0; k < recs; k++ {
					row, used, decErr := decodeRunningWinRecord(chunk[pos:], nOrder, nRunArgs, nPayload)
					if decErr != nil {
						return decErr
					}
					pos += used
					select {
					case out <- runningWinIterItem{row: row}:
					case <-stopCh:
						return errRunningWinStopIter
					}
				}
				return nil
			})
			if errors.Is(err, errRunningWinStopIter) {
				err = nil
			}
			errOut <- err
		}(ref, itemCh, errCh)
	}
	defer func() {
		close(stopCh)
		wg.Wait()
	}()

	h := &runningWinMergeHeap{orderBy: orderBy}
	seqs := make([]uint64, len(runs))
	for i := range runs {
		it, ok := <-itemChs[i]
		if !ok {
			if err := <-errChs[i]; err != nil {
				return err
			}
			continue
		}
		heap.Push(h, runningWinMergeEntry{item: it.row, runIdx: i, seq: seqs[i], ch: itemChs[i]})
		seqs[i]++
	}
	for h.Len() > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		top := heap.Pop(h).(runningWinMergeEntry)
		if err := emit(top.item); err != nil {
			return err
		}
		if next, ok := <-top.ch; ok {
			heap.Push(h, runningWinMergeEntry{item: next.row, runIdx: top.runIdx, seq: seqs[top.runIdx], ch: top.ch})
			seqs[top.runIdx]++
		}
	}
	for i := range errChs {
		if err := <-errChs[i]; err != nil {
			return err
		}
	}
	return nil
}

func tryEvalRunningSumWindowSpill(
	ec *extendedExecCtx,
	mainStmt *SelectStmt,
	pagesCTE *CTEDef,
	rankedCTE *CTEDef,
) (*memTable, bool, error) {
	return tryEvalRunningSumWindowSpillWithPostProj(ec, mainStmt, pagesCTE, rankedCTE, nil)
}

func tryEvalRunningSumWindowSpillWithPostProj(
	ec *extendedExecCtx,
	mainStmt *SelectStmt,
	pagesCTE *CTEDef,
	rankedCTE *CTEDef,
	bandsCTE *CTEDef,
) (*memTable, bool, error) {
	if ec == nil || mainStmt == nil || pagesCTE == nil || pagesCTE.Query == nil {
		return nil, false, nil
	}
	if ec.mgr == nil || ec.loadTable != nil || ec.opts.MaxResultBytes > 0 {
		return nil, false, nil
	}
	if err := ec.ctx.Err(); err != nil {
		return nil, true, err
	}

	isShapeA := rankedCTE != nil
	winStmt := mainStmt
	if isShapeA {
		winStmt = rankedCTE.Query
		if !selectIsAggregateLike(mainStmt) || !selectEligibleForOuterStream(mainStmt) {
			return nil, false, nil
		}
	}
	winPlan, ok := matchRunningSumWindowPlan(winStmt, !isShapeA, nil)
	if !ok {
		return nil, false, nil
	}

	// Copy pages query and optionally resolve positive small-CTE IN subqueries.
	pagesQuery := *pagesCTE.Query
	if exprHasAnySubquery(pagesQuery.Where) {
		rewritten, okRew, rewErr := rewritePositiveSmallCTEInSubqueries(ec, pagesQuery.Where)
		if rewErr != nil {
			return nil, true, rewErr
		}
		if !okRew || exprHasAnySubquery(rewritten) {
			return nil, false, nil
		}
		pagesQuery.Where = rewritten
		pagesQuery.HasExtended = false
	}
	if !isEligibleInnerGroupBy(ec, &pagesQuery, nil) {
		return nil, false, nil
	}

	selIsPart, pErr := selectInvolvesPartitionedParent(ec.mgr, &pagesQuery)
	if pErr != nil {
		return nil, true, pErr
	}
	if selIsPart {
		return nil, false, nil
	}

	col, err := ec.mgr.OpenCollection(pagesQuery.From.Name)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, false, nil
		}
		return nil, true, err
	}
	meta := col.Meta()
	if meta.Options.ColumnStore == nil || !meta.Options.ColumnStore.Enabled || meta.Options.DocumentFormat == collections.DocumentFormatBSON {
		return nil, false, nil
	}

	probeOpts := ec.opts
	if !selectStmtReferencesIDOrDoc(&pagesQuery) {
		probeOpts.OmitRowID = true
		probeOpts.SkipOrderByDocIDTieBreak = true
	}
	var sinkRows atomic.Int64
	var sinkErr error
	var feedRow func([]query.Value) error
	probeOpts.GroupRowSink = func(r query.Row) error {
		if sinkErr != nil {
			return sinkErr
		}
		if err := ec.ctx.Err(); err != nil {
			sinkErr = err
			return err
		}
		sinkRows.Add(1)
		if err := feedRow(r.Values); err != nil {
			sinkErr = err
			return err
		}
		return nil
	}

	cs, err := compileSelectWithContext(ec.ctx, col, ec.mgr, &pagesQuery, ec.params, probeOpts, DatabaseNameFromContext(ec.ctx))
	if err != nil {
		if errors.Is(err, ErrUnsupportedSQL) || errors.Is(err, query.ErrUnsupportedPlan) {
			return nil, false, nil
		}
		return nil, true, err
	}
	if cs.LimitZero {
		return nil, false, nil
	}

	innerCols := cs.Columns
	if len(innerCols) == 0 {
		innerCols = cs.Plan.OutputColumns()
	}
	pagesSchema := newMemTable(innerCols)
	pagesSchema.asPGArrayCols = cs.AsPGArrayCols
	pagesSchema.asJSONBCols = cs.AsJSONBCols
	pagesSchema.decodedJSONCols = cs.DecodedJSONCols
	if len(cs.DocBackedCols) > 0 {
		pagesSchema.docBackedCols = cs.DocBackedCols
	} else {
		pagesSchema.markNativeProjectionDocBackedCols(&pagesQuery)
	}
	pagesSchema.markNativeProjectionScalarTypes(&pagesQuery, meta.Options.RowSchema)
	if len(pagesCTE.Columns) > 0 {
		if len(pagesCTE.Columns) != len(pagesSchema.columns) {
			return nil, false, nil
		}
		renamed := newMemTable(pagesCTE.Columns)
		renamed.inheritColumnMetadata(pagesSchema)
		pagesSchema = renamed
	} else {
		pagesSchema = normalizeDerivedMemTable(pagesSchema, &pagesQuery)
	}
	pagesSchema.databaseName = DatabaseNameFromContext(ec.ctx)
	pagesSchema.catalogCtx = ec.ctx
	pagesSchema.sessionLookup = SessionParamLookupFromContext(ec.ctx)

	winSrc := pagesSchema.cloneWithAlias(winStmt.From.Alias, winStmt.From.Name)
	// Re-match with full source/CTE columns reserved so synthetic __rswin_N
	// names never collide with real columns (e.g. a CTE exposing __rswin_0).
	winPlan, ok = matchRunningSumWindowPlan(winStmt, !isShapeA, winSrc.columns)
	if !ok {
		return nil, false, nil
	}
	var filterCE *compiledMemExpr
	if winStmt.Where != nil {
		filterCE, err = compileMemExpr(winStmt.Where, winSrc, ec.params)
		if err != nil {
			return nil, false, nil
		}
	}
	orderCEs := make([]*compiledMemExpr, len(winPlan.orderBy))
	for i, ob := range winPlan.orderBy {
		orderCEs[i], err = compileMemExpr(ob.Expr, winSrc, ec.params)
		if err != nil {
			return nil, false, nil
		}
	}
	runArgCEs := make([]*compiledMemExpr, len(winPlan.runningIdxs))
	for i, wi := range winPlan.runningIdxs {
		w := winPlan.wins[wi]
		if w.star {
			continue
		}
		runArgCEs[i], err = compileMemExpr(w.argExpr, winSrc, ec.params)
		if err != nil {
			return nil, false, nil
		}
	}
	totArgCEs := make([]*compiledMemExpr, len(winPlan.totalIdxs))
	for i, wi := range winPlan.totalIdxs {
		w := winPlan.wins[wi]
		if w.star {
			continue
		}
		totArgCEs[i], err = compileMemExpr(w.argExpr, winSrc, ec.params)
		if err != nil {
			return nil, false, nil
		}
	}

	// Build ranked evaluation schema = [pages cols..., __rswin_0..].
	rankedEvalCols := make([]string, 0, len(winSrc.columns)+len(winPlan.wins))
	rankedEvalCols = append(rankedEvalCols, winSrc.columns...)
	for _, w := range winPlan.wins {
		rankedEvalCols = append(rankedEvalCols, w.synName)
	}
	rankedEvalSchema := newMemTable(rankedEvalCols)
	rankedEvalSchema.inheritColumnMetadata(winSrc)
	rankedEvalSchema.databaseName = winSrc.databaseName
	rankedEvalSchema.catalogCtx = winSrc.catalogCtx
	rankedEvalSchema.sessionLookup = winSrc.sessionLookup
	rankedEvalSchema = rankedEvalSchema.cloneWithAlias(winStmt.From.Alias, winStmt.From.Name)
	// Preserve scalar types for window outputs.
	winSrcScope := winSrc.exprTypeScope()
	for wi, w := range winPlan.wins {
		colIdx := len(winSrc.columns) + wi
		t := InferExprType(w.fn, winSrcScope)
		setMemScalarType(&rankedEvalSchema.scalarTypes, colIdx, sqlTypeToMemScalarString(t))
	}

	projCEs := make([]*compiledMemExpr, len(winPlan.rewritItems))
	rankedOutCols := make([]string, len(winPlan.rewritItems))
	nameTbl := newMemTable(nil)
	for i, item := range winPlan.rewritItems {
		projCEs[i], err = compileMemExpr(item.Expr, rankedEvalSchema, ec.params)
		if err != nil {
			return nil, false, nil
		}
		if isShapeA && len(rankedCTE.Columns) > 0 {
			if len(rankedCTE.Columns) != len(winPlan.rewritItems) {
				return nil, false, nil
			}
			rankedOutCols[i] = rankedCTE.Columns[i]
		} else if item.Alias != "" {
			rankedOutCols[i] = item.Alias
		} else {
			rankedOutCols[i] = nameTbl.defaultProjectionName(winStmt.Select[i].Expr, fmt.Sprintf("col%d", i))
		}
	}
	rankedOutSchema := newMemTable(rankedOutCols)
	rankedOutSchema.databaseName = winSrc.databaseName
	rankedOutSchema.catalogCtx = winSrc.catalogCtx
	rankedOutSchema.sessionLookup = winSrc.sessionLookup
	for i, item := range winPlan.rewritItems {
		applyStreamExprColumnMeta(rankedOutSchema, i, item.Expr, projCEs[i], rankedEvalSchema)
	}
	if !isShapeA || len(rankedCTE.Columns) == 0 {
		rankedOutSchema = normalizeDerivedMemTable(rankedOutSchema, winStmt)
	}

	var postProj *compiledStreamProjStage
	var outerAcc *streamGroupAccumulator
	var outTbl *memTable
	if isShapeA {
		outerSrc := rankedOutSchema
		if bandsCTE != nil {
			if bandsCTE.Query == nil {
				return nil, false, nil
			}
			var bOutCols []string
			if len(bandsCTE.Columns) > 0 {
				if len(bandsCTE.Columns) != len(bandsCTE.Query.Select) {
					return nil, false, nil
				}
				bOutCols = append([]string(nil), bandsCTE.Columns...)
			}
			ps := []streamProjStage{{
				stmt:      bandsCTE.Query,
				fromAlias: bandsCTE.Query.From.Alias,
				fromName:  bandsCTE.Query.From.Name,
				filter:    bandsCTE.Query.Where,
				items:     bandsCTE.Query.Select,
				outCol:    bOutCols,
			}}
			compiled, nextSchema, okP := compileStreamProjStages(ps, rankedOutSchema, ec.params)
			if !okP || len(compiled) != 1 {
				return nil, false, nil
			}
			postProj = &compiled[0]
			outerSrc = nextSchema
		}
		outerSpec, ok2 := compileStreamGroupStage(&streamGroupStageSpec{stmt: mainStmt}, outerSrc, ec.params)
		if !ok2 {
			return nil, false, nil
		}
		outerAcc = newStreamGroupAccumulator(outerSpec, ec.budget, 0)
	} else {
		outTbl = newMemTable(rankedOutSchema.columns)
		outTbl.inheritColumnMetadata(rankedOutSchema)
		outTbl.databaseName = rankedOutSchema.databaseName
		outTbl.catalogCtx = rankedOutSchema.catalogCtx
		outTbl.sessionLookup = rankedOutSchema.sessionLookup
	}

	// Budget planning for sorted runs + k-way merge.
	var (
		spillMaxMem int64
		runBudget   int64
		spillCur    atomic.Int64
		spillPk     atomic.Int64
		fanIn       = runningWinMaxMergeFan
		chunkCap    = 16 << 10
	)
	if ec.budget != nil && ec.budget.limit > 0 {
		rem := ec.budget.limit - ec.budget.used
		if rem <= 0 {
			return nil, true, query.ErrMemoryLimitExceeded
		}
		spillMaxMem = rem
		runBudget = rem / 2
		if runBudget < 16<<10 && rem >= 16<<10 {
			runBudget = 16 << 10
		} else if runBudget == 0 {
			runBudget = rem
		}
		if spillMaxMem < 128<<10 {
			fanIn = 2
		} else if spillMaxMem < 512<<10 {
			fanIn = 4
		}
		if c := int(spillMaxMem / (int64(fanIn) * 4)); c < chunkCap {
			if c < 1024 {
				c = 1024
			}
			chunkCap = c
		}
	}

	var (
		allStores []*queryspill.Store
		curStore  *queryspill.Store
		curPart   int
		runs      []runningWinRunRef
		run       []runningWinSortRow
		runMem    int64
	)
	defer func() {
		if runMem > 0 && ec.budget != nil {
			ec.budget.releaseBytes(runMem)
			runMem = 0
		}
		for _, st := range allStores {
			st.Close()
		}
	}()

	ensureCurStore := func() error {
		if curStore != nil && curPart < runningWinRunsPerStore {
			return nil
		}
		if curStore != nil {
			if err := curStore.SealForRead(); err != nil {
				return err
			}
			curStore = nil
		}
		st := queryspill.NewWithMaxOpen(
			runningWinRunsPerStore,
			1,
			spillMaxMem,
			&spillCur,
			&spillPk,
			"",
			queryspill.WithTempDirPrefix("treedb-win-runsum-*"),
			queryspill.WithErrMemoryLimit(query.ErrMemoryLimitExceeded),
		)
		allStores = append(allStores, st)
		curStore = st
		curPart = 0
		return nil
	}

	flushRun := func() error {
		if len(run) == 0 {
			return nil
		}
		sort.SliceStable(run, func(i, j int) bool {
			return compareRunningWinOrderKeys(run[i].orderKeys, run[j].orderKeys, winPlan.orderBy) < 0
		})
		if err := ensureCurStore(); err != nil {
			return err
		}
		if err := writeSortedRunningWinRun(curStore, curPart, run, chunkCap); err != nil {
			return err
		}
		if len(runs) == 0 {
			runningSumWindowSpillEvents.Add(1)
		}
		runningSumWindowSpillRuns.Add(1)
		runs = append(runs, runningWinRunRef{store: curStore, partIdx: curPart})
		curPart++
		run = run[:0]
		if runMem > 0 && ec.budget != nil {
			ec.budget.releaseBytes(runMem)
			runMem = 0
		}
		return nil
	}

	totAccs := make([]windowAggAcc, len(winPlan.totalIdxs))
	for i, wi := range winPlan.totalIdxs {
		w := winPlan.wins[wi]
		totAccs[i] = windowAggAcc{op: w.op, star: w.star}
	}

	feedRow = func(raw []query.Value) error {
		row := raw
		if len(cs.JoinExtracts) > 0 {
			extracted := make([]query.Value, len(innerCols))
			for _, je := range cs.JoinExtracts {
				if je.OutColIdx >= len(extracted) {
					continue
				}
				var v query.Value
				if je.SourceColIdx >= 0 && je.SourceColIdx < len(raw) {
					v = raw[je.SourceColIdx]
				}
				if je.Field != "" {
					v = lookupObjectPath(v, je.Field)
				}
				extracted[je.OutColIdx] = v
			}
			row = extracted
		} else if len(row) != len(innerCols) {
			padded := make([]query.Value, len(innerCols))
			for i := range padded {
				if i < len(row) {
					padded[i] = row[i]
				} else {
					padded[i] = query.NullValue()
				}
			}
			row = padded
		}
		if filterCE != nil {
			keep, fErr := filterCE.evalBool(row)
			if fErr != nil {
				return fErr
			}
			if !keep {
				return nil
			}
		}
		orderKeys := make([]query.Value, len(orderCEs))
		for i, ce := range orderCEs {
			v, oErr := ce.eval(row)
			if oErr != nil {
				return oErr
			}
			orderKeys[i] = query.CloneValueOwned(v)
		}
		runArgs := make([]query.Value, len(runArgCEs))
		for i, ce := range runArgCEs {
			if ce == nil {
				runArgs[i] = query.Int64Value(1)
				continue
			}
			v, aErr := ce.eval(row)
			if aErr != nil {
				return aErr
			}
			runArgs[i] = query.CloneValueOwned(v)
		}
		for i, ce := range totArgCEs {
			if ce == nil {
				totAccs[i].add(query.Int64Value(1))
				continue
			}
			v, tErr := ce.eval(row)
			if tErr != nil {
				return tErr
			}
			totAccs[i].add(v)
		}
		payload := make([]query.Value, len(row))
		for i := range row {
			payload[i] = query.CloneValueOwned(row[i])
		}
		sr := runningWinSortRow{
			orderKeys: orderKeys,
			runArgs:   runArgs,
			payload:   payload,
		}
		est := estimateRunningWinRowBytes(&sr)
		if runBudget > 0 && runMem+est > runBudget && len(run) > 0 {
			if err := flushRun(); err != nil {
				return err
			}
		}
		if runBudget > 0 && runMem+est > runBudget {
			return query.ErrMemoryLimitExceeded
		}
		if err := ec.budget.addBytes(est); err != nil {
			return err
		}
		runMem += est
		run = append(run, sr)
		return nil
	}

	// Execute inner native GROUP BY streaming into feedRow.
	res, err := cs.Plan.Execute(ec.ctx)
	if sinkErr != nil {
		return nil, true, sinkErr
	}
	if err != nil {
		if sinkRows.Load() > 0 {
			return nil, true, err
		}
		if errors.Is(err, ErrUnsupportedSQL) || errors.Is(err, query.ErrUnsupportedPlan) {
			return nil, false, nil
		}
		return nil, true, err
	}
	if sinkRows.Load() == 0 && res != nil && len(res.Rows) > 0 {
		for _, r := range res.Rows {
			if err := ec.ctx.Err(); err != nil {
				return nil, true, err
			}
			sinkRows.Add(1)
			if err := feedRow(r.Values); err != nil {
				return nil, true, err
			}
		}
	}

	// Compute finalized global total-window values.
	totVals := make([]query.Value, len(winPlan.totalIdxs))
	for i := range totAccs {
		totVals[i] = totAccs[i].result()
	}

	// Prepare running window accumulators and row emitter.
	runAccs := make([]windowAggAcc, len(winPlan.runningIdxs))
	for i, wi := range winPlan.runningIdxs {
		w := winPlan.wins[wi]
		runAccs[i] = windowAggAcc{op: w.op, star: w.star}
	}
	evalRowBuf := make([]query.Value, len(winSrc.columns)+len(winPlan.wins))
	emitOutBuf := make([]query.Value, len(projCEs))
	var postProjBuf []query.Value
	if postProj != nil {
		postProjBuf = make([]query.Value, len(postProj.exprs))
	}
	emitSortedRow := func(sr runningWinSortRow) error {
		copy(evalRowBuf, sr.payload)
		for i, wi := range winPlan.runningIdxs {
			runAccs[i].add(sr.runArgs[i])
			evalRowBuf[len(winSrc.columns)+wi] = runAccs[i].result()
		}
		for i, wi := range winPlan.totalIdxs {
			evalRowBuf[len(winSrc.columns)+wi] = totVals[i]
		}
		if isShapeA {
			for i, ce := range projCEs {
				v, pErr := ce.eval(evalRowBuf)
				if pErr != nil {
					return pErr
				}
				emitOutBuf[i] = v
			}
			cur := emitOutBuf
			if postProj != nil {
				keep, pErr := postProj.evalInto(postProjBuf, cur)
				if pErr != nil {
					return pErr
				}
				if !keep {
					return nil
				}
				cur = postProjBuf
			}
			return outerAcc.add(cur)
		}
		outRow := make([]query.Value, len(projCEs))
		for i, ce := range projCEs {
			v, pErr := ce.eval(evalRowBuf)
			if pErr != nil {
				return pErr
			}
			outRow[i] = v
		}
		if err := ec.budget.addValues(outRow); err != nil {
			return err
		}
		outTbl.rows = append(outTbl.rows, outRow)
		return nil
	}

	nOrder := len(orderCEs)
	nRunArgs := len(runArgCEs)
	nPayload := len(winSrc.columns)

	if len(runs) == 0 {
		sort.SliceStable(run, func(i, j int) bool {
			return compareRunningWinOrderKeys(run[i].orderKeys, run[j].orderKeys, winPlan.orderBy) < 0
		})
		for i := range run {
			if i&1023 == 0 {
				if err := ec.ctx.Err(); err != nil {
					return nil, true, err
				}
			}
			if err := emitSortedRow(run[i]); err != nil {
				return nil, true, err
			}
		}
		if runMem > 0 && ec.budget != nil {
			ec.budget.releaseBytes(runMem)
			runMem = 0
		}
		run = nil
	} else {
		if len(run) > 0 {
			if err := flushRun(); err != nil {
				return nil, true, err
			}
		}
		if curStore != nil {
			if err := curStore.SealForRead(); err != nil {
				return nil, true, err
			}
			curStore = nil
		}
		for len(runs) > fanIn {
			partsForPass := (len(runs) + fanIn - 1) / fanIn
			nextStore := queryspill.NewWithMaxOpen(
				partsForPass,
				1,
				spillMaxMem,
				&spillCur,
				&spillPk,
				"",
				queryspill.WithTempDirPrefix("treedb-win-runsum-m-*"),
				queryspill.WithErrMemoryLimit(query.ErrMemoryLimitExceeded),
			)
			allStores = append(allStores, nextStore)
			var nextRuns []runningWinRunRef
			for idx := 0; idx < len(runs); idx += fanIn {
				end := idx + fanIn
				if end > len(runs) {
					end = len(runs)
				}
				batch := runs[idx:end]
				if len(batch) == 1 {
					nextRuns = append(nextRuns, batch[0])
					continue
				}
				outPart := len(nextRuns)
				var buf []byte
				var recBuf []byte
				recs := 0
				mErr := mergeRunningWinRuns(ec.ctx, batch, winPlan.orderBy, nOrder, nRunArgs, nPayload, func(sr runningWinSortRow) error {
					recBuf = recBuf[:0]
					var eErr error
					recBuf, eErr = appendRunningWinRecord(recBuf, &sr)
					if eErr != nil {
						return eErr
					}
					if recs > 0 && len(buf)+len(recBuf) > chunkCap {
						if err := nextStore.AppendChunk(outPart, buf, recs); err != nil {
							return err
						}
						buf = buf[:0]
						recs = 0
					}
					if len(recBuf) > chunkCap {
						return nextStore.AppendChunk(outPart, recBuf, 1)
					}
					buf = append(buf, recBuf...)
					recs++
					return nil
				})
				if mErr == nil && recs > 0 {
					mErr = nextStore.AppendChunk(outPart, buf, recs)
				}
				for _, r := range batch {
					r.store.ReleasePartition(r.partIdx)
				}
				if mErr != nil {
					return nil, true, mErr
				}
				nextRuns = append(nextRuns, runningWinRunRef{store: nextStore, partIdx: outPart})
			}
			if err := nextStore.SealForRead(); err != nil {
				return nil, true, err
			}
			runs = nextRuns
		}
		if err := mergeRunningWinRuns(ec.ctx, runs, winPlan.orderBy, nOrder, nRunArgs, nPayload, emitSortedRow); err != nil {
			for _, r := range runs {
				r.store.ReleasePartition(r.partIdx)
			}
			return nil, true, err
		}
		for _, r := range runs {
			r.store.ReleasePartition(r.partIdx)
		}
	}

	runningSumWindowHits.Add(1)
	if isShapeA {
		finalTbl, err := outerAcc.finalize(ec)
		if err != nil {
			return nil, true, err
		}
		return finalTbl, true, nil
	}
	return outTbl, true, nil
}
