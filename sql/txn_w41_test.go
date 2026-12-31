package sql

import (
	"bytes"
	"errors"
	"math"
	"testing"

	"treedb.dev/collections"
)

func TestW41_3_ApplyIntoCoreFastFlatJSONSingleIntInc(t *testing.T) {
	col := &collections.RowColumnDef{
		Name: "balance",
		Type: collections.RowColInt64,
	}
	op := compiledUpdateOp{
		Path:     "balance",
		Kind:     updateOpInc,
		DeltaI64: 15,
		RowCol:   col,
	}
	state := &sqlRCRebaseBatchState{
		format: collections.DocumentFormatJSON,
	}
	doc := []byte(`{"balance":100,"id":7}`)

	// 1. Direct flat-JSON single-int64 inc uses patchSlab without reallocating.
	slab := newSQLPatchDocSlab(8)
	defer slab.release()
	got1, chg1, err := state.applyIntoCore([]byte("7"), []compiledUpdateOp{op}, false, doc, nil, nil, nil, &slab, false, false)
	if err != nil || !chg1 {
		t.Fatalf("applyIntoCore(inc=15): got=%q chg=%v err=%v", got1, chg1, err)
	}
	if string(got1) != `{"balance":115,"id":7}` {
		t.Fatalf("got=%q, want=%q", got1, `{"balance":115,"id":7}`)
	}
	if slab.off != len(got1) || slab.chunk == nil || &got1[0] != &slab.chunk[0] {
		t.Fatalf("expected got1 written at slab offset 0 (off=%d len=%d)", slab.off, len(got1))
	}

	// Second call advances slab.off cleanly without aliasing got1.
	op2 := op
	op2.DeltaI64 = 5
	got2, chg2, err := state.applyIntoCore([]byte("7"), []compiledUpdateOp{op2}, false, got1, nil, nil, nil, &slab, false, false)
	if err != nil || !chg2 {
		t.Fatalf("applyIntoCore(inc=5): got=%q chg=%v err=%v", got2, chg2, err)
	}
	if string(got2) != `{"balance":120,"id":7}` {
		t.Fatalf("got2=%q, want=%q", got2, `{"balance":120,"id":7}`)
	}
	if string(got1) != `{"balance":115,"id":7}` {
		t.Fatalf("got1 mutated by second call: %q", got1)
	}
	if slab.off != len(got1)+len(got2) {
		t.Fatalf("slab.off=%d, want=%d", slab.off, len(got1)+len(got2))
	}

	// 2. Unchanged (!chg) when DeltaI64 == 0 does not advance slab.off.
	zeroOp := op
	zeroOp.DeltaI64 = 0
	offBefore := slab.off
	gotZero, chgZero, errZero := state.applyIntoCore([]byte("7"), []compiledUpdateOp{zeroOp}, false, doc, nil, nil, nil, &slab, false, false)
	if errZero != nil || chgZero || gotZero != nil || slab.off != offBefore {
		t.Fatalf("zero delta: got=%v chg=%v err=%v off=%d (want %d)", gotZero, chgZero, errZero, slab.off, offBefore)
	}

	// 3. Overflow returns SQLSTATE 22003 and leaves slab.off unchanged.
	overDoc := []byte(`{"balance":9223372036854775800,"id":7}`)
	_, chgOver, errOver := state.applyIntoCore([]byte("7"), []compiledUpdateOp{op}, false, overDoc, nil, nil, nil, &slab, false, false)
	var se *SQLStateError
	if !errors.As(errOver, &se) || se.Code != "22003" || chgOver || slab.off != offBefore {
		t.Fatalf("overflow: chg=%v err=%v off=%d (want 22003, off=%d)", chgOver, errOver, slab.off, offBefore)
	}

	// 4. Overlapping dst falls back to fresh allocation without corrupting doc.
	aliasBuf := append(make([]byte, 0, len(doc)+32), doc...)
	aliasOut, chgAlias, handledAlias, errAlias := tryFastFlatJSONGuardAndSingleIntIncIntoCore(aliasBuf[:0], aliasBuf, "", false, sqlSimpleIntGuard{}, op, true)
	if errAlias != nil || !handledAlias || !chgAlias {
		t.Fatalf("alias call: chg=%v handled=%v err=%v", chgAlias, handledAlias, errAlias)
	}
	if string(aliasOut) != `{"balance":115,"id":7}` || !bytes.Equal(aliasBuf, doc) {
		t.Fatalf("alias corruption: out=%q buf=%q wantBuf=%q", aliasOut, aliasBuf, doc)
	}

	// 5. Stateless commit-time rebase uses skipNarrowCheck=true cleanly.
	state.single = []compiledUpdateOp{op}
	dst := make([]byte, 0, 64)
	statelessOut, sChg, sHandled, sErr := state.tryApplyCommitRebaseStatelessInto(0, doc, dst)
	if sErr != nil || !sHandled || !sChg || string(statelessOut) != `{"balance":115,"id":7}` {
		t.Fatalf("stateless: out=%q chg=%v handled=%v err=%v", statelessOut, sChg, sHandled, sErr)
	}
}

func TestW41_3_NarrowIntChecksPreserved(t *testing.T) {
	narrowCol := &collections.RowColumnDef{
		Name:         "cnt",
		Type:         collections.RowColInt64,
		DeclaredType: "SMALLINT",
	}
	op := compiledUpdateOp{
		Path:     "cnt",
		Kind:     updateOpInc,
		DeltaI64: 1,
		RowCol:   narrowCol,
	}
	doc := []byte(`{"cnt":32767,"id":1}`)

	// 1. Wrapper (skipNarrowCheck=false) MUST preserve checkDocSignedIncInt64OK
	// and decline to handle narrow-int overflow so the full validator rejects it.
	if out, chg, handled, err := tryFastFlatJSONGuardAndSingleIntIncInto(nil, doc, "", false, sqlSimpleIntGuard{}, op); err != nil || handled || chg || out != nil {
		t.Fatalf("wrapper narrow overflow: out=%q chg=%v handled=%v err=%v (want unhandled)", out, chg, handled, err)
	}
	// Core with skipNarrowCheck=false matches wrapper.
	if out, chg, handled, err := tryFastFlatJSONGuardAndSingleIntIncIntoCore(nil, doc, "", false, sqlSimpleIntGuard{}, op, false); err != nil || handled || chg || out != nil {
		t.Fatalf("core(skip=false) narrow overflow: out=%q chg=%v handled=%v err=%v (want unhandled)", out, chg, handled, err)
	}

	// 2. Same check for INT32 upper bound (math.MaxInt32).
	intCol := &collections.RowColumnDef{
		Name:         "cnt",
		Type:         collections.RowColInt64,
		DeclaredType: "INTEGER",
	}
	intOp := op
	intOp.RowCol = intCol
	intDoc := []byte(`{"cnt":2147483647,"id":1}`)
	if out, chg, handled, err := tryFastFlatJSONGuardAndSingleIntIncInto(nil, intDoc, "", false, sqlSimpleIntGuard{}, intOp); err != nil || handled || chg || out != nil {
		t.Fatalf("wrapper INT overflow: out=%q chg=%v handled=%v err=%v (want unhandled)", out, chg, handled, err)
	}

	// 3. applyIntoCore with s.hasNarrowIntInc=true MUST NOT take the fast path
	// and MUST reject SMALLINT overflow via checkSignedIntWidthBounds.
	schema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			*narrowCol,
		},
	}
	state := &sqlRCRebaseBatchState{
		format:          collections.DocumentFormatJSON,
		schema:          schema,
		effSchema:       schema,
		hasNarrowIntInc: true,
		single:          []compiledUpdateOp{op},
	}
	if _, _, handled, _ := state.tryApplyCommitRebaseStatelessInto(0, doc, nil); handled {
		t.Fatalf("expected tryApplyCommitRebaseStatelessInto to decline when hasNarrowIntInc=true")
	}
	_, chg, err := state.applyIntoCore([]byte("1"), []compiledUpdateOp{op}, true, doc, nil, nil, nil, nil, false, false)
	if err == nil || chg {
		t.Fatalf("expected applyIntoCore to reject SMALLINT overflow (>%d), got chg=%v err=%v", math.MaxInt16, chg, err)
	}
	var se *SQLStateError
	if !errors.As(err, &se) || se.Code != "22003" {
		t.Fatalf("expected SQLSTATE 22003 for SMALLINT overflow, got %v", err)
	}
}
