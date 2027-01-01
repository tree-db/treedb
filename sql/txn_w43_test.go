package sql

import (
	"bytes"
	"errors"
	"math"
	"sync"
	"testing"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func TestW43_1_ApplyCommitRebaseUsesCommitPatchSlab(t *testing.T) {
	col := &collections.RowColumnDef{
		Name: "balance",
		Type: collections.RowColInt64,
	}
	op := compiledUpdateOp{
		Path:     "balance",
		Kind:     updateOpInc,
		DeltaI64: 7,
		RowCol:   col,
	}
	doc := []byte(`{"balance":100,"id":1}`)

	// 1. Pooled commitPatchSlab: writes into slab chunk, 3-index capped, no aliasing.
	state := &sqlRCRebaseBatchState{
		format: collections.DocumentFormatJSON,
		single: []compiledUpdateOp{op},
		guardSpec: &sqlRCGuardSpec{
			simpleIntColName: "balance",
			simpleIntGuards:  []sqlSimpleIntGuard{{op: query.OpGte, addend: -7, rhs: 0}},
		},
		commitPatchSlab: newPooledSQLPatchDocSlab(8),
	}
	defer state.closeCommitResources()

	got1, chg1, err := state.applyCommitRebase(0, doc)
	if err != nil || !chg1 {
		t.Fatalf("applyCommitRebase(1): got=%q chg=%v err=%v", got1, chg1, err)
	}
	if string(got1) != `{"balance":107,"id":1}` {
		t.Fatalf("got1=%q, want %q", got1, `{"balance":107,"id":1}`)
	}
	if state.commitPatchSlab.chunk == nil || &got1[0] != &state.commitPatchSlab.chunk[0] {
		t.Fatalf("expected got1 backed by commitPatchSlab.chunk[0]")
	}
	if cap(got1) != len(got1) || state.commitPatchSlab.off != len(got1) {
		t.Fatalf("got1 len=%d cap=%d off=%d, want 3-index cap == len == off", len(got1), cap(got1), state.commitPatchSlab.off)
	}

	got2, chg2, err := state.applyCommitRebase(0, got1)
	if err != nil || !chg2 {
		t.Fatalf("applyCommitRebase(2): got=%q chg=%v err=%v", got2, chg2, err)
	}
	if string(got2) != `{"balance":114,"id":1}` {
		t.Fatalf("got2=%q, want %q", got2, `{"balance":114,"id":1}`)
	}
	if string(got1) != `{"balance":107,"id":1}` {
		t.Fatalf("got1 mutated by second rebase: %q", got1)
	}
	if cap(got2) != len(got2) || state.commitPatchSlab.off != len(got1)+len(got2) {
		t.Fatalf("got2 len=%d cap=%d off=%d, want off=%d", len(got2), cap(got2), state.commitPatchSlab.off, len(got1)+len(got2))
	}

	// 2. Max int64 growth (1 byte "0" -> 20 bytes "-9223372036854775808") fits in +32 reserve.
	state.guardSpec = nil
	state.single[0].DeltaI64 = math.MinInt64
	zeroDoc := []byte(`{"balance":0,"id":2}`)
	offBeforeGrow := state.commitPatchSlab.off
	gotGrow, chgGrow, err := state.applyCommitRebase(0, zeroDoc)
	if err != nil || !chgGrow || string(gotGrow) != `{"balance":-9223372036854775808,"id":2}` {
		t.Fatalf("max-growth rebase: got=%q chg=%v err=%v", gotGrow, chgGrow, err)
	}
	if &gotGrow[0] != &state.commitPatchSlab.chunk[offBeforeGrow] || cap(gotGrow) != len(gotGrow) {
		t.Fatalf("expected max-growth rebase inside commitPatchSlab chunk without realloc")
	}

	// 3. No-change (DeltaI64 == 0), guard failure (ErrTxnConflict), and overflow (22003)
	// leave commitPatchSlab.off unchanged.
	state.single[0].DeltaI64 = 0
	offBeforeNoop := state.commitPatchSlab.off
	if out, chg, err := state.applyCommitRebase(0, doc); err != nil || chg || out != nil || state.commitPatchSlab.off != offBeforeNoop {
		t.Fatalf("zero delta: out=%v chg=%v err=%v off=%d (want %d)", out, chg, err, state.commitPatchSlab.off, offBeforeNoop)
	}

	state.single[0].DeltaI64 = 7
	state.guardSpec = &sqlRCGuardSpec{
		simpleIntColName: "balance",
		simpleIntGuards:  []sqlSimpleIntGuard{{op: query.OpGte, addend: -500, rhs: 0}},
	}
	if out, chg, err := state.applyCommitRebase(0, doc); !errors.Is(err, collections.ErrTxnConflict) || chg || out != nil || state.commitPatchSlab.off != offBeforeNoop {
		t.Fatalf("guard fail: out=%v chg=%v err=%v off=%d (want ErrTxnConflict, off=%d)", out, chg, err, state.commitPatchSlab.off, offBeforeNoop)
	}

	state.guardSpec = nil
	overDoc := []byte(`{"balance":9223372036854775805,"id":3}`)
	var se *SQLStateError
	if out, chg, err := state.applyCommitRebase(0, overDoc); !errors.As(err, &se) || se.Code != "22003" || chg || out != nil || state.commitPatchSlab.off != offBeforeNoop {
		t.Fatalf("overflow: out=%v chg=%v err=%v off=%d (want 22003, off=%d)", out, chg, err, state.commitPatchSlab.off, offBeforeNoop)
	}

	// 4. Overlapping docBytes backed by commitPatchSlab.chunk[off:] falls back cleanly without corruption.
	aliasStart := state.commitPatchSlab.off
	copy(state.commitPatchSlab.chunk[aliasStart:], doc)
	aliasDoc := state.commitPatchSlab.chunk[aliasStart : aliasStart+len(doc) : aliasStart+len(doc)]
	aliasOut, aliasChg, err := state.applyCommitRebase(0, aliasDoc)
	if err != nil || !aliasChg || string(aliasOut) != `{"balance":107,"id":1}` || !bytes.Equal(aliasDoc, doc) {
		t.Fatalf("alias rebase: out=%q doc=%q chg=%v err=%v", aliasOut, aliasDoc, aliasChg, err)
	}
	if state.commitPatchSlab.off != aliasStart {
		t.Fatalf("alias fallback should not advance slab.off: got=%d want=%d", state.commitPatchSlab.off, aliasStart)
	}

	// 5. Oversized document (> 8 KiB - 32) bypasses slab cleanly without disturbing chunk/off.
	bigPad := bytes.Repeat([]byte("a"), sqlPatchDocSlabDirectMinBytes)
	bigDoc := append(append([]byte(`{"balance":10,"pad":"`), bigPad...), []byte(`"}`)...)
	bigWant := append(append([]byte(`{"balance":17,"pad":"`), bigPad...), []byte(`"}`)...)
	chunkBeforeBig := state.commitPatchSlab.chunk
	offBeforeBig := state.commitPatchSlab.off
	bigOut, bigChg, err := state.applyCommitRebase(0, bigDoc)
	if err != nil || !bigChg || !bytes.Equal(bigOut, bigWant) {
		t.Fatalf("oversized rebase: chg=%v err=%v len=%d wantLen=%d", bigChg, err, len(bigOut), len(bigWant))
	}
	if state.commitPatchSlab.off != offBeforeBig || &state.commitPatchSlab.chunk[0] != &chunkBeforeBig[0] {
		t.Fatalf("oversized rebase disturbed slab chunk/off")
	}

	// 6. closeCommitResources() releases pooled chunk; retry attempt re-acquires cleanly.
	state.closeCommitResources()
	if state.commitPatchSlab.chunk != nil || state.commitPatchSlab.off != 0 || state.commitPatchSlab.owned0 != nil {
		t.Fatalf("expected commitPatchSlab released after closeCommitResources")
	}
	retryOut, retryChg, err := state.applyCommitRebase(0, doc)
	if err != nil || !retryChg || string(retryOut) != `{"balance":107,"id":1}` {
		t.Fatalf("retry after closeCommitResources: out=%q chg=%v err=%v", retryOut, retryChg, err)
	}
	if state.commitPatchSlab.chunk == nil || state.commitPatchSlab.owned0 == nil {
		t.Fatalf("expected pooled chunk re-acquired on retry")
	}

	// 7. Zero-value commitPatchSlab (uninitialized unit-test state) works and releases safely.
	zeroState := &sqlRCRebaseBatchState{
		format: collections.DocumentFormatJSON,
		single: []compiledUpdateOp{op},
	}
	defer zeroState.closeCommitResources()
	zOut, zChg, err := zeroState.applyCommitRebase(0, doc)
	if err != nil || !zChg || string(zOut) != `{"balance":107,"id":1}` {
		t.Fatalf("zero-value slab rebase: out=%q chg=%v err=%v", zOut, zChg, err)
	}
	if zeroState.commitPatchSlab.chunk == nil || zeroState.commitPatchSlab.off != len(zOut) {
		t.Fatalf("expected zero-value slab to allocate chunk and advance off")
	}
}

func TestW43_1_ApplyCommitRebaseZeroAllocsSteadyState(t *testing.T) {
	col := &collections.RowColumnDef{
		Name: "balance",
		Type: collections.RowColInt64,
	}
	state := &sqlRCRebaseBatchState{
		format: collections.DocumentFormatJSON,
		single: []compiledUpdateOp{{
			Path:     "balance",
			Kind:     updateOpInc,
			DeltaI64: 1,
			RowCol:   col,
		}},
		guardSpec: &sqlRCGuardSpec{
			simpleIntColName: "balance",
			simpleIntGuards:  []sqlSimpleIntGuard{{op: query.OpGte, addend: -1, rhs: 0}},
		},
		commitPatchSlab: newPooledSQLPatchDocSlab(64),
	}
	defer state.closeCommitResources()

	doc := []byte(`{"balance":1000,"id":42,"name":"acct"}`)
	// Warm up commitPatchSlab chunk.
	if out, chg, err := state.applyCommitRebase(0, doc); err != nil || !chg || len(out) == 0 {
		t.Fatalf("warmup failed: out=%q chg=%v err=%v", out, chg, err)
	}
	allocs := testing.AllocsPerRun(1000, func() {
		state.commitPatchSlab.off = 0
		out, chg, err := state.applyCommitRebase(0, doc)
		if err != nil || !chg || len(out) == 0 {
			t.Fatalf("steady-state rebase failed: out=%q chg=%v err=%v", out, chg, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("applyCommitRebase steady-state allocs = %v, want 0", allocs)
	}
}

func TestW43_1_StatelessIntoNeverMutatesCommitPatchSlab(t *testing.T) {
	col := &collections.RowColumnDef{
		Name: "balance",
		Type: collections.RowColInt64,
	}
	state := &sqlRCRebaseBatchState{
		format: collections.DocumentFormatJSON,
		single: []compiledUpdateOp{{
			Path:     "balance",
			Kind:     updateOpInc,
			DeltaI64: 3,
			RowCol:   col,
		}},
		commitPatchSlab: newPooledSQLPatchDocSlab(16),
	}
	defer state.closeCommitResources()

	doc := []byte(`{"balance":100,"id":1}`)
	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			dst := make([]byte, 0, 64)
			for i := 0; i < 200; i++ {
				out, chg, handled, err := state.tryApplyCommitRebaseStatelessInto(0, doc, dst)
				if err != nil || !handled || !chg || string(out) != `{"balance":103,"id":1}` {
					errCh <- errors.New("unexpected statelessInto result")
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	if state.commitPatchSlab.chunk != nil || state.commitPatchSlab.off != 0 || state.commitPatchSlab.owned0 != nil {
		t.Fatalf("tryApplyCommitRebaseStatelessInto unexpectedly mutated commitPatchSlab")
	}
}

func BenchmarkW43_1_ApplyCommitRebaseFlatJSON(b *testing.B) {
	col := &collections.RowColumnDef{
		Name: "balance",
		Type: collections.RowColInt64,
	}
	state := &sqlRCRebaseBatchState{
		format: collections.DocumentFormatJSON,
		single: []compiledUpdateOp{{
			Path:     "balance",
			Kind:     updateOpInc,
			DeltaI64: 1,
			RowCol:   col,
		}},
		guardSpec: &sqlRCGuardSpec{
			simpleIntColName: "balance",
			simpleIntGuards:  []sqlSimpleIntGuard{{op: query.OpGte, addend: -1, rhs: 0}},
		},
		commitPatchSlab: newPooledSQLPatchDocSlab(256),
	}
	defer state.closeCommitResources()

	doc := []byte(`{"balance":1000,"id":42,"name":"acct"}`)
	if _, _, err := state.applyCommitRebase(0, doc); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i&127 == 0 {
			state.commitPatchSlab.off = 0
		}
		out, chg, err := state.applyCommitRebase(0, doc)
		if err != nil || !chg || len(out) == 0 {
			b.Fatalf("rebase failed: out=%q chg=%v err=%v", out, chg, err)
		}
	}
}
