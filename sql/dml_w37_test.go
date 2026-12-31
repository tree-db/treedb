package sql

import (
	"context"
	"errors"
	"math"
	"sync"
	"testing"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func TestW37_5_FastFlatJSONIntoParityAllocsAndGuards(t *testing.T) {
	col := &collections.RowColumnDef{Name: "balance", Type: collections.RowColInt64, Nullable: false}
	op := compiledUpdateOp{
		Kind:     updateOpInc,
		Path:     "balance",
		RowCol:   col,
		DeltaI64: 5,
	}
	guard := sqlSimpleIntGuard{op: query.OpGte, addend: -5, rhs: 0}
	current := []byte(`{"balance":10,"id":1}`)

	t.Run("fast_single_int_inc_into", func(t *testing.T) {
		want, wantChg, wantHandled, wantErr := tryFastFlatJSONGuardAndSingleIntInc(current, "balance", true, guard, op)
		if wantErr != nil || !wantHandled || !wantChg || string(want) != `{"balance":15,"id":1}` {
			t.Fatalf("baseline: out=%q chg=%v handled=%v err=%v", want, wantChg, wantHandled, wantErr)
		}

		dst := make([]byte, 0, 64)
		got, chg, handled, err := tryFastFlatJSONGuardAndSingleIntIncInto(dst, current, "balance", true, guard, op)
		if err != nil || !handled || !chg || string(got) != string(want) {
			t.Fatalf("into: out=%q chg=%v handled=%v err=%v", got, chg, handled, err)
		}
		if cap(got) != len(got) {
			t.Fatalf("expected 3-index capped slice: len=%d cap=%d", len(got), cap(got))
		}
		if !byteSlicesOverlap(got, dst[:cap(dst)]) {
			t.Fatal("expected into path to reuse caller dst")
		}

		allocs := testing.AllocsPerRun(20, func() {
			out, c, h, e := tryFastFlatJSONGuardAndSingleIntIncInto(dst, current, "balance", true, guard, op)
			if e != nil || !h || !c || len(out) != len(want) {
				t.Fatalf("alloc run: len=%d c=%v h=%v e=%v", len(out), c, h, e)
			}
		})
		if allocs != 0 {
			t.Fatalf("expected 0 allocs with reusable dst, got %v", allocs)
		}

		// Small dst falls back cleanly without aliasing dst.
		small := make([]byte, 0, 4)
		gotSmall, chgSmall, handledSmall, errSmall := tryFastFlatJSONGuardAndSingleIntIncInto(small, current, "balance", true, guard, op)
		if errSmall != nil || !handledSmall || !chgSmall || string(gotSmall) != string(want) {
			t.Fatalf("small dst: out=%q chg=%v handled=%v err=%v", gotSmall, chgSmall, handledSmall, errSmall)
		}
		if byteSlicesOverlap(gotSmall, small[:cap(small)]) {
			t.Fatal("expected small dst fallback to allocate fresh slice")
		}

		// Aliasing dst must NOT corrupt current.
		aliasCur := []byte(`{"balance":999,"id":1}`)
		origCur := string(aliasCur)
		gotAlias, chgAlias, handledAlias, errAlias := tryFastFlatJSONGuardAndSingleIntIncInto(aliasCur[:0], aliasCur, "balance", true, guard, op)
		if errAlias != nil || !handledAlias || !chgAlias || string(gotAlias) != `{"balance":1004,"id":1}` {
			t.Fatalf("alias dst: out=%q chg=%v handled=%v err=%v", gotAlias, chgAlias, handledAlias, errAlias)
		}
		if string(aliasCur) != origCur {
			t.Fatalf("current mutated on aliasing dst: got %q want %q", aliasCur, origCur)
		}
		if byteSlicesOverlap(gotAlias, aliasCur) {
			t.Fatal("expected aliasing dst to allocate distinct slice")
		}

		// Overflow -> SQLSTATE 22003.
		overCur := []byte(`{"balance":9223372036854775807,"id":1}`)
		_, _, _, overErr := tryFastFlatJSONGuardAndSingleIntIncInto(dst, overCur, "balance", false, sqlSimpleIntGuard{}, op)
		var sqlErr *SQLStateError
		if !errors.As(overErr, &sqlErr) || sqlErr.Code != "22003" {
			t.Fatalf("overflow: got %v, want SQLSTATE 22003", overErr)
		}

		// Guard violation -> ErrTxnConflict.
		failGuard := sqlSimpleIntGuard{op: query.OpGte, addend: -20, rhs: 0}
		_, _, _, gErr := tryFastFlatJSONGuardAndSingleIntIncInto(dst, current, "balance", true, failGuard, op)
		if !errors.Is(gErr, collections.ErrTxnConflict) {
			t.Fatalf("guard failure: got %v, want ErrTxnConflict", gErr)
		}

		// Unsupported op -> handled=false.
		badOp := compiledUpdateOp{Kind: updateOpSet, Path: "balance", RowCol: col, Val: query.Int64Value(1)}
		if _, _, h, e := tryFastFlatJSONGuardAndSingleIntIncInto(dst, current, "balance", false, sqlSimpleIntGuard{}, badOp); e != nil || h {
			t.Fatalf("unsupported op: handled=%v err=%v", h, e)
		}
	})

	t.Run("splice_flat_json_fields_into", func(t *testing.T) {
		var fbuf [32]flatJSONField
		fields, ok := scanFlatJSONFields(current, fbuf[:])
		if !ok {
			t.Fatal("scanFlatJSONFields failed")
		}
		ops := []compiledUpdateOp{op}
		want, wantChg, wantNN, wantHandled := trySpliceFlatJSONFieldsVerified(current, fields, ops)
		if !wantHandled || !wantChg || !wantNN || string(want) != `{"balance":15,"id":1}` {
			t.Fatalf("baseline splice: out=%q chg=%v nn=%v h=%v", want, wantChg, wantNN, wantHandled)
		}

		dst := make([]byte, 0, 64)
		got, chg, nn, handled := trySpliceFlatJSONFieldsVerifiedInto(dst, current, fields, ops)
		if !handled || !chg || !nn || string(got) != string(want) {
			t.Fatalf("into splice: out=%q chg=%v nn=%v h=%v", got, chg, nn, handled)
		}
		if cap(got) != len(got) {
			t.Fatalf("expected 3-index capped splice output: len=%d cap=%d", len(got), cap(got))
		}
		if !byteSlicesOverlap(got, dst[:cap(dst)]) {
			t.Fatal("expected splice into to reuse caller dst")
		}

		allocs := testing.AllocsPerRun(20, func() {
			out, c, _, h := trySpliceFlatJSONFieldsVerifiedInto(dst, current, fields, ops)
			if !h || !c || len(out) != len(want) {
				t.Fatalf("splice alloc run: len=%d c=%v h=%v", len(out), c, h)
			}
		})
		if allocs != 0 {
			t.Fatalf("expected 0 allocs with reusable dst, got %v", allocs)
		}

		// Aliasing dst must NOT corrupt current.
		aliasCur := []byte(`{"balance":20,"id":1}`)
		origCur := string(aliasCur)
		aFields, ok := scanFlatJSONFields(aliasCur, fbuf[:])
		if !ok {
			t.Fatal("scanFlatJSONFields alias failed")
		}
		gotAlias, chgAlias, _, hAlias := trySpliceFlatJSONFieldsVerifiedInto(aliasCur[:0], aliasCur, aFields, ops)
		if !hAlias || !chgAlias || string(gotAlias) != `{"balance":25,"id":1}` {
			t.Fatalf("alias splice: out=%q chg=%v h=%v", gotAlias, chgAlias, hAlias)
		}
		if string(aliasCur) != origCur {
			t.Fatalf("current mutated on aliasing splice dst: got %q want %q", aliasCur, origCur)
		}
		if byteSlicesOverlap(gotAlias, aliasCur) {
			t.Fatal("expected aliasing splice dst to allocate distinct slice")
		}
	})
}

func TestW37_5_SimpleIntGuardsPoolAndClear(t *testing.T) {
	s, h := getPooledSimpleIntGuards(8)
	if h == nil || len(s) != 8 {
		t.Fatalf("getPooledSimpleIntGuards(8): len=%d h=%v", len(s), h)
	}
	s[0] = sqlSimpleIntGuard{op: query.OpGte, addend: -5, rhs: 123}
	putPooledSimpleIntGuards(h)

	// Re-acquire and verify pool cleared previous contents.
	s2, h2 := getPooledSimpleIntGuards(8)
	defer putPooledSimpleIntGuards(h2)
	for i, g := range s2 {
		if g != (sqlSimpleIntGuard{}) {
			t.Fatalf("expected zeroed guard at %d after pool return, got %+v", i, g)
		}
	}

	// Oversized request returns nil handle (not pooled).
	big, bigH := getPooledSimpleIntGuards(maxPooledSimpleIntGuardsCap + 1)
	if bigH != nil || len(big) != maxPooledSimpleIntGuardsCap+1 {
		t.Fatalf("oversized guards: len=%d h=%v", len(big), bigH)
	}
	putPooledSimpleIntGuards(bigH)
}

func TestW37_5_StatelessCommitRebaseIntoContract(t *testing.T) {
	col := &collections.RowColumnDef{Name: "balance", Type: collections.RowColInt64, Nullable: false}
	state := &sqlRCRebaseBatchState{
		format: collections.DocumentFormatJSON,
		single: []compiledUpdateOp{{
			Kind:     updateOpInc,
			Path:     "balance",
			RowCol:   col,
			DeltaI64: 3,
		}},
		guardSpec: &sqlRCGuardSpec{
			simpleIntColName: "balance",
			simpleIntGuards:  []sqlSimpleIntGuard{{op: query.OpGte, addend: -3, rhs: 0}},
		},
	}
	doc := []byte(`{"balance":10,"id":1}`)

	// nil dst works cleanly.
	gotNil, chg, handled, err := state.tryApplyCommitRebaseStatelessInto(0, doc, nil)
	if err != nil || !handled || !chg || string(gotNil) != `{"balance":13,"id":1}` {
		t.Fatalf("nil dst: out=%q chg=%v h=%v err=%v", gotNil, chg, handled, err)
	}

	// Reusable dst writes starting at dst[:0] and 3-index caps.
	dst := make([]byte, 0, 64)
	got, chg, handled, err := state.tryApplyCommitRebaseStatelessInto(0, doc, dst)
	if err != nil || !handled || !chg || string(got) != `{"balance":13,"id":1}` {
		t.Fatalf("reused dst: out=%q chg=%v h=%v err=%v", got, chg, handled, err)
	}
	if cap(got) != len(got) || !byteSlicesOverlap(got, dst[:cap(dst)]) {
		t.Fatalf("expected 3-index capped slice inside dst: len=%d cap=%d", len(got), cap(got))
	}

	// Aliasing dst does not corrupt docBytes.
	aliasDoc := []byte(`{"balance":10,"id":1}`)
	gotAlias, chg, handled, err := state.tryApplyCommitRebaseStatelessInto(0, aliasDoc, aliasDoc[:0])
	if err != nil || !handled || !chg || string(gotAlias) != `{"balance":13,"id":1}` || string(aliasDoc) != `{"balance":10,"id":1}` {
		t.Fatalf("alias dst: out=%q doc=%q chg=%v h=%v err=%v", gotAlias, aliasDoc, chg, handled, err)
	}

	// Guard failure returns ErrTxnConflict and nil slice.
	state.guardSpec.simpleIntGuards[0] = sqlSimpleIntGuard{op: query.OpGte, addend: -50, rhs: 0}
	if out, c, h, e := state.tryApplyCommitRebaseStatelessInto(0, doc, dst); !errors.Is(e, collections.ErrTxnConflict) || out != nil || c || !h {
		t.Fatalf("guard fail: out=%v c=%v h=%v e=%v", out, c, h, e)
	}

	// Zero delta -> !changed, nil slice.
	state.guardSpec.simpleIntGuards[0] = sqlSimpleIntGuard{op: query.OpGte, addend: 0, rhs: 0}
	state.single[0].DeltaI64 = 0
	if out, c, h, e := state.tryApplyCommitRebaseStatelessInto(0, doc, dst); e != nil || !h || c || out != nil {
		t.Fatalf("zero delta: out=%v c=%v h=%v e=%v", out, c, h, e)
	}
}

func TestW37_5_DMLUpdateLeaseLifecycleAndRace(t *testing.T) {
	ctx := context.Background()
	db, _, cleanup := openTestSQLDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE w37_accts (id INT PRIMARY KEY, balance BIGINT NOT NULL) ENGINE = document WITH (document_format = 'json')`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO w37_accts (id, balance) VALUES (1, 100), (2, 100), (3, 100), (4, 100)`); err != nil {
		t.Fatalf("seed rows: %v", err)
	}

	beforeLen := txUpdateOpsRegistryLen()

	// Concurrent guarded UPDATE ... FROM (VALUES ...) transactions exercising
	// commit, rollback, and conflict/overflow errors under -race.
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < 10; i++ {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Errorf("begin: %v", err)
					return
				}
				_, err = tx.ExecContext(ctx, `
					UPDATE w37_accts
					SET balance = balance + v.delta
					FROM (VALUES (1, 1), (2, -1)) AS v(id, delta)
					WHERE w37_accts.id = v.id AND w37_accts.balance + v.delta >= 0
				`)
				if i%3 == 0 {
					_ = tx.Rollback()
				} else if err == nil {
					_ = tx.Commit()
				} else {
					_ = tx.Rollback()
				}
			}
		}(g)
	}
	wg.Wait()

	// Overflow statement error (22003) inside explicit tx -> rollback cleanly.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin overflow tx: %v", err)
	}
	_, oErr := tx.ExecContext(ctx, `
		UPDATE w37_accts
		SET balance = balance + v.delta
		FROM (VALUES (3, $1)) AS v(id, delta)
		WHERE w37_accts.id = v.id
	`, int64(math.MaxInt64))
	_ = tx.Rollback()
	if oErr == nil {
		t.Fatal("expected overflow error on balance + MaxInt64")
	}

	// Verify registry has zero leaked leases after commits, rollbacks, and errors.
	if afterLen := txUpdateOpsRegistryLen(); afterLen != beforeLen {
		t.Fatalf("txUpdateOpsRegistry leaked entries: before=%d after=%d", beforeLen, afterLen)
	}

	// Verify total balance across accounts 1 & 2 is conserved (200).
	var sum int64
	if err := db.QueryRowContext(ctx, `SELECT SUM(balance) FROM w37_accts WHERE id IN (1, 2)`).Scan(&sum); err != nil {
		t.Fatalf("sum: %v", err)
	}
	if sum != 200 {
		t.Fatalf("balance sum=%d want 200", sum)
	}
}
