package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"testing"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func TestW34_P2_FastStatelessFlatJSONGuardAndIncSplice(t *testing.T) {
	col := collections.RowColumnDef{Name: "balance", Type: collections.RowColInt64, Nullable: false}
	op := compiledUpdateOp{
		Kind:     updateOpInc,
		Path:     "balance",
		RowCol:   &col,
		DeltaI64: -25,
	}
	guard := sqlSimpleIntGuard{op: query.OpGte, addend: -25, rhs: 0}

	// 1. Happy paths: positive, negative, zero delta, digit shrink/grow, separate guard col, no guard.
	cases := []struct {
		name     string
		doc      string
		guardCol string
		hasGuard bool
		guard    sqlSimpleIntGuard
		op       compiledUpdateOp
		wantOut  string
		wantChg  bool
	}{
		{
			name:     "negative_delta_with_guard",
			doc:      `{"balance":100,"id":1}`,
			guardCol: "balance",
			hasGuard: true,
			guard:    guard,
			op:       op,
			wantOut:  `{"balance":75,"id":1}`,
			wantChg:  true,
		},
		{
			name:     "digit_shrink_1000_to_999",
			doc:      `{"balance":1000,"id":1}`,
			guardCol: "balance",
			hasGuard: true,
			guard:    sqlSimpleIntGuard{op: query.OpGte, addend: -1, rhs: 0},
			op:       compiledUpdateOp{Kind: updateOpInc, Path: "balance", RowCol: &col, DeltaI64: -1},
			wantOut:  `{"balance":999,"id":1}`,
			wantChg:  true,
		},
		{
			name:     "digit_grow_999_to_1000",
			doc:      `{"balance":999,"id":1}`,
			guardCol: "balance",
			hasGuard: false,
			op:       compiledUpdateOp{Kind: updateOpInc, Path: "balance", RowCol: &col, DeltaI64: 1},
			wantOut:  `{"balance":1000,"id":1}`,
			wantChg:  true,
		},
		{
			name:     "zero_delta_guard_passes",
			doc:      `{"balance":100,"id":1}`,
			guardCol: "balance",
			hasGuard: true,
			guard:    sqlSimpleIntGuard{op: query.OpGte, addend: 0, rhs: 100},
			op:       compiledUpdateOp{Kind: updateOpInc, Path: "balance", RowCol: &col, DeltaI64: 0},
			wantChg:  false,
		},
		{
			name:     "separate_guard_column",
			doc:      `{"balance":100,"id":1,"limit":50}`,
			guardCol: "limit",
			hasGuard: true,
			guard:    sqlSimpleIntGuard{op: query.OpGte, addend: 0, rhs: 50},
			op:       compiledUpdateOp{Kind: updateOpInc, Path: "balance", RowCol: &col, DeltaI64: 15},
			wantOut:  `{"balance":115,"id":1,"limit":50}`,
			wantChg:  true,
		},
		{
			name:     "exact_16_fields_supported",
			doc:      `{"a":1,"b":2,"balance":100,"c":3,"d":4,"e":5,"f":6,"g":7,"h":8,"i":9,"j":10,"k":11,"l":12,"m":13,"n":14,"o":15}`,
			guardCol: "balance",
			hasGuard: true,
			guard:    guard,
			op:       op,
			wantOut:  `{"a":1,"b":2,"balance":75,"c":3,"d":4,"e":5,"f":6,"g":7,"h":8,"i":9,"j":10,"k":11,"l":12,"m":13,"n":14,"o":15}`,
			wantChg:  true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			orig := []byte(tc.doc)
			saved := bytes.Clone(orig)
			out, chg, handled, err := tryFastFlatJSONGuardAndSingleIntInc(orig, tc.guardCol, tc.hasGuard, tc.guard, tc.op)
			if err != nil || !handled || chg != tc.wantChg {
				t.Fatalf("got out=%q chg=%v handled=%v err=%v; want chg=%v handled=true err=nil", out, chg, handled, err, tc.wantChg)
			}
			if tc.wantChg {
				if string(out) != tc.wantOut {
					t.Fatalf("out=%q want %q", out, tc.wantOut)
				}
				if len(out) > 0 && len(orig) > 0 && &out[0] == &orig[0] {
					t.Fatal("returned slice must not alias input buffer")
				}
			}
			if !bytes.Equal(orig, saved) {
				t.Fatalf("input doc mutated: got %q want %q", orig, saved)
			}
		})
	}

	// 2. Guard rejections MUST return handled=true, changed=false, ErrTxnConflict (never err=nil).
	lowDoc := []byte(`{"balance":10,"id":1}`)
	out, chg, handled, err := tryFastFlatJSONGuardAndSingleIntInc(lowDoc, "balance", true, guard, op)
	if !handled || chg || out != nil || !errors.Is(err, collections.ErrTxnConflict) {
		t.Fatalf("guard reject: out=%q chg=%v handled=%v err=%v want ErrTxnConflict", out, chg, handled, err)
	}
	// Guard rejection MUST fire even when DeltaI64 == 0.
	zeroOp := op
	zeroOp.DeltaI64 = 0
	out, chg, handled, err = tryFastFlatJSONGuardAndSingleIntInc(lowDoc, "balance", true, sqlSimpleIntGuard{op: query.OpGte, addend: 0, rhs: 50}, zeroOp)
	if !handled || chg || out != nil || !errors.Is(err, collections.ErrTxnConflict) {
		t.Fatalf("zero-delta guard reject: out=%q chg=%v handled=%v err=%v want ErrTxnConflict", out, chg, handled, err)
	}

	// 3. Int64 overflow MUST return handled=true with SQLSTATE 22003.
	for _, tc := range []struct {
		name  string
		start int64
		delta int64
	}{
		{"pos_overflow", math.MaxInt64, 1},
		{"neg_overflow", math.MinInt64, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ovOp := op
			ovOp.DeltaI64 = tc.delta
			doc := []byte(fmt.Sprintf(`{"balance":%d,"id":1}`, tc.start))
			out, chg, handled, err := tryFastFlatJSONGuardAndSingleIntInc(doc, "", false, sqlSimpleIntGuard{}, ovOp)
			if !handled || chg || out != nil {
				t.Fatalf("overflow: out=%q chg=%v handled=%v err=%v want handled=true,chg=false,out=nil", out, chg, handled, err)
			}
			var se *SQLStateError
			if !errors.As(err, &se) || se.Code != "22003" {
				t.Fatalf("overflow err=%v want SQLSTATE 22003", err)
			}
		})
	}

	// 4. Narrow integer width overflow falls back cleanly (handled=false).
	narrowCol := collections.RowColumnDef{Name: "balance", Type: collections.RowColInt64, DeclaredType: "INT4"}
	narrowOp := op
	narrowOp.RowCol = &narrowCol
	narrowOp.DeltaI64 = 1
	narrowDoc := []byte(fmt.Sprintf(`{"balance":%d,"id":1}`, math.MaxInt32))
	if _, _, handled, err := tryFastFlatJSONGuardAndSingleIntInc(narrowDoc, "", false, sqlSimpleIntGuard{}, narrowOp); handled || err != nil {
		t.Fatalf("narrow overflow fallback: handled=%v err=%v want false,nil", handled, err)
	}

	// 5. Fail-closed fallback (handled=false, err=nil) on unsupported shapes.
	seventeenSortedDoc := `{"a":1,"b":2,"balance":100,"c":3,"d":4,"e":5,"f":6,"g":7,"h":8,"i":9,"j":10,"k":11,"l":12,"m":13,"n":14,"o":15,"p":16}`

	fallbackDocs := []struct {
		name     string
		doc      string
		guardCol string
		hasGuard bool
	}{
		{"over_16_fields", seventeenSortedDoc, "balance", true},
		{"nested_object", `{"balance":100,"meta":{"a":1}}`, "balance", true},
		{"nested_array", `{"balance":100,"tags":["a"]}`, "balance", true},
		{"escaped_key", `{"bal\u0061nce":100,"id":1}`, "balance", true},
		{"escaped_string_val", `{"balance":100,"note":"a<b"}`, "balance", true},
		{"missing_op_field", `{"id":1}`, "", false},
		{"missing_guard_field", `{"balance":100,"id":1}`, "limit", true},
		{"null_op_field", `{"balance":null,"id":1}`, "", false},
		{"null_guard_field", `{"balance":100,"limit":null}`, "limit", true},
		{"float_value", `{"balance":100.0,"id":1}`, "balance", true},
		{"sci_value", `{"balance":1e2,"id":1}`, "balance", true},
		{"string_value", `{"balance":"100","id":1}`, "balance", true},
		{"leading_plus", `{"balance":+100,"id":1}`, "balance", true},
		{"leading_zero", `{"balance":0100,"id":1}`, "balance", true},
		{"negative_zero", `{"balance":-0,"id":1}`, "balance", true},
		{"above_max_int64", `{"balance":9223372036854775808,"id":1}`, "", false},
		{"below_min_int64", `{"balance":-9223372036854775809,"id":1}`, "", false},
		{"duplicate_keys", `{"balance":100,"balance":200}`, "balance", true},
		{"unsorted_keys", `{"id":1,"balance":100}`, "balance", true},
		{"whitespace", `{"balance": 100, "id": 1}`, "balance", true},
	}
	for _, tc := range fallbackDocs {
		t.Run("fallback_"+tc.name, func(t *testing.T) {
			out, chg, handled, err := tryFastFlatJSONGuardAndSingleIntInc([]byte(tc.doc), tc.guardCol, tc.hasGuard, guard, op)
			if handled || chg || out != nil || err != nil {
				t.Fatalf("fallback %s: out=%q chg=%v handled=%v err=%v want nil,false,false,nil", tc.name, out, chg, handled, err)
			}
		})
	}

	// 6. canConcurrentFlatJSONRebase rejects template-v1, checks, narrow, domain, singleGuard, multi-op, length mismatch.
	baseState := func() *sqlRCRebaseBatchState {
		return &sqlRCRebaseBatchState{
			format:    collections.DocumentFormatJSON,
			targetIDs: [][]byte{[]byte("1"), []byte("2")},
			single:    []compiledUpdateOp{op},
			guardSpec: &sqlRCGuardSpec{
				simpleIntColName: "balance",
				simpleIntGuards:  []sqlSimpleIntGuard{guard, guard},
			},
		}
	}
	if !baseState().canConcurrentFlatJSONRebase() {
		t.Fatal("expected baseState to be eligible for concurrent flat-JSON rebase")
	}
	if s := baseState(); func() bool { s.format = collections.DocumentFormatTemplateV1; return s.canConcurrentFlatJSONRebase() }() {
		t.Fatal("expected template-v1 format to be rejected")
	}
	if s := baseState(); func() bool { s.hasChecks = true; return s.canConcurrentFlatJSONRebase() }() {
		t.Fatal("expected hasChecks to be rejected")
	}
	if s := baseState(); func() bool { s.hasNarrowIntInc = true; return s.canConcurrentFlatJSONRebase() }() {
		t.Fatal("expected hasNarrowIntInc to be rejected")
	}
	if s := baseState(); func() bool { s.hasDomainInc = true; return s.canConcurrentFlatJSONRebase() }() {
		t.Fatal("expected hasDomainInc to be rejected")
	}
	if s := baseState(); func() bool { s.guardSpec.singleGuard = &LiteralExpr{}; return s.canConcurrentFlatJSONRebase() }() {
		t.Fatal("expected singleGuard!=nil to be rejected")
	}
	if s := baseState(); func() bool {
		s.guardSpec.simpleIntGuards = s.guardSpec.simpleIntGuards[:1]
		return s.canConcurrentFlatJSONRebase()
	}() {
		t.Fatal("expected simpleIntGuards length mismatch to be rejected")
	}
	if s := baseState(); func() bool { s.single = append(s.single, op); return s.canConcurrentFlatJSONRebase() }() {
		t.Fatal("expected multi-op single slice to be rejected")
	}
	if s := baseState(); func() bool {
		s.single = nil
		s.perRow = [][]compiledUpdateOp{{op}, {op, op}}
		return s.canConcurrentFlatJSONRebase()
	}() {
		t.Fatal("expected multi-op perRow slice to be rejected")
	}

	// 7. Concurrent -race stress on tryApplyCommitRebaseStateless across 16 goroutines.
	st := baseState()
	st.targetIDs = make([][]byte, 16)
	st.guardSpec.simpleIntGuards = make([]sqlSimpleIntGuard, 16)
	for i := 0; i < 16; i++ {
		st.targetIDs[i] = []byte(fmt.Sprintf("%d", i))
		st.guardSpec.simpleIntGuards[i] = guard
	}
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for iter := 0; iter < 100; iter++ {
				in := []byte(fmt.Sprintf(`{"balance":%d,"id":%d}`, 100+idx+iter, idx))
				out, chg, handled, err := st.tryApplyCommitRebaseStateless(idx, in)
				want := fmt.Sprintf(`{"balance":%d,"id":%d}`, 75+idx+iter, idx)
				if err != nil || !handled || !chg || string(out) != want {
					t.Errorf("g=%d iter=%d got out=%q chg=%v handled=%v err=%v want %q", idx, iter, out, chg, handled, err, want)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestW34_P2_SetLastReadCommittedRebaseBatchConcurrentCommitFnSafety(t *testing.T) {
	ctx := context.Background()
	_, conn, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	col := createDocAccountsCollectionForW32(t, conn, "accounts_attach", collections.DocumentFormatJSON)
	for i := 1; i <= 4; i++ {
		id := []byte(fmt.Sprintf("%08d", i))
		doc := []byte(fmt.Sprintf(`{"balance":100,"id":%d}`, i))
		if _, err := col.Insert(id, doc); err != nil {
			t.Fatalf("seed %d: %v", i, err)
		}
	}

	// Nil receiver / nil fn are safe no-ops.
	var nilTx *collections.Transaction
	nilTx.SetLastReadCommittedRebaseBatchConcurrentCommitFn("accounts_attach", nil)

	tx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	noopApply := func(_ int, cur []byte) ([]byte, bool, error) {
		return cur, false, nil
	}
	// Statement 1 stages rebase rows with nil cleanup/release callbacks.
	matched, err := tx.StageReadCommittedRebaseBatchIndexed("accounts_attach", [][]byte{[]byte("00000001"), []byte("00000002")}, noopApply, noopApply, nil)
	if err != nil || matched != 2 {
		t.Fatalf("stmt1 stage: matched=%d err=%v", matched, err)
	}
	tx.SetLastReadCommittedRebaseBatchConcurrentCommitFn("accounts_attach", func(_ int, cur []byte) ([]byte, bool, bool, error) {
		return cur, false, true, nil
	})
	// Statement 2 matches no rows (stagedRebase == 0), clearing lastRebaseBatch so attachment is a no-op.
	matched, err = tx.StageReadCommittedRebaseBatchIndexed("accounts_attach", [][]byte{[]byte("99999999")}, noopApply, noopApply, nil)
	if err != nil || matched != 0 {
		t.Fatalf("stmt2 stage: matched=%d err=%v", matched, err)
	}
	tx.SetLastReadCommittedRebaseBatchConcurrentCommitFn("accounts_attach", func(_ int, _ []byte) ([]byte, bool, bool, error) {
		return nil, false, true, errors.New("must not be attached to stmt1 batch")
	})
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
}

func TestW34_P2_ConcurrentMultiTableValuesUpdateAndInsertConservation(t *testing.T) {
	ctx := context.Background()
	db, conn, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	_ = createDocAccountsCollectionForW32(t, conn, "accounts", collections.DocumentFormatJSON)
	if _, _, err := conn.mgr.CreateCollectionWithStatus(collections.CollectionMeta{
		Name: "transfers",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
			DocumentConstraints: &collections.DocumentConstraints{
				OrderedPrimaryKeyIDs: true,
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", PrimaryKey: true, NotNull: true},
					{Name: "from_id", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true},
					{Name: "to_id", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true},
					{Name: "amount", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true},
				},
			},
		},
	}); err != nil {
		t.Fatalf("create transfers: %v", err)
	}

	const numAccounts = 32
	const initBal int64 = 100000
	for i := 1; i <= numAccounts; i++ {
		if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO accounts (id, balance) VALUES (%d, %d)`, i, initBal)); err != nil {
			t.Fatalf("seed %d: %v", i, err)
		}
	}

	var (
		nextTransferID atomic.Int64
		wg             sync.WaitGroup
		errCount       atomic.Int64
	)
	const workers = 16
	const iters = 25
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for iter := 0; iter < iters; iter++ {
				tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
				if err != nil {
					t.Errorf("begin w=%d i=%d: %v", workerID, iter, err)
					errCount.Add(1)
					return
				}
				from := 1 + ((workerID + iter) % 4) // hot overlapping accounts 1..4
				to := 5 + ((workerID + iter) % 4)
				amt := int64(10)
				qUpd := fmt.Sprintf(
					`UPDATE accounts AS a SET balance = a.balance + v.delta FROM (VALUES (%d, %d), (%d, %d)) AS v(id, delta) WHERE a.id = v.id AND a.balance + v.delta >= 0`,
					from, -amt, to, amt,
				)
				if _, err := tx.ExecContext(ctx, qUpd); err != nil {
					t.Errorf("upd w=%d i=%d: %v", workerID, iter, err)
					_ = tx.Rollback()
					errCount.Add(1)
					return
				}
				tid := nextTransferID.Add(1)
				qIns := fmt.Sprintf(`INSERT INTO transfers (id, from_id, to_id, amount) VALUES (%d, %d, %d, %d)`, tid, from, to, amt)
				if _, err := tx.ExecContext(ctx, qIns); err != nil {
					t.Errorf("ins w=%d i=%d: %v", workerID, iter, err)
					_ = tx.Rollback()
					errCount.Add(1)
					return
				}
				if err := tx.Commit(); err != nil {
					t.Errorf("commit w=%d i=%d: %v", workerID, iter, err)
					errCount.Add(1)
					return
				}
			}
		}(w)
	}
	wg.Wait()

	if errCount.Load() != 0 {
		t.Fatalf("observed %d SQL errors", errCount.Load())
	}
	var sum int64
	if err := db.QueryRowContext(ctx, `SELECT SUM(balance) FROM accounts`).Scan(&sum); err != nil {
		t.Fatalf("sum accounts: %v", err)
	}
	if want := int64(numAccounts) * initBal; sum != want {
		t.Fatalf("balance sum=%d want %d", sum, want)
	}
}
