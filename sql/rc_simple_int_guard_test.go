package sql

import (
	"context"
	stdsql "database/sql"
	"math"
	"sync"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
)

func TestSQLSimpleIntGuard_OperatorsOverflowAndTypes(t *testing.T) {
	effSchema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", PrimaryKey: true},
			{Name: "balance", Type: collections.RowColInt64, DeclaredType: "BIGINT"},
			{Name: "ts", Type: collections.RowColInt64, DeclaredType: "TIMESTAMPTZ"},
		},
	}
	targetQuals := map[string]struct{}{"accounts": {}}
	targetColSet := map[string]struct{}{"_id": {}, "id": {}, "balance": {}, "ts": {}}

	// balance + (-50) >= 0 (negative literal)
	exprNegLit := &BinaryExpr{
		Op: query.OpGte,
		Left: &BinaryExpr{
			Op:    query.OpAdd,
			Left:  &IdentExpr{Parts: []string{"accounts", "balance"}},
			Right: &LiteralExpr{Val: query.Int64Value(-50)},
		},
		Right: &LiteralExpr{Val: query.Int64Value(0)},
	}
	col, sg, ok := extractSimpleIntGuardExpr(exprNegLit, targetQuals, targetColSet, effSchema, nil)
	if !ok || col != "balance" || sg.addend != -50 || sg.rhs != 0 || sg.op != query.OpGte {
		t.Fatalf("unexpected parse: col=%q sg=%+v ok=%v", col, sg, ok)
	}
	if m, handled := sg.evalInt64(50); !handled || !m {
		t.Fatalf("expected 50+(-50)>=0 true, got m=%v handled=%v", m, handled)
	}
	if m, handled := sg.evalInt64(49); !handled || m {
		t.Fatalf("expected 49+(-50)>=0 false, got m=%v handled=%v", m, handled)
	}
	// Underflow falls back (handled=false)
	if _, handled := sg.evalInt64(math.MinInt64); handled {
		t.Fatalf("expected MinInt64+(-50) to fall back (handled=false)")
	}

	// balance - 25 > 10 (subtraction + UnaryExpr negation check)
	exprSub := &BinaryExpr{
		Op: query.OpGt,
		Left: &BinaryExpr{
			Op:    query.OpSub,
			Left:  &IdentExpr{Parts: []string{"balance"}},
			Right: &LiteralExpr{Val: query.Int64Value(25)},
		},
		Right: &LiteralExpr{Val: query.Int64Value(10)},
	}
	col, sg, ok = extractSimpleIntGuardExpr(exprSub, targetQuals, targetColSet, effSchema, nil)
	if !ok || col != "balance" || sg.addend != -25 || sg.rhs != 10 {
		t.Fatalf("unexpected sub parse: col=%q sg=%+v ok=%v", col, sg, ok)
	}
	if m, handled := sg.evalInt64(36); !handled || !m {
		t.Fatalf("expected 36-25>10 true")
	}
	if m, handled := sg.evalInt64(35); !handled || m {
		t.Fatalf("expected 35-25>10 false")
	}

	// Symmetric: (-10) + balance >= 0
	exprSym := &BinaryExpr{
		Op: query.OpGte,
		Left: &BinaryExpr{
			Op:    query.OpAdd,
			Left:  &UnaryExpr{Op: query.OpNeg, Child: &LiteralExpr{Val: query.Int64Value(10)}},
			Right: &IdentExpr{Parts: []string{"balance"}},
		},
		Right: &LiteralExpr{Val: query.Int64Value(0)},
	}
	col, sg, ok = extractSimpleIntGuardExpr(exprSym, targetQuals, targetColSet, effSchema, nil)
	if !ok || col != "balance" || sg.addend != -10 {
		t.Fatalf("unexpected sym parse: col=%q sg=%+v ok=%v", col, sg, ok)
	}

	// Non-int declared type (TIMESTAMPTZ) rejected
	exprTS := &BinaryExpr{
		Op:    query.OpGte,
		Left:  &IdentExpr{Parts: []string{"ts"}},
		Right: &LiteralExpr{Val: query.Int64Value(0)},
	}
	if _, _, ok := extractSimpleIntGuardExpr(exprTS, targetQuals, targetColSet, effSchema, nil); ok {
		t.Fatalf("expected TIMESTAMPTZ column to be rejected by simple int guard")
	}

	// Sub MinInt64 rejected (cannot safely negate)
	exprMin := &BinaryExpr{
		Op: query.OpGte,
		Left: &BinaryExpr{
			Op:    query.OpSub,
			Left:  &IdentExpr{Parts: []string{"balance"}},
			Right: &LiteralExpr{Val: query.Int64Value(math.MinInt64)},
		},
		Right: &LiteralExpr{Val: query.Int64Value(0)},
	}
	if _, _, ok := extractSimpleIntGuardExpr(exprMin, targetQuals, targetColSet, effSchema, nil); ok {
		t.Fatalf("expected balance - MinInt64 to be rejected")
	}

	// Scalar dispatch: Null/Missing -> (false, true); Float64 -> (false, false)
	if m, h := evalSimpleIntGuardScalar(sg, collections.ProjectedScalar{Kind: collections.ProjectedScalarNull}); !h || m {
		t.Fatalf("expected NULL -> (false, true), got (%v, %v)", m, h)
	}
	if m, h := evalSimpleIntGuardScalar(sg, collections.ProjectedScalar{Kind: collections.ProjectedScalarMissing}); !h || m {
		t.Fatalf("expected Missing -> (false, true), got (%v, %v)", m, h)
	}
	if _, h := evalSimpleIntGuardScalar(sg, collections.ProjectedScalar{Kind: collections.ProjectedScalarFloat64, Float64: 10}); h {
		t.Fatalf("expected Float64 -> fallback (handled=false)")
	}

	// Case-distinct schema columns ("Balance" vs "balance") fail closed.
	caseSchema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", PrimaryKey: true},
			{Name: "Balance", Type: collections.RowColInt64, DeclaredType: "BIGINT"},
			{Name: "balance", Type: collections.RowColInt64, DeclaredType: "BIGINT"},
		},
	}
	caseCols := map[string]struct{}{"_id": {}, "id": {}, "Balance": {}, "balance": {}}
	exprCase := &BinaryExpr{
		Op:    query.OpGte,
		Left:  &IdentExpr{Parts: []string{"accounts", "Balance"}},
		Right: &LiteralExpr{Val: query.Int64Value(0)},
	}
	if _, _, ok := extractSimpleIntGuardExpr(exprCase, targetQuals, caseCols, caseSchema, nil); ok {
		t.Fatalf("expected case-ambiguous column binding to fail closed")
	}

	// Literal column names with dots/backslashes are escaped via escapeRowFieldProjectorPath.
	escSchema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", PrimaryKey: true},
			{Name: `a.b\\c`, Type: collections.RowColInt64, DeclaredType: "BIGINT"},
		},
	}
	escCols := map[string]struct{}{"_id": {}, "id": {}, `a.b\\c`: {}}
	escExpr := &BinaryExpr{
		Op:    query.OpGte,
		Left:  &IdentExpr{Parts: []string{"accounts", `a.b\\c`}},
		Right: &LiteralExpr{Val: query.Int64Value(0)},
	}
	escCol, escGuards := compileSimpleIntGuardsForRows([]Expr{escExpr}, targetQuals, escCols, collections.CollectionMeta{Options: collections.CollectionOptions{RowSchema: escSchema}}, nil)
	if want := escapeRowFieldProjectorPath(`a.b\\c`); escCol != want || len(escGuards) != 1 {
		t.Fatalf("escaped path=%q len=%d, want %q len=1", escCol, len(escGuards), want)
	}
}

func TestSQLSimpleIntGuard_ForcedMultiRowCommitRebaseConflict(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		ddl  string
	}{
		{"row", "CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL) ENGINE = row"},
		{"doc_json", "CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL) ENGINE = document WITH (document_format = 'json')"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, t.TempDir()))
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer func() { _ = db.Close() }()
			backend, err := db.NativeSemanticBackend()
			if err != nil {
				t.Fatalf("backend: %v", err)
			}
			mgr := collections.NewCollectionManager(backend)
			defer func() { _ = mgr.Close() }()
			sqlDB := OpenDB(mgr)
			defer func() { _ = sqlDB.Close() }()

			if _, err := sqlDB.ExecContext(ctx, tc.ddl); err != nil {
				t.Fatalf("create: %v", err)
			}
			if _, err := sqlDB.ExecContext(ctx, "INSERT INTO accounts (id, balance) VALUES (1, 100), (2, 100)"); err != nil {
				t.Fatalf("seed: %v", err)
			}

			// tx1 stages a 2-row guarded update with DIFFERENT per-row thresholds:
			// id=1 requires balance >= 80, id=2 requires balance >= 30.
			tx1, err := sqlDB.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
			if err != nil {
				t.Fatalf("begin tx1: %v", err)
			}
			res, err := tx1.ExecContext(ctx, "UPDATE accounts SET balance = balance + v.delta FROM (VALUES (1, -80, -80), (2, -30, -30)) AS v(id, delta, min_dip) WHERE accounts.id = v.id AND accounts.balance + v.min_dip >= 0")
			if err != nil {
				_ = tx1.Rollback()
				t.Fatalf("tx1 update: %v", err)
			}
			if aff, _ := res.RowsAffected(); aff != 2 {
				_ = tx1.Rollback()
				t.Fatalf("tx1 rows=%d, want 2", aff)
			}

			// Competing tx2 drops id=2 to 20, invalidating tx1's per-row guard for id=2 only.
			tx2, err := sqlDB.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
			if err != nil {
				_ = tx1.Rollback()
				t.Fatalf("begin tx2: %v", err)
			}
			if _, err := tx2.ExecContext(ctx, "UPDATE accounts SET balance = balance + v.delta FROM (VALUES (2, -80, -80)) AS v(id, delta, min_dip) WHERE accounts.id = v.id AND accounts.balance + v.min_dip >= 0"); err != nil {
				_ = tx1.Rollback()
				_ = tx2.Rollback()
				t.Fatalf("tx2 update: %v", err)
			}
			if err := tx2.Commit(); err != nil {
				_ = tx1.Rollback()
				t.Fatalf("tx2 commit: %v", err)
			}

			// tx1 commit must detect the guard failure inside batch applyCommitRebase and abort atomically.
			if err := tx1.Commit(); err == nil {
				t.Fatalf("expected tx1 commit conflict when competing commit invalidated id=2 guard")
			}

			var b1, b2 int64
			if err := sqlDB.QueryRowContext(ctx, "SELECT balance FROM accounts WHERE id = 1").Scan(&b1); err != nil {
				t.Fatalf("query acct 1: %v", err)
			}
			if err := sqlDB.QueryRowContext(ctx, "SELECT balance FROM accounts WHERE id = 2").Scan(&b2); err != nil {
				t.Fatalf("query acct 2: %v", err)
			}
			if b1 != 100 || b2 != 20 {
				t.Fatalf("balances=(%d, %d), want (100, 20) (tx1 must not partially apply)", b1, b2)
			}
		})
	}
}

func TestSQLSimpleIntGuard_ConcurrentGuardedRebaseValues(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		ddl  string
	}{
		{"row", "CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL) ENGINE = row"},
		{"doc_json", "CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL) ENGINE = document WITH (document_format = 'json')"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, t.TempDir()))
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer func() { _ = db.Close() }()
			backend, err := db.NativeSemanticBackend()
			if err != nil {
				t.Fatalf("backend: %v", err)
			}
			mgr := collections.NewCollectionManager(backend)
			defer func() { _ = mgr.Close() }()

			sqlDB := OpenDB(mgr)
			defer func() { _ = sqlDB.Close() }()
			if _, err := sqlDB.ExecContext(ctx, tc.ddl); err != nil {
				t.Fatalf("create: %v", err)
			}
			if _, err := sqlDB.ExecContext(ctx, "INSERT INTO accounts (id, balance) VALUES (1, 100), (2, 10)"); err != nil {
				t.Fatalf("seed: %v", err)
			}

			// Single overdraft filter: account 2 has balance 10 < 50 so only account 1 updates.
			res, err := sqlDB.ExecContext(ctx, "UPDATE accounts SET balance = balance + v.delta FROM (VALUES (1, -50, -50), (2, -50, -50)) AS v(id, delta, min_dip) WHERE accounts.id = v.id AND accounts.balance + v.min_dip >= 0")
			if err != nil {
				t.Fatalf("guarded update: %v", err)
			}
			n, err := res.RowsAffected()
			if err != nil {
				t.Fatalf("rows affected: %v", err)
			}
			if n != 1 {
				t.Fatalf("updated=%d, want 1", n)
			}

			// Concurrent wave rebases on account 1 under explicit READ COMMITTED
			// (8 goroutines x 5 decrements of 1 = 40 -> final 10).
			var wg sync.WaitGroup
			errCh := make(chan error, 8)
			var totalAffected atomic.Int64
			for g := 0; g < 8; g++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := 0; i < 5; i++ {
						tx, e := sqlDB.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
						if e != nil {
							errCh <- e
							return
						}
						r, e := tx.ExecContext(ctx, "UPDATE accounts SET balance = balance + v.delta FROM (VALUES (1, -1, -1)) AS v(id, delta, min_dip) WHERE accounts.id = v.id AND accounts.balance + v.min_dip >= 0")
						if e != nil {
							_ = tx.Rollback()
							errCh <- e
							return
						}
						aff, ae := r.RowsAffected()
						if ae != nil {
							_ = tx.Rollback()
							errCh <- ae
							return
						}
						if e := tx.Commit(); e != nil {
							errCh <- e
							return
						}
						totalAffected.Add(aff)
					}
				}()
			}
			wg.Wait()
			close(errCh)
			for e := range errCh {
				t.Fatalf("concurrent update error: %v", e)
			}

			var b1, b2 int64
			if err := sqlDB.QueryRowContext(ctx, "SELECT balance FROM accounts WHERE id = 1").Scan(&b1); err != nil {
				t.Fatalf("query acct 1: %v", err)
			}
			if err := sqlDB.QueryRowContext(ctx, "SELECT balance FROM accounts WHERE id = 2").Scan(&b2); err != nil {
				t.Fatalf("query acct 2: %v", err)
			}
			if totalAffected.Load() != 40 || b1 != 10 || b2 != 10 {
				t.Fatalf("balances=(%d, %d) totalAffected=%d, want (10, 10) affected=40", b1, b2, totalAffected.Load())
			}
		})
	}
}
