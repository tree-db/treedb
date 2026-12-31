package sql

import (
	"context"
	stdsql "database/sql"
	"fmt"
	"math"
	"strings"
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
	escCol, rawCol, escGuards := compileSimpleIntGuardsForRows([]Expr{escExpr}, targetQuals, escCols, collections.CollectionMeta{Options: collections.CollectionOptions{RowSchema: escSchema}}, nil)
	if want := escapeRowFieldProjectorPath(`a.b\\c`); escCol != want || rawCol != `a.b\\c` || len(escGuards) != 1 {
		t.Fatalf("escaped path=%q raw=%q len=%d, want %q %q len=1", escCol, rawCol, len(escGuards), want, `a.b\\c`)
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

func BenchmarkGuardedUpdateFromValues_DocJSON_256(b *testing.B) {
	ctx := context.Background()
	db, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, b.TempDir()))
	if err != nil {
		b.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	backend, err := db.NativeSemanticBackend()
	if err != nil {
		b.Fatalf("backend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()
	sqlDB := OpenDB(mgr)
	defer func() { _ = sqlDB.Close() }()

	if _, err := sqlDB.ExecContext(ctx, "CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL) ENGINE = document WITH (document_format = 'json')"); err != nil {
		b.Fatalf("create: %v", err)
	}
	const nRows = 256
	var ins strings.Builder
	ins.WriteString("INSERT INTO accounts (id, balance) VALUES ")
	for i := 1; i <= nRows; i++ {
		if i > 1 {
			ins.WriteByte(',')
		}
		fmt.Fprintf(&ins, "(%d, 1000000)", i)
	}
	if _, err := sqlDB.ExecContext(ctx, ins.String()); err != nil {
		b.Fatalf("seed: %v", err)
	}
	var upd strings.Builder
	upd.WriteString("UPDATE accounts SET balance = balance + v.delta FROM (VALUES ")
	for i := 1; i <= nRows; i++ {
		if i > 1 {
			upd.WriteByte(',')
		}
		fmt.Fprintf(&upd, "(%d, -1, -1)", i)
	}
	upd.WriteString(") AS v(id, delta, min_dip) WHERE accounts.id = v.id AND accounts.balance + v.min_dip >= 0")
	updateSQL := upd.String()

	beforeHits := sqlFilterGuardedJoinedFastPathHits.Load()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := sqlDB.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			b.Fatalf("begin: %v", err)
		}
		res, err := tx.ExecContext(ctx, updateSQL)
		if err != nil {
			_ = tx.Rollback()
			b.Fatalf("update: %v", err)
		}
		if aff, err := res.RowsAffected(); err != nil || aff != nRows {
			_ = tx.Rollback()
			b.Fatalf("rows affected=%d err=%v, want %d", aff, err, nRows)
		}
		if err := tx.Rollback(); err != nil {
			b.Fatalf("rollback: %v", err)
		}
	}
	b.StopTimer()
	hits := sqlFilterGuardedJoinedFastPathHits.Load() - beforeHits
	b.ReportMetric(float64(hits)/float64(b.N), "joined_hits/op")
}

func TestFilterGuardedCandidates_JoinedFastPathAndSlabRelease(t *testing.T) {
	ctx := context.Background()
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

	if _, err := sqlDB.ExecContext(ctx, "CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL) ENGINE = document WITH (document_format = 'json')"); err != nil {
		t.Fatalf("create doc_json: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, "INSERT INTO accounts (id, balance) VALUES (1, 100), (2, 10), (4, 50), (5, -9223372036854775808)"); err != nil {
		t.Fatalf("seed doc_json: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, "CREATE TABLE accounts_null (id BIGINT PRIMARY KEY, balance BIGINT) ENGINE = row"); err != nil {
		t.Fatalf("create row nullable: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, "INSERT INTO accounts_null (id, balance) VALUES (3, NULL)"); err != nil {
		t.Fatalf("seed row nullable: %v", err)
	}

	execRC := func(querySQL string) (int64, error) {
		rcTx, bErr := sqlDB.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if bErr != nil {
			return 0, bErr
		}
		r, eErr := rcTx.ExecContext(ctx, querySQL)
		if eErr != nil {
			_ = rcTx.Rollback()
			return 0, eErr
		}
		aff, aErr := r.RowsAffected()
		if aErr != nil {
			_ = rcTx.Rollback()
			return 0, aErr
		}
		if cErr := rcTx.Commit(); cErr != nil {
			return 0, cErr
		}
		return aff, nil
	}

	// 1. All-pass pure-PK VALUES hits W40-1 direct-values fast path (bypassing filterGuardedCandidates).
	before := sqlFilterGuardedJoinedFastPathHits.Load()
	aff, err := execRC("UPDATE accounts SET balance = balance + v.delta FROM (VALUES (1, -10, -10), (4, -10, -10)) AS v(id, delta, min_dip) WHERE accounts.id = v.id AND accounts.balance + v.min_dip >= 0")
	if err != nil {
		t.Fatalf("all-pass update: %v", err)
	}
	if aff != 2 {
		t.Fatalf("all-pass affected=%d, want 2", aff)
	}
	if got := sqlFilterGuardedJoinedFastPathHits.Load() - before; got != 0 {
		t.Fatalf("all-pass direct-values update joined fast-path hits delta=%d, want 0", got)
	}

	// 1b. Non-direct VALUES on doc_json (dotted unused alias fails closed off W40-1) still hits joined fast path.
	before = sqlFilterGuardedJoinedFastPathHits.Load()
	aff, err = execRC(`UPDATE accounts SET balance = balance + v.delta FROM (VALUES (1, 0, -1, 0), (4, 0, -1, 0)) AS v(id, delta, min_dip, "x.unused") WHERE accounts.id = v.id AND accounts.balance + v.min_dip >= 0`)
	if err != nil {
		t.Fatalf("non-direct all-pass update: %v", err)
	}
	if aff != 2 {
		t.Fatalf("non-direct all-pass affected=%d, want 2", aff)
	}
	if got := sqlFilterGuardedJoinedFastPathHits.Load() - before; got != 1 {
		t.Fatalf("non-direct all-pass joined fast-path hits delta=%d, want 1", got)
	}

	// 2. Partial-reject (id=1 passes, id=2 rejects) via direct-values fast path.
	before = sqlFilterGuardedJoinedFastPathHits.Load()
	aff, err = execRC("UPDATE accounts SET balance = balance + v.delta FROM (VALUES (1, -20, -20), (2, -20, -20)) AS v(id, delta, min_dip) WHERE accounts.id = v.id AND accounts.balance + v.min_dip >= 0")
	if err != nil {
		t.Fatalf("partial-reject update: %v", err)
	}
	if aff != 1 {
		t.Fatalf("partial-reject affected=%d, want 1", aff)
	}
	if got := sqlFilterGuardedJoinedFastPathHits.Load() - before; got != 0 {
		t.Fatalf("partial-reject direct-values update joined fast-path hits delta=%d, want 0", got)
	}

	// 3. All-reject via direct-values fast path.
	before = sqlFilterGuardedJoinedFastPathHits.Load()
	aff, err = execRC("UPDATE accounts SET balance = balance + v.delta FROM (VALUES (2, -50, -50)) AS v(id, delta, min_dip) WHERE accounts.id = v.id AND accounts.balance + v.min_dip >= 0")
	if err != nil {
		t.Fatalf("all-reject update: %v", err)
	}
	if aff != 0 {
		t.Fatalf("all-reject affected=%d, want 0", aff)
	}
	if got := sqlFilterGuardedJoinedFastPathHits.Load() - before; got != 0 {
		t.Fatalf("all-reject direct-values update joined fast-path hits delta=%d, want 0", got)
	}

	// 4. NULL balance (on nullable row table) does not pass guard via direct-values fast path.
	before = sqlFilterGuardedJoinedFastPathHits.Load()
	aff, err = execRC("UPDATE accounts_null SET balance = balance + v.delta FROM (VALUES (3, -5, -5)) AS v(id, delta, min_dip) WHERE accounts_null.id = v.id AND accounts_null.balance + v.min_dip >= 0")
	if err != nil {
		t.Fatalf("null balance update: %v", err)
	}
	if aff != 0 {
		t.Fatalf("null balance affected=%d, want 0", aff)
	}
	if got := sqlFilterGuardedJoinedFastPathHits.Load() - before; got != 0 {
		t.Fatalf("null balance direct-values update joined fast-path hits delta=%d, want 0", got)
	}

	// 5. RYOW staged delta write inside same RC transaction (no exclusive lock)
	// is seen accurately (and bypasses joined fast path on direct-values update).
	tx, err := sqlDB.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("begin ryow: %v", err)
	}
	if _, err := tx.ExecContext(ctx, "UPDATE accounts SET balance = balance - 65 WHERE id = 1"); err != nil {
		_ = tx.Rollback()
		t.Fatalf("ryow stage: %v", err)
	}
	before = sqlFilterGuardedJoinedFastPathHits.Load()
	res, err := tx.ExecContext(ctx, "UPDATE accounts SET balance = balance + v.delta FROM (VALUES (1, -10, -10)) AS v(id, delta, min_dip) WHERE accounts.id = v.id AND accounts.balance + v.min_dip >= 0")
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("ryow guarded update: %v", err)
	}
	if aff, _ := res.RowsAffected(); aff != 0 {
		_ = tx.Rollback()
		t.Fatalf("ryow affected=%d, want 0 (staged balance=5 < 10)", aff)
	}
	if got := sqlFilterGuardedJoinedFastPathHits.Load() - before; got != 0 {
		_ = tx.Rollback()
		t.Fatalf("ryow direct-values update joined fast-path hits delta=%d, want 0", got)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("ryow rollback: %v", err)
	}

	// 6. int64 overflow falls back cleanly without incrementing joined fast-path counter.
	before = sqlFilterGuardedJoinedFastPathHits.Load()
	aff, err = execRC("UPDATE accounts SET balance = balance + v.delta FROM (VALUES (5, 0, -1)) AS v(id, delta, min_dip) WHERE accounts.id = v.id AND accounts.balance + v.min_dip >= 0")
	if err == nil && aff != 0 {
		t.Fatalf("overflow affected=%d, want error or 0", aff)
	}
	if got := sqlFilterGuardedJoinedFastPathHits.Load() - before; got != 0 {
		t.Fatalf("overflow must fall back off joined fast path, got delta=%d", got)
	}

	// 7. Direct unit test: keepJoinedSlab=true retains joinedTbl/pooledSlab across
	// filterGuardedCandidates, then releaseJoinedSlab clears both; plus canceled ctx error.
	t.Run("direct_keepJoinedSlab_and_cancel", func(t *testing.T) {
		schema := &collections.RowSchema{
			Columns: []collections.RowColumnDef{
				{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", PrimaryKey: true},
				{Name: "balance", Type: collections.RowColInt64, DeclaredType: "BIGINT"},
			},
		}
		slab, slabHandle := getPooledValuesSlab(6)
		slab[0] = query.Int64Value(1)
		slab[1] = query.Int64Value(100)
		slab[2] = query.Int64Value(-10)
		slab[3] = query.Int64Value(2)
		slab[4] = query.Int64Value(5)
		slab[5] = query.Int64Value(-10)
		rows, rowsHandle := getPooledMemTableRows(2)
		rows = rows[:2]
		rows[0] = slab[0:3]
		rows[1] = slab[3:6]

		joinedTbl := &memTable{
			columns:    []string{"id", "balance", "delta"},
			colIndex:   map[string]int{"accounts.id": 0, "accounts.balance": 1, "v.delta": 2, "id": 0, "balance": 1, "delta": 2},
			rows:       rows,
			pooledSlab: slabHandle,
			pooledRows: rowsHandle,
		}
		joinRes := &multiDMLJoinResult{
			joinedTbl:  joinedTbl,
			nTarget:    2,
			matchedIDs: [][]byte{[]byte("k1"), []byte("k2")},
		}
		assigns := []Assignment{{
			Column: "balance",
			Value: &BinaryExpr{
				Op:    query.OpAdd,
				Left:  &IdentExpr{Parts: []string{"accounts", "balance"}},
				Right: &IdentExpr{Parts: []string{"v", "delta"}},
			},
		}}
		ops, lease, ok, err := tryCompileMultiUpdateIntDeltaOpsCore(joinRes, assigns, nil, schema, false, true)
		defer lease.release()
		if err != nil || !ok || len(ops) != 2 {
			t.Fatalf("tryCompileMultiUpdateIntDeltaOpsCore: ok=%v len=%d err=%v", ok, len(ops), err)
		}
		if joinRes.joinedTbl.rows == nil || joinRes.joinedTbl.pooledSlab == nil {
			t.Fatalf("expected joinedTbl.rows and pooledSlab retained when keepJoinedSlab=true")
		}
		guardSpec := &sqlRCGuardSpec{
			tableName:        "accounts",
			simpleIntCol:     "balance",
			simpleIntColName: "balance",
			simpleIntGuards: []sqlSimpleIntGuard{
				{op: query.OpGte, addend: -10, rhs: 0},
				{op: query.OpGte, addend: -10, rhs: 0},
			},
		}

		// Canceled context must return ctx.Err() even on joined fast path.
		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()
		if _, _, _, _, cErr := filterGuardedCandidates(canceledCtx, nil, "accounts", nil, joinRes.matchedIDs, ops, guardSpec, joinRes.joinedTbl, joinRes.nTarget); cErr != context.Canceled {
			t.Fatalf("canceled ctx err=%v, want context.Canceled", cErr)
		}

		// Non-canceled context filters strictly to row 0 via joined fast path.
		beforeUnit := sqlFilterGuardedJoinedFastPathHits.Load()
		keptIDs, keptOps, _, keptSG, fErr := filterGuardedCandidates(ctx, nil, "accounts", nil, joinRes.matchedIDs, ops, guardSpec, joinRes.joinedTbl, joinRes.nTarget)
		if fErr != nil {
			t.Fatalf("filterGuardedCandidates: %v", fErr)
		}
		if len(keptIDs) != 1 || string(keptIDs[0]) != "k1" || len(keptOps) != 1 || len(keptSG) != 1 {
			t.Fatalf("unexpected kept slices: ids=%v lenOps=%d lenSG=%d", keptIDs, len(keptOps), len(keptSG))
		}
		if got := sqlFilterGuardedJoinedFastPathHits.Load() - beforeUnit; got != 1 {
			t.Fatalf("unit joined fast-path hits delta=%d, want 1", got)
		}

		// Staged TemplateV1 JSON forces bypass of joined fast path (falls through
		// to tx.GetInto without incrementing sqlFilterGuardedJoinedFastPathHits).
		stagedTx, stErr := mgr.BeginTransaction()
		if stErr != nil {
			t.Fatalf("mgr.BeginTransaction: %v", stErr)
		}
		defer func() { _ = stagedTx.Abort() }()
		staged := map[string]map[string][]byte{"accounts": {"k1": []byte(`{"balance":100}`)}}
		beforeStaged := sqlFilterGuardedJoinedFastPathHits.Load()
		if _, _, _, _, sErr := filterGuardedCandidates(ctx, stagedTx, "accounts", staged, joinRes.matchedIDs, ops, guardSpec, joinRes.joinedTbl, joinRes.nTarget); sErr != nil {
			t.Fatalf("filterGuardedCandidates with stagedTemplateJSON: %v", sErr)
		}
		if got := sqlFilterGuardedJoinedFastPathHits.Load() - beforeStaged; got != 0 {
			t.Fatalf("stagedTemplateJSON must bypass joined fast path, got hits delta=%d", got)
		}

		// Release joined slab and confirm both rows and pooledSlab are cleared.
		joinRes.releaseJoinedSlab()
		if joinRes.joinedTbl.rows != nil || joinRes.joinedTbl.pooledSlab != nil {
			t.Fatalf("expected joinedTbl.rows==nil and pooledSlab==nil after releaseJoinedSlab, got rows=%v pooledSlab=%v", joinRes.joinedTbl.rows, joinRes.joinedTbl.pooledSlab)
		}
	})

	// Verify final balances after all successful updates:
	// id=1: 100 - 10 - 20 = 70 (RYOW rolled back)
	// id=2: 10 (all rejected)
	// id=3: NULL
	// id=4: 50 - 10 = 40
	var b1, b2, b4 int64
	var b3 stdsql.NullInt64
	if err := sqlDB.QueryRowContext(ctx, "SELECT balance FROM accounts WHERE id = 1").Scan(&b1); err != nil {
		t.Fatalf("query 1: %v", err)
	}
	if err := sqlDB.QueryRowContext(ctx, "SELECT balance FROM accounts WHERE id = 2").Scan(&b2); err != nil {
		t.Fatalf("query 2: %v", err)
	}
	if err := sqlDB.QueryRowContext(ctx, "SELECT balance FROM accounts_null WHERE id = 3").Scan(&b3); err != nil {
		t.Fatalf("query 3: %v", err)
	}
	if err := sqlDB.QueryRowContext(ctx, "SELECT balance FROM accounts WHERE id = 4").Scan(&b4); err != nil {
		t.Fatalf("query 4: %v", err)
	}
	if b1 != 70 || b2 != 10 || b3.Valid || b4 != 40 {
		t.Fatalf("final balances=(%d, %d, %v, %d), want (70, 10, NULL, 40)", b1, b2, b3, b4)
	}
}
