package sql

import (
	"context"
	stdsql "database/sql"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func TestSelectInTxPKInCorrectnessMatrix(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, conn := openBatchStagingTestDB(t)
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(16)

	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INT PRIMARY KEY, balance INT, grp INT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE accounts: %v", err)
	}
	for i := 1; i <= 50; i++ {
		bal := i * 10
		if i%2 == 0 {
			bal = -i
		}
		if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO accounts (id, balance, grp) VALUES (%d, %d, %d)`, i, bal, i%3)); err != nil {
			t.Fatalf("INSERT %d: %v", i, err)
		}
	}

	// 1. Residual predicate with PK IN (...) FOR UPDATE MUST still filter and MUST NOT elide!
	{
		beforeElide := txPKFilterElidedHits.Load()
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx residual IN: %v", err)
		}
		rs, err := tx.QueryContext(ctx, `SELECT id, balance FROM accounts WHERE id IN (1, 2, 3, 4, 5, 6) AND balance > 0 ORDER BY id ASC FOR UPDATE`)
		if err != nil {
			_ = tx.Rollback()
			t.Fatalf("residual IN FOR UPDATE: %v", err)
		}
		var ids []int64
		for rs.Next() {
			var id, bal int64
			if err := rs.Scan(&id, &bal); err != nil {
				_ = rs.Close()
				_ = tx.Rollback()
				t.Fatalf("Scan: %v", err)
			}
			if bal <= 0 {
				t.Fatalf("residual filter leaked row id=%d balance=%d", id, bal)
			}
			ids = append(ids, id)
		}
		_ = rs.Close()
		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit residual IN: %v", err)
		}
		if len(ids) != 3 || ids[0] != 1 || ids[1] != 3 || ids[2] != 5 {
			t.Fatalf("residual IN FOR UPDATE got ids=%v, want [1 3 5]", ids)
		}
		if delta := txPKFilterElidedHits.Load() - beforeElide; delta != 0 {
			t.Fatalf("residual IN FOR UPDATE elided %d times, want 0", delta)
		}
	}

	// 2. Residual predicate with single PK = ? MUST still filter and MUST NOT elide!
	{
		beforeElide := txPKFilterElidedHits.Load()
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx residual eq: %v", err)
		}
		rs, err := tx.QueryContext(ctx, `SELECT id FROM accounts WHERE id = 2 AND balance > 0`)
		if err != nil {
			_ = tx.Rollback()
			t.Fatalf("residual eq: %v", err)
		}
		count := 0
		for rs.Next() {
			count++
		}
		_ = rs.Close()
		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit residual eq: %v", err)
		}
		if count != 0 {
			t.Fatalf("residual eq returned %d rows, want 0", count)
		}
		if delta := txPKFilterElidedHits.Load() - beforeElide; delta != 0 {
			t.Fatalf("residual eq elided %d times, want 0", delta)
		}
	}

	// 3. GROUP BY / aggregate with PK IN (...) and PK = ? MUST still filter and MUST NOT elide!
	{
		beforeElide := txPKFilterElidedHits.Load()
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx agg IN: %v", err)
		}
		var cnt int64
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM accounts WHERE id IN (1, 2, 3, 4, 5)`).Scan(&cnt); err != nil {
			_ = tx.Rollback()
			t.Fatalf("COUNT(*) IN: %v", err)
		}
		if cnt != 5 {
			_ = tx.Rollback()
			t.Fatalf("COUNT(*) WHERE id IN (1..5) = %d, want 5", cnt)
		}
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM accounts WHERE id = 1`).Scan(&cnt); err != nil {
			_ = tx.Rollback()
			t.Fatalf("COUNT(*) eq: %v", err)
		}
		if cnt != 1 {
			_ = tx.Rollback()
			t.Fatalf("COUNT(*) WHERE id = 1 = %d, want 1", cnt)
		}
		rs, err := tx.QueryContext(ctx, `SELECT grp, COUNT(*) FROM accounts WHERE id IN (1, 2, 3, 4, 5) GROUP BY grp ORDER BY grp ASC`)
		if err != nil {
			_ = tx.Rollback()
			t.Fatalf("GROUP BY IN: %v", err)
		}
		gotGrp := make(map[int64]int64)
		for rs.Next() {
			var g, c int64
			if err := rs.Scan(&g, &c); err != nil {
				_ = rs.Close()
				_ = tx.Rollback()
				t.Fatalf("Scan GROUP BY: %v", err)
			}
			gotGrp[g] = c
		}
		_ = rs.Close()
		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit agg IN: %v", err)
		}
		if gotGrp[0] != 1 || gotGrp[1] != 2 || gotGrp[2] != 2 {
			t.Fatalf("GROUP BY IN counts = %v, want {0:1, 1:2, 2:2}", gotGrp)
		}
		if delta := txPKFilterElidedHits.Load() - beforeElide; delta != 0 {
			t.Fatalf("grouped queries elided %d times, want 0", delta)
		}
	}

	// 4. Exact PK IN with NULLs, duplicates, and missing IDs; and exact PK = ? without projecting PK.
	{
		beforeElide := txPKFilterElidedHits.Load()
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx exact IN: %v", err)
		}
		rs, err := tx.QueryContext(ctx, `SELECT balance FROM accounts WHERE id IN (5, NULL, 1, 5, 999, 3, NULL, 1) ORDER BY id ASC`)
		if err != nil {
			_ = tx.Rollback()
			t.Fatalf("exact IN: %v", err)
		}
		var bals []int64
		for rs.Next() {
			var bal int64
			if err := rs.Scan(&bal); err != nil {
				_ = rs.Close()
				_ = tx.Rollback()
				t.Fatalf("Scan: %v", err)
			}
			bals = append(bals, bal)
		}
		_ = rs.Close()
		var bal1 int64
		if err := tx.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = $1`, int64(3)).Scan(&bal1); err != nil {
			_ = tx.Rollback()
			t.Fatalf("exact eq: %v", err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit exact IN: %v", err)
		}
		if len(bals) != 3 || bals[0] != 10 || bals[1] != 30 || bals[2] != 50 {
			t.Fatalf("exact IN balances = %v, want [10 30 50]", bals)
		}
		if bal1 != 30 {
			t.Fatalf("exact eq balance = %d, want 30", bal1)
		}
		if delta := txPKFilterElidedHits.Load() - beforeElide; delta != 2 {
			t.Fatalf("exact PK IN + PK eq elided %d times, want 2", delta)
		}
	}

	// 5. NOT IN, NULL =, and coercion/type mismatch MUST fail closed (not elide).
	{
		beforeElide := txPKFilterElidedHits.Load()
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx fail-closed: %v", err)
		}
		rs, err := tx.QueryContext(ctx, `SELECT id FROM accounts WHERE id NOT IN (1, 2, 3)`)
		if err != nil {
			_ = tx.Rollback()
			t.Fatalf("NOT IN: %v", err)
		}
		notInCount := 0
		for rs.Next() {
			notInCount++
		}
		_ = rs.Close()
		if notInCount != 47 {
			_ = tx.Rollback()
			t.Fatalf("NOT IN count = %d, want 47", notInCount)
		}
		rs, err = tx.QueryContext(ctx, `SELECT id FROM accounts WHERE id = $1`, nil)
		if err != nil {
			_ = tx.Rollback()
			t.Fatalf("id = NULL: %v", err)
		}
		nullEqCount := 0
		for rs.Next() {
			nullEqCount++
		}
		_ = rs.Close()
		if nullEqCount != 0 {
			_ = tx.Rollback()
			t.Fatalf("id = NULL count = %d, want 0", nullEqCount)
		}
		rs, err = tx.QueryContext(ctx, `SELECT id FROM accounts WHERE id IN (1, 'not_an_int')`)
		if err != nil {
			_ = tx.Rollback()
			t.Fatalf("mixed type IN: %v", err)
		}
		mixedCount := 0
		for rs.Next() {
			mixedCount++
		}
		_ = rs.Close()
		if mixedCount != 1 {
			_ = tx.Rollback()
			t.Fatalf("mixed type IN count = %d, want 1", mixedCount)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit fail-closed: %v", err)
		}
		if delta := txPKFilterElidedHits.Load() - beforeElide; delta != 0 {
			t.Fatalf("fail-closed queries elided %d times, want 0", delta)
		}
	}

	// 6. Concurrent Read Committed FOR UPDATE refresh (both single PK and PK IN, without projecting PK).
	{
		beforeElide := txPKFilterElidedHits.Load()
		tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx1 BeginTx: %v", err)
		}
		if _, err := tx1.ExecContext(ctx, `UPDATE accounts SET balance = 7001 WHERE id = 1`); err != nil {
			_ = tx1.Rollback()
			t.Fatalf("tx1 UPDATE 1: %v", err)
		}
		if _, err := tx1.ExecContext(ctx, `UPDATE accounts SET balance = 7002 WHERE id = 2`); err != nil {
			_ = tx1.Rollback()
			t.Fatalf("tx1 UPDATE 2: %v", err)
		}

		type refreshResult struct {
			singleBal int64
			inBals    []int64
		}
		doneCh := make(chan refreshResult, 1)
		errCh := make(chan error, 1)
		started := make(chan struct{})
		go func() {
			tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
			if err != nil {
				errCh <- err
				return
			}
			var initBal int64
			if err := tx2.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 2`).Scan(&initBal); err != nil {
				_ = tx2.Rollback()
				errCh <- err
				return
			}
			close(started)
			// Single PK FOR UPDATE refresh without projecting PK column.
			var singleBal int64
			if err := tx2.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1 FOR UPDATE`).Scan(&singleBal); err != nil {
				_ = tx2.Rollback()
				errCh <- err
				return
			}
			// PK IN FOR UPDATE refresh without projecting PK column.
			rs, err := tx2.QueryContext(ctx, `SELECT balance FROM accounts WHERE id IN (2, 1) ORDER BY balance DESC FOR UPDATE`)
			if err != nil {
				_ = tx2.Rollback()
				errCh <- err
				return
			}
			var inBals []int64
			for rs.Next() {
				var b int64
				if err := rs.Scan(&b); err != nil {
					_ = rs.Close()
					_ = tx2.Rollback()
					errCh <- err
					return
				}
				inBals = append(inBals, b)
			}
			_ = rs.Close()
			if err := tx2.Commit(); err != nil {
				errCh <- err
				return
			}
			doneCh <- refreshResult{singleBal: singleBal, inBals: inBals}
		}()

		<-started
		time.Sleep(50 * time.Millisecond)
		if err := tx1.Commit(); err != nil {
			t.Fatalf("tx1 Commit: %v", err)
		}
		select {
		case err := <-errCh:
			t.Fatalf("tx2 error: %v", err)
		case got := <-doneCh:
			if got.singleBal != 7001 {
				t.Fatalf("single PK RC refresh balance = %d, want 7001", got.singleBal)
			}
			if len(got.inBals) != 2 || got.inBals[0] != 7002 || got.inBals[1] != 7001 {
				t.Fatalf("PK IN RC refresh balances = %v, want [7002 7001]", got.inBals)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for tx2 RC refresh")
		}
		if delta := txPKFilterElidedHits.Load() - beforeElide; delta < 3 {
			t.Fatalf("RC refresh exact PK queries elided %d times, want >= 3", delta)
		}
	}

	// 7. Concurrent RC FOR UPDATE refresh with residual filter where row stops matching.
	{
		beforeElide := txPKFilterElidedHits.Load()
		tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx1 residual refresh BeginTx: %v", err)
		}
		if _, err := tx1.ExecContext(ctx, `UPDATE accounts SET balance = -999 WHERE id = 3`); err != nil {
			_ = tx1.Rollback()
			t.Fatalf("tx1 UPDATE 3: %v", err)
		}

		doneCh := make(chan []int64, 1)
		errCh := make(chan error, 1)
		started := make(chan struct{})
		go func() {
			tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
			if err != nil {
				errCh <- err
				return
			}
			var initBal int64
			if err := tx2.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 3`).Scan(&initBal); err != nil {
				_ = tx2.Rollback()
				errCh <- err
				return
			}
			close(started)
			rs, err := tx2.QueryContext(ctx, `SELECT id FROM accounts WHERE id IN (3, 5) AND balance > 0 ORDER BY id ASC FOR UPDATE`)
			if err != nil {
				_ = tx2.Rollback()
				errCh <- err
				return
			}
			var ids []int64
			for rs.Next() {
				var id int64
				if err := rs.Scan(&id); err != nil {
					_ = rs.Close()
					_ = tx2.Rollback()
					errCh <- err
					return
				}
				ids = append(ids, id)
			}
			_ = rs.Close()
			if err := tx2.Commit(); err != nil {
				errCh <- err
				return
			}
			doneCh <- ids
		}()

		<-started
		time.Sleep(50 * time.Millisecond)
		if err := tx1.Commit(); err != nil {
			t.Fatalf("tx1 residual commit: %v", err)
		}
		select {
		case err := <-errCh:
			t.Fatalf("tx2 residual error: %v", err)
		case ids := <-doneCh:
			if len(ids) != 1 || ids[0] != 5 {
				t.Fatalf("residual RC refresh ids = %v, want [5]", ids)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for tx2 residual RC refresh")
		}
		// Only the initial snapshot-pin SELECT WHERE id = 3 should elide; the residual query MUST NOT elide.
		if delta := txPKFilterElidedHits.Load() - beforeElide; delta != 1 {
			t.Fatalf("residual RC refresh elide delta = %d, want 1", delta)
		}
	}

	// 8. Schemaless collection: _id = ? and _id IN (...) elide cleanly; non-PK id = ? fails closed.
	{
		if _, err := conn.mgr.CreateCollection(&collections.CollectionMeta{Name: "schemaless_docs"}); err != nil {
			t.Fatalf("CreateCollection schemaless_docs: %v", err)
		}
		col, err := conn.mgr.OpenCollection("schemaless_docs")
		if err != nil {
			t.Fatalf("OpenCollection schemaless_docs: %v", err)
		}
		if _, err := col.InsertContext(ctx, []byte("doc-a"), []byte(`{"id":1,"v":"a"}`)); err != nil {
			t.Fatalf("InsertContext a: %v", err)
		}
		if _, err := col.InsertContext(ctx, []byte("doc-b"), []byte(`{"id":2,"v":"b"}`)); err != nil {
			t.Fatalf("InsertContext b: %v", err)
		}

		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx schemaless: %v", err)
		}
		beforeElide := txPKFilterElidedHits.Load()
		var v string
		if err := tx.QueryRowContext(ctx, `SELECT v FROM schemaless_docs WHERE _id = 'doc-a'`).Scan(&v); err != nil {
			_ = tx.Rollback()
			t.Fatalf("schemaless _id eq: %v", err)
		}
		if v != "a" {
			_ = tx.Rollback()
			t.Fatalf("schemaless _id eq got %q, want a", v)
		}
		rs, err := tx.QueryContext(ctx, `SELECT v FROM schemaless_docs WHERE _id IN ('doc-b', 'doc-a', NULL) ORDER BY _id ASC`)
		if err != nil {
			_ = tx.Rollback()
			t.Fatalf("schemaless _id IN: %v", err)
		}
		var vs []string
		for rs.Next() {
			var s string
			if err := rs.Scan(&s); err != nil {
				_ = rs.Close()
				_ = tx.Rollback()
				t.Fatalf("Scan: %v", err)
			}
			vs = append(vs, s)
		}
		_ = rs.Close()
		if len(vs) != 2 || vs[0] != "a" || vs[1] != "b" {
			_ = tx.Rollback()
			t.Fatalf("schemaless _id IN got %v, want [a b]", vs)
		}
		if delta := txPKFilterElidedHits.Load() - beforeElide; delta != 2 {
			_ = tx.Rollback()
			t.Fatalf("schemaless _id queries elided %d times, want 2", delta)
		}

		beforeElide = txPKFilterElidedHits.Load()
		if err := tx.QueryRowContext(ctx, `SELECT v FROM schemaless_docs WHERE id = 1`).Scan(&v); err != nil {
			_ = tx.Rollback()
			t.Fatalf("schemaless non-PK id eq: %v", err)
		}
		if v != "a" {
			_ = tx.Rollback()
			t.Fatalf("schemaless non-PK id eq got %q, want a", v)
		}
		if delta := txPKFilterElidedHits.Load() - beforeElide; delta != 0 {
			_ = tx.Rollback()
			t.Fatalf("schemaless non-PK query elided %d times, want 0", delta)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit schemaless: %v", err)
		}
	}

	// 9. Unit guard check on canElideExactPKFilter: injected conjunct & RLS MUST fail closed.
	{
		col, err := conn.mgr.OpenCollection("accounts")
		if err != nil {
			t.Fatalf("OpenCollection accounts: %v", err)
		}
		schema := col.Meta().Options.RowSchema
		sel := &SelectStmt{
			From:  TableRef{Name: "accounts"},
			Where: &InExpr{Child: &IdentExpr{Parts: []string{"id"}}, List: []Expr{&LiteralExpr{Val: query.Int64Value(1)}}},
		}
		exactPlan := query.QueryPlan{
			Filter: query.In(query.Field("id"), query.Int64Value(1)),
		}
		if !canElideExactPKFilter(sel, exactPlan, col, conn.mgr, schema, false, true) {
			t.Fatalf("expected exact PK IN plan without RLS to be elidable")
		}
		injectedPlan := query.QueryPlan{
			Filter: query.And(
				query.In(query.Field("id"), query.Int64Value(1)),
				query.Eq(query.Field("tenant_id"), query.Lit(query.StringValue("t1"))),
			),
		}
		if canElideExactPKFilter(sel, injectedPlan, col, conn.mgr, schema, false, true) {
			t.Fatalf("injected conjunct in plan.Filter MUST NOT elide")
		}
		groupedPlan := exactPlan
		groupedPlan.GroupBy = &query.GroupBySpec{}
		if canElideExactPKFilter(sel, groupedPlan, col, conn.mgr, schema, false, true) {
			t.Fatalf("grouped plan MUST NOT elide")
		}
		selWithJoin := *sel
		selWithJoin.Join = &JoinClause{}
		if canElideExactPKFilter(&selWithJoin, exactPlan, col, conn.mgr, schema, false, true) {
			t.Fatalf("joined select MUST NOT elide")
		}
		selWithUnnest := *sel
		selWithUnnest.Unnest = &UnnestClause{}
		if canElideExactPKFilter(&selWithUnnest, exactPlan, col, conn.mgr, schema, false, true) {
			t.Fatalf("unnest select MUST NOT elide")
		}
		if _, err := conn.mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "rls_guard_test",
			Options: collections.CollectionOptions{Engine: collections.EngineRow, RowSchema: schema},
		}); err != nil {
			t.Fatalf("CreateCollection rls_guard_test: %v", err)
		}
		rlsCol, err := conn.mgr.OpenCollection("rls_guard_test")
		if err != nil {
			t.Fatalf("OpenCollection rls_guard_test: %v", err)
		}
		rlsCol.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "grp"})
		rlsSel := *sel
		rlsSel.From = TableRef{Name: "rls_guard_test"}
		if canElideExactPKFilter(&rlsSel, exactPlan, rlsCol, conn.mgr, schema, false, true) {
			t.Fatalf("RLS-enabled collection MUST NOT elide")
		}
		if canElideExactPKFilter(&rlsSel, exactPlan, nil, conn.mgr, schema, false, true) {
			t.Fatalf("RLS-enabled collection with nil col handle MUST NOT elide via mgr fallback")
		}
	}
}

func TestSelectInTxPKInFloat64PKFailClosed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, _ := openBatchStagingTestDB(t)
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(4)

	if _, err := db.ExecContext(ctx, `CREATE TABLE float_pk (id DOUBLE PRECISION PRIMARY KEY, val INT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE float_pk: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO float_pk (id, val) VALUES ($1, $2), ($3, $4)`, float64(uint64(1)<<63), int64(42), 1.5, int64(7)); err != nil {
		t.Fatalf("INSERT float_pk: %v", err)
	}

	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	// Querying a DOUBLE PRECISION PRIMARY KEY row storing 2^63 (9223372036854775808.0)
	// with int64(math.MaxInt64) MUST return 0 rows and MUST fail closed (0 elisions),
	// even on ARM64 where int64(float64(math.MaxInt64)) saturates back to math.MaxInt64.
	beforeElide := txPKFilterElidedHits.Load()
	for _, q := range []string{
		`SELECT val FROM float_pk WHERE id = $1`,
		`SELECT val FROM float_pk WHERE id IN ($1)`,
	} {
		rs, err := tx.QueryContext(ctx, q, int64(math.MaxInt64))
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		rows := 0
		for rs.Next() {
			rows++
		}
		if err := rs.Err(); err != nil {
			_ = rs.Close()
			t.Fatalf("%s rs.Err: %v", q, err)
		}
		_ = rs.Close()
		if rows != 0 {
			t.Fatalf("%s with math.MaxInt64 returned %d rows, want 0", q, rows)
		}
	}

	// Exact float lookup still returns the expected row while failing closed on elision.
	for _, q := range []string{
		`SELECT val FROM float_pk WHERE id = $1`,
		`SELECT val FROM float_pk WHERE id IN ($1)`,
	} {
		var val int64
		if err := tx.QueryRowContext(ctx, q, 1.5).Scan(&val); err != nil {
			t.Fatalf("%s (1.5): %v", q, err)
		}
		if val != 7 {
			t.Fatalf("%s (1.5) got val=%d, want 7", q, val)
		}
	}

	if delta := txPKFilterElidedHits.Load() - beforeElide; delta != 0 {
		t.Fatalf("RowColFloat64 PK queries elided %d times, want 0", delta)
	}
}

func BenchmarkSelectInTxPKIn1024ForUpdate(b *testing.B) {
	ctx := context.Background()
	db, _ := openBatchStagingBenchDB(b)
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(4)

	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts_bench (id INT PRIMARY KEY, val INT) ENGINE = row`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	bulkInsertIDValRows(b, ctx, db, "accounts_bench", 4096)

	const batchSize = 1024
	placeholders := make([]string, batchSize)
	args := make([]any, batchSize)
	for i := 0; i < batchSize; i++ {
		placeholders[i] = fmt.Sprintf("$%d", i+1)
		args[i] = int64(i*2 + 1)
	}
	q := "SELECT id, val FROM accounts_bench WHERE id IN (" + strings.Join(placeholders, ",") + ") FOR UPDATE"

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			b.Fatalf("BeginTx: %v", err)
		}
		rs, err := tx.QueryContext(ctx, q, args...)
		if err != nil {
			_ = tx.Rollback()
			b.Fatalf("QueryContext: %v", err)
		}
		rows := 0
		for rs.Next() {
			var id, val int64
			if err := rs.Scan(&id, &val); err != nil {
				_ = rs.Close()
				_ = tx.Rollback()
				b.Fatalf("Scan: %v", err)
			}
			rows++
		}
		if err := rs.Err(); err != nil {
			_ = rs.Close()
			_ = tx.Rollback()
			b.Fatalf("rs.Err: %v", err)
		}
		_ = rs.Close()
		if err := tx.Commit(); err != nil {
			b.Fatalf("Commit: %v", err)
		}
		if rows != batchSize {
			b.Fatalf("got %d rows, want %d", rows, batchSize)
		}
	}
}
