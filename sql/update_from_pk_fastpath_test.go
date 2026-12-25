package sql

import (
	"context"
	stdsql "database/sql"
	"fmt"
	"strings"
	"testing"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func TestUpdateFromValuesPKFastPath(t *testing.T) {
	db, conn, cleanup := openStreamTestDB(t)
	defer cleanup()

	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INT PRIMARY KEY, balance INT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	var vals []string
	for i := 1; i <= 50; i++ {
		vals = append(vals, fmt.Sprintf("(%d, %d)", i, 1000))
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES `+strings.Join(vals, ", ")); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	readBal := func(id int) int64 {
		t.Helper()
		var bal int64
		if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = $1`, id).Scan(&bal); err != nil {
			t.Fatalf("SELECT id=%d: %v", id, err)
		}
		return bal
	}

	t.Run("autocommit_matched_unmatched_null", func(t *testing.T) {
		before := multiDMLPointFastPathHits.Load()
		res, err := db.ExecContext(ctx, `
			UPDATE accounts
			SET balance = balance + v.delta
			FROM (VALUES (1, -100), (2, 100), (999, 50), (NULL, 77)) AS v(id, delta)
			WHERE accounts.id = v.id`)
		if err != nil {
			t.Fatalf("UPDATE: %v", err)
		}
		if got := multiDMLPointFastPathHits.Load() - before; got != 1 {
			t.Fatalf("expected fast path hit count delta 1, got %d", got)
		}
		n, err := res.RowsAffected()
		if err != nil {
			t.Fatalf("RowsAffected: %v", err)
		}
		if n != 2 {
			t.Fatalf("expected 2 rows affected, got %d", n)
		}
		if got := readBal(1); got != 900 {
			t.Fatalf("account 1 balance: got %d, want 900", got)
		}
		if got := readBal(2); got != 1100 {
			t.Fatalf("account 2 balance: got %d, want 1100", got)
		}
		if got := readBal(3); got != 1000 {
			t.Fatalf("account 3 balance: got %d, want 1000", got)
		}
	})

	t.Run("duplicate_pk_first_match_with_extra_predicate", func(t *testing.T) {
		before := multiDMLPointFastPathHits.Load()
		// First row for id=3 has flag=0 (filtered out), second has flag=1 (+25), third has flag=1 (+999, ignored).
		res, err := db.ExecContext(ctx, `
			UPDATE accounts AS a
			SET balance = a.balance + v.delta
			FROM (VALUES (3, 0, -500), (3, 1, 25), (3, 1, 999)) AS v(id, flag, delta)
			WHERE a.id = v.id AND v.flag = 1`)
		if err != nil {
			t.Fatalf("UPDATE: %v", err)
		}
		if got := multiDMLPointFastPathHits.Load() - before; got != 1 {
			t.Fatalf("expected fast path hit count delta 1, got %d", got)
		}
		n, err := res.RowsAffected()
		if err != nil {
			t.Fatalf("RowsAffected: %v", err)
		}
		if n != 1 {
			t.Fatalf("expected 1 row affected, got %d", n)
		}
		if got := readBal(3); got != 1025 {
			t.Fatalf("account 3 balance: got %d, want 1025", got)
		}
	})

	t.Run("insufficient_balance_predicate", func(t *testing.T) {
		before := multiDMLPointFastPathHits.Load()
		// Account 4 has 1000, so delta -1500 fails guard; account 5 has 1000, so -400 succeeds.
		res, err := db.ExecContext(ctx, `
			UPDATE accounts
			SET balance = balance + v.delta
			FROM (VALUES (4, -1500), (5, -400)) AS v(id, delta)
			WHERE accounts.id = v.id AND accounts.balance + v.delta >= 0`)
		if err != nil {
			t.Fatalf("UPDATE: %v", err)
		}
		if got := multiDMLPointFastPathHits.Load() - before; got != 1 {
			t.Fatalf("expected fast path hit count delta 1, got %d", got)
		}
		n, err := res.RowsAffected()
		if err != nil {
			t.Fatalf("RowsAffected: %v", err)
		}
		if n != 1 {
			t.Fatalf("expected 1 row affected, got %d", n)
		}
		if got := readBal(4); got != 1000 {
			t.Fatalf("account 4 balance: got %d, want 1000", got)
		}
		if got := readBal(5); got != 600 {
			t.Fatalf("account 5 balance: got %d, want 600", got)
		}
	})

	t.Run("explicit_mvcc_tx_ryow_and_fast_path", func(t *testing.T) {
		mvccDB, err := stdsql.Open("treedb", t.TempDir())
		if err != nil {
			t.Fatalf("sql.Open(treedb): %v", err)
		}
		defer func() { _ = mvccDB.Close() }()
		if _, err := mvccDB.ExecContext(ctx, `CREATE TABLE accounts (id INT PRIMARY KEY, balance INT) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE mvcc: %v", err)
		}
		if _, err := mvccDB.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (10, 1000), (11, 1000), (12, 1000)`); err != nil {
			t.Fatalf("INSERT mvcc: %v", err)
		}

		tx, err := mvccDB.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		defer func() { _ = tx.Rollback() }()

		// Uncommitted write visible via RYOW to the subsequent UPDATE ... FROM.
		if _, err := tx.ExecContext(ctx, `UPDATE accounts SET balance = 500 WHERE id = 10`); err != nil {
			t.Fatalf("seed tx UPDATE: %v", err)
		}
		before := multiDMLPointFastPathHits.Load()
		res, err := tx.ExecContext(ctx, `
			UPDATE accounts
			SET balance = balance + v.delta
			FROM (VALUES (10, -200), (11, 200)) AS v(id, delta)
			WHERE accounts.id = v.id`)
		if err != nil {
			t.Fatalf("tx UPDATE FROM: %v", err)
		}
		if got := multiDMLPointFastPathHits.Load() - before; got != 1 {
			t.Fatalf("expected tx fast path hit count delta 1, got %d", got)
		}
		n, err := res.RowsAffected()
		if err != nil {
			t.Fatalf("RowsAffected: %v", err)
		}
		if n != 2 {
			t.Fatalf("expected 2 rows affected, got %d", n)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit: %v", err)
		}
		var b10, b11 int64
		if err := mvccDB.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 10`).Scan(&b10); err != nil {
			t.Fatalf("SELECT 10: %v", err)
		}
		if err := mvccDB.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 11`).Scan(&b11); err != nil {
			t.Fatalf("SELECT 11: %v", err)
		}
		if b10 != 300 || b11 != 1200 {
			t.Fatalf("mvcc balances: got 10=%d 11=%d, want 300, 1200", b10, b11)
		}
	})

	t.Run("returning_parity", func(t *testing.T) {
		before := multiDMLPointFastPathHits.Load()
		rows, err := db.QueryContext(ctx, `
			UPDATE accounts
			SET balance = balance + v.delta
			FROM (VALUES (20, -50), (21, 50)) AS v(id, delta)
			WHERE accounts.id = v.id
			RETURNING accounts.id, accounts.balance`)
		if err != nil {
			t.Fatalf("UPDATE RETURNING: %v", err)
		}
		defer func() { _ = rows.Close() }()
		if got := multiDMLPointFastPathHits.Load() - before; got != 1 {
			t.Fatalf("expected fast path hit count delta 1, got %d", got)
		}
		got := make(map[int64]int64)
		for rows.Next() {
			var id, bal int64
			if err := rows.Scan(&id, &bal); err != nil {
				t.Fatalf("Scan: %v", err)
			}
			got[id] = bal
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows.Err: %v", err)
		}
		if len(got) != 2 || got[20] != 950 || got[21] != 1050 {
			t.Fatalf("unexpected RETURNING rows: %v", got)
		}
	})

	t.Run("or_predicate_falls_back_cleanly", func(t *testing.T) {
		before := multiDMLPointFastPathHits.Load()
		res, err := db.ExecContext(ctx, `
			UPDATE accounts
			SET balance = balance + v.delta
			FROM (VALUES (30, 10)) AS v(id, delta)
			WHERE accounts.id = v.id OR accounts.id = 31`)
		if err != nil {
			t.Fatalf("UPDATE OR: %v", err)
		}
		if got := multiDMLPointFastPathHits.Load() - before; got != 0 {
			t.Fatalf("expected OR predicate to fall back (delta 0), got %d", got)
		}
		n, err := res.RowsAffected()
		if err != nil {
			t.Fatalf("RowsAffected: %v", err)
		}
		if n != 2 {
			t.Fatalf("expected 2 rows affected, got %d", n)
		}
		if got := readBal(30); got != 1010 {
			t.Fatalf("account 30 balance: got %d, want 1010", got)
		}
		if got := readBal(31); got != 1010 {
			t.Fatalf("account 31 balance: got %d, want 1010", got)
		}
	})

	t.Run("no_full_scan_max_scan_docs", func(t *testing.T) {
		// Force WithMaxScanDocs(1) so a full scan of 50 rows would fail with ErrScanLimitExceeded.
		limitedDB := OpenDB(conn.mgr, WithMaxScanDocs(1))
		defer func() { _ = limitedDB.Close() }()
		before := multiDMLPointFastPathHits.Load()
		res, err := limitedDB.ExecContext(ctx, `
			UPDATE accounts
			SET balance = balance + v.delta
			FROM (VALUES (40, -10), (41, 10)) AS v(id, delta)
			WHERE accounts.id = v.id`)
		if err != nil {
			t.Fatalf("UPDATE with MaxScanDocs=1 failed (indicates full scan!): %v", err)
		}
		if got := multiDMLPointFastPathHits.Load() - before; got != 1 {
			t.Fatalf("expected fast path hit count delta 1, got %d", got)
		}
		n, err := res.RowsAffected()
		if err != nil {
			t.Fatalf("RowsAffected: %v", err)
		}
		if n != 2 {
			t.Fatalf("expected 2 rows affected, got %d", n)
		}
		if got := readBal(40); got != 990 || readBal(41) != 1010 {
			t.Fatalf("unexpected balances after MaxScanDocs=1 UPDATE: 40=%d 41=%d", readBal(40), readBal(41))
		}
	})

	t.Run("explicit_alias_hides_target_base_name", func(t *testing.T) {
		// FROM reuses target's base name "accounts" while target is aliased to "dst".
		// "accounts.id = accounts.k" compares two FROM columns, NOT target.pk = from.col.
		before := multiDMLPointFastPathHits.Load()
		res, err := db.ExecContext(ctx, `
			UPDATE accounts AS dst
			SET balance = dst.balance + 1
			FROM (VALUES (1, 1), (2, 99)) AS accounts(id, k)
			WHERE dst.id = 45 AND accounts.id = accounts.k`)
		if err != nil {
			t.Fatalf("UPDATE aliased self-named FROM: %v", err)
		}
		if got := multiDMLPointFastPathHits.Load() - before; got != 0 {
			t.Fatalf("expected fast path NOT to match hidden base name (delta 0), got %d", got)
		}
		n, err := res.RowsAffected()
		if err != nil {
			t.Fatalf("RowsAffected: %v", err)
		}
		if n != 1 {
			t.Fatalf("expected 1 row affected, got %d", n)
		}
		if got := readBal(45); got != 1001 {
			t.Fatalf("account 45 balance: got %d, want 1001", got)
		}
	})

	t.Run("empty_text_key_skipped_and_valid_key_updated", func(t *testing.T) {
		if _, err := db.ExecContext(ctx, `CREATE TABLE text_accounts (id TEXT PRIMARY KEY, balance INT) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE text_accounts: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO text_accounts (id, balance) VALUES ('a1', 100), ('a2', 200)`); err != nil {
			t.Fatalf("INSERT text_accounts: %v", err)
		}
		before := multiDMLPointFastPathHits.Load()
		res, err := db.ExecContext(ctx, `
			UPDATE text_accounts
			SET balance = balance + v.delta
			FROM (VALUES ('', 99), ('a1', 25)) AS v(id, delta)
			WHERE text_accounts.id = v.id`)
		if err != nil {
			t.Fatalf("UPDATE text_accounts with empty key: %v", err)
		}
		if got := multiDMLPointFastPathHits.Load() - before; got != 1 {
			t.Fatalf("expected fast path hit count delta 1, got %d", got)
		}
		n, err := res.RowsAffected()
		if err != nil {
			t.Fatalf("RowsAffected: %v", err)
		}
		if n != 1 {
			t.Fatalf("expected 1 row affected, got %d", n)
		}
		var b1, b2 int64
		if err := db.QueryRowContext(ctx, `SELECT balance FROM text_accounts WHERE id = 'a1'`).Scan(&b1); err != nil {
			t.Fatalf("SELECT a1: %v", err)
		}
		if err := db.QueryRowContext(ctx, `SELECT balance FROM text_accounts WHERE id = 'a2'`).Scan(&b2); err != nil {
			t.Fatalf("SELECT a2: %v", err)
		}
		if b1 != 125 || b2 != 200 {
			t.Fatalf("text_accounts balances: got a1=%d a2=%d, want 125, 200", b1, b2)
		}
	})

	t.Run("autocommit_rls_enforced_in_read_view", func(t *testing.T) {
		if _, err := db.ExecContext(ctx, `CREATE TABLE rls_accounts (id INT PRIMARY KEY, tenant_id TEXT, balance INT) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE rls_accounts: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO rls_accounts (id, tenant_id, balance) VALUES (1, 't1', 100), (2, 't2', 200)`); err != nil {
			t.Fatalf("INSERT rls_accounts: %v", err)
		}
		col, err := conn.mgr.OpenCollection("rls_accounts")
		if err != nil {
			t.Fatalf("OpenCollection rls_accounts: %v", err)
		}
		col.SetRLSPolicy(collections.RLSPolicy{
			Enabled:     true,
			TenantField: "tenant_id",
		})
		ids := [][]byte{
			func() []byte {
				b, _ := encodePKQueryValueForSeek(col.Meta().Options.RowSchema.Columns[0], mustIntValForTest(1))
				return b
			}(),
			func() []byte {
				b, _ := encodePKQueryValueForSeek(col.Meta().Options.RowSchema.Columns[0], mustIntValForTest(2))
				return b
			}(),
		}

		// Missing principal fails closed.
		if _, err := loadCollectionRowsByIDs(context.Background(), col, nil, nil, "rls_accounts", "rls_accounts", ids, newMemBudget(queryOptionsForTest())); err == nil {
			t.Fatalf("expected ErrRLSMissingPrincipal without principal")
		}

		// Tenant principal sees only its own row inside the snapshot read view.
		tenantCtx := collections.WithPrincipal(ctx, collections.Principal{TenantID: "t1"})
		tbl, err := loadCollectionRowsByIDs(tenantCtx, col, nil, nil, "rls_accounts", "rls_accounts", ids, newMemBudget(queryOptionsForTest()))
		if err != nil {
			t.Fatalf("loadCollectionRowsByIDs(t1): %v", err)
		}
		if len(tbl.rows) != 1 {
			t.Fatalf("expected 1 RLS-visible row for t1, got %d", len(tbl.rows))
		}
		if got := tbl.rows[0][tbl.colIndex["id"]].I64; got != 1 {
			t.Fatalf("expected visible row id=1, got %d", got)
		}

		// Bypass principal sees both rows.
		bypassCtx := collections.WithPrincipal(ctx, collections.Principal{AllowBypass: true})
		allTbl, err := loadCollectionRowsByIDs(bypassCtx, col, nil, nil, "rls_accounts", "rls_accounts", ids, newMemBudget(queryOptionsForTest()))
		if err != nil {
			t.Fatalf("loadCollectionRowsByIDs(bypass): %v", err)
		}
		if len(allTbl.rows) != 2 {
			t.Fatalf("expected 2 rows for AllowBypass principal, got %d", len(allTbl.rows))
		}
	})
}

func mustIntValForTest(v int64) query.Value   { return query.Int64Value(v) }
func queryOptionsForTest() query.QueryOptions { return query.QueryOptions{} }

func BenchmarkUpdateFromValuesPKFastPath(b *testing.B) {
	db, err := stdsql.Open("treedb", b.TempDir())
	if err != nil {
		b.Fatalf("sql.Open(treedb): %v", err)
	}
	defer func() { _ = db.Close() }()

	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INT PRIMARY KEY, balance INT) ENGINE = row`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	const numRows = 10000
	const chunk = 500
	for start := 1; start <= numRows; start += chunk {
		var vals []string
		end := start + chunk - 1
		if end > numRows {
			end = numRows
		}
		for i := start; i <= end; i++ {
			vals = append(vals, fmt.Sprintf("(%d, 100000)", i))
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES `+strings.Join(vals, ", ")); err != nil {
			b.Fatalf("INSERT: %v", err)
		}
	}

	const batch = 64
	var vals []string
	for i := 1; i <= batch; i++ {
		delta := int64(-1)
		if i%2 == 0 {
			delta = 1
		}
		vals = append(vals, fmt.Sprintf("(%d, %d)", (i*131)%numRows+1, delta))
	}
	valuesSQL := strings.Join(vals, ", ")
	fastQ := `UPDATE accounts SET balance = balance + v.delta FROM (VALUES ` + valuesSQL + `) AS v(id, delta) WHERE accounts.id = v.id`
	fallbackQ := `UPDATE accounts SET balance = balance + v.delta FROM (VALUES ` + valuesSQL + `) AS v(id, delta) WHERE accounts.id = v.id OR accounts.id = -1`

	for _, tc := range []struct {
		name string
		q    string
	}{
		{name: "PKPointLookup_10k_batch64", q: fastQ},
		{name: "FallbackScan_10k_batch64", q: fallbackQ},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					b.Fatalf("BeginTx: %v", err)
				}
				if _, err := tx.ExecContext(ctx, tc.q); err != nil {
					_ = tx.Rollback()
					b.Fatalf("UPDATE: %v", err)
				}
				if err := tx.Commit(); err != nil {
					b.Fatalf("Commit: %v", err)
				}
			}
		})
	}
}
