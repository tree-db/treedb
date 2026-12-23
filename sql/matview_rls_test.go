package sql_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"testing"

	"treedb.dev/collections"
	tdbsql "treedb.dev/sql"
)

func matViewRLSOpenDB(t *testing.T, dir string) (*collections.CollectionManager, *stdsql.DB, func()) {
	t.Helper()
	mgr, cleanup := openNonWALBackendTestManager(t, dir)
	db := tdbsql.OpenDB(mgr)
	return mgr, db, func() {
		_ = db.Close()
		cleanup()
	}
}

func matViewRLSMustExec(t *testing.T, db *stdsql.DB, ctx context.Context, q string, args ...any) {
	t.Helper()
	if _, err := db.ExecContext(ctx, q, args...); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

func matViewRLSQueryCount(t *testing.T, db *stdsql.DB, ctx context.Context, q string) int64 {
	t.Helper()
	var n int64
	if err := db.QueryRowContext(ctx, q).Scan(&n); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return n
}

func TestMatViewRLS_CreateAndRefreshRequireBypass(t *testing.T) {
	mgr, db, cleanup := matViewRLSOpenDB(t, t.TempDir())
	defer cleanup()

	bypassCtx := collections.WithPrincipal(context.Background(), collections.Principal{AllowBypass: true})
	t1Ctx := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "t1"})
	noPrinCtx := context.Background()

	matViewRLSMustExec(t, db, bypassCtx, `CREATE TABLE rls_orders (id INT PRIMARY KEY, tenant_id TEXT, amt INT)`)
	matViewRLSMustExec(t, db, bypassCtx, `INSERT INTO rls_orders (id, tenant_id, amt) VALUES (1, 't1', 10), (2, 't2', 20)`)
	mgr.SetCollectionRLSPolicy("rls_orders", collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	// CREATE and CREATE ... WITH NO DATA require AllowBypass.
	for _, q := range []string{
		`CREATE MATERIALIZED VIEW mv_guard AS SELECT tenant_id, amt FROM rls_orders`,
		`CREATE MATERIALIZED VIEW mv_guard_nodata AS SELECT tenant_id, amt FROM rls_orders WITH NO DATA`,
	} {
		if _, err := db.ExecContext(noPrinCtx, q); !errors.Is(err, collections.ErrRLSMissingPrincipal) {
			t.Fatalf("%s (no principal): err = %v, want ErrRLSMissingPrincipal", q, err)
		}
		if _, err := db.ExecContext(t1Ctx, q); !errors.Is(err, collections.ErrRLSDenied) {
			t.Fatalf("%s (non-bypass): err = %v, want ErrRLSDenied", q, err)
		}
	}

	// Bypass CREATE succeeds (both populated and WITH NO DATA).
	matViewRLSMustExec(t, db, bypassCtx, `CREATE MATERIALIZED VIEW mv_guard AS SELECT tenant_id, amt FROM rls_orders`)
	matViewRLSMustExec(t, db, bypassCtx, `CREATE MATERIALIZED VIEW mv_guard_nodata AS SELECT tenant_id, amt FROM rls_orders WITH NO DATA`)

	// REFRESH and REFRESH ... WITH NO DATA require AllowBypass.
	for _, q := range []string{
		`REFRESH MATERIALIZED VIEW mv_guard`,
		`REFRESH MATERIALIZED VIEW mv_guard WITH NO DATA`,
		`REFRESH MATERIALIZED VIEW mv_guard_nodata`,
	} {
		if _, err := db.ExecContext(noPrinCtx, q); !errors.Is(err, collections.ErrRLSMissingPrincipal) {
			t.Fatalf("%s (no principal): err = %v, want ErrRLSMissingPrincipal", q, err)
		}
		if _, err := db.ExecContext(t1Ctx, q); !errors.Is(err, collections.ErrRLSDenied) {
			t.Fatalf("%s (non-bypass): err = %v, want ErrRLSDenied", q, err)
		}
	}

	// Bypass REFRESH succeeds (both WITH DATA and WITH NO DATA).
	matViewRLSMustExec(t, db, bypassCtx, `REFRESH MATERIALIZED VIEW mv_guard_nodata`)
	if got := matViewRLSQueryCount(t, db, bypassCtx, `SELECT COUNT(*) FROM mv_guard_nodata`); got != 2 {
		t.Fatalf("mv_guard_nodata bypass count after refresh = %d, want 2", got)
	}
	matViewRLSMustExec(t, db, bypassCtx, `REFRESH MATERIALIZED VIEW mv_guard WITH NO DATA`)
	if !mgr.CollectionRLSPolicy("mv_guard").Enabled {
		t.Fatalf("expected RLS policy on mv_guard to remain enabled after REFRESH WITH NO DATA")
	}
	if _, err := db.ExecContext(bypassCtx, `SELECT COUNT(*) FROM mv_guard`); err == nil {
		t.Fatalf("expected unpopulated SELECT on mv_guard to fail after WITH NO DATA")
	}

	// Non-RLS materialized view still works without any principal.
	matViewRLSMustExec(t, db, noPrinCtx, `CREATE TABLE pub_items (id INT PRIMARY KEY, v INT)`)
	matViewRLSMustExec(t, db, noPrinCtx, `INSERT INTO pub_items (id, v) VALUES (1, 5)`)
	matViewRLSMustExec(t, db, noPrinCtx, `CREATE MATERIALIZED VIEW mv_pub AS SELECT id, v FROM pub_items`)
	if got := matViewRLSQueryCount(t, db, noPrinCtx, `SELECT COUNT(*) FROM mv_pub`); got != 1 {
		t.Fatalf("mv_pub count without principal = %d, want 1", got)
	}
}

func TestMatViewRLS_SafeDirectTenantInheritance(t *testing.T) {
	mgr, db, cleanup := matViewRLSOpenDB(t, t.TempDir())
	defer cleanup()

	bypassCtx := collections.WithPrincipal(context.Background(), collections.Principal{AllowBypass: true})
	t1Ctx := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "t1"})
	t2Ctx := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "t2"})
	noPrinCtx := context.Background()

	matViewRLSMustExec(t, db, bypassCtx, `CREATE TABLE rls_sales (id INT PRIMARY KEY, tenant_id TEXT, amt INT)`)
	matViewRLSMustExec(t, db, bypassCtx, `INSERT INTO rls_sales (id, tenant_id, amt) VALUES (1, 't1', 100), (2, 't1', 50), (3, 't2', 200)`)
	mgr.SetCollectionRLSPolicy("rls_sales", collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	// Direct projection, SELECT *, and tenant-grouped rollup all inherit RLS cleanly.
	matViewRLSMustExec(t, db, bypassCtx, `CREATE MATERIALIZED VIEW mv_direct AS SELECT s.tenant_id, s.amt FROM rls_sales AS s`)
	matViewRLSMustExec(t, db, bypassCtx, `CREATE MATERIALIZED VIEW mv_star AS SELECT * FROM rls_sales`)
	matViewRLSMustExec(t, db, bypassCtx, `CREATE MATERIALIZED VIEW mv_by_tenant AS SELECT tenant_id, SUM(amt) AS total FROM rls_sales GROUP BY tenant_id`)

	for _, tc := range []struct {
		name string
		mv   string
		ctx  context.Context
		want int64
	}{
		{"direct-t1", "mv_direct", t1Ctx, 2},
		{"direct-t2", "mv_direct", t2Ctx, 1},
		{"direct-bypass", "mv_direct", bypassCtx, 3},
		{"star-t1", "mv_star", t1Ctx, 2},
		{"star-t2", "mv_star", t2Ctx, 1},
		{"grouped-t1", "mv_by_tenant", t1Ctx, 1},
		{"grouped-t2", "mv_by_tenant", t2Ctx, 1},
		{"grouped-bypass", "mv_by_tenant", bypassCtx, 2},
	} {
		if got := matViewRLSQueryCount(t, db, tc.ctx, `SELECT COUNT(*) FROM `+tc.mv); got != tc.want {
			t.Fatalf("%s: count = %d, want %d", tc.name, got, tc.want)
		}
	}

	if got := matViewRLSQueryCount(t, db, t1Ctx, `SELECT total FROM mv_by_tenant`); got != 150 {
		t.Fatalf("t1 mv_by_tenant total = %d, want 150", got)
	}
	if got := matViewRLSQueryCount(t, db, t2Ctx, `SELECT total FROM mv_by_tenant`); got != 200 {
		t.Fatalf("t2 mv_by_tenant total = %d, want 200", got)
	}

	// Missing principal fails closed on inherited MV.
	var n int64
	if err := db.QueryRowContext(noPrinCtx, `SELECT COUNT(*) FROM mv_direct`).Scan(&n); !errors.Is(err, collections.ErrRLSMissingPrincipal) {
		t.Fatalf("mv_direct (no principal): err = %v, want ErrRLSMissingPrincipal", err)
	}

	// Refresh preserves inherited policy and updated tenant rows.
	// Seed row 4 with RLS temporarily disabled because sql/dml.go's
	// execInsertRowSchema calls non-ctx col.InsertRowBatch (out of scope here).
	mgr.SetCollectionRLSPolicy("rls_sales", collections.RLSPolicy{})
	matViewRLSMustExec(t, db, bypassCtx, `INSERT INTO rls_sales (id, tenant_id, amt) VALUES (4, 't1', 25)`)
	mgr.SetCollectionRLSPolicy("rls_sales", collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	matViewRLSMustExec(t, db, bypassCtx, `REFRESH MATERIALIZED VIEW mv_by_tenant`)
	if got := matViewRLSQueryCount(t, db, t1Ctx, `SELECT total FROM mv_by_tenant`); got != 175 {
		t.Fatalf("t1 mv_by_tenant refreshed total = %d, want 175", got)
	}
	if got := matViewRLSQueryCount(t, db, t2Ctx, `SELECT total FROM mv_by_tenant`); got != 200 {
		t.Fatalf("t2 mv_by_tenant refreshed total = %d, want 200", got)
	}

	// Custom TenantField is also inherited properly.
	matViewRLSMustExec(t, db, bypassCtx, `CREATE TABLE rls_org (id INT PRIMARY KEY, org_id TEXT, v INT)`)
	matViewRLSMustExec(t, db, bypassCtx, `INSERT INTO rls_org (id, org_id, v) VALUES (1, 'o1', 7), (2, 'o2', 9)`)
	mgr.SetCollectionRLSPolicy("rls_org", collections.RLSPolicy{Enabled: true, TenantField: "org_id"})
	matViewRLSMustExec(t, db, bypassCtx, `CREATE MATERIALIZED VIEW mv_org AS SELECT org_id, v FROM rls_org`)
	if got := matViewRLSQueryCount(t, db, collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "o1"}), `SELECT v FROM mv_org`); got != 7 {
		t.Fatalf("mv_org o1 v = %d, want 7", got)
	}
}

func TestMatViewRLS_FailClosedFabricatedRollupAndWindow(t *testing.T) {
	mgr, db, cleanup := matViewRLSOpenDB(t, t.TempDir())
	defer cleanup()

	bypassCtx := collections.WithPrincipal(context.Background(), collections.Principal{AllowBypass: true})
	t1Ctx := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "t1"})
	t2Ctx := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "t2"})

	matViewRLSMustExec(t, db, bypassCtx, `CREATE TABLE rls_events (id INT PRIMARY KEY, tenant_id TEXT, fake_tenant TEXT, amt INT)`)
	matViewRLSMustExec(t, db, bypassCtx, `INSERT INTO rls_events (id, tenant_id, fake_tenant, amt) VALUES (1, 't1', 't2', 10), (2, 't2', 't1', 20)`)
	mgr.SetCollectionRLSPolicy("rls_events", collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	// Custom ReadPredicate on base table must also fail closed on the MV.
	matViewRLSMustExec(t, db, bypassCtx, `CREATE TABLE rls_pred (id INT PRIMARY KEY, tenant_id TEXT, amt INT)`)
	matViewRLSMustExec(t, db, bypassCtx, `INSERT INTO rls_pred (id, tenant_id, amt) VALUES (1, 't1', 5), (2, 't2', 6)`)
	mgr.SetCollectionRLSPolicy("rls_pred", collections.RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadPredicate: func(_ context.Context, _ collections.Principal, _ []byte) (bool, error) {
			return true, nil
		},
	})

	cases := []struct {
		name string
		ddl  string
		want int64
	}{
		{"literal-tenant", `CREATE MATERIALIZED VIEW mv_lit AS SELECT 't1' AS tenant_id, amt FROM rls_events`, 2},
		{"func-tenant", `CREATE MATERIALIZED VIEW mv_fn AS SELECT lower(tenant_id) AS tenant_id, amt FROM rls_events`, 2},
		{"other-col-as-tenant", `CREATE MATERIALIZED VIEW mv_other AS SELECT fake_tenant AS tenant_id, amt FROM rls_events`, 2},
		{"mv-alias-spoof", `CREATE MATERIALIZED VIEW mv_alias_spoof (tenant_id, amt) AS SELECT fake_tenant, amt FROM rls_events`, 2},
		{"global-rollup", `CREATE MATERIALIZED VIEW mv_rollup AS SELECT COUNT(*) AS cnt, SUM(amt) AS total FROM rls_events`, 1},
		{"window-leak", `CREATE MATERIALIZED VIEW mv_win AS SELECT tenant_id, COUNT(*) OVER () AS global_cnt FROM rls_events`, 2},
		{"union-branch", `CREATE MATERIALIZED VIEW mv_union AS (SELECT tenant_id, amt FROM rls_events UNION ALL SELECT tenant_id, amt FROM rls_events)`, 4},
		{"scalar-subquery", `CREATE MATERIALIZED VIEW mv_subq AS SELECT tenant_id, (SELECT SUM(amt) FROM rls_events) AS g FROM rls_events`, 2},
		{"base-read-predicate", `CREATE MATERIALIZED VIEW mv_pred AS SELECT tenant_id, amt FROM rls_pred`, 2},
	}

	// An RLS table appearing only on the RHS branch of UNION ALL must still require AllowBypass.
	matViewRLSMustExec(t, db, bypassCtx, `CREATE TABLE pub_union_lhs (id INT PRIMARY KEY, tenant_id TEXT, amt INT)`)
	matViewRLSMustExec(t, db, bypassCtx, `INSERT INTO pub_union_lhs (id, tenant_id, amt) VALUES (1, 't1', 1)`)
	if _, err := db.ExecContext(t1Ctx, `CREATE MATERIALIZED VIEW mv_union_rhs_rls AS (SELECT tenant_id, amt FROM pub_union_lhs UNION ALL SELECT tenant_id, amt FROM rls_events)`); !errors.Is(err, collections.ErrRLSDenied) {
		t.Fatalf("mv_union_rhs_rls (non-bypass): err = %v, want ErrRLSDenied", err)
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			matViewRLSMustExec(t, db, bypassCtx, tc.ddl)
			mvName := tc.ddl[len("CREATE MATERIALIZED VIEW "):]
			for i := 0; i < len(mvName); i++ {
				if mvName[i] == ' ' {
					mvName = mvName[:i]
					break
				}
			}
			// Non-bypass callers must see 0 rows (fail-closed).
			if got := matViewRLSQueryCount(t, db, t1Ctx, `SELECT COUNT(*) FROM `+mvName); got != 0 {
				t.Fatalf("%s t1 count = %d, want 0 (fail-closed)", mvName, got)
			}
			if got := matViewRLSQueryCount(t, db, t2Ctx, `SELECT COUNT(*) FROM `+mvName); got != 0 {
				t.Fatalf("%s t2 count = %d, want 0 (fail-closed)", mvName, got)
			}
			// Bypass caller sees all materialized rows.
			if got := matViewRLSQueryCount(t, db, bypassCtx, `SELECT COUNT(*) FROM `+mvName); got != tc.want {
				t.Fatalf("%s bypass count = %d, want %d", mvName, got, tc.want)
			}
			// Direct WriteCheck on the backing collection fails closed.
			col, err := mgr.OpenCollection(mvName)
			if err != nil {
				t.Fatalf("OpenCollection(%s): %v", mvName, err)
			}
			p := mgr.CollectionRLSPolicy(mvName)
			if !p.Enabled || p.WriteCheck == nil {
				t.Fatalf("%s: expected fail-closed policy with WriteCheck", mvName)
			}
			if err := col.CheckRLSWrite(t1Ctx, collections.Principal{TenantID: "t1"}, p, []byte(`{"tenant_id":"t1"}`)); !errors.Is(err, collections.ErrRLSDenied) {
				t.Fatalf("%s: CheckRLSWrite err = %v, want ErrRLSDenied", mvName, err)
			}
		})
	}
}

func TestMatViewRLS_OverViewNestedMVAndSearchPath(t *testing.T) {
	mgr, db, cleanup := matViewRLSOpenDB(t, t.TempDir())
	defer cleanup()

	bypassCtx := collections.WithPrincipal(context.Background(), collections.Principal{AllowBypass: true})
	t1Ctx := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "t1"})
	noPrinCtx := context.Background()

	// View over an RLS table.
	matViewRLSMustExec(t, db, bypassCtx, `CREATE TABLE rls_src (id INT PRIMARY KEY, tenant_id TEXT, amt INT)`)
	matViewRLSMustExec(t, db, bypassCtx, `INSERT INTO rls_src (id, tenant_id, amt) VALUES (1, 't1', 11), (2, 't2', 22)`)
	mgr.SetCollectionRLSPolicy("rls_src", collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	matViewRLSMustExec(t, db, bypassCtx, `CREATE VIEW v_rls AS SELECT id, tenant_id, amt FROM rls_src`)

	if _, err := db.ExecContext(noPrinCtx, `CREATE MATERIALIZED VIEW mv_over_view AS SELECT tenant_id, amt FROM v_rls`); !errors.Is(err, collections.ErrRLSMissingPrincipal) {
		t.Fatalf("mv_over_view (no principal): err = %v, want ErrRLSMissingPrincipal", err)
	}
	if _, err := db.ExecContext(t1Ctx, `CREATE MATERIALIZED VIEW mv_over_view AS SELECT tenant_id, amt FROM v_rls`); !errors.Is(err, collections.ErrRLSDenied) {
		t.Fatalf("mv_over_view (non-bypass): err = %v, want ErrRLSDenied", err)
	}
	matViewRLSMustExec(t, db, bypassCtx, `CREATE MATERIALIZED VIEW mv_over_view AS SELECT tenant_id, amt FROM v_rls`)
	if got := matViewRLSQueryCount(t, db, t1Ctx, `SELECT COUNT(*) FROM mv_over_view`); got != 0 {
		t.Fatalf("mv_over_view t1 count = %d, want 0 (fail-closed)", got)
	}
	if got := matViewRLSQueryCount(t, db, bypassCtx, `SELECT COUNT(*) FROM mv_over_view`); got != 2 {
		t.Fatalf("mv_over_view bypass count = %d, want 2", got)
	}
	if _, err := db.ExecContext(t1Ctx, `REFRESH MATERIALIZED VIEW mv_over_view`); !errors.Is(err, collections.ErrRLSDenied) {
		t.Fatalf("REFRESH mv_over_view (non-bypass): err = %v, want ErrRLSDenied", err)
	}

	// Nested MV over an RLS-backed MV.
	matViewRLSMustExec(t, db, bypassCtx, `CREATE MATERIALIZED VIEW mv_base AS SELECT tenant_id, amt FROM rls_src`)
	if _, err := db.ExecContext(t1Ctx, `CREATE MATERIALIZED VIEW mv_nested AS SELECT tenant_id, amt FROM mv_base`); !errors.Is(err, collections.ErrRLSDenied) {
		t.Fatalf("mv_nested (non-bypass): err = %v, want ErrRLSDenied", err)
	}
	matViewRLSMustExec(t, db, bypassCtx, `CREATE MATERIALIZED VIEW mv_nested AS SELECT tenant_id, amt FROM mv_base`)
	if got := matViewRLSQueryCount(t, db, t1Ctx, `SELECT COUNT(*) FROM mv_nested`); got != 0 {
		t.Fatalf("mv_nested t1 count = %d, want 0 (fail-closed)", got)
	}

	// search_path resolution to a non-public schema with RLS enabled.
	conn, err := db.Conn(bypassCtx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	defer func() { _ = conn.Close() }()

	for _, q := range []string{
		`CREATE SCHEMA rls_s`,
		`SET search_path TO rls_s`,
		`CREATE TABLE scoped (id INT PRIMARY KEY, tenant_id TEXT, v INT)`,
		`INSERT INTO scoped (id, tenant_id, v) VALUES (1, 't1', 3), (2, 't2', 4)`,
		`CREATE VIEW v_scoped AS SELECT id, tenant_id, v FROM scoped`,
	} {
		if _, err := conn.ExecContext(bypassCtx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	mgr.SetCollectionRLSPolicy("rls_s.scoped", collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	if _, err := conn.ExecContext(t1Ctx, `CREATE MATERIALIZED VIEW mv_sp_direct AS SELECT tenant_id, v FROM scoped`); !errors.Is(err, collections.ErrRLSDenied) {
		t.Fatalf("mv_sp_direct (non-bypass): err = %v, want ErrRLSDenied", err)
	}
	if _, err := conn.ExecContext(bypassCtx, `CREATE MATERIALIZED VIEW mv_sp_direct AS SELECT tenant_id, v FROM scoped`); err != nil {
		t.Fatalf("mv_sp_direct (bypass): %v", err)
	}
	if got := matViewRLSQueryCount(t, db, t1Ctx, `SELECT COUNT(*) FROM rls_s.mv_sp_direct`); got != 1 {
		t.Fatalf("rls_s.mv_sp_direct t1 count = %d, want 1", got)
	}

	// Switch search_path back to public; MV over rls_s.v_scoped must still detect rls_s.scoped via view's saved search_path.
	if _, err := conn.ExecContext(bypassCtx, `SET search_path TO public`); err != nil {
		t.Fatalf("SET search_path TO public: %v", err)
	}
	if _, err := conn.ExecContext(t1Ctx, `CREATE MATERIALIZED VIEW mv_sp_view AS SELECT tenant_id, v FROM rls_s.v_scoped`); !errors.Is(err, collections.ErrRLSDenied) {
		t.Fatalf("mv_sp_view (non-bypass): err = %v, want ErrRLSDenied", err)
	}
	if _, err := conn.ExecContext(bypassCtx, `CREATE MATERIALIZED VIEW mv_sp_view AS SELECT tenant_id, v FROM rls_s.v_scoped`); err != nil {
		t.Fatalf("mv_sp_view (bypass): %v", err)
	}
	if got := matViewRLSQueryCount(t, db, t1Ctx, `SELECT COUNT(*) FROM mv_sp_view`); got != 0 {
		t.Fatalf("mv_sp_view t1 count = %d, want 0 (fail-closed)", got)
	}
}

func TestMatViewRLS_SourceReadFilterFailsClosed(t *testing.T) {
	mgr, db, cleanup := matViewRLSOpenDB(t, t.TempDir())
	defer cleanup()

	bypassCtx := collections.WithPrincipal(context.Background(), collections.Principal{AllowBypass: true})
	t1Ctx := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "t1"})

	matViewRLSMustExec(t, db, bypassCtx, `CREATE TABLE rls_rf (id INT PRIMARY KEY, tenant_id TEXT, dept TEXT, amt INT)`)
	matViewRLSMustExec(t, db, bypassCtx, `INSERT INTO rls_rf (id, tenant_id, dept, amt) VALUES (1, 't1', 'eng', 10), (2, 't1', 'hr', 20)`)
	mgr.SetCollectionRLSPolicy("rls_rf", collections.RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadFilter: func(_ collections.Principal) ([]collections.RLSPredicate, bool) {
			return []collections.RLSPredicate{
				{Field: "dept", Op: collections.RLSPredicateEq, StrVal: "eng"},
			}, true
		},
	})

	// Even a direct tenant_id projection over a ReadFilter-scoped source must
	// inherit a fail-closed policy (never silently drop the extra ReadFilter conjunct).
	matViewRLSMustExec(t, db, bypassCtx, `CREATE MATERIALIZED VIEW mv_rf AS SELECT tenant_id, amt FROM rls_rf`)
	if got := matViewRLSQueryCount(t, db, t1Ctx, `SELECT COUNT(*) FROM mv_rf`); got != 0 {
		t.Fatalf("mv_rf t1 count = %d, want 0 (fail-closed when source has ReadFilter)", got)
	}
	if got := matViewRLSQueryCount(t, db, bypassCtx, `SELECT COUNT(*) FROM mv_rf`); got != 2 {
		t.Fatalf("mv_rf bypass count = %d, want 2", got)
	}
}
