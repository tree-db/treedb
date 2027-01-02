package sql

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
)

func cb1b4OpenTestDB(t *testing.T) (*collections.CollectionManager, *stdsql.DB, func()) {
	t.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	db := OpenDB(mgr)
	return mgr, db, func() {
		_ = db.Close()
		_ = mgr.Close()
		_ = cleanupDB()
	}
}

func cb1b4ExecMust(t *testing.T, db *stdsql.DB, q string) {
	t.Helper()
	if _, err := db.Exec(q); err != nil {
		t.Fatalf("exec %q: %v", q, err)
	}
}

func cb1b4QueryRows(t *testing.T, db *stdsql.DB, q string) [][]any {
	t.Helper()
	rows, err := db.Query(q)
	if err != nil {
		t.Fatalf("query failed: %s\nerr: %v", q, err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatalf("Columns: %v", err)
	}
	var out [][]any
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		out = append(out, vals)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	return out
}

func cb1b4QueryRowsWithOpts(t *testing.T, mgr *collections.CollectionManager, q string, opts query.QueryOptions) [][]any {
	t.Helper()
	parsed, err := Parse(q)
	if err != nil {
		t.Fatalf("Parse(%q): %v", q, err)
	}
	sel, ok := parsed.(*SelectStmt)
	if !ok {
		t.Fatalf("expected *SelectStmt, got %T", parsed)
	}
	resolved, err := resolveSelectWithSearchPath(context.Background(), mgr, nil, sel)
	if err != nil {
		t.Fatalf("resolveSelect: %v", err)
	}
	ec := &extendedExecCtx{
		ctx:    context.Background(),
		mgr:    mgr,
		opts:   opts,
		budget: newMemBudget(opts),
		ctes:   make(map[string]*memTable),
	}
	tbl, err := ec.evalSelect(resolved, nil)
	if err != nil {
		t.Fatalf("evalSelect(%q): %v", q, err)
	}
	var out [][]any
	for _, r := range tbl.rows {
		row := make([]any, len(r))
		for i, v := range r {
			switch v.Kind {
			case query.KindNull, query.KindMissing:
				row[i] = nil
			case query.KindInt64:
				row[i] = v.I64
			case query.KindUint64:
				row[i] = v.U64
			case query.KindFloat64:
				row[i] = v.F64
			case query.KindBool:
				row[i] = v.Bool
			case query.KindString:
				row[i] = v.AsString()
			default:
				row[i] = v.AsString()
			}
		}
		out = append(out, row)
	}
	return out
}

func cb1b4ParseSelect(t *testing.T, q string) *SelectStmt {
	t.Helper()
	parsed, err := Parse(q)
	if err != nil {
		t.Fatalf("Parse(%q): %v", q, err)
	}
	sel, ok := parsed.(*SelectStmt)
	if !ok {
		t.Fatalf("expected *SelectStmt, got %T", parsed)
	}
	return sel
}

func cb1b4TrackRawLoads(t *testing.T) *atomic.Int64 {
	t.Helper()
	var count atomic.Int64
	fn := func(string) {
		count.Add(1)
	}
	prev := testOnLoadCollectionToMemTable.Swap(&fn)
	t.Cleanup(func() {
		testOnLoadCollectionToMemTable.Store(prev)
	})
	return &count
}

func TestWindowOverNativeGroupBy_Q009_Q028_Q078_ZeroRawLoad(t *testing.T) {
	_, db, cleanup := cb1b4OpenTestDB(t)
	defer cleanup()

	cb1b4ExecMust(t, db, `CREATE TABLE cb1b4_hits (
		NetMajor INT NOT NULL,
		width_band INT NOT NULL,
		EventDate INT NOT NULL,
		views INT NOT NULL
	) ENGINE = column`)

	seed := []string{
		`INSERT INTO cb1b4_hits (_id, NetMajor, width_band, EventDate, views) VALUES ('1', 10, 1, 20260101, 5)`,
		`INSERT INTO cb1b4_hits (_id, NetMajor, width_band, EventDate, views) VALUES ('2', 10, 1, 20260102, 7)`,
		`INSERT INTO cb1b4_hits (_id, NetMajor, width_band, EventDate, views) VALUES ('3', 10, 2, 20260102, 3)`,
		`INSERT INTO cb1b4_hits (_id, NetMajor, width_band, EventDate, views) VALUES ('4', 10, 2, 20260103, 9)`,
		`INSERT INTO cb1b4_hits (_id, NetMajor, width_band, EventDate, views) VALUES ('5', 10, 3, 20260103, 1)`,
		`INSERT INTO cb1b4_hits (_id, NetMajor, width_band, EventDate, views) VALUES ('6', 20, 1, 20260101, 4)`,
		`INSERT INTO cb1b4_hits (_id, NetMajor, width_band, EventDate, views) VALUES ('7', 20, 2, 20260101, 6)`,
		`INSERT INTO cb1b4_hits (_id, NetMajor, width_band, EventDate, views) VALUES ('8', 20, 3, 20260102, 8)`,
		`INSERT INTO cb1b4_hits (_id, NetMajor, width_band, EventDate, views) VALUES ('9', 20, 3, 20260102, 2)`,
		`INSERT INTO cb1b4_hits (_id, NetMajor, width_band, EventDate, views) VALUES ('10', 30, 1, 20251231, 99)`, // filtered out
	}
	for _, q := range seed {
		cb1b4ExecMust(t, db, q)
	}

	rawLoads := cb1b4TrackRawLoads(t)

	// 1. q078 shape: standalone GROUP BY + ROW_NUMBER() OVER (PARTITION BY ... ORDER BY COUNT(*) DESC, width_band)
	rawLoads.Store(0)
	q078 := `SELECT NetMajor, width_band, COUNT(*) AS pv,
		ROW_NUMBER() OVER (PARTITION BY NetMajor ORDER BY COUNT(*) DESC, width_band ASC) AS rn
	FROM cb1b4_hits
	WHERE EventDate >= 20260101
	GROUP BY NetMajor, width_band
	ORDER BY NetMajor ASC, rn ASC`
	got078 := cb1b4QueryRows(t, db, q078)
	if n := rawLoads.Load(); n != 0 {
		t.Fatalf("q078: expected 0 raw loadCollectionToMemTable calls, got %d", n)
	}
	want078 := [][]any{
		{int64(10), int64(1), int64(2), int64(1)},
		{int64(10), int64(2), int64(2), int64(2)},
		{int64(10), int64(3), int64(1), int64(3)},
		{int64(20), int64(3), int64(2), int64(1)},
		{int64(20), int64(1), int64(1), int64(2)},
		{int64(20), int64(2), int64(1), int64(3)},
	}
	if !reflect.DeepEqual(got078, want078) {
		t.Fatalf("q078 mismatch:\ngot:  %v\nwant: %v", got078, want078)
	}

	// 2. q028 shape: derived GROUP BY + RANK() <= 1 retaining ties across NetMajor=10
	rawLoads.Store(0)
	q028 := `SELECT NetMajor, width_band, pv, rk FROM (
		SELECT NetMajor, width_band, COUNT(*) AS pv,
			RANK() OVER (PARTITION BY NetMajor ORDER BY COUNT(*) DESC) AS rk
		FROM cb1b4_hits
		WHERE EventDate >= 20260101
		GROUP BY NetMajor, width_band
	) r
	WHERE r.rk <= 1
	ORDER BY NetMajor ASC, width_band ASC`
	got028 := cb1b4QueryRows(t, db, q028)
	if n := rawLoads.Load(); n != 0 {
		t.Fatalf("q028: expected 0 raw loadCollectionToMemTable calls, got %d", n)
	}
	want028 := [][]any{
		{int64(10), int64(1), int64(2), int64(1)},
		{int64(10), int64(2), int64(2), int64(1)},
		{int64(20), int64(3), int64(2), int64(1)},
	}
	if !reflect.DeepEqual(got028, want028) {
		t.Fatalf("q028 mismatch:\ngot:  %v\nwant: %v", got028, want028)
	}

	// 3. q009 shape: GROUP BY + HAVING + SUM + cumulative SUM OVER + ORDER BY + LIMIT
	rawLoads.Store(0)
	q009 := `SELECT NetMajor, width_band, SUM(views) AS sv,
		SUM(SUM(views)) OVER (PARTITION BY NetMajor ORDER BY SUM(views) DESC, width_band ASC) AS cum_sv
	FROM cb1b4_hits
	WHERE EventDate >= 20260101
	GROUP BY NetMajor, width_band
	HAVING SUM(views) >= 4
	ORDER BY NetMajor ASC, width_band ASC
	LIMIT 10`
	got009 := cb1b4QueryRows(t, db, q009)
	if n := rawLoads.Load(); n != 0 {
		t.Fatalf("q009: expected 0 raw loadCollectionToMemTable calls, got %d", n)
	}
	want009 := [][]any{
		{int64(10), int64(1), int64(12), int64(12)},
		{int64(10), int64(2), int64(12), int64(24)},
		{int64(20), int64(1), int64(4), int64(20)},
		{int64(20), int64(2), int64(6), int64(16)},
		{int64(20), int64(3), int64(10), int64(10)},
	}
	if !reflect.DeepEqual(got009, want009) {
		t.Fatalf("q009 mismatch:\ngot:  %v\nwant: %v", got009, want009)
	}
}

func TestWindowTopK_RankTies_NonTrailingCTEJoinPushdown_AndQuerySpill_Q007_Q014_Q041(t *testing.T) {
	mgr, db, cleanup := cb1b4OpenTestDB(t)
	defer cleanup()

	cb1b4ExecMust(t, db, `CREATE TABLE cb1b4_q007 (
		UserID INT NOT NULL,
		EventTime INT NOT NULL,
		WatchID INT NOT NULL,
		TraficSourceID INT NOT NULL,
		EventDate INT NOT NULL
	) ENGINE = column`)
	cb1b4ExecMust(t, db, `CREATE TABLE cb1b4_s (
		net24 INT NOT NULL,
		label TEXT NOT NULL
	)`)

	// Seed enough distinct UserIDs in batches (autocommit; typed storage does
	// not support legacy multi-document transactions) to force
	// internal/queryspill.Store spilling under a tight MaxMemoryBytes budget.
	const numUsers = 600
	const batchUsers = 100
	for start := 0; start < numUsers; start += batchUsers {
		end := start + batchUsers
		if end > numUsers {
			end = numUsers
		}
		q := `INSERT INTO cb1b4_q007 (_id, UserID, EventTime, WatchID, TraficSourceID, EventDate) VALUES `
		first := true
		for u := start; u < end; u++ {
			for k := 0; k < 2; k++ {
				if !first {
					q += ", "
				}
				first = false
				et := 100 - k*50 // k=1 has smaller EventTime=50 (winner!)
				q += fmt.Sprintf("('r_%d_%d', %d, %d, %d, %d, 20260101)", u, k, u, et, u*10+k, u*100+k)
			}
		}
		cb1b4ExecMust(t, db, q)
	}
	cb1b4ExecMust(t, db, `INSERT INTO cb1b4_s VALUES (1, 'one'), (2, 'two')`)

	// 1. Verify q007 non-trailing CTE (cteIdx == 0) + INNER JOIN matcher.
	q007 := `WITH
		firsts AS (
			SELECT UserID, TraficSourceID,
				ROW_NUMBER() OVER (PARTITION BY UserID ORDER BY EventTime ASC, WatchID ASC) AS rn
			FROM cb1b4_q007
			WHERE EventDate >= 20260101
		),
		utot AS (
			SELECT UserID, COUNT(*) AS cnt
			FROM cb1b4_q007
			WHERE EventDate >= 20260101
			GROUP BY UserID
		)
	SELECT f.UserID, f.TraficSourceID, u.cnt
	FROM firsts f
	JOIN utot u ON f.UserID = u.UserID
	WHERE f.rn = 1
	ORDER BY f.UserID ASC`
	sel007 := cb1b4ParseSelect(t, q007)
	hint007, ok007 := matchSingleRowNumberCTE(sel007, 0, nil)
	if !ok007 || hint007.maxRN != 1 || hint007.kind != windowTopKRowNumber {
		t.Fatalf("expected q007 cteIdx=0 match with maxRN=1 ROW_NUMBER, got ok=%v hint=%+v", ok007, hint007)
	}

	// Execute q007 with tight MaxMemoryBytes to exercise internal/queryspill.Store
	// partition spill AND verify zero raw loadCollectionToMemTable on cb1b4_q007.
	var spilledBytes, spilledChunks atomic.Int64
	spillFn := func(b, c int64) {
		spilledBytes.Add(b)
		spilledChunks.Add(c)
	}
	prevSpillHook := testCB1B4TopKSpillHook.Swap(&spillFn)
	t.Cleanup(func() { testCB1B4TopKSpillHook.Store(prevSpillHook) })

	rawLoads := cb1b4TrackRawLoads(t)
	q007Rows := cb1b4QueryRowsWithOpts(t, mgr, q007, query.QueryOptions{MaxMemoryBytes: 2 << 20})
	if len(q007Rows) != numUsers {
		t.Fatalf("q007 row count got %d, want %d", len(q007Rows), numUsers)
	}
	if n := rawLoads.Load(); n != 0 {
		t.Fatalf("q007: expected 0 raw loadCollectionToMemTable calls, got %d", n)
	}
	for u := 0; u < numUsers; u++ {
		wantSrc := int64(u*100 + 1) // winner is k=1 (EventTime=50)
		if q007Rows[u][0] != int64(u) || q007Rows[u][1] != wantSrc || q007Rows[u][2] != int64(2) {
			t.Fatalf("q007 row %d mismatch: got %v, want [%d %d 2]", u, q007Rows[u], u, wantSrc)
		}
	}

	// Execute the same Top-K columnar scan under tight MaxMemoryBytes (384 KiB;
	// spillTrigger=192 KiB < ~324 KiB reducer bytes) to prove
	// internal/queryspill.Store partition spilling + zero raw loads + exact parity.
	rawLoads.Store(0)
	spilledBytes.Store(0)
	spilledChunks.Store(0)
	q007Spill := `SELECT UserID, TraficSourceID FROM (
		SELECT UserID, TraficSourceID,
			ROW_NUMBER() OVER (PARTITION BY UserID ORDER BY EventTime ASC, WatchID ASC) AS rn
		FROM cb1b4_q007
		WHERE EventDate >= 20260101
	) r WHERE r.rn = 1`
	spillRows := cb1b4QueryRowsWithOpts(t, mgr, q007Spill, query.QueryOptions{MaxMemoryBytes: 384 << 10})
	if len(spillRows) != numUsers {
		t.Fatalf("q007 spill row count got %d, want %d", len(spillRows), numUsers)
	}
	if n := rawLoads.Load(); n != 0 {
		t.Fatalf("q007 spill: expected 0 raw loadCollectionToMemTable calls, got %d", n)
	}
	if spilledBytes.Load() <= 0 || spilledChunks.Load() <= 0 {
		t.Fatalf("q007 spill: expected internal/queryspill.Store spill activity, got bytes=%d chunks=%d", spilledBytes.Load(), spilledChunks.Load())
	}
	spillMap := make(map[int64]int64, len(spillRows))
	for _, r := range spillRows {
		spillMap[r[0].(int64)] = r[1].(int64)
	}
	for u := 0; u < numUsers; u++ {
		wantSrc := int64(u*100 + 1)
		if gotSrc, ok := spillMap[int64(u)]; !ok || gotSrc != wantSrc {
			t.Fatalf("q007 spill user %d mismatch: got %v (ok=%v), want %d", u, gotSrc, ok, wantSrc)
		}
	}

	// 2. Verify q014 INNER JOIN ... ON pk.rn = 1 matcher and negative fail-closed guards.
	q014 := `WITH peaks AS (
		SELECT UserID AS net24, TraficSourceID,
			ROW_NUMBER() OVER (PARTITION BY UserID ORDER BY EventTime DESC, WatchID ASC) AS rn
		FROM cb1b4_q007
	)
	SELECT s.net24, pk.TraficSourceID
	FROM cb1b4_s s
	JOIN peaks pk ON pk.net24 = s.net24 AND pk.rn = 1
	ORDER BY s.net24 ASC`
	if h, ok := matchSingleRowNumberCTE(cb1b4ParseSelect(t, q014), 0, nil); !ok || h.maxRN != 1 {
		t.Fatalf("expected q014 INNER JOIN ON pk.rn = 1 match, got ok=%v h=%+v", ok, h)
	}
	got014 := cb1b4QueryRows(t, db, q014)
	want014 := [][]any{
		{int64(1), int64(100)}, // k=0 has EventTime=100
		{int64(2), int64(200)},
	}
	if !reflect.DeepEqual(got014, want014) {
		t.Fatalf("q014 mismatch: got %v, want %v", got014, want014)
	}

	// 3. Fail-closed guards: LEFT JOIN ON, LEFT JOIN right-side WHERE, unqualified
	//    JOIN rank, sibling CTE reference, SELECT *, UNNEST, fallible ON, rn <= 0.
	negCTEs := []struct {
		name string
		sql  string
	}{
		{
			name: "left_join_on_right_rn",
			sql: `WITH peaks AS (SELECT UserID AS net24, ROW_NUMBER() OVER (PARTITION BY UserID ORDER BY EventTime) AS rn FROM cb1b4_q007)
				SELECT s.net24 FROM cb1b4_s s LEFT JOIN peaks pk ON pk.net24 = s.net24 AND pk.rn = 1`,
		},
		{
			name: "left_join_where_right_rn",
			sql: `WITH peaks AS (SELECT UserID AS net24, ROW_NUMBER() OVER (PARTITION BY UserID ORDER BY EventTime) AS rn FROM cb1b4_q007)
				SELECT s.net24 FROM cb1b4_s s LEFT JOIN peaks pk ON pk.net24 = s.net24 WHERE pk.rn = 1`,
		},
		{
			name: "left_join_on_left_rn",
			sql: `WITH firsts AS (SELECT UserID AS net24, ROW_NUMBER() OVER (PARTITION BY UserID ORDER BY EventTime) AS rn FROM cb1b4_q007)
				SELECT f.net24 FROM firsts f LEFT JOIN cb1b4_s s ON f.net24 = s.net24 AND f.rn = 1`,
		},
		{
			name: "join_unqualified_rn",
			sql: `WITH peaks AS (SELECT UserID AS net24, ROW_NUMBER() OVER (PARTITION BY UserID ORDER BY EventTime) AS rn FROM cb1b4_q007)
				SELECT s.net24 FROM cb1b4_s s JOIN peaks pk ON pk.net24 = s.net24 AND rn = 1`,
		},
		{
			name: "sibling_cte_ref",
			sql: `WITH firsts AS (SELECT UserID AS net24, ROW_NUMBER() OVER (PARTITION BY UserID ORDER BY EventTime) AS rn FROM cb1b4_q007),
				second AS (SELECT net24 FROM firsts)
				SELECT f.net24 FROM firsts f JOIN second s ON f.net24 = s.net24 WHERE f.rn = 1`,
		},
		{
			name: "fallible_on_before_where_rn",
			sql: `WITH peaks AS (SELECT UserID AS net24, ROW_NUMBER() OVER (PARTITION BY UserID ORDER BY EventTime) AS rn FROM cb1b4_q007)
				SELECT s.net24 FROM cb1b4_s s JOIN peaks pk ON mod(1, s.net24) = 0 AND pk.net24 = s.net24 WHERE pk.rn = 1`,
		},
		{
			name: "zero_bound",
			sql: `WITH peaks AS (SELECT UserID AS net24, ROW_NUMBER() OVER (PARTITION BY UserID ORDER BY EventTime) AS rn FROM cb1b4_q007)
				SELECT s.net24 FROM cb1b4_s s JOIN peaks pk ON pk.net24 = s.net24 AND pk.rn <= 0`,
		},
	}
	for _, tc := range negCTEs {
		t.Run(tc.name, func(t *testing.T) {
			if h, ok := matchSingleRowNumberCTE(cb1b4ParseSelect(t, tc.sql), 0, nil); ok {
				t.Fatalf("expected fail-closed non-match for %s, got %+v", tc.name, h)
			}
		})
	}

	// 4. q041 shape: RANK() <= K and DENSE_RANK() <= K tie retention parity vs evalWindows.
	tbl := newMemTable([]string{"p", "score", "id"})
	seedScores := []struct {
		p     string
		score int64
		id    int64
	}{
		{"a", 100, 1}, {"a", 100, 2}, {"a", 90, 3}, {"a", 80, 4}, {"a", 80, 5}, {"a", 70, 6},
		{"b", 50, 7}, {"b", 40, 8}, {"b", 40, 9}, {"b", 40, 10}, {"b", 30, 11},
	}
	for _, s := range seedScores {
		tbl.rows = append(tbl.rows, []query.Value{
			query.StringValue(s.p),
			query.Int64Value(s.score),
			query.Int64Value(s.id),
		})
	}

	for _, tc := range []struct {
		name string
		fn   string
		kind windowTopKKind
		maxK int
	}{
		{"rank_k2", "RANK", windowTopKRank, 2},
		{"rank_k3", "RANK", windowTopKRank, 3},
		{"dense_rank_k2", "DENSE_RANK", windowTopKDenseRank, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			we := &WindowExpr{
				Func: &FuncExpr{Name: tc.fn},
				Over: &WindowSpec{
					PartitionBy: []Expr{&IdentExpr{Parts: []string{"p"}}},
					OrderBy:     []OrderByItem{{Expr: &IdentExpr{Parts: []string{"score"}}, Desc: true}},
				},
			}
			refTbl := newMemTable(append([]string(nil), tbl.columns...))
			refTbl.rows = append([][]query.Value(nil), tbl.rows...)
			plan := newWindowEvalPlan(refTbl.colIndex)
			plan.exprs = []*WindowExpr{we}
			plan.names = []string{"__win_0"}
			if err := evalWindows(refTbl, plan, nil, &memBudget{limit: 64 << 20}); err != nil {
				t.Fatalf("ref evalWindows: %v", err)
			}
			want := make(map[int64]int64)
			for _, r := range refTbl.rows {
				if r[3].I64 <= int64(tc.maxK) {
					want[r[2].I64] = r[3].I64
				}
			}

			gotTbl := newMemTable(append([]string(nil), tbl.columns...))
			gotTbl.rows = append([][]query.Value(nil), tbl.rows...)
			if err := evalWindowTopK(context.Background(), gotTbl, we, tc.kind, "__win_0", tc.maxK, nil, &memBudget{limit: 64 << 20}); err != nil {
				t.Fatalf("evalWindowTopK: %v", err)
			}
			got := make(map[int64]int64)
			for _, r := range gotTbl.rows {
				got[r[2].I64] = r[3].I64
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("%s mismatch:\ngot:  %v\nwant: %v", tc.name, got, want)
			}
		})
	}
}

func TestEvalWindows_CompactOrderAndQuerySpill_Q011CumulativeSum(t *testing.T) {
	// 1. q011 shape: cumulative SUM(views) OVER (ORDER BY views DESC, URL) + SUM(views) OVER ()
	tbl := newMemTable([]string{"URL", "views"})
	rows := []struct {
		url   string
		views int64
	}{
		{"b", 20},
		{"a", 20},
		{"c", 50},
		{"d", 10},
	}
	for _, r := range rows {
		tbl.rows = append(tbl.rows, []query.Value{query.StringValue(r.url), query.Int64Value(r.views)})
	}
	cumWE := &WindowExpr{
		Func: &FuncExpr{Name: "SUM", Args: []Expr{&IdentExpr{Parts: []string{"views"}}}},
		Over: &WindowSpec{
			OrderBy: []OrderByItem{
				{Expr: &IdentExpr{Parts: []string{"views"}}, Desc: true},
				{Expr: &IdentExpr{Parts: []string{"URL"}}, Desc: false},
			},
		},
	}
	totWE := &WindowExpr{
		Func: &FuncExpr{Name: "SUM", Args: []Expr{&IdentExpr{Parts: []string{"views"}}}},
		Over: &WindowSpec{},
	}
	plan := newWindowEvalPlan(tbl.colIndex)
	plan.exprs = []*WindowExpr{cumWE, totWE}
	plan.names = []string{"__win_0", "__win_1"}
	if err := evalWindows(tbl, plan, nil, &memBudget{limit: 64 << 20}); err != nil {
		t.Fatalf("evalWindows q011: %v", err)
	}
	// Expected cumulative sums by URL (c=50->50, a=20->70, b=20->90, d=10->100), total=100.
	want := map[string][2]int64{
		"c": {50, 100},
		"a": {70, 100},
		"b": {90, 100},
		"d": {100, 100},
	}
	for _, r := range tbl.rows {
		u := r[0].AsString()
		got := [2]int64{r[2].I64, r[3].I64}
		if got != want[u] {
			t.Fatalf("q011 url=%s got %v, want %v", u, got, want[u])
		}
	}

	// 2. Partitioned window spill fallback via internal/queryspill.Store.
	const nRows = 400
	partTbl := newMemTable([]string{"part_key", "val"})
	for i := 0; i < nRows; i++ {
		// Distinct long partition keys push partition-map bytes over remaining budget
		// while the output results array itself (400 * sizeof(query.Value) = 32 KiB) still fits.
		pk := fmt.Sprintf("partition_%03d_%064d", i%200, i%200)
		partTbl.rows = append(partTbl.rows, []query.Value{
			query.StringValue(pk),
			query.Int64Value(int64(i + 1)),
		})
	}
	partWE := &WindowExpr{
		Func: &FuncExpr{Name: "SUM", Args: []Expr{&IdentExpr{Parts: []string{"val"}}}},
		Over: &WindowSpec{
			PartitionBy: []Expr{&IdentExpr{Parts: []string{"part_key"}}},
		},
	}
	refTbl := newMemTable(append([]string(nil), partTbl.columns...))
	refTbl.rows = append([][]query.Value(nil), partTbl.rows...)
	refOut, err := evalSingleWindow(refTbl, partWE, nil, &memBudget{limit: 64 << 20})
	if err != nil {
		t.Fatalf("ref evalSingleWindow: %v", err)
	}

	var spilledBytes, spilledChunks atomic.Int64
	winSpillFn := func(b, c int64) {
		spilledBytes.Add(b)
		spilledChunks.Add(c)
	}
	prevWinHook := testCB1B4WindowSpillHook.Swap(&winSpillFn)
	t.Cleanup(func() { testCB1B4WindowSpillHook.Store(prevWinHook) })

	// Budget comfortably holds results[] (400 * 80 = 32 KiB) while forcing
	// partition keys (200 * ~180 bytes = ~36 KiB) to spill through internal/queryspill.Store.
	spillBudget := &memBudget{limit: 40 << 10}
	gotOut, err := evalSingleWindow(partTbl, partWE, nil, spillBudget)
	if err != nil {
		t.Fatalf("spilled evalSingleWindow: %v", err)
	}
	if spilledBytes.Load() <= 0 || spilledChunks.Load() <= 0 {
		t.Fatalf("expected window partition spill activity, got bytes=%d chunks=%d", spilledBytes.Load(), spilledChunks.Load())
	}
	for i := range refOut {
		if gotOut[i].I64 != refOut[i].I64 {
			t.Fatalf("spilled row %d mismatch: got %d, want %d", i, gotOut[i].I64, refOut[i].I64)
		}
	}
}

func TestStreamingOuterGroupByHook_CalledBeforeCTEMaterialization(t *testing.T) {
	_, db, cleanup := cb1b4OpenTestDB(t)
	defer cleanup()

	var called atomic.Bool
	prev := tryEvalStreamingOuterGroupByHook
	tryEvalStreamingOuterGroupByHook = func(
		ec *extendedExecCtx,
		stmt *SelectStmt,
		outer *outerScope,
		zeroRowMode bool,
		rnHint *rowNumberTopKHint,
	) (*memTable, bool, error) {
		if outer != nil || zeroRowMode {
			return nil, false, nil
		}
		called.Store(true)
		tbl := newMemTable([]string{"ok"})
		tbl.rows = [][]query.Value{{query.Int64Value(42)}}
		return tbl, true, nil
	}
	t.Cleanup(func() { tryEvalStreamingOuterGroupByHook = prev })

	// Note: CTE references a nonexistent table; hook must fire BEFORE CTE materialization.
	got := cb1b4QueryRows(t, db, `WITH c AS (SELECT * FROM nonexistent_cb1b4_table) SELECT ok FROM c`)
	if !called.Load() {
		t.Fatalf("expected tryEvalStreamingOuterGroupByHook to be called before CTE materialization")
	}
	if !reflect.DeepEqual(got, [][]any{{int64(42)}}) {
		t.Fatalf("hook result mismatch: got %v, want [[42]]", got)
	}
}

func TestWindowAggPushdown_ReviewFixes_P1_P2(t *testing.T) {
	mgr, db, cleanup := cb1b4OpenTestDB(t)
	defer cleanup()

	cb1b4ExecMust(t, db, `CREATE TABLE cb1b4_p1 (
		a INT NOT NULL,
		b INT NOT NULL
	) ENGINE = column`)
	cb1b4ExecMust(t, db, `CREATE TABLE cb1b4_empty (
		a INT NOT NULL,
		b INT NOT NULL
	) ENGINE = column`)
	cb1b4ExecMust(t, db, `INSERT INTO cb1b4_p1 (_id, a, b) VALUES ('1', 1, 100), ('2', 1, 100), ('3', 2, 200)`)

	// P1-1: Extended-only aggregates (JSONB_AGG, JSON_AGG) must fail closed in
	// tryEvalWindowOverNativeGroupBy and return exact parity via extended executor.
	for _, fn := range []string{"JSONB_AGG", "JSON_AGG"} {
		t.Run("p1_1_"+fn, func(t *testing.T) {
			q := fmt.Sprintf(`SELECT a, %s(a), ROW_NUMBER() OVER (ORDER BY a ASC) FROM cb1b4_p1 GROUP BY a ORDER BY a ASC`, fn)
			got := cb1b4QueryRows(t, db, q)
			if len(got) != 2 {
				t.Fatalf("%s row count got %d, want 2 (%v)", fn, len(got), got)
			}
			if got[0][0] != int64(1) || got[0][2] != int64(1) || got[1][0] != int64(2) || got[1][2] != int64(2) {
				t.Fatalf("%s unexpected rows: %v", fn, got)
			}
			if got[0][1] != "[1,1]" || got[1][1] != "[2]" {
				t.Fatalf("%s agg mismatch: got (%v, %v), want ([1,1], [2])", fn, got[0][1], got[1][1])
			}
		})
	}

	// P1-2: SELECT a AS b, t.b, ROW_NUMBER() OVER () FROM t GROUP BY 1 must NOT
	// rewrite qualified t.b to column a!
	t.Run("p1_2_qualified_col_not_shadowed_by_alias", func(t *testing.T) {
		q := `SELECT a AS b, t.b, ROW_NUMBER() OVER (ORDER BY a ASC) FROM cb1b4_p1 t GROUP BY 1, t.b ORDER BY a ASC`
		got := cb1b4QueryRows(t, db, q)
		want := [][]any{
			{int64(1), int64(100), int64(1)},
			{int64(2), int64(200), int64(2)},
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("qualified t.b mismatch: got %v, want %v", got, want)
		}

		// Bare GROUP BY 1 with ungrouped t.b must fail closed (never silently return a).
		qUngrouped := `SELECT a AS b, t.b, ROW_NUMBER() OVER () FROM cb1b4_p1 t GROUP BY 1`
		rows, err := db.Query(qUngrouped)
		if err == nil {
			var gotRows [][3]stdsql.NullInt64
			for rows.Next() {
				var c0, c1, c2 stdsql.NullInt64
				if sErr := rows.Scan(&c0, &c1, &c2); sErr != nil {
					t.Fatalf("scan: %v", sErr)
				}
				gotRows = append(gotRows, [3]stdsql.NullInt64{c0, c1, c2})
			}
			_ = rows.Close()
			for _, r := range gotRows {
				if r[1].Valid && r[0].Valid && r[0].Int64 == r[1].Int64 {
					t.Fatalf("BUG: qualified t.b was rewritten to alias b (=a): got %v", gotRows)
				}
			}
		}
	})

	// P1-3: RANK() / DENSE_RANK() eviction bytesUsed must track charge-release with zero drift.
	t.Run("p1_3_rank_eviction_bytes_accounting", func(t *testing.T) {
		for _, kind := range []windowTopKKind{windowTopKRank, windowTopKDenseRank} {
			orderBy := []OrderByItem{{Expr: &IdentExpr{Parts: []string{"score"}}, Desc: true}}
			red := newCB1B4TopKReducer(kind, 2, orderBy, true, true)
			var tracked int64
			charge := func(d int64) error {
				tracked += d
				return nil
			}
			release := func(d int64) {
				tracked -= d
			}
			// Feed worst scores first so every better score forces multiple peer-group evictions.
			for i := 0; i < 60; i++ {
				partKey := []query.Value{query.StringValue("p0")}
				ordKey := []query.Value{query.Int64Value(int64(i / 3))} // 3 ties per rank
				pay := []query.Value{query.StringValue(fmt.Sprintf("payload_%02d_%024d", i, i))}
				if err := red.add(partKey, ordKey, uint64(i), pay, charge, release); err != nil {
					t.Fatalf("kind=%d add(%d): %v", kind, i, err)
				}
				if red.bytesUsed < 0 || tracked < 0 || red.bytesUsed != tracked {
					t.Fatalf("kind=%d drift at i=%d: bytesUsed=%d tracked=%d", kind, i, red.bytesUsed, tracked)
				}
			}
		}

		// Also verify RANK() Top-K spill under tight MaxMemoryBytes.
		var spilledBytes atomic.Int64
		prevHook := testCB1B4TopKSpillHook.Swap(func() *func(int64, int64) {
			f := func(b, _ int64) { spilledBytes.Add(b) }
			return &f
		}())
		t.Cleanup(func() { testCB1B4TopKSpillHook.Store(prevHook) })

		cb1b4ExecMust(t, db, `CREATE TABLE cb1b4_rk_spill (p INT NOT NULL, s INT NOT NULL, v INT NOT NULL) ENGINE = column`)
		qIns := `INSERT INTO cb1b4_rk_spill (_id, p, s, v) VALUES `
		for i := 0; i < 400; i++ {
			if i > 0 {
				qIns += ", "
			}
			qIns += fmt.Sprintf("('k_%d', %d, %d, %d)", i, i%200, (i/200)*10, i)
		}
		cb1b4ExecMust(t, db, qIns)
		qRk := `SELECT p, v FROM (
			SELECT p, v, RANK() OVER (PARTITION BY p ORDER BY s DESC) AS rk
			FROM cb1b4_rk_spill
		) r WHERE r.rk <= 1`
		got := cb1b4QueryRowsWithOpts(t, mgr, qRk, query.QueryOptions{MaxMemoryBytes: 160 << 10})
		if len(got) != 200 {
			t.Fatalf("RANK spill row count got %d, want 200", len(got))
		}
		if spilledBytes.Load() <= 0 {
			t.Fatalf("expected RANK Top-K spill activity under 160 KiB budget")
		}
	})

	// Empty-table global aggregate + window returns 1 row: (0, 1).
	t.Run("empty_table_global_agg_window", func(t *testing.T) {
		rawLoads := cb1b4TrackRawLoads(t)
		got := cb1b4QueryRows(t, db, `SELECT COUNT(*), ROW_NUMBER() OVER () FROM cb1b4_empty`)
		if rawLoads.Load() != 0 {
			t.Fatalf("expected 0 raw loads for empty-table global agg + window, got %d", rawLoads.Load())
		}
		want := [][]any{{int64(0), int64(1)}}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("empty-table global agg + window got %v, want %v", got, want)
		}
	})

	// P2: Mixed-case ORDER BY alias preservation.
	t.Run("mixed_case_order_by_alias", func(t *testing.T) {
		got := cb1b4QueryRows(t, db, `SELECT a AS TotalA, COUNT(*) AS CntVal, ROW_NUMBER() OVER (ORDER BY COUNT(*) DESC, a ASC) AS rn FROM cb1b4_p1 GROUP BY a ORDER BY cntval DESC, totala ASC`)
		want := [][]any{
			{int64(1), int64(2), int64(1)},
			{int64(2), int64(1), int64(2)},
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("mixed-case alias ORDER BY mismatch: got %v, want %v", got, want)
		}
	})

	// P2: KindBytes I64 subtype round-trip + malicious KindArray length guard.
	t.Run("spill_codec_bytes_subtype_and_array_bounds", func(t *testing.T) {
		orig := query.Value{Kind: query.KindBytes, I64: 7, Bytes: []byte("abc")}
		cloned := cb1b4CloneValue(orig)
		if cloned.Kind != query.KindBytes || cloned.I64 != 7 || string(cloned.Bytes) != "abc" {
			t.Fatalf("clone KindBytes mismatch: %+v", cloned)
		}
		enc := cb1b4AppendSpillValue(nil, orig)
		dec, rest, err := cb1b4ReadSpillValue(enc)
		if err != nil || len(rest) != 0 {
			t.Fatalf("decode KindBytes failed: err=%v rest=%d", err, len(rest))
		}
		if dec.Kind != query.KindBytes || dec.I64 != 7 || string(dec.Bytes) != "abc" {
			t.Fatalf("decoded KindBytes mismatch: %+v", dec)
		}
		// Craft KindArray header claiming 0x7fffffff elements with 0 body bytes.
		bad := []byte{byte(query.KindArray), 0xff, 0xff, 0xff, 0x7f}
		if _, _, err := cb1b4ReadSpillValue(bad); err == nil {
			t.Fatalf("expected error on oversized KindArray length")
		}
	})

	// Anti-Hydra deterministic window-key allowlist: ROW_NUMBER/RANK/DENSE_RANK
	// must allow only IdentExpr, LiteralExpr, and COUNT(*)/COUNT(ident), and
	// reject volatile funcs, sequences, OpConcat, and fallible expressions so
	// they fall back cleanly to evalWindows.
	t.Run("anti_hydra_deterministic_window_key_allowlist", func(t *testing.T) {
		allowQueries := []string{
			`SELECT a, ROW_NUMBER() OVER (PARTITION BY a ORDER BY b DESC, 1 ASC) AS rn FROM cb1b4_p1`,
			`SELECT a, RANK() OVER (PARTITION BY a ORDER BY COUNT(*) DESC, a ASC) AS rk FROM cb1b4_p1 GROUP BY a`,
			`SELECT a, DENSE_RANK() OVER (PARTITION BY a ORDER BY COUNT(b) DESC) AS drk FROM cb1b4_p1 GROUP BY a`,
		}
		for _, q := range allowQueries {
			sel := cb1b4ParseSelect(t, q)
			we := sel.Select[1].Expr.(*WindowExpr)
			if _, ok := matchSimpleTopKWindow(we); !ok {
				t.Fatalf("expected deterministic allowlist match for %q", q)
			}
		}

		rejectQueries := []string{
			`SELECT a, ROW_NUMBER() OVER (ORDER BY random()) AS rn FROM cb1b4_p1`,
			`SELECT a, RANK() OVER (ORDER BY nextval('s')) AS rk FROM cb1b4_p1`,
			`SELECT a, DENSE_RANK() OVER (ORDER BY a || b) AS drk FROM cb1b4_p1`,
			`SELECT a, ROW_NUMBER() OVER (PARTITION BY a || 'x' ORDER BY b) AS rn FROM cb1b4_p1`,
			`SELECT a, RANK() OVER (ORDER BY 1 / b) AS rk FROM cb1b4_p1`,
			`SELECT a, ROW_NUMBER() OVER (ORDER BY mod(1, b)) AS rn FROM cb1b4_p1`,
		}
		for _, q := range rejectQueries {
			sel := cb1b4ParseSelect(t, q)
			we := sel.Select[1].Expr.(*WindowExpr)
			if wk, ok := matchSimpleTopKWindow(we); ok {
				t.Fatalf("expected non-allowlisted window key to be rejected for %q, got kind=%d", q, wk)
			}
		}

		// End-to-end fallback check: OpConcat key query still succeeds via evalWindows.
		got := cb1b4QueryRows(t, db, `SELECT a, rk FROM (SELECT a, b, RANK() OVER (ORDER BY a || ':' || b ASC) AS rk FROM cb1b4_p1) r WHERE r.rk <= 2 ORDER BY a, b`)
		if len(got) != 2 {
			t.Fatalf("fallback OpConcat RANK query got %d rows (%v), want 2", len(got), got)
		}
	})

	// P1 (Codex PRRT_kwDOWSOVKs7LO8PD): HAVING referencing an explicit SELECT
	// alias (e.g. HAVING c > 1 where COUNT(*) AS c is renamed to __wg_N in
	// nativeSelect) must preserve exact alias binding by falling back cleanly.
	t.Run("having_select_alias_preserved", func(t *testing.T) {
		got := cb1b4QueryRows(t, db, `SELECT a, COUNT(*) AS c, ROW_NUMBER() OVER (ORDER BY a ASC) AS rn FROM cb1b4_p1 GROUP BY a HAVING c > 1 ORDER BY a ASC`)
		want := [][]any{{int64(1), int64(2), int64(1)}}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("HAVING alias c > 1 mismatch: got %v, want %v", got, want)
		}
	})

	// P2 (Codex PRRT_kwDOWSOVKs7LO8PH): Spilling a partitioned window must flush
	// already-evaluated prefix keys without re-evaluating PARTITION BY expressions
	// (e.g. nextval()) for rows 0..spillStart.
	t.Run("spilled_window_no_double_eval_partition_key", func(t *testing.T) {
		prefix := []cb1b4WindowSpillPrefix{
			{key: []query.Value{query.StringValue("a")}, rows: []int32{0, 1}},
		}
		trigger := []query.Value{query.StringValue("b")}
		tiny := newMemTable([]string{"k"})
		tiny.rows = [][]query.Value{
			{query.StringValue("a")},
			{query.StringValue("a")},
			{query.StringValue("b")},
			{query.StringValue("c")},
		}
		var evalCalls int64
		ce := &compiledMemExpr{
			custom: func(row []query.Value) (query.Value, error) {
				evalCalls++
				return row[0], nil
			},
		}
		var seen []int32
		err := evalSingleWindowSpilledPartitions(
			tiny,
			[]*compiledMemExpr{ce},
			prefix,
			2, // spillStart: rows 0..1 in prefix, row 2 in trigger, only row 3 evaluated
			trigger,
			&memBudget{limit: 64 << 10},
			nil,
			func(part []int32) error {
				seen = append(seen, part...)
				return nil
			},
		)
		if err != nil {
			t.Fatalf("evalSingleWindowSpilledPartitions prefix test: %v", err)
		}
		if evalCalls != 1 {
			t.Fatalf("expected partExprs evaluated ONLY for row 3 (1 call), got %d calls", evalCalls)
		}
		if len(seen) != 4 {
			t.Fatalf("expected all 4 rows emitted from prefix+trigger+tail, got %d (%v)", len(seen), seen)
		}

		// Verify replay bucket memory budget fails closed with ErrMemoryLimitExceeded
		// when decoded keys + row-index slices cannot fit in remaining budget.
		oomPrefix := []cb1b4WindowSpillPrefix{
			{key: []query.Value{query.StringValue(fmt.Sprintf("%0512d", 1))}, rows: []int32{0}},
			{key: []query.Value{query.StringValue(fmt.Sprintf("%0512d", 2))}, rows: []int32{1}},
		}
		oomErr := evalSingleWindowSpilledPartitions(
			tiny,
			[]*compiledMemExpr{ce},
			oomPrefix,
			2,
			[]query.Value{query.StringValue(fmt.Sprintf("%0512d", 3))},
			&memBudget{used: 900, limit: 1024},
			nil,
			func(part []int32) error { return nil },
		)
		if !errors.Is(oomErr, query.ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded on oversized spilled window bucket replay, got %v", oomErr)
		}
	})

	// HIGH (autoreview PRRT_kwDOWSOVKs7LO_aQ): Columnar Top-K spill replay must
	// enforce ec.budget against retained bucket reducer allocations.
	t.Run("columnar_topk_spill_replay_enforces_budget", func(t *testing.T) {
		cb1b4ExecMust(t, db, `CREATE TABLE cb1b4_topk_oom (p INT NOT NULL, s INT NOT NULL, pad TEXT NOT NULL) ENGINE = column`)
		qIns := `INSERT INTO cb1b4_topk_oom (_id, p, s, pad) VALUES `
		pad := fmt.Sprintf("%01024d", 7)
		for i := 0; i < 64; i++ {
			if i > 0 {
				qIns += ", "
			}
			qIns += fmt.Sprintf("('o_%d', %d, %d, '%s')", i, i, i, pad)
		}
		cb1b4ExecMust(t, db, qIns)
		q := `SELECT p, pad FROM (SELECT p, pad, ROW_NUMBER() OVER (PARTITION BY p ORDER BY s ASC) AS rn FROM cb1b4_topk_oom) r WHERE r.rn = 1`
		sel, err := Parse(q)
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		resolved, err := resolveSelectWithSearchPath(context.Background(), mgr, nil, sel.(*SelectStmt))
		if err != nil {
			t.Fatalf("resolveSelect: %v", err)
		}
		// Give tiny remaining budget (used near limit) so replay bucket charge fails closed.
		opts := query.QueryOptions{MaxMemoryBytes: 64 << 10}
		ec := &extendedExecCtx{
			ctx:    context.Background(),
			mgr:    mgr,
			opts:   opts,
			budget: &memBudget{used: (64 << 10) - 512, limit: 64 << 10},
			ctes:   make(map[string]*memTable),
		}
		_, err = ec.evalSelect(resolved, nil)
		if !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded on tight Top-K spill replay budget, got %v", err)
		}
	})

	// HIGH (autoreview PRRT_kwDOWSOVKs7LPJJY / Codex PRRT_kwDOWSOVKs7LPHzG):
	// Alias/table collision in JOIN queries must decline CTE Top-K pushdown.
	t.Run("join_alias_collision_declines_pushdown", func(t *testing.T) {
		q1 := `WITH ranked AS (
			SELECT a, b, ROW_NUMBER() OVER (PARTITION BY a ORDER BY b DESC) AS rn FROM cb1b4_p1
		)
		SELECT r.a FROM cb1b4_p1 AS ranked JOIN ranked AS r ON ranked.rn = 1`
		if h, ok := matchSingleRowNumberCTE(cb1b4ParseSelect(t, q1), 0, nil); ok {
			t.Fatalf("expected collision decline for FROM other AS ranked JOIN ranked AS r, got %+v", h)
		}
		q2 := `WITH ranked AS (
			SELECT a, b, ROW_NUMBER() OVER (PARTITION BY a ORDER BY b DESC) AS rn FROM cb1b4_p1
		)
		SELECT r.a FROM ranked AS r JOIN cb1b4_p1 AS ranked ON ranked.rn = 1`
		if h, ok := matchSingleRowNumberCTE(cb1b4ParseSelect(t, q2), 0, nil); ok {
			t.Fatalf("expected collision decline for FROM ranked AS r JOIN other AS ranked, got %+v", h)
		}

		// Fallible first JOIN ON clause must stop extraction from later JOIN ON clauses.
		qFallible := `WITH ranked AS (
			SELECT a, b, ROW_NUMBER() OVER (PARTITION BY a ORDER BY b DESC) AS rn FROM cb1b4_p1
		)
		SELECT r.a FROM ranked AS r
		JOIN cb1b4_p1 AS j1 ON mod(1, j1.a) = 0 AND j1.a = r.a
		JOIN cb1b4_p1 AS j2 ON j2.a = r.a AND r.rn = 1`
		if h, ok := matchSingleRowNumberCTE(cb1b4ParseSelect(t, qFallible), 0, nil); ok {
			t.Fatalf("expected fallible earlier JOIN ON to block later JOIN ON pushdown, got %+v", h)
		}
	})

	// HIGH (autoreview PRRT_kwDOWSOVKs7LPX06): Rewritten ORDER BY keys must stay
	// qualified with synthCTEName so they never bind to an output alias named __wg_0.
	t.Run("orderby_synth_key_not_shadowed_by_output_alias", func(t *testing.T) {
		rawLoads := cb1b4TrackRawLoads(t)
		got := cb1b4QueryRows(t, db, `SELECT t.a, COUNT(*) AS __wg_0, ROW_NUMBER() OVER (ORDER BY t.a ASC) AS rn FROM cb1b4_p1 t GROUP BY t.a ORDER BY t.a DESC`)
		if rawLoads.Load() != 0 {
			t.Fatalf("expected 0 raw loads, got %d", rawLoads.Load())
		}
		// cb1b4_p1 has (a=1, count=2) and (a=2, count=1); ORDER BY t.a DESC puts a=2 first,
		// whereas misbinding to __wg_0 (count) would put a=1 (count=2) first.
		want := [][]any{
			{int64(2), int64(1), int64(2)},
			{int64(1), int64(2), int64(1)},
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("ORDER BY t.a DESC shadowed by __wg_0 alias: got %v, want %v", got, want)
		}
	})

	// HIGH (autoreview PRRT_kwDOWSOVKs7LPJJX & PRRT_kwDOWSOVKs7LPJJo):
	// MaxScanDocs > 0 must bypass tryEvalColumnarWindowTopK, and sessionLookup
	// must be wired into schemaTbl for current_setting('application_name').
	t.Run("columnar_topk_maxscandocs_and_session_lookup", func(t *testing.T) {
		q := `SELECT a, b FROM (SELECT a, b, ROW_NUMBER() OVER (PARTITION BY a ORDER BY b DESC) AS rn FROM cb1b4_p1 WHERE current_setting('application_name') = 'cb1b4_app') r WHERE r.rn = 1 ORDER BY a ASC`
		sel, err := Parse(q)
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		resolved, err := resolveSelectWithSearchPath(context.Background(), mgr, nil, sel.(*SelectStmt))
		if err != nil {
			t.Fatalf("resolveSelect: %v", err)
		}
		ctx := WithSessionParamLookup(context.Background(), func(name string) (string, bool) {
			if name == "application_name" {
				return "cb1b4_app", true
			}
			return "", false
		})
		rawLoads := cb1b4TrackRawLoads(t)
		ec := &extendedExecCtx{
			ctx:    ctx,
			mgr:    mgr,
			budget: newMemBudget(query.QueryOptions{}),
			ctes:   make(map[string]*memTable),
		}
		tbl, err := ec.evalSelect(resolved, nil)
		if err != nil {
			t.Fatalf("evalSelect with application_name: %v", err)
		}
		if len(tbl.rows) != 2 {
			t.Fatalf("expected 2 rows with matching application_name, got %d", len(tbl.rows))
		}
		if rawLoads.Load() != 0 {
			t.Fatalf("expected 0 raw loads on columnar Top-K with sessionLookup, got %d", rawLoads.Load())
		}

		// With MaxScanDocs > 0, tryEvalColumnarWindowTopK must decline cleanly.
		rawLoads.Store(0)
		ecMax := &extendedExecCtx{
			ctx:    ctx,
			mgr:    mgr,
			opts:   query.QueryOptions{MaxScanDocs: 2},
			budget: newMemBudget(query.QueryOptions{MaxScanDocs: 2}),
			ctes:   make(map[string]*memTable),
		}
		_, err = ecMax.evalSelect(resolved, nil)
		if err == nil && rawLoads.Load() == 0 {
			t.Fatalf("expected MaxScanDocs > 0 to bypass tryEvalColumnarWindowTopK (rawLoads=0)")
		}
	})
}

func TestWindowAggPushdown_ExactQuotedOrderByAlias(t *testing.T) {
	db, cleanup := openRNTopKTestDB(t)
	defer cleanup()

	execRNMust(t, db, `CREATE TABLE wap_case (k INT)`)
	execRNMust(t, db, `INSERT INTO wap_case VALUES (1), (1), (1), (10), (20)`)

	q := `SELECT k AS "Key", COUNT(*) AS "key", ROW_NUMBER() OVER (ORDER BY k ASC) AS rn
		FROM wap_case
		GROUP BY k
		ORDER BY "Key" DESC`
	got := execRowNumberQueryRows(t, db, q)
	// Sorting by "Key" (k) DESC yields [20, 10, 1], NOT [1, 20, 10] (COUNT(*) DESC).
	if len(got) != 3 || got[0][0] != int64(20) || got[1][0] != int64(10) || got[2][0] != int64(1) {
		t.Fatalf(`ORDER BY "Key" DESC mismatch: got %v, want first column [20, 10, 1]`, got)
	}
}

func TestWindowAggPushdown_Round4GroupByBindingFixes(t *testing.T) {
	db, cleanup := openRNTopKTestDB(t)
	defer cleanup()

	execRNMust(t, db, `CREATE TABLE wap_r4 (a INT, "AMOUNT" INT, "amount" INT)`)
	execRNMust(t, db, `INSERT INTO wap_r4 VALUES (1, 10, 100), (2, 20, 200), (1, 10, 300)`)

	// 1. Ordinal resolving to integer literal 99 must fall back instead of compiling GROUP BY 99.
	gotLit := execRowNumberQueryRows(t, db, `SELECT 99, COUNT(*), ROW_NUMBER() OVER () AS rn FROM wap_r4 GROUP BY 1`)
	if len(gotLit) != 1 || gotLit[0][0] != int64(99) || gotLit[0][1] != int64(3) {
		t.Fatalf("GROUP BY ordinal->int literal mismatch: got %v, want [[99 3 1]]", gotLit)
	}

	// 2. Exact GROUP BY alias matching ("K" vs "k").
	gotAlias := execRowNumberQueryRows(t, db, `SELECT a AS "K", 'constant' AS "k", COUNT(*), ROW_NUMBER() OVER () AS rn FROM wap_r4 GROUP BY "k"`)
	if len(gotAlias) != 1 || gotAlias[0][1] != "constant" || gotAlias[0][2] != int64(3) {
		t.Fatalf(`GROUP BY exact alias "k" mismatch: got %v, want 1 row with count 3`, gotAlias)
	}

	// 3. Qualified mixed-case columns ("AMOUNT" vs "amount").
	gotQual := execRowNumberQueryRows(t, db, `SELECT t."AMOUNT", t."amount", ROW_NUMBER() OVER (ORDER BY t."AMOUNT", t."amount") AS rn FROM wap_r4 t GROUP BY "AMOUNT", "amount" ORDER BY rn`)
	if len(gotQual) != 3 || gotQual[0][0] != int64(10) || gotQual[0][1] != int64(100) || gotQual[1][0] != int64(10) || gotQual[1][1] != int64(300) || gotQual[2][0] != int64(20) || gotQual[2][1] != int64(200) {
		t.Fatalf(`qualified "AMOUNT"/"amount" mismatch: got %v`, gotQual)
	}

	// 4. Grouping by "amount" alone must NOT let a post-group reference to ungrouped "AMOUNT" fold onto "amount" (100/200/300).
	gotUngrouped := execRowNumberQueryRows(t, db, `SELECT "AMOUNT", ROW_NUMBER() OVER () AS rn FROM wap_r4 GROUP BY "amount"`)
	for _, row := range gotUngrouped {
		if v, ok := row[0].(int64); ok && (v == 100 || v == 200 || v == 300) {
			t.Fatalf(`ungrouped "AMOUNT" erroneously folded onto grouped "amount": got %v`, gotUngrouped)
		}
	}
}

func TestWindowAggPushdown_ProjectionEvaluatedBeforeLimit(t *testing.T) {
	db, cleanup := openRNTopKTestDB(t)
	defer cleanup()

	execRNMust(t, db, `CREATE TABLE wap_lim (k TEXT)`)
	execRNMust(t, db, `INSERT INTO wap_lim VALUES ('1'), ('not_an_int')`)

	rows, err := db.Query(`SELECT CAST(k AS INT), ROW_NUMBER() OVER (ORDER BY k ASC) AS rn FROM wap_lim GROUP BY k ORDER BY k ASC LIMIT 1`)
	if err == nil {
		for rows.Next() {
		}
		if rErr := rows.Err(); rErr != nil {
			err = rErr
		}
		_ = rows.Close()
	}
	if err == nil {
		t.Fatalf("expected CAST error on group excluded by LIMIT 1, got nil")
	}
}

// P1 (autoreview PRRT_kwDOWSOVKs7LQjqm): Volatile partition-local window
// expressions (e.g. LAG(v, 1, nextval(...))) must NOT spill/reorder
// partitions; they stay in memory in first-seen partition order and fail
// closed with ErrMemoryLimitExceeded under a tight budget.
func TestWindowAggPushdown_VolatileLagDisablesPartitionSpill(t *testing.T) {
	const nRows = 400
	tbl := newMemTable([]string{"part_key", "val"})
	for i := 0; i < nRows; i++ {
		pk := fmt.Sprintf("partition_%03d_%064d", i%200, i%200)
		tbl.rows = append(tbl.rows, []query.Value{
			query.StringValue(pk),
			query.Int64Value(int64(i + 1)),
		})
	}
	lagWE := &WindowExpr{
		Func: &FuncExpr{
			Name: "LAG",
			Args: []Expr{
				&IdentExpr{Parts: []string{"val"}},
				&LiteralExpr{Val: query.Int64Value(1)},
				&FuncExpr{Name: "NEXTVAL", Args: []Expr{&LiteralExpr{Val: query.StringValue("cb1b4_lag_seq")}}},
			},
		},
		Over: &WindowSpec{
			PartitionBy: []Expr{&IdentExpr{Parts: []string{"part_key"}}},
		},
	}
	var spilled atomic.Int64
	prevHook := testCB1B4WindowSpillHook.Swap(func() *func(int64, int64) {
		f := func(b, _ int64) { spilled.Add(b) }
		return &f
	}())
	t.Cleanup(func() { testCB1B4WindowSpillHook.Store(prevHook) })

	_, err := evalSingleWindow(tbl, lagWE, nil, &memBudget{limit: 40 << 10})
	if !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("expected ErrMemoryLimitExceeded when volatile LAG skips partition spill, got %v", err)
	}
	if spilled.Load() != 0 {
		t.Fatalf("expected zero spill bytes for volatile LAG window, got %d", spilled.Load())
	}
}

func cb1b9QueryRowsWithoutDeferredHooks(t *testing.T, db *stdsql.DB, q string) [][]any {
	t.Helper()
	prevDefer := tryDeferGroupByCTEForWindowTopKHook
	prevEval := tryEvalDeferredWindowTopKCTEHook
	tryDeferGroupByCTEForWindowTopKHook = nil
	tryEvalDeferredWindowTopKCTEHook = nil
	defer func() {
		tryDeferGroupByCTEForWindowTopKHook = prevDefer
		tryEvalDeferredWindowTopKCTEHook = prevEval
	}()
	return cb1b4QueryRows(t, db, q)
}

func cb1b9CountSpillDirs(t *testing.T, prefix string) int {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(os.TempDir(), prefix+"*"))
	if err != nil {
		t.Fatalf("glob %s: %v", prefix, err)
	}
	return len(matches)
}

func cb1b9EvalWithDeferredHooks(t *testing.T, mgr *collections.CollectionManager, q string, opts query.QueryOptions) ([][]any, int, int) {
	t.Helper()
	parsed, err := Parse(q)
	if err != nil {
		t.Fatalf("Parse(%q): %v", q, err)
	}
	sel, ok := parsed.(*SelectStmt)
	if !ok {
		t.Fatalf("expected *SelectStmt, got %T", parsed)
	}
	resolved, err := resolveSelectWithSearchPath(context.Background(), mgr, nil, sel)
	if err != nil {
		t.Fatalf("resolveSelect: %v", err)
	}
	ec := &extendedExecCtx{
		ctx:    context.Background(),
		mgr:    mgr,
		opts:   opts,
		budget: newMemBudget(opts),
		ctes:   make(map[string]*memTable),
	}
	deferredCTEs := make(map[string]*CTEDef)
	deferCount := 0
	evalDeferredCount := 0
	for cteIdx, cte := range resolved.With {
		deferIt, dErr := shouldDeferGroupByCTEForWindowTopK(ec, resolved, cteIdx, deferredCTEs)
		if dErr != nil {
			t.Fatalf("shouldDeferGroupByCTEForWindowTopK(%s): %v", cte.Name, dErr)
		}
		if deferIt {
			deferredCTEs[cte.Name] = cte
			deferCount++
			continue
		}
		var cteHint *rowNumberTopKHint
		if h, ok := matchSingleRowNumberCTE(resolved, cteIdx, ec.params); ok {
			cteHint = h
		}
		mat, handled, eErr := evalDeferredWindowTopKCTE(ec, resolved, cteIdx, cteHint, deferredCTEs)
		if eErr != nil {
			t.Fatalf("evalDeferredWindowTopKCTE(%s): %v", cte.Name, eErr)
		}
		if handled {
			evalDeferredCount++
		} else {
			mat, eErr = ec.evalSelectWithModeHint(cte.Query, nil, false, cteHint)
			if eErr != nil {
				t.Fatalf("evalSelectWithModeHint(%s): %v", cte.Name, eErr)
			}
		}
		if len(cte.Columns) > 0 {
			if len(cte.Columns) != len(mat.columns) {
				t.Fatalf("CTE %q column count mismatch: %d vs %d", cte.Name, len(cte.Columns), len(mat.columns))
			}
			renamed := newMemTable(cte.Columns)
			renamed.inheritColumnMetadata(mat)
			renamed.rows = mat.rows
			mat = renamed
		} else {
			mat = normalizeDerivedMemTable(mat, cte.Query)
		}
		ec.ctes[cte.Name] = mat
	}
	mainStmt := *resolved
	mainStmt.With = nil
	resTbl, err := ec.evalSelect(&mainStmt, nil)
	if err != nil {
		t.Fatalf("evalSelect(main): %v", err)
	}
	out := make([][]any, len(resTbl.rows))
	for i, r := range resTbl.rows {
		row := make([]any, len(r))
		for j, v := range r {
			switch v.Kind {
			case query.KindNull, query.KindMissing:
				row[j] = nil
			case query.KindInt64:
				row[j] = v.I64
			case query.KindUint64:
				row[j] = v.U64
			case query.KindFloat64:
				row[j] = v.F64
			case query.KindBool:
				row[j] = v.Bool
			default:
				row[j] = v.AsString()
			}
		}
		out[i] = row
	}
	return out, deferCount, evalDeferredCount
}

func TestQ047_DerivedGroupByWindowTopK_FusedGroupRowSink(t *testing.T) {
	mgr, db, cleanup := cb1b4OpenTestDB(t)
	defer cleanup()

	cb1b4ExecMust(t, db, `CREATE TABLE hits (
		OS INT NOT NULL,
		URL TEXT NOT NULL,
		WatchID INT NOT NULL
	) ENGINE = column`)

	var vals []string
	// 8 OS values; top 5 by row count are OS 1..5.
	for osID := 1; osID <= 8; osID++ {
		mult := 1
		if osID <= 5 {
			mult = 10 - osID // 9, 8, 7, 6, 5
		}
		for u := 1; u <= 6; u++ {
			reps := mult * (7 - u)
			if osID == 1 && (u == 2 || u == 3) {
				reps = 30 // intentional tie on count, broken by URL ASC
			}
			for r := 0; r < reps; r++ {
				vals = append(vals, fmt.Sprintf("(%d, 'https://example.com/os%d/u%02d', %d)", osID, osID, u, r))
			}
		}
	}
	for i := 0; i < len(vals); i += 200 {
		end := i + 200
		if end > len(vals) {
			end = len(vals)
		}
		cb1b4ExecMust(t, db, `INSERT INTO hits (OS, URL, WatchID) VALUES `+strings.Join(vals[i:end], ", "))
	}

	q047 := `SELECT OS, URL, c, rn
	FROM (
		SELECT OS, URL, c,
			ROW_NUMBER() OVER (PARTITION BY OS ORDER BY c DESC, URL ASC) AS rn
		FROM (
			SELECT OS, URL, COUNT(*) AS c
			FROM hits
			WHERE OS IN (SELECT OS FROM hits GROUP BY OS ORDER BY COUNT(*) DESC LIMIT 5)
			GROUP BY OS, URL
		) t
	) r
	WHERE rn <= 3
	ORDER BY OS ASC, rn ASC`

	// Reference using normal full execution (explicitly compare against non-fused CTE materialization).
	refSQL := `WITH
		top_os AS (SELECT OS, COUNT(*) AS cnt FROM hits GROUP BY OS ORDER BY cnt DESC LIMIT 5),
		t AS (SELECT OS, URL, COUNT(*) AS c FROM hits WHERE OS IN (SELECT OS FROM top_os) GROUP BY OS, URL),
		r AS (SELECT OS, URL, c, ROW_NUMBER() OVER (PARTITION BY OS ORDER BY c DESC, URL ASC) AS rn FROM t)
	SELECT OS, URL, c, rn FROM r WHERE rn <= 3 ORDER BY OS ASC, rn ASC`
	want := cb1b4QueryRows(t, db, refSQL)
	if len(want) != 15 {
		t.Fatalf("expected 15 reference rows (5 OS * 3), got %d", len(want))
	}

	beforeSpillDirs := cb1b9CountSpillDirs(t, "treedb-win-agg-topk-")
	beforeHits := windowAggTopKFusedHits.Load()
	rawLoads := cb1b4TrackRawLoads(t)

	got := cb1b4QueryRowsWithOpts(t, mgr, q047, query.QueryOptions{MaxMemoryBytes: 512 << 10})
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("q047 mismatch:\ngot:  %v\nwant: %v", got, want)
	}
	if delta := windowAggTopKFusedHits.Load() - beforeHits; delta <= 0 {
		t.Fatalf("q047: expected windowAggTopKFusedHits increment, got %d", delta)
	}
	if n := rawLoads.Load(); n != 0 {
		t.Fatalf("q047: expected 0 raw loadCollectionToMemTable calls, got %d", n)
	}
	if after := cb1b9CountSpillDirs(t, "treedb-win-agg-topk-"); after > beforeSpillDirs {
		t.Fatalf("q047: leaked spill dirs: before=%d after=%d", beforeSpillDirs, after)
	}

	// Flat single-table GROUP BY + ROW_NUMBER() under derived WHERE rn <= 3.
	q047Flat := `SELECT OS, URL, c, rn
	FROM (
		SELECT OS, URL, COUNT(*) AS c,
			ROW_NUMBER() OVER (PARTITION BY OS ORDER BY COUNT(*) DESC, URL ASC) AS rn
		FROM hits
		WHERE OS IN (SELECT OS FROM hits GROUP BY OS ORDER BY COUNT(*) DESC LIMIT 5)
		GROUP BY OS, URL
	) r
	WHERE rn <= 3
	ORDER BY OS ASC, rn ASC`
	beforeHits = windowAggTopKFusedHits.Load()
	rawLoads.Store(0)
	gotFlat := cb1b4QueryRowsWithOpts(t, mgr, q047Flat, query.QueryOptions{MaxMemoryBytes: 512 << 10})
	if !reflect.DeepEqual(gotFlat, want) {
		t.Fatalf("q047 flat mismatch:\ngot:  %v\nwant: %v", gotFlat, want)
	}
	if delta := windowAggTopKFusedHits.Load() - beforeHits; delta <= 0 {
		t.Fatalf("q047 flat: expected windowAggTopKFusedHits increment, got %d", delta)
	}
	if n := rawLoads.Load(); n != 0 {
		t.Fatalf("q047 flat: expected 0 raw loadCollectionToMemTable calls, got %d", n)
	}
}

func TestQ034_DeferredCTE_RowNumberTopK_FusedGroupRowSink(t *testing.T) {
	mgr, db, cleanup := cb1b4OpenTestDB(t)
	defer cleanup()

	cb1b4ExecMust(t, db, `CREATE TABLE hits_q34 (
		URLRegionID INT NOT NULL,
		URL TEXT NOT NULL
	) ENGINE = column`)
	var vals []string
	for reg := 10; reg <= 16; reg++ {
		weight := 1
		if reg <= 14 {
			weight = 20 - reg
		}
		for u := 1; u <= 5; u++ {
			reps := weight * u
			for r := 0; r < reps; r++ {
				vals = append(vals, fmt.Sprintf("(%d, 'https://r%d.example/%02d')", reg, reg, u))
			}
		}
	}
	for i := 0; i < len(vals); i += 200 {
		end := i + 200
		if end > len(vals) {
			end = len(vals)
		}
		cb1b4ExecMust(t, db, `INSERT INTO hits_q34 (URLRegionID, URL) VALUES `+strings.Join(vals[i:end], ", "))
	}

	q034 := `WITH
		regions AS (
			SELECT URLRegionID, COUNT(*) AS rcnt
			FROM hits_q34
			GROUP BY URLRegionID
			ORDER BY rcnt DESC, URLRegionID ASC
			LIMIT 5
		),
		a AS (
			SELECT URLRegionID, URL, COUNT(*) AS c
			FROM hits_q34
			WHERE URLRegionID IN (SELECT URLRegionID FROM regions)
			GROUP BY URLRegionID, URL
		),
		r AS (
			SELECT URLRegionID, URL, c,
				ROW_NUMBER() OVER (PARTITION BY URLRegionID ORDER BY c DESC, URL ASC) AS rn
			FROM a
		)
	SELECT URLRegionID, URL, c, rn
	FROM r
	WHERE rn <= 3
	ORDER BY URLRegionID ASC, rn ASC`

	if tryDeferGroupByCTEForWindowTopKHook == nil || tryEvalDeferredWindowTopKCTEHook == nil {
		t.Fatal("expected init() to bind deferred window Top-K CTE hooks")
	}
	want := cb1b9QueryRowsWithoutDeferredHooks(t, db, q034)
	if len(want) != 15 {
		t.Fatalf("q034 expected 15 rows, got %d", len(want))
	}

	beforeDirs := cb1b9CountSpillDirs(t, "treedb-win-agg-topk-")
	beforeHits := windowAggTopKFusedHits.Load()
	beforeDeferred := windowAggTopKDeferredCTEs.Load()
	rawLoads := cb1b4TrackRawLoads(t)

	got := cb1b4QueryRowsWithOpts(t, mgr, q034, query.QueryOptions{MaxMemoryBytes: 512 << 10})
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("q034 end-to-end mismatch:\ngot:  %v\nwant: %v", got, want)
	}
	if d := windowAggTopKDeferredCTEs.Load() - beforeDeferred; d != 1 {
		t.Fatalf("q034 end-to-end: expected windowAggTopKDeferredCTEs +1, got +%d", d)
	}
	if d := windowAggTopKFusedHits.Load() - beforeHits; d <= 0 {
		t.Fatalf("q034 end-to-end: expected windowAggTopKFusedHits increment, got +%d", d)
	}
	if n := rawLoads.Load(); n != 0 {
		t.Fatalf("q034 end-to-end: expected 0 raw loadCollectionToMemTable calls, got %d", n)
	}
	if after := cb1b9CountSpillDirs(t, "treedb-win-agg-topk-"); after > beforeDirs {
		t.Fatalf("q034 end-to-end: leaked spill dirs: before=%d after=%d", beforeDirs, after)
	}

	// Regression: a sibling CTE between `a` and `r` that shadows `hits_q34` must
	// decline deferral so `a` keeps its definition-time base-table binding.
	qShadow := `WITH
		a AS (SELECT URLRegionID, COUNT(*) AS n FROM hits_q34 GROUP BY URLRegionID),
		hits_q34 AS (SELECT 999 AS URLRegionID),
		r AS (SELECT URLRegionID, n, ROW_NUMBER() OVER (ORDER BY n DESC, URLRegionID ASC) AS rn FROM a)
	SELECT URLRegionID, n, rn FROM r WHERE rn <= 1`
	wantShadow := cb1b9QueryRowsWithoutDeferredHooks(t, db, qShadow)
	beforeDeferred = windowAggTopKDeferredCTEs.Load()
	gotShadow := cb1b4QueryRowsWithOpts(t, mgr, qShadow, query.QueryOptions{MaxMemoryBytes: 512 << 10})
	if !reflect.DeepEqual(gotShadow, wantShadow) {
		t.Fatalf("q034 shadow mismatch:\ngot:  %v\nwant: %v", gotShadow, wantShadow)
	}
	if d := windowAggTopKDeferredCTEs.Load() - beforeDeferred; d != 0 {
		t.Fatalf("q034 shadow: expected windowAggTopKDeferredCTEs +0, got +%d", d)
	}
}

func TestWindowAggPushdown_PR2572_ReviewFixes(t *testing.T) {
	mgr, db, cleanup := cb1b4OpenTestDB(t)
	defer cleanup()

	cb1b4ExecMust(t, db, `CREATE TABLE rf_hits (k INT NOT NULL, v INT NOT NULL) ENGINE = column`)
	cb1b4ExecMust(t, db, `INSERT INTO rf_hits (k, v) VALUES (1, 10), (1, 20), (2, 30), (3, 40)`)

	// 1. Qualified CTE name (no explicit alias) stays resolvable during fusion.
	qQual := `WITH
		a AS (SELECT k, COUNT(*) AS n FROM rf_hits GROUP BY k),
		r AS (SELECT a.k AS k, a.n AS n, ROW_NUMBER() OVER (ORDER BY a.n DESC, a.k ASC) AS rn FROM a)
	SELECT k, n, rn FROM r WHERE rn <= 2 ORDER BY rn ASC`
	wantQual := cb1b9QueryRowsWithoutDeferredHooks(t, db, qQual)
	beforeDeferred := windowAggTopKDeferredCTEs.Load()
	beforeHits := windowAggTopKFusedHits.Load()
	gotQual := cb1b4QueryRowsWithOpts(t, mgr, qQual, query.QueryOptions{MaxMemoryBytes: 512 << 10})
	if !reflect.DeepEqual(gotQual, wantQual) {
		t.Fatalf("qualified CTE name mismatch:\ngot:  %v\nwant: %v", gotQual, wantQual)
	}
	if d := windowAggTopKDeferredCTEs.Load() - beforeDeferred; d != 1 {
		t.Fatalf("qualified CTE name: expected windowAggTopKDeferredCTEs +1, got +%d", d)
	}
	if d := windowAggTopKFusedHits.Load() - beforeHits; d <= 0 {
		t.Fatalf("qualified CTE name: expected windowAggTopKFusedHits increment, got +%d", d)
	}

	// 2. Do not bypass an earlier streamDeferred CTE when a same-named physical table exists.
	cb1b4ExecMust(t, db, `CREATE TABLE m (k INT NOT NULL, v INT NOT NULL) ENGINE = column`)
	cb1b4ExecMust(t, db, `INSERT INTO m (k, v) VALUES (999, 1)`)
	qStreamShadow := `WITH
		m AS (SELECT k, COUNT(*) AS c FROM rf_hits GROUP BY k),
		a AS (SELECT k, SUM(c) AS n FROM m GROUP BY k),
		r AS (SELECT k, n, ROW_NUMBER() OVER (ORDER BY n DESC, k ASC) AS rn FROM a)
	SELECT k, n, rn FROM r WHERE rn <= 2 ORDER BY rn ASC`
	wantStreamShadow := cb1b9QueryRowsWithoutDeferredHooks(t, db, qStreamShadow)
	beforeDeferred = windowAggTopKDeferredCTEs.Load()
	gotStreamShadow := cb1b4QueryRowsWithOpts(t, mgr, qStreamShadow, query.QueryOptions{MaxMemoryBytes: 512 << 10})
	if !reflect.DeepEqual(gotStreamShadow, wantStreamShadow) {
		t.Fatalf("streamDeferred shadow mismatch:\ngot:  %v\nwant: %v", gotStreamShadow, wantStreamShadow)
	}
	if d := windowAggTopKDeferredCTEs.Load() - beforeDeferred; d != 0 {
		t.Fatalf("streamDeferred shadow: expected windowAggTopKDeferredCTEs +0, got +%d", d)
	}

	// 3. Do not defer aggregate CTEs with observable side effects (nextval).
	cb1b4ExecMust(t, db, `CREATE TABLE rf_one (k INT NOT NULL) ENGINE = column`)
	cb1b4ExecMust(t, db, `INSERT INTO rf_one (k) VALUES (7)`)
	_ = cb1b4QueryRows(t, db, `SELECT setval('rf_defer_seq', 0)`)
	qSeq := `WITH
		a AS (SELECT k, COUNT(*) AS n FROM rf_one WHERE nextval('rf_defer_seq') = 1 GROUP BY k),
		side AS (SELECT nextval('rf_defer_seq') AS s),
		r AS (SELECT k, n, ROW_NUMBER() OVER (ORDER BY n DESC, k ASC) AS rn FROM a)
	SELECT k, n, rn FROM r WHERE rn <= 1`
	beforeDeferred = windowAggTopKDeferredCTEs.Load()
	gotSeq := cb1b4QueryRows(t, db, qSeq)
	if !reflect.DeepEqual(gotSeq, [][]any{{int64(7), int64(1), int64(1)}}) {
		t.Fatalf("sequence deferral mismatch: got %v, want [[7 1 1]]", gotSeq)
	}
	if d := windowAggTopKDeferredCTEs.Load() - beforeDeferred; d != 0 {
		t.Fatalf("sequence deferral: expected windowAggTopKDeferredCTEs +0, got +%d", d)
	}

	// 4. Empty join still validates HAVING scalar subqueries (must raise ErrSyntax).
	cb1b4ExecMust(t, db, `CREATE TABLE rf_empty (k INT NOT NULL) ENGINE = column`)
	qEmptyHaving := `WITH
		eb AS (SELECT k FROM rf_empty),
		h AS (SELECT h.k, COUNT(*) AS n FROM rf_hits h INNER JOIN eb b ON h.k = b.k GROUP BY h.k HAVING (SELECT 1, 2) > 0),
		r AS (SELECT k, n, ROW_NUMBER() OVER (ORDER BY n DESC, k ASC) AS rn FROM h)
	SELECT k, n, rn FROM r WHERE rn <= 1`
	rows, err := db.Query(qEmptyHaving)
	if err == nil {
		for rows.Next() {
		}
		err = rows.Err()
		_ = rows.Close()
	}
	if !errors.Is(err, ErrSyntax) {
		t.Fatalf("empty join invalid HAVING subquery: expected ErrSyntax, got %v", err)
	}
}

func TestQ041_DeferredCTE_InnerJoinSmallCTE_RankTies_FusedGroupRowSink(t *testing.T) {
	mgr, db, cleanup := cb1b4OpenTestDB(t)
	defer cleanup()

	cb1b4ExecMust(t, db, `CREATE TABLE hits_q41 (
		UserAgent INT NOT NULL,
		WatchID INT NOT NULL
	) ENGINE = column`)
	var vals []string
	// UserAgent 1..6; top 5 are 1..5. Include intentional count ties to verify RANK and DENSE_RANK!
	for ua := 1; ua <= 6; ua++ {
		if ua == 6 {
			vals = append(vals, fmt.Sprintf("(%d, 1)", ua))
			continue
		}
		// WatchID counts per UA: 10->5, 20->5 (tie rank 1!), 30->4 (rank 3 / dense_rank 2!), 40->4 (tie rank 3 / dense_rank 2!), 50->1 (rank 5 / dense_rank 3!)
		counts := map[int]int{10: 5, 20: 5, 30: 4, 40: 4, 50: 1}
		for w, c := range counts {
			for r := 0; r < c+ua; r++ {
				vals = append(vals, fmt.Sprintf("(%d, %d)", ua, w))
			}
		}
	}
	for i := 0; i < len(vals); i += 200 {
		end := i + 200
		if end > len(vals) {
			end = len(vals)
		}
		cb1b4ExecMust(t, db, `INSERT INTO hits_q41 (UserAgent, WatchID) VALUES `+strings.Join(vals[i:end], ", "))
	}

	makeQ041 := func(winFn string, includeTotal bool) string {
		selTotal := ""
		grpTotal := ""
		outTotal := ""
		if includeTotal {
			selTotal = ", b.total"
			grpTotal = ", b.total"
			outTotal = ", total"
		}
		return fmt.Sprintf(`WITH
			b AS (
				SELECT UserAgent, COUNT(*) AS total
				FROM hits_q41
				GROUP BY UserAgent
				ORDER BY total DESC, UserAgent ASC
				LIMIT 5
			),
			h AS (
				SELECT h.UserAgent%s, h.WatchID, COUNT(*) AS n
				FROM hits_q41 h
				INNER JOIN b ON h.UserAgent = b.UserAgent
				GROUP BY h.UserAgent%s, h.WatchID
			),
			r AS (
				SELECT UserAgent%s, WatchID, n,
					%s() OVER (PARTITION BY UserAgent ORDER BY n DESC) AS rk
				FROM h
			)
		SELECT UserAgent%s, WatchID, n, rk
		FROM r
		WHERE rk <= 3
		ORDER BY UserAgent ASC, rk ASC, WatchID ASC`, selTotal, grpTotal, outTotal, winFn, outTotal)
	}

	for _, tc := range []struct {
		name         string
		winFn        string
		includeTotal bool
		wantRows     int
	}{
		{"rank_key_only", "RANK", false, 20},             // 5 UAs * (rank 1,1,3,3)
		{"dense_rank_key_only", "DENSE_RANK", false, 25}, // 5 UAs * (dense 1,1,2,2,3)
		{"rank_with_extra_col", "RANK", true, 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := makeQ041(tc.winFn, tc.includeTotal)
			want := cb1b9QueryRowsWithoutDeferredHooks(t, db, q)
			if len(want) != tc.wantRows {
				t.Fatalf("expected %d reference rows, got %d (%v)", tc.wantRows, len(want), want)
			}
			beforeDirs := cb1b9CountSpillDirs(t, "treedb-win-agg-topk-")
			beforeDeferred := windowAggTopKDeferredCTEs.Load()
			beforeHits := windowAggTopKFusedHits.Load()
			rawLoads := cb1b4TrackRawLoads(t)

			got := cb1b4QueryRowsWithOpts(t, mgr, q, query.QueryOptions{MaxMemoryBytes: 512 << 10})
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("%s end-to-end mismatch:\ngot:  %v\nwant: %v", tc.name, got, want)
			}
			if d := windowAggTopKDeferredCTEs.Load() - beforeDeferred; d != 1 {
				t.Fatalf("%s end-to-end: expected windowAggTopKDeferredCTEs +1, got +%d", tc.name, d)
			}
			if d := windowAggTopKFusedHits.Load() - beforeHits; d <= 0 {
				t.Fatalf("%s end-to-end: expected windowAggTopKFusedHits increment, got +%d", tc.name, d)
			}
			if n := rawLoads.Load(); n != 0 {
				t.Fatalf("%s end-to-end: expected 0 raw loads, got %d", tc.name, n)
			}
			if after := cb1b9CountSpillDirs(t, "treedb-win-agg-topk-"); after > beforeDirs {
				t.Fatalf("%s end-to-end: leaked spill dirs: before=%d after=%d", tc.name, beforeDirs, after)
			}
		})
	}

	// Negative fail-closed guard: duplicate join keys in small CTE b must decline IN pushdown.
	cb1b4ExecMust(t, db, `CREATE TABLE dup_b (UserAgent INT NOT NULL) ENGINE = column`)
	cb1b4ExecMust(t, db, `INSERT INTO dup_b VALUES (1), (1), (2)`)
	qDup := `WITH
		b AS (SELECT UserAgent FROM dup_b),
		h AS (SELECT h.UserAgent, h.WatchID, COUNT(*) AS n FROM hits_q41 h INNER JOIN b ON h.UserAgent = b.UserAgent GROUP BY h.UserAgent, h.WatchID),
		r AS (SELECT UserAgent, WatchID, n, RANK() OVER (PARTITION BY UserAgent ORDER BY n DESC, WatchID ASC) AS rk FROM h)
	SELECT UserAgent, WatchID, n, rk FROM r WHERE rk <= 2 ORDER BY UserAgent ASC, rk ASC, WatchID ASC`
	wantDup := cb1b9QueryRowsWithoutDeferredHooks(t, db, qDup)
	beforeHits := windowAggTopKFusedHits.Load()
	gotDup := cb1b4QueryRowsWithOpts(t, mgr, qDup, query.QueryOptions{MaxMemoryBytes: 2 << 20})
	if !reflect.DeepEqual(gotDup, wantDup) {
		t.Fatalf("dup join key fallback mismatch:\ngot:  %v\nwant: %v", gotDup, wantDup)
	}
	if windowAggTopKFusedHits.Load()-beforeHits != 0 {
		t.Fatalf("expected dup join key NOT to fuse IN pushdown")
	}
}

func TestQ047_SpillHighCardinalityPartitions_ZeroLeakedDirs(t *testing.T) {
	mgr, db, cleanup := cb1b4OpenTestDB(t)
	defer cleanup()

	cb1b4ExecMust(t, db, `CREATE TABLE hits_spill (
		PartKey INT NOT NULL,
		ItemKey INT NOT NULL,
		Payload TEXT NOT NULL
	) ENGINE = column`)
	const numParts = 600
	var vals []string
	for p := 0; p < numParts; p++ {
		pad := fmt.Sprintf("p%04d_%s", p, strings.Repeat("x", 96))
		vals = append(vals,
			fmt.Sprintf("(%d, 1, '%s_a')", p, pad),
			fmt.Sprintf("(%d, 2, '%s_b')", p, pad),
			fmt.Sprintf("(%d, 2, '%s_b')", p, pad),
		)
	}
	for i := 0; i < len(vals); i += 200 {
		end := i + 200
		if end > len(vals) {
			end = len(vals)
		}
		cb1b4ExecMust(t, db, `INSERT INTO hits_spill (PartKey, ItemKey, Payload) VALUES `+strings.Join(vals[i:end], ", "))
	}

	q := `SELECT PartKey, ItemKey, Payload, c, rn
	FROM (
		SELECT PartKey, ItemKey, Payload, c,
			ROW_NUMBER() OVER (PARTITION BY PartKey ORDER BY c DESC, ItemKey ASC) AS rn
		FROM (
			SELECT PartKey, ItemKey, Payload, COUNT(*) AS c
			FROM hits_spill
			GROUP BY PartKey, ItemKey, Payload
		) t
	) r
	WHERE rn = 1
	ORDER BY PartKey ASC`

	want := cb1b4QueryRows(t, db, q)
	if len(want) != numParts {
		t.Fatalf("expected %d rows, got %d", numParts, len(want))
	}

	beforeDirs := cb1b9CountSpillDirs(t, "treedb-win-agg-topk-")
	beforeSpills := windowAggTopKSpillEvents.Load()
	beforeHits := windowAggTopKFusedHits.Load()

	got := cb1b4QueryRowsWithOpts(t, mgr, q, query.QueryOptions{MaxMemoryBytes: 768 << 10})
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("spill parity mismatch: len got=%d want=%d", len(got), len(want))
	}
	if windowAggTopKFusedHits.Load()-beforeHits <= 0 {
		t.Fatalf("expected fused hit on high-card partition spill")
	}
	if windowAggTopKSpillEvents.Load()-beforeSpills <= 0 {
		t.Fatalf("expected internal/queryspill.Store spill activity under 512 KiB budget")
	}
	if after := cb1b9CountSpillDirs(t, "treedb-win-agg-topk-"); after > beforeDirs {
		t.Fatalf("leaked spill dirs: before=%d after=%d", beforeDirs, after)
	}
}

func TestWindowAggPushdown_Round2_EmptyJoinUngroupedAndRightKeyAliasAndSubqBudget(t *testing.T) {
	mgr, db, cleanup := cb1b4OpenTestDB(t)
	defer cleanup()

	cb1b4ExecMust(t, db, `CREATE TABLE r2_base (
		id INT NOT NULL,
		val INT NOT NULL
	) ENGINE = column`)
	cb1b4ExecMust(t, db, `CREATE TABLE r2_small (
		k INT NOT NULL,
		label TEXT NOT NULL
	) ENGINE = column`)
	cb1b4ExecMust(t, db, `INSERT INTO r2_base (id, val) VALUES (1, 10), (1, 20), (2, 30), (3, 40)`)
	cb1b4ExecMust(t, db, `INSERT INTO r2_small (k, label) VALUES (1, 'one'), (2, 'two')`)

	// 1. Empty join with ungrouped aggregate (no GROUP BY) must still emit its
	//    zero-valued COUNT(*) row rather than taking the empty-result shortcut.
	qEmpty := `WITH
		empty_b AS (SELECT k FROM r2_small WHERE k = -1),
		h AS (SELECT COUNT(*) AS c FROM r2_base h INNER JOIN empty_b b ON h.id = b.k),
		r AS (SELECT c, ROW_NUMBER() OVER () AS rn FROM h)
	SELECT c, rn FROM r WHERE rn <= 1`
	wantEmpty := cb1b4QueryRows(t, db, qEmpty)
	if !reflect.DeepEqual(wantEmpty, [][]any{{int64(0), int64(1)}}) {
		t.Fatalf("unexpected empty ungrouped join reference: %v", wantEmpty)
	}
	gotEmpty, _, _ := cb1b9EvalWithDeferredHooks(t, mgr, qEmpty, query.QueryOptions{MaxMemoryBytes: 2 << 20})
	if !reflect.DeepEqual(gotEmpty, wantEmpty) {
		t.Fatalf("empty ungrouped join mismatch: got %v, want %v", gotEmpty, wantEmpty)
	}

	// 2. Unaliased bare right-CTE key projection (b.k) rewritten to left key (h.id)
	//    must keep exposed alias "k" so it never collides with aggregate alias "id".
	qAlias := `WITH
		b AS (SELECT k FROM r2_small),
		h AS (
			SELECT b.k, COUNT(*) AS id
			FROM r2_base h
			INNER JOIN b ON h.id = b.k
			GROUP BY b.k
		),
		r AS (
			SELECT k, id, ROW_NUMBER() OVER (ORDER BY k ASC) AS rn
			FROM h
		)
	SELECT k, id, rn FROM r WHERE rn <= 5 ORDER BY k ASC`
	wantAlias := cb1b4QueryRows(t, db, qAlias)
	beforeHits := windowAggTopKFusedHits.Load()
	gotAlias, defCnt, evalDefCnt := cb1b9EvalWithDeferredHooks(t, mgr, qAlias, query.QueryOptions{MaxMemoryBytes: 2 << 20})
	if defCnt != 1 || evalDefCnt != 1 {
		t.Fatalf("expected defer=1 evalDeferred=1, got defer=%d evalDeferred=%d", defCnt, evalDefCnt)
	}
	if windowAggTopKFusedHits.Load()-beforeHits <= 0 {
		t.Fatalf("expected fused GroupRowSink hit for right-key alias preservation test")
	}
	if !reflect.DeepEqual(gotAlias, wantAlias) {
		t.Fatalf("right-key alias collision parity mismatch:\ngot:  %v\nwant: %v", gotAlias, wantAlias)
	}

	// 3. Speculative charges from cb1b9ResolveSubqueriesForNative (subqCharged)
	//    and cb1b9RewriteSmallCTEInnerJoinForGroupBy (inCharge) must be restored
	//    cleanly when the fused attempt declines later.
	smallTbl := newMemTable([]string{"k", "label"})
	smallTbl.rows = [][]query.Value{
		{query.Int64Value(1), query.StringValue("one")},
		{query.Int64Value(2), query.StringValue("two")},
	}
	const baselineUsed = int64(1234)
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{
			name: "subquery_charge_restored",
			sql: `SELECT k, id, rn FROM (
				SELECT k, id, ROW_NUMBER() OVER (ORDER BY k ASC) AS rn
				FROM (
					SELECT h.id AS k, COUNT(*) AS id
					FROM r2_base h
					WHERE h.id IN (SELECT k FROM r2_small)
					GROUP BY h.id
				) t
			) r WHERE rn <= 5`,
		},
		{
			name: "join_charge_restored",
			sql: `SELECT k, id, rn FROM (
				SELECT k, id, ROW_NUMBER() OVER (ORDER BY k ASC) AS rn
				FROM (
					SELECT h.id AS k, COUNT(*) AS id
					FROM r2_base h
					INNER JOIN r2_small b ON h.id = b.k
					GROUP BY h.id
				) t
			) r WHERE rn <= 5`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parsed, err := Parse(tc.sql)
			if err != nil {
				t.Fatalf("Parse(%s): %v", tc.name, err)
			}
			resolved, err := resolveSelectWithSearchPath(context.Background(), mgr, nil, parsed.(*SelectStmt))
			if err != nil {
				t.Fatalf("resolveSelect(%s): %v", tc.name, err)
			}
			opts := query.QueryOptions{MaxMemoryBytes: 2 << 20}
			ec := &extendedExecCtx{
				ctx:    context.Background(),
				mgr:    mgr,
				opts:   opts,
				budget: newMemBudget(opts),
				ctes:   map[string]*memTable{"r2_small": smallTbl},
			}
			ec.budget.used = baselineUsed
			winStmt := resolved.From.Subquery
			innerStmt := winStmt.From.Subquery
			rnHint := &rowNumberTopKHint{kind: windowTopKRowNumber, rnColName: "rn", rnColIdx: 2, maxRN: 5}
			rnIdx, winExpr, ok := cb1b9MatchSimpleWindowSelect(winStmt, rnHint)
			if !ok {
				t.Fatalf("expected match on %s winStmt", tc.name)
			}
			// Pass mismatched innerCTERename length to force decline AFTER
			// join rewrite / subquery resolution has charged ec.budget.
			_, handled, eErr := ec.cb1b9EvalNativeGroupByIntoTopK(
				innerStmt, nil, nil, winStmt.From.Alias, []string{"only_one"}, winStmt, winExpr, rnIdx, rnHint, nil, nil,
			)
			if eErr != nil || handled {
				t.Fatalf("%s: expected clean decline (handled=false, err=nil), got handled=%v err=%v", tc.name, handled, eErr)
			}
			if ec.budget.used != baselineUsed {
				t.Fatalf("%s: budget asymmetry after decline: got used=%d, want baseline=%d", tc.name, ec.budget.used, baselineUsed)
			}
		})
	}
}
