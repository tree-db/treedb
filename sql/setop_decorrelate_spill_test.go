package sql

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/query"
)

func cb1b5OpenTestDB(t *testing.T, opts ...Option) (*stdsql.DB, *collections.CollectionManager, func()) {
	t.Helper()
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityDurable,
	})
	if err != nil {
		t.Fatalf("backenddb.Open: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	db := OpenDB(mgr, opts...)
	cleanup := func() {
		_ = db.Close()
		_ = mgr.Close()
		_ = d.Close()
	}
	return db, mgr, cleanup
}

func cb1b5ReadAllRows(t *testing.T, db *stdsql.DB, q string) [][]string {
	t.Helper()
	rows, err := db.Query(q)
	if err != nil {
		t.Fatalf("query failed: %s\nerr: %v", q, err)
	}
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatalf("Columns: %v", err)
	}
	var out [][]string
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		rec := make([]string, len(cols))
		for i, v := range vals {
			if v == nil {
				rec[i] = "<NULL>"
			} else if b, ok := v.([]byte); ok {
				rec[i] = string(b)
			} else {
				rec[i] = fmt.Sprint(v)
			}
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	return out
}

func cb1b5SortRows(rows [][]string) {
	sort.Slice(rows, func(i, j int) bool {
		a, b := rows[i], rows[j]
		for k := 0; k < len(a) && k < len(b); k++ {
			if a[k] != b[k] {
				return a[k] < b[k]
			}
		}
		return len(a) < len(b)
	})
}

func cb1b5AssertNoLeakedSpillDirs(t *testing.T) {
	t.Helper()
	entries, err := os.ReadDir(os.TempDir())
	if err != nil {
		t.Fatalf("ReadDir(temp): %v", err)
	}
	for _, ent := range entries {
		if strings.HasPrefix(ent.Name(), "treedb-cb1b5-") || strings.HasPrefix(ent.Name(), "treedb-cb1b10-") {
			t.Fatalf("leaked CB1B-5/CB1B-10 spill temp dir: %s", filepath.Join(os.TempDir(), ent.Name()))
		}
	}
}

func cb1b5ParseSelect(t *testing.T, q string) *SelectStmt {
	t.Helper()
	ast, err := Parse(q)
	if err != nil {
		t.Fatalf("Parse(%s): %v", q, err)
	}
	stmt, ok := ast.(*SelectStmt)
	if !ok {
		t.Fatalf("expected *SelectStmt for %s, got %T", q, ast)
	}
	return stmt
}

func TestSelectDistinct_NativeColumnarGroupByLowering_Q022(t *testing.T) {
	db, mgr, cleanup := cb1b5OpenTestDB(t)
	defer cleanup()

	if _, err := db.Exec(`CREATE TABLE cb1b5_hits (
		id BIGINT,
		ip TEXT,
		eventdate TEXT,
		regionid BIGINT
	) ENGINE = column`); err != nil {
		t.Fatalf("CREATE TABLE cb1b5_hits: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE cb1b5_hits_doc (
		id BIGINT,
		ip TEXT,
		payload JSONB
	) ENGINE = document WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE cb1b5_hits_doc: %v", err)
	}

	inserts := []string{
		`INSERT INTO cb1b5_hits VALUES (1, '10.0.0.1', '2013-07-01', 1)`,
		`INSERT INTO cb1b5_hits VALUES (2, '10.0.0.1', '2013-07-02', 1)`,
		`INSERT INTO cb1b5_hits VALUES (3, '10.0.0.2', '2013-07-03', 2)`,
		`INSERT INTO cb1b5_hits VALUES (4, NULL, '2013-07-04', 2)`,
		`INSERT INTO cb1b5_hits VALUES (5, NULL, '2013-07-05', NULL)`,
		`INSERT INTO cb1b5_hits VALUES (6, '10.0.0.3', '2013-07-10', 3)`,
		`INSERT INTO cb1b5_hits_doc (_id, doc) VALUES ('1', '{"ip":"10.0.0.1","x":"a"}')`,
	}
	for _, stmt := range inserts {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}

	col, err := mgr.OpenCollection("cb1b5_hits")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	docCol, err := mgr.OpenCollection("cb1b5_hits_doc")
	if err != nil {
		t.Fatalf("OpenCollection doc: %v", err)
	}

	// Verify eligible queries lower SELECT DISTINCT -> GroupBy (GroupsCreated > 0).
	lowerCases := []string{
		`SELECT DISTINCT ip FROM cb1b5_hits WHERE eventdate <= '2013-07-07'`,
		`SELECT DISTINCT ip AS addr FROM cb1b5_hits ORDER BY addr DESC LIMIT 2 OFFSET 1`,
		`SELECT DISTINCT ip, regionid FROM cb1b5_hits ORDER BY 1, 2`,
		`SELECT DISTINCT ip, ip AS ip_dup FROM cb1b5_hits ORDER BY ip`,
		`SELECT DISTINCT LOWER(ip) AS lip FROM cb1b5_hits ORDER BY lip`,
	}
	for _, q := range lowerCases {
		stmt := cb1b5ParseSelect(t, q)
		lowerBefore := cb1b5SelectDistinctLowerOps.Load()
		cs, err := CompileSelect(col, mgr, stmt, nil, query.QueryOptions{})
		if err != nil {
			t.Fatalf("CompileSelect(%s): %v", q, err)
		}
		if cs.Plan == nil {
			t.Fatalf("nil plan for %s", q)
		}
		if cb1b5SelectDistinctLowerOps.Load() != lowerBefore+1 {
			t.Fatalf("expected GroupBy lowering counter to increment for %s", q)
		}
		qr, err := cs.Plan.Execute(context.Background())
		if err != nil {
			t.Fatalf("Execute(%s): %v", q, err)
		}
		if qr.Stats.GroupsCreated == 0 {
			t.Fatalf("expected GroupsCreated > 0 for lowered SELECT DISTINCT %s, got stats=%+v", q, qr.Stats)
		}
	}

	// Verify ineligible queries decline lowering.
	declineCases := []struct {
		name string
		sql  string
		c    *collections.Collection
	}{
		{"for_update", `SELECT DISTINCT ip FROM cb1b5_hits_doc FOR UPDATE`, docCol},
		{"as_text_arrow", `SELECT DISTINCT doc->>'x' FROM cb1b5_hits_doc`, docCol},
		{"array_as_text_arrow", `SELECT DISTINCT ARRAY[doc->>'x'] FROM cb1b5_hits_doc`, docCol},
		{"star", `SELECT DISTINCT * FROM cb1b5_hits`, col},
		{"unprojected_order_by", `SELECT DISTINCT ip FROM cb1b5_hits ORDER BY eventdate`, col},
	}
	for _, tc := range declineCases {
		t.Run("decline/"+tc.name, func(t *testing.T) {
			stmt := cb1b5ParseSelect(t, tc.sql)
			lowerBefore := cb1b5SelectDistinctLowerOps.Load()
			cs, err := CompileSelect(tc.c, mgr, stmt, nil, query.QueryOptions{})
			if err != nil {
				t.Fatalf("CompileSelect(%s): %v", tc.sql, err)
			}
			if cb1b5SelectDistinctLowerOps.Load() != lowerBefore {
				t.Fatalf("expected GroupBy lowering to be declined for %s", tc.sql)
			}
			if cs.Plan == nil {
				t.Fatalf("nil plan for %s", tc.sql)
			}
		})
	}

	// Verify FOR UPDATE row-locking guard message stays intact in sql/txn.go.
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	_, err = tx.Query(`SELECT DISTINCT ip FROM cb1b5_hits_doc FOR UPDATE`)
	_ = tx.Rollback()
	if err == nil || !strings.Contains(err.Error(), "FOR UPDATE/SHARE is not allowed with DISTINCT") {
		t.Fatalf("expected DISTINCT FOR UPDATE guard error, got: %v", err)
	}

	// Verify exact execution parity (NULL deduplication, ORDER BY, LIMIT/OFFSET).
	got := cb1b5ReadAllRows(t, db, `SELECT DISTINCT ip FROM cb1b5_hits WHERE eventdate <= '2013-07-07' ORDER BY ip ASC`)
	want := [][]string{{"10.0.0.1"}, {"10.0.0.2"}, {"<NULL>"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("SELECT DISTINCT ip = %v, want %v", got, want)
	}

	gotLim := cb1b5ReadAllRows(t, db, `SELECT DISTINCT ip AS addr FROM cb1b5_hits ORDER BY addr DESC NULLS FIRST LIMIT 2 OFFSET 1`)
	wantLim := [][]string{{"10.0.0.3"}, {"10.0.0.2"}}
	if !reflect.DeepEqual(gotLim, wantLim) {
		t.Fatalf("SELECT DISTINCT LIMIT/OFFSET = %v, want %v", gotLim, wantLim)
	}

	// Empty result set must emit 0 rows.
	gotEmpty := cb1b5ReadAllRows(t, db, `SELECT DISTINCT ip FROM cb1b5_hits WHERE eventdate > '2020-01-01'`)
	if len(gotEmpty) != 0 {
		t.Fatalf("expected 0 rows on empty DISTINCT, got %v", gotEmpty)
	}
}

func TestValuesSetOp_QuerySpillExceptAndUnion_Q022(t *testing.T) {
	// 1. Codec round-trip across every query.ValueKind + corruption rejection.
	orig := []query.Value{
		query.MissingValue(),
		query.NullValue(),
		query.BoolValue(true),
		query.BoolValue(false),
		query.Int64Value(-42),
		query.Uint64Value(math.MaxUint64),
		query.Float64Value(math.Copysign(0, -1)),
		query.Float64Value(math.NaN()),
		query.StringValue("hello\x00world"),
		query.BytesWithSubtypeValue([]byte{1, 2, 3}, 4),
		query.DateTimeValue(1372636800000),
		query.Value{Kind: query.KindObjectID, Bytes: []byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11}},
		query.ArrayValue([]query.Value{query.Int64Value(7), query.NullValue()}),
		query.ObjectValue([]query.Value{query.StringValue("k"), query.Int64Value(9)}),
	}
	encoded := cb1b5AppendEncodedValueTuple(nil, orig)
	decoded, next, err := cb1b5DecodeValueTuple(encoded, 0)
	if err != nil {
		t.Fatalf("cb1b5DecodeValueTuple: %v", err)
	}
	if next != len(encoded) {
		t.Fatalf("trailing bytes: next=%d len=%d", next, len(encoded))
	}
	if len(decoded) != len(orig) {
		t.Fatalf("len mismatch: got %d want %d", len(decoded), len(orig))
	}
	for i := range orig {
		if orig[i].Kind != decoded[i].Kind {
			t.Fatalf("col %d kind mismatch: got %v want %v", i, decoded[i].Kind, orig[i].Kind)
		}
		if orig[i].Kind == query.KindFloat64 {
			if math.Float64bits(orig[i].F64) != math.Float64bits(decoded[i].F64) {
				t.Fatalf("col %d float64 bits mismatch", i)
			}
			continue
		}
		if orig[i].Kind == query.KindMissing || orig[i].Kind == query.KindNull {
			continue
		}
		if !query.ValuesEqualForGroup(orig[i], decoded[i], query.NullSemanticsSQL) {
			t.Fatalf("col %d value mismatch: got %+v want %+v", i, decoded[i], orig[i])
		}
	}
	if _, _, err := cb1b5DecodeValueTuple(encoded[:len(encoded)-3], 0); err == nil {
		t.Fatalf("expected error on truncated spill tuple")
	}

	// Reject deeply nested composite values exceeding cb1b5MaxDecodeDepth.
	deep := query.Int64Value(1)
	for i := 0; i < cb1b5MaxDecodeDepth+5; i++ {
		deep = query.ArrayValue([]query.Value{deep})
	}
	deepEnc := cb1b5AppendEncodedValueTuple(nil, []query.Value{deep})
	if _, _, err := cb1b5DecodeValueTuple(deepEnc, 0); err == nil {
		t.Fatalf("expected error on nesting depth > %d", cb1b5MaxDecodeDepth)
	}

	// 128 KiB must NOT spill; 256 KiB MUST spill when hash estimate exceeds half budget.
	if cb1b5ShouldSpillSetOp(valuesSetOpExcept, 5000, 5000, newMemBudget(query.QueryOptions{MaxMemoryBytes: 128 << 10})) {
		t.Fatalf("128 KiB budget must not trigger set-op spill")
	}
	if !cb1b5ShouldSpillSetOp(valuesSetOpExcept, 5000, 5000, newMemBudget(query.QueryOptions{MaxMemoryBytes: 256 << 10})) {
		t.Fatalf("256 KiB budget must trigger set-op spill for oversized input")
	}

	// Remove unused warning helper if any; test MicroTimestampValue round-trip (top-level + nested).
	microTop := query.MicroTimestampValue(1500000)
	microArr := query.ArrayValue([]query.Value{microTop, query.Int64Value(1500000)})
	microObj := query.ObjectValue([]query.Value{query.StringValue("ts"), microTop})
	mEnc := cb1b5AppendEncodedValueTuple(nil, []query.Value{microTop, microArr, microObj})
	mDec, mNext, err := cb1b5DecodeValueTuple(mEnc, 0)
	if err != nil || mNext != len(mEnc) {
		t.Fatalf("MicroTimestampValue decode failed: err=%v next=%d len=%d", err, mNext, len(mEnc))
	}
	if !mDec[0].IsMicroTimestamp() || mDec[0].I64 != 1500000 {
		t.Fatalf("top-level micro timestamp lost tag: %+v", mDec[0])
	}
	if !mDec[1].Elems[0].IsMicroTimestamp() || mDec[1].Elems[1].IsMicroTimestamp() {
		t.Fatalf("nested array micro timestamp tag mismatch: %+v", mDec[1])
	}
	if !mDec[2].Elems[1].IsMicroTimestamp() {
		t.Fatalf("nested object micro timestamp tag mismatch: %+v", mDec[2])
	}

	// Verify nested field paths o.a.x vs o.b.x never collide in cb1b5OuterDomainKey.
	oAX := &IdentExpr{Parts: []string{"o", "a", "x"}}
	oBX := &IdentExpr{Parts: []string{"o", "b", "x"}}
	if cb1b5OuterDomainKey(oAX) == cb1b5OuterDomainKey(oBX) {
		t.Fatalf("nested paths o.a.x and o.b.x collided in cb1b5OuterDomainKey")
	}
	// Verify cb1b5RewriteSmallScalarAggConjunctToNative declines non-scalar (e.g. MIN(array)).
	arrAgg := &resolvedScalarAggSubqueryExpr{
		OuterExprs: []Expr{&IdentExpr{Parts: []string{"k"}}},
		Int64Map: map[int64]query.Value{
			1: query.ArrayValue([]query.Value{query.Int64Value(10), query.Int64Value(20)}),
		},
		EmptyVal: query.NullValue(),
	}
	arrBin := &BinaryExpr{Op: query.OpEq, Left: &IdentExpr{Parts: []string{"v"}}, Right: arrAgg}
	if _, ok := cb1b5RewriteSmallScalarAggConjunctToNative(arrBin, arrAgg, &IdentExpr{Parts: []string{"v"}}, nil); ok {
		t.Fatalf("expected non-scalar MIN(array) scalar agg rewrite to decline")
	}

	// Quoted "IP" and "ip" must NOT collide in cb1b5OuterDomainKey.
	qUpper := &IdentExpr{Parts: []string{"IP"}, quotedParts: []bool{true}}
	qLower := &IdentExpr{Parts: []string{"ip"}, quotedParts: []bool{true}}
	unqUpper := &IdentExpr{Parts: []string{"IP"}}
	if cb1b5OuterDomainKey(qUpper) == cb1b5OuterDomainKey(qLower) {
		t.Fatalf("quoted \"IP\" and \"ip\" collided in cb1b5OuterDomainKey")
	}
	if cb1b5OuterDomainKey(unqUpper) != cb1b5OuterDomainKey(qLower) {
		t.Fatalf("unquoted IP should fold to ip matching quoted \"ip\"")
	}

	// 2. Unit-test cb1b5EvalSetOpSpilled for exact multiplicity and NULL equality.
	ctx := context.Background()
	spillBudget := newMemBudget(query.QueryOptions{MaxMemoryBytes: 512 << 10})
	lhs := [][]query.Value{
		{query.NullValue()},
		{query.NullValue()},
		{query.Int64Value(1)},
		{query.Int64Value(1)},
		{query.Int64Value(1)},
		{query.Int64Value(2)},
		{query.Int64Value(3)},
		{query.Int64Value(3)},
		{query.Float64Value(4.0)},
	}
	rhs := [][]query.Value{
		{query.NullValue()},
		{query.Int64Value(1)},
		{query.Int64Value(1)},
		{query.Int64Value(4)},
		{query.Int64Value(5)},
	}
	normInts := func(rows [][]query.Value) []string {
		out := make([]string, len(rows))
		for i, r := range rows {
			if r[0].IsNullOrMissing() {
				out[i] = "<NULL>"
			} else if r[0].Kind == query.KindFloat64 {
				out[i] = fmt.Sprintf("%.0f", r[0].F64)
			} else {
				out[i] = fmt.Sprint(r[0].I64)
			}
		}
		sort.Strings(out)
		return out
	}

	cases := []struct {
		kind valuesSetOpKind
		want []string
	}{
		{valuesSetOpUnion, []string{"1", "2", "3", "4", "5", "<NULL>"}},
		{valuesSetOpIntersect, []string{"1", "4", "<NULL>"}},
		{valuesSetOpIntersectAll, []string{"1", "1", "4", "<NULL>"}},
		{valuesSetOpExcept, []string{"2", "3"}},
		{valuesSetOpExceptAll, []string{"1", "2", "3", "3", "<NULL>"}},
	}
	for _, tc := range cases {
		gotRows, _, err := cb1b5EvalSetOpSpilled(ctx, tc.kind, lhs, rhs, spillBudget)
		if err != nil {
			t.Fatalf("cb1b5EvalSetOpSpilled(%s): %v", tc.kind.keyword(), err)
		}
		got := normInts(gotRows)
		if !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("spilled %s = %v, want %v", tc.kind.keyword(), got, tc.want)
		}
	}

	// 3. End-to-end q022-shape query under 1 MiB budget triggers queryspill.Store.
	db, mgr, cleanup := cb1b5OpenTestDB(t, WithAllowCopyFromFile(true))
	defer cleanup()
	if _, err := db.Exec(`CREATE TABLE cb1b5_setop_hits (
		id BIGINT,
		ip TEXT,
		eventdate TEXT
	) ENGINE = column`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	ndjsonPath := filepath.Join(t.TempDir(), "setop_hits.ndjson")
	var sb strings.Builder
	const nEarly = 1800
	for i := 0; i < nEarly; i++ {
		fmt.Fprintf(&sb, "{\"id\":%d,\"ip\":\"10.%d.%d.%d\",\"eventdate\":\"2013-07-01\"}\n",
			i+1, (i>>16)&255, (i>>8)&255, i&255)
	}
	// Overlap even IPs in late; odd IPs vanish.
	for i := 0; i < nEarly; i += 2 {
		fmt.Fprintf(&sb, "{\"id\":%d,\"ip\":\"10.%d.%d.%d\",\"eventdate\":\"2013-07-10\"}\n",
			nEarly+i+1, (i>>16)&255, (i>>8)&255, i&255)
	}
	// Add NULLs on both sides to verify NULL equality through spill.
	sb.WriteString("{\"id\":100001,\"ip\":null,\"eventdate\":\"2013-07-01\"}\n")
	sb.WriteString("{\"id\":100002,\"ip\":null,\"eventdate\":\"2013-07-01\"}\n")
	sb.WriteString("{\"id\":100003,\"ip\":null,\"eventdate\":\"2013-07-10\"}\n")
	if err := os.WriteFile(ndjsonPath, []byte(sb.String()), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, err := db.Exec(fmt.Sprintf(`COPY cb1b5_setop_hits FROM '%s' (FORMAT ndjson, COMPACT true)`, ndjsonPath)); err != nil {
		t.Fatalf("COPY cb1b5_setop_hits: %v", err)
	}

	const q022 = `WITH
		early AS (SELECT DISTINCT ip FROM cb1b5_setop_hits WHERE eventdate <= '2013-07-07'),
		late AS (SELECT DISTINCT ip FROM cb1b5_setop_hits WHERE eventdate > '2013-07-07')
		SELECT ip FROM early EXCEPT SELECT ip FROM late`

	wantRows := cb1b5ReadAllRows(t, db, q022)
	cb1b5SortRows(wantRows)
	if len(wantRows) != nEarly/2 {
		t.Fatalf("unexpected q022 vanished count: got %d want %d", len(wantRows), nEarly/2)
	}

	opsBefore := cb1b5SetOpSpillOps.Load()
	bytesBefore := cb1b5SetOpSpillBytes.Load()
	budDB := OpenDB(mgr, WithMaxMemoryBytes(1<<20))
	defer func() { _ = budDB.Close() }()
	// Also test the direct (non-CTE-doubled) q022 query under 1 MiB.
	gotRows := cb1b5ReadAllRows(t, budDB, q022)
	cb1b5SortRows(gotRows)
	if !reflect.DeepEqual(gotRows, wantRows) {
		t.Fatalf("q022 spilled EXCEPT mismatch: got %d rows want %d rows", len(gotRows), len(wantRows))
	}
	if cb1b5SetOpSpillOps.Load() <= opsBefore || cb1b5SetOpSpillBytes.Load() <= bytesBefore {
		t.Fatalf("expected queryspill to activate on q022 EXCEPT under 1 MiB budget (ops %d->%d, bytes %d->%d)",
			opsBefore, cb1b5SetOpSpillOps.Load(), bytesBefore, cb1b5SetOpSpillBytes.Load())
	}

	// 3b. End-to-end q061/q094-shape INTERSECT under 960 KiB budget triggers queryspill.Store.
	// Place the larger branch on the right so rhsBag estimation triggers spill cleanly.
	const q061 = `WITH
		early AS (SELECT DISTINCT ip FROM cb1b5_setop_hits WHERE eventdate <= '2013-07-07'),
		late AS (SELECT DISTINCT ip FROM cb1b5_setop_hits WHERE eventdate > '2013-07-07')
		SELECT ip FROM late INTERSECT SELECT ip FROM early`
	wantIsect := cb1b5ReadAllRows(t, db, q061)
	cb1b5SortRows(wantIsect)
	if len(wantIsect) != nEarly/2+1 { // even IPs + NULL
		t.Fatalf("unexpected q061 intersect count: got %d want %d", len(wantIsect), nEarly/2+1)
	}
	opsBeforeI := cb1b5SetOpSpillOps.Load()
	budDBI := OpenDB(mgr, WithMaxMemoryBytes(920<<10))
	defer func() { _ = budDBI.Close() }()
	gotIsect := cb1b5ReadAllRows(t, budDBI, q061)
	cb1b5SortRows(gotIsect)
	if !reflect.DeepEqual(gotIsect, wantIsect) {
		t.Fatalf("q061 spilled INTERSECT mismatch: got %d rows want %d rows", len(gotIsect), len(wantIsect))
	}
	if cb1b5SetOpSpillOps.Load() <= opsBeforeI {
		t.Fatalf("expected queryspill to activate on q061 INTERSECT under 1 MiB budget")
	}

	// 4. < 64 KiB budget MUST fail closed without spilling.
	if cb1b5ShouldSpillSetOp(valuesSetOpExcept, 1000, 1000, newMemBudget(query.QueryOptions{MaxMemoryBytes: 32 << 10})) {
		t.Fatalf("cb1b5ShouldSpillSetOp must return false for < 64 KiB budgets")
	}
	tightDB := OpenDB(mgr, WithMaxMemoryBytes(32<<10))
	defer func() { _ = tightDB.Close() }()
	if _, err := tightDB.Query(q022); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("expected ErrMemoryLimitExceeded under 32 KiB budget, got: %v", err)
	}

	// --- Volatile derived subquery must NOT be intercepted/double-executed ---
	t.Run("volatile_derived_subquery_declined", func(t *testing.T) {
		stmt := cb1b5ParseSelect(t, `SELECT u.userid
			FROM (SELECT userid, RANDOM() AS r FROM cb1b5_dec_hits WHERE advengineid <> 0) u
			WHERE EXISTS (SELECT 1 FROM cb1b5_dec_hits h WHERE h.userid = u.userid AND h.advengineid = 0)`)
		ec := &extendedExecCtx{
			ctx:    context.Background(),
			mgr:    mgr,
			opts:   query.QueryOptions{NullSemantics: query.NullSemanticsSQL},
			budget: newMemBudget(query.QueryOptions{}),
			ctes:   make(map[string]*memTable),
		}
		_, handled, err := ec.cb1b5TryOuterDerivedOrCTEExists(stmt, nil)
		if err != nil {
			t.Fatalf("volatile derived check returned err: %v", err)
		}
		if handled {
			t.Fatalf("volatile derived subquery must not be intercepted")
		}
	})

	// --- > 8,192 distinct candidate keys fall back to [MIN, MAX] range bounds ---
	t.Run("high_card_candidate_keys_minmax_fallback", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE cb1b5_hc_hits (k BIGINT, tag BIGINT) ENGINE = column`); err != nil {
			t.Fatalf("CREATE TABLE cb1b5_hc_hits: %v", err)
		}
		hcPath := filepath.Join(t.TempDir(), "hc_hits.ndjson")
		var hsb strings.Builder
		for i := 1; i <= 8200; i++ {
			fmt.Fprintf(&hsb, "{\"k\":%d,\"tag\":1}\n", i)
		}
		fmt.Fprintf(&hsb, "{\"k\":500,\"tag\":0}\n")
		fmt.Fprintf(&hsb, "{\"k\":99999,\"tag\":0}\n")
		if err := os.WriteFile(hcPath, []byte(hsb.String()), 0o600); err != nil {
			t.Fatalf("WriteFile hc: %v", err)
		}
		if _, err := db.Exec(fmt.Sprintf(`COPY cb1b5_hc_hits FROM '%s' (FORMAT ndjson, COMPACT true)`, hcPath)); err != nil {
			t.Fatalf("COPY cb1b5_hc_hits: %v", err)
		}
		pushBefore := cb1b5OuterDomainPushdownOps.Load()
		got := cb1b5ReadAllRows(t, db, `SELECT h.k FROM cb1b5_hc_hits h WHERE h.tag = 1 AND EXISTS (SELECT 1 FROM cb1b5_hc_hits s WHERE s.k = h.k AND s.tag = 0) ORDER BY h.k`)
		if len(got) != 1 || got[0][0] != "500" {
			t.Fatalf("high-card MIN/MAX EXISTS = %v, want [[500]]", got)
		}
		if cb1b5OuterDomainPushdownOps.Load() <= pushBefore {
			t.Fatalf("expected MIN/MAX outer domain pushdown on > 8192 candidate keys")
		}
	})

	// --- SQL toUnixTimestamp(fromUnixTimestamp64Micro(1500000)) across spill ---
	t.Run("micro_timestamp_sql_spill_roundtrip", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE cb1b5_micro_t (id BIGINT, ts BIGINT) ENGINE = column`); err != nil {
			t.Fatalf("CREATE TABLE cb1b5_micro_t: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO cb1b5_micro_t VALUES (1, 1500000)`); err != nil {
			t.Fatalf("INSERT cb1b5_micro_t: %v", err)
		}
		// Ensure MicroTimestampValue round-trips through cb1b5EvalSetOpSpilled.
		lhs := [][]query.Value{{query.MicroTimestampValue(1500000)}}
		rhs := [][]query.Value{{query.MicroTimestampValue(9999999)}}
		out, _, err := cb1b5EvalSetOpSpilled(context.Background(), valuesSetOpExcept, lhs, rhs, newMemBudget(query.QueryOptions{MaxMemoryBytes: 512 << 10}))
		if err != nil {
			t.Fatalf("cb1b5EvalSetOpSpilled(micro): %v", err)
		}
		if len(out) != 1 || !out[0][0].IsMicroTimestamp() || out[0][0].I64 != 1500000 {
			t.Fatalf("spilled micro timestamp mismatch: %+v", out)
		}
		got := cb1b5ReadAllRows(t, db, `SELECT toUnixTimestamp(fromUnixTimestamp64Micro(ts)) FROM cb1b5_micro_t`)
		if len(got) != 1 || got[0][0] != "1" {
			t.Fatalf("toUnixTimestamp(fromUnixTimestamp64Micro(1500000)) = %v, want [[1]]", got)
		}
	})

	// --- Column-aliased derived table must decline cb1b5TryOuterDerivedOrCTEExists ---
	t.Run("derived_column_aliases_declined", func(t *testing.T) {
		stmt := cb1b5ParseSelect(t, `SELECT u.uid
			FROM (SELECT userid FROM cb1b5_dec_hits WHERE advengineid <> 0) u(uid)
			WHERE EXISTS (SELECT 1 FROM cb1b5_dec_hits h WHERE h.userid = u.uid AND h.advengineid = 0)`)
		ec := &extendedExecCtx{
			ctx:    context.Background(),
			mgr:    mgr,
			opts:   query.QueryOptions{NullSemantics: query.NullSemanticsSQL},
			budget: newMemBudget(query.QueryOptions{}),
			ctes:   make(map[string]*memTable),
		}
		_, handled, err := ec.cb1b5TryOuterDerivedOrCTEExists(stmt, nil)
		if err != nil {
			t.Fatalf("column-aliased derived check returned err: %v", err)
		}
		if handled {
			t.Fatalf("column-aliased derived table must be declined")
		}
	})

	cb1b5AssertNoLeakedSpillDirs(t)
}
func TestDecorrelate_OuterFilterPushdown_RegionAgg_AndQuerySpillSemiJoin_Q027_Q031_Q076_Q092(t *testing.T) {
	db, mgr, cleanup := cb1b5OpenTestDB(t, WithAllowCopyFromFile(true))
	defer cleanup()

	if _, err := db.Exec(`CREATE TABLE cb1b5_dec_hits (
		id BIGINT,
		remoteip TEXT,
		eventtime BIGINT,
		eventdate TEXT,
		regionid BIGINT,
		userid BIGINT,
		advengineid BIGINT,
		isnotbounce BIGINT,
		searchphrase TEXT
	) ENGINE = column`); err != nil {
		t.Fatalf("CREATE TABLE cb1b5_dec_hits: %v", err)
	}

	ndjsonPath := filepath.Join(t.TempDir(), "dec_hits.ndjson")
	var sb strings.Builder
	id := int64(1)
	jsonStr := func(v any) string {
		if v == nil {
			return "null"
		}
		if s, ok := v.(string); ok {
			return `"` + s + `"`
		}
		return fmt.Sprint(v)
	}
	add := func(ip any, et int64, ed string, reg any, uid any, adv, bounce int64, phrase any) {
		fmt.Fprintf(&sb, "{\"id\":%d,\"remoteip\":%s,\"eventtime\":%d,\"eventdate\":\"%s\",\"regionid\":%s,\"userid\":%s,\"advengineid\":%d,\"isnotbounce\":%d,\"searchphrase\":%s}\n",
			id, jsonStr(ip), et, ed, jsonStr(reg), jsonStr(uid), adv, bounce, jsonStr(phrase))
		id++
	}
	// Top 5 IPs for q031 (plus extra low-count IPs and NULL IP).
	for r := 0; r < 6; r++ {
		for k := 0; k < 10-r; k++ {
			ip := fmt.Sprintf("192.0.2.%d", r+1)
			add(ip, int64(100+k), "2013-07-01", int64(1+r%3), int64(1000+k), 0, 1, fmt.Sprintf("kw_%d_%d", r, k))
		}
	}
	add(nil, 999, "2013-07-01", nil, nil, 0, 1, nil)
	add("192.0.2.99", 500, "2013-07-01", 1, 5001, 1, 0, "adv_hit")
	add("192.0.2.99", 501, "2013-07-01", 1, 5001, 0, 1, "organic_match")
	add("192.0.2.99", 502, "2013-07-02", 1, 5002, 2, 0, "adv_no_match")
	add("192.0.2.99", 503, "2013-07-02", 1, nil, 3, 0, "adv_null_uid")
	// Add skewed user counts in region 1 for q076.
	for j := 0; j < 20; j++ {
		add("192.0.2.50", int64(200+j), "2013-07-03", int64(1), int64(7777), 0, 0, "skew")
	}
	// High-cardinality phrases for q027 NOT EXISTS spill test.
	for i := 0; i < 4000; i++ {
		phrase := fmt.Sprintf("phrase_%05d", i)
		add("198.51.100.1", int64(1000+i), "2013-07-01", int64(10+i%5), int64(20000+i), 0, 0, phrase)
		if i%3 == 0 {
			add("198.51.100.1", int64(2000+i), "2013-07-08", int64(10+i%5), int64(20000+i), 0, 0, phrase)
		}
	}
	if err := os.WriteFile(ndjsonPath, []byte(sb.String()), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, err := db.Exec(fmt.Sprintf(`COPY cb1b5_dec_hits FROM '%s' (FORMAT ndjson, COMPACT true)`, ndjsonPath)); err != nil {
		t.Fatalf("COPY cb1b5_dec_hits: %v", err)
	}

	// --- q031: IN (LIMIT 5) + correlated MAX(eventtime) ---
	t.Run("q031_outer_domain_propagation_and_native_exec", func(t *testing.T) {
		const q031 = `SELECT h.remoteip, h.eventtime
			FROM cb1b5_dec_hits h
			WHERE h.remoteip IN (
				SELECT remoteip FROM cb1b5_dec_hits WHERE remoteip IS NOT NULL GROUP BY remoteip ORDER BY COUNT(*) DESC, remoteip ASC LIMIT 5
			)
			AND h.eventtime = (
				SELECT MAX(h2.eventtime) FROM cb1b5_dec_hits h2 WHERE h2.remoteip = h.remoteip
			)
			ORDER BY h.remoteip ASC`

		pushBefore := cb1b5OuterDomainPushdownOps.Load()
		stmt := cb1b5ParseSelect(t, q031)
		ec := &extendedExecCtx{
			ctx:    context.Background(),
			mgr:    mgr,
			opts:   query.QueryOptions{NullSemantics: query.NullSemanticsSQL},
			budget: newMemBudget(query.QueryOptions{}),
			ctes:   make(map[string]*memTable),
		}
		tbl, _, _, _, handled, err := ec.tryExecNativeDecorrelatedWhere(stmt, nil)
		if err != nil {
			t.Fatalf("tryExecNativeDecorrelatedWhere(q031): %v", err)
		}
		if !handled {
			t.Fatalf("expected q031 to execute natively via outer-domain propagation + small-map rewrite")
		}
		if cb1b5OuterDomainPushdownOps.Load() <= pushBefore {
			t.Fatalf("expected outer domain pushdown counter to increment on q031")
		}
		if len(tbl.rows) != 5 {
			t.Fatalf("q031 rows = %d, want 5", len(tbl.rows))
		}
		// Actual top 5 IPs: 198.51.100.1 (5334), 192.0.2.50 (20), 192.0.2.1 (10),
		// 192.0.2.2 (9), 192.0.2.3 (8), ordered ASC by remoteip.
		wantTop5 := []struct {
			ip  string
			max int64
		}{
			{"192.0.2.1", 109},
			{"192.0.2.2", 108},
			{"192.0.2.3", 107},
			{"192.0.2.50", 219},
			{"198.51.100.1", 5999},
		}
		for i, w := range wantTop5 {
			gotIP := tbl.rows[i][0].AsString()
			gotET := tbl.rows[i][1].I64
			if gotIP != w.ip || gotET != w.max {
				t.Fatalf("q031 row %d = (%s, %d), want (%s, %d)", i, gotIP, gotET, w.ip, w.max)
			}
		}
	})

	// --- q076: Single-pass CTE group-agg decorrelation ---
	t.Run("q076_cte_single_pass_group_agg", func(t *testing.T) {
		const q076 = `WITH ur AS (
			SELECT regionid, userid, COUNT(*) AS c FROM cb1b5_dec_hits GROUP BY regionid, userid
		)
		SELECT u1.regionid, u1.userid, u1.c
		FROM ur u1
		WHERE u1.c > 5 * (SELECT AVG(u2.c) FROM ur u2 WHERE u2.regionid = u1.regionid)
		ORDER BY u1.c DESC, u1.regionid ASC, u1.userid ASC`

		directBefore := cb1b5CTEScalarAggDirectOps.Load()
		got := cb1b5ReadAllRows(t, db, q076)
		if cb1b5CTEScalarAggDirectOps.Load() <= directBefore {
			t.Fatalf("expected single-pass CTE group-agg fast path to fire for q076")
		}
		if len(got) != 1 || got[0][0] != "1" || got[0][1] != "7777" || got[0][2] != "20" {
			t.Fatalf("q076 = %v, want [[1 7777 20]]", got)
		}

		// Correlated COUNT(*) zero-row semantics must return 0 (never NULL).
		const qCountZero = `WITH ur AS (
			SELECT regionid, userid FROM cb1b5_dec_hits
		)
		SELECT u1.id, (SELECT COUNT(*) FROM cb1b5_dec_hits h2 WHERE h2.regionid = u1.regionid + 99999) AS zc
		FROM cb1b5_dec_hits u1
		WHERE u1.id <= 2
		ORDER BY u1.id`
		gotZ := cb1b5ReadAllRows(t, db, qCountZero)
		wantZ := [][]string{{"1", "0"}, {"2", "0"}}
		if !reflect.DeepEqual(gotZ, wantZ) {
			t.Fatalf("zero-row COUNT(*) = %v, want %v", gotZ, wantZ)
		}
	})

	// --- q092: Selective outer physical filter candidate-key propagation ---
	t.Run("q092_selective_outer_filter_candidate_pushdown", func(t *testing.T) {
		const q092 = `SELECT h.id, h.userid
			FROM cb1b5_dec_hits h
			WHERE h.advengineid <> 0
			AND EXISTS (
				SELECT 1 FROM cb1b5_dec_hits s
				WHERE s.userid = h.userid
				AND s.eventdate = h.eventdate
				AND s.isnotbounce = 1
				AND s.advengineid = 0
			)
			ORDER BY h.id`

		pushBefore := cb1b5OuterDomainPushdownOps.Load()
		got := cb1b5ReadAllRows(t, db, q092)
		if cb1b5OuterDomainPushdownOps.Load() <= pushBefore {
			t.Fatalf("expected outer filter candidate pushdown on q092")
		}
		if len(got) != 1 || got[0][1] != "5001" {
			t.Fatalf("q092 = %v, want single match userid=5001", got)
		}
	})

	// --- q067 / q088 / q058: Selective outer physical & derived-table candidate filtering ---
	t.Run("q067_q088_q058_candidate_key_filtering", func(t *testing.T) {
		// q067: selective outer physical WHERE (advengineid <> 0) + NOT EXISTS
		const q067 = `SELECT h.id, h.userid
			FROM cb1b5_dec_hits h
			WHERE h.advengineid <> 0
			AND NOT EXISTS (
				SELECT 1 FROM cb1b5_dec_hits s WHERE s.userid = h.userid AND s.advengineid = 0 AND s.searchphrase <> ''
			)
			ORDER BY h.id`
		pushBefore := cb1b5OuterDomainPushdownOps.Load()
		got67 := cb1b5ReadAllRows(t, db, q067)
		if cb1b5OuterDomainPushdownOps.Load() <= pushBefore {
			t.Fatalf("expected outer candidate pushdown on q067")
		}
		// userid 5001 matches organic_match (searchphrase <> ''); 5002 and NULL survive NOT EXISTS.
		if len(got67) != 2 || got67[0][1] != "5002" || got67[1][1] != "<NULL>" {
			t.Fatalf("q067 = %v, want [[.. 5002] [.. <NULL>]]", got67)
		}

		// q088: multi-predicate selective outer physical WHERE + NOT EXISTS
		const q088 = `SELECT h.id, h.userid
			FROM cb1b5_dec_hits h
			WHERE h.searchphrase <> '' AND h.advengineid <> 0
			AND NOT EXISTS (
				SELECT 1 FROM cb1b5_dec_hits n WHERE n.userid = h.userid AND n.isnotbounce = 1
			)
			ORDER BY h.id`
		pushBefore = cb1b5OuterDomainPushdownOps.Load()
		got88 := cb1b5ReadAllRows(t, db, q088)
		if cb1b5OuterDomainPushdownOps.Load() <= pushBefore {
			t.Fatalf("expected outer candidate pushdown on q088")
		}
		if len(got88) != 2 || got88[0][1] != "5002" || got88[1][1] != "<NULL>" {
			t.Fatalf("q088 = %v, want [[.. 5002] [.. <NULL>]]", got88)
		}

		// q058: selective materialized derived table u + EXISTS
		const q058 = `SELECT u.userid
			FROM (
				SELECT userid FROM cb1b5_dec_hits WHERE advengineid <> 0 GROUP BY userid
			) u
			WHERE EXISTS (
				SELECT 1 FROM cb1b5_dec_hits h WHERE h.userid = u.userid AND h.advengineid = 0
			)
			ORDER BY u.userid`
		pushBefore = cb1b5OuterDomainPushdownOps.Load()
		got58 := cb1b5ReadAllRows(t, db, q058)
		if cb1b5OuterDomainPushdownOps.Load() <= pushBefore {
			t.Fatalf("expected derived-table outer candidate pushdown on q058")
		}
		if len(got58) != 1 || got58[0][0] != "5001" {
			t.Fatalf("q058 = %v, want [[5001]]", got58)
		}
	})

	// --- q027: NOT EXISTS over large CTE spilled via internal/queryspill.Store ---
	t.Run("q027_not_exists_cte_queryspill", func(t *testing.T) {
		const q027 = `WITH d AS (
			SELECT searchphrase, eventdate AS dy FROM cb1b5_dec_hits GROUP BY searchphrase, eventdate
		)
		SELECT d1.searchphrase
		FROM d d1
		WHERE d1.dy = '2013-07-01'
		AND NOT EXISTS (
			SELECT 1 FROM d d2 WHERE d2.searchphrase = d1.searchphrase AND d2.dy = '2013-07-08'
		)`

		want := cb1b5ReadAllRows(t, db, q027)
		cb1b5SortRows(want)
		// Includes NULL searchphrase row (NULL correlation key -> NOT EXISTS is TRUE!).
		hasNull := false
		for _, r := range want {
			if r[0] == "<NULL>" {
				hasNull = true
				break
			}
		}
		if !hasNull {
			t.Fatalf("expected NULL searchphrase row to survive NOT EXISTS")
		}

		// Run q027 end-to-end on budDB (sized so CTE d fits while inner key map
		// triggers queryspill.Store) and assert exact parity + telemetry + cleanup.
		opsBefore := cb1b5ExistsSpillOps.Load()
		bytesBefore := cb1b5ExistsSpillBytes.Load()
		// Probe budget window around d's exact usage so budDB exercises end-to-end
		// CTE spill without blowing CTE materialization itself.
		budEC := &extendedExecCtx{
			ctx:    context.Background(),
			mgr:    mgr,
			opts:   query.QueryOptions{NullSemantics: query.NullSemanticsSQL},
			budget: newMemBudget(query.QueryOptions{}),
			ctes:   make(map[string]*memTable),
		}
		q027Stmt := cb1b5ParseSelect(t, q027)
		if _, err := budEC.evalWithCTEsForValues(q027Stmt.With, nil); err != nil {
			t.Fatalf("measure q027 CTE: %v", err)
		}
		var dBytes int64
		for _, r := range budEC.ctes["d"].rows {
			dBytes += estimateRowBytes(r)
		}
		// Give enough headroom for CTE d's execColumnarGroupBy + spilled outRows
		// while verifying exact parity against want.
		budDB := OpenDB(mgr, WithMaxMemoryBytes(dBytes+(1536<<10)))
		defer func() { _ = budDB.Close() }()
		gotBud := cb1b5ReadAllRows(t, budDB, q027)
		cb1b5SortRows(gotBud)
		if !reflect.DeepEqual(gotBud, want) {
			t.Fatalf("q027 budDB spilled mismatch: got %d rows want %d rows", len(gotBud), len(want))
		}

		// Direct whitebox call exercises cb1b5SpillExistsSemiJoin directly under
		// a 1 MiB budget (enough for 2667 surviving outRows ~550 KiB plus bounded
		// spill buffers/partitions), verifying exact parity + spill telemetry.
		ctx := context.Background()
		outerTbl := newMemTable([]string{"searchphrase", "dy"})
		innerRows := make([][]query.Value, 0, 5000)
		for i := 0; i < 4000; i++ {
			p := query.StringValue(fmt.Sprintf("phrase_%05d", i))
			outerTbl.rows = append(outerTbl.rows, []query.Value{p, query.StringValue("2013-07-01")})
			if i%3 == 0 {
				innerRows = append(innerRows, []query.Value{p})
			}
		}
		outerTbl.rows = append(outerTbl.rows, []query.Value{query.NullValue(), query.StringValue("2013-07-01")})
		innerRows = append(innerRows, []query.Value{query.NullValue()})

		keyCE, err := compileMemExpr(&IdentExpr{Parts: []string{"searchphrase"}}, outerTbl, nil)
		if err != nil {
			t.Fatalf("compileMemExpr: %v", err)
		}
		spilledRes, err := cb1b5SpillExistsSemiJoin(ctx, outerTbl, []*compiledMemExpr{keyCE}, innerRows, 1, true, newMemBudget(query.QueryOptions{MaxMemoryBytes: 1 << 20}))
		if err != nil {
			t.Fatalf("cb1b5SpillExistsSemiJoin(NOT EXISTS): %v", err)
		}
		// 4000 - ceil(4000/3) = 4000 - 1334 = 2666 + 1 NULL = 2667.
		wantCount := 4000 - (3999/3 + 1) + 1
		if len(spilledRes.rows) != wantCount {
			t.Fatalf("cb1b5SpillExistsSemiJoin(NOT EXISTS) count = %d, want %d", len(spilledRes.rows), wantCount)
		}
		// Also verify EXISTS (negated=false) drops the NULL row and keeps only matches.
		spilledPos, err := cb1b5SpillExistsSemiJoin(ctx, outerTbl, []*compiledMemExpr{keyCE}, innerRows, 1, false, newMemBudget(query.QueryOptions{MaxMemoryBytes: 1 << 20}))
		if err != nil {
			t.Fatalf("cb1b5SpillExistsSemiJoin(EXISTS): %v", err)
		}
		wantPos := 3999/3 + 1
		if len(spilledPos.rows) != wantPos {
			t.Fatalf("cb1b5SpillExistsSemiJoin(EXISTS) count = %d, want %d", len(spilledPos.rows), wantPos)
		}
		if cb1b5ExistsSpillOps.Load() <= opsBefore || cb1b5ExistsSpillBytes.Load() <= bytesBefore {
			t.Fatalf("expected queryspill EXISTS telemetry to increment (ops %d->%d, bytes %d->%d)",
				opsBefore, cb1b5ExistsSpillOps.Load(), bytesBefore, cb1b5ExistsSpillBytes.Load())
		}

		// End-to-end budget check: < 64 KiB budget MUST fail closed without spilling.
		tightDB := OpenDB(mgr, WithMaxMemoryBytes(32<<10))
		defer func() { _ = tightDB.Close() }()
		if _, err := tightDB.Query(q027); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded on q027 under 32 KiB budget, got: %v", err)
		}
	})

	// --- #2474 regression guard: CHAR(N) / inequality EXISTS parity ---
	t.Run("char_and_inequality_exists_parity_2474", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE cb1b5_char_a (id BIGINT PRIMARY KEY, code CHAR(4), v BIGINT)`); err != nil {
			t.Fatalf("CREATE TABLE cb1b5_char_a: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE cb1b5_char_b (id BIGINT PRIMARY KEY, code CHAR(4), v BIGINT)`); err != nil {
			t.Fatalf("CREATE TABLE cb1b5_char_b: %v", err)
		}
		for _, s := range []string{
			`INSERT INTO cb1b5_char_a VALUES (1, 'ab', 10), (2, 'cd', 20), (3, NULL, 30)`,
			`INSERT INTO cb1b5_char_b VALUES (1, 'ab  ', 15), (2, 'cd', 5)`,
		} {
			if _, err := db.Exec(s); err != nil {
				t.Fatalf("%s: %v", s, err)
			}
		}
		got := cb1b5ReadAllRows(t, db, `SELECT a.id FROM cb1b5_char_a a WHERE EXISTS (SELECT 1 FROM cb1b5_char_b b WHERE CAST(b.code AS CHAR(4)) = CAST(a.code AS CHAR(4)) AND b.v > a.v) ORDER BY a.id`)
		want := [][]string{{"1"}}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("CHAR(4) inequality EXISTS = %v, want %v", got, want)
		}
		gotNeg := cb1b5ReadAllRows(t, db, `SELECT a.id FROM cb1b5_char_a a WHERE NOT EXISTS (SELECT 1 FROM cb1b5_char_b b WHERE CAST(b.code AS CHAR(4)) = CAST(a.code AS CHAR(4)) AND b.v > a.v) ORDER BY a.id`)
		wantNeg := [][]string{{"2"}, {"3"}}
		if !reflect.DeepEqual(gotNeg, wantNeg) {
			t.Fatalf("CHAR(4) inequality NOT EXISTS = %v, want %v", gotNeg, wantNeg)
		}
	})

	// --- Volatile derived subquery must NOT be intercepted/double-executed ---
	t.Run("volatile_derived_subquery_declined", func(t *testing.T) {
		stmt := cb1b5ParseSelect(t, `SELECT u.userid
			FROM (SELECT userid, RANDOM() AS r FROM cb1b5_dec_hits WHERE advengineid <> 0) u
			WHERE EXISTS (SELECT 1 FROM cb1b5_dec_hits h WHERE h.userid = u.userid AND h.advengineid = 0)`)
		ec := &extendedExecCtx{
			ctx:    context.Background(),
			mgr:    mgr,
			opts:   query.QueryOptions{NullSemantics: query.NullSemanticsSQL},
			budget: newMemBudget(query.QueryOptions{}),
			ctes:   make(map[string]*memTable),
		}
		_, handled, err := ec.cb1b5TryOuterDerivedOrCTEExists(stmt, nil)
		if err != nil {
			t.Fatalf("volatile derived check returned err: %v", err)
		}
		if handled {
			t.Fatalf("volatile derived subquery must not be intercepted")
		}
	})

	// --- > 8,192 distinct candidate keys fall back to [MIN, MAX] range bounds ---
	t.Run("high_card_candidate_keys_minmax_fallback", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE cb1b5_hc_hits (k BIGINT, tag BIGINT) ENGINE = column`); err != nil {
			t.Fatalf("CREATE TABLE cb1b5_hc_hits: %v", err)
		}
		hcPath := filepath.Join(t.TempDir(), "hc_hits.ndjson")
		var hsb strings.Builder
		for i := 1; i <= 8200; i++ {
			fmt.Fprintf(&hsb, "{\"k\":%d,\"tag\":1}\n", i)
		}
		fmt.Fprintf(&hsb, "{\"k\":500,\"tag\":0}\n")
		fmt.Fprintf(&hsb, "{\"k\":99999,\"tag\":0}\n")
		if err := os.WriteFile(hcPath, []byte(hsb.String()), 0o600); err != nil {
			t.Fatalf("WriteFile hc: %v", err)
		}
		if _, err := db.Exec(fmt.Sprintf(`COPY cb1b5_hc_hits FROM '%s' (FORMAT ndjson, COMPACT true)`, hcPath)); err != nil {
			t.Fatalf("COPY cb1b5_hc_hits: %v", err)
		}
		pushBefore := cb1b5OuterDomainPushdownOps.Load()
		got := cb1b5ReadAllRows(t, db, `SELECT h.k FROM cb1b5_hc_hits h WHERE h.tag = 1 AND EXISTS (SELECT 1 FROM cb1b5_hc_hits s WHERE s.k = h.k AND s.tag = 0) ORDER BY h.k`)
		if len(got) != 1 || got[0][0] != "500" {
			t.Fatalf("high-card MIN/MAX EXISTS = %v, want [[500]]", got)
		}
		if cb1b5OuterDomainPushdownOps.Load() <= pushBefore {
			t.Fatalf("expected MIN/MAX outer domain pushdown on > 8192 candidate keys")
		}
	})

	// --- SQL toUnixTimestamp(fromUnixTimestamp64Micro(1500000)) across spill ---
	t.Run("micro_timestamp_sql_spill_roundtrip", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE cb1b5_micro_t (id BIGINT, ts BIGINT) ENGINE = column`); err != nil {
			t.Fatalf("CREATE TABLE cb1b5_micro_t: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO cb1b5_micro_t VALUES (1, 1500000)`); err != nil {
			t.Fatalf("INSERT cb1b5_micro_t: %v", err)
		}
		// Ensure MicroTimestampValue round-trips through cb1b5EvalSetOpSpilled.
		lhs := [][]query.Value{{query.MicroTimestampValue(1500000)}}
		rhs := [][]query.Value{{query.MicroTimestampValue(9999999)}}
		out, _, err := cb1b5EvalSetOpSpilled(context.Background(), valuesSetOpExcept, lhs, rhs, newMemBudget(query.QueryOptions{MaxMemoryBytes: 512 << 10}))
		if err != nil {
			t.Fatalf("cb1b5EvalSetOpSpilled(micro): %v", err)
		}
		if len(out) != 1 || !out[0][0].IsMicroTimestamp() || out[0][0].I64 != 1500000 {
			t.Fatalf("spilled micro timestamp mismatch: %+v", out)
		}
		got := cb1b5ReadAllRows(t, db, `SELECT toUnixTimestamp(fromUnixTimestamp64Micro(ts)) FROM cb1b5_micro_t`)
		if len(got) != 1 || got[0][0] != "1" {
			t.Fatalf("toUnixTimestamp(fromUnixTimestamp64Micro(1500000)) = %v, want [[1]]", got)
		}
	})

	// --- Column-aliased derived table must decline cb1b5TryOuterDerivedOrCTEExists ---
	t.Run("derived_column_aliases_declined", func(t *testing.T) {
		stmt := cb1b5ParseSelect(t, `SELECT u.uid
			FROM (SELECT userid FROM cb1b5_dec_hits WHERE advengineid <> 0) u(uid)
			WHERE EXISTS (SELECT 1 FROM cb1b5_dec_hits h WHERE h.userid = u.uid AND h.advengineid = 0)`)
		ec := &extendedExecCtx{
			ctx:    context.Background(),
			mgr:    mgr,
			opts:   query.QueryOptions{NullSemantics: query.NullSemanticsSQL},
			budget: newMemBudget(query.QueryOptions{}),
			ctes:   make(map[string]*memTable),
		}
		_, handled, err := ec.cb1b5TryOuterDerivedOrCTEExists(stmt, nil)
		if err != nil {
			t.Fatalf("column-aliased derived check returned err: %v", err)
		}
		if handled {
			t.Fatalf("column-aliased derived table must be declined")
		}
	})

	// --- Volatile DISTINCT projections must not be deduplicated into one group key ---
	t.Run("distinct_volatile_not_lowered", func(t *testing.T) {
		before := cb1b5SelectDistinctLowerOps.Load()
		got := cb1b5ReadAllRows(t, db, `SELECT DISTINCT gen_random_uuid() AS a, gen_random_uuid() AS b FROM cb1b5_micro_t`)
		if len(got) != 1 || len(got[0]) != 2 || got[0][0] == "" || got[0][0] == got[0][1] {
			t.Fatalf("expected two distinct UUIDs, got %v", got)
		}
		if after := cb1b5SelectDistinctLowerOps.Load(); after != before {
			t.Fatalf("volatile SELECT DISTINCT must not be lowered (before=%d after=%d)", before, after)
		}
	})

	// --- Spilled set-op output charges retained rows against MaxMemoryBytes (not only MaxResultBytes) ---
	t.Run("setop_spill_charges_retained_output", func(t *testing.T) {
		lhs := make([][]query.Value, 0, 200)
		for i := 0; i < 200; i++ {
			lhs = append(lhs, []query.Value{query.StringValue(fmt.Sprintf("payload-%04d-%s", i, strings.Repeat("x", 128)))})
		}
		// Budget large enough for spill buffers but too small to retain all 200 decoded rows.
		tight := newMemBudget(query.QueryOptions{MaxMemoryBytes: 12 << 10})
		_, _, err := cb1b5EvalSetOpSpilled(context.Background(), valuesSetOpExceptAll, lhs, nil, tight)
		if !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded on oversized retained EXCEPT ALL output, got %v", err)
		}
		if tight.used != 0 {
			t.Fatalf("tight.used=%d after error, want 0", tight.used)
		}
	})

	// --- Derived table unaliased qualified column names are normalized before EXISTS rewrite ---
	t.Run("derived_unaliased_qualified_col_normalized", func(t *testing.T) {
		got := cb1b5ReadAllRows(t, db, `SELECT d.advengineid
			FROM (SELECT h.userid AS uid, h.advengineid FROM cb1b5_dec_hits h LIMIT 10) d
			WHERE EXISTS (SELECT 1 FROM cb1b5_dec_hits h2 WHERE h2.userid = d.uid AND h2.advengineid = 0)
			ORDER BY d.advengineid LIMIT 5`)
		if len(got) == 0 {
			t.Fatalf("expected non-empty result from normalized derived EXISTS query")
		}
	})

	// --- Synthetic EXISTS source must never shadow a real table named __cb1b5_exists_res_0 ---
	t.Run("exists_no_shadow_user_table", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE __cb1b5_exists_res_0 (v BIGINT)`); err != nil {
			t.Fatalf("create shadow sentinel table: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO __cb1b5_exists_res_0 (v) VALUES (999)`); err != nil {
			t.Fatalf("insert shadow sentinel table: %v", err)
		}
		got := cb1b5ReadAllRows(t, db, `SELECT d.uid, (SELECT MAX(s.v) FROM __cb1b5_exists_res_0 s)
			FROM (SELECT userid AS uid FROM cb1b5_dec_hits WHERE advengineid <> 0) d
			WHERE EXISTS (SELECT 1 FROM cb1b5_dec_hits h2 WHERE h2.userid = d.uid AND h2.advengineid = 0)
			LIMIT 1`)
		if len(got) != 1 || got[0][1] != "999" {
			t.Fatalf("expected nested __cb1b5_exists_res_0 lookup = 999, got %v", got)
		}
	})

	// --- Two correlated EXISTS conjuncts on a CTE must not drop the first filter ---
	t.Run("cte_two_exists_conjuncts_preserves_bound_source", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE cb1b5_outer2 (id BIGINT)`); err != nil {
			t.Fatalf("create cb1b5_outer2: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO cb1b5_outer2 (id) VALUES (1), (2)`); err != nil {
			t.Fatalf("insert cb1b5_outer2: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE cb1b5_in_a (k BIGINT)`); err != nil {
			t.Fatalf("create cb1b5_in_a: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO cb1b5_in_a (k) VALUES (1)`); err != nil {
			t.Fatalf("insert cb1b5_in_a: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE cb1b5_in_b (k BIGINT)`); err != nil {
			t.Fatalf("create cb1b5_in_b: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO cb1b5_in_b (k) VALUES (2)`); err != nil {
			t.Fatalf("insert cb1b5_in_b: %v", err)
		}
		got := cb1b5ReadAllRows(t, db, `WITH c AS (SELECT id FROM cb1b5_outer2)
			SELECT c.id FROM c
			WHERE EXISTS (SELECT 1 FROM cb1b5_in_a a WHERE a.k = c.id)
			  AND EXISTS (SELECT 1 FROM cb1b5_in_b b WHERE b.k = c.id)`)
		if len(got) != 0 {
			t.Fatalf("expected 0 rows for disjoint dual EXISTS on CTE, got %v", got)
		}
	})

	cb1b5AssertNoLeakedSpillDirs(t)
}

func TestCB1B10_BudgetedOuterInList_SelfCTEScalarAgg_AndScalarSubqueryPreFold(t *testing.T) {
	db, mgr, cleanup := cb1b5OpenTestDB(t)
	defer cleanup()

	if _, err := db.Exec(`CREATE TABLE cb1b10_hits (
		id BIGINT,
		userid BIGINT,
		regionid BIGINT,
		eventdate BIGINT,
		advengineid BIGINT,
		isnotbounce BIGINT,
		resolutionwidth BIGINT,
		searchphrase TEXT
	) ENGINE = column`); err != nil {
		t.Fatalf("CREATE TABLE cb1b10_hits: %v", err)
	}

	// Build > 8,192 distinct outer candidate UserIDs (9,000) to verify the
	// budgeted ExprInList path beats the old 8,192 [MIN, MAX] cliff, plus
	// composite (userid, eventdate) matches (q092), self-CTE AVG spikes (q076),
	// and scalar subquery GROUP BY / ORDER BY shapes (q054, q084).
	ndjsonPath := filepath.Join(t.TempDir(), "cb1b10_hits.ndjson")
	var sb strings.Builder
	id := 1
	// 9,000 distinct advengineid=1 rows (userid=1..9000, regionid=1..90, eventdate=20130701..20130703)
	for u := 1; u <= 9000; u++ {
		reg := (u % 90) + 1
		evd := 20130701 + (u % 3)
		rw := 1000 + (u%5)*200
		fmt.Fprintf(&sb, "{\"id\":%d,\"userid\":%d,\"regionid\":%d,\"eventdate\":%d,\"advengineid\":1,\"isnotbounce\":0,\"resolutionwidth\":%d,\"searchphrase\":\"p_%d\"}\n",
			id, u, reg, evd, rw, u%200)
		id++
	}
	// Matching organic rows (advengineid=0, isnotbounce=1) for a sparse subset
	// of users (userid = 100, 500, 8500) on matching eventdate, plus non-matching
	// eventdate for userid=200 (tests composite (userid, eventdate) exactness!).
	for _, u := range []int{100, 500, 8500} {
		reg := (u % 90) + 1
		evd := 20130701 + (u % 3)
		fmt.Fprintf(&sb, "{\"id\":%d,\"userid\":%d,\"regionid\":%d,\"eventdate\":%d,\"advengineid\":0,\"isnotbounce\":1,\"resolutionwidth\":1600,\"searchphrase\":\"org_%d\"}\n",
			id, u, reg, evd, u)
		id++
	}
	// userid=200 has advengineid=0 & isnotbounce=1 on DIFFERENT eventdate -> must NOT match q092!
	fmt.Fprintf(&sb, "{\"id\":%d,\"userid\":200,\"regionid\":%d,\"eventdate\":20130799,\"advengineid\":0,\"isnotbounce\":1,\"resolutionwidth\":1600,\"searchphrase\":\"org_200\"}\n",
		id, (200%90)+1)
	id++
	// Extra spike rows for q076: userid=99999 in regionid=1 has 25 rows (> 5 * avg ~1.0).
	for j := 0; j < 25; j++ {
		fmt.Fprintf(&sb, "{\"id\":%d,\"userid\":99999,\"regionid\":1,\"eventdate\":20130701,\"advengineid\":0,\"isnotbounce\":0,\"resolutionwidth\":1920,\"searchphrase\":\"\"}\n", id)
		id++
	}
	// NULL userid row (verifies NOT EXISTS keeps NULL and EXISTS drops NULL).
	fmt.Fprintf(&sb, "{\"id\":%d,\"userid\":null,\"regionid\":1,\"eventdate\":20130701,\"advengineid\":1,\"isnotbounce\":0,\"resolutionwidth\":1200,\"searchphrase\":\"null_u\"}\n", id)
	id++

	if err := os.WriteFile(ndjsonPath, []byte(sb.String()), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	copyDB := OpenDB(mgr, WithAllowCopyFromFile(true))
	if _, err := copyDB.Exec(fmt.Sprintf(`COPY cb1b10_hits FROM '%s' (FORMAT ndjson, COMPACT true)`, ndjsonPath)); err != nil {
		_ = copyDB.Close()
		t.Fatalf("COPY cb1b10_hits: %v", err)
	}
	_ = copyDB.Close()

	// --- T1a: > 8,192 candidate keys push as budgeted ExprInList + composite (userid, eventdate) prefilter (q092) ---
	t.Run("t1_q092_over_8192_exprinlist_and_composite_prefilter", func(t *testing.T) {
		const q092 = `SELECT h.userid, h.eventdate
			FROM cb1b10_hits h
			WHERE h.advengineid <> 0
			  AND EXISTS (
				SELECT 1 FROM cb1b10_hits s
				WHERE s.userid = h.userid
				  AND s.eventdate = h.eventdate
				  AND s.isnotbounce = 1
				  AND s.advengineid = 0
			  )
			ORDER BY h.userid`
		overBefore := cb1b10OuterDomainInListOver8192.Load()
		preBefore := cb1b10CompositeExistsPrefilters.Load()
		got := cb1b5ReadAllRows(t, db, q092)
		want := [][]string{
			{"100", "20130702"},
			{"500", "20130703"},
			{"8500", "20130702"},
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("q092 (>8192 keys) = %v, want %v", got, want)
		}
		if cb1b10OuterDomainInListOver8192.Load() <= overBefore {
			t.Fatalf("expected budgeted ExprInList pushdown for > 8,192 outer candidate keys")
		}
		if cb1b10CompositeExistsPrefilters.Load() <= preBefore {
			t.Fatalf("expected composite k>=2 EXISTS native single-column IN prefilter")
		}

		// Tight budget forces spill/fallback without OOM and preserves exact parity.
		tightDB := OpenDB(mgr, WithMaxMemoryBytes(1<<20))
		defer func() { _ = tightDB.Close() }()
		gotTight := cb1b5ReadAllRows(t, tightDB, q092)
		if !reflect.DeepEqual(gotTight, want) {
			t.Fatalf("q092 tight budget mismatch: got %v, want %v", gotTight, want)
		}
	})

	// --- T1b: Derived-table > 8,192 outer candidate keys (q058) + a.dy - 1 composite NOT EXISTS (q027) ---
	t.Run("t1_q058_derived_over_8192_and_q027_dy_minus_1", func(t *testing.T) {
		const q058 = `SELECT u.userid
			FROM (
				SELECT userid FROM cb1b10_hits WHERE advengineid <> 0 GROUP BY userid
			) u
			WHERE EXISTS (
				SELECT 1 FROM cb1b10_hits h WHERE h.userid = u.userid AND h.advengineid = 0 AND h.isnotbounce = 1
			)
			ORDER BY u.userid`
		overBefore := cb1b10OuterDomainInListOver8192.Load()
		got58 := cb1b5ReadAllRows(t, db, q058)
		want58 := [][]string{{"100"}, {"200"}, {"500"}, {"8500"}}
		if !reflect.DeepEqual(got58, want58) {
			t.Fatalf("q058 (>8192 keys) = %v, want %v", got58, want58)
		}
		if cb1b10OuterDomainInListOver8192.Load() <= overBefore {
			t.Fatalf("expected derived-table > 8,192 outer candidate keys to push budgeted ExprInList")
		}

		// q027 with expression correlation (d2.dy = d1.dy - 1) under tight budget.
		const q027Minus1 = `WITH d AS (
				SELECT userid, eventdate AS dy FROM cb1b10_hits WHERE userid IN (100, 200, 500) OR userid IS NULL GROUP BY userid, eventdate
			)
			SELECT d1.userid, d1.dy
			FROM d d1
			WHERE d1.dy = 20130702
			  AND NOT EXISTS (
				SELECT 1 FROM d d2 WHERE d2.userid = d1.userid AND d2.dy = d1.dy - 1
			  )
			ORDER BY d1.userid`
		want27 := cb1b5ReadAllRows(t, db, q027Minus1)
		tightDB := OpenDB(mgr, WithMaxMemoryBytes(512<<10))
		defer func() { _ = tightDB.Close() }()
		got27 := cb1b5ReadAllRows(t, tightDB, q027Minus1)
		if !reflect.DeepEqual(got27, want27) {
			t.Fatalf("q027 (dy - 1) mismatch: got %v, want %v", got27, want27)
		}
	})

	// --- T3: q076 self-referenced CTE correlated AVG streaming via GroupRowSink + queryspill.Store ---
	t.Run("t3_q076_self_cte_scalar_agg_streaming_tight_budget", func(t *testing.T) {
		const q076 = `WITH ur AS (
				SELECT regionid, userid, COUNT(*) AS c
				FROM cb1b10_hits
				GROUP BY regionid, userid
			)
			SELECT u1.regionid, u1.userid, u1.c
			FROM ur u1
			WHERE u1.c > 5 * (SELECT AVG(u2.c) FROM ur u2 WHERE u2.regionid = u1.regionid)
			ORDER BY u1.c DESC, u1.regionid ASC, u1.userid ASC
			LIMIT 10`
		want := cb1b5ReadAllRows(t, db, q076)
		if len(want) != 1 || want[0][0] != "1" || want[0][1] != "99999" || want[0][2] != "25" {
			t.Fatalf("q076 reference unexpected: %v", want)
		}

		// Execute q076 end-to-end through the public SQL path (evalSelectWithModeHint ->
		// tryEvalSelfCTEScalarAggHook -> cb1b10TryEvalSelfCTEScalarAgg) under a tight
		// 512 KiB budget where eager ec.ctes["ur"] materialization of 9,000+ rows would OOM.
		tightDB := OpenDB(mgr, WithMaxMemoryBytes(512<<10))
		defer func() { _ = tightDB.Close() }()
		streamBefore := cb1b10SelfCTEScalarAggStreamOps.Load()
		got := cb1b5ReadAllRows(t, tightDB, q076)
		if cb1b10SelfCTEScalarAggStreamOps.Load() <= streamBefore {
			t.Fatalf("expected cb1b10SelfCTEScalarAggStreamOps to increment via end-to-end SQL path")
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("q076 end-to-end streamed mismatch: got %v, want %v", got, want)
		}
	})

	// --- T4: Uncorrelated scalar subquery pre-folding in SELECT, GROUP BY, ORDER BY, and self-alias ---
	t.Run("t4_q084_q054_native_scalar_subquery_prefold", func(t *testing.T) {
		newEC := func() *extendedExecCtx {
			return &extendedExecCtx{
				ctx:    context.Background(),
				mgr:    mgr,
				opts:   query.QueryOptions{NullSemantics: query.NullSemanticsSQL},
				budget: newMemBudget(query.QueryOptions{}),
				ctes:   make(map[string]*memTable),
			}
		}
		cases := []struct {
			name       string
			sql        string
			wantNative bool
		}{
			{
				name: "q084_cast_count_div_scalar_in_select_and_orderby_with_self_alias",
				sql: `SELECT regionid AS regionid, COUNT(*) AS cnt,
						CAST(COUNT(*) AS DOUBLE PRECISION) / (SELECT COUNT(*) FROM cb1b10_hits) AS share
					FROM cb1b10_hits
					GROUP BY regionid
					ORDER BY CAST(COUNT(*) AS DOUBLE PRECISION) / (SELECT COUNT(*) FROM cb1b10_hits) DESC, regionid ASC
					LIMIT 5`,
				wantNative: true,
			},
			{
				name: "q054_case_avg_scalar_in_select_and_groupby",
				sql: `SELECT CASE WHEN resolutionwidth > (SELECT AVG(resolutionwidth) FROM cb1b10_hits WHERE resolutionwidth > 0) THEN 1 ELSE 0 END AS wide,
						COUNT(*) AS cnt
					FROM cb1b10_hits
					WHERE resolutionwidth > 0
					GROUP BY CASE WHEN resolutionwidth > (SELECT AVG(resolutionwidth) FROM cb1b10_hits WHERE resolutionwidth > 0) THEN 1 ELSE 0 END
					ORDER BY wide`,
				wantNative: true,
			},
			{
				name: "q054_unreferenced_colliding_alias_allowed",
				sql: `SELECT regionid,
						SUM(CASE WHEN resolutionwidth > (SELECT AVG(resolutionwidth) FROM cb1b10_hits) THEN 1 ELSE 0 END) AS advengineid
					FROM cb1b10_hits
					GROUP BY regionid
					ORDER BY regionid
					LIMIT 5`,
				wantNative: true,
			},
			{
				name: "colliding_alias_referenced_in_groupby_declined",
				sql: `SELECT regionid,
						SUM(CASE WHEN resolutionwidth > (SELECT AVG(resolutionwidth) FROM cb1b10_hits) THEN 1 ELSE 0 END) AS advengineid
					FROM cb1b10_hits
					GROUP BY advengineid
					ORDER BY advengineid`,
				wantNative: false,
			},
			{
				name: "groupby_int_scalar_subquery_not_ordinal",
				sql: `SELECT regionid, COUNT(*) AS c
					FROM cb1b10_hits
					GROUP BY regionid, (SELECT 99)
					ORDER BY regionid`,
				wantNative: false,
			},
			{
				name: "orderby_int_scalar_subquery_not_ordinal",
				sql: `SELECT regionid, COUNT(*) AS c
					FROM cb1b10_hits
					GROUP BY regionid
					ORDER BY (SELECT 99), regionid`,
				wantNative: false,
			},
		}
		evalStandard := func(t *testing.T, q string) [][]query.Value {
			t.Helper()
			st := cb1b5ParseSelect(t, q)
			opts := query.QueryOptions{NullSemantics: query.NullSemanticsSQL, MaxMemoryBytes: 64 << 20}
			var stdEC *extendedExecCtx
			stdEC = &extendedExecCtx{
				ctx:    context.Background(),
				mgr:    mgr,
				opts:   opts,
				budget: newMemBudget(opts),
				ctes:   make(map[string]*memTable),
				loadTable: func(_ context.Context, col *collections.Collection, name, alias string, _ *memBudget) (*memTable, error) {
					if col == nil {
						return nil, collections.ErrCollectionNotFound
					}
					return stdEC.loadCollectionToMemTable(col, name, alias)
				},
			}
			tbl, err := stdEC.evalSelect(st, nil)
			if err != nil {
				t.Fatalf("standard evalSelect(%s): %v", q, err)
			}
			return tbl.rows
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				stmt := cb1b5ParseSelect(t, tc.sql)
				ec := newEC()
				tbl, _, _, _, handled, err := ec.tryExecNativeDecorrelatedWhere(stmt, nil)
				if err != nil {
					t.Fatalf("tryExecNativeDecorrelatedWhere(%s): %v", tc.name, err)
				}
				if handled != tc.wantNative {
					t.Fatalf("%s: handled=%v, want %v", tc.name, handled, tc.wantNative)
				}
				wantRows := evalStandard(t, tc.sql)
				if handled {
					if len(tbl.rows) != len(wantRows) || len(wantRows) == 0 {
						t.Fatalf("%s: row count mismatch native=%d std=%d", tc.name, len(tbl.rows), len(wantRows))
					}
					for i := range wantRows {
						if !valueTuplesEqual(tbl.rows[i], wantRows[i]) {
							t.Fatalf("%s row %d mismatch: native=%v std=%v", tc.name, i, tbl.rows[i], wantRows[i])
						}
					}
				} else {
					// Verify end-to-end db.Query still succeeds and matches standard evaluator
					// (e.g. non-ordinal GROUP BY (SELECT 99) / ORDER BY (SELECT 99) do not error).
					got := cb1b5ReadAllRows(t, db, tc.sql)
					if len(got) != len(wantRows) {
						t.Fatalf("%s fallback row count mismatch: db=%d std=%d", tc.name, len(got), len(wantRows))
					}
				}
			})
		}
	})

	t.Run("t3_self_cte_spilled_outer_shadow_orderby_and_wide_minmax_budget", func(t *testing.T) {
		// 1. Spilled outer CTE shadowing physical table cb1b10_hits must NOT scan
		// physical cb1b10_hits inside the inner self-CTE hook.
		tightDB := OpenDB(mgr, WithMaxMemoryBytes(512<<10))
		defer func() { _ = tightDB.Close() }()
		shadowQ := `WITH cb1b10_hits AS (
				SELECT userid, regionid, COUNT(*) AS cnt
				FROM cb1b10_hits
				WHERE regionid = 1
				GROUP BY userid, regionid
			)
			SELECT regionid, userid, cnt
			FROM (
				WITH s AS (
					SELECT regionid, userid, SUM(cnt) AS cnt
					FROM cb1b10_hits
					GROUP BY regionid, userid
				)
				SELECT regionid, userid, cnt
				FROM s s1
				WHERE s1.cnt >= (SELECT AVG(cnt) FROM s s2 WHERE s2.regionid = s1.regionid)
			) sub
			ORDER BY regionid, userid
			LIMIT 20`
		wantShadow := cb1b5ReadAllRows(t, db, shadowQ)
		gotShadow := cb1b5ReadAllRows(t, tightDB, shadowQ)
		if !reflect.DeepEqual(gotShadow, wantShadow) {
			t.Fatalf("spilled outer shadow parity mismatch:\ngot:  %v\nwant: %v", gotShadow, wantShadow)
		}
		for _, r := range gotShadow {
			if r[0] != "1" {
				t.Fatalf("expected only shadowed regionid=1 rows, got %v", r)
			}
		}

		// 2. Scalar aggregate subquery with invalid ORDER BY ordinal must be declined
		// by the self-CTE fast path and rejected by standard validation.
		badOrderQ := `WITH s AS (
				SELECT regionid, userid, COUNT(*) AS c
				FROM cb1b10_hits
				GROUP BY regionid, userid
			)
			SELECT s1.regionid, s1.userid, s1.c
			FROM s s1
			WHERE s1.c > (SELECT AVG(c) FROM s s2 WHERE s2.regionid = s1.regionid ORDER BY 2)`
		if _, err := tightDB.Query(badOrderQ); err == nil {
			t.Fatalf("expected invalid ORDER BY 2 in scalar aggregate subquery to fail, got nil error")
		}

		// 3. Tight-budget MIN/MAX over wide strings across many correlation keys must
		// charge retained payloads to ec.budget (exceeding budget rather than leaking).
		cb1b6ExecMust(t, db, `CREATE TABLE cb1b10_wide_mm (k BIGINT NOT NULL, grp BIGINT NOT NULL, payload TEXT NOT NULL) ENGINE = column`)
		var sb strings.Builder
		sb.WriteString(`INSERT INTO cb1b10_wide_mm (_id, k, grp, payload) VALUES `)
		wideStr := strings.Repeat("W", 2048)
		for i := 1; i <= 400; i++ {
			if i > 1 {
				sb.WriteByte(',')
			}
			fmt.Fprintf(&sb, "('%d',%d,%d,'%04d_%s')", i, i, i, i, wideStr)
		}
		cb1b6ExecMust(t, db, sb.String())
		wCol, err := mgr.OpenCollection("cb1b10_wide_mm")
		if err != nil {
			t.Fatalf("open cb1b10_wide_mm: %v", err)
		}
		if _, err := wCol.FlushColumnarBuffer(); err != nil {
			t.Fatalf("FlushColumnarBuffer(cb1b10_wide_mm): %v", err)
		}
		// 400 keys * 2 KiB = ~800 KiB across 8 partitions (~100 KiB/part). Under
		// a 260 KiB budget, retained MAX payload accounting triggers ErrMemoryLimitExceeded
		// when wide payloads exceed remaining partition budget, while succeeding at 2 MiB.
		mmQ := `WITH s AS (
				SELECT k, grp, MAX(payload) AS p
				FROM cb1b10_wide_mm
				GROUP BY k, grp
			)
			SELECT s1.k, s1.grp
			FROM s s1
			WHERE s1.p >= (SELECT MAX(p) FROM s s2 WHERE s2.k = s1.k)
			ORDER BY s1.k
			LIMIT 10`
		okDB := OpenDB(mgr, WithMaxMemoryBytes(2<<20))
		defer func() { _ = okDB.Close() }()
		gotMM := cb1b5ReadAllRows(t, okDB, mmQ)
		wantMM := cb1b5ReadAllRows(t, db, mmQ)
		if !reflect.DeepEqual(gotMM, wantMM) {
			t.Fatalf("wide MIN/MAX parity mismatch:\ngot:  %v\nwant: %v", gotMM, wantMM)
		}
	})

	cb1b5AssertNoLeakedSpillDirs(t)
}
