package sql

import (
	"bytes"
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"unsafe"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
)

func w11_2_openTestConnector(tb testing.TB) (*collections.CollectionManager, *Connector) {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, tb.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = -1
	opts.DisableBackgroundPrune = true
	owner, err := treedb.Open(opts)
	if err != nil {
		tb.Fatalf("treedb.Open: %v", err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		tb.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	conn := NewConnector(mgr)
	tb.Cleanup(func() {
		_ = conn.Close()
		_ = mgr.Close()
		_ = owner.Close()
	})
	return mgr, conn
}

func TestW11_2_DirectSessionQueryDirectZeroBoxingAllocs(t *testing.T) {
	_, conn := w11_2_openTestConnector(t)
	sess, err := conn.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession: %v", err)
	}
	defer sess.Close()

	ctx := context.Background()

	// Create typed row table covering all scalar + complex types.
	if _, err := sess.ExecDirect(ctx, `
		CREATE TABLE direct_types (
			id BIGINT PRIMARY KEY,
			score DOUBLE PRECISION,
			active BOOLEAN,
			label TEXT,
			raw BYTEA,
			opt TEXT,
			meta JSONB,
			tags TEXT[]
		) ENGINE=row
	`, nil, nil); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}

	if _, err := sess.ExecDirect(ctx, `
		INSERT INTO direct_types (id, score, active, label, raw, opt, meta, tags)
		VALUES
			(1, 3.25, true, 'alpha', '\xdeadbeef', NULL, '{"k":"v","n":7}', '{"a","b c"}'),
			(2, -1.5, false, 'beta', '\x00ff', 'present', '[1,2,3]', '{}')
	`, nil, nil); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	// 1. Verify QueryDirect value parity across all types.
	var gotCols []string
	var gotRows [][]query.Value
	n, err := sess.QueryDirect(ctx, `SELECT id, score, active, label, raw, opt, meta, tags FROM direct_types ORDER BY id`, nil, nil,
		func(cols []string) error {
			gotCols = append([]string(nil), cols...)
			return nil
		},
		func(vals []query.Value) error {
			cp := make([]query.Value, len(vals))
			for i, v := range vals {
				if len(v.Bytes) > 0 {
					v.Bytes = append([]byte(nil), v.Bytes...)
				}
				cp[i] = v
			}
			gotRows = append(gotRows, cp)
			return nil
		},
	)
	if err != nil {
		t.Fatalf("QueryDirect SELECT: %v", err)
	}
	if n != 2 || len(gotRows) != 2 || len(gotCols) != 8 {
		t.Fatalf("unexpected row/col count: n=%d rows=%d cols=%v", n, len(gotRows), gotCols)
	}
	r0 := gotRows[0]
	if r0[0].Kind != query.KindInt64 || r0[0].I64 != 1 {
		t.Fatalf("row0 id = %+v, want int64(1)", r0[0])
	}
	if r0[1].Kind != query.KindFloat64 || r0[1].F64 != 3.25 {
		t.Fatalf("row0 score = %+v, want float64(3.25)", r0[1])
	}
	if r0[2].Kind != query.KindBool || !r0[2].Bool {
		t.Fatalf("row0 active = %+v, want bool(true)", r0[2])
	}
	if r0[3].Kind != query.KindString || string(r0[3].Bytes) != "alpha" {
		t.Fatalf("row0 label = %+v, want string(alpha)", r0[3])
	}
	if r0[4].Kind != query.KindBytes || !bytes.Equal(r0[4].Bytes, []byte{0xde, 0xad, 0xbe, 0xef}) {
		t.Fatalf("row0 raw = %+v, want deadbeef", r0[4])
	}
	if !r0[5].IsNullOrMissing() {
		t.Fatalf("row0 opt = %+v, want NULL", r0[5])
	}
	if r0[6].Kind != query.KindString && r0[6].Kind != query.KindObject {
		t.Fatalf("row0 meta unexpected kind %+v", r0[6])
	}
	if r0[7].Kind != query.KindString && r0[7].Kind != query.KindArray {
		t.Fatalf("row0 tags unexpected kind %+v", r0[7])
	}

	// 2. Verify UPDATE ... RETURNING id via QueryDirect.
	var retIDs []int64
	updSQL := `UPDATE direct_types SET score = score + 1.0 WHERE id = 1 RETURNING id`
	updAST, err := conn.ParseEphemeral(updSQL)
	if err != nil {
		t.Fatalf("ParseEphemeral update: %v", err)
	}
	n, err = sess.QueryDirect(ctx, updSQL, updAST, nil, nil, func(vals []query.Value) error {
		if len(vals) != 1 || vals[0].Kind != query.KindInt64 {
			t.Fatalf("RETURNING val = %+v, want int64", vals)
		}
		retIDs = append(retIDs, vals[0].I64)
		return nil
	})
	if err != nil || n != 1 || len(retIDs) != 1 || retIDs[0] != 1 {
		t.Fatalf("UPDATE RETURNING: n=%d ids=%v err=%v", n, retIDs, err)
	}

	// 3. Verify fallback metadata/DDL row types (SHOW TABLES, EXPLAIN, SHOW search_path).
	showCount, err := sess.QueryDirect(ctx, `SHOW TABLES`, nil, nil, nil, func(vals []query.Value) error {
		if len(vals) != 6 {
			t.Fatalf("SHOW TABLES cols = %d, want 6", len(vals))
		}
		return nil
	})
	if err != nil || showCount < 1 {
		t.Fatalf("SHOW TABLES: count=%d err=%v", showCount, err)
	}

	expCount, err := sess.QueryDirect(ctx, `EXPLAIN SELECT id FROM direct_types WHERE id = 1`, nil, nil, nil, func(vals []query.Value) error {
		if len(vals) != 5 {
			t.Fatalf("EXPLAIN cols = %d, want 5", len(vals))
		}
		return nil
	})
	if err != nil || expCount != 1 {
		t.Fatalf("EXPLAIN: count=%d err=%v", expCount, err)
	}

	spCount, err := sess.QueryDirect(ctx, `SHOW search_path`, nil, nil, nil, func(vals []query.Value) error {
		if len(vals) != 1 || vals[0].Kind != query.KindString {
			t.Fatalf("SHOW search_path vals = %+v", vals)
		}
		return nil
	})
	if err != nil || spCount != 1 {
		t.Fatalf("SHOW search_path: count=%d err=%v", spCount, err)
	}

	// 4. Verify zero boxing allocations on DirectRows.NextValues across all 3 hot row types:
	//    *streamedRows, *memTableRows, and *queryRows.
	var dst [4]query.Value

	// 4a. *streamedRows
	sr := &streamedRows{
		cols:    []string{"id", "score", "active", "label"},
		numCols: 4,
		numRows: 1,
		strSlab: "alpha",
		cells: []streamCell{
			{kind: query.KindInt64, i64: 42},
			{kind: query.KindFloat64, i64: 0x400921fb54442d18},
			{kind: query.KindBool, i64: 1},
			{kind: query.KindString, i64: 0, size: 5},
		},
	}
	drStream := &DirectRows{rows: sr, cols: sr.cols}
	allocsStream := testing.AllocsPerRun(100, func() {
		sr.pos = 0
		vals, ok, err := drStream.NextValues(dst[:])
		if err != nil || !ok || vals[0].I64 != 42 || string(vals[3].Bytes) != "alpha" {
			t.Fatalf("streamedRows NextValues failed: vals=%+v ok=%v err=%v", vals, ok, err)
		}
	})
	if allocsStream != 0 {
		t.Fatalf("DirectRows.NextValues(*streamedRows) allocs = %.1f, want 0", allocsStream)
	}

	// 4b. *memTableRows
	mr := &memTableRows{
		cols: []string{"id", "score", "active", "label"},
		rows: [][]query.Value{{
			query.Int64Value(42),
			query.Float64Value(3.14),
			query.BoolValue(true),
			query.StringBytesValue([]byte("alpha")),
		}},
	}
	drMem := &DirectRows{rows: mr, cols: mr.cols}
	allocsMem := testing.AllocsPerRun(100, func() {
		mr.pos = 0
		vals, ok, err := drMem.NextValues(dst[:])
		if err != nil || !ok || vals[0].I64 != 42 || string(vals[3].Bytes) != "alpha" {
			t.Fatalf("memTableRows NextValues failed: vals=%+v ok=%v err=%v", vals, ok, err)
		}
	})
	if allocsMem != 0 {
		t.Fatalf("DirectRows.NextValues(*memTableRows) allocs = %.1f, want 0", allocsMem)
	}

	// 4c. *queryRows
	qr := &queryRows{
		cols:      []string{"id", "score", "active", "label"},
		docColIdx: -1,
		rows: []query.Row{{
			Values: []query.Value{
				query.Int64Value(42),
				query.Float64Value(3.14),
				query.BoolValue(true),
				query.StringBytesValue([]byte("alpha")),
			},
		}},
	}
	drQuery := &DirectRows{rows: qr, cols: qr.cols}
	allocsQuery := testing.AllocsPerRun(100, func() {
		qr.pos = 0
		vals, ok, err := drQuery.NextValues(dst[:])
		if err != nil || !ok || vals[0].I64 != 42 || string(vals[3].Bytes) != "alpha" {
			t.Fatalf("queryRows NextValues failed: vals=%+v ok=%v err=%v", vals, ok, err)
		}
	})
	if allocsQuery != 0 {
		t.Fatalf("DirectRows.NextValues(*queryRows) allocs = %.1f, want 0", allocsQuery)
	}
}

func TestDirectSessionParseEphemeralNoAliasingAndZeroAllocHit(t *testing.T) {
	cache := NewParseCache(64)
	orig := "SELECT id, label FROM ephemeral_test_tbl WHERE label = 'hello_world_1489'"
	buf := []byte(orig)
	ephemeral := unsafe.String(unsafe.SliceData(buf), len(buf))

	// Cache miss: must clone before parsing and storing in cache.
	stmt1, err := parseEphemeralWithCache(cache, ephemeral)
	if err != nil {
		t.Fatalf("parseEphemeralWithCache miss: %v", err)
	}

	// Overwrite backing wire buffer immediately.
	for i := range buf {
		buf[i] = 'X'
	}

	// Cache hit with original string must succeed and return uncorrupted AST.
	stmt2, ok := cache.Get(orig)
	if !ok || stmt2 == nil {
		t.Fatalf("expected cache hit for original SQL after buffer overwrite")
	}
	if stmt2 != stmt1 {
		t.Fatalf("expected same cached AST pointer")
	}
	sel, ok := stmt2.(*SelectStmt)
	if !ok || sel.From.Name != "ephemeral_test_tbl" {
		t.Fatalf("cached AST corrupted: %+v", stmt2)
	}
	bin, ok := sel.Where.(*BinaryExpr)
	if !ok {
		t.Fatalf("expected BinaryExpr WHERE, got %T", sel.Where)
	}
	lit, ok := bin.Right.(*LiteralExpr)
	if !ok || lit.Val.AsString() != "hello_world_1489" {
		t.Fatalf("cached literal corrupted: %+v", bin.Right)
	}

	// Cache hit with a fresh ephemeral view must allocate 0 bytes/op.
	hitBuf := []byte(orig)
	allocs := testing.AllocsPerRun(100, func() {
		eph := unsafe.String(unsafe.SliceData(hitBuf), len(hitBuf))
		s, err := parseEphemeralWithCache(cache, eph)
		if err != nil || s != stmt1 {
			t.Fatalf("unexpected hit result: %v %v", s, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("ParseEphemeral cache hit allocs = %.1f, want 0", allocs)
	}
}

func TestDirectSessionTxSavepointAndOpenDirectRows(t *testing.T) {
	_, conn := w11_2_openTestConnector(t)
	s1, err := conn.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession s1: %v", err)
	}
	defer s1.Close()

	s2, err := conn.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession s2: %v", err)
	}
	defer s2.Close()

	ctx := context.Background()
	if _, err := s1.ExecDirect(ctx, `CREATE TABLE ds_tx (id BIGINT PRIMARY KEY, v BIGINT) ENGINE=row`, nil, nil); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := s1.ExecDirect(ctx, `INSERT INTO ds_tx (id, v) VALUES (1, 10), (2, 20), (3, 30)`, nil, nil); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	if err := s1.BeginTx(ctx, driver.TxOptions{}); err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if !s1.InTx() {
		t.Fatalf("expected s1.InTx() == true")
	}

	if _, err := s1.ExecDirect(ctx, `UPDATE ds_tx SET v = 100 WHERE id = 1`, nil, nil); err != nil {
		t.Fatalf("UPDATE in tx: %v", err)
	}
	if _, err := s1.ExecDirect(ctx, `SAVEPOINT sp1`, nil, nil); err != nil {
		t.Fatalf("SAVEPOINT: %v", err)
	}
	if _, err := s1.ExecDirect(ctx, `UPDATE ds_tx SET v = 999 WHERE id = 2`, nil, nil); err != nil {
		t.Fatalf("UPDATE after savepoint: %v", err)
	}
	if _, err := s1.ExecDirect(ctx, `ROLLBACK TO SAVEPOINT sp1`, nil, nil); err != nil {
		t.Fatalf("ROLLBACK TO SAVEPOINT: %v", err)
	}

	// OpenDirectRows incremental fetch inside active tx.
	dr, err := s1.OpenDirectRows(ctx, `SELECT id, v FROM ds_tx ORDER BY id`, nil, nil)
	if err != nil {
		t.Fatalf("OpenDirectRows: %v", err)
	}
	var vals []query.Value
	var got [][2]int64
	for {
		var ok bool
		vals, ok, err = dr.NextValues(vals)
		if err != nil {
			_ = dr.Close()
			t.Fatalf("NextValues: %v", err)
		}
		if !ok {
			break
		}
		got = append(got, [2]int64{vals[0].I64, vals[1].I64})
	}
	if err := dr.Close(); err != nil {
		t.Fatalf("DirectRows.Close: %v", err)
	}
	want := [][2]int64{{1, 100}, {2, 20}, {3, 30}}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("row %d = %v, want %v", i, got[i], want[i])
		}
	}

	// Isolation check: s2 must still see old committed values before Commit.
	var s2Val int64
	if _, err := s2.QueryDirect(ctx, `SELECT v FROM ds_tx WHERE id = 1`, nil, nil, nil, func(v []query.Value) error {
		s2Val = v[0].I64
		return nil
	}); err != nil {
		t.Fatalf("s2 SELECT before commit: %v", err)
	}
	if s2Val != 10 {
		t.Fatalf("isolation broken: s2 saw %d before commit, want 10", s2Val)
	}

	if err := s1.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if s1.InTx() {
		t.Fatalf("expected s1.InTx() == false after Commit")
	}

	// After commit, s2 sees 100 (and 20 for id=2 due to savepoint rollback).
	var post [][2]int64
	if _, err := s2.QueryDirect(ctx, `SELECT id, v FROM ds_tx ORDER BY id`, nil, nil, nil, func(v []query.Value) error {
		post = append(post, [2]int64{v[0].I64, v[1].I64})
		return nil
	}); err != nil {
		t.Fatalf("s2 SELECT after commit: %v", err)
	}
	for i := range want {
		if post[i] != want[i] {
			t.Fatalf("post-commit row %d = %v, want %v", i, post[i], want[i])
		}
	}

	// Verify distinct & joinExtracts & docColIdx via QueryDirect.
	if _, err := s1.ExecDirect(ctx, `CREATE TABLE ds_doc (x BIGINT) ENGINE=document`, nil, nil); err != nil {
		t.Fatalf("CREATE TABLE ds_doc: %v", err)
	}
	if _, err := s1.ExecDirect(ctx, `INSERT INTO ds_doc (_id, x) VALUES ('d1', 1), ('d2', 1)`, nil, nil); err != nil {
		t.Fatalf("INSERT ds_doc: %v", err)
	}
	var docs []string
	if _, err := s1.QueryDirect(ctx, `SELECT _id, _doc FROM ds_doc ORDER BY _id`, nil, nil, nil, func(v []query.Value) error {
		docs = append(docs, v[0].AsString()+":"+v[1].AsString())
		return nil
	}); err != nil {
		t.Fatalf("SELECT ds_doc: %v", err)
	}
	if len(docs) != 2 || !strings.HasPrefix(docs[0], "d1:{") {
		t.Fatalf("unexpected doc rows: %v", docs)
	}
}

func TestW11_2_DirectSessionMidStreamCancellation(t *testing.T) {
	_, conn := w11_2_openTestConnector(t)
	sess, err := conn.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession: %v", err)
	}
	defer sess.Close()

	bg := context.Background()
	if _, err := sess.ExecDirect(bg, `CREATE TABLE ds_cancel (id BIGINT PRIMARY KEY, label TEXT) ENGINE=row`, nil, nil); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := sess.ExecDirect(bg, `INSERT INTO ds_cancel (id, label) VALUES (1,'a'),(2,'b'),(3,'c'),(4,'d'),(5,'e')`, nil, nil); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	// 1. Cancel ctx mid-stream inside QueryDirect.
	qCtx, qCancel := context.WithCancel(bg)
	defer qCancel()
	seen := 0
	n, err := sess.QueryDirect(qCtx, `SELECT id, label FROM ds_cancel ORDER BY id`, nil, nil, nil, func(vals []query.Value) error {
		seen++
		if seen == 2 {
			qCancel()
		}
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("QueryDirect mid-stream cancel err = %v, want context.Canceled", err)
	}
	if seen != 2 || n != 2 {
		t.Fatalf("QueryDirect mid-stream cancel saw=%d n=%d, want 2", seen, n)
	}

	// 2. Cancel ctx mid-stream while iterating DirectRows.NextValues.
	rCtx, rCancel := context.WithCancel(bg)
	defer rCancel()
	dr, err := sess.OpenDirectRows(rCtx, `SELECT id, label FROM ds_cancel ORDER BY id`, nil, nil)
	if err != nil {
		t.Fatalf("OpenDirectRows: %v", err)
	}
	defer dr.Close()

	var rowBuf []query.Value
	vals, ok, err := dr.NextValues(rowBuf)
	if err != nil || !ok || vals[0].I64 != 1 {
		t.Fatalf("first NextValues = (%+v, %v, %v), want id=1", vals, ok, err)
	}
	rowBuf = vals
	rCancel()
	_, ok, err = dr.NextValues(rowBuf)
	if !errors.Is(err, context.Canceled) || ok {
		t.Fatalf("canceled NextValues = (ok=%v, err=%v), want (false, context.Canceled)", ok, err)
	}
}

func TestW11_2_DirectSessionNestedQueryDirectIsolated(t *testing.T) {
	_, conn := w11_2_openTestConnector(t)
	sess, err := conn.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession: %v", err)
	}
	defer sess.Close()

	ctx := context.Background()
	if _, err := sess.ExecDirect(ctx, `CREATE TABLE ds_outer (id BIGINT PRIMARY KEY, name TEXT) ENGINE=row`, nil, nil); err != nil {
		t.Fatalf("CREATE TABLE ds_outer: %v", err)
	}
	if _, err := sess.ExecDirect(ctx, `CREATE TABLE ds_inner (k BIGINT PRIMARY KEY, v TEXT) ENGINE=row`, nil, nil); err != nil {
		t.Fatalf("CREATE TABLE ds_inner: %v", err)
	}
	if _, err := sess.ExecDirect(ctx, `INSERT INTO ds_outer (id, name) VALUES (1,'one'),(2,'two'),(3,'three')`, nil, nil); err != nil {
		t.Fatalf("INSERT ds_outer: %v", err)
	}
	if _, err := sess.ExecDirect(ctx, `INSERT INTO ds_inner (k, v) VALUES (10,'ten'),(20,'twenty')`, nil, nil); err != nil {
		t.Fatalf("INSERT ds_inner: %v", err)
	}

	var got []string
	n, err := sess.QueryDirect(ctx, `SELECT id, name FROM ds_outer ORDER BY id`, nil, nil, nil, func(outer []query.Value) error {
		idBefore := outer[0].I64
		nameBefore := outer[1].AsString()
		var innerSum int64
		if _, ierr := sess.QueryDirect(ctx, `SELECT k, v FROM ds_inner ORDER BY k`, nil, nil, nil, func(inner []query.Value) error {
			innerSum += inner[0].I64
			return nil
		}); ierr != nil {
			return ierr
		}
		// Outer row slice must remain completely intact after nested QueryDirect returns.
		if outer[0].I64 != idBefore || outer[1].AsString() != nameBefore {
			t.Fatalf("outer row clobbered by nested QueryDirect: before=(%d,%q) after=(%d,%q)",
				idBefore, nameBefore, outer[0].I64, outer[1].AsString())
		}
		got = append(got, outer[1].AsString())
		if innerSum != 30 {
			t.Fatalf("innerSum = %d, want 30", innerSum)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("outer QueryDirect: %v", err)
	}
	if n != 3 || strings.Join(got, ",") != "one,two,three" {
		t.Fatalf("outer rows = %v (n=%d), want [one two three]", got, n)
	}
}
