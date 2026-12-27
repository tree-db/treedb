package sql

import (
	"bytes"
	"context"
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"

	"treedb.dev/query"
)

func w18_openTestConnectorWithCache(tb testing.TB, cache *ParseCache) *Connector {
	tb.Helper()
	_, baseConn := w11_2_openTestConnector(tb)
	conn := NewConnector(baseConn.mgr, WithParseCache(cache))
	tb.Cleanup(func() {
		_ = conn.Close()
	})
	return conn
}

func buildW18OversizedInsert(table string, baseID, rowCount int) string {
	var b strings.Builder
	b.Grow(rowCount*128 + 128)
	fmt.Fprintf(&b, "INSERT INTO %s (id, big_num, small_num, flag, score, label, raw, note) VALUES ", table)
	for i := 0; i < rowCount; i++ {
		if i > 0 {
			b.WriteString(", ")
		}
		id := baseID + i
		bigNum := int64(100000 + id*37)
		if i%3 == 0 {
			bigNum = -bigNum
		}
		smallNum := int64((i % 17) - 5)
		flag := i%2 == 0
		score := float64(id) + 0.25
		rawHex := fmt.Sprintf("%08x", uint32(id*2654435761))
		label := fmt.Sprintf("row_%05d_%s", id, strings.Repeat("x", 16))
		note := "NULL"
		if i%4 != 0 {
			note = fmt.Sprintf("'note_%d'", id)
		}
		fmt.Fprintf(&b, "(%d, %d, %d, %t, %.2f, '%s', '\\x%s', %s)",
			id, bigNum, smallNum, flag, score, label, rawHex, note)
	}
	return b.String()
}

func buildW18OversizedUpdateValues(table string, baseID, rowCount int) string {
	var b strings.Builder
	b.Grow(rowCount*96 + 128)
	fmt.Fprintf(&b, "UPDATE %s SET big_num = v.b, label = v.l, flag = v.f FROM (VALUES ", table)
	for i := 0; i < rowCount; i++ {
		if i > 0 {
			b.WriteString(", ")
		}
		id := baseID + i
		newBig := int64(500000 + id*13)
		newLabel := fmt.Sprintf("upd_%05d_%s", id, strings.Repeat("u", 20))
		newFlag := i%2 == 1
		fmt.Fprintf(&b, "(%d, %d, '%s', %t)", id, newBig, newLabel, newFlag)
	}
	fmt.Fprintf(&b, ") AS v(id, b, l, f) WHERE %s.id = v.id", table)
	return b.String()
}

func buildW18OversizedDeleteIn(table string, baseID, rowCount int) string {
	var b strings.Builder
	b.Grow(rowCount*16 + 128)
	fmt.Fprintf(&b, "DELETE FROM %s WHERE id IN (", table)
	for i := 0; i < rowCount; i++ {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "%d", baseID+i)
	}
	b.WriteByte(')')
	return b.String()
}

type w18Row struct {
	id       int64
	bigNum   int64
	smallNum int64
	flag     bool
	score    float64
	label    string
	raw      []byte
	hasNote  bool
	note     string
}

func w18ReadAllRows(tb testing.TB, sess *DirectSession, table string) []w18Row {
	tb.Helper()
	ctx := context.Background()
	var out []w18Row
	_, err := sess.QueryDirect(ctx,
		fmt.Sprintf("SELECT id, big_num, small_num, flag, score, label, raw, note FROM %s ORDER BY id", table),
		nil, nil, nil,
		func(vals []query.Value) error {
			r := w18Row{
				id:       vals[0].I64,
				bigNum:   vals[1].I64,
				smallNum: vals[2].I64,
				flag:     vals[3].Bool,
				score:    vals[4].F64,
				label:    string(vals[5].Bytes),
				raw:      append([]byte(nil), vals[6].Bytes...),
			}
			if vals[7].Kind != query.KindNull {
				r.hasNote = true
				r.note = string(vals[7].Bytes)
			}
			out = append(out, r)
			return nil
		},
	)
	if err != nil {
		tb.Fatalf("SELECT %s: %v", table, err)
	}
	return out
}

func w18ExpectedRow(id int, baseOffset int) w18Row {
	i := id - baseOffset
	bigNum := int64(100000 + id*37)
	if i%3 == 0 {
		bigNum = -bigNum
	}
	v := uint32(id * 2654435761)
	raw := []byte{byte(v >> 24), byte(v >> 16), byte(v >> 8), byte(v)}
	r := w18Row{
		id:       int64(id),
		bigNum:   bigNum,
		smallNum: int64((i % 17) - 5),
		flag:     i%2 == 0,
		score:    float64(id) + 0.25,
		label:    fmt.Sprintf("row_%05d_%s", id, strings.Repeat("x", 16)),
		raw:      raw,
	}
	if i%4 != 0 {
		r.hasNote = true
		r.note = fmt.Sprintf("note_%d", id)
	}
	return r
}

func w18AssertRowEqual(t *testing.T, got, want w18Row) {
	t.Helper()
	if got.id != want.id ||
		got.bigNum != want.bigNum ||
		got.smallNum != want.smallNum ||
		got.flag != want.flag ||
		got.score != want.score ||
		got.label != want.label ||
		!bytes.Equal(got.raw, want.raw) ||
		got.hasNote != want.hasNote ||
		got.note != want.note {
		t.Fatalf("row mismatch for id=%d:\n got: %+v\nwant: %+v", want.id, got, want)
	}
}

func TestW18_ParserArenaOversizedDMLParity(t *testing.T) {
	_, conn := w11_2_openTestConnector(t)
	sess, err := conn.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession: %v", err)
	}
	defer sess.Close()

	ctx := context.Background()
	if _, err := sess.ExecDirect(ctx, `
		CREATE TABLE w18_dml (
			id BIGINT PRIMARY KEY,
			big_num BIGINT,
			small_num BIGINT,
			flag BOOLEAN,
			score DOUBLE PRECISION,
			label TEXT,
			raw BYTEA,
			note TEXT
		) ENGINE=row
	`, nil, nil); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}

	const batchRows = 80
	ins1 := buildW18OversizedInsert("w18_dml", 100000, batchRows)
	ins2 := buildW18OversizedInsert("w18_dml", 200000, batchRows)
	ins3 := buildW18OversizedInsert("w18_dml", 300000, batchRows)
	if len(ins1) <= maxAutoParamSQLLen || len(ins2) <= maxAutoParamSQLLen || len(ins3) <= maxAutoParamSQLLen {
		t.Fatalf("expected oversized inserts > %d bytes, got %d/%d/%d", maxAutoParamSQLLen, len(ins1), len(ins2), len(ins3))
	}

	// Verify AST parity against ParseUncached before release.
	uncachedStmt, err := ParseUncached(ins1)
	if err != nil {
		t.Fatalf("ParseUncached: %v", err)
	}
	arena := acquireParserLitArena()
	arenaStmt, err := parseSQLWithLitArena(strings.Clone(ins1), true, arena)
	if err != nil {
		arena.release()
		t.Fatalf("parseSQLWithLitArena: %v", err)
	}
	if !reflect.DeepEqual(arenaStmt, uncachedStmt) {
		arena.release()
		t.Fatalf("AST mismatch between parseSQLWithLitArena and ParseUncached")
	}
	arena.release()

	// Execute three consecutive oversized INSERTs reusing the arena pool.
	for i, q := range []string{ins1, ins2, ins3} {
		n, err := sess.ExecDirect(ctx, q, nil, nil)
		if err != nil {
			t.Fatalf("INSERT batch %d: %v", i+1, err)
		}
		if n != batchRows {
			t.Fatalf("INSERT batch %d affected %d rows, want %d", i+1, n, batchRows)
		}
	}

	// Execute oversized UPDATE ... FROM (VALUES ...) on batch 2.
	upd := buildW18OversizedUpdateValues("w18_dml", 200000, batchRows)
	if len(upd) <= maxAutoParamSQLLen {
		t.Fatalf("expected oversized update > %d bytes, got %d", maxAutoParamSQLLen, len(upd))
	}
	updUncached, err := ParseUncached(upd)
	if err != nil {
		t.Fatalf("ParseUncached(update): %v", err)
	}
	arena = acquireParserLitArena()
	updArena, err := parseSQLWithLitArena(strings.Clone(upd), true, arena)
	if err != nil {
		arena.release()
		t.Fatalf("parseSQLWithLitArena(update): %v", err)
	}
	if !reflect.DeepEqual(updArena, updUncached) {
		arena.release()
		t.Fatalf("UPDATE AST mismatch between parseSQLWithLitArena and ParseUncached")
	}
	arena.release()

	n, err := sess.ExecDirect(ctx, upd, nil, nil)
	if err != nil {
		t.Fatalf("UPDATE ... FROM (VALUES ...): %v", err)
	}
	if n != batchRows {
		t.Fatalf("UPDATE affected %d rows, want %d", n, batchRows)
	}

	// Execute oversized DELETE ... WHERE id IN (...) removing batch 3.
	del := buildW18OversizedDeleteIn("w18_dml", 300000, 600)
	if len(del) <= maxAutoParamSQLLen {
		t.Fatalf("expected oversized delete > %d bytes, got %d", maxAutoParamSQLLen, len(del))
	}
	n, err = sess.ExecDirect(ctx, del, nil, nil)
	if err != nil {
		t.Fatalf("DELETE: %v", err)
	}
	if n != batchRows {
		t.Fatalf("DELETE affected %d rows, want %d", n, batchRows)
	}

	// Verify exact surviving rows (batch 1 untouched, batch 2 updated, batch 3 deleted).
	rows := w18ReadAllRows(t, sess, "w18_dml")
	if len(rows) != batchRows*2 {
		t.Fatalf("got %d rows, want %d", len(rows), batchRows*2)
	}
	for i := 0; i < batchRows; i++ {
		w18AssertRowEqual(t, rows[i], w18ExpectedRow(100000+i, 100000))
	}
	for i := 0; i < batchRows; i++ {
		id := 200000 + i
		want := w18ExpectedRow(id, 200000)
		want.bigNum = int64(500000 + id*13)
		want.label = fmt.Sprintf("upd_%05d_%s", id, strings.Repeat("u", 20))
		want.flag = i%2 == 1
		w18AssertRowEqual(t, rows[batchRows+i], want)
	}

	// Pre-populate ParseCache with an oversized INSERT and verify cache hit path executes cleanly.
	insCached := buildW18OversizedInsert("w18_dml", 400000, batchRows)
	cachedStmt, err := conn.cfg.parseCache.Parse(insCached)
	if err != nil {
		t.Fatalf("parseCache.Parse: %v", err)
	}
	if cachedStmt == nil {
		t.Fatalf("expected non-nil cachedStmt")
	}
	if n, err := sess.ExecDirect(ctx, insCached, nil, nil); err != nil || n != batchRows {
		t.Fatalf("cached oversized INSERT = (%d, %v), want (%d, nil)", n, err, batchRows)
	}
}

func TestW18_ParserArenaReleaseClearsAndCapsChunks(t *testing.T) {
	// nil and empty arena release must be safe no-ops.
	var nilArena *parserLitArena
	nilArena.release()
	empty := acquireParserLitArena()
	empty.release()

	a := &parserLitArena{}
	totalChunks := parserLitArenaMaxChunks + 4
	totalAllocs := (totalChunks-1)*parserLitArenaChunkCap + 17
	var firstPGArray *LiteralExpr
	for i := 0; i < totalAllocs; i++ {
		var v query.Value
		switch i % 3 {
		case 0:
			v = query.StringValue(fmt.Sprintf("lit_%d", i))
		case 1:
			v = query.BytesValue([]byte{byte(i), byte(i >> 8)})
		default:
			v = query.Int64Value(int64(100000 + i))
		}
		e := a.alloc(v)
		if i == 0 {
			e.AsPGArray = true
			firstPGArray = e
		}
	}
	if len(a.chunks) != totalChunks {
		t.Fatalf("len(a.chunks) = %d, want %d", len(a.chunks), totalChunks)
	}
	if !firstPGArray.AsPGArray {
		t.Fatalf("expected AsPGArray=true before release")
	}

	origLen := len(a.chunks)
	origAll := a.chunks[:origLen:cap(a.chunks)]
	a.release()

	if a.cur != 0 {
		t.Fatalf("a.cur after release = %d, want 0", a.cur)
	}
	if len(a.chunks) != parserLitArenaMaxChunks {
		t.Fatalf("len(a.chunks) after release = %d, want %d", len(a.chunks), parserLitArenaMaxChunks)
	}
	var zeroLit LiteralExpr
	for i := 0; i < parserLitArenaMaxChunks; i++ {
		ch := a.chunks[i]
		if len(ch) != 0 {
			t.Fatalf("chunk %d len after release = %d, want 0", i, len(ch))
		}
		if cap(ch) != parserLitArenaChunkCap {
			t.Fatalf("chunk %d cap after release = %d, want %d", i, cap(ch), parserLitArenaChunkCap)
		}
		full := ch[:cap(ch)]
		for j := range full {
			if full[j].Val.Kind != zeroLit.Val.Kind ||
				full[j].Val.I64 != 0 ||
				full[j].Val.U64 != 0 ||
				full[j].Val.F64 != 0 ||
				full[j].Val.Bool ||
				full[j].Val.Bytes != nil ||
				full[j].Val.Elems != nil ||
				full[j].AsPGArray {
				t.Fatalf("chunk[%d][%d] not cleared after release: %+v", i, j, full[j])
			}
		}
	}
	for i := parserLitArenaMaxChunks; i < origLen; i++ {
		if origAll[i] != nil {
			t.Fatalf("backing array slot %d beyond cap not nil'd after release (len=%d cap=%d)", i, len(origAll[i]), cap(origAll[i]))
		}
	}

	// Verify malformed oversized SQL releases arena cleanly without affecting later DML.
	_, conn := w11_2_openTestConnector(t)
	sess, err := conn.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession: %v", err)
	}
	defer sess.Close()
	ctx := context.Background()
	if _, err := sess.ExecDirect(ctx, `
		CREATE TABLE w18_err (
			id BIGINT PRIMARY KEY,
			big_num BIGINT,
			small_num BIGINT,
			flag BOOLEAN,
			score DOUBLE PRECISION,
			label TEXT,
			raw BYTEA,
			note TEXT
		) ENGINE=row
	`, nil, nil); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	bad := buildW18OversizedInsert("w18_err", 100000, 60) + ", (999999,"
	if len(bad) <= maxAutoParamSQLLen {
		t.Fatalf("expected malformed SQL > %d bytes, got %d", maxAutoParamSQLLen, len(bad))
	}
	if _, err := sess.ExecDirect(ctx, bad, nil, nil); err == nil {
		t.Fatalf("expected parse error for malformed oversized INSERT")
	}
	good := buildW18OversizedInsert("w18_err", 100000, 60)
	if n, err := sess.ExecDirect(ctx, good, nil, nil); err != nil || n != 60 {
		t.Fatalf("subsequent valid oversized INSERT = (%d, %v), want (60, nil)", n, err)
	}
}

func TestW18_ParserArenaDoesNotEvictParseCache(t *testing.T) {
	const cacheCap = 8
	cache := NewParseCache(cacheCap)
	conn := w18_openTestConnectorWithCache(t, cache)
	sess, err := conn.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession: %v", err)
	}
	defer sess.Close()

	ctx := context.Background()
	if _, err := sess.ExecDirect(ctx, `
		CREATE TABLE w18_cache (
			id BIGINT PRIMARY KEY,
			big_num BIGINT,
			small_num BIGINT,
			flag BOOLEAN,
			score DOUBLE PRECISION,
			label TEXT,
			raw BYTEA,
			note TEXT
		) ENGINE=row
	`, nil, nil); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	cache.Clear()

	// Populate all cacheCap slots with hot small queries and mark referenced.
	hotKeys := make([]string, cacheCap)
	for i := 0; i < cacheCap; i++ {
		q := fmt.Sprintf("SELECT id FROM w18_cache WHERE id = %d", 50000+i)
		hotKeys[i] = q
		if _, err := cache.Parse(q); err != nil {
			t.Fatalf("cache.Parse(%q): %v", q, err)
		}
		if _, ok := cache.Get(q); !ok {
			t.Fatalf("expected hot key %d in cache", i)
		}
	}

	// Execute 32 unique oversized (> 4096 B) INSERTs; none may enter ParseCache.
	const numOversized = 32
	oversized := make([]string, numOversized)
	for i := 0; i < numOversized; i++ {
		q := buildW18OversizedInsert("w18_cache", 100000+i*100, 60)
		if len(q) <= maxAutoParamSQLLen {
			t.Fatalf("expected oversized insert %d > %d bytes, got %d", i, maxAutoParamSQLLen, len(q))
		}
		oversized[i] = q
		if _, err := sess.ExecDirect(ctx, q, nil, nil); err != nil {
			t.Fatalf("oversized INSERT %d: %v", i, err)
		}
	}

	for i, k := range hotKeys {
		if _, ok := cache.Get(k); !ok {
			t.Fatalf("hot key %d was evicted by oversized ephemeral DML: %q", i, k)
		}
	}
	for i, q := range oversized {
		if _, ok := cache.Get(q); ok {
			t.Fatalf("oversized ephemeral DML %d unexpectedly cached in ParseCache", i)
		}
	}

	// Verify <= maxAutoParamSQLLen non-auto-param DML still populates ParseCache.
	var sb strings.Builder
	sb.WriteString("INSERT INTO w18_cache (id) VALUES ")
	for i := 0; i < maxAutoParamLiterals+2; i++ {
		if i > 0 {
			sb.WriteString(", ")
		}
		fmt.Fprintf(&sb, "(%d)", 900000+i)
	}
	smallMulti := sb.String()
	if len(smallMulti) > maxAutoParamSQLLen {
		t.Fatalf("expected smallMulti <= %d bytes, got %d", maxAutoParamSQLLen, len(smallMulti))
	}
	if _, err := sess.ExecDirect(ctx, smallMulti, nil, nil); err != nil {
		t.Fatalf("smallMulti INSERT: %v", err)
	}
	if _, ok := cache.Get(smallMulti); !ok {
		t.Fatalf("expected <= maxAutoParamSQLLen statement to remain cached")
	}
}

func TestW18_ParserArenaPublicAPIsAndPrepareSafety(t *testing.T) {
	_, conn := w11_2_openTestConnector(t)
	sess, err := conn.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession: %v", err)
	}
	defer sess.Close()

	ctx := context.Background()
	for _, tbl := range []string{"w18_prep", "w18_flood"} {
		if _, err := sess.ExecDirect(ctx, fmt.Sprintf(`
			CREATE TABLE %s (
				id BIGINT PRIMARY KEY,
				big_num BIGINT,
				small_num BIGINT,
				flag BOOLEAN,
				score DOUBLE PRECISION,
				label TEXT,
				raw BYTEA,
				note TEXT
			) ENGINE=row
		`, tbl), nil, nil); err != nil {
			t.Fatalf("CREATE TABLE %s: %v", tbl, err)
		}
	}

	const prepRows = 80
	innerInsert := buildW18OversizedInsert("w18_prep", 100000, prepRows)
	prepareSQL := "PREPARE p_big AS " + innerInsert
	if len(prepareSQL) <= maxAutoParamSQLLen {
		t.Fatalf("expected oversized PREPARE > %d bytes, got %d", maxAutoParamSQLLen, len(prepareSQL))
	}

	// Verify public parse APIs remain independent and safe to retain.
	pubParse, err := Parse(innerInsert)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	pubEph, err := ParseEphemeral(innerInsert)
	if err != nil {
		t.Fatalf("ParseEphemeral: %v", err)
	}
	pubUncached, err := ParseUncached(innerInsert)
	if err != nil {
		t.Fatalf("ParseUncached: %v", err)
	}

	// Execute oversized PREPARE via DirectSession (MUST NOT release arena!).
	if _, err := sess.ExecDirect(ctx, prepareSQL, nil, nil); err != nil {
		t.Fatalf("PREPARE p_big: %v", err)
	}

	// Flood arena pool with many unrelated oversized INSERTs + GC.
	for i := 0; i < 25; i++ {
		flood := buildW18OversizedInsert("w18_flood", 200000+i*100, 60)
		if _, err := sess.ExecDirect(ctx, flood, nil, nil); err != nil {
			t.Fatalf("flood INSERT %d: %v", i, err)
		}
	}
	runtime.GC()

	// Execute p_big three times; every row must match exact original literals.
	for execNum := 1; execNum <= 3; execNum++ {
		if _, err := sess.ExecDirect(ctx, "DELETE FROM w18_prep", nil, nil); err != nil {
			t.Fatalf("DELETE before EXECUTE #%d: %v", execNum, err)
		}
		n, err := sess.ExecDirect(ctx, "EXECUTE p_big", nil, nil)
		if err != nil {
			t.Fatalf("EXECUTE p_big #%d: %v", execNum, err)
		}
		if n != prepRows {
			t.Fatalf("EXECUTE p_big #%d affected %d rows, want %d", execNum, n, prepRows)
		}
		rows := w18ReadAllRows(t, sess, "w18_prep")
		if len(rows) != prepRows {
			t.Fatalf("EXECUTE p_big #%d read %d rows, want %d", execNum, len(rows), prepRows)
		}
		for i := 0; i < prepRows; i++ {
			w18AssertRowEqual(t, rows[i], w18ExpectedRow(100000+i, 100000))
		}
	}

	// Public ASTs retained across arena flooding must still match a fresh ParseUncached.
	fresh, err := ParseUncached(innerInsert)
	if err != nil {
		t.Fatalf("fresh ParseUncached: %v", err)
	}
	for name, st := range map[string]Stmt{"Parse": pubParse, "ParseEphemeral": pubEph, "ParseUncached": pubUncached} {
		if !reflect.DeepEqual(st, fresh) {
			t.Fatalf("public API %s AST drifted after arena pool churn", name)
		}
	}

	if _, err := sess.ExecDirect(ctx, "DEALLOCATE p_big", nil, nil); err != nil {
		t.Fatalf("DEALLOCATE p_big: %v", err)
	}
}

func TestW18_ParserArenaConcurrentRace(t *testing.T) {
	_, conn := w11_2_openTestConnector(t)
	ctx := context.Background()

	const workers = 8
	const batchesPerWorker = 10
	const rowsPerBatch = 60

	setupSess, err := conn.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession(setup): %v", err)
	}
	for w := 0; w < workers; w++ {
		if _, err := setupSess.ExecDirect(ctx, fmt.Sprintf(`
			CREATE TABLE w18_race_%d (
				id BIGINT PRIMARY KEY,
				big_num BIGINT,
				small_num BIGINT,
				flag BOOLEAN,
				score DOUBLE PRECISION,
				label TEXT,
				raw BYTEA,
				note TEXT
			) ENGINE=row
		`, w), nil, nil); err != nil {
			_ = setupSess.Close()
			t.Fatalf("CREATE TABLE w18_race_%d: %v", w, err)
		}
	}
	if _, err := setupSess.ExecDirect(ctx, `
		CREATE TABLE w18_race_prep (
			id BIGINT PRIMARY KEY,
			big_num BIGINT,
			small_num BIGINT,
			flag BOOLEAN,
			score DOUBLE PRECISION,
			label TEXT,
			raw BYTEA,
			note TEXT
		) ENGINE=row
	`, nil, nil); err != nil {
		_ = setupSess.Close()
		t.Fatalf("CREATE TABLE w18_race_prep: %v", err)
	}
	_ = setupSess.Close()

	errCh := make(chan error, workers+1)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			sess, err := conn.OpenDirectSession()
			if err != nil {
				errCh <- err
				return
			}
			defer sess.Close()
			tbl := fmt.Sprintf("w18_race_%d", workerID)
			for b := 0; b < batchesPerWorker; b++ {
				baseID := (workerID*100000 + b*1000) + 100000
				ins := buildW18OversizedInsert(tbl, baseID, rowsPerBatch)
				if n, err := sess.ExecDirect(ctx, ins, nil, nil); err != nil || n != rowsPerBatch {
					errCh <- fmt.Errorf("worker %d batch %d INSERT: n=%d err=%v", workerID, b, n, err)
					return
				}
				if b%2 == 0 {
					upd := buildW18OversizedUpdateValues(tbl, baseID, rowsPerBatch)
					if n, err := sess.ExecDirect(ctx, upd, nil, nil); err != nil || n != rowsPerBatch {
						errCh <- fmt.Errorf("worker %d batch %d UPDATE: n=%d err=%v", workerID, b, n, err)
						return
					}
				}
				if b%3 == 0 {
					del := buildW18OversizedDeleteIn(tbl, baseID, 600)
					if n, err := sess.ExecDirect(ctx, del, nil, nil); err != nil || n != rowsPerBatch {
						errCh <- fmt.Errorf("worker %d batch %d DELETE: n=%d err=%v", workerID, b, n, err)
						return
					}
				}
			}
		}(w)
	}

	// Concurrent oversized PREPARE + repeated EXECUTE against w18_race_prep.
	wg.Add(1)
	go func() {
		defer wg.Done()
		sess, err := conn.OpenDirectSession()
		if err != nil {
			errCh <- err
			return
		}
		defer sess.Close()
		const prepRows = 70
		prepSQL := "PREPARE p_race AS " + buildW18OversizedInsert("w18_race_prep", 500000, prepRows)
		if _, err := sess.ExecDirect(ctx, prepSQL, nil, nil); err != nil {
			errCh <- fmt.Errorf("PREPARE p_race: %v", err)
			return
		}
		for i := 0; i < 6; i++ {
			if _, err := sess.ExecDirect(ctx, "DELETE FROM w18_race_prep", nil, nil); err != nil {
				errCh <- fmt.Errorf("DELETE w18_race_prep #%d: %v", i, err)
				return
			}
			if n, err := sess.ExecDirect(ctx, "EXECUTE p_race", nil, nil); err != nil || n != prepRows {
				errCh <- fmt.Errorf("EXECUTE p_race #%d: n=%d err=%v", i, n, err)
				return
			}
		}
	}()

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent race error: %v", err)
	}

	verifySess, err := conn.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession(verify): %v", err)
	}
	defer verifySess.Close()
	prepRows := w18ReadAllRows(t, verifySess, "w18_race_prep")
	if len(prepRows) != 70 {
		t.Fatalf("w18_race_prep rows = %d, want 70", len(prepRows))
	}
	for i := range prepRows {
		w18AssertRowEqual(t, prepRows[i], w18ExpectedRow(500000+i, 500000))
	}
	for w := 0; w < workers; w++ {
		tbl := fmt.Sprintf("w18_race_%d", w)
		rows := w18ReadAllRows(t, verifySess, tbl)
		wantCount := 0
		for b := 0; b < batchesPerWorker; b++ {
			if b%3 == 0 {
				continue
			}
			wantCount += rowsPerBatch
		}
		if len(rows) != wantCount {
			t.Fatalf("%s row count = %d, want %d", tbl, len(rows), wantCount)
		}
	}
}

func BenchmarkW18_ParserArenaOversizedInsert(b *testing.B) {
	q := buildW18OversizedInsert("w18_bench", 100000, 120)
	b.Run("no_arena", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			stmt, err := parseSQL(q, true)
			if err != nil || stmt == nil {
				b.Fatalf("parseSQL: %v", err)
			}
		}
	})
	b.Run("lit_arena", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			arena := acquireParserLitArena()
			stmt, err := parseSQLWithLitArena(q, true, arena)
			if err != nil || stmt == nil {
				arena.release()
				b.Fatalf("parseSQLWithLitArena: %v", err)
			}
			arena.release()
		}
	})
}

func BenchmarkW18_ParserArenaOversizedUpdateValues(b *testing.B) {
	q := buildW18OversizedUpdateValues("w18_bench", 100000, 120)
	b.Run("no_arena", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			stmt, err := parseSQL(q, true)
			if err != nil || stmt == nil {
				b.Fatalf("parseSQL: %v", err)
			}
		}
	})
	b.Run("lit_arena", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			arena := acquireParserLitArena()
			stmt, err := parseSQLWithLitArena(q, true, arena)
			if err != nil || stmt == nil {
				arena.release()
				b.Fatalf("parseSQLWithLitArena: %v", err)
			}
			arena.release()
		}
	})
}
