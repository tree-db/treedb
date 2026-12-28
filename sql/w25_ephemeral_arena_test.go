package sql

import (
	"fmt"
	"strings"
	"testing"
	"unsafe"
)

func buildW25LargeInList(count int, base int) string {
	var sb strings.Builder
	for i := 0; i < count; i++ {
		if i > 0 {
			sb.WriteString(", ")
		}
		fmt.Fprintf(&sb, "%d", base+i)
	}
	return sb.String()
}

func TestW25_ParseEphemeralAutoParamWithArena_SelectAndReuse(t *testing.T) {
	drainParserLitArenaFreelist()
	defer drainParserLitArenaFreelist()

	cache := NewParseCache(64)
	conn := &Connector{cfg: connectorConfig{parseCache: cache}}
	paramsBuf := make([]ParamValue, 0, maxAutoParamLiterals)

	// Zero-value and nil leases must be safe no-ops.
	var nilLease *EphemeralParseLease
	nilLease.Release()
	var zeroLease EphemeralParseLease
	if zeroLease.Active() {
		t.Fatalf("zero EphemeralParseLease.Active() = true, want false")
	}
	zeroLease.Release()

	// Large-literal SELECT (>= 256 B, > 16 literals) must attach sel.ephemeralArena
	// and skip ParseCache.
	q1 := "SELECT id, val FROM w25_accounts WHERE id IN (" + buildW25LargeInList(60, 10000) + ")"
	if len(q1) < ephemeralLargeLiteralSQLMinLen || len(q1) > maxAutoParamSQLLen {
		t.Fatalf("q1 len=%d, want in [%d, %d]", len(q1), ephemeralLargeLiteralSQLMinLen, maxAutoParamSQLLen)
	}

	stmt1, params1, lease1, err := conn.ParseEphemeralAutoParamWithArena(q1, nil, paramsBuf[:0])
	if err != nil {
		t.Fatalf("ParseEphemeralAutoParamWithArena(q1): %v", err)
	}
	if len(params1) != 0 {
		t.Fatalf("expected nil/empty params on large-literal bailout, got %d", len(params1))
	}
	if !lease1.Active() {
		t.Fatalf("expected active EphemeralParseLease for large-literal SELECT")
	}
	sel1, ok := stmt1.(*SelectStmt)
	if !ok {
		t.Fatalf("stmt1 type = %T, want *SelectStmt", stmt1)
	}
	if sel1.ephemeralArena == nil {
		t.Fatalf("expected sel1.ephemeralArena != nil before Release()")
	}
	arenaPtr := sel1.ephemeralArena
	if _, cached := cache.Get(q1); cached {
		t.Fatalf("large-literal SELECT unexpectedly polluted ParseCache")
	}

	// Release clears sel.ephemeralArena, deactivates lease, returns arena to
	// freelist, and is idempotent.
	lease1.Release()
	if lease1.Active() {
		t.Fatalf("lease1.Active() = true after Release(), want false")
	}
	if sel1.ephemeralArena != nil {
		t.Fatalf("sel1.ephemeralArena != nil after Release()")
	}
	lease1.Release() // idempotent second release

	// Second large-literal SELECT must reuse the exact same pooled arena.
	q2 := "SELECT id, val FROM w25_accounts WHERE id IN (" + buildW25LargeInList(60, 20000) + ")"
	stmt2, _, lease2, err := conn.ParseEphemeralAutoParamWithArena(q2, nil, paramsBuf[:0])
	if err != nil {
		t.Fatalf("ParseEphemeralAutoParamWithArena(q2): %v", err)
	}
	if !lease2.Active() {
		t.Fatalf("expected active lease2")
	}
	sel2 := stmt2.(*SelectStmt)
	if sel2.ephemeralArena != arenaPtr {
		t.Fatalf("expected arena reuse from freelist: got %p, want %p", sel2.ephemeralArena, arenaPtr)
	}
	lease2.Release()
	if sel2.ephemeralArena != nil {
		t.Fatalf("sel2.ephemeralArena != nil after Release()")
	}

	// Parse error on large-literal SQL must release the arena back to the freelist
	// and return an inactive lease.
	badSQL := "SELECT id, val FROM w25_accounts WHERE id IN (" + buildW25LargeInList(60, 30000) + ") WHERE BOGUS"
	if _, _, badLease, err := conn.ParseEphemeralAutoParamWithArena(badSQL, nil, paramsBuf[:0]); err == nil {
		t.Fatalf("expected parse error for badSQL")
	} else if badLease.Active() {
		t.Fatalf("expected inactive lease on parse error")
	}
	reacquired := acquireParserLitArena()
	if reacquired != arenaPtr {
		reacquired.release()
		t.Fatalf("expected arena returned to freelist after parse error: got %p, want %p", reacquired, arenaPtr)
	}
	reacquired.release()

	// Steady-state auto-param hit must return !lease.Active() and 0 heap allocations.
	hotSQL := "SELECT val FROM w25_accounts WHERE id = 42"
	if stmt, params, lease, err := conn.ParseEphemeralAutoParamWithArena(hotSQL, nil, paramsBuf[:0]); err != nil {
		t.Fatalf("warmup hotSQL: %v", err)
	} else if stmt == nil || len(params) != 1 || lease.Active() {
		t.Fatalf("warmup hotSQL unexpected result: stmt=%v params=%d active=%v", stmt != nil, len(params), lease.Active())
	}
	allocs := testing.AllocsPerRun(100, func() {
		stmt, params, lease, err := conn.ParseEphemeralAutoParamWithArena(hotSQL, nil, paramsBuf[:0])
		if err != nil || stmt == nil || len(params) != 1 || lease.Active() {
			t.Fatalf("unexpected auto-param hit: err=%v stmt=%v params=%d active=%v", err, stmt != nil, len(params), lease.Active())
		}
		if lease.Active() {
			l := lease
			defer l.Release()
		}
	})
	if allocs != 0 {
		t.Fatalf("steady-state auto-param hit allocs = %.2f, want 0", allocs)
	}
}

func TestW25_ParseEphemeralAutoParamWithArena_DMLAndNonDML(t *testing.T) {
	drainParserLitArenaFreelist()
	defer drainParserLitArenaFreelist()

	cache := NewParseCache(64)
	conn := &Connector{cfg: connectorConfig{parseCache: cache}}
	paramsBuf := make([]ParamValue, 0, maxAutoParamLiterals)

	// Large-literal INSERT returns an active lease with arena and releases cleanly.
	var insSB strings.Builder
	insSB.WriteString("INSERT INTO w25_items (id, val) VALUES ")
	for i := 0; i < 30; i++ {
		if i > 0 {
			insSB.WriteString(", ")
		}
		fmt.Fprintf(&insSB, "(%d, %d)", 1000+i, 2000+i)
	}
	insSQL := insSB.String()
	if len(insSQL) < ephemeralLargeLiteralSQLMinLen {
		t.Fatalf("insSQL len=%d, want >= %d", len(insSQL), ephemeralLargeLiteralSQLMinLen)
	}
	insStmt, _, insLease, err := conn.ParseEphemeralAutoParamWithArena(insSQL, nil, paramsBuf[:0])
	if err != nil {
		t.Fatalf("INSERT parse: %v", err)
	}
	if _, ok := insStmt.(*InsertStmt); !ok {
		t.Fatalf("insStmt type = %T, want *InsertStmt", insStmt)
	}
	if !insLease.Active() || insLease.sel != nil || insLease.arena == nil {
		t.Fatalf("unexpected INSERT lease state: active=%v sel=%v arena=%v", insLease.Active(), insLease.sel, insLease.arena)
	}
	arenaPtr := insLease.arena
	insLease.Release()

	// Large-literal UPDATE reuses the returned arena.
	updSQL := "UPDATE w25_items SET val = 99 WHERE id IN (" + buildW25LargeInList(60, 10000) + ")"
	updStmt, _, updLease, err := conn.ParseEphemeralAutoParamWithArena(updSQL, nil, paramsBuf[:0])
	if err != nil {
		t.Fatalf("UPDATE parse: %v", err)
	}
	if _, ok := updStmt.(*UpdateStmt); !ok {
		t.Fatalf("updStmt type = %T, want *UpdateStmt", updStmt)
	}
	if !updLease.Active() || updLease.arena != arenaPtr {
		t.Fatalf("expected UPDATE to reuse pooled arena %p, got active=%v arena=%p", arenaPtr, updLease.Active(), updLease.arena)
	}
	updLease.Release()

	// Large-literal DELETE reuses the returned arena.
	delSQL := "DELETE FROM w25_items WHERE id IN (" + buildW25LargeInList(60, 10000) + ")"
	delStmt, _, delLease, err := conn.ParseEphemeralAutoParamWithArena(delSQL, nil, paramsBuf[:0])
	if err != nil {
		t.Fatalf("DELETE parse: %v", err)
	}
	if _, ok := delStmt.(*DeleteStmt); !ok {
		t.Fatalf("delStmt type = %T, want *DeleteStmt", delStmt)
	}
	if !delLease.Active() || delLease.arena != arenaPtr {
		t.Fatalf("expected DELETE to reuse pooled arena %p, got active=%v arena=%p", arenaPtr, delLease.Active(), delLease.arena)
	}
	delLease.Release()

	// Non-SELECT/non-DML statement (> maxAutoParamSQLLen so it enters arena branch)
	// must leave the arena unpooled for GC (inactive lease).
	prepSQL := "PREPARE w25_p AS SELECT id FROM w25_items WHERE id IN (" + buildW25LargeInList(600, 100000) + ")"
	if len(prepSQL) <= maxAutoParamSQLLen {
		t.Fatalf("prepSQL len=%d, want > %d", len(prepSQL), maxAutoParamSQLLen)
	}
	prepStmt, _, prepLease, err := conn.ParseEphemeralAutoParamWithArena(prepSQL, nil, paramsBuf[:0])
	if err != nil {
		t.Fatalf("PREPARE parse: %v", err)
	}
	if _, ok := prepStmt.(*PrepareStmt); !ok {
		t.Fatalf("prepStmt type = %T, want *PrepareStmt", prepStmt)
	}
	if prepLease.Active() {
		t.Fatalf("expected inactive lease for PREPARE (arena must remain unpooled for GC)")
	}
	// Verify arenaPtr was consumed by PREPARE and NOT returned to the freelist.
	nextArena := acquireParserLitArena()
	defer nextArena.release()
	if nextArena == arenaPtr {
		t.Fatalf("PREPARE arena %p was unexpectedly returned to freelist", arenaPtr)
	}
}

func TestW25_ParseEphemeralAutoParamWithArena_EphemeralBufferImmutability(t *testing.T) {
	drainParserLitArenaFreelist()
	defer drainParserLitArenaFreelist()

	cache := NewParseCache(64)
	conn := &Connector{cfg: connectorConfig{parseCache: cache}}
	paramsBuf := make([]ParamValue, 0, maxAutoParamLiterals)

	// 1. Arena path: large-literal SELECT with string literals backed by mutable wire buffer.
	var sb strings.Builder
	sb.WriteString("SELECT id FROM w25_ephemeral_tbl WHERE tag IN (")
	for i := 0; i < 30; i++ {
		if i > 0 {
			sb.WriteString(", ")
		}
		fmt.Fprintf(&sb, "'tag_val_%02d'", i)
	}
	sb.WriteString(")")
	buf := []byte(sb.String())
	if len(buf) < ephemeralLargeLiteralSQLMinLen {
		t.Fatalf("buf len=%d, want >= %d", len(buf), ephemeralLargeLiteralSQLMinLen)
	}
	ephemeral := unsafe.String(unsafe.SliceData(buf), len(buf))

	stmt, _, lease, err := conn.ParseEphemeralAutoParamWithArena(ephemeral, nil, paramsBuf[:0])
	if err != nil {
		t.Fatalf("ParseEphemeralAutoParamWithArena(arena): %v", err)
	}
	if !lease.Active() {
		t.Fatalf("expected active lease for large-literal string SELECT")
	}
	defer lease.Release()

	// Overwrite the entire backing buffer to simulate pgwire reusing its read buffer.
	for i := range buf {
		buf[i] = 'X'
	}

	sel := stmt.(*SelectStmt)
	if sel.From.Name != "w25_ephemeral_tbl" {
		t.Fatalf("sel.From.Name corrupted after buffer overwrite: got %q, want %q", sel.From.Name, "w25_ephemeral_tbl")
	}
	inExpr, ok := sel.Where.(*InExpr)
	if !ok || len(inExpr.List) != 30 {
		t.Fatalf("unexpected WHERE AST: %T", sel.Where)
	}
	for i, expr := range inExpr.List {
		lit, ok := expr.(*LiteralExpr)
		if !ok {
			t.Fatalf("inExpr.List[%d] = %T, want *LiteralExpr", i, expr)
		}
		want := fmt.Sprintf("tag_val_%02d", i)
		if got := lit.Val.AsString(); got != want {
			t.Fatalf("inExpr.List[%d] corrupted after buffer overwrite: got %q, want %q", i, got, want)
		}
	}

	// 2. Fallback cache path: small non-auto-param query backed by mutable wire buffer.
	smallBuf := []byte("SELECT id FROM w25_small_tbl ORDER BY id LIMIT 1")
	smallEph := unsafe.String(unsafe.SliceData(smallBuf), len(smallBuf))
	smallStmt, _, smallLease, err := conn.ParseEphemeralAutoParamWithArena(smallEph, nil, paramsBuf[:0])
	if err != nil {
		t.Fatalf("ParseEphemeralAutoParamWithArena(small): %v", err)
	}
	if smallLease.Active() {
		t.Fatalf("expected inactive lease for small cached SELECT")
	}
	for i := range smallBuf {
		smallBuf[i] = 'Z'
	}
	smallSel := smallStmt.(*SelectStmt)
	if smallSel.From.Name != "w25_small_tbl" {
		t.Fatalf("smallSel.From.Name corrupted after buffer overwrite: got %q, want %q", smallSel.From.Name, "w25_small_tbl")
	}
	if _, ok := cache.Get("SELECT id FROM w25_small_tbl ORDER BY id LIMIT 1"); !ok {
		t.Fatalf("expected small query cached under cloned key")
	}
}
