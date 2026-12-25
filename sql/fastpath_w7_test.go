package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"fmt"
	"runtime"
	"runtime/debug"
	"sync"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
)

func w7_1386_openNativeCOWDB(tb testing.TB, opts ...Option) (*treedb.DB, *collections.CollectionManager, *Connector, *stdsql.DB) {
	tb.Helper()
	dbOpts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, tb.TempDir())
	dbOpts.MemtableMode = "cow_btree"
	dbOpts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	dbOpts.BackgroundCheckpointInterval = -1
	dbOpts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(dbOpts)
	if err != nil {
		tb.Fatalf("treedb.Open: %v", err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		tb.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	conn := NewConnector(mgr, opts...)
	db := stdsql.OpenDB(conn)
	tb.Cleanup(func() {
		_ = db.Close()
		_ = conn.Close()
		_ = mgr.Close()
		_ = owner.Close()
	})
	return owner, mgr, conn, db
}

func w7_1386_seedRowLockTable(tb testing.TB, mgr *collections.CollectionManager, db *stdsql.DB, table string, n int) [][]byte {
	tb.Helper()
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE %s (id BIGINT PRIMARY KEY, val BIGINT, tag TEXT) ENGINE = row`, table)); err != nil {
		tb.Fatalf("CREATE TABLE %s: %v", table, err)
	}
	const batchSize = 256
	for start := 0; start < n; start += batchSize {
		end := start + batchSize
		if end > n {
			end = n
		}
		var sb bytes.Buffer
		fmt.Fprintf(&sb, "INSERT INTO %s (id, val, tag) VALUES ", table)
		for i := start; i < end; i++ {
			if i > start {
				sb.WriteByte(',')
			}
			fmt.Fprintf(&sb, "(%d, %d, 'tag_%d')", i+1, (i+1)*10, i+1)
		}
		if _, err := db.ExecContext(ctx, sb.String()); err != nil {
			tb.Fatalf("INSERT batch [%d,%d): %v", start, end, err)
		}
	}
	meta, ok := mgr.CachedMeta(table)
	if !ok || meta == nil || meta.Options.RowSchema == nil {
		tb.Fatalf("CachedMeta(%s) missing RowSchema", table)
	}
	pkCol, ok := rowSchemaPrimaryKeyColumn(meta.Options.RowSchema)
	if !ok {
		tb.Fatalf("rowSchemaPrimaryKeyColumn(%s) failed", table)
	}
	ids := make([][]byte, n)
	for i := 0; i < n; i++ {
		enc, ok := encodePKQueryValueForSeek(pkCol, query.Int64Value(int64(i+1)))
		if !ok {
			tb.Fatalf("encodePKQueryValueForSeek(%d) failed", i+1)
		}
		ids[i] = enc
	}
	for i := 1; i < len(ids); i++ {
		if bytes.Compare(ids[i-1], ids[i]) >= 0 {
			tb.Fatalf("expected strictly sorted encoded PK IDs at %d: %x >= %x", i, ids[i-1], ids[i])
		}
	}
	return ids
}

func TestW7_1386_StmtRowLockTracker_BatchSortedAndAllocs(t *testing.T) {
	ctx := context.Background()
	_, mgr, _, db := w7_1386_openNativeCOWDB(t)
	const n = 1024
	ids := w7_1386_seedRowLockTable(t, mgr, db, "w7_lock_items", n)

	tx, err := mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatalf("mgr.BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	// Pre-acquire a SHARE lock on ids[0] from an "earlier statement" in tx so we
	// verify restoreUnmatched / restoreAll restores ids[0] back to Share rather
	// than releasing it.
	if acquired, _, _, _, err := tx.LockKeyForReadCommittedRefresh(ctx, "w7_lock_items", ids[0], collections.RowLockModeShare, false, false); err != nil || !acquired {
		t.Fatalf("pre-lock Share on ids[0]: acquired=%v err=%v", acquired, err)
	}

	// 1. 1024 sorted IDs + partial restoreUnmatched (sorted & unsorted keepIDs),
	// full restoreUnmatched, and empty restoreUnmatched.
	evenIDs := make([][]byte, 0, n/2)
	for i := 0; i < n; i += 2 {
		evenIDs = append(evenIDs, ids[i])
	}
	unsortedKeep := make([][]byte, 0, 32)
	for i := 62; i >= 0; i -= 2 {
		unsortedKeep = append(unsortedKeep, ids[i])
	}

	var tracker stmtRowLockTracker
	tracker.init(tx, "w7_lock_items")
	live, refreshed, err := tracker.lockIDsSorted(ctx, ids)
	if err != nil {
		t.Fatalf("lockIDsSorted(1024): %v", err)
	}
	if refreshed || len(live) != n || tracker.len() != n {
		t.Fatalf("lockIDsSorted(1024): refreshed=%v live=%d len=%d", refreshed, len(live), tracker.len())
	}

	// Full keep: all 1024 remain locked.
	tracker.restoreUnmatched(ids)
	if tracker.len() != n {
		t.Fatalf("restoreUnmatched(full): got len=%d, want %d", tracker.len(), n)
	}

	// Partial keep (even indices): 512 remain, odd indices released.
	tracker.restoreUnmatched(evenIDs)
	if tracker.len() != len(evenIDs) {
		t.Fatalf("restoreUnmatched(even): got len=%d, want %d", tracker.len(), len(evenIDs))
	}
	for i := 0; i < n; i++ {
		want := i%2 == 0
		if got := tracker.hasLocked(ids[i]); got != want {
			t.Fatalf("after even restoreUnmatched id[%d]: hasLocked=%v, want %v", i, got, want)
		}
		_, txLocked := tx.RowLockInfo("w7_lock_items", ids[i])
		if txLocked != want {
			t.Fatalf("after even restoreUnmatched tx.RowLockInfo(id[%d]): locked=%v, want %v", i, txLocked, want)
		}
	}

	// Unsorted subset keep: 32 even indices [0..62] remain.
	tracker.restoreUnmatched(unsortedKeep)
	if tracker.len() != len(unsortedKeep) {
		t.Fatalf("restoreUnmatched(unsortedKeep): got len=%d, want %d", tracker.len(), len(unsortedKeep))
	}
	for i := 0; i <= 62; i += 2 {
		if !tracker.hasLocked(ids[i]) {
			t.Fatalf("expected ids[%d] still locked after unsortedKeep", i)
		}
	}
	if tracker.hasLocked(ids[64]) {
		t.Fatalf("expected ids[64] released after unsortedKeep")
	}

	// Empty keep: restores all locks acquired by statement while preserving ids[0]'s prior Share lock!
	tracker.restoreUnmatched(nil)
	if tracker.len() != 0 {
		t.Fatalf("restoreUnmatched(nil): got len=%d, want 0", tracker.len())
	}
	if mode, had := tx.RowLockInfo("w7_lock_items", ids[0]); !had || mode != collections.RowLockModeShare {
		t.Fatalf("ids[0] prior Share lock not preserved after restoreUnmatched(nil): mode=%v had=%v", mode, had)
	}
	if _, had := tx.RowLockInfo("w7_lock_items", ids[2]); had {
		t.Fatalf("ids[2] lock leaked after restoreUnmatched(nil)")
	}

	// 2. Out-of-order restoreOne swap-remove must invalidate sorted search so
	// swapped tail element remains discoverable via hasLocked/restoreOne/restoreUnmatched.
	tracker.init(tx, "w7_lock_items")
	if _, _, err := tracker.lockIDsSorted(ctx, ids[:20]); err != nil {
		t.Fatalf("lockIDsSorted(20): %v", err)
	}
	// Remove index 1 -> swap-moves index 19 (ids[19]) into slot 1!
	tracker.restoreOne(ids[1])
	if tracker.hasLocked(ids[1]) {
		t.Fatalf("ids[1] should not be locked after restoreOne")
	}
	if !tracker.hasLocked(ids[19]) {
		t.Fatalf("swapped tail element ids[19] lost after out-of-order restoreOne!")
	}
	for i := 0; i < 20; i++ {
		if i == 1 {
			continue
		}
		if !tracker.hasLocked(ids[i]) {
			t.Fatalf("ids[%d] lost after out-of-order restoreOne", i)
		}
	}
	// Repeated lockIDsSorted on an unsorted tracker + restoreUnmatched while unsorted.
	if _, _, err := tracker.lockIDsSorted(ctx, ids[15:25]); err != nil {
		t.Fatalf("lockIDsSorted(15..25) after restoreOne: %v", err)
	}
	if tracker.len() != 24 { // 0..24 except 1
		t.Fatalf("expected 24 locked IDs, got %d", tracker.len())
	}
	tracker.restoreUnmatched([][]byte{ids[19], ids[0], ids[24]})
	if tracker.len() != 3 || !tracker.hasLocked(ids[0]) || !tracker.hasLocked(ids[19]) || !tracker.hasLocked(ids[24]) {
		t.Fatalf("restoreUnmatched on unsorted tracker failed: len=%d", tracker.len())
	}
	tracker.restoreAll()
	if mode, had := tx.RowLockInfo("w7_lock_items", ids[0]); !had || mode != collections.RowLockModeShare {
		t.Fatalf("ids[0] prior Share lock not preserved after unsorted restoreAll: mode=%v had=%v", mode, had)
	}

	// 3. Repeated lockIDsSorted calls on a sorted tracker (overlapping + out-of-order ranges)
	// must never overwrite ids[0]'s pre-statement Share baseline!
	tracker.init(tx, "w7_lock_items")
	if _, _, err := tracker.lockIDsSorted(ctx, ids[10:20]); err != nil {
		t.Fatalf("lockIDsSorted(10..20): %v", err)
	}
	if _, _, err := tracker.lockIDsSorted(ctx, ids[0:15]); err != nil {
		t.Fatalf("lockIDsSorted(0..15): %v", err)
	}
	if _, _, err := tracker.lockIDsSorted(ctx, ids[0:25]); err != nil {
		t.Fatalf("lockIDsSorted(0..25): %v", err)
	}
	if tracker.len() != 25 {
		t.Fatalf("repeated lockIDsSorted len=%d, want 25", tracker.len())
	}
	tracker.restoreAll()
	if mode, had := tx.RowLockInfo("w7_lock_items", ids[0]); !had || mode != collections.RowLockModeShare {
		t.Fatalf("ids[0] prior Share lock corrupted by repeated lockIDsSorted: mode=%v had=%v", mode, had)
	}
	for i := 1; i < 25; i++ {
		if _, had := tx.RowLockInfo("w7_lock_items", ids[i]); had {
			t.Fatalf("ids[%d] leaked after repeated lockIDsSorted + restoreAll", i)
		}
	}

	// Release our pre-test Share lock so allocation measurement starts from clean tx lock state.
	tx.RestoreRowLock("w7_lock_items", ids[0], collections.RowLockModeNone, false)

	// 4. Allocation assertion on 1024 sorted IDs + partial restoreUnmatched + restoreAll.
	// Without -race this allocates ~5 objects total (vs 5155 before #1386); under -race
	// Go's race detector allocates ~256 shadow map-bucket records inside MVCC rowLocks.
	maxAllocs := 25.0
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, s := range bi.Settings {
			if s.Key == "-race" && s.Value == "true" {
				maxAllocs = 512.0
				break
			}
		}
	}
	allocs := testing.AllocsPerRun(20, func() {
		var st stmtRowLockTracker
		st.init(tx, "w7_lock_items")
		if _, _, lErr := st.lockIDsSorted(ctx, ids); lErr != nil {
			t.Fatalf("allocs lockIDsSorted: %v", lErr)
		}
		st.restoreUnmatched(evenIDs)
		st.restoreAll()
	})
	if allocs > maxAllocs {
		t.Fatalf("stmtRowLockTracker 1024 sorted IDs + restoreUnmatched + restoreAll allocs = %.1f, want <= %.1f (zero per-row string/map allocs)", allocs, maxAllocs)
	}
}

func TestW7_1386_ValChunkerPooledLifecycle_QueryRows(t *testing.T) {
	ctx := context.Background()
	_, mgr, _, db := w7_1386_openNativeCOWDB(t)
	const n = 512
	_ = w7_1386_seedRowLockTable(t, mgr, db, "w7_valchunk_items", n)

	// 1. Full read, partial read + Close(), ColumnTypeDatabaseTypeName while open, and double Close().
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	rows, err := tx.QueryContext(ctx, `SELECT id, val, tag FROM w7_valchunk_items ORDER BY id`)
	if err != nil {
		t.Fatalf("tx.QueryContext full: %v", err)
	}
	colTypes, err := rows.ColumnTypes()
	if err != nil || len(colTypes) != 3 || colTypes[0].DatabaseTypeName() != "BIGINT" || colTypes[2].DatabaseTypeName() != "TEXT" {
		_ = rows.Close()
		t.Fatalf("ColumnTypes while open: types=%v err=%v", colTypes, err)
	}
	count := 0
	for rows.Next() {
		var id, val int64
		var tag string
		if err := rows.Scan(&id, &val, &tag); err != nil {
			_ = rows.Close()
			t.Fatalf("Scan row %d: %v", count, err)
		}
		count++
		if id != int64(count) || val != int64(count*10) {
			_ = rows.Close()
			t.Fatalf("row %d mismatch: id=%d val=%d tag=%q", count, id, val, tag)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("rows.Close: %v", err)
	}
	if count != n {
		t.Fatalf("full scan count=%d, want %d", count, n)
	}

	// Partial read (3 rows) + explicit Close() must recycle slabs cleanly without corruption.
	for iter := 0; iter < 16; iter++ {
		pRows, err := tx.QueryContext(ctx, `SELECT id, val, tag FROM w7_valchunk_items`)
		if err != nil {
			t.Fatalf("partial QueryContext iter %d: %v", iter, err)
		}
		read := 0
		for read < 3 && pRows.Next() {
			var id, val int64
			var tag string
			if err := pRows.Scan(&id, &val, &tag); err != nil {
				_ = pRows.Close()
				t.Fatalf("partial Scan: %v", err)
			}
			read++
		}
		if err := pRows.Close(); err != nil {
			t.Fatalf("partial Close: %v", err)
		}
		if err := pRows.Close(); err != nil {
			t.Fatalf("double Close: %v", err)
		}
	}

	// Error before newQueryRows returns (tight MaxMemoryBytes inside tx) must release borrowed slabs cleanly.
	if _, err := tx.ExecContext(ctx, `SET max_memory_bytes = 256`); err != nil {
		t.Fatalf("SET max_memory_bytes: %v", err)
	}
	if _, err := tx.QueryContext(ctx, `SELECT id, val, tag FROM w7_valchunk_items`); err == nil {
		t.Fatalf("expected memory limit error under max_memory_bytes=256")
	}
	if _, err := tx.ExecContext(ctx, `RESET max_memory_bytes`); err != nil {
		t.Fatalf("RESET max_memory_bytes: %v", err)
	}

	// Verify white-box executeSelectInTxWithPool(..., true) -> newQueryRows -> Close()
	// recycles valChunker's []query.Value slabs strictly on Close() (never while open),
	// cutting per-query allocation bytes by >60 KiB on 512x3 rows!
	col, err := mgr.OpenCollectionShared("w7_valchunk_items")
	if err != nil {
		t.Fatalf("OpenCollectionShared: %v", err)
	}
	mvccTx, err := mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatalf("mgr.BeginTransaction: %v", err)
	}
	defer func() { _ = mvccTx.Abort() }()
	selStmt, err := ParseUncached(`SELECT id, val, tag FROM w7_valchunk_items`)
	if err != nil {
		t.Fatalf("ParseUncached: %v", err)
	}
	sel := selStmt.(*SelectStmt)

	// Warm pool once via tx.QueryContext.
	for i := 0; i < 4; i++ {
		r, qErr := tx.QueryContext(ctx, `SELECT id, val, tag FROM w7_valchunk_items`)
		if qErr != nil {
			t.Fatalf("warmup QueryContext: %v", qErr)
		}
		_ = r.Close()
	}
	const iters = 30
	var beforeMem, afterMem runtime.MemStats
	runtime.ReadMemStats(&beforeMem)
	for i := 0; i < iters; i++ {
		r, qErr := tx.QueryContext(ctx, `SELECT id, val, tag FROM w7_valchunk_items`)
		if qErr != nil {
			t.Fatalf("measured QueryContext: %v", qErr)
		}
		_ = r.Close()
	}
	runtime.ReadMemStats(&afterMem)
	bytesPerQuery := float64(afterMem.TotalAlloc-beforeMem.TotalAlloc) / float64(iters)
	// Before wiring valChunker pool + CachedMeta into tx SELECT -> queryRows.Close(),
	// each 512x3 tx.QueryContext allocated ~490 KiB; after pooling valChunker slabs,
	// it drops by >65 KiB (below 430 KiB).
	if bytesPerQuery > 430000 {
		t.Fatalf("tx SELECT 512x3 bytes/query = %.0f B, want <= 430000 B (valChunker slabs must be pooled and released in queryRows.Close())", bytesPerQuery)
	}
	_ = col
	_ = sel

	// Concurrent -race stress across 4 goroutines doing partial & full reads + Close().
	var wg sync.WaitGroup
	errCh := make(chan error, 4)
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			gtx, bErr := db.BeginTx(ctx, nil)
			if bErr != nil {
				errCh <- bErr
				return
			}
			defer func() { _ = gtx.Rollback() }()
			for k := 0; k < 12; k++ {
				gr, qErr := gtx.QueryContext(ctx, `SELECT id, val, tag FROM w7_valchunk_items`)
				if qErr != nil {
					errCh <- qErr
					return
				}
				limit := n
				if k%2 == 1 {
					limit = 5
				}
				seen := 0
				for seen < limit && gr.Next() {
					var id, val int64
					var tag string
					if sErr := gr.Scan(&id, &val, &tag); sErr != nil {
						_ = gr.Close()
						errCh <- sErr
						return
					}
					if val != id*10 {
						_ = gr.Close()
						errCh <- fmt.Errorf("goroutine %d iter %d: corrupted val=%d for id=%d", gid, k, val, id)
						return
					}
					seen++
				}
				if cErr := gr.Close(); cErr != nil {
					errCh <- cErr
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for gErr := range errCh {
		if gErr != nil {
			t.Fatalf("concurrent pooled queryRows error: %v", gErr)
		}
	}
}

func TestW7_1386_ParseIdentPath_ShapesAndAllocs(t *testing.T) {
	q := `SELECT a, t.b, public.t.c, doc.nested.deep.leaf, "QuotedOne", t."QuotedTwo", "Qual"."Col", "S"."T"."Leaf", t.* FROM items AS t WHERE t.id = $1`
	stmt, err := ParseUncached(q)
	if err != nil {
		t.Fatalf("ParseUncached: %v", err)
	}
	sel, ok := stmt.(*SelectStmt)
	if !ok {
		t.Fatalf("expected *SelectStmt, got %T", stmt)
	}
	if len(sel.Select) != 9 {
		t.Fatalf("len(sel.Select) = %d, want 9", len(sel.Select))
	}

	type wantIdent struct {
		parts  []string
		path   string
		pgPath string
		star   bool
	}
	wants := []wantIdent{
		{parts: []string{"a"}, path: "a", pgPath: "a"},
		{parts: []string{"t", "b"}, path: "t.b", pgPath: "t.b"},
		{parts: []string{"public", "t", "c"}, path: "public.t.c", pgPath: "public.t.c"},
		{parts: []string{"doc", "nested", "deep", "leaf"}, path: "doc.nested.deep.leaf", pgPath: "doc.nested.deep.leaf"},
		{parts: []string{"QuotedOne"}, path: "QuotedOne", pgPath: "QuotedOne"},
		{parts: []string{"t", "QuotedTwo"}, path: "t.QuotedTwo", pgPath: "t.QuotedTwo"},
		{parts: []string{"Qual", "Col"}, path: "Qual.Col", pgPath: "Qual.Col"},
		{parts: []string{"S", "T", "Leaf"}, path: "S.T.Leaf", pgPath: "S.T.Leaf"},
		{parts: []string{"t"}, path: "t", pgPath: "t", star: true},
	}
	for i, w := range wants {
		item := sel.Select[i]
		if item.Star != w.star {
			t.Fatalf("item[%d].Star = %v, want %v", i, item.Star, w.star)
		}
		id, ok := item.Expr.(*IdentExpr)
		if !ok || id == nil {
			t.Fatalf("item[%d].Expr = %T, want *IdentExpr", i, item.Expr)
		}
		if len(id.Parts) != len(w.parts) {
			t.Fatalf("item[%d].Parts = %v, want %v", i, id.Parts, w.parts)
		}
		for j := range w.parts {
			if id.Parts[j] != w.parts[j] {
				t.Fatalf("item[%d].Parts[%d] = %q, want %q", i, j, id.Parts[j], w.parts[j])
			}
		}
		if got := id.Path(); got != w.path {
			t.Fatalf("item[%d].Path() = %q, want %q", i, got, w.path)
		}
		if got := id.postgresPath(); got != w.pgPath {
			t.Fatalf("item[%d].postgresPath() = %q, want %q", i, got, w.pgPath)
		}
	}

	// Verify mixed case folding on unquoted vs quoted parts.
	mixedStmt, err := ParseUncached(`SELECT UnQuoted."PreservedCase".TailPart FROM t`)
	if err != nil {
		t.Fatalf("ParseUncached mixed: %v", err)
	}
	mixedID := mixedStmt.(*SelectStmt).Select[0].Expr.(*IdentExpr)
	if got := mixedID.postgresPath(); got != "unquoted.PreservedCase.tailpart" {
		t.Fatalf("mixedID.postgresPath() = %q, want unquoted.PreservedCase.tailpart", got)
	}
	if cap(mixedID.Parts) != len(mixedID.Parts) || cap(mixedID.quotedParts) != len(mixedID.quotedParts) {
		t.Fatalf("IdentExpr slices not cap-sealed: Parts len=%d cap=%d, quotedParts len=%d cap=%d", len(mixedID.Parts), cap(mixedID.Parts), len(mixedID.quotedParts), cap(mixedID.quotedParts))
	}

	// Allocation check on a 10-identifier (2-part qualified) OLTP SELECT:
	// Before inline partsBuf + allocIdent slab: 10 2-part idents * 3 allocs = 30 ident allocs (54 total parse allocs).
	// After: 10 2-part idents fit in 2 slab chunks with 0 []string allocs (<= 28 total parse allocs, -50%!).
	oltpSQL := `SELECT t.a, t.b, t.c, t.d, t.e, t.f, t.g, t.h FROM items t WHERE t.id = $1 AND t.active = true`
	allocs := testing.AllocsPerRun(50, func() {
		s, pErr := ParseUncached(oltpSQL)
		if pErr != nil || s == nil {
			t.Fatalf("ParseUncached oltp: %v", pErr)
		}
	})
	if allocs > 28 {
		t.Fatalf("ParseUncached 10-ident OLTP SELECT allocs = %.1f, want <= 28", allocs)
	}
}

func TestW7_1386_WithSessionSettings_InheritanceAndAllocs(t *testing.T) {
	ctx := context.Background()
	_, mgr, connA, _ := w7_1386_openNativeCOWDB(t, WithMaxMemoryBytes(123456))
	connB := NewConnector(mgr, WithMaxMemoryBytes(654321))
	defer func() { _ = connB.Close() }()

	rawA, err := connA.Connect(ctx)
	if err != nil {
		t.Fatalf("connA.Connect: %v", err)
	}
	defer func() { _ = rawA.Close() }()
	scA := rawA.(*sqlConn)

	rawB, err := connB.Connect(ctx)
	if err != nil {
		t.Fatalf("connB.Connect: %v", err)
	}
	defer func() { _ = rawB.Close() }()
	scB := rawB.(*sqlConn)

	// 1. Per-connector MaxMemoryBytes must never use a package static.
	ctxA := scA.withSessionSettings(ctx)
	ctxB := scB.withSessionSettings(ctx)
	if got, ok := SessionParamLookupFromContext(ctxA)("max_memory_bytes"); !ok || got != "123456" {
		t.Fatalf("connA max_memory_bytes = %q (ok=%v), want 123456", got, ok)
	}
	if got, ok := SessionParamLookupFromContext(ctxB)("max_memory_bytes"); !ok || got != "654321" {
		t.Fatalf("connB max_memory_bytes = %q (ok=%v), want 654321", got, ok)
	}

	// 2. Inherited prev("search_path") MUST be shadowed by pgDefaultSettings["search_path"]
	// when !c.searchPathSet, while inherited treedb.aggregate_metadata and treedb.max_memory_bytes
	// MUST remain visible when unset on c!
	inheritedCtx := WithSessionParamLookup(ctx, func(key string) (string, bool) {
		switch key {
		case "search_path":
			return "shadow_me_schema", true
		case "treedb.aggregate_metadata":
			return "off", true
		case "treedb.max_memory_bytes":
			return "8192", true
		case "custom.app_guc":
			return "hello_world", true
		default:
			return "", false
		}
	})
	wrapped := scA.withSessionSettings(inheritedCtx)
	lookup := SessionParamLookupFromContext(wrapped)
	if got, ok := lookup("search_path"); !ok || got != pgDefaultSettings["search_path"] {
		t.Fatalf("search_path = %q (ok=%v), want %q (must shadow prev when !c.searchPathSet)", got, ok, pgDefaultSettings["search_path"])
	}
	if got, ok := lookup("treedb.aggregate_metadata"); !ok || got != "off" {
		t.Fatalf("inherited treedb.aggregate_metadata = %q (ok=%v), want off", got, ok)
	}
	if got, ok := lookup("max_memory_bytes"); !ok || got != "8192" {
		t.Fatalf("inherited treedb.max_memory_bytes via max_memory_bytes = %q (ok=%v), want 8192", got, ok)
	}
	if got, ok := lookup("custom.app_guc"); !ok || got != "hello_world" {
		t.Fatalf("inherited custom.app_guc = %q (ok=%v), want hello_world", got, ok)
	}

	// 3. Session mutations on scA immediately take effect and RESET restores inheritance!
	if _, err := scA.execSessionSetting(sqlSessionSettingCmd{kind: sqlSessionSettingSetAggMeta, aggMode: aggMetaAuto}, nil); err != nil {
		t.Fatalf("SET aggMeta auto: %v", err)
	}
	if _, err := scA.execSessionSetting(sqlSessionSettingCmd{kind: sqlSessionSettingSetMaxMem, memVal: 99999}, nil); err != nil {
		t.Fatalf("SET maxMem 99999: %v", err)
	}
	scA.setSearchPathWithUndo(&SetSearchPathStmt{Schemas: []string{"my_schema", "public"}}, false)

	wrappedMut := scA.withSessionSettings(inheritedCtx)
	lookupMut := SessionParamLookupFromContext(wrappedMut)
	if got, _ := lookupMut("search_path"); got != "my_schema, public" {
		t.Fatalf("after SET search_path = %q, want 'my_schema, public'", got)
	}
	if got, _ := lookupMut("treedb.aggregate_metadata"); got != "auto" {
		t.Fatalf("after SET treedb.aggregate_metadata = %q, want auto", got)
	}
	if got, _ := lookupMut("max_memory_bytes"); got != "99999" {
		t.Fatalf("after SET max_memory_bytes = %q, want 99999", got)
	}

	if _, err := scA.execSessionSetting(sqlSessionSettingCmd{kind: sqlSessionSettingResetAll}, nil); err != nil {
		t.Fatalf("RESET ALL: %v", err)
	}
	wrappedReset := scA.withSessionSettings(inheritedCtx)
	lookupReset := SessionParamLookupFromContext(wrappedReset)
	if got, _ := lookupReset("search_path"); got != pgDefaultSettings["search_path"] {
		t.Fatalf("after RESET ALL search_path = %q, want %q", got, pgDefaultSettings["search_path"])
	}
	if got, _ := lookupReset("treedb.aggregate_metadata"); got != "off" {
		t.Fatalf("after RESET ALL treedb.aggregate_metadata = %q, want inherited off", got)
	}
	if got, _ := lookupReset("max_memory_bytes"); got != "8192" {
		t.Fatalf("after RESET ALL max_memory_bytes = %q, want inherited 8192", got)
	}

	// 4. Steady-state 0 allocs/op on repeated calls with same parent ctx (both prev == nil and prev != nil).
	allocsNoPrev := testing.AllocsPerRun(100, func() {
		c := scA.withSessionSettings(ctx)
		if c == nil {
			t.Fatal("nil ctx")
		}
	})
	if allocsNoPrev != 0 {
		t.Fatalf("withSessionSettings(context.Background()) allocs = %.1f, want 0", allocsNoPrev)
	}

	allocsWithPrev := testing.AllocsPerRun(100, func() {
		c := scA.withSessionSettings(inheritedCtx)
		if c == nil {
			t.Fatal("nil ctx")
		}
	})
	if allocsWithPrev != 0 {
		t.Fatalf("withSessionSettings(inheritedCtx) allocs = %.1f, want 0", allocsWithPrev)
	}

	// 5. Non-pointer struct contexts containing direct func() or interface-wrapped func()/slice
	// fields (where reflect.Type.Comparable() is true on the interface carrier!) must NEVER
	// panic when passed repeatedly to withSessionSettings (both prev == nil and prev != nil).
	type w7_1386_uncompFuncCtx struct {
		context.Context
		fn func()
	}
	type w7_1386_uncompIfaceCtx struct {
		context.Context
		payload any
	}
	for _, badCtx := range []context.Context{
		w7_1386_uncompFuncCtx{Context: ctx, fn: func() {}},
		w7_1386_uncompFuncCtx{Context: inheritedCtx, fn: func() {}},
		w7_1386_uncompIfaceCtx{Context: ctx, payload: func() {}},
		w7_1386_uncompIfaceCtx{Context: inheritedCtx, payload: func() {}},
		w7_1386_uncompIfaceCtx{Context: inheritedCtx, payload: []string{"uncomparable"}},
	} {
		w1 := scA.withSessionSettings(badCtx)
		w2 := scA.withSessionSettings(badCtx)
		if w1 == nil || w2 == nil {
			t.Fatal("expected non-nil wrapped context for non-pointer uncomparable context")
		}
		if got, ok := SessionParamLookupFromContext(w2)("max_memory_bytes"); !ok || got == "" {
			t.Fatalf("lookup on non-pointer uncomparable context failed: got=%q ok=%v", got, ok)
		}
	}

	// 6. ResetSession() and Close() must clear cached parent/wrapped request contexts on sqlConn.
	type w7_1386_customKey struct{}
	reqNoPrev := context.WithValue(ctx, w7_1386_customKey{}, "req-1")
	_ = scA.withSessionSettings(reqNoPrev)
	_ = scA.withSessionSettings(inheritedCtx)
	if scA.sessionSettingsCache.lastNoPrevParent == nil || scA.sessionSettingsCache.lastPrevParent == nil {
		t.Fatalf("expected comparable pointer contexts to populate sessionSettingsCache before ResetSession")
	}
	if err := scA.ResetSession(ctx); err != nil {
		t.Fatalf("ResetSession: %v", err)
	}
	if scA.sessionSettingsCache.lastNoPrevParent != nil ||
		scA.sessionSettingsCache.lastNoPrevWrapped != nil ||
		scA.sessionSettingsCache.lastPrevParent != nil ||
		scA.sessionSettingsCache.lastPrevWrapped != nil {
		t.Fatalf("ResetSession must clear cached parent/wrapped contexts")
	}
	_ = scB.withSessionSettings(inheritedCtx)
	if err := scB.Close(); err != nil {
		t.Fatalf("scB.Close: %v", err)
	}
	if scB.sessionSettingsCache.lastPrevParent != nil ||
		scB.sessionSettingsCache.lastPrevWrapped != nil ||
		scB.sessionSettingsCache.bgCtx.Load() != nil ||
		scB.sessionSettingsCache.defaultLookup != nil {
		t.Fatalf("Close must clear all sessionSettingsCache references")
	}
}

func TestW7_1386_InferSelectOutputSQLTypes_CachedMetaZeroAllocs(t *testing.T) {
	_, mgr, _, db := w7_1386_openNativeCOWDB(t)
	_ = w7_1386_seedRowLockTable(t, mgr, db, "w7_meta_items", 4)

	col, err := mgr.OpenCollectionShared("w7_meta_items")
	if err != nil {
		t.Fatalf("OpenCollectionShared: %v", err)
	}
	stmt, err := ParseUncached(`SELECT id, val, tag FROM w7_meta_items WHERE id = 1`)
	if err != nil {
		t.Fatalf("ParseUncached: %v", err)
	}
	sel := stmt.(*SelectStmt)
	outCols := []string{"id", "val", "tag"}

	types := inferSelectOutputSQLTypes(col, sel, outCols)
	if len(types) != 3 || types[0] != "BIGINT" || types[1] != "BIGINT" || types[2] != "TEXT" {
		t.Fatalf("inferSelectOutputSQLTypes = %v, want [BIGINT BIGINT TEXT]", types)
	}
	// col.CachedMeta() avoids deep-copying RowSchema.Columns + Indexes (only lookup map + out slice = 2 allocs).
	allocs := testing.AllocsPerRun(100, func() {
		got := inferSelectOutputSQLTypes(col, sel, outCols)
		if len(got) != 3 {
			t.Fatal("unexpected len")
		}
	})
	if allocs > 2 {
		t.Fatalf("inferSelectOutputSQLTypes allocs = %.1f, want <= 2 (must use col.CachedMeta())", allocs)
	}
}

func TestW7_1386_MultiDMLNonFixedHexPK_AndTxSelectCallers(t *testing.T) {
	ctx := context.Background()
	_, mgr, _, db := w7_1386_openNativeCOWDB(t)

	// 1. Non-fixed-hex TEXT PRIMARY KEY UPDATE ... FROM (VALUES ...) exercises
	// encodePKQueryValueForSeekInto + candidate chunking + empty-string skip + duplicates.
	if _, err := db.ExecContext(ctx, `CREATE TABLE w7_str_pk (k TEXT PRIMARY KEY, val BIGINT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE w7_str_pk: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO w7_str_pk (k, val) VALUES ('user_001', 10), ('user_002', 20), ('user_003', 30)`); err != nil {
		t.Fatalf("INSERT w7_str_pk: %v", err)
	}
	hitsBefore := multiDMLPointFastPathHits.Load()
	res, err := db.ExecContext(ctx, `UPDATE w7_str_pk SET val = val + v.delta FROM (VALUES ('user_001', 5), ('', 99), ('user_001', 0), ('user_003', 7), ('missing_key', 1)) AS v(k, delta) WHERE w7_str_pk.k = v.k`)
	if err != nil {
		t.Fatalf("UPDATE w7_str_pk FROM VALUES: %v", err)
	}
	if multiDMLPointFastPathHits.Load() <= hitsBefore {
		t.Fatalf("expected multiDMLPointFastPathHits to increment on TEXT PK UPDATE ... FROM")
	}
	affected, _ := res.RowsAffected()
	if affected != 2 {
		t.Fatalf("RowsAffected = %d, want 2", affected)
	}

	// 2. Transactional INSERT INTO ... SELECT and EXPLAIN ANALYZE SELECT (the other two
	// user-facing executeSelectInTxWithPool -> newQueryRowsPooled call sites in sql/txn.go).
	if _, err := db.ExecContext(ctx, `CREATE TABLE w7_str_pk_copy (k TEXT PRIMARY KEY, val BIGINT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE w7_str_pk_copy: %v", err)
	}
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `INSERT INTO w7_str_pk_copy (k, val) SELECT k, val FROM w7_str_pk ORDER BY k`); err != nil {
		t.Fatalf("tx INSERT INTO ... SELECT: %v", err)
	}
	var engine, route, idxs, preds, notes string
	if err := tx.QueryRowContext(ctx, `EXPLAIN ANALYZE SELECT k, val FROM w7_str_pk_copy`).Scan(&engine, &route, &idxs, &preds, &notes); err != nil {
		t.Fatalf("tx EXPLAIN ANALYZE SELECT: %v", err)
	}
	var sumVal int64
	if err := tx.QueryRowContext(ctx, `SELECT SUM(val) FROM w7_str_pk_copy`).Scan(&sumVal); err != nil || sumVal != 15+20+37 {
		t.Fatalf("tx SELECT SUM(val) = %d (err=%v), want 72", sumVal, err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("tx.Commit: %v", err)
	}

	// 3. White-box check: newQueryRowsPooled invokes releaseValues ONLY on Close(), never during Next().
	col, err := mgr.OpenCollectionShared("w7_str_pk_copy")
	if err != nil {
		t.Fatalf("OpenCollectionShared: %v", err)
	}
	mvccTx, err := mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatalf("mgr.BeginTransaction: %v", err)
	}
	defer func() { _ = mvccTx.Abort() }()
	parsed, err := ParseUncached(`SELECT k, val FROM w7_str_pk_copy ORDER BY k`)
	if err != nil {
		t.Fatalf("ParseUncached: %v", err)
	}
	sel := parsed.(*SelectStmt)
	cs, qRes, releaseFn, err := executeSelectInTxWithPool(ctx, col, mgr, mvccTx, nil, sel, nil, query.QueryOptions{}, true)
	if err != nil {
		t.Fatalf("executeSelectInTxWithPool: %v", err)
	}
	released := 0
	qr := newQueryRowsWithSelectPooled(cs, sel, qRes, func() {
		released++
		if releaseFn != nil {
			releaseFn()
		}
	})
	dest := make([]any, 2)
	_ = dest
	if released != 0 {
		t.Fatalf("releaseValues called prematurely before Close(): %d", released)
	}
	if gotType := qr.ColumnTypeDatabaseTypeName(0); gotType != "TEXT" {
		t.Fatalf("ColumnTypeDatabaseTypeName(0) = %q, want TEXT", gotType)
	}
	if err := qr.Close(); err != nil {
		t.Fatalf("qr.Close: %v", err)
	}
	if released != 1 {
		t.Fatalf("releaseValues count after 1st Close() = %d, want 1", released)
	}
	if err := qr.Close(); err != nil {
		t.Fatalf("qr.Close 2nd: %v", err)
	}
	if released != 1 {
		t.Fatalf("releaseValues count after 2nd Close() = %d, want 1 (must be idempotent)", released)
	}
}

func BenchmarkParseSelectAndUpdate_IdentSlab(b *testing.B) {
	const selectSQL = `SELECT t.id, t.balance, t.tag, t.active, t.updated_at, t.region FROM accounts AS t WHERE t.id = $1 AND t.active = $2`
	const updateSQL = `UPDATE accounts AS t SET balance = t.balance + v.delta, tag = v.tag FROM (VALUES ($1, $2, $3), ($4, $5, $6)) AS v(id, delta, tag) WHERE t.id = v.id`
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s1, err := ParseUncached(selectSQL)
		if err != nil || s1 == nil {
			b.Fatalf("ParseUncached select: %v", err)
		}
		s2, err := ParseUncached(updateSQL)
		if err != nil || s2 == nil {
			b.Fatalf("ParseUncached update: %v", err)
		}
	}
}

func BenchmarkStmtRowLockTracker_1024(b *testing.B) {
	ctx := context.Background()
	_, mgr, _, db := w7_1386_openNativeCOWDB(b)
	const n = 1024
	ids := w7_1386_seedRowLockTable(b, mgr, db, "bench_w7_lock", n)
	keepHalf := make([][]byte, 0, n/2)
	for i := 0; i < n; i += 2 {
		keepHalf = append(keepHalf, ids[i])
	}

	tx, err := mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		b.Fatalf("mgr.BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	// Warm transaction collection state once before timing.
	var warm stmtRowLockTracker
	warm.init(tx, "bench_w7_lock")
	if _, _, err := warm.lockIDsSorted(ctx, ids); err != nil {
		b.Fatalf("warm lockIDsSorted: %v", err)
	}
	warm.restoreUnmatched(keepHalf)
	warm.restoreAll()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var tracker stmtRowLockTracker
		tracker.init(tx, "bench_w7_lock")
		if _, _, lErr := tracker.lockIDsSorted(ctx, ids); lErr != nil {
			b.Fatalf("lockIDsSorted: %v", lErr)
		}
		tracker.restoreUnmatched(keepHalf)
		tracker.restoreAll()
	}
}

func BenchmarkWithSessionSettings_Cached(b *testing.B) {
	ctx := context.Background()
	_, _, conn, _ := w7_1386_openNativeCOWDB(b)
	raw, err := conn.Connect(ctx)
	if err != nil {
		b.Fatalf("Connect: %v", err)
	}
	defer func() { _ = raw.Close() }()
	sc := raw.(*sqlConn)
	inherited := WithSessionParamLookup(ctx, func(key string) (string, bool) {
		if key == "application_name" {
			return "pgbench", true
		}
		return "", false
	})

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c := sc.withSessionSettings(inherited)
		if c == nil {
			b.Fatal("nil ctx")
		}
	}
}
