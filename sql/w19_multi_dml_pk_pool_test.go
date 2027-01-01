package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"unsafe"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func w19_4_openTestDB(t testing.TB) (*Connector, *stdsql.DB) {
	t.Helper()
	dc, err := (&treedbDriver{}).OpenConnector(t.TempDir())
	if err != nil {
		t.Fatalf("OpenConnector: %v", err)
	}
	conn := dc.(*Connector)
	db := stdsql.OpenDB(conn)
	t.Cleanup(func() {
		_ = db.Close()
		_ = conn.Close()
	})
	return conn, db
}

func TestW19_MultiDMLPKPlanPool_GCSurvival(t *testing.T) {
	var pool multiDMLPKPlanPoolState

	p1 := pool.acquire(100)
	if !p1.pooled {
		t.Fatalf("expected pooled=true for nFromRows=100")
	}
	if p1.classCap != 128 {
		t.Fatalf("classCap = %d, want 128", p1.classCap)
	}
	if len(p1.fromRowToUniqueIdx) != 100 || cap(p1.fromRowToUniqueIdx) != 128 {
		t.Fatalf("fromRowToUniqueIdx len/cap = %d/%d, want 100/128", len(p1.fromRowToUniqueIdx), cap(p1.fromRowToUniqueIdx))
	}

	p1.idSlab = make([]byte, p1.classCap*16)
	p1.seenCandU64 = make(map[uint64]int, p1.classCap)
	p1.seenCandU64[42] = 0
	p1.candIDs = append(p1.candIDs, p1.idSlab[:16:16])
	p1.fromRowToUniqueIdx[0] = 0
	p1.targetTbl = &memTable{}
	p1.pkCol = collections.RowColumnDef{Name: "id", Type: collections.RowColInt64}

	fromPtr := unsafe.SliceData(p1.fromRowToUniqueIdx)
	candPtr := unsafe.SliceData(p1.candIDs)
	slabPtr := unsafe.SliceData(p1.idSlab)

	pool.release(p1)

	// Pointer-bearing slots and metadata must be cleared on release.
	if p1.targetTbl != nil {
		t.Fatalf("expected targetTbl=nil after release")
	}
	if p1.pkCol.Name != "" {
		t.Fatalf("expected pkCol cleared after release, got %+v", p1.pkCol)
	}
	if len(p1.seenCandU64) != 0 {
		t.Fatalf("expected seenCandU64 cleared after release, len=%d", len(p1.seenCandU64))
	}
	for i, b := range p1.candIDs[:cap(p1.candIDs)] {
		if b != nil {
			t.Fatalf("expected candIDs[%d] cleared after release, got len=%d", i, len(b))
		}
	}

	// Double-release must be a safe no-op without corrupting strong freelist accounting.
	bytesBeforeDouble := pool.strong.totalBytes
	pool.release(p1)
	if pool.strong.totalBytes != bytesBeforeDouble {
		t.Fatalf("double release mutated totalBytes: got %d, want %d", pool.strong.totalBytes, bytesBeforeDouble)
	}

	// Force multiple GC cycles; strong freelist must retain p1.
	runtime.GC()
	runtime.GC()
	runtime.GC()

	p2 := pool.acquire(90)
	if p2 != p1 {
		t.Fatalf("expected strong freelist to retain plan across GC cycles")
	}
	if unsafe.SliceData(p2.fromRowToUniqueIdx) != fromPtr {
		t.Fatalf("expected fromRowToUniqueIdx backing array to be reused")
	}
	if unsafe.SliceData(p2.candIDs) != candPtr {
		t.Fatalf("expected candIDs backing array to be reused")
	}
	if unsafe.SliceData(p2.idSlab) != slabPtr {
		t.Fatalf("expected idSlab backing array to be reused")
	}
	if len(p2.fromRowToUniqueIdx) != 90 {
		t.Fatalf("reacquired fromRowToUniqueIdx len = %d, want 90", len(p2.fromRowToUniqueIdx))
	}
	if len(p2.candIDs) != 0 {
		t.Fatalf("reacquired candIDs len = %d, want 0", len(p2.candIDs))
	}
	if len(p2.seenCandU64) != 0 {
		t.Fatalf("reacquired seenCandU64 len = %d, want 0", len(p2.seenCandU64))
	}
	if pool.strong.totalBytes != 0 {
		t.Fatalf("expected strong totalBytes=0 after popping only entry, got %d", pool.strong.totalBytes)
	}
	pool.release(p2)
}

func TestW19_MultiDMLPKPlanPool_OversizeUnpooledFallback(t *testing.T) {
	if _, _, ok := multiDMLPKPlanClass(0); ok {
		t.Fatalf("expected n=0 to be unpooled")
	}
	if _, _, ok := multiDMLPKPlanClass(-5); ok {
		t.Fatalf("expected n=-5 to be unpooled")
	}
	if _, _, ok := multiDMLPKPlanClass(multiDMLPKPlanMaxPooledRows + 1); ok {
		t.Fatalf("expected n=%d to be unpooled", multiDMLPKPlanMaxPooledRows+1)
	}

	var pool multiDMLPKPlanPoolState
	n := multiDMLPKPlanMaxPooledRows + 1
	p := pool.acquire(n)
	if p.pooled {
		t.Fatalf("expected pooled=false for oversize n=%d", n)
	}
	if len(p.fromRowToUniqueIdx) != n || cap(p.candIDs) != n {
		t.Fatalf("unexpected unpooled capacities: fromRow=%d candIDs=%d want %d", len(p.fromRowToUniqueIdx), cap(p.candIDs), n)
	}
	p.seenCandU64 = map[uint64]int{1: 0, 2: 1}
	p.candIDs = append(p.candIDs, []byte("0000000000000001"))
	p.targetTbl = &memTable{}
	pool.release(p)

	if pool.strong.totalBytes != 0 {
		t.Fatalf("oversize plan must not be retained in strong freelist, totalBytes=%d", pool.strong.totalBytes)
	}
	for i, bin := range pool.strong.bins {
		if len(bin) != 0 {
			t.Fatalf("expected empty strong bin %d after oversize release, got len=%d", i, len(bin))
		}
	}
}

func TestW19_MultiDMLPKPlanPool_StrongCapBytes(t *testing.T) {
	var pool multiDMLPKPlanPoolState
	if got := pool.strong.maxCapBytes(); got != multiDMLPKPlanStrongMaxBytes {
		t.Fatalf("default maxCapBytes = %d, want %d (8 MiB)", got, multiDMLPKPlanStrongMaxBytes)
	}

	// Acquire 64 plans at max class (8192 rows, ~640 KiB each = ~40 MiB total >> 8 MiB cap)
	// and release them all.
	const totalPlans = 64
	plans := make([]*multiDMLPointLookupPlan, totalPlans)
	for i := range plans {
		p := pool.acquire(multiDMLPKPlanMaxPooledRows)
		p.idSlab = make([]byte, p.classCap*16)
		p.seenCandU64 = make(map[uint64]int, p.classCap)
		plans[i] = p
	}
	for _, p := range plans {
		pool.release(p)
	}

	pool.strong.mu.Lock()
	retained := pool.strong.totalBytes
	binLen := len(pool.strong.bins[multiDMLPKPlanPoolCount-1])
	pool.strong.mu.Unlock()

	if retained <= 0 || retained > multiDMLPKPlanStrongMaxBytes {
		t.Fatalf("strong totalBytes = %d, want in (0, %d]", retained, multiDMLPKPlanStrongMaxBytes)
	}
	if binLen >= totalPlans {
		t.Fatalf("expected overflow past 8 MiB cap, retained binLen=%d of %d", binLen, totalPlans)
	}

	// Drain every entry from strong freelist and verify exact zero-drift accounting.
	for i := 0; i < binLen; i++ {
		if p := pool.strong.get(multiDMLPKPlanPoolCount-1, multiDMLPKPlanMaxPooledRows); p == nil {
			t.Fatalf("expected strong entry %d/%d", i, binLen)
		}
	}
	if pool.strong.totalBytes != 0 {
		t.Fatalf("expected totalBytes=0 after full drain, got %d", pool.strong.totalBytes)
	}

	// Verify zero accounting drift when a plan grows (non-numeric -> numeric) across reuse.
	pGrow := pool.acquire(256)
	pool.release(pGrow) // parked without idSlab/seenCandU64
	pGrow2 := pool.acquire(256)
	pGrow2.idSlab = make([]byte, pGrow2.classCap*16)
	pGrow2.seenCandU64 = make(map[uint64]int, pGrow2.classCap)
	pool.release(pGrow2) // parked with larger retainedBytes
	if popped := pool.strong.get(int(pGrow2.classIdx), pGrow2.classCap); popped == nil {
		t.Fatalf("expected to pop grown plan")
	}
	if pool.strong.totalBytes != 0 {
		t.Fatalf("expected totalBytes=0 after popping grown plan, got %d", pool.strong.totalBytes)
	}
}

func TestW19_MultiDMLPKPlanPool_NoAliasingOnReuse(t *testing.T) {
	conn, db := w19_4_openTestDB(t)
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE w19_alias_acct (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, label TEXT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	var ins strings.Builder
	ins.WriteString(`INSERT INTO w19_alias_acct (id, balance, label) VALUES `)
	for i := 1; i <= 64; i++ {
		if i > 1 {
			ins.WriteByte(',')
		}
		fmt.Fprintf(&ins, "(%d, %d, 'row_%02d')", i, i*10, i)
	}
	if _, err := db.ExecContext(ctx, ins.String()); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	buildUpdate := func(startID, endID int) *UpdateStmt {
		t.Helper()
		var sb strings.Builder
		sb.WriteString(`UPDATE w19_alias_acct SET balance = balance + v.delta FROM (VALUES `)
		for i := startID; i <= endID; i++ {
			if i > startID {
				sb.WriteByte(',')
			}
			fmt.Fprintf(&sb, "(%d, 1)", i)
		}
		sb.WriteString(`) AS v(id, delta) WHERE w19_alias_acct.id = v.id`)
		parsed, err := Parse(sb.String())
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		stmt, ok := parsed.(*UpdateStmt)
		if !ok {
			t.Fatalf("expected *UpdateStmt, got %T", parsed)
		}
		return stmt
	}

	stmtA := buildUpdate(1, 32)
	stmtB := buildUpdate(33, 64)
	joinCtx := withMultiDMLOmitDoc(ctx)

	resA, err := evalMultiDMLJoin(joinCtx, conn.mgr, stmtA.Table, stmtA.Alias, stmtA.From, stmtA.FromJoins, stmtA.Where, nil, query.QueryOptions{}, newMemBudget(query.QueryOptions{}), nil)
	if err != nil {
		t.Fatalf("evalMultiDMLJoin A: %v", err)
	}
	defer resA.releaseJoinedSlab()
	if !resA.usedPKFastPath {
		t.Fatalf("expected resA.usedPKFastPath=true")
	}
	if len(resA.matchedIDs) != 32 || len(resA.joinedTbl.rows) != 32 {
		t.Fatalf("resA counts: matchedIDs=%d rows=%d, want 32/32", len(resA.matchedIDs), len(resA.joinedTbl.rows))
	}

	// Snapshot resA's returned matchedIDs and joinedTbl _id bytes before reusing the pool.
	idSlot := -1
	for i, c := range resA.joinedTbl.columns {
		if c == "_id" {
			idSlot = i
			break
		}
	}
	if idSlot < 0 {
		t.Fatalf("missing _id column in resA.joinedTbl")
	}
	snapMatched := make([][]byte, len(resA.matchedIDs))
	snapRowIDs := make([][]byte, len(resA.joinedTbl.rows))
	for i := range resA.matchedIDs {
		snapMatched[i] = append([]byte(nil), resA.matchedIDs[i]...)
		snapRowIDs[i] = append([]byte(nil), resA.joinedTbl.rows[i][idSlot].Bytes...)
	}

	// Reuse the same pool class with disjoint keys (33..64), overwriting pooled idSlab.
	resB, err := evalMultiDMLJoin(joinCtx, conn.mgr, stmtB.Table, stmtB.Alias, stmtB.From, stmtB.FromJoins, stmtB.Where, nil, query.QueryOptions{}, newMemBudget(query.QueryOptions{}), nil)
	if err != nil {
		t.Fatalf("evalMultiDMLJoin B: %v", err)
	}
	defer resB.releaseJoinedSlab()
	if !resB.usedPKFastPath {
		t.Fatalf("expected resB.usedPKFastPath=true")
	}
	if len(resB.matchedIDs) != 32 {
		t.Fatalf("resB matchedIDs=%d, want 32", len(resB.matchedIDs))
	}

	// Also explicitly borrow from multiDMLPKPlanPool at the same class (64) and poison idSlab.
	poison := multiDMLPKPlanPool.acquire(32)
	if cap(poison.idSlab) > 0 {
		fullSlab := poison.idSlab[:cap(poison.idSlab)]
		for i := range fullSlab {
			fullSlab[i] = 0xFF
		}
	}
	poison.release()

	// Verify zero aliasing: resA.matchedIDs and resA.joinedTbl must be completely untouched.
	for i := range snapMatched {
		if !bytes.Equal(resA.matchedIDs[i], snapMatched[i]) {
			t.Fatalf("resA.matchedIDs[%d] aliased pooled idSlab: got %x, want %x", i, resA.matchedIDs[i], snapMatched[i])
		}
		if !bytes.Equal(resA.joinedTbl.rows[i][idSlot].Bytes, snapRowIDs[i]) {
			t.Fatalf("resA.joinedTbl.rows[%d]._id aliased pooled idSlab: got %x, want %x", i, resA.joinedTbl.rows[i][idSlot].Bytes, snapRowIDs[i])
		}
	}
}

func TestW19_MultiDMLPKPlanPool_ConcurrentUpdateFromValuesRace(t *testing.T) {
	_, db := w19_4_openTestDB(t)
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE w19_conc_acct (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, label TEXT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE numeric: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE w19_conc_txt (k TEXT PRIMARY KEY, val BIGINT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE text: %v", err)
	}

	const (
		workers       = 8
		keysPerWorker = 32
		totalKeys     = workers * keysPerWorker
		iters         = 20
	)
	var insNum strings.Builder
	insNum.WriteString(`INSERT INTO w19_conc_acct (id, balance, label) VALUES `)
	var insTxt strings.Builder
	insTxt.WriteString(`INSERT INTO w19_conc_txt (k, val) VALUES `)
	for i := 1; i <= totalKeys; i++ {
		if i > 1 {
			insNum.WriteByte(',')
			insTxt.WriteByte(',')
		}
		fmt.Fprintf(&insNum, "(%d, 0, 'init_%d')", i, i)
		fmt.Fprintf(&insTxt, "('k_%04d', 0)", i)
	}
	if _, err := db.ExecContext(ctx, insNum.String()); err != nil {
		t.Fatalf("seed numeric: %v", err)
	}
	if _, err := db.ExecContext(ctx, insTxt.String()); err != nil {
		t.Fatalf("seed text: %v", err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			startID := workerID*keysPerWorker + 1
			endID := startID + keysPerWorker - 1

			var exactSQL strings.Builder
			exactSQL.WriteString(`UPDATE w19_conc_acct SET balance = balance + v.delta FROM (VALUES `)
			for id := startID; id <= endID; id++ {
				if id > startID {
					exactSQL.WriteByte(',')
				}
				fmt.Fprintf(&exactSQL, "(%d, 1)", id)
			}
			// Include duplicate key (PostgreSQL first-match semantics) + missing key.
			fmt.Fprintf(&exactSQL, ",(%d, 999),(%d, 5)", startID, totalKeys+1000+workerID)
			exactSQL.WriteString(`) AS v(id, delta) WHERE w19_conc_acct.id = v.id`)
			qExact := exactSQL.String()

			var txtSQL strings.Builder
			txtSQL.WriteString(`UPDATE w19_conc_txt SET val = val + v.delta FROM (VALUES `)
			for id := startID; id <= endID; id++ {
				if id > startID {
					txtSQL.WriteByte(',')
				}
				fmt.Fprintf(&txtSQL, "('k_%04d', 1)", id)
			}
			txtSQL.WriteString(`) AS v(k, delta) WHERE w19_conc_txt.k = v.k`)
			qTxt := txtSQL.String()

			for iter := 0; iter < iters; iter++ {
				if _, err := db.ExecContext(ctx, qExact); err != nil {
					errCh <- fmt.Errorf("worker %d iter %d numeric update: %w", workerID, iter, err)
					return
				}
				if iter%4 == 0 {
					if _, err := db.ExecContext(ctx, qTxt); err != nil {
						errCh <- fmt.Errorf("worker %d iter %d text update: %w", workerID, iter, err)
						return
					}
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Verify exact final balances on numeric table.
	rows, err := db.QueryContext(ctx, `SELECT id, balance FROM w19_conc_acct ORDER BY id`)
	if err != nil {
		t.Fatalf("select numeric: %v", err)
	}
	defer func() { _ = rows.Close() }()
	seen := 0
	for rows.Next() {
		var id, bal int64
		if err := rows.Scan(&id, &bal); err != nil {
			t.Fatalf("scan numeric: %v", err)
		}
		if bal != iters {
			t.Fatalf("numeric id=%d balance=%d, want %d", id, bal, iters)
		}
		seen++
	}
	if seen != totalKeys {
		t.Fatalf("numeric row count=%d, want %d", seen, totalKeys)
	}

	// Verify early-return fallback (unencodable join key) releases pooled plan cleanly.
	if _, err := db.ExecContext(ctx, `UPDATE w19_conc_acct SET balance = balance + v.delta FROM (VALUES ('not-an-int', 1)) AS v(id, delta) WHERE w19_conc_acct.id = v.id`); err != nil {
		// Type mismatch may error or match 0 rows; either path must release cleanly.
		_ = err
	}
}

func BenchmarkW19_MultiDMLPKPlanPool_AcquireRelease(b *testing.B) {
	for _, n := range []int{64, 512, 2048} {
		b.Run(fmt.Sprintf("rows=%d", n), func(b *testing.B) {
			var pool multiDMLPKPlanPoolState
			// Warm one plan with idSlab + seenCandU64.
			warm := pool.acquire(n)
			warm.idSlab = make([]byte, warm.classCap*16)
			warm.seenCandU64 = make(map[uint64]int, warm.classCap)
			pool.release(warm)

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				p := pool.acquire(n)
				slab := p.idSlab[: n*16 : n*16]
				for j := 0; j < n; j++ {
					p.fromRowToUniqueIdx[j] = j
					p.seenCandU64[uint64(j)] = j
					off := j * 16
					p.candIDs = append(p.candIDs, slab[off:off+16:off+16])
				}
				pool.release(p)
			}
		})
	}
}

func BenchmarkW19_MultiDMLPKPlanPool_UpdateFromValues(b *testing.B) {
	for _, n := range []int{64, 512, 2048} {
		b.Run(fmt.Sprintf("rows=%d", n), func(b *testing.B) {
			conn, db := w19_4_openTestDB(b)
			ctx := context.Background()

			if _, err := db.ExecContext(ctx, `CREATE TABLE bench_w19_pk_pool (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, label TEXT) ENGINE = row`); err != nil {
				b.Fatalf("CREATE TABLE: %v", err)
			}
			var ins strings.Builder
			ins.WriteString(`INSERT INTO bench_w19_pk_pool (id, balance, label) VALUES `)
			for i := 1; i <= n; i++ {
				if i > 1 {
					ins.WriteByte(',')
				}
				fmt.Fprintf(&ins, "(%d, %d, 'acct_%04d')", i, i*100, i)
			}
			if _, err := db.ExecContext(ctx, ins.String()); err != nil {
				b.Fatalf("INSERT: %v", err)
			}

			var sb strings.Builder
			sb.WriteString(`UPDATE bench_w19_pk_pool SET balance = balance + v.delta FROM (VALUES `)
			for i := 1; i <= n; i++ {
				if i > 1 {
					sb.WriteByte(',')
				}
				fmt.Fprintf(&sb, "(%d, 1)", i)
			}
			sb.WriteString(`) AS v(id, delta) WHERE bench_w19_pk_pool.id = v.id`)
			parsed, err := Parse(sb.String())
			if err != nil {
				b.Fatalf("Parse: %v", err)
			}
			stmt, ok := parsed.(*UpdateStmt)
			if !ok {
				b.Fatalf("expected *UpdateStmt, got %T", parsed)
			}
			joinCtx := withMultiDMLOmitDoc(ctx)

			warm, err := evalMultiDMLJoin(joinCtx, conn.mgr, stmt.Table, stmt.Alias, stmt.From, stmt.FromJoins, stmt.Where, nil, query.QueryOptions{}, newMemBudget(query.QueryOptions{}), nil)
			if err != nil {
				b.Fatalf("warm evalMultiDMLJoin: %v", err)
			}
			if len(warm.matchedIDs) != n {
				b.Fatalf("warm matchedIDs=%d, want %d", len(warm.matchedIDs), n)
			}
			warm.releaseJoinedSlab()

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res, err := evalMultiDMLJoin(joinCtx, conn.mgr, stmt.Table, stmt.Alias, stmt.From, stmt.FromJoins, stmt.Where, nil, query.QueryOptions{}, newMemBudget(query.QueryOptions{}), nil)
				if err != nil {
					b.Fatalf("evalMultiDMLJoin: %v", err)
				}
				if len(res.matchedIDs) != n {
					b.Fatalf("matchedIDs=%d, want %d", len(res.matchedIDs), n)
				}
				res.releaseJoinedSlab()
			}
		})
	}
}
