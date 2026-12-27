package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"unsafe"

	"treedb.dev/collections"
)

func w19ChunkPtr(p *[]byte) uintptr {
	if p == nil || len(*p) == 0 {
		return 0
	}
	return uintptr(unsafe.Pointer(&(*p)[0]))
}

func w19SaveAndClearStrongPatchSlabPool(t *testing.T) {
	t.Helper()
	sqlPatchDocSlabStrongPools.mu.Lock()
	savedTotal := sqlPatchDocSlabStrongPools.totalBytes
	savedBuckets := sqlPatchDocSlabStrongPools.buckets
	sqlPatchDocSlabStrongPools.totalBytes = 0
	sqlPatchDocSlabStrongPools.buckets = [5][]*[]byte{}
	sqlPatchDocSlabStrongPools.mu.Unlock()
	t.Cleanup(func() {
		sqlPatchDocSlabStrongPools.mu.Lock()
		sqlPatchDocSlabStrongPools.totalBytes = savedTotal
		sqlPatchDocSlabStrongPools.buckets = savedBuckets
		sqlPatchDocSlabStrongPools.mu.Unlock()
	})
}

func w19StrongPoolSnapshot() (totalBytes int, counts [5]int) {
	sqlPatchDocSlabStrongPools.mu.Lock()
	defer sqlPatchDocSlabStrongPools.mu.Unlock()
	totalBytes = sqlPatchDocSlabStrongPools.totalBytes
	for i := range sqlPatchDocSlabStrongPools.buckets {
		counts[i] = len(sqlPatchDocSlabStrongPools.buckets[i])
	}
	return totalBytes, counts
}

func w19TxStagePatchSlabChunkCount(tx *collections.Transaction) int {
	if tx == nil {
		return 0
	}
	sh := &txUpdateOpsRegistry[txRegistryShardIdx(tx)]
	sh.mu.Lock()
	defer sh.mu.Unlock()
	entry, ok := sh.entries[tx]
	if !ok {
		return 0
	}
	n := len(entry.stagePatchSlabChunks)
	if entry.stagePatchSlabChunk0 != nil {
		n++
	}
	return n
}

func w19BuildValuesUpdateSQL(table string, startID, count int, delta int64) string {
	var b strings.Builder
	b.Grow(96 + count*24)
	fmt.Fprintf(&b, `UPDATE %s SET val = val + v.delta FROM (VALUES `, table)
	for i := 0; i < count; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		id := startID + i
		fmt.Fprintf(&b, "(%d,%d)", id, delta)
	}
	fmt.Fprintf(&b, `) AS v(id, delta) WHERE %s.id = v.id`, table)
	return b.String()
}

func TestW19_PatchDocSlabStrongPool_GCSurvivalAllClasses(t *testing.T) {
	if sqlPatchDocSlabStrongPoolMaxBytes != 16<<20 {
		t.Fatalf("sqlPatchDocSlabStrongPoolMaxBytes = %d, want %d", sqlPatchDocSlabStrongPoolMaxBytes, 16<<20)
	}
	w19SaveAndClearStrongPatchSlabPool(t)

	classes := []struct {
		bucket   int
		reqSize  int
		capBytes int
	}{
		{0, 1024, 4 << 10},
		{0, 4 << 10, 4 << 10},
		{1, 5 << 10, 8 << 10},
		{1, 8 << 10, 8 << 10},
		{2, 12 << 10, 16 << 10},
		{2, 16 << 10, 16 << 10},
		{3, 24 << 10, 32 << 10},
		{3, 32 << 10, 32 << 10},
		{4, 48 << 10, 64 << 10},
		{4, 64 << 10, 64 << 10},
	}

	const perClass = 4
	for _, tc := range classes {
		t.Run(fmt.Sprintf("req=%d_cap=%d", tc.reqSize, tc.capBytes), func(t *testing.T) {
			sqlPatchDocSlabStrongPools.mu.Lock()
			sqlPatchDocSlabStrongPools.totalBytes = 0
			sqlPatchDocSlabStrongPools.buckets = [5][]*[]byte{}
			sqlPatchDocSlabStrongPools.mu.Unlock()

			ptrs := make(map[uintptr]struct{}, perClass)
			held := make([]*[]byte, perClass)
			for i := 0; i < perClass; i++ {
				p := acquireSQLPatchDocSlabChunk(tc.reqSize)
				if len(*p) != tc.capBytes || cap(*p) != tc.capBytes {
					t.Fatalf("chunk[%d] len=%d cap=%d, want %d", i, len(*p), cap(*p), tc.capBytes)
				}
				ptr := w19ChunkPtr(p)
				if _, dup := ptrs[ptr]; dup {
					t.Fatalf("duplicate chunk pointer %x", ptr)
				}
				ptrs[ptr] = struct{}{}
				held[i] = p
			}
			for _, p := range held {
				releaseSQLPatchDocSlabChunk(p)
			}

			// Force multiple GC cycles; strong freelist must retain all chunks.
			runtime.GC()
			runtime.GC()

			gotTotal, gotCounts := w19StrongPoolSnapshot()
			wantTotal := perClass * tc.capBytes
			if gotTotal != wantTotal || gotCounts[tc.bucket] != perClass {
				t.Fatalf("after GC: totalBytes=%d count[%d]=%d, want totalBytes=%d count=%d",
					gotTotal, tc.bucket, gotCounts[tc.bucket], wantTotal, perClass)
			}

			// Re-acquire and verify exact pointer reuse.
			reheld := make([]*[]byte, perClass)
			for i := 0; i < perClass; i++ {
				p := acquireSQLPatchDocSlabChunk(tc.reqSize)
				if len(*p) != tc.capBytes || cap(*p) != tc.capBytes {
					t.Fatalf("reacquired chunk[%d] len=%d cap=%d, want %d", i, len(*p), cap(*p), tc.capBytes)
				}
				if _, ok := ptrs[w19ChunkPtr(p)]; !ok {
					t.Fatalf("reacquired chunk[%d] was freshly allocated instead of reused from strong pool", i)
				}
				reheld[i] = p
			}
			gotTotal, gotCounts = w19StrongPoolSnapshot()
			if gotTotal != 0 || gotCounts[tc.bucket] != 0 {
				t.Fatalf("after draining: totalBytes=%d count[%d]=%d, want 0", gotTotal, tc.bucket, gotCounts[tc.bucket])
			}
			for _, p := range reheld {
				releaseSQLPatchDocSlabChunk(p)
			}
		})
	}
}

func TestW19_PatchDocSlabStrongPool_GlobalCapAndSpill(t *testing.T) {
	w19SaveAndClearStrongPatchSlabPool(t)

	// Invalid / odd-sized chunks must be rejected cleanly.
	releaseSQLPatchDocSlabChunk(nil)
	for _, badCap := range []int{0, 1024, 2048, 6 << 10, 12 << 10, 48 << 10, 128 << 10} {
		b := make([]byte, badCap)
		releaseSQLPatchDocSlabChunk(&b)
	}
	if total, _ := w19StrongPoolSnapshot(); total != 0 {
		t.Fatalf("invalid chunks polluted strong pool: totalBytes=%d, want 0", total)
	}

	// Direct isolated pool validation: reject mismatched cap/bucket and enforce 16 MiB cap.
	var iso sqlPatchDocSlabStrongPool
	bad4k := make([]byte, 4<<10)
	if iso.put(1, 8<<10, &bad4k) {
		t.Fatalf("iso.put accepted 4 KiB chunk into 8 KiB bucket")
	}
	if iso.put(-1, 4<<10, &bad4k) || iso.put(5, 4<<10, &bad4k) {
		t.Fatalf("iso.put accepted out-of-range bucket")
	}

	// Fill the global 16 MiB strong cap using a mix of all 5 classes + extra overflow chunks.
	// 250 * 64 KiB = 16,000 KiB
	// + 8 * 32 KiB = 256 KiB (16,256 KiB)
	// + 4 * 16 KiB = 64 KiB (16,320 KiB)
	// + 4 * 8 KiB  = 32 KiB (16,352 KiB)
	// + 8 * 4 KiB  = 32 KiB (16,384 KiB == exact 16 MiB!)
	plan := []struct {
		size  int
		count int
	}{
		{64 << 10, 250},
		{32 << 10, 8},
		{16 << 10, 4},
		{8 << 10, 4},
		{4 << 10, 8},
	}
	var exactChunks []*[]byte
	for _, step := range plan {
		for i := 0; i < step.count; i++ {
			exactChunks = append(exactChunks, acquireSQLPatchDocSlabChunk(step.size))
		}
	}
	// Additional 32 overflow 64 KiB chunks beyond the 16 MiB cap.
	overflowChunks := make([]*[]byte, 32)
	for i := range overflowChunks {
		overflowChunks[i] = acquireSQLPatchDocSlabChunk(64 << 10)
	}

	for _, p := range exactChunks {
		releaseSQLPatchDocSlabChunk(p)
	}
	total, counts := w19StrongPoolSnapshot()
	if total != sqlPatchDocSlabStrongPoolMaxBytes {
		t.Fatalf("exact fill totalBytes=%d, want %d", total, sqlPatchDocSlabStrongPoolMaxBytes)
	}
	if counts != [5]int{8, 4, 4, 8, 250} {
		t.Fatalf("exact fill counts=%v, want [8 4 4 8 250]", counts)
	}

	// Releasing overflow chunks must NOT exceed 16 MiB strong cap and must spill to sync.Pool.
	for _, p := range overflowChunks {
		releaseSQLPatchDocSlabChunk(p)
	}
	totalAfterOverflow, countsAfterOverflow := w19StrongPoolSnapshot()
	if totalAfterOverflow != sqlPatchDocSlabStrongPoolMaxBytes {
		t.Fatalf("after overflow totalBytes=%d, want %d", totalAfterOverflow, sqlPatchDocSlabStrongPoolMaxBytes)
	}
	if countsAfterOverflow != counts {
		t.Fatalf("after overflow counts=%v, want unchanged %v", countsAfterOverflow, counts)
	}

	// Survive GC at exact 16 MiB cap.
	runtime.GC()
	totalAfterGC, countsAfterGC := w19StrongPoolSnapshot()
	if totalAfterGC != sqlPatchDocSlabStrongPoolMaxBytes || countsAfterGC != counts {
		t.Fatalf("after GC: total=%d counts=%v, want total=%d counts=%v",
			totalAfterGC, countsAfterGC, sqlPatchDocSlabStrongPoolMaxBytes, counts)
	}

	// Re-acquire all 250 + 32 64 KiB chunks; verify zero aliasing among live chunks.
	seen := make(map[uintptr]struct{}, 282)
	live := make([]*[]byte, 0, 282)
	for i := 0; i < 282; i++ {
		p := acquireSQLPatchDocSlabChunk(64 << 10)
		if len(*p) != 64<<10 || cap(*p) != 64<<10 {
			t.Fatalf("reacquired 64 KiB chunk[%d] len=%d cap=%d", i, len(*p), cap(*p))
		}
		ptr := w19ChunkPtr(p)
		if _, dup := seen[ptr]; dup {
			t.Fatalf("duplicate live pointer at index %d", i)
		}
		seen[ptr] = struct{}{}
		live = append(live, p)
	}
	for _, p := range live {
		releaseSQLPatchDocSlabChunk(p)
	}
}

func TestW19_PatchDocSlab_StageLifetime_OrdinaryInsertUpdate(t *testing.T) {
	ctx := context.Background()
	sqlDB, mgr, cleanup := w14_2_openDB(t)
	defer cleanup()

	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE w19_ord (id BIGINT PRIMARY KEY, val BIGINT NOT NULL, note TEXT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}

	connector := NewConnector(mgr)
	drvConn, err := connector.Connect(ctx)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = drvConn.Close() }()
	sc := drvConn.(*sqlConn)

	drvTx, err := sc.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	rawTx := sc.activeTx

	// BEGIN; INSERT 32 rows; UPDATE all 32 rows in the same tx (ordinary == true!).
	const rowsN = 32
	for i := 1; i <= rowsN; i++ {
		q := fmt.Sprintf(`INSERT INTO w19_ord (id, val, note) VALUES (%d, %d, '%s')`, i, i*10, strings.Repeat("a", 64))
		if _, err := sc.ExecContext(ctx, q, nil); err != nil {
			_ = drvTx.Rollback()
			t.Fatalf("INSERT %d: %v", i, err)
		}
	}
	updSQL := w19BuildValuesUpdateSQL("w19_ord", 1, rowsN, 7)
	if _, err := sc.ExecContext(ctx, updSQL, nil); err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("UPDATE: %v", err)
	}

	// stagePatchSlab chunks MUST still be owned by rawTx (NOT released in closeCommitResources!).
	if got := w19TxStagePatchSlabChunkCount(rawTx); got == 0 {
		_ = drvTx.Rollback()
		t.Fatalf("expected pooled stagePatchSlab chunks attached to active tx before Commit, got 0")
	}

	if err := drvTx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if regLen := txUpdateOpsRegistryLen(); regLen != 0 {
		t.Fatalf("post-commit txUpdateOpsRegistryLen=%d, want 0", regLen)
	}

	wantNote := strings.Repeat("a", 64)
	for i := 1; i <= rowsN; i++ {
		var val int64
		var note string
		if err := sqlDB.QueryRowContext(ctx, `SELECT val, note FROM w19_ord WHERE id = $1`, i).Scan(&val, &note); err != nil {
			t.Fatalf("SELECT id=%d: %v", i, err)
		}
		wantVal := int64(i*10 + 7)
		if val != wantVal || note != wantNote {
			t.Fatalf("row %d = (%d, %q), want (%d, %q)", i, val, note, wantVal, wantNote)
		}
	}
}

func TestW19_PatchDocSlab_StageLifetime_StagedCreatedTable(t *testing.T) {
	ctx := context.Background()
	sqlDB, mgr, cleanup := w14_2_openDB(t)
	defer cleanup()

	connector := NewConnector(mgr)
	drvConn, err := connector.Connect(ctx)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = drvConn.Close() }()
	sc := drvConn.(*sqlConn)

	drvTx, err := sc.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}

	if _, err := sc.ExecContext(ctx, `CREATE TABLE w19_staged_tbl (id BIGINT PRIMARY KEY, val BIGINT NOT NULL, note TEXT) ENGINE = row`, nil); err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("CREATE TABLE in tx: %v", err)
	}
	const rowsN = 24
	for i := 1; i <= rowsN; i++ {
		q := fmt.Sprintf(`INSERT INTO w19_staged_tbl (id, val, note) VALUES (%d, %d, '%s')`, i, i*5, strings.Repeat("s", 64))
		if _, err := sc.ExecContext(ctx, q, nil); err != nil {
			_ = drvTx.Rollback()
			t.Fatalf("INSERT %d: %v", i, err)
		}
	}
	updSQL := w19BuildValuesUpdateSQL("w19_staged_tbl", 1, rowsN, 11)
	if _, err := sc.ExecContext(ctx, updSQL, nil); err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("UPDATE staged-created table: %v", err)
	}

	if err := drvTx.Commit(); err != nil {
		t.Fatalf("Commit staged-created table tx: %v", err)
	}
	if regLen := txUpdateOpsRegistryLen(); regLen != 0 {
		t.Fatalf("post-commit txUpdateOpsRegistryLen=%d, want 0", regLen)
	}

	wantNote := strings.Repeat("s", 64)
	for i := 1; i <= rowsN; i++ {
		var val int64
		var note string
		if err := sqlDB.QueryRowContext(ctx, `SELECT val, note FROM w19_staged_tbl WHERE id = $1`, i).Scan(&val, &note); err != nil {
			t.Fatalf("SELECT id=%d: %v", i, err)
		}
		wantVal := int64(i*5 + 11)
		if val != wantVal || note != wantNote {
			t.Fatalf("row %d = (%d, %q), want (%d, %q)", i, val, note, wantVal, wantNote)
		}
	}
}

func TestW19_PatchDocSlab_StageLifetime_RollbackToSavepoint(t *testing.T) {
	ctx := context.Background()
	sqlDB, mgr, cleanup := w14_2_openDB(t)
	defer cleanup()

	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE w19_sp (id BIGINT PRIMARY KEY, val BIGINT NOT NULL, note TEXT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	const rowsN = 32
	for i := 1; i <= rowsN; i++ {
		if _, err := sqlDB.ExecContext(ctx, `INSERT INTO w19_sp (id, val, note) VALUES ($1, $2, $3)`, i, i*10, "seed"); err != nil {
			t.Fatalf("seed INSERT %d: %v", i, err)
		}
	}

	connector := NewConnector(mgr)
	drvConn, err := connector.Connect(ctx)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = drvConn.Close() }()
	sc := drvConn.(*sqlConn)

	drvTx, err := sc.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	rawTx := sc.activeTx

	// Batch 1: rows 1..16 before savepoint.
	if _, err := sc.ExecContext(ctx, w19BuildValuesUpdateSQL("w19_sp", 1, 16, 10), nil); err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("UPDATE batch 1: %v", err)
	}
	chunksAfterBatch1 := w19TxStagePatchSlabChunkCount(rawTx)
	if chunksAfterBatch1 == 0 {
		_ = drvTx.Rollback()
		t.Fatalf("expected stagePatchSlab chunks after batch 1, got 0")
	}

	if _, err := sc.ExecContext(ctx, `SAVEPOINT sp1`, nil); err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("SAVEPOINT sp1: %v", err)
	}
	// Batch 2: rows 17..32 inside savepoint.
	if _, err := sc.ExecContext(ctx, w19BuildValuesUpdateSQL("w19_sp", 17, 16, 100), nil); err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("UPDATE batch 2: %v", err)
	}
	chunksAfterBatch2 := w19TxStagePatchSlabChunkCount(rawTx)
	if chunksAfterBatch2 <= chunksAfterBatch1 {
		_ = drvTx.Rollback()
		t.Fatalf("expected additional stagePatchSlab chunks after batch 2: batch1=%d batch2=%d", chunksAfterBatch1, chunksAfterBatch2)
	}

	if _, err := sc.ExecContext(ctx, `ROLLBACK TO SAVEPOINT sp1`, nil); err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("ROLLBACK TO SAVEPOINT sp1: %v", err)
	}
	// Chunks MUST NOT be released on ROLLBACK TO SAVEPOINT (only on tx close).
	if got := w19TxStagePatchSlabChunkCount(rawTx); got != chunksAfterBatch2 {
		_ = drvTx.Rollback()
		t.Fatalf("chunks changed across ROLLBACK TO SAVEPOINT: got=%d want=%d", got, chunksAfterBatch2)
	}

	if err := drvTx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if regLen := txUpdateOpsRegistryLen(); regLen != 0 {
		t.Fatalf("post-commit txUpdateOpsRegistryLen=%d, want 0", regLen)
	}

	for i := 1; i <= rowsN; i++ {
		var val int64
		var note string
		if err := sqlDB.QueryRowContext(ctx, `SELECT val, note FROM w19_sp WHERE id = $1`, i).Scan(&val, &note); err != nil {
			t.Fatalf("SELECT id=%d: %v", i, err)
		}
		if i <= 16 {
			wantVal := int64(i*10 + 10)
			if val != wantVal || note != "seed" {
				t.Fatalf("row %d = (%d, %q), want (%d, \"seed\")", i, val, note, wantVal)
			}
		} else {
			wantVal := int64(i * 10)
			if val != wantVal || note != "seed" {
				t.Fatalf("rolled-back row %d = (%d, %q), want (%d, \"seed\")", i, val, note, wantVal)
			}
		}
	}
}

func TestW19_PatchDocSlab_StageLifetime_TxValidate(t *testing.T) {
	ctx := context.Background()
	sqlDB, mgr, cleanup := w14_2_openDB(t)
	defer cleanup()

	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE w19_val (id BIGINT PRIMARY KEY, val BIGINT NOT NULL, note TEXT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	const rowsN = 32
	for i := 1; i <= rowsN; i++ {
		if _, err := sqlDB.ExecContext(ctx, `INSERT INTO w19_val (id, val, note) VALUES ($1, $2, $3)`, i, i*10, "seed"); err != nil {
			t.Fatalf("seed INSERT %d: %v", i, err)
		}
	}

	connector := NewConnector(mgr)
	drvConn, err := connector.Connect(ctx)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = drvConn.Close() }()
	sc := drvConn.(*sqlConn)

	drvTx, err := sc.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	rawTx := sc.activeTx

	if _, err := sc.ExecContext(ctx, w19BuildValuesUpdateSQL("w19_val", 1, rowsN, 5), nil); err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("UPDATE: %v", err)
	}
	chunksBeforeValidate := w19TxStagePatchSlabChunkCount(rawTx)
	if chunksBeforeValidate == 0 {
		_ = drvTx.Rollback()
		t.Fatalf("expected stagePatchSlab chunks before Validate, got 0")
	}

	// tx.Validate(ctx) runs commit-attempt cleanup (closeCommitResources);
	// stagePatchSlab chunks MUST stay owned until drvTx.Commit() returns.
	if err := rawTx.Validate(ctx); err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("rawTx.Validate: %v", err)
	}
	if got := w19TxStagePatchSlabChunkCount(rawTx); got != chunksBeforeValidate {
		_ = drvTx.Rollback()
		t.Fatalf("stagePatchSlab chunks released prematurely during Validate: got=%d want=%d", got, chunksBeforeValidate)
	}

	if err := drvTx.Commit(); err != nil {
		t.Fatalf("Commit after Validate: %v", err)
	}
	if regLen := txUpdateOpsRegistryLen(); regLen != 0 {
		t.Fatalf("post-commit txUpdateOpsRegistryLen=%d, want 0", regLen)
	}

	for i := 1; i <= rowsN; i++ {
		var val int64
		var note string
		if err := sqlDB.QueryRowContext(ctx, `SELECT val, note FROM w19_val WHERE id = $1`, i).Scan(&val, &note); err != nil {
			t.Fatalf("SELECT id=%d: %v", i, err)
		}
		wantVal := int64(i*10 + 5)
		if val != wantVal || note != "seed" {
			t.Fatalf("row %d = (%d, %q), want (%d, \"seed\")", i, val, note, wantVal)
		}
	}
}

func TestW19_PatchDocSlab_CommitRetryRebase(t *testing.T) {
	w19SaveAndClearStrongPatchSlabPool(t)
	ctx := context.Background()
	sqlDB, _, cleanup := w14_2_openDB(t)
	defer cleanup()

	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE w19_rebase (id BIGINT PRIMARY KEY, val BIGINT NOT NULL, note TEXT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	const rowsN = 64
	for i := 1; i <= rowsN; i++ {
		if _, err := sqlDB.ExecContext(ctx, `INSERT INTO w19_rebase (id, val, note) VALUES ($1, $2, $3)`, i, 1000, "seed"); err != nil {
			t.Fatalf("seed INSERT %d: %v", i, err)
		}
	}

	for round := 1; round <= 3; round++ {
		tx1, err := sqlDB.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("round %d tx1 BeginTx: %v", round, err)
		}
		tx2, err := sqlDB.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			_ = tx1.Rollback()
			t.Fatalf("round %d tx2 BeginTx: %v", round, err)
		}

		q1 := w19BuildValuesUpdateSQL("w19_rebase", 1, rowsN, 7)
		q2 := w19BuildValuesUpdateSQL("w19_rebase", 1, rowsN, 13)
		if _, err := tx1.ExecContext(ctx, q1); err != nil {
			_ = tx1.Rollback()
			_ = tx2.Rollback()
			t.Fatalf("round %d tx1 UPDATE: %v", round, err)
		}
		if _, err := tx2.ExecContext(ctx, q2); err != nil {
			_ = tx1.Rollback()
			_ = tx2.Rollback()
			t.Fatalf("round %d tx2 UPDATE: %v", round, err)
		}
		if err := tx1.Commit(); err != nil {
			_ = tx2.Rollback()
			t.Fatalf("round %d tx1 Commit: %v", round, err)
		}
		// tx2 must rebase all 64 rows via applyCommitRebase + pooled commitPatchSlab
		// and release commitPatchSlab in closeCommitResources() + stagePatchSlab on Commit return.
		if err := tx2.Commit(); err != nil {
			t.Fatalf("round %d tx2 Commit (rebase): %v", round, err)
		}
		if regLen := txUpdateOpsRegistryLen(); regLen != 0 {
			t.Fatalf("round %d post-commit txUpdateOpsRegistryLen=%d, want 0", round, regLen)
		}

		// Force GC between rounds; strong freelist must remain populated.
		runtime.GC()
		if total, _ := w19StrongPoolSnapshot(); total == 0 {
			t.Fatalf("round %d strong pool unexpectedly empty after Commit + GC", round)
		}
	}

	wantVal := int64(1000 + 3*(7+13))
	for i := 1; i <= rowsN; i++ {
		var val int64
		var note string
		if err := sqlDB.QueryRowContext(ctx, `SELECT val, note FROM w19_rebase WHERE id = $1`, i).Scan(&val, &note); err != nil {
			t.Fatalf("SELECT id=%d: %v", i, err)
		}
		if val != wantVal || note != "seed" {
			t.Fatalf("row %d = (%d, %q), want (%d, \"seed\")", i, val, note, wantVal)
		}
	}
}

func TestW19_PatchDocSlabStrongPool_RaceStress(t *testing.T) {
	// 1. Direct concurrent acquire/write/verify/release across all 5 classes.
	sizes := []int{4 << 10, 8 << 10, 16 << 10, 32 << 10, 64 << 10}
	var wg sync.WaitGroup
	const workers = 16
	const iters = 200
	errCh := make(chan error, workers)
	for g := 0; g < workers; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				sz := sizes[(id+i)%len(sizes)]
				p := acquireSQLPatchDocSlabChunk(sz)
				if len(*p) != sz || cap(*p) != sz {
					errCh <- fmt.Errorf("worker %d iter %d: len=%d cap=%d want %d", id, i, len(*p), cap(*p), sz)
					return
				}
				fill := byte((id*31 + i) & 0xff)
				(*p)[0] = fill
				(*p)[sz-1] = fill ^ 0x5a
				if (*p)[0] != fill || (*p)[sz-1] != fill^0x5a {
					errCh <- fmt.Errorf("worker %d iter %d: data corruption", id, i)
					return
				}
				releaseSQLPatchDocSlabChunk(p)
				if i%50 == 0 && id == 0 {
					runtime.GC()
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// 2. Concurrent SQL RC batched UPDATE transactions under -race.
	ctx := context.Background()
	sqlDB, _, cleanup := w14_2_openDB(t)
	defer cleanup()
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE w19_race (id BIGINT PRIMARY KEY, val BIGINT NOT NULL, note TEXT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	const rowsN = 32
	for i := 1; i <= rowsN; i++ {
		if _, err := sqlDB.ExecContext(ctx, `INSERT INTO w19_race (id, val, note) VALUES ($1, 0, 'seed')`, i); err != nil {
			t.Fatalf("seed INSERT %d: %v", i, err)
		}
	}

	const sqlWorkers = 6
	const sqlRounds = 5
	sqlErrCh := make(chan error, sqlWorkers)
	for w := 0; w < sqlWorkers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for r := 0; r < sqlRounds; r++ {
				tx, err := sqlDB.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
				if err != nil {
					sqlErrCh <- fmt.Errorf("worker %d round %d BeginTx: %w", workerID, r, err)
					return
				}
				q := w19BuildValuesUpdateSQL("w19_race", 1, rowsN, 1)
				if _, err := tx.ExecContext(ctx, q); err != nil {
					_ = tx.Rollback()
					sqlErrCh <- fmt.Errorf("worker %d round %d UPDATE: %w", workerID, r, err)
					return
				}
				if err := tx.Commit(); err != nil {
					sqlErrCh <- fmt.Errorf("worker %d round %d Commit: %w", workerID, r, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(sqlErrCh)
	for err := range sqlErrCh {
		t.Fatal(err)
	}
	if regLen := txUpdateOpsRegistryLen(); regLen != 0 {
		t.Fatalf("post-stress txUpdateOpsRegistryLen=%d, want 0", regLen)
	}

	wantTotal := int64(sqlWorkers * sqlRounds)
	for i := 1; i <= rowsN; i++ {
		var val int64
		if err := sqlDB.QueryRowContext(ctx, `SELECT val FROM w19_race WHERE id = $1`, i).Scan(&val); err != nil {
			t.Fatalf("SELECT id=%d: %v", i, err)
		}
		if val != wantTotal {
			t.Fatalf("row %d val=%d, want %d", i, val, wantTotal)
		}
	}
}

func BenchmarkW19_PatchDocSlabStrongPool_PeriodicGC(b *testing.B) {
	const numDocs = 256
	doc := bytes.Repeat([]byte("x"), 220) // 256 * 220 = ~56 KiB -> fits in 1 pooled 64 KiB chunk

	// Warm the strong pool once.
	warm := newPooledSQLPatchDocSlab(numDocs)
	for i := 0; i < numDocs; i++ {
		_ = warm.copy(doc)
	}
	warm.release()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i > 0 && i%64 == 0 {
			b.StopTimer()
			runtime.GC()
			b.StartTimer()
		}
		slab := newPooledSQLPatchDocSlab(numDocs)
		for j := 0; j < numDocs; j++ {
			_ = slab.copy(doc)
		}
		slab.release()
	}
}
