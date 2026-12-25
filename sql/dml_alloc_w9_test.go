package sql

import (
	"context"
	stdsql "database/sql"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
)

func w9_1434_openNativeCOWDB(tb testing.TB) (*treedb.DB, *Connector, *stdsql.DB) {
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
	db := stdsql.OpenDB(conn)
	tb.Cleanup(func() {
		_ = db.Close()
		_ = conn.Close()
		_ = mgr.Close()
		_ = owner.Close()
	})
	return owner, conn, db
}

func TestW9_1434_SetStagedTemplateJSONBatch_KeySlabIsolationAndEmptyGuard(t *testing.T) {
	var m map[string]map[string][]byte
	ids := [][]byte{
		[]byte(""),
		[]byte("k0001"),
		[]byte("k0002"),
		[]byte(strings.Repeat("L", stagedTemplateJSONDirectMinBytes+8)),
		[]byte("k0004"),
	}
	raws := [][]byte{
		[]byte(`{"id":0}`),
		[]byte(`{"id":1}`),
		nil,
		[]byte(`{"id":3}`),
		[]byte(strings.Repeat("x", stagedTemplateJSONDirectMinBytes+16)),
	}
	setStagedTemplateJSONBatch(&m, "accounts", ids, raws)

	// Mutate caller input slices in-place to prove map keys & values are fully isolated.
	for i := range ids {
		for j := range ids[i] {
			ids[i][j] = 'Z'
		}
	}
	for i := range raws {
		for j := range raws[i] {
			raws[i][j] = 'Q'
		}
	}

	got0, ok0 := lookupStagedTemplateJSON(m, "accounts", []byte(""))
	if !ok0 || string(got0) != `{"id":0}` {
		t.Fatalf("empty key lookup = (%q, %v), want (%q, true)", got0, ok0, `{"id":0}`)
	}
	got1, ok1 := lookupStagedTemplateJSON(m, "accounts", []byte("k0001"))
	if !ok1 || string(got1) != `{"id":1}` {
		t.Fatalf("k0001 lookup = (%q, %v), want (%q, true)", got1, ok1, `{"id":1}`)
	}
	got2, ok2 := lookupStagedTemplateJSON(m, "accounts", []byte("k0002"))
	if !ok2 || got2 != nil {
		t.Fatalf("k0002 lookup = (%q, %v), want (nil, true)", got2, ok2)
	}
	longKey := []byte(strings.Repeat("L", stagedTemplateJSONDirectMinBytes+8))
	got3, ok3 := lookupStagedTemplateJSON(m, "accounts", longKey)
	if !ok3 || string(got3) != `{"id":3}` {
		t.Fatalf("long key lookup = (%q, %v), want (%q, true)", got3, ok3, `{"id":3}`)
	}
	got4, ok4 := lookupStagedTemplateJSON(m, "accounts", []byte("k0004"))
	want4 := strings.Repeat("x", stagedTemplateJSONDirectMinBytes+16)
	if !ok4 || string(got4) != want4 {
		t.Fatalf("k0004 lookup len=%d ok=%v, want len=%d true", len(got4), ok4, len(want4))
	}
}

func TestW9_1434_BuildTemplateV1PatchesInto_ZeroAllocScalarSet(t *testing.T) {
	ops := []compiledUpdateOp{
		{Kind: updateOpSet, Path: "balance", Val: query.Int64Value(12345)},
		{Kind: updateOpInc, Path: "counter", DeltaI64: 7},
		{Kind: updateOpUnset, Path: "note"},
	}
	var buf [4]collections.TemplateV1FieldPatch
	allocs := testing.AllocsPerRun(200, func() {
		patches, err := buildTemplateV1PatchesInto(buf[:0], ops)
		if err != nil || len(patches) != 3 {
			t.Fatalf("buildTemplateV1PatchesInto: len=%d err=%v", len(patches), err)
		}
	})
	if allocs != 0 {
		t.Fatalf("buildTemplateV1PatchesInto scalar allocs = %.1f, want 0", allocs)
	}
}

func TestW9_1434_EvalMultiDMLJoinWithRCLock_AllLockedAndRefreshParity(t *testing.T) {
	_, _, db := w9_1434_openNativeCOWDB(t)
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	for i := 1; i <= 16; i++ {
		if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO accounts (id, balance) VALUES (%d, 1000)`, i)); err != nil {
			t.Fatalf("INSERT %d: %v", i, err)
		}
	}

	// Case 1: allLocked fast path (SELECT ... FOR UPDATE before UPDATE ... FROM VALUES).
	tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx tx1: %v", err)
	}
	rows, err := tx1.QueryContext(ctx, `SELECT id, balance FROM accounts WHERE id IN (1, 2, 3, 4) ORDER BY id FOR UPDATE`)
	if err != nil {
		_ = tx1.Rollback()
		t.Fatalf("SELECT FOR UPDATE: %v", err)
	}
	for rows.Next() {
		var id, bal int64
		if err := rows.Scan(&id, &bal); err != nil {
			_ = rows.Close()
			_ = tx1.Rollback()
			t.Fatalf("Scan: %v", err)
		}
	}
	_ = rows.Close()
	if _, err := tx1.ExecContext(ctx, `UPDATE accounts SET balance = balance + v.delta FROM (VALUES (1, -100), (2, 100), (3, -50), (4, 50)) AS v(id, delta) WHERE accounts.id = v.id`); err != nil {
		_ = tx1.Rollback()
		t.Fatalf("UPDATE FROM VALUES allLocked: %v", err)
	}
	if err := tx1.Commit(); err != nil {
		t.Fatalf("Commit tx1: %v", err)
	}

	// Case 2: concurrent commit forces snapshot refresh inside evalMultiDMLJoinWithRCLock;
	// verify newly inserted row after txA's initial view is NOT admitted on retry,
	// while updated candidate row IS refreshed accurately.
	txHolder, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx holder: %v", err)
	}
	// Explicitly acquire an exclusive row lock on id=5 (the plain increment below
	// takes the lock-free commutative delta-rebase path) so txWaiter blocks until
	// txHolder commits.
	var lockedID int64
	if err := txHolder.QueryRowContext(ctx, `SELECT id FROM accounts WHERE id = 5 FOR UPDATE`).Scan(&lockedID); err != nil {
		_ = txHolder.Rollback()
		t.Fatalf("holder SELECT FOR UPDATE: %v", err)
	}
	if _, err := txHolder.ExecContext(ctx, `UPDATE accounts SET balance = balance + 500 WHERE id = 5`); err != nil {
		_ = txHolder.Rollback()
		t.Fatalf("holder UPDATE: %v", err)
	}

	txWaiter, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		_ = txHolder.Rollback()
		t.Fatalf("BeginTx waiter: %v", err)
	}
	// Take initial snapshot on txWaiter before id=99 exists.
	var dummy int64
	if err := txWaiter.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1`).Scan(&dummy); err != nil {
		_ = txWaiter.Rollback()
		_ = txHolder.Rollback()
		t.Fatalf("txWaiter initial read: %v", err)
	}

	// Insert id=99 concurrently via txHolder BEFORE releasing lock on id=5.
	if _, err := txHolder.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (99, 1000)`); err != nil {
		_ = txWaiter.Rollback()
		_ = txHolder.Rollback()
		t.Fatalf("holder INSERT 99: %v", err)
	}

	// Deterministically synchronize on txWaiter finishing its initial join
	// evaluation (capturing initial snapshot without id=99) and entering
	// lockTracker.lockIDsSorted before committing txHolder.
	initialJoinDone := make(chan struct{})
	var hookOnce sync.Once
	hookFn := func() {
		hookOnce.Do(func() { close(initialJoinDone) })
	}
	testBeforeMultiDMLRCLock.Store(&hookFn)
	defer testBeforeMultiDMLRCLock.Store(nil)

	done := make(chan error, 1)
	go func() {
		// Non-inc SET expression forces evalMultiDMLJoinWithRCLock (not RC delta rebase).
		_, err := txWaiter.ExecContext(ctx, `UPDATE accounts SET balance = v.target FROM (VALUES (5, 7777), (99, 8888)) AS v(id, target) WHERE accounts.id = v.id`)
		done <- err
	}()
	select {
	case <-initialJoinDone:
	case err := <-done:
		_ = txHolder.Rollback()
		_ = txWaiter.Rollback()
		t.Fatalf("waiter UPDATE finished before entering lock acquisition: err=%v", err)
	case <-time.After(10 * time.Second):
		_ = txHolder.Rollback()
		_ = txWaiter.Rollback()
		t.Fatalf("timed out waiting for waiter UPDATE to complete initial join")
	}

	// Commit holder so waiter refreshes its snapshot on id=5 (updated +500 by holder)
	// and retries join restricted to origCandSet={5}, excluding newly committed id=99.
	if err := txHolder.Commit(); err != nil {
		_ = txWaiter.Rollback()
		t.Fatalf("Commit holder: %v", err)
	}
	if err := <-done; err != nil {
		_ = txWaiter.Rollback()
		t.Fatalf("waiter UPDATE: %v", err)
	}
	if err := txWaiter.Commit(); err != nil {
		t.Fatalf("Commit waiter: %v", err)
	}

	var bal5, bal99 int64
	if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 5`).Scan(&bal5); err != nil {
		t.Fatalf("query id=5: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 99`).Scan(&bal99); err != nil {
		t.Fatalf("query id=99: %v", err)
	}
	if bal5 != 7777 {
		t.Fatalf("bal5 = %d, want 7777", bal5)
	}
	if bal99 != 1000 {
		t.Fatalf("bal99 = %d, want 1000 (row inserted after initial view must not be admitted on retry)", bal99)
	}
}

func TestW9_1434_CommitTimeRebase_TxMaterializerReuseAndNewTemplateRefresh(t *testing.T) {
	_, _, db := w9_1434_openNativeCOWDB(t)
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, note TEXT, meta JSONB)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	const numAccounts = 64
	for i := 1; i <= numAccounts; i++ {
		if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO accounts (id, balance) VALUES (%d, 10000)`, i)); err != nil {
			t.Fatalf("INSERT %d: %v", i, err)
		}
	}

	// Open two concurrent READ COMMITTED transactions that both stage delta-rebase
	// UPDATE ... FROM (VALUES ...) on overlapping accounts, AND introduce a brand-new
	// template shape (non-null note) in tx1 before tx2 commits so tx2's commit-time
	// rebase exercises both txMatRegistry reuse AND replaceOrReuseRegisteredTxMaterializer.
	tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx tx1: %v", err)
	}
	tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		_ = tx1.Rollback()
		t.Fatalf("BeginTx tx2: %v", err)
	}

	var b1, b2 strings.Builder
	b1.WriteString(`UPDATE accounts SET balance = balance + v.delta FROM (VALUES `)
	b2.WriteString(`UPDATE accounts SET balance = balance + v.delta FROM (VALUES `)
	for i := 1; i <= numAccounts; i++ {
		if i > 1 {
			b1.WriteString(",")
			b2.WriteString(",")
		}
		fmt.Fprintf(&b1, "(%d, 10)", i)
		fmt.Fprintf(&b2, "(%d, 25)", i)
	}
	b1.WriteString(`) AS v(id, delta) WHERE accounts.id = v.id`)
	b2.WriteString(`) AS v(id, delta) WHERE accounts.id = v.id`)

	// Both stage against the initial snapshot (no FOR UPDATE).
	if _, err := tx1.ExecContext(ctx, b1.String()); err != nil {
		_ = tx1.Rollback()
		_ = tx2.Rollback()
		t.Fatalf("tx1 UPDATE: %v", err)
	}
	if _, err := tx2.ExecContext(ctx, b2.String()); err != nil {
		_ = tx1.Rollback()
		_ = tx2.Rollback()
		t.Fatalf("tx2 UPDATE: %v", err)
	}
	// Introduce a genuinely new nested JSON template shape on id=1 in tx1 before committing tx1
	// so tx2's cached pre-commit materializer hits template-not-found and exercises
	// replaceOrReuseRegisteredTxMaterializer during tx2.Commit().
	if _, err := tx1.ExecContext(ctx, `UPDATE accounts SET note = 'new_template_shape', meta = '{"w9_4_brand_new_tpl":{"deep":7,"arr":[1,2,3]}}' WHERE id = 1`); err != nil {
		_ = tx1.Rollback()
		_ = tx2.Rollback()
		t.Fatalf("tx1 UPDATE note/meta: %v", err)
	}
	if err := tx1.Commit(); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("tx1 Commit: %v", err)
	}
	// tx2 commits after tx1, triggering commit-time rebase on all 64 rows (including id=1's new template).
	reusesBefore := txMaterializerReuseHits.Load()
	replacesBefore := txMatReplaceCount.Load()
	if err := tx2.Commit(); err != nil {
		t.Fatalf("tx2 Commit: %v", err)
	}
	if gotReuses := txMaterializerReuseHits.Load() - reusesBefore; gotReuses < numAccounts {
		t.Fatalf("commit-time rebase txMaterializerReuseHits delta = %d, want >= %d", gotReuses, numAccounts)
	}
	if gotReplaces := txMatReplaceCount.Load() - replacesBefore; gotReplaces < 1 {
		t.Fatalf("commit-time rebase txMatReplaceCount delta = %d, want >= 1 (stale template miss refresh not exercised)", gotReplaces)
	}
	if regLen := txMatRegistryLen(); regLen != 0 {
		t.Fatalf("post-commit txMatRegistryLen = %d, want 0 (leaked materializer)", regLen)
	}

	// Verify exact balances across all 64 accounts (10000 + 10 + 25 = 10035) and note preserved.
	var total int64
	if err := db.QueryRowContext(ctx, `SELECT SUM(balance) FROM accounts`).Scan(&total); err != nil {
		t.Fatalf("SUM(balance): %v", err)
	}
	wantTotal := int64(numAccounts) * 10035
	if total != wantTotal {
		t.Fatalf("SUM(balance) = %d, want %d", total, wantTotal)
	}
	var note string
	if err := db.QueryRowContext(ctx, `SELECT note FROM accounts WHERE id = 1`).Scan(&note); err != nil {
		t.Fatalf("SELECT note: %v", err)
	}
	if note != "new_template_shape" {
		t.Fatalf("note = %q, want %q", note, "new_template_shape")
	}

	// Concurrent 4-worker delta rebase stress verifying zero leaks and exact balance conservation.
	const workers = 4
	const iters = 10
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for it := 0; it < iters; it++ {
				tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
				if err != nil {
					errCh <- err
					return
				}
				if _, err := tx.ExecContext(ctx, `UPDATE accounts SET balance = balance + v.delta FROM (VALUES (1, -5), (2, 5), (3, -7), (4, 7)) AS v(id, delta) WHERE accounts.id = v.id`); err != nil {
					_ = tx.Rollback()
					errCh <- err
					return
				}
				if err := tx.Commit(); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent rebase err: %v", err)
	}
	if regLen := txMatRegistryLen(); regLen != 0 {
		t.Fatalf("post-stress txMatRegistryLen = %d, want 0", regLen)
	}
	if err := db.QueryRowContext(ctx, `SELECT SUM(balance) FROM accounts`).Scan(&total); err != nil {
		t.Fatalf("post-stress SUM(balance): %v", err)
	}
	if total != wantTotal {
		t.Fatalf("post-stress SUM(balance) = %d, want %d", total, wantTotal)
	}
}

func BenchmarkW9_4_BuildTemplateV1PatchesSet(b *testing.B) {
	ops := []compiledUpdateOp{
		{Kind: updateOpSet, Path: "balance", Val: query.Int64Value(999500)},
	}
	var buf [4]collections.TemplateV1FieldPatch
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		patches, err := buildTemplateV1PatchesInto(buf[:0], ops)
		if err != nil || len(patches) != 1 {
			b.Fatal(err)
		}
	}
}

func BenchmarkW9_4_SetStagedTemplateJSONBatch1024(b *testing.B) {
	ids := make([][]byte, 1024)
	raws := make([][]byte, 1024)
	for i := range ids {
		ids[i] = []byte(fmt.Sprintf("%016d", i+1))
		raws[i] = []byte(`{"id":1,"source_id":1,"dest_id":2,"amount":500}`)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var m map[string]map[string][]byte
		setStagedTemplateJSONBatch(&m, "transfers", ids, raws)
		if len(m["transfers"]) != 1024 {
			b.Fatalf("len=%d", len(m["transfers"]))
		}
	}
}

func BenchmarkW9_4_EvalMultiDMLJoinAllLocked(b *testing.B) {
	_, _, db := w9_1434_openNativeCOWDB(b)
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL)`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	const n = 256
	for i := 1; i <= n; i++ {
		if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO accounts (id, balance) VALUES (%d, 1000000)`, i)); err != nil {
			b.Fatalf("INSERT: %v", err)
		}
	}
	var selB, updB strings.Builder
	selB.WriteString(`SELECT id, balance FROM accounts WHERE id IN (`)
	updB.WriteString(`UPDATE accounts SET balance = balance + v.delta FROM (VALUES `)
	for i := 1; i <= n; i++ {
		if i > 1 {
			selB.WriteString(",")
			updB.WriteString(",")
		}
		fmt.Fprintf(&selB, "%d", i)
		delta := 1
		if i%2 == 0 {
			delta = -1
		}
		fmt.Fprintf(&updB, "(%d,%d)", i, delta)
	}
	selB.WriteString(`) ORDER BY id FOR UPDATE`)
	updB.WriteString(`) AS v(id, delta) WHERE accounts.id = v.id`)
	selSQL := selB.String()
	updSQL := updB.String()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			b.Fatal(err)
		}
		rows, err := tx.QueryContext(ctx, selSQL)
		if err != nil {
			_ = tx.Rollback()
			b.Fatal(err)
		}
		for rows.Next() {
			var id, bal int64
			_ = rows.Scan(&id, &bal)
		}
		_ = rows.Close()
		if _, err := tx.ExecContext(ctx, updSQL); err != nil {
			_ = tx.Rollback()
			b.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkW9_4_CommitTimeRebaseMatReuse(b *testing.B) {
	_, _, db := w9_1434_openNativeCOWDB(b)
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL)`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	const n = 256
	for i := 1; i <= n; i++ {
		if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO accounts (id, balance) VALUES (%d, 1000000)`, i)); err != nil {
			b.Fatalf("INSERT: %v", err)
		}
	}
	var updB strings.Builder
	updB.WriteString(`UPDATE accounts SET balance = balance + v.delta FROM (VALUES `)
	for i := 1; i <= n; i++ {
		if i > 1 {
			updB.WriteString(",")
		}
		delta := 1
		if i%2 == 0 {
			delta = -1
		}
		fmt.Fprintf(&updB, "(%d,%d)", i, delta)
	}
	updB.WriteString(`) AS v(id, delta) WHERE accounts.id = v.id`)
	updSQL := updB.String()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			b.Fatal(err)
		}
		tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			_ = tx1.Rollback()
			b.Fatal(err)
		}
		if _, err := tx1.ExecContext(ctx, updSQL); err != nil {
			_ = tx1.Rollback()
			_ = tx2.Rollback()
			b.Fatal(err)
		}
		if _, err := tx2.ExecContext(ctx, updSQL); err != nil {
			_ = tx1.Rollback()
			_ = tx2.Rollback()
			b.Fatal(err)
		}
		if err := tx1.Commit(); err != nil {
			_ = tx2.Rollback()
			b.Fatal(err)
		}
		if err := tx2.Commit(); err != nil {
			b.Fatal(err)
		}
	}
}
