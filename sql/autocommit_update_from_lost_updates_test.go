package sql

import (
	"context"
	stdsql "database/sql"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/collections"
)

func TestAutocommitUpdateFromLostUpdates(t *testing.T) {
	cases := []struct {
		name      string
		ddl       string
		nRows     int
		workers   int
		iters     int
		withGuard bool
		fromTable bool
	}{
		{
			name:      "row_4x2_plain",
			ddl:       "CREATE TABLE r (id BIGINT PRIMARY KEY, b BIGINT NOT NULL)",
			nRows:     4,
			workers:   2,
			iters:     20,
			withGuard: false,
		},
		{
			name:      "row_4x2_guard",
			ddl:       "CREATE TABLE r (id BIGINT PRIMARY KEY, b BIGINT NOT NULL)",
			nRows:     4,
			workers:   2,
			iters:     20,
			withGuard: true,
		},
		{
			name:      "json_4x2_plain",
			ddl:       "CREATE TABLE r (id BIGINT PRIMARY KEY, b BIGINT NOT NULL) ENGINE = document WITH (document_format = 'json')",
			nRows:     4,
			workers:   2,
			iters:     20,
			withGuard: false,
		},
		{
			name:      "json_4x2_guard",
			ddl:       "CREATE TABLE r (id BIGINT PRIMARY KEY, b BIGINT NOT NULL) ENGINE = document WITH (document_format = 'json')",
			nRows:     4,
			workers:   2,
			iters:     20,
			withGuard: true,
		},
		{
			name:      "row_1200x4_plain",
			ddl:       "CREATE TABLE r (id BIGINT PRIMARY KEY, b BIGINT NOT NULL)",
			nRows:     1200,
			workers:   4,
			iters:     3,
			withGuard: false,
		},
		{
			name:      "json_1200x4_plain",
			ddl:       "CREATE TABLE r (id BIGINT PRIMARY KEY, b BIGINT NOT NULL) ENGINE = document WITH (document_format = 'json')",
			nRows:     1200,
			workers:   4,
			iters:     3,
			withGuard: false,
		},
		{
			name:      "row_1x2_plain",
			ddl:       "CREATE TABLE r (id BIGINT PRIMARY KEY, b BIGINT NOT NULL)",
			nRows:     1,
			workers:   2,
			iters:     20,
			withGuard: false,
		},
		{
			name:      "row_4x2_from_table",
			ddl:       "CREATE TABLE r (id BIGINT PRIMARY KEY, b BIGINT NOT NULL)",
			nRows:     4,
			workers:   2,
			iters:     20,
			fromTable: true,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			_, _, _, db := w10_4_openNativeCOWDB(t)
			ctx := context.Background()
			db.SetMaxOpenConns(tc.workers + 2)
			db.SetMaxIdleConns(tc.workers + 2)

			if _, err := db.ExecContext(ctx, tc.ddl); err != nil {
				t.Fatalf("CREATE TABLE: %v", err)
			}
			var seed strings.Builder
			seed.WriteString("INSERT INTO r (id, b) VALUES ")
			for i := 1; i <= tc.nRows; i++ {
				if i > 1 {
					seed.WriteByte(',')
				}
				fmt.Fprintf(&seed, "(%d,0)", i)
			}
			if _, err := db.ExecContext(ctx, seed.String()); err != nil {
				t.Fatalf("seed r: %v", err)
			}

			var updSQL string
			if tc.fromTable {
				if _, err := db.ExecContext(ctx, "CREATE TABLE vsrc (vid BIGINT PRIMARY KEY, d BIGINT NOT NULL)"); err != nil {
					t.Fatalf("CREATE vsrc: %v", err)
				}
				var vseed strings.Builder
				vseed.WriteString("INSERT INTO vsrc (vid, d) VALUES ")
				for i := 1; i <= tc.nRows; i++ {
					if i > 1 {
						vseed.WriteByte(',')
					}
					fmt.Fprintf(&vseed, "(%d,1)", i)
				}
				if _, err := db.ExecContext(ctx, vseed.String()); err != nil {
					t.Fatalf("seed vsrc: %v", err)
				}
				updSQL = "UPDATE r SET b = b + vsrc.d FROM vsrc WHERE r.id = vsrc.vid"
			} else {
				var u strings.Builder
				u.WriteString("UPDATE r SET b = b + v.d FROM (VALUES ")
				for i := 1; i <= tc.nRows; i++ {
					if i > 1 {
						u.WriteByte(',')
					}
					fmt.Fprintf(&u, "(%d,1)", i)
				}
				u.WriteString(") AS v(vid, d) WHERE r.id = v.vid")
				if tc.withGuard {
					u.WriteString(" AND r.b >= 0")
				}
				updSQL = u.String()
			}

			for it := 0; it < tc.iters; it++ {
				start := make(chan struct{})
				errCh := make(chan error, tc.workers)
				var wg sync.WaitGroup
				for w := 0; w < tc.workers; w++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						<-start
						res, err := db.ExecContext(ctx, updSQL)
						if err != nil {
							errCh <- err
							return
						}
						aff, err := res.RowsAffected()
						if err != nil {
							errCh <- err
							return
						}
						if aff != int64(tc.nRows) {
							errCh <- fmt.Errorf("RowsAffected=%d, want %d", aff, tc.nRows)
						}
					}()
				}
				close(start)
				wg.Wait()
				close(errCh)
				for err := range errCh {
					t.Fatalf("iter %d: autocommit UPDATE ... FROM error: %v", it, err)
				}
			}

			var gotSum int64
			if err := db.QueryRowContext(ctx, "SELECT SUM(b) FROM r").Scan(&gotSum); err != nil {
				t.Fatalf("SELECT SUM(b): %v", err)
			}
			wantSum := int64(tc.nRows * tc.workers * tc.iters)
			if gotSum != wantSum {
				t.Fatalf("LOST UPDATES: SUM(b) = %d, want %d (lost %d updates)", gotSum, wantSum, wantSum-gotSum)
			}
		})
	}
}

func Test2441VolatileFromEvaluatedOnceAcrossRCLockRefresh(t *testing.T) {
	cases := []struct {
		name         string
		whereExtra   string
		wantAffected int64
		wantB        int64
	}{
		{
			name:         "update_applies_retained_value",
			whereExtra:   "",
			wantAffected: 1,
			wantB:        1,
		},
		{
			name:         "recheck_discards_without_reeval",
			whereExtra:   " AND r.b = 0",
			wantAffected: 0,
			wantB:        99,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			_, _, _, db := w10_4_openNativeCOWDB(t)
			ctx := context.Background()
			db.SetMaxOpenConns(4)
			db.SetMaxIdleConns(4)

			if _, err := db.ExecContext(ctx, "CREATE TABLE r (id BIGINT PRIMARY KEY, b BIGINT NOT NULL)"); err != nil {
				t.Fatalf("CREATE TABLE r: %v", err)
			}
			if _, err := db.ExecContext(ctx, "INSERT INTO r (id, b) VALUES (1, 0)"); err != nil {
				t.Fatalf("INSERT r: %v", err)
			}

			txHolder, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
			if err != nil {
				t.Fatalf("BeginTx holder: %v", err)
			}
			if _, err := txHolder.ExecContext(ctx, "UPDATE r SET b = 99 WHERE id = 1"); err != nil {
				_ = txHolder.Rollback()
				t.Fatalf("holder UPDATE: %v", err)
			}

			var fromEvals atomic.Int64
			evalHook := func() {
				fromEvals.Add(1)
			}
			prevEval := testMultiDMLFromEval.Swap(&evalHook)
			defer testMultiDMLFromEval.Store(prevEval)

			initialJoinDone := make(chan struct{})
			var hookOnce sync.Once
			hook := func() {
				hookOnce.Do(func() { close(initialJoinDone) })
			}
			prev := testBeforeMultiDMLRCLock.Swap(&hook)
			defer testBeforeMultiDMLRCLock.Store(prev)

			updSQL := "UPDATE r SET b = v.d FROM (VALUES (1, CASE WHEN random() < 2 THEN 12345 ELSE 67890 END)) AS v(vid, d) WHERE r.id = v.vid" + tc.whereExtra
			type updOutcome struct {
				res stdsql.Result
				err error
			}
			outCh := make(chan updOutcome, 1)
			go func() {
				res, err := db.ExecContext(ctx, updSQL)
				outCh <- updOutcome{res: res, err: err}
			}()

			select {
			case <-initialJoinDone:
			case out := <-outCh:
				_ = txHolder.Rollback()
				t.Fatalf("UPDATE ... FROM finished before RC lock wait: err=%v", out.err)
			}
			if err := txHolder.Commit(); err != nil {
				t.Fatalf("commit txHolder: %v", err)
			}
			out := <-outCh
			if out.err != nil {
				t.Fatalf("UPDATE ... FROM volatile: %v", out.err)
			}
			res := out.res
			if got := fromEvals.Load(); got != 1 {
				t.Fatalf("FROM source evaluated %d times across RC lock refresh, want 1", got)
			}
			aff, err := res.RowsAffected()
			if err != nil {
				t.Fatalf("RowsAffected: %v", err)
			}
			if aff != tc.wantAffected {
				t.Fatalf("RowsAffected = %d, want %d", aff, tc.wantAffected)
			}
			var gotB int64
			if err := db.QueryRowContext(ctx, "SELECT b FROM r WHERE id = 1").Scan(&gotB); err != nil {
				t.Fatalf("SELECT b: %v", err)
			}
			if tc.wantAffected == 0 {
				if gotB != tc.wantB {
					t.Fatalf("b = %d, want %d", gotB, tc.wantB)
				}
			} else if gotB != 12345 {
				t.Fatalf("b = %d, want 12345 (retained volatile expression value)", gotB)
			}
		})
	}
}

func Test2441AutocommitUpdateFromStats(t *testing.T) {
	t.Run("json", func(t *testing.T) {
		_, _, conn, db := w10_4_openNativeCOWDB(t)
		ctx := context.Background()

		if _, err := db.ExecContext(ctx, "CREATE TABLE r (id BIGINT PRIMARY KEY, b BIGINT NOT NULL) ENGINE = document WITH (document_format = 'json')"); err != nil {
			t.Fatalf("CREATE TABLE r: %v", err)
		}
		if _, err := db.ExecContext(ctx, "INSERT INTO r (id, b) VALUES (1, 10), (2, 20), (3, 30)"); err != nil {
			t.Fatalf("INSERT r: %v", err)
		}

		// Multi-row update -> ChunksExecuted == 1, JSONPatchUsed == 3.
		conn.ResetUpdateStats()
		res, err := db.ExecContext(ctx, "UPDATE r SET b = b + v.d FROM (VALUES (1,1),(2,2),(3,3)) AS v(vid, d) WHERE r.id = v.vid")
		if err != nil {
			t.Fatalf("multi-row UPDATE ... FROM: %v", err)
		}
		if aff, err := res.RowsAffected(); err != nil || aff != 3 {
			t.Fatalf("RowsAffected = %d err=%v, want 3", aff, err)
		}
		st := conn.UpdateStats()
		if st.ChunksExecuted != 1 || st.JSONPatchUsed != 3 {
			t.Fatalf("multi-row json UpdateStats = %+v, want ChunksExecuted=1 JSONPatchUsed=3", st)
		}

		// Single-row update -> ChunksExecuted == 0, JSONPatchUsed == 1.
		conn.ResetUpdateStats()
		res, err = db.ExecContext(ctx, "UPDATE r SET b = b + v.d FROM (VALUES (1,5)) AS v(vid, d) WHERE r.id = v.vid")
		if err != nil {
			t.Fatalf("single-row UPDATE ... FROM: %v", err)
		}
		if aff, err := res.RowsAffected(); err != nil || aff != 1 {
			t.Fatalf("RowsAffected = %d err=%v, want 1", aff, err)
		}
		st = conn.UpdateStats()
		if st.ChunksExecuted != 0 || st.JSONPatchUsed != 1 {
			t.Fatalf("single-row json UpdateStats = %+v, want ChunksExecuted=0 JSONPatchUsed=1", st)
		}

		// Zero-row update -> all zero.
		conn.ResetUpdateStats()
		res, err = db.ExecContext(ctx, "UPDATE r SET b = b + v.d FROM (VALUES (999,5)) AS v(vid, d) WHERE r.id = v.vid")
		if err != nil {
			t.Fatalf("zero-row UPDATE ... FROM: %v", err)
		}
		if aff, err := res.RowsAffected(); err != nil || aff != 0 {
			t.Fatalf("RowsAffected = %d err=%v, want 0", aff, err)
		}
		st = conn.UpdateStats()
		if st != (UpdateStats{}) {
			t.Fatalf("zero-row json UpdateStats = %+v, want zero", st)
		}
	})

	t.Run("row_chunks", func(t *testing.T) {
		_, _, conn, db := w10_4_openNativeCOWDB(t)
		ctx := context.Background()

		if _, err := db.ExecContext(ctx, "CREATE TABLE r (id BIGINT PRIMARY KEY, b BIGINT NOT NULL)"); err != nil {
			t.Fatalf("CREATE TABLE r: %v", err)
		}
		if _, err := db.ExecContext(ctx, "INSERT INTO r (id, b) VALUES (1, 10), (2, 20), (3, 30)"); err != nil {
			t.Fatalf("INSERT r: %v", err)
		}
		conn.ResetUpdateStats()
		res, err := db.ExecContext(ctx, "UPDATE r SET b = b + v.d FROM (VALUES (1,1),(2,2),(3,3)) AS v(vid, d) WHERE r.id = v.vid")
		if err != nil {
			t.Fatalf("multi-row row UPDATE ... FROM: %v", err)
		}
		if aff, err := res.RowsAffected(); err != nil || aff != 3 {
			t.Fatalf("RowsAffected = %d err=%v, want 3", aff, err)
		}
		st := conn.UpdateStats()
		if st.ChunksExecuted != 1 {
			t.Fatalf("multi-row row UpdateStats = %+v, want ChunksExecuted=1", st)
		}
	})
}

func Test2441UpdateFromReturningSynchronized(t *testing.T) {
	_, _, _, db := w10_4_openNativeCOWDB(t)
	ctx := context.Background()
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(4)

	if _, err := db.ExecContext(ctx, "CREATE TABLE r (id BIGINT PRIMARY KEY, b BIGINT NOT NULL)"); err != nil {
		t.Fatalf("CREATE TABLE r: %v", err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO r (id, b) VALUES (1, 1)"); err != nil {
		t.Fatalf("INSERT r: %v", err)
	}

	joined := make(chan struct{})
	release := make(chan struct{})
	var pausedOnce atomic.Bool
	hook := func() {
		if pausedOnce.CompareAndSwap(false, true) {
			close(joined)
			<-release
		}
	}
	prev := testAfterMultiDMLJoin.Swap(&hook)
	defer testAfterMultiDMLJoin.Store(prev)

	retDone := make(chan error, 1)
	var retVal int64
	go func() {
		err := db.QueryRowContext(ctx, "UPDATE r SET b = b * 2 FROM (VALUES (1, 0)) AS v(vid, d) WHERE r.id = v.vid RETURNING b").Scan(&retVal)
		retDone <- err
	}()

	<-joined

	nonRetDone := make(chan error, 1)
	go func() {
		_, err := db.ExecContext(ctx, "UPDATE r SET b = b * 2 FROM (VALUES (1, 0)) AS v(vid, d) WHERE r.id = v.vid")
		nonRetDone <- err
	}()

	// Non-RETURNING UPDATE ... FROM must block until RETURNING releases its table lock.
	select {
	case err := <-nonRetDone:
		close(release)
		t.Fatalf("non-RETURNING UPDATE ... FROM completed while RETURNING held post-join lock (err=%v)", err)
	case <-time.After(100 * time.Millisecond):
	}

	close(release)
	if err := <-retDone; err != nil {
		t.Fatalf("RETURNING UPDATE ... FROM failed: %v", err)
	}
	if err := <-nonRetDone; err != nil {
		t.Fatalf("non-RETURNING UPDATE ... FROM failed: %v", err)
	}
	if retVal != 2 {
		t.Fatalf("RETURNING b = %d, want 2", retVal)
	}
	var gotB int64
	if err := db.QueryRowContext(ctx, "SELECT b FROM r WHERE id = 1").Scan(&gotB); err != nil {
		t.Fatalf("SELECT b: %v", err)
	}
	if gotB != 4 {
		t.Fatalf("final b = %d, want 4 (lost doubling update between RETURNING and non-RETURNING)", gotB)
	}
}

func Test2441UpdateFromRetainedColumnarSource(t *testing.T) {
	_, conn, db := w7_1385_openNativeCOWDB(t)
	mgr := conn.mgr
	ctx := context.Background()
	if !mgr.UsesNativeCommandWALApply() {
		t.Fatalf("expected native command WAL backend for #2441 regression test")
	}

	if _, err := db.ExecContext(ctx, "CREATE TABLE r (id BIGINT PRIMARY KEY, b BIGINT NOT NULL)"); err != nil {
		t.Fatalf("CREATE TABLE r: %v", err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO r (id, b) VALUES (1, 10)"); err != nil {
		t.Fatalf("INSERT r: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "src",
		Options: collections.CollectionOptions{
			ColumnStore: &collections.ColumnStoreConfig{
				Enabled:                 true,
				RetainedPayload:         collections.ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: collections.ColumnRetainedPayloadEncodingJSON,
				Columns: []collections.ColumnStoreColumn{
					{Name: "label", Path: "label", ValueType: collections.ColumnStoreValueString, Owner: collections.TypedStorageOwnerRowAsset},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection src: %v", err)
	}
	srcCol, err := mgr.OpenCollection("src")
	if err != nil {
		t.Fatalf("OpenCollection src: %v", err)
	}
	if _, _, err := srcCol.InsertTypedBatchWithStats(
		[][]byte{[]byte("s1")},
		[][]byte{[]byte(`{"id":1,"d":32}`)},
		[]collections.TypedColumnBatch{{Name: "label", Strings: []string{"alpha"}}},
	); err != nil {
		t.Fatalf("InsertTypedBatchWithStats src: %v", err)
	}

	// Confirm the eligibility helper routes retained-columnar sources off the MVCC path.
	stmt, err := Parse("UPDATE r SET b = r.b + src.d FROM src WHERE r.id = src.id")
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	upd := stmt.(*UpdateStmt)
	if eligible, _, _ := updateFromEligibleForMVCCTx(ctx, mgr, upd.Table, upd.From, upd.FromJoins); eligible {
		t.Fatalf("expected updateFromEligibleForMVCCTx to return false for retained-columnar source")
	}

	// Confirm the serialized direct fallback succeeds and updates the row.
	conn.ResetUpdateStats()
	res, err := db.ExecContext(ctx, "UPDATE r SET b = r.b + src.d FROM src WHERE r.id = src.id")
	if err != nil {
		t.Fatalf("UPDATE ... FROM retained-columnar source: %v", err)
	}
	aff, err := res.RowsAffected()
	if err != nil || aff != 1 {
		t.Fatalf("RowsAffected = %d err=%v, want 1", aff, err)
	}
	var gotB int64
	if err := db.QueryRowContext(ctx, "SELECT b FROM r WHERE id = 1").Scan(&gotB); err != nil {
		t.Fatalf("SELECT b: %v", err)
	}
	if gotB != 42 {
		t.Fatalf("b = %d, want 42", gotB)
	}
}

func Test2441UpdateFromAdvisoryLockRejected(t *testing.T) {
	_, _, _, db := w10_4_openNativeCOWDB(t)
	ctx := context.Background()
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(4)

	if _, err := db.ExecContext(ctx, "CREATE TABLE r (id BIGINT PRIMARY KEY, b BIGINT NOT NULL)"); err != nil {
		t.Fatalf("CREATE TABLE r: %v", err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO r (id, b) VALUES (1, 10)"); err != nil {
		t.Fatalf("INSERT r: %v", err)
	}

	holder, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn holder: %v", err)
	}
	defer func() { _ = holder.Close() }()

	var locked any
	if err := holder.QueryRowContext(ctx, "SELECT pg_advisory_lock(244101)").Scan(&locked); err != nil {
		t.Fatalf("holder pg_advisory_lock: %v", err)
	}
	defer func() {
		var ok any
		_ = holder.QueryRowContext(ctx, "SELECT pg_advisory_unlock(244101)").Scan(&ok)
	}()

	// Routed autocommit UPDATE ... FROM holds the target-table read lock, so a
	// blocking pg_advisory_lock inside FROM must be rejected immediately rather
	// than waiting and risking a lock cycle with UPDATE ... RETURNING.
	updCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_, err = db.ExecContext(updCtx, "UPDATE r SET b = v.d FROM (VALUES (1, pg_advisory_lock(244101))) AS v(vid, d) WHERE r.id = v.vid")
	if err == nil {
		t.Fatalf("expected blocking pg_advisory_lock inside routed autocommit UPDATE ... FROM to fail")
	}
	if !strings.Contains(err.Error(), "blocking advisory locks are not supported while holding a table lock") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func Test2441UpdateFromViewSourceKeepsMVCCRecheck(t *testing.T) {
	_, mgr, _, db := w10_4_openNativeCOWDB(t)
	ctx := context.Background()
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(4)

	if _, err := db.ExecContext(ctx, "CREATE TABLE r (id BIGINT PRIMARY KEY, b BIGINT NOT NULL)"); err != nil {
		t.Fatalf("CREATE TABLE r: %v", err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO r (id, b) VALUES (1, 0)"); err != nil {
		t.Fatalf("INSERT r: %v", err)
	}
	if _, err := db.ExecContext(ctx, "CREATE TABLE src (id BIGINT PRIMARY KEY, d BIGINT NOT NULL)"); err != nil {
		t.Fatalf("CREATE TABLE src: %v", err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO src (id, d) VALUES (1, 42)"); err != nil {
		t.Fatalf("INSERT src: %v", err)
	}
	if _, err := db.ExecContext(ctx, "CREATE VIEW v_src AS SELECT id, d FROM src"); err != nil {
		t.Fatalf("CREATE VIEW v_src: %v", err)
	}

	updSQL := "UPDATE r SET b = v_src.d FROM v_src WHERE r.id = v_src.id AND r.b = 0"
	parsed, err := Parse(updSQL)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	upd := parsed.(*UpdateStmt)
	eligible, _, _ := updateFromEligibleForMVCCTx(ctx, mgr, upd.Table, upd.From, upd.FromJoins)
	if !eligible {
		t.Fatalf("expected MVCC-backed view source v_src to remain MVCC-eligible")
	}

	// Hold an RC lock invalidating r.b = 0; the view-backed UPDATE ... FROM must
	// stay on MVCC, wait for commit, recheck r.b = 0, and update 0 rows.
	txHolder, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx holder: %v", err)
	}
	if _, err := txHolder.ExecContext(ctx, "UPDATE r SET b = 99 WHERE id = 1"); err != nil {
		_ = txHolder.Rollback()
		t.Fatalf("holder UPDATE: %v", err)
	}

	initialJoinDone := make(chan struct{})
	var hookOnce sync.Once
	hook := func() {
		hookOnce.Do(func() { close(initialJoinDone) })
	}
	prev := testBeforeMultiDMLRCLock.Swap(&hook)
	defer testBeforeMultiDMLRCLock.Store(prev)

	type updOutcome struct {
		res stdsql.Result
		err error
	}
	outCh := make(chan updOutcome, 1)
	go func() {
		res, err := db.ExecContext(ctx, updSQL)
		outCh <- updOutcome{res: res, err: err}
	}()

	select {
	case <-initialJoinDone:
	case out := <-outCh:
		_ = txHolder.Rollback()
		t.Fatalf("view-backed UPDATE ... FROM finished before RC lock wait: err=%v", out.err)
	}
	if err := txHolder.Commit(); err != nil {
		t.Fatalf("commit txHolder: %v", err)
	}
	out := <-outCh
	if out.err != nil {
		t.Fatalf("view-backed UPDATE ... FROM: %v", out.err)
	}
	if aff, err := out.res.RowsAffected(); err != nil || aff != 0 {
		t.Fatalf("RowsAffected = %d err=%v, want 0 after RC predicate invalidation", aff, err)
	}
	var gotB int64
	if err := db.QueryRowContext(ctx, "SELECT b FROM r WHERE id = 1").Scan(&gotB); err != nil {
		t.Fatalf("SELECT b: %v", err)
	}
	if gotB != 99 {
		t.Fatalf("b = %d, want 99", gotB)
	}
}

func Test2441Walkers_RecursiveCTEWithinGroupAndHiddenRetainedColumnar(t *testing.T) {
	_, conn, db := w7_1385_openNativeCOWDB(t)
	mgr := conn.mgr
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, "CREATE TABLE r (id BIGINT PRIMARY KEY, b BIGINT NOT NULL)"); err != nil {
		t.Fatalf("CREATE TABLE r: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "col_hidden",
		Options: collections.CollectionOptions{
			ColumnStore: &collections.ColumnStoreConfig{
				Enabled:                 true,
				RetainedPayload:         collections.ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: collections.ColumnRetainedPayloadEncodingJSON,
				Columns: []collections.ColumnStoreColumn{
					{Name: "label", Path: "label", ValueType: collections.ColumnStoreValueString, Owner: collections.TypedStorageOwnerRowAsset},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection col_hidden: %v", err)
	}

	// Volatile checks: recursive CTE term and FuncExpr.WithinGroup.
	volatileSQL := []struct {
		name string
		sql  string
	}{
		{
			name: "recursive_cte_term_volatile",
			sql:  "UPDATE r SET b = t.n FROM (WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + CAST(random() AS BIGINT) FROM t WHERE n < 2) SELECT n FROM t) AS t WHERE r.id = t.n",
		},
		{
			name: "within_group_volatile",
			sql:  "UPDATE r SET b = v.p FROM (SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY random()) AS p FROM r) AS v WHERE r.id = 1",
		},
	}
	for _, tc := range volatileSQL {
		t.Run(tc.name, func(t *testing.T) {
			parsed, err := Parse(tc.sql)
			if err != nil {
				t.Fatalf("Parse(%s): %v", tc.name, err)
			}
			upd := parsed.(*UpdateStmt)
			if !updateFromHasVolatileSource(upd.From, upd.FromJoins) {
				t.Fatalf("expected updateFromHasVolatileSource == true for %s", tc.name)
			}
		})
	}

	// Eligibility checks: retained-columnar hidden in expr subquery, recursive term, and self-named CTE.
	ineligibleSQL := []struct {
		name string
		sql  string
	}{
		{
			name: "hidden_in_table_func_arg_subquery",
			sql:  "UPDATE r SET b = g.x FROM generate_series(1, (SELECT COUNT(*) FROM col_hidden)) AS g(x) WHERE r.id = g.x",
		},
		{
			name: "hidden_in_recursive_cte_term",
			sql:  "UPDATE r SET b = t.n FROM (WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t JOIN col_hidden ON t.n = col_hidden.id WHERE n < 2) SELECT n FROM t) AS t WHERE r.id = t.n",
		},
		{
			name: "hidden_in_nonrecursive_self_named_cte",
			sql:  "UPDATE r SET b = col_hidden.id FROM (WITH col_hidden AS (SELECT id FROM col_hidden) SELECT id FROM col_hidden) AS col_hidden WHERE r.id = col_hidden.id",
		},
	}
	for _, tc := range ineligibleSQL {
		t.Run(tc.name, func(t *testing.T) {
			parsed, err := Parse(tc.sql)
			if err != nil {
				t.Fatalf("Parse(%s): %v", tc.name, err)
			}
			upd := parsed.(*UpdateStmt)
			if eligible, _, _ := updateFromEligibleForMVCCTx(ctx, mgr, upd.Table, upd.From, upd.FromJoins); eligible {
				t.Fatalf("expected updateFromEligibleForMVCCTx == false for %s", tc.name)
			}
		})
	}
}
