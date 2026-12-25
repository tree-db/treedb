package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
)

func w8_1410_openDB(tb testing.TB) (*stdsql.DB, *collections.CollectionManager, func()) {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, tb.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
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
	return db, mgr, func() {
		_ = db.Close()
		_ = conn.Close()
		_ = mgr.Close()
		_ = owner.Close()
	}
}

func w8_1410_makeSchemaAndRows(n int, escapedStrings bool) (*collections.RowSchema, [][]collections.RowValue) {
	schema := &collections.RowSchema{
		OrderedPrimaryKeyIDs: true,
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			{Name: "uval", Type: collections.RowColUint64},
			{Name: "score", Type: collections.RowColFloat64},
			{Name: "active", Type: collections.RowColBool},
			{Name: "tag", Type: collections.RowColString},
			{Name: "raw", Type: collections.RowColBytes},
			{Name: "meta", Type: collections.RowColJSON},
		},
	}
	rows := make([][]collections.RowValue, n)
	for i := 0; i < n; i++ {
		tag := fmt.Sprintf("acct_%05d", i)
		if escapedStrings && i%3 == 0 {
			tag = fmt.Sprintf("acct_\"%d\"_<tag>&\n\t\\end", i)
		}
		meta := []byte(fmt.Sprintf(`{"k":%d,"flag":%t}`, i, i%2 == 0))
		row := []collections.RowValue{
			{Int64: int64(i + 1)},
			{Uint64: uint64(i * 10)},
			{Float64: float64(i) * 0.25},
			{Bool: i%2 == 0},
			{String: tag},
			{Bytes: []byte{byte(i), byte(i >> 8), 0xAB}},
			{Bytes: meta},
		}
		if i%11 == 0 {
			row[4] = collections.RowValue{IsNull: true}
			row[5] = collections.RowValue{IsNull: true}
			row[6] = collections.RowValue{IsNull: true}
		}
		rows[i] = row
	}
	return schema, rows
}

func TestW8_RowEncodePool_ParityAndLeaseLifecycle(t *testing.T) {
	// 1. Byte-for-byte parity across JSON, TemplateV1, BSON, empty, small,
	// >stack endsBuf (128 rows), and escaped-string growth paths.
	for _, tc := range []struct {
		name           string
		n              int
		escapedStrings bool
		format         collections.DocumentFormat
		wantLease      bool
	}{
		{name: "empty_json", n: 0, format: collections.DocumentFormatJSON, wantLease: false},
		{name: "empty_templatev1", n: 0, format: collections.DocumentFormatTemplateV1, wantLease: false},
		{name: "small_json", n: 12, format: collections.DocumentFormatJSON, wantLease: true},
		{name: "small_templatev1", n: 12, format: collections.DocumentFormatTemplateV1, wantLease: true},
		{name: "medium_128_json", n: 128, escapedStrings: true, format: collections.DocumentFormatJSON, wantLease: true},
		{name: "medium_128_templatev1", n: 128, escapedStrings: true, format: collections.DocumentFormatTemplateV1, wantLease: true},
		{name: "bson_fallback", n: 8, format: collections.DocumentFormatBSON, wantLease: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schema, rows := w8_1410_makeSchemaAndRows(tc.n, tc.escapedStrings)
			wantDocs, wantRaw, err := encodeRowSchemaValuesFast(schema, rows, tc.format)
			if err != nil {
				t.Fatalf("encodeRowSchemaValuesFast: %v", err)
			}
			gotDocs, gotRaw, lease, err := encodeRowSchemaValuesFastPooled(schema, rows, tc.format)
			if err != nil {
				t.Fatalf("encodeRowSchemaValuesFastPooled: %v", err)
			}
			if (lease != nil) != tc.wantLease {
				t.Fatalf("lease != nil is %v, want %v", lease != nil, tc.wantLease)
			}
			if len(gotDocs) != len(wantDocs) || len(gotRaw) != len(wantRaw) {
				t.Fatalf("len mismatch: docs=%d/%d raw=%d/%d", len(gotDocs), len(wantDocs), len(gotRaw), len(wantRaw))
			}
			for i := range wantDocs {
				if tc.format == collections.DocumentFormatBSON {
					var gotM, wantM map[string]any
					if err := bson.Unmarshal(gotDocs[i], &gotM); err != nil {
						t.Fatalf("bson.Unmarshal gotDocs[%d]: %v", i, err)
					}
					if err := bson.Unmarshal(wantDocs[i], &wantM); err != nil {
						t.Fatalf("bson.Unmarshal wantDocs[%d]: %v", i, err)
					}
					if !reflect.DeepEqual(gotM, wantM) {
						t.Fatalf("docs[%d] BSON mismatch:\n got=%#v\nwant=%#v", i, gotM, wantM)
					}
					continue
				}
				if !bytes.Equal(gotDocs[i], wantDocs[i]) {
					t.Fatalf("docs[%d] mismatch:\n got=%q\nwant=%q", i, gotDocs[i], wantDocs[i])
				}
				if cap(gotDocs[i]) != len(gotDocs[i]) {
					t.Fatalf("docs[%d] cap=%d != len=%d (must be 3-index clipped)", i, cap(gotDocs[i]), len(gotDocs[i]))
				}
			}
			for i := range wantRaw {
				if !bytes.Equal(gotRaw[i], wantRaw[i]) {
					t.Fatalf("rawJSONs[%d] mismatch:\n got=%q\nwant=%q", i, gotRaw[i], wantRaw[i])
				}
				if cap(gotRaw[i]) != len(gotRaw[i]) {
					t.Fatalf("rawJSONs[%d] cap=%d != len=%d (must be 3-index clipped)", i, cap(gotRaw[i]), len(gotRaw[i]))
				}
			}
			// Idempotent and nil-safe release.
			lease.release()
			lease.release()
		})
	}

	// 2. Oversized / chunked batch must fall back cleanly with lease == nil.
	t.Run("chunked_oversized_fallback", func(t *testing.T) {
		schema := &collections.RowSchema{
			Columns: []collections.RowColumnDef{
				{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
				{Name: "payload", Type: collections.RowColString},
			},
		}
		bigStr := strings.Repeat("x", rowSchemaOversizedRowThreshold+128)
		rows := [][]collections.RowValue{
			{{Int64: 1}, {String: bigStr}},
			{{Int64: 2}, {String: "small"}},
		}
		for _, format := range []collections.DocumentFormat{collections.DocumentFormatJSON, collections.DocumentFormatTemplateV1} {
			wantDocs, wantRaw, err := encodeRowSchemaValuesFast(schema, rows, format)
			if err != nil {
				t.Fatalf("unpooled: %v", err)
			}
			gotDocs, gotRaw, lease, err := encodeRowSchemaValuesFastPooled(schema, rows, format)
			if err != nil {
				t.Fatalf("pooled: %v", err)
			}
			if lease != nil {
				lease.release()
				t.Fatalf("format=%v: expected lease == nil on chunked oversized batch", format)
			}
			for i := range wantDocs {
				if !bytes.Equal(gotDocs[i], wantDocs[i]) {
					t.Fatalf("format=%v docs[%d] mismatch", format, i)
				}
			}
			for i := range wantRaw {
				if !bytes.Equal(gotRaw[i], wantRaw[i]) {
					t.Fatalf("format=%v raw[%d] mismatch", format, i)
				}
			}
		}
	})

	// 3. Error mid-batch releases the lease cleanly and returns nil lease.
	t.Run("error_releases_lease", func(t *testing.T) {
		schema, rows := w8_1410_makeSchemaAndRows(10, false)
		rows[5][2] = collections.RowValue{Float64: math.NaN()}
		for _, format := range []collections.DocumentFormat{collections.DocumentFormatJSON, collections.DocumentFormatTemplateV1} {
			_, _, lease, err := encodeRowSchemaValuesFastPooled(schema, rows, format)
			if err == nil {
				t.Fatalf("format=%v: expected NaN encode error", format)
			}
			if lease != nil {
				lease.release()
				t.Fatalf("format=%v: expected nil lease on error", format)
			}
		}
	})

	// 4. Lease release clears pointer slices and drops oversized backing buffers.
	t.Run("release_clears_and_caps", func(t *testing.T) {
		var nilLease *rowSchemaEncodeLease
		nilLease.release()

		l := &rowSchemaEncodeLease{
			inUse:       true,
			docs:        make([][]byte, 4, 8),
			rawJSONs:    make([][]byte, 4, 8),
			jsonSlab:    make([]byte, 16, rowSchemaMaxSlabChunkBytes+1),
			docSlab:     make([]byte, 16, 4096),
			jsonScratch: make([]byte, 16, rowSchemaMaxSlabChunkBytes+1),
			docScratch:  make([]byte, 16, 2048),
			prefixBytes: make([]byte, 16, rowSchemaEncodePoolMaxPrefixCap+1),
			ends:        make([]int, 4, rowSchemaEncodePoolMaxEndsCap+1),
		}
		sentinel := []byte("secret")
		for i := range l.docs[:cap(l.docs)] {
			l.docs[:cap(l.docs)][i] = sentinel
			l.rawJSONs[:cap(l.rawJSONs)][i] = sentinel
		}
		docsBacked := l.docs[:cap(l.docs)]
		rawBacked := l.rawJSONs[:cap(l.rawJSONs)]

		l.release()

		for i := range docsBacked {
			if docsBacked[i] != nil {
				t.Fatalf("docs[%d] was not cleared on release", i)
			}
			if rawBacked[i] != nil {
				t.Fatalf("rawJSONs[%d] was not cleared on release", i)
			}
		}
		if l.jsonSlab != nil {
			t.Fatalf("oversized jsonSlab should be dropped on release, got cap=%d", cap(l.jsonSlab))
		}
		if l.jsonScratch != nil {
			t.Fatalf("oversized jsonScratch should be dropped on release, got cap=%d", cap(l.jsonScratch))
		}
		if l.prefixBytes != nil {
			t.Fatalf("oversized prefixBytes should be dropped on release, got cap=%d", cap(l.prefixBytes))
		}
		if l.ends != nil {
			t.Fatalf("oversized ends should be dropped on release, got cap=%d", cap(l.ends))
		}
		if cap(l.docSlab) != 4096 || len(l.docSlab) != 0 {
			t.Fatalf("bounded docSlab should be retained with len=0 cap=4096, got len=%d cap=%d", len(l.docSlab), cap(l.docSlab))
		}
		if cap(l.docScratch) != 2048 || len(l.docScratch) != 0 {
			t.Fatalf("bounded docScratch should be retained with len=0 cap=2048, got len=%d cap=%d", len(l.docScratch), cap(l.docScratch))
		}
	})
}

func TestW8_RowEncodePool_NoAliasingAcrossInserts(t *testing.T) {
	ctx := context.Background()
	db, _, cleanup := w8_1410_openDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `
		CREATE TABLE w8_parent (
			pid BIGINT PRIMARY KEY
		)
	`); err != nil {
		t.Fatalf("CREATE TABLE w8_parent: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO w8_parent (pid) VALUES (1), (2)`); err != nil {
		t.Fatalf("seed w8_parent: %v", err)
	}
	if _, err := db.ExecContext(ctx, `
		CREATE TABLE w8_items (
			id BIGINT PRIMARY KEY,
			pid BIGINT NOT NULL REFERENCES w8_parent(pid),
			amount BIGINT NOT NULL CHECK (amount >= 0),
			label TEXT NOT NULL
		)
	`); err != nil {
		t.Fatalf("CREATE TABLE w8_items: %v", err)
	}

	// Sequential multi-row INSERTs inside the same transaction must never alias
	// pooled jsonSlab/docSlab bytes across staged writes or stagedTemplateJSON.
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	buildBatch := func(startID, count int, prefix string) string {
		var sb strings.Builder
		sb.WriteString(`INSERT INTO w8_items (id, pid, amount, label) VALUES `)
		for i := 0; i < count; i++ {
			if i > 0 {
				sb.WriteByte(',')
			}
			id := startID + i
			fmt.Fprintf(&sb, "(%d, %d, %d, '%s_%06d')", id, (id%2)+1, id*10, prefix, id)
		}
		return sb.String()
	}

	const batchSize = 80
	if _, err := tx.ExecContext(ctx, buildBatch(1, batchSize, "FIRST_BATCH_ALPHA")); err != nil {
		t.Fatalf("batch 1 insert: %v", err)
	}
	if _, err := tx.ExecContext(ctx, buildBatch(1+batchSize, batchSize, "SECOND_BATCH_OMEGA")); err != nil {
		t.Fatalf("batch 2 insert: %v", err)
	}
	if _, err := tx.ExecContext(ctx, buildBatch(1+2*batchSize, batchSize, "THIRD_BATCH_GAMMA")); err != nil {
		t.Fatalf("batch 3 insert: %v", err)
	}

	// Verify read-your-own-writes inside the transaction BEFORE commit (hits staged writes + stagedTemplateJSON).
	verifyAll := func(q interface {
		QueryContext(context.Context, string, ...any) (*stdsql.Rows, error)
	}, phase string) {
		rows, err := q.QueryContext(ctx, `SELECT id, pid, amount, label FROM w8_items ORDER BY id ASC`)
		if err != nil {
			t.Fatalf("%s query: %v", phase, err)
		}
		defer rows.Close()
		seen := 0
		for rows.Next() {
			var id, pid, amount int64
			var label string
			if err := rows.Scan(&id, &pid, &amount, &label); err != nil {
				t.Fatalf("%s scan: %v", phase, err)
			}
			seen++
			wantID := int64(seen)
			var wantPrefix string
			switch {
			case seen <= batchSize:
				wantPrefix = "FIRST_BATCH_ALPHA"
			case seen <= 2*batchSize:
				wantPrefix = "SECOND_BATCH_OMEGA"
			default:
				wantPrefix = "THIRD_BATCH_GAMMA"
			}
			wantLabel := fmt.Sprintf("%s_%06d", wantPrefix, wantID)
			if id != wantID || pid != (wantID%2)+1 || amount != wantID*10 || label != wantLabel {
				t.Fatalf("%s row %d corrupted (aliasing!): got (%d,%d,%d,%q) want (%d,%d,%d,%q)",
					phase, seen, id, pid, amount, label, wantID, (wantID%2)+1, wantID*10, wantLabel)
			}
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("%s rows.Err: %v", phase, err)
		}
		if seen != 3*batchSize {
			t.Fatalf("%s row count=%d want %d", phase, seen, 3*batchSize)
		}
	}

	verifyAll(tx, "in-tx RYOW")
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	verifyAll(db, "post-commit")

	// Concurrent goroutines hammering pooled encoder under -race.
	schema, rows := w8_1410_makeSchemaAndRows(64, true)
	wantDocs, wantRaw, err := encodeRowSchemaValuesFast(schema, rows, collections.DocumentFormatTemplateV1)
	if err != nil {
		t.Fatalf("baseline encode: %v", err)
	}
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for iter := 0; iter < 50; iter++ {
				docs, raw, lease, err := encodeRowSchemaValuesFastPooled(schema, rows, collections.DocumentFormatTemplateV1)
				if err != nil {
					errCh <- err
					return
				}
				if len(docs) != len(wantDocs) || len(raw) != len(wantRaw) {
					lease.release()
					errCh <- fmt.Errorf("len mismatch")
					return
				}
				for i := range wantDocs {
					if !bytes.Equal(docs[i], wantDocs[i]) || !bytes.Equal(raw[i], wantRaw[i]) {
						lease.release()
						errCh <- fmt.Errorf("row %d mismatch", i)
						return
					}
				}
				lease.release()
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent pooled encode failed: %v", err)
	}
}

func TestW8_SelectPKInForUpdate_ReadCommittedRefreshAndRestore(t *testing.T) {
	ctx := context.Background()
	db, mgr, cleanup := w8_1410_openDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `
		CREATE TABLE w8_accts (
			id BIGINT PRIMARY KEY,
			bal BIGINT NOT NULL,
			status TEXT NOT NULL
		)
	`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	var seed strings.Builder
	seed.WriteString(`INSERT INTO w8_accts (id, bal, status) VALUES `)
	for i := 1; i <= 50; i++ {
		if i > 1 {
			seed.WriteByte(',')
		}
		fmt.Fprintf(&seed, "(%d, %d, 'open')", i, i*100)
	}
	if _, err := db.ExecContext(ctx, seed.String()); err != nil {
		t.Fatalf("seed: %v", err)
	}

	// 1. Uncontended batch > stackEntries (40 rows) + ORDER BY DESC + FOR SHARE / FOR UPDATE.
	t.Run("uncontended_large_batch_40", func(t *testing.T) {
		var inList strings.Builder
		for i := 40; i >= 1; i-- {
			if i < 40 {
				inList.WriteByte(',')
			}
			fmt.Fprintf(&inList, "%d", i)
		}
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		defer func() { _ = tx.Rollback() }()

		q := fmt.Sprintf(`SELECT id, bal FROM w8_accts WHERE id IN (%s) ORDER BY id DESC FOR UPDATE`, inList.String())
		rows, err := tx.QueryContext(ctx, q)
		if err != nil {
			t.Fatalf("QueryContext: %v", err)
		}
		var gotIDs []int64
		for rows.Next() {
			var id, bal int64
			if err := rows.Scan(&id, &bal); err != nil {
				t.Fatalf("Scan: %v", err)
			}
			if bal != id*100 {
				t.Fatalf("id=%d bal=%d want %d", id, bal, id*100)
			}
			gotIDs = append(gotIDs, id)
		}
		_ = rows.Close()
		if len(gotIDs) != 40 || gotIDs[0] != 40 || gotIDs[39] != 1 {
			t.Fatalf("unexpected rows len=%d first=%d last=%d", len(gotIDs), gotIDs[0], gotIDs[len(gotIDs)-1])
		}
		// Verify another tx sees row 1 and row 40 locked under NOWAIT.
		txCheck, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("txCheck BeginTx: %v", err)
		}
		_, nwErr := txCheck.QueryContext(ctx, `SELECT id FROM w8_accts WHERE id IN (1, 40) FOR UPDATE NOWAIT`)
		_ = txCheck.Rollback()
		if nwErr == nil || (!errors.Is(nwErr, collections.ErrLockNotAvailable) && !hasSQLState(nwErr, "55P03")) {
			t.Fatalf("expected NOWAIT lock failure, got %v", nwErr)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit: %v", err)
		}
	})

	// 2. NOWAIT failure mid-batch rolls back earlier locks acquired in the same batch.
	t.Run("nowait_rolls_back_partial_locks", func(t *testing.T) {
		txHolder, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("txHolder: %v", err)
		}
		defer func() { _ = txHolder.Rollback() }()
		var id int64
		if err := txHolder.QueryRowContext(ctx, `SELECT id FROM w8_accts WHERE id = 2 FOR UPDATE`).Scan(&id); err != nil {
			t.Fatalf("lock id=2: %v", err)
		}

		txFail, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("txFail: %v", err)
		}
		defer func() { _ = txFail.Rollback() }()
		_, err = txFail.QueryContext(ctx, `SELECT id FROM w8_accts WHERE id IN (1, 2, 3) FOR UPDATE NOWAIT`)
		if err == nil || (!errors.Is(err, collections.ErrLockNotAvailable) && !hasSQLState(err, "55P03")) {
			t.Fatalf("expected NOWAIT error, got %v", err)
		}

		// Row 1 MUST NOT remain locked by txFail!
		txProbe, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("txProbe: %v", err)
		}
		defer func() { _ = txProbe.Rollback() }()
		if err := txProbe.QueryRowContext(ctx, `SELECT id FROM w8_accts WHERE id = 1 FOR UPDATE NOWAIT`).Scan(&id); err != nil {
			t.Fatalf("row 1 should have been rolled back by NOWAIT failure, got %v", err)
		}
	})

	// 3. SKIP LOCKED skips locked row and locks only surviving rows.
	t.Run("skip_locked", func(t *testing.T) {
		txHolder, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("txHolder: %v", err)
		}
		defer func() { _ = txHolder.Rollback() }()
		var id int64
		if err := txHolder.QueryRowContext(ctx, `SELECT id FROM w8_accts WHERE id = 5 FOR UPDATE`).Scan(&id); err != nil {
			t.Fatalf("lock id=5: %v", err)
		}

		txSkip, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("txSkip: %v", err)
		}
		defer func() { _ = txSkip.Rollback() }()
		rows, err := txSkip.QueryContext(ctx, `SELECT id FROM w8_accts WHERE id IN (4, 5, 6) ORDER BY id ASC FOR UPDATE SKIP LOCKED`)
		if err != nil {
			t.Fatalf("SKIP LOCKED query: %v", err)
		}
		var got []int64
		for rows.Next() {
			var v int64
			if err := rows.Scan(&v); err != nil {
				t.Fatalf("scan: %v", err)
			}
			got = append(got, v)
		}
		_ = rows.Close()
		if len(got) != 2 || got[0] != 4 || got[1] != 6 {
			t.Fatalf("SKIP LOCKED got %v, want [4 6]", got)
		}
	})

	// 4. RC concurrent refresh: row 11 updated (still matches), row 12 updated
	// (no longer matches -> must be filtered out AND its lock restored!),
	// row 13 deleted during wait (must be skipped).
	t.Run("rc_refresh_still_matches_filtered_out_and_deleted", func(t *testing.T) {
		txWriter, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("txWriter BeginTx: %v", err)
		}
		// Hold exclusive locks on rows 11, 12, 13 while updating/deleting them.
		if _, err := txWriter.ExecContext(ctx, `UPDATE w8_accts SET bal = 9999 WHERE id = 11`); err != nil {
			_ = txWriter.Rollback()
			t.Fatalf("update 11: %v", err)
		}
		if _, err := txWriter.ExecContext(ctx, `UPDATE w8_accts SET status = 'closed' WHERE id = 12`); err != nil {
			_ = txWriter.Rollback()
			t.Fatalf("update 12: %v", err)
		}
		if _, err := txWriter.ExecContext(ctx, `DELETE FROM w8_accts WHERE id = 13`); err != nil {
			_ = txWriter.Rollback()
			t.Fatalf("delete 13: %v", err)
		}

		txReader, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			_ = txWriter.Rollback()
			t.Fatalf("txReader BeginTx: %v", err)
		}
		defer func() { _ = txReader.Rollback() }()

		type rowRes struct {
			id  int64
			bal int64
		}
		resCh := make(chan []rowRes, 1)
		errCh := make(chan error, 1)
		go func() {
			rows, qErr := txReader.QueryContext(ctx, `
				SELECT id, bal FROM w8_accts
				WHERE id IN (10, 11, 12, 13, 14) AND status = 'open'
				ORDER BY id ASC
				FOR UPDATE
			`)
			if qErr != nil {
				errCh <- qErr
				return
			}
			defer rows.Close()
			var out []rowRes
			for rows.Next() {
				var r rowRes
				if sErr := rows.Scan(&r.id, &r.bal); sErr != nil {
					errCh <- sErr
					return
				}
				out = append(out, r)
			}
			if rErr := rows.Err(); rErr != nil {
				errCh <- rErr
				return
			}
			resCh <- out
		}()

		// Give txReader a moment to read initial snapshot and block on row 11's lock.
		time.Sleep(40 * time.Millisecond)
		if err := txWriter.Commit(); err != nil {
			t.Fatalf("txWriter Commit: %v", err)
		}

		var got []rowRes
		select {
		case qErr := <-errCh:
			t.Fatalf("txReader query failed: %v", qErr)
		case got = <-resCh:
		case <-time.After(5 * time.Second):
			t.Fatalf("txReader timed out waiting for txWriter commit")
		}

		want := []rowRes{
			{id: 10, bal: 1000},
			{id: 11, bal: 9999}, // refreshed value!
			{id: 14, bal: 1400},
		}
		if len(got) != len(want) {
			t.Fatalf("RC refreshed rows = %+v, want %+v", got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("RC refreshed row[%d] = %+v, want %+v", i, got[i], want[i])
			}
		}

		// Crucial invariant: row 12 was filtered out after RC refresh, so
		// RestoreRowLockBatch MUST have released row 12's lock while txReader is still open!
		txProbe, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("txProbe BeginTx: %v", err)
		}
		defer func() { _ = txProbe.Rollback() }()
		var probeID int64
		if err := txProbe.QueryRowContext(ctx, `SELECT id FROM w8_accts WHERE id = 12 FOR UPDATE NOWAIT`).Scan(&probeID); err != nil {
			t.Fatalf("filtered-out row 12 remained locked after RC refresh! err=%v", err)
		}
		// While surviving rows 10, 11, 14 MUST still be locked by txReader!
		for _, lockedID := range []int64{10, 11, 14} {
			txP2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
			if err != nil {
				t.Fatalf("txP2 BeginTx: %v", err)
			}
			_, nwErr := txP2.QueryContext(ctx, fmt.Sprintf(`SELECT id FROM w8_accts WHERE id = %d FOR UPDATE NOWAIT`, lockedID))
			_ = txP2.Rollback()
			if nwErr == nil || (!errors.Is(nwErr, collections.ErrLockNotAvailable) && !hasSQLState(nwErr, "55P03")) {
				t.Fatalf("surviving row %d should still be locked by txReader, got err=%v", lockedID, nwErr)
			}
		}
	})

	// 5. Post-lock MaxMemoryBytes error during RC refresh must restore all
	// acquired locks in the batch cleanly (zero leaked locks).
	t.Run("rc_refresh_max_memory_restores_all_locks", func(t *testing.T) {
		col, err := mgr.OpenCollection("w8_accts")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}

		tx1, err := mgr.BeginTransaction(collections.TransactionOptions{
			Isolation: collections.IsolationReadCommitted,
		})
		if err != nil {
			t.Fatalf("BeginTransaction tx1: %v", err)
		}
		defer func() { _ = tx1.Abort() }()

		// Establish tx1 snapshot on row 20, then commit an update to row 21 in tx2.
		if _, err := tx1.Get("w8_accts", mustEncodeInt64PKForTest(t, col, 20)); err != nil {
			t.Fatalf("tx1 prime snapshot: %v", err)
		}
		if _, err := db.ExecContext(ctx, `UPDATE w8_accts SET bal = 2121 WHERE id = 21`); err != nil {
			t.Fatalf("concurrent update 21: %v", err)
		}

		stmt, err := Parse(`SELECT id, bal, status FROM w8_accts WHERE id IN (20, 21, 22) FOR UPDATE`)
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		sel := stmt.(*SelectStmt)
		// Initial scan of 3 rows takes ~3 * (~160B) = ~480B; refreshed re-eval
		// adds another ~480B, so MaxMemoryBytes=700 passes initial scan and
		// trips ErrMemoryLimitExceeded during the post-lock refresh loop!
		_, _, err = executeSelectInTx(ctx, col, mgr, tx1, nil, sel, nil, query.QueryOptions{
			MaxMemoryBytes: 700,
		})
		if !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded, got %v", err)
		}
		// Verify zero locks remain held by tx1 on rows 20, 21, 22.
		for _, id := range []int64{20, 21, 22} {
			if _, held := tx1.RowLockInfo("w8_accts", mustEncodeInt64PKForTest(t, col, id)); held {
				t.Fatalf("row %d lock leaked after ErrMemoryLimitExceeded during RC refresh", id)
			}
		}
	})

	// 6. Concurrent reversed IN orders never deadlock under -race.
	t.Run("concurrent_canonical_order_no_deadlock", func(t *testing.T) {
		var wg sync.WaitGroup
		errCh := make(chan error, 4)
		queries := []string{
			`SELECT id, bal FROM w8_accts WHERE id IN (30, 31, 32, 33) FOR UPDATE`,
			`SELECT id, bal FROM w8_accts WHERE id IN (33, 32, 31, 30) FOR UPDATE`,
		}
		for g := 0; g < 4; g++ {
			q := queries[g%2]
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 15; i++ {
					tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
					if err != nil {
						errCh <- err
						return
					}
					rows, err := tx.QueryContext(ctx, q)
					if err != nil {
						_ = tx.Rollback()
						errCh <- err
						return
					}
					cnt := 0
					for rows.Next() {
						var id, bal int64
						if err := rows.Scan(&id, &bal); err != nil {
							_ = rows.Close()
							_ = tx.Rollback()
							errCh <- err
							return
						}
						cnt++
					}
					_ = rows.Close()
					if cnt != 4 {
						_ = tx.Rollback()
						errCh <- fmt.Errorf("got %d rows want 4", cnt)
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
			t.Fatalf("concurrent IN FOR UPDATE failed: %v", err)
		}
	})
}

func mustEncodeInt64PKForTest(t *testing.T, col *collections.Collection, id int64) []byte {
	t.Helper()
	pkCol, ok := rowSchemaPrimaryKeyColumn(col.Meta().Options.RowSchema)
	if !ok {
		t.Fatalf("no pk column")
	}
	b, ok := encodePKQueryValueForSeek(pkCol, query.Int64Value(id))
	if !ok {
		t.Fatalf("encodePKQueryValueForSeek(%d) failed", id)
	}
	return b
}

func TestW8_ExecuteSelectInTxCore_ParityAndAggregates(t *testing.T) {
	ctx := context.Background()
	db, _, cleanup := w8_1410_openDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `
		CREATE TABLE w8_wide (
			id BIGINT PRIMARY KEY,
			grp TEXT NOT NULL,
			c1 BIGINT, c2 BIGINT, c3 BIGINT, c4 BIGINT, c5 BIGINT,
			c6 BIGINT, c7 BIGINT, c8 BIGINT, c9 BIGINT, c10 BIGINT
		)
	`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	for i := 1; i <= 12; i++ {
		grp := "a"
		if i > 6 {
			grp = "b"
		}
		if _, err := db.ExecContext(ctx,
			`INSERT INTO w8_wide (id, grp, c1, c2, c3, c4, c5, c6, c7, c8, c9, c10) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`,
			i, grp, i, i*2, i*3, i*4, i*5, i*6, i*7, i*8, i*9, i*10,
		); err != nil {
			t.Fatalf("seed %d: %v", i, err)
		}
	}

	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	// 1. 0-param single-row point lookup (inlinePaths <= 8, qParams == nil).
	var v1, v2 int64
	if err := tx.QueryRowContext(ctx, `SELECT c1, c2 FROM w8_wide WHERE id = 3`).Scan(&v1, &v2); err != nil {
		t.Fatalf("0-param point lookup: %v", err)
	}
	if v1 != 3 || v2 != 6 {
		t.Fatalf("0-param got (%d,%d) want (3,6)", v1, v2)
	}

	// 2. Duplicate path references within <= 8 inline paths.
	var a, b, c int64
	if err := tx.QueryRowContext(ctx, `SELECT c1, c1 + 10, c2 FROM w8_wide WHERE id = $1`, 4).Scan(&a, &b, &c); err != nil {
		t.Fatalf("dup path lookup: %v", err)
	}
	if a != 4 || b != 14 || c != 8 {
		t.Fatalf("dup path got (%d,%d,%d) want (4,14,8)", a, b, c)
	}

	// 3. > 8 paths (11 paths -> spills inlinePaths to pathToSlot map) + > 8 params (10 params).
	rows, err := tx.QueryContext(ctx, `
		SELECT grp, c1, c2, c3, c4, c5, c6, c7, c8, c9, c10
		FROM w8_wide
		WHERE id IN ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		ORDER BY c1, c2, c3, c4, c5, c6, c7, c8, c9, c10
	`, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1)
	if err != nil {
		t.Fatalf("wide query: %v", err)
	}
	cnt := 0
	for rows.Next() {
		var grp string
		var vals [10]int64
		if err := rows.Scan(&grp, &vals[0], &vals[1], &vals[2], &vals[3], &vals[4], &vals[5], &vals[6], &vals[7], &vals[8], &vals[9]); err != nil {
			t.Fatalf("wide scan: %v", err)
		}
		cnt++
		for k := 0; k < 10; k++ {
			if vals[k] != int64(cnt*(k+1)) {
				t.Fatalf("row %d col c%d = %d want %d", cnt, k+1, vals[k], cnt*(k+1))
			}
		}
	}
	_ = rows.Close()
	if cnt != 10 {
		t.Fatalf("wide count=%d want 10", cnt)
	}

	// 4. Nil aggIndex safety: COUNT(*), SUM, MIN, MAX, duplicate aggregate, GROUP BY, HAVING inside tx!
	var totalCnt, totalSum, totalSumPlus1, minV, maxV int64
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*), SUM(c1), SUM(c1) + 1, MIN(c1), MAX(c1) FROM w8_wide`).
		Scan(&totalCnt, &totalSum, &totalSumPlus1, &minV, &maxV); err != nil {
		t.Fatalf("un-grouped aggregates in tx: %v", err)
	}
	if totalCnt != 12 || totalSum != 78 || totalSumPlus1 != 79 || minV != 1 || maxV != 12 {
		t.Fatalf("aggregates got (%d,%d,%d,%d,%d) want (12,78,79,1,12)", totalCnt, totalSum, totalSumPlus1, minV, maxV)
	}

	gRows, err := tx.QueryContext(ctx, `
		SELECT grp, COUNT(*), SUM(c1)
		FROM w8_wide
		GROUP BY grp
		HAVING SUM(c1) > 30
		ORDER BY grp ASC
	`)
	if err != nil {
		t.Fatalf("GROUP BY HAVING in tx: %v", err)
	}
	var gName string
	var gCnt, gSum int64
	foundGroups := 0
	for gRows.Next() {
		if err := gRows.Scan(&gName, &gCnt, &gSum); err != nil {
			t.Fatalf("GROUP BY scan: %v", err)
		}
		foundGroups++
	}
	_ = gRows.Close()
	// grp 'a': sum(1..6)=21 (filtered out by HAVING > 30); grp 'b': sum(7..12)=57.
	if foundGroups != 1 || gName != "b" || gCnt != 6 || gSum != 57 {
		t.Fatalf("GROUP BY HAVING got count=%d (%q,%d,%d), want 1 (\"b\",6,57)", foundGroups, gName, gCnt, gSum)
	}

	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
}

func BenchmarkW8_RowEncodePool(b *testing.B) {
	schema, rows := w8_1410_makeSchemaAndRows(256, false)

	b.Run("Direct_TemplateV1_256_Unpooled", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			docs, raw, err := encodeRowSchemaValuesForTx(schema, rows, collections.DocumentFormatTemplateV1)
			if err != nil || len(docs) != len(rows) || len(raw) != len(rows) {
				b.Fatalf("encode failed: %v", err)
			}
		}
	})

	b.Run("Direct_TemplateV1_256_Pooled", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			docs, raw, lease, err := encodeRowSchemaValuesFastPooled(schema, rows, collections.DocumentFormatTemplateV1)
			if err != nil || len(docs) != len(rows) || len(raw) != len(rows) {
				b.Fatalf("encode failed: %v", err)
			}
			lease.release()
		}
	})

	b.Run("Direct_JSON_256_Unpooled", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			docs, _, err := encodeRowSchemaValuesForTx(schema, rows, collections.DocumentFormatJSON)
			if err != nil || len(docs) != len(rows) {
				b.Fatalf("encode failed: %v", err)
			}
		}
	})

	b.Run("Direct_JSON_256_Pooled", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			docs, _, lease, err := encodeRowSchemaValuesFastPooled(schema, rows, collections.DocumentFormatJSON)
			if err != nil || len(docs) != len(rows) {
				b.Fatalf("encode failed: %v", err)
			}
			lease.release()
		}
	})

	scalarSchema := &collections.RowSchema{
		OrderedPrimaryKeyIDs: true,
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			{Name: "uval", Type: collections.RowColUint64},
			{Name: "score", Type: collections.RowColFloat64},
			{Name: "active", Type: collections.RowColBool},
			{Name: "tag", Type: collections.RowColString},
		},
	}
	scalarRows := make([][]collections.RowValue, 256)
	for i := range scalarRows {
		scalarRows[i] = []collections.RowValue{
			{Int64: int64(i + 1)},
			{Uint64: uint64(i * 10)},
			{Float64: float64(i) + 0.5},
			{Bool: i%2 == 0},
			{String: fmt.Sprintf("acct_%05d", i)},
		}
	}
	b.Run("Direct_TemplateV1_Scalar_256_Unpooled", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			docs, raw, err := encodeRowSchemaValuesForTx(scalarSchema, scalarRows, collections.DocumentFormatTemplateV1)
			if err != nil || len(docs) != len(scalarRows) || len(raw) != len(scalarRows) {
				b.Fatalf("encode failed: %v", err)
			}
		}
	})
	b.Run("Direct_TemplateV1_Scalar_256_Pooled", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			docs, raw, lease, err := encodeRowSchemaValuesFastPooled(scalarSchema, scalarRows, collections.DocumentFormatTemplateV1)
			if err != nil || len(docs) != len(scalarRows) || len(raw) != len(scalarRows) {
				b.Fatalf("encode failed: %v", err)
			}
			lease.release()
		}
	})

	b.Run("InsertTx_TemplateV1_256", func(b *testing.B) {
		ctx := context.Background()
		db, _, cleanup := w8_1410_openDB(b)
		defer cleanup()
		if _, err := db.ExecContext(ctx, `
			CREATE TABLE w8_bench_ins (
				id BIGINT PRIMARY KEY,
				uval UBIGINT,
				score DOUBLE PRECISION,
				active BOOLEAN,
				tag TEXT
			)
		`); err != nil {
			b.Fatalf("CREATE TABLE: %v", err)
		}
		var sb strings.Builder
		sb.WriteString(`INSERT INTO w8_bench_ins (id, uval, score, active, tag) VALUES `)
		for i := 0; i < 256; i++ {
			if i > 0 {
				sb.WriteByte(',')
			}
			fmt.Fprintf(&sb, "(%d, %d, %d.5, %t, 'acct_%05d')", i+1, i*10, i, i%2 == 0, i)
		}
		insSQL := sb.String()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
			if err != nil {
				b.Fatalf("BeginTx: %v", err)
			}
			if _, err := tx.ExecContext(ctx, insSQL); err != nil {
				_ = tx.Rollback()
				b.Fatalf("ExecContext: %v", err)
			}
			_ = tx.Rollback()
		}
	})
}

func BenchmarkW8_SelectPKInForUpdate(b *testing.B) {
	ctx := context.Background()
	db, _, cleanup := w8_1410_openDB(b)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `
		CREATE TABLE w8_bench_fu (
			id BIGINT PRIMARY KEY,
			bal BIGINT NOT NULL,
			tag TEXT NOT NULL
		)
	`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	var seed strings.Builder
	seed.WriteString(`INSERT INTO w8_bench_fu (id, bal, tag) VALUES `)
	for i := 1; i <= 128; i++ {
		if i > 1 {
			seed.WriteByte(',')
		}
		fmt.Fprintf(&seed, "(%d, %d, 'tag_%04d')", i, i*100, i)
	}
	if _, err := db.ExecContext(ctx, seed.String()); err != nil {
		b.Fatalf("seed: %v", err)
	}

	for _, batchSize := range []int{16, 64} {
		var inList strings.Builder
		for i := 1; i <= batchSize; i++ {
			if i > 1 {
				inList.WriteByte(',')
			}
			fmt.Fprintf(&inList, "%d", i)
		}
		q := fmt.Sprintf(`SELECT id, bal FROM w8_bench_fu WHERE id IN (%s) FOR UPDATE`, inList.String())

		b.Run(fmt.Sprintf("RC_Batch%d", batchSize), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
				if err != nil {
					b.Fatalf("BeginTx: %v", err)
				}
				rows, err := tx.QueryContext(ctx, q)
				if err != nil {
					_ = tx.Rollback()
					b.Fatalf("QueryContext: %v", err)
				}
				n := 0
				for rows.Next() {
					var id, bal int64
					if err := rows.Scan(&id, &bal); err != nil {
						_ = rows.Close()
						_ = tx.Rollback()
						b.Fatalf("Scan: %v", err)
					}
					n++
				}
				_ = rows.Close()
				if n != batchSize {
					_ = tx.Rollback()
					b.Fatalf("got %d rows want %d", n, batchSize)
				}
				_ = tx.Rollback()
			}
		})
	}
}

func BenchmarkW8_ExecuteSelectInTxCore(b *testing.B) {
	ctx := context.Background()
	db, mgr, cleanup := w8_1410_openDB(b)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `
		CREATE TABLE w8_bench_sel (
			id BIGINT PRIMARY KEY,
			bal BIGINT NOT NULL,
			tag TEXT NOT NULL,
			active BOOLEAN NOT NULL
		)
	`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO w8_bench_sel (id, bal, tag, active) VALUES (1, 500, 'alpha', true), (2, 900, 'beta', false)`); err != nil {
		b.Fatalf("seed: %v", err)
	}

	col, err := mgr.OpenCollection("w8_bench_sel")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}

	stmt1Param, err := Parse(`SELECT bal, tag FROM w8_bench_sel WHERE id = $1`)
	if err != nil {
		b.Fatalf("Parse 1param: %v", err)
	}
	sel1Param := stmt1Param.(*SelectStmt)
	params1 := []ParamValue{{Val: query.Int64Value(1)}}

	stmt0Param, err := Parse(`SELECT id, bal, tag, active FROM w8_bench_sel WHERE id = 1`)
	if err != nil {
		b.Fatalf("Parse 0param: %v", err)
	}
	sel0Param := stmt0Param.(*SelectStmt)

	tx, err := mgr.BeginTransaction(collections.TransactionOptions{
		Isolation: collections.IsolationReadCommitted,
	})
	if err != nil {
		b.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	b.Run("PointPK_1Param_2Cols", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, res, rel, err := executeSelectInTxWithPool(ctx, col, mgr, tx, nil, sel1Param, params1, query.QueryOptions{}, true)
			if err != nil || len(res.Rows) != 1 {
				b.Fatalf("executeSelectInTxWithPool: err=%v rows=%d", err, len(res.Rows))
			}
			if rel != nil {
				rel()
			}
		}
	})

	b.Run("PointPK_0Params_4Cols", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, res, rel, err := executeSelectInTxWithPool(ctx, col, mgr, tx, nil, sel0Param, nil, query.QueryOptions{}, true)
			if err != nil || len(res.Rows) != 1 {
				b.Fatalf("executeSelectInTxWithPool: err=%v rows=%d", err, len(res.Rows))
			}
			if rel != nil {
				rel()
			}
		}
	})
}
