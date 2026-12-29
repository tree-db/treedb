package sql

import (
	"context"
	stdsql "database/sql"
	"fmt"
	"io/fs"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/internal/rootpublication"
)

func openColumnSQLDBAtDirWithProfile(t *testing.T, dir string, profile treedb.Profile, opts ...Option) (*stdsql.DB, *collections.CollectionManager, func() error) {
	t.Helper()
	dbOpts := treedb.OptionsForSemantic(profile, dir)
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(dbOpts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog(%s): %v", profile, err)
	}
	mgr := collections.NewCollectionManager(backend)
	conn := NewConnector(mgr, opts...)
	sqlDB := stdsql.OpenDB(conn)
	closeAll := func() error {
		var firstErr error
		if err := sqlDB.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		if err := conn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		if err := mgr.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		if err := cleanup(); err != nil && firstErr == nil {
			firstErr = err
		}
		return firstErr
	}
	return sqlDB, mgr, closeAll
}

func listCollectionTCASegments(t *testing.T, rootDir, namespace string) []string {
	t.Helper()
	var segs []string
	err := filepath.WalkDir(rootDir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		if !strings.HasSuffix(d.Name(), ".tca") {
			return nil
		}
		if namespace == "" || strings.Contains(filepath.ToSlash(path), "/"+namespace+"/") {
			segs = append(segs, path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WalkDir(%s): %v", rootDir, err)
	}
	sort.Strings(segs)
	return segs
}

func TestCopyFromFile_CompactReclaimsSupersededColumnAssets(t *testing.T) {
	dataDir := t.TempDir()

	// Build a multi-row-group Parquet file with unsorted sort keys so COPY with
	// BATCH_SIZE 50 creates multiple L0 parts in segment-000001.tca and
	// COMPACT true triggers GlobalSortMerge into fresh L1 segment(s).
	const numGroups = 5
	const rowsPerGroup = 50
	const totalRows = numGroups * rowsPerGroup
	groups := make([][]copyCompactParquetRow, numGroups)
	var wantSum int64
	wantRows := make([]string, 0, totalRows)
	for g := 0; g < numGroups; g++ {
		rows := make([]copyCompactParquetRow, rowsPerGroup)
		for i := 0; i < rowsPerGroup; i++ {
			idx := g*rowsPerGroup + i
			grp := int64((idx*7 + 3) % 10)
			id := int64(totalRows - idx)
			val := int64(idx + 1)
			tag := fmt.Sprintf("tag_%d_%04d", grp, idx)
			wantSum += val
			rows[i] = copyCompactParquetRow{
				Grp: grp,
				ID:  id,
				Val: val,
				Tag: tag,
			}
			wantRows = append(wantRows, fmt.Sprintf("%04d:%04d:%d:%s", grp, id, val, tag))
		}
		groups[g] = rows
	}
	sort.Strings(wantRows)

	pqPath := filepath.Join(dataDir, "hits_multi.parquet")
	writeCopyCompactParquet(t, pqPath, groups)

	cases := []struct {
		name      string
		createSQL string
	}{
		{
			name: "OmitPrimaryKeyIndex",
			createSQL: `CREATE TABLE hits_copy_reclaim (
				grp BIGINT NOT NULL,
				id BIGINT NOT NULL,
				val BIGINT NOT NULL,
				tag TEXT NOT NULL
			) ENGINE = column WITH (omit_primary_key_index = true) ORDER BY (grp, id)`,
		},
		{
			name: "DefaultPrimaryKeyIndex",
			createSQL: `CREATE TABLE hits_copy_reclaim (
				grp BIGINT NOT NULL,
				id BIGINT NOT NULL,
				val BIGINT NOT NULL,
				tag TEXT NOT NULL
			) ENGINE = column ORDER BY (grp, id)`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dbDir := t.TempDir()
			db, mgr, closeAll := openColumnSQLDBAtDirWithProfile(
				t,
				dbDir,
				treedb.ProfileCommandWALDurable,
				WithAllowCopyFromFile(true),
				WithCopyFromRoots([]string{dataDir}),
			)
			closed := false
			defer func() {
				if !closed {
					_ = closeAll()
				}
			}()

			ctx := context.Background()
			if _, err := db.Exec(tc.createSQL); err != nil {
				t.Fatalf("CREATE TABLE: %v", err)
			}

			res, err := db.Exec(fmt.Sprintf(
				`COPY hits_copy_reclaim FROM '%s' (FORMAT parquet, WORKERS 1, BATCH_SIZE 50, COMPACT true)`,
				pqPath,
			))
			if err != nil {
				t.Fatalf("COPY COMPACT true: %v", err)
			}
			if n, _ := res.RowsAffected(); n != totalRows {
				t.Fatalf("RowsAffected=%d want %d", n, totalRows)
			}

			col, err := mgr.OpenCollection("hits_copy_reclaim")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			parts, err := col.InspectTypedColumnPartMetadata(ctx)
			if err != nil {
				t.Fatalf("InspectTypedColumnPartMetadata: %v", err)
			}
			if len(parts) != 1 || parts[0].Rows != totalRows {
				t.Fatalf("expected 1 compacted L1 part with %d rows, got %+v", totalRows, parts)
			}

			ns := col.Meta().Options.ColumnStore.AssetManager.Namespace
			segs := listCollectionTCASegments(t, dbDir, ns)
			if rootpublication.StableRelativeNamespaceSupported() {
				// L0 ingest wrote segment-000001.tca; GlobalSortMerge compacted into a fresh
				// isolated L1 segment (segment-000002.tca). Post-compact reclamation must
				// have physically deleted segment-000001.tca so only the compacted L1
				// segment remains on disk.
				if len(segs) != 1 {
					t.Fatalf("expected exactly 1 .tca segment on disk after COPY COMPACT true, got %d: %v", len(segs), segs)
				}
				for _, seg := range segs {
					if filepath.Base(seg) == "segment-000001.tca" {
						t.Fatalf("superseded L0 segment %s still exists on disk after COPY COMPACT true (segs=%v)", seg, segs)
					}
				}
				dryStats, dryErr := col.ColumnAssetGC(ctx, collections.ColumnAssetGCOptions{
					DryRun:         true,
					SegmentDetails: true,
				})
				if dryErr != nil {
					t.Fatalf("ColumnAssetGC(DryRun): %v", dryErr)
				}
				if !dryStats.Plan.Complete || dryStats.SegmentsEligible != 0 || dryStats.Plan.Segments.Unknown != 0 {
					t.Fatalf("expected clean post-COPY GC plan with 0 eligible/unknown segments, got eligible=%d plan=%+v", dryStats.SegmentsEligible, dryStats.Plan.Segments)
				}
			}

			if err := closeAll(); err != nil {
				t.Fatalf("close before reopen: %v", err)
			}
			closed = true

			// Reopen and verify 100% row count, aggregate, and exact row-by-row parity.
			reopenedDB, _, closeReopened := openColumnSQLDBAtDirWithProfile(
				t,
				dbDir,
				treedb.ProfileCommandWALDurable,
				WithAllowCopyFromFile(true),
				WithCopyFromRoots([]string{dataDir}),
			)
			defer func() { _ = closeReopened() }()

			var gotCnt, gotSum int64
			if err := reopenedDB.QueryRow(`SELECT COUNT(*), SUM(val) FROM hits_copy_reclaim`).Scan(&gotCnt, &gotSum); err != nil {
				t.Fatalf("reopen SELECT COUNT/SUM: %v", err)
			}
			if gotCnt != totalRows || gotSum != wantSum {
				t.Fatalf("reopen count=%d sum=%d want count=%d sum=%d", gotCnt, gotSum, totalRows, wantSum)
			}

			rows, err := reopenedDB.Query(`SELECT grp, id, val, tag FROM hits_copy_reclaim ORDER BY grp, id`)
			if err != nil {
				t.Fatalf("reopen SELECT rows: %v", err)
			}
			defer func() { _ = rows.Close() }()
			gotRows := make([]string, 0, totalRows)
			for rows.Next() {
				var grp, id, val int64
				var tag string
				if err := rows.Scan(&grp, &id, &val, &tag); err != nil {
					t.Fatalf("scan row: %v", err)
				}
				gotRows = append(gotRows, fmt.Sprintf("%04d:%04d:%d:%s", grp, id, val, tag))
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("rows.Err: %v", err)
			}
			if len(gotRows) != len(wantRows) {
				t.Fatalf("reopen row count=%d want %d", len(gotRows), len(wantRows))
			}
			for i := range wantRows {
				if gotRows[i] != wantRows[i] {
					t.Fatalf("reopen row[%d]=%q want %q", i, gotRows[i], wantRows[i])
				}
			}
		})
	}
}

func TestCompactTable_ReclaimsSupersededColumnAssetsAfterMultiBatchInserts(t *testing.T) {
	cases := []struct {
		name      string
		createSQL string
	}{
		{
			name: "OmitPrimaryKeyIndex",
			createSQL: `CREATE TABLE events_compact_reclaim (
				grp BIGINT NOT NULL,
				id BIGINT NOT NULL,
				val BIGINT NOT NULL,
				tag TEXT NOT NULL
			) ENGINE = column WITH (omit_primary_key_index = true) ORDER BY (grp, id)`,
		},
		{
			name: "DefaultPrimaryKeyIndex",
			createSQL: `CREATE TABLE events_compact_reclaim (
				grp BIGINT NOT NULL,
				id BIGINT NOT NULL,
				val BIGINT NOT NULL,
				tag TEXT NOT NULL
			) ENGINE = column ORDER BY (grp, id)`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dbDir := t.TempDir()
			db, mgr, closeAll := openColumnSQLDBAtDirWithProfile(t, dbDir, treedb.ProfileCommandWALDurable)
			closed := false
			defer func() {
				if !closed {
					_ = closeAll()
				}
			}()

			ctx := context.Background()
			if _, err := db.Exec(tc.createSQL); err != nil {
				t.Fatalf("CREATE TABLE: %v", err)
			}

			// Insert 4 separate SQL batches so multiple L0 parts accumulate in L0 .tca segment(s).
			const batchCount = 4
			const rowsPerBatch = 30
			const totalRows = batchCount * rowsPerBatch
			var wantSum int64
			wantRows := make([]string, 0, totalRows)
			for b := 0; b < batchCount; b++ {
				var sb strings.Builder
				sb.WriteString(`INSERT INTO events_compact_reclaim (grp, id, val, tag) VALUES `)
				for i := 0; i < rowsPerBatch; i++ {
					if i > 0 {
						sb.WriteString(", ")
					}
					idx := b*rowsPerBatch + i
					grp := int64((idx*5 + 1) % 8)
					id := int64(totalRows - idx)
					val := int64(idx + 10)
					tag := fmt.Sprintf("batch_%d_row_%03d", b, idx)
					wantSum += val
					wantRows = append(wantRows, fmt.Sprintf("%04d:%04d:%d:%s", grp, id, val, tag))
					fmt.Fprintf(&sb, "(%d, %d, %d, '%s')", grp, id, val, tag)
				}
				if _, err := db.Exec(sb.String()); err != nil {
					t.Fatalf("INSERT batch %d: %v", b, err)
				}
			}
			sort.Strings(wantRows)

			col, err := mgr.OpenCollection("events_compact_reclaim")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			partsBefore, err := col.InspectTypedColumnPartMetadata(ctx)
			if err != nil {
				t.Fatalf("InspectTypedColumnPartMetadata(before): %v", err)
			}
			if len(partsBefore) < 2 {
				t.Fatalf("expected >= 2 L0 parts before COMPACT TABLE, got %d", len(partsBefore))
			}

			ns := col.Meta().Options.ColumnStore.AssetManager.Namespace
			segsBefore := listCollectionTCASegments(t, dbDir, ns)
			if len(segsBefore) == 0 {
				t.Fatalf("expected at least 1 L0 .tca segment before COMPACT TABLE")
			}

			if _, err := db.Exec(`COMPACT TABLE events_compact_reclaim`); err != nil {
				t.Fatalf("COMPACT TABLE: %v", err)
			}

			colAfter, err := mgr.OpenCollection("events_compact_reclaim")
			if err != nil {
				t.Fatalf("OpenCollection(after): %v", err)
			}
			partsAfter, err := colAfter.InspectTypedColumnPartMetadata(ctx)
			if err != nil {
				t.Fatalf("InspectTypedColumnPartMetadata(after): %v", err)
			}
			if len(partsAfter) != 1 || partsAfter[0].Rows != totalRows {
				t.Fatalf("expected 1 compacted L1 part with %d rows after COMPACT TABLE, got %+v", totalRows, partsAfter)
			}

			if rootpublication.StableRelativeNamespaceSupported() {
				segsAfter := listCollectionTCASegments(t, dbDir, ns)
				if len(segsAfter) != 1 {
					t.Fatalf("expected exactly 1 .tca segment after COMPACT TABLE, got %d: %v (before=%v)", len(segsAfter), segsAfter, segsBefore)
				}
				afterSet := make(map[string]struct{}, len(segsAfter))
				for _, seg := range segsAfter {
					afterSet[seg] = struct{}{}
				}
				for _, oldSeg := range segsBefore {
					if _, stillExists := afterSet[oldSeg]; stillExists {
						t.Fatalf("superseded L0 segment %s still exists after COMPACT TABLE (before=%v after=%v)", oldSeg, segsBefore, segsAfter)
					}
				}
				dryStats, dryErr := colAfter.ColumnAssetGC(ctx, collections.ColumnAssetGCOptions{
					DryRun:         true,
					SegmentDetails: true,
				})
				if dryErr != nil {
					t.Fatalf("ColumnAssetGC(DryRun): %v", dryErr)
				}
				if !dryStats.Plan.Complete || dryStats.SegmentsEligible != 0 || dryStats.Plan.Segments.Unknown != 0 {
					t.Fatalf("expected clean post-COMPACT GC plan with 0 eligible/unknown segments, got eligible=%d plan=%+v", dryStats.SegmentsEligible, dryStats.Plan.Segments)
				}
			}

			if err := closeAll(); err != nil {
				t.Fatalf("close before reopen: %v", err)
			}
			closed = true

			// Reopen and verify 100% row parity.
			reopenedDB, _, closeReopened := openColumnSQLDBAtDirWithProfile(t, dbDir, treedb.ProfileCommandWALDurable)
			defer func() { _ = closeReopened() }()

			var gotCnt, gotSum int64
			if err := reopenedDB.QueryRow(`SELECT COUNT(*), SUM(val) FROM events_compact_reclaim`).Scan(&gotCnt, &gotSum); err != nil {
				t.Fatalf("reopen SELECT COUNT/SUM: %v", err)
			}
			if gotCnt != totalRows || gotSum != wantSum {
				t.Fatalf("reopen count=%d sum=%d want count=%d sum=%d", gotCnt, gotSum, totalRows, wantSum)
			}

			rows, err := reopenedDB.Query(`SELECT grp, id, val, tag FROM events_compact_reclaim ORDER BY grp, id`)
			if err != nil {
				t.Fatalf("reopen SELECT rows: %v", err)
			}
			defer func() { _ = rows.Close() }()
			gotRows := make([]string, 0, totalRows)
			for rows.Next() {
				var grp, id, val int64
				var tag string
				if err := rows.Scan(&grp, &id, &val, &tag); err != nil {
					t.Fatalf("scan row: %v", err)
				}
				gotRows = append(gotRows, fmt.Sprintf("%04d:%04d:%d:%s", grp, id, val, tag))
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("rows.Err: %v", err)
			}
			if len(gotRows) != len(wantRows) {
				t.Fatalf("reopen row count=%d want %d", len(gotRows), len(wantRows))
			}
			for i := range wantRows {
				if gotRows[i] != wantRows[i] {
					t.Fatalf("reopen row[%d]=%q want %q", i, gotRows[i], wantRows[i])
				}
			}
		})
	}
}
