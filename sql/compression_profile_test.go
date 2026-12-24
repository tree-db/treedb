package sql_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
	tdbsql "treedb.dev/sql"
)

func openCachedLeafLogSQLDB(t *testing.T) (*stdsql.DB, *collections.CollectionManager) {
	t.Helper()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	db := tdbsql.OpenDB(mgr)
	t.Cleanup(func() {
		_ = db.Close()
		_ = mgr.Close()
		_ = cleanup()
	})
	return db, mgr
}

func showCreateTableDDL(t *testing.T, db *stdsql.DB, table string) string {
	t.Helper()
	var gotTable, ddl string
	if err := db.QueryRow(`SHOW CREATE TABLE ` + table).Scan(&gotTable, &ddl); err != nil {
		t.Fatalf("SHOW CREATE TABLE %s: %v", table, err)
	}
	return ddl
}

func TestSQL_CompressionProfileCreateAlterShowLikePartitionCompactAndDSN(t *testing.T) {
	ctx := context.Background()

	t.Run("default_column_uses_tiered_auto", func(t *testing.T) {
		db, mgr := openCachedLeafLogSQLDB(t)
		if _, err := db.Exec(`CREATE TABLE t (id BIGINT, ts TIMESTAMP, v DOUBLE, url TEXT) ENGINE = column`); err != nil {
			t.Fatalf("CREATE TABLE t: %v", err)
		}
		col, err := mgr.OpenCollection("t")
		if err != nil {
			t.Fatalf("OpenCollection(t): %v", err)
		}
		meta := col.Meta()
		if meta.Options.ColumnStore == nil {
			t.Fatalf("expected ColumnStore config on ENGINE = column")
		}
		if meta.Options.ColumnStore.CompressionPolicy != collections.TypedColumnTieredAutoCodec {
			t.Fatalf("CompressionPolicy = %v, want %v", meta.Options.ColumnStore.CompressionPolicy, collections.TypedColumnTieredAutoCodec)
		}
		if meta.Options.ColumnStore.TypedColumnCompression != collections.ColumnStoreTypedColumnCompressionAuto {
			t.Fatalf("TypedColumnCompression = %v, want auto", meta.Options.ColumnStore.TypedColumnCompression)
		}
		if meta.Options.ColumnStore.BalanceProfile != collections.CompressionBalanceAuto {
			t.Fatalf("BalanceProfile = %v, want auto", meta.Options.ColumnStore.BalanceProfile)
		}
		if ddl := showCreateTableDDL(t, db, "t"); strings.Contains(ddl, "compression_profile") {
			t.Fatalf("default auto SHOW CREATE TABLE should omit compression_profile, got %q", ddl)
		}
	})

	t.Run("create_show_roundtrip_like_partition_and_row", func(t *testing.T) {
		db, mgr := openCachedLeafLogSQLDB(t)
		if _, err := db.Exec(`CREATE TABLE t_dense (id BIGINT, ts TIMESTAMP, v DOUBLE, url TEXT) ENGINE = column WITH (compression_profile = 'best_compression_bounded_slow')`); err != nil {
			t.Fatalf("CREATE TABLE t_dense: %v", err)
		}
		ddl := showCreateTableDDL(t, db, "t_dense")
		if !strings.Contains(ddl, "WITH (compression_profile = 'best_compression_bounded_slow')") {
			t.Fatalf("SHOW CREATE TABLE t_dense missing profile: %q", ddl)
		}
		if !strings.Contains(strings.ToUpper(ddl), "TIMESTAMP") {
			t.Fatalf("SHOW CREATE TABLE t_dense missing TIMESTAMP DeclaredType: %q", ddl)
		}
		// Round-trip SHOW CREATE TABLE output under a new name.
		roundtripDDL := strings.Replace(ddl, "CREATE TABLE t_dense ", "CREATE TABLE t_roundtrip ", 1)
		if _, err := db.Exec(roundtripDDL); err != nil {
			t.Fatalf("round-trip DDL %q failed: %v", roundtripDDL, err)
		}
		rtCol, err := mgr.OpenCollection("t_roundtrip")
		if err != nil {
			t.Fatalf("OpenCollection(t_roundtrip): %v", err)
		}
		if rtCol.Meta().Options.ColumnStore.BalanceProfile != collections.CompressionBalanceBestCompressionBoundedSlow {
			t.Fatalf("round-trip BalanceProfile = %v, want best_compression_bounded_slow", rtCol.Meta().Options.ColumnStore.BalanceProfile)
		}
		var foundTS bool
		for _, c := range rtCol.Meta().Options.ColumnStore.Columns {
			if c.Name == "ts" && strings.EqualFold(c.DeclaredType, "TIMESTAMP") {
				foundTS = true
			}
		}
		if !foundTS {
			t.Fatalf("t_roundtrip lost TIMESTAMP DeclaredType: %+v", rtCol.Meta().Options.ColumnStore.Columns)
		}

		// LIKE INCLUDING ALL preserves compression_profile and DeclaredType.
		if _, err := db.Exec(`CREATE TABLE t_clone (LIKE t_dense INCLUDING ALL) ENGINE = column`); err != nil {
			t.Fatalf("CREATE TABLE t_clone LIKE INCLUDING ALL: %v", err)
		}
		cloneCol, err := mgr.OpenCollection("t_clone")
		if err != nil {
			t.Fatalf("OpenCollection(t_clone): %v", err)
		}
		if cloneCol.Meta().Options.ColumnStore.BalanceProfile != collections.CompressionBalanceBestCompressionBoundedSlow {
			t.Fatalf("t_clone BalanceProfile = %v, want best_compression_bounded_slow", cloneCol.Meta().Options.ColumnStore.BalanceProfile)
		}
		cloneDDL := showCreateTableDDL(t, db, "t_clone")
		if !strings.Contains(cloneDDL, "best_compression_bounded_slow") || !strings.Contains(strings.ToUpper(cloneDDL), "TIMESTAMP") {
			t.Fatalf("t_clone SHOW CREATE TABLE = %q, want profile and TIMESTAMP", cloneDDL)
		}

		// Bare LIKE and EXCLUDING STORAGE default to auto while preserving DeclaredType.
		if _, err := db.Exec(`CREATE TABLE t_bare (LIKE t_dense) ENGINE = column`); err != nil {
			t.Fatalf("CREATE TABLE t_bare: %v", err)
		}
		bareCol, _ := mgr.OpenCollection("t_bare")
		if bareCol.Meta().Options.ColumnStore.BalanceProfile != collections.CompressionBalanceAuto {
			t.Fatalf("t_bare BalanceProfile = %v, want auto", bareCol.Meta().Options.ColumnStore.BalanceProfile)
		}
		if bareDDL := showCreateTableDDL(t, db, "t_bare"); strings.Contains(bareDDL, "compression_profile") || !strings.Contains(strings.ToUpper(bareDDL), "TIMESTAMP") {
			t.Fatalf("t_bare SHOW CREATE TABLE = %q, want no profile and TIMESTAMP", bareDDL)
		}
		if _, err := db.Exec(`CREATE TABLE t_excl (LIKE t_dense EXCLUDING STORAGE) ENGINE = column`); err != nil {
			t.Fatalf("CREATE TABLE t_excl: %v", err)
		}
		exclCol, _ := mgr.OpenCollection("t_excl")
		if exclCol.Meta().Options.ColumnStore.BalanceProfile != collections.CompressionBalanceAuto {
			t.Fatalf("t_excl BalanceProfile = %v, want auto", exclCol.Meta().Options.ColumnStore.BalanceProfile)
		}

		// Partitioned parent inheritance + child override.
		if _, err := db.Exec(`CREATE TABLE t_part_parent (id BIGINT, ts TIMESTAMP, v DOUBLE) ENGINE = hybrid PARTITION BY RANGE (id) WITH (compression_profile = 'best_compression_bounded_slow')`); err != nil {
			t.Fatalf("CREATE TABLE t_part_parent: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE t_part_child1 PARTITION OF t_part_parent FOR VALUES FROM (0) TO (100)`); err != nil {
			t.Fatalf("CREATE TABLE t_part_child1: %v", err)
		}
		if child1DDL := showCreateTableDDL(t, db, "t_part_child1"); !strings.Contains(child1DDL, "best_compression_bounded_slow") {
			t.Fatalf("t_part_child1 should inherit parent profile, got %q", child1DDL)
		}
		if _, err := db.Exec(`CREATE TABLE t_part_child2 PARTITION OF t_part_parent FOR VALUES FROM (100) TO (200) WITH (compression_profile = 'read_latency')`); err != nil {
			t.Fatalf("CREATE TABLE t_part_child2: %v", err)
		}
		if child2DDL := showCreateTableDDL(t, db, "t_part_child2"); !strings.Contains(child2DDL, "read_latency") {
			t.Fatalf("t_part_child2 should override profile to read_latency, got %q", child2DDL)
		}

		// ENGINE = row compression_profile round-trip.
		if _, err := db.Exec(`CREATE TABLE t_row (id BIGINT PRIMARY KEY, name TEXT) ENGINE = row WITH (compression_profile = 'read_latency')`); err != nil {
			t.Fatalf("CREATE TABLE t_row: %v", err)
		}
		if rowDDL := showCreateTableDDL(t, db, "t_row"); !strings.Contains(rowDDL, "WITH (compression_profile = 'read_latency')") {
			t.Fatalf("t_row SHOW CREATE TABLE = %q, want read_latency", rowDDL)
		}

		// Alias compression_goal works on CREATE TABLE.
		if _, err := db.Exec(`CREATE TABLE t_goal (id BIGINT, v DOUBLE) ENGINE = column WITH (compression_goal = 'read_heavy_full_section')`); err != nil {
			t.Fatalf("CREATE TABLE t_goal: %v", err)
		}
		if goalDDL := showCreateTableDDL(t, db, "t_goal"); !strings.Contains(goalDDL, "read_heavy_full_section") {
			t.Fatalf("t_goal SHOW CREATE TABLE = %q, want read_heavy_full_section", goalDDL)
		}
	})

	t.Run("alter_reset_compact_policy_stamp_tx_and_rls", func(t *testing.T) {
		db, mgr := openCachedLeafLogSQLDB(t)
		if _, err := db.Exec(`CREATE TABLE t (id BIGINT, ts TIMESTAMP, v DOUBLE, url TEXT) ENGINE = column`); err != nil {
			t.Fatalf("CREATE TABLE t: %v", err)
		}
		// Keep structural ALTER TABLE restrictions intact on ENGINE = column.
		if _, err := db.Exec(`ALTER TABLE t ADD COLUMN extra INT`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("ALTER TABLE ADD COLUMN on ENGINE=column err = %v, want ErrUnsupportedSQL", err)
		}
		// Insert two batches to produce multiple L0 parts.
		for batch := 0; batch < 2; batch++ {
			for i := 0; i < 64; i++ {
				id := batch*64 + i
				if _, err := db.Exec(
					`INSERT INTO t (id, ts, v, url) VALUES (?, ?, ?, ?)`,
					id,
					fmt.Sprintf("2026-01-01T00:00:%02dZ", i%60),
					float64(id)*1.5,
					fmt.Sprintf("https://example.com/resource/%d/payload/repeat/repeat/repeat", id%8),
				); err != nil {
					t.Fatalf("INSERT row %d: %v", id, err)
				}
			}
			col, err := mgr.OpenCollection("t")
			if err != nil {
				t.Fatalf("OpenCollection(t): %v", err)
			}
			if _, err := col.FlushColumnarBuffer(); err != nil {
				t.Fatalf("FlushColumnarBuffer batch %d: %v", batch, err)
			}
		}

		// ALTER TABLE SET compression_profile on ENGINE = column.
		if _, err := db.Exec(`ALTER TABLE t SET (compression_profile = 'best_compression_bounded_slow')`); err != nil {
			t.Fatalf("ALTER TABLE SET compression_profile: %v", err)
		}
		if ddl := showCreateTableDDL(t, db, "t"); !strings.Contains(ddl, "WITH (compression_profile = 'best_compression_bounded_slow')") {
			t.Fatalf("SHOW CREATE TABLE t after ALTER SET = %q", ddl)
		}

		// First COMPACT TABLE recompresses existing parts to new policy stamp.
		if _, err := db.Exec(`COMPACT TABLE t`); err != nil {
			t.Fatalf("first COMPACT TABLE t: %v", err)
		}
		col, err := mgr.OpenCollection("t")
		if err != nil {
			t.Fatalf("OpenCollection(t): %v", err)
		}
		partsAfterFirst, err := col.InspectTypedColumnPartMetadata(ctx)
		if err != nil {
			t.Fatalf("InspectTypedColumnPartMetadata after 1st compact: %v", err)
		}
		if len(partsAfterFirst) == 0 {
			t.Fatalf("expected non-empty typed column parts after first COMPACT")
		}
		// Second COMPACT TABLE converges cleanly with identical part count, generation, and bytes.
		if _, err := db.Exec(`COMPACT TABLE t`); err != nil {
			t.Fatalf("second COMPACT TABLE t: %v", err)
		}
		partsAfterSecond, err := col.InspectTypedColumnPartMetadata(ctx)
		if err != nil {
			t.Fatalf("InspectTypedColumnPartMetadata after 2nd compact: %v", err)
		}
		if len(partsAfterSecond) != len(partsAfterFirst) {
			t.Fatalf("COMPACT did not converge: parts %d -> %d", len(partsAfterFirst), len(partsAfterSecond))
		}
		for i := range partsAfterFirst {
			if partsAfterSecond[i].Generation != partsAfterFirst[i].Generation ||
				partsAfterSecond[i].TypedPartBytes != partsAfterFirst[i].TypedPartBytes {
				t.Fatalf("part %d drifted on 2nd compact: (%d, %dB) vs (%d, %dB)",
					i,
					partsAfterFirst[i].Generation, partsAfterFirst[i].TypedPartBytes,
					partsAfterSecond[i].Generation, partsAfterSecond[i].TypedPartBytes)
			}
		}

		// COMPACT rejects active transaction blocks (SQLSTATE 25001).
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{ReadOnly: true})
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		if _, err := tx.Exec(`COMPACT TABLE t`); !errors.Is(err, tdbsql.ErrActiveSQLTransaction) {
			t.Fatalf("COMPACT in tx err = %v, want ErrActiveSQLTransaction", err)
		}
		_ = tx.Rollback()

		// COMPACT enforces RLS AllowBypass guard on RLS-enabled tables.
		mgr.SetCollectionRLSPolicy("t", collections.RLSPolicy{Enabled: true, TenantField: "url"})
		if _, err := db.ExecContext(ctx, `COMPACT TABLE t`); !errors.Is(err, collections.ErrRLSMissingPrincipal) {
			t.Fatalf("COMPACT RLS missing principal err = %v, want ErrRLSMissingPrincipal", err)
		}
		tenantCtx := collections.WithPrincipal(ctx, collections.Principal{TenantID: "acme"})
		if _, err := db.ExecContext(tenantCtx, `COMPACT TABLE t`); !errors.Is(err, collections.ErrRLSDenied) {
			t.Fatalf("COMPACT RLS non-bypass err = %v, want ErrRLSDenied", err)
		}
		bypassCtx := collections.WithPrincipal(ctx, collections.Principal{AllowBypass: true})
		if _, err := db.ExecContext(bypassCtx, `COMPACT TABLE t WITH (mode = 'quick')`); err != nil {
			t.Fatalf("COMPACT RLS bypass failed: %v", err)
		}
		mgr.SetCollectionRLSPolicy("t", collections.RLSPolicy{})

		// RESET restores auto default.
		if _, err := db.Exec(`ALTER TABLE t RESET (compression_profile)`); err != nil {
			t.Fatalf("ALTER TABLE RESET compression_profile: %v", err)
		}
		if ddl := showCreateTableDDL(t, db, "t"); strings.Contains(ddl, "compression_profile") {
			t.Fatalf("SHOW CREATE TABLE t after RESET should omit compression_profile, got %q", ddl)
		}

		// COMPACT nonexistent table and invalid options fail closed.
		if _, err := db.Exec(`COMPACT TABLE does_not_exist`); err == nil {
			t.Fatalf("expected error for COMPACT nonexistent table")
		}
		if _, err := db.Exec(`COMPACT TABLE t WITH (mode = 'invalid')`); err == nil {
			t.Fatalf("expected error for invalid COMPACT mode")
		}
		if _, err := db.Exec(`COMPACT TABLE t WITH (bogus = 'x')`); err == nil {
			t.Fatalf("expected error for unknown COMPACT option")
		}
		if _, err := db.Exec(`COMPACT TABLE t WITH (compression_profile = 'bogus')`); err == nil {
			t.Fatalf("expected error for invalid COMPACT compression_profile")
		}
	})

	t.Run("invalid_profile_and_dsn_fail_closed", func(t *testing.T) {
		db, mgr := openCachedLeafLogSQLDB(t)
		if _, err := db.Exec(`CREATE TABLE bad_prof (id BIGINT) ENGINE = column WITH (compression_profile = 'bogus')`); err == nil {
			t.Fatalf("expected error for bogus compression_profile")
		}
		if _, err := mgr.OpenCollection("bad_prof"); !errors.Is(err, collections.ErrCollectionNotFound) {
			t.Fatalf("bad_prof should not be created on invalid profile, got err=%v", err)
		}
		if _, err := db.Exec(`CREATE TABLE bad_conflict (id BIGINT) ENGINE = column WITH (compression_profile = 'balanced', compression_goal = 'read_latency')`); err == nil {
			t.Fatalf("expected error for conflicting compression_profile and compression_goal")
		}

		// Invalid DSN fails closed before creating the directory.
		badDir := filepath.Join(t.TempDir(), "should-not-exist")
		badDB, err := stdsql.Open("treedb", fmt.Sprintf("file://%s?compression_profile=bogus", badDir))
		if err == nil {
			err = badDB.Ping()
			_ = badDB.Close()
		}
		if err == nil {
			t.Fatalf("expected error for invalid DSN compression_profile")
		}
		if _, statErr := os.Stat(badDir); !os.IsNotExist(statErr) {
			t.Fatalf("invalid DSN should not create directory %s (statErr=%v)", badDir, statErr)
		}

		// Valid DSN propagates default compression_profile to new tables.
		goodDir := filepath.Join(t.TempDir(), "good-dsn")
		goodDB, err := stdsql.Open("treedb", fmt.Sprintf("file://%s?compression_profile=read_latency", goodDir))
		if err != nil {
			t.Fatalf("Open valid DSN: %v", err)
		}
		defer func() { _ = goodDB.Close() }()
		if _, err := goodDB.Exec(`CREATE TABLE dsn_tbl (id BIGINT PRIMARY KEY, tag TEXT) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE under DSN default: %v", err)
		}
		if ddl := showCreateTableDDL(t, goodDB, "dsn_tbl"); !strings.Contains(ddl, "read_latency") {
			t.Fatalf("dsn_tbl SHOW CREATE TABLE = %q, want read_latency from DSN default", ddl)
		}

		// WithDefaultCompressionProfile also propagates to ENGINE = column.
		_, colMgr := openCachedLeafLogSQLDB(t)
		colDB := tdbsql.OpenDB(colMgr, tdbsql.WithDefaultCompressionProfile(collections.CompressionBalanceReadLatency))
		defer func() { _ = colDB.Close() }()
		if _, err := colDB.Exec(`CREATE TABLE dsn_col (id BIGINT, v DOUBLE) ENGINE = column`); err != nil {
			t.Fatalf("CREATE TABLE ENGINE=column under default profile: %v", err)
		}
		if ddl := showCreateTableDDL(t, colDB, "dsn_col"); !strings.Contains(ddl, "read_latency") {
			t.Fatalf("dsn_col SHOW CREATE TABLE = %q, want read_latency", ddl)
		}
	})
}
