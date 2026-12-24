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
	backenddb "treedb.dev/engine/db"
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

		// ALTER TABLE SET compression_profile on ENGINE = column updates CollectionMeta immediately.
		if _, err := db.Exec(`ALTER TABLE t SET (compression_profile = 'best_compression_bounded_slow')`); err != nil {
			t.Fatalf("ALTER TABLE SET compression_profile: %v", err)
		}
		if ddl := showCreateTableDDL(t, db, "t"); !strings.Contains(ddl, "WITH (compression_profile = 'best_compression_bounded_slow')") {
			t.Fatalf("SHOW CREATE TABLE t after ALTER SET = %q", ddl)
		}
		col, err := mgr.OpenCollection("t")
		if err != nil {
			t.Fatalf("OpenCollection(t) after ALTER SET: %v", err)
		}
		if got := col.Meta().Options.ColumnStore.BalanceProfile; got != collections.CompressionBalanceBestCompressionBoundedSlow {
			t.Fatalf("col.Meta().BalanceProfile after ALTER SET = %s, want best_compression_bounded_slow", got)
		}

		// First COMPACT TABLE recompresses existing parts to new policy stamp.
		if _, err := db.Exec(`COMPACT TABLE t`); err != nil {
			t.Fatalf("first COMPACT TABLE t: %v", err)
		}
		col, err = mgr.OpenCollection("t")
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
		wantDenseCode := uint8(collections.CompressionBalanceBestCompressionBoundedSlow)
		for i, p := range partsAfterFirst {
			if !p.HasPolicyStamp || p.PolicyProfileCode != wantDenseCode {
				t.Fatalf("part %d after ALTER SET + COMPACT has stamp=(present=%v code=%d), want (true, %d)",
					i, p.HasPolicyStamp, p.PolicyProfileCode, wantDenseCode)
			}
		}
		// Second COMPACT TABLE converges cleanly with identical part count, generation, bytes, and policy stamp.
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
				partsAfterSecond[i].TypedPartBytes != partsAfterFirst[i].TypedPartBytes ||
				partsAfterSecond[i].PolicyProfileCode != partsAfterFirst[i].PolicyProfileCode {
				t.Fatalf("part %d drifted on 2nd compact: (%d, %dB, code=%d) vs (%d, %dB, code=%d)",
					i,
					partsAfterFirst[i].Generation, partsAfterFirst[i].TypedPartBytes, partsAfterFirst[i].PolicyProfileCode,
					partsAfterSecond[i].Generation, partsAfterSecond[i].TypedPartBytes, partsAfterSecond[i].PolicyProfileCode)
			}
		}

		// Explicit COMPACT WITH (compression_profile = 'auto') overrides table profile.
		if _, err := db.Exec(`COMPACT TABLE t WITH (compression_profile = 'auto')`); err != nil {
			t.Fatalf("COMPACT TABLE t WITH (compression_profile = 'auto'): %v", err)
		}
		partsAfterAutoOverride, err := col.InspectTypedColumnPartMetadata(ctx)
		if err != nil {
			t.Fatalf("InspectTypedColumnPartMetadata after explicit auto compact: %v", err)
		}
		wantAutoL1Code := uint8(collections.CompressionBalanceBalancedPreferFast)
		if len(partsAfterAutoOverride) == 0 {
			t.Fatalf("expected non-empty parts after explicit auto compact")
		}
		for i, p := range partsAfterAutoOverride {
			if !p.HasPolicyStamp || p.PolicyProfileCode != wantAutoL1Code {
				t.Fatalf("part %d after COMPACT WITH auto has stamp=(present=%v code=%d), want (true, %d)",
					i, p.HasPolicyStamp, p.PolicyProfileCode, wantAutoL1Code)
			}
		}
		// Explicit COMPACT override must NOT mutate CollectionMeta.
		if got := col.Meta().Options.ColumnStore.BalanceProfile; got != collections.CompressionBalanceBestCompressionBoundedSlow {
			t.Fatalf("col.Meta().BalanceProfile after COMPACT WITH auto = %s, want best_compression_bounded_slow", got)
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

		// ALTER TABLE SET/RESET (compression_profile) inside tx fails closed cleanly with ErrTransactionsUnsupported.
		wtx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx write: %v", err)
		}
		if _, err := wtx.Exec(`ALTER TABLE t SET (compression_profile = 'read_latency')`); !errors.Is(err, tdbsql.ErrTransactionsUnsupported) {
			t.Fatalf("ALTER TABLE SET in tx err = %v, want ErrTransactionsUnsupported", err)
		}
		if _, err := wtx.Exec(`ALTER TABLE t RESET (compression_profile)`); !errors.Is(err, tdbsql.ErrTransactionsUnsupported) {
			t.Fatalf("ALTER TABLE RESET in tx err = %v, want ErrTransactionsUnsupported", err)
		}
		if _, err := wtx.Exec(`ALTER TABLE t SET (bogus = 'x')`); err == nil {
			t.Fatalf("expected error for unsupported ALTER TABLE SET option in tx")
		}
		_ = wtx.Rollback()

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

		// RESET restores auto default in CollectionMeta and converges parts back to L1 balanced (auto).
		if _, err := db.Exec(`ALTER TABLE t RESET (compression_profile)`); err != nil {
			t.Fatalf("ALTER TABLE RESET compression_profile: %v", err)
		}
		if ddl := showCreateTableDDL(t, db, "t"); strings.Contains(ddl, "compression_profile") {
			t.Fatalf("SHOW CREATE TABLE t after RESET should omit compression_profile, got %q", ddl)
		}
		col, err = mgr.OpenCollection("t")
		if err != nil {
			t.Fatalf("OpenCollection(t) after RESET: %v", err)
		}
		if got := col.Meta().Options.ColumnStore.BalanceProfile; got != collections.CompressionBalanceAuto {
			t.Fatalf("col.Meta().BalanceProfile after RESET = %s, want auto", got)
		}
		// Stamp parts back to dense first so RESET + COMPACT genuinely flips stamp from 6 -> 3.
		if _, err := db.Exec(`COMPACT TABLE t WITH (compression_profile = 'best_compression_bounded_slow')`); err != nil {
			t.Fatalf("re-stamp dense before RESET compact: %v", err)
		}
		if _, err := db.Exec(`COMPACT TABLE t`); err != nil {
			t.Fatalf("COMPACT TABLE t after RESET: %v", err)
		}
		partsAfterReset, err := col.InspectTypedColumnPartMetadata(ctx)
		if err != nil {
			t.Fatalf("InspectTypedColumnPartMetadata after RESET compact: %v", err)
		}
		if len(partsAfterReset) == 0 {
			t.Fatalf("expected non-empty parts after RESET compact")
		}
		for i, p := range partsAfterReset {
			if !p.HasPolicyStamp || p.PolicyProfileCode != wantAutoL1Code {
				t.Fatalf("part %d after RESET + COMPACT has stamp=(present=%v code=%d), want (true, %d)",
					i, p.HasPolicyStamp, p.PolicyProfileCode, wantAutoL1Code)
			}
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

	t.Run("hybrid_alter_meta_and_compact", func(t *testing.T) {
		db, mgr := openCachedLeafLogSQLDB(t)
		if _, err := db.Exec(`CREATE TABLE h (id BIGINT PRIMARY KEY, ts TIMESTAMPTZ, v DOUBLE, url TEXT) ENGINE = hybrid`); err != nil {
			t.Fatalf("CREATE TABLE h: %v", err)
		}
		for i := 0; i < 64; i++ {
			if _, err := db.Exec(
				`INSERT INTO h (id, ts, v, url) VALUES (?, ?, ?, ?)`,
				i,
				fmt.Sprintf("2026-01-01T00:00:%02dZ", i%60),
				float64(i)*2.5,
				fmt.Sprintf("https://example.com/h/%d/repeat/repeat/repeat", i%4),
			); err != nil {
				t.Fatalf("INSERT h row %d: %v", i, err)
			}
		}
		hCol, err := mgr.OpenCollection("h")
		if err != nil {
			t.Fatalf("OpenCollection(h): %v", err)
		}
		if _, err := hCol.FlushColumnarBuffer(); err != nil {
			t.Fatalf("FlushColumnarBuffer(h): %v", err)
		}

		if _, err := db.Exec(`ALTER TABLE h SET (compression_profile = 'best_compression_bounded_slow')`); err != nil {
			t.Fatalf("ALTER TABLE h SET: %v", err)
		}
		hCol, err = mgr.OpenCollection("h")
		if err != nil {
			t.Fatalf("OpenCollection(h) after SET: %v", err)
		}
		if got := hCol.Meta().Options.ColumnStore.BalanceProfile; got != collections.CompressionBalanceBestCompressionBoundedSlow {
			t.Fatalf("hybrid Meta().BalanceProfile after SET = %s, want best_compression_bounded_slow", got)
		}
		if _, err := db.Exec(`COMPACT TABLE h`); err != nil {
			t.Fatalf("COMPACT TABLE h: %v", err)
		}
		hParts, err := hCol.InspectTypedColumnPartMetadata(ctx)
		if err != nil {
			t.Fatalf("InspectTypedColumnPartMetadata(h): %v", err)
		}
		wantDense := uint8(collections.CompressionBalanceBestCompressionBoundedSlow)
		if len(hParts) == 0 {
			t.Fatalf("expected non-empty hybrid typed column parts after COMPACT")
		}
		for i, p := range hParts {
			if !p.HasPolicyStamp || p.PolicyProfileCode != wantDense {
				t.Fatalf("hybrid part %d stamp=(present=%v code=%d), want (true, %d)", i, p.HasPolicyStamp, p.PolicyProfileCode, wantDense)
			}
		}

		if _, err := db.Exec(`ALTER TABLE h RESET (compression_profile)`); err != nil {
			t.Fatalf("ALTER TABLE h RESET: %v", err)
		}
		hCol, err = mgr.OpenCollection("h")
		if err != nil {
			t.Fatalf("OpenCollection(h) after RESET: %v", err)
		}
		if got := hCol.Meta().Options.ColumnStore.BalanceProfile; got != collections.CompressionBalanceAuto {
			t.Fatalf("hybrid Meta().BalanceProfile after RESET = %s, want auto", got)
		}
		if _, err := db.Exec(`COMPACT TABLE h`); err != nil {
			t.Fatalf("COMPACT TABLE h after RESET: %v", err)
		}
		hPartsReset, err := hCol.InspectTypedColumnPartMetadata(ctx)
		if err != nil {
			t.Fatalf("InspectTypedColumnPartMetadata(h) after RESET: %v", err)
		}
		wantAutoL1 := uint8(collections.CompressionBalanceBalancedPreferFast)
		for i, p := range hPartsReset {
			if !p.HasPolicyStamp || p.PolicyProfileCode != wantAutoL1 {
				t.Fatalf("hybrid part %d after RESET stamp=(present=%v code=%d), want (true, %d)", i, p.HasPolicyStamp, p.PolicyProfileCode, wantAutoL1)
			}
		}
	})

	t.Run("tx_create_drop_sidecar_cleanup_and_declared_types", func(t *testing.T) {
		db, mgr := openCachedLeafLogSQLDB(t)

		// Transactional CREATE TABLE records explicit profile only on commit.
		txCommit, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx commit: %v", err)
		}
		if _, err := txCommit.Exec(`CREATE TABLE tx_row (id BIGINT, tag TEXT) ENGINE = document WITH (document_format = 'json', compression_profile = 'read_latency')`); err != nil {
			t.Fatalf("tx CREATE TABLE tx_row: %v", err)
		}
		if err := txCommit.Commit(); err != nil {
			t.Fatalf("commit tx_row: %v", err)
		}
		if ddl := showCreateTableDDL(t, db, "tx_row"); !strings.Contains(ddl, "read_latency") {
			t.Fatalf("tx_row SHOW CREATE TABLE = %q, want read_latency", ddl)
		}

		// Rolled-back CREATE TABLE must NOT leak profile into sidecar.
		txRollback, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx rollback: %v", err)
		}
		if _, err := txRollback.Exec(`CREATE TABLE tx_rb (id BIGINT, tag TEXT) ENGINE = document WITH (document_format = 'json', compression_profile = 'read_latency')`); err != nil {
			t.Fatalf("tx CREATE TABLE tx_rb: %v", err)
		}
		if err := txRollback.Rollback(); err != nil {
			t.Fatalf("rollback tx_rb: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE tx_rb (id BIGINT, tag TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
			t.Fatalf("recreate tx_rb: %v", err)
		}
		if ddl := showCreateTableDDL(t, db, "tx_rb"); strings.Contains(ddl, "compression_profile") {
			t.Fatalf("recreated tx_rb leaked rolled-back profile: %q", ddl)
		}

		// Transactional DROP TABLE cleans up sidecar so recreate starts clean.
		txDrop, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx drop: %v", err)
		}
		if _, err := txDrop.Exec(`DROP TABLE tx_row`); err != nil {
			t.Fatalf("tx DROP TABLE tx_row: %v", err)
		}
		if err := txDrop.Commit(); err != nil {
			t.Fatalf("commit tx drop: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE tx_row (id BIGINT, tag TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
			t.Fatalf("recreate tx_row: %v", err)
		}
		if ddl := showCreateTableDDL(t, db, "tx_row"); strings.Contains(ddl, "compression_profile") {
			t.Fatalf("recreated tx_row resurrected stale profile after tx DROP: %q", ddl)
		}

		// Direct DROP TABLE cleans up sidecar so recreate starts clean.
		if _, err := db.Exec(`CREATE TABLE direct_row (id BIGINT PRIMARY KEY, tag TEXT) ENGINE = row WITH (compression_profile = 'read_latency')`); err != nil {
			t.Fatalf("CREATE TABLE direct_row: %v", err)
		}
		// Row table LIKE ... INCLUDING STORAGE persists inherited sidecar profile.
		if _, err := db.Exec(`CREATE TABLE direct_row_like (LIKE direct_row INCLUDING STORAGE) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE direct_row_like: %v", err)
		}
		if ddl := showCreateTableDDL(t, db, "direct_row_like"); !strings.Contains(ddl, "compression_profile = 'read_latency'") {
			t.Fatalf("direct_row_like SHOW CREATE TABLE = %q, want compression_profile = 'read_latency'", ddl)
		}
		// COMPACT WITH explicit non-auto profile fails closed on non-column row table.
		if _, err := db.Exec(`COMPACT TABLE direct_row WITH (compression_profile = 'best_compression_bounded_slow')`); err == nil {
			t.Fatalf("expected unsupported error for COMPACT non-column row table with explicit non-auto profile")
		}
		// COMPACT with auto/no override remains allowed on row tables.
		if _, err := db.Exec(`COMPACT TABLE direct_row`); err != nil {
			t.Fatalf("COMPACT TABLE direct_row: %v", err)
		}
		if _, err := db.Exec(`DROP TABLE direct_row`); err != nil {
			t.Fatalf("DROP TABLE direct_row: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE direct_row (id BIGINT PRIMARY KEY, tag TEXT) ENGINE = row`); err != nil {
			t.Fatalf("recreate direct_row: %v", err)
		}
		if ddl := showCreateTableDDL(t, db, "direct_row"); strings.Contains(ddl, "compression_profile") {
			t.Fatalf("recreated direct_row resurrected stale profile after DROP: %q", ddl)
		}

		// Savepoint rollback restores txCompressionProfiles and tx DROP+CREATE clears stale sidecar.
		if _, err := db.Exec(`CREATE TABLE sp_row (id BIGINT, tag TEXT) ENGINE = document WITH (document_format = 'json', compression_profile = 'read_latency')`); err != nil {
			t.Fatalf("CREATE TABLE sp_row: %v", err)
		}
		txSP, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx sp: %v", err)
		}
		if _, err := txSP.Exec(`DROP TABLE sp_row`); err != nil {
			t.Fatalf("tx DROP sp_row: %v", err)
		}
		if _, err := txSP.Exec(`CREATE TABLE sp_row (id BIGINT, tag TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
			t.Fatalf("tx recreate sp_row without profile: %v", err)
		}
		if err := txSP.Commit(); err != nil {
			t.Fatalf("commit tx sp_row recreate: %v", err)
		}
		if ddl := showCreateTableDDL(t, db, "sp_row"); strings.Contains(ddl, "compression_profile") {
			t.Fatalf("tx DROP+CREATE sp_row leaked stale sidecar profile: %q", ddl)
		}

		txSP2, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx sp2: %v", err)
		}
		if _, err := txSP2.Exec(`CREATE TABLE sp_keep (id BIGINT, tag TEXT) ENGINE = document WITH (document_format = 'json', compression_profile = 'read_latency')`); err != nil {
			t.Fatalf("tx CREATE sp_keep: %v", err)
		}
		if _, err := txSP2.Exec(`SAVEPOINT s1`); err != nil {
			t.Fatalf("SAVEPOINT s1: %v", err)
		}
		if _, err := txSP2.Exec(`DROP TABLE sp_keep`); err != nil {
			t.Fatalf("tx DROP sp_keep: %v", err)
		}
		if _, err := txSP2.Exec(`CREATE TABLE sp_keep (id BIGINT, tag TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
			t.Fatalf("tx recreate sp_keep: %v", err)
		}
		if _, err := txSP2.Exec(`ROLLBACK TO SAVEPOINT s1`); err != nil {
			t.Fatalf("ROLLBACK TO SAVEPOINT s1: %v", err)
		}
		if err := txSP2.Commit(); err != nil {
			t.Fatalf("commit txSP2: %v", err)
		}
		if ddl := showCreateTableDDL(t, db, "sp_keep"); !strings.Contains(ddl, "compression_profile = 'read_latency'") {
			t.Fatalf("sp_keep after ROLLBACK TO SAVEPOINT lost profile: %q", ddl)
		}

		// Savepoint rollback discards profile created after savepoint.
		txSP3, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx sp3: %v", err)
		}
		if _, err := txSP3.Exec(`SAVEPOINT s1`); err != nil {
			t.Fatalf("SAVEPOINT s1 sp3: %v", err)
		}
		if _, err := txSP3.Exec(`CREATE TABLE sp_drop_leak (id BIGINT, tag TEXT) ENGINE = document WITH (document_format = 'json', compression_profile = 'read_latency')`); err != nil {
			t.Fatalf("tx CREATE sp_drop_leak: %v", err)
		}
		if _, err := txSP3.Exec(`ROLLBACK TO SAVEPOINT s1`); err != nil {
			t.Fatalf("ROLLBACK TO SAVEPOINT s1 sp3: %v", err)
		}
		if _, err := txSP3.Exec(`CREATE TABLE sp_drop_leak (id BIGINT, tag TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
			t.Fatalf("tx recreate sp_drop_leak: %v", err)
		}
		if err := txSP3.Commit(); err != nil {
			t.Fatalf("commit txSP3: %v", err)
		}
		if ddl := showCreateTableDDL(t, db, "sp_drop_leak"); strings.Contains(ddl, "compression_profile") {
			t.Fatalf("sp_drop_leak leaked profile after ROLLBACK TO SAVEPOINT: %q", ddl)
		}

		// Transactional DROP+CREATE without savepoint rollback clears profile.
		txSP4, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx sp4: %v", err)
		}
		if _, err := txSP4.Exec(`CREATE TABLE sp_drop_recreate (id BIGINT, tag TEXT) ENGINE = document WITH (document_format = 'json', compression_profile = 'read_latency')`); err != nil {
			t.Fatalf("tx CREATE sp_drop_recreate: %v", err)
		}
		if _, err := txSP4.Exec(`DROP TABLE sp_drop_recreate`); err != nil {
			t.Fatalf("tx DROP sp_drop_recreate: %v", err)
		}
		if _, err := txSP4.Exec(`CREATE TABLE sp_drop_recreate (id BIGINT, tag TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
			t.Fatalf("tx recreate sp_drop_recreate: %v", err)
		}
		if err := txSP4.Commit(); err != nil {
			t.Fatalf("commit txSP4: %v", err)
		}
		if ddl := showCreateTableDDL(t, db, "sp_drop_recreate"); strings.Contains(ddl, "compression_profile") {
			t.Fatalf("sp_drop_recreate leaked profile across tx DROP+CREATE: %q", ddl)
		}

		// Explicit compression_profile = 'auto' on a row/doc table must not write a redundant sidecar row.
		if _, err := db.Exec(`CREATE TABLE auto_no_sidecar (id BIGINT, tag TEXT) ENGINE = document WITH (document_format = 'json', compression_profile = 'auto')`); err != nil {
			t.Fatalf("CREATE TABLE auto_no_sidecar: %v", err)
		}
		if sidecarCol, sErr := mgr.OpenCollection("_treedb_sql_compression_profiles"); sErr == nil {
			if raw, gErr := sidecarCol.Get([]byte("auto_no_sidecar")); gErr != nil || len(raw) != 0 {
				t.Fatalf("expected no redundant sidecar row for auto_no_sidecar, got raw=%q err=%v", raw, gErr)
			}
		}

		// DATE, UUID, and TIMESTAMPTZ DeclaredType preservation across SHOW CREATE TABLE and LIKE.
		if _, err := db.Exec(`CREATE TABLE t_types (id BIGINT PRIMARY KEY, d DATE, u UUID, ts TIMESTAMPTZ) ENGINE = hybrid`); err != nil {
			t.Fatalf("CREATE TABLE t_types: %v", err)
		}
		typesDDL := strings.ToUpper(showCreateTableDDL(t, db, "t_types"))
		for _, want := range []string{"DATE", "UUID", "TIMESTAMPTZ"} {
			if !strings.Contains(typesDDL, want) {
				t.Fatalf("t_types SHOW CREATE TABLE missing %s: %q", want, typesDDL)
			}
		}
		if _, err := db.Exec(`CREATE TABLE t_types_like (LIKE t_types INCLUDING ALL) ENGINE = hybrid`); err != nil {
			t.Fatalf("CREATE TABLE t_types_like: %v", err)
		}
		likeDDL := strings.ToUpper(showCreateTableDDL(t, db, "t_types_like"))
		for _, want := range []string{"DATE", "UUID", "TIMESTAMPTZ"} {
			if !strings.Contains(likeDDL, want) {
				t.Fatalf("t_types_like SHOW CREATE TABLE missing %s: %q", want, likeDDL)
			}
		}
		// DATE and TIMESTAMPTZ DeclaredType preservation on ENGINE = column as well.
		if _, err := db.Exec(`CREATE TABLE t_col_types (id BIGINT, d DATE, ts TIMESTAMPTZ) ENGINE = column`); err != nil {
			t.Fatalf("CREATE TABLE t_col_types: %v", err)
		}
		colTypesDDL := strings.ToUpper(showCreateTableDDL(t, db, "t_col_types"))
		for _, want := range []string{"DATE", "TIMESTAMPTZ"} {
			if !strings.Contains(colTypesDDL, want) {
				t.Fatalf("t_col_types SHOW CREATE TABLE missing %s: %q", want, colTypesDDL)
			}
		}
		if _, err := db.Exec(`CREATE TABLE t_col_types_like (LIKE t_col_types INCLUDING ALL) ENGINE = column`); err != nil {
			t.Fatalf("CREATE TABLE t_col_types_like: %v", err)
		}
		colLikeDDL := strings.ToUpper(showCreateTableDDL(t, db, "t_col_types_like"))
		for _, want := range []string{"DATE", "TIMESTAMPTZ"} {
			if !strings.Contains(colLikeDDL, want) {
				t.Fatalf("t_col_types_like SHOW CREATE TABLE missing %s: %q", want, colLikeDDL)
			}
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

		// Invalid DSN and duplicate conflicting DSN query keys fail closed before creating the directory.
		for _, q := range []string{
			"compression_profile=bogus",
			"compression_profile=balanced&compression_profile=off",
			"compression_goal=balanced&compression_goal=read_latency",
		} {
			badDir := filepath.Join(t.TempDir(), "should-not-exist")
			badDB, err := stdsql.Open("treedb", fmt.Sprintf("file://%s?%s", badDir, q))
			if err == nil {
				err = badDB.Ping()
				_ = badDB.Close()
			}
			if err == nil {
				t.Fatalf("expected error for DSN query %q", q)
			}
			if _, statErr := os.Stat(badDir); !os.IsNotExist(statErr) {
				t.Fatalf("invalid DSN %q should not create directory %s (statErr=%v)", q, badDir, statErr)
			}
		}

		// Valid duplicate identical DSN query key succeeds.
		dupOKDir := filepath.Join(t.TempDir(), "dup-ok-dsn")
		dupOKDB, err := stdsql.Open("treedb", fmt.Sprintf("file://%s?compression_profile=balanced&compression_profile=balanced", dupOKDir))
		if err != nil {
			t.Fatalf("Open identical duplicate DSN: %v", err)
		}
		if err := dupOKDB.Ping(); err != nil {
			_ = dupOKDB.Close()
			t.Fatalf("Ping identical duplicate DSN: %v", err)
		}
		_ = dupOKDB.Close()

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
		// Under a non-auto connector default, SHOW CREATE TABLE emits explicit
		// 'auto' so replaying the DDL on the same connection round-trips faithfully.
		if _, err := colDB.Exec(`CREATE TABLE dsn_col_auto (id BIGINT, v DOUBLE) ENGINE = column WITH (compression_profile = 'auto')`); err != nil {
			t.Fatalf("CREATE TABLE dsn_col_auto: %v", err)
		}
		autoDDL := showCreateTableDDL(t, colDB, "dsn_col_auto")
		if !strings.Contains(autoDDL, "WITH (compression_profile = 'auto')") {
			t.Fatalf("dsn_col_auto SHOW CREATE TABLE = %q, want WITH (compression_profile = 'auto')", autoDDL)
		}
		autoReplayDDL := strings.Replace(autoDDL, "CREATE TABLE dsn_col_auto ", "CREATE TABLE dsn_col_auto_rt ", 1)
		if _, err := colDB.Exec(autoReplayDDL); err != nil {
			t.Fatalf("replay dsn_col_auto DDL %q: %v", autoReplayDDL, err)
		}
		rtAutoCol, err := colMgr.OpenCollection("dsn_col_auto_rt")
		if err != nil {
			t.Fatalf("OpenCollection(dsn_col_auto_rt): %v", err)
		}
		if got := rtAutoCol.Meta().Options.ColumnStore.BalanceProfile; got != collections.CompressionBalanceAuto {
			t.Fatalf("replayed auto table BalanceProfile = %s, want auto", got)
		}

		// Connector defaultCompressionProfile also applies to transactional CREATE TABLE.
		txDef, err := colDB.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx txDef: %v", err)
		}
		if _, err := txDef.Exec(`CREATE TABLE tx_def_prof (id BIGINT, tag TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
			t.Fatalf("tx CREATE TABLE tx_def_prof: %v", err)
		}
		if err := txDef.Commit(); err != nil {
			t.Fatalf("commit txDef: %v", err)
		}
		if ddl := showCreateTableDDL(t, colDB, "tx_def_prof"); !strings.Contains(ddl, "compression_profile = 'read_latency'") {
			t.Fatalf("tx_def_prof SHOW CREATE TABLE = %q, want read_latency from connector default", ddl)
		}
		if sidecarCol, sErr := colMgr.OpenCollection("_treedb_sql_compression_profiles"); sErr != nil {
			t.Fatalf("expected sidecar collection after tx commit: %v", sErr)
		} else if raw, gErr := sidecarCol.Get([]byte("tx_def_prof")); gErr != nil || !strings.Contains(string(raw), "read_latency") {
			t.Fatalf("tx_def_prof sidecar = %q err=%v, want read_latency", raw, gErr)
		}
	})

	t.Run("native_compact_fallback_returns_unsupported", func(t *testing.T) {
		opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
		opts.MemtableMode = "cow_btree"
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		database, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("treedb.Open: %v", err)
		}
		defer func() { _ = database.Close() }()
		handle, err := database.NativeSemanticBackend()
		if err != nil {
			t.Fatalf("NativeSemanticBackend: %v", err)
		}
		mgr := collections.NewCollectionManager(handle)
		defer func() { _ = mgr.Close() }()
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()
		if _, err := db.Exec(`CREATE TABLE native_doc (id BIGINT, tag TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
			t.Fatalf("CREATE TABLE native_doc: %v", err)
		}
		if _, err := db.Exec(`COMPACT TABLE native_doc`); !errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
			t.Fatalf("COMPACT TABLE native_doc err = %v, want ErrNativeSemanticUnsupported", err)
		}
	})
}
