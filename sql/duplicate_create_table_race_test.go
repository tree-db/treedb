package sql

import (
	"context"
	"errors"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
)

func dupTblOpenNativeManager(t *testing.T) (*collections.CollectionManager, func()) {
	t.Helper()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open native owner: %v", err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	return mgr, func() {
		_ = mgr.Close()
		_ = owner.Close()
	}
}

func TestDuplicateCreateTableIncompatibleRace(t *testing.T) {
	mgr, cleanup := dupTblOpenNativeManager(t)
	defer cleanup()

	ctx := context.Background()
	stmt1, err := Parse(`CREATE TABLE race_incompat (id BIGINT PRIMARY KEY, title TEXT)`)
	if err != nil {
		t.Fatalf("Parse stmt1: %v", err)
	}
	stmt2, err := Parse(`CREATE TABLE race_incompat (id BIGINT PRIMARY KEY, body TEXT, extra INT)`)
	if err != nil {
		t.Fatalf("Parse stmt2: %v", err)
	}
	meta1, _, err := buildCreateTableMeta(ctx, mgr, stmt1.(*CreateTableStmt), false)
	if err != nil {
		t.Fatalf("buildCreateTableMeta 1: %v", err)
	}
	meta2, _, err := buildCreateTableMeta(ctx, mgr, stmt2.(*CreateTableStmt), false)
	if err != nil {
		t.Fatalf("buildCreateTableMeta 2: %v", err)
	}

	// Simulate a competing writer that bypasses the SQL table write lock and
	// publishes meta1 between tableExists and CreateCollectionWithStatus.
	if _, existed, err := mgr.CreateCollectionWithStatus(meta1); err != nil || existed {
		t.Fatalf("seed CreateCollectionWithStatus: existed=%v err=%v", existed, err)
	}

	// Confirm the raw manager call really returns wrapped ErrNativeSemanticUnsupported with existed=false.
	if _, existed, rawErr := mgr.CreateCollectionWithStatus(meta2); existed || !errors.Is(rawErr, backenddb.ErrNativeSemanticUnsupported) {
		t.Fatalf("raw CreateCollectionWithStatus: existed=%v err=%v, want existed=false ErrNativeSemanticUnsupported", existed, rawErr)
	}

	// Our helper must classify the incompatible-schema race as existed=true, err=nil
	// so both execCreateTableWithCreatedLocked and commitActiveTxWithDDL Phase 1
	// return SQLSTATE 42P07 (or no-op for IF NOT EXISTS).
	if _, existed, err := createTableCollectionWithStatus(mgr, meta2); err != nil || !existed {
		t.Fatalf("createTableCollectionWithStatus(incompatible): existed=%v err=%v, want existed=true err=nil", existed, err)
	}

	// Non-matching errors and missing-table ErrNativeSemanticUnsupported must not be remapped.
	if isCreateCollectionExistsConflict(mgr, "race_incompat", errors.New("unrelated failure")) {
		t.Fatalf("unrelated error on existing table must not be treated as duplicate-table conflict")
	}
	if isCreateCollectionExistsConflict(mgr, "missing_table", backenddb.ErrNativeSemanticUnsupported) {
		t.Fatalf("ErrNativeSemanticUnsupported for missing table must not be treated as duplicate-table conflict")
	}

	// reservedViewsCollection incompatible schema must not be mapped to existed=true.
	viewsMeta := meta2
	viewsMeta.Name = reservedViewsCollection
	if _, existed, err := mgr.CreateCollectionWithStatus(collections.CollectionMeta{Name: reservedViewsCollection}); err != nil || existed {
		t.Fatalf("seed reservedViewsCollection: existed=%v err=%v", existed, err)
	}
	if _, existed, err := createTableCollectionWithStatus(mgr, viewsMeta); existed || !errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
		t.Fatalf("createTableCollectionWithStatus(reservedViewsCollection): existed=%v err=%v, want existed=false ErrNativeSemanticUnsupported", existed, err)
	}
}
