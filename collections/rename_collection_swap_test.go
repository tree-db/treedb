package collections

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
)

func openSwapTestManager(t *testing.T, legacy bool) (*CollectionManager, string, func()) {
	t.Helper()
	dir := t.TempDir()
	if legacy {
		d, err := backenddb.Open(backenddb.Options{
			Dir:                    dir,
			Durability:             backenddb.DurabilityDurable,
			DisableBackgroundPrune: true,
		})
		if err != nil {
			t.Fatalf("backenddb.Open: %v", err)
		}
		mgr := NewCollectionManager(d)
		return mgr, dir, func() {
			_ = mgr.Close()
			_ = d.Close()
		}
	}
	d, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileCommandWALRelaxed, dir))
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	backend, err := d.NativeSemanticBackend()
	if err != nil {
		_ = d.Close()
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	return mgr, dir, func() {
		_ = mgr.Close()
		_ = d.Close()
	}
}

// Finding #1: native schema identity must survive unchanged catalog reimport
// while still rejecting a real concurrent schema change (e.g. CreateIndex).
func TestRenameAndSwap_NativeCatalogReimportSchemaFingerprint(t *testing.T) {
	t.Run("unchanged_reimport_succeeds_for_rename_and_swap", func(t *testing.T) {
		mgr, _, cleanup := openSwapTestManager(t, false)
		defer cleanup()

		meta := &CollectionMeta{
			Name:    "docs_reimport_ok",
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}
		if _, err := mgr.CreateCollection(meta); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection(meta.Name)
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if _, err := col.Insert([]byte("k1"), []byte(`{"id":1,"name":"seed"}`)); err != nil {
			t.Fatalf("Insert: %v", err)
		}

		tx, err := mgr.BeginTransaction()
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		defer func() { _ = tx.Abort() }()
		if _, err := tx.Get(meta.Name, []byte("k1")); err != nil {
			t.Fatalf("tx.Get: %v", err)
		}

		// Force importNativeJSONCatalog (fresh nativeSchemaState allocation) on
		// renameCollectionOnce / swapCollectionsOnce.
		testForceNativeCatalogReimport.Store(true)
		defer testForceNativeCatalogReimport.Store(false)

		if err := mgr.RenameCollectionIfTxFresh(tx, meta.Name, "docs_reimport_bak", false, true); err != nil {
			t.Fatalf("RenameCollectionIfTxFresh with unchanged reimport failed: %v", err)
		}

		// Restore and also verify SwapCollectionsIfTxFresh under forced reimport.
		if err := mgr.RenameCollection("docs_reimport_bak", meta.Name, false); err != nil {
			t.Fatalf("restore rename: %v", err)
		}
		tx2, err := mgr.BeginTransaction()
		if err != nil {
			t.Fatalf("BeginTransaction 2: %v", err)
		}
		defer func() { _ = tx2.Abort() }()
		if _, err := tx2.Get(meta.Name, []byte("k1")); err != nil {
			t.Fatalf("tx2.Get: %v", err)
		}
		replMeta := &CollectionMeta{
			Name:    "docs_reimport_repl",
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}
		if _, err := mgr.CreateCollection(replMeta); err != nil {
			t.Fatalf("CreateCollection repl: %v", err)
		}
		replCol, err := mgr.OpenCollection(replMeta.Name)
		if err != nil {
			t.Fatalf("OpenCollection repl: %v", err)
		}
		if _, err := replCol.Insert([]byte("k1"), []byte(`{"id":1,"name":"swapped"}`)); err != nil {
			t.Fatalf("repl Insert: %v", err)
		}
		res, err := mgr.SwapCollectionsIfTxFresh(tx2, []CollectionSwapSpec{{
			Target:               meta.Name,
			Replacement:          replMeta.Name,
			Backup:               "docs_reimport_bak2",
			RequireSnapshotFresh: true,
		}})
		if err != nil {
			t.Fatalf("SwapCollectionsIfTxFresh with unchanged reimport failed: %v", err)
		}
		if !res.Published {
			t.Fatalf("expected res.Published=true, got %+v", res)
		}
		liveCol, err := mgr.OpenCollection(meta.Name)
		if err != nil {
			t.Fatalf("OpenCollection swapped: %v", err)
		}
		got, err := liveCol.Get([]byte("k1"))
		if err != nil || !bytes.Contains(got, []byte("swapped")) {
			t.Fatalf("swapped doc = (%q, %v), want swapped", got, err)
		}
	})

	t.Run("concurrent_create_index_rejected_with_reimport", func(t *testing.T) {
		mgr, _, cleanup := openSwapTestManager(t, false)
		defer cleanup()

		meta := &CollectionMeta{
			Name:    "docs_reimport_conflict",
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}
		if _, err := mgr.CreateCollection(meta); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection(meta.Name)
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if _, err := col.Insert([]byte("k1"), []byte(`{"id":1,"name":"seed"}`)); err != nil {
			t.Fatalf("Insert: %v", err)
		}

		tx, err := mgr.BeginTransaction()
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		defer func() { _ = tx.Abort() }()
		if _, err := tx.Get(meta.Name, []byte("k1")); err != nil {
			t.Fatalf("tx.Get: %v", err)
		}

		// Real concurrent schema change via CreateIndex.
		if _, err := col.CreateIndex(IndexDefinition{Name: "idx_name", Field: "name", ValueType: IndexValueString}); err != nil {
			t.Fatalf("CreateIndex: %v", err)
		}

		testForceNativeCatalogReimport.Store(true)
		defer testForceNativeCatalogReimport.Store(false)

		if err := mgr.RenameCollectionIfTxFresh(tx, meta.Name, "docs_reimport_bak", false, true); !errors.Is(err, ErrTxnConflict) {
			t.Fatalf("RenameCollectionIfTxFresh after CreateIndex err=%v, want ErrTxnConflict", err)
		}

		replMeta := &CollectionMeta{
			Name:    "docs_reimport_conflict_repl",
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}
		if _, err := mgr.CreateCollection(replMeta); err != nil {
			t.Fatalf("CreateCollection repl: %v", err)
		}
		res, err := mgr.SwapCollectionsIfTxFresh(tx, []CollectionSwapSpec{{
			Target:               meta.Name,
			Replacement:          replMeta.Name,
			Backup:               "docs_reimport_conflict_bak",
			RequireSnapshotFresh: true,
		}})
		if !errors.Is(err, ErrTxnConflict) {
			t.Fatalf("SwapCollectionsIfTxFresh after CreateIndex err=%v, want ErrTxnConflict", err)
		}
		if res.Published || res.Ambiguous {
			t.Fatalf("expected unpublished result on conflict, got %+v", res)
		}
	})
}

// Finding #2: Reject conditional rename/swap when tx has no source baseline
// (unobserved collection or post-snapshot collection).
func TestRenameAndSwap_RejectInactiveBaseline(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		mode := "native"
		if legacy {
			mode = "legacy"
		}
		t.Run(mode, func(t *testing.T) {
			mgr, _, cleanup := openSwapTestManager(t, legacy)
			defer cleanup()

			meta := &CollectionMeta{
				Name:    "unobserved_src",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}
			if _, err := mgr.CreateCollection(meta); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			replMeta := &CollectionMeta{
				Name:    "unobserved_repl",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}
			if _, err := mgr.CreateCollection(replMeta); err != nil {
				t.Fatalf("CreateCollection repl: %v", err)
			}

			// tx has never observed unobserved_src.
			tx, err := mgr.BeginTransaction()
			if err != nil {
				t.Fatalf("BeginTransaction: %v", err)
			}
			defer func() { _ = tx.Abort() }()

			for _, reqFresh := range []bool{false, true} {
				if err := mgr.RenameCollectionIfTxFresh(tx, meta.Name, "unobserved_bak", false, reqFresh); !errors.Is(err, ErrTxnConflict) {
					t.Fatalf("RenameCollectionIfTxFresh(unobserved, fresh=%v) err=%v, want ErrTxnConflict", reqFresh, err)
				}
				res, err := mgr.SwapCollectionsIfTxFresh(tx, []CollectionSwapSpec{{
					Target:               meta.Name,
					Replacement:          replMeta.Name,
					Backup:               "unobserved_bak",
					RequireSnapshotFresh: reqFresh,
				}})
				if !errors.Is(err, ErrTxnConflict) {
					t.Fatalf("SwapCollectionsIfTxFresh(unobserved, fresh=%v) err=%v, want ErrTxnConflict", reqFresh, err)
				}
				if res.Published || res.Ambiguous {
					t.Fatalf("unexpected swap result: %+v", res)
				}
			}

			// Collection created AFTER tx snapshot was captured.
			postMeta := &CollectionMeta{
				Name:    "post_snap_src",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}
			if _, err := mgr.CreateCollection(postMeta); err != nil {
				t.Fatalf("CreateCollection post: %v", err)
			}
			if err := mgr.RenameCollectionIfTxFresh(tx, postMeta.Name, "post_snap_bak", false, false); !errors.Is(err, ErrTxnConflict) {
				t.Fatalf("RenameCollectionIfTxFresh(post-snapshot) err=%v, want ErrTxnConflict", err)
			}
			if _, err := mgr.SwapCollectionsIfTxFresh(tx, []CollectionSwapSpec{{
				Target:               postMeta.Name,
				Replacement:          replMeta.Name,
				Backup:               "post_snap_bak",
				RequireSnapshotFresh: false,
			}}); !errors.Is(err, ErrTxnConflict) {
				t.Fatalf("SwapCollectionsIfTxFresh(post-snapshot) err=%v, want ErrTxnConflict", err)
			}

			// Verify original collections remain intact.
			if _, err := mgr.OpenCollection(meta.Name); err != nil {
				t.Fatalf("unobserved_src missing: %v", err)
			}
			if _, err := mgr.OpenCollection(postMeta.Name); err != nil {
				t.Fatalf("post_snap_src missing: %v", err)
			}
		})
	}
}

// Finding #3: Reject conditional rename/swap using a transaction from another
// database even when collection names and incarnation numbers match.
func TestRenameAndSwap_RejectCrossDatabaseTransaction(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		mode := "native"
		if legacy {
			mode = "legacy"
		}
		t.Run(mode, func(t *testing.T) {
			mgr1, _, cleanup1 := openSwapTestManager(t, legacy)
			defer cleanup1()
			mgr2, _, cleanup2 := openSwapTestManager(t, legacy)
			defer cleanup2()

			meta := &CollectionMeta{
				Name:    "shared_name",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}
			if _, err := mgr1.CreateCollection(meta); err != nil {
				t.Fatalf("db1 CreateCollection: %v", err)
			}
			if _, err := mgr2.CreateCollection(meta); err != nil {
				t.Fatalf("db2 CreateCollection: %v", err)
			}
			col1, err := mgr1.OpenCollection(meta.Name)
			if err != nil {
				t.Fatalf("db1 OpenCollection: %v", err)
			}
			col2, err := mgr2.OpenCollection(meta.Name)
			if err != nil {
				t.Fatalf("db2 OpenCollection: %v", err)
			}
			if _, err := col1.Insert([]byte("k1"), []byte(`{"id":1,"db":"db1"}`)); err != nil {
				t.Fatalf("db1 Insert: %v", err)
			}
			if _, err := col2.Insert([]byte("k1"), []byte(`{"id":1,"db":"db2"}`)); err != nil {
				t.Fatalf("db2 Insert: %v", err)
			}

			// Confirm both native DBs actually have matching incarnation numbers!
			if !legacy {
				r1, err := mgr1.nativeJSON.Capture(meta.Name)
				if err != nil {
					t.Fatalf("db1 Capture: %v", err)
				}
				inc1 := r1.collection.incarnation
				_ = r1.Close()
				r2, err := mgr2.nativeJSON.Capture(meta.Name)
				if err != nil {
					t.Fatalf("db2 Capture: %v", err)
				}
				inc2 := r2.collection.incarnation
				_ = r2.Close()
				if inc1 != inc2 {
					t.Fatalf("test setup expected matching incarnations, got db1=%d db2=%d", inc1, inc2)
				}
			}

			tx1, err := mgr1.BeginTransaction()
			if err != nil {
				t.Fatalf("db1 BeginTransaction: %v", err)
			}
			defer func() { _ = tx1.Abort() }()
			if _, err := tx1.Get(meta.Name, []byte("k1")); err != nil {
				t.Fatalf("tx1.Get: %v", err)
			}

			if _, err := mgr2.CreateCollection(&CollectionMeta{
				Name:    "db2_repl",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("db2 CreateCollection repl: %v", err)
			}

			// Passing DB1's tx to DB2 MUST fail with ErrTxnConflict.
			for _, reqFresh := range []bool{false, true} {
				if err := mgr2.RenameCollectionIfTxFresh(tx1, meta.Name, "db2_bak", false, reqFresh); !errors.Is(err, ErrTxnConflict) {
					t.Fatalf("cross-db RenameCollectionIfTxFresh(fresh=%v) err=%v, want ErrTxnConflict", reqFresh, err)
				}
				res, err := mgr2.SwapCollectionsIfTxFresh(tx1, []CollectionSwapSpec{{
					Target:               meta.Name,
					Replacement:          "db2_repl",
					Backup:               "db2_bak",
					RequireSnapshotFresh: reqFresh,
				}})
				if !errors.Is(err, ErrTxnConflict) {
					t.Fatalf("cross-db SwapCollectionsIfTxFresh(fresh=%v) err=%v, want ErrTxnConflict", reqFresh, err)
				}
				if res.Published || res.Ambiguous {
					t.Fatalf("unexpected cross-db swap result: %+v", res)
				}
			}

			// Verify DB2's collection and document are untouched.
			got2, err := col2.Get([]byte("k1"))
			if err != nil || !bytes.Contains(got2, []byte("db2")) {
				t.Fatalf("db2 collection modified: got=(%q, %v)", got2, err)
			}
			if _, err := mgr2.OpenCollection("db2_bak"); !errors.Is(err, ErrCollectionNotFound) {
				t.Fatalf("unexpected db2_bak exists: err=%v", err)
			}
		})
	}
}

// Finding #4: Live incarnation / live handle fallback must NEVER be treated as
// proof of snapshot membership for CollectionExistsInTx, StageDropCollection,
// StageAlterMeta, RenameCollectionIfTxFresh, or SwapCollectionsIfTxFresh.
func TestTxSnapshotMembership_LiveHandleFallbackCannotAuthorizeDDL(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		mode := "native"
		if legacy {
			mode = "legacy"
		}
		t.Run(mode, func(t *testing.T) {
			mgr, _, cleanup := openSwapTestManager(t, legacy)
			defer cleanup()

			// Begin tx BEFORE target collection exists.
			tx, err := mgr.BeginTransaction()
			if err != nil {
				t.Fatalf("BeginTransaction: %v", err)
			}
			defer func() { _ = tx.Abort() }()

			// Another writer creates and populates the collection AFTER tx snapshot.
			meta := &CollectionMeta{
				Name:    "late_created",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}
			if _, err := mgr.CreateCollection(meta); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection(meta.Name)
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			if _, err := col.Insert([]byte("k1"), []byte(`{"id":1,"owner":"concurrent_writer"}`)); err != nil {
				t.Fatalf("Insert: %v", err)
			}

			// 1. CollectionExistsInTx must report false (not in tx snapshot).
			exists, err := tx.CollectionExistsInTx(meta.Name)
			if err != nil {
				t.Fatalf("CollectionExistsInTx: %v", err)
			}
			if exists {
				t.Fatalf("CollectionExistsInTx(%q) = true, want false for post-snapshot collection", meta.Name)
			}

			// 2. Direct StageDropCollection / StageAlterMeta / StageIndexMeta must fail with ErrTxnConflict.
			if err := tx.StageDropCollection(meta.Name); !errors.Is(err, ErrTxnConflict) {
				t.Fatalf("StageDropCollection(post-snapshot) err=%v, want ErrTxnConflict", err)
			}
			if err := tx.StageAlterMeta(meta.Name, *meta); !errors.Is(err, ErrTxnConflict) {
				t.Fatalf("StageAlterMeta(post-snapshot) err=%v, want ErrTxnConflict", err)
			}
			if err := tx.StageIndexMeta(meta.Name, *meta); !errors.Is(err, ErrTxnConflict) {
				t.Fatalf("StageIndexMeta(post-snapshot) err=%v, want ErrTxnConflict", err)
			}

			// 3. Even after tx.Get triggers ensureCollectionLocked (which binds a live
			// handle for DML routing), snapshot membership MUST remain false!
			if _, err := tx.Get(meta.Name, []byte("k1")); err != nil {
				t.Fatalf("tx.Get: %v", err)
			}
			existsAfterGet, err := tx.CollectionExistsInTx(meta.Name)
			if err != nil {
				t.Fatalf("CollectionExistsInTx after Get: %v", err)
			}
			if existsAfterGet {
				t.Fatalf("CollectionExistsInTx after live-handle bind = true, want false")
			}
			if err := tx.StageDropCollection(meta.Name); !errors.Is(err, ErrTxnConflict) {
				t.Fatalf("StageDropCollection after Get err=%v, want ErrTxnConflict", err)
			}
			if err := mgr.RenameCollectionIfTxFresh(tx, meta.Name, "late_bak", false, false); !errors.Is(err, ErrTxnConflict) {
				t.Fatalf("RenameCollectionIfTxFresh(identity-only) after Get err=%v, want ErrTxnConflict", err)
			}
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    "late_repl",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("CreateCollection repl: %v", err)
			}
			if _, err := mgr.SwapCollectionsIfTxFresh(tx, []CollectionSwapSpec{{
				Target:               meta.Name,
				Replacement:          "late_repl",
				Backup:               "late_bak",
				RequireSnapshotFresh: false,
			}}); !errors.Is(err, ErrTxnConflict) {
				t.Fatalf("SwapCollectionsIfTxFresh(identity-only) after Get err=%v, want ErrTxnConflict", err)
			}

			// Verify concurrently created collection and its row remain untouched.
			liveCol, err := mgr.OpenCollection(meta.Name)
			if err != nil {
				t.Fatalf("reopen late_created: %v", err)
			}
			got, err := liveCol.Get([]byte("k1"))
			if err != nil || !bytes.Contains(got, []byte("concurrent_writer")) {
				t.Fatalf("concurrent_writer row corrupted/lost: got=(%q, %v)", got, err)
			}
		})
	}
}

// Finding #5: Atomic swap must not expose a vacated-name window where a direct
// CollectionManager caller can create a collection and have its writes dropped.
func TestSwapCollections_AtomicNoGapConcurrentCreateAndWrite(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		mode := "native"
		if legacy {
			mode = "legacy"
		}
		t.Run(mode, func(t *testing.T) {
			mgr, _, cleanup := openSwapTestManager(t, legacy)
			defer cleanup()

			const targetName = "atomic_swap_target"
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    targetName,
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("CreateCollection target: %v", err)
			}
			c, err := mgr.OpenCollection(targetName)
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			if _, err := c.Insert([]byte("seed"), []byte(`{"v":0}`)); err != nil {
				t.Fatalf("seed insert: %v", err)
			}

			stop := make(chan struct{})
			var createdInGap atomic.Int64
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stop:
						return
					default:
					}
					_, existed, err := mgr.CreateCollectionWithStatus(CollectionMeta{
						Name:    targetName,
						Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
					})
					if err == nil && !existed {
						createdInGap.Add(1)
					}
				}
			}()

			for i := 1; i <= 25; i++ {
				tx, err := mgr.BeginTransaction()
				if err != nil {
					t.Fatalf("BeginTransaction %d: %v", i, err)
				}
				if _, err := tx.Get(targetName, []byte("seed")); err != nil {
					_ = tx.Abort()
					t.Fatalf("tx.Get %d: %v", i, err)
				}
				replName := fmt.Sprintf("__swap_repl_%d", i)
				bakName := fmt.Sprintf("__swap_bak_%d", i)
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    replName,
					Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
				}); err != nil {
					_ = tx.Abort()
					t.Fatalf("CreateCollection repl %d: %v", i, err)
				}
				replCol, err := mgr.OpenCollection(replName)
				if err != nil {
					_ = tx.Abort()
					t.Fatalf("OpenCollection repl %d: %v", i, err)
				}
				if _, err := replCol.Insert([]byte("seed"), []byte(fmt.Sprintf(`{"v":%d}`, i))); err != nil {
					_ = tx.Abort()
					t.Fatalf("repl insert %d: %v", i, err)
				}
				res, err := mgr.SwapCollectionsIfTxFresh(tx, []CollectionSwapSpec{{
					Target:               targetName,
					Replacement:          replName,
					Backup:               bakName,
					RequireSnapshotFresh: true,
				}})
				_ = tx.Abort()
				if err != nil {
					t.Fatalf("SwapCollectionsIfTxFresh %d: %v", i, err)
				}
				if !res.Published {
					t.Fatalf("expected res.Published=true on iter %d", i)
				}
				_, _ = mgr.DropCollection(bakName)
			}
			close(stop)
			wg.Wait()

			if got := createdInGap.Load(); got != 0 {
				t.Fatalf("direct CreateCollectionWithStatus observed vacated target gap %d times, want 0", got)
			}
		})
	}
}

// Finding #6: Multi-table SwapCollectionsIfTxFresh validates ALL tables inside
// one storage publication boundary; when table 2 conflicts, table 1 is NEVER
// published and neither table is modified.
func TestSwapCollections_MultiTableConflictPreservesFirstTable(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		mode := "native"
		if legacy {
			mode = "legacy"
		}
		t.Run(mode, func(t *testing.T) {
			mgr, _, cleanup := openSwapTestManager(t, legacy)
			defer cleanup()

			for _, name := range []string{"tbl1", "tbl2", "repl1", "repl2"} {
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    name,
					Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
				}); err != nil {
					t.Fatalf("CreateCollection %s: %v", name, err)
				}
			}
			c1, _ := mgr.OpenCollection("tbl1")
			c2, _ := mgr.OpenCollection("tbl2")
			r1, _ := mgr.OpenCollection("repl1")
			r2, _ := mgr.OpenCollection("repl2")
			if _, err := c1.Insert([]byte("k1"), []byte(`{"id":1,"src":"orig1"}`)); err != nil {
				t.Fatalf("c1 seed: %v", err)
			}
			if _, err := c2.Insert([]byte("k1"), []byte(`{"id":1,"src":"orig2"}`)); err != nil {
				t.Fatalf("c2 seed: %v", err)
			}
			if _, err := r1.Insert([]byte("k1"), []byte(`{"id":1,"src":"repl1"}`)); err != nil {
				t.Fatalf("r1 seed: %v", err)
			}
			if _, err := r2.Insert([]byte("k1"), []byte(`{"id":1,"src":"repl2"}`)); err != nil {
				t.Fatalf("r2 seed: %v", err)
			}

			tx, err := mgr.BeginTransaction()
			if err != nil {
				t.Fatalf("BeginTransaction: %v", err)
			}
			defer func() { _ = tx.Abort() }()
			if _, err := tx.Get("tbl1", []byte("k1")); err != nil {
				t.Fatalf("tx.Get tbl1: %v", err)
			}
			if _, err := tx.Get("tbl2", []byte("k1")); err != nil {
				t.Fatalf("tx.Get tbl2: %v", err)
			}

			// Mutate tbl2 concurrently so the second swap spec conflicts.
			if _, err := c2.Insert([]byte("k2"), []byte(`{"id":2,"src":"direct2"}`)); err != nil {
				t.Fatalf("c2 concurrent insert: %v", err)
			}

			res, err := mgr.SwapCollectionsIfTxFresh(tx, []CollectionSwapSpec{
				{Target: "tbl1", Replacement: "repl1", Backup: "bak1", RequireSnapshotFresh: true},
				{Target: "tbl2", Replacement: "repl2", Backup: "bak2", RequireSnapshotFresh: true},
			})
			if !errors.Is(err, ErrTxnConflict) {
				t.Fatalf("SwapCollectionsIfTxFresh err=%v, want ErrTxnConflict", err)
			}
			if res.Published || res.Ambiguous {
				t.Fatalf("expected unpublished outcome on conflict, got %+v", res)
			}

			// tbl1 must NEVER have been published or moved to bak1.
			if _, err := mgr.OpenCollection("bak1"); !errors.Is(err, ErrCollectionNotFound) {
				t.Fatalf("bak1 should not exist after conflict: err=%v", err)
			}
			if _, err := mgr.OpenCollection("bak2"); !errors.Is(err, ErrCollectionNotFound) {
				t.Fatalf("bak2 should not exist after conflict: err=%v", err)
			}
			got1, err := c1.Get([]byte("k1"))
			if err != nil || !bytes.Contains(got1, []byte("orig1")) {
				t.Fatalf("tbl1 k1 = (%q, %v), want orig1", got1, err)
			}
			got2, err := c2.Get([]byte("k2"))
			if err != nil || !bytes.Contains(got2, []byte("direct2")) {
				t.Fatalf("tbl2 k2 = (%q, %v), want direct2", got2, err)
			}
		})
	}
}

// Finding #7: Post-publication errors must accurately report SwapCollectionsResult
// (Published / Ambiguous) so callers can reconcile the catalog without stranding
// original tables under backup names.
func TestSwapCollections_PostPublicationErrorReportsOutcomeAndReconciles(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		mode := "native"
		if legacy {
			mode = "legacy"
		}
		t.Run(mode, func(t *testing.T) {
			for _, tc := range []struct {
				name      string
				injectRes SwapCollectionsResult
				injectErr error
				wantPub   bool
				wantAmb   bool
			}{
				{
					name:      "published_error",
					injectRes: SwapCollectionsResult{Published: true},
					injectErr: errors.New("simulated post-publish durability error"),
					wantPub:   true,
				},
				{
					name:      "ambiguous_error",
					injectRes: SwapCollectionsResult{Ambiguous: true},
					injectErr: ErrCommitAmbiguous,
					wantAmb:   true,
				},
			} {
				t.Run(tc.name, func(t *testing.T) {
					mgr, _, cleanup := openSwapTestManager(t, legacy)
					defer cleanup()

					if _, err := mgr.CreateCollection(&CollectionMeta{
						Name:    "pub_target",
						Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
					}); err != nil {
						t.Fatalf("CreateCollection target: %v", err)
					}
					if _, err := mgr.CreateCollection(&CollectionMeta{
						Name:    "pub_repl",
						Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
					}); err != nil {
						t.Fatalf("CreateCollection repl: %v", err)
					}
					tCol, _ := mgr.OpenCollection("pub_target")
					rCol, _ := mgr.OpenCollection("pub_repl")
					if _, err := tCol.Insert([]byte("k1"), []byte(`{"state":"orig"}`)); err != nil {
						t.Fatalf("target insert: %v", err)
					}
					if _, err := rCol.Insert([]byte("k1"), []byte(`{"state":"new"}`)); err != nil {
						t.Fatalf("repl insert: %v", err)
					}

					tx, err := mgr.BeginTransaction()
					if err != nil {
						t.Fatalf("BeginTransaction: %v", err)
					}
					defer func() { _ = tx.Abort() }()
					if _, err := tx.Get("pub_target", []byte("k1")); err != nil {
						t.Fatalf("tx.Get: %v", err)
					}

					var fired atomic.Bool
					testSwapAfterPublishErrHook.mu.Lock()
					prev := testSwapAfterPublishErrHook.fn
					testSwapAfterPublishErrHook.fn = func(native bool, swaps []CollectionSwapSpec) (SwapCollectionsResult, error) {
						if fired.CompareAndSwap(false, true) {
							return tc.injectRes, tc.injectErr
						}
						return SwapCollectionsResult{Published: true}, nil
					}
					testSwapAfterPublishErrHook.mu.Unlock()
					defer func() {
						testSwapAfterPublishErrHook.mu.Lock()
						testSwapAfterPublishErrHook.fn = prev
						testSwapAfterPublishErrHook.mu.Unlock()
					}()

					res, err := mgr.SwapCollectionsIfTxFresh(tx, []CollectionSwapSpec{{
						Target:               "pub_target",
						Replacement:          "pub_repl",
						Backup:               "pub_bak",
						RequireSnapshotFresh: true,
					}})
					if !fired.Load() {
						t.Fatalf("expected fault-injection hook to fire")
					}
					if !errors.Is(err, tc.injectErr) {
						t.Fatalf("err = %v, want %v", err, tc.injectErr)
					}
					if res.Published != tc.wantPub || res.Ambiguous != tc.wantAmb {
						t.Fatalf("res = %+v, want Published=%v Ambiguous=%v", res, tc.wantPub, tc.wantAmb)
					}

					// Caller reconciles using SwapCollections (backup -> target).
					restoreRes, restoreErr := mgr.SwapCollections([]CollectionSwapSpec{{
						Target:      "pub_target",
						Replacement: "pub_bak",
					}})
					if restoreErr != nil || !restoreRes.Published {
						t.Fatalf("reconcile SwapCollections failed: res=%+v err=%v", restoreRes, restoreErr)
					}
					liveCol, err := mgr.OpenCollection("pub_target")
					if err != nil {
						t.Fatalf("OpenCollection restored: %v", err)
					}
					got, err := liveCol.Get([]byte("k1"))
					if err != nil || !bytes.Contains(got, []byte("orig")) {
						t.Fatalf("restored doc = (%q, %v), want orig", got, err)
					}
					if _, err := mgr.OpenCollection("pub_bak"); !errors.Is(err, ErrCollectionNotFound) {
						t.Fatalf("pub_bak still exists after reconciliation: %v", err)
					}
				})
			}
		})
	}
}

func TestSwapCollections_CommandWALEncodeDecodeAndReplay(t *testing.T) {
	entries := []commitlog.CatalogSwapCollectionEntry{
		{Target: "t1", Replacement: "r1", Backup: "b1"},
		{Target: "t2", Replacement: "r2", Backup: ""},
	}
	payload, err := commitlog.EncodeCatalogSwapCollectionsPayload(entries)
	if err != nil {
		t.Fatalf("EncodeCatalogSwapCollectionsPayload: %v", err)
	}
	decoded, err := commitlog.DecodeCatalogSwapCollectionsPayload(payload)
	if err != nil {
		t.Fatalf("DecodeCatalogSwapCollectionsPayload: %v", err)
	}
	if len(decoded.Swaps) != 2 || decoded.Swaps[0] != entries[0] || decoded.Swaps[1] != entries[1] {
		t.Fatalf("decoded=%+v, want %+v", decoded.Swaps, entries)
	}
	// Overlapping names must be rejected.
	if _, err := commitlog.EncodeCatalogSwapCollectionsPayload([]commitlog.CatalogSwapCollectionEntry{
		{Target: "t1", Replacement: "r1", Backup: "b1"},
		{Target: "b1", Replacement: "r2", Backup: "b2"},
	}); !errors.Is(err, commitlog.ErrCorrupt) {
		t.Fatalf("overlapping names err=%v, want ErrCorrupt", err)
	}

	// Verify WAL replay via CommandKindCatalogSwapCollections.
	dir := t.TempDir()
	db, err := backenddb.Open(backenddb.Options{
		Dir:                    dir,
		Durability:             backenddb.DurabilityDurable,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("backenddb.Open: %v", err)
	}
	mgr := NewCollectionManager(db)
	for _, name := range []string{"t1", "r1", "t2", "r2"} {
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    name,
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection %s: %v", name, err)
		}
		c, _ := mgr.OpenCollection(name)
		if _, err := c.Insert([]byte("k1"), []byte(fmt.Sprintf(`{"name":%q}`, name))); err != nil {
			t.Fatalf("Insert %s: %v", name, err)
		}
	}
	res, err := mgr.SwapCollections([]CollectionSwapSpec{
		{Target: "t1", Replacement: "r1", Backup: "b1"},
		{Target: "t2", Replacement: "r2"},
	})
	if err != nil || !res.Published {
		t.Fatalf("SwapCollections: res=%+v err=%v", res, err)
	}
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}

	// Reopen and verify persisted state survived cleanly.
	db2, err := backenddb.Open(backenddb.Options{
		Dir:                    dir,
		Durability:             backenddb.DurabilityDurable,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	defer func() { _ = db2.Close() }()
	mgr2 := NewCollectionManager(db2)
	defer func() { _ = mgr2.Close() }()

	checkDoc := func(colName, wantSub string) {
		t.Helper()
		c, err := mgr2.OpenCollection(colName)
		if err != nil {
			t.Fatalf("OpenCollection(%q): %v", colName, err)
		}
		got, err := c.Get([]byte("k1"))
		if err != nil || !strings.Contains(string(got), wantSub) {
			t.Fatalf("%s k1 = (%q, %v), want substring %q", colName, got, err, wantSub)
		}
	}
	checkDoc("t1", `"r1"`)
	checkDoc("b1", `"t1"`)
	checkDoc("t2", `"r2"`)
	for _, gone := range []string{"r1", "r2"} {
		if _, err := mgr2.OpenCollection(gone); !errors.Is(err, ErrCollectionNotFound) {
			t.Fatalf("%s should be gone after swap, err=%v", gone, err)
		}
	}
}

func TestLegacyIdentityOnlyFreshness_RejectsDropAndRecreateBeforeFirstTouch(t *testing.T) {
	// Also verify checkLegacyDomain fails closed when legacyDomain is nil even
	// under identityOnly=true.
	mgrNilCheck, _, cleanupNilCheck := openSwapTestManager(t, true)
	defer cleanupNilCheck()
	if err := (txnCollectionFreshnessExpectation{
		active:            true,
		name:              "missing_domain",
		legacyIncarnation: 1,
		identityOnly:      true,
	}).checkLegacyDomain(mgrNilCheck, "missing_domain"); !errors.Is(err, ErrTxnConflict) {
		t.Fatalf("checkLegacyDomain(nil, identityOnly=true) = %v, want ErrTxnConflict", err)
	}

	t.Run("rename_identity_only_rejects_recreated", func(t *testing.T) {
		mgr, _, cleanup := openSwapTestManager(t, true)
		defer cleanup()

		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    "items",
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection orig: %v", err)
		}
		origCol, err := mgr.OpenCollection("items")
		if err != nil {
			t.Fatalf("OpenCollection orig: %v", err)
		}
		if _, err := origCol.Insert([]byte("k1"), []byte(`{"gen":"orig"}`)); err != nil {
			t.Fatalf("Insert orig: %v", err)
		}

		// Begin tx BEFORE concurrent drop+recreate, and do NOT touch "items" yet.
		tx, err := mgr.BeginTransaction()
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		defer func() { _ = tx.Abort() }()

		// Concurrent session drops and recreates "items" with the same name.
		if dropped, err := mgr.DropCollection("items"); err != nil || !dropped {
			t.Fatalf("DropCollection: dropped=%v err=%v", dropped, err)
		}
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    "items",
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection recreated: %v", err)
		}
		newCol, err := mgr.OpenCollection("items")
		if err != nil {
			t.Fatalf("OpenCollection recreated: %v", err)
		}
		if _, err := newCol.Insert([]byte("k1"), []byte(`{"gen":"recreated"}`)); err != nil {
			t.Fatalf("Insert recreated: %v", err)
		}

		// Now tx first touches "items" (captures old snapshot catalog + incarnation
		// alongside the recreated live write domain).
		got, err := tx.Get("items", []byte("k1"))
		if err != nil {
			t.Fatalf("tx.Get snapshot: %v", err)
		}
		if !bytes.Contains(got, []byte(`"orig"`)) {
			t.Fatalf("tx.Get = %q, want orig", got)
		}

		if err := tx.CheckCollectionUnchanged("items"); !errors.Is(err, ErrTxnConflict) {
			t.Fatalf("CheckCollectionUnchanged after drop+recreate = %v, want ErrTxnConflict", err)
		}
		if err := mgr.RenameCollectionIfTxFresh(tx, "items", "items_bak", false, false); !errors.Is(err, ErrTxnConflict) {
			t.Fatalf("RenameCollectionIfTxFresh(identityOnly) after drop+recreate = %v, want ErrTxnConflict", err)
		}

		// Recreated collection must remain untouched at "items".
		liveCol, err := mgr.OpenCollection("items")
		if err != nil {
			t.Fatalf("OpenCollection items after rejected rename: %v", err)
		}
		liveDoc, err := liveCol.Get([]byte("k1"))
		if err != nil || !bytes.Contains(liveDoc, []byte(`"recreated"`)) {
			t.Fatalf("live items doc = (%q, %v), want recreated", liveDoc, err)
		}
		if _, err := mgr.OpenCollection("items_bak"); !errors.Is(err, ErrCollectionNotFound) {
			t.Fatalf("items_bak should not exist after rejected rename, err=%v", err)
		}
	})

	t.Run("swap_identity_only_rejects_recreated", func(t *testing.T) {
		mgr, _, cleanup := openSwapTestManager(t, true)
		defer cleanup()

		for _, name := range []string{"items", "items_repl"} {
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    name,
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("CreateCollection %s: %v", name, err)
			}
		}
		origCol, _ := mgr.OpenCollection("items")
		replCol, _ := mgr.OpenCollection("items_repl")
		if _, err := origCol.Insert([]byte("k1"), []byte(`{"gen":"orig"}`)); err != nil {
			t.Fatalf("Insert orig: %v", err)
		}
		if _, err := replCol.Insert([]byte("k1"), []byte(`{"gen":"repl"}`)); err != nil {
			t.Fatalf("Insert repl: %v", err)
		}

		// Begin tx BEFORE concurrent drop+recreate, without touching "items".
		tx, err := mgr.BeginTransaction()
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		defer func() { _ = tx.Abort() }()

		if dropped, err := mgr.DropCollection("items"); err != nil || !dropped {
			t.Fatalf("DropCollection: dropped=%v err=%v", dropped, err)
		}
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    "items",
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection recreated: %v", err)
		}
		newCol, _ := mgr.OpenCollection("items")
		if _, err := newCol.Insert([]byte("k1"), []byte(`{"gen":"recreated"}`)); err != nil {
			t.Fatalf("Insert recreated: %v", err)
		}

		// Touch "items" for the first time via StageDropCollection.
		if err := tx.StageDropCollection("items"); err != nil {
			t.Fatalf("StageDropCollection: %v", err)
		}

		res, err := mgr.SwapCollectionsIfTxFresh(tx, []CollectionSwapSpec{{
			Target:               "items",
			Replacement:          "items_repl",
			Backup:               "items_bak",
			RequireSnapshotFresh: false,
		}})
		if !errors.Is(err, ErrTxnConflict) {
			t.Fatalf("SwapCollectionsIfTxFresh(identityOnly) = (%+v, %v), want ErrTxnConflict", res, err)
		}
		if res.Published || res.Ambiguous {
			t.Fatalf("unexpected swap result on conflict: %+v", res)
		}

		// Recreated "items" and staged "items_repl" must remain untouched; no backup created.
		liveCol, err := mgr.OpenCollection("items")
		if err != nil {
			t.Fatalf("OpenCollection items after rejected swap: %v", err)
		}
		liveDoc, err := liveCol.Get([]byte("k1"))
		if err != nil || !bytes.Contains(liveDoc, []byte(`"recreated"`)) {
			t.Fatalf("live items doc = (%q, %v), want recreated", liveDoc, err)
		}
		if _, err := mgr.OpenCollection("items_repl"); err != nil {
			t.Fatalf("items_repl should still exist after rejected swap: %v", err)
		}
		if _, err := mgr.OpenCollection("items_bak"); !errors.Is(err, ErrCollectionNotFound) {
			t.Fatalf("items_bak should not exist after rejected swap, err=%v", err)
		}
	})

	t.Run("identity_only_allows_concurrent_dml_same_incarnation", func(t *testing.T) {
		mgr, _, cleanup := openSwapTestManager(t, true)
		defer cleanup()

		for _, name := range []string{"items", "items_repl"} {
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    name,
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("CreateCollection %s: %v", name, err)
			}
		}
		origCol, _ := mgr.OpenCollection("items")
		replCol, _ := mgr.OpenCollection("items_repl")
		if _, err := origCol.Insert([]byte("k1"), []byte(`{"gen":"v1"}`)); err != nil {
			t.Fatalf("Insert orig: %v", err)
		}
		if _, err := replCol.Insert([]byte("k1"), []byte(`{"gen":"repl"}`)); err != nil {
			t.Fatalf("Insert repl: %v", err)
		}

		tx, err := mgr.BeginTransaction()
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		defer func() { _ = tx.Abort() }()

		// Concurrent DML write on the SAME incarnation before first touch.
		if _, err := origCol.Insert([]byte("k2"), []byte(`{"gen":"v2"}`)); err != nil {
			t.Fatalf("Insert concurrent k2: %v", err)
		}
		if _, err := tx.Get("items", []byte("k1")); err != nil {
			t.Fatalf("tx.Get: %v", err)
		}

		// RequireSnapshotFresh=false (identity-only) must still succeed when
		// the incarnation did not change.
		res, err := mgr.SwapCollectionsIfTxFresh(tx, []CollectionSwapSpec{{
			Target:               "items",
			Replacement:          "items_repl",
			Backup:               "items_bak",
			RequireSnapshotFresh: false,
		}})
		if err != nil || !res.Published {
			t.Fatalf("SwapCollectionsIfTxFresh(identityOnly, same incarnation) = (%+v, %v), want published", res, err)
		}
		liveCol, err := mgr.OpenCollection("items")
		if err != nil {
			t.Fatalf("OpenCollection swapped items: %v", err)
		}
		got, err := liveCol.Get([]byte("k1"))
		if err != nil || !bytes.Contains(got, []byte(`"repl"`)) {
			t.Fatalf("swapped items k1 = (%q, %v), want repl", got, err)
		}
	})
}
