package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/node"
	"treedb.dev/internal/tree"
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
			Target:                  meta.Name,
			Replacement:             replMeta.Name,
			Backup:                  "docs_reimport_bak2",
			AllowTargetIdentityOnly: false,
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
			Target:                  meta.Name,
			Replacement:             replMeta.Name,
			Backup:                  "docs_reimport_conflict_bak",
			AllowTargetIdentityOnly: false,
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
					Target:                  meta.Name,
					Replacement:             replMeta.Name,
					Backup:                  "unobserved_bak",
					AllowTargetIdentityOnly: !reqFresh,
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
				Target:                  postMeta.Name,
				Replacement:             replMeta.Name,
				Backup:                  "post_snap_bak",
				AllowTargetIdentityOnly: true,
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
					Target:                  meta.Name,
					Replacement:             "db2_repl",
					Backup:                  "db2_bak",
					AllowTargetIdentityOnly: !reqFresh,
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
				Target:                  meta.Name,
				Replacement:             "late_repl",
				Backup:                  "late_bak",
				AllowTargetIdentityOnly: true,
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
					Target:                  targetName,
					Replacement:             replName,
					Backup:                  bakName,
					AllowTargetIdentityOnly: false,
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
				{Target: "tbl1", Replacement: "repl1", Backup: "bak1", AllowTargetIdentityOnly: false},
				{Target: "tbl2", Replacement: "repl2", Backup: "bak2", AllowTargetIdentityOnly: false},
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
						Target:                  "pub_target",
						Replacement:             "pub_repl",
						Backup:                  "pub_bak",
						AllowTargetIdentityOnly: false,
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

	// Verify CommandWAL recovery actually replays an unapplied
	// CommandKindCatalogSwapCollections frame (plus an idempotent repeat frame)
	// and advances AppliedCommandLSN.
	dir := t.TempDir()
	if err := saveCollectionCommandWALFormat(dir); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	t1Meta := CollectionMeta{Name: "t1", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}}
	r1Meta := CollectionMeta{Name: "r1", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}}
	t2Meta := CollectionMeta{Name: "t2", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}}
	r2Meta := CollectionMeta{Name: "r2", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}}

	makeInsert := func(name string) []byte {
		p, err := commitlog.EncodeCollectionInsertBatchByIDPayload(name, []commitlog.CollectionDocument{
			{ID: []byte("k1"), Document: []byte(fmt.Sprintf(`{"name":%q}`, name))},
		})
		if err != nil {
			t.Fatalf("EncodeCollectionInsertBatchByIDPayload(%s): %v", name, err)
		}
		return p
	}
	writeCollectionCommandWALFrame(t, dir, 1, commitlog.CommandKindCatalogCreateCollection, commitlog.PayloadFormatCatalogCreateCollectionV1, catalogCreateCollectionPayload(t, t1Meta))
	writeCollectionCommandWALFrame(t, dir, 2, commitlog.CommandKindCollectionInsertBatchByID, commitlog.PayloadFormatCollectionInsertBatchByIDV1, makeInsert("t1"))
	writeCollectionCommandWALFrame(t, dir, 3, commitlog.CommandKindCatalogCreateCollection, commitlog.PayloadFormatCatalogCreateCollectionV1, catalogCreateCollectionPayload(t, r1Meta))
	writeCollectionCommandWALFrame(t, dir, 4, commitlog.CommandKindCollectionInsertBatchByID, commitlog.PayloadFormatCollectionInsertBatchByIDV1, makeInsert("r1"))
	writeCollectionCommandWALFrame(t, dir, 5, commitlog.CommandKindCatalogCreateCollection, commitlog.PayloadFormatCatalogCreateCollectionV1, catalogCreateCollectionPayload(t, t2Meta))
	writeCollectionCommandWALFrame(t, dir, 6, commitlog.CommandKindCollectionInsertBatchByID, commitlog.PayloadFormatCollectionInsertBatchByIDV1, makeInsert("t2"))
	writeCollectionCommandWALFrame(t, dir, 7, commitlog.CommandKindCatalogCreateCollection, commitlog.PayloadFormatCatalogCreateCollectionV1, catalogCreateCollectionPayload(t, r2Meta))
	writeCollectionCommandWALFrame(t, dir, 8, commitlog.CommandKindCollectionInsertBatchByID, commitlog.PayloadFormatCollectionInsertBatchByIDV1, makeInsert("r2"))
	writeCollectionCommandWALFrame(t, dir, 9, commitlog.CommandKindCatalogSwapCollections, commitlog.PayloadFormatCatalogSwapCollectionsV1, payload)
	// Idempotent replay of a second swap frame when replacements are already
	// moved must still advance AppliedCommandLSN without failing recovery.
	writeCollectionCommandWALFrame(t, dir, 10, commitlog.CommandKindCatalogSwapCollections, commitlog.PayloadFormatCatalogSwapCollectionsV1, payload)

	reopen := openCollectionCommandWALDB(t, dir)
	defer func() { _ = reopen.Close() }()
	if got := reopen.State().AppliedCommandLSN; got != 10 {
		t.Fatalf("AppliedCommandLSN=%d, want 10", got)
	}
	mgr2 := NewCollectionManager(reopen)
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
			t.Fatalf("%s should be gone after swap WAL replay, err=%v", gone, err)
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
			Target:                  "items",
			Replacement:             "items_repl",
			Backup:                  "items_bak",
			AllowTargetIdentityOnly: true,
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
			Target:                  "items",
			Replacement:             "items_repl",
			Backup:                  "items_bak",
			AllowTargetIdentityOnly: true,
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

func TestSwapCollections_AssignedWithoutLogicalInstallIsAmbiguousAndEmitsNoChangeEvents(t *testing.T) {
	mgr, _, cleanup := openSwapTestManager(t, false)
	defer cleanup()

	for _, name := range []string{"amb_t", "amb_r"} {
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    name,
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection %s: %v", name, err)
		}
		c, _ := mgr.OpenCollection(name)
		if _, err := c.Insert([]byte("k1"), []byte(fmt.Sprintf(`{"src":%q}`, name))); err != nil {
			t.Fatalf("Insert %s: %v", name, err)
		}
	}

	watchCtx, cancelWatch := context.WithCancel(context.Background())
	defer cancelWatch()
	cs, err := mgr.Watch(watchCtx, WatchOptions{BufferSize: 16})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = cs.Close() }()

	// Simulate WAL assignment failing before logical installation.
	simErr := errors.New("simulated pre-install WAL assignment failure")
	testNativeSwapWriteHook.mu.Lock()
	prev := testNativeSwapWriteHook.fn
	testNativeSwapWriteHook.fn = func(swaps []CollectionSwapSpec) (backenddb.NativePublicationResult, error, bool) {
		return backenddb.NativePublicationResult{
			Assigned:         true,
			LogicalInstalled: false,
			Uncertain:        true,
		}, simErr, true
	}
	testNativeSwapWriteHook.mu.Unlock()
	defer func() {
		testNativeSwapWriteHook.mu.Lock()
		testNativeSwapWriteHook.fn = prev
		testNativeSwapWriteHook.mu.Unlock()
	}()

	res, err := mgr.SwapCollections([]CollectionSwapSpec{{
		Target:      "amb_t",
		Replacement: "amb_r",
		Backup:      "amb_bak",
	}})
	if !errors.Is(err, simErr) {
		t.Fatalf("err = %v, want %v", err, simErr)
	}
	if res.Published {
		t.Fatalf("Assigned=true, LogicalInstalled=false must NOT report Published=true: %+v", res)
	}
	if !res.Ambiguous {
		t.Fatalf("Assigned=true, LogicalInstalled=false must report Ambiguous=true: %+v", res)
	}
	// No change-stream events should be emitted for an unconfirmed ambiguous swap.
	if ev, ok, evErr := cs.TryNext(); evErr != nil || ok {
		t.Fatalf("unexpected change-stream event on ambiguous pre-install failure: ev=%+v ok=%v err=%v", ev, ok, evErr)
	}
	// RollbackSwappedCollections must be a clean no-op when the swap never installed.
	if rbRes, rbErr := mgr.RollbackSwappedCollections(res.Installed, false); rbErr != nil || rbRes.Published {
		t.Fatalf("RollbackSwappedCollections on uninstalled swap: res=%+v err=%v", rbRes, rbErr)
	}
	origCol, err := mgr.OpenCollection("amb_t")
	if err != nil {
		t.Fatalf("OpenCollection amb_t: %v", err)
	}
	got, err := origCol.Get([]byte("k1"))
	if err != nil || !bytes.Contains(got, []byte(`"amb_t"`)) {
		t.Fatalf("amb_t k1 = (%q, %v), want amb_t", got, err)
	}
}

func TestLegacyFreshness_SecondManagerOnSameDBAllowsUnchangedRenameAndSwap(t *testing.T) {
	mgr1, _, cleanup := openSwapTestManager(t, true)
	defer cleanup()
	mgr2 := NewCollectionManager(mgr1.db)
	defer func() { _ = mgr2.Close() }()

	for _, name := range []string{"shared_a", "shared_b", "shared_b_repl"} {
		if _, err := mgr1.CreateCollection(&CollectionMeta{
			Name:    name,
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection %s: %v", name, err)
		}
		c, _ := mgr1.OpenCollection(name)
		if _, err := c.Insert([]byte("k1"), []byte(fmt.Sprintf(`{"name":%q}`, name))); err != nil {
			t.Fatalf("Insert %s: %v", name, err)
		}
	}

	tx, err := mgr1.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()
	if _, err := tx.Get("shared_a", []byte("k1")); err != nil {
		t.Fatalf("tx.Get shared_a: %v", err)
	}
	if _, err := tx.Get("shared_b", []byte("k1")); err != nil {
		t.Fatalf("tx.Get shared_b: %v", err)
	}

	// Publishing through a second CollectionManager on the same backing DB must
	// validate the legacy write domain against tx's owning manager (mgr1).
	if err := mgr2.RenameCollectionIfTxFresh(tx, "shared_a", "shared_a_renamed", false, true); err != nil {
		t.Fatalf("mgr2.RenameCollectionIfTxFresh unchanged collection failed: %v", err)
	}
	res, err := mgr2.SwapCollectionsIfTxFresh(tx, []CollectionSwapSpec{{
		Target:                  "shared_b",
		Replacement:             "shared_b_repl",
		Backup:                  "shared_b_bak",
		AllowTargetIdentityOnly: false,
	}})
	if err != nil || !res.Published {
		t.Fatalf("mgr2.SwapCollectionsIfTxFresh unchanged collection failed: res=%+v err=%v", res, err)
	}
}

func TestRollbackSwappedCollections_RefusesOverwriteAfterDirectWrite(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		mode := "native"
		if legacy {
			mode = "legacy"
		}
		t.Run(mode, func(t *testing.T) {
			mgr, _, cleanup := openSwapTestManager(t, legacy)
			defer cleanup()

			for _, name := range []string{"rb_t", "rb_r"} {
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    name,
					Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
				}); err != nil {
					t.Fatalf("CreateCollection %s: %v", name, err)
				}
			}
			tCol, _ := mgr.OpenCollection("rb_t")
			rCol, _ := mgr.OpenCollection("rb_r")
			if _, err := tCol.Insert([]byte("k1"), []byte(`{"state":"orig"}`)); err != nil {
				t.Fatalf("insert orig: %v", err)
			}
			if _, err := rCol.Insert([]byte("k1"), []byte(`{"state":"repl"}`)); err != nil {
				t.Fatalf("insert repl: %v", err)
			}

			res, err := mgr.SwapCollections([]CollectionSwapSpec{{
				Target:      "rb_t",
				Replacement: "rb_r",
				Backup:      "rb_bak",
			}})
			if err != nil || !res.Published {
				t.Fatalf("SwapCollections: res=%+v err=%v", res, err)
			}

			// Direct collection writer opens swapped target and writes an
			// acknowledged document before rollback runs.
			liveCol, err := mgr.OpenCollection("rb_t")
			if err != nil {
				t.Fatalf("OpenCollection rb_t: %v", err)
			}
			if _, err := liveCol.Insert([]byte("direct_k2"), []byte(`{"state":"acknowledged_direct_write"}`)); err != nil {
				t.Fatalf("direct insert: %v", err)
			}

			// Conditional rollback must refuse to discard the acknowledged write
			// and must retain the backup collection.
			if _, rbErr := mgr.RollbackSwappedCollections(res.Installed, true); !errors.Is(rbErr, ErrTxnConflict) {
				t.Fatalf("RollbackSwappedCollections after direct write = %v, want ErrTxnConflict", rbErr)
			}
			checkCol, err := mgr.OpenCollection("rb_t")
			if err != nil {
				t.Fatalf("OpenCollection rb_t after refused rollback: %v", err)
			}
			got, err := checkCol.Get([]byte("direct_k2"))
			if err != nil || !bytes.Contains(got, []byte("acknowledged_direct_write")) {
				t.Fatalf("acknowledged direct write was lost: (%q, %v)", got, err)
			}
			if _, err := mgr.OpenCollection("rb_bak"); err != nil {
				t.Fatalf("expected backup rb_bak retained after refused rollback: %v", err)
			}
		})
	}
}

func TestRollbackSwappedCollections_RefusesMutatedOrReboundBackup(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		mode := "native"
		if legacy {
			mode = "legacy"
		}
		t.Run(mode, func(t *testing.T) {
			t.Run("mutated_backup", func(t *testing.T) {
				mgr, _, cleanup := openSwapTestManager(t, legacy)
				defer cleanup()

				for _, name := range []string{"rb_bak_mut_t", "rb_bak_mut_r"} {
					if _, err := mgr.CreateCollection(&CollectionMeta{
						Name:    name,
						Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
					}); err != nil {
						t.Fatalf("CreateCollection %s: %v", name, err)
					}
				}
				tCol, _ := mgr.OpenCollection("rb_bak_mut_t")
				rCol, _ := mgr.OpenCollection("rb_bak_mut_r")
				if _, err := tCol.Insert([]byte("k1"), []byte(`{"state":"orig"}`)); err != nil {
					t.Fatalf("insert orig: %v", err)
				}
				if _, err := rCol.Insert([]byte("k1"), []byte(`{"state":"repl"}`)); err != nil {
					t.Fatalf("insert repl: %v", err)
				}

				res, err := mgr.SwapCollections([]CollectionSwapSpec{{
					Target:      "rb_bak_mut_t",
					Replacement: "rb_bak_mut_r",
					Backup:      "rb_bak_mut_bak",
				}})
				if err != nil || !res.Published {
					t.Fatalf("SwapCollections: res=%+v err=%v", res, err)
				}

				// Mutate the backup collection directly before rollback.
				bakCol, err := mgr.OpenCollection("rb_bak_mut_bak")
				if err != nil {
					t.Fatalf("OpenCollection backup: %v", err)
				}
				if _, err := bakCol.Insert([]byte("k2"), []byte(`{"state":"mutated_backup"}`)); err != nil {
					t.Fatalf("insert backup: %v", err)
				}

				rbRes, rbErr := mgr.RollbackSwappedCollections(res.Installed, true)
				if !errors.Is(rbErr, ErrTxnConflict) {
					t.Fatalf("RollbackSwappedCollections on mutated backup = (%+v, %v), want ErrTxnConflict", rbRes, rbErr)
				}
				if rbRes.Published {
					t.Fatalf("mutated backup rollback must not publish: %+v", rbRes)
				}
				liveCol, err := mgr.OpenCollection("rb_bak_mut_t")
				if err != nil {
					t.Fatalf("OpenCollection target: %v", err)
				}
				got, err := liveCol.Get([]byte("k1"))
				if err != nil || !bytes.Contains(got, []byte(`"repl"`)) {
					t.Fatalf("target unexpectedly overwritten: (%q, %v)", got, err)
				}
			})

			t.Run("rebound_backup", func(t *testing.T) {
				mgr, _, cleanup := openSwapTestManager(t, legacy)
				defer cleanup()

				for _, name := range []string{"rb_bak_reb_t", "rb_bak_reb_r"} {
					if _, err := mgr.CreateCollection(&CollectionMeta{
						Name:    name,
						Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
					}); err != nil {
						t.Fatalf("CreateCollection %s: %v", name, err)
					}
				}
				tCol, _ := mgr.OpenCollection("rb_bak_reb_t")
				rCol, _ := mgr.OpenCollection("rb_bak_reb_r")
				if _, err := tCol.Insert([]byte("k1"), []byte(`{"state":"orig"}`)); err != nil {
					t.Fatalf("insert orig: %v", err)
				}
				if _, err := rCol.Insert([]byte("k1"), []byte(`{"state":"repl"}`)); err != nil {
					t.Fatalf("insert repl: %v", err)
				}

				res, err := mgr.SwapCollections([]CollectionSwapSpec{{
					Target:      "rb_bak_reb_t",
					Replacement: "rb_bak_reb_r",
					Backup:      "rb_bak_reb_bak",
				}})
				if err != nil || !res.Published {
					t.Fatalf("SwapCollections: res=%+v err=%v", res, err)
				}

				// Drop and recreate backup under the same name (different incarnation).
				if dropped, err := mgr.DropCollection("rb_bak_reb_bak"); err != nil || !dropped {
					t.Fatalf("DropCollection backup: dropped=%v err=%v", dropped, err)
				}
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    "rb_bak_reb_bak",
					Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
				}); err != nil {
					t.Fatalf("recreate backup: %v", err)
				}
				reboundCol, _ := mgr.OpenCollection("rb_bak_reb_bak")
				if _, err := reboundCol.Insert([]byte("k1"), []byte(`{"state":"rebound_impostor"}`)); err != nil {
					t.Fatalf("insert rebound: %v", err)
				}

				rbRes, rbErr := mgr.RollbackSwappedCollections(res.Installed, true)
				if !errors.Is(rbErr, ErrTxnConflict) {
					t.Fatalf("RollbackSwappedCollections on rebound backup = (%+v, %v), want ErrTxnConflict", rbRes, rbErr)
				}
				if rbRes.Published {
					t.Fatalf("rebound backup rollback must not publish: %+v", rbRes)
				}
				liveCol, err := mgr.OpenCollection("rb_bak_reb_t")
				if err != nil {
					t.Fatalf("OpenCollection target: %v", err)
				}
				got, err := liveCol.Get([]byte("k1"))
				if err != nil || !bytes.Contains(got, []byte(`"repl"`)) {
					t.Fatalf("target unexpectedly replaced by rebound impostor: (%q, %v)", got, err)
				}
			})
		})
	}
}

func TestRollbackSwappedCollections_ZeroBackupsRefusesWhenPublishedOrInstalled(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		mode := "native"
		if legacy {
			mode = "legacy"
		}
		t.Run(mode, func(t *testing.T) {
			mgr, _, cleanup := openSwapTestManager(t, legacy)
			defer cleanup()

			for _, name := range []string{"rb_zero_t", "rb_zero_r"} {
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    name,
					Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
				}); err != nil {
					t.Fatalf("CreateCollection %s: %v", name, err)
				}
			}
			res, err := mgr.SwapCollections([]CollectionSwapSpec{{
				Target:      "rb_zero_t",
				Replacement: "rb_zero_r",
				Backup:      "rb_zero_bak",
			}})
			if err != nil || !res.Published {
				t.Fatalf("SwapCollections: res=%+v err=%v", res, err)
			}
			// Remove the backup externally.
			if dropped, err := mgr.DropCollection("rb_zero_bak"); err != nil || !dropped {
				t.Fatalf("DropCollection backup: dropped=%v err=%v", dropped, err)
			}

			// Both forwardPublished=true AND forwardPublished=false (since Target
			// actually reflects the installed swap!) MUST fail with ErrTxnConflict.
			if _, rbErr := mgr.RollbackSwappedCollections(res.Installed, true); !errors.Is(rbErr, ErrTxnConflict) {
				t.Fatalf("RollbackSwappedCollections(0 backups, forwardPublished=true) = %v, want ErrTxnConflict", rbErr)
			}
			if _, rbErr := mgr.RollbackSwappedCollections(res.Installed, false); !errors.Is(rbErr, ErrTxnConflict) {
				t.Fatalf("RollbackSwappedCollections(0 backups, forwardPublished=false, installed) = %v, want ErrTxnConflict", rbErr)
			}
		})
	}
}

func TestRollbackSwappedCollections_PreservesPublishedOutcomeOnDurabilityError(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		mode := "native"
		if legacy {
			mode = "legacy"
		}
		t.Run(mode, func(t *testing.T) {
			mgr, _, cleanup := openSwapTestManager(t, legacy)
			defer cleanup()

			for _, name := range []string{"rb_dur_t", "rb_dur_r"} {
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    name,
					Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
				}); err != nil {
					t.Fatalf("CreateCollection %s: %v", name, err)
				}
			}
			tCol, _ := mgr.OpenCollection("rb_dur_t")
			rCol, _ := mgr.OpenCollection("rb_dur_r")
			if _, err := tCol.Insert([]byte("k1"), []byte(`{"state":"orig"}`)); err != nil {
				t.Fatalf("insert orig: %v", err)
			}
			if _, err := rCol.Insert([]byte("k1"), []byte(`{"state":"repl"}`)); err != nil {
				t.Fatalf("insert repl: %v", err)
			}

			res, err := mgr.SwapCollections([]CollectionSwapSpec{{
				Target:      "rb_dur_t",
				Replacement: "rb_dur_r",
				Backup:      "rb_dur_bak",
			}})
			if err != nil || !res.Published {
				t.Fatalf("SwapCollections: res=%+v err=%v", res, err)
			}

			simErr := errors.New("simulated reverse swap post-publish durability error")
			var fired atomic.Bool
			testSwapAfterPublishErrHook.mu.Lock()
			prev := testSwapAfterPublishErrHook.fn
			testSwapAfterPublishErrHook.fn = func(native bool, swaps []CollectionSwapSpec) (SwapCollectionsResult, error) {
				if fired.CompareAndSwap(false, true) {
					return SwapCollectionsResult{Published: true}, simErr
				}
				return SwapCollectionsResult{Published: true}, nil
			}
			testSwapAfterPublishErrHook.mu.Unlock()
			defer func() {
				testSwapAfterPublishErrHook.mu.Lock()
				testSwapAfterPublishErrHook.fn = prev
				testSwapAfterPublishErrHook.mu.Unlock()
			}()

			rbRes, rbErr := mgr.RollbackSwappedCollections(res.Installed, true)
			if !fired.Load() {
				t.Fatalf("expected fault hook to fire on reverse swap")
			}
			if !errors.Is(rbErr, simErr) {
				t.Fatalf("rbErr = %v, want %v", rbErr, simErr)
			}
			if !rbRes.Published {
				t.Fatalf("expected rbRes.Published=true to be preserved, got %+v", rbRes)
			}
			// Original data was restored and backup consumed.
			liveCol, err := mgr.OpenCollection("rb_dur_t")
			if err != nil {
				t.Fatalf("OpenCollection restored target: %v", err)
			}
			got, err := liveCol.Get([]byte("k1"))
			if err != nil || !bytes.Contains(got, []byte(`"orig"`)) {
				t.Fatalf("restored target doc = (%q, %v), want orig", got, err)
			}
			if _, err := mgr.OpenCollection("rb_dur_bak"); !errors.Is(err, ErrCollectionNotFound) {
				t.Fatalf("expected backup consumed after published reverse swap, err=%v", err)
			}
		})
	}
}

func TestDropCollectionIfIncarnation_RefusesReboundCollection(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		mode := "native"
		if legacy {
			mode = "legacy"
		}
		t.Run(mode, func(t *testing.T) {
			mgr, _, cleanup := openSwapTestManager(t, legacy)
			defer cleanup()

			for _, name := range []string{"drop_inc_t", "drop_inc_r"} {
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    name,
					Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
				}); err != nil {
					t.Fatalf("CreateCollection %s: %v", name, err)
				}
			}
			res, err := mgr.SwapCollections([]CollectionSwapSpec{{
				Target:      "drop_inc_t",
				Replacement: "drop_inc_r",
				Backup:      "drop_inc_bak",
			}})
			if err != nil || !res.Published || len(res.Installed) != 1 {
				t.Fatalf("SwapCollections: res=%+v err=%v", res, err)
			}
			bakInc := res.Installed[0].BackupIncarnation()
			if bakInc == 0 {
				t.Fatalf("expected non-zero BackupIncarnation, got 0")
			}

			// Rebind backup name to a brand new collection incarnation.
			if dropped, err := mgr.DropCollection("drop_inc_bak"); err != nil || !dropped {
				t.Fatalf("DropCollection: dropped=%v err=%v", dropped, err)
			}
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    "drop_inc_bak",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("recreate drop_inc_bak: %v", err)
			}
			rebound, _ := mgr.OpenCollection("drop_inc_bak")
			if _, err := rebound.Insert([]byte("k1"), []byte(`{"owner":"new_incarnation"}`)); err != nil {
				t.Fatalf("insert rebound: %v", err)
			}

			// DropCollectionIfIncarnation with stale bakInc must refuse!
			dropped, dropErr := mgr.DropCollectionIfIncarnation("drop_inc_bak", bakInc)
			if dropped || !errors.Is(dropErr, ErrTxnConflict) {
				t.Fatalf("DropCollectionIfIncarnation(stale) = (%v, %v), want (false, ErrTxnConflict)", dropped, dropErr)
			}
			// Rebound collection must still exist with its data intact.
			checkCol, err := mgr.OpenCollection("drop_inc_bak")
			if err != nil {
				t.Fatalf("rebound collection missing after refused drop: %v", err)
			}
			got, err := checkCol.Get([]byte("k1"))
			if err != nil || !bytes.Contains(got, []byte("new_incarnation")) {
				t.Fatalf("rebound doc = (%q, %v), want new_incarnation", got, err)
			}
		})
	}
}

func TestCommitWithCollectionSwaps_TemplateV1DMLChangeEventsAndLateWatcher(t *testing.T) {
	mgr, _, cleanup := openSwapTestManager(t, false)
	defer cleanup()

	for _, name := range []string{"ddl_target", "ddl_repl"} {
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    name,
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection %s: %v", name, err)
		}
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "tv1_dml",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
	}); err != nil {
		t.Fatalf("CreateCollection tv1_dml: %v", err)
	}

	origCol, err := mgr.OpenCollection("tv1_dml")
	if err != nil {
		t.Fatalf("OpenCollection tv1_dml: %v", err)
	}
	var origEnc TemplateV1Encoder
	oldDoc, err := origEnc.EncodeDocument([]string{"old_only_a", "old_only_b"}, []any{int64(1), "before"})
	if err != nil {
		t.Fatalf("EncodeDocument oldDoc: %v", err)
	}
	if _, err := origCol.InsertBatchWithTemplateV1Encoder([][]byte{[]byte("k1")}, [][]byte{oldDoc}, &origEnc); err != nil {
		t.Fatalf("InsertBatchWithTemplateV1Encoder orig: %v", err)
	}

	// Start with ZERO active watchers so change-stream capture is inactive
	// before commit begins, then register the first watchers inside
	// beforeNativeCommit (immediately before enterChangeStreamCommit and
	// atomic publication). Both watchers must receive the DML update event
	// without losing it or emitting an invalidation/rename on tv1_dml.
	tx, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	if _, err := tx.Get("ddl_target", []byte("probe")); err != nil {
		t.Fatalf("tx.Get ddl_target: %v", err)
	}
	var newEnc TemplateV1Encoder
	newDoc, err := newEnc.EncodeDocument([]string{"new_only_x", "new_only_y"}, []any{"after", int64(2)})
	if err != nil {
		t.Fatalf("EncodeDocument newDoc: %v", err)
	}
	if matched, modified, err := tx.Update("tv1_dml", []byte("k1"), func(current []byte) ([]byte, bool, error) {
		return newDoc, true, nil
	}); err != nil || !matched || !modified {
		t.Fatalf("tx.Update: matched=%v modified=%v err=%v", matched, modified, err)
	}

	watchCtx, cancelWatch := context.WithCancel(context.Background())
	defer cancelWatch()
	var (
		csDefault *ChangeStream
		csLookup  *ChangeStream
		watchErr  error
	)
	tx.ensureColdLocked().beforeNativeCommit = func() {
		csDefault, watchErr = mgr.Watch(watchCtx, WatchOptions{
			Collection: "tv1_dml",
			BufferSize: 16,
		})
		if watchErr != nil {
			return
		}
		csLookup, watchErr = mgr.Watch(watchCtx, WatchOptions{
			Collection:   "tv1_dml",
			FullDocument: "updateLookup",
			BufferSize:   16,
		})
	}

	res, err := tx.CommitWithCollectionSwaps(context.Background(), []CollectionSwapSpec{{
		Target:                  "ddl_target",
		Replacement:             "ddl_repl",
		Backup:                  "ddl_bak",
		AllowTargetIdentityOnly: false,
	}})
	if watchErr != nil {
		t.Fatalf("late Watch registration: %v", watchErr)
	}
	if csDefault != nil {
		defer func() { _ = csDefault.Close() }()
	}
	if csLookup != nil {
		defer func() { _ = csLookup.Close() }()
	}
	if err != nil || !res.Published {
		t.Fatalf("CommitWithCollectionSwaps: res=%+v err=%v", res, err)
	}

	evDef, ok, err := csDefault.TryNext()
	if err != nil || !ok {
		t.Fatalf("expected default logical DML Watch event from late watcher, got ok=%v err=%v", ok, err)
	}
	if evDef.OperationType != ChangeOpUpdate {
		t.Fatalf("default op = %q, want %q", evDef.OperationType, ChangeOpUpdate)
	}
	if !bytes.Contains(evDef.PriorDocument, []byte(`"old_only_b"`)) || !bytes.Contains(evDef.PriorDocument, []byte(`"before"`)) {
		t.Fatalf("default PriorDocument not materialized: %q", evDef.PriorDocument)
	}

	ev, ok, err := csLookup.TryNext()
	if err != nil || !ok {
		t.Fatalf("expected updateLookup logical DML Watch event from late watcher, got ok=%v err=%v", ok, err)
	}
	if ev.OperationType != ChangeOpUpdate {
		t.Fatalf("lookup op = %q, want %q", ev.OperationType, ChangeOpUpdate)
	}
	if !bytes.Contains(ev.PriorDocument, []byte(`"old_only_b"`)) || !bytes.Contains(ev.PriorDocument, []byte(`"before"`)) {
		t.Fatalf("lookup PriorDocument not materialized: %q", ev.PriorDocument)
	}
	liveCol, err := mgr.OpenCollection("tv1_dml")
	if err != nil {
		t.Fatalf("OpenCollection tv1_dml: %v", err)
	}
	fullJSON, err := liveCol.StoredDocumentJSON(ev.FullDocument)
	if err != nil {
		t.Fatalf("StoredDocumentJSON(ev.FullDocument): %v", err)
	}
	if !bytes.Contains(fullJSON, []byte(`"new_only_x"`)) || !bytes.Contains(fullJSON, []byte(`"after"`)) {
		t.Fatalf("FullDocument JSON = %q, want new_only_x/after", fullJSON)
	}
}

func TestCommitWithCollectionSwaps_DisjointConcurrentDMLSucceeds(t *testing.T) {
	backends := []struct {
		name   string
		legacy bool
	}{
		{name: "native_json", legacy: false},
		{name: "legacy_json", legacy: true},
	}
	for _, bk := range backends {
		t.Run(bk.name, func(t *testing.T) {
			mgr, _, cleanup := openSwapTestManager(t, bk.legacy)
			defer cleanup()

			for _, name := range []string{"swap_a", "swap_a_repl", "dml_b"} {
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    name,
					Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
				}); err != nil {
					t.Fatalf("CreateCollection %s: %v", name, err)
				}
			}
			aCol, _ := mgr.OpenCollection("swap_a")
			_, _ = aCol.Insert([]byte("a1"), []byte(`{"v":"old_a"}`))
			replCol, _ := mgr.OpenCollection("swap_a_repl")
			_, _ = replCol.Insert([]byte("a1"), []byte(`{"v":"new_a"}`))
			bCol, _ := mgr.OpenCollection("dml_b")
			_, _ = bCol.Insert([]byte("k1"), []byte(`{"v":"orig1"}`))
			_, _ = bCol.Insert([]byte("k2"), []byte(`{"v":"orig2"}`))

			tx, err := mgr.BeginTransaction()
			if err != nil {
				t.Fatalf("BeginTransaction: %v", err)
			}
			defer func() { _ = tx.Abort() }()
			if _, err := tx.Get("swap_a", []byte("a1")); err != nil {
				t.Fatalf("tx.Get swap_a: %v", err)
			}
			if _, err := tx.Replace("dml_b", []byte("k1"), []byte(`{"v":"tx1"}`)); err != nil {
				t.Fatalf("tx.Replace k1: %v", err)
			}

			// Concurrent disjoint write on dml_b (k2) must NOT conflict with
			// CommitWithCollectionSwaps (swap_a + dml_b k1).
			if _, err := bCol.Replace([]byte("k2"), []byte(`{"v":"concurrent2"}`)); err != nil {
				t.Fatalf("direct Replace k2: %v", err)
			}

			res, err := tx.CommitWithCollectionSwaps(context.Background(), []CollectionSwapSpec{{
				Target:                  "swap_a",
				Replacement:             "swap_a_repl",
				Backup:                  "swap_a_bak",
				AllowTargetIdentityOnly: false,
			}})
			if err != nil || !res.Published {
				t.Fatalf("CommitWithCollectionSwaps with disjoint concurrent DML: res=%+v err=%v", res, err)
			}

			aLive, err := mgr.OpenCollection("swap_a")
			if err != nil {
				t.Fatalf("OpenCollection swap_a: %v", err)
			}
			gotA, err := aLive.Get([]byte("a1"))
			if err != nil || !bytes.Contains(gotA, []byte(`"new_a"`)) {
				t.Fatalf("swap_a[a1] = (%q, %v), want new_a", gotA, err)
			}
			gotK1, err := bCol.Get([]byte("k1"))
			if err != nil || !bytes.Contains(gotK1, []byte(`"tx1"`)) {
				t.Fatalf("dml_b[k1] = (%q, %v), want tx1", gotK1, err)
			}
			gotK2, err := bCol.Get([]byte("k2"))
			if err != nil || !bytes.Contains(gotK2, []byte(`"concurrent2"`)) {
				t.Fatalf("dml_b[k2] = (%q, %v), want concurrent2", gotK2, err)
			}
		})
	}
}

func TestCommitWithCollectionSwaps_CommandWALV2ReplayAtomicity(t *testing.T) {
	dir := t.TempDir()
	if err := saveCollectionCommandWALFormat(dir); err != nil {
		t.Fatalf("saveCollectionCommandWALFormat: %v", err)
	}
	tMeta := CollectionMeta{Name: "cw_t", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}}
	rMeta := CollectionMeta{Name: "cw_repl", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}}
	dMeta := CollectionMeta{Name: "cw_dml", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}}

	makeInsert := func(name string, docs []commitlog.CollectionDocument) []byte {
		p, err := commitlog.EncodeCollectionInsertBatchByIDPayload(name, docs)
		if err != nil {
			t.Fatalf("EncodeCollectionInsertBatchByIDPayload(%s): %v", name, err)
		}
		return p
	}
	writeCollectionCommandWALFrame(t, dir, 1, commitlog.CommandKindCatalogCreateCollection, commitlog.PayloadFormatCatalogCreateCollectionV1, catalogCreateCollectionPayload(t, tMeta))
	writeCollectionCommandWALFrame(t, dir, 2, commitlog.CommandKindCollectionInsertBatchByID, commitlog.PayloadFormatCollectionInsertBatchByIDV1, makeInsert("cw_t", []commitlog.CollectionDocument{
		{ID: []byte("id1"), Document: []byte(`{"v":"before_swap"}`)},
	}))
	writeCollectionCommandWALFrame(t, dir, 3, commitlog.CommandKindCatalogCreateCollection, commitlog.PayloadFormatCatalogCreateCollectionV1, catalogCreateCollectionPayload(t, rMeta))
	writeCollectionCommandWALFrame(t, dir, 4, commitlog.CommandKindCollectionInsertBatchByID, commitlog.PayloadFormatCollectionInsertBatchByIDV1, makeInsert("cw_repl", []commitlog.CollectionDocument{
		{ID: []byte("id1"), Document: []byte(`{"v":"after_swap"}`)},
	}))
	writeCollectionCommandWALFrame(t, dir, 5, commitlog.CommandKindCatalogCreateCollection, commitlog.PayloadFormatCatalogCreateCollectionV1, catalogCreateCollectionPayload(t, dMeta))
	writeCollectionCommandWALFrame(t, dir, 6, commitlog.CommandKindCollectionInsertBatchByID, commitlog.PayloadFormatCollectionInsertBatchByIDV1, makeInsert("cw_dml", []commitlog.CollectionDocument{
		{ID: []byte("k1"), Document: []byte(`{"v":"orig_dml"}`)},
		{ID: []byte("k_del"), Document: []byte(`{"v":"to_delete"}`)},
	}))

	payload, err := commitlog.EncodeCatalogSwapCollectionsWithTxnPayload(
		[]commitlog.CatalogSwapCollectionEntry{{
			Target:      "cw_t",
			Replacement: "cw_repl",
			Backup:      "cw_bak",
		}},
		[]commitlog.CollectionTxnBatch{{
			Collection: "cw_dml",
			Puts: []commitlog.CollectionDocument{
				{ID: []byte("k1"), Document: []byte(`{"v":"replayed_dml"}`)},
				{ID: []byte("k2"), Document: []byte(`{"v":"inserted_dml"}`)},
			},
			Deletes: [][]byte{[]byte("k_del")},
		}},
	)
	if err != nil {
		t.Fatalf("EncodeCatalogSwapCollectionsWithTxnPayload: %v", err)
	}
	// Write the combined v2 frame plus an idempotent duplicate frame.
	writeCollectionCommandWALFrame(t, dir, 7, commitlog.CommandKindCatalogSwapCollections, commitlog.PayloadFormatCatalogSwapCollectionsV1, payload)
	writeCollectionCommandWALFrame(t, dir, 8, commitlog.CommandKindCatalogSwapCollections, commitlog.PayloadFormatCatalogSwapCollectionsV1, payload)

	db2 := openCollectionCommandWALDB(t, dir)
	defer func() { _ = db2.Close() }()
	if got := db2.State().AppliedCommandLSN; got != 8 {
		t.Fatalf("AppliedCommandLSN=%d, want 8", got)
	}
	mgr2 := NewCollectionManager(db2)
	defer func() { _ = mgr2.Close() }()

	tLive, err := mgr2.OpenCollection("cw_t")
	if err != nil {
		t.Fatalf("OpenCollection cw_t: %v", err)
	}
	gotT, err := tLive.Get([]byte("id1"))
	if err != nil || !bytes.Contains(gotT, []byte(`"after_swap"`)) {
		t.Fatalf("cw_t[id1] = (%q, %v), want after_swap", gotT, err)
	}
	dLive, err := mgr2.OpenCollection("cw_dml")
	if err != nil {
		t.Fatalf("OpenCollection cw_dml: %v", err)
	}
	gotK1, err := dLive.Get([]byte("k1"))
	if err != nil || !bytes.Contains(gotK1, []byte(`"replayed_dml"`)) {
		t.Fatalf("cw_dml[k1] = (%q, %v), want replayed_dml", gotK1, err)
	}
	gotK2, err := dLive.Get([]byte("k2"))
	if err != nil || !bytes.Contains(gotK2, []byte(`"inserted_dml"`)) {
		t.Fatalf("cw_dml[k2] = (%q, %v), want inserted_dml", gotK2, err)
	}
	if gotDel, err := dLive.Get([]byte("k_del")); err != nil || gotDel != nil {
		t.Fatalf("cw_dml[k_del] = (%q, %v), want (nil, nil)", gotDel, err)
	}
}

func TestCommitWithCollectionSwaps_CommandWALV2ReplayTemplateV1(t *testing.T) {
	dir := t.TempDir()
	if err := saveCollectionCommandWALFormat(dir); err != nil {
		t.Fatalf("saveCollectionCommandWALFormat: %v", err)
	}
	tMeta := CollectionMeta{Name: "cw_tv1_t", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}}
	rMeta := CollectionMeta{Name: "cw_tv1_repl", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}}
	dMeta := CollectionMeta{Name: "cw_tv1_dml", Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1}}

	makeInsert := func(name string, docs []commitlog.CollectionDocument) []byte {
		p, err := commitlog.EncodeCollectionInsertBatchByIDPayload(name, docs)
		if err != nil {
			t.Fatalf("EncodeCollectionInsertBatchByIDPayload(%s): %v", name, err)
		}
		return p
	}
	writeCollectionCommandWALFrame(t, dir, 1, commitlog.CommandKindCatalogCreateCollection, commitlog.PayloadFormatCatalogCreateCollectionV1, catalogCreateCollectionPayload(t, tMeta))
	writeCollectionCommandWALFrame(t, dir, 2, commitlog.CommandKindCollectionInsertBatchByID, commitlog.PayloadFormatCollectionInsertBatchByIDV1, makeInsert("cw_tv1_t", []commitlog.CollectionDocument{
		{ID: []byte("id1"), Document: []byte(`{"v":"before_swap"}`)},
	}))
	writeCollectionCommandWALFrame(t, dir, 3, commitlog.CommandKindCatalogCreateCollection, commitlog.PayloadFormatCatalogCreateCollectionV1, catalogCreateCollectionPayload(t, rMeta))
	writeCollectionCommandWALFrame(t, dir, 4, commitlog.CommandKindCollectionInsertBatchByID, commitlog.PayloadFormatCollectionInsertBatchByIDV1, makeInsert("cw_tv1_repl", []commitlog.CollectionDocument{
		{ID: []byte("id1"), Document: []byte(`{"v":"after_swap"}`)},
	}))
	var initEnc TemplateV1Encoder
	initK1, err := initEnc.EncodeDocument([]string{"kind", "n"}, []any{"orig", int64(1)})
	if err != nil {
		t.Fatalf("EncodeDocument initK1: %v", err)
	}
	initKDel, err := initEnc.EncodeDocument([]string{"kind", "n"}, []any{"drop", int64(2)})
	if err != nil {
		t.Fatalf("EncodeDocument initKDel: %v", err)
	}
	writeCollectionCommandWALFrame(t, dir, 5, commitlog.CommandKindCatalogCreateCollection, commitlog.PayloadFormatCatalogCreateCollectionV1, catalogCreateCollectionPayload(t, dMeta))
	writeCollectionCommandWALFrame(t, dir, 6, commitlog.CommandKindCollectionInsertBatchByID, commitlog.PayloadFormatCollectionInsertBatchByIDV1, makeInsert("cw_tv1_dml", []commitlog.CollectionDocument{
		{ID: []byte("k1"), Document: initK1},
		{ID: []byte("k_del"), Document: initKDel},
	}))

	var txEnc TemplateV1Encoder
	replayedK1, err := txEnc.EncodeDocument([]string{"kind", "n"}, []any{"replayed", int64(10)})
	if err != nil {
		t.Fatalf("EncodeDocument replayedK1: %v", err)
	}
	insertedK2, err := txEnc.EncodeDocument([]string{"kind", "n"}, []any{"inserted", int64(20)})
	if err != nil {
		t.Fatalf("EncodeDocument insertedK2: %v", err)
	}
	payload, err := commitlog.EncodeCatalogSwapCollectionsWithTxnPayload(
		[]commitlog.CatalogSwapCollectionEntry{{
			Target:      "cw_tv1_t",
			Replacement: "cw_tv1_repl",
			Backup:      "cw_tv1_bak",
		}},
		[]commitlog.CollectionTxnBatch{{
			Collection: "cw_tv1_dml",
			Puts: []commitlog.CollectionDocument{
				{ID: []byte("k1"), Document: replayedK1},
				{ID: []byte("k2"), Document: insertedK2},
			},
			Deletes: [][]byte{[]byte("k_del")},
		}},
	)
	if err != nil {
		t.Fatalf("EncodeCatalogSwapCollectionsWithTxnPayload: %v", err)
	}
	// Combined swap + template-v1 batch plus an idempotent duplicate frame.
	writeCollectionCommandWALFrame(t, dir, 7, commitlog.CommandKindCatalogSwapCollections, commitlog.PayloadFormatCatalogSwapCollectionsV1, payload)
	writeCollectionCommandWALFrame(t, dir, 8, commitlog.CommandKindCatalogSwapCollections, commitlog.PayloadFormatCatalogSwapCollectionsV1, payload)

	db2 := openCollectionCommandWALDB(t, dir)
	defer func() { _ = db2.Close() }()
	if got := db2.State().AppliedCommandLSN; got != 8 {
		t.Fatalf("AppliedCommandLSN=%d, want 8", got)
	}
	mgr2 := NewCollectionManager(db2)
	defer func() { _ = mgr2.Close() }()

	tLive, err := mgr2.OpenCollection("cw_tv1_t")
	if err != nil {
		t.Fatalf("OpenCollection cw_tv1_t: %v", err)
	}
	gotT, err := tLive.Get([]byte("id1"))
	if err != nil || !bytes.Contains(gotT, []byte(`"after_swap"`)) {
		t.Fatalf("cw_tv1_t[id1] = (%q, %v), want after_swap", gotT, err)
	}
	dLive, err := mgr2.OpenCollection("cw_tv1_dml")
	if err != nil {
		t.Fatalf("OpenCollection cw_tv1_dml: %v", err)
	}
	gotK1Raw, err := dLive.Get([]byte("k1"))
	if err != nil {
		t.Fatalf("Get cw_tv1_dml[k1]: %v", err)
	}
	gotK1, err := dLive.StoredDocumentJSON(gotK1Raw)
	if err != nil || !bytes.Contains(gotK1, []byte(`"replayed"`)) {
		t.Fatalf("cw_tv1_dml[k1] = (%q, %v), want replayed", gotK1, err)
	}
	gotK2Raw, err := dLive.Get([]byte("k2"))
	if err != nil {
		t.Fatalf("Get cw_tv1_dml[k2]: %v", err)
	}
	gotK2, err := dLive.StoredDocumentJSON(gotK2Raw)
	if err != nil || !bytes.Contains(gotK2, []byte(`"inserted"`)) {
		t.Fatalf("cw_tv1_dml[k2] = (%q, %v), want inserted", gotK2, err)
	}
	if gotDel, err := dLive.Get([]byte("k_del")); err != nil || gotDel != nil {
		t.Fatalf("cw_tv1_dml[k_del] = (%q, %v), want (nil, nil)", gotDel, err)
	}
}

func TestSwapCollections_ConcurrentDropWithChangeStreamNoDeadlock(t *testing.T) {
	mgr, _, cleanup := openSwapTestManager(t, false)
	defer cleanup()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := mgr.Watch(ctx, WatchOptions{BufferSize: 64})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = stream.Close() }()

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "cs_dml",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection cs_dml: %v", err)
	}

	const iters = 16
	for i := 0; i < iters; i++ {
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    fmt.Sprintf("cs_drop_%d", i),
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection cs_drop_%d: %v", i, err)
		}
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    fmt.Sprintf("cs_t_%d", i),
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection cs_t_%d: %v", i, err)
		}
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    fmt.Sprintf("cs_r_%d", i),
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection cs_r_%d: %v", i, err)
		}
	}

	errCh := make(chan error, 2)
	go func() {
		for i := 0; i < iters; i++ {
			if _, err := mgr.DropCollection(fmt.Sprintf("cs_drop_%d", i)); err != nil {
				errCh <- fmt.Errorf("DropCollection(%d): %w", i, err)
				return
			}
		}
		errCh <- nil
	}()
	go func() {
		for i := 0; i < iters; i++ {
			if i%2 == 0 {
				if _, err := mgr.SwapCollections([]CollectionSwapSpec{{
					Target:      fmt.Sprintf("cs_t_%d", i),
					Replacement: fmt.Sprintf("cs_r_%d", i),
				}}); err != nil {
					errCh <- fmt.Errorf("SwapCollections(%d): %w", i, err)
					return
				}
			} else {
				var lastErr error
				for attempt := 0; attempt < 16; attempt++ {
					tx, err := mgr.BeginTransaction()
					if err != nil {
						errCh <- fmt.Errorf("BeginTransaction(%d): %w", i, err)
						return
					}
					if _, err := tx.Get(fmt.Sprintf("cs_t_%d", i), []byte("probe")); err != nil {
						_ = tx.Abort()
						errCh <- fmt.Errorf("tx.Get(cs_t_%d): %w", i, err)
						return
					}
					if _, err := tx.Insert("cs_dml", []byte(fmt.Sprintf("k%d", i)), []byte(`{"v":1}`)); err != nil {
						_ = tx.Abort()
						errCh <- fmt.Errorf("tx.Insert(%d): %w", i, err)
						return
					}
					_, err = tx.CommitWithCollectionSwaps(context.Background(), []CollectionSwapSpec{{
						Target:      fmt.Sprintf("cs_t_%d", i),
						Replacement: fmt.Sprintf("cs_r_%d", i),
					}})
					if err == nil {
						lastErr = nil
						break
					}
					_ = tx.Abort()
					if errors.Is(err, ErrTxnConflict) || errors.Is(err, ErrConcurrentMutation) {
						lastErr = err
						continue
					}
					errCh <- fmt.Errorf("CommitWithCollectionSwaps(%d): %w", i, err)
					return
				}
				if lastErr != nil {
					errCh <- fmt.Errorf("CommitWithCollectionSwaps(%d) exhausted retries: %w", i, lastErr)
					return
				}
			}
		}
		errCh <- nil
	}()

	for k := 0; k < 2; k++ {
		if err := <-errCh; err != nil {
			t.Fatal(err)
		}
	}
}

func TestCommitWithCollectionSwaps_ReboundReplacementAndOccupiedBackupRLS(t *testing.T) {
	backends := []struct {
		name   string
		legacy bool
	}{
		{name: "native_json", legacy: false},
		{name: "legacy_json", legacy: true},
	}
	for _, bk := range backends {
		t.Run(bk.name, func(t *testing.T) {
			mgr, _, cleanup := openSwapTestManager(t, bk.legacy)
			defer cleanup()

			for _, name := range []string{"inc_target", "inc_repl", "inc_occupied_bak"} {
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    name,
					Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
				}); err != nil {
					t.Fatalf("CreateCollection %s: %v", name, err)
				}
			}
			origReplInc, err := mgr.CollectionIncarnation("inc_repl")
			if err != nil || origReplInc == 0 {
				t.Fatalf("CollectionIncarnation(inc_repl) = (%d, %v), want non-zero", origReplInc, err)
			}

			// Rebind inc_repl to a new incarnation; swap with ExpectedReplacementIncarnation
			// must reject with ErrTxnConflict without modifying inc_target.
			if _, err := mgr.DropCollection("inc_repl"); err != nil {
				t.Fatalf("DropCollection inc_repl: %v", err)
			}
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    "inc_repl",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("re-CreateCollection inc_repl: %v", err)
			}
			reboundCol, _ := mgr.OpenCollection("inc_repl")
			_, _ = reboundCol.Insert([]byte("k"), []byte(`{"v":"rebound"}`))

			tx1, err := mgr.BeginTransaction()
			if err != nil {
				t.Fatalf("BeginTransaction tx1: %v", err)
			}
			_, _ = tx1.Get("inc_target", []byte("probe"))
			_, swapErr := tx1.CommitWithCollectionSwaps(context.Background(), []CollectionSwapSpec{{
				Target:                         "inc_target",
				Replacement:                    "inc_repl",
				Backup:                         "inc_bak_unused",
				ExpectedReplacementIncarnation: origReplInc,
			}})
			_ = tx1.Abort()
			if !errors.Is(swapErr, ErrTxnConflict) {
				t.Fatalf("rebound replacement swap err = %v, want ErrTxnConflict", swapErr)
			}
			// DropCollectionIfIncarnation with stale origReplInc must leave rebound inc_repl intact.
			if dropped, dropErr := mgr.DropCollectionIfIncarnation("inc_repl", origReplInc); dropped || !errors.Is(dropErr, ErrTxnConflict) {
				t.Fatalf("DropCollectionIfIncarnation(stale) = (%v, %v), want (false, ErrTxnConflict)", dropped, dropErr)
			}

			// Occupied backup name with an existing RLS policy must NOT have its
			// policy overwritten or cleared when swap rejects with ErrCollectionExists.
			existingPolicy := RLSPolicy{Enabled: true, TenantField: "existing_tenant"}
			mgr.SetCollectionRLSPolicy("inc_occupied_bak", existingPolicy)
			newBackupPolicy := RLSPolicy{Enabled: true, TenantField: "other_tenant"}
			newReplInc, err := mgr.CollectionIncarnation("inc_repl")
			if err != nil || newReplInc == 0 {
				t.Fatalf("CollectionIncarnation(rebound inc_repl) = (%d, %v)", newReplInc, err)
			}
			tx2, err := mgr.BeginTransaction()
			if err != nil {
				t.Fatalf("BeginTransaction tx2: %v", err)
			}
			_, _ = tx2.Get("inc_target", []byte("probe"))
			_, bakErr := tx2.CommitWithCollectionSwaps(context.Background(), []CollectionSwapSpec{{
				Target:                         "inc_target",
				Replacement:                    "inc_repl",
				Backup:                         "inc_occupied_bak",
				ExpectedReplacementIncarnation: newReplInc,
				BackupRLSPolicy:                &newBackupPolicy,
			}})
			_ = tx2.Abort()
			if !errors.Is(bakErr, ErrCollectionExists) {
				t.Fatalf("occupied backup swap err = %v, want ErrCollectionExists", bakErr)
			}
			gotPolicy := mgr.CollectionRLSPolicy("inc_occupied_bak")
			if !gotPolicy.Enabled || gotPolicy.TenantField != "existing_tenant" {
				t.Fatalf("occupied backup RLS policy mutated to %+v, want existing_tenant", gotPolicy)
			}
		})
	}
}

func TestCommitWithCollectionSwaps_NoopDMLPreservesTrackedReadDependencies(t *testing.T) {
	mgr, _, cleanup := openSwapTestManager(t, false)
	defer cleanup()

	for _, name := range []string{"noop_a", "noop_a_repl", "noop_b", "noop_c"} {
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    name,
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection %s: %v", name, err)
		}
	}
	cCol, _ := mgr.OpenCollection("noop_c")
	if _, err := cCol.Insert([]byte("c1"), []byte(`{"v":"v1"}`)); err != nil {
		t.Fatalf("Insert noop_c: %v", err)
	}

	tx, err := mgr.BeginTransaction(TransactionOptions{TrackReadSet: true})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	_, _ = tx.Get("noop_a", []byte("probe"))
	if _, err := tx.Get("noop_c", []byte("c1")); err != nil {
		t.Fatalf("tx.Get noop_c: %v", err)
	}
	// Buffer an insert + delete of a previously absent key in noop_b so
	// hasAnyWrites is true while anyPhysicalMutation resolves to false.
	if _, err := tx.Insert("noop_b", []byte("ephemeral"), []byte(`{"tmp":1}`)); err != nil {
		t.Fatalf("tx.Insert noop_b: %v", err)
	}
	if _, err := tx.Delete("noop_b", []byte("ephemeral")); err != nil {
		t.Fatalf("tx.Delete noop_b: %v", err)
	}

	// Concurrent direct write to tracked read dependency noop_c MUST reject the swap.
	if _, err := cCol.Replace([]byte("c1"), []byte(`{"v":"v2"}`)); err != nil {
		t.Fatalf("direct Replace noop_c: %v", err)
	}

	res, err := tx.CommitWithCollectionSwaps(context.Background(), []CollectionSwapSpec{{
		Target:      "noop_a",
		Replacement: "noop_a_repl",
	}})
	if !errors.Is(err, ErrTxnConflict) || res.Published {
		t.Fatalf("no-op DML fallback with stale read dep = (res=%+v, err=%v), want (Published=false, ErrTxnConflict)", res, err)
	}
}

func TestCommitWithCollectionSwaps_RejectsReadOnlyTxn(t *testing.T) {
	mgr, _, cleanup := openSwapTestManager(t, false)
	defer cleanup()

	for _, name := range []string{"ro_t", "ro_r"} {
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    name,
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection %s: %v", name, err)
		}
	}
	tCol, _ := mgr.OpenCollection("ro_t")
	rCol, _ := mgr.OpenCollection("ro_r")
	_, _ = tCol.Insert([]byte("k1"), []byte(`{"v":"orig"}`))
	_, _ = rCol.Insert([]byte("k1"), []byte(`{"v":"repl"}`))

	tx, err := mgr.BeginTransaction(TransactionOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	if _, err := tx.Get("ro_t", []byte("k1")); err != nil {
		t.Fatalf("tx.Get: %v", err)
	}
	res, err := tx.CommitWithCollectionSwaps(context.Background(), []CollectionSwapSpec{{
		Target:      "ro_t",
		Replacement: "ro_r",
	}})
	if !errors.Is(err, ErrTxnReadOnly) || res.Published {
		t.Fatalf("read-only CommitWithCollectionSwaps = (res=%+v, err=%v), want (Published=false, ErrTxnReadOnly)", res, err)
	}
	// Pre-publication error contract: transaction is closed and catalog unchanged.
	if _, err := tx.Get("ro_t", []byte("k1")); !errors.Is(err, ErrTxnClosed) {
		t.Fatalf("post-reject tx.Get err = %v, want ErrTxnClosed", err)
	}
	got, err := tCol.Get([]byte("k1"))
	if err != nil || !bytes.Contains(got, []byte(`"orig"`)) {
		t.Fatalf("ro_t[k1] = (%q, %v), want orig", got, err)
	}
}

func TestCommitWithCollectionSwaps_SwapOnlyCancelsWhileWaitingForCommitMu(t *testing.T) {
	mgr, _, cleanup := openSwapTestManager(t, false)
	defer cleanup()

	for _, name := range []string{"cancel_t", "cancel_r"} {
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    name,
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection %s: %v", name, err)
		}
	}
	tCol, _ := mgr.OpenCollection("cancel_t")
	rCol, _ := mgr.OpenCollection("cancel_r")
	_, _ = tCol.Insert([]byte("k1"), []byte(`{"v":"orig"}`))
	_, _ = rCol.Insert([]byte("k1"), []byte(`{"v":"repl"}`))

	tx, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	if _, err := tx.Get("cancel_t", []byte("k1")); err != nil {
		t.Fatalf("tx.Get: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	// Hold txnCommitMu so swap-only CommitWithCollectionSwaps blocks waiting
	// for the commit mutex, cancel ctx while blocked, then release the mutex.
	mgr.txnCommitMu.Lock()
	done := make(chan struct {
		res SwapCollectionsResult
		err error
	}, 1)
	go func() {
		res, cErr := tx.CommitWithCollectionSwaps(ctx, []CollectionSwapSpec{{
			Target:      "cancel_t",
			Replacement: "cancel_r",
		}})
		done <- struct {
			res SwapCollectionsResult
			err error
		}{res: res, err: cErr}
	}()

	// Wait until the commit goroutine has entered CommitWithCollectionSwaps and
	// acquired tx.mu (so it is blocked on mgr.txnCommitMu.Lock()).
	deadline := time.Now().Add(5 * time.Second)
	for {
		if tx.mu.TryLock() {
			tx.mu.Unlock()
			if time.Now().After(deadline) {
				mgr.txnCommitMu.Unlock()
				cancel()
				t.Fatalf("timed out waiting for CommitWithCollectionSwaps to acquire tx.mu")
			}
			time.Sleep(time.Millisecond)
			continue
		}
		break
	}
	cancel()
	mgr.txnCommitMu.Unlock()

	out := <-done
	if !errors.Is(out.err, context.Canceled) || out.res.Published {
		t.Fatalf("canceled swap-only commit = (res=%+v, err=%v), want (Published=false, context.Canceled)", out.res, out.err)
	}
	if _, err := tx.Get("cancel_t", []byte("k1")); !errors.Is(err, ErrTxnClosed) {
		t.Fatalf("post-cancel tx.Get err = %v, want ErrTxnClosed", err)
	}
	got, err := tCol.Get([]byte("k1"))
	if err != nil || !bytes.Contains(got, []byte(`"orig"`)) {
		t.Fatalf("cancel_t[k1] = (%q, %v), want orig", got, err)
	}
}

func TestCommitWithCollectionSwaps_IdentityOnlyValidatesTrackedReadsAndSerializableScans(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		mode := "native"
		if legacy {
			mode = "legacy"
		}
		t.Run(mode, func(t *testing.T) {
			mgr, _, cleanup := openSwapTestManager(t, legacy)
			defer cleanup()

			setupCols := func(prefix string) (*Collection, *Collection) {
				for _, name := range []string{prefix + "_t", prefix + "_r", prefix + "_other"} {
					if _, err := mgr.CreateCollection(&CollectionMeta{
						Name:    name,
						Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
					}); err != nil {
						t.Fatalf("CreateCollection %s: %v", name, err)
					}
				}
				tCol, _ := mgr.OpenCollection(prefix + "_t")
				rCol, _ := mgr.OpenCollection(prefix + "_r")
				_, _ = tCol.Insert([]byte("k1"), []byte(`{"v":"t_k1_v1"}`))
				_, _ = tCol.Insert([]byte("k2"), []byte(`{"v":"t_k2_v1"}`))
				_, _ = rCol.Insert([]byte("k1"), []byte(`{"v":"r_k1"}`))
				return tCol, rCol
			}

			// 1. TrackReadSet + identity-only swap + unrelated DML: concurrent
			// modification of the tracked key k1 on swap target MUST conflict.
			tCol1, _ := setupCols("id_read_conflict")
			tx1, err := mgr.BeginTransaction(TransactionOptions{TrackReadSet: true})
			if err != nil {
				t.Fatalf("BeginTransaction tx1: %v", err)
			}
			if _, err := tx1.Get("id_read_conflict_t", []byte("k1")); err != nil {
				t.Fatalf("tx1.Get k1: %v", err)
			}
			if _, err := tx1.Insert("id_read_conflict_other", []byte("o1"), []byte(`{"v":"from_tx1"}`)); err != nil {
				t.Fatalf("tx1.Insert other: %v", err)
			}
			if _, err := tCol1.Replace([]byte("k1"), []byte(`{"v":"t_k1_v2"}`)); err != nil {
				t.Fatalf("concurrent Replace k1: %v", err)
			}
			res1, err1 := tx1.CommitWithCollectionSwaps(context.Background(), []CollectionSwapSpec{{
				Target:                  "id_read_conflict_t",
				Replacement:             "id_read_conflict_r",
				AllowTargetIdentityOnly: true,
			}})
			_ = tx1.Abort()
			if !errors.Is(err1, ErrTxnConflict) || res1.Published {
				t.Fatalf("stale tracked read on identity-only swap target (combined) = (res=%+v, err=%v), want ErrTxnConflict", res1, err1)
			}
			otherCol1, _ := mgr.OpenCollection("id_read_conflict_other")
			if got, err := otherCol1.Get([]byte("o1")); err != nil || got != nil {
				t.Fatalf("aborted combined write leaked o1=(%q, %v)", got, err)
			}

			// 2. TrackReadSet + identity-only swap-only commit: concurrent write
			// to tracked key k1 MUST conflict.
			tCol2, _ := setupCols("id_read_swaponly")
			tx2, err := mgr.BeginTransaction(TransactionOptions{TrackReadSet: true})
			if err != nil {
				t.Fatalf("BeginTransaction tx2: %v", err)
			}
			if _, err := tx2.Get("id_read_swaponly_t", []byte("k1")); err != nil {
				t.Fatalf("tx2.Get k1: %v", err)
			}
			if _, err := tCol2.Replace([]byte("k1"), []byte(`{"v":"t_k1_v2"}`)); err != nil {
				t.Fatalf("concurrent Replace k1: %v", err)
			}
			res2, err2 := tx2.CommitWithCollectionSwaps(context.Background(), []CollectionSwapSpec{{
				Target:                  "id_read_swaponly_t",
				Replacement:             "id_read_swaponly_r",
				AllowTargetIdentityOnly: true,
			}})
			_ = tx2.Abort()
			if !errors.Is(err2, ErrTxnConflict) || res2.Published {
				t.Fatalf("stale tracked read on identity-only swap target (swap-only) = (res=%+v, err=%v), want ErrTxnConflict", res2, err2)
			}

			// 3. TrackReadSet + identity-only swap: concurrent write to UNRELATED
			// key k2 (not read by tx3) MUST still succeed because RequireSnapshotFresh=false.
			tCol3, _ := setupCols("id_read_disjoint")
			tx3, err := mgr.BeginTransaction(TransactionOptions{TrackReadSet: true})
			if err != nil {
				t.Fatalf("BeginTransaction tx3: %v", err)
			}
			if _, err := tx3.Get("id_read_disjoint_t", []byte("k1")); err != nil {
				t.Fatalf("tx3.Get k1: %v", err)
			}
			if _, err := tCol3.Replace([]byte("k2"), []byte(`{"v":"t_k2_v2"}`)); err != nil {
				t.Fatalf("concurrent Replace k2: %v", err)
			}
			res3, err3 := tx3.CommitWithCollectionSwaps(context.Background(), []CollectionSwapSpec{{
				Target:                  "id_read_disjoint_t",
				Replacement:             "id_read_disjoint_r",
				AllowTargetIdentityOnly: true,
			}})
			_ = tx3.Abort()
			if err3 != nil || !res3.Published {
				t.Fatalf("disjoint write on identity-only swap target = (res=%+v, err=%v), want Published=true", res3, err3)
			}

			// 4. IsolationSerializable scan on identity-only swap target: ANY
			// concurrent write (even to k2) MUST conflict.
			tCol4, _ := setupCols("id_ser_scan")
			tx4, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationSerializable})
			if err != nil {
				t.Fatalf("BeginTransaction tx4: %v", err)
			}
			if _, err := tx4.Scan("id_ser_scan_t", 10, func(rec DocumentRecord) (bool, error) {
				return true, nil
			}); err != nil {
				t.Fatalf("tx4.Scan: %v", err)
			}
			if _, err := tCol4.Replace([]byte("k2"), []byte(`{"v":"t_k2_v2"}`)); err != nil {
				t.Fatalf("concurrent Replace k2: %v", err)
			}
			res4, err4 := tx4.CommitWithCollectionSwaps(context.Background(), []CollectionSwapSpec{{
				Target:                  "id_ser_scan_t",
				Replacement:             "id_ser_scan_r",
				AllowTargetIdentityOnly: true,
			}})
			_ = tx4.Abort()
			if !errors.Is(err4, ErrTxnConflict) || res4.Published {
				t.Fatalf("serializable scan conflict on identity-only swap target = (res=%+v, err=%v), want ErrTxnConflict", res4, err4)
			}
		})
	}
}

func TestCommitWithCollectionSwaps_NativeCatalogHistoryEffectsDetectOverlappingNativeTxn(t *testing.T) {
	mgr, _, cleanup := openSwapTestManager(t, false)
	defer cleanup()

	for _, name := range []string{"hist_a", "hist_a_repl", "hist_c"} {
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    name,
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection %s: %v", name, err)
		}
	}
	aCol, _ := mgr.OpenCollection("hist_a")
	rCol, _ := mgr.OpenCollection("hist_a_repl")
	cCol, _ := mgr.OpenCollection("hist_c")
	_, _ = aCol.Insert([]byte("k1"), []byte(`{"v":"old_a"}`))
	_, _ = rCol.Insert([]byte("k1"), []byte(`{"v":"new_a"}`))
	_, _ = cCol.Insert([]byte("c1"), []byte(`{"v":"c_v1"}`))

	// Open an overlapping NativeJSONTxn that reads old hist_a (read-only binding)
	// and updates hist_c.
	ntx, err := mgr.nativeJSON.Begin("hist_a", "hist_c")
	if err != nil {
		t.Fatalf("nativeJSON.Begin: %v", err)
	}
	defer func() { _ = ntx.Close() }()
	if _, err := ntx.GetFrom("hist_a", []byte("k1")); err != nil {
		t.Fatalf("ntx.GetFrom hist_a: %v", err)
	}

	// Tracked txn reads hist_c and swaps hist_a.
	tx, err := mgr.BeginTransaction(TransactionOptions{TrackReadSet: true})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()
	if _, err := tx.Get("hist_a", []byte("k1")); err != nil {
		t.Fatalf("tx.Get hist_a: %v", err)
	}
	if _, err := tx.Get("hist_c", []byte("c1")); err != nil {
		t.Fatalf("tx.Get hist_c: %v", err)
	}
	res, err := tx.CommitWithCollectionSwaps(context.Background(), []CollectionSwapSpec{{
		Target:                  "hist_a",
		Replacement:             "hist_a_repl",
		AllowTargetIdentityOnly: false,
	}})
	if err != nil || !res.Published {
		t.Fatalf("CommitWithCollectionSwaps: res=%+v err=%v", res, err)
	}

	// Now the overlapping NativeJSONTxn writes hist_c and attempts to commit:
	// because the swap recorded a CatalogNamespace effect on hist_a, ntx's
	// catalog dependency on hist_a MUST conflict and reject Commit.
	if err := ntx.InsertBatchInto("hist_c", [][]byte{[]byte("c2")}, [][]byte{[]byte(`{"v":"c_v2"}`)}); err != nil {
		t.Fatalf("ntx.InsertBatchInto hist_c: %v", err)
	}
	if err := ntx.Commit(); err == nil {
		t.Fatalf("expected overlapping NativeJSONTxn to fail after catalog swap of read collection hist_a, got nil")
	}
}

func TestCommitWithCollectionSwaps_RejectsUnincorporatedTargetWritesAndMutatedReplacementAndRefreshSnapshotTrackedRead(t *testing.T) {
	mgr, _, cleanup := openSwapTestManager(t, false)
	defer cleanup()

	for _, name := range []string{"guard_t", "guard_r", "guard_dep"} {
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    name,
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection %s: %v", name, err)
		}
	}
	tCol, _ := mgr.OpenCollection("guard_t")
	rCol, _ := mgr.OpenCollection("guard_r")
	depCol, _ := mgr.OpenCollection("guard_dep")
	_, _ = tCol.Insert([]byte("k1"), []byte(`{"v":"t1"}`))
	_, _ = rCol.Insert([]byte("k1"), []byte(`{"v":"r1"}`))
	_, _ = depCol.Insert([]byte("d1"), []byte(`{"v":"d1"}`))

	// 1. Buffered target write without TargetWritesIncorporated=true is rejected.
	tx1, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction tx1: %v", err)
	}
	if _, err := tx1.Insert("guard_t", []byte("k_new"), []byte(`{"v":"buffered"}`)); err != nil {
		t.Fatalf("tx1.Insert guard_t: %v", err)
	}
	if res, err := tx1.CommitWithCollectionSwaps(context.Background(), []CollectionSwapSpec{{
		Target:      "guard_t",
		Replacement: "guard_r",
	}}); !errors.Is(err, ErrTxnConflict) || res.Published {
		t.Fatalf("unincorporated target write = (res=%+v, err=%v), want ErrTxnConflict", res, err)
	}

	// 2. External direct write to replacement invalidates ExpectedReplacementFreshness.
	freshTok, err := mgr.CaptureCollectionFreshness("guard_r")
	if err != nil {
		t.Fatalf("CaptureCollectionFreshness: %v", err)
	}
	if _, err := rCol.Insert([]byte("intruder"), []byte(`{"v":"external"}`)); err != nil {
		t.Fatalf("direct Insert into guard_r: %v", err)
	}
	tx2, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction tx2: %v", err)
	}
	_, _ = tx2.Get("guard_t", []byte("k1"))
	if res, err := tx2.CommitWithCollectionSwaps(context.Background(), []CollectionSwapSpec{{
		Target:                       "guard_t",
		Replacement:                  "guard_r",
		ExpectedReplacementFreshness: &freshTok,
	}}); !errors.Is(err, ErrTxnConflict) || res.Published {
		t.Fatalf("mutated replacement swap = (res=%+v, err=%v), want ErrTxnConflict", res, err)
	}

	// 3. READ COMMITTED RefreshSnapshot preserves tracked read baseline against
	// a direct Collection.Replace on both swap target and read-only dependency.
	tx3, err := mgr.BeginTransaction(TransactionOptions{
		Isolation:    IsolationReadCommitted,
		TrackReadSet: true,
	})
	if err != nil {
		t.Fatalf("BeginTransaction tx3: %v", err)
	}
	if _, err := tx3.Get("guard_t", []byte("k1")); err != nil {
		t.Fatalf("tx3.Get guard_t: %v", err)
	}
	if _, err := tx3.Get("guard_dep", []byte("d1")); err != nil {
		t.Fatalf("tx3.Get guard_dep: %v", err)
	}
	if _, err := depCol.Replace([]byte("d1"), []byte(`{"v":"d2_direct"}`)); err != nil {
		t.Fatalf("direct Replace guard_dep: %v", err)
	}
	if err := tx3.RefreshSnapshot(); err != nil {
		t.Fatalf("tx3.RefreshSnapshot: %v", err)
	}
	if res, err := tx3.CommitWithCollectionSwaps(context.Background(), []CollectionSwapSpec{{
		Target:                  "guard_t",
		Replacement:             "guard_r",
		AllowTargetIdentityOnly: true,
	}}); !errors.Is(err, ErrTxnConflict) || res.Published {
		t.Fatalf("post-RefreshSnapshot stale tracked dep = (res=%+v, err=%v), want ErrTxnConflict", res, err)
	}
}

func TestCommitWithCollectionSwaps_LegacyReadOnlyReplacementAndGuardedRLSCleanup(t *testing.T) {
	// 1. Both legacy (true) and native (false) mixed commits: reading the
	// replacement (read-only) while writing an unrelated collection and swapping
	// target->replacement must succeed when fresh, conflict when mutated, and
	// reject StageAlterMeta + unincorporated target writes.
	for _, legacy := range []bool{true, false} {
		bkName := "native"
		if legacy {
			bkName = "legacy"
		}
		t.Run("mixed_ro_"+bkName, func(t *testing.T) {
			mgr, _, cleanup := openSwapTestManager(t, legacy)
			defer cleanup()

			for _, name := range []string{"ro_t", "ro_r", "ro_other"} {
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    name,
					Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
				}); err != nil {
					t.Fatalf("CreateCollection %s: %v", name, err)
				}
			}
			tCol, _ := mgr.OpenCollection("ro_t")
			rCol, _ := mgr.OpenCollection("ro_r")
			oCol, _ := mgr.OpenCollection("ro_other")
			_, _ = tCol.Insert([]byte("k1"), []byte(`{"v":"old_t"}`))
			_, _ = rCol.Insert([]byte("k1"), []byte(`{"v":"new_r"}`))
			_, _ = oCol.Insert([]byte("o1"), []byte(`{"v":"o1"}`))

			tx, err := mgr.BeginTransaction(TransactionOptions{TrackReadSet: true})
			if err != nil {
				t.Fatalf("BeginTransaction: %v", err)
			}
			if _, err := tx.Get("ro_t", []byte("k1")); err != nil {
				t.Fatalf("tx.Get ro_t: %v", err)
			}
			if _, err := tx.Get("ro_r", []byte("k1")); err != nil {
				t.Fatalf("tx.Get ro_r: %v", err)
			}
			if _, err := tx.Insert("ro_other", []byte("o2"), []byte(`{"v":"o2"}`)); err != nil {
				t.Fatalf("tx.Insert ro_other: %v", err)
			}
			res, err := tx.CommitWithCollectionSwaps(context.Background(), []CollectionSwapSpec{{
				Target:      "ro_t",
				Replacement: "ro_r",
			}})
			if err != nil || !res.Published {
				t.Fatalf("%s mixed commit with read-only replacement: res=%+v err=%v", bkName, res, err)
			}
			if got, err := oCol.Get([]byte("o2")); err != nil || string(got) != `{"v":"o2"}` {
				t.Fatalf("ro_other o2 = (%q, %v), want o2", string(got), err)
			}

			// Negative control: if the read-only replacement IS concurrently mutated
			// before CommitWithCollectionSwaps, the tracked read expectation MUST reject.
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    "ro_r2",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("CreateCollection ro_r2: %v", err)
			}
			r2Col, _ := mgr.OpenCollection("ro_r2")
			_, _ = r2Col.Insert([]byte("k1"), []byte(`{"v":"r2_v1"}`))
			txStale, err := mgr.BeginTransaction(TransactionOptions{TrackReadSet: true})
			if err != nil {
				t.Fatalf("BeginTransaction txStale: %v", err)
			}
			if _, err := txStale.Get("ro_t", []byte("k1")); err != nil {
				t.Fatalf("txStale.Get ro_t: %v", err)
			}
			if _, err := txStale.Get("ro_r2", []byte("k1")); err != nil {
				t.Fatalf("txStale.Get ro_r2: %v", err)
			}
			if _, err := txStale.Insert("ro_other", []byte("o3"), []byte(`{"v":"o3"}`)); err != nil {
				t.Fatalf("txStale.Insert ro_other: %v", err)
			}
			if _, err := r2Col.Replace([]byte("k1"), []byte(`{"v":"r2_v2"}`)); err != nil {
				t.Fatalf("concurrent Replace ro_r2: %v", err)
			}
			if staleRes, staleErr := txStale.CommitWithCollectionSwaps(context.Background(), []CollectionSwapSpec{{
				Target:      "ro_t",
				Replacement: "ro_r2",
			}}); !errors.Is(staleErr, ErrTxnConflict) || staleRes.Published {
				t.Fatalf("stale read-only replacement swap = (res=%+v, err=%v), want ErrTxnConflict", staleRes, staleErr)
			}

			// 1b. StageAlterMeta + buffered DML on swap target without
			// TargetWritesIncorporated must still be rejected with ErrTxnConflict.
			txAlter, err := mgr.BeginTransaction()
			if err != nil {
				t.Fatalf("BeginTransaction txAlter: %v", err)
			}
			if _, err := txAlter.Insert("ro_t", []byte("k_uninc"), []byte(`{"v":"uninc"}`)); err != nil {
				t.Fatalf("txAlter.Insert ro_t: %v", err)
			}
			if err := txAlter.StageAlterMeta("ro_t", CollectionMeta{
				Name:    "ro_t",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("txAlter.StageAlterMeta: %v", err)
			}
			if alterRes, alterErr := txAlter.CommitWithCollectionSwaps(context.Background(), []CollectionSwapSpec{{
				Target:      "ro_t",
				Replacement: "ro_r2",
			}}); !errors.Is(alterErr, ErrTxnConflict) || alterRes.Published {
				t.Fatalf("StageAlterMeta + unincorporated target write = (res=%+v, err=%v), want ErrTxnConflict", alterRes, alterErr)
			}
		})
	}

	// 2. Both native and legacy: swap-owned temporary backup RLS bindings
	// restore any prior policy on failed swap, guarded drop, and reverse swap
	// without clobbering concurrent policy updates or rebound collections, and
	// CreatePrivateStagingCollection blocks external Open/Drop until released.
	for _, legacy := range []bool{false, true} {
		mode := "native"
		if legacy {
			mode = "legacy"
		}
		t.Run(mode, func(t *testing.T) {
			m, _, clean := openSwapTestManager(t, legacy)
			defer clean()

			pol := RLSPolicy{Enabled: true, TenantField: "tenant"}
			priorBakPol := RLSPolicy{Enabled: true, TenantField: "prior_tenant"}
			for _, name := range []string{"rls_t", "rls_r"} {
				if _, err := m.CreateCollection(&CollectionMeta{
					Name:    name,
					Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
				}); err != nil {
					t.Fatalf("CreateCollection %s: %v", name, err)
				}
			}
			m.SetCollectionRLSPolicy("rls_t", pol)
			m.SetCollectionRLSPolicy("rls_bak", priorBakPol)

			res, err := m.SwapCollections([]CollectionSwapSpec{{
				Target:                    "rls_t",
				Replacement:               "rls_r",
				Backup:                    "rls_bak",
				PreserveTargetRLSOnBackup: true,
			}})
			if err != nil || !res.Published || len(res.Installed) != 1 {
				t.Fatalf("SwapCollections: res=%+v err=%v", res, err)
			}
			if got := m.CollectionRLSPolicy("rls_bak"); !got.Enabled || got.TenantField != "tenant" {
				t.Fatalf("expected rls_bak to inherit target RLS policy, got %+v", got)
			}

			// RollbackSwappedCollections restores priorBakPol atomically.
			rbRes, rbErr := m.RollbackSwappedCollections(res.Installed, true)
			if rbErr != nil || !rbRes.Published {
				t.Fatalf("RollbackSwappedCollections: res=%+v err=%v", rbRes, rbErr)
			}
			if got := m.CollectionRLSPolicy("rls_bak"); !got.Enabled || got.TenantField != "prior_tenant" {
				t.Fatalf("expected RollbackSwappedCollections to restore prior rls_bak policy, got %+v", got)
			}

			// Swap again into rls_bak2 (no prior policy), verify mismatched
			// DropCollectionIfIncarnation leaves RLS intact and matching drop
			// clears the temporary swap-owned backup policy under lock.
			if _, err := m.CreateCollection(&CollectionMeta{
				Name:    "rls_r2",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("CreateCollection rls_r2: %v", err)
			}
			res2, err := m.SwapCollections([]CollectionSwapSpec{{
				Target:                    "rls_t",
				Replacement:               "rls_r2",
				Backup:                    "rls_bak2",
				PreserveTargetRLSOnBackup: true,
			}})
			if err != nil || !res2.Published || len(res2.Installed) != 1 {
				t.Fatalf("SwapCollections 2: res=%+v err=%v", res2, err)
			}
			bakInc := res2.Installed[0].BackupIncarnation()
			if dropped, err := m.DropCollectionIfIncarnation("rls_bak2", bakInc+999); !errors.Is(err, ErrTxnConflict) || dropped {
				t.Fatalf("mismatched drop = (%v, %v), want (false, ErrTxnConflict)", dropped, err)
			}
			if !m.CollectionRLSPolicy("rls_bak2").Enabled {
				t.Fatalf("mismatched DropCollectionIfIncarnation must not clear rls_bak2 RLS policy")
			}
			if dropped, err := m.DropCollectionIfIncarnation("rls_bak2", bakInc); err != nil || !dropped {
				t.Fatalf("matching drop = (%v, %v), want (true, nil)", dropped, err)
			}
			if m.CollectionRLSPolicy("rls_bak2").Enabled {
				t.Fatalf("matching DropCollectionIfIncarnation must clear temporary swap-owned rls_bak2 policy")
			}

			// Private staging collection blocks external Open, OpenCollectionShared,
			// and Drop until released; explicit SetCollectionRLSPolicy invalidates
			// swap ownership even when setting the same policy value.
			if _, err := m.CreateCollection(&CollectionMeta{
				Name:    "rls_r3",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("CreateCollection rls_r3: %v", err)
			}
			res3, err := m.SwapCollections([]CollectionSwapSpec{{
				Target:                    "rls_t",
				Replacement:               "rls_r3",
				Backup:                    "rls_bak3",
				PreserveTargetRLSOnBackup: true,
			}})
			if err != nil || !res3.Published || len(res3.Installed) != 1 {
				t.Fatalf("SwapCollections 3: res=%+v err=%v", res3, err)
			}
			// Explicit public SetCollectionRLSPolicy with the same policy value
			// must invalidate temporary swap ownership so guarded drop preserves it.
			m.SetCollectionRLSPolicy("rls_bak3", pol)
			if dropped, err := m.DropCollectionIfIncarnation("rls_bak3", res3.Installed[0].BackupIncarnation()); err != nil || !dropped {
				t.Fatalf("drop rls_bak3 = (%v, %v), want (true, nil)", dropped, err)
			}
			if !m.CollectionRLSPolicy("rls_bak3").Enabled {
				t.Fatalf("explicit SetCollectionRLSPolicy on rls_bak3 must invalidate temporary swap ownership")
			}

			// Start a change-stream watcher to verify private staging inserts and
			// drops emit zero change-stream events.
			watchCtx := WithPrincipal(context.Background(), Principal{TenantID: "t1", AllowBypass: true})
			csWatch, csErr := m.Watch(watchCtx, WatchOptions{})
			if csErr != nil {
				t.Fatalf("Watch: %v", csErr)
			}
			defer func() { _ = csWatch.Close() }()

			privCol, privInc, existed, privLease, err := m.CreatePrivateStagingCollection(CollectionMeta{
				Name:    "priv_stage_col",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			})
			if err != nil || existed || privCol == nil || privInc == 0 || privLease == nil {
				t.Fatalf("CreatePrivateStagingCollection = (%v, %d, %v, %v, %v)", privCol, privInc, existed, privLease, err)
			}
			if _, openErr := m.OpenCollection("priv_stage_col"); !errors.Is(openErr, ErrCollectionNotFound) {
				t.Fatalf("external OpenCollection on private staging = %v, want ErrCollectionNotFound", openErr)
			}
			if _, openSharedErr := m.OpenCollectionShared("priv_stage_col"); !errors.Is(openSharedErr, ErrCollectionNotFound) {
				t.Fatalf("external OpenCollectionShared on private staging = %v, want ErrCollectionNotFound", openSharedErr)
			}
			if _, dropErr := m.DropCollection("priv_stage_col"); !errors.Is(dropErr, ErrTxnConflict) {
				t.Fatalf("external DropCollection on private staging = %v, want ErrTxnConflict", dropErr)
			}
			if _, insErr := privCol.Insert([]byte("s1"), []byte(`{"v":1}`)); insErr != nil {
				t.Fatalf("private staging handle Insert: %v", insErr)
			}
			if err := privCol.Flush(); err != nil {
				t.Fatalf("private staging handle Flush: %v", err)
			}
			privLease.BindTemporaryRLSPolicy(pol)
			if !m.CollectionRLSPolicy("priv_stage_col").Enabled {
				t.Fatalf("BindTemporaryRLSPolicy should enable temporary staging RLS")
			}
			// A second CollectionManager sharing the same backing DB must also
			// observe the DB-scoped staging privacy fence, including direct
			// NativeJSONManager Begin / Get / Capture and ListCollections.
			mgr2 := NewCollectionManager(m.backingDB())
			defer func() { _ = mgr2.Close() }()
			if listed, lErr := mgr2.ListCollections(); lErr != nil {
				t.Fatalf("second-manager ListCollections: %v", lErr)
			} else {
				for _, cm := range listed {
					if cm.Name == "priv_stage_col" {
						t.Fatalf("ListCollections exposed private staging collection %q", cm.Name)
					}
				}
			}
			if _, openErr := mgr2.OpenCollection("priv_stage_col"); !errors.Is(openErr, ErrCollectionNotFound) {
				t.Fatalf("second-manager OpenCollection on private staging = %v, want ErrCollectionNotFound", openErr)
			}
			if _, openSharedErr := mgr2.OpenCollectionShared("priv_stage_col"); !errors.Is(openSharedErr, ErrCollectionNotFound) {
				t.Fatalf("second-manager OpenCollectionShared on private staging = %v, want ErrCollectionNotFound", openSharedErr)
			}
			if _, dropErr := mgr2.DropCollection("priv_stage_col"); !errors.Is(dropErr, ErrTxnConflict) {
				t.Fatalf("second-manager DropCollection on private staging = %v, want ErrTxnConflict", dropErr)
			}
			if renameErr := mgr2.RenameCollection("priv_stage_col", "priv_stage_col_renamed", false); !errors.Is(renameErr, ErrCollectionNotFound) {
				t.Fatalf("second-manager RenameCollection on private staging = %v, want ErrCollectionNotFound", renameErr)
			}
			if _, freshErr := mgr2.CaptureCollectionFreshness("priv_stage_col"); !errors.Is(freshErr, ErrCollectionNotFound) {
				t.Fatalf("second-manager CaptureCollectionFreshness on private staging = %v, want ErrCollectionNotFound", freshErr)
			}
			if mgr2.nativeJSON != nil {
				if _, getErr := mgr2.nativeJSON.Get("priv_stage_col", []byte("s1")); !errors.Is(getErr, tree.ErrKeyNotFound) {
					t.Fatalf("second-manager direct NativeJSONManager.Get on private staging = %v, want ErrKeyNotFound", getErr)
				}
				if _, capErr := mgr2.nativeJSON.Capture("priv_stage_col"); !errors.Is(capErr, tree.ErrKeyNotFound) {
					t.Fatalf("second-manager direct NativeJSONManager.Capture on private staging = %v, want ErrKeyNotFound", capErr)
				}
				if ntx, bErr := mgr2.nativeJSON.Begin("priv_stage_col"); !errors.Is(bErr, tree.ErrKeyNotFound) {
					if ntx != nil {
						_ = ntx.Close()
					}
					t.Fatalf("second-manager direct NativeJSONManager.Begin on private staging = %v, want ErrKeyNotFound", bErr)
				}
			}
			if _, _, existed2, lease2, err2 := mgr2.CreatePrivateStagingCollection(CollectionMeta{
				Name:    "priv_stage_col",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err2 != nil || !existed2 {
				if lease2 != nil {
					lease2.Release()
				}
				t.Fatalf("second-manager CreatePrivateStagingCollection on active private staging = (existed=%v, err=%v), want (true, nil)", existed2, err2)
			}
			// Colliding CreatePrivateStagingCollection on an existing public
			// collection must report existed=true without suppressing public
			// change-stream events.
			if _, _, existedPub, leasePub, errPub := m.CreatePrivateStagingCollection(CollectionMeta{
				Name:    "rls_t",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); errPub != nil || !existedPub {
				if leasePub != nil {
					leasePub.Release()
				}
				t.Fatalf("colliding CreatePrivateStagingCollection(rls_t) = (existed=%v, err=%v), want (true, nil)", existedPub, errPub)
			}
			// Dropping via owned lease removes collection, restores temporary RLS,
			// releases the fence, and emits no change-stream events.
			// (Also proves earlier rejected DropCollection did not leak schemaMu.)
			if dropped, dErr := privLease.Drop(); dErr != nil || !dropped {
				t.Fatalf("privLease.Drop() = (%v, %v), want (true, nil)", dropped, dErr)
			}
			if m.CollectionRLSPolicy("priv_stage_col").Enabled {
				t.Fatalf("privLease.Drop() must restore temporary staging RLS policy")
			}
			if dropped2, dErr2 := privLease.Drop(); !errors.Is(dErr2, ErrTxnConflict) || dropped2 {
				t.Fatalf("second privLease.Drop() after release = (%v, %v), want (false, ErrTxnConflict)", dropped2, dErr2)
			}
			// Verify no change-stream events were emitted for private staging inserts/drops.
			pollCtx, pollCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
			defer pollCancel()
			if ev, nextErr := csWatch.Next(pollCtx); nextErr == nil {
				t.Fatalf("private staging leaked change-stream event: %+v", ev)
			}

			// Verify persisted PrivateStaging stays private even if the in-memory
			// fence is cleared (simulating crash recovery), rejects unowned
			// SwapCollections without ReplacementLease, and becomes public
			// atomically only when swapped with the owning ReplacementLease.
			privCol2, privInc2, existed2, privLease2, err2 := m.CreatePrivateStagingCollection(CollectionMeta{
				Name:    "priv_stage_col2",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			})
			if err2 != nil || existed2 || privCol2 == nil || privInc2 == 0 || privLease2 == nil {
				t.Fatalf("CreatePrivateStagingCollection 2 = (%v, %d, %v, %v, %v)", privCol2, privInc2, existed2, privLease2, err2)
			}
			if _, insErr := privCol2.Insert([]byte("s2"), []byte(`{"v":2}`)); insErr != nil {
				t.Fatalf("privCol2.Insert: %v", insErr)
			}
			if err := privCol2.Flush(); err != nil {
				t.Fatalf("privCol2.Flush: %v", err)
			}
			privLease2.BindTemporaryRLSPolicy(pol)
			if _, fErr := privLease2.CaptureFreshness(); fErr != nil {
				t.Fatalf("privLease2.CaptureFreshness: %v", fErr)
			}
			// Unowned SwapCollections without ReplacementLease must fail closed.
			if _, unownedSwapErr := m.SwapCollections([]CollectionSwapSpec{{
				Target:                         "rls_t",
				Replacement:                    "priv_stage_col2",
				Backup:                         "rls_bak4",
				ClearReplacementRLSIncarnation: privInc2,
			}}); !errors.Is(unownedSwapErr, ErrTxnConflict) {
				t.Fatalf("unowned SwapCollections on private staging = %v, want ErrTxnConflict", unownedSwapErr)
			}
			// Owned SwapCollections with ReplacementLease succeeds, publishes
			// rls_t as public (PrivateStaging=false), clears temporary staging
			// RLS, and consumes the lease.
			if swapRes, swapErr := m.SwapCollections([]CollectionSwapSpec{{
				Target:                         "rls_t",
				Replacement:                    "priv_stage_col2",
				Backup:                         "rls_bak4",
				ReplacementLease:               privLease2,
				ClearReplacementRLSIncarnation: privInc2,
			}}); swapErr != nil || !swapRes.Published {
				t.Fatalf("SwapCollections consuming priv_stage_col2 = (res=%+v, err=%v)", swapRes, swapErr)
			}
			if m.CollectionRLSPolicy("priv_stage_col2").Enabled {
				t.Fatalf("SwapCollections with ClearReplacementRLSIncarnation must clear consumed staging RLS policy")
			}
			// rls_t preserved RequiresRLS=true across rollback and swap, so mgr2
			// (without an RLS policy for rls_t) fails closed until RLS is bound,
			// then observes the published target with PrivateStaging=false.
			if _, unauthOpenErr := mgr2.OpenCollection("rls_t"); !errors.Is(unauthOpenErr, ErrCollectionNotFound) {
				t.Fatalf("OpenCollection(rls_t) without RLS policy = %v, want ErrCollectionNotFound", unauthOpenErr)
			}
			mgr2.SetCollectionRLSPolicy("rls_t", pol)
			pubTarget, openPubErr := mgr2.OpenCollection("rls_t")
			if openPubErr != nil {
				t.Fatalf("OpenCollection(rls_t) after owned swap: %v", openPubErr)
			}
			if pubTarget.currentMeta().PrivateStaging {
				t.Fatalf("published target rls_t must clear PrivateStaging=false")
			}
			if gotDoc, gErr := pubTarget.GetContext(watchCtx, []byte("s2")); gErr != nil || string(gotDoc) != `{"v":2}` {
				t.Fatalf("published rls_t GetContext(s2) = (%q, %v), want ({v:2}, nil)", string(gotDoc), gErr)
			}

			// Persisted crash-recovery fence: even if an in-memory reservation
			// disappears (e.g. process crash before swap), PrivateStaging=true
			// on disk keeps the uncommitted staging collection hidden from
			// ListCollections and OpenCollection.
			privCol3, _, existed3, privLease3, err3 := m.CreatePrivateStagingCollection(CollectionMeta{
				Name:    "priv_stage_crash",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			})
			if err3 != nil || existed3 || privCol3 == nil || privLease3 == nil {
				t.Fatalf("CreatePrivateStagingCollection 3 = (%v, %v, %v, %v)", privCol3, existed3, privLease3, err3)
			}
			if _, insErr := privCol3.Insert([]byte("c1"), []byte(`{"uncommitted":true}`)); insErr != nil {
				t.Fatalf("privCol3.Insert: %v", insErr)
			}
			if err := privCol3.Flush(); err != nil {
				t.Fatalf("privCol3.Flush: %v", err)
			}
			// Simulate process crash losing in-memory lease map.
			privLease3.Release()
			if listed, lErr := mgr2.ListCollections(); lErr != nil {
				t.Fatalf("ListCollections after simulated crash: %v", lErr)
			} else {
				for _, cm := range listed {
					if cm.Name == "priv_stage_crash" {
						t.Fatalf("persisted PrivateStaging collection leaked into ListCollections after crash")
					}
				}
			}
			if _, openErr := mgr2.OpenCollection("priv_stage_crash"); !errors.Is(openErr, ErrCollectionNotFound) {
				t.Fatalf("OpenCollection on crashed PrivateStaging = %v, want ErrCollectionNotFound", openErr)
			}
			if _, dropErr := mgr2.DropCollection("priv_stage_crash"); !errors.Is(dropErr, ErrTxnConflict) {
				t.Fatalf("public DropCollection on crashed PrivateStaging = %v, want ErrTxnConflict", dropErr)
			}
		})
	}
}

func TestNativeSwap_RequireSnapshotFreshValidatesRetainedPointReads(t *testing.T) {
	mgr, _, cleanup := openSwapTestManager(t, false)
	defer cleanup()

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "rc_swap_target",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection target: %v", err)
	}
	targetCol, err := mgr.OpenCollection("rc_swap_target")
	if err != nil {
		t.Fatalf("OpenCollection target: %v", err)
	}
	if _, err := targetCol.Insert([]byte("k1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("Insert k1: %v", err)
	}

	tx, err := mgr.BeginTransaction(TransactionOptions{
		Isolation:    IsolationReadCommitted,
		TrackReadSet: true,
	})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	// Track point read on k1 under READ COMMITTED.
	if got, err := tx.Get("rc_swap_target", []byte("k1")); err != nil || string(got) != `{"v":1}` {
		t.Fatalf("tx.Get(k1) = (%q, %v), want ({v:1}, nil)", string(got), err)
	}
	// Direct write mutates k1 concurrently.
	if matched, err := targetCol.Replace([]byte("k1"), []byte(`{"v":2}`)); err != nil || !matched {
		t.Fatalf("direct Replace(k1) = (%v, %v)", matched, err)
	}
	// Refresh snapshot: whole-collection freshness advances to current state,
	// while the retained point-read baseline for k1 remains stale.
	if err := tx.RefreshSnapshot(); err != nil {
		t.Fatalf("RefreshSnapshot: %v", err)
	}
	if _, err := tx.Get("rc_swap_target", []byte("k2")); err != nil {
		t.Fatalf("tx.Get(k2) after refresh: %v", err)
	}

	replCol, replInc, existed, replLease, err := mgr.CreatePrivateStagingCollection(CollectionMeta{
		Name:    "rc_swap_repl",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	})
	if err != nil || existed || replCol == nil || replInc == 0 || replLease == nil {
		t.Fatalf("CreatePrivateStagingCollection = (%v, %d, %v, %v, %v)", replCol, replInc, existed, replLease, err)
	}
	defer func() { _, _ = replLease.Drop() }()
	if _, err := replCol.Insert([]byte("k1"), []byte(`{"v":999}`)); err != nil {
		t.Fatalf("replCol.Insert: %v", err)
	}

	res, err := mgr.SwapCollectionsIfTxFresh(tx, []CollectionSwapSpec{{
		Target:                         "rc_swap_target",
		Replacement:                    "rc_swap_repl",
		Backup:                         "rc_swap_bak",
		AllowTargetIdentityOnly:        false,
		ExpectedReplacementIncarnation: replInc,
		ReplacementLease:               replLease,
	}})
	if !errors.Is(err, ErrTxnConflict) {
		t.Fatalf("SwapCollectionsIfTxFresh with stale retained point read = (res=%+v, err=%v), want ErrTxnConflict", res, err)
	}
	if res.Published {
		t.Fatalf("conflicting swap must not publish: res=%+v", res)
	}
	gotAfter, err := targetCol.Get([]byte("k1"))
	if err != nil || string(gotAfter) != `{"v":2}` {
		t.Fatalf("target k1 after rejected swap = (%q, %v), want ({v:2}, nil)", string(gotAfter), err)
	}
}

func TestPrivateStagingSwap_EmitsIncomingRenameAfterReleasingLease(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		mode := "native"
		if legacy {
			mode = "legacy"
		}
		for _, transactional := range []bool{false, true} {
			kind := "standalone"
			if transactional {
				kind = "transactional"
			}
			t.Run(mode+"_"+kind, func(t *testing.T) {
				m, _, cleanup := openSwapTestManager(t, legacy)
				defer cleanup()
				if _, err := m.CreateCollection(&CollectionMeta{
					Name:    "cs_target",
					Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
				}); err != nil {
					t.Fatalf("CreateCollection: %v", err)
				}
				tCol, err := m.OpenCollection("cs_target")
				if err != nil {
					t.Fatalf("OpenCollection: %v", err)
				}
				if _, err := tCol.Insert([]byte("a"), []byte(`{"v":1}`)); err != nil {
					t.Fatalf("Insert target: %v", err)
				}
				if err := tCol.Flush(); err != nil {
					t.Fatalf("Flush target: %v", err)
				}

				watchCtx := WithPrincipal(context.Background(), Principal{TenantID: "t1", AllowBypass: true})
				watch, err := m.Watch(watchCtx, WatchOptions{})
				if err != nil {
					t.Fatalf("Watch: %v", err)
				}
				defer func() { _ = watch.Close() }()
				targetWatch, err := m.Watch(watchCtx, WatchOptions{Collection: "cs_target"})
				if err != nil {
					t.Fatalf("Watch(cs_target): %v", err)
				}
				defer func() { _ = targetWatch.Close() }()

				replCol, replInc, existed, replLease, err := m.CreatePrivateStagingCollection(CollectionMeta{
					Name:    "cs_repl_stage",
					Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
				})
				if err != nil || existed || replCol == nil || replInc == 0 || replLease == nil {
					t.Fatalf("CreatePrivateStagingCollection = (%v, %d, %v, %v, %v)", replCol, replInc, existed, replLease, err)
				}
				if _, err := replCol.Insert([]byte("b"), []byte(`{"v":2}`)); err != nil {
					t.Fatalf("Insert staging: %v", err)
				}
				if err := replCol.Flush(); err != nil {
					t.Fatalf("Flush staging: %v", err)
				}

				spec := CollectionSwapSpec{
					Target:                         "cs_target",
					Replacement:                    "cs_repl_stage",
					Backup:                         "cs_bak",
					ExpectedReplacementIncarnation: replInc,
					ReplacementLease:               replLease,
					FenceBackupPrivateStaging:      true,
				}
				var res SwapCollectionsResult
				if transactional {
					tx, err := m.BeginTransaction()
					if err != nil {
						t.Fatalf("BeginTransaction: %v", err)
					}
					if _, err := tx.Get("cs_target", []byte("a")); err != nil {
						_ = tx.Abort()
						t.Fatalf("tx.Get: %v", err)
					}
					res, err = tx.CommitWithCollectionSwaps(context.Background(), []CollectionSwapSpec{spec})
					if err != nil || !res.Published {
						t.Fatalf("CommitWithCollectionSwaps = (res=%+v, err=%v)", res, err)
					}
				} else {
					res, err = m.SwapCollections([]CollectionSwapSpec{spec})
					if err != nil || !res.Published {
						t.Fatalf("SwapCollections = (res=%+v, err=%v)", res, err)
					}
				}
				if len(res.Installed) == 1 && res.Installed[0].BackupLease() != nil {
					if dropped, dErr := res.Installed[0].BackupLease().Drop(); dErr != nil || !dropped {
						t.Fatalf("BackupLease.Drop = (%v, %v)", dropped, dErr)
					}
				}

				var sawTargetDrop bool
				pollCtx, pollCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
				defer pollCancel()
				for {
					ev, nextErr := watch.Next(pollCtx)
					if nextErr != nil {
						break
					}
					if ev.Collection == "cs_repl_stage" || ev.ToCollection == "cs_repl_stage" {
						t.Fatalf("private staging name leaked into live change stream: %+v", ev)
					}
					if ev.Collection == "cs_bak" || ev.ToCollection == "cs_bak" {
						t.Fatalf("fenced backup name leaked into live change stream: %+v", ev)
					}
					if ev.OperationType == ChangeOpDrop && ev.Collection == "cs_target" {
						sawTargetDrop = true
					}
				}
				if !sawTargetDrop {
					t.Fatalf("missing swap target drop event on global watcher")
				}
				var sawScopedDrop, sawScopedInvalidate bool
				scopedCtx, scopedCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
				defer scopedCancel()
				for !sawScopedDrop || !sawScopedInvalidate {
					ev, nextErr := targetWatch.Next(scopedCtx)
					if nextErr != nil {
						break
					}
					if ev.Collection == "cs_repl_stage" || ev.ToCollection == "cs_repl_stage" {
						t.Fatalf("private staging name leaked into scoped change stream: %+v", ev)
					}
					if ev.Collection == "cs_bak" || ev.ToCollection == "cs_bak" {
						t.Fatalf("fenced backup name leaked into scoped change stream: %+v", ev)
					}
					if ev.OperationType == ChangeOpDrop && ev.Collection == "cs_target" {
						sawScopedDrop = true
					}
					if ev.OperationType == ChangeOpInvalidate && ev.Collection == "cs_target" {
						sawScopedInvalidate = true
					}
				}
				if !sawScopedDrop || !sawScopedInvalidate {
					t.Fatalf("missing swap change events on scoped watcher: sawScopedDrop=%v sawScopedInvalidate=%v", sawScopedDrop, sawScopedInvalidate)
				}
				// Also verify durable/resumed change-stream history does NOT expose cs_bak or cs_repl_stage
				// and DOES include the public ChangeOpDrop event for cs_target.
				histWatch, hErr := m.Watch(watchCtx, WatchOptions{StartAfter: &ChangeResumeToken{}})
				if hErr != nil {
					t.Fatalf("histWatch resume failed: %v", hErr)
				}
				defer func() { _ = histWatch.Close() }()
				hCtx, hCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
				defer hCancel()
				sawHistDrop := false
				for {
					ev, err := histWatch.Next(hCtx)
					if err != nil {
						break
					}
					if ev.Collection == "cs_bak" || ev.ToCollection == "cs_bak" || ev.Collection == "cs_repl_stage" || ev.ToCollection == "cs_repl_stage" {
						t.Fatalf("private staging or fenced backup name leaked into resumed change-stream history: %+v", ev)
					}
					if ev.OperationType == ChangeOpDrop && ev.Collection == "cs_target" {
						sawHistDrop = true
					}
				}
				if !sawHistDrop {
					t.Fatalf("resumed change-stream history missing expected ChangeOpDrop event for cs_target")
				}
			})
		}
	}
}

func TestPrivateStagingAndFencedBackup_CrashReopenIsolationAndReclamation(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		mode := "native"
		if legacy {
			mode = "legacy"
		}
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			openDB := func() (*backenddb.DB, func()) {
				if legacy {
					d, err := backenddb.Open(backenddb.Options{
						Dir:                    dir,
						Durability:             backenddb.DurabilityDurable,
						DisableBackgroundPrune: true,
					})
					if err != nil {
						t.Fatalf("backenddb.Open: %v", err)
					}
					return d, func() { _ = d.Close() }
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
				return backend, func() { _ = d.Close() }
			}

			// Phase 1: create public RLS-protected table, leave behind BOTH an
			// abandoned private staging collection AND a fenced post-swap backup,
			// then close without dropping either (simulating crash).
			db1, closeDB1 := openDB()
			m1 := NewCollectionManager(db1)
			if err := m1.EnableChangeStreamHistory(256); err != nil {
				t.Fatalf("EnableChangeStreamHistory: %v", err)
			}
			if _, err := m1.CreateCollection(&CollectionMeta{
				Name:    "tenant_tbl",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("CreateCollection tenant_tbl: %v", err)
			}
			origCol, err := m1.OpenCollection("tenant_tbl")
			if err != nil {
				t.Fatalf("OpenCollection tenant_tbl: %v", err)
			}
			if _, err := origCol.Insert([]byte("t1"), []byte(`{"tenant":"secret_a","v":1}`)); err != nil {
				t.Fatalf("Insert tenant_tbl: %v", err)
			}
			if err := origCol.Flush(); err != nil {
				t.Fatalf("Flush tenant_tbl: %v", err)
			}
			m1.SetCollectionRLSPolicy("tenant_tbl", RLSPolicy{
				Enabled:     true,
				TenantField: "tenant",
			})

			// 1a. Abandoned private staging collection (simulating crash mid-ALTER).
			abandonedCol, _, existed, _, err := m1.CreatePrivateStagingCollection(CollectionMeta{
				Name:    "__treedb_sql_alter_abandoned",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			})
			if err != nil || existed || abandonedCol == nil {
				t.Fatalf("CreatePrivateStagingCollection abandoned: (%v, %v, %v)", abandonedCol, existed, err)
			}
			if _, err := abandonedCol.Insert([]byte("s1"), []byte(`{"staged":true}`)); err != nil {
				t.Fatalf("Insert abandoned: %v", err)
			}
			if err := abandonedCol.Flush(); err != nil {
				t.Fatalf("Flush abandoned: %v", err)
			}

			// 1b. Published swap with FenceBackupPrivateStaging=true, crashing
			//     before dropping the fenced backup.
			replCol, replInc, existed, replLease, err := m1.CreatePrivateStagingCollection(CollectionMeta{
				Name:    "__treedb_sql_alter_repl",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			})
			if err != nil || existed || replCol == nil || replInc == 0 || replLease == nil {
				t.Fatalf("CreatePrivateStagingCollection repl: (%v, %d, %v, %v, %v)", replCol, replInc, existed, replLease, err)
			}
			if _, err := replCol.Insert([]byte("t2"), []byte(`{"tenant":"secret_a","v":2}`)); err != nil {
				t.Fatalf("Insert repl: %v", err)
			}
			if err := replCol.Flush(); err != nil {
				t.Fatalf("Flush repl: %v", err)
			}
			swapRes, err := m1.SwapCollections([]CollectionSwapSpec{{
				Target:                         "tenant_tbl",
				Replacement:                    "__treedb_sql_alter_repl",
				Backup:                         "__treedb_sql_alter_bak",
				ExpectedReplacementIncarnation: replInc,
				ReplacementLease:               replLease,
				FenceBackupPrivateStaging:      true,
				PreserveTargetRLSOnBackup:      true,
			}})
			if err != nil || !swapRes.Published {
				t.Fatalf("SwapCollections fenced backup = (res=%+v, err=%v)", swapRes, err)
			}
			// Simulate process crash: close manager & DB without dropping
			// __treedb_sql_alter_abandoned or __treedb_sql_alter_bak.
			_ = m1.Close()
			closeDB1()

			// Phase 2: Reopen non-mutating manager (before writable reclamation)
			// and verify BOTH abandoned staging and fenced RLS backup are hidden
			// from public reads/listings even without restoring RLS policies.
			db2, closeDB2 := openDB()
			defer closeDB2()
			roMgr := newCollectionManager(db2, collectionManagerOptions{registerBackendHooks: false, skipChangeStreamRestore: true})
			entriesBefore, err := roMgr.listPrivateStagingCatalogEntries()
			if err != nil {
				t.Fatalf("listPrivateStagingCatalogEntries before recovery: %v", err)
			}
			if len(entriesBefore) != 2 {
				t.Fatalf("persisted private staging entries before recovery = %+v, want 2", entriesBefore)
			}
			for _, hiddenName := range []string{"__treedb_sql_alter_abandoned", "__treedb_sql_alter_bak"} {
				if _, openErr := roMgr.OpenCollection(hiddenName); !errors.Is(openErr, ErrCollectionNotFound) {
					t.Fatalf("pre-recovery OpenCollection(%q) = %v, want ErrCollectionNotFound", hiddenName, openErr)
				}
				if roMgr.nativeJSON != nil {
					if _, getErr := roMgr.nativeJSON.Get(hiddenName, []byte("t1")); !errors.Is(getErr, tree.ErrKeyNotFound) {
						t.Fatalf("pre-recovery NativeJSONManager.Get(%q) = %v, want ErrKeyNotFound", hiddenName, getErr)
					}
				}
			}
			_ = roMgr.Close()

			// Phase 3: Writable manager open reclaims both abandoned staging and
			// fenced backup while preserving tenant_tbl and its published data.
			m2 := NewCollectionManager(db2)
			defer func() { _ = m2.Close() }()
			entriesAfter, err := m2.listPrivateStagingCatalogEntries()
			if err != nil {
				t.Fatalf("listPrivateStagingCatalogEntries after recovery: %v", err)
			}
			if len(entriesAfter) != 0 {
				t.Fatalf("expected all abandoned private staging/backup entries reclaimed on writable open, remaining=%+v", entriesAfter)
			}
			pubCol, err := m2.OpenCollection("tenant_tbl")
			if err != nil {
				t.Fatalf("OpenCollection(tenant_tbl) after recovery: %v", err)
			}
			if got, err := pubCol.Get([]byte("t2")); err != nil || string(got) != `{"tenant":"secret_a","v":2}` {
				t.Fatalf("tenant_tbl Get(t2) after recovery = (%q, %v), want ({tenant:secret_a,v:2}, nil)", string(got), err)
			}
			// Durable change-stream history must NOT contain drop/invalidate events
			// from startup reclamation of abandoned private staging or fenced backups.
			histCtx, histCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer histCancel()
			histWatch, hErr := m2.Watch(histCtx, WatchOptions{StartAfter: &ChangeResumeToken{}})
			if hErr != nil {
				t.Fatalf("Watch durable change-stream history after reclamation: %v", hErr)
			}
			defer func() { _ = histWatch.Close() }()
			for {
				ev, err := histWatch.Next(histCtx)
				if err != nil {
					break
				}
				for _, hidden := range []string{"__treedb_sql_alter_abandoned", "__treedb_sql_alter_bak"} {
					if ev.Collection == hidden || ev.ToCollection == hidden {
						t.Fatalf("reclaimed private collection %q leaked into durable change-stream history: %+v", hidden, ev)
					}
				}
			}
		})
	}
}

func TestCommandWALSwapPayloadV3_PreservesFenceBackupFlagAndReplay(t *testing.T) {
	// 1. V3 payload round-trip preserves FenceBackupPrivateStaging for both
	//    swaps-only and swaps+TxnBatches payloads, while V1/V2 remain valid.
	swapsV3 := []commitlog.CatalogSwapCollectionEntry{{
		Target:                    "t_pub",
		Replacement:               "t_stage",
		Backup:                    "t_bak",
		FenceBackupPrivateStaging: true,
	}}
	pSwapsOnly, err := commitlog.EncodeCatalogSwapCollectionsPayload(swapsV3)
	if err != nil {
		t.Fatalf("EncodeCatalogSwapCollectionsPayload(v3): %v", err)
	}
	decSwapsOnly, err := commitlog.DecodeCatalogSwapCollectionsPayload(pSwapsOnly)
	if err != nil {
		t.Fatalf("DecodeCatalogSwapCollectionsPayload(v3): %v", err)
	}
	if len(decSwapsOnly.Swaps) != 1 || !decSwapsOnly.Swaps[0].FenceBackupPrivateStaging || decSwapsOnly.Swaps[0].Backup != "t_bak" || len(decSwapsOnly.TxnBatches) != 0 {
		t.Fatalf("decoded v3 swaps-only = %+v", decSwapsOnly)
	}

	batches := []commitlog.CollectionTxnBatch{{
		Collection: "other_col",
		Puts:       []commitlog.CollectionDocument{{ID: []byte("k1"), Document: []byte(`{"x":1}`)}},
	}}
	pWithTxn, err := commitlog.EncodeCatalogSwapCollectionsWithTxnPayload(swapsV3, batches)
	if err != nil {
		t.Fatalf("EncodeCatalogSwapCollectionsWithTxnPayload(v3): %v", err)
	}
	decWithTxn, err := commitlog.DecodeCatalogSwapCollectionsPayload(pWithTxn)
	if err != nil {
		t.Fatalf("DecodeCatalogSwapCollectionsPayload(v3+txn): %v", err)
	}
	if len(decWithTxn.Swaps) != 1 || !decWithTxn.Swaps[0].FenceBackupPrivateStaging || len(decWithTxn.TxnBatches) != 1 {
		t.Fatalf("decoded v3+txn = %+v", decWithTxn)
	}

	// 2. End-to-end CommandWAL recovery of a v3 fenced swap frame must persist
	//    PrivateStaging=true on the backup collection, keep it hidden from public
	//    OpenCollection, and reclaim it on writable manager open.
	dir := t.TempDir()
	if err := saveCollectionCommandWALFormat(dir); err != nil {
		t.Fatalf("saveCollectionCommandWALFormat: %v", err)
	}
	targetMeta := CollectionMeta{Name: "wal_target", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}}
	stageMeta := CollectionMeta{Name: "wal_stage", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}, PrivateStaging: true}
	makeInsert := func(name, id, doc string) []byte {
		p, err := commitlog.EncodeCollectionInsertBatchByIDPayload(name, []commitlog.CollectionDocument{
			{ID: []byte(id), Document: []byte(doc)},
		})
		if err != nil {
			t.Fatalf("EncodeCollectionInsertBatchByIDPayload(%s): %v", name, err)
		}
		return p
	}
	swapPayload, err := commitlog.EncodeCatalogSwapCollectionsPayload([]commitlog.CatalogSwapCollectionEntry{{
		Target:                    "wal_target",
		Replacement:               "wal_stage",
		Backup:                    "wal_fenced_bak",
		FenceBackupPrivateStaging: true,
	}})
	if err != nil {
		t.Fatalf("EncodeCatalogSwapCollectionsPayload: %v", err)
	}
	writeCollectionCommandWALFrame(t, dir, 1, commitlog.CommandKindCatalogCreateCollection, commitlog.PayloadFormatCatalogCreateCollectionV1, catalogCreateCollectionPayload(t, targetMeta))
	writeCollectionCommandWALFrame(t, dir, 2, commitlog.CommandKindCollectionInsertBatchByID, commitlog.PayloadFormatCollectionInsertBatchByIDV1, makeInsert("wal_target", "k1", `{"secret":"orig"}`))
	writeCollectionCommandWALFrame(t, dir, 3, commitlog.CommandKindCatalogCreateCollection, commitlog.PayloadFormatCatalogCreateCollectionV1, catalogCreateCollectionPayload(t, stageMeta))
	writeCollectionCommandWALFrame(t, dir, 4, commitlog.CommandKindCollectionInsertBatchByID, commitlog.PayloadFormatCollectionInsertBatchByIDV1, makeInsert("wal_stage", "k2", `{"secret":"new"}`))
	writeCollectionCommandWALFrame(t, dir, 5, commitlog.CommandKindCatalogSwapCollections, commitlog.PayloadFormatCatalogSwapCollectionsV1, swapPayload)

	reopen := openCollectionCommandWALDB(t, dir)
	defer func() { _ = reopen.Close() }()
	if got := reopen.State().AppliedCommandLSN; got != 5 {
		t.Fatalf("AppliedCommandLSN=%d, want 5", got)
	}
	// Before writable manager startup reclamation runs, verify persisted catalog
	// entry for wal_fenced_bak carries PrivateStaging=true.
	snap := reopen.AcquireStableSnapshot()
	if snap == nil {
		t.Fatal("AcquireStableSnapshot returned nil")
	}
	catEntry, err := loadCollectionCatalog(snap, "wal_fenced_bak")
	_ = snap.Close()
	if err != nil || catEntry == nil || !catEntry.meta.PrivateStaging {
		t.Fatalf("replayed catalog entry wal_fenced_bak = (%+v, %v), want PrivateStaging=true", catEntry, err)
	}
	// Writable manager open must reclaim the replayed fenced backup while preserving wal_target.
	m2 := NewCollectionManager(reopen)
	defer func() { _ = m2.Close() }()
	if _, openErr := m2.OpenCollection("wal_fenced_bak"); !errors.Is(openErr, ErrCollectionNotFound) {
		t.Fatalf("replayed fenced backup OpenCollection = %v, want ErrCollectionNotFound", openErr)
	}
	entriesAfter, err := m2.listPrivateStagingCatalogEntries()
	if err != nil || len(entriesAfter) != 0 {
		t.Fatalf("expected replayed fenced backup reclaimed on open, got (%+v, %v)", entriesAfter, err)
	}
	pub, err := m2.OpenCollection("wal_target")
	if err != nil {
		t.Fatalf("OpenCollection wal_target after replay: %v", err)
	}
	if doc, err := pub.Get([]byte("k2")); err != nil || string(doc) != `{"secret":"new"}` {
		t.Fatalf("wal_target Get(k2) = (%q, %v), want ({secret:new}, nil)", string(doc), err)
	}
}

func TestPrivateStaging_Autoreview6551437990(t *testing.T) {
	// 1. Legacy transaction snapshot privacy (both name-reuse directions + READ COMMITTED refresh)
	//    and stale public handle OpenCollectionReadView rejection.
	t.Run("legacy_txn_snapshot_and_read_view_privacy", func(t *testing.T) {
		mgr, _, cleanup := openSwapTestManager(t, true)
		defer cleanup()

		// 1a. Name is private in tx1's snapshot, then dropped and recreated public:
		//     tx1 MUST reject reading the old private incarnation.
		privCol, _, _, privLease, err := mgr.CreatePrivateStagingCollection(CollectionMeta{
			Name:    "reused_priv_to_pub",
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		})
		if err != nil {
			t.Fatalf("CreatePrivateStagingCollection: %v", err)
		}
		if _, err := privCol.Insert([]byte("s1"), []byte(`{"secret":"v1"}`)); err != nil {
			t.Fatalf("Insert private: %v", err)
		}
		if err := privCol.Flush(); err != nil {
			t.Fatalf("Flush private: %v", err)
		}
		tx1, err := mgr.BeginTransaction(TransactionOptions{})
		if err != nil {
			t.Fatalf("BeginTransaction tx1: %v", err)
		}
		defer func() { _ = tx1.Abort() }()
		if _, err := privLease.Drop(); err != nil {
			t.Fatalf("privLease.Drop: %v", err)
		}
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    "reused_priv_to_pub",
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection public: %v", err)
		}
		if _, err := tx1.Get("reused_priv_to_pub", []byte("s1")); !errors.Is(err, ErrTxnConflict) {
			t.Fatalf("tx1.Get on snapshot-private/live-public name = %v, want ErrTxnConflict", err)
		}

		// 1b. Public collection opened by tx2 (READ COMMITTED) and retained handle,
		//     then dropped and recreated as private staging: BOTH tx2's READ COMMITTED
		//     refresh AND stale public handle OpenCollectionReadView must reject,
		//     while the staging owner's handle can still open a read view.
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    "reused_pub_to_priv",
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection reused_pub_to_priv: %v", err)
		}
		stalePubCol, err := mgr.OpenCollection("reused_pub_to_priv")
		if err != nil {
			t.Fatalf("OpenCollection stalePubCol: %v", err)
		}
		if _, err := stalePubCol.Insert([]byte("p1"), []byte(`{"pub":1}`)); err != nil {
			t.Fatalf("Insert pub: %v", err)
		}
		if err := stalePubCol.Flush(); err != nil {
			t.Fatalf("Flush pub: %v", err)
		}
		tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction tx2: %v", err)
		}
		defer func() { _ = tx2.Abort() }()
		if _, err := tx2.Get("reused_pub_to_priv", []byte("p1")); err != nil {
			t.Fatalf("tx2 initial Get: %v", err)
		}
		if _, err := mgr.DropCollection("reused_pub_to_priv"); err != nil {
			t.Fatalf("DropCollection reused_pub_to_priv: %v", err)
		}
		ownerCol, _, _, ownerLease, err := mgr.CreatePrivateStagingCollection(CollectionMeta{
			Name:    "reused_pub_to_priv",
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		})
		if err != nil {
			t.Fatalf("CreatePrivateStagingCollection reused_pub_to_priv: %v", err)
		}
		defer func() { _, _ = ownerLease.Drop() }()
		if _, err := ownerCol.Insert([]byte("s2"), []byte(`{"secret":"v2"}`)); err != nil {
			t.Fatalf("Insert ownerCol: %v", err)
		}
		if err := ownerCol.Flush(); err != nil {
			t.Fatalf("Flush ownerCol: %v", err)
		}
		if err := tx2.RefreshSnapshot(); !errors.Is(err, ErrTxnConflict) {
			t.Fatalf("tx2 READ COMMITTED RefreshSnapshot after rebound to private = %v, want ErrTxnConflict", err)
		}
		if rv, err := stalePubCol.OpenCollectionReadView(); !errors.Is(err, ErrCollectionNotFound) {
			if rv != nil {
				_ = rv.Close()
			}
			t.Fatalf("stale public handle OpenCollectionReadView after private rebind = %v, want ErrCollectionNotFound", err)
		}
		if doc, err := stalePubCol.Get([]byte("s2")); !errors.Is(err, ErrCollectionNotFound) {
			t.Fatalf("stale public handle Get after private rebind = (%q, %v), want ErrCollectionNotFound", string(doc), err)
		}
		if doc, found, err := stalePubCol.GetInto([]byte("s2"), nil); !errors.Is(err, ErrCollectionNotFound) {
			t.Fatalf("stale public handle GetInto after private rebind = (%q, %v, %v), want ErrCollectionNotFound", string(doc), found, err)
		}
		ownerDoc, err := ownerCol.Get([]byte("s2"))
		if err != nil || string(ownerDoc) != `{"secret":"v2"}` {
			t.Fatalf("staging owner Get = (%q, %v), want secret v2", string(ownerDoc), err)
		}
		ownerInto, found, err := ownerCol.GetInto([]byte("s2"), nil)
		if err != nil || !found || string(ownerInto) != `{"secret":"v2"}` {
			t.Fatalf("staging owner GetInto = (%q, %v, %v), want secret v2", string(ownerInto), found, err)
		}
		// Repeat stale public reads after owner warmed caches to verify one-shot
		// cached catalog reads cannot bypass legacy private staging ownership.
		if doc, err := stalePubCol.Get([]byte("s2")); !errors.Is(err, ErrCollectionNotFound) {
			t.Fatalf("stale public handle Get after cache warm = (%q, %v), want ErrCollectionNotFound", string(doc), err)
		}
		if doc, found, err := stalePubCol.GetInto([]byte("s2"), nil); !errors.Is(err, ErrCollectionNotFound) {
			t.Fatalf("stale public handle GetInto after cache warm = (%q, %v, %v), want ErrCollectionNotFound", string(doc), found, err)
		}
		ownerRV, err := ownerCol.OpenCollectionReadView()
		if err != nil {
			t.Fatalf("staging owner OpenCollectionReadView failed: %v", err)
		}
		_ = ownerRV.Close()
	})

	// 2. Ordinary DropCollection restores temporary backup RLS policy on both
	//    native and legacy backends, and swap consumption restores a staging
	//    lease's BindTemporaryRLSPolicy without ClearReplacementRLSIncarnation
	//    (including across managers on the same DB), and SwapCollectionsIfTxFresh
	//    rejects stale targets by default.
	for _, legacy := range []bool{false, true} {
		mode := "native"
		if legacy {
			mode = "legacy"
		}
		t.Run(mode, func(t *testing.T) {
			mgr, _, cleanup := openSwapTestManager(t, legacy)
			defer cleanup()

			// 2a. Ordinary DropCollection restores temporary backup RLS policy.
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    "ord_drop_rls",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("CreateCollection ord_drop_rls: %v", err)
			}
			inc := uint64(0)
			if mgr.nativeJSON != nil {
				if c, err := mgr.OpenCollection("ord_drop_rls"); err == nil {
					inc = c.nativeIncarnation
				}
			} else {
				snap := mgr.db.AcquireSnapshot()
				inc, _ = loadLegacyCatalogIncarnation(snap, "ord_drop_rls")
				_ = snap.Close()
			}
			if inc == 0 {
				t.Fatalf("expected non-zero incarnation for ord_drop_rls")
			}
			mgr.bindSwapBackupRLSPolicy("ord_drop_rls", RLSPolicy{Enabled: true, TenantField: "tenant"}, inc)
			if !mgr.CollectionRLSPolicy("ord_drop_rls").Enabled {
				t.Fatalf("expected temporary RLS policy enabled before drop")
			}
			if _, err := mgr.DropCollection("ord_drop_rls"); err != nil {
				t.Fatalf("DropCollection ord_drop_rls: %v", err)
			}
			if mgr.CollectionRLSPolicy("ord_drop_rls").Enabled {
				t.Fatalf("ordinary DropCollection did not restore temporary RLS policy")
			}

			// 2b. Swap consumption restores lease's BindTemporaryRLSPolicy without
			//     ClearReplacementRLSIncarnation, even across a second manager on same DB.
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    "pub_tgt",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("CreateCollection pub_tgt: %v", err)
			}
			_, stInc, _, stLease, err := mgr.CreatePrivateStagingCollection(CollectionMeta{
				Name:    "stage_rls_x",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			})
			if err != nil {
				t.Fatalf("CreatePrivateStagingCollection stage_rls_x: %v", err)
			}
			stLease.BindTemporaryRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant"})
			if !mgr.CollectionRLSPolicy("stage_rls_x").Enabled {
				t.Fatalf("expected temporary RLS policy on stage_rls_x")
			}
			swapDB := mgr.db
			if swapDB == nil && mgr.nativeJSON != nil {
				swapDB = mgr.nativeJSON.db
			}
			mgr2 := newCollectionManager(swapDB, collectionManagerOptions{registerBackendHooks: false, skipChangeStreamRestore: true})
			defer func() { _ = mgr2.Close() }()
			if _, err := mgr2.SwapCollections([]CollectionSwapSpec{{
				Target:                         "pub_tgt",
				Replacement:                    "stage_rls_x",
				ExpectedReplacementIncarnation: stInc,
				ReplacementLease:               stLease,
			}}); err != nil {
				t.Fatalf("cross-manager SwapCollections: %v", err)
			}
			if mgr.CollectionRLSPolicy("stage_rls_x").Enabled {
				t.Fatalf("swap consumption did not restore lease's temporary RLS policy on lease manager")
			}

			// 2c. Default SwapCollectionsIfTxFresh (AllowTargetIdentityOnly=false)
			//     rejects concurrent target mutations.
			tx, err := mgr.BeginTransaction(TransactionOptions{})
			if err != nil {
				t.Fatalf("BeginTransaction: %v", err)
			}
			defer func() { _ = tx.Abort() }()
			if _, err := tx.Get("pub_tgt", []byte("k1")); err != nil && !errors.Is(err, tree.ErrKeyNotFound) {
				t.Fatalf("tx.Get: %v", err)
			}
			pubCol, err := mgr.OpenCollection("pub_tgt")
			if err != nil {
				t.Fatalf("OpenCollection pub_tgt: %v", err)
			}
			if _, err := pubCol.Insert([]byte("k2"), []byte(`{"x":1}`)); err != nil {
				t.Fatalf("concurrent insert pub_tgt: %v", err)
			}
			if err := pubCol.Flush(); err != nil {
				t.Fatalf("Flush pub_tgt: %v", err)
			}
			_, rInc, _, rLease, err := mgr.CreatePrivateStagingCollection(CollectionMeta{
				Name:    "stage_default_fresh",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			})
			if err != nil {
				t.Fatalf("CreatePrivateStagingCollection: %v", err)
			}
			defer func() { _, _ = rLease.Drop() }()
			if _, err := mgr.SwapCollectionsIfTxFresh(tx, []CollectionSwapSpec{{
				Target:                         "pub_tgt",
				Replacement:                    "stage_default_fresh",
				ExpectedReplacementIncarnation: rInc,
				ReplacementLease:               rLease,
			}}); !errors.Is(err, ErrTxnConflict) {
				t.Fatalf("default SwapCollectionsIfTxFresh on stale target = %v, want ErrTxnConflict", err)
			}

			// 2d. CollectionExistsInTx must hide persisted private staging entries
			//     present in the transaction's snapshot on both native and legacy backends.
			txPriv, err := mgr.BeginTransaction(TransactionOptions{})
			if err != nil {
				t.Fatalf("BeginTransaction txPriv: %v", err)
			}
			defer func() { _ = txPriv.Abort() }()
			exists, err := txPriv.CollectionExistsInTx("stage_default_fresh")
			if err != nil {
				t.Fatalf("CollectionExistsInTx(stage_default_fresh): %v", err)
			}
			if exists {
				t.Fatalf("CollectionExistsInTx reported private staging collection as existing in %s mode", mode)
			}

			// 2e. Autoreview 6552253920 regressions:
			//     - Cross-DB freshness token rejected
			//     - Cross-DB installed state rejected by RollbackSwappedCollections
			//     - Unrelated ReplacementLease rejected on public replacement (without releasing it)
			//     - Speculative backupLease released when ambiguous rollback finds no swap
			//     - Legacy CollectionIncarnation hides persisted PrivateStaging without live fence
			otherMgr, _, otherCleanup := openSwapTestManager(t, legacy)
			defer otherCleanup()
			if _, err := otherMgr.CreateCollection(&CollectionMeta{
				Name:    "pub_repl_x",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("otherMgr CreateCollection pub_repl_x: %v", err)
			}
			otherTok, err := otherMgr.CaptureCollectionFreshness("pub_repl_x")
			if err != nil {
				t.Fatalf("otherMgr CaptureCollectionFreshness: %v", err)
			}
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    "pub_repl_x",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("mgr CreateCollection pub_repl_x: %v", err)
			}
			if _, err := mgr.SwapCollections([]CollectionSwapSpec{{
				Target:                       "pub_tgt",
				Replacement:                  "pub_repl_x",
				ExpectedReplacementFreshness: &otherTok,
			}}); !errors.Is(err, ErrTxnConflict) {
				t.Fatalf("cross-DB freshness token swap in %s = %v, want ErrTxnConflict", mode, err)
			}

			// Unrelated ReplacementLease on public replacement must fail without consuming lease.
			if _, err := mgr.SwapCollections([]CollectionSwapSpec{{
				Target:           "pub_tgt",
				Replacement:      "pub_repl_x",
				ReplacementLease: rLease,
			}}); !errors.Is(err, ErrTxnConflict) {
				t.Fatalf("unrelated ReplacementLease on public replacement in %s = %v, want ErrTxnConflict", mode, err)
			}
			if !mgr.ownsPrivateStagingCollection("stage_default_fresh", rLease.token, rLease.incarnation) {
				t.Fatalf("rejected unrelated ReplacementLease was erroneously released in %s", mode)
			}

			// Cross-DB installed state rejected by RollbackSwappedCollections.
			foreignState := []CollectionSwapInstalledState{{
				Target: "pub_tgt",
				Backup: "pub_tgt_bak_foreign",
				native: !legacy,
				db:     otherMgr.backingDB(),
			}}
			if _, err := mgr.RollbackSwappedCollections(foreignState, true); !errors.Is(err, ErrTxnConflict) {
				t.Fatalf("cross-DB RollbackSwappedCollections in %s = %v, want ErrTxnConflict", mode, err)
			}

			// Speculative backupLease released when ambiguous rollback definitively finds no swap.
			specLease := mgr.registerPrivateStagingLease("spec_unused_bak", 777)
			if !mgr.isPrivateStagingCollection("spec_unused_bak") {
				t.Fatalf("expected spec_unused_bak fenced before reconciliation")
			}
			specState := []CollectionSwapInstalledState{{
				Target:            "pub_tgt",
				Backup:            "spec_unused_bak",
				native:            !legacy,
				db:                mgr.backingDB(),
				nativeIncarnation: 999999,
				legacyIncarnation: 999999,
				backupLease:       specLease,
			}}
			if _, err := mgr.RollbackSwappedCollections(specState, false); err != nil {
				t.Fatalf("ambiguous no-op RollbackSwappedCollections in %s: %v", mode, err)
			}
			if mgr.isPrivateStagingCollection("spec_unused_bak") {
				t.Fatalf("speculative backupLease remained fenced after no-op rollback in %s", mode)
			}

			// Legacy persisted PrivateStaging must stay hidden from CollectionIncarnation
			// even if the in-memory reservation fence is cleared (e.g. read-only reopen).
			if legacy {
				mu, priv, _ := mgr.stagingFence()
				mu.Lock()
				savedRes, hadRes := (*priv)["stage_default_fresh"]
				delete(*priv, "stage_default_fresh")
				mu.Unlock()
				_, incErr := mgr.CollectionIncarnation("stage_default_fresh")
				mu.Lock()
				if hadRes {
					(*priv)["stage_default_fresh"] = savedRes
				}
				mu.Unlock()
				if !errors.Is(incErr, ErrCollectionNotFound) {
					t.Fatalf("legacy CollectionIncarnation on persisted PrivateStaging without live fence = %v, want ErrCollectionNotFound", incErr)
				}
			}

			// 2f. Callback-bearing temporary RLS policy restore & double BindTemporaryRLSPolicy
			//     must restore the original pre-lease policy on Drop() / swap consumption,
			//     and BindTemporaryRLSPolicy after Drop() must be a no-op.
			_, _, _, cbLease, err := mgr.CreatePrivateStagingCollection(CollectionMeta{
				Name:    "stage_cb_rls",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			})
			if err != nil {
				t.Fatalf("CreatePrivateStagingCollection stage_cb_rls: %v", err)
			}
			cbPolicy1 := RLSPolicy{
				Enabled:     true,
				TenantField: "tenant_a",
				ReadPredicate: func(_ context.Context, _ Principal, _ []byte) (bool, error) {
					return true, nil
				},
			}
			cbPolicy2 := RLSPolicy{
				Enabled:     true,
				TenantField: "tenant_b",
				ReadPredicate: func(_ context.Context, _ Principal, _ []byte) (bool, error) {
					return true, nil
				},
			}
			cbLease.BindTemporaryRLSPolicy(cbPolicy1)
			cbLease.BindTemporaryRLSPolicy(cbPolicy2)
			if p := mgr.CollectionRLSPolicy("stage_cb_rls"); !p.Enabled || p.TenantField != "tenant_b" {
				t.Fatalf("expected second temporary RLS policy active, got %+v", p)
			}
			if _, err := cbLease.Drop(); err != nil {
				t.Fatalf("cbLease.Drop: %v", err)
			}
			if p := mgr.CollectionRLSPolicy("stage_cb_rls"); p.Enabled {
				t.Fatalf("callback-bearing double-bound temporary RLS policy was not restored on Drop in %s: %+v", mode, p)
			}
			cbLease.BindTemporaryRLSPolicy(cbPolicy1)
			if p := mgr.CollectionRLSPolicy("stage_cb_rls"); p.Enabled {
				t.Fatalf("BindTemporaryRLSPolicy after Drop leaked policy in %s: %+v", mode, p)
			}

			// 2g. Native READ COMMITTED TrackReadSet point-read conflict on RenameCollectionIfTxFresh.
			if !legacy {
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    "rc_rename_src",
					Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
				}); err != nil {
					t.Fatalf("CreateCollection rc_rename_src: %v", err)
				}
				rcCol, err := mgr.OpenCollection("rc_rename_src")
				if err != nil {
					t.Fatalf("OpenCollection rc_rename_src: %v", err)
				}
				if _, err := rcCol.Insert([]byte("k1"), []byte(`{"v":1}`)); err != nil {
					t.Fatalf("Insert k1: %v", err)
				}
				rcTx, err := mgr.BeginTransaction(TransactionOptions{
					Isolation:    IsolationReadCommitted,
					TrackReadSet: true,
				})
				if err != nil {
					t.Fatalf("BeginTransaction rcTx: %v", err)
				}
				defer func() { _ = rcTx.Abort() }()
				if _, err := rcTx.Get("rc_rename_src", []byte("k1")); err != nil {
					t.Fatalf("rcTx.Get k1: %v", err)
				}
				if _, err := rcCol.Replace([]byte("k1"), []byte(`{"v":2}`)); err != nil {
					t.Fatalf("concurrent Replace k1: %v", err)
				}
				if err := rcTx.RefreshSnapshot(); err != nil {
					t.Fatalf("rcTx.RefreshSnapshot: %v", err)
				}
				if err := mgr.RenameCollectionIfTxFresh(rcTx, "rc_rename_src", "rc_rename_dst", false, true); !errors.Is(err, ErrTxnConflict) {
					t.Fatalf("native RenameCollectionIfTxFresh with stale tracked point read = %v, want ErrTxnConflict", err)
				}

				// 2h. Autoreview 6552771531 native checks:
				//     - Live WAL create + preflight reject PrivateStaging
				//     - Live WAL mutation + preflight reject unleased private staging names
				//     - Owner handle can create stored-doc JSON materializer on private staging
				privMeta := CollectionMeta{
					Name:           "wal_live_priv_reject",
					PrivateStaging: true,
					Options:        CollectionOptions{DocumentFormat: DocumentFormatJSON},
				}
				if err := mgr.PreflightNativeCommandWALCreate(privMeta); !errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
					t.Fatalf("PreflightNativeCommandWALCreate(PrivateStaging) = %v, want ErrNativeSemanticUnsupported", err)
				}
				if _, err := mgr.ApplyNativeCommandWALCreate(privMeta, false, nil); !errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
					t.Fatalf("ApplyNativeCommandWALCreate(PrivateStaging) = %v, want ErrNativeSemanticUnsupported", err)
				}
				ownerPrivCol, _, _, ownerPrivLease, err := mgr.CreatePrivateStagingCollection(CollectionMeta{
					Name:    "wal_mut_priv_owner",
					Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
				})
				if err != nil {
					t.Fatalf("CreatePrivateStagingCollection wal_mut_priv_owner: %v", err)
				}
				defer func() { _, _ = ownerPrivLease.Drop() }()
				if err := mgr.PreflightNativeCommandWALMutation("wal_mut_priv_owner", DocumentFormatJSON, commitlog.CommandKindCollectionInsertBatchByID, [][]byte{[]byte("k1")}, [][]byte{[]byte(`{"a":1}`)}); !errors.Is(err, tree.ErrKeyNotFound) {
					t.Fatalf("PreflightNativeCommandWALMutation on private staging = %v, want ErrKeyNotFound", err)
				}
				if _, err := mgr.ApplyNativeCommandWALMutation("wal_mut_priv_owner", DocumentFormatJSON, commitlog.CommandKindCollectionInsertBatchByID, [][]byte{[]byte("k1")}, [][]byte{[]byte(`{"a":1}`)}, false, nil); !errors.Is(err, tree.ErrKeyNotFound) {
					t.Fatalf("ApplyNativeCommandWALMutation on private staging = %v, want ErrKeyNotFound", err)
				}
				mat, err := ownerPrivCol.NewStoredDocumentJSONMaterializer()
				if err != nil {
					t.Fatalf("ownerPrivCol.NewStoredDocumentJSONMaterializer failed: %v", err)
				}
				_ = mat.Close()
			} else {
				// 2i. Legacy stale public handle cannot CreateIndex on a private staging incarnation.
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    "leg_idx_priv_rebind",
					Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
				}); err != nil {
					t.Fatalf("CreateCollection leg_idx_priv_rebind: %v", err)
				}
				staleIdxCol, err := mgr.OpenCollection("leg_idx_priv_rebind")
				if err != nil {
					t.Fatalf("OpenCollection leg_idx_priv_rebind: %v", err)
				}
				if _, err := mgr.DropCollection("leg_idx_priv_rebind"); err != nil {
					t.Fatalf("DropCollection leg_idx_priv_rebind: %v", err)
				}
				_, _, _, legIdxLease, err := mgr.CreatePrivateStagingCollection(CollectionMeta{
					Name:    "leg_idx_priv_rebind",
					Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
				})
				if err != nil {
					t.Fatalf("CreatePrivateStagingCollection leg_idx_priv_rebind: %v", err)
				}
				defer func() { _, _ = legIdxLease.Drop() }()
				if _, err := staleIdxCol.CreateIndex(IndexDefinition{Name: "idx_x", Field: "x", ValueType: IndexValueString}); !errors.Is(err, ErrCollectionNotFound) {
					t.Fatalf("stale public handle CreateIndex on legacy private staging = %v, want ErrCollectionNotFound", err)
				}
				if _, _, err := staleIdxCol.CreateTextIndex(TextIndexDefinition{Name: "txt_x", Fields: []TextIndexField{{Field: "x"}}}); err == nil {
					t.Fatalf("stale public handle CreateTextIndex on legacy private staging unexpectedly succeeded")
				}
			}

			// 2j. Private-replacement swap must NOT leak the private staging source name into public change stream events.
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    "cs_swap_tgt",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("CreateCollection cs_swap_tgt: %v", err)
			}
			_, csReplInc, _, csReplLease, err := mgr.CreatePrivateStagingCollection(CollectionMeta{
				Name:    "cs_swap_priv_secret_src",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			})
			if err != nil {
				t.Fatalf("CreatePrivateStagingCollection cs_swap_priv_secret_src: %v", err)
			}
			csCtx, csCancel := context.WithCancel(context.Background())
			defer csCancel()
			stream, err := mgr.Watch(csCtx, WatchOptions{})
			if err != nil {
				t.Fatalf("WatchChanges: %v", err)
			}
			defer func() { _ = stream.Close() }()
			if _, err := mgr.SwapCollections([]CollectionSwapSpec{{
				Target:                         "cs_swap_tgt",
				Replacement:                    "cs_swap_priv_secret_src",
				ExpectedReplacementIncarnation: csReplInc,
				ReplacementLease:               csReplLease,
			}}); err != nil {
				t.Fatalf("SwapCollections private repl with change stream in %s: %v", mode, err)
			}
			drainCtx, drainCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer drainCancel()
			for {
				ev, evErr := stream.Next(drainCtx)
				if evErr != nil {
					break
				}
				if ev.Collection == "cs_swap_priv_secret_src" || ev.ToCollection == "cs_swap_priv_secret_src" {
					t.Fatalf("private staging name leaked into change stream event in %s: %+v", mode, ev)
				}
			}

			// 2k. Internal review regressions:
			//     (i) Owner-handle CreateIndex / DropIndex preserves PrivateStaging: true on disk (both native & legacy).
			//     (ii) Stale public handle cannot read private staging via FindByIndex / FindByIndexRange / InspectNativeMeta / InspectNativeCatalogMetas.
			//     (iii) Legacy stale public handle cannot CreateTextIndex / DropTextIndex on private staging.
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    "priv_idx_fence",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("CreateCollection priv_idx_fence: %v", err)
			}
			staleFenceCol, err := mgr.OpenCollection("priv_idx_fence")
			if err != nil {
				t.Fatalf("OpenCollection priv_idx_fence: %v", err)
			}
			if _, err := staleFenceCol.CreateIndex(IndexDefinition{Name: "idx_k", Field: "k", ValueType: IndexValueString}); err != nil {
				t.Fatalf("staleFenceCol CreateIndex: %v", err)
			}
			staleTextCol, err := mgr.OpenCollection("priv_idx_fence")
			if err != nil {
				t.Fatalf("OpenCollection staleTextCol: %v", err)
			}
			if _, err := mgr.DropCollection("priv_idx_fence"); err != nil {
				t.Fatalf("DropCollection priv_idx_fence: %v", err)
			}
			ownerFenceCol, _, _, fenceLease, err := mgr.CreatePrivateStagingCollection(CollectionMeta{
				Name:    "priv_idx_fence",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			})
			if err != nil {
				t.Fatalf("CreatePrivateStagingCollection priv_idx_fence: %v", err)
			}
			defer func() { _, _ = fenceLease.Drop() }()
			if _, err := ownerFenceCol.Insert([]byte("s1"), []byte(`{"k":"secret","body":"alpha beta"}`)); err != nil {
				t.Fatalf("ownerFenceCol Insert: %v", err)
			}
			// Owner handle can CreateIndex and DropIndex, and PrivateStaging remains true!
			if _, err := ownerFenceCol.CreateIndex(IndexDefinition{Name: "idx_k", Field: "k", ValueType: IndexValueString}); err != nil {
				t.Fatalf("ownerFenceCol CreateIndex in %s: %v", mode, err)
			}
			if !ownerFenceCol.Meta().PrivateStaging {
				t.Fatalf("ownerFenceCol CreateIndex wiped PrivateStaging=false in %s", mode)
			}
			// CachedMeta must hide private staging in both native and legacy modes
			// (even after owner writes populated the shared write-domain cache).
			if leakedMeta, ok := mgr.CachedMeta("priv_idx_fence"); ok || leakedMeta != nil {
				t.Fatalf("mgr.CachedMeta leaked private staging collection in %s: ok=%v meta=%+v", mode, ok, leakedMeta)
			}
			if !legacy {
				// InspectNativeCatalogMetas must hide private staging collection.
				handled, iErr := mgr.InspectNativeCatalogMetas(func(name string, meta *CollectionMeta) bool {
					if name == "priv_idx_fence" {
						t.Fatalf("InspectNativeCatalogMetas leaked private staging collection %q", name)
					}
					return true
				})
				if iErr != nil || !handled {
					t.Fatalf("InspectNativeCatalogMetas = (%v, %v)", handled, iErr)
				}
				// Stale public handle InspectNativeMeta must reject private staging.
				if h, err := staleFenceCol.InspectNativeMeta(func(meta *CollectionMeta) error { return nil }); !h || !errors.Is(err, ErrCollectionNotFound) {
					t.Fatalf("stale public InspectNativeMeta = (%v, %v), want (true, ErrCollectionNotFound)", h, err)
				}
				// Stale public handle FindByIndex / FindByIndexRange must reject private staging.
				if _, err := staleFenceCol.FindByIndex("idx_k", "secret"); err == nil {
					t.Fatalf("stale public FindByIndex unexpectedly succeeded on private staging")
				}
				if _, _, err := staleFenceCol.FindByIndexRange("idx_k", IndexRangeOptions{Limit: 10}); err == nil {
					t.Fatalf("stale public FindByIndexRange unexpectedly succeeded on private staging")
				}
			} else {
				// Legacy stale public handle cannot CreateTextIndex on private staging (rejected with ErrCollectionNotFound or closed write domain).
				if _, _, err := staleTextCol.CreateTextIndex(TextIndexDefinition{Name: "txt_body", Fields: []TextIndexField{{Field: "body"}}}); err == nil {
					t.Fatalf("legacy stale public CreateTextIndex unexpectedly succeeded on private staging")
				}
			}
			// DropIndex on owner handle also preserves PrivateStaging=true.
			if _, err := ownerFenceCol.DropIndex("idx_k"); err != nil {
				t.Fatalf("ownerFenceCol DropIndex in %s: %v", mode, err)
			}
			if !ownerFenceCol.Meta().PrivateStaging {
				t.Fatalf("ownerFenceCol DropIndex wiped PrivateStaging=false in %s", mode)
			}

			// 2h. Autoreview regressions:
			//     (1) Native ListCollectionsBounded counts private staging entries
			//         against the inspection limit and sets truncated accurately.
			//     (2) Temporary backup RLS slots are removed (not retained as
			//         disabled tombstones) when no prior policy existed.
			//     (3) Cross-manager DropCollection (including NativeJSONManager.DropCollection)
			//         and cross-manager reverse swap restore temporary backup RLS on
			//         the originating manager without overwriting explicit policy changes.
			if !legacy {
				privMgr, _, cleanupPrivOnly := openSwapTestManager(t, false)
				defer cleanupPrivOnly()
				_, _, _, pl1, err := privMgr.CreatePrivateStagingCollection(CollectionMeta{
					Name:    "priv_only_1",
					Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
				})
				if err != nil {
					t.Fatalf("CreatePrivateStagingCollection priv_only_1: %v", err)
				}
				defer func() { _, _ = pl1.Drop() }()
				_, _, _, pl2, err := privMgr.CreatePrivateStagingCollection(CollectionMeta{
					Name:    "priv_only_2",
					Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
				})
				if err != nil {
					t.Fatalf("CreatePrivateStagingCollection priv_only_2: %v", err)
				}
				defer func() { _, _ = pl2.Drop() }()
				metas, trunc, err := privMgr.ListCollectionsBounded(1)
				if err != nil {
					t.Fatalf("ListCollectionsBounded(1) on private-only catalog: %v", err)
				}
				if len(metas) != 0 || !trunc {
					t.Fatalf("ListCollectionsBounded(1) on 2 private-only entries = (len=%d, trunc=%v), want (0, true)", len(metas), trunc)
				}
			}

			// Temporary RLS slot cleanup: repeated bind + restore removes temporary-only slots.
			mgrA, _, cleanupRls := openSwapTestManager(t, legacy)
			defer cleanupRls()
			mgrB := NewCollectionManager(mgrA.backingDB())
			defer func() { _ = mgrB.Close() }()
			for i := 0; i < 5; i++ {
				bName := fmt.Sprintf("tmp_rls_bak_%d", i)
				tok := mgrA.bindSwapBackupRLSPolicy(bName, RLSPolicy{Enabled: true, TenantField: "tenant"}, uint64(100+i))
				// Same-incarnation rebind preserves hadSlot=false.
				tok2 := mgrA.bindSwapBackupRLSPolicy(bName, RLSPolicy{Enabled: true, TenantField: "tenant2"}, uint64(100+i))
				if i%2 == 0 {
					mgrA.restoreSwapBackupRLSPolicyByToken(bName, tok2)
					_ = tok
				} else {
					mgrA.restoreSwapBackupRLSPolicyByIncarnation(bName, uint64(100+i))
				}
			}
			mgrA.rlsMu.RLock()
			slotCount := len(mgrA.rlsPolicies)
			mgrA.rlsMu.RUnlock()
			if slotCount != 0 || mgrA.rlsAnyEnabled.Load() {
				t.Fatalf("temporary-only RLS slots leaked in %s: slots=%d anyEnabled=%v", mode, slotCount, mgrA.rlsAnyEnabled.Load())
			}

			// Cross-manager drop restores originating manager's temporary backup RLS.
			if _, err := mgrA.CreateCollection(&CollectionMeta{Name: "xmgr_tgt", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}}); err != nil {
				t.Fatalf("CreateCollection xmgr_tgt: %v", err)
			}
			if _, err := mgrA.CreateCollection(&CollectionMeta{Name: "xmgr_repl", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}}); err != nil {
				t.Fatalf("CreateCollection xmgr_repl: %v", err)
			}
			mgrA.SetCollectionRLSPolicy("xmgr_tgt", RLSPolicy{Enabled: true, TenantField: "tenant"})
			swapResX, err := mgrA.SwapCollections([]CollectionSwapSpec{{
				Target:                    "xmgr_tgt",
				Replacement:               "xmgr_repl",
				Backup:                    "xmgr_bak",
				PreserveTargetRLSOnBackup: true,
			}})
			if err != nil {
				t.Fatalf("mgrA SwapCollections xmgr_bak in %s: %v", mode, err)
			}
			if !mgrA.CollectionRLSPolicy("xmgr_bak").Enabled {
				t.Fatalf("expected mgrA temporary RLS enabled on xmgr_bak in %s", mode)
			}
			if !legacy {
				// Direct NativeJSONManager.DropCollection (nil owner) must restore mgrA's RLS.
				if dropped, dErr := mgrB.nativeJSON.DropCollection("xmgr_bak"); dErr != nil || !dropped {
					t.Fatalf("nativeJSON.DropCollection xmgr_bak = (%v, %v)", dropped, dErr)
				}
			} else {
				if dropped, dErr := mgrB.DropCollection("xmgr_bak"); dErr != nil || !dropped {
					t.Fatalf("mgrB.DropCollection xmgr_bak = (%v, %v)", dropped, dErr)
				}
			}
			if mgrA.CollectionRLSPolicy("xmgr_bak").Enabled {
				t.Fatalf("cross-manager drop failed to restore originating mgrA backup RLS in %s", mode)
			}

			// Cross-manager reverse swap restores originating manager's temporary backup RLS,
			// while explicit SetCollectionRLSPolicy on the backup name is NOT overwritten.
			if _, err := mgrA.CreateCollection(&CollectionMeta{Name: "xmgr_repl2", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}}); err != nil {
				t.Fatalf("CreateCollection xmgr_repl2: %v", err)
			}
			if _, err := mgrA.SwapCollections([]CollectionSwapSpec{{
				Target:                    "xmgr_tgt",
				Replacement:               "xmgr_repl2",
				Backup:                    "xmgr_bak2",
				PreserveTargetRLSOnBackup: true,
			}}); err != nil {
				t.Fatalf("mgrA SwapCollections xmgr_bak2 in %s: %v", mode, err)
			}
			if !mgrA.CollectionRLSPolicy("xmgr_bak2").Enabled {
				t.Fatalf("expected mgrA temporary RLS enabled on xmgr_bak2 in %s", mode)
			}
			if _, err := mgrB.SwapCollections([]CollectionSwapSpec{{
				Target:      "xmgr_tgt",
				Replacement: "xmgr_bak2",
			}}); err != nil {
				t.Fatalf("mgrB reverse SwapCollections xmgr_bak2 in %s: %v", mode, err)
			}
			if mgrA.CollectionRLSPolicy("xmgr_bak2").Enabled {
				t.Fatalf("cross-manager reverse swap failed to restore mgrA backup RLS in %s", mode)
			}

			// Explicit policy change must NOT be overwritten by cross-manager drop.
			if _, err := mgrA.CreateCollection(&CollectionMeta{Name: "xmgr_repl3", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}}); err != nil {
				t.Fatalf("CreateCollection xmgr_repl3: %v", err)
			}
			if _, err := mgrA.SwapCollections([]CollectionSwapSpec{{
				Target:                    "xmgr_tgt",
				Replacement:               "xmgr_repl3",
				Backup:                    "xmgr_bak3",
				PreserveTargetRLSOnBackup: true,
			}}); err != nil {
				t.Fatalf("mgrA SwapCollections xmgr_bak3 in %s: %v", mode, err)
			}
			explicitPol := RLSPolicy{Enabled: true, TenantField: "explicit_org"}
			mgrA.SetCollectionRLSPolicy("xmgr_bak3", explicitPol)
			if dropped, dErr := mgrB.DropCollection("xmgr_bak3"); dErr != nil || !dropped {
				t.Fatalf("mgrB.DropCollection xmgr_bak3 = (%v, %v)", dropped, dErr)
			}
			if got := mgrA.CollectionRLSPolicy("xmgr_bak3"); !got.Enabled || got.TenantField != "explicit_org" {
				t.Fatalf("cross-manager drop overwrote explicit policy in %s: got %+v", mode, got)
			}
			_ = swapResX
		})
	}

	// Regression for treedb-autoreview 6554074602: releasing PrivateStagingLease
	// after an insert commits but before change-stream emission must NOT expose
	// the private staging collection name or payload to live watchers or history.
	for _, legacy := range []bool{false, true} {
		mode := "native"
		if legacy {
			mode = "legacy"
		}
		t.Run("change_stream_suppresses_private_staging_after_lease_release/"+mode, func(t *testing.T) {
			mgr, _, cleanup := openSwapTestManager(t, legacy)
			defer cleanup()
			if err := mgr.EnableChangeStreamHistory(64); err != nil {
				t.Fatalf("EnableChangeStreamHistory(%s): %v", mode, err)
			}
			watchCtx, cancelWatch := context.WithCancel(context.Background())
			defer cancelWatch()
			cs, err := mgr.Watch(watchCtx, WatchOptions{})
			if err != nil {
				t.Fatalf("Watch(%s): %v", mode, err)
			}
			defer func() { _ = cs.Close() }()

			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    "pub_sentinel",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("CreateCollection pub_sentinel(%s): %v", mode, err)
			}
			pubCol, err := mgr.OpenCollection("pub_sentinel")
			if err != nil {
				t.Fatalf("OpenCollection pub_sentinel(%s): %v", mode, err)
			}

			stageCol, _, _, lease, err := mgr.CreatePrivateStagingCollection(CollectionMeta{
				Name:    "priv_stage_cs_race",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			})
			if err != nil {
				t.Fatalf("CreatePrivateStagingCollection(%s): %v", mode, err)
			}
			released := false
			hook := func() {
				if !released {
					released = true
					lease.Release()
				}
			}
			stageCol.testBeforeInsertChangeStreamEmitHook.Store(&hook)
			if _, err := stageCol.Insert([]byte("s1"), []byte(`{"secret":"must_not_leak"}`)); err != nil {
				t.Fatalf("stageCol.Insert(%s): %v", mode, err)
			}
			stageCol.testBeforeInsertChangeStreamEmitHook.Store(nil)
			if !released {
				t.Fatalf("expected lease release hook to run between commit and change-stream emit in %s", mode)
			}
			if mgr.isPrivateStagingCollection("priv_stage_cs_race") {
				t.Fatalf("expected lease.Release() to clear live fence before emit check in %s", mode)
			}

			// Emit a sentinel public insert and verify the first event received
			// by the live watcher is pub_sentinel (zero leaked priv_stage_cs_race events).
			if _, err := pubCol.Insert([]byte("p1"), []byte(`{"ok":true}`)); err != nil {
				t.Fatalf("pubCol.Insert(%s): %v", mode, err)
			}
			evCtx, cancelEv := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancelEv()
			ev, evErr := cs.Next(evCtx)
			if evErr != nil {
				t.Fatalf("expected public sentinel change event in %s: %v", mode, evErr)
			}
			if ev.Collection != "pub_sentinel" {
				t.Fatalf("change stream leaked event before sentinel in %s: got collection=%q op=%q doc=%q", mode, ev.Collection, ev.OperationType, string(ev.FullDocument))
			}

			// Persisted/in-memory change-stream history must also contain zero events
			// for the private staging collection.
			hub := mgr.getChangeStreamHub()
			hub.mu.Lock()
			for _, histEv := range hub.history {
				if histEv.Collection == "priv_stage_cs_race" {
					hub.mu.Unlock()
					t.Fatalf("change-stream history leaked private staging event in %s: %+v", mode, histEv)
				}
			}
			hub.mu.Unlock()
		})
	}

	// Regression for treedb-autoreview 6554221960: legacy no-index buffered
	// Insert must reject post-Release writes on a private staging handle without
	// mutating the write domain buffer, while still allowing previously accepted
	// buffered rows to flush cleanly.
	t.Run("legacy_buffered_insert_rejected_after_lease_release", func(t *testing.T) {
		d, err := backenddb.Open(backenddb.Options{
			Dir:                    t.TempDir(),
			Durability:             backenddb.DurabilityWALOffRelaxed,
			DisableBackgroundPrune: true,
		})
		if err != nil {
			t.Fatalf("backenddb.Open: %v", err)
		}
		defer func() { _ = d.Close() }()
		mgr := NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()

		stageCol, _, _, lease, err := mgr.CreatePrivateStagingCollection(CollectionMeta{
			Name:    "priv_buf_json",
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		})
		if err != nil {
			t.Fatalf("CreatePrivateStagingCollection: %v", err)
		}
		if stageCol.writeDomain == nil {
			t.Fatalf("expected legacy relaxed-durability collection to have a writeDomain")
		}
		if _, err := stageCol.Insert([]byte("k1"), []byte(`{"v":1}`)); err != nil {
			t.Fatalf("stageCol.Insert k1 before Release: %v", err)
		}
		stageCol.writeDomain.mu.RLock()
		beforeCount := stageCol.writeDomain.count
		stageCol.writeDomain.mu.RUnlock()
		if beforeCount != 1 {
			t.Fatalf("expected k1 buffered in writeDomain (count=%d, want 1)", beforeCount)
		}

		lease.Release()

		if _, err := stageCol.Insert([]byte("k2"), []byte(`{"v":2}`)); err == nil {
			t.Fatalf("expected legacy buffered Insert after lease.Release() to fail")
		} else if !errors.Is(err, errCollectionNotFound) && !strings.Contains(err.Error(), "collection not found") {
			t.Fatalf("unexpected error for post-Release buffered Insert: %v", err)
		}

		stageCol.writeDomain.mu.RLock()
		afterCount := stageCol.writeDomain.count
		_, _, _, foundK2 := stageCol.writeDomain.table.GetEntry([]byte("k2"))
		stageCol.writeDomain.mu.RUnlock()
		if afterCount != 1 || foundK2 {
			t.Fatalf("rejected post-Release buffered Insert mutated writeDomain: count=%d foundK2=%v", afterCount, foundK2)
		}

		// Previously accepted buffered row must still flush cleanly via the shared
		// write-domain flusher without being blocked by the post-Release fence.
		if err := stageCol.Flush(); err != nil {
			t.Fatalf("Flush after post-Release rejection: %v", err)
		}
		stageCol.writeDomain.mu.RLock()
		flushedCount := stageCol.writeDomain.count
		stageCol.writeDomain.mu.RUnlock()
		if flushedCount != 0 {
			t.Fatalf("expected writeDomain count=0 after Flush, got %d", flushedCount)
		}
	})
}

func TestCommitWithCollectionSwaps_SerializableScanOnWrittenCollectionDetectsConcurrentInsert(t *testing.T) {
	d, err := backenddb.Open(backenddb.Options{
		Dir:                    t.TempDir(),
		Durability:             backenddb.DurabilityWALOnRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("backenddb.Open: %v", err)
	}
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	for _, name := range []string{"swap_a", "swap_b"} {
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    name,
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection %s: %v", name, err)
		}
	}
	colA, err := mgr.OpenCollection("swap_a")
	if err != nil {
		t.Fatalf("OpenCollection swap_a: %v", err)
	}
	if _, err := colA.Insert([]byte("a1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("insert swap_a: %v", err)
	}
	colB, err := mgr.OpenCollection("swap_b")
	if err != nil {
		t.Fatalf("OpenCollection swap_b: %v", err)
	}
	if _, err := colB.Insert([]byte("b0"), []byte(`{"v":0}`)); err != nil {
		t.Fatalf("insert swap_b: %v", err)
	}

	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationSerializable})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	// Pin swap_a and perform a serializable scan + write on swap_b.
	if _, err := tx.Get("swap_a", []byte("a1")); err != nil {
		t.Fatalf("tx.Get swap_a: %v", err)
	}
	if _, err := tx.Scan("swap_b", 10, func(DocumentRecord) (bool, error) { return true, nil }); err != nil {
		t.Fatalf("tx.Scan swap_b: %v", err)
	}
	if _, err := tx.Insert("swap_b", []byte("b1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("tx.Insert swap_b b1: %v", err)
	}

	stageCol, stageInc, _, lease, err := mgr.CreatePrivateStagingCollection(CollectionMeta{
		Name:    "swap_a_stage",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	})
	if err != nil {
		t.Fatalf("CreatePrivateStagingCollection: %v", err)
	}
	defer func() {
		_, _ = lease.Drop()
		lease.Release()
	}()
	if _, err := stageCol.Insert([]byte("a1"), []byte(`{"v":2}`)); err != nil {
		t.Fatalf("stageCol.Insert: %v", err)
	}

	// Concurrent direct insert into swap_b on a disjoint key b2 must break the
	// serializable scan expectation on swap_b during combined swap+DML commit.
	if _, err := colB.Insert([]byte("b2"), []byte(`{"v":2}`)); err != nil {
		t.Fatalf("concurrent insert swap_b b2: %v", err)
	}

	_, err = tx.CommitWithCollectionSwaps(context.Background(), []CollectionSwapSpec{{
		Target:                         "swap_a",
		Replacement:                    "swap_a_stage",
		ExpectedReplacementIncarnation: stageInc,
		ReplacementLease:               lease,
	}})
	if !errors.Is(err, ErrTxnConflict) {
		t.Fatalf("CommitWithCollectionSwaps err=%v, want ErrTxnConflict", err)
	}

	// Neither swap_a nor swap_b should reflect the aborted transaction.
	gotA, err := colA.Get([]byte("a1"))
	if err != nil || string(gotA) != `{"v":1}` {
		t.Fatalf("swap_a a1 = (%q, %v), want {\"v\":1}", string(gotA), err)
	}
	if gotB1, bErr := colB.Get([]byte("b1")); bErr == nil && len(gotB1) > 0 {
		t.Fatalf("aborted b1 leaked into swap_b: %q", string(gotB1))
	}
}

func TestCommitWithCollectionSwaps_LegacyTargetWithoutIncarnation(t *testing.T) {
	mgr, _, cleanup := openSwapTestManager(t, true)
	defer cleanup()

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "legacy_noinc",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection legacy_noinc: %v", err)
	}
	col, err := mgr.OpenCollection("legacy_noinc")
	if err != nil {
		t.Fatalf("OpenCollection legacy_noinc: %v", err)
	}
	if _, err := col.Insert([]byte("k1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("Insert legacy_noinc: %v", err)
	}

	// Ensure legacy_noinc has no persisted incarnation record (pre-incarnation legacy table).
	snap0 := mgr.db.AcquireSnapshot()
	if snap0 == nil {
		t.Fatalf("AcquireSnapshot nil")
	}
	inc0, err := loadLegacyCatalogIncarnation(snap0, "legacy_noinc")
	_ = snap0.Close()
	if err != nil {
		t.Fatalf("loadLegacyCatalogIncarnation: %v", err)
	}
	if inc0 != 0 {
		// Remove persisted incarnation to simulate a pre-incarnation legacy collection.
		if _, _, err := mgr.db.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder(nil, func([]uint64) (iterator.UnsafeIterator, error) {
			return &systemTargetIterator{
				entries: []systemTargetEntry{{
					key:   []byte(nativeCatalogIncarnationPrefix + "legacy_noinc"),
					flags: node.FlagTombstone,
				}},
			}, nil
		}); err != nil {
			t.Fatalf("clear incarnation: %v", err)
		}
	}

	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationRepeatableRead})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	if _, err := tx.Get("legacy_noinc", []byte("k1")); err != nil {
		t.Fatalf("tx.Get legacy_noinc: %v", err)
	}

	stageCol, stageInc, _, lease, err := mgr.CreatePrivateStagingCollection(CollectionMeta{
		Name:    "legacy_noinc_stage",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	})
	if err != nil {
		t.Fatalf("CreatePrivateStagingCollection: %v", err)
	}
	defer func() {
		_, _ = lease.Drop()
		lease.Release()
	}()
	if _, err := stageCol.Insert([]byte("k1"), []byte(`{"v":2}`)); err != nil {
		t.Fatalf("stageCol.Insert: %v", err)
	}

	res, err := tx.CommitWithCollectionSwaps(context.Background(), []CollectionSwapSpec{{
		Target:                         "legacy_noinc",
		Replacement:                    "legacy_noinc_stage",
		Backup:                         "legacy_noinc_bak",
		ExpectedReplacementIncarnation: stageInc,
		ReplacementLease:               lease,
		FenceBackupPrivateStaging:      true,
	}})
	if err != nil {
		t.Fatalf("CommitWithCollectionSwaps on pre-incarnation legacy target failed: %v", err)
	}
	if len(res.Installed) != 1 || res.Installed[0].BackupLease() == nil || res.Installed[0].BackupIncarnation() == 0 {
		t.Fatalf("expected fenced backup with allocated incarnation, got %+v", res.Installed)
	}
	bakLease := res.Installed[0].BackupLease()
	defer func() {
		_, _ = bakLease.Drop()
		bakLease.Release()
	}()

	got, err := col.Get([]byte("k1"))
	if err != nil || string(got) != `{"v":2}` {
		t.Fatalf("post-swap legacy_noinc k1 = (%q, %v), want {\"v\":2}", string(got), err)
	}
}

func TestCheckCollectionUnchanged_LegacyTargetWithoutIncarnation(t *testing.T) {
	mgr, _, cleanup := openSwapTestManager(t, true)
	defer cleanup()

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "legacy_unchanged_noinc",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("legacy_unchanged_noinc")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.Insert([]byte("k1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	// Remove persisted incarnation to simulate a pre-incarnation legacy collection.
	if _, _, err := mgr.db.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder(nil, func([]uint64) (iterator.UnsafeIterator, error) {
		return &systemTargetIterator{
			entries: []systemTargetEntry{{
				key:   []byte(nativeCatalogIncarnationPrefix + "legacy_unchanged_noinc"),
				flags: node.FlagTombstone,
			}},
		}, nil
	}); err != nil {
		t.Fatalf("clear incarnation: %v", err)
	}

	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationRepeatableRead})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	if _, err := tx.Get("legacy_unchanged_noinc", []byte("k1")); err != nil {
		t.Fatalf("tx.Get: %v", err)
	}
	// Unchanged legacy collection without incarnation must pass CheckCollectionUnchanged.
	if err := tx.CheckCollectionUnchanged("legacy_unchanged_noinc"); err != nil {
		t.Fatalf("CheckCollectionUnchanged on unchanged legacy collection failed: %v", err)
	}

	// Assigning a new live incarnation (e.g. concurrent swap/recreate) must conflict.
	incRec, err := nativeCatalogIdentityRecord(99, false)
	if err != nil {
		t.Fatalf("nativeCatalogIdentityRecord: %v", err)
	}
	if _, _, err := mgr.db.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder(nil, func([]uint64) (iterator.UnsafeIterator, error) {
		return &systemTargetIterator{
			entries: []systemTargetEntry{{
				key:   []byte(nativeCatalogIncarnationPrefix + "legacy_unchanged_noinc"),
				value: incRec[:],
			}},
		}, nil
	}); err != nil {
		t.Fatalf("assign live incarnation: %v", err)
	}
	if err := tx.CheckCollectionUnchanged("legacy_unchanged_noinc"); !errors.Is(err, ErrTxnConflict) {
		t.Fatalf("CheckCollectionUnchanged after live incarnation assignment = %v, want ErrTxnConflict", err)
	}

	// Pre-incarnation legacy template-v1 collection must also succeed through
	// StageDropCollection's ErrTxnUnsupportedSchema fallback when unchanged,
	// and conflict once a live incarnation is assigned.
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "legacy_tpl_noinc",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
	}); err != nil {
		t.Fatalf("CreateCollection legacy_tpl_noinc: %v", err)
	}
	if _, _, err := mgr.db.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder(nil, func([]uint64) (iterator.UnsafeIterator, error) {
		return &systemTargetIterator{
			entries: []systemTargetEntry{{
				key:   []byte(nativeCatalogIncarnationPrefix + "legacy_tpl_noinc"),
				flags: node.FlagTombstone,
			}},
		}, nil
	}); err != nil {
		t.Fatalf("clear template-v1 incarnation: %v", err)
	}
	txDrop, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationRepeatableRead})
	if err != nil {
		t.Fatalf("BeginTransaction txDrop: %v", err)
	}
	defer func() { _ = txDrop.Abort() }()
	if err := txDrop.StageDropCollection("legacy_tpl_noinc"); err != nil {
		t.Fatalf("StageDropCollection on pre-incarnation legacy template-v1 failed: %v", err)
	}
	if err := txDrop.CheckCollectionUnchanged("legacy_tpl_noinc"); err != nil {
		t.Fatalf("CheckCollectionUnchanged on staged-drop legacy template-v1 failed: %v", err)
	}
	tplIncRec, err := nativeCatalogIdentityRecord(101, false)
	if err != nil {
		t.Fatalf("nativeCatalogIdentityRecord(101): %v", err)
	}
	if _, _, err := mgr.db.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder(nil, func([]uint64) (iterator.UnsafeIterator, error) {
		return &systemTargetIterator{
			entries: []systemTargetEntry{{
				key:   []byte(nativeCatalogIncarnationPrefix + "legacy_tpl_noinc"),
				value: tplIncRec[:],
			}},
		}, nil
	}); err != nil {
		t.Fatalf("assign live template-v1 incarnation: %v", err)
	}
	if err := txDrop.CheckCollectionUnchanged("legacy_tpl_noinc"); !errors.Is(err, ErrTxnConflict) {
		t.Fatalf("CheckCollectionUnchanged after template-v1 incarnation assignment = %v, want ErrTxnConflict", err)
	}
}

func TestTransaction_StagePatchDocumentsPreservesUntouchedRebases(t *testing.T) {
	mgr, _, cleanup := openSwapTestManager(t, false)
	defer cleanup()

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "patch_rebase",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("patch_rebase")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	for _, id := range []string{"k1", "k2", "k3"} {
		if _, err := col.Insert([]byte(id), []byte(`{"n":1}`)); err != nil {
			t.Fatalf("Insert %s: %v", id, err)
		}
	}

	incDoc := func(delta int) func([]byte) ([]byte, bool, error) {
		return func(cur []byte) ([]byte, bool, error) {
			var m map[string]int
			if err := json.Unmarshal(cur, &m); err != nil {
				return nil, false, err
			}
			m["n"] += delta
			out, err := json.Marshal(m)
			return out, true, err
		}
	}

	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	// Stage an indexed rebase batch touching k1 and k2 with a commit cleanup hook.
	cleanupCount := 0
	idxFn := func(i int, cur []byte) ([]byte, bool, error) {
		return incDoc(10)(cur)
	}
	if matched, err := tx.StageReadCommittedRebaseBatchIndexed(
		"patch_rebase",
		[][]byte{[]byte("k1"), []byte("k2")},
		idxFn,
		idxFn,
		func() { cleanupCount++ },
	); err != nil || matched != 2 {
		t.Fatalf("StageReadCommittedRebaseBatchIndexed: matched=%d err=%v", matched, err)
	}

	// Stage a closure-backed rebase touching k3.
	if matched, err := tx.StageReadCommittedRebaseBatchReadOnly(
		"patch_rebase",
		[][]byte{[]byte("k3")},
		func(_ int, cur []byte) ([]byte, bool, error) {
			return incDoc(100)(cur)
		},
		func(_ int) TxnReadCommittedRebaseFunc {
			return incDoc(100)
		},
	); err != nil || matched != 1 {
		t.Fatalf("StageReadCommittedRebaseBatchReadOnly: matched=%d err=%v", matched, err)
	}

	// Patch ONLY k1 via StagePatchDocuments; k2 (indexed rebase) and k3 (closure rebase)
	// must keep their staged rebases and batch cleanup registration intact.
	if err := tx.StagePatchDocuments("patch_rebase", []DocumentRecord{
		{ID: []byte("k1"), Document: []byte(`{"n":500}`)},
	}); err != nil {
		t.Fatalf("StagePatchDocuments: %v", err)
	}

	tx.mu.Lock()
	st := tx.lookupColLocked("patch_rebase")
	if st == nil || st.indexedRebaseCount != 1 {
		cnt := 0
		if st != nil {
			cnt = st.indexedRebaseCount
		}
		tx.mu.Unlock()
		t.Fatalf("indexedRebaseCount after partial patch = %d, want 1", cnt)
	}
	tx.mu.Unlock()

	// Concurrently update untouched k2 and k3 before tx commits so both rebases must run.
	tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction tx2: %v", err)
	}
	if _, _, err := tx2.Update("patch_rebase", []byte("k2"), func([]byte) ([]byte, bool, error) {
		return []byte(`{"n":5}`), true, nil
	}); err != nil {
		_ = tx2.Abort()
		t.Fatalf("tx2 Update k2: %v", err)
	}
	if _, _, err := tx2.Update("patch_rebase", []byte("k3"), func([]byte) ([]byte, bool, error) {
		return []byte(`{"n":7}`), true, nil
	}); err != nil {
		_ = tx2.Abort()
		t.Fatalf("tx2 Update k3: %v", err)
	}
	if err := tx2.Commit(context.Background()); err != nil {
		t.Fatalf("tx2 Commit: %v", err)
	}

	if err := tx.Commit(context.Background()); err != nil {
		t.Fatalf("tx Commit with preserved rebases failed: %v", err)
	}
	if cleanupCount != 1 {
		t.Fatalf("indexed rebase batch cleanupCount = %d, want 1", cleanupCount)
	}

	for id, want := range map[string]int{"k1": 500, "k2": 15, "k3": 107} {
		raw, err := col.Get([]byte(id))
		if err != nil {
			t.Fatalf("col.Get %s: %v", id, err)
		}
		var m map[string]int
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatalf("unmarshal %s (%q): %v", id, string(raw), err)
		}
		if m["n"] != want {
			t.Fatalf("%s n = %d, want %d (raw=%q)", id, m["n"], want, string(raw))
		}
	}
}

func TestCollectionManagerClose_ReleasesOwnedPrivateStagingReservations(t *testing.T) {
	dir := t.TempDir()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()

	mgr1 := NewCollectionManager(d)
	// Create a private staging collection on mgr1 and intentionally do NOT
	// release the returned lease before closing mgr1.
	_, inc, _, lease, err := mgr1.CreatePrivateStagingCollection(CollectionMeta{
		Name:    "close_reclaim_stage",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	})
	if err != nil || inc == 0 || lease == nil {
		t.Fatalf("CreatePrivateStagingCollection: inc=%d lease=%v err=%v", inc, lease, err)
	}

	// While mgr1 is still open, a sibling manager on the same backing DB must
	// see the active reservation and NOT reclaim it.
	mgr2 := NewCollectionManager(d)
	if !mgr2.isPrivateStagingCollection("close_reclaim_stage") {
		_ = mgr2.Close()
		_ = mgr1.Close()
		t.Fatalf("expected active reservation visible to sibling manager while mgr1 open")
	}
	_ = mgr2.Close()

	// Closing mgr1 without closing d must release mgr1's reservation while
	// leaving the persisted PrivateStaging marker intact so mgr3 reclaims it.
	if err := mgr1.Close(); err != nil {
		t.Fatalf("mgr1.Close: %v", err)
	}
	mgr3 := NewCollectionManager(d)
	defer func() { _ = mgr3.Close() }()
	if mgr3.isPrivateStagingCollection("close_reclaim_stage") {
		t.Fatalf("stale reservation remained after mgr1.Close")
	}
	if _, err := mgr3.CollectionIncarnation("close_reclaim_stage"); !errors.Is(err, ErrCollectionNotFound) {
		t.Fatalf("expected mgr3 startup reclamation to drop close_reclaim_stage, got err=%v", err)
	}
}

func TestSwapCollections_LegacyBackupIncarnationSerializationReplayAndRLS(t *testing.T) {
	t.Run("bind_rejects_zero_incarnation_enabled_rls", func(t *testing.T) {
		mgr, _, cleanup := openSwapTestManager(t, true)
		defer cleanup()

		tok := mgr.bindSwapBackupRLSPolicy("zero_inc_bak", RLSPolicy{
			Enabled:     true,
			TenantField: "tenant_id",
		}, 0)
		if tok != 0 {
			t.Fatalf("bindSwapBackupRLSPolicy(enabled, inc=0) = %d, want 0", tok)
		}
		if pol := mgr.CollectionRLSPolicy("zero_inc_bak"); pol.Enabled {
			t.Fatalf("expected zero-incarnation enabled backup RLS policy to be rejected, got %+v", pol)
		}
	})

	t.Run("wal_replay_preserves_backup_incarnations", func(t *testing.T) {
		cases := []struct {
			name        string
			withTxn     bool
			fenced      bool
			allocBackup bool
		}{
			{name: "swaps_only_fenced", withTxn: false, fenced: true, allocBackup: true},
			{name: "swaps_only_rls_only", withTxn: false, fenced: false, allocBackup: true},
			{name: "with_txn_fenced", withTxn: true, fenced: true, allocBackup: true},
			{name: "with_txn_rls_only", withTxn: true, fenced: false, allocBackup: true},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				dir := t.TempDir()
				// Seed base DB without Command-WAL, strip target's persisted
				// incarnation to simulate a pre-incarnation legacy table, then
				// enable Command-WAL v2 and append an unapplied V3 swap frame.
				db1, err := backenddb.Open(backenddb.Options{
					Dir:        dir,
					Durability: backenddb.DurabilityDurable,
				})
				if err != nil {
					t.Fatalf("backenddb.Open: %v", err)
				}
				mgr1 := NewCollectionManager(db1)
				for _, cname := range []string{"preinc_t", "preinc_r", "preinc_dml"} {
					if _, err := mgr1.CreateCollection(&CollectionMeta{
						Name:    cname,
						Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
					}); err != nil {
						t.Fatalf("CreateCollection %s: %v", cname, err)
					}
				}
				if _, _, err := db1.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder(nil, func([]uint64) (iterator.UnsafeIterator, error) {
					return &systemTargetIterator{
						entries: []systemTargetEntry{{
							key:   []byte(nativeCatalogIncarnationPrefix + "preinc_t"),
							flags: node.FlagTombstone,
						}},
					}, nil
				}); err != nil {
					t.Fatalf("strip preinc_t incarnation: %v", err)
				}
				snapBefore := db1.AcquireSnapshot()
				rawNextBefore, foundBefore, err := getSystemValue(snapBefore, nativeCatalogNextIncarnationKey)
				_ = snapBefore.Close()
				if err != nil || !foundBefore {
					t.Fatalf("read next incarnation before: found=%v err=%v", foundBefore, err)
				}
				nextBefore, err := nativeCatalogIdentityValue(rawNextBefore, true)
				if err != nil {
					t.Fatalf("decode next incarnation before: %v", err)
				}
				if err := mgr1.Close(); err != nil {
					t.Fatalf("mgr1.Close: %v", err)
				}
				if err := db1.Close(); err != nil {
					t.Fatalf("db1.Close: %v", err)
				}
				if err := saveCollectionCommandWALFormat(dir); err != nil {
					t.Fatalf("saveCollectionCommandWALFormat: %v", err)
				}
				nextLSN := uint64(1)

				swapEntry := commitlog.CatalogSwapCollectionEntry{
					Target:                    "preinc_t",
					Replacement:               "preinc_r",
					Backup:                    "preinc_bak",
					FenceBackupPrivateStaging: tc.fenced,
					AllocateBackupIncarnation: tc.allocBackup,
				}
				var txnBatches []commitlog.CollectionTxnBatch
				if tc.withTxn {
					txnBatches = []commitlog.CollectionTxnBatch{{
						Collection: "preinc_dml",
						Puts: []commitlog.CollectionDocument{
							{ID: []byte("k1"), Document: []byte(`{"v":"replayed"}`)},
						},
					}}
				}
				payload, err := commitlog.EncodeCatalogSwapCollectionsWithTxnPayload([]commitlog.CatalogSwapCollectionEntry{swapEntry}, txnBatches)
				if err != nil {
					t.Fatalf("EncodeCatalogSwapCollectionsWithTxnPayload: %v", err)
				}
				writeCollectionCommandWALFrame(t, dir, nextLSN, commitlog.CommandKindCatalogSwapCollections, commitlog.PayloadFormatCatalogSwapCollectionsV1, payload)

				db2 := openCollectionCommandWALDB(t, dir)
				defer func() { _ = db2.Close() }()

				snapAfter := db2.AcquireSnapshot()
				bakInc, err := loadLegacyCatalogIncarnation(snapAfter, "preinc_bak")
				rawNextAfter, foundAfter, nextErr := getSystemValue(snapAfter, nativeCatalogNextIncarnationKey)
				_ = snapAfter.Close()
				if err != nil {
					t.Fatalf("loadLegacyCatalogIncarnation(preinc_bak): %v", err)
				}
				if bakInc != nextBefore {
					t.Fatalf("replayed backup incarnation = %d, want %d", bakInc, nextBefore)
				}
				if nextErr != nil || !foundAfter {
					t.Fatalf("read next incarnation after replay: found=%v err=%v", foundAfter, nextErr)
				}
				nextAfter, err := nativeCatalogIdentityValue(rawNextAfter, true)
				if err != nil || nextAfter != nextBefore+1 {
					t.Fatalf("next incarnation after replay = (%d, %v), want %d", nextAfter, err, nextBefore+1)
				}

				mgr2 := NewCollectionManager(db2)
				defer func() { _ = mgr2.Close() }()
				if tc.fenced {
					if _, err := mgr2.CollectionIncarnation("preinc_bak"); !errors.Is(err, ErrCollectionNotFound) {
						t.Fatalf("expected fenced replayed backup to be reclaimed on manager startup, got err=%v", err)
					}
				} else {
					gotInc, err := mgr2.CollectionIncarnation("preinc_bak")
					if err != nil || gotInc != bakInc {
						t.Fatalf("expected unfenced RLS backup to retain incarnation %d, got (%d, %v)", bakInc, gotInc, err)
					}
				}
				if tc.withTxn {
					dCol, err := mgr2.OpenCollection("preinc_dml")
					if err != nil {
						t.Fatalf("OpenCollection preinc_dml: %v", err)
					}
					raw, err := dCol.Get([]byte("k1"))
					if err != nil || !bytes.Contains(raw, []byte(`"replayed"`)) {
						t.Fatalf("preinc_dml[k1] = (%q, %v), want replayed", raw, err)
					}
				}
			})
		}
	})

	t.Run("concurrent_create_and_preincarnation_swap_distinct_incarnations", func(t *testing.T) {
		mgr, _, cleanup := openSwapTestManager(t, true)
		defer cleanup()

		const iters = 8
		for i := 0; i < iters; i++ {
			tName := fmt.Sprintf("conc_t_%d", i)
			rName := fmt.Sprintf("conc_r_%d", i)
			for _, n := range []string{tName, rName} {
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    n,
					Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
				}); err != nil {
					t.Fatalf("CreateCollection %s: %v", n, err)
				}
			}
			if _, _, err := mgr.db.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder(nil, func([]uint64) (iterator.UnsafeIterator, error) {
				return &systemTargetIterator{
					entries: []systemTargetEntry{{
						key:   []byte(nativeCatalogIncarnationPrefix + tName),
						flags: node.FlagTombstone,
					}},
				}, nil
			}); err != nil {
				t.Fatalf("strip incarnation %s: %v", tName, err)
			}
		}

		var wg sync.WaitGroup
		errCh := make(chan error, 2*iters)
		bakIncs := make([]uint64, iters)
		for i := 0; i < iters; i++ {
			i := i
			wg.Add(2)
			go func() {
				defer wg.Done()
				res, err := mgr.SwapCollections([]CollectionSwapSpec{{
					Target:                    fmt.Sprintf("conc_t_%d", i),
					Replacement:               fmt.Sprintf("conc_r_%d", i),
					Backup:                    fmt.Sprintf("conc_b_%d", i),
					FenceBackupPrivateStaging: true,
				}})
				if err != nil || !res.Published || len(res.Installed) != 1 {
					errCh <- fmt.Errorf("SwapCollections(%d): res=%+v err=%v", i, res, err)
					return
				}
				bakIncs[i] = res.Installed[0].BackupIncarnation()
				if l := res.Installed[0].BackupLease(); l != nil {
					l.Release()
				}
			}()
			go func() {
				defer wg.Done()
				var lastErr error
				for attempt := 0; attempt < 64; attempt++ {
					_, lastErr = mgr.CreateCollection(&CollectionMeta{
						Name:    fmt.Sprintf("conc_other_%d", i),
						Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
					})
					if lastErr == nil {
						return
					}
					if !isRetriableOrderedRootPublishConflict(lastErr) && !isConcurrentRootModification(lastErr) {
						break
					}
					time.Sleep(time.Millisecond)
				}
				errCh <- fmt.Errorf("CreateCollection(conc_other_%d): %w", i, lastErr)
			}()
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatal(err)
		}

		snap := mgr.db.AcquireSnapshot()
		defer func() { _ = snap.Close() }()
		rawNext, found, err := getSystemValue(snap, nativeCatalogNextIncarnationKey)
		if err != nil || !found {
			t.Fatalf("read next incarnation: found=%v err=%v", found, err)
		}
		nextInc, err := nativeCatalogIdentityValue(rawNext, true)
		if err != nil {
			t.Fatalf("decode next incarnation: %v", err)
		}
		seen := make(map[uint64]string)
		checkUnique := func(name string, inc uint64) {
			t.Helper()
			if inc == 0 {
				t.Fatalf("%s has zero incarnation", name)
			}
			if inc >= nextInc {
				t.Fatalf("%s incarnation %d >= nextInc %d", name, inc, nextInc)
			}
			if prev, dup := seen[inc]; dup {
				t.Fatalf("duplicate incarnation %d shared by %s and %s", inc, prev, name)
			}
			seen[inc] = name
		}
		for i := 0; i < iters; i++ {
			bName := fmt.Sprintf("conc_b_%d", i)
			bInc, err := loadLegacyCatalogIncarnation(snap, bName)
			if err != nil {
				t.Fatalf("loadLegacyCatalogIncarnation(%s): %v", bName, err)
			}
			if bInc != bakIncs[i] {
				t.Fatalf("%s persisted inc=%d != installed inc=%d", bName, bInc, bakIncs[i])
			}
			checkUnique(bName, bInc)

			oName := fmt.Sprintf("conc_other_%d", i)
			oInc, err := loadLegacyCatalogIncarnation(snap, oName)
			if err != nil {
				t.Fatalf("loadLegacyCatalogIncarnation(%s): %v", oName, err)
			}
			checkUnique(oName, oInc)
		}
	})
}

func TestAutoreview6556705771_SwapUnincorporatedWritesAndPinnedStagingPrivacy(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		mode := "native"
		if legacy {
			mode = "legacy"
		}
		t.Run(mode, func(t *testing.T) {
			mgr, _, cleanup := openSwapTestManager(t, legacy)
			defer cleanup()

			// 1. PRRT_kwDOWSOVKs7KWh6c: Reject CommitWithSwaps when:
			//    (a) swap target has staged DROP+CREATE + buffered writes without TargetWritesIncorporated
			//    (b) non-target staged-created collection has buffered writes
			//    (c) non-target schema-altered collection has buffered writes
			for _, name := range []string{"tgt_recreate", "other_alter", "repl_a", "repl_b", "repl_c"} {
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    name,
					Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
				}); err != nil {
					t.Fatalf("CreateCollection(%s): %v", name, err)
				}
			}

			// 1a. Staged DROP+CREATE on swap target with buffered writes and TargetWritesIncorporated=false.
			tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationRepeatableRead})
			if err != nil {
				t.Fatalf("Begin tx1: %v", err)
			}
			if _, err := tx1.Get("tgt_recreate", []byte("seed")); err != nil {
				t.Fatalf("tx1 prime read: %v", err)
			}
			if err := tx1.StageDropCollection("tgt_recreate"); err != nil {
				t.Fatalf("StageDropCollection: %v", err)
			}
			if err := tx1.StageCreateCollection(CollectionMeta{
				Name:    "tgt_recreate",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("StageCreateCollection: %v", err)
			}
			if _, err := tx1.Insert("tgt_recreate", []byte("lost_row"), []byte(`{"id":1}`)); err != nil {
				t.Fatalf("tx1 Insert staged recreated target: %v", err)
			}
			if _, err := tx1.CommitWithCollectionSwaps(context.Background(), []CollectionSwapSpec{{
				Target:                   "tgt_recreate",
				Replacement:              "repl_a",
				TargetWritesIncorporated: false,
			}}); !errors.Is(err, ErrTxnConflict) {
				t.Fatalf("CommitWithCollectionSwaps staged-recreated target without TargetWritesIncorporated = %v, want ErrTxnConflict", err)
			}

			// 1b. Non-target staged-created collection with buffered writes.
			tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationRepeatableRead})
			if err != nil {
				t.Fatalf("Begin tx2: %v", err)
			}
			if _, err := tx2.Get("tgt_recreate", []byte("seed")); err != nil {
				t.Fatalf("tx2 prime read: %v", err)
			}
			if err := tx2.StageCreateCollection(CollectionMeta{
				Name:    "unswapped_created",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("StageCreateCollection unswapped_created: %v", err)
			}
			if _, err := tx2.Insert("unswapped_created", []byte("k1"), []byte(`{"id":1}`)); err != nil {
				t.Fatalf("tx2 Insert unswapped_created: %v", err)
			}
			if _, err := tx2.CommitWithCollectionSwaps(context.Background(), []CollectionSwapSpec{{
				Target:      "tgt_recreate",
				Replacement: "repl_b",
			}}); !errors.Is(err, ErrTxnConflict) {
				t.Fatalf("CommitWithCollectionSwaps with non-target staged-created writes = %v, want ErrTxnConflict", err)
			}

			// 1c. Non-target schema-altered collection with buffered writes.
			tx3, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationRepeatableRead})
			if err != nil {
				t.Fatalf("Begin tx3: %v", err)
			}
			if _, err := tx3.Get("tgt_recreate", []byte("seed")); err != nil {
				t.Fatalf("tx3 prime read: %v", err)
			}
			if err := tx3.StageAlterMeta("other_alter", CollectionMeta{
				Name:    "other_alter",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("StageAlterMeta other_alter: %v", err)
			}
			if _, err := tx3.Insert("other_alter", []byte("k1"), []byte(`{"id":1}`)); err != nil {
				t.Fatalf("tx3 Insert other_alter: %v", err)
			}
			if _, err := tx3.CommitWithCollectionSwaps(context.Background(), []CollectionSwapSpec{{
				Target:      "tgt_recreate",
				Replacement: "repl_c",
			}}); !errors.Is(err, ErrTxnConflict) {
				t.Fatalf("CommitWithCollectionSwaps with non-target schema-altered writes = %v, want ErrTxnConflict", err)
			}

			// 2. PRRT_kwDOWSOVKs7KWh6j: First tx.Get and tx.Scan on a collection
			//    whose name was dropped and reused for private staging AFTER tx
			//    pinned its snapshot must still read the pinned public incarnation,
			//    while writes retain live handle validation and a fresh tx sees not-found.
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    "reused_snap_name",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("CreateCollection reused_snap_name: %v", err)
			}
			pubCol, err := mgr.OpenCollection("reused_snap_name")
			if err != nil {
				t.Fatalf("OpenCollection reused_snap_name: %v", err)
			}
			if _, err := pubCol.Insert([]byte("k1"), []byte(`{"v":1}`)); err != nil {
				t.Fatalf("Insert reused_snap_name: %v", err)
			}
			readTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationRepeatableRead})
			if err != nil {
				t.Fatalf("Begin readTx: %v", err)
			}
			defer func() { _ = readTx.Abort() }()

			scanTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationRepeatableRead})
			if err != nil {
				t.Fatalf("Begin scanTx: %v", err)
			}
			defer func() { _ = scanTx.Abort() }()

			// Drop the public collection and immediately reuse the exact same name
			// for a private staging collection.
			if dropped, err := mgr.DropCollection("reused_snap_name"); err != nil || !dropped {
				t.Fatalf("DropCollection reused_snap_name: dropped=%v err=%v", dropped, err)
			}
			privCol, _, _, privLease, err := mgr.CreatePrivateStagingCollection(CollectionMeta{
				Name:    "reused_snap_name",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			})
			if err != nil {
				t.Fatalf("CreatePrivateStagingCollection reused_snap_name: %v", err)
			}
			defer privLease.Release()
			if _, err := privCol.Insert([]byte("k1"), []byte(`{"v":999}`)); err != nil {
				t.Fatalf("Insert privCol: %v", err)
			}

			// First Get on readTx (never touched reused_snap_name before reuse) sees public v=1.
			gotDoc, err := readTx.Get("reused_snap_name", []byte("k1"))
			if err != nil {
				t.Fatalf("first readTx.Get after name reused for private staging: %v", err)
			}
			if string(gotDoc) != `{"v":1}` {
				t.Fatalf("readTx.Get got %q, want {\"v\":1}", string(gotDoc))
			}
			// Writes on readTx must still enforce live handle validation.
			if _, err := readTx.Insert("reused_snap_name", []byte("k2"), []byte(`{"v":2}`)); !errors.Is(err, ErrCollectionNotFound) {
				t.Fatalf("readTx.Insert after name reused for private staging = %v, want ErrCollectionNotFound", err)
			}

			// First Scan on scanTx (never touched reused_snap_name before reuse) sees public v=1.
			var scanned []string
			if _, err := scanTx.Scan("reused_snap_name", 10, func(rec DocumentRecord) (bool, error) {
				scanned = append(scanned, string(rec.ID)+"="+string(rec.Document))
				return true, nil
			}); err != nil {
				t.Fatalf("first scanTx.Scan after name reused for private staging: %v", err)
			}
			if len(scanned) != 1 || scanned[0] != `k1={"v":1}` {
				t.Fatalf("scanTx.Scan got %v, want [k1={\"v\":1}]", scanned)
			}

			// Fresh tx opened after reuse must NOT see the private staging collection.
			freshTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationRepeatableRead})
			if err != nil {
				t.Fatalf("Begin freshTx: %v", err)
			}
			defer func() { _ = freshTx.Abort() }()
			if _, err := freshTx.Get("reused_snap_name", []byte("k1")); !errors.Is(err, ErrCollectionNotFound) {
				t.Fatalf("freshTx.Get on private staging = %v, want ErrCollectionNotFound", err)
			}

			// 3. Autoreview 6557195084: stale private staging handle MUST be rejected
			//    on writes, borrowed-cut index scans, metadata inspection, and legacy
			//    OpenCollectionReadView after the staging name is dropped and reused by
			//    a PUBLIC collection.
			staleCol, _, _, staleLease, err := mgr.CreatePrivateStagingCollection(CollectionMeta{
				Name:    "reused_priv_to_pub",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
				Indexes: []IndexDefinition{{Name: "idx_tag", Field: "tag"}},
			})
			if err != nil {
				t.Fatalf("CreatePrivateStagingCollection reused_priv_to_pub: %v", err)
			}
			if _, err := staleCol.Insert([]byte("s1"), []byte(`{"tag":"old"}`)); err != nil {
				t.Fatalf("Insert staleCol: %v", err)
			}
			// Drop the staging collection and release its lease, then reuse the exact
			// same name for a PUBLIC collection with a settled secondary index.
			if dropped, err := staleLease.Drop(); err != nil || !dropped {
				t.Fatalf("staleLease.Drop: dropped=%v err=%v", dropped, err)
			}
			staleLease.Release()
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    "reused_priv_to_pub",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
				Indexes: []IndexDefinition{{Name: "idx_tag", Field: "tag"}},
			}); err != nil {
				t.Fatalf("CreateCollection public reused_priv_to_pub: %v", err)
			}
			pubReused, err := mgr.OpenCollection("reused_priv_to_pub")
			if err != nil {
				t.Fatalf("OpenCollection public reused_priv_to_pub: %v", err)
			}
			if _, err := pubReused.Insert([]byte("p1"), []byte(`{"tag":"pub"}`)); err != nil {
				t.Fatalf("Insert pubReused: %v", err)
			}
			// Ensure public collection is visible via normal public handle.
			if got, err := pubReused.Get([]byte("p1")); err != nil || string(got) != `{"tag":"pub"}` {
				t.Fatalf("pubReused.Get = (%q, %v), want pub", string(got), err)
			}
			// Stale staging handle MUST fail on direct write (native beginOnce / legacy).
			if _, err := staleCol.Insert([]byte("p2"), []byte(`{"tag":"hijack"}`)); err == nil || (!errors.Is(err, ErrCollectionNotFound) && !errors.Is(err, tree.ErrKeyNotFound) && !errors.Is(err, backenddb.ErrClosed)) {
				t.Fatalf("staleCol.Insert after public reuse = %v, want not-found/closed error", err)
			}
			// Stale staging handle MUST NOT read replacement doc via point Get.
			if got, err := staleCol.Get([]byte("p1")); got != nil || (err != nil && !errors.Is(err, ErrCollectionNotFound) && !errors.Is(err, tree.ErrKeyNotFound)) {
				t.Fatalf("staleCol.Get after public reuse = (%q, %v), want nil or not-found error", string(got), err)
			}
			if rv, err := staleCol.OpenCollectionReadView(); err == nil {
				_ = rv.Close()
				t.Fatalf("staleCol.OpenCollectionReadView succeeded after public reuse, want ErrCollectionNotFound")
			} else if !errors.Is(err, ErrCollectionNotFound) && !errors.Is(err, tree.ErrKeyNotFound) {
				t.Fatalf("staleCol.OpenCollectionReadView err = %v, want ErrCollectionNotFound/ErrKeyNotFound", err)
			}
			// Stale staging handle MUST fail on secondary index scan (borrowed-cut fast path).
			if _, _, err := staleCol.FindByIndexRange("idx_tag", IndexRangeOptions{
				Lower: IndexRangeBound{Value: "pub", Inclusive: true},
				Upper: IndexRangeBound{Value: "pub", Inclusive: true},
				Limit: 10,
			}); err == nil || (!errors.Is(err, ErrCollectionNotFound) && !errors.Is(err, tree.ErrKeyNotFound)) {
				t.Fatalf("staleCol.FindByIndexRange after public reuse = %v, want ErrCollectionNotFound/ErrKeyNotFound", err)
			}
			// Stale staging handle MUST fail on InspectNativeMeta when native.
			if !legacy {
				if handled, err := staleCol.InspectNativeMeta(func(*CollectionMeta) error { return nil }); !handled || !errors.Is(err, ErrCollectionNotFound) {
					t.Fatalf("staleCol.InspectNativeMeta = (handled=%v, err=%v), want (true, ErrCollectionNotFound)", handled, err)
				}
			}
			// Verify public collection was NOT polluted by any stale write.
			if got, err := pubReused.Get([]byte("p2")); err != nil || got != nil {
				t.Fatalf("public collection was polluted by stale staging handle: got=%q err=%v", string(got), err)
			}
		})
	}
}

func TestSwapCollections_AmbiguousNoInstall_RestoresBackupRLSPolicyByToken(t *testing.T) {
	for _, tc := range []struct {
		name           string
		fenceBackup    bool
		useReconcile   bool
		priorBackupRLS bool
	}{
		{name: "rollback_fenced_no_prior", fenceBackup: true, useReconcile: false, priorBackupRLS: false},
		{name: "rollback_unfenced_with_prior", fenceBackup: false, useReconcile: false, priorBackupRLS: true},
		{name: "reconcile_fenced_with_prior", fenceBackup: true, useReconcile: true, priorBackupRLS: true},
		{name: "reconcile_unfenced_no_prior", fenceBackup: false, useReconcile: true, priorBackupRLS: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr, _, cleanup := openSwapTestManager(t, false)
			defer cleanup()

			for _, name := range []string{"rls_amb_t", "rls_amb_r"} {
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    name,
					Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
				}); err != nil {
					t.Fatalf("CreateCollection %s: %v", name, err)
				}
			}
			targetPol := RLSPolicy{Enabled: true, TenantField: "tenant_target"}
			mgr.SetCollectionRLSPolicy("rls_amb_t", targetPol)
			var priorPol RLSPolicy
			if tc.priorBackupRLS {
				priorPol = RLSPolicy{Enabled: true, TenantField: "tenant_prior_bak"}
				mgr.SetCollectionRLSPolicy("rls_amb_bak", priorPol)
			}

			simErr := errors.New("simulated pre-install ambiguous swap")
			testNativeSwapWriteHook.mu.Lock()
			prev := testNativeSwapWriteHook.fn
			testNativeSwapWriteHook.fn = func(swaps []CollectionSwapSpec) (backenddb.NativePublicationResult, error, bool) {
				return backenddb.NativePublicationResult{
					Assigned:         true,
					LogicalInstalled: false,
					Uncertain:        true,
				}, simErr, true
			}
			testNativeSwapWriteHook.mu.Unlock()
			defer func() {
				testNativeSwapWriteHook.mu.Lock()
				testNativeSwapWriteHook.fn = prev
				testNativeSwapWriteHook.mu.Unlock()
			}()

			res, err := mgr.SwapCollections([]CollectionSwapSpec{{
				Target:                    "rls_amb_t",
				Replacement:               "rls_amb_r",
				Backup:                    "rls_amb_bak",
				PreserveTargetRLSOnBackup: true,
				FenceBackupPrivateStaging: tc.fenceBackup,
			}})
			if !errors.Is(err, simErr) || !res.Ambiguous || res.Published {
				t.Fatalf("SwapCollections = (%+v, %v), want Ambiguous=true Published=false err=%v", res, err, simErr)
			}
			if len(res.Installed) != 1 || res.Installed[0].backupRLSToken == 0 {
				t.Fatalf("expected non-zero backupRLSToken in Installed: %+v", res.Installed)
			}
			if got := mgr.CollectionRLSPolicy("rls_amb_bak"); !got.Enabled || got.TenantField != "tenant_target" {
				t.Fatalf("backup RLS before reconciliation = %+v, want tenant_target", got)
			}
			if tc.fenceBackup && res.Installed[0].BackupLease() == nil {
				t.Fatalf("expected non-nil backupLease for fenced ambiguous swap")
			}

			if tc.useReconcile {
				reconciled, recErr := mgr.ReconcileAmbiguousSwapNoInstall(res.Installed)
				if recErr != nil || !reconciled {
					t.Fatalf("ReconcileAmbiguousSwapNoInstall = (%v, %v), want (true, nil)", reconciled, recErr)
				}
			} else {
				if rbRes, rbErr := mgr.RollbackSwappedCollections(res.Installed, false); rbErr != nil || rbRes.Published {
					t.Fatalf("RollbackSwappedCollections = (%+v, %v), want clean no-op", rbRes, rbErr)
				}
			}

			gotAfter := mgr.CollectionRLSPolicy("rls_amb_bak")
			if tc.priorBackupRLS {
				if !gotAfter.Enabled || gotAfter.TenantField != priorPol.TenantField {
					t.Fatalf("backup RLS after reconciliation = %+v, want restored prior %+v", gotAfter, priorPol)
				}
			} else if gotAfter.Enabled {
				t.Fatalf("backup RLS after reconciliation = %+v, want disabled", gotAfter)
			}
			if tc.fenceBackup && !res.Installed[0].BackupLease().released.Load() {
				t.Fatalf("expected backupLease to be released after confirmed no-install reconciliation")
			}
		})
	}

	t.Run("token_guard_does_not_clobber_newer_policy_on_same_incarnation", func(t *testing.T) {
		mgr, _, cleanup := openSwapTestManager(t, true)
		defer cleanup()

		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    "tok_t",
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection tok_t: %v", err)
		}
		tokOld := mgr.bindSwapBackupRLSPolicy("tok_bak", RLSPolicy{Enabled: true, TenantField: "old_tenant"}, 42)
		if tokOld == 0 {
			t.Fatalf("expected non-zero tokOld")
		}
		// Simulate a newer policy installed on the exact same backup name & incarnation.
		tokNew := mgr.bindSwapBackupRLSPolicy("tok_bak", RLSPolicy{Enabled: true, TenantField: "new_tenant"}, 42)
		if tokNew == 0 || tokNew == tokOld {
			t.Fatalf("expected distinct tokNew, got %d (old=%d)", tokNew, tokOld)
		}

		staleInstalled := []CollectionSwapInstalledState{{
			Target:                  "tok_t",
			Backup:                  "tok_bak",
			native:                  false,
			db:                      mgr.backingDB(),
			legacyIncarnation:       999,
			legacyBackupIncarnation: 42,
			backupRLSToken:          tokOld,
		}}
		if reconciled, err := mgr.ReconcileAmbiguousSwapNoInstall(staleInstalled); err != nil || !reconciled {
			t.Fatalf("ReconcileAmbiguousSwapNoInstall(stale token) = (%v, %v), want (true, nil)", reconciled, err)
		}
		if got := mgr.CollectionRLSPolicy("tok_bak"); !got.Enabled || got.TenantField != "new_tenant" {
			t.Fatalf("newer backup RLS was clobbered by stale token: got %+v, want new_tenant", got)
		}
	})

	for _, legacy := range []bool{false, true} {
		mode := "native"
		if legacy {
			mode = "legacy"
		}
		t.Run("reconcile_leaves_published_backup_rls_intact_"+mode, func(t *testing.T) {
			mgr, _, cleanup := openSwapTestManager(t, legacy)
			defer cleanup()

			for _, name := range []string{"pub_t", "pub_r"} {
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    name,
					Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
				}); err != nil {
					t.Fatalf("CreateCollection %s: %v", name, err)
				}
			}
			mgr.SetCollectionRLSPolicy("pub_t", RLSPolicy{Enabled: true, TenantField: "pub_tenant"})

			res, err := mgr.SwapCollections([]CollectionSwapSpec{{
				Target:                    "pub_t",
				Replacement:               "pub_r",
				Backup:                    "pub_bak",
				PreserveTargetRLSOnBackup: true,
				FenceBackupPrivateStaging: true,
			}})
			if err != nil || !res.Published {
				t.Fatalf("SwapCollections = (%+v, %v), want Published=true", res, err)
			}
			defer func() {
				if len(res.Installed) > 0 && res.Installed[0].BackupLease() != nil {
					_, _ = res.Installed[0].BackupLease().Drop()
				}
			}()
			reconciled, recErr := mgr.ReconcileAmbiguousSwapNoInstall(res.Installed)
			if recErr != nil || reconciled {
				t.Fatalf("ReconcileAmbiguousSwapNoInstall on published swap = (%v, %v), want (false, nil)", reconciled, recErr)
			}
			if got := mgr.CollectionRLSPolicy("pub_bak"); !got.Enabled || got.TenantField != "pub_tenant" {
				t.Fatalf("published backup RLS was cleared: got %+v, want pub_tenant", got)
			}
		})
	}
}

func TestCreateCollectionWithCommandWALWrappers_RejectPrivateStaging(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		mode := "native"
		if legacy {
			mode = "legacy"
		}
		t.Run(mode, func(t *testing.T) {
			mgr, _, cleanup := openSwapTestManager(t, legacy)
			defer cleanup()

			meta := CollectionMeta{
				Name:           "priv_bypass_" + mode,
				PrivateStaging: true,
				Options:        CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}
			if _, err := mgr.CreateCollectionWithCommandWALIntent(meta, nil); err == nil {
				t.Fatalf("CreateCollectionWithCommandWALIntent accepted PrivateStaging=true")
			}
			callbackCalled := false
			if _, _, err := mgr.CreateCollectionWithPreparedCommandWALIntentStatusAndPreflight(meta, func() (*backenddb.CommandWALIntent, error) {
				callbackCalled = true
				return nil, nil
			}, nil); err == nil {
				t.Fatalf("CreateCollectionWithPreparedCommandWALIntentStatusAndPreflight accepted PrivateStaging=true")
			}
			if callbackCalled {
				t.Fatalf("prepare callback must not run when PrivateStaging=true is rejected")
			}
			if _, err := mgr.OpenCollection(meta.Name); !errors.Is(err, ErrCollectionNotFound) {
				t.Fatalf("rejected PrivateStaging collection %q unexpectedly exists: err=%v", meta.Name, err)
			}
		})
	}
}

func TestPrivateStagingChangeStreamSuppressionAndRLSTTLDeletePriors(t *testing.T) {
	// 1. Suppress private staging events on native updates and deletes even after
	//    PrivateStagingLease.Release() removes the live manager name reservation.
	t.Run("private_staging_native_update_delete_suppressed_after_lease_release", func(t *testing.T) {
		mgr, _, cleanup := openSwapTestManager(t, false)
		defer cleanup()

		watchCtx, cancelWatch := context.WithCancel(WithPrincipal(context.Background(), Principal{AllowBypass: true}))
		defer cancelWatch()
		cs, err := mgr.Watch(watchCtx, WatchOptions{BufferSize: 32})
		if err != nil {
			t.Fatalf("mgr.Watch: %v", err)
		}
		defer cs.Close()

		privCol, _, existed, privLease, err := mgr.CreatePrivateStagingCollection(CollectionMeta{
			Name:    "priv_emit_suppress",
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		})
		if err != nil || existed || privCol == nil || privLease == nil {
			t.Fatalf("CreatePrivateStagingCollection = (%v, %v, %v, %v)", privCol, existed, privLease, err)
		}
		if _, err := privCol.Insert([]byte("k1"), []byte(`{"v":1,"tenant":"t1"}`)); err != nil {
			t.Fatalf("privCol.Insert k1: %v", err)
		}
		if _, err := privCol.Insert([]byte("k2"), []byte(`{"v":2,"tenant":"t1"}`)); err != nil {
			t.Fatalf("privCol.Insert k2: %v", err)
		}
		// Release the name reservation mid-operation (inside Update callback, after
		// snapshot/tx open and before commit/emit) on one staging collection and
		// inside DeleteDocumentIf predicate on a second staging collection:
		// collection-level emitters must still suppress all update/delete events.
		var releasedUpdate bool
		if _, _, err := privCol.Update([]byte("k1"), func([]byte) ([]byte, bool, error) {
			if !releasedUpdate {
				releasedUpdate = true
				privLease.Release()
			}
			return []byte(`{"v":10,"tenant":"t1"}`), true, nil
		}); err != nil {
			t.Fatalf("privCol.Update k1: %v", err)
		}

		privColDel, _, existedDel, privLeaseDel, err := mgr.CreatePrivateStagingCollection(CollectionMeta{
			Name:    "priv_emit_suppress_del",
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		})
		if err != nil || existedDel || privColDel == nil || privLeaseDel == nil {
			t.Fatalf("CreatePrivateStagingCollection del = (%v, %v, %v, %v)", privColDel, existedDel, privLeaseDel, err)
		}
		if _, err := privColDel.Insert([]byte("d1"), []byte(`{"v":1,"tenant":"t1"}`)); err != nil {
			t.Fatalf("privColDel.Insert d1: %v", err)
		}
		var releasedDel bool
		if deleted, err := privColDel.DeleteDocumentIf([]byte("d1"), func([]byte) (bool, error) {
			if !releasedDel {
				releasedDel = true
				privLeaseDel.Release()
			}
			return true, nil
		}); err != nil || !deleted {
			t.Fatalf("privColDel.DeleteDocumentIf d1 = (%v, %v), want (true, nil)", deleted, err)
		}

		// Emit a sentinel event on a public collection to flush change-stream ordering.
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    "pub_sentinel",
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection pub_sentinel: %v", err)
		}
		pubCol, _ := mgr.OpenCollection("pub_sentinel")
		if _, err := pubCol.Insert([]byte("s1"), []byte(`{"ok":true}`)); err != nil {
			t.Fatalf("pubCol.Insert: %v", err)
		}

		evCtx, cancelEv := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancelEv()
		ev, evErr := cs.Next(evCtx)
		if evErr != nil {
			t.Fatalf("timed out waiting for sentinel event: %v", evErr)
		}
		if ev.Collection != "pub_sentinel" {
			t.Fatalf("private staging leaked change-stream event: %+v", ev)
		}
	})

	// 2. Native TTL purge on an RLS collection preserves pre-images so each tenant
	//    watcher receives ONLY its own expired document delete events.
	t.Run("native_ttl_purge_rls_change_stream_priors", func(t *testing.T) {
		mgr, _, cleanup := openSwapTestManager(t, false)
		defer cleanup()

		expireSec := int64(1)
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    "ttl_rls_cs",
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			Indexes: []IndexDefinition{{
				Name:               "idx_exp",
				Field:              "exp",
				ValueType:          IndexValueBSONOrderedV2,
				ExpireAfterSeconds: &expireSec,
			}},
		}); err != nil {
			t.Fatalf("CreateCollection ttl_rls_cs: %v", err)
		}
		mgr.SetCollectionRLSPolicy("ttl_rls_cs", RLSPolicy{Enabled: true, TenantField: "tenant"})

		col, err := mgr.OpenCollection("ttl_rls_cs")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		oldTS := time.Now().UTC().Add(-10 * time.Minute).Format(time.RFC3339)
		ctxA := WithPrincipal(context.Background(), Principal{TenantID: "tenant_a"})
		ctxB := WithPrincipal(context.Background(), Principal{TenantID: "tenant_b"})
		if _, err := col.InsertContext(ctxA, []byte("doc_a"), []byte(fmt.Sprintf(`{"tenant":"tenant_a","exp":%q}`, oldTS))); err != nil {
			t.Fatalf("Insert doc_a: %v", err)
		}
		if _, err := col.InsertContext(ctxB, []byte("doc_b"), []byte(fmt.Sprintf(`{"tenant":"tenant_b","exp":%q}`, oldTS))); err != nil {
			t.Fatalf("Insert doc_b: %v", err)
		}

		wCtxA, cancelA := context.WithCancel(ctxA)
		defer cancelA()
		wCtxB, cancelB := context.WithCancel(ctxB)
		defer cancelB()
		csA, err := mgr.Watch(wCtxA, WatchOptions{Collection: "ttl_rls_cs", BufferSize: 16})
		if err != nil {
			t.Fatalf("Watch A: %v", err)
		}
		defer csA.Close()
		csB, err := mgr.Watch(wCtxB, WatchOptions{Collection: "ttl_rls_cs", BufferSize: 16})
		if err != nil {
			t.Fatalf("Watch B: %v", err)
		}
		defer csB.Close()

		purgeCtx := WithPrincipal(context.Background(), Principal{AllowBypass: true})
		stats, err := col.PurgeExpiredTTL(purgeCtx, time.Now().UTC(), 100)
		if err != nil || stats.DocsDeleted != 2 {
			t.Fatalf("PurgeExpiredTTL = (%+v, %v), want DocsDeleted=2", stats, err)
		}

		evCtxA, cancelEvA := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancelEvA()
		evA, errA := csA.Next(evCtxA)
		if errA != nil {
			t.Fatalf("tenant_a missed its expired TTL delete event: %v", errA)
		}
		if evA.OperationType != ChangeOpDelete || string(evA.DocumentID) != "doc_a" {
			t.Fatalf("tenant_a got unexpected event: op=%s id=%q", evA.OperationType, evA.DocumentID)
		}
		evCtxB, cancelEvB := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancelEvB()
		evB, errB := csB.Next(evCtxB)
		if errB != nil {
			t.Fatalf("tenant_b missed its expired TTL delete event: %v", errB)
		}
		if evB.OperationType != ChangeOpDelete || string(evB.DocumentID) != "doc_b" {
			t.Fatalf("tenant_b got unexpected event: op=%s id=%q", evB.OperationType, evB.DocumentID)
		}
		if extra, ok, exErr := csA.TryNext(); exErr != nil || ok {
			t.Fatalf("tenant_a leaked cross-tenant event: ev=%+v ok=%v err=%v", extra, ok, exErr)
		}
	})

	// 3. RLS delete pre-images are retained even when a change-stream watch activates
	//    between reading the row and entering the change-stream commit boundary.
	for _, legacy := range []bool{false, true} {
		mode := "native"
		if legacy {
			mode = "legacy"
		}
		t.Run("rls_delete_watch_activates_mid_mutation_"+mode, func(t *testing.T) {
			mgr, _, cleanup := openSwapTestManager(t, legacy)
			defer cleanup()

			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    "rls_mid_watch_" + mode,
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			colName := "rls_mid_watch_" + mode
			mgr.SetCollectionRLSPolicy(colName, RLSPolicy{Enabled: true, TenantField: "tenant"})
			col, _ := mgr.OpenCollection(colName)
			ctxA := WithPrincipal(context.Background(), Principal{TenantID: "ta"})
			if _, err := col.InsertContext(ctxA, []byte("s1"), []byte(`{"tenant":"ta","v":1}`)); err != nil {
				t.Fatalf("Insert s1: %v", err)
			}
			if _, err := col.InsertContext(ctxA, []byte("b1"), []byte(`{"tenant":"ta","v":2}`)); err != nil {
				t.Fatalf("Insert b1: %v", err)
			}

			// Single delete: activate watcher AFTER Delete starts (inside predicate)
			// when changeStreamEnabled() was false at entry.
			var csSingle *ChangeStream
			var cancelSingle context.CancelFunc
			deleted, err := col.deleteDocumentIfUnchecked([]byte("s1"), func(doc []byte) (bool, error) {
				if csSingle == nil {
					var wCtx context.Context
					wCtx, cancelSingle = context.WithCancel(ctxA)
					var wErr error
					csSingle, wErr = mgr.Watch(wCtx, WatchOptions{Collection: colName, BufferSize: 16})
					if wErr != nil {
						return false, wErr
					}
				}
				return true, nil
			})
			if cancelSingle != nil {
				defer cancelSingle()
			}
			if csSingle != nil {
				defer csSingle.Close()
			}
			if err != nil || !deleted {
				t.Fatalf("DeleteDocumentIf s1 = (%v, %v), want (true, nil)", deleted, err)
			}
			evCtx1, cancelEv1 := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancelEv1()
			ev1, err1 := csSingle.Next(evCtx1)
			if err1 != nil {
				t.Fatalf("single delete missed RLS event when watch activated mid-mutation: %v", err1)
			}
			if ev1.OperationType != ChangeOpDelete || string(ev1.DocumentID) != "s1" {
				t.Fatalf("single delete mid-watch event = %+v, want delete s1", ev1)
			}
			csSingle.Close()
			cancelSingle()

			// Batch delete: activate watcher inside batch predicate when no watcher existed at entry.
			var csBatch *ChangeStream
			var cancelBatch context.CancelFunc
			cnt, err := col.deleteBatchUncheckedWithPredicate([][]byte{[]byte("b1")}, func(doc []byte) (bool, error) {
				if csBatch == nil {
					var wCtx context.Context
					wCtx, cancelBatch = context.WithCancel(ctxA)
					var wErr error
					csBatch, wErr = mgr.Watch(wCtx, WatchOptions{Collection: colName, BufferSize: 16})
					if wErr != nil {
						return false, wErr
					}
				}
				return true, nil
			})
			if cancelBatch != nil {
				defer cancelBatch()
			}
			if csBatch != nil {
				defer csBatch.Close()
			}
			if err != nil || cnt != 1 {
				t.Fatalf("deleteBatchUncheckedWithPredicate b1 = (%d, %v), want (1, nil)", cnt, err)
			}
			evCtx2, cancelEv2 := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancelEv2()
			ev2, err2 := csBatch.Next(evCtx2)
			if err2 != nil {
				t.Fatalf("batch delete missed RLS event when watch activated mid-mutation: %v", err2)
			}
			if ev2.OperationType != ChangeOpDelete || string(ev2.DocumentID) != "b1" {
				t.Fatalf("batch delete mid-watch event = %+v, want delete b1", ev2)
			}
		})
	}

	// 4. Unfenced public swap backup inherits target RLS by default; historical
	//    backup events stay protected after backup drop removes its temporary RLS.
	t.Run("unfenced_backup_inherits_rls_and_protects_history_after_drop", func(t *testing.T) {
		mgr, _, cleanup := openSwapTestManager(t, false)
		defer cleanup()

		for _, name := range []string{"pub_rls_t", "pub_rls_r"} {
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    name,
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("CreateCollection %s: %v", name, err)
			}
		}
		mgr.SetCollectionRLSPolicy("pub_rls_t", RLSPolicy{Enabled: true, TenantField: "tenant"})
		tCol, _ := mgr.OpenCollection("pub_rls_t")
		ctxA := WithPrincipal(context.Background(), Principal{TenantID: "ta"})
		ctxB := WithPrincipal(context.Background(), Principal{TenantID: "tb"})
		if _, err := tCol.InsertContext(ctxA, []byte("a1"), []byte(`{"tenant":"ta","secret":"alpha"}`)); err != nil {
			t.Fatalf("Insert a1: %v", err)
		}

		// Start a watcher to anchor resume token before the swap and backup activity.
		anchorCtx, cancelAnchor := context.WithCancel(WithPrincipal(context.Background(), Principal{AllowBypass: true}))
		anchorCS, err := mgr.Watch(anchorCtx, WatchOptions{BufferSize: 32})
		if err != nil {
			cancelAnchor()
			t.Fatalf("anchor Watch: %v", err)
		}
		// Emit one baseline event so we have a valid non-zero resume token.
		if _, err := tCol.InsertContext(ctxA, []byte("a0"), []byte(`{"tenant":"ta","secret":"base"}`)); err != nil {
			anchorCS.Close()
			cancelAnchor()
			t.Fatalf("Insert a0: %v", err)
		}
		evCtx0, cancelEv0 := context.WithTimeout(context.Background(), 2*time.Second)
		baseEv, err := anchorCS.Next(evCtx0)
		cancelEv0()
		if err != nil {
			anchorCS.Close()
			cancelAnchor()
			t.Fatalf("anchor Next: %v", err)
		}
		resumeTok := baseEv.Token

		// Swap with unfenced public backup and NO PreserveTargetRLSOnBackup/BackupRLSPolicy:
		// must inherit target's RLS policy by default!
		res, err := mgr.SwapCollections([]CollectionSwapSpec{{
			Target:      "pub_rls_t",
			Replacement: "pub_rls_r",
			Backup:      "pub_rls_bak",
		}})
		if err != nil || !res.Published {
			anchorCS.Close()
			cancelAnchor()
			t.Fatalf("SwapCollections = (%+v, %v), want Published=true", res, err)
		}
		bakPolicy := mgr.CollectionRLSPolicy("pub_rls_bak")
		if !bakPolicy.Enabled || bakPolicy.TenantField != "tenant" {
			anchorCS.Close()
			cancelAnchor()
			t.Fatalf("unfenced backup RLS = %+v, want Enabled=true TenantField=tenant", bakPolicy)
		}
		// Emit a document mutation on the public backup while its temporary RLS policy is active.
		bakCol, err := mgr.OpenCollection("pub_rls_bak")
		if err != nil {
			anchorCS.Close()
			cancelAnchor()
			t.Fatalf("OpenCollection pub_rls_bak: %v", err)
		}
		if _, err := bakCol.InsertContext(ctxA, []byte("bak_a2"), []byte(`{"tenant":"ta","secret":"top_secret"}`)); err != nil {
			anchorCS.Close()
			cancelAnchor()
			t.Fatalf("Insert bak_a2: %v", err)
		}
		anchorCS.Close()
		cancelAnchor()

		// Drop the backup collection, which restores pub_rls_bak's prior (disabled) RLS policy.
		if _, err := mgr.DropCollection("pub_rls_bak"); err != nil {
			t.Fatalf("DropCollection pub_rls_bak: %v", err)
		}
		if mgr.CollectionRLSPolicy("pub_rls_bak").Enabled {
			t.Fatalf("expected pub_rls_bak temporary RLS to be restored to disabled after drop")
		}

		// Tenant B resuming history for pub_rls_bak AFTER backup drop must either
		// fail closed with ErrChangeStreamHistoryLost (persisted history trimmed)
		// or filter out Tenant A's event via capturedRLSPolicy (never leaking it).
		resBCtx, cancelResB := context.WithCancel(ctxB)
		defer cancelResB()
		csB, err := mgr.Watch(resBCtx, WatchOptions{Collection: "pub_rls_bak", ResumeAfter: &resumeTok, BufferSize: 32})
		if err != nil {
			if !errors.Is(err, ErrChangeStreamHistoryLost) {
				t.Fatalf("Watch B resume unexpected err = %v (want nil or ErrChangeStreamHistoryLost)", err)
			}
		} else {
			defer csB.Close()
			for {
				ev, ok, tErr := csB.TryNext()
				if tErr != nil {
					t.Fatalf("csB TryNext: %v", tErr)
				}
				if !ok {
					break
				}
				if ev.OperationType == ChangeOpInsert && string(ev.DocumentID) == "bak_a2" {
					t.Fatalf("unauthorized tenant_b received historical backup insert event after backup RLS removal: %+v", ev)
				}
			}
		}

		// Tenant A resuming history either fails closed (when persisted history was
		// trimmed on temporary policy removal) or sees its own authorized event.
		resACtx, cancelResA := context.WithCancel(ctxA)
		defer cancelResA()
		csA, err := mgr.Watch(resACtx, WatchOptions{Collection: "pub_rls_bak", ResumeAfter: &resumeTok, BufferSize: 32})
		if err != nil {
			if !errors.Is(err, ErrChangeStreamHistoryLost) {
				t.Fatalf("Watch A resume unexpected err = %v (want nil or ErrChangeStreamHistoryLost)", err)
			}
		} else {
			defer csA.Close()
			sawA := false
			for {
				ev, ok, tErr := csA.TryNext()
				if tErr != nil {
					t.Fatalf("csA TryNext: %v", tErr)
				}
				if !ok {
					break
				}
				if ev.OperationType == ChangeOpInsert && string(ev.DocumentID) == "bak_a2" {
					sawA = true
				}
			}
			if !sawA {
				t.Fatalf("authorized tenant_a missed its historical backup insert event on resume")
			}
		}
	})

	// 5. Public drop and rename events carrying verifiedPublic are not suppressed
	//    even if a private staging reservation subsequently claims the vacated name.
	t.Run("verified_public_drop_and_rename_not_suppressed_by_staging_name_reuse", func(t *testing.T) {
		mgr, _, cleanup := openSwapTestManager(t, false)
		defer cleanup()

		watchCtx, cancelWatch := context.WithCancel(WithPrincipal(context.Background(), Principal{AllowBypass: true}))
		defer cancelWatch()
		cs, err := mgr.Watch(watchCtx, WatchOptions{Collection: "vacated_name", BufferSize: 32})
		if err != nil {
			t.Fatalf("Watch: %v", err)
		}
		defer cs.Close()

		// Register a private staging reservation on "vacated_name", simulating a
		// concurrent CreatePrivateStagingCollection after catalog unlock and before emit.
		lease := mgr.registerPrivateStagingLease("vacated_name", 99)
		defer lease.Release()

		mgr.emitDropCollectionChangeEvent("vacated_name")
		mgr.emitRenameCollectionChangeEvent("vacated_name", "moved_name", false)

		var sawDrop, sawRename int
		var sawInvalidate int
		for i := 0; i < 4; i++ {
			evCtx, cancelEv := context.WithTimeout(context.Background(), 2*time.Second)
			ev, err := cs.Next(evCtx)
			cancelEv()
			if err != nil {
				t.Fatalf("event %d missing (suppressed by staging name reuse?): %v", i, err)
			}
			switch ev.OperationType {
			case ChangeOpDrop:
				if ev.Collection == "vacated_name" {
					sawDrop++
				}
			case ChangeOpRename:
				if ev.Collection == "vacated_name" && ev.ToCollection == "moved_name" {
					sawRename++
				}
			case ChangeOpInvalidate:
				if ev.Collection == "vacated_name" {
					sawInvalidate++
				}
			}
		}
		if sawDrop != 1 || sawRename != 1 || sawInvalidate != 2 {
			t.Fatalf("sawDrop=%d sawRename=%d sawInvalidate=%d, want (1, 1, 2)", sawDrop, sawRename, sawInvalidate)
		}
	})

	// 6. CodeRabbit regressions (PRRT_kwDOWSOVKs7KabI6 & PRRT_kwDOWSOVKs7KabI_):
	//    - tx.Meta and tx.MetaView succeed from pinned snapshot after concurrent drop.
	//    - Stale transaction cannot write into a concurrently dropped-and-recreated collection.
	for _, legacy := range []bool{false, true} {
		mode := "native"
		if legacy {
			mode = "legacy"
		}
		t.Run("snap_only_meta_and_reject_write_after_drop_recreate_"+mode, func(t *testing.T) {
			mgr, _, cleanup := openSwapTestManager(t, legacy)
			defer cleanup()

			colName := "drop_recreate_" + mode
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    colName,
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, _ := mgr.OpenCollection(colName)
			if _, err := col.Insert([]byte("old"), []byte(`{"v":1}`)); err != nil {
				t.Fatalf("Insert old: %v", err)
			}

			tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationRepeatableRead})
			if err != nil {
				t.Fatalf("BeginTransaction: %v", err)
			}
			defer func() { _ = tx.Abort() }()

			// Drop collection concurrently BEFORE tx binds it.
			if _, err := mgr.DropCollection(colName); err != nil {
				t.Fatalf("DropCollection: %v", err)
			}
			// Snapshot reads + Meta/MetaView must still succeed from pinned snapshot.
			if got, err := tx.Get(colName, []byte("old")); err != nil || !bytes.Contains(got, []byte(`"v":1`)) {
				t.Fatalf("tx.Get after drop = (%q, %v), want v:1", got, err)
			}
			if m, err := tx.Meta(colName); err != nil || m.Name != colName {
				t.Fatalf("tx.Meta after drop = (%+v, %v), want %s", m, err, colName)
			}
			if mv, err := tx.MetaView(colName); err != nil || mv.Name != colName {
				t.Fatalf("tx.MetaView after drop = (%+v, %v), want %s", mv, err, colName)
			}

			// Recreate collection with the same name; stale tx write MUST return ErrTxnConflict.
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    colName,
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("recreate CreateCollection: %v", err)
			}
			if _, err := tx.Insert(colName, []byte("stale_new"), []byte(`{"v":99}`)); !errors.Is(err, ErrTxnConflict) {
				t.Fatalf("stale tx.Insert into recreated collection err = %v, want ErrTxnConflict", err)
			}
		})
	}

	// 7. Autoreview 6559133540 regressions (PR #1918):
	//    - Cross-manager unfenced backup RLS enforcement via DB-scoped binding.
	//    - RenameCollection moves temporary backup RLS onto the new name without
	//      leaving a stale policy on the vacated old name.
	//    - Persisted RequiresRLS keeps unfenced protected swap backups closed
	//      across DB close/reopen AND Command-WAL replay until an enabled RLS
	//      policy is configured on the opening manager.
	for _, legacy := range []bool{false, true} {
		mode := "native"
		if legacy {
			mode = "legacy"
		}
		t.Run("cross_manager_rename_and_reopen_backup_rls_"+mode, func(t *testing.T) {
			dir := t.TempDir()
			openMgr := func() (*backenddb.DB, *CollectionManager, func()) {
				if legacy {
					d, err := backenddb.Open(backenddb.Options{
						Dir:                    dir,
						Durability:             backenddb.DurabilityDurable,
						DisableBackgroundPrune: true,
					})
					if err != nil {
						t.Fatalf("backenddb.Open: %v", err)
					}
					m := NewCollectionManager(d)
					return d, m, func() {
						_ = m.Close()
						_ = d.Close()
					}
				}
				td, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileCommandWALRelaxed, dir))
				if err != nil {
					t.Fatalf("treedb.Open: %v", err)
				}
				backend, err := td.NativeSemanticBackend()
				if err != nil {
					_ = td.Close()
					t.Fatalf("NativeSemanticBackend: %v", err)
				}
				m := NewCollectionManager(backend)
				return backend, m, func() {
					_ = m.Close()
					_ = td.Close()
				}
			}

			d, mgr1, closeFirst := openMgr()
			mgr2 := NewCollectionManager(d)

			for _, name := range []string{"cm_target", "cm_repl"} {
				if _, err := mgr1.CreateCollection(&CollectionMeta{
					Name:    name,
					Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
				}); err != nil {
					t.Fatalf("CreateCollection %s: %v", name, err)
				}
			}
			mgr1.SetCollectionRLSPolicy("cm_target", RLSPolicy{Enabled: true, TenantField: "tenant"})
			ctxA := WithPrincipal(context.Background(), Principal{TenantID: "ta"})
			ctxB := WithPrincipal(context.Background(), Principal{TenantID: "tb"})

			tCol, _ := mgr1.OpenCollection("cm_target")
			if _, err := tCol.InsertContext(ctxA, []byte("a1"), []byte(`{"tenant":"ta","v":"secret_a"}`)); err != nil {
				t.Fatalf("Insert a1: %v", err)
			}
			if _, err := tCol.InsertContext(ctxB, []byte("b1"), []byte(`{"tenant":"tb","v":"secret_b"}`)); err != nil {
				t.Fatalf("Insert b1: %v", err)
			}

			// Swap with unfenced public backup: mgr2 (second manager on SAME open DB)
			// must enforce the inherited RLS policy on cm_bak immediately!
			res, err := mgr1.SwapCollections([]CollectionSwapSpec{{
				Target:      "cm_target",
				Replacement: "cm_repl",
				Backup:      "cm_bak",
			}})
			if err != nil || !res.Published {
				t.Fatalf("SwapCollections = (%+v, %v)", res, err)
			}
			bakOnMgr2, err := mgr2.OpenCollection("cm_bak")
			if err != nil {
				t.Fatalf("mgr2.OpenCollection(cm_bak): %v", err)
			}
			if _, err := bakOnMgr2.Get([]byte("a1")); !errors.Is(err, ErrRLSMissingPrincipal) {
				t.Fatalf("mgr2 unauthenticated Get(a1) on backup err = %v, want ErrRLSMissingPrincipal", err)
			}
			if _, err := bakOnMgr2.GetContext(ctxB, []byte("a1")); !errors.Is(err, ErrNotFound) {
				t.Fatalf("mgr2 cross-tenant GetContext(tb, a1) err = %v, want ErrNotFound", err)
			}
			if got, err := bakOnMgr2.GetContext(ctxA, []byte("a1")); err != nil || !bytes.Contains(got, []byte("secret_a")) {
				t.Fatalf("mgr2 authorized GetContext(ta, a1) = (%q, %v), want secret_a", got, err)
			}

			// Rename cm_bak -> cm_bak_moved: BOTH mgr1 and mgr2 must carry RLS
			// onto cm_bak_moved, and recreating cm_bak must NOT inherit the stale policy.
			if err := mgr1.RenameCollection("cm_bak", "cm_bak_moved", false); err != nil {
				t.Fatalf("RenameCollection cm_bak -> cm_bak_moved: %v", err)
			}
			for _, pair := range []struct {
				label string
				m     *CollectionManager
			}{{"mgr1", mgr1}, {"mgr2", mgr2}} {
				movedCol, err := pair.m.OpenCollection("cm_bak_moved")
				if err != nil {
					t.Fatalf("%s OpenCollection(cm_bak_moved): %v", pair.label, err)
				}
				if _, err := movedCol.Get([]byte("a1")); !errors.Is(err, ErrRLSMissingPrincipal) {
					t.Fatalf("%s unauthenticated Get on renamed backup err = %v, want ErrRLSMissingPrincipal", pair.label, err)
				}
				if _, err := movedCol.GetContext(ctxB, []byte("a1")); !errors.Is(err, ErrNotFound) {
					t.Fatalf("%s cross-tenant Get on renamed backup err = %v, want ErrNotFound", pair.label, err)
				}
				if got, err := movedCol.GetContext(ctxA, []byte("a1")); err != nil || !bytes.Contains(got, []byte("secret_a")) {
					t.Fatalf("%s authorized Get on renamed backup = (%q, %v), want secret_a", pair.label, got, err)
				}
			}
			// PRRT_kwDOWSOVKs7KbM30: adding and dropping a text index on the protected
			// backup must preserve persisted RequiresRLS across close and reopen.
			movedForText, err := mgr1.OpenCollection("cm_bak_moved")
			if err != nil {
				t.Fatalf("OpenCollection(cm_bak_moved) for text index: %v", err)
			}
			if _, _, err := movedForText.CreateTextIndex(TextIndexDefinition{
				Name:     "txt_v",
				Version:  TextIndexVersionV2,
				Analyzer: TextAnalyzerSimple,
				Fields:   []TextIndexField{{Field: "v"}},
			}); err != nil {
				t.Fatalf("CreateTextIndex on protected backup: %v", err)
			}
			if !movedForText.Meta().RequiresRLS {
				t.Fatalf("CreateTextIndex cleared RequiresRLS on protected backup")
			}
			if _, err := movedForText.DropTextIndex("txt_v"); err != nil {
				t.Fatalf("DropTextIndex on protected backup: %v", err)
			}
			if !movedForText.Meta().RequiresRLS {
				t.Fatalf("DropTextIndex cleared RequiresRLS on protected backup")
			}
			// Reusing vacated name cm_bak must NOT inherit stale backup RLS.
			if mgr1.CollectionRLSPolicy("cm_bak").Enabled || mgr2.CollectionRLSPolicy("cm_bak").Enabled {
				t.Fatalf("vacated cm_bak retained stale RLS policy: mgr1=%+v mgr2=%+v", mgr1.CollectionRLSPolicy("cm_bak"), mgr2.CollectionRLSPolicy("cm_bak"))
			}
			if _, err := mgr1.CreateCollection(&CollectionMeta{
				Name:    "cm_bak",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("recreate cm_bak: %v", err)
			}
			freshBak, err := mgr1.OpenCollection("cm_bak")
			if err != nil {
				t.Fatalf("OpenCollection fresh cm_bak: %v", err)
			}
			if _, err := freshBak.Insert([]byte("pub1"), []byte(`{"v":1}`)); err != nil {
				t.Fatalf("Insert into fresh reused cm_bak failed (stale RLS?): %v", err)
			}

			_ = mgr2.Close()
			closeFirst()
			// PRRT_kwDOWSOVKs7KbM37: closing the backend DB must release its
			// DB-scoped backup policy entries so closed backends never leak.
			if _, leaked := lookupDBSwapBackupRLSPolicy(d, "cm_bak_moved"); leaked {
				t.Fatalf("dbSwapBackupRLS retained entry for closed backend d")
			}

			// Reopen fresh DB with ZERO in-memory RLS policies configured:
			// cm_bak_moved has persisted RequiresRLS=true and MUST stay closed
			// until the opening manager installs an enabled RLS policy.
			_, mgrReopen, closeReopen := openMgr()
			defer closeReopen()
			if _, err := mgrReopen.OpenCollection("cm_bak_moved"); !errors.Is(err, ErrCollectionNotFound) {
				t.Fatalf("reopened mgr OpenCollection(cm_bak_moved) without policy err = %v, want ErrCollectionNotFound", err)
			}
			// PRRT_kwDOWSOVKs7KbdRB: shared open and transactional Get/Scan
			// must also reject a RequiresRLS backup when no policy is configured.
			if _, err := mgrReopen.OpenCollectionShared("cm_bak_moved"); !errors.Is(err, ErrCollectionNotFound) {
				t.Fatalf("reopened mgr OpenCollectionShared(cm_bak_moved) without policy err = %v, want ErrCollectionNotFound", err)
			}
			reopenTx, err := mgrReopen.BeginTransaction(TransactionOptions{Isolation: IsolationRepeatableRead})
			if err != nil {
				t.Fatalf("BeginTransaction on reopen: %v", err)
			}
			if _, err := reopenTx.Get("cm_bak_moved", []byte("a1")); !errors.Is(err, ErrCollectionNotFound) {
				_ = reopenTx.Abort()
				t.Fatalf("reopened tx.Get(cm_bak_moved) without policy err = %v, want ErrCollectionNotFound", err)
			}
			if _, err := reopenTx.Scan("cm_bak_moved", 10, func(DocumentRecord) (bool, error) { return true, nil }); !errors.Is(err, ErrCollectionNotFound) {
				_ = reopenTx.Abort()
				t.Fatalf("reopened tx.Scan(cm_bak_moved) without policy err = %v, want ErrCollectionNotFound", err)
			}
			_ = reopenTx.Abort()
			// Direct unscoped NativeJSONManager Get/Capture/Begin/InsertBatch must also
			// reject RequiresRLS collections fail-closed (single, multi-row, and additional bindings).
			if !legacy && mgrReopen.nativeJSON != nil {
				if _, err := mgrReopen.nativeJSON.Get("cm_bak_moved", []byte("a1")); !errors.Is(err, tree.ErrKeyNotFound) {
					t.Fatalf("direct nativeJSON.Get(cm_bak_moved) err = %v, want ErrKeyNotFound", err)
				}
				if r, err := mgrReopen.nativeJSON.Capture("cm_bak_moved"); !errors.Is(err, tree.ErrKeyNotFound) {
					if r != nil {
						_ = r.Close()
					}
					t.Fatalf("direct nativeJSON.Capture(cm_bak_moved) err = %v, want ErrKeyNotFound", err)
				}
				if ntx, err := mgrReopen.nativeJSON.Begin("cm_bak_moved"); !errors.Is(err, tree.ErrKeyNotFound) {
					if ntx != nil {
						_ = ntx.Close()
					}
					t.Fatalf("direct nativeJSON.Begin(cm_bak_moved) err = %v, want ErrKeyNotFound", err)
				}
				if ntx, err := mgrReopen.nativeJSON.Begin("cm_target", "cm_bak_moved"); !errors.Is(err, tree.ErrKeyNotFound) {
					if ntx != nil {
						_ = ntx.Close()
					}
					t.Fatalf("direct nativeJSON.Begin(cm_target, cm_bak_moved) err = %v, want ErrKeyNotFound", err)
				}
				if err := mgrReopen.nativeJSON.InsertBatch("cm_bak_moved", [][]byte{[]byte("x1")}, [][]byte{[]byte(`{"v":1}`)}); !errors.Is(err, tree.ErrKeyNotFound) {
					t.Fatalf("direct nativeJSON.InsertBatch(1 row) err = %v, want ErrKeyNotFound", err)
				}
				if err := mgrReopen.nativeJSON.InsertBatch("cm_bak_moved", [][]byte{[]byte("x1"), []byte("x2")}, [][]byte{[]byte(`{"v":1}`), []byte(`{"v":2}`)}); !errors.Is(err, tree.ErrKeyNotFound) {
					t.Fatalf("direct nativeJSON.InsertBatch(2 rows) err = %v, want ErrKeyNotFound", err)
				}
			}
			// PRRT_kwDOWSOVKs7Kblmy & PRRT_kwDOWSOVKs7Kb6TM: swapping a RequiresRLS
			// collection as replacement into another target must preserve RequiresRLS
			// on the published target (never clearing it to allow unprotected reads).
			if _, err := mgrReopen.CreateCollection(&CollectionMeta{
				Name:    "cm_swap_dest",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("CreateCollection cm_swap_dest: %v", err)
			}
			if _, err := mgrReopen.CreateCollection(&CollectionMeta{
				Name:    "cm_bak_clone_src",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("CreateCollection cm_bak_clone_src: %v", err)
			}
			// Swapping cm_bak_moved (RequiresRLS=true) into cm_swap_dest preserves RequiresRLS=true,
			// so cm_swap_dest stays closed without an RLS policy; then restore it back to cm_bak_moved.
			if res, err := mgrReopen.SwapCollections([]CollectionSwapSpec{{
				Target:      "cm_swap_dest",
				Replacement: "cm_bak_moved",
				Backup:      "cm_swap_dest_bak",
			}}); err != nil || !res.Published {
				t.Fatalf("swap RequiresRLS replacement into cm_swap_dest = (%+v, %v)", res, err)
			}
			if _, err := mgrReopen.OpenCollection("cm_swap_dest"); !errors.Is(err, ErrCollectionNotFound) {
				t.Fatalf("cm_swap_dest after receiving RequiresRLS replacement err = %v, want ErrCollectionNotFound", err)
			}
			if err := mgrReopen.RenameCollection("cm_swap_dest", "cm_bak_moved", false); err != nil {
				t.Fatalf("rename cm_swap_dest back to cm_bak_moved: %v", err)
			}
			// PRRT_kwDOWSOVKs7KeggM: Rollback of a forward swap that installed a
			// RequiresRLS=true replacement over an unprotected target must restore
			// the original unprotected target as openable (not carrying RequiresRLS=true).
			if _, err := mgrReopen.CreateCollection(&CollectionMeta{
				Name:    "cm_rb_pub_tgt",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("CreateCollection cm_rb_pub_tgt: %v", err)
			}
			if _, err := mgrReopen.CreateCollection(&CollectionMeta{
				Name:        "cm_rb_rls_src",
				RequiresRLS: true,
				Options:     CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("CreateCollection cm_rb_rls_src: %v", err)
			}
			rbFwd, err := mgrReopen.SwapCollections([]CollectionSwapSpec{{
				Target:      "cm_rb_pub_tgt",
				Replacement: "cm_rb_rls_src",
				Backup:      "cm_rb_pub_bak",
			}})
			if err != nil || !rbFwd.Published {
				t.Fatalf("forward swap cm_rb_rls_src -> cm_rb_pub_tgt = (%+v, %v)", rbFwd, err)
			}
			if _, err := mgrReopen.OpenCollection("cm_rb_pub_tgt"); !errors.Is(err, ErrCollectionNotFound) {
				t.Fatalf("cm_rb_pub_tgt after forward RequiresRLS swap err = %v, want ErrCollectionNotFound", err)
			}
			if rbRev, rbErr := mgrReopen.RollbackSwappedCollections(rbFwd.Installed, false); rbErr != nil || !rbRev.Published {
				t.Fatalf("RollbackSwappedCollections(cm_rb_pub_tgt) = (%+v, %v)", rbRev, rbErr)
			}
			if _, err := mgrReopen.OpenCollection("cm_rb_pub_tgt"); err != nil {
				t.Fatalf("OpenCollection(cm_rb_pub_tgt) after rollback err = %v, want nil", err)
			}
			// PRRT_kwDOWSOVKs7KeggB: Public replacement protected only via SetCollectionRLSPolicy
			// cannot be swapped onto an unprotected target, and succeeds onto a policy-protected
			// target while persisting RequiresRLS=true.
			mgrReopen.SetCollectionRLSPolicy("cm_bak_clone_src", RLSPolicy{Enabled: true, TenantField: "tenant"})
			if _, err := mgrReopen.SwapCollections([]CollectionSwapSpec{{
				Target:                         "cm_rb_pub_tgt",
				Replacement:                    "cm_bak_clone_src",
				Backup:                         "cm_rb_pub_bak2",
				ClearReplacementRLSIncarnation: 999,
			}}); !errors.Is(err, ErrRLSDenied) {
				t.Fatalf("swap policy-protected public replacement (even with ClearReplacementRLSIncarnation) into unprotected target err = %v, want ErrRLSDenied", err)
			}
			// Codex PRRT_kwDOWSOVKs7Ke2HL: Unprotected target swapped with an explicit
			// BackupRLSPolicy must return to openable (RequiresRLS=false) after rollback.
			if _, err := mgrReopen.CreateCollection(&CollectionMeta{
				Name:    "cm_rb_bakpol_src",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("CreateCollection cm_rb_bakpol_src: %v", err)
			}
			bakPol := RLSPolicy{Enabled: true, TenantField: "tenant"}
			rbBakPolFwd, err := mgrReopen.SwapCollections([]CollectionSwapSpec{{
				Target:          "cm_rb_pub_tgt",
				Replacement:     "cm_rb_bakpol_src",
				Backup:          "cm_rb_bakpol_bak",
				BackupRLSPolicy: &bakPol,
			}})
			if err != nil || !rbBakPolFwd.Published {
				t.Fatalf("forward swap with explicit BackupRLSPolicy = (%+v, %v)", rbBakPolFwd, err)
			}
			if rbBakPolRev, rbErr := mgrReopen.RollbackSwappedCollections(rbBakPolFwd.Installed, false); rbErr != nil || !rbBakPolRev.Published {
				t.Fatalf("RollbackSwappedCollections(explicit BackupRLSPolicy) = (%+v, %v)", rbBakPolRev, rbErr)
			}
			if _, err := mgrReopen.OpenCollection("cm_rb_pub_tgt"); err != nil {
				t.Fatalf("OpenCollection(cm_rb_pub_tgt) after rollback of explicit BackupRLSPolicy err = %v, want nil", err)
			}
			if _, err := mgrReopen.CreateCollection(&CollectionMeta{
				Name:    "cm_pol_dest",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("CreateCollection cm_pol_dest: %v", err)
			}
			mgrReopen.SetCollectionRLSPolicy("cm_pol_dest", RLSPolicy{Enabled: true, TenantField: "tenant"})
			if resPol, err := mgrReopen.SwapCollections([]CollectionSwapSpec{{
				Target:      "cm_pol_dest",
				Replacement: "cm_bak_clone_src",
				Backup:      "cm_pol_dest_bak",
			}}); err != nil || !resPol.Published {
				t.Fatalf("swap policy-protected replacement into policy-protected target = (%+v, %v)", resPol, err)
			}
			if metaPol, ok := mgrReopen.CachedMeta("cm_pol_dest"); !ok || !metaPol.RequiresRLS {
				t.Fatalf("expected cm_pol_dest RequiresRLS=true after policy-protected swap, meta=%+v ok=%v", metaPol, ok)
			}
			// Installing an enabled RLS policy unlocks access under that policy.
			mgrReopen.SetCollectionRLSPolicy("cm_bak_moved", RLSPolicy{Enabled: true, TenantField: "tenant"})
			reopenCol, err := mgrReopen.OpenCollection("cm_bak_moved")
			if err != nil {
				t.Fatalf("reopened mgr OpenCollection(cm_bak_moved) after SetCollectionRLSPolicy: %v", err)
			}
			if _, err := reopenCol.GetContext(ctxB, []byte("a1")); !errors.Is(err, ErrNotFound) {
				t.Fatalf("reopened cross-tenant GetContext(tb, a1) err = %v, want ErrNotFound", err)
			}
			if got, err := reopenCol.GetContext(ctxA, []byte("a1")); err != nil || !bytes.Contains(got, []byte("secret_a")) {
				t.Fatalf("reopened authorized GetContext(ta, a1) = (%q, %v), want secret_a", got, err)
			}

			// Verify WAL payload round-trip + replay preserves RequireBackupRLS.
			walPayload, err := commitlog.EncodeCatalogSwapCollectionsPayload([]commitlog.CatalogSwapCollectionEntry{{
				Target:           "cm_target",
				Replacement:      "cm_repl",
				Backup:           "cm_wal_bak",
				RequireBackupRLS: true,
			}})
			if err != nil {
				t.Fatalf("EncodeCatalogSwapCollectionsPayload(RequireBackupRLS): %v", err)
			}
			decWAL, err := commitlog.DecodeCatalogSwapCollectionsPayload(walPayload)
			if err != nil || len(decWAL.Swaps) != 1 || !decWAL.Swaps[0].RequireBackupRLS {
				t.Fatalf("DecodeCatalogSwapCollectionsPayload = (%+v, %v), want RequireBackupRLS=true", decWAL, err)
			}
			// End-to-end Command-WAL replay with RequireBackupRLS=true:
			// recovered unfenced backup must stay closed until an enabled RLS policy is installed.
			walDir := t.TempDir()
			walDB1, err := backenddb.Open(backenddb.Options{
				Dir:        walDir,
				Durability: backenddb.DurabilityDurable,
			})
			if err != nil {
				t.Fatalf("backenddb.Open walDir: %v", err)
			}
			walMgr1 := NewCollectionManager(walDB1)
			for _, cname := range []string{"wal_t", "wal_r"} {
				if _, err := walMgr1.CreateCollection(&CollectionMeta{
					Name:    cname,
					Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
				}); err != nil {
					t.Fatalf("CreateCollection %s: %v", cname, err)
				}
			}
			walColT, err := walMgr1.OpenCollection("wal_t")
			if err != nil {
				t.Fatalf("OpenCollection wal_t: %v", err)
			}
			if _, err := walColT.Insert([]byte("s1"), []byte(`{"tenant":"ta","secret":"wal_secret"}`)); err != nil {
				t.Fatalf("Insert wal_t s1: %v", err)
			}
			if err := walMgr1.Close(); err != nil {
				t.Fatalf("walMgr1.Close: %v", err)
			}
			if err := walDB1.Close(); err != nil {
				t.Fatalf("walDB1.Close: %v", err)
			}
			if err := saveCollectionCommandWALFormat(walDir); err != nil {
				t.Fatalf("saveCollectionCommandWALFormat: %v", err)
			}
			replayEnvPayload, err := commitlog.EncodeCatalogSwapCollectionsPayload([]commitlog.CatalogSwapCollectionEntry{{
				Target:                    "wal_t",
				Replacement:               "wal_r",
				Backup:                    "cm_wal_replayed_bak",
				AllocateBackupIncarnation: true,
				RequireBackupRLS:          true,
			}})
			if err != nil {
				t.Fatalf("encode replay swap: %v", err)
			}
			writeCollectionCommandWALFrame(t, walDir, 1, commitlog.CommandKindCatalogSwapCollections, commitlog.PayloadFormatCatalogSwapCollectionsV1, replayEnvPayload)
			walDB2 := openCollectionCommandWALDB(t, walDir)
			defer func() { _ = walDB2.Close() }()
			walMgr2 := NewCollectionManager(walDB2)
			defer func() { _ = walMgr2.Close() }()
			if _, err := walMgr2.OpenCollection("cm_wal_replayed_bak"); !errors.Is(err, ErrCollectionNotFound) {
				t.Fatalf("WAL-replayed protected backup OpenCollection without RLS err = %v, want ErrCollectionNotFound", err)
			}
			walMgr2.SetCollectionRLSPolicy("cm_wal_replayed_bak", RLSPolicy{Enabled: true, TenantField: "tenant"})
			walBakCol, err := walMgr2.OpenCollection("cm_wal_replayed_bak")
			if err != nil {
				t.Fatalf("WAL-replayed backup OpenCollection after SetCollectionRLSPolicy: %v", err)
			}
			if _, err := walBakCol.GetContext(ctxB, []byte("s1")); !errors.Is(err, ErrNotFound) {
				t.Fatalf("WAL-replayed backup cross-tenant GetContext(tb, s1) err = %v, want ErrNotFound", err)
			}
			if got, err := walBakCol.GetContext(ctxA, []byte("s1")); err != nil || !bytes.Contains(got, []byte("wal_secret")) {
				t.Fatalf("WAL-replayed backup authorized GetContext(ta, s1) = (%q, %v), want wal_secret", got, err)
			}
		})
	}

	// 8. Autoreview 6559133540 durable change-stream history regressions:
	//    - Persisted RLS events preserve protection across clean close + reopen
	//      (zero WAL gap) even when the reopened manager has NO RLS policy set,
	//      and callback-backed ReadPredicate events fail closed on reopen.
	//    - Backup-policy history cleanup does NOT advance persisted LastCommandWALLSN.
	t.Run("durable_change_stream_rls_reopen_and_cleanup_watermark", func(t *testing.T) {
		dir := t.TempDir()
		openDB := func() (*backenddb.DB, *CollectionManager, func()) {
			td, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileCommandWALRelaxed, dir))
			if err != nil {
				t.Fatalf("treedb.Open: %v", err)
			}
			backend, err := td.NativeSemanticBackend()
			if err != nil {
				_ = td.Close()
				t.Fatalf("NativeSemanticBackend: %v", err)
			}
			m := NewCollectionManager(backend)
			return backend, m, func() {
				_ = m.Close()
				_ = td.Close()
			}
		}

		d1, mgr1, closeDB1 := openDB()
		if err := mgr1.EnableChangeStreamHistory(256); err != nil {
			t.Fatalf("EnableChangeStreamHistory: %v", err)
		}
		for _, name := range []string{"cs_decl", "cs_cb", "cs_anchor"} {
			if _, err := mgr1.CreateCollection(&CollectionMeta{
				Name:    name,
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("CreateCollection %s: %v", name, err)
			}
		}
		mgr1.SetCollectionRLSPolicy("cs_decl", RLSPolicy{Enabled: true, TenantField: "tenant"})
		mgr1.SetCollectionRLSPolicy("cs_cb", RLSPolicy{
			Enabled:     true,
			TenantField: "tenant",
			ReadPredicate: func(_ context.Context, p Principal, doc []byte) (bool, error) {
				return bytes.Contains(doc, []byte(`"tenant":"`+p.TenantID+`"`)), nil
			},
		})
		ctxA := WithPrincipal(context.Background(), Principal{TenantID: "ta"})
		ctxB := WithPrincipal(context.Background(), Principal{TenantID: "tb"})
		ctxBypass := WithPrincipal(context.Background(), Principal{AllowBypass: true})

		// Capture resume anchor before the RLS-protected writes.
		ancCol, _ := mgr1.OpenCollection("cs_anchor")
		ancWatchCtx, cancelAnc := context.WithCancel(context.Background())
		ancCS, err := mgr1.Watch(ancWatchCtx, WatchOptions{Collection: "cs_anchor", BufferSize: 16})
		if err != nil {
			t.Fatalf("Watch anchor: %v", err)
		}
		if _, err := ancCol.Insert([]byte("k0"), []byte(`{"v":0}`)); err != nil {
			t.Fatalf("Insert anchor: %v", err)
		}
		evCtx, cancelEv := context.WithTimeout(context.Background(), 2*time.Second)
		ancEv, err := ancCS.Next(evCtx)
		cancelEv()
		ancCS.Close()
		cancelAnc()
		if err != nil {
			t.Fatalf("anchor Next: %v", err)
		}
		resumeTok := ancEv.Token

		declCol, _ := mgr1.OpenCollection("cs_decl")
		if _, err := declCol.InsertContext(ctxA, []byte("d1"), []byte(`{"tenant":"ta","secret":"decl_secret"}`)); err != nil {
			t.Fatalf("Insert cs_decl: %v", err)
		}
		cbCol, _ := mgr1.OpenCollection("cs_cb")
		if _, err := cbCol.InsertContext(ctxA, []byte("c1"), []byte(`{"tenant":"ta","secret":"cb_secret"}`)); err != nil {
			t.Fatalf("Insert cs_cb: %v", err)
		}

		// Verify cleanup-only history eviction does NOT advance LastCommandWALLSN
		// past an uncommitted/unemitted higher WAL LSN.
		hub := mgr1.getChangeStreamHub()
		hub.mu.Lock()
		savedLSN := hub.lastCommandWALLSN
		if savedLSN > 0 {
			hub.lastCommandWALLSN = savedLSN - 1
		}
		wantUnadvancedLSN := hub.lastCommandWALLSN
		hub.mu.Unlock()
		mgr1.invalidatePersistedChangeStreamHistoryForCollection("cs_decl")
		rawMeta, err := d1.GetSystem([]byte(systemChangeStreamMetaKey))
		if err != nil {
			t.Fatalf("GetSystem change stream meta: %v", err)
		}
		var persistedMeta changeStreamPersistedMeta
		if err := json.Unmarshal(rawMeta, &persistedMeta); err != nil {
			t.Fatalf("unmarshal change stream meta: %v", err)
		}
		if persistedMeta.LastCommandWALLSN != wantUnadvancedLSN {
			t.Fatalf("cleanup-only trim advanced LastCommandWALLSN from %d to %d", wantUnadvancedLSN, persistedMeta.LastCommandWALLSN)
		}
		// Restore lastCommandWALLSN and re-emit a fresh declarative + callback event
		// before clean close so reopen has zero WAL gap.
		hub.mu.Lock()
		hub.lastCommandWALLSN = savedLSN
		hub.mu.Unlock()
		if _, err := ancCol.Insert([]byte("k1"), []byte(`{"v":1}`)); err != nil {
			t.Fatalf("Insert anchor k1: %v", err)
		}
		hub.mu.Lock()
		if lastEv, ok := hub.historyLast(); ok {
			resumeTok = lastEv.Token
		}
		hub.mu.Unlock()
		if _, err := declCol.InsertContext(ctxA, []byte("d2"), []byte(`{"tenant":"ta","secret":"decl_secret_2"}`)); err != nil {
			t.Fatalf("Insert cs_decl d2: %v", err)
		}
		if _, err := cbCol.InsertContext(ctxA, []byte("c2"), []byte(`{"tenant":"ta","secret":"cb_secret_2"}`)); err != nil {
			t.Fatalf("Insert cs_cb c2: %v", err)
		}

		// Clean close (persists history and exact WAL LSN -> zero WAL gap on reopen).
		closeDB1()

		// Reopen with ZERO RLS policies configured on cs_decl or cs_cb.
		_, mgr2, closeDB2 := openDB()
		defer closeDB2()
		drainWatch := func(wCtx context.Context, colName string) []ChangeEvent {
			cCtx, cancel := context.WithCancel(wCtx)
			defer cancel()
			cs, err := mgr2.Watch(cCtx, WatchOptions{Collection: colName, ResumeAfter: &resumeTok, BufferSize: 32})
			if err != nil {
				t.Fatalf("Watch(%s): %v", colName, err)
			}
			defer cs.Close()
			var evs []ChangeEvent
			for {
				ev, ok, err := cs.TryNext()
				if err != nil {
					t.Fatalf("TryNext(%s): %v", colName, err)
				}
				if !ok {
					break
				}
				evs = append(evs, ev)
			}
			return evs
		}

		// Declarative RLS event: unauthenticated and tenant B must NOT see d2; tenant A MUST see d2.
		if evs := drainWatch(context.Background(), "cs_decl"); len(evs) != 0 {
			t.Fatalf("reopened unauthenticated watcher saw declarative RLS event: %+v", evs)
		}
		if evs := drainWatch(ctxB, "cs_decl"); len(evs) != 0 {
			t.Fatalf("reopened tenant B watcher saw tenant A declarative RLS event: %+v", evs)
		}
		if evs := drainWatch(ctxA, "cs_decl"); len(evs) != 1 || string(evs[0].DocumentID) != "d2" {
			t.Fatalf("reopened tenant A watcher on cs_decl = %+v, want 1 event d2", evs)
		}

		// Callback-backed ReadPredicate RLS event: fails closed for ALL non-bypass callers (even tenant A),
		// while AllowBypass may observe it.
		if evs := drainWatch(context.Background(), "cs_cb"); len(evs) != 0 {
			t.Fatalf("reopened unauthenticated watcher saw callback RLS event: %+v", evs)
		}
		if evs := drainWatch(ctxA, "cs_cb"); len(evs) != 0 {
			t.Fatalf("reopened non-bypass tenant A watcher saw unrestorable callback RLS event: %+v", evs)
		}
		if evs := drainWatch(ctxBypass, "cs_cb"); len(evs) != 1 || string(evs[0].DocumentID) != "c2" {
			t.Fatalf("reopened AllowBypass watcher on cs_cb = %+v, want 1 event c2", evs)
		}
	})

	// 9. PRRT_kwDOWSOVKs7KbT3k & PRRT_kwDOWSOVKs7KbT3Z: standalone public swap
	//    and swap+DML transaction emit ALL catalog + document change-stream
	//    events in ONE atomic batch (single Token.LSN) and survive clean reopen.
	for _, legacy := range []bool{false, true} {
		mode := "native"
		if legacy {
			mode = "legacy"
		}
		t.Run("atomic_single_batch_swap_and_txn_change_stream_"+mode, func(t *testing.T) {
			dir := t.TempDir()
			openMgr := func() (*CollectionManager, func()) {
				if legacy {
					d, err := backenddb.Open(backenddb.Options{
						Dir:                    dir,
						Durability:             backenddb.DurabilityDurable,
						DisableBackgroundPrune: true,
					})
					if err != nil {
						t.Fatalf("backenddb.Open: %v", err)
					}
					m := NewCollectionManager(d)
					return m, func() {
						_ = m.Close()
						_ = d.Close()
					}
				}
				td, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileCommandWALRelaxed, dir))
				if err != nil {
					t.Fatalf("treedb.Open: %v", err)
				}
				backend, err := td.NativeSemanticBackend()
				if err != nil {
					_ = td.Close()
					t.Fatalf("NativeSemanticBackend: %v", err)
				}
				m := NewCollectionManager(backend)
				return m, func() {
					_ = m.Close()
					_ = td.Close()
				}
			}

			mgr, close1 := openMgr()
			if err := mgr.EnableChangeStreamHistory(256); err != nil {
				t.Fatalf("EnableChangeStreamHistory: %v", err)
			}
			for _, name := range []string{"as_anchor", "as_t1", "as_r1", "as_t2", "as_r2", "as_dml"} {
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    name,
					Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
				}); err != nil {
					t.Fatalf("CreateCollection %s: %v", name, err)
				}
			}
			ancCol, _ := mgr.OpenCollection("as_anchor")
			if _, err := ancCol.Insert([]byte("k0"), []byte(`{"v":0}`)); err != nil {
				t.Fatalf("Insert anchor: %v", err)
			}
			hub := mgr.getChangeStreamHub()
			hub.mu.Lock()
			anchorEv, ok := hub.historyLast()
			hub.mu.Unlock()
			if !ok {
				t.Fatalf("expected anchor event in change stream history")
			}
			resumeTok := anchorEv.Token

			// (a) Standalone SwapCollections with public replacement + public backup:
			//     both target->backup and replacement->target renames must share one LSN.
			if res, err := mgr.SwapCollections([]CollectionSwapSpec{{
				Target:      "as_t1",
				Replacement: "as_r1",
				Backup:      "as_b1",
			}}); err != nil || !res.Published {
				t.Fatalf("standalone SwapCollections = (%+v, %v)", res, err)
			}

			// (b) Swap transaction that also writes a document to as_dml:
			//     all swap events + insert event must share one LSN.
			tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationRepeatableRead})
			if err != nil {
				t.Fatalf("BeginTransaction: %v", err)
			}
			if _, err := tx.Meta("as_t2"); err != nil {
				_ = tx.Abort()
				t.Fatalf("tx.Meta(as_t2): %v", err)
			}
			if _, err := tx.Insert("as_dml", []byte("doc1"), []byte(`{"v":42}`)); err != nil {
				_ = tx.Abort()
				t.Fatalf("tx.Insert: %v", err)
			}
			if res, err := tx.CommitWithCollectionSwaps(context.Background(), []CollectionSwapSpec{{
				Target:                  "as_t2",
				Replacement:             "as_r2",
				Backup:                  "as_b2",
				AllowTargetIdentityOnly: true,
			}}); err != nil || !res.Published {
				t.Fatalf("CommitWithCollectionSwaps = (%+v, %v)", res, err)
			}

			close1()

			// Reopen and verify all standalone-swap events share 1 LSN, and all
			// swap-txn catalog + DML events share 1 LSN, with zero lost events.
			mgr2, close2 := openMgr()
			defer close2()
			wCtx, cancelW := context.WithCancel(context.Background())
			defer cancelW()
			cs, err := mgr2.Watch(wCtx, WatchOptions{ResumeAfter: &resumeTok, BufferSize: 64})
			if err != nil {
				t.Fatalf("Watch resume after reopen: %v", err)
			}
			defer cs.Close()
			var (
				standaloneLSN uint64
				standaloneCnt int
				txnLSN        uint64
				txnRenameCnt  int
				txnInsertCnt  int
			)
			for {
				ev, ok, tErr := cs.TryNext()
				if tErr != nil {
					t.Fatalf("TryNext: %v", tErr)
				}
				if !ok {
					break
				}
				switch {
				case ev.OperationType == ChangeOpRename && (ev.Collection == "as_t1" || ev.Collection == "as_r1"):
					if standaloneLSN == 0 {
						standaloneLSN = ev.Token.LSN
					} else if ev.Token.LSN != standaloneLSN {
						t.Fatalf("standalone swap renames split across LSNs %d and %d", standaloneLSN, ev.Token.LSN)
					}
					standaloneCnt++
				case ev.OperationType == ChangeOpRename && (ev.Collection == "as_t2" || ev.Collection == "as_r2"):
					if txnLSN == 0 {
						txnLSN = ev.Token.LSN
					} else if ev.Token.LSN != txnLSN {
						t.Fatalf("swap txn events split across LSNs %d and %d", txnLSN, ev.Token.LSN)
					}
					txnRenameCnt++
				case ev.OperationType == ChangeOpInsert && ev.Collection == "as_dml" && string(ev.DocumentID) == "doc1":
					if txnLSN == 0 {
						txnLSN = ev.Token.LSN
					} else if ev.Token.LSN != txnLSN {
						t.Fatalf("swap txn insert LSN %d != swap rename LSN %d", ev.Token.LSN, txnLSN)
					}
					txnInsertCnt++
				}
			}
			if standaloneCnt != 2 || txnRenameCnt != 2 || txnInsertCnt != 1 {
				t.Fatalf("reopened counts standalone=%d txnRename=%d txnInsert=%d, want (2, 2, 1)", standaloneCnt, txnRenameCnt, txnInsertCnt)
			}
		})
	}
}

func TestAutoreview6560003529_PrivateBackupHistoryReclaimAndLazyRLSDeletePreimages(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		mode := "native"
		if legacy {
			mode = "legacy"
		}
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			openMgr := func() (*CollectionManager, func()) {
				if legacy {
					d, err := backenddb.Open(backenddb.Options{
						Dir:                    dir,
						Durability:             backenddb.DurabilityWALOffRelaxed,
						DisableBackgroundPrune: true,
					})
					if err != nil {
						t.Fatalf("backenddb.Open: %v", err)
					}
					m := NewCollectionManager(d)
					return m, func() {
						_ = m.Close()
						_ = d.Close()
					}
				}
				td, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileCommandWALRelaxed, dir))
				if err != nil {
					t.Fatalf("treedb.Open: %v", err)
				}
				backend, err := td.NativeSemanticBackend()
				if err != nil {
					_ = td.Close()
					t.Fatalf("NativeSemanticBackend: %v", err)
				}
				m := NewCollectionManager(backend)
				return m, func() {
					_ = m.Close()
					_ = td.Close()
				}
			}

			mgr, closeMgr := openMgr()
			defer closeMgr()
			if err := mgr.EnableChangeStreamHistory(256); err != nil {
				t.Fatalf("EnableChangeStreamHistory: %v", err)
			}

			// 1. PRRT_kwDOWSOVKs7KcWQ1: create public collection "reused_bak" with RLS,
			//    record durable RLS-tagged events and an unrelated collection resume token,
			//    drop public "reused_bak", then reuse "reused_bak" as a private fenced
			//    swap backup and drop it -> unrelated resume token MUST remain valid.
			rlsPol := RLSPolicy{Enabled: true, TenantField: "tenant"}
			mgr.SetCollectionRLSPolicy("reused_bak", rlsPol)
			mgr.SetCollectionRLSPolicy("priv_target", rlsPol)
			if _, err := mgr.CreateCollection(&CollectionMeta{Name: "other_col", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}}); err != nil {
				t.Fatalf("CreateCollection other_col: %v", err)
			}
			if _, err := mgr.CreateCollection(&CollectionMeta{Name: "reused_bak", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}}); err != nil {
				t.Fatalf("CreateCollection reused_bak: %v", err)
			}
			otherCol, _ := mgr.OpenCollection("other_col")
			if _, err := otherCol.Insert([]byte("o1"), []byte(`{"v":1}`)); err != nil {
				t.Fatalf("Insert other_col o1: %v", err)
			}
			// Capture resume token on other_col BEFORE reused_bak events.
			wInit, err := mgr.Watch(context.Background(), WatchOptions{Collection: "other_col", BufferSize: 32})
			if err != nil {
				t.Fatalf("Watch init: %v", err)
			}
			if _, err := otherCol.Insert([]byte("o2"), []byte(`{"v":2}`)); err != nil {
				_ = wInit.Close()
				t.Fatalf("Insert other_col o2: %v", err)
			}
			evInit, ok, err := wInit.TryNext()
			_ = wInit.Close()
			if err != nil || !ok {
				t.Fatalf("TryNext init = (%+v, %v, %v)", evInit, ok, err)
			}
			resumeTok := evInit.Token

			reusedCol, _ := mgr.OpenCollection("reused_bak")
			t1Ctx := WithPrincipal(context.Background(), Principal{TenantID: "t1"})
			if _, err := reusedCol.InsertContext(t1Ctx, []byte("r1"), []byte(`{"tenant":"t1","v":1}`)); err != nil {
				t.Fatalf("Insert reused_bak: %v", err)
			}
			if _, err := mgr.DropCollection("reused_bak"); err != nil {
				t.Fatalf("DropCollection public reused_bak: %v", err)
			}
			mgr.SetCollectionRLSPolicy("reused_bak", RLSPolicy{})

			if _, err := mgr.CreateCollection(&CollectionMeta{Name: "priv_target", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}}); err != nil {
				t.Fatalf("CreateCollection priv_target: %v", err)
			}
			if _, err := mgr.CreateCollection(&CollectionMeta{Name: "priv_repl", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}}); err != nil {
				t.Fatalf("CreateCollection priv_repl: %v", err)
			}
			swapRes, err := mgr.SwapCollections([]CollectionSwapSpec{{
				Target:                    "priv_target",
				Replacement:               "priv_repl",
				Backup:                    "reused_bak",
				PreserveTargetRLSOnBackup: true,
				FenceBackupPrivateStaging: true,
			}})
			if err != nil || !swapRes.Published || len(swapRes.Installed) != 1 || swapRes.Installed[0].BackupLease() == nil {
				t.Fatalf("SwapCollections fenced backup = (%+v, %v)", swapRes, err)
			}
			if dropped, dErr := swapRes.Installed[0].BackupLease().Drop(); dErr != nil || !dropped {
				t.Fatalf("fenced backup Drop() = (%v, %v), want (true, nil)", dropped, dErr)
			}
			if _, err := otherCol.Insert([]byte("o3"), []byte(`{"v":3}`)); err != nil {
				t.Fatalf("Insert other_col o3: %v", err)
			}
			// Resume on other_col from resumeTok MUST succeed (not trimmed by private backup drop).
			wAfter, err := mgr.Watch(context.Background(), WatchOptions{Collection: "other_col", ResumeAfter: &resumeTok, BufferSize: 32})
			if err != nil {
				t.Fatalf("Watch resume after private backup drop failed (history trimmed!): %v", err)
			}
			evAfter, okAfter, errAfter := wAfter.TryNext()
			_ = wAfter.Close()
			if errAfter != nil || !okAfter || string(evAfter.DocumentID) != "o3" {
				t.Fatalf("Watch resume after private backup drop got (%+v, %v, %v), want doc o3", evAfter, okAfter, errAfter)
			}

			// PRRT_kwDOWSOVKs7KcuDU: a failed swap reusing "reused_bak" rolls back
			// temporary backup RLS via token without trimming durable watch history.
			if _, failErr := mgr.SwapCollections([]CollectionSwapSpec{{
				Target:                    "priv_target",
				Replacement:               "missing_repl_for_rollback_test",
				Backup:                    "reused_bak",
				PreserveTargetRLSOnBackup: true,
			}}); failErr == nil {
				t.Fatalf("expected failed swap against missing replacement to return error")
			}
			// Resume on other_col from resumeTok MUST still succeed.
			wAfterFail, err := mgr.Watch(context.Background(), WatchOptions{Collection: "other_col", ResumeAfter: &resumeTok, BufferSize: 32})
			if err != nil {
				t.Fatalf("Watch resume after failed swap rollback trimmed history: %v", err)
			}
			evAfterFail, okAfterFail, errAfterFail := wAfterFail.TryNext()
			_ = wAfterFail.Close()
			if errAfterFail != nil || !okAfterFail || string(evAfterFail.DocumentID) != "o3" {
				t.Fatalf("Watch resume after failed swap rollback got (%+v, %v, %v), want doc o3", evAfterFail, okAfterFail, errAfterFail)
			}

			// 2. PRRT_kwDOWSOVKs7KcWQ6 & PRRT_kwDOWSOVKs7KcWRB: releasing a fenced
			//    backup lease (failed-drop handoff) while mgr stays open keeps it
			//    hidden and lets a sibling manager reclaim it cleanly even after an
			//    earlier clean sweep cached generation.
			mgrClean := NewCollectionManager(mgr.backingDB())
			_ = mgrClean.Close()

			if _, err := mgr.CreateCollection(&CollectionMeta{Name: "priv_repl2", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}}); err != nil {
				t.Fatalf("CreateCollection priv_repl2: %v", err)
			}
			swapRes2, err := mgr.SwapCollections([]CollectionSwapSpec{{
				Target:                    "priv_target",
				Replacement:               "priv_repl2",
				Backup:                    "handoff_bak",
				PreserveTargetRLSOnBackup: true,
				FenceBackupPrivateStaging: true,
			}})
			if err != nil || !swapRes2.Published || len(swapRes2.Installed) != 1 || swapRes2.Installed[0].BackupLease() == nil {
				t.Fatalf("SwapCollections handoff backup = (%+v, %v)", swapRes2, err)
			}
			// Hand off failed-drop backup lease while mgr remains open.
			swapRes2.Installed[0].BackupLease().Release()
			mgrReclaim := NewCollectionManager(mgr.backingDB())
			defer func() { _ = mgrReclaim.Close() }()
			if mgrReclaim.isPrivateStagingCollection("handoff_bak") {
				t.Fatalf("handoff_bak should not retain active staging fence")
			}
			entries, listErr := mgrReclaim.listPrivateStagingCatalogEntries()
			if listErr != nil {
				t.Fatalf("listPrivateStagingCatalogEntries: %v", listErr)
			}
			for _, e := range entries {
				if e.name == "handoff_bak" {
					t.Fatalf("abandoned handoff_bak was not reclaimed by sibling manager")
				}
			}

			// 3. PRRT_kwDOWSOVKs7KcWQ9: active RLS delete watch still delivers
			//    preimage-filtered delete events (single, batch, conditional batch),
			//    and inactive RLS deletes succeed without change stream.
			if _, err := mgr.CreateCollection(&CollectionMeta{Name: "rls_del_col", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}}); err != nil {
				t.Fatalf("CreateCollection rls_del_col: %v", err)
			}
			mgr.SetCollectionRLSPolicy("rls_del_col", rlsPol)
			delCol, _ := mgr.OpenCollection("rls_del_col")
			bypassCtx := WithPrincipal(context.Background(), Principal{AllowBypass: true})
			for i, ten := range []string{"t1", "t2", "t1", "t2"} {
				if _, err := delCol.InsertContext(bypassCtx, []byte(fmt.Sprintf("d%d", i+1)), []byte(fmt.Sprintf(`{"tenant":%q,"v":%d}`, ten, i+1))); err != nil {
					t.Fatalf("Insert d%d: %v", i+1, err)
				}
			}
			wDel, err := mgr.Watch(t1Ctx, WatchOptions{Collection: "rls_del_col", BufferSize: 32})
			if err != nil {
				t.Fatalf("Watch rls_del_col: %v", err)
			}
			defer func() { _ = wDel.Close() }()
			if err := delCol.DeleteContext(bypassCtx, []byte("d1")); err != nil {
				t.Fatalf("DeleteContext d1: %v", err)
			}
			if deleted, err := delCol.DeleteBatchContext(bypassCtx, [][]byte{[]byte("d2"), []byte("d3")}); err != nil || deleted != 2 {
				t.Fatalf("DeleteBatchContext d2,d3 = (%d, %v)", deleted, err)
			}
			if deleted, err := delCol.deleteBatchUncheckedWithPredicate([][]byte{[]byte("d4")}, func(doc []byte) (bool, error) { return true, nil }); err != nil || deleted != 1 {
				t.Fatalf("deleteBatchUncheckedWithPredicate d4 = (%d, %v)", deleted, err)
			}
			var gotDelIDs []string
			for {
				ev, ok, tErr := wDel.TryNext()
				if tErr != nil {
					t.Fatalf("wDel.TryNext: %v", tErr)
				}
				if !ok {
					break
				}
				if ev.OperationType == ChangeOpDelete {
					gotDelIDs = append(gotDelIDs, string(ev.DocumentID))
				}
			}
			if len(gotDelIDs) != 2 || gotDelIDs[0] != "d1" || gotDelIDs[1] != "d3" {
				t.Fatalf("RLS-filtered delete watch IDs = %v, want [d1 d3]", gotDelIDs)
			}
		})
	}
}

func TestSwapCollections_CommandWALReplayAllowsRequiresRLSTxnBatch(t *testing.T) {
	// Codex PRRT_kwDOWSOVKs7Kfefm: Replaying a combined CatalogSwapCollections
	// Command WAL frame whose TxnBatches write a JSON collection carrying
	// RequiresRLS=true must succeed during trusted startup recovery instead of
	// failing with ErrRLSMissingPrincipal.
	dir := t.TempDir()
	if err := saveCollectionCommandWALFormat(dir); err != nil {
		t.Fatalf("saveCollectionCommandWALFormat: %v", err)
	}
	targetMeta := CollectionMeta{Name: "wal_rls_tgt", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}}
	replMeta := CollectionMeta{Name: "wal_rls_repl", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}}
	rlsMeta := CollectionMeta{Name: "wal_rls_side", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}, RequiresRLS: true}

	makeInsert := func(name, id, doc string) []byte {
		p, err := commitlog.EncodeCollectionInsertBatchByIDPayload(name, []commitlog.CollectionDocument{
			{ID: []byte(id), Document: []byte(doc)},
		})
		if err != nil {
			t.Fatalf("EncodeCollectionInsertBatchByIDPayload(%s): %v", name, err)
		}
		return p
	}
	swapWithTxnPayload, err := commitlog.EncodeCatalogSwapCollectionsWithTxnPayload(
		[]commitlog.CatalogSwapCollectionEntry{{
			Target:      "wal_rls_tgt",
			Replacement: "wal_rls_repl",
			Backup:      "wal_rls_bak",
		}},
		[]commitlog.CollectionTxnBatch{{
			Collection: "wal_rls_side",
			Puts: []commitlog.CollectionDocument{
				{ID: []byte("r1"), Document: []byte(`{"tenant":"t1","v":1}`)},
				{ID: []byte("r2"), Document: []byte(`{"tenant":"t1","v":2}`)},
			},
		}},
	)
	if err != nil {
		t.Fatalf("EncodeCatalogSwapCollectionsWithTxnBatchesPayload: %v", err)
	}

	writeCollectionCommandWALFrame(t, dir, 1, commitlog.CommandKindCatalogCreateCollection, commitlog.PayloadFormatCatalogCreateCollectionV1, catalogCreateCollectionPayload(t, targetMeta))
	writeCollectionCommandWALFrame(t, dir, 2, commitlog.CommandKindCatalogCreateCollection, commitlog.PayloadFormatCatalogCreateCollectionV1, catalogCreateCollectionPayload(t, replMeta))
	writeCollectionCommandWALFrame(t, dir, 3, commitlog.CommandKindCatalogCreateCollection, commitlog.PayloadFormatCatalogCreateCollectionV1, catalogCreateCollectionPayload(t, rlsMeta))
	writeCollectionCommandWALFrame(t, dir, 4, commitlog.CommandKindCollectionInsertBatchByID, commitlog.PayloadFormatCollectionInsertBatchByIDV1, makeInsert("wal_rls_repl", "k1", `{"v":"swapped"}`))
	writeCollectionCommandWALFrame(t, dir, 5, commitlog.CommandKindCatalogSwapCollections, commitlog.PayloadFormatCatalogSwapCollectionsV1, swapWithTxnPayload)

	reopen := openCollectionCommandWALDB(t, dir)
	defer func() { _ = reopen.Close() }()
	if got := reopen.State().AppliedCommandLSN; got != 5 {
		t.Fatalf("AppliedCommandLSN=%d, want 5", got)
	}

	m2 := NewCollectionManager(reopen)
	defer func() { _ = m2.Close() }()
	// Without an RLS policy configured, live callers must still fail closed on wal_rls_side.
	if _, openErr := m2.OpenCollection("wal_rls_side"); !errors.Is(openErr, ErrCollectionNotFound) {
		t.Fatalf("unconfigured OpenCollection(wal_rls_side) err = %v, want ErrCollectionNotFound", openErr)
	}
	// Configure policy and verify both the replayed RequiresRLS writes and the swap recovered.
	m2.SetCollectionRLSPolicy("wal_rls_side", RLSPolicy{Enabled: true, TenantField: "tenant"})
	rlsCol, err := m2.OpenCollection("wal_rls_side")
	if err != nil {
		t.Fatalf("OpenCollection(wal_rls_side) with policy: %v", err)
	}
	t1Ctx := WithPrincipal(context.Background(), Principal{TenantID: "t1"})
	for _, id := range []string{"r1", "r2"} {
		doc, gErr := rlsCol.GetContext(t1Ctx, []byte(id))
		if gErr != nil || len(doc) == 0 {
			t.Fatalf("wal_rls_side Get(%s) = (%q, %v), want non-empty replayed doc", id, string(doc), gErr)
		}
	}
	tgtCol, err := m2.OpenCollection("wal_rls_tgt")
	if err != nil {
		t.Fatalf("OpenCollection(wal_rls_tgt): %v", err)
	}
	if doc, err := tgtCol.Get([]byte("k1")); err != nil || string(doc) != `{"v":"swapped"}` {
		t.Fatalf("wal_rls_tgt Get(k1) = (%q, %v), want ({v:swapped}, nil)", string(doc), err)
	}
}

func TestTransactionCollectionScan_CursorAliasingAndCallbackErrorRetry(t *testing.T) {
	// Nil receiver must return ErrTxnClosed cleanly.
	var nilTx *Transaction
	if _, err := nilTx.BeginCollectionScan("any"); !errors.Is(err, ErrTxnClosed) {
		t.Fatalf("nilTx.BeginCollectionScan err = %v, want ErrTxnClosed", err)
	}

	dir := t.TempDir()
	db := openCollectionCommandWALDB(t, dir)
	defer func() { _ = db.Close() }()
	mgr := NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	meta := &CollectionMeta{
		Name: "scan_cursor_alias",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	// Seed keys where page 1 ends on longer key "a999" and page 2 starts with
	// shorter key "b" followed by keys strictly inside ("b", "b999").
	wantIDs := []string{"a000", "a999", "b", "b0", "b1", "ba", "c"}
	for i, id := range wantIDs {
		if _, insErr := col.Insert([]byte(id), []byte(`{"id":"`+id+`"}`)); insErr != nil {
			t.Fatalf("Insert(%s): %v", id, insErr)
		}
		if i == 2 {
			if cpErr := db.Checkpoint(); cpErr != nil {
				t.Fatalf("Checkpoint: %v", cpErr)
			}
		}
	}

	tx, err := mgr.BeginTransaction(TransactionOptions{})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	scan, err := tx.BeginCollectionScan(meta.Name)
	if err != nil {
		t.Fatalf("BeginCollectionScan: %v", err)
	}

	// Page 1 (size 2): emits "a000", "a999" -> s.afterID == "a999" (len 4).
	var got []string
	more, err := scan.NextPage(2, func(rec DocumentRecord) (bool, error) {
		got = append(got, string(rec.ID))
		return true, nil
	})
	if err != nil || !more {
		t.Fatalf("page 1 = (more=%v, err=%v), want (true, nil)", more, err)
	}

	// Page 2 (size 4): emits "b" (mutating s.afterID in place to len 1), then
	// injects a transient error on "b0" -> must NOT drop "b0" or corrupt iterator start.
	sentinel := errors.New("transient callback failure")
	injected := false
	_, err = scan.NextPage(4, func(rec DocumentRecord) (bool, error) {
		id := string(rec.ID)
		if id == "b0" && !injected {
			injected = true
			return false, sentinel
		}
		got = append(got, id)
		return true, nil
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("page 2 injected error = %v, want %v", err, sentinel)
	}

	// Retry remaining pages: must resume at "b0" and emit "b0", "b1", "ba", "c".
	for {
		more, err = scan.NextPage(3, func(rec DocumentRecord) (bool, error) {
			got = append(got, string(rec.ID))
			return true, nil
		})
		if err != nil {
			t.Fatalf("retry NextPage err = %v", err)
		}
		if !more {
			break
		}
	}

	if len(got) != len(wantIDs) {
		t.Fatalf("scanned IDs = %v, want %v", got, wantIDs)
	}
	for i := range wantIDs {
		if got[i] != wantIDs[i] {
			t.Fatalf("scanned IDs[%d] = %q (all=%v), want %q (all=%v)", i, got[i], got, wantIDs[i], wantIDs)
		}
	}
}

func TestAutoreview6563692057_BackupRLSExplicitDisableAndLeaseRebind(t *testing.T) {
	dir := t.TempDir()
	db := openCollectionCommandWALDB(t, dir)
	defer func() { _ = db.Close() }()
	m1 := NewCollectionManager(db)
	defer func() { _ = m1.Close() }()
	m2 := NewCollectionManager(db)
	defer func() { _ = m2.Close() }()

	// 1. PRRT_kwDOWSOVKs7KjD87: Explicitly disabling a swap-backup RLS policy on
	//    m1 must make CollectionRLSPolicy / rlsEnabledForCollection /
	//    rlsEnabledForScope return disabled on m1, keep RequiresRLS fail-closed
	//    on m1, and preserve the shared backend backup policy on sibling m2.
	pol := RLSPolicy{Enabled: true, TenantField: "tenant"}
	m1.SetCollectionRLSPolicy("rls_src", pol)
	if _, err := m1.CreateCollection(&CollectionMeta{Name: "rls_src"}); err != nil {
		t.Fatalf("CreateCollection rls_src: %v", err)
	}
	if _, err := m1.CreateCollection(&CollectionMeta{Name: "rls_repl"}); err != nil {
		t.Fatalf("CreateCollection rls_repl: %v", err)
	}
	if _, err := m1.SwapCollections([]CollectionSwapSpec{{
		Target:      "rls_src",
		Replacement: "rls_repl",
		Backup:      "rls_bak",
	}}); err != nil {
		t.Fatalf("SwapCollections: %v", err)
	}
	if !m1.CollectionRLSPolicy("rls_bak").Enabled || !m2.CollectionRLSPolicy("rls_bak").Enabled {
		t.Fatalf("expected backup RLS policy enabled on both m1 and m2 after swap")
	}

	// Explicitly disable rls_bak on m1 only.
	m1.SetCollectionRLSPolicy("rls_bak", RLSPolicy{})
	if m1.CollectionRLSPolicy("rls_bak").Enabled {
		t.Fatalf("m1.CollectionRLSPolicy(rls_bak) still enabled after explicit disable")
	}
	if m1.rlsEnabledForCollection("rls_bak") {
		t.Fatalf("m1.rlsEnabledForCollection(rls_bak) still true after explicit disable")
	}
	if m1.rlsEnabledForScope("rls_bak", "") {
		t.Fatalf("m1.rlsEnabledForScope(exact=rls_bak) still true after explicit disable")
	}
	if m1.rlsEnabledForScope("", "rls_bak") {
		t.Fatalf("m1.rlsEnabledForScope(prefix=rls_bak) still true after explicit disable")
	}
	// Persisted RequiresRLS must fail closed when m1 has no enabled policy.
	if _, openErr := m1.OpenCollection("rls_bak"); !errors.Is(openErr, ErrCollectionNotFound) {
		t.Fatalf("m1.OpenCollection(rls_bak) with disabled override err = %v, want ErrCollectionNotFound", openErr)
	}
	// Sibling manager m2 must still see the shared backend backup policy.
	if !m2.CollectionRLSPolicy("rls_bak").Enabled || !m2.rlsEnabledForCollection("rls_bak") {
		t.Fatalf("sibling m2 lost shared backup RLS policy after m1 explicit disable")
	}

	// Codex P1 PRRT_kwDOWSOVKs7KjSv4: Explicitly disabling rls_bak on m1 must
	// STILL fail closed on Watch (unauthenticated returns ErrRLSMissingPrincipal)
	// and mark bypass-written events as capturedRLSUnrestorable so non-bypass
	// watchers never see the payload while bypass watchers still receive it.
	if _, wErr := m1.Watch(context.Background(), WatchOptions{Collection: "rls_bak", BufferSize: 8}); !errors.Is(wErr, ErrRLSMissingPrincipal) {
		t.Fatalf("unauthenticated Watch on explicitly disabled RequiresRLS backup err = %v, want ErrRLSMissingPrincipal", wErr)
	}
	if _, wErr := m1.Watch(context.Background(), WatchOptions{CollectionPrefix: "rls_", BufferSize: 8}); !errors.Is(wErr, ErrRLSMissingPrincipal) {
		t.Fatalf("unauthenticated prefix Watch(rls_) on RequiresRLS backup err = %v, want ErrRLSMissingPrincipal", wErr)
	}
	if _, wErr := m1.Watch(context.Background(), WatchOptions{BufferSize: 8}); !errors.Is(wErr, ErrRLSMissingPrincipal) {
		t.Fatalf("unauthenticated global Watch on RequiresRLS backup err = %v, want ErrRLSMissingPrincipal", wErr)
	}
	wUnrelated, wErr := m1.Watch(context.Background(), WatchOptions{CollectionPrefix: "unrelated_", BufferSize: 8})
	if wErr != nil {
		t.Fatalf("unauthenticated non-matching prefix Watch(unrelated_) err = %v, want nil", wErr)
	}
	_ = wUnrelated.Close()
	tenantCtx := WithPrincipal(context.Background(), Principal{TenantID: "t1"})
	bypassCtx := WithPrincipal(context.Background(), Principal{AllowBypass: true})
	bakColFromM2, err := m2.OpenCollection("rls_bak")
	if err != nil {
		t.Fatalf("m2.OpenCollection(rls_bak): %v", err)
	}
	wTenant, err := m1.Watch(tenantCtx, WatchOptions{Collection: "rls_bak", BufferSize: 8})
	if err != nil {
		t.Fatalf("m1.Watch(tenantCtx): %v", err)
	}
	defer func() { _ = wTenant.Close() }()
	wBypass, err := m1.Watch(bypassCtx, WatchOptions{Collection: "rls_bak", BufferSize: 8})
	if err != nil {
		t.Fatalf("m1.Watch(bypassCtx): %v", err)
	}
	defer func() { _ = wBypass.Close() }()
	// Perform a bypass write through a previously opened handle on m1's DB.
	bakColOnM1 := &Collection{db: db, manager: m1, name: "rls_bak"}
	bakColOnM1.setMetaPtr(bakColFromM2.meta.Load())
	bakColOnM1.emitChangeEventWithPrior(ChangeOpInsert, []byte("secret1"), nil, []byte(`{"tenant":"t1","secret":"classified"}`), DocumentFormatJSON)
	ev, ok, tErr := wBypass.TryNext()
	if tErr != nil || !ok {
		t.Fatalf("bypass watcher TryNext = (ok=%v, err=%v), want (true, nil)", ok, tErr)
	}
	if !ev.capturedRLSUnrestorable {
		t.Fatalf("bypass watcher event missing capturedRLSUnrestorable=true")
	}
	if leaked, hasLeaked, tErr := wTenant.TryNext(); tErr != nil || hasLeaked {
		t.Fatalf("non-bypass watcher unexpectedly received RequiresRLS event: (has=%v, err=%v, ev=%+v)", hasLeaked, tErr, leaked)
	}

	// 2. PRRT_kwDOWSOVKs7KjD9G: Rebinding a staging lease to a disabled policy
	//    after an enabled one must clear BOTH local and backend entries while
	//    preserving restoration state on lease release.
	priorPol := RLSPolicy{Enabled: true, TenantField: "prior_tenant"}
	m1.SetCollectionRLSPolicy("stg_rebind", priorPol)
	_, _, _, lease, err := m1.CreatePrivateStagingCollection(CollectionMeta{Name: "stg_rebind"})
	if err != nil {
		t.Fatalf("CreatePrivateStagingCollection: %v", err)
	}
	defer func() { _, _ = lease.Drop() }()
	lease.BindTemporaryRLSPolicy(RLSPolicy{Enabled: true, TenantField: "temp_tenant"})
	if got := m1.CollectionRLSPolicy("stg_rebind"); !got.Enabled || got.TenantField != "temp_tenant" {
		t.Fatalf("after enabled bind got %+v, want temp_tenant", got)
	}
	if got := m2.CollectionRLSPolicy("stg_rebind"); !got.Enabled || got.TenantField != "temp_tenant" {
		t.Fatalf("sibling m2 after enabled bind got %+v, want temp_tenant", got)
	}
	// Rebind same lease to disabled policy: clears local AND backend registry.
	lease.BindTemporaryRLSPolicy(RLSPolicy{})
	if got := m1.CollectionRLSPolicy("stg_rebind"); got.Enabled {
		t.Fatalf("m1 after disabled rebind still enabled: %+v", got)
	}
	if got := m2.CollectionRLSPolicy("stg_rebind"); got.Enabled {
		t.Fatalf("sibling m2 after disabled rebind still enabled: %+v", got)
	}
	// Dropping lease must restore m1's prior explicit policy ("prior_tenant").
	if _, err := lease.Drop(); err != nil {
		t.Fatalf("lease.Drop: %v", err)
	}
	if got := m1.CollectionRLSPolicy("stg_rebind"); !got.Enabled || got.TenantField != "prior_tenant" {
		t.Fatalf("after lease.Drop restored policy = %+v, want prior_tenant", got)
	}
}

func TestAutoreview6564101772_CollectionScanCallbackStopRefreshAndDropRecreate(t *testing.T) {
	dir := t.TempDir()
	db := openCollectionCommandWALDB(t, dir)
	defer func() { _ = db.Close() }()
	mgr := NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "scan_edge"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("scan_edge")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	for _, id := range []string{"k1", "k2", "k3", "k4"} {
		if _, err := col.Insert([]byte(id), []byte(`{"id":"`+id+`"}`)); err != nil {
			t.Fatalf("Insert %s: %v", id, err)
		}
	}

	// 1. PRRT_kwDOWSOVKs7Kj1Nk: callback returning (false, nil) early must NOT
	//    mark the scan done when more visible rows remain, and MUST mark done
	//    when only tombstoned rows follow.
	tx1, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction tx1: %v", err)
	}
	defer func() { _ = tx1.Abort() }()
	if deleted, err := tx1.Delete("scan_edge", []byte("k4")); err != nil || !deleted {
		t.Fatalf("tx1.Delete(k4) = (%v, %v), want (true, nil)", deleted, err)
	}
	scan1, err := tx1.BeginCollectionScan("scan_edge")
	if err != nil {
		t.Fatalf("BeginCollectionScan tx1: %v", err)
	}
	var page1 []string
	hasMore, err := scan1.NextPage(10, func(rec DocumentRecord) (bool, error) {
		page1 = append(page1, string(rec.ID))
		return false, nil // stop early after k1
	})
	if err != nil {
		t.Fatalf("NextPage page1: %v", err)
	}
	if !hasMore {
		t.Fatalf("NextPage page1 hasMore = false, want true (k2, k3 remain)")
	}
	if len(page1) != 1 || page1[0] != "k1" {
		t.Fatalf("page1 = %v, want [k1]", page1)
	}
	var page2 []string
	hasMore, err = scan1.NextPage(10, func(rec DocumentRecord) (bool, error) {
		page2 = append(page2, string(rec.ID))
		if string(rec.ID) == "k3" {
			// Stop on last visible row (k4 is staged-deleted).
			return false, nil
		}
		return true, nil
	})
	if err != nil {
		t.Fatalf("NextPage page2: %v", err)
	}
	if hasMore {
		t.Fatalf("NextPage page2 hasMore = true, want false (only tombstoned k4 follows)")
	}
	if len(page2) != 2 || page2[0] != "k2" || page2[1] != "k3" {
		t.Fatalf("page2 = %v, want [k2 k3]", page2)
	}

	// 2. PRRT_kwDOWSOVKs7Kj1Nq: RefreshSnapshot in READ COMMITTED invalidates
	//    an already-open scan cursor with ErrTxnConflict.
	tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction tx2: %v", err)
	}
	defer func() { _ = tx2.Abort() }()
	scan2, err := tx2.BeginCollectionScan("scan_edge")
	if err != nil {
		t.Fatalf("BeginCollectionScan tx2: %v", err)
	}
	if _, err := col.Insert([]byte("k5"), []byte(`{"id":"k5"}`)); err != nil {
		t.Fatalf("concurrent Insert k5: %v", err)
	}
	if err := tx2.RefreshSnapshot(); err != nil {
		t.Fatalf("tx2.RefreshSnapshot: %v", err)
	}
	if _, err := scan2.NextPage(2, func(DocumentRecord) (bool, error) { return true, nil }); !errors.Is(err, ErrTxnConflict) {
		t.Fatalf("NextPage after RefreshSnapshot err = %v, want ErrTxnConflict", err)
	}

	// 3. PRRT_kwDOWSOVKs7Kj1Nx: StageDropCollection + StageCreateCollection
	//    invalidates an already-open scan cursor with ErrTxnConflict.
	tx3, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction tx3: %v", err)
	}
	defer func() { _ = tx3.Abort() }()
	scan3, err := tx3.BeginCollectionScan("scan_edge")
	if err != nil {
		t.Fatalf("BeginCollectionScan tx3: %v", err)
	}
	if err := tx3.StageDropCollection("scan_edge"); err != nil {
		t.Fatalf("StageDropCollection: %v", err)
	}
	if err := tx3.StageCreateCollection(CollectionMeta{Name: "scan_edge"}); err != nil {
		t.Fatalf("StageCreateCollection: %v", err)
	}
	if _, err := scan3.NextPage(2, func(DocumentRecord) (bool, error) { return true, nil }); !errors.Is(err, ErrTxnConflict) {
		t.Fatalf("NextPage after drop+recreate err = %v, want ErrTxnConflict", err)
	}

	// 4. Codex P2 PRRT_kwDOWSOVKs7KkSvS: NextPage revalidates RLS authorization
	//    when RLS is enabled after cursor creation or a scoped bypass is released.
	tx4, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction tx4: %v", err)
	}
	defer func() { _ = tx4.Abort() }()
	scan4, err := tx4.BeginCollectionScan("scan_edge")
	if err != nil {
		t.Fatalf("BeginCollectionScan tx4: %v", err)
	}
	mgr.SetCollectionRLSPolicy("scan_edge", RLSPolicy{Enabled: true, TenantField: "tenant"})
	if _, err := scan4.NextPage(2, func(DocumentRecord) (bool, error) { return true, nil }); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("NextPage after RLS enabled err = %v, want ErrRLSMissingPrincipal", err)
	}

	bypassCtx := WithPrincipal(context.Background(), Principal{AllowBypass: true})
	tx5, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction tx5: %v", err)
	}
	defer func() { _ = tx5.Abort() }()
	releaseBypass, err := tx5.AuthorizeScopedRLSBypassForCollection(bypassCtx, "scan_edge")
	if err != nil {
		t.Fatalf("AuthorizeScopedRLSBypassForCollection: %v", err)
	}
	scan5, err := tx5.BeginCollectionScan("scan_edge")
	if err != nil {
		releaseBypass()
		t.Fatalf("BeginCollectionScan tx5: %v", err)
	}
	releaseBypass()
	if _, err := scan5.NextPage(2, func(DocumentRecord) (bool, error) { return true, nil }); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("NextPage after scoped RLS bypass released err = %v, want ErrRLSMissingPrincipal", err)
	}
}

func TestCodeRabbitAndCodex_SwapBackupRLSEdgeCasesAndBatchDeleteChangeStream(t *testing.T) {
	dir := t.TempDir()
	db := openCollectionCommandWALDB(t, dir)
	defer func() { _ = db.Close() }()
	m1 := NewCollectionManager(db)
	defer func() { _ = m1.Close() }()
	m2 := NewCollectionManager(db)
	defer func() { _ = m2.Close() }()

	// 1. PRRT_kwDOWSOVKs7Kjpiq: moveSwapBackupRLSPolicyByIncarnation clears
	//    rlsExplicitDisabled[to] while active and restores it on cleanup.
	srcPol := RLSPolicy{Enabled: true, TenantField: "tenant"}
	m1.bindSwapBackupRLSPolicy("mv_from", srcPol, 101)
	m1.SetCollectionRLSPolicy("mv_to", RLSPolicy{}) // sets rlsExplicitDisabled["mv_to"]
	setDBSwapBackupRLSPolicy(db, "mv_to", 999, RLSPolicy{Enabled: true, TenantField: "sibling_bak"})
	defer deleteDBSwapBackupRLSPolicy(db, "mv_to", 999)
	if m1.CollectionRLSPolicy("mv_to").Enabled {
		t.Fatalf("expected mv_to disabled on m1 before move due to explicit disable")
	}
	m1.moveSwapBackupRLSPolicyByIncarnation("mv_from", 101, "mv_to", 202, RLSPolicy{}, false)
	if got := m1.CollectionRLSPolicy("mv_to"); !got.Enabled || got.TenantField != "tenant" {
		t.Fatalf("mv_to policy after move = %+v, want enabled tenant", got)
	}
	m1.restoreSwapBackupRLSPolicyByIncarnation("mv_to", 202)
	if got := m1.CollectionRLSPolicy("mv_to"); got.Enabled {
		t.Fatalf("mv_to policy after restore = %+v, want disabled (explicit disable preserved)", got)
	}

	// 2. PRRT_kwDOWSOVKs7Kjpi0: bindSwapBackupRLSPolicy replacing an active
	//    temporary binding with a DIFFERENT incarnation preserves the original
	//    pre-temporary baseline rather than snapshotting the old temp policy.
	origPol := RLSPolicy{Enabled: true, TenantField: "orig_tenant"}
	m1.SetCollectionRLSPolicy("rebind_diff_inc", origPol)
	m1.bindSwapBackupRLSPolicy("rebind_diff_inc", RLSPolicy{Enabled: true, TenantField: "temp1"}, 301)
	m1.bindSwapBackupRLSPolicy("rebind_diff_inc", RLSPolicy{Enabled: true, TenantField: "temp2"}, 302)
	if got := m1.CollectionRLSPolicy("rebind_diff_inc"); !got.Enabled || got.TenantField != "temp2" {
		t.Fatalf("after diff-inc rebind got %+v, want temp2", got)
	}
	m1.restoreSwapBackupRLSPolicyByIncarnation("rebind_diff_inc", 302)
	if got := m1.CollectionRLSPolicy("rebind_diff_inc"); !got.Enabled || got.TenantField != "orig_tenant" {
		t.Fatalf("after diff-inc restore got %+v, want orig_tenant", got)
	}

	// 3. PRRT_kwDOWSOVKs7Kjpi7: bindSwapBackupRLSPolicy with !Enabled and
	//    nonzero incarnation still registers m1 in the incarnation registry so
	//    DB-level incarnation cleanup restores m1's pre-temporary policy.
	m1.SetCollectionRLSPolicy("disabled_temp_reg", origPol)
	m1.bindSwapBackupRLSPolicy("disabled_temp_reg", RLSPolicy{}, 401)
	if got := m1.CollectionRLSPolicy("disabled_temp_reg"); got.Enabled {
		t.Fatalf("expected disabled policy while temporary disabled bind active, got %+v", got)
	}
	restoreSwapBackupRLSPolicyForDBIncarnation(db, "disabled_temp_reg", 401)
	if got := m1.CollectionRLSPolicy("disabled_temp_reg"); !got.Enabled || got.TenantField != "orig_tenant" {
		t.Fatalf("after DB incarnation cleanup got %+v, want orig_tenant", got)
	}

	// 4. PRRT_kwDOWSOVKs7KjpjC: transactional Delete emits PriorDocument so
	//    tenant watchers receive deletes performed under AuthorizeRLSBypassForCollection.
	m1.SetCollectionRLSPolicy("tx_del_rls", RLSPolicy{Enabled: true, TenantField: "tenant"})
	if _, err := m1.CreateCollection(&CollectionMeta{Name: "tx_del_rls"}); err != nil {
		t.Fatalf("CreateCollection tx_del_rls: %v", err)
	}
	delCol, err := m1.OpenCollection("tx_del_rls")
	if err != nil {
		t.Fatalf("OpenCollection tx_del_rls: %v", err)
	}
	t1Ctx := WithPrincipal(context.Background(), Principal{TenantID: "t1"})
	t2Ctx := WithPrincipal(context.Background(), Principal{TenantID: "t2"})
	bypassCtx := WithPrincipal(context.Background(), Principal{AllowBypass: true})
	if _, err := delCol.InsertContext(bypassCtx, []byte("d1"), []byte(`{"tenant":"t1","v":1}`)); err != nil {
		t.Fatalf("Insert d1: %v", err)
	}
	if _, err := delCol.InsertContext(bypassCtx, []byte("d2"), []byte(`{"tenant":"t2","v":2}`)); err != nil {
		t.Fatalf("Insert d2: %v", err)
	}
	wT1, err := m1.Watch(t1Ctx, WatchOptions{Collection: "tx_del_rls", BufferSize: 8})
	if err != nil {
		t.Fatalf("Watch t1: %v", err)
	}
	defer func() { _ = wT1.Close() }()
	wT2, err := m1.Watch(t2Ctx, WatchOptions{Collection: "tx_del_rls", BufferSize: 8})
	if err != nil {
		t.Fatalf("Watch t2: %v", err)
	}
	defer func() { _ = wT2.Close() }()

	txDel, err := m1.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction txDel: %v", err)
	}
	if err := txDel.AuthorizeRLSBypassForCollection(bypassCtx, "tx_del_rls"); err != nil {
		_ = txDel.Abort()
		t.Fatalf("AuthorizeRLSBypassForCollection: %v", err)
	}
	if ok, err := txDel.Delete("tx_del_rls", []byte("d1")); err != nil || !ok {
		_ = txDel.Abort()
		t.Fatalf("txDel.Delete(d1) = (%v, %v)", ok, err)
	}
	if err := txDel.Commit(context.Background()); err != nil {
		t.Fatalf("txDel.Commit: %v", err)
	}
	evT1, okT1, err := wT1.TryNext()
	if err != nil || !okT1 {
		t.Fatalf("t1 watcher TryNext = (ok=%v, err=%v), want (true, nil)", okT1, err)
	}
	if evT1.OperationType != ChangeOpDelete || string(evT1.DocumentID) != "d1" || len(evT1.PriorDocument) == 0 {
		t.Fatalf("t1 delete event = %+v, want delete d1 with non-empty PriorDocument", evT1)
	}
	if evT2, okT2, err := wT2.TryNext(); err != nil || okT2 {
		t.Fatalf("t2 watcher unexpectedly received t1 delete: (ok=%v, err=%v, ev=%+v)", okT2, err, evT2)
	}

	// 5. PRRT_kwDOWSOVKs7Kjxup: batch emitters route through c.emitChangeEvents
	//    so RequiresRLS stamps requiresRLS/capturedRLSUnrestorable even when
	//    the local manager policy was explicitly disabled.
	m1.SetCollectionRLSPolicy("batch_rls_src", RLSPolicy{Enabled: true, TenantField: "tenant"})
	if _, err := m1.CreateCollection(&CollectionMeta{Name: "batch_rls_src", RequiresRLS: true}); err != nil {
		t.Fatalf("CreateCollection batch_rls_src: %v", err)
	}
	bCol, err := m1.OpenCollection("batch_rls_src")
	if err != nil {
		t.Fatalf("OpenCollection batch_rls_src: %v", err)
	}
	if _, err := bCol.InsertContext(bypassCtx, []byte("b1"), []byte(`{"tenant":"t1","v":1}`)); err != nil {
		t.Fatalf("Insert b1: %v", err)
	}
	// Explicitly disable RLS on m1 while persisted RequiresRLS remains true.
	m1.SetCollectionRLSPolicy("batch_rls_src", RLSPolicy{})
	wbTenant, err := m1.Watch(t1Ctx, WatchOptions{Collection: "batch_rls_src", BufferSize: 8})
	if err != nil {
		t.Fatalf("Watch batch tenant: %v", err)
	}
	defer func() { _ = wbTenant.Close() }()
	wbBypass, err := m1.Watch(bypassCtx, WatchOptions{Collection: "batch_rls_src", BufferSize: 8})
	if err != nil {
		t.Fatalf("Watch batch bypass: %v", err)
	}
	defer func() { _ = wbBypass.Close() }()

	// Emit via batch update helper (previously called c.manager.emitChangeEvents directly).
	bCol.emitUpdateBatchOwnedChangeEvents(
		[]updateBatchItem{{UpdateBatchItem: UpdateBatchItem{DocumentID: []byte("b1")}}},
		[]UpdateBatchResult{{Modified: true}},
		[][]byte{[]byte(`{"tenant":"t1","v":1}`)},
		[][]byte{[]byte(`{"tenant":"t1","v":2}`)},
	)
	bEv, bOk, err := wbBypass.TryNext()
	if err != nil || !bOk {
		t.Fatalf("batch bypass watcher TryNext = (ok=%v, err=%v), want (true, nil)", bOk, err)
	}
	if !bEv.capturedRLSUnrestorable {
		t.Fatalf("batch update event missing capturedRLSUnrestorable=true")
	}
	if leaked, hasLeaked, err := wbTenant.TryNext(); err != nil || hasLeaked {
		t.Fatalf("batch non-bypass watcher leaked RequiresRLS event: (has=%v, err=%v, ev=%+v)", hasLeaked, err, leaked)
	}
}
