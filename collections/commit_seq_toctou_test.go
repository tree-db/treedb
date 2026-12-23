package collections

import (
	"context"
	"errors"
	"math"
	"sync/atomic"
	"testing"

	"treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/pager"
)

func setAfterPublishBeforeCommitSeqTestHook(t *testing.T, fn func()) {
	t.Helper()
	prev := afterPublishBeforeCommitSeqTestHook.Load()
	if fn == nil {
		afterPublishBeforeCommitSeqTestHook.Store(nil)
	} else {
		afterPublishBeforeCommitSeqTestHook.Store(&fn)
	}
	t.Cleanup(func() {
		afterPublishBeforeCommitSeqTestHook.Store(prev)
	})
}

func TestCommitSeqForSystemRootPostPublishTOCTOU(t *testing.T) {
	t.Run("noindex_buffered_flush_preserves_exact_commit_seq_and_rebases_physical_rewrite", func(t *testing.T) {
		d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir(), Durability: backenddb.DurabilityWALOffRelaxed})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer func() { _ = d.Close() }()

		mgr := NewCollectionManager(d)
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name: "trace_totals",
			Options: CollectionOptions{
				DocumentFormat: DocumentFormatTemplateV1,
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("trace_totals")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}

		var enc TemplateV1Encoder
		if _, err := col.InsertBatch([][]byte{[]byte("p1")}, [][]byte{encodeTemplateDocForTest(t, &enc, []string{"service", "total"}, []any{"mcp", int64(1)})}); err != nil {
			t.Fatalf("insert p1: %v", err)
		}
		if err := col.Flush(); err != nil {
			t.Fatalf("flush p1: %v", err)
		}

		// Buffer a second doc so Flush runs flushBufferedNoIndexOnceLocked.
		if _, err := col.InsertBatch([][]byte{[]byte("b1")}, [][]byte{encodeTemplateDocForTest(t, &enc, []string{"service", "bucket", "total"}, []any{"mcp", "h1", int64(2)})}); err != nil {
			t.Fatalf("insert b1: %v", err)
		}

		// Simulate another commit advancing SystemRootPageID and CommitSeq right
		// after Publish* returns and before commitSeqForPublishedSystemRoot reads
		// db.StateToken().
		var hookFired atomic.Int32
		var publishedSeq uint64
		var publishedSysRoot uint64
		var racingSeq uint64
		var racingSysRoot uint64
		primaryRootName := collectionPrimaryRootName("trace_totals")
		setAfterPublishBeforeCommitSeqTestHook(t, func() {
			if !hookFired.CompareAndSwap(0, 1) {
				return
			}
			publishedSeq, publishedSysRoot = dbCommitSeqAndSystemRoot(d)
			_, _, _ = rewriteRootCopyWithIdenticalData(t, d, "trace_totals", primaryRootName)
			racingSeq, racingSysRoot = dbCommitSeqAndSystemRoot(d)
		})

		if err := col.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		if hookFired.Load() != 1 {
			t.Fatal("expected post-publish hook to fire")
		}
		if racingSysRoot == publishedSysRoot || racingSeq <= publishedSeq {
			t.Fatalf("expected racing commit to advance state: published=(seq=%d sys=%d) racing=(seq=%d sys=%d)", publishedSeq, publishedSysRoot, racingSeq, racingSysRoot)
		}
		// Prove the TOCTOU window actually occurred: commitSeqForSystemRoot would return 0.
		if got := col.commitSeqForSystemRoot(publishedSysRoot); got != 0 {
			t.Fatalf("expected commitSeqForSystemRoot(%d)=0 after racing commit, got %d", publishedSysRoot, got)
		}

		col.writeDomain.mu.RLock()
		gotDomainSeq := col.writeDomain.baseCommitSeq
		gotDomainSysRoot := col.writeDomain.baseSystemRoot
		col.writeDomain.mu.RUnlock()
		if gotDomainSeq != publishedSeq || gotDomainSysRoot != publishedSysRoot {
			t.Fatalf("domain state=(seq=%d sys=%d), want exact published (seq=%d sys=%d)", gotDomainSeq, gotDomainSysRoot, publishedSeq, publishedSysRoot)
		}
		cachedCatalog := col.writeDomain.catalogCache.Load()
		if cachedCatalog == nil || cachedCatalog.commitSeq != publishedSeq || cachedCatalog.systemRoot != publishedSysRoot {
			t.Fatalf("domain catalogCache=%+v, want exact published (seq=%d sys=%d)", cachedCatalog, publishedSeq, publishedSysRoot)
		}

		// Certify a physical-only rewrite whose minBaseCommitSeq > 0 (simulating
		// prior page retirement). A zero baseCommitSeq would fail closed here.
		setAfterPublishBeforeCommitSeqTestHook(t, nil)
		col.writeDomain.mu.RLock()
		oldPrimary := col.writeDomain.primaryRoot
		col.writeDomain.mu.RUnlock()
		snap := d.AcquireSnapshot()
		if snap == nil {
			t.Fatal("AcquireSnapshot returned nil")
		}
		cat, err := loadCollectionCatalog(snap, "trace_totals")
		_ = snap.Close()
		if err != nil || cat == nil {
			t.Fatalf("loadCollectionCatalog: cat=%v err=%v", cat, err)
		}
		newPrimary := cat.rootID(primaryRootName)
		if newPrimary == oldPrimary {
			t.Fatalf("expected rewritten primary root: old=%d new=%d", oldPrimary, newPrimary)
		}
		var rewriteHookCalls atomic.Int32
		var rewriteHookSeq atomic.Uint64
		var rewriteHookAccepted atomic.Bool
		setPhysicalRootRewriteTestHook(t, func(p *pager.Pager, oldRootID, baseCommitSeq, newRootID uint64) bool {
			rewriteHookCalls.Add(1)
			rewriteHookSeq.Store(baseCommitSeq)
			ok := p == d.Pager() && oldRootID == oldPrimary && newRootID == newPrimary && baseCommitSeq == publishedSeq
			if ok {
				rewriteHookAccepted.Store(true)
			}
			return ok
		})

		// Exercise physical-root rebasing directly while the empty write domain
		// still holds (oldPrimary, publishedSeq, publishedSysRoot); inserting b2
		// first would let ensureWriteDomainLocked reload the latest catalog and
		// bypass the physical-rewrite hook.
		col.writeDomain.mu.Lock()
		_, revalErr := col.revalidateBufferedWriteDomainLocked(col.writeDomain)
		revalPrimary := col.writeDomain.primaryRoot
		revalSeq := col.writeDomain.baseCommitSeq
		revalSysRoot := col.writeDomain.baseSystemRoot
		col.writeDomain.mu.Unlock()
		if revalErr != nil {
			t.Fatalf("revalidateBufferedWriteDomainLocked across minBaseCommitSeq>0 rewrite failed: %v", revalErr)
		}
		if rewriteHookCalls.Load() != 1 || rewriteHookSeq.Load() != publishedSeq || !rewriteHookAccepted.Load() {
			t.Fatalf("physical rewrite hook calls=%d baseCommitSeq=%d accepted=%v, want calls=1 baseCommitSeq=%d accepted=true", rewriteHookCalls.Load(), rewriteHookSeq.Load(), rewriteHookAccepted.Load(), publishedSeq)
		}
		if revalPrimary != newPrimary || revalSeq != racingSeq || revalSysRoot != racingSysRoot {
			t.Fatalf("revalidated domain=(primary=%d seq=%d sys=%d), want (primary=%d seq=%d sys=%d)", revalPrimary, revalSeq, revalSysRoot, newPrimary, racingSeq, racingSysRoot)
		}

		if _, err := col.InsertBatch([][]byte{[]byte("b2")}, [][]byte{encodeTemplateDocForTest(t, &enc, []string{"service", "total"}, []any{"mcp", int64(3)})}); err != nil {
			t.Fatalf("insert b2: %v", err)
		}
		if err := col.Flush(); err != nil {
			t.Fatalf("flush b2 across minBaseCommitSeq>0 rewrite failed: %v", err)
		}
		assertTemplateDocStored(t, col, []byte("b2"), "mcp")
	})

	t.Run("indexed_buffered_flush_preserves_exact_commit_seq", func(t *testing.T) {
		d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir(), Durability: backenddb.DurabilityWALOffRelaxed})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer func() { _ = d.Close() }()

		mgr := NewCollectionManager(d)
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name: "items",
			Options: CollectionOptions{
				BufferedIndexedWrites: true,
			},
			Indexes: []IndexDefinition{
				{Name: "by_kind", Field: "kind", ValueType: IndexValueString},
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("items")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}

		if _, err := col.Insert([]byte("k1"), []byte(`{"kind":"a"}`)); err != nil {
			t.Fatalf("insert k1: %v", err)
		}
		if err := col.Flush(); err != nil {
			t.Fatalf("flush k1: %v", err)
		}
		if _, err := col.Insert([]byte("k2"), []byte(`{"kind":"b"}`)); err != nil {
			t.Fatalf("insert k2: %v", err)
		}

		var hookFired atomic.Int32
		var publishedSeq, publishedSysRoot uint64
		var racingSeq, racingSysRoot uint64
		primaryRootName := collectionPrimaryRootName("items")
		setAfterPublishBeforeCommitSeqTestHook(t, func() {
			if !hookFired.CompareAndSwap(0, 1) {
				return
			}
			publishedSeq, publishedSysRoot = dbCommitSeqAndSystemRoot(d)
			_, _, _ = rewriteRootCopyWithIdenticalData(t, d, "items", primaryRootName)
			racingSeq, racingSysRoot = dbCommitSeqAndSystemRoot(d)
		})

		if err := col.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		if hookFired.Load() != 1 || racingSysRoot == publishedSysRoot || racingSeq <= publishedSeq {
			t.Fatalf("hook/race did not advance state: fired=%d pub=(%d,%d) race=(%d,%d)", hookFired.Load(), publishedSeq, publishedSysRoot, racingSeq, racingSysRoot)
		}
		col.writeDomain.mu.RLock()
		gotDomainSeq, gotDomainSysRoot := col.writeDomain.baseCommitSeq, col.writeDomain.baseSystemRoot
		col.writeDomain.mu.RUnlock()
		if gotDomainSeq != publishedSeq || gotDomainSysRoot != publishedSysRoot {
			t.Fatalf("indexed domain state=(seq=%d sys=%d), want exact published (seq=%d sys=%d)", gotDomainSeq, gotDomainSysRoot, publishedSeq, publishedSysRoot)
		}
		cachedCatalog := col.writeDomain.catalogCache.Load()
		if cachedCatalog == nil || cachedCatalog.commitSeq != publishedSeq || cachedCatalog.systemRoot != publishedSysRoot {
			t.Fatalf("indexed domain catalogCache=%+v, want exact published (seq=%d sys=%d)", cachedCatalog, publishedSeq, publishedSysRoot)
		}
	})

	t.Run("prepared_indexed_async_flush_preserves_exact_commit_seq", func(t *testing.T) {
		d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir(), Durability: backenddb.DurabilityWALOffRelaxed})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer func() { _ = d.Close() }()

		mgr := NewCollectionManager(d)
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name: "async_items",
			Options: CollectionOptions{
				BufferedIndexedWrites: true,
			},
			Indexes: []IndexDefinition{
				{Name: "by_kind", Field: "kind", ValueType: IndexValueString},
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("async_items")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}

		if _, err := col.Insert([]byte("a1"), []byte(`{"kind":"x"}`)); err != nil {
			t.Fatalf("insert a1: %v", err)
		}
		if err := col.Flush(); err != nil {
			t.Fatalf("flush a1: %v", err)
		}
		if _, err := col.Insert([]byte("a2"), []byte(`{"kind":"y"}`)); err != nil {
			t.Fatalf("insert a2: %v", err)
		}

		work, err := col.prepareIndexedAsyncPublish()
		if err != nil || work == nil {
			t.Fatalf("prepareIndexedAsyncPublish: work=%v err=%v", work, err)
		}
		if work.pin != nil {
			defer func() { _ = work.pin.Close() }()
		}

		var hookFired atomic.Int32
		var publishedSeq, publishedSysRoot uint64
		var racingSeq, racingSysRoot uint64
		primaryRootName := collectionPrimaryRootName("async_items")
		setAfterPublishBeforeCommitSeqTestHook(t, func() {
			if !hookFired.CompareAndSwap(0, 1) {
				return
			}
			publishedSeq, publishedSysRoot = dbCommitSeqAndSystemRoot(d)
			_, _, _ = rewriteRootCopyWithIdenticalData(t, d, "async_items", primaryRootName)
			racingSeq, racingSysRoot = dbCommitSeqAndSystemRoot(d)
		})

		if err := col.publishPreparedIndexedFlush(work); err != nil {
			t.Fatalf("publishPreparedIndexedFlush: %v", err)
		}
		if hookFired.Load() != 1 || racingSysRoot == publishedSysRoot || racingSeq <= publishedSeq {
			t.Fatalf("hook/race did not advance state: fired=%d pub=(%d,%d) race=(%d,%d)", hookFired.Load(), publishedSeq, publishedSysRoot, racingSeq, racingSysRoot)
		}
		col.writeDomain.mu.RLock()
		gotDomainSeq, gotDomainSysRoot := col.writeDomain.baseCommitSeq, col.writeDomain.baseSystemRoot
		col.writeDomain.mu.RUnlock()
		if gotDomainSeq != publishedSeq || gotDomainSysRoot != publishedSysRoot {
			t.Fatalf("async domain state=(seq=%d sys=%d), want exact published (seq=%d sys=%d)", gotDomainSeq, gotDomainSysRoot, publishedSeq, publishedSysRoot)
		}
		col.catalogMu.Lock()
		gotCatalogSeq := col.catalogCommitSeq
		col.catalogMu.Unlock()
		if gotCatalogSeq != publishedSeq {
			t.Fatalf("async catalogCommitSeq=%d, want %d", gotCatalogSeq, publishedSeq)
		}
	})

	t.Run("prepared_indexed_async_flush_queued_run_survives_min_base_commit_seq_rewrite", func(t *testing.T) {
		d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir(), Durability: backenddb.DurabilityWALOffRelaxed})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer func() { _ = d.Close() }()

		mgr := NewCollectionManager(d)
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name: "async_queued",
			Options: CollectionOptions{
				BufferedIndexedWrites: true,
			},
			Indexes: []IndexDefinition{
				{Name: "by_kind", Field: "kind", ValueType: IndexValueString},
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("async_queued")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}

		if _, err := col.Insert([]byte("a1"), []byte(`{"kind":"x"}`)); err != nil {
			t.Fatalf("insert a1: %v", err)
		}
		if err := col.Flush(); err != nil {
			t.Fatalf("flush a1: %v", err)
		}
		if _, err := col.Insert([]byte("a2"), []byte(`{"kind":"y"}`)); err != nil {
			t.Fatalf("insert a2: %v", err)
		}

		work, err := col.prepareIndexedAsyncPublish()
		if err != nil || work == nil {
			t.Fatalf("prepareIndexedAsyncPublish: work=%v err=%v", work, err)
		}
		if work.pin != nil {
			defer func() { _ = work.pin.Close() }()
		}

		// Queue another indexed write while the async publish is still in flight
		// so completion retargets the queued run onto the newly published roots.
		if _, err := col.Insert([]byte("a3"), []byte(`{"kind":"z"}`)); err != nil {
			t.Fatalf("insert queued a3: %v", err)
		}

		var hookFired atomic.Int32
		var publishedSeq, publishedSysRoot uint64
		var racingSeq, racingSysRoot uint64
		primaryRootName := collectionPrimaryRootName("async_queued")
		setAfterPublishBeforeCommitSeqTestHook(t, func() {
			if !hookFired.CompareAndSwap(0, 1) {
				return
			}
			publishedSeq, publishedSysRoot = dbCommitSeqAndSystemRoot(d)
			_, _, _ = rewriteRootCopyWithIdenticalData(t, d, "async_queued", primaryRootName)
			racingSeq, racingSysRoot = dbCommitSeqAndSystemRoot(d)
		})

		if err := col.publishPreparedIndexedFlush(work); err != nil {
			t.Fatalf("publishPreparedIndexedFlush: %v", err)
		}
		if hookFired.Load() != 1 || racingSysRoot == publishedSysRoot || racingSeq <= publishedSeq {
			t.Fatalf("hook/race did not advance state: fired=%d pub=(%d,%d) race=(%d,%d)", hookFired.Load(), publishedSeq, publishedSysRoot, racingSeq, racingSysRoot)
		}

		col.writeDomain.mu.RLock()
		gotDomainSeq := col.writeDomain.baseCommitSeq
		gotDomainSysRoot := col.writeDomain.baseSystemRoot
		oldPrimary := col.writeDomain.primaryRoot
		stillQueued := col.writeDomain.count > 0 && hasBufferedIndexedRootRuns(col.writeDomain)
		col.writeDomain.mu.RUnlock()
		if gotDomainSeq != publishedSeq || gotDomainSysRoot != publishedSysRoot {
			t.Fatalf("async domain state=(seq=%d sys=%d), want exact published (seq=%d sys=%d)", gotDomainSeq, gotDomainSysRoot, publishedSeq, publishedSysRoot)
		}
		if !stillQueued {
			t.Fatal("expected queued indexed run a3 to remain pending after async completion")
		}
		if got := col.writeDomain.catalogCache.Load(); got == nil || got.commitSeq != publishedSeq || got.systemRoot != publishedSysRoot {
			t.Fatalf("async domain catalogCache=%+v, want exact published (seq=%d sys=%d)", got, publishedSeq, publishedSysRoot)
		}

		// Certify the racing physical rewrite only when baseCommitSeq is nonzero
		// in [publishedSeq, racingSeq). A zero baseCommitSeq would fail closed.
		setAfterPublishBeforeCommitSeqTestHook(t, nil)
		snap := d.AcquireSnapshot()
		if snap == nil {
			t.Fatal("AcquireSnapshot returned nil")
		}
		cat, err := loadCollectionCatalog(snap, "async_queued")
		_ = snap.Close()
		if err != nil || cat == nil {
			t.Fatalf("loadCollectionCatalog: cat=%v err=%v", cat, err)
		}
		newPrimary := cat.rootID(primaryRootName)
		if newPrimary == oldPrimary {
			t.Fatalf("expected rewritten primary root: old=%d new=%d", oldPrimary, newPrimary)
		}
		setPhysicalRootRewriteTestHook(t, func(p *pager.Pager, oldRootID, baseCommitSeq, newRootID uint64) bool {
			return p == d.Pager() && oldRootID == oldPrimary && newRootID == newPrimary && baseCommitSeq >= publishedSeq && baseCommitSeq < racingSeq
		})

		if err := col.Flush(); err != nil {
			t.Fatalf("Flush queued a3 across minBaseCommitSeq>0 rewrite failed: %v", err)
		}
		for _, tc := range []struct {
			id   string
			want string
		}{
			{id: "a2", want: `"kind":"y"`},
			{id: "a3", want: `"kind":"z"`},
		} {
			got, err := col.Get([]byte(tc.id))
			if err != nil {
				t.Fatalf("Get(%s): %v", tc.id, err)
			}
			if string(got) != "{"+tc.want+"}" {
				t.Fatalf("Get(%s)=%q, want {%s}", tc.id, got, tc.want)
			}
		}
	})

	t.Run("command_wal_txn_mvcc_commit_preserves_exact_commit_seq", func(t *testing.T) {
		opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, t.TempDir())
		d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer func() { _ = cleanup() }()

		mgr := NewCollectionManager(d)
		for _, name := range []string{"c1", "c2"} {
			if _, err := mgr.CreateCollection(&CollectionMeta{Name: name}); err != nil {
				t.Fatalf("CreateCollection(%s): %v", name, err)
			}
		}
		c1, err := mgr.OpenCollection("c1")
		if err != nil {
			t.Fatalf("OpenCollection(c1): %v", err)
		}
		c2, err := mgr.OpenCollection("c2")
		if err != nil {
			t.Fatalf("OpenCollection(c2): %v", err)
		}

		// Seed c1 and flush so tx.Commit()'s pre-flush does not consume the hook.
		if _, err := c1.Insert([]byte("seed"), []byte(`{"v":1}`)); err != nil {
			t.Fatalf("seed c1: %v", err)
		}
		if err := c1.Flush(); err != nil {
			t.Fatalf("flush c1: %v", err)
		}

		var hookFired atomic.Int32
		var publishedSeq, publishedSysRoot uint64
		var racingSeq, racingSysRoot uint64
		primaryRootName := collectionPrimaryRootName("c1")
		setAfterPublishBeforeCommitSeqTestHook(t, func() {
			if !hookFired.CompareAndSwap(0, 1) {
				return
			}
			// Pin the published snapshot so the racing commit cannot recycle
			// publishedSysRoot and mask the overtaken-root check.
			pin := d.AcquireSnapshot()
			if pin != nil {
				defer func() { _ = pin.Close() }()
			}
			publishedSeq, publishedSysRoot = dbCommitSeqAndSystemRoot(d)
			// Publish a concurrent Command-WAL commit directly on d (bypassing
			// c1.writeDomain.mu and reusing tx.Commit's held rawPublishLock).
			snap := d.AcquireSnapshot()
			if snap == nil {
				t.Errorf("AcquireSnapshot returned nil")
				return
			}
			cat, err := loadCollectionCatalog(snap, "c1")
			if err != nil || cat == nil {
				_ = snap.Close()
				t.Errorf("loadCollectionCatalog(c1): cat=%v err=%v", cat, err)
				return
			}
			oldRoot := cat.rootID(primaryRootName)
			it, err := snap.IteratorAtRoot(oldRoot, nil, nil)
			if err != nil || !it.Valid() {
				if it != nil {
					_ = it.Close()
				}
				_ = snap.Close()
				t.Errorf("IteratorAtRoot(c1): err=%v", err)
				return
			}
			k := append([]byte(nil), it.UnsafeKey()...)
			rawVal, ptr, flags := it.UnsafeEntry()
			v := append([]byte(nil), rawVal...)
			_ = it.Close()
			_ = snap.Close()

			mt := memtable.New()
			mt.SetEntry(k, v, ptr, flags)
			deltaIt := mt.NewIterator(nil, nil)
			defer func() { _ = deltaIt.Close() }()

			payload, err := commitlog.EncodeCollectionTxnBatchPayload([]commitlog.CollectionTxnBatch{{
				Collection: "c1",
				Deletes:    [][]byte{[]byte("nonexistent")},
			}})
			if err != nil {
				t.Errorf("EncodeCollectionTxnBatchPayload: %v", err)
				return
			}
			intent, err := d.NewTrustedCommandWALIntent(
				commitlog.CommandKindCollectionTxnBatch,
				commitlog.CommandScopeCollection,
				commitlog.PayloadFormatCollectionTxnBatchV1,
				payload,
			)
			if err != nil {
				t.Errorf("NewTrustedCommandWALIntent: %v", err)
				return
			}
			if _, _, err := d.PublishStagedOrderedRootDeltaGroupWithCommandWALAndSystemDeltaBuilder(
				[]backenddb.OrderedRootDeltaPublishInput{{BaseRoot: oldRoot, Iter: deltaIt}},
				intent,
				func(ids []uint64) (iterator.UnsafeIterator, error) {
					return buildSystemDeltaIterator(map[string][]byte{
						systemCollectionRootKey(primaryRootName): encodeRootID(ids[0]),
					})
				},
			); err != nil {
				t.Errorf("concurrent Command-WAL publish: %v", err)
				return
			}
			racingSeq, racingSysRoot = dbCommitSeqAndSystemRoot(d)
		})

		tx, err := mgr.BeginTransaction()
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		defer func() { _ = tx.Abort() }()
		if _, err := tx.Insert("c1", []byte("t1"), []byte(`{"v":10}`)); err != nil {
			t.Fatalf("tx.Insert c1: %v", err)
		}
		if _, err := tx.Insert("c2", []byte("t2"), []byte(`{"v":20}`)); err != nil {
			t.Fatalf("tx.Insert c2: %v", err)
		}
		if err := tx.Commit(context.Background()); err != nil {
			t.Fatalf("tx.Commit: %v", err)
		}
		if hookFired.Load() != 1 || racingSysRoot == publishedSysRoot || racingSeq <= publishedSeq {
			t.Fatalf("hook/race did not advance state: fired=%d pub=(%d,%d) race=(%d,%d)", hookFired.Load(), publishedSeq, publishedSysRoot, racingSeq, racingSysRoot)
		}
		for _, col := range []*Collection{c1, c2} {
			col.writeDomain.mu.RLock()
			gotDomainSeq, gotDomainSysRoot := col.writeDomain.baseCommitSeq, col.writeDomain.baseSystemRoot
			col.writeDomain.mu.RUnlock()
			if gotDomainSeq != publishedSeq || gotDomainSysRoot != publishedSysRoot {
				t.Fatalf("%s domain state=(seq=%d sys=%d), want exact published (seq=%d sys=%d)", col.name, gotDomainSeq, gotDomainSysRoot, publishedSeq, publishedSysRoot)
			}
			cachedCatalog := col.writeDomain.catalogCache.Load()
			if cachedCatalog == nil || cachedCatalog.commitSeq != publishedSeq || cachedCatalog.systemRoot != publishedSysRoot {
				t.Fatalf("%s domain catalogCache=%+v, want exact published (seq=%d sys=%d)", col.name, cachedCatalog, publishedSeq, publishedSysRoot)
			}
		}
	})

	t.Run("non_wal_txn_mvcc_commit_stays_fail_closed_on_overtaken_root", func(t *testing.T) {
		d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir(), Durability: backenddb.DurabilityWALOffRelaxed})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer func() { _ = d.Close() }()

		mgr := NewCollectionManager(d)
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "nowal"}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("nowal")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if _, err := col.Insert([]byte("seed"), []byte(`{"v":1}`)); err != nil {
			t.Fatalf("seed: %v", err)
		}
		if err := col.Flush(); err != nil {
			t.Fatalf("flush seed: %v", err)
		}

		var hookFired atomic.Int32
		var publishedSeq, publishedSysRoot uint64
		var racingSeq, racingSysRoot uint64
		primaryRootName := collectionPrimaryRootName("nowal")
		setAfterPublishBeforeCommitSeqTestHook(t, func() {
			if !hookFired.CompareAndSwap(0, 1) {
				return
			}
			// Pin the published snapshot so the racing commit cannot recycle
			// publishedSysRoot and mask the overtaken-root check.
			pin := d.AcquireSnapshot()
			if pin != nil {
				defer func() { _ = pin.Close() }()
			}
			publishedSeq, publishedSysRoot = dbCommitSeqAndSystemRoot(d)
			_, _, _ = rewriteRootCopyWithIdenticalData(t, d, "nowal", primaryRootName)
			racingSeq, racingSysRoot = dbCommitSeqAndSystemRoot(d)
		})

		tx, err := mgr.BeginTransaction()
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		defer func() { _ = tx.Abort() }()
		if _, err := tx.Insert("nowal", []byte("t1"), []byte(`{"v":2}`)); err != nil {
			t.Fatalf("tx.Insert: %v", err)
		}
		if err := tx.Commit(context.Background()); err != nil {
			t.Fatalf("tx.Commit: %v", err)
		}
		if hookFired.Load() != 1 || racingSysRoot == publishedSysRoot || racingSeq <= publishedSeq {
			t.Fatalf("expected post-publish hook to advance system root: fired=%d pub=(%d,%d) race=(%d,%d)", hookFired.Load(), publishedSeq, publishedSysRoot, racingSeq, racingSysRoot)
		}
		// Non-WAL optimistic publish must NOT guess CommitSeq from buildSystemDelta.
		col.writeDomain.mu.RLock()
		gotDomainSeq := col.writeDomain.baseCommitSeq
		col.writeDomain.mu.RUnlock()
		if gotDomainSeq != 0 {
			t.Fatalf("non-WAL optimistic txn domain.baseCommitSeq=%d, want 0 (fail-closed)", gotDomainSeq)
		}
	})

	t.Run("capture_preflight_resets_on_error_and_overflow_guards", func(t *testing.T) {
		if got := publishedCommitSeqFromPreCommit(0); got != 0 {
			t.Fatalf("publishedCommitSeqFromPreCommit(0)=%d, want 0", got)
		}
		if got := publishedCommitSeqFromPreCommit(math.MaxUint64); got != 0 {
			t.Fatalf("publishedCommitSeqFromPreCommit(MaxUint64)=%d, want 0", got)
		}
		if got := publishedCommitSeqFromPreCommit(41); got != 42 {
			t.Fatalf("publishedCommitSeqFromPreCommit(41)=%d, want 42", got)
		}

		var c Collection
		preSeq := uint64(99)
		sentinel := errors.New("preflight rejected")
		wrapped := c.capturePublishedCommitSeqPreflight(func() error { return sentinel }, &preSeq)
		if err := wrapped(); !errors.Is(err, sentinel) {
			t.Fatalf("wrapped() err=%v, want %v", err, sentinel)
		}
		if preSeq != 0 {
			t.Fatalf("preSeq=%d after failed preflight, want 0", preSeq)
		}
	})

	t.Run("remember_catalog_without_proof_stays_zero_when_overtaken", func(t *testing.T) {
		d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir(), Durability: backenddb.DurabilityWALOffRelaxed})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer func() { _ = d.Close() }()

		mgr := NewCollectionManager(d)
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "unproven"}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("unproven")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		snap := d.AcquireSnapshot()
		if snap == nil {
			t.Fatal("AcquireSnapshot returned nil")
		}
		// Keep snap pinned through insert so olderRoot cannot be recycled by the
		// freelist before rememberCatalogAtSystemRoot inspects current state.
		defer func() { _ = snap.Close() }()
		olderRoot := snapshotSystemRoot(snap)
		olderCatalog, err := loadCollectionCatalog(snap, "unproven")
		if err != nil || olderCatalog == nil {
			t.Fatalf("loadCollectionCatalog: cat=%v err=%v", olderCatalog, err)
		}
		if _, err := col.Insert([]byte("k1"), []byte(`{"v":1}`)); err != nil {
			t.Fatalf("insert k1: %v", err)
		}
		if err := col.Flush(); err != nil {
			t.Fatalf("flush k1: %v", err)
		}
		if _, curRoot := dbCommitSeqAndSystemRoot(d); curRoot == olderRoot {
			t.Fatalf("expected insert+flush to advance system root past %d", olderRoot)
		}
		col.rememberCatalogAtSystemRoot(olderRoot, olderCatalog)
		col.catalogMu.Lock()
		gotSeq, gotRoot := col.catalogCommitSeq, col.catalogSystemRoot
		col.catalogMu.Unlock()
		if gotSeq != 0 || gotRoot != olderRoot {
			t.Fatalf("rememberCatalogAtSystemRoot(overtaken)=(seq=%d root=%d), want (0, %d)", gotSeq, gotRoot, olderRoot)
		}
	})
}
