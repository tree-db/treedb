package collections

import (
	"bytes"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/pager"
)

func setPhysicalRootRewriteTestHook(t *testing.T, fn func(p *pager.Pager, oldRootID, baseCommitSeq, newRootID uint64) bool) {
	t.Helper()
	prev := physicalRootRewriteTestHook.Load()
	if fn == nil {
		physicalRootRewriteTestHook.Store(nil)
	} else {
		physicalRootRewriteTestHook.Store(&fn)
	}
	t.Cleanup(func() {
		physicalRootRewriteTestHook.Store(prev)
	})
}

func setFlushBufferedNoIndexBeforePublishTestHook(t *testing.T, fn func()) {
	t.Helper()
	prev := flushBufferedNoIndexBeforePublishTestHook.Load()
	if fn == nil {
		flushBufferedNoIndexBeforePublishTestHook.Store(nil)
	} else {
		flushBufferedNoIndexBeforePublishTestHook.Store(&fn)
	}
	t.Cleanup(func() {
		flushBufferedNoIndexBeforePublishTestHook.Store(prev)
	})
}

func setFlushBufferedIndexedBeforePublishTestHook(t *testing.T, fn func()) {
	t.Helper()
	prev := flushBufferedIndexedBeforePublishTestHook.Load()
	if fn == nil {
		flushBufferedIndexedBeforePublishTestHook.Store(nil)
	} else {
		flushBufferedIndexedBeforePublishTestHook.Store(&fn)
	}
	t.Cleanup(func() {
		flushBufferedIndexedBeforePublishTestHook.Store(prev)
	})
}

func encodeTemplateDocForTest(t *testing.T, enc *TemplateV1Encoder, fields []string, vals []any) []byte {
	t.Helper()
	doc, err := enc.EncodeDocument(fields, vals)
	if err != nil {
		t.Fatalf("EncodeDocument(%v): %v", fields, err)
	}
	return doc
}

func assertTemplateDocStored(t *testing.T, col *Collection, id []byte, wantSubstrings ...string) {
	t.Helper()
	got, err := col.Get(id)
	if err != nil {
		t.Fatalf("Get(%s): %v", id, err)
	}
	if !bytes.HasPrefix(got, []byte(templateV1StoredMagic)) {
		t.Fatalf("Get(%s) prefix=%q want template-v1 magic", id, got)
	}
	for _, sub := range wantSubstrings {
		if !bytes.Contains(got, []byte(sub)) {
			t.Fatalf("Get(%s)=%q missing %q", id, got, sub)
		}
	}
}

func rewriteRootCopyWithIdenticalData(t *testing.T, d *backenddb.DB, colName, rootName string) (oldRoot, newRoot, origCommitSeq uint64) {
	t.Helper()
	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	cat, err := loadCollectionCatalog(snap, colName)
	if err != nil || cat == nil {
		_ = snap.Close()
		t.Fatalf("loadCollectionCatalog(%s): cat=%v err=%v", colName, cat, err)
	}
	origCommitSeq = snapshotCommitSeq(snap)
	oldRoot = cat.rootID(rootName)
	if oldRoot == 0 {
		_ = snap.Close()
		t.Fatalf("expected non-zero root for %s", rootName)
	}
	it, err := snap.IteratorAtRoot(oldRoot, nil, nil)
	if err != nil {
		_ = snap.Close()
		t.Fatalf("IteratorAtRoot(%s): %v", rootName, err)
	}
	if !it.Valid() {
		_ = it.Close()
		_ = snap.Close()
		t.Fatalf("expected non-empty root %s", rootName)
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

	_, rootIDs, err := d.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder(
		[]backenddb.OrderedRootDeltaPublishInput{{BaseRoot: oldRoot, Iter: deltaIt}},
		func(ids []uint64) (iterator.UnsafeIterator, error) {
			return buildSystemDeltaIterator(map[string][]byte{
				systemCollectionRootKey(rootName): encodeRootID(ids[0]),
			})
		},
	)
	if err != nil {
		t.Fatalf("PublishOrderedRootDeltaGroupWithSystemDeltaBuilder(%s): %v", rootName, err)
	}
	if len(rootIDs) != 1 || rootIDs[0] == 0 || rootIDs[0] == oldRoot {
		t.Fatalf("expected new root ID for %s: old=%d new=%v", rootName, oldRoot, rootIDs)
	}
	return oldRoot, rootIDs[0], origCommitSeq
}

func appendRootOverlayForTest(t *testing.T, d *backenddb.DB, colName, rootName string, overlayRoot uint64) {
	t.Helper()
	_, _, err := d.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder(
		nil,
		func(_ []uint64) (iterator.UnsafeIterator, error) {
			return buildSystemDeltaIterator(map[string][]byte{
				systemCollectionRootOverlayKey(rootName): encodeRootIDList([]uint64{overlayRoot}),
			})
		},
	)
	if err != nil {
		t.Fatalf("publish overlay for %s/%s: %v", colName, rootName, err)
	}
}

func TestCollectionBufferedNoIndexRebasesPhysicalRootRewrite(t *testing.T) {
	cases := []struct {
		name            string
		rewritePrimary  bool
		rewriteTemplate bool
		midFlushRace    bool
		useFlushAll     bool
	}{
		{name: "primary_only_flush", rewritePrimary: true},
		{name: "template_only_flush", rewriteTemplate: true},
		{name: "both_roots_flush", rewritePrimary: true, rewriteTemplate: true},
		{name: "both_roots_flush_all", rewritePrimary: true, rewriteTemplate: true, useFlushAll: true},
		{name: "primary_only_mid_flush_preflight_race", rewritePrimary: true, midFlushRace: true},
		{name: "template_only_mid_flush_preflight_race", rewriteTemplate: true, midFlushRace: true},
		{name: "both_roots_mid_flush_preflight_race", rewritePrimary: true, rewriteTemplate: true, midFlushRace: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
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
			// Persist an initial doc with template shape A so both primary and
			// template roots exist before buffered writes start.
			persistedID := []byte("persisted-1")
			persistedDoc := encodeTemplateDocForTest(t, &enc, []string{"service", "total"}, []any{"mcp", int64(10)})
			if _, err := col.InsertBatch([][]byte{persistedID}, [][]byte{persistedDoc}); err != nil {
				t.Fatalf("insert persisted: %v", err)
			}
			if err := col.Flush(); err != nil {
				t.Fatalf("flush persisted: %v", err)
			}

			// Buffer a new doc with template shape B via InsertBatch so BOTH
			// domain.table and domain.templateTable have pending buffered writes.
			bufferedID := []byte("buffered-1")
			bufferedDoc := encodeTemplateDocForTest(t, &enc, []string{"service", "bucket", "latency_ms"}, []any{"mcp", "h1", int64(42)})
			if _, err := col.InsertBatch([][]byte{bufferedID}, [][]byte{bufferedDoc}); err != nil {
				t.Fatalf("insert buffered: %v", err)
			}
			if col.writeDomain.table == nil || col.writeDomain.table.Len() == 0 {
				t.Fatal("expected pending buffered primary writes")
			}
			if col.writeDomain.templateTable == nil || col.writeDomain.templateTable.Len() == 0 {
				t.Fatal("expected pending buffered template writes")
			}

			primaryRootName := collectionPrimaryRootName("trace_totals")
			templateRootName := collectionTemplateRootName("trace_totals")
			type cert struct {
				oldRoot uint64
				newRoot uint64
				baseSeq uint64
			}
			var certs []cert
			var hookFired atomic.Int32
			applyRewrite := func() {
				if tc.rewritePrimary {
					oldR, newR, baseSeq := rewriteRootCopyWithIdenticalData(t, d, "trace_totals", primaryRootName)
					certs = append(certs, cert{oldRoot: oldR, newRoot: newR, baseSeq: baseSeq})
				}
				if tc.rewriteTemplate {
					oldR, newR, baseSeq := rewriteRootCopyWithIdenticalData(t, d, "trace_totals", templateRootName)
					certs = append(certs, cert{oldRoot: oldR, newRoot: newR, baseSeq: baseSeq})
				}
			}

			setPhysicalRootRewriteTestHook(t, func(p *pager.Pager, oldRootID, baseCommitSeq, newRootID uint64) bool {
				for _, c := range certs {
					if p == d.Pager() && oldRootID == c.oldRoot && newRootID == c.newRoot && baseCommitSeq <= c.baseSeq {
						return true
					}
				}
				return false
			})

			if tc.midFlushRace {
				setFlushBufferedNoIndexBeforePublishTestHook(t, func() {
					if hookFired.CompareAndSwap(0, 1) {
						applyRewrite()
					}
				})
			} else {
				applyRewrite()
			}

			if tc.useFlushAll {
				err = mgr.FlushAll()
			} else {
				err = col.Flush()
			}
			if err != nil {
				t.Fatalf("flush after physical rewrite failed: %v", err)
			}
			if tc.midFlushRace && hookFired.Load() != 1 {
				t.Fatal("expected mid-flush hook to fire")
			}

			// Verify both previously persisted and newly buffered docs survived intact.
			assertTemplateDocStored(t, col, persistedID, "mcp")
			assertTemplateDocStored(t, col, bufferedID, "mcp", "h1")
		})
	}
}

func TestCollectionBufferedNoIndexRejectsLogicalAndOverlayChanges(t *testing.T) {
	t.Run("logical_primary_rejected_even_if_template_physically_rewritten", func(t *testing.T) {
		d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir(), Durability: backenddb.DurabilityWALOffRelaxed})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer func() { _ = d.Close() }()

		leftMgr := NewCollectionManager(d)
		if _, err := leftMgr.CreateCollection(&CollectionMeta{
			Name:    "trace_totals",
			Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		left, err := leftMgr.OpenCollection("trace_totals")
		if err != nil {
			t.Fatalf("open left: %v", err)
		}
		var leftEnc TemplateV1Encoder
		if _, err := left.InsertBatch([][]byte{[]byte("p1")}, [][]byte{encodeTemplateDocForTest(t, &leftEnc, []string{"service", "total"}, []any{"mcp", int64(1)})}); err != nil {
			t.Fatalf("insert p1: %v", err)
		}
		if err := left.Flush(); err != nil {
			t.Fatalf("flush p1: %v", err)
		}
		if _, err := left.InsertBatch([][]byte{[]byte("b1")}, [][]byte{encodeTemplateDocForTest(t, &leftEnc, []string{"service", "bucket", "total"}, []any{"mcp", "h1", int64(2)})}); err != nil {
			t.Fatalf("buffer b1: %v", err)
		}
		if left.writeDomain.table == nil || left.writeDomain.table.Len() == 0 || left.writeDomain.templateTable == nil || left.writeDomain.templateTable.Len() == 0 {
			t.Fatal("expected buffered primary and template writes")
		}

		// Real logical mutation on primary from a separate writer.
		rightMgr := NewCollectionManager(d)
		right, err := rightMgr.OpenCollection("trace_totals")
		if err != nil {
			t.Fatalf("open right: %v", err)
		}
		var rightEnc TemplateV1Encoder
		if _, err := right.InsertBatch([][]byte{[]byte("r1")}, [][]byte{encodeTemplateDocForTest(t, &rightEnc, []string{"service", "total"}, []any{"mcp", int64(3)})}); err != nil {
			t.Fatalf("right insert: %v", err)
		}
		if err := right.Flush(); err != nil {
			t.Fatalf("right flush: %v", err)
		}

		// Certify only template root, never primary.
		templateRootName := collectionTemplateRootName("trace_totals")
		oldT, newT, baseSeqT := rewriteRootCopyWithIdenticalData(t, d, "trace_totals", templateRootName)
		setPhysicalRootRewriteTestHook(t, func(p *pager.Pager, oldRootID, baseCommitSeq, newRootID uint64) bool {
			return p == d.Pager() && oldRootID == oldT && newRootID == newT && baseCommitSeq <= baseSeqT
		})

		err = left.Flush()
		if err == nil || !errors.Is(err, ErrConcurrentMutation) || !strings.Contains(err.Error(), "concurrent root modification") || !strings.Contains(err.Error(), `root="trace_totals/primary"`) {
			t.Fatalf("flush err=%v want concurrent root modification on trace_totals/primary", err)
		}
	})

	t.Run("logical_template_rejected_even_if_primary_physically_rewritten", func(t *testing.T) {
		d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir(), Durability: backenddb.DurabilityWALOffRelaxed})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer func() { _ = d.Close() }()

		leftMgr := NewCollectionManager(d)
		if _, err := leftMgr.CreateCollection(&CollectionMeta{
			Name:    "trace_totals",
			Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		left, err := leftMgr.OpenCollection("trace_totals")
		if err != nil {
			t.Fatalf("open left: %v", err)
		}
		var leftEnc TemplateV1Encoder
		if _, err := left.InsertBatch([][]byte{[]byte("p1")}, [][]byte{encodeTemplateDocForTest(t, &leftEnc, []string{"service", "total"}, []any{"mcp", int64(1)})}); err != nil {
			t.Fatalf("insert p1: %v", err)
		}
		if err := left.Flush(); err != nil {
			t.Fatalf("flush p1: %v", err)
		}
		if _, err := left.InsertBatch([][]byte{[]byte("b1")}, [][]byte{encodeTemplateDocForTest(t, &leftEnc, []string{"service", "bucket", "total"}, []any{"mcp", "h1", int64(2)})}); err != nil {
			t.Fatalf("buffer b1: %v", err)
		}
		if left.writeDomain.table == nil || left.writeDomain.table.Len() == 0 || left.writeDomain.templateTable == nil || left.writeDomain.templateTable.Len() == 0 {
			t.Fatal("expected buffered primary and template writes")
		}

		// Logical mutation on template root only (un-certified).
		primaryRootName := collectionPrimaryRootName("trace_totals")
		templateRootName := collectionTemplateRootName("trace_totals")
		_, _, _ = rewriteRootCopyWithIdenticalData(t, d, "trace_totals", templateRootName)

		// Certify only primary root.
		oldP, newP, baseSeqP := rewriteRootCopyWithIdenticalData(t, d, "trace_totals", primaryRootName)
		setPhysicalRootRewriteTestHook(t, func(p *pager.Pager, oldRootID, baseCommitSeq, newRootID uint64) bool {
			return p == d.Pager() && oldRootID == oldP && newRootID == newP && baseCommitSeq <= baseSeqP
		})

		err = left.Flush()
		if err == nil || !errors.Is(err, ErrConcurrentMutation) || !strings.Contains(err.Error(), "concurrent root modification") || !strings.Contains(err.Error(), `root="trace_totals/templates"`) {
			t.Fatalf("flush err=%v want concurrent root modification on trace_totals/templates", err)
		}
	})

	t.Run("overlay_change_rejected_even_if_primary_physically_rewritten", func(t *testing.T) {
		d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir(), Durability: backenddb.DurabilityWALOffRelaxed})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer func() { _ = d.Close() }()

		mgr := NewCollectionManager(d)
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    "trace_totals",
			Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("trace_totals")
		if err != nil {
			t.Fatalf("open col: %v", err)
		}
		var enc TemplateV1Encoder
		if _, err := col.InsertBatch([][]byte{[]byte("p1")}, [][]byte{encodeTemplateDocForTest(t, &enc, []string{"service", "total"}, []any{"mcp", int64(1)})}); err != nil {
			t.Fatalf("insert p1: %v", err)
		}
		if err := col.Flush(); err != nil {
			t.Fatalf("flush p1: %v", err)
		}
		if _, err := col.InsertBatch([][]byte{[]byte("b1")}, [][]byte{encodeTemplateDocForTest(t, &enc, []string{"service", "bucket", "total"}, []any{"mcp", "h1", int64(2)})}); err != nil {
			t.Fatalf("buffer b1: %v", err)
		}
		if col.writeDomain.table == nil || col.writeDomain.table.Len() == 0 || col.writeDomain.templateTable == nil || col.writeDomain.templateTable.Len() == 0 {
			t.Fatal("expected buffered primary and template writes")
		}

		primaryRootName := collectionPrimaryRootName("trace_totals")
		oldP, newP, baseSeqP := rewriteRootCopyWithIdenticalData(t, d, "trace_totals", primaryRootName)
		appendRootOverlayForTest(t, d, "trace_totals", primaryRootName, newP)

		setPhysicalRootRewriteTestHook(t, func(p *pager.Pager, oldRootID, baseCommitSeq, newRootID uint64) bool {
			return p == d.Pager() && oldRootID == oldP && newRootID == newP && baseCommitSeq <= baseSeqP
		})

		err = col.Flush()
		if err == nil || (!errors.Is(err, ErrConcurrentMutation) && !strings.Contains(err.Error(), "overlays require compaction before writes")) {
			t.Fatalf("flush err=%v want fail-closed rejection on overlay change", err)
		}
	})
}

func TestCollectionBufferedNoIndexRealLeafGenerationPackRewrite(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	if testing.Short() {
		t.Skip("loads enough documents to trigger real LeafGenerationPackFromPlan rewrite")
	}

	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, t.TempDir())
	opts.IndexOuterLeavesInValueLog = true
	opts.ValueLog.Generational.LeafSegmentTargetBytes = 16 << 10

	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	closeDB := collectionMaintenanceCloseOnce(cleanup)
	t.Cleanup(func() { _ = closeDB() })

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "trace_totals",
		Options: CollectionOptions{
			DocumentFormat:        DocumentFormatTemplateV1,
			DataRootStoragePolicy: RootStorageCompressed,
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("trace_totals")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	var encoder TemplateV1Encoder
	const (
		documents = 2_000
		batchSize = 250
	)
	for start := 0; start < documents; start += batchSize {
		ids, docs := collectionMaintenanceTemplateBatch(t, &encoder, start, batchSize)
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch(%d): %v", start, err)
		}
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush persisted docs: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	primaryRootName := collectionPrimaryRootName("trace_totals")
	snapBefore := d.AcquireSnapshot()
	if snapBefore == nil {
		t.Fatal("AcquireSnapshot before pack returned nil")
	}
	catBefore, err := loadCollectionCatalog(snapBefore, "trace_totals")
	_ = snapBefore.Close()
	if err != nil || catBefore == nil {
		t.Fatalf("loadCollectionCatalog before: cat=%v err=%v", catBefore, err)
	}
	primaryBefore := catBefore.rootID(primaryRootName)

	// Buffer a new TemplateV1 write with a fresh template shape so both primary
	// and template tables are buffered across the real physical rewrite.
	bufferedID := []byte("buffered-after-pack")
	bufferedDoc := encodeTemplateDocForTest(t, &encoder, []string{"service", "bucket", "new_field", "total"}, []any{"mcp", "live", "yes", int64(99)})
	if _, err := col.InsertBatch([][]byte{bufferedID}, [][]byte{bufferedDoc}); err != nil {
		t.Fatalf("InsertBatch buffered: %v", err)
	}
	if col.writeDomain.table == nil || col.writeDomain.table.Len() == 0 || col.writeDomain.templateTable == nil || col.writeDomain.templateTable.Len() == 0 {
		t.Fatal("expected buffered primary and template writes")
	}

	// Trigger a real LeafGenerationPackFromPlan rewrite INSIDE the pre-publish
	// hook (the exact pin -> preflight race window) with zero fake hooks for
	// IsPhysicalRootRewrite!
	var hookFired atomic.Int32
	var primaryAfter atomic.Uint64
	setFlushBufferedNoIndexBeforePublishTestHook(t, func() {
		if !hookFired.CompareAndSwap(0, 1) {
			return
		}
		packCtx, packCancel := collectionMaintenanceTestContext(t)
		packStats, packErr := d.LeafGenerationPackFromPlan(packCtx, backenddb.LeafGenerationPackFromPlanOptions{
			Force:          true,
			MaxGenerations: 1,
			Sync:           true,
		})
		packCancel()
		if packErr != nil {
			t.Errorf("LeafGenerationPackFromPlan: %v", packErr)
			return
		}
		t.Logf("LeafGenerationPackFromPlan copied=%d source_bytes=%d", packStats.LeafPagesCopied, packStats.SourceBytesLive)
		snapAfter := d.AcquireSnapshot()
		if snapAfter != nil {
			if catAfter, err := loadCollectionCatalog(snapAfter, "trace_totals"); err == nil && catAfter != nil {
				primaryAfter.Store(catAfter.rootID(primaryRootName))
			}
			_ = snapAfter.Close()
		}
	})

	if err := col.Flush(); err != nil {
		t.Fatalf("Flush across real LeafGenerationPackFromPlan failed: %v", err)
	}
	if hookFired.Load() != 1 {
		t.Fatal("expected pre-publish hook to fire")
	}
	if got := primaryAfter.Load(); got == 0 || got == primaryBefore {
		t.Fatalf("expected LeafGenerationPackFromPlan to rewrite primary root: before=%d after=%d", primaryBefore, got)
	}
	t.Logf("primary root before=%d after_pack=%d", primaryBefore, primaryAfter.Load())

	assertTemplateDocStored(t, col, bufferedID, "mcp", "live", "yes")
	assertTemplateDocStored(t, col, collectionMaintenanceTemplateID(42), "user-000000042")
}

func TestCollectionBufferedNoIndexRetryKeepsRootPagesPinned(t *testing.T) {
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
	baseSeq, _ := dbCommitSeqAndSystemRoot(d)

	bufferedID := []byte("b1")
	if _, err := col.InsertBatch([][]byte{bufferedID}, [][]byte{encodeTemplateDocForTest(t, &enc, []string{"service", "bucket", "total"}, []any{"mcp", "h1", int64(2)})}); err != nil {
		t.Fatalf("insert b1: %v", err)
	}

	primaryRootName := collectionPrimaryRootName("trace_totals")
	var oldPrimary, newPrimary, rewriteSeq uint64
	var beforePublishCalls atomic.Int32
	var attempt0ActivePins, attempt1ActivePins uint64
	var attempt0MinSeq, attempt1MinSeq uint64

	setFlushBufferedNoIndexBeforePublishTestHook(t, func() {
		call := beforePublishCalls.Add(1)
		floor := d.PinAndFreelistFloorSnapshot()
		if call == 1 {
			attempt0ActivePins = floor.ActivePins
			attempt0MinSeq = floor.MinPinnedSeq
			oldPrimary, newPrimary, _ = rewriteRootCopyWithIdenticalData(t, d, "trace_totals", primaryRootName)
			rewriteSeq, _ = dbCommitSeqAndSystemRoot(d)
			return
		}
		if call == 2 {
			attempt1ActivePins = floor.ActivePins
			attempt1MinSeq = floor.MinPinnedSeq
		}
	})

	var revalCalls atomic.Int32
	var revalActivePins uint64
	var revalMinSeq uint64
	setPhysicalRootRewriteTestHook(t, func(p *pager.Pager, oldRootID, baseCommitSeq, newRootID uint64) bool {
		if p == d.Pager() && oldRootID == oldPrimary && newRootID == newPrimary && baseCommitSeq == baseSeq {
			revalCalls.Add(1)
			floor := d.PinAndFreelistFloorSnapshot()
			revalActivePins = floor.ActivePins
			revalMinSeq = floor.MinPinnedSeq
			return true
		}
		return false
	})

	if err := col.Flush(); err != nil {
		t.Fatalf("Flush across retry physical rewrite failed: %v", err)
	}
	if got := beforePublishCalls.Load(); got != 2 {
		t.Fatalf("beforePublishCalls=%d, want 2", got)
	}
	if attempt0ActivePins < 1 || attempt0MinSeq != baseSeq {
		t.Fatalf("attempt 0 pin floor=(active=%d minSeq=%d), want active>=1 minSeq=%d", attempt0ActivePins, attempt0MinSeq, baseSeq)
	}
	if revalCalls.Load() != 1 {
		t.Fatalf("revalCalls=%d, want 1", revalCalls.Load())
	}
	// Both the failed attempt's snapshot pin (baseSeq) and the replacement
	// snapshot pin (rewriteSeq) must be live during retry revalidation.
	if revalActivePins < 2 || revalMinSeq != baseSeq {
		t.Fatalf("retry revalidation pin floor=(active=%d minSeq=%d), want active>=2 minSeq=%d (old pin must stay live until replacement validated)", revalActivePins, revalMinSeq, baseSeq)
	}
	// The retry publish must reuse the exact replacement snapshot without
	// leaving the old pin held or re-acquiring a newer unvalidated snapshot.
	if attempt1ActivePins != 1 || attempt1MinSeq != rewriteSeq {
		t.Fatalf("attempt 1 pin floor=(active=%d minSeq=%d), want active=1 minSeq=%d", attempt1ActivePins, attempt1MinSeq, rewriteSeq)
	}
	assertTemplateDocStored(t, col, bufferedID, "mcp", "h1")
}

func TestCollectionBufferedIndexedFlushPinsBeforeRevalidation(t *testing.T) {
	t.Run("direct_physical_rewrite_is_pinned_during_revalidation", func(t *testing.T) {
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

		primaryRootName := collectionPrimaryRootName("items")
		oldPrimary, newPrimary, baseSeq := rewriteRootCopyWithIdenticalData(t, d, "items", primaryRootName)
		rewriteSeq, _ := dbCommitSeqAndSystemRoot(d)

		var revalCalls atomic.Int32
		var revalActivePins uint64
		var revalMinSeq uint64
		setPhysicalRootRewriteTestHook(t, func(p *pager.Pager, oldRootID, baseCommitSeq, newRootID uint64) bool {
			if p == d.Pager() && oldRootID == oldPrimary && newRootID == newPrimary && baseCommitSeq == baseSeq {
				revalCalls.Add(1)
				floor := d.PinAndFreelistFloorSnapshot()
				revalActivePins = floor.ActivePins
				revalMinSeq = floor.MinPinnedSeq
				return true
			}
			return false
		})

		if err := col.Flush(); err != nil {
			t.Fatalf("Flush after physical rewrite failed: %v", err)
		}
		if revalCalls.Load() != 1 {
			t.Fatalf("revalCalls=%d, want 1", revalCalls.Load())
		}
		if revalActivePins < 1 || revalMinSeq != rewriteSeq {
			t.Fatalf("revalidation pin floor=(active=%d minSeq=%d), want active>=1 minSeq=%d", revalActivePins, revalMinSeq, rewriteSeq)
		}
		got, err := col.Get([]byte("k2"))
		if err != nil || !strings.Contains(string(got), `"kind":"b"`) {
			t.Fatalf("Get(k2)=(%q, %v), want kind=b", got, err)
		}
	})

	t.Run("retry_physical_rewrite_keeps_old_pin_live_and_reuses_replacement_pin", func(t *testing.T) {
		d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir(), Durability: backenddb.DurabilityWALOffRelaxed})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer func() { _ = d.Close() }()

		mgr := NewCollectionManager(d)
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name: "items_retry",
			Options: CollectionOptions{
				BufferedIndexedWrites: true,
			},
			Indexes: []IndexDefinition{
				{Name: "by_kind", Field: "kind", ValueType: IndexValueString},
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("items_retry")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}

		if _, err := col.Insert([]byte("k1"), []byte(`{"kind":"a"}`)); err != nil {
			t.Fatalf("insert k1: %v", err)
		}
		if err := col.Flush(); err != nil {
			t.Fatalf("flush k1: %v", err)
		}
		baseSeq, _ := dbCommitSeqAndSystemRoot(d)
		if _, err := col.Insert([]byte("k2"), []byte(`{"kind":"b"}`)); err != nil {
			t.Fatalf("insert k2: %v", err)
		}

		primaryRootName := collectionPrimaryRootName("items_retry")
		var oldPrimary, newPrimary, rewriteSeq uint64
		var beforePublishCalls atomic.Int32
		var attempt0ActivePins, attempt1ActivePins uint64
		var attempt0MinSeq, attempt1MinSeq uint64
		setFlushBufferedIndexedBeforePublishTestHook(t, func() {
			call := beforePublishCalls.Add(1)
			floor := d.PinAndFreelistFloorSnapshot()
			if call == 1 {
				attempt0ActivePins = floor.ActivePins
				attempt0MinSeq = floor.MinPinnedSeq
				oldPrimary, newPrimary, _ = rewriteRootCopyWithIdenticalData(t, d, "items_retry", primaryRootName)
				rewriteSeq, _ = dbCommitSeqAndSystemRoot(d)
				return
			}
			if call == 2 {
				attempt1ActivePins = floor.ActivePins
				attempt1MinSeq = floor.MinPinnedSeq
			}
		})

		var revalCalls atomic.Int32
		var revalActivePins uint64
		var revalMinSeq uint64
		setPhysicalRootRewriteTestHook(t, func(p *pager.Pager, oldRootID, baseCommitSeq, newRootID uint64) bool {
			if p == d.Pager() && oldRootID == oldPrimary && newRootID == newPrimary && baseCommitSeq == baseSeq {
				revalCalls.Add(1)
				floor := d.PinAndFreelistFloorSnapshot()
				revalActivePins = floor.ActivePins
				revalMinSeq = floor.MinPinnedSeq
				return true
			}
			return false
		})

		if err := col.Flush(); err != nil {
			t.Fatalf("Flush across indexed retry physical rewrite failed: %v", err)
		}
		if got := beforePublishCalls.Load(); got != 2 {
			t.Fatalf("beforePublishCalls=%d, want 2", got)
		}
		if attempt0ActivePins < 1 || attempt0MinSeq != baseSeq {
			t.Fatalf("attempt 0 pin floor=(active=%d minSeq=%d), want active>=1 minSeq=%d", attempt0ActivePins, attempt0MinSeq, baseSeq)
		}
		if revalCalls.Load() != 1 {
			t.Fatalf("revalCalls=%d, want 1", revalCalls.Load())
		}
		if revalActivePins < 2 || revalMinSeq != baseSeq {
			t.Fatalf("indexed retry revalidation pin floor=(active=%d minSeq=%d), want active>=2 minSeq=%d", revalActivePins, revalMinSeq, baseSeq)
		}
		if attempt1ActivePins != 1 || attempt1MinSeq != rewriteSeq {
			t.Fatalf("attempt 1 pin floor=(active=%d minSeq=%d), want active=1 minSeq=%d", attempt1ActivePins, attempt1MinSeq, rewriteSeq)
		}
		got, err := col.Get([]byte("k2"))
		if err != nil || !strings.Contains(string(got), `"kind":"b"`) {
			t.Fatalf("Get(k2)=(%q, %v), want kind=b", got, err)
		}
	})

	t.Run("uncertified_update_flush_fails_closed", func(t *testing.T) {
		d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir(), Durability: backenddb.DurabilityWALOffRelaxed})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer func() { _ = d.Close() }()

		mgr := NewCollectionManager(d)
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name: "items_reject",
			Options: CollectionOptions{
				BufferedIndexedWrites: true,
			},
			Indexes: []IndexDefinition{
				{Name: "by_kind", Field: "kind", ValueType: IndexValueString},
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("items_reject")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}

		if _, err := col.Insert([]byte("k1"), []byte(`{"kind":"a"}`)); err != nil {
			t.Fatalf("insert k1: %v", err)
		}
		if err := col.Flush(); err != nil {
			t.Fatalf("flush k1: %v", err)
		}
		if _, _, err := col.Update([]byte("k1"), func([]byte) ([]byte, bool, error) {
			return []byte(`{"kind":"b"}`), true, nil
		}); err != nil {
			t.Fatalf("update k1: %v", err)
		}

		primaryRootName := collectionPrimaryRootName("items_reject")
		rewriteRootCopyWithIdenticalData(t, d, "items_reject", primaryRootName)
		setPhysicalRootRewriteTestHook(t, func(*pager.Pager, uint64, uint64, uint64) bool { return false })

		if err := col.Flush(); !errors.Is(err, ErrConcurrentMutation) {
			t.Fatalf("Flush err=%v, want ErrConcurrentMutation", err)
		}
	})
}
