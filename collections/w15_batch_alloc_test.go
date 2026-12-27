package collections

import (
	"bytes"
	"errors"
	"fmt"
	"runtime"
	"runtime/debug"
	"sync"
	"testing"
	"unsafe"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
)

func TestW15_Batch_MaterializerPublicCloseDoubleCloseSafety(t *testing.T) {
	_, mgr, closeAll := w14OpenIndexedManager(t, treedb.ProfileCommandWALRelaxed, "w15_mat")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()
	col, err := mgr.OpenCollection("w15_mat")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	m1, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer #1: %v", err)
	}
	if err := m1.Close(); err != nil {
		t.Fatalf("m1.Close #1: %v", err)
	}
	m2, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer #2: %v", err)
	}
	defer func() { _ = m2.Close() }()
	if m1 == m2 {
		t.Fatalf("public Close() must not pool *StoredDocumentJSONMaterializer across re-acquire")
	}
	if !m1.IsClosed() || m2.IsClosed() {
		t.Fatalf("unexpected closed states: m1=%v m2=%v", m1.IsClosed(), m2.IsClosed())
	}
	if err := m1.Close(); err != nil {
		t.Fatalf("m1.Close #2: %v", err)
	}
	if m2.IsClosed() {
		t.Fatalf("m1 double-Close affected live m2")
	}
}

func TestW15_Batch_DualAndMultiBatchLeasePoolSafety(t *testing.T) {
	for _, count := range []int{2, 3} {
		t.Run(fmt.Sprintf("Count_%d", count), func(t *testing.T) {
			metas := make([]CollectionMeta, count)
			for i := 0; i < count; i++ {
				metas[i] = CollectionMeta{
					Name:    fmt.Sprintf("w15_mp_%d", i),
					Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
				}
			}
			owner, _, cols, _ := w7_1381_openFixture(t, metas)
			initDoc := w7_1381_marshalDoc(t, "bal", 10)
			for i := 0; i < count; i++ {
				if _, err := cols[i].Insert([]byte("k0"), initDoc); err != nil {
					t.Fatal(err)
				}
			}
			if err := owner.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			probe, err := cols[0].nativeJSON.Capture(metas[0].Name)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = probe.Close() }()
			coldBase := probe.capture.State().(*nativeEngineVersion)

			isoBudget, err := memtable.NewCOWBudget(memtable.DefaultCOWLimits())
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				isoBudget.Close()
				w7_1381_assertIsolatedBudgetZero(t, fmt.Sprintf("w15 count=%d close", count), isoBudget, true)
			}()

			seedDoc := w7_1381_marshalDoc(t, "bal", 11)
			seedChanges := make([]nativeJSONPrimaryChange, count)
			for i := 0; i < count; i++ {
				c, _ := coldBase.names.Get(metas[i].Name)
				seedChanges[i] = nativeJSONPrimaryChange{
					collection: c,
					entries:    []memtable.COWMutation{{Key: []byte("k0"), Value: seedDoc, Flags: node.FlagInline}},
				}
			}
			warmBase, err := prepareNativeMultiPrimaryUpdates(w7_1381_shallowEngine(coldBase, isoBudget), seedChanges, false)
			if err != nil {
				t.Fatalf("seed prepareNativeMultiPrimaryUpdates: %v", err)
			}
			defer func() { _ = finishPrivateNative(warmBase.Release()) }()

			updDoc := w7_1381_marshalDoc(t, "bal", 12)
			changes := make([]nativeJSONPrimaryChange, count)
			for i := 0; i < count; i++ {
				c, _ := warmBase.names.Get(metas[i].Name)
				changes[i] = nativeJSONPrimaryChange{
					collection: c,
					entries:    []memtable.COWMutation{{Key: []byte("k0"), Value: updDoc, Flags: node.FlagInline}},
				}
			}

			// Verify pool reuse and zero-aliasing across repeated prepare/release cycles.
			baseline := isoBudget.Stats()
			var seenPtrs map[uintptr]bool
			seenPtrs = make(map[uintptr]bool)
			reused := false
			for i := 0; i < 64; i++ {
				next, err := prepareNativeMultiPrimaryUpdates(w7_1381_shallowEngine(warmBase, isoBudget), changes, false)
				if err != nil {
					t.Fatalf("iter %d prepareNativeMultiPrimaryUpdates: %v", i, err)
				}
				addr := uintptr(unsafe.Pointer(next))
				if seenPtrs[addr] {
					reused = true
				}
				seenPtrs[addr] = true
				if err := finishPrivateNative(next.Release()); err != nil {
					t.Fatalf("iter %d finishPrivateNative: %v", i, err)
				}
			}
			if !reused && runtime.GOMAXPROCS(0) == 1 {
				t.Fatalf("expected pooled batch lease reuse across 64 iterations for count=%d", count)
			}
			if got := isoBudget.Stats(); got.ExternalBytes != baseline.ExternalBytes || got.ExternalLeases != baseline.ExternalLeases {
				t.Fatalf("budget leaked after pooled reuse: before=%+v after=%+v", baseline, got)
			}

			// Concurrent prepare + partial retirement race check.
			updDoc2 := w7_1381_marshalDoc(t, "bal", 13)
			var wg sync.WaitGroup
			errCh := make(chan error, 8)
			for g := 0; g < 4; g++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := 0; i < 24; i++ {
						n1, err := prepareNativeMultiPrimaryUpdates(w7_1381_shallowEngine(warmBase, isoBudget), changes, false)
						if err != nil {
							errCh <- err
							return
						}
						c0, _ := n1.names.Get(metas[0].Name)
						n2, err := prepareNativeCollectionChanges(n1, []nativeJSONPrimaryChange{
							{collection: c0, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: updDoc2, Flags: node.FlagInline}}},
						}, nil, false)
						if err != nil {
							_ = finishPrivateNative(n1.Release())
							errCh <- err
							return
						}
						var rwg sync.WaitGroup
						rwg.Add(2)
						go func() {
							defer rwg.Done()
							if e := finishPrivateNative(n1.Release()); e != nil {
								errCh <- e
							}
						}()
						go func() {
							defer rwg.Done()
							if e := finishPrivateNative(n2.Release()); e != nil {
								errCh <- e
							}
						}()
						rwg.Wait()
					}
				}()
			}
			wg.Wait()
			close(errCh)
			for e := range errCh {
				if e != nil {
					t.Fatalf("concurrent prepare/retire error: %v", e)
				}
			}
			if got := isoBudget.Stats(); got.ExternalBytes != baseline.ExternalBytes || got.ExternalLeases != baseline.ExternalLeases {
				t.Fatalf("budget leaked after concurrent reuse: before=%+v after=%+v", baseline, got)
			}
		})
	}
}

func TestW15_Batch_PrefetchSmallDocChunksReuseAndCOWParity(t *testing.T) {
	_, mgr, closeAll := w14OpenIndexedManager(t, treedb.ProfileCommandWALRelaxed, "w15_prefetch")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()
	col, err := mgr.OpenCollection("w15_prefetch")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const batchN = 64
	const docLen = 256
	ids := make([][]byte, batchN)
	docs := make([][]byte, batchN)
	for i := 0; i < batchN; i++ {
		ids[i] = []byte(fmt.Sprintf("pf-%04d", i))
		prefix := fmt.Sprintf(`{"id":%d,"cat":"c%02d","p":"`, i, i%8)
		suffix := `"}`
		doc := make([]byte, docLen)
		n := copy(doc, prefix)
		for j := n; j < docLen-len(suffix); j++ {
			doc[j] = byte('a' + (i+j)%26)
		}
		copy(doc[docLen-len(suffix):], suffix)
		docs[i] = doc
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	// Warm run populates smallDocChunks with exact inline slab bytes.
	// Pin GC and OS thread and drain global nativeByteChunkStrongPool so
	// sync.Pool handoff + strong-pool pop are deterministic across package runs.
	prevGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(prevGC)
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	nativeByteChunkStrongPool.drain()
	defer nativeByteChunkStrongPool.drain()

	var (
		warmPtr        uintptr
		warmCount      int
		warmStageDelta uint64
	)
	tx2 := w14AcquireSamePooledTxn(t, mgr, func() *NativeJSONTxn {
		nativeByteChunkStrongPool.drain()
		tx, err := mgr.nativeJSON.beginPooled("w15_prefetch")
		if err != nil {
			t.Fatalf("beginPooled #1: %v", err)
		}
		tx.smallDocChunks = nativePooledByteChunks{}
		g := &tx.bindings[0]
		beforeCharge := g.stageCharge
		prefetched, _, _, err := tx.prefetchNativeBatchRowsWithOwnedIDs(g, batchN, func(i int) []byte { return ids[i] }, false)
		if err != nil || !prefetched {
			_ = tx.releasePooled()
			t.Fatalf("prefetch #1: prefetched=%v err=%v", prefetched, err)
		}
		// Verify every prefetched row matches original doc and does not alias siblings.
		for i := 0; i < batchN; i++ {
			if !bytes.Equal(g.rows.rows[i].opening, docs[i]) || !bytes.Equal(g.rows.rows[i].current, docs[i]) {
				_ = tx.releasePooled()
				t.Fatalf("row[%d] mismatch after prefetch #1", i)
			}
			if i > 0 && uintptr(unsafe.Pointer(&g.rows.rows[i-1].opening[0]))+uintptr(len(g.rows.rows[i-1].opening)) > uintptr(unsafe.Pointer(&g.rows.rows[i].opening[0])) &&
				uintptr(unsafe.Pointer(&g.rows.rows[i].opening[0])) >= uintptr(unsafe.Pointer(&g.rows.rows[i-1].opening[0])) {
				_ = tx.releasePooled()
				t.Fatalf("row[%d] aliases row[%d]", i, i-1)
			}
		}
		if tx.smallDocChunks.totalBytes != batchN*docLen || len(tx.smallDocChunks.chunks) == 0 {
			gotBytes, gotChunks := tx.smallDocChunks.totalBytes, len(tx.smallDocChunks.chunks)
			_ = tx.releasePooled()
			t.Fatalf("warm smallDocChunks totalBytes=%d chunks=%d, want %d (>0 chunks)", gotBytes, gotChunks, batchN*docLen)
		}
		if g.stageCharge <= beforeCharge {
			_ = tx.releasePooled()
			t.Fatalf("expected positive COW stageCharge delta: before=%d after=%d", beforeCharge, g.stageCharge)
		}
		warmPtr = uintptr(unsafe.Pointer(&tx.smallDocChunks.chunks[0][:1][0]))
		warmCount = len(tx.smallDocChunks.chunks)
		warmStageDelta = g.stageCharge - beforeCharge
		return tx
	}, "w15_prefetch")

	// Steady-state run reuses the pooled slab pointer with identical COW charge delta.
	g2 := &tx2.bindings[0]
	beforeCharge2 := g2.stageCharge
	prefetched2, _, _, err := tx2.prefetchNativeBatchRowsWithOwnedIDs(g2, batchN, func(i int) []byte { return ids[i] }, false)
	if err != nil || !prefetched2 {
		_ = tx2.releasePooled()
		t.Fatalf("prefetch #2: prefetched=%v err=%v", prefetched2, err)
	}
	if len(tx2.smallDocChunks.chunks) != warmCount || uintptr(unsafe.Pointer(&tx2.smallDocChunks.chunks[0][:1][0])) != warmPtr {
		_ = tx2.releasePooled()
		t.Fatalf("steady prefetch did not reuse warm smallDocChunks slab")
	}
	if g2.stageCharge-beforeCharge2 != warmStageDelta {
		_ = tx2.releasePooled()
		t.Fatalf("COW stageCharge parity mismatch: got=%d want=%d", g2.stageCharge-beforeCharge2, warmStageDelta)
	}
	if err := tx2.releasePooled(); err != nil {
		t.Fatalf("releasePooled #2: %v", err)
	}

	// Overflow > 512 KiB must not be retained in smallDocChunks.
	colBig, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "w15_prefetch_big",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	})
	if err != nil {
		t.Fatalf("CreateCollection(big): %v", err)
	}
	_ = colBig
	bigCol, err := mgr.OpenCollection("w15_prefetch_big")
	if err != nil {
		t.Fatalf("OpenCollection(big): %v", err)
	}
	const bigN = 4
	const bigDocLen = 140 << 10 // 4 * 140 KiB = 560 KiB > 512 KiB
	bigIDs := make([][]byte, bigN)
	bigDocs := make([][]byte, bigN)
	for i := 0; i < bigN; i++ {
		bigIDs[i] = []byte(fmt.Sprintf("big-%02d", i))
		doc := make([]byte, bigDocLen)
		n := copy(doc, `{"p":"`)
		for j := n; j < bigDocLen-2; j++ {
			doc[j] = 'z'
		}
		copy(doc[bigDocLen-2:], `"}`)
		bigDocs[i] = doc
	}
	if _, err := bigCol.InsertBatch(bigIDs, bigDocs); err != nil {
		t.Fatalf("big InsertBatch: %v", err)
	}
	txBig, err := mgr.nativeJSON.beginPooled("w15_prefetch_big")
	if err != nil {
		t.Fatalf("big beginPooled: %v", err)
	}
	txBig.smallDocChunks = nativePooledByteChunks{}
	gb := &txBig.bindings[0]
	prefetchedBig, _, _, err := txBig.prefetchNativeBatchRowsWithOwnedIDs(gb, bigN, func(i int) []byte { return bigIDs[i] }, false)
	if err != nil || !prefetchedBig {
		_ = txBig.releasePooled()
		t.Fatalf("big prefetch: prefetched=%v err=%v", prefetchedBig, err)
	}
	if txBig.smallDocChunks.totalBytes != 0 || len(txBig.smallDocChunks.chunks) != 0 {
		_ = txBig.releasePooled()
		t.Fatalf("oversized >512KiB prefetch slab retained: totalBytes=%d chunks=%d",
			txBig.smallDocChunks.totalBytes, len(txBig.smallDocChunks.chunks))
	}
	if err := txBig.releasePooled(); err != nil {
		t.Fatalf("big releasePooled: %v", err)
	}
}

func TestW15_Batch_BuildDirectBufferedPrimaryRootEntriesReuseAndOverlayParity(t *testing.T) {
	// 1. Verify updateBatchPlanScratch.primaryEntries reuse, clear-before-Put, and cap drop.
	sc := getUpdateBatchPlanScratch(4, 1)
	changed := []preparedBatchUpdate{
		{itemIndex: 0, documentID: []byte("id0"), document: []byte(`{"v":1}`)},
		{itemIndex: 1, documentID: []byte("id1"), document: []byte(`{"v":2}`)},
	}
	entries1 := buildDirectBufferedPrimaryRootEntriesInto(sc.primaryEntries[:0], nil, changed, sc)
	if len(entries1) != 2 || !bytes.Equal(entries1[0].key, []byte("id0")) || !bytes.Equal(entries1[1].value, []byte(`{"v":2}`)) {
		putUpdateBatchPlanScratch(sc)
		t.Fatalf("unexpected entries1: %+v", entries1)
	}
	sc.primaryEntries = entries1
	backingPtr := uintptr(unsafe.Pointer(&entries1[0]))
	putUpdateBatchPlanScratch(sc)
	// Confirm cleared before pool return.
	raw := entries1[:cap(entries1)]
	for i := range raw {
		if raw[i].key != nil || raw[i].value != nil {
			t.Fatalf("primaryEntries[%d] not cleared before Put: %+v", i, raw[i])
		}
	}

	sc2 := getUpdateBatchPlanScratch(2, 1)
	if sc2 == sc && cap(sc2.primaryEntries) >= 2 {
		entries2 := buildDirectBufferedPrimaryRootEntriesInto(sc2.primaryEntries[:0], nil, changed, sc2)
		if uintptr(unsafe.Pointer(&entries2[0])) != backingPtr {
			putUpdateBatchPlanScratch(sc2)
			t.Fatalf("expected reused primaryEntries backing slice")
		}
		sc2.primaryEntries = entries2
	}
	// Exceed max cap -> must drop on Put.
	sc2.primaryEntries = make([]directBufferedRootEntry, updateBatchPlanScratchMaxPrimaryEntriesCap+1)
	sc2.primaryEntries[0].key = []byte("dropme")
	putUpdateBatchPlanScratch(sc2)
	if sc2.primaryEntries != nil {
		t.Fatalf("oversized primaryEntries not dropped on Put: cap=%d", cap(sc2.primaryEntries))
	}

	// 2. Verify #1551 overlay validation parity on direct buffered overlay roots.
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()
	mgr := NewCollectionManager(db)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "w15_overlay",
		Options: CollectionOptions{
			BufferedIndexedOverlayRoots:      true,
			DisableBufferedIndexedAsyncFlush: true,
			BufferedIndexedWriteMaxDocuments: 1,
			BufferedIndexedWriteMaxRootRuns:  1,
		},
		Indexes: []IndexDefinition{
			{Name: "city", Field: "city", ValueType: IndexValueString},
		},
	}); err != nil {
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("w15_overlay")
	if err != nil {
		t.Fatalf("open collection: %v", err)
	}
	if _, err := col.Insert([]byte("u1"), []byte(`{"city":"hnl"}`)); err != nil {
		t.Fatalf("insert u1: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("flush u1: %v", err)
	}
	snap := db.AcquireSnapshot()
	if snap == nil {
		t.Fatal("acquire snapshot")
	}
	catalog, err := loadCollectionCatalog(snap, "w15_overlay")
	if err != nil {
		_ = snap.Close()
		t.Fatalf("load catalog: %v", err)
	}
	primaryRootName := collectionPrimaryRootName("w15_overlay")
	stalePlan := &updateBatchPlan{
		meta:           catalog.meta,
		catalog:        catalog,
		baseCommitSeq:  snapshotCommitSeq(snap),
		baseSystemRoot: snapshotSystemRoot(snap),
		rootNames:      []string{primaryRootName},
		baseRootIDs:    map[string]uint64{primaryRootName: catalog.rootID(primaryRootName)},
	}
	_ = snap.Close()
	if _, err := col.Insert([]byte("u2"), []byte(`{"city":"sea"}`)); err != nil {
		t.Fatalf("insert u2: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("flush u2: %v", err)
	}
	if err := col.validateUpdateBatchPlanRootDescriptors(stalePlan); !errors.Is(err, ErrConcurrentMutation) {
		t.Fatalf("stale overlay validation err=%v want %v", err, ErrConcurrentMutation)
	}
}

func TestW15_Batch_PooledByteChunksCompactionSplitAndCap(t *testing.T) {
	if nativeJSONTxnSmallDocSlabMaxCap != 512<<10 {
		t.Fatalf("nativeJSONTxnSmallDocSlabMaxCap=%d, want %d", nativeJSONTxnSmallDocSlabMaxCap, 512<<10)
	}

	const maxBytes = 128 << 10
	var pool nativePooledByteChunks

	// 1. Headroom preservation: allocating a larger chunk must not destroy an existing smaller free chunk.
	a := pool.alloc(true, 256, maxBytes)
	b := pool.alloc(true, 512, maxBytes)
	if len(a) != 256 || cap(a) != 256 || len(b) != 512 || cap(b) != 512 {
		t.Fatalf("unexpected sizing: a=%d/%d b=%d/%d", len(a), cap(a), len(b), cap(b))
	}
	aPtr := uintptr(unsafe.Pointer(&a[0]))
	bPtr := uintptr(unsafe.Pointer(&b[0]))
	pool.reset(true)

	c := pool.alloc(true, 1024, maxBytes)
	if len(c) != 1024 || cap(c) != 1024 {
		t.Fatalf("unexpected c sizing: %d/%d", len(c), cap(c))
	}
	a2 := pool.alloc(true, 256, maxBytes)
	b2 := pool.alloc(true, 512, maxBytes)
	if uintptr(unsafe.Pointer(&a2[0])) != aPtr || uintptr(unsafe.Pointer(&b2[0])) != bPtr {
		t.Fatalf("free chunks were clobbered despite pool headroom")
	}

	// 2. Fragmentation compaction: fill 128 KiB with 128 x 1 KiB chunks, then request 32 KiB.
	var frag nativePooledByteChunks
	for i := 0; i < 128; i++ {
		s := frag.alloc(true, 1024, maxBytes)
		if len(s) != 1024 || cap(s) != 1024 {
			t.Fatalf("frag[%d] sizing=%d/%d", i, len(s), cap(s))
		}
	}
	if frag.totalBytes != maxBytes {
		t.Fatalf("frag.totalBytes=%d want %d", frag.totalBytes, maxBytes)
	}
	frag.reset(true)
	big := frag.alloc(true, 32<<10, maxBytes)
	bigPtr := uintptr(unsafe.Pointer(&big[0]))
	if frag.totalBytes > maxBytes {
		t.Fatalf("frag.totalBytes exceeded cap: %d > %d", frag.totalBytes, maxBytes)
	}
	frag.reset(true)
	big2 := frag.alloc(true, 32<<10, maxBytes)
	if uintptr(unsafe.Pointer(&big2[0])) != bigPtr {
		t.Fatalf("32 KiB chunk was not retained after compacting 1 KiB free chunks")
	}

	// 3. Oversized slab splitting: one 64 KiB chunk serves 64 x 1 KiB with zero new allocations and zero aliasing.
	var split nativePooledByteChunks
	seed := split.alloc(true, 64<<10, maxBytes)
	seedPtr := uintptr(unsafe.Pointer(&seed[0]))
	split.reset(true)
	for i := 0; i < 64; i++ {
		s := split.alloc(true, 1024, maxBytes)
		if len(s) != 1024 || cap(s) != 1024 {
			t.Fatalf("split[%d] sizing=%d/%d", i, len(s), cap(s))
		}
		gotPtr := uintptr(unsafe.Pointer(&s[0]))
		wantPtr := seedPtr + uintptr(i*1024)
		if gotPtr != wantPtr {
			t.Fatalf("split[%d] ptr=%#x want %#x", i, gotPtr, wantPtr)
		}
		s[0] = byte(i)
		s[1023] = byte(255 - i)
	}
	if len(split.chunks) != 1 || split.totalBytes != 64<<10 {
		t.Fatalf("unexpected split pool state: len=%d totalBytes=%d", len(split.chunks), split.totalBytes)
	}

	// 4. Non-pooled and oversized fallback never retain.
	var np nativePooledByteChunks
	_ = np.alloc(false, 1024, maxBytes)
	_ = np.alloc(true, maxBytes+1, maxBytes)
	if np.totalBytes != 0 || len(np.chunks) != 0 {
		t.Fatalf("non-pooled/oversized alloc retained bytes: totalBytes=%d chunks=%d", np.totalBytes, len(np.chunks))
	}
}

func BenchmarkW15_Batch_DualPrimaryBatch(b *testing.B) {
	metas := []CollectionMeta{
		{Name: "w15_b_a", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
		{Name: "w15_b_b", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
	}
	owner, _, cols, _ := w7_1381_openFixture(b, metas)
	initDoc, err := bson.Marshal(bson.D{{Key: "bal", Value: int32(10)}})
	if err != nil {
		b.Fatal(err)
	}
	for i := range cols {
		if _, err := cols[i].Insert([]byte("k0"), initDoc); err != nil {
			b.Fatal(err)
		}
	}
	if err := owner.Checkpoint(); err != nil {
		b.Fatal(err)
	}
	probe, err := cols[0].nativeJSON.Capture(metas[0].Name)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = probe.Close() }()
	coldBase := probe.capture.State().(*nativeEngineVersion)
	isoBudget, err := memtable.NewCOWBudget(memtable.DefaultCOWLimits())
	if err != nil {
		b.Fatal(err)
	}
	defer isoBudget.Close()

	seedDoc, _ := bson.Marshal(bson.D{{Key: "bal", Value: int32(11)}})
	updDoc, _ := bson.Marshal(bson.D{{Key: "bal", Value: int32(12)}})
	makeWarm := func() (*nativeEngineVersion, []nativeJSONPrimaryChange, *nativeEngineVersion) {
		seedChanges := make([]nativeJSONPrimaryChange, 2)
		for i := 0; i < 2; i++ {
			c, _ := coldBase.names.Get(metas[i].Name)
			seedChanges[i] = nativeJSONPrimaryChange{
				collection: c,
				entries:    []memtable.COWMutation{{Key: []byte("k0"), Value: seedDoc, Flags: node.FlagInline}},
			}
		}
		wb, err := prepareNativeMultiPrimaryUpdates(w7_1381_shallowEngine(coldBase, isoBudget), seedChanges, false)
		if err != nil {
			b.Fatal(err)
		}
		ch := make([]nativeJSONPrimaryChange, 2)
		for i := 0; i < 2; i++ {
			c, _ := wb.names.Get(metas[i].Name)
			ch[i] = nativeJSONPrimaryChange{
				collection: c,
				entries:    []memtable.COWMutation{{Key: []byte("k0"), Value: updDoc, Flags: node.FlagInline}},
			}
		}
		return wb, ch, w7_1381_shallowEngine(wb, isoBudget)
	}
	warmBase, changes, eng := makeWarm()
	defer func() {
		if warmBase != nil {
			_ = finishPrivateNative(warmBase.Release())
		}
	}()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i > 0 && i%256 == 0 {
			b.StopTimer()
			_ = finishPrivateNative(warmBase.Release())
			warmBase, changes, eng = makeWarm()
			b.StartTimer()
		}
		next, err := prepareNativeMultiPrimaryUpdates(eng, changes, false)
		if err != nil {
			b.Fatal(err)
		}
		if err := finishPrivateNative(next.Release()); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkW15_Batch_PrefetchMemInlineSlab(b *testing.B) {
	_, mgr, closeAll := w14OpenIndexedManager(b, treedb.ProfileCommandWALRelaxed, "w15_b_pf")
	defer func() { _ = closeAll() }()
	col, err := mgr.OpenCollection("w15_b_pf")
	if err != nil {
		b.Fatal(err)
	}
	const batchN = 64
	const docLen = 256
	ids := make([][]byte, batchN)
	docs := make([][]byte, batchN)
	for i := 0; i < batchN; i++ {
		ids[i] = []byte(fmt.Sprintf("pf-%04d", i))
		doc := make([]byte, docLen)
		n := copy(doc, fmt.Sprintf(`{"id":%d,"cat":"c%02d","p":"`, i, i%8))
		for j := n; j < docLen-2; j++ {
			doc[j] = 'x'
		}
		copy(doc[docLen-2:], `"}`)
		docs[i] = doc
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := mgr.nativeJSON.beginPooled("w15_b_pf")
		if err != nil {
			b.Fatal(err)
		}
		g := &tx.bindings[0]
		if _, _, _, err := tx.prefetchNativeBatchRowsWithOwnedIDs(g, batchN, func(j int) []byte { return ids[j] }, false); err != nil {
			_ = tx.releasePooled()
			b.Fatal(err)
		}
		if err := tx.releasePooled(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkW15_Batch_PooledByteChunks_MixedSizes(b *testing.B) {
	const maxBytes = 128 << 10
	var pool nativePooledByteChunks
	// Seed a single 64 KiB slab to exercise split-reuse + fragmentation compaction.
	_ = pool.alloc(true, 64<<10, maxBytes)
	pool.reset(true)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := 0; j < 16; j++ {
			_ = pool.alloc(true, 1024, maxBytes)
		}
		pool.reset(true)
	}
}

func BenchmarkW15_Batch_BuildDirectBufferedPrimaryRootEntries(b *testing.B) {
	db, err := backenddb.Open(backenddb.Options{Dir: b.TempDir()})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	mgr := NewCollectionManager(db)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "w15_b_direct",
		Options: CollectionOptions{
			DocumentFormat:                   DocumentFormatJSON,
			BufferedIndexedOverlayRoots:      true,
			DisableBufferedIndexedAsyncFlush: true,
			BufferedIndexedWriteMaxDocuments: 1024,
			BufferedIndexedWriteMaxRootRuns:  16,
		},
		Indexes: []IndexDefinition{
			{Name: "cat", Field: "cat", ValueType: IndexValueString},
		},
	}); err != nil {
		b.Fatal(err)
	}
	col, err := mgr.OpenCollection("w15_b_direct")
	if err != nil {
		b.Fatal(err)
	}
	const batchN = 64
	ids := make([][]byte, batchN)
	initDocs := make([][]byte, batchN)
	items := make([]UpdateBatchItem, batchN)
	for i := 0; i < batchN; i++ {
		ids[i] = []byte(fmt.Sprintf("k-%04d", i))
		initDocs[i] = []byte(fmt.Sprintf(`{"cat":"c%02d","v":0}`, i%8))
		repl := []byte(fmt.Sprintf(`{"cat":"c%02d","v":1}`, i%8))
		items[i] = UpdateBatchItem{
			DocumentID: ids[i],
			Update: func([]byte) ([]byte, bool, error) {
				return repl, true, nil
			},
		}
	}
	if _, err := col.InsertBatch(ids, initDocs); err != nil {
		b.Fatal(err)
	}
	if err := col.Flush(); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := col.UpdateBatch(items); err != nil {
			b.Fatal(err)
		}
	}
}
