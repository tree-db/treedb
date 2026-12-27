package collections

import (
	"bytes"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"unsafe"
)

func TestW20_3_TemplatePreparedStrongPoolBoundsClearAndEviction(t *testing.T) {
	templatePreparedStrongPool.drain()
	defer templatePreparedStrongPool.drain()

	if nativeJSONTxnTemplatePreparedStrongMinCap != 64 {
		t.Fatalf("minCap=%d, want 64", nativeJSONTxnTemplatePreparedStrongMinCap)
	}
	if nativeJSONTxnTemplatePreparedStrongMaxCap != 8192 {
		t.Fatalf("maxCap=%d, want 8192", nativeJSONTxnTemplatePreparedStrongMaxCap)
	}
	if nativeJSONTxnTemplatePreparedStrongMaxBytes != 4<<20 {
		t.Fatalf("maxBytes=%d, want %d", nativeJSONTxnTemplatePreparedStrongMaxBytes, 4<<20)
	}

	elemSize := int64(unsafe.Sizeof([]byte(nil)))

	// 1. Out-of-bounds caps (< 64 or > 8192) must be rejected by both put and get.
	if templatePreparedStrongPool.put(make([][]byte, 0, 63)) {
		t.Fatalf("put(cap=63) succeeded, want false")
	}
	if templatePreparedStrongPool.put(make([][]byte, 0, 8193)) {
		t.Fatalf("put(cap=8193) succeeded, want false")
	}
	if got := templatePreparedStrongPool.get(63); got != nil {
		t.Fatalf("get(63) returned non-nil slice")
	}
	if got := templatePreparedStrongPool.get(8193); got != nil {
		t.Fatalf("get(8193) returned non-nil slice")
	}
	if got := templatePreparedStrongPool.retainedBytes(); got != 0 {
		t.Fatalf("retainedBytes=%d after rejected puts, want 0", got)
	}

	// 2. put must clear ALL elements in [:cap(s)] (including [len:cap]) so zero
	//    []byte pointers are retained in the strong freelist.
	dirty := make([][]byte, 128)
	for i := range dirty {
		dirty[i] = []byte("secret-payload")
	}
	backingPtr := unsafe.SliceData(dirty)
	if !templatePreparedStrongPool.put(dirty[:16]) {
		t.Fatalf("put(dirty cap=128) failed")
	}
	// Verify every slot in the original backing array was cleared to nil.
	for i := 0; i < cap(dirty); i++ {
		if dirty[i] != nil {
			t.Fatalf("slot %d not cleared on put (len=%d)", i, len(dirty[i]))
		}
	}
	dirty = nil // nil-on-put discipline

	// 3. Best-fit lookup prefers exact cap over larger cap and survives GC.
	big := make([][]byte, 0, 2048)
	if !templatePreparedStrongPool.put(big) {
		t.Fatalf("put(cap=2048) failed")
	}
	bigPtr := unsafe.SliceData(big)
	big = nil

	runtime.GC()
	runtime.GC()

	got128 := templatePreparedStrongPool.get(128)
	if got128 == nil || cap(got128) != 128 || unsafe.SliceData(got128) != backingPtr {
		t.Fatalf("get(128) did not return exact-fit GC-surviving backing (got=%v cap=%d)", got128 != nil, cap(got128))
	}
	if len(got128) != 0 {
		t.Fatalf("get(128) len=%d, want 0", len(got128))
	}
	got2048 := templatePreparedStrongPool.get(1024)
	if got2048 == nil || cap(got2048) != 2048 || unsafe.SliceData(got2048) != bigPtr {
		t.Fatalf("get(1024) did not return 2048-cap GC-surviving backing")
	}
	if got := templatePreparedStrongPool.retainedBytes(); got != 0 {
		t.Fatalf("retainedBytes=%d after draining gets, want 0", got)
	}

	// 4. Strict 4 MiB global cap + smaller-first eviction when full.
	//    Fill pool completely with cap=64 slices.
	const maxBytes = int64(nativeJSONTxnTemplatePreparedStrongMaxBytes)
	smallBytes := int64(64) * elemSize
	fillCount := int(maxBytes / smallBytes)
	for i := 0; i < fillCount; i++ {
		if !templatePreparedStrongPool.put(make([][]byte, 0, 64)) {
			t.Fatalf("fill small[%d] failed (retained=%d)", i, templatePreparedStrongPool.retainedBytes())
		}
	}
	if got := templatePreparedStrongPool.retainedBytes(); got > maxBytes {
		t.Fatalf("retainedBytes=%d exceeded maxBytes=%d", got, maxBytes)
	}
	// Another cap=64 slice must be rejected (no strictly smaller slices to evict).
	if templatePreparedStrongPool.put(make([][]byte, 0, 64)) {
		t.Fatalf("put(cap=64) into full cap=64 pool succeeded, want false")
	}
	// A larger cap=8192 slice must evict smaller cap=64 slices and stay <= 4 MiB.
	huge := make([][]byte, 0, 8192)
	hugePtr := unsafe.SliceData(huge)
	if !templatePreparedStrongPool.put(huge) {
		t.Fatalf("put(cap=8192) into full small-slice pool failed, want true (evict smaller)")
	}
	huge = nil
	if got := templatePreparedStrongPool.retainedBytes(); got > maxBytes {
		t.Fatalf("retainedBytes=%d exceeded maxBytes=%d after eviction", got, maxBytes)
	}
	gotHuge := templatePreparedStrongPool.get(8192)
	if gotHuge == nil || unsafe.SliceData(gotHuge) != hugePtr {
		t.Fatalf("get(8192) did not return evicted-in slice")
	}

	// Fill pool with cap=8192 slices and verify cap=8192 overflow is rejected cleanly.
	templatePreparedStrongPool.drain()
	maxHugeCount := int(maxBytes / (int64(8192) * elemSize))
	for i := 0; i < maxHugeCount; i++ {
		if !templatePreparedStrongPool.put(make([][]byte, 0, 8192)) {
			t.Fatalf("fill huge[%d] failed", i)
		}
	}
	if templatePreparedStrongPool.put(make([][]byte, 0, 8192)) {
		t.Fatalf("put(cap=8192) into full 8192 pool succeeded, want false")
	}
	if got := templatePreparedStrongPool.retainedBytes(); got > maxBytes {
		t.Fatalf("retainedBytes=%d exceeded maxBytes=%d", got, maxBytes)
	}
}

func TestW20_3_SequentialP1AndParallelP3SurviveGC(t *testing.T) {
	nativeByteChunkStrongPool.drain()
	templatePreparedStrongPool.drain()
	defer func() {
		nativeByteChunkStrongPool.drain()
		templatePreparedStrongPool.drain()
	}()

	_, mgr, recCol, _ := w12_3_openTemplateFixture(t, false)

	makeBatch := func(startID int64, count int, tagPad string) ([][]byte, [][]byte) {
		ids := make([][]byte, count)
		docs := make([][]byte, count)
		for i := 0; i < count; i++ {
			id := startID + int64(i)
			ids[i] = w12_3_encodeKey(id)
			docs[i] = w12_3_makeRecordDoc(t, id, id*10, fmt.Sprintf("%s_%06d", tagPad, id), i%2 == 0)
		}
		return ids, docs
	}

	// --- Part A: P1 sequential path (< parallelTemplateV1PrepareMin, >= 64 docs, arena >= 4 KiB) ---
	const p1Count = 128
	p1Pad := string(bytes.Repeat([]byte("P"), 48))

	ids1, docs1 := makeBatch(100000, p1Count, p1Pad)
	tx1, err := mgr.nativeJSON.beginPooled(recCol.name)
	if err != nil {
		t.Fatalf("tx1 beginPooled: %v", err)
	}
	tx1.templateArenas = nativePooledByteChunks{}
	tx1.templateScratch = nil
	if err := tx1.InsertBatchInto(recCol.name, ids1, docs1); err != nil {
		_ = tx1.releasePooled()
		t.Fatalf("tx1 InsertBatchInto(P1): %v", err)
	}
	if tx1.templateScratch == nil {
		_ = tx1.releasePooled()
		t.Fatalf("tx1.templateScratch is nil on P1 pooled batch")
	}
	if err := tx1.Commit(); err != nil {
		_ = tx1.releasePooled()
		t.Fatalf("tx1 Commit: %v", err)
	}
	if err := tx1.releasePooled(); err != nil {
		t.Fatalf("tx1 releasePooled: %v", err)
	}
	// After releasePooled, eligible templatePrepared (>= 64) and conversionArena (>= 4 KiB)
	// must be detached from *tx1 and parked in the GC-surviving strong pools.
	if tx1.templateScratch != nil && tx1.templateScratch.templatePrepared != nil {
		t.Fatalf("tx1 retained templatePrepared on *tx after releasePooled (cap=%d)", cap(tx1.templateScratch.templatePrepared))
	}
	if tx1.templateArenas.totalBytes != 0 || len(tx1.templateArenas.chunks) != 0 || len(tx1.templateArenas.largeChunks) != 0 {
		t.Fatalf("tx1 retained templateArenas after releasePooled: bytes=%d chunks=%d large=%d",
			tx1.templateArenas.totalBytes, len(tx1.templateArenas.chunks), len(tx1.templateArenas.largeChunks))
	}
	p1PrepBytes := templatePreparedStrongPool.retainedBytes()
	p1ArenaBytes := nativeByteChunkStrongPool.retainedBytes()
	if p1PrepBytes == 0 {
		t.Fatalf("expected templatePreparedStrongPool.retainedBytes() > 0 after P1 releasePooled")
	}
	if p1ArenaBytes == 0 {
		t.Fatalf("expected nativeByteChunkStrongPool.retainedBytes() > 0 after P1 releasePooled")
	}

	// Force GC to clear sync.Pool (nativeJSONTxnPool) and prove strong pools survive.
	runtime.GC()
	runtime.GC()
	if templatePreparedStrongPool.retainedBytes() != p1PrepBytes {
		t.Fatalf("templatePreparedStrongPool did not survive GC: got=%d want=%d",
			templatePreparedStrongPool.retainedBytes(), p1PrepBytes)
	}
	if nativeByteChunkStrongPool.retainedBytes() != p1ArenaBytes {
		t.Fatalf("nativeByteChunkStrongPool did not survive GC: got=%d want=%d",
			nativeByteChunkStrongPool.retainedBytes(), p1ArenaBytes)
	}

	// Second P1 tx after GC must pop both templatePrepared and conversionArena from strong pools.
	ids2, docs2 := makeBatch(200000, p1Count, p1Pad)
	tx2, err := mgr.nativeJSON.beginPooled(recCol.name)
	if err != nil {
		t.Fatalf("tx2 beginPooled: %v", err)
	}
	if err := tx2.InsertBatchInto(recCol.name, ids2, docs2); err != nil {
		_ = tx2.releasePooled()
		t.Fatalf("tx2 InsertBatchInto(P1): %v", err)
	}
	if templatePreparedStrongPool.retainedBytes() >= p1PrepBytes {
		_ = tx2.releasePooled()
		t.Fatalf("tx2 P1 did not pop templatePrepared from strong pool (still %d)", templatePreparedStrongPool.retainedBytes())
	}
	if nativeByteChunkStrongPool.retainedBytes() >= p1ArenaBytes {
		_ = tx2.releasePooled()
		t.Fatalf("tx2 P1 did not pop conversionArena from strong pool (still %d)", nativeByteChunkStrongPool.retainedBytes())
	}
	if err := tx2.Commit(); err != nil {
		_ = tx2.releasePooled()
		t.Fatalf("tx2 Commit: %v", err)
	}
	if err := tx2.releasePooled(); err != nil {
		t.Fatalf("tx2 releasePooled: %v", err)
	}

	// --- Part B: P3 parallel path (>= parallelTemplateV1PrepareMin = 2048 docs, arena > 64 KiB) ---
	nativeByteChunkStrongPool.drain()
	templatePreparedStrongPool.drain()

	const p3Count = parallelTemplateV1PrepareMin // 2048
	p3Pad := string(bytes.Repeat([]byte("Q"), 64))

	ids3, docs3 := makeBatch(300000, p3Count, p3Pad)
	tx3, err := mgr.nativeJSON.beginPooled(recCol.name)
	if err != nil {
		t.Fatalf("tx3 beginPooled: %v", err)
	}
	tx3.templateArenas = nativePooledByteChunks{}
	tx3.templateScratch = nil
	if err := tx3.InsertBatchInto(recCol.name, ids3, docs3); err != nil {
		_ = tx3.releasePooled()
		t.Fatalf("tx3 InsertBatchInto(P3=%d): %v", p3Count, err)
	}
	// Crucial W20-3 invariant: P3 parallel path must use tx3.templateScratch (guard removed!).
	if tx3.templateScratch == nil {
		_ = tx3.releasePooled()
		t.Fatalf("tx3.templateScratch is nil on P3 parallel batch (%d docs)", p3Count)
	}
	// Arena is > 64 KiB, so it must be tracked in largeChunks (NOT chunks) until Commit/Close.
	if tx3.templateArenas.totalBytes > nativeJSONTxnTemplateArenaMaxCap {
		_ = tx3.releasePooled()
		t.Fatalf("tx3.templateArenas.totalBytes=%d > max %d", tx3.templateArenas.totalBytes, nativeJSONTxnTemplateArenaMaxCap)
	}
	if len(tx3.templateArenas.largeChunks) == 0 {
		_ = tx3.releasePooled()
		t.Fatalf("expected P3 >64 KiB conversionArena in tx3.templateArenas.largeChunks before Commit")
	}
	if err := tx3.Commit(); err != nil {
		_ = tx3.releasePooled()
		t.Fatalf("tx3 Commit: %v", err)
	}
	if err := tx3.releasePooled(); err != nil {
		t.Fatalf("tx3 releasePooled: %v", err)
	}
	// Zero >64 KiB retention on *tx3 after releasePooled.
	if tx3.templateArenas.totalBytes != 0 || len(tx3.templateArenas.chunks) != 0 || len(tx3.templateArenas.largeChunks) != 0 {
		t.Fatalf("tx3 retained templateArenas after releasePooled: bytes=%d chunks=%d large=%d",
			tx3.templateArenas.totalBytes, len(tx3.templateArenas.chunks), len(tx3.templateArenas.largeChunks))
	}
	if tx3.templateScratch != nil && tx3.templateScratch.templatePrepared != nil {
		t.Fatalf("tx3 retained templatePrepared after releasePooled")
	}
	p3PrepBytes := templatePreparedStrongPool.retainedBytes()
	p3ArenaBytes := nativeByteChunkStrongPool.retainedBytes()
	if p3PrepBytes == 0 {
		t.Fatalf("expected templatePreparedStrongPool.retainedBytes() > 0 after P3 releasePooled")
	}
	if p3ArenaBytes <= nativeJSONTxnTemplateArenaMaxCap {
		t.Fatalf("expected nativeByteChunkStrongPool to retain P3 >64 KiB arena, got %d", p3ArenaBytes)
	}

	// Force GC twice, then run a second P3 batch and verify strong-pool reuse + data integrity.
	runtime.GC()
	runtime.GC()

	ids4, docs4 := makeBatch(400000, p3Count, p3Pad)
	tx4, err := mgr.nativeJSON.beginPooled(recCol.name)
	if err != nil {
		t.Fatalf("tx4 beginPooled: %v", err)
	}
	if err := tx4.InsertBatchInto(recCol.name, ids4, docs4); err != nil {
		_ = tx4.releasePooled()
		t.Fatalf("tx4 InsertBatchInto(P3=%d): %v", p3Count, err)
	}
	if templatePreparedStrongPool.retainedBytes() >= p3PrepBytes {
		_ = tx4.releasePooled()
		t.Fatalf("tx4 P3 did not pop templatePrepared from strong pool (still %d)", templatePreparedStrongPool.retainedBytes())
	}
	if nativeByteChunkStrongPool.retainedBytes() >= p3ArenaBytes {
		_ = tx4.releasePooled()
		t.Fatalf("tx4 P3 did not pop conversionArena from strong pool (still %d)", nativeByteChunkStrongPool.retainedBytes())
	}
	if err := tx4.Commit(); err != nil {
		_ = tx4.releasePooled()
		t.Fatalf("tx4 Commit: %v", err)
	}
	if err := tx4.releasePooled(); err != nil {
		t.Fatalf("tx4 releasePooled: %v", err)
	}

	// Spot-check first, middle, and last rows from both P3 batches for parallel conversion parity.
	for _, id := range []int64{300000, 301024, 302047, 400000, 401024, 402047} {
		got := w12_3_getJSON(t, recCol, w12_3_encodeKey(id))
		wantQty := fmt.Sprintf(`"qty":%d`, id*10)
		wantTag := fmt.Sprintf(`"tag":"%s_%06d"`, p3Pad, id)
		if !bytes.Contains(got, []byte(wantQty)) || !bytes.Contains(got, []byte(wantTag)) {
			t.Fatalf("P3 row %d mismatch: got=%s want %s and %s", id, got, wantQty, wantTag)
		}
	}
}

func TestW20_3_ReplaceBatchIntoCoreZeroUAFUntilCommitAndClose(t *testing.T) {
	nativeByteChunkStrongPool.drain()
	templatePreparedStrongPool.drain()
	defer func() {
		nativeByteChunkStrongPool.drain()
		templatePreparedStrongPool.drain()
	}()

	_, mgr, recCol, _ := w12_3_openTemplateFixture(t, false)

	// Seed 160 rows so replaceBatchIntoCore can update two batches of 80 rows each
	// inside the same transaction, with each batch's conversionArena > 64 KiB.
	const totalRows = 160
	const halfRows = 80
	seedIDs := make([][]byte, totalRows)
	seedDocs := make([][]byte, totalRows)
	for i := 0; i < totalRows; i++ {
		id := int64(i + 1)
		seedIDs[i] = w12_3_encodeKey(id)
		seedDocs[i] = w12_3_makeRecordDoc(t, id, id, fmt.Sprintf("seed_%d", id), true)
	}
	if _, err := recCol.InsertBatch(seedIDs, seedDocs); err != nil {
		t.Fatalf("seed InsertBatch: %v", err)
	}

	// Drain any buffers populated during seeding.
	nativeByteChunkStrongPool.drain()
	templatePreparedStrongPool.drain()

	tagA := string(bytes.Repeat([]byte("A"), 1024)) // 80 * ~1 KiB > 64 KiB arena
	tagB := string(bytes.Repeat([]byte("B"), 1024))

	idsA := make([][]byte, halfRows)
	docsA := make([][]byte, halfRows)
	idsB := make([][]byte, halfRows)
	docsB := make([][]byte, halfRows)
	for i := 0; i < halfRows; i++ {
		idA := int64(i + 1)
		idsA[i] = w12_3_encodeKey(idA)
		docsA[i] = w12_3_makeRecordDoc(t, idA, 1000+idA, fmt.Sprintf("%s_%d", tagA, idA), true)

		idB := int64(halfRows + i + 1)
		idsB[i] = w12_3_encodeKey(idB)
		docsB[i] = w12_3_makeRecordDoc(t, idB, 2000+idB, fmt.Sprintf("%s_%d", tagB, idB), false)
	}

	tx, err := mgr.nativeJSON.beginPooled(recCol.name)
	if err != nil {
		t.Fatalf("beginPooled: %v", err)
	}
	tx.templateArenas = nativePooledByteChunks{}
	tx.templateScratch = nil

	if err := tx.replaceBatchIntoNoResult(recCol.name, idsA, docsA); err != nil {
		_ = tx.releasePooled()
		t.Fatalf("replaceBatchIntoNoResult(batchA): %v", err)
	}
	// CRITICAL UAF INVARIANT: while tx is open, neither conversionArena nor
	// templatePrepared may be released to strong pools!
	if got := nativeByteChunkStrongPool.retainedBytes(); got != 0 {
		_ = tx.releasePooled()
		t.Fatalf("UAF hazard: conversionArena returned to strong pool before Commit/Close (bytes=%d)", got)
	}
	if got := templatePreparedStrongPool.retainedBytes(); got != 0 {
		_ = tx.releasePooled()
		t.Fatalf("UAF hazard: templatePrepared returned to strong pool before Commit/Close (bytes=%d)", got)
	}

	// Snapshot batchA row.current bytes before running batchB in the same tx.
	g := tx.binding(recCol.name)
	if g == nil {
		_ = tx.releasePooled()
		t.Fatalf("missing binding for %s", recCol.name)
	}
	snapA := make([][]byte, halfRows)
	for i := 0; i < halfRows; i++ {
		row := g.rows.find(idsA[i])
		if row == nil || len(row.current) == 0 {
			_ = tx.releasePooled()
			t.Fatalf("batchA row %d missing", i+1)
		}
		snapA[i] = append([]byte(nil), row.current...)
	}

	// Run batchB in the SAME transaction — must NOT overwrite batchA's conversionArena!
	if err := tx.replaceBatchIntoNoResult(recCol.name, idsB, docsB); err != nil {
		_ = tx.releasePooled()
		t.Fatalf("replaceBatchIntoNoResult(batchB): %v", err)
	}
	if got := nativeByteChunkStrongPool.retainedBytes(); got != 0 {
		_ = tx.releasePooled()
		t.Fatalf("UAF hazard after batchB: conversionArena returned early (bytes=%d)", got)
	}
	for i := 0; i < halfRows; i++ {
		row := g.rows.find(idsA[i])
		if row == nil || !bytes.Equal(row.current, snapA[i]) {
			_ = tx.releasePooled()
			t.Fatalf("UAF/aliasing detected: batchA row %d mutated after batchB", i+1)
		}
	}

	// Commit + releasePooled must now recycle both >64 KiB arenas and templatePrepared.
	if err := tx.Commit(); err != nil {
		_ = tx.releasePooled()
		t.Fatalf("tx.Commit: %v", err)
	}
	if err := tx.releasePooled(); err != nil {
		t.Fatalf("tx.releasePooled: %v", err)
	}
	if got := nativeByteChunkStrongPool.retainedBytes(); got == 0 {
		t.Fatalf("expected conversionArenas to be returned to nativeByteChunkStrongPool after releasePooled")
	}
	if got := templatePreparedStrongPool.retainedBytes(); got == 0 {
		t.Fatalf("expected templatePrepared to be returned to templatePreparedStrongPool after releasePooled")
	}

	// Verify committed rows from both batches decode cleanly with exact updated values.
	for _, id := range []int64{1, 40, 80} {
		got := w12_3_getJSON(t, recCol, w12_3_encodeKey(id))
		if !bytes.Contains(got, []byte(fmt.Sprintf(`"qty":%d`, 1000+id))) ||
			!bytes.Contains(got, []byte(fmt.Sprintf(`"tag":"%s_%d"`, tagA, id))) {
			t.Fatalf("committed batchA row %d corrupted: %s", id, got)
		}
	}
	for _, id := range []int64{81, 120, 160} {
		got := w12_3_getJSON(t, recCol, w12_3_encodeKey(id))
		if !bytes.Contains(got, []byte(fmt.Sprintf(`"qty":%d`, 2000+id))) ||
			!bytes.Contains(got, []byte(fmt.Sprintf(`"tag":"%s_%d"`, tagB, id))) {
			t.Fatalf("committed batchB row %d corrupted: %s", id, got)
		}
	}
}

func TestW20_3_ConcurrentStrongPoolStressRace(t *testing.T) {
	nativeByteChunkStrongPool.drain()
	templatePreparedStrongPool.drain()
	defer func() {
		nativeByteChunkStrongPool.drain()
		templatePreparedStrongPool.drain()
	}()

	// Pre-build reusable encoded hash documents for sequential (128) and parallel (2048) batches.
	seqDocs := make([][]byte, 128)
	for i := range seqDocs {
		seqDocs[i] = w12_3_makeRecordDoc(t, int64(i+1), int64(i*10), fmt.Sprintf("race_seq_%04d_payload", i), i%2 == 0)
	}
	parDocs := make([][]byte, parallelTemplateV1PrepareMin)
	for i := range parDocs {
		parDocs[i] = w12_3_makeRecordDoc(t, int64(i+1), int64(i*10), fmt.Sprintf("race_par_%04d_payload", i), i%2 == 0)
	}

	const workers = 6
	const iters = 12
	var wg sync.WaitGroup
	errCh := make(chan error, workers)

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for it := 0; it < iters; it++ {
				docs := seqDocs
				if (workerID+it)%3 == 0 {
					docs = parDocs
				}
				var sc insertBatchPlanScratch
				prepared, _, _, _, err := prepareTemplateV1InsertDocumentsWithScratch(docs, nil, false, false, &sc)
				if err != nil {
					errCh <- fmt.Errorf("worker %d iter %d prepare: %w", workerID, it, err)
					return
				}
				if len(prepared) != len(docs) {
					errCh <- fmt.Errorf("worker %d iter %d len(prepared)=%d want %d", workerID, it, len(prepared), len(docs))
					return
				}
				// Verify TD1D magic on first and last prepared document.
				if len(prepared[0]) < 4 || string(prepared[0][:4]) != "TD1D" {
					errCh <- fmt.Errorf("worker %d iter %d prepared[0] invalid magic", workerID, it)
					return
				}
				last := prepared[len(prepared)-1]
				if len(last) < 4 || string(last[:4]) != "TD1D" {
					errCh <- fmt.Errorf("worker %d iter %d prepared[last] invalid magic", workerID, it)
					return
				}
				// Return scratch slices to strong pools (nil-on-put discipline).
				if sc.templateConversionArena != nil {
					_ = nativeByteChunkStrongPool.put(sc.templateConversionArena)
					sc.templateConversionArena = nil
				}
				if sc.templatePrepared != nil {
					if templatePreparedStrongPool.put(sc.templatePrepared) {
						sc.templatePrepared = nil
					}
				}
				if it%4 == 0 {
					runtime.GC()
				}
				if b := templatePreparedStrongPool.retainedBytes(); b < 0 || b > nativeJSONTxnTemplatePreparedStrongMaxBytes {
					errCh <- fmt.Errorf("templatePreparedStrongPool bytes out of bounds: %d", b)
					return
				}
				if b := nativeByteChunkStrongPool.retainedBytes(); b < 0 || b > nativeJSONTxnByteChunkStrongMaxBytes {
					errCh <- fmt.Errorf("nativeByteChunkStrongPool bytes out of bounds: %d", b)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func BenchmarkW20_3_TemplateScratchPoolPeriodicGC(b *testing.B) {
	cases := []struct {
		name  string
		count int
		pad   string
	}{
		{name: "P1_Seq128", count: 128, pad: string(bytes.Repeat([]byte("S"), 48))},
		{name: "P3_Par2048", count: parallelTemplateV1PrepareMin, pad: string(bytes.Repeat([]byte("P"), 64))},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			nativeByteChunkStrongPool.drain()
			templatePreparedStrongPool.drain()
			defer func() {
				nativeByteChunkStrongPool.drain()
				templatePreparedStrongPool.drain()
			}()

			docs := make([][]byte, tc.count)
			for i := 0; i < tc.count; i++ {
				docs[i] = w12_3_makeRecordDoc(b, int64(i+1), int64(i*10), fmt.Sprintf("%s_%d", tc.pad, i), i%2 == 0)
			}

			// Warm template resolver once so benchmark measures steady-state conversion + scratch reuse.
			_, _, _, resolver, err := prepareTemplateV1InsertDocuments(docs[:1], nil, false, false)
			if err != nil {
				b.Fatalf("warm resolver: %v", err)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if i > 0 && i%64 == 0 {
					runtime.GC()
				}
				var sc insertBatchPlanScratch
				prepared, _, _, _, err := prepareTemplateV1InsertDocumentsWithScratch(docs, resolver, false, false, &sc)
				if err != nil {
					b.Fatalf("prepare: %v", err)
				}
				if len(prepared) != len(docs) {
					b.Fatalf("len(prepared)=%d want %d", len(prepared), len(docs))
				}
				if sc.templateConversionArena != nil {
					_ = nativeByteChunkStrongPool.put(sc.templateConversionArena)
					sc.templateConversionArena = nil
				}
				if sc.templatePrepared != nil && templatePreparedStrongPool.put(sc.templatePrepared) {
					sc.templatePrepared = nil
				}
			}
		})
	}
}
