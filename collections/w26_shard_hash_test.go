package collections

import (
	"fmt"
	"sync"
	"testing"
	"unsafe"
)

func assertW26ShardInvariantsLocked(t *testing.T, s *txnKeyVerShard, label string) {
	t.Helper()
	actual := 0
	for col, entry := range s.keyVerByCol {
		m := entry.m
		if len(m) == 0 {
			t.Fatalf("%s: empty inner map leaked for collection %q", label, col)
		}
		actual += len(m)
	}
	if s.entryCount != actual {
		t.Fatalf("%s: entryCount=%d != actual inner entries=%d (cols=%d)", label, s.entryCount, actual, len(s.keyVerByCol))
	}
	if s.hotMap != nil {
		if s.keyVerByCol == nil {
			t.Fatalf("%s: hotMap non-nil while keyVerByCol is nil (hotCol=%q)", label, s.hotCol)
		}
		got, ok := s.keyVerByCol[s.hotCol]
		if !ok {
			t.Fatalf("%s: hotCol=%q missing from keyVerByCol", label, s.hotCol)
		}
		// Compare map pointers via fmt %p to verify exact single source of truth.
		if fmt.Sprintf("%p", got.m) != fmt.Sprintf("%p", s.hotMap) {
			t.Fatalf("%s: hotMap (%p) != keyVerByCol[%q] (%p)", label, s.hotMap, s.hotCol, got.m)
		}
	} else if s.hotCol != "" {
		t.Fatalf("%s: hotCol=%q non-empty while hotMap is nil", label, s.hotCol)
	}
}

func TestW26_ShardIndexUniformityAndRace(t *testing.T) {
	const (
		totalKeys = 64 * 1024
		col       = "orders"
	)
	var keyCounts [txnKeyVerShards]int
	var lockCounts [txnRowLockShards]int
	for i := 0; i < totalKeys; i++ {
		docID := fmt.Sprintf("doc-%08d", i)
		ki := txnKeyShardIndex(col, docID)
		if ki < 0 || ki >= txnKeyVerShards {
			t.Fatalf("txnKeyShardIndex out of range: %d", ki)
		}
		li := txnRowLockShardIndex(txnKeyID{collection: col, docID: docID})
		if li >= txnRowLockShards {
			t.Fatalf("txnRowLockShardIndex out of range: %d", li)
		}
		// Both helpers use the same two independent seeds and must agree.
		if uint64(ki) != li {
			t.Fatalf("shard index mismatch for (%q, %q): key=%d lock=%d", col, docID, ki, li)
		}
		keyCounts[ki]++
		lockCounts[li]++
	}

	// Uniformity check: mean is 1024; every shard must be well-populated.
	mean := totalKeys / txnKeyVerShards
	minAllowed := mean / 2
	maxAllowed := mean * 3 / 2
	for s, c := range keyCounts {
		if c < minAllowed || c > maxAllowed {
			t.Fatalf("shard %d count=%d outside [%d, %d] (mean=%d)", s, c, minAllowed, maxAllowed, mean)
		}
		if lockCounts[s] != c {
			t.Fatalf("lockCounts[%d]=%d != keyCounts[%d]=%d", s, lockCounts[s], s, c)
		}
	}

	// Identical colName == docKey strings must still spread across shards (independent seeds).
	var sameSeen [txnKeyVerShards]bool
	uniqueSame := 0
	for i := 0; i < 1024; i++ {
		v := fmt.Sprintf("same-%d", i)
		idx := txnKeyShardIndex(v, v)
		if !sameSeen[idx] {
			sameSeen[idx] = true
			uniqueSame++
		}
	}
	if uniqueSame < txnKeyVerShards/2 {
		t.Fatalf("independent seeds check failed: col==doc spread across only %d/%d shards", uniqueSame, txnKeyVerShards)
	}

	// Concurrent -race safety.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			cName := fmt.Sprintf("col-%d", id)
			for i := 0; i < 2000; i++ {
				doc := fmt.Sprintf("k-%d-%d", id, i)
				idx1 := txnKeyShardIndex(cName, doc)
				idx2 := txnRowLockShardIndex(txnKeyID{collection: cName, docID: doc})
				if idx1 < 0 || idx1 >= txnKeyVerShards || uint64(idx1) != idx2 {
					t.Errorf("concurrent shard mismatch: idx1=%d idx2=%d", idx1, idx2)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestW26_KeyVerEntryCountPruningAndHotCache(t *testing.T) {
	cs := &txnCommitShardTable{}
	s := &cs.shards[0]

	// 1. Insert across 2 collections; verify entryCount counts keys, not collections,
	//    and overwrites do not double-count entryCount.
	s.setKeyVerLocked(txnKeyID{collection: "alpha", docID: "k1"}, 10)
	s.setKeyVerLocked(txnKeyID{collection: "alpha", docID: "k2"}, 20)
	s.setKeyVerLocked(txnKeyID{collection: "alpha", docID: "k1"}, 15) // overwrite
	s.setKeyVerLocked(txnKeyID{collection: "beta", docID: "k1"}, 5)
	s.setKeyVerLocked(txnKeyID{collection: "beta", docID: "k2"}, 30)
	s.setMinVerLocked(5)
	cs.totalKeyVer.Store(int64(s.entryCount))
	cs.markShardDirty(0)

	if s.entryCount != 4 {
		t.Fatalf("entryCount=%d, want 4", s.entryCount)
	}
	if len(s.keyVerByCol) != 2 {
		t.Fatalf("len(keyVerByCol)=%d, want 2", len(s.keyVerByCol))
	}
	if s.hotCol != "beta" {
		t.Fatalf("hotCol=%q, want beta", s.hotCol)
	}
	assertW26ShardInvariantsLocked(t, s, "after inserts")

	// 2. Partial prune removes beta/k1 (ver=5 <= 10) while keeping beta/k2 (30).
	if del := cs.pruneStaleShardLocked(s, 10); del != 1 {
		t.Fatalf("partial prune deleted=%d, want 1", del)
	}
	if s.entryCount != 3 || cs.totalKeyVer.Load() != 3 {
		t.Fatalf("after partial prune: entryCount=%d totalKeyVer=%d, want 3/3", s.entryCount, cs.totalKeyVer.Load())
	}
	if s.hotCol != "beta" || s.hotMap == nil {
		t.Fatalf("expected hotCol=beta retained while beta/k2 alive, got hotCol=%q hotNil=%v", s.hotCol, s.hotMap == nil)
	}
	assertW26ShardInvariantsLocked(t, s, "after partial prune")

	// 3. Switching hotCol to alpha and pruning all alpha keys (ver<=20) deletes
	//    alpha's empty inner map and clears hotCol/hotMap.
	s.setKeyVerLocked(txnKeyID{collection: "alpha", docID: "k2"}, 18)
	if s.hotCol != "alpha" {
		t.Fatalf("expected hotCol=alpha after overwrite, got %q", s.hotCol)
	}
	if del := cs.pruneStaleShardLocked(s, 20); del != 2 {
		t.Fatalf("prune alpha deleted=%d, want 2", del)
	}
	if _, ok := s.keyVerByCol["alpha"]; ok {
		t.Fatalf("expected empty inner map for alpha to be deleted")
	}
	if s.hotCol != "" || s.hotMap != nil {
		t.Fatalf("expected hotCol/hotMap cleared after deleting hotCol alpha, got (%q, %v)", s.hotCol, s.hotMap != nil)
	}
	if s.entryCount != 1 || cs.totalKeyVer.Load() != 1 {
		t.Fatalf("after pruning alpha: entryCount=%d totalKeyVer=%d, want 1/1", s.entryCount, cs.totalKeyVer.Load())
	}
	assertW26ShardInvariantsLocked(t, s, "after alpha deleted")

	// 4. Pruning remaining beta/k2 resets empty backing and clears hotCol/hotMap/entryCount.
	if del := cs.pruneStaleShardLocked(s, 30); del != 1 {
		t.Fatalf("prune beta deleted=%d, want 1", del)
	}
	if s.entryCount != 0 || len(s.keyVerByCol) != 0 || s.hotCol != "" || s.hotMap != nil {
		t.Fatalf("shard not empty after pruning all: entryCount=%d cols=%d hotCol=%q hotNil=%v",
			s.entryCount, len(s.keyVerByCol), s.hotCol, s.hotMap == nil)
	}
	assertW26ShardInvariantsLocked(t, s, "after full prune")

	// 5. Incremental prune also deletes empty inner maps and clears hotCol/hotMap.
	s.setKeyVerLocked(txnKeyID{collection: "inc_a", docID: "x1"}, 5)
	s.setKeyVerLocked(txnKeyID{collection: "inc_b", docID: "y1"}, 50)
	s.setKeyVerLocked(txnKeyID{collection: "inc_a", docID: "x2"}, 6) // inc_a is hotCol
	s.setMinVerLocked(5)
	s.setPruneScannedSeqLocked(0)
	cs.markShardDirty(0)
	// Force incremental prune threshold.
	cs.totalKeyVer.Store(txnKeyVerIncrementalPruneThreshold + 3)

	freed := cs.pruneStaleIncremental(0, 10)
	if freed != 2 {
		t.Fatalf("pruneStaleIncremental freed=%d, want 2", freed)
	}
	s.mu.Lock()
	if _, ok := s.keyVerByCol["inc_a"]; ok {
		s.mu.Unlock()
		t.Fatalf("pruneStaleIncremental leaked empty inner map for inc_a")
	}
	if s.hotCol != "" || s.hotMap != nil {
		s.mu.Unlock()
		t.Fatalf("pruneStaleIncremental did not clear deleted hotCol inc_a: (%q, %v)", s.hotCol, s.hotMap != nil)
	}
	if s.entryCount != 1 {
		s.mu.Unlock()
		t.Fatalf("pruneStaleIncremental entryCount=%d, want 1", s.entryCount)
	}
	assertW26ShardInvariantsLocked(t, s, "after incremental prune")

	// 6. resetEmptyKeyVerBackingLocked clears hotCol/hotMap and resets entryCount.
	s.resetEmptyKeyVerBackingLocked()
	if s.entryCount != 0 || s.hotCol != "" || s.hotMap != nil {
		s.mu.Unlock()
		t.Fatalf("resetEmptyKeyVerBackingLocked did not clear fields: entryCount=%d hotCol=%q hotNil=%v",
			s.entryCount, s.hotCol, s.hotMap == nil)
	}
	s.mu.Unlock()

	// 7. hardEvictShardLocked nils keyVerByCol, clears hotCol/hotMap, resets entryCount,
	//    and deducts freed key count (not collection count!).
	s.mu.Lock()
	s.keyVerByCol = nil
	s.setKeyVerLocked(txnKeyID{collection: "ev_a", docID: "1"}, 100)
	s.setKeyVerLocked(txnKeyID{collection: "ev_a", docID: "2"}, 101)
	s.setKeyVerLocked(txnKeyID{collection: "ev_b", docID: "1"}, 102)
	cs.totalKeyVer.Store(3)
	evFreed, retained := cs.hardEvictShardLocked(s, 0, 105, false)
	if evFreed != 3 || retained {
		s.mu.Unlock()
		t.Fatalf("hardEvictShardLocked=(%d, %v), want (3, false)", evFreed, retained)
	}
	if s.keyVerByCol != nil || s.hotCol != "" || s.hotMap != nil || s.entryCount != 0 {
		s.mu.Unlock()
		t.Fatalf("hardEvictShardLocked left stale state: mapNil=%v hotCol=%q hotNil=%v entryCount=%d",
			s.keyVerByCol == nil, s.hotCol, s.hotMap == nil, s.entryCount)
	}
	if cs.totalKeyVer.Load() != 0 {
		s.mu.Unlock()
		t.Fatalf("totalKeyVer after hardEvict=%d, want 0", cs.totalKeyVer.Load())
	}
	s.mu.Unlock()
}

func TestW26_ColNameCloneAndNoCallerBufferPinning(t *testing.T) {
	mgr := &CollectionManager{}
	mgr.txnSeq.Store(1)
	defer mgr.resetTxnVersionTrackingLocked()

	observer := &Transaction{
		manager:     mgr,
		startSeq:    1,
		collections: map[string]*txnCollectionState{"": {name: ""}},
	}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(observer, observer.startSeq)

	// Construct collection name inside a caller-owned byte buffer.
	colBuf := make([]byte, 64)
	copy(colBuf, "ephemeral_col")
	ephemeralCol := unsafeStringFromBytes(colBuf[:len("ephemeral_col")])
	bufStart := uintptr(unsafe.Pointer(unsafe.SliceData(colBuf)))
	bufEnd := bufStart + uintptr(len(colBuf))

	docBuf := make([]byte, 64)
	copy(docBuf, "ephemeral_doc")
	ephemeralDoc := unsafeStringFromBytes(docBuf[:len("ephemeral_doc")])
	docBufStart := uintptr(unsafe.Pointer(unsafe.SliceData(docBuf)))
	docBufEnd := docBufStart + uintptr(len(docBuf))

	writer := &Transaction{
		manager:  mgr,
		startSeq: 1,
		collections: map[string]*txnCollectionState{
			ephemeralCol: {
				name:      ephemeralCol,
				hasWrites: true,
				writes: map[string]txnStagedWrite{
					ephemeralDoc: {op: txnOpPut, docID: docBuf[:len("ephemeral_doc")]},
				},
			},
		},
	}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(writer, writer.startSeq)
	seq2 := mgr.txnSeq.Add(1)
	writer.recordCommittedKeysLocked(seq2)
	mgr.unregisterActiveTxn(writer)
	mgr.activeTxnCount.Add(-1)

	// Overwrite caller buffers to prove zero aliasing.
	for i := range colBuf {
		colBuf[i] = 'X'
	}
	for i := range docBuf {
		docBuf[i] = 'Y'
	}

	cs := getTxnCommitState(mgr)
	idx := txnKeyShardIndex("ephemeral_col", "ephemeral_doc")
	s := &cs.shards[idx]
	s.mu.Lock()
	defer s.mu.Unlock()

	assertW26ShardInvariantsLocked(t, s, "after ephemeral commit")
	if s.hotCol != "ephemeral_col" {
		t.Fatalf("hotCol corrupted by caller buffer overwrite: got %q", s.hotCol)
	}
	hotPtr := uintptr(unsafe.Pointer(unsafe.StringData(s.hotCol)))
	if hotPtr >= bufStart && hotPtr < bufEnd {
		t.Fatalf("hotCol points inside caller buffer [%#x, %#x): ptr=%#x", bufStart, bufEnd, hotPtr)
	}
	for col, entry := range s.keyVerByCol {
		m := entry.m
		colPtr := uintptr(unsafe.Pointer(unsafe.StringData(col)))
		if colPtr >= bufStart && colPtr < bufEnd {
			t.Fatalf("keyVerByCol key %q points inside caller buffer [%#x, %#x): ptr=%#x", col, bufStart, bufEnd, colPtr)
		}
		for docID := range m {
			docPtr := uintptr(unsafe.Pointer(unsafe.StringData(docID)))
			if docPtr >= docBufStart && docPtr < docBufEnd {
				t.Fatalf("docID %q points inside caller buffer [%#x, %#x): ptr=%#x", docID, docBufStart, docBufEnd, docPtr)
			}
		}
	}
	if ver, ok := s.getKeyVerLocked(txnKeyID{collection: "ephemeral_col", docID: "ephemeral_doc"}); !ok || ver != seq2 {
		t.Fatalf("getKeyVerLocked=(%d, %v), want (%d, true)", ver, ok, seq2)
	}

	mgr.unregisterActiveTxn(observer)
	mgr.activeTxnCount.Add(-1)
}

func TestW26_KeyVerMultiColHardEvictAndReset(t *testing.T) {
	mgr := &CollectionManager{}
	mgr.txnSeq.Store(1)
	defer mgr.resetTxnVersionTrackingLocked()

	oldTx := &Transaction{
		manager:     mgr,
		startSeq:    1,
		collections: map[string]*txnCollectionState{},
	}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(oldTx, oldTx.startSeq)

	// Commit writes across 3 collections into the same shard.
	cols := []string{"c0", "c1", "c2"}
	const perCol = 4
	targetShard := 0
	txCols := make(map[string]*txnCollectionState, len(cols))
	for _, col := range cols {
		writes := make(map[string]txnStagedWrite, perCol)
		for i := 0; len(writes) < perCol; i++ {
			k := fmt.Sprintf("%s-k-%d", col, i)
			if txnKeyShardIndex(col, k) == targetShard {
				writes[k] = txnStagedWrite{op: txnOpPut, docID: []byte(k)}
			}
		}
		txCols[col] = &txnCollectionState{name: col, hasWrites: true, writes: writes}
	}

	writer := &Transaction{
		manager:     mgr,
		startSeq:    1,
		collections: txCols,
	}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(writer, writer.startSeq)
	seq2 := mgr.txnSeq.Add(1)
	writer.recordCommittedKeysLocked(seq2)
	mgr.unregisterActiveTxn(writer)
	mgr.activeTxnCount.Add(-1)

	cs := getTxnCommitState(mgr)
	s := &cs.shards[targetShard]
	func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		assertW26ShardInvariantsLocked(t, s, "multi-col commit")
		wantTotal := len(cols) * perCol
		if s.entryCount != wantTotal || cs.totalKeyVer.Load() != int64(wantTotal) {
			t.Fatalf("entryCount=%d totalKeyVer=%d, want %d", s.entryCount, cs.totalKeyVer.Load(), wantTotal)
		}
		s.peakEntries = txnKeyVerShardMaxEntries + 1
	}()

	// cs.reset() must nil keyVerByCol when peakEntries > txnKeyVerShardMaxEntries.
	cs.reset()
	s.mu.Lock()
	if s.keyVerByCol != nil || s.hotCol != "" || s.hotMap != nil || s.entryCount != 0 {
		s.mu.Unlock()
		t.Fatalf("after reset: keyVerByColNil=%v hotCol=%q hotNil=%v entryCount=%d",
			s.keyVerByCol == nil, s.hotCol, s.hotMap == nil, s.entryCount)
	}
	s.mu.Unlock()
	if cs.totalKeyVer.Load() != 0 {
		t.Fatalf("totalKeyVer after reset=%d, want 0", cs.totalKeyVer.Load())
	}

	mgr.unregisterActiveTxn(oldTx)
	mgr.activeTxnCount.Add(-1)
}

func TestW26_IncrementalPruneMultiColLiveExceedsBudget(t *testing.T) {
	cs := &txnCommitShardTable{}
	s := &cs.shards[0]
	liveN := txnKeyVerIncrementalPruneMaxEntries + 64
	const staleN = 8
	s.mu.Lock()
	for i := 0; i < liveN; i++ {
		s.setKeyVerLocked(txnKeyID{collection: "live_col", docID: fmt.Sprintf("live-%d", i)}, 100)
	}
	for i := 0; i < staleN; i++ {
		s.setKeyVerLocked(txnKeyID{collection: "stale_col", docID: fmt.Sprintf("stale-%d", i)}, 5)
	}
	s.setMinVerLocked(5)
	s.mu.Unlock()
	cs.dirtyMask.Store(1)
	cs.totalKeyVer.Store(int64(liveN + staleN))
	// Ensure totalKeyVer crosses incremental prune threshold.
	if cs.totalKeyVer.Load() < txnKeyVerIncrementalPruneThreshold {
		cs.totalKeyVer.Store(txnKeyVerIncrementalPruneThreshold + int64(liveN+staleN))
	}

	reclaimed := 0
	for i := 0; i < 4; i++ {
		reclaimed += cs.pruneStaleIncremental(0, 10)
	}
	if reclaimed != staleN {
		t.Fatalf("reclaimed=%d, want %d (stale collection starved behind live collection)", reclaimed, staleN)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	assertW26ShardInvariantsLocked(t, s, "after partial multi-col prune")
	if s.pruneScannedSeq != 10 {
		t.Fatalf("pruneScannedSeq=%d, want 10 after repeated empty partial scans", s.pruneScannedSeq)
	}
	if _, ok := s.keyVerByCol["stale_col"]; ok {
		t.Fatalf("stale_col should have been removed after reclaiming all stale entries")
	}
	if len(s.freeColMaps) != 0 {
		t.Fatalf("freeColMaps len=%d, want 0 (prune must not pool drained maps)", len(s.freeColMaps))
	}
	if s.entryCount != liveN {
		t.Fatalf("entryCount=%d, want %d", s.entryCount, liveN)
	}
}

func TestW26_SmallShardResetRecyclesColMaps(t *testing.T) {
	cs := &txnCommitShardTable{}
	s := &cs.shards[0]
	s.mu.Lock()
	for i := 0; i < txnMaxFreeColMaps+2; i++ {
		s.setKeyVerLocked(txnKeyID{collection: fmt.Sprintf("c-%d", i), docID: "k"}, uint64(i+1))
	}
	s.mu.Unlock()
	cs.dirtyMask.Store(1)
	cs.totalKeyVer.Store(int64(txnMaxFreeColMaps + 2))

	cs.reset()
	s.mu.Lock()
	if got := len(s.freeColMaps); got != txnMaxFreeColMaps {
		s.mu.Unlock()
		t.Fatalf("freeColMaps len=%d, want %d after small reset", got, txnMaxFreeColMaps)
	}
	if len(s.keyVerByCol) != 0 || s.hotCol != "" || s.hotMap != nil || s.entryCount != 0 {
		s.mu.Unlock()
		t.Fatalf("small reset did not clear keyVerByCol/hot state")
	}
	// Next write should pop from freeColMaps.
	s.setKeyVerLocked(txnKeyID{collection: "reused", docID: "k"}, 99)
	if got := len(s.freeColMaps); got != txnMaxFreeColMaps-1 {
		s.mu.Unlock()
		t.Fatalf("freeColMaps len=%d after reuse, want %d", got, txnMaxFreeColMaps-1)
	}
	s.peakEntries = txnKeyVerShardMaxEntries + 1
	s.mu.Unlock()
	cs.dirtyMask.Store(1)

	cs.reset()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.freeColMaps != nil || s.keyVerByCol != nil {
		t.Fatalf("oversized reset must drop freeColMaps and keyVerByCol")
	}
}

func TestW26_OversizedPruneReleasesFreeColMaps(t *testing.T) {
	cs := &txnCommitShardTable{}
	s := &cs.shards[0]
	s.mu.Lock()
	s.setKeyVerLocked(txnKeyID{collection: "burst_col", docID: "k"}, 5)
	s.setMinVerLocked(5)
	s.peakEntries = txnKeyVerShardMaxEntries + 1
	// Seed freeColMaps as if an earlier collection emptied before peak grew.
	s.freeColMaps = []map[string]uint32{make(map[string]uint32)}
	s.mu.Unlock()
	cs.dirtyMask.Store(1)
	cs.totalKeyVer.Store(txnKeyVerIncrementalPruneThreshold + 1)

	if reclaimed := cs.pruneStaleIncremental(0, 10); reclaimed != 1 {
		t.Fatalf("reclaimed=%d, want 1", reclaimed)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.freeColMaps != nil || s.keyVerByCol != nil || s.peakEntries != 0 {
		t.Fatalf("oversized prune left freeColMaps=%v keyVerByCol=%v peakEntries=%d",
			s.freeColMaps != nil, s.keyVerByCol != nil, s.peakEntries)
	}
}

func BenchmarkW26_KeyVerAlternatingCols(b *testing.B) {
	s := &txnKeyVerShard{}
	cols := [2]string{"orders", "accounts"}
	s.setKeyVerLocked(txnKeyID{collection: cols[0], docID: "k"}, 1)
	s.setKeyVerLocked(txnKeyID{collection: cols[1], docID: "k"}, 2)
	b.ReportAllocs()
	b.ResetTimer()
	var sum uint64
	for i := 0; i < b.N; i++ {
		m := s.ensureKeyVerMapLocked(cols[i&1])
		sum += s.keyVers[m["k"]]
	}
	w26BenchVerSink = sum
}

var w26BenchSink int
var w26BenchVerSink uint64

func BenchmarkW26_TxnKeyShardIndex(b *testing.B) {
	const nKeys = 1024
	const col = "orders"
	keys := make([]string, nKeys)
	for i := range keys {
		keys[i] = fmt.Sprintf("order-%012d", i)
	}
	b.ReportAllocs()
	b.ResetTimer()
	var sum int
	for i := 0; i < b.N; i++ {
		sum += txnKeyShardIndex(col, keys[i&(nKeys-1)])
	}
	w26BenchSink = sum
}

func BenchmarkW26_KeyVerLookup(b *testing.B) {
	const nKeys = 256
	const col = "orders"
	s := &txnKeyVerShard{}
	keys := make([]string, nKeys)
	for i := range keys {
		keys[i] = fmt.Sprintf("order-%012d", i)
		s.setKeyVerLocked(txnKeyID{collection: col, docID: keys[i]}, uint64(i+1))
	}
	// Add a second collection so multi-col outer map exists while col stays hot.
	s.setKeyVerLocked(txnKeyID{collection: "accounts", docID: "a-0"}, 999)
	// Warm col back into hotCol/hotMap.
	s.setKeyVerLocked(txnKeyID{collection: col, docID: keys[0]}, 1)

	b.ReportAllocs()
	b.ResetTimer()
	var sum uint64
	for i := 0; i < b.N; i++ {
		if ver, ok := s.getKeyVerLocked(txnKeyID{collection: col, docID: keys[i&(nKeys-1)]}); ok {
			sum += ver
		}
	}
	w26BenchVerSink = sum
}
