package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	treedb "treedb.dev"
	"treedb.dev/internal/commitlog"
)

func TestW35_ForEachWriteWithBaseline(t *testing.T) {
	// Empty table invokes callback zero times.
	var empty txnStagedTable
	empty.ensure(4, nil, nil, nil)
	calls := 0
	empty.forEachWriteWithBaseline(func(string, txnStagedWrite, txnSnapBaseline, bool) bool {
		calls++
		return true
	})
	if calls != 0 {
		t.Fatalf("empty table calls=%d, want 0", calls)
	}

	// Test both linear mode (<=4 entries) and hashed mode (>4 entries).
	for _, totalKeys := range []int{3, 12} {
		t.Run(fmt.Sprintf("keys_%d", totalKeys), func(t *testing.T) {
			var tbl txnStagedTable
			tbl.ensure(totalKeys, nil, nil, nil)

			for i := 0; i < totalKeys; i++ {
				key := fmt.Sprintf("k_%02d", i)
				w := txnStagedWrite{
					op:       txnOpPut,
					docID:    []byte(key),
					document: []byte(fmt.Sprintf(`{"v":%d}`, i)),
				}
				b := txnSnapBaseline{
					baseSeq: uint64(100 + i),
					existed: i%2 == 0,
					doc:     []byte(fmt.Sprintf(`{"old":%d}`, i)),
				}
				switch i % 3 {
				case 0:
					// write-only
					if _, _, err := tbl.setWriteString(key, w); err != nil {
						t.Fatalf("setWriteString(%s): %v", key, err)
					}
				case 1:
					// baseline-only
					if _, err := tbl.captureBaselineString(key, b); err != nil {
						t.Fatalf("captureBaselineString(%s): %v", key, err)
					}
				case 2:
					// write + baseline
					if _, _, err := tbl.setWriteAndBaselineBytes([]byte(key), w, b, true); err != nil {
						t.Fatalf("setWriteAndBaselineBytes(%s): %v", key, err)
					}
				}
			}

			type gotRec struct {
				key         string
				doc         string
				hasBaseline bool
				baseSeq     uint64
				existed     bool
				oldDoc      string
			}
			var want, got []gotRec
			tbl.forEachWrite(func(k string, w txnStagedWrite) bool {
				b, hb := tbl.getBaselineString(k)
				want = append(want, gotRec{
					key:         k,
					doc:         string(w.document),
					hasBaseline: hb,
					baseSeq:     b.baseSeq,
					existed:     b.existed,
					oldDoc:      string(b.doc),
				})
				return true
			})
			tbl.forEachWriteWithBaseline(func(k string, w txnStagedWrite, b txnSnapBaseline, hb bool) bool {
				got = append(got, gotRec{
					key:         k,
					doc:         string(w.document),
					hasBaseline: hb,
					baseSeq:     b.baseSeq,
					existed:     b.existed,
					oldDoc:      string(b.doc),
				})
				return true
			})
			if len(got) == 0 || len(got) != len(want) {
				t.Fatalf("len(got)=%d len(want)=%d", len(got), len(want))
			}
			for i := range want {
				if got[i] != want[i] {
					t.Fatalf("idx %d: got=%+v want=%+v", i, got[i], want[i])
				}
			}

			// Early stop must visit exact same prefix and halt immediately.
			if len(want) >= 2 {
				stopAt := 1
				var prefix []string
				tbl.forEachWriteWithBaseline(func(k string, _ txnStagedWrite, _ txnSnapBaseline, _ bool) bool {
					prefix = append(prefix, k)
					return len(prefix) < stopAt
				})
				if len(prefix) != stopAt || prefix[0] != want[0].key {
					t.Fatalf("early stop prefix=%v, want [%s]", prefix, want[0].key)
				}
			}
		})
	}
}

func TestW35_RebaseEntryIdxsLookupAndPoolReuse(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	pubDB, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, dir))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = pubDB.Close() }()
	db, err := pubDB.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	const colName = "w35_rebase_idxs"
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    colName,
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	// Seed 10 documents.
	seedTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction(seed): %v", err)
	}
	for i := 0; i < 10; i++ {
		id := []byte(fmt.Sprintf("k%02d", i))
		doc := []byte(fmt.Sprintf(`{"id":"k%02d","v":%d}`, i, i))
		if _, err := seedTx.Insert(colName, id, doc); err != nil {
			t.Fatalf("seed Insert(%s): %v", id, err)
		}
	}
	if err := seedTx.Commit(ctx); err != nil {
		t.Fatalf("Commit(seed): %v", err)
	}

	bumpDoc := func(live []byte) ([]byte, bool, error) {
		var m map[string]any
		if err := json.Unmarshal(live, &m); err != nil {
			return nil, false, err
		}
		v := int(m["v"].(float64))
		m["v"] = v + 100
		out, err := json.Marshal(m)
		return out, true, err
	}
	noopDoc := func([]byte) ([]byte, bool, error) {
		return nil, false, nil
	}

	// 1. Unsorted staging order mixing plain replaces, changed rebases, and noop rebases.
	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction(1): %v", err)
	}
	order := []int{7, 2, 9, 0, 5, 3, 8, 1, 6, 4}
	for _, i := range order {
		id := []byte(fmt.Sprintf("k%02d", i))
		switch {
		case i == 2 || i == 5 || i == 8:
			if matched, changed, err := tx.StageReadCommittedRebase(colName, id, bumpDoc); err != nil || !matched || !changed {
				t.Fatalf("StageReadCommittedRebase(%s): matched=%v changed=%v err=%v", id, matched, changed, err)
			}
		case i == 4:
			if matched, changed, err := tx.StageReadCommittedRebase(colName, id, noopDoc); err != nil || !matched || changed {
				t.Fatalf("StageReadCommittedRebase noop(%s): matched=%v changed=%v err=%v", id, matched, changed, err)
			}
		default:
			doc := []byte(fmt.Sprintf(`{"id":"k%02d","v":%d}`, i, i+1000))
			if ok, err := tx.Replace(colName, id, doc); err != nil || !ok {
				t.Fatalf("Replace(%s): ok=%v err=%v", id, ok, err)
			}
		}
	}

	prep := tx.prepareNativeCommitLocked()
	if len(prep.batches) != 1 {
		releaseNativeCommitPrep(prep)
		_ = tx.Abort()
		t.Fatalf("batches=%d, want 1", len(prep.batches))
	}
	b := &prep.batches[0]
	if len(b.rebaseKeys) != 4 || len(b.rebaseEntryIdxs) != len(b.rebaseKeys) {
		releaseNativeCommitPrep(prep)
		_ = tx.Abort()
		t.Fatalf("rebaseKeys=%v rebaseEntryIdxs=%v, want len 4 each", b.rebaseKeys, b.rebaseEntryIdxs)
	}
	st := tx.lookupColLocked(colName)
	for rIdx, rk := range b.rebaseKeys {
		eIdx := int(b.rebaseEntryIdxs[rIdx])
		if eIdx < 0 || eIdx >= len(st.staged.entries) || !st.staged.entries[eIdx].hasWrite || st.staged.keyString(eIdx) != rk {
			releaseNativeCommitPrep(prep)
			_ = tx.Abort()
			t.Fatalf("rebaseEntryIdxs[%d]=%d did not match rk=%q", rIdx, eIdx, rk)
		}
	}

	// Corrupt rebaseEntryIdxs to verify the key-mismatch / bounds fallback path
	// produces byte-identical merged replaceIDs/replaceDocs via commitNativeLocked.
	b.rebaseEntryIdxs[0] = -1
	b.rebaseEntryIdxs[1] = int32(len(st.staged.entries) + 5)
	if len(b.rebaseEntryIdxs) > 2 {
		// Point to a different valid write entry (key mismatch).
		for eIdx := range st.staged.entries {
			if st.staged.entries[eIdx].hasWrite && st.staged.keyString(eIdx) != b.rebaseKeys[2] {
				b.rebaseEntryIdxs[2] = int32(eIdx)
				break
			}
		}
	}
	b.rebaseEntryIdxs = b.rebaseEntryIdxs[:len(b.rebaseKeys)-1] // shorter slice fallback

	cs := tx.getCommitState()
	guards := txnCommitGuards{
		tx:      tx,
		manager: mgr,
		cs:      cs,
	}
	var recorded bool
	mgr.txnCommitMu.Lock()
	cs.commitSerialized.Store(true)
	guards.commitMuLocked = true
	tx.mu.Lock()
	guards.txMuLocked = true
	_, commitErr := tx.commitNativeLocked(ctx, false, false, prep, &guards, &recorded, nil, nil, false, false, nil, nil, nil)
	guards.unlockCommitMu()
	guards.unlockTxMu()
	releaseNativeCommitPrep(prep)
	_ = tx.Abort()
	if commitErr != nil {
		t.Fatalf("commitNativeLocked with fallback: %v", commitErr)
	}

	// Verify every document's committed value matches expected merged output.
	readTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted, ReadOnly: true})
	if err != nil {
		t.Fatalf("BeginTransaction(read): %v", err)
	}
	defer func() { _ = readTx.Abort() }()
	for i := 0; i < 10; i++ {
		id := []byte(fmt.Sprintf("k%02d", i))
		raw, err := readTx.Get(colName, id)
		if err != nil {
			t.Fatalf("Get(%s): %v", id, err)
		}
		var got map[string]any
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("Unmarshal(%s): %v", id, err)
		}
		wantV := i + 1000
		if i == 2 || i == 5 || i == 8 {
			wantV = i + 100
		} else if i == 4 {
			wantV = i
		}
		if int(got["v"].(float64)) != wantV {
			t.Fatalf("key %s: v=%v, want %d", id, got["v"], wantV)
		}
	}

	// 2. Pooled prep reuse with nRebases == 0 resets rebaseEntryIdxs to len 0.
	prep2 := getNativeCommitPrep()
	prep2.batches = append(prep2.batches[:0], txnNativeColBatch{
		colName:         "old",
		rebaseKeys:      []string{"stale"},
		rebaseEntryIdxs: []int32{42},
	})
	releaseNativeCommitPrep(prep2)

	tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction(2): %v", err)
	}
	if ok, err := tx2.Replace(colName, []byte("k00"), []byte(`{"id":"k00","v":2000}`)); err != nil || !ok {
		t.Fatalf("Replace(k00): ok=%v err=%v", ok, err)
	}
	tx2.mu.Lock()
	prepReused := tx2.prepareNativeCommitLocked()
	tx2.mu.Unlock()
	if len(prepReused.batches) != 1 {
		releaseNativeCommitPrep(prepReused)
		_ = tx2.Abort()
		t.Fatalf("reused prep batches=%d, want 1", len(prepReused.batches))
	}
	if len(prepReused.batches[0].rebaseEntryIdxs) != 0 {
		got := prepReused.batches[0].rebaseEntryIdxs
		releaseNativeCommitPrep(prepReused)
		_ = tx2.Abort()
		t.Fatalf("reused prep with 0 rebases has rebaseEntryIdxs=%v, want empty", got)
	}
	releaseNativeCommitPrep(prepReused)
	_ = tx2.Abort()

	// 3. Oversized rebaseEntryIdxs (> txnNativeCommitPrepPoolMaxCap) is dropped.
	prepBig := getNativeCommitPrep()
	prepBig.batches = append(prepBig.batches[:0], txnNativeColBatch{
		rebaseEntryIdxs: make([]int32, 4, txnNativeCommitPrepPoolMaxCap+1),
	})
	releaseNativeCommitPrep(prepBig)
	if len(prepBig.batches) != 0 {
		t.Fatalf("expected prepBig.batches reset to len 0, got %d", len(prepBig.batches))
	}
	if cap(prepBig.batches) > 0 && prepBig.batches[:1][0].rebaseEntryIdxs != nil {
		t.Fatalf("expected oversized rebaseEntryIdxs dropped to nil, got cap=%d", cap(prepBig.batches[:1][0].rebaseEntryIdxs))
	}
}

func TestW35_MultiCollectionSkipWALCompressGuard(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	pubDB, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, dir))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = pubDB.Close() }()
	db, err := pubDB.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	const colRebase = "w35_col_a"
	const colPlain = "w35_col_b"
	for _, name := range []string{colRebase, colPlain} {
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    name,
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection(%s): %v", name, err)
		}
	}

	padding := strings.Repeat("compressible-w35-guard-payload-", 48)
	seedTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction(seed): %v", err)
	}
	for i := 0; i < 16; i++ {
		id := []byte(fmt.Sprintf("d%02d", i))
		doc := []byte(fmt.Sprintf(`{"id":%d,"v":0,"pad":"%s"}`, i, padding))
		if _, err := seedTx.Insert(colRebase, id, doc); err != nil {
			t.Fatalf("seed colRebase: %v", err)
		}
		if _, err := seedTx.Insert(colPlain, id, doc); err != nil {
			t.Fatalf("seed colPlain: %v", err)
		}
	}
	if err := seedTx.Commit(ctx); err != nil {
		t.Fatalf("Commit(seed): %v", err)
	}

	makeRebaseFn := func(targetV int) TxnReadCommittedRebaseFunc {
		return func(live []byte) ([]byte, bool, error) {
			var m map[string]any
			if err := json.Unmarshal(live, &m); err != nil {
				return nil, false, err
			}
			m["v"] = targetV
			out, err := json.Marshal(m)
			return out, true, err
		}
	}

	// Keep a second transaction active so m.activeTxnCount.Load() > 1.
	bystander, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction(bystander): %v", err)
	}
	defer func() { _ = bystander.Abort() }()

	// Case 1: multi-collection commit where col0 (colRebase) is wave-rebasable
	// and col1 (colPlain) has only non-rebasable updates.
	// col0 MUST skip WAL compression; col1 MUST keep WAL compression (decision delta == 1).
	beforeMulti := db.CommandWALDecisionStats().Total
	txMulti, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction(multi): %v", err)
	}
	for i := 0; i < 16; i++ {
		id := []byte(fmt.Sprintf("d%02d", i))
		if matched, changed, err := txMulti.StageReadCommittedRebase(colRebase, id, makeRebaseFn(1)); err != nil || !matched || !changed {
			t.Fatalf("StageReadCommittedRebase(%s): matched=%v changed=%v err=%v", id, matched, changed, err)
		}
		plainDoc := []byte(fmt.Sprintf(`{"id":%d,"v":1,"pad":"%s"}`, i, padding))
		if ok, err := txMulti.Replace(colPlain, id, plainDoc); err != nil || !ok {
			t.Fatalf("Replace colPlain(%s): ok=%v err=%v", id, ok, err)
		}
	}
	if err := txMulti.Commit(ctx); err != nil {
		t.Fatalf("Commit(multi): %v", err)
	}
	afterMulti := db.CommandWALDecisionStats().Total
	if delta := afterMulti - beforeMulti; delta != 1 {
		t.Fatalf("multi-collection WAL decision delta=%d, want 1 (colRebase skipped, colPlain compressed)", delta)
	}

	// Case 2: single-collection wave-rebasable commit with activeTxnCount > 1
	// skips WAL compression (decision delta == 0).
	beforeSkip := db.CommandWALDecisionStats().Total
	txSkip, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction(skip): %v", err)
	}
	for i := 0; i < 16; i++ {
		id := []byte(fmt.Sprintf("d%02d", i))
		if matched, changed, err := txSkip.StageReadCommittedRebase(colRebase, id, makeRebaseFn(2)); err != nil || !matched || !changed {
			t.Fatalf("StageReadCommittedRebase skip(%s): matched=%v changed=%v err=%v", id, matched, changed, err)
		}
	}
	if err := txSkip.Commit(ctx); err != nil {
		t.Fatalf("Commit(skip): %v", err)
	}
	afterSkip := db.CommandWALDecisionStats().Total
	if delta := afterSkip - beforeSkip; delta != 0 {
		t.Fatalf("contended wave-rebase WAL decision delta=%d, want 0", delta)
	}

	// Case 3: uncontended commit (activeTxnCount == 1) keeps WAL compression (delta == 1).
	if err := bystander.Abort(); err != nil {
		t.Fatalf("Abort(bystander): %v", err)
	}
	beforeSolo := db.CommandWALDecisionStats().Total
	txSolo, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction(solo): %v", err)
	}
	for i := 0; i < 16; i++ {
		id := []byte(fmt.Sprintf("d%02d", i))
		if matched, changed, err := txSolo.StageReadCommittedRebase(colRebase, id, makeRebaseFn(3)); err != nil || !matched || !changed {
			t.Fatalf("StageReadCommittedRebase solo(%s): matched=%v changed=%v err=%v", id, matched, changed, err)
		}
	}
	if err := txSolo.Commit(ctx); err != nil {
		t.Fatalf("Commit(solo): %v", err)
	}
	afterSolo := db.CommandWALDecisionStats().Total
	if delta := afterSolo - beforeSolo; delta != 1 {
		t.Fatalf("uncontended wave-rebase WAL decision delta=%d, want 1", delta)
	}
}

func TestW35_StaggeredShardTraversalAndInFlightRebaseInternRace(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	pubDB, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, dir))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = pubDB.Close() }()
	db, err := pubDB.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	const colName = "w35_stagger"
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    colName,
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	// Pick keys across distinct shards to exercise staggered single-shard loops
	// and Step 2's ascending multi-shard read-validation lock simultaneously.
	keys := w29PickDistinctShardKeys(t, colName, 8)
	seedTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction(seed): %v", err)
	}
	for _, k := range keys {
		if _, err := seedTx.Insert(colName, []byte(k), []byte(`{"n":0}`)); err != nil {
			t.Fatalf("seed Insert(%s): %v", k, err)
		}
	}
	if err := seedTx.Commit(ctx); err != nil {
		t.Fatalf("Commit(seed): %v", err)
	}

	incFn := func(live []byte) ([]byte, bool, error) {
		var m map[string]any
		if err := json.Unmarshal(live, &m); err != nil {
			return nil, false, err
		}
		m["n"] = int(m["n"].(float64)) + 1
		out, err := json.Marshal(m)
		return out, true, err
	}

	const workers = 16
	const iters = 4
	done := make(chan error, workers+2)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for iter := 0; iter < iters; iter++ {
				tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if err != nil {
					done <- fmt.Errorf("worker %d iter %d begin: %w", id, iter, err)
					return
				}
				// Touch overlapping multi-shard keys in varied order.
				for j := 0; j < 4; j++ {
					k := keys[(id+j)%len(keys)]
					if matched, changed, err := tx.StageReadCommittedRebase(colName, []byte(k), incFn); err != nil || !matched || !changed {
						_ = tx.Abort()
						done <- fmt.Errorf("worker %d iter %d stage: matched=%v changed=%v err=%w", id, iter, matched, changed, err)
						return
					}
				}
				if err := tx.Commit(ctx); err != nil {
					_ = tx.Abort()
					done <- fmt.Errorf("worker %d iter %d commit: %w", id, iter, err)
					return
				}
			}
		}(w)
	}

	// Concurrent read-validation writers hitting commitNativeLocked Step 2
	// (ascending cs.lockShardMask) while workers run staggered Steps 1, 3, and finishInFlight.
	stopReaders := make(chan struct{})
	var rwg sync.WaitGroup
	for r := 0; r < 2; r++ {
		rwg.Add(1)
		go func(id int) {
			defer rwg.Done()
			for {
				select {
				case <-stopReaders:
					return
				default:
				}
				tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationRepeatableRead})
				if err != nil {
					done <- fmt.Errorf("reader %d begin: %w", id, err)
					return
				}
				for _, k := range keys[:4] {
					if _, err := tx.Get(colName, []byte(k)); err != nil {
						_ = tx.Abort()
						done <- fmt.Errorf("reader %d get: %w", id, err)
						return
					}
				}
				// Write a disjoint key so commitNativeLocked executes Step 2.
				writeKey := []byte(fmt.Sprintf("rr_disjoint_%d", id))
				if _, err := tx.Insert(colName, writeKey, []byte(`{"n":1}`)); err != nil {
					_, _ = tx.Replace(colName, writeKey, []byte(`{"n":1}`))
				}
				_ = tx.Commit(ctx) // conflict is expected under concurrent updates
			}
		}(r)
	}

	waitDone := make(chan struct{})
	go func() {
		wg.Wait()
		close(stopReaders)
		rwg.Wait()
		close(waitDone)
	}()

	select {
	case <-waitDone:
	case <-time.After(30 * time.Second):
		t.Fatal("timed out waiting for concurrent staggered shard traversal (possible deadlock)")
	}
	close(done)
	for err := range done {
		if err != nil {
			t.Fatal(err)
		}
	}

	w29AssertNoInFlightLeaks(t, mgr, 0)

	// Each key is updated by exactly (workers * 4 / len(keys)) * iters = 32 transactions.
	readTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted, ReadOnly: true})
	if err != nil {
		t.Fatalf("BeginTransaction(read): %v", err)
	}
	defer func() { _ = readTx.Abort() }()
	wantPerKey := workers * 4 * iters / len(keys)
	for _, k := range keys {
		raw, err := readTx.Get(colName, []byte(k))
		if err != nil {
			t.Fatalf("Get(%s): %v", k, err)
		}
		var m map[string]any
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatalf("Unmarshal(%s): %v", k, err)
		}
		if got := int(m["n"].(float64)); got != wantPerKey {
			t.Fatalf("key %s: n=%d, want %d", k, got, wantPerKey)
		}
	}

	// Verify internDocIDLocked immutability for inFlightRebase keys even after
	// caller's backing buffer is overwritten and s.resetEmptyKeyVerBackingLocked() runs.
	var s txnKeyVerShard
	s.mu.Lock()
	srcBuf := []byte("doc-intern-short-key")
	srcKey := unsafe.String(unsafe.SliceData(srcBuf), len(srcBuf))
	interned := s.internDocIDLocked(srcKey)
	s.inFlightRebase.incOrInsert(colName, interned)
	// Simulate pooled txnStagedTable reset overwriting caller keyArena bytes.
	copy(srcBuf, "XXXXXXXXXXXXXXXXXXXX")
	s.resetEmptyKeyVerBackingLocked()
	entry := s.inFlightRebase.get(colName, "doc-intern-short-key")
	if entry == nil {
		s.mu.Unlock()
		t.Fatal("inFlightRebase interned key was corrupted by caller mutation or resetEmptyKeyVerBackingLocked")
	}
	if popped := s.inFlightRebase.decOrDelete(colName, "doc-intern-short-key"); popped != nil {
		releaseTxnRebaseInFlightEntry(popped)
	}

	// Long key (> txnKeyVerShardKeySlabMaxKeySize) falls back to strings.Clone.
	longSrc := bytes.Repeat([]byte("a"), txnKeyVerShardKeySlabMaxKeySize+17)
	longWant := string(longSrc)
	longInterned := s.internDocIDLocked(unsafe.String(unsafe.SliceData(longSrc), len(longSrc)))
	longSrc[0] = 'Z'
	s.mu.Unlock()
	if longInterned != longWant {
		t.Fatalf("long interned key mutated: got len=%d first=%q, want first=%q", len(longInterned), longInterned[:1], longWant[:1])
	}
}

func TestW35_NativeCommitPrepResetHookState(t *testing.T) {
	prep := getNativeCommitPrep()
	defer releaseNativeCommitPrep(prep)

	// 1. Within cap: slices/map cleared and retained (zero leakage).
	prep.hookMergedIDs = append(prep.hookMergedIDs, []byte("id1"), []byte("id2"))
	prep.hookMergedDocs = append(prep.hookMergedDocs, []byte("doc1"), []byte("doc2"))
	prep.hookWaveRebase = append(prep.hookWaveRebase, nativeWaveRebaseEntry{key: []byte("k1"), stagedDoc: []byte("d1")})
	prep.hookDirtyRebaseKeys = map[txnKeyID]struct{}{
		{collection: "c", docID: "k1"}: {},
	}
	savedIDs := prep.hookMergedIDs
	savedDocs := prep.hookMergedDocs
	savedWave := prep.hookWaveRebase

	prep.resetHookState()
	if len(prep.hookMergedIDs) != 0 || cap(prep.hookMergedIDs) == 0 {
		t.Fatalf("hookMergedIDs len=%d cap=%d, want len=0 cap>0", len(prep.hookMergedIDs), cap(prep.hookMergedIDs))
	}
	if len(prep.hookMergedDocs) != 0 || cap(prep.hookMergedDocs) == 0 {
		t.Fatalf("hookMergedDocs len=%d cap=%d, want len=0 cap>0", len(prep.hookMergedDocs), cap(prep.hookMergedDocs))
	}
	if len(prep.hookWaveRebase) != 0 || cap(prep.hookWaveRebase) == 0 {
		t.Fatalf("hookWaveRebase len=%d cap=%d, want len=0 cap>0", len(prep.hookWaveRebase), cap(prep.hookWaveRebase))
	}
	if prep.hookDirtyRebaseKeys == nil || len(prep.hookDirtyRebaseKeys) != 0 {
		t.Fatalf("hookDirtyRebaseKeys=%v, want non-nil empty map", prep.hookDirtyRebaseKeys)
	}
	if savedIDs[0] != nil || savedDocs[0] != nil || savedWave[0].key != nil || savedWave[0].stagedDoc != nil {
		t.Fatalf("expected backing elements cleared to prevent reference leaks")
	}

	// 2. Beyond txnNativeCommitPrepPoolMaxCap: dropped to nil.
	overCap := txnNativeCommitPrepPoolMaxCap + 1
	prep.hookMergedIDs = make([][]byte, 1, overCap)
	prep.hookMergedDocs = make([][]byte, 1, overCap)
	prep.hookWaveRebase = make([]nativeWaveRebaseEntry, 1, overCap)
	bigDirty := make(map[txnKeyID]struct{}, overCap)
	for i := 0; i < overCap; i++ {
		bigDirty[txnKeyID{collection: "c", docID: fmt.Sprintf("k%d", i)}] = struct{}{}
	}
	prep.hookDirtyRebaseKeys = bigDirty

	prep.resetHookState()
	if prep.hookMergedIDs != nil || prep.hookMergedDocs != nil || prep.hookWaveRebase != nil || prep.hookDirtyRebaseKeys != nil {
		t.Fatalf("expected oversized hook scratch dropped to nil: ids=%v docs=%v wave=%v dirty=%v",
			prep.hookMergedIDs != nil, prep.hookMergedDocs != nil, prep.hookWaveRebase != nil, prep.hookDirtyRebaseKeys != nil)
	}
}

func TestW35_SkipWALCompressFallsBackWhenRawExceedsCompositeLimit(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	pubDB, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, dir))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = pubDB.Close() }()
	db, err := pubDB.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	const colSingle = "w35_big_single"
	const colA = "w35_big_multi_a"
	const colB = "w35_big_multi_b"
	for _, name := range []string{colSingle, colA, colB} {
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    name,
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection(%s): %v", name, err)
		}
	}

	// Seed 64 docs x ~13.5 KiB (~864 KiB raw > 768 KiB composite limit,
	// ZSTD compresses to a few KiB) in colSingle, and 32 docs each (~432 KiB
	// raw per collection, ~864 KiB combined > 768 KiB limit) in colA/colB.
	pad := strings.Repeat("compressible-oversized-wave-payload-", 380) // ~13.68 KiB
	seedCol := func(colName string, n int) {
		for start := 0; start < n; start += 16 {
			tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				t.Fatalf("BeginTransaction(seed %s): %v", colName, err)
			}
			for i := start; i < start+16 && i < n; i++ {
				id := []byte(fmt.Sprintf("big_%03d", i))
				doc := []byte(fmt.Sprintf(`{"id":%d,"v":0,"pad":"%s"}`, i, pad))
				if _, err := tx.Insert(colName, id, doc); err != nil {
					t.Fatalf("Insert(%s/%s): %v", colName, id, err)
				}
			}
			if err := tx.Commit(ctx); err != nil {
				t.Fatalf("Commit(seed %s): %v", colName, err)
			}
		}
	}
	seedCol(colSingle, 64)
	seedCol(colA, 32)
	seedCol(colB, 32)

	// Sanity check raw size really exceeds MaxCompositeMutationPayloadBytesV1.
	if rawSingle := 64 * (8 + 7 + len(pad) + 25); rawSingle <= commitlog.MaxCompositeMutationPayloadBytesV1 {
		t.Fatalf("test setup error: rawSingle=%d <= limit=%d", rawSingle, commitlog.MaxCompositeMutationPayloadBytesV1)
	}

	makeRebase := func(targetV int) TxnReadCommittedRebaseFunc {
		return func(live []byte) ([]byte, bool, error) {
			var m map[string]any
			if err := json.Unmarshal(live, &m); err != nil {
				return nil, false, err
			}
			m["v"] = targetV
			out, err := json.Marshal(m)
			return out, true, err
		}
	}

	// Keep a bystander transaction active so m.activeTxnCount.Load() > 1.
	bystander, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction(bystander): %v", err)
	}
	defer func() { _ = bystander.Abort() }()

	// Case 1: single collection raw > 768 KiB must fall back to compressed WAL encoding.
	beforeSingle := db.CommandWALDecisionStats().Total
	txSingle, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction(single): %v", err)
	}
	for i := 0; i < 64; i++ {
		id := []byte(fmt.Sprintf("big_%03d", i))
		if matched, changed, err := txSingle.StageReadCommittedRebase(colSingle, id, makeRebase(7)); err != nil || !matched || !changed {
			t.Fatalf("StageReadCommittedRebase(%s): matched=%v changed=%v err=%v", id, matched, changed, err)
		}
	}
	if err := txSingle.Commit(ctx); err != nil {
		t.Fatalf("Commit(single raw > 768 KiB with activeTxnCount>1) failed: %v", err)
	}
	if delta := db.CommandWALDecisionStats().Total - beforeSingle; delta != 1 {
		t.Fatalf("single oversized wave-rebase WAL decision delta=%d, want 1 (compression preserved)", delta)
	}

	// Verify all 64 docs updated.
	rtx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted, ReadOnly: true})
	if err != nil {
		t.Fatalf("BeginTransaction(read): %v", err)
	}
	for i := 0; i < 64; i++ {
		raw, err := rtx.Get(colSingle, []byte(fmt.Sprintf("big_%03d", i)))
		if err != nil {
			_ = rtx.Abort()
			t.Fatalf("Get(big_%03d): %v", i, err)
		}
		var m map[string]any
		if err := json.Unmarshal(raw, &m); err != nil {
			_ = rtx.Abort()
			t.Fatalf("Unmarshal(big_%03d): %v", i, err)
		}
		if got := int(m["v"].(float64)); got != 7 {
			_ = rtx.Abort()
			t.Fatalf("big_%03d: v=%d, want 7", i, got)
		}
	}
	_ = rtx.Abort()

	// Case 2: multi-collection combined raw > 768 KiB (each col ~432 KiB < 768 KiB alone).
	beforeMulti := db.CommandWALDecisionStats().Total
	txMulti, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction(multi): %v", err)
	}
	for i := 0; i < 32; i++ {
		id := []byte(fmt.Sprintf("big_%03d", i))
		if matched, changed, err := txMulti.StageReadCommittedRebase(colA, id, makeRebase(9)); err != nil || !matched || !changed {
			t.Fatalf("StageReadCommittedRebase(colA/%s): matched=%v changed=%v err=%v", id, matched, changed, err)
		}
		plainDoc := []byte(fmt.Sprintf(`{"id":%d,"v":9,"pad":"%s"}`, i, pad))
		if ok, err := txMulti.Replace(colB, id, plainDoc); err != nil || !ok {
			t.Fatalf("Replace(colB/%s): ok=%v err=%v", id, ok, err)
		}
	}
	if err := txMulti.Commit(ctx); err != nil {
		t.Fatalf("Commit(multi raw > 768 KiB with activeTxnCount>1) failed: %v", err)
	}
	if delta := db.CommandWALDecisionStats().Total - beforeMulti; delta != 2 {
		t.Fatalf("multi oversized wave-rebase WAL decision delta=%d, want 2 (both collections compressed)", delta)
	}
}

func TestW35_MixedOrdinaryAndRebaseOppositeShardsNoLivelock(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	pubDB, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, dir))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = pubDB.Close() }()
	db, err := pubDB.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	const colName = "w35_mixed_order"
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    colName,
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	keys := w29PickDistinctShardKeys(t, colName, 2)
	kLow, kHigh := keys[0], keys[1]
	if txnKeyShardIndex(colName, kLow) >= txnKeyShardIndex(colName, kHigh) {
		t.Fatalf("expected distinct ascending shards: %s=%d %s=%d", kLow, txnKeyShardIndex(colName, kLow), kHigh, txnKeyShardIndex(colName, kHigh))
	}

	seedTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction(seed): %v", err)
	}
	for _, k := range keys {
		if _, err := seedTx.Insert(colName, []byte(k), []byte(`{"n":0}`)); err != nil {
			t.Fatalf("seed Insert(%s): %v", k, err)
		}
	}
	if err := seedTx.Commit(ctx); err != nil {
		t.Fatalf("Commit(seed): %v", err)
	}

	incFn := func(live []byte) ([]byte, bool, error) {
		var m map[string]any
		if err := json.Unmarshal(live, &m); err != nil {
			return nil, false, err
		}
		m["n"] = int(m["n"].(float64)) + 1
		out, err := json.Marshal(m)
		return out, true, err
	}

	const iters = 25
	const maxRetries = 200
	runWorker := func(ordKey, rebaseKey string, tag int) error {
		for iter := 0; iter < iters; iter++ {
			committed := false
			for attempt := 0; attempt < maxRetries; attempt++ {
				tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if err != nil {
					return fmt.Errorf("worker %d iter %d begin: %w", tag, iter, err)
				}
				ordDoc := []byte(fmt.Sprintf(`{"n":%d}`, tag*1000+iter))
				if ok, err := tx.Replace(colName, []byte(ordKey), ordDoc); err != nil || !ok {
					_ = tx.Abort()
					return fmt.Errorf("worker %d iter %d replace: ok=%v err=%w", tag, iter, ok, err)
				}
				if matched, changed, err := tx.StageReadCommittedRebase(colName, []byte(rebaseKey), incFn); err != nil || !matched || !changed {
					_ = tx.Abort()
					return fmt.Errorf("worker %d iter %d rebase: matched=%v changed=%v err=%w", tag, iter, matched, changed, err)
				}
				err = tx.Commit(ctx)
				if err == nil {
					committed = true
					break
				}
				_ = tx.Abort()
				if !errors.Is(err, ErrTxnConflict) {
					return fmt.Errorf("worker %d iter %d commit: %w", tag, iter, err)
				}
				// On slower durable-commit platforms (e.g. Windows), a peer's
				// durable Commit holding the conflicting row lock can take
				// several milliseconds while a conflicting Commit returns
				// ErrTxnConflict in microseconds. Yield and apply a brief
				// tag-staggered pause every 4th conflict so retries do not
				// exhaust the budget before the peer finishes a commit and
				// workers break lockstep.
				runtime.Gosched()
				if (attempt+1)%4 == 0 {
					time.Sleep(time.Duration(tag) * time.Millisecond)
				}
			}
			if !committed {
				return fmt.Errorf("worker %d iter %d failed to commit after %d retries (possible livelock)", tag, iter, maxRetries)
			}
		}
		return nil
	}

	errCh := make(chan error, 2)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		errCh <- runWorker(kLow, kHigh, 1)
	}()
	go func() {
		defer wg.Done()
		errCh <- runWorker(kHigh, kLow, 2)
	}()

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("timed out waiting for mixed ordinary/rebase opposite-shard workers")
	}
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatal(err)
		}
	}
	w29AssertNoInFlightLeaks(t, mgr, 0)
}
