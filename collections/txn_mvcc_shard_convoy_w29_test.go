package collections

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func w29PickDistinctShardKeys(t *testing.T, colName string, count int) []string {
	t.Helper()
	if count <= 0 || count > txnKeyVerShards {
		t.Fatalf("invalid shard key count %d", count)
	}
	byShard := make(map[int]string, count)
	for i := 0; len(byShard) < count && i < 100000; i++ {
		k := fmt.Sprintf("w29_k_%05d", i)
		s := txnKeyShardIndex(colName, k)
		if _, exists := byShard[s]; !exists {
			byShard[s] = k
		}
	}
	if len(byShard) < count {
		t.Fatalf("failed to find %d distinct shards (found %d)", count, len(byShard))
	}
	out := make([]string, 0, count)
	for s := 0; s < txnKeyVerShards && len(out) < count; s++ {
		if k, ok := byShard[s]; ok {
			out = append(out, k)
		}
	}
	return out
}

func w29AssertNoInFlightLeaks(t *testing.T, m *CollectionManager, wantInFlightCount int64) {
	t.Helper()
	cs := getTxnCommitState(m)
	if got := cs.inFlightCount.Load(); got != wantInFlightCount {
		t.Fatalf("inFlightCount = %d, want %d", got, wantInFlightCount)
	}
	for i := range cs.shards {
		s := &cs.shards[i]
		s.mu.Lock()
		inFlightLen := len(s.inFlight)
		rebaseLen := len(s.inFlightRebase)
		s.mu.Unlock()
		if inFlightLen != 0 || rebaseLen != 0 {
			t.Fatalf("shard %d leaked in-flight entries: inFlight=%d inFlightRebase=%d", i, inFlightLen, rebaseLen)
		}
	}
}

func w29WaitForShardInFlightAbsent(t *testing.T, m *CollectionManager, colName, docKey string, timeout time.Duration) {
	t.Helper()
	cs := getTxnCommitState(m)
	k := txnKeyID{collection: colName, docID: docKey}
	s := &cs.shards[txnKeyShardIndex(colName, docKey)]
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		_, inF := s.inFlight[k]
		_, inR := s.inFlightRebase[k]
		s.mu.Unlock()
		if !inF && !inR {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for shard in-flight entry %s/%s to clear", colName, docKey)
}

func w29InjectKeyVer(m *CollectionManager, colName, docKey string, ver uint64) {
	cs := getTxnCommitState(m)
	idx := txnKeyShardIndex(colName, docKey)
	s := &cs.shards[idx]
	s.mu.Lock()
	kv := s.ensureKeyVerMapLocked(colName)
	if slot, ok := kv[docKey]; ok {
		if ver > s.keyVers[slot] {
			s.keyVers[slot] = ver
		}
	} else {
		slot := uint32(len(s.keyVers))
		s.keyVers = append(s.keyVers, ver)
		kv[docKey] = slot
		s.entryCount++
		if ver > 0 && (s.minVer == 0 || ver < s.minVer) {
			s.setMinVerLocked(ver)
		}
		if s.entryCount > s.peakEntries {
			s.peakEntries = s.entryCount
		}
		cs.totalKeyVer.Add(1)
	}
	cs.markShardDirty(idx)
	s.mu.Unlock()
}

func TestShardConvoyW29_PartialReserveUnwindAndWaiterWakeup(t *testing.T) {
	ctx := context.Background()
	const colName = "acct_w29_unwind"
	keys := w29PickDistinctShardKeys(t, colName, 3)
	kLow, kMid, kHigh := keys[0], keys[1], keys[2]
	if !(txnKeyShardIndex(colName, kLow) < txnKeyShardIndex(colName, kMid) &&
		txnKeyShardIndex(colName, kMid) < txnKeyShardIndex(colName, kHigh)) {
		t.Fatalf("keys not strictly ascending by shard")
	}

	t.Run("ExclusiveAndSharedRebaseUnwindOnConflict", func(t *testing.T) {
		_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), colName, true)
		for _, k := range keys {
			if _, err := col.Insert([]byte(k), []byte(`{"balance":100}`)); err != nil {
				t.Fatalf("seed %s: %v", k, err)
			}
		}

		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin tx: %v", err)
		}
		if ok, err := tx.Replace(colName, []byte(kLow), []byte(`{"balance":101}`)); err != nil || !ok {
			_ = tx.Abort()
			t.Fatalf("replace kLow: ok=%v err=%v", ok, err)
		}
		if m, chg, err := tx.StageReadCommittedRebase(colName, []byte(kMid), rebaseAddDelta(5, 0, nil)); err != nil || !m || !chg {
			_ = tx.Abort()
			t.Fatalf("rebase kMid: m=%v chg=%v err=%v", m, chg, err)
		}
		if ok, err := tx.Replace(colName, []byte(kHigh), []byte(`{"balance":102}`)); err != nil || !ok {
			_ = tx.Abort()
			t.Fatalf("replace kHigh: ok=%v err=%v", ok, err)
		}

		// Force a Step 1 conflict on kHigh AFTER kLow (exclusive) and kMid
		// (shared rebase) have already been reserved in earlier shards.
		w29InjectKeyVer(mgr, colName, kHigh, mgr.txnSeq.Load()+10)

		err = tx.Commit(ctx)
		if !errors.Is(err, ErrTxnConflict) {
			t.Fatalf("Commit err = %v, want ErrTxnConflict", err)
		}
		w29AssertNoInFlightLeaks(t, mgr, 0)
		// Verify tx's inFlightSlot was closed AFTER unwinding shards.
		select {
		case <-tx.inFlightSlot.waitCh():
		default:
			t.Fatal("expected tx.inFlightSlot to be closed after Step 1 unwind")
		}
	})

	t.Run("PartialReserveUnwindWakesWaitingRebaseImmediately", func(t *testing.T) {
		_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), colName, true)
		for _, k := range keys {
			if _, err := col.Insert([]byte(k), []byte(`{"balance":50}`)); err != nil {
				t.Fatalf("seed %s: %v", k, err)
			}
		}

		// Park txA on kHigh while it also touches kLow (exclusive write) and
		// kMid (shared rebase) on lower-numbered shards.
		blocker := &txnInFlightSlot{}
		highKey := txnKeyID{collection: colName, docID: kHigh}
		w29InjectInFlight := func() { w6c4TxnInjectInFlightSlot(mgr, highKey, blocker) }
		w29InjectInFlight()
		removedBlocker := false
		defer func() {
			if !removedBlocker {
				w6c4TxnRemoveInFlightSlot(mgr, highKey, blocker)
			}
		}()

		txA, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin txA: %v", err)
		}
		if ok, err := txA.Replace(colName, []byte(kLow), []byte(`{"balance":60}`)); err != nil || !ok {
			_ = txA.Abort()
			t.Fatalf("txA replace kLow: ok=%v err=%v", ok, err)
		}
		if m, chg, err := txA.StageReadCommittedRebase(colName, []byte(kMid), rebaseAddDelta(3, 0, nil)); err != nil || !m || !chg {
			_ = txA.Abort()
			t.Fatalf("txA rebase kMid: m=%v chg=%v err=%v", m, chg, err)
		}
		if m, chg, err := txA.StageReadCommittedRebase(colName, []byte(kHigh), rebaseAddDelta(7, 0, nil)); err != nil || !m || !chg {
			_ = txA.Abort()
			t.Fatalf("txA rebase kHigh: m=%v chg=%v err=%v", m, chg, err)
		}

		txADone := make(chan error, 1)
		go func() {
			txADone <- txA.Commit(ctx)
		}()

		// Wait until txA has hit blocker on kHigh (blocker.ch lazily allocated
		// by waitCh()), unwound kLow/kMid, and dropped inFlightCount back to 1
		// (just blocker).
		cs := getTxnCommitState(mgr)
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			blocker.mu.Lock()
			waiting := blocker.ch != nil
			blocker.mu.Unlock()
			if waiting && cs.inFlightCount.Load() == 1 {
				break
			}
			time.Sleep(time.Millisecond)
		}
		blocker.mu.Lock()
		waiting := blocker.ch != nil
		blocker.mu.Unlock()
		if !waiting {
			t.Fatal("txA never blocked on kHigh blocker slot")
		}
		w29WaitForShardInFlightAbsent(t, mgr, colName, kLow, 2*time.Second)
		w29WaitForShardInFlightAbsent(t, mgr, colName, kMid, 2*time.Second)
		if got := cs.inFlightCount.Load(); got != 1 {
			t.Fatalf("while txA parked on blocker, inFlightCount = %d, want 1", got)
		}

		// A concurrent rebase txB on kMid (and exclusive read/write on kLow)
		// must NOT block behind txA's unwound partial reservation.
		txB, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin txB: %v", err)
		}
		if m, chg, err := txB.StageReadCommittedRebase(colName, []byte(kMid), rebaseAddDelta(10, 0, nil)); err != nil || !m || !chg {
			_ = txB.Abort()
			t.Fatalf("txB rebase kMid: m=%v chg=%v err=%v", m, chg, err)
		}
		txBDone := make(chan error, 1)
		go func() {
			txBDone <- txB.Commit(ctx)
		}()
		select {
		case err := <-txBDone:
			if err != nil {
				t.Fatalf("txB commit failed while txA parked: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("txB blocked behind unwound txA reservation on kMid")
		}

		// Release blocker -> txA wakes immediately and completes (either commits
		// with rebased kMid or conflicts cleanly without leaking state).
		w6c4TxnRemoveInFlightSlot(mgr, highKey, blocker)
		removedBlocker = true
		select {
		case err := <-txADone:
			if err != nil {
				t.Fatalf("txA commit after blocker release: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("txA did not wake and finish after blocker release")
		}

		w29AssertNoInFlightLeaks(t, mgr, 0)
		if got := mustGetRebaseBalance(t, col, kLow); got != 60 {
			t.Fatalf("kLow balance = %d, want 60", got)
		}
		if got := mustGetRebaseBalance(t, col, kMid); got != 63 {
			t.Fatalf("kMid balance = %d, want 63 (50+10+3)", got)
		}
		if got := mustGetRebaseBalance(t, col, kHigh); got != 57 {
			t.Fatalf("kHigh balance = %d, want 57", got)
		}
	})

	t.Run("NoopRebaseKeyClearsInFlightWithoutRecordingKeyVer", func(t *testing.T) {
		_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), colName, true)
		if _, err := col.Insert([]byte(kLow), []byte(`{"balance":25}`)); err != nil {
			t.Fatalf("seed %s: %v", kLow, err)
		}

		// Hold an active reader so finishInFlight executes recordKeys=true.
		reader, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin reader: %v", err)
		}
		defer func() { _ = reader.Abort() }()

		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin tx: %v", err)
		}
		noopFn := func(liveDoc []byte) ([]byte, bool, error) {
			return nil, false, nil
		}
		if m, chg, err := tx.StageReadCommittedRebase(colName, []byte(kLow), noopFn); err != nil || !m || chg {
			_ = tx.Abort()
			t.Fatalf("noop rebase: m=%v chg=%v err=%v", m, chg, err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit noop rebase: %v", err)
		}
		w29AssertNoInFlightLeaks(t, mgr, 0)
		if w6c4TxnKeyVerHas(mgr, txnKeyID{collection: colName, docID: kLow}) {
			t.Fatalf("noop rebase key %s should not be recorded in keyVer", kLow)
		}
	})
}

func TestShardConvoyW29_ConcurrentDisjointAndSharedRebaseRace(t *testing.T) {
	ctx := context.Background()
	const colName = "acct_w29_race"
	_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), colName, true)

	const (
		disjointWorkers = 8
		rebaseWorkers   = 8
		rounds          = 15
		keysPerDisjoint = 4
		hotKeyCount     = 4
		keysPerRebase   = 2
	)

	allKeys := w29PickDistinctShardKeys(t, colName, 64)
	hotKeys := allKeys[:hotKeyCount]
	for _, k := range hotKeys {
		if _, err := col.Insert([]byte(k), []byte(`{"balance":0}`)); err != nil {
			t.Fatalf("seed hot %s: %v", k, err)
		}
	}
	disjointKeys := make([][]string, disjointWorkers)
	for w := 0; w < disjointWorkers; w++ {
		disjointKeys[w] = make([]string, keysPerDisjoint)
		for i := 0; i < keysPerDisjoint; i++ {
			k := fmt.Sprintf("dw_%02d_k_%d_%s", w, i, allKeys[(w*keysPerDisjoint+i)%len(allKeys)])
			disjointKeys[w][i] = k
			if _, err := col.Insert([]byte(k), []byte(`{"balance":0}`)); err != nil {
				t.Fatalf("seed disjoint %s: %v", k, err)
			}
		}
	}
	workerRebaseKeys := make([][]string, rebaseWorkers)
	for w := 0; w < rebaseWorkers; w++ {
		workerRebaseKeys[w] = make([]string, keysPerRebase)
		for i := 0; i < keysPerRebase; i++ {
			k := fmt.Sprintf("rw_%02d_k_%d", w, i)
			workerRebaseKeys[w][i] = k
			if _, err := col.Insert([]byte(k), []byte(`{"balance":0}`)); err != nil {
				t.Fatalf("seed rebase %s: %v", k, err)
			}
		}
	}

	stopReaders := make(chan struct{})
	var readerWG sync.WaitGroup
	readerWG.Add(1)
	go func() {
		defer readerWG.Done()
		for {
			select {
			case <-stopReaders:
				return
			default:
			}
			rtx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				return
			}
			_, _ = rtx.Get(colName, []byte(hotKeys[0]))
			time.Sleep(time.Millisecond)
			_ = rtx.Abort()
		}
	}()

	var wg sync.WaitGroup
	errCh := make(chan error, disjointWorkers+rebaseWorkers)

	for w := 0; w < disjointWorkers; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			for r := 1; r <= rounds; r++ {
				tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if err != nil {
					errCh <- fmt.Errorf("disjoint w=%d r=%d begin: %w", w, r, err)
					return
				}
				doc := []byte(fmt.Sprintf(`{"balance":%d}`, r))
				for _, k := range disjointKeys[w] {
					if ok, err := tx.Replace(colName, []byte(k), doc); err != nil || !ok {
						_ = tx.Abort()
						errCh <- fmt.Errorf("disjoint w=%d r=%d replace %s: ok=%v err=%w", w, r, k, ok, err)
						return
					}
				}
				if err := tx.Commit(ctx); err != nil {
					errCh <- fmt.Errorf("disjoint w=%d r=%d commit: %w", w, r, err)
					return
				}
			}
		}()
	}

	for w := 0; w < rebaseWorkers; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			for r := 0; r < rounds; r++ {
				for attempt := 0; ; attempt++ {
					tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
					if err != nil {
						errCh <- fmt.Errorf("rebase w=%d r=%d begin: %w", w, r, err)
						return
					}
					okAll := true
					for _, k := range hotKeys {
						if m, chg, err := tx.StageReadCommittedRebase(colName, []byte(k), rebaseAddDelta(1, 0, nil)); err != nil || !m || !chg {
							_ = tx.Abort()
							if errors.Is(err, ErrTxnConflict) && attempt < 50 {
								okAll = false
								break
							}
							errCh <- fmt.Errorf("rebase w=%d r=%d hot %s: m=%v chg=%v err=%w", w, r, k, m, chg, err)
							return
						}
					}
					if !okAll {
						continue
					}
					for _, k := range workerRebaseKeys[w] {
						if m, chg, err := tx.StageReadCommittedRebase(colName, []byte(k), rebaseAddDelta(2, 0, nil)); err != nil || !m || !chg {
							_ = tx.Abort()
							errCh <- fmt.Errorf("rebase w=%d r=%d local %s: m=%v chg=%v err=%w", w, r, k, m, chg, err)
							return
						}
					}
					err = tx.Commit(ctx)
					if err == nil {
						break
					}
					if errors.Is(err, ErrTxnConflict) && attempt < 50 {
						continue
					}
					errCh <- fmt.Errorf("rebase w=%d r=%d commit: %w", w, r, err)
					return
				}
			}
		}()
	}

	wg.Wait()
	close(stopReaders)
	readerWG.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	w29AssertNoInFlightLeaks(t, mgr, 0)
	wantHot := int64(rebaseWorkers * rounds)
	for _, k := range hotKeys {
		if got := mustGetRebaseBalance(t, col, k); got != wantHot {
			t.Fatalf("hot key %s balance = %d, want %d", k, got, wantHot)
		}
	}
	for w := 0; w < disjointWorkers; w++ {
		for _, k := range disjointKeys[w] {
			if got := mustGetRebaseBalance(t, col, k); got != rounds {
				t.Fatalf("disjoint key %s balance = %d, want %d", k, got, rounds)
			}
		}
	}
	for w := 0; w < rebaseWorkers; w++ {
		for _, k := range workerRebaseKeys[w] {
			if got := mustGetRebaseBalance(t, col, k); got != rounds*2 {
				t.Fatalf("worker rebase key %s balance = %d, want %d", k, got, rounds*2)
			}
		}
	}
}

func TestShardConvoyW29_GlobalKeyVerCapEvictionUnderOneShardFinish(t *testing.T) {
	ctx := context.Background()
	const colName = "acct_w29_cap"

	t.Run("LivePinnedHardEvictionLocalAndCrossShard", func(t *testing.T) {
		_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), colName, true)
		keys := w29PickDistinctShardKeys(t, colName, 8)
		for _, k := range keys {
			if _, err := col.Insert([]byte(k), []byte(`{"balance":1}`)); err != nil {
				t.Fatalf("seed %s: %v", k, err)
			}
		}

		// Hold an active reader so recordKeys=true and live-pinned entries cannot
		// be reclaimed by stale pruning.
		reader, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin reader: %v", err)
		}
		defer func() { _ = reader.Abort() }()
		readerStart := reader.startSeq

		cs := getTxnCommitState(mgr)
		// Seed 4 shards with live-pinned versions (> readerStart) while leaving
		// the other 4 shards empty to exercise both hardEvictShardLocked and
		// hardEvictOtherShard under 1-shard-at-a-time finishInFlight.
		for i := 0; i < 4; i++ {
			dummyKey := fmt.Sprintf("live_pin_%s", keys[i])
			for txnKeyShardIndex(colName, dummyKey) != txnKeyShardIndex(colName, keys[i]) {
				dummyKey += "x"
			}
			w29InjectKeyVer(mgr, colName, dummyKey, readerStart+1)
		}
		cs.totalKeyVer.Store(txnKeyVerHardMaxEntries)

		for iter := 0; iter < 4; iter++ {
			tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				t.Fatalf("iter %d begin: %v", iter, err)
			}
			doc := []byte(fmt.Sprintf(`{"balance":%d}`, iter+2))
			// Include both populated and empty shards in each commit.
			for _, k := range keys {
				if ok, err := tx.Replace(colName, []byte(k), doc); err != nil || !ok {
					_ = tx.Abort()
					t.Fatalf("iter %d replace %s: ok=%v err=%v", iter, k, ok, err)
				}
			}
			if err := tx.Commit(ctx); err != nil {
				t.Fatalf("iter %d commit: %v", iter, err)
			}
			if got := cs.totalKeyVer.Load(); got > txnKeyVerHardMaxEntries {
				t.Fatalf("iter %d totalKeyVer = %d exceeded hard cap %d", iter, got, txnKeyVerHardMaxEntries)
			}
		}

		if got := cs.evictedSeqMax.Load(); got <= readerStart {
			t.Fatalf("expected evictedSeqMax (%d) > readerStart (%d) after hard eviction", got, readerStart)
		}
		w29AssertNoInFlightLeaks(t, mgr, 0)
	})

	t.Run("StaleReclaimAcrossShardsAtGlobalCap", func(t *testing.T) {
		_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), colName, true)
		keys := w29PickDistinctShardKeys(t, colName, 6)
		for _, k := range keys {
			if _, err := col.Insert([]byte(k), []byte(`{"balance":1}`)); err != nil {
				t.Fatalf("seed %s: %v", k, err)
			}
		}

		// Bump seq so readerStart > stale dummy version 1.
		for i := 0; i < 3; i++ {
			if _, err := col.Replace([]byte(keys[0]), []byte(fmt.Sprintf(`{"balance":%d}`, i+2))); err != nil {
				t.Fatalf("bump seq: %v", err)
			}
		}
		reader, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin reader: %v", err)
		}
		defer func() { _ = reader.Abort() }()

		cs := getTxnCommitState(mgr)
		for i := 0; i < len(keys); i++ {
			w29InjectKeyVer(mgr, colName, fmt.Sprintf("stale_pin_%d_%s", i, keys[i]), 1)
		}
		// Set totalKeyVer to exact hard cap so inserting fresh keys forces
		// reclaimStaleAcrossShards under 1-shard-at-a-time locking.
		cs.totalKeyVer.Store(txnKeyVerHardMaxEntries)

		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin tx: %v", err)
		}
		for _, k := range keys {
			if ok, err := tx.Replace(colName, []byte(k), []byte(`{"balance":99}`)); err != nil || !ok {
				_ = tx.Abort()
				t.Fatalf("replace %s: ok=%v err=%v", k, ok, err)
			}
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit: %v", err)
		}
		if got := cs.totalKeyVer.Load(); got > txnKeyVerHardMaxEntries {
			t.Fatalf("totalKeyVer = %d exceeded hard cap %d", got, txnKeyVerHardMaxEntries)
		}
		w29AssertNoInFlightLeaks(t, mgr, 0)
	})
}

func TestShardConvoyW29_Step3BatchedRecheckRefsAndVersion(t *testing.T) {
	ctx := context.Background()
	const colName = "acct_w29_step3"
	keys := w29PickDistinctShardKeys(t, colName, 4)
	kA, kB, kC, kD := keys[0], keys[1], keys[2], keys[3]

	bumpOtherKey := func(t *testing.T, mgr *CollectionManager, val int) {
		t.Helper()
		txD, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin txD: %v", err)
		}
		if ok, err := txD.Replace(colName, []byte(kD), []byte(fmt.Sprintf(`{"balance":%d}`, val))); err != nil || !ok {
			_ = txD.Abort()
			t.Fatalf("replace kD: ok=%v err=%v", ok, err)
		}
		if err := txD.Commit(ctx); err != nil {
			t.Fatalf("commit txD: %v", err)
		}
	}

	t.Run("RefsOneDoesNotSelfConflict", func(t *testing.T) {
		_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), colName, true)
		for _, k := range keys {
			if _, err := col.Insert([]byte(k), []byte(`{"balance":10}`)); err != nil {
				t.Fatalf("seed %s: %v", k, err)
			}
		}

		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin tx: %v", err)
		}
		for _, k := range []string{kA, kB, kC} {
			if m, chg, err := tx.StageReadCommittedRebase(colName, []byte(k), rebaseAddDelta(5, 0, nil)); err != nil || !m || !chg {
				_ = tx.Abort()
				t.Fatalf("stage rebase %s: m=%v chg=%v err=%v", k, m, chg, err)
			}
		}
		// Advance collection documentGeneration via disjoint key kD so colClean
		// is false while nonTxnClean remains true.
		bumpOtherKey(t, mgr, 20)

		resetCommitLiveReadCounters()
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit tx: %v", err)
		}
		if got := txnCommitLiveReadsPerformed.Load(); got != 0 {
			t.Fatalf("refs==1 self-conflicted: liveReadsPerformed = %d, want 0 (skipped=%d)", got, txnCommitLiveReadsSkipped.Load())
		}
		if got := txnCommitLiveReadsSkipped.Load(); got < 3 {
			t.Fatalf("liveReadsSkipped = %d, want >= 3", got)
		}
		for _, k := range []string{kA, kB, kC} {
			if got := mustGetRebaseBalance(t, col, k); got != 15 {
				t.Fatalf("%s balance = %d, want 15", k, got)
			}
		}
		w29AssertNoInFlightLeaks(t, mgr, 0)
	})

	t.Run("RefsGreaterThanOneForcesLiveReadOnlyForContendedKey", func(t *testing.T) {
		_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), colName, true)
		for _, k := range keys {
			if _, err := col.Insert([]byte(k), []byte(`{"balance":10}`)); err != nil {
				t.Fatalf("seed %s: %v", k, err)
			}
		}

		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin tx: %v", err)
		}
		for _, k := range []string{kA, kB, kC} {
			if m, chg, err := tx.StageReadCommittedRebase(colName, []byte(k), rebaseAddDelta(5, 0, nil)); err != nil || !m || !chg {
				_ = tx.Abort()
				t.Fatalf("stage rebase %s: m=%v chg=%v err=%v", k, m, chg, err)
			}
		}
		bumpOtherKey(t, mgr, 30)

		cs := getTxnCommitState(mgr)
		bk := txnKeyID{collection: colName, docID: kB}
		sB := &cs.shards[txnKeyShardIndex(colName, kB)]
		simulatedRefAdded := false
		tx.setBeforeNativeBegin(func() {
			sB.mu.Lock()
			if entry := sB.inFlightRebase[bk]; entry != nil {
				entry.refs++
				simulatedRefAdded = true
			}
			sB.mu.Unlock()
		})

		resetCommitLiveReadCounters()
		err = tx.Commit(ctx)

		// Clean up the simulated extra ref before asserting leaks.
		if simulatedRefAdded {
			var toRelease *txnRebaseInFlightEntry
			sB.mu.Lock()
			if entry := sB.inFlightRebase[bk]; entry != nil {
				entry.refs--
				if entry.refs <= 0 {
					delete(sB.inFlightRebase, bk)
					entry.slot.close()
					toRelease = entry
				}
			}
			sB.mu.Unlock()
			if toRelease != nil {
				releaseTxnRebaseInFlightEntry(toRelease)
			}
		}

		if err != nil {
			t.Fatalf("commit tx: %v", err)
		}
		if !simulatedRefAdded {
			t.Fatal("beforeNativeBegin hook did not find kB in sB.inFlightRebase")
		}
		if got := txnCommitLiveReadsPerformed.Load(); got != 1 {
			t.Fatalf("liveReadsPerformed = %d, want 1 (only kB with refs>1)", got)
		}
		if got := txnCommitLiveReadsSkipped.Load(); got < 2 {
			t.Fatalf("liveReadsSkipped = %d, want >= 2 (kA and kC)", got)
		}
		for _, k := range []string{kA, kB, kC} {
			if got := mustGetRebaseBalance(t, col, k); got != 15 {
				t.Fatalf("%s balance = %d, want 15", k, got)
			}
		}
		w29AssertNoInFlightLeaks(t, mgr, 0)
	})

	t.Run("ConcurrentKeyVerBumpForcesLiveReadAndPreservesUpdate", func(t *testing.T) {
		_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), colName, true)
		for _, k := range keys {
			if _, err := col.Insert([]byte(k), []byte(`{"balance":10}`)); err != nil {
				t.Fatalf("seed %s: %v", k, err)
			}
		}

		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin tx: %v", err)
		}
		for _, k := range []string{kA, kB, kC} {
			if m, chg, err := tx.StageReadCommittedRebase(colName, []byte(k), rebaseAddDelta(5, 0, nil)); err != nil || !m || !chg {
				_ = tx.Abort()
				t.Fatalf("stage rebase %s: m=%v chg=%v err=%v", k, m, chg, err)
			}
		}
		bumpOtherKey(t, mgr, 40)

		var hookErr error
		tx.setBeforeNativeBegin(func() {
			txC, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				hookErr = err
				return
			}
			if m, chg, err := txC.StageReadCommittedRebase(colName, []byte(kC), rebaseAddDelta(100, 0, nil)); err != nil || !m || !chg {
				_ = txC.Abort()
				hookErr = fmt.Errorf("txC rebase kC: m=%v chg=%v err=%w", m, chg, err)
				return
			}
			hookErr = txC.Commit(ctx)
		})

		resetCommitLiveReadCounters()
		err = tx.Commit(ctx)
		if hookErr != nil {
			t.Fatalf("concurrent txC in beforeNativeBegin failed: %v", hookErr)
		}
		if err != nil {
			t.Fatalf("commit tx: %v", err)
		}
		if got := txnCommitLiveReadsPerformed.Load(); got != 1 {
			t.Fatalf("liveReadsPerformed = %d, want 1 (only kC with bumped keyVer)", got)
		}
		if got := txnCommitLiveReadsSkipped.Load(); got < 2 {
			t.Fatalf("liveReadsSkipped = %d, want >= 2 (kA and kB)", got)
		}
		if got := mustGetRebaseBalance(t, col, kA); got != 15 {
			t.Fatalf("kA balance = %d, want 15", got)
		}
		if got := mustGetRebaseBalance(t, col, kB); got != 15 {
			t.Fatalf("kB balance = %d, want 15", got)
		}
		if got := mustGetRebaseBalance(t, col, kC); got != 115 {
			t.Fatalf("kC balance = %d, want 115 (10+100+5)", got)
		}
		w29AssertNoInFlightLeaks(t, mgr, 0)
	})
}
