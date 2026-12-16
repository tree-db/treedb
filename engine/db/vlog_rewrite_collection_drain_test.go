package db

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"treedb.dev/internal/iterator"
)

func TestValueLogRewriteCollectionRoot_DrainsDurablePublishMuBeforeCapturingBase(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer closeNoErr(t, db)

	oldPtr := appendPointersInNewSegment(t, dir, 0, 1, 610_000, 1, func(int) []byte {
		return []byte("old collection drain value")
	})[0]
	newValue := []byte("new collection drain value")
	newPtr := appendPointersInNewSegment(t, dir, 0, 2, 610_001, 1, func(int) []byte {
		return newValue
	})[0]
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	_, rootIDs, err := db.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{{
		BaseRoot:      0,
		Iter:          mustFrozenSystemPointerMemtable(t, "doc/p", oldPtr).NewIterator(nil, nil),
		StoragePolicy: OrderedRootStoragePagerLeaves,
	}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		if len(rootIDs) != 1 {
			return nil, fmt.Errorf("rootIDs=%d want 1", len(rootIDs))
		}
		return mustFrozenRawMemtable(t,
			maintenanceTestCollectionRootKey, encodeMaintenanceRootID(rootIDs[0]),
		).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("publish collection root: %v", err)
	}
	state := db.State()
	if state == nil {
		t.Fatal("expected db state")
	}
	target := &collectionRewriteRootState{
		descriptorKey: append([]byte(nil), maintenanceTestCollectionRootKey...),
		rootID:        rootIDs[0],
		systemRoot:    state.SystemRootPageID,
	}

	// Pause a real predecessor commit after it releases writeMu while still
	// holding durablePublishMu to install CommitSeq = base+1.
	predReleased := make(chan struct{})
	releasePred := make(chan struct{})
	var predOnce sync.Once
	db.testAfterFinalizeRootSerializationReleaseHook = func() {
		predOnce.Do(func() {
			close(predReleased)
			<-releasePred
		})
	}

	predErr := make(chan error, 1)
	go func() {
		_, _, _, _, _, err := db.applySystemOpsDirectWithCommitSeqGuard(
			[]SystemKVOp{{Key: []byte("sys/pred-collection"), Value: []byte("pred-ok")}},
			false, false, 0, 0, nil, nil, false,
		)
		predErr <- err
	}()

	select {
	case <-predReleased:
	case err := <-predErr:
		t.Fatalf("predecessor commit exited before releasing writeMu: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("predecessor commit did not release writeMu")
	}

	rewriteErr := make(chan error, 1)
	go func() {
		rewriteErr <- db.applyRewriteSwapBatchToCollectionRoot(target, []rewriteSwap{
			{key: []byte("doc/p"), oldPtr: oldPtr, newPtr: newPtr},
		}, false)
	}()

	// Give applyRewriteSwapBatchToCollectionRoot time to acquire writeMu and
	// either block on durablePublishMu (fixed) or read stale baseSeq (buggy).
	time.Sleep(30 * time.Millisecond)
	close(releasePred)

	if err := <-predErr; err != nil {
		t.Fatalf("predecessor commit failed: %v", err)
	}
	if err := <-rewriteErr; err != nil {
		t.Fatalf("applyRewriteSwapBatchToCollectionRoot failed instead of draining durablePublishMu: %v (stale=%v)",
			err, errors.Is(err, errDurableRootCandidateStale))
	}
	if got := readCollectionRootValue(t, db, maintenanceTestCollectionRootKey, []byte("doc/p")); !bytes.Equal(got, newValue) {
		t.Fatalf("post-swap collection value=%q want %q", got, newValue)
	}
	snap := db.AcquireSnapshot()
	if snap == nil {
		t.Fatal("snapshot is nil")
	}
	snapState, ok := snap.StateToken()
	if !ok {
		_ = snap.Close()
		t.Fatal("snapshot state unavailable")
	}
	entry, err := snap.GetEntryAtRoot(snapState.SystemRootPageID, []byte("sys/pred-collection"))
	_ = snap.Close()
	if err != nil || string(entry.Value) != "pred-ok" {
		t.Fatalf("sys/pred-collection=%q err=%v want pred-ok", string(entry.Value), err)
	}
}

func TestValueLogRewriteSystemRoot_DrainsDurablePublishMuBeforeCapturingBase(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer closeNoErr(t, db)

	oldPtr := appendPointersInNewSegment(t, dir, 0, 1, 611_000, 1, func(int) []byte {
		return []byte("old system drain value")
	})[0]
	newValue := []byte("new system drain value")
	newPtr := appendPointersInNewSegment(t, dir, 0, 2, 611_001, 1, func(int) []byte {
		return newValue
	})[0]
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	if _, _, err := db.PublishOrderedRootGroup(mustFrozenSystemPointerMemtable(t, "sys/p", oldPtr).NewIterator(nil, nil), nil); err != nil {
		t.Fatalf("publish system pointer: %v", err)
	}

	predReleased := make(chan struct{})
	releasePred := make(chan struct{})
	var predOnce sync.Once
	db.testAfterFinalizeRootSerializationReleaseHook = func() {
		predOnce.Do(func() {
			close(predReleased)
			<-releasePred
		})
	}

	predErr := make(chan error, 1)
	go func() {
		_, _, _, _, _, err := db.applySystemOpsDirectWithCommitSeqGuard(
			[]SystemKVOp{{Key: []byte("sys/pred-system"), Value: []byte("pred-sys-ok")}},
			false, false, 0, 0, nil, nil, false,
		)
		predErr <- err
	}()

	select {
	case <-predReleased:
	case err := <-predErr:
		t.Fatalf("predecessor commit exited before releasing writeMu: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("predecessor commit did not release writeMu")
	}

	rewriteErr := make(chan error, 1)
	go func() {
		rewriteErr <- db.applyRewriteSwapBatchToSystemRoot([]rewriteSwap{
			{key: []byte("sys/p"), oldPtr: oldPtr, newPtr: newPtr},
		}, false)
	}()

	time.Sleep(30 * time.Millisecond)
	close(releasePred)

	if err := <-predErr; err != nil {
		t.Fatalf("predecessor commit failed: %v", err)
	}
	if err := <-rewriteErr; err != nil {
		t.Fatalf("applyRewriteSwapBatchToSystemRoot failed instead of draining durablePublishMu: %v (stale=%v)",
			err, errors.Is(err, errDurableRootCandidateStale))
	}
	snap := db.AcquireSnapshot()
	if snap == nil {
		t.Fatal("snapshot is nil")
	}
	state, ok := snap.StateToken()
	if !ok {
		_ = snap.Close()
		t.Fatal("snapshot state unavailable")
	}
	entry, err := snap.GetEntryAtRoot(state.SystemRootPageID, []byte("sys/p"))
	val, valErr := snap.GetAtRoot(state.SystemRootPageID, []byte("sys/p"))
	predEntry, predEntryErr := snap.GetEntryAtRoot(state.SystemRootPageID, []byte("sys/pred-system"))
	_ = snap.Close()
	if err != nil || entry.ValuePtr != newPtr {
		t.Fatalf("sys/p ptr=%+v err=%v want %+v", entry.ValuePtr, err, newPtr)
	}
	if valErr != nil || !bytes.Equal(val, newValue) {
		t.Fatalf("sys/p=%q err=%v want %q", string(val), valErr, string(newValue))
	}
	if predEntryErr != nil || string(predEntry.Value) != "pred-sys-ok" {
		t.Fatalf("sys/pred-system=%q err=%v want pred-sys-ok", string(predEntry.Value), predEntryErr)
	}
}
