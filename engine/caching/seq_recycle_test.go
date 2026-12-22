package caching

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/valuelog"
)

func TestCachingDB_SeqRecyclingWrapAndReopen(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{
		Dir:                        dir,
		IndexOuterLeavesInValueLog: true,
	})
	if err != nil {
		t.Fatalf("backend Open: %v", err)
	}
	db, err := Open(dir, backend, Options{
		JournalLanes:               1,
		ValueLogGenerationPolicy:   uint8(backenddb.ValueLogGenerationOff),
		FlushThreshold:             1 << 16,
		ForceValueLogPointers:      true,
		IndexOuterLeavesInValueLog: true,
	})
	if err != nil {
		_ = backend.Close()
		t.Fatalf("caching Open: %v", err)
	}

	// Normal operation stays monotonic below threshold.
	l := &db.lanes[0]
	l.vlogMu.Lock()
	if err := db.rotateValueLogMuHeld(l); err != nil {
		l.vlogMu.Unlock()
		_ = db.Close()
		t.Fatalf("initial rotate: %v", err)
	}
	seq1 := l.vlogSeq
	if err := db.rotateValueLogMuHeld(l); err != nil {
		l.vlogMu.Unlock()
		_ = db.Close()
		t.Fatalf("second rotate: %v", err)
	}
	seq2 := l.vlogSeq
	l.vlogMu.Unlock()
	if seq2 != seq1+1 {
		_ = db.Close()
		t.Fatalf("expected monotonic seq %d -> %d, got %d", seq1, seq1+1, seq2)
	}

	// Lower bounds deterministically: maxSeq=6, threshold=6.
	// seq1=1 (live on disk), seq2=2 (live on disk).
	// Put a placeholder at seq3=3, leave seq4=4 genuinely free, mark seq5=5 hiddenUnpublished,
	// and rotate from fake cur=6 so the recycler must pick seq=4!
	valDir := db.valueLogDirForLane(l)
	if err := os.WriteFile(filepath.Join(valDir, valueLogName(l.id, 3)), nil, 0o600); err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	id5, err := valuelog.EncodeFileID(uint32(l.id), 5)
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	db.valueLogReader.HideUnpublishedSegment(id5)
	defer db.valueLogReader.UnhideUnpublishedSegment(id5)

	db.seqRecycler.SetBounds(6, 6)
	l.vlogMu.Lock()
	l.setVlogSeq(6)
	if err := db.rotateValueLogMuHeld(l); err != nil {
		l.vlogMu.Unlock()
		_ = db.Close()
		t.Fatalf("recycled rotate: %v", err)
	}
	recycledSeq := l.vlogSeq
	l.vlogMu.Unlock()
	if recycledSeq != 4 {
		_ = db.Close()
		t.Fatalf("recycledSeq=%d want 4 (skipping 1,2 live, 3 disk, 5 hidden, 6 cur)", recycledSeq)
	}

	// Write a value into recycled segment seq=4, verify codec-upgrade rotation uses recycler too,
	// and fail closed once all IDs are occupied.
	wantVal := bytes.Repeat([]byte("Z"), 2048)
	if err := db.Set([]byte("wrap-k"), wantVal); err != nil {
		_ = db.Close()
		t.Fatalf("Set: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		_ = db.Close()
		t.Fatalf("Checkpoint: %v", err)
	}

	// Remove placeholder empty file 3 so reopen only sees real segments, then reopen and verify readback.
	_ = os.Remove(filepath.Join(valDir, valueLogName(l.id, 3)))
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	backend2, err := backenddb.Open(backenddb.Options{
		Dir:                        dir,
		IndexOuterLeavesInValueLog: true,
	})
	if err != nil {
		t.Fatalf("backend Reopen: %v", err)
	}
	db2, err := Open(dir, backend2, Options{
		JournalLanes:               1,
		ValueLogGenerationPolicy:   uint8(backenddb.ValueLogGenerationOff),
		FlushThreshold:             1 << 16,
		ForceValueLogPointers:      true,
		IndexOuterLeavesInValueLog: true,
	})
	if err != nil {
		_ = backend2.Close()
		t.Fatalf("caching Reopen: %v", err)
	}
	defer func() { _ = db2.Close() }()

	got, err := db2.Get([]byte("wrap-k"))
	if err != nil {
		t.Fatalf("Get after reopen: %v", err)
	}
	if !bytes.Equal(got, wantVal) {
		t.Fatalf("value mismatch after reopen: len=%d want=%d", len(got), len(wantVal))
	}

	// Verify exhaustion fails closed cleanly when all IDs 1..N are occupied.
	r2 := db2.seqRecycler
	r2.SetBounds(2, 2)
	l2 := &db2.lanes[0]
	for _, s := range []int{1, 2} {
		_ = os.WriteFile(filepath.Join(db2.valueLogDirForLane(l2), valueLogName(l2.id, s)), nil, 0o600)
	}
	l2.vlogMu.Lock()
	l2.setVlogSeq(2)
	err = db2.rotateValueLogMuHeld(l2)
	l2.vlogMu.Unlock()
	if err == nil {
		t.Fatalf("expected exhaustion error when all seqs 1..2 occupied, got nil (seq=%d)", l2.vlogSeq)
	}
	_ = fmt.Sprintf("%v", err)
}

func TestCachingDB_CodecUpgradeRotateWithSingleFreeRecycledID(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("backend Open: %v", err)
	}
	db, err := Open(dir, backend, Options{
		JournalLanes:             1,
		ValueLogGenerationPolicy: uint8(backenddb.ValueLogGenerationOff),
		FlushThreshold:           1 << 16,
		ForceValueLogPointers:    true,
	})
	if err != nil {
		_ = backend.Close()
		t.Fatalf("caching Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	l := &db.lanes[0]
	valDir := db.valueLogDirForLane(l)
	// Occupy 1, 2, 4 on disk and leave ONLY seq=3 free.
	for _, s := range []int{1, 2, 4} {
		if err := os.WriteFile(filepath.Join(valDir, valueLogName(l.id, s)), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	db.seqRecycler.SetBounds(4, 4)
	l.vlogMu.Lock()
	l.setVlogSeq(4)
	err = db.rotateValueLogForCodecUpgradeMuHeld(l)
	gotSeq := l.vlogSeq
	l.vlogMu.Unlock()
	if err != nil {
		t.Fatalf("rotateValueLogForCodecUpgradeMuHeld with 1 free recycled ID failed: %v", err)
	}
	if gotSeq != 3 {
		t.Fatalf("gotSeq=%d want 3", gotSeq)
	}
}

func TestCachingLeafPageLog_ReleasesAndForgetsRecycledSeq(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{
		Dir:                        dir,
		IndexOuterLeavesInValueLog: true,
	})
	if err != nil {
		t.Fatalf("backend Open: %v", err)
	}
	db, err := Open(dir, backend, Options{
		JournalLanes:               1,
		ValueLogGenerationPolicy:   uint8(backenddb.ValueLogGenerationOff),
		IndexOuterLeavesInValueLog: true,
	})
	if err != nil {
		_ = backend.Close()
		t.Fatalf("caching Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	db.seqRecycler.SetBounds(2, 2)
	db.leafLogAppendSeq.Store(2)
	group := &cachingLeafPageLogGroup{db: db}
	laneLog := &cachingLeafPageLog{db: db, lane: &db.leafLog}

	seq, err := group.ReserveLeafPageLogSequence(2)
	if err != nil {
		t.Fatalf("group.ReserveLeafPageLogSequence: %v", err)
	}
	if seq != 1 {
		t.Fatalf("seq=%d want 1", seq)
	}
	// Release via laneLog and verify seq=1 is free again (no leaked in-flight reservation).
	laneLog.ForgetRecycledLeafPageLogSequence(seq)
	laneLog.ReleaseLeafPageLogSequence(seq)

	seq2, err := laneLog.ReserveLeafPageLogSequence(2)
	if err != nil {
		t.Fatalf("laneLog.ReserveLeafPageLogSequence after release: %v", err)
	}
	if seq2 != 1 {
		t.Fatalf("seq2=%d want 1", seq2)
	}
	group.ForgetRecycledLeafPageLogSequence(seq2)
	group.ReleaseLeafPageLogSequence(seq2)
}

func TestCachingDB_NativeRootFastPathGuardPreventsDuplicateBeforeCreate(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("backend Open: %v", err)
	}
	db, err := Open(dir, backend, Options{
		JournalLanes:             1,
		ValueLogGenerationPolicy: uint8(backenddb.ValueLogGenerationHotWarmCold),
		FlushThreshold:           1 << 16,
		ForceValueLogPointers:    true,
	})
	if err != nil {
		_ = backend.Close()
		t.Fatalf("caching Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	db.initNativeRootValueLogAppendLanesWithWidth(2)
	laneID := uint32(db.nativeRootValueLogAppendLanes[0].id)
	valDir := db.valueLogDirForLane(db.nativeRootValueLogAppendLanes[0])
	for _, s := range []int{1, 2} {
		if err := os.WriteFile(filepath.Join(valDir, valueLogName(int(laneID), s)), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	db.seqRecycler.SetBounds(4, 4)
	db.nativeRootValueLogAppendSeq.Store(2)

	seqA, fromA, _, err := db.nextNativeRootValueLogAppendSeqWithRecycle()
	if err != nil || seqA != 3 || !fromA {
		t.Fatalf("writer A got (%d, from=%v, %v), want (3, true, nil)", seqA, fromA, err)
	}
	seqB, fromB, _, err := db.nextNativeRootValueLogAppendSeqWithRecycle()
	if err != nil || seqB != 4 || !fromB {
		t.Fatalf("writer B got (%d, from=%v, %v), want (4, true, nil)", seqB, fromB, err)
	}
	if seqC, _, _, err := db.nextNativeRootValueLogAppendSeqWithRecycle(); err == nil {
		t.Fatalf("writer C unexpectedly reissued seq=%d while 3 and 4 were uncreated in-flight", seqC)
	}
	db.seqRecycler.Release(laneID, uint32(seqA))
	seqC, _, _, err := db.nextNativeRootValueLogAppendSeqWithRecycle()
	if err != nil || seqC != 3 {
		t.Fatalf("writer C after A release got (%d, %v), want (3, nil)", seqC, err)
	}
	db.seqRecycler.Release(laneID, uint32(seqB))
	db.seqRecycler.Release(laneID, uint32(seqC))
}

func TestCachingDB_NativeRootConcurrentClaimAndAdvanceNoSpuriousExhaustion(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("backend Open: %v", err)
	}
	db, err := Open(dir, backend, Options{
		JournalLanes:             1,
		ValueLogGenerationPolicy: uint8(backenddb.ValueLogGenerationHotWarmCold),
		FlushThreshold:           1 << 16,
		ForceValueLogPointers:    true,
	})
	if err != nil {
		_ = backend.Close()
		t.Fatalf("caching Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	db.initNativeRootValueLogAppendLanesWithWidth(2)
	laneID := uint32(db.nativeRootValueLogAppendLanes[0].id)
	const total = 64
	db.seqRecycler.SetBounds(total, total)
	db.nativeRootValueLogAppendSeq.Store(0)

	const workers = 8
	const perWorker = total / workers
	seqs := make(chan int, total)
	errs := make(chan error, total)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < perWorker; j++ {
				seq, _, _, err := db.nextNativeRootValueLogAppendSeqWithRecycle()
				if err != nil {
					errs <- err
					return
				}
				seqs <- seq
			}
		}()
	}
	wg.Wait()
	close(seqs)
	close(errs)
	for err := range errs {
		t.Fatalf("unexpected exhaustion/error during concurrent ClaimAndAdvance: %v", err)
	}
	seen := make(map[int]struct{}, total)
	for seq := range seqs {
		if _, dup := seen[seq]; dup {
			t.Fatalf("duplicate seq=%d", seq)
		}
		seen[seq] = struct{}{}
		db.seqRecycler.Release(laneID, uint32(seq))
	}
	if len(seen) != total {
		t.Fatalf("got %d unique seqs want %d", len(seen), total)
	}
}
