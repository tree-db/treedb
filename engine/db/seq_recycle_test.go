package db

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/valuelog"
)

func TestLeafLogSeqAllocator_RecyclesSafelyAndSkipsManifestEntries(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir, IndexOuterLeavesInValueLog: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	layout := resolveStorageLayout(dir)
	// Simulate manifest referencing seq 1 (writable) and seq 2 (deleted, not yet pruned).
	raw1, err := valuelog.EncodeSegmentID(rewriteLeafLogLaneID, 1)
	if err != nil {
		t.Fatal(err)
	}
	raw2, err := valuelog.EncodeSegmentID(rewriteLeafLogLaneID, 2)
	if err != nil {
		t.Fatal(err)
	}
	d.mu.Lock()
	d.leafGenerationManifest = &leafGenerationManifest{
		Version:             leafGenerationManifestVersion,
		CurrentGenerationID: 2,
		NextGenerationID:    3,
		Generations: []leafGenerationRecord{
			{GenerationID: 1, State: leafGenerationStateDeleted, FileIDs: []uint32{raw2}, CreatedCommitSeq: 1, DeletedCommitSeq: 2, PublishedCommitSeq: 2},
			{GenerationID: 2, State: leafGenerationStateWritable, FileIDs: []uint32{raw1}, CreatedCommitSeq: 3, PublishedCommitSeq: 3},
		},
	}
	d.mu.Unlock()

	// seq 3 exists on disk in leaf_vlog/.
	seg3 := filepath.Join(layout.leafVLogDir, "value-l255-000003.log")
	if err := os.WriteFile(seg3, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	// seq 4 is hiddenUnpublished.
	id4, err := valuelog.EncodeFileID(rewriteLeafLogLaneID, 4)
	if err != nil {
		t.Fatal(err)
	}
	d.valueLogManager.HideUnpublishedSegment(id4)
	defer d.valueLogManager.UnhideUnpublishedSegment(id4)

	// seq 5 is genuinely free; seq 6 is maxSeq/cursor.
	r := d.ValueLogSeqRecycler()
	r.SetBounds(6, 6)

	alloc := newLeafLogSeqAllocatorWithRecycler(6, r, d.noteRecycledLeafRawFileID)
	seq, err := alloc.ReserveLeafPageLogSequence(6)
	if err != nil {
		t.Fatalf("ReserveLeafPageLogSequence: %v", err)
	}
	if seq != 5 {
		t.Fatalf("recycled leaf seq=%d want 5 (skipping manifest live=1, manifest deleted=2, disk=3, hidden=4, cur=6)", seq)
	}

	// Verify recycled raw fileID 5 is allowed by filterLeafGenerationRegistrableRawFileIDs
	// even though 5 <= maxNonDeletedRecoveredSeq (fake high seq 6).
	raw5, err := valuelog.EncodeSegmentID(rewriteLeafLogLaneID, 5)
	if err != nil {
		t.Fatal(err)
	}
	seg5 := filepath.Join(layout.leafVLogDir, "value-l255-000005.log")
	if err := os.WriteFile(seg5, []byte("leaf"), 0o600); err != nil {
		t.Fatal(err)
	}
	raw6, err := valuelog.EncodeSegmentID(rewriteLeafLogLaneID, 6)
	if err != nil {
		t.Fatal(err)
	}
	d.mu.RLock()
	m := d.leafGenerationManifest.clone()
	d.mu.RUnlock()
	m.Generations[1].FileIDs = append(m.Generations[1].FileIDs, raw6)
	registrable, err := d.filterLeafGenerationRegistrableRawFileIDs(m, []uint32{raw5})
	if err != nil {
		t.Fatalf("filterLeafGenerationRegistrableRawFileIDs: %v", err)
	}
	if len(registrable) != 1 || registrable[0] != raw5 {
		t.Fatalf("registrable=%v want [%d]", registrable, raw5)
	}
	// A non-recycled stale fileID below maxSeq (e.g. raw7=4 not marked recycled) is still rejected.
	raw4 := page.ValueLogSegmentID(id4)
	seg4 := filepath.Join(layout.leafVLogDir, "value-l255-000004.log")
	if err := os.WriteFile(seg4, []byte("stale"), 0o600); err != nil {
		t.Fatal(err)
	}
	staleRegistrable, err := d.filterLeafGenerationRegistrableRawFileIDs(m, []uint32{raw4})
	if err != nil {
		t.Fatalf("filterLeafGenerationRegistrableRawFileIDs stale: %v", err)
	}
	if len(staleRegistrable) != 0 {
		t.Fatalf("expected non-recycled stale fileID rejected, got %v", staleRegistrable)
	}

	// Exhaustion: seq 5 is now on disk + in recycled set, so no free IDs remain.
	alloc.ReleaseLeafPageLogSequence(seq)
	if _, err := alloc.ReserveLeafPageLogSequence(6); err == nil || !strings.Contains(err.Error(), "sequence space exhausted") {
		t.Fatalf("expected sequence space exhausted, got %v", err)
	}
}

func TestRewriteWriter_RecyclesHoleWhenAllLanesExhaustedAndReopens(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	layout := resolveStorageLayout(dir)
	r := d.ValueLogSeqRecycler()
	// Use a small maxSeq=4 and point lane 253 at seq=4 with seq=2 free (1, 3, 4 on disk).
	r.SetBounds(4, 4)
	const targetLane = uint32(253)
	for _, seq := range []uint32{1, 3, 4} {
		p := filepath.Join(layout.valueVLogDir, "value-l253-00000"+string(rune('0'+seq))+".log")
		if err := os.WriteFile(p, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	w := newRewriteWriter(layout.valueVLogDir, targetLane, valuelog.MaxSegmentSeq, 1<<20, d.valueLogIdentityPins)
	w.seqRecycler = r
	w.laneRecycle = func(map[uint32]struct{}) (uint32, uint32, bool, error) {
		seq, _, err := r.Reserve(targetLane, 4)
		if err != nil {
			return 0, 0, false, err
		}
		return targetLane, seq, true, nil
	}
	w.laneOverflow = func(map[uint32]struct{}) (uint32, uint32, bool, error) {
		return 0, 0, false, nil
	}

	wantPayload := bytes.Repeat([]byte("R"), 128)
	ptr, err := w.appendRawUnencodedValue(9001, wantPayload)
	if err != nil {
		_ = w.Close()
		t.Fatalf("appendRawUnencodedValue: %v", err)
	}
	if err := w.Flush(); err != nil {
		_ = w.Close()
		t.Fatalf("Flush: %v", err)
	}
	lane, seq := valuelog.DecodeFileID(ptr.FileID)
	if lane != targetLane || seq != 2 {
		_ = w.Close()
		t.Fatalf("recycled ptr lane/seq=(%d,%d), want (253,2)", lane, seq)
	}
	// With {1, 2, 3, 4} now all on disk and lane 253 marked wrapped, rotating again
	// must NOT blindly try 2+1=3 and must fail closed with ErrSegmentIDRange.
	if err := w.rotate(); err == nil {
		_ = w.Close()
		t.Fatalf("expected ErrSegmentIDRange when all seqs 1..4 occupied after wrap, got nil (lane=%d seq=%d)", w.lane, w.seq)
	}
	// Remove placeholder empty files so reopen sees only valid segments.
	for _, s := range []string{"1", "3", "4"} {
		_ = os.Remove(filepath.Join(layout.valueVLogDir, "value-l253-00000"+s+".log"))
	}
	if err := w.Close(); err != nil {
		t.Fatalf("writer.Close: %v", err)
	}
	seg2Path := valuelog.SegmentPath(layout.valueVLogDir, ptr.FileID)
	if err := d.valueLogManager.RegisterSegment(seg2Path, ptr.FileID); err != nil {
		t.Fatalf("RegisterSegment: %v", err)
	}
	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("recycled-key"), ptr); err != nil {
		t.Fatal(err)
	}
	if err := b.Write(); err != nil {
		t.Fatal(err)
	}
	closeNoErr(t, b)
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	d2, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer func() { _ = d2.Close() }()
	got, err := d2.Get([]byte("recycled-key"))
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !bytes.Equal(got, wantPayload) {
		t.Fatalf("payload mismatch after reopen")
	}
}

func TestRecycleRewriteLaneSeq_AllowsCeilingWhenOnlyFreeID(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	layout := resolveStorageLayout(dir)
	r := d.ValueLogSeqRecycler()
	const maxSeq = uint32(4)
	r.SetBounds(maxSeq, maxSeq)

	// Reserve all lanes except lane 253, and occupy seqs 1..3 on lane 253 so only
	// the ceiling ID (seq=4) is free.
	for l := uint32(0); l < 253; l++ {
		d.valueLogManager.SetReservedRewriteLane(l, true)
	}
	for _, seq := range []uint32{1, 2, 3} {
		p := filepath.Join(layout.valueVLogDir, "value-l253-00000"+string(rune('0'+seq))+".log")
		if err := os.WriteFile(p, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	gotLane, gotSeq, ok, err := d.recycleRewriteLaneSeq(map[uint32]struct{}{253: {}})
	if err != nil {
		t.Fatalf("recycleRewriteLaneSeq: %v", err)
	}
	if !ok || gotLane != 253 || gotSeq != maxSeq {
		t.Fatalf("recycleRewriteLaneSeq=(lane=%d, seq=%d, ok=%v), want (253, %d, true)", gotLane, gotSeq, ok, maxSeq)
	}
	if !r.IsWrapped(gotLane) {
		t.Fatalf("expected lane %d marked wrapped after recycling ceiling seq %d", gotLane, gotSeq)
	}
	r.Release(gotLane, gotSeq)
}

func TestRecycleRewriteLaneSeq_NextRotateStaysOnRecycler(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	layout := resolveStorageLayout(dir)
	r := d.ValueLogSeqRecycler()
	r.SetBounds(4, 4)

	for l := uint32(0); l < 253; l++ {
		d.valueLogManager.SetReservedRewriteLane(l, true)
	}
	// Occupy seq 2 and 4; leave seq 1 and 3 free.
	for _, seq := range []uint32{2, 4} {
		p := filepath.Join(layout.valueVLogDir, "value-l253-00000"+string(rune('0'+seq))+".log")
		if err := os.WriteFile(p, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	w := newRewriteWriter(layout.valueVLogDir, 253, valuelog.MaxSegmentSeq, 1<<20, d.valueLogIdentityPins)
	w.seqRecycler = r
	w.laneRecycle = d.recycleRewriteLaneSeq
	w.laneOverflow = func(map[uint32]struct{}) (uint32, uint32, bool, error) { return 0, 0, false, nil }
	defer func() { _ = w.Close() }()

	// First rotate recycles seq 1 (and must mark lane 253 wrapped).
	if err := w.rotate(); err != nil {
		t.Fatalf("first rotate: %v", err)
	}
	if w.lane != 253 || w.seq != 1 {
		t.Fatalf("first rotate got (lane=%d, seq=%d), want (253, 1)", w.lane, w.seq)
	}
	// Second rotate must stay on the recycler and skip occupied seq 2 -> seq 3!
	if err := w.rotate(); err != nil {
		t.Fatalf("second rotate: %v", err)
	}
	if w.lane != 253 || w.seq != 3 {
		t.Fatalf("second rotate got (lane=%d, seq=%d), want (253, 3) skipping occupied 2", w.lane, w.seq)
	}
}

func TestCleanupRewriteCreatedSegments_ClearsRecycledLeafMarker(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir, IndexOuterLeavesInValueLog: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	layout := resolveStorageLayout(dir)
	fileID, err := valuelog.EncodeFileID(rewriteLeafLogLaneID, 2)
	if err != nil {
		t.Fatal(err)
	}
	rawID := page.ValueLogSegmentID(fileID)
	d.NoteRecycledLeafLogFileID(fileID)
	if !d.isRecycledLeafRawFileID(rawID) {
		t.Fatal("expected recycled marker set")
	}

	segPath := valuelog.SegmentPath(layout.leafVLogDir, fileID)
	if err := os.WriteFile(segPath, []byte("unpublished"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := d.cleanupRewriteCreatedSegments([]rewriteCreatedSegment{{path: segPath, fileID: fileID}}); err != nil {
		t.Fatalf("cleanupRewriteCreatedSegments: %v", err)
	}
	if d.isRecycledLeafRawFileID(rawID) {
		t.Fatal("expected recycled leaf marker cleared after segment removal")
	}
}

func TestLeafLogSeqAllocator_ConcurrentClaimAndAdvanceNoSpuriousExhaustion(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir, IndexOuterLeavesInValueLog: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	r := d.ValueLogSeqRecycler()
	const total = 64
	r.SetBounds(total, total)
	alloc := newLeafLogSeqAllocatorWithRecycler(0, r, d.noteRecycledLeafRawFileID, d.forgetRecycledLeafRawFileID)

	const workers = 8
	const perWorker = total / workers
	seqs := make(chan uint32, total)
	errs := make(chan error, total)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < perWorker; j++ {
				seq, err := alloc.ReserveLeafPageLogSequence(0)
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
	seen := make(map[uint32]struct{}, total)
	for seq := range seqs {
		if _, dup := seen[seq]; dup {
			t.Fatalf("duplicate seq=%d", seq)
		}
		seen[seq] = struct{}{}
		alloc.ReleaseLeafPageLogSequence(seq)
	}
	if len(seen) != total {
		t.Fatalf("got %d unique seqs want %d", len(seen), total)
	}
}

func TestLeafLogSeqAllocator_AbortedCreationClearsRecycledMarker(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir, IndexOuterLeavesInValueLog: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	layout := resolveStorageLayout(dir)
	r := d.ValueLogSeqRecycler()
	r.SetBounds(3, 3)

	// Occupy seq 1 and 3 on disk; leave seq 2 free.
	for _, seq := range []uint32{1, 3} {
		p := filepath.Join(layout.leafVLogDir, "value-l255-00000"+string(rune('0'+seq))+".log")
		if err := os.WriteFile(p, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	alloc := newLeafLogSeqAllocatorWithRecycler(3, r, d.noteRecycledLeafRawFileID, d.forgetRecycledLeafRawFileID)
	w := newRewriteWriter(layout.valueVLogDir, 0, 0, 1<<20, d.valueLogIdentityPins)
	w.ConfigureLeafLog(layout.leafVLogDir, rewriteLeafLogLaneID, 3)
	w.setLeafPageLogSeqAllocator(alloc)
	w.leafDirectDest = true
	w.leafDirectDestCreate = func(string, uint32) (*os.File, rootpublication.StableIdentity, error) {
		return nil, rootpublication.StableIdentity{}, os.ErrPermission
	}

	if err := w.rotateLeaf(); err == nil {
		t.Fatal("expected rotateLeaf failure from leafDirectDestCreate")
	}

	raw2, err := valuelog.EncodeSegmentID(rewriteLeafLogLaneID, 2)
	if err != nil {
		t.Fatal(err)
	}
	if d.isRecycledLeafRawFileID(raw2) {
		t.Fatalf("expected recycled marker for rawFileID %d cleared after aborted creation", raw2)
	}
	// Verify seq 2 is immediately reservable again (reservation was released too).
	retrySeq, err := alloc.ReserveLeafPageLogSequence(3)
	if err != nil {
		t.Fatalf("ReserveLeafPageLogSequence retry: %v", err)
	}
	if retrySeq != 2 {
		t.Fatalf("retrySeq=%d want 2", retrySeq)
	}
	alloc.ReleaseLeafPageLogSequence(retrySeq)

	// Verify clearLeafGenerationPendingFileIDs clears recycled marker even when pending slice is empty.
	d.clearLeafGenerationPendingFileIDs([]uint32{raw2})
	if d.isRecycledLeafRawFileID(raw2) {
		t.Fatalf("expected clearLeafGenerationPendingFileIDs to clear recycled marker even with empty pending slice")
	}
}

func TestLeafLogSeqAllocator_FastPathGuardPreventsDuplicateBeforeCreate(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir, IndexOuterLeavesInValueLog: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	layout := resolveStorageLayout(dir)
	r := d.ValueLogSeqRecycler()
	r.SetBounds(4, 4)

	// Files 1 and 2 exist on disk; 3 and 4 have not been created yet.
	for _, seq := range []uint32{1, 2} {
		p := filepath.Join(layout.leafVLogDir, "value-l255-00000"+string(rune('0'+seq))+".log")
		if err := os.WriteFile(p, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	alloc := newLeafLogSeqAllocatorWithRecycler(2, r, d.noteRecycledLeafRawFileID, d.forgetRecycledLeafRawFileID)
	// Worker A reserves 3 and pauses before file creation.
	seqA, err := alloc.ReserveLeafPageLogSequence(0)
	if err != nil || seqA != 3 {
		t.Fatalf("worker A got (%d, %v), want (3, nil)", seqA, err)
	}
	// Worker B reserves 4 and pauses before file creation.
	seqB, err := alloc.ReserveLeafPageLogSequence(0)
	if err != nil || seqB != 4 {
		t.Fatalf("worker B got (%d, %v), want (4, nil)", seqB, err)
	}
	// Worker C enters recycling with cursor at 4: neither 3 nor 4 may be reissued.
	if seqC, err := alloc.ReserveLeafPageLogSequence(0); err == nil {
		t.Fatalf("worker C unexpectedly reissued seq=%d while 3 and 4 were uncreated in-flight", seqC)
	}
	// Once Worker A releases 3 (without creating it on disk), Worker C can acquire 3.
	alloc.ReleaseLeafPageLogSequence(seqA)
	seqC, err := alloc.ReserveLeafPageLogSequence(0)
	if err != nil || seqC != 3 {
		t.Fatalf("worker C after A release got (%d, %v), want (3, nil)", seqC, err)
	}
	alloc.ReleaseLeafPageLogSequence(seqB)
	alloc.ReleaseLeafPageLogSequence(seqC)
}
