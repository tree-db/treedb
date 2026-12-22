package valuelog

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func writeTinyTestSegment(t *testing.T, dir string, lane, seq uint32, rid uint64, payload byte) (string, uint32) {
	t.Helper()
	fileID, err := EncodeFileID(lane, seq)
	if err != nil {
		t.Fatalf("EncodeFileID(%d, %d): %v", lane, seq, err)
	}
	path := SegmentPath(dir, fileID)
	w, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter(%s): %v", path, err)
	}
	if _, err := w.Append(0, nil, rid, bytes.Repeat([]byte{payload}, 64)); err != nil {
		_ = w.Close()
		t.Fatalf("Append: %v", err)
	}
	if err := w.Sync(); err != nil {
		_ = w.Close()
		t.Fatalf("Sync: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	return path, fileID
}

func TestSeqRecycler_NormalBelowThreshold(t *testing.T) {
	r := NewSeqRecycler(SeqRecyclerOptions{
		Dirs: []string{t.TempDir()},
	})
	if r.MaxSeq() != MaxSegmentSeq {
		t.Fatalf("MaxSeq=%d want %d", r.MaxSeq(), MaxSegmentSeq)
	}
	if r.Threshold() != DefaultSeqRecycleThreshold {
		t.Fatalf("Threshold=%d want %d", r.Threshold(), DefaultSeqRecycleThreshold)
	}
	if r.ShouldRecycle(0, 1) || r.ShouldRecycle(0, DefaultSeqRecycleThreshold-1) {
		t.Fatal("ShouldRecycle unexpectedly true below threshold")
	}
	if !r.ShouldRecycle(0, DefaultSeqRecycleThreshold) {
		t.Fatal("ShouldRecycle false at threshold")
	}
}

func TestSeqRecycler_SkipsDiskLiveZombieHiddenWatermarkAndSource(t *testing.T) {
	root := t.TempDir()
	valDir := filepath.Join(root, "value_vlog")
	if err := os.MkdirAll(valDir, 0o755); err != nil {
		t.Fatal(err)
	}

	primaryMgr, err := NewManager(valDir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = primaryMgr.Close() }()

	peerMgr, err := NewManager(valDir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = peerMgr.Close() }()
	peerMgr.ShareReadHandles(primaryMgr)

	// seq 1: live registered segment on disk & primaryMgr
	_, id1 := writeTinyTestSegment(t, valDir, 0, 1, 1, '1')
	if err := primaryMgr.Refresh(); err != nil {
		t.Fatal(err)
	}
	// seq 2: legacy unpadded filename value-000002.log on disk (lane 0)
	if err := os.WriteFile(filepath.Join(valDir, "value-000002.log"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	// seq 3: zombie/pending-delete in primaryMgr (pinned by a Set so not deleted yet)
	path3, id3 := writeTinyTestSegment(t, valDir, 0, 3, 3, '3')
	if err := primaryMgr.Refresh(); err != nil {
		t.Fatal(err)
	}
	pinSet := primaryMgr.CurrentSetNoRefresh()
	if err := primaryMgr.MarkZombie(id3); err != nil {
		_ = primaryMgr.Release(pinSet)
		t.Fatal(err)
	}
	defer func() { _ = primaryMgr.Release(pinSet) }()
	// Even if path3 is already gone on disk, zombie tracking must keep seq 3 blocked.
	_ = os.Remove(path3)

	// seq 4: hiddenUnpublished set via peerMgr (shared with primaryMgr)
	id4, err := EncodeFileID(0, 4)
	if err != nil {
		t.Fatal(err)
	}
	peerMgr.HideUnpublishedSegment(id4)
	defer peerMgr.UnhideUnpublishedSegment(id4)

	// seq 5: listed in vlog_rid_watermark.json (even though absent from disk)
	id5, err := EncodeFileID(0, 5)
	if err != nil {
		t.Fatal(err)
	}
	if err := SaveRIDWatermark(root, 100, []RIDWatermarkSegment{
		{Path: filepath.Join(valDir, "value-l0-000005.log"), FileID: id5, Lane: 0, Size: 128, ModTimeUnixNano: 12345},
	}); err != nil {
		t.Fatal(err)
	}

	// seq 6: blocked by custom occupancy source (e.g. manifest / active writer)
	// seq 7: genuinely free hole!
	// seq 8: current cursor (maxSeq = 8)
	r := NewSeqRecycler(SeqRecyclerOptions{
		Dirs:      []string{valDir},
		RootDir:   root,
		Managers:  []*Manager{primaryMgr},
		MaxSeq:    8,
		Threshold: 8,
		Sources: []SeqOccupancySource{
			func(lane uint32, dst map[uint32]struct{}) error {
				if lane == 0 {
					dst[6] = struct{}{}
					dst[8] = struct{}{}
				}
				return nil
			},
		},
	})

	got, wrapped, err := r.Reserve(0, 8)
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	if got != 7 || !wrapped {
		t.Fatalf("Reserve=(%d, wrapped=%v), want (7, true)", got, wrapped)
	}
	if !r.IsWrapped(0) || !r.ShouldRecycle(0, 1) {
		t.Fatal("expected lane 0 marked wrapped after recycling")
	}

	// With seq 7 now held in-flight and 1..6 + 8 occupied, next Reserve must fail closed.
	if _, _, err := r.Reserve(0, 7); !errors.Is(err, ErrSegmentIDRange) {
		t.Fatalf("expected ErrSegmentIDRange when all IDs occupied, got %v", err)
	}

	// Releasing seq 7 (without creating it on disk) allows reserving it again.
	r.Release(0, got)
	got2, _, err := r.Reserve(0, 8)
	if err != nil {
		t.Fatalf("Reserve after Release: %v", err)
	}
	if got2 != 7 {
		t.Fatalf("Reserve after Release=%d want 7", got2)
	}
	r.Release(0, got2)

	// Sanity: seq 1 and seq 3 remain protected.
	if !primaryMgr.isFileIDOccupiedOrHidden(id1) {
		t.Fatal("expected live id1 occupied")
	}
	if !primaryMgr.isFileIDOccupiedOrHidden(id3) {
		t.Fatal("expected zombie id3 occupied")
	}
	if !primaryMgr.isFileIDOccupiedOrHidden(id4) {
		t.Fatal("expected hidden id4 occupied")
	}
}

func TestSeqRecycler_ConcurrentReserveUniqueAndReopen(t *testing.T) {
	valDir := filepath.Join(t.TempDir(), "value_vlog")
	if err := os.MkdirAll(valDir, 0o755); err != nil {
		t.Fatal(err)
	}
	const maxSeq = 32
	r := NewSeqRecycler(SeqRecyclerOptions{
		Dirs:      []string{valDir},
		MaxSeq:    maxSeq,
		Threshold: 1,
	})

	const workers = 8
	const perWorker = 4
	results := make(chan uint32, workers*perWorker)
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < perWorker; j++ {
				seq, _, err := r.Reserve(0, 0)
				if err != nil {
					errs <- err
					return
				}
				results <- seq
			}
		}()
	}
	wg.Wait()
	close(results)
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	seen := make(map[uint32]struct{}, maxSeq)
	for seq := range results {
		if seq == 0 || seq > maxSeq {
			t.Fatalf("out-of-range seq=%d", seq)
		}
		if _, dup := seen[seq]; dup {
			t.Fatalf("duplicate concurrent reservation seq=%d", seq)
		}
		seen[seq] = struct{}{}
	}
	if len(seen) != maxSeq {
		t.Fatalf("got %d unique seqs want %d", len(seen), maxSeq)
	}

	// All slots in-flight -> fail closed.
	if _, _, err := r.Reserve(0, 1); !errors.Is(err, ErrSegmentIDRange) {
		t.Fatalf("expected ErrSegmentIDRange when full, got %v", err)
	}

	// Simulate creating 1..32 on disk, deleting even slots, releasing all, and
	// verifying a second wrap cycle recycles only the deleted even slots.
	for seq := uint32(1); seq <= maxSeq; seq++ {
		p := filepath.Join(valDir, fmt.Sprintf("value-l0-%06d.log", seq))
		if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		r.Release(0, seq)
	}
	for seq := uint32(2); seq <= maxSeq; seq += 2 {
		p := filepath.Join(valDir, fmt.Sprintf("value-l0-%06d.log", seq))
		if err := os.Remove(p); err != nil {
			t.Fatal(err)
		}
	}
	recycled := make(map[uint32]struct{})
	for i := 0; i < maxSeq/2; i++ {
		seq, _, err := r.Reserve(0, 1)
		if err != nil {
			t.Fatalf("wrap cycle Reserve(%d): %v", i, err)
		}
		if seq%2 != 0 {
			t.Fatalf("recycled live odd seq=%d", seq)
		}
		if _, dup := recycled[seq]; dup {
			t.Fatalf("duplicate recycled seq=%d", seq)
		}
		recycled[seq] = struct{}{}
	}
	if _, _, err := r.Reserve(0, 1); !errors.Is(err, ErrSegmentIDRange) {
		t.Fatalf("expected ErrSegmentIDRange after recycling all even holes, got %v", err)
	}
}
