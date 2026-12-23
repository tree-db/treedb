package db

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/freelist"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
)

func TestFreelistGenerationV1_TailContractionShrinksHighWaterAfterBurstReopen(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	openOpts := Options{
		Dir:                    dir,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	}
	d, err := Open(openOpts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	const (
		totalKeys = 8000
		keepKeys  = 1000
		valSize   = 512 // inline-sized payloads grow index.db materially
	)
	val := make([]byte, valSize)
	for i := range val {
		val[i] = byte(i%251 + 1)
	}

	// Burst phase: insert 8000 keys with unique-prefix keys so upper pages sit at the tail.
	b := d.NewBatch()
	for i := 0; i < totalKeys; i++ {
		key := []byte(fmt.Sprintf("k-%06d", i))
		v := append([]byte(nil), val...)
		v[0] = byte(i)
		if err := b.Set(key, v); err != nil {
			t.Fatalf("Set %d: %v", i, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync burst: %v", err)
	}
	_ = b.Close()
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint burst: %v", err)
	}

	indexPath := filepath.Join(dir, indexFileName)
	peakInfo, err := os.Stat(indexPath)
	if err != nil {
		t.Fatalf("Stat index.db at peak: %v", err)
	}
	peakHW := d.idx.Load().allocator.COWGenerationV1().HighWater()
	t.Logf("peak: index_bytes=%d high_water=%d", peakInfo.Size(), peakHW)

	// Delete the upper ~87.5% of keys.
	del := d.NewBatch()
	for i := keepKeys; i < totalKeys; i++ {
		if err := del.Delete([]byte(fmt.Sprintf("k-%06d", i))); err != nil {
			t.Fatalf("Delete %d: %v", i, err)
		}
	}
	if err := del.WriteSync(); err != nil {
		t.Fatalf("WriteSync delete: %v", err)
	}
	_ = del.Close()

	// Advance durable roots several times so both slots advance past the deleted
	// burst and retired pages prune to free.
	for i := 0; i < 6; i++ {
		ub := d.NewBatch()
		v := append([]byte(nil), val...)
		v[0] = byte(i)
		if err := ub.Set([]byte("k-000000"), v); err != nil {
			t.Fatalf("update %d: %v", i, err)
		}
		if err := ub.WriteSync(); err != nil {
			t.Fatalf("WriteSync update %d: %v", i, err)
		}
		_ = ub.Close()
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint %d: %v", i, err)
		}
	}

	afterInfo, err := os.Stat(indexPath)
	if err != nil {
		t.Fatalf("Stat index.db after delete: %v", err)
	}
	afterGen := d.idx.Load().allocator.COWGenerationV1()
	afterHW := afterGen.HighWater()
	t.Logf("after delete+checkpoints: index_bytes=%d high_water=%d free=%d retired=%d",
		afterInfo.Size(), afterHW, afterGen.FreeCount(), afterGen.RetiredCount())

	// Physical index.db must NEVER shrink in place while open (mmap SIGBUS safety).
	if afterInfo.Size() < peakInfo.Size() {
		t.Fatalf("physical index.db shrank in place while open: %d -> %d", peakInfo.Size(), afterInfo.Size())
	}

	// Verify reopen succeeds cleanly even when physical index.db carries trailing
	// slack pages above logical HighWater (e.g. after logical tail contraction),
	// and subsequent writes/checkpoints remain valid without shrinking in place.
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	slackSize := afterInfo.Size() + 512*4096
	if err := os.Truncate(indexPath, slackSize); err != nil {
		t.Fatalf("extend index.db with slack: %v", err)
	}
	d2, err := Open(openOpts)
	if err != nil {
		t.Fatalf("Reopen with physical slack: %v", err)
	}
	defer func() { _ = d2.Close() }()

	reopenGen := d2.idx.Load().allocator.COWGenerationV1()
	if reopenGen == nil {
		t.Fatal("missing COW generation after reopen")
	}
	if reopenGen.HighWater() != afterHW {
		t.Fatalf("reopen highWater=%d want %d", reopenGen.HighWater(), afterHW)
	}
	// Trigger a checkpoint on the reopened DB carrying physical slack and confirm
	// it succeeds without attempting to shrink the mmap-backed file.
	wb := d2.NewBatch()
	wVal := append([]byte(nil), val...)
	wVal[0] = 99
	if err := wb.Set([]byte("k-000000"), wVal); err != nil {
		t.Fatalf("post-reopen Set: %v", err)
	}
	if err := wb.WriteSync(); err != nil {
		t.Fatalf("post-reopen WriteSync: %v", err)
	}
	_ = wb.Close()
	if err := d2.Checkpoint(); err != nil {
		t.Fatalf("post-reopen Checkpoint with physical slack: %v", err)
	}
	postInfo, err := os.Stat(indexPath)
	if err != nil {
		t.Fatalf("Stat index.db post-reopen: %v", err)
	}
	if postInfo.Size() < slackSize {
		t.Fatalf("post-reopen Checkpoint shrank physical index.db: %d -> %d", slackSize, postInfo.Size())
	}

	for i := 0; i < keepKeys; i++ {
		key := []byte(fmt.Sprintf("k-%06d", i))
		got, err := d2.Get(key)
		if err != nil {
			t.Fatalf("Get(%s) after reopen: %v", key, err)
		}
		want := append([]byte(nil), val...)
		if i == 0 {
			want[0] = 99
		} else {
			want[0] = byte(i)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("Get(%s) mismatch after reopen", key)
		}
	}
	for i := keepKeys; i < totalKeys; i += 97 {
		key := []byte(fmt.Sprintf("k-%06d", i))
		got, err := d2.Get(key)
		if err != nil {
			t.Fatalf("Get deleted %s after reopen: %v", key, err)
		}
		if got != nil {
			t.Fatalf("deleted key %s resurrected after reopen", key)
		}
	}
}

func TestWriteRebuiltDurableRootV1_HandlesContractedHighWater(t *testing.T) {
	dir := t.TempDir()
	indexPath := filepath.Join(dir, indexFileName)
	p, err := pager.Open(indexPath, 64*1024)
	if err != nil {
		t.Fatalf("pager.Open: %v", err)
	}
	defer func() { _ = p.Close() }()
	if _, err := p.Alloc(1024); err != nil {
		t.Fatalf("pager.Alloc(1024): %v", err)
	}
	for _, rootID := range []uint64{2, 3} {
		data, err := p.GetForWrite(rootID)
		if err != nil {
			t.Fatalf("GetForWrite(%d): %v", rootID, err)
		}
		n := node.NewNode(data)
		n.SetPageID(rootID)
		n.SetType(page.PageTypeLeaf)
		n.UpdateChecksum()
	}
	initialFree := make([]uint64, 0, 1020)
	for id := uint64(4); id < 1024; id++ {
		initialFree = append(initialFree, id)
	}
	meta := page.MetaPageBody{
		CommitSeq:        1,
		UserRootPageID:   2,
		SystemRootPageID: 3,
	}
	if err := writeRebuiltDurableRootV1WithFreeAndStoreID(dir, indexPath, p, meta, nil, initialFree, 0); err != nil {
		t.Fatalf("writeRebuiltDurableRootV1WithFreeAndStoreID with trailing free pages: %v", err)
	}
	info, err := os.Stat(indexPath)
	if err != nil {
		t.Fatalf("Stat index.db: %v", err)
	}
	if info.Size() != 1024*int64(page.PageSize) {
		t.Fatalf("physical index.db size changed unexpectedly: got %d want %d", info.Size(), 1024*int64(page.PageSize))
	}
	selected, err := selectDurableRootV1(p, uint64(info.Size()/int64(page.PageSize)), nil)
	if err != nil {
		t.Fatalf("selectDurableRootV1: %v", err)
	}
	if selected.Record.TotalPages >= 1024 {
		t.Fatalf("expected contracted logical TotalPages < 1024, got %d", selected.Record.TotalPages)
	}
	if p.PageCount() != selected.Record.TotalPages {
		t.Fatalf("logical pager count=%d != contracted TotalPages=%d", p.PageCount(), selected.Record.TotalPages)
	}
	if selected.Freelist.HighWater() != selected.Record.TotalPages {
		t.Fatalf("freelist highWater=%d != record TotalPages=%d", selected.Freelist.HighWater(), selected.Record.TotalPages)
	}
	// Verify adoption & subsequent candidate publication succeed on the contracted
	// generation while leaving the physical file at 1024 pages (no in-place shrink).
	if err := extendPagerForGenerationV1(p, selected.Freelist.HighWater()); err != nil {
		t.Fatalf("extendPagerForGenerationV1: %v", err)
	}
	adopted := freelist.New(p, 0)
	if err := adopted.EnableCOWV1(selected.Freelist, freelist.NewReservationLedger()); err != nil {
		t.Fatalf("EnableCOWV1 on contracted generation: %v", err)
	}
	cap, err := freelist.NewReuseCapability(2, 2, 0)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := adopted.PrepareCOWCandidateV1(selected.Freelist.GenerationID()+1, 2, freelist.CandidateIDV1{9}, cap, 0, freelist.NewCandidatePageSinkV1())
	if err != nil {
		t.Fatalf("PrepareCOWCandidateV1: %v", err)
	}
	if err := extendPagerForGenerationV1(p, prepared.Candidate().Generation().HighWater()); err != nil {
		t.Fatalf("extendPagerForGenerationV1 (candidate): %v", err)
	}
	if err := prepared.Candidate().WritePagesToV1(durablePagerSinkV1{pager: p}); err != nil {
		t.Fatalf("WritePagesToV1: %v", err)
	}
	if err := adopted.PublishCOWCandidateV1(prepared, cap); err != nil {
		t.Fatalf("PublishCOWCandidateV1 on contracted generation: %v", err)
	}
	info, err = os.Stat(indexPath)
	if err != nil {
		t.Fatalf("Stat index.db: %v", err)
	}
	if info.Size() != 1024*int64(page.PageSize) {
		t.Fatalf("physical index.db size changed: got %d want %d", info.Size(), 1024*int64(page.PageSize))
	}
}
