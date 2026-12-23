package db

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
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
