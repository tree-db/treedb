package db

import (
	"bytes"
	"context"
	"fmt"
	"runtime"
	"testing"
)

func TestCompactStorage_RunsPrePackIndexVacuumBeforeLeafPackOnLargeBloatedIndex(t *testing.T) {
	d, leafLog := openLeafGenerationGCTestDB(t)
	ctx := context.Background()

	// Create enough keys across multiple batches so both index.db and leaf_vlog
	// have real fragmentation/reclaimable debt after deleting ~85% of keys.
	const totalKeys = 3200
	const batchSize = 400
	for base := 0; base < totalKeys; base += batchSize {
		b := d.NewBatch()
		for i := 0; i < batchSize; i++ {
			k := base + i
			key := []byte(fmt.Sprintf("k/%06d", k))
			val := bytes.Repeat([]byte(fmt.Sprintf("payload-%06d|", k)), 6)
			if err := b.Set(key, val); err != nil {
				_ = b.Close()
				t.Fatalf("Set(%d): %v", k, err)
			}
		}
		if err := b.WriteSync(); err != nil {
			_ = b.Close()
			t.Fatalf("WriteSync(insert): %v", err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("Close(insert): %v", err)
		}
	}

	// Delete 85% of keys in batches (keeping every 7th key live) to create both
	// high index.db free-page fragmentation and sparse sealed leaf generations.
	for base := 0; base < totalKeys; base += batchSize {
		b := d.NewBatch()
		for i := 0; i < batchSize; i++ {
			k := base + i
			if k%7 == 0 {
				continue
			}
			if err := b.Delete([]byte(fmt.Sprintf("k/%06d", k))); err != nil {
				_ = b.Close()
				t.Fatalf("Delete(%d): %v", k, err)
			}
		}
		if err := b.WriteSync(); err != nil {
			_ = b.Close()
			t.Fatalf("WriteSync(delete): %v", err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("Close(delete): %v", err)
		}
	}

	// Clear the test helper's external leaf-page log so CompactStorageExhaustive
	// can install its internally-owned maintenance leaf page log.
	d.SetLeafPageLog(nil)
	if err := leafLog.Close(); err != nil {
		t.Fatalf("Close(leafLog): %v", err)
	}

	// Lower the 1 GiB threshold for this unit test so pre-pack-index-vacuum
	// triggers on our small synthetic bloated index.
	prevMin := compactStoragePrePackIndexVacuumMinBytesOverride.Swap(1)
	defer compactStoragePrePackIndexVacuumMinBytesOverride.Store(prevMin)

	verify := packRefusalWitness(t, d)
	stats, err := d.CompactStorage(ctx, CompactStorageOptions{
		Mode:                               CompactStorageExhaustive,
		LeafPackForce:                      true,
		LeafPackMinExpectedReclaimBytes:    1,
		LeafPackMinExpectedReclaimRatioPPM: 1,
	})
	if verify != nil {
		requirePackRefusal(t, err)
		verify(d)
		return
	}
	if err != nil {
		t.Fatalf("CompactStorage: %v", err)
	}

	prePackIdx := -1
	leafPackIdx := -1
	wantStatus := CompactStoragePhaseStatusSucceeded
	if runtime.GOOS == "windows" {
		wantStatus = CompactStoragePhaseStatusUnsupported
	}
	for i, ph := range stats.Phases {
		if ph.Name == "pre-pack-index-vacuum" {
			prePackIdx = i
			if ph.Status != wantStatus {
				t.Fatalf("pre-pack-index-vacuum status=%q reason=%q want %q", ph.Status, ph.Reason, wantStatus)
			}
		}
		if ph.Name == "leaf-generation-pack-1" && leafPackIdx == -1 {
			leafPackIdx = i
		}
	}
	if prePackIdx == -1 {
		t.Fatalf("expected pre-pack-index-vacuum phase in %+v", stats.Phases)
	}
	if leafPackIdx == -1 {
		t.Fatalf("expected leaf-generation-pack-1 phase in %+v", stats.Phases)
	}
	if prePackIdx >= leafPackIdx {
		t.Fatalf("expected pre-pack-index-vacuum (idx=%d) strictly before leaf-generation-pack-1 (idx=%d)", prePackIdx, leafPackIdx)
	}

	// Verify every surviving live key is intact after pre-pack vacuum + leaf pack.
	for k := 0; k < totalKeys; k++ {
		key := []byte(fmt.Sprintf("k/%06d", k))
		got, err := d.Get(key)
		if err != nil {
			t.Fatalf("Get(%d): %v", k, err)
		}
		if k%7 == 0 {
			want := bytes.Repeat([]byte(fmt.Sprintf("payload-%06d|", k)), 6)
			if !bytes.Equal(got, want) {
				t.Fatalf("live key %d mismatch after compaction", k)
			}
		} else if got != nil {
			t.Fatalf("deleted key %d resurrected after compaction", k)
		}
	}
}
