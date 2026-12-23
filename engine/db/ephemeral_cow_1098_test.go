package db

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/freelist"
)

func TestNoWALFast_UnsealedChurnReusesTransientPagesWithoutMetadataGrowth(t *testing.T) {
	for _, tc := range []struct {
		name            string
		laggingSnap     bool
		pinUnsealedRoot bool
		lagThreshold    uint64
		numKeys         int
		hotKeys         int
		unsealedRounds  int
		maxRatio        float64
	}{
		{name: "no_lagging_snapshot", laggingSnap: false, lagThreshold: 8, numKeys: 2048, hotKeys: 256, unsealedRounds: 5000, maxRatio: 1.5},
		{name: "with_lagging_snapshot", laggingSnap: true, lagThreshold: 8, numKeys: 2048, hotKeys: 256, unsealedRounds: 5000, maxRatio: 1.5},
		{name: "with_unsealed_lagging_snapshot", laggingSnap: true, pinUnsealedRoot: true, lagThreshold: 8, numKeys: 2048, hotKeys: 256, unsealedRounds: 5000, maxRatio: 1.75},
		{name: "full_overwrite_with_lagging_snapshot", laggingSnap: true, lagThreshold: 8, numKeys: 2048, hotKeys: 2048, unsealedRounds: 5000, maxRatio: 2.25},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "db")
			d, err := Open(Options{
				Dir:                    dir,
				Durability:             DurabilityWALOffRelaxed,
				DisableBackgroundPrune: true,
				PostPinLagThreshold:    tc.lagThreshold,
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			closed := false
			defer func() {
				if !closed {
					_ = d.Close()
				}
			}()

			payload := make([]byte, 256)
			expectedFill := make([]byte, tc.numKeys)
			seed := d.NewBatch()
			for i := 0; i < tc.numKeys; i++ {
				fill := byte('a' + (i % 26))
				expectedFill[i] = fill
				for j := range payload {
					payload[j] = fill
				}
				if err := seed.Set([]byte(fmt.Sprintf("k-%06d", i)), payload); err != nil {
					t.Fatalf("seed Set %d: %v", i, err)
				}
			}
			if err := seed.WriteSync(); err != nil {
				t.Fatalf("seed WriteSync: %v", err)
			}
			_ = seed.Close()
			if err := d.Checkpoint(); err != nil {
				t.Fatalf("seed Checkpoint: %v", err)
			}

			beforeIdx := d.idx.Load()
			beforeGen := beforeIdx.allocator.COWGenerationV1()
			if beforeGen == nil {
				t.Fatal("missing initial COW generation")
			}
			beforeGenID := beforeGen.GenerationID()
			beforePages := beforeIdx.pager.PageCount()
			livePages := durableIndexLivePagesV1(d.durableRoot.record)
			if livePages == 0 {
				t.Fatal("expected non-zero live pages after seed checkpoint")
			}

			var snap *Snapshot
			wantSnapByte := byte('a')
			if tc.laggingSnap && !tc.pinUnsealedRoot {
				snap = d.AcquireSnapshot()
				if snap == nil {
					t.Fatal("AcquireSnapshot returned nil")
				}
			}

			// Hold off durable sealing while running 5,000 unsealed overwrite commits.
			hold, err := d.acquireRootPublicationBuilderV1()
			if err != nil {
				if snap != nil {
					_ = snap.Close()
				}
				t.Fatalf("acquireRootPublicationBuilderV1: %v", err)
			}
			released := false
			defer func() {
				if !released {
					hold.Release()
				}
			}()

			if tc.pinUnsealedRoot {
				wantSnapByte = 'Z'
				for j := range payload {
					payload[j] = wantSnapByte
				}
				b := d.NewBatch()
				if err := b.Set([]byte("k-000000"), payload); err != nil {
					t.Fatalf("unsealed pin Set: %v", err)
				}
				if err := b.Write(); err != nil {
					t.Fatalf("unsealed pin Write: %v", err)
				}
				expectedFill[0] = wantSnapByte
				_ = b.Close()
				snap = d.AcquireSnapshot()
				if snap == nil {
					t.Fatal("AcquireSnapshot (unsealed root) returned nil")
				}
			}

			const keysPerCommit = 4
			for r := 0; r < tc.unsealedRounds; r++ {
				b := d.NewBatch()
				fill := byte('A' + (r % 26))
				for j := range payload {
					payload[j] = fill
				}
				base := (r * keysPerCommit) % tc.hotKeys
				for k := 0; k < keysPerCommit; k++ {
					key := []byte(fmt.Sprintf("k-%06d", (base+k)%tc.hotKeys))
					if err := b.Set(key, payload); err != nil {
						t.Fatalf("round %d Set: %v", r, err)
					}
				}
				if err := b.Write(); err != nil {
					t.Fatalf("round %d Write: %v", r, err)
				}
				for k := 0; k < keysPerCommit; k++ {
					expectedFill[(base+k)%tc.hotKeys] = fill
				}
				_ = b.Close()
			}

			afterIdx := d.idx.Load()
			afterGen := afterIdx.allocator.COWGenerationV1()
			if afterGen == nil {
				t.Fatal("missing COW generation after unsealed churn")
			}
			floor := d.PinAndFreelistFloorSnapshot()
			pageCount := afterIdx.pager.PageCount()
			d.rootPublication.mu.Lock()
			debtLen := len(d.rootPublication.debt)
			d.rootPublication.mu.Unlock()

			// Count any freelist generation headers written above beforePages.
			intermediateHeaders := 0
			for id := beforePages; id < pageCount; id++ {
				data, err := afterIdx.pager.Get(id)
				if err != nil {
					continue
				}
				if page.PageType(page.DecodeHeader(data).Flags&0xff) == page.PageTypeFreelistGeneration {
					intermediateHeaders++
				}
			}

			t.Logf("live=%d beforePages=%d afterPageCount=%d highWater=%d free=%d retired=%d genID=%d->%d debt=%d intermediateHeaders=%d postPinPromoted=%d",
				livePages, beforePages, pageCount, floor.HighWater, floor.FreeIDs, floor.RetiredIDs,
				beforeGenID, afterGen.GenerationID(), debtLen, intermediateHeaders, floor.PostPin.Promoted)

			if afterGen.GenerationID() != beforeGenID {
				t.Errorf("unsealed commits bumped materialized COW generation ID: %d -> %d", beforeGenID, afterGen.GenerationID())
			}
			if intermediateHeaders != 0 {
				t.Errorf("emitted %d intermediate freelist generation headers during unsealed churn, want 0", intermediateHeaders)
			}
			if debtLen != 0 {
				t.Errorf("runtime.debt grew to %d during unsealed churn, want 0", debtLen)
			}
			maxAllowed := uint64(float64(livePages) * tc.maxRatio)
			if floor.HighWater > maxAllowed {
				t.Errorf("index HighWater=%d exceeds %.2fx livePages=%d (maxAllowed=%d)", floor.HighWater, tc.maxRatio, livePages, maxAllowed)
			}
			if pageCount > maxAllowed {
				t.Errorf("index PageCount=%d exceeds %.2fx livePages=%d (maxAllowed=%d)", pageCount, tc.maxRatio, livePages, maxAllowed)
			}

			// Verify lagging snapshot still observes its exact pinned value.
			if snap != nil {
				gotSnap, err := snap.Get([]byte("k-000000"))
				if err != nil {
					t.Fatalf("snap.Get: %v", err)
				}
				if !bytes.Equal(gotSnap, bytes.Repeat([]byte{wantSnapByte}, len(payload))) {
					t.Fatalf("snap.Get corrupted: len=%d first=%q want %q", len(gotSnap), gotSnap[:min(1, len(gotSnap))], wantSnapByte)
				}
				if err := snap.Close(); err != nil {
					t.Fatalf("snap.Close: %v", err)
				}
			}

			// Copy pre-seal DB directory files to test crash/reopen recovery to slotCommit.
			crashDir := filepath.Join(t.TempDir(), "crash")
			if err := os.MkdirAll(crashDir, 0o755); err != nil {
				t.Fatalf("MkdirAll crashDir: %v", err)
			}
			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatalf("ReadDir %s: %v", dir, err)
			}
			for _, entry := range entries {
				if entry.IsDir() || entry.Name() == "LOCK" {
					continue
				}
				srcBytes, err := os.ReadFile(filepath.Join(dir, entry.Name()))
				if err != nil {
					t.Fatalf("ReadFile %s: %v", entry.Name(), err)
				}
				if err := os.WriteFile(filepath.Join(crashDir, entry.Name()), srcBytes, 0o644); err != nil {
					t.Fatalf("WriteFile crash %s: %v", entry.Name(), err)
				}
			}

			// Release hold and seal one final checkpoint.
			hold.Release()
			released = true
			if err := d.Checkpoint(); err != nil {
				t.Fatalf("final Checkpoint: %v", err)
			}
			sealedGen := d.idx.Load().allocator.COWGenerationV1()
			if sealedGen == nil {
				t.Fatal("missing COW generation after final checkpoint")
			}
			if err := sealedGen.Validate(); err != nil {
				t.Fatalf("sealed FreelistGenerationV1.Validate: %v", err)
			}
			if err := d.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			closed = true

			// Verify sealed DB reopens cleanly with final overwrite values.
			reopened, err := Open(Options{
				Dir:                    dir,
				Durability:             DurabilityWALOffRelaxed,
				DisableBackgroundPrune: true,
			})
			if err != nil {
				t.Fatalf("reopen sealed DB: %v", err)
			}
			reopenedGen := reopened.idx.Load().allocator.COWGenerationV1()
			if err := reopenedGen.Validate(); err != nil {
				_ = reopened.Close()
				t.Fatalf("reopened FreelistGenerationV1.Validate: %v", err)
			}
			for i := 0; i < tc.numKeys; i++ {
				got, err := reopened.Get([]byte(fmt.Sprintf("k-%06d", i)))
				if err != nil {
					_ = reopened.Close()
					t.Fatalf("reopened.Get(%d): %v", i, err)
				}
				want := bytes.Repeat([]byte{expectedFill[i]}, len(payload))
				if !bytes.Equal(got, want) {
					_ = reopened.Close()
					t.Fatalf("reopened.Get(%d) mismatch: len=%d first=%q want first=%q", i, len(got), got[:min(1, len(got))], expectedFill[i])
				}
			}
			_ = reopened.Close()

			// Verify crash copy recovers cleanly to durable slotCommit with valid freelist.
			crashDB, err := Open(Options{
				Dir:                    crashDir,
				Durability:             DurabilityWALOffRelaxed,
				DisableBackgroundPrune: true,
			})
			if err != nil {
				t.Fatalf("reopen crash copy: %v", err)
			}
			defer func() { _ = crashDB.Close() }()
			var crashGen *freelist.FreelistGenerationV1 = crashDB.idx.Load().allocator.COWGenerationV1()
			if err := crashGen.Validate(); err != nil {
				t.Fatalf("crash copy FreelistGenerationV1.Validate: %v", err)
			}
			gotCrash, err := crashDB.Get([]byte("k-000000"))
			if err != nil {
				t.Fatalf("crashDB.Get: %v", err)
			}
			if !bytes.Equal(gotCrash, bytes.Repeat([]byte{'a'}, len(payload))) {
				t.Fatalf("crashDB.Get(k-000000) mismatch: first=%q want 'a'", gotCrash[:1])
			}
		})
	}
}

func BenchmarkNoWALFast_20KUnsealedOverwrites_IndexHighWater(b *testing.B) {
	const (
		numKeys        = 2048
		unsealedRounds = 20000
		keysPerCommit  = 4
	)
	payload := make([]byte, 256)
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		dir := filepath.Join(b.TempDir(), "db")
		d, err := Open(Options{
			Dir:                    dir,
			Durability:             DurabilityWALOffRelaxed,
			DisableBackgroundPrune: true,
			PostPinLagThreshold:    8,
		})
		if err != nil {
			b.Fatalf("Open: %v", err)
		}
		seed := d.NewBatch()
		for k := 0; k < numKeys; k++ {
			payload[0] = byte('a' + (k % 26))
			if err := seed.Set([]byte(fmt.Sprintf("k-%06d", k)), payload); err != nil {
				b.Fatal(err)
			}
		}
		if err := seed.WriteSync(); err != nil {
			b.Fatal(err)
		}
		_ = seed.Close()
		if err := d.Checkpoint(); err != nil {
			b.Fatal(err)
		}
		livePages := durableIndexLivePagesV1(d.durableRoot.record)
		hold, err := d.acquireRootPublicationBuilderV1()
		if err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
		for r := 0; r < unsealedRounds; r++ {
			batch := d.NewBatch()
			fill := byte('A' + (r % 26))
			for j := range payload {
				payload[j] = fill
			}
			base := (r * keysPerCommit) % numKeys
			for k := 0; k < keysPerCommit; k++ {
				if err := batch.Set([]byte(fmt.Sprintf("k-%06d", (base+k)%numKeys)), payload); err != nil {
					b.Fatal(err)
				}
			}
			if err := batch.Write(); err != nil {
				b.Fatal(err)
			}
			_ = batch.Close()
		}
		b.StopTimer()
		floor := d.PinAndFreelistFloorSnapshot()
		pageCount := d.idx.Load().pager.PageCount()
		b.ReportMetric(float64(livePages), "live_pages")
		b.ReportMetric(float64(floor.HighWater), "high_water_pages")
		b.ReportMetric(float64(pageCount), "pager_pages")
		b.ReportMetric(float64(floor.HighWater)/float64(livePages), "hw_over_live")
		b.ReportMetric(float64(floor.FreeIDs), "free_pages")
		b.ReportMetric(float64(floor.RetiredIDs), "retired_pages")
		hold.Release()
		_ = d.Checkpoint()
		_ = d.Close()
	}
}
