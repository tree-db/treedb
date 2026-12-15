package collections

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
)

func makeW7BPreSpillBSONDoc(tb testing.TB, id string, seq int, payloadByte byte, payloadLen int) []byte {
	tb.Helper()
	payload := strings.Repeat(string(payloadByte), payloadLen)
	doc := bson.D{
		{Key: "_id", Value: id},
		{Key: "seq", Value: int64(seq)},
		{Key: "tag", Value: fmt.Sprintf("tag-%05d", seq%97)},
		{Key: "payload", Value: payload},
	}
	raw, err := bson.Marshal(doc)
	if err != nil {
		tb.Fatalf("bson.Marshal(%s): %v", id, err)
	}
	return raw
}

func makeW7BVariedBSONDoc(tb testing.TB, id string, seq int, payloadLen int) []byte {
	tb.Helper()
	// Fast deterministic semi-compressible payload (1 KiB unique varied block
	// tiled to payloadLen) so zstd/snappy does realistic compression work and
	// produces multi-MiB value-log segments without taking seconds under -race.
	blockLen := min(1024, payloadLen)
	block := make([]byte, blockLen)
	x := uint64(seq)*0x9e3779b97f4a7c15 + 0xbf58476d1ce4e5b9
	for i := 0; i < blockLen; i += 8 {
		x ^= x >> 12
		x ^= x << 25
		x ^= x >> 27
		v := x * 0x2545f4914f6cdd1d
		for j := 0; j < 8 && i+j < blockLen; j++ {
			block[i+j] = 'a' + byte((v>>(j*8))%26)
		}
	}
	buf := make([]byte, payloadLen)
	for off := 0; off < payloadLen; off += blockLen {
		copy(buf[off:], block)
	}
	raw, err := bson.Marshal(bson.D{
		{Key: "_id", Value: id},
		{Key: "seq", Value: int64(seq)},
		{Key: "bucket", Value: int32(seq % 64)},
		{Key: "payload", Value: string(buf)},
	})
	if err != nil {
		tb.Fatalf("bson.Marshal(%s): %v", id, err)
	}
	return raw
}

func openW7BPreSpillDB(tb testing.TB, dir string, profile treedb.Profile, maxVlogSeg int64) (*treedb.DB, *backenddb.DB) {
	tb.Helper()
	opts := treedb.OptionsFor(profile, dir)
	opts.MemtableMode = "cow_btree"
	opts.IndexOuterLeavesInValueLog = true
	limits := treedb.StandaloneCOWMemtableLimits()
	// 128 MiB generation + 2 GiB total satisfies cowGenerationDurableBurstDeferRemaining
	// so rollovers during active bursts automatically defer drain and trigger
	// caching.DB's real cowPreSpillLoop() in the background.
	limits.MaxGenerationBytes = 128 << 20
	limits.MaxTotalBytes = 2 << 30
	limits.MaxRetiredBytes = 2 << 30
	limits.MaxInFlightBytes = 512 << 20
	opts.COWMemtableLimits = limits
	opts.ValueLog.PointerThreshold = 256
	if maxVlogSeg > 0 {
		opts.WALMaxSegmentBytes = maxVlogSeg
	}
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.MaxWALBytes = 1 << 40
	owner, err := treedb.Open(opts)
	if err != nil {
		tb.Fatalf("treedb.Open(%v): %v", profile, err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		tb.Fatalf("NativeSemanticBackend(%v): %v", profile, err)
	}
	return owner, backend
}

func inspectW7BPreSpillStats(d *backenddb.DB) (pendingLen, capturedSources, preSpillAttached, readyChunks int, baseRoot uint64) {
	d.WithNativeSemanticStateReadOnly(func(state backenddb.NativeSemanticState) bool {
		ev, ok := state.(*nativeEngineVersion)
		if !ok || ev == nil || ev.collections == nil {
			return true
		}
		ev.collections.Scan(func(_ uint64, c *nativeCollectionState) bool {
			if c == nil || c.domains == nil {
				return true
			}
			for _, name := range [...]string{"primary", "templates"} {
				dom, ok := c.domains.Get(name)
				if !ok || dom == nil {
					continue
				}
				if dom.pending != nil {
					pendingLen += dom.pending.Len()
				}
				if dom.baseRoot != 0 {
					baseRoot = dom.baseRoot
				}
				for pos := dom.captured; pos != nil; pos = pos.older {
					if pos.source == nil {
						continue
					}
					capturedSources++
					if ps := pos.source.preSpill.Load(); ps != nil {
						preSpillAttached++
						readyChunks += ps.readyChunkCount()
					}
				}
			}
			return true
		})
		return true
	})
	return pendingLen, capturedSources, preSpillAttached, readyChunks, baseRoot
}

func waitForW7BPreSpillReady(tb testing.TB, d *backenddb.DB, timeout time.Duration) (captured, attached, ready int) {
	tb.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		_, captured, attached, ready, _ = inspectW7BPreSpillStats(d)
		if attached > 0 && ready > 0 {
			return captured, attached, ready
		}
		time.Sleep(5 * time.Millisecond)
	}
	_, captured, attached, ready, _ = inspectW7BPreSpillStats(d)
	return captured, attached, ready
}

func insertW7BDocsObservingPreSpill(tb testing.TB, d *backenddb.DB, col *Collection, start, count, batchSize int, payloadByte byte, payloadLen int) (ids [][]byte, docs [][]byte, sawPreSpill bool) {
	tb.Helper()
	ids = make([][]byte, count)
	docs = make([][]byte, count)
	for i := 0; i < count; i++ {
		seq := start + i
		id := fmt.Sprintf("doc-%06d", seq)
		ids[i] = []byte(id)
		docs[i] = makeW7BPreSpillBSONDoc(tb, id, seq, payloadByte, payloadLen)
	}
	for off := 0; off < count; off += batchSize {
		end := min(count, off+batchSize)
		if _, err := col.InsertBatch(ids[off:end], docs[off:end]); err != nil {
			tb.Fatalf("InsertBatch[%d:%d]: %v", off, end, err)
		}
		if !sawPreSpill {
			_, _, attached, ready, _ := inspectW7BPreSpillStats(d)
			if attached > 0 && ready > 0 {
				sawPreSpill = true
			}
		}
	}
	return ids, docs, sawPreSpill
}

func TestW7BPreSpillDurableAndRelaxedReopenParity(t *testing.T) {
	profiles := []struct {
		name    string
		profile treedb.Profile
	}{
		{name: "durable", profile: treedb.ProfileCommandWALDurable},
		{name: "relaxed", profile: treedb.ProfileCommandWALRelaxed},
	}

	for _, tc := range profiles {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			owner, d := openW7BPreSpillDB(t, dir, tc.profile, 0)
			mgr := NewCollectionManager(d)
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name: "items",
				Options: CollectionOptions{
					DocumentFormat:               DocumentFormatBSON,
					DisableIndexedWriteMemtables: true,
				},
			}); err != nil {
				_ = owner.Close()
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("items")
			if err != nil {
				_ = owner.Close()
				t.Fatalf("OpenCollection: %v", err)
			}

			// 7,000 docs * 20 KiB (~140 MiB) crosses the 128 MiB MaxGenerationBytes
			// boundary around ~5,000 docs (>4096 nativePreSpillMinEntries), triggering
			// burst deferral and automatic background cowPreSpillLoop execution.
			const totalDocs = 7000
			ids, docs, sawPreSpill := insertW7BDocsObservingPreSpill(t, d, col, 0, totalDocs, 500, 'a', 20<<10)

			if !sawPreSpill {
				_, attached, ready := waitForW7BPreSpillReady(t, d, 2*time.Second)
				sawPreSpill = attached > 0 && ready > 0
			}
			if !sawPreSpill {
				pendingLen, c, a, r, baseRoot := inspectW7BPreSpillStats(d)
				_ = owner.Close()
				t.Fatalf("expected automatic background pre-spill chunks: captured=%d attached=%d ready=%d (pendingLen=%d baseRoot=%d)",
					c, a, r, pendingLen, baseRoot)
			}

			if err := owner.Checkpoint(); err != nil {
				_ = owner.Close()
				t.Fatalf("Checkpoint: %v", err)
			}
			if err := mgr.Close(); err != nil {
				_ = owner.Close()
				t.Fatalf("mgr.Close: %v", err)
			}
			if err := owner.Close(); err != nil {
				t.Fatalf("owner.Close: %v", err)
			}

			// Reopen and verify 100% byte-for-byte parity across every document.
			owner2, d2 := openW7BPreSpillDB(t, dir, tc.profile, 0)
			defer func() { _ = owner2.Close() }()
			mgr2 := NewCollectionManager(d2)
			defer func() { _ = mgr2.Close() }()
			col2, err := mgr2.OpenCollection("items")
			if err != nil {
				t.Fatalf("reopen OpenCollection: %v", err)
			}
			for i := 0; i < totalDocs; i++ {
				got, err := col2.Get(ids[i])
				if err != nil {
					t.Fatalf("reopened Get(%s): %v", ids[i], err)
				}
				if !bytes.Equal(got, docs[i]) {
					t.Fatalf("reopened doc %s mismatch: got len=%d want len=%d", ids[i], len(got), len(docs[i]))
				}
			}
		})
	}
}

func TestW7BPreSpillPartialChunkCheckpointHandoffRace(t *testing.T) {
	dir := t.TempDir()
	owner, d := openW7BPreSpillDB(t, dir, treedb.ProfileCommandWALRelaxed, 0)
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "race_items",
		Options: CollectionOptions{
			DocumentFormat:               DocumentFormatBSON,
			DisableIndexedWriteMemtables: true,
		},
	}); err != nil {
		_ = owner.Close()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("race_items")
	if err != nil {
		_ = owner.Close()
		t.Fatalf("OpenCollection: %v", err)
	}

	// Insert 6,000 varied-payload docs so background pre-spill is actively
	// compressing chunks when Checkpoint() fires immediately after the burst,
	// exercising both Claimed -> <-done and Unclaimed -> Skipped handoff paths.
	const totalDocs = 7000
	ids := make([][]byte, totalDocs)
	docs := make([][]byte, totalDocs)
	for i := 0; i < totalDocs; i++ {
		id := fmt.Sprintf("race-%06d", i)
		ids[i] = []byte(id)
		docs[i] = makeW7BVariedBSONDoc(t, id, i, 20<<10)
	}
	for off := 0; off < totalDocs; off += 500 {
		end := min(totalDocs, off+500)
		if _, err := col.InsertBatch(ids[off:end], docs[off:end]); err != nil {
			_ = owner.Close()
			t.Fatalf("InsertBatch[%d:%d]: %v", off, end, err)
		}
	}

	// Race Checkpoint() immediately against the in-flight background cowPreSpillLoop!
	if err := owner.Checkpoint(); err != nil {
		_ = owner.Close()
		t.Fatalf("Checkpoint during concurrent pre-spill: %v", err)
	}
	if err := mgr.Close(); err != nil {
		_ = owner.Close()
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := owner.Close(); err != nil {
		t.Fatalf("owner.Close: %v", err)
	}

	// Reopen and verify every single document survived the concurrent handoff intact.
	owner2, d2 := openW7BPreSpillDB(t, dir, treedb.ProfileCommandWALRelaxed, 0)
	defer func() { _ = owner2.Close() }()
	mgr2 := NewCollectionManager(d2)
	defer func() { _ = mgr2.Close() }()
	col2, err := mgr2.OpenCollection("race_items")
	if err != nil {
		t.Fatalf("reopen OpenCollection: %v", err)
	}
	for i := 0; i < totalDocs; i++ {
		got, err := col2.Get(ids[i])
		if err != nil {
			t.Fatalf("reopened Get(%s): %v", ids[i], err)
		}
		if !bytes.Equal(got, docs[i]) {
			t.Fatalf("reopened doc %s mismatch", ids[i])
		}
	}
}

func TestW7BPreSpillOverwriteAndDeleteAcrossGenerations(t *testing.T) {
	dir := t.TempDir()
	owner, d := openW7BPreSpillDB(t, dir, treedb.ProfileCommandWALRelaxed, 0)
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "gen_overlay",
		Options: CollectionOptions{
			DocumentFormat:               DocumentFormatBSON,
			DisableIndexedWriteMemtables: true,
		},
	}); err != nil {
		_ = owner.Close()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("gen_overlay")
	if err != nil {
		_ = owner.Close()
		t.Fatalf("OpenCollection: %v", err)
	}

	const totalDocs = 7000
	ids, expected, sawPreSpill := insertW7BDocsObservingPreSpill(t, d, col, 0, totalDocs, 500, 'o', 20<<10)

	if !sawPreSpill {
		_, attached, ready := waitForW7BPreSpillReady(t, d, 2*time.Second)
		sawPreSpill = attached > 0 && ready > 0
	}
	if !sawPreSpill {
		_ = owner.Close()
		t.Fatal("expected pre-spilled chunks before overlay mutations")
	}

	// Overwrite first 500 docs with new payloads in the newer generation.
	const overwriteCount = 500
	for off := 0; off < overwriteCount; off += 100 {
		end := min(overwriteCount, off+100)
		items := make([]UpdateBatchItem, 0, end-off)
		for i := off; i < end; i++ {
			replacement := makeW7BPreSpillBSONDoc(t, string(ids[i]), i+100000, 'n', 2048)
			expected[i] = replacement
			repCopy := replacement
			items = append(items, UpdateBatchItem{
				DocumentID: ids[i],
				Update: func(_ []byte) ([]byte, bool, error) {
					return repCopy, true, nil
				},
			})
		}
		if _, err := col.UpdateBatch(items); err != nil {
			_ = owner.Close()
			t.Fatalf("UpdateBatch[%d:%d]: %v", off, end, err)
		}
	}

	// Delete next 500 docs in the newer generation.
	const deleteStart = overwriteCount
	const deleteCount = 500
	for off := deleteStart; off < deleteStart+deleteCount; off += 100 {
		end := min(deleteStart+deleteCount, off+100)
		if _, err := col.DeleteBatch(ids[off:end]); err != nil {
			_ = owner.Close()
			t.Fatalf("DeleteBatch[%d:%d]: %v", off, end, err)
		}
		for i := off; i < end; i++ {
			expected[i] = nil
		}
	}

	if err := owner.Checkpoint(); err != nil {
		_ = owner.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := mgr.Close(); err != nil {
		_ = owner.Close()
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := owner.Close(); err != nil {
		t.Fatalf("owner.Close: %v", err)
	}

	// Reopen and verify newer overwrites and deletes won over pre-spilled older gen.
	owner2, d2 := openW7BPreSpillDB(t, dir, treedb.ProfileCommandWALRelaxed, 0)
	defer func() { _ = owner2.Close() }()
	mgr2 := NewCollectionManager(d2)
	defer func() { _ = mgr2.Close() }()
	col2, err := mgr2.OpenCollection("gen_overlay")
	if err != nil {
		t.Fatalf("reopen OpenCollection: %v", err)
	}
	for i := 0; i < totalDocs; i++ {
		got, err := col2.Get(ids[i])
		if expected[i] == nil {
			if err != nil {
				t.Fatalf("reopened Get(%s) for deleted doc returned err=%v", ids[i], err)
			}
			if got != nil {
				t.Fatalf("expected deleted doc %s to be absent, got len=%d", ids[i], len(got))
			}
			continue
		}
		if err != nil {
			t.Fatalf("reopened Get(%s): %v", ids[i], err)
		}
		if !bytes.Equal(got, expected[i]) {
			t.Fatalf("reopened doc %s mismatch: got len=%d want len=%d", ids[i], len(got), len(expected[i]))
		}
	}
}

func TestW7BPreSpillCloseWithoutCheckpointAndValueLogGCZeroLeak(t *testing.T) {
	t.Run("close_without_checkpoint", func(t *testing.T) {
		dir := t.TempDir()
		owner, d := openW7BPreSpillDB(t, dir, treedb.ProfileCommandWALRelaxed, 0)
		mgr := NewCollectionManager(d)
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name: "nockpt",
			Options: CollectionOptions{
				DocumentFormat:               DocumentFormatBSON,
				DisableIndexedWriteMemtables: true,
			},
		}); err != nil {
			_ = owner.Close()
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("nockpt")
		if err != nil {
			_ = owner.Close()
			t.Fatalf("OpenCollection: %v", err)
		}

		_, _, sawPreSpill := insertW7BDocsObservingPreSpill(t, d, col, 0, 7000, 500, 'c', 20<<10)
		if !sawPreSpill {
			_, attached, ready := waitForW7BPreSpillReady(t, d, 2*time.Second)
			sawPreSpill = attached > 0 && ready > 0
		}
		if !sawPreSpill {
			_ = owner.Close()
			t.Fatal("expected pre-spilled chunks before close")
		}

		// Close directly WITHOUT calling Checkpoint(). COW budget Close() inside
		// owner.Close() fails if any nativePendingSource or pre-spill reference leaked.
		if err := mgr.Close(); err != nil {
			_ = owner.Close()
			t.Fatalf("mgr.Close: %v", err)
		}
		if err := owner.Close(); err != nil {
			t.Fatalf("owner.Close without checkpoint (must have zero ref leaks): %v", err)
		}
	})

	t.Run("overwrite_checkpoint_and_vlog_gc", func(t *testing.T) {
		dir := t.TempDir()
		// 4 MiB segments so pre-spilled varied-payload segments rotate and
		// become fully unreferenced and reclaimable by ValueLogGC once pins release.
		owner, d := openW7BPreSpillDB(t, dir, treedb.ProfileCommandWALRelaxed, 4<<20)
		mgr := NewCollectionManager(d)
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name: "gc_test",
			Options: CollectionOptions{
				DocumentFormat:               DocumentFormatBSON,
				DisableIndexedWriteMemtables: true,
			},
		}); err != nil {
			_ = owner.Close()
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("gc_test")
		if err != nil {
			_ = mgr.Close()
			_ = owner.Close()
			t.Fatalf("OpenCollection: %v", err)
		}

		const totalDocs = 7000
		ids := make([][]byte, totalDocs)
		docs := make([][]byte, totalDocs)
		for i := 0; i < totalDocs; i++ {
			id := fmt.Sprintf("gc-%06d", i)
			ids[i] = []byte(id)
			docs[i] = makeW7BVariedBSONDoc(t, id, i, 20<<10)
		}
		sawPreSpill := false
		for off := 0; off < totalDocs; off += 500 {
			end := min(totalDocs, off+500)
			if _, err := col.InsertBatch(ids[off:end], docs[off:end]); err != nil {
				t.Fatalf("InsertBatch[%d:%d]: %v", off, end, err)
			}
			_, _, attached, ready, _ := inspectW7BPreSpillStats(d)
			if attached > 0 && ready > 0 {
				sawPreSpill = true
			}
		}

		if !sawPreSpill {
			_, attached, ready := waitForW7BPreSpillReady(t, d, 2*time.Second)
			if attached > 0 && ready > 0 {
				sawPreSpill = true
			}
		}
		if !sawPreSpill {
			pendingLen, captured, attached, ready, baseRoot := inspectW7BPreSpillStats(d)
			t.Fatalf("expected pre-spilled chunks: captured=%d attached=%d ready=%d pendingLen=%d baseRoot=%d",
				captured, attached, ready, pendingLen, baseRoot)
		}

		// Delete all docs and checkpoint so pre-spilled segments are unreferenced
		// and all old nativePendingSource refs (and their FileID pins) are released.
		for off := 0; off < totalDocs; off += 500 {
			end := min(totalDocs, off+500)
			if _, err := col.DeleteBatch(ids[off:end]); err != nil {
				t.Fatalf("DeleteBatch[%d:%d]: %v", off, end, err)
			}
		}
		if err := owner.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		if err := d.JoinNativeSemanticCleanup(); err != nil {
			t.Fatalf("JoinNativeSemanticCleanup: %v", err)
		}

		gcStats, err := d.ValueLogGC(context.Background(), backenddb.ValueLogGCOptions{})
		if err != nil {
			t.Fatalf("ValueLogGC (live): %v", err)
		}
		if gcStats.SegmentsProtected != 0 {
			t.Fatalf("expected zero protected value-log segments after checkpoint+cleanup (pre-spill pins leaked), got %+v", gcStats)
		}
		if gcStats.SegmentsReferenced != 0 {
			t.Fatalf("expected zero referenced value-log segments after deleting all docs, got %+v", gcStats)
		}

		// Close and reopen so active lane segments become sealed and ValueLogGC
		// physically deletes the unreferenced pre-spilled segments.
		if err := mgr.Close(); err != nil {
			t.Fatalf("mgr.Close: %v", err)
		}
		if err := owner.Close(); err != nil {
			t.Fatalf("owner.Close: %v", err)
		}
		owner2, d2 := openW7BPreSpillDB(t, dir, treedb.ProfileCommandWALRelaxed, 4<<20)
		defer func() { _ = owner2.Close() }()
		gcStats2, err := d2.ValueLogGC(context.Background(), backenddb.ValueLogGCOptions{})
		if err != nil {
			t.Fatalf("ValueLogGC (reopened): %v", err)
		}
		if gcStats2.SegmentsDeleted == 0 {
			t.Fatalf("expected ValueLogGC to delete unreferenced pre-spilled segments, got %+v", gcStats2)
		}
	})
}

func BenchmarkW7BDurableBurstCheckpoint(b *testing.B) {
	const (
		totalDocs  = 14000
		batchSize  = 500
		payloadLen = 20 << 10
	)
	ids := make([][]byte, totalDocs)
	docs := make([][]byte, totalDocs)
	for i := 0; i < totalDocs; i++ {
		id := fmt.Sprintf("bench-%06d", i)
		ids[i] = []byte(id)
		docs[i] = makeW7BVariedBSONDoc(b, id, i, payloadLen)
	}

	for _, mode := range []struct {
		name            string
		disablePreSpill bool
	}{
		{name: "prespill_off", disablePreSpill: true},
		{name: "prespill_on", disablePreSpill: false},
	} {
		b.Run(mode.name, func(b *testing.B) {
			prev := testDisableNativePreSpill.Swap(mode.disablePreSpill)
			defer testDisableNativePreSpill.Store(prev)

			var totalFG time.Duration
			var totalCkpt time.Duration
			b.ResetTimer()
			for iter := 0; iter < b.N; iter++ {
				b.StopTimer()
				dir := b.TempDir()
				owner, d := openW7BPreSpillDB(b, dir, treedb.ProfileCommandWALDurable, 0)
				mgr := NewCollectionManager(d)
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name: "bench_items",
					Options: CollectionOptions{
						DocumentFormat:               DocumentFormatBSON,
						DisableIndexedWriteMemtables: true,
					},
				}); err != nil {
					_ = owner.Close()
					b.Fatalf("CreateCollection: %v", err)
				}
				col, err := mgr.OpenCollection("bench_items")
				if err != nil {
					_ = owner.Close()
					b.Fatalf("OpenCollection: %v", err)
				}
				b.StartTimer()

				fgStart := time.Now()
				for off := 0; off < totalDocs; off += batchSize {
					end := min(totalDocs, off+batchSize)
					if _, err := col.InsertBatch(ids[off:end], docs[off:end]); err != nil {
						b.Fatalf("InsertBatch: %v", err)
					}
				}
				fgDur := time.Since(fgStart)

				ckptStart := time.Now()
				if err := owner.Checkpoint(); err != nil {
					b.Fatalf("Checkpoint: %v", err)
				}
				ckptDur := time.Since(ckptStart)

				totalFG += fgDur
				totalCkpt += ckptDur

				b.StopTimer()
				_ = mgr.Close()
				if err := owner.Close(); err != nil {
					b.Fatalf("owner.Close: %v", err)
				}
			}
			b.StopTimer()
			avgFG := totalFG / time.Duration(b.N)
			avgCkpt := totalCkpt / time.Duration(b.N)
			settled := avgFG + avgCkpt
			b.ReportMetric(float64(avgFG.Microseconds())/1000.0, "fg_ms/op")
			b.ReportMetric(float64(avgCkpt.Microseconds())/1000.0, "ckpt_ms/op")
			if settled > 0 {
				b.ReportMetric(float64(totalDocs)/settled.Seconds(), "settled_docs/s")
			}
		})
	}
}

// Keep unused imports clean if needed.
var (
	_ sync.WaitGroup
	_ atomic.Bool
)
