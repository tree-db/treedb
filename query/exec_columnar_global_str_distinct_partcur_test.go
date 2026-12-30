package query

import (
	"context"
	"encoding/binary"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/zeebo/xxh3"
	"treedb.dev/collections"
)

// TestGlobalStrDistinct_PartCurSyncAcrossMixedHashPaths verifies that mixing
// L1d partCur fast-path appends with fallback appendPartitioned/appendPartitionedWithHash
// across 64 KiB slab seals never desyncs wp.partCur from wp.parts[p].buf,
// never double-frees slabs into dictSlabPool64K, and never panics in
// globalStrDistinctPhase2Set.consumeChunkZeroCopy (#1987).
func TestGlobalStrDistinct_PartCurSyncAcrossMixedHashPaths(t *testing.T) {
	const (
		goroutines = 4
		rounds     = 6
		itemsPerG  = 4000
	)

	var wg sync.WaitGroup
	errCh := make(chan error, goroutines)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for r := 0; r < rounds; r++ {
				var curMem, peakMem atomic.Int64
				wp := acquireGlobalStrDistinctWorkerParts(0)
				if wp.cachedCapBytes > 0 {
					tryReserveAtomicMem(&curMem, &peakMem, wp.cachedCapBytes, 0)
				}
				expected := make(map[string]struct{}, itemsPerG)
				for i := 0; i < itemsPerG; i++ {
					// Mix Cyrillic UTF-8 strings (reproducing ClickBench SearchPhrase bytes)
					// and longer strings so 4K -> 16K -> 64K slabs seal multiple times.
					s := fmt.Sprintf("поиск-запрос-%d-%d-%05d-переполнение-буфера-слаба", gid, r, i)
					expected[s] = struct{}{}
					b := []byte(s)
					h := xxh3.Hash(b)
					partIdx := int(h >> globalStrDistinctPartShift)
					recSize := 12 + len(b)

					if i%2 == 0 {
						// Fast partCur path (mirrors useW16COpt && hasPreHashes).
						buf := wp.partCur[partIdx]
						oldLen := len(buf)
						need := oldLen + recSize
						if need <= cap(buf) {
							buf = buf[:need]
							dst := buf[oldLen:need]
							binary.LittleEndian.PutUint64(dst[0:8], h)
							binary.LittleEndian.PutUint32(dst[8:12], uint32(len(b)))
							copy(dst[12:], b)
							wp.partCur[partIdx] = buf
							wp.partRecs[partIdx]++
						} else {
							wp.syncPartCur(partIdx)
							pb := &wp.parts[partIdx]
							wantCap := chooseNextDictSlabCap(len(pb.chunks), cap(pb.buf), recSize, dictSlabTier0Size, dictSlabTier2Size, 0, 0)
							pb.appendChunked(h, b, recSize, wantCap)
							wp.partCur[partIdx] = pb.buf
						}
					} else {
						// Synced fallback path (mirrors appendPartitionedWithHash).
						wp.syncPartCur(partIdx)
						pb := &wp.parts[partIdx]
						if len(pb.buf)+recSize <= cap(pb.buf) {
							pb.appendInline(h, b, recSize)
						} else {
							wantCap := chooseNextDictSlabCap(len(pb.chunks), cap(pb.buf), recSize, dictSlabTier0Size, dictSlabTier2Size, 0, 0)
							pb.appendChunked(h, b, recSize, wantCap)
						}
						wp.partCur[partIdx] = pb.buf
					}
				}
				wp.syncPartCurAll()

				// Consume every partition zero-copy via globalStrDistinctPhase2Set.
				total := 0
				set := acquireGlobalStrDistinctPhase2Set(0)
				for p := 0; p < globalStrDistinctPartCount; p++ {
					pb := &wp.parts[p]
					if pb.count == 0 {
						continue
					}
					set.reset()
					for ci := range pb.chunks {
						ch := &pb.chunks[ci]
						if ch.recs == 0 {
							continue
						}
						cIdx := uint32(len(set.zeroCopyChunks))
						set.zeroCopyChunks = append(set.zeroCopyChunks, ch.data)
						if err := set.consumeChunkZeroCopy(context.Background(), nil, cIdx, ch.data, ch.recs, 0, &curMem, &peakMem); err != nil {
							releaseGlobalStrDistinctPhase2Set(set)
							releaseGlobalStrDistinctWorkerParts(wp, &curMem)
							errCh <- fmt.Errorf("gid=%d round=%d part=%d chunk=%d: %w", gid, r, p, ci, err)
							return
						}
					}
					if pb.curRecs > 0 {
						cIdx := uint32(len(set.zeroCopyChunks))
						set.zeroCopyChunks = append(set.zeroCopyChunks, pb.buf)
						if err := set.consumeChunkZeroCopy(context.Background(), nil, cIdx, pb.buf, pb.curRecs, 0, &curMem, &peakMem); err != nil {
							releaseGlobalStrDistinctPhase2Set(set)
							releaseGlobalStrDistinctWorkerParts(wp, &curMem)
							errCh <- fmt.Errorf("gid=%d round=%d part=%d cur: %w", gid, r, p, err)
							return
						}
					}
					total += len(set.entries)
					clear(set.zeroCopyChunks)
					set.zeroCopyChunks = set.zeroCopyChunks[:0]
					pb.releaseOverflow(&curMem)
				}
				releaseGlobalStrDistinctPhase2Set(set)
				releaseGlobalStrDistinctWorkerParts(wp, &curMem)
				if total != len(expected) {
					errCh <- fmt.Errorf("gid=%d round=%d: distinct=%d want=%d", gid, r, total, len(expected))
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

// TestGlobalStrDistinct_MixedPartsEndToEndParity verifies COUNT(DISTINCT str)
// end-to-end across multi-part columnar data with Cyrillic UTF-8 strings both
// with and without W16C optimization and with PopulateDictHashes enabled/disabled (#1987).
func TestGlobalStrDistinct_MixedPartsEndToEndParity(t *testing.T) {
	ctx := context.Background()
	mgr, col, cleanup := openW15AQ05Collection(t, "hits_distinct_partcur", false)
	defer cleanup()

	const parts = 6
	const rowsPerPart = 3500
	expected := make(map[string]struct{}, parts*rowsPerPart)
	ids := make([][]byte, rowsPerPart)
	docs := make([][]byte, rowsPerPart)
	for p := 0; p < parts; p++ {
		for i := 0; i < rowsPerPart; i++ {
			phrase := fmt.Sprintf("яндекс-поиск-парт%d-ключ%05d-utf8-строка", p, i%2500)
			if i%17 == 0 {
				phrase = ""
			}
			expected[phrase] = struct{}{}
			ids[i] = []byte(fmt.Sprintf("p%d_r%05d", p, i))
			docs[i] = []byte(fmt.Sprintf(`{"SearchPhrase":%q}`, phrase))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("insert part %d: %v", p, err)
		}
	}
	wantDistinct := int64(len(expected))

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{
				{Name: "d", Op: AggCountDistinct, Expr: Field("SearchPhrase")},
			},
		},
	}

	defer func() {
		globalStrDistinctW16COptForceDisable.Store(false)
		columnarDictHashesForceDisable.Store(false)
		globalStrDistinctDictRefForceDisable.Store(false)
		globalStrDistinctDropPreHashesHook.Store(nil)
	}()
	for _, tc := range []struct {
		name          string
		disableW16C   bool
		disableHashes bool
	}{
		{"w16c_with_hashes", false, false},
		{"w16c_without_hashes", false, true},
		{"now16c_with_hashes", true, false},
		{"now16c_without_hashes", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			globalStrDistinctW16COptForceDisable.Store(tc.disableW16C)
			columnarDictHashesForceDisable.Store(tc.disableHashes)
			cp, err := Compile(col, mgr, plan, QueryOptions{
				NullSemantics:  NullSemanticsSQL,
				Workers:        8,
				MaxMemoryBytes: 64 << 20,
			})
			if err != nil {
				t.Fatalf("compile: %v", err)
			}
			for iter := 0; iter < 3; iter++ {
				res, err := cp.Execute(ctx)
				if err != nil {
					t.Fatalf("exec iter=%d: %v", iter, err)
				}
				if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != wantDistinct {
					t.Fatalf("iter=%d: got=%v want=%d", iter, res.Rows, wantDistinct)
				}
			}
		})
	}

	// Regression for #1987: disable dict-ref pinning and alternate hashed -> unhashed
	// -> hashed batches on a single worker so both the inline L1d partCur fast path
	// and the synced fallback appendPartitioned path share the same partitions and
	// seal multiple 4K->16K->64K slabs on one worker.
	t.Run("single_worker_mixed_hashed_unhashed_no_dictref", func(t *testing.T) {
		globalStrDistinctW16COptForceDisable.Store(false)
		columnarDictHashesForceDisable.Store(false)
		globalStrDistinctDictRefForceDisable.Store(true)
		var batchSeq atomic.Int64
		dropOdd := func(batch *collections.ProjectedColumnBatch) bool {
			return batchSeq.Add(1)%2 == 0
		}
		globalStrDistinctDropPreHashesHook.Store(&dropOdd)
		defer func() {
			globalStrDistinctDictRefForceDisable.Store(false)
			globalStrDistinctDropPreHashesHook.Store(nil)
		}()

		cp, err := Compile(col, mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        1,
			MaxMemoryBytes: 64 << 20,
		})
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		for iter := 0; iter < 3; iter++ {
			fastBefore := globalStrDistinctInlineFastBatches.Load()
			fallbackBefore := globalStrDistinctInlineFallbackBatches.Load()
			res, err := cp.Execute(ctx)
			if err != nil {
				t.Fatalf("exec iter=%d: %v", iter, err)
			}
			if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != wantDistinct {
				t.Fatalf("iter=%d: got=%v want=%d", iter, res.Rows, wantDistinct)
			}
			if globalStrDistinctInlineFastBatches.Load() <= fastBefore {
				t.Fatalf("iter=%d: expected inline partCur fast path to run", iter)
			}
			if globalStrDistinctInlineFallbackBatches.Load() <= fallbackBefore {
				t.Fatalf("iter=%d: expected inline fallback appendPartitioned path to run", iter)
			}
		}
	})
}
