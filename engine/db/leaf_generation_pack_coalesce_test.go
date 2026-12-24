package db

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/engine/page"
	"treedb.dev/internal/adaptive"
	"treedb.dev/internal/node"
	"treedb.dev/internal/zipper"
)

type outerLeafTreeCensus struct {
	internalPages  int
	height1Pages   int
	height2Plus    int
	outerLeaves    int
	emptyLeaves    int
	leavesBelow10  int
	leavesBelow50  int
	totalLeafUsed  int64
	avgLeafFillPct float64
	indexBytes     int64
	leafVLogBytes  int64
	totalBytes     int64
}

func collectOuterLeafTreeCensus(t *testing.T, db *DB) outerLeafTreeCensus {
	t.Helper()
	var c outerLeafTreeCensus
	snap := db.AcquireSnapshot()
	if snap == nil || snap.idx == nil || snap.state == nil {
		t.Fatal("missing snapshot")
	}
	defer func() { _ = snap.Close() }()

	visited := make(map[uint64]struct{})
	var walk func(id uint64)
	walk = func(id uint64) {
		if id == 0 {
			return
		}
		if _, ok := visited[id]; ok {
			return
		}
		visited[id] = struct{}{}
		data, err := snap.idx.pager.Get(id)
		if err != nil {
			t.Fatalf("pager.Get(%d): %v", id, err)
		}
		n := node.NewNodeView(data)
		switch n.Type() {
		case page.PageTypePrimaryDirectory:
			dir, err := node.DecodePrimaryDirectory(data)
			if err != nil {
				t.Fatalf("DecodePrimaryDirectory(%d): %v", id, err)
			}
			base, _ := dir.Base()
			walk(base.Ref.Page)
		case page.PageTypeInternal:
			c.internalPages++
			hasLeafLog := false
			count := n.Count()
			for i := uint16(0); i < count; i++ {
				_, ref, err := n.GetInternalEntryRefView(i)
				if err != nil {
					t.Fatalf("GetInternalEntryRefView(%d,%d): %v", id, i, err)
				}
				if ref.Kind == page.ChildRefLeafLog {
					hasLeafLog = true
					c.outerLeaves++
					raw, err := snap.reader.ReadUnsafe(ref.Log.ValuePtr())
					if err != nil {
						t.Fatalf("ReadUnsafe(%+v): %v", ref.Log, err)
					}
					ln := node.NewNodeView(raw)
					free := ln.FreeSpace()
					used := page.PageSize - free
					if used < 0 {
						used = 0
					}
					c.totalLeafUsed += int64(used)
					if ln.Count() == 0 {
						c.emptyLeaves++
					}
					if used*10 < page.PageSize {
						c.leavesBelow10++
					}
					if free > page.PageSize/2 {
						c.leavesBelow50++
					}
				} else {
					walk(ref.Page)
				}
			}
			if hasLeafLog {
				c.height1Pages++
			} else {
				c.height2Plus++
			}
		}
	}
	walk(snap.state.RootPageID)
	if c.outerLeaves > 0 {
		c.avgLeafFillPct = 100.0 * float64(c.totalLeafUsed) / float64(int64(c.outerLeaves)*int64(page.PageSize))
	}
	usage, err := db.compactStorageUsage()
	if err != nil {
		t.Fatalf("compactStorageUsage: %v", err)
	}
	for _, u := range usage {
		switch u.Name {
		case "index":
			c.indexBytes = u.Bytes
		case "leaf_vlog":
			c.leafVLogBytes = u.Bytes
		case "total":
			c.totalBytes = u.Bytes
		}
	}
	return c
}

func makeUUIDKey(prefix string, rng *rand.Rand) []byte {
	var buf [16]byte
	binary.BigEndian.PutUint64(buf[0:8], rng.Uint64())
	binary.BigEndian.PutUint64(buf[8:16], rng.Uint64())
	out := make([]byte, len(prefix)+16)
	copy(out, prefix)
	copy(out[len(prefix):], buf[:])
	return out
}

func runOuterLeafLifecycleArm(t *testing.T, name string, numInitial int, batchSize int, enable04A bool, enable499 bool, verifyExact bool) (
	afterIngest outerLeafTreeCensus,
	afterPruneReinsert outerLeafTreeCensus,
	afterCompact outerLeafTreeCensus,
	writeDur time.Duration,
	compactDur time.Duration,
) {
	t.Helper()
	restore04A := zipper.SetBalancedInteriorSplitDisabledForTest(!enable04A)
	defer restore04A()
	restore499 := SetLeafGenerationPackCoalesceDisabledForTest(!enable499)
	defer restore499()

	dir := t.TempDir()
	opts := Options{
		Dir:                            dir,
		IndexOuterLeavesInValueLog:     true,
		IndexColumnarLeaves:            true,
		IndexPackedValuePtr:            true,
		LeafPrefixCompression:          true,
		IndexInternalPrefixCompression: true,
		IndexInternalCompactChildRefs:  true,
		IndexShortestSeparators:        true,
		Durability:                     DurabilityWALOffRelaxed,
	}
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("%s: Open: %v", name, err)
	}
	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	db.SetLeafPageLog(leafLog)

	rng := rand.New(rand.NewSource(20260499))
	var expected map[string][]byte
	if verifyExact {
		expected = make(map[string][]byte, numInitial*2)
	}
	primaryKeys := make([][]byte, 0, numInitial)
	secondaryKeys := make([][]byte, 0, numInitial)

	primaryValBuf := make([]byte, 128)
	secondaryValBuf := make([]byte, 16)

	writeStart := time.Now()
	// Phase 1: Initial UUID-keyed primary + secondary ingest.
	for off := 0; off < numInitial; off += batchSize {
		end := off + batchSize
		if end > numInitial {
			end = numInitial
		}
		b := db.NewBatch()
		for i := off; i < end; i++ {
			pk := makeUUIDKey("spans/primary/", rng)
			sk := makeUUIDKey("spans/index/tenant_id/", rng)
			primaryKeys = append(primaryKeys, pk)
			secondaryKeys = append(secondaryKeys, sk)
			copy(primaryValBuf, `{"trace":"`)
			copy(primaryValBuf[10:26], pk[len(pk)-16:])
			binary.LittleEndian.PutUint64(primaryValBuf[26:34], uint64(i))
			binary.LittleEndian.PutUint64(primaryValBuf[34:42], rng.Uint64())
			copy(primaryValBuf[42:], `","status":"ok","service":"treedb-mcp","model":"claude-sonnet","tokens":1234,"ms":42}`)
			copy(secondaryValBuf, pk[len(pk)-16:])
			pv := primaryValBuf
			sv := secondaryValBuf
			if verifyExact {
				pv = append([]byte(nil), primaryValBuf...)
				sv = append([]byte(nil), secondaryValBuf...)
			}
			if err := b.Set(pk, pv); err != nil {
				t.Fatalf("%s: Set pk: %v", name, err)
			}
			if err := b.Set(sk, sv); err != nil {
				t.Fatalf("%s: Set sk: %v", name, err)
			}
			if verifyExact {
				expected[string(pk)] = pv
				expected[string(sk)] = sv
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("%s: Write phase 1: %v", name, err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("%s: Close batch: %v", name, err)
		}
	}
	if err := leafLog.Flush(); err != nil {
		t.Fatalf("%s: leafLog.Flush: %v", name, err)
	}
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("%s: RefreshValueLogSet after ingest: %v", name, err)
	}
	afterIngest = collectOuterLeafTreeCensus(t, db)

	// Phase 2: Prune/delete 50% of keys (simulating TTL / retention pruning).
	for off := 0; off < numInitial; off += batchSize {
		end := off + batchSize
		if end > numInitial {
			end = numInitial
		}
		b := db.NewBatch()
		for i := off; i < end; i += 2 {
			if err := b.Delete(primaryKeys[i]); err != nil {
				t.Fatalf("%s: Delete pk: %v", name, err)
			}
			if err := b.Delete(secondaryKeys[i]); err != nil {
				t.Fatalf("%s: Delete sk: %v", name, err)
			}
			if verifyExact {
				delete(expected, string(primaryKeys[i]))
				delete(expected, string(secondaryKeys[i]))
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("%s: Write phase 2: %v", name, err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("%s: Close batch: %v", name, err)
		}
	}

	// Phase 3: Re-insert 50% fresh UUID keys.
	numReinsert := numInitial / 2
	for off := 0; off < numReinsert; off += batchSize {
		end := off + batchSize
		if end > numReinsert {
			end = numReinsert
		}
		b := db.NewBatch()
		for i := off; i < end; i++ {
			pk := makeUUIDKey("spans/primary/", rng)
			sk := makeUUIDKey("spans/index/tenant_id/", rng)
			copy(primaryValBuf, `{"trace":"`)
			copy(primaryValBuf[10:26], pk[len(pk)-16:])
			binary.LittleEndian.PutUint64(primaryValBuf[26:34], uint64(numInitial+i))
			binary.LittleEndian.PutUint64(primaryValBuf[34:42], rng.Uint64())
			copy(primaryValBuf[42:], `","status":"ok","service":"treedb-mcp","model":"claude-sonnet","tokens":1234,"ms":42}`)
			copy(secondaryValBuf, pk[len(pk)-16:])
			pv := primaryValBuf
			sv := secondaryValBuf
			if verifyExact {
				pv = append([]byte(nil), primaryValBuf...)
				sv = append([]byte(nil), secondaryValBuf...)
			}
			if err := b.Set(pk, pv); err != nil {
				t.Fatalf("%s: Set pk phase 3: %v", name, err)
			}
			if err := b.Set(sk, sv); err != nil {
				t.Fatalf("%s: Set sk phase 3: %v", name, err)
			}
			if verifyExact {
				expected[string(pk)] = pv
				expected[string(sk)] = sv
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("%s: Write phase 3: %v", name, err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("%s: Close batch: %v", name, err)
		}
	}
	writeDur = time.Since(writeStart)
	if err := leafLog.Sync(); err != nil {
		t.Fatalf("%s: leafLog.Sync: %v", name, err)
	}
	if err := leafLog.Close(); err != nil {
		t.Fatalf("%s: leafLog.Close: %v", name, err)
	}
	db.SetLeafPageLog(nil)
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("%s: RefreshValueLogSet: %v", name, err)
	}
	afterPruneReinsert = collectOuterLeafTreeCensus(t, db)

	// Phase 4: CompactStorage (LeafGenerationPack + LeafGenerationGC + VacuumIndexOnline).
	verifyRefusal := packRefusalWitness(t, db)
	compactStart := time.Now()
	stats, err := db.CompactStorage(context.Background(), CompactStorageOptions{
		Mode: CompactStorageExhaustive,
	})
	if verifyRefusal != nil {
		requirePackRefusal(t, err)
		verifyRefusal(db)
	} else if err != nil {
		t.Fatalf("%s: CompactStorage: %v", name, err)
	}
	compactDur = time.Since(compactStart)
	_ = stats
	afterCompact = collectOuterLeafTreeCensus(t, db)

	if err := db.Close(); err != nil {
		t.Fatalf("%s: Close: %v", name, err)
	}

	// Reopen and verify exact contents.
	db2, err := Open(opts)
	if err != nil {
		t.Fatalf("%s: Reopen: %v", name, err)
	}
	defer func() { _ = db2.Close() }()

	it, err := db2.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("%s: Iterator: %v", name, err)
	}
	gotCount := 0
	for ; it.Valid(); it.Next() {
		gotCount++
		if verifyExact {
			wantV, ok := expected[string(it.Key())]
			if !ok {
				t.Fatalf("%s: unexpected key after reopen", name)
			}
			if !bytes.Equal(it.Value(), wantV) {
				t.Fatalf("%s: value mismatch after reopen", name)
			}
		}
	}
	if err := it.Error(); err != nil {
		t.Fatalf("%s: Iterator error: %v", name, err)
	}
	if err := it.Close(); err != nil {
		t.Fatalf("%s: Iterator close: %v", name, err)
	}
	wantCount := numInitial * 2
	if verifyExact {
		wantCount = len(expected)
	}
	if gotCount != wantCount {
		t.Fatalf("%s: reopen key count mismatch: got=%d want=%d", name, gotCount, wantCount)
	}
	return afterIngest, afterPruneReinsert, afterCompact, writeDur, compactDur
}

func TestOuterLeafCoalesce_SparsePackAndReopen(t *testing.T) {
	// Small deterministic functional + reopen + exact map-differential test
	// verifying that Repair (#499) and Combined (04A + #499) dramatically reduce
	// outer-leaf count and leaf_vlog/index size while preserving every key/value.
	_, stockPre, stockPost, _, _ := runOuterLeafLifecycleArm(t, "Stock", 4000, 400, false, false, true)
	_, repairPre, repairPost, _, _ := runOuterLeafLifecycleArm(t, "Repair(#499)", 4000, 400, false, true, true)
	_, combPre, combPost, _, _ := runOuterLeafLifecycleArm(t, "Combined(04A+#499)", 4000, 400, true, true, true)

	t.Logf("Stock:    pre leaves=%d (fill=%.1f%%) -> post leaves=%d (fill=%.1f%%) index=%dB leaf_vlog=%dB",
		stockPre.outerLeaves, stockPre.avgLeafFillPct, stockPost.outerLeaves, stockPost.avgLeafFillPct, stockPost.indexBytes, stockPost.leafVLogBytes)
	t.Logf("Repair:   pre leaves=%d (fill=%.1f%%) -> post leaves=%d (fill=%.1f%%) index=%dB leaf_vlog=%dB",
		repairPre.outerLeaves, repairPre.avgLeafFillPct, repairPost.outerLeaves, repairPost.avgLeafFillPct, repairPost.indexBytes, repairPost.leafVLogBytes)
	t.Logf("Combined: pre leaves=%d (fill=%.1f%%) -> post leaves=%d (fill=%.1f%%) index=%dB leaf_vlog=%dB",
		combPre.outerLeaves, combPre.avgLeafFillPct, combPost.outerLeaves, combPost.avgLeafFillPct, combPost.indexBytes, combPost.leafVLogBytes)

	if noPackPromotion() {
		if stockPre.outerLeaves != stockPost.outerLeaves || repairPre.outerLeaves != repairPost.outerLeaves || combPre.outerLeaves != combPost.outerLeaves {
			t.Fatal("unsupported promotion changed outer leaf count")
		}
		if combPre.outerLeaves >= stockPre.outerLeaves*3/4 {
			t.Fatal("prevention did not reduce sparse leaves")
		}
		return
	}
	if repairPost.outerLeaves >= stockPost.outerLeaves/2 {
		t.Fatalf("expected Repair (#499) to cut outer leaves by >2x: repair=%d stock=%d", repairPost.outerLeaves, stockPost.outerLeaves)
	}
	if repairPost.avgLeafFillPct < 75.0 {
		t.Fatalf("expected Repair (#499) post-compact leaf fill >= 75%%, got %.1f%%", repairPost.avgLeafFillPct)
	}
	if combPre.outerLeaves >= stockPre.outerLeaves*3/4 {
		t.Fatalf("expected Prevention (04A) to cut pre-compact outer leaves substantially: combined=%d stock=%d", combPre.outerLeaves, stockPre.outerLeaves)
	}
	if combPost.avgLeafFillPct < 75.0 {
		t.Fatalf("expected Combined post-compact leaf fill >= 75%%, got %.1f%%", combPost.avgLeafFillPct)
	}
}

// TestOuterLeafLifecycle4ArmMatrix runs the sustained insert + 50% prune +
// re-insert + CompactStorage 4-arm comparison when TREEDB_RUN_499_MATRIX=1.
func TestOuterLeafLifecycle4ArmMatrix(t *testing.T) {
	if os.Getenv("TREEDB_RUN_499_MATRIX") != "1" {
		t.Skip("set TREEDB_RUN_499_MATRIX=1 to run the 4-arm 200k lifecycle benchmark")
	}
	const numInitial = 100_000 // 100k primary + 100k secondary = 200k initial keys, 100k deleted, 100k re-inserted (400k total ops)
	const batchSize = 2_000

	arms := []struct {
		name      string
		enable04A bool
		enable499 bool
	}{
		{name: "Stock", enable04A: false, enable499: false},
		{name: "Prevention (04A)", enable04A: true, enable499: false},
		{name: "Repair (#499)", enable04A: false, enable499: true},
		{name: "Combined (04A+#499)", enable04A: true, enable499: true},
	}

	t.Logf("=== 4-Arm Sustained Insert+Prune+Reinsert+CompactStorage Matrix (initial=%dk keys, 50%% prune, 50%% reinsert) ===", (numInitial*2)/1000)
	for _, arm := range arms {
		ingest, pre, post, wDur, cDur := runOuterLeafLifecycleArm(t, arm.name, numInitial, batchSize, arm.enable04A, arm.enable499, false)
		opsPerSec := float64(numInitial*4) / wDur.Seconds()
		t.Logf("%-20s | write=%.2fs (%.0f ops/s) compact=%.2fs | ingest: leaves=%d fill=%.1f%% (<10%%=%d) | pre: leaves=%d fill=%.1f%% idx=%.2fMiB vlog=%.2fMiB | post: leaves=%d fill=%.1f%% (<50%%=%d) H1=%d H2+=%d idx=%.2fMiB vlog=%.2fMiB",
			arm.name,
			wDur.Seconds(), opsPerSec, cDur.Seconds(),
			ingest.outerLeaves, ingest.avgLeafFillPct, ingest.leavesBelow10,
			pre.outerLeaves, pre.avgLeafFillPct, float64(pre.indexBytes)/(1024*1024), float64(pre.leafVLogBytes)/(1024*1024),
			post.outerLeaves, post.avgLeafFillPct, post.leavesBelow50, post.height1Pages, post.height2Plus,
			float64(post.indexBytes)/(1024*1024), float64(post.leafVLogBytes)/(1024*1024),
		)
	}
}

func TestOuterLeafCoalesce_EmptyLeavesDroppedSafely(t *testing.T) {
	restore04A := zipper.SetBalancedInteriorSplitDisabledForTest(true)
	defer restore04A()
	restore499 := SetLeafGenerationPackCoalesceDisabledForTest(false)
	defer restore499()

	dir := t.TempDir()
	opts := Options{
		Dir:                            dir,
		IndexOuterLeavesInValueLog:     true,
		IndexColumnarLeaves:            true,
		IndexPackedValuePtr:            true,
		LeafPrefixCompression:          true,
		IndexInternalPrefixCompression: true,
		IndexInternalCompactChildRefs:  true,
		IndexShortestSeparators:        true,
		Durability:                     DurabilityWALOffRelaxed,
	}
	db, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	db.SetLeafPageLog(leafLog)

	// Write 500 keys, then delete 90% of them (including contiguous ranges that
	// empty entire outer leaves), then CompactStorage and verify remaining keys.
	val := bytes.Repeat([]byte("v"), 100)
	b := db.NewBatch()
	for i := 0; i < 500; i++ {
		if err := b.Set([]byte(fmt.Sprintf("k/%06d", i)), val); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Write(); err != nil {
		t.Fatal(err)
	}
	_ = b.Close()

	b = db.NewBatch()
	for i := 0; i < 450; i++ {
		if err := b.Delete([]byte(fmt.Sprintf("k/%06d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Write(); err != nil {
		t.Fatal(err)
	}
	_ = b.Close()

	if err := leafLog.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := leafLog.Close(); err != nil {
		t.Fatal(err)
	}
	db.SetLeafPageLog(nil)
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatal(err)
	}

	verifyRefusal := packRefusalWitness(t, db)
	if _, err := db.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageExhaustive}); verifyRefusal != nil {
		requirePackRefusal(t, err)
		verifyRefusal(db)
	} else if err != nil {
		t.Fatal(err)
	}

	c := collectOuterLeafTreeCensus(t, db)
	if !noPackPromotion() && c.emptyLeaves != 0 {
		t.Fatalf("expected 0 empty outer leaves after coalescing, got %d", c.emptyLeaves)
	}
	it, err := db.Iterator(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = it.Close() }()
	count := 0
	for ; it.Valid(); it.Next() {
		wantKey := fmt.Sprintf("k/%06d", 450+count)
		if string(it.Key()) != wantKey {
			t.Fatalf("key mismatch at %d: got=%q want=%q", count, string(it.Key()), wantKey)
		}
		count++
	}
	if count != 50 {
		t.Fatalf("expected 50 remaining keys, got %d", count)
	}
	_ = filepath.Join(dir, indexFileName)
}

func TestOuterLeafCoalesce_BoundedStreamHeap(t *testing.T) {
	restore04A := zipper.SetBalancedInteriorSplitDisabledForTest(true)
	defer restore04A()
	restore499 := SetLeafGenerationPackCoalesceDisabledForTest(false)
	defer restore499()

	numKeys := 30_000
	if raw := os.Getenv("TREEDB_502_KEYS"); raw != "" {
		if parsed, err := strconv.Atoi(raw); err == nil && parsed > 0 {
			numKeys = parsed
		}
	}
	const batchSize = 2_000

	dir := t.TempDir()
	opts := Options{
		Dir:                            dir,
		IndexOuterLeavesInValueLog:     true,
		IndexColumnarLeaves:            true,
		IndexPackedValuePtr:            true,
		LeafPrefixCompression:          true,
		IndexInternalPrefixCompression: true,
		IndexInternalCompactChildRefs:  true,
		IndexShortestSeparators:        true,
		LeafPageReadCacheEntries:       -1,
		Durability:                     DurabilityWALOffRelaxed,
	}
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	db.SetLeafPageLog(leafLog)

	rng := rand.New(rand.NewSource(20260502))
	valBuf := make([]byte, 450)
	for i := range valBuf {
		valBuf[i] = byte('a' + (i % 26))
	}
	keys := make([][]byte, 0, numKeys)
	for off := 0; off < numKeys; off += batchSize {
		end := off + batchSize
		if end > numKeys {
			end = numKeys
		}
		b := db.NewBatch()
		for i := off; i < end; i++ {
			k := makeUUIDKey("traces/span/", rng)
			keys = append(keys, k)
			binary.LittleEndian.PutUint64(valBuf[0:8], uint64(i))
			if err := b.Set(k, valBuf); err != nil {
				t.Fatalf("Set: %v", err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write: %v", err)
		}
		_ = b.Close()
	}
	// Delete 1/3 of keys so we have a mix of sparse (coalesced) and dense (passthrough) leaves.
	for off := 0; off < numKeys; off += batchSize {
		end := off + batchSize
		if end > numKeys {
			end = numKeys
		}
		b := db.NewBatch()
		for i := off; i < end; i += 3 {
			if err := b.Delete(keys[i]); err != nil {
				t.Fatalf("Delete: %v", err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write delete: %v", err)
		}
		_ = b.Close()
	}
	keys = nil

	if err := leafLog.Sync(); err != nil {
		t.Fatalf("leafLog.Sync: %v", err)
	}
	if err := leafLog.Close(); err != nil {
		t.Fatalf("leafLog.Close: %v", err)
	}
	db.SetLeafPageLog(nil)
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	preCensus := collectOuterLeafTreeCensus(t, db)
	runtime.GC()
	var beforeMS runtime.MemStats
	runtime.ReadMemStats(&beforeMS)

	var (
		peakHeapAlloc atomic.Uint64
		peakHeapInuse atomic.Uint64
		stopSample    atomic.Bool
	)
	peakHeapAlloc.Store(beforeMS.HeapAlloc)
	peakHeapInuse.Store(beforeMS.HeapInuse)
	doneSample := make(chan struct{})
	go func() {
		defer close(doneSample)
		var ms runtime.MemStats
		for !stopSample.Load() {
			runtime.ReadMemStats(&ms)
			for {
				cur := peakHeapAlloc.Load()
				if ms.HeapAlloc <= cur || peakHeapAlloc.CompareAndSwap(cur, ms.HeapAlloc) {
					break
				}
			}
			for {
				cur := peakHeapInuse.Load()
				if ms.HeapInuse <= cur || peakHeapInuse.CompareAndSwap(cur, ms.HeapInuse) {
					break
				}
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()

	verifyRefusal := packRefusalWitness(t, db)
	start := time.Now()
	_, err = db.CompactStorage(context.Background(), CompactStorageOptions{
		Mode: CompactStorageExhaustive,
	})
	dur := time.Since(start)
	stopSample.Store(true)
	<-doneSample
	if verifyRefusal != nil {
		requirePackRefusal(t, err)
		verifyRefusal(db)
	} else if err != nil {
		t.Fatalf("CompactStorage: %v", err)
	}

	var afterMS runtime.MemStats
	runtime.ReadMemStats(&afterMS)
	postCensus := collectOuterLeafTreeCensus(t, db)

	peakAllocDelta := int64(peakHeapAlloc.Load()) - int64(beforeMS.HeapAlloc)
	peakInuseDelta := int64(peakHeapInuse.Load()) - int64(beforeMS.HeapInuse)
	totalAllocDelta := afterMS.TotalAlloc - beforeMS.TotalAlloc
	t.Logf("keys=%d pre_leaves=%d (H1=%d fill=%.1f%%) -> post_leaves=%d (H1=%d fill=%.1f%%) dur=%v peakHeapAllocDelta=%.2fMiB peakHeapInuseDelta=%.2fMiB totalAlloc=%.2fMiB",
		numKeys,
		preCensus.outerLeaves, preCensus.height1Pages, preCensus.avgLeafFillPct,
		postCensus.outerLeaves, postCensus.height1Pages, postCensus.avgLeafFillPct,
		dur.Round(time.Millisecond),
		float64(peakAllocDelta)/(1024*1024),
		float64(peakInuseDelta)/(1024*1024),
		float64(totalAllocDelta)/(1024*1024),
	)
}

func TestLeafGenerationPackPointers_PerFileMaxAndInvalidPreserved(t *testing.T) {
	ctx := &leafRefRewriteCtx{}
	// Record many pointers across 2 files; only max frontier per file should be kept.
	for i := uint64(0); i < 1000; i++ {
		ctx.recordEmittedLeafPtr(page.LeafLogPtr{FileID: 7, Offset: i * 128, RecordLengthHint: 128})
		ctx.recordEmittedLeafPtr(page.LeafLogPtr{FileID: 9, Offset: i * 256, RecordLengthHint: 256})
	}
	// Also record a pointer in leafPtrMap with a higher frontier for file 7 and a new file 11.
	ctx.storeLeafPtrRemap(
		page.LeafLogPtr{FileID: 1, Offset: 0, RecordLengthHint: 64},
		page.LeafLogChildRef(page.LeafLogPtr{FileID: 7, Offset: 999999, RecordLengthHint: 512}),
	)
	ctx.storeLeafPtrRemap(
		page.LeafLogPtr{FileID: 1, Offset: 64, RecordLengthHint: 64},
		page.LeafLogChildRef(page.LeafLogPtr{FileID: 11, Offset: 4096, RecordLengthHint: 1024}),
	)
	ptrs := leafGenerationPackPointers(ctx)
	if len(ptrs) != 3 {
		t.Fatalf("expected 3 per-file frontier pointers, got %d: %+v", len(ptrs), ptrs)
	}
	byFile := make(map[uint32]page.LeafLogPtr, len(ptrs))
	for _, p := range ptrs {
		byFile[page.ValueLogFileID(p.FileID)] = p
	}
	if got := byFile[page.ValueLogFileID(7)]; got.Offset != 999999 || got.RecordLength() != 512 {
		t.Fatalf("file 7 max frontier mismatch: got=%+v", got)
	}
	if got := byFile[page.ValueLogFileID(9)]; got.Offset != 999*256 || got.RecordLength() != 256 {
		t.Fatalf("file 9 max frontier mismatch: got=%+v", got)
	}
	if got := byFile[page.ValueLogFileID(11)]; got.Offset != 4096 || got.RecordLength() != 1024 {
		t.Fatalf("file 11 max frontier mismatch: got=%+v", got)
	}

	// Invalid pointers (zero file, zero len, offset+len overflow) must be preserved for capture validation.
	ctx.recordEmittedLeafPtr(page.LeafLogPtr{FileID: 0, Offset: 16, RecordLengthHint: 64})
	ctx.recordEmittedLeafPtr(page.LeafLogPtr{FileID: 7, Offset: 16, RecordLengthHint: 0})
	ctx.recordEmittedLeafPtr(page.LeafLogPtr{FileID: 7, Offset: ^uint64(0) - 10, RecordLengthHint: 64})
	ptrs = leafGenerationPackPointers(ctx)
	if len(ptrs) != 6 {
		t.Fatalf("expected 3 valid + 3 invalid pointers, got %d", len(ptrs))
	}
}

func TestMarkSourceLeafMoved_CompactBitmaskAndOverflow(t *testing.T) {
	ctx := &leafRefRewriteCtx{}
	// Grouped frame (SubIndex 0..63) at same (FileID, Offset).
	for sub := uint16(0); sub < 64; sub++ {
		ptr := page.LeafLogPtr{FileID: 3, Offset: 4096, RecordLengthHint: 1024, SubIndex: sub}
		if !ctx.markSourceLeafMoved(ptr) {
			t.Fatalf("first mark for sub=%d returned false", sub)
		}
		if ctx.markSourceLeafMoved(ptr) {
			t.Fatalf("duplicate mark for sub=%d returned true", sub)
		}
	}
	if got := len(ctx.movedSourceByFile[3]); got != 1 {
		t.Fatalf("expected 1 offset entry for 64 sub-indices, got %d", got)
	}
	// Overflow paths: SubIndex >= 64 and Offset > MaxUint32.
	pSub64 := page.LeafLogPtr{FileID: 3, Offset: 4096, RecordLengthHint: 1024, SubIndex: 64}
	pBigOff := page.LeafLogPtr{FileID: 3, Offset: uint64(^uint32(0)) + 16, RecordLengthHint: 1024, SubIndex: 0}
	if !ctx.markSourceLeafMoved(pSub64) || ctx.markSourceLeafMoved(pSub64) {
		t.Fatalf("unexpected dedup result for SubIndex=64")
	}
	if !ctx.markSourceLeafMoved(pBigOff) || ctx.markSourceLeafMoved(pBigOff) {
		t.Fatalf("unexpected dedup result for Offset > MaxUint32")
	}
	if got := len(ctx.movedSourceOverflow); got != 2 {
		t.Fatalf("expected 2 overflow entries, got %d", got)
	}
	// KnownNoValuePtrs hint bit must be masked out for both bitmap and overflow dedup.
	p0Flagged := page.LeafLogPtr{FileID: 3, Offset: 4096, RecordLengthHint: 1024, SubIndex: 0}.WithKnownNoValuePtrs(true)
	if ctx.markSourceLeafMoved(p0Flagged) {
		t.Fatalf("expected flagged SubIndex=0 to deduplicate against unflagged SubIndex=0")
	}
	pSub64Flagged := pSub64.WithKnownNoValuePtrs(true)
	if ctx.markSourceLeafMoved(pSub64Flagged) {
		t.Fatalf("expected flagged overflow SubIndex=64 to deduplicate against unflagged SubIndex=64")
	}
	pBigOffFlagged := pBigOff.WithKnownNoValuePtrs(true)
	if ctx.markSourceLeafMoved(pBigOffFlagged) {
		t.Fatalf("expected flagged big-offset ref to deduplicate against unflagged ref")
	}
}

func collectHeight1LeafPtrsByFileID(t *testing.T, db *DB) (total int, byFile map[uint32]int, ptrsByFile map[uint32][]page.LeafLogPtr, h1Nodes int) {
	t.Helper()
	byFile = make(map[uint32]int)
	ptrsByFile = make(map[uint32][]page.LeafLogPtr)
	snap := db.AcquireSnapshot()
	if snap == nil || snap.idx == nil || snap.state == nil {
		t.Fatal("missing snapshot")
	}
	defer func() { _ = snap.Close() }()

	visited := make(map[uint64]struct{})
	var walk func(id uint64)
	walk = func(id uint64) {
		if id == 0 {
			return
		}
		if _, ok := visited[id]; ok {
			return
		}
		visited[id] = struct{}{}
		data, err := snap.idx.pager.Get(id)
		if err != nil {
			t.Fatalf("pager.Get(%d): %v", id, err)
		}
		n := node.NewNodeView(data)
		switch n.Type() {
		case page.PageTypePrimaryDirectory:
			dir, err := node.DecodePrimaryDirectory(data)
			if err != nil {
				t.Fatalf("DecodePrimaryDirectory(%d): %v", id, err)
			}
			base, _ := dir.Base()
			walk(base.Ref.Page)
		case page.PageTypeInternal:
			hasLeafLog := false
			for i := uint16(0); i < n.Count(); i++ {
				_, ref, err := n.GetInternalEntryRefView(i)
				if err != nil {
					t.Fatalf("GetInternalEntryRefView(%d,%d): %v", id, i, err)
				}
				if ref.Kind == page.ChildRefLeafLog {
					hasLeafLog = true
					total++
					byFile[ref.Log.FileID]++
					ptrsByFile[ref.Log.FileID] = append(ptrsByFile[ref.Log.FileID], ref.Log)
				} else {
					walk(ref.Page)
				}
			}
			if hasLeafLog {
				h1Nodes++
			}
		}
	}
	walk(snap.state.RootPageID)
	return total, byFile, ptrsByFile, h1Nodes
}

func makeCoalesceTestValue(tag byte, size int) []byte {
	v := bytes.Repeat([]byte{tag}, size)
	return v
}

type interleavedLeafSpec struct {
	genIndex int // 0..len(genCount)-1; last gen remains writable if includeWritableAnchor
	entries  []struct {
		key string
		val []byte
	}
}

func buildInterleavedOuterLeafFixture(t *testing.T, opts Options, numSealedGens int, specs []interleavedLeafSpec) (
	db *DB,
	leafLog *rewriteWriter,
	rawFileIDs []uint32,
	segPaths []string,
	gens []leafGenerationRecord,
	expected map[string][]byte,
) {
	t.Helper()
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	leafLog = newRewriteWriter(ValueLogDirPath(opts.Dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(opts.Dir), rewriteLeafLogLaneID, 0)
	db.SetLeafPageLog(leafLog)

	totalGens := numSealedGens + 1 // +1 trailing writable anchor generation
	rawFileIDs = make([]uint32, totalGens)
	segPaths = make([]string, totalGens)
	leafPtrs := make([]page.LeafLogPtr, len(specs))
	leafSeps := make([][]byte, len(specs))
	expected = make(map[string][]byte)

	builderOpts := node.BuilderOptions{
		LeafPrefixCompression: opts.LeafPrefixCompression,
		LeafColumnar:          opts.IndexColumnarLeaves,
		PackedValuePtr:        opts.IndexPackedValuePtr,
	}

	buildLeafPage := func(spec interleavedLeafSpec) []byte {
		buf := make([]byte, page.PageSize)
		b := node.NewBuilderWithOptions(buf, page.PageTypeLeaf, builderOpts)
		b.SetPageID(0)
		for _, kv := range spec.entries {
			if err := b.TryAddLeafEntryWithRevisionReserve([]byte(kv.key), kv.val, node.FlagInline, page.ValuePtr{}, 0, 0); err != nil {
				t.Fatalf("TryAddLeafEntry(%q): %v", kv.key, err)
			}
			expected[kv.key] = append([]byte(nil), kv.val...)
		}
		b.FinishNoNode()
		return buf
	}

	for g := 0; g < totalGens; g++ {
		if g > 0 {
			if err := leafLog.rotateLeaf(); err != nil {
				t.Fatalf("rotateLeaf gen %d: %v", g, err)
			}
		}
		if g < numSealedGens {
			for i, spec := range specs {
				if spec.genIndex != g {
					continue
				}
				raw := buildLeafPage(spec)
				ptr, err := leafLog.AppendLeafPage(raw)
				if err != nil {
					t.Fatalf("AppendLeafPage(gen=%d, idx=%d): %v", g, i, err)
				}
				leafPtrs[i] = ptr
				leafSeps[i] = []byte(spec.entries[0].key)
			}
		} else {
			// Trailing writable anchor leaf.
			anchorSpec := interleavedLeafSpec{
				genIndex: g,
				entries: []struct {
					key string
					val []byte
				}{{key: "zzz/writable-anchor", val: makeCoalesceTestValue('w', 128)}},
			}
			raw := buildLeafPage(anchorSpec)
			ptr, err := leafLog.AppendLeafPage(raw)
			if err != nil {
				t.Fatalf("AppendLeafPage(writable anchor): %v", err)
			}
			leafPtrs = append(leafPtrs, ptr)
			leafSeps = append(leafSeps, []byte("zzz/writable-anchor"))
		}
		if err := leafLog.Flush(); err != nil {
			t.Fatalf("Flush gen %d: %v", g, err)
		}
		p, fid := currentLeafSegmentOrFatal(t, leafLog)
		segPaths[g] = p
		rawFileIDs[g] = page.ValueLogSegmentID(fid)
		// Register this generation's segment with a distinct commit epoch so
		// same-epoch co-grouping (#930) seals each generation cleanly in order.
		db.writeMu.Lock()
		state := db.State()
		baseCommitSeq := uint64(0)
		if state != nil {
			baseCommitSeq = state.CommitSeq
		}
		commitSeq := baseCommitSeq + uint64(g+1)
		if err := db.noteCreatedLeafGenerationFileIDs(commitSeq, []uint32{fid}); err != nil {
			db.writeMu.Unlock()
			t.Fatalf("noteCreatedLeafGenerationFileIDs(gen=%d): %v", g, err)
		}
		db.writeMu.Unlock()
	}

	if err := leafLog.Sync(); err != nil {
		t.Fatalf("leafLog.Sync: %v", err)
	}
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	// Build a single height-1 internal root page pointing to all interleaved leaves.
	db.writeMu.Lock()
	idx := db.idx.Load()
	oldState := db.State()
	rootID, err := idx.allocator.AllocAppend()
	if err != nil {
		db.writeMu.Unlock()
		t.Fatalf("AllocAppend root: %v", err)
	}
	buf, err := idx.pager.GetForWrite(rootID)
	if err != nil {
		db.writeMu.Unlock()
		t.Fatalf("GetForWrite root: %v", err)
	}
	ibOpts := node.BuilderOptions{
		InternalPrefixCompression: opts.IndexInternalPrefixCompression,
		InternalCompactChildRefs:  opts.IndexInternalCompactChildRefs,
	}
	ib := node.NewBuilderWithOptions(buf, page.PageTypeInternal, ibOpts)
	ib.SetPageID(rootID)
	for i := range leafPtrs {
		var key []byte
		if i > 0 {
			key = leafSeps[i]
		}
		if err := ib.AddInternalChildRef(key, page.LeafLogChildRef(leafPtrs[i])); err != nil {
			db.writeMu.Unlock()
			t.Fatalf("AddInternalChildRef(%d): %v", i, err)
		}
	}
	ib.FinishNoNode()
	var retired []uint64
	if oldState.RootPageID != 0 {
		retired = []uint64{oldState.RootPageID}
	}
	post, err := db.finalizeCommitLockedWithOptions(rootID, oldState.SystemRootPageID, retired, true, adaptive.Metrics{}, nil, false, nil, nil, nil, finalizeCommitOptions{
		durableIndex:             idx,
		expectedBaseCommitSeq:    oldState.CommitSeq,
		hasExpectedBaseCommitSeq: true,
	})
	db.writeMu.Unlock()
	if err != nil {
		t.Fatalf("finalizeCommitLockedWithOptions: %v", err)
	}
	db.finalizeCommitPostWork(post)

	manifest := loadLeafGenerationManifestOrFatal(t, opts.Dir)
	gens = make([]leafGenerationRecord, totalGens)
	for g := 0; g < totalGens; g++ {
		gens[g] = findLeafGenerationByFileID(t, manifest, rawFileIDs[g])
		if g < numSealedGens && gens[g].State != leafGenerationStateSealed {
			t.Fatalf("expected gen%d sealed, got %s", g+1, gens[g].State)
		}
		if g == numSealedGens && gens[g].State != leafGenerationStateWritable {
			t.Fatalf("expected trailing anchor gen%d writable, got %s", g+1, gens[g].State)
		}
	}
	return db, leafLog, rawFileIDs, segPaths, gens, expected
}

func TestOuterLeafCoalesce_CrossGenInterleavedSparsePages(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	restore04A := zipper.SetBalancedInteriorSplitDisabledForTest(true)
	defer restore04A()
	restore499 := SetLeafGenerationPackCoalesceDisabledForTest(false)
	defer restore499()

	dir := t.TempDir()
	opts := Options{
		Dir:                            dir,
		Durability:                     DurabilityWALOffRelaxed,
		DisableBackgroundPrune:         true,
		IndexOuterLeavesInValueLog:     true,
		IndexColumnarLeaves:            true,
		IndexPackedValuePtr:            true,
		LeafPrefixCompression:          true,
		IndexInternalPrefixCompression: true,
		IndexInternalCompactChildRefs:  true,
		IndexShortestSeparators:        true,
		ValueLog:                       ValueLogOptions{PointerThreshold: 1024},
	}

	const numGroups = 60
	specs := make([]interleavedLeafSpec, numGroups)
	for g := 0; g < numGroups; g++ {
		tag := byte('1' + (g % 3))
		specs[g] = interleavedLeafSpec{
			genIndex: g % 3,
			entries: []struct {
				key string
				val []byte
			}{{key: fmt.Sprintf("grp/%04d/00", g), val: makeCoalesceTestValue(tag, 200)}},
		}
	}

	db, leafLog, rawIDs, segPaths, gens, expected := buildInterleavedOuterLeafFixture(t, opts, 3, specs)
	defer func() {
		if leafLog != nil {
			_ = leafLog.Close()
		}
		if db != nil {
			_ = db.Close()
		}
	}()
	raw1, raw2, raw3, raw4 := rawIDs[0], rawIDs[1], rawIDs[2], rawIDs[3]
	path1, path2, path3 := segPaths[0], segPaths[1], segPaths[2]
	gen1, gen2, gen3, gen4 := gens[0], gens[1], gens[2], gens[3]

	preTotal, preByFile, _, preH1 := collectHeight1LeafPtrsByFileID(t, db)
	if preH1 != 1 || preByFile[raw1] != 20 || preByFile[raw2] != 20 || preByFile[raw3] != 20 || preByFile[raw4] != 1 {
		t.Fatalf("unexpected fixture layout: total=%d h1=%d byFile=%v", preTotal, preH1, preByFile)
	}

	planBefore, err := db.LeafGenerationPlan(context.Background(), LeafGenerationPlanOptions{Force: true})
	if err != nil {
		t.Fatalf("LeafGenerationPlan before: %v", err)
	}
	g2Before := findLeafGenerationPlanEntry(t, planBefore, gen2.GenerationID)
	g3Before := findLeafGenerationPlanEntry(t, planBefore, gen3.GenerationID)
	g4Before := findLeafGenerationPlanEntry(t, planBefore, gen4.GenerationID)

	// Hold an older snapshot pinning gen1, gen2, gen3 across pack + GC.
	snapPinned := db.AcquireSnapshot()
	if snapPinned == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	pinnedExpected := make(map[string][]byte, len(expected))
	for k, v := range expected {
		pinnedExpected[k] = v
	}

	// Pack ONLY gen1 — cross-gen coalescing must absorb adjacent sparse leaves
	// from sealed gen2 and gen3 while leaving writable gen4 untouched.
	stats, err := db.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
		GenerationIDs: []uint64{gen1.GenerationID},
		Force:         true,
		Sync:          true,
		LeafFrameK:    8,
	})
	if err != nil {
		_ = snapPinned.Close()
		t.Fatalf("LeafGenerationPack(gen1): %v", err)
	}
	if len(stats.SourceGenerationIDs) != 1 || stats.SourceGenerationIDs[0] != gen1.GenerationID {
		_ = snapPinned.Close()
		t.Fatalf("SourceGenerationIDs=%v, want strictly [%d]", stats.SourceGenerationIDs, gen1.GenerationID)
	}

	postTotal, postByFile, _, _ := collectHeight1LeafPtrsByFileID(t, db)
	t.Logf("cross-gen coalesce: leaves %d -> %d | byFile %v -> %v", preTotal, postTotal, preByFile, postByFile)
	if postTotal >= preTotal/4 {
		_ = snapPinned.Close()
		t.Fatalf("expected cross-gen sparse coalescing to cut 61 leaves down cleanly (<15): pre=%d post=%d (byFile=%v)", preTotal, postTotal, postByFile)
	}
	if postByFile[raw1] != 0 || postByFile[raw2] != 0 || postByFile[raw3] != 0 {
		_ = snapPinned.Close()
		t.Fatalf("expected all sealed sparse interleaved gens to coalesce to 0 live leaves: pre=%v post=%v", preByFile, postByFile)
	}
	if postByFile[raw4] != preByFile[raw4] {
		_ = snapPinned.Close()
		t.Fatalf("expected writable gen4 (raw=%d) to stay untouched: pre=%d post=%d", raw4, preByFile[raw4], postByFile[raw4])
	}

	// Verify immediately after pack (before any checkpoint or reopen) that the
	// newly selected durable slot dropped pins for gen1 AND the fully evacuated
	// cross-gen siblings gen2 and gen3 while retaining live writable gen4.
	slotFilesAfterPack := selectedDurableSlotPhysicalGenerations(t, db)
	for _, ev := range []struct {
		name string
		raw  uint32
	}{
		{"gen1", raw1},
		{"gen2", raw2},
		{"gen3", raw3},
	} {
		encID := page.ValueLogFileID(ev.raw)
		if _, pinned := slotFilesAfterPack[encID]; pinned {
			_ = snapPinned.Close()
			t.Fatalf("newly selected durable slot still pins fully evacuated %s file %d (raw=%d) immediately after pack (present=%v)", ev.name, encID, ev.raw, slotFilesAfterPack)
		}
	}
	if _, pinned := slotFilesAfterPack[page.ValueLogFileID(raw4)]; !pinned {
		_ = snapPinned.Close()
		t.Fatalf("newly selected durable slot dropped live writable gen4 file %d (raw=%d) (present=%v)", page.ValueLogFileID(raw4), raw4, slotFilesAfterPack)
	}

	// Verify live plan totals reflect exact cross-gen retirement.
	planAfter, err := db.LeafGenerationPlan(context.Background(), LeafGenerationPlanOptions{Force: true})
	if err != nil {
		_ = snapPinned.Close()
		t.Fatalf("LeafGenerationPlan after: %v", err)
	}
	g1After := findLeafGenerationPlanEntry(t, planAfter, gen1.GenerationID)
	g2After := findLeafGenerationPlanEntry(t, planAfter, gen2.GenerationID)
	g3After := findLeafGenerationPlanEntry(t, planAfter, gen3.GenerationID)
	g4After := findLeafGenerationPlanEntry(t, planAfter, gen4.GenerationID)
	if g1After.BytesLive != 0 || g1After.LivePages != 0 || g2After.BytesLive != 0 || g2After.LivePages != 0 || g3After.BytesLive != 0 || g3After.LivePages != 0 {
		_ = snapPinned.Close()
		t.Fatalf("expected gen1/gen2/gen3 to have 0 live after pack: g1=%+v g2=%+v (was %d) g3=%+v (was %d)", g1After, g2After, g2Before.LivePages, g3After, g3Before.LivePages)
	}
	if g4After.LivePages != g4Before.LivePages || g4After.BytesLive != g4Before.BytesLive {
		_ = snapPinned.Close()
		t.Fatalf("writable gen4 live totals changed: %+v -> %+v", g4Before, g4After)
	}

	// While snapPinned is open, GC must NOT delete gen1/gen2/gen3 files, and
	// snapPinned must remain 100% readable.
	advanceLeafGenerationPackDurableRootHorizon(t, db, "cross-gen-pinned")
	if _, err := db.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{}); err != nil {
		_ = snapPinned.Close()
		t.Fatalf("LeafGenerationGC while pinned: %v", err)
	}
	for _, p := range []string{path1, path2, path3} {
		if _, statErr := os.Stat(p); statErr != nil {
			_ = snapPinned.Close()
			t.Fatalf("pinned generation file %s disappeared prematurely: %v", p, statErr)
		}
	}
	for k, want := range pinnedExpected {
		got, err := snapPinned.Get([]byte(k))
		if err != nil || !bytes.Equal(got, want) {
			_ = snapPinned.Close()
			t.Fatalf("snapPinned.Get(%q) mismatch: err=%v len=%d want=%d", k, err, len(got), len(want))
		}
	}
	if err := snapPinned.Close(); err != nil {
		t.Fatalf("snapPinned.Close: %v", err)
	}

	// Verify live DB reads match expected map.
	it, err := db.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("Iterator: %v", err)
	}
	gotCount := 0
	for ; it.Valid(); it.Next() {
		want, ok := expected[string(it.Key())]
		if !ok {
			t.Fatalf("unexpected key %q after cross-gen pack", string(it.Key()))
		}
		if !bytes.Equal(it.Value(), want) {
			t.Fatalf("value mismatch for key %q after cross-gen pack", string(it.Key()))
		}
		gotCount++
	}
	_ = it.Close()
	if gotCount != len(expected) {
		t.Fatalf("key count mismatch: got=%d want=%d", gotCount, len(expected))
	}

	// Release writer, reopen, advance horizon, GC, and confirm all 3 unreferenced
	// sealed files are reclaimed cleanly while all data stays intact across reopen.
	if err := db.Close(); err != nil {
		t.Fatalf("Close db: %v", err)
	}
	db = nil
	if err := leafLog.Close(); err != nil {
		t.Fatalf("Close leafLog: %v", err)
	}
	leafLog = nil

	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("reopen 1: %v", err)
	}
	advanceLeafGenerationPackDurableRootHorizon(t, reopened, "cross-gen-after-unpin")
	if _, err := reopened.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{}); err != nil {
		_ = reopened.Close()
		t.Fatalf("LeafGenerationGC after unpin: %v", err)
	}
	for _, p := range []string{path1, path2, path3} {
		if err := waitForPathRemoval(p, 5*time.Second); err != nil {
			_ = reopened.Close()
			t.Fatalf("waitForPathRemoval(%s): %v", p, err)
		}
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("Close reopened 1: %v", err)
	}

	reopened2, err := Open(opts)
	if err != nil {
		t.Fatalf("reopen 2: %v", err)
	}
	defer closeNoErr(t, reopened2)
	for k, want := range expected {
		got, err := reopened2.Get([]byte(k))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("reopen2.Get(%q) mismatch: err=%v len=%d want=%d", k, err, len(got), len(want))
		}
	}
}

func selectedDurableSlotPhysicalGenerations(t *testing.T, db *DB) map[uint32]struct{} {
	t.Helper()
	db.durablePublishMu.Lock()
	selectedSlot := db.durableRoot.slotResources[db.durableRoot.slot]
	db.durablePublishMu.Unlock()
	if selectedSlot == nil {
		t.Fatal("selected durable slot resource set is nil")
	}
	diag, err := selectedSlot.AcquirePhysicalDiagnostics()
	if err != nil {
		t.Fatalf("AcquirePhysicalDiagnostics: %v", err)
	}
	present := make(map[uint32]struct{})
	for _, desc := range diag.Physical() {
		if desc.Generation <= uint64(^uint32(0)) {
			present[uint32(desc.Generation)] = struct{}{}
		}
	}
	if err := diag.CloseWithError(); err != nil {
		t.Fatalf("CloseWithError: %v", err)
	}
	return present
}

func TestOuterLeafCoalesce_CrossGenPartialEvacuationKeepsSiblingPinned(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	restore04A := zipper.SetBalancedInteriorSplitDisabledForTest(true)
	defer restore04A()
	restore499 := SetLeafGenerationPackCoalesceDisabledForTest(false)
	defer restore499()

	dir := t.TempDir()
	opts := Options{
		Dir:                            dir,
		Durability:                     DurabilityWALOffRelaxed,
		DisableBackgroundPrune:         true,
		IndexOuterLeavesInValueLog:     true,
		IndexColumnarLeaves:            true,
		IndexPackedValuePtr:            true,
		LeafPrefixCompression:          true,
		IndexInternalPrefixCompression: true,
		IndexInternalCompactChildRefs:  true,
		IndexShortestSeparators:        true,
		ValueLog:                       ValueLogOptions{PointerThreshold: 1024},
	}

	// Build 3 generations:
	// - gen0 (selected): sparse leaves interleaved with gen1
	// - gen1 (sibling): BOTH sparse leaves (absorbed by coalescing) AND dense leaves (stay live)
	// - gen2 (writable): untouched
	var specs []interleavedLeafSpec
	for g := 0; g < 6; g++ {
		specs = append(specs, interleavedLeafSpec{
			genIndex: 0,
			entries: []struct {
				key string
				val []byte
			}{{key: fmt.Sprintf("pgrp/%04d/a", g), val: makeCoalesceTestValue('1', 300)}},
		})
		specs = append(specs, interleavedLeafSpec{
			genIndex: 1,
			entries: []struct {
				key string
				val []byte
			}{{key: fmt.Sprintf("pgrp/%04d/b", g), val: makeCoalesceTestValue('2', 300)}},
		})
	}
	// Add dense gen1 leaves that cannot coalesce and therefore remain live in gen1.
	vDense := makeCoalesceTestValue('D', 390)
	for g := 0; g < 4; g++ {
		var ents []struct {
			key string
			val []byte
		}
		for j := 0; j < 9; j++ {
			ents = append(ents, struct {
				key string
				val []byte
			}{key: fmt.Sprintf("zgrp/%04d/%02d", g, j), val: vDense})
		}
		specs = append(specs, interleavedLeafSpec{genIndex: 1, entries: ents})
	}
	specs = append(specs, interleavedLeafSpec{
		genIndex: 2,
		entries: []struct {
			key string
			val []byte
		}{{key: "zz/tail", val: makeCoalesceTestValue('3', 300)}},
	})

	db, leafLog, rawIDs, _, gens, _ := buildInterleavedOuterLeafFixture(t, opts, 3, specs)
	defer func() {
		_ = leafLog.Close()
		_ = db.Close()
	}()
	raw1, raw2, raw3 := rawIDs[0], rawIDs[1], rawIDs[2]
	gen1 := gens[0]

	_, preByFile, _, _ := collectHeight1LeafPtrsByFileID(t, db)
	if preByFile[raw1] == 0 || preByFile[raw2] < 10 {
		t.Fatalf("unexpected fixture leaf distribution: %v", preByFile)
	}

	if _, err := db.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
		GenerationIDs: []uint64{gen1.GenerationID},
		Force:         true,
		Sync:          true,
		LeafFrameK:    8,
	}); err != nil {
		t.Fatalf("LeafGenerationPack(gen1): %v", err)
	}

	_, postByFile, _, _ := collectHeight1LeafPtrsByFileID(t, db)
	if postByFile[raw1] != 0 {
		t.Fatalf("expected selected gen1 to be fully evacuated, got %d live leaves", postByFile[raw1])
	}
	if postByFile[raw2] == 0 || postByFile[raw2] >= preByFile[raw2] {
		t.Fatalf("expected gen2 sibling to be partially evacuated (absorbed sparse, retained dense): pre=%d post=%d", preByFile[raw2], postByFile[raw2])
	}

	slotFiles := selectedDurableSlotPhysicalGenerations(t, db)
	if _, pinned := slotFiles[page.ValueLogFileID(raw1)]; pinned {
		t.Fatalf("fully evacuated selected gen1 file %d still pinned in durable slot (present=%v)", page.ValueLogFileID(raw1), slotFiles)
	}
	if _, pinned := slotFiles[page.ValueLogFileID(raw2)]; !pinned {
		t.Fatalf("partially evacuated sibling gen2 file %d was prematurely dropped from durable slot (present=%v)", page.ValueLogFileID(raw2), slotFiles)
	}
	if _, pinned := slotFiles[page.ValueLogFileID(raw3)]; !pinned {
		t.Fatalf("writable gen3 file %d missing from durable slot (present=%v)", page.ValueLogFileID(raw3), slotFiles)
	}

	// Verify budget-capped check fails safe (complete=false, no unproven drops).
	snap := db.AcquireSnapshot()
	defer closeNoErr(t, snap)
	evac, complete, err := findUnreferencedOuterLeafFileIDs(
		snap.idx.pager,
		[]uint64{snap.state.RootPageID, snap.state.SystemRootPageID},
		map[uint32]struct{}{page.ValueLogFileID(raw1): {}},
		1,
	)
	if err != nil {
		t.Fatalf("findUnreferencedOuterLeafFileIDs(maxPages=1): %v", err)
	}
	if complete || len(evac) != 0 {
		t.Fatalf("expected budget-capped scan to report complete=false and empty evac, got complete=%v evac=%v", complete, evac)
	}
}

func TestOuterLeafCoalesce_CrossGenDenseNeighborsUntouched(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	restore04A := zipper.SetBalancedInteriorSplitDisabledForTest(true)
	defer restore04A()
	restore499 := SetLeafGenerationPackCoalesceDisabledForTest(false)
	defer restore499()

	dir := t.TempDir()
	opts := Options{
		Dir:                            dir,
		Durability:                     DurabilityWALOffRelaxed,
		DisableBackgroundPrune:         true,
		IndexOuterLeavesInValueLog:     true,
		IndexColumnarLeaves:            true,
		IndexPackedValuePtr:            true,
		LeafPrefixCompression:          true,
		IndexInternalPrefixCompression: true,
		IndexInternalCompactChildRefs:  true,
		IndexShortestSeparators:        true,
		ValueLog:                       ValueLogOptions{PointerThreshold: 1024},
	}

	const numGroups = 24
	specs := make([]interleavedLeafSpec, numGroups)
	for g := 0; g < numGroups; g++ {
		if g%2 == 0 {
			// Sparse gen1 leaf (~400 B used).
			specs[g] = interleavedLeafSpec{
				genIndex: 0,
				entries: []struct {
					key string
					val []byte
				}{{key: fmt.Sprintf("dgrp/%04d/00", g), val: makeCoalesceTestValue('1', 390)}},
			}
		} else {
			// Dense gen2 leaf (~3600 B used; 3600+390=3990 > PageSize-256=3840).
			var ents []struct {
				key string
				val []byte
			}
			v2 := makeCoalesceTestValue('2', 390)
			for j := 0; j < 9; j++ {
				ents = append(ents, struct {
					key string
					val []byte
				}{key: fmt.Sprintf("dgrp/%04d/%02d", g, j), val: v2})
			}
			specs[g] = interleavedLeafSpec{genIndex: 1, entries: ents}
		}
	}

	db, leafLog, rawIDs, _, gens, _ := buildInterleavedOuterLeafFixture(t, opts, 2, specs)
	defer func() {
		_ = leafLog.Close()
		_ = db.Close()
	}()
	raw1, raw2 := rawIDs[0], rawIDs[1]
	gen1, gen2 := gens[0], gens[1]

	_, preByFile, prePtrsByFile, preH1 := collectHeight1LeafPtrsByFileID(t, db)
	if preH1 != 1 || preByFile[raw1] != 12 || preByFile[raw2] != 12 {
		t.Fatalf("unexpected fixture layout: h1=%d byFile=%v", preH1, preByFile)
	}
	planBefore, err := db.LeafGenerationPlan(context.Background(), LeafGenerationPlanOptions{Force: true})
	if err != nil {
		t.Fatalf("LeafGenerationPlan before: %v", err)
	}
	g2Before := findLeafGenerationPlanEntry(t, planBefore, gen2.GenerationID)

	// Verify every gen2 leaf is genuinely dense.
	snap := db.AcquireSnapshot()
	for _, ptr := range prePtrsByFile[raw2] {
		raw, err := snap.reader.ReadUnsafe(ptr.ValuePtr())
		if err != nil {
			_ = snap.Close()
			t.Fatalf("ReadUnsafe gen2 leaf: %v", err)
		}
		ln := node.NewNodeView(raw)
		if ln.FreeSpace() > outerLeafCoalesceSparseFreeSpaceThreshold {
			_ = snap.Close()
			t.Fatalf("fixture error: gen2 leaf unexpectedly sparse (free=%d)", ln.FreeSpace())
		}
	}
	_ = snap.Close()

	// Pack ONLY gen1. Dense gen2 leaves must remain untouched at their exact
	// original LeafLogPtrs.
	if _, err := db.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
		GenerationIDs: []uint64{gen1.GenerationID},
		Force:         true,
		Sync:          true,
		LeafFrameK:    8,
	}); err != nil {
		t.Fatalf("LeafGenerationPack(gen1): %v", err)
	}

	_, postByFile, postPtrsByFile, _ := collectHeight1LeafPtrsByFileID(t, db)
	if postByFile[raw1] != 0 {
		t.Fatalf("expected gen1 to have 0 live leaves after pack, got %d", postByFile[raw1])
	}
	if postByFile[raw2] != preByFile[raw2] {
		t.Fatalf("dense gen2 leaves were rewritten: pre=%d post=%d", preByFile[raw2], postByFile[raw2])
	}
	for i := range prePtrsByFile[raw2] {
		if prePtrsByFile[raw2][i] != postPtrsByFile[raw2][i] {
			t.Fatalf("dense gen2 leaf pointer %d changed: %+v -> %+v", i, prePtrsByFile[raw2][i], postPtrsByFile[raw2][i])
		}
	}
	planAfter, err := db.LeafGenerationPlan(context.Background(), LeafGenerationPlanOptions{Force: true})
	if err != nil {
		t.Fatalf("LeafGenerationPlan after: %v", err)
	}
	g2After := findLeafGenerationPlanEntry(t, planAfter, gen2.GenerationID)
	if g2After.LivePages != g2Before.LivePages || g2After.BytesLive != g2Before.BytesLive {
		t.Fatalf("dense gen2 live totals changed: %+v -> %+v", g2Before, g2After)
	}
}

func TestOuterLeafCoalesce_CrossGenCarryAccountingInvalidatesOrSubtracts(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	restore04A := zipper.SetBalancedInteriorSplitDisabledForTest(true)
	defer restore04A()
	restore499 := SetLeafGenerationPackCoalesceDisabledForTest(false)
	defer restore499()

	dir := t.TempDir()
	opts := Options{
		Dir:                            dir,
		Durability:                     DurabilityWALOffRelaxed,
		DisableBackgroundPrune:         true,
		IndexOuterLeavesInValueLog:     true,
		IndexColumnarLeaves:            true,
		IndexPackedValuePtr:            true,
		LeafPrefixCompression:          true,
		IndexInternalPrefixCompression: true,
		IndexInternalCompactChildRefs:  true,
		IndexShortestSeparators:        true,
		ValueLog:                       ValueLogOptions{PointerThreshold: 1024},
	}

	const numGroups = 36
	specs := make([]interleavedLeafSpec, numGroups)
	for g := 0; g < numGroups; g++ {
		tag := byte('1' + (g % 2))
		specs[g] = interleavedLeafSpec{
			genIndex: g % 2,
			entries: []struct {
				key string
				val []byte
			}{{key: fmt.Sprintf("cgrp/%04d/00", g), val: makeCoalesceTestValue(tag, 200)}},
		}
	}

	db, leafLog, rawIDs, _, gens, _ := buildInterleavedOuterLeafFixture(t, opts, 2, specs)
	defer func() {
		_ = leafLog.Close()
		_ = db.Close()
	}()
	raw1, raw2 := rawIDs[0], rawIDs[1]
	gen1, gen2 := gens[0], gens[1]

	_, preByFile, _, preH1 := collectHeight1LeafPtrsByFileID(t, db)
	if preH1 != 1 || preByFile[raw1] != 18 || preByFile[raw2] != 18 {
		t.Fatalf("unexpected fixture layout: h1=%d byFile=%v", preH1, preByFile)
	}

	// Without protected roots (trackSourceLiveMoved == false), carry.publishedState
	// must be cleared so compactStorageLeafPackPlanState invalidates stale totals
	// for absorbed sibling gen2 instead of leaving it overestimated.
	planBefore, err := db.LeafGenerationPlan(context.Background(), LeafGenerationPlanOptions{Force: true})
	if err != nil {
		t.Fatal(err)
	}
	var carry compactStorageLeafPackPlanState
	carry.resetFromPlan(planBefore)
	var carryRes leafGenerationPackCarryResult
	selected := selectedLeafGenerationPackPlan(LeafGenerationPackSelection{
		GenerationIDs: []uint64{gen1.GenerationID},
		Generations:   []LeafGenerationPlanGeneration{findLeafGenerationPlanEntry(t, planBefore, gen1.GenerationID)},
	})
	packStats, err := db.leafGenerationPackSelectedWithCarry(context.Background(), LeafGenerationPackOptions{
		GenerationIDs: []uint64{gen1.GenerationID},
		Force:         true,
		Sync:          true,
		LeafFrameK:    8,
	}, selected, true, &carryRes)
	if err != nil {
		t.Fatalf("leafGenerationPackSelectedWithCarry: %v", err)
	}
	if packStats.CopyAborts != 0 {
		t.Fatalf("unexpected CopyAborts=%d", packStats.CopyAborts)
	}
	_, postByFile, _, _ := collectHeight1LeafPtrsByFileID(t, db)
	if postByFile[raw2] != 0 {
		t.Fatalf("expected gen2 to be absorbed to 0 leaves, got %d", postByFile[raw2])
	}
	if err := carry.advance(db, packStats, carryRes); err != nil {
		t.Fatalf("carry.advance: %v", err)
	}
	if carry.valid {
		t.Fatalf("expected carry to be invalidated after untracked cross-gen coalesce absorbed gen2 (%d)", gen2.GenerationID)
	}
}

func TestOuterLeafCoalesce_CrossGenBasisMergeProtectsAbsorbedSibling(t *testing.T) {
	state := &DBState{
		LeafGenerations: &leafGenerationView{
			Generations: map[uint64]leafGenerationViewGeneration{
				1: {State: leafGenerationStateSealed, FileIDs: []uint32{101}},
				2: {State: leafGenerationStateSealed, FileIDs: []uint32{202}},
			},
			FileToGeneration: map[uint32]uint64{101: 1, 202: 2},
		},
	}
	ctx := &leafRefRewriteCtx{
		absorbableGenByFile: map[uint32]uint64{
			page.ValueLogFileID(202): 2,
		},
	}
	ptr2 := page.LeafLogPtr{FileID: 202, Offset: 64, RecordLengthHint: 128}
	if !ctx.canAbsorbCrossGenLeafRef(ptr2) {
		t.Fatal("expected sealed sibling ptr2 to be absorbable")
	}
	ctx.noteCrossGenSourceAbsorbed(ptr2)
	if !ctx.absorbedCrossGen {
		t.Fatal("expected absorbedCrossGen=true")
	}
	basis := leafGenerationPackCopyBasis{
		sourceGenerations: map[uint64]leafGenerationPackSourceGeneration{
			1: {state: leafGenerationStateSealed, fileIDs: []uint32{101}},
		},
	}
	ctx.mergeAbsorbedCrossGenIntoBasis(state, &basis)
	if got, ok := basis.sourceGenerations[2]; !ok || got.state != leafGenerationStateSealed || len(got.fileIDs) != 1 || got.fileIDs[0] != 202 {
		t.Fatalf("expected gen2 merged into basis.sourceGenerations, got %+v", basis.sourceGenerations)
	}
	if !leafGenerationPackSourceGenerationsMatch(state, basis) {
		t.Fatal("expected matching state to pass leafGenerationPackSourceGenerationsMatch")
	}
	mutated := &DBState{
		LeafGenerations: &leafGenerationView{
			Generations: map[uint64]leafGenerationViewGeneration{
				1: {State: leafGenerationStateSealed, FileIDs: []uint32{101}},
				2: {State: leafGenerationStateRetiring, FileIDs: []uint32{202}},
			},
			FileToGeneration: map[uint32]uint64{101: 1, 202: 2},
		},
	}
	if leafGenerationPackSourceGenerationsMatch(mutated, basis) {
		t.Fatal("expected retiring absorbed sibling gen2 to fail leafGenerationPackSourceGenerationsMatch")
	}
}

func TestOuterLeafCoalesce_PrimaryFirstSkipsDistantDenseCrossGenReads(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	restore04A := zipper.SetBalancedInteriorSplitDisabledForTest(true)
	defer restore04A()
	restore499 := SetLeafGenerationPackCoalesceDisabledForTest(false)
	defer restore499()

	dir := t.TempDir()
	opts := Options{
		Dir:                            dir,
		Durability:                     DurabilityWALOffRelaxed,
		DisableBackgroundPrune:         true,
		IndexOuterLeavesInValueLog:     true,
		IndexColumnarLeaves:            true,
		IndexPackedValuePtr:            true,
		LeafPrefixCompression:          true,
		IndexInternalPrefixCompression: true,
		IndexInternalCompactChildRefs:  true,
		IndexShortestSeparators:        true,
		ValueLog:                       ValueLogOptions{PointerThreshold: 1024},
	}

	// Build 1 sparse gen0 leaf followed by 20 dense gen1 leaves in a single
	// height-1 internal node. Packing gen0 should read gen0's 1 primary leaf
	// plus at most its 1 immediate dense gen1 neighbor — NEVER the 19 distant
	// dense gen1 leaves.
	specs := make([]interleavedLeafSpec, 0, 21)
	specs = append(specs, interleavedLeafSpec{
		genIndex: 0,
		entries: []struct {
			key string
			val []byte
		}{{key: "a/0000/00", val: makeCoalesceTestValue('1', 390)}},
	})
	vDense := makeCoalesceTestValue('D', 390)
	for g := 1; g <= 20; g++ {
		var ents []struct {
			key string
			val []byte
		}
		for j := 0; j < 9; j++ {
			ents = append(ents, struct {
				key string
				val []byte
			}{key: fmt.Sprintf("b/%04d/%02d", g, j), val: vDense})
		}
		specs = append(specs, interleavedLeafSpec{genIndex: 1, entries: ents})
	}

	db, leafLog, rawIDs, _, gens, _ := buildInterleavedOuterLeafFixture(t, opts, 2, specs)
	defer func() {
		_ = leafLog.Close()
		_ = db.Close()
	}()
	raw1, raw2 := rawIDs[0], rawIDs[1]
	gen1 := gens[0]

	_, preByFile, prePtrsByFile, preH1 := collectHeight1LeafPtrsByFileID(t, db)
	if preH1 != 1 || preByFile[raw1] != 1 || preByFile[raw2] != 20 {
		t.Fatalf("unexpected fixture layout: h1=%d byFile=%v", preH1, preByFile)
	}

	var readPrimary, readCrossGen int
	restoreHook := registerLeafGenerationCoalesceReadBatchHook(func(ptrs []page.LeafLogPtr) {
		for _, p := range ptrs {
			if p.FileID == raw1 {
				readPrimary++
			} else if p.FileID == raw2 {
				readCrossGen++
			}
		}
	})
	defer restoreHook()

	if _, err := db.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
		GenerationIDs: []uint64{gen1.GenerationID},
		Force:         true,
		Sync:          true,
		LeafFrameK:    8,
	}); err != nil {
		t.Fatalf("LeafGenerationPack(gen1): %v", err)
	}

	if readPrimary != 1 {
		t.Fatalf("expected exactly 1 primary leaf read, got %d", readPrimary)
	}
	if readCrossGen > 1 {
		t.Fatalf("expected primary-first expansion to read <=1 immediate dense cross-gen neighbor (not all 20), got %d", readCrossGen)
	}
	_, postByFile, postPtrsByFile, _ := collectHeight1LeafPtrsByFileID(t, db)
	if postByFile[raw1] != 0 || postByFile[raw2] != 20 {
		t.Fatalf("unexpected post-pack leaf counts: %v", postByFile)
	}
	for i := range prePtrsByFile[raw2] {
		if prePtrsByFile[raw2][i] != postPtrsByFile[raw2][i] {
			t.Fatalf("dense gen2 pointer %d unexpectedly changed", i)
		}
	}
}

func TestOuterLeafCoalesce_PrimaryFirstPreservesMergeAcrossDenseCrossGenPredecessor(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	restore04A := zipper.SetBalancedInteriorSplitDisabledForTest(true)
	defer restore04A()
	restore499 := SetLeafGenerationPackCoalesceDisabledForTest(false)
	defer restore499()

	dir := t.TempDir()
	opts := Options{
		Dir:                            dir,
		Durability:                     DurabilityWALOffRelaxed,
		DisableBackgroundPrune:         true,
		IndexOuterLeavesInValueLog:     true,
		IndexColumnarLeaves:            true,
		IndexPackedValuePtr:            true,
		LeafPrefixCompression:          true,
		IndexInternalPrefixCompression: true,
		IndexInternalCompactChildRefs:  true,
		IndexShortestSeparators:        true,
		ValueLog:                       ValueLogOptions{PointerThreshold: 1024},
	}

	// Layout:
	//   [0..9]  10 distant dense cross-gen leaves (must remain unread)
	//   [10]    very sparse cross-gen leaf (~160 B used)
	//   [11]    dense cross-gen leaf (~3000 B used): pairs with [10] (3160 <= 3840),
	//           cannot pair with [12] (3000 + 1600 = 4600 > 3840)
	//   [12]    sparse primary leaf (~1600 B used, < 50% of 4096):
	//           extends group [10, 11] -> [10, 11, 12], compacting 3 leaves into 2!
	makeEntries := func(prefix string, count int, valSize int, tag byte) []struct {
		key string
		val []byte
	} {
		v := makeCoalesceTestValue(tag, valSize)
		ents := make([]struct {
			key string
			val []byte
		}, count)
		for i := 0; i < count; i++ {
			ents[i].key = fmt.Sprintf("%s/%02d", prefix, i)
			ents[i].val = v
		}
		return ents
	}

	specs := make([]interleavedLeafSpec, 0, 13)
	for i := 0; i < 10; i++ {
		specs = append(specs, interleavedLeafSpec{
			genIndex: 1,
			entries:  makeEntries(fmt.Sprintf("a/%02d", i), 9, 415, 'X'),
		})
	}
	specs = append(specs,
		interleavedLeafSpec{genIndex: 1, entries: makeEntries("b/00", 1, 120, 'S')},
		interleavedLeafSpec{genIndex: 1, entries: makeEntries("c/00", 7, 390, 'D')},
		interleavedLeafSpec{genIndex: 0, entries: makeEntries("d/00", 4, 380, 'P')},
	)

	db, leafLog, rawIDs, _, gens, expected := buildInterleavedOuterLeafFixture(t, opts, 2, specs)
	defer func() {
		_ = leafLog.Close()
		_ = db.Close()
	}()
	raw1, raw2 := rawIDs[0], rawIDs[1]
	gen1 := gens[0]

	preTotal, preByFile, _, preH1 := collectHeight1LeafPtrsByFileID(t, db)
	if preH1 != 1 || preByFile[raw1] != 1 || preByFile[raw2] != 12 {
		t.Fatalf("unexpected fixture layout: total=%d h1=%d byFile=%v", preTotal, preH1, preByFile)
	}

	var readCrossGen int
	restoreHook := registerLeafGenerationCoalesceReadBatchHook(func(ptrs []page.LeafLogPtr) {
		for _, p := range ptrs {
			if p.FileID == raw2 {
				readCrossGen++
			}
		}
	})
	defer restoreHook()

	if _, err := db.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
		GenerationIDs: []uint64{gen1.GenerationID},
		Force:         true,
		Sync:          true,
		LeafFrameK:    8,
	}); err != nil {
		t.Fatalf("LeafGenerationPack(gen1): %v", err)
	}

	postTotal, postByFile, _, _ := collectHeight1LeafPtrsByFileID(t, db)
	// The 3 leaves [10, 11, 12] must compact into 2 leaves (total drops by 1),
	// leaving the 10 distant dense cross-gen leaves untouched in raw2.
	if postTotal != preTotal-1 {
		t.Fatalf("expected 3-leaf group [sparse cross-gen, dense cross-gen, sparse primary] to compact into 2 leaves: preTotal=%d postTotal=%d byFile=%v", preTotal, postTotal, postByFile)
	}
	if postByFile[raw1] != 0 || postByFile[raw2] != 10 {
		t.Fatalf("expected raw1=0 raw2=10 after compacting [10,11,12], got byFile=%v", postByFile)
	}
	// Only [11], [10], and at most immediate dense neighbor [9] should be read
	// (never the remaining 9 distant dense cross-gen leaves).
	if readCrossGen > 3 {
		t.Fatalf("expected bounded cross-gen reads (<=3), got %d", readCrossGen)
	}
	for k, want := range expected {
		got, err := db.Get([]byte(k))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("Get(%q) mismatch after coalesce: err=%v len=%d want=%d", k, err, len(got), len(want))
		}
	}
}

func TestOuterLeafCoalesce_PrimaryFirstBatchesLongSparseCrossGenRun(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	restore04A := zipper.SetBalancedInteriorSplitDisabledForTest(true)
	defer restore04A()
	restore499 := SetLeafGenerationPackCoalesceDisabledForTest(false)
	defer restore499()

	dir := t.TempDir()
	opts := Options{
		Dir:                            dir,
		Durability:                     DurabilityWALOffRelaxed,
		DisableBackgroundPrune:         true,
		IndexOuterLeavesInValueLog:     true,
		IndexColumnarLeaves:            true,
		IndexPackedValuePtr:            true,
		LeafPrefixCompression:          true,
		IndexInternalPrefixCompression: true,
		IndexInternalCompactChildRefs:  true,
		IndexShortestSeparators:        true,
		ValueLog:                       ValueLogOptions{PointerThreshold: 1024},
	}

	// 1 sparse primary leaf at edge + 24 sparse cross-gen leaves: chunked
	// wave probing must read all 24 in <= 6 batched calls (not 24 serial calls).
	specs := make([]interleavedLeafSpec, 0, 25)
	specs = append(specs, interleavedLeafSpec{
		genIndex: 0,
		entries: []struct {
			key string
			val []byte
		}{{key: "a/0000/00", val: makeCoalesceTestValue('P', 200)}},
	})
	for i := 1; i <= 24; i++ {
		specs = append(specs, interleavedLeafSpec{
			genIndex: 1,
			entries: []struct {
				key string
				val []byte
			}{{key: fmt.Sprintf("b/%04d/00", i), val: makeCoalesceTestValue('S', 200)}},
		})
	}

	db, leafLog, rawIDs, _, gens, expected := buildInterleavedOuterLeafFixture(t, opts, 2, specs)
	defer func() {
		_ = leafLog.Close()
		_ = db.Close()
	}()
	raw1, raw2 := rawIDs[0], rawIDs[1]
	gen1 := gens[0]

	var batchCalls int
	restoreHook := registerLeafGenerationCoalesceReadBatchHook(func(ptrs []page.LeafLogPtr) {
		batchCalls++
	})
	defer restoreHook()

	if _, err := db.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
		GenerationIDs: []uint64{gen1.GenerationID},
		Force:         true,
		Sync:          true,
		LeafFrameK:    8,
	}); err != nil {
		t.Fatalf("LeafGenerationPack(gen1): %v", err)
	}
	if batchCalls > 6 {
		t.Fatalf("expected chunked batch probing (<=6 read batch calls) for 24 sparse cross-gen leaves, got %d", batchCalls)
	}
	_, postByFile, _, _ := collectHeight1LeafPtrsByFileID(t, db)
	if postByFile[raw1] != 0 || postByFile[raw2] != 0 {
		t.Fatalf("expected full coalescing of sparse run: postByFile=%v", postByFile)
	}
	for k, want := range expected {
		got, err := db.Get([]byte(k))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("Get(%q) mismatch: err=%v", k, err)
		}
	}
}

func TestOuterLeafCoalesce_AlreadyLoadedCrossGenPairEvacuatesSibling(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	restore04A := zipper.SetBalancedInteriorSplitDisabledForTest(true)
	defer restore04A()
	restore499 := SetLeafGenerationPackCoalesceDisabledForTest(false)
	defer restore499()

	dir := t.TempDir()
	opts := Options{
		Dir:                            dir,
		Durability:                     DurabilityWALOffRelaxed,
		DisableBackgroundPrune:         true,
		IndexOuterLeavesInValueLog:     true,
		IndexColumnarLeaves:            true,
		IndexPackedValuePtr:            true,
		LeafPrefixCompression:          true,
		IndexInternalPrefixCompression: true,
		IndexInternalCompactChildRefs:  true,
		IndexShortestSeparators:        true,
		ValueLog:                       ValueLogOptions{PointerThreshold: 1024},
	}

	makeEntries := func(prefix string, count int, valSize int, tag byte) []struct {
		key string
		val []byte
	} {
		v := makeCoalesceTestValue(tag, valSize)
		ents := make([]struct {
			key string
			val []byte
		}, count)
		for i := 0; i < count; i++ {
			ents[i].key = fmt.Sprintf("%s/%02d", prefix, i)
			ents[i].val = v
		}
		return ents
	}

	// Four leaves: [primary ~2000B, cross-gen ~3000B, cross-gen ~450B, primary ~3500B].
	// Inner two cross-gen leaves pair with each other (3450 <= 3840) but with
	// neither outer primary. Because both are already loaded by Wave 1, merging
	// them evacuates raw2 cleanly without extra reads.
	specs := []interleavedLeafSpec{
		{genIndex: 0, entries: makeEntries("a/00", 5, 380, 'P')},
		{genIndex: 1, entries: makeEntries("b/00", 7, 405, 'C')},
		{genIndex: 1, entries: makeEntries("c/00", 1, 400, 'C')},
		{genIndex: 0, entries: makeEntries("d/00", 9, 380, 'P')},
	}

	db, leafLog, rawIDs, _, gens, expected := buildInterleavedOuterLeafFixture(t, opts, 2, specs)
	defer func() {
		_ = leafLog.Close()
		_ = db.Close()
	}()
	raw1, raw2 := rawIDs[0], rawIDs[1]
	gen1 := gens[0]

	if _, err := db.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
		GenerationIDs: []uint64{gen1.GenerationID},
		Force:         true,
		Sync:          true,
		LeafFrameK:    8,
	}); err != nil {
		t.Fatalf("LeafGenerationPack(gen1): %v", err)
	}
	_, postByFile, _, _ := collectHeight1LeafPtrsByFileID(t, db)
	if postByFile[raw1] != 0 || postByFile[raw2] != 0 {
		t.Fatalf("expected already-loaded inner cross-gen pair to merge and evacuate raw2: postByFile=%v", postByFile)
	}
	for k, want := range expected {
		got, err := db.Get([]byte(k))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("Get(%q) mismatch: err=%v", k, err)
		}
	}
}

func TestOuterLeafCoalesce_PrimaryFirstStopsSpeculativeChunkAtDenseBarrier(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	restore04A := zipper.SetBalancedInteriorSplitDisabledForTest(true)
	defer restore04A()
	restore499 := SetLeafGenerationPackCoalesceDisabledForTest(false)
	defer restore499()

	dir := t.TempDir()
	opts := Options{
		Dir:                            dir,
		Durability:                     DurabilityWALOffRelaxed,
		DisableBackgroundPrune:         true,
		IndexOuterLeavesInValueLog:     true,
		IndexColumnarLeaves:            true,
		IndexPackedValuePtr:            true,
		LeafPrefixCompression:          true,
		IndexInternalPrefixCompression: true,
		IndexInternalCompactChildRefs:  true,
		IndexShortestSeparators:        true,
		ValueLog:                       ValueLogOptions{PointerThreshold: 1024},
	}

	makeEntries := func(prefix string, count int, valSize int, tag byte) []struct {
		key string
		val []byte
	} {
		v := makeCoalesceTestValue(tag, valSize)
		ents := make([]struct {
			key string
			val []byte
		}, count)
		for i := 0; i < count; i++ {
			ents[i].key = fmt.Sprintf("%s/%02d", prefix, i)
			ents[i].val = v
		}
		return ents
	}

	// Layout:
	//   [0]     sparse primary leaf
	//   [1..2]  2 sparse cross-gen leaves (triggers 8-leaf speculative chunk probe)
	//   [3]     dense unmergeable cross-gen barrier
	//   [4..19] 16 sparse cross-gen leaves beyond the dense barrier
	// Wave 3 speculatively loads [3..10], but must stop at the dense barrier [3]
	// and never launch Wave 4 to read [11..19].
	specs := make([]interleavedLeafSpec, 0, 20)
	specs = append(specs,
		interleavedLeafSpec{genIndex: 0, entries: makeEntries("a/00", 1, 200, 'P')},
		interleavedLeafSpec{genIndex: 1, entries: makeEntries("b/01", 1, 200, 'S')},
		interleavedLeafSpec{genIndex: 1, entries: makeEntries("b/02", 1, 200, 'S')},
		interleavedLeafSpec{genIndex: 1, entries: makeEntries("c/03", 9, 415, 'D')},
	)
	for i := 4; i < 20; i++ {
		specs = append(specs, interleavedLeafSpec{
			genIndex: 1,
			entries:  makeEntries(fmt.Sprintf("d/%02d", i), 1, 200, 'T'),
		})
	}

	db, leafLog, rawIDs, _, gens, expected := buildInterleavedOuterLeafFixture(t, opts, 2, specs)
	defer func() {
		_ = leafLog.Close()
		_ = db.Close()
	}()
	raw1, raw2 := rawIDs[0], rawIDs[1]
	gen1 := gens[0]

	var readCrossGen, batchCalls int
	restoreHook := registerLeafGenerationCoalesceReadBatchHook(func(ptrs []page.LeafLogPtr) {
		batchCalls++
		for _, p := range ptrs {
			if p.FileID == raw2 {
				readCrossGen++
			}
		}
	})
	defer restoreHook()

	if _, err := db.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
		GenerationIDs: []uint64{gen1.GenerationID},
		Force:         true,
		Sync:          true,
		LeafFrameK:    8,
	}); err != nil {
		t.Fatalf("LeafGenerationPack(gen1): %v", err)
	}

	// Wave 0: [0], Wave 1: [1], Wave 2: [2], Wave 3: [3..10] -> 4 batches, 10 cross-gen reads.
	// Never reads [11..19] beyond the dense barrier [3].
	if readCrossGen > 10 {
		t.Fatalf("speculative probe restarted past dense barrier: readCrossGen=%d (want <=10)", readCrossGen)
	}
	if batchCalls > 4 {
		t.Fatalf("unexpected extra probe waves past dense barrier: batchCalls=%d (want <=4)", batchCalls)
	}
	_, postByFile, _, _ := collectHeight1LeafPtrsByFileID(t, db)
	if postByFile[raw1] != 0 {
		t.Fatalf("expected raw1 evacuated, got postByFile=%v", postByFile)
	}
	// Dense barrier [3] + unread leaves [11..19] = 10 untouched raw2 leaves.
	if postByFile[raw2] < 10 {
		t.Fatalf("expected dense barrier and distant leaves beyond it untouched (>=10 raw2 leaves), got postByFile=%v", postByFile)
	}
	for k, want := range expected {
		got, err := db.Get([]byte(k))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("Get(%q) mismatch: err=%v", k, err)
		}
	}
}

func TestOuterLeafCoalesce_PrimaryFirstContinuesPastAdmittedDenseLeafIntoSparseTail(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	restore04A := zipper.SetBalancedInteriorSplitDisabledForTest(true)
	defer restore04A()
	restore499 := SetLeafGenerationPackCoalesceDisabledForTest(false)
	defer restore499()

	dir := t.TempDir()
	opts := Options{
		Dir:                            dir,
		Durability:                     DurabilityWALOffRelaxed,
		DisableBackgroundPrune:         true,
		IndexOuterLeavesInValueLog:     true,
		IndexColumnarLeaves:            true,
		IndexPackedValuePtr:            true,
		LeafPrefixCompression:          true,
		IndexInternalPrefixCompression: true,
		IndexInternalCompactChildRefs:  true,
		IndexShortestSeparators:        true,
		ValueLog:                       ValueLogOptions{PointerThreshold: 1024},
	}

	makeEntries := func(prefix string, count int, valSize int, tag byte) []struct {
		key string
		val []byte
	} {
		v := makeCoalesceTestValue(tag, valSize)
		ents := make([]struct {
			key string
			val []byte
		}, count)
		for i := 0; i < count; i++ {
			ents[i].key = fmt.Sprintf("%s/%02d", prefix, i)
			ents[i].val = v
		}
		return ents
	}

	// Layout:
	//   [0]     sparse primary (~250B)
	//   [1..2]  2 sparse cross-gen leaves (~200B each) -> triggers 8-leaf probe [3..10]
	//   [3]     dense cross-gen leaf (~3000B): pairs with [2] (~3200 <= 3840),
	//           cannot pair with [4] (~3000 + ~1600 = 4600 > 3840),
	//           but [4] is sparse (< 50% full) so the established group extends!
	//   [4..15] 12 sparse cross-gen leaves (~1600B each) extending beyond the
	//           first 8-leaf probe chunk [3..10].
	specs := make([]interleavedLeafSpec, 0, 16)
	specs = append(specs,
		interleavedLeafSpec{genIndex: 0, entries: makeEntries("a/00", 1, 200, 'P')},
		interleavedLeafSpec{genIndex: 1, entries: makeEntries("b/01", 1, 160, 'S')},
		interleavedLeafSpec{genIndex: 1, entries: makeEntries("b/02", 1, 160, 'S')},
		interleavedLeafSpec{genIndex: 1, entries: makeEntries("c/03", 7, 390, 'D')},
	)
	for i := 4; i < 16; i++ {
		specs = append(specs, interleavedLeafSpec{
			genIndex: 1,
			entries:  makeEntries(fmt.Sprintf("d/%02d", i), 4, 380, 'T'),
		})
	}

	db, leafLog, rawIDs, _, gens, expected := buildInterleavedOuterLeafFixture(t, opts, 2, specs)
	defer func() {
		_ = leafLog.Close()
		_ = db.Close()
	}()
	raw1, raw2 := rawIDs[0], rawIDs[1]
	gen1 := gens[0]

	if _, err := db.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
		GenerationIDs: []uint64{gen1.GenerationID},
		Force:         true,
		Sync:          true,
		LeafFrameK:    8,
	}); err != nil {
		t.Fatalf("LeafGenerationPack(gen1): %v", err)
	}
	_, postByFile, _, _ := collectHeight1LeafPtrsByFileID(t, db)
	if postByFile[raw1] != 0 || postByFile[raw2] != 0 {
		t.Fatalf("expected admitted dense leaf to continue probing into full sparse tail and evacuate raw2, got postByFile=%v", postByFile)
	}
	for k, want := range expected {
		got, err := db.Get([]byte(k))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("Get(%q) mismatch: err=%v", k, err)
		}
	}
}

func TestOuterLeafCoalesce_PrimaryFirstBatchesAlternatingMergeableRun(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	restore04A := zipper.SetBalancedInteriorSplitDisabledForTest(true)
	defer restore04A()
	restore499 := SetLeafGenerationPackCoalesceDisabledForTest(false)
	defer restore499()

	dir := t.TempDir()
	opts := Options{
		Dir:                            dir,
		Durability:                     DurabilityWALOffRelaxed,
		DisableBackgroundPrune:         true,
		IndexOuterLeavesInValueLog:     true,
		IndexColumnarLeaves:            true,
		IndexPackedValuePtr:            true,
		LeafPrefixCompression:          true,
		IndexInternalPrefixCompression: true,
		IndexInternalCompactChildRefs:  true,
		IndexShortestSeparators:        true,
		ValueLog:                       ValueLogOptions{PointerThreshold: 1024},
	}

	makeEntries := func(prefix string, count int, valSize int, tag byte) []struct {
		key string
		val []byte
	} {
		v := makeCoalesceTestValue(tag, valSize)
		ents := make([]struct {
			key string
			val []byte
		}, count)
		for i := 0; i < count; i++ {
			ents[i].key = fmt.Sprintf("%s/%02d", prefix, i)
			ents[i].val = v
		}
		return ents
	}

	// 1 sparse primary + 24 alternating dense (~2800B) and sparse (~250B)
	// cross-gen leaves: every adjacent pair fits together, so directional
	// mergeable-streak batching must read all 24 in <= 7 batches (not 25).
	specs := make([]interleavedLeafSpec, 0, 25)
	specs = append(specs, interleavedLeafSpec{
		genIndex: 0,
		entries:  makeEntries("a/00", 1, 200, 'P'),
	})
	for i := 1; i <= 24; i++ {
		if i%2 == 1 {
			specs = append(specs, interleavedLeafSpec{
				genIndex: 1,
				entries:  makeEntries(fmt.Sprintf("b/%02d", i), 7, 360, 'D'),
			})
		} else {
			specs = append(specs, interleavedLeafSpec{
				genIndex: 1,
				entries:  makeEntries(fmt.Sprintf("b/%02d", i), 1, 200, 'S'),
			})
		}
	}

	db, leafLog, rawIDs, _, gens, expected := buildInterleavedOuterLeafFixture(t, opts, 2, specs)
	defer func() {
		_ = leafLog.Close()
		_ = db.Close()
	}()
	raw1, raw2 := rawIDs[0], rawIDs[1]
	gen1 := gens[0]

	var batchCalls int
	restoreHook := registerLeafGenerationCoalesceReadBatchHook(func(ptrs []page.LeafLogPtr) {
		batchCalls++
	})
	defer restoreHook()

	if _, err := db.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
		GenerationIDs: []uint64{gen1.GenerationID},
		Force:         true,
		Sync:          true,
		LeafFrameK:    8,
	}); err != nil {
		t.Fatalf("LeafGenerationPack(gen1): %v", err)
	}
	if batchCalls > 7 {
		t.Fatalf("expected directional mergeable-streak batching (<=7 read batches) for 24 alternating leaves, got %d", batchCalls)
	}
	_, postByFile, _, _ := collectHeight1LeafPtrsByFileID(t, db)
	if postByFile[raw1] != 0 || postByFile[raw2] != 0 {
		t.Fatalf("expected full coalescing of alternating mergeable run: postByFile=%v", postByFile)
	}
	for k, want := range expected {
		got, err := db.Get([]byte(k))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("Get(%q) mismatch: err=%v", k, err)
		}
	}
}

func TestOuterLeafCoalesce_PrimaryFirstStopsWhenFirstSparseNeighborCannotJoinDensePrimary(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	restore04A := zipper.SetBalancedInteriorSplitDisabledForTest(true)
	defer restore04A()
	restore499 := SetLeafGenerationPackCoalesceDisabledForTest(false)
	defer restore499()

	dir := t.TempDir()
	opts := Options{
		Dir:                            dir,
		Durability:                     DurabilityWALOffRelaxed,
		DisableBackgroundPrune:         true,
		IndexOuterLeavesInValueLog:     true,
		IndexColumnarLeaves:            true,
		IndexPackedValuePtr:            true,
		LeafPrefixCompression:          true,
		IndexInternalPrefixCompression: true,
		IndexInternalCompactChildRefs:  true,
		IndexShortestSeparators:        true,
		ValueLog:                       ValueLogOptions{PointerThreshold: 1024},
	}

	makeEntries := func(prefix string, count int, valSize int, tag byte) []struct {
		key string
		val []byte
	} {
		v := makeCoalesceTestValue(tag, valSize)
		ents := make([]struct {
			key string
			val []byte
		}, count)
		for i := 0; i < count; i++ {
			ents[i].key = fmt.Sprintf("%s/%02d", prefix, i)
			ents[i].val = v
		}
		return ents
	}

	// Layout:
	//   [0]     lone dense primary (~3450B, eligible to probe right)
	//   [1..12] 12 sparse cross-gen leaves (~1000B each): [1] cannot pair with [0]
	//           (3450 + 1000 = 4450 > 3840), so probing must stop at [1] and never
	//           read or decompress [2..12].
	specs := make([]interleavedLeafSpec, 0, 13)
	specs = append(specs, interleavedLeafSpec{
		genIndex: 0,
		entries:  makeEntries("a/00", 8, 415, 'P'),
	})
	for i := 1; i <= 12; i++ {
		specs = append(specs, interleavedLeafSpec{
			genIndex: 1,
			entries:  makeEntries(fmt.Sprintf("b/%02d", i), 3, 320, 'S'),
		})
	}

	db, leafLog, rawIDs, _, gens, expected := buildInterleavedOuterLeafFixture(t, opts, 2, specs)
	defer func() {
		_ = leafLog.Close()
		_ = db.Close()
	}()
	raw1, raw2 := rawIDs[0], rawIDs[1]
	gen1 := gens[0]

	var readCrossGen, batchCalls int
	restoreHook := registerLeafGenerationCoalesceReadBatchHook(func(ptrs []page.LeafLogPtr) {
		batchCalls++
		for _, p := range ptrs {
			if p.FileID == raw2 {
				readCrossGen++
			}
		}
	})
	defer restoreHook()

	if _, err := db.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
		GenerationIDs: []uint64{gen1.GenerationID},
		Force:         true,
		Sync:          true,
		LeafFrameK:    8,
	}); err != nil {
		t.Fatalf("LeafGenerationPack(gen1): %v", err)
	}
	if readCrossGen != 1 {
		t.Fatalf("expected lone dense primary to read only first non-fitting sparse neighbor (1), got %d", readCrossGen)
	}
	if batchCalls != 2 {
		t.Fatalf("expected exactly 2 read batches (primary + first neighbor), got %d", batchCalls)
	}
	_, postByFile, _, _ := collectHeight1LeafPtrsByFileID(t, db)
	if postByFile[raw1] != 0 || postByFile[raw2] != 12 {
		t.Fatalf("expected raw1 evacuated and all 12 sibling leaves untouched, got postByFile=%v", postByFile)
	}
	for k, want := range expected {
		got, err := db.Get([]byte(k))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("Get(%q) mismatch: err=%v", k, err)
		}
	}
}

func TestOuterLeafCoalesce_PrimaryPairSeedsMergeGroupIntoSparseSiblingTail(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	restore04A := zipper.SetBalancedInteriorSplitDisabledForTest(true)
	defer restore04A()
	restore499 := SetLeafGenerationPackCoalesceDisabledForTest(false)
	defer restore499()

	dir := t.TempDir()
	opts := Options{
		Dir:                            dir,
		Durability:                     DurabilityWALOffRelaxed,
		DisableBackgroundPrune:         true,
		IndexOuterLeavesInValueLog:     true,
		IndexColumnarLeaves:            true,
		IndexPackedValuePtr:            true,
		LeafPrefixCompression:          true,
		IndexInternalPrefixCompression: true,
		IndexInternalCompactChildRefs:  true,
		IndexShortestSeparators:        true,
		ValueLog:                       ValueLogOptions{PointerThreshold: 1024},
	}

	makeEntries := func(prefix string, count int, valSize int, tag byte) []struct {
		key string
		val []byte
	} {
		v := makeCoalesceTestValue(tag, valSize)
		ents := make([]struct {
			key string
			val []byte
		}, count)
		for i := 0; i < count; i++ {
			ents[i].key = fmt.Sprintf("%s/%02d", prefix, i)
			ents[i].val = v
		}
		return ents
	}

	// Layout:
	//   [0]     sparse primary (~500B)
	//   [1]     dense primary (~3150B): pairs with [0] (3650 <= 3840) to start a
	//           merge group, but cannot pair directly with [2] (~1000B).
	//   [2..5]  4 sparse cross-gen leaves (~1000B each): because [0,1] already
	//           seeded inMergeGroup, the rightward probe must continue through
	//           all 4 sparse cross-gen leaves and evacuate raw2 completely.
	specs := []interleavedLeafSpec{
		{genIndex: 0, entries: makeEntries("a/00", 1, 450, 'P')},
		{genIndex: 0, entries: makeEntries("b/01", 8, 380, 'P')},
		{genIndex: 1, entries: makeEntries("c/02", 3, 320, 'S')},
		{genIndex: 1, entries: makeEntries("c/03", 3, 320, 'S')},
		{genIndex: 1, entries: makeEntries("c/04", 3, 320, 'S')},
		{genIndex: 1, entries: makeEntries("c/05", 3, 320, 'S')},
	}

	db, leafLog, rawIDs, _, gens, expected := buildInterleavedOuterLeafFixture(t, opts, 2, specs)
	defer func() {
		_ = leafLog.Close()
		_ = db.Close()
	}()
	raw1, raw2 := rawIDs[0], rawIDs[1]
	gen1 := gens[0]

	if _, err := db.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
		GenerationIDs: []uint64{gen1.GenerationID},
		Force:         true,
		Sync:          true,
		LeafFrameK:    8,
	}); err != nil {
		t.Fatalf("LeafGenerationPack(gen1): %v", err)
	}
	_, postByFile, _, _ := collectHeight1LeafPtrsByFileID(t, db)
	if postByFile[raw1] != 0 || postByFile[raw2] != 0 {
		t.Fatalf("expected primary pair [0,1] to seed inMergeGroup and coalesce full sparse sibling tail: postByFile=%v", postByFile)
	}
	for k, want := range expected {
		got, err := db.Get([]byte(k))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("Get(%q) mismatch: err=%v", k, err)
		}
	}
}

func TestOuterLeafCoalesce_PrimaryFirstResumesSparseTailWhenDensePrimaryBridgedFromLeft(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	restore04A := zipper.SetBalancedInteriorSplitDisabledForTest(true)
	defer restore04A()
	restore499 := SetLeafGenerationPackCoalesceDisabledForTest(false)
	defer restore499()

	dir := t.TempDir()
	opts := Options{
		Dir:                            dir,
		Durability:                     DurabilityWALOffRelaxed,
		DisableBackgroundPrune:         true,
		IndexOuterLeavesInValueLog:     true,
		IndexColumnarLeaves:            true,
		IndexPackedValuePtr:            true,
		LeafPrefixCompression:          true,
		IndexInternalPrefixCompression: true,
		IndexInternalCompactChildRefs:  true,
		IndexShortestSeparators:        true,
		ValueLog:                       ValueLogOptions{PointerThreshold: 1024},
	}

	makeEntries := func(prefix string, count int, valSize int, tag byte) []struct {
		key string
		val []byte
	} {
		v := makeCoalesceTestValue(tag, valSize)
		ents := make([]struct {
			key string
			val []byte
		}, count)
		for i := 0; i < count; i++ {
			ents[i].key = fmt.Sprintf("%s/%02d", prefix, i)
			ents[i].val = v
		}
		return ents
	}

	// Layout:
	//   [0] A: sparse primary (~450B)
	//   [1] B: sparse cross-gen (~450B), queued by A, fits with C (~3600 <= 3840)
	//   [2] C: dense primary (~3150B), cannot pair directly with D (~1000B)
	//   [3] D: sparse cross-gen (~1000B)
	//   [4] E: sparse cross-gen (~1000B)
	// Wave 1 loads B and D; because B bridges A->B->C into a merge group, C's
	// rightward ray must continue past D to load and coalesce E too.
	specs := []interleavedLeafSpec{
		{genIndex: 0, entries: makeEntries("a/00", 1, 400, 'P')},
		{genIndex: 1, entries: makeEntries("b/01", 1, 400, 'S')},
		{genIndex: 0, entries: makeEntries("c/02", 8, 380, 'P')},
		{genIndex: 1, entries: makeEntries("d/03", 3, 320, 'S')},
		{genIndex: 1, entries: makeEntries("e/04", 3, 320, 'S')},
	}

	db, leafLog, rawIDs, _, gens, expected := buildInterleavedOuterLeafFixture(t, opts, 2, specs)
	defer func() {
		_ = leafLog.Close()
		_ = db.Close()
	}()
	raw1, raw2 := rawIDs[0], rawIDs[1]
	gen1 := gens[0]

	if _, err := db.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
		GenerationIDs: []uint64{gen1.GenerationID},
		Force:         true,
		Sync:          true,
		LeafFrameK:    8,
	}); err != nil {
		t.Fatalf("LeafGenerationPack(gen1): %v", err)
	}
	_, postByFile, _, _ := collectHeight1LeafPtrsByFileID(t, db)
	if postByFile[raw1] != 0 || postByFile[raw2] != 0 {
		t.Fatalf("expected bridged dense primary C to coalesce full sparse tail D+E: postByFile=%v", postByFile)
	}
	for k, want := range expected {
		got, err := db.Get([]byte(k))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("Get(%q) mismatch: err=%v", k, err)
		}
	}
}
