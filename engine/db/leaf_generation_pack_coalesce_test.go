package db

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
	"time"

	"treedb.dev/engine/page"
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
	compactStart := time.Now()
	stats, err := db.CompactStorage(context.Background(), CompactStorageOptions{
		Mode: CompactStorageExhaustive,
	})
	if err != nil {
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

	if _, err := db.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageExhaustive}); err != nil {
		t.Fatal(err)
	}

	c := collectOuterLeafTreeCensus(t, db)
	if c.emptyLeaves != 0 {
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
