package db

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/engine/page"
	"treedb.dev/internal/adaptive"
	"treedb.dev/internal/node"
	"treedb.dev/internal/valuelog"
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
	if verifyRefusal != nil {
		// CompactStorage drains dirty height-1 twig deltas before attempting
		// leaf-generation-pack promotion. On platforms without pack promotion,
		// drain those deltas first and re-snapshot afterPruneReinsert so the
		// pre/post assertion isolates refused promotion (rather than twig drain).
		if err := db.DrainAllTwigDeltas(context.Background()); err != nil {
			t.Fatalf("%s: DrainAllTwigDeltas before refused CompactStorage: %v", name, err)
		}
		afterPruneReinsert = collectOuterLeafTreeCensus(t, db)
	}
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

type w13e1RingOrFailAllocator struct {
	ring      []uint64
	calls     int
	failAt    int // 1-indexed call number to fail on (0 = never fail)
	injectErr error
}

func (a *w13e1RingOrFailAllocator) Alloc(_ uint64) (uint64, error) {
	a.calls++
	if a.failAt > 0 && a.calls == a.failAt {
		if a.injectErr != nil {
			return 0, a.injectErr
		}
		return 0, errors.New("w13e1 injected alloc error")
	}
	return a.ring[(a.calls-1)%len(a.ring)], nil
}

func w13e1RaceEnabled() bool {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return false
	}
	for _, s := range info.Settings {
		if s.Key == "-race" && s.Value == "true" {
			return true
		}
	}
	return false
}

func w13e1BuildUpperInternalPageNodes(tb testing.TB, count int) (prefixUpper, plainUpper, baseDeltaFlagged node.Node) {
	tb.Helper()
	buildWithOpts := func(opts node.BuilderOptions, addLeafLogHeaderBit bool) node.Node {
		buf := make([]byte, page.PageSize)
		b := node.NewBuilderWithOptions(buf, page.PageTypeInternal, opts)
		b.SetPageID(42)
		for i := 0; i < count; i++ {
			var key []byte
			if i > 0 {
				key = []byte(fmt.Sprintf("k/%06d", i))
			}
			if err := b.AddInternalChildRef(key, page.PageChildRef(uint64(10_000+i))); err != nil {
				tb.Fatalf("AddInternalChildRef(%d): %v", i, err)
			}
		}
		b.FinishNoNode()
		if addLeafLogHeaderBit {
			const rawInternalLeafLogRefsFlag uint16 = 0x0080
			flags := binary.LittleEndian.Uint16(buf[12:14]) | rawInternalLeafLogRefsFlag
			binary.LittleEndian.PutUint16(buf[12:14], flags)
			page.UpdateChecksum(buf)
		}
		return node.NewNodeView(buf)
	}

	prefixUpper = buildWithOpts(node.BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}, false)
	plainUpper = buildWithOpts(node.BuilderOptions{}, false)
	baseDeltaFlagged = buildWithOpts(node.BuilderOptions{
		InternalBaseDelta: true,
	}, true)
	if !baseDeltaFlagged.InternalLeafLogRefsEnabled() || !baseDeltaFlagged.InternalBaseDeltaEnabled() {
		tb.Fatalf("expected baseDeltaFlagged to have both InternalLeafLogRefsEnabled and InternalBaseDeltaEnabled")
	}
	return prefixUpper, plainUpper, baseDeltaFlagged
}

type w13e1PassthroughStreamFixture struct {
	db             *DB
	snap           *Snapshot
	inLog          *rewriteWriter
	outLog         *rewriteWriter
	sourceFileID   uint32
	rootID         uint64
	h1IDs          []uint64
	scratchPageIDs []uint64
	untouchedH1    node.Node
	firstH1        node.Node
}

func w13e1NewPassthroughStreamFixture(tb testing.TB, numH1Nodes, leavesPerH1 int) *w13e1PassthroughStreamFixture {
	tb.Helper()
	dir := tb.TempDir()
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
	}
	db, err := Open(opts)
	if err != nil {
		tb.Fatalf("Open: %v", err)
	}
	inLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 128<<20)
	inLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	inLog.setLeafBlockCompression(false)
	inLog.leafBlockCodec = valuelog.BlockCodecNone
	db.SetLeafPageLog(inLog)

	leafOpts := node.BuilderOptions{
		LeafPrefixCompression: opts.LeafPrefixCompression,
		LeafColumnar:          opts.IndexColumnarLeaves,
		PackedValuePtr:        opts.IndexPackedValuePtr,
	}
	val := makeCoalesceTestValue('D', 380)
	totalLeaves := numH1Nodes * leavesPerH1
	ptrs := make([]page.LeafLogPtr, totalLeaves)
	seps := make([][]byte, totalLeaves)
	for i := 0; i < totalLeaves; i++ {
		raw := make([]byte, page.PageSize)
		lb := node.NewBuilderWithOptions(raw, page.PageTypeLeaf, leafOpts)
		lb.SetPageID(0)
		for e := 0; e < 9; e++ {
			k := []byte(fmt.Sprintf("stream/k/%06d/%02d", i, e))
			if e == 0 {
				seps[i] = k
			}
			if err := lb.TryAddLeafEntryWithRevisionReserve(k, val, node.FlagInline, page.ValuePtr{}, 0, 0); err != nil {
				tb.Fatalf("TryAddLeafEntry(%d,%d): %v", i, e, err)
			}
		}
		lb.FinishNoNode()
		ln := node.NewNodeView(raw)
		if ln.FreeSpace() > outerLeafCoalesceSparseFreeSpaceThreshold {
			tb.Fatalf("fixture leaf %d unexpectedly sparse: free=%d", i, ln.FreeSpace())
		}
		ptr, err := inLog.AppendLeafPage(raw)
		if err != nil {
			tb.Fatalf("AppendLeafPage(%d): %v", i, err)
		}
		ptrs[i] = ptr
	}
	if err := inLog.Flush(); err != nil {
		tb.Fatalf("inLog.Flush: %v", err)
	}
	_, fid, ok := inLog.CurrentValueLogSegment()
	if !ok || fid == 0 {
		tb.Fatalf("CurrentValueLogSegment ok=%v fid=%d", ok, fid)
	}
	if err := db.RefreshValueLogSet(); err != nil {
		tb.Fatalf("RefreshValueLogSet: %v", err)
	}

	idx := db.idx.Load()
	ibOpts := node.BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}
	h1IDs := make([]uint64, numH1Nodes)
	var firstH1Buf []byte
	for h := 0; h < numH1Nodes; h++ {
		pid, err := idx.allocator.AllocAppend()
		if err != nil {
			tb.Fatalf("AllocAppend h1(%d): %v", h, err)
		}
		pbuf, err := idx.pager.GetForWrite(pid)
		if err != nil {
			tb.Fatalf("GetForWrite h1(%d): %v", h, err)
		}
		ib := node.NewBuilderWithOptions(pbuf, page.PageTypeInternal, ibOpts)
		ib.SetPageID(pid)
		base := h * leavesPerH1
		for j := 0; j < leavesPerH1; j++ {
			var k []byte
			if j > 0 {
				k = seps[base+j]
			}
			if err := ib.AddInternalChildRef(k, page.LeafLogChildRef(ptrs[base+j])); err != nil {
				tb.Fatalf("AddInternalChildRef h1(%d,%d): %v", h, j, err)
			}
		}
		ib.FinishNoNode()
		h1IDs[h] = pid
		if h == 0 {
			firstH1Buf = append([]byte(nil), pbuf...)
		}
	}

	rootID, err := idx.allocator.AllocAppend()
	if err != nil {
		tb.Fatalf("AllocAppend root: %v", err)
	}
	rbuf, err := idx.pager.GetForWrite(rootID)
	if err != nil {
		tb.Fatalf("GetForWrite root: %v", err)
	}
	rb := node.NewBuilderWithOptions(rbuf, page.PageTypeInternal, ibOpts)
	rb.SetPageID(rootID)
	for h := 0; h < numH1Nodes; h++ {
		var k []byte
		if h > 0 {
			k = seps[h*leavesPerH1]
		}
		if err := rb.AddInternalChildRef(k, page.PageChildRef(h1IDs[h])); err != nil {
			tb.Fatalf("AddInternalChildRef root(%d): %v", h, err)
		}
	}
	rb.FinishNoNode()

	scratchIDs := make([]uint64, numH1Nodes*2+8)
	for s := range scratchIDs {
		pid, err := idx.allocator.AllocAppend()
		if err != nil {
			tb.Fatalf("AllocAppend scratch(%d): %v", s, err)
		}
		if _, err := idx.pager.GetForWrite(pid); err != nil {
			tb.Fatalf("GetForWrite scratch(%d): %v", s, err)
		}
		scratchIDs[s] = pid
	}

	// Build a 128-leaf pure height-1 untouched node for pre-scan benchmarks.
	untouchedBuf := make([]byte, page.PageSize)
	ub := node.NewBuilderWithOptions(untouchedBuf, page.PageTypeInternal, ibOpts)
	ub.SetPageID(999)
	limit := 128
	if limit > totalLeaves {
		limit = totalLeaves
	}
	for j := 0; j < limit; j++ {
		var k []byte
		if j > 0 {
			k = []byte(fmt.Sprintf("u/%06d", j))
		}
		if err := ub.AddInternalChildRef(k, page.LeafLogChildRef(ptrs[j])); err != nil {
			tb.Fatalf("AddInternalChildRef untouched(%d): %v", j, err)
		}
	}
	ub.FinishNoNode()

	outDir := filepath.Join(dir, "out_pack")
	if err := os.MkdirAll(LeafLogDirPath(outDir), 0o700); err != nil {
		tb.Fatalf("MkdirAll outDir: %v", err)
	}
	outLog := newRewriteWriter(ValueLogDirPath(outDir), 0, 0, 256<<20)
	outLog.ConfigureLeafLog(LeafLogDirPath(outDir), rewriteLeafLogLaneID, 1)
	outLog.setLeafBlockCompression(false)
	outLog.leafBlockCodec = valuelog.BlockCodecNone

	snap := db.AcquireSnapshot()
	if snap == nil {
		tb.Fatal("AcquireSnapshot returned nil")
	}

	return &w13e1PassthroughStreamFixture{
		db:             db,
		snap:           snap,
		inLog:          inLog,
		outLog:         outLog,
		sourceFileID:   page.ValueLogFileID(fid),
		rootID:         rootID,
		h1IDs:          h1IDs,
		scratchPageIDs: scratchIDs,
		untouchedH1:    node.NewNodeView(untouchedBuf),
		firstH1:        node.NewNodeView(firstH1Buf),
	}
}

func (f *w13e1PassthroughStreamFixture) close() {
	if f.snap != nil {
		_ = f.snap.Close()
	}
	if f.outLog != nil {
		_ = f.outLog.Close()
	}
	if f.inLog != nil {
		_ = f.inLog.Close()
	}
	if f.db != nil {
		_ = f.db.Close()
	}
}

func (f *w13e1PassthroughStreamFixture) newRewriteCtx(leafFrameK int, alloc *w13e1RingOrFailAllocator) *leafRefRewriteCtx {
	return &leafRefRewriteCtx{
		ctx:                       context.Background(),
		db:                        f.db,
		pager:                     f.snap.idx.pager,
		leafReader:                f.snap.reader,
		alloc:                     alloc,
		writer:                    f.outLog,
		ridAlloc:                  newRewriteRIDAllocator(1, nil),
		hasSingleID:               true,
		singleSourceID:            f.sourceFileID,
		leafFrameK:                leafFrameK,
		snapshotBackedLeafReader:  true,
		enableLeafReadAheadWindow: true,
	}
}

func TestPlanHeight1InternalCoalescing_W13E1_PageChildShortCircuitZeroAlloc(t *testing.T) {
	prefixUpper, plainUpper, baseDeltaFlagged := w13e1BuildUpperInternalPageNodes(t, 160)
	ctx := &leafRefRewriteCtx{
		hasSingleID:    true,
		singleSourceID: page.ValueLogFileID(7),
	}
	var pending []coalescedLeafEmit

	cases := []struct {
		name string
		n    node.Node
	}{
		{name: "PrefixCompressed160PageChildren", n: prefixUpper},
		{name: "Plain160PageChildren", n: plainUpper},
		{name: "BaseDeltaWithLeafLogBit160PageChildren", n: baseDeltaFlagged},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, allowRec := range []bool{false, true} {
				nView := tc.n
				h1, handled, err := ctx.planHeight1InternalCoalescing(&nView, allowRec, &pending)
				if err != nil {
					t.Fatalf("allowRecursive=%v returned unexpected error: %v", allowRec, err)
				}
				if handled || h1 != nil {
					t.Fatalf("allowRecursive=%v expected handled=false, h1=nil for ChildRefPage internal node; got handled=%v h1=%+v", allowRec, handled, h1)
				}
				if len(pending) != 0 {
					t.Fatalf("allowRecursive=%v mutated pendingEmits (len=%d)", allowRec, len(pending))
				}
				allocs := testing.AllocsPerRun(100, func() {
					nv := tc.n
					_, h, e := ctx.planHeight1InternalCoalescing(&nv, allowRec, &pending)
					if e != nil || h {
						t.Fatalf("unexpected result inside AllocsPerRun: handled=%v err=%v", h, e)
					}
				})
				if allocs != 0 {
					t.Fatalf("allowRecursive=%v expected 0 allocs/op on 160-child ChildRefPage short-circuit, got %.2f", allowRec, allocs)
				}
			}
		})
	}
}

func TestPlanHeight1InternalCoalescing_W13E1_KeySlabCapacityFenceAndEmptyNilParity(t *testing.T) {
	fix := w13e1NewPassthroughStreamFixture(t, 1, 64)
	defer fix.close()

	ringAlloc := &w13e1RingOrFailAllocator{ring: fix.scratchPageIDs}
	ctx := fix.newRewriteCtx(4, ringAlloc)
	var pending []coalescedLeafEmit

	nView := fix.firstH1
	h1, handled, err := ctx.planHeight1InternalCoalescing(&nView, false, &pending)
	if err != nil || !handled || h1 == nil {
		t.Fatalf("planHeight1InternalCoalescing failed: handled=%v h1=%v err=%v", handled, h1, err)
	}
	if len(h1.entries) != 64 {
		t.Fatalf("expected 64 entries, got %d", len(h1.entries))
	}
	if h1.entries[0].key != nil {
		t.Fatalf("expected entry 0 empty key to remain nil, got non-nil len=%d cap=%d", len(h1.entries[0].key), cap(h1.entries[0].key))
	}
	for i := 1; i < len(h1.entries); i++ {
		k := h1.entries[i].key
		if len(k) == 0 {
			t.Fatalf("expected non-empty separator key at entry %d", i)
		}
		if cap(k) != len(k) {
			t.Fatalf("entry %d separator key is not capacity-fenced: len=%d cap=%d", i, len(k), cap(k))
		}
	}

	// Appending to entry 1's key MUST allocate a fresh slice and NEVER overwrite entry 2's key.
	wantKey2 := append([]byte(nil), h1.entries[2].key...)
	mutated1 := append(h1.entries[1].key, []byte("OVERWRITE_NEIGHBOR")...)
	if len(mutated1) <= len(h1.entries[1].key) {
		t.Fatalf("expected append on entry 1 key to grow slice")
	}
	if !bytes.Equal(h1.entries[2].key, wantKey2) {
		t.Fatalf("append on entry 1 key corrupted adjacent entry 2 key: got=%q want=%q", string(h1.entries[2].key), string(wantKey2))
	}

	// Flush and verify steady-state planning a 64-leaf height-1 node on a warm
	// leafRefRewriteCtx avoids per-key (63) and per-4KiB-page (64) heap allocations.
	if _, err := ctx.appendCoalescedLeafEmits(pending); err != nil {
		t.Fatalf("appendCoalescedLeafEmits warmup: %v", err)
	}
	releaseCoalesceEmitSlice(pending)
	pending = pending[:0]

	allocs := testing.AllocsPerRun(50, func() {
		nv := fix.firstH1
		planned, ok, planErr := ctx.planHeight1InternalCoalescing(&nv, false, &pending)
		if planErr != nil || !ok || planned == nil {
			t.Fatalf("planHeight1InternalCoalescing: ok=%v err=%v", ok, planErr)
		}
		releaseCoalesceEmitSlice(pending)
		pending = pending[:0]
	})
	maxAllocs := 20.0
	if w13e1RaceEnabled() {
		// Go's sync.Pool randomly drops 25% of Put calls under -race (~16 of 64 pages).
		maxAllocs = 45.0
	}
	if allocs > maxAllocs {
		t.Fatalf("expected pooled pages + keySlab to keep 64-leaf planHeight1InternalCoalescing <= %.0f allocs/op, got %.2f", maxAllocs, allocs)
	}
}

func TestOuterLeafCoalesce_W13E1_MultiChunkStreamPoolReuseAndReopen(t *testing.T) {
	// Part A: Multi-chunk (> 32*k = 128 leaves at k=4) stream allocation check
	// verifying flush(false) recycles 4 KiB passthrough page buffers across chunks.
	const (
		numH1       = 5
		leavesPerH1 = 64
		totalLeaves = numH1 * leavesPerH1 // 320 leaves > 128 flushThreshold (k=4)
	)
	fix := w13e1NewPassthroughStreamFixture(t, numH1, leavesPerH1)
	defer fix.close()

	ringAlloc := &w13e1RingOrFailAllocator{ring: fix.scratchPageIDs}
	// Reuse one leafRefRewriteCtx's leafBatchArena across multi-chunk (> 32*k = 128)
	// planHeight1InternalCoalescing + chunked flush releases to isolate
	// planHeight1InternalCoalescing + coalesceEmitPagePool from parallel frame encoding.
	planCtx := fix.newRewriteCtx(4, ringAlloc)
	const flushChunk = 128
	streamPlanOnce := func() {
		pending := make([]coalescedLeafEmit, 0, flushChunk+64)
		defer func() {
			releaseCoalesceEmitSlice(pending)
		}()
		for _, h1ID := range fix.h1IDs {
			raw, err := planCtx.pager.Get(h1ID)
			if err != nil {
				t.Fatalf("pager.Get(%d): %v", h1ID, err)
			}
			nv := node.NewNodeView(raw)
			if _, handled, err := planCtx.planHeight1InternalCoalescing(&nv, false, &pending); err != nil || !handled {
				t.Fatalf("planHeight1InternalCoalescing(%d): handled=%v err=%v", h1ID, handled, err)
			}
			if len(pending) >= flushChunk {
				n := (len(pending) / 4) * 4
				releaseCoalesceEmitSlice(pending[:n])
				rem := len(pending) - n
				if rem > 0 {
					copy(pending[:rem], pending[n:])
				}
				clear(pending[rem:])
				pending = pending[:rem]
			}
		}
		releaseCoalesceEmitSlice(pending)
	}
	streamPlanOnce() // warm up pool and leafBatchArena

	runtime.GC()
	var beforeMS, afterMS runtime.MemStats
	runtime.ReadMemStats(&beforeMS)
	const runs = 8
	for r := 0; r < runs; r++ {
		clear(planCtx.movedSourceByFile)
		streamPlanOnce()
	}
	runtime.ReadMemStats(&afterMS)
	bytesPerLeaf := float64(afterMS.TotalAlloc-beforeMS.TotalAlloc) / float64(runs*totalLeaves)
	t.Logf("W13-E1 multi-chunk planHeight1InternalCoalescing (%d leaves/run, k=4): %.1f B/leaf total alloc", totalLeaves, bytesPerLeaf)
	maxBytesPerLeaf := 512.0
	if w13e1RaceEnabled() {
		// Go's sync.Pool randomly drops 25% of Put calls under -race (~1024 B/leaf).
		maxBytesPerLeaf = 2048.0
	}
	if bytesPerLeaf >= maxBytesPerLeaf {
		t.Fatalf("expected pooled 4 KiB emit pages + keySlab to keep planHeight1InternalCoalescing < %.0f B/leaf across multi-chunk flushes, got %.1f B/leaf", maxBytesPerLeaf, bytesPerLeaf)
	}

	// Part B: End-to-end DB LeafGenerationPack across > 128 outer leaves (with
	// LeafFrameK=4 so flush(false) fires multiple times across mixed sparse +
	// dense passthrough leaves) + close + reopen exact key-value parity check.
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
	}
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open e2e: %v", err)
	}
	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	db.SetLeafPageLog(leafLog)

	expected := make(map[string][]byte, 2400)
	val := makeCoalesceTestValue('M', 380)
	const totalKeys = 2200 // ~240+ outer leaves > 128 flushThreshold at LeafFrameK=4
	b := db.NewBatch()
	for i := 0; i < totalKeys; i++ {
		k := fmt.Sprintf("mc/key/%06d", i)
		v := append([]byte(nil), val...)
		binary.LittleEndian.PutUint64(v[:8], uint64(i))
		if err := b.Set([]byte(k), v); err != nil {
			t.Fatalf("Set(%d): %v", i, err)
		}
		expected[k] = v
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write ingest: %v", err)
	}
	_ = b.Close()

	// Delete sparse clusters every 4th leaf-range while leaving dense runs passthrough.
	b = db.NewBatch()
	for i := 0; i < totalKeys; i++ {
		if (i/9)%4 == 1 && i%9 != 0 {
			k := fmt.Sprintf("mc/key/%06d", i)
			if err := b.Delete([]byte(k)); err != nil {
				t.Fatalf("Delete(%d): %v", i, err)
			}
			delete(expected, k)
		}
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write deletes: %v", err)
	}
	_ = b.Close()

	// Rotate to seal gen 1 and write 1 anchor key to writable gen 2.
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	b = db.NewBatch()
	anchorVal := []byte("anchor-value")
	if err := b.Set([]byte("zz/anchor"), anchorVal); err != nil {
		t.Fatalf("Set anchor: %v", err)
	}
	expected["zz/anchor"] = anchorVal
	if err := b.Write(); err != nil {
		t.Fatalf("Write anchor: %v", err)
	}
	_ = b.Close()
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

	plan, err := db.LeafGenerationPlan(context.Background(), LeafGenerationPlanOptions{Force: true})
	if err != nil {
		_ = db.Close()
		t.Fatalf("LeafGenerationPlan: %v", err)
	}
	var sealedIDs []uint64
	for _, g := range plan.Generations {
		if g.State == leafGenerationStateSealed && g.LivePages > 0 {
			sealedIDs = append(sealedIDs, g.GenerationID)
		}
	}
	if len(sealedIDs) == 0 {
		_ = db.Close()
		t.Fatalf("expected >=1 sealed generation with live pages, plan=%+v", plan.Generations)
	}
	if _, err := db.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
		GenerationIDs: sealedIDs,
		Force:         true,
		Sync:          true,
		LeafFrameK:    4,
	}); err != nil {
		_ = db.Close()
		t.Fatalf("LeafGenerationPack(LeafFrameK=4): %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}

	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	it, err := reopened.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("Iterator: %v", err)
	}
	defer func() { _ = it.Close() }()
	got := 0
	for ; it.Valid(); it.Next() {
		k := string(it.Key())
		want, ok := expected[k]
		if !ok {
			t.Fatalf("unexpected key %q after reopen", k)
		}
		if !bytes.Equal(it.Value(), want) {
			t.Fatalf("value mismatch for key %q after reopen", k)
		}
		got++
	}
	if err := it.Error(); err != nil {
		t.Fatalf("Iterator.Error: %v", err)
	}
	if got != len(expected) {
		t.Fatalf("key count mismatch after reopen: got=%d want=%d", got, len(expected))
	}
}

func BenchmarkPlanHeight1InternalCoalescing_PassthroughAndUpperInternal(b *testing.B) {
	prefixUpper, _, baseDeltaFlagged := w13e1BuildUpperInternalPageNodes(b, 160)
	fix := w13e1NewPassthroughStreamFixture(b, 5, 64)
	defer fix.close()

	b.Run("UpperInternal160PageChildren", func(b *testing.B) {
		ctx := &leafRefRewriteCtx{
			hasSingleID:    true,
			singleSourceID: page.ValueLogFileID(7),
		}
		var pending []coalescedLeafEmit
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			nv1 := prefixUpper
			if _, handled, err := ctx.planHeight1InternalCoalescing(&nv1, true, &pending); err != nil || handled {
				b.Fatalf("prefixUpper: handled=%v err=%v", handled, err)
			}
			nv2 := baseDeltaFlagged
			if _, _, err := ctx.planHeight1InternalCoalescing(&nv2, false, &pending); err != nil {
				b.Fatalf("baseDeltaFlagged: err=%v", err)
			}
		}
	})

	b.Run("PureHeight1Untouched128Leaves", func(b *testing.B) {
		ctx := &leafRefRewriteCtx{
			hasSingleID:    true,
			singleSourceID: page.ValueLogFileID(999_999),
		}
		var pending []coalescedLeafEmit
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			nv := fix.untouchedH1
			h1, handled, err := ctx.planHeight1InternalCoalescing(&nv, false, &pending)
			if err != nil || !handled || h1 == nil || h1.changed {
				b.Fatalf("untouchedH1: handled=%v h1=%+v err=%v", handled, h1, err)
			}
		}
	})

	b.Run("PlanSingleHeight1Passthrough64Leaves", func(b *testing.B) {
		ringAlloc := &w13e1RingOrFailAllocator{ring: fix.scratchPageIDs}
		planCtx := fix.newRewriteCtx(4, ringAlloc)
		pending := make([]coalescedLeafEmit, 0, 64)
		nv := fix.firstH1
		if _, handled, err := planCtx.planHeight1InternalCoalescing(&nv, false, &pending); err != nil || !handled {
			b.Fatalf("warmup: handled=%v err=%v", handled, err)
		}
		releaseCoalesceEmitSlice(pending)
		pending = pending[:0]
		b.ReportAllocs()
		b.SetBytes(64 * page.PageSize)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			nv := fix.firstH1
			if _, handled, err := planCtx.planHeight1InternalCoalescing(&nv, false, &pending); err != nil || !handled {
				b.Fatalf("planHeight1InternalCoalescing: handled=%v err=%v", handled, err)
			}
			releaseCoalesceEmitSlice(pending)
			pending = pending[:0]
		}
	})

	b.Run("MultiChunkPassthrough320Leaves", func(b *testing.B) {
		ringAlloc := &w13e1RingOrFailAllocator{ring: fix.scratchPageIDs}
		streamCtx := fix.newRewriteCtx(4, ringAlloc)
		if err := streamCtx.prepackCoalesceRootsStream([]uint64{fix.rootID}); err != nil {
			b.Fatalf("warmup: %v", err)
		}
		b.ReportAllocs()
		b.SetBytes(5 * 64 * page.PageSize)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if i > 0 && i%128 == 0 {
				_ = fix.outLog.rotateLeaf()
			}
			streamCtx.internalRemapInlineLen = 0
			clear(streamCtx.internalMap)
			clear(streamCtx.movedSourceByFile)
			if err := streamCtx.prepackCoalesceRootsStream([]uint64{fix.rootID}); err != nil {
				b.Fatalf("prepackCoalesceRootsStream: %v", err)
			}
		}
	})
}

func TestOuterLeafCoalesce_W13E1_PoolLifecycleAndMidFlushErrorCleanup(t *testing.T) {
	// 1. Direct helper idempotence & oversize fallback check.
	oversize, pooled := acquireCoalesceEmitPage(page.PageSize + 64)
	if pooled || len(oversize) != page.PageSize+64 {
		t.Fatalf("expected oversize page to bypass pool: pooled=%v len=%d", pooled, len(oversize))
	}
	raw, pooled := acquireCoalesceEmitPage(page.PageSize)
	if !pooled || len(raw) != page.PageSize || cap(raw) != page.PageSize {
		t.Fatalf("unexpected pooled page shape: pooled=%v len=%d cap=%d", pooled, len(raw), cap(raw))
	}
	em := coalescedLeafEmit{rawPage: raw, pooledPage: pooled}
	releaseCoalesceEmit(&em)
	if em.rawPage != nil || em.pooledPage {
		t.Fatalf("expected releaseCoalesceEmit to clear rawPage and pooledPage: %+v", em)
	}
	// Second release MUST be a no-op (never double-putting the buffer into sync.Pool).
	releaseCoalesceEmit(&em)
	b1, p1 := acquireCoalesceEmitPage(page.PageSize)
	b2, p2 := acquireCoalesceEmitPage(page.PageSize)
	if p1 && p2 && &b1[0] == &b2[0] {
		t.Fatalf("double releaseCoalesceEmit corrupted pool with duplicate live buffer %p", &b1[0])
	}
	releaseCoalescePageBuf(b1, p1)
	releaseCoalescePageBuf(b2, p2)

	// 2. Track exact pool acquire/release balance, zero double-free, and buffer
	// address reuse across multi-chunk flush(false) and mid-flush errors.
	var (
		mu          sync.Mutex
		acquired    int
		released    int
		inFlight    = make(map[*[page.PageSize]byte]struct{})
		uniqueAddrs = make(map[*[page.PageSize]byte]struct{})
	)
	resetStats := func() {
		mu.Lock()
		acquired = 0
		released = 0
		clear(inFlight)
		clear(uniqueAddrs)
		mu.Unlock()
	}
	restoreHook := registerCoalesceEmitPoolTestHook(
		func(buf *[page.PageSize]byte) {
			mu.Lock()
			defer mu.Unlock()
			if _, dup := inFlight[buf]; dup {
				t.Errorf("pool handed out already in-flight buffer %p (double-put bug)", buf)
			}
			inFlight[buf] = struct{}{}
			uniqueAddrs[buf] = struct{}{}
			acquired++
		},
		func(buf *[page.PageSize]byte) {
			mu.Lock()
			defer mu.Unlock()
			if _, ok := inFlight[buf]; !ok {
				t.Errorf("released buffer %p that was not in-flight (double-release bug)", buf)
			}
			delete(inFlight, buf)
			released++
		},
	)
	defer restoreHook()

	t.Run("MultiChunkFlushReusesPooledPages", func(t *testing.T) {
		fix := w13e1NewPassthroughStreamFixture(t, 5, 64) // 320 leaves > 128 flushThreshold (k=4)
		defer fix.close()
		resetStats()

		ringAlloc := &w13e1RingOrFailAllocator{ring: fix.scratchPageIDs}
		if err := fix.newRewriteCtx(4, ringAlloc).prepackCoalesceRootsStream([]uint64{fix.rootID}); err != nil {
			t.Fatalf("prepackCoalesceRootsStream: %v", err)
		}
		mu.Lock()
		gotAcq, gotRel, gotInFlight, gotUnique := acquired, released, len(inFlight), len(uniqueAddrs)
		mu.Unlock()
		if gotAcq != 320 || gotRel != 320 || gotInFlight != 0 {
			t.Fatalf("pool balance mismatch after 320-leaf stream: acquired=%d released=%d inFlight=%d", gotAcq, gotRel, gotInFlight)
		}
		// flushThreshold at k=4 is 128 (max buffered before flush(false) <= 192);
		// without flush(false) pool return (e.g. if em.rawPage=nil bypassed release),
		// uniqueAddrs would equal 320.
		if gotUnique > 200 {
			t.Fatalf("expected multi-chunk flush(false) to reuse pooled 4 KiB pages (<=200 unique buffers for 320 leaves), got %d", gotUnique)
		}
	})

	t.Run("MidFlushFinalizeHeight1ErrorReleasesFlushedAndTailPages", func(t *testing.T) {
		// 3 height-1 nodes * 50 leaves = 150 leaves; at k=4, flushThreshold=128,
		// so flush(false) flushes n=148 leaves and leaves rem=2 tail leaves in pending[148:150].
		// Failing Alloc on the 2nd finalizeHeight1 inside flush(false) tests early return
		// BEFORE copy(pending[:rem], pending[n:]).
		fix := w13e1NewPassthroughStreamFixture(t, 3, 50)
		defer fix.close()
		resetStats()

		injected := errors.New("w13e1 mid-flush finalizeHeight1 alloc failure")
		failAlloc := &w13e1RingOrFailAllocator{
			ring:      fix.scratchPageIDs,
			failAt:    2,
			injectErr: injected,
		}
		err := fix.newRewriteCtx(4, failAlloc).prepackCoalesceRootsStream([]uint64{fix.rootID})
		if !errors.Is(err, injected) {
			t.Fatalf("expected injected error %v, got %v", injected, err)
		}
		mu.Lock()
		gotAcq, gotRel, gotInFlight := acquired, released, len(inFlight)
		mu.Unlock()
		if gotAcq != 150 || gotRel != 150 || gotInFlight != 0 {
			t.Fatalf("mid-flush error leaked or double-freed pooled pages: acquired=%d released=%d inFlight=%d", gotAcq, gotRel, gotInFlight)
		}
	})

	t.Run("AppendEmitsContextCancelReleasesAllPendingPages", func(t *testing.T) {
		fix := w13e1NewPassthroughStreamFixture(t, 1, 64)
		defer fix.close()
		resetStats()

		cancelCtx, cancel := context.WithCancel(context.Background())
		ringAlloc := &w13e1RingOrFailAllocator{ring: fix.scratchPageIDs}
		rc := fix.newRewriteCtx(4, ringAlloc)
		rc.ctx = cancelCtx
		// Cancel inside read hook after the 64 leaf pages are read so planHeight1InternalCoalescing
		// queues 64 pooled pages into pending and flush(true) fails in appendCoalescedLeafEmits.
		unhookRead := registerLeafGenerationCoalesceReadBatchHook(func(_ []page.LeafLogPtr) {
			cancel()
		})
		defer unhookRead()

		err := rc.prepackCoalesceRootsStream([]uint64{fix.h1IDs[0]})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		mu.Lock()
		gotAcq, gotRel, gotInFlight := acquired, released, len(inFlight)
		mu.Unlock()
		if gotAcq != 64 || gotRel != 64 || gotInFlight != 0 {
			t.Fatalf("appendCoalescedLeafEmits error leaked pooled pages: acquired=%d released=%d inFlight=%d", gotAcq, gotRel, gotInFlight)
		}
	})

	t.Run("RewriteHeight1InlineNormalAndAllocErrorReleasePages", func(t *testing.T) {
		fix := w13e1NewPassthroughStreamFixture(t, 1, 32)
		defer fix.close()

		resetStats()
		okAlloc := &w13e1RingOrFailAllocator{ring: fix.scratchPageIDs}
		nv := fix.firstH1
		_, _, changed, handled, err := fix.newRewriteCtx(4, okAlloc).rewriteHeight1InternalCoalescing(&nv, fix.h1IDs[0])
		if err != nil || !handled || !changed {
			t.Fatalf("rewriteHeight1InternalCoalescing normal failed: changed=%v handled=%v err=%v", changed, handled, err)
		}
		mu.Lock()
		if acquired != 32 || released != 32 || len(inFlight) != 0 {
			mu.Unlock()
			t.Fatalf("inline normal pool mismatch: acquired=%d released=%d inFlight=%d", acquired, released, len(inFlight))
		}
		mu.Unlock()

		resetStats()
		injected := errors.New("w13e1 inline alloc failure")
		failAlloc := &w13e1RingOrFailAllocator{ring: fix.scratchPageIDs, failAt: 1, injectErr: injected}
		nv2 := fix.firstH1
		_, _, _, _, err = fix.newRewriteCtx(4, failAlloc).rewriteHeight1InternalCoalescing(&nv2, fix.h1IDs[0])
		if !errors.Is(err, injected) {
			t.Fatalf("expected injected error %v, got %v", injected, err)
		}
		mu.Lock()
		gotAcq, gotRel, gotInFlight := acquired, released, len(inFlight)
		mu.Unlock()
		if gotAcq != 32 || gotRel != 32 || gotInFlight != 0 {
			t.Fatalf("inline error pool mismatch: acquired=%d released=%d inFlight=%d", gotAcq, gotRel, gotInFlight)
		}
	})

	t.Run("PrepackStreamWalksPageChildrenWhenLeafLogFlaggedRootUnhandled", func(t *testing.T) {
		fix := w13e1NewPassthroughStreamFixture(t, 2, 16)
		defer fix.close()
		resetStats()

		// Rebuild rootID as an InternalBaseDelta ChildRefPage internal page and
		// stamp rawInternalLeafLogRefsFlag onto its header so
		// InternalLeafLogRefsEnabled()==true while planHeight1InternalCoalescing
		// returns handled==false; prepackCoalesceRootsStream must walk ChildRefPage
		// entries via ForEachInternalEntryRef instead of failing in ForEachInternalChildID.
		idx := fix.db.idx.Load()
		rbuf, err := idx.pager.GetForWrite(fix.rootID)
		if err != nil {
			t.Fatalf("GetForWrite(rootID): %v", err)
		}
		clear(rbuf)
		rb := node.NewBuilderWithOptions(rbuf, page.PageTypeInternal, node.BuilderOptions{
			InternalBaseDelta: true,
		})
		rb.SetPageID(fix.rootID)
		if err := rb.AddInternalChildRef(nil, page.PageChildRef(fix.h1IDs[0])); err != nil {
			t.Fatalf("AddInternalChildRef(0): %v", err)
		}
		if err := rb.AddInternalChildRef([]byte("stream/k/000016/00"), page.PageChildRef(fix.h1IDs[1])); err != nil {
			t.Fatalf("AddInternalChildRef(1): %v", err)
		}
		rb.FinishNoNode()
		const rawInternalLeafLogRefsFlag uint16 = 0x0080
		binary.LittleEndian.PutUint16(rbuf[12:14], binary.LittleEndian.Uint16(rbuf[12:14])|rawInternalLeafLogRefsFlag)
		page.UpdateChecksum(rbuf)

		ringAlloc := &w13e1RingOrFailAllocator{ring: fix.scratchPageIDs}
		rc := fix.newRewriteCtx(4, ringAlloc)
		if err := rc.prepackCoalesceRootsStream([]uint64{fix.rootID}); err != nil {
			t.Fatalf("prepackCoalesceRootsStream on unhandled flagged root failed: %v", err)
		}
		for _, h1ID := range fix.h1IDs {
			if _, ok := rc.lookupInternalRemap(h1ID); !ok {
				t.Fatalf("expected child height-1 page %d to be walked and remapped via !handled fallthrough", h1ID)
			}
		}
		mu.Lock()
		gotAcq, gotRel, gotInFlight := acquired, released, len(inFlight)
		mu.Unlock()
		if gotAcq != 32 || gotRel != 32 || gotInFlight != 0 {
			t.Fatalf("unexpected pool balance after !handled fallthrough: acquired=%d released=%d inFlight=%d", gotAcq, gotRel, gotInFlight)
		}
	})
}

func w15e1BuildCompactibleLeafEmits(tb testing.TB, count int) []coalescedLeafEmit {
	tb.Helper()
	leafOpts := node.BuilderOptions{
		LeafPrefixCompression: true,
		LeafColumnar:          true,
		PackedValuePtr:        true,
	}
	val := makeCoalesceTestValue('C', 320)
	emits := make([]coalescedLeafEmit, count)
	for i := 0; i < count; i++ {
		raw := make([]byte, page.PageSize)
		lb := node.NewBuilderWithOptions(raw, page.PageTypeLeaf, leafOpts)
		lb.SetPageID(0)
		// 7 entries * ~340B = ~2.4 KiB used (~1.6 KiB zero gap), so
		// MaybeAppendCompactLeafLogPayloadTo compacts every page (~2.5 KiB < 4 KiB).
		for e := 0; e < 7; e++ {
			k := []byte(fmt.Sprintf("w15e1/leaf/%06d/%02d", i, e))
			if err := lb.TryAddLeafEntryWithRevisionReserve(k, val, node.FlagInline, page.ValuePtr{}, 0, 0); err != nil {
				tb.Fatalf("TryAddLeafEntry(%d,%d): %v", i, e, err)
			}
		}
		lb.FinishNoNode()
		if _, _, compacted, err := valuelog.MaybeAppendCompactLeafLogPayloadTo(nil, raw); err != nil || !compacted {
			tb.Fatalf("expected compactible leaf %d: compacted=%v err=%v", i, compacted, err)
		}
		emits[i] = coalescedLeafEmit{rawPage: raw}
	}
	return emits
}

func w15e1NewCoalesceEmitWriter(tb testing.TB, dir string) *rewriteWriter {
	tb.Helper()
	if err := os.MkdirAll(LeafLogDirPath(dir), 0o700); err != nil {
		tb.Fatalf("MkdirAll: %v", err)
	}
	w := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 256<<20)
	w.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 1)
	w.setLeafBlockCompression(true)
	w.leafBlockCodec = valuelog.BlockCodecZSTD
	return w
}

func TestAppendCoalescedLeafEmits_W15E1_RepeatedCallsAllocationBudget(t *testing.T) {
	if dbTestRaceEnabled {
		t.Skip("sync.Pool intentionally drops pooled buffers under -race")
	}
	if runtime.GOMAXPROCS(0) < 2 {
		t.Skip("parallel appendCoalescedLeafEmits path requires GOMAXPROCS >= 2")
	}
	const (
		k          = 32
		framesCall = 4
		emitsCall  = k * framesCall // 128 pages/call (512 KiB raw leaf bytes/call)
		calls      = 32
	)
	emits := w15e1BuildCompactibleLeafEmits(t, emitsCall)
	outDir := filepath.Join(t.TempDir(), "out")
	outLog := w15e1NewCoalesceEmitWriter(t, outDir)
	defer func() { _ = outLog.Close() }()

	rc := &leafRefRewriteCtx{
		ctx:        context.Background(),
		writer:     outLog,
		ridAlloc:   newRewriteRIDAllocator(1, nil),
		leafFrameK: k,
	}
	// Warm once so one-time FramePreparer / worker scratch initialization is excluded.
	if refs, err := rc.appendCoalescedLeafEmits(emits); err != nil || len(refs) != emitsCall {
		t.Fatalf("warmup appendCoalescedLeafEmits: len=%d err=%v", len(refs), err)
	}

	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for i := 0; i < calls; i++ {
		refs, err := rc.appendCoalescedLeafEmits(emits)
		if err != nil {
			t.Fatalf("appendCoalescedLeafEmits(%d): %v", i, err)
		}
		if len(refs) != emitsCall {
			t.Fatalf("refs len=%d want %d", len(refs), emitsCall)
		}
	}
	runtime.ReadMemStats(&after)
	bytesPerCall := float64(after.TotalAlloc-before.TotalAlloc) / float64(calls)
	// Before #1505, geometric compactArena growth + unpooled PrepareFrameInto bodies
	// allocated >500 KiB per 4x32-page call; with reused worker scratch + pooled
	// frame bodies, steady-state allocations are <32 KiB/call (primarily out []ChildRef
	// + per-frame []LeafLogPtr return slices).
	const maxSteadyBytesPerCall = 48 << 10
	if bytesPerCall > maxSteadyBytesPerCall {
		t.Fatalf("steady-state appendCoalescedLeafEmits allocated %.1f B/call, want <= %d B/call", bytesPerCall, maxSteadyBytesPerCall)
	}
}

func TestAppendCoalescedLeafEmits_W15E1_ParallelParityRawCapAndErrorCleanup(t *testing.T) {
	var (
		poolMu      sync.Mutex
		acquired    int
		released    int
		inFlight    = make(map[*[]byte]struct{})
		uniqueWraps = make(map[*[]byte]struct{})
		onRelExtra  func(relCount int)
	)
	resetPoolStats := func(extra func(relCount int)) {
		poolMu.Lock()
		acquired = 0
		released = 0
		clear(inFlight)
		clear(uniqueWraps)
		onRelExtra = extra
		poolMu.Unlock()
	}
	restoreHook := registerCoalesceFrameBodyPoolTestHook(
		func(bufPtr *[]byte) {
			poolMu.Lock()
			defer poolMu.Unlock()
			if _, dup := inFlight[bufPtr]; dup {
				t.Errorf("frame body pool handed out already in-flight wrapper %p (double-put bug)", bufPtr)
			}
			inFlight[bufPtr] = struct{}{}
			uniqueWraps[bufPtr] = struct{}{}
			acquired++
		},
		func(bufPtr *[]byte) {
			poolMu.Lock()
			if _, ok := inFlight[bufPtr]; !ok {
				poolMu.Unlock()
				t.Errorf("released frame body wrapper %p that was not in-flight (double-release bug)", bufPtr)
				return
			}
			delete(inFlight, bufPtr)
			released++
			relNow := released
			cb := onRelExtra
			poolMu.Unlock()
			if cb != nil {
				cb(relNow)
			}
		},
	)
	defer restoreHook()

	assertCleanRewriteScratch := func(t *testing.T, rc *leafRefRewriteCtx) {
		t.Helper()
		for wi := range rc.leafCoalesceScratches {
			sc := &rc.leafCoalesceScratches[wi]
			if len(sc.compactArena) != 0 {
				t.Fatalf("worker %d compactArena len=%d want 0", wi, len(sc.compactArena))
			}
			fullRecs := sc.records[:cap(sc.records)]
			for ri, rec := range fullRecs {
				if rec.RID != 0 || rec.Value != nil {
					t.Fatalf("worker %d retained record[%d]: RID=%d ValueLen=%d", wi, ri, rec.RID, len(rec.Value))
				}
			}
		}
		fullFrames := rc.coalesceFrames[:cap(rc.coalesceFrames)]
		for fi := range fullFrames {
			fr := &fullFrames[fi]
			if fr.body != nil || fr.bufPtr != nil || fr.err != nil || len(fr.subFrames) != 0 {
				t.Fatalf("frame[%d] retained state: bodyLen=%d bufPtr=%p err=%v subFrames=%d",
					fi, len(fr.body), fr.bufPtr, fr.err, len(fr.subFrames))
			}
			fullSubs := fr.subFrames[:cap(fr.subFrames)]
			for si := range fullSubs {
				if fullSubs[si].body != nil || fullSubs[si].bufPtr != nil {
					t.Fatalf("frame[%d].subFrames[%d] retained body/bufPtr", fi, si)
				}
			}
		}
	}

	t.Run("ParallelRoundTripAndScratchZeroRetention", func(t *testing.T) {
		if runtime.GOMAXPROCS(0) < 2 {
			t.Skip("requires GOMAXPROCS >= 2")
		}
		const (
			k             = 32
			framesPerCall = 4
			emitsPerCall  = k * framesPerCall
			calls         = 12
		)
		emits := w15e1BuildCompactibleLeafEmits(t, emitsPerCall)
		outDir := filepath.Join(t.TempDir(), "out_parallel")
		outLog := w15e1NewCoalesceEmitWriter(t, outDir)
		defer func() { _ = outLog.Close() }()

		rc := &leafRefRewriteCtx{
			ctx:        context.Background(),
			writer:     outLog,
			ridAlloc:   newRewriteRIDAllocator(1, nil),
			leafFrameK: k,
		}
		resetPoolStats(nil)

		var allRefs [][]page.ChildRef
		for cIdx := 0; cIdx < calls; cIdx++ {
			refs, err := rc.appendCoalescedLeafEmits(emits)
			if err != nil {
				t.Fatalf("appendCoalescedLeafEmits(%d): %v", cIdx, err)
			}
			if len(refs) != emitsPerCall {
				t.Fatalf("refs len=%d want %d", len(refs), emitsPerCall)
			}
			allRefs = append(allRefs, refs)
			assertCleanRewriteScratch(t, rc)
		}

		poolMu.Lock()
		gotAcq, gotRel, gotInFlight, gotUnique := acquired, released, len(inFlight), len(uniqueWraps)
		poolMu.Unlock()
		wantFrames := calls * framesPerCall
		if gotAcq != wantFrames || gotRel != wantFrames || gotInFlight != 0 {
			t.Fatalf("frame body pool balance mismatch: acq=%d rel=%d want=%d inFlight=%d", gotAcq, gotRel, wantFrames, gotInFlight)
		}
		if !dbTestRaceEnabled && gotUnique > framesPerCall*2 {
			t.Fatalf("expected pooled frame body reuse across %d frames, saw %d unique wrappers", wantFrames, gotUnique)
		}
		for wi, sc := range rc.leafCoalesceScratches {
			if cap(sc.compactArena) < k*page.PageSize {
				t.Fatalf("worker %d compactArena cap=%d want >= %d", wi, cap(sc.compactArena), k*page.PageSize)
			}
		}

		if err := outLog.Flush(); err != nil {
			t.Fatalf("outLog.Flush: %v", err)
		}
		mgr, err := valuelog.NewManager(LeafLogDirPath(outDir))
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		defer func() { _ = mgr.Close() }()
		for cIdx, refs := range allRefs {
			for i, ref := range refs {
				got, err := mgr.Read(ref.Log.ValuePtr())
				if err != nil {
					t.Fatalf("call %d leaf %d Read: %v", cIdx, i, err)
				}
				if !bytes.Equal(got, emits[i].rawPage) {
					t.Fatalf("call %d leaf %d decoded page mismatch", cIdx, i)
				}
			}
		}
	})

	t.Run("RawCapSubFrameSplitParity", func(t *testing.T) {
		if runtime.GOMAXPROCS(0) < 2 {
			t.Skip("requires GOMAXPROCS >= 2")
		}
		const (
			k             = 16
			framesPerCall = 4
			emitsPerCall  = k * framesPerCall
			calls         = 6
		)
		emits := w15e1BuildCompactibleLeafEmits(t, emitsPerCall)
		outDir := filepath.Join(t.TempDir(), "out_rawcap")
		outLog := w15e1NewCoalesceEmitWriter(t, outDir)
		// Each compactible leaf is ~2.4 KiB; rawCap=8 KiB splits each 16-page frame into ~5-6 sub-frames.
		outLog.blockBatchMaxRawCap = 8 << 10
		defer func() { _ = outLog.Close() }()

		rc := &leafRefRewriteCtx{
			ctx:        context.Background(),
			writer:     outLog,
			ridAlloc:   newRewriteRIDAllocator(1, nil),
			leafFrameK: k,
		}
		resetPoolStats(nil)

		var lastRefs []page.ChildRef
		for cIdx := 0; cIdx < calls; cIdx++ {
			refs, err := rc.appendCoalescedLeafEmits(emits)
			if err != nil {
				t.Fatalf("appendCoalescedLeafEmits(%d): %v", cIdx, err)
			}
			lastRefs = refs
			assertCleanRewriteScratch(t, rc)
		}
		if rc.leafFrames <= calls*framesPerCall {
			t.Fatalf("expected rawCap sub-frame splitting to emit > %d frames, got %d", calls*framesPerCall, rc.leafFrames)
		}
		poolMu.Lock()
		gotAcq, gotRel, gotInFlight := acquired, released, len(inFlight)
		poolMu.Unlock()
		if gotAcq != rc.leafFrames || gotRel != rc.leafFrames || gotInFlight != 0 {
			t.Fatalf("rawCap sub-frame pool balance mismatch: acq=%d rel=%d leafFrames=%d inFlight=%d",
				gotAcq, gotRel, rc.leafFrames, gotInFlight)
		}

		if err := outLog.Flush(); err != nil {
			t.Fatalf("outLog.Flush: %v", err)
		}
		mgr, err := valuelog.NewManager(LeafLogDirPath(outDir))
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		defer func() { _ = mgr.Close() }()
		for i, ref := range lastRefs {
			got, err := mgr.Read(ref.Log.ValuePtr())
			if err != nil {
				t.Fatalf("leaf %d Read: %v", i, err)
			}
			if !bytes.Equal(got, emits[i].rawPage) {
				t.Fatalf("leaf %d decoded page mismatch", i)
			}
		}
	})

	t.Run("MidWorkerAndMidWriteErrorCleanupNoLeakOrDoublePut", func(t *testing.T) {
		if runtime.GOMAXPROCS(0) < 2 {
			t.Skip("requires GOMAXPROCS >= 2")
		}
		const (
			k             = 16
			framesPerCall = 4
			emitsPerCall  = k * framesPerCall
		)
		baseEmits := w15e1BuildCompactibleLeafEmits(t, emitsPerCall)
		outDir := filepath.Join(t.TempDir(), "out_err")
		outLog := w15e1NewCoalesceEmitWriter(t, outDir)
		defer func() { _ = outLog.Close() }()

		// 1) Invalid leaf page size in the final frame while earlier worker frames succeed.
		badEmits := append([]coalescedLeafEmit(nil), baseEmits...)
		badEmits[len(badEmits)-1].rawPage = badEmits[len(badEmits)-1].rawPage[:100]
		rc := &leafRefRewriteCtx{
			ctx:        context.Background(),
			writer:     outLog,
			ridAlloc:   newRewriteRIDAllocator(1, nil),
			leafFrameK: k,
		}
		resetPoolStats(nil)
		if _, err := rc.appendCoalescedLeafEmits(badEmits); err == nil {
			t.Fatal("expected invalid leaf size error")
		}
		poolMu.Lock()
		if acquired != released || len(inFlight) != 0 {
			poolMu.Unlock()
			t.Fatalf("mid-worker error leaked/double-freed frame bodies: acq=%d rel=%d inFlight=%d", acquired, released, len(inFlight))
		}
		poolMu.Unlock()
		assertCleanRewriteScratch(t, rc)

		// 2) Mid-writeSub cancellation after frame 0 is written & released (both single-frame and rawCap sub-frame modes).
		for _, rawCap := range []int{0, 8 << 10} {
			outLog.blockBatchMaxRawCap = rawCap
			cancelCtx, cancel := context.WithCancel(context.Background())
			rc.ctx = cancelCtx
			resetPoolStats(func(relCount int) {
				if relCount == 1 {
					cancel()
				}
			})
			_, err := rc.appendCoalescedLeafEmits(baseEmits)
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("rawCap=%d expected context.Canceled, got %v", rawCap, err)
			}
			poolMu.Lock()
			gotAcq, gotRel, gotInFlight := acquired, released, len(inFlight)
			poolMu.Unlock()
			if gotAcq < 2 || gotAcq != gotRel || gotInFlight != 0 {
				t.Fatalf("rawCap=%d mid-writeSub cancel pool mismatch: acq=%d rel=%d inFlight=%d",
					rawCap, gotAcq, gotRel, gotInFlight)
			}
			assertCleanRewriteScratch(t, rc)
		}
	})

	t.Run("SerialFallbackReusesAndClearsPagesBuf", func(t *testing.T) {
		const k = 8
		// 1 frame -> workers = min(GOMAXPROCS, 1) = 1 -> exercises !canParallel fallback.
		emits := w15e1BuildCompactibleLeafEmits(t, k)
		outDir := filepath.Join(t.TempDir(), "out_serial")
		outLog := w15e1NewCoalesceEmitWriter(t, outDir)
		defer func() { _ = outLog.Close() }()

		rc := &leafRefRewriteCtx{
			ctx:        context.Background(),
			writer:     outLog,
			ridAlloc:   newRewriteRIDAllocator(1, nil),
			leafFrameK: k,
		}
		var refs []page.ChildRef
		var err error
		for i := 0; i < 4; i++ {
			refs, err = rc.appendCoalescedLeafEmits(emits)
			if err != nil || len(refs) != k {
				t.Fatalf("serial appendCoalescedLeafEmits(%d): len=%d err=%v", i, len(refs), err)
			}
			if cap(rc.coalescePagesBuf) < k || len(rc.coalescePagesBuf) != 0 {
				t.Fatalf("unexpected coalescePagesBuf len=%d cap=%d", len(rc.coalescePagesBuf), cap(rc.coalescePagesBuf))
			}
			for si, pg := range rc.coalescePagesBuf[:cap(rc.coalescePagesBuf)] {
				if pg != nil {
					t.Fatalf("coalescePagesBuf[%d] retained non-nil page slice", si)
				}
			}
		}
		if err := outLog.Flush(); err != nil {
			t.Fatalf("outLog.Flush: %v", err)
		}
		mgr, err := valuelog.NewManager(LeafLogDirPath(outDir))
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		defer func() { _ = mgr.Close() }()
		for i, ref := range refs {
			got, err := mgr.Read(ref.Log.ValuePtr())
			if err != nil {
				t.Fatalf("serial leaf %d Read: %v", i, err)
			}
			if !bytes.Equal(got, emits[i].rawPage) {
				t.Fatalf("serial leaf %d decoded page mismatch", i)
			}
		}
	})
}

func BenchmarkAppendCoalescedLeafEmits_RepeatedSubtrees(b *testing.B) {
	const (
		k             = 32
		framesPerCall = 4
		emitsPerCall  = k * framesPerCall // 128 compactible leaf pages
		callsPerOp    = 64                // 64 repeated subtree calls on same leafRefRewriteCtx
	)
	emits := w15e1BuildCompactibleLeafEmits(b, emitsPerCall)
	baseDir := b.TempDir()
	genIdx := 0
	newWriter := func() (*rewriteWriter, string) {
		genIdx++
		d := filepath.Join(baseDir, fmt.Sprintf("run_%d", genIdx))
		return w15e1NewCoalesceEmitWriter(b, d), d
	}

	outLog, curDir := newWriter()
	defer func() {
		if outLog != nil {
			_ = outLog.Close()
		}
	}()
	rc := &leafRefRewriteCtx{
		ctx:        context.Background(),
		writer:     outLog,
		ridAlloc:   newRewriteRIDAllocator(1, nil),
		leafFrameK: k,
	}
	if _, err := rc.appendCoalescedLeafEmits(emits); err != nil {
		b.Fatalf("warmup appendCoalescedLeafEmits: %v", err)
	}

	b.ReportAllocs()
	b.SetBytes(int64(callsPerOp * emitsPerCall * page.PageSize))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i > 0 && i%4 == 0 {
			b.StopTimer()
			_ = outLog.Close()
			_ = os.RemoveAll(curDir)
			outLog, curDir = newWriter()
			rc.writer = outLog
			clear(rc.emittedMaxPtrByFile)
			b.StartTimer()
		}
		for cIdx := 0; cIdx < callsPerOp; cIdx++ {
			refs, err := rc.appendCoalescedLeafEmits(emits)
			if err != nil || len(refs) != emitsPerCall {
				b.Fatalf("appendCoalescedLeafEmits: len=%d err=%v", len(refs), err)
			}
		}
	}
}
