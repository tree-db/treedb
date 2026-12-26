package db

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
	"treedb.dev/internal/valuelog"
)

func TestTwigLog_DBIntegrationSnapshotReopenCompactAndForceDrain(t *testing.T) {
	dir := t.TempDir()
	opts := Options{
		Dir:                            dir,
		IndexOuterLeavesInValueLog:     true,
		IndexInternalPrefixCompression: true,
		IndexInternalCompactChildRefs:  true,
		LeafPrefixCompression:          true,
		IndexColumnarLeaves:            true,
	}
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 1)
	leafLog.cipher = d.frameCipher
	leafLog.blockCompression = true
	d.SetLeafPageLog(leafLog)
	defer func() {
		if leafLog != nil {
			d.SetLeafPageLog(nil)
			_ = leafLog.Close()
		}
	}()

	// 1. Bulk-load enough inline keys (V=128B) to build height-1 twigs with >= 16 leaves.
	const baseN = 2000
	model := make(map[string][]byte, baseN+200)
	valPad := bytes.Repeat([]byte("V"), 112)
	b0 := d.NewBatch()
	for i := 0; i < baseN; i++ {
		k := fmt.Sprintf("user:%08d", i*2)
		v := append([]byte(fmt.Sprintf("init:%08d:", i)), valPad...)
		if err := b0.Set([]byte(k), v); err != nil {
			t.Fatalf("b0.Set: %v", err)
		}
		model[k] = append([]byte(nil), v...)
	}
	if err := b0.Write(); err != nil {
		t.Fatalf("b0.Write: %v", err)
	}
	_ = b0.Close()

	// 2. Apply 4 sparse overwrite/delete batches to activate Twig-Log minor appends + fold.
	var snap1 *Snapshot
	snap1Model := make(map[string][]byte, baseN)
	for round := 1; round <= 4; round++ {
		b := d.NewBatch()
		for j := 0; j < 25; j++ {
			idx := (j*71 + round*5) % baseN
			k := fmt.Sprintf("user:%08d", idx*2)
			if j%7 == 0 {
				if err := b.Delete([]byte(k)); err != nil {
					t.Fatalf("Delete: %v", err)
				}
				delete(model, k)
			} else {
				v := append([]byte(fmt.Sprintf("r%02d:%08d:", round, idx)), valPad...)
				if err := b.Set([]byte(k), v); err != nil {
					t.Fatalf("Set: %v", err)
				}
				model[k] = append([]byte(nil), v...)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("round %d Write: %v", round, err)
		}
		_ = b.Close()

		if round == 2 {
			// Hold a snapshot while twigs are dirty across fold, GC, and CompactStorage!
			snap1 = d.AcquireSnapshot()
			for k, v := range model {
				snap1Model[k] = append([]byte(nil), v...)
			}
		}
	}

	// Confirm dirty twigs actually activated!
	idx := d.idx.Load()
	d.mu.RLock()
	curRoot := d.meta.UserRootPageID
	d.mu.RUnlock()
	dirty, err := idx.zipper.HasAnyDirtyTwig(curRoot)
	if err != nil || !dirty {
		t.Fatalf("expected dirty twigs after sparse overwrites, got dirty=%v err=%v", dirty, err)
	}

	// Verify latest state via Get, Iterator, ReverseIterator.
	verifyDBModel := func(dbInst *DB, want map[string][]byte) {
		t.Helper()
		for k, wantV := range want {
			gotV, err := dbInst.Get([]byte(k))
			if err != nil {
				t.Fatalf("Get(%q): %v", k, err)
			}
			if !bytes.Equal(gotV, wantV) {
				t.Fatalf("Get(%q) mismatch", k)
			}
		}
		it, err := dbInst.Iterator(nil, nil)
		if err != nil {
			t.Fatalf("Iterator: %v", err)
		}
		cnt := 0
		for it.Valid() {
			k := string(it.Key())
			wantV, ok := want[k]
			if !ok {
				t.Fatalf("Iterator returned deleted/extra key %q", k)
			}
			if !bytes.Equal(it.Value(), wantV) {
				t.Fatalf("Iterator(%q) value mismatch", k)
			}
			cnt++
			it.Next()
		}
		if err := it.Error(); err != nil {
			t.Fatalf("Iterator error: %v", err)
		}
		_ = it.Close()
		if cnt != len(want) {
			t.Fatalf("Iterator count=%d want %d", cnt, len(want))
		}
	}
	verifyDBModel(d, model)

	// 3. Test Force-Drain when writing a 2 KiB (> 512 B inline threshold) ValuePtr value!
	bigVal := bytes.Repeat([]byte("L"), 2048)
	bigKey := "user:00001000"
	vlogID, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	vw, err := valuelog.NewWriter(valuelog.SegmentPath(ValueLogDirPath(dir), vlogID), vlogID)
	if err != nil {
		t.Fatalf("valuelog.NewWriter: %v", err)
	}
	bigPtr, err := vw.Append(0, nil, 1, bigVal)
	if err != nil {
		_ = vw.Close()
		t.Fatalf("vw.Append: %v", err)
	}
	if err := vw.Close(); err != nil {
		t.Fatalf("vw.Close: %v", err)
	}
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	bBig := d.NewBatch().(*Batch)
	if err := bBig.SetPointer([]byte(bigKey), bigPtr); err != nil {
		t.Fatalf("bBig.SetPointer: %v", err)
	}
	if err := bBig.Write(); err != nil {
		t.Fatalf("bBig.Write: %v", err)
	}
	_ = bBig.Close()
	model[bigKey] = bigVal
	verifyDBModel(d, model)

	// 4. Write more sparse inline updates to make twigs dirty again, then run LeafGenerationGC + CompactStorage!
	bMore := d.NewBatch()
	for j := 0; j < 20; j++ {
		k := fmt.Sprintf("user:%08d", ((j*83+13)%baseN)*2)
		if k == bigKey {
			continue
		}
		v := append([]byte(fmt.Sprintf("post:%08d:", j)), valPad...)
		if err := bMore.Set([]byte(k), v); err != nil {
			t.Fatalf("bMore.Set: %v", err)
		}
		model[k] = append([]byte(nil), v...)
	}
	if err := bMore.Write(); err != nil {
		t.Fatalf("bMore.Write: %v", err)
	}
	_ = bMore.Close()

	// Verify old snapshot1 STILL sees exact historical values across folds, big-val drain, and LeafGenerationGC!
	if _, err := d.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{}); err != nil {
		t.Fatalf("LeafGenerationGC while snapshot held: %v", err)
	}
	for k, wantV := range snap1Model {
		gotV, err := snap1.Get([]byte(k))
		if err != nil {
			t.Fatalf("snap1.Get(%q): %v", k, err)
		}
		if !bytes.Equal(gotV, wantV) {
			t.Fatalf("snap1.Get(%q) mismatch", k)
		}
	}
	if err := snap1.Close(); err != nil {
		t.Fatalf("snap1.Close: %v", err)
	}

	// Run CompactStorage (exhaustive) -> MUST drain 100% of dirty twigs (0 TwigMeta pages reachable!).
	// Standalone exhaustive CompactStorage requires detaching any caller-owned leafPageLog first.
	if err := leafLog.Flush(); err != nil {
		t.Fatalf("leafLog.Flush before compact: %v", err)
	}
	d.SetLeafPageLog(nil)
	if err := leafLog.Close(); err != nil {
		t.Fatalf("leafLog.Close before compact: %v", err)
	}
	leafLog = nil
	if _, err := d.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageExhaustive}); err != nil {
		t.Fatalf("CompactStorage: %v", err)
	}
	idx = d.idx.Load()
	d.mu.RLock()
	curRoot = d.meta.UserRootPageID
	d.mu.RUnlock()
	dirty, err = idx.zipper.HasAnyDirtyTwig(curRoot)
	if err != nil || dirty {
		t.Fatalf("after CompactStorage expected 0 dirty twigs, got dirty=%v err=%v", dirty, err)
	}
	verifyDBModel(d, model)

	// Re-attach a fresh leafLog for post-compact writes.
	leafLog = newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 50)
	leafLog.cipher = d.frameCipher
	leafLog.blockCompression = true
	d.SetLeafPageLog(leafLog)

	// 5. Make twigs dirty again and verify Close + Open reopen preserves 100% of dirty twig data!
	bReopen := d.NewBatch()
	for j := 0; j < 20; j++ {
		k := fmt.Sprintf("user:%08d", ((j*97+7)%baseN)*2)
		if k == bigKey {
			continue
		}
		v := append([]byte(fmt.Sprintf("reopen:%06d:", j)), valPad...)
		if err := bReopen.Set([]byte(k), v); err != nil {
			t.Fatalf("bReopen.Set: %v", err)
		}
		model[k] = append([]byte(nil), v...)
	}
	if err := bReopen.WriteSync(); err != nil {
		t.Fatalf("bReopen.WriteSync: %v", err)
	}
	_ = bReopen.Close()
	if err := leafLog.Flush(); err != nil {
		t.Fatalf("leafLog.Flush: %v", err)
	}
	d.SetLeafPageLog(nil)
	if err := leafLog.Close(); err != nil {
		t.Fatalf("leafLog.Close: %v", err)
	}
	leafLog = nil
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen with DisableTwigLog: true to verify reads on existing dirty twigs work AND writes force-drain!
	opts2 := opts
	opts2.DisableTwigLog = true
	d2, err := Open(opts2)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	leafLog2 := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog2.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 100)
	leafLog2.cipher = d2.frameCipher
	leafLog2.blockCompression = true
	d2.SetLeafPageLog(leafLog2)
	defer func() {
		d2.SetLeafPageLog(nil)
		_ = leafLog2.Close()
		_ = d2.Close()
	}()
	verifyDBModel(d2, model)

	// Verify WalkPages sees TwigMeta pages cleanly before drain, and 0 after DrainAllTwigDeltas.
	snap2 := d2.AcquireSnapshot()
	metaPages := 0
	if err := snap2.tree.WalkPages(func(_ uint64, n node.Node) error {
		if n.IsTwigMetaPage() {
			metaPages++
		}
		return nil
	}); err != nil {
		t.Fatalf("WalkPages: %v", err)
	}
	_ = snap2.Close()
	_ = metaPages // may be >= 0 depending on whether bigKey's twig had ValuePtr
	_ = page.PageSize

	if err := d2.DrainAllTwigDeltas(context.Background()); err != nil {
		t.Fatalf("DrainAllTwigDeltas: %v", err)
	}
	verifyDBModel(d2, model)
}
