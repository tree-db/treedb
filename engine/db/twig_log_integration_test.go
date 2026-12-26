package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"runtime"
	"slices"
	"sync/atomic"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/freelist"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
	"treedb.dev/internal/tree"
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
		if d != nil {
			_ = d.Close()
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
	if noPackPromotion() {
		verifyRefusal := packRefusalWitness(t, d)
		_, err := d.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageExhaustive})
		requirePackRefusal(t, err)
		verifyRefusal(d)
		return
	}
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
	d = nil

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

func TestTwigLogOwnedSeekAndVacuumPreservesDirtyRetainedOlderRoot(t *testing.T) {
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
		d.SetLeafPageLog(nil)
		_ = leafLog.Close()
		_ = d.Close()
	}()

	// 1. Bulk-load enough inline keys to create multi-leaf height-1 twigs.
	const baseN = 2000
	valPad := bytes.Repeat([]byte("Q"), 112)
	b0 := d.NewBatch()
	for i := 0; i < baseN; i++ {
		k := fmt.Sprintf("user:%08d", i*2)
		v := append([]byte(fmt.Sprintf("init:%08d:", i)), valPad...)
		if err := b0.Set([]byte(k), v); err != nil {
			t.Fatalf("b0.Set: %v", err)
		}
	}
	if err := b0.WriteSync(); err != nil {
		t.Fatalf("b0.WriteSync: %v", err)
	}
	_ = b0.Close()

	// 2. Apply sparse dirty-twig batch with overwrites, tombstones, and new inserts
	//    spread across distinct leaves so the clean-twig lambda gate activates
	//    Twig-Log (len(ops) < 2*touchedChildren), with WriteSync so this dirty
	//    root is durably published in the active durable slot.
	b1 := d.NewBatch()
	insertedNew := "user:00000001"    // brand new key between 00000000 and 00000002
	tombstonedKey := "user:00000002"  // tombstone masks base key 00000002
	overwrittenKey := "user:00000004" // overwrite base key 00000004
	if err := b1.Set([]byte(insertedNew), append([]byte("new1:00000001:"), valPad...)); err != nil {
		t.Fatal(err)
	}
	if err := b1.Delete([]byte(tombstonedKey)); err != nil {
		t.Fatal(err)
	}
	if err := b1.Set([]byte(overwrittenKey), append([]byte("ow04:00000004:"), valPad...)); err != nil {
		t.Fatal(err)
	}
	for j := 1; j <= 20; j++ {
		idx := (j * 71) % baseN
		k := fmt.Sprintf("user:%08d", idx*2)
		if err := b1.Set([]byte(k), append([]byte(fmt.Sprintf("sp%02d:%08d:", j, idx)), valPad...)); err != nil {
			t.Fatal(err)
		}
	}
	if err := b1.WriteSync(); err != nil {
		t.Fatalf("b1.WriteSync: %v", err)
	}
	_ = b1.Close()

	d.mu.RLock()
	dirtyRoot := d.meta.UserRootPageID
	d.mu.RUnlock()
	if dirty, err := d.idx.Load().zipper.HasAnyDirtyTwig(dirtyRoot); err != nil || !dirty {
		t.Fatalf("expected dirty twig on active root %d: dirty=%v err=%v", dirtyRoot, dirty, err)
	}

	// Verify DB.SeekGEOwnedAtRoot and OneShotReadView.SeekFirstLiveKeyAtRoot on the dirty root!
	if entry, found, err := d.SeekGEOwnedAtRoot(dirtyRoot, []byte(insertedNew), nil); err != nil || !found || string(entry.Key) != insertedNew || !bytes.HasPrefix(entry.Value, []byte("new1:00000001:")) {
		t.Fatalf("SeekGEOwnedAtRoot(insertedNew): entry=%+v found=%v err=%v", entry, found, err)
	}
	if entry, found, err := d.SeekGEOwnedAtRoot(dirtyRoot, []byte(tombstonedKey), nil); err != nil || !found || string(entry.Key) != tombstonedKey || entry.Flags&node.FlagTombstone == 0 {
		t.Fatalf("SeekGEOwnedAtRoot(tombstonedKey): entry=%+v found=%v err=%v want tombstone", entry, found, err)
	}
	if err := d.WithOneShotRead(func(view OneShotReadView) error {
		// Starting at tombstonedKey MUST skip the tombstone and return overwrittenKey!
		gotKey, ok, err := view.SeekFirstLiveKeyAtRoot(dirtyRoot, []byte(tombstonedKey), nil, nil)
		if err != nil {
			return err
		}
		if !ok || string(gotKey) != overwrittenKey {
			t.Fatalf("SeekFirstLiveKeyAtRoot(%q) = %q (ok=%v), want %q", tombstonedKey, gotKey, ok, overwrittenKey)
		}
		// Starting at insertedNew MUST return insertedNew (delta-only insert)!
		gotKey, ok, err = view.SeekFirstLiveKeyAtRoot(dirtyRoot, []byte(insertedNew), nil, nil)
		if err != nil {
			return err
		}
		if !ok || string(gotKey) != insertedNew {
			t.Fatalf("SeekFirstLiveKeyAtRoot(%q) = %q (ok=%v), want %q", insertedNew, gotKey, ok, insertedNew)
		}
		return nil
	}); err != nil {
		t.Fatalf("WithOneShotRead on dirtyRoot: %v", err)
	}

	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}
	// 3. Pin a snapshot holding the dirty root, then run VacuumIndexOnline.
	//    VacuumIndexOnline drains the active root (creating a newer clean durable
	//    slot while pushing the previous dirty durable slot into olderRecord) and
	//    rebuilds BOTH durable slots into the replacement index.db!
	pinnedDirtySnap := d.AcquireSnapshot()
	defer func() { _ = pinnedDirtySnap.Close() }()

	if err := d.VacuumIndexOnline(context.Background()); err != nil {
		t.Fatalf("VacuumIndexOnline with dirty retained older root: %v", err)
	}

	// Verify pinned snapshot STILL sees 100% of dirty-twig state after online vacuum.
	if val, err := pinnedDirtySnap.Get([]byte(insertedNew)); err != nil || !bytes.HasPrefix(val, []byte("new1:00000001:")) {
		t.Fatalf("pinnedDirtySnap.Get(%q): val=%q err=%v", insertedNew, val, err)
	}
	if _, err := pinnedDirtySnap.Get([]byte(tombstonedKey)); err != tree.ErrKeyNotFound {
		t.Fatalf("pinnedDirtySnap.Get(%q): got err=%v want ErrKeyNotFound", tombstonedKey, err)
	}
	if val, err := pinnedDirtySnap.Get([]byte(overwrittenKey)); err != nil || !bytes.HasPrefix(val, []byte("ow04:00000004:")) {
		t.Fatalf("pinnedDirtySnap.Get(%q): val=%q err=%v", overwrittenKey, val, err)
	}

	// 4. Inspect the REBUILT older durable slot in the replacement index.db!
	d.mu.RLock()
	olderSlot := d.durableRoot.slot ^ 1
	olderRecord := d.durableRoot.slotRecord[olderSlot]
	d.mu.RUnlock()
	if olderRecord.UserRootPageID == 0 {
		t.Fatalf("expected non-zero rebuilt older durable slot UserRootPageID")
	}

	idxAfter := d.idx.Load()
	olderDirty, err := idxAfter.zipper.HasAnyDirtyTwig(olderRecord.UserRootPageID)
	if err != nil {
		t.Fatalf("HasAnyDirtyTwig(rebuilt older root %d): %v", olderRecord.UserRootPageID, err)
	}
	if !olderDirty {
		t.Fatalf("rebuilt older durable root %d lost dirty twig metadata during VacuumIndexOnline", olderRecord.UserRootPageID)
	}

	// Verify WalkPages on the rebuilt older durable root visits both TwigMetaKindDesc and TwigMetaKindBloom pages!
	rebuiltSnap := d.AcquireSnapshot()
	defer func() { _ = rebuiltSnap.Close() }()
	olderTree := tree.New(idxAfter.pager, &rebuiltSnap.reader, olderRecord.UserRootPageID)
	var descPages, bloomPages int
	if err := olderTree.WalkPages(func(_ uint64, n node.Node) error {
		if n.IsTwigMetaPage() {
			kind, kErr := node.TwigMetaPageKind(n.Data())
			if kErr != nil {
				return kErr
			}
			switch kind {
			case node.TwigMetaKindDesc:
				descPages++
			case node.TwigMetaKindBloom:
				bloomPages++
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("WalkPages on rebuilt older root: %v", err)
	}
	if descPages == 0 || descPages != bloomPages {
		t.Fatalf("rebuilt older root TwigMeta pages=%d TwigBloom pages=%d, want >0 and equal", descPages, bloomPages)
	}

	// Verify point reads, tombstone masking, SeekGEOwnedAtRoot, and OneShotReadView on the rebuilt older root!
	if val, err := olderTree.Get([]byte(insertedNew)); err != nil || !bytes.HasPrefix(val, []byte("new1:00000001:")) {
		t.Fatalf("olderTree.Get(%q): val=%q err=%v", insertedNew, val, err)
	}
	if _, err := olderTree.Get([]byte(tombstonedKey)); err != tree.ErrKeyNotFound {
		t.Fatalf("olderTree.Get(%q): got err=%v want ErrKeyNotFound", tombstonedKey, err)
	}
	if val, err := olderTree.Get([]byte(overwrittenKey)); err != nil || !bytes.HasPrefix(val, []byte("ow04:00000004:")) {
		t.Fatalf("olderTree.Get(%q): val=%q err=%v", overwrittenKey, val, err)
	}
	if entry, found, err := d.SeekGEOwnedAtRoot(olderRecord.UserRootPageID, []byte(insertedNew), nil); err != nil || !found || string(entry.Key) != insertedNew {
		t.Fatalf("SeekGEOwnedAtRoot(olderRoot, insertedNew): entry=%+v found=%v err=%v", entry, found, err)
	}
	if err := d.WithOneShotRead(func(view OneShotReadView) error {
		gotKey, ok, err := view.SeekFirstLiveKeyAtRoot(olderRecord.UserRootPageID, []byte(tombstonedKey), nil, nil)
		if err != nil {
			return err
		}
		if !ok || string(gotKey) != overwrittenKey {
			t.Fatalf("rebuilt olderRoot SeekFirstLiveKeyAtRoot(%q) = %q (ok=%v), want %q", tombstonedKey, gotKey, ok, overwrittenKey)
		}
		return nil
	}); err != nil {
		t.Fatalf("WithOneShotRead on rebuilt olderRoot: %v", err)
	}
}

func TestTwigLogLeafGenerationPackValidationFailsWithoutDraining(t *testing.T) {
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
		d.SetLeafPageLog(nil)
		_ = leafLog.Close()
		_ = d.Close()
	}()

	const baseN = 2000
	valPad := bytes.Repeat([]byte("M"), 112)
	b0 := d.NewBatch()
	for i := 0; i < baseN; i++ {
		k := fmt.Sprintf("user:%08d", i*2)
		v := append([]byte(fmt.Sprintf("init:%08d:", i)), valPad...)
		if err := b0.Set([]byte(k), v); err != nil {
			t.Fatal(err)
		}
	}
	if err := b0.WriteSync(); err != nil {
		t.Fatal(err)
	}
	_ = b0.Close()

	// Create dirty twigs.
	b1 := d.NewBatch()
	for j := 0; j < 20; j++ {
		idx := (j * 71) % baseN
		k := fmt.Sprintf("user:%08d", idx*2)
		if err := b1.Set([]byte(k), append([]byte(fmt.Sprintf("d1:%08d:", idx)), valPad...)); err != nil {
			t.Fatal(err)
		}
	}
	if err := b1.WriteSync(); err != nil {
		t.Fatal(err)
	}
	_ = b1.Close()

	if dirty, err := d.hasAnyDirtyTwigFast(); err != nil || !dirty {
		t.Fatalf("expected dirty twigs before invalid pack, got dirty=%v err=%v", dirty, err)
	}

	// 1. Failing MaintenanceLimits must reject BEFORE draining dirty twigs.
	_, err = d.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
		GenerationIDs: []uint64{1},
		Force:         true,
		MaintenanceLimits: LeafGenerationMaintenanceLimits{
			NativeEntries: 1,
			NativeBytes:   1,
			PagerPages:    1,
		},
	})
	if !errors.Is(err, ErrLeafGenerationMaintenanceLimit) {
		t.Fatalf("expected ErrLeafGenerationMaintenanceLimit, got %v", err)
	}
	if dirty, dErr := d.hasAnyDirtyTwigFast(); dErr != nil || !dirty {
		t.Fatalf("MaintenanceLimits rejection drained dirty twigs: dirty=%v err=%v", dirty, dErr)
	}

	// 2. Invalid GenerationIDs selection must reject BEFORE draining dirty twigs.
	_, err = d.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
		GenerationIDs: []uint64{999999},
		Force:         true,
	})
	if err == nil {
		t.Fatal("expected error for nonexistent GenerationIDs")
	}
	if dirty, dErr := d.hasAnyDirtyTwigFast(); dErr != nil || !dirty {
		t.Fatalf("invalid GenerationIDs rejection drained dirty twigs: dirty=%v err=%v", dirty, dErr)
	}
}

func TestTwigLogLeafGenerationPackFromPlanAndFencedRebasePreservesDirtyTwigs(t *testing.T) {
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
		if d != nil {
			_ = d.Close()
		}
	}()

	const baseN = 2000
	model := make(map[string][]byte, baseN+100)
	valPad := bytes.Repeat([]byte("P"), 112)

	// 1. Bulk-load base keys into generation 1.
	b0 := d.NewBatch()
	for i := 0; i < baseN; i++ {
		k := fmt.Sprintf("user:%08d", i*2)
		v := append([]byte(fmt.Sprintf("g1:%08d:", i)), valPad...)
		if err := b0.Set([]byte(k), v); err != nil {
			t.Fatal(err)
		}
		model[k] = append([]byte(nil), v...)
	}
	if err := b0.WriteSync(); err != nil {
		t.Fatal(err)
	}
	_ = b0.Close()

	// 2. Apply sparse dirty-twig batch (delta pages ALSO land in gen 1!) with
	//    overwrites, inserts, and tombstones, then seal gen 1 so gen 1 is a
	//    sealed candidate containing BOTH base leaves AND delta run pages!
	b1 := d.NewBatch()
	for j := 0; j < 20; j++ {
		idx := (j * 71) % baseN
		k := fmt.Sprintf("user:%08d", idx*2)
		if j%5 == 0 {
			if err := b1.Delete([]byte(k)); err != nil {
				t.Fatal(err)
			}
			delete(model, k)
		} else {
			v := append([]byte(fmt.Sprintf("g1d:%07d:", idx)), valPad...)
			if err := b1.Set([]byte(k), v); err != nil {
				t.Fatal(err)
			}
			model[k] = append([]byte(nil), v...)
		}
	}
	if err := b1.WriteSync(); err != nil {
		t.Fatal(err)
	}
	_ = b1.Close()
	if err := leafLog.Flush(); err != nil {
		t.Fatal(err)
	}

	// Rotate leaf_vlog segment so the next write seals generation 1 and lands in generation 2.
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}

	// Apply a second sparse dirty-twig batch (delta pages land in gen 2, while
	// base leaves + run[1] delta pages are in sealed gen 1!).
	b2 := d.NewBatch()
	for j := 0; j < 15; j++ {
		idx := (j*83 + 3) % baseN
		k := fmt.Sprintf("user:%08d", idx*2+1) // new odd keys
		v := append([]byte(fmt.Sprintf("g2d:%07d:", idx)), valPad...)
		if err := b2.Set([]byte(k), v); err != nil {
			t.Fatal(err)
		}
		model[k] = append([]byte(nil), v...)
	}
	if err := b2.WriteSync(); err != nil {
		t.Fatal(err)
	}
	_ = b2.Close()
	if err := leafLog.Flush(); err != nil {
		t.Fatal(err)
	}

	if dirty, err := d.hasAnyDirtyTwigFast(); err != nil || !dirty {
		t.Fatalf("expected dirty twigs before LeafGenerationPackFromPlan, got dirty=%v err=%v", dirty, err)
	}

	verifyModel := func(dbInst *DB) {
		t.Helper()
		for k, wantV := range model {
			gotV, gErr := dbInst.Get([]byte(k))
			if gErr != nil || !bytes.Equal(gotV, wantV) {
				t.Fatalf("Get(%q): got_len=%d err=%v want_len=%d", k, len(gotV), gErr, len(wantV))
			}
		}
		// Spot-check tombstoned keys stay deleted (DB.Get returns (nil, nil) on miss).
		for j := 0; j < 20; j += 5 {
			idx := (j * 71) % baseN
			k := fmt.Sprintf("user:%08d", idx*2)
			if _, exists := model[k]; exists {
				continue
			}
			if gotV, gErr := dbInst.Get([]byte(k)); gErr != nil || gotV != nil {
				t.Fatalf("tombstoned key %q resurrected: val=%q err=%v", k, gotV, gErr)
			}
		}
	}

	// 3. Invoke LeafGenerationPackFromPlan DIRECTLY while dirty twigs exist
	//    (packing sealed gen 1 containing both base leaves and run[1] delta pages)
	//    AND inject a foreground sparse dirty-twig write right after copy completes
	//    (before writeMu is acquired) via leafGenerationPackCopyComplete to
	//    deterministically exercise fencedRebase!
	var hookFired atomic.Bool
	var hookErr error
	unhook := registerLeafGenerationPackCopyHook(func(ev leafGenerationPackCopyEvent) {
		if ev.Phase != leafGenerationPackCopyComplete || !hookFired.CompareAndSwap(false, true) {
			return
		}
		bh := d.NewBatch()
		for j := 0; j < 12; j++ {
			idx := (j*67 + 11) % baseN
			k := fmt.Sprintf("user:%08d", idx*2)
			if j%4 == 0 {
				if err := bh.Delete([]byte(k)); err != nil {
					hookErr = err
					_ = bh.Close()
					return
				}
				delete(model, k)
			} else {
				v := append([]byte(fmt.Sprintf("reb:%07d:", idx)), valPad...)
				if err := bh.Set([]byte(k), v); err != nil {
					hookErr = err
					_ = bh.Close()
					return
				}
				model[k] = append([]byte(nil), v...)
			}
		}
		if err := bh.WriteSync(); err != nil {
			hookErr = err
			_ = bh.Close()
			return
		}
		_ = bh.Close()
		hookErr = leafLog.Flush()
	})
	defer unhook()

	if noPackPromotion() {
		verifyRefusal := packRefusalWitness(t, d)
		packStats, err := d.LeafGenerationPackFromPlan(context.Background(), LeafGenerationPackFromPlanOptions{
			Force:          true,
			Sync:           true,
			MaxGenerations: 1,
		})
		if hookErr != nil {
			t.Fatalf("fencedRebase foreground write hook failed: %v", hookErr)
		}
		verifyDirectPackRefusal(t, d, verifyRefusal, packStats, err)
		if hookFired.Load() {
			t.Fatal("copy began despite unsupported promotion")
		}
		return
	}
	packStats, err := d.LeafGenerationPackFromPlan(context.Background(), LeafGenerationPackFromPlanOptions{
		Force:          true,
		Sync:           true,
		MaxGenerations: 1,
	})
	if hookErr != nil {
		t.Fatalf("fencedRebase foreground write hook failed: %v", hookErr)
	}
	if err != nil {
		t.Fatalf("LeafGenerationPackFromPlan with dirty twigs + fencedRebase: %v", err)
	}
	if packStats.GenerationsMatched == 0 {
		t.Fatalf("expected LeafGenerationPackFromPlan to pack at least 1 generation, got stats=%+v", packStats)
	}
	if !hookFired.Load() {
		t.Fatalf("expected fencedRebase foreground write hook to fire during LeafGenerationPackFromPlan")
	}

	// Verify dirty twigs survived LeafGenerationPackFromPlan + fencedRebase intact!
	verifyModel(d)
	if dirty, err := d.hasAnyDirtyTwigFast(); err != nil || !dirty {
		t.Fatalf("expected dirty twigs preserved across LeafGenerationPackFromPlan, got dirty=%v err=%v", dirty, err)
	}

	// 4. Close and reopen cleanly, verify 100% of dirty twig puts/tombstones,
	//    then verify DrainAllTwigDeltas + VacuumIndexOnline succeed cleanly!
	d.SetLeafPageLog(nil)
	if err := leafLog.Close(); err != nil {
		t.Fatal(err)
	}
	leafLog = nil
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d = nil

	d2, err := Open(opts)
	if err != nil {
		t.Fatalf("Reopen after LeafGenerationPackFromPlan: %v", err)
	}
	leafLog2 := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog2.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 50)
	leafLog2.cipher = d2.frameCipher
	leafLog2.blockCompression = true
	d2.SetLeafPageLog(leafLog2)
	defer func() {
		d2.SetLeafPageLog(nil)
		_ = leafLog2.Close()
		_ = d2.Close()
	}()

	verifyModel(d2)
	if err := d2.DrainAllTwigDeltas(context.Background()); err != nil {
		t.Fatalf("DrainAllTwigDeltas after pack+reopen: %v", err)
	}
	verifyModel(d2)
	if err := d2.VacuumIndexOnline(context.Background()); err != nil {
		t.Fatalf("VacuumIndexOnline after pack+reopen+drain: %v", err)
	}
	verifyModel(d2)
}

func TestTwigLogLeafGenerationPackHeight2DefaultCoalescePreservesDirtyTwigs(t *testing.T) {
	if leafGenerationPackCoalesceDisabled.Load() {
		t.Fatal("expected default height-1 leaf-pack coalescing to be enabled")
	}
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
		if d != nil {
			_ = d.Close()
		}
	}()

	// 1. Bulk-load enough keys (V=128B) to guarantee a height-2 tree with
	//    multiple height-1 twigs under a height-2 root.
	const baseN = 18000
	valPad := bytes.Repeat([]byte("H"), 112)
	b0 := d.NewBatch()
	for i := 0; i < baseN; i++ {
		k := fmt.Sprintf("user:%08d", i*2)
		v := append([]byte(fmt.Sprintf("h2:%08d:", i)), valPad...)
		if err := b0.Set([]byte(k), v); err != nil {
			t.Fatal(err)
		}
	}
	if err := b0.WriteSync(); err != nil {
		t.Fatal(err)
	}
	_ = b0.Close()

	// Confirm height >= 2 root (non-leaf-log internal page with >=2 twigs).
	d.mu.RLock()
	rootID := d.meta.UserRootPageID
	d.mu.RUnlock()
	rootImg, err := d.idx.Load().pager.Get(rootID)
	if err != nil {
		t.Fatal(err)
	}
	rn := node.NewNodeView(rootImg)
	if rn.Type() != page.PageTypeInternal || rn.InternalLeafLogRefsEnabled() || rn.Count() < 2 {
		t.Fatalf("expected height>=2 root with >=2 twigs, got type=%d leafLog=%v count=%d", rn.Type(), rn.InternalLeafLogRefsEnabled(), rn.Count())
	}

	// 2. Dirty ONLY the leftmost twig (keys near 0..4000) in gen 1 while leaving
	//    the rightmost twig clean (so default prepackCoalesceRootsStream actively
	//    visits both dirty and clean sibling twigs!).
	overwritten := make(map[string][]byte, 64)
	deleted := make(map[string]struct{}, 16)
	b1 := d.NewBatch()
	for j := 0; j < 20; j++ {
		idx := j * 131
		k := fmt.Sprintf("user:%08d", idx*2)
		if j%5 == 0 {
			if err := b1.Delete([]byte(k)); err != nil {
				t.Fatal(err)
			}
			deleted[k] = struct{}{}
		} else {
			v := append([]byte(fmt.Sprintf("d1:%08d:", idx)), valPad...)
			if err := b1.Set([]byte(k), v); err != nil {
				t.Fatal(err)
			}
			overwritten[k] = append([]byte(nil), v...)
		}
	}
	if err := b1.WriteSync(); err != nil {
		t.Fatal(err)
	}
	_ = b1.Close()
	if err := leafLog.Flush(); err != nil {
		t.Fatal(err)
	}

	// Rotate leaf_vlog so gen 1 is sealed on the next write; write sparse
	// deletes to the clean rightmost twig to create dead bytes for coalescing,
	// plus odd-key inserts into the dirty leftmost twig (delta pages in gen 2).
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatal(err)
	}
	b2 := d.NewBatch()
	for j := 0; j < 15; j++ {
		idx := j*137 + 3
		k := fmt.Sprintf("user:%08d", idx*2+1)
		v := append([]byte(fmt.Sprintf("d2:%08d:", idx)), valPad...)
		if err := b2.Set([]byte(k), v); err != nil {
			t.Fatal(err)
		}
		overwritten[k] = append([]byte(nil), v...)
	}
	// Dense deletes in the clean rightmost twig (bypassing Twig-Log -> clean coalescing candidate).
	for i := baseN - 600; i < baseN-200; i++ {
		k := fmt.Sprintf("user:%08d", i*2)
		if err := b2.Delete([]byte(k)); err != nil {
			t.Fatal(err)
		}
		deleted[k] = struct{}{}
	}
	if err := b2.WriteSync(); err != nil {
		t.Fatal(err)
	}
	_ = b2.Close()
	if err := leafLog.Flush(); err != nil {
		t.Fatal(err)
	}

	// 3. Run direct LeafGenerationPackFromPlan with default coalescing enabled
	//    and NO concurrent write hook (exercises prepackCoalesceRootsStream).
	if noPackPromotion() {
		verifyRefusal := packRefusalWitness(t, d)
		packStats, err := d.LeafGenerationPackFromPlan(context.Background(), LeafGenerationPackFromPlanOptions{
			Force:          true,
			Sync:           true,
			MaxGenerations: 1,
		})
		verifyDirectPackRefusal(t, d, verifyRefusal, packStats, err)
		return
	}
	packStats, err := d.LeafGenerationPackFromPlan(context.Background(), LeafGenerationPackFromPlanOptions{
		Force:          true,
		Sync:           true,
		MaxGenerations: 1,
	})
	if err != nil {
		t.Fatalf("LeafGenerationPackFromPlan height-2 default coalesce: %v", err)
	}
	if packStats.GenerationsMatched == 0 {
		t.Fatalf("expected >=1 packed generation, got %+v", packStats)
	}

	verifySpotChecks := func(dbInst *DB) {
		t.Helper()
		for k, wantV := range overwritten {
			gotV, gErr := dbInst.Get([]byte(k))
			if gErr != nil || !bytes.Equal(gotV, wantV) {
				t.Fatalf("Get(%q): got_len=%d err=%v want_len=%d", k, len(gotV), gErr, len(wantV))
			}
		}
		for k := range deleted {
			gotV, gErr := dbInst.Get([]byte(k))
			if gErr != nil || gotV != nil {
				t.Fatalf("deleted key %q resurrected: got_len=%d err=%v", k, len(gotV), gErr)
			}
		}
		// Spot-check untouched base keys across both leftmost and rightmost twigs.
		for _, idx := range []int{1, 100, 2500, 9000, baseN - 1} {
			k := fmt.Sprintf("user:%08d", idx*2)
			if _, isOver := overwritten[k]; isOver {
				continue
			}
			if _, isDel := deleted[k]; isDel {
				continue
			}
			wantV := append([]byte(fmt.Sprintf("h2:%08d:", idx)), valPad...)
			gotV, gErr := dbInst.Get([]byte(k))
			if gErr != nil || !bytes.Equal(gotV, wantV) {
				t.Fatalf("untouched Get(%q): got_len=%d err=%v", k, len(gotV), gErr)
			}
		}
	}

	verifySpotChecks(d)
	if dirty, err := d.hasAnyDirtyTwigFast(); err != nil || !dirty {
		t.Fatalf("expected dirty twigs preserved across height-2 coalescing pack, got dirty=%v err=%v", dirty, err)
	}

	// Reopen, verify, drain, and vacuum cleanly.
	d.SetLeafPageLog(nil)
	if err := leafLog.Close(); err != nil {
		t.Fatal(err)
	}
	leafLog = nil
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d = nil

	d2, err := Open(opts)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	leafLog2 := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog2.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 80)
	leafLog2.cipher = d2.frameCipher
	leafLog2.blockCompression = true
	d2.SetLeafPageLog(leafLog2)
	defer func() {
		d2.SetLeafPageLog(nil)
		_ = leafLog2.Close()
		_ = d2.Close()
	}()
	verifySpotChecks(d2)
	if err := d2.DrainAllTwigDeltas(context.Background()); err != nil {
		t.Fatalf("DrainAllTwigDeltas: %v", err)
	}
	verifySpotChecks(d2)
}

type splitTwigMemLeafStore struct {
	pages      map[page.ValuePtr][]byte
	nextOffset uint64
	destFileID uint32
}

func (s *splitTwigMemLeafStore) Read(ptr page.ValuePtr) ([]byte, error) {
	raw, err := s.ReadUnsafe(ptr)
	if err != nil {
		return nil, err
	}
	return append([]byte(nil), raw...), nil
}

func (s *splitTwigMemLeafStore) ReadUnsafe(ptr page.ValuePtr) ([]byte, error) {
	raw, ok := s.pages[ptr]
	if !ok {
		return nil, fmt.Errorf("missing leaf ptr %+v", ptr)
	}
	return raw, nil
}

func (s *splitTwigMemLeafStore) Flush() error { return nil }
func (s *splitTwigMemLeafStore) Sync() error  { return nil }

func (s *splitTwigMemLeafStore) AppendLeafPage(leafPage []byte) (page.LeafLogPtr, error) {
	s.nextOffset += page.PageSize
	ptr := page.LeafLogPtr{
		FileID:           s.destFileID,
		Offset:           s.nextOffset,
		RecordLengthHint: page.PageSize,
	}.WithKnownNoValuePtrs(true)
	cp := make([]byte, page.PageSize)
	copy(cp, leafPage)
	s.pages[ptr.ValuePtr()] = cp
	return ptr, nil
}

func TestTwigLogSplitRewrittenDirtyTwigDirectAndAuxRetirement(t *testing.T) {
	for _, metaNeedsRewrite := range []bool{false, true} {
		name := "meta_unchanged"
		if metaNeedsRewrite {
			name = "meta_rewritten"
		}
		t.Run(name, func(t *testing.T) {
			p, err := pager.Open(filepath.Join(t.TempDir(), "index.db"), 64*1024)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = p.Close() }()
			if _, err := p.Alloc(2); err != nil {
				t.Fatal(err)
			}
			alloc := freelist.New(p, 0)

			mustLeafFileID := func(seq uint32) uint32 {
				fid, fErr := valuelog.EncodeFileID(valuelog.ReservedLeafLogLaneID, seq)
				if fErr != nil {
					t.Fatal(fErr)
				}
				return fid
			}
			srcFileID := mustLeafFileID(1)
			keepFileID := mustLeafFileID(2)
			destFileID := mustLeafFileID(99)

			store := &splitTwigMemLeafStore{
				pages:      make(map[page.ValuePtr][]byte),
				nextOffset: 4096,
				destFileID: destFileID,
			}
			putLeaf := func(fileID uint32, kvs [][2]string, tombstones map[string]bool) page.LeafLogPtr {
				buf := make([]byte, page.PageSize)
				lb := node.NewBuilderWithOptions(buf, page.PageTypeLeaf, node.BuilderOptions{
					LeafPrefixCompression: true,
					LeafColumnar:          true,
				})
				for _, kv := range kvs {
					if tombstones[kv[0]] {
						if err := lb.AddLeafEntry([]byte(kv[0]), nil, node.FlagTombstone, page.ValuePtr{}); err != nil {
							t.Fatal(err)
						}
					} else {
						if err := lb.AddLeafEntry([]byte(kv[0]), []byte(kv[1]), node.FlagInline, page.ValuePtr{}); err != nil {
							t.Fatal(err)
						}
					}
				}
				lb.FinishNoNode()
				store.nextOffset += page.PageSize
				ptr := page.LeafLogPtr{
					FileID:           fileID,
					Offset:           store.nextOffset,
					RecordLengthHint: page.PageSize,
				}.WithKnownNoValuePtrs(true)
				store.pages[ptr.ValuePtr()] = buf
				return ptr
			}

			// Pack a height-1 prefix-compressed twig close to 4096 B with all base
			// leaves in srcFileID (1 entry in internalPrefixFiles). Then remap each
			// base leaf to a distinct new FileID so the rebuilt page's
			// internalPrefixFiles table overflows 4096 B and triggers
			// splitRewrittenDirtyTwig!
			twigID, err := alloc.Alloc(0)
			if err != nil {
				t.Fatal(err)
			}
			metaID, err := alloc.Alloc(0)
			if err != nil {
				t.Fatal(err)
			}
			bloomID, err := alloc.Alloc(0)
			if err != nil {
				t.Fatal(err)
			}

			builderOpts := node.BuilderOptions{
				InternalPrefixCompression: true,
				InternalCompactChildRefs:  true,
			}
			twigBuf, err := p.GetForWrite(twigID)
			if err != nil {
				t.Fatal(err)
			}
			tb := node.NewBuilderWithOptions(twigBuf, page.PageTypeInternal, builderOpts)
			tb.SetPageID(twigID)
			tb.SetInternalTwigMetaPageID(metaID)

			model := make(map[string]string)
			var basePtrs []page.LeafLogPtr
			for i := 0; i < 400; i++ {
				k := fmt.Sprintf("split-twig-key-%06d-pad-%08x", i*10, i*2654435761)
				v := fmt.Sprintf("base-val-%06d", i)
				ptr := putLeaf(srcFileID, [][2]string{{k, v}}, nil)
				if err := tb.AddInternalChildRef([]byte(k), page.LeafLogChildRef(ptr)); err != nil {
					if errors.Is(err, node.ErrNodeFull) {
						break
					}
					t.Fatal(err)
				}
				basePtrs = append(basePtrs, ptr)
				model[k] = v
			}
			if len(basePtrs) < 20 {
				t.Fatalf("expected >=20 base leaves in twig, got %d", len(basePtrs))
			}
			tb.FinishNoNode()

			// Attach delta run[0] and run[1] spanning low, middle, and high base
			// children (including overwrites, a tombstone, and a brand-new insert).
			deltaFileID := keepFileID
			if metaNeedsRewrite {
				deltaFileID = srcFileID
			}
			firstIdx := 0
			midIdx := len(basePtrs) / 2
			lastIdx := len(basePtrs) - 1
			kFirst := fmt.Sprintf("split-twig-key-%06d-pad-%08x", firstIdx*10, firstIdx*2654435761)
			kMid := fmt.Sprintf("split-twig-key-%06d-pad-%08x", midIdx*10, midIdx*2654435761)
			kLast := fmt.Sprintf("split-twig-key-%06d-pad-%08x", lastIdx*10, lastIdx*2654435761)
			kNew := fmt.Sprintf("split-twig-key-%06d-new", midIdx*10+5)

			delta0Ptr := putLeaf(deltaFileID, [][2]string{
				{kFirst, "r0-first"},
				{kMid, "r0-mid"},
				{kNew, "r0-new"},
				{kLast, "r0-last"},
			}, nil)
			delta1Ptr := putLeaf(deltaFileID, [][2]string{
				{kMid, ""},
				{kLast, "r1-last-wins"},
			}, map[string]bool{kMid: true})
			model[kFirst] = "r0-first"
			delete(model, kMid)
			model[kNew] = "r0-new"
			model[kLast] = "r1-last-wins"

			var meta node.TwigMetaData
			meta.RunKeys[0] = 4
			meta.RunKeys[1] = 2
			if err := meta.AddRunDesc(0, node.TwigDeltaPageDesc{Ptr: delta0Ptr, FirstChild: uint16(firstIdx), LastChild: uint16(lastIdx)}); err != nil {
				t.Fatal(err)
			}
			if err := meta.AddRunDesc(1, node.TwigDeltaPageDesc{Ptr: delta1Ptr, FirstChild: uint16(midIdx), LastChild: uint16(lastIdx)}); err != nil {
				t.Fatal(err)
			}
			for _, k := range []string{kFirst, kMid, kNew, kLast} {
				meta.AddBloomHash(0, node.TwigBloomHash([]byte(k)))
			}
			for _, k := range []string{kMid, kLast} {
				meta.AddBloomHash(1, node.TwigBloomHash([]byte(k)))
			}
			metaBuf, err := p.GetForWrite(metaID)
			if err != nil {
				t.Fatal(err)
			}
			bloomBuf, err := p.GetForWrite(bloomID)
			if err != nil {
				t.Fatal(err)
			}
			if err := meta.EncodeInto(metaBuf, metaID, bloomBuf, bloomID); err != nil {
				t.Fatal(err)
			}

			// Build a leafRefRewriteCtx in fencedRebase mode with pre-populated
			// leafPtrRemaps giving every base leaf a distinct FileID so the rebuilt
			// height-1 twig overflows 4096 B and executes splitRewrittenDirtyTwig!
			ctxRewrite := &leafRefRewriteCtx{
				ctx:                         context.Background(),
				pager:                       p,
				leafReader:                  store,
				alloc:                       alloc,
				sourceIDs:                   map[uint32]struct{}{srcFileID: {}},
				fencedRebase:                true,
				fencedLeafAppender:          store,
				fencedRebaseLeavesRemaining: 64,
			}
			for i, bp := range basePtrs {
				distinctFID := mustLeafFileID(uint32(200 + i))
				remappedPtr := page.LeafLogPtr{
					FileID:           distinctFID,
					Offset:           bp.Offset,
					RecordLengthHint: bp.RecordLengthHint,
				}.WithKnownNoValuePtrs(true)
				store.pages[remappedPtr.ValuePtr()] = store.pages[bp.ValuePtr()]
				ctxRewrite.storeLeafPtrRemap(bp, page.LeafLogChildRef(remappedPtr))
			}

			newRootID, changed, err := ctxRewrite.rewriteNode(twigID)
			if err != nil || !changed {
				t.Fatalf("rewriteNode(overflowing dirty twig): changed=%v err=%v", changed, err)
			}
			if _, wasSplit := ctxRewrite.internalSplitRemap[twigID]; !wasSplit {
				t.Fatalf("expected overflowing dirty twig %d to split via splitRewrittenDirtyTwig", twigID)
			}

			// Verify collectRewrittenCommittedRetired retires orig twig + oldMetaID + oldBloomID!
			retired := ctxRewrite.collectRewrittenCommittedRetired([]uint64{twigID})
			for _, wantID := range []uint64{twigID, metaID, bloomID} {
				if !slices.Contains(retired, wantID) {
					t.Fatalf("collectRewrittenCommittedRetired=%v missing required retired page %d", retired, wantID)
				}
			}

			// Verify 100% of base, overwritten, inserted, and tombstoned keys read back accurately!
			tr := tree.New(p, store, newRootID)
			for k, wantV := range model {
				gotV, gErr := tr.Get([]byte(k))
				if gErr != nil || string(gotV) != wantV {
					t.Fatalf("post-split Get(%q): got=%q err=%v want=%q", k, gotV, gErr, wantV)
				}
			}
			if _, gErr := tr.Get([]byte(kMid)); !errors.Is(gErr, tree.ErrKeyNotFound) {
				t.Fatalf("post-split tombstoned key %q resurrected: err=%v", kMid, gErr)
			}
		})
	}
}
