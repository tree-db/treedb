package db

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/engine/page"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/pager"
	"treedb.dev/internal/tree"
)

func buildOrderedCollectionMemtable(t *testing.T, prefix string, count int, valSize int, version int) memtable.Table {
	t.Helper()
	mt, err := memtable.NewWithCapacityMode(64<<10, memtable.ModeBTree)
	if err != nil {
		t.Fatalf("memtable.NewWithCapacityMode: %v", err)
	}
	payload := bytes.Repeat([]byte{byte('a' + (version % 26))}, valSize)
	for i := 0; i < count; i++ {
		k := []byte(fmt.Sprintf("%s/%05d", prefix, i))
		v := append([]byte(fmt.Sprintf("v%03d:%05d:", version, i)), payload...)
		mt.Set(k, v)
	}
	mt.Freeze()
	return mt
}

func readCollectionRootIDFromSystemRoot(t *testing.T, p *pager.Pager, reader tree.ValueLogReader, sysRoot uint64, descKey []byte) uint64 {
	t.Helper()
	val, err := tree.New(p, reader, sysRoot).Get(descKey)
	if err != nil {
		t.Fatalf("system root %d Get(%q): %v", sysRoot, string(descKey), err)
	}
	if len(val) != 8 {
		t.Fatalf("system root %d descriptor %q len=%d want 8", sysRoot, string(descKey), len(val))
	}
	return binary.BigEndian.Uint64(val)
}

func verifyCollectionRootContents(t *testing.T, p *pager.Pager, reader tree.ValueLogReader, rootID uint64, prefix string, count int, valSize int, version int) {
	t.Helper()
	tr := tree.New(p, reader, rootID)
	payload := bytes.Repeat([]byte{byte('a' + (version % 26))}, valSize)
	it := tr.Iterator(nil, nil)
	defer func() {
		if err := it.Close(); err != nil {
			t.Fatalf("close iterator on root %d: %v", rootID, err)
		}
	}()
	seen := 0
	for it.Valid() {
		wantKey := []byte(fmt.Sprintf("%s/%05d", prefix, seen))
		wantVal := append([]byte(fmt.Sprintf("v%03d:%05d:", version, seen)), payload...)
		if !bytes.Equal(it.Key(), wantKey) {
			t.Fatalf("root %d entry %d key=%q want %q", rootID, seen, it.Key(), wantKey)
		}
		if !bytes.Equal(it.Value(), wantVal) {
			t.Fatalf("root %d entry %d value mismatch (got len=%d want len=%d)", rootID, seen, len(it.Value()), len(wantVal))
		}
		seen++
		it.Next()
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterator error on root %d: %v", rootID, err)
	}
	if seen != count {
		t.Fatalf("root %d entry count=%d want %d", rootID, seen, count)
	}
}

func copyDirFilesForFallbackTest(t *testing.T, srcDir, dstDir string) {
	t.Helper()
	entries, err := os.ReadDir(srcDir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", srcDir, err)
	}
	for _, entry := range entries {
		srcPath := filepath.Join(srcDir, entry.Name())
		dstPath := filepath.Join(dstDir, entry.Name())
		if entry.IsDir() {
			if err := os.MkdirAll(dstPath, 0o755); err != nil {
				t.Fatalf("MkdirAll(%s): %v", dstPath, err)
			}
			copyDirFilesForFallbackTest(t, srcPath, dstPath)
			continue
		}
		in, err := os.Open(srcPath)
		if err != nil {
			t.Fatalf("Open(%s): %v", srcPath, err)
		}
		out, err := os.Create(dstPath)
		if err != nil {
			_ = in.Close()
			t.Fatalf("Create(%s): %v", dstPath, err)
		}
		if _, err := io.Copy(out, in); err != nil {
			_ = in.Close()
			_ = out.Close()
			t.Fatalf("Copy(%s -> %s): %v", srcPath, dstPath, err)
		}
		if err := out.Close(); err != nil {
			_ = in.Close()
			t.Fatalf("Close(%s): %v", dstPath, err)
		}
		if err := in.Close(); err != nil {
			t.Fatalf("Close(%s): %v", srcPath, err)
		}
	}
}

func corruptActiveMetaSlotOnDisk(t *testing.T, dir string) (corruptedSlot uint64, fallbackSeq uint64) {
	t.Helper()
	indexPath := filepath.Join(dir, indexFileName)
	p, err := pager.Open(indexPath, 64<<10)
	if err != nil {
		t.Fatalf("pager.Open(%s): %v", indexPath, err)
	}
	defer func() { _ = p.Close() }()

	sel, err := selectDurableRootV1(p, p.PageCount(), nil, dependencyDirectoryStructureValidatorV2(p))
	if err != nil {
		t.Fatalf("selectDurableRootV1: %v", err)
	}
	activeSlot := sel.Slot
	fallbackSlot := activeSlot ^ 1
	fallbackSeq = sel.SlotRecords[fallbackSlot].CommitSeq
	if fallbackSeq == 0 {
		t.Fatalf("expected non-zero fallback slot %d commitSeq", fallbackSlot)
	}

	zeros := make([]byte, page.PageSize)
	if err := p.Write(activeSlot, zeros); err != nil {
		t.Fatalf("corrupt meta slot %d: %v", activeSlot, err)
	}
	if err := p.Sync(); err != nil {
		t.Fatalf("sync corrupted meta slot %d: %v", activeSlot, err)
	}
	return activeSlot, fallbackSeq
}

func TestVacuumIndexOnlineSharesUnchangedCollectionRootsBetweenSlots(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}

	dir := t.TempDir()
	opts := vacuumSnapshotTestOptions(dir)
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = d.Close()
		}
	}()

	const (
		staticCollections = 4
		staticEntries     = 160
		staticValSize     = 320
		hotEntries        = 8
		hotValSize        = 64
	)

	staticDescKeys := make([][]byte, staticCollections)
	inputs := make([]OrderedRootPublishInput, 0, staticCollections+1)
	for i := 0; i < staticCollections; i++ {
		staticDescKeys[i] = []byte(fmt.Sprintf("%sstatic-%d", vacuumCollectionRootDescriptorPrefix, i))
		mt := buildOrderedCollectionMemtable(t, fmt.Sprintf("static-%d", i), staticEntries, staticValSize, 0)
		inputs = append(inputs, OrderedRootPublishInput{
			Iter:          mt.NewIterator(nil, nil),
			StoragePolicy: OrderedRootStoragePagerLeaves,
		})
	}
	hotDescKey := []byte(vacuumCollectionRootDescriptorPrefix + "hot")
	hotV0 := buildOrderedCollectionMemtable(t, "hot", hotEntries, hotValSize, 0)
	inputs = append(inputs, OrderedRootPublishInput{
		Iter:          hotV0.NewIterator(nil, nil),
		StoragePolicy: OrderedRootStoragePagerLeaves,
	})

	_, initialRootIDs, err := d.PublishOrderedRootGroupWithSystemBuilder(inputs, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		kv := make([]any, 0, len(rootIDs)*2)
		for i := 0; i < staticCollections; i++ {
			kv = append(kv, string(staticDescKeys[i]), encodeCollectionRootDescriptorRootID(rootIDs[i]))
		}
		kv = append(kv, string(hotDescKey), encodeCollectionRootDescriptorRootID(rootIDs[staticCollections]))
		return mustFrozenRawMemtable(t, kv...).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("PublishOrderedRootGroupWithSystemBuilder initial: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint v0: %v", err)
	}

	// Measure total pages across the unchanged static collection roots.
	var staticPages uint64
	curPager := d.idx.Load().pager
	for i := 0; i < staticCollections; i++ {
		n, err := vacuumCountPagerTreePages(curPager, initialRootIDs[i])
		if err != nil {
			t.Fatalf("count static root %d pages: %v", i, err)
		}
		staticPages += n
	}
	if staticPages < 40 {
		t.Fatalf("expected substantial static collection pages (>=40), got %d", staticPages)
	}

	// Mutate ONLY the small "hot" collection so durable slot 0 (v0) and
	// durable slot 1 (v1) diverge while all static collections remain identical.
	hotV1 := buildOrderedCollectionMemtable(t, "hot", hotEntries, hotValSize, 1)
	_, _, err = d.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{{
		Iter:          hotV1.NewIterator(nil, nil),
		StoragePolicy: OrderedRootStoragePagerLeaves,
	}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		kv := make([]any, 0, (staticCollections+1)*2)
		for i := 0; i < staticCollections; i++ {
			kv = append(kv, string(staticDescKeys[i]), encodeCollectionRootDescriptorRootID(initialRootIDs[i]))
		}
		kv = append(kv, string(hotDescKey), encodeCollectionRootDescriptorRootID(rootIDs[0]))
		return mustFrozenRawMemtable(t, kv...).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("PublishOrderedRootGroupWithSystemBuilder hot v1: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint v1: %v", err)
	}

	stats, err := d.VacuumIndexOnlineWithStats(context.Background())
	if err != nil {
		t.Fatalf("VacuumIndexOnlineWithStats: %v", err)
	}
	t.Logf("shared collection roots stats: staticPages=%d OlderRootRebuilds=%d OlderRootRebuiltPages=%d ReplacementPagerPages=%d",
		staticPages, stats.OlderRootRebuilds, stats.OlderRootRebuiltPages, stats.ReplacementPagerPages)
	if !stats.WorkCompleted {
		t.Fatalf("expected WorkCompleted=true, stats=%+v", stats)
	}
	if stats.OlderRootRebuilds == 0 {
		t.Fatalf("expected OlderRootRebuilds > 0 for divergent slots, stats=%+v", stats)
	}
	// Because static-0..3 are shared in O(1), OlderRootRebuiltPages must only
	// reflect the user root, system root, and tiny hot v0 root — strictly much
	// smaller than staticPages.
	if stats.OlderRootRebuiltPages >= staticPages/2 {
		t.Fatalf("expected OlderRootRebuiltPages (%d) << staticPages (%d) via shared collection roots; stats=%+v",
			stats.OlderRootRebuiltPages, staticPages, stats)
	}
	// Replacement index.db.new must be ~1x staticPages rather than ~2x staticPages.
	if stats.ReplacementPagerPages >= staticPages*3/2 {
		t.Fatalf("expected ReplacementPagerPages (%d) near 1x staticPages (%d), not 2x; stats=%+v",
			stats.ReplacementPagerPages, staticPages, stats)
	}

	// Inspect BOTH durable slots directly in the replacement pager.
	newPager := d.idx.Load().pager
	sel, err := selectDurableRootV1(newPager, newPager.PageCount(), nil, dependencyDirectoryStructureValidatorV2(newPager))
	if err != nil {
		t.Fatalf("selectDurableRootV1 after vacuum: %v", err)
	}
	activeSlot := sel.Slot
	olderSlot := activeSlot ^ 1
	activeSys := sel.SlotRecords[activeSlot].SystemRootPageID
	olderSys := sel.SlotRecords[olderSlot].SystemRootPageID
	if activeSys == 0 || olderSys == 0 || activeSys == olderSys {
		t.Fatalf("expected distinct non-zero system roots across slots: active=%d older=%d", activeSys, olderSys)
	}
	for i := 0; i < staticCollections; i++ {
		activeRoot := readCollectionRootIDFromSystemRoot(t, newPager, d.valueLogManager, activeSys, staticDescKeys[i])
		olderRoot := readCollectionRootIDFromSystemRoot(t, newPager, d.valueLogManager, olderSys, staticDescKeys[i])
		if activeRoot == 0 || activeRoot != olderRoot {
			t.Fatalf("static collection %d not shared between slots: active=%d older=%d", i, activeRoot, olderRoot)
		}
		verifyCollectionRootContents(t, newPager, d.valueLogManager, activeRoot, fmt.Sprintf("static-%d", i), staticEntries, staticValSize, 0)
	}
	activeHot := readCollectionRootIDFromSystemRoot(t, newPager, d.valueLogManager, activeSys, hotDescKey)
	olderHot := readCollectionRootIDFromSystemRoot(t, newPager, d.valueLogManager, olderSys, hotDescKey)
	if activeHot == 0 || olderHot == 0 || activeHot == olderHot {
		t.Fatalf("expected distinct hot roots across slots: active=%d older=%d", activeHot, olderHot)
	}
	verifyCollectionRootContents(t, newPager, d.valueLogManager, activeHot, "hot", hotEntries, hotValSize, 1)
	verifyCollectionRootContents(t, newPager, d.valueLogManager, olderHot, "hot", hotEntries, hotValSize, 0)

	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	closed = true

	// Test explicit fallback-slot recovery on a copy where the active slot is
	// corrupted: slot ^ 1 must recover 100% of static-0..3 and hot v0!
	fallbackDir := t.TempDir()
	copyDirFilesForFallbackTest(t, dir, fallbackDir)
	_, fallbackSeq := corruptActiveMetaSlotOnDisk(t, fallbackDir)

	fallbackOpts := vacuumSnapshotTestOptions(fallbackDir)
	fbDB, err := Open(fallbackOpts)
	if err != nil {
		t.Fatalf("Open fallback-slot DB: %v", err)
	}
	if fbDB.state.Load().CommitSeq != fallbackSeq {
		_ = fbDB.Close()
		t.Fatalf("fallback reopen commitSeq=%d want %d", fbDB.state.Load().CommitSeq, fallbackSeq)
	}
	fbPager := fbDB.idx.Load().pager
	fbSys := fbDB.state.Load().SystemRootPageID
	for i := 0; i < staticCollections; i++ {
		rootID := readCollectionRootIDFromSystemRoot(t, fbPager, fbDB.valueLogManager, fbSys, staticDescKeys[i])
		verifyCollectionRootContents(t, fbPager, fbDB.valueLogManager, rootID, fmt.Sprintf("static-%d", i), staticEntries, staticValSize, 0)
	}
	fbHot := readCollectionRootIDFromSystemRoot(t, fbPager, fbDB.valueLogManager, fbSys, hotDescKey)
	verifyCollectionRootContents(t, fbPager, fbDB.valueLogManager, fbHot, "hot", hotEntries, hotValSize, 0)
	if err := fbDB.Close(); err != nil {
		t.Fatalf("Close fallback DB: %v", err)
	}

	// Reopen the primary DB, verify v1, and perform subsequent commits to
	// exercise COW freelist retirement/reclamation of slot 0's exclusive pages.
	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	reStaticRootIDs := make([]uint64, staticCollections)
	reSys0 := reopened.state.Load().SystemRootPageID
	rePager0 := reopened.idx.Load().pager
	for i := 0; i < staticCollections; i++ {
		reStaticRootIDs[i] = readCollectionRootIDFromSystemRoot(t, rePager0, reopened.valueLogManager, reSys0, staticDescKeys[i])
	}
	for v := 2; v <= 5; v++ {
		hotNext := buildOrderedCollectionMemtable(t, "hot", hotEntries, hotValSize, v)
		_, _, err := reopened.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{{
			Iter:          hotNext.NewIterator(nil, nil),
			StoragePolicy: OrderedRootStoragePagerLeaves,
		}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
			kv := make([]any, 0, (staticCollections+1)*2)
			for i := 0; i < staticCollections; i++ {
				kv = append(kv, string(staticDescKeys[i]), encodeCollectionRootDescriptorRootID(reStaticRootIDs[i]))
			}
			kv = append(kv, string(hotDescKey), encodeCollectionRootDescriptorRootID(rootIDs[0]))
			return mustFrozenRawMemtable(t, kv...).NewIterator(nil, nil), nil
		})
		if err != nil {
			t.Fatalf("post-vacuum publish v%d: %v", v, err)
		}
	}
	rePager := reopened.idx.Load().pager
	reSys := reopened.state.Load().SystemRootPageID
	for i := 0; i < staticCollections; i++ {
		rootID := readCollectionRootIDFromSystemRoot(t, rePager, reopened.valueLogManager, reSys, staticDescKeys[i])
		verifyCollectionRootContents(t, rePager, reopened.valueLogManager, rootID, fmt.Sprintf("static-%d", i), staticEntries, staticValSize, 0)
	}
	reHot := readCollectionRootIDFromSystemRoot(t, rePager, reopened.valueLogManager, reSys, hotDescKey)
	verifyCollectionRootContents(t, rePager, reopened.valueLogManager, reHot, "hot", hotEntries, hotValSize, 5)
}

func TestVacuumIndexOnlineSharedCollectionRootsDeferredAndFencedCutover(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}

	dir := t.TempDir()
	opts := vacuumSnapshotTestOptions(dir)
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = d.Close()
		}
	}()

	const (
		staticCollections = 4
		staticEntries     = 160
		staticValSize     = 320
		hotEntries        = 8
		hotValSize        = 64
	)

	staticDescKeys := make([][]byte, staticCollections)
	inputs := make([]OrderedRootPublishInput, 0, staticCollections+1)
	for i := 0; i < staticCollections; i++ {
		staticDescKeys[i] = []byte(fmt.Sprintf("%sstatic-%d", vacuumCollectionRootDescriptorPrefix, i))
		mt := buildOrderedCollectionMemtable(t, fmt.Sprintf("static-%d", i), staticEntries, staticValSize, 0)
		inputs = append(inputs, OrderedRootPublishInput{
			Iter:          mt.NewIterator(nil, nil),
			StoragePolicy: OrderedRootStoragePagerLeaves,
		})
	}
	hotDescKey := []byte(vacuumCollectionRootDescriptorPrefix + "hot")
	hotV0 := buildOrderedCollectionMemtable(t, "hot", hotEntries, hotValSize, 0)
	inputs = append(inputs, OrderedRootPublishInput{
		Iter:          hotV0.NewIterator(nil, nil),
		StoragePolicy: OrderedRootStoragePagerLeaves,
	})

	_, initialRootIDs, err := d.PublishOrderedRootGroupWithSystemBuilder(inputs, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		kv := make([]any, 0, len(rootIDs)*2)
		for i := 0; i < staticCollections; i++ {
			kv = append(kv, string(staticDescKeys[i]), encodeCollectionRootDescriptorRootID(rootIDs[i]))
		}
		kv = append(kv, string(hotDescKey), encodeCollectionRootDescriptorRootID(rootIDs[staticCollections]))
		return mustFrozenRawMemtable(t, kv...).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("PublishOrderedRootGroupWithSystemBuilder initial: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint v0: %v", err)
	}

	var staticPages uint64
	curPager := d.idx.Load().pager
	for i := 0; i < staticCollections; i++ {
		n, err := vacuumCountPagerTreePages(curPager, initialRootIDs[i])
		if err != nil {
			t.Fatalf("count static root %d pages: %v", i, err)
		}
		staticPages += n
	}
	if staticPages < 40 {
		t.Fatalf("expected substantial static collection pages (>=40), got %d", staticPages)
	}

	// Set a tight fenced cutover page budget strictly smaller than staticPages.
	// Without shared collection roots in the fenced estimator, rebuilding
	// olderReplacement would exceed this budget and abort with
	// ErrVacuumConcurrentMutation.
	d.vacuumFencedCutoverMaxPagesOverride = staticPages / 2

	var hookErr error
	var version int
	d.vacuumBeforeCutoverHook = func(_ int) {
		if hookErr != nil {
			return
		}
		version++
		hotNext := buildOrderedCollectionMemtable(t, "hot", hotEntries, hotValSize, version)
		_, _, hookErr = d.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{{
			Iter:          hotNext.NewIterator(nil, nil),
			StoragePolicy: OrderedRootStoragePagerLeaves,
		}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
			kv := make([]any, 0, (staticCollections+1)*2)
			for i := 0; i < staticCollections; i++ {
				kv = append(kv, string(staticDescKeys[i]), encodeCollectionRootDescriptorRootID(initialRootIDs[i]))
			}
			kv = append(kv, string(hotDescKey), encodeCollectionRootDescriptorRootID(rootIDs[0]))
			return mustFrozenRawMemtable(t, kv...).NewIterator(nil, nil), nil
		})
	}

	stats, err := d.VacuumIndexOnlineWithStats(context.Background())
	if err != nil {
		t.Fatalf("VacuumIndexOnlineWithStats: %v", err)
	}
	t.Logf("deferred+fenced stats: staticPages=%d OlderRootRebuilds=%d OlderRootRebuiltPages=%d ReplacementPagerPages=%d Deferred=%d Fenced=%d",
		staticPages, stats.OlderRootRebuilds, stats.OlderRootRebuiltPages, stats.ReplacementPagerPages, stats.DeferredCutovers, stats.FencedFinalCutovers)
	if hookErr != nil {
		t.Fatalf("hook publish failed: %v", hookErr)
	}
	if stats.DeferredCutovers != vacuumCutoverMaxDefers {
		t.Fatalf("DeferredCutovers=%d want %d", stats.DeferredCutovers, vacuumCutoverMaxDefers)
	}
	if stats.FencedFinalCutovers != 1 {
		t.Fatalf("FencedFinalCutovers=%d want 1", stats.FencedFinalCutovers)
	}
	if stats.ConcurrentMutationAborts != 0 {
		t.Fatalf("ConcurrentMutationAborts=%d want 0", stats.ConcurrentMutationAborts)
	}
	if stats.OlderRootRebuiltPages >= staticPages {
		t.Fatalf("expected cumulative OlderRootRebuiltPages (%d) < staticPages (%d) across %d rebuilds; stats=%+v",
			stats.OlderRootRebuiltPages, staticPages, stats.OlderRootRebuilds, stats)
	}

	// Verify both durable slots after deferred + fenced cutover.
	newPager := d.idx.Load().pager
	sel, err := selectDurableRootV1(newPager, newPager.PageCount(), nil, dependencyDirectoryStructureValidatorV2(newPager))
	if err != nil {
		t.Fatalf("selectDurableRootV1: %v", err)
	}
	activeSlot := sel.Slot
	olderSlot := activeSlot ^ 1
	activeSys := sel.SlotRecords[activeSlot].SystemRootPageID
	olderSys := sel.SlotRecords[olderSlot].SystemRootPageID
	for i := 0; i < staticCollections; i++ {
		activeRoot := readCollectionRootIDFromSystemRoot(t, newPager, d.valueLogManager, activeSys, staticDescKeys[i])
		olderRoot := readCollectionRootIDFromSystemRoot(t, newPager, d.valueLogManager, olderSys, staticDescKeys[i])
		if activeRoot == 0 || activeRoot != olderRoot {
			t.Fatalf("static collection %d not shared after fenced cutover: active=%d older=%d", i, activeRoot, olderRoot)
		}
		verifyCollectionRootContents(t, newPager, d.valueLogManager, activeRoot, fmt.Sprintf("static-%d", i), staticEntries, staticValSize, 0)
	}
	activeHot := readCollectionRootIDFromSystemRoot(t, newPager, d.valueLogManager, activeSys, hotDescKey)
	olderHot := readCollectionRootIDFromSystemRoot(t, newPager, d.valueLogManager, olderSys, hotDescKey)
	verifyCollectionRootContents(t, newPager, d.valueLogManager, activeHot, "hot", hotEntries, hotValSize, version)
	verifyCollectionRootContents(t, newPager, d.valueLogManager, olderHot, "hot", hotEntries, hotValSize, version-1)

	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	closed = true

	// Fallback-slot recovery check after deferred + fenced cutover.
	fallbackDir := t.TempDir()
	copyDirFilesForFallbackTest(t, dir, fallbackDir)
	_, fallbackSeq := corruptActiveMetaSlotOnDisk(t, fallbackDir)
	fbDB, err := Open(vacuumSnapshotTestOptions(fallbackDir))
	if err != nil {
		t.Fatalf("Open fallback DB: %v", err)
	}
	if fbDB.state.Load().CommitSeq != fallbackSeq {
		_ = fbDB.Close()
		t.Fatalf("fallback commitSeq=%d want %d", fbDB.state.Load().CommitSeq, fallbackSeq)
	}
	fbHot := readCollectionRootIDFromSystemRoot(t, fbDB.idx.Load().pager, fbDB.valueLogManager, fbDB.state.Load().SystemRootPageID, hotDescKey)
	verifyCollectionRootContents(t, fbDB.idx.Load().pager, fbDB.valueLogManager, fbHot, "hot", hotEntries, hotValSize, version-1)
	if err := fbDB.Close(); err != nil {
		t.Fatalf("Close fallback DB: %v", err)
	}
}

func TestVacuumIndexOnlineSharedCollectionRootsConcurrentWritesRace(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}

	dir := t.TempDir()
	opts := vacuumSnapshotTestOptions(dir)
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	const (
		staticCollections = 3
		staticEntries     = 80
		staticValSize     = 256
		hotEntries        = 8
		hotValSize        = 64
	)

	staticDescKeys := make([][]byte, staticCollections)
	inputs := make([]OrderedRootPublishInput, 0, staticCollections+1)
	for i := 0; i < staticCollections; i++ {
		staticDescKeys[i] = []byte(fmt.Sprintf("%sstatic-%d", vacuumCollectionRootDescriptorPrefix, i))
		mt := buildOrderedCollectionMemtable(t, fmt.Sprintf("static-%d", i), staticEntries, staticValSize, 0)
		inputs = append(inputs, OrderedRootPublishInput{
			Iter:          mt.NewIterator(nil, nil),
			StoragePolicy: OrderedRootStoragePagerLeaves,
		})
	}
	hotDescKey := []byte(vacuumCollectionRootDescriptorPrefix + "hot")
	hotV0 := buildOrderedCollectionMemtable(t, "hot", hotEntries, hotValSize, 0)
	inputs = append(inputs, OrderedRootPublishInput{
		Iter:          hotV0.NewIterator(nil, nil),
		StoragePolicy: OrderedRootStoragePagerLeaves,
	})
	if _, _, err := d.PublishOrderedRootGroupWithSystemBuilder(inputs, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		kv := make([]any, 0, len(rootIDs)*2)
		for i := 0; i < staticCollections; i++ {
			kv = append(kv, string(staticDescKeys[i]), encodeCollectionRootDescriptorRootID(rootIDs[i]))
		}
		kv = append(kv, string(hotDescKey), encodeCollectionRootDescriptorRootID(rootIDs[staticCollections]))
		return mustFrozenRawMemtable(t, kv...).NewIterator(nil, nil), nil
	}); err != nil {
		t.Fatalf("initial publish: %v", err)
	}

	stop := make(chan struct{})
	var latestVersion atomic.Int64
	var writeErr atomic.Value
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for v := 1; ; v++ {
			select {
			case <-stop:
				return
			default:
			}
			hotNext := buildOrderedCollectionMemtable(t, "hot", hotEntries, hotValSize, v)
			// Read current static root IDs under the current snapshot so they
			// stay pinned across vacuum index-generation swaps.
			_, _, err := d.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{{
				Iter:          hotNext.NewIterator(nil, nil),
				StoragePolicy: OrderedRootStoragePagerLeaves,
			}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
				curPager := d.idx.Load().pager
				curSys := d.state.Load().SystemRootPageID
				kv := make([]any, 0, (staticCollections+1)*2)
				for i := 0; i < staticCollections; i++ {
					val, getErr := tree.New(curPager, d.valueLogManager, curSys).Get(staticDescKeys[i])
					if getErr != nil {
						return nil, getErr
					}
					kv = append(kv, string(staticDescKeys[i]), append([]byte(nil), val...))
				}
				kv = append(kv, string(hotDescKey), encodeCollectionRootDescriptorRootID(rootIDs[0]))
				return mustFrozenRawMemtable(t, kv...).NewIterator(nil, nil), nil
			})
			if err != nil {
				writeErr.Store(err)
				return
			}
			latestVersion.Store(int64(v))
			time.Sleep(2 * time.Millisecond)
		}
	}()

	completed := 0
	for attempts := 0; attempts < 12 && completed < 3; attempts++ {
		if err := d.VacuumIndexOnline(context.Background()); err != nil {
			if errors.Is(err, ErrRecoverableRootSetStale) || errors.Is(err, ErrVacuumConcurrentMutation) {
				continue
			}
			close(stop)
			wg.Wait()
			t.Fatalf("VacuumIndexOnline attempt %d: %v", attempts, err)
		}
		completed++
	}
	close(stop)
	wg.Wait()
	if completed < 3 {
		t.Fatalf("expected 3 completed VacuumIndexOnline cycles under concurrent writes, got %d", completed)
	}
	if errVal := writeErr.Load(); errVal != nil {
		t.Fatalf("concurrent writer failed: %v", errVal.(error))
	}

	p := d.idx.Load().pager
	sysRoot := d.state.Load().SystemRootPageID
	for i := 0; i < staticCollections; i++ {
		rootID := readCollectionRootIDFromSystemRoot(t, p, d.valueLogManager, sysRoot, staticDescKeys[i])
		verifyCollectionRootContents(t, p, d.valueLogManager, rootID, fmt.Sprintf("static-%d", i), staticEntries, staticValSize, 0)
	}
	finalHot := readCollectionRootIDFromSystemRoot(t, p, d.valueLogManager, sysRoot, hotDescKey)
	verifyCollectionRootContents(t, p, d.valueLogManager, finalHot, "hot", hotEntries, hotValSize, int(latestVersion.Load()))
}
