package db

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/engine/page"
	"treedb.dev/internal/valuelog"
)

func vacuumPreserveTwigsDirTotalBytes(t *testing.T, dir string) int64 {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return 0
		}
		t.Fatalf("ReadDir(%s): %v", dir, err)
	}
	var total int64
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			t.Fatalf("Info(%s): %v", entry.Name(), err)
		}
		total += info.Size()
	}
	return total
}

func vacuumPreserveTwigsVerifyModel(t *testing.T, dbInst *DB, want map[string][]byte) {
	t.Helper()
	keys := make([]string, 0, len(want))
	for k, wantV := range want {
		keys = append(keys, k)
		gotV, err := dbInst.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%q): %v", k, err)
		}
		if !bytes.Equal(gotV, wantV) {
			t.Fatalf("Get(%q) mismatch: got len=%d want len=%d", k, len(gotV), len(wantV))
		}
	}
	sort.Strings(keys)

	it, err := dbInst.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("Iterator: %v", err)
	}
	idx := 0
	for it.Valid() {
		if idx >= len(keys) {
			t.Fatalf("Iterator yielded extra key %q", string(it.Key()))
		}
		if gotK := string(it.Key()); gotK != keys[idx] {
			t.Fatalf("Iterator key[%d]=%q want %q", idx, gotK, keys[idx])
		}
		if !bytes.Equal(it.Value(), want[keys[idx]]) {
			t.Fatalf("Iterator(%q) value mismatch", keys[idx])
		}
		idx++
		it.Next()
	}
	if err := it.Error(); err != nil {
		t.Fatalf("Iterator error: %v", err)
	}
	if err := it.Close(); err != nil {
		t.Fatalf("Iterator.Close: %v", err)
	}
	if idx != len(keys) {
		t.Fatalf("Iterator count=%d want %d", idx, len(keys))
	}

	rit, err := dbInst.ReverseIterator(nil, nil)
	if err != nil {
		t.Fatalf("ReverseIterator: %v", err)
	}
	ridx := len(keys) - 1
	for rit.Valid() {
		if ridx < 0 {
			t.Fatalf("ReverseIterator yielded extra key %q", string(rit.Key()))
		}
		if gotK := string(rit.Key()); gotK != keys[ridx] {
			t.Fatalf("ReverseIterator key[%d]=%q want %q", ridx, gotK, keys[ridx])
		}
		if !bytes.Equal(rit.Value(), want[keys[ridx]]) {
			t.Fatalf("ReverseIterator(%q) value mismatch", keys[ridx])
		}
		ridx--
		rit.Next()
	}
	if err := rit.Error(); err != nil {
		t.Fatalf("ReverseIterator error: %v", err)
	}
	if err := rit.Close(); err != nil {
		t.Fatalf("ReverseIterator.Close: %v", err)
	}
	if ridx != -1 {
		t.Fatalf("ReverseIterator remaining=%d want 0", ridx+1)
	}
}

func openBloatedDirtyTwigDB(t *testing.T, bloatIndex bool) (string, Options, *DB, *rewriteWriter, map[string][]byte) {
	return openBloatedDirtyTwigDBWithDelay(t, bloatIndex, 0)
}

func openBloatedDirtyTwigDBWithDelay(t *testing.T, bloatIndex bool, fixedDelay time.Duration) (string, Options, *DB, *rewriteWriter, map[string][]byte) {
	t.Helper()
	dir := t.TempDir()
	opts := Options{
		Dir:                            dir,
		ChunkSize:                      defaultChunkSize,
		IndexOuterLeavesInValueLog:     true,
		IndexInternalPrefixCompression: true,
		IndexInternalCompactChildRefs:  true,
		LeafPrefixCompression:          true,
		IndexColumnarLeaves:            true,
		rootPublicationFixedDelay:      fixedDelay,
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

	// Bulk-load inline keys (V=128B) to build height-1 twigs with >= 16 leaves.
	const baseN = 2400
	model := make(map[string][]byte, baseN)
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
	if err := b0.Close(); err != nil {
		t.Fatalf("b0.Close: %v", err)
	}

	if bloatIndex {
		// Pin an old snapshot while churning temporary keys across many commits
		// so COW internal pages cannot be reused and index.db grows across
		// multiple chunks, then release the snapshot to expose reclaimable
		// freelist bloat.
		pin := d.AcquireSnapshot()
		const bloatRounds = 24
		const keysPerRound = 200
		for r := 0; r < bloatRounds; r++ {
			b := d.NewBatch()
			for j := 0; j < keysPerRound; j++ {
				k := fmt.Sprintf("zz-bloat:%04d:%06d", r, j)
				v := append([]byte(fmt.Sprintf("blt%02d:%06d:", r, j)), valPad...)
				if err := b.Set([]byte(k), v); err != nil {
					t.Fatalf("bloat Set: %v", err)
				}
			}
			if err := b.Write(); err != nil {
				t.Fatalf("bloat Write round %d: %v", r, err)
			}
			_ = b.Close()
		}
		for r := 0; r < bloatRounds; r++ {
			b := d.NewBatch()
			for j := 0; j < keysPerRound; j++ {
				k := fmt.Sprintf("zz-bloat:%04d:%06d", r, j)
				if err := b.Delete([]byte(k)); err != nil {
					t.Fatalf("bloat Delete: %v", err)
				}
			}
			if err := b.Write(); err != nil {
				t.Fatalf("bloat Delete Write round %d: %v", r, err)
			}
			_ = b.Close()
		}
		if err := pin.Close(); err != nil {
			t.Fatalf("pin.Close: %v", err)
		}
	}

	// Apply sparse overwrite/delete batches to activate Twig-Log sidecars.
	for round := 1; round <= 4; round++ {
		b := d.NewBatch()
		for j := 0; j < 25; j++ {
			idx := (j*71 + round*5) % baseN
			k := fmt.Sprintf("user:%08d", idx*2)
			if j%9 == 0 {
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
			t.Fatalf("sparse round %d Write: %v", round, err)
		}
		_ = b.Close()
	}

	dirty, err := d.hasAnyDirtyTwigFast()
	if err != nil || !dirty {
		t.Fatalf("expected dirty twigs before vacuum, got dirty=%v err=%v", dirty, err)
	}
	return dir, opts, d, leafLog, model
}

func TestVacuumPreserveTwigs_QuiescedShrinksZeroLeafVlogWritesAndReopenParity(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}

	dir, opts, d, leafLog, model := openBloatedDirtyTwigDB(t, true)
	defer func() {
		if leafLog != nil {
			if d != nil {
				d.SetLeafPageLog(nil)
			}
			_ = leafLog.Close()
		}
		if d != nil {
			_ = d.Close()
		}
	}()

	if err := leafLog.Flush(); err != nil {
		t.Fatalf("leafLog.Flush before vacuum: %v", err)
	}

	indexPath := filepath.Join(dir, "index.db")
	beforeInfo, err := os.Stat(indexPath)
	if err != nil {
		t.Fatalf("stat index.db before: %v", err)
	}
	beforePages := d.idx.Load().pager.PageCount()
	beforeLeafVlogBytes := vacuumPreserveTwigsDirTotalBytes(t, LeafLogDirPath(dir))
	if beforeInfo.Size() <= defaultChunkSize {
		t.Fatalf("expected bloated index.db > %d bytes before vacuum, got %d (pages=%d)", defaultChunkSize, beforeInfo.Size(), beforePages)
	}

	if err := d.VacuumIndexOnlinePreserveTwigs(context.Background()); err != nil {
		t.Fatalf("VacuumIndexOnlinePreserveTwigs: %v", err)
	}
	if err := leafLog.Flush(); err != nil {
		t.Fatalf("leafLog.Flush after vacuum: %v", err)
	}

	afterInfo, err := os.Stat(indexPath)
	if err != nil {
		t.Fatalf("stat index.db after: %v", err)
	}
	afterPages := d.idx.Load().pager.PageCount()
	afterLeafVlogBytes := vacuumPreserveTwigsDirTotalBytes(t, LeafLogDirPath(dir))

	if afterPages >= beforePages {
		t.Fatalf("expected index pager page count to shrink: before=%d after=%d", beforePages, afterPages)
	}
	if afterInfo.Size() >= beforeInfo.Size() {
		t.Fatalf("expected index.db size to shrink: before=%d after=%d", beforeInfo.Size(), afterInfo.Size())
	}
	if afterLeafVlogBytes != beforeLeafVlogBytes {
		t.Fatalf("expected 0 leaf_vlog bytes written during quiesced preserve-twigs vacuum: before=%d after=%d delta=%d",
			beforeLeafVlogBytes, afterLeafVlogBytes, afterLeafVlogBytes-beforeLeafVlogBytes)
	}

	dirty, err := d.hasAnyDirtyTwigFast()
	if err != nil || !dirty {
		t.Fatalf("expected HasAnyDirtyTwig == true after VacuumIndexOnlinePreserveTwigs, got dirty=%v err=%v", dirty, err)
	}

	vacuumPreserveTwigsVerifyModel(t, d, model)

	// Calling VacuumIndexOnlinePreserveTwigs again on the same quiesced root
	// should hit the fast noop path with zero leaf_vlog writes and keep twigs dirty.
	if err := d.VacuumIndexOnlinePreserveTwigs(context.Background()); err != nil {
		t.Fatalf("second VacuumIndexOnlinePreserveTwigs: %v", err)
	}
	if afterSecond := vacuumPreserveTwigsDirTotalBytes(t, LeafLogDirPath(dir)); afterSecond != beforeLeafVlogBytes {
		t.Fatalf("expected 0 leaf_vlog bytes on second noop VacuumIndexOnlinePreserveTwigs: before=%d after=%d",
			beforeLeafVlogBytes, afterSecond)
	}

	// Close and reopen to verify persisted sidecars + 100% point/scan parity.
	d.SetLeafPageLog(nil)
	if err := leafLog.Close(); err != nil {
		t.Fatalf("leafLog.Close: %v", err)
	}
	leafLog = nil
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	d = nil

	d2, err := Open(opts)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer func() { _ = d2.Close() }()

	dirtyAfterReopen, err := d2.hasAnyDirtyTwigFast()
	if err != nil || !dirtyAfterReopen {
		t.Fatalf("expected HasAnyDirtyTwig == true after reopen, got dirty=%v err=%v", dirtyAfterReopen, err)
	}
	vacuumPreserveTwigsVerifyModel(t, d2, model)
}

func TestVacuumPreserveTwigs_FollowedByDrainOrCompactStorageFull(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}

	t.Run("DrainAllTwigDeltas", func(t *testing.T) {
		_, opts, d, leafLog, model := openBloatedDirtyTwigDB(t, true)
		defer func() {
			if leafLog != nil {
				if d != nil {
					d.SetLeafPageLog(nil)
				}
				_ = leafLog.Close()
			}
			if d != nil {
				_ = d.Close()
			}
		}()

		if err := d.VacuumIndexOnlinePreserveTwigs(context.Background()); err != nil {
			t.Fatalf("VacuumIndexOnlinePreserveTwigs: %v", err)
		}
		if dirty, err := d.hasAnyDirtyTwigFast(); err != nil || !dirty {
			t.Fatalf("expected dirty twigs after preserve vacuum, got dirty=%v err=%v", dirty, err)
		}

		if err := d.DrainAllTwigDeltas(context.Background()); err != nil {
			t.Fatalf("DrainAllTwigDeltas: %v", err)
		}
		if dirty, err := d.hasAnyDirtyTwigFast(); err != nil || dirty {
			t.Fatalf("expected HasAnyDirtyTwig == false after DrainAllTwigDeltas, got dirty=%v err=%v", dirty, err)
		}
		vacuumPreserveTwigsVerifyModel(t, d, model)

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

		d2, err := Open(opts)
		if err != nil {
			t.Fatalf("Reopen: %v", err)
		}
		defer func() { _ = d2.Close() }()
		if dirty, err := d2.hasAnyDirtyTwigFast(); err != nil || dirty {
			t.Fatalf("expected HasAnyDirtyTwig == false after reopen, got dirty=%v err=%v", dirty, err)
		}
		vacuumPreserveTwigsVerifyModel(t, d2, model)
	})

	t.Run("CompactStorageFull", func(t *testing.T) {
		_, opts, d, leafLog, model := openBloatedDirtyTwigDB(t, true)
		defer func() {
			if leafLog != nil {
				if d != nil {
					d.SetLeafPageLog(nil)
				}
				_ = leafLog.Close()
			}
			if d != nil {
				_ = d.Close()
			}
		}()

		if err := d.VacuumIndexOnlinePreserveTwigs(context.Background()); err != nil {
			t.Fatalf("VacuumIndexOnlinePreserveTwigs: %v", err)
		}
		if dirty, err := d.hasAnyDirtyTwigFast(); err != nil || !dirty {
			t.Fatalf("expected dirty twigs after preserve vacuum, got dirty=%v err=%v", dirty, err)
		}

		if err := leafLog.Flush(); err != nil {
			t.Fatalf("leafLog.Flush before CompactStorage: %v", err)
		}
		d.SetLeafPageLog(nil)
		if err := leafLog.Close(); err != nil {
			t.Fatalf("leafLog.Close before CompactStorage: %v", err)
		}
		leafLog = nil

		if noPackPromotion() {
			verifyRefusal := packRefusalWitness(t, d)
			_, err := d.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageFull})
			requirePackRefusal(t, err)
			verifyRefusal(d)
			return
		}
		if _, err := d.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageFull}); err != nil {
			t.Fatalf("CompactStorage(CompactStorageFull): %v", err)
		}
		if dirty, err := d.hasAnyDirtyTwigFast(); err != nil || dirty {
			t.Fatalf("expected HasAnyDirtyTwig == false after CompactStorageFull, got dirty=%v err=%v", dirty, err)
		}
		vacuumPreserveTwigsVerifyModel(t, d, model)

		if err := d.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		d = nil

		d2, err := Open(opts)
		if err != nil {
			t.Fatalf("Reopen: %v", err)
		}
		defer func() { _ = d2.Close() }()
		if dirty, err := d2.hasAnyDirtyTwigFast(); err != nil || dirty {
			t.Fatalf("expected HasAnyDirtyTwig == false after reopen, got dirty=%v err=%v", dirty, err)
		}
		vacuumPreserveTwigsVerifyModel(t, d2, model)
	})
}

func TestVacuumPreserveTwigs_ConcurrentMutationsNoRace(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}

	dir, opts, d, leafLog, model := openBloatedDirtyTwigDB(t, true)
	defer func() {
		if leafLog != nil {
			if d != nil {
				d.SetLeafPageLog(nil)
			}
			_ = leafLog.Close()
		}
		if d != nil {
			_ = d.Close()
		}
	}()

	// Pre-write several pointer-backed values to a value-log segment so a
	// concurrent writer can race SetPointer mutations against
	// VacuumIndexOnlinePreserveTwigs (exercising mixed Twig-Log sparse replay
	// and pointer-triggered twig drain under -race).
	const ptrOps = 24
	vlogID, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	vw, err := valuelog.NewWriter(valuelog.SegmentPath(ValueLogDirPath(dir), vlogID), vlogID)
	if err != nil {
		t.Fatalf("valuelog.NewWriter: %v", err)
	}
	ptrVals := make([][]byte, ptrOps)
	ptrs := make([]page.ValuePtr, ptrOps)
	for i := 0; i < ptrOps; i++ {
		val := bytes.Repeat([]byte{byte('A' + (i % 26))}, 1536)
		ptr, err := vw.Append(0, nil, uint64(i+1), val)
		if err != nil {
			_ = vw.Close()
			t.Fatalf("vw.Append(%d): %v", i, err)
		}
		ptrVals[i] = val
		ptrs[i] = ptr
	}
	if err := vw.Close(); err != nil {
		t.Fatalf("vw.Close: %v", err)
	}
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	var (
		modelMu sync.Mutex
		wg      sync.WaitGroup
		stop    atomic.Bool
		errCh   = make(chan error, 8)
	)
	recordErr := func(err error) {
		if err == nil {
			return
		}
		select {
		case errCh <- err:
		default:
		}
	}

	// Goroutine 1: sparse inline overwrites & deletes (keys 0..1199*2, disjoint
	// from pointer writer keys so final model is deterministic).
	wg.Add(1)
	go func() {
		defer wg.Done()
		pad := bytes.Repeat([]byte("S"), 110)
		for round := 0; round < 30; round++ {
			b := d.NewBatch()
			updates := make(map[string][]byte, 12)
			deletes := make([]string, 0, 2)
			for j := 0; j < 12; j++ {
				idx := (round*19 + j*53) % 1200
				k := fmt.Sprintf("user:%08d", idx*2)
				if j == 0 && round%3 == 0 {
					if err := b.Delete([]byte(k)); err != nil {
						_ = b.Close()
						recordErr(fmt.Errorf("sparse Delete: %w", err))
						return
					}
					deletes = append(deletes, k)
				} else {
					v := append([]byte(fmt.Sprintf("sp%02d:%08d:", round, idx)), pad...)
					if err := b.Set([]byte(k), v); err != nil {
						_ = b.Close()
						recordErr(fmt.Errorf("sparse Set: %w", err))
						return
					}
					updates[k] = v
				}
			}
			if err := b.Write(); err != nil {
				_ = b.Close()
				recordErr(fmt.Errorf("sparse Write round %d: %w", round, err))
				return
			}
			_ = b.Close()
			modelMu.Lock()
			for k, v := range updates {
				model[k] = v
			}
			for _, k := range deletes {
				delete(model, k)
			}
			modelMu.Unlock()
		}
	}()

	// Goroutine 2: pointer-bearing writes on disjoint key range (1200..2399*2).
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < ptrOps; i++ {
			idx := 1200 + (i*47)%1200
			k := fmt.Sprintf("user:%08d", idx*2)
			b := d.NewBatch().(*Batch)
			if err := b.SetPointer([]byte(k), ptrs[i]); err != nil {
				_ = b.Close()
				recordErr(fmt.Errorf("SetPointer(%d): %w", i, err))
				return
			}
			if err := b.Write(); err != nil {
				_ = b.Close()
				recordErr(fmt.Errorf("SetPointer Write(%d): %w", i, err))
				return
			}
			_ = b.Close()
			modelMu.Lock()
			model[k] = ptrVals[i]
			modelMu.Unlock()
		}
	}()

	// Goroutine 3: concurrent point reads and scans.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for !stop.Load() {
			for j := 0; j < 20; j++ {
				k := fmt.Sprintf("user:%08d", ((j*97)%2400)*2)
				if _, err := d.Get([]byte(k)); err != nil {
					recordErr(fmt.Errorf("concurrent Get(%q): %w", k, err))
					return
				}
			}
			it, err := d.Iterator([]byte("user:00000100"), []byte("user:00000400"))
			if err != nil {
				recordErr(fmt.Errorf("concurrent Iterator: %w", err))
				return
			}
			for it.Valid() {
				it.Next()
			}
			if err := it.Error(); err != nil {
				_ = it.Close()
				recordErr(fmt.Errorf("concurrent Iterator.Error: %w", err))
				return
			}
			_ = it.Close()
		}
	}()

	// Run multiple VacuumIndexOnlinePreserveTwigs passes while writers race.
	for pass := 0; pass < 3; pass++ {
		if err := d.VacuumIndexOnlinePreserveTwigs(context.Background()); err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("VacuumIndexOnlinePreserveTwigs pass %d: %v", pass, err)
		}
	}

	stop.Store(true)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent goroutine error: %v", err)
	}

	vacuumPreserveTwigsVerifyModel(t, d, model)

	// Reopen and verify full parity.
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

	d2, err := Open(opts)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer func() { _ = d2.Close() }()
	vacuumPreserveTwigsVerifyModel(t, d2, model)
}

func TestVacuumPreserveTwigs_ExplicitVacuumIndexOnlineStillDrainsDirtyTwigs(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}

	t.Run("DirectExplicitVacuum", func(t *testing.T) {
		_, opts, d, leafLog, model := openBloatedDirtyTwigDB(t, false)
		defer func() {
			if leafLog != nil {
				if d != nil {
					d.SetLeafPageLog(nil)
				}
				_ = leafLog.Close()
			}
			if d != nil {
				_ = d.Close()
			}
		}()

		if err := d.VacuumIndexOnline(context.Background()); err != nil {
			t.Fatalf("VacuumIndexOnline: %v", err)
		}
		if dirty, err := d.hasAnyDirtyTwigFast(); err != nil || dirty {
			t.Fatalf("expected explicit VacuumIndexOnline to drain dirty twigs, got dirty=%v err=%v", dirty, err)
		}
		vacuumPreserveTwigsVerifyModel(t, d, model)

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

		d2, err := Open(opts)
		if err != nil {
			t.Fatalf("Reopen: %v", err)
		}
		defer func() { _ = d2.Close() }()
		if dirty, err := d2.hasAnyDirtyTwigFast(); err != nil || dirty {
			t.Fatalf("expected HasAnyDirtyTwig == false after reopen, got dirty=%v err=%v", dirty, err)
		}
		vacuumPreserveTwigsVerifyModel(t, d2, model)
	})

	t.Run("ExplicitVacuumImmediatelyAfterPreserveTwigsStillDrains", func(t *testing.T) {
		_, _, d, leafLog, model := openBloatedDirtyTwigDB(t, true)
		defer func() {
			if leafLog != nil {
				d.SetLeafPageLog(nil)
				_ = leafLog.Close()
			}
			_ = d.Close()
		}()

		if err := d.VacuumIndexOnlinePreserveTwigs(context.Background()); err != nil {
			t.Fatalf("VacuumIndexOnlinePreserveTwigs: %v", err)
		}
		if dirty, err := d.hasAnyDirtyTwigFast(); err != nil || !dirty {
			t.Fatalf("expected dirty twigs preserved, got dirty=%v err=%v", dirty, err)
		}

		// With zero intervening writes, explicit VacuumIndexOnline must NOT
		// noop-skip on lastVacuumedRoot; it must drain all dirty twigs.
		if err := d.VacuumIndexOnline(context.Background()); err != nil {
			t.Fatalf("VacuumIndexOnline after VacuumIndexOnlinePreserveTwigs: %v", err)
		}
		if dirty, err := d.hasAnyDirtyTwigFast(); err != nil || dirty {
			t.Fatalf("expected explicit VacuumIndexOnline to drain preserved dirty twigs, got dirty=%v err=%v", dirty, err)
		}
		vacuumPreserveTwigsVerifyModel(t, d, model)
	})
}

func TestVacuumPreserveTwigs_ExplicitVacuumReplayDoesNotReDirtyTwigs(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}

	_, _, d, leafLog, model := openBloatedDirtyTwigDB(t, false)
	defer func() {
		if leafLog != nil {
			d.SetLeafPageLog(nil)
			_ = leafLog.Close()
		}
		_ = d.Close()
	}()

	// Inject an eligible sparse inline overwrite batch AFTER pre-vacuum twig
	// drain and base rebuild, immediately before late catch-up / tail replay.
	// Explicit VacuumIndexOnline (skipTwigDrain=false) must keep Twig-Log
	// disabled on newZ during replay so the replayed batch lands directly in
	// canonical leaves instead of re-dirtying twigs before cutover.
	var injected atomic.Bool
	valPad := bytes.Repeat([]byte("R"), 112)
	d.vacuumPreflushHook = func() error {
		if !injected.CompareAndSwap(false, true) {
			return nil
		}
		b := d.NewBatch()
		for j := 0; j < 12; j++ {
			idx := (j*83 + 17) % 2400
			k := fmt.Sprintf("user:%08d", idx*2)
			v := append([]byte(fmt.Sprintf("rpl:%08d:", idx)), valPad...)
			if err := b.Set([]byte(k), v); err != nil {
				_ = b.Close()
				return err
			}
			model[k] = append([]byte(nil), v...)
		}
		err := b.Write()
		_ = b.Close()
		return err
	}
	defer func() { d.vacuumPreflushHook = nil }()

	if err := d.VacuumIndexOnline(context.Background()); err != nil {
		t.Fatalf("VacuumIndexOnline: %v", err)
	}
	if !injected.Load() {
		t.Fatalf("expected vacuumPreflushHook to inject replay batch")
	}
	if dirty, err := d.hasAnyDirtyTwigFast(); err != nil || dirty {
		t.Fatalf("expected explicit VacuumIndexOnline cutover root to remain clean after replaying sparse inline writes, got dirty=%v err=%v", dirty, err)
	}
	vacuumPreserveTwigsVerifyModel(t, d, model)

	// Confirm Twig-Log IS re-enabled on the cutover generation for subsequent
	// post-vacuum live sparse writes.
	bPost := d.NewBatch()
	for j := 0; j < 12; j++ {
		idx := (j*89 + 23) % 2400
		k := fmt.Sprintf("user:%08d", idx*2)
		v := append([]byte(fmt.Sprintf("pst:%08d:", idx)), valPad...)
		if err := bPost.Set([]byte(k), v); err != nil {
			t.Fatalf("post Set: %v", err)
		}
		model[k] = append([]byte(nil), v...)
	}
	if err := bPost.Write(); err != nil {
		t.Fatalf("post Write: %v", err)
	}
	_ = bPost.Close()

	if dirty, err := d.hasAnyDirtyTwigFast(); err != nil || !dirty {
		t.Fatalf("expected Twig-Log re-enabled after cutover for post-vacuum sparse writes, got dirty=%v err=%v", dirty, err)
	}
	vacuumPreserveTwigsVerifyModel(t, d, model)
}
