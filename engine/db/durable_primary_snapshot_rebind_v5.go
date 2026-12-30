package db

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"treedb.dev/internal/retainedalloc"
	"unsafe"

	"treedb.dev/engine/page"
	"treedb.dev/internal/atomicfile"
	"treedb.dev/internal/crypto"
	"treedb.dev/internal/pager"
	"treedb.dev/internal/primaryarena"
	"treedb.dev/internal/rootpublication"
)

// Restore owns an unpublished extracted directory. Both index files are edited
// privately, flushed and validated before installation. No live DB may use this
// operation. A process crash between the two renames leaves a fail-closed staged
// directory; the snapshot installer never publishes it without successful rebind.
func rebindDurablePrimarySnapshotLayoutV5(ctx context.Context, rebindDir snapshotRebindDir, sideRoot string, remotePaths map[string]struct{}, fc *crypto.FrameCipher, privateStage bool, charge func(int64) error) error {
	dir := rebindDir.dir
	if err := rebindDir.rejectWALInBoundMode(); err != nil {
		return err
	}
	names := [2]string{indexFileName, primaryIndexFileName}
	var copies [2]string
	var copyFiles [2]*os.File
	var sizes [2]int64
	defer func() {
		for i, f := range copyFiles {
			if f != nil {
				_ = f.Close()
				copyFiles[i] = nil
			}
		}
		for _, name := range copies {
			if name != "" {
				_ = rebindDir.remove(name)
			}
		}
	}()
	for i, name := range names {
		copyName, copyFile, size, err := copyPrimarySnapshotIndexV5(ctx, rebindDir, name, charge)
		if err != nil {
			return err
		}
		copies[i], copyFiles[i], sizes[i] = copyName, copyFile, size
	}
	if err := rebindDir.verifyIdentity(); err != nil {
		return err
	}
	oldStoreID, newStoreID, err := rebindDurablePrimarySnapshotFilesV5(ctx, rebindDir, sideRoot, copies[0], copies[1], copyFiles[0], copyFiles[1], remotePaths)
	if err != nil {
		return err
	}
	if err := rebindDir.verifyIdentity(); err != nil {
		return err
	}
	var retainedWALs []snapshotRetainedWAL
	if rebindDir.root != nil {
		if err := rebindDir.rejectWALInBoundMode(); err != nil {
			return err
		}
	} else {
		retainedWALs, err = validateSnapshotRetainedWALStoreIDs(dir, oldStoreID, fc)
		if err != nil {
			return err
		}
	}
	for i, file := range copyFiles {
		stat, err := file.Stat()
		if err == nil && stat.Size() < sizes[i] {
			err = errors.New("treedb: rebound primary snapshot unexpectedly shrank")
		}
		if err == nil {
			err = file.Truncate(sizes[i])
		}
		if err == nil {
			err = rootpublication.SyncStableFile(file)
		}
		copyFiles[i] = nil
		if err = errors.Join(err, file.Close()); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Keep rollback custody of both original index files and format.json until
	// installation, retained WAL StoreID rotation, and format.json update all
	// succeed. This is rollback custody, not a third recovery namespace or a
	// live publication path.
	formatName := filepath.Base(formatConfigPath(dir))
	formatBackup, err := createOptionalSnapshotRollbackBackup(rebindDir, ".primary-rebind-format-original-*", formatName, privateStage, true, charge)
	if err != nil {
		return err
	}
	defer func() {
		if formatBackup != nil {
			_ = formatBackup.discard()
		}
	}()
	backup0, err := createSnapshotRollbackBackup(rebindDir, ".primary-rebind-index-original-*", names[0], privateStage, false, charge)
	if err != nil {
		return err
	}
	defer func() {
		if backup0 != nil {
			_ = backup0.discard()
		}
	}()
	backup1, err := createSnapshotRollbackBackup(rebindDir, ".primary-rebind-original-*", names[1], privateStage, false, charge)
	if err != nil {
		var cleanupErr error
		if backup0.moved {
			cleanupErr = backup0.restore()
		} else {
			cleanupErr = backup0.discard()
		}
		backup0 = nil
		return errors.Join(err, cleanupErr)
	}
	defer func() {
		if backup1 != nil {
			_ = backup1.discard()
		}
	}()
	if err = rebindDir.rename(copies[1], names[1]); err != nil {
		var rbErr error
		if backup1.moved {
			rbErr = errors.Join(rbErr, backup1.restore())
			backup1 = nil
		}
		if backup0.moved {
			rbErr = errors.Join(rbErr, backup0.restore())
			backup0 = nil
		}
		return errors.Join(err, rbErr)
	}
	copies[1] = ""
	if err = rebindDir.rename(copies[0], names[0]); err != nil {
		var rb0Err error
		if backup0.moved {
			rb0Err = backup0.restore()
			backup0 = nil
		}
		rollback := errors.Join(backup1.restore(), rb0Err)
		backup1 = nil
		return errors.Join(err, rollback, rebindDir.syncNamespace())
	}
	copies[0] = ""
	reboundWALs, walErr := applySnapshotRetainedWALStoreIDs(retainedWALs, newStoreID, fc)
	if walErr != nil {
		rollback := errors.Join(
			rollbackSnapshotRetainedWALStoreIDs(reboundWALs),
			backup1.restore(),
			backup0.restore(),
			rebindDir.syncNamespace(),
		)
		backup0, backup1 = nil, nil
		return errors.Join(walErr, rollback)
	}
	if newStoreID != 0 {
		if committed, err := rebindDir.updateFormatConfigStoreID(newStoreID, charge); err != nil {
			var formatRollbackErr error
			if formatBackup != nil && (committed || atomicfile.ReplacementMayHaveCommitted(err)) {
				formatRollbackErr = formatBackup.restore()
				formatBackup = nil
			}
			rollback := errors.Join(
				formatRollbackErr,
				rollbackSnapshotRetainedWALStoreIDs(reboundWALs),
				backup1.restore(),
				backup0.restore(),
				rebindDir.syncNamespace(),
			)
			backup0, backup1 = nil, nil
			return errors.Join(fmt.Errorf("treedb: update rebound primary snapshot format store_id: %w", err), rollback)
		}
	}
	var removeFormatBackupErr error
	if formatBackup != nil {
		removeFormatBackupErr = formatBackup.discard()
		formatBackup = nil
	}
	if err = errors.Join(backup1.discard(), backup0.discard(), removeFormatBackupErr); err != nil {
		backup0, backup1 = nil, nil
		return err
	}
	backup0, backup1 = nil, nil
	if err := rebindDir.syncNamespace(); err != nil {
		return err
	}
	return rebindDir.verifyIdentity()
}

func syncPrimarySnapshotNamespaceV5(dir string) error {
	parent, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(snapshotRebindSyncNamespaceFn(parent), parent.Close())
}

var (
	copyPrimarySnapshotIndexV5CloseSourceFn = func(f *os.File) error { return f.Close() }
	openOwnedSnapshotRebindPagerFn          = pager.OpenOwnedFileWithOptions
)

func copyPrimarySnapshotIndexV5(ctx context.Context, rebindDir snapshotRebindDir, srcName string, charge func(int64) error) (name string, target *os.File, size int64, result error) {
	source, err := rebindDir.open(srcName)
	if err != nil {
		return "", nil, 0, err
	}
	defer func() {
		if source != nil {
			result = errors.Join(result, copyPrimarySnapshotIndexV5CloseSourceFn(source))
			source = nil
		}
		if result != nil {
			if target != nil {
				result = errors.Join(result, target.Close())
				target = nil
			}
			if name != "" {
				_ = rebindDir.remove(name)
				name = ""
			}
			size = 0
		}
	}()
	stat, err := source.Stat()
	if err != nil {
		return "", nil, 0, err
	}
	if !stat.Mode().IsRegular() {
		return "", nil, 0, fmt.Errorf("treedb: primary snapshot source %q is not a regular file", srcName)
	}
	if stat.Size() <= 0 || stat.Size()%page.PageSize != 0 {
		return "", nil, 0, rootpublication.ErrDurableRootRecordFormat
	}
	if charge != nil {
		if err := charge(stat.Size()); err != nil {
			return "", nil, 0, err
		}
	}
	copyName, copyFile, err := rebindDir.createTemp(".primary-root-rebind-*", stat.Mode().Perm())
	if err != nil {
		return "", nil, 0, err
	}
	name, target, size = copyName, copyFile, stat.Size()
	var buffer [64 * 1024]byte
	lr := io.LimitReader(source, size)
	var copied int64
	for {
		if err = ctx.Err(); err != nil {
			return name, target, size, err
		}
		n, rErr := lr.Read(buffer[:])
		if n > 0 {
			written, wErr := target.Write(buffer[:n])
			if wErr != nil {
				return name, target, size, wErr
			}
			if written != n {
				return name, target, size, io.ErrShortWrite
			}
			copied += int64(written)
		}
		if rErr == io.EOF {
			break
		}
		if rErr != nil {
			return name, target, size, rErr
		}
	}
	if copied != size {
		return name, target, size, fmt.Errorf("treedb: primary snapshot source %q size changed during copy (copied %d of %d bytes)", srcName, copied, size)
	}
	postStat, err := source.Stat()
	if err != nil {
		return name, target, size, err
	}
	if postStat.Size() != size {
		return name, target, size, fmt.Errorf("treedb: primary snapshot source %q size changed during copy (%d -> %d)", srcName, size, postStat.Size())
	}
	return name, target, size, rootpublication.SyncStableFile(target)
}

type primarySnapshotBankStoreV5 struct{ local *snapshotIndexPageStoreV1 }

func (s primarySnapshotBankStoreV5) ReadPage(id uint64) ([]byte, error) {
	return (primaryBankPageSource{local: s.local, extent: s.local.pageCount}).ReadPage(id)
}
func (s primarySnapshotBankStoreV5) WritePage(id uint64, image []byte) error {
	if !primaryarena.IsPage(id) || primaryarena.Local(id) < 2 {
		return rootpublication.ErrDurableRootRecordFormat
	}
	return s.local.WritePage(primaryarena.Local(id), image)
}

// Private extraction owns the arena mapping for this whole validation scope.
func primaryDependencyStructureValidatorWithMetadataV5(ctx context.Context, a *primaryarena.Arena) durablePrimaryDirectoryValidatorV5 {
	return func(v rootpublication.DurablePrimaryRootRecordV5) (*rootpublication.StableResourceSet, error) {
		d, e := rootpublication.NewOwnedLocalPrimaryDependencyDirectoryV5(a.Pager(), v.Record.Directory, v.Primary.ArenaHighWater, a.MetadataOwner(), func() (bool, error) { return true, nil })
		if e != nil {
			return nil, e
		}
		defer d.Release()
		return nil, d.ValidateWithMetadataV2(a.MetadataOwner(), ctx.Err)
	}
}

type primaryRebindRecordV5 struct {
	id     uint64
	value  rootpublication.DurablePrimaryRootRecordV5
	digest [32]byte
}
type primaryRebindScratchV5 struct {
	records  [4]primaryRebindRecordV5
	count    int
	operands primaryRebindScratchV6
	images   [4][]byte
}

func (s *primaryRebindScratchV5) insert(id uint64, v rootpublication.DurablePrimaryRootRecordV5) error {
	for i := 0; i < s.count; i++ {
		if s.records[i].id == id {
			if s.records[i].value != v {
				return rootpublication.ErrDurableRootRecordFormat
			}
			return nil
		}
	}
	if s.count == len(s.records) {
		return rootpublication.ErrDurableRootRecordFormat
	}
	s.records[s.count] = primaryRebindRecordV5{id: id, value: v}
	s.count++
	return nil
}
func (s *primaryRebindScratchV5) digest(id uint64) ([32]byte, bool) {
	for i := 0; i < s.count; i++ {
		if s.records[i].id == id {
			return s.records[i].digest, s.records[i].digest != ([32]byte{})
		}
	}
	return [32]byte{}, false
}
func rebindDurablePrimarySnapshotFilesV5(ctx context.Context, rebindDir snapshotRebindDir, sideRoot, dataName, bankName string, dataFile, bankFile *os.File, remotePaths map[string]struct{}) (oldStoreID uint64, newStoreID uint64, resultErr error) {
	dir := rebindDir.dir
	dataPath := rebindDir.path(dataName)
	bankPath := rebindDir.path(bankName)
	dataStore, err := newSnapshotIndexPageStoreV1(dataFile)
	if err != nil {
		return 0, 0, err
	}
	bankStore, err := newSnapshotIndexPageStoreV1(bankFile)
	if err != nil {
		return 0, 0, err
	}
	dataStore.ctx, bankStore.ctx = ctx, ctx
	dataPagerFile, err := rebindDir.openRW(dataName)
	if err != nil {
		return 0, 0, err
	}
	dataPager, err := openOwnedSnapshotRebindPagerFn(dataPagerFile, dataPath, 64<<20, pager.OpenOptions{})
	if err != nil {
		if dataPager != nil {
			return 0, 0, errors.Join(err, dataPager.Close())
		}
		return 0, 0, err
	}
	bankArenaFile, err := rebindDir.openRW(bankName)
	if err != nil {
		return 0, 0, errors.Join(err, dataPager.Close())
	}
	arena, err := primaryarena.OpenExistingOwnedFile(bankArenaFile, bankPath, false)
	if err != nil {
		if arena != nil {
			return 0, 0, errors.Join(err, arena.Close(), dataPager.Close())
		}
		return 0, 0, errors.Join(err, dataPager.Close())
	}
	closeWith := func(err error) (uint64, uint64, error) {
		return 0, 0, errors.Join(err, dataPager.Close(), arena.Close())
	}
	if err = arena.SetOwnedMetadataDecoder(rootpublication.PrimaryBankMetadataEdgesV5, rootpublication.PrimaryBankMetadataEdgesOwnedV5); err != nil {
		return closeWith(err)
	}
	if err = dataPager.AttachPrimaryBankPager(arena.Pager()); err != nil {
		return closeWith(err)
	}
	if arena.CapsuleFormatV6() {
		oldSID, sid, capsuleErr := rebindPrimaryCapsuleSnapshotV6(ctx, rebindDir, sideRoot, dataPager, arena, dataStore, bankStore, dataFile, bankFile, remotePaths)
		if closeErr := errors.Join(capsuleErr, dataPager.Close(), arena.Close()); closeErr != nil {
			return 0, 0, closeErr
		}
		return oldSID, sid, nil
	}
	validate := primaryDependencyStructureValidatorWithMetadataV5(ctx, arena)
	selected, err := selectDurablePrimaryRootWithMetadataV5(dataStore, bankStore, dataStore.pageCount, bankStore.pageCount, arena.UUID(), nil, validate, arena.MetadataOwner())
	if err != nil {
		return closeWith(fmt.Errorf("treedb: select primary snapshot for rebind: %w", err))
	}
	oldStoreID = selected.Record.StoreID
	if oldStoreID == 0 {
		if persisted, ok, err := rebindDir.loadPersistedStoreID(); err == nil && ok {
			oldStoreID = persisted
		}
	}
	newStoreID, err = rootpublication.MintStoreID(oldStoreID)
	if err != nil {
		return closeWith(err)
	}
	charge := retainedalloc.AllocationCharge(uint64(unsafe.Sizeof(primaryRebindScratchV5{}))) + 4*retainedalloc.AllocationCharge(page.PageSize)
	if err = arena.MetadataOwner().AddPending(charge); err != nil {
		return closeWith(err)
	}
	scratch := new(primaryRebindScratchV5)
	defer func() { *scratch = primaryRebindScratchV5{}; arena.MetadataOwner().RemovePending(charge) }()
	for slot := 0; slot < 2; slot++ {
		if selected.SlotCommits[slot] == 0 {
			continue
		}
		r := selected.SlotRecords[slot]
		if err = scratch.insert(selected.SlotMetas[slot].RootRecordPageID, rootpublication.DurablePrimaryRootRecordV5{Record: r, Primary: selected.SlotPrimary[slot]}); err != nil {
			return closeWith(err)
		}
		if r.ParentRecordPageID != 0 {
			if err = scratch.insert(r.ParentRecordPageID, selected.ParentRecords[slot]); err != nil {
				return closeWith(err)
			}
		}
	}
	sort.Slice(scratch.records[:scratch.count], func(i, j int) bool {
		return scratch.records[i].value.Record.CommitSeq < scratch.records[j].value.Record.CommitSeq
	})
	writer := primarySnapshotBankStoreV5{local: bankStore}
	for i := 0; i < scratch.count; i++ {
		id := scratch.records[i].id
		if err = ctx.Err(); err != nil {
			return closeWith(err)
		}
		v := scratch.records[i].value
		r := &v.Record
		if err = rebindPrimarySnapshotOperand(ctx, dir, sideRoot, dataPager, writer, &v, &scratch.operands, arena.MetadataOwner(), 2, remotePaths); err != nil {
			return closeWith(err)
		}
		if digest, ok := scratch.digest(r.ParentRecordPageID); ok {
			r.ParentRecordDigest = digest
		}
		r.StoreID = newStoreID
		image := make([]byte, page.PageSize) // within the admitted four-image backing
		scratch.images[i] = image
		digest, err := v.EncodePageInto(image, id)
		if err != nil {
			return closeWith(err)
		}
		if err = writer.WritePage(id, image); err != nil {
			return closeWith(err)
		}
		scratch.records[i].digest = digest
	}
	if err = arena.Pager().Sync(); err != nil {
		return closeWith(err)
	}
	if err = dataPager.Sync(); err != nil {
		return closeWith(err)
	}
	for slot := uint64(0); slot < 2; slot++ {
		if selected.SlotCommits[slot] == 0 {
			continue
		}
		meta := selected.SlotMetas[slot]
		digest, ok := scratch.digest(meta.RootRecordPageID)
		if !ok {
			return closeWith(rootpublication.ErrDurableRootRecordFormat)
		}
		meta.RootRecordDigest = digest
		_, err = executeDurableRootStorageTransactionV1(durableRootStorageTransactionV1{
			syncIndex: func() error {
				return errors.Join(rootpublication.SyncStableFile(bankFile), rootpublication.SyncStableFile(dataFile))
			},
			sink: dataStore, target: slot, meta: meta, syncMeta: func() error { return rootpublication.SyncStableFile(dataFile) }, dir: dir, indexPath: dataPath,
		})
		if err != nil {
			return closeWith(err)
		}
	}
	rebound, err := selectDurablePrimaryRootWithMetadataV5(dataStore, bankStore, dataStore.pageCount, bankStore.pageCount, arena.UUID(), nil, validate, arena.MetadataOwner())
	if err != nil {
		return closeWith(fmt.Errorf("treedb: validate rebound primary snapshot: %w", err))
	}
	for slot := 0; slot < 2; slot++ {
		if rebound.SlotCommits[slot] != selected.SlotCommits[slot] {
			return closeWith(errors.New("treedb: primary snapshot rebind lost independent slot"))
		}
	}
	if closeErr := errors.Join(dataPager.Close(), arena.Close()); closeErr != nil {
		return 0, 0, closeErr
	}
	return oldStoreID, newStoreID, nil
}
