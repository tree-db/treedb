package db

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"

	"treedb.dev/engine/page"
	"treedb.dev/internal/atomicfile"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/crypto"
	"treedb.dev/internal/pager"
	"treedb.dev/internal/rootpublication"
)

// RebindDurableRootSnapshotV1 rewrites the two bounded durable-root manifests
// in an extracted snapshot so their physical identities name the extracted
// files, not the source replica's files. It is intentionally an explicit
// restore operation: ordinary Open continues to reject copied or recreated
// dependencies whose exact identities differ from the published manifests.
//
// Both independently recoverable slot generations are rebound in a stable
// sibling copy that is atomically installed only after its metas are durable.
// Their commit sequences, roots, allocator generations, and logical dependency
// frontiers remain unchanged. Dictionary and template namespace epochs are
// derived from restored parent handles, matching fresh destination authority.
func RebindDurableRootSnapshotV1(dir string) error {
	return RebindDurableRootSnapshotLayoutV1(dir, "")
}

// RebindDurableRootSnapshotLayoutV1 is the staged-layout variant used by
// snapshot restore before the extracted main and side-store trees receive
// their final names. sideRoot contains dictdb/ and templatedb/ when non-empty.
func RebindDurableRootSnapshotLayoutV1(dir, sideRoot string) error {
	return RebindDurableRootSnapshotLayoutWithContextV1(context.Background(), dir, sideRoot)
}

// RebindDurableRootSnapshotLayoutWithContextV1 cancels between bounded copy
// chunks, dependency records and index page operations. It mutates only a private
// sibling and preserves the original staged extent after closing its mappings.
func RebindDurableRootSnapshotLayoutWithContextV1(ctx context.Context, dir, sideRoot string) error {
	return RebindDurableRootSnapshotLayoutWithRemotePathsV1(ctx, dir, sideRoot, nil)
}

// RebindDurableRootSnapshotLayoutWithRemotePathsV1 behaves like
// RebindDurableRootSnapshotLayoutWithContextV1 except that value-log and
// outer-leaf-log entries whose canonical diagnostic path (e.g.
// "leaf_vlog/value-l255-000004.log" or "value_vlog/value-l0-000001.log") is
// present in remotePaths are left untouched instead of requiring local files on
// disk, for read-only opens that supply those segments via
// Options.ValueLog.RemoteSegments.
func RebindDurableRootSnapshotLayoutWithRemotePathsV1(ctx context.Context, dir, sideRoot string, remotePaths map[string]struct{}) error {
	return RebindDurableRootSnapshotLayoutWithEncryptionV1(ctx, dir, sideRoot, remotePaths, nil)
}

// RebindDurableRootSnapshotLayoutWithEncryptionV1 behaves like
// RebindDurableRootSnapshotLayoutWithRemotePathsV1 and additionally supplies
// ring so retained encrypted stream Command WAL segments can have their
// authenticated StoreID headers validated and rotated alongside the durable
// roots and format.json. When ring is nil, any retained encrypted stream WAL
// carrying an encrypted StoreID candidate fails closed before roots are
// installed.
// RebindDurableRootSnapshotPrivateStageV1 behaves like
// RebindDurableRootSnapshotLayoutWithRemotePathsV1 for an exclusively owned,
// disposable staging copy. When the staging filesystem rejects hard links
// (e.g. EOPNOTSUPP/ENOSYS/EXDEV/EPERM/EMLINK), rollback custody falls back to
// inode-preserving renames for index.db / index.db.primary and a file copy for
// format.json (which is read before atomic update). Never call this on a live
// store or a directory that must remain openable across mid-rebind crashes.
func RebindDurableRootSnapshotPrivateStageV1(ctx context.Context, dir string) error {
	return rebindDurableRootSnapshotLayoutWithOptionsV1(ctx, snapshotRebindDir{dir: dir}, "", nil, nil, true, nil)
}

// RebindDurableRootSnapshotPrivateStageWithBudgetV1 behaves like
// RebindDurableRootSnapshotPrivateStageV1 and invokes charge (when non-nil)
// with the exact byte count before writing each rebind copy, format.json
// rollback copy, or serialized replacement format.json.
func RebindDurableRootSnapshotPrivateStageWithBudgetV1(ctx context.Context, dir string, charge func(int64) error) error {
	return rebindDurableRootSnapshotLayoutWithOptionsV1(ctx, snapshotRebindDir{dir: dir}, "", nil, nil, true, charge)
}

// RebindDurableRootSnapshotPrivateStageBoundV1 behaves like
// RebindDurableRootSnapshotPrivateStageWithBudgetV1 while confining
// destination writes, backups, index installations, and format.json updates to
// root (and verifying both root and dir still refer to expectedInfo before
// mutating and before returning).
func RebindDurableRootSnapshotPrivateStageBoundV1(ctx context.Context, root *os.Root, dir string, expectedInfo os.FileInfo, charge func(int64) error) error {
	if root == nil {
		return errors.New("treedb: bound snapshot rebind requires non-nil root")
	}
	if expectedInfo == nil || !expectedInfo.IsDir() {
		return errors.New("treedb: bound snapshot rebind requires directory expectedInfo")
	}
	rootInfo, err := root.Stat(".")
	if err != nil {
		return fmt.Errorf("treedb: stat bound snapshot stage root %q: %w", dir, err)
	}
	if !rootInfo.IsDir() || !os.SameFile(rootInfo, expectedInfo) {
		return fmt.Errorf("treedb: bound snapshot stage root %q does not match expected directory", dir)
	}
	return rebindDurableRootSnapshotLayoutWithOptionsV1(ctx, snapshotRebindDir{
		dir:          dir,
		root:         root,
		expectedInfo: expectedInfo,
	}, "", nil, nil, true, charge)
}

func RebindDurableRootSnapshotLayoutWithEncryptionV1(ctx context.Context, dir, sideRoot string, remotePaths map[string]struct{}, ring crypto.KeyRing) error {
	return rebindDurableRootSnapshotLayoutWithOptionsV1(ctx, snapshotRebindDir{dir: dir}, sideRoot, remotePaths, ring, false, nil)
}

type snapshotRebindDir struct {
	dir          string
	root         *os.Root
	expectedInfo os.FileInfo
}

func (d snapshotRebindDir) verifyIdentity() error {
	if d.expectedInfo == nil {
		return nil
	}
	cur, err := os.Lstat(d.dir)
	if err != nil {
		return fmt.Errorf("treedb: verify snapshot stage directory %q: %w", d.dir, err)
	}
	if !cur.IsDir() || !os.SameFile(cur, d.expectedInfo) {
		return fmt.Errorf("treedb: snapshot stage directory %q changed during rebind", d.dir)
	}
	if d.root != nil {
		rootInfo, err := d.root.Stat(".")
		if err != nil {
			return fmt.Errorf("treedb: verify bound snapshot stage root %q: %w", d.dir, err)
		}
		if !rootInfo.IsDir() || !os.SameFile(rootInfo, d.expectedInfo) {
			return fmt.Errorf("treedb: bound snapshot stage root %q does not match expected directory", d.dir)
		}
	}
	return nil
}

func (d snapshotRebindDir) path(name string) string {
	return filepath.Join(d.dir, name)
}

func (d snapshotRebindDir) stat(name string) (os.FileInfo, error) {
	if d.root != nil {
		return d.root.Stat(name)
	}
	return os.Stat(d.path(name))
}

func (d snapshotRebindDir) open(name string) (*os.File, error) {
	if d.root != nil {
		return d.root.Open(name)
	}
	return os.Open(d.path(name))
}

func (d snapshotRebindDir) openRW(name string) (*os.File, error) {
	if d.root != nil {
		return d.root.OpenFile(name, os.O_RDWR, 0)
	}
	return os.OpenFile(d.path(name), os.O_RDWR, 0)
}

func (d snapshotRebindDir) createTemp(pattern string, perm os.FileMode) (string, *os.File, error) {
	if d.root == nil {
		f, err := os.CreateTemp(d.dir, pattern)
		if err != nil {
			return "", nil, err
		}
		if perm != 0 {
			if err := f.Chmod(perm); err != nil {
				name := f.Name()
				_ = f.Close()
				_ = os.Remove(name)
				return "", nil, err
			}
		}
		return filepath.Base(f.Name()), f, nil
	}
	if perm == 0 {
		perm = 0o600
	}
	prefix, suffix, hasStar := strings.Cut(pattern, "*")
	var rnd [8]byte
	for attempt := 0; attempt < 32; attempt++ {
		if _, err := rand.Read(rnd[:]); err != nil {
			return "", nil, err
		}
		token := hex.EncodeToString(rnd[:])
		var cand string
		if hasStar {
			cand = prefix + token + suffix
		} else {
			cand = pattern + token
		}
		f, err := d.root.OpenFile(cand, os.O_RDWR|os.O_CREATE|os.O_EXCL, perm)
		if err != nil {
			if errors.Is(err, os.ErrExist) {
				continue
			}
			return "", nil, err
		}
		return cand, f, nil
	}
	return "", nil, fmt.Errorf("treedb: failed to create temp file matching %q in bound stage root", pattern)
}

func (d snapshotRebindDir) link(oldName, newName string) error {
	if d.root != nil {
		return d.root.Link(oldName, newName)
	}
	return snapshotRebindLinkFunc(d.path(oldName), d.path(newName))
}

func (d snapshotRebindDir) rename(oldName, newName string) error {
	if d.root != nil {
		return d.root.Rename(oldName, newName)
	}
	return os.Rename(d.path(oldName), d.path(newName))
}

func (d snapshotRebindDir) remove(name string) error {
	if d.root != nil {
		return d.root.Remove(name)
	}
	return os.Remove(d.path(name))
}

var snapshotRebindSyncNamespaceFn = syncSnapshotRebindNamespace

func (d snapshotRebindDir) rejectWALInBoundMode() error {
	if d.root == nil {
		return nil
	}
	if _, err := d.root.Lstat("wal"); err == nil {
		return errors.New("treedb: bound private-stage rebind rejects staged wal entry")
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("treedb: inspect staged wal entry in bound rebind: %w", err)
	}
	return nil
}

func (d snapshotRebindDir) loadPersistedStoreID() (uint64, bool, error) {
	if d.root == nil {
		return LoadPersistedStoreID(d.dir)
	}
	formatName := filepath.Base(formatConfigPath(d.dir))
	f, err := d.root.Open(formatName)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, false, nil
		}
		return 0, false, err
	}
	raw, readErr := io.ReadAll(f)
	closeErr := f.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		return 0, false, err
	}
	if len(raw) == 0 {
		return 0, false, nil
	}
	cfg, err := decodeFormatConfigBytes(raw, formatName)
	if err != nil {
		return 0, false, err
	}
	if cfg.StoreID == 0 {
		return 0, false, nil
	}
	return cfg.StoreID, true, nil
}

func (d snapshotRebindDir) syncNamespace() error {
	var (
		parent *os.File
		err    error
	)
	if d.root != nil {
		parent, err = d.root.Open(".")
	} else {
		parent, err = os.Open(d.dir)
	}
	if err != nil {
		return err
	}
	return errors.Join(snapshotRebindSyncNamespaceFn(parent), parent.Close())
}

func (d snapshotRebindDir) updateFormatConfigStoreID(newStoreID uint64, charge func(int64) error) (bool, error) {
	if d.root == nil {
		err := updateFormatConfigStoreIDWithCharge(d.dir, newStoreID, charge)
		return atomicfile.ReplacementMayHaveCommitted(err), err
	}
	formatName := filepath.Base(formatConfigPath(d.dir))
	f, err := d.root.Open(formatName)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	raw, readErr := io.ReadAll(f)
	closeErr := f.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		return false, err
	}
	if len(raw) == 0 {
		return false, nil
	}
	cfg, err := decodeFormatConfigBytes(raw, formatName)
	if err != nil {
		return false, err
	}
	cfg.StoreID = newStoreID
	if cfg.DurabilityProfile != "" && !cfg.DurabilityProfile.Valid() {
		return false, fmt.Errorf("treedb: unsupported durability_profile %q", cfg.DurabilityProfile)
	}
	if cfg.StoreID != 0 {
		cfg.Version = formatConfigStoreIDVersion
	} else if cfg.DurabilityProfile != "" {
		cfg.Version = formatConfigDurabilityProfileVersion
	} else if len(cfg.RequiredFeatures) != 0 {
		cfg.Version = formatConfigRequiredFeaturesVersion
	} else if cfg.Version >= formatConfigDurabilityProfileVersion {
		return false, fmt.Errorf("treedb: format version %d requires durability_profile", formatConfigDurabilityProfileVersion)
	} else if cfg.Version == 0 {
		cfg.Version = formatConfigVersion
	}
	data, err := marshalFormatConfigWithIntegrity(cfg)
	if err != nil {
		return false, err
	}
	if charge != nil {
		if err := charge(int64(len(data))); err != nil {
			return false, err
		}
	}
	tmpName, tmpFile, err := d.createTemp(".format.json.tmp-*", 0o600)
	if err != nil {
		return false, err
	}
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = d.remove(tmpName)
		}
	}()
	if _, err := tmpFile.Write(data); err != nil {
		_ = tmpFile.Close()
		return false, err
	}
	if err := rootpublication.SyncStableFile(tmpFile); err != nil {
		_ = tmpFile.Close()
		return false, err
	}
	if err := tmpFile.Close(); err != nil {
		return false, err
	}
	if err := d.rename(tmpName, formatName); err != nil {
		return false, err
	}
	cleanupTmp = false
	if err := d.syncNamespace(); err != nil {
		return true, err
	}
	return true, nil
}

// CheckDurableRootSnapshotRebindSupported reports whether the current platform
// supports durable-root snapshot private-stage rebinding.
func CheckDurableRootSnapshotRebindSupported() error {
	if !rootpublication.StableNamespaceCreationSupported() {
		return fmt.Errorf("%w: durable-root snapshot rebind requires durable file persistence support", rootpublication.ErrNamespacePersistenceUnsupported)
	}
	return nil
}

func rebindDurableRootSnapshotLayoutWithOptionsV1(ctx context.Context, rebindDir snapshotRebindDir, sideRoot string, remotePaths map[string]struct{}, ring crypto.KeyRing, privateStage bool, charge func(int64) error) error {
	dir := rebindDir.dir
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if dir == "" {
		return errors.New("treedb: durable-root snapshot rebind directory is empty")
	}
	if err := CheckDurableRootSnapshotRebindSupported(); err != nil {
		return err
	}
	if err := rebindDir.verifyIdentity(); err != nil {
		return err
	}
	if err := rebindDir.rejectWALInBoundMode(); err != nil {
		return err
	}
	var fc *crypto.FrameCipher
	if ring != nil {
		var cipherErr error
		fc, cipherErr = crypto.NewFrameCipher(ring)
		if cipherErr != nil {
			return cipherErr
		}
	}
	remotePaths = normalizeSnapshotRemotePathsV1(remotePaths)
	if _, err := rebindDir.stat(primaryIndexFileName); err == nil {
		return rebindDurablePrimarySnapshotLayoutV5(ctx, rebindDir, sideRoot, remotePaths, fc, privateStage, charge)
	} else if !os.IsNotExist(err) {
		return err
	}
	source, err := rebindDir.open(indexFileName)
	if err != nil {
		return fmt.Errorf("treedb: open snapshot index for durable-root rebind copy: %w", err)
	}
	info, statErr := source.Stat()
	if statErr != nil {
		_ = source.Close()
		return fmt.Errorf("treedb: stat snapshot index for durable-root rebind copy: %w", statErr)
	}
	if !info.Mode().IsRegular() {
		_ = source.Close()
		return fmt.Errorf("treedb: snapshot index %q is not a regular file", indexFileName)
	}
	if charge != nil {
		if err := charge(info.Size()); err != nil {
			_ = source.Close()
			return err
		}
	}
	temporaryName, temporary, err := rebindDir.createTemp(".durable-root-rebind-*", info.Mode().Perm())
	if err != nil {
		_ = source.Close()
		return fmt.Errorf("treedb: create snapshot index durable-root rebind copy: %w", err)
	}
	cleanupTemporary := true
	closeTemporary := true
	defer func() {
		if closeTemporary && temporary != nil {
			_ = temporary.Close()
		}
		if cleanupTemporary {
			_ = rebindDir.remove(temporaryName)
		}
	}()
	var copyErr error
	var buffer [64 * 1024]byte
	for offset := int64(0); offset < info.Size(); {
		if copyErr = ctx.Err(); copyErr != nil {
			break
		}
		n := min(int64(len(buffer)), info.Size()-offset)
		if _, copyErr = source.ReadAt(buffer[:n], offset); copyErr != nil {
			break
		}
		var written int
		written, copyErr = temporary.Write(buffer[:n])
		if copyErr != nil {
			break
		}
		if int64(written) != n {
			copyErr = io.ErrShortWrite
			break
		}
		offset += n
	}
	if copyErr == nil {
		copyErr = rootpublication.SyncStableFile(temporary)
	}
	copyErr = errors.Join(copyErr, source.Close())
	if copyErr != nil {
		return fmt.Errorf("treedb: create stable snapshot index durable-root rebind copy: %w", copyErr)
	}
	if err := rebindDir.verifyIdentity(); err != nil {
		return err
	}
	oldStoreID, newStoreID, err := rebindDurableRootSnapshotFileWithContextV1(ctx, rebindDir, sideRoot, temporaryName, temporary, remotePaths)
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
	if err := ctx.Err(); err != nil {
		return err
	}
	// Writable pager opening rounds its private mmap backing up to chunk size.
	// Rebinding replaces fixed-width fields only; it does not allocate pages.
	// Drop that padding on the already-open handle after the pager mapping
	// closes, and close the handle before rename (required on Windows).
	reboundInfo, extentErr := temporary.Stat()
	if extentErr == nil && reboundInfo.Size() < info.Size() {
		extentErr = errors.New("treedb: rebound snapshot unexpectedly shrank")
	}
	if extentErr == nil {
		extentErr = temporary.Truncate(info.Size())
	}
	if extentErr == nil {
		extentErr = rootpublication.SyncStableFile(temporary)
	}
	closeTemporary = false
	if err := errors.Join(extentErr, temporary.Close()); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Keep rollback custody of the original index and format.json until
	// retained WAL headers and format.json store_id have also been updated.
	formatName := filepath.Base(formatConfigPath(dir))
	formatBackup, err := createOptionalSnapshotRollbackBackup(rebindDir, ".durable-root-rebind-format-original-*", formatName, privateStage, true, charge)
	if err != nil {
		return fmt.Errorf("treedb: create rebound snapshot format backup: %w", err)
	}
	defer func() {
		if formatBackup != nil {
			_ = formatBackup.discard()
		}
	}()
	indexBackup, err := createSnapshotRollbackBackup(rebindDir, ".durable-root-rebind-original-*", indexFileName, privateStage, false, charge)
	if err != nil {
		return fmt.Errorf("treedb: create rebound snapshot index backup: %w", err)
	}
	defer func() {
		if indexBackup != nil {
			_ = indexBackup.discard()
		}
	}()
	if err := rebindDir.rename(temporaryName, indexFileName); err != nil {
		var rbErr error
		if indexBackup.moved {
			rbErr = indexBackup.restore()
			indexBackup = nil
		}
		return errors.Join(fmt.Errorf("treedb: install rebound snapshot index: %w", err), rbErr)
	}
	cleanupTemporary = false
	reboundWALs, walErr := applySnapshotRetainedWALStoreIDs(retainedWALs, newStoreID, fc)
	if walErr != nil {
		rbErr := errors.Join(
			rollbackSnapshotRetainedWALStoreIDs(reboundWALs),
			indexBackup.restore(),
			rebindDir.syncNamespace(),
		)
		indexBackup = nil
		return errors.Join(walErr, rbErr)
	}
	if newStoreID != 0 {
		if committed, err := rebindDir.updateFormatConfigStoreID(newStoreID, charge); err != nil {
			var formatRollbackErr error
			if formatBackup != nil && (committed || atomicfile.ReplacementMayHaveCommitted(err)) {
				formatRollbackErr = formatBackup.restore()
				formatBackup = nil
			}
			rbErr := errors.Join(
				formatRollbackErr,
				rollbackSnapshotRetainedWALStoreIDs(reboundWALs),
				indexBackup.restore(),
				rebindDir.syncNamespace(),
			)
			indexBackup = nil
			return errors.Join(fmt.Errorf("treedb: update rebound snapshot format store_id: %w", err), rbErr)
		}
	}
	var removeBackupErr error
	if formatBackup != nil {
		removeBackupErr = formatBackup.discard()
		formatBackup = nil
	}
	if err := errors.Join(indexBackup.discard(), removeBackupErr); err != nil {
		indexBackup = nil
		return fmt.Errorf("treedb: remove rebound snapshot backup: %w", err)
	}
	indexBackup = nil
	if err := rebindDir.syncNamespace(); err != nil {
		return fmt.Errorf("treedb: persist rebound snapshot index namespace: %w", err)
	}
	return rebindDir.verifyIdentity()
}

type snapshotRetainedWAL struct {
	path             string
	origStoreID      uint64
	laneID           uint32
	segmentID        uint32
	origHeaderOffset int64
	origHeaderBytes  []byte
}

var snapshotRebindLinkFunc = os.Link

type snapshotRollbackBackup struct {
	rebindDir  snapshotRebindDir
	name       string
	targetName string
	moved      bool
}

func (b *snapshotRollbackBackup) restore() error {
	if b == nil || b.name == "" {
		return nil
	}
	n := b.name
	b.name = ""
	return b.rebindDir.rename(n, b.targetName)
}

func (b *snapshotRollbackBackup) discard() error {
	if b == nil || b.name == "" {
		return nil
	}
	n := b.name
	b.name = ""
	return b.rebindDir.remove(n)
}

func copySnapshotRollbackFile(rebindDir snapshotRebindDir, srcName, dstName string, charge func(int64) error) (retErr error) {
	in, err := rebindDir.open(srcName)
	if err != nil {
		return err
	}
	var out *os.File
	created := false
	defer func() {
		if in != nil {
			retErr = errors.Join(retErr, in.Close())
			in = nil
		}
		if out != nil {
			retErr = errors.Join(retErr, out.Close())
			out = nil
		}
		if retErr != nil && created {
			_ = rebindDir.remove(dstName)
		}
	}()
	info, err := in.Stat()
	if err != nil {
		return err
	}
	if charge != nil {
		if err := charge(info.Size()); err != nil {
			return err
		}
	}
	if rebindDir.root != nil {
		out, err = rebindDir.root.OpenFile(dstName, os.O_WRONLY|os.O_CREATE|os.O_EXCL, info.Mode().Perm())
	} else {
		out, err = os.OpenFile(rebindDir.path(dstName), os.O_WRONLY|os.O_CREATE|os.O_EXCL, info.Mode().Perm())
	}
	if err != nil {
		return err
	}
	created = true
	_, copyErr := io.Copy(out, in)
	outCloseErr := out.Close()
	out = nil
	inCloseErr := in.Close()
	in = nil
	return errors.Join(copyErr, outCloseErr, inCloseErr)
}

func createSnapshotRollbackBackup(rebindDir snapshotRebindDir, pattern, targetName string, privateStage, allowCopyFallback bool, charge func(int64) error) (*snapshotRollbackBackup, error) {
	backupName, backup, err := rebindDir.createTemp(pattern, 0o600)
	if err != nil {
		return nil, err
	}
	if err := errors.Join(backup.Close(), rebindDir.remove(backupName)); err != nil {
		return nil, err
	}
	if err := rebindDir.link(targetName, backupName); err == nil {
		return &snapshotRollbackBackup{rebindDir: rebindDir, name: backupName, targetName: targetName}, nil
	} else if !privateStage || !isSnapshotRebindHardlinkUnsupported(err) {
		return nil, err
	}
	if allowCopyFallback {
		if err := copySnapshotRollbackFile(rebindDir, targetName, backupName, charge); err != nil {
			return nil, err
		}
		return &snapshotRollbackBackup{rebindDir: rebindDir, name: backupName, targetName: targetName}, nil
	}
	// Move the original file directly to preserve its exact inode without hard
	// links or extra disk usage on disposable private staging directories.
	if err := rebindDir.rename(targetName, backupName); err != nil {
		return nil, err
	}
	return &snapshotRollbackBackup{rebindDir: rebindDir, name: backupName, targetName: targetName, moved: true}, nil
}

func createOptionalSnapshotRollbackBackup(rebindDir snapshotRebindDir, pattern, targetName string, privateStage, allowCopyFallback bool, charge func(int64) error) (*snapshotRollbackBackup, error) {
	if _, err := rebindDir.stat(targetName); errors.Is(err, os.ErrNotExist) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	return createSnapshotRollbackBackup(rebindDir, pattern, targetName, privateStage, allowCopyFallback, charge)
}

func validateSnapshotRetainedWALStoreIDs(dir string, oldStoreID uint64, fc *crypto.FrameCipher) ([]snapshotRetainedWAL, error) {
	segments, err := listRecoverySegmentsWithOptions(dir, true)
	if err != nil {
		return nil, err
	}
	expectedWALStoreID := oldStoreID
	var retained []snapshotRetainedWAL
	for _, seg := range segments {
		if seg.valueLog || !isCommandWALLaneSegment(seg) {
			continue
		}
		walStoreID, readErr := commitlog.ReadSegmentStoreID(seg.path, commitlog.Options{
			Cipher:    fc,
			LaneID:    uint32(seg.lane),
			SegmentID: uint32(seg.seq),
		})
		if readErr != nil {
			return nil, readErr
		}
		if walStoreID != 0 {
			if expectedWALStoreID != 0 && walStoreID != expectedWALStoreID {
				return nil, fmt.Errorf("%w: snapshot retained segment=%s wal_store_id=%d root_store_id=%d", ErrStoreIdentityMismatch, filepath.Base(seg.path), walStoreID, expectedWALStoreID)
			}
			if expectedWALStoreID == 0 {
				expectedWALStoreID = walStoreID
			}
			hdrOff, hdrRaw, capErr := commitlog.CaptureSegmentStoreIDHeader(seg.path)
			if capErr != nil {
				return nil, capErr
			}
			retained = append(retained, snapshotRetainedWAL{
				path:             seg.path,
				origStoreID:      walStoreID,
				laneID:           uint32(seg.lane),
				segmentID:        uint32(seg.seq),
				origHeaderOffset: hdrOff,
				origHeaderBytes:  hdrRaw,
			})
		}
	}
	return retained, nil
}

func applySnapshotRetainedWALStoreIDs(retained []snapshotRetainedWAL, newStoreID uint64, fc *crypto.FrameCipher) ([]snapshotRetainedWAL, error) {
	if newStoreID == 0 || len(retained) == 0 {
		return nil, nil
	}
	updated := make([]snapshotRetainedWAL, 0, len(retained))
	for _, seg := range retained {
		// Record rollback custody BEFORE attempting mutation so a failure after
		// WriteAt (e.g. partial write, SyncStableFile, or Close) can restore
		// the exact pre-mutation header bytes directly.
		updated = append(updated, seg)
		if err := commitlog.RebindSegmentStoreID(seg.path, newStoreID, commitlog.Options{
			Cipher:    fc,
			LaneID:    seg.laneID,
			SegmentID: seg.segmentID,
		}); err != nil {
			return updated, fmt.Errorf("treedb: rebind snapshot wal %s store_id: %w", filepath.Base(seg.path), err)
		}
	}
	return updated, nil
}

func rollbackSnapshotRetainedWALStoreIDs(updated []snapshotRetainedWAL) error {
	var err error
	for i := len(updated) - 1; i >= 0; i-- {
		seg := updated[i]
		err = errors.Join(err, commitlog.RestoreSegmentStoreIDHeader(seg.path, seg.origHeaderOffset, seg.origHeaderBytes))
	}
	return err
}

func rebindDurableRootSnapshotFileWithContextV1(ctx context.Context, rebindDir snapshotRebindDir, sideRoot, indexName string, file *os.File, remotePaths map[string]struct{}) (uint64, uint64, error) {
	dir := rebindDir.dir
	indexPath := rebindDir.path(indexName)
	store, err := newSnapshotIndexPageStoreV1(file)
	if err != nil {
		return 0, 0, err
	}
	store.ctx = ctx
	pagerFile, err := rebindDir.openRW(indexName)
	if err != nil {
		return 0, 0, fmt.Errorf("treedb: open snapshot index pager for durable-root rebind: %w", err)
	}
	indexPager, err := openOwnedSnapshotRebindPagerFn(pagerFile, indexPath, 64<<20, pager.OpenOptions{})
	if err != nil {
		if indexPager != nil {
			return 0, 0, errors.Join(err, indexPager.Close())
		}
		return 0, 0, err
	}
	closeWith := func(operationErr error) (uint64, uint64, error) {
		return 0, 0, errors.Join(operationErr, indexPager.Close())
	}

	selected, err := selectDurableRootV1(store, store.pageCount, nil, dependencyDirectoryStructureValidatorWithContextV2(ctx, indexPager))
	if ctxErr := ctx.Err(); ctxErr != nil {
		return closeWith(ctxErr)
	}
	if err != nil {
		return closeWith(fmt.Errorf("treedb: select snapshot durable roots for identity rebind: %w", err))
	}
	oldStoreID := selected.Record.StoreID
	if oldStoreID == 0 {
		if persisted, ok, err := rebindDir.loadPersistedStoreID(); err == nil && ok {
			oldStoreID = persisted
		}
	}
	newStoreID, err := rootpublication.MintStoreID(oldStoreID)
	if err != nil {
		return closeWith(err)
	}

	type slotRebindV1 struct {
		slot     uint64
		meta     page.DurableMetaV1
		record   rootpublication.DurableRootRecordV1
		manifest *rootpublication.DependencyManifestV1
	}
	// Detect a sibling slot that carries the exact same DurableMetaV1 as the
	// selected slot (e.g., after same-CommitSeq checkpoint fallback convergence
	// or retained-root mirroring). selectDurableRootV1 skips the duplicate slot
	// when populating SlotCommits, so mirror the rebound meta onto it too;
	// otherwise the untouched sibling keeps the old StoreID/RootRecordDigest
	// at the same CommitSeq and fails verification as a conflicting generation.
	duplicateSiblingSlot := -1
	if selected.Slot <= 1 {
		other := selected.Slot ^ 1
		if selected.SlotCommits[other] == 0 {
			if otherMeta, otherErr := readDurableMetaSlotV1(store, other); otherErr == nil && otherMeta == selected.SlotMetas[selected.Slot] {
				duplicateSiblingSlot = int(other)
			}
		}
	}
	plans := make([]slotRebindV1, 0, 2)
	for slot := uint64(0); slot < 2; slot++ {
		if selected.SlotCommits[slot] == 0 {
			continue
		}
		record := selected.SlotRecords[slot]
		if record.Directory.RootPageID != 0 {
			plans = append(plans, slotRebindV1{slot: slot, meta: selected.SlotMetas[slot], record: record})
			continue
		}
		manifest, err := rootpublication.LoadDependencyManifestV1(store, record.Manifest)
		if err != nil {
			return closeWith(fmt.Errorf("treedb: load snapshot dependency manifest for slot %d: %w", slot, err))
		}
		entries := manifest.Entries()
		for index := range entries {
			if err := ctx.Err(); err != nil {
				return closeWith(err)
			}
			if err := rebindSnapshotManifestEntryV1(dir, sideRoot, &entries[index], remotePaths); err != nil {
				return closeWith(fmt.Errorf("treedb: rebind snapshot dependency for slot %d: %w", slot, err))
			}
		}
		rebound, err := rootpublication.NewDependencyManifestV1(entries)
		if err != nil {
			return closeWith(fmt.Errorf("treedb: encode rebound snapshot dependency manifest for slot %d: %w", slot, err))
		}
		if rebound.PageCount() > record.Manifest.PageCount {
			return closeWith(fmt.Errorf("treedb: rebound snapshot dependency manifest for slot %d needs %d pages, reserved %d", slot, rebound.PageCount(), record.Manifest.PageCount))
		}
		plans = append(plans, slotRebindV1{slot: slot, meta: selected.SlotMetas[slot], record: record, manifest: rebound})
	}
	if len(plans) == 0 {
		return closeWith(errors.New("treedb: snapshot has no independently recoverable durable-root slot"))
	}

	// Root-record lineage points backward, so rewrite oldest to newest and carry
	// the rebound parent digest into any newer selected record.
	sort.Slice(plans, func(i, j int) bool { return plans[i].record.CommitSeq < plans[j].record.CommitSeq })
	reboundRecordDigests := make(map[uint64][32]byte, len(plans))
	for index := range plans {
		plan := &plans[index]
		if plan.record.Directory.RootPageID != 0 {
			if err := rebindSnapshotDependencyDirectoryWithContextV2(ctx, dir, sideRoot, indexPager, plan.record, remotePaths); err != nil {
				return closeWith(fmt.Errorf("treedb: rebind snapshot directory for slot %d: %w", plan.slot, err))
			}
		} else {
			manifestRef, err := plan.manifest.Materialize(plan.record.Manifest.FirstPageID, store)
			if err != nil {
				return closeWith(fmt.Errorf("treedb: materialize rebound snapshot dependency manifest for slot %d: %w", plan.slot, err))
			}
			plan.record.Manifest = manifestRef
		}
		if digest, ok := reboundRecordDigests[plan.record.ParentRecordPageID]; ok {
			plan.record.ParentRecordDigest = digest
		}
		plan.record.StoreID = newStoreID
		recordImage, recordDigest, err := plan.record.EncodePage(plan.meta.RootRecordPageID)
		if err != nil {
			return closeWith(fmt.Errorf("treedb: encode rebound snapshot root record for slot %d: %w", plan.slot, err))
		}
		if err := store.WritePage(plan.meta.RootRecordPageID, recordImage); err != nil {
			return closeWith(fmt.Errorf("treedb: write rebound snapshot root record for slot %d: %w", plan.slot, err))
		}
		reboundRecordDigests[plan.meta.RootRecordPageID] = recordDigest
		plan.meta.RootRecordDigest = recordDigest
	}
	if err := indexPager.Sync(); err != nil {
		return closeWith(err)
	}
	// Publish each rebound slot through the sole durable-meta transaction. All
	// dependency identities and both slots' index pages were materialized above;
	// every recovery-selectable meta therefore follows a physical index barrier.
	for index := range plans {
		_, err := executeDurableRootStorageTransactionV1(durableRootStorageTransactionV1{
			syncIndex: func() error { return rootpublication.SyncStableFile(file) },
			sink:      store,
			target:    plans[index].slot,
			meta:      plans[index].meta,
			syncMeta:  func() error { return rootpublication.SyncStableFile(file) },
			dir:       dir,
			indexPath: indexPath,
		})
		if err != nil {
			return closeWith(fmt.Errorf("treedb: publish rebound snapshot meta slot %d: %w", plans[index].slot, err))
		}
	}
	if duplicateSiblingSlot >= 0 {
		for index := range plans {
			if plans[index].slot != selected.Slot {
				continue
			}
			_, err := executeDurableRootStorageTransactionV1(durableRootStorageTransactionV1{
				syncIndex: func() error { return rootpublication.SyncStableFile(file) },
				sink:      store,
				target:    uint64(duplicateSiblingSlot),
				meta:      plans[index].meta,
				syncMeta:  func() error { return rootpublication.SyncStableFile(file) },
				dir:       dir,
				indexPath: indexPath,
			})
			if err != nil {
				return closeWith(fmt.Errorf("treedb: publish rebound duplicate snapshot meta slot %d: %w", duplicateSiblingSlot, err))
			}
			break
		}
	}
	rebound, err := selectDurableRootV1(store, store.pageCount, nil, dependencyDirectoryStructureValidatorWithContextV2(ctx, indexPager))
	if err != nil {
		return closeWith(fmt.Errorf("treedb: verify rebound snapshot durable roots: %w", err))
	}
	for _, plan := range plans {
		if rebound.SlotCommits[plan.slot] != plan.meta.CommitSeq {
			return closeWith(fmt.Errorf("treedb: rebound snapshot slot %d commit=%d, want %d", plan.slot, rebound.SlotCommits[plan.slot], plan.meta.CommitSeq))
		}
	}
	if closeErr := indexPager.Close(); closeErr != nil {
		return 0, 0, closeErr
	}
	return oldStoreID, newStoreID, nil
}

func rebindSnapshotManifestEntryV1(dir, sideRoot string, entry *rootpublication.DependencyManifestEntryV1, remotePaths map[string]struct{}) error {
	if entry == nil {
		return rootpublication.ErrDependencyManifestFormat
	}
	if len(remotePaths) > 0 && (entry.Kind == rootpublication.ResourceValueLog || entry.Kind == rootpublication.ResourceOuterLeafLog || entry.Kind == rootpublication.ResourceOuterLeafPack || entry.Kind == rootpublication.ResourceColumnAsset || entry.Kind == rootpublication.ResourceTypedColumnAsset || entry.Kind == rootpublication.ResourceVectorGraphPack) {
		if _, ok := remotePaths[entry.DiagnosticPath]; ok {
			return nil
		}
	}
	resourcePath, err := durableDependencyPathForKindV1(dir, sideRoot, entry.Kind, entry.DiagnosticPath)
	if err != nil {
		return fmt.Errorf("invalid dependency path %q: %w", entry.DiagnosticPath, err)
	}
	identity, err := stableSnapshotPathIdentityV1(resourcePath, entry.Generation, rootpublication.SyncStableFile)
	if err != nil {
		return fmt.Errorf("capture dependency identity for %q: %w", entry.DiagnosticPath, err)
	}
	entry.Identity = identity
	if entry.Namespace != nil {
		parentPath := filepath.Dir(resourcePath)
		parent, err := os.Open(parentPath)
		if err != nil {
			return fmt.Errorf("capture dependency namespace identity for %q: %w", entry.Namespace.DiagnosticPath, err)
		}
		// Template producers derive the namespace epoch from the
		// physical parent. Other producers may bind an immutable manifest revision
		// or asset file generation, which must remain unchanged during restore.
		syncErr := syncSnapshotRebindNamespace(parent)
		parentIdentity, identityErr := rootpublication.StableIdentityFromFile(parent)
		parentGeneration := entry.Namespace.ParentIdentity.Generation
		var generationErr error
		if entry.Kind == rootpublication.ResourceTemplate {
			parentGeneration, generationErr = rootpublication.StableNamespaceParentGeneration(parent)
		}
		closeErr := parent.Close()
		if err := errors.Join(syncErr, identityErr, generationErr, closeErr); err != nil {
			return fmt.Errorf("capture dependency namespace identity for %q: %w", entry.Namespace.DiagnosticPath, err)
		}
		parentIdentity.Generation = parentGeneration
		entry.Namespace.ParentIdentity = parentIdentity
	}
	return nil
}

func stableSnapshotPathIdentityV1(path string, generation uint64, syncFile func(*os.File) error) (rootpublication.StableIdentity, error) {
	if generation == 0 {
		return rootpublication.StableIdentity{}, rootpublication.ErrDependencyManifestFormat
	}
	if syncFile == nil {
		return rootpublication.StableIdentity{}, os.ErrInvalid
	}
	var (
		file *os.File
		err  error
	)
	if runtime.GOOS == "windows" {
		// Windows FlushFileBuffers requires GENERIC_WRITE on the handle.
		file, err = os.OpenFile(path, os.O_RDWR, 0)
	} else {
		file, err = os.Open(path)
	}
	if err != nil {
		return rootpublication.StableIdentity{}, err
	}
	syncErr := syncFile(file)
	identity, identityErr := rootpublication.StableIdentityFromFile(file)
	closeErr := file.Close()
	if syncErr != nil || identityErr != nil || closeErr != nil {
		return rootpublication.StableIdentity{}, errors.Join(syncErr, identityErr, closeErr)
	}
	identity.Generation = generation
	return identity, nil
}

func syncSnapshotRebindNamespace(parent *os.File) error {
	err := rootpublication.SyncStableNamespace(parent)
	if err != nil && runtime.GOOS == "windows" && errors.Is(err, rootpublication.ErrNamespacePersistenceUnsupported) {
		// On Windows, NTFS persists file creation/rename metadata when
		// FlushFileBuffers succeeds on the file handles themselves (already
		// performed via SyncStableFile), while FlushFileBuffers on a directory
		// handle requires volume-level privileges and returns ERROR_ACCESS_DENIED.
		return nil
	}
	return err
}

func normalizeSnapshotRemotePathsV1(remotePaths map[string]struct{}) map[string]struct{} {
	if len(remotePaths) == 0 {
		return nil
	}
	needsNorm := false
	for p := range remotePaths {
		if strings.ContainsRune(p, '\\') {
			needsNorm = true
			break
		}
	}
	if !needsNorm {
		return remotePaths
	}
	normalized := make(map[string]struct{}, len(remotePaths))
	for p := range remotePaths {
		normalized[filepath.ToSlash(p)] = struct{}{}
	}
	return normalized
}

type snapshotIndexPageStoreV1 struct {
	file      *os.File
	pageCount uint64
	ctx       context.Context
}

func newSnapshotIndexPageStoreV1(file *os.File) (*snapshotIndexPageStoreV1, error) {
	if file == nil {
		return nil, os.ErrInvalid
	}
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if info.Size() <= 0 || info.Size()%int64(page.PageSize) != 0 {
		return nil, fmt.Errorf("treedb: snapshot index size %d is not page aligned", info.Size())
	}
	return &snapshotIndexPageStoreV1{file: file, pageCount: uint64(info.Size() / int64(page.PageSize))}, nil
}

func (store *snapshotIndexPageStoreV1) ReadPage(pageID uint64) ([]byte, error) {
	if store == nil || store.file == nil || pageID >= store.pageCount {
		return nil, io.EOF
	}
	if store.ctx != nil {
		if err := store.ctx.Err(); err != nil {
			return nil, err
		}
	}
	image := make([]byte, page.PageSize)
	_, err := store.file.ReadAt(image, int64(pageID)*int64(page.PageSize))
	return image, err
}

func (store *snapshotIndexPageStoreV1) WritePage(pageID uint64, image []byte) error {
	if store == nil || store.file == nil || pageID >= store.pageCount || len(image) != page.PageSize {
		return io.ErrShortWrite
	}
	if store.ctx != nil {
		if err := store.ctx.Err(); err != nil {
			return err
		}
	}
	written, err := store.file.WriteAt(image, int64(pageID)*int64(page.PageSize))
	if err != nil {
		return err
	}
	if written != len(image) {
		return io.ErrShortWrite
	}
	return nil
}
