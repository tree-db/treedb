package objstore

import (
	"context"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"treedb.dev/engine/db"
	"treedb.dev/engine/kv"
	"treedb.dev/internal/collectionwal"
	"treedb.dev/internal/crypto"
)

// EncryptionKeyRing is an alias for kv.EncryptionKeyRing (identical to
// treedb.EncryptionKeyRing and internal crypto.KeyRing) so external callers
// can pass their TreeDB encryption key ring to StageDirOptions without
// importing internal packages.
type EncryptionKeyRing = kv.EncryptionKeyRing

// ErrStagingBudgetExceeded indicates snapshot staging exceeded StageDirOptions.MaxBytes.
var ErrStagingBudgetExceeded = errors.New("objstore: snapshot staging exceeded max bytes budget")

var (
	errSnapshotSymlink            = errors.New("objstore: symlink is not supported in snapshot staging")
	errUnfinishedIndexSwap        = errors.New("objstore: unfinished index swap artifact present")
	errSnapshotStageDirChanged    = errors.New("objstore: snapshot stage directory changed")
	errSnapshotSourceChanged      = errors.New("objstore: snapshot source changed during staging")
	sameFileFunc                  = os.SameFile
	stageDirLstatFunc             = os.Lstat
	stageCopyWriteFunc            = func(f *os.File, p []byte) (int, error) { return f.Write(p) }
	acquireStageDirLockInRootFunc = func(stagingRoot *os.Root, stageBase string, candRoot *os.Root, _ string) (string, os.FileInfo, os.FileInfo, func(), error) {
		return acquireStageDirLockInRoot(stagingRoot, stageBase, candRoot)
	}
	removeStageOwnerLockFunc       = removeStageOwnerLockBound
	removeStageOwnerLockInRootFunc = func(stagingRoot *os.Root, _ string, lockBase string, expectedInfo os.FileInfo) error {
		return removeStageOwnerLockInRoot(stagingRoot, lockBase, expectedInfo)
	}
	publishPendingStageDirInRootFunc     = publishPendingStageDirInRoot
	afterValidateStagingRootHook         func(stagingRoot string)
	afterOpenStagingRootComponentHook    func(curPath string)
	afterOpenValidatedStagingRootDirHook func(resolvedRoot string)
	afterSweepAcquireRootLockHook        func(stagingRoot string)
	liveSnapshotStageAttemptHook         func(attempt int) func()
	beforeVerifyPrivateStageHook         func(stageRootDir, stageDir string)
	maxValidityMarkerBytes               = int64(64 << 20)

	indexSwapArtifactNames = []string{
		"index.db.new",
		"index.db.bak",
		"index.db.new.ready",
		"index.db.primary.new",
	}
)

const (
	maxLiveSnapshotStageAttempts  = 5
	maxStageDirAllocAttempts      = 16
	snapshotStageDirPrefix        = "treedb-snap-"
	snapshotStagePendingDirPrefix = "treedb-snap-pending-"
	snapshotStageLockFileName     = "LOCK"
)

// CheckpointDB is a live database handle bound to the source directory being
// staged by StageSnapshotDir. *db.DB and *kv.DB satisfy this interface directly
// and expose open-time directory identity via DirInfo() os.FileInfo.
// StageSnapshotDir requires LiveDB to expose DirInfo() os.FileInfo so a
// replaced directory at the same pathname is rejected fail-closed.
// Implementations that also satisfy ContextCheckpointDB receive the caller's
// context during checkpointing; legacy implementations fall back to Checkpoint.
type CheckpointDB interface {
	Dir() string
	Checkpoint() error
}

// ContextCheckpointDB is an optional extension of CheckpointDB that honors
// caller context cancellation and deadlines while checkpointing.
type ContextCheckpointDB interface {
	Dir() string
	CheckpointContext(ctx context.Context) error
}

func checkpointLiveDB(ctx context.Context, liveDB CheckpointDB) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if cdb, ok := liveDB.(ContextCheckpointDB); ok {
		if err := cdb.CheckpointContext(ctx); err != nil {
			return err
		}
		return ctx.Err()
	}
	if err := liveDB.Checkpoint(); err != nil {
		return err
	}
	return ctx.Err()
}

// StageLiveDB is a live database handle bound to the source directory being
// staged via StageSnapshotDir. It embeds CheckpointDB and exposes the
// open-time directory identity so adapters without DirInfo are rejected at
// compile time.
type StageLiveDB interface {
	CheckpointDB
	DirInfo() os.FileInfo
}

// StagedSourceIdentities holds the verified source-file identities captured by
// StageSnapshotDir for immutable files (.log segments and .tca column assets),
// bound to both the staged directory and each copied file's identity. Its
// fields are unexported so only StageSnapshotDir can produce trusted
// identities for PublishOptions.StagedSourceIdentities.
type StagedSourceIdentities struct {
	stageDirInfo fs.FileInfo
	files        map[string]stagedFileIdentity
}

type stagedFileIdentity struct {
	src    fs.FileInfo
	staged fs.FileInfo
}

// StageDirOptions configures StageSnapshotDir.
type StageDirOptions struct {
	// StagingRoot is an optional dedicated directory under which temporary
	// treedb-snap-* staging subdirectories are created. When empty, the OS
	// temp directory is used.
	StagingRoot string
	// MaxBytes optionally bounds the total copied bytes during staging
	// (metadata files, .log segments, and .tca column assets). Zero means
	// unbounded.
	MaxBytes int64
	// LiveDB is an optional live database handle bound to dbDir. When non-nil,
	// StageSnapshotDir resolves dbDir and verifies LiveDB.DirInfo() refers to
	// the same bound directory before checkpointing. If LiveDB implements
	// ContextCheckpointDB (CheckpointContext(context.Context) error), it is
	// called with ctx; otherwise LiveDB.Checkpoint() runs as a synchronous
	// durability barrier and ctx cancellation is checked immediately before and
	// after checkpointing (end-to-end engine CheckpointContext cancellation is
	// tracked in follow-up issue #2026). Required when dbDir is held
	// exclusively by a live RW store (so acknowledged writes are flushed out of
	// wal/ before staging); closed or read-only unencrypted stores verified via
	// db.PrepareSnapshot may leave it nil. Closed encrypted stores are not
	// supported by verified closed-store staging because db.PrepareSnapshot
	// opens the source without a key ring; open encrypted stores with their key
	// ring and pass LiveDB (and VerifySnapshot) instead.
	LiveDB StageLiveDB
	// VerifySnapshot is an optional verifier invoked on the private rebound
	// stageDir copy (with no LOCK file present) after staging a live or
	// PrivateClosed snapshot. When nil and EncryptionKeyRing is nil,
	// StageSnapshotDir verifies the rebound copy via db.PrepareSnapshot and
	// fails closed on crypto.ErrMissingKeyRing rather than bypassing checks.
	// When both EncryptionKeyRing and VerifySnapshot are supplied, built-in
	// keyed db.PrepareSnapshot verification runs first (removing its temporary
	// LOCK before invoking VerifySnapshot), then VerifySnapshot runs on the
	// lock-free stageDir.
	VerifySnapshot func(ctx context.Context, stageDir string) error
	// EncryptionKeyRing optionally supplies the encryption key ring used by
	// StageSnapshotDir's built-in private-copy verification via
	// db.PrepareSnapshot(VerifyOnly: true, ReadOnlySource: true). Requires
	// either LiveDB or PrivateClosed; setting EncryptionKeyRing when both
	// LiveDB is nil and PrivateClosed is false fails closed with
	// errors.ErrUnsupported so the key ring is never silently ignored.
	EncryptionKeyRing EncryptionKeyRing
	// OnCleanupError is an optional callback invoked whenever cleanup() fails
	// to remove the stage directory (for instance on a transient filesystem
	// error). When OnCleanupError is non-nil and ReleaseLockOnCleanupError is
	// false, failed cleanup calls remain retryable while holding any sibling
	// owner lock until removal succeeds. When OnCleanupError is nil (or
	// ReleaseLockOnCleanupError is true) on a locked stage, a failed cleanup
	// releases the sibling owner lock and hands off remaining artifacts so
	// SweepStaleSnapshotStageDirs can reclaim them in the same process.
	OnCleanupError func(error)
	// ReleaseLockOnCleanupError releases any sibling owner lock and hands off
	// remaining stage artifacts to SweepStaleSnapshotStageDirs on cleanup
	// failure even when OnCleanupError is set (while still invoking
	// OnCleanupError for logging/observability).
	ReleaseLockOnCleanupError bool
	// OnSourceIdentities is an optional callback invoked when staging succeeds,
	// receiving verified source-file identities for immutable files (.log
	// segments and .tca column assets). Pass the value to
	// PublishOptions.StagedSourceIdentities so incremental publishes from the
	// staged copy can reuse unchanged remote objects via source os.SameFile
	// identity without re-hashing.
	OnSourceIdentities func(*StagedSourceIdentities)
	// PrivateClosed asserts that dbDir is an exclusively owned, closed directory
	// (such as a portable snapshot installed by RestoreSnapshot, which has no
	// LOCK file). When true and db.PrepareSnapshot fails because LOCK is
	// missing, StageSnapshotDir verifies no unfinished index swap artifacts
	// exist and stages with metadata/inventory verification directly. Never set
	// this for a directory that a live writer may open concurrently.
	PrivateClosed bool
}

// ValidateStagingRootAgainstDirs checks that stagingRoot is not equal to or
// nested beneath any directory in dbDirs. It resolves existing symlink prefixes
// even when stagingRoot (or its tail components) do not yet exist. An empty
// stagingRoot is treated as the default OS temp directory and returns nil.
// Callers passing an explicit option should trim it at the API boundary; this
// helper preserves trailing spaces so os.TempDir() values are validated verbatim.
func ValidateStagingRootAgainstDirs(stagingRoot string, dbDirs []string) error {
	return validateStagingRootAgainstDirsCtx(context.Background(), stagingRoot, dbDirs)
}

func validateStagingRootAgainstDirsCtx(ctx context.Context, stagingRoot string, dbDirs []string) error {
	if stagingRoot == "" {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	resolvedStage, err := resolvePathWithMissingTail(stagingRoot)
	if err != nil {
		return fmt.Errorf("objstore: resolve snapshot staging root %q: %w", stagingRoot, err)
	}
	for _, dbDir := range dbDirs {
		if err := ctx.Err(); err != nil {
			return err
		}
		if dbDir == "" {
			continue
		}
		resolvedDB, err := resolvePathWithMissingTail(dbDir)
		if err != nil {
			return fmt.Errorf("objstore: resolve database directory %q: %w", dbDir, err)
		}
		inside, relErr := isSameOrWithinDirCtx(ctx, resolvedDB, resolvedStage)
		if relErr != nil {
			return fmt.Errorf("objstore: validate snapshot staging root %q against %q: %w", stagingRoot, dbDir, relErr)
		}
		if inside {
			return fmt.Errorf("objstore: snapshot staging root %q must not be equal to or inside source database directory %q", stagingRoot, resolvedDB)
		}
	}
	return nil
}

func canonicalizeStagingRoot(root string) (string, error) {
	cleaned := filepath.Clean(root)
	abs, err := filepath.Abs(cleaned)
	if err != nil {
		return "", fmt.Errorf("objstore: resolve snapshot staging root %q: %w", root, err)
	}
	resolved, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return "", fmt.Errorf("objstore: resolve snapshot staging root %q: %w", root, err)
	}
	return resolved, nil
}

// SweepStaleSnapshotStageDirs removes orphaned treedb-snap-* directories left
// inside an explicit dedicated stagingRoot by a prior crashed process. It is
// supported on linux and darwin and is a safe no-op on other platforms (such as
// Windows, which uses lockless staging, or unsupported targets where
// StageSnapshotDir fails closed with errors.ErrUnsupported), when stagingRoot
// is empty, does not exist, or matches os.TempDir() (verified via os.SameFile;
// stat errors also skip), or when the staging-root lock is busy. Explicit roots
// are cleaned and resolved with the same policy as StageSnapshotDir before
// checking os.TempDir(), locking, or enumerating entries. It only removes real
// direct subdirectories whose sibling <dir>.lock file is unlocked and contains
// the exact owner marker bound to both that directory's filesystem identity
// (dev:ino) and the matching per-stage nonce stored in
// <dir>/.treedb-stage-nonce; lock-less, unmarked, nonce-less, or mismatched
// directories, regular files, and symlinks are never deleted.
func SweepStaleSnapshotStageDirs(stagingRoot string) (int, error) {
	removed, _, err := SweepStaleSnapshotStageDirsStatus(stagingRoot)
	return removed, err
}

// SweepStaleSnapshotStageDirsStatus behaves like SweepStaleSnapshotStageDirs
// and additionally reports busy=true when the sweep skipped scanning because
// another holder currently owns the staging-root lock.
func SweepStaleSnapshotStageDirsStatus(stagingRoot string) (removed int, busy bool, err error) {
	if !stageDirLockSupported {
		return 0, false, nil
	}
	stagingRoot = strings.TrimSpace(stagingRoot)
	if stagingRoot == "" {
		return 0, false, nil
	}
	resolvedRoot, err := canonicalizeStagingRoot(stagingRoot)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, false, nil
		}
		return 0, false, err
	}
	stagingRoot = resolvedRoot
	stagingRootHandle, stagingRootInfo, err := openValidatedStagingRootDir(context.Background(), stagingRoot)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, false, nil
		}
		return 0, false, err
	}
	defer stagingRootHandle.Close()
	if sameAsTmp, err := isSameAsOSTempDirInfo(stagingRootInfo); err != nil || sameAsTmp {
		return 0, false, nil
	}
	releaseRoot, rootAcquired, rootErr := acquireStagingRootLockInRoot(context.Background(), stagingRootHandle, true)
	if rootErr != nil {
		return 0, false, fmt.Errorf("objstore: lock snapshot staging root %q: %w", stagingRoot, rootErr)
	}
	if !rootAcquired {
		return 0, true, nil
	}
	defer releaseRoot()
	if afterSweepAcquireRootLockHook != nil {
		afterSweepAcquireRootLockHook(stagingRoot)
	}

	entries, err := readRootDirEntries(stagingRootHandle)
	if err != nil {
		return 0, false, fmt.Errorf("objstore: read snapshot staging root %q: %w", stagingRoot, err)
	}
	var errs []error
	var retainedReapStageBases map[string]struct{}
	var orphanQuarantineOwnerCandidates []string
	var orphanLockCandidates []string
	skipOrphanLockSweep := false
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, ".treedb-reap-") {
			if strings.HasSuffix(name, ".owner") {
				if !entry.Type().IsDir() {
					orphanQuarantineOwnerCandidates = append(orphanQuarantineOwnerCandidates, name)
				}
				continue
			}
			if !entry.Type().IsDir() {
				continue
			}
			swept, qErr := sweepQuarantineDirInRootUnix(stagingRootHandle, stagingRoot, name)
			if qErr != nil {
				errs = append(errs, fmt.Errorf("objstore: sweep quarantine dir %q: %w", filepath.Join(stagingRoot, name), qErr))
			} else if swept {
				removed++
			}
			// If this quarantine wrapper remains present (e.g. lock busy or
			// transient error), preserve its referenced sibling .lock file. If
			// stat or reading its .owner record fails with a real I/O/permission
			// error, skip orphan lock sweeping altogether so we never unlink a
			// lock referenced by an unreadable quarantine record.
			if _, statErr := stagingRootHandle.Lstat(name); statErr == nil {
				stageBase, ok, ownerReadErr := readQuarantineStageBaseInRootUnix(stagingRootHandle, name)
				if ownerReadErr != nil {
					skipOrphanLockSweep = true
					errs = append(errs, fmt.Errorf("objstore: read quarantine owner for %q: %w", filepath.Join(stagingRoot, name), ownerReadErr))
				} else if ok {
					if retainedReapStageBases == nil {
						retainedReapStageBases = make(map[string]struct{})
					}
					retainedReapStageBases[stageBase] = struct{}{}
				}
			} else if !errors.Is(statErr, os.ErrNotExist) {
				skipOrphanLockSweep = true
				errs = append(errs, fmt.Errorf("objstore: stat quarantine dir %q: %w", filepath.Join(stagingRoot, name), statErr))
			}
			continue
		}
		if strings.HasPrefix(name, snapshotStagePendingDirPrefix) {
			if !entry.Type().IsDir() {
				continue
			}
			preInfo, statErr := stagingRootHandle.Lstat(name)
			if statErr != nil || !preInfo.IsDir() || preInfo.Mode()&os.ModeSymlink != 0 {
				continue
			}
			removedPending, retainedStageBase, rmErr := removePendingStageDirInRoot(stagingRootHandle, stagingRoot, name, preInfo)
			if retainedStageBase != "" {
				if retainedReapStageBases == nil {
					retainedReapStageBases = make(map[string]struct{})
				}
				retainedReapStageBases[retainedStageBase] = struct{}{}
			}
			if rmErr != nil {
				errs = append(errs, fmt.Errorf("objstore: remove pending stage dir %q: %w", filepath.Join(stagingRoot, name), rmErr))
				continue
			}
			if removedPending {
				removed++
			}
			continue
		}
		if strings.HasPrefix(name, snapshotStageDirPrefix) && strings.HasSuffix(name, ".lock") {
			if !entry.Type().IsDir() {
				orphanLockCandidates = append(orphanLockCandidates, name)
			}
			continue
		}
		if !strings.HasPrefix(name, snapshotStageDirPrefix) {
			continue
		}
		// Only remove real direct subdirectories; skip regular files and symlinks.
		if !entry.Type().IsDir() {
			continue
		}
		p := filepath.Join(stagingRoot, name)
		preInfo, err := stagingRootHandle.Lstat(name)
		if err != nil || !preInfo.IsDir() || preInfo.Mode()&os.ModeSymlink != 0 {
			continue
		}
		nonce, lockInfo, release, locked, lockErr := tryLockExistingStageDirForSweepInRoot(stagingRootHandle, name, preInfo)
		if lockErr != nil {
			errs = append(errs, fmt.Errorf("objstore: lock stale stage dir %q: %w", p, lockErr))
			continue
		}
		if !locked {
			// Missing sibling .lock, actively owned by another capture, or invalid/mismatched marker.
			continue
		}
		curInfo, statErr := stagingRootHandle.Lstat(name)
		if statErr != nil || !curInfo.IsDir() || curInfo.Mode()&os.ModeSymlink != 0 || !os.SameFile(preInfo, curInfo) {
			release()
			continue
		}
		lockPath := stageOwnerLockPath(p)
		lockBase := name + ".lock"
		removedDir, rmErr := removeStageDirContentsThenDirInRoot(stagingRootHandle, p, name, preInfo, nonce, func() error {
			return removeStageOwnerLockInRootFunc(stagingRootHandle, lockPath, lockBase, lockInfo)
		})
		// Release/close the lock fd only after removal completes so no
		// concurrent sweeper can grab the directory mid-removal.
		release()
		if rmErr != nil {
			if retainedReapStageBases == nil {
				retainedReapStageBases = make(map[string]struct{})
			}
			retainedReapStageBases[name] = struct{}{}
			errs = append(errs, fmt.Errorf("objstore: remove stale stage dir %q: %w", p, rmErr))
			continue
		}
		if removedDir {
			removed++
		}
	}
	for _, ownerName := range orphanQuarantineOwnerCandidates {
		if qOwnerErr := sweepOrphanedQuarantineOwnerInRootUnix(stagingRootHandle, stagingRoot, ownerName); qOwnerErr != nil {
			errs = append(errs, fmt.Errorf("objstore: sweep orphaned quarantine owner %q: %w", filepath.Join(stagingRoot, ownerName), qOwnerErr))
		}
	}
	if !skipOrphanLockSweep {
		for _, lockBase := range orphanLockCandidates {
			stageBase := strings.TrimSuffix(lockBase, ".lock")
			if _, retained := retainedReapStageBases[stageBase]; retained {
				continue
			}
			lockPath := filepath.Join(stagingRoot, lockBase)
			if _, rmErr := sweepOrphanedStageOwnerLockInRootUnix(stagingRootHandle, lockPath, lockBase); rmErr != nil {
				errs = append(errs, fmt.Errorf("objstore: remove orphaned stage lock %q: %w", lockPath, rmErr))
			}
		}
	}
	return removed, false, errors.Join(errs...)
}

func isSameAsOSTempDirInfo(dirInfo os.FileInfo) (bool, error) {
	if dirInfo == nil {
		return false, errors.New("objstore: staging root info is nil")
	}
	tmp := os.TempDir()
	if tmp == "" {
		return false, errors.New("objstore: os.TempDir returned empty path")
	}
	tmpInfo, errTmp := os.Stat(tmp)
	if errTmp != nil {
		if errors.Is(errTmp, os.ErrNotExist) {
			return false, nil
		}
		return false, fmt.Errorf("objstore: stat os.TempDir() %q: %w", tmp, errTmp)
	}
	return sameFileFunc(dirInfo, tmpInfo), nil
}

func isSameAsOSTempDir(dir string) (bool, error) {
	if dir == "" {
		return false, errors.New("objstore: staging root is empty")
	}
	dirInfo, errDir := os.Stat(dir)
	if errDir != nil {
		return false, fmt.Errorf("objstore: stat snapshot staging root %q: %w", dir, errDir)
	}
	return isSameAsOSTempDirInfo(dirInfo)
}

func verifyPathNotWithinSourceInfo(ctx context.Context, canonicalPath, resolvedDir, label string, srcDirInfo os.FileInfo) error {
	if srcDirInfo == nil {
		return nil
	}
	cur := filepath.Clean(canonicalPath)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		curInfo, err := os.Lstat(cur)
		if err != nil {
			return fmt.Errorf("objstore: stat snapshot staging root ancestor %q: %w", cur, err)
		}
		parent := filepath.Dir(cur)
		if parent != cur && curInfo.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("objstore: snapshot staging root %q changed during validation", label)
		}
		if sameFileFunc(curInfo, srcDirInfo) {
			return fmt.Errorf("objstore: snapshot staging root %q must not be equal to or inside source database directory %q", label, resolvedDir)
		}
		if parent == cur {
			break
		}
		cur = parent
	}
	return nil
}

func createAndValidateStagingRoot(ctx context.Context, stagingRoot, resolvedDir string, srcDirInfo os.FileInfo, preCheck *validatedStagingRootCheck) (string, *os.Root, os.FileInfo, error) {
	stagingRoot = filepath.Clean(stagingRoot)
	candidateResolved, err := resolvePathWithMissingTail(stagingRoot)
	if err != nil {
		return "", nil, nil, fmt.Errorf("objstore: resolve snapshot staging root %q: %w", stagingRoot, err)
	}
	if inside, relErr := isLexicallySameOrWithinDir(resolvedDir, candidateResolved); relErr != nil {
		return "", nil, nil, fmt.Errorf("objstore: validate snapshot staging root %q: %w", stagingRoot, relErr)
	} else if inside {
		return "", nil, nil, fmt.Errorf("objstore: snapshot staging root %q must not be equal to or inside source database directory %q", stagingRoot, resolvedDir)
	}
	abs, err := filepath.Abs(stagingRoot)
	if err != nil {
		return "", nil, nil, fmt.Errorf("objstore: resolve snapshot staging root %q: %w", stagingRoot, err)
	}
	var tail []string
	cur := abs
	var existingInfo os.FileInfo
	for {
		if err := ctx.Err(); err != nil {
			return "", nil, nil, err
		}
		info, statErr := os.Stat(cur)
		if statErr == nil {
			if !info.IsDir() {
				return "", nil, nil, fmt.Errorf("objstore: snapshot staging root ancestor %q is not a directory", cur)
			}
			existingInfo = info
			break
		}
		if !errors.Is(statErr, os.ErrNotExist) {
			return "", nil, nil, fmt.Errorf("objstore: stat snapshot staging root %q: %w", cur, statErr)
		}
		if linfo, lstatErr := os.Lstat(cur); lstatErr == nil && linfo.Mode()&os.ModeSymlink != 0 {
			return "", nil, nil, fmt.Errorf("objstore: snapshot staging root contains dangling symlink %q", cur)
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return "", nil, nil, fmt.Errorf("objstore: stat snapshot staging root %q: %w", cur, statErr)
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
	}
	resolvedExisting, err := filepath.EvalSymlinks(cur)
	if err != nil {
		return "", nil, nil, fmt.Errorf("objstore: resolve snapshot staging root %q: %w", cur, err)
	}
	if inside, relErr := isLexicallySameOrWithinDir(resolvedDir, resolvedExisting); relErr != nil {
		return "", nil, nil, fmt.Errorf("objstore: validate snapshot staging root %q: %w", stagingRoot, relErr)
	} else if inside {
		return "", nil, nil, fmt.Errorf("objstore: snapshot staging root %q must not be equal to or inside source database directory %q", stagingRoot, resolvedDir)
	}
	hooksDisabled := afterOpenValidatedStagingRootDirHook == nil && afterOpenStagingRootComponentHook == nil
	if len(tail) > 0 && (!hooksDisabled || !preCheck.matches(resolvedDir, srcDirInfo, resolvedExisting, existingInfo)) {
		if inside, relErr := isSameOrWithinDirCtx(ctx, resolvedDir, resolvedExisting); relErr != nil {
			return "", nil, nil, fmt.Errorf("objstore: validate snapshot staging root %q: %w", stagingRoot, relErr)
		} else if inside {
			return "", nil, nil, fmt.Errorf("objstore: snapshot staging root %q must not be equal to or inside source database directory %q", stagingRoot, resolvedDir)
		}
	}
	if srcDirInfo != nil {
		if sameFileFunc(existingInfo, srcDirInfo) {
			return "", nil, nil, fmt.Errorf("objstore: snapshot staging root %q must not be equal to or inside source database directory %q", stagingRoot, resolvedDir)
		}
		if err := verifyPathNotWithinSourceInfo(ctx, resolvedExisting, resolvedDir, stagingRoot, srcDirInfo); err != nil {
			return "", nil, nil, err
		}
	}
	var (
		rootHandle *os.Root
		rootInfo   os.FileInfo
	)
	if len(tail) > 0 {
		baseRoot, err := os.OpenRoot(resolvedExisting)
		if err != nil {
			return "", nil, nil, fmt.Errorf("objstore: open snapshot staging root base %q: %w", resolvedExisting, err)
		}
		defer baseRoot.Close()
		baseRootInfo, err := baseRoot.Stat(".")
		if err != nil {
			return "", nil, nil, fmt.Errorf("objstore: stat snapshot staging root base %q: %w", resolvedExisting, err)
		}
		if !sameFileFunc(existingInfo, baseRootInfo) {
			return "", nil, nil, fmt.Errorf("objstore: snapshot staging root base %q changed during validation", resolvedExisting)
		}
		if srcDirInfo != nil && sameFileFunc(baseRootInfo, srcDirInfo) {
			return "", nil, nil, fmt.Errorf("objstore: snapshot staging root %q must not be equal to or inside source database directory %q", stagingRoot, resolvedDir)
		}
		curRoot := baseRoot
		curPath := resolvedExisting
		closeCurRoot := func() {
			if curRoot != nil && curRoot != baseRoot {
				_ = curRoot.Close()
				curRoot = nil
			}
		}
		for i := len(tail) - 1; i >= 0; i-- {
			if err := ctx.Err(); err != nil {
				closeCurRoot()
				return "", nil, nil, err
			}
			part := tail[i]
			nextPath := filepath.Join(curPath, part)
			if err := curRoot.Mkdir(part, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
				closeCurRoot()
				return "", nil, nil, fmt.Errorf("objstore: create snapshot staging root %q: %w", nextPath, err)
			}
			entryInfo, lstatErr := curRoot.Lstat(part)
			if lstatErr != nil {
				closeCurRoot()
				return "", nil, nil, fmt.Errorf("objstore: stat snapshot staging root %q: %w", nextPath, lstatErr)
			}
			if !entryInfo.IsDir() || entryInfo.Mode()&os.ModeSymlink != 0 {
				closeCurRoot()
				return "", nil, nil, fmt.Errorf("objstore: snapshot staging root component %q is not a real directory", nextPath)
			}
			if srcDirInfo != nil && sameFileFunc(entryInfo, srcDirInfo) {
				closeCurRoot()
				return "", nil, nil, fmt.Errorf("objstore: snapshot staging root %q must not be equal to or inside source database directory %q", stagingRoot, resolvedDir)
			}
			nextRoot, openErr := curRoot.OpenRoot(part)
			if openErr != nil {
				closeCurRoot()
				if errors.Is(openErr, os.ErrPermission) {
					return "", nil, nil, fmt.Errorf("objstore: staging root %q must be readable for cleanup: %w", nextPath, openErr)
				}
				return "", nil, nil, fmt.Errorf("objstore: open snapshot staging root %q: %w", nextPath, openErr)
			}
			nextInfo, statErr := nextRoot.Stat(".")
			if statErr != nil {
				_ = nextRoot.Close()
				closeCurRoot()
				return "", nil, nil, fmt.Errorf("objstore: stat snapshot staging root %q: %w", nextPath, statErr)
			}
			if !nextInfo.IsDir() || !sameFileFunc(entryInfo, nextInfo) {
				_ = nextRoot.Close()
				closeCurRoot()
				return "", nil, nil, fmt.Errorf("objstore: snapshot staging root %q changed during validation", nextPath)
			}
			if srcDirInfo != nil && sameFileFunc(nextInfo, srcDirInfo) {
				_ = nextRoot.Close()
				closeCurRoot()
				return "", nil, nil, fmt.Errorf("objstore: snapshot staging root %q must not be equal to or inside source database directory %q", stagingRoot, resolvedDir)
			}
			closeCurRoot()
			curRoot = nextRoot
			curPath = nextPath
			rootInfo = nextInfo
			if afterOpenStagingRootComponentHook != nil {
				afterOpenStagingRootComponentHook(curPath)
			}
		}
		rootHandle = curRoot
	} else {
		rootHandle, err = os.OpenRoot(resolvedExisting)
		if err != nil {
			if errors.Is(err, os.ErrPermission) {
				return "", nil, nil, fmt.Errorf("objstore: staging root %q must be readable for cleanup: %w", resolvedExisting, err)
			}
			return "", nil, nil, fmt.Errorf("objstore: open snapshot staging root %q: %w", resolvedExisting, err)
		}
		rootInfo, err = rootHandle.Stat(".")
		if err != nil {
			_ = rootHandle.Close()
			return "", nil, nil, fmt.Errorf("objstore: stat snapshot staging root %q: %w", resolvedExisting, err)
		}
		if !sameFileFunc(existingInfo, rootInfo) {
			_ = rootHandle.Close()
			return "", nil, nil, fmt.Errorf("objstore: snapshot staging root %q changed during validation", resolvedExisting)
		}
		if srcDirInfo != nil && sameFileFunc(rootInfo, srcDirInfo) {
			_ = rootHandle.Close()
			return "", nil, nil, fmt.Errorf("objstore: snapshot staging root %q must not be equal to or inside source database directory %q", stagingRoot, resolvedDir)
		}
	}
	resolvedStageRoot, err := canonicalizeStagingRoot(stagingRoot)
	if err != nil {
		_ = rootHandle.Close()
		return "", nil, nil, err
	}
	if len(tail) > 0 || !hooksDisabled || !preCheck.matches(resolvedDir, srcDirInfo, resolvedStageRoot, rootInfo) {
		if inside, relErr := isSameOrWithinDirCtx(ctx, resolvedDir, resolvedStageRoot); relErr != nil {
			_ = rootHandle.Close()
			return "", nil, nil, fmt.Errorf("objstore: validate snapshot staging root %q: %w", stagingRoot, relErr)
		} else if inside {
			_ = rootHandle.Close()
			return "", nil, nil, fmt.Errorf("objstore: snapshot staging root %q must not be equal to or inside source database directory %q", stagingRoot, resolvedDir)
		}
	}
	if srcDirInfo != nil {
		if err := verifyPathNotWithinSourceInfo(ctx, resolvedStageRoot, resolvedDir, stagingRoot, srcDirInfo); err != nil {
			_ = rootHandle.Close()
			return "", nil, nil, err
		}
		if err := verifySourceDirIdentity(resolvedDir, srcDirInfo); err != nil {
			_ = rootHandle.Close()
			return "", nil, nil, err
		}
	}
	linfo, lerr := os.Lstat(resolvedStageRoot)
	if lerr != nil {
		_ = rootHandle.Close()
		return "", nil, nil, fmt.Errorf("objstore: stat snapshot staging root %q: %w", resolvedStageRoot, lerr)
	}
	if !linfo.IsDir() || linfo.Mode()&os.ModeSymlink != 0 || !sameFileFunc(linfo, rootInfo) {
		_ = rootHandle.Close()
		return "", nil, nil, fmt.Errorf("objstore: snapshot staging root %q changed during validation", resolvedStageRoot)
	}
	return resolvedStageRoot, rootHandle, rootInfo, nil
}

func openValidatedStagingRootDir(ctx context.Context, resolvedRoot string) (*os.Root, os.FileInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	linfo, err := os.Lstat(resolvedRoot)
	if err != nil {
		return nil, nil, fmt.Errorf("objstore: stat snapshot staging root %q: %w", resolvedRoot, err)
	}
	if !linfo.IsDir() || linfo.Mode()&os.ModeSymlink != 0 {
		return nil, nil, fmt.Errorf("objstore: snapshot staging root %q is not a real directory", resolvedRoot)
	}
	rootHandle, err := os.OpenRoot(resolvedRoot)
	if err != nil {
		if errors.Is(err, os.ErrPermission) {
			return nil, nil, fmt.Errorf("objstore: staging root %q must be readable for cleanup: %w", resolvedRoot, err)
		}
		return nil, nil, fmt.Errorf("objstore: open snapshot staging root %q: %w", resolvedRoot, err)
	}
	rootInfo, err := rootHandle.Stat(".")
	if err != nil {
		_ = rootHandle.Close()
		return nil, nil, fmt.Errorf("objstore: stat snapshot staging root %q: %w", resolvedRoot, err)
	}
	if !sameFileFunc(linfo, rootInfo) {
		_ = rootHandle.Close()
		return nil, nil, fmt.Errorf("objstore: snapshot staging root %q changed during validation", resolvedRoot)
	}
	return rootHandle, rootInfo, nil
}

func openValidatedStagingRoot(ctx context.Context, resolvedRoot, resolvedDir string, srcDirInfo os.FileInfo, preCheck *validatedStagingRootCheck) (string, *os.Root, os.FileInfo, error) {
	rootHandle, rootInfo, err := openValidatedStagingRootDir(ctx, resolvedRoot)
	if err != nil {
		return "", nil, nil, err
	}
	if afterOpenValidatedStagingRootDirHook != nil {
		afterOpenValidatedStagingRootDirHook(resolvedRoot)
	}
	if srcDirInfo != nil && sameFileFunc(rootInfo, srcDirInfo) {
		_ = rootHandle.Close()
		return "", nil, nil, fmt.Errorf("objstore: snapshot staging root %q must not be equal to or inside source database directory %q", resolvedRoot, resolvedDir)
	}
	canonicalRoot, err := canonicalizeStagingRoot(resolvedRoot)
	if err != nil {
		_ = rootHandle.Close()
		return "", nil, nil, err
	}
	if afterOpenValidatedStagingRootDirHook != nil || !preCheck.matches(resolvedDir, srcDirInfo, canonicalRoot, rootInfo) {
		if inside, relErr := isSameOrWithinDirCtx(ctx, resolvedDir, canonicalRoot); relErr != nil {
			_ = rootHandle.Close()
			return "", nil, nil, fmt.Errorf("objstore: validate snapshot staging root %q: %w", resolvedRoot, relErr)
		} else if inside {
			_ = rootHandle.Close()
			return "", nil, nil, fmt.Errorf("objstore: snapshot staging root %q must not be equal to or inside source database directory %q", resolvedRoot, resolvedDir)
		}
	}
	if srcDirInfo != nil {
		if err := verifyPathNotWithinSourceInfo(ctx, canonicalRoot, resolvedDir, resolvedRoot, srcDirInfo); err != nil {
			_ = rootHandle.Close()
			return "", nil, nil, err
		}
		if err := verifySourceDirIdentity(resolvedDir, srcDirInfo); err != nil {
			_ = rootHandle.Close()
			return "", nil, nil, err
		}
	}
	origLinfo, err := os.Lstat(resolvedRoot)
	if err != nil {
		_ = rootHandle.Close()
		return "", nil, nil, fmt.Errorf("objstore: stat snapshot staging root %q: %w", resolvedRoot, err)
	}
	if !origLinfo.IsDir() || origLinfo.Mode()&os.ModeSymlink != 0 || !sameFileFunc(origLinfo, rootInfo) {
		_ = rootHandle.Close()
		return "", nil, nil, fmt.Errorf("objstore: snapshot staging root %q changed during validation", resolvedRoot)
	}
	linfo, err := os.Lstat(canonicalRoot)
	if err != nil {
		_ = rootHandle.Close()
		return "", nil, nil, fmt.Errorf("objstore: stat snapshot staging root %q: %w", canonicalRoot, err)
	}
	if !linfo.IsDir() || linfo.Mode()&os.ModeSymlink != 0 || !sameFileFunc(linfo, rootInfo) {
		_ = rootHandle.Close()
		return "", nil, nil, fmt.Errorf("objstore: snapshot staging root %q changed during validation", canonicalRoot)
	}
	return canonicalRoot, rootHandle, rootInfo, nil
}

var removeEmptyStageDirInRootFunc = func(root *os.Root, base string) error {
	return root.Remove(base)
}

func removeEmptyStageDirInRoot(stagingRoot *os.Root, stageBase string, expectedInfo os.FileInfo) error {
	if stagingRoot == nil || stageBase == "" {
		return nil
	}
	curInfo, err := stagingRoot.Lstat(stageBase)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if !curInfo.IsDir() || curInfo.Mode()&os.ModeSymlink != 0 {
		return nil
	}
	if expectedInfo != nil && !sameFileFunc(curInfo, expectedInfo) {
		return nil
	}
	if err := removeEmptyStageDirInRootFunc(stagingRoot, stageBase); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func rollbackAllocatedStageInRoot(stagingRoot *os.Root, stagingRootPath, stageBase, lockBase string, candRoot *os.Root, expectedInfo os.FileInfo, nonce string, lockInfo os.FileInfo) error {
	if lockInfo != nil && lockBase != "" && nonce != "" && stageDirLockSupported {
		if candRoot != nil {
			_ = candRoot.Close()
		}
		finalBase := strings.TrimSuffix(lockBase, ".lock")
		_, _, rmErr := removePendingStageDirViaQuarantineInRoot(stagingRoot, stagingRootPath, stageBase, finalBase, expectedInfo, nonce, lockInfo)
		return rmErr
	}
	var clearErr error
	if candRoot != nil {
		if lockInfo != nil {
			// Clear non-nonce scaffold first, then remove nonce right before rmdir.
			_ = candRoot.RemoveAll("data")
			_ = candRoot.Remove(stageNonceFileName)
		} else {
			clearErr = clearRootContents(candRoot)
		}
		_ = candRoot.Close()
	}
	if stagingRoot != nil && stageBase != "" {
		rmErr := removeEmptyStageDirInRoot(stagingRoot, stageBase, expectedInfo)
		if rmErr != nil {
			// Retain sibling owner lock and best-effort restore nonce so
			// SweepStaleSnapshotStageDirs can still verify two-way ownership.
			if lockInfo != nil && nonce != "" {
				if reopen, openErr := stagingRoot.OpenRoot(stageBase); openErr == nil {
					if info, statErr := reopen.Stat("."); statErr == nil && (expectedInfo == nil || sameFileFunc(info, expectedInfo)) {
						if nf, createErr := reopen.OpenFile(stageNonceFileName, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600); createErr == nil {
							_, _ = nf.WriteString(nonce + "\n")
							_ = nf.Sync()
							_ = nf.Close()
						}
					}
					_ = reopen.Close()
				}
			}
			return errors.Join(clearErr, rmErr)
		}
		if lockInfo != nil && lockBase != "" {
			_ = removeStageOwnerLockInRoot(stagingRoot, lockBase, lockInfo)
		}
	}
	return clearErr
}

func newLocklessStageRetryCleanup(stageRootDir string, expectedInfo os.FileInfo, onCleanupError func(error)) func() {
	var (
		mu   sync.Mutex
		done bool
	)
	return func() {
		mu.Lock()
		if done {
			mu.Unlock()
			return
		}
		var reportErr error
		linfo, statErr := os.Lstat(stageRootDir)
		switch {
		case errors.Is(statErr, os.ErrNotExist):
			done = true
		case statErr != nil:
			reportErr = statErr
		case !linfo.IsDir() || linfo.Mode()&os.ModeSymlink != 0 || (expectedInfo != nil && !sameFileFunc(linfo, expectedInfo)):
			// Replaced by an unrelated entry; preserve the replacement and report.
			reportErr = fmt.Errorf("objstore: stage directory %q changed; skipped removal", stageRootDir)
		default:
			parentRoot, openErr := os.OpenRoot(filepath.Dir(stageRootDir))
			if openErr != nil {
				if errors.Is(openErr, os.ErrNotExist) {
					done = true
				} else {
					reportErr = openErr
				}
			} else {
				base := filepath.Base(stageRootDir)
				var clearErr error
				if candRoot, openCandErr := parentRoot.OpenRoot(base); openCandErr == nil {
					if candInfo, candStatErr := candRoot.Stat("."); candStatErr == nil && (expectedInfo == nil || sameFileFunc(candInfo, expectedInfo)) {
						clearErr = clearRootContents(candRoot)
					}
					_ = candRoot.Close()
				} else if !errors.Is(openCandErr, os.ErrNotExist) {
					clearErr = openCandErr
				}
				rmErr := removeEmptyStageDirInRoot(parentRoot, base, expectedInfo)
				_ = parentRoot.Close()
				if rmErr != nil || clearErr != nil {
					reportErr = errors.Join(clearErr, rmErr)
				} else {
					done = true
				}
			}
		}
		mu.Unlock()
		if reportErr != nil && onCleanupError != nil {
			onCleanupError(reportErr)
		}
	}
}

func rollbackPublishedStageInRoot(stagingRoot *os.Root, stageDir, stageBase, lockBase string, expectedInfo os.FileInfo, nonce string, lockInfo os.FileInfo) {
	if stagingRoot == nil || stageBase == "" {
		return
	}
	var rmOwnerLock func() error
	if lockInfo != nil && lockBase != "" {
		rmOwnerLock = func() error {
			return removeStageOwnerLockInRoot(stagingRoot, lockBase, lockInfo)
		}
	}
	res, rmErr := removeStageDirContentsThenDirStateInRoot(stagingRoot, stageDir, stageBase, expectedInfo, nonce, rmOwnerLock)
	if rmErr == nil && res.absent && !res.lockRemoved && rmOwnerLock != nil {
		_ = rmOwnerLock()
	}
}

func allocStageDirInRoot(stagingRoot *os.Root, prefix string) (string, *os.Root, os.FileInfo, error) {
	if stagingRoot == nil {
		return "", nil, nil, errors.New("objstore: nil staging root handle")
	}
	var raw [8]byte
	for attempt := 0; attempt < 64; attempt++ {
		if _, err := rand.Read(raw[:]); err != nil {
			return "", nil, nil, err
		}
		base := prefix + hex.EncodeToString(raw[:])
		if err := stagingRoot.Mkdir(base, 0o700); err != nil {
			if errors.Is(err, os.ErrExist) {
				continue
			}
			return "", nil, nil, err
		}
		linfo, lerr := stagingRoot.Lstat(base)
		if lerr != nil {
			return "", nil, nil, lerr
		}
		if !linfo.IsDir() || linfo.Mode()&os.ModeSymlink != 0 {
			return "", nil, nil, fmt.Errorf("objstore: allocated snapshot stage entry %q is not a directory", base)
		}
		candRoot, openErr := stagingRoot.OpenRoot(base)
		if openErr != nil {
			_ = removeEmptyStageDirInRoot(stagingRoot, base, linfo)
			return "", nil, nil, openErr
		}
		openedInfo, statErr := candRoot.Stat(".")
		if statErr != nil || !sameFileFunc(openedInfo, linfo) {
			_ = candRoot.Close()
			_ = removeEmptyStageDirInRoot(stagingRoot, base, linfo)
			if statErr != nil {
				return "", nil, nil, statErr
			}
			return "", nil, nil, fmt.Errorf("objstore: snapshot stage dir %q changed during allocation", base)
		}
		return base, candRoot, openedInfo, nil
	}
	return "", nil, nil, errors.New("objstore: failed to allocate unique snapshot stage directory name")
}

func resolvePathWithMissingTail(p string) (string, error) {
	abs, err := filepath.Abs(filepath.Clean(p))
	if err != nil {
		return "", err
	}
	var tail []string
	cur := abs
	for {
		resolved, err := filepath.EvalSymlinks(cur)
		if err == nil {
			out := filepath.Clean(resolved)
			for i := len(tail) - 1; i >= 0; i-- {
				out = filepath.Join(out, tail[i])
			}
			return filepath.Clean(out), nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return "", err
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
	}
}

func hasDistinctWindowsVolumes(baseVol, targetVol string) bool {
	return (baseVol != "" || targetVol != "") && !strings.EqualFold(baseVol, targetVol)
}

type validatedStagingRootCheck struct {
	resolvedDir  string
	baseInfo     os.FileInfo
	existingPath string
	existingInfo os.FileInfo
}

func (v *validatedStagingRootCheck) matches(resolvedDir string, srcDirInfo os.FileInfo, existingPath string, existingInfo os.FileInfo) bool {
	if v == nil || v.baseInfo == nil || srcDirInfo == nil || v.existingInfo == nil || existingInfo == nil {
		return false
	}
	return v.resolvedDir == filepath.Clean(resolvedDir) &&
		v.existingPath == filepath.Clean(existingPath) &&
		sameFileFunc(v.baseInfo, srcDirInfo) &&
		sameFileFunc(v.existingInfo, existingInfo)
}

var onStagingDescendantWalkForTest func(baseDir, targetDir string)

func isLexicallySameOrWithinDir(baseClean, targetClean string) (bool, error) {
	baseClean = filepath.Clean(baseClean)
	targetClean = filepath.Clean(targetClean)
	if hasDistinctWindowsVolumes(filepath.VolumeName(baseClean), filepath.VolumeName(targetClean)) {
		return false, nil
	}
	rel, err := filepath.Rel(baseClean, targetClean)
	if err != nil {
		return false, err
	}
	if rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))) {
		return true, nil
	}
	return false, nil
}

func isSameOrWithinDir(baseDir, targetDir string) (bool, error) {
	return isSameOrWithinDirCtx(context.Background(), baseDir, targetDir)
}

func isSameOrWithinDirCtx(ctx context.Context, baseDir, targetDir string) (bool, error) {
	inside, _, err := isSameOrWithinDirWithProofCtx(ctx, baseDir, targetDir)
	return inside, err
}

func isSameOrWithinDirWithProofCtx(ctx context.Context, baseDir, targetDir string) (bool, *validatedStagingRootCheck, error) {
	if err := ctx.Err(); err != nil {
		return false, nil, err
	}
	baseClean := filepath.Clean(baseDir)
	targetClean := filepath.Clean(targetDir)
	if inside, err := isLexicallySameOrWithinDir(baseClean, targetClean); err != nil {
		return false, nil, err
	} else if inside {
		return true, nil, nil
	}
	// Always compare directory identities across existing ancestors AND
	// database descendant directories so case-insensitive aliases (e.g.
	// /data/Store vs /data/store/staging), Windows SUBST drive aliases, and
	// bind mounts of database child directories at disjoint paths are all
	// rejected even when lexical paths differ.
	baseInfo, err := os.Stat(baseClean)
	if err != nil {
		return false, nil, nil
	}
	var (
		targetAncestors []os.FileInfo
		existingPath    string
		existingInfo    os.FileInfo
	)
	cur := targetClean
	for {
		if err := ctx.Err(); err != nil {
			return false, nil, err
		}
		curInfo, statErr := os.Stat(cur)
		if statErr == nil {
			if sameFileFunc(curInfo, baseInfo) {
				return true, nil, nil
			}
			if existingInfo == nil {
				existingPath = cur
				existingInfo = curInfo
			}
			targetAncestors = append(targetAncestors, curInfo)
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return false, nil, statErr
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}
	if len(targetAncestors) == 0 || !baseInfo.IsDir() {
		return false, nil, nil
	}
	if onStagingDescendantWalkForTest != nil {
		onStagingDescendantWalkForTest(baseClean, targetClean)
	}
	matched := false
	walkErr := filepath.WalkDir(baseClean, func(p string, entry fs.DirEntry, wErr error) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if wErr != nil {
			if errors.Is(wErr, os.ErrNotExist) {
				return nil
			}
			return wErr
		}
		if p == baseClean || !entry.IsDir() {
			return nil
		}
		info, infoErr := entry.Info()
		if infoErr != nil {
			if errors.Is(infoErr, os.ErrNotExist) {
				return nil
			}
			return infoErr
		}
		for _, anc := range targetAncestors {
			if sameFileFunc(anc, info) {
				matched = true
				return fs.SkipAll
			}
		}
		return nil
	})
	if walkErr != nil {
		return false, nil, walkErr
	}
	if matched {
		return true, nil, nil
	}
	var proof *validatedStagingRootCheck
	if existingInfo != nil && existingInfo.IsDir() {
		proof = &validatedStagingRootCheck{
			resolvedDir:  baseClean,
			baseInfo:     baseInfo,
			existingPath: existingPath,
			existingInfo: existingInfo,
		}
	}
	return false, proof, nil
}

var checkUnfinishedIndexSwapForStage = checkNoUnfinishedIndexSwap

func checkNoUnfinishedIndexSwap(dir string) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	return checkNoUnfinishedIndexSwapInRoot(root)
}

func checkNoUnfinishedIndexSwapInRoot(srcRoot *os.Root) error {
	if srcRoot == nil {
		return errors.New("objstore: nil source root handle")
	}
	for _, name := range indexSwapArtifactNames {
		if _, err := srcRoot.Lstat(name); err == nil {
			return fmt.Errorf("%w: %s", errUnfinishedIndexSwap, name)
		} else if !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}

func openBoundSourceRoot(resolvedDir string) (*os.Root, os.FileInfo, error) {
	linfo, err := os.Lstat(resolvedDir)
	if err != nil {
		return nil, nil, fmt.Errorf("objstore: stat snapshot source %q: %w", resolvedDir, err)
	}
	if !linfo.IsDir() || linfo.Mode()&os.ModeSymlink != 0 {
		return nil, nil, fmt.Errorf("objstore: snapshot source %q is not a real directory", resolvedDir)
	}
	root, err := os.OpenRoot(resolvedDir)
	if err != nil {
		return nil, nil, fmt.Errorf("objstore: open snapshot source %q: %w", resolvedDir, err)
	}
	info, err := root.Stat(".")
	if err != nil {
		_ = root.Close()
		return nil, nil, fmt.Errorf("objstore: stat snapshot source %q: %w", resolvedDir, err)
	}
	if !info.IsDir() || !sameFileFunc(linfo, info) {
		_ = root.Close()
		return nil, nil, fmt.Errorf("%w: snapshot source %q changed during open", errSnapshotSourceChanged, resolvedDir)
	}
	return root, info, nil
}

func verifySourceDirIdentity(resolvedDir string, expectedInfo os.FileInfo) error {
	if expectedInfo == nil {
		return errors.New("objstore: missing expected snapshot source identity")
	}
	cur, err := os.Lstat(resolvedDir)
	if err != nil {
		return fmt.Errorf("objstore: verify snapshot source %q: %w", resolvedDir, err)
	}
	if !cur.IsDir() || cur.Mode()&os.ModeSymlink != 0 || !sameFileFunc(cur, expectedInfo) {
		return fmt.Errorf("%w: snapshot source %q was replaced during staging", errSnapshotSourceChanged, resolvedDir)
	}
	return nil
}

type cappedReader struct {
	r     io.Reader
	limit int64
	read  int64
}

func (c *cappedReader) Read(p []byte) (int, error) {
	if c.limit > 0 && c.read >= c.limit {
		var probe [1]byte
		n, err := c.r.Read(probe[:])
		if n > 0 {
			return 0, fmt.Errorf("objstore: validity marker exceeds maximum size %d bytes", c.limit)
		}
		return 0, err
	}
	if c.limit > 0 && int64(len(p)) > c.limit-c.read {
		p = p[:c.limit-c.read]
	}
	n, err := c.r.Read(p)
	c.read += int64(n)
	return n, err
}

const (
	maxValidityMarkerJSONDepth = 64
)

func skipJSONValue(dec *json.Decoder, depth int) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return nil
	}
	depth++
	if depth > maxValidityMarkerJSONDepth {
		return fmt.Errorf("JSON nesting depth exceeds maximum %d", maxValidityMarkerJSONDepth)
	}
	switch delim {
	case '[':
		for dec.More() {
			if err := skipJSONValue(dec, depth); err != nil {
				return err
			}
		}
		end, err := dec.Token()
		if err != nil {
			return err
		}
		if end != json.Delim(']') {
			return fmt.Errorf("unexpected JSON token %v, want ]", end)
		}
		return nil
	case '{':
		for dec.More() {
			k, err := dec.Token()
			if err != nil {
				return err
			}
			if _, ok := k.(string); !ok {
				return fmt.Errorf("expected JSON object key, got %T", k)
			}
			if err := skipJSONValue(dec, depth); err != nil {
				return err
			}
		}
		end, err := dec.Token()
		if err != nil {
			return err
		}
		if end != json.Delim('}') {
			return fmt.Errorf("unexpected JSON token %v, want }", end)
		}
		return nil
	default:
		return fmt.Errorf("unexpected JSON delimiter %v", delim)
	}
}

func checkRemoteMarkerArray(dec *json.Decoder, field string, depth int) (bool, error) {
	tok, err := dec.Token()
	if err != nil {
		return false, err
	}
	if tok == nil {
		return false, nil
	}
	if tok != json.Delim('[') {
		return false, fmt.Errorf("expected JSON array or null for %s, got %v", field, tok)
	}
	depth++
	if depth > maxValidityMarkerJSONDepth {
		return false, fmt.Errorf("JSON nesting depth exceeds maximum %d", maxValidityMarkerJSONDepth)
	}
	nonEmpty := false
	for dec.More() {
		nonEmpty = true
		if err := skipJSONValue(dec, depth); err != nil {
			return false, err
		}
	}
	end, err := dec.Token()
	if err != nil {
		return false, err
	}
	if end != json.Delim(']') {
		return false, fmt.Errorf("unexpected JSON token %v, want ]", end)
	}
	return nonEmpty, nil
}

func inspectValidityMarker(r io.Reader) (remoteBacked bool, hybrid bool, err error) {
	dec := json.NewDecoder(&cappedReader{r: r, limit: maxValidityMarkerBytes})
	tok, err := dec.Token()
	if err != nil {
		return false, false, err
	}
	if tok != json.Delim('{') {
		return false, false, fmt.Errorf("expected JSON object, got %v", tok)
	}
	var (
		remoteBackedExplicit  bool
		remoteBackedVal       bool
		hybridVal             bool
		hasRemoteRefs         bool
		hasLegacyRemoteDigest bool
	)
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return false, false, err
		}
		key, ok := keyTok.(string)
		if !ok {
			return false, false, fmt.Errorf("expected JSON object key, got %T", keyTok)
		}
		switch {
		case strings.EqualFold(key, "remote_backed"):
			valTok, err := dec.Token()
			if err != nil {
				return false, false, err
			}
			if b, ok := valTok.(bool); ok {
				remoteBackedExplicit = true
				if b {
					remoteBackedVal = true
				}
			} else if valTok != nil {
				return false, false, fmt.Errorf("expected bool for remote_backed, got %T", valTok)
			}
		case strings.EqualFold(key, "hybrid"):
			valTok, err := dec.Token()
			if err != nil {
				return false, false, err
			}
			if b, ok := valTok.(bool); ok {
				if b {
					hybridVal = true
				}
			} else if valTok != nil {
				return false, false, fmt.Errorf("expected bool for hybrid, got %T", valTok)
			}
		case strings.EqualFold(key, "remote_segments"), strings.EqualFold(key, "remote_column_assets"):
			nonEmpty, err := checkRemoteMarkerArray(dec, key, 1)
			if err != nil {
				return false, false, err
			}
			if nonEmpty {
				hasRemoteRefs = true
			}
		case strings.EqualFold(key, "meta_sha256"), strings.EqualFold(key, "manifest_sha256"):
			valTok, err := dec.Token()
			if err != nil {
				return false, false, err
			}
			if s, ok := valTok.(string); ok {
				if strings.TrimSpace(s) != "" {
					hasLegacyRemoteDigest = true
				}
			} else if valTok != nil {
				return false, false, fmt.Errorf("expected string for %s, got %T", key, valTok)
			}
		default:
			if err := skipJSONValue(dec, 1); err != nil {
				return false, false, err
			}
		}
	}
	end, err := dec.Token()
	if err != nil {
		return false, false, err
	}
	if end != json.Delim('}') {
		return false, false, fmt.Errorf("expected }, got %v", end)
	}
	if trailing, err := dec.Token(); err != io.EOF {
		if err != nil {
			return false, false, err
		}
		return false, false, fmt.Errorf("unexpected trailing JSON token %v", trailing)
	}
	remoteBacked = remoteBackedVal || hybridVal || hasRemoteRefs || (!remoteBackedExplicit && hasLegacyRemoteDigest)
	return remoteBacked, hybridVal, nil
}

func checkValidityMarkerRemoteBacked(r io.Reader) (bool, error) {
	remoteBacked, _, err := inspectValidityMarker(r)
	return remoteBacked, err
}

func inspectLocalValidityMarkerInRoot(srcRoot *os.Root) (exists bool, remoteBacked bool, hybrid bool, err error) {
	f, exists, err := openOptionalRegularFileInRoot(srcRoot, validityMarkerFileName)
	if err != nil || !exists {
		return exists, false, false, err
	}
	defer f.Close()
	if maxValidityMarkerBytes > 0 {
		if info, statErr := f.Stat(); statErr == nil && info.Size() > maxValidityMarkerBytes {
			return true, false, false, fmt.Errorf("exceeds maximum size %d bytes", maxValidityMarkerBytes)
		}
	}
	remoteBacked, hybrid, err = inspectValidityMarker(f)
	if err != nil {
		return true, false, false, err
	}
	return true, remoteBacked, hybrid, nil
}

func inspectLocalValidityMarker(dir string) (exists bool, remoteBacked bool, hybrid bool, err error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return false, false, false, err
	}
	defer root.Close()
	return inspectLocalValidityMarkerInRoot(root)
}

func checkLocalMaterializedSnapshot(dir string) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return fmt.Errorf("objstore: read validity marker in %q: %w", dir, err)
	}
	defer root.Close()
	return checkLocalMaterializedSnapshotInRoot(root, dir)
}

func checkLocalMaterializedSnapshotInRoot(srcRoot *os.Root, dir string) error {
	exists, remoteBacked, _, err := inspectLocalValidityMarkerInRoot(srcRoot)
	if err != nil {
		return fmt.Errorf("objstore: read validity marker in %q: %w", dir, err)
	}
	if !exists {
		return nil
	}
	if remoteBacked {
		return fmt.Errorf("objstore: snapshot source %q is remote-backed; materialize locally via RestoreSnapshot before staging", dir)
	}
	return nil
}

func checkNoUnrecoveredWALInRoot(ctx context.Context, srcRoot *os.Root, dir string, srcDirInfo os.FileInfo) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := verifySourceDirIdentity(dir, srcDirInfo); err != nil {
		return err
	}
	info, err := srcRoot.Lstat("wal")
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if info.Mode()&fs.ModeSymlink != 0 {
		return fmt.Errorf("%w: %q", errSnapshotSymlink, "wal")
	}
	if !info.IsDir() {
		return fmt.Errorf("objstore: private closed snapshot source %q contains unrecovered WAL files (wal)", dir)
	}
	if err := collectionwal.RequireCleanForOfflineMaintenanceInRootContext(ctx, srcRoot, dir); err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		return fmt.Errorf("objstore: private closed snapshot source %q contains unrecovered WAL files: %w", dir, err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := verifySourceDirIdentity(dir, srcDirInfo); err != nil {
		return err
	}
	var found string
	walkErr := walkRootEntries(ctx, srcRoot, "wal", func(relSlash string, entry fs.DirEntry) error {
		if entry.IsDir() {
			return nil
		}
		found = relSlash
		return fs.SkipAll
	})
	if walkErr != nil {
		return walkErr
	}
	if found != "" {
		return fmt.Errorf("objstore: private closed snapshot source %q contains unrecovered WAL files (%s)", dir, found)
	}
	return nil
}

func isMissingLockErr(err error) bool {
	var pe *fs.PathError
	return errors.As(err, &pe) && errors.Is(pe.Err, os.ErrNotExist) && filepath.Base(pe.Path) == snapshotStageLockFileName
}

func isMissingCanonicalIndexErr(err error) bool {
	var pe *fs.PathError
	return errors.As(err, &pe) && errors.Is(pe.Err, os.ErrNotExist) && filepath.Base(pe.Path) == "index.db"
}

func waitRetryBackoff(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func liveDBEncryptionKeyRing(d CheckpointDB) crypto.KeyRing {
	if d == nil {
		return nil
	}
	keyed, ok := d.(interface{ FrameCipher() *crypto.FrameCipher })
	if !ok {
		return nil
	}
	fc := keyed.FrameCipher()
	if fc == nil {
		return nil
	}
	return fc.Ring()
}

func verifyLiveDBDirMatches(d StageLiveDB, localDir string, srcDirInfo os.FileInfo) error {
	if d == nil {
		return nil
	}
	dbDir := d.Dir()
	if dbDir == "" {
		return errors.New("objstore: open DB has empty directory")
	}
	cleanDBDir := filepath.Clean(dbDir)
	cleanLocalDir := filepath.Clean(localDir)
	if srcDirInfo == nil || !srcDirInfo.IsDir() {
		return fmt.Errorf("objstore: missing bound directory identity for localDir %q", cleanLocalDir)
	}
	liveDirInfo := d.DirInfo()
	if liveDirInfo == nil || !liveDirInfo.IsDir() {
		return fmt.Errorf("objstore: open DB %q returned nil or non-directory DirInfo", cleanDBDir)
	}
	if !sameFileFunc(liveDirInfo, srcDirInfo) {
		return fmt.Errorf("objstore: localDir %q does not match open DB directory %q", cleanLocalDir, cleanDBDir)
	}
	return nil
}

var checkDurableRootSnapshotRebindSupported = db.CheckDurableRootSnapshotRebindSupported

// StageSnapshotDir optionally checkpoints opts.LiveDB (after verifying its
// directory matches dbDir) and materializes an isolated physical snapshot
// directory (copying metadata files, .log segments, and .tca column assets
// bounded to their captured size) so uploads never read a mutating live DB
// directory.
//
// Supported platforms: linux and darwin support locked/sweepable staging with
// atomic no-replace publication; Windows uses lockless staging; other Unix and
// unsupported targets without atomic no-replace rename support (FreeBSD,
// NetBSD, OpenBSD, AIX, Solaris, etc.) fail closed with errors.ErrUnsupported
// rather than leaving unreapable directories.
//
// When opts.StagingRoot is non-empty and distinct from os.TempDir() on linux or
// darwin, StageSnapshotDir probes atomic no-replace rename support on the
// staging-root filesystem before allocating any stage or owner lock, creates a
// temp wrapper directory with a sibling owner lock and per-stage nonce, and
// returns the pure "<stageRoot>/data" subdirectory as dir. On Windows or when
// the resolved root is os.TempDir(), no wrapper lock or nonce is created and
// the stage directory itself is returned directly. When opts.MaxBytes > 0,
// total copied bytes are bounded to opts.MaxBytes and the staging dir is
// cleaned up on overflow. Any db.PrepareSnapshot lock is released before
// returning so no store lock is held across remote network I/O. Closed
// encrypted stores are unsupported by verified closed-store staging because
// db.PrepareSnapshot opens the source without a key ring; missing-key errors
// fail closed without bypassing verification. When staging fails on a lockless
// stage (os.TempDir() or Windows) and cleanup fails transiently, cleanup may be
// returned non-nil alongside the error so the caller can retry removal. When a
// sibling owner lock exists, cleanup is nil on error and the owner lock is
// released so SweepStaleSnapshotStageDirs can reclaim it.
func StageSnapshotDir(ctx context.Context, dbDir string, opts StageDirOptions) (dir string, cleanup func(), err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return "", nil, err
	}
	if strings.TrimSpace(dbDir) == "" {
		return "", nil, errors.New("objstore: dbDir is empty")
	}
	if opts.MaxBytes < 0 {
		return "", nil, fmt.Errorf("objstore: MaxBytes must be >= 0, got %d", opts.MaxBytes)
	}
	if opts.EncryptionKeyRing != nil && opts.LiveDB == nil && !opts.PrivateClosed {
		return "", nil, fmt.Errorf("objstore: StageDirOptions.EncryptionKeyRing requires StageDirOptions.LiveDB or PrivateClosed: %w", errors.ErrUnsupported)
	}
	if err := checkDurableRootSnapshotRebindSupported(); err != nil {
		if !errors.Is(err, errors.ErrUnsupported) {
			return "", nil, fmt.Errorf("objstore: snapshot staging unsupported: %w: %w", errors.ErrUnsupported, err)
		}
		return "", nil, fmt.Errorf("objstore: snapshot staging unsupported: %w", err)
	}
	if err := checkSnapshotStagingPlatformSupported(); err != nil {
		return "", nil, err
	}
	stagingRoot := strings.TrimSpace(opts.StagingRoot)
	effectiveRoot := stagingRoot
	if effectiveRoot == "" {
		effectiveRoot = os.TempDir()
	}
	var (
		resolvedStagePreCheck string
		resolvedDBPreCheck    string
		stagingPreCheck       *validatedStagingRootCheck
	)
	if effectiveRoot != "" {
		effectiveRoot = filepath.Clean(effectiveRoot)
		// Reject staging roots (including the default OS temp dir) equal to or
		// beneath dbDir BEFORE running Checkpoint or creating any directory
		// inside dbDir.
		var resolveErr error
		resolvedStagePreCheck, resolveErr = resolvePathWithMissingTail(effectiveRoot)
		if resolveErr != nil {
			return "", nil, fmt.Errorf("objstore: resolve snapshot staging root %q: %w", effectiveRoot, resolveErr)
		}
		resolvedDBPreCheck, resolveErr = resolvePathWithMissingTail(dbDir)
		if resolveErr != nil {
			return "", nil, fmt.Errorf("objstore: resolve database directory %q: %w", dbDir, resolveErr)
		}
		inside, proof, relErr := isSameOrWithinDirWithProofCtx(ctx, resolvedDBPreCheck, resolvedStagePreCheck)
		if relErr != nil {
			return "", nil, fmt.Errorf("objstore: validate snapshot staging root %q against %q: %w", effectiveRoot, dbDir, relErr)
		}
		if inside {
			return "", nil, fmt.Errorf("objstore: snapshot staging root %q must not be equal to or inside source database directory %q", effectiveRoot, resolvedDBPreCheck)
		}
		stagingPreCheck = proof
	}
	if err := ctx.Err(); err != nil {
		return "", nil, err
	}
	absDir, err := filepath.Abs(filepath.Clean(dbDir))
	if err != nil {
		return "", nil, fmt.Errorf("objstore: resolve snapshot source %q: %w", dbDir, err)
	}
	resolvedDir, err := filepath.EvalSymlinks(absDir)
	if err != nil {
		return "", nil, fmt.Errorf("objstore: resolve snapshot source %q: %w", dbDir, err)
	}
	resolvedDir = filepath.Clean(resolvedDir)

	if effectiveRoot != "" && resolvedDir != resolvedDBPreCheck {
		// Re-validate against the resolved source DB directory BEFORE running
		// Checkpoint or creating any directory inside dbDir.
		inside, proof, relErr := isSameOrWithinDirWithProofCtx(ctx, resolvedDir, resolvedStagePreCheck)
		if relErr != nil {
			return "", nil, fmt.Errorf("objstore: validate snapshot staging root %q against %q: %w", effectiveRoot, resolvedDir, relErr)
		}
		if inside {
			return "", nil, fmt.Errorf("objstore: snapshot staging root %q must not be equal to or inside source database directory %q", effectiveRoot, resolvedDir)
		}
		stagingPreCheck = proof
	}
	if err := ctx.Err(); err != nil {
		return "", nil, err
	}
	srcRoot, srcDirInfo, err := openBoundSourceRoot(resolvedDir)
	if err != nil {
		return "", nil, err
	}
	defer srcRoot.Close()

	checkpointed := false
	if opts.LiveDB != nil {
		if err := verifyLiveDBDirMatches(opts.LiveDB, resolvedDir, srcDirInfo); err != nil {
			return "", nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return "", nil, err
	}
	if err := checkLocalMaterializedSnapshotInRoot(srcRoot, resolvedDir); err != nil {
		return "", nil, err
	}
	if opts.LiveDB != nil {
		// Probe LOCK_SH strictly via srcRoot before creating any staging
		// directory: read-only handles do not hold LOCK_EX and skip
		// checkpointing, while exclusive live writers checkpoint before
		// createAndValidateStagingRoot so any symlink redirect or cancellation
		// during Checkpoint leaves no stage dir.
		relProbe, locked, missing, lockErr := acquireSharedSourceLockInRoot(srcRoot, resolvedDir, srcDirInfo, snapshotStageLockFileName)
		if relProbe != nil {
			relProbe()
		}
		if lockErr == nil && !locked && !missing {
			if err := checkpointLiveDB(ctx, opts.LiveDB); err != nil {
				return "", nil, fmt.Errorf("objstore: checkpoint: %w", err)
			}
			checkpointed = true
		}
	}
	var (
		stagingRootHandle *os.Root
		stagingRootInfo   os.FileInfo
	)
	closeStagingRootHandle := func() {
		if stagingRootHandle != nil {
			_ = stagingRootHandle.Close()
			stagingRootHandle = nil
		}
	}
	defer closeStagingRootHandle()
	stagePreCheck := stagingPreCheck
	if checkpointed {
		stagePreCheck = nil
	}
	if stagingRoot != "" {
		resolvedStageRoot, rootHandle, rootInfo, err := createAndValidateStagingRoot(ctx, stagingRoot, resolvedDir, srcDirInfo, stagePreCheck)
		if err != nil {
			return "", nil, err
		}
		stagingRoot = resolvedStageRoot
		stagingRootHandle = rootHandle
		stagingRootInfo = rootInfo
	}
	mktempRoot := stagingRoot
	if mktempRoot == "" {
		resolvedTmp, err := canonicalizeStagingRoot(effectiveRoot)
		if err != nil {
			return "", nil, err
		}
		canonicalTmp, rootHandle, rootInfo, err := openValidatedStagingRoot(ctx, resolvedTmp, resolvedDir, srcDirInfo, stagePreCheck)
		if err != nil {
			return "", nil, err
		}
		mktempRoot = canonicalTmp
		stagingRootHandle = rootHandle
		stagingRootInfo = rootInfo
	}
	// Verify the validated staging root handle can be opened readable for
	// cleanup before creating any lockfile or stage directory (e.g., reject
	// owned mode-0300 roots early).
	if err := checkStagingRootReadableForCleanupInRoot(stagingRootHandle, mktempRoot); err != nil {
		return "", nil, err
	}
	if afterValidateStagingRootHook != nil {
		afterValidateStagingRootHook(mktempRoot)
	}
	// Hold shared staging-root lock around stage allocation + sibling owner
	// lock creation so sweepers (which take exclusive root lock) never observe
	// an unowned dir. Skip both locks and the wrapper layout on platforms
	// without staging directory locks or whenever the resolved root is the OS
	// temp directory (implicit, explicit, or symlink alias), matching
	// SweepStaleSnapshotStageDirs and avoiding cross-user 0600 root lock
	// conflicts in shared temp directories. If os.TempDir() cannot be resolved
	// or stat'd on a lock-capable platform with an explicit root, fail closed
	// instead of silently creating an unsweepable lockless stage.
	useLocks := false
	if stageDirLockSupported && stagingRoot != "" {
		sameAsTmp, err := isSameAsOSTempDirInfo(stagingRootInfo)
		if err != nil {
			return "", nil, err
		}
		useLocks = !sameAsTmp
	}
	lockRoot := ""
	var lockRootHandle *os.Root
	if useLocks {
		lockRoot = stagingRoot
		lockRootHandle = stagingRootHandle
	}
	releaseRoot, _, rootErr := acquireStagingRootLockInRoot(ctx, lockRootHandle, false)
	if rootErr != nil {
		return "", nil, fmt.Errorf("objstore: lock snapshot staging root %q: %w", stagingRoot, rootErr)
	}
	hasSiblingLock := useLocks
	if hasSiblingLock {
		if probeErr := checkStagingRootNoReplaceRenameInRoot(stagingRootHandle); probeErr != nil {
			releaseRoot()
			return "", nil, probeErr
		}
	}
	var (
		stageRootBase     string
		stageRootDir      string
		stageDir          string
		stageNonce        string
		allocatedRootInfo os.FileInfo
		stageLockInf      os.FileInfo
		stageWrapperRoot  *os.Root
		stageDirRoot      *os.Root
		unlockStage       = func() {}
	)
	for allocAttempt := 0; allocAttempt < maxStageDirAllocAttempts; allocAttempt++ {
		if !hasSiblingLock {
			candBase, candRoot, candRootInfo, mkErr := allocStageDirInRoot(stagingRootHandle, snapshotStageDirPrefix)
			if mkErr != nil {
				releaseRoot()
				return "", nil, fmt.Errorf("objstore: create snapshot stage dir: %w", mkErr)
			}
			candRootDir := filepath.Join(mktempRoot, candBase)
			stageRootBase = candBase
			allocatedRootInfo = candRootInfo
			stageRootDir = candRootDir
			stageDir = candRootDir
			stageDirRoot = candRoot
			break
		}
		pendingBase, candRoot, candRootInfo, mkErr := allocStageDirInRoot(stagingRootHandle, snapshotStagePendingDirPrefix)
		if mkErr != nil {
			releaseRoot()
			return "", nil, fmt.Errorf("objstore: create pending snapshot stage dir: %w", mkErr)
		}
		finalBase := snapshotStageDirPrefix + strings.TrimPrefix(pendingBase, snapshotStagePendingDirPrefix)
		lockBase := finalBase + ".lock"
		pendingRootDir := filepath.Join(mktempRoot, pendingBase)
		candRootDir := filepath.Join(mktempRoot, finalBase)
		if _, existsErr := stagingRootHandle.Lstat(finalBase); existsErr == nil {
			rollbackAllocatedStageInRoot(stagingRootHandle, mktempRoot, pendingBase, "", candRoot, candRootInfo, "", nil)
			continue
		} else if !errors.Is(existsErr, os.ErrNotExist) {
			rollbackAllocatedStageInRoot(stagingRootHandle, mktempRoot, pendingBase, "", candRoot, candRootInfo, "", nil)
			releaseRoot()
			return "", nil, fmt.Errorf("objstore: stat snapshot stage dir %q: %w", candRootDir, existsErr)
		}
		nonce, dirInfo, lockInfo, unlock, lockErr := acquireStageDirLockInRootFunc(stagingRootHandle, finalBase, candRoot, pendingRootDir)
		if lockErr != nil {
			rollbackAllocatedStageInRoot(stagingRootHandle, mktempRoot, pendingBase, "", candRoot, candRootInfo, "", nil)
			if errors.Is(lockErr, os.ErrExist) {
				// Existing sibling owner file collided; leave it untouched and allocate a new name.
				continue
			}
			releaseRoot()
			return "", nil, fmt.Errorf("objstore: lock snapshot stage dir %q: %w", candRootDir, lockErr)
		}
		rollbackCand := func(releaseRootLock bool) {
			rollbackAllocatedStageInRoot(stagingRootHandle, mktempRoot, pendingBase, lockBase, candRoot, candRootInfo, nonce, lockInfo)
			if releaseRootLock {
				releaseRoot()
			}
			unlock()
		}
		if dirInfo == nil || !sameFileFunc(dirInfo, candRootInfo) {
			rollbackCand(true)
			return "", nil, fmt.Errorf("objstore: snapshot stage dir %q changed while acquiring owner lock", candRootDir)
		}
		if mkDataErr := candRoot.Mkdir("data", 0o700); mkDataErr != nil {
			rollbackCand(true)
			return "", nil, fmt.Errorf("objstore: create snapshot stage data dir %q: %w", filepath.Join(candRootDir, "data"), mkDataErr)
		}
		dataRoot, openDataErr := candRoot.OpenRoot("data")
		if openDataErr != nil {
			rollbackCand(true)
			return "", nil, fmt.Errorf("objstore: open snapshot stage data dir %q: %w", filepath.Join(candRootDir, "data"), openDataErr)
		}
		if syncErr := syncRootDir(candRoot); syncErr != nil {
			_ = dataRoot.Close()
			rollbackCand(true)
			return "", nil, fmt.Errorf("objstore: sync snapshot stage wrapper %q: %w", candRootDir, syncErr)
		}
		if published, pubErr := publishPendingStageDirInRootFunc(stagingRootHandle, pendingBase, finalBase, candRootInfo); pubErr != nil {
			_ = dataRoot.Close()
			if !published {
				if errors.Is(pubErr, os.ErrExist) {
					rollbackCand(false)
					continue
				}
				rollbackCand(true)
				return "", nil, fmt.Errorf("objstore: publish snapshot stage dir %q: %w", candRootDir, pubErr)
			}
			// Rename succeeded before Sync failed: roll back finalBase with
			// identity verification and retain ownership evidence if removal fails.
			_ = candRoot.Close()
			rollbackPublishedStageInRoot(stagingRootHandle, candRootDir, finalBase, lockBase, dirInfo, nonce, lockInfo)
			releaseRoot()
			unlock()
			return "", nil, fmt.Errorf("objstore: publish snapshot stage dir %q: %w", candRootDir, pubErr)
		}
		stageRootBase = finalBase
		stageRootDir = candRootDir
		stageDir = filepath.Join(candRootDir, "data")
		stageNonce = nonce
		allocatedRootInfo = dirInfo
		stageLockInf = lockInfo
		stageWrapperRoot = candRoot
		stageDirRoot = dataRoot
		unlockStage = unlock
		break
	}
	if stageRootDir == "" {
		releaseRoot()
		return "", nil, fmt.Errorf("objstore: failed to allocate unique snapshot stage dir and owner lock after %d attempts", maxStageDirAllocAttempts)
	}
	closeStageWrapperRoot := func() {
		if stageWrapperRoot != nil {
			_ = stageWrapperRoot.Close()
			stageWrapperRoot = nil
		}
	}
	closeStageDirRoot := func() {
		if stageDirRoot != nil {
			_ = stageDirRoot.Close()
			stageDirRoot = nil
		}
	}
	rollbackAllocatedStage := func() func() {
		// Close open *os.Root handles before removing directories (required on Windows).
		var rmErr error
		if stageWrapperRoot != nil {
			closeStageDirRoot()
			closeStageWrapperRoot()
			if hasSiblingLock && stageNonce != "" && stageRootBase != "" {
				rollbackPublishedStageInRoot(stagingRootHandle, stageRootDir, stageRootBase, stageRootBase+".lock", allocatedRootInfo, stageNonce, stageLockInf)
			} else {
				rmErr = rollbackAllocatedStageInRoot(stagingRootHandle, mktempRoot, stageRootBase, stageRootBase+".lock", nil, allocatedRootInfo, stageNonce, stageLockInf)
			}
		} else {
			rmErr = rollbackAllocatedStageInRoot(stagingRootHandle, mktempRoot, stageRootBase, "", stageDirRoot, allocatedRootInfo, "", nil)
			stageDirRoot = nil
		}
		releaseRoot()
		closeStagingRootHandle()
		unlockStage()
		if rmErr != nil {
			if opts.OnCleanupError != nil {
				opts.OnCleanupError(rmErr)
			}
			if !hasSiblingLock && stageRootDir != "" {
				return newLocklessStageRetryCleanup(stageRootDir, allocatedRootInfo, opts.OnCleanupError)
			}
		}
		return nil
	}
	if curStagingRoot, rootStatErr := stageDirLstatFunc(mktempRoot); rootStatErr != nil {
		retryCleanup := rollbackAllocatedStage()
		return "", retryCleanup, fmt.Errorf("%w: stat %q: %w", errSnapshotStageDirChanged, mktempRoot, rootStatErr)
	} else if !curStagingRoot.IsDir() || !sameFileFunc(curStagingRoot, stagingRootInfo) {
		retryCleanup := rollbackAllocatedStage()
		return "", retryCleanup, fmt.Errorf("%w: staging root %q replaced during allocation", errSnapshotStageDirChanged, mktempRoot)
	}
	stageRootInfo, statErr := stageDirLstatFunc(stageRootDir)
	if statErr != nil {
		retryCleanup := rollbackAllocatedStage()
		return "", retryCleanup, fmt.Errorf("objstore: stat snapshot stage dir %q: %w", stageRootDir, statErr)
	}
	if allocatedRootInfo != nil && !sameFileFunc(stageRootInfo, allocatedRootInfo) {
		retryCleanup := rollbackAllocatedStage()
		return "", retryCleanup, fmt.Errorf("objstore: snapshot stage dir %q changed during allocation", stageRootDir)
	}
	stageDirInfo := stageRootInfo
	if stageDir != stageRootDir {
		stageDirInfo, statErr = stageDirLstatFunc(stageDir)
		if statErr != nil {
			retryCleanup := rollbackAllocatedStage()
			return "", retryCleanup, fmt.Errorf("objstore: stat snapshot stage data dir %q: %w", stageDir, statErr)
		}
	}
	if openedDataInfo, openStatErr := stageDirRoot.Stat("."); openStatErr != nil || !sameFileFunc(openedDataInfo, stageDirInfo) {
		retryCleanup := rollbackAllocatedStage()
		if openStatErr != nil {
			return "", retryCleanup, fmt.Errorf("objstore: stat opened snapshot stage data dir %q: %w", stageDir, openStatErr)
		}
		return "", retryCleanup, fmt.Errorf("objstore: snapshot stage data dir %q changed during allocation", stageDir)
	}
	closeStageWrapperRoot()
	releaseRoot()
	closeStagingRootHandle()
	type orphanQuarantineWrapper struct {
		dir  string
		info os.FileInfo
	}
	var (
		cleanupMu          sync.Mutex
		dirRemoved         bool
		lockRemoved        = !hasSiblingLock
		handedOffToSweeper bool
		reapDir            string
		reapEntry          string
		reapDirInfo        os.FileInfo
		orphanWrappers     []orphanQuarantineWrapper
	)
	lockPath := stageOwnerLockPath(stageRootDir)
	cleanupWithCtx := func(cleanCtx context.Context) {
		var reportErr error
		cleanupMu.Lock()
		if handedOffToSweeper || (dirRemoved && lockRemoved && reapDir == "" && len(orphanWrappers) == 0) {
			cleanupMu.Unlock()
			return
		}
		finishCleanupLocked := func(err error) {
			done := dirRemoved && lockRemoved && reapDir == "" && len(orphanWrappers) == 0
			if done {
				unlockStage()
			} else if hasSiblingLock && (opts.OnCleanupError == nil || opts.ReleaseLockOnCleanupError) {
				handedOffToSweeper = true
				unlockStage()
			}
			cleanupMu.Unlock()
			if err != nil && opts.OnCleanupError != nil {
				opts.OnCleanupError(err)
			}
		}
		priorOrphans := len(orphanWrappers)
		if !dirRemoved {
			var releaseRootCleanup func()
			if hasSiblingLock {
				// Coordinate quarantine wrapper creation and move against
				// SweepStaleSnapshotStageDirs's exclusive root lock. If the
				// cleanup context is already canceled (error-path cleanup),
				// try a single non-blocking LOCK_SH|LOCK_NB first so an
				// uncontended stage cleans up immediately while a contended
				// root releases the stage lock for the sweeper.
				var (
					rel  func()
					acq  bool
					rErr error
				)
				if cleanCtx.Err() != nil {
					rel, acq, rErr = tryAcquireStagingRootLockShared(lockRoot)
					if rErr == nil && !acq {
						rErr = cleanCtx.Err()
					}
				} else {
					rel, _, rErr = acquireStagingRootLock(cleanCtx, lockRoot, false)
				}
				if rErr != nil {
					finishCleanupLocked(rErr)
					return
				}
				releaseRootCleanup = rel
			}
			var rmOwnerLock func() error
			if hasSiblingLock {
				rmOwnerLock = func() error {
					return removeStageOwnerLockFunc(lockPath, stageLockInf)
				}
			}
			res, rmErr := removeStageDirContentsThenDirState(stageRootDir, stageRootInfo, stageNonce, reapDir, reapEntry, reapDirInfo, rmOwnerLock)
			if rmErr == nil && hasSiblingLock && res.absent && !res.lockRemoved {
				if rmLockErr := rmOwnerLock(); rmLockErr != nil && !errors.Is(rmLockErr, os.ErrNotExist) {
					rmErr = rmLockErr
				} else {
					res.lockRemoved = true
				}
			}
			if releaseRootCleanup != nil {
				releaseRootCleanup()
			}
			if rmErr == nil && !res.removed && !res.absent {
				// Identity mismatch caused cleanup to skip removal of a
				// replaced stage directory or replaced retained quarantine
				// wrapper: preserve any saved quarantine identity and owner
				// lock, keep cleanup retryable, and report the mismatch.
				if reapDir != "" {
					reportErr = fmt.Errorf("objstore: quarantine wrapper %q changed before retry cleanup", reapDir)
				} else {
					reportErr = fmt.Errorf("objstore: stage directory %q changed; skipped removal", stageRootDir)
				}
			} else {
				reapDir = res.reapDir
				reapEntry = res.reapEntry
				reapDirInfo = res.reapDirInfo
				if res.orphanWrapperDir != "" {
					orphanWrappers = append(orphanWrappers, orphanQuarantineWrapper{
						dir:  res.orphanWrapperDir,
						info: res.orphanWrapperInfo,
					})
				}
				if rmErr != nil {
					if res.removed || res.absent {
						// Stage directory is gone; record whether owner lock is
						// also gone while keeping any retained reapDir pending.
						dirRemoved = true
						if !hasSiblingLock || res.lockRemoved {
							lockRemoved = true
						}
					}
					reportErr = rmErr
				} else {
					dirRemoved = true
					if !hasSiblingLock || res.lockRemoved {
						lockRemoved = true
					}
				}
			}
		} else if !lockRemoved {
			if reapDir != "" && reapDirInfo != nil {
				if _, statErr := os.Lstat(reapDir); statErr == nil {
					if !sameQuarantineWrapper(reapDir, reapDirInfo) {
						// Retained quarantine wrapper was replaced; preserve the
						// replacement wrapper, its .owner record, and the owner lock.
						finishCleanupLocked(fmt.Errorf("objstore: quarantine wrapper %q changed before retry cleanup", reapDir))
						return
					}
				} else if !errors.Is(statErr, os.ErrNotExist) {
					finishCleanupLocked(statErr)
					return
				}
			}
			if rmLockErr := removeStageOwnerLockFunc(lockPath, stageLockInf); rmLockErr != nil && !errors.Is(rmLockErr, os.ErrNotExist) {
				reportErr = rmLockErr
			} else {
				lockRemoved = true
				if reapDir != "" {
					if rmWrapErr := removeQuarantineWrapperAndOwner(reapDir, reapDirInfo); rmWrapErr != nil {
						reportErr = rmWrapErr
					} else {
						reapDir = ""
						reapEntry = ""
						reapDirInfo = nil
					}
				}
			}
		} else if reapDir != "" {
			var releaseRootCleanup func()
			if hasSiblingLock {
				var (
					rel  func()
					acq  bool
					rErr error
				)
				if cleanCtx.Err() != nil {
					rel, acq, rErr = tryAcquireStagingRootLockShared(lockRoot)
					if rErr == nil && !acq {
						rErr = cleanCtx.Err()
					}
				} else {
					rel, _, rErr = acquireStagingRootLock(cleanCtx, lockRoot, false)
				}
				if rErr != nil {
					finishCleanupLocked(rErr)
					return
				}
				releaseRootCleanup = rel
			}
			rmWrapErr := removeQuarantineWrapperAndOwner(reapDir, reapDirInfo)
			if releaseRootCleanup != nil {
				releaseRootCleanup()
			}
			if rmWrapErr != nil {
				reportErr = rmWrapErr
			} else {
				reapDir = ""
				reapEntry = ""
				reapDirInfo = nil
			}
		}
		if priorOrphans > 0 {
			var releaseRootOrphans func()
			var rootOrphanErr error
			if hasSiblingLock {
				var (
					rel func()
					acq bool
				)
				if cleanCtx.Err() != nil {
					rel, acq, rootOrphanErr = tryAcquireStagingRootLockShared(lockRoot)
					if rootOrphanErr == nil && !acq {
						rootOrphanErr = cleanCtx.Err()
					}
				} else {
					rel, _, rootOrphanErr = acquireStagingRootLock(cleanCtx, lockRoot, false)
				}
				releaseRootOrphans = rel
			}
			if rootOrphanErr != nil {
				reportErr = errors.Join(reportErr, rootOrphanErr)
			} else {
				remaining := make([]orphanQuarantineWrapper, 0, len(orphanWrappers))
				for _, w := range orphanWrappers[:priorOrphans] {
					if rmWrapErr := removeQuarantineWrapperAndOwner(w.dir, w.info); rmWrapErr != nil {
						reportErr = errors.Join(reportErr, rmWrapErr)
						remaining = append(remaining, w)
					}
				}
				remaining = append(remaining, orphanWrappers[priorOrphans:]...)
				orphanWrappers = remaining
				if releaseRootOrphans != nil {
					releaseRootOrphans()
				}
			}
		}
		finishCleanupLocked(reportErr)
	}
	stageCleanup := func() { cleanupWithCtx(context.Background()) }

	// On error returns or panics before handing off to the caller, pass
	// StageSnapshotDir's context so waiting for the shared root lock honors
	// cancellation. Always defer unlockStage() so even a panic inside
	// OnCleanupError releases the owner lock fd for SweepStaleSnapshotStageDirs.
	// On lockless stages, return stageCleanup if removal did not complete so
	// callers can retry cleanup.
	cleanupOnError := func() func() {
		defer unlockStage()
		closeStageDirRoot()
		cleanupWithCtx(ctx)
		cleanupMu.Lock()
		stillDirty := !(dirRemoved && lockRemoved && reapDir == "" && len(orphanWrappers) == 0)
		cleanupMu.Unlock()
		if stillDirty && !hasSiblingLock {
			return stageCleanup
		}
		return nil
	}
	handedOff := false
	defer func() {
		closeStageDirRoot()
		if !handedOff {
			retryCleanup := cleanupOnError()
			if retryCleanup != nil && err != nil {
				cleanup = retryCleanup
			}
		}
	}()

	if err := checkLocalMaterializedSnapshotInRoot(srcRoot, resolvedDir); err != nil {
		return "", nil, err
	}

	budget := newStagingByteBudget(opts.MaxBytes)

	// Fast/verified path when the bound source LOCK can be acquired shared
	// (closed, externally read-only, or in-process read-only stores). Acquire
	// LOCK_SH strictly via srcRoot first so a live RW store (LOCK_EX) skips
	// pathname-based db.PrepareSnapshot and falls straight through to the
	// srcRoot-bound live retry loop. If LOCK_SH succeeds, hold it across
	// db.PrepareSnapshot + Stage and verify resolvedDir still refers to
	// srcDirInfo before, during, and after PrepareSnapshot.
	var (
		prepErr               error
		missingDuringLiveSwap bool
		stagedIDs             map[string]stagedFileIdentity
	)
	reportSourceIdentities := func() {
		if opts.OnSourceIdentities != nil {
			opts.OnSourceIdentities(&StagedSourceIdentities{
				stageDirInfo: stageDirInfo,
				files:        stagedIDs,
			})
		}
	}
	sourceKeyRing := opts.EncryptionKeyRing
	if sourceKeyRing == nil {
		sourceKeyRing = liveDBEncryptionKeyRing(opts.LiveDB)
	}
	relSrcLock, srcLocked, srcLockMissing, srcLockErr := acquireSharedSourceLockInRoot(srcRoot, resolvedDir, srcDirInfo, snapshotStageLockFileName)
	switch {
	case srcLockErr != nil:
		return "", nil, srcLockErr
	case srcLockMissing:
		prepErr = &fs.PathError{Op: "open", Path: filepath.Join(resolvedDir, snapshotStageLockFileName), Err: os.ErrNotExist}
	case !srcLocked:
		prepErr = db.ErrLocked
	default:
		defer relSrcLock()
		for prepAttempt := 0; prepAttempt < maxLiveSnapshotStageAttempts; prepAttempt++ {
			if prepAttempt > 0 {
				if err := clearRootContents(stageDirRoot); err != nil {
					return "", nil, err
				}
			}
			if err := verifySourceDirIdentity(resolvedDir, srcDirInfo); err != nil {
				return "", nil, err
			}
			stagedIDs = nil
			_, prepErr = db.PrepareSnapshot(ctx, resolvedDir, db.SnapshotPolicy{
				VerifyOnly:        true,
				ReadOnlySource:    true,
				EncryptionKeyRing: wrapStagingKeyRing(sourceKeyRing),
				Stage: func(stageCtx context.Context, _ db.SnapshotPreparation) error {
					if err := verifySourceDirIdentity(resolvedDir, srcDirInfo); err != nil {
						return err
					}
					var popErr error
					stagedIDs, popErr = populateSnapshotStageOnceFromRootWithIdentities(stageCtx, srcRoot, stageDirRoot, budget, nil)
					return popErr
				},
			})
			if prepErr == nil {
				if err := verifySourceDirIdentity(resolvedDir, srcDirInfo); err != nil {
					return "", nil, err
				}
				relSrcLock()
				if err := verifyPrivateStagedCopy(ctx, stageDirRoot, mktempRoot, stagingRootInfo, stageRootDir, stageRootInfo, stageDir, stageDirInfo, budget, "closed snapshot", opts.EncryptionKeyRing, opts.VerifySnapshot); err != nil {
					return "", nil, err
				}
				closeStageDirRoot()
				reportSourceIdentities()
				handedOff = true
				return stageDir, stageCleanup, nil
			}
			var krErr *stagingKeyRingError
			if errors.As(prepErr, &krErr) {
				relSrcLock()
				return "", nil, prepErr
			}
			if opts.LiveDB != nil && isMissingCanonicalIndexErr(prepErr) {
				// Classify the missing index.db with a single swap-artifact check
				// per attempt so a swap finishing between checks cannot lose the
				// live-fallback decision and return a stale ENOENT.
				if err := verifySourceDirIdentity(resolvedDir, srcDirInfo); err != nil {
					return "", nil, err
				}
				if errors.Is(checkUnfinishedIndexSwapForStage(resolvedDir), errUnfinishedIndexSwap) {
					missingDuringLiveSwap = true
					break
				}
				if _, idxErr := srcRoot.Stat("index.db"); idxErr == nil && prepAttempt+1 < maxLiveSnapshotStageAttempts {
					if sleepErr := waitRetryBackoff(ctx, time.Duration(prepAttempt+1)*25*time.Millisecond); sleepErr != nil {
						return "", nil, sleepErr
					}
					continue
				}
			}
			break
		}
		relSrcLock()
	}
	if errors.Is(prepErr, crypto.ErrMissingKeyRing) {
		return "", nil, fmt.Errorf("objstore: closed encrypted snapshots are not supported by verified staging (open the store with its encryption key ring and pass StageDirOptions.LiveDB for live staging): %w", prepErr)
	}
	if opts.PrivateClosed && isMissingLockErr(prepErr) {
		if err := checkNoUnfinishedIndexSwapInRoot(srcRoot); err != nil {
			return "", nil, err
		}
		if err := checkNoUnrecoveredWALInRoot(ctx, srcRoot, resolvedDir, srcDirInfo); err != nil {
			return "", nil, err
		}
		var popErr error
		stagedIDs, popErr = populateSnapshotStageOnceFromRootWithIdentities(ctx, srcRoot, stageDirRoot, budget, nil)
		if popErr != nil {
			return "", nil, popErr
		}
		if err := verifyPrivateStagedCopy(ctx, stageDirRoot, mktempRoot, stagingRootInfo, stageRootDir, stageRootInfo, stageDir, stageDirInfo, budget, "private closed snapshot", opts.EncryptionKeyRing, opts.VerifySnapshot); err != nil {
			return "", nil, err
		}
		closeStageDirRoot()
		reportSourceIdentities()
		handedOff = true
		return stageDir, stageCleanup, nil
	}
	if !errors.Is(prepErr, db.ErrLocked) && !missingDuringLiveSwap {
		return "", nil, prepErr
	}
	// Require LiveDB on the live exclusive-writer fallback so uncheckpointed
	// cached writes in wal/ are never silently omitted. Checkpoint only here
	// (after shared PrepareSnapshot returned ErrLocked or saw an active swap)
	// so matching read-only handles whose Checkpoint returns ErrReadOnly work.
	if opts.LiveDB == nil {
		return "", nil, fmt.Errorf("objstore: live locked database %q requires StageDirOptions.LiveDB: %w", resolvedDir, db.ErrLocked)
	}
	if !checkpointed {
		if err := checkpointLiveDB(ctx, opts.LiveDB); err != nil {
			return "", nil, fmt.Errorf("objstore: checkpoint: %w", err)
		}
		checkpointed = true
	}

	// Live RW stores hold LOCK_EX via flock, so retry metadata-verified staging
	// strictly from srcRoot until all metadata files (including index.db) and
	// immutable inventories match before and after staging. Share one byte
	// budget across all retries so cumulative copied bytes never exceed opts.MaxBytes.
	var lastErr error
	for attempt := 0; attempt < maxLiveSnapshotStageAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return "", nil, err
		}
		if attempt > 0 {
			if err := clearRootContents(stageDirRoot); err != nil {
				return "", nil, err
			}
		}
		var beforeCopyMeta func()
		if liveSnapshotStageAttemptHook != nil {
			beforeCopyMeta = liveSnapshotStageAttemptHook(attempt)
		}
		var popErr error
		stagedIDs, popErr = populateSnapshotStageOnceFromRootWithIdentities(ctx, srcRoot, stageDirRoot, budget, beforeCopyMeta)
		if popErr == nil {
			verifyErr := verifyPrivateStagedCopy(ctx, stageDirRoot, mktempRoot, stagingRootInfo, stageRootDir, stageRootInfo, stageDir, stageDirInfo, budget, "live snapshot", opts.EncryptionKeyRing, opts.VerifySnapshot)
			if verifyErr == nil {
				closeStageDirRoot()
				reportSourceIdentities()
				handedOff = true
				return stageDir, stageCleanup, nil
			}
			var cbErr *verifierCallbackError
			if errors.As(verifyErr, &cbErr) {
				return "", nil, fmt.Errorf("objstore: verify live snapshot copy: %w", cbErr.err)
			}
			var krErr *stagingKeyRingError
			if errors.As(verifyErr, &krErr) {
				return "", nil, verifyErr
			}
			if errors.Is(verifyErr, errSnapshotStageDirChanged) || (!errors.Is(verifyErr, errUnfinishedIndexSwap) && !errors.Is(verifyErr, os.ErrNotExist)) {
				return "", nil, verifyErr
			}
			lastErr = verifyErr
		} else {
			if !isRetryableLiveSnapshotStageError(popErr) {
				return "", nil, popErr
			}
			lastErr = popErr
			if errors.Is(popErr, errUnfinishedIndexSwap) && attempt+1 < maxLiveSnapshotStageAttempts {
				if sleepErr := waitRetryBackoff(ctx, time.Duration(attempt+1)*25*time.Millisecond); sleepErr != nil {
					return "", nil, sleepErr
				}
			}
		}
	}
	return "", nil, fmt.Errorf("objstore: stage live snapshot after %d attempts: %w", maxLiveSnapshotStageAttempts, lastErr)
}

func isRetryableLiveSnapshotStageError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if errors.Is(err, ErrStagingBudgetExceeded) || errors.Is(err, errSnapshotSymlink) || errors.Is(err, errSnapshotStageDirChanged) {
		return false
	}
	return errors.Is(err, errUnfinishedIndexSwap) || errors.Is(err, errSnapshotSourceChanged)
}

func wrapSourceOpenErr(err error) error {
	if err != nil && errors.Is(err, os.ErrNotExist) && !errors.Is(err, errSnapshotSourceChanged) {
		return fmt.Errorf("%w: %w", errSnapshotSourceChanged, err)
	}
	return err
}

type verifierCallbackError struct {
	err error
}

type stagingKeyRingError struct {
	err error
}

func (e *stagingKeyRingError) Error() string {
	if e == nil || e.err == nil {
		return ""
	}
	return e.err.Error()
}

func (e *stagingKeyRingError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.err
}

type stagingKeyRingWrapper struct {
	inner EncryptionKeyRing
}

func wrapStagingKeyRing(kr EncryptionKeyRing) EncryptionKeyRing {
	if kr == nil {
		return nil
	}
	return stagingKeyRingWrapper{inner: kr}
}

func (w stagingKeyRingWrapper) ActiveKey() (uint32, cipher.AEAD) {
	return w.inner.ActiveKey()
}

func (w stagingKeyRingWrapper) KeyByID(keyID uint32) (cipher.AEAD, error) {
	aead, err := w.inner.KeyByID(keyID)
	if err != nil {
		return nil, &stagingKeyRingError{err: err}
	}
	return aead, nil
}

func (e *verifierCallbackError) Error() string { return e.err.Error() }
func (e *verifierCallbackError) Unwrap() error { return e.err }

func verifyStageDirIdentity(stagingRoot string, stagingRootInfo os.FileInfo, stageRootDir string, stageRootInfo os.FileInfo, stageDir string, stageDirInfo os.FileInfo) error {
	if stagingRoot != "" && stagingRootInfo != nil {
		curStagingRoot, err := stageDirLstatFunc(stagingRoot)
		if err != nil {
			return fmt.Errorf("%w: stat %q: %w", errSnapshotStageDirChanged, stagingRoot, err)
		}
		if !curStagingRoot.IsDir() || !sameFileFunc(curStagingRoot, stagingRootInfo) {
			return fmt.Errorf("%w: staging root %q replaced before handoff", errSnapshotStageDirChanged, stagingRoot)
		}
	}
	if stageRootInfo != nil {
		curRoot, err := stageDirLstatFunc(stageRootDir)
		if err != nil {
			return fmt.Errorf("%w: stat %q: %w", errSnapshotStageDirChanged, stageRootDir, err)
		}
		if !curRoot.IsDir() || !sameFileFunc(curRoot, stageRootInfo) {
			return fmt.Errorf("%w: %q replaced before handoff", errSnapshotStageDirChanged, stageRootDir)
		}
	}
	if stageDir != stageRootDir && stageDirInfo != nil {
		curData, err := stageDirLstatFunc(stageDir)
		if err != nil {
			return fmt.Errorf("%w: stat %q: %w", errSnapshotStageDirChanged, stageDir, err)
		}
		if !curData.IsDir() || !sameFileFunc(curData, stageDirInfo) {
			return fmt.Errorf("%w: %q replaced before handoff", errSnapshotStageDirChanged, stageDir)
		}
	}
	return nil
}

func clearRootContents(root *os.Root) error {
	if root == nil {
		return errors.New("objstore: nil stage directory root")
	}
	dirFile, err := root.Open(".")
	if err != nil {
		return err
	}
	names, readErr := dirFile.Readdirnames(-1)
	closeErr := dirFile.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		return err
	}
	for _, name := range names {
		if err := root.RemoveAll(name); err != nil {
			return err
		}
	}
	return nil
}

func verifyPrivateStagedCopy(ctx context.Context, stageDirRoot *os.Root, stagingRoot string, stagingRootInfo os.FileInfo, stageRootDir string, stageRootInfo os.FileInfo, stageDir string, stageDirInfo os.FileInfo, budget *stagingByteBudget, label string, keyRing EncryptionKeyRing, verifyFn func(context.Context, string) error) error {
	if beforeVerifyPrivateStageHook != nil {
		beforeVerifyPrivateStageHook(stageRootDir, stageDir)
	}
	if err := verifyStageDirIdentity(stagingRoot, stagingRootInfo, stageRootDir, stageRootInfo, stageDir, stageDirInfo); err != nil {
		return err
	}
	// Charge exact bytes before each rebind copy, format.json backup copy, and
	// serialized replacement format.json write against the shared byte budget.
	var charge func(int64) error
	if budget != nil && budget.max > 0 {
		charge = func(n int64) error {
			return budget.add(n, "durable-root-rebind")
		}
	}
	// Rebind durable-root physical identities inside the private stageDir copy
	// bound to stageDirRoot so engine verification opens the copied files rather
	// than rejecting them for differing from the source directory's inodes and
	// rebind mutations never escape the allocated staging directory.
	if err := db.RebindDurableRootSnapshotPrivateStageBoundV1(ctx, stageDirRoot, stageDir, stageDirInfo, charge); err != nil {
		return fmt.Errorf("objstore: verify %s copy: %w", label, err)
	}
	if err := verifyStageDirIdentity(stagingRoot, stagingRootInfo, stageRootDir, stageRootInfo, stageDir, stageDirInfo); err != nil {
		return err
	}
	if keyRing != nil || verifyFn == nil {
		// Verify the staged copy is openable by the engine using a temporary LOCK
		// created strictly inside stageDirRoot (never touching the source or any
		// replacement directory).
		lockFile, lockErr := stageDirRoot.OpenFile(snapshotStageLockFileName, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if lockErr != nil {
			return fmt.Errorf("objstore: create temporary verification lock in %s dir: %w", label, lockErr)
		}
		_ = lockFile.Close()
		if err := verifyStageDirIdentity(stagingRoot, stagingRootInfo, stageRootDir, stageRootInfo, stageDir, stageDirInfo); err != nil {
			_ = stageDirRoot.Remove(snapshotStageLockFileName)
			return err
		}
		_, verifyErr := db.PrepareSnapshot(ctx, stageDir, db.SnapshotPolicy{
			VerifyOnly:        true,
			ReadOnlySource:    true,
			EncryptionKeyRing: wrapStagingKeyRing(keyRing),
		})
		rmLockErr := stageDirRoot.Remove(snapshotStageLockFileName)
		if verifyErr != nil {
			if errors.Is(verifyErr, crypto.ErrMissingKeyRing) {
				return fmt.Errorf("objstore: encrypted snapshots are not supported by default staging verification (supply StageDirOptions.EncryptionKeyRing or StageDirOptions.VerifySnapshot): %w", verifyErr)
			}
			return fmt.Errorf("objstore: verify %s copy: %w", label, verifyErr)
		}
		if rmLockErr != nil && !errors.Is(rmLockErr, os.ErrNotExist) {
			return fmt.Errorf("objstore: remove temporary verification lock in %s dir: %w", label, rmLockErr)
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if err := verifyStageDirIdentity(stagingRoot, stagingRootInfo, stageRootDir, stageRootInfo, stageDir, stageDirInfo); err != nil {
			return err
		}
	}
	if verifyFn != nil {
		if err := verifyFn(ctx, stageDir); err != nil {
			return &verifierCallbackError{err: err}
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		return verifyStageDirIdentity(stagingRoot, stagingRootInfo, stageRootDir, stageRootInfo, stageDir, stageDirInfo)
	}
	return nil
}

type metaDigest struct {
	size   int64
	sha256 string
}

type stagingByteBudget struct {
	max  int64
	used int64
}

func newStagingByteBudget(maxBytes int64) *stagingByteBudget {
	if maxBytes <= 0 {
		return nil
	}
	return &stagingByteBudget{max: maxBytes}
}

func (b *stagingByteBudget) remaining() int64 {
	if b == nil || b.max <= 0 {
		return 0
	}
	if b.used >= b.max {
		return 0
	}
	return b.max - b.used
}

func (b *stagingByteBudget) checkRemaining(n int64, rel string) error {
	if b == nil || b.max <= 0 {
		return nil
	}
	if n > b.max-b.used {
		return fmt.Errorf("%w: limit %d bytes exceeded while copying %q", ErrStagingBudgetExceeded, b.max, rel)
	}
	return nil
}

func (b *stagingByteBudget) add(n int64, rel string) error {
	if b == nil || b.max <= 0 {
		return nil
	}
	if err := b.checkRemaining(n, rel); err != nil {
		return err
	}
	b.used += n
	return nil
}

func populateSnapshotStageOnce(ctx context.Context, srcDir, dstDir string) error {
	return populateSnapshotStageOnceWithHookAndSharedBudget(ctx, srcDir, dstDir, nil, nil)
}

func populateSnapshotStageOnceWithHook(ctx context.Context, srcDir, dstDir string, beforeCopyMeta func()) error {
	return populateSnapshotStageOnceWithHookAndSharedBudget(ctx, srcDir, dstDir, nil, beforeCopyMeta)
}

func populateSnapshotStageOnceWithHookAndBudget(ctx context.Context, srcDir, dstDir string, maxBytes int64, beforeCopyMeta func()) error {
	return populateSnapshotStageOnceWithHookAndSharedBudget(ctx, srcDir, dstDir, newStagingByteBudget(maxBytes), beforeCopyMeta)
}

func populateSnapshotStageOnceWithHookAndSharedBudget(ctx context.Context, srcDir, dstDir string, budget *stagingByteBudget, beforeCopyMeta func()) error {
	dstRoot, err := os.OpenRoot(dstDir)
	if err != nil {
		return err
	}
	defer dstRoot.Close()
	return populateSnapshotStageOnceInRootWithHookAndSharedBudget(ctx, srcDir, dstRoot, budget, beforeCopyMeta)
}

func populateSnapshotStageOnceInRootWithHookAndSharedBudget(ctx context.Context, srcDir string, dstRoot *os.Root, budget *stagingByteBudget, beforeCopyMeta func()) error {
	srcRoot, err := os.OpenRoot(srcDir)
	if err != nil {
		return err
	}
	defer srcRoot.Close()
	return populateSnapshotStageOnceFromRootWithHookAndSharedBudget(ctx, srcRoot, dstRoot, budget, beforeCopyMeta)
}

func populateSnapshotStageOnceFromRootWithHookAndSharedBudget(ctx context.Context, srcRoot, dstRoot *os.Root, budget *stagingByteBudget, beforeCopyMeta func()) error {
	_, err := populateSnapshotStageOnceFromRootWithIdentities(ctx, srcRoot, dstRoot, budget, beforeCopyMeta)
	return err
}

func populateSnapshotStageOnceFromRootWithIdentities(ctx context.Context, srcRoot, dstRoot *os.Root, budget *stagingByteBudget, beforeCopyMeta func()) (map[string]stagedFileIdentity, error) {
	if srcRoot == nil {
		return nil, errors.New("objstore: nil stage source root")
	}
	if dstRoot == nil {
		return nil, errors.New("objstore: nil stage destination root")
	}
	if err := checkNoUnfinishedIndexSwapInRoot(srcRoot); err != nil {
		return nil, err
	}
	metaFiles, immutableFiles, err := walkSnapshotFilesInRoot(ctx, srcRoot)
	if err != nil {
		return nil, err
	}
	if len(metaFiles) == 0 {
		if swapErr := checkNoUnfinishedIndexSwapInRoot(srcRoot); swapErr != nil {
			return nil, swapErr
		}
		return nil, fmt.Errorf("%w: snapshot source has no metadata files", errSnapshotSourceChanged)
	}
	hasIndex := false
	for _, rel := range metaFiles {
		if rel == "index.db" {
			hasIndex = true
			break
		}
	}
	if !hasIndex {
		if swapErr := checkNoUnfinishedIndexSwapInRoot(srcRoot); swapErr != nil {
			return nil, swapErr
		}
		return nil, fmt.Errorf("%w: snapshot source is missing index.db", errSnapshotSourceChanged)
	}

	if budget != nil && budget.max > 0 {
		rem := budget.remaining()
		var estimated int64
		for _, rel := range metaFiles {
			info, err := srcRoot.Stat(filepath.FromSlash(rel))
			if err != nil {
				return nil, fmt.Errorf("objstore: stat metadata %q: %w", rel, wrapSourceOpenErr(err))
			}
			sz := info.Size()
			if sz > rem-estimated {
				return nil, fmt.Errorf("%w: estimated >= %d bytes exceeds remaining limit %d of %d bytes (at %q)", ErrStagingBudgetExceeded, estimated+sz, rem, budget.max, rel)
			}
			estimated += sz
		}
		for _, rel := range immutableFiles {
			info, err := srcRoot.Stat(filepath.FromSlash(rel))
			if err != nil {
				return nil, fmt.Errorf("objstore: stat immutable %q: %w", rel, wrapSourceOpenErr(err))
			}
			sz := info.Size()
			if sz > rem-estimated {
				return nil, fmt.Errorf("%w: estimated >= %d bytes exceeds remaining limit %d of %d bytes (at %q)", ErrStagingBudgetExceeded, estimated+sz, rem, budget.max, rel)
			}
			estimated += sz
		}
	}

	if beforeCopyMeta != nil {
		beforeCopyMeta()
	}
	// Copy index.db first so any concurrent root publication after this copy is
	// guaranteed to be detected by the post-link metadata re-hash below.
	sort.Slice(metaFiles, func(i, j int) bool {
		if metaFiles[i] == "index.db" {
			return true
		}
		if metaFiles[j] == "index.db" {
			return false
		}
		return metaFiles[i] < metaFiles[j]
	})

	preMeta := make(map[string]metaDigest, len(metaFiles))
	buf := make([]byte, 256<<10)
	for _, rel := range metaFiles {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		d, err := copyFileWithDigestFromRoot(ctx, srcRoot, rel, dstRoot, buf, budget)
		if err != nil {
			return nil, fmt.Errorf("objstore: copy metadata %q: %w", rel, err)
		}
		preMeta[rel] = d
	}

	preImm := make(map[string]stagedFileIdentity, len(immutableFiles))
	for _, rel := range immutableFiles {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		id, err := stageImmutableFileFromRoot(ctx, srcRoot, rel, dstRoot, buf, budget)
		if err != nil {
			return nil, fmt.Errorf("objstore: stage immutable %q: %w", rel, err)
		}
		preImm[rel] = id
	}

	// Re-walk BOTH metadata and immutable files and verify:
	// 1. No unfinished index swap artifacts appeared during staging.
	// 2. Metadata file set and SHA-256 digests are unchanged (no root publish or rewrite).
	// 3. Immutable file set, size, mtime, and inode are unchanged (no new/deleted/replaced/grown segment).
	if err := checkNoUnfinishedIndexSwapInRoot(srcRoot); err != nil {
		return nil, err
	}
	postMetaFiles, postImmFiles, err := walkSnapshotFilesInRoot(ctx, srcRoot)
	if err != nil {
		return nil, err
	}
	if len(postMetaFiles) != len(preMeta) {
		return nil, fmt.Errorf("%w: metadata file list changed during snapshot staging", errSnapshotSourceChanged)
	}
	for _, rel := range postMetaFiles {
		want, ok := preMeta[rel]
		if !ok {
			return nil, fmt.Errorf("%w: metadata file %q appeared during snapshot staging", errSnapshotSourceChanged, rel)
		}
		got, err := digestFileFromRoot(ctx, srcRoot, rel, buf)
		if err != nil {
			return nil, fmt.Errorf("objstore: re-hash metadata %q: %w", rel, err)
		}
		if got != want {
			return nil, fmt.Errorf("%w: metadata file %q changed during snapshot staging", errSnapshotSourceChanged, rel)
		}
	}
	if len(postImmFiles) != len(preImm) {
		return nil, fmt.Errorf("%w: immutable file list changed during snapshot staging", errSnapshotSourceChanged)
	}
	for _, rel := range postImmFiles {
		want, ok := preImm[rel]
		if !ok {
			return nil, fmt.Errorf("%w: immutable file %q appeared during snapshot staging", errSnapshotSourceChanged, rel)
		}
		f, got, err := openSourceRegularInRootNoFollow(srcRoot, rel)
		if err != nil {
			return nil, fmt.Errorf("objstore: re-stat immutable %q: %w", rel, wrapSourceOpenErr(err))
		}
		_ = f.Close()
		if got.Size() != want.src.Size() || !got.ModTime().Equal(want.src.ModTime()) || !os.SameFile(got, want.src) {
			return nil, fmt.Errorf("%w: immutable file %q changed during snapshot staging", errSnapshotSourceChanged, rel)
		}
	}
	return preImm, nil
}

func walkSnapshotFiles(ctx context.Context, root string) (metaFiles, immutableFiles []string, err error) {
	srcRoot, err := os.OpenRoot(root)
	if err != nil {
		return nil, nil, err
	}
	defer srcRoot.Close()
	return walkSnapshotFilesInRoot(ctx, srcRoot)
}

func walkSnapshotFilesInRoot(ctx context.Context, srcRoot *os.Root) (metaFiles, immutableFiles []string, err error) {
	err = walkRootEntries(ctx, srcRoot, "", func(relSlash string, entry fs.DirEntry) error {
		if relSlash == "wal" || strings.HasPrefix(relSlash, "wal/") {
			if entry.Type().IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if entry.Type()&fs.ModeSymlink != 0 {
			return fmt.Errorf("%w: %q", errSnapshotSymlink, relSlash)
		}
		if entry.Type().IsDir() {
			if isReservedLeafPackCopyDirRelPath(relSlash) {
				return fs.SkipDir
			}
			return nil
		}
		if relSlash == validityMarkerFileName {
			return nil
		}
		base := path.Base(relSlash)
		if base == "LOCK" || base == "INIT.LOCK" || strings.HasSuffix(base, ".tmp") || strings.HasSuffix(base, ".lock") {
			return nil
		}
		if !entry.Type().IsRegular() {
			return nil
		}
		if isSnapshotImmutableRelPath(relSlash) {
			immutableFiles = append(immutableFiles, relSlash)
		} else {
			metaFiles = append(metaFiles, relSlash)
		}
		return nil
	})
	if err != nil && !errors.Is(err, fs.SkipAll) {
		return nil, nil, err
	}
	sort.Strings(metaFiles)
	sort.Strings(immutableFiles)
	return metaFiles, immutableFiles, nil
}

func isReservedLeafPackCopyDirRelPath(relSlash string) bool {
	rest, ok := strings.CutPrefix(relSlash, "leaf_vlog/")
	if !ok {
		return false
	}
	return !strings.Contains(rest, "/") && strings.HasPrefix(rest, ".leaf-pack-copy-")
}

func isSnapshotImmutableRelPath(relSlash string) bool {
	if strings.HasSuffix(relSlash, ".log") && (strings.HasPrefix(relSlash, "leaf_vlog/") || strings.HasPrefix(relSlash, "value_vlog/")) {
		return true
	}
	if strings.HasSuffix(relSlash, ".tca") && strings.HasPrefix(relSlash, "column_assets/") {
		return true
	}
	return false
}

func ensureRelParentInRoot(dstRoot *os.Root, relOS string) error {
	parent := filepath.Dir(relOS)
	if parent == "." || parent == "" {
		return nil
	}
	return dstRoot.MkdirAll(parent, 0o700)
}

func copyFileWithDigestInRoot(ctx context.Context, srcDir, rel string, dstRoot *os.Root, buf []byte, budget *stagingByteBudget) (metaDigest, error) {
	srcRoot, err := os.OpenRoot(srcDir)
	if err != nil {
		return metaDigest{}, err
	}
	defer srcRoot.Close()
	return copyFileWithDigestFromRoot(ctx, srcRoot, rel, dstRoot, buf, budget)
}

func copyFileWithDigestFromRoot(ctx context.Context, srcRoot *os.Root, rel string, dstRoot *os.Root, buf []byte, budget *stagingByteBudget) (metaDigest, error) {
	in, info, err := openSourceRegularInRootNoFollow(srcRoot, rel)
	if err != nil {
		return metaDigest{}, wrapSourceOpenErr(err)
	}
	defer in.Close()
	relOS := filepath.FromSlash(rel)
	if err := ensureRelParentInRoot(dstRoot, relOS); err != nil {
		return metaDigest{}, err
	}
	out, err := dstRoot.OpenFile(relOS, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return metaDigest{}, err
	}
	h := sha256.New()
	var size int64
	for {
		if err := ctx.Err(); err != nil {
			_ = out.Close()
			_ = dstRoot.Remove(relOS)
			return metaDigest{}, err
		}
		n, rErr := in.Read(buf)
		if n > 0 {
			if err := budget.add(int64(n), rel); err != nil {
				_ = out.Close()
				_ = dstRoot.Remove(relOS)
				return metaDigest{}, err
			}
			if _, wErr := stageCopyWriteFunc(out, buf[:n]); wErr != nil {
				_ = out.Close()
				_ = dstRoot.Remove(relOS)
				return metaDigest{}, wErr
			}
			_, _ = h.Write(buf[:n])
			size += int64(n)
		}
		if rErr == io.EOF {
			break
		}
		if rErr != nil {
			_ = out.Close()
			_ = dstRoot.Remove(relOS)
			return metaDigest{}, rErr
		}
	}
	if err := out.Close(); err != nil {
		_ = dstRoot.Remove(relOS)
		return metaDigest{}, err
	}
	_ = dstRoot.Chtimes(relOS, info.ModTime(), info.ModTime())
	return metaDigest{size: size, sha256: hex.EncodeToString(h.Sum(nil))}, nil
}

func digestFile(ctx context.Context, srcDir, rel string, buf []byte) (metaDigest, error) {
	srcRoot, err := os.OpenRoot(srcDir)
	if err != nil {
		return metaDigest{}, err
	}
	defer srcRoot.Close()
	return digestFileFromRoot(ctx, srcRoot, rel, buf)
}

func digestFileFromRoot(ctx context.Context, srcRoot *os.Root, rel string, buf []byte) (metaDigest, error) {
	in, _, err := openSourceRegularInRootNoFollow(srcRoot, rel)
	if err != nil {
		return metaDigest{}, wrapSourceOpenErr(err)
	}
	defer in.Close()
	h := sha256.New()
	var size int64
	for {
		if err := ctx.Err(); err != nil {
			return metaDigest{}, err
		}
		n, rErr := in.Read(buf)
		if n > 0 {
			_, _ = h.Write(buf[:n])
			size += int64(n)
		}
		if rErr == io.EOF {
			break
		}
		if rErr != nil {
			return metaDigest{}, rErr
		}
	}
	return metaDigest{size: size, sha256: hex.EncodeToString(h.Sum(nil))}, nil
}

func stageImmutableFileInRoot(ctx context.Context, srcDir, rel string, dstRoot *os.Root, buf []byte, budget *stagingByteBudget) (os.FileInfo, error) {
	srcRoot, err := os.OpenRoot(srcDir)
	if err != nil {
		return nil, err
	}
	defer srcRoot.Close()
	id, err := stageImmutableFileFromRoot(ctx, srcRoot, rel, dstRoot, buf, budget)
	if err != nil {
		return nil, err
	}
	return id.src, nil
}

func stageImmutableFileFromRoot(ctx context.Context, srcRoot *os.Root, rel string, dstRoot *os.Root, buf []byte, budget *stagingByteBudget) (stagedFileIdentity, error) {
	in, preInfo, err := openSourceRegularInRootNoFollow(srcRoot, rel)
	if err != nil {
		return stagedFileIdentity{}, wrapSourceOpenErr(err)
	}
	relOS := filepath.FromSlash(rel)
	if err := ensureRelParentInRoot(dstRoot, relOS); err != nil {
		_ = in.Close()
		return stagedFileIdentity{}, err
	}
	// Always copy both .log segments and .tca column assets bounded to their
	// captured size from the verified regular-file descriptor. Live stores can
	// append to owned .log and .tca files after staging returns, so hardlinking
	// would defeat snapshot isolation.
	cpErr := copyFileBoundedInRoot(ctx, in, rel, relOS, dstRoot, preInfo, buf, budget)
	_ = in.Close()
	if cpErr != nil {
		_ = dstRoot.Remove(relOS)
		return stagedFileIdentity{}, cpErr
	}
	stagedInfo, statErr := dstRoot.Lstat(relOS)
	if statErr != nil {
		_ = dstRoot.Remove(relOS)
		return stagedFileIdentity{}, statErr
	}
	postF, postInfo, err := openSourceRegularInRootNoFollow(srcRoot, rel)
	if err != nil {
		_ = dstRoot.Remove(relOS)
		return stagedFileIdentity{}, wrapSourceOpenErr(err)
	}
	_ = postF.Close()
	if postInfo.Size() != preInfo.Size() || !postInfo.ModTime().Equal(preInfo.ModTime()) || !os.SameFile(postInfo, preInfo) {
		_ = dstRoot.Remove(relOS)
		return stagedFileIdentity{}, fmt.Errorf("%w: immutable segment changed during copy staging (%d -> %d)", errSnapshotSourceChanged, preInfo.Size(), postInfo.Size())
	}
	return stagedFileIdentity{src: preInfo, staged: stagedInfo}, nil
}

func copyFileBoundedInRoot(ctx context.Context, in *os.File, rel, relOS string, dstRoot *os.Root, preInfo os.FileInfo, buf []byte, budget *stagingByteBudget) error {
	expected := preInfo.Size()
	if err := budget.checkRemaining(expected, rel); err != nil {
		return err
	}
	out, err := dstRoot.OpenFile(relOS, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	lr := io.LimitReader(in, expected)
	var written int64
	for {
		if err := ctx.Err(); err != nil {
			_ = out.Close()
			return err
		}
		n, rErr := lr.Read(buf)
		if n > 0 {
			if err := budget.add(int64(n), rel); err != nil {
				_ = out.Close()
				return err
			}
			if _, wErr := stageCopyWriteFunc(out, buf[:n]); wErr != nil {
				_ = out.Close()
				return wErr
			}
			written += int64(n)
		}
		if rErr == io.EOF {
			break
		}
		if rErr != nil {
			_ = out.Close()
			return rErr
		}
	}
	if err := out.Close(); err != nil {
		return err
	}
	if written != expected {
		return fmt.Errorf("%w: bounded copy size mismatch: got %d, want %d", errSnapshotSourceChanged, written, expected)
	}
	_ = dstRoot.Chtimes(relOS, preInfo.ModTime(), preInfo.ModTime())
	return nil
}

func clearDirContents(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if err := os.RemoveAll(filepath.Join(dir, entry.Name())); err != nil {
			return err
		}
	}
	return nil
}

type stageNonceStatus uint8

const (
	stageNonceMismatch stageNonceStatus = iota
	stageNonceMatch
	stageNonceMissing
)
