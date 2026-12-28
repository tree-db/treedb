package objstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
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

	"treedb.dev/engine/db"
)

// ErrStagingBudgetExceeded indicates snapshot staging exceeded StageDirOptions.MaxBytes.
var ErrStagingBudgetExceeded = errors.New("objstore: snapshot staging exceeded max bytes budget")

const (
	maxLiveSnapshotStageAttempts = 5
	snapshotStageDirPrefix       = "treedb-snap-"
	snapshotStageLockFileName    = "LOCK"
)

// StageDirOptions configures StageSnapshotDir.
type StageDirOptions struct {
	// StagingRoot is an optional dedicated directory under which temporary
	// treedb-snap-* staging subdirectories are created. When empty, the OS
	// temp directory is used.
	StagingRoot string
	// MaxBytes optionally bounds the total copied bytes during staging
	// (metadata files, .log segments, and any .tca copy fallback). Zero means
	// unbounded. Hardlinked write-once .tca assets consume 0 copied bytes.
	MaxBytes int64
	// Checkpoint is an optional pre-stage callback run before resolving and
	// staging dbDir.
	Checkpoint func(context.Context) error
}

// ValidateStagingRootAgainstDirs checks that stagingRoot is not equal to or
// nested beneath any directory in dbDirs. It resolves existing symlink prefixes
// even when stagingRoot (or its tail components) do not yet exist. An empty
// stagingRoot is treated as the default OS temp directory and returns nil.
func ValidateStagingRootAgainstDirs(stagingRoot string, dbDirs []string) error {
	stagingRoot = strings.TrimSpace(stagingRoot)
	if stagingRoot == "" {
		return nil
	}
	resolvedStage, err := resolvePathWithMissingTail(stagingRoot)
	if err != nil {
		return fmt.Errorf("objstore: resolve snapshot staging root %q: %w", stagingRoot, err)
	}
	for _, dbDir := range dbDirs {
		if strings.TrimSpace(dbDir) == "" {
			continue
		}
		resolvedDB, err := resolvePathWithMissingTail(dbDir)
		if err != nil {
			return fmt.Errorf("objstore: resolve database directory %q: %w", dbDir, err)
		}
		inside, relErr := isSameOrWithinDir(resolvedDB, resolvedStage)
		if relErr != nil {
			return fmt.Errorf("objstore: validate snapshot staging root %q against %q: %w", stagingRoot, dbDir, relErr)
		}
		if inside {
			return fmt.Errorf("objstore: snapshot staging root %q must not be equal to or inside source database directory %q", stagingRoot, resolvedDB)
		}
	}
	return nil
}

// SweepStaleSnapshotStageDirs removes orphaned treedb-snap-* directories left
// inside an explicit dedicated stagingRoot by a prior crashed process. It is a
// safe no-op when directory locking is unsupported on the platform, when
// stagingRoot is empty or matches os.TempDir() (verified via os.SameFile; stat
// errors also skip), or when the staging-root lock is busy. It only removes
// real direct subdirectories whose LOCK file is unlocked and contains the exact
// owner marker ("treedb-objstore-stage-v1\n"); LOCK-less or unmarked
// directories, regular files, and symlinks are never deleted.
func SweepStaleSnapshotStageDirs(stagingRoot string) (int, error) {
	if !stageDirLockSupported {
		return 0, nil
	}
	stagingRoot = strings.TrimSpace(stagingRoot)
	if stagingRoot == "" {
		return 0, nil
	}
	if isSameAsOSTempDir(stagingRoot) {
		return 0, nil
	}
	releaseRoot, rootAcquired, rootErr := acquireStagingRootLock(context.Background(), stagingRoot, true)
	if rootErr != nil {
		return 0, fmt.Errorf("objstore: lock snapshot staging root %q: %w", stagingRoot, rootErr)
	}
	if !rootAcquired {
		return 0, nil
	}
	defer releaseRoot()

	entries, err := os.ReadDir(stagingRoot)
	if err != nil {
		return 0, fmt.Errorf("objstore: read snapshot staging root %q: %w", stagingRoot, err)
	}
	removed := 0
	var errs []error
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, snapshotStageDirPrefix) {
			continue
		}
		// Only remove real direct subdirectories; skip regular files and symlinks.
		if !entry.Type().IsDir() {
			continue
		}
		p := filepath.Join(stagingRoot, name)
		preInfo, err := entry.Info()
		if err != nil {
			continue
		}
		release, locked, lockErr := tryLockExistingStageDirForSweep(p)
		if lockErr != nil {
			errs = append(errs, fmt.Errorf("objstore: lock stale stage dir %q: %w", p, lockErr))
			continue
		}
		if !locked {
			// Missing LOCK, actively owned by another capture, or unmarked LOCK.
			continue
		}
		curInfo, statErr := os.Lstat(p)
		if statErr != nil || !curInfo.IsDir() || !os.SameFile(preInfo, curInfo) {
			release()
			continue
		}
		if err := removeStageDirContentsThenDir(p); err != nil {
			release()
			errs = append(errs, fmt.Errorf("objstore: remove stale stage dir %q: %w", p, err))
			continue
		}
		// Release/close the LOCK fd only after payload, LOCK, and dir removal
		// finish so no concurrent sweeper can grab the directory mid-removal.
		release()
		removed++
	}
	return removed, errors.Join(errs...)
}

func isSameAsOSTempDir(dir string) bool {
	tmp := strings.TrimSpace(os.TempDir())
	if tmp == "" || strings.TrimSpace(dir) == "" {
		return true
	}
	dirInfo, errDir := os.Stat(dir)
	tmpInfo, errTmp := os.Stat(tmp)
	if errDir != nil || errTmp != nil {
		return true
	}
	return os.SameFile(dirInfo, tmpInfo)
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

func isSameOrWithinDir(baseDir, targetDir string) (bool, error) {
	rel, err := filepath.Rel(filepath.Clean(baseDir), filepath.Clean(targetDir))
	if err != nil {
		return false, err
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))), nil
}

// StageSnapshotDir optionally checkpoints dbDir and materializes an isolated
// physical snapshot directory (copying mutable metadata files and
// live-appendable .log segments bounded to their initial size, and hardlinking
// write-once .tca assets with copy fallback on EXDEV/EMLINK) so uploads never
// read a mutating live DB directory. When opts.StagingRoot is non-empty, temp
// subdirectories are created inside it instead of the OS temp dir. When
// opts.MaxBytes > 0, copied metadata and .log bytes (plus any .tca copy
// fallback) are bounded to opts.MaxBytes and the staging dir is cleaned up on
// overflow. Any db.PrepareSnapshot lock is released before returning so no
// store lock is held across remote network I/O.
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
	stagingRoot := strings.TrimSpace(opts.StagingRoot)
	effectiveRoot := stagingRoot
	if effectiveRoot == "" {
		effectiveRoot = os.TempDir()
	}
	if effectiveRoot != "" {
		effectiveRoot = filepath.Clean(effectiveRoot)
		// Reject staging roots (including the default OS temp dir) equal to or
		// beneath dbDir BEFORE running Checkpoint or creating any directory
		// inside dbDir.
		if err := ValidateStagingRootAgainstDirs(effectiveRoot, []string{dbDir}); err != nil {
			return "", nil, err
		}
	}
	if opts.Checkpoint != nil {
		if err := opts.Checkpoint(ctx); err != nil {
			return "", nil, fmt.Errorf("objstore: checkpoint: %w", err)
		}
	}
	absDir, err := filepath.Abs(filepath.Clean(dbDir))
	if err != nil {
		return "", nil, fmt.Errorf("objstore: resolve snapshot source %q: %w", dbDir, err)
	}
	resolvedDir, err := filepath.EvalSymlinks(absDir)
	if err != nil {
		return "", nil, fmt.Errorf("objstore: resolve snapshot source %q: %w", dbDir, err)
	}

	if effectiveRoot != "" {
		// Re-validate against the resolved source DB directory BEFORE creating
		// any directory inside dbDir.
		if err := ValidateStagingRootAgainstDirs(effectiveRoot, []string{resolvedDir}); err != nil {
			return "", nil, err
		}
	}
	if stagingRoot != "" {
		stagingRoot = filepath.Clean(stagingRoot)
		if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
			return "", nil, fmt.Errorf("objstore: create snapshot staging root %q: %w", stagingRoot, err)
		}
		absStageRoot, err := filepath.Abs(stagingRoot)
		if err != nil {
			return "", nil, fmt.Errorf("objstore: resolve snapshot staging root %q: %w", stagingRoot, err)
		}
		resolvedStageRoot, err := filepath.EvalSymlinks(absStageRoot)
		if err != nil {
			return "", nil, fmt.Errorf("objstore: resolve snapshot staging root %q: %w", stagingRoot, err)
		}
		if inside, relErr := isSameOrWithinDir(resolvedDir, resolvedStageRoot); relErr != nil {
			return "", nil, fmt.Errorf("objstore: validate snapshot staging root %q: %w", stagingRoot, relErr)
		} else if inside {
			return "", nil, fmt.Errorf("objstore: snapshot staging root %q must not be equal to or inside source database directory %q", stagingRoot, resolvedDir)
		}
		stagingRoot = resolvedStageRoot
	}
	// Hold shared staging-root lock around MkdirTemp + per-stage LOCK creation
	// so sweepers (which take exclusive root lock) never observe an unowned dir.
	releaseRoot, _, rootErr := acquireStagingRootLock(ctx, stagingRoot, false)
	if rootErr != nil {
		return "", nil, fmt.Errorf("objstore: lock snapshot staging root %q: %w", stagingRoot, rootErr)
	}
	mktempRoot := stagingRoot
	if mktempRoot == "" {
		mktempRoot = effectiveRoot
	}
	stageDir, err := os.MkdirTemp(mktempRoot, snapshotStageDirPrefix+"*")
	if err != nil {
		releaseRoot()
		return "", nil, fmt.Errorf("objstore: create snapshot stage dir: %w", err)
	}
	unlockStage, lockErr := acquireStageDirLock(stageDir)
	releaseRoot()
	if lockErr != nil {
		_ = os.RemoveAll(stageDir)
		return "", nil, fmt.Errorf("objstore: lock snapshot stage dir %q: %w", stageDir, lockErr)
	}
	var cleanupOnce sync.Once
	cleanup = func() {
		cleanupOnce.Do(func() {
			_ = removeStageDirContentsThenDir(stageDir)
			unlockStage()
		})
	}

	// Fast/verified path when the source LOCK can be acquired shared (closed or
	// externally read-only stores).
	_, prepErr := db.PrepareSnapshot(ctx, resolvedDir, db.SnapshotPolicy{
		VerifyOnly:     true,
		ReadOnlySource: true,
		Stage: func(stageCtx context.Context, _ db.SnapshotPreparation) error {
			return populateSnapshotStageOnceWithHookAndBudget(stageCtx, resolvedDir, stageDir, opts.MaxBytes, nil)
		},
	})
	if prepErr == nil {
		return stageDir, cleanup, nil
	}
	if !errors.Is(prepErr, db.ErrLocked) {
		cleanup()
		return "", nil, prepErr
	}

	// Live RW stores hold LOCK_EX via flock, so retry metadata-verified staging
	// until all metadata files (including index.db) and immutable inventories
	// match before and after staging.
	var lastErr error
	for attempt := 0; attempt < maxLiveSnapshotStageAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			cleanup()
			return "", nil, err
		}
		if attempt > 0 {
			if err := clearDirContents(stageDir); err != nil {
				cleanup()
				return "", nil, err
			}
		}
		if err := populateSnapshotStageOnceWithHookAndBudget(ctx, resolvedDir, stageDir, opts.MaxBytes, nil); err == nil {
			return stageDir, cleanup, nil
		} else {
			if errors.Is(err, ErrStagingBudgetExceeded) {
				cleanup()
				return "", nil, err
			}
			lastErr = err
		}
	}
	cleanup()
	return "", nil, fmt.Errorf("objstore: stage live snapshot after %d attempts: %w", maxLiveSnapshotStageAttempts, lastErr)
}

type metaDigest struct {
	size   int64
	sha256 string
}

type stagingByteBudget struct {
	max  int64
	used int64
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
	return populateSnapshotStageOnceWithHookAndBudget(ctx, srcDir, dstDir, 0, nil)
}

func populateSnapshotStageOnceWithHook(ctx context.Context, srcDir, dstDir string, beforeCopyMeta func()) error {
	return populateSnapshotStageOnceWithHookAndBudget(ctx, srcDir, dstDir, 0, beforeCopyMeta)
}

func populateSnapshotStageOnceWithHookAndBudget(ctx context.Context, srcDir, dstDir string, maxBytes int64, beforeCopyMeta func()) error {
	metaFiles, immutableFiles, err := walkSnapshotFiles(ctx, srcDir)
	if err != nil {
		return err
	}
	if len(metaFiles) == 0 {
		return errors.New("objstore: snapshot source has no metadata files")
	}

	var budget *stagingByteBudget
	if maxBytes > 0 {
		var estimated int64
		for _, rel := range metaFiles {
			info, err := os.Stat(filepath.Join(srcDir, filepath.FromSlash(rel)))
			if err != nil {
				return fmt.Errorf("objstore: stat metadata %q: %w", rel, err)
			}
			sz := info.Size()
			if sz > maxBytes-estimated {
				return fmt.Errorf("%w: estimated >= %d bytes exceeds limit %d bytes (at %q)", ErrStagingBudgetExceeded, estimated+sz, maxBytes, rel)
			}
			estimated += sz
		}
		for _, rel := range immutableFiles {
			if strings.HasSuffix(rel, ".tca") {
				// Write-once .tca assets are hardlinked when possible (0 copied bytes).
				continue
			}
			info, err := os.Stat(filepath.Join(srcDir, filepath.FromSlash(rel)))
			if err != nil {
				return fmt.Errorf("objstore: stat immutable %q: %w", rel, err)
			}
			sz := info.Size()
			if sz > maxBytes-estimated {
				return fmt.Errorf("%w: estimated >= %d bytes exceeds limit %d bytes (at %q)", ErrStagingBudgetExceeded, estimated+sz, maxBytes, rel)
			}
			estimated += sz
		}
		budget = &stagingByteBudget{max: maxBytes}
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
			return err
		}
		d, err := copyFileWithDigest(ctx, rel, filepath.Join(srcDir, filepath.FromSlash(rel)), filepath.Join(dstDir, filepath.FromSlash(rel)), buf, budget)
		if err != nil {
			return fmt.Errorf("objstore: copy metadata %q: %w", rel, err)
		}
		preMeta[rel] = d
	}

	preImm := make(map[string]os.FileInfo, len(immutableFiles))
	for _, rel := range immutableFiles {
		if err := ctx.Err(); err != nil {
			return err
		}
		src := filepath.Join(srcDir, filepath.FromSlash(rel))
		dst := filepath.Join(dstDir, filepath.FromSlash(rel))
		info, err := stageImmutableFile(ctx, rel, src, dst, buf, budget)
		if err != nil {
			return fmt.Errorf("objstore: stage immutable %q: %w", rel, err)
		}
		preImm[rel] = info
	}

	// Re-walk BOTH metadata and immutable files and verify:
	// 1. Metadata file set and SHA-256 digests are unchanged (no root publish or rewrite).
	// 2. Immutable file set, size, mtime, and inode are unchanged (no new/deleted/replaced/grown segment).
	postMetaFiles, postImmFiles, err := walkSnapshotFiles(ctx, srcDir)
	if err != nil {
		return err
	}
	if len(postMetaFiles) != len(preMeta) {
		return errors.New("objstore: metadata file list changed during snapshot staging")
	}
	for _, rel := range postMetaFiles {
		want, ok := preMeta[rel]
		if !ok {
			return fmt.Errorf("objstore: metadata file %q appeared during snapshot staging", rel)
		}
		got, err := digestFile(ctx, filepath.Join(srcDir, filepath.FromSlash(rel)), buf)
		if err != nil {
			return fmt.Errorf("objstore: re-hash metadata %q: %w", rel, err)
		}
		if got != want {
			return fmt.Errorf("objstore: metadata file %q changed during snapshot staging", rel)
		}
	}
	if len(postImmFiles) != len(preImm) {
		return errors.New("objstore: immutable file list changed during snapshot staging")
	}
	for _, rel := range postImmFiles {
		want, ok := preImm[rel]
		if !ok {
			return fmt.Errorf("objstore: immutable file %q appeared during snapshot staging", rel)
		}
		got, err := os.Stat(filepath.Join(srcDir, filepath.FromSlash(rel)))
		if err != nil {
			return fmt.Errorf("objstore: re-stat immutable %q: %w", rel, err)
		}
		if got.Size() != want.Size() || !got.ModTime().Equal(want.ModTime()) || !os.SameFile(got, want) {
			return fmt.Errorf("objstore: immutable file %q changed during snapshot staging", rel)
		}
	}
	return nil
}

func walkSnapshotFiles(ctx context.Context, root string) (metaFiles, immutableFiles []string, err error) {
	err = filepath.WalkDir(root, func(absPath string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if absPath == root {
			return nil
		}
		rel, err := filepath.Rel(root, absPath)
		if err != nil {
			return err
		}
		relSlash := filepath.ToSlash(rel)
		if entry.IsDir() {
			if relSlash == "wal" || strings.HasPrefix(relSlash, "wal/") {
				return filepath.SkipDir
			}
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
	if err != nil {
		return nil, nil, err
	}
	sort.Strings(metaFiles)
	sort.Strings(immutableFiles)
	return metaFiles, immutableFiles, nil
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

func copyFileWithDigest(ctx context.Context, rel, src, dst string, buf []byte, budget *stagingByteBudget) (metaDigest, error) {
	in, err := os.Open(src)
	if err != nil {
		return metaDigest{}, err
	}
	defer in.Close()
	info, err := in.Stat()
	if err != nil {
		return metaDigest{}, err
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		return metaDigest{}, err
	}
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return metaDigest{}, err
	}
	h := sha256.New()
	var size int64
	for {
		if err := ctx.Err(); err != nil {
			_ = out.Close()
			_ = os.Remove(dst)
			return metaDigest{}, err
		}
		n, rErr := in.Read(buf)
		if n > 0 {
			if err := budget.add(int64(n), rel); err != nil {
				_ = out.Close()
				_ = os.Remove(dst)
				return metaDigest{}, err
			}
			if _, wErr := out.Write(buf[:n]); wErr != nil {
				_ = out.Close()
				_ = os.Remove(dst)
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
			_ = os.Remove(dst)
			return metaDigest{}, rErr
		}
	}
	if err := out.Close(); err != nil {
		_ = os.Remove(dst)
		return metaDigest{}, err
	}
	_ = os.Chtimes(dst, info.ModTime(), info.ModTime())
	return metaDigest{size: size, sha256: hex.EncodeToString(h.Sum(nil))}, nil
}

func digestFile(ctx context.Context, src string, buf []byte) (metaDigest, error) {
	in, err := os.Open(src)
	if err != nil {
		return metaDigest{}, err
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

func stageImmutableFile(ctx context.Context, rel, src, dst string, buf []byte, budget *stagingByteBudget) (os.FileInfo, error) {
	preInfo, err := os.Stat(src)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		return nil, err
	}
	// Only write-once .tca column assets may be hardlinked. Live .log segments
	// may still be appended to by active writers after os.Link, so always copy
	// them bounded to their initial size so subsequent appends cannot alter
	// the staged snapshot bytes.
	if strings.HasSuffix(rel, ".tca") {
		if linkErr := os.Link(src, dst); linkErr == nil {
			postInfo, err := os.Stat(src)
			if err != nil {
				_ = os.Remove(dst)
				return nil, err
			}
			if postInfo.Size() != preInfo.Size() || !postInfo.ModTime().Equal(preInfo.ModTime()) || !os.SameFile(postInfo, preInfo) {
				_ = os.Remove(dst)
				return nil, fmt.Errorf("immutable asset changed during staging (%d -> %d)", preInfo.Size(), postInfo.Size())
			}
			return preInfo, nil
		} else if !isHardlinkFallbackErr(linkErr) {
			return nil, linkErr
		}
	}
	if err := copyFileBounded(ctx, rel, src, dst, preInfo, buf, budget); err != nil {
		_ = os.Remove(dst)
		return nil, err
	}
	postInfo, err := os.Stat(src)
	if err != nil {
		_ = os.Remove(dst)
		return nil, err
	}
	if postInfo.Size() != preInfo.Size() || !postInfo.ModTime().Equal(preInfo.ModTime()) || !os.SameFile(postInfo, preInfo) {
		_ = os.Remove(dst)
		return nil, fmt.Errorf("immutable segment changed during copy staging (%d -> %d)", preInfo.Size(), postInfo.Size())
	}
	return preInfo, nil
}

func copyFileBounded(ctx context.Context, rel, src, dst string, preInfo os.FileInfo, buf []byte, budget *stagingByteBudget) error {
	expected := preInfo.Size()
	if err := budget.checkRemaining(expected, rel); err != nil {
		return err
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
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
			if _, wErr := out.Write(buf[:n]); wErr != nil {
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
		return fmt.Errorf("bounded copy size mismatch: got %d, want %d", written, expected)
	}
	_ = os.Chtimes(dst, preInfo.ModTime(), preInfo.ModTime())
	return nil
}

func clearDirContents(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		// Preserve the stage owner LOCK file across live snapshot retries and
		// until payload cleanup succeeds.
		if entry.Name() == snapshotStageLockFileName {
			continue
		}
		if err := os.RemoveAll(filepath.Join(dir, entry.Name())); err != nil {
			return err
		}
	}
	return nil
}

// removeStageDirContentsThenDir removes every payload entry inside stageDir
// except snapshotStageLockFileName first, and removes the LOCK marker and
// stageDir itself only after payload cleanup succeeds. If removal fails or is
// interrupted, LOCK remains in place so the next sweep can safely reclaim the
// directory.
func removeStageDirContentsThenDir(stageDir string) error {
	if err := clearDirContents(stageDir); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	lockPath := filepath.Join(stageDir, snapshotStageLockFileName)
	if err := os.Remove(lockPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.Remove(stageDir); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}
