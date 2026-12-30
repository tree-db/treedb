//go:build linux || darwin

package objstore

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

var (
	writeStageDirNonceFile = func(f *os.File, body string) error {
		_, err := f.WriteString(body)
		return err
	}
	removeStageDirAtFunc = func(parentFD int, base string) error {
		return unix.Unlinkat(parentFD, base, unix.AT_REMOVEDIR)
	}
	removeQuarantineWrapperAtFunc = func(parentFD int, base string) error {
		return unix.Unlinkat(parentFD, base, unix.AT_REMOVEDIR)
	}
	renameatNoReplaceFunc     = renameatNoReplace
	syncDirFDFunc             = syncDirFD
	readQuarantineOwnerAtFunc = readOptionalRegularFileAt
	beforeFinalReapMove       func(parentFD int, base string)
	afterFinalReapMove        func(parentFD int, base string)
	beforePendingReapMove     func(parentFD int, pendingBase string)
	errOptionalFileNotRegular = errors.New("objstore: file is not a regular file")
	errOptionalFileOversized  = errors.New("objstore: file exceeds maximum size")
)

func syncDirFD(fd int) error {
	err := unix.Fsync(fd)
	if err != nil &&
		!errors.Is(err, syscall.EINVAL) &&
		!errors.Is(err, syscall.EROFS) &&
		!errors.Is(err, syscall.ENOTSUP) &&
		!errors.Is(err, syscall.EOPNOTSUPP) &&
		!errors.Is(err, syscall.EBADF) {
		return err
	}
	return nil
}

func isUnownedQuarantineOwnerError(err error) bool {
	return errors.Is(err, errOptionalFileNotRegular) ||
		errors.Is(err, errOptionalFileOversized) ||
		errors.Is(err, unix.ELOOP) ||
		errors.Is(err, unix.EISDIR) ||
		errors.Is(err, unix.ENOTDIR)
}

const (
	stageDirLockSupported    = true
	stagingRootLockFileName  = ".treedb-objstore-staging.root.lock"
	stageOwnerMarkerPrefix   = "treedb-objstore-stage-v1\n"
	stageNonceFileName       = ".treedb-stage-nonce"
	stageNonceBytes          = 16
	stageNonceHexLen         = stageNonceBytes * 2
	maxStageOwnerRecordBytes = 4096
)

func formatStageOwnerMarkerHeader(info os.FileInfo) (string, bool) {
	if info == nil || !info.IsDir() {
		return "", false
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || st == nil {
		return "", false
	}
	return fmt.Sprintf("%sdir=%d:%d\nnonce=", stageOwnerMarkerPrefix, uint64(st.Dev), uint64(st.Ino)), true
}

func formatStageOwnerMarker(info os.FileInfo, nonce string) (string, bool) {
	if !isValidStageNonce(nonce) {
		return "", false
	}
	header, ok := formatStageOwnerMarkerHeader(info)
	if !ok {
		return "", false
	}
	return header + nonce + "\n", true
}

// parseStageOwnerMarker strictly parses the exact owner marker produced by
// formatStageOwnerMarker:
//
//	treedb-objstore-stage-v1\n
//	dir=<uint64>:<uint64>\n
//	nonce=<32-lowercase-hex>\n
func parseStageOwnerMarker(raw string) (dev uint64, ino uint64, nonce string, ok bool) {
	if !strings.HasPrefix(raw, stageOwnerMarkerPrefix) || !strings.HasSuffix(raw, "\n") {
		return 0, 0, "", false
	}
	rest := strings.TrimPrefix(raw, stageOwnerMarkerPrefix)
	lines := strings.Split(strings.TrimSuffix(rest, "\n"), "\n")
	if len(lines) != 2 {
		return 0, 0, "", false
	}
	if !strings.HasPrefix(lines[0], "dir=") || !strings.HasPrefix(lines[1], "nonce=") {
		return 0, 0, "", false
	}
	devStr, inoStr, hasColon := strings.Cut(strings.TrimPrefix(lines[0], "dir="), ":")
	if !hasColon {
		return 0, 0, "", false
	}
	d, err := strconv.ParseUint(devStr, 10, 64)
	if err != nil {
		return 0, 0, "", false
	}
	i, err := strconv.ParseUint(inoStr, 10, 64)
	if err != nil {
		return 0, 0, "", false
	}
	n := strings.TrimPrefix(lines[1], "nonce=")
	if !isValidStageNonce(n) {
		return 0, 0, "", false
	}
	if raw != fmt.Sprintf("%sdir=%d:%d\nnonce=%s\n", stageOwnerMarkerPrefix, d, i, n) {
		return 0, 0, "", false
	}
	return d, i, n, true
}

func isValidStageNonce(nonce string) bool {
	if len(nonce) != stageNonceHexLen {
		return false
	}
	for i := 0; i < len(nonce); i++ {
		c := nonce[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func newStageNonce() (string, error) {
	var raw [stageNonceBytes]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw[:]), nil
}

func flockRetryEINTR(fd int, how int) error {
	for {
		err := syscall.Flock(fd, how)
		if !errors.Is(err, syscall.EINTR) {
			return err
		}
	}
}

func flockStagingRootFile(ctx context.Context, f *os.File, exclusive bool) (release func(), acquired bool, err error) {
	if exclusive {
		if err := flockRetryEINTR(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
			_ = f.Close()
			if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
				return nil, false, nil
			}
			return nil, false, err
		}
	} else {
		backoff := time.Millisecond
		for {
			if err := ctx.Err(); err != nil {
				_ = f.Close()
				return nil, false, err
			}
			err := flockRetryEINTR(int(f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB)
			if err == nil {
				break
			}
			if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) {
				_ = f.Close()
				return nil, false, err
			}
			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				_ = f.Close()
				return nil, false, ctx.Err()
			case <-timer.C:
			}
			if backoff < 10*time.Millisecond {
				backoff *= 2
			}
		}
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
			_ = f.Close()
		})
	}, true, nil
}

// acquireStagingRootLock acquires a shared (for snapshot staging) or
// non-blocking exclusive (for stale-directory sweeping) flock on
// <root>/.treedb-objstore-staging.root.lock. Shared locks let concurrent
// captures run in parallel while serializing stage allocation + owner-lock
// creation against sweepers. Shared waits poll with LOCK_SH|LOCK_NB and honor
// ctx cancellation; exclusive acquisitions are always non-blocking.
func acquireStagingRootLock(ctx context.Context, root string, exclusive bool) (release func(), acquired bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if root == "" {
		return func() {}, true, nil
	}
	lockPath := filepath.Join(root, stagingRootLockFileName)
	f, err := os.OpenFile(lockPath, os.O_RDWR|os.O_CREATE|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, false, err
	}
	return flockStagingRootFile(ctx, f, exclusive)
}

// openFileInRootNoFollow opens a single-component file directly inside root
// via kernel openat(..., O_NOFOLLOW) so Go's os.Root in-root symlink resolver
// cannot follow an in-root symlink at name.
func openFileInRootNoFollow(root *os.Root, name string, flags int, perm uint32) (*os.File, error) {
	if root == nil {
		return nil, errors.New("objstore: nil root handle")
	}
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, "/\\") {
		return nil, fmt.Errorf("objstore: invalid in-root file name %q", name)
	}
	dirFile, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	defer dirFile.Close()
	fd, err := unix.Openat(int(dirFile.Fd()), name, flags|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, perm)
	if err != nil {
		return nil, &os.PathError{Op: "openat", Path: name, Err: err}
	}
	return os.NewFile(uintptr(fd), name), nil
}

// acquireStagingRootLockInRoot acquires the staging root lock strictly inside
// the validated staging root handle so path swaps cannot redirect lock opens
// and in-root symlinks at the lock name are rejected atomically by O_NOFOLLOW.
func acquireStagingRootLockInRoot(ctx context.Context, rootHandle *os.Root, exclusive bool) (release func(), acquired bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if rootHandle == nil {
		return func() {}, true, nil
	}
	f, err := openFileInRootNoFollow(rootHandle, stagingRootLockFileName, unix.O_RDWR|unix.O_CREAT, 0o600)
	if err != nil {
		return nil, false, err
	}
	fi, statErr := f.Stat()
	if statErr != nil {
		_ = f.Close()
		return nil, false, statErr
	}
	if !fi.Mode().IsRegular() {
		_ = f.Close()
		return nil, false, fmt.Errorf("objstore: staging root lock %q is not a regular file", stagingRootLockFileName)
	}
	return flockStagingRootFile(ctx, f, exclusive)
}

func tryAcquireStagingRootLockShared(root string) (release func(), acquired bool, err error) {
	if root == "" {
		return func() {}, true, nil
	}
	lockPath := filepath.Join(root, stagingRootLockFileName)
	f, err := os.OpenFile(lockPath, os.O_RDWR|os.O_CREATE|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, false, err
	}
	if err := flockRetryEINTR(int(f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, false, nil
		}
		return nil, false, err
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
			_ = f.Close()
		})
	}, true, nil
}

func stageOwnerLockPath(dir string) string {
	return dir + ".lock"
}

// acquireStageDirLock writes a per-stage cryptographic nonce into
// <dir>/.treedb-stage-nonce and locks sibling <dir>.lock recording both the
// directory's filesystem identity (dev:ino) and that nonce. It also returns
// lockInfo for the newly created lock file so cleanup removes only that exact
// inode. Callers return <dir>/data to consumers so the staged database
// directory itself contains no dotfiles or lockfiles.
func acquireStageDirLock(dir string) (string, os.FileInfo, func(), error) {
	nonce, _, lockInfo, unlock, err := acquireStageDirLockWithInfo(dir)
	return nonce, lockInfo, unlock, err
}

func acquireStageDirLockWithInfo(dir string) (string, os.FileInfo, os.FileInfo, func(), error) {
	cleanDir := filepath.Clean(dir)
	parentDir := filepath.Dir(cleanDir)
	base := filepath.Base(cleanDir)
	if base == "" || base == "." || base == ".." {
		return "", nil, nil, nil, fmt.Errorf("objstore: invalid stage directory %q", dir)
	}
	parentRoot, err := os.OpenRoot(parentDir)
	if err != nil {
		return "", nil, nil, nil, err
	}
	defer parentRoot.Close()
	candRoot, err := parentRoot.OpenRoot(base)
	if err != nil {
		return "", nil, nil, nil, err
	}
	defer candRoot.Close()
	return acquireStageDirLockInRoot(parentRoot, base, candRoot)
}

func removeStageOwnerLockInRoot(stagingRoot *os.Root, lockBase string, expectedInfo os.FileInfo) error {
	if stagingRoot == nil {
		return nil
	}
	if lockBase == "" || lockBase == "." || lockBase == ".." || strings.ContainsAny(lockBase, "/\\") {
		return fmt.Errorf("objstore: refusing to unlink invalid stage lock name %q", lockBase)
	}
	curInfo, err := stagingRoot.Lstat(lockBase)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if !curInfo.Mode().IsRegular() {
		return nil
	}
	if expectedInfo != nil && !sameFileFunc(curInfo, expectedInfo) {
		return nil
	}
	if err := stagingRoot.Remove(lockBase); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// acquireStageDirLockInRoot creates the per-stage cryptographic nonce strictly
// inside candRoot with O_CREATE|O_EXCL and creates+locks the sibling owner file
// strictly inside stagingRoot with O_CREATE|O_EXCL. Any rollback removes only
// the handle-bound nonce and identity-matched owner lock file.
func acquireStageDirLockInRoot(stagingRoot *os.Root, stageBase string, candRoot *os.Root) (string, os.FileInfo, os.FileInfo, func(), error) {
	if stagingRoot == nil || candRoot == nil {
		return "", nil, nil, nil, errors.New("objstore: nil staging or candidate root handle")
	}
	if stageBase == "" || stageBase == "." || stageBase == ".." || strings.ContainsAny(stageBase, "/\\") {
		return "", nil, nil, nil, fmt.Errorf("objstore: invalid stage directory base %q", stageBase)
	}
	dirInfo, err := candRoot.Stat(".")
	if err != nil {
		return "", nil, nil, nil, err
	}
	nonce, err := newStageNonce()
	if err != nil {
		return "", nil, nil, nil, err
	}
	marker, ok := formatStageOwnerMarker(dirInfo, nonce)
	if !ok {
		return "", nil, nil, nil, fmt.Errorf("objstore: cannot read directory identity for %q", stageBase)
	}
	nf, err := openFileInRootNoFollow(candRoot, stageNonceFileName, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL, 0o600)
	if err != nil {
		return "", nil, nil, nil, err
	}
	if _, err := nf.WriteString(nonce + "\n"); err != nil {
		_ = nf.Close()
		_ = candRoot.Remove(stageNonceFileName)
		return "", nil, nil, nil, err
	}
	if err := nf.Sync(); err != nil {
		_ = nf.Close()
		_ = candRoot.Remove(stageNonceFileName)
		return "", nil, nil, nil, err
	}
	if err := nf.Close(); err != nil {
		_ = candRoot.Remove(stageNonceFileName)
		return "", nil, nil, nil, err
	}

	lockBase := stageBase + ".lock"
	// Always create a brand-new sibling lock file inside stagingRoot with
	// O_CREAT|O_EXCL|O_NOFOLLOW so an existing file or in-root symlink is
	// never followed, truncated, or overwritten.
	f, err := openFileInRootNoFollow(stagingRoot, lockBase, unix.O_RDWR|unix.O_CREAT|unix.O_EXCL, 0o600)
	if err != nil {
		_ = candRoot.Remove(stageNonceFileName)
		return "", nil, nil, nil, err
	}
	lockInfo, statErr := f.Stat()
	if statErr != nil {
		_ = f.Close()
		_ = stagingRoot.Remove(lockBase)
		_ = candRoot.Remove(stageNonceFileName)
		return "", nil, nil, nil, statErr
	}
	if err := flockRetryEINTR(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		_ = removeStageOwnerLockInRoot(stagingRoot, lockBase, lockInfo)
		_ = candRoot.Remove(stageNonceFileName)
		return "", nil, nil, nil, err
	}
	cleanupFail := func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
		_ = removeStageOwnerLockInRoot(stagingRoot, lockBase, lockInfo)
		_ = candRoot.Remove(stageNonceFileName)
	}
	if _, err := f.WriteString(marker); err != nil {
		cleanupFail()
		return "", nil, nil, nil, err
	}
	if err := f.Sync(); err != nil {
		cleanupFail()
		return "", nil, nil, nil, err
	}
	var once sync.Once
	return nonce, dirInfo, lockInfo, func() {
		once.Do(func() {
			_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
			_ = f.Close()
		})
	}, nil
}

// tryLockExistingStageDirForSweep attempts a non-blocking exclusive flock on an
// existing sibling <dir>.lock without creating it, verifies the file content
// matches the exact header bound to expectedInfo's filesystem identity (dev:ino),
// and extracts the per-stage nonce that callers MUST also verify inside
// <dir>/.treedb-stage-nonce via os.OpenRoot before removing any contents. This
// defends against inode reuse where an orphaned sidecar outlives its original
// directory and a replacement later reuses the same path and inode. Callers
// MUST keep release open until payload, directory, and lock-file removal finish.
func tryLockExistingStageDirForSweep(dir string, expectedInfo os.FileInfo) (nonce string, lockInfo os.FileInfo, release func(), locked bool, err error) {
	header, ok := formatStageOwnerMarkerHeader(expectedInfo)
	if !ok {
		return "", nil, nil, false, nil
	}
	expectedLen := len(header) + stageNonceHexLen + 1
	lockPath := stageOwnerLockPath(dir)
	f, err := os.OpenFile(lockPath, os.O_RDWR|syscall.O_NOFOLLOW, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", nil, nil, false, nil
		}
		return "", nil, nil, false, err
	}
	unlockAndClose := func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
	}
	if err := flockRetryEINTR(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return "", nil, nil, false, nil
		}
		return "", nil, nil, false, err
	}
	fdInfo, fdErr := f.Stat()
	pathInfo, pathErr := os.Lstat(lockPath)
	if fdErr != nil || pathErr != nil || !fdInfo.Mode().IsRegular() || !pathInfo.Mode().IsRegular() || !os.SameFile(fdInfo, pathInfo) {
		unlockAndClose()
		if fdErr != nil {
			return "", nil, nil, false, fdErr
		}
		if pathErr != nil {
			if errors.Is(pathErr, os.ErrNotExist) {
				return "", nil, nil, false, nil
			}
			return "", nil, nil, false, pathErr
		}
		return "", nil, nil, false, errors.New("objstore: stage lock file changed during open")
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		unlockAndClose()
		return "", nil, nil, false, err
	}
	buf, err := io.ReadAll(io.LimitReader(f, int64(expectedLen)+1))
	if err != nil {
		unlockAndClose()
		return "", nil, nil, false, err
	}
	raw := string(buf)
	if len(raw) != expectedLen || !strings.HasPrefix(raw, header) || !strings.HasSuffix(raw, "\n") {
		unlockAndClose()
		return "", nil, nil, false, nil
	}
	nonce = raw[len(header) : len(header)+stageNonceHexLen]
	if !isValidStageNonce(nonce) {
		unlockAndClose()
		return "", nil, nil, false, nil
	}
	var once sync.Once
	return nonce, fdInfo, func() {
		once.Do(unlockAndClose)
	}, true, nil
}

func tryLockExistingStageDirForSweepWithID(dir string, wantDev, wantIno uint64) (nonce string, lockInfo os.FileInfo, release func(), locked bool, busy bool, err error) {
	header := fmt.Sprintf("%sdir=%d:%d\nnonce=", stageOwnerMarkerPrefix, wantDev, wantIno)
	expectedLen := len(header) + stageNonceHexLen + 1
	lockPath := stageOwnerLockPath(dir)
	f, err := os.OpenFile(lockPath, os.O_RDWR|syscall.O_NOFOLLOW, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", nil, nil, false, false, nil
		}
		return "", nil, nil, false, false, err
	}
	unlockAndClose := func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
	}
	if err := flockRetryEINTR(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return "", nil, nil, false, true, nil
		}
		return "", nil, nil, false, false, err
	}
	fdInfo, fdErr := f.Stat()
	pathInfo, pathErr := os.Lstat(lockPath)
	if fdErr != nil || pathErr != nil || !fdInfo.Mode().IsRegular() || !pathInfo.Mode().IsRegular() || !os.SameFile(fdInfo, pathInfo) {
		unlockAndClose()
		if fdErr != nil {
			return "", nil, nil, false, false, fdErr
		}
		if pathErr != nil {
			if errors.Is(pathErr, os.ErrNotExist) {
				return "", nil, nil, false, false, nil
			}
			return "", nil, nil, false, false, pathErr
		}
		return "", nil, nil, false, false, errors.New("objstore: stage lock file changed during open")
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		unlockAndClose()
		return "", nil, nil, false, false, err
	}
	buf, err := io.ReadAll(io.LimitReader(f, int64(expectedLen)+1))
	if err != nil {
		unlockAndClose()
		return "", nil, nil, false, false, err
	}
	raw := string(buf)
	if len(raw) != expectedLen || !strings.HasPrefix(raw, header) || !strings.HasSuffix(raw, "\n") {
		unlockAndClose()
		return "", nil, nil, false, false, nil
	}
	nonce = raw[len(header) : len(header)+stageNonceHexLen]
	if !isValidStageNonce(nonce) {
		unlockAndClose()
		return "", nil, nil, false, false, nil
	}
	var once sync.Once
	return nonce, fdInfo, func() {
		once.Do(unlockAndClose)
	}, true, false, nil
}

func tryLockExistingStageDirForSweepInRoot(stagingRoot *os.Root, stageBase string, expectedInfo os.FileInfo) (nonce string, lockInfo os.FileInfo, release func(), locked bool, err error) {
	if stagingRoot == nil {
		return "", nil, nil, false, errors.New("objstore: nil staging root handle")
	}
	header, ok := formatStageOwnerMarkerHeader(expectedInfo)
	if !ok {
		return "", nil, nil, false, nil
	}
	nonce, lockInfo, release, locked, _, err = tryLockExistingStageDirHeaderInRoot(stagingRoot, stageBase, header)
	return nonce, lockInfo, release, locked, err
}

func tryLockExistingStageDirForSweepWithIDInRoot(stagingRoot *os.Root, stageBase string, wantDev, wantIno uint64) (nonce string, lockInfo os.FileInfo, release func(), locked bool, busy bool, err error) {
	if stagingRoot == nil {
		return "", nil, nil, false, false, errors.New("objstore: nil staging root handle")
	}
	header := fmt.Sprintf("%sdir=%d:%d\nnonce=", stageOwnerMarkerPrefix, wantDev, wantIno)
	return tryLockExistingStageDirHeaderInRoot(stagingRoot, stageBase, header)
}

func tryLockExistingStageDirHeaderInRoot(stagingRoot *os.Root, stageBase, header string) (nonce string, lockInfo os.FileInfo, release func(), locked bool, busy bool, err error) {
	if stageBase == "" || stageBase == "." || stageBase == ".." || strings.ContainsAny(stageBase, "/\\") {
		return "", nil, nil, false, false, nil
	}
	expectedLen := len(header) + stageNonceHexLen + 1
	lockBase := stageBase + ".lock"
	f, err := openFileInRootNoFollow(stagingRoot, lockBase, unix.O_RDWR, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ENOENT) {
			return "", nil, nil, false, false, nil
		}
		return "", nil, nil, false, false, err
	}
	unlockAndClose := func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
	}
	if err := flockRetryEINTR(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return "", nil, nil, false, true, nil
		}
		return "", nil, nil, false, false, err
	}
	fdInfo, fdErr := f.Stat()
	pathInfo, pathErr := stagingRoot.Lstat(lockBase)
	if fdErr != nil || pathErr != nil || !fdInfo.Mode().IsRegular() || !pathInfo.Mode().IsRegular() || !os.SameFile(fdInfo, pathInfo) {
		unlockAndClose()
		if fdErr != nil {
			return "", nil, nil, false, false, fdErr
		}
		if pathErr != nil {
			if errors.Is(pathErr, os.ErrNotExist) {
				return "", nil, nil, false, false, nil
			}
			return "", nil, nil, false, false, pathErr
		}
		return "", nil, nil, false, false, errors.New("objstore: stage lock file changed during open")
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		unlockAndClose()
		return "", nil, nil, false, false, err
	}
	buf, err := io.ReadAll(io.LimitReader(f, int64(expectedLen)+1))
	if err != nil {
		unlockAndClose()
		return "", nil, nil, false, false, err
	}
	raw := string(buf)
	if len(raw) != expectedLen || !strings.HasPrefix(raw, header) || !strings.HasSuffix(raw, "\n") {
		unlockAndClose()
		return "", nil, nil, false, false, nil
	}
	nonce = raw[len(header) : len(header)+stageNonceHexLen]
	if !isValidStageNonce(nonce) {
		unlockAndClose()
		return "", nil, nil, false, false, nil
	}
	var once sync.Once
	return nonce, fdInfo, func() {
		once.Do(unlockAndClose)
	}, true, false, nil
}

const (
	stageReapDirPrefix     = ".treedb-reap-"
	stageReapOwnerSuffix   = ".owner"
	stageReapOwnerHeaderV1 = "treedb-objstore-reap-v1\n"
)

type stageReapOwnerRecord struct {
	reapDev      uint64
	reapIno      uint64
	stageDev     uint64
	stageIno     uint64
	stageBase    string
	nonce        string
	nonRecursive bool
}

func stageReapOwnerPath(reapDir string) string {
	return reapDir + stageReapOwnerSuffix
}

func formatStageReapOwnerRecord(rec stageReapOwnerRecord) string {
	base := fmt.Sprintf("%sreap=%d:%d\nstage=%d:%d\nbase=%s\nnonce=%s\n",
		stageReapOwnerHeaderV1, rec.reapDev, rec.reapIno, rec.stageDev, rec.stageIno, rec.stageBase, rec.nonce)
	if rec.nonRecursive {
		return base + "mode=pending\n"
	}
	return base
}

func writeStageReapOwnerAt(parentFD int, reapBase string, rec stageReapOwnerRecord) error {
	name := reapBase + stageReapOwnerSuffix
	body := formatStageReapOwnerRecord(rec)
	fd, err := unix.Openat(parentFD, name, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return err
	}
	f := os.NewFile(uintptr(fd), name)
	_, wErr := f.WriteString(body)
	var sErr error
	if wErr == nil {
		sErr = f.Sync()
	}
	cErr := f.Close()
	if err := errors.Join(wErr, sErr, cErr); err != nil {
		_ = unix.Unlinkat(parentFD, name, 0)
		return err
	}
	return nil
}

func parseStageReapOwnerRecord(raw string) (stageReapOwnerRecord, bool) {
	var rec stageReapOwnerRecord
	if !strings.HasPrefix(raw, stageReapOwnerHeaderV1) {
		return rec, false
	}
	lines := strings.Split(strings.TrimSuffix(raw[len(stageReapOwnerHeaderV1):], "\n"), "\n")
	if len(lines) != 4 && len(lines) != 5 {
		return rec, false
	}
	if _, err := fmt.Sscanf(lines[0], "reap=%d:%d", &rec.reapDev, &rec.reapIno); err != nil {
		return rec, false
	}
	if _, err := fmt.Sscanf(lines[1], "stage=%d:%d", &rec.stageDev, &rec.stageIno); err != nil {
		return rec, false
	}
	if !strings.HasPrefix(lines[2], "base=") {
		return rec, false
	}
	rec.stageBase = strings.TrimPrefix(lines[2], "base=")
	if rec.stageBase == "" || !strings.HasPrefix(rec.stageBase, snapshotStageDirPrefix) || strings.ContainsAny(rec.stageBase, "/\\") || strings.HasSuffix(rec.stageBase, ".lock") {
		return rec, false
	}
	if !strings.HasPrefix(lines[3], "nonce=") {
		return rec, false
	}
	rec.nonce = strings.TrimPrefix(lines[3], "nonce=")
	if !isValidStageNonce(rec.nonce) {
		return rec, false
	}
	if len(lines) == 5 {
		if lines[4] != "mode=pending" {
			return rec, false
		}
		rec.nonRecursive = true
	}
	if raw != formatStageReapOwnerRecord(rec) {
		return rec, false
	}
	return rec, true
}

func sameRegularStatFileInfo(st *unix.Stat_t, info os.FileInfo) bool {
	if st == nil || info == nil || !info.Mode().IsRegular() {
		return false
	}
	want, ok := info.Sys().(*syscall.Stat_t)
	if !ok || want == nil {
		return false
	}
	return uint64(st.Dev) == uint64(want.Dev) && uint64(st.Ino) == uint64(want.Ino)
}

func removeStageOwnerLockBound(lockPath string, expectedInfo os.FileInfo) error {
	parentPath := filepath.Dir(lockPath)
	base := filepath.Base(lockPath)
	if base == "" || base == "." || base == ".." {
		return fmt.Errorf("objstore: refusing to unlink invalid stage lock path %q", lockPath)
	}
	parentFD, err := openDirNoFollow(parentPath)
	if err != nil {
		if errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ELOOP) || errors.Is(err, unix.ENOTDIR) {
			return nil
		}
		return err
	}
	defer unix.Close(parentFD)
	var curSt unix.Stat_t
	if err := unix.Fstatat(parentFD, base, &curSt, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return nil
		}
		return err
	}
	if curSt.Mode&unix.S_IFMT != unix.S_IFREG {
		return nil
	}
	if expectedInfo != nil && !sameRegularStatFileInfo(&curSt, expectedInfo) {
		// Lock pathname was replaced with a different file; preserve it.
		return nil
	}
	if err := unix.Unlinkat(parentFD, base, 0); err != nil && !errors.Is(err, unix.ENOENT) {
		return err
	}
	return nil
}

// acquireSharedSourceLockInRoot acquires a non-blocking shared flock on
// lockName strictly inside srcRoot (using kernel openat+O_NOFOLLOW) so a
// concurrent replacement of resolvedDir cannot redirect the source lock.
// Returns (release, true, false, nil) when LOCK_SH was acquired,
// (nil, false, true, nil) when lockName does not exist, and
// (nil, false, false, nil) when LOCK_EX is held by a live writer.
func acquireSharedSourceLockInRoot(srcRoot *os.Root, _ string, _ os.FileInfo, lockName string) (release func(), locked bool, missing bool, err error) {
	if srcRoot == nil {
		return nil, false, false, errors.New("objstore: nil source root handle")
	}
	f, err := openFileInRootNoFollow(srcRoot, lockName, unix.O_RDONLY|unix.O_NONBLOCK, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ENOENT) {
			return nil, false, true, nil
		}
		return nil, false, false, err
	}
	fi, statErr := f.Stat()
	if statErr != nil {
		_ = f.Close()
		return nil, false, false, statErr
	}
	if !fi.Mode().IsRegular() {
		_ = f.Close()
		return nil, false, false, fmt.Errorf("objstore: source lock %q is not a regular file", lockName)
	}
	if err := flockRetryEINTR(int(f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, false, false, nil
		}
		return nil, false, false, err
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
			_ = f.Close()
		})
	}, true, false, nil
}

func openSourceRegularInRootNoFollow(srcRoot *os.Root, relSlash string) (*os.File, os.FileInfo, error) {
	if srcRoot == nil {
		return nil, nil, errors.New("objstore: nil source root handle")
	}
	if relSlash == "" || strings.HasPrefix(relSlash, "/") || strings.Contains(relSlash, "\\") {
		return nil, nil, fmt.Errorf("objstore: invalid snapshot relative path %q", relSlash)
	}
	parts := strings.Split(relSlash, "/")
	for _, part := range parts {
		if part == "" || part == "." || part == ".." {
			return nil, nil, fmt.Errorf("objstore: invalid snapshot relative path %q", relSlash)
		}
	}
	rootFile, err := srcRoot.Open(".")
	if err != nil {
		return nil, nil, err
	}
	var fd int
	if len(parts) == 1 {
		fd, err = unix.Openat(int(rootFile.Fd()), parts[0], unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
		_ = rootFile.Close()
	} else {
		curFD, openErr := openDirAtNoFollow(int(rootFile.Fd()), parts[0])
		_ = rootFile.Close()
		if openErr != nil {
			if errors.Is(openErr, unix.ELOOP) {
				return nil, nil, fmt.Errorf("%w: %q", errSnapshotSymlink, relSlash)
			}
			return nil, nil, openErr
		}
		for _, dirPart := range parts[1 : len(parts)-1] {
			nextFD, nextErr := openDirAtNoFollow(curFD, dirPart)
			_ = unix.Close(curFD)
			if nextErr != nil {
				if errors.Is(nextErr, unix.ELOOP) {
					return nil, nil, fmt.Errorf("%w: %q", errSnapshotSymlink, relSlash)
				}
				return nil, nil, nextErr
			}
			curFD = nextFD
		}
		leaf := parts[len(parts)-1]
		fd, err = unix.Openat(curFD, leaf, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
		_ = unix.Close(curFD)
	}
	if err != nil {
		if errors.Is(err, unix.ELOOP) {
			return nil, nil, fmt.Errorf("%w: %q", errSnapshotSymlink, relSlash)
		}
		return nil, nil, err
	}
	f := os.NewFile(uintptr(fd), filepath.FromSlash(relSlash))
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		_ = f.Close()
		return nil, nil, fmt.Errorf("objstore: snapshot source %q is not a regular file", relSlash)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	return f, info, nil
}

func openSourceRegularNoFollow(srcRoot, relSlash string) (*os.File, os.FileInfo, error) {
	root, err := os.OpenRoot(srcRoot)
	if err != nil {
		return nil, nil, err
	}
	defer root.Close()
	return openSourceRegularInRootNoFollow(root, relSlash)
}

func openOptionalRegularFileInRoot(root *os.Root, name string) (*os.File, bool, error) {
	if root == nil {
		return nil, false, errors.New("objstore: nil root handle")
	}
	f, err := openFileInRootNoFollow(root, name, unix.O_RDONLY|unix.O_NONBLOCK, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ENOENT) {
			return nil, false, nil
		}
		return nil, false, err
	}
	var st unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		_ = f.Close()
		return nil, false, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		_ = f.Close()
		return nil, false, fmt.Errorf("objstore: %q is not a regular file", name)
	}
	return f, true, nil
}

func openOptionalRegularFile(path string) (*os.File, bool, error) {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, unix.ENOENT) {
			return nil, false, nil
		}
		return nil, false, err
	}
	f := os.NewFile(uintptr(fd), path)
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = f.Close()
		return nil, false, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		_ = f.Close()
		return nil, false, fmt.Errorf("objstore: %q is not a regular file", path)
	}
	return f, true, nil
}

func readOptionalRegularFile(path string, maxBytes int64) ([]byte, bool, error) {
	f, exists, err := openOptionalRegularFile(path)
	if err != nil || !exists {
		return nil, exists, err
	}
	defer f.Close()
	if maxBytes > 0 {
		if info, statErr := f.Stat(); statErr == nil && info.Size() > maxBytes {
			return nil, false, fmt.Errorf("objstore: %q exceeds maximum size %d bytes", path, maxBytes)
		}
		data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
		if err != nil {
			return nil, false, err
		}
		if int64(len(data)) > maxBytes {
			return nil, false, fmt.Errorf("objstore: %q exceeds maximum size %d bytes", path, maxBytes)
		}
		return data, true, nil
	}
	data, err := io.ReadAll(f)
	if err != nil {
		return nil, false, err
	}
	return data, true, nil
}

func readOptionalRegularFileAt(parentFD int, name, displayPath string, maxBytes int64) ([]byte, bool, error) {
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, "/\\") {
		return nil, false, fmt.Errorf("objstore: invalid file name %q", name)
	}
	fd, err := unix.Openat(parentFD, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, unix.ENOENT) {
			return nil, false, nil
		}
		return nil, false, err
	}
	f := os.NewFile(uintptr(fd), displayPath)
	defer f.Close()
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return nil, false, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return nil, false, fmt.Errorf("%w: %q is not a regular file", errOptionalFileNotRegular, displayPath)
	}
	if maxBytes > 0 {
		if st.Size > maxBytes {
			return nil, false, fmt.Errorf("%w: %q exceeds maximum size %d bytes", errOptionalFileOversized, displayPath, maxBytes)
		}
		data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
		if err != nil {
			return nil, false, err
		}
		if int64(len(data)) > maxBytes {
			return nil, false, fmt.Errorf("%w: %q exceeds maximum size %d bytes", errOptionalFileOversized, displayPath, maxBytes)
		}
		return data, true, nil
	}
	data, err := io.ReadAll(f)
	if err != nil {
		return nil, false, err
	}
	return data, true, nil
}

func openDirNoFollow(dir string) (int, error) {
	return unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
}

func checkStagingRootReadableForCleanup(dir string) error {
	fd, err := openDirNoFollow(dir)
	if err != nil {
		return fmt.Errorf("objstore: staging root %q must be readable for cleanup: %w", dir, err)
	}
	_ = unix.Close(fd)
	return nil
}

func checkStagingRootReadableForCleanupInRoot(rootHandle *os.Root, dir string) error {
	if rootHandle == nil {
		return checkStagingRootReadableForCleanup(dir)
	}
	f, err := rootHandle.Open(".")
	if err != nil {
		return fmt.Errorf("objstore: staging root %q must be readable for cleanup: %w", dir, err)
	}
	_ = f.Close()
	return nil
}

func openDirAtNoFollow(parentFD int, name string) (int, error) {
	return unix.Openat(parentFD, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
}

func sameStatFileInfo(st *unix.Stat_t, info os.FileInfo) bool {
	if st == nil || info == nil || !info.IsDir() {
		return false
	}
	want, ok := info.Sys().(*syscall.Stat_t)
	if !ok || want == nil {
		return false
	}
	return uint64(st.Dev) == uint64(want.Dev) && uint64(st.Ino) == uint64(want.Ino)
}

func readDirNamesFromFD(dirFD int) ([]string, error) {
	dupFD, err := unix.FcntlInt(uintptr(dirFD), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(dupFD), ".")
	defer f.Close()
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	return f.Readdirnames(-1)
}

func removeEntryTreeAt(dirFD int, name string) error {
	if name == "" || name == "." || name == ".." {
		return fmt.Errorf("objstore: refusing to remove invalid entry name %q", name)
	}
	err := unix.Unlinkat(dirFD, name, 0)
	if err == nil || errors.Is(err, unix.ENOENT) {
		return nil
	}
	if !errors.Is(err, unix.EISDIR) && !errors.Is(err, unix.EPERM) {
		return err
	}
	subFD, openErr := openDirAtNoFollow(dirFD, name)
	if openErr != nil {
		if errors.Is(openErr, unix.ENOENT) {
			return nil
		}
		if errors.Is(openErr, unix.ENOTDIR) || errors.Is(openErr, unix.ELOOP) {
			return err
		}
		return openErr
	}
	entries, readErr := readDirNamesFromFD(subFD)
	if readErr != nil {
		_ = unix.Close(subFD)
		return readErr
	}
	for _, child := range entries {
		if rmErr := removeEntryTreeAt(subFD, child); rmErr != nil {
			_ = unix.Close(subFD)
			return rmErr
		}
	}
	_ = unix.Close(subFD)
	if rmErr := unix.Unlinkat(dirFD, name, unix.AT_REMOVEDIR); rmErr != nil && !errors.Is(rmErr, unix.ENOENT) {
		return rmErr
	}
	return nil
}

func clearDirContentsBound(dir string, expectedInfo os.FileInfo) error {
	dirFD, err := openDirNoFollow(dir)
	if err != nil {
		return err
	}
	defer unix.Close(dirFD)
	if expectedInfo != nil {
		var st unix.Stat_t
		if err := unix.Fstat(dirFD, &st); err != nil {
			return err
		}
		if !sameStatFileInfo(&st, expectedInfo) {
			return fmt.Errorf("objstore: snapshot stage directory %q changed during retry", dir)
		}
	}
	entries, err := readDirNamesFromFD(dirFD)
	if err != nil {
		return err
	}
	for _, name := range entries {
		if err := removeEntryTreeAt(dirFD, name); err != nil {
			return err
		}
	}
	return nil
}

func verifyStageDirNonceFD(dirFD int, expectedNonce string) (stageNonceStatus, error) {
	if expectedNonce == "" {
		return stageNonceMatch, nil
	}
	fd, err := unix.Openat(dirFD, stageNonceFileName, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, unix.ENOENT) {
			return stageNonceMissing, nil
		}
		if errors.Is(err, unix.ELOOP) || errors.Is(err, unix.ENOTDIR) || errors.Is(err, unix.EISDIR) {
			return stageNonceMismatch, nil
		}
		return stageNonceMismatch, err
	}
	f := os.NewFile(uintptr(fd), stageNonceFileName)
	defer f.Close()
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return stageNonceMismatch, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return stageNonceMismatch, nil
	}
	want := []byte(expectedNonce + "\n")
	buf, err := io.ReadAll(io.LimitReader(f, int64(len(want))+1))
	if err != nil {
		return stageNonceMismatch, err
	}
	if subtle.ConstantTimeCompare(buf, want) == 1 {
		return stageNonceMatch, nil
	}
	return stageNonceMismatch, nil
}

func fstatFileInfo(fd int, name string) (os.FileInfo, error) {
	dupFD, err := unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(dupFD), name)
	info, err := f.Stat()
	_ = f.Close()
	return info, err
}

func restoreStageDirNonceFD(dirFD int, nonce string) error {
	if nonce == "" {
		return nil
	}
	fd, err := unix.Openat(dirFD, stageNonceFileName, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return err
	}
	f := os.NewFile(uintptr(fd), stageNonceFileName)
	wErr := writeStageDirNonceFile(f, nonce+"\n")
	cErr := f.Close()
	if err := errors.Join(wErr, cErr); err != nil {
		_ = unix.Unlinkat(dirFD, stageNonceFileName, 0)
		return err
	}
	return nil
}

type stageCleanupResult struct {
	removed     bool
	absent      bool
	lockRemoved bool
	reapDir     string
	reapEntry   string
	reapDirInfo os.FileInfo
}

func sameQuarantineWrapper(reapDir string, expectedReapInfo os.FileInfo) bool {
	if reapDir == "" {
		return false
	}
	if expectedReapInfo == nil {
		return true
	}
	parentPath := filepath.Dir(reapDir)
	reapBase := filepath.Base(reapDir)
	parentFD, err := openDirNoFollow(parentPath)
	if err != nil {
		return false
	}
	defer unix.Close(parentFD)
	var curSt unix.Stat_t
	if err := unix.Fstatat(parentFD, reapBase, &curSt, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return false
	}
	return curSt.Mode&unix.S_IFMT == unix.S_IFDIR && sameStatFileInfo(&curSt, expectedReapInfo)
}

// removeQuarantineWrapperAndOwnerAt verifies that reapBase under parentFD
// still matches (wantDev, wantIno) (when checkID is true), removes reapBase
// via rmdir/unlinkat(AT_REMOVEDIR), and unlinks reapBase+".owner" ONLY when
// reapBase was removed or is confirmed absent (ENOENT).
//
// If reapBase was replaced by a different entry, both the replacement and its
// .owner record are left intact and nil is returned. On any other failure,
// .owner is preserved and the error is returned so callers retain wrapper
// cleanup as pending.
func removeQuarantineWrapperAndOwnerAt(parentFD int, reapBase string, wantDev, wantIno uint64, checkID, unlinkOwner bool) error {
	var curSt unix.Stat_t
	if err := unix.Fstatat(parentFD, reapBase, &curSt, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if errors.Is(err, unix.ENOENT) {
			if unlinkOwner {
				_ = unix.Unlinkat(parentFD, reapBase+stageReapOwnerSuffix, 0)
			}
			return nil
		}
		return err
	}
	if curSt.Mode&unix.S_IFMT != unix.S_IFDIR || (checkID && (uint64(curSt.Dev) != wantDev || uint64(curSt.Ino) != wantIno)) {
		return nil
	}
	if rmErr := removeQuarantineWrapperAtFunc(parentFD, reapBase); rmErr != nil && !errors.Is(rmErr, unix.ENOENT) {
		return rmErr
	}
	if unlinkOwner {
		_ = unix.Unlinkat(parentFD, reapBase+stageReapOwnerSuffix, 0)
	}
	return nil
}

func removeQuarantineWrapperAndOwner(reapDir string, expectedReapInfo os.FileInfo) error {
	if reapDir == "" {
		return nil
	}
	parentPath := filepath.Dir(reapDir)
	reapBase := filepath.Base(reapDir)
	parentFD, err := openDirNoFollow(parentPath)
	if err != nil {
		if errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ELOOP) || errors.Is(err, unix.ENOTDIR) {
			return nil
		}
		return err
	}
	defer unix.Close(parentFD)
	var (
		wantDev uint64
		wantIno uint64
		checkID bool
	)
	if expectedReapInfo != nil {
		if st, ok := expectedReapInfo.Sys().(*syscall.Stat_t); ok && st != nil {
			wantDev = uint64(st.Dev)
			wantIno = uint64(st.Ino)
			checkID = true
		}
	}
	return removeQuarantineWrapperAndOwnerAt(parentFD, reapBase, wantDev, wantIno, checkID, true)
}

func removeStageDirContentsThenDir(stageDir string, expectedInfo os.FileInfo, expectedNonce string, removeOwnerLock func() error) (bool, error) {
	res, err := removeStageDirContentsThenDirState(stageDir, expectedInfo, expectedNonce, "", "", nil, removeOwnerLock)
	return res.removed, err
}

func removeStageDirContentsThenDirStateInRoot(stagingRoot *os.Root, stageDir, base string, expectedInfo os.FileInfo, expectedNonce string, removeOwnerLock func() error) (stageCleanupResult, error) {
	if stagingRoot == nil {
		return removeStageDirContentsThenDirState(stageDir, expectedInfo, expectedNonce, "", "", nil, removeOwnerLock)
	}
	parentFile, err := stagingRoot.Open(".")
	if err != nil {
		return stageCleanupResult{}, err
	}
	defer parentFile.Close()
	return removeStageDirContentsThenDirAtFD(int(parentFile.Fd()), filepath.Dir(stageDir), base, stageDir, expectedInfo, expectedNonce, removeOwnerLock)
}

func removeStageDirContentsThenDirInRoot(stagingRoot *os.Root, stageDir, base string, expectedInfo os.FileInfo, expectedNonce string, removeOwnerLock func() error) (bool, error) {
	res, rmErr := removeStageDirContentsThenDirStateInRoot(stagingRoot, stageDir, base, expectedInfo, expectedNonce, removeOwnerLock)
	return res.removed, rmErr
}

// removeStageDirContentsThenDirState opens stageDir (or a retained quarantine
// directory existingReapDir/existingReapEntry from a prior failed final rmdir)
// relative to its parent via openat(O_DIRECTORY|O_NOFOLLOW), verifies fstat
// matches expectedInfo (when non-nil) and the regular-file per-stage nonce
// inside .treedb-stage-nonce (opened with O_NOFOLLOW|O_NONBLOCK) matches
// expectedNonce (when non-empty), removes every entry via unlinkat relative to
// the pinned dirFD, and removes the stage directory inside a mode-0700
// quarantine wrapper via atomic unlinkat(AT_REMOVEDIR).
//
// When removeOwnerLock is non-nil, it is invoked AFTER the quarantined stage
// directory is removed and BEFORE the quarantine wrapper and .owner record are
// removed. If removing the owner lock or the quarantine wrapper fails, the
// wrapper and .owner record (plus reapDirInfo) are retained so retry cleanup()
// or SweepStaleSnapshotStageDirs can verify identity and finish cleanup.
//
// Any directory (empty or non-empty) missing its nonce, mismatched
// nonce/identity, FIFO, or symlink is left untouched and (false, nil) is
// returned. Once the nonce file is unlinked, a defer restores it on the pinned
// dirFD on every unsuccessful return path.
func removeStageDirContentsThenDirState(stageDir string, expectedInfo os.FileInfo, expectedNonce, existingReapDir, existingReapEntry string, existingReapDirInfo os.FileInfo, removeOwnerLock func() error) (res stageCleanupResult, retErr error) {
	if existingReapDir != "" && existingReapEntry != "" {
		return finishQuarantinedStageRemovalUnix(existingReapDir, existingReapEntry, existingReapDirInfo, expectedInfo, expectedNonce, false, removeOwnerLock)
	}
	parentPath := filepath.Dir(stageDir)
	base := filepath.Base(stageDir)
	parentFD, err := openDirNoFollow(parentPath)
	if err != nil {
		if errors.Is(err, unix.ENOENT) {
			return stageCleanupResult{absent: true}, nil
		}
		if errors.Is(err, unix.ELOOP) || errors.Is(err, unix.ENOTDIR) {
			return stageCleanupResult{}, nil
		}
		return stageCleanupResult{}, err
	}
	defer unix.Close(parentFD)
	return removeStageDirContentsThenDirAtFD(parentFD, parentPath, base, stageDir, expectedInfo, expectedNonce, removeOwnerLock)
}

func removeStageDirContentsThenDirAtFD(parentFD int, parentPath, base, stageDir string, expectedInfo os.FileInfo, expectedNonce string, removeOwnerLock func() error) (res stageCleanupResult, retErr error) {

	dirFD, err := openDirAtNoFollow(parentFD, base)
	if err != nil {
		if errors.Is(err, unix.ENOENT) {
			return stageCleanupResult{absent: true}, nil
		}
		if errors.Is(err, unix.ELOOP) || errors.Is(err, unix.ENOTDIR) {
			return stageCleanupResult{}, nil
		}
		return stageCleanupResult{}, err
	}
	defer unix.Close(dirFD)

	var (
		removedNonce bool
		removed      bool
	)
	// LIFO: runs before unix.Close(dirFD) on every unsuccessful exit path
	// after the nonce is unlinked (including Fstatat mismatch/ENOENT and
	// quarantine errors).
	defer func() {
		if removedNonce && !removed {
			if restoreErr := restoreStageDirNonceFD(dirFD, expectedNonce); restoreErr != nil {
				retErr = errors.Join(retErr, restoreErr)
			}
		}
	}()

	var st unix.Stat_t
	if err := unix.Fstat(dirFD, &st); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return stageCleanupResult{absent: true}, nil
		}
		return stageCleanupResult{}, err
	}
	if expectedInfo != nil && !sameStatFileInfo(&st, expectedInfo) {
		return stageCleanupResult{}, nil
	}
	nonceStatus, err := verifyStageDirNonceFD(dirFD, expectedNonce)
	if err != nil {
		return stageCleanupResult{}, err
	}
	if nonceStatus != stageNonceMatch {
		return stageCleanupResult{}, nil
	}
	entries, err := readDirNamesFromFD(dirFD)
	if err != nil {
		return stageCleanupResult{}, err
	}
	// Remove all payload entries before deleting the per-stage nonce proof so
	// an interrupted cleanup preserves both the nonce and sibling owner lock
	// for the next sweep.
	var nonceEntry string
	for _, name := range entries {
		if expectedNonce != "" && name == stageNonceFileName {
			nonceEntry = name
			continue
		}
		if err := removeEntryTreeAt(dirFD, name); err != nil {
			return stageCleanupResult{}, err
		}
	}
	if expectedInfo != nil {
		var curSt unix.Stat_t
		if err := unix.Fstatat(parentFD, base, &curSt, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			if errors.Is(err, unix.ENOENT) {
				return stageCleanupResult{absent: true}, nil
			}
			return stageCleanupResult{}, err
		}
		if curSt.Mode&unix.S_IFMT != unix.S_IFDIR || !sameStatFileInfo(&curSt, expectedInfo) {
			return stageCleanupResult{}, nil
		}
	}
	// Quarantine the stage dir inside a fresh mode-0700 cleanup directory and
	// revalidate its identity there before unlinking the nonce or calling
	// rmdir(2), so a concurrent rename at base can never cause deletion of an
	// unrelated empty directory and interrupted cleanup remains sweepable.
	reapSuffix := expectedNonce
	if reapSuffix == "" {
		var err error
		reapSuffix, err = newStageNonce()
		if err != nil {
			return stageCleanupResult{}, err
		}
	}
	var (
		reapDirName string
		reapFD      = -1
		reapSt      unix.Stat_t
		reapDirInfo os.FileInfo
	)
	for attempt := 0; attempt < 16; attempt++ {
		cand := fmt.Sprintf("%s%s-%d", stageReapDirPrefix, reapSuffix, attempt)
		if mkErr := unix.Mkdirat(parentFD, cand, 0o700); mkErr != nil {
			if errors.Is(mkErr, unix.EEXIST) {
				continue
			}
			return stageCleanupResult{}, mkErr
		}
		fd, openErr := openDirAtNoFollow(parentFD, cand)
		if openErr != nil {
			_ = unix.Unlinkat(parentFD, cand, unix.AT_REMOVEDIR)
			return stageCleanupResult{}, openErr
		}
		if fErr := unix.Fstat(fd, &reapSt); fErr != nil {
			_ = unix.Close(fd)
			_ = unix.Unlinkat(parentFD, cand, unix.AT_REMOVEDIR)
			return stageCleanupResult{}, fErr
		}
		info, infoErr := fstatFileInfo(fd, filepath.Join(parentPath, cand))
		if infoErr != nil {
			_ = unix.Close(fd)
			_ = unix.Unlinkat(parentFD, cand, unix.AT_REMOVEDIR)
			return stageCleanupResult{}, infoErr
		}
		reapDirName = cand
		reapFD = fd
		reapDirInfo = info
		break
	}
	if reapFD < 0 {
		return stageCleanupResult{}, errors.New("objstore: failed to allocate quarantine cleanup directory")
	}
	cleanupReapDir := func(unlinkOwner bool) error {
		_ = unix.Close(reapFD)
		return removeQuarantineWrapperAndOwnerAt(parentFD, reapDirName, uint64(reapSt.Dev), uint64(reapSt.Ino), true, unlinkOwner)
	}
	reapDirPath := filepath.Join(parentPath, reapDirName)
	// Establish the restart-safe quarantine ownership record BEFORE renaming
	// the stage into quarantine or unlinking .treedb-stage-nonce. If writing
	// fails, the original stage remains untouched at base.
	ownerWritten := false
	if expectedNonce != "" {
		rec := stageReapOwnerRecord{
			reapDev:   uint64(reapSt.Dev),
			reapIno:   uint64(reapSt.Ino),
			stageDev:  uint64(st.Dev),
			stageIno:  uint64(st.Ino),
			stageBase: base,
			nonce:     expectedNonce,
		}
		if err := writeStageReapOwnerAt(parentFD, reapDirName, rec); err != nil {
			_ = cleanupReapDir(false)
			return stageCleanupResult{}, err
		}
		ownerWritten = true
	}
	if beforeFinalReapMove != nil {
		beforeFinalReapMove(parentFD, base)
	}
	if err := unix.Renameat(parentFD, base, reapFD, "stage"); err != nil {
		rmWrapErr := cleanupReapDir(ownerWritten)
		if errors.Is(err, unix.ENOENT) {
			// Distinguish the stage disappearing from the quarantine wrapper vanishing.
			var srcSt unix.Stat_t
			if errors.Is(unix.Fstatat(parentFD, base, &srcSt, unix.AT_SYMLINK_NOFOLLOW), unix.ENOENT) {
				if rmWrapErr != nil {
					return stageCleanupResult{
						absent:      true,
						reapDir:     reapDirPath,
						reapEntry:   "stage",
						reapDirInfo: reapDirInfo,
					}, rmWrapErr
				}
				return stageCleanupResult{absent: true}, nil
			}
		}
		return stageCleanupResult{}, errors.Join(err, rmWrapErr)
	}
	if afterFinalReapMove != nil {
		afterFinalReapMove(parentFD, base)
	}
	var movedSt unix.Stat_t
	if err := unix.Fstatat(reapFD, "stage", &movedSt, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		_ = unix.Close(reapFD)
		return stageCleanupResult{
			reapDir:     reapDirPath,
			reapEntry:   "stage",
			reapDirInfo: reapDirInfo,
		}, err
	}
	if movedSt.Mode&unix.S_IFMT != unix.S_IFDIR || movedSt.Dev != st.Dev || movedSt.Ino != st.Ino || (expectedInfo != nil && !sameStatFileInfo(&movedSt, expectedInfo)) {
		// Concurrent rename moved an unrelated entry into our quarantine dir.
		// Attempt an atomic no-replace rename back to base so a vacant path is
		// restored immediately without overwriting any replacement; if occupied
		// or unavailable, preserve the quarantine entry and report its location.
		restoreErr := renameatNoReplace(reapFD, "stage", parentFD, base)
		if restoreErr == nil {
			_ = cleanupReapDir(ownerWritten)
			return stageCleanupResult{}, fmt.Errorf("objstore: stage directory %q changed before final removal (restored unrelated entry)", stageDir)
		}
		_ = unix.Close(reapFD)
		return stageCleanupResult{
			reapDir:     reapDirPath,
			reapEntry:   "stage",
			reapDirInfo: reapDirInfo,
		}, fmt.Errorf("objstore: stage directory %q changed before final removal (quarantined at %q; restore failed: %v)", stageDir, filepath.Join(reapDirPath, "stage"), restoreErr)
	}
	if nonceEntry != "" {
		if err := unix.Unlinkat(dirFD, nonceEntry, 0); err != nil && !errors.Is(err, unix.ENOENT) {
			_ = unix.Close(reapFD)
			return stageCleanupResult{
				removed:     false,
				reapDir:     reapDirPath,
				reapEntry:   "stage",
				reapDirInfo: reapDirInfo,
			}, err
		}
		removedNonce = true
	}
	if err := removeStageDirAtFunc(reapFD, "stage"); err != nil {
		if errors.Is(err, unix.ENOENT) {
			removed = true
			if removeOwnerLock != nil {
				if lockErr := removeOwnerLock(); lockErr != nil && !errors.Is(lockErr, os.ErrNotExist) {
					_ = unix.Close(reapFD)
					return stageCleanupResult{
						removed:     true,
						lockRemoved: false,
						reapDir:     reapDirPath,
						reapEntry:   "stage",
						reapDirInfo: reapDirInfo,
					}, lockErr
				}
			}
			if rmWrapErr := cleanupReapDir(ownerWritten); rmWrapErr != nil {
				return stageCleanupResult{
					absent:      true,
					lockRemoved: true,
					reapDir:     reapDirPath,
					reapEntry:   "stage",
					reapDirInfo: reapDirInfo,
				}, rmWrapErr
			}
			return stageCleanupResult{absent: true, lockRemoved: true}, nil
		}
		// Never plain-rename back over a possible replacement at base; retain
		// the quarantine location so retryable cleanup() and the sweeper finish it.
		_ = unix.Close(reapFD)
		return stageCleanupResult{
			removed:     false,
			reapDir:     reapDirPath,
			reapEntry:   "stage",
			reapDirInfo: reapDirInfo,
		}, err
	}
	removed = true
	if removeOwnerLock != nil {
		if lockErr := removeOwnerLock(); lockErr != nil && !errors.Is(lockErr, os.ErrNotExist) {
			_ = unix.Close(reapFD)
			return stageCleanupResult{
				removed:     true,
				lockRemoved: false,
				reapDir:     reapDirPath,
				reapEntry:   "stage",
				reapDirInfo: reapDirInfo,
			}, lockErr
		}
	}
	if rmWrapErr := cleanupReapDir(ownerWritten); rmWrapErr != nil {
		return stageCleanupResult{
			removed:     true,
			lockRemoved: true,
			reapDir:     reapDirPath,
			reapEntry:   "stage",
			reapDirInfo: reapDirInfo,
		}, rmWrapErr
	}
	return stageCleanupResult{removed: true, lockRemoved: true}, nil
}

func finishQuarantinedStageRemovalUnix(reapDir, reapEntry string, expectedReapInfo, expectedInfo os.FileInfo, expectedNonce string, verifiedByOwnerRecord bool, removeOwnerLock func() error) (res stageCleanupResult, retErr error) {
	parentPath := filepath.Dir(reapDir)
	reapBase := filepath.Base(reapDir)
	parentFD, err := openDirNoFollow(parentPath)
	if err != nil {
		if errors.Is(err, unix.ENOENT) {
			return stageCleanupResult{absent: true}, nil
		}
		if errors.Is(err, unix.ELOOP) || errors.Is(err, unix.ENOTDIR) {
			return stageCleanupResult{}, nil
		}
		return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, err
	}
	defer unix.Close(parentFD)
	return finishQuarantinedStageRemovalAtFD(parentFD, reapDir, reapBase, reapEntry, expectedReapInfo, expectedInfo, expectedNonce, verifiedByOwnerRecord, removeOwnerLock)
}

func finishQuarantinedStageRemovalAtFD(parentFD int, reapDir, reapBase, reapEntry string, expectedReapInfo, expectedInfo os.FileInfo, expectedNonce string, verifiedByOwnerRecord bool, removeOwnerLock func() error) (res stageCleanupResult, retErr error) {
	reapFD, err := openDirAtNoFollow(parentFD, reapBase)
	if err != nil {
		if errors.Is(err, unix.ENOENT) {
			return stageCleanupResult{absent: true}, nil
		}
		if errors.Is(err, unix.ELOOP) || errors.Is(err, unix.ENOTDIR) {
			return stageCleanupResult{}, nil
		}
		return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, err
	}
	defer func() {
		if reapFD >= 0 {
			_ = unix.Close(reapFD)
		}
	}()

	var reapSt unix.Stat_t
	if err := unix.Fstat(reapFD, &reapSt); err != nil {
		return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, err
	}
	if expectedReapInfo != nil && !sameStatFileInfo(&reapSt, expectedReapInfo) {
		// Quarantine wrapper was replaced with a different directory; preserve
		// the replacement wrapper, its .owner record, and the owner lock.
		return stageCleanupResult{}, nil
	}
	if expectedReapInfo == nil {
		if info, infoErr := fstatFileInfo(reapFD, reapDir); infoErr == nil {
			expectedReapInfo = info
		}
	}
	removeWrapper := func() error {
		if reapFD >= 0 {
			_ = unix.Close(reapFD)
			reapFD = -1
		}
		return removeQuarantineWrapperAndOwnerAt(parentFD, reapBase, uint64(reapSt.Dev), uint64(reapSt.Ino), true, true)
	}

	dirFD, err := openDirAtNoFollow(reapFD, reapEntry)
	if err != nil {
		if errors.Is(err, unix.ENOENT) {
			if removeOwnerLock != nil {
				if lockErr := removeOwnerLock(); lockErr != nil && !errors.Is(lockErr, os.ErrNotExist) {
					return stageCleanupResult{removed: true, lockRemoved: false, reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, lockErr
				}
			}
			if rmWrapErr := removeWrapper(); rmWrapErr != nil {
				return stageCleanupResult{absent: true, lockRemoved: true, reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, rmWrapErr
			}
			return stageCleanupResult{absent: true, lockRemoved: true}, nil
		}
		if errors.Is(err, unix.ELOOP) || errors.Is(err, unix.ENOTDIR) {
			return stageCleanupResult{}, nil
		}
		return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, err
	}
	defer func() {
		if dirFD >= 0 {
			_ = unix.Close(dirFD)
		}
	}()

	var (
		removedNonce bool
		removed      bool
	)
	defer func() {
		if removedNonce && !removed && dirFD >= 0 {
			if restoreErr := restoreStageDirNonceFD(dirFD, expectedNonce); restoreErr != nil {
				retErr = errors.Join(retErr, restoreErr)
			}
		}
	}()

	var st unix.Stat_t
	if err := unix.Fstat(dirFD, &st); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return stageCleanupResult{}, nil
		}
		return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, err
	}
	if expectedInfo != nil && !sameStatFileInfo(&st, expectedInfo) {
		return stageCleanupResult{}, nil
	}
	nonceStatus, err := verifyStageDirNonceFD(dirFD, expectedNonce)
	if err != nil {
		return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, err
	}
	if nonceStatus == stageNonceMissing && !verifiedByOwnerRecord && expectedNonce != "" {
		// On in-process retry after a failed final rmdir and failed nonce
		// restore, accept the missing nonce only if the sibling .owner record
		// binds this exact wrapper, stage identity, and expected nonce.
		rawOwner, exists, ownerErr := readOptionalRegularFileAt(parentFD, reapBase+stageReapOwnerSuffix, stageReapOwnerPath(reapDir), maxStageOwnerRecordBytes)
		if ownerErr == nil && exists {
			if rec, ok := parseStageReapOwnerRecord(string(rawOwner)); ok &&
				uint64(reapSt.Dev) == rec.reapDev &&
				uint64(reapSt.Ino) == rec.reapIno &&
				uint64(st.Dev) == rec.stageDev &&
				uint64(st.Ino) == rec.stageIno &&
				rec.nonce == expectedNonce {
				verifiedByOwnerRecord = true
			}
		}
	}
	// Accept a missing nonce inside quarantine ONLY when the restart-safe
	// sibling .owner record already binds reap_dev:reap_ino, stage_dev:stage_ino,
	// stage_base, and nonce (covering SIGKILL or failed nonce restore between
	// nonce unlink and rmdir).
	if nonceStatus == stageNonceMismatch || (nonceStatus == stageNonceMissing && !verifiedByOwnerRecord) {
		return stageCleanupResult{}, nil
	}
	entries, err := readDirNamesFromFD(dirFD)
	if err != nil {
		return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, err
	}
	var nonceEntry string
	for _, name := range entries {
		if expectedNonce != "" && name == stageNonceFileName {
			nonceEntry = name
			continue
		}
		if err := removeEntryTreeAt(dirFD, name); err != nil {
			return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, err
		}
	}
	if nonceEntry != "" {
		if err := unix.Unlinkat(dirFD, nonceEntry, 0); err != nil && !errors.Is(err, unix.ENOENT) {
			return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, err
		}
		removedNonce = true
	}
	var curSt unix.Stat_t
	if err := unix.Fstatat(reapFD, reapEntry, &curSt, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if errors.Is(err, unix.ENOENT) {
			removed = true
			if removeOwnerLock != nil {
				if lockErr := removeOwnerLock(); lockErr != nil && !errors.Is(lockErr, os.ErrNotExist) {
					return stageCleanupResult{removed: true, lockRemoved: false, reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, lockErr
				}
			}
			_ = unix.Close(dirFD)
			dirFD = -1
			if rmWrapErr := removeWrapper(); rmWrapErr != nil {
				return stageCleanupResult{absent: true, lockRemoved: true, reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, rmWrapErr
			}
			return stageCleanupResult{absent: true, lockRemoved: true}, nil
		}
		return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, err
	}
	if curSt.Mode&unix.S_IFMT != unix.S_IFDIR || curSt.Dev != st.Dev || curSt.Ino != st.Ino || (expectedInfo != nil && !sameStatFileInfo(&curSt, expectedInfo)) {
		return stageCleanupResult{}, fmt.Errorf("objstore: quarantined stage directory %q changed before final removal", reapDir)
	}
	if err := removeStageDirAtFunc(reapFD, reapEntry); err != nil {
		if errors.Is(err, unix.ENOENT) {
			removed = true
			if removeOwnerLock != nil {
				if lockErr := removeOwnerLock(); lockErr != nil && !errors.Is(lockErr, os.ErrNotExist) {
					return stageCleanupResult{removed: true, lockRemoved: false, reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, lockErr
				}
			}
			_ = unix.Close(dirFD)
			dirFD = -1
			if rmWrapErr := removeWrapper(); rmWrapErr != nil {
				return stageCleanupResult{absent: true, lockRemoved: true, reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, rmWrapErr
			}
			return stageCleanupResult{absent: true, lockRemoved: true}, nil
		}
		return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, err
	}
	removed = true
	if removeOwnerLock != nil {
		if lockErr := removeOwnerLock(); lockErr != nil && !errors.Is(lockErr, os.ErrNotExist) {
			return stageCleanupResult{removed: true, lockRemoved: false, reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, lockErr
		}
	}
	_ = unix.Close(dirFD)
	dirFD = -1
	if rmWrapErr := removeWrapper(); rmWrapErr != nil {
		return stageCleanupResult{removed: true, lockRemoved: true, reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, rmWrapErr
	}
	return stageCleanupResult{removed: true, lockRemoved: true}, nil
}

// sweepQuarantineDirUnix reclaims .treedb-reap-* wrappers ONLY when a matching
// sibling .owner record proves ownership and binds the wrapper's filesystem
// identity (reap_dev:reap_ino), the quarantined stage identity
// (stage_dev:stage_ino), the original stage base name, and the per-stage nonce.
// Unmarked or mismatched wrappers (even empty ones) are always preserved.
func sweepQuarantineDirUnix(stagingRoot, reapBase string) (bool, error) {
	rootHandle, err := os.OpenRoot(stagingRoot)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	defer rootHandle.Close()
	return sweepQuarantineDirInRootUnix(rootHandle, stagingRoot, reapBase)
}

func sweepQuarantineDirInRootUnix(stagingRootHandle *os.Root, stagingRootPath, reapBase string) (bool, error) {
	if stagingRootHandle == nil || strings.HasSuffix(reapBase, stageReapOwnerSuffix) {
		return false, nil
	}
	parentFile, err := stagingRootHandle.Open(".")
	if err != nil {
		return false, err
	}
	defer parentFile.Close()
	parentFD := int(parentFile.Fd())

	reapDirPath := filepath.Join(stagingRootPath, reapBase)
	ownerPath := stageReapOwnerPath(reapDirPath)
	rawOwner, exists, err := readQuarantineOwnerAtFunc(parentFD, reapBase+stageReapOwnerSuffix, ownerPath, maxStageOwnerRecordBytes)
	if err != nil {
		if isUnownedQuarantineOwnerError(err) {
			return false, nil
		}
		return false, err
	}
	if !exists {
		return false, nil
	}
	rec, ok := parseStageReapOwnerRecord(string(rawOwner))
	if !ok {
		return false, nil
	}
	reapFD, err := openDirAtNoFollow(parentFD, reapBase)
	if err != nil {
		if errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ELOOP) || errors.Is(err, unix.ENOTDIR) {
			return false, nil
		}
		return false, err
	}
	var reapSt unix.Stat_t
	if err := unix.Fstat(reapFD, &reapSt); err != nil {
		_ = unix.Close(reapFD)
		return false, err
	}
	if uint64(reapSt.Dev) != rec.reapDev || uint64(reapSt.Ino) != rec.reapIno {
		_ = unix.Close(reapFD)
		return false, nil
	}
	reapDirInfo, infoErr := fstatFileInfo(reapFD, reapDirPath)
	if infoErr != nil {
		_ = unix.Close(reapFD)
		return false, infoErr
	}
	entries, err := readDirNamesFromFD(reapFD)
	if err != nil {
		_ = unix.Close(reapFD)
		return false, err
	}
	candStagePath := filepath.Join(stagingRootPath, rec.stageBase)
	lockPath := stageOwnerLockPath(candStagePath)
	lockBase := rec.stageBase + ".lock"
	if len(entries) == 0 {
		_ = unix.Close(reapFD)
		// Only unlink <base>.lock when both the final and pending stage paths
		// are absent; if a crash happened after writing .owner and before
		// moving the stage into quarantine, the original stage and its .lock
		// must stay intact for normal sweep.
		var origSt unix.Stat_t
		origMissing := errors.Is(unix.Fstatat(parentFD, rec.stageBase, &origSt, unix.AT_SYMLINK_NOFOLLOW), unix.ENOENT)
		pendingMissing := true
		if strings.HasPrefix(rec.stageBase, snapshotStageDirPrefix) {
			pendingBase := snapshotStagePendingDirPrefix + strings.TrimPrefix(rec.stageBase, snapshotStageDirPrefix)
			var pendSt unix.Stat_t
			pendingMissing = errors.Is(unix.Fstatat(parentFD, pendingBase, &pendSt, unix.AT_SYMLINK_NOFOLLOW), unix.ENOENT)
		}
		if origMissing && pendingMissing {
			lockNonce, lockInfo, release, locked, busy, lockErr := tryLockExistingStageDirForSweepWithIDInRoot(stagingRootHandle, rec.stageBase, rec.stageDev, rec.stageIno)
			if lockErr != nil {
				// Preserve empty wrapper + .owner so a future sweep retries.
				return false, lockErr
			}
			if busy {
				// Owner lock is still held; preserve wrapper + .owner.
				return false, nil
			}
			if locked {
				var rmLockErr error
				if lockNonce == rec.nonce {
					rmLockErr = removeStageOwnerLockInRootFunc(stagingRootHandle, lockPath, lockBase, lockInfo)
				}
				release()
				if rmLockErr != nil && !errors.Is(rmLockErr, os.ErrNotExist) {
					return false, rmLockErr
				}
			}
		}
		if rmErr := removeQuarantineWrapperAndOwnerAt(parentFD, reapBase, rec.reapDev, rec.reapIno, true, true); rmErr != nil {
			return false, rmErr
		}
		return false, nil
	}
	if len(entries) != 1 || entries[0] != "stage" {
		_ = unix.Close(reapFD)
		return false, nil
	}
	stageFD, stageOpenErr := openDirAtNoFollow(reapFD, "stage")
	_ = unix.Close(reapFD)
	if stageOpenErr != nil {
		return false, nil
	}
	var stageSt unix.Stat_t
	if fErr := unix.Fstat(stageFD, &stageSt); fErr != nil {
		_ = unix.Close(stageFD)
		return false, nil
	}
	stageInfo, stageInfoErr := fstatFileInfo(stageFD, filepath.Join(reapDirPath, "stage"))
	_ = unix.Close(stageFD)
	if stageInfoErr != nil || !stageInfo.IsDir() || uint64(stageSt.Dev) != rec.stageDev || uint64(stageSt.Ino) != rec.stageIno {
		return false, nil
	}
	lockNonce, lockInfo, release, locked, _, lockErr := tryLockExistingStageDirForSweepWithIDInRoot(stagingRootHandle, rec.stageBase, rec.stageDev, rec.stageIno)
	if lockErr != nil || !locked {
		return false, lockErr
	}
	if lockNonce != rec.nonce {
		release()
		return false, nil
	}
	rmLock := func() error {
		return removeStageOwnerLockInRootFunc(stagingRootHandle, lockPath, lockBase, lockInfo)
	}
	var (
		res   stageCleanupResult
		rmErr error
	)
	if rec.nonRecursive {
		res, rmErr = finishQuarantinedPendingStageRemovalAtFD(parentFD, reapDirPath, reapBase, "stage", reapDirInfo, stageInfo, rec.nonce, true, rmLock)
	} else {
		res, rmErr = finishQuarantinedStageRemovalAtFD(parentFD, reapDirPath, reapBase, "stage", reapDirInfo, stageInfo, rec.nonce, true, rmLock)
	}
	release()
	return res.removed, rmErr
}

// publishPendingStageDirInRoot atomically renames an allocated pending stage
// directory to its final published treedb-snap-* name inside stagingRoot
// without replacing any existing destination entry. It reports published=true
// once the rename has succeeded, even if the subsequent parent-directory Sync
// returns an error.
func publishPendingStageDirInRoot(stagingRoot *os.Root, pendingBase, finalBase string, expectedInfo os.FileInfo) (bool, error) {
	if stagingRoot == nil {
		return false, errors.New("objstore: nil staging root handle")
	}
	for _, name := range []string{pendingBase, finalBase} {
		if name == "" || name == "." || name == ".." || strings.ContainsAny(name, "/\\") {
			return false, fmt.Errorf("objstore: invalid stage directory name %q", name)
		}
	}
	parentFile, err := stagingRoot.Open(".")
	if err != nil {
		return false, err
	}
	defer parentFile.Close()
	parentFD := int(parentFile.Fd())

	var st unix.Stat_t
	if err := unix.Fstatat(parentFD, pendingBase, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return false, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFDIR || (expectedInfo != nil && !sameStatFileInfo(&st, expectedInfo)) {
		return false, fmt.Errorf("objstore: pending stage directory %q changed before publication", pendingBase)
	}
	if err := renameatNoReplaceFunc(parentFD, pendingBase, parentFD, finalBase); err != nil {
		if errors.Is(err, unix.EEXIST) {
			return false, &os.PathError{Op: "rename", Path: finalBase, Err: os.ErrExist}
		}
		return false, err
	}
	if err := parentFile.Sync(); err != nil &&
		!errors.Is(err, syscall.EINVAL) &&
		!errors.Is(err, syscall.EROFS) &&
		!errors.Is(err, syscall.ENOTSUP) &&
		!errors.Is(err, syscall.EOPNOTSUPP) &&
		!errors.Is(err, syscall.EBADF) {
		return true, err
	}
	return true, nil
}

// verifyPendingStageScaffoldFD validates that dirFD contains ONLY the expected
// pending-stage scaffold: optional regular .treedb-stage-nonce file (required
// when requireNonce is true) and optional empty non-symlink data/ directory.
// Any unexpected entry, symlink, non-regular nonce, or non-empty data/ causes
// ok=false so callers leave the directory completely untouched.
func verifyPendingStageScaffoldFD(dirFD int, requireNonce bool) (hasData bool, hasNonce bool, ok bool, err error) {
	entries, err := readDirNamesFromFD(dirFD)
	if err != nil {
		return false, false, false, err
	}
	for _, child := range entries {
		switch child {
		case stageNonceFileName:
			var nst unix.Stat_t
			if err := unix.Fstatat(dirFD, stageNonceFileName, &nst, unix.AT_SYMLINK_NOFOLLOW); err != nil {
				if errors.Is(err, unix.ENOENT) {
					continue
				}
				return false, false, false, err
			}
			if nst.Mode&unix.S_IFMT != unix.S_IFREG {
				return false, false, false, nil
			}
			hasNonce = true
		case "data":
			var dst unix.Stat_t
			if err := unix.Fstatat(dirFD, "data", &dst, unix.AT_SYMLINK_NOFOLLOW); err != nil {
				if errors.Is(err, unix.ENOENT) {
					continue
				}
				return false, false, false, err
			}
			if dst.Mode&unix.S_IFMT != unix.S_IFDIR {
				return false, false, false, nil
			}
			dataFD, openErr := openDirAtNoFollow(dirFD, "data")
			if openErr != nil {
				if errors.Is(openErr, unix.ENOENT) {
					continue
				}
				if errors.Is(openErr, unix.ELOOP) || errors.Is(openErr, unix.ENOTDIR) {
					return false, false, false, nil
				}
				return false, false, false, openErr
			}
			dataEntries, readErr := readDirNamesFromFD(dataFD)
			_ = unix.Close(dataFD)
			if readErr != nil {
				return false, false, false, readErr
			}
			if len(dataEntries) != 0 {
				return false, false, false, nil
			}
			hasData = true
		default:
			return false, false, false, nil
		}
	}
	if requireNonce && !hasNonce {
		return false, false, false, nil
	}
	return hasData, hasNonce, true, nil
}

// finishQuarantinedPendingStageRemovalAtFD performs strictly non-recursive
// cleanup of a quarantined pending stage directory (.treedb-reap-*/stage)
// whose ownership is durably recorded in the sibling mode=pending .owner file.
// Because ownership is already recorded on the quarantine wrapper, unlinking
// .treedb-stage-nonce inside the isolated quarantine slot is crash-recoverable
// and never subject to external replacement at pendingBase.
func finishQuarantinedPendingStageRemovalAtFD(parentFD int, reapDir, reapBase, reapEntry string, expectedReapInfo, expectedInfo os.FileInfo, expectedNonce string, verifiedByOwnerRecord bool, removeOwnerLock func() error) (stageCleanupResult, error) {
	reapFD, err := openDirAtNoFollow(parentFD, reapBase)
	if err != nil {
		if errors.Is(err, unix.ENOENT) {
			return stageCleanupResult{absent: true}, nil
		}
		if errors.Is(err, unix.ELOOP) || errors.Is(err, unix.ENOTDIR) {
			return stageCleanupResult{}, nil
		}
		return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, err
	}
	defer func() {
		if reapFD >= 0 {
			_ = unix.Close(reapFD)
		}
	}()

	var reapSt unix.Stat_t
	if err := unix.Fstat(reapFD, &reapSt); err != nil {
		return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, err
	}
	if expectedReapInfo != nil && !sameStatFileInfo(&reapSt, expectedReapInfo) {
		return stageCleanupResult{}, nil
	}
	if expectedReapInfo == nil {
		if info, infoErr := fstatFileInfo(reapFD, reapDir); infoErr == nil {
			expectedReapInfo = info
		}
	}
	removeWrapper := func() error {
		if reapFD >= 0 {
			_ = unix.Close(reapFD)
			reapFD = -1
		}
		return removeQuarantineWrapperAndOwnerAt(parentFD, reapBase, uint64(reapSt.Dev), uint64(reapSt.Ino), true, true)
	}

	dirFD, err := openDirAtNoFollow(reapFD, reapEntry)
	if err != nil {
		if errors.Is(err, unix.ENOENT) {
			if removeOwnerLock != nil {
				if lockErr := removeOwnerLock(); lockErr != nil && !errors.Is(lockErr, os.ErrNotExist) {
					return stageCleanupResult{removed: true, lockRemoved: false, reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, lockErr
				}
			}
			if rmWrapErr := removeWrapper(); rmWrapErr != nil {
				return stageCleanupResult{absent: true, lockRemoved: true, reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, rmWrapErr
			}
			return stageCleanupResult{absent: true, lockRemoved: true}, nil
		}
		if errors.Is(err, unix.ELOOP) || errors.Is(err, unix.ENOTDIR) {
			return stageCleanupResult{}, nil
		}
		return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, err
	}
	defer func() {
		if dirFD >= 0 {
			_ = unix.Close(dirFD)
		}
	}()

	var st unix.Stat_t
	if err := unix.Fstat(dirFD, &st); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return stageCleanupResult{}, nil
		}
		return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, err
	}
	if expectedInfo != nil && !sameStatFileInfo(&st, expectedInfo) {
		return stageCleanupResult{}, nil
	}
	nonceStatus, err := verifyStageDirNonceFD(dirFD, expectedNonce)
	if err != nil {
		return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, err
	}
	if nonceStatus == stageNonceMismatch || (nonceStatus == stageNonceMissing && !verifiedByOwnerRecord) {
		return stageCleanupResult{}, nil
	}

	hasData, _, scaffoldOK, err := verifyPendingStageScaffoldFD(dirFD, false)
	if err != nil {
		return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, err
	}
	if !scaffoldOK {
		return stageCleanupResult{}, nil
	}
	if hasData {
		if rmDataErr := unix.Unlinkat(dirFD, "data", unix.AT_REMOVEDIR); rmDataErr != nil && !errors.Is(rmDataErr, unix.ENOENT) {
			if errors.Is(rmDataErr, unix.ENOTEMPTY) || errors.Is(rmDataErr, unix.EEXIST) {
				return stageCleanupResult{}, nil
			}
			return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, rmDataErr
		}
	}

	postEntries, err := readDirNamesFromFD(dirFD)
	if err != nil {
		return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, err
	}
	switch len(postEntries) {
	case 0:
	case 1:
		if postEntries[0] != stageNonceFileName {
			return stageCleanupResult{}, nil
		}
		if err := unix.Unlinkat(dirFD, stageNonceFileName, 0); err != nil && !errors.Is(err, unix.ENOENT) {
			return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, err
		}
	default:
		return stageCleanupResult{}, nil
	}

	var curSt unix.Stat_t
	if err := unix.Fstatat(reapFD, reapEntry, &curSt, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if errors.Is(err, unix.ENOENT) {
			if removeOwnerLock != nil {
				if lockErr := removeOwnerLock(); lockErr != nil && !errors.Is(lockErr, os.ErrNotExist) {
					return stageCleanupResult{removed: true, lockRemoved: false, reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, lockErr
				}
			}
			_ = unix.Close(dirFD)
			dirFD = -1
			if rmWrapErr := removeWrapper(); rmWrapErr != nil {
				return stageCleanupResult{absent: true, lockRemoved: true, reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, rmWrapErr
			}
			return stageCleanupResult{absent: true, lockRemoved: true}, nil
		}
		return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, err
	}
	if curSt.Mode&unix.S_IFMT != unix.S_IFDIR || curSt.Dev != st.Dev || curSt.Ino != st.Ino || (expectedInfo != nil && !sameStatFileInfo(&curSt, expectedInfo)) {
		return stageCleanupResult{}, fmt.Errorf("objstore: quarantined pending stage directory %q changed before final removal", reapDir)
	}
	if err := removeStageDirAtFunc(reapFD, reapEntry); err != nil {
		if errors.Is(err, unix.ENOENT) {
			if removeOwnerLock != nil {
				if lockErr := removeOwnerLock(); lockErr != nil && !errors.Is(lockErr, os.ErrNotExist) {
					return stageCleanupResult{removed: true, lockRemoved: false, reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, lockErr
				}
			}
			_ = unix.Close(dirFD)
			dirFD = -1
			if rmWrapErr := removeWrapper(); rmWrapErr != nil {
				return stageCleanupResult{absent: true, lockRemoved: true, reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, rmWrapErr
			}
			return stageCleanupResult{absent: true, lockRemoved: true}, nil
		}
		return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, err
	}
	_ = unix.Close(dirFD)
	dirFD = -1
	if removeOwnerLock != nil {
		if lockErr := removeOwnerLock(); lockErr != nil && !errors.Is(lockErr, os.ErrNotExist) {
			return stageCleanupResult{removed: true, lockRemoved: false, reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, lockErr
		}
	}
	if rmWrapErr := removeWrapper(); rmWrapErr != nil {
		return stageCleanupResult{removed: true, lockRemoved: true, reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: expectedReapInfo}, rmWrapErr
	}
	return stageCleanupResult{removed: true, lockRemoved: true}, nil
}

// removePendingStageDirViaQuarantineInRoot isolates a locked pending stage
// directory inside a mode-0700 .treedb-reap-* quarantine wrapper backed by a
// durably synced mode=pending .owner record BEFORE removing any scaffold
// entries or unlinking .treedb-stage-nonce. The caller must already hold the
// exclusive owner lock on finalBase+".lock" (matching lockInfo).
//
// Whenever a quarantine wrapper or unresolved ownership state remains after
// this call (on error or non-destructive bailout), retainedStageBase is
// returned as finalBase so callers preserve finalBase+".lock" during the same
// sweep.
func removePendingStageDirViaQuarantineInRoot(stagingRoot *os.Root, stagingRootPath, pendingBase, finalBase string, expectedInfo os.FileInfo, nonce string, lockInfo os.FileInfo) (bool, string, error) {
	if stagingRoot == nil {
		return false, "", errors.New("objstore: nil staging root handle")
	}
	if pendingBase == "" || finalBase == "" || strings.ContainsAny(pendingBase, "/\\") || strings.ContainsAny(finalBase, "/\\") {
		return false, "", fmt.Errorf("objstore: invalid pending stage directory name %q", pendingBase)
	}
	if !isValidStageNonce(nonce) || lockInfo == nil {
		return false, "", nil
	}
	lockBase := finalBase + ".lock"
	lockPath := filepath.Join(stagingRootPath, lockBase)

	parentFile, err := stagingRoot.Open(".")
	if err != nil {
		return false, "", err
	}
	defer parentFile.Close()
	parentFD := int(parentFile.Fd())

	dirFD, err := openDirAtNoFollow(parentFD, pendingBase)
	if err != nil {
		if errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ELOOP) || errors.Is(err, unix.ENOTDIR) {
			return false, "", nil
		}
		return false, "", err
	}

	var st unix.Stat_t
	if err := unix.Fstat(dirFD, &st); err != nil {
		_ = unix.Close(dirFD)
		if errors.Is(err, unix.ENOENT) {
			return false, "", nil
		}
		return false, "", err
	}
	if expectedInfo != nil && !sameStatFileInfo(&st, expectedInfo) {
		_ = unix.Close(dirFD)
		return false, "", nil
	}
	stageInfo, infoErr := fstatFileInfo(dirFD, filepath.Join(stagingRootPath, pendingBase))
	if infoErr != nil {
		_ = unix.Close(dirFD)
		return false, "", infoErr
	}
	nonceStatus, nonceErr := verifyStageDirNonceFD(dirFD, nonce)
	if nonceErr != nil {
		_ = unix.Close(dirFD)
		return false, "", nonceErr
	}
	if nonceStatus != stageNonceMatch {
		_ = unix.Close(dirFD)
		return false, "", nil
	}
	_, _, scaffoldOK, scaffoldErr := verifyPendingStageScaffoldFD(dirFD, true)
	_ = unix.Close(dirFD)
	if scaffoldErr != nil {
		return false, "", scaffoldErr
	}
	if !scaffoldOK {
		return false, "", nil
	}

	var (
		reapDirName string
		reapFD      = -1
		reapSt      unix.Stat_t
		reapDirInfo os.FileInfo
	)
	for attempt := 0; attempt < 16; attempt++ {
		cand := fmt.Sprintf("%s%s-%d", stageReapDirPrefix, nonce, attempt)
		if mkErr := unix.Mkdirat(parentFD, cand, 0o700); mkErr != nil {
			if errors.Is(mkErr, unix.EEXIST) {
				continue
			}
			return false, "", mkErr
		}
		fd, openErr := openDirAtNoFollow(parentFD, cand)
		if openErr != nil {
			_ = unix.Unlinkat(parentFD, cand, unix.AT_REMOVEDIR)
			return false, "", openErr
		}
		if fErr := unix.Fstat(fd, &reapSt); fErr != nil {
			_ = unix.Close(fd)
			_ = unix.Unlinkat(parentFD, cand, unix.AT_REMOVEDIR)
			return false, "", fErr
		}
		info, infoErr := fstatFileInfo(fd, filepath.Join(stagingRootPath, cand))
		if infoErr != nil {
			_ = unix.Close(fd)
			_ = unix.Unlinkat(parentFD, cand, unix.AT_REMOVEDIR)
			return false, "", infoErr
		}
		reapDirName = cand
		reapFD = fd
		reapDirInfo = info
		break
	}
	if reapFD < 0 {
		return false, "", errors.New("objstore: failed to allocate pending quarantine cleanup directory")
	}
	cleanupReapDir := func(unlinkOwner bool) error {
		if reapFD >= 0 {
			_ = unix.Close(reapFD)
			reapFD = -1
		}
		return removeQuarantineWrapperAndOwnerAt(parentFD, reapDirName, uint64(reapSt.Dev), uint64(reapSt.Ino), true, unlinkOwner)
	}
	reapDirPath := filepath.Join(stagingRootPath, reapDirName)

	rec := stageReapOwnerRecord{
		reapDev:      uint64(reapSt.Dev),
		reapIno:      uint64(reapSt.Ino),
		stageDev:     uint64(st.Dev),
		stageIno:     uint64(st.Ino),
		stageBase:    finalBase,
		nonce:        nonce,
		nonRecursive: true,
	}
	if err := writeStageReapOwnerAt(parentFD, reapDirName, rec); err != nil {
		_ = cleanupReapDir(false)
		return false, "", err
	}
	if beforePendingReapMove != nil {
		beforePendingReapMove(parentFD, pendingBase)
	}
	if err := renameatNoReplaceFunc(parentFD, pendingBase, reapFD, "stage"); err != nil {
		rmWrapErr := cleanupReapDir(true)
		retained := ""
		if rmWrapErr != nil {
			retained = finalBase
		}
		if errors.Is(err, unix.ENOENT) {
			return false, retained, rmWrapErr
		}
		return false, retained, errors.Join(err, rmWrapErr)
	}

	var movedSt unix.Stat_t
	if err := unix.Fstatat(reapFD, "stage", &movedSt, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		_ = unix.Close(reapFD)
		return false, finalBase, err
	}
	if movedSt.Mode&unix.S_IFMT != unix.S_IFDIR || movedSt.Dev != st.Dev || movedSt.Ino != st.Ino || (expectedInfo != nil && !sameStatFileInfo(&movedSt, expectedInfo)) {
		// External process replaced pendingBase before quarantine move. Never
		// delete its contents or finalBase.lock; restore atomically if vacant.
		restoreErr := renameatNoReplaceFunc(reapFD, "stage", parentFD, pendingBase)
		if restoreErr == nil {
			_ = cleanupReapDir(true)
			return false, finalBase, fmt.Errorf("objstore: pending stage directory %q changed before removal (restored unrelated entry)", pendingBase)
		}
		_ = unix.Close(reapFD)
		return false, finalBase, fmt.Errorf("objstore: pending stage directory %q changed before removal (preserved at %q; restore failed: %v)", pendingBase, filepath.Join(reapDirPath, "stage"), restoreErr)
	}

	// Durably persist both the staging root (for .owner and the rename out of
	// pendingBase) and the quarantine directory (for the "stage" entry) BEFORE
	// unlinking .treedb-stage-nonce, so a crash after nonce unlink always
	// recovers via .treedb-reap-*.owner.
	if err := syncDirFDFunc(parentFD); err != nil {
		_ = unix.Close(reapFD)
		return false, finalBase, err
	}
	if err := syncDirFDFunc(reapFD); err != nil {
		_ = unix.Close(reapFD)
		return false, finalBase, err
	}
	_ = unix.Close(reapFD)
	reapFD = -1

	res, rmErr := finishQuarantinedPendingStageRemovalAtFD(parentFD, reapDirPath, reapDirName, "stage", reapDirInfo, stageInfo, nonce, true, func() error {
		return removeStageOwnerLockInRootFunc(stagingRoot, lockPath, lockBase, lockInfo)
	})
	if rmErr != nil || !res.removed || !res.lockRemoved || res.reapDir != "" {
		return res.removed, finalBase, rmErr
	}
	return true, "", nil
}

// removePendingStageDirInRoot removes an abandoned treedb-snap-pending-*
// directory strictly inside stagingRoot while the caller holds LOCK_EX on the
// staging root lock. It requires durable two-way ownership evidence (matching
// unlocked sibling treedb-snap-<id>.lock bound to dev:ino+nonce AND matching
// .treedb-stage-nonce inside pendingBase) and isolates pendingBase into a
// mode=pending quarantine wrapper before removing the known pending scaffold
// non-recursively. Unmarked, actively locked, or unexpectedly populated
// directories are left untouched.
func removePendingStageDirInRoot(stagingRoot *os.Root, stagingRootPath, pendingBase string, expectedInfo os.FileInfo) (bool, string, error) {
	if stagingRoot == nil {
		return false, "", errors.New("objstore: nil staging root handle")
	}
	if !strings.HasPrefix(pendingBase, snapshotStagePendingDirPrefix) || strings.ContainsAny(pendingBase, "/\\") {
		return false, "", fmt.Errorf("objstore: invalid pending stage directory name %q", pendingBase)
	}
	id := strings.TrimPrefix(pendingBase, snapshotStagePendingDirPrefix)
	if id == "" || id == "." || id == ".." || strings.ContainsAny(id, "/\\") {
		return false, "", nil
	}
	finalBase := snapshotStageDirPrefix + id

	parentFile, err := stagingRoot.Open(".")
	if err != nil {
		return false, "", err
	}
	defer parentFile.Close()
	parentFD := int(parentFile.Fd())

	dirFD, err := openDirAtNoFollow(parentFD, pendingBase)
	if err != nil {
		if errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ELOOP) || errors.Is(err, unix.ENOTDIR) {
			return false, "", nil
		}
		return false, "", err
	}

	var st unix.Stat_t
	if err := unix.Fstat(dirFD, &st); err != nil {
		_ = unix.Close(dirFD)
		if errors.Is(err, unix.ENOENT) {
			return false, "", nil
		}
		return false, "", err
	}
	if expectedInfo != nil && !sameStatFileInfo(&st, expectedInfo) {
		_ = unix.Close(dirFD)
		return false, "", nil
	}

	// Require durable two-way ownership evidence: unlocked sibling .lock bound
	// to this directory's exact (dev, ino) AND matching .treedb-stage-nonce.
	lockNonce, lockInfo, release, locked, _, lockErr := tryLockExistingStageDirForSweepWithIDInRoot(stagingRoot, finalBase, uint64(st.Dev), uint64(st.Ino))
	if lockErr != nil {
		_ = unix.Close(dirFD)
		return false, "", lockErr
	}
	if !locked {
		_ = unix.Close(dirFD)
		return false, "", nil
	}
	defer release()

	nonceStatus, nonceErr := verifyStageDirNonceFD(dirFD, lockNonce)
	_ = unix.Close(dirFD)
	if nonceErr != nil {
		return false, "", nonceErr
	}
	if nonceStatus != stageNonceMatch {
		return false, "", nil
	}

	return removePendingStageDirViaQuarantineInRoot(stagingRoot, stagingRootPath, pendingBase, finalBase, expectedInfo, lockNonce, lockInfo)
}

func readQuarantineStageBaseInRootUnix(stagingRoot *os.Root, reapBase string) (string, bool, error) {
	if stagingRoot == nil || reapBase == "" || strings.HasSuffix(reapBase, stageReapOwnerSuffix) {
		return "", false, nil
	}
	parentFile, err := stagingRoot.Open(".")
	if err != nil {
		return "", false, err
	}
	defer parentFile.Close()
	rawOwner, exists, err := readQuarantineOwnerAtFunc(int(parentFile.Fd()), reapBase+stageReapOwnerSuffix, reapBase+stageReapOwnerSuffix, maxStageOwnerRecordBytes)
	if err != nil {
		if isUnownedQuarantineOwnerError(err) {
			return "", false, nil
		}
		return "", false, err
	}
	if !exists {
		return "", false, nil
	}
	rec, ok := parseStageReapOwnerRecord(string(rawOwner))
	if !ok || rec.stageBase == "" {
		return "", false, nil
	}
	return rec.stageBase, true, nil
}

// sweepOrphanedStageOwnerLockInRootUnix removes an unlocked orphaned
// treedb-snap-*.lock file ONLY when it contains a complete valid owner marker
// produced by formatStageOwnerMarker, neither its final nor pending stage
// directory exists, and no retained quarantine wrapper references it.
// Unmarked, empty, partial, malformed, actively locked, and non-regular files
// are never deleted.
func sweepOrphanedStageOwnerLockInRootUnix(stagingRoot *os.Root, lockPath, lockBase string) (bool, error) {
	if stagingRoot == nil {
		return false, errors.New("objstore: nil staging root handle")
	}
	if !strings.HasSuffix(lockBase, ".lock") || strings.ContainsAny(lockBase, "/\\") {
		return false, nil
	}
	stageBase := strings.TrimSuffix(lockBase, ".lock")
	if stageBase == "" || stageBase == "." || stageBase == ".." {
		return false, nil
	}
	if _, statErr := stagingRoot.Lstat(stageBase); !errors.Is(statErr, os.ErrNotExist) {
		return false, nil
	}
	if strings.HasPrefix(stageBase, snapshotStageDirPrefix) {
		pendingBase := snapshotStagePendingDirPrefix + strings.TrimPrefix(stageBase, snapshotStageDirPrefix)
		if _, statErr := stagingRoot.Lstat(pendingBase); !errors.Is(statErr, os.ErrNotExist) {
			return false, nil
		}
	}
	f, err := openFileInRootNoFollow(stagingRoot, lockBase, unix.O_RDWR, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ELOOP) || errors.Is(err, unix.EISDIR) {
			return false, nil
		}
		return false, err
	}
	unlockAndClose := func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
	}
	defer unlockAndClose()

	if err := flockRetryEINTR(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return false, nil
		}
		return false, err
	}
	fdInfo, fdErr := f.Stat()
	pathInfo, pathErr := stagingRoot.Lstat(lockBase)
	if fdErr != nil || pathErr != nil || !fdInfo.Mode().IsRegular() || !pathInfo.Mode().IsRegular() || !os.SameFile(fdInfo, pathInfo) {
		if pathErr != nil && errors.Is(pathErr, os.ErrNotExist) {
			return false, nil
		}
		return false, nil
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return false, err
	}
	buf, err := io.ReadAll(io.LimitReader(f, maxStageOwnerRecordBytes+1))
	if err != nil {
		return false, err
	}
	if len(buf) > maxStageOwnerRecordBytes {
		return false, nil
	}
	if _, _, _, ok := parseStageOwnerMarker(string(buf)); !ok {
		return false, nil
	}
	if err := removeStageOwnerLockInRootFunc(stagingRoot, lockPath, lockBase, fdInfo); err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	return true, nil
}
