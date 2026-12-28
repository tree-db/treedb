//go:build unix && !aix && !solaris

package objstore

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	stageDirLockSupported   = true
	stagingRootLockFileName = ".treedb-objstore-staging.root.lock"
	stageOwnerMarkerPrefix  = "treedb-objstore-stage-v1\n"
	stageNonceFileName      = ".treedb-stage-nonce"
	stageNonceBytes         = 16
	stageNonceHexLen        = stageNonceBytes * 2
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

// acquireStagingRootLock acquires a shared (for snapshot staging) or
// non-blocking exclusive (for stale-directory sweeping) flock on
// <root>/.treedb-objstore-staging.root.lock. Shared locks let concurrent
// captures run in parallel while serializing MkdirTemp+LOCK creation against
// sweepers. Shared waits poll with LOCK_SH|LOCK_NB and honor ctx cancellation;
// exclusive acquisitions are always non-blocking.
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

func stageOwnerLockPath(dir string) string {
	return dir + ".lock"
}

// acquireStageDirLock writes a per-stage cryptographic nonce into
// <dir>/.treedb-stage-nonce and locks sibling <dir>.lock recording both the
// directory's filesystem identity (dev:ino) and that nonce. Callers return
// <dir>/data to consumers so the staged database directory itself contains no
// dotfiles or lockfiles.
func acquireStageDirLock(dir string) (string, func(), error) {
	dirInfo, err := os.Lstat(dir)
	if err != nil {
		return "", nil, err
	}
	nonce, err := newStageNonce()
	if err != nil {
		return "", nil, err
	}
	marker, ok := formatStageOwnerMarker(dirInfo, nonce)
	if !ok {
		return "", nil, fmt.Errorf("objstore: cannot read directory identity for %q", dir)
	}
	noncePath := filepath.Join(dir, stageNonceFileName)
	nf, err := os.OpenFile(noncePath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return "", nil, err
	}
	if _, err := nf.WriteString(nonce + "\n"); err != nil {
		_ = nf.Close()
		_ = os.Remove(noncePath)
		return "", nil, err
	}
	if err := nf.Close(); err != nil {
		_ = os.Remove(noncePath)
		return "", nil, err
	}

	lockPath := stageOwnerLockPath(dir)
	f, err := os.OpenFile(lockPath, os.O_RDWR|os.O_CREATE|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		_ = os.Remove(noncePath)
		return "", nil, err
	}
	if err := flockRetryEINTR(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		_ = os.Remove(noncePath)
		return "", nil, err
	}
	cleanupFail := func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
		_ = os.Remove(noncePath)
	}
	if err := f.Truncate(0); err != nil {
		cleanupFail()
		return "", nil, err
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		cleanupFail()
		return "", nil, err
	}
	if _, err := f.WriteString(marker); err != nil {
		cleanupFail()
		return "", nil, err
	}
	var once sync.Once
	return nonce, func() {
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
func tryLockExistingStageDirForSweep(dir string, expectedInfo os.FileInfo) (nonce string, release func(), locked bool, err error) {
	header, ok := formatStageOwnerMarkerHeader(expectedInfo)
	if !ok {
		return "", nil, false, nil
	}
	expectedLen := len(header) + stageNonceHexLen + 1
	lockPath := stageOwnerLockPath(dir)
	f, err := os.OpenFile(lockPath, os.O_RDWR|syscall.O_NOFOLLOW, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", nil, false, nil
		}
		return "", nil, false, err
	}
	unlockAndClose := func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
	}
	if err := flockRetryEINTR(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return "", nil, false, nil
		}
		return "", nil, false, err
	}
	fdInfo, fdErr := f.Stat()
	pathInfo, pathErr := os.Lstat(lockPath)
	if fdErr != nil || pathErr != nil || !fdInfo.Mode().IsRegular() || !pathInfo.Mode().IsRegular() || !os.SameFile(fdInfo, pathInfo) {
		unlockAndClose()
		if fdErr != nil {
			return "", nil, false, fdErr
		}
		if pathErr != nil {
			if errors.Is(pathErr, os.ErrNotExist) {
				return "", nil, false, nil
			}
			return "", nil, false, pathErr
		}
		return "", nil, false, errors.New("objstore: stage lock file changed during open")
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		unlockAndClose()
		return "", nil, false, err
	}
	buf, err := io.ReadAll(io.LimitReader(f, int64(expectedLen)+1))
	if err != nil {
		unlockAndClose()
		return "", nil, false, err
	}
	raw := string(buf)
	if len(raw) != expectedLen || !strings.HasPrefix(raw, header) || !strings.HasSuffix(raw, "\n") {
		unlockAndClose()
		return "", nil, false, nil
	}
	nonce = raw[len(header) : len(header)+stageNonceHexLen]
	if !isValidStageNonce(nonce) {
		unlockAndClose()
		return "", nil, false, nil
	}
	var once sync.Once
	return nonce, func() {
		once.Do(unlockAndClose)
	}, true, nil
}
