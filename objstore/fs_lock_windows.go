//go:build windows

package objstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/sys/windows"
)

const fsSupportsCrossProcessCAS = true

func isNotDirError(err error) bool {
	return false
}

func openRegularNoBlock(full string) (*os.File, os.FileInfo, error) {
	info, err := os.Stat(full)
	if err != nil {
		return nil, nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, info, errFSNonRegular
	}
	path := full
	if len(path) >= 248 && !strings.HasPrefix(path, `\\?\`) && !strings.HasPrefix(path, `\\.\`) {
		path, err = filepath.Abs(path)
		if err != nil {
			return nil, nil, err
		}
		if strings.HasPrefix(path, `\\`) {
			path = `\\?\UNC\` + path[2:]
		} else {
			path = `\\?\` + path
		}
	}
	pathp, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return nil, nil, &os.PathError{Op: "open", Path: full, Err: err}
	}
	// Existing readers retain their version when a writer replaces the name.
	handle, err := windows.CreateFile(pathp, windows.GENERIC_READ,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil, windows.OPEN_EXISTING, windows.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		return nil, nil, &os.PathError{Op: "open", Path: full, Err: err}
	}
	f := os.NewFile(uintptr(handle), full)
	finfo, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	if !finfo.Mode().IsRegular() {
		_ = f.Close()
		return nil, finfo, errFSNonRegular
	}
	return f, finfo, nil
}

func replaceFSObject(from, to string) error {
	// Temporary files are created beside their destination. Go's rooted
	// rename requests POSIX replacement semantics on Windows.
	dir, err := os.OpenRoot(filepath.Dir(to))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Rename(filepath.Base(from), filepath.Base(to))
}

func sanitizeLockBaseName(base string) string {
	var b strings.Builder
	b.Grow(len(base))
	for i := 0; i < len(base); i++ {
		c := base[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-' {
			b.WriteByte(c)
		} else {
			b.WriteByte('_')
		}
	}
	out := strings.Trim(b.String(), ".")
	if out == "" {
		return "root"
	}
	return out
}

func fsSiblingLockPath(canonRoot string) string {
	sum := sha256.Sum256([]byte(canonRoot))
	parent := filepath.Dir(canonRoot)
	if parent == canonRoot {
		return filepath.Join(os.TempDir(), "treedb-objstore-fs-"+hex.EncodeToString(sum[:16])+".lock")
	}
	base := sanitizeLockBaseName(filepath.Base(canonRoot))
	return filepath.Join(parent, "."+base+"-objstore-cas-"+hex.EncodeToString(sum[:8])+".lock")
}

// acquireFSProcessLock acquires a kernel-managed exclusive byte-range lock via
// Windows LockFileEx on a sibling lockfile in filepath.Dir(canonRoot). The
// sibling file is kept outside FSBackend.Root (keeping the object namespace
// clean) and is never unlinked while held; the Windows kernel automatically
// releases the lock on handle close or process exit/crash, preventing orphaned
// lock deadlocks.
func acquireFSProcessLock(ctx context.Context, canonRoot string) (func(), error) {
	lockPath := fsSiblingLockPath(canonRoot)
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("objstore: open FSBackend Windows lock %q: %w", lockPath, err)
	}

	backoff := time.Millisecond
	for {
		if ctx != nil {
			if cerr := ctx.Err(); cerr != nil {
				_ = f.Close()
				return nil, cerr
			}
		}
		var ol windows.Overlapped
		err = windows.LockFileEx(
			windows.Handle(f.Fd()),
			windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY,
			0,
			1,
			0,
			&ol,
		)
		if err == nil {
			return func() {
				var unlockOL windows.Overlapped
				_ = windows.UnlockFileEx(windows.Handle(f.Fd()), 0, 1, 0, &unlockOL)
				_ = f.Close()
			}, nil
		}
		if !errors.Is(err, windows.ERROR_LOCK_VIOLATION) {
			_ = f.Close()
			return nil, fmt.Errorf("objstore: LockFileEx %q: %w", lockPath, err)
		}
		if ctx == nil {
			time.Sleep(backoff)
		} else {
			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				_ = f.Close()
				return nil, ctx.Err()
			case <-timer.C:
			}
		}
		if backoff < 10*time.Millisecond {
			backoff *= 2
		}
	}
}
