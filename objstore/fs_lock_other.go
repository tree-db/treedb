//go:build !unix || aix || solaris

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
)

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
	f, err := os.Open(full)
	if err != nil {
		return nil, nil, err
	}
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

// acquireFSProcessLock provides a pure-stdlib exclusive sibling lockfile in
// filepath.Dir(canonRoot) via O_CREATE|O_EXCL for platforms lacking
// syscall.Flock. Contenders wait with bounded backoff until the owner removes
// the lockfile or ctx is canceled; it never unlinks another holder's lockfile
// based on age.
func acquireFSProcessLock(ctx context.Context, canonRoot string) (func(), error) {
	lockPath := fsSiblingLockPath(canonRoot)
	backoff := time.Millisecond

	for {
		if ctx != nil {
			if cerr := ctx.Err(); cerr != nil {
				return nil, cerr
			}
		}
		f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err == nil {
			if closeErr := f.Close(); closeErr != nil {
				_ = os.Remove(lockPath)
				return nil, fmt.Errorf("objstore: close FSBackend lock %q: %w", lockPath, closeErr)
			}
			return func() {
				_ = os.Remove(lockPath)
			}, nil
		}
		if !errors.Is(err, os.ErrExist) {
			return nil, fmt.Errorf("objstore: acquire FSBackend lock %q: %w", lockPath, err)
		}
		if ctx == nil {
			time.Sleep(backoff)
		} else {
			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil, ctx.Err()
			case <-timer.C:
			}
		}
		if backoff < 10*time.Millisecond {
			backoff *= 2
		}
	}
}
