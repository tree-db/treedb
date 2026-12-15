//go:build !unix || aix || solaris

package objstore

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	fsCASLockHeartbeatInterval = 10 * time.Second
	fsCASLockStaleAfter        = 60 * time.Second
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

func newFSLockToken() []byte {
	var rnd [16]byte
	_, _ = rand.Read(rnd[:])
	return []byte(fmt.Sprintf("%d:%s\n", os.Getpid(), hex.EncodeToString(rnd[:])))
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

// acquireFSProcessLock provides a pure-stdlib ownership-verified sibling
// lockfile in filepath.Dir(canonRoot) with periodic heartbeat renewal for
// platforms lacking syscall.Flock. Storing the lockfile as a sibling outside
// FSBackend.Root keeps the object namespace clean while avoiding shared /tmp.
func acquireFSProcessLock(ctx context.Context, canonRoot string) (func(), error) {
	lockPath := fsSiblingLockPath(canonRoot)
	token := newFSLockToken()
	backoff := time.Millisecond

	for {
		if ctx != nil {
			if cerr := ctx.Err(); cerr != nil {
				return nil, cerr
			}
		}
		f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err == nil {
			_, writeErr := f.Write(token)
			closeErr := f.Close()
			if writeErr != nil || closeErr != nil {
				_ = os.Remove(lockPath)
				return nil, fmt.Errorf("objstore: write FSBackend lock %q: %w", lockPath, errors.Join(writeErr, closeErr))
			}

			stopCh := make(chan struct{})
			doneCh := make(chan struct{})
			go func() {
				defer close(doneCh)
				ticker := time.NewTicker(fsCASLockHeartbeatInterval)
				defer ticker.Stop()
				for {
					select {
					case <-stopCh:
						return
					case now := <-ticker.C:
						if cur, rErr := os.ReadFile(lockPath); rErr == nil && bytes.Equal(cur, token) {
							_ = os.Chtimes(lockPath, now, now)
						}
					}
				}
			}()

			return func() {
				close(stopCh)
				<-doneCh
				if cur, rErr := os.ReadFile(lockPath); rErr == nil && bytes.Equal(cur, token) {
					_ = os.Remove(lockPath)
				}
			}, nil
		}
		if !errors.Is(err, os.ErrExist) {
			return nil, fmt.Errorf("objstore: acquire FSBackend lock %q: %w", lockPath, err)
		}
		if info, statErr := os.Stat(lockPath); statErr == nil && time.Since(info.ModTime()) > fsCASLockStaleAfter {
			if staleBody, rErr := os.ReadFile(lockPath); rErr == nil {
				if info2, s2Err := os.Stat(lockPath); s2Err == nil && info2.ModTime().Equal(info.ModTime()) {
					if curBody, r2Err := os.ReadFile(lockPath); r2Err == nil && bytes.Equal(staleBody, curBody) {
						if rmErr := os.Remove(lockPath); rmErr == nil || errors.Is(rmErr, os.ErrNotExist) {
							continue
						}
					}
				}
			}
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
