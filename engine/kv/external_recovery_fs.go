//go:build !wasm

package kv

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/prince776/go-dst-kit/dst"

	backenddb "treedb.dev/engine/db"
)

// dstWorld aliases dst.World on non-wasm targets. On wasm (js/wasm and
// wasip1/wasm), go-dst-kit/dst does not compile because syscall.EWOULDBLOCK
// is undefined; see external_recovery_fs_wasm.go.
type dstWorld = dst.World

func statWithWorld(w *dstWorld, target string) (os.FileInfo, error) {
	if w == nil {
		return os.Stat(target)
	}
	return w.FS().Stat(target)
}

func lstatWithWorld(w *dstWorld, target string) (os.FileInfo, error) {
	if w == nil {
		return os.Lstat(target)
	}
	return w.FS().Stat(target)
}

// All helpers in this file preserve exact production behavior and zero extra
// overhead when w == nil by delegating directly to the existing stdlib,
// atomicfile, and durabilitycut paths. When w != nil (e.g. under go-dst-kit's
// simdisk), operations execute against w.FS() using POSIX temp-write-sync-
// close-rename-syncDir durability ordering.

func externalEnsureDirW(w *dstWorld, perm os.FileMode, dir string) error {
	if w == nil {
		return backenddb.EnsureStorageLayoutDirs(perm, dir)
	}
	return w.FS().MkdirAll(dir, perm)
}

func externalReadDirW(w *dstWorld, dir string) ([]fs.DirEntry, error) {
	if w == nil {
		return os.ReadDir(dir)
	}
	return w.FS().ReadDir(dir)
}

func readExternalBoundedW(w *dstWorld, path string, max int64) ([]byte, error) {
	if w == nil {
		return readExternalBounded(path, max)
	}
	f, err := dst.Open(w.FS(), path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, max+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > max {
		return nil, ErrExternalRecovery
	}
	return b, nil
}

func externalAtomicFileW(w *dstWorld, path string, data []byte) error {
	if w == nil {
		return externalAtomicFile(path, data)
	}
	fsys := w.FS()
	dir := filepath.Dir(path)
	f, err := dst.CreateTemp(fsys, dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpPath := f.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = fsys.Remove(tmpPath)
		}
	}()
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := fsys.Rename(tmpPath, path); err != nil {
		return err
	}
	cleanup = false
	return dst.SyncDir(fsys, dir)
}

func externalSyncDirW(w *dstWorld, path string) error {
	if w == nil {
		return externalSyncDir(path)
	}
	return dst.SyncDir(w.FS(), path)
}

func externalMkdirTempW(w *dstWorld, dir, pattern string) (string, error) {
	if w == nil {
		return externalMkdirTemp(dir, pattern)
	}
	return dst.MkdirTemp(w.FS(), dir, pattern)
}

func externalRenameW(w *dstWorld, oldPath, newPath string) error {
	if w == nil {
		return externalRename(oldPath, newPath)
	}
	return w.FS().Rename(oldPath, newPath)
}

func externalRemoveAllW(w *dstWorld, path string) error {
	if w == nil {
		return externalRemoveAll(path)
	}
	fsys := w.FS()
	_, err := fsys.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return fsys.RemoveAll(path)
}
