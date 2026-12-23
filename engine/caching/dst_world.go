package caching

import (
	"io"
	"os"
	"path/filepath"

	"github.com/prince776/go-dst-kit/dst"
)

type dstWorld = dst.World

func cachingReadFileW(w *dstWorld, filePath string) ([]byte, error) {
	if w == nil {
		return os.ReadFile(filePath)
	}
	f, err := dst.Open(w.FS(), filePath)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(f)
}

func cachingRemoveW(w *dstWorld, filePath string) error {
	if w == nil {
		return os.Remove(filePath)
	}
	return w.FS().Remove(filePath)
}

func cachingSyncDirW(w *dstWorld, dir string) error {
	return dst.SyncDir(w.FS(), dir)
}

func cachingWriteFileAtomicW(w *dstWorld, filePath string, data []byte, perm os.FileMode) error {
	fsys := w.FS()
	dir := filepath.Dir(filePath)
	f, err := dst.CreateTemp(fsys, dir, "."+filepath.Base(filePath)+".tmp-*")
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
	if err := fsys.Rename(tmpPath, filePath); err != nil {
		return err
	}
	cleanup = false
	return dst.SyncDir(fsys, dir)
}
