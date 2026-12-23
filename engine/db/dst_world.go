package db

import (
	"io"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/prince776/go-dst-kit/dst"
)

type dstWorld = dst.World

func readFileWithWorld(w *dstWorld, filePath string) ([]byte, error) {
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

func readDirWithWorld(w *dstWorld, dir string) ([]fs.DirEntry, error) {
	if w == nil {
		return os.ReadDir(dir)
	}
	return w.FS().ReadDir(dir)
}

func writeFileAtomicWithWorld(w *dstWorld, filePath string, data []byte, perm os.FileMode) error {
	if w == nil {
		return writeFileAtomic(filePath, data, perm)
	}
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

func mkdirAllWithWorld(w *dstWorld, dir string, perm os.FileMode) error {
	if w == nil {
		return os.MkdirAll(dir, perm)
	}
	return w.FS().MkdirAll(dir, perm)
}
