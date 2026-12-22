//go:build !wasm

package caching

import (
	"io"
	"os"
	"path"
	"path/filepath"

	"github.com/prince776/go-dst-kit/dst"
)

// dstWorld aliases dst.World on non-wasm targets. On wasm (js/wasm and
// wasip1/wasm), go-dst-kit/dst does not compile because syscall.EWOULDBLOCK
// is undefined; see dst_world_wasm.go.
type dstWorld = dst.World

func cachingWorldDir(w *dstWorld, p string) string {
	if w != nil && dst.Simulated(w) {
		return path.Dir(path.Clean(p))
	}
	return filepath.Dir(p)
}

func cachingWorldJoin(w *dstWorld, dir, name string) string {
	if w != nil && dst.Simulated(w) {
		return path.Join(dir, name)
	}
	return filepath.Join(dir, name)
}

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
	dir := cachingWorldDir(w, filePath)
	f, err := dst.CreateTemp(fsys, dir, "."+path.Base(filePath)+".tmp-*")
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
