//go:build wasm

package kv

import (
	"io/fs"
	"os"

	backenddb "treedb.dev/engine/db"
)

// dstWorld is an opaque placeholder on wasm (js/wasm and wasip1/wasm) where
// go-dst-kit/dst does not compile (syscall.EWOULDBLOCK is undefined). All
// helpers always delegate to standard OS paths.
type dstWorld struct{}

func statWithWorld(_ *dstWorld, target string) (os.FileInfo, error) {
	return os.Stat(target)
}

func lstatWithWorld(_ *dstWorld, target string) (os.FileInfo, error) {
	return os.Lstat(target)
}

func externalEnsureDirW(_ *dstWorld, perm os.FileMode, dir string) error {
	return backenddb.EnsureStorageLayoutDirs(perm, dir)
}

func externalReadDirW(_ *dstWorld, dir string) ([]fs.DirEntry, error) {
	return os.ReadDir(dir)
}

func readExternalBoundedW(_ *dstWorld, path string, max int64) ([]byte, error) {
	return readExternalBounded(path, max)
}

func externalAtomicFileW(_ *dstWorld, path string, data []byte) error {
	return externalAtomicFile(path, data)
}

func externalSyncDirW(_ *dstWorld, path string) error {
	return externalSyncDir(path)
}

func externalMkdirTempW(_ *dstWorld, dir, pattern string) (string, error) {
	return externalMkdirTemp(dir, pattern)
}

func externalRenameW(_ *dstWorld, oldPath, newPath string) error {
	return externalRename(oldPath, newPath)
}

func externalRemoveAllW(_ *dstWorld, path string) error {
	return externalRemoveAll(path)
}
