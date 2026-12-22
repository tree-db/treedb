//go:build wasm

package db

import (
	"io/fs"
	"os"
	"path/filepath"
)

// dstWorld is a zero-size stub on wasm where go-dst-kit/dst does not compile.
type dstWorld struct{}

func worldDirPath(_ *dstWorld, p string) string {
	return filepath.Dir(p)
}

func worldJoinPath(_ *dstWorld, dir, name string) string {
	return filepath.Join(dir, name)
}

func readFileWithWorld(_ *dstWorld, filePath string) ([]byte, error) {
	return os.ReadFile(filePath)
}

func readDirWithWorld(_ *dstWorld, dir string) ([]fs.DirEntry, error) {
	return os.ReadDir(dir)
}

func writeFileAtomicWithWorld(_ *dstWorld, filePath string, data []byte, perm os.FileMode) error {
	return writeFileAtomic(filePath, data, perm)
}

func mkdirAllWithWorld(_ *dstWorld, dir string, perm os.FileMode) error {
	return os.MkdirAll(dir, perm)
}
