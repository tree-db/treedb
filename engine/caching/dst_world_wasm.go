//go:build wasm

package caching

import (
	"errors"
	"os"
	"path/filepath"
)

// dstWorld is a zero-size stub on wasm where go-dst-kit/dst does not compile.
type dstWorld struct{}

var errCachingDSTUnsupportedWasm = errors.New("caching: dst.World is unsupported on wasm")

func cachingWorldDir(_ *dstWorld, p string) string {
	return filepath.Dir(p)
}

func cachingWorldJoin(_ *dstWorld, dir, name string) string {
	return filepath.Join(dir, name)
}

func cachingReadFileW(_ *dstWorld, filePath string) ([]byte, error) {
	return os.ReadFile(filePath)
}

func cachingRemoveW(_ *dstWorld, filePath string) error {
	return os.Remove(filePath)
}

func cachingSyncDirW(_ *dstWorld, _ string) error {
	return errCachingDSTUnsupportedWasm
}

func cachingWriteFileAtomicW(_ *dstWorld, _ string, _ []byte, _ os.FileMode) error {
	return errCachingDSTUnsupportedWasm
}
