//go:build !unix

package collectionwal

import (
	"errors"
	"fmt"
	"os"
)

func openWALDirInRoot(root *os.Root) (*os.File, error) {
	if root == nil {
		return nil, errors.New("collectionwal: nil root handle")
	}
	info, err := root.Lstat("wal")
	if err != nil {
		if os.IsNotExist(err) {
			return nil, os.ErrNotExist
		}
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, errors.New("collectionwal: wal path is a symlink")
	}
	if !info.IsDir() {
		return nil, errors.New("collectionwal: wal path is not a directory")
	}
	f, err := root.Open("wal")
	if err != nil {
		if os.IsNotExist(err) {
			return nil, os.ErrNotExist
		}
		return nil, err
	}
	statInfo, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if !statInfo.IsDir() || !os.SameFile(info, statInfo) {
		_ = f.Close()
		return nil, fmt.Errorf("collectionwal: wal directory changed during open")
	}
	return f, nil
}
