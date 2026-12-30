//go:build !unix

package collectionwal

import (
	"context"
	"errors"
	"fmt"
	"io"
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

func readWALDirBatch(ctx context.Context, f *os.File, batchSize int) (nonDirSegmentNames []string, eof bool, err error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	entries, readErr := f.ReadDir(batchSize)
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if IsSegmentName(name) {
			nonDirSegmentNames = append(nonDirSegmentNames, name)
		}
	}
	if readErr != nil {
		if errors.Is(readErr, io.EOF) {
			return nonDirSegmentNames, true, nil
		}
		return nil, false, readErr
	}
	return nonDirSegmentNames, false, nil
}
