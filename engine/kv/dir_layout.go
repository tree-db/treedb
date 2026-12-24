package kv

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

func resolveOpenDir(dir string) (string, error) {
	return resolveOpenDirW(nil, dir)
}

func resolveOpenDirW(w *dstWorld, dir string) (string, error) {
	if dir == "" {
		return "", errors.New("treedb: db dir required")
	}
	clean := filepath.Clean(dir)
	if dirInfo, err := statWithWorld(w, clean); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
	} else if !dirInfo.IsDir() {
		return "", fmt.Errorf("treedb: db dir is not a directory: %s", clean)
	}
	target := filepath.Join(clean, "index.db")
	info, err := statWithWorld(w, target)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return clean, nil
		}
		return "", err
	}
	if info.IsDir() {
		return "", fmt.Errorf("treedb: index.db exists but is a directory: %s", target)
	}
	return clean, nil
}
