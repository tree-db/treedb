//go:build !linux

package pager

import (
	"os"

	"treedb.dev/internal/stableio"
)

func syncPageFileData(file *os.File) error {
	return stableio.SyncFile(file)
}
