//go:build !linux

package commitlog

import (
	"os"
	"treedb.dev/internal/stableio"
)

func syncWALData(file *os.File) error { return stableio.SyncFile(file) }

func hintWALInitWriteback(*os.File, int64, int64) {}
