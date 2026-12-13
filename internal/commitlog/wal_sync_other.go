//go:build !linux

package commitlog

import (
	"treedb.dev/internal/stableio"
	"os"
)

func syncWALData(file *os.File) error { return stableio.SyncFile(file) }

func hintWALInitWriteback(*os.File, int64, int64) {}
