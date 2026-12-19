//go:build !windows

package powerlossoracle

import "os"

func openSnapshotPath(path string) (*os.File, error) {
	return os.Open(path)
}
