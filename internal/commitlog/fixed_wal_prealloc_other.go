//go:build !darwin && !linux

package commitlog

import "os"

func preallocateFixedWALFile(_ *os.File, _ int64) (bool, error) {
	return false, nil
}
