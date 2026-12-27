//go:build !linux

package commitlog

import "os"

func preallocateFixedWAL(_ *os.File, _ int64) (bool, error) {
	return false, nil
}

func prefaultFixedWALCancelable(_ *os.File, _ int64, _ func() bool) {}
