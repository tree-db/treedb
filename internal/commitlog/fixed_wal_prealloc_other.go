//go:build !linux

package commitlog

import "os"

func preallocateFixedWAL(_ *os.File, _ int64) (bool, error) {
	return false, nil
}

func fixedWALPrefaultSupported() bool {
	return false
}

func prefaultMappedFixedWALCancelable(_ []byte, _ func() bool) {}
