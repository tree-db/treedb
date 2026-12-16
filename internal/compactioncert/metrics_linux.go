//go:build linux

package compactioncert

import (
	"bytes"
	"fmt"
	"os"
)

func captureProcSnapshot() (procSnapshot, error) {
	mapsRaw, err := os.ReadFile("/proc/self/maps")
	if err != nil {
		return procSnapshot{}, fmt.Errorf("read /proc/self/maps: %w", err)
	}
	vmaCount := 0
	for _, line := range bytes.Split(mapsRaw, []byte{'\n'}) {
		if len(bytes.TrimSpace(line)) > 0 {
			vmaCount++
		}
	}

	fdEntries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return procSnapshot{}, fmt.Errorf("readdir /proc/self/fd: %w", err)
	}

	return procSnapshot{
		Available: true,
		VMACount:  vmaCount,
		FDCount:   len(fdEntries),
	}, nil
}
