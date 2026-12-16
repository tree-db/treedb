//go:build linux

package compactioncert

import (
	"bytes"
	"fmt"
	"os"
	"strconv"
	"strings"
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

	snap := procSnapshot{
		Available: true,
		VMACount:  vmaCount,
		FDCount:   len(fdEntries),
	}

	if statusRaw, err := os.ReadFile("/proc/self/status"); err == nil {
		snap.RSSBytes = parseProcStatusVmRSSBytes(statusRaw)
	}
	if ioRaw, err := os.ReadFile("/proc/self/io"); err == nil {
		if readBytes, writeBytes, ok := parseProcIOBytes(ioRaw); ok {
			snap.IOAvailable = true
			snap.IOReadBytes = readBytes
			snap.IOWriteBytes = writeBytes
		}
	}

	return snap, nil
}

func parseProcStatusVmRSSBytes(raw []byte) int64 {
	for _, line := range strings.Split(string(raw), "\n") {
		if !strings.HasPrefix(line, "VmRSS:") {
			continue
		}
		fields := strings.Fields(strings.TrimPrefix(line, "VmRSS:"))
		if len(fields) == 0 {
			return 0
		}
		v, err := strconv.ParseInt(fields[0], 10, 64)
		if err != nil || v < 0 {
			return 0
		}
		// /proc/self/status reports VmRSS in kB (KiB).
		return v * 1024
	}
	return 0
}

func parseProcIOBytes(raw []byte) (readBytes, writeBytes int64, ok bool) {
	var sawRead bool
	for _, line := range strings.Split(string(raw), "\n") {
		switch {
		case strings.HasPrefix(line, "read_bytes:"):
			v, err := strconv.ParseInt(strings.TrimSpace(strings.TrimPrefix(line, "read_bytes:")), 10, 64)
			if err == nil && v >= 0 {
				readBytes = v
				sawRead = true
			}
		case strings.HasPrefix(line, "write_bytes:"):
			v, err := strconv.ParseInt(strings.TrimSpace(strings.TrimPrefix(line, "write_bytes:")), 10, 64)
			if err == nil && v >= 0 {
				writeBytes = v
			}
		}
	}
	return readBytes, writeBytes, sawRead
}
