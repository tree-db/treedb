//go:build linux

package kv

import (
	"os"
	"path/filepath"
	"strings"
)

func vlogFDDedupCountOpenFDsByPath(dir string) (map[string]int, bool, error) {
	resolvedDir, err := filepath.EvalSymlinks(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return map[string]int{}, true, nil
		}
		return nil, true, err
	}
	resolvedDir = filepath.Clean(resolvedDir)

	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return nil, true, err
	}
	counts := make(map[string]int)
	for _, entry := range entries {
		target, err := os.Readlink(filepath.Join("/proc/self/fd", entry.Name()))
		if err != nil {
			continue
		}
		target = strings.TrimSuffix(target, " (deleted)")
		p := filepath.Clean(target)
		if filepath.Dir(p) == resolvedDir {
			counts[filepath.Base(p)]++
		}
	}
	return counts, true, nil
}
