//go:build !linux && !darwin

package kv

func vlogFDDedupCountOpenFDsByPath(dir string) (map[string]int, bool, error) {
	return nil, false, nil
}
