//go:build !linux

package compactioncert

func captureProcSnapshot() (procSnapshot, error) {
	return procSnapshot{Available: false}, nil
}
