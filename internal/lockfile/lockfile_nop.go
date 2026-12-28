//go:build !unix && !windows && !js && !wasip1

package lockfile

import "os"

const platformReuseSharedLock = false

func lockFile(_ *os.File) error { return ErrUnsupported }
func lockFileShared(_ *os.File) error {
	return ErrUnsupported
}
func unlockFile(_ *os.File) error { return nil }
