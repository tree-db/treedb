//go:build linux || freebsd || netbsd || openbsd

package rootpublication

import (
	"encoding/binary"
	"fmt"
	"os"
	"runtime"

	"golang.org/x/sys/unix"
)

func platformStableIdentityFromFile(file *os.File) (StableIdentity, error) {
	if file == nil {
		return StableIdentity{}, os.ErrInvalid
	}
	var stat unix.Stat_t
	for {
		err := unix.Fstat(int(file.Fd()), &stat)
		if err == nil {
			var objectID [16]byte
			binary.LittleEndian.PutUint64(objectID[:8], uint64(stat.Dev))
			binary.LittleEndian.PutUint64(objectID[8:], uint64(stat.Ino))
			return StableIdentity{Platform: runtime.GOOS, VolumeID: uint64(stat.Dev), ObjectID: objectID}, nil
		}
		if err != unix.EINTR {
			return StableIdentity{}, fmt.Errorf("fstat stable resource: %w", err)
		}
	}
}
