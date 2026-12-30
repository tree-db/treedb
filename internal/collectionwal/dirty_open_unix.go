//go:build unix

package collectionwal

import (
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

func openWALDirInRoot(root *os.Root) (*os.File, error) {
	if root == nil {
		return nil, errors.New("collectionwal: nil root handle")
	}
	dirFile, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	defer dirFile.Close()
	fd, err := unix.Openat(int(dirFile.Fd()), "wal", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, unix.ENOENT) {
			return nil, os.ErrNotExist
		}
		return nil, fmt.Errorf("collectionwal: open wal directory: %w", err)
	}
	return os.NewFile(uintptr(fd), "wal"), nil
}
