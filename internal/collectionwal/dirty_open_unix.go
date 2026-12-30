//go:build unix

package collectionwal

import (
	"context"
	"errors"
	"fmt"
	"io"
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

// readWALDirBatch enumerates directory entry names via Readdirnames and
// classifies candidate WAL segments via fstatat(dirFD, name, AT_SYMLINK_NOFOLLOW).
// Using Readdirnames+fstatat avoids (*os.File).ReadDir's DT_UNKNOWN fallback to
// os.Lstat(f.Name()+"/"+name), which would silently drop entries when f was
// created from an openat FD with a relative display name and CWD != dbDir.
func readWALDirBatch(ctx context.Context, f *os.File, batchSize int) (nonDirSegmentNames []string, eof bool, err error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	names, readErr := f.Readdirnames(batchSize)
	dirFD := int(f.Fd())
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		if !IsSegmentName(name) {
			continue
		}
		var st unix.Stat_t
		if statErr := unix.Fstatat(dirFD, name, &st, unix.AT_SYMLINK_NOFOLLOW); statErr != nil {
			if errors.Is(statErr, unix.ENOENT) {
				continue
			}
			return nil, false, statErr
		}
		if st.Mode&unix.S_IFMT == unix.S_IFDIR {
			continue
		}
		nonDirSegmentNames = append(nonDirSegmentNames, name)
	}
	if readErr != nil {
		if errors.Is(readErr, io.EOF) {
			return nonDirSegmentNames, true, nil
		}
		return nil, false, readErr
	}
	return nonDirSegmentNames, false, nil
}
