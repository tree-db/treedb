//go:build unix

package objstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

func openDirAtNoFollow(parentFD int, name string) (int, error) {
	return unix.Openat(parentFD, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
}

func isSymlinkAt(parentFD int, name string) bool {
	var st unix.Stat_t
	return unix.Fstatat(parentFD, name, &st, unix.AT_SYMLINK_NOFOLLOW) == nil && st.Mode&unix.S_IFMT == unix.S_IFLNK
}

// openFileInRootNoFollow opens a single-component file directly inside root
// via kernel openat(..., O_NOFOLLOW|O_NONBLOCK|O_CLOEXEC) so Go's os.Root
// in-root symlink resolver cannot follow an in-root symlink at name and a
// replacement FIFO never blocks open(2).
func openFileInRootNoFollow(root *os.Root, name string, flags int, perm uint32) (*os.File, error) {
	if root == nil {
		return nil, errors.New("objstore: nil root handle")
	}
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, "/\\") {
		return nil, fmt.Errorf("objstore: invalid in-root file name %q", name)
	}
	dirFile, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	defer dirFile.Close()
	fd, err := unix.Openat(int(dirFile.Fd()), name, flags|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, perm)
	if err != nil {
		return nil, &os.PathError{Op: "openat", Path: name, Err: err}
	}
	return os.NewFile(uintptr(fd), name), nil
}

func openSourceRegularInRootNoFollow(srcRoot *os.Root, relSlash string) (*os.File, os.FileInfo, error) {
	if srcRoot == nil {
		return nil, nil, errors.New("objstore: nil source root handle")
	}
	if relSlash == "" || strings.HasPrefix(relSlash, "/") || strings.Contains(relSlash, "\\") {
		return nil, nil, fmt.Errorf("objstore: invalid snapshot relative path %q", relSlash)
	}
	parts := strings.Split(relSlash, "/")
	for _, part := range parts {
		if part == "" || part == "." || part == ".." {
			return nil, nil, fmt.Errorf("objstore: invalid snapshot relative path %q", relSlash)
		}
	}
	rootFile, err := srcRoot.Open(".")
	if err != nil {
		return nil, nil, err
	}
	var fd int
	if len(parts) == 1 {
		fd, err = unix.Openat(int(rootFile.Fd()), parts[0], unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
		_ = rootFile.Close()
	} else {
		rootFD := int(rootFile.Fd())
		curFD, openErr := openDirAtNoFollow(rootFD, parts[0])
		if openErr != nil {
			isSym := errors.Is(openErr, unix.ELOOP) || (errors.Is(openErr, unix.ENOTDIR) && isSymlinkAt(rootFD, parts[0]))
			_ = rootFile.Close()
			if isSym {
				return nil, nil, fmt.Errorf("%w: %q", errSnapshotSymlink, relSlash)
			}
			if errors.Is(openErr, unix.ENOENT) || errors.Is(openErr, unix.ENOTDIR) {
				return nil, nil, fmt.Errorf("%w: %w", errSnapshotSourceChanged, openErr)
			}
			return nil, nil, openErr
		}
		_ = rootFile.Close()
		for _, dirPart := range parts[1 : len(parts)-1] {
			nextFD, nextErr := openDirAtNoFollow(curFD, dirPart)
			if nextErr != nil {
				isSym := errors.Is(nextErr, unix.ELOOP) || (errors.Is(nextErr, unix.ENOTDIR) && isSymlinkAt(curFD, dirPart))
				_ = unix.Close(curFD)
				if isSym {
					return nil, nil, fmt.Errorf("%w: %q", errSnapshotSymlink, relSlash)
				}
				if errors.Is(nextErr, unix.ENOENT) || errors.Is(nextErr, unix.ENOTDIR) {
					return nil, nil, fmt.Errorf("%w: %w", errSnapshotSourceChanged, nextErr)
				}
				return nil, nil, nextErr
			}
			_ = unix.Close(curFD)
			curFD = nextFD
		}
		leaf := parts[len(parts)-1]
		fd, err = unix.Openat(curFD, leaf, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
		_ = unix.Close(curFD)
	}
	if err != nil {
		if errors.Is(err, unix.ELOOP) {
			return nil, nil, fmt.Errorf("%w: %q", errSnapshotSymlink, relSlash)
		}
		return nil, nil, err
	}
	f := os.NewFile(uintptr(fd), filepath.FromSlash(relSlash))
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		_ = f.Close()
		return nil, nil, fmt.Errorf("objstore: snapshot source %q is not a regular file", relSlash)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	return f, info, nil
}

func openSourceRegularNoFollow(srcRoot, relSlash string) (*os.File, os.FileInfo, error) {
	root, err := os.OpenRoot(srcRoot)
	if err != nil {
		return nil, nil, err
	}
	defer root.Close()
	return openSourceRegularInRootNoFollow(root, relSlash)
}

func openOptionalRegularFileInRoot(root *os.Root, name string) (*os.File, bool, error) {
	if root == nil {
		return nil, false, errors.New("objstore: nil root handle")
	}
	f, err := openFileInRootNoFollow(root, name, unix.O_RDONLY|unix.O_NONBLOCK, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ENOENT) {
			return nil, false, nil
		}
		return nil, false, err
	}
	var st unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		_ = f.Close()
		return nil, false, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		_ = f.Close()
		return nil, false, fmt.Errorf("objstore: %q is not a regular file", name)
	}
	return f, true, nil
}

func openOptionalRegularFile(path string) (*os.File, bool, error) {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, unix.ENOENT) {
			return nil, false, nil
		}
		return nil, false, err
	}
	f := os.NewFile(uintptr(fd), path)
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = f.Close()
		return nil, false, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		_ = f.Close()
		return nil, false, fmt.Errorf("objstore: %q is not a regular file", path)
	}
	return f, true, nil
}

func readOptionalRegularFile(path string, maxBytes int64) ([]byte, bool, error) {
	f, exists, err := openOptionalRegularFile(path)
	if err != nil || !exists {
		return nil, exists, err
	}
	defer f.Close()
	if maxBytes > 0 {
		if info, statErr := f.Stat(); statErr == nil && info.Size() > maxBytes {
			return nil, false, fmt.Errorf("objstore: %q exceeds maximum size %d bytes", path, maxBytes)
		}
		data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
		if err != nil {
			return nil, false, err
		}
		if int64(len(data)) > maxBytes {
			return nil, false, fmt.Errorf("objstore: %q exceeds maximum size %d bytes", path, maxBytes)
		}
		return data, true, nil
	}
	data, err := io.ReadAll(f)
	if err != nil {
		return nil, false, err
	}
	return data, true, nil
}

// walkRootEntries walks directory entries strictly inside root starting at
// startRel ("" for root itself). Every directory open uses kernel
// openat(O_RDONLY|O_DIRECTORY|O_NOFOLLOW|O_NONBLOCK|O_CLOEXEC) relative to its
// parent FD so a child replaced by a symlink or FIFO never follows outside or
// blocks.
func walkRootEntries(ctx context.Context, root *os.Root, startRel string, fn func(relSlash string, entry fs.DirEntry) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if root == nil {
		return errors.New("objstore: nil root handle")
	}
	startFile, err := root.Open(".")
	if err != nil {
		return err
	}
	if startRel != "" {
		if strings.HasPrefix(startRel, "/") || strings.Contains(startRel, "\\") {
			_ = startFile.Close()
			return fmt.Errorf("objstore: invalid walk start path %q", startRel)
		}
		parts := strings.Split(startRel, "/")
		for _, part := range parts {
			if part == "" || part == "." || part == ".." {
				_ = startFile.Close()
				return fmt.Errorf("objstore: invalid walk start path %q", startRel)
			}
			parentFD := int(startFile.Fd())
			childFD, openErr := openDirAtNoFollow(parentFD, part)
			if openErr != nil {
				isSym := errors.Is(openErr, unix.ELOOP) || (errors.Is(openErr, unix.ENOTDIR) && isSymlinkAt(parentFD, part))
				_ = startFile.Close()
				if errors.Is(openErr, unix.ENOENT) {
					return os.ErrNotExist
				}
				if isSym {
					return fmt.Errorf("%w: %q", errSnapshotSymlink, startRel)
				}
				if errors.Is(openErr, unix.ENOTDIR) {
					return fmt.Errorf("objstore: %q is not a directory", startRel)
				}
				return openErr
			}
			_ = startFile.Close()
			startFile = os.NewFile(uintptr(childFD), part)
		}
	}
	defer startFile.Close()

	err = walkDirFileUnix(ctx, startFile, startRel, fn)
	if errors.Is(err, fs.SkipAll) {
		return nil
	}
	return err
}

type unixStatFileInfo struct {
	name string
	size int64
	mode fs.FileMode
	st   unix.Stat_t
}

func (fi unixStatFileInfo) Name() string       { return fi.name }
func (fi unixStatFileInfo) Size() int64        { return fi.size }
func (fi unixStatFileInfo) Mode() fs.FileMode  { return fi.mode }
func (fi unixStatFileInfo) ModTime() time.Time { return time.Time{} }
func (fi unixStatFileInfo) IsDir() bool        { return fi.mode.IsDir() }
func (fi unixStatFileInfo) Sys() any           { return &fi.st }

type unixDirEntry struct {
	info unixStatFileInfo
}

func (e unixDirEntry) Name() string               { return e.info.name }
func (e unixDirEntry) IsDir() bool                { return e.info.mode.IsDir() }
func (e unixDirEntry) Type() fs.FileMode          { return e.info.mode.Type() }
func (e unixDirEntry) Info() (fs.FileInfo, error) { return e.info, nil }

func unixStatMode(mode uint32) fs.FileMode {
	fm := fs.FileMode(mode & 0o777)
	if mode&unix.S_ISUID != 0 {
		fm |= fs.ModeSetuid
	}
	if mode&unix.S_ISGID != 0 {
		fm |= fs.ModeSetgid
	}
	if mode&unix.S_ISVTX != 0 {
		fm |= fs.ModeSticky
	}
	switch mode & unix.S_IFMT {
	case unix.S_IFDIR:
		fm |= fs.ModeDir
	case unix.S_IFLNK:
		fm |= fs.ModeSymlink
	case unix.S_IFIFO:
		fm |= fs.ModeNamedPipe
	case unix.S_IFSOCK:
		fm |= fs.ModeSocket
	case unix.S_IFBLK:
		fm |= fs.ModeDevice
	case unix.S_IFCHR:
		fm |= fs.ModeDevice | fs.ModeCharDevice
	case unix.S_IFREG:
	default:
		fm |= fs.ModeIrregular
	}
	return fm
}

// readDirEntriesUnix enumerates dirFile via Readdirnames and classifies every
// entry via fstatat(dirFD, name, AT_SYMLINK_NOFOLLOW). This avoids Go's
// (*os.File).ReadDir DT_UNKNOWN fallback to os.Lstat(dirFile.Name()+"/"+name),
// which silently drops entries when dirFile was wrapped from an openat FD or
// os.Root.Open(".") with a relative name and CWD differs from the directory.
func readDirEntriesUnix(ctx context.Context, dirFile *os.File) ([]fs.DirEntry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	parentFD := int(dirFile.Fd())
	var entries []fs.DirEntry
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		names, readErr := dirFile.Readdirnames(256)
		for _, name := range names {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			var st unix.Stat_t
			if statErr := unix.Fstatat(parentFD, name, &st, unix.AT_SYMLINK_NOFOLLOW); statErr != nil {
				if errors.Is(statErr, unix.ENOENT) {
					continue
				}
				return nil, statErr
			}
			entries = append(entries, unixDirEntry{
				info: unixStatFileInfo{
					name: name,
					size: st.Size,
					mode: unixStatMode(uint32(st.Mode)),
					st:   st,
				},
			})
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			return nil, readErr
		}
	}
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Name() < entries[j].Name()
	})
	return entries, nil
}

func readRootDirEntries(root *os.Root) ([]fs.DirEntry, error) {
	if root == nil {
		return nil, errors.New("objstore: nil root handle")
	}
	dirFile, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	entries, readErr := readDirEntriesUnix(context.Background(), dirFile)
	closeErr := dirFile.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		return nil, err
	}
	return entries, nil
}

func walkDirFileUnix(ctx context.Context, dirFile *os.File, relDirSlash string, fn func(relSlash string, entry fs.DirEntry) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	entries, readErr := readDirEntriesUnix(ctx, dirFile)
	if readErr != nil {
		if relDirSlash != "" && errors.Is(readErr, os.ErrNotExist) {
			return fmt.Errorf("%w: %w", errSnapshotSourceChanged, readErr)
		}
		return readErr
	}
	parentFD := int(dirFile.Fd())
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		name := entry.Name()
		relSlash := name
		if relDirSlash != "" {
			relSlash = relDirSlash + "/" + name
		}
		cbErr := fn(relSlash, entry)
		if cbErr != nil {
			if errors.Is(cbErr, fs.SkipDir) {
				continue
			}
			if errors.Is(cbErr, fs.SkipAll) {
				return fs.SkipAll
			}
			return cbErr
		}
		if entry.Type().IsDir() {
			childFD, openErr := openDirAtNoFollow(parentFD, name)
			if openErr != nil {
				if errors.Is(openErr, unix.ELOOP) || (errors.Is(openErr, unix.ENOTDIR) && isSymlinkAt(parentFD, name)) {
					return fmt.Errorf("%w: %q", errSnapshotSymlink, relSlash)
				}
				if errors.Is(openErr, unix.ENOENT) || errors.Is(openErr, unix.ENOTDIR) {
					return fmt.Errorf("%w: %w", errSnapshotSourceChanged, openErr)
				}
				return openErr
			}
			childFile := os.NewFile(uintptr(childFD), name)
			subErr := walkDirFileUnix(ctx, childFile, relSlash, fn)
			_ = childFile.Close()
			if subErr != nil {
				if errors.Is(subErr, fs.SkipAll) {
					return fs.SkipAll
				}
				return subErr
			}
		}
	}
	return nil
}
