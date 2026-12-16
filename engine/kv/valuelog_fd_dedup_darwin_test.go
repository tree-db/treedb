//go:build darwin

package kv

import (
	"bytes"
	"os"
	"path/filepath"
	"strconv"
	"unsafe"

	"golang.org/x/sys/unix"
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

	dirFile, err := os.Open("/dev/fd")
	if err != nil {
		return nil, true, err
	}
	names, err := dirFile.Readdirnames(-1)
	_ = dirFile.Close()
	if err != nil {
		return nil, true, err
	}
	counts := make(map[string]int)
	var buf [unix.PathMax]byte
	for _, name := range names {
		fd, err := strconv.Atoi(name)
		if err != nil || fd < 0 {
			continue
		}
		buf[0] = 0
		_, _, errno := unix.Syscall(unix.SYS_FCNTL, uintptr(fd), unix.F_GETPATH, uintptr(unsafe.Pointer(&buf[0])))
		if errno != 0 {
			continue
		}
		n := bytes.IndexByte(buf[:], 0)
		if n <= 0 {
			continue
		}
		p := filepath.Clean(string(buf[:n]))
		if filepath.Dir(p) == resolvedDir {
			counts[filepath.Base(p)]++
		}
	}
	return counts, true, nil
}
