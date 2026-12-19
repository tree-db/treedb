//go:build linux || darwin

package valuelog

import (
	"crypto/sha256"
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// Bind the hint to this exact open inode and its change timestamp. A copy,
// rename, hard link, truncation or subsequent append invalidates the hint.
func writerToken(f *os.File, id uint32, size int64) string {
	var st unix.Stat_t
	if f == nil || size <= 0 || unix.Fstat(int(f.Fd()), &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFREG || st.Nlink != 1 || st.Size != size {
		return ""
	}
	sum := sha256.Sum256([]byte(fmt.Sprintf("v1/%d/%d/%d/%d/%d/%d", id, st.Dev, st.Ino, st.Size, st.Ctim.Sec, st.Ctim.Nsec)))
	return fmt.Sprintf("%x", sum)
}
