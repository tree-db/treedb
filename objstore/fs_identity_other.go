//go:build !linux && !android && !darwin && !freebsd && !netbsd && !openbsd && !dragonfly && !windows

package objstore

import "os"

type fsFileIdentity struct{}

func fsFileIdentityOf(os.FileInfo) (fsFileIdentity, bool) {
	return fsFileIdentity{}, false
}

func fsFileIdentityOfFile(_ *os.File, info os.FileInfo) (fsFileIdentity, bool) {
	return fsFileIdentityOf(info)
}
