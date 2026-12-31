//go:build !linux && !android && !darwin && !freebsd && !netbsd && !openbsd && !dragonfly && !aix && !solaris && !illumos && !windows

package objstore

import "os"

type fsFileIdentity struct{}

func fsFileIdentityOf(os.FileInfo) (fsFileIdentity, bool) {
	return fsFileIdentity{}, false
}

func fsFileIdentityOfFile(_ *os.File, info os.FileInfo) (fsFileIdentity, bool) {
	return fsFileIdentityOf(info)
}

func (fsFileIdentity) fileSize() (int64, bool) {
	return 0, false
}

const (
	fsKeepTempOpenAcrossRename  = false
	fsETagCacheIdentityReliable = false
)
