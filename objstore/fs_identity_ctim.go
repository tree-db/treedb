//go:build linux || android || openbsd || dragonfly || aix || solaris || illumos

package objstore

import (
	"os"
	"syscall"
)

type fsFileIdentity struct {
	dev      uint64
	ino      uint64
	size     int64
	mtimeNS  int64
	ctimeSec int64
	ctimeNS  int64
}

func fsFileIdentityOf(info os.FileInfo) (fsFileIdentity, bool) {
	if info == nil {
		return fsFileIdentity{}, false
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || st == nil {
		return fsFileIdentity{}, false
	}
	return fsFileIdentity{
		dev:      uint64(st.Dev),
		ino:      uint64(st.Ino),
		size:     info.Size(),
		mtimeNS:  info.ModTime().UnixNano(),
		ctimeSec: int64(st.Ctim.Sec),
		ctimeNS:  int64(st.Ctim.Nsec),
	}, true
}

func fsFileIdentityOfFile(_ *os.File, info os.FileInfo) (fsFileIdentity, bool) {
	return fsFileIdentityOf(info)
}

func (id fsFileIdentity) fileSize() (int64, bool) {
	return id.size, true
}

const (
	fsKeepTempOpenAcrossRename  = true
	fsETagCacheIdentityReliable = true
)
