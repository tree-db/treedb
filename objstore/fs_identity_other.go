//go:build !linux && !android && !darwin && !freebsd && !netbsd && !openbsd && !dragonfly

package objstore

import "os"

type fsFileIdentity struct{}

func fsFileIdentityOf(os.FileInfo) (fsFileIdentity, bool) {
	return fsFileIdentity{}, false
}
