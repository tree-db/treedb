//go:build !unix || aix || solaris

package objstore

import "errors"

const (
	stageDirLockSupported   = false
	stagingRootLockFileName = ".treedb-objstore-staging.root.lock"
	stageOwnerMarker        = "treedb-objstore-stage-v1\n"
)

var errStageDirLockUnsupported = errors.New("objstore: stage directory flock is unsupported on this platform")

func isHardlinkFallbackErr(error) bool {
	return false
}

func acquireStagingRootLock(string, bool) (func(), bool, error) {
	return func() {}, true, nil
}

func acquireStageDirLock(string) (func(), error) {
	return func() {}, nil
}

func tryLockExistingStageDirForSweep(string) (func(), bool, error) {
	return nil, false, errStageDirLockUnsupported
}
