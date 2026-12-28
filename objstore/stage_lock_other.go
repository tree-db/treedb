//go:build !unix || aix || solaris

package objstore

import (
	"context"
	"errors"
)

const (
	stageDirLockSupported   = false
	stagingRootLockFileName = ".treedb-objstore-staging.root.lock"
	stageOwnerMarker        = "treedb-objstore-stage-v1\n"
)

var errStageDirLockUnsupported = errors.New("objstore: stage directory flock is unsupported on this platform")

func acquireStagingRootLock(ctx context.Context, _ string, _ bool) (func(), bool, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
	}
	return func() {}, true, nil
}

func stageOwnerLockPath(dir string) string {
	return dir + ".lock"
}

func acquireStageDirLock(string) (func(), error) {
	return func() {}, nil
}

func tryLockExistingStageDirForSweep(string) (func(), bool, error) {
	return nil, false, errStageDirLockUnsupported
}
