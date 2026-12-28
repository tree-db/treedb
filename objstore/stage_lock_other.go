//go:build !unix || aix || solaris

package objstore

import (
	"context"
	"errors"
	"os"
)

const (
	stageDirLockSupported   = false
	stagingRootLockFileName = ".treedb-objstore-staging.root.lock"
	stageOwnerMarkerPrefix  = "treedb-objstore-stage-v1\n"
)

var errStageDirLockUnsupported = errors.New("objstore: stage directory flock is unsupported on this platform")

func formatStageOwnerMarker(os.FileInfo) (string, bool) {
	return "", false
}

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

func tryLockExistingStageDirForSweep(string, os.FileInfo) (func(), bool, error) {
	return nil, false, errStageDirLockUnsupported
}
