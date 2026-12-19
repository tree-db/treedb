package kv

import (
	"context"

	backenddb "treedb.dev/engine/db"
)

type (
	SnapshotLayout      = backenddb.SnapshotLayout
	SnapshotPolicy      = backenddb.SnapshotPolicy
	SnapshotPreparation = backenddb.SnapshotPreparation
)

// PrepareSnapshot checks and consolidates a private, checkpointed, closed
// build directory before staging. Discard the working copy on any failure.
func PrepareSnapshot(ctx context.Context, dir string, policy SnapshotPolicy) (SnapshotPreparation, error) {
	path, err := resolveOpenDir(dir)
	if err != nil {
		return SnapshotPreparation{}, err
	}
	return backenddb.PrepareSnapshot(ctx, path, policy)
}
