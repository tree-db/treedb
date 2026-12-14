package collections

import (
	backenddb "treedb.dev/engine/db"
)

func currentDBSystemRootForTest4243(d *backenddb.DB) uint64 {
	snap := d.AcquireSnapshot()
	if snap == nil {
		return 0
	}
	defer func() { _ = snap.Close() }()
	return snapshotSystemRoot(snap)
}
