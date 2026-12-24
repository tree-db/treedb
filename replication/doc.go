// Package replication defines the narrow, consensus-agnostic replication seam
// between TreeDB and external consensus / Loglet engines (such as
// github.com/tree-db/treedb-distributed).
//
// This package intentionally imports only the Go standard library, treedb.dev,
// and treedb.dev/objstore so the core storage engine remains decoupled from
// Raft, networking, and cluster control-plane dependencies.
package replication
