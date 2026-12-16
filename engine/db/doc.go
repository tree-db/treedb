// Package db implements TreeDB's low-level copy-on-write B-tree and persistent
// value-log storage engine.
//
// Most embedded key-value callers should use [treedb.dev] (which wraps this
// backend with the cached write-back layer). Direct callers such as
// treedb.dev/collections and server gateways open [*DB] directly to access
// multi-root snapshots, command WAL durability, and online compaction hooks.
package db
