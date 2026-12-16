// Package treedb provides the public TreeDB embedded key-value API.
//
// TreeDB is a pure-Go (CGO_ENABLED=0) database engine unifying key-value
// storage, document collections, SQL, BM25 full-text search, vector search,
// columnar analytics, and HTTP Range / S3 object-storage snapshots.
//
// # Getting Started
//
// The recommended entrypoint is [Open] with [OptionsFor] and a durability
// profile such as [ProfileDurable], which enables the cached write-back layer
// and command WAL for durable writes:
//
//	db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileDurable, "./data"))
//	if err != nil {
//		log.Fatal(err)
//	}
//	defer db.Close()
//
// # Durability
//
// Use [DB.SetSync] or [Batch.WriteSync] when a write must cross the next
// configured durability boundary. With the command WAL active, explicit sync
// operations opt up to a durable V2 prefix even when ordinary writes use
// [DurabilityWALOnRelaxed]. In legacy relaxed modes without the command WAL,
// Sync operations do not fsync and may not survive power loss. In
// [DurabilityWALOffRelaxed] specifically, recent writes may remain buffered in
// TreeDB until a later checkpoint or flush boundary even after [DB.SetSync] or
// [Batch.WriteSync]; they remain visible to readers in the current process but
// are still part of an unsafe durability mode.
//
// # Iteration and Locking
//
// Iterators returned by [DB.Iterator] and [DB.ReverseIterator] are point-in-time
// views of the DB and must be closed when finished.
//
// [Open] acquires an exclusive cross-process directory lock; if the directory
// is already open, [Open] returns [ErrLocked].
//
// # Maintenance
//
// TreeDB exposes three explicit storage maintenance verbs:
//   - [DB.Checkpoint] flushes buffered memtables and advances the durable root.
//   - [DB.CompactStorage] performs full or quick reclamation across value logs,
//     leaf logs, and index.db.
//   - [DB.VacuumIndexOnline] defragments index.db online.
//
// # Related Packages
//
// Higher-level capabilities live in focused subpackages under treedb.dev:
//   - treedb.dev/collections — document collections, secondary indexes, BM25, vectors, and columnar parts
//   - treedb.dev/sql — pure-Go SQL compiler and database/sql driver
//   - treedb.dev/query — columnar and document query IR and execution engine
//   - treedb.dev/objstore — S3 / HTTP Range immutable snapshot publisher and reader
//   - treedb.dev/readonly — lightweight read-only engine for browser and WASI WebAssembly
//   - treedb.dev/protocol/pgwire — PostgreSQL v3 wire-protocol server
//   - treedb.dev/protocol/mongo_gateway — MongoDB wire-protocol gateway
package treedb
