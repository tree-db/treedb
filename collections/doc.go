// Package collections implements TreeDB's document collections, secondary
// indexes, BM25 full-text search, HNSW/SQ4 vector search, typed-row and
// typed-column storage, and Parquet ingestion.
//
// # Core Workflow
//
// Create a [CollectionManager] over an open [*treedb.dev/engine/db.DB], declare
// a collection with [CollectionManager.CreateCollection], and open a handle
// with [CollectionManager.OpenCollection].
//
// # Storage Modes
//
// A collection can store flexible JSON/BSON documents, typed scalar rows, and
// columnar analytical or vector parts within the same TreeDB instance. Each
// logical field should have one authoritative owner in a generation.
package collections
