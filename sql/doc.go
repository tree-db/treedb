// Package sql provides TreeDB's pure-Go (CGO_ENABLED=0) SQL compiler,
// planner, executor, and standard library database/sql driver backed directly
// by treedb.dev/collections and treedb.dev/query.
//
// # Opening a Database
//
// Call [OpenDB] or [NewConnector] to borrow an existing
// [*treedb.dev/collections.CollectionManager] (calling sql.DB.Close does not
// close the borrowed manager), or import this package for its side effect to
// register the "treedb" database/sql driver:
//
//	import (
//		"database/sql"
//		_ "treedb.dev/sql"
//	)
//
//	db, err := sql.Open("treedb", "file:///path/to/dir?format=template-v1")
package sql
