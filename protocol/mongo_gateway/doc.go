// Package mongogateway implements a MongoDB wire-protocol gateway backed by
// treedb.dev/collections and treedb.dev/query.
//
// It supports a documented subset of MongoDB CRUD, indexing, and aggregation
// commands so existing drivers and tools can talk to an embedded or standalone
// TreeDB instance over localhost or TCP.
package mongogateway
