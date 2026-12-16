// Package pgwire implements a PostgreSQL v3 wire-protocol server backed by
// TreeDB's SQL engine (treedb.dev/sql) and document collections.
//
// Standard PostgreSQL clients such as psql, pgx, psycopg, and lib/pq can
// connect to a pgwire listener over TCP or Unix domain sockets.
package pgwire
