// Package query implements TreeDB's columnar and document query intermediate
// representation (IR), cost-aware planner, and vectorized execution engine.
//
// It powers analytical scans, filter pushdown, aggregations, and hybrid search
// execution beneath treedb.dev/sql and treedb.dev/protocol/mongo_gateway.
package query
