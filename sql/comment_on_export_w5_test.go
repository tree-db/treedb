package sql

import "treedb.dev/collections"

// LookupCommentForTest exposes the stored COMMENT ON text to sql_test.
func LookupCommentForTest(mgr *collections.CollectionManager, kind, table, name string) (string, bool, error) {
	return lookupComment(mgr, kind, table, name)
}
