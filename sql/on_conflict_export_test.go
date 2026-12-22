package sql

import (
	"context"

	"treedb.dev/collections"
)

func WithOnConflictBeforeCommitHookForTest(ctx context.Context, fn func(attempt int, tx *collections.Transaction) error) context.Context {
	return withOnConflictBeforeCommitHook(ctx, fn)
}
