package sql

import (
	"context"
	"time"

	"treedb.dev/collections"
)

func WithOnConflictBeforeCommitHookForTest(ctx context.Context, fn func(attempt int, tx *collections.Transaction) error) context.Context {
	return withOnConflictBeforeCommitHook(ctx, fn)
}

func OnConflictRetryBackoffForTest(attempt int) time.Duration {
	return onConflictRetryBackoff(attempt)
}
