package sql

import (
	"context"
	"time"

	"treedb.dev/collections"
)

func WithOnConflictBeforeCommitHookForTest(ctx context.Context, fn func(attempt int, tx *collections.Transaction) error) context.Context {
	return withOnConflictBeforeCommitHook(ctx, fn)
}

func WithOnConflictAfterExecHookForTest(ctx context.Context, fn func(tx *collections.Transaction) error) context.Context {
	return withOnConflictAfterExecHook(ctx, fn)
}

func WithOnConflictSleepHookForTest(ctx context.Context, fn func(ctx context.Context, d time.Duration) error) context.Context {
	return withOnConflictSleepHook(ctx, fn)
}

func OnConflictRetryBackoffForTest(attempt int) time.Duration {
	return onConflictRetryBackoff(attempt)
}
