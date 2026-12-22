package sql

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func TestCollectPartitionReturningRowsIncrementalBudget(t *testing.T) {
	ctx := context.Background()
	children := []PartitionChildEntry{
		{Name: "p1"},
		{Name: "p2"},
		{Name: "p3"},
	}
	payload := strings.Repeat("x", 1024)
	makeRows := func() driver.Rows {
		return &memTableRows{
			cols: []string{"id", "payload"},
			rows: [][]query.Value{
				{query.Int64Value(1), query.StringValue(payload)},
			},
		}
	}

	t.Run("StopsOnMaxMemoryBytes", func(t *testing.T) {
		calls := 0
		_, err := collectPartitionReturningRows(ctx, collections.CollectionMeta{}, "p", "", nil, nil, query.QueryOptions{
			MaxMemoryBytes: 1500,
		}, children, func(childName string) (driver.Rows, error) {
			calls++
			return makeRows(), nil
		})
		if !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("err = %v, want query.ErrMemoryLimitExceeded", err)
		}
		if calls != 2 {
			t.Fatalf("runChild called %d times, want 2 (should abort before partition 3)", calls)
		}
	})

	t.Run("StopsOnMaxResultBytes", func(t *testing.T) {
		calls := 0
		_, err := collectPartitionReturningRows(ctx, collections.CollectionMeta{}, "p", "", nil, nil, query.QueryOptions{
			MaxResultBytes: 1500,
		}, children, func(childName string) (driver.Rows, error) {
			calls++
			return makeRows(), nil
		})
		if !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("err = %v, want query.ErrMemoryLimitExceeded", err)
		}
		if calls != 2 {
			t.Fatalf("runChild called %d times, want 2 (should abort before partition 3)", calls)
		}
	})
}
