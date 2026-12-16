package collections

import (
	"context"
	"errors"
	"testing"
)

func TestInspectTextV2RootContext_HonorsCancellation(t *testing.T) {
	d := openTextV2TestDB(t, t.TempDir(), false)
	defer func() { _ = d.Close() }()

	def := TextIndexDefinition{
		Name:    "lexical",
		Version: TextIndexVersionV2,
		Fields:  []TextIndexField{{Field: "body"}},
	}
	col := createTextSearchCollection2627(
		t, d, "docs", def,
		[][]byte{[]byte("doc-001")},
		[][]byte{[]byte(`{"body":"hello cancelable text inspection"}`)},
	)

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := col.textIndexStorageStatsForMaintenanceContext(canceledCtx, "lexical"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from textIndexStorageStatsForMaintenanceContext, got %v", err)
	}
}
