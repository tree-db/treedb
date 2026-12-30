package collections

import (
	"context"
	"errors"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
)

func TestCheckpointContextCancelsWhenColumnarFlushMuHeld(t *testing.T) {
	for _, tc := range []struct {
		name       string
		commandWAL bool
	}{
		{name: "no_wal", commandWAL: false},
		{name: "command_wal", commandWAL: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if tc.commandWAL {
				if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
					RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
				}); err != nil {
					t.Fatalf("SaveFormatConfig: %v", err)
				}
			}
			d, err := backenddb.Open(backenddb.Options{Dir: dir})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() { _ = d.Close() }()

			mgr := NewCollectionManager(d)
			meta := CollectionMeta{
				Name: "col_barrier_ctx",
				Options: CollectionOptions{
					ColumnStore: &ColumnStoreConfig{
						Enabled: true,
						Columns: []ColumnStoreColumn{
							{Name: "content", Path: "content", ValueType: ColumnStoreValueString},
						},
					},
				},
			}
			if _, err := mgr.CreateCollection(&meta); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection(meta.Name)
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			state := getTypedColumnL0BufferState(col, true)
			if state == nil {
				t.Fatal("expected non-nil typedColumnL0BufferState")
			}
			// Mark pending rows so the registered barrier returns a PendingDrain
			// and hold flushMu so the drain must honor ctx cancellation.
			state.pendingRows.Store(1)
			defer state.pendingRows.Store(0)

			state.flushMu.Lock()
			ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- d.CheckpointContext(ctx) }()
			select {
			case err := <-done:
				if !errors.Is(err, context.DeadlineExceeded) {
					state.flushMu.Unlock()
					t.Fatalf("expected DeadlineExceeded while columnar flushMu held, got %v", err)
				}
			case <-time.After(2 * time.Second):
				state.flushMu.Unlock()
				t.Fatal("CheckpointContext blocked on columnar flushMu after context deadline")
			}
			state.flushMu.Unlock()
		})
	}
}
