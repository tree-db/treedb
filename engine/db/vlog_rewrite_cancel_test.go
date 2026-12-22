package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"treedb.dev/engine/page"
)

func TestValueLogRewriteOnline_CanceledBeforePublishSkipsPostCancelScanAndHealthUpdate(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:                    dir,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// Append pointer-backed values in a value-log segment and publish them.
	const numKeys = 8
	val := bytes.Repeat([]byte("x"), 4<<10)
	ptrs := appendPointersInNewSegment(t, dir, 0, 1, 900_000, numKeys, func(int) []byte {
		return val
	})
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	b := d.NewBatch()
	ptrBatch, ok := b.(interface {
		SetPointer(key []byte, ptr page.ValuePtr) error
	})
	if !ok {
		t.Fatal("batch does not support SetPointer")
	}
	for i, ptr := range ptrs {
		if err := ptrBatch.SetPointer([]byte(fmt.Sprintf("k-%02d", i)), ptr); err != nil {
			t.Fatalf("SetPointer: %v", err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	_ = b.Close()

	srcID := ptrs[0].FileID
	healthPath := filepath.Join(dir, valueLogHealthFileName)
	_ = os.Remove(healthPath)

	// Clear ref tracker so we can confirm the post-cancel non-cancelable
	// referencedValueLogSegments(context.Background()) scan did NOT run.
	if d.valueLogRefTracker != nil {
		d.valueLogRefTracker.invalidate()
	}

	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	hookCalls := 0
	unreg := registerValueLogRewriteScanRootHook(func(rootID uint64) {
		hookCalls++
		cancel(context.DeadlineExceeded)
	})
	defer unreg()

	stats, rwErr := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		BatchSize:     8,
		SourceFileIDs: []uint32{srcID},
	})
	if hookCalls == 0 {
		t.Fatal("expected scanRoot hook to run")
	}
	if !errors.Is(rwErr, context.Canceled) {
		t.Fatalf("err=%v want context.Canceled", rwErr)
	}
	if stats.RecordsCopied != 0 {
		t.Fatalf("RecordsCopied=%d want 0", stats.RecordsCopied)
	}
	if stats.SourceSegmentsUnreferenced != 0 || stats.SourceSegmentsStillReferenced != 0 {
		t.Fatalf("expected post-cancel ref accounting skipped, got unref=%d stillRef=%d",
			stats.SourceSegmentsUnreferenced, stats.SourceSegmentsStillReferenced)
	}
	if _, statErr := os.Stat(healthPath); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected %s not written on unpublished cancel, statErr=%v", healthPath, statErr)
	}
	if d.valueLogRefTracker != nil {
		if _, valid := d.valueLogRefTracker.referencedSet(d.currentCommitSeq()); valid {
			t.Fatal("expected post-cancel referencedValueLogSegments scan to be skipped")
		}
	}

	// Verify all original values remain readable.
	for i := range numKeys {
		got, err := d.Get([]byte(fmt.Sprintf("k-%02d", i)))
		if err != nil {
			t.Fatalf("Get(%d): %v", i, err)
		}
		if !bytes.Equal(got, val) {
			t.Fatalf("Get(%d) mismatch: len=%d want=%d", i, len(got), len(val))
		}
	}
}
