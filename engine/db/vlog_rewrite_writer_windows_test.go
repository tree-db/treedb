//go:build windows

package db

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"testing"

	"treedb.dev/internal/durabilitycut"
)

func TestValueLogRewriteOnline_RetiresUnusedOutputOnWindows(t *testing.T) {
	db, _ := openLeafGenerationGCTestDB(t)
	key := []byte("overwritten")
	source := appendPointersInNewSegment(t, db.dir, 0, 1, 523_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("value observed by rewrite|"), 24)
	})[0]
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("refresh value log set: %v", err)
	}
	batch := db.NewBatch().(*Batch)
	defer closeNoErr(t, batch)
	if err := batch.SetPointer(key, source); err != nil {
		t.Fatalf("set old pointer: %v", err)
	}
	if err := batch.WriteSync(); err != nil {
		t.Fatalf("publish old pointer: %v", err)
	}

	var outputPath string
	restore := durabilitycut.Install(func(event durabilitycut.Event) error {
		if event.Namespace == durabilitycut.NamespaceCreate && event.Root == ValueLogDirPath(db.dir) && event.Resource == durabilitycut.ResourceValueLog {
			if outputPath != "" {
				return fmt.Errorf("unexpected second rewrite output %s", event.NewPath)
			}
			outputPath = event.NewPath
		}
		return nil
	})
	defer restore()

	want := []byte("concurrent overwrite")
	stats, err := db.ValueLogRewriteOnline(context.Background(), ValueLogRewriteOnlineOptions{
		SourceFileIDs: []uint32{source.FileID},
		ReserveRIDs: func(count int) (uint64, error) {
			if count != 1 {
				return 0, fmt.Errorf("rewrite tried to reserve %d record IDs", count)
			}
			// The rewrite has projected the old pointer and will copy it, but
			// its conditional swap must retain this newer inline value.
			return 523_001, db.Set(key, want)
		},
	})
	if err != nil {
		t.Fatalf("rewrite and retire unused output: %v", err)
	}
	if stats.RecordsCopied != 1 || outputPath == "" {
		t.Fatalf("expected one rewrite record in a new file, path=%q stats=%+v", outputPath, stats)
	}
	if _, err := os.Stat(outputPath); !os.IsNotExist(err) {
		t.Fatalf("unused rewrite output was not retired: %s (stat error %v)", outputPath, err)
	}
	if got, err := db.Get(key); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("concurrent overwrite lost: got=%q err=%v", got, err)
	}
}
