package db

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
)

func copySnapshotDirForRebindTest(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.WalkDir(src, func(p string, entry fs.DirEntry, wErr error) error {
		if wErr != nil {
			return wErr
		}
		rel, err := filepath.Rel(src, p)
		if err != nil {
			return err
		}
		if entry.Name() == "LOCK" {
			return nil
		}
		target := filepath.Join(dst, rel)
		if entry.IsDir() {
			return os.MkdirAll(target, 0o700)
		}
		in, err := os.Open(p)
		if err != nil {
			return err
		}
		defer in.Close()
		out, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
		if err != nil {
			return err
		}
		_, copyErr := io.Copy(out, in)
		return errors.Join(copyErr, out.Close())
	})
	if err != nil {
		t.Fatalf("copySnapshotDirForRebindTest: %v", err)
	}
}

func TestRebindDurableRootSnapshotPrivateStage_NoHardlinkFallback(t *testing.T) {
	for _, tc := range []struct {
		name           string
		primaryDirMode bool
	}{
		{name: "single_index", primaryDirMode: false},
		{name: "primary_index_directory", primaryDirMode: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := filepath.Join(t.TempDir(), "source")
			opts := Options{
				Dir:                   source,
				IndexPrimaryDirectory: tc.primaryDirMode,
				ValueLog:              ValueLogOptions{PointerThreshold: 64},
			}
			d, err := Open(opts)
			if err != nil {
				t.Fatalf("Open(source): %v", err)
			}
			want := bytes.Repeat([]byte("rebind-no-link-"), 16)
			pointers := appendPointersInNewSegment(t, source, 0, 1, 10000, 1, func(int) []byte { return want })
			if err := d.RefreshValueLogSet(); err != nil {
				_ = d.Close()
				t.Fatalf("RefreshValueLogSet: %v", err)
			}
			b := d.NewBatch().(*Batch)
			if err := b.SetPointer([]byte("k1"), pointers[0]); err != nil {
				_ = b.Close()
				_ = d.Close()
				t.Fatalf("SetPointer: %v", err)
			}
			if err := b.WriteSync(); err != nil {
				_ = b.Close()
				_ = d.Close()
				t.Fatalf("WriteSync: %v", err)
			}
			if err := b.Close(); err != nil {
				_ = d.Close()
				t.Fatalf("batch.Close: %v", err)
			}
			if err := d.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			origLink := snapshotRebindLinkFunc
			snapshotRebindLinkFunc = func(string, string) error { return errors.ErrUnsupported }
			t.Cleanup(func() { snapshotRebindLinkFunc = origLink })

			// Default non-private rebind must still fail when hard links are unsupported.
			defaultCopy := filepath.Join(t.TempDir(), "default-copy")
			copySnapshotDirForRebindTest(t, source, defaultCopy)
			if err := RebindDurableRootSnapshotV1(defaultCopy); !errors.Is(err, errors.ErrUnsupported) {
				t.Fatalf("expected default RebindDurableRootSnapshotV1 to fail with ErrUnsupported, got %v", err)
			}

			// Private-stage rebind succeeds via move fallback (and copy fallback for format.json).
			privateCopy := filepath.Join(t.TempDir(), "private-copy")
			copySnapshotDirForRebindTest(t, source, privateCopy)
			if err := RebindDurableRootSnapshotPrivateStageV1(context.Background(), privateCopy); err != nil {
				t.Fatalf("RebindDurableRootSnapshotPrivateStageV1: %v", err)
			}

			ro, err := Open(Options{Dir: privateCopy, ReadOnly: true, IndexPrimaryDirectory: tc.primaryDirMode})
			if err != nil {
				t.Fatalf("Open(rebound privateCopy): %v", err)
			}
			defer func() { _ = ro.Close() }()
			got, err := ro.Get([]byte("k1"))
			if err != nil {
				t.Fatalf("ro.Get(k1): %v", err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("got value len=%d, want len=%d", len(got), len(want))
			}
		})
	}
}
