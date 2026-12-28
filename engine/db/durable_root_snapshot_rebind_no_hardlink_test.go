package db

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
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

func TestRebindDurablePrimarySnapshot_SecondBackupFailureCleanup(t *testing.T) {
	newPrimarySource := func(t *testing.T) string {
		t.Helper()
		source := filepath.Join(t.TempDir(), "source")
		d, err := Open(Options{
			Dir:                   source,
			IndexPrimaryDirectory: true,
			ValueLog:              ValueLogOptions{PointerThreshold: 64},
		})
		if err != nil {
			t.Fatalf("Open(source): %v", err)
		}
		want := bytes.Repeat([]byte("backup1-fail-"), 16)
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
		return source
	}

	assertNoLeakedBackup := func(t *testing.T, dir string) {
		t.Helper()
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), ".primary-rebind-index-original-") {
				t.Fatalf("leaked backup file %q in %q", e.Name(), dir)
			}
		}
	}

	// (a) Hard-link backup0: when backup1 fails, backup0 is discarded (not renamed) and no backup leaks.
	t.Run("hardlink_backup0_discarded", func(t *testing.T) {
		src := newPrimarySource(t)
		dst := filepath.Join(t.TempDir(), "dst")
		copySnapshotDirForRebindTest(t, src, dst)
		origIdxInfo, err := os.Stat(filepath.Join(dst, indexFileName))
		if err != nil {
			t.Fatal(err)
		}
		secondErr := errors.New("second link boom")
		origLink := snapshotRebindLinkFunc
		calls := 0
		snapshotRebindLinkFunc = func(oldname, newname string) error {
			calls++
			// Call 1 = format.json (optional), or index.db; fail backup1 (index.db.primary).
			if filepath.Base(oldname) == primaryIndexFileName {
				return secondErr
			}
			return origLink(oldname, newname)
		}
		t.Cleanup(func() { snapshotRebindLinkFunc = origLink })

		if err := RebindDurableRootSnapshotV1(dst); !errors.Is(err, secondErr) {
			t.Fatalf("expected secondErr, got %v (calls=%d)", err, calls)
		}
		afterIdxInfo, err := os.Stat(filepath.Join(dst, indexFileName))
		if err != nil {
			t.Fatalf("index.db missing after rollback: %v", err)
		}
		if !os.SameFile(origIdxInfo, afterIdxInfo) {
			t.Fatal("expected original index.db inode preserved")
		}
		assertNoLeakedBackup(t, dst)
	})

	// (b) Moved-original backup0: when backup1 fails, backup0 is restored to index.db.
	t.Run("moved_backup0_restored", func(t *testing.T) {
		src := newPrimarySource(t)
		dst := filepath.Join(t.TempDir(), "dst")
		copySnapshotDirForRebindTest(t, src, dst)
		origIdxInfo, err := os.Stat(filepath.Join(dst, indexFileName))
		if err != nil {
			t.Fatal(err)
		}
		secondErr := errors.New("second backup fatal boom")
		origLink := snapshotRebindLinkFunc
		snapshotRebindLinkFunc = func(oldname, newname string) error {
			if filepath.Base(oldname) == primaryIndexFileName {
				return secondErr
			}
			return errors.ErrUnsupported
		}
		t.Cleanup(func() { snapshotRebindLinkFunc = origLink })

		if err := RebindDurableRootSnapshotPrivateStageV1(context.Background(), dst); !errors.Is(err, secondErr) {
			t.Fatalf("expected secondErr, got %v", err)
		}
		afterIdxInfo, err := os.Stat(filepath.Join(dst, indexFileName))
		if err != nil {
			t.Fatalf("index.db missing after moved backup0 restore: %v", err)
		}
		if !os.SameFile(origIdxInfo, afterIdxInfo) {
			t.Fatal("expected moved original index.db inode restored")
		}
		assertNoLeakedBackup(t, dst)
	})
}

func TestRebindDurableRootSnapshotPrivateStageWithBudget_LargeFormatJSON(t *testing.T) {
	source := filepath.Join(t.TempDir(), "source")
	d, err := Open(Options{
		Dir:      source,
		ValueLog: ValueLogOptions{PointerThreshold: 64},
	})
	if err != nil {
		t.Fatalf("Open(source): %v", err)
	}
	want := bytes.Repeat([]byte("budget-fmt-"), 16)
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

	copyDir := filepath.Join(t.TempDir(), "copy")
	copySnapshotDirForRebindTest(t, source, copyDir)

	// Pad format.json with valid trailing JSON whitespace so it exceeds 4 KiB
	// and still parses cleanly via LoadFormatConfig.
	fmtPath := formatConfigPath(copyDir)
	origFmt, err := os.ReadFile(fmtPath)
	if err != nil {
		t.Fatal(err)
	}
	paddedFmt := append(bytes.TrimSpace(origFmt), bytes.Repeat([]byte(" "), 5000)...)
	paddedFmt = append(paddedFmt, '\n')
	if err := os.WriteFile(fmtPath, paddedFmt, 0o600); err != nil {
		t.Fatal(err)
	}
	idxInfo, err := os.Stat(filepath.Join(copyDir, indexFileName))
	if err != nil {
		t.Fatal(err)
	}

	origLink := snapshotRebindLinkFunc
	snapshotRebindLinkFunc = func(string, string) error { return errors.ErrUnsupported }
	t.Cleanup(func() { snapshotRebindLinkFunc = origLink })

	// Budget covers index.db rebind copy + format.json backup copy, NOT the
	// serialized replacement format.json write (actually test backup copy charged
	// first and replacement charged second -> fails cleanly with budgetErr).
	budgetErr := errors.New("rebind budget exceeded")
	maxBytes := idxInfo.Size() + int64(len(paddedFmt)) + 10
	var used int64
	charge := func(n int64) error {
		if n > maxBytes-used {
			return budgetErr
		}
		used += n
		return nil
	}
	err = RebindDurableRootSnapshotPrivateStageWithBudgetV1(context.Background(), copyDir, charge)
	if !errors.Is(err, budgetErr) {
		t.Fatalf("expected budgetErr when format.json backup + rewrite exceed budget, got %v (used=%d max=%d)", err, used, maxBytes)
	}
}
