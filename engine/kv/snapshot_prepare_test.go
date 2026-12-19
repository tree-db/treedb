package kv

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
)

func preparedFixture(t *testing.T, profile Profile, n int) string {
	t.Helper()
	dir := t.TempDir()
	for i := 0; i < n; i++ {
		if i > 0 {
			if err := os.Remove(filepath.Join(dir, "vlog_rid_watermark.json")); err != nil && !os.IsNotExist(err) {
				t.Fatal(err)
			}
		}
		d, err := Open(OptionsForSemantic(profile, dir))
		if err != nil {
			t.Fatal(err)
		}
		if err := errors.Join(d.SetSync([]byte{byte(i)}, makePlanDebtPayload(i, 0)), d.Checkpoint(), d.Close()); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func TestPrepareSnapshot(t *testing.T) {
	dir := preparedFixture(t, ProfileNoWALFast, 4)
	ctx := context.Background()
	opts := OptionsForSemantic(ProfileNoWALFast, dir)
	if _, err := PrepareSnapshot(ctx, dir, SnapshotPolicy{SegmentTargetBytes: -1}); err == nil {
		t.Fatal("accepted negative target")
	}
	small, err := PrepareSnapshot(ctx, dir, SnapshotPolicy{SegmentTargetBytes: 1})
	if err != nil || small.NeedsRewrite || small.Rewritten {
		t.Fatalf("already full at small target %+v err=%v", small, err)
	}
	check, err := PrepareSnapshot(ctx, dir, SnapshotPolicy{VerifyOnly: true})
	if err != nil || !check.NeedsRewrite || check.Rewritten || check.Before != check.After {
		t.Fatalf("verify fragmented input %+v err=%v", check, err)
	}
	staged := false
	result, err := PrepareSnapshot(ctx, dir, SnapshotPolicy{Stage: func(ctx context.Context, s SnapshotPreparation) error {
		staged = true
		if !s.NeedsRewrite || !s.Rewritten || s.Before.ValueFiles < 4 || s.After.ValueFiles != 1 {
			t.Fatalf("layout %+v -> %+v", s.Before, s.After)
		}
		if d, e := Open(opts); e == nil {
			d.Close()
			t.Fatal("writer admitted while staging")
		}
		return nil
	}})
	if err != nil || !staged {
		t.Fatalf("stage=%v err=%v", staged, err)
	}
	paths, err := filepath.Glob(filepath.Join(dir, "value_vlog", "*.log"))
	if err != nil || len(paths) != 1 {
		t.Fatalf("files=%v err=%v", paths, err)
	}
	before, err := os.Stat(paths[0])
	if err != nil {
		t.Fatal(err)
	}
	failed := errors.New("staging failed")
	if _, err := PrepareSnapshot(ctx, dir, SnapshotPolicy{Stage: func(context.Context, SnapshotPreparation) error { return failed }}); !errors.Is(err, failed) {
		t.Fatal(err)
	}
	again, err := PrepareSnapshot(ctx, dir, SnapshotPolicy{})
	if err != nil || again.NeedsRewrite || again.Rewritten || again.SkipReason == "" || again.After != result.After {
		t.Fatalf("retry %+v err=%v", again, err)
	}
	after, err := os.Stat(paths[0])
	if err != nil || !os.SameFile(before, after) || !before.ModTime().Equal(after.ModTime()) {
		t.Fatal("unchanged segment replaced")
	}
	d, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	for i := 0; i < 4; i++ {
		v, err := d.Get([]byte{byte(i)})
		if err != nil || !bytes.Equal(v, makePlanDebtPayload(i, 0)) {
			t.Fatalf("key %d: %v", i, err)
		}
	}
	if _, err := PrepareSnapshot(ctx, dir, SnapshotPolicy{}); err == nil {
		t.Fatal("accepted open store")
	}
}

func TestPrepareSnapshotPreflight(t *testing.T) {
	ctx := context.Background()
	reject := func(t *testing.T, ctx context.Context, dir string) {
		t.Helper()
		if _, err := PrepareSnapshot(ctx, dir, SnapshotPolicy{Stage: func(context.Context, SnapshotPreparation) error { t.Fatal("staged invalid input"); return nil }}); err == nil {
			t.Fatal("accepted invalid input")
		}
	}
	reject(t, ctx, t.TempDir())
	dir := preparedFixture(t, ProfileCommandWALDurable, 1)
	reject(t, ctx, dir)
	result, err := PrepareSnapshot(ctx, dir, SnapshotPolicy{VerifyOnly: true})
	if err != nil || result.Rewritten || result.SkipReason == "" {
		t.Fatalf("verify-only: %+v %v", result, err)
	}
	for _, mode := range []string{"cancel", "swap", "wal", "corrupt"} {
		t.Run(mode, func(t *testing.T) {
			dir := preparedFixture(t, ProfileNoWALFast, 2)
			path := filepath.Join(dir, "index.db.new")
			switch mode {
			case "cancel":
				c, cancel := context.WithCancel(ctx)
				cancel()
				reject(t, c, dir)
				return
			case "wal":
				path = filepath.Join(backenddb.WALDirPath(dir), "commit-l0-000001.log")
			case "corrupt":
				files, _ := filepath.Glob(filepath.Join(dir, "value_vlog", "*.log"))
				path = files[0]
			}
			if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, []byte("broken"), 0644); err != nil {
				t.Fatal(err)
			}
			reject(t, ctx, dir)
			b, err := os.ReadFile(path)
			if err != nil || string(b) != "broken" {
				t.Fatal("unexpected recovery")
			}
		})
	}
}

func TestPrepareSnapshotCollections(t *testing.T) {
	dir := preparedFixture(t, ProfileNoWALFast, 3)
	opts := OptionsForSemantic(ProfileNoWALFast, dir)
	open := func() (*DB, *collections.CollectionManager) {
		d, err := Open(opts)
		if err != nil {
			t.Fatal(err)
		}
		backend, err := d.NativeSemanticBackend()
		if err != nil {
			d.Close()
			t.Fatal(err)
		}
		return d, collections.NewCollectionManager(backend)
	}
	d, m := open()
	if _, err := m.CreateCollection(&collections.CollectionMeta{Name: "rows"}); err != nil {
		t.Fatal(err)
	}
	c, err := m.OpenCollection("rows")
	if err != nil {
		t.Fatal(err)
	}
	key, val := []byte("a"), []byte(`{"n":1234}`)
	if _, err := c.InsertBatch([][]byte{key}, [][]byte{val}); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(m.Close(), d.Checkpoint(), d.Close()); err != nil {
		t.Fatal(err)
	}
	result, err := PrepareSnapshot(context.Background(), dir, SnapshotPolicy{})
	if err != nil || !result.Rewritten {
		t.Fatalf("collections: rewritten=%v err=%v", result.Rewritten, err)
	}
	d, m = open()
	defer d.Close()
	defer m.Close()
	c, err = m.OpenCollection("rows")
	if err != nil {
		t.Fatal(err)
	}
	got, err := c.Get(key)
	if err != nil || !bytes.Equal(got, val) {
		t.Fatalf("collection get=%q err=%v", got, err)
	}
}

func TestPrepareSnapshotBorrowedSource(t *testing.T) {
	dir := preparedFixture(t, ProfileNoWALFast, 2)
	ctx := context.Background()
	lock := filepath.Join(dir, "LOCK")
	if err := os.WriteFile(lock, []byte("original"), 0600); err != nil {
		t.Fatal(err)
	}
	policy := SnapshotPolicy{ReadOnlySource: true}
	if _, err := PrepareSnapshot(ctx, dir, policy); err == nil {
		t.Fatal("accepted mutating policy")
	}
	policy.VerifyOnly = true
	staged := false
	policy.Stage = func(context.Context, SnapshotPreparation) error {
		staged = true
		if d, err := Open(OptionsForSemantic(ProfileNoWALFast, dir)); err == nil {
			d.Close()
			t.Fatal("writer admitted while copying")
		}
		return nil
	}
	if s, err := PrepareSnapshot(ctx, dir, policy); err != nil || !s.NeedsRewrite || s.Rewritten || !staged {
		t.Fatalf("%+v %v", s, err)
	}
	if b, err := os.ReadFile(lock); err != nil || string(b) != "original" {
		t.Fatalf("lock changed %q %v", b, err)
	}
	if err := os.Remove(lock); err != nil {
		t.Fatal(err)
	}
	staged = false
	if _, err := PrepareSnapshot(ctx, dir, policy); !os.IsNotExist(err) || staged {
		t.Fatalf("missing lock %v", err)
	}
	if _, err := os.Stat(lock); !os.IsNotExist(err) {
		t.Fatalf("created lock %v", err)
	}
}

func TestPrepareSnapshotCorruptCollectionValue(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(OptionsForSemantic(ProfileNoWALFast, dir))
	if err != nil {
		t.Fatal(err)
	}
	backend, err := d.NativeSemanticBackend()
	if err != nil {
		t.Fatal(err)
	}
	m := collections.NewCollectionManager(backend)
	if _, err := m.CreateCollection(&collections.CollectionMeta{Name: "rows"}); err != nil {
		t.Fatal(err)
	}
	c, err := m.OpenCollection("rows")
	if err != nil {
		t.Fatal(err)
	}
	val := bytes.Join([][]byte{[]byte(`{"text":"`), bytes.Repeat([]byte("abc"), 8192), []byte(`"}`)}, nil)
	if _, err := c.InsertBatch([][]byte{[]byte("a")}, [][]byte{val}); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(m.Close(), d.Checkpoint(), d.Close()); err != nil {
		t.Fatal(err)
	}
	paths, err := filepath.Glob(filepath.Join(dir, "value_vlog", "*.log"))
	if err != nil || len(paths) != 1 {
		t.Fatalf("value logs %v: %v", paths, err)
	}
	data, err := os.ReadFile(paths[0])
	if err != nil || len(data) == 0 {
		t.Fatalf("value log: %v", err)
	}
	data[len(data)-1] ^= 1
	if err := os.WriteFile(paths[0], data, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := PrepareSnapshot(context.Background(), dir, SnapshotPolicy{Stage: func(context.Context, SnapshotPreparation) error {
		t.Fatal("staged corrupt collection")
		return nil
	}}); err == nil {
		t.Fatal("accepted corrupt collection")
	}
}

func TestPrepareSnapshotRejectsCorruptLeafOnRepeat(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(OptionsForSemantic(ProfileNoWALFast, dir))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4096; i++ {
		key := []byte{byte(i >> 8), byte(i)}
		if err := d.Set(key, bytes.Repeat(key, 32)); err != nil {
			t.Fatal(err)
		}
	}
	if err := errors.Join(d.Checkpoint(), d.Close()); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := PrepareSnapshot(ctx, dir, SnapshotPolicy{}); err != nil {
		t.Fatal(err)
	}
	paths, err := filepath.Glob(filepath.Join(dir, "leaf_vlog", "*.log"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("leaf logs %v: %v", paths, err)
	}
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if len(data) == 0 {
			continue
		}
		data[0] ^= 1
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := PrepareSnapshot(ctx, dir, SnapshotPolicy{Stage: func(context.Context, SnapshotPreparation) error {
		t.Fatal("staged snapshot after leaf corruption")
		return nil
	}}); err == nil {
		t.Fatal("accepted changed leaf log")
	}
}
