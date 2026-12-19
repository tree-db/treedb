//go:build linux || darwin

package kv

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/durabilitycut"
)

func TestValueLogWriterHandoff(t *testing.T) {
	for _, mode := range []string{"same", "missing", "linked", "rebound", "durable"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			opts := OptionsForSemantic(ProfileNoWALFast, dir)
			if mode == "durable" {
				opts = OptionsForSemantic(ProfileCommandWALDurable, dir)
			}
			check := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			write := func(i int) {
				db, err := Open(opts)
				check(err)
				defer func() { check(db.Close()) }()
				check(db.SetSync([]byte{byte(i)}, makePlanDebtPayload(i, 0)))
				check(db.Checkpoint())
				for j := 0; j <= i; j++ {
					got, err := db.Get([]byte{byte(j)})
					check(err)
					if !bytes.Equal(got, makePlanDebtPayload(j, 0)) {
						t.Fatalf("bad key %d", j)
					}
				}
			}
			write(0)
			paths, err := filepath.Glob(filepath.Join(dir, "value_vlog", "*.log"))
			check(err)
			if len(paths) != 1 {
				t.Fatalf("initial files %v", paths)
			}
			p := paths[0]
			switch mode {
			case "missing":
				check(os.Remove(filepath.Join(dir, "vlog_rid_watermark.json")))
			case "linked":
				check(os.Link(p, filepath.Join(dir, "shared")))
			case "rebound":
				data, err := os.ReadFile(p)
				check(err)
				check(os.Rename(p, filepath.Join(dir, "saved")))
				check(os.WriteFile(p, data, 0600))
				// A copied snapshot requires both durable roots to be rebound before Open.
				// Rebinding must not make the previous inode's writer hint usable.
				check(backenddb.RebindDurableRootSnapshotV1(dir))
			}
			write(1)
			n, _ := countValueVLogFilesAndBytes(t, dir)
			if (n == 1) != (mode == "same") {
				t.Fatalf("unexpected value files %d", n)
			}
		})
	}
}

// Terminate without defers at each boundary. A surviving previously committed
// prefix must remain readable even when the new write never reached its root.
func TestValueLogHandoffCrash(t *testing.T) {
	const exit = 73
	check := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	open := func(t *testing.T, dir string) *DB {
		db, err := Open(OptionsForSemantic(ProfileNoWALFast, dir))
		check(t, err)
		return db
	}
	if dir := os.Getenv("TREEDB_HANDOFF_CHILD"); dir != "" {
		db := open(t, dir)
		cut := os.Getenv("TREEDB_HANDOFF_CUT")
		if cut == "open" {
			os.Exit(exit)
		}
		defer durabilitycut.Install(func(event durabilitycut.Event) error {
			if string(event.Point) != cut {
				return nil
			}
			for _, path := range event.Paths {
				if filepath.Base(filepath.Dir(path)) == "value_vlog" {
					os.Exit(exit)
				}
			}
			if event.Resource == durabilitycut.ResourceValueLog {
				os.Exit(exit)
			}
			return nil
		})()
		check(t, db.SetSync([]byte("tail"), makePlanDebtPayload(3, 1)))
		check(t, db.Checkpoint())
		t.Fatal("cut not reached")
	}
	for _, cut := range []string{"open", string(durabilitycut.BeforeDependencyFileSync), string(durabilitycut.AfterDependencyFileSync)} {
		t.Run(cut, func(t *testing.T) {
			dir := t.TempDir()
			db := open(t, dir)
			for i := 0; i < 2; i++ {
				check(t, db.SetSync([]byte{byte(i)}, makePlanDebtPayload(i, 1)))
				check(t, db.Checkpoint())
			}
			check(t, db.Close())
			cmd := exec.Command(os.Args[0], "-test.run=^TestValueLogHandoffCrash$")
			cmd.Env = append(os.Environ(), "TREEDB_HANDOFF_CHILD="+dir, "TREEDB_HANDOFF_CUT="+cut)
			out, err := cmd.CombinedOutput()
			if ex, ok := err.(*exec.ExitError); !ok || ex.ExitCode() != exit {
				t.Fatalf("cut %s: %v %s", cut, err, out)
			}
			for pass := 0; pass < 2; pass++ {
				db = open(t, dir)
				for i := 0; i < 2; i++ {
					v, err := db.Get([]byte{byte(i)})
					check(t, err)
					if !bytes.Equal(v, makePlanDebtPayload(i, 1)) {
						t.Fatalf("lost key %d", i)
					}
				}
				v, err := db.Get([]byte("tail"))
				check(t, err)
				if v != nil && !bytes.Equal(v, makePlanDebtPayload(3, 1)) {
					t.Fatal("partial record")
				}
				check(t, db.Close())
			}
		})
	}
}

func TestValueLogHandoffSnapshotWithGC(t *testing.T) {
	opts := OptionsForSemantic(ProfileNoWALFast, t.TempDir())
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	db, err := Open(opts)
	check(err)
	k := []byte("shared")
	old := makePlanDebtPayload(1, 7)
	check(db.SetSync(k, old))
	check(db.Checkpoint())
	check(db.Close())
	db, err = Open(opts)
	check(err)
	defer func() { check(db.Close()) }()
	snap := db.AcquireSnapshot()
	defer func() { check(snap.Close()) }()
	done := make(chan error, 1)
	go func() {
		for i := 0; i < 64; i++ {
			got, err := snap.Get(k)
			if err != nil {
				done <- err
				return
			}
			if !bytes.Equal(got, old) {
				done <- errors.New("snapshot prefix changed")
				return
			}
		}
		done <- nil
	}()
	newest := makePlanDebtPayload(2, 7)
	check(db.SetSync(k, newest))
	check(db.Checkpoint())
	check(<-done)
	_, err = db.ValueLogGC(context.Background(), ValueLogGCOptions{Mode: ValueLogGCModeOnline})
	check(err)
	got, err := snap.Get(k)
	check(err)
	if !bytes.Equal(got, old) {
		t.Fatal("lost snapshot after GC")
	}
	got, err = db.Get(k)
	check(err)
	if !bytes.Equal(got, newest) {
		t.Fatal("lost current value after GC")
	}
}
