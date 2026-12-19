//go:build treedb_test

package releasequalification

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/engine/mvcc"
	"treedb.dev/internal/durabilitycut"
)

func openPrimary(t *testing.T, dir string) *treedb.DB {
	t.Helper()
	options := treedb.OptionsFor(treedb.ProfileNoWALFast, dir)
	options.IndexPrimaryDirectory = true
	options.BackgroundCheckpointInterval = -1
	options.BackgroundCheckpointIdleDuration = -1
	options.BackgroundIndexVacuumInterval = -1
	options.MaxWALBytes = -1
	database, err := treedb.Open(options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := database.Close(); err != nil {
			t.Error(err)
		}
	})
	return database
}

func commitVersion(t *testing.T, store *mvcc.Store, key, value string, version uint64) {
	t.Helper()
	if err := store.CommitAt(version, []mvcc.Mutation{
		{Key: []byte(key), Value: []byte(value)},
	}, mvcc.CommitDurable); err != nil {
		t.Fatal(err)
	}
}

func checkVersion(t *testing.T, store *mvcc.Store, key, want string, ts uint64) {
	t.Helper()
	got, err := store.GetAt([]byte(key), ts)
	if err != nil || got.Timestamp != ts || string(got.Value) != want {
		t.Errorf("read %q at %d = %+v, %v; want %q", key, ts, got, err, want)
	}
}

func TestPrimaryMVCCProcessKill(t *testing.T) {
	const childDir = "TREEDB_RELEASE_PRIMARY_KILL_DIR"
	const ready = "durable PRIMARY acknowledged"
	if dir := os.Getenv(childDir); dir != "" {
		database := openPrimary(t, dir)
		store := mvcc.New(database)
		commitVersion(t, store, "key", "original", 1)
		var primaryFences atomic.Int64
		stop := sync.OnceFunc(durabilitycut.Install(func(event durabilitycut.Event) error {
			if event.Point == durabilitycut.AfterIndexDataSync && filepath.Base(event.Path) == "index.db.primary" {
				primaryFences.Add(1)
			}
			return nil
		}))
		defer stop()
		commitVersion(t, store, "key", "acknowledged", 2)
		stop()
		if primaryFences.Load() == 0 {
			t.Fatal("no physical PRIMARY fence before acknowledgement")
		}
		fmt.Println(ready)
		// The parent must kill this child before it can close the database.
		time.Sleep(time.Hour)
		t.Fatal("parent did not kill PRIMARY owner")
	}

	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestPrimaryMVCCProcessKill$")
	cmd.Env = append(os.Environ(), childDir+"="+dir)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	scanner := bufio.NewScanner(stdout)
	acknowledged := false
	for scanner.Scan() {
		if scanner.Text() == ready {
			acknowledged = true
			break
		}
		t.Logf("child: %s", scanner.Text())
	}
	killErr := cmd.Process.Kill()
	waitErr := cmd.Wait()
	status, ok := cmd.ProcessState.Sys().(syscall.WaitStatus)
	if !acknowledged || ctx.Err() != nil || killErr != nil || !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("PRIMARY child acknowledgement=%v, scan=%v, kill=%v, wait=%v, timeout=%v",
			acknowledged, scanner.Err(), killErr, waitErr, ctx.Err())
	}
	database := openPrimary(t, dir)
	store := mvcc.New(database)
	checkVersion(t, store, "key", "original", 1)
	checkVersion(t, store, "key", "acknowledged", 2)
	commitVersion(t, store, "key", "successor", 3)
	checkVersion(t, store, "key", "successor", 3)
}

func TestPrimaryMVCCConcurrentStress(t *testing.T) {
	database := openPrimary(t, t.TempDir())
	store := mvcc.New(database)
	commitVersion(t, store, "key", "historical", 1)
	commitVersion(t, store, "key", "current-0", 2)
	var primaryFences atomic.Int64
	stop := sync.OnceFunc(durabilitycut.Install(func(event durabilitycut.Event) error {
		if event.Point == durabilitycut.AfterIndexDataSync && filepath.Base(event.Path) == "index.db.primary" {
			primaryFences.Add(1)
		}
		return nil
	}))
	defer stop()

	const rounds, workers = 32, 4
	var readers sync.WaitGroup
	done := make(chan struct{})
	ready := make(chan struct{}, workers)
	intermediate := make(chan struct{}, workers)
	for range workers {
		readers.Go(func() {
			started, observed := false, false
			for {
				select {
				case <-done:
					return
				default:
				}
				checkVersion(t, store, "key", "historical", 1)
				got, err := store.GetAt([]byte("key"), 2)
				var update int
				n, scanErr := fmt.Sscanf(string(got.Value), "current-%d", &update)
				if err != nil || got.Timestamp != 2 || scanErr != nil || n != 1 || update < 0 || update > rounds ||
					string(got.Value) != fmt.Sprintf("current-%d", update) {
					t.Errorf("invalid current read: %+v, %v", got, err)
					return
				}
				if !started {
					started = true
					ready <- struct{}{}
				}
				if !observed && update > 0 && update < rounds {
					observed = true
					intermediate <- struct{}{}
				}
			}
		})
	}
	finish := sync.OnceFunc(func() {
		close(done)
		readers.Wait()
	})
	defer finish()
	await := func(ch <-chan struct{}, phase string) {
		t.Helper()
		timer := time.NewTimer(30 * time.Second)
		defer timer.Stop()
		for i := range workers {
			select {
			case <-ch:
			case <-timer.C:
				t.Fatalf("%s: only %d of %d readers reported", phase, i, workers)
			}
		}
	}
	await(ready, "initial version")
	for i := 1; i <= rounds; i++ {
		commitVersion(t, store, "key", fmt.Sprintf("current-%d", i), 2)
		if i == 1 {
			await(intermediate, "intermediate replacement")
		}
	}
	finish()
	stop()
	if primaryFences.Load() == 0 {
		t.Fatal("concurrent stress did not publish to PRIMARY")
	}
	checkVersion(t, store, "key", "current-32", 2)
}
