package kv

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"treedb.dev/internal/durabilitycut"
)

// TestValueLogChurn is an opt-in physical lifecycle probe. Count transient
// namespace changes as well as retained files: GC can hide repeated rotation.
func TestValueLogChurn(t *testing.T) {
	raw := os.Getenv("TREEDB_CHURN_SEED")
	if raw == "" {
		t.Skip("set TREEDB_CHURN_SEED to run the physical churn probe")
	}
	seed, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	for _, reopen := range []bool{false, true} {
		t.Run(fmt.Sprintf("reopen=%t", reopen), func(t *testing.T) {
			dir := t.TempDir()
			opts := OptionsForSemantic(ProfileNoWALFast, dir)
			rng := rand.New(rand.NewSource(seed))
			var db *DB
			check := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			open := func() {
				if db == nil {
					var err error
					db, err = Open(opts)
					check(err)
				}
			}
			closeDB := func() {
				if db != nil {
					err := db.Close()
					db = nil
					check(err)
				}
			}
			defer closeDB()
			var mu sync.Mutex
			var events []string
			restore := durabilitycut.Install(func(e durabilitycut.Event) error {
				if e.Namespace == "" {
					return nil
				}
				p := e.NewPath
				if p == "" {
					p = e.OldPath
				}
				if filepath.Ext(p) == ".log" && filepath.Dir(filepath.Dir(p)) == dir {
					mu.Lock()
					events = append(events, fmt.Sprintf("%s:%s/%s", e.Namespace, filepath.Base(filepath.Dir(p)), filepath.Base(p)))
					mu.Unlock()
				}
				return nil
			})
			defer restore()

			previous := map[string]os.FileInfo{}
			record := func(stage string) {
				next := map[string]os.FileInfo{}
				for _, sub := range []string{"value_vlog", "leaf_vlog"} {
					entries, err := os.ReadDir(filepath.Join(dir, sub))
					if err != nil && !os.IsNotExist(err) {
						t.Fatal(err)
					}
					var files []string
					for _, entry := range entries {
						if filepath.Ext(entry.Name()) == ".log" {
							files = append(files, filepath.Join(dir, sub, entry.Name()))
						}
					}
					var size int64
					var created, replaced, deleted, small int
					for _, p := range files {
						fi, err := os.Stat(p)
						check(err)
						next[p] = fi
						if old, ok := previous[p]; !ok {
							created++
						} else if !os.SameFile(old, fi) {
							replaced++
						}
						size += fi.Size()
						if fi.Size() < 1<<20 {
							small++
						}
					}
					for p := range previous {
						if filepath.Dir(p) == filepath.Join(dir, sub) {
							if _, ok := next[p]; !ok {
								deleted++
							}
						}
					}
					t.Logf("%s %s count=%d tiny=%d bytes=%d created=%d replaced=%d deleted=%d", stage, sub, len(files), small, size, created, replaced, deleted)
				}
				previous = next
				mu.Lock()
				batch := events
				events = nil
				mu.Unlock()
				if len(batch) > 0 {
					t.Logf("%s events=%v", stage, batch)
				}
			}
			want := map[int][]byte{}
			key := func(i int) []byte { return []byte(fmt.Sprintf("file-%06d", i)) }
			verify := func() {
				open()
				for i := 0; i < 100; i++ {
					got, err := db.Get(key(i))
					check(err)
					if !bytes.Equal(got, want[i]) {
						t.Fatalf("key %d differs after reopen", i)
					}
				}
			}
			write := func(i int) {
				v := make([]byte, 8192)
				_, err := rng.Read(v)
				check(err)
				check(db.SetSync(key(i), v))
				want[i] = v
			}
			for _, stage := range []string{"append", "idle", "unchanged", "replace", "delete", "compact", "rewrite"} {
				var a, b runtime.MemStats
				runtime.ReadMemStats(&a)
				start := time.Now()
				switch stage {
				case "compact":
					open()
					_, err := db.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageFull})
					check(err)
				case "rewrite":
					closeDB()
					stats, err := ValueLogRewriteOffline(Options{Dir: dir})
					check(err)
					t.Logf("offline before=%d after=%d records=%d bytes_before=%d bytes_after=%d", stats.SegmentsBefore, stats.SegmentsAfter, stats.RecordsCopied, stats.BytesBefore, stats.BytesAfter)
				default:
					for i := 0; i < 100; i++ {
						open()
						switch stage {
						case "append", "replace":
							write(i)
						case "delete":
							if i%2 == 0 {
								check(db.DeleteSync(key(i)))
								delete(want, i)
							}
						}
						if stage != "idle" {
							check(db.Checkpoint())
						}
						if reopen {
							closeDB()
						}
						if i == 33 || i == 99 {
							record(fmt.Sprintf("%s-%d", stage, i+1))
						}
					}
				}
				closeDB()
				runtime.ReadMemStats(&b)
				t.Logf("%s seed=%d elapsed=%s alloc_bytes=%d", stage, seed, time.Since(start), b.TotalAlloc-a.TotalAlloc)
				t.Logf("%s live payload=%d", stage, len(want)*8192)
				if files, err := os.ReadDir("/proc/self/fd"); err == nil {
					t.Logf("%s open_fds=%d", stage, len(files))
				}
				if status, err := os.ReadFile("/proc/self/status"); err == nil {
					for _, line := range strings.Split(string(status), "\n") {
						if strings.HasPrefix(line, "VmRSS:") || strings.HasPrefix(line, "VmHWM:") {
							t.Logf("%s %s", stage, line)
						}
					}
				}
				record(stage + "-closed")
				verify()
				closeDB()
				record(stage + "-verified")
			}
		})
	}
}
