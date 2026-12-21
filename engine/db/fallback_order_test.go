package db

import (
	"runtime"
	"testing"

	"treedb.dev/internal/commitlog"
)

func TestCompactStorageFallbackOrder(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unavailable")
	}
	dir := t.TempDir()
	enableCommandWALFormat(t, dir)
	db, err := Open(Options{Dir: dir, CommandWAL: true, DisableBackgroundPrune: true, ChunkSize: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	put := func(i byte) {
		if err := db.SetSync([]byte("key"), []byte{i}); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 16 {
		put(byte(i))
	}
	attempts := 0
	var want uint64
	db.compactStorageBeforePhase = func(name string) {
		if name != "checkpoint-after-index-vacuum" {
			return
		}
		put(17)
		put(18)
		// Force a real intervening publication after sampling and before
		// writeMu. Borrow the refresh's teardown/raw guard in this hook.
		db.testCommandWALAfterBuilderAcquireHook = func() {
			attempts++
			db.testCommandWALAfterBuilderAcquireHook = nil
			payload, err := commitlog.EncodeRawKVBatchPayload(nil)
			if err != nil {
				t.Fatal(err)
			}
			intent, err := db.NewCommandWALIntent(commitlog.CommandKindRawKVBatch, commitlog.CommandScopeRawKV, commitlog.PayloadFormatRawKVBatchV1, payload)
			if err != nil {
				t.Fatal(err)
			}
			want, err = db.AppendStagedCommandWALIntent(intent, true)
			if err != nil {
				t.Fatal(err)
			}
			if err := db.PublishStagedCommandWALNoop(intent, true); err != nil {
				t.Fatal(err)
			}
			db.testCommandWALAfterBuilderAcquireHook = func() { attempts++ }
		}
	}
	db.compactStorageAfterPhase = func(name string) {
		if name != "checkpoint-after-index-vacuum" {
			return
		}
		db.testCommandWALAfterBuilderAcquireHook = nil
		db.durablePublishMu.Lock()
		defer db.durablePublishMu.Unlock()
		a, b := db.durableRoot.slotRecord[0], db.durableRoot.slotRecord[1]
		t.Logf("attempts=%d slots=%d/%d want=%d", attempts, a.AppliedCommandLSN, b.AppliedCommandLSN, want)
		if a.AppliedCommandLSN != want || b.AppliedCommandLSN != want || !db.commandWALCheckpointRootsEqualLocked(a, b) {
			t.Error("fallback mismatch")
		}
	}
	_, err = db.CompactStorage(t.Context(), CompactStorageOptions{})
	db.testCommandWALAfterBuilderAcquireHook = nil
	if err != nil || attempts != 2 {
		t.Fatalf("attempts=%d wantLSN=%d err=%v", attempts, want, err)
	}
}
