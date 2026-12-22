package caching

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
)

func TestBeginValueLogWriterFence_BlocksWritersWithoutRotatingLanes(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{
		Dir:                        dir,
		Durability:                 backenddb.DurabilityWALOffRelaxed,
		IndexOuterLeavesInValueLog: true,
	})
	if err != nil {
		t.Fatalf("backend open: %v", err)
	}
	db, err := Open(dir, backend, Options{
		AllowUnsafe:                              true,
		DisableWAL:                               true,
		RelaxedSync:                              true,
		MemtableMode:                             "btree",
		JournalLanes:                             4,
		IndexOuterLeavesInValueLog:               true,
		ValueLogPointerThreshold:                 128,
		ValueLogGenerationPolicy:                 uint8(backenddb.ValueLogGenerationHotWarmCold),
		ValueLogGenerationHotSegmentTargetBytes:  8 << 20,
		ValueLogGenerationLeafSegmentTargetBytes: 8 << 20,
	})
	if err != nil {
		_ = backend.Close()
		t.Fatalf("caching open: %v", err)
	}
	defer func() { _ = db.Close() }()

	// Populate multiple keys so value-l0 and leaf_vlog lanes hold non-empty tiny segments.
	val := bytes.Repeat([]byte("writer-fence-payload/"), 16)
	for i := 0; i < 64; i++ {
		if err := db.Set([]byte(fmt.Sprintf("k-%04d", i)), val); err != nil {
			t.Fatalf("Set: %v", err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	type laneState struct {
		seq  int
		path string
	}
	snapshot := func() (map[string]laneState, int) {
		out := make(map[string]laneState)
		nonEmpty := 0
		record := func(prefix string, idx int, l *lane) {
			if l == nil {
				return
			}
			l.vlogMu.Lock()
			st := laneState{seq: l.vlogSeq, path: l.vlogPath}
			if l.vlogPath != "" && (l.vlog == nil || l.vlog.Size() > 0 || l.vlogLiveBytes.Load() > 0) {
				nonEmpty++
			}
			l.vlogMu.Unlock()
			out[fmt.Sprintf("%s-%d", prefix, idx)] = st
		}
		for i := range db.lanes {
			record("data", i, &db.lanes[i])
		}
		for i, l := range db.nativeRootValueLogAppendAuxLanesSnapshot() {
			record("aux", i, l)
		}
		for i, l := range db.leafLogAppendLanesSnapshot() {
			record("leaf", i, l)
		}
		return out, nonEmpty
	}

	before, nonEmpty := snapshot()
	if nonEmpty == 0 {
		t.Fatalf("expected non-empty value/leaf lanes before writer fence")
	}

	unlock, err := db.BeginValueLogWriterFence(context.Background())
	if err != nil {
		t.Fatalf("BeginValueLogWriterFence: %v", err)
	}

	// Concurrent writer-fence acquisition must respect context cancellation while writeMu is held.
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	if unlock2, err := db.BeginValueLogWriterFence(ctx); !errors.Is(err, context.DeadlineExceeded) {
		if unlock2 != nil {
			unlock2()
		}
		unlock()
		t.Fatalf("nested BeginValueLogWriterFence err=%v, want context.DeadlineExceeded", err)
	}

	unlock()

	after, _ := snapshot()
	for k, want := range before {
		if got := after[k]; got != want {
			t.Fatalf("lane %s rotated by BeginValueLogWriterFence: before=%+v after=%+v", k, want, got)
		}
	}
}
