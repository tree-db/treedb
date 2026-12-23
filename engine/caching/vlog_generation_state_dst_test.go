//go:build !wasm

package caching

import (
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	"github.com/prince776/go-dst-kit/fault"
	"github.com/prince776/go-dst-kit/fault/faults"
)

func cachingStrictPowerLossMix() fault.Mix {
	return fault.Enable("host.power-loss").
		Enable(faults.PowerLossEffects()...).
		Enable(faults.StrictPOSIX()...)
}

func cachingDiskErrorsMix() fault.Mix {
	return fault.Enable(
		"disk.errors.write",
		"disk.errors.fsync",
		"disk.errors.dir-fsync",
		"disk.errors.read",
		"disk.errors.meta",
		"disk.errors.no-space",
		"disk.errors.close",
	)
}

func TestValueLogGenState_DST_PowerLossAndStrictPOSIX(t *testing.T) {
	dsttest.Run(t, dsttest.Options{
		Seeds:         1000,
		Faults:        cachingStrictPowerLossMix(),
		FaultPhase:    3 * time.Second,
		RecoveryPhase: 2 * time.Second,
	}, func(h *dsttest.Harness) {
		genStateAcked := h.Sometimes("genstate acked")
		const dir = "db"
		const statePath = "db/vlog_gen_state.json"

		var (
			mu         sync.Mutex
			states     []valueLogGenerationStateFile
			lastAckIdx = -1
			runs       int
		)

		h.Host("node", func(w *dst.World) {
			mu.Lock()
			runs++
			isRestart := runs > 1
			mu.Unlock()

			if !isRestart {
				if err := w.FS().MkdirAll(dir, 0o700); err != nil {
					return
				}
				if err := cachingSyncDirW(w, "."); err != nil {
					return
				}
				seq := []valueLogGenerationStateFile{
					{RewriteSourceFileIDs: []string{"101"}},
					{RewriteSourceFileIDs: []string{"101", "102"}},
					{}, // empty state triggers Remove + SyncDir
					{RewriteSourceFileIDs: []string{"201"}},
				}
				for _, s := range seq {
					mu.Lock()
					idx := len(states)
					states = append(states, s)
					mu.Unlock()
					if err := saveValueLogGenerationStateWithWorld(w, statePath, s); err != nil {
						return
					}
					mu.Lock()
					lastAckIdx = idx
					mu.Unlock()
					genStateAcked()
					w.Sleep(10 * time.Millisecond)
				}
				return
			}

			got, err := loadValueLogGenerationStateWithWorld(w, statePath)
			if err != nil {
				h.Failf("loadValueLogGenerationState after crash: %v", err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			// Empty state is also allowed before the first acknowledged write.
			if lastAckIdx < 0 && reflect.DeepEqual(got, valueLogGenerationStateFile{}) {
				return
			}
			start := 0
			if lastAckIdx >= 0 {
				start = lastAckIdx
			}
			for _, candidate := range states[start:] {
				if reflect.DeepEqual(got, candidate) {
					return
				}
			}
			h.Failf("recovered vlog gen state is older than lastAckIdx=%d or unknown: got=%+v", lastAckIdx, got)
		})
	})
}

func TestValueLogGenState_DeterministicValidAndMalformedJSON(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "vlog_gen_state.json")
	want := valueLogGenerationStateFile{RewriteSourceFileIDs: []string{"77", "88"}}
	if err := saveValueLogGenerationState(p, want); err != nil {
		t.Fatalf("save valid genstate: %v", err)
	}
	got, err := loadValueLogGenerationState(p)
	if err != nil {
		t.Fatalf("load valid genstate: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("valid genstate mismatch: got=%+v want=%+v", got, want)
	}
	if err := os.WriteFile(p, []byte(`{"rewrite_source_file_ids":[`), 0o600); err != nil {
		t.Fatalf("write malformed genstate: %v", err)
	}
	gotMalformed, err := loadValueLogGenerationState(p)
	if err != nil {
		t.Fatalf("expected malformed genstate to return nil err, got %v", err)
	}
	if !reflect.DeepEqual(gotMalformed, valueLogGenerationStateFile{}) {
		t.Fatalf("expected zero genstate on malformed JSON, got %+v", gotMalformed)
	}
}

func TestValueLogGenState_DST_DiskErrorsAndCorruptTolerance(t *testing.T) {
	dsttest.Run(t, dsttest.Options{
		Seeds:         500,
		Faults:        cachingDiskErrorsMix(),
		FaultPhase:    2 * time.Second,
		RecoveryPhase: 1 * time.Second,
	}, func(h *dsttest.Harness) {
		const dir = "db"
		const statePath = "db/vlog_gen_state.json"
		var (
			mu   sync.Mutex
			runs int
		)
		h.Host("node", func(w *dst.World) {
			mu.Lock()
			runs++
			isRestart := runs > 1
			mu.Unlock()
			if !isRestart {
				if err := w.FS().MkdirAll(dir, 0o700); err != nil {
					return
				}
				_ = saveValueLogGenerationStateWithWorld(w, statePath, valueLogGenerationStateFile{
					RewriteSourceFileIDs: []string{"11", "12"},
				})
				_, _ = loadValueLogGenerationStateWithWorld(w, statePath)
				_ = saveValueLogGenerationStateWithWorld(w, statePath, valueLogGenerationStateFile{})
				return
			}
			// Must never panic on disk errors during recovery.
			_, _ = loadValueLogGenerationStateWithWorld(w, statePath)
		})
	})

	dsttest.Run(t, dsttest.Options{
		Seeds:         500,
		Faults:        fault.Enable("disk.corrupt"),
		FaultPhase:    2 * time.Second,
		RecoveryPhase: 1 * time.Second,
	}, func(h *dsttest.Harness) {
		const dir = "db"
		const statePath = "db/vlog_gen_state.json"
		var (
			mu   sync.Mutex
			runs int
		)
		h.Host("node", func(w *dst.World) {
			mu.Lock()
			runs++
			isRestart := runs > 1
			mu.Unlock()
			if !isRestart {
				if err := w.FS().MkdirAll(dir, 0o700); err != nil {
					return
				}
				if err := cachingSyncDirW(w, "."); err != nil {
					return
				}
				if err := saveValueLogGenerationStateWithWorld(w, statePath, valueLogGenerationStateFile{
					RewriteSourceFileIDs: []string{"77"},
				}); err != nil {
					return
				}
				for i := 0; i < 4; i++ {
					if _, err := loadValueLogGenerationStateWithWorld(w, statePath); err != nil {
						h.Failf("corrupt genstate should tolerate torn JSON, got err=%v", err)
						return
					}
					w.Sleep(10 * time.Millisecond)
				}
				return
			}
			if _, err := loadValueLogGenerationStateWithWorld(w, statePath); err != nil {
				h.Failf("recovery genstate should tolerate torn JSON, got err=%v", err)
			}
		})
	})
}
