package caching

import (
	"bytes"
	"fmt"
	"strconv"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/valuelog"
)

func TestParseNativeRootValueLogAppendLanesOverride(t *testing.T) {
	tests := []struct {
		raw  string
		want int
	}{
		{"", 0},
		{"   ", 0},
		{"0", 0},
		{"-1", 0},
		{"-16", 0},
		{"abc", 0},
		{"4x", 0},
		{"1", 1},
		{"2", 2},
		{"4", 4},
		{" 8 ", 8},
		{"16", 16},
		{"17", maxNativeRootValueLogAppendLanes},
		{"64", maxNativeRootValueLogAppendLanes},
		{"9999", maxNativeRootValueLogAppendLanes},
	}
	for _, tc := range tests {
		if got := parseNativeRootValueLogAppendLanesOverride(tc.raw); got != tc.want {
			t.Fatalf("parseNativeRootValueLogAppendLanesOverride(%q)=%d want %d", tc.raw, got, tc.want)
		}
	}
}

func TestOpenNativeRootValueLogAppendLanesOverrideAndCaching(t *testing.T) {
	defaultWidth := func(db *DB) int {
		return nativeRootValueLogAppendWidth(db.journalLanesPhysicalCores, db.journalLanesGOMAXPROCS)
	}

	cases := []struct {
		name       string
		envVal     string
		useDefault bool
		wantWidth  int
	}{
		{name: "unset", envVal: "", useDefault: true},
		{name: "zero", envVal: "0", useDefault: true},
		{name: "invalid", envVal: "bogus", useDefault: true},
		{name: "one", envVal: "1", wantWidth: 1},
		{name: "four", envVal: "4", wantWidth: 4},
		{name: "eight", envVal: "8", wantWidth: 8},
		{name: "sixteen", envVal: "16", wantWidth: 16},
		{name: "oversized_clamped", envVal: "64", wantWidth: maxNativeRootValueLogAppendLanes},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(envVlogAppendLanes, tc.envVal)
			dir := t.TempDir()
			backend, err := backenddb.Open(backenddb.Options{
				Dir:        dir,
				Durability: backenddb.DurabilityDurable,
			})
			if err != nil {
				t.Fatalf("backend Open: %v", err)
			}
			defer func() { _ = backend.Close() }()

			db, err := Open(dir, backend, Options{
				JournalLanes:             3,
				ValueLogGenerationPolicy: uint8(backenddb.ValueLogGenerationHotWarmCold),
			})
			if err != nil {
				t.Fatalf("cache Open: %v", err)
			}
			defer func() { _ = db.Close() }()

			want := tc.wantWidth
			if tc.useDefault {
				want = defaultWidth(db)
			}
			lanes := db.nativeRootValueLogAppendLanesSnapshot()
			if len(lanes) != want {
				t.Fatalf("TREEDB_VLOG_APPEND_LANES=%q -> len(nativeRootValueLogAppendLanes)=%d want %d", tc.envVal, len(lanes), want)
			}
			if got := db.Stats()["treedb.cache.native_root_vlog_append.writers"]; got != strconv.Itoa(want) {
				t.Fatalf("stats writers=%q want %q", got, strconv.Itoa(want))
			}

			// Mutating the environment after Open must NOT change the cached override.
			cachedOverride := db.valueLogAppendLanesOverride
			t.Setenv(envVlogAppendLanes, "2")
			if db.valueLogAppendLanesOverride != cachedOverride {
				t.Fatalf("valueLogAppendLanesOverride mutated after Open: got %d want %d", db.valueLogAppendLanesOverride, cachedOverride)
			}
			if got := db.resolveNativeRootValueLogAppendWidth(); got != want {
				t.Fatalf("resolveNativeRootValueLogAppendWidth changed after env mutation: got %d want %d", got, want)
			}
		})
	}
}

func TestOpenValueLogAsyncWritebackEnvWiringBothValueAndLeafVLog(t *testing.T) {
	cases := []struct {
		name         string
		envVal       string
		wantDisabled bool
	}{
		{name: "default_enabled", envVal: "", wantDisabled: false},
		{name: "explicit_enabled", envVal: "1", wantDisabled: false},
		{name: "explicit_disabled_0", envVal: "0", wantDisabled: true},
		{name: "explicit_disabled_false", envVal: "false", wantDisabled: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(envVlogAsyncWriteback, tc.envVal)
			t.Setenv(envVlogAppendLanes, "4")
			dir := t.TempDir()

			openPair := func() (*backenddb.DB, *DB) {
				backend, err := backenddb.Open(backenddb.Options{
					Dir:                        dir,
					Durability:                 backenddb.DurabilityDurable,
					IndexOuterLeavesInValueLog: true,
				})
				if err != nil {
					t.Fatalf("backend Open: %v", err)
				}
				db, err := Open(dir, backend, Options{
					IndexOuterLeavesInValueLog: true,
					ValueLogPointerThreshold:   1,
					ValueLogGenerationPolicy:   uint8(backenddb.ValueLogGenerationHotWarmCold),
				})
				if err != nil {
					_ = backend.Close()
					t.Fatalf("cache Open: %v", err)
				}
				return backend, db
			}

			backend, db := openPair()
			if db.valueLogAsyncWritebackDisabled != tc.wantDisabled {
				_ = db.Close()
				_ = backend.Close()
				t.Fatalf("valueLogAsyncWritebackDisabled=%v want %v", db.valueLogAsyncWritebackDisabled, tc.wantDisabled)
			}

			// Mutating the env var after Open must NOT alter the Open-time cached flag.
			t.Setenv(envVlogAsyncWriteback, "0")
			if db.valueLogAsyncWritebackDisabled != tc.wantDisabled {
				_ = db.Close()
				_ = backend.Close()
				t.Fatalf("valueLogAsyncWritebackDisabled changed after Open")
			}

			val := bytes.Repeat([]byte("v"), 4096)
			for i := 0; i < 64; i++ {
				key := []byte(fmt.Sprintf("k-%04d", i))
				if err := db.Set(key, val); err != nil {
					_ = db.Close()
					_ = backend.Close()
					t.Fatalf("Set(%d): %v", i, err)
				}
			}
			if err := db.Checkpoint(); err != nil {
				_ = db.Close()
				_ = backend.Close()
				t.Fatalf("Checkpoint: %v", err)
			}

			// Verify both value_vlog and leaf_vlog concrete writers were wired with the Open-time flag.
			var valueWriters, leafWriters int
			wantEnabled := !tc.wantDisabled
			for _, l := range db.allValueLogWriterLanesSnapshot() {
				l.vlogMu.Lock()
				if vw, ok := any(l.vlog).(*valuelog.Writer); ok {
					valueWriters++
					if got := vw.AsyncWritebackEnabled(); got != wantEnabled {
						l.vlogMu.Unlock()
						_ = db.Close()
						_ = backend.Close()
						t.Fatalf("value_vlog writer AsyncWritebackEnabled=%v want %v", got, wantEnabled)
					}
				}
				l.vlogMu.Unlock()
			}
			for _, l := range db.leafLogAppendLanesSnapshot() {
				l.vlogMu.Lock()
				if lw, ok := any(l.vlog).(*valuelog.Writer); ok {
					leafWriters++
					if got := lw.AsyncWritebackEnabled(); got != wantEnabled {
						l.vlogMu.Unlock()
						_ = db.Close()
						_ = backend.Close()
						t.Fatalf("leaf_vlog writer AsyncWritebackEnabled=%v want %v", got, wantEnabled)
					}
				}
				l.vlogMu.Unlock()
			}
			if valueWriters == 0 || leafWriters == 0 {
				_ = db.Close()
				_ = backend.Close()
				t.Fatalf("expected active concrete writers: valueWriters=%d leafWriters=%d", valueWriters, leafWriters)
			}

			if err := db.Close(); err != nil {
				_ = backend.Close()
				t.Fatalf("Close db: %v", err)
			}
			if err := backend.Close(); err != nil {
				t.Fatalf("Close backend: %v", err)
			}

			// Reopen and verify full Checkpoint durability parity.
			t.Setenv(envVlogAsyncWriteback, tc.envVal)
			backend2, db2 := openPair()
			defer func() {
				_ = db2.Close()
				_ = backend2.Close()
			}()
			for i := 0; i < 64; i++ {
				key := []byte(fmt.Sprintf("k-%04d", i))
				got, err := db2.Get(key)
				if err != nil {
					t.Fatalf("Get(%d) after reopen: %v", i, err)
				}
				if !bytes.Equal(got, val) {
					t.Fatalf("Get(%d) mismatch after reopen: len=%d want %d", i, len(got), len(val))
				}
			}
		})
	}
}
