package kv

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestUnifiedHotMinLZPolicy_NoHiddenEnvDivergence(t *testing.T) {
	t.Setenv("TREEDB_LEAF_VLOG_HOT_MINLZ", "")
	_ = os.Unsetenv("TREEDB_LEAF_VLOG_HOT_MINLZ")
	t.Setenv("TREEDB_VLOG_HOT_MINLZ", "")
	_ = os.Unsetenv("TREEDB_VLOG_HOT_MINLZ")

	cases := []struct {
		name              string
		build             func(dir string) Options
		wantValueHotMinLZ bool
		wantLeafHotMinLZ  bool
	}{
		{
			name: "command_wal_durable",
			build: func(dir string) Options {
				return OptionsForSemantic(ProfileCommandWALDurable, dir)
			},
			wantValueHotMinLZ: false,
			wantLeafHotMinLZ:  true,
		},
		{
			name: "command_wal_relaxed",
			build: func(dir string) Options {
				return OptionsForSemantic(ProfileCommandWALRelaxed, dir)
			},
			wantValueHotMinLZ: false,
			wantLeafHotMinLZ:  true,
		},
		{
			name: "no_wal_fast",
			build: func(dir string) Options {
				return OptionsForSemantic(ProfileNoWALFast, dir)
			},
			wantValueHotMinLZ: true,
			wantLeafHotMinLZ:  true,
		},
		{
			name: "embedded_sizing_opt_out",
			build: func(dir string) Options {
				opts := OptionsForSemantic(ProfileNoWALFast, dir)
				ApplyEmbeddedSizing(&opts)
				return opts
			},
			wantValueHotMinLZ: false,
			wantLeafHotMinLZ:  false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			opts := tc.build(dir)
			opts.FlushThreshold = 256 << 10
			opts.BackgroundCheckpointInterval = -1
			opts.BackgroundCheckpointIdleDuration = -1
			opts.BackgroundIndexVacuumInterval = -1
			opts.BackgroundStorageCompactionInterval = -1
			opts.DisableBackgroundPrune = true
			opts.ValueLog.PointerThreshold = 512

			if opts.ValueLog.Generational.HotBlockCodecMinLZ != tc.wantValueHotMinLZ {
				t.Fatalf("Options HotBlockCodecMinLZ=%t, want %t", opts.ValueLog.Generational.HotBlockCodecMinLZ, tc.wantValueHotMinLZ)
			}
			if opts.ValueLog.Generational.HotLeafBlockCodecMinLZ != tc.wantLeafHotMinLZ {
				t.Fatalf("Options HotLeafBlockCodecMinLZ=%t, want %t", opts.ValueLog.Generational.HotLeafBlockCodecMinLZ, tc.wantLeafHotMinLZ)
			}

			d, err := Open(opts)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			if d.cached == nil {
				_ = d.Close()
				t.Fatal("expected cached DB")
			}
			if got := d.cached.HotBlockCodecMinLZEnabled(); got != tc.wantValueHotMinLZ {
				_ = d.Close()
				t.Fatalf("caching.DB HotBlockCodecMinLZEnabled=%t, want %t", got, tc.wantValueHotMinLZ)
			}

			b := d.NewBatch()
			for i := 0; i < 1200; i++ {
				k := fmt.Sprintf("hot-leaf-policy-%06d", i)
				v := make([]byte, 200)
				copy(v[:136], bytes.Repeat([]byte("treedb_hot_minlz_policy_payload_"), 5))
				binary.BigEndian.PutUint32(v[136:140], uint32(i))
				if err := b.Set([]byte(k), v); err != nil {
					_ = b.Close()
					_ = d.Close()
					t.Fatalf("Set: %v", err)
				}
			}
			if err := b.Write(); err != nil {
				_ = b.Close()
				_ = d.Close()
				t.Fatalf("Write: %v", err)
			}
			_ = b.Close()
			if err := d.Checkpoint(); err != nil {
				_ = d.Close()
				t.Fatalf("Checkpoint: %v", err)
			}
			if err := d.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			summary := scanLeafVlogCodecsForTest(t, dir)
			if tc.wantLeafHotMinLZ {
				if summary.minlzFrames == 0 || summary.lz4Frames != 0 || summary.zstdFrames != 0 {
					t.Fatalf("leaf_vlog codecs=%+v, want minlz>0 and lz4=zstd=0", summary)
				}
			} else if summary.minlzFrames != 0 || summary.lz4Frames == 0 {
				t.Fatalf("leaf_vlog codecs=%+v, want minlz=0 and lz4>0 (embedded sizing disabled hot MinLZ; hidden env default diverged from Options)", summary)
			}
		})
	}

	// Ensure engine/caching/db.go no longer reads a hidden TREEDB_LEAF_VLOG_HOT_MINLZ default.
	cachingDBBytes, err := os.ReadFile(filepath.Join("..", "caching", "db.go"))
	if err != nil {
		t.Fatalf("read engine/caching/db.go: %v", err)
	}
	cachingDBSrc := string(cachingDBBytes)
	if strings.Contains(cachingDBSrc, "envLeafVlogHotMinLZ") || strings.Contains(cachingDBSrc, `"TREEDB_LEAF_VLOG_HOT_MINLZ"`) {
		t.Fatalf("engine/caching/db.go still references hidden TREEDB_LEAF_VLOG_HOT_MINLZ env default")
	}
}

func TestEnvBoolOverride_LeafVlogHotMinLZ(t *testing.T) {
	t.Setenv(envLeafVlogHotMinLZ, "")
	for _, initial := range []bool{false, true} {
		opts := Options{}
		opts.ValueLog.Generational.HotLeafBlockCodecMinLZ = initial
		applyEnvMaintenanceOverrides(&opts)
		if opts.ValueLog.Generational.HotLeafBlockCodecMinLZ != initial {
			t.Fatalf("blank env mutated HotLeafBlockCodecMinLZ from %t to %t", initial, opts.ValueLog.Generational.HotLeafBlockCodecMinLZ)
		}
	}
	for _, truthy := range []string{"1", "true", "TRUE", "on", "yes", "y", "t"} {
		t.Setenv(envLeafVlogHotMinLZ, truthy)
		opts := Options{}
		applyEnvMaintenanceOverrides(&opts)
		if !opts.ValueLog.Generational.HotLeafBlockCodecMinLZ {
			t.Fatalf("env=%q: got false, want true", truthy)
		}
	}
	for _, falsy := range []string{"0", "false", "FALSE", "off", "OFF", "no", "n", "f"} {
		t.Setenv(envLeafVlogHotMinLZ, falsy)
		opts := Options{}
		opts.ValueLog.Generational.HotLeafBlockCodecMinLZ = true
		applyEnvMaintenanceOverrides(&opts)
		if opts.ValueLog.Generational.HotLeafBlockCodecMinLZ {
			t.Fatalf("env=%q: got true, want false", falsy)
		}
	}
}
