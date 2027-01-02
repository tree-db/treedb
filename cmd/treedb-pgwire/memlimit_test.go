package main

import (
	"math"
	"os"
	"runtime/debug"
	"strings"
	"testing"

	"treedb.dev/collections"
)

func TestResolveAutoGoMemLimitBytes(t *testing.T) {
	const (
		MiB = int64(1 << 20)
		GiB = int64(1 << 30)
	)
	cases := []struct {
		name string
		ram  int64
		want int64
	}{
		{name: "zero", ram: 0, want: 0},
		{name: "negative", ram: -16 * GiB, want: 0},
		{name: "400MiB_below_floor_threshold", ram: 400 * MiB, want: 200 * MiB},
		{name: "512MiB_small_host_50pct_matches_floor", ram: 512 * MiB, want: 256 * MiB},
		{name: "1GiB_small_host_50pct", ram: 1 * GiB, want: 512 * MiB},
		// Small hosts (<= 10 GiB) use 50% of RAM for extra OS/pagecache/GC headroom.
		{name: "2GiB_small_host_50pct", ram: 2 * GiB, want: 1 * GiB},
		{name: "4GiB_small_host_50pct", ram: 4 * GiB, want: 2 * GiB},
		{name: "7.55GiB_c6a_xlarge_50pct", ram: (755 * GiB) / 100, want: (((755*GiB)/100)/100)*50 + ((((755*GiB)/100)%100)*50)/100},
		{name: "8GiB_small_host_50pct", ram: 8 * GiB, want: 4 * GiB},
		{name: "10GiB_small_host_cutoff_50pct", ram: 10 * GiB, want: 5 * GiB},
		// Large hosts (> 10 GiB) keep 60% unchanged.
		{name: "12GiB_large_host_60pct", ram: 12 * GiB, want: (12*GiB/100)*60 + ((12*GiB)%100)*60/100},
		// 16 GiB * 60% = 9.6 GiB (leaves 6.4 GiB >= 2 GiB).
		{name: "16GiB", ram: 16 * GiB, want: (16*GiB/100)*60 + ((16*GiB)%100)*60/100},
		// 32 GiB * 60% = 19.2 GiB.
		{name: "32GiB", ram: 32 * GiB, want: (32*GiB/100)*60 + ((32*GiB)%100)*60/100},
		// 384 GiB * 60% = 230.4 GiB.
		{name: "384GiB", ram: 384 * GiB, want: (384*GiB/100)*60 + ((384*GiB)%100)*60/100},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := resolveAutoGoMemLimitBytes(tc.ram)
			if got != tc.want {
				t.Fatalf("resolveAutoGoMemLimitBytes(%d) = %d, want %d", tc.ram, got, tc.want)
			}
			if tc.ram >= 4*GiB && tc.ram-got < 2*GiB {
				t.Fatalf("host=%d limit=%d leaves headroom=%d < 2 GiB", tc.ram, got, tc.ram-got)
			}
			if tc.ram >= 512*MiB && got < 256*MiB {
				t.Fatalf("host=%d limit=%d below 256 MiB floor", tc.ram, got)
			}
		})
	}
}

func TestPGWireMemoryDetectionParsing(t *testing.T) {
	meminfo := "MemTotal:       16777216 kB\nMemFree:         1024000 kB\n"
	if got := parseProcMeminfoTotalBytes(strings.NewReader(meminfo)); got != 16<<30 {
		t.Fatalf("parseProcMeminfoTotalBytes = %d, want %d", got, int64(16<<30))
	}
	if got := parseProcMeminfoTotalBytes(strings.NewReader("MemFree: 123 kB\n")); got != 0 {
		t.Fatalf("parseProcMeminfoTotalBytes(missing) = %d, want 0", got)
	}

	// Cgroup v2 root + nested limit picks the tightest positive finite limit.
	fakeFiles := map[string][]byte{
		"/sys/fs/cgroup/memory.max":                   []byte("max\n"),
		"/sys/fs/cgroup/memory/memory.limit_in_bytes": []byte("9223372036854771712\n"),
		"/proc/self/cgroup":                           []byte("0::/kubepods/pod123\n"),
		"/sys/fs/cgroup/kubepods/memory.max":          []byte("8589934592\n"),
		"/sys/fs/cgroup/kubepods/pod123/memory.max":   []byte("4294967296\n"),
	}
	reader := func(p string) ([]byte, error) {
		b, ok := fakeFiles[p]
		if !ok {
			return nil, os.ErrNotExist
		}
		return b, nil
	}
	if got := detectCgroupMemoryLimitBytesWithReader(reader); got != 4<<30 {
		t.Fatalf("detectCgroupMemoryLimitBytesWithReader = %d, want %d", got, int64(4<<30))
	}
	if got := resolveEffectiveMemoryBytes(16<<30, 4<<30); got != 4<<30 {
		t.Fatalf("resolveEffectiveMemoryBytes(16GiB, 4GiB) = %d, want 4GiB", got)
	}
	if got := resolveEffectiveMemoryBytes(16<<30, 0); got != 16<<30 {
		t.Fatalf("resolveEffectiveMemoryBytes(16GiB, 0) = %d, want 16GiB", got)
	}
}

func TestApplyPGWireGoMemLimit(t *testing.T) {
	restoreMemLimit := func(t *testing.T) {
		t.Helper()
		prev := debug.SetMemoryLimit(-1)
		t.Cleanup(func() {
			debug.SetMemoryLimit(prev)
			collections.RefreshMemoryLimitDefaults()
		})
	}

	t.Run("explicit_positive_flag_overrides", func(t *testing.T) {
		restoreMemLimit(t)
		t.Setenv("GOMEMLIMIT", "8GiB")
		debug.SetMemoryLimit(math.MaxInt64)

		const want int64 = 2 << 30
		applied, ok := applyPGWireGoMemLimitWithDetector(want, func() int64 { return 16 << 30 })
		if !ok || applied != want {
			t.Fatalf("applyPGWireGoMemLimit(%d) = (%d, %v), want (%d, true)", want, applied, ok, want)
		}
		if cur := debug.SetMemoryLimit(-1); cur != want {
			t.Fatalf("debug.SetMemoryLimit(-1) = %d, want %d", cur, want)
		}
	})

	t.Run("negative_flag_disables_auto_limit", func(t *testing.T) {
		restoreMemLimit(t)
		t.Setenv("GOMEMLIMIT", "")
		debug.SetMemoryLimit(math.MaxInt64)

		applied, ok := applyPGWireGoMemLimitWithDetector(-1, func() int64 { return 16 << 30 })
		if ok || applied != 0 {
			t.Fatalf("applyPGWireGoMemLimit(-1) = (%d, %v), want (0, false)", applied, ok)
		}
		if cur := debug.SetMemoryLimit(-1); cur != math.MaxInt64 {
			t.Fatalf("debug.SetMemoryLimit(-1) = %d, want MaxInt64", cur)
		}
	})

	t.Run("auto_applies_when_env_and_runtime_unset", func(t *testing.T) {
		restoreMemLimit(t)
		t.Setenv("GOMEMLIMIT", "")
		debug.SetMemoryLimit(math.MaxInt64)

		want := resolveAutoGoMemLimitBytes(16 << 30)
		applied, ok := applyPGWireGoMemLimitWithDetector(0, func() int64 { return 16 << 30 })
		if !ok || applied != want {
			t.Fatalf("applyPGWireGoMemLimit(0) = (%d, %v), want (%d, true)", applied, ok, want)
		}
		if cur := debug.SetMemoryLimit(-1); cur != want {
			t.Fatalf("debug.SetMemoryLimit(-1) = %d, want %d", cur, want)
		}
	})

	t.Run("auto_respects_preset_GOMEMLIMIT_env", func(t *testing.T) {
		restoreMemLimit(t)
		t.Setenv("GOMEMLIMIT", "4GiB")
		debug.SetMemoryLimit(math.MaxInt64)

		applied, ok := applyPGWireGoMemLimitWithDetector(0, func() int64 { return 16 << 30 })
		if ok || applied != 0 {
			t.Fatalf("applyPGWireGoMemLimit(0) with GOMEMLIMIT env = (%d, %v), want (0, false)", applied, ok)
		}
		if cur := debug.SetMemoryLimit(-1); cur != math.MaxInt64 {
			t.Fatalf("debug.SetMemoryLimit(-1) = %d, want MaxInt64 (unchanged)", cur)
		}
	})

	t.Run("auto_respects_existing_runtime_limit", func(t *testing.T) {
		restoreMemLimit(t)
		t.Setenv("GOMEMLIMIT", "")
		const preset int64 = 3 << 30
		debug.SetMemoryLimit(preset)

		applied, ok := applyPGWireGoMemLimitWithDetector(0, func() int64 { return 16 << 30 })
		if ok || applied != 0 {
			t.Fatalf("applyPGWireGoMemLimit(0) with existing SetMemoryLimit = (%d, %v), want (0, false)", applied, ok)
		}
		if cur := debug.SetMemoryLimit(-1); cur != preset {
			t.Fatalf("debug.SetMemoryLimit(-1) = %d, want %d", cur, preset)
		}
	})

	t.Run("auto_noop_when_host_ram_unknown", func(t *testing.T) {
		restoreMemLimit(t)
		t.Setenv("GOMEMLIMIT", "")
		debug.SetMemoryLimit(math.MaxInt64)

		applied, ok := applyPGWireGoMemLimitWithDetector(0, func() int64 { return 0 })
		if ok || applied != 0 {
			t.Fatalf("applyPGWireGoMemLimit(0) with unknown RAM = (%d, %v), want (0, false)", applied, ok)
		}
		if cur := debug.SetMemoryLimit(-1); cur != math.MaxInt64 {
			t.Fatalf("debug.SetMemoryLimit(-1) = %d, want MaxInt64", cur)
		}
	})
}

func TestPGWireGoMemLimitFlagParsing(t *testing.T) {
	cases := []struct {
		name string
		args []string
		want int64
	}{
		{name: "default_auto", args: []string{"-dir", t.TempDir()}, want: 0},
		{name: "explicit_bytes", args: []string{"-dir", t.TempDir(), "-go-mem-limit", "4294967296"}, want: 4 << 30},
		{name: "disabled_negative", args: []string{"-dir", t.TempDir(), "-go-mem-limit", "-1"}, want: -1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := parsePGWireArgs(tc.args)
			if err != nil {
				t.Fatalf("parsePGWireArgs(%v): %v", tc.args, err)
			}
			if cfg.goMemLimit != tc.want {
				t.Fatalf("cfg.goMemLimit = %d, want %d", cfg.goMemLimit, tc.want)
			}
		})
	}
}

func TestResolveSharedQueryMemoryPoolBytesAndConcurrency(t *testing.T) {
	const GiB = int64(1 << 30)

	if got := resolveSharedQueryMemoryPoolBytes(0, 32*GiB); got != 0 {
		t.Fatalf("zero goMem pool=%d want 0", got)
	}
	// 32 GiB host -> 19.2 GiB GOMEMLIMIT -> 68% GOMEMLIMIT = ~13.06 GiB (< 55% RAM = 17.6 GiB).
	goMem32 := resolveAutoGoMemLimitBytes(32 * GiB)
	pool32 := resolveSharedQueryMemoryPoolBytes(goMem32, 32*GiB)
	want68 := (goMem32/100)*68 + ((goMem32%100)*68)/100
	if pool32 != want68 {
		t.Fatalf("pool32=%d want %d", pool32, want68)
	}
	if pool32 > (32*GiB*55)/100 {
		t.Fatalf("pool32=%d exceeds 55%% RAM", pool32)
	}
	// 4 concurrent workers admitted on 32 GiB with RAM/6 per-query budget.
	if got := resolveAutoMaxConcurrentQueriesWithPool(goMem32, (32*GiB)/6, pool32, 16); got != 4 {
		t.Fatalf("32GiB auto concurrency with pool=%d want 4", got)
	}
	// Explicit hostRAM ceiling below 68% GOMEMLIMIT clamps pool to 55% hostRAM.
	if got := resolveSharedQueryMemoryPoolBytes(20*GiB, 20*GiB); got != 11*GiB {
		t.Fatalf("hostRAM-capped pool=%d want %d", got, 11*GiB)
	}
	// Small host (8 GiB -> 4 GiB GOMEMLIMIT <= 5 GiB) keeps static auto concurrency.
	goMem8 := resolveAutoGoMemLimitBytes(8 * GiB)
	pool8 := resolveSharedQueryMemoryPoolBytes(goMem8, 8*GiB)
	if got := resolveAutoMaxConcurrentQueriesWithPool(goMem8, (13*GiB)/10, pool8, 4); got != 2 {
		t.Fatalf("8GiB auto concurrency with pool=%d want 2", got)
	}
	// If hostRAM-capped shared pool < maxMemoryBytes, never raise concurrency from 2 to 4.
	if got := resolveAutoMaxConcurrentQueriesWithPool(20*GiB, (65*GiB)/10, (55*GiB)/10, 8); got != 2 {
		t.Fatalf("undersized pool raised concurrency to %d, want 2", got)
	}
}
