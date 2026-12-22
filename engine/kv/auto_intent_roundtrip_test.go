package kv

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"treedb.dev/engine/db"
	"treedb.dev/internal/valuelog"
)

func mustLoadFormatConfigKV(t *testing.T, dir string) db.FormatConfig {
	t.Helper()
	cfg, ok, err := db.LoadFormatConfig(dir)
	if err != nil || !ok {
		t.Fatalf("LoadFormatConfig(%s): ok=%v err=%v", dir, ok, err)
	}
	return cfg
}

func TestAutoIntentRoundTrip(t *testing.T) {
	t.Run("bare_open_persists_auto_across_two_reopens", func(t *testing.T) {
		dir := t.TempDir()
		d, err := Open(Options{Dir: dir})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		if err := d.Set([]byte("k"), []byte("v")); err != nil {
			_ = d.Close()
			t.Fatal(err)
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		cfg := mustLoadFormatConfigKV(t, dir)
		if cfg.ValueLogBlockCodec != "auto" || cfg.ValueLogCompression != "auto" {
			t.Fatalf("initial bare Open format.json = (comp=%q codec=%q), want (auto, auto)", cfg.ValueLogCompression, cfg.ValueLogBlockCodec)
		}
		for i := 1; i <= 2; i++ {
			d, err = Open(Options{Dir: dir})
			if err != nil {
				t.Fatalf("reopen %d: %v", i, err)
			}
			if got, err := d.Get([]byte("k")); err != nil || string(got) != "v" {
				_ = d.Close()
				t.Fatalf("reopen %d Get(k): err=%v val=%q", i, err, got)
			}
			if err := d.Close(); err != nil {
				t.Fatalf("reopen %d Close: %v", i, err)
			}
			cfg = mustLoadFormatConfigKV(t, dir)
			if cfg.ValueLogBlockCodec != "auto" || cfg.ValueLogCompression != "auto" {
				t.Fatalf("reopen %d format.json = (comp=%q codec=%q), want (auto, auto)", i, cfg.ValueLogCompression, cfg.ValueLogBlockCodec)
			}
		}
	})

	t.Run("profile_constructor_persists_auto_and_runtime_override_does_not_clobber", func(t *testing.T) {
		dir := t.TempDir()
		opts := OptionsFor(ProfileNoWALFast, dir)
		opts.ValueLog.PointerThreshold = 64
		d, err := Open(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		val := bytes.Repeat([]byte("auto-intent-kv-payload-"), 16)
		for i := 0; i < 16; i++ {
			if err := d.Set([]byte(fmt.Sprintf("k%02d", i)), val); err != nil {
				_ = d.Close()
				t.Fatal(err)
			}
		}
		if err := d.Checkpoint(); err != nil {
			_ = d.Close()
			t.Fatal(err)
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		cfg := mustLoadFormatConfigKV(t, dir)
		if cfg.ValueLogBlockCodec != "auto" {
			t.Fatalf("OptionsFor(ProfileNoWALFast) format.json codec=%q, want auto", cfg.ValueLogBlockCodec)
		}

		// Transient caller override must NOT overwrite format.json.
		overOpts := OptionsFor(ProfileNoWALFast, dir)
		overOpts.ValueLog.BlockCodec = ValueLogBlockMinLZ
		d, err = Open(overOpts)
		if err != nil {
			t.Fatalf("Open(caller override): %v", err)
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		cfg = mustLoadFormatConfigKV(t, dir)
		if cfg.ValueLogBlockCodec != "auto" {
			t.Fatalf("transient caller override clobbered format.json codec to %q, want auto", cfg.ValueLogBlockCodec)
		}

		// Transient env override must NOT overwrite format.json.
		t.Setenv(envVlogBlockCodec, "lz4")
		d, err = Open(OptionsFor(ProfileNoWALFast, dir))
		if err != nil {
			t.Fatalf("Open(env override): %v", err)
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		cfg = mustLoadFormatConfigKV(t, dir)
		if cfg.ValueLogBlockCodec != "auto" {
			t.Fatalf("transient env override clobbered format.json codec to %q, want auto", cfg.ValueLogBlockCodec)
		}
	})

	t.Run("explicit_pins_survive_reopen_online_and_offline_rewrite", func(t *testing.T) {
		dir := t.TempDir()
		opts := OptionsFor(ProfileNoWALFast, dir)
		opts.ValueLog.PointerThreshold = 64
		opts.ValueLog.ForcePointers = true
		opts.ValueLog.Compression = ValueLogCompressionBlock
		opts.ValueLog.BlockCodec = ValueLogBlockSnappy
		d, err := Open(opts)
		if err != nil {
			t.Fatalf("Open(explicit snappy): %v", err)
		}
		val := bytes.Repeat([]byte("pinned-snappy-payload-"), 16)
		for i := 0; i < 16; i++ {
			if err := d.Set([]byte(fmt.Sprintf("p%02d", i)), val); err != nil {
				_ = d.Close()
				t.Fatal(err)
			}
		}
		if err := d.Checkpoint(); err != nil {
			_ = d.Close()
			t.Fatal(err)
		}
		if _, err := d.ValueLogRewriteOnline(context.Background(), ValueLogRewriteOnlineOptions{BatchSize: 8}); err != nil {
			_ = d.Close()
			t.Fatalf("ValueLogRewriteOnline: %v", err)
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		cfg := mustLoadFormatConfigKV(t, dir)
		if cfg.ValueLogCompression != "block" || cfg.ValueLogBlockCodec != "snappy" {
			t.Fatalf("explicit pin format.json = (comp=%q codec=%q), want (block, snappy)", cfg.ValueLogCompression, cfg.ValueLogBlockCodec)
		}

		// Bare reopen preserves explicit pin.
		d, err = Open(Options{Dir: dir})
		if err != nil {
			t.Fatalf("bare reopen: %v", err)
		}
		if got, err := d.Get([]byte("p03")); err != nil || !bytes.Equal(got, val) {
			_ = d.Close()
			t.Fatalf("reopen Get(p03): err=%v len=%d", err, len(got))
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}

		// Offline rewrite preserves explicit pin.
		if _, err := ValueLogRewriteOffline(Options{Dir: dir}); err != nil {
			t.Fatalf("ValueLogRewriteOffline: %v", err)
		}
		cfg = mustLoadFormatConfigKV(t, dir)
		if cfg.ValueLogCompression != "block" || cfg.ValueLogBlockCodec != "snappy" {
			t.Fatalf("after offline rewrite format.json = (comp=%q codec=%q), want (block, snappy)", cfg.ValueLogCompression, cfg.ValueLogBlockCodec)
		}
	})

	t.Run("explicit_off_and_auto_offline_rewrite", func(t *testing.T) {
		offDir := t.TempDir()
		offOpts := OptionsFor(ProfileNoWALFast, offDir)
		offOpts.ValueLog.Compression = ValueLogCompressionOff
		d, err := Open(offOpts)
		if err != nil {
			t.Fatal(err)
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		if cfg := mustLoadFormatConfigKV(t, offDir); cfg.ValueLogCompression != "off" {
			t.Fatalf("explicit Off format.json compression=%q, want off", cfg.ValueLogCompression)
		}

		autoDir := t.TempDir()
		autoOpts := OptionsFor(ProfileNoWALFast, autoDir)
		autoOpts.ValueLog.PointerThreshold = 64
		autoOpts.ValueLog.ForcePointers = true
		d, err = Open(autoOpts)
		if err != nil {
			t.Fatal(err)
		}
		val := bytes.Repeat([]byte("auto-rewrite-payload-"), 16)
		if err := d.Set([]byte("a1"), val); err != nil {
			_ = d.Close()
			t.Fatal(err)
		}
		if err := d.Checkpoint(); err != nil {
			_ = d.Close()
			t.Fatal(err)
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := ValueLogRewriteOffline(Options{Dir: autoDir}); err != nil {
			t.Fatalf("ValueLogRewriteOffline(auto): %v", err)
		}
		if cfg := mustLoadFormatConfigKV(t, autoDir); cfg.ValueLogBlockCodec != "auto" {
			t.Fatalf("after offline rewrite format.json codec=%q, want auto", cfg.ValueLogBlockCodec)
		}
	})

	t.Run("dict_opt_out_stays_pinned", func(t *testing.T) {
		dir := t.TempDir()
		opts := OptionsFor(ProfileNoWALFast, dir)
		opts.ValueLog.Compression = ValueLogCompressionDict
		opts.ValueLog.DictTrain.TrainBytes = -1
		d, err := Open(opts)
		if err != nil {
			t.Fatal(err)
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		if cfg := mustLoadFormatConfigKV(t, dir); cfg.ValueLogCompression != "dict" {
			t.Fatalf("dict opt-out format.json compression=%q, want dict", cfg.ValueLogCompression)
		}
	})

	t.Run("persisted_pin_matching_profile_default_preserved", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			profile Profile
			codec   ValueLogBlockCodec
			want    string
			reopen  func(dir string) Options
		}{
			{
				name:    "lz4_on_nowal_fast",
				profile: ProfileNoWALFast,
				codec:   ValueLogBlockLZ4,
				want:    "lz4",
				reopen:  func(dir string) Options { return OptionsFor(ProfileNoWALFast, dir) },
			},
			{
				name:    "zstd_on_command_wal_durable",
				profile: ProfileCommandWALDurable,
				codec:   ValueLogBlockZSTD,
				want:    "zstd",
				reopen:  func(dir string) Options { return Options{Dir: dir} },
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dir := t.TempDir()
				opts := OptionsFor(tc.profile, dir)
				opts.ValueLog.Compression = ValueLogCompressionBlock
				opts.ValueLog.BlockCodec = tc.codec
				// Ensure explicit codec provenance matches what a real caller pin writes.
				opts.ValueLogIntent.CallerCodec = true
				opts.ValueLogIntent.CallerMode = true
				d, err := Open(opts)
				if err != nil {
					t.Fatalf("Open(initial): %v", err)
				}
				if err := d.Close(); err != nil {
					t.Fatal(err)
				}
				cfg := mustLoadFormatConfigKV(t, dir)
				if cfg.ValueLogCompression != "block" || cfg.ValueLogBlockCodec != tc.want {
					t.Fatalf("initial format.json = (%q, %q), want (block, %q)", cfg.ValueLogCompression, cfg.ValueLogBlockCodec, tc.want)
				}
				// Bare reopen must preserve the explicit persisted pin even though it matches the profile default.
				d, err = Open(tc.reopen(dir))
				if err != nil {
					t.Fatalf("Open(bare reopen): %v", err)
				}
				if err := d.Close(); err != nil {
					t.Fatal(err)
				}
				cfg = mustLoadFormatConfigKV(t, dir)
				if cfg.ValueLogCompression != "block" || cfg.ValueLogBlockCodec != tc.want {
					t.Fatalf("reopen overwrote persisted pin: got (%q, %q), want (block, %q)", cfg.ValueLogCompression, cfg.ValueLogBlockCodec, tc.want)
				}
			})
		}
	})

	t.Run("offline_rewrite_caller_off_overrides_persisted_block_zstd", func(t *testing.T) {
		dir := t.TempDir()
		opts := OptionsFor(ProfileNoWALFast, dir)
		opts.ValueLog.PointerThreshold = 64
		opts.ValueLog.ForcePointers = true
		opts.ValueLog.Compression = ValueLogCompressionBlock
		opts.ValueLog.BlockCodec = ValueLogBlockZSTD
		opts.ValueLogIntent.CallerMode = true
		opts.ValueLogIntent.CallerCodec = true
		d, err := Open(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		val := bytes.Repeat([]byte("highly-compressible-offline-override-payload-"), 64)
		for i := 0; i < 16; i++ {
			if err := d.Set([]byte(fmt.Sprintf("o%02d", i)), val); err != nil {
				_ = d.Close()
				t.Fatal(err)
			}
		}
		if err := d.Checkpoint(); err != nil {
			_ = d.Close()
			t.Fatal(err)
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		if cfg := mustLoadFormatConfigKV(t, dir); cfg.ValueLogCompression != "block" || cfg.ValueLogBlockCodec != "zstd" {
			t.Fatalf("pre-rewrite format.json = (%q, %q), want (block, zstd)", cfg.ValueLogCompression, cfg.ValueLogBlockCodec)
		}

		// Explicitly force CompressionOff on offline rewrite against persisted block/zstd store.
		rwOpts := OptionsFor(ProfileNoWALFast, dir)
		rwOpts.ValueLog.Compression = ValueLogCompressionOff
		stats, err := ValueLogRewriteOffline(rwOpts)
		if err != nil {
			t.Fatalf("ValueLogRewriteOffline(off): %v", err)
		}
		// Uncompressed rewrite of 16 * ~2.9 KiB payloads (~46 KiB) must be far larger than
		// the ZSTD-compressed source segments.
		if stats.BytesAfter <= stats.BytesBefore*4 {
			t.Fatalf("expected CompressionOff offline rewrite to expand ZSTD segments: stats=%+v", stats)
		}
		// Transient override must not clobber persisted format.json.
		if cfg := mustLoadFormatConfigKV(t, dir); cfg.ValueLogCompression != "block" || cfg.ValueLogBlockCodec != "zstd" {
			t.Fatalf("post-rewrite format.json clobbered: (%q, %q)", cfg.ValueLogCompression, cfg.ValueLogBlockCodec)
		}
	})

	t.Run("open_backend_preserves_persisted_pin_matching_profile_default", func(t *testing.T) {
		dir := t.TempDir()
		initOpts := OptionsFor(ProfileNoWALFast, dir)
		initOpts.ValueLog.Compression = ValueLogCompressionBlock
		initOpts.ValueLog.BlockCodec = ValueLogBlockLZ4
		initOpts.ValueLogIntent.CallerMode = true
		initOpts.ValueLogIntent.CallerCodec = true
		d, err := Open(initOpts)
		if err != nil {
			t.Fatalf("Open(initial): %v", err)
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		cfg := mustLoadFormatConfigKV(t, dir)
		if cfg.ValueLogCompression != "block" || cfg.ValueLogBlockCodec != "lz4" {
			t.Fatalf("initial format.json = (%q, %q), want (block, lz4)", cfg.ValueLogCompression, cfg.ValueLogBlockCodec)
		}
		backend, closeFn, err := OpenBackend(OptionsFor(ProfileNoWALFast, dir))
		if err != nil {
			t.Fatalf("OpenBackend: %v", err)
		}
		_ = backend
		if err := closeFn(); err != nil {
			t.Fatalf("OpenBackend close: %v", err)
		}
		cfg = mustLoadFormatConfigKV(t, dir)
		if cfg.ValueLogCompression != "block" || cfg.ValueLogBlockCodec != "lz4" {
			t.Fatalf("OpenBackend overwrote persisted pin matching profile default: got (%q, %q), want (block, lz4)", cfg.ValueLogCompression, cfg.ValueLogBlockCodec)
		}
	})

	t.Run("offline_rewrite_applies_env_override_over_caller_and_persisted", func(t *testing.T) {
		dir := t.TempDir()
		opts := OptionsFor(ProfileNoWALFast, dir)
		opts.ValueLog.PointerThreshold = 64
		opts.ValueLog.ForcePointers = true
		opts.ValueLog.Compression = ValueLogCompressionBlock
		opts.ValueLog.BlockCodec = ValueLogBlockZSTD
		opts.ValueLogIntent.CallerMode = true
		opts.ValueLogIntent.CallerCodec = true
		d, err := Open(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		val := bytes.Repeat([]byte("env-override-offline-rewrite-payload-"), 64)
		for i := 0; i < 16; i++ {
			if err := d.Set([]byte(fmt.Sprintf("e%02d", i)), val); err != nil {
				_ = d.Close()
				t.Fatal(err)
			}
		}
		if err := d.Checkpoint(); err != nil {
			_ = d.Close()
			t.Fatal(err)
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}

		// Env Compression=off overrides both persisted block/zstd and caller block/snappy.
		t.Setenv(envVlogCompression, "off")
		rwOpts := OptionsFor(ProfileNoWALFast, dir)
		rwOpts.ValueLog.Compression = ValueLogCompressionBlock
		rwOpts.ValueLog.BlockCodec = ValueLogBlockSnappy
		stats, err := ValueLogRewriteOffline(rwOpts)
		if err != nil {
			t.Fatalf("ValueLogRewriteOffline(env off): %v", err)
		}
		if stats.BytesAfter <= stats.BytesBefore*4 {
			t.Fatalf("expected env TREEDB_VLOG_COMPRESSION=off to override caller/persisted compression: stats=%+v", stats)
		}
		if cfg := mustLoadFormatConfigKV(t, dir); cfg.ValueLogCompression != "block" || cfg.ValueLogBlockCodec != "zstd" {
			t.Fatalf("env override clobbered format.json: (%q, %q)", cfg.ValueLogCompression, cfg.ValueLogBlockCodec)
		}
	})

	t.Run("bogus_env_does_not_clobber_persisted_off_pin", func(t *testing.T) {
		dir := t.TempDir()
		opts := OptionsFor(ProfileNoWALFast, dir)
		opts.ValueLog.Compression = ValueLogCompressionOff
		opts.ValueLogIntent.CallerMode = true
		d, err := Open(opts)
		if err != nil {
			t.Fatalf("Open(off): %v", err)
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		if cfg := mustLoadFormatConfigKV(t, dir); cfg.ValueLogCompression != "off" {
			t.Fatalf("initial format.json compression=%q, want off", cfg.ValueLogCompression)
		}

		// Bogus env string is ignored by applyEnvValueLogCompressionOverrides, so
		// it must NOT set appliedMode=true or block the persisted "off" pin.
		t.Setenv(envVlogCompression, "bogus")
		reopenOpts := OptionsFor(ProfileNoWALFast, dir)
		reopenOpts.ValueLog.PointerThreshold = 64
		reopenOpts.ValueLog.ForcePointers = true
		d, err = Open(reopenOpts)
		if err != nil {
			t.Fatalf("Open(bogus env): %v", err)
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		if cfg := mustLoadFormatConfigKV(t, dir); cfg.ValueLogCompression != "off" {
			t.Fatalf("bogus env clobbered persisted off pin in format.json to %q", cfg.ValueLogCompression)
		}
		// Verify directly via applyEnvValueLogCompressionOverrides.
		var testOpts Options
		if m, c, p, g := applyEnvValueLogCompressionOverrides(&testOpts); m || c || p || g {
			t.Fatalf("expected all applied flags false for bogus env, got (%v,%v,%v,%v)", m, c, p, g)
		}
		// Also verify Open with bogus env against persisted off leaves effective mode Off on rewrite.
		val := bytes.Repeat([]byte("persisted-off-bogus-env-payload-"), 64)
		d, err = Open(reopenOpts)
		if err != nil {
			t.Fatal(err)
		}
		if err := d.Set([]byte("b0"), val); err != nil {
			_ = d.Close()
			t.Fatal(err)
		}
		if err := d.Checkpoint(); err != nil {
			_ = d.Close()
			t.Fatal(err)
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		stats, err := ValueLogRewriteOffline(OptionsFor(ProfileNoWALFast, dir))
		if err != nil {
			t.Fatal(err)
		}
		if stats.BytesAfter < int64(len(val)) {
			t.Fatalf("expected persisted Off pin to remain uncompressed even with bogus env: stats=%+v rawLen=%d", stats, len(val))
		}
	})

	t.Run("fresh_create_env_override_stays_transient", func(t *testing.T) {
		val := bytes.Repeat([]byte("fresh-create-env-transient-payload-"), 64)

		t.Run("open_profile_env_compression_off", func(t *testing.T) {
			dir := t.TempDir()
			t.Setenv(envVlogCompression, "off")
			opts := OptionsFor(ProfileNoWALFast, dir)
			opts.ValueLog.PointerThreshold = 64
			opts.ValueLog.ForcePointers = true
			d, err := Open(opts)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			for i := 0; i < 16; i++ {
				if err := d.Set([]byte(fmt.Sprintf("f%02d", i)), val); err != nil {
					_ = d.Close()
					t.Fatal(err)
				}
			}
			if err := d.Checkpoint(); err != nil {
				_ = d.Close()
				t.Fatal(err)
			}
			if err := d.Close(); err != nil {
				t.Fatal(err)
			}

			// Persisted intent must be non-env "auto", not "off".
			cfg := mustLoadFormatConfigKV(t, dir)
			if cfg.ValueLogCompression != "auto" || cfg.ValueLogBlockCodec != "auto" {
				t.Fatalf("fresh create with %s=off persisted (comp=%q codec=%q), want (auto, auto)",
					envVlogCompression, cfg.ValueLogCompression, cfg.ValueLogBlockCodec)
			}

			// Clear env and verify (a) runtime actually used "off" (rewriting compresses heavily)
			// and (b) bare reopen keeps persisted "auto".
			t.Setenv(envVlogCompression, "")
			stats, err := ValueLogRewriteOffline(OptionsFor(ProfileNoWALFast, dir))
			if err != nil {
				t.Fatalf("ValueLogRewriteOffline: %v", err)
			}
			if stats.BytesBefore <= stats.BytesAfter*4 {
				t.Fatalf("expected runtime %s=off on fresh create to write uncompressed segments before rewrite: stats=%+v",
					envVlogCompression, stats)
			}
			d, err = Open(Options{Dir: dir})
			if err != nil {
				t.Fatalf("bare reopen: %v", err)
			}
			if err := d.Close(); err != nil {
				t.Fatal(err)
			}
			cfg = mustLoadFormatConfigKV(t, dir)
			if cfg.ValueLogCompression != "auto" || cfg.ValueLogBlockCodec != "auto" {
				t.Fatalf("reopen after clearing env got (comp=%q codec=%q), want (auto, auto)",
					cfg.ValueLogCompression, cfg.ValueLogBlockCodec)
			}
		})

		t.Run("open_bare_env_codec_and_goal_transient", func(t *testing.T) {
			dir := t.TempDir()
			t.Setenv(envVlogBlockCodec, "zstd")
			t.Setenv(envCompressionGoal, "off")
			d, err := Open(Options{Dir: dir})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			if err := d.Close(); err != nil {
				t.Fatal(err)
			}
			cfg := mustLoadFormatConfigKV(t, dir)
			if cfg.ValueLogCompression != "auto" || cfg.ValueLogBlockCodec != "auto" {
				t.Fatalf("fresh bare Open with env codec+goal persisted (comp=%q codec=%q), want (auto, auto)",
					cfg.ValueLogCompression, cfg.ValueLogBlockCodec)
			}
		})

		t.Run("open_backend_env_compression_off", func(t *testing.T) {
			dir := t.TempDir()
			t.Setenv(envVlogCompression, "off")
			opts := OptionsFor(ProfileNoWALFast, dir)
			backend, closeFn, err := OpenBackend(opts)
			if err != nil {
				t.Fatalf("OpenBackend: %v", err)
			}
			_ = backend
			if err := closeFn(); err != nil {
				t.Fatalf("OpenBackend close: %v", err)
			}

			cfg := mustLoadFormatConfigKV(t, dir)
			if cfg.ValueLogCompression != "auto" || cfg.ValueLogBlockCodec != "auto" {
				t.Fatalf("fresh OpenBackend with %s=off persisted (comp=%q codec=%q), want (auto, auto)",
					envVlogCompression, cfg.ValueLogCompression, cfg.ValueLogBlockCodec)
			}

			t.Setenv(envVlogCompression, "")
			backend, closeFn, err = OpenBackend(Options{Dir: dir})
			if err != nil {
				t.Fatalf("OpenBackend bare reopen: %v", err)
			}
			_ = backend
			if err := closeFn(); err != nil {
				t.Fatalf("OpenBackend reopen close: %v", err)
			}
			cfg = mustLoadFormatConfigKV(t, dir)
			if cfg.ValueLogCompression != "auto" || cfg.ValueLogBlockCodec != "auto" {
				t.Fatalf("OpenBackend reopen after clearing env got (comp=%q codec=%q), want (auto, auto)",
					cfg.ValueLogCompression, cfg.ValueLogBlockCodec)
			}
		})
	})

	t.Run("r3_env_seed_runtime_explicit_profile_preserve_and_ignore_format_config", func(t *testing.T) {
		// 1) Env codec matching profile seed keeps CallerCodec=true for runtime
		//    while NonEnv* keeps format.json at "auto".
		t.Run("env_codec_matching_seed_preserves_caller_codec_and_non_env_auto", func(t *testing.T) {
			opts := OptionsFor(ProfileNoWALFast, t.TempDir())
			callerMode, callerCodec, callerPolicy, callerAllowLeafZSTD := resolveCallerValueLogExplicitness(opts)
			preEnv := opts
			t.Setenv(envVlogBlockCodec, "lz4")
			envMode, envCodec, envPolicy, _ := applyEnvValueLogCompressionOverrides(&opts)
			if !envCodec {
				t.Fatal("expected envCodec=true for TREEDB_VLOG_BLOCK_CODEC=lz4")
			}
			opts.ValueLogIntent = recordNonEnvValueLogFormat(preEnv, callerMode, callerCodec, callerPolicy, callerAllowLeafZSTD)
			opts.ValueLogIntent.CallerMode = envMode || callerMode
			opts.ValueLogIntent.CallerCodec = envCodec || callerCodec
			opts.ValueLogIntent.CallerPolicy = envPolicy || callerPolicy
			opts.ValueLogIntent.CallerAllowLeafZSTD = callerAllowLeafZSTD
			if !opts.ValueLogIntent.CallerCodec || !opts.ValueLogIntent.HasNonEnvFormat || opts.ValueLogIntent.NonEnvBlockCodec != ValueLogBlockAuto {
				t.Fatalf("unexpected ValueLogIntent provenance: %+v", opts.ValueLogIntent)
			}
		})

		// 2) Offline rewrite with ResolvedProfile set, persisted "off", and TREEDB_VLOG_COMPRESSION=auto
		//    must honor env "auto" (compressing data) without clobbering format.json.
		t.Run("offline_rewrite_resolved_profile_honors_env_auto_over_persisted_off", func(t *testing.T) {
			dir := t.TempDir()
			initOpts := OptionsFor(ProfileNoWALFast, dir)
			initOpts.ValueLog.PointerThreshold = 64
			initOpts.ValueLog.ForcePointers = true
			initOpts.ValueLog.Compression = ValueLogCompressionOff
			initOpts.ValueLogIntent.CallerMode = true
			d, err := Open(initOpts)
			if err != nil {
				t.Fatal(err)
			}
			val := bytes.Repeat([]byte("env-auto-over-persisted-off-payload-"), 64)
			for i := 0; i < 16; i++ {
				if err := d.Set([]byte(fmt.Sprintf("r%02d", i)), val); err != nil {
					_ = d.Close()
					t.Fatal(err)
				}
			}
			if err := d.Checkpoint(); err != nil {
				_ = d.Close()
				t.Fatal(err)
			}
			if err := d.Close(); err != nil {
				t.Fatal(err)
			}
			if cfg := mustLoadFormatConfigKV(t, dir); cfg.ValueLogCompression != "off" {
				t.Fatalf("initial format.json compression=%q, want off", cfg.ValueLogCompression)
			}

			t.Setenv(envVlogCompression, "auto")
			rwOpts := Options{
				Dir:             dir,
				ResolvedProfile: ProfileNoWALFast,
			}
			stats, err := ValueLogRewriteOffline(rwOpts)
			if err != nil {
				t.Fatalf("ValueLogRewriteOffline(env auto): %v", err)
			}
			if stats.BytesAfter*2 >= stats.BytesBefore {
				t.Fatalf("expected env auto to compress persisted off segments: stats=%+v", stats)
			}
			if cfg := mustLoadFormatConfigKV(t, dir); cfg.ValueLogCompression != "off" {
				t.Fatalf("env auto clobbered format.json to %q, want off", cfg.ValueLogCompression)
			}
		})

		// 3) applyResolvedProfile preserves prior CallerAllowLeafZSTD=true on bare Options.
		t.Run("apply_resolved_profile_preserves_prior_caller_allow_leaf_zstd", func(t *testing.T) {
			bare := Options{Dir: t.TempDir()}
			bare.ValueLogIntent.CallerAllowLeafZSTD = true
			bare.ValueLog.AllowOuterLeafZSTD = false
			if err := resolveOpenProfileOptions(&bare); err != nil {
				t.Fatal(err)
			}
			if !bare.ValueLogIntent.CallerAllowLeafZSTD {
				t.Fatalf("resolveOpenProfileOptions wiped prior CallerAllowLeafZSTD: %+v", bare.ValueLogIntent)
			}
			if bare.ValueLog.AllowOuterLeafZSTD {
				t.Fatal("expected AllowOuterLeafZSTD to remain false")
			}
		})

		// 4) Open and OpenBackend keep AllowOuterLeafZSTD=false when CallerAllowLeafZSTD=true
		//    and AllowOuterLeafZSTD=false under GoalWriteSpeed.
		t.Run("open_and_open_backend_keep_explicit_allow_leaf_zstd_false", func(t *testing.T) {
			for _, useBackend := range []bool{false, true} {
				dir := t.TempDir()
				// Seed persisted AllowOuterLeafZSTD=true.
				seedOpts := OptionsFor(ProfileNoWALFast, dir)
				seedOpts.ValueLog.AllowOuterLeafZSTD = true
				seedOpts.ValueLogIntent.CallerAllowLeafZSTD = true
				sd, err := Open(seedOpts)
				if err != nil {
					t.Fatal(err)
				}
				if err := sd.Close(); err != nil {
					t.Fatal(err)
				}

				reopenOpts := OptionsFor(ProfileNoWALFast, dir)
				reopenOpts.ValueLog.CompressionGoal = CompressionGoalWriteSpeed
				reopenOpts.ValueLog.AllowOuterLeafZSTD = false
				reopenOpts.ValueLogIntent.CallerAllowLeafZSTD = true
				if useBackend {
					_, closeFn, err := OpenBackend(reopenOpts)
					if err != nil {
						t.Fatalf("OpenBackend: %v", err)
					}
					if err := closeFn(); err != nil {
						t.Fatal(err)
					}
				} else {
					rd, err := Open(reopenOpts)
					if err != nil {
						t.Fatalf("Open: %v", err)
					}
					if err := rd.Close(); err != nil {
						t.Fatal(err)
					}
				}
				if cfg := mustLoadFormatConfigKV(t, dir); !cfg.AllowOuterLeafZSTD {
					t.Fatalf("useBackend=%v: transient AllowOuterLeafZSTD=false clobbered persisted true", useBackend)
				}
			}
		})

		// 5) Writable Open and OpenBackend with IgnoreFormatConfig=true + transient override
		//    must leave persisted format.json intact.
		t.Run("ignore_format_config_with_transient_override_preserves_format_json", func(t *testing.T) {
			for _, useBackend := range []bool{false, true} {
				dir := t.TempDir()
				seedOpts := OptionsFor(ProfileNoWALFast, dir)
				seedOpts.ValueLog.Compression = ValueLogCompressionOff
				seedOpts.ValueLogIntent.CallerMode = true
				sd, err := Open(seedOpts)
				if err != nil {
					t.Fatal(err)
				}
				if err := sd.Close(); err != nil {
					t.Fatal(err)
				}

				opts := OptionsFor(ProfileNoWALFast, dir)
				opts.IgnoreFormatConfig = true
				opts.ValueLog.Compression = ValueLogCompressionBlock
				opts.ValueLog.BlockCodec = ValueLogBlockMinLZ
				if useBackend {
					_, closeFn, err := OpenBackend(opts)
					if err != nil {
						t.Fatalf("OpenBackend(IgnoreFormatConfig): %v", err)
					}
					if err := closeFn(); err != nil {
						t.Fatal(err)
					}
				} else {
					rd, err := Open(opts)
					if err != nil {
						t.Fatalf("Open(IgnoreFormatConfig): %v", err)
					}
					if err := rd.Close(); err != nil {
						t.Fatal(err)
					}
				}
				if cfg := mustLoadFormatConfigKV(t, dir); cfg.ValueLogCompression != "off" {
					t.Fatalf("useBackend=%v: IgnoreFormatConfig+transient override clobbered format.json to %q, want off", useBackend, cfg.ValueLogCompression)
				}
			}
		})
	})

	t.Run("r4_env_off_beats_caller_storage_dense_goal", func(t *testing.T) {
		val := bytes.Repeat([]byte("env-off-beats-storage-dense-payload-"), 64)
		for _, useBackend := range []bool{false, true} {
			dir := t.TempDir()
			t.Setenv(envVlogCompression, "off")
			opts := OptionsFor(ProfileNoWALFast, dir)
			opts.ValueLog.CompressionGoal = CompressionGoalStorageDense
			opts.ValueLog.PointerThreshold = 64
			opts.ValueLog.ForcePointers = true
			if useBackend {
				// Seed pointer-backed data via Open first, then reopen via OpenBackend with env off + GoalStorageDense.
				sd, err := Open(opts)
				if err != nil {
					t.Fatalf("Open(seed): %v", err)
				}
				if err := sd.Set([]byte("k0"), val); err != nil {
					_ = sd.Close()
					t.Fatal(err)
				}
				if err := sd.Checkpoint(); err != nil {
					_ = sd.Close()
					t.Fatal(err)
				}
				if err := sd.Close(); err != nil {
					t.Fatal(err)
				}
				_, closeFn, err := OpenBackend(opts)
				if err != nil {
					t.Fatalf("OpenBackend: %v", err)
				}
				if err := closeFn(); err != nil {
					t.Fatal(err)
				}
			} else {
				d, err := Open(opts)
				if err != nil {
					t.Fatalf("Open: %v", err)
				}
				if err := d.Set([]byte("k0"), val); err != nil {
					_ = d.Close()
					t.Fatal(err)
				}
				if err := d.Checkpoint(); err != nil {
					_ = d.Close()
					t.Fatal(err)
				}
				if err := d.Close(); err != nil {
					t.Fatal(err)
				}
			}
			// Verify directly via helper that envMode preserves Off and clears Goal under GoalStorageDense.
			checkOpts := OptionsFor(ProfileNoWALFast, dir)
			checkOpts.ValueLog.CompressionGoal = CompressionGoalStorageDense
			envMode, envCodec, envPolicy, envGoal := applyEnvValueLogCompressionOverrides(&checkOpts)
			if err := applyCompressionGoalOptionsRespectingEnv(&checkOpts, envMode, envCodec, envPolicy, envGoal); err != nil {
				t.Fatal(err)
			}
			if checkOpts.ValueLog.Compression != ValueLogCompressionOff || checkOpts.ValueLog.CompressionGoal != CompressionGoalAuto {
				t.Fatalf("useBackend=%v: envMode=off overwritten to (comp=%v goal=%v)", useBackend, checkOpts.ValueLog.Compression, checkOpts.ValueLog.CompressionGoal)
			}
			// Offline rewrite with env off + caller GoalStorageDense must also stay uncompressed.
			rwOpts := OptionsFor(ProfileNoWALFast, dir)
			rwOpts.ValueLog.CompressionGoal = CompressionGoalStorageDense
			stats, err := ValueLogRewriteOffline(rwOpts)
			if err != nil {
				t.Fatalf("ValueLogRewriteOffline: %v", err)
			}
			if stats.BytesAfter < int64(len(val)) {
				t.Fatalf("useBackend=%v: expected uncompressed output under env off + GoalStorageDense, stats=%+v rawLen=%d", useBackend, stats, len(val))
			}
		}
	})

	t.Run("r5_env_codec_snappy_beats_caller_storage_dense_goal", func(t *testing.T) {
		val := bytes.Repeat([]byte("env-codec-snappy-beats-storage-dense-payload-"), 64)
		for _, useBackend := range []bool{false, true} {
			dir := t.TempDir()
			// Seed with ZSTD so ValueLogRewriteOffline must actively rewrite to Snappy.
			t.Setenv(envVlogBlockCodec, "zstd")
			seedOpts := OptionsFor(ProfileNoWALFast, dir)
			seedOpts.ValueLog.Compression = ValueLogCompressionBlock
			seedOpts.ValueLog.PointerThreshold = 64
			seedOpts.ValueLog.ForcePointers = true
			sd, err := Open(seedOpts)
			if err != nil {
				t.Fatalf("Open(seed): %v", err)
			}
			if err := sd.Set([]byte("k0"), val); err != nil {
				_ = sd.Close()
				t.Fatal(err)
			}
			if err := sd.Checkpoint(); err != nil {
				_ = sd.Close()
				t.Fatal(err)
			}
			if err := sd.Close(); err != nil {
				t.Fatal(err)
			}

			t.Setenv(envVlogBlockCodec, "snappy")
			opts := OptionsFor(ProfileNoWALFast, dir)
			opts.ValueLog.CompressionGoal = CompressionGoalStorageDense
			opts.ValueLog.PointerThreshold = 64
			opts.ValueLog.ForcePointers = true
			if useBackend {
				_, closeFn, err := OpenBackend(opts)
				if err != nil {
					t.Fatalf("OpenBackend: %v", err)
				}
				if err := closeFn(); err != nil {
					t.Fatal(err)
				}
			} else {
				d, err := Open(opts)
				if err != nil {
					t.Fatalf("Open: %v", err)
				}
				if err := d.Close(); err != nil {
					t.Fatal(err)
				}
			}

			checkOpts := OptionsFor(ProfileNoWALFast, dir)
			checkOpts.ValueLog.CompressionGoal = CompressionGoalStorageDense
			envMode, envCodec, envPolicy, envGoal := applyEnvValueLogCompressionOverrides(&checkOpts)
			if err := applyCompressionGoalOptionsRespectingEnv(&checkOpts, envMode, envCodec, envPolicy, envGoal); err != nil {
				t.Fatal(err)
			}
			if checkOpts.ValueLog.BlockCodec != ValueLogBlockSnappy || checkOpts.ValueLog.CompressionGoal != CompressionGoalAuto {
				t.Fatalf("useBackend=%v: envCodec=snappy overwritten to (codec=%v goal=%v)", useBackend, checkOpts.ValueLog.BlockCodec, checkOpts.ValueLog.CompressionGoal)
			}

			rwOpts := OptionsFor(ProfileNoWALFast, dir)
			rwOpts.ValueLog.Compression = ValueLogCompressionBlock
			rwOpts.ValueLog.CompressionGoal = CompressionGoalStorageDense
			if _, err := ValueLogRewriteOffline(rwOpts); err != nil {
				t.Fatalf("ValueLogRewriteOffline: %v", err)
			}
			vlogDir := db.ValueLogDirPath(dir)
			entries, err := os.ReadDir(vlogDir)
			if err != nil {
				t.Fatal(err)
			}
			totalCompressed, totalSnappy, totalNonSnappy, totalDict := 0, 0, 0, 0
			for _, e := range entries {
				if e.IsDir() || !strings.HasSuffix(e.Name(), ".log") {
					continue
				}
				data, readErr := os.ReadFile(filepath.Join(vlogDir, e.Name()))
				if readErr != nil {
					t.Fatal(readErr)
				}
				off := 0
				for off+valuelog.HeaderSize <= len(data) {
					valLen := int(binary.LittleEndian.Uint32(data[off+16 : off+20]))
					end := off + valuelog.HeaderSize + valLen
					if valLen <= 0 || end > len(data) {
						break
					}
					if data[off+5]&1 != 0 {
						hdr, _, _, _, decErr := valuelog.DecodeFrame(data[off+valuelog.HeaderSize : end])
						if decErr != nil {
							t.Fatalf("DecodeFrame(%s@%d): %v", e.Name(), off, decErr)
						}
						if hdr.DictID != 0 {
							totalDict++
						}
						if hdr.Flags&valuelog.FrameFlagCompressed != 0 {
							totalCompressed++
							if valuelog.BlockCodec(hdr.Reserved) == valuelog.BlockCodecSnappy {
								totalSnappy++
							} else {
								totalNonSnappy++
							}
						}
					}
					off = end
				}
			}
			if totalCompressed == 0 || totalDict != 0 || totalNonSnappy != 0 || totalSnappy != totalCompressed {
				t.Fatalf("useBackend=%v: expected Snappy frames only under env codec snappy + GoalStorageDense: compressed=%d snappy=%d non_snappy=%d dict=%d",
					useBackend, totalCompressed, totalSnappy, totalNonSnappy, totalDict)
			}
		}
	})

	t.Run("r5_ignore_format_config_recovers_unknown_codec", func(t *testing.T) {
		for _, useBackend := range []bool{false, true} {
			dir := t.TempDir()
			seedOpts := OptionsFor(ProfileNoWALFast, dir)
			sd, err := Open(seedOpts)
			if err != nil {
				t.Fatalf("Open(seed): %v", err)
			}
			if err := sd.Close(); err != nil {
				t.Fatal(err)
			}
			origCfg := mustLoadFormatConfigKV(t, dir)

			cfgPath := filepath.Join(dir, "format.json")
			raw, err := os.ReadFile(cfgPath)
			if err != nil {
				t.Fatal(err)
			}
			var doc map[string]any
			dec := json.NewDecoder(bytes.NewReader(raw))
			dec.UseNumber()
			if err := dec.Decode(&doc); err != nil {
				t.Fatal(err)
			}
			doc["vlog_block_codec"] = "unknown_future_codec"
			delete(doc, "integrity_sha256")
			corrupt, err := json.MarshalIndent(doc, "", "  ")
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(cfgPath, corrupt, 0o600); err != nil {
				t.Fatal(err)
			}
			if _, _, err := db.LoadFormatConfig(dir); err == nil || !strings.Contains(err.Error(), "unsupported vlog_block_codec") {
				t.Fatalf("expected LoadFormatConfig error for unknown codec, got %v", err)
			}

			// Conflicting durability profile must still fail closed even with IgnoreFormatConfig.
			badProfileOpts := OptionsFor(ProfileCommandWALDurable, dir)
			badProfileOpts.IgnoreFormatConfig = true
			if useBackend {
				if _, closeFn, err := OpenBackend(badProfileOpts); err == nil {
					_ = closeFn()
					t.Fatalf("useBackend=%v: expected durability profile conflict error", useBackend)
				}
			} else {
				if d, err := Open(badProfileOpts); err == nil {
					_ = d.Close()
					t.Fatalf("useBackend=%v: expected durability profile conflict error", useBackend)
				}
			}

			// Matching durability profile with IgnoreFormatConfig recovers and preserves identity/profile.
			recoverOpts := OptionsFor(ProfileNoWALFast, dir)
			recoverOpts.IgnoreFormatConfig = true
			recoverOpts.ValueLog.BlockCodec = ValueLogBlockAuto
			if useBackend {
				_, closeFn, err := OpenBackend(recoverOpts)
				if err != nil {
					t.Fatalf("OpenBackend(IgnoreFormatConfig): %v", err)
				}
				if err := closeFn(); err != nil {
					t.Fatal(err)
				}
			} else {
				rd, err := Open(recoverOpts)
				if err != nil {
					t.Fatalf("Open(IgnoreFormatConfig): %v", err)
				}
				if err := rd.Close(); err != nil {
					t.Fatal(err)
				}
			}
			repaired := mustLoadFormatConfigKV(t, dir)
			if repaired.ValueLogBlockCodec != "auto" {
				t.Fatalf("useBackend=%v: repaired vlog_block_codec=%q, want auto", useBackend, repaired.ValueLogBlockCodec)
			}
			if repaired.DurabilityProfile != origCfg.DurabilityProfile {
				t.Fatalf("useBackend=%v: repaired durability_profile=%q, want %q", useBackend, repaired.DurabilityProfile, origCfg.DurabilityProfile)
			}
			if repaired.StoreID != origCfg.StoreID {
				t.Fatalf("useBackend=%v: repaired store_id=%d, want %d", useBackend, repaired.StoreID, origCfg.StoreID)
			}
		}
	})
}
