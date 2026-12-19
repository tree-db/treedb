package kv

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"treedb.dev/engine/db"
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
}
