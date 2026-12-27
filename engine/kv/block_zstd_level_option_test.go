package kv

import (
	"bytes"
	"context"
	"fmt"
	"testing"
)

func TestValueLogBlockZSTDLevel_EndToEndAndEnv(t *testing.T) {
	t.Run("env_override", func(t *testing.T) {
		t.Setenv(envVlogBlockZstdLevel, "best")
		opts := OptionsFor(ProfileCommandWALRelaxed, t.TempDir())
		applyEnvMaintenanceOverrides(&opts)
		if opts.ValueLog.BlockZSTDLevel != ZSTDLevelBest {
			t.Fatalf("BlockZSTDLevel=%v want %v", opts.ValueLog.BlockZSTDLevel, ZSTDLevelBest)
		}
	})

	t.Run("best_compression_compact_and_reopen", func(t *testing.T) {
		dir := t.TempDir()
		opts := OptionsFor(ProfileCommandWALRelaxed, dir)
		opts.ValueLog.BlockCodec = ValueLogBlockZSTD
		opts.ValueLog.BlockZSTDLevel = ZSTDLevelBest
		opts.ValueLog.AllowOuterLeafZSTD = true

		d, err := Open(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		val := bytes.Repeat([]byte("treedb-zstd-best-level-payload-"), 64)
		for i := 0; i < 64; i++ {
			k := []byte(fmt.Sprintf("k/%04d", i))
			if err := d.Set(k, val); err != nil {
				_ = d.Close()
				t.Fatalf("Set(%s): %v", k, err)
			}
		}
		if err := d.Checkpoint(); err != nil {
			_ = d.Close()
			t.Fatalf("Checkpoint: %v", err)
		}
		if _, err := d.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageFull}); err != nil {
			_ = d.Close()
			t.Fatalf("CompactStorage: %v", err)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		d2, err := Open(opts)
		if err != nil {
			t.Fatalf("Reopen: %v", err)
		}
		defer func() { _ = d2.Close() }()
		for i := 0; i < 64; i++ {
			k := []byte(fmt.Sprintf("k/%04d", i))
			got, err := d2.Get(k)
			if err != nil {
				t.Fatalf("Get(%s): %v", k, err)
			}
			if !bytes.Equal(got, val) {
				t.Fatalf("Get(%s) mismatch", k)
			}
		}
	})
}
