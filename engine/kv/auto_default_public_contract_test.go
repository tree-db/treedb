package kv

import (
	"bytes"
	"context"
	"fmt"
	"testing"
)

func clearCompressionEnvForContractTest(t *testing.T) {
	t.Helper()
	for _, key := range []string{
		envCompressionGoal,
		envVlogCompression,
		envVlogAutoPolicy,
		envVlogBlockCodec,
		envVlogDictEnable,
		envVlogDictTrainBytes,
		envVlogHotMinLZ,
		envLeafVlogHotMinLZ,
	} {
		t.Setenv(key, "")
	}
}

func TestAutoDefaultPublicContract(t *testing.T) {
	clearCompressionEnvForContractTest(t)

	t.Run("constructors_inherit_auto_without_implicit_vetoes", func(t *testing.T) {
		profiles := []Profile{
			ProfileCommandWALDurable,
			ProfileCommandWALRelaxed,
			ProfileNoWALFast,
			ProfileDurable,
			ProfileWALOnFast,
			ProfileFast,
		}
		for _, prof := range profiles {
			t.Run(string(prof), func(t *testing.T) {
				dir := t.TempDir()
				for _, tc := range []struct {
					name string
					opts Options
				}{
					{name: "OptionsFor", opts: OptionsFor(prof, dir)},
					{name: "OptionsForSemantic", opts: OptionsForSemantic(prof, dir)},
					{name: "OptionsForEmbedded", opts: OptionsForEmbedded(prof, dir)},
				} {
					if tc.opts.ValueLog.Compression != ValueLogCompressionAuto {
						t.Fatalf("%s(%q): Compression=%v, want ValueLogCompressionAuto (%v)",
							tc.name, prof, tc.opts.ValueLog.Compression, ValueLogCompressionAuto)
					}
					if tc.opts.ValueLog.BlockCodec != ValueLogBlockAuto {
						t.Fatalf("%s(%q): BlockCodec=%v, want ValueLogBlockAuto (%v)",
							tc.name, prof, tc.opts.ValueLog.BlockCodec, ValueLogBlockAuto)
					}
					if tc.opts.ValueLog.DictTrain.TrainBytes != 0 {
						t.Fatalf("%s(%q): DictTrain.TrainBytes=%d, want 0 (no implicit veto)",
							tc.name, prof, tc.opts.ValueLog.DictTrain.TrainBytes)
					}
				}
			})
		}

		benchOpts := OptionsForBenchmark(ProfileBenchUnsafe, t.TempDir())
		if benchOpts.ValueLog.Compression != ValueLogCompressionAuto {
			t.Fatalf("OptionsForBenchmark(bench_unsafe): Compression=%v, want auto", benchOpts.ValueLog.Compression)
		}
		if benchOpts.ValueLog.BlockCodec != ValueLogBlockAuto {
			t.Fatalf("OptionsForBenchmark(bench_unsafe): BlockCodec=%v, want auto", benchOpts.ValueLog.BlockCodec)
		}
		if benchOpts.ValueLog.DictTrain.TrainBytes != 0 {
			t.Fatalf("OptionsForBenchmark(bench_unsafe): DictTrain.TrainBytes=%d, want 0", benchOpts.ValueLog.DictTrain.TrainBytes)
		}
	})

	t.Run("explicit_opt_outs_remain_honored", func(t *testing.T) {
		for _, prof := range []Profile{ProfileCommandWALDurable, ProfileCommandWALRelaxed, ProfileNoWALFast} {
			t.Run(string(prof), func(t *testing.T) {
				offDir := t.TempDir()
				offOpts := OptionsFor(prof, offDir)
				offOpts.ValueLog.Compression = ValueLogCompressionOff
				d, err := Open(offOpts)
				if err != nil {
					t.Fatalf("Open(Off): %v", err)
				}
				if err := d.Close(); err != nil {
					t.Fatalf("Close(Off): %v", err)
				}
				if cfg := mustLoadFormatConfigKV(t, offDir); cfg.ValueLogCompression != "off" {
					t.Fatalf("format.json compression=%q, want off", cfg.ValueLogCompression)
				}

				noDictOpts := Options{Dir: t.TempDir()}
				DisableValueLogDictCompression(&noDictOpts)
				ApplyProfile(&noDictOpts, prof)
				if noDictOpts.ValueLog.DictTrain.TrainBytes != -1 {
					t.Fatalf("ApplyProfile overwrote explicit TrainBytes=-1 with %d", noDictOpts.ValueLog.DictTrain.TrainBytes)
				}

				for _, codec := range []ValueLogBlockCodec{
					ValueLogBlockSnappy,
					ValueLogBlockLZ4,
					ValueLogBlockZSTD,
					ValueLogBlockMinLZ,
				} {
					codecOpts := Options{Dir: t.TempDir()}
					codecOpts.ValueLog.Compression = ValueLogCompressionBlock
					codecOpts.ValueLog.BlockCodec = codec
					ApplyProfile(&codecOpts, prof)
					if codecOpts.ValueLog.Compression != ValueLogCompressionBlock || codecOpts.ValueLog.BlockCodec != codec {
						t.Fatalf("ApplyProfile(%q) overwrote explicit block codec %v with (%v,%v)",
							prof, codec, codecOpts.ValueLog.Compression, codecOpts.ValueLog.BlockCodec)
					}
				}
			})
		}
	})

	t.Run("bare_open_point_batch_reopen_maintenance_reader_parity", func(t *testing.T) {
		dir := t.TempDir()
		d, err := Open(Options{Dir: dir})
		if err != nil {
			t.Fatalf("Open bare: %v", err)
		}

		expected := make(map[string][]byte, 65)
		ptKey := "point-key"
		ptVal := bytes.Repeat([]byte(`{"kind":"point","msg":"auto-default-contract-payload"}`), 16)
		if err := d.Set([]byte(ptKey), ptVal); err != nil {
			_ = d.Close()
			t.Fatalf("Set: %v", err)
		}
		expected[ptKey] = ptVal

		b := d.NewBatch()
		for i := 0; i < 64; i++ {
			k := fmt.Sprintf("batch-%03d", i)
			v := bytes.Repeat([]byte(fmt.Sprintf(`{"idx":%d,"kind":"batch","payload":"auto-default-contract"}`, i)), 12)
			if err := b.Set([]byte(k), v); err != nil {
				_ = b.Close()
				_ = d.Close()
				t.Fatalf("batch.Set(%s): %v", k, err)
			}
			expected[k] = v
		}
		if err := b.Write(); err != nil {
			_ = b.Close()
			_ = d.Close()
			t.Fatalf("batch.Write: %v", err)
		}
		if err := b.Close(); err != nil {
			_ = d.Close()
			t.Fatalf("batch.Close: %v", err)
		}
		if err := d.Checkpoint(); err != nil {
			_ = d.Close()
			t.Fatalf("Checkpoint: %v", err)
		}
		if _, err := d.ValueLogRewriteOnline(context.Background(), ValueLogRewriteOnlineOptions{BatchSize: 16}); err != nil {
			_ = d.Close()
			t.Fatalf("ValueLogRewriteOnline: %v", err)
		}
		if _, err := d.ValueLogGC(context.Background(), ValueLogGCOptions{}); err != nil {
			_ = d.Close()
			t.Fatalf("ValueLogGC: %v", err)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		cfg := mustLoadFormatConfigKV(t, dir)
		if cfg.ValueLogCompression != "auto" || cfg.ValueLogBlockCodec != "auto" {
			t.Fatalf("format.json=(%q,%q), want (auto,auto)", cfg.ValueLogCompression, cfg.ValueLogBlockCodec)
		}

		reopen, err := Open(Options{Dir: dir})
		if err != nil {
			t.Fatalf("Reopen: %v", err)
		}
		for k, want := range expected {
			got, err := reopen.Get([]byte(k))
			if err != nil || !bytes.Equal(got, want) {
				_ = reopen.Close()
				t.Fatalf("Reopen Get(%s): err=%v len=%d want=%d", k, err, len(got), len(want))
			}
		}
		if err := reopen.Close(); err != nil {
			t.Fatalf("Close reopen: %v", err)
		}

		ro, err := Open(Options{Dir: dir, ReadOnly: true})
		if err != nil {
			t.Fatalf("Open ReadOnly: %v", err)
		}
		defer ro.Close()
		for k, want := range expected {
			got, err := ro.Get([]byte(k))
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("ReadOnly Get(%s): err=%v len=%d want=%d", k, err, len(got), len(want))
			}
		}
	})
}
