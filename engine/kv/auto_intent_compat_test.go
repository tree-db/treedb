package kv

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"treedb.dev/internal/valuelog"
)

func TestAutoIntentCompatibility_ProfilesAndOpen(t *testing.T) {
	// 1) Explicit ValueLogBlockSnappy (1) is NOT overwritten by profiles.
	for _, profile := range []Profile{ProfileCommandWALDurable, ProfileCommandWALRelaxed, ProfileNoWALFast} {
		dir := t.TempDir()
		opts := Options{Dir: dir}
		opts.ValueLog.Compression = ValueLogCompressionBlock
		opts.ValueLog.BlockCodec = ValueLogBlockSnappy
		applyResolvedProfile(&opts, profile, false)
		if opts.ValueLog.BlockCodec != ValueLogBlockSnappy {
			t.Fatalf("profile %q overwrote explicit ValueLogBlockSnappy with %d", profile, opts.ValueLog.BlockCodec)
		}
	}

	// 2) Unset ValueLogBlockAuto (0) stays Auto across profiles (no implicit fixed codec).
	for _, profile := range []Profile{ProfileNoWALFast, ProfileCommandWALDurable, ProfileCommandWALRelaxed} {
		o := Options{Dir: t.TempDir()}
		applyResolvedProfile(&o, profile, false)
		if o.ValueLog.BlockCodec != ValueLogBlockAuto {
			t.Fatalf("%s inherited codec=%d, want Auto (%d)", profile, o.ValueLog.BlockCodec, ValueLogBlockAuto)
		}
		if o.ValueLog.DictTrain.TrainBytes != 0 {
			t.Fatalf("%s inherited DictTrain.TrainBytes=%d, want 0 (dict training eligible)", profile, o.ValueLog.DictTrain.TrainBytes)
		}
	}

	// 3) Invalid enum values fail closed BEFORE creating dir, lock, or writer.
	invalidCases := []struct {
		name   string
		mutate func(*Options)
	}{
		{name: "bad_block_codec", mutate: func(o *Options) { o.ValueLog.BlockCodec = ValueLogBlockCodec(5) }},
		{name: "bad_compression_mode", mutate: func(o *Options) { o.ValueLog.Compression = ValueLogCompressionMode(99) }},
		{name: "bad_compression_goal", mutate: func(o *Options) { o.ValueLog.CompressionGoal = CompressionGoal(99) }},
		{name: "bad_auto_policy", mutate: func(o *Options) { o.ValueLog.AutoPolicy = ValueLogAutoPolicy(99) }},
		{name: "bad_generation_policy", mutate: func(o *Options) { o.ValueLog.Generational.Policy = ValueLogGenerationPolicy(99) }},
		{name: "bad_durability", mutate: func(o *Options) { o.Durability = DurabilityMode(99) }},
		{name: "bad_read_integrity", mutate: func(o *Options) { o.ValueLog.ReadIntegrity = IntegrityMode(99) }},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			nonExistent := filepath.Join(t.TempDir(), "must-not-exist")
			opts := Options{Dir: nonExistent}
			tc.mutate(&opts)
			d, err := Open(opts)
			if err == nil {
				_ = d.Close()
				t.Fatalf("%s: Open unexpectedly succeeded", tc.name)
			}
			if _, statErr := os.Stat(nonExistent); !os.IsNotExist(statErr) {
				t.Fatalf("%s: Open created directory %s before rejecting invalid enum (statErr=%v)", tc.name, nonExistent, statErr)
			}
		})
	}

	// 4) Full public lifecycle: Open -> Set -> batch -> Get -> Checkpoint -> Close -> Reopen
	// across Auto (0), Off, Block+Snappy (1), Dict, and concrete MinLZ/LZ4/ZSTD in Auto.
	// Verify no compressed frame carries wire tag 0 (BlockCodecNone) when non-dict.
	matrix := []struct {
		name  string
		setup func(*Options)
	}{
		{name: "inherited_auto_zero", setup: func(o *Options) {
			o.ValueLog.Compression = 0
			o.ValueLog.BlockCodec = ValueLogBlockAuto
		}},
		{name: "explicit_off", setup: func(o *Options) {
			o.ValueLog.Compression = ValueLogCompressionOff
		}},
		{name: "explicit_block_snappy", setup: func(o *Options) {
			o.ValueLog.Compression = ValueLogCompressionBlock
			o.ValueLog.BlockCodec = ValueLogBlockSnappy
		}},
		{name: "auto_with_lz4", setup: func(o *Options) {
			o.ValueLog.Compression = ValueLogCompressionAuto
			o.ValueLog.BlockCodec = ValueLogBlockLZ4
		}},
		{name: "auto_with_zstd", setup: func(o *Options) {
			o.ValueLog.Compression = ValueLogCompressionAuto
			o.ValueLog.BlockCodec = ValueLogBlockZSTD
		}},
		{name: "auto_with_minlz", setup: func(o *Options) {
			o.ValueLog.Compression = ValueLogCompressionAuto
			o.ValueLog.BlockCodec = ValueLogBlockMinLZ
		}},
		{name: "dict_with_auto_codec", setup: func(o *Options) {
			o.ValueLog.Compression = ValueLogCompressionDict
			o.ValueLog.BlockCodec = ValueLogBlockAuto
		}},
	}
	for _, tc := range matrix {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			opts := OptionsFor(ProfileNoWALFast, dir)
			opts.ValueLog.PointerThreshold = 64
			opts.ValueLog.ForcePointers = true
			tc.setup(&opts)

			d, err := Open(opts)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			val := bytes.Repeat([]byte(fmt.Sprintf(`{"case":%q,"msg":"auto-intent-parity-payload"}`, tc.name)), 16)
			if err := d.Set([]byte("single"), val); err != nil {
				_ = d.Close()
				t.Fatalf("Set: %v", err)
			}
			b := d.NewBatch()
			for i := 0; i < 32; i++ {
				if err := b.Set([]byte(fmt.Sprintf("batch-%03d", i)), val); err != nil {
					_ = b.Close()
					_ = d.Close()
					t.Fatalf("batch.Set: %v", err)
				}
			}
			if err := b.Write(); err != nil {
				_ = b.Close()
				_ = d.Close()
				t.Fatalf("batch.Write: %v", err)
			}
			_ = b.Close()
			if err := d.Checkpoint(); err != nil {
				_ = d.Close()
				t.Fatalf("Checkpoint: %v", err)
			}
			if err := d.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			// Verify no non-dict compressed frame on disk carries wire tag 0 (sentinel leak).
			assertNoSentinelOnWire(t, filepath.Join(dir, "value_vlog"))

			d2, err := Open(opts)
			if err != nil {
				t.Fatalf("Reopen: %v", err)
			}
			defer func() { _ = d2.Close() }()
			got, err := d2.Get([]byte("single"))
			if err != nil || !bytes.Equal(got, val) {
				t.Fatalf("reopen Get(single): err=%v len=%d want=%d", err, len(got), len(val))
			}
			got, err = d2.Get([]byte("batch-017"))
			if err != nil || !bytes.Equal(got, val) {
				t.Fatalf("reopen Get(batch-017): err=%v len=%d want=%d", err, len(got), len(val))
			}
		})
	}
}

func assertNoSentinelOnWire(t *testing.T, vlogDir string) {
	t.Helper()
	entries, err := os.ReadDir(vlogDir)
	if err != nil {
		if os.IsNotExist(err) {
			return
		}
		t.Fatalf("ReadDir(%s): %v", vlogDir, err)
	}
	for _, e := range entries {
		if e.IsDir() || filepath.Ext(e.Name()) != ".log" {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(vlogDir, e.Name()))
		if err != nil {
			t.Fatalf("ReadFile(%s): %v", e.Name(), err)
		}
		off := 0
		for off+valuelog.HeaderSize <= len(raw) {
			flags := raw[off+5]
			valLen := int(binary.LittleEndian.Uint32(raw[off+16 : off+20]))
			if off+valuelog.HeaderSize+valLen > len(raw) {
				break
			}
			if flags&1 != 0 && valLen >= valuelog.FrameHeaderSize {
				fh, _, _, _, err := valuelog.DecodeFrame(raw[off+valuelog.HeaderSize : off+valuelog.HeaderSize+valLen])
				if err == nil && fh.Flags&valuelog.FrameFlagCompressed != 0 && fh.DictID == 0 && fh.Reserved == 0 {
					t.Fatalf("segment %s contains compressed non-dict frame with wire tag 0", e.Name())
				}
			}
			off += valuelog.HeaderSize + valLen
		}
	}
}

func BenchmarkAutoIntentOpenAndSetAllocs(b *testing.B) {
	val := bytes.Repeat([]byte("bench-payload-auto-intent-"), 16)
	b.Run("set_steady_state_snappy", func(b *testing.B) {
		opts := OptionsFor(ProfileNoWALFast, b.TempDir())
		opts.ValueLog.Compression = ValueLogCompressionBlock
		opts.ValueLog.BlockCodec = ValueLogBlockSnappy
		d, err := Open(opts)
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = d.Close() }()
		key := []byte("bench-key")
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := d.Set(key, val); err != nil {
				b.Fatal(err)
			}
		}
	})
}
