package db

import (
	"bytes"
	"testing"

	"treedb.dev/internal/valuelog"
)

func TestAutoIntentCompatibility(t *testing.T) {
	// Accepted #652 contract:
	//   ValueLogBlockAuto   == 0 (unset/inherited sentinel; never a wire tag)
	//   ValueLogBlockSnappy == 1 (explicit; distinct from 0)
	//   ValueLogBlockLZ4    == 2
	//   ValueLogBlockZSTD   == 3
	//   ValueLogBlockMinLZ  == 4
	if ValueLogBlockAuto != 0 ||
		ValueLogBlockSnappy != 1 ||
		ValueLogBlockLZ4 != 2 ||
		ValueLogBlockZSTD != 3 ||
		ValueLogBlockMinLZ != 4 {
		t.Fatalf("unexpected ValueLogBlockCodec enum identities: auto=%d snappy=%d lz4=%d zstd=%d minlz=%d",
			ValueLogBlockAuto, ValueLogBlockSnappy, ValueLogBlockLZ4, ValueLogBlockZSTD, ValueLogBlockMinLZ)
	}

	// Single resolver table: unset/inherited Auto, explicit codecs, and invalid values.
	cases := []struct {
		name     string
		codec    ValueLogBlockCodec
		fallback ValueLogBlockCodec
		want     ValueLogBlockCodec
		wantErr  bool
	}{
		{name: "auto_with_zstd_fallback", codec: ValueLogBlockAuto, fallback: ValueLogBlockZSTD, want: ValueLogBlockZSTD},
		{name: "auto_with_lz4_fallback", codec: ValueLogBlockAuto, fallback: ValueLogBlockLZ4, want: ValueLogBlockLZ4},
		{name: "auto_with_auto_fallback_defaults_snappy", codec: ValueLogBlockAuto, fallback: ValueLogBlockAuto, want: ValueLogBlockSnappy},
		{name: "auto_with_invalid_fallback_defaults_snappy", codec: ValueLogBlockAuto, fallback: ValueLogBlockCodec(99), want: ValueLogBlockSnappy},
		{name: "explicit_snappy_ignores_zstd_fallback", codec: ValueLogBlockSnappy, fallback: ValueLogBlockZSTD, want: ValueLogBlockSnappy},
		{name: "explicit_lz4_ignores_zstd_fallback", codec: ValueLogBlockLZ4, fallback: ValueLogBlockZSTD, want: ValueLogBlockLZ4},
		{name: "explicit_zstd_ignores_lz4_fallback", codec: ValueLogBlockZSTD, fallback: ValueLogBlockLZ4, want: ValueLogBlockZSTD},
		{name: "explicit_minlz_ignores_zstd_fallback", codec: ValueLogBlockMinLZ, fallback: ValueLogBlockZSTD, want: ValueLogBlockMinLZ},
		{name: "invalid_codec_5", codec: ValueLogBlockCodec(5), fallback: ValueLogBlockZSTD, wantErr: true},
		{name: "invalid_codec_255", codec: ValueLogBlockCodec(255), fallback: ValueLogBlockSnappy, wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ResolveValueLogBlockCodec(tc.codec, tc.fallback)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error for codec=%d, got %d", tc.codec, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("got=%d, want=%d", got, tc.want)
			}
		})
	}

	// Wire conversion never leaks ValueLogBlockAuto (0) onto compressed block wire tags.
	wireCases := []struct {
		in   ValueLogBlockCodec
		want valuelog.BlockCodec
	}{
		{in: ValueLogBlockAuto, want: valuelog.BlockCodecSnappy},
		{in: ValueLogBlockSnappy, want: valuelog.BlockCodecSnappy},
		{in: ValueLogBlockLZ4, want: valuelog.BlockCodecLZ4},
		{in: ValueLogBlockZSTD, want: valuelog.BlockCodecZSTD},
		{in: ValueLogBlockMinLZ, want: valuelog.BlockCodecMinLZ},
	}
	for _, tc := range wireCases {
		if got := valuelogBlockCodecFromDB(tc.in); got != tc.want {
			t.Fatalf("valuelogBlockCodecFromDB(%d) = %d, want %d", tc.in, got, tc.want)
		}
		if got := valuelogBlockCodecFromDB(tc.in); got == valuelog.BlockCodecNone {
			t.Fatalf("valuelogBlockCodecFromDB(%d) leaked wire BlockCodecNone", tc.in)
		}
	}

	// On-disk format string helper emits concrete codec strings (no "codec_0").
	if got := formatValueLogBlockCodec(ValueLogBlockAuto); got != "snappy" {
		t.Fatalf("formatValueLogBlockCodec(ValueLogBlockAuto) = %q, want %q", got, "snappy")
	}

	// Low-level Open accepts Auto (0) and explicit Snappy/LZ4/ZSTD/MinLZ, and rejects invalid codec values.
	badOpts := Options{Dir: t.TempDir()}
	badOpts.ValueLog.BlockCodec = ValueLogBlockCodec(5)
	if bad, err := Open(badOpts); err == nil {
		_ = bad.Close()
		t.Fatalf("expected error opening low-level db with invalid BlockCodec=5")
	}

	// Round-trip low-level Open -> Set -> Get -> Checkpoint -> Close -> Reopen with Block+Auto and Block+Snappy.
	for _, tc := range []struct {
		name  string
		codec ValueLogBlockCodec
	}{
		{name: "block_auto_sentinel", codec: ValueLogBlockAuto},
		{name: "block_explicit_snappy", codec: ValueLogBlockSnappy},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			opts := Options{Dir: dir}
			opts.ValueLog.Compression = ValueLogCompressionBlock
			opts.ValueLog.BlockCodec = tc.codec

			d, err := Open(opts)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			val := bytes.Repeat([]byte("auto-intent-db"), 4)
			if err := d.Set([]byte("k1"), val); err != nil {
				_ = d.Close()
				t.Fatalf("Set: %v", err)
			}
			if err := d.Checkpoint(); err != nil {
				_ = d.Close()
				t.Fatalf("Checkpoint: %v", err)
			}
			if err := d.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			d2, err := Open(opts)
			if err != nil {
				t.Fatalf("Reopen: %v", err)
			}
			defer func() { _ = d2.Close() }()
			got, err := d2.Get([]byte("k1"))
			if err != nil || !bytes.Equal(got, val) {
				t.Fatalf("Get(k1): err=%v len=%d want=%d", err, len(got), len(val))
			}
		})
	}
}
