package db

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

func TestAutoIntentRoundTrip(t *testing.T) {
	// 1) format/parse unambiguous "auto" sentinel and empty/missing fallback.
	if got := formatValueLogBlockCodec(ValueLogBlockAuto); got != "auto" {
		t.Fatalf("formatValueLogBlockCodec(ValueLogBlockAuto) = %q, want %q", got, "auto")
	}
	if got, ok := parseValueLogBlockCodec("auto"); !ok || got != ValueLogBlockAuto {
		t.Fatalf("parseValueLogBlockCodec(\"auto\") = (%d, %v), want (%d, true)", got, ok, ValueLogBlockAuto)
	}
	if got, ok := parseValueLogBlockCodec(""); !ok || got != ValueLogBlockAuto {
		t.Fatalf("parseValueLogBlockCodec(\"\") = (%d, %v), want (%d, true)", got, ok, ValueLogBlockAuto)
	}

	// 2) compresspolicyIntentFromOptions never turns inherited Auto into fake explicit pins.
	autoIntent := compresspolicyIntentFromOptions(
		compresspolicy.TierGen1WarmRewrite,
		CompressionGoalAuto,
		DurabilityDurable,
		ValueLogCompressionAuto,
		ValueLogAutoBalanced,
		ValueLogBlockAuto,
		false,
		false,
	)
	if autoIntent.Override.HasMode || autoIntent.Override.HasBlockCodec || autoIntent.Override.HasAutoPolicy {
		t.Fatalf("inherited Auto turned into fake explicit pins: HasMode=%v HasBlockCodec=%v HasAutoPolicy=%v",
			autoIntent.Override.HasMode, autoIntent.Override.HasBlockCodec, autoIntent.Override.HasAutoPolicy)
	}
	if autoIntent.Override.BlockCodec != valuelog.BlockCodecNone {
		t.Fatalf("inherited Auto BlockCodec=%v, want BlockCodecNone", autoIntent.Override.BlockCodec)
	}

	// Explicit pins preserve exact Has* flags and concrete wire codecs.
	pinIntent := compresspolicyIntentFromOptions(
		compresspolicy.TierGen1WarmRewrite,
		CompressionGoalAuto,
		DurabilityDurable,
		ValueLogCompressionBlock,
		ValueLogAutoSize,
		ValueLogBlockSnappy,
		false,
		false,
	)
	if !pinIntent.Override.HasMode || pinIntent.Override.Mode != compresspolicy.ModeBlock ||
		!pinIntent.Override.HasBlockCodec || pinIntent.Override.BlockCodec != valuelog.BlockCodecSnappy ||
		!pinIntent.Override.HasAutoPolicy || pinIntent.Override.AutoPolicy != compresspolicy.AutoPolicySize {
		t.Fatalf("explicit pins lost in compresspolicyIntentFromOptions: %+v", pinIntent.Override)
	}

	// 3) ApplyIndexFormatToOptions remains strictly index-only.
	idxCfg := FormatConfig{
		IndexOuterLeavesInValueLog: true,
		LeafPrefixCompression:      true,
		ValueLogCompression:        "off",
		ValueLogBlockCodec:         "minlz",
		ValueLogAutoPolicy:         "size",
		AllowOuterLeafZSTD:         true,
	}
	idxOpts := Options{
		ValueLog: ValueLogOptions{
			Compression: ValueLogCompressionBlock,
			BlockCodec:  ValueLogBlockSnappy,
			AutoPolicy:  ValueLogAutoThroughput,
		},
	}
	idxCfg.ApplyIndexFormatToOptions(&idxOpts)
	if idxOpts.ValueLog.Compression != ValueLogCompressionBlock ||
		idxOpts.ValueLog.BlockCodec != ValueLogBlockSnappy ||
		idxOpts.ValueLog.AutoPolicy != ValueLogAutoThroughput ||
		idxOpts.ValueLog.AllowOuterLeafZSTD {
		t.Fatalf("ApplyIndexFormatToOptions mutated ValueLog fields: %+v", idxOpts.ValueLog)
	}

	// 4) ApplyCompressionFormatToOptions merges unoverridden explicit pins, keeps
	// persisted "auto" from overwriting runtime defaults, and honors caller overrides.
	autoCfg := FormatConfig{ValueLogCompression: "auto", ValueLogBlockCodec: "auto", ValueLogAutoPolicy: "balanced"}
	runtimeOpts := Options{ValueLog: ValueLogOptions{Compression: ValueLogCompressionAuto, BlockCodec: ValueLogBlockLZ4}}
	autoCfg.ApplyCompressionFormatToOptions(&runtimeOpts, false, false, false, false)
	if runtimeOpts.ValueLog.BlockCodec != ValueLogBlockLZ4 {
		t.Fatalf("persisted auto overwrote runtime default LZ4 with %d", runtimeOpts.ValueLog.BlockCodec)
	}
	pinCfg := FormatConfig{ValueLogCompression: "block", ValueLogBlockCodec: "snappy", ValueLogAutoPolicy: "size"}
	unoverridden := Options{ValueLog: ValueLogOptions{Compression: ValueLogCompressionAuto, BlockCodec: ValueLogBlockZSTD}}
	pinCfg.ApplyCompressionFormatToOptions(&unoverridden, false, false, false, false)
	if unoverridden.ValueLog.Compression != ValueLogCompressionBlock ||
		unoverridden.ValueLog.BlockCodec != ValueLogBlockSnappy ||
		unoverridden.ValueLog.AutoPolicy != ValueLogAutoSize {
		t.Fatalf("unoverridden persisted pin not applied: %+v", unoverridden.ValueLog)
	}
	overridden := Options{ValueLog: ValueLogOptions{Compression: ValueLogCompressionAuto, BlockCodec: ValueLogBlockMinLZ}}
	pinCfg.ApplyCompressionFormatToOptions(&overridden, false, true, false, false)
	if overridden.ValueLog.BlockCodec != ValueLogBlockMinLZ {
		t.Fatalf("explicit caller override lost: got %d want MinLZ", overridden.ValueLog.BlockCodec)
	}

	// 5) LoadFormatConfig fails closed on malformed/unsupported compression fields.
	for _, tc := range []struct {
		name string
		body string
		want string
	}{
		{name: "bad_compression", body: `{"version":2,"vlog_compression":"bogus","vlog_block_codec":"auto","vlog_auto_policy":"balanced"}`, want: "unsupported vlog_compression"},
		{name: "bad_codec", body: `{"version":2,"vlog_compression":"auto","vlog_block_codec":"bogus","vlog_auto_policy":"balanced"}`, want: "unsupported vlog_block_codec"},
		{name: "bad_policy", body: `{"version":2,"vlog_compression":"auto","vlog_block_codec":"auto","vlog_auto_policy":"bogus"}`, want: "unsupported vlog_auto_policy"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, formatConfigFileName), []byte(tc.body), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, _, err := LoadFormatConfig(dir); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("LoadFormatConfig err=%v, want substring %q", err, tc.want)
			}
		})
	}

	// 6) PreservePersisted prevents transient runtime overrides from clobbering format.json.
	dir := t.TempDir()
	base := formatConfigFromOptions(Options{
		ValueLog: ValueLogOptions{
			Compression: ValueLogCompressionAuto,
			BlockCodec:  ValueLogBlockAuto,
			AutoPolicy:  ValueLogAutoBalanced,
		},
	})
	if err := SaveFormatConfig(dir, base); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	transientOpts := Options{
		Dir: dir,
		ValueLog: ValueLogOptions{
			Compression: ValueLogCompressionBlock,
			BlockCodec:  ValueLogBlockMinLZ,
			AutoPolicy:  ValueLogAutoSize,
		},
		ValueLogIntent: ValueLogIntentProvenance{PreservePersisted: true},
	}
	merged, err := formatConfigFromOptionsPreservingRequiredFeatures(transientOpts)
	if err != nil {
		t.Fatalf("formatConfigFromOptionsPreservingRequiredFeatures: %v", err)
	}
	if merged.ValueLogCompression != "auto" || merged.ValueLogBlockCodec != "auto" || merged.ValueLogAutoPolicy != "balanced" {
		t.Fatalf("transient override clobbered persisted format.json: %+v", merged)
	}
}
