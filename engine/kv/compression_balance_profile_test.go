package kv_test

import (
	"bytes"
	"context"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"treedb.dev"
	treedbdb "treedb.dev/engine/db"
	"treedb.dev/engine/kv"
)

func TestPublicCompressionBalanceProfiles_AllConstructorsReopenAndRootFacade(t *testing.T) {
	t.Setenv("TREEDB_COMPRESSION_PROFILE", "")
	_ = os.Unsetenv("TREEDB_COMPRESSION_PROFILE")
	t.Setenv("TREEDB_COMPRESSION_GOAL", "")
	_ = os.Unsetenv("TREEDB_COMPRESSION_GOAL")

	profiles := []struct {
		profile treedb.CompressionBalanceProfile
		want    string
		omit    bool
	}{
		{treedb.CompressionBalanceAuto, "auto", true},
		{treedb.CompressionBalanceFastestPreferSpeed, "fastest_prefer_speed", false},
		{treedb.CompressionBalanceReadLatency, "read_latency", false},
		{treedb.CompressionBalanceBalancedPreferFast, "balanced_prefer_fast", false},
		{treedb.CompressionBalanceBalanced, "balanced", false},
		{treedb.CompressionBalanceReadHeavyFullSection, "read_heavy_full_section", false},
		{treedb.CompressionBalanceBestCompressionBoundedSlow, "best_compression_bounded_slow", false},
		{treedb.CompressionBalanceOff, "off", false},
	}

	for _, tc := range profiles {
		t.Run(tc.want, func(t *testing.T) {
			parsed, err := treedb.ParseCompressionBalanceProfile(tc.want)
			if err != nil {
				t.Fatalf("ParseCompressionBalanceProfile(%q): %v", tc.want, err)
			}
			if parsed != tc.profile || !parsed.Valid() {
				t.Fatalf("ParseCompressionBalanceProfile(%q) = %v, want %v", tc.want, parsed, tc.profile)
			}
			if got := parsed.String(); got != tc.want {
				t.Fatalf("String() = %q, want %q", got, tc.want)
			}

			dir := t.TempDir()
			opts := treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, dir)
			opts.ValueLog.BalanceProfile = tc.profile
			opts.ValueLog.PolicyConfig = &treedb.CompressionPolicyConfig{
				SavedBytesWeight:   1.0,
				EncodeTimeWeight:   0.25,
				DecodeTimeWeight:   0.50,
				MinEncodeMBps:      50,
				MaxDecodeNsPerByte: 10.0,
				MaxReadAmpFactor:   4.0,
				CalibrationMode:    treedb.CompressionCalibrationDeterministicPriors,
			}
			opts.BackgroundCheckpointInterval = -1
			opts.BackgroundCheckpointIdleDuration = -1
			opts.BackgroundStorageCompactionInterval = -1

			db, err := treedb.Open(opts)
			if err != nil {
				t.Fatalf("treedb.Open(%s): %v", tc.want, err)
			}
			if err := db.Set([]byte("k1"), []byte(strings.Repeat("semantic-balance-profile-", 16))); err != nil {
				_ = db.Close()
				t.Fatalf("Set: %v", err)
			}
			if err := db.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			raw, err := os.ReadFile(filepath.Join(dir, "format.json"))
			if err != nil {
				t.Fatalf("ReadFile(format.json): %v", err)
			}
			if tc.omit {
				if strings.Contains(string(raw), `"compression_profile"`) {
					t.Fatalf("expected auto format.json to omit compression_profile, got %s", raw)
				}
			} else if !strings.Contains(string(raw), `"compression_profile": "`+tc.want+`"`) &&
				!strings.Contains(string(raw), `"compression_profile":"`+tc.want+`"`) {
				t.Fatalf("expected format.json to contain compression_profile=%q, got %s", tc.want, raw)
			}

			cfg, ok, err := treedbdb.LoadFormatConfig(dir)
			if err != nil || !ok {
				t.Fatalf("LoadFormatConfig: ok=%t err=%v", ok, err)
			}
			if tc.omit {
				if cfg.CompressionProfile != "" {
					t.Fatalf("expected empty CompressionProfile for auto, got %q", cfg.CompressionProfile)
				}
			} else if cfg.CompressionProfile != tc.want {
				t.Fatalf("loaded CompressionProfile = %q, want %q", cfg.CompressionProfile, tc.want)
			}

			// Bare reopen must preserve persisted compression_profile without
			// rewriting format.json and keep data readable.
			reopenOpts := treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, dir)
			reopenOpts.BackgroundCheckpointInterval = -1
			reopenOpts.BackgroundCheckpointIdleDuration = -1
			reopenOpts.BackgroundStorageCompactionInterval = -1
			reopenDB, err := treedb.Open(reopenOpts)
			if err != nil {
				t.Fatalf("bare reopen(%s): %v", tc.want, err)
			}
			gotVal, err := reopenDB.Get([]byte("k1"))
			if err != nil || string(gotVal) != strings.Repeat("semantic-balance-profile-", 16) {
				_ = reopenDB.Close()
				t.Fatalf("Get after reopen(%s): err=%v val=%q", tc.want, err, gotVal)
			}
			if err := reopenDB.Close(); err != nil {
				t.Fatalf("Close(reopen %s): %v", tc.want, err)
			}

			afterCfg, ok, err := treedbdb.LoadFormatConfig(dir)
			if err != nil || !ok {
				t.Fatalf("LoadFormatConfig(after reopen): ok=%t err=%v", ok, err)
			}
			if afterCfg.CompressionProfile != cfg.CompressionProfile {
				t.Fatalf("bare reopen changed CompressionProfile from %q to %q", cfg.CompressionProfile, afterCfg.CompressionProfile)
			}

			// Explicit caller override on reopen must override runtime without
			// clobbering persisted format.json.
			overrideOpts := treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, dir)
			overrideOpts.ValueLog.BalanceProfile = treedb.CompressionBalanceOff
			if tc.profile == treedb.CompressionBalanceOff {
				overrideOpts.ValueLog.BalanceProfile = treedb.CompressionBalanceBestCompressionBoundedSlow
			}
			overrideOpts.BackgroundCheckpointInterval = -1
			overrideOpts.BackgroundCheckpointIdleDuration = -1
			overrideOpts.BackgroundStorageCompactionInterval = -1
			overrideDB, err := treedb.Open(overrideOpts)
			if err != nil {
				t.Fatalf("override reopen(%s): %v", tc.want, err)
			}
			if err := overrideDB.Close(); err != nil {
				t.Fatalf("Close(override %s): %v", tc.want, err)
			}
			overrideCfg, ok, err := treedbdb.LoadFormatConfig(dir)
			if err != nil || !ok {
				t.Fatalf("LoadFormatConfig(after override): ok=%t err=%v", ok, err)
			}
			if overrideCfg.CompressionProfile != cfg.CompressionProfile {
				t.Fatalf("runtime override clobbered persisted CompressionProfile from %q to %q", cfg.CompressionProfile, overrideCfg.CompressionProfile)
			}
		})
	}

	t.Run("validation_and_env_override", func(t *testing.T) {
		if _, err := treedb.ParseCompressionBalanceProfile("bogus_profile"); err == nil {
			t.Fatalf("expected ParseCompressionBalanceProfile to reject bogus_profile")
		}
		badProfileOpts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
		badProfileOpts.ValueLog.BalanceProfile = treedb.CompressionBalanceProfile(99)
		if db, err := treedb.Open(badProfileOpts); err == nil {
			_ = db.Close()
			t.Fatalf("expected Open to reject invalid BalanceProfile(99)")
		}
		badCfgCases := []*treedb.CompressionPolicyConfig{
			{SavedBytesWeight: -1},
			{EncodeTimeWeight: math.NaN()},
			{DecodeTimeWeight: math.Inf(1)},
			{MaxReadAmpFactor: 0.5},
			{CalibrationMode: treedb.CompressionCalibrationMode(9)},
		}
		for i, pc := range badCfgCases {
			opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
			opts.ValueLog.PolicyConfig = pc
			if db, err := treedb.Open(opts); err == nil {
				_ = db.Close()
				t.Fatalf("case %d: expected Open to reject invalid PolicyConfig %+v", i, pc)
			}
		}

		// Env override applies at runtime without persisting to fresh format.json.
		dir := t.TempDir()
		t.Setenv("TREEDB_COMPRESSION_PROFILE", "read_heavy_full_section")
		envOpts := treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, dir)
		envOpts.BackgroundCheckpointInterval = -1
		envOpts.BackgroundCheckpointIdleDuration = -1
		envOpts.BackgroundStorageCompactionInterval = -1
		envDB, err := treedb.Open(envOpts)
		if err != nil {
			t.Fatalf("Open with TREEDB_COMPRESSION_PROFILE: %v", err)
		}
		if err := envDB.Close(); err != nil {
			t.Fatalf("Close(envDB): %v", err)
		}
		cfg, ok, err := treedbdb.LoadFormatConfig(dir)
		if err != nil || !ok {
			t.Fatalf("LoadFormatConfig(envDB): ok=%t err=%v", ok, err)
		}
		if cfg.CompressionProfile != "" {
			t.Fatalf("transient TREEDB_COMPRESSION_PROFILE persisted into format.json: %q", cfg.CompressionProfile)
		}

		// Env override on an EXISTING persisted format.json must NOT clobber it.
		t.Setenv("TREEDB_COMPRESSION_PROFILE", "")
		_ = os.Unsetenv("TREEDB_COMPRESSION_PROFILE")
		persistDir := t.TempDir()
		pOpts := treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, persistDir)
		pOpts.ValueLog.BalanceProfile = treedb.CompressionBalanceBalanced
		pOpts.BackgroundCheckpointInterval = -1
		pOpts.BackgroundCheckpointIdleDuration = -1
		pOpts.BackgroundStorageCompactionInterval = -1
		pDB, err := treedb.Open(pOpts)
		if err != nil {
			t.Fatalf("Open(persisted balanced): %v", err)
		}
		if err := pDB.Set([]byte("p"), []byte(strings.Repeat("persist-", 16))); err != nil {
			_ = pDB.Close()
			t.Fatalf("Set: %v", err)
		}
		if err := pDB.Close(); err != nil {
			t.Fatalf("Close(persisted balanced): %v", err)
		}

		t.Setenv("TREEDB_COMPRESSION_PROFILE", "fastest_prefer_speed")
		envReopenOpts := treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, persistDir)
		envReopenOpts.BackgroundCheckpointInterval = -1
		envReopenOpts.BackgroundCheckpointIdleDuration = -1
		envReopenOpts.BackgroundStorageCompactionInterval = -1
		envReopenDB, err := treedb.Open(envReopenOpts)
		if err != nil {
			t.Fatalf("Open(env override existing): %v", err)
		}
		if val, err := envReopenDB.Get([]byte("p")); err != nil || string(val) != strings.Repeat("persist-", 16) {
			_ = envReopenDB.Close()
			t.Fatalf("Get after env override: err=%v val=%q", err, val)
		}
		if err := envReopenDB.Close(); err != nil {
			t.Fatalf("Close(env override existing): %v", err)
		}
		afterEnvCfg, ok, err := treedbdb.LoadFormatConfig(persistDir)
		if err != nil || !ok {
			t.Fatalf("LoadFormatConfig(after env override existing): ok=%t err=%v", ok, err)
		}
		if afterEnvCfg.CompressionProfile != "balanced" {
			t.Fatalf("TREEDB_COMPRESSION_PROFILE clobbered persisted CompressionProfile: got %q, want %q", afterEnvCfg.CompressionProfile, "balanced")
		}

		// Backwards-compat reopen of an existing format.json lacking compression_profile.
		t.Setenv("TREEDB_COMPRESSION_PROFILE", "")
		_ = os.Unsetenv("TREEDB_COMPRESSION_PROFILE")
		legacyDir := t.TempDir()
		if err := treedbdb.SaveFormatConfig(legacyDir, treedbdb.FormatConfig{
			DurabilityProfile:   treedbdb.ProfileCommandWALDurable,
			RequiredFeatures:    []string{treedbdb.RequiredFeatureCommandWALV2, treedbdb.RequiredFeatureFreelistPatriciaV2},
			ValueLogCompression: "auto",
			ValueLogBlockCodec:  "auto",
			ValueLogAutoPolicy:  "balanced",
		}); err != nil {
			t.Fatalf("SaveFormatConfig(legacy format.json): %v", err)
		}
		legacyRaw, err := os.ReadFile(filepath.Join(legacyDir, "format.json"))
		if err != nil {
			t.Fatalf("ReadFile(legacy format.json): %v", err)
		}
		if strings.Contains(string(legacyRaw), `"compression_profile"`) {
			t.Fatalf("expected legacy format.json to omit compression_profile, got %s", legacyRaw)
		}
		legacyOpts := treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, legacyDir)
		legacyOpts.BackgroundCheckpointInterval = -1
		legacyOpts.BackgroundCheckpointIdleDuration = -1
		legacyOpts.BackgroundStorageCompactionInterval = -1
		legacyDB, err := treedb.Open(legacyOpts)
		if err != nil {
			t.Fatalf("Open(legacy format.json without compression_profile): %v", err)
		}
		if err := legacyDB.Close(); err != nil {
			t.Fatalf("Close(legacyDB): %v", err)
		}
	})
}

func TestOpenBackend_CallerBalanceProfileAutoOverridesPersisted(t *testing.T) {
	t.Setenv("TREEDB_COMPRESSION_PROFILE", "")
	_ = os.Unsetenv("TREEDB_COMPRESSION_PROFILE")
	t.Setenv("TREEDB_COMPRESSION_GOAL", "")
	_ = os.Unsetenv("TREEDB_COMPRESSION_GOAL")

	dir := t.TempDir()
	opts := kv.OptionsForSemantic(treedb.ProfileCommandWALDurable, dir)
	opts.ValueLog.BalanceProfile = kv.CompressionBalanceOff
	opts.ValueLog.PointerThreshold = 64
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundStorageCompactionInterval = -1

	d, err := kv.Open(opts)
	if err != nil {
		t.Fatalf("kv.Open(off): %v", err)
	}
	payload := bytes.Repeat([]byte("open-backend-auto-override-"), 256)
	for i := 0; i < 16; i++ {
		key := []byte(strings.Repeat("k", 4) + string(rune('a'+i)))
		if err := d.Set(key, payload); err != nil {
			_ = d.Close()
			t.Fatalf("Set: %v", err)
		}
	}
	if err := d.Checkpoint(); err != nil {
		_ = d.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	cfgBefore, ok, err := treedbdb.LoadFormatConfig(dir)
	if err != nil || !ok || cfgBefore.CompressionProfile != "off" {
		t.Fatalf("expected persisted compression_profile=off, got ok=%t err=%v profile=%q", ok, err, cfgBefore.CompressionProfile)
	}

	// Control: bare OpenBackend without CallerBalanceProfile must apply persisted "off".
	bareOpts := kv.OptionsForSemantic(treedb.ProfileCommandWALDurable, dir)
	bareOpts.ValueLog.BalanceProfile = kv.CompressionBalanceAuto
	bareOpts.BackgroundCheckpointInterval = -1
	bareOpts.BackgroundCheckpointIdleDuration = -1
	bareOpts.BackgroundStorageCompactionInterval = -1
	bareBackend, bareCleanup, err := kv.OpenBackend(bareOpts)
	if err != nil {
		t.Fatalf("kv.OpenBackend(bare): %v", err)
	}
	bareStats, bareRewriteErr := bareBackend.ValueLogRewriteOnline(context.Background(), treedbdb.ValueLogRewriteOnlineOptions{
		BatchSize: 16,
	})
	bareCloseErr := bareCleanup()
	if bareRewriteErr != nil {
		t.Fatalf("bare ValueLogRewriteOnline: %v", bareRewriteErr)
	}
	if bareCloseErr != nil {
		t.Fatalf("bare cleanup: %v", bareCloseErr)
	}
	if bareStats.CompressionCounters.SkipReason != "policy_disabled" || bareStats.CompressionCounters.WinnerCodec != "raw" {
		t.Fatalf("expected bare OpenBackend to apply persisted off, got counters=%+v", bareStats.CompressionCounters)
	}

	// Explicit CallerBalanceProfile=true with BalanceAuto must NOT be overridden by persisted "off".
	reopenOpts := kv.OptionsForSemantic(treedb.ProfileCommandWALDurable, dir)
	reopenOpts.ValueLog.BalanceProfile = kv.CompressionBalanceAuto
	reopenOpts.ValueLogIntent.CallerBalanceProfile = true
	reopenOpts.BackgroundCheckpointInterval = -1
	reopenOpts.BackgroundCheckpointIdleDuration = -1
	reopenOpts.BackgroundStorageCompactionInterval = -1

	backend, cleanup, err := kv.OpenBackend(reopenOpts)
	if err != nil {
		t.Fatalf("kv.OpenBackend(explicit auto): %v", err)
	}
	stats, rewriteErr := backend.ValueLogRewriteOnline(context.Background(), treedbdb.ValueLogRewriteOnlineOptions{
		BatchSize: 16,
	})
	closeErr := cleanup()
	if rewriteErr != nil {
		t.Fatalf("ValueLogRewriteOnline: %v", rewriteErr)
	}
	if closeErr != nil {
		t.Fatalf("cleanup: %v", closeErr)
	}
	if stats.CompressionCounters.SkipReason == "policy_disabled" || stats.CompressionCounters.WinnerCodec == "raw" {
		t.Fatalf("expected explicit CallerBalanceProfile=true + BalanceAuto to override persisted off, got counters=%+v before=%d after=%d copied=%d", stats.CompressionCounters, stats.BytesBefore, stats.BytesAfter, stats.RecordsCopied)
	}

	cfgAfter, ok, err := treedbdb.LoadFormatConfig(dir)
	if err != nil || !ok || cfgAfter.CompressionProfile != "off" {
		t.Fatalf("runtime override clobbered persisted compression_profile: ok=%t err=%v profile=%q", ok, err, cfgAfter.CompressionProfile)
	}
}
