package kv

import (
	"bytes"
	"context"
	"fmt"
	"testing"
)

func TestAutoOnlineMaintenanceParity_PublicKV(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:            dir,
		FlushThreshold: 1 << 20,
		ValueLog: ValueLogOptions{
			PointerThreshold: 1,
			CompressionGoal:  CompressionGoalAuto,
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	want := make(map[string][]byte, 64)
	for i := 0; i < 64; i++ {
		k := fmt.Sprintf("pk-%04d", i)
		v := bytes.Repeat([]byte(fmt.Sprintf(`{"k":"%s","v":"public-kv-online-auto-rewrite"},`, k)), 48)[:2048]
		want[k] = v
		if err := db.Set([]byte(k), v); err != nil {
			_ = db.Close()
			t.Fatalf("Set(%s): %v", k, err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		_ = db.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	rwStats, err := db.ValueLogRewriteOnline(context.Background(), ValueLogRewriteOnlineOptions{
		BatchSize:      32,
		MaxCopiedBytes: 1 << 20,
	})
	if err != nil {
		_ = db.Close()
		t.Fatalf("ValueLogRewriteOnline: %v", err)
	}
	if rwStats.CompressionCounters.RequestedIntent == "" || rwStats.CompressionCounters.EffectiveIntent != "value_vlog:balanced" || rwStats.CompressionCounters.WinnerCodec == "" || rwStats.CompressionCounters.SkipReason == "" {
		_ = db.Close()
		// CP6 (#1177, 6a802326): GoalAuto at TierGen1WarmRewrite resolves to ObjectiveBalanced.
		t.Fatalf("expected GoalAuto warm rewrite effective_intent=value_vlog:balanced and bounded counters from public kv.ValueLogRewriteOnline, got %+v", rwStats.CompressionCounters)
	}
	stats := db.Stats()
	for _, key := range []string{
		"treedb.cache.vlog_generation.codec_upgrade.requested_intent",
		"treedb.cache.vlog_generation.codec_upgrade.effective_intent",
		"treedb.cache.vlog_generation.codec_upgrade.winner_codec",
		"treedb.cache.vlog_generation.codec_upgrade.skip_reason",
		"treedb.cache.vlog_generation.codec_upgrade.holdoff_active",
	} {
		if v, ok := stats[key]; !ok || v == "" {
			_ = db.Close()
			t.Fatalf("missing bounded counter key %q in kv.DB.Stats() (got %q, ok=%v)", key, v, ok)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := Open(Options{
		Dir:            dir,
		FlushThreshold: 1 << 20,
		ValueLog: ValueLogOptions{
			PointerThreshold: 1,
			CompressionGoal:  CompressionGoalAuto,
		},
	})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	for k, wantV := range want {
		got, err := reopened.Get([]byte(k))
		if err != nil || !bytes.Equal(got, wantV) {
			t.Fatalf("reopen Get(%s) mismatch: err=%v", k, err)
		}
	}
}

func TestAutoOnlineRewrite_ExplicitBlockCodecPinHonored(t *testing.T) {
	dir := t.TempDir()
	// First write a MinLZ-compressed source segment whose ZSTD savings are
	// deliberately tiny (repetitive pattern that MinLZ already compresses well)
	// so EvaluateSegmentPromotion would return PromotionKeepMinLZ without the
	// explicit block-codec pin guard.
	db1, err := Open(Options{
		Dir:            dir,
		FlushThreshold: 1 << 20,
		ValueLog: ValueLogOptions{
			PointerThreshold: 1,
			Compression:      ValueLogCompressionBlock,
			BlockCodec:       ValueLogBlockMinLZ,
		},
	})
	if err != nil {
		t.Fatalf("Open(minlz): %v", err)
	}
	payload := bytes.Repeat([]byte("A"), 4096)
	for i := 0; i < 64; i++ {
		if err := db1.Set([]byte(fmt.Sprintf("pin-%04d", i)), payload); err != nil {
			_ = db1.Close()
			t.Fatalf("Set(%d): %v", i, err)
		}
	}
	if err := db1.Checkpoint(); err != nil {
		_ = db1.Close()
		t.Fatalf("Checkpoint(minlz): %v", err)
	}
	if err := db1.Close(); err != nil {
		t.Fatalf("Close(minlz): %v", err)
	}

	// Reopen with an explicit Block+ZSTD pin and run online rewrite.
	db2, err := Open(Options{
		Dir:            dir,
		FlushThreshold: 1 << 20,
		ValueLog: ValueLogOptions{
			PointerThreshold: 1,
			Compression:      ValueLogCompressionBlock,
			BlockCodec:       ValueLogBlockZSTD,
		},
	})
	if err != nil {
		t.Fatalf("Open(zstd): %v", err)
	}
	defer func() { _ = db2.Close() }()
	rwStats, err := db2.ValueLogRewriteOnline(context.Background(), ValueLogRewriteOnlineOptions{
		BatchSize:      32,
		MaxCopiedBytes: 1 << 20,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline: %v", err)
	}
	if rwStats.RecordsCopied == 0 {
		t.Fatalf("expected online rewrite to copy records, got %+v", rwStats)
	}
	if got := rwStats.CompressionCounters.WinnerCodec; got != "zstd_default" && got != "zstd" && got != "zstd_fastest" && got != "zstd_better" {
		t.Fatalf("expected explicit Block+ZSTD pin to be honored on online rewrite, got counters=%+v", rwStats.CompressionCounters)
	}
}

func TestAutoOnlineRewrite_NoSourceCountersAndGoalEffectiveIntents(t *testing.T) {
	cases := []struct {
		name string
		goal CompressionGoal
		want string
	}{
		// CP6 (#1177, 6a802326): rewriteCompetitionObjective maps GoalAuto@Gen1 to
		// balanced and GoalWriteSpeed@Gen1 to throughput_hot.
		{name: "auto_warm", goal: CompressionGoalAuto, want: "value_vlog:balanced"},
		{name: "write_speed_warm", goal: CompressionGoalWriteSpeed, want: "value_vlog:throughput_hot"},
		{name: "read_latency", goal: CompressionGoalReadLatency, want: "value_vlog:throughput_hot"},
		{name: "storage_dense", goal: CompressionGoalStorageDense, want: "value_vlog:net_bytes_cold"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			db, err := Open(Options{
				Dir:            dir,
				FlushThreshold: 1 << 20,
				ValueLog: ValueLogOptions{
					PointerThreshold: 1,
					CompressionGoal:  tc.goal,
				},
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() { _ = db.Close() }()

			// Fresh DB has no value-log segments: must still return populated
			// bounded counters with skip_reason=no_source_segments and exact
			// effective_intent matching rewriteCompetitionObjective.
			rwStats, err := db.ValueLogRewriteOnline(context.Background(), ValueLogRewriteOnlineOptions{
				BatchSize:      16,
				MaxCopiedBytes: 1 << 20,
			})
			if err != nil {
				t.Fatalf("ValueLogRewriteOnline(empty): %v", err)
			}
			c := rwStats.CompressionCounters
			if c.SkipReason != "no_source_segments" {
				t.Fatalf("expected skip_reason=no_source_segments on empty set, got %+v", c)
			}
			if c.EffectiveIntent != tc.want {
				t.Fatalf("goal=%v effective_intent=%q want %q (counters=%+v)", tc.goal, c.EffectiveIntent, tc.want, c)
			}
			if c.RequestedIntent == "" || c.WinnerCodec == "" {
				t.Fatalf("expected all bounded counter fields populated on empty set, got %+v", c)
			}
		})
	}
}
