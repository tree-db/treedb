package db

import (
	"bytes"
	"testing"

	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/compresspolicy"
)

func TestCommandWALDecisionStats_RawKVBypasses(t *testing.T) {
	// GoalOff bypass recorded even though scratch allocation is skipped.
	t.Run("goal_off", func(t *testing.T) {
		d, err := Open(Options{
			Dir:        t.TempDir(),
			CommandWAL: true,
			Durability: DurabilityDurable,
			ValueLog:   ValueLogOptions{CompressionGoal: CompressionGoalOff},
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()
		b := d.NewBatch()
		if err := b.Set([]byte("k"), bytes.Repeat([]byte("a"), 256)); err != nil {
			_ = b.Close()
			t.Fatal(err)
		}
		if err := b.WriteSync(); err != nil {
			_ = b.Close()
			t.Fatal(err)
		}
		_ = b.Close()

		snap := d.CommandWALDecisionStats()
		if snap.Total == 0 || snap.WinnerRaw == 0 || snap.SkipGoalOff == 0 || snap.RequestedOff == 0 || snap.EffectiveOff == 0 {
			t.Fatalf("expected GoalOff bypass recorded, got %+v", snap)
		}
	})

	// Below-min-size bypass recorded even though RawKVBatchCompressedScratchCap returns 0.
	t.Run("below_min_size", func(t *testing.T) {
		d, err := Open(Options{
			Dir:        t.TempDir(),
			CommandWAL: true,
			Durability: DurabilityDurable,
			ValueLog:   ValueLogOptions{CompressionGoal: CompressionGoalAuto},
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()
		b := d.NewBatch()
		if err := b.Set([]byte("small"), []byte("tiny")); err != nil {
			_ = b.Close()
			t.Fatal(err)
		}
		if err := b.WriteSync(); err != nil {
			_ = b.Close()
			t.Fatal(err)
		}
		_ = b.Close()

		snap := d.CommandWALDecisionStats()
		if snap.Total == 0 || snap.WinnerRaw == 0 || snap.SkipBelowMinSize == 0 || snap.RequestedAuto == 0 {
			t.Fatalf("expected below_min_size bypass recorded, got %+v", snap)
		}
	})

	// Above-max-size decision classifies SkipAboveMaxSize without allocating >128 MiB in unit test.
	t.Run("above_max_size_classification", func(t *testing.T) {
		dec := compresspolicy.ResolveCommandWALCompression(
			compresspolicy.GoalAuto,
			compresspolicy.DurabilityStrictFsync,
			commitlog.RawKVBatchCompressMaxBytes+1,
			0,
		)
		var stats commitlog.CommandWALDecisionStats
		stats.Record(dec.Counters)
		snap := stats.Snapshot()
		if snap.Total != 1 || snap.WinnerRaw != 1 || snap.SkipAboveMaxSize != 1 || snap.RequestedAuto != 1 {
			t.Fatalf("expected above_max_size classification, got %+v", snap)
		}
	})
}
