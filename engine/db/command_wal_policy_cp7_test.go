package db

import (
	"bytes"
	"fmt"
	"testing"

	"treedb.dev/internal/compresspolicy"
)

func writeCompressibleRawBatch(t *testing.T, d *DB) {
	t.Helper()
	b := d.NewBatch()
	val := bytes.Repeat([]byte("cp7-raw-kv-wal-"), 16) // 240 B inline value
	for i := 0; i < 128; i++ {
		if err := b.Set([]byte(fmt.Sprintf("k-%04d", i)), val); err != nil {
			_ = b.Close()
			t.Fatal(err)
		}
	}
	if err := b.WriteSync(); err != nil {
		_ = b.Close()
		t.Fatal(err)
	}
	_ = b.Close()
}

func TestCommandWAL_HonorsCompressionOffAndSemanticProfiles(t *testing.T) {
	t.Run("value_log_compression_off_disables_command_wal", func(t *testing.T) {
		d, err := Open(Options{
			Dir:        t.TempDir(),
			CommandWAL: true,
			Durability: DurabilityDurable,
			ValueLog:   ValueLogOptions{Compression: ValueLogCompressionOff},
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()

		intent := d.CommandWALCompressionIntent()
		if intent.Goal != compresspolicy.GoalOff || intent.BalanceProfile != compresspolicy.BalanceOff || intent.Durability != compresspolicy.DurabilityStrictFsync {
			t.Fatalf("unexpected intent for ValueLogCompressionOff: %+v", intent)
		}
		writeCompressibleRawBatch(t, d)
		snap := d.CommandWALDecisionStats()
		if snap.Total == 0 || snap.SkipGoalOff == 0 || snap.WinnerRaw == 0 || snap.WinnerMinLZ != 0 || snap.WinnerZSTD != 0 {
			t.Fatalf("expected GoalOff raw bypass under ValueLogCompressionOff, got %+v", snap)
		}
	})

	t.Run("storage_dense_strict_fsync_selects_zstd", func(t *testing.T) {
		d, err := Open(Options{
			Dir:        t.TempDir(),
			CommandWAL: true,
			Durability: DurabilityDurable,
			ValueLog:   ValueLogOptions{CompressionGoal: CompressionGoalStorageDense},
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()

		intent := d.CommandWALCompressionIntent()
		if intent.Goal != compresspolicy.GoalStorageDense || intent.Durability != compresspolicy.DurabilityStrictFsync {
			t.Fatalf("unexpected intent for StorageDense: %+v", intent)
		}
		writeCompressibleRawBatch(t, d)
		snap := d.CommandWALDecisionStats()
		if snap.WinnerZSTD == 0 {
			t.Fatalf("expected ZSTD v7 winner under StorageDense + StrictFsync, got %+v", snap)
		}
	})

	t.Run("write_speed_and_read_latency_never_use_zstd", func(t *testing.T) {
		for _, goal := range []CompressionGoal{CompressionGoalWriteSpeed, CompressionGoalReadLatency} {
			d, err := Open(Options{
				Dir:        t.TempDir(),
				CommandWAL: true,
				Durability: DurabilityDurable,
				ValueLog:   ValueLogOptions{CompressionGoal: goal},
			})
			if err != nil {
				t.Fatalf("Open(goal=%v): %v", goal, err)
			}
			writeCompressibleRawBatch(t, d)
			snap := d.CommandWALDecisionStats()
			_ = d.Close()
			if snap.WinnerMinLZ == 0 || snap.WinnerZSTD != 0 {
				t.Fatalf("goal=%v expected MinLZ and zero ZSTD, got %+v", goal, snap)
			}
		}
	})

	t.Run("relaxed_durability_never_uses_zstd", func(t *testing.T) {
		d, err := Open(Options{
			Dir:        t.TempDir(),
			CommandWAL: true,
			Durability: DurabilityWALOnRelaxed,
			ValueLog:   ValueLogOptions{CompressionGoal: CompressionGoalStorageDense},
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()

		intent := d.CommandWALCompressionIntent()
		if intent.Durability != compresspolicy.DurabilityRelaxed {
			t.Fatalf("unexpected durability=%v want relaxed", intent.Durability)
		}
		writeCompressibleRawBatch(t, d)
		snap := d.CommandWALDecisionStats()
		if snap.WinnerMinLZ == 0 || snap.WinnerZSTD != 0 {
			t.Fatalf("relaxed expected MinLZ and zero ZSTD, got %+v", snap)
		}
	})
}
