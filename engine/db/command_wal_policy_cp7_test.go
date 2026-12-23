package db

import (
	"bytes"
	"fmt"
	"testing"

	batchpkg "treedb.dev/engine/batch"
	"treedb.dev/internal/commitlog"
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

func TestCommandWAL_RawKVPrecompressGuardsDirectAndEmpty(t *testing.T) {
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

	direct := &commandWALBatchIntent{
		kind:          commitlog.CommandKindRawKVBatch,
		scope:         commitlog.CommandScopeRawKV,
		payloadFormat: commitlog.PayloadFormatRawKVBatchV1,
		rawKVDirect:   true,
	}
	if rel := d.precompressRawKVCommandWALIntent(direct); rel != nil {
		rel()
		t.Fatal("expected nil release for rawKVDirect intent")
	}
	if direct.rawKVCompressedChecked {
		t.Fatal("expected rawKVDirect intent to leave rawKVCompressedChecked=false")
	}

	empty := &commandWALBatchIntent{
		kind:          commitlog.CommandKindRawKVBatch,
		scope:         commitlog.CommandScopeRawKV,
		payloadFormat: commitlog.PayloadFormatRawKVBatchV1,
	}
	if rel := d.precompressRawKVCommandWALIntent(empty); rel != nil {
		rel()
		t.Fatal("expected nil release for empty-payload intent")
	}
	if empty.rawKVCompressedChecked {
		t.Fatal("expected empty-payload intent to leave rawKVCompressedChecked=false")
	}

	if snap := d.CommandWALDecisionStats(); snap.Total != 0 {
		t.Fatalf("expected zero decision records for guarded intents, got %+v", snap)
	}
}

func TestCommandWAL_OrderedEntryScanAndEntriesPrecompressAndRoundTrip(t *testing.T) {
	const count = 128
	val := bytes.Repeat([]byte("cp7-ordered-entry-scan-wal-payload-"), 16) // 560 B inline value
	entries := make([]batchpkg.Entry, count)
	ops := make([]commitlog.RawKVOperation, count)
	for i := range entries {
		k := []byte(fmt.Sprintf("scan-k-%04d", i))
		entries[i] = batchpkg.Entry{
			Type:  batchpkg.OpPut,
			Key:   k,
			Value: val,
		}
		ops[i] = commitlog.RawKVOperation{
			Op:    commitlog.RawKVOpSet,
			Key:   k,
			Value: val,
		}
	}
	rawPayload, err := commitlog.EncodeRawKVBatchPayload(ops)
	if err != nil {
		t.Fatalf("EncodeRawKVBatchPayload: %v", err)
	}
	scanEntries := func(emit func(batchpkg.Entry) error) error {
		for i := range entries {
			if err := emit(entries[i]); err != nil {
				return err
			}
		}
		return nil
	}

	tests := []struct {
		name   string
		append func(d *DB) (uint64, error)
	}{
		{
			name: "ordered_entry_scan_measured",
			append: func(d *DB) (uint64, error) {
				lsn, _, err := d.AppendRawKVCommandWALOrderedEntryScanWithHintAndModeMeasured(scanEntries, len(entries), RawKVCommandWALAppendDurable)
				return lsn, err
			},
		},
		{
			name: "ordered_entry_scan",
			append: func(d *DB) (uint64, error) {
				return d.AppendRawKVCommandWALOrderedEntryScanWithHintAndMode(scanEntries, len(entries), RawKVCommandWALAppendDurable)
			},
		},
		{
			name: "ordered_entries",
			append: func(d *DB) (uint64, error) {
				return d.AppendRawKVCommandWALOrderedEntriesWithMode(entries, RawKVCommandWALAppendDurable)
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			d, err := Open(Options{
				Dir:        dir,
				CommandWAL: true,
				Durability: DurabilityDurable,
				ValueLog:   ValueLogOptions{CompressionGoal: CompressionGoalStorageDense},
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			lsn, err := tc.append(d)
			if err != nil {
				_ = d.Close()
				t.Fatalf("%s: %v", tc.name, err)
			}
			if lsn == 0 {
				_ = d.Close()
				t.Fatalf("%s returned zero LSN", tc.name)
			}
			snap := d.CommandWALDecisionStats()
			if err := d.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if snap.Total != 1 || snap.WinnerZSTD != 1 || snap.WinnerRaw != 0 || snap.SkipBelowMinSize != 0 {
				t.Fatalf("expected compressed ZSTD decision (no below_min_size/raw), got %+v", snap)
			}

			frames := rawKVWALCompressPoolTestScanAllWALFrames(t, dir)
			var found bool
			for i := range frames {
				if frames[i].LSN != lsn {
					continue
				}
				found = true
				if len(frames[i].Payload) >= len(rawPayload)-len(rawPayload)/8 {
					t.Fatalf("expected compressed WAL payload, got %d bytes vs raw %d bytes", len(frames[i].Payload), len(rawPayload))
				}
				decoded, err := commitlog.DecodeRawKVBatchPayload(frames[i].Payload)
				if err != nil {
					t.Fatalf("DecodeRawKVBatchPayload: %v", err)
				}
				if len(decoded) != count {
					t.Fatalf("decoded ops=%d want %d", len(decoded), count)
				}
				for j := range decoded {
					if decoded[j].Op != commitlog.RawKVOpSet || !bytes.Equal(decoded[j].Key, ops[j].Key) || !bytes.Equal(decoded[j].Value, ops[j].Value) {
						t.Fatalf("op %d mismatch: got op=%v key=%q len(val)=%d", j, decoded[j].Op, decoded[j].Key, len(decoded[j].Value))
					}
				}
			}
			if !found {
				t.Fatalf("WAL frame for LSN %d not found", lsn)
			}
		})
	}
}
