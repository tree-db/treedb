package collections

import (
	"bytes"
	"fmt"
	"reflect"
	"testing"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
)

func TestAutoRowStorageInheritance(t *testing.T) {
	t.Run("empty_mode_preserves_auto_without_hidden_codec_or_dict_ban", func(t *testing.T) {
		for _, dur := range []backenddb.DurabilityMode{backenddb.DurabilityDurable, backenddb.DurabilityWALOffRelaxed} {
			opts := backenddb.Options{Durability: dur}
			if err := ConfigureRowStoreStorage(&opts, "", 0); err != nil {
				t.Fatalf("ConfigureRowStoreStorage(empty, dur=%v): %v", dur, err)
			}
			if opts.ValueLog.CompressionGoal != CompressionGoalAuto ||
				opts.ValueLog.Compression != backenddb.ValueLogCompressionAuto ||
				opts.ValueLog.BlockCodec != backenddb.ValueLogBlockAuto {
				t.Fatalf("dur=%v got goal=%v comp=%v codec=%v, want (Auto, Auto, BlockAuto)",
					dur, opts.ValueLog.CompressionGoal, opts.ValueLog.Compression, opts.ValueLog.BlockCodec)
			}
			if opts.ValueLog.DictTrain.TrainBytes < 0 {
				t.Fatalf("dur=%v injected hidden dict training ban: %d", dur, opts.ValueLog.DictTrain.TrainBytes)
			}
		}

		// ConfigureRowStoreStorageWithGoal(GoalAuto) also preserves BlockAuto and dict training.
		opts := backenddb.Options{Durability: backenddb.DurabilityDurable}
		if err := ConfigureRowStoreStorageWithGoal(&opts, CompressionGoalAuto, 48<<10); err != nil {
			t.Fatalf("ConfigureRowStoreStorageWithGoal(Auto): %v", err)
		}
		if opts.ValueLog.Compression != backenddb.ValueLogCompressionAuto ||
			opts.ValueLog.BlockCodec != backenddb.ValueLogBlockAuto ||
			opts.ValueLog.BlockTargetCompressedBytes != 48<<10 ||
			opts.ValueLog.DictTrain.TrainBytes < 0 {
			t.Fatalf("WithGoal(Auto) unexpected: %+v", opts.ValueLog)
		}
	})

	t.Run("explicit_block_dict_opt_out_and_target_size_preserved", func(t *testing.T) {
		opts := backenddb.Options{
			Durability: backenddb.DurabilityDurable,
			ValueLog: backenddb.ValueLogOptions{
				Compression:                backenddb.ValueLogCompressionBlock,
				BlockCodec:                 backenddb.ValueLogBlockLZ4,
				BlockTargetCompressedBytes: 32 << 10,
			},
		}
		opts.ValueLog.DictTrain.TrainBytes = -1
		if err := ConfigureRowStoreStorage(&opts, "", 0); err != nil {
			t.Fatalf("ConfigureRowStoreStorage(empty, explicit): %v", err)
		}
		if opts.ValueLog.Compression != backenddb.ValueLogCompressionBlock ||
			opts.ValueLog.BlockCodec != backenddb.ValueLogBlockLZ4 ||
			opts.ValueLog.BlockTargetCompressedBytes != 32<<10 ||
			opts.ValueLog.DictTrain.TrainBytes != -1 {
			t.Fatalf("explicit caller options were clobbered: %+v", opts.ValueLog)
		}
	})

	t.Run("invalid_options_leave_caller_input_unchanged", func(t *testing.T) {
		orig := backenddb.Options{
			Dir:        "/tmp/unchanged",
			Durability: backenddb.DurabilityDurable,
			ValueLog: backenddb.ValueLogOptions{
				Compression:                backenddb.ValueLogCompressionBlock,
				BlockCodec:                 backenddb.ValueLogBlockLZ4,
				BlockTargetCompressedBytes: 24 << 10,
				ForcePointers:              true,
				PointerThreshold:           128,
			},
		}
		orig.ValueLog.DictTrain.TrainBytes = -1

		got := orig
		if err := ConfigureRowStoreStorage(&got, RowStoreCompressionMode("unsupported"), 0); err == nil {
			t.Fatal("expected error for unsupported mode")
		}
		if !reflect.DeepEqual(got, orig) {
			t.Fatalf("unsupported mode mutated caller opts: got=%+v orig=%+v", got, orig)
		}
		if err := ConfigureRowStoreStorage(&got, "", -5); err == nil {
			t.Fatal("expected error for negative targetBlockBytes")
		}
		if !reflect.DeepEqual(got, orig) {
			t.Fatalf("negative targetBlockBytes mutated caller opts: got=%+v orig=%+v", got, orig)
		}
		if err := ConfigureRowStoreStorageWithGoal(&got, CompressionGoal(99), 0); err == nil {
			t.Fatal("expected error for invalid CompressionGoal")
		}
		if !reflect.DeepEqual(got, orig) {
			t.Fatalf("invalid goal mutated caller opts: got=%+v orig=%+v", got, orig)
		}
	})

	t.Run("row_collection_roundtrip_under_two_durability_profiles", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			profile treedb.Profile
			mode    RowStoreCompressionMode
		}{
			{name: "command_wal_durable_auto", profile: treedb.ProfileCommandWALDurable, mode: ""},
			{name: "no_wal_fast_auto", profile: treedb.ProfileNoWALFast, mode: ""},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dir := t.TempDir()
				open := func() (*CollectionManager, func() error) {
					opts := treedb.OptionsFor(tc.profile, dir)
					opts.BackgroundIndexVacuumInterval = -1
					opts.BackgroundCheckpointInterval = -1
					opts.BackgroundCheckpointIdleDuration = -1
					if err := ConfigureRowStoreStorage(&opts, tc.mode, 32<<10); err != nil {
						t.Fatalf("ConfigureRowStoreStorage: %v", err)
					}
					opts.ValueLog.PointerThreshold = 64
					opts.ValueLog.DictTrain.TrainBytes = -1 // dict-free fallback control
					db, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
					if err != nil {
						t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
					}
					return NewCollectionManager(db), cleanup
				}
				mgr, cleanup := open()
				if _, err := mgr.CreateCollection(&CollectionMeta{Name: "rows_auto"}); err != nil {
					_ = cleanup()
					t.Fatalf("CreateCollection: %v", err)
				}
				col, err := mgr.OpenCollection("rows_auto")
				if err != nil {
					_ = cleanup()
					t.Fatalf("OpenCollection: %v", err)
				}

				const numRows = 64
				expected := make(map[string][]byte, numRows)
				for i := 0; i < numRows; i++ {
					id := fmt.Sprintf("r-%04d", i)
					doc := []byte(fmt.Sprintf(`{"id":"%s","kind":"event","seq":%d,"payload":"row_storage_auto_inherit_%04d_xxxxxxxx"}`, id, i, i%8))
					expected[id] = doc
					if _, err := col.Insert([]byte(id), doc); err != nil {
						_ = cleanup()
						t.Fatalf("Insert(%s): %v", id, err)
					}
				}
				if err := cleanup(); err != nil {
					t.Fatalf("Close(1): %v", err)
				}

				mgr2, cleanup2 := open()
				defer func() { _ = cleanup2() }()
				col2, err := mgr2.OpenCollection("rows_auto")
				if err != nil {
					t.Fatalf("OpenCollection(reopen): %v", err)
				}
				for i := 0; i < numRows; i++ {
					id := fmt.Sprintf("r-%04d", i)
					got, err := col2.Get([]byte(id))
					if err != nil || !bytes.Equal(got, expected[id]) {
						t.Fatalf("Get(%s): err=%v got=%q want=%q", id, err, got, expected[id])
					}
				}
			})
		}
	})
}
