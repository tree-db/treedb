package collections

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/valuelog"
)

type rowStoreFrameSummary struct {
	compressedFrames int
	minlzFrames      int
	zstdFrames       int
	lz4Frames        int
	dictFrames       int
}

func inspectRowStoreValueLogFrames(t *testing.T, rootDir string) rowStoreFrameSummary {
	t.Helper()
	const recordFlagGrouped byte = 1 << 0
	var summary rowStoreFrameSummary
	var recHdr [valuelog.HeaderSize]byte
	var frameHdr [valuelog.FrameHeaderSize]byte

	cfgDir := rootDir
	if _, err := os.Stat(filepath.Join(rootDir, "maindb")); err == nil {
		cfgDir = filepath.Join(rootDir, "maindb")
	}
	for _, vlogDir := range []string{backenddb.ValueLogDirPath(cfgDir), backenddb.LeafLogDirPath(cfgDir)} {
		entries, err := os.ReadDir(vlogDir)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			t.Fatalf("ReadDir(%s): %v", vlogDir, err)
		}
		for _, entry := range entries {
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".log") {
				continue
			}
			fullPath := filepath.Join(vlogDir, entry.Name())
			info, err := entry.Info()
			if err != nil {
				t.Fatalf("stat %s: %v", fullPath, err)
			}
			size := info.Size()
			f, err := os.Open(fullPath)
			if err != nil {
				t.Fatalf("open %s: %v", fullPath, err)
			}
			var off int64
			for off+int64(valuelog.HeaderSize+valuelog.FrameHeaderSize) <= size {
				if _, err := f.ReadAt(recHdr[:], off); err != nil {
					break
				}
				if recHdr[4] != valuelog.Version {
					break
				}
				bodyLen := int64(binary.LittleEndian.Uint32(recHdr[16:20]))
				if bodyLen < 0 || off+int64(valuelog.HeaderSize)+bodyLen > size {
					break
				}
				if recHdr[5]&recordFlagGrouped != 0 && bodyLen >= int64(valuelog.FrameHeaderSize) {
					if _, err := f.ReadAt(frameHdr[:], off+int64(valuelog.HeaderSize)); err == nil &&
						frameHdr[0] == valuelog.FrameVersion &&
						frameHdr[1]&valuelog.FrameFlagCompressed != 0 {
						summary.compressedFrames++
						dictID := binary.LittleEndian.Uint64(frameHdr[4:12])
						if dictID != 0 {
							summary.dictFrames++
						}
						codec := valuelog.BlockCodec(frameHdr[3])
						// Per valuelog.FrameHeader, compressed dict frames store
						// Reserved==0 with DictID!=0 to select ZSTD-dict.
						if dictID != 0 && codec == valuelog.BlockCodecNone {
							codec = valuelog.BlockCodecZSTD
						}
						switch codec {
						case valuelog.BlockCodecLZ4:
							summary.lz4Frames++
						case valuelog.BlockCodecMinLZ:
							summary.minlzFrames++
						case valuelog.BlockCodecZSTD, valuelog.BlockCodecZSTDByteSplit4:
							summary.zstdFrames++
						}
					}
				}
				off += int64(valuelog.HeaderSize) + bodyLen
			}
			_ = f.Close()
		}
	}
	return summary
}

func TestAutoRowStorageInheritance(t *testing.T) {
	t.Run("empty_mode_preserves_auto_without_hidden_codec_or_dict_ban", func(t *testing.T) {
		for _, dur := range []backenddb.DurabilityMode{backenddb.DurabilityDurable, backenddb.DurabilityWALOffRelaxed} {
			opts := backenddb.Options{Durability: dur}
			if err := ConfigureRowStoreStorage(&opts, "", 0); err != nil {
				t.Fatalf("ConfigureRowStoreStorage(empty, dur=%v): %v", dur, err)
			}
			if opts.ValueLog.CompressionGoal != CompressionGoalAuto ||
				opts.ValueLog.Compression != backenddb.ValueLogCompressionAuto ||
				opts.ValueLog.BlockCodec != backenddb.ValueLogBlockAuto ||
				opts.ValueLog.ForcePointers ||
				opts.ValueLog.PointerThreshold != 0 {
				t.Fatalf("dur=%v got goal=%v comp=%v codec=%v force=%v thresh=%d, want (Auto, Auto, BlockAuto, false, 0)",
					dur, opts.ValueLog.CompressionGoal, opts.ValueLog.Compression, opts.ValueLog.BlockCodec, opts.ValueLog.ForcePointers, opts.ValueLog.PointerThreshold)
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
			opts.ValueLog.ForcePointers ||
			opts.ValueLog.PointerThreshold != 0 ||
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
			name        string
			profile     treedb.Profile
			disableDict bool
		}{
			{name: "command_wal_durable_inherited_auto", profile: treedb.ProfileCommandWALDurable, disableDict: false},
			{name: "command_wal_durable_dict_free_control", profile: treedb.ProfileCommandWALDurable, disableDict: true},
			{name: "no_wal_fast_inherited_auto", profile: treedb.ProfileNoWALFast, disableDict: false},
			{name: "no_wal_fast_dict_free_control", profile: treedb.ProfileNoWALFast, disableDict: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dir := t.TempDir()
				open := func() (*backenddb.DB, *CollectionManager, func() error) {
					opts := treedb.OptionsFor(tc.profile, dir)
					opts.BackgroundIndexVacuumInterval = -1
					opts.BackgroundCheckpointInterval = -1
					opts.BackgroundCheckpointIdleDuration = -1
					if err := ConfigureRowStoreStorage(&opts, "", 32<<10); err != nil {
						t.Fatalf("ConfigureRowStoreStorage: %v", err)
					}
					opts.ValueLog.PointerThreshold = 64
					if tc.disableDict {
						opts.ValueLog.DictTrain.TrainBytes = -1
					}
					db, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
					if err != nil {
						t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
					}
					return db, NewCollectionManager(db), cleanup
				}
				db, mgr, cleanup := open()
				if _, err := mgr.CreateCollection(&CollectionMeta{Name: "rows_auto"}); err != nil {
					_ = cleanup()
					t.Fatalf("CreateCollection: %v", err)
				}
				col, err := mgr.OpenCollection("rows_auto")
				if err != nil {
					_ = cleanup()
					t.Fatalf("OpenCollection: %v", err)
				}

				const singleRows = 32
				const batchRows = 160
				const totalRows = singleRows + batchRows
				pad := strings.Repeat("row_storage_auto_inherit_compressible_", 8)
				expected := make(map[string][]byte, totalRows)

				for i := 0; i < singleRows; i++ {
					id := fmt.Sprintf("r-%04d", i)
					doc := []byte(fmt.Sprintf(`{"id":"%s","kind":"single","seq":%d,"pad":"%s"}`, id, i, pad))
					expected[id] = doc
					if _, err := col.Insert([]byte(id), doc); err != nil {
						_ = cleanup()
						t.Fatalf("Insert(%s): %v", id, err)
					}
				}
				batchIDs := make([][]byte, batchRows)
				batchDocs := make([][]byte, batchRows)
				for i := 0; i < batchRows; i++ {
					seq := singleRows + i
					id := fmt.Sprintf("r-%04d", seq)
					doc := []byte(fmt.Sprintf(`{"id":"%s","kind":"batch","seq":%d,"pad":"%s"}`, id, seq, pad))
					expected[id] = doc
					batchIDs[i] = []byte(id)
					batchDocs[i] = doc
				}
				if _, err := col.InsertBatch(batchIDs, batchDocs); err != nil {
					_ = cleanup()
					t.Fatalf("InsertBatch: %v", err)
				}
				if err := db.Checkpoint(); err != nil {
					_ = cleanup()
					t.Fatalf("Checkpoint: %v", err)
				}

				framesBefore := inspectRowStoreValueLogFrames(t, dir)
				if framesBefore.compressedFrames == 0 {
					_ = cleanup()
					t.Fatalf("expected compressed value-log frames after checkpoint, got %+v", framesBefore)
				}
				if tc.disableDict && framesBefore.dictFrames != 0 {
					_ = cleanup()
					t.Fatalf("dict-free control unexpectedly wrote dict frames: %+v", framesBefore)
				}

				if _, err := db.CompactStorage(context.Background(), backenddb.CompactStorageOptions{
					Mode: backenddb.CompactStorageFull,
				}); err != nil {
					_ = cleanup()
					t.Fatalf("CompactStorage: %v", err)
				}
				if err := cleanup(); err != nil {
					t.Fatalf("Close(1): %v", err)
				}

				framesAfter := inspectRowStoreValueLogFrames(t, dir)
				if framesAfter.compressedFrames == 0 {
					t.Fatalf("expected compressed value-log frames after compaction, got %+v", framesAfter)
				}
				if tc.disableDict && framesAfter.dictFrames != 0 {
					t.Fatalf("dict-free control unexpectedly wrote dict frames after compaction: %+v", framesAfter)
				}

				_, mgr2, cleanup2 := open()
				defer func() { _ = cleanup2() }()
				col2, err := mgr2.OpenCollection("rows_auto")
				if err != nil {
					t.Fatalf("OpenCollection(reopen): %v", err)
				}
				for i := 0; i < totalRows; i++ {
					id := fmt.Sprintf("r-%04d", i)
					got, err := col2.Get([]byte(id))
					if err != nil || !bytes.Equal(got, expected[id]) {
						t.Fatalf("Get(%s): err=%v got=%q want=%q", id, err, got, expected[id])
					}
				}
				t.Logf("frames before=%+v after=%+v", framesBefore, framesAfter)
				seen := 0
				if _, err := col2.ScanDocumentsFunc(totalRows+1, func(rec DocumentRecord) (bool, error) {
					want, ok := expected[string(rec.ID)]
					if !ok || !bytes.Equal(rec.Document, want) {
						return false, fmt.Errorf("scan mismatch id=%q got=%q want=%q", rec.ID, rec.Document, want)
					}
					seen++
					return true, nil
				}); err != nil {
					t.Fatalf("ScanDocumentsFunc: %v", err)
				}
				if seen != totalRows {
					t.Fatalf("ScanDocumentsFunc saw %d rows, want %d", seen, totalRows)
				}
			})
		}
	})
}

func TestInspectRowStoreValueLogFrames(t *testing.T) {
	const recordFlagGrouped byte = 1 << 0

	appendGroupedRecord := func(buf *bytes.Buffer, recFlags, frameFlags byte, reserved uint8, dictID uint64) {
		var recHdr [valuelog.HeaderSize]byte
		var frameHdr [valuelog.FrameHeaderSize]byte
		recHdr[4] = valuelog.Version
		recHdr[5] = recFlags
		binary.LittleEndian.PutUint32(recHdr[16:20], uint32(len(frameHdr)))
		frameHdr[0] = valuelog.FrameVersion
		frameHdr[1] = frameFlags
		frameHdr[2] = 1
		frameHdr[3] = reserved
		binary.LittleEndian.PutUint64(frameHdr[4:12], dictID)
		buf.Write(recHdr[:])
		buf.Write(frameHdr[:])
	}

	cases := []struct {
		name       string
		recFlags   byte
		frameFlags byte
		reserved   uint8
		dictID     uint64
		want       rowStoreFrameSummary
	}{
		{
			name:       "zstd_dict_reserved_zero",
			recFlags:   recordFlagGrouped,
			frameFlags: valuelog.FrameFlagCompressed,
			reserved:   uint8(valuelog.BlockCodecNone),
			dictID:     42,
			want:       rowStoreFrameSummary{compressedFrames: 1, zstdFrames: 1, dictFrames: 1},
		},
		{
			name:       "lz4_dict",
			recFlags:   recordFlagGrouped,
			frameFlags: valuelog.FrameFlagCompressed,
			reserved:   uint8(valuelog.BlockCodecLZ4),
			dictID:     42,
			want:       rowStoreFrameSummary{compressedFrames: 1, lz4Frames: 1, dictFrames: 1},
		},
		{
			name:       "plain_zstd",
			recFlags:   recordFlagGrouped,
			frameFlags: valuelog.FrameFlagCompressed,
			reserved:   uint8(valuelog.BlockCodecZSTD),
			dictID:     0,
			want:       rowStoreFrameSummary{compressedFrames: 1, zstdFrames: 1},
		},
		{
			name:       "plain_zstd_bytesplit4",
			recFlags:   recordFlagGrouped,
			frameFlags: valuelog.FrameFlagCompressed,
			reserved:   uint8(valuelog.BlockCodecZSTDByteSplit4),
			dictID:     0,
			want:       rowStoreFrameSummary{compressedFrames: 1, zstdFrames: 1},
		},
		{
			name:       "plain_minlz",
			recFlags:   recordFlagGrouped,
			frameFlags: valuelog.FrameFlagCompressed,
			reserved:   uint8(valuelog.BlockCodecMinLZ),
			dictID:     0,
			want:       rowStoreFrameSummary{compressedFrames: 1, minlzFrames: 1},
		},
		{
			name:       "plain_lz4",
			recFlags:   recordFlagGrouped,
			frameFlags: valuelog.FrameFlagCompressed,
			reserved:   uint8(valuelog.BlockCodecLZ4),
			dictID:     0,
			want:       rowStoreFrameSummary{compressedFrames: 1, lz4Frames: 1},
		},
		{
			name:       "compressed_no_dict_reserved_zero_not_zstd",
			recFlags:   recordFlagGrouped,
			frameFlags: valuelog.FrameFlagCompressed,
			reserved:   uint8(valuelog.BlockCodecNone),
			dictID:     0,
			want:       rowStoreFrameSummary{compressedFrames: 1},
		},
		{
			name:       "uncompressed_dict_ignored",
			recFlags:   recordFlagGrouped,
			frameFlags: 0,
			reserved:   uint8(valuelog.BlockCodecNone),
			dictID:     42,
			want:       rowStoreFrameSummary{},
		},
		{
			name:       "ungrouped_ignored",
			recFlags:   0,
			frameFlags: valuelog.FrameFlagCompressed,
			reserved:   uint8(valuelog.BlockCodecNone),
			dictID:     42,
			want:       rowStoreFrameSummary{},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rootDir := t.TempDir()
			vlogDir := backenddb.ValueLogDirPath(rootDir)
			if err := os.MkdirAll(vlogDir, 0o755); err != nil {
				t.Fatalf("MkdirAll: %v", err)
			}
			var buf bytes.Buffer
			appendGroupedRecord(&buf, tc.recFlags, tc.frameFlags, tc.reserved, tc.dictID)
			segPath := filepath.Join(vlogDir, "value-l0-000001.log")
			if err := os.WriteFile(segPath, buf.Bytes(), 0o644); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
			if got := inspectRowStoreValueLogFrames(t, rootDir); got != tc.want {
				t.Fatalf("inspectRowStoreValueLogFrames()=%+v, want %+v", got, tc.want)
			}
		})
	}
}
