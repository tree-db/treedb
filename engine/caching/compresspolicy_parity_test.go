package caching

import (
	"bytes"
	"math"
	"os"
	"path/filepath"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

func TestCompressPolicyParity_CachingPredicates(t *testing.T) {
	goals := []compresspolicy.CompressionGoal{
		compresspolicy.GoalAuto,
		compresspolicy.GoalBalanced,
		compresspolicy.GoalWriteSpeed,
		compresspolicy.GoalReadLatency,
		compresspolicy.GoalStorageDense,
		compresspolicy.GoalOff,
	}
	modes := []uint8{
		uint8(vlogCompressionDefault),
		uint8(vlogCompressionOff),
		uint8(vlogCompressionBlock),
		uint8(vlogCompressionDict),
		uint8(vlogCompressionAuto),
	}
	codecs := []valuelog.BlockCodec{
		valuelog.BlockCodecSnappy,
		valuelog.BlockCodecLZ4,
		valuelog.BlockCodecZSTD,
		valuelog.BlockCodecMinLZ,
	}
	autoPolicies := []uint8{
		uint8(vlogAutoBalanced),
		uint8(vlogAutoThroughput),
		uint8(vlogAutoSize),
	}
	genPolicies := []backenddb.ValueLogGenerationPolicy{
		backenddb.ValueLogGenerationDefault,
		backenddb.ValueLogGenerationOff,
		backenddb.ValueLogGenerationHotWarmCold,
	}

	for _, goal := range goals {
		for _, mode := range modes {
			for _, codec := range codecs {
				for _, ap := range autoPolicies {
					for _, gp := range genPolicies {
						for _, hotMinLZ := range []bool{false, true} {
							for _, allowOuterZSTD := range []bool{false, true} {
								db := &DB{
									indexOuterLeavesInValueLog: true,
									valueLogCompressionGoal:    goal,
									valueLogCompressionMode:    mode,
									valueLogBlockCodec:         codec,
									valueLogAutoPolicy:         ap,
									valueLogGenerationPolicy:   uint8(gp),
									valueLogHotBlockCodecMinLZ: hotMinLZ,
									valueLogAllowOuterLeafZSTD: allowOuterZSTD,
									disableJournal:             true,
								}
								db.leafLog = lane{id: leafLogLaneID}

								leafIntent := db.compressPolicyIntent(compresspolicy.TierGen1WarmRewrite, codec)
								leafIntent.Stream = compresspolicy.StreamLeafVLog
								wantTargetZSTD := compresspolicy.TargetCodecIsZSTD(leafIntent)
								if got := db.privateCOWLeafPackTargetCodecIsZSTD(); got != wantTargetZSTD {
									t.Fatalf("goal=%s mode=%d codec=%v ap=%d gp=%d: privateCOWLeafPackTargetCodecIsZSTD=%t want %t",
										goal, mode, codec, ap, gp, got, wantTargetZSTD)
								}

								wantUpgrade := compresspolicy.AllowsGen1CodecUpgrade(
									db.compressPolicyIntent(compresspolicy.TierGen0HotValue, codec),
								)
								if got := db.HotBlockCodecMinLZEnabled(); got != wantUpgrade {
									t.Fatalf("goal=%s mode=%d codec=%v ap=%d gp=%d hotMinLZ=%t: HotBlockCodecMinLZEnabled=%t want %t",
										goal, mode, codec, ap, gp, hotMinLZ, got, wantUpgrade)
								}
							}
						}
					}
				}
			}
		}
	}
}

func TestAppendValueLogOneInternal_HotBlockCodecMinLZ_AndGoalWriteSpeed(t *testing.T) {
	compressible := bytes.Repeat([]byte(`{"kind":"single-record-hot-minlz","tenant":"t1","status":"active","payload":"repeated_content_0123456789"}`), 32)

	cases := []struct {
		name      string
		setupDB   func(*DB)
		wantMinLZ bool
		wantZSTD  bool
	}{
		{
			name: "hot_minlz_flag_direct_single_record",
			setupDB: func(db *DB) {
				db.valueLogCompressionMode = uint8(vlogCompressionBlock)
				db.valueLogBlockCodec = valuelog.BlockCodecZSTD
				db.valueLogGenerationPolicy = uint8(backenddb.ValueLogGenerationHotWarmCold)
				db.valueLogHotBlockCodecMinLZ = true
			},
			wantMinLZ: true,
			wantZSTD:  false,
		},
		{
			name: "goal_write_speed_direct_single_record",
			setupDB: func(db *DB) {
				db.valueLogCompressionGoal = compresspolicy.GoalWriteSpeed
				db.valueLogCompressionMode = uint8(vlogCompressionBlock)
				db.valueLogBlockCodec = valuelog.BlockCodecZSTD
				db.valueLogGenerationPolicy = uint8(backenddb.ValueLogGenerationHotWarmCold)
			},
			wantMinLZ: true,
			wantZSTD:  false,
		},
		{
			name: "goal_storage_dense_direct_single_record_uses_zstd",
			setupDB: func(db *DB) {
				db.valueLogCompressionGoal = compresspolicy.GoalStorageDense
				db.valueLogCompressionMode = uint8(vlogCompressionBlock)
				db.valueLogBlockCodec = valuelog.BlockCodecZSTD
				db.valueLogGenerationPolicy = uint8(backenddb.ValueLogGenerationHotWarmCold)
			},
			wantMinLZ: false,
			wantZSTD:  true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			segPath := filepath.Join(dir, "value-l0-000001.log")
			fileID, err := valuelog.EncodeFileID(0, 1)
			if err != nil {
				t.Fatalf("EncodeFileID: %v", err)
			}
			w, err := valuelog.NewWriter(segPath, fileID)
			if err != nil {
				t.Fatalf("NewWriter: %v", err)
			}
			defer func() { _ = w.Close() }()

			db := &DB{
				dir:         dir,
				closeCh:     make(chan struct{}),
				relaxedSync: true,
			}
			tc.setupDB(db)
			l := &lane{
				id:       0,
				vlog:     w,
				vlogPath: segPath,
				vlogSeq:  1,
			}

			if _, _, err := db.appendValueLogOneInternal(l, 0, nil, 1, compressible, journalDurabilityFlush, false); err != nil {
				t.Fatalf("appendValueLogOneInternal: %v", err)
			}
			if err := w.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}

			f, err := os.Open(segPath)
			if err != nil {
				t.Fatalf("Open(%s): %v", segPath, err)
			}
			defer func() { _ = f.Close() }()
			info, err := f.Stat()
			if err != nil {
				t.Fatalf("Stat: %v", err)
			}
			gotMinLZ := valuelog.ReaderAtHasBlockCodecFrames(f, info.Size(), valuelog.BlockCodecMinLZ)
			gotZSTD := valuelog.ReaderAtHasBlockCodecFrames(f, info.Size(), valuelog.BlockCodecZSTD)
			if gotMinLZ != tc.wantMinLZ || gotZSTD != tc.wantZSTD {
				t.Fatalf("segment codecs: minlz=%t zstd=%t, want minlz=%t zstd=%t (size=%d)",
					gotMinLZ, gotZSTD, tc.wantMinLZ, tc.wantZSTD, info.Size())
			}
		})
	}
}

func TestFlushVlogRequests_HotBlockCodecMinLZ_DictFallbackAndRetainedJSON(t *testing.T) {
	jsonPayload := bytes.Repeat([]byte(`{"kind":"queued-hot-minlz","tenant":"t1","status":"active","payload":"repeated_json_value_0123456789"}`), 32)

	cases := []struct {
		name    string
		setupDB func(*DB)
		req     vlogWriteRequest
	}{
		{
			name: "dict_fallback_to_block_honors_hot_minlz",
			setupDB: func(db *DB) {
				db.valueLogCompressionMode = uint8(vlogCompressionAuto)
				db.valueLogAutoPolicy = uint8(vlogAutoBalanced)
				db.valueLogBlockCodec = valuelog.BlockCodecZSTD
				db.valueLogGenerationPolicy = uint8(backenddb.ValueLogGenerationHotWarmCold)
				db.valueLogHotBlockCodecMinLZ = true
			},
			req: vlogWriteRequest{
				rid:        1,
				value:      jsonPayload,
				dictID:     0,
				writeMode:  vlogWriteDict,
				blockCodec: valuelog.BlockCodecZSTD,
				durability: journalDurabilityFlush,
			},
		},
		{
			name: "retained_storage_first_json_honors_goal_write_speed",
			setupDB: func(db *DB) {
				db.valueLogCompressionGoal = compresspolicy.GoalWriteSpeed
				db.valueLogCompressionMode = uint8(vlogCompressionBlock)
				db.valueLogAutoPolicy = uint8(vlogAutoBalanced)
				db.valueLogBlockCodec = valuelog.BlockCodecZSTD
				db.valueLogGenerationPolicy = uint8(backenddb.ValueLogGenerationHotWarmCold)
				db.forceValueLogPointers = true
			},
			req: vlogWriteRequest{
				rid:        1,
				value:      jsonPayload,
				dictID:     0,
				writeMode:  vlogWriteBlock,
				blockCodec: valuelog.BlockCodecZSTD,
				durability: journalDurabilityFlush,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			segPath := filepath.Join(dir, "value-l0-000001.log")
			fileID, err := valuelog.EncodeFileID(0, 1)
			if err != nil {
				t.Fatalf("EncodeFileID: %v", err)
			}
			w, err := valuelog.NewWriter(segPath, fileID)
			if err != nil {
				t.Fatalf("NewWriter: %v", err)
			}
			defer func() { _ = w.Close() }()

			db := &DB{
				dir:         dir,
				closeCh:     make(chan struct{}),
				relaxedSync: true,
			}
			tc.setupDB(db)
			l := &lane{
				id:       0,
				vlog:     w,
				vlogPath: segPath,
				vlogSeq:  1,
			}
			ack := &vlogAck{}
			ack.wg.Add(1)
			req := tc.req
			req.ack = ack
			// Send two identical requests so grouped-frame block compression runs
			// through flushVlogRequests's full plan + encode path.
			ack2 := &vlogAck{}
			ack2.wg.Add(1)
			req2 := tc.req
			req2.rid = 2
			req2.ack = ack2

			db.flushVlogRequests(l, []vlogWriteRequest{req, req2})
			ack.wg.Wait()
			ack2.wg.Wait()
			if ack.err != nil || ack2.err != nil {
				t.Fatalf("flushVlogRequests errors: req1=%v req2=%v", ack.err, ack2.err)
			}
			if err := w.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}

			f, err := os.Open(segPath)
			if err != nil {
				t.Fatalf("Open(%s): %v", segPath, err)
			}
			defer func() { _ = f.Close() }()
			info, err := f.Stat()
			if err != nil {
				t.Fatalf("Stat: %v", err)
			}
			gotMinLZ := valuelog.ReaderAtHasBlockCodecFrames(f, info.Size(), valuelog.BlockCodecMinLZ)
			gotZSTD := valuelog.ReaderAtHasBlockCodecFrames(f, info.Size(), valuelog.BlockCodecZSTD)
			if !gotMinLZ || gotZSTD {
				t.Fatalf("queued segment codecs: minlz=%t zstd=%t, want minlz=true zstd=false (size=%d)",
					gotMinLZ, gotZSTD, info.Size())
			}
		})
	}
}

func TestReadLatencyGoal_BoundsFrameGroupingKAndRawLimit(t *testing.T) {
	valLane := &lane{id: 0}
	// Seed a very compressible lane ratio (0.10) so uncapped ChooseBlockGroupK
	// would otherwise group up to MaxFrameK (255) for 256 x 256B records.
	minlzIdx := vlogBlockCodecIndex(valuelog.BlockCodecMinLZ)
	valLane.vlogBlockRatioSamples[minlzIdx].Store(4)
	valLane.vlogBlockRatioBits[minlzIdx].Store(math.Float64bits(0.10))

	autoDB := &DB{
		valueLogCompressionGoal:  compresspolicy.GoalAuto,
		valueLogCompressionMode:  uint8(vlogCompressionBlock),
		valueLogBlockCodec:       valuelog.BlockCodecMinLZ,
		valueLogAutoPolicy:       uint8(vlogAutoBalanced),
		valueLogBlockTargetBytes: 256 << 10,
	}
	autoK := autoDB.chooseValueLogBlockWriteK(valLane, 256, 256*256, valuelog.BlockCodecMinLZ)
	if autoK <= 8 {
		t.Fatalf("GoalAuto expected large grouped K (>8) for compressible batch, got %d", autoK)
	}
	if got := autoDB.valueLogBlockRawLimit(valLane, vlogWriteBlock, valuelog.BlockCodecMinLZ, true); got != 0 {
		t.Fatalf("GoalAuto retained raw limit=%d want 0 (unchanged)", got)
	}

	readLatDB := &DB{
		valueLogCompressionGoal:    compresspolicy.GoalReadLatency,
		valueLogCompressionMode:    uint8(vlogCompressionBlock),
		valueLogBlockCodec:         valuelog.BlockCodecMinLZ,
		valueLogAutoPolicy:         uint8(vlogAutoBalanced),
		valueLogBlockTargetBytes:   256 << 10,
		indexOuterLeavesInValueLog: true,
	}
	readLatDB.leafLog = lane{id: leafLogLaneID}

	gotK := readLatDB.chooseValueLogBlockWriteK(valLane, 256, 256*256, valuelog.BlockCodecMinLZ)
	if gotK < 1 || gotK > 8 {
		t.Fatalf("GoalReadLatency chooseValueLogBlockWriteK=%d, want 1..8", gotK)
	}
	gotRetainedK := readLatDB.chooseRetainedStorageFirstValueLogBlockWriteK(valLane, 256, 256*256, valuelog.BlockCodecMinLZ)
	if gotRetainedK < 1 || gotRetainedK > 8 {
		t.Fatalf("GoalReadLatency chooseRetainedStorageFirstValueLogBlockWriteK=%d, want 1..8", gotRetainedK)
	}
	if got := readLatDB.valueLogBlockRawLimit(valLane, vlogWriteBlock, valuelog.BlockCodecMinLZ, false); got <= 0 || got > 32<<10 {
		t.Fatalf("GoalReadLatency value raw limit=%d, want (0, 32KiB]", got)
	}
	if got := readLatDB.valueLogBlockRawLimit(valLane, vlogWriteBlock, valuelog.BlockCodecMinLZ, true); got <= 0 || got > 32<<10 {
		t.Fatalf("GoalReadLatency retained raw limit=%d, want (0, 32KiB]", got)
	}
	if got := readLatDB.valueLogBlockRawLimit(&readLatDB.leafLog, vlogWriteBlock, valuelog.BlockCodecMinLZ, false); got <= 0 || got > 32<<10 {
		t.Fatalf("GoalReadLatency leaf raw limit=%d, want (0, 32KiB]", got)
	}
}
