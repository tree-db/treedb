package db

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"testing"

	"github.com/tree-db/compress/zstd"
	"treedb.dev/engine/page"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

func TestAutoLeafPackDecisions(t *testing.T) {
	t.Run("enforces_stream_leaf_vlog_legality_under_read_latency_and_write_speed", func(t *testing.T) {
		rlIntent := compresspolicy.Intent{
			Goal: compresspolicy.GoalReadLatency,
			Tier: compresspolicy.TierGen0HotLeaf,
		}
		rlDec := compresspolicy.Resolve(rlIntent, compresspolicy.StreamObservation{})
		// Pass an illegal ZSTD codec into baseLeafPackEncodingProfile and an
		// illegal ZSTD PromotionUpgrade into resolveLeafPackEncodingProfile.
		base := baseLeafPackEncodingProfile(rlIntent, rlDec, valuelog.BlockCodecZSTD)
		if reason := compresspolicy.IsCandidateLegalForStream(rlIntent, compresspolicy.StreamLeafVLog, compresspolicy.CandidateID{Codec: base.codec}, page.PageSize, base.allowDict); base.blockCompression && reason != compresspolicy.CandidateExcludeNone {
			t.Fatalf("RED: baseLeafPackEncodingProfile returned illegal codec %v for GoalReadLatency hot leaf (reason=%s)", base.codec, reason)
		}

		badPromo := compresspolicy.PromotionDecision{
			Action:          compresspolicy.PromotionUpgrade,
			TargetCodec:     valuelog.BlockCodecZSTD,
			TargetZSTDLevel: compresspolicy.ZSTDLevelDefault,
			ShouldRewrite:   true,
		}
		resolved := resolveLeafPackEncodingProfile(base, badPromo, true)
		if resolved.blockCompression && compresspolicy.IsZSTDCodec(resolved.codec) {
			t.Fatalf("RED: resolveLeafPackEncodingProfile emitted ZSTD (%v) for GoalReadLatency hot leaf", resolved.codec)
		}

		wsIntent := compresspolicy.Intent{
			Goal:     compresspolicy.GoalWriteSpeed,
			Tier:     compresspolicy.TierGen0HotLeaf,
			Override: compresspolicy.ExplicitOverride{AllowOuterLeafZSTD: false},
		}
		wsDec := compresspolicy.Resolve(wsIntent, compresspolicy.StreamObservation{})
		wsBase := baseLeafPackEncodingProfile(wsIntent, wsDec, valuelog.BlockCodecZSTD)
		if wsBase.blockCompression && compresspolicy.IsZSTDCodec(wsBase.codec) {
			t.Fatalf("RED: baseLeafPackEncodingProfile emitted ZSTD (%v) for GoalWriteSpeed hot leaf without opt-in", wsBase.codec)
		}
		if wsBase.allowDict {
			t.Fatalf("RED: baseLeafPackEncodingProfile allowed dict for GoalWriteSpeed hot leaf")
		}
	})

	t.Run("raw_mode_and_policy_disabled_never_allow_dict", func(t *testing.T) {
		offIntent := compresspolicy.Intent{
			Goal: compresspolicy.GoalOff,
			Tier: compresspolicy.TierGen1WarmRewrite,
		}
		offDec := compresspolicy.Resolve(offIntent, compresspolicy.StreamObservation{})
		offBase := baseLeafPackEncodingProfile(offIntent, offDec, valuelog.BlockCodecZSTD)
		if offBase.blockCompression || offBase.allowDict {
			t.Fatalf("expected GoalOff base profile raw & no-dict, got %+v", offBase)
		}
		rawPromo := compresspolicy.PromotionDecision{
			Action: compresspolicy.PromotionEmitRaw,
		}
		rawResolved := resolveLeafPackEncodingProfile(offBase, rawPromo, true)
		if rawResolved.blockCompression || rawResolved.allowDict || rawResolved.codec != valuelog.BlockCodecNone {
			t.Fatalf("expected PromotionEmitRaw to emit raw & no-dict, got %+v", rawResolved)
		}
	})

	t.Run("heterogeneous_snapshot_pack_pinned_reopen_and_gc", func(t *testing.T) {
		requireLeafGenerationPackPromotionSupport(t)
		dir := t.TempDir()
		openDB := func() (*DB, *rewriteWriter) {
			d, err := Open(Options{
				Dir:                        dir,
				Durability:                 DurabilityWALOffRelaxed,
				DisableBackgroundPrune:     true,
				IndexOuterLeavesInValueLog: true,
				LeafPrefixCompression:      true,
				IndexColumnarLeaves:        true,
				IndexPackedValuePtr:        true,
				ValueLog: ValueLogOptions{
					CompressionGoal: CompressionGoalAuto,
				},
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			ll := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
			ll.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
			d.SetLeafPageLog(ll)
			return d, ll
		}

		d, leafLog := openDB()
		expected := make(map[string][]byte)
		putBatch := func(prefix string, count int, randomVal bool, valLen int) {
			b := d.NewBatch()
			for i := 0; i < count; i++ {
				k := fmt.Sprintf("%s-%05d", prefix, i)
				var v []byte
				if randomVal {
					v = make([]byte, valLen)
					if _, err := rand.Read(v); err != nil {
						t.Fatalf("rand.Read: %v", err)
					}
				} else {
					v = bytes.Repeat([]byte(fmt.Sprintf(`{"k":"%s","s":"comp"},`, k)), (valLen/24)+1)[:valLen]
				}
				expected[k] = v
				if err := b.Set([]byte(k), v); err != nil {
					t.Fatalf("Batch.Set: %v", err)
				}
			}
			if err := b.WriteSync(); err != nil {
				t.Fatalf("Batch.WriteSync: %v", err)
			}
			_ = b.Close()
		}

		// Generation 1: compressible long run.
		putBatch("c", 180, false, 192)
		_, fid1 := currentLeafSegmentOrFatal(t, leafLog)
		rawFID1 := page.ValueLogSegmentID(fid1)
		if err := leafLog.rotateLeaf(); err != nil {
			t.Fatalf("rotateLeaf(1): %v", err)
		}

		// Generation 2: incompressible short & medium runs.
		putBatch("r", 96, true, 256)
		_, fid2 := currentLeafSegmentOrFatal(t, leafLog)
		rawFID2 := page.ValueLogSegmentID(fid2)
		if err := leafLog.rotateLeaf(); err != nil {
			t.Fatalf("rotateLeaf(2): %v", err)
		}

		// Overwrite subset in gen 3 so gen 1 and gen 2 have dead bytes.
		putBatch("c", 40, false, 192)
		putBatch("r", 20, true, 256)
		putBatch("s", 12, false, 64)

		// Pin an old snapshot before packing.
		snap := d.AcquireSnapshot()
		if snap == nil {
			t.Fatal("AcquireSnapshot returned nil")
		}
		verifySnap := func(label string) {
			t.Helper()
			for k, want := range expected {
				got, err := snap.Get([]byte(k))
				if err != nil {
					t.Fatalf("%s snap.Get(%s): %v", label, k, err)
				}
				if !bytes.Equal(got, want) {
					t.Fatalf("%s snap.Get(%s) mismatch", label, k)
				}
			}
			it, err := snap.Iterator(nil, nil)
			if err != nil {
				t.Fatalf("%s snap.Iterator: %v", label, err)
			}
			seen := 0
			for ; it.Valid(); it.Next() {
				seen++
			}
			_ = it.Close()
			if seen != len(expected) {
				t.Fatalf("%s snap scan count=%d want=%d", label, seen, len(expected))
			}
		}
		verifySnap("before_pack")

		manifest := loadLeafGenerationManifestOrFatal(t, dir)
		gen1 := findLeafGenerationByFileID(t, manifest, rawFID1)
		gen2 := findLeafGenerationByFileID(t, manifest, rawFID2)

		stats, err := d.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
			GenerationIDs: []uint64{gen1.GenerationID, gen2.GenerationID},
			Force:         true,
			Sync:          true,
		})
		if err != nil {
			t.Fatalf("LeafGenerationPack: %v", err)
		}
		t.Logf("leaf_pack: pages_copied=%d bytes_copied=%d frames=%d max_k=%d chosen_k=%d classes=%d counters=%+v source_bytes_live=%d source_bytes_dead=%d",
			stats.LeafPagesCopied, stats.BytesCopied, stats.LeafFramesWritten, stats.MaxLeafFrameK, stats.LeafFrameKChosen, stats.LeafProfileClasses, stats.CompressionCounters, stats.SourceBytesLive, stats.SourceBytesDead)
		if stats.CompressionCounters.RequestedIntent == "" || stats.CompressionCounters.EffectiveIntent == "" || stats.CompressionCounters.WinnerCodec == "" || stats.CompressionCounters.SkipReason == "" {
			t.Fatalf("expected all bounded counter keys populated, got %+v", stats.CompressionCounters)
		}
		if stats.LeafFrameKChosen == leafGenerationPackDefaultLeafFrameK {
			t.Fatalf("expected automatic LeafFrameKChosen to adapt away from fixed default %d, got %d (source_bytes_live=%d)",
				leafGenerationPackDefaultLeafFrameK, stats.LeafFrameKChosen, stats.SourceBytesLive)
		}
		if stats.LeafFrameKChosen < 1 || stats.LeafFrameKChosen > valuelog.MaxFrameK {
			t.Fatalf("LeafFrameKChosen=%d out of [1, %d]", stats.LeafFrameKChosen, valuelog.MaxFrameK)
		}
		if stats.LeafProfileClasses == 2 && stats.CompressionCounters.WinnerCodec != "mixed" {
			t.Fatalf("expected heterogeneous WinnerCodec=mixed, got %+v", stats.CompressionCounters)
		}
		if stats.LeafProfileClasses < 1 {
			t.Fatalf("LeafProfileClasses=%d want >= 1", stats.LeafProfileClasses)
		}

		verifySnap("after_pack")
		_ = snap.Close()

		// Run GC and verify current state + reopen.
		if _, err := d.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{}); err != nil {
			t.Fatalf("LeafGenerationGC: %v", err)
		}
		closeNoErr(t, leafLog)
		closeNoErr(t, d)

		d2, ll2 := openDB()
		defer func() {
			closeNoErr(t, ll2)
			closeNoErr(t, d2)
		}()
		for k, want := range expected {
			got, err := d2.Get([]byte(k))
			if err != nil {
				t.Fatalf("reopen Get(%s): %v", k, err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("reopen Get(%s) mismatch", k)
			}
		}
	})

	t.Run("raw_mode_guards_dict_encoder_in_append_leaf_pages", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.MkdirAll(LeafLogDirPath(dir), 0o700); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		w := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
		w.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 1)
		defer func() { _ = w.Close() }()
		w.setLeafBlockCompression(false)
		w.leafBlockCodec = valuelog.BlockCodecNone
		w.SetLeafDictMode(99, []byte("unused-dict-in-raw-mode"), false)

		rc := &leafRefRewriteCtx{
			writer:   w,
			ridAlloc: newRewriteRIDAllocator(1, nil),
		}
		pg := bytes.Repeat([]byte("r"), page.PageSize)
		ptrs, err := rc.appendLeafPagesWithDictControl([][]byte{pg}, false)
		if err != nil {
			t.Fatalf("appendLeafPagesWithDictControl(raw): %v", err)
		}
		if len(ptrs) != 1 {
			t.Fatalf("expected 1 ptr, got %d", len(ptrs))
		}
	})

	t.Run("preserve_unset_leaf_frame_k_sentinel_and_explicit_override", func(t *testing.T) {
		for _, in := range []int{0, -1} {
			got := normalizeLeafGenerationPackOptions(LeafGenerationPackOptions{LeafFrameK: in, Force: true})
			if got.LeafFrameK != in {
				t.Fatalf("normalizeLeafGenerationPackOptions(LeafFrameK=%d) = %d, want sentinel preserved", in, got.LeafFrameK)
			}
		}
		if got := normalizeLeafGenerationPackOptions(LeafGenerationPackOptions{LeafFrameK: valuelog.MaxFrameK + 10, Force: true}); got.LeafFrameK != valuelog.MaxFrameK {
			t.Fatalf("expected positive over-limit LeafFrameK clamped to %d, got %d", valuelog.MaxFrameK, got.LeafFrameK)
		}
		intent := compresspolicy.Intent{Goal: compresspolicy.GoalBalanced, Tier: compresspolicy.TierColdCompact}
		dec := compresspolicy.Resolve(intent, compresspolicy.StreamObservation{})
		rawProf := leafPackEncodingProfile{blockCompression: false, codec: valuelog.BlockCodecNone}
		if k := chooseLeafPackFrameK(intent, dec, 0, rawProf, 16, 16*page.PageSize); k != 1 {
			t.Fatalf("raw automatic LeafFrameK = %d, want 1", k)
		}
		compProf := leafPackEncodingProfile{blockCompression: true, codec: valuelog.BlockCodecZSTD}
		autoK := chooseLeafPackFrameK(intent, dec, 0, compProf, 8, 8*page.PageSize)
		if autoK == leafGenerationPackDefaultLeafFrameK || autoK < 1 || autoK > 8 {
			t.Fatalf("small compressed automatic LeafFrameK = %d, want adapted <= 8 (!= %d)", autoK, leafGenerationPackDefaultLeafFrameK)
		}
		if negK := chooseLeafPackFrameK(intent, dec, -5, compProf, 8, 8*page.PageSize); negK != autoK {
			t.Fatalf("negative sentinel LeafFrameK = %d, want %d", negK, autoK)
		}
		if expK := chooseLeafPackFrameK(intent, dec, 12, compProf, 8, 8*page.PageSize); expK != 12 {
			t.Fatalf("explicit LeafFrameK override = %d, want 12", expK)
		}
	})

	t.Run("heterogeneous_counter_aggregation_order_independent", func(t *testing.T) {
		intent := compresspolicy.Intent{Goal: compresspolicy.GoalBalanced, Tier: compresspolicy.TierColdCompact}
		baseProf := leafPackEncodingProfile{
			blockCompression: true,
			codec:            valuelog.BlockCodecZSTD,
			zstdLevel:        compresspolicy.ZSTDLevelDefault,
		}
		rawA := page.ValueLogFileID(1)
		rawB := page.ValueLogFileID(2)
		perFile := map[uint32]compresspolicy.PromotionDecision{
			rawA: {Action: compresspolicy.PromotionKeepMinLZ, TargetCodec: valuelog.BlockCodecMinLZ},
			rawB: {Action: compresspolicy.PromotionEmitRaw, TargetCodec: valuelog.BlockCodecNone, Incompressible: true},
		}
		for _, tc := range []struct {
			name  string
			order []uint32
		}{
			{name: "minlz_then_raw", order: []uint32{rawA, rawB}},
			{name: "raw_then_minlz", order: []uint32{rawB, rawA}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, _, distinct, counters, _ := aggregateLeafPackCounters(intent, baseProf, tc.order, perFile, compresspolicy.BoundedDecisionCounters{})
				if distinct != 2 {
					t.Fatalf("distinct=%d, want 2", distinct)
				}
				if counters.WinnerCodec != "mixed" {
					t.Fatalf("WinnerCodec=%q, want mixed (must not report fallback ZSTD)", counters.WinnerCodec)
				}
				if counters.SkipReason != "heterogeneous_sources" {
					t.Fatalf("SkipReason=%q, want heterogeneous_sources", counters.SkipReason)
				}
				if !counters.HoldoffActive {
					t.Fatalf("HoldoffActive=false, want true (OR across sources)")
				}
			})
		}
	})

	t.Run("dict_legality_checks_actual_codec_with_is_dict", func(t *testing.T) {
		minlzIntent := compresspolicy.Intent{
			Goal: compresspolicy.GoalAuto,
			Tier: compresspolicy.TierColdCompact,
			Override: compresspolicy.ExplicitOverride{
				HasMode:       true,
				Mode:          compresspolicy.ModeAuto,
				HasBlockCodec: true,
				BlockCodec:    valuelog.BlockCodecMinLZ,
			},
		}
		minlzDec := compresspolicy.Resolve(minlzIntent, compresspolicy.StreamObservation{})
		prof := baseLeafPackEncodingProfile(minlzIntent, minlzDec, valuelog.BlockCodecMinLZ)
		if prof.codec != valuelog.BlockCodecMinLZ {
			t.Fatalf("expected MinLZ codec, got %v", prof.codec)
		}
		if prof.allowDict {
			t.Fatalf("MinLZ outer-leaf pack must not enable ZSTD dict (prof=%+v)", prof)
		}
		resProf, resCounters := resolveLeafPackEncodingProfileForIntent(minlzIntent, prof, compresspolicy.PromotionDecision{
			Action:      compresspolicy.PromotionKeepMinLZ,
			TargetCodec: valuelog.BlockCodecMinLZ,
		}, true)
		if resProf.allowDict {
			t.Fatalf("resolveLeafPackEncodingProfileForIntent allowed dict for MinLZ (prof=%+v counters=%+v)", resProf, resCounters)
		}
		if resCounters.WinnerCodec != "minlz" {
			t.Fatalf("expected WinnerCodec=minlz, got %+v", resCounters)
		}

		// ModeDict with unset BlockCodec falls back to Snappy for block mode,
		// but must resolve dict candidate legality independently to ZSTD.
		dictUnsetIntent := compresspolicy.Intent{
			Goal: compresspolicy.GoalAuto,
			Tier: compresspolicy.TierColdCompact,
			Override: compresspolicy.ExplicitOverride{
				HasMode: true,
				Mode:    compresspolicy.ModeDict,
			},
		}
		dictUnsetDec := compresspolicy.Resolve(dictUnsetIntent, compresspolicy.StreamObservation{})
		dictUnsetProf := baseLeafPackEncodingProfile(dictUnsetIntent, dictUnsetDec, valuelog.BlockCodecSnappy)
		if !dictUnsetProf.allowDict {
			t.Fatalf("expected ModeDict with unset BlockCodec (Snappy fallback) to allow ZSTD outer-leaf dict (prof=%+v)", dictUnsetProf)
		}

		// GoalAuto+ModeBlock with unset/inherited BlockCodec falls back to
		// Snappy at the policy layer (e.g. ProfileNoWALFast+ModeBlock+LZ4
		// matching the profile seed), so it must still allow outer-leaf ZSTD
		// dict reuse. Explicit ModeBlock+Snappy / ModeBlock+MinLZ pins stay
		// rejected.
		blockUnsetIntent := compresspolicy.Intent{
			Goal: compresspolicy.GoalAuto,
			Tier: compresspolicy.TierGen1WarmRewrite,
			Override: compresspolicy.ExplicitOverride{
				HasMode: true,
				Mode:    compresspolicy.ModeBlock,
			},
		}
		blockUnsetDec := compresspolicy.Resolve(blockUnsetIntent, compresspolicy.StreamObservation{})
		blockUnsetProf := baseLeafPackEncodingProfile(blockUnsetIntent, blockUnsetDec, blockUnsetDec.Codec)
		if !blockUnsetProf.allowDict {
			t.Fatalf("expected ModeBlock with unset/inherited BlockCodec (fallback=%v) to allow ZSTD outer-leaf dict (prof=%+v)", blockUnsetDec.Codec, blockUnsetProf)
		}
		for _, tc := range []struct {
			name  string
			codec valuelog.BlockCodec
		}{
			{name: "explicit_snappy", codec: valuelog.BlockCodecSnappy},
			{name: "explicit_minlz", codec: valuelog.BlockCodecMinLZ},
		} {
			pinIntent := compresspolicy.Intent{
				Goal: compresspolicy.GoalAuto,
				Tier: compresspolicy.TierGen1WarmRewrite,
				Override: compresspolicy.ExplicitOverride{
					HasMode:       true,
					Mode:          compresspolicy.ModeBlock,
					HasBlockCodec: true,
					BlockCodec:    tc.codec,
				},
			}
			pinDec := compresspolicy.Resolve(pinIntent, compresspolicy.StreamObservation{})
			pinProf := baseLeafPackEncodingProfile(pinIntent, pinDec, pinDec.Codec)
			if pinProf.allowDict {
				t.Fatalf("%s: expected explicit ModeBlock+%v to reject outer-leaf ZSTD dict (prof=%+v)", tc.name, tc.codec, pinProf)
			}
		}

		// Explicit LZ4 Auto pin must NOT enable the ZSTD outer-leaf dict encoder
		// (would emit ZSTD dict frames while reporting WinnerCodec=lz4).
		lz4AutoIntent := compresspolicy.Intent{
			Goal: compresspolicy.GoalAuto,
			Tier: compresspolicy.TierColdCompact,
			Override: compresspolicy.ExplicitOverride{
				HasMode:       true,
				Mode:          compresspolicy.ModeAuto,
				HasBlockCodec: true,
				BlockCodec:    valuelog.BlockCodecLZ4,
			},
		}
		lz4AutoDec := compresspolicy.Resolve(lz4AutoIntent, compresspolicy.StreamObservation{})
		lz4AutoProf := baseLeafPackEncodingProfile(lz4AutoIntent, lz4AutoDec, valuelog.BlockCodecLZ4)
		if lz4AutoProf.allowDict {
			t.Fatalf("explicit GoalAuto+ModeAuto+LZ4 must not enable ZSTD outer-leaf dict encoder (prof=%+v)", lz4AutoProf)
		}

		// ModeDict with explicit BlockCodecLZ4 fallback must still resolve
		// dict candidate legality independently to ZSTD.
		dictLZ4Intent := compresspolicy.Intent{
			Goal: compresspolicy.GoalAuto,
			Tier: compresspolicy.TierColdCompact,
			Override: compresspolicy.ExplicitOverride{
				HasMode:       true,
				Mode:          compresspolicy.ModeDict,
				HasBlockCodec: true,
				BlockCodec:    valuelog.BlockCodecLZ4,
			},
		}
		dictLZ4Dec := compresspolicy.Resolve(dictLZ4Intent, compresspolicy.StreamObservation{})
		dictLZ4Prof := baseLeafPackEncodingProfile(dictLZ4Intent, dictLZ4Dec, valuelog.BlockCodecLZ4)
		if !dictLZ4Prof.allowDict {
			t.Fatalf("expected ModeDict with BlockCodecLZ4 fallback to allow ZSTD outer-leaf dict (prof=%+v)", dictLZ4Prof)
		}

		// Reconcile WinnerCodec against the actual active dictionary encoding.
		if got := reconcileLeafPackWinnerCounters(nil, nil, dictUnsetProf, true, compresspolicy.BoundedDecisionCounters{}); got.WinnerCodec != "dict_zstd" {
			t.Fatalf("ModeDict unset fallback with active dict WinnerCodec=%q, want dict_zstd", got.WinnerCodec)
		}
		if got := reconcileLeafPackWinnerCounters(nil, nil, dictUnsetProf, false, compresspolicy.BoundedDecisionCounters{}); got.WinnerCodec != "snappy" {
			t.Fatalf("ModeDict unset fallback without active dict WinnerCodec=%q, want snappy", got.WinnerCodec)
		}
		legacyBlockLZ4Prof := leafPackEncodingProfile{blockCompression: true, codec: valuelog.BlockCodecLZ4, allowDict: true}
		if got := reconcileLeafPackWinnerCounters(nil, nil, legacyBlockLZ4Prof, true, compresspolicy.BoundedDecisionCounters{}); got.WinnerCodec != "dict_zstd" {
			t.Fatalf("legacy ModeBlock+LZ4 with active dict WinnerCodec=%q, want dict_zstd", got.WinnerCodec)
		}
		rawProf := leafPackEncodingProfile{blockCompression: false, codec: valuelog.BlockCodecNone}
		f1, f2 := page.ValueLogFileID(1), page.ValueLogFileID(2)
		if got := reconcileLeafPackWinnerCounters([]uint32{1, 2}, map[uint32]leafPackEncodingProfile{f1: dictLZ4Prof, f2: rawProf}, dictLZ4Prof, true, compresspolicy.BoundedDecisionCounters{}); got.WinnerCodec != "mixed" {
			t.Fatalf("heterogeneous dict_zstd+raw WinnerCodec=%q, want mixed", got.WinnerCodec)
		}
		if got := reconcileLeafPackWinnerCounters([]uint32{1, 2}, map[uint32]leafPackEncodingProfile{f1: dictLZ4Prof, f2: legacyBlockLZ4Prof}, dictLZ4Prof, true, compresspolicy.BoundedDecisionCounters{}); got.WinnerCodec != "dict_zstd" {
			t.Fatalf("two profiles both emitting dict_zstd WinnerCodec=%q, want dict_zstd", got.WinnerCodec)
		}

		// Unpinned Auto, Balanced, and StorageDense packs receiving
		// PromotionKeepMinLZ must preserve outer-leaf ZSTD dictionary eligibility
		// (PromotionKeepMinLZ only compares non-dict codecs; dict admission is
		// separately holdout-checked against BestNoDictBytes).
		for _, tc := range []struct {
			name   string
			intent compresspolicy.Intent
		}{
			{name: "unpinned_auto", intent: compresspolicy.Intent{Goal: compresspolicy.GoalAuto, Tier: compresspolicy.TierColdCompact}},
			{name: "balanced", intent: compresspolicy.Intent{Goal: compresspolicy.GoalBalanced, Tier: compresspolicy.TierColdCompact}},
			{name: "storage_dense", intent: compresspolicy.Intent{Goal: compresspolicy.GoalStorageDense, Tier: compresspolicy.TierColdCompact}},
		} {
			dec := compresspolicy.Resolve(tc.intent, compresspolicy.StreamObservation{})
			base := baseLeafPackEncodingProfile(tc.intent, dec, valuelog.BlockCodecZSTD)
			if !base.allowDict {
				t.Fatalf("%s: expected base.allowDict=true, got %+v", tc.name, base)
			}
			keptProf, _ := resolveLeafPackEncodingProfileForIntent(tc.intent, base, compresspolicy.PromotionDecision{
				Action:      compresspolicy.PromotionKeepMinLZ,
				TargetCodec: valuelog.BlockCodecMinLZ,
			}, true)
			if keptProf.codec != valuelog.BlockCodecMinLZ || !keptProf.allowDict {
				t.Fatalf("%s: PromotionKeepMinLZ must keep codec=minlz and allowDict=true, got %+v", tc.name, keptProf)
			}
		}
		// Explicit non-ZSTD pin in GoalAuto+ModeAuto receiving PromotionKeepMinLZ
		// must still reject the ZSTD outer-leaf dictionary.
		pinnedMinLZProf, _ := resolveLeafPackEncodingProfileForIntent(minlzIntent, prof, compresspolicy.PromotionDecision{
			Action:      compresspolicy.PromotionKeepMinLZ,
			TargetCodec: valuelog.BlockCodecMinLZ,
		}, true)
		if pinnedMinLZProf.allowDict {
			t.Fatalf("explicit GoalAuto+ModeAuto+MinLZ pin must reject dict on PromotionKeepMinLZ, got %+v", pinnedMinLZProf)
		}

		// Explicit ZSTDByteSplit4 pin in GoalAuto+ModeAuto must resolve the
		// actual outer-leaf dictionary encoder to plain ZSTD and remain allowed.
		bs4Intent := compresspolicy.Intent{
			Goal: compresspolicy.GoalAuto,
			Tier: compresspolicy.TierColdCompact,
			Override: compresspolicy.ExplicitOverride{
				HasMode:       true,
				Mode:          compresspolicy.ModeAuto,
				HasBlockCodec: true,
				BlockCodec:    valuelog.BlockCodecZSTDByteSplit4,
			},
		}
		bs4Dec := compresspolicy.Resolve(bs4Intent, compresspolicy.StreamObservation{})
		bs4Prof := baseLeafPackEncodingProfile(bs4Intent, bs4Dec, valuelog.BlockCodecZSTDByteSplit4)
		if !bs4Prof.allowDict {
			t.Fatalf("expected GoalAuto+ModeAuto+ZSTDByteSplit4 to allow outer-leaf ZSTD dict, got %+v", bs4Prof)
		}
		bs4KeptProf, _ := resolveLeafPackEncodingProfileForIntent(bs4Intent, bs4Prof, compresspolicy.PromotionDecision{
			Action:      compresspolicy.PromotionKeepMinLZ,
			TargetCodec: valuelog.BlockCodecMinLZ,
		}, true)
		if !bs4KeptProf.allowDict {
			t.Fatalf("expected GoalAuto+ModeAuto+ZSTDByteSplit4 to keep allowDict=true on PromotionKeepMinLZ, got %+v", bs4KeptProf)
		}
	})

	t.Run("mode_dict_with_lz4_fallback_uses_outer_leaf_dict", func(t *testing.T) {
		requireLeafGenerationPackPromotionSupport(t)
		dir := t.TempDir()
		const dictID = uint64(9001)
		leafA := bytes.Repeat([]byte("outer-leaf-mode-dict-lz4-fallback-alpha-"), 128)
		leafB := bytes.Repeat([]byte("outer-leaf-mode-dict-lz4-fallback-bravo-"), 128)
		leafC := bytes.Repeat([]byte("outer-leaf-mode-dict-lz4-fallback-charlie-"), 128)
		dictBytes, err := zstd.BuildDict(zstd.BuildDictOptions{
			ID:       uint32(dictID),
			Contents: [][]byte{leafA, leafB, leafC},
			History:  append([]byte(nil), leafA...),
			Offsets:  [3]int{1, 4, 8},
			Level:    zstd.SpeedFastest,
		})
		if err != nil {
			t.Fatalf("BuildDict: %v", err)
		}
		opts := Options{
			Dir:                        dir,
			Durability:                 DurabilityWALOffRelaxed,
			DisableBackgroundPrune:     true,
			IndexOuterLeavesInValueLog: true,
			LeafPrefixCompression:      true,
			IndexColumnarLeaves:        true,
			IndexPackedValuePtr:        true,
			ValueLog: ValueLogOptions{
				Compression: ValueLogCompressionDict,
				BlockCodec:  ValueLogBlockLZ4,
				DictLookup: func(id uint64) ([]byte, error) {
					if id != dictID {
						return nil, valuelog.ErrMissingDict
					}
					return append([]byte(nil), dictBytes...), nil
				},
				DictCurrentForClass: func(_ context.Context, class string) (uint64, error) {
					if class == "outer_leaf" {
						return dictID, nil
					}
					return 0, nil
				},
				DictLeafPayloadMode: func(_ context.Context, id uint64) (bool, bool, error) {
					if id != dictID {
						return false, false, nil
					}
					return false, true, nil
				},
			},
		}
		d, err := Open(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
		leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
		d.SetLeafPageLog(leafLog)
		defer func() {
			closeNoErr(t, leafLog)
			closeNoErr(t, d)
		}()

		writeLeafGenerationKeys(t, d, "dict-lz4-pack", 2048, 'a')
		_, fileID1 := currentLeafSegmentOrFatal(t, leafLog)
		rawFileID1 := page.ValueLogSegmentID(fileID1)
		if err := leafLog.rotateLeaf(); err != nil {
			t.Fatalf("rotateLeaf: %v", err)
		}
		writeLeafGenerationKeyRange(t, d, "dict-lz4-pack", 0, 1024, 'b')
		writeLeafGenerationKeys(t, d, "dict-lz4-pack-live", 32, 'z')

		manifest := loadLeafGenerationManifestOrFatal(t, dir)
		gen1 := findLeafGenerationByFileID(t, manifest, rawFileID1)
		stats, err := d.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
			GenerationIDs: []uint64{gen1.GenerationID},
			Force:         true,
			Sync:          true,
		})
		if err != nil {
			t.Fatalf("LeafGenerationPack: %v", err)
		}
		if len(stats.CreatedFileIDs) == 0 {
			t.Fatalf("CreatedFileIDs empty, stats=%+v", stats)
		}
		header := readFirstLeafGenerationFrameHeader(t, dir, stats.CreatedFileIDs[0])
		if header.DictID != dictID {
			t.Fatalf("packed leaf frame dictID=%d want %d", header.DictID, dictID)
		}
		if stats.CompressionCounters.WinnerCodec != "dict_zstd" {
			t.Fatalf("expected WinnerCodec=dict_zstd when outer-leaf ZSTD dict was emitted, got %+v", stats.CompressionCounters)
		}
	})

	t.Run("geometry_uses_summed_live_pages_not_compressed_bytes", func(t *testing.T) {
		plan := LeafGenerationPlan{
			Candidates: []LeafGenerationPlanGeneration{
				{GenerationID: 1, LivePages: 12},
				{GenerationID: 2, LivePages: 20},
			},
			CandidateBytesLive: 6 * page.PageSize, // simulates 5.3x compressed live bytes
		}
		livePages := leafPackSourceLivePages(plan)
		if livePages != 32 {
			t.Fatalf("leafPackSourceLivePages = %d, want 32", livePages)
		}
		intent := compresspolicy.Intent{Goal: compresspolicy.GoalStorageDense, Tier: compresspolicy.TierColdCompact}
		dec := compresspolicy.Resolve(intent, compresspolicy.StreamObservation{})
		compProf := leafPackEncodingProfile{blockCompression: true, codec: valuelog.BlockCodecZSTD}
		// 32 live pages (128 KiB raw) must pick a larger K than the compressed
		// 6-page estimate (24 KiB raw).
		kFromPages := chooseLeafPackFrameK(intent, dec, 0, compProf, livePages, plan.CandidateBytesLive)
		kFromBytes := chooseLeafPackFrameK(intent, dec, 0, compProf, 0, plan.CandidateBytesLive)
		if kFromPages <= kFromBytes {
			t.Fatalf("expected K from 32 live pages (%d) > K from compressed bytes (%d)", kFromPages, kFromBytes)
		}
	})

	t.Run("effective_intent_matches_shared_policy_warm_and_cold", func(t *testing.T) {
		for _, tier := range []compresspolicy.LifecycleTier{compresspolicy.TierGen1WarmRewrite, compresspolicy.TierColdCompact} {
			intent := compresspolicy.Intent{Goal: compresspolicy.GoalBalanced, Tier: tier}
			dec := compresspolicy.Resolve(intent, compresspolicy.StreamObservation{})
			base := baseLeafPackEncodingProfile(intent, dec, valuelog.BlockCodecZSTD)
			_, counters := resolveLeafPackEncodingProfileForIntent(intent, base, compresspolicy.PromotionDecision{}, false)
			want := compresspolicy.ResolveEffectiveIntentLabel(intent, compresspolicy.StreamLeafVLog, compresspolicy.ObjectiveAuto)
			if counters.EffectiveIntent != want || want != "leaf_vlog:net_bytes_cold" {
				t.Fatalf("tier=%s EffectiveIntent=%q want %q (leaf_vlog:net_bytes_cold)", tier, counters.EffectiveIntent, want)
			}
		}
	})

	t.Run("auto_raw_single_page_per_profile_on_heterogeneous_packs", func(t *testing.T) {
		compProf := leafPackEncodingProfile{blockCompression: true, codec: valuelog.BlockCodecZSTD, zstdLevel: compresspolicy.ZSTDLevelDefault}
		rawProf := leafPackEncodingProfile{blockCompression: false, codec: valuelog.BlockCodecNone}
		f1 := uint32(1)
		f2 := uint32(2)
		mkPtr := func(fid uint32, idx uint32) page.LeafLogPtr {
			return page.LeafLogPtr{FileID: fid, Offset: uint64(idx * page.PageSize)}
		}
		ptrs := []page.LeafLogPtr{
			mkPtr(f1, 1), mkPtr(f1, 2), mkPtr(f1, 3), mkPtr(f1, 4),
			mkPtr(f2, 1), mkPtr(f2, 2), mkPtr(f2, 3), mkPtr(f2, 4),
		}
		ctx := &leafRefRewriteCtx{
			sourceLeafProfileByFile: map[uint32]leafPackEncodingProfile{
				page.ValueLogFileID(f1): compProf,
				page.ValueLogFileID(f2): rawProf,
			},
			defaultLeafProfile: compProf,
			autoRawSinglePage:  true,
		}
		ranges := ctx.buildLeafPackFrameRanges(ptrs, 4)
		// Compressed run stays grouped (4 pages), raw run splits into K=1 frames.
		if len(ranges) != 5 || ranges[0].end-ranges[0].start != 4 {
			t.Fatalf("expected [4,1,1,1,1] ranges for auto raw single-page, got %+v", ranges)
		}
		for i := 1; i < len(ranges); i++ {
			if ranges[i].end-ranges[i].start != 1 || ranges[i].profile.blockCompression {
				t.Fatalf("expected raw range %d to have K=1, got %+v", i, ranges[i])
			}
		}
		// Explicit positive LeafFrameK (autoRawSinglePage=false) preserves grouped raw ranges.
		ctx.autoRawSinglePage = false
		expRanges := ctx.buildLeafPackFrameRanges(ptrs, 4)
		if len(expRanges) != 2 || expRanges[1].end-expRanges[1].start != 4 {
			t.Fatalf("expected [4,4] ranges for explicit LeafFrameK, got %+v", expRanges)
		}
		// buildEmitFrameRanges honors autoRawSinglePage too.
		emits := make([]coalescedLeafEmit, len(ptrs))
		for i := range emits {
			prof := compProf
			if i >= 4 {
				prof = rawProf
			}
			emits[i] = coalescedLeafEmit{profile: prof}
		}
		ctx.autoRawSinglePage = true
		emitRanges := ctx.buildEmitFrameRanges(emits, 4)
		if len(emitRanges) != 5 || emitRanges[0].end-emitRanges[0].start != 4 {
			t.Fatalf("expected [4,1,1,1,1] emit ranges for auto raw single-page, got %+v", emitRanges)
		}

		// Compressed-first interleaved window [compressed, raw, raw, raw] with K=4:
		// autoRawSinglePage must stop the compressed window at the first raw page
		// and emit every raw page separately (never coalescing into a 4-page raw frame).
		interleaved := []page.LeafLogPtr{
			mkPtr(f1, 1),
			mkPtr(f2, 1), mkPtr(f2, 2), mkPtr(f2, 3),
		}
		ctx.autoRawSinglePage = true
		ilRanges := ctx.buildLeafPackFrameRanges(interleaved, 4)
		if len(ilRanges) != 4 || !ilRanges[0].profile.blockCompression || ilRanges[0].end-ilRanges[0].start != 1 {
			t.Fatalf("expected [comp(1), raw(1), raw(1), raw(1)] for compressed-first auto window, got %+v", ilRanges)
		}
		for i := 1; i < len(ilRanges); i++ {
			if ilRanges[i].end-ilRanges[i].start != 1 || ilRanges[i].profile.blockCompression {
				t.Fatalf("expected interleaved raw range %d to have K=1, got %+v", i, ilRanges[i])
			}
		}
		ilEmits := []coalescedLeafEmit{
			{profile: compProf},
			{profile: rawProf}, {profile: rawProf}, {profile: rawProf},
		}
		ilEmitRanges := ctx.buildEmitFrameRanges(ilEmits, 4)
		if len(ilEmitRanges) != 4 || !ilEmitRanges[0].profile.blockCompression {
			t.Fatalf("expected [comp(1), raw(1), raw(1), raw(1)] emit ranges, got %+v", ilEmitRanges)
		}
		// Explicit positive LeafFrameK (autoRawSinglePage=false) retains majority coalescing.
		ctx.autoRawSinglePage = false
		expILRanges := ctx.buildLeafPackFrameRanges(interleaved, 4)
		if len(expILRanges) != 1 || expILRanges[0].end-expILRanges[0].start != 4 || expILRanges[0].profile.blockCompression {
			t.Fatalf("expected single majority raw(4) range for explicit LeafFrameK, got %+v", expILRanges)
		}
	})

	t.Run("emitted_leaf_winner_codec_tracks_actual_frames", func(t *testing.T) {
		w := &rewriteWriter{}
		// No-benefit raw fallback frame body (compressed flag clear).
		var rawBody [valuelog.FrameHeaderSize]byte
		rawBody[0] = valuelog.FrameVersion
		w.recordEmittedLeafEncodedFrame(rawBody[:])
		if got := w.emittedLeafWinnerCodec(compresspolicy.ZSTDLevelDefault); got != "raw" {
			t.Fatalf("expected raw on uncompressed fallback frame, got %q", got)
		}
		// Single-codec coalesced MinLZ outcome.
		w2 := &rewriteWriter{}
		w2.recordEmittedLeafCodec(valuelog.BlockCodecMinLZ, 0, true)
		if got := w2.emittedLeafWinnerCodec(compresspolicy.ZSTDLevelDefault); got != "minlz" {
			t.Fatalf("expected minlz, got %q", got)
		}
		// Adding a raw frame yields mixed.
		w2.recordEmittedLeafCodec(valuelog.BlockCodecMinLZ, 0, false)
		if got := w2.emittedLeafWinnerCodec(compresspolicy.ZSTDLevelDefault); got != "mixed" {
			t.Fatalf("expected mixed after MinLZ + raw fallback, got %q", got)
		}
		// Encoded ZSTD dict frame records canonical dict_zstd.
		w3 := &rewriteWriter{}
		var dictBody [valuelog.FrameHeaderSize]byte
		dictBody[0] = valuelog.FrameVersion
		dictBody[1] = valuelog.FrameFlagCompressed
		dictBody[3] = byte(valuelog.BlockCodecZSTD)
		dictBody[4] = 1 // DictID = 1
		w3.recordEmittedLeafEncodedFrame(dictBody[:])
		if got := w3.emittedLeafWinnerCodec(compresspolicy.ZSTDLevelDefault); got != "dict_zstd" {
			t.Fatalf("expected dict_zstd, got %q", got)
		}
	})

	t.Run("keep_current_preserves_fast_incumbent_codecs", func(t *testing.T) {
		base := leafPackEncodingProfile{
			blockCompression: true,
			codec:            valuelog.BlockCodecZSTD,
			zstdLevel:        compresspolicy.ZSTDLevelDefault,
			allowDict:        true,
		}
		for _, codec := range []valuelog.BlockCodec{
			valuelog.BlockCodecMinLZ,
			valuelog.BlockCodecLZ4,
			valuelog.BlockCodecSnappy,
		} {
			for _, reason := range []compresspolicy.PromotionSkipReason{
				compresspolicy.PromotionSkipAlreadyOptimal,
				compresspolicy.PromotionSkipParetoOptimal,
			} {
				got := resolveLeafPackEncodingProfile(base, compresspolicy.PromotionDecision{
					Action:      compresspolicy.PromotionKeepCurrent,
					SkipReason:  reason,
					TargetCodec: codec,
				}, true)
				if !got.blockCompression || got.codec != codec || got.zstdLevel != compresspolicy.ZSTDLevelFastest {
					t.Fatalf("codec=%v reason=%v: expected fast incumbent preserved, got %+v", codec, reason, got)
				}
				w := &rewriteWriter{}
				applyPromotionDecisionToRewriteWriter(w, compresspolicy.Decision{}, compresspolicy.PromotionDecision{
					Action:      compresspolicy.PromotionKeepCurrent,
					SkipReason:  reason,
					TargetCodec: codec,
				}, true, true)
				if !w.leafBlockCompression || w.leafBlockCodec != codec {
					t.Fatalf("codec=%v reason=%v: writer expected fast incumbent preserved, got comp=%v codec=%v", codec, reason, w.leafBlockCompression, w.leafBlockCodec)
				}
			}
		}
		// Mixed-raw (BlockCodecNone) KeepCurrent stays on base profile.
		keptBase := resolveLeafPackEncodingProfile(base, compresspolicy.PromotionDecision{
			Action:      compresspolicy.PromotionKeepCurrent,
			SkipReason:  compresspolicy.PromotionSkipAlreadyOptimal,
			TargetCodec: valuelog.BlockCodecNone,
		}, true)
		if keptBase != base {
			t.Fatalf("expected BlockCodecNone KeepCurrent to keep base %+v, got %+v", base, keptBase)
		}
	})
}
