package db

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

func TestLeafPackEncodingProfile_DisableDictFastDecodeScopedToStorageDenseCold(t *testing.T) {
	cases := []struct {
		name string
		goal compresspolicy.CompressionGoal
		tier compresspolicy.LifecycleTier
		want bool
	}{
		{
			name: "storage_dense_cold_compact",
			goal: compresspolicy.GoalStorageDense,
			tier: compresspolicy.TierColdCompact,
			want: true,
		},
		{
			name: "storage_dense_warm_rewrite",
			goal: compresspolicy.GoalStorageDense,
			tier: compresspolicy.TierGen1WarmRewrite,
			want: false,
		},
		{
			name: "balanced_cold_compact",
			goal: compresspolicy.GoalBalanced,
			tier: compresspolicy.TierColdCompact,
			want: false,
		},
		{
			name: "auto_cold_compact",
			goal: compresspolicy.GoalAuto,
			tier: compresspolicy.TierColdCompact,
			want: false,
		},
		{
			name: "read_latency_cold_compact",
			goal: compresspolicy.GoalReadLatency,
			tier: compresspolicy.TierColdCompact,
			want: false,
		},
		{
			name: "write_speed_cold_compact",
			goal: compresspolicy.GoalWriteSpeed,
			tier: compresspolicy.TierColdCompact,
			want: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			intent := compresspolicy.Intent{
				Goal:   tc.goal,
				Tier:   tc.tier,
				Stream: compresspolicy.StreamLeafVLog,
			}
			dec := compresspolicy.Resolve(intent, compresspolicy.StreamObservation{})
			base := baseLeafPackEncodingProfile(intent, dec, dec.Codec)
			if base.disableDictFastDecode != tc.want {
				t.Fatalf("baseLeafPackEncodingProfile(%s).disableDictFastDecode=%v, want %v", tc.name, base.disableDictFastDecode, tc.want)
			}
			upgraded := resolveLeafPackEncodingProfile(base, compresspolicy.PromotionDecision{
				Action:          compresspolicy.PromotionUpgrade,
				TargetCodec:     valuelog.BlockCodecZSTD,
				TargetZSTDLevel: compresspolicy.ZSTDLevelBetter,
			}, true)
			if upgraded.disableDictFastDecode != tc.want {
				t.Fatalf("resolveLeafPackEncodingProfile(Upgrade).disableDictFastDecode=%v, want %v", upgraded.disableDictFastDecode, tc.want)
			}
		})
	}
}

func TestRewriteWriter_SetRuntimeLeafEncodingProfileUpdatesDictFastDecode(t *testing.T) {
	w := newRewriteWriter(t.TempDir(), 0, 0, 0)
	base := leafPackEncodingProfile{
		blockCompression:      true,
		codec:                 valuelog.BlockCodecZSTD,
		zstdLevel:             compresspolicy.ZSTDLevelBetter,
		allowDict:             true,
		disableDictFastDecode: false,
	}
	w.setRuntimeLeafEncodingProfile(base)
	if w.leafDictDisableFastDecode {
		t.Fatalf("expected leafDictDisableFastDecode=false")
	}

	// Only disableDictFastDecode changes; guard must not short-circuit.
	dense := base
	dense.disableDictFastDecode = true
	w.setRuntimeLeafEncodingProfile(dense)
	if !w.leafDictDisableFastDecode {
		t.Fatalf("setRuntimeLeafEncodingProfile short-circuited on disableDictFastDecode toggle")
	}
}

func TestCompactStorageFull_StorageDenseDictFastDecodeRoundTrip(t *testing.T) {
	dir := t.TempDir()
	opts := Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		IndexOuterLeavesInValueLog: true,
		ValueLog: ValueLogOptions{
			CompressionGoal: CompressionGoalStorageDense,
		},
	}
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, defaultValueLogRewriteSegmentBytes, d.valueLogIdentityPins)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	leafLog.setLeafBlockCompression(true)
	leafLog.leafBlockCodec = valuelog.BlockCodecMinLZ
	d.SetLeafPageLog(leafLog)

	const numKeys = 2400
	valFor := func(i int) []byte {
		return []byte(fmt.Sprintf("dense-zstd-payload-shard-%02d-record-%06d-{\"status\":\"active\",\"region\":\"us-west-%d\",\"tier\":\"cold\"}", i%16, i, i%4))
	}
	b := d.NewBatch()
	for i := 0; i < numKeys; i++ {
		if err := b.Set([]byte(fmt.Sprintf("k/%06d", i)), valFor(i)); err != nil {
			_ = b.Close()
			_ = leafLog.Close()
			_ = d.Close()
			t.Fatalf("Set(%d): %v", i, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		_ = b.Close()
		_ = leafLog.Close()
		_ = d.Close()
		t.Fatalf("WriteSync: %v", err)
	}
	_ = b.Close()
	if err := leafLog.Close(); err != nil {
		_ = d.Close()
		t.Fatalf("leafLog.Close: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen with CompressionGoalStorageDense and run CompactStorageFull.
	d2, err := Open(opts)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	leafLog2 := newRewriteWriter(ValueLogDirPath(dir), 0, 0, defaultValueLogRewriteSegmentBytes, d2.valueLogIdentityPins)
	leafLog2.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	leafLog2.setLeafBlockCompression(true)
	leafLog2.leafBlockCodec = valuelog.BlockCodecMinLZ
	d2.SetLeafPageLog(leafLog2)

	if _, err := d2.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageFull}); err != nil {
		_ = leafLog2.Close()
		_ = d2.Close()
		t.Fatalf("CompactStorageFull: %v", err)
	}
	if err := leafLog2.Close(); err != nil {
		_ = d2.Close()
		t.Fatalf("leafLog2.Close: %v", err)
	}
	if err := d2.Close(); err != nil {
		t.Fatalf("d2.Close: %v", err)
	}

	// Reopen clean and verify 100% key/value parity.
	d3, err := Open(opts)
	if err != nil {
		t.Fatalf("Reopen(verify): %v", err)
	}
	defer func() { _ = d3.Close() }()
	for i := 0; i < numKeys; i++ {
		got, err := d3.Get([]byte(fmt.Sprintf("k/%06d", i)))
		if err != nil {
			t.Fatalf("Get(%d): %v", i, err)
		}
		if !bytes.Equal(got, valFor(i)) {
			t.Fatalf("Get(%d) mismatch", i)
		}
	}
}
