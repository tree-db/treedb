package caching

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

func seedPointerBackedBackend(t *testing.T, d *backenddb.DB, dir string, fileSeq uint32, keys []string, vals [][]byte, codec valuelog.BlockCodec) {
	t.Helper()
	vlogDir := backenddb.ValueLogDirPath(dir)
	if err := os.MkdirAll(vlogDir, 0o700); err != nil {
		t.Fatalf("MkdirAll(%s): %v", vlogDir, err)
	}
	fileID, err := valuelog.EncodeFileID(0, fileSeq)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	path := filepath.Join(vlogDir, fmt.Sprintf("value-l0-%06d.log", fileSeq))
	w, err := valuelog.NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	w.SetBlockCompression(codec, codec != valuelog.BlockCodecNone)
	recs := make([]valuelog.Record, len(keys))
	for i := range keys {
		recs[i] = valuelog.Record{RID: uint64(fileSeq)*10000 + uint64(i+1), Value: vals[i]}
	}
	ptrs, err := w.AppendFrame(0, nil, recs)
	if err != nil {
		_ = w.Close()
		t.Fatalf("AppendFrame: %v", err)
	}
	if err := w.Sync(); err != nil {
		_ = w.Close()
		t.Fatalf("Sync: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	b := d.NewBatch()
	defer func() { _ = b.Close() }()
	pb, ok := b.(interface {
		SetPointer(key []byte, ptr page.ValuePtr) error
	})
	if !ok {
		t.Fatalf("batch %T does not implement SetPointer", b)
	}
	for i := range keys {
		if err := pb.SetPointer([]byte(keys[i]), ptrs[i]); err != nil {
			t.Fatalf("SetPointer(%s): %v", keys[i], err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
}

func TestAutoOnlineMaintenanceParity(t *testing.T) {
	t.Run("bounded_decision_counters_emitted_even_when_disabled", func(t *testing.T) {
		db := &DB{
			valueLogCompressionGoal: compresspolicy.GoalAuto,
			valueLogBlockCodec:      valuelog.BlockCodecMinLZ,
		}
		stats := make(map[string]string)
		db.appendVlogCodecUpgradeStats(stats)

		required := []string{
			"treedb.cache.vlog_generation.codec_upgrade.requested_intent",
			"treedb.cache.vlog_generation.codec_upgrade.effective_intent",
			"treedb.cache.vlog_generation.codec_upgrade.winner_codec",
			"treedb.cache.vlog_generation.codec_upgrade.skip_reason",
			"treedb.cache.vlog_generation.codec_upgrade.holdoff_active",
		}
		for _, k := range required {
			v, ok := stats[k]
			if !ok || v == "" {
				t.Fatalf("missing bounded decision counter key %q in appendVlogCodecUpgradeStats (got %q, ok=%v)", k, v, ok)
			}
		}
		if got := stats["treedb.cache.vlog_generation.codec_upgrade.effective_intent"]; got != "value_vlog:net_bytes_cold" {
			t.Fatalf("expected GoalAuto warm rewrite effective_intent=value_vlog:net_bytes_cold, got %q", got)
		}

		// Record a bounded incompressible decision, then trigger convergence,
		// backoff reset, and an arbitrary error string: legacy last_skip_reason
		// updates, while the bounded 5-key decision snapshot stays intact.
		db.recordVlogCodecUpgradeDecisionCounters(compresspolicy.BoundedDecisionCounters{
			RequestedIntent: "auto",
			EffectiveIntent: "value_vlog:net_bytes_cold",
			WinnerCodec:     "raw",
			SkipReason:      "incompressible",
			HoldoffActive:   true,
		})
		db.latchVlogCodecUpgradeConverged(db.vlogCodecUpgrade.lastAttemptAt, 10)
		stats = make(map[string]string)
		db.appendVlogCodecUpgradeStats(stats)
		if got := stats["treedb.cache.vlog_generation.codec_upgrade.last_skip_reason"]; got != "converged" {
			t.Fatalf("expected legacy last_skip_reason=converged, got %q", got)
		}
		if got := stats["treedb.cache.vlog_generation.codec_upgrade.skip_reason"]; got != "incompressible" {
			t.Fatalf("convergence overwrote bounded skip_reason: got %q want incompressible", got)
		}
		if got := stats["treedb.cache.vlog_generation.codec_upgrade.holdoff_active"]; got != "true" {
			t.Fatalf("convergence cleared holdoff_active: got %q want true", got)
		}

		db.resetVlogCodecUpgradeBackoff(db.vlogCodecUpgrade.lastAttemptAt, 11)
		stats = make(map[string]string)
		db.appendVlogCodecUpgradeStats(stats)
		if got := stats["treedb.cache.vlog_generation.codec_upgrade.skip_reason"]; got != "incompressible" {
			t.Fatalf("backoff reset overwrote bounded skip_reason: got %q want incompressible", got)
		}

		db.observeVlogCodecUpgradeSkip("variable_error: disk path=/tmp/xyz errno=5")
		stats = make(map[string]string)
		db.appendVlogCodecUpgradeStats(stats)
		if got := stats["treedb.cache.vlog_generation.codec_upgrade.last_skip_reason"]; got != "variable_error: disk path=/tmp/xyz errno=5" {
			t.Fatalf("expected legacy last_skip_reason to preserve error text, got %q", got)
		}
		if got := stats["treedb.cache.vlog_generation.codec_upgrade.skip_reason"]; got != "incompressible" {
			t.Fatalf("variable error text leaked into bounded skip_reason: got %q want incompressible", got)
		}
	})

	t.Run("quick_compact_does_not_trigger_unbudgeted_codec_upgrade_and_online_matches_offline_after_reopen", func(t *testing.T) {
		onlineDir := filepath.Join(t.TempDir(), "online")
		offlineDir := filepath.Join(t.TempDir(), "offline")

		openBackend := func(dir string) *backenddb.DB {
			t.Helper()
			d, err := backenddb.Open(backenddb.Options{
				Dir:                    dir,
				Durability:             backenddb.DurabilityWALOffRelaxed,
				DisableBackgroundPrune: true,
				ValueLog: backenddb.ValueLogOptions{
					PointerThreshold: 1,
					CompressionGoal:  backenddb.CompressionGoalAuto,
				},
			})
			if err != nil {
				t.Fatalf("Open(%s): %v", dir, err)
			}
			return d
		}

		keys := make([]string, 128)
		vals := make([][]byte, 128)
		want := make(map[string][]byte, 128)
		for i := range keys {
			keys[i] = fmt.Sprintf("k-%04d", i)
			vals[i] = bytes.Repeat([]byte(fmt.Sprintf(`{"k":"%s","payload":"compressible-online-offline-parity"},`, keys[i])), 40)[:2048]
			want[keys[i]] = vals[i]
		}

		onlineDB := openBackend(onlineDir)
		offlineDB := openBackend(offlineDir)
		seedPointerBackedBackend(t, onlineDB, onlineDir, 1, keys, vals, valuelog.BlockCodecMinLZ)
		seedPointerBackedBackend(t, offlineDB, offlineDir, 1, keys, vals, valuelog.BlockCodecMinLZ)

		// Pin a snapshot on the online DB before rewrite + concurrent update.
		snap := onlineDB.AcquireSnapshot()
		if snap == nil {
			t.Fatal("AcquireSnapshot returned nil")
		}
		defer func() { _ = snap.Close() }()

		// Verify Quick compact never runs an unbudgeted full codec-upgrade rewrite.
		quickStats, err := onlineDB.CompactStorage(context.Background(), backenddb.CompactStorageOptions{
			Mode: backenddb.CompactStorageQuick,
		})
		if err != nil {
			t.Fatalf("CompactStorage(Quick): %v", err)
		}
		if quickStats.ValueLogRewritePlan.CodecUpgradeSegments > 0 {
			t.Fatalf("CompactStorage(Quick) scheduled unbudgeted codec-upgrade rewrite (%d segments)", quickStats.ValueLogRewritePlan.CodecUpgradeSegments)
		}

		// Canceled context before online rewrite must leave newer writes and old snapshot intact.
		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := onlineDB.ValueLogRewriteOnline(canceledCtx, backenddb.ValueLogRewriteOnlineOptions{
			BatchSize: 16,
		}); err == nil {
			t.Fatalf("expected canceled ValueLogRewriteOnline to return error")
		}

		// Newer update written to segment 2 before resumed bounded online rewrite.
		updatedVal := bytes.Repeat([]byte("newer-write-wins-"), 130)[:2048]
		seedPointerBackedBackend(t, onlineDB, onlineDir, 2, []string{"k-0005"}, [][]byte{updatedVal}, valuelog.BlockCodecMinLZ)
		seedPointerBackedBackend(t, offlineDB, offlineDir, 2, []string{"k-0005"}, [][]byte{updatedVal}, valuelog.BlockCodecMinLZ)

		// Pinned snapshot still sees the old value for k-0005.
		oldGot, err := snap.Get([]byte("k-0005"))
		if err != nil || !bytes.Equal(oldGot, want["k-0005"]) {
			t.Fatalf("pinned snapshot k-0005 corrupted before rewrite: err=%v match=%v", err, bytes.Equal(oldGot, want["k-0005"]))
		}

		// Resumed bounded online rewrite slice.
		rwStats, err := onlineDB.ValueLogRewriteOnline(context.Background(), backenddb.ValueLogRewriteOnlineOptions{
			BatchSize:      32,
			MaxCopiedBytes: 1 << 20,
		})
		if err != nil {
			t.Fatalf("ValueLogRewriteOnline(resume): %v", err)
		}
		if rwStats.CompressionCounters.RequestedIntent == "" || rwStats.CompressionCounters.EffectiveIntent == "" || rwStats.CompressionCounters.WinnerCodec == "" || rwStats.CompressionCounters.SkipReason == "" {
			t.Fatalf("expected all 5 bounded counter keys populated, got %+v", rwStats.CompressionCounters)
		}
		t.Logf("online_rewrite: copied_records=%d copied_bytes=%d src_processed=%d counters=%+v",
			rwStats.ValueRecordsCopied, rwStats.ValueBytesCopied, rwStats.SourceBytesProcessed, rwStats.CompressionCounters)

		// Second pass must remain logically identical and stable.
		if _, err := onlineDB.ValueLogRewriteOnline(context.Background(), backenddb.ValueLogRewriteOnlineOptions{
			BatchSize:      32,
			MaxCopiedBytes: 1 << 20,
		}); err != nil {
			t.Fatalf("ValueLogRewriteOnline(second_pass): %v", err)
		}

		// Pinned snapshot MUST still see original value after online rewrite.
		oldGotAfter, err := snap.Get([]byte("k-0005"))
		if err != nil || !bytes.Equal(oldGotAfter, want["k-0005"]) {
			t.Fatalf("pinned snapshot k-0005 corrupted after rewrite: err=%v match=%v", err, bytes.Equal(oldGotAfter, want["k-0005"]))
		}
		_ = snap.Close()

		want["k-0005"] = updatedVal
		if err := onlineDB.Close(); err != nil {
			t.Fatalf("online Close: %v", err)
		}
		if err := offlineDB.Close(); err != nil {
			t.Fatalf("offline Close: %v", err)
		}

		// Offline rewrite on the identical seeded copy.
		if _, err := backenddb.ValueLogRewriteOffline(backenddb.Options{
			Dir:        offlineDir,
			Durability: backenddb.DurabilityWALOffRelaxed,
			ValueLog: backenddb.ValueLogOptions{
				PointerThreshold: 1,
				CompressionGoal:  backenddb.CompressionGoalAuto,
			},
		}); err != nil {
			t.Fatalf("ValueLogRewriteOffline: %v", err)
		}

		onlineReopen := openBackend(onlineDir)
		offlineReopen := openBackend(offlineDir)
		defer func() {
			_ = onlineReopen.Close()
			_ = offlineReopen.Close()
		}()
		for k, wantV := range want {
			gotOn, err := onlineReopen.Get([]byte(k))
			if err != nil || !bytes.Equal(gotOn, wantV) {
				t.Fatalf("online reopen Get(%s) mismatch: err=%v", k, err)
			}
			gotOff, err := offlineReopen.Get([]byte(k))
			if err != nil || !bytes.Equal(gotOff, wantV) {
				t.Fatalf("offline reopen Get(%s) mismatch: err=%v", k, err)
			}
		}
	})
}
