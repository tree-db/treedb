package caching

import (
	"context"
	"os"
	"sync/atomic"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/transactionowner"
	"treedb.dev/internal/valuelog"
)

func TestPreferHotValueLogBlockCodec_PolicyMatrix(t *testing.T) {
	ordinaryLane := &lane{id: 0}

	cases := []struct {
		name      string
		setup     func(*DB)
		lane      *lane
		codec     valuelog.BlockCodec
		wantCodec valuelog.BlockCodec
		wantOK    bool
	}{
		{
			name: "block_zstd_hot_minlz_enabled",
			setup: func(db *DB) {
				db.valueLogHotBlockCodecMinLZ = true
				db.valueLogGenerationPolicy = uint8(backenddb.ValueLogGenerationHotWarmCold)
				db.valueLogCompressionMode = uint8(vlogCompressionBlock)
				db.valueLogBlockCodec = valuelog.BlockCodecZSTD
			},
			lane:      ordinaryLane,
			codec:     valuelog.BlockCodecZSTD,
			wantCodec: valuelog.BlockCodecMinLZ,
			wantOK:    true,
		},
		{
			name: "auto_balanced_zstd_hot_minlz_enabled",
			setup: func(db *DB) {
				db.valueLogHotBlockCodecMinLZ = true
				db.valueLogGenerationPolicy = uint8(backenddb.ValueLogGenerationHotWarmCold)
				db.valueLogCompressionMode = uint8(vlogCompressionAuto)
				db.valueLogAutoPolicy = uint8(vlogAutoBalanced)
				db.valueLogBlockCodec = valuelog.BlockCodecZSTD
			},
			lane:      ordinaryLane,
			codec:     valuelog.BlockCodecZSTD,
			wantCodec: valuelog.BlockCodecMinLZ,
			wantOK:    true,
		},
		{
			name: "auto_throughput_zstd_hot_minlz_enabled",
			setup: func(db *DB) {
				db.valueLogHotBlockCodecMinLZ = true
				db.valueLogGenerationPolicy = uint8(backenddb.ValueLogGenerationHotWarmCold)
				db.valueLogCompressionMode = uint8(vlogCompressionAuto)
				db.valueLogAutoPolicy = uint8(vlogAutoThroughput)
				db.valueLogBlockCodec = valuelog.BlockCodecZSTD
			},
			lane:      ordinaryLane,
			codec:     valuelog.BlockCodecZSTD,
			wantCodec: valuelog.BlockCodecMinLZ,
			wantOK:    true,
		},
		{
			name: "auto_balanced_explicit_lz4_opt_out",
			setup: func(db *DB) {
				db.valueLogHotBlockCodecMinLZ = true
				db.valueLogGenerationPolicy = uint8(backenddb.ValueLogGenerationHotWarmCold)
				db.valueLogCompressionMode = uint8(vlogCompressionAuto)
				db.valueLogAutoPolicy = uint8(vlogAutoBalanced)
				db.valueLogBlockCodec = valuelog.BlockCodecLZ4
			},
			lane:      ordinaryLane,
			codec:     valuelog.BlockCodecZSTD,
			wantCodec: valuelog.BlockCodecZSTD,
			wantOK:    false,
		},
		{
			name: "auto_size_opt_out",
			setup: func(db *DB) {
				db.valueLogHotBlockCodecMinLZ = true
				db.valueLogGenerationPolicy = uint8(backenddb.ValueLogGenerationHotWarmCold)
				db.valueLogCompressionMode = uint8(vlogCompressionAuto)
				db.valueLogAutoPolicy = uint8(vlogAutoSize)
			},
			lane:      ordinaryLane,
			codec:     valuelog.BlockCodecZSTD,
			wantCodec: valuelog.BlockCodecZSTD,
			wantOK:    false,
		},
		{
			name: "disabled_flag",
			setup: func(db *DB) {
				db.valueLogHotBlockCodecMinLZ = false
				db.valueLogGenerationPolicy = uint8(backenddb.ValueLogGenerationHotWarmCold)
				db.valueLogCompressionMode = uint8(vlogCompressionBlock)
			},
			lane:      ordinaryLane,
			codec:     valuelog.BlockCodecZSTD,
			wantCodec: valuelog.BlockCodecZSTD,
			wantOK:    false,
		},
		{
			name: "generation_off_opt_out",
			setup: func(db *DB) {
				db.valueLogHotBlockCodecMinLZ = true
				db.valueLogGenerationPolicy = uint8(backenddb.ValueLogGenerationOff)
				db.valueLogCompressionMode = uint8(vlogCompressionBlock)
			},
			lane:      ordinaryLane,
			codec:     valuelog.BlockCodecZSTD,
			wantCodec: valuelog.BlockCodecZSTD,
			wantOK:    false,
		},
		{
			name: "leaf_lane_never_touched",
			setup: func(db *DB) {
				db.valueLogHotBlockCodecMinLZ = true
				db.valueLogGenerationPolicy = uint8(backenddb.ValueLogGenerationHotWarmCold)
				db.valueLogCompressionMode = uint8(vlogCompressionBlock)
				db.indexOuterLeavesInValueLog = true
				db.leafLog.id = leafLogLaneID
			},
			lane:      nil, // resolved to &db.leafLog below
			codec:     valuelog.BlockCodecZSTD,
			wantCodec: valuelog.BlockCodecZSTD,
			wantOK:    false,
		},
		{
			name: "compression_off_never_touched",
			setup: func(db *DB) {
				db.valueLogHotBlockCodecMinLZ = true
				db.valueLogGenerationPolicy = uint8(backenddb.ValueLogGenerationHotWarmCold)
				db.valueLogCompressionMode = uint8(vlogCompressionOff)
			},
			lane:      ordinaryLane,
			codec:     valuelog.BlockCodecZSTD,
			wantCodec: valuelog.BlockCodecZSTD,
			wantOK:    false,
		},
		{
			name: "compression_dict_never_touched",
			setup: func(db *DB) {
				db.valueLogHotBlockCodecMinLZ = true
				db.valueLogGenerationPolicy = uint8(backenddb.ValueLogGenerationHotWarmCold)
				db.valueLogCompressionMode = uint8(vlogCompressionDict)
			},
			lane:      ordinaryLane,
			codec:     valuelog.BlockCodecZSTD,
			wantCodec: valuelog.BlockCodecZSTD,
			wantOK:    false,
		},
		{
			name: "explicit_lz4_never_touched",
			setup: func(db *DB) {
				db.valueLogHotBlockCodecMinLZ = true
				db.valueLogGenerationPolicy = uint8(backenddb.ValueLogGenerationHotWarmCold)
				db.valueLogCompressionMode = uint8(vlogCompressionBlock)
			},
			lane:      ordinaryLane,
			codec:     valuelog.BlockCodecLZ4,
			wantCodec: valuelog.BlockCodecLZ4,
			wantOK:    false,
		},
		{
			name: "explicit_snappy_never_touched",
			setup: func(db *DB) {
				db.valueLogHotBlockCodecMinLZ = true
				db.valueLogGenerationPolicy = uint8(backenddb.ValueLogGenerationHotWarmCold)
				db.valueLogCompressionMode = uint8(vlogCompressionBlock)
			},
			lane:      ordinaryLane,
			codec:     valuelog.BlockCodecSnappy,
			wantCodec: valuelog.BlockCodecSnappy,
			wantOK:    false,
		},
		{
			name: "explicit_minlz_unchanged",
			setup: func(db *DB) {
				db.valueLogHotBlockCodecMinLZ = true
				db.valueLogGenerationPolicy = uint8(backenddb.ValueLogGenerationHotWarmCold)
				db.valueLogCompressionMode = uint8(vlogCompressionBlock)
			},
			lane:      ordinaryLane,
			codec:     valuelog.BlockCodecMinLZ,
			wantCodec: valuelog.BlockCodecMinLZ,
			wantOK:    false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := &DB{}
			tc.setup(db)
			l := tc.lane
			if l == nil {
				l = &db.leafLog
			}
			gotCodec, gotOK := db.preferHotValueLogBlockCodec(l, tc.codec)
			if gotCodec != tc.wantCodec || gotOK != tc.wantOK {
				t.Fatalf("preferHotValueLogBlockCodec() = (%v, %v), want (%v, %v)", gotCodec, gotOK, tc.wantCodec, tc.wantOK)
			}
		})
	}
}

type stubCodecUpgradeBackend struct {
	BackendDB
	token        atomic.Value // backenddb.StateToken
	planResp     atomic.Value // backenddb.ValueLogRewritePlan
	bulkActive   atomic.Bool
	planCalls    atomic.Int64
	rewriteCalls atomic.Int64
	gcCalls      atomic.Int64
	refreshCalls atomic.Int64
}

func (b *stubCodecUpgradeBackend) StateToken() (backenddb.StateToken, bool) {
	if v := b.token.Load(); v != nil {
		return v.(backenddb.StateToken), true
	}
	return backenddb.StateToken{}, false
}

func (b *stubCodecUpgradeBackend) BulkIngestActive() bool {
	return b.bulkActive.Load()
}

func (b *stubCodecUpgradeBackend) RefreshValueLogSet() error {
	b.refreshCalls.Add(1)
	return nil
}

func (b *stubCodecUpgradeBackend) ValueLogRewritePlan(ctx context.Context, opts backenddb.ValueLogRewriteOnlineOptions) (backenddb.ValueLogRewritePlan, error) {
	b.planCalls.Add(1)
	if v := b.planResp.Load(); v != nil {
		return v.(backenddb.ValueLogRewritePlan), nil
	}
	return backenddb.ValueLogRewritePlan{}, nil
}

func (b *stubCodecUpgradeBackend) ValueLogRewriteOnlineForPrivateCOW(owner *transactionowner.Owner, ctx context.Context, opts backenddb.ValueLogRewriteOnlineOptions) (backenddb.ValueLogRewriteStats, error) {
	b.rewriteCalls.Add(1)
	return backenddb.ValueLogRewriteStats{}, nil
}

func (b *stubCodecUpgradeBackend) ValueLogGC(ctx context.Context, opts backenddb.ValueLogGCOptions) (backenddb.ValueLogGCStats, error) {
	b.gcCalls.Add(1)
	return backenddb.ValueLogGCStats{}, nil
}

func newTestCodecUpgradeDB(t *testing.T) (*DB, *stubCodecUpgradeBackend) {
	t.Helper()
	b := &stubCodecUpgradeBackend{}
	b.token.Store(backenddb.StateToken{CommitSeq: 1})
	db := &DB{
		backend:                    b,
		closeCh:                    make(chan struct{}),
		valueLogHotBlockCodecMinLZ: true,
		valueLogGenerationPolicy:   uint8(backenddb.ValueLogGenerationHotWarmCold),
		valueLogCompressionMode:    uint8(vlogCompressionBlock),
		valueLogBlockCodec:         valuelog.BlockCodecZSTD,
		cow: &cowCache{
			txnOwner: transactionowner.New(),
		},
	}
	return db, b
}

func TestPrivateCOWVlogCodecUpgradeAdmissionGatesAndBackoff(t *testing.T) {
	t.Setenv("TREEDB_VLOG_HOT_MINLZ", "")
	_ = os.Unsetenv("TREEDB_VLOG_HOT_MINLZ")
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "0")
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_REWRITE", "0")
	t.Setenv(envVlogCodecUpgradeIntervalMillis, "200")
	t.Setenv(envVlogCodecUpgradeWriteQuietMillis, "500")
	t.Setenv(envVlogCodecUpgradeReadQuietMillis, "200")

	db, b := newTestCodecUpgradeDB(t)
	now := time.Now()

	if !db.privateCOWValueLogCodecUpgradeEnabled() {
		t.Fatalf("expected privateCOWValueLogCodecUpgradeEnabled() == true")
	}

	// Quiet initially -> allowed.
	if ok, reason := db.shouldRunPeriodicPrivateCOWValueLogCodecUpgrade(now); !ok {
		t.Fatalf("expected quiet admission allowed, got skip reason=%q", reason)
	}

	// Write burst suppresses admission.
	db.lastForegroundWriteUnixNano.Store(now.Add(-100 * time.Millisecond).UnixNano())
	if ok, reason := db.shouldRunPeriodicPrivateCOWValueLogCodecUpgrade(now); ok || reason != "write_burst" {
		t.Fatalf("expected write_burst skip, got (%v, %q)", ok, reason)
	}
	db.lastForegroundWriteUnixNano.Store(now.Add(-2 * time.Second).UnixNano())

	// Read burst suppresses admission.
	db.lastForegroundReadUnixNano.Store(now.Add(-50 * time.Millisecond).UnixNano())
	if ok, reason := db.shouldRunPeriodicPrivateCOWValueLogCodecUpgrade(now); ok || reason != "read_burst" {
		t.Fatalf("expected read_burst skip, got (%v, %q)", ok, reason)
	}
	db.lastForegroundReadUnixNano.Store(now.Add(-2 * time.Second).UnixNano())

	// Active foreground iterator suppresses admission.
	db.activeForegroundIterators.Add(1)
	if ok, reason := db.shouldRunPeriodicPrivateCOWValueLogCodecUpgrade(now); ok || reason != "foreground_iterators" {
		t.Fatalf("expected foreground_iterators skip, got (%v, %q)", ok, reason)
	}
	db.activeForegroundIterators.Add(-1)

	// Bulk ingest suppresses admission.
	b.bulkActive.Store(true)
	if ok, reason := db.shouldRunPeriodicPrivateCOWValueLogCodecUpgrade(now); ok || reason != "bulk_ingest" {
		t.Fatalf("expected bulk_ingest skip, got (%v, %q)", ok, reason)
	}
	b.bulkActive.Store(false)

	// Converged latch skips until CommitSeq advances.
	db.latchVlogCodecUpgradeConverged(now, 1)
	if ok, reason := db.shouldRunPeriodicPrivateCOWValueLogCodecUpgrade(now.Add(5 * time.Second)); ok || reason != "converged" {
		t.Fatalf("expected converged skip, got (%v, %q)", ok, reason)
	}
	b.token.Store(backenddb.StateToken{CommitSeq: 2})
	if ok, reason := db.shouldRunPeriodicPrivateCOWValueLogCodecUpgrade(now.Add(5 * time.Second)); !ok {
		t.Fatalf("expected CommitSeq advance to clear converged latch, got skip reason=%q", reason)
	}

	// Backoff engages on no-progress and resets when CommitSeq advances.
	db.recordVlogCodecUpgradeBackoff(now, 2, "no_progress")
	if ok, reason := db.shouldRunPeriodicPrivateCOWValueLogCodecUpgrade(now.Add(100 * time.Millisecond)); ok || reason != "backoff" {
		t.Fatalf("expected backoff skip, got (%v, %q)", ok, reason)
	}
	if got := db.vlogCodecUpgrade.backoffStreakAtom.Load(); got != 1 {
		t.Fatalf("expected backoff_streak=1, got %d", got)
	}
	b.token.Store(backenddb.StateToken{CommitSeq: 3})
	if ok, reason := db.shouldRunPeriodicPrivateCOWValueLogCodecUpgrade(now.Add(500 * time.Millisecond)); !ok {
		t.Fatalf("expected CommitSeq advance to reset backoff, got skip reason=%q", reason)
	}
	if got := db.vlogCodecUpgrade.backoffStreakAtom.Load(); got != 0 {
		t.Fatalf("expected backoff_streak reset to 0, got %d", got)
	}

	// Rewrite budget gating.
	db.valueLogRewriteBudgetBytes = 1 << 20
	db.vlogGenerationRewriteBudgetLastUnixNano.Store(now.Add(500 * time.Millisecond).UnixNano())
	db.vlogGenerationRewriteBudgetTokensBytes.Store(0)
	if ok, reason := db.shouldRunPeriodicPrivateCOWValueLogCodecUpgrade(now.Add(500 * time.Millisecond)); ok || reason != "rewrite_budget" {
		t.Fatalf("expected rewrite_budget skip, got (%v, %q)", ok, reason)
	}
}

func TestForegroundActivityResumeContextCancelsPromptly(t *testing.T) {
	db, _ := newTestCodecUpgradeDB(t)
	now := time.Now()
	db.lastForegroundWriteUnixNano.Store(now.Add(-5 * time.Second).UnixNano())
	db.lastForegroundReadUnixNano.Store(now.Add(-5 * time.Second).UnixNano())
	lastActivity := db.lastForegroundActivityUnixNano()

	ctx, cancel, resumed := db.foregroundActivityResumeContext(lastActivity, 2*time.Second)
	defer cancel()

	// Trigger a foreground write 10ms later and verify prompt cancellation.
	start := time.Now()
	go func() {
		time.Sleep(10 * time.Millisecond)
		db.lastForegroundWriteUnixNano.Store(time.Now().UnixNano())
	}()

	select {
	case <-ctx.Done():
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("expected foregroundActivityResumeContext to cancel promptly on foreground write")
	}
	elapsed := time.Since(start)
	if !resumed.Load() {
		t.Fatalf("expected resumed flag to be true")
	}
	if elapsed > 200*time.Millisecond {
		t.Fatalf("expected prompt cancellation (<200ms), took %v", elapsed)
	}
}

func TestPrivateCOWVlogCodecUpgrade_ConvergesOnParetoAndIncompressibleSkips(t *testing.T) {
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "0")
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_REWRITE", "0")
	t.Setenv(envVlogCodecUpgradeIntervalMillis, "0")
	t.Setenv(envVlogCodecUpgradeWriteQuietMillis, "0")
	t.Setenv(envVlogCodecUpgradeReadQuietMillis, "0")

	db, b := newTestCodecUpgradeDB(t)
	b.planResp.Store(backenddb.ValueLogRewritePlan{
		CodecUpgradeSkippedPareto:         2,
		CodecUpgradeSkippedIncompressible: 1,
	})

	attempted, err := db.runPrivateCOWValueLogCodecUpgradeSlice()
	if err != nil {
		t.Fatalf("runPrivateCOWValueLogCodecUpgradeSlice: %v", err)
	}
	if !attempted {
		t.Fatal("expected slice attempt")
	}
	if b.rewriteCalls.Load() != 0 {
		t.Fatalf("expected 0 rewrite calls for probe-skipped segments, got %d", b.rewriteCalls.Load())
	}
	if got := db.vlogCodecUpgrade.segmentsSkippedPareto.Load(); got != 2 {
		t.Fatalf("segmentsSkippedPareto=%d want 2", got)
	}
	if got := db.vlogCodecUpgrade.segmentsSkippedIncompressible.Load(); got != 1 {
		t.Fatalf("segmentsSkippedIncompressible=%d want 1", got)
	}

	// Must immediately treat probe-skipped sealed segments as converged with
	// zero repeated re-plan spin loops at the same CommitSeq.
	if ok, reason := db.shouldRunPeriodicPrivateCOWValueLogCodecUpgrade(time.Now().Add(time.Minute)); ok || reason != "converged" {
		t.Fatalf("expected converged skip after probe skips, got (%v, %q)", ok, reason)
	}

	stats := make(map[string]string)
	db.appendVlogCodecUpgradeStats(stats)
	if stats["treedb.cache.vlog_generation.codec_upgrade.segments_skipped_pareto"] != "2" {
		t.Fatalf("unexpected pareto stat: %q", stats["treedb.cache.vlog_generation.codec_upgrade.segments_skipped_pareto"])
	}
	if stats["treedb.cache.vlog_generation.codec_upgrade.segments_skipped_incompressible"] != "1" {
		t.Fatalf("unexpected incompressible stat: %q", stats["treedb.cache.vlog_generation.codec_upgrade.segments_skipped_incompressible"])
	}
}

func TestPrivateCOWLeafPack_ConvergesOnCodecUpgradeParetoSkip(t *testing.T) {
	t.Setenv(envLeafGenerationPackMaintenanceWriteBurstGraceMillis, "0")
	t.Setenv(envVlogCodecUpgradeReadQuietMillis, "0")

	db, b := newTestCodecUpgradeDB(t)
	db.indexOuterLeavesInValueLog = true
	now := time.Now()
	if !db.privateCOWLeafPackAllowCodecUpgrade(now) {
		t.Fatal("expected privateCOWLeafPackAllowCodecUpgrade=true before convergence latch")
	}

	// Latch leaf codec-upgrade convergence at CommitSeq=1 (simulating a plan
	// whose sealed fast-codec generations were all skipped as Pareto-optimal or
	// incompressible).
	db.latchLeafCodecUpgradeConverged(1)
	if db.privateCOWLeafPackAllowCodecUpgrade(now) {
		t.Fatal("expected privateCOWLeafPackAllowCodecUpgrade=false while converged at CommitSeq=1")
	}

	// Advancing CommitSeq must automatically clear the latch.
	b.token.Store(backenddb.StateToken{CommitSeq: 2})
	if !db.privateCOWLeafPackAllowCodecUpgrade(now) {
		t.Fatal("expected CommitSeq advance to clear leaf codec-upgrade convergence latch")
	}

	db.vlogCodecUpgrade.leafSkippedPareto.Add(3)
	db.vlogCodecUpgrade.leafSkippedIncompressible.Add(1)
	stats := make(map[string]string)
	db.appendVlogCodecUpgradeStats(stats)
	if stats["treedb.cache.vlog_generation.leaf_pack.codec_upgrade_skipped_pareto"] != "3" {
		t.Fatalf("unexpected leaf pareto stat: %q", stats["treedb.cache.vlog_generation.leaf_pack.codec_upgrade_skipped_pareto"])
	}
	if stats["treedb.cache.vlog_generation.leaf_pack.codec_upgrade_skipped_incompressible"] != "1" {
		t.Fatalf("unexpected leaf incompressible stat: %q", stats["treedb.cache.vlog_generation.leaf_pack.codec_upgrade_skipped_incompressible"])
	}
}
