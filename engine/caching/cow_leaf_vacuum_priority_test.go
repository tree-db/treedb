package caching

import (
	"context"
	"os"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/transactionowner"
)

type noCandidatesPackBackend struct {
	*privateCOWPackHeldBackend
	debtCalls int
	packCalls int
	ran       bool
}

func (b *noCandidatesPackBackend) LeafGenerationSealedDebt() (int, int64) {
	b.debtCalls++
	return b.privateCOWPackHeldBackend.LeafGenerationSealedDebt()
}

func (b *noCandidatesPackBackend) LeafGenerationPackRunOnceForPrivateCOW(owner *transactionowner.Owner, ctx context.Context, opts backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
	b.packCalls++
	if b.ran {
		return backenddb.LeafGenerationPackRunOnceStats{
			Ran: true,
			Plan: backenddb.LeafGenerationPlan{
				Admission:            "eligible",
				ExpectedReclaimBytes: 2 * privateCOWLeafPackEmergencyDebtBytes,
			},
			Selection: backenddb.LeafGenerationPackSelection{
				ExpectedReclaimBytes: privateCOWLeafPackEmergencyDebtBytes,
			},
		}, nil
	}
	return backenddb.LeafGenerationPackRunOnceStats{SkipReason: "plan_admission:no_candidates"}, nil
}

func TestPrivateCOWLeafPackYieldsToIndexVacuumPriority(t *testing.T) {
	cache, backend := privateCOWPackFixture(t)
	t.Setenv(envDisableVlogGenerationLoop, "0")
	if err := os.Unsetenv(envEnableLeafGenerationPackMaintenance); err != nil {
		t.Fatal(err)
	}
	backend.forceNoop = true
	backend.overrideDebt = true
	backend.debtGenerations = privateCOWLeafPackDebtGenerations
	backend.debtBytes = privateCOWLeafPackEmergencyDebtBytes
	cache.vlogGenerationLeafPackLastAttemptErrored.Store(false)
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)

	priority := true
	cache.SetIndexVacuumPriorityCheck(func() bool { return priority })

	if ok, reason := cache.shouldRunPeriodicPrivateCOWLeafPack(time.Now()); ok || reason != "index_vacuum_priority" {
		t.Fatalf("shouldRunPeriodicPrivateCOWLeafPack() = (%v, %q), want (false, %q)", ok, reason, "index_vacuum_priority")
	}
	// maybeRunPeriodicVlogGenerationMaintenance may still return true because #937
	// falls through to online value_vlog maintenance when leaf pack yields; verify
	// that private-COW leaf pack itself did not run and recorded the skip reason.
	_ = cache.maybeRunPeriodicVlogGenerationMaintenance(false)
	if backend.calls != 0 {
		t.Fatalf("periodic leaf pack ran while index vacuum priority active: calls=%d skip=%q", backend.calls, atomicValueString(&cache.vlogGenerationLeafPackLastSkipReason))
	}
	if got := atomicValueString(&cache.vlogGenerationLeafPackLastSkipReason); got != "index_vacuum_priority" {
		t.Fatalf("lastSkipReason=%q want %q", got, "index_vacuum_priority")
	}
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); attempted || err != nil || backend.calls != 0 {
		t.Fatalf("runPrivateCOWLeafPackSlice ran while index vacuum priority active: attempted=%v err=%v calls=%d", attempted, err, backend.calls)
	}

	priority = false
	if ran := cache.maybeRunPeriodicVlogGenerationMaintenance(false); !ran || backend.calls != 1 {
		t.Fatalf("periodic leaf pack did not resume after index vacuum priority cleared: ran=%v calls=%d", ran, backend.calls)
	}
}

func TestPrivateCOWLeafPackEmergencyDebtOverridesIndexVacuumPriority(t *testing.T) {
	cases := []struct {
		name                 string
		debtGenerations      int
		lastPlanReclaimBytes int64
	}{
		{
			name:            "sealed_generations_threshold",
			debtGenerations: privateCOWLeafPackEmergencyDebtGenerations,
		},
		{
			name:                 "last_plan_reclaim_bytes_threshold",
			debtGenerations:      privateCOWLeafPackDebtGenerations,
			lastPlanReclaimBytes: privateCOWLeafPackEmergencyDebtBytes,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cache, base := privateCOWPackFixture(t)
			backend := &noCandidatesPackBackend{privateCOWPackHeldBackend: base}
			cache.backend = backend
			t.Setenv(envDisableVlogGenerationLoop, "0")
			if err := os.Unsetenv(envEnableLeafGenerationPackMaintenance); err != nil {
				t.Fatal(err)
			}
			base.overrideDebt = true
			base.debtGenerations = tc.debtGenerations
			base.debtBytes = 0
			cache.vlogGenerationLeafPackLastPlanReclaimBytes.Store(tc.lastPlanReclaimBytes)
			cache.vlogGenerationLeafPackLastAttemptErrored.Store(false)
			cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
			cache.SetIndexVacuumPriorityCheck(func() bool { return true })

			if ok, reason := cache.shouldRunPeriodicPrivateCOWLeafPack(time.Now()); !ok || reason != "" {
				t.Fatalf("shouldRunPeriodicPrivateCOWLeafPack() = (%v, %q), want (true, \"\")", ok, reason)
			}
			if ran := cache.maybeRunPeriodicVlogGenerationMaintenance(false); !ran || backend.packCalls != 1 {
				t.Fatalf("periodic emergency leaf pack starved by index vacuum priority: ran=%v calls=%d skip=%q",
					ran, backend.packCalls, atomicValueString(&cache.vlogGenerationLeafPackLastSkipReason))
			}

			// The first real slice returned plan_admission:no_candidates. Without
			// seeding the latch manually, overwrite diagnostic skip telemetry and
			// verify another slice does NOT re-enter the planner (or walk
			// LeafGenerationSealedDebt in periodic preflight) past the 3s debt
			// interval but before the 30s retry interval.
			cache.observeVlogGenerationLeafPackAdmissionSkip("foreground_iterators")
			cache.vlogGenerationLeafPackLastPlanReclaimBytes.Store(tc.lastPlanReclaimBytes)
			cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(time.Now().Add(-(privateCOWLeafPackDebtInterval + time.Second)).UnixNano())
			debtBefore := backend.debtCalls
			if ok, reason := cache.shouldRunPeriodicPrivateCOWLeafPack(time.Now()); ok || reason != "index_vacuum_priority" {
				t.Fatalf("shouldRunPeriodicPrivateCOWLeafPack during 30s no-candidate backoff = (%v, %q), want (false, %q)",
					ok, reason, "index_vacuum_priority")
			}
			if backend.debtCalls != debtBefore {
				t.Fatalf("shouldRunPeriodicPrivateCOWLeafPack walked LeafGenerationSealedDebt during backoff: before=%d after=%d",
					debtBefore, backend.debtCalls)
			}
			if attempted, err := cache.runPrivateCOWLeafPackSlice(); attempted || err != nil || backend.packCalls != 1 {
				t.Fatalf("runPrivateCOWLeafPackSlice bypassed 30s no-candidate backoff after admission skip overwrite: attempted=%v err=%v calls=%d",
					attempted, err, backend.packCalls)
			}

			// Once the 30s retry interval expires, direct runPrivateCOWLeafPackSlice
			// reaches the planner again under emergency debt.
			cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(time.Now().Add(-(privateCOWLeafPackInterval + time.Second)).UnixNano())
			if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil || backend.packCalls != 2 {
				t.Fatalf("runPrivateCOWLeafPackSlice emergency override failed after 30s backoff: attempted=%v err=%v calls=%d",
					attempted, err, backend.packCalls)
			}
		})
	}
}

func TestPrivateCOWLeafPackProductiveEmergencyPackKeeps3sCadenceAcrossCooldownTick(t *testing.T) {
	cache, base := privateCOWPackFixture(t)
	backend := &noCandidatesPackBackend{privateCOWPackHeldBackend: base, ran: true}
	cache.backend = backend
	t.Setenv(envDisableVlogGenerationLoop, "0")
	if err := os.Unsetenv(envEnableLeafGenerationPackMaintenance); err != nil {
		t.Fatal(err)
	}
	base.overrideDebt = true
	base.debtGenerations = privateCOWLeafPackEmergencyDebtGenerations
	base.debtBytes = 0
	cache.vlogGenerationLeafPackLastAttemptErrored.Store(false)
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	cache.vlogGenerationLeafPackGCLastDeletedGenerations.Store(0)
	cache.SetIndexVacuumPriorityCheck(func() bool { return true })

	if ran := cache.maybeRunPeriodicVlogGenerationMaintenance(false); !ran || backend.packCalls != 1 {
		t.Fatalf("initial productive emergency pack did not run: ran=%v calls=%d skip=%q",
			ran, backend.packCalls, atomicValueString(&cache.vlogGenerationLeafPackLastSkipReason))
	}

	// Simulate the next 1-second cooldown tick writing index_vacuum_priority
	// into diagnostic skip telemetry while GC deleted zero generations.
	cache.vlogGenerationLeafPackGCLastDeletedGenerations.Store(0)
	_ = cache.maybeRunPeriodicVlogGenerationMaintenance(false)
	if backend.packCalls != 1 {
		t.Fatalf("cooldown tick ran pack early: calls=%d", backend.packCalls)
	}
	if got := atomicValueString(&cache.vlogGenerationLeafPackLastSkipReason); got != "index_vacuum_priority" {
		t.Fatalf("cooldown skip reason = %q, want %q", got, "index_vacuum_priority")
	}

	// Once the 3-second debt interval elapses (well before 30s), the productive
	// emergency pack must remain eligible on the 3-second cadence.
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(time.Now().Add(-(privateCOWLeafPackDebtInterval + time.Second)).UnixNano())
	if ran := cache.maybeRunPeriodicVlogGenerationMaintenance(false); !ran || backend.packCalls != 2 {
		t.Fatalf("productive emergency pack slowed down after cooldown tick: ran=%v calls=%d skip=%q",
			ran, backend.packCalls, atomicValueString(&cache.vlogGenerationLeafPackLastSkipReason))
	}
}

func TestPrivateCOWLeafPackVacuumPriorityCachesNegativeEmergencyDebtProbe(t *testing.T) {
	cache, base := privateCOWPackFixture(t)
	backend := &noCandidatesPackBackend{privateCOWPackHeldBackend: base}
	cache.backend = backend
	base.overrideDebt = true
	base.debtGenerations = privateCOWLeafPackDebtGenerations
	base.debtBytes = 0
	cache.vlogGenerationLeafPackLastPlanReclaimBytes.Store(0)
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	cache.SetIndexVacuumPriorityCheck(func() bool { return true })

	now := time.Now()
	if ok, reason := cache.shouldRunPeriodicPrivateCOWLeafPack(now); ok || reason != "index_vacuum_priority" {
		t.Fatalf("first denied check = (%v, %q), want (false, %q)", ok, reason, "index_vacuum_priority")
	}
	if backend.debtCalls != 1 {
		t.Fatalf("expected 1 LeafGenerationSealedDebt probe, got %d", backend.debtCalls)
	}
	if ok, reason := cache.shouldRunPeriodicPrivateCOWLeafPack(now.Add(time.Second)); ok || reason != "index_vacuum_priority" {
		t.Fatalf("cached denied check = (%v, %q), want (false, %q)", ok, reason, "index_vacuum_priority")
	}
	if backend.debtCalls != 1 {
		t.Fatalf("repeated denied tick re-probed LeafGenerationSealedDebt during cache window: got %d, want 1", backend.debtCalls)
	}

	// Cheap reclaim-byte override remains immediate even while the negative
	// sealed-generation probe is cached.
	cache.vlogGenerationLeafPackLastPlanReclaimBytes.Store(privateCOWLeafPackEmergencyDebtBytes)
	if ok, reason := cache.shouldRunPeriodicPrivateCOWLeafPack(now.Add(time.Second)); !ok || reason != "" {
		t.Fatalf("reclaim-byte emergency override blocked by negative probe cache: (%v, %q)", ok, reason)
	}
	if backend.debtCalls != 1 {
		t.Fatalf("reclaim-byte emergency override unexpectedly probed LeafGenerationSealedDebt: got %d, want 1", backend.debtCalls)
	}

	// After the probe interval expires, the next denied tick probes again.
	cache.vlogGenerationLeafPackLastPlanReclaimBytes.Store(0)
	if ok, reason := cache.shouldRunPeriodicPrivateCOWLeafPack(now.Add(privateCOWLeafPackDebtInterval + time.Second)); ok || reason != "index_vacuum_priority" {
		t.Fatalf("post-expiry denied check = (%v, %q), want (false, %q)", ok, reason, "index_vacuum_priority")
	}
	if backend.debtCalls != 2 {
		t.Fatalf("expected fresh LeafGenerationSealedDebt probe after interval expiry, got %d", backend.debtCalls)
	}
}
