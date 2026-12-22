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
}

func (b *noCandidatesPackBackend) LeafGenerationSealedDebt() (int, int64) {
	b.debtCalls++
	return b.privateCOWPackHeldBackend.LeafGenerationSealedDebt()
}

func (b *noCandidatesPackBackend) LeafGenerationPackRunOnceForPrivateCOW(owner *transactionowner.Owner, ctx context.Context, opts backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
	b.packCalls++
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
