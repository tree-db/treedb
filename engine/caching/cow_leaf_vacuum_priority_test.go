package caching

import (
	"os"
	"testing"
	"time"
)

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
			cache, backend := privateCOWPackFixture(t)
			t.Setenv(envDisableVlogGenerationLoop, "0")
			if err := os.Unsetenv(envEnableLeafGenerationPackMaintenance); err != nil {
				t.Fatal(err)
			}
			backend.forceNoop = true
			backend.overrideDebt = true
			backend.debtGenerations = tc.debtGenerations
			backend.debtBytes = 0
			cache.vlogGenerationLeafPackLastPlanReclaimBytes.Store(tc.lastPlanReclaimBytes)
			cache.vlogGenerationLeafPackLastAttemptErrored.Store(false)
			cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
			cache.SetIndexVacuumPriorityCheck(func() bool { return true })

			if ok, reason := cache.shouldRunPeriodicPrivateCOWLeafPack(time.Now()); !ok || reason != "" {
				t.Fatalf("shouldRunPeriodicPrivateCOWLeafPack() = (%v, %q), want (true, \"\")", ok, reason)
			}
			if ran := cache.maybeRunPeriodicVlogGenerationMaintenance(false); !ran || backend.calls != 1 {
				t.Fatalf("periodic emergency leaf pack starved by index vacuum priority: ran=%v calls=%d skip=%q",
					ran, backend.calls, atomicValueString(&cache.vlogGenerationLeafPackLastSkipReason))
			}

			// Direct runPrivateCOWLeafPackSlice also bypasses index_vacuum_priority under emergency debt.
			cache.vlogGenerationLeafPackLastPlanReclaimBytes.Store(tc.lastPlanReclaimBytes)
			cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
			if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil || backend.calls != 2 {
				t.Fatalf("runPrivateCOWLeafPackSlice emergency override failed: attempted=%v err=%v calls=%d",
					attempted, err, backend.calls)
			}

			// When a fruitless plan returns no candidates while index vacuum priority is active,
			// hold the slower 30s interval instead of re-planning every 3s, even after a GC or
			// admission-only tick overwrites vlogGenerationLeafPackLastSkipReason.
			cache.vlogGenerationLeafPackLastAttemptErrored.Store(false)
			cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(time.Now().UnixNano())
			cache.vlogGenerationLeafPackGCLastDeletedGenerations.Store(0)
			cache.setPrivateCOWLeafPackLastAttemptNoCandidates(true)
			cache.storeVlogGenerationLeafPackLastSkipReason("plan_admission:no_candidates")
			if interval, _, _ := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackInterval {
				t.Fatalf("policy interval during index_vacuum_priority + no_candidates = %s, want %s",
					interval, privateCOWLeafPackInterval)
			}
			cache.observeVlogGenerationLeafPackAdmissionSkip("foreground_iterators")
			if interval, _, _ := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackInterval {
				t.Fatalf("policy interval after admission-skip overwrite = %s, want %s",
					interval, privateCOWLeafPackInterval)
			}
			cache.setPrivateCOWLeafPackLastAttemptNoCandidates(false)
		})
	}
}
