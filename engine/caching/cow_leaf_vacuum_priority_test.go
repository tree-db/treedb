package caching

import (
	"os"
	"testing"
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

	if ran := cache.maybeRunPeriodicVlogGenerationMaintenance(false); ran || backend.calls != 0 {
		t.Fatalf("periodic leaf pack ran while index vacuum priority active: ran=%v calls=%d skip=%q", ran, backend.calls, atomicValueString(&cache.vlogGenerationLeafPackLastSkipReason))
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
