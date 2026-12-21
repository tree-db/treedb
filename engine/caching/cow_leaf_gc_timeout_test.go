package caching

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestPrivateCOWLeafGCFallbackTimeoutScalesWithEmergencyDebt(t *testing.T) {

	cache, backend := privateCOWPackFixture(t)
	backend.overrideDebt = true
	backend.debtGenerations = 2
	backend.debtBytes = privateCOWLeafPackEmergencyDebtBytes - 1
	if got, want := cache.privateCOWLeafGCFallbackTimeoutDuration(), privateCOWLeafGCFallbackTimeout; got != want {
		t.Fatalf("below emergency debt timeout=%v want %v", got, want)
	}

	backend.debtBytes = privateCOWLeafPackEmergencyDebtBytes
	if got, want := cache.privateCOWLeafGCFallbackTimeoutDuration(), privateCOWLeafGCEmergencyFallbackTimeout; got != want {
		t.Fatalf("at emergency debt timeout=%v want %v", got, want)
	}
}

func TestReportPrivateCOWLeafGCTimeoutRateLimited(t *testing.T) {

	cache, backend := privateCOWPackFixture(t)
	backend.overrideDebt = true
	backend.debtGenerations = 12
	backend.debtBytes = privateCOWLeafPackEmergencyDebtBytes

	var mu sync.Mutex
	var msgs []string
	cache.notifyError = func(err error) {
		mu.Lock()
		msgs = append(msgs, err.Error())
		mu.Unlock()
	}

	// context.Canceled is ignored (routine shutdown/preemption).
	cache.reportPrivateCOWLeafGCTimeout("gc_only", 15*time.Second, context.Canceled)
	if len(msgs) != 0 {
		t.Fatalf("unexpected log for context.Canceled: %v", msgs)
	}

	// First DeadlineExceeded emits; immediate repeat is rate-limited.
	cache.reportPrivateCOWLeafGCTimeout("pack_followup", 60*time.Second, context.DeadlineExceeded)
	cache.reportPrivateCOWLeafGCTimeout("pack_followup", 60*time.Second, context.DeadlineExceeded)
	mu.Lock()
	if len(msgs) != 1 {
		t.Fatalf("got %d logs want 1: %v", len(msgs), msgs)
	}
	msg := msgs[0]
	mu.Unlock()
	if !strings.Contains(msg, "pack_followup") || !strings.Contains(msg, "sealed_gens=12") || !strings.Contains(msg, "1m0s") {
		t.Fatalf("unexpected diagnostic message: %q", msg)
	}

	// Once throttle window passes, emits again.
	st := cache.ensurePrivateCOWLeafPackBackoffState()
	st.lastGCTimeoutLogNS.Store(time.Now().Add(-privateCOWLeafGCTimeoutLogMinInterval - time.Second).UnixNano())
	cache.reportPrivateCOWLeafGCTimeout("gc_only", 15*time.Second, context.DeadlineExceeded)
	mu.Lock()
	got := len(msgs)
	mu.Unlock()
	if got != 2 {
		t.Fatalf("after throttle window got %d logs want 2", got)
	}
}
