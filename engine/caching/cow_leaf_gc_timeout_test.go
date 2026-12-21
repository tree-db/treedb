package caching

import (
	"context"
	"strings"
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

	msgCh := make(chan string, 4)
	cache.notifyError = func(err error) {
		msgCh <- err.Error()
	}

	// context.Canceled is ignored (routine shutdown/preemption).
	cache.reportPrivateCOWLeafGCTimeout("gc_only", 15*time.Second, context.Canceled)
	select {
	case msg := <-msgCh:
		t.Fatalf("unexpected log for context.Canceled: %q", msg)
	case <-time.After(20 * time.Millisecond):
	}

	// First DeadlineExceeded emits; immediate repeat is rate-limited.
	cache.reportPrivateCOWLeafGCTimeout("pack_followup", 60*time.Second, context.DeadlineExceeded)
	cache.reportPrivateCOWLeafGCTimeout("pack_followup", 60*time.Second, context.DeadlineExceeded)
	var msg string
	select {
	case msg = <-msgCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first diagnostic message")
	}
	if !strings.Contains(msg, "pack_followup") || !strings.Contains(msg, "sealed_gens=12") || !strings.Contains(msg, "1m0s") {
		t.Fatalf("unexpected diagnostic message: %q", msg)
	}
	select {
	case extra := <-msgCh:
		t.Fatalf("expected second timeout to be rate-limited, got: %q", extra)
	case <-time.After(20 * time.Millisecond):
	}

	// Once throttle window passes, emits again.
	st := cache.ensurePrivateCOWLeafPackBackoffState()
	st.lastGCTimeoutLogNS.Store(time.Now().Add(-privateCOWLeafGCTimeoutLogMinInterval - time.Second).UnixNano())
	cache.reportPrivateCOWLeafGCTimeout("gc_only", 15*time.Second, context.DeadlineExceeded)
	select {
	case <-msgCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for post-window diagnostic message")
	}
}
