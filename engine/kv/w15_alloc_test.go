package kv

import (
	"errors"
	"testing"
)

func TestW15_NativePublicCommandWALCompletionPermanentlyTerminal(t *testing.T) {
	opts := indexedSliceOptions(ProfileCommandWALDurable, t.TempDir())
	database, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close() })

	assertZeroIntents := func(label string) {
		t.Helper()
		if got := database.commandWALGroupCommit.durableIntents.Load(); got != 0 {
			t.Fatalf("%s: durableIntents=%d want 0", label, got)
		}
		if got := database.commandWALGroupCommit.bulkDurableIntents.Load(); got != 0 {
			t.Fatalf("%s: bulkDurableIntents=%d want 0", label, got)
		}
	}

	// Both non-bulk and bulk-waiter handles stay unpooled and permanently
	// terminal so stale Release/Complete calls never affect later requests.
	for _, bytes := range []int{128, 0} {
		c1, err := database.PrepareNativeCommandWAL(bytes, true)
		if err != nil {
			t.Fatalf("PrepareNativeCommandWAL(%d, true): %v", bytes, err)
		}
		staleRelease := c1.ReleaseNativeCommandWAL
		staleRelease()
		staleRelease()
		assertZeroIntents("after double ReleaseNativeCommandWAL")

		c2, err := database.PrepareNativeCommandWAL(128, true)
		if err != nil {
			t.Fatalf("PrepareNativeCommandWAL(128, true) second: %v", err)
		}
		if c2 == c1 {
			t.Fatalf("completion handle pointer reused across requests (bytes=%d)", bytes)
		}
		staleRelease() // must NOT affect c2
		if _, err := c1.CompleteNativeCommandWAL(nil); err != nil {
			t.Fatalf("stale first CompleteNativeCommandWAL err=%v want nil", err)
		}
		if _, err := c1.CompleteNativeCommandWAL(nil); !errors.Is(err, ErrClosed) {
			t.Fatalf("stale second CompleteNativeCommandWAL err=%v want ErrClosed", err)
		}
		if got := database.commandWALGroupCommit.durableIntents.Load(); got != 1 {
			t.Fatalf("stale handle withdrew active c2 durableIntents=%d want 1", got)
		}
		c2.ReleaseNativeCommandWAL()
		assertZeroIntents("after c2 ReleaseNativeCommandWAL")
	}
}
