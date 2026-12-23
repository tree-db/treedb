//go:build darwin || linux || freebsd || netbsd || openbsd

package db

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/internal/durabilitycut"
	"treedb.dev/internal/rootpublication"
)

func TestLeafManifestRevisionGC_DoesNotBlockReadersOrWriteMuDuringSync(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("exact parent namespaces unavailable")
	}
	opts := Options{Dir: t.TempDir(), IndexOuterLeavesInValueLog: true, DisableBackgroundPrune: true}
	database, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	writer := newRewriteWriter(ValueLogDirPath(opts.Dir), 0, 0, 64<<20)
	writer.ConfigureLeafLog(LeafLogDirPath(opts.Dir), rewriteLeafLogLaneID, 0)
	database.SetLeafPageLog(writer)
	defer func() {
		if writer != nil {
			_ = writer.Close()
		}
		if database != nil {
			_ = database.Close()
		}
	}()

	key := []byte("k-live")
	val := []byte("v-live")
	if err := database.SetSync(key, val); err != nil {
		t.Fatal(err)
	}

	// Hold one prepared closure on an older revision, create unheld intermediate
	// revisions that GC will delete, and keep a newer active revision.
	heldClosure, err := database.PrepareLeafGenerationManifestStableClosure()
	if err != nil {
		t.Fatal(err)
	}
	heldName := leafGenerationDurableManifestFileName(heldClosure.Revision())
	released := false
	defer func() {
		if !released {
			heldClosure.Release()
		}
	}()

	var unheldNames []string
	for range 4 {
		c, err := database.PrepareLeafGenerationManifestStableClosure()
		if err != nil {
			t.Fatal(err)
		}
		unheldNames = append(unheldNames, leafGenerationDurableManifestFileName(c.Revision()))
		c.Release()
	}
	// Advance once more so the last unheld closure is not the current revision.
	currentClosure, err := database.PrepareLeafGenerationManifestStableClosure()
	if err != nil {
		t.Fatal(err)
	}
	defer currentClosure.Release()
	currentName := leafGenerationDurableManifestFileName(currentClosure.Revision())

	// Also hold an ordinary snapshot across the paused directory fsync.
	heldSnap := database.AcquireSnapshot()
	if heldSnap == nil {
		t.Fatal("missing held snapshot")
	}
	defer heldSnap.Close()

	enteredSync := make(chan struct{})
	releaseSync := make(chan struct{})
	var releaseOnce sync.Once
	releaseHook := func() {
		releaseOnce.Do(func() {
			close(releaseSync)
		})
	}
	var blockedOnce atomic.Bool
	restore := durabilitycut.Install(func(e durabilitycut.Event) error {
		if e.Point == durabilitycut.BeforeDeletionDirectorySync && blockedOnce.CompareAndSwap(false, true) {
			close(enteredSync)
			<-releaseSync
		}
		return nil
	})
	defer restore()
	defer releaseHook()

	gcErrCh := make(chan error, 1)
	go func() {
		var stats LeafGenerationGCStats
		gcErrCh <- database.gcLeafManifestRevisions(context.Background(), LeafGenerationGCOptions{}, &stats)
	}()

	select {
	case <-enteredSync:
	case err := <-gcErrCh:
		t.Fatalf("gcLeafManifestRevisions finished before entering BeforeDeletionDirectorySync: err=%v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for gcLeafManifestRevisions to reach BeforeDeletionDirectorySync")
	}

	// While gcLeafManifestRevisions is paused right before SyncDirectory, prove
	// neither rootReuseMu.RLock() nor writeMu.Lock() is held.
	readersDone := make(chan error, 1)
	go func() {
		var wg sync.WaitGroup
		errCh := make(chan error, 4)
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 8 {
					snap := database.AcquireSnapshot()
					if snap == nil {
						errCh <- ErrClosed
						return
					}
					got, err := snap.Get(key)
					_ = snap.Close()
					if err != nil {
						errCh <- err
						return
					}
					if string(got) != string(val) {
						errCh <- fmt.Errorf("snap.Get(%q)=%q, want %q", key, got, val)
						return
					}
				}
			}()
		}
		wg.Wait()
		close(errCh)
		for e := range errCh {
			if e != nil {
				readersDone <- e
				return
			}
		}
		readersDone <- nil
	}()

	select {
	case err := <-readersDone:
		if err != nil {
			releaseHook()
			t.Fatalf("concurrent AcquireSnapshot reader failed during SyncDirectory: %v", err)
		}
	case <-time.After(5 * time.Second):
		releaseHook()
		t.Fatal("concurrent AcquireSnapshot readers were blocked during BeforeDeletionDirectorySync")
	}

	if !database.rootReuseMu.TryRLock() {
		releaseHook()
		t.Fatal("rootReuseMu remained write-locked during BeforeDeletionDirectorySync")
	}
	database.rootReuseMu.RUnlock()

	if !database.writeMu.TryLock() {
		releaseHook()
		t.Fatal("writeMu remained locked during BeforeDeletionDirectorySync")
	}
	database.writeMu.Unlock()

	releaseHook()

	if err := <-gcErrCh; err != nil {
		t.Fatalf("gcLeafManifestRevisions: %v", err)
	}

	leafDir := LeafLogDirPath(opts.Dir)
	if _, err := os.Stat(filepath.Join(leafDir, heldName)); err != nil {
		t.Fatalf("held revision %s was deleted: %v", heldName, err)
	}
	if _, err := os.Stat(filepath.Join(leafDir, currentName)); err != nil {
		t.Fatalf("current revision %s was deleted: %v", currentName, err)
	}
	deleted := 0
	for _, name := range unheldNames {
		if _, err := os.Stat(filepath.Join(leafDir, name)); os.IsNotExist(err) {
			deleted++
		}
	}
	if deleted == 0 {
		t.Fatalf("expected unheld revisions %v to be reclaimed", unheldNames)
	}
	got, err := heldSnap.Get(key)
	if err != nil || string(got) != string(val) {
		t.Fatalf("heldSnap.Get=%q err=%v", got, err)
	}

	released = true
	heldClosure.Release()
	if err := heldSnap.Close(); err != nil {
		t.Fatal(err)
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	database = nil
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	writer = nil
	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("reopen after GC: %v", err)
	}
	defer reopened.Close()
	got, err = reopened.Get(key)
	if err != nil || string(got) != string(val) {
		t.Fatalf("reopened.Get=%q err=%v", got, err)
	}
}

func TestLeafGenerationHeldPinsSnapshotAndProtects(t *testing.T) {
	var tracker leafGenerationPinTracker
	tracker.pin([]uint64{1, 2})
	heldGenOnly := tracker.snapshotHeldPins()
	if heldGenOnly.hasManifestRevPins {
		t.Fatalf("unexpected manifest rev pins: %+v", heldGenOnly)
	}
	m1 := &leafGenerationManifest{ManifestRevision: 10, Generations: []leafGenerationRecord{{GenerationID: 1}}}
	m2 := &leafGenerationManifest{ManifestRevision: 11, Generations: []leafGenerationRecord{{GenerationID: 3}}}
	if !heldGenOnly.protects(m1) || heldGenOnly.protects(m2) {
		t.Fatalf("gen-only protects mismatch: m1=%v m2=%v", heldGenOnly.protects(m1), heldGenOnly.protects(m2))
	}

	// Once manifest-revision pins exist, protection follows exact manifest rev.
	tracker.pinManifestRev(11)
	heldRev := tracker.snapshotHeldPins()
	if !heldRev.hasManifestRevPins {
		t.Fatalf("expected manifest rev pins: %+v", heldRev)
	}
	if heldRev.protects(m1) || !heldRev.protects(m2) {
		t.Fatalf("manifest-rev protects mismatch: m1=%v m2=%v", heldRev.protects(m1), heldRev.protects(m2))
	}

	// Mutations after snapshot do not alter the captured immutable snapshot.
	tracker.unpinManifestRev(11)
	if !heldRev.protects(m2) {
		t.Fatal("snapshot mutated after unpinManifestRev")
	}
}
