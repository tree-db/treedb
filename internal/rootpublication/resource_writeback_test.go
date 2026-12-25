package rootpublication

import (
	"errors"
	"fmt"
	"os"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/internal/retainedalloc"
)

func TestStableResourceBeginWritebackSelectionAndFullSync(t *testing.T) {
	file := writeStableResourceFixture(t, t.TempDir(), "append", "0123456789")
	var owner retainedalloc.Owner
	owner.Initialize(0)
	registry := NewIdentityPinRegistry()
	defer registry.Close()
	identity, err := StableIdentityFromFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if err = registry.Observe(identity); err != nil {
		t.Fatal(err)
	}
	defer registry.Unobserve(identity)
	base := StableResourceSpec{MetadataOwner: &owner, PinRegistry: registry, Kind: ResourceValueLog, ResourceID: "1", Generation: 1, DiagnosticPath: "value_vlog/append", File: file, Frontier: DurableFrontier{Bytes: 5}, Reachability: ReachabilityValueLogPointer}
	for _, tc := range []struct {
		name   string
		change func(*StableResourceSpec)
		valid  bool
		hint   bool
	}{
		{name: "value", valid: true, hint: true},
		{name: "raw", change: func(s *StableResourceSpec) {
			s.Kind = ResourceOuterLeafLog
			s.Reachability = ReachabilityOuterLeafRawPointer
		}, valid: true, hint: true},
		{name: "generic", change: func(s *StableResourceSpec) { s.MetadataOwner = nil }, valid: true},
		{name: "synced", change: func(s *StableResourceSpec) { s.ContentSynced = true }, valid: true},
		{name: "custom-flush", change: func(s *StableResourceSpec) {
			s.MetadataOwner = nil
			s.FlushThrough = func(*os.File, DurableFrontier) error { return nil }
		}, valid: true},
		{name: "custom-sync", change: func(s *StableResourceSpec) {
			s.MetadataOwner = nil
			s.SyncThrough = func(*os.File, DurableFrontier) error { return nil }
		}, valid: true},
		{name: "owned-custom-flush", change: func(s *StableResourceSpec) { s.FlushThrough = func(*os.File, DurableFrontier) error { return nil } }},
		{name: "owned-custom-sync", change: func(s *StableResourceSpec) { s.SyncThrough = func(*os.File, DurableFrontier) error { return nil } }},
		{name: "owned-operations", change: func(s *StableResourceSpec) { s.OwnedOperations = &ownedTokenOperationsFixture{owner: &owner} }, valid: true},
		{name: "index", change: func(s *StableResourceSpec) { s.Kind = ResourceIndex; s.Reachability = ReachabilityIndexFile }, valid: true},
		{name: "wal", change: func(s *StableResourceSpec) {
			s.Kind = ResourceCommandWAL
			s.Reachability = ReachabilityCommandWALActive
		}, valid: true},
		{name: "external-rid", change: func(s *StableResourceSpec) {
			s.Kind = ResourceCommandWALExternalRID
			s.Reachability = ReachabilityCommandWALExternalRIDFence
		}, valid: true},
		{name: "mismatched", change: func(s *StableResourceSpec) { s.Reachability = ReachabilityOuterLeafRawPointer }, valid: true},
		{name: "recovery-default", change: func(s *StableResourceSpec) { s.ContentSynced = true }, valid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := base
			if tc.change != nil {
				tc.change(&spec)
			}
			token, err := NewStableResourceToken(spec)
			if !tc.valid {
				if !errors.Is(err, ErrResourceOwnership) || token != nil {
					t.Fatalf("token=%v error=%v", token, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer token.Release()
			if got := reflect.ValueOf(token.flush).Pointer() == reflect.ValueOf(beginResourceWriteback).Pointer(); got != tc.hint {
				t.Fatalf("writeback selected=%v want %v", got, tc.hint)
			}
			if err := token.FlushThrough(); err != nil {
				t.Fatal(err)
			}
			if tc.hint && (token.hasSyncedFrontier || token.metrics.physicalFileSyncs.Load() != 0) {
				t.Fatal("hint earned content-sync credit")
			}
			before, after := 0, 0
			if err := token.SyncThroughWithFileSyncObserver(func(*os.File) error { before++; return nil }, func(*os.File) error { after++; return nil }); err != nil {
				t.Fatal(err)
			}
			want := 1
			if spec.ContentSynced {
				want = 0
			}
			if before != want || after != want || token.metrics.physicalFileSyncs.Load() != 1 {
				t.Fatalf("full sync observers=%d/%d physical=%d", before, after, token.metrics.physicalFileSyncs.Load())
			}
		})
	}
	if owner.Bytes() != 0 {
		t.Fatalf("retained metadata=%d", owner.Bytes())
	}
}

func TestStableResourceWritebackCoalescedImportClonePinnedFrontier(t *testing.T) {
	dir := t.TempDir()
	file := writeStableResourceFixture(t, dir, "append", "0123456789")
	originalInfo, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	var producer, consumer retainedalloc.Owner
	producer.Initialize(0)
	consumer.Initialize(0)
	registry := NewIdentityPinRegistry()
	defer registry.Close()
	identity, err := StableIdentityFromFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if err = registry.Observe(identity); err != nil {
		t.Fatal(err)
	}
	defer registry.Unobserve(identity)
	spec := StableResourceSpec{MetadataOwner: &producer, PinRegistry: registry, Kind: ResourceValueLog, ResourceID: "1", Generation: 1, DiagnosticPath: "value_vlog/append", File: file, Frontier: DurableFrontier{Bytes: 5}, Reachability: ReachabilityValueLogPointer}
	token, err := NewStableResourceToken(spec)
	if err != nil {
		t.Fatal(err)
	}
	// Observe this test-owned callback only; production retains a static function.
	originalFlush := token.flush
	originalSync := token.sync
	var syncedBytes uint64
	token.sync = func(file *os.File, frontier DurableFrontier) error {
		syncedBytes = frontier.Bytes
		return originalSync(file, frontier)
	}
	calls := 0
	token.flush = func(pinned *os.File, frontier DurableFrontier) error {
		info, err := pinned.Stat()
		if err != nil {
			return err
		}
		if !os.SameFile(originalInfo, info) || frontier.Bytes != 10 {
			t.Fatalf("wrong pinned identity or coalesced frontier: %d", frontier.Bytes)
		}
		calls++
		return originalFlush(pinned, frontier)
	}
	builder, err := NewStableResourceSetBuilderWithMetadata(&producer)
	if err != nil {
		t.Fatal(err)
	}
	if err = builder.Add(token); err != nil {
		token.Release()
		t.Fatal(err)
	}
	spec.Frontier.Bytes = 10
	later, err := NewStableResourceToken(spec)
	if err != nil {
		t.Fatal(err)
	}
	if err = builder.Add(later); err != nil {
		later.Release()
		t.Fatal(err)
	}
	source, err := builder.Freeze()
	if err != nil {
		t.Fatal(err)
	}
	imported, err := ImportStableResourceSetMetadata(&consumer, source)
	if err != nil {
		t.Fatal(err)
	}
	clone, err := CloneStableResourceSetExcludingKinds(imported)
	if err != nil {
		t.Fatal(err)
	}
	source.Release()
	imported.Release()
	// Windows disallows renaming this open file. Keep the ownership, coalescing,
	// import/clone and full-sync assertions below on every platform; additionally
	// replace the diagnostic path where open-file rename is supported.
	if runtime.GOOS != "windows" {
		if err = os.Rename(dir+"/append", dir+"/moved"); err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(dir+"/append", []byte("replacement"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err = clone.FlushThrough(); err != nil {
		t.Fatal(err)
	}
	if calls != 1 || token.hasSyncedFrontier || token.metrics.physicalFileSyncs.Load() != 0 {
		t.Fatal("hint callback missing or earned durability credit")
	}
	if err = clone.SyncThrough(); err != nil {
		t.Fatal(err)
	}
	if token.metrics.physicalFileSyncs.Load() != 1 || syncedBytes != 10 {
		t.Fatal("full sync failed to cover greatest frontier")
	}
	clone.Release()
	if producer.Bytes() != 0 || consumer.Bytes() != 0 {
		t.Fatalf("metadata retained=%d/%d", producer.Bytes(), consumer.Bytes())
	}
}

func TestStableResourceSetWaitWritebackThroughAndTwoPhaseSync(t *testing.T) {
	dir := t.TempDir()
	registry := NewIdentityPinRegistry()
	defer registry.Close()
	var owner retainedalloc.Owner
	owner.Initialize(0)
	var tokens []*StableResourceToken
	var builder StableResourceSetBuilder
	for i := 0; i < 3; i++ {
		name := fmt.Sprintf("seg-%d.vlog", i)
		f := writeStableResourceFixture(t, dir, name, "hello-world-writeback")
		identity, err := StableIdentityFromFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if err := registry.Observe(identity); err != nil {
			t.Fatal(err)
		}
		defer registry.Unobserve(identity)
		tok, err := NewStableResourceToken(StableResourceSpec{
			Kind: ResourceValueLog, LogicalLane: "main", ResourceID: name, Generation: uint64(i + 1),
			DiagnosticPath: "value_vlog/" + name, File: f, Frontier: DurableFrontier{Bytes: 21},
			Reachability: ReachabilityValueLogPointer, PinRegistry: registry,
			MetadataOwner: &owner,
		})
		if err != nil {
			t.Fatal(err)
		}
		if !tok.writebackEligible {
			t.Fatalf("token %d expected writebackEligible=true", i)
		}
		if err := builder.Add(tok); err != nil {
			tok.Release()
			t.Fatal(err)
		}
		tokens = append(tokens, tok)
	}
	set, err := builder.Freeze()
	if err != nil {
		t.Fatal(err)
	}

	// Parallel FlushThrough across multiple unique tokens must succeed with
	// zero durability credit.
	if err := set.FlushThrough(); err != nil {
		set.Release()
		t.Fatalf("FlushThrough: %v", err)
	}
	for i, tok := range tokens {
		if tok.hasSyncedFrontier || tok.metrics.physicalFileSyncs.Load() != 0 {
			set.Release()
			t.Fatalf("token %d earned durability credit during FlushThrough", i)
		}
	}
	// WaitWritebackThrough must not grant durability credit or skip full SyncFile.
	if err := set.WaitWritebackThrough(); err != nil {
		set.Release()
		t.Fatalf("WaitWritebackThrough: %v", err)
	}
	for i, tok := range tokens {
		if tok.hasSyncedFrontier || tok.metrics.physicalFileSyncs.Load() != 0 {
			set.Release()
			t.Fatalf("token %d earned durability credit during WaitWritebackThrough", i)
		}
	}
	if err := set.SyncThroughAfterWriteback(); err != nil {
		set.Release()
		t.Fatalf("SyncThroughAfterWriteback: %v", err)
	}
	for i, tok := range tokens {
		if got := tok.metrics.physicalFileSyncs.Load(); got != 1 {
			set.Release()
			t.Fatalf("token %d physicalFileSyncs=%d want 1", i, got)
		}
	}
	// Standard 2-phase SyncThrough must also complete cleanly and execute full SyncFile.
	if err := set.SyncThrough(); err != nil {
		set.Release()
		t.Fatalf("SyncThrough: %v", err)
	}
	for i, tok := range tokens {
		if got := tok.metrics.physicalFileSyncs.Load(); got != 2 {
			set.Release()
			t.Fatalf("token %d physicalFileSyncs=%d want 2", i, got)
		}
	}
	set.Release()
	if owner.Bytes() != 0 {
		t.Fatalf("metadata retained=%d want 0", owner.Bytes())
	}
}

func TestStableResourceSetSyncThroughBoundsConcurrentSyncs(t *testing.T) {
	const tokenCount = 24
	dir := t.TempDir()
	registry := NewIdentityPinRegistry()
	defer registry.Close()

	var (
		inFlight      atomic.Int32
		maxInFlight   atomic.Int32
		syncCounts    [tokenCount]atomic.Int32
		firstWaveFull sync.Once
		waveReady     = make(chan struct{})
		releaseWave   = make(chan struct{})
	)
	sentinels := map[int]error{
		3:  errors.New("sync error token 03"),
		11: errors.New("sync error token 11"),
		23: errors.New("sync error token 23"),
	}

	var builder StableResourceSetBuilder
	for i := 0; i < tokenCount; i++ {
		idx := i
		name := fmt.Sprintf("seg-%02d.vlog", idx)
		f := writeStableResourceFixture(t, dir, name, "bounded-fsync-test-payload")
		identity, err := StableIdentityFromFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if err := registry.Observe(identity); err != nil {
			t.Fatal(err)
		}
		defer registry.Unobserve(identity)
		tok, err := NewStableResourceToken(StableResourceSpec{
			Kind:           ResourceValueLog,
			LogicalLane:    "main",
			ResourceID:     name,
			Generation:     uint64(idx + 1),
			DiagnosticPath: "value_vlog/" + name,
			File:           f,
			Frontier:       DurableFrontier{Bytes: 26},
			Reachability:   ReachabilityValueLogPointer,
			PinRegistry:    registry,
			SyncThrough: func(_ *os.File, _ DurableFrontier) error {
				cur := inFlight.Add(1)
				defer inFlight.Add(-1)
				for {
					prev := maxInFlight.Load()
					if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
						break
					}
				}
				if cur == int32(maxConcurrentStableResourceSyncs) {
					firstWaveFull.Do(func() { close(waveReady) })
				}
				<-releaseWave
				syncCounts[idx].Add(1)
				return sentinels[idx]
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := builder.Add(tok); err != nil {
			tok.Release()
			t.Fatal(err)
		}
	}
	set, err := builder.Freeze()
	if err != nil {
		t.Fatal(err)
	}
	defer set.Release()

	errCh := make(chan error, 1)
	go func() {
		errCh <- set.SyncThrough()
	}()

	select {
	case <-waveReady:
	case <-time.After(5 * time.Second):
		close(releaseWave)
		t.Fatalf("timed out waiting for %d concurrent syncs (inFlight=%d max=%d)", maxConcurrentStableResourceSyncs, inFlight.Load(), maxInFlight.Load())
	}

	// Give any excess goroutines (if fan-out were unbounded) a chance to enter
	// SyncThrough while the first wave is blocked.
	runtime.Gosched()
	time.Sleep(15 * time.Millisecond)
	if got := inFlight.Load(); got > int32(maxConcurrentStableResourceSyncs) {
		close(releaseWave)
		t.Fatalf("in-flight syncs=%d exceeded bound %d", got, maxConcurrentStableResourceSyncs)
	}
	close(releaseWave)

	var syncErr error
	select {
	case syncErr = <-errCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for SyncThrough to finish")
	}

	if got := maxInFlight.Load(); got > int32(maxConcurrentStableResourceSyncs) {
		t.Fatalf("max concurrent syncs=%d exceeded bound %d", got, maxConcurrentStableResourceSyncs)
	}
	if got := maxInFlight.Load(); got != int32(maxConcurrentStableResourceSyncs) {
		t.Fatalf("max concurrent syncs=%d want %d", got, maxConcurrentStableResourceSyncs)
	}
	if got := inFlight.Load(); got != 0 {
		t.Fatalf("in-flight syncs after completion=%d want 0", got)
	}
	for i := 0; i < tokenCount; i++ {
		if got := syncCounts[i].Load(); got != 1 {
			t.Fatalf("token %02d synced %d times, want 1", i, got)
		}
	}
	if syncErr == nil {
		t.Fatal("expected joined sentinel errors, got nil")
	}
	wantOrder := []int{3, 11, 23}
	joined, ok := syncErr.(interface{ Unwrap() []error })
	if !ok {
		t.Fatalf("expected errors.Join multi-error, got %T: %v", syncErr, syncErr)
	}
	unwrapped := joined.Unwrap()
	if len(unwrapped) != len(wantOrder) {
		t.Fatalf("unwrapped error count=%d want %d (err=%v)", len(unwrapped), len(wantOrder), syncErr)
	}
	for i, idx := range wantOrder {
		if !errors.Is(unwrapped[i], sentinels[idx]) {
			t.Fatalf("error[%d]=%v want sentinel for token %02d (%v)", i, unwrapped[i], idx, sentinels[idx])
		}
	}
}
